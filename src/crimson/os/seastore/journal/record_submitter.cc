// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab expandtab

#include "record_submitter.h"

#include <fmt/format.h>
#include <fmt/os.h>
#include <fmt/std.h>

#include "crimson/os/seastore/logging.h"
#include "crimson/os/seastore/async_cleaner.h"

SET_SUBSYS(seastore_journal);

namespace crimson::os::seastore::journal {

// 将记录并入待写组，同时为本条建立独立的地址解析回调。
RecordBatch::add_pending_ret_t
RecordBatch::add_pending(
  const std::string& name,
  record_t&& record,
  extent_len_t block_size,
  std::optional<journal_seq_t> maybe_write_base)
{
  LOG_PREFIX(RecordBatch::add_pending);
  // 在移走记录前计算预计编码长度，后面与实际累计值核对。
  auto new_size = get_encoded_length_after(record, block_size);
  // 只累计此前记录的数据字节，整组元数据长度要到封批后才确定。
  auto dlength_offset = pending.size.dlength;
  TRACE("{} batches={}, write_size=0x{:x}, dlength_offset=0x{:x} ...",
        name,
        pending.get_size() + 1,
        new_size.get_encoded_length(),
        dlength_offset);
  // 在途批已交给设备，不能再追加或改变其长度。
  assert(state != state_t::SUBMITTING);
  assert(evaluate_submit(record.size, block_size).submit_size == new_size);

  // 将记录所有权交给批次并按设备块长更新组大小。
  pending.push_back(
      std::move(record), block_size);
  assert(pending.size == new_size);
  // 首条记录负责建立整批共享的写入通知和固定基址。
  if (state == state_t::EMPTY) {
    assert(!io_promise.has_value());
    // 后续每条都从同一承诺获取独立的等待结果。
    io_promise = seastar::shared_promise<maybe_promise_result_t>();
    assert(maybe_write_base.has_value());
    assert(!write_base.has_value());
    // 保存分配器当前写点，后续追加不会重新选址。
    write_base = maybe_write_base;
  }
  // 此时仅完成入批，尚未占用设备写名额。
  state = state_t::PENDING;
  assert(write_base.has_value());
  assert(io_promise.has_value());

  // 按值保留起点，完成回调执行时原批次可能已经复用。
  auto _write_base = *write_base;
  // 每条使用自己入批时的数据偏移解析同一组写结果。
  auto fut = io_promise->get_shared_future(
  ).then([dlength_offset, FNAME, &name, _write_base
         ](auto maybe_promise_result) -> add_pending_fut {
    // 写失败时所有等待者收到输入输出错误，不能发布估算地址。
    if (!maybe_promise_result.has_value()) {
      ERROR("{} write failed", name);
      return crimson::ct_error::input_output_error::make();
    }
    // 从组起点跳过最终元数据和前序数据，得到本条实际数据基址。
    auto submit_result = record_locator_t{
      _write_base.offset.add_offset(
          maybe_promise_result->mdlength + dlength_offset),
      write_result_t{_write_base, maybe_promise_result->write_length}
    };
    TRACE("{} write finish with {}", name, submit_result);
    return add_pending_fut(
      add_pending_ertr::ready_future_marker{},
      submit_result);
  });
  // 立即返回的段外写地址只加数据偏移，异步回调已单独保存原起点。
  _write_base.offset = _write_base.offset.add_offset(dlength_offset);
  return {_write_base, std::move(fut)};
}

// 冻结当前批并把待写记录编码为一次设备写。
RecordBatch::encode_ret_t RecordBatch::encode_batch(
  const journal_seq_t& committed_to,
  segment_nonce_t segment_nonce)
{
  // 只有持有共享通知和起点的非空待写批才能编码。
  assert(state == state_t::PENDING);
  assert(pending.get_size() > 0);
  assert(io_promise.has_value());
  assert(write_base.has_value());

  // 进入在途状态后不再接受记录。
  state = state_t::SUBMITTING;
  auto _write_base = *write_base;
  // 起点移交给编码结果，槽中仅保留完成通知所需的长度。
  write_base.reset();
  // 编码会消费记录组，先保存条数、总字节数和元数据字节数。
  submitting_size = pending.get_size();
  submitting_length = pending.size.get_encoded_length();
  submitting_mdlength = pending.size.get_mdlength();
  // 将此前已确认的末端和当前区域标记写入组头。
  auto bl = encode_records(pending, committed_to, segment_nonce);
  // Note: pending is cleared here
  // 实际输出长度必须与分配空间时的估算一致。
  assert(bl.length() == submitting_length);
  return {_write_base, std::move(bl)};
}

// 将一次设备写结果分发给批中所有记录并清空槽位。
void RecordBatch::set_result(
  maybe_result_t maybe_write_length)
{
  maybe_promise_result_t result;
  // 仅成功时构造长度结果，失败保留空值。
  if (maybe_write_length.has_value()) {
    // 成功必须覆盖整组，此处不处理部分写入。
    assert(*maybe_write_length == submitting_length);
    result = promise_result_t{
      *maybe_write_length,
      submitting_mdlength
    };
  }
  assert(state == state_t::SUBMITTING);
  assert(io_promise.has_value());
  assert(!write_base.has_value());

  // 在通知等待者之前撤销在途状态并清零本批长度。
  state = state_t::EMPTY;
  submitting_size = 0;
  submitting_length = 0;
  submitting_mdlength = 0;
  // 发布保存好的值后释放本轮共享承诺。
  io_promise->set_value(result);
  io_promise.reset();
}

// 单条直写借用空批的大小检查，不创建共享承诺。
ceph::bufferlist
RecordBatch::submit_pending_fast(
  record_group_t&& group,
  extent_len_t block_size,
  const journal_seq_t& committed_to,
  segment_nonce_t segment_nonce)
{
  // 该路径只允许一个记录，组内数据偏移为零。
  assert(group.get_size() == 1);
  auto& record = group.records[0];
  auto new_size = get_encoded_length_after(record, block_size);
  std::ignore = new_size;
  // 当前槽必须为空，避免越过排队中的旧记录。
  assert(state == state_t::EMPTY);
  assert(evaluate_submit(record.size, block_size).submit_size == new_size);
  assert(group.size == new_size);
  // 直接编码调用方移入的组，槽仍可供下一条使用。
  auto bl = encode_records(group, committed_to, segment_nonce);
  // Note: group is cleared here
  assert(bl.length() == new_size.get_encoded_length());
  return bl;
}

// 为最大并发写数之外再留一个待写批。
RecordSubmitter::RecordSubmitter(
  std::size_t io_depth,
  std::size_t batch_capacity,
  std::size_t batch_flush_size,
  double preferred_fullness,
  JournalAllocator& ja)
  : io_depth_limit{io_depth},
    preferred_fullness{preferred_fullness},
    journal_allocator{ja},
    batches(new RecordBatch[io_depth + 1])
{
  LOG_PREFIX(RecordSubmitter);
  INFO("{} io_depth_limit={}, batch_capacity={}, batch_flush_size=0x{:x}, "
       "preferred_fullness={}",
       get_name(), io_depth, batch_capacity,
       batch_flush_size, preferred_fullness);
  // 深度和批容量至少为一，有效字节占比限定在零到一之间。
  ceph_assert(io_depth > 0);
  ceph_assert(batch_capacity > 0);
  ceph_assert(preferred_fullness >= 0 &&
              preferred_fullness <= 1);
  free_batch_ptrs.reserve(io_depth + 1);
  // 每个槽记录自己的固定下标，再按顺序放入空闲队列。
  for (std::size_t i = 0; i <= io_depth; ++i) {
    batches[i].initialize(i, batch_capacity, batch_flush_size);
    free_batch_ptrs.push_back(&batches[i]);
  }
  // 预先取出收集槽，首次调用即可进行合批试算。
  pop_free_batch();
}

// 判断新记录是否能进入提交器，深度已满本身不禁止入批。
bool RecordSubmitter::is_available() const
{
  // 切换区域或等待发出旧批时暂停接收，切换失败后保持不可用。
  auto ret = !wait_available_promise.has_value() &&
             !has_io_error;
#ifndef NDEBUG
  if (ret) {
    // unconditional invariants
    ceph_assert(journal_allocator.can_write());
    ceph_assert(p_current_batch != nullptr);
    ceph_assert(!p_current_batch->is_submitting());
    // the current batch accepts a further write
    ceph_assert(!p_current_batch->needs_flush());
    if (!p_current_batch->is_empty()) {
      auto submit_length =
        p_current_batch->get_submit_size().get_encoded_length();
      ceph_assert(!journal_allocator.needs_roll(submit_length));
    }
    // I'm not rolling
  }
#endif
  return ret;
}

writer_stats_t RecordSubmitter::get_stats() const
{
  writer_stats_t ret = stats;
  ret.minus(last_stats);
  last_stats = stats;
  return ret;
}

// 在状态可能已变化的情况下等待提交器重新开放。
RecordSubmitter::wa_ertr::future<>
RecordSubmitter::wait_available()
{
  LOG_PREFIX(RecordSubmitter::wait_available);
  // 已知切换失败时直接报错，避免等待一个已撤销的通知。
  if (has_io_error) {
    ERROR("{} I/O is failed before wait", get_name());
    return crimson::ct_error::input_output_error::make();
  }
  // 调用者检查后可能已被放行，此时无须再订阅。
  if (is_available()) {
    // The continuation that resolves wait_available_promise can
    // run before this function is entered -- e.g. from
    // roll_segment() after the chained
    // journal_allocator.roll().safe_then(...) completes inline.
    // In that case there is nothing left to wait for; honour the
    // documented "check is_available() again when the future is
    // resolved" contract by returning a successful no-op.
    DEBUG("{} already available", get_name());
    return wa_ertr::now();
  }
  // 共享通知允许多个等待者同时醒来，不预分配写入名额。
  return wait_available_promise->get_shared_future(
  ).then([FNAME, this]() -> wa_ertr::future<> {
    // 成功和失败都会发通知，醒来后再读错误标志。
    if (has_io_error) {
      ERROR("{} I/O is failed after wait", get_name());
      return crimson::ct_error::input_output_error::make();
    }
    return wa_ertr::now();
  });
}

// 先判断追加后的整组能否连续写入，再区分是否超过字节阈值。
RecordSubmitter::action_t
RecordSubmitter::check_action(
  const record_size_t& rsize) const
{
  assert(is_available());
  // 以分配器块长试算，包含对齐填充导致的增长。
  auto eval = p_current_batch->evaluate_submit(
      rsize, journal_allocator.get_block_size());
  // 空间不足优先于刷批条件，新记录还不能移入当前批。
  if (journal_allocator.needs_roll(eval.submit_size.get_encoded_length())) {
    return action_t::ROLL;
  // 超出字节阈值只说明应发出，实际时机还取决于写深度。
  } else if (eval.is_full) {
    return action_t::SUBMIT_FULL;
  } else {
    return action_t::SUBMIT_NOT_FULL;
  }
}

// 暂停接收新记录，安排旧批发出后再切换分配器。
RecordSubmitter::roll_segment_ertr::future<>
RecordSubmitter::roll_segment()
{
  LOG_PREFIX(RecordSubmitter::roll_segment);
  // 紧接段外写的换段也可能接到已经达到强制提交条件的批。
  ceph_assert(p_current_batch->needs_flush() ||
              is_available());
  // #1 block concurrent submissions due to rolling
  // 在任何异步等待之前设置共享通知，防止其他提交继续加入旧批。
  wait_available_promise = seastar::shared_promise<>();
  ceph_assert(!wait_unfull_flush_promise.has_value());
  return [FNAME, this] {
    // 已有记录绑定旧位置，必须先把它们交给原写入区域。
    if (p_current_batch->is_pending()) {
      // 名额用尽时等待完成路径腾出位置并代为发出旧批。
      if (state == state_t::FULL) {
        DEBUG("{} wait flush ...", get_name());
        // 仅换段流程等待这次发出，其他提交者继续等共享通知。
        wait_unfull_flush_promise = seastar::promise<>();
        return wait_unfull_flush_promise->get_future();
      } else { // IDLE/PENDING
        DEBUG("{} flush", get_name());
        // 有名额就立即发出，整批设备写的完成由各记录单独等待。
        flush_current_batch();
        return seastar::now();
      }
    } else {
      // 空批没有旧地址依赖，可以直接切换。
      assert(p_current_batch->is_empty());
      return seastar::now();
    }
  }().then_wrapped([FNAME, this](auto fut) {
    // 等待发出异常时跳过切换，留下错误标志并唤醒其他提交者。
    if (fut.failed()) {
      ERROR("{} rolling is skipped unexpectedly, available", get_name());
      has_io_error = true;
      wait_available_promise->set_value();
      wait_available_promise.reset();
      // 此分支自身返回就绪，后续可用性检查才能观察到失败。
      return roll_segment_ertr::now();
    } else {
      // start rolling in background
      // 后台启动后端切换，当前调用通过下方等待入口取得结果。
      std::ignore = journal_allocator.roll(
      ).safe_then([FNAME, this] {
        // good
        DEBUG("{} rolling done, available", get_name());
        assert(!has_io_error);
        // 切换成功后通知所有等待者重新检查写入条件。
        wait_available_promise->set_value();
        wait_available_promise.reset();
      }).handle_error(
        // 后端返回类型化错误时先标记失败再解除等待。
        crimson::ct_error::all_same_way([FNAME, this](auto e) {
          ERROR("{} got error {}, available", get_name(), e);
          has_io_error = true;
          wait_available_promise->set_value();
          wait_available_promise.reset();
          return seastar::now();
        })
      // 异常也必须解除共享等待，避免后续请求永久挂起。
      ).handle_exception([FNAME, this](auto e) {
        ERROR("{} got exception {}, available", get_name(), e);
        has_io_error = true;
        wait_available_promise->set_value();
        wait_available_promise.reset();
      });
      // wait for background rolling
      // 若切换已同步结束，此处直接按当前状态返回。
      return wait_available();
    }
  });
}

// 接管已经确认放得下的记录，选择单条直写或并入待写批。
RecordSubmitter::submit_ret
RecordSubmitter::submit(
    record_t&& record,
    bool with_atomic_roll_segment)
{
  LOG_PREFIX(RecordSubmitter::submit);
  // 可用性和区域容量由上层循环检查，提交本身不负责换段。
  ceph_assert(is_available());
  assert(check_action(record.size) != action_t::ROLL);
  // 移走记录前汇总段修改时间，环形分配器在此不做操作。
  journal_allocator.update_modify_time(record);
  // 重新计算整组对齐后的大小与有效字节占比。
  auto eval = p_current_batch->evaluate_submit(
      record.size, journal_allocator.get_block_size());
  // 有空闲名额就立即写，满深度时按占比、字节数或记录数判定是否封批。
  bool needs_flush = (
      // dispatch greedily while the device has free io slots; batching
      // kicks in only once io_depth_limit is reached
      state != state_t::FULL ||
      eval.submit_size.get_fullness() > preferred_fullness ||
      // RecordBatch::needs_flush()
      eval.is_full ||
      p_current_batch->get_num_records() + 1 >=
        p_current_batch->get_batch_capacity());
  // 空批且可立即发出时绕过共享通知，直接把写结果交给本条。
  if (p_current_batch->is_empty() &&
      needs_flush &&
      state != state_t::FULL) {
    // fast path with direct write
    // 先占用设备写名额，完成时无论成功失败都归还。
    increment_io();
    auto block_size = journal_allocator.get_block_size();
    // 以单条构造完整记录组，按后端块长计算元数据填充。
    auto rg = record_group_t(std::move(record), block_size);
    account_submission(rg);
    assert(stats.record_batch_stats.num_io ==
           stats.io_depth_stats.num_io);
    // 编码前保存长度，完成时要跳过元数据找到数据基址。
    record_group_size_t sizes = rg.size;
    // 组头记录的是此前有序确认的进度，当前写还未完成。
    auto to_write = p_current_batch->submit_pending_fast(
      std::move(rg),
      block_size,
      get_committed_to(),
      journal_allocator.get_nonce());
    DEBUG("{} fast submit {}, committed_to={}, outstanding_io={} ...",
          get_name(), sizes, get_committed_to(), num_outstanding_io);
    // 写入会推进分配器，必须提前保存本组起点和跨度。
    write_result_t result{
        journal_allocator.get_written_to(),
        to_write.length()};
    // 设备成功后才构造定位结果，错误沿原写入链返回。
    auto write_fut = journal_allocator.write(std::move(to_write)
    ).safe_then([mdlength=sizes.get_mdlength(), result] {
      return record_locator_t{
        result.start_seq.offset.add_offset(mdlength),
        result
      };
    }).finally([this] {
      // 归还名额时可能同步发出另一批等待中的记录。
      decrement_io_with_flush();
    });
    // 立即返回未加元数据的组起点，准确位置随异步结果返回。
    return {result.start_seq, std::move(write_fut)};
  }
  // indirect batched write
  std::optional<journal_seq_t> maybe_write_base;
  // 新批首次取址，后续记录须共享这一位置。
  if (p_current_batch->is_empty()) {
    maybe_write_base = journal_allocator.get_written_to();
  } else {
    assert(p_current_batch->get_write_base().has_value());
    // 待写期间若分配器已前移，本批的所有估算地址都会失效。
    assert(*p_current_batch->get_write_base() ==
           journal_allocator.get_written_to());
  }
  // 将记录移入收集批，保留本条对应的完成通知。
  auto ret = p_current_batch->add_pending(
    get_name(),
    std::move(record),
    journal_allocator.get_block_size(),
    maybe_write_base);
  // 达到发出条件后区分能否立即占用设备名额。
  if (needs_flush) {
    // 满深度时须等已有写完成才能发出本批。
    if (state == state_t::FULL) {
      // #2 block concurrent submissions due to lack of resource
      DEBUG("{} added with {} pending, outstanding_io={}, unavailable, wait flush ...",
            get_name(),
            p_current_batch->get_num_records(),
            num_outstanding_io);
      // 段外写调用者紧接着执行换段，由换段流程统一设置等待通知。
      if (with_atomic_roll_segment) {
        // wait_available_promise and wait_unfull_flush_promise
        // need to be delegated to the follow-up atomic roll_segment();
        assert(p_current_batch->is_pending());
      } else {
        // 普通提交先阻止继续入批，再等待释放名额的路径发出当前批。
        wait_available_promise = seastar::shared_promise<>();
        ceph_assert(!wait_unfull_flush_promise.has_value());
        wait_unfull_flush_promise = seastar::promise<>();
        // flush and mark available in background
        // 旧批发出即可恢复接收，无须等这批写完。
        std::ignore = wait_unfull_flush_promise->get_future(
        ).finally([FNAME, this] {
          DEBUG("{} flush done, available", get_name());
          wait_available_promise->set_value();
          wait_available_promise.reset();
        });
      }
    } else {
      DEBUG("{} added pending, flush", get_name());
      // 已有名额时立刻换出当前批并启动写入。
      flush_current_batch();
    }
  } else {
    // will flush later
    DEBUG("{} added with {} pending, outstanding_io={}",
          get_name(),
          p_current_batch->get_num_records(),
          num_outstanding_io);
    // 仍可合批时保留记录，下一次设备完成也会触发发出。
    assert(!p_current_batch->needs_flush());
  }
  return ret;
}

// 打开空间分配器，成功后将其选定的首个写点返回上层。
RecordSubmitter::open_ret
RecordSubmitter::open(store_index_t store_index, bool is_mkfs)
{
  // 新建标志透传给后端，由其决定是否恢复旧边界。
  return journal_allocator.open(is_mkfs
  ).safe_then([this, store_index](journal_seq_t ret) {
    LOG_PREFIX(RecordSubmitter::open);
    DEBUG("{} register metrics", get_name());
    stats = {};
    last_stats = {};
    namespace sm = seastar::metrics;
    std::vector<sm::label_instance> label_instances;
    label_instances.push_back(sm::label_instance("submitter", get_name()));
    label_instances.push_back(sm::label_instance("shard_store_index", std::to_string(store_index)));

    metrics.add_group(
      "journal",
      {
        sm::make_counter(
          "record_num",
          stats.record_batch_stats.num_io_grouped,
          sm::description("total number of records submitted"),
          label_instances
        ),
        sm::make_counter(
          "io_num",
          stats.io_depth_stats.num_io,
          sm::description("total number of io submitted"),
          label_instances
        ),
        sm::make_counter(
          "io_depth_num",
          stats.io_depth_stats.num_io_grouped,
          sm::description("total number of io depth"),
          label_instances
        ),
        sm::make_counter(
          "record_group_padding_bytes",
          stats.record_group_padding_bytes,
          sm::description("bytes of metadata padding when write record groups"),
          label_instances
        ),
        sm::make_counter(
          "record_group_metadata_bytes",
          stats.record_group_metadata_bytes,
          sm::description("bytes of raw metadata when write record groups"),
          label_instances
        ),
        sm::make_counter(
          "record_group_data_bytes",
          stats.data_bytes,
          sm::description("bytes of data when write record groups"),
          label_instances
        ),
      }
    );
    return ret;
  });
}

// 确认所有写入和切换都已收尾，再关闭分配器。
RecordSubmitter::close_ertr::future<>
RecordSubmitter::close()
{
  // 清除跨组提交进度，下次打开需要重新建立。
  committed_to = JOURNAL_SEQ_NULL;
  // 这里要求调用方已排空请求，不负责主动刷出遗留批次。
  ceph_assert(state == state_t::IDLE);
  ceph_assert(num_outstanding_io == 0);
  ceph_assert(p_current_batch != nullptr);
  ceph_assert(p_current_batch->is_empty());
  // 不允许仍有等待者时撤销错误状态。
  ceph_assert(!wait_available_promise.has_value());
  has_io_error = false;
  ceph_assert(!wait_unfull_flush_promise.has_value());
  metrics.clear();
  // 分段后端封段，环形后端写回头块，失败交给上层。
  return journal_allocator.close();
}

// 每次增减在途数后同步更新可用名额状态。
void RecordSubmitter::update_state()
{
  // 归零表示当前无设备写在途。
  if (num_outstanding_io == 0) {
    state = state_t::IDLE;
  // 尚未触顶时仍可直接发出下一组。
  } else if (num_outstanding_io < io_depth_limit) {
    state = state_t::PENDING;
  // 到达上限后新增记录只能先进入收集批。
  } else if (num_outstanding_io == io_depth_limit) {
    state = state_t::FULL;
  } else {
    // 超过配置深度说明名额记账失配，立即终止。
    ceph_abort_msg("fatal error: io-depth overflow");
  }
}

// 设备写收尾时将空出的名额交给待写批。
void RecordSubmitter::decrement_io_with_flush()
{
  LOG_PREFIX(RecordSubmitter::decrement_io_with_flush);
  assert(num_outstanding_io > 0);
  // 保存递减前状态，只有从满深度退出才可能有专门的发出等待者。
  auto prv_state = state;
  --num_outstanding_io;
  update_state();

  if (prv_state == state_t::FULL) {
    // 优先满足换段或强制提交对旧批发出的等待。
    if (wait_unfull_flush_promise.has_value()) {
      DEBUG("{} flush, resolve wait_unfull_flush_promise", get_name());
      assert(!p_current_batch->is_empty());
      assert(wait_available_promise.has_value());

      // Reset the pending flush promise before flushing, because
      // flush_current_batch() can re-enter decrement_io_with_flush().
      // Keep the original promise alive to notify the waiter.
      // 将承诺移到局部并清空成员，防止同步写完成重入时再次取走。
      auto promise = std::move(*wait_unfull_flush_promise);
      wait_unfull_flush_promise.reset();

      // 先换批并发出写，再通知等待者可切换区域或重新接收。
      flush_current_batch();
      promise.set_value();
      // 本轮空位已经使用，避免再次尝试发出。
      return;
    }
  } else {
    ceph_assert(!wait_unfull_flush_promise.has_value());
  }

  // dispatch the pending batch into the freed io slot instead of
  // waiting for the journal to fully drain (state == IDLE)
  // 没有显式等待者时也及时发出未满批，避免低流量下长期滞留。
  auto needs_flush = (
      !p_current_batch->is_empty() &&
      state != state_t::FULL);
  if (needs_flush) {
    DEBUG("{} flush", get_name());
    flush_current_batch();
  }
}

void RecordSubmitter::account_submission(
  const record_group_t& rg)
{
  stats.record_group_padding_bytes +=
    (rg.size.get_mdlength() - rg.size.get_raw_mdlength());
  stats.record_group_metadata_bytes += rg.size.get_raw_mdlength();
  stats.data_bytes += rg.size.dlength;
  stats.record_batch_stats.increment(rg.get_size());

  for (const record_t& r : rg.records) {
    auto src = r.trans_type;
    assert(is_modify_transaction(src));
    auto& trans_stats = get_by_src(stats.stats_by_src, src);
    ++(trans_stats.num_records);
    trans_stats.metadata_bytes += r.size.get_raw_mdlength();
    trans_stats.data_bytes += r.size.dlength;
  }
}

// 统一结算异步批写并回收槽位和在途名额。
void RecordSubmitter::finish_submit_batch(
  RecordBatch* p_batch,
  maybe_result_t maybe_result)
{
  assert(p_batch->is_submitting());
  // 先发布结果，使所有共享该批的记录都能结束等待。
  p_batch->set_result(maybe_result);
  // 归还槽位后再递减深度，因为递减可能立即需要一个新槽。
  free_batch_ptrs.push_back(p_batch);
  decrement_io_with_flush();
}

// 分离收集批并异步写出，记录调用者通过各自的共享结果等待。
void RecordSubmitter::flush_current_batch()
{
  LOG_PREFIX(RecordSubmitter::flush_current_batch);
  // 保存旧槽指针供写完成路径使用。
  RecordBatch* p_batch = p_current_batch;
  assert(p_batch->is_pending());
  p_current_batch = nullptr;
  // 发起设备写前切换到空槽，避免后来记录进入已封好的批。
  pop_free_batch();

  // 一整批只占一个设备写名额。
  increment_io();
  auto num = p_batch->get_num_records();
  const auto& rg = p_batch->get_record_group();
  assert(rg.get_size() == num);
  record_group_size_t sizes = rg.size;
  account_submission(rg);
  assert(stats.record_batch_stats.num_io ==
         stats.io_depth_stats.num_io);
  // 取当前提交边界和区域标记编码，组起点沿用首条入批时的值。
  auto encode_ret = p_batch->encode_batch(
    get_committed_to(), journal_allocator.get_nonce());
  // Note: rg is cleared
  auto write_base = encode_ret.write_base;
  auto write_len = encode_ret.bl.length();
  DEBUG("{} {} records, {}, write_to={}, committed_to={}, outstanding_io={} ...",
        get_name(), num, sizes,
        write_result_t{write_base, write_len},
        get_committed_to(), num_outstanding_io);
  // 发出前验证待写期间没有其他写越过预定位置。
  assert(write_base == journal_allocator.get_written_to());
  // 后台写由下列回调结算，调用者等待的是批内共享通知。
  std::ignore = journal_allocator.write(std::move(encode_ret.bl)
  ).safe_then([this, p_batch, FNAME, num, sizes, write_len] {
    TRACE("{} {} records, {}, write done",
          get_name(), num, sizes);
    // 正常完成用整组字节数唤醒等待者。
    finish_submit_batch(p_batch, write_len);
  }).handle_error(
    crimson::ct_error::all_same_way([this, p_batch, FNAME, num, sizes](auto e) {
      ERROR("{} {} records, {}, got error {}",
            get_name(), num, sizes, e);
      // 后端错误转为空结果，由各记录统一映射为输入输出错误。
      finish_submit_batch(p_batch, std::nullopt);
      return seastar::now();
    })
  ).handle_exception([this, p_batch, FNAME, num, sizes](auto e) {
    ERROR("{} {} records, {}, got exception {}",
          get_name(), num, sizes, e);
    // 非类型化异常同样结算整批，归还名额并释放等待者。
    finish_submit_batch(p_batch, std::nullopt);
  });
}

}
