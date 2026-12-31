// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ObjectCopyRequest.h"
#include "include/neorados/RADOS.hpp"
#include "common/errno.h"
#include "librados/snap_set_diff.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/deep_copy/Handler.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/AsyncOperation.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Utils.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::deep_copy::ObjectCopyRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace deep_copy {

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;
using librbd::util::get_image_ctx;

// 为单个目标对象固定跨版本复制参数并登记源端异步操作。
template <typename I>
ObjectCopyRequest<I>::ObjectCopyRequest(I *src_image_ctx,
                                        I *dst_image_ctx,
                                        librados::snap_t src_snap_id_start,
                                        librados::snap_t dst_snap_id_start,
                                        const SnapMap &snap_map,
                                        uint64_t dst_object_number,
                                        uint32_t flags, Handler* handler,
                                        Context *on_finish)
  : m_src_image_ctx(src_image_ctx),
    m_dst_image_ctx(dst_image_ctx), m_cct(dst_image_ctx->cct),
    m_src_snap_id_start(src_snap_id_start),
    m_dst_snap_id_start(dst_snap_id_start), m_snap_map(snap_map),
    m_dst_object_number(dst_object_number), m_flags(flags),
    m_handler(handler), m_on_finish(on_finish) {
  // 两端必须能访问数据池，后续还会直接取首个版本配对。
  ceph_assert(src_image_ctx->data_ctx.is_valid());
  ceph_assert(dst_image_ctx->data_ctx.is_valid());
  ceph_assert(!m_snap_map.empty());

  // 单独分配跟踪项，使源端刷新等待能覆盖整个对象请求。
  m_src_async_op = new io::AsyncOperation();
  // 将请求挂入源镜像的异步操作列表，所有结束路径在统一出口摘除。
  m_src_async_op->start_op(*get_image_ctx(m_src_image_ctx));

  // 分别复制数据池上下文，生命周期随本请求结束。
  m_src_io_ctx.dup(m_src_image_ctx->data_ctx);
  m_dst_io_ctx.dup(m_dst_image_ctx->data_ctx);

  // 按目标镜像命名规则定位对象，不复用源对象名。
  m_dst_oid = m_dst_image_ctx->get_object_name(dst_object_number);

  ldout(m_cct, 20) << "src_image_id=" << m_src_image_ctx->id
		   << ", dst_image_id=" << m_dst_image_ctx->id
	           << ", dst_oid=" << m_dst_oid
		   << ", src_snap_id_start=" << m_src_snap_id_start
		   << ", dst_snap_id_start=" << m_dst_snap_id_start
                   << ", snap_map=" << m_snap_map << dendl;
}

// 从源端版本差异开始重建这个目标对象。
template <typename I>
void ObjectCopyRequest<I>::send() {
  // 先确定哪些区间要读取，避免为每个快照读取完整对象。
  send_list_snaps();
}

// 将目标对象转换为镜像区间，并查询这些区间在各源版本中的变化。
template <typename I>
void ObjectCopyRequest<I>::send_list_snaps() {
  // image extents are consistent across src and dst so compute once
  // 从对象内零偏移覆盖整个对象，同时确定区间所属区域。
  std::tie(m_image_extents, m_image_area) = io::util::object_to_area_extents(
      m_dst_image_ctx, m_dst_object_number,
      {{0, m_dst_image_ctx->layout.object_size}});
  ldout(m_cct, 20) << "image_extents=" << m_image_extents
                   << " area=" << m_image_area << dendl;

  // 即使省去底层查询也经源工作队列回调，避免同步重入派发者。
  auto ctx = create_async_context_callback(
    *m_src_image_ctx, create_context_callback<
      ObjectCopyRequest, &ObjectCopyRequest<I>::handle_list_snaps>(this));
  // 已知数据干净时保留后续映射计算，跳过差异枚举。
  if ((m_flags & OBJECT_COPY_REQUEST_FLAG_EXISTS_CLEAN) != 0) {
    // skip listing the snaps if we know the destination exists and is clean,
    // but we do need to update the object-map
    // 以空差异进入正常处理路径。
    ctx->complete(0);
    return;
  }

  io::SnapIds snap_ids;
  // 为一个基线和全部候选版本预留空间。
  snap_ids.reserve(1 + m_snap_map.size());
  // 查询首项是比较基线，零也需保留。
  snap_ids.push_back(m_src_snap_id_start);
  // 按源版本顺序收集基线之后需要重建的版本。
  for (auto& [src_snap_id, _] : m_snap_map) {
    // 排除已加入的起点和更早版本。
    if (m_src_snap_id_start < src_snap_id) {
      snap_ids.push_back(src_snap_id);
    }
  }

  // 只列子镜像自身差异，避免把继承区间直接当成子镜像写入。
  auto list_snaps_flags = io::LIST_SNAPS_FLAG_DISABLE_LIST_FROM_PARENT;

  // 让本次查询独占一个空的差异结果集。
  m_snapshot_delta.clear();

  // 把镜像分派完成事件接回前面包装的异步回调。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, get_image_ctx(m_src_image_ctx), io::AIO_TYPE_GENERIC);
  // 传入区域、字节范围和版本列表，让源布局负责拆分查询。
  auto req = io::ImageDispatchSpec::create_list_snaps(
    *m_src_image_ctx, io::IMAGE_DISPATCH_LAYER_NONE, aio_comp,
    io::Extents{m_image_extents}, m_image_area, std::move(snap_ids),
    list_snaps_flags, &m_snapshot_delta, {});
  // 提交后等待差异表填充完毕。
  req->send();
}

// 在读取前用目标各版本的大小约束源差异。
template <typename I>
void ObjectCopyRequest<I>::handle_list_snaps(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 无法列出变化时不能推断哪些历史数据应保留。
  if (r < 0) {
    lderr(m_cct) << "failed to list snaps: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  ldout(m_cct, 20) << "snapshot_delta=" << m_snapshot_delta << dendl;

  // 先标记目标对象在各版本中是否可能存在。
  compute_dst_object_may_exist();
  // 从有效变化中提取数据区间并补充必要的父读取。
  compute_read_ops();

  // 开始按版本对逐项读取，空计划也走同一入口。
  send_read();
}

// 每次读取一个版本对，队列耗尽后统一生成写计划。
template <typename I>
void ObjectCopyRequest<I>::send_read() {
  // 初始无待读数据或最后一次读取返回时进入合并阶段。
  if (m_read_snaps.empty()) {
    // all snapshots have been read
    // 先区分有效数据和稀疏读空洞。
    merge_write_ops();
    // 再根据历史对象末端和父重叠确定清零及映射状态。
    compute_zero_ops();

    // 在实际数据写入之前处理对象映射。
    send_update_object_map();
    return;
  }

  // 队首保留到回调，以便用同一键找到返回缓冲区。
  auto index = *m_read_snaps.begin();
  auto& read_op = m_read_ops[index];
  // 没有数据区间时无需发读请求，仍需消费这个版本对。
  if (read_op.image_interval.empty()) {
    // nothing written to this object for this snapshot (must be trunc/remove)
    // 走成功回调推进队列，截断或删除稍后统一计算。
    handle_read(0);
    return;
  }

  // 单独复制读上下文，避免切换共享镜像的读取快照。
  auto io_context = m_src_image_ctx->duplicate_data_io_context();
  // 用版本对的第二项读取数据，第一项只确定变化归属。
  io_context->set_read_snap(index.second);

  // 把合并后的镜像区间转换为分派层接受的偏移长度列表。
  io::Extents image_extents{read_op.image_interval.begin(),
                            read_op.image_interval.end()};
  // 同时接收稀疏位置和紧密排列的有效数据。
  io::ReadResult read_result{&read_op.image_extent_map,
                             &read_op.out_bl};

  ldout(m_cct, 20) << "read: src_snap_seq=" << index.second << ", "
                   << "image_extents=" << image_extents << dendl;

  // 提示底层按顺序读取且不必缓存这批复制流量。
  int op_flags = (LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL |
                  LIBRADOS_OP_FLAG_FADVISE_NOCACHE);

  int read_flags = 0;
  // 读取其他快照时不能按当前打开版本的大小裁掉历史尾部。
  if (index.second != m_src_image_ctx->snap_id) {
    read_flags |= io::READ_FLAG_DISABLE_CLIPPING;
  }

  // 将读取结果交给仍持有队首版本对的请求。
  auto ctx = create_context_callback<
    ObjectCopyRequest<I>, &ObjectCopyRequest<I>::handle_read>(this);
  // 以镜像读类型登记这一次异步完成事件。
  auto aio_comp = io::AioCompletion::create_and_start(
    ctx, get_image_ctx(m_src_image_ctx), io::AIO_TYPE_READ);

  // 从内部读分派层开始，传入指定版本和稀疏结果容器。
  auto req = io::ImageDispatchSpec::create_read(
    *m_src_image_ctx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, aio_comp,
    std::move(image_extents), m_image_area, std::move(read_result),
    io_context, op_flags, read_flags, {});
  // 读取完成之前不推进版本队列。
  req->send();
}

// 处理一次读取结果，成功时保留数据并推进待读队列。
template <typename I>
void ObjectCopyRequest<I>::handle_read(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 读失败时还没有提交本对象的映射和数据写入。
  if (r < 0) {
    lderr(m_cct) << "failed to read from source object: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 迁移等调用可以不提供统计接收者。
  if (m_handler != nullptr) {
    auto index = *m_read_snaps.begin();
    auto& read_op = m_read_ops[index];
    // 按实际缓冲区字节数统计，稀疏空洞不计入读流量。
    m_handler->handle_read(read_op.out_bl.length());
  }

  // 成功回调必须对应尚未移出的队首。
  ceph_assert(!m_read_snaps.empty());
  // 只移除排队键，合并写入仍要访问读结果。
  m_read_snaps.erase(m_read_snaps.begin());

  // 继续读取下一版本或进入合并阶段。
  send_read();
}

// 逐版提交目标对象映射更新，处理无需异步提交的 HEAD 分支。
template <typename I>
void ObjectCopyRequest<I>::send_update_object_map() {
  // 功能未启用或没有状态待写时，直接准备对象数据。
  if (!m_dst_image_ctx->test_features(RBD_FEATURE_OBJECT_MAP) ||
      m_dst_object_state.empty()) {
    process_copyup();
    return;
  }

  // 先持所有权共享锁稳定独占锁入口，再持镜像共享锁稳定映射指针。
  m_dst_image_ctx->owner_lock.lock_shared();
  m_dst_image_ctx->image_lock.lock_shared();
  // 功能位存在仍可能碰到后台释放锁后映射已被卸下。
  if (m_dst_image_ctx->object_map == nullptr) {
    // possible that exclusive lock was lost in background
    lderr(m_cct) << "object map is not initialized" << dendl;

    // 按逆序释放两把锁，避免带锁通知上层失败。
    m_dst_image_ctx->image_lock.unlock_shared();
    m_dst_image_ctx->owner_lock.unlock_shared();
    // 缺少映射实例按参数无效结束，不继续写数据。
    finish(-EINVAL);
    return;
  }

  // 每次取最早待处理的源版本，转换成目标快照编号。
  auto &dst_object_state = *m_dst_object_state.begin();
  auto it = m_snap_map.find(dst_object_state.first);
  // 每个待更新状态都必须能找到对应配对。
  ceph_assert(it != m_snap_map.end());
  // 只更新列表首项代表的目标版本，后面的编号属于历史。
  auto dst_snap_id = it->second.front();
  auto object_state = dst_object_state.second;
  // 提交前消费该状态，回调只需检查是否还有下一项。
  m_dst_object_state.erase(m_dst_object_state.begin());

  ldout(m_cct, 20) << "dst_snap_id=" << dst_snap_id << ", object_state="
                   << static_cast<uint32_t>(object_state) << dendl;

  int r;
  // 为本次映射更新登记独占锁在途操作，释放锁流程会等待它。
  auto finish_op_ctx = start_lock_op(m_dst_image_ctx->owner_lock, &r);
  // 登记被拒绝时不能继续使用刚读取的映射。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    // 先退出两层共享锁再传递独占锁返回的错误。
    m_dst_image_ctx->image_lock.unlock_shared();
    m_dst_image_ctx->owner_lock.unlock_shared();
    finish(r);
    return;
  }

  // 保存独立的跟踪回调，即使状态机在处理结果时销毁也可注销。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      // 先按映射结果继续复制或失败收尾。
      handle_update_object_map(r);
      // 单独结束本次锁操作计数，零不覆盖业务结果。
      finish_op_ctx->complete(0);
    });

  // 保存镜像指针供提交后解锁，届时请求可能已被销毁。
  auto dst_image_ctx = m_dst_image_ctx;
  // 对一个目标对象提交状态变更，返回值表示是否安排了回调。
  bool sent = dst_image_ctx->object_map->template aio_update<
    Context, &Context::complete>(dst_snap_id, m_dst_object_number, object_state,
                                 {}, {}, false, ctx);

  // NOTE: state machine might complete before we reach here
  // 提交后逆序解锁，不跨异步等待持有本地共享锁。
  dst_image_ctx->image_lock.unlock_shared();
  dst_image_ctx->owner_lock.unlock_shared();
  // HEAD 超出映射范围或无需变更时可能没有异步回调。
  if (!sent) {
    ceph_assert(dst_snap_id == CEPH_NOSNAP);
    // 解锁后手动补一次成功通知，同时归还锁操作计数。
    ctx->complete(0);
  }
}

// 映射更新成功才允许继续下一版或准备数据。
template <typename I>
void ObjectCopyRequest<I>::handle_update_object_map(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 映射失败立即结束，已经更新的版本不会在此撤销。
  if (r < 0) {
    lderr(m_cct) << "failed to update object map: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 还有待写状态时逐个提交，避免多个版本并行推进。
  if (!m_dst_object_state.empty()) {
    send_update_object_map();
    return;
  }

  // 映射阶段结束后才把稀疏数据交给分派层。
  process_copyup();
}

// 区分空计划与实际复制，并允许目标分派层预处理内容。
template <typename I>
void ObjectCopyRequest<I>::process_copyup() {
  // 没有写入、截断或置零时无需提交对象操作。
  if (m_snapshot_sparse_bufferlist.empty()) {
    // no data to copy or truncate/zero. only the copyup state machine cares
    // about whether the object exists or not, and it always copies from
    // snap id 0.
    // 增量无变化返回成功，从零开始则用不存在通知写时复制路径重新判断。
    finish(m_src_snap_id_start > 0 ? 0 : -ENOENT);
    return;
  }

  ldout(m_cct, 20) << dendl;

  // let dispatch layers have a chance to process the data but
  // assume that the dispatch layer will only touch the sparse bufferlist
  // 将所有版本的稀疏缓冲区交给目标对象分派层原地处理。
  auto r = m_dst_image_ctx->io_object_dispatcher->prepare_copyup(
    m_dst_object_number, &m_snapshot_sparse_bufferlist);
  // 准备失败时停止写入，之前的映射更新已经执行。
  if (r < 0) {
    lderr(m_cct) << "failed to prepare copyup data: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 从最早有操作的版本开始提交。
  send_write_object();
}

// 将一个版本的稀疏段编成带历史快照上下文的目标对象写操作。
template <typename I>
void ObjectCopyRequest<I>::send_write_object() {
  // 每轮只消费有待写计划的首个版本。
  ceph_assert(!m_snapshot_sparse_bufferlist.empty());
  auto& sparse_bufferlist = m_snapshot_sparse_bufferlist.begin()->second;

  // 共享锁下检查源父指针，避免与父镜像切换同时读取。
  m_src_image_ctx->image_lock.lock_shared();
  // 从零复制有父镜像的源时，整对象清零要防止重新读出父数据。
  bool hide_parent = (m_src_snap_id_start == 0 &&
                      m_src_image_ctx->parent != nullptr);
  // 只保留判断结果，组装写操作时无需继续持锁。
  m_src_image_ctx->image_lock.unlock_shared();

  // retrieve the destination snap context for the op
  SnapIds dst_snap_ids;
  // 没有更早目标快照时使用序列零和空快照列表。
  librados::snap_t dst_snap_seq = 0;
  // 取最早尚未写入的源版本作为映射键。
  librados::snap_t src_snap_seq = m_snapshot_sparse_bufferlist.begin()->first;
  // 非零源版本必须从配对表中恢复目标历史。
  if (src_snap_seq != 0) {
    auto snap_map_it = m_snap_map.find(src_snap_seq);
    ceph_assert(snap_map_it != m_snap_map.end());

    // 先用当前目标版本检查对象号是否在其容量范围内。
    auto dst_snap_id = snap_map_it->second.front();
    auto dst_may_exist_it = m_dst_object_may_exist.find(dst_snap_id);
    ceph_assert(dst_may_exist_it != m_dst_object_may_exist.end());
    // 目标版本容不下该对象时，只允许存在一段整对象清零计划。
    if (!dst_may_exist_it->second && !sparse_bufferlist.empty()) {
      // if the object cannot exist, the only valid op is to remove it
      ldout(m_cct, 20) << "object DNE: src_snap_seq=" << src_snap_seq << dendl;
      // 核对区间数量、状态和字节范围，拒绝向越界版本写数据。
      ceph_assert(sparse_bufferlist.ext_count() == 1U);
      ceph_assert(sparse_bufferlist.begin().get_val().state ==
                    io::SPARSE_EXTENT_STATE_ZEROED &&
                  sparse_bufferlist.begin().get_off() == 0 &&
                  sparse_bufferlist.begin().get_len() ==
                    m_dst_image_ctx->layout.object_size);
    }

    // write snapshot context should be before actual snapshot
    ceph_assert(!snap_map_it->second.empty());
    // 跳过当前目标版本本身，让本轮内容成为该版本可见的数据。
    auto dst_snap_ids_it = snap_map_it->second.begin();
    ++dst_snap_ids_it;

    // 保留所有更早目标快照，包括没有显式源配对的快照。
    dst_snap_ids = SnapIds{dst_snap_ids_it, snap_map_it->second.end()};
    // 有历史时用其中最新的编号作为写快照序列。
    if (!dst_snap_ids.empty()) {
      dst_snap_seq = dst_snap_ids.front();
    }
    // HEAD 标记不能充当历史写序列。
    ceph_assert(dst_snap_seq != CEPH_NOSNAP);
  }

  ldout(m_cct, 20) << "src_snap_seq=" << src_snap_seq << ", "
                   << "dst_snap_seq=" << dst_snap_seq << ", "
                   << "dst_snaps=" << dst_snap_ids << dendl;

  librados::ObjectWriteOperation op;

  // 判断是否需要迁移专用的并发写保护。
  bool migration = ((m_flags & OBJECT_COPY_REQUEST_FLAG_MIGRATION) != 0);
  // 迁移时将序列断言与数据修改放进同一对象操作。
  if (migration) {
    ldout(m_cct, 20) << "assert_snapc_seq=" << dst_snap_seq << dendl;
    // 对象不存在时允许写入，否则写序列须大于已有快照集序列，防止覆盖并发进度。
    cls_client::assert_snapc_seq(&op, dst_snap_seq,
                                 cls::rbd::ASSERT_SNAPC_SEQ_GT_SNAPSET_SEQ);
  }

  // 遍历当前版本的对象内字节段，将各段拼入同一请求。
  for (auto& sbe : sparse_bufferlist) {
    switch (sbe.get_val().state) {
    // 有效数据按目标对象内偏移写入。
    case io::SPARSE_EXTENT_STATE_DATA:
      ldout(m_cct, 20) << "write op: " << sbe.get_off() << "~"
                       << sbe.get_len() << dendl;
      // 移交该段缓冲区，避免再次拼装整对象。
      op.write(sbe.get_off(), std::move(sbe.get_val().bl));
      // 为本段写入附加顺序访问和免缓存提示。
      op.set_op_flags2(LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL |
                       LIBRADOS_OP_FLAG_FADVISE_NOCACHE);
      break;
    case io::SPARSE_EXTENT_STATE_ZEROED:
      // 到达对象物理末端的零段可用截断或删除表示。
      if (sbe.get_off() + sbe.get_len() ==
            m_dst_image_ctx->layout.object_size) {
        // 从零开始且覆盖对象末端时，整个对象都应读为零。
        if (sbe.get_off() == 0) {
          // 从零复制且源有父镜像时保留空对象，避免删除后暴露父数据。
          if (hide_parent) {
            ldout(m_cct, 20) << "create+truncate op" << dendl;
            // 非排他创建允许目标已存在，再将已有内容截到零字节。
            op.create(false);
            op.truncate(0);
          } else {
            ldout(m_cct, 20) << "remove op" << dendl;
            // 其他整对象清零直接提交删除。
            op.remove();
          }
        } else {
          ldout(m_cct, 20) << "trunc op: " << sbe.get_off() << dendl;
          // 保留前缀，将对象长度缩至零段起点。
          op.truncate(sbe.get_off());
        }
      } else {
        ldout(m_cct, 20) << "zero op: " << sbe.get_off() << "~"
                         << sbe.get_len() << dendl;
        // 内部零段后仍有内容，只清除指定偏移和长度。
        op.zero(sbe.get_off(), sbe.get_len());
      }
      break;
    default:
      // 差异中的不存在状态不应进入写操作列表。
      ceph_abort();
    }
  }

  // 迁移断言本身占一项，没有实际修改时无需发往数据池。
  if (op.size() == (migration ? 1 : 0)) {
    // 复用成功路径消费本版计划。
    handle_write_object(0);
    return;
  }

  int r;
  Context *finish_op_ctx;
  {
    // 只在检查并登记独占锁操作时持有目标所有权共享锁。
    std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
    // 跟踪回调负责覆盖随后的异步写入期。
    finish_op_ctx = start_lock_op(m_dst_image_ctx->owner_lock, &r);
  }
  // 释放本地共享锁后再处理独占锁拒绝，当前版本尚未提交。
  if (finish_op_ctx == nullptr) {
    lderr(m_cct) << "lost exclusive lock" << dendl;
    finish(r);
    return;
  }

  // 让业务回调先推进版本，再注销当前写的独占锁计数。
  auto ctx = new LambdaContext([this, finish_op_ctx](int r) {
      handle_write_object(r);
      finish_op_ctx->complete(0);
    });
  // 将状态机回调包装成数据池异步完成句柄。
  librados::AioCompletion *comp = create_rados_callback(ctx);
  // 显式指定写序列及历史快照列表，使各版写入保留旧内容。
  r = m_dst_io_ctx.aio_operate(m_dst_oid, comp, &op, dst_snap_seq, dst_snap_ids,
                               nullptr);
  // 这里仅断言成功提交，写结果由回调判断。
  ceph_assert(r == 0);
  // 释放调用方句柄引用，不等待异步写完成。
  comp->release();
}

// 判定当前版本是否可以消费，随后串行推进写入。
template <typename I>
void ObjectCopyRequest<I>::handle_write_object(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // 目标对象已不存在时按成功处理，例如重复删除。
  if (r == -ENOENT) {
    r = 0;
  // 序列冲突按并发复制已推进处理，不重发这一版。
  } else if (r == -ERANGE) {
    ldout(m_cct, 10) << "concurrent deep copy" << dendl;
    r = 0;
  }
  // 其他写错误直接结束，不撤销已完成的早期版本。
  if (r < 0) {
    lderr(m_cct) << "failed to write to destination object: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 只有成功或可忽略结果才丢弃当前版本的稀疏计划。
  m_snapshot_sparse_bufferlist.erase(m_snapshot_sparse_bufferlist.begin());
  // 后续版本依赖前一版结果，每次只提交一个。
  if (!m_snapshot_sparse_bufferlist.empty()) {
    send_write_object();
    return;
  }

  // 最后一版处理完毕，进入源端跟踪清理。
  finish(0);
}

// 在目标所有权锁保护下获取一次操作的完成凭据。
template <typename I>
Context *ObjectCopyRequest<I>::start_lock_op(ceph::shared_mutex &owner_lock,
					     int* r) {
  // 调用者须持目标镜像自己的所有权锁。
  ceph_assert(ceph_mutex_is_locked(m_dst_image_ctx->owner_lock));
  // 未配置独占锁时返回空操作回调，沿用相同完成路径。
  if (m_dst_image_ctx->exclusive_lock == nullptr) {
    return new LambdaContext([](int r) {});
  }
  // 由独占锁判断是否接收新操作，拒绝时写入错误码并返回空指针。
  return m_dst_image_ctx->exclusive_lock->start_op(r);
}

// 按变化归属与实际读取版本聚合数据，并决定是否补读父区间。
template <typename I>
void ObjectCopyRequest<I>::compute_read_ops() {
  ldout(m_cct, 20) << dendl;

  // 在源镜像共享锁下读取父指针，只保存是否需要考虑继承数据。
  m_src_image_ctx->image_lock.lock_shared();
  // 增量复制已有基线，仅从零开始才检查初始缺失区间。
  bool read_from_parent = (m_src_snap_id_start == 0 &&
                           m_src_image_ctx->parent != nullptr);
  m_src_image_ctx->image_lock.unlock_shared();

  // 单独记录是否仅见不存在区间，以决定能否继续依靠父镜像。
  bool only_dne_extents = true;
  // 收集尚未按父重叠边界裁剪的镜像字节段。
  interval_set<uint64_t> dne_image_interval;

  // compute read ops for any data sections or for any extents that we need to
  // read from our parent
  // 每个键指定变化应写入的版本和可读取内容的版本。
  for (auto& [key, image_intervals] : m_snapshot_delta) {
    io::WriteReadSnapIds write_read_snap_ids{key};

    // advance the src write snap id to the first valid snap id
    // 基线之后的变化先检查对应目标版本是否容得下该对象。
    if (write_read_snap_ids.first > m_src_snap_id_start) {
      // don't attempt to read from snapshots that shouldn't exist in
      // case the OSD fails to give a correct snap list
      // 用变化归属版本查询配对，不能用实际读取版本代替。
      auto snap_map_it = m_snap_map.find(write_read_snap_ids.first);
      ceph_assert(snap_map_it != m_snap_map.end());
      auto dst_snap_seq = snap_map_it->second.front();

      // 按配对首项查目标容量判断。
      auto dst_may_exist_it = m_dst_object_may_exist.find(dst_snap_seq);
      ceph_assert(dst_may_exist_it != m_dst_object_may_exist.end());
      // 目标版本越界时忽略该组读区间，旧对象清理由置零阶段决定。
      if (!dst_may_exist_it->second) {
        ldout(m_cct, 20) << "DNE snapshot: " << write_read_snap_ids.first
                         << dendl;
        continue;
      }
    }

    // 同一版本对可能同时包含数据、显式零和不存在的区间。
    for (auto& image_interval : image_intervals) {
      auto state = image_interval.get_val().state;
      switch (state) {
      case io::SPARSE_EXTENT_STATE_DNE:
        // 只收集初始缺失且可能由父镜像继承的区间。
        if (write_read_snap_ids == io::INITIAL_WRITE_READ_SNAP_IDS &&
            read_from_parent) {
          // special-case for DNE initial object-extents since when flattening
          // we need to read data from the parent images extents
          ldout(m_cct, 20) << "DNE extent: "
                           << image_interval.get_off() << "~"
                           << image_interval.get_len() << dendl;
          // 先记录候选范围，稍后结合是否展平和父重叠判断。
          dne_image_interval.insert(
            image_interval.get_off(), image_interval.get_len());
        }
        break;
      case io::SPARSE_EXTENT_STATE_ZEROED:
        // 显式置零也会改变继承关系，但无需读取零字节内容。
        only_dne_extents = false;
        break;
      case io::SPARSE_EXTENT_STATE_DATA:
        ldout(m_cct, 20) << "read op: "
                         << "snap_ids=" << write_read_snap_ids << " "
                         << image_interval.get_off() << "~"
                         << image_interval.get_len() << dendl;
        // 将同一版本对的有效数据段取并集，避免重复读重叠部分。
        m_read_ops[write_read_snap_ids].image_interval.union_insert(
          image_interval.get_off(), image_interval.get_len());
        // 已有实际数据，初始缺失段可能需要随对象一起补齐。
        only_dne_extents = false;
        break;
      default:
        // 未知稀疏状态无法转换成可靠的读取计划。
        ceph_abort();
        break;
      }
    }
  }

  // 展平要求即使所有区间都不存在也检查父数据。
  bool flatten = ((m_flags & OBJECT_COPY_REQUEST_FLAG_FLATTEN) != 0);
  // 非展平时，只有还存在数据或显式零段才需补读初始缺失部分。
  if (!dne_image_interval.empty() && (!only_dne_extents || flatten)) {
    // 将继承内容归入首个映射版本。
    auto snap_map_it = m_snap_map.begin();
    ceph_assert(snap_map_it != m_snap_map.end());

    auto src_snap_seq = snap_map_it->first;
    // 以该版本同时作为变化归属和实际读取快照。
    WriteReadSnapIds write_read_snap_ids{src_snap_seq, src_snap_seq};

    // prepare to prune the extents to the maximum parent overlap
    // 共享锁覆盖该版本的父重叠查询和区间裁剪。
    std::shared_lock image_locker(m_src_image_ctx->image_lock);
    uint64_t raw_overlap = 0;
    // 查询首版从父镜像继承的原始字节范围。
    int r = m_src_image_ctx->get_parent_overlap(src_snap_seq, &raw_overlap);
    // 查询失败只记日志，本轮不添加父读取。
    if (r < 0) {
      ldout(m_cct, 5) << "failed getting parent overlap for snap_id: "
                      << src_snap_seq << ": " << cpp_strerror(r) << dendl;
    // 重叠为零时没有任何可继承字节。
    } else if (raw_overlap > 0) {
      ldout(m_cct, 20) << "raw_overlap=" << raw_overlap << dendl;
      io::Extents parent_extents;
      // 将缺失区间转换成可原地裁剪的偏移长度列表。
      for (auto [image_offset, image_length] : dne_image_interval) {
        parent_extents.emplace_back(image_offset, image_length);
      }
      // 按所属镜像区域裁去父重叠以外的部分。
      m_src_image_ctx->prune_parent_extents(parent_extents, m_image_area,
                                            raw_overlap, false);
      // 仅将裁剪后仍有父数据的区间加入首版读取。
      for (auto [image_offset, image_length] : parent_extents) {
        ldout(m_cct, 20) << "parent read op: "
                         << "snap_ids=" << write_read_snap_ids << " "
                         << image_offset << "~" << image_length << dendl;
        // 与首版本身已有的读区间去重合并。
        m_read_ops[write_read_snap_ids].image_interval.union_insert(
          image_offset, image_length);
      }
    }
  }

  // 按映射键顺序构造队列，读结果仍保存在原表中。
  for (auto& [write_read_snap_ids, _] : m_read_ops) {
    m_read_snaps.push_back(write_read_snap_ids);
  }
}

// 将稀疏读返回的镜像区间和连续缓冲区转换为目标对象写入。
template <typename I>
void ObjectCopyRequest<I>::merge_write_ops() {
  ldout(m_cct, 20) << dendl;

  // 不同读取版本可把变化合并到同一源写入版本。
  for (auto& [write_read_snap_ids, read_op] : m_read_ops) {
    auto src_snap_seq = write_read_snap_ids.first;

    // convert the resulting sparse image extent map to an interval ...
    // 按变化归属累积真正有数据的镜像范围。
    auto& image_data_interval = m_dst_data_interval[src_snap_seq];
    // 合并读回的位置表，空洞不占返回缓冲区的空间。
    for (auto [image_offset, image_length] : read_op.image_extent_map) {
      image_data_interval.union_insert(image_offset, image_length);
    }

    // ... and compute the difference between it and the image extents since
    // that indicates zeroed extents
    interval_set<uint64_t> intersection;
    // 只扣除本次请求内已知有数据的部分。
    intersection.intersection_of(read_op.image_interval, image_data_interval);
    // 剩余请求区间即稀疏读未返回数据的位置。
    read_op.image_interval.subtract(intersection);

    // 把这些空洞加入该版待清零集合，稍后还要排除其他读回的数据。
    for (auto& [image_offset, image_length] : read_op.image_interval) {
      ldout(m_cct, 20) << "src_snap_seq=" << src_snap_seq << ", "
                       << "inserting sparse-read zero " << image_offset << "~"
                       << image_length << dendl;
      m_dst_zero_interval[src_snap_seq].union_insert(
        image_offset, image_length);
    }

    // 每次读取的有效数据从其缓冲区首字节开始消费。
    uint64_t buffer_offset = 0;
    // 沿返回位置表顺序取数据，跨洞时不增加缓冲区偏移。
    for (auto [image_offset, image_length] : read_op.image_extent_map) {
      // convert image extents back to object extents for the write op
      striper::LightweightObjectExtents object_extents;
      // 按目标布局将当前镜像字节段还原为对象内区间。
      io::util::area_to_object_extents(m_dst_image_ctx, image_offset,
                                       image_length, m_image_area,
                                       buffer_offset, &object_extents);
      // 一个镜像段可拆成多个目标条带，逐段截取对应数据。
      for (auto& object_extent : object_extents) {
        ldout(m_cct, 20) << "src_snap_seq=" << src_snap_seq << ", "
                         << "object_offset=" << object_extent.offset << ", "
                         << "object_length=" << object_extent.length << dendl;

        bufferlist sub_bl;
        // 按紧密排列的缓冲区偏移取子串，不能使用镜像地址。
        sub_bl.substr_of(read_op.out_bl, buffer_offset, object_extent.length);

        // 写计划使用目标对象内偏移，按源写入版本聚合。
        m_snapshot_sparse_bufferlist[src_snap_seq].insert(
          object_extent.offset, object_extent.length,
          {io::SPARSE_EXTENT_STATE_DATA, object_extent.length,\
           std::move(sub_bl)});

        // 只按已取出的有效字节数推进读缓冲区游标。
        buffer_offset += object_extent.length;
      }
    }
  }
}

// 按版本模拟对象存在性和末端变化，补齐清零操作与对象映射状态。
template <typename I>
void ObjectCopyRequest<I>::compute_zero_ops() {
  ldout(m_cct, 20) << dendl;

  // 共享锁下读取源父关系，确定是否需要考虑遮蔽父数据。
  m_src_image_ctx->image_lock.lock_shared();
  bool hide_parent = (m_src_snap_id_start == 0 &&
                      m_src_image_ctx->parent != nullptr);
  m_src_image_ctx->image_lock.unlock_shared();

  // ensure we have a zeroed interval for each snapshot
  // 即使某一版未读到空洞，也要计算其对象状态。
  for (auto& [src_snap_seq, _] : m_snap_map) {
    // 基线已经存在，只为后续版本补空集合。
    if (m_src_snap_id_start < src_snap_seq) {
      m_dst_zero_interval[src_snap_seq];
    }
  }

  // exists if copying from an arbitrary snapshot w/o any deltas in the
  // start snapshot slot (i.e. DNE)
  // 增量起点没有对应差异项时，先按对象在基线存在推算。
  bool object_exists = (
      m_src_snap_id_start > 0 &&
      m_snapshot_delta.count({m_src_snap_id_start, m_src_snap_id_start}) == 0);
  // 仅启用快速差异的目标才区分存在且干净的状态。
  bool fast_diff = m_dst_image_ctx->test_features(RBD_FEATURE_FAST_DIFF);
  // 从零开始累计已知的对象末端字节偏移。
  uint64_t prev_end_size = 0;

  // compute zero ops from the zeroed intervals
  // 按源版本递增处理，继承上一轮的存在性和末端位置。
  for (auto &it : m_dst_zero_interval) {
    auto src_snap_seq = it.first;
    auto &zero_interval = it.second;

    // 从源版本找出当前目标快照，供容量与父重叠判断使用。
    auto snap_map_it = m_snap_map.find(src_snap_seq);
    ceph_assert(snap_map_it != m_snap_map.end());
    auto dst_snap_seq = snap_map_it->second.front();

    // 按目标编号查容量限制，避免把缩容误判成无变化。
    auto dst_may_exist_it = m_dst_object_may_exist.find(dst_snap_seq);
    ceph_assert(dst_may_exist_it != m_dst_object_may_exist.end());
    // 前版存在而本版越界时生成整对象清零并重置历史末端。
    if (!dst_may_exist_it->second && object_exists) {
      ldout(m_cct, 5) << "object DNE for snap_id: " << dst_snap_seq << dendl;
      // 用覆盖完整对象的零段表示移除需求，具体操作在写入时选择。
      m_snapshot_sparse_bufferlist[src_snap_seq].insert(
        0, m_dst_image_ctx->layout.object_size,
        {io::SPARSE_EXTENT_STATE_ZEROED, m_dst_image_ctx->layout.object_size});
      // 下一版从不存在且长度为零的状态继续推算。
      object_exists = false;
      prev_end_size = 0;
      // 越界版本不再添加局部写入或存在标记。
      continue;
    }

    // 只有仍需遮蔽父内容时才继续核实目标重叠。
    if (hide_parent) {
      // 持目标镜像共享锁查询当前版本的父范围并按区域裁剪。
      std::shared_lock image_locker{m_dst_image_ctx->image_lock};
      uint64_t raw_overlap = 0;
      uint64_t object_overlap = 0;
      // 目标版本的继承范围决定空对象是否必须保留。
      int r = m_dst_image_ctx->get_parent_overlap(dst_snap_seq, &raw_overlap);
      // 查询失败只记录日志，对象重叠量保留零值。
      if (r < 0) {
        ldout(m_cct, 5) << "failed getting parent overlap for snap_id: "
                        << dst_snap_seq << ": " << cpp_strerror(r) << dendl;
      // 原始重叠非零仍需确认本对象的条带与之相交。
      } else if (raw_overlap > 0) {
        auto parent_extents = m_image_extents;
        // 裁剪区间副本，保留原始范围供后续版本使用。
        object_overlap = m_dst_image_ctx->prune_parent_extents(
            parent_extents, m_image_area, raw_overlap, false);
      }
      // 一旦没有对象重叠，本轮及后续推算不再要求遮蔽父数据。
      if (object_overlap == 0) {
        ldout(m_cct, 20) << "no parent overlap" << dendl;
        hide_parent = false;
      }
    }

    // collect known zeroed extents from the snapshot delta for the current
    // src snapshot. If this is the first snapshot, we might need to handle
    // the whiteout case if it overlaps with the parent
    // 首版需要额外检查初始零段是否遮蔽了父数据。
    auto first_src_snap_id = m_snap_map.begin()->first;
    // 仅首版需要遮蔽时从编号零开始扫描，否则直接定位本版。
    auto snapshot_delta_it = m_snapshot_delta.lower_bound(
      {(hide_parent && src_snap_seq == first_src_snap_id ?
         0 : src_snap_seq), 0});
    // 遍历变化归属不超过本版的版本对，避免提前消费后续清零。
    for (; snapshot_delta_it != m_snapshot_delta.end() &&
           snapshot_delta_it->first.first <= src_snap_seq;
         ++snapshot_delta_it) {
      auto& write_read_snap_ids = snapshot_delta_it->first;
      auto& image_intervals = snapshot_delta_it->second;
      // 逐段区分显式零和已由其他阶段处理的状态。
      for (auto& image_interval : image_intervals) {
        auto state = image_interval.get_val().state;
        switch (state) {
        case io::SPARSE_EXTENT_STATE_ZEROED:
          // 普通版本的显式置零必须与稀疏读空洞合并。
          if (write_read_snap_ids != io::INITIAL_WRITE_READ_SNAP_IDS) {
            ldout(m_cct, 20) << "zeroed extent: "
                             << "src_snap_seq=" << src_snap_seq << " "
                             << image_interval.get_off() << "~"
                             << image_interval.get_len() << dendl;
            zero_interval.union_insert(
              image_interval.get_off(), image_interval.get_len());
          // 初始零段仅在需要挡住父数据时加入。
          } else if (hide_parent &&
                     write_read_snap_ids == io::INITIAL_WRITE_READ_SNAP_IDS) {
            ldout(m_cct, 20) << "zeroed (hide parent) extent: "
                             << "src_snap_seq=" << src_snap_seq << "  "
                             << image_interval.get_off() << "~"
                             << image_interval.get_len() << dendl;
            zero_interval.union_insert(
              image_interval.get_off(), image_interval.get_len());
          }
          break;
        // 缺失区间和数据区间在此不额外生成清零。
        case io::SPARSE_EXTENT_STATE_DNE:
        case io::SPARSE_EXTENT_STATE_DATA:
          break;
        default:
          // 未识别状态无法推导清零策略。
          ceph_abort();
          break;
        }
      }
    }

    // subtract any data intervals from our zero intervals
    // 同版数据优先，避免把补读到的内容再次清掉。
    auto& data_interval = m_dst_data_interval[src_snap_seq];
    interval_set<uint64_t> intersection;
    // 只移除两集合共有的字节，保留其余待清零范围。
    intersection.intersection_of(zero_interval, data_interval);
    zero_interval.subtract(intersection);

    // update end_size if there are writes into higher offsets
    // 先继承前一版本的末端，再考虑本版新写入的扩展。
    uint64_t end_size = prev_end_size;
    auto iter = m_snapshot_sparse_bufferlist.find(src_snap_seq);
    // 有稀疏写计划时检查每一段的对象内结束位置。
    if (iter != m_snapshot_sparse_bufferlist.end()) {
      for (auto &sparse_bufferlist : iter->second) {
        // 数据写入使对象存在，末端取原值和各段末尾的最大值。
        object_exists = true;
        end_size = std::max(
          end_size, sparse_bufferlist.get_off() + sparse_bufferlist.get_len());
      }
    }

    ldout(m_cct, 20) << "src_snap_seq=" << src_snap_seq << ", "
                     << "dst_snap_seq=" << dst_snap_seq << ", "
                     << "zero_interval=" << zero_interval << ", "
                     << "end_size=" << end_size << dendl;
    // 逐个转换剩余的镜像零段，选择截断或局部清零。
    for (auto z = zero_interval.begin(); z != zero_interval.end(); ++z) {
      // convert image extents back to object extents for the write op
      striper::LightweightObjectExtents object_extents;
      // 按目标布局拆分为对象内偏移与字节长度。
      io::util::area_to_object_extents(m_dst_image_ctx, z.get_start(),
                                       z.get_len(), m_image_area, 0,
                                       &object_extents);
      // 对每个条带独立检查其是否覆盖当前对象有效末端。
      for (auto& object_extent : object_extents) {
        // 清零不能越过目标布局规定的单对象容量。
        ceph_assert(object_extent.offset + object_extent.length <=
                      m_dst_image_ctx->layout.object_size);

        // 覆盖已知末端时可把尾部清零折算为截断。
        if (object_extent.offset + object_extent.length >= end_size) {
          // zero interval at the object end
          // 需要遮蔽整个父对象或会截掉旧数据时才生成尾部操作。
          if ((object_extent.offset == 0 && hide_parent) ||
              (object_extent.offset < prev_end_size)) {
            ldout(m_cct, 20) << "truncate " << object_extent.offset
                             << dendl;
            // 将零段扩展至物理对象末端，供写入阶段识别截断。
            auto length =
              m_dst_image_ctx->layout.object_size - object_extent.offset;
            m_snapshot_sparse_bufferlist[src_snap_seq].insert(
              object_extent.offset, length,
              {io::SPARSE_EXTENT_STATE_ZEROED, length});
          }

          // 从零截断且无需遮蔽时按对象不存在推算。
          object_exists = (object_extent.offset > 0 || hide_parent);
          // 更新有效末端，但不能因尾部清零而扩大对象。
          end_size = std::min(end_size, object_extent.offset);
        } else {
          // zero interval inside the object
          ldout(m_cct, 20) << "zero "
                           << object_extent.offset << "~"
                           << object_extent.length << dendl;
          // 中间零段必须保留后方数据，只标记原始区间。
          m_snapshot_sparse_bufferlist[src_snap_seq].insert(
            object_extent.offset, object_extent.length,
            {io::SPARSE_EXTENT_STATE_ZEROED, object_extent.length});
          // 局部清零后仍按对象存在处理。
          object_exists = true;
        }
      }
    }

    // 默认推算为不存在，本路径只排队需要标记存在的版本。
    uint8_t dst_object_map_state = OBJECT_NONEXISTENT;
    // 保留空对象以遮蔽父数据时也会进入存在分支。
    if (object_exists) {
      dst_object_map_state = OBJECT_EXISTS;
      // 快速差异开启且本版没有稀疏修改时标为干净。
      if (fast_diff && m_snapshot_sparse_bufferlist.count(src_snap_seq) == 0) {
        dst_object_map_state = OBJECT_EXISTS_CLEAN;
      }
      // 暂存源版本键，提交映射前再转换为目标编号。
      m_dst_object_state[src_snap_seq] = dst_object_map_state;
    }

    ldout(m_cct, 20) << "dst_snap_seq=" << dst_snap_seq << ", "
                     << "end_size=" << end_size << ", "
                     << "dst_object_map_state="
                     << static_cast<uint32_t>(dst_object_map_state) << dendl;
    // 把本版最终末端传给下一轮，用于判断是否真有旧尾部要截掉。
    prev_end_size = end_size;
  }
}

// 先注销源端异步操作并销毁私有上下文，再向调用方交付结果。
template <typename I>
void ObjectCopyRequest<I>::finish(int r) {
  ldout(m_cct, 20) << "r=" << r << dendl;

  // ensure IoCtxs are closed prior to proceeding
  // 保存独立回调指针，销毁请求后不能再访问成员。
  auto on_finish = m_on_finish;

  // 结束源端跟踪，使等待中的刷新可以继续。
  m_src_async_op->finish_op();
  // 释放独立跟踪项，再析构请求及其数据池上下文。
  delete m_src_async_op;
  delete this;

  // 调用者收到结果时已可继续处理该对象的后续工作。
  on_finish->complete(r);
}

// 用目标各版本的对象数建立容量边界，不能据此断言对象实际存在。
template <typename I>
void ObjectCopyRequest<I>::compute_dst_object_may_exist() {
  // 共享锁保证快照列表与逐版查询的容量来自同一受保护视图。
  std::shared_lock image_locker{m_dst_image_ctx->image_lock};

  // 在副本末尾加入 HEAD，避免修改镜像自身的快照列表。
  auto snap_ids = m_dst_image_ctx->snaps;
  snap_ids.push_back(CEPH_NOSNAP);

  // 对每个版本单独判断，缩容前后同一对象号可能得到不同结果。
  for (auto snap_id : snap_ids) {
    // 对象编号从零开始，等于对象数时已经越界。
    m_dst_object_may_exist[snap_id] =
      (m_dst_object_number < m_dst_image_ctx->get_object_count(snap_id));
  }

  ldout(m_cct, 20) << "dst_object_may_exist=" << m_dst_object_may_exist
                   << dendl;
}

} // namespace deep_copy
} // namespace librbd

template class librbd::deep_copy::ObjectCopyRequest<librbd::ImageCtx>;
