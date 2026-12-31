// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/DiffIterate.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/internal.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/Utils.h"
#include "librbd/object_map/DiffRequest.h"
#include "include/rados/librados.hpp"
#include "include/interval_set.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "common/Cond.h"
#include "common/Throttle.h"
#include "osdc/Striper.h"
#include <boost/tuple/tuple.hpp>
#include <list>
#include <map>
#include <shared_mutex> // for std::shared_lock
#include <vector>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::DiffIterate: "

namespace librbd {
namespace api {

namespace {

// 同一镜像两次尝试获取独占锁至少间隔五秒。
constexpr uint32_t LOCK_INTERVAL_SECONDS = 5;

// 各条带周期共享比较端点、用户回调和有序并发控制。
struct DiffContext {
  // 接收镜像坐标下的变化区间。
  DiffIterate<>::Callback callback;
  // 随每次区间通知原样传给用户。
  void *callback_arg;
  // 决定快照查询是否按整对象报告。
  bool whole_object;
  // 允许从初始状态追溯父镜像数据。
  bool include_parent;
  // 起点零表示尚无任何数据的初始状态。
  uint64_t from_snap_id;
  // 本轮固定的终点快照编号，也可指向当前头版本。
  uint64_t end_snap_id;
  // 限制并发查询数，并按申请顺序交付已完成的结果。
  OrderedThrottle throttle;

  // 从镜像配置取管理操作并发上限，汇总时忽略找不到对象的错误码。
  template <typename I>
  DiffContext(I &image_ctx, DiffIterate<>::Callback callback,
              void *callback_arg, bool _whole_object, bool _include_parent,
              uint64_t _from_snap_id, uint64_t _end_snap_id)
    : callback(callback), callback_arg(callback_arg),
      whole_object(_whole_object), include_parent(_include_parent),
      from_snap_id(_from_snap_id), end_snap_id(_end_snap_id),
      throttle(image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"), true) {
  }
};

// 为一个镜像范围保存快照查询结果，轮到该范围时再生成回调。
template <typename I>
class C_DiffObject : public Context {
public:
  // 借用共享上下文，外层会等待所有在途查询结束。
  C_DiffObject(I &image_ctx, DiffContext &diff_context, uint64_t image_offset,
               uint64_t image_length)
    : m_image_ctx(image_ctx), m_cct(image_ctx.cct),
      m_diff_context(diff_context), m_image_offset(image_offset),
      m_image_length(image_length) {
  }

  // 将一个周期内的镜像区间交给内部快照查询。
  void send() {
    // 先申请顺序号和并发名额，返回的代理负责登记异步完成。
    Context* ctx = m_diff_context.throttle.start_op(this);
    // 用通用完成对象汇总本范围映射出的多个对象查询。
    auto aio_comp = io::AioCompletion::create_and_start(
      ctx, util::get_image_ctx(&m_image_ctx), io::AIO_TYPE_GENERIC);
    // 默认允许下层按实际变化范围查询。
    int list_snaps_flags = 0;
    // 已有起始快照或明确排除父镜像时，禁止向父层补查。
    if (!m_diff_context.include_parent || m_diff_context.from_snap_id != 0) {
      list_snaps_flags |= io::LIST_SNAPS_FLAG_DISABLE_LIST_FROM_PARENT;
    }
    // 即使快速路径不可用，也保留调用者要求的整对象粒度。
    if (m_diff_context.whole_object) {
      list_snaps_flags |= io::LIST_SNAPS_FLAG_WHOLE_OBJECT;
    }
    // 同时传入两个比较端点，结果写入随回调存活的差异表。
    auto req = io::ImageDispatchSpec::create_list_snaps(
      m_image_ctx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START,
      aio_comp, {{m_image_offset, m_image_length}}, io::ImageArea::DATA,
      {m_diff_context.from_snap_id, m_diff_context.end_snap_id},
      list_snaps_flags, &m_snapshot_delta, {});
    // 查询可乱序结束，代理按序放行后才执行本对象的完成函数。
    req->send();
  }

protected:
  // 每项保存镜像字节偏移、长度和终点是否有数据。
  typedef boost::tuple<uint64_t, size_t, bool> Diff;
  // 按镜像偏移排列本次需要交付的变化。
  typedef std::list<Diff> Diffs;

  // 在有序回调中计算并上报变化，最后归还并发名额。
  void finish(int r) override {
    CephContext *cct = m_cct;

    // 查询失败这里只记日志，仍会检查差异表。
    if (r < 0) {
      ldout(cct, 20) << "list_snaps failed: " << m_image_offset << "~"
                     << m_image_length << ": " << cpp_strerror(r) << dendl;
    }

    Diffs diffs;
    ldout(cct, 20) << "image extent " << m_image_offset << "~"
                     << m_image_length << ": list_snaps complete" << dendl;

    // 先合并不同快照的区间，避免把同一位置的中间状态逐次交给用户。
    compute_diffs(&diffs);
    // 顺序交付本范围内的每一段变化。
    for (Diffs::const_iterator d = diffs.begin(); d != diffs.end(); ++d) {
      // 一旦存在回调项，回调返回值会覆盖先前的查询状态。
      r = m_diff_context.callback(d->get<0>(), d->get<1>(), d->get<2>(),
                                  m_diff_context.callback_arg);
      // 负值停止本范围余下的回调，已发出的其他范围仍需收尾。
      if (r < 0) {
        break;
      }
    }
    // 归还名额并登记结果，有序限流器会忽略负的对象不存在错误。
    m_diff_context.throttle.end_op(r);
  }

private:
  // 借用镜像以取得内部请求所需的布局和上下文。
  I& m_image_ctx;
  // 保留查询完成时使用的日志上下文。
  CephContext *m_cct;
  // 引用当前遍历共享的回调和限流器。
  DiffContext &m_diff_context;
  // 本次快照查询在数据区的起始字节偏移。
  uint64_t m_image_offset;
  // 本次覆盖的字节数，最多到当前条带周期末尾。
  uint64_t m_image_length;

  // 按快照组合保存下层返回的稀疏区间。
  io::SnapshotDelta m_snapshot_delta;

  // 把多个快照的稀疏状态归并为用户可见的存在标志。
  void compute_diffs(Diffs *diffs) {
    CephContext *cct = m_cct;

    // merge per-snapshot deltas into an aggregate
    io::SparseExtents aggregate_snapshot_extents;
    // 按差异表键序依次纳入各快照的变化。
    for (auto& [key, snapshot_extents] : m_snapshot_delta) {
      // 同一个快照也可能覆盖多个不连续区间。
      for (auto& snapshot_extent : snapshot_extents) {
        auto state = snapshot_extent.get_val().state;

        // ignore DNE object (and parent)
        // 对象不存在和初始视图中的零区间都无需报告为变化。
        if ((state == io::SPARSE_EXTENT_STATE_DNE) ||
            (key == io::INITIAL_WRITE_READ_SNAP_IDS &&
             state == io::SPARSE_EXTENT_STATE_ZEROED)) {
          continue;
        }

        // 后插入的状态覆盖重叠部分，并保留其他位置已有的变化。
        aggregate_snapshot_extents.insert(
          snapshot_extent.get_off(), snapshot_extent.get_len(),
          {state, snapshot_extent.get_len()});
      }
    }

    // build delta callback set
    // 从合并结果按镜像偏移生成回调列表。
    for (auto& snapshot_extent : aggregate_snapshot_extents) {
      ldout(cct, 20) << "off=" << snapshot_extent.get_off() << ", "
                     << "len=" << snapshot_extent.get_len() << ", "
                     << "state=" << snapshot_extent.get_val().state << dendl;
      // 只有数据状态报告存在，清零变化仍要用假值通知。
      diffs->emplace_back(
        snapshot_extent.get_off(), snapshot_extent.get_len(),
        snapshot_extent.get_val().state == io::SPARSE_EXTENT_STATE_DATA);
    }
  }
};

// 在持有所有权锁和镜像锁时判断本次是否值得尝试独占锁。
template <typename I>
bool should_try_acquire_lock(I* image_ctx) {
  // 无独占锁组件或已经持锁时不再申请。
  if (image_ctx->exclusive_lock == nullptr ||
      image_ctx->exclusive_lock->is_lock_owner()) {
    return false;
  }
  // 未启用快速差异功能时无需为复用对象映射争锁。
  if ((image_ctx->features & RBD_FEATURE_FAST_DIFF) == 0) {
    return false;
  }

  // 按当前时间计算允许再次尝试的最晚历史时间。
  utime_t now = ceph_clock_now();
  utime_t cutoff = now - utime_t(LOCK_INTERVAL_SECONDS, 0);

  {
    // 先共享读取上次尝试时间，让近期重复请求快速退出。
    std::shared_lock timestamp_locker{image_ctx->timestamp_lock};
    if (image_ctx->diff_iterate_lock_timestamp > cutoff) {
      return false;
    }
  }

  // 释放读锁再独占时间戳，防止并发遍历同时登记尝试。
  std::unique_lock timestamp_locker{image_ctx->timestamp_lock};
  // 换锁期间另一个遍历可能已占用本轮机会。
  if (image_ctx->diff_iterate_lock_timestamp > cutoff) {
    return false;
  }

  // 在真正发起申请前记时，失败的尝试也受间隔限制。
  image_ctx->diff_iterate_lock_timestamp = now;
  return true;
}

// 收集父镜像从空状态开始可见的数据，供子镜像空洞求交。
int simple_diff_cb(uint64_t off, size_t len, int exists, void *arg) {
  // This reads the existing extents in a parent from the beginning
  // of time.  Since images are thin-provisioned, the extents will
  // always represent data, not holes.
  // 初始比较不应收到删除区间。
  ceph_assert(exists);
  // 用户参数在递归调用中指向子遍历准备的父数据集合。
  auto diff = static_cast<interval_set<uint64_t>*>(arg);
  // 以镜像字节坐标保存范围，便于按子条带裁剪。
  diff->insert(off, len);
  return 0;
}

} // anonymous namespace

// 先使先前写入对快照查询可见，再准备本次比较范围。
template <typename I>
int DiffIterate<I>::diff_iterate(I *ictx, uint64_t from_snap_id,
                                 uint64_t off, uint64_t len,
                                 bool include_parent, bool whole_object,
                                 int (*cb)(uint64_t, size_t, int, void *),
                                 void *arg) {
  ldout(ictx->cct, 10) << "from_snap_id=" << from_snap_id
                       << ", off=" << off
                       << ", len=" << len
                       << ", include_parent=" << include_parent
                       << ", whole_object=" << whole_object
                       << dendl;

  // 数据池不可用时无法查询对象版本，直接返回设备缺失。
  if (!ictx->data_ctx.is_valid()) {
    return -ENODEV;
  }

  // ensure previous writes are visible to listsnaps
  // 通过条件对象等待内部刷新完成。
  C_SaferCond flush_ctx;
  {
    // 共享保护所有权状态直到刷新提交，等待时不阻塞所有权切换。
    std::shared_lock owner_locker{ictx->owner_lock};
    // 启动刷新跟踪并把最终结果接到栈上条件对象。
    auto aio_comp = io::AioCompletion::create_and_start(&flush_ctx, ictx,
                                                        io::AIO_TYPE_FLUSH);
    // 从内部分派层发起刷新，明确区分用户主动刷新。
    auto req = io::ImageDispatchSpec::create_flush(
      *ictx, io::IMAGE_DISPATCH_LAYER_INTERNAL_START,
      aio_comp, io::FLUSH_SOURCE_INTERNAL, {});
    // 只在锁内提交，完成可在释放锁后到达。
    req->send();
  }
  // 先等刷新结束，避免查询遗漏此前尚未可见的写。
  int r = flush_ctx.wait();
  // 刷新失败时停止比较，不向用户报告不完整视图。
  if (r < 0) {
    return r;
  }

  // 如镜像元数据已失效，先更新快照和容量信息。
  r = ictx->state->refresh_if_required();
  // 刷新元数据失败不能沿用旧边界继续。
  if (r < 0) {
    return r;
  }

  {
    // 先锁所有权再锁镜像，分别稳定独占锁组件和镜像特性、容量。
    std::shared_lock owner_locker{ictx->owner_lock};
    std::shared_lock image_locker{ictx->image_lock};

    // 把比较区间限制在当前数据区，排除加密头等区域。
    r = clip_io(ictx, off, &len, io::ImageArea::DATA);
    // 范围非法时由作用域释放两把共享锁。
    if (r < 0) {
      return r;
    }

    // optimization: hang onto the only object map needed to run fast
    // diff against the beginning of time -- it's loaded when exclusive
    // lock is acquired
    // acquire exclusive lock only if not busy (i.e. don't request),
    // throttle acquisition attempts and ignore errors
    // 仅从空状态按整对象比较时尝试复用持锁后加载的对象映射。
    if (from_snap_id == 0 && whole_object &&
        should_try_acquire_lock(ictx)) {
      C_SaferCond lock_ctx;
      // 只尝试取得空闲锁，不要求其他客户端让出锁。
      ictx->exclusive_lock->try_acquire_lock(&lock_ctx);
      // 按相反顺序释放两把锁，允许获取锁的完成路径推进。
      image_locker.unlock();
      owner_locker.unlock();
      // 获取失败仅影响优化，后续仍可查询快照差异。
      lock_ctx.wait();
    }
  }

  // 用裁剪后的字节范围构造本轮遍历。
  DiffIterate command(*ictx, from_snap_id, off, len,
		      include_parent, whole_object, cb, arg);
  // 返回遍历实际结果，忽略此前可选的争锁结果。
  r = command.execute();
  return r;
}

// 利用首尾条带周期确定需要查询的对象编号范围。
template <typename I>
std::pair<uint64_t, uint64_t> DiffIterate<I>::calc_object_diff_range() {
  // 非空保证计算最后一个有效字节时不会减到范围之前。
  ceph_assert(m_length > 0);
  // 条带周期字节数等于条带数乘以对象大小，一个周期可多次轮转到同一对象。
  uint64_t period = m_image_ctx.get_stripe_period();
  // 对首字节和最后一个有效字节分别向下对齐，避免多算边界周期。
  uint64_t first_period_off = round_down_to(m_offset, period);
  uint64_t last_period_off = round_down_to(m_offset + m_length - 1, period);

  striper::LightweightObjectExtents object_extents;
  // 跨周期时中间完整周期的对象编号必在首尾之间。
  if (first_period_off != last_period_off) {
    // map only the tail of the first period and the front of the last
    // period instead of the entire range for efficiency
    // 映射首周期中从请求起点到周期末尾的部分。
    io::util::area_to_object_extents(&m_image_ctx, m_offset,
                                     first_period_off + period - m_offset,
                                     io::ImageArea::DATA, 0, &object_extents);
    // 映射末周期中从周期起点到请求末尾的部分。
    io::util::area_to_object_extents(&m_image_ctx, last_period_off,
                                     m_offset + m_length - last_period_off,
                                     io::ImageArea::DATA, 0, &object_extents);
  } else {
    // 同周期内只映射一次实际请求区间。
    io::util::area_to_object_extents(&m_image_ctx, m_offset, m_length,
                                     io::ImageArea::DATA, 0, &object_extents);
  }
  // 末对象编号加一，供后续向量按半开范围分配。
  return {object_extents.front().object_no, object_extents.back().object_no + 1};
}

// 固定比较端点后逐周期报告变化，快速查询失败时改查快照。
template <typename I>
int DiffIterate<I>::execute() {
  CephContext* cct = m_image_ctx.cct;

  // 入口已验证数据池，递归执行也依赖这一前提。
  ceph_assert(m_image_ctx.data_ctx.is_valid());

  librados::snap_t from_snap_id = m_from_snap_id;
  librados::snap_t end_snap_id;
  // 初始状态的镜像大小视为零。
  uint64_t from_size = 0;
  uint64_t end_size;
  {
    // 同一共享锁内读取快照表和选定版本，避免与版本切换交错取值。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    // 从空状态开始时没有对应的快照记录。
    if (from_snap_id != 0) {
      // 按编号确认起始快照仍然存在。
      auto info = m_image_ctx.get_snap_info(from_snap_id);
      // 已删除的起点不能当作空镜像继续比较。
      if (info == nullptr) {
        return -ENOENT;
      }
      from_size = info->size;
    }
    // 保存本轮终点，后续查询复用这个编号。
    end_snap_id = m_image_ctx.snap_id;
    end_size = m_image_ctx.get_image_size(end_snap_id);
  }

  // 不支持从较新的快照向旧版本反向遍历。
  if (from_snap_id > end_snap_id) {
    return -EINVAL;
  }
  // 版本相同或区间为空时无需映射对象，也不触发用户回调。
  if (from_snap_id == end_snap_id || m_length == 0) {
    // no diff.
    return 0;
  }

  int r;
  // 默认走快照查询，只有完整取到对象状态才切换。
  bool fast_diff_enabled = false;
  // 保存对象编号上下界，末端不包含在内。
  uint64_t start_object_no = 0, end_object_no = 0;
  // 每个对象占两位，下标从本次首对象开始计数。
  BitVector<2> object_diff_state;
  // 仅存放父镜像在重叠范围内的数据区间。
  interval_set<uint64_t> parent_diff;
  // 精细字节差异不能仅凭对象状态判断。
  if (m_whole_object) {
    // 先限定要装入的对象映射范围。
    std::tie(start_object_no, end_object_no) = calc_object_diff_range();

    C_SaferCond ctx;
    // 请求计算两版本之间每个对象的数据或空洞变化。
    auto req = object_map::DiffRequest<I>::create(&m_image_ctx, from_snap_id,
                                                  end_snap_id, start_object_no,
                                                  end_object_no,
                                                  &object_diff_state, &ctx);
    // 提交后必须等状态向量填好才能读取。
    req->send();
    r = ctx.wait();
    // 映射不可用时保留慢路径，查询错误本身不作为遍历结果。
    // 例如未启用快速差异或版本带有快速差异失效标志时，仍会逐周期查询快照。
    if (r < 0) {
      ldout(cct, 5) << "fast diff disabled" << dendl;
    } else {
      ldout(cct, 5) << "fast diff enabled" << dendl;
      // 成功结果应覆盖范围内每个对象，含未变化对象。
      ceph_assert(object_diff_state.size() == end_object_no - start_object_no);
      // 从此按向量判断各周期变化。
      fast_diff_enabled = true;

      // check parent overlap only if we are comparing to the beginning of time
      // 只有初始比较且要求包含父数据时才递归。
      if (m_include_parent && from_snap_id == 0) {
        // 持有子镜像共享锁稳定父指针和重叠关系，直到递归结束。
        std::shared_lock image_locker{m_image_ctx.image_lock};
        uint64_t raw_overlap = 0;
        // 获取当前版本继承的原始字节范围。
        m_image_ctx.get_parent_overlap(m_image_ctx.snap_id, &raw_overlap);
        // 从完整请求范围出发裁掉父镜像不能提供的部分。
        io::Extents parent_extents = {{m_offset, m_length}};
        // 数据区与继承范围有交集才访问父镜像。
        if (m_image_ctx.prune_parent_extents(parent_extents, io::ImageArea::DATA,
                                             raw_overlap, false) > 0) {
          ldout(cct, 10) << " first getting parent diff" << dendl;
          // 递归仍从空状态按整对象比较，通过专用回调收集父数据。
          DiffIterate diff_parent(*m_image_ctx.parent, 0,
                                  parent_extents[0].first,
                                  parent_extents[0].second, true, true,
                                  &simple_diff_cb, &parent_diff);
          // 直接执行父遍历，复用已裁好的范围。
          r = diff_parent.execute();
          // 父数据不完整时无法解释子空洞，立即返回递归错误。
          if (r < 0) {
            return r;
          }
        }
      }
    }
  }

  ldout(cct, 5) << "diff_iterate from " << from_snap_id << " to "
                << end_snap_id << " size from " << from_size
                << " to " << end_size << dendl;
  // 为所有周期建立同一组端点和按序完成队列。
  DiffContext diff_context(m_image_ctx, m_callback, m_callback_arg,
                           m_whole_object, m_include_parent, from_snap_id,
                           end_snap_id);

  // 按条带周期推进，偏移和剩余长度均以字节计。
  uint64_t period = m_image_ctx.get_stripe_period();
  uint64_t off = m_offset;
  uint64_t left = m_length;

  // 每轮只消费本周期与剩余范围的交集。
  while (left > 0) {
    // 先定位周期起点，首轮可能从周期中间开始。
    uint64_t period_off = round_down_to(off, period);
    // 在周期末尾和请求末尾中取先到者。
    uint64_t read_len = std::min(period_off + period - off, left);

    // 对象映射有效时直接在本线程构造变化区间。
    if (fast_diff_enabled) {
      // map to objects (there would be one extent per object)
      striper::LightweightObjectExtents object_extents;
      // 将本轮镜像范围映射为对象及其对应的缓冲区片段。
      io::util::area_to_object_extents(&m_image_ctx, off, read_len,
                                       io::ImageArea::DATA, 0, &object_extents);

      // get diff info for each object and merge adjacent stripe units
      // into an aggregate (this also sorts them)
      io::SparseExtents aggregate_sparse_extents;
      // 一个对象可能对应多个分散的镜像条带。
      for (const auto& oe : object_extents) {
        // 确认对象编号落在此前装入的向量范围。
        ceph_assert(oe.object_no >= start_object_no &&
                    oe.object_no < end_object_no);
        // 减去起始对象编号才能作为局部状态向量下标。
        uint8_t diff_state = object_diff_state[oe.object_no - start_object_no];
        ldout(cct, 20) << "object "
                       << util::data_object_name(&m_image_ctx, oe.object_no)
                       << ": diff_state=" << (int)diff_state << dendl;

        // 初始比较遇到子空洞时才可能继承父数据。
        if (diff_state == object_map::DIFF_STATE_HOLE &&
            from_snap_id == 0 && !parent_diff.empty()) {
          // no data in child object -- report parent diff instead
          // 分别检查该对象在镜像中的每个条带片段。
          for (const auto& be : oe.buffer_extents) {
            interval_set<uint64_t> o;
            // 把本轮相对偏移还原为镜像绝对字节位置。
            o.insert(off + be.first, be.second);
            // 只保留父镜像实际有数据的交集。
            o.intersection_of(parent_diff);
            ldout(cct, 20) << " reporting parent overlap " << o << dendl;
            // 一个条带可能与多个父数据段相交。
            for (auto e = o.begin(); e != o.end(); ++e) {
              // 继承区间按有数据纳入本轮合并结果。
              aggregate_sparse_extents.insert(e.get_start(), e.get_len(),
                                              {io::SPARSE_EXTENT_STATE_DATA,
                                               e.get_len()});
            }
          }
        // 子对象发生变化时直接采用子状态，未变化数据不产生通知。
        } else if (diff_state == object_map::DIFF_STATE_HOLE_UPDATED ||
                   diff_state == object_map::DIFF_STATE_DATA_UPDATED) {
          // 区分变为空洞和写入数据，供回调判断是否仍存在。
          auto state = (diff_state == object_map::DIFF_STATE_HOLE_UPDATED ?
              io::SPARSE_EXTENT_STATE_ZEROED : io::SPARSE_EXTENT_STATE_DATA);
          // 将对象级变化展开到本轮覆盖的各条带。
          for (const auto& be : oe.buffer_extents) {
            // 按绝对偏移插入，合并相邻同状态区间。
            aggregate_sparse_extents.insert(off + be.first, be.second,
                                            {state, be.second});
          }
        }
      }

      // 按镜像顺序交付本轮合并后的范围。
      for (const auto& se : aggregate_sparse_extents) {
        ldout(cct, 20) << "off=" << se.get_off() << ", len=" << se.get_len()
                       << ", state=" << se.get_val().state << dendl;
        // 将稀疏状态转换成用户接口的存在标志。
        r = m_callback(se.get_off(), se.get_len(),
                       se.get_val().state == io::SPARSE_EXTENT_STATE_DATA,
                       m_callback_arg);
        // 快速路径直接返回回调负值，无需等待异步查询。
        if (r < 0) {
          return r;
        }
      }
    } else {
      // 为本周期分配独立结果空间，由有序完成路径回收。
      auto diff_object = new C_DiffObject<I>(m_image_ctx, diff_context, off,
                                             read_len);
      // 提交快照查询，并发达到上限时会等待先前范围完成。
      diff_object->send();

      // 发现已登记错误就停止提交新周期。
      if (diff_context.throttle.pending_error()) {
        // 等待在途回调释放共享上下文后才能返回错误。
        r = diff_context.throttle.wait_for_ret();
        return r;
      }
    }

    // 扣除本轮字节数并把起点移到下一段。
    left -= read_len;
    off += read_len;
  }

  // 排空尾部在途查询，快速路径没有待收结果。
  r = diff_context.throttle.wait_for_ret();
  // 最后一批回调仍可能报告错误。
  if (r < 0) {
    return r;
  }
  // 所有范围处理结束后统一返回成功。
  return 0;
}

} // namespace api
} // namespace librbd

// 为实际镜像上下文实例化差异遍历。
template class librbd::api::DiffIterate<librbd::ImageCtx>;
