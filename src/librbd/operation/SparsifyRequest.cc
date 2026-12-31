// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/SparsifyRequest.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/err.h"
#include "librbd/AsyncObjectThrottle.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include "librbd/io/ObjectRequest.h"
#include "librbd/io/Utils.h"
#include "osdc/Striper.h"
#include <boost/lambda/bind.hpp>
#include <boost/lambda/construct.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd

namespace librbd {
namespace operation {

namespace {

// // 从稀疏读返回的最后一段倒查可裁掉的零尾，输出对象内的新结束偏移。
bool may_be_trimmed(const std::map<uint64_t,uint64_t> &extent_map,
                    const bufferlist &bl, size_t sparse_size,
                    uint64_t *new_end_ptr) {
  // // 没有任何数据段时，可直接尝试把对象长度降为零。
  if (extent_map.empty()) {
    *new_end_ptr = 0;
    return true;
  }

  // // 末段起点加长度给出数据末端，空洞不占返回缓冲区的空间。
  uint64_t end = extent_map.rbegin()->first + extent_map.rbegin()->second;
  uint64_t new_end = end;
  // // 缓冲区按顺序紧排各段，反向扫描从末字节之后开始。
  uint64_t bl_off = bl.length();

  // // 从后向前逐段检查，遇到含非零字节的块就停止向前裁剪。
  for (auto it = extent_map.rbegin(); it != extent_map.rend(); it++) {
    // // 键和值分别是对象内的字节偏移与这段数据的字节数。
    auto off = it->first;
    auto len = it->second;

    // // 每换一段就按其末端向上对齐，跨过段间未分配的空洞。
    new_end = p2roundup<uint64_t>(off + len, sparse_size);

    // // 剩余量只计本段尚未检查的数据字节。
    uint64_t extent_left = len;
    // // 先取段尾不足一个粒度的部分，再逐个完整块回退。
    uint64_t sub_len = len % sparse_size;
    // // 恰好整除时首轮就检查完整块，确保循环能前进。
    if (sub_len == 0) {
      sub_len = sparse_size;
    }
    // // 每轮消耗一块紧排数据，整段为零才允许继续检查前一段。
    while (extent_left > 0) {
      // // 回退前确认返回数据足以覆盖当前子段，避免无符号下溢。
      ceph_assert(bl_off >= sub_len);
      // // 先移动到子段开头，再从缓冲区取出对应字节。
      bl_off -= sub_len;
      bufferlist sub_bl;
      sub_bl.substr_of(bl, bl_off, sub_len);
      // // 有非零数据时必须保留包含它的整个对齐块。
      if (!sub_bl.is_zero()) {
        break;
      }
      // // 尾部即使只读到部分块，也从向上对齐的候选末端退一个粒度。
      new_end -= sparse_size;
      // // 实际消耗的字节数仅为本次检查长度，其后每轮检查完整块。
      extent_left -= sub_len;
      sub_len = sparse_size;
    }
    // // 尚有未扣除的字节表示命中了非零块，前面的数据都要保留。
    if (extent_left > 0) {
      break;
    }
  }

  // // 只有新边界严格早于原数据末端才值得发起比较和裁剪。
  if (new_end < end) {
    // // 输出的是对象内偏移，后续比较从这里一直覆盖到对象容量上限。
    *new_end_ptr = new_end;
    return true;
  }

  // // 未找到可裁尾部，调用方不使用输出值。
  return false;
}

} // anonymous namespace

using util::create_context_callback;
using util::create_rados_callback;

#undef dout_prefix
#define dout_prefix *_dout << "librbd::operation::SparsifyObject: " << this \
                           << " " << m_oid << " " << __func__ << ": "

// // 单对象优先使用对象类稀疏化，服务端不支持时回退到比较后裁尾。
template <typename I>
class C_SparsifyObject : public C_AsyncObjectThrottle<I> {
public:

  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v      (not supported)
   * SPARSIFY * * * * * * * * * * * * > READ < * * * * * * * * * * (concurrent
   *    |                                 |                      *  update is
   *    |  (object map disabled)          | (can trim)           *  detected)
   *    |------------------------\        V                      *
   *    |                        |      PRE UPDATE OBJECT MAP    *
   *    | (object map enabled)   |        |         (if needed)  *
   *    v                        |        V                      *
   * PRE UPDATE OBJECT MAP       |      TRIM * * * * * * * * * * *
   *    |                        |        |
   *    v                        |        V
   * CHECK EXISTS                |      POST UPDATE OBJECT MAP
   *    |                        |        |          (if needed)
   *    v                        |        |
   * POST UPDATE OBJECT MAP      |        |
   *    |                        |        |
   *    v                        |        |
   * <finish> <------------------/<-------/
   *
   * @endverbatim
   *
   */

  // // 固定对象编号、数据对象名和本次扫描共用的字节粒度。
  C_SparsifyObject(AsyncObjectThrottle<I> &throttle, I *image_ctx,
                   uint64_t object_no, size_t sparse_size)
    : C_AsyncObjectThrottle<I>(throttle, *image_ctx), m_cct(image_ctx->cct),
      m_object_no(object_no), m_sparse_size(sparse_size),
      m_oid(image_ctx->get_object_name(object_no)) {
  }

  // // 在限流器派发时核实写入资格，并判断全零对象能否移除。
  int send() override {
    I &image_ctx = this->m_image_ctx;
    // // 调度方持有所有权锁，检查独占锁指针时不会被并发替换。
    ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

    ldout(m_cct, 20) << dendl;

    // // 没有可用数据池时无法读取或回收空间，停止派发。
    if (!image_ctx.data_ctx.is_valid()) {
      lderr(m_cct) << "missing data pool" << dendl;
      return -ENODEV;
    }

    // // 批次执行期间可能失去独占锁，逐对象复查并以中断要求上层重试。
    if (image_ctx.exclusive_lock != nullptr &&
        !image_ctx.exclusive_lock->is_lock_owner()) {
      ldout(m_cct, 1) << "lost exclusive lock during sparsify" << dendl;
      return -ERESTART;
    }

    {
      // // 在同一镜像共享锁下查询映射和父关系，防止刷新切换视图。
      std::shared_lock image_locker{image_ctx.image_lock};
      // // 可靠映射明确标为不存在时返回正值同步跳过，映射失效时仍需访问。
      if (image_ctx.object_map != nullptr &&
          !image_ctx.object_map->object_may_exist(m_object_no)) {
        // can skip because the object does not exist
        return 1;
      }

      uint64_t raw_overlap = 0;
      uint64_t object_overlap = 0;
      // // 取当前版本的父重叠字节数，不能用某个快照的范围代替。
      int r = image_ctx.get_parent_overlap(CEPH_NOSNAP, &raw_overlap);
      ceph_assert(r == 0);
      // // 无父重叠时省去对象到镜像区域的条带换算。
      if (raw_overlap > 0) {
        // // 将整对象映射成所属区域内的多个字节段，兼容交错条带。
        auto [parent_extents, area] = io::util::object_to_area_extents(
            &image_ctx, m_object_no, {{0, image_ctx.layout.object_size}});
        // // 按普通写入语义裁到父区域有效范围，返回实际相交的字节数。
        object_overlap = image_ctx.prune_parent_extents(parent_extents, area,
                                                        raw_overlap, false);
      }
      // // 只要有父数据可回读就要保留空对象，防止删除后重新读出父内容。
      m_remove_empty = object_overlap == 0;
    }

    // // 离开镜像共享锁再提交，返回零由限流器计入在途任务。
    send_sparsify();
    return 0;
  }

  // // 先让存储端直接重写非零区间，避免把整对象读回客户端。
  void send_sparsify() {
    I &image_ctx = this->m_image_ctx;
    ldout(m_cct, 20) << dendl;

    librados::ObjectWriteOperation op;
    // // 把稀疏粒度和全零时是否允许删除一起编码进对象类操作。
    cls_client::sparsify(&op, m_sparse_size, m_remove_empty);
    // // 回调依据存储端是否支持该操作选择后续路径。
    auto comp = create_rados_callback<
      C_SparsifyObject, &C_SparsifyObject::handle_sparsify>(this);
    // // 对数据池中的单个对象提交写操作，实际结果由回调接收。
    int r = image_ctx.data_ctx.aio_operate(m_oid, comp, &op);
    ceph_assert(r == 0);
    // // 提交方释放完成对象引用，不影响异步回调。
    comp->release();
  }

  // // 区分不支持、对象缺失和实际写失败，只有成功改写才继续核对映射。
  void handle_sparsify(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 仅不支持对象类操作时切到客户端裁尾，其他错误不走降级路径。
    if (r == -EOPNOTSUPP) {
      // // 后续共享的映射预更新回调必须知道裁剪尚未执行。
      m_trying_trim = true;
      // // 先稀疏读取数据，寻找可裁掉的连续零尾。
      send_read();
      return;
    }

    // // 对象已不存在，无需再释放空间。
    if (r == -ENOENT) {
      finish_op(0);
      return;
    }

    // // 其他错误直接报告，不能假设存储端已完成稀疏化。
    if (r < 0) {
      lderr(m_cct) << "failed to sparsify: " << cpp_strerror(r) << dendl;
      finish_op(r);
      return;
    }

    // // 对象类成功并不说明对象是否被移除，必要时先标记映射再查存在性。
    send_pre_update_object_map();
  }

  // // 两条路径共用待删除标记，服务端路径已经改写数据，回退路径尚未裁尾。
  void send_pre_update_object_map() {
    I &image_ctx = this->m_image_ctx;

    // // 回退路径已算出新末端，因而能预判是否会删除整个对象。
    if (m_trying_trim) {
      // // 必须保留空对象、仍有前缀或未启用映射时都可跳过预更新。
      if (!m_remove_empty || m_new_end != 0 ||
          !image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
        // // 直接执行带比较的裁剪，此分支尚未登记独占锁在途操作。
        send_trim();
        return;
      }
    // // 服务端不会删除对象或没有映射可维护时，数据操作已足够。
    } else if (!m_remove_empty ||
               !image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
      finish_op(0);
      return;
    }

    ldout(m_cct, 20) << dendl;

    // // 先稳定独占锁实例，再共享锁定镜像以检查映射是否仍可用。
    image_ctx.owner_lock.lock_shared();
    image_ctx.image_lock.lock_shared();
    // // 启用特性不代表当前实例仍有映射，异步执行期间可能已失锁。
    if (image_ctx.object_map == nullptr) {
      // possible that exclusive lock was lost in background
      lderr(m_cct) << "object map is not initialized" << dendl;

      // // 按取锁的逆序释放两把共享锁，再把映射缺失报告给限流器。
      image_ctx.image_lock.unlock_shared();
      image_ctx.owner_lock.unlock_shared();
      finish_op(-EINVAL);
      return;
    }

    int r;
    // // 在独占锁上登记在途操作，让释放流程等待本轮映射维护结束。
    m_finish_op_ctx = image_ctx.exclusive_lock->start_op(&r);
    // // 锁已不接受新操作时没有完成凭据，直接传回锁层给出的错误。
    if (m_finish_op_ctx == nullptr) {
      lderr(m_cct) << "lost exclusive lock" << dendl;
      // // 先解锁再完成，避免限流器补发时重入所有权锁。
      image_ctx.image_lock.unlock_shared();
      image_ctx.owner_lock.unlock_shared();
      finish_op(r);
      return;
    }

    // // 只有预更新真正发出时，才会经此回调转向裁剪或存在性检查。
    auto ctx = create_context_callback<
      C_SparsifyObject<I>,
      &C_SparsifyObject<I>::handle_pre_update_object_map>(this);

    // // 对当前版本的单个对象按已存在条件改为待删除，避免直接宣告缺失。
    bool sent = image_ctx.object_map->template aio_update<
      Context, &Context::complete>(CEPH_NOSNAP, m_object_no, OBJECT_PENDING,
                                   OBJECT_EXISTS, {}, false, ctx);

    // NOTE: state machine might complete before we reach here
    // // 回调可能已经销毁本任务，解锁只使用先前保存的镜像引用。
    image_ctx.image_lock.unlock_shared();
    image_ctx.owner_lock.unlock_shared();
    // // 未发出时映射层不会回调，此处直接结束任务，也未显式释放上面创建的 ctx。
    if (!sent) {
      finish_op(0);
    }
  }

  // // 预更新完成后按数据操作是否已经执行选择下一步。
  void handle_pre_update_object_map(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 更新失败时停止推进，通过统一出口归还独占锁在途计数。
    if (r < 0) {
      lderr(m_cct) << "failed to update object map: " << cpp_strerror(r)
                   << dendl;
      finish_op(r);
      return;
    }

    // // 回退路径现在才执行删除，服务端路径则需重新查明对象是否还在。
    if (m_trying_trim) {
      send_trim();
    } else {
      send_check_exists();
    }
  }

  // // 用对象属性查询区分存储端保留和删除两种成功结果。
  void send_check_exists() {
    I &image_ctx = this->m_image_ctx;

    ldout(m_cct, 20) << dendl;

    librados::ObjectReadOperation op;
    // // 只消费返回码，无需对象长度和修改时间。
    op.stat(NULL, NULL, NULL);
    // // 清空复用的输出缓冲区，为本次查询准备接收空间。
    m_bl.clear();
    // // 查询完成后再决定待删除项应转到哪个状态。
    auto comp = create_rados_callback<
      C_SparsifyObject, &C_SparsifyObject::handle_check_exists>(this);
    // // 在数据池查询同一对象，不能仅凭先前的映射推断存在性。
    int r = image_ctx.data_ctx.aio_operate(m_oid, comp, &op, &m_bl);
    ceph_assert(r == 0);
    // // 释放本地提交引用，查询仍由完成回调接管。
    comp->release();
  }

  // // 只将明确的对象缺失解释为不存在，其余查询错误不能据此清空映射。
  void handle_check_exists(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 查询失败时保留错误退出，不猜测对象状态。
    if (r < 0 && r != -ENOENT) {
      lderr(m_cct) << "stat failed: " << cpp_strerror(r) << dendl;
      finish_op(r);
      return;
    }

    // // 查询成功恢复存在标记，缺失则确认删除。
    send_post_update_object_map(r == 0);
  }

  // // 仅对仍处于待删除状态的映射项写回本次观察结果。
  void send_post_update_object_map(bool exists) {
    I &image_ctx = this->m_image_ctx;

    ldout(m_cct, 20) << dendl;

    // // 无论映射是否实际提交，都通过同一个后更新回调收尾。
    auto ctx = create_context_callback<
      C_SparsifyObject<I>,
      &C_SparsifyObject<I>::handle_post_update_object_map>(this);
    bool sent;
    {
      // // 依次取得所有权锁和镜像锁，保护锁对象和映射指针的访问。
      std::shared_lock owner_locker{image_ctx.owner_lock};
      std::shared_lock image_locker{image_ctx.image_lock};

      // // 预更新前登记的在途操作应让独占锁释放流程等待到本轮结束。
      assert(image_ctx.exclusive_lock->is_lock_owner());
      assert(image_ctx.object_map != nullptr);

      // // 以待删除为旧状态条件，避免覆盖并发写入已恢复的存在标记。
      sent = image_ctx.object_map->template aio_update<
        Context, &Context::complete>(CEPH_NOSNAP, m_object_no,
                                     exists ? OBJECT_EXISTS : OBJECT_NONEXISTENT,
                                     OBJECT_PENDING, {}, false, ctx);
    }
    // // 无需更新时由当前路径在锁外完成回调并释放上下文。
    if (!sent) {
      ctx->complete(0);
    }
  }

  // // 后更新是本对象的最后一步，数据变化不会因映射错误自动撤销。
  void handle_post_update_object_map(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 映射写入失败也要归还在途计数，并将错误传给整批请求。
    if (r < 0) {
      lderr(m_cct) << "failed to update object map: " << cpp_strerror(r)
                   << dendl;
      finish_op(r);
      return;
    }

    // // 映射已确认或无需变更，可以释放本对象占用的并发名额。
    finish_op(0);
  }

  // // 首次回退和比较冲突后都重新读取对象，避免沿用过期的裁剪边界。
  void send_read() {
    I &image_ctx = this->m_image_ctx;

    ldout(m_cct, 20) << dendl;

    librados::ObjectReadOperation op;
    // // 清除上轮数据或比较用零串，重新接收紧排的数据段。
    m_bl.clear();
    // // 从偏移零覆盖整个对象容量，同时取回段位置和实际数据。
    op.sparse_read(0, image_ctx.layout.object_size, &m_extent_map, &m_bl,
                   nullptr);
    // // 读完成后由客户端倒查尾部，暂不改动对象。
    auto comp = create_rados_callback<
      C_SparsifyObject, &C_SparsifyObject::handle_read>(this);
    // // 将异步输出存入任务成员，保证回调执行时仍可访问。
    int r = image_ctx.data_ctx.aio_operate(m_oid, comp, &op, &m_bl);
    ceph_assert(r == 0);
    // // 释放发送方引用，读取结果由回调处理。
    comp->release();
  }

  // // 依据稀疏读结果决定结束还是尝试裁剪。
  void handle_read(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 读失败时不能使用段表和数据计算边界。
    if (r < 0) {
      // // 对象已经消失视为无需处理，其余错误原样上报。
      if (r == -ENOENT) {
        r = 0;
      } else {
        lderr(m_cct) << "failed to read object: " << cpp_strerror(r) << dendl;
      }
      // // 结束当前任务，不再提交比较写。
      finish_op(r);
      return;
    }

    // // 没有可裁的零尾时直接成功，回退路径不会改写中间的零块。
    if (!may_be_trimmed(m_extent_map, m_bl, m_sparse_size, &m_new_end)) {
      finish_op(0);
      return;
    }

    // // 确定候选末端后再判断是否需要为整对象删除预更新映射。
    send_pre_update_object_map();
  }

  // // 在同一个对象写操作内先比较再删除或截短，保护读后并发写入的数据。
  void send_trim() {
    I &image_ctx = this->m_image_ctx;

    ldout(m_cct, 20) << dendl;

    // // 新末端必须位于对象容量内，保证比较区间非空。
    ceph_assert(m_new_end < image_ctx.layout.object_size);

    librados::ObjectWriteOperation op;
    // // 复用读取缓冲区，构造从新末端到对象容量上限的全零期望值。
    m_bl.clear();
    m_bl.append_zero(image_ctx.layout.object_size - m_new_end);
    // // 比较覆盖稀疏读后可能新增的尾部数据，失配时后面的修改不会执行。
    op.cmpext(m_new_end, m_bl, nullptr);
    // // 只有无需遮蔽父数据且没有保留前缀时才能删除对象。
    if (m_new_end == 0 && m_remove_empty) {
      op.remove();
    } else {
      // // 有父重叠时即便新长度为零也保留对象，继续遮蔽父数据。
      op.truncate(m_new_end);
    }

    // // 回调区分比较失配和普通写错误，决定是否需要重读。
    auto comp = create_rados_callback<
      C_SparsifyObject, &C_SparsifyObject::handle_trim>(this);
    // // 比较与修改合并为一次提交，避免两者之间插入其他写入。
    int r = image_ctx.data_ctx.aio_operate(m_oid, comp, &op);
    ceph_assert(r == 0);
    // // 交还完成对象的本地引用，保留任务直到写回调。
    comp->release();
  }

  // // 根据比较写结果重读、报错或确认映射中的删除。
  void handle_trim(int r) {
    I &image_ctx = this->m_image_ctx;

    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 比较失配编码为负的最大错误号再减失配偏移，需重新计算可裁范围。
    if (r <= -MAX_ERRNO) {
      // // 此处无条件解引用登记凭据，跳过预更新的路径可能仍为空指针。
      m_finish_op_ctx->complete(0);
      // // 清除本轮凭据后重新读取，避免沿用旧边界或重复归还计数。
      m_finish_op_ctx = nullptr;
      send_read();
      return;
    }

    // // 对象缺失符合清理目标，其他写错误终止当前任务。
    if (r < 0 && r != -ENOENT) {
      lderr(m_cct) << "failed to trim: " << cpp_strerror(r) << dendl;
      finish_op(r);
      return;
    }

    // // 保留对象或没有映射时无需确认整对象删除。
    if (!m_remove_empty || m_new_end != 0 ||
        !image_ctx.test_features(RBD_FEATURE_OBJECT_MAP)) {
      finish_op(0);
      return;
    }

    // // 整对象已删除或已缺失，尝试把待删除项转为不存在。
    send_post_update_object_map(false);
  }

  // // 先结束独占锁跟踪，再将真正的业务结果交回限流器。
  void finish_op(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // // 只有成功登记过在途操作的路径才需要通知锁释放流程。
    if (m_finish_op_ctx != nullptr) {
      m_finish_op_ctx->complete(0);
    }
    // // 完成当前上下文可能销毁本任务，此后不能再访问成员。
    this->complete(r);
  }

private:
  // // 借用镜像的进程上下文，供各阶段记录本对象的执行结果。
  CephContext *m_cct;
  // // 对象映射下标，也用于反算父镜像重叠范围。
  uint64_t m_object_no;
  // // 判定零块及对齐候选末端的字节粒度。
  size_t m_sparse_size;
  // // 由对象编号生成的数据池对象名，各轮重试保持不变。
  std::string m_oid;

  // // 默认保留空对象，确认无父重叠后才允许移除。
  bool m_remove_empty = false;
  // // 服务端不支持时置真，区分共享回调之后要裁尾还是查存在性。
  bool m_trying_trim = false;
  // // 分阶段复用为读取结果和比较用的全零字节串。
  bufferlist m_bl;
  // // 稀疏读返回的对象内字节偏移到数据段字节长度的有序映射。
  std::map<uint64_t,uint64_t> m_extent_map;
  // // 回退路径计算的保留字节数，零表示没有前缀需要保留。
  uint64_t m_new_end = 0;
  // // 独占锁在途操作的完成凭据，未登记或重读前已归还时为空。
  Context *m_finish_op_ctx = nullptr;
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::operation::SparsifyRequest: " << this \
                           << " " << __func__ << ": "

// // 单对象的重试已在下层处理，整批结果到达即可结束请求。
template <typename I>
bool SparsifyRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;
  if (r < 0) {
    lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
  }
  // // 允许基类原样传递汇总返回码并释放请求。
  return true;
}

// // 由操作请求基类进入唯一的整镜像遍历阶段。
template <typename I>
void SparsifyRequest<I>::send_op() {
  sparsify_objects();
}

// // 按当前镜像大小确定对象范围，再限并发启动单对象任务。
template <typename I>
void SparsifyRequest<I>::sparsify_objects() {
  I &image_ctx = this->m_image_ctx;
  // // 首批派发需要所有权锁，后续补发由限流器重新取锁。
  ceph_assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << dendl;

  assert(ceph_mutex_is_locked(image_ctx.owner_lock));

  uint64_t objects = 0;
  {
    // // 在镜像共享锁下读取当前版本大小并换算为对象数。
    std::shared_lock image_locker{image_ctx.image_lock};
    // // 使用当前版本作为遍历范围，不逐个遍历历史快照。
    objects = image_ctx.get_object_count(CEPH_NOSNAP);
  }

  // // 整批在途任务归零后只回调一次。
  auto ctx = create_context_callback<
    SparsifyRequest<I>,
    &SparsifyRequest<I>::handle_sparsify_objects>(this);
  // // 工厂按对象编号创建独立任务，共享同一个稀疏粒度。
  typename AsyncObjectThrottle<I>::ContextFactory context_factory(
    boost::lambda::bind(boost::lambda::new_ptr<C_SparsifyObject<I> >(),
      boost::lambda::_1, &image_ctx, boost::lambda::_2, m_sparse_size));
  // // 从零遍历到对象数之前，绑定本请求供取消检查并按派发编号报告进度。
  AsyncObjectThrottle<I> *throttle = new AsyncObjectThrottle<I>(
    this, image_ctx, context_factory, ctx, &m_prog_ctx, 0, objects);
  // // 管理操作并发配置限定同时在途的对象数。
  throttle->start_ops(
    image_ctx.config.template get_val<uint64_t>("rbd_concurrent_management_ops"));
}

// // 把整批结果交回请求基类，由外层操作决定是否重新执行。
template <typename I>
void SparsifyRequest<I>::handle_sparsify_objects(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << "r=" << r << dendl;

  // // 取消或派发时失锁返回中断，外层本地执行路径可刷新镜像后重试。
  if (r == -ERESTART) {
    ldout(cct, 5) << "sparsify operation interrupted" << dendl;
    this->complete(r);
    return;
  // // 其他失败直接上报，先前已完成的空间回收不会回滚。
  } else if (r < 0) {
    lderr(cct) << "sparsify encountered an error: " << cpp_strerror(r) << dendl;
    this->complete(r);
    return;
  }

  // // 全部任务成功或跳过后通知上层，由更新通知包装器继续收尾。
  this->complete(0);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::SparsifyRequest<librbd::ImageCtx>;
