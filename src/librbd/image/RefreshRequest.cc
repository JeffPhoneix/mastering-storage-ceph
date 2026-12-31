// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/ceph_assert.h"

#include "librbd/image/RefreshRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/lock/cls_lock_client.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Journal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/deep_copy/Utils.h"
#include "librbd/image/GetMetadataRequest.h"
#include "librbd/image/RefreshParentRequest.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/journal/Policy.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::RefreshRequest: "

namespace librbd {
namespace image {

using util::create_rados_callback;
using util::create_async_context_callback;
using util::create_context_callback;

// 准备一次刷新所需的私有状态，让打开、取锁和常规刷新共用同一流程。
template <typename I>
RefreshRequest<I>::RefreshRequest(I &image_ctx, bool acquiring_lock,
                                  bool skip_open_parent, Context *on_finish)
  : m_image_ctx(image_ctx), m_acquiring_lock(acquiring_lock),
    m_skip_open_parent_image(skip_open_parent),
    // 将最终通知转到镜像工作队列，避免在底层完成栈直接调用上层。
    m_on_finish(create_async_context_callback(m_image_ctx, on_finish)),
    m_error_result(0), m_flush_aio(false), m_exclusive_lock(nullptr),
    m_object_map(nullptr), m_journal(nullptr), m_refresh_parent(nullptr) {
  // 复制元数据池句柄，清空副本的命名空间以读取共享池配置。
  m_pool_metadata_io_ctx.dup(image_ctx.md_ctx);
  m_pool_metadata_io_ctx.set_namespace("");
}

// 析构只校验清理结果，异步关闭不能推迟到此处。
template <typename I>
RefreshRequest<I>::~RefreshRequest() {
  // these require state machine to close
  // 新资源应已交给镜像，旧资源应已关闭并释放。
  ceph_assert(m_exclusive_lock == nullptr);
  ceph_assert(m_object_map == nullptr);
  ceph_assert(m_journal == nullptr);
  ceph_assert(m_refresh_parent == nullptr);
  // 若还欠一次解除阻塞，后续写请求可能一直等待。
  ceph_assert(!m_blocked_writes);
}

// 按打开时识别的头格式开始一轮读取。
template <typename I>
void RefreshRequest<I>::send() {
  // 旧格式从连续头字节识别布局和迁移状态。
  if (m_image_ctx.old_format) {
    send_v1_read_header();
  } else {
    // 新格式通过对象类组合查询读取可变字段。
    send_v2_get_mutable_metadata();
  }
}

// 在两种格式的正常读取之间插入迁移状态检查。
template <typename I>
void RefreshRequest<I>::send_get_migration_header() {
  // 调用方要求忽略迁移时清掉可能来自上一轮的描述。
  if (m_image_ctx.ignore_migrating) {
    m_migration_spec = {};
    // 旧格式接着列快照，新格式则接着读取配置。
    if (m_image_ctx.old_format) {
      send_v1_get_snapshots();
    } else {
      send_v2_get_metadata();
    }
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 只向当前镜像头查询迁移描述，尚不打开源镜像。
  cls_client::migration_get_start(&op);

  using klass = RefreshRequest<I>;
  // 完成回调负责解码并选择是否重新读取镜像头。
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_get_migration_header>(this);
  // 复用缓冲前丢弃前一阶段的响应，防止解码从旧数据开始。
  m_out_bl.clear();
  m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                 &m_out_bl);
  // 释放提交方引用，异步读取仍由完成回调接续。
  comp->release();
}

// 校验迁移角色和阶段，判断当前访问模式能否继续。
template <typename I>
Context *RefreshRequest<I>::handle_get_migration_header(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 只有请求成功才解码，解码失败也通过同一个结果槽返回。
  if (*result >= 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::migration_get_finish(&it, &m_migration_spec);
  // 发现迁移标记后描述可能已被删除，需重新确认整个镜像头。
  } else if (*result == -ENOENT) {
    ldout(cct, 5) << this << " " << __func__ << ": no migration header found"
                  << ", retrying" << dendl;
    // 此处从格式入口重读，不消耗快照与父镜像的限次重试额度。
    send();
    // 返回空指针保留请求，下一轮读取会接手完成通知。
    return nullptr;
  }

  // 其余读取错误及解码失败直接结束，尚未应用本轮视图。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve migration header: "
               << cpp_strerror(*result) << dendl;
    return m_on_finish;
  }

  // 源端与目标端对可写打开有不同限制。
  switch(m_migration_spec.header_type) {
  case cls::rbd::MIGRATION_HEADER_TYPE_SRC:
    // 迁移源只允许只读访问，拒绝继续向源镜像写入。
    if (!m_read_only) {
      lderr(cct) << "image being migrated" << dendl;
      *result = -EROFS;
      return m_on_finish;
    }
    ldout(cct, 1) << this << " " << __func__ << ": migrating to: "
                  << m_migration_spec << dendl;
    break;
  case cls::rbd::MIGRATION_HEADER_TYPE_DST:
    ldout(cct, 1) << this << " " << __func__ << ": migrating from: "
                  << m_migration_spec << dendl;
    // 目标端必须结合迁移阶段判断源数据是否可供访问。
    switch (m_migration_spec.state) {
    // 准备工作尚未结束，重新读取头以观察下一轮状态。
    case cls::rbd::MIGRATION_STATE_PREPARING:
      ldout(cct, 5) << this << " " << __func__ << ": current migration state: "
                    << m_migration_spec.state << ", retrying" << dendl;
      send();
      return nullptr;
    // 已准备、执行中及执行完毕均可继续，是否依赖源镜像稍后另判。
    case cls::rbd::MIGRATION_STATE_PREPARED:
    case cls::rbd::MIGRATION_STATE_EXECUTING:
    case cls::rbd::MIGRATION_STATE_EXECUTED:
      break;
    case cls::rbd::MIGRATION_STATE_ABORTING:
      // 中止期间允许只读查看目标，禁止可写方式继续。
      if (!m_read_only) {
        lderr(cct) << this << " " << __func__ << ": migration is being aborted"
                   << dendl;
        *result = -EROFS;
        return m_on_finish;
      }
      break;
    // 已知目标角色却遇到未知阶段，按无效状态结束。
    default:
      lderr(cct) << this << " " << __func__ << ": migration is in an "
                 << "unexpected state" << dendl;
      *result = -EINVAL;
      return m_on_finish;
    }
    break;
  // 无法识别迁移头角色时将其作为消息格式错误返回。
  default:
    ldout(cct, 1) << this << " " << __func__ << ": migration type "
                  << m_migration_spec.header_type << dendl;
    *result = -EBADMSG;
    return m_on_finish;
  }

  // 验证通过后回到各自格式尚未完成的读取阶段。
  if (m_image_ctx.old_format) {
    send_v1_get_snapshots();
  } else {
    send_v2_get_metadata();
  }
  return nullptr;
}

// 读取旧格式头对象，为解析固定头和迁移签名提供字节串。
template <typename I>
void RefreshRequest<I>::send_v1_read_header() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 从字节偏移零读到对象末尾，长度零并非跳过读取。
  op.read(0, 0, nullptr, nullptr);

  using klass = RefreshRequest<I>;
  // 把读结果交给固定头校验回调，响应存放在请求自身。
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v1_read_header>(this);
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 零返回值只确认提交成功，释放本地句柄不等待数据到达。
  ceph_assert(r == 0);
  comp->release();
}

// 在使用旧格式的布局字段前验证最小长度和签名。
template <typename I>
Context *RefreshRequest<I>::handle_v1_read_header(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": " << "r=" << *result << dendl;

  rbd_obj_header_ondisk v1_header;
  bool migrating = false;
  // 底层读失败直接上报，不能继续解释响应字节。
  if (*result < 0) {
    return m_on_finish;
  // 连固定头都容纳不下时返回 I/O 错误，避免越界复制。
  } else if (m_out_bl.length() < sizeof(v1_header)) {
    lderr(cct) << "v1 header too small" << dendl;
    *result = -EIO;
    return m_on_finish;
  // 普通签名不匹配时还要识别迁移专用签名。
  } else if (memcmp(RBD_HEADER_TEXT, m_out_bl.c_str(),
                    sizeof(RBD_HEADER_TEXT)) != 0) {
    if (memcmp(RBD_MIGRATE_HEADER_TEXT, m_out_bl.c_str(),
               sizeof(RBD_MIGRATE_HEADER_TEXT)) == 0) {
      ldout(cct, 1) << this << " " << __func__ << ": migration v1 header detected"
                    << dendl;
      // 记录额外查询需求，仍按同一固定头提取布局。
      migrating = true;
    } else {
      lderr(cct) << "unrecognized v1 header" << dendl;
      // 两个签名都不匹配，不能将此对象当成旧格式镜像。
      *result = -ENXIO;
      return m_on_finish;
    }
  }

  {
    // 共享镜像锁下成对复制只读结论和原因，供迁移检查使用。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    m_read_only = m_image_ctx.read_only;
    m_read_only_flags = m_image_ctx.read_only_flags;
  }

  // 仅复制已验证长度的固定部分，快照列表另由对象类解析。
  memcpy(&v1_header, m_out_bl.c_str(), sizeof(v1_header));
  // 保存对象大小指数、镜像字节数和数据对象名前缀。
  m_order = v1_header.options.order;
  m_size = v1_header.image_size;
  m_object_prefix = v1_header.block_name;
  // 迁移签名要求先验证访问权限，再继续获取快照。
  if (migrating) {
    send_get_migration_header();
  } else {
    // 普通头覆盖此前重读留下的迁移描述。
    m_migration_spec = {};
    send_v1_get_snapshots();
  }
  return nullptr;
}

// 单独读取旧格式快照列表以构造与新格式共用的视图。
template <typename I>
void RefreshRequest<I>::send_v1_get_snapshots() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 由旧对象类方法返回按同一顺序排列的名称、大小和编号。
  cls_client::old_snapshot_list_start(&op);

  using klass = RefreshRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v1_get_snapshots>(this);
  // 清除原始头字节后提交列表读取，回调按列表格式解码。
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 检查入队结果后放掉本地引用，列表错误由回调上报。
  ceph_assert(r == 0);
  comp->release();
}

// 把旧格式的平行数组转换成逐快照记录。
template <typename I>
Context *RefreshRequest<I>::handle_v1_get_snapshots(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": " << "r=" << *result << dendl;

  std::vector<std::string> snap_names;
  std::vector<uint64_t> snap_sizes;
  // 成功响应才可提取名称、字节大小及快照上下文。
  if (*result >= 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::old_snapshot_list_finish(&it, &snap_names,
                                                   &snap_sizes, &m_snapc);
  }

  // 读取或反序列化出错时不能使用部分列表。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve v1 snapshots: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 检查快照编号顺序及其与序列号的关系，非法时拒绝发布。
  if (!m_snapc.is_valid()) {
    lderr(cct) << "v1 image snap context is invalid" << dendl;
    *result = -EIO;
    return m_on_finish;
  }

  // 重读时先清除旧记录，防止新列表被追加到过期列表后。
  m_snap_infos.clear();
  // 每个下标对应同一快照，旧格式统一按用户快照补齐缺失字段。
  for (size_t i = 0; i < m_snapc.snaps.size(); ++i) {
    m_snap_infos.push_back({m_snapc.snaps[i],
                            {cls::rbd::UserSnapshotNamespace{}},
                            snap_names[i], snap_sizes[i], {}, 0});
  }

  // 快照信息齐备后还需单独读取头对象锁。
  send_v1_get_locks();
  return nullptr;
}

// 查询旧格式镜像头上具名锁的持有情况。
template <typename I>
void RefreshRequest<I>::send_v1_get_locks() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 此操作只观察锁状态，不申请独占锁。
  rados::cls::lock::get_lock_info_start(&op, RBD_LOCK_NAME);

  using klass = RefreshRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v1_get_locks>(this);
  // 复用响应缓冲接收锁列表，完成后再判断锁类型。
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 提交断言不代替锁查询回调中的错误检查。
  ceph_assert(r == 0);
  comp->release();
}

// 提取旧格式镜像头锁的持有者和模式。
template <typename I>
Context *RefreshRequest<I>::handle_v1_get_locks(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": "
                 << "r=" << *result << dendl;

  // 底层成功后按锁协议解码持有者表、类型与标签。
  if (*result >= 0) {
    auto it = m_out_bl.cbegin();
    ClsLockType lock_type;
    *result = rados::cls::lock::get_lock_info_finish(&it, &m_lockers,
                                                     &lock_type, &m_lock_tag);
    // 解码成功才读取局部锁类型，独占模式不表明本客户端持锁。
    if (*result >= 0) {
      m_exclusive_locked = (lock_type == ClsLockType::EXCLUSIVE);
    }
  }

  // 查询失败则不发布缺少锁状态的旧格式视图。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve locks: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 转到工作队列执行需要独占镜像锁的应用操作。
  send_v1_apply();
  return nullptr;
}

// 将旧格式状态发布从 RADOS 完成栈移出。
template <typename I>
void RefreshRequest<I>::send_v1_apply() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // ensure we are not in a rados callback when applying updates
  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v1_apply>(this);
  // 队列以零启动应用回调，先前的读取错误已在各自阶段退出。
  m_image_ctx.op_work_queue->queue(ctx, 0);
}

// 在工作队列中安装旧格式状态并检查是否有新快照。
template <typename I>
Context *RefreshRequest<I>::handle_v1_apply(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 更新快照索引时会同时设置是否需要刷新在途请求。
  apply();
  // 无需刷新时可直接返回最终通知，否则由异步完成接续。
  return send_flush_aio();
}

// 一次读取新格式镜像头的可变状态，也是快照失配后的重试入口。
template <typename I>
void RefreshRequest<I>::send_v2_get_mutable_metadata() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  uint64_t snap_id;
  {
    // 共享持锁取同一视图的版本和只读原因，提交远端读取前释放。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    snap_id = m_image_ctx.snap_id;
    m_read_only = m_image_ctx.read_only;
    m_read_only_flags = m_image_ctx.read_only_flags;
  }

  // mask out the non-primary read-only flag since its state can change
  // 忽略可变化的非主状态后，其他只读原因或选中快照仍要求按只读查询。
  bool read_only = (
    ((m_read_only_flags & ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY) != 0) ||
    (snap_id != CEPH_NOSNAP));
  librados::ObjectReadOperation op;
  // 始终读取 HEAD 大小，选中快照的大小由后面的列表提供。
  cls_client::get_size_start(&op, CEPH_NOSNAP);
  // 访问方式决定服务端返回哪些不兼容特性。
  cls_client::get_features_start(&op, read_only);
  // 取 HEAD 自身的状态位，避免混用快照标志。
  cls_client::get_flags_start(&op, CEPH_NOSNAP);
  // 获取后续逐版本查询所需的快照序列及编号。
  cls_client::get_snapcontext_start(&op);
  // 同一头操作末尾附带锁状态，回调须按相同次序消费。
  rados::cls::lock::get_lock_info_start(&op, RBD_LOCK_NAME);

  using klass = RefreshRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_mutable_metadata>(this);
  // 清空上一轮内容后提交整组查询，所有子结果共用一个缓冲。
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 提交成功即可释放本地引用，结果由状态回调统一检查。
  ceph_assert(r == 0);
  comp->release();
}

// 顺序解码头响应并决定本轮能否安装读写相关特性。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_mutable_metadata(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": "
                 << "r=" << *result << dendl;

  // 共享一个游标，任一字段失败后停止消费剩余字节。
  auto it = m_out_bl.cbegin();
  // 只更新逻辑大小，新格式对象布局已在打开时确定。
  if (*result >= 0) {
    uint8_t order;
    *result = cls_client::get_size_finish(&it, &m_size, &order);
  }

  // 同时取出完整特性和当前访问方式必须理解的特性。
  if (*result >= 0) {
    *result = cls_client::get_features_finish(&it, &m_features,
                                              &m_incompatible_features);
  }

  // 记录 HEAD 状态位，供应用时替换镜像旧值。
  if (*result >= 0) {
    *result = cls_client::get_flags_finish(&it, &m_flags);
  }

  // 提取快照编号列表，为后续批量读取确定顺序。
  if (*result >= 0) {
    *result = cls_client::get_snapcontext_finish(&it, &m_snapc);
  }

  // 最后解析头锁持有者及其标签。
  if (*result >= 0) {
    ClsLockType lock_type;
    *result = rados::cls::lock::get_lock_info_finish(&it, &m_lockers,
                                                     &lock_type, &m_lock_tag);
    // 仅在锁信息完整时更新独占模式标记。
    if (*result >= 0) {
      m_exclusive_locked = (lock_type == ClsLockType::EXCLUSIVE);
    }
  }

  // 任一子结果失败即结束，不以部分解码结果刷新镜像。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve mutable metadata: "
               << cpp_strerror(*result) << dendl;
    return m_on_finish;
  }

  // 只检查必须支持却超出客户端已知集合的位。
  uint64_t unsupported = m_incompatible_features & ~RBD_FEATURES_ALL;
  // 存在未知必需能力时返回不支持，避免以错误语义访问。
  if (unsupported != 0ULL) {
    lderr(cct) << "Image uses unsupported features: " << unsupported << dendl;
    *result = -ENOSYS;
    return m_on_finish;
  }

  // 编号次序或序列号无效时不能构造后续写快照上下文。
  if (!m_snapc.is_valid()) {
    lderr(cct) << "image snap context is invalid!" << dendl;
    *result = -EIO;
    return m_on_finish;
  }

  // 取锁流程尚未结束时，不能在其内部关闭正在使用的管理器。
  if (m_acquiring_lock && (m_features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0) {
    ldout(cct, 5) << "ignoring dynamically disabled exclusive lock" << dendl;
    // 暂时补回本地特性位，并在收尾通知调用方本轮更新不完整。
    m_features |= RBD_FEATURE_EXCLUSIVE_LOCK;
    m_incomplete_update = true;
  } else {
    // 重读后若不再冲突，清除先前的推迟标记。
    m_incomplete_update = false;
  }

  // 只有访问掩码要求遵守非主限制且尚未记录时才加上此原因。
  if (((m_incompatible_features & RBD_FEATURE_NON_PRIMARY) != 0U) &&
      ((m_read_only_flags & IMAGE_READ_ONLY_FLAG_NON_PRIMARY) == 0U) &&
      ((m_image_ctx.read_only_mask & IMAGE_READ_ONLY_FLAG_NON_PRIMARY) != 0U)) {
    // implies we opened a non-primary image in R/W mode
    ldout(cct, 5) << "adding non-primary read-only image flag" << dendl;
    m_read_only_flags |= IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
  // 镜像恢复主角色或掩码豁免该限制时，只去掉非主这一位。
  } else if ((((m_incompatible_features & RBD_FEATURE_NON_PRIMARY) == 0U) ||
              ((m_image_ctx.read_only_mask &
                  IMAGE_READ_ONLY_FLAG_NON_PRIMARY) == 0U)) &&
             ((m_read_only_flags & IMAGE_READ_ONLY_FLAG_NON_PRIMARY) != 0U)) {
    ldout(cct, 5) << "removing non-primary read-only image flag" << dendl;
    m_read_only_flags &= ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
  }
  // 其他只读原因仍可独立禁止写入。
  m_read_only = (m_read_only_flags != 0U);

  // 新一轮先尝试拆分的父标识和重叠范围接口。
  m_legacy_parent = false;
  // 继续查询父关系，尚未修改镜像所用的父句柄。
  send_v2_get_parent();
  return nullptr;
}

// 按服务端支持的接口组合读取父镜像标识和 HEAD 重叠范围。
template <typename I>
void RefreshRequest<I>::send_v2_get_parent() {
  // NOTE: remove support when Mimic is EOLed
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": legacy=" << m_legacy_parent
                 << dendl;

  librados::ObjectReadOperation op;
  // 新接口把各版本共享的父标识与逐版本的重叠字段分开。
  if (!m_legacy_parent) {
    cls_client::parent_get_start(&op);
    // 先取 HEAD 的可选重叠字节数，快照稍后逐个读取。
    cls_client::parent_overlap_get_start(&op, CEPH_NOSNAP);
  } else {
    // 降级后一次读取 HEAD 的完整父信息。
    cls_client::get_parent_start(&op, CEPH_NOSNAP);
  }

  auto aio_comp = create_rados_callback<
    RefreshRequest<I>, &RefreshRequest<I>::handle_v2_get_parent>(this);
  // 让回调按本次选择的布局解码同一个响应缓冲。
  m_out_bl.clear();
  m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, aio_comp, &op,
                                  &m_out_bl);
  aio_comp->release();
}

// 保留重叠字段是否存在的区别，并在新方法不可用时重试一次旧方法。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_parent(int *result) {
  // NOTE: remove support when Mimic is EOLed
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  auto it = m_out_bl.cbegin();
  // 新布局先解释共享父标识，不能把首段当成重叠长度。
  if (!m_legacy_parent) {
    if (*result >= 0) {
      *result = cls_client::parent_get_finish(&it, &m_parent_md.spec);
    }

    std::optional<uint64_t> parent_overlap;
    // 父标识读成功后才解码可选的 HEAD 重叠长度。
    if (*result >= 0) {
      *result = cls_client::parent_overlap_get_finish(&it, &parent_overlap);
    }

    if (*result >= 0) {
      // 可选值存在时即使长度为零也标记为有定义。
      if (parent_overlap) {
        m_parent_md.overlap = *parent_overlap;
        m_head_parent_overlap = true;
      } else {
        // 字段缺失先保留共享标识，快照仍可能引用它。
        m_parent_md.overlap = 0;
        m_head_parent_overlap = false;
      }
    }
  // 旧布局直接解出父标识及重叠值，不区分字段缺失。
  } else if (*result >= 0) {
    *result = cls_client::get_parent_finish(&it, &m_parent_md.spec,
                                            &m_parent_md.overlap);
    m_head_parent_overlap = true;
  }

  // 只有第一次遇到方法不支持才切换布局，避免旧接口反复重试。
  if (*result == -EOPNOTSUPP && !m_legacy_parent) {
    ldout(cct, 10) << "retrying using legacy parent method" << dendl;
    // 记住兼容模式，后续快照的父信息也要按旧协议读取。
    m_legacy_parent = true;
    send_v2_get_parent();
    return nullptr;
  // 旧接口仍失败或遇到其他错误时结束请求。
  } else if (*result < 0) {
    lderr(cct) << "failed to retrieve parent: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 新格式以迁移特性位决定是否需要额外验证迁移头。
  if ((m_features & RBD_FEATURE_MIGRATING) != 0) {
    ldout(cct, 1) << "migrating feature set" << dendl;
    send_get_migration_header();
  } else {
    // 未处于迁移时清空可能过期的源描述并开始读取配置。
    m_migration_spec = {};
    send_v2_get_metadata();
  }
  return nullptr;
}

// 先收集镜像级配置，让它在后续与池级键合并时优先。
template <typename I>
void RefreshRequest<I>::send_v2_get_metadata() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  auto ctx = create_context_callback<
    RefreshRequest<I>, &RefreshRequest<I>::handle_v2_get_metadata>(this);
  // 重试必须清除旧的合并结果，否则已删除的配置仍可能生效。
  m_metadata.clear();
  // 从配置前缀开始分页，只保留相应键并过滤内部键，零表示不设总条数上限。
  auto req = GetMetadataRequest<I>::create(
    m_image_ctx.md_ctx, m_image_ctx.header_oid, true,
    ImageCtx::METADATA_CONF_PREFIX, ImageCtx::METADATA_CONF_PREFIX, 0U,
    &m_metadata, ctx);
  // 子请求负责续页，所有匹配项收集结束后才回调。
  req->send();
}

// 镜像配置查询结束后再补齐池级默认值。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_metadata(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 子请求已兼容对象缺失和方法不支持，其余失败直接上报。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve metadata: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 保留已有键，继续向同一张表插入池配置。
  send_v2_get_pool_metadata();
  return nullptr;
}

// 从元数据池默认命名空间读取共享配置。
template <typename I>
void RefreshRequest<I>::send_v2_get_pool_metadata() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  auto ctx = create_context_callback<
    RefreshRequest<I>, &RefreshRequest<I>::handle_v2_get_pool_metadata>(this);
  // 子请求只插入尚不存在的键，池级值不会覆盖镜像同名值。
  auto req = GetMetadataRequest<I>::create(
    m_pool_metadata_io_ctx, RBD_INFO, true, ImageCtx::METADATA_CONF_PREFIX,
    ImageCtx::METADATA_CONF_PREFIX, 0U, &m_metadata, ctx);
  // 池级查询异步完成后才能应用合并结果。
  req->send();
}

// 在其余镜像状态发布前先应用配置覆盖项。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_pool_metadata(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 池配置读取失败时不应用仅含镜像键的临时表。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve pool metadata: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 根据镜像监听器是否尚未注册传入配置更新的线程安全标志。
  bool thread_safe = m_image_ctx.image_watcher->is_unregistered();
  // 此处已更新配置，后续阶段失败不会在本请求内回滚这些设置。
  m_image_ctx.apply_metadata(m_metadata, thread_safe);

  // 配置应用后再核对允许执行的管理操作。
  send_v2_get_op_features();
  return nullptr;
}

// 只为声明了操作特性的镜像发起额外查询。
template <typename I>
void RefreshRequest<I>::send_v2_get_op_features() {
  // 未设置总开关时清零本轮操作位，避免沿用重试前的值。
  if ((m_features & RBD_FEATURE_OPERATIONS) == 0LL) {
    m_op_features = 0;
    // 无需查询时直接进入组归属检查。
    send_v2_get_group();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 获取管理操作的细分能力位，稍后与本客户端支持集合比较。
  cls_client::op_features_get_start(&op);

  librados::AioCompletion *comp = create_rados_callback<
    RefreshRequest<I>, &RefreshRequest<I>::handle_v2_get_op_features>(this);
  // 复用头响应缓冲提交查询，由完成回调填入操作位。
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 提交成功后放弃本地句柄引用，不等待远端执行。
  ceph_assert(r == 0);
  comp->release();
}

// 解码操作能力位，已声明特性的镜像必须能够提供该字段。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_op_features(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": "
                 << "r=" << *result << dendl;

  // -EOPNOTSUPP handler not required since feature bit implies OSD
  // supports the method
  // 读取成功后才能从响应中提取操作掩码。
  if (*result >= 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::op_features_get_finish(&it, &m_op_features);
  }

  // 这里不把方法缺失当成空能力集合，直接返回失败。
  if (*result < 0) {
    lderr(cct) << "failed to retrieve op features: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 继续获取与镜像一起发布的组信息。
  send_v2_get_group();
  return nullptr;
}

// 单独查询镜像头记录的组归属。
template <typename I>
void RefreshRequest<I>::send_v2_get_group() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 读取组的池和组标识，不需要枚举组成员。
  cls_client::image_group_get_start(&op);

  using klass = RefreshRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_group>(this);
  // 清空旧响应后提交头对象查询，返回数据交给组回调。
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 此处只验证提交状态，兼容性判定留在完成阶段。
  ceph_assert(r == 0);
  comp->release();
}

// 允许旧服务端不实现组查询，其他失败仍终止刷新。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_group(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": "
                 << "r=" << *result << dendl;

  // 请求成功时才解码组描述。
  if (*result >= 0) {
    auto it = m_out_bl.cbegin();
    *result = cls_client::image_group_get_finish(&it, &m_group_spec);
  }

  // 方法不支持时按空组处理，避免复用过期组信息。
  if (*result == -EOPNOTSUPP) {
    m_group_spec = {};
  // 其他错误不能推断镜像不属于任何组。
  } else if (*result < 0) {
    lderr(cct) << "failed to retrieve group: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 每轮从完整快照接口开始，按服务端实际返回逐级降级。
  m_legacy_snapshot = LEGACY_SNAPSHOT_DISABLED;
  send_v2_get_snapshots();
  return nullptr;
}

// 将全部快照的属性查询依次追加到同一个头对象读操作。
template <typename I>
void RefreshRequest<I>::send_v2_get_snapshots() {
  // 四组结果都按快照上下文的下标分配，重试时同步缩放。
  m_snap_infos.resize(m_snapc.snaps.size());
  m_snap_flags.resize(m_snapc.snaps.size());
  m_snap_parents.resize(m_snapc.snaps.size());
  m_snap_protection.resize(m_snapc.snaps.size());

  // 无快照则不提交空操作，直接检查 HEAD 的父关系。
  if (m_snapc.snaps.empty()) {
    send_v2_refresh_parent();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  librados::ObjectReadOperation op;
  // 每轮为一个编号连续编码基本属性、父信息、标志与保护状态。
  for (auto snap_id : m_snapc.snaps) {
    // 兼容模式下用多个旧方法拼出一条快照记录。
    if (m_legacy_snapshot != LEGACY_SNAPSHOT_DISABLED) {
      /// NOTE: remove after Luminous is retired
      // 先取名称，再取该版本的逻辑字节数。
      cls_client::get_snapshot_name_start(&op, snap_id);
      cls_client::get_size_start(&op, snap_id);
      // 最老接口不提供时间戳，必须连查询本身一起省略。
      if (m_legacy_snapshot != LEGACY_SNAPSHOT_ENABLED_NO_TIMESTAMP) {
        cls_client::get_snapshot_timestamp_start(&op, snap_id);
      }
    } else {
      // 新方法一次返回包含命名空间在内的快照记录。
      cls_client::snapshot_get_start(&op, snap_id);
    }

    // 父接口的降级独立于快照接口的降级。
    if (m_legacy_parent) {
      cls_client::get_parent_start(&op, snap_id);
    } else {
      // 新父协议只需逐快照查询可选重叠值。
      cls_client::parent_overlap_get_start(&op, snap_id);
    }

    // 逐版本追加状态位，不能从 HEAD 的值推断。
    cls_client::get_flags_start(&op, snap_id);
    // 保护状态是该版本最后一个结果，下一段从下个版本开始。
    cls_client::get_protection_status_start(&op, snap_id);
  }

  using klass = RefreshRequest<I>;
  librados::AioCompletion *comp = create_rados_callback<
    klass, &klass::handle_v2_get_snapshots>(this);
  // 整批共用一个完成回调，提交前清除上一次的响应。
  m_out_bl.clear();
  int r = m_image_ctx.md_ctx.aio_operate(m_image_ctx.header_oid, comp, &op,
                                         &m_out_bl);
  // 验证提交后释放本地引用，批量返回值在回调中检查。
  ceph_assert(r == 0);
  comp->release();
}

// 按请求构造顺序拆解响应，遇到版本变化时重新获取快照上下文。
template <typename I>
Context *RefreshRequest<I>::handle_v2_get_snapshots(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": " << "r=" << *result << dendl;

  auto it = m_out_bl.cbegin();
  // 逐下标推进同一游标，任一字段失败即停止本批解码。
  for (size_t i = 0; i < m_snapc.snaps.size(); ++i) {
    // 旧接口的基本字段分段返回，必须逐项检查前一步结果。
    if (m_legacy_snapshot != LEGACY_SNAPSHOT_DISABLED) {
      /// NOTE: remove after Luminous is retired
      std::string snap_name;
      // 先读名称以确定后续大小字段的起点。
      if (*result >= 0) {
        *result = cls_client::get_snapshot_name_finish(&it, &snap_name);
      }

      uint64_t snap_size = 0;
      // 取快照创建时的镜像大小，对象大小指数仅用于消费响应。
      if (*result >= 0) {
        uint8_t order;
        *result = cls_client::get_size_finish(&it, &snap_size, &order);
      }

      utime_t snap_timestamp;
      // 只有本批实际请求了时间戳才推进对应字节。
      if (*result >= 0 &&
          m_legacy_snapshot != LEGACY_SNAPSHOT_ENABLED_NO_TIMESTAMP) {
        /// NOTE: remove after Jewel is retired
        *result = cls_client::get_snapshot_timestamp_finish(&it,
                                                            &snap_timestamp);
      }

      // 旧接口缺少命名空间，按用户快照生成统一记录。
      if (*result >= 0) {
        m_snap_infos[i] = {m_snapc.snaps[i],
                           {cls::rbd::UserSnapshotNamespace{}},
                           snap_name, snap_size, snap_timestamp, 0};
      }
    // 新接口直接填入同一下标的完整记录。
    } else if (*result >= 0) {
      *result = cls_client::snapshot_get_finish(&it, &m_snap_infos[i]);
    }

    // 基本字段解码成功后才能按父接口格式继续。
    if (*result >= 0) {
      // 旧父接口为每个快照独立返回父标识及覆盖范围。
      if (m_legacy_parent) {
        *result = cls_client::get_parent_finish(&it, &m_snap_parents[i].spec,
                                                &m_snap_parents[i].overlap);
      } else {
        std::optional<uint64_t> parent_overlap;
        // 新接口只返回该快照自己的可选重叠字节数。
        *result = cls_client::parent_overlap_get_finish(&it, &parent_overlap);
        if (*result >= 0) {
          // 重叠字段存在且共享父池编号有效时才能组合父关系。
          if (parent_overlap && m_parent_md.spec.pool_id > -1) {
            m_snap_parents[i].spec = m_parent_md.spec;
            m_snap_parents[i].overlap = *parent_overlap;
          } else {
            // 无对应父关系时覆盖旧槽位，防止重试残留。
            m_snap_parents[i] = {};
          }
        }
      }
    }

    // 父字段之后读取此快照独立的标志。
    if (*result >= 0) {
      *result = cls_client::get_flags_finish(&it, &m_snap_flags[i]);
    }

    // 最后读取保护状态，保持与发送侧字段顺序一致。
    if (*result >= 0) {
      *result = cls_client::get_protection_status_finish(
        &it, &m_snap_protection[i]);
    }

    // 当前版本失败后游标可能已失去边界，停止读取后续版本。
    if (*result < 0) {
      break;
    }
  }

  // 列表和详情分两次读取，期间快照可能被删，限次重读整个头。
  if (*result == -ENOENT && m_enoent_retries++ < MAX_ENOENT_RETRIES) {
    ldout(cct, 10) << "out-of-sync snapshot state detected, retrying" << dendl;
    // 从可变字段开始才能得到更新的编号列表。
    send_v2_get_mutable_metadata();
    return nullptr;
  // 完整记录方法不受支持时，保留编号列表并重发旧方法组合。
  } else if (m_legacy_snapshot == LEGACY_SNAPSHOT_DISABLED &&
             *result == -EOPNOTSUPP) {
    ldout(cct, 10) << "retrying using legacy snapshot methods" << dendl;
    m_legacy_snapshot = LEGACY_SNAPSHOT_ENABLED;
    send_v2_get_snapshots();
    return nullptr;
  // 旧方法组合仍不受支持，再省略时间戳重试一次。
  } else if (m_legacy_snapshot == LEGACY_SNAPSHOT_ENABLED &&
             *result == -EOPNOTSUPP) {
    ldout(cct, 10) << "retrying using legacy snapshot methods (jewel)" << dendl;
    m_legacy_snapshot = LEGACY_SNAPSHOT_ENABLED_NO_TIMESTAMP;
    send_v2_get_snapshots();
    return nullptr;
  // 缺失重试耗尽、最低兼容模式仍失败或其他错误都直接返回。
  } else if (*result < 0) {
    lderr(cct) << "failed to retrieve snapshots: " << cpp_strerror(*result)
               << dendl;
    return m_on_finish;
  }

  // 全部版本已对齐，开始为当前选中视图准备父镜像。
  send_v2_refresh_parent();
  return nullptr;
}

// 用本轮取得的元数据核对当前版本所需的父镜像。
template <typename I>
void RefreshRequest<I>::send_v2_refresh_parent() {
  {
    // 共享镜像锁下读取选中版本并对比现有父句柄。
    std::shared_lock image_locker{m_image_ctx.image_lock};

    ParentImageInfo parent_md;
    MigrationInfo migration_info;
    // 优先解析迁移源，否则按 HEAD 或快照查找普通父关系。
    int r = get_parent_info(m_image_ctx.snap_id, &parent_md, &migration_info);
    // 未要求跳过时，解析失败也进入父请求分支，短路后不再做差异判断。
    if (!m_skip_open_parent_image && (r < 0 ||
        RefreshParentRequest<I>::is_refresh_required(m_image_ctx, parent_md,
                                                     migration_info))) {
      CephContext *cct = m_image_ctx.cct;
      ldout(cct, 10) << this << " " << __func__ << dendl;

      using klass = RefreshRequest<I>;
      Context *ctx = create_context_callback<
        klass, &klass::handle_v2_refresh_parent>(this);
      // 锁内构造候选父请求，实际异步打开留到锁外。
      m_refresh_parent = RefreshParentRequest<I>::create(
        m_image_ctx, parent_md, migration_info, ctx);
    }
  }

  // 父请求存在时等待其回调，避免提前切换锁与映射。
  if (m_refresh_parent != nullptr) {
    m_refresh_parent->send();
  } else {
    // 跳过打开或父关系未变时直接检查独占锁。
    send_v2_init_exclusive_lock();
  }
}

// 区分需要重读的父关系变化和应在应用后上报的错误。
template <typename I>
Context *RefreshRequest<I>::handle_v2_refresh_parent(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 与快照详情共用缺失重试计数，不能各重试十次。
  if (*result == -ENOENT && m_enoent_retries++ < MAX_ENOENT_RETRIES) {
    ldout(cct, 10) << "out-of-sync parent info detected, retrying" << dendl;
    ceph_assert(m_refresh_parent != nullptr);
    // 删除上一轮子请求并清空指针，下一轮会重新选择父镜像。
    delete m_refresh_parent;
    m_refresh_parent = nullptr;
    // 父镜像关系可能已改变，回到头读取而非重复打开同一父镜像。
    send_v2_get_mutable_metadata();
    return nullptr;
  // 其他失败或重试用尽时继续应用已读取的状态。
  } else if (*result < 0) {
    lderr(cct) << "failed to refresh parent image: " << cpp_strerror(*result)
               << dendl;
    // 保留失败结果并跳过新锁、映射和日志的准备阶段。
    save_result(result);
    send_v2_apply();
    return nullptr;
  }

  // 父请求成功后再根据本轮特性决定是否初始化锁。
  send_v2_init_exclusive_lock();
  return nullptr;
}

// 只为需要独占锁且尚无管理器的可写 HEAD 初始化新实例。
template <typename I>
void RefreshRequest<I>::send_v2_init_exclusive_lock() {
  // 特性关闭、只读、选中快照或已有实例时跳过创建。
  if ((m_features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0 ||
      m_read_only || !m_image_ctx.snap_name.empty() ||
      m_image_ctx.exclusive_lock != nullptr) {
    // 即使不创建锁，仍需检查现有视图是否可以加载对象映射。
    send_v2_open_object_map();
    return;
  }

  // implies exclusive lock dynamically enabled or image open in-progress
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // TODO need safe shut down
  // 将新管理器暂存在请求中，到应用阶段才写入镜像。
  m_exclusive_lock = m_image_ctx.create_exclusive_lock();

  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_init_exclusive_lock>(this);

  // 在共享所有权锁下按新特性初始化调度要求，返回后等待回调。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  m_exclusive_lock->init(m_features, ctx);
}

// 初始化管理器后直接转入应用，实际取锁另有流程。
template <typename I>
Context *RefreshRequest<I>::handle_v2_init_exclusive_lock(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 初始化失败记入最终结果，不在底层回调中结束刷新。
  if (*result < 0) {
    lderr(cct) << "failed to initialize exclusive lock: "
               << cpp_strerror(*result) << dendl;
    save_result(result);
  }

  // object map and journal will be opened when exclusive lock is
  // acquired (if features are enabled)
  // 即使初始化报错也安排应用，已保存的错误留给公共出口。
  send_v2_apply();
  return nullptr;
}

// 检查当前客户端能否立即打开日志，必要时先改变后续读写的取锁要求。
template <typename I>
void RefreshRequest<I>::send_v2_open_journal() {
  // 只有日志特性开启、可写 HEAD、尚无日志且本端持锁时才候选打开。
  bool journal_disabled = (
    (m_features & RBD_FEATURE_JOURNALING) == 0 ||
     m_read_only ||
     !m_image_ctx.snap_name.empty() ||
     m_image_ctx.journal != nullptr ||
     m_image_ctx.exclusive_lock == nullptr ||
     !m_image_ctx.exclusive_lock->is_lock_owner());
  bool journal_disabled_by_policy;
  {
    // 共享镜像锁保护日志策略的读取，基本条件不符时不调用策略。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    journal_disabled_by_policy = (
      !journal_disabled &&
      m_image_ctx.get_journal_policy()->journal_disabled());
  }

  // 当前无需或不能打开日志时仍可能需要调整调度层。
  if (journal_disabled || journal_disabled_by_policy) {
    // journal dynamically enabled -- doesn't own exclusive lock
    // 特性已启用且存在锁管理器却没有日志时，检查是否需要读写都先取锁。
    if ((m_features & RBD_FEATURE_JOURNALING) != 0 &&
        !journal_disabled_by_policy &&
        m_image_ctx.exclusive_lock != nullptr &&
        m_image_ctx.journal == nullptr) {
      // 此回调不转发调整结果，完成后继续检查是否要阻塞写。
      auto ctx = new LambdaContext([this](int) {
          send_v2_block_writes();
        });
      // 对读写两个方向设置取锁要求，避免未持锁时直接使用日志路径。
      m_image_ctx.exclusive_lock->set_require_lock(
        true, librbd::io::DIRECTION_BOTH, ctx);
      return;
    }

    // 无需调整取锁要求，继续核对旧日志的关闭条件。
    send_v2_block_writes();
    return;
  }

  // implies journal dynamically enabled since ExclusiveLock will init
  // the journal upon acquiring the lock
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_open_journal>(this);

  // TODO need safe close
  // 持锁期间动态启用日志时，先创建候选实例再异步打开。
  m_journal = m_image_ctx.create_journal();
  m_journal->open(ctx);
}

// 日志打开完成后仍沿统一路径检查写阻塞。
template <typename I>
Context *RefreshRequest<I>::handle_v2_open_journal(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 将打开错误保留到收尾，后续回调可能带回不同结果。
  if (*result < 0) {
    lderr(cct) << "failed to initialize journal: " << cpp_strerror(*result)
               << dendl;
    save_result(result);
  }

  // 继续调度后续阶段，当前回调不负责完成请求。
  send_v2_block_writes();
  return nullptr;
}

// 只有保留独占锁而单独停用现有日志时才由刷新流程阻塞写入。
template <typename I>
void RefreshRequest<I>::send_v2_block_writes() {
  bool disabled_journaling = false;
  {
    // 在共享镜像锁下将新特性与当前已安装的日志指针对照。
    std::shared_lock image_locker{m_image_ctx.image_lock};
    disabled_journaling = ((m_features & RBD_FEATURE_EXCLUSIVE_LOCK) != 0 &&
                           (m_features & RBD_FEATURE_JOURNALING) == 0 &&
                           m_image_ctx.journal != nullptr);
  }

  // 不需单独拆日志时直接发布，关锁路径会自行处理相关资源。
  if (!disabled_journaling) {
    send_v2_apply();
    return;
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // we need to block writes temporarily to avoid in-flight journal
  // writes
  // 在提交前标记已登记阻塞，以便关闭日志后成对解除。
  m_blocked_writes = true;
  Context *ctx = create_context_callback<
    RefreshRequest<I>, &RefreshRequest<I>::handle_v2_block_writes>(this);

  // 在所有权锁保护下请求调度器挡住新写，等待在途写排空和刷新。
  std::shared_lock owner_locker{m_image_ctx.owner_lock};
  m_image_ctx.io_image_dispatcher->block_writes(ctx);
}

// 阻塞回调结束后安排应用，阻塞计数仍保留到日志关闭。
template <typename I>
Context *RefreshRequest<I>::handle_v2_block_writes(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 排空报错也需继续收尾，不能遗留阻塞计数。
  if (*result < 0) {
    lderr(cct) << "failed to block writes: " << cpp_strerror(*result)
               << dendl;
    save_result(result);
  }
  // 将发布工作转交工作队列，保存的错误不会被队列初值覆盖。
  send_v2_apply();
  return nullptr;
}

// 为目标视图选择对象映射，HEAD 与快照的持锁要求不同。
template <typename I>
void RefreshRequest<I>::send_v2_open_object_map() {
  // 未启用或已有映射时跳过，HEAD 还必须可写且本端持有独占锁。
  if ((m_features & RBD_FEATURE_OBJECT_MAP) == 0 ||
      m_image_ctx.object_map != nullptr ||
      (m_image_ctx.snap_name.empty() &&
       (m_read_only ||
        m_image_ctx.exclusive_lock == nullptr ||
        !m_image_ctx.exclusive_lock->is_lock_owner()))) {
    // 无需加载映射也要检查日志是否发生变化。
    send_v2_open_journal();
    return;
  }

  // implies object map dynamically enabled or image open in-progress
  // since SetSnapRequest loads the object map for a snapshot and
  // ExclusiveLock loads the object map for HEAD
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 空快照名走 HEAD 分支，以特殊编号创建当前版本的映射。
  if (m_image_ctx.snap_name.empty()) {
    m_object_map = m_image_ctx.create_object_map(CEPH_NOSNAP);
  } else {
    // 逐项比较本轮快照名，用首次匹配位置取得对应的数字编号。
    for (size_t snap_idx = 0; snap_idx < m_snap_infos.size(); ++snap_idx) {
      if (m_snap_infos[snap_idx].name == m_image_ctx.snap_name) {
        // 映射对象由编号定位，不能直接用名称构造。
        m_object_map = m_image_ctx.create_object_map(
          m_snapc.snaps[snap_idx].val);
        break;
      }
    }

    // 未找到名称时仅记录并跳过映射，不在此处返回快照缺失错误。
    if (m_object_map == nullptr) {
      lderr(cct) << "failed to locate snapshot: " << m_image_ctx.snap_name
                 << dendl;
      send_v2_open_journal();
      return;
    }
  }

  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_open_object_map>(this);
  // 候选映射仍归请求持有，打开结果由下一个回调检查。
  m_object_map->open(ctx);
}

// 处理映射打开结果，允许容量超限时继续无映射运行。
template <typename I>
Context *RefreshRequest<I>::handle_v2_open_object_map(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 所有打开失败都要释放候选引用，避免应用时安装不可用的映射。
  if (*result < 0) {
    lderr(cct) << "failed to open object map: " << cpp_strerror(*result)
               << dendl;
    m_object_map->put();
    m_object_map = nullptr;

    // 超限返回值不计入刷新错误，其他失败留到最终通知。
    if (*result != -EFBIG) {
      save_result(result);
    }
  }

  // 无论映射是否可用，继续按日志自己的条件决定是否打开。
  send_v2_open_journal();
  return nullptr;
}

// 将新格式状态发布移出底层异步回调。
template <typename I>
void RefreshRequest<I>::send_v2_apply() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // ensure we are not in a rados callback when applying updates
  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_apply>(this);
  // 以成功状态排入工作队列，先前失败已另存于请求中。
  m_image_ctx.op_work_queue->queue(ctx, 0);
}

// 在工作队列发布新视图，随后清理被替换的资源。
template <typename I>
Context *RefreshRequest<I>::handle_v2_apply(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // 在两把锁内交换引用，离开应用函数后才发起异步关闭。
  apply();

  // 先清理父镜像，再处理旧锁和独立换出的日志、映射。
  return send_v2_finalize_refresh_parent();
}

// 检查本轮是否创建过需要收尾的父镜像请求。
template <typename I>
Context *RefreshRequest<I>::send_v2_finalize_refresh_parent() {
  // 没有父请求就直接检查旧锁。
  if (m_refresh_parent == nullptr) {
    return send_v2_shut_down_exclusive_lock();
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_finalize_refresh_parent>(this);
  // 若交换出了旧父镜像，关闭后还要重置对象调度层的存在性缓存。
  m_refresh_parent->finalize(ctx);
  // 由父请求结束回调继续，不能在此释放子请求。
  return nullptr;
}

// 父请求收尾后释放其对象并继续关闭链。
template <typename I>
Context *RefreshRequest<I>::handle_v2_finalize_refresh_parent(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 父请求跨越了应用阶段，此时才可删除并清空成员。
  ceph_assert(m_refresh_parent != nullptr);
  delete m_refresh_parent;
  m_refresh_parent = nullptr;

  // 此处不另存清理结果，父镜像准备阶段的失败已单独记录。
  return send_v2_shut_down_exclusive_lock();
}

// 处理应用阶段留下的待关闭独占锁管理器。
template <typename I>
Context *RefreshRequest<I>::send_v2_shut_down_exclusive_lock() {
  // 没有待关锁时检查是否单独换出了日志。
  if (m_exclusive_lock == nullptr) {
    return send_v2_close_journal();
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // exclusive lock feature was dynamically disabled. in-flight IO will be
  // flushed and in-flight requests will be canceled before releasing lock
  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_shut_down_exclusive_lock>(this);
  // 异步关闭负责排空相关操作并从镜像摘下管理器。
  m_exclusive_lock->shut_down(ctx);
  return nullptr;
}

// 关锁回调检查镜像已不再引用旧锁，再归还请求持有的引用。
template <typename I>
Context *RefreshRequest<I>::handle_v2_shut_down_exclusive_lock(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 关锁失败记入最终结果，仍需执行引用清理。
  if (*result < 0) {
    lderr(cct) << "failed to shut down exclusive lock: "
               << cpp_strerror(*result) << dendl;
    save_result(result);
  }

  {
    // 独占所有权锁检查关闭后的指针，避免与锁管理器安装并发观察。
    std::unique_lock owner_locker{m_image_ctx.owner_lock};
    ceph_assert(m_image_ctx.exclusive_lock == nullptr);
  }

  // 确认旧实例仍由请求持有，释放后清空以满足析构约束。
  ceph_assert(m_exclusive_lock != nullptr);
  m_exclusive_lock->put();
  m_exclusive_lock = nullptr;

  // 继续检查是否存在需要本请求关闭的日志。
  return send_v2_close_journal();
}

// 关闭因日志特性单独停用而换出的实例。
template <typename I>
Context *RefreshRequest<I>::send_v2_close_journal() {
  // 没有待关闭日志时无需解除日志切换产生的写阻塞。
  if (m_journal == nullptr) {
    return send_v2_close_object_map();
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // journal feature was dynamically disabled
  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_close_journal>(this);
  // 日志关闭期间保持写阻塞，直到回调释放其引用。
  m_journal->close(ctx);
  return nullptr;
}

// 关闭完成后配平写阻塞，再继续清理对象映射。
template <typename I>
Context *RefreshRequest<I>::handle_v2_close_journal(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 日志关闭错误需要向上层报告，但不能阻止写入恢复。
  if (*result < 0) {
    save_result(result);
    lderr(cct) << "failed to close journal: " << cpp_strerror(*result)
               << dendl;
  }

  // 释放已从镜像换出的日志，清空请求中的所有权记录。
  ceph_assert(m_journal != nullptr);
  m_journal->put();
  m_journal = nullptr;

  // 只有先前确实登记过阻塞才可减少调度器计数。
  ceph_assert(m_blocked_writes);
  m_blocked_writes = false;

  // 解除本请求的阻塞，其他阻塞者仍可让写请求等待。
  m_image_ctx.io_image_dispatcher->unblock_writes();
  // 写阻塞已配平，转向对象映射清理。
  return send_v2_close_object_map();
}

// 若有被换出的旧映射，先异步关闭再检查快照刷新需求。
template <typename I>
Context *RefreshRequest<I>::send_v2_close_object_map() {
  // 无旧映射可直接进入两种格式共用的完成路径。
  if (m_object_map == nullptr) {
    return send_flush_aio();
  }

  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << dendl;

  // object map was dynamically disabled
  using klass = RefreshRequest<I>;
  Context *ctx = create_context_callback<
    klass, &klass::handle_v2_close_object_map>(this);
  // 关闭期间保留引用，完成回调再释放。
  m_object_map->close(ctx);
  return nullptr;
}

// 结束旧映射的生命周期并转入最后的刷新判断。
template <typename I>
Context *RefreshRequest<I>::handle_v2_close_object_map(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 关闭错误只在此记录，未存入首错槽，后续异步步骤可能改变最终结果。
  if (*result < 0) {
    lderr(cct) << "failed to close object map: " << cpp_strerror(*result)
               << dendl;
  }

  ceph_assert(m_object_map != nullptr);

  // 不论关闭结果如何都归还旧映射引用。
  m_object_map->put();
  m_object_map = nullptr;

  // 资源清理已结束，检查新增快照是否需要等待在途 I/O。
  return send_flush_aio();
}

// 统一收尾，部分更新和先前错误都不能跳过必要的内部刷新。
template <typename I>
Context *RefreshRequest<I>::send_flush_aio() {
  // 只有没有更早错误时，才用重启提示标记延迟的独占锁变更。
  if (m_incomplete_update && m_error_result == 0) {
    // if this was a partial refresh, notify ImageState
    // 常规镜像状态机收到此码会保留原刷新序号，留待后续重新检查。
    m_error_result = -ERESTART;
  }

  // 本轮发现至少一个新增快照编号才发起这次内部刷新。
  if (m_flush_aio) {
    CephContext *cct = m_image_ctx.cct;
    ldout(cct, 10) << this << " " << __func__ << dendl;

    // 在共享所有权锁下创建并提交刷新，完成通知经异步路径返回。
    std::shared_lock owner_locker{m_image_ctx.owner_lock};
    auto ctx = create_context_callback<
      RefreshRequest<I>, &RefreshRequest<I>::handle_flush_aio>(this);
    // 启动一个镜像级刷新完成对象，跟踪下层请求的结束。
    auto aio_comp = io::AioCompletion::create_and_start(
      ctx, util::get_image_ctx(&m_image_ctx), io::AIO_TYPE_FLUSH);
    // 从刷新层之后继续分派并注明内部来源，避免再次等待本次元数据刷新。
    auto req = io::ImageDispatchSpec::create_flush(
      m_image_ctx, io::IMAGE_DISPATCH_LAYER_REFRESH, aio_comp,
      io::FLUSH_SOURCE_REFRESH, {});
    // 对象层刷新完成前不通知上层，发送后由完成对象接手续程。
    req->send();
    return nullptr;
  // 无需刷新但有保存的错误时，另排一次回调传递该错误。
  } else if (m_error_result < 0) {
    // propagate saved error back to caller
    Context *ctx = create_context_callback<
      RefreshRequest<I>, &RefreshRequest<I>::handle_error>(this);
    // 用队列回调的结果槽承接先前错误，避免沿用清理阶段的成功码。
    m_image_ctx.op_work_queue->queue(ctx, 0);
    return nullptr;
  }

  // 无额外工作时交还最终通知，适配器沿用当前回调结果。
  return m_on_finish;
}

// 等待内部刷新完成后再合并早期错误与本次刷新结果。
template <typename I>
Context *RefreshRequest<I>::handle_flush_aio(int *result) {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;

  // 先记录刷新本身的失败，即使稍后会被先前错误覆盖。
  if (*result < 0) {
    lderr(cct) << "failed to flush pending AIO: " << cpp_strerror(*result)
               << dendl;
  }

  // 将当前结果槽交给统一的错误选择逻辑。
  return handle_error(result);
}

// 在最后一次状态回调中确定最终交付的错误码。
template <typename I>
Context *RefreshRequest<I>::handle_error(int *result) {
  // 已保存的负值优先，否则保留本次回调传入的状态。
  if (m_error_result < 0) {
    *result = m_error_result;

    CephContext *cct = m_image_ctx.cct;
    ldout(cct, 10) << this << " " << __func__ << ": r=" << *result << dendl;
  }
  // 适配器以选定结果完成异步通知并销毁本请求。
  return m_on_finish;
}

// 将本轮头信息、快照索引和运行期资源一起发布到镜像上下文。
template <typename I>
void RefreshRequest<I>::apply() {
  CephContext *cct = m_image_ctx.cct;
  ldout(cct, 20) << this << " " << __func__ << dendl;

  // 同时独占所有权锁和镜像锁，使读写调度不能在交换中途取得不配套的状态。
  std::scoped_lock locker{m_image_ctx.owner_lock, m_image_ctx.image_lock};

  // 先同步只读原因及结论，再更新 HEAD 字节大小。
  m_image_ctx.read_only_flags = m_read_only_flags;
  m_image_ctx.read_only = m_read_only;
  m_image_ctx.size = m_size;
  // 发布远端锁的持有者、标签与模式，本地管理器另行交接。
  m_image_ctx.lockers = m_lockers;
  m_image_ctx.lock_tag = m_lock_tag;
  m_image_ctx.exclusive_locked = m_exclusive_locked;

  // 建立目标快照编号到源编号的反查表，供重建父关系时使用。
  std::map<uint64_t, uint64_t> migration_reverse_snap_seq;

  // 旧格式从原始头恢复布局，不保留新格式专有特性和标志。
  if (m_image_ctx.old_format) {
    m_image_ctx.order = m_order;
    m_image_ctx.features = 0;
    m_image_ctx.flags = 0;
    m_image_ctx.op_features = 0;
    m_image_ctx.operations_disabled = false;
    // 移交对象名前缀，并用元数据池编号初始化旧格式数据布局。
    m_image_ctx.object_prefix = std::move(m_object_prefix);
    m_image_ctx.init_layout(m_image_ctx.md_ctx.get_id());
  } else {
    // HEAD revision doesn't have a defined overlap so it's only
    // applicable to snapshots
    // 快照父关系已单独保存，HEAD 没有重叠字段时清掉共享父描述。
    if (!m_head_parent_overlap) {
      m_parent_md = {};
    }

    // 用本轮值替换 HEAD 的镜像特性、状态位及操作能力。
    m_image_ctx.features = m_features;
    m_image_ctx.flags = m_flags;
    m_image_ctx.op_features = m_op_features;
    // 存在客户端未知的操作能力位时禁用相关管理操作。
    m_image_ctx.operations_disabled = (
      (m_op_features & ~RBD_OPERATION_FEATURES_ALL) != 0ULL);
    // 同步组归属，空描述也要覆盖旧组。
    m_image_ctx.group_spec = m_group_spec;

    bool migration_info_valid;
    // 直接在镜像上下文中构造迁移源及其快照映射。
    int r = get_migration_info(&m_image_ctx.parent_md,
                               &m_image_ctx.migration_info,
                               &migration_info_valid);
    // 这里把迁移描述有效性视为前置条件，异常不会转成普通回调错误。
    ceph_assert(r == 0); // validated in refresh parent step

    // 仅使用迁移源时才需要从目标快照反查源版本。
    if (migration_info_valid) {
      // 每个源编号对应的列表首项是它直接映射的目标编号。
      for (auto it : m_image_ctx.migration_info.snap_map) {
        migration_reverse_snap_seq[it.second.front()] = it.first;
      }
    } else {
      // 普通镜像恢复头中父关系，并清除之前的迁移状态。
      m_image_ctx.parent_md = m_parent_md;
      m_image_ctx.migration_info = {};
    }

    // 通过元数据池所属集群查询最低兼容的 OSD 版本。
    librados::Rados rados(m_image_ctx.md_ctx);
    int8_t require_osd_release;
    r = rados.get_min_compatible_osd(&require_osd_release);
    // 查询成功且至少达到指定版本时置位稀疏复制能力，失败时不改原值。
    if (r == 0 && require_osd_release >= CEPH_RELEASE_OCTOPUS) {
      m_image_ctx.enable_sparse_copyup = true;
    }
  }

  // 清空旧索引之前，逐个判断本轮编号是否首次被本地观察到。
  for (size_t i = 0; i < m_snapc.snaps.size(); ++i) {
    std::vector<librados::snap_t>::const_iterator it = std::find(
      m_image_ctx.snaps.begin(), m_image_ctx.snaps.end(),
      m_snapc.snaps[i].val);
    // 只要一个新编号就需要一次刷新，仅删除旧快照不会触发此条件。
    if (it == m_image_ctx.snaps.end()) {
      m_flush_aio = true;
      ldout(cct, 20) << "new snapshot id=" << m_snapc.snaps[i].val
                     << " name=" << m_snap_infos[i].name
                     << " size=" << m_snap_infos[i].image_size
                     << dendl;
    }
  }

  // 一起清除编号列表、按编号查详情和按名称查编号的旧索引。
  m_image_ctx.snaps.clear();
  m_image_ctx.snap_info.clear();
  m_image_ctx.snap_ids.clear();
  // 从 HEAD 父重叠字节数开始，遍历时累计未直接映射版本的上界。
  auto overlap = m_image_ctx.parent_md.overlap;
  // 按快照上下文顺序逐项重建，平行数组用同一位置取值。
  for (size_t i = 0; i < m_snapc.snaps.size(); ++i) {
    // 旧格式没有逐快照标志和保护字段，使用零及未保护状态。
    uint64_t flags = m_image_ctx.old_format ? 0 : m_snap_flags[i];
    uint8_t protection_status = m_image_ctx.old_format ?
      static_cast<uint8_t>(RBD_PROTECTION_STATUS_UNPROTECTED) :
      m_snap_protection[i];
    ParentImageInfo parent;
    // 旧格式保留默认空父信息，新格式还需区分迁移和普通克隆。
    if (!m_image_ctx.old_format) {
      // 迁移目标以源镜像为父，再按快照映射细化源版本。
      if (!m_image_ctx.migration_info.empty()) {
        parent = m_image_ctx.parent_md;
        // 反查当前目标编号是否直接对应源快照或源 HEAD。
        auto it = migration_reverse_snap_seq.find(m_snapc.snaps[i].val);
        // 直接映射时使用对应源编号，重叠范围取该快照完整大小。
        if (it != migration_reverse_snap_seq.end()) {
          parent.spec.snap_id = it->second;
          parent.overlap = m_snap_infos[i].image_size;
        } else {
          // 未直接映射的版本沿用源 HEAD，累计取较小值以限制可回读范围。
          overlap = std::min(overlap, m_snap_infos[i].image_size);
          parent.overlap = overlap;
        }
      } else {
        // 非迁移镜像直接使用该快照查询到的独立父信息。
        parent = m_snap_parents[i];
      }
    }
    // 同时登记命名空间、名称、编号及版本属性，恢复双向查找。
    m_image_ctx.add_snap(m_snap_infos[i].snapshot_namespace,
                         m_snap_infos[i].name, m_snapc.snaps[i].val,
                         m_snap_infos[i].image_size, parent,
                         protection_status, flags,
                         m_snap_infos[i].timestamp);
  }
  // 最终 HEAD 重叠范围不能超过累计上界或当前镜像大小。
  m_image_ctx.parent_md.overlap = std::min(overlap, m_image_ctx.size);
  // 更新供后续写入使用的快照序列和编号集合。
  m_image_ctx.snapc = m_snapc;

  // 用命名空间和名称反查原编号，同名快照被删除后重建也会失配。
  if (m_image_ctx.snap_id != CEPH_NOSNAP &&
      m_image_ctx.get_snap_id(m_image_ctx.snap_namespace,
                              m_image_ctx.snap_name) != m_image_ctx.snap_id) {
    lderr(cct) << "tried to read from a snapshot that no longer exists: "
               << m_image_ctx.snap_name << dendl;
    // 标记已选版本不可用，不能静默切换到同名的新快照。
    m_image_ctx.snap_exists = false;
  }

  // 锁内交换父镜像与所属集群句柄，旧父留待锁外关闭。
  if (m_refresh_parent != nullptr) {
    m_refresh_parent->apply();
  }
  // 数据池句柄有效时才可更新底层写入的快照上下文。
  if (m_image_ctx.data_ctx.is_valid()) {
    // 同步自管理快照的写序列与编号列表，供后续写入区分版本。
    m_image_ctx.data_ctx.selfmanaged_snap_set_write_ctx(m_image_ctx.snapc.seq,
                                                        m_image_ctx.snaps);
    // 重建数据 I/O 上下文，使新请求取得刚发布的快照信息。
    m_image_ctx.rebuild_data_io_context();
  }

  // handle dynamically enabled / disabled features
  // 若原有管理器而新特性已关锁，交由管理器统一关闭依赖资源。
  if (m_image_ctx.exclusive_lock != nullptr &&
      !m_image_ctx.test_features(RBD_FEATURE_EXCLUSIVE_LOCK,
                                 m_image_ctx.image_lock)) {
    // disabling exclusive lock will automatically handle closing
    // object map and journaling
    ceph_assert(m_exclusive_lock == nullptr);
    // 留下待关闭的指针，镜像侧指针由异步关锁流程摘除。
    m_exclusive_lock = m_image_ctx.exclusive_lock;
  } else {
    // 新管理器只能装入空槽，避免覆盖仍在使用的旧锁。
    if (m_exclusive_lock != nullptr) {
      ceph_assert(m_image_ctx.exclusive_lock == nullptr);
      std::swap(m_exclusive_lock, m_image_ctx.exclusive_lock);
    }
    // 在保留独占锁的路径中独立处理日志启停。
    if (!m_image_ctx.test_features(RBD_FEATURE_JOURNALING,
                                   m_image_ctx.image_lock)) {
      // 未启用读时复制且原有日志存在，停日志后读路径可撤销取锁要求。
      if (!m_image_ctx.clone_copy_on_read && m_image_ctx.journal != nullptr) {
        m_image_ctx.exclusive_lock->unset_require_lock(io::DIRECTION_READ);
      }
      // 把旧日志换到请求中，锁外关闭后才恢复写调度。
      std::swap(m_journal, m_image_ctx.journal);
    // 日志仍启用时仅在准备了新实例的情况下替换。
    } else if (m_journal != nullptr) {
      std::swap(m_journal, m_image_ctx.journal);
    }
    // 映射被禁用或已准备新映射时才交换，否则保留当前映射。
    if (!m_image_ctx.test_features(RBD_FEATURE_OBJECT_MAP,
                                   m_image_ctx.image_lock) ||
        m_object_map != nullptr) {
      std::swap(m_object_map, m_image_ctx.object_map);
    }
  }
}

// 解析指定读版本的父关系，处于有效迁移阶段时优先使用源镜像。
template <typename I>
int RefreshRequest<I>::get_parent_info(uint64_t snap_id,
                                       ParentImageInfo *parent_md,
                                       MigrationInfo *migration_info) {
  bool migration_info_valid;
  // 先验证迁移描述并尝试填充两个输出对象。
  int r = get_migration_info(parent_md, migration_info, &migration_info_valid);
  // 描述异常直接返回，不能把错误默认为没有迁移。
  if (r < 0) {
    return r;
  }

  // 迁移源已提供父信息时不再查询普通快照父记录。
  if (migration_info_valid) {
    return 0;
  // 普通 HEAD 使用本轮头信息，并清空迁移输出。
  } else if (snap_id == CEPH_NOSNAP) {
    *parent_md = m_parent_md;
    *migration_info = {};
    return 0;
  } else {
    // 普通快照按数字编号定位，找到后从同下标取父信息。
    for (size_t i = 0; i < m_snapc.snaps.size(); ++i) {
      if (m_snapc.snaps[i].val == snap_id) {
        *parent_md = m_snap_parents[i];
        *migration_info = {};
        return 0;
      }
    }
  }
  // 未找到指定版本时返回不存在，由父刷新入口决定后续处理。
  return -ENOENT;
}

// 从迁移描述派生读穿所需的父定位、重叠范围及深复制快照映射。
template <typename I>
int RefreshRequest<I>::get_migration_info(ParentImageInfo *parent_md,
                                          MigrationInfo *migration_info,
                                          bool* migration_info_valid) {
  CephContext *cct = m_image_ctx.cct;
  // 只有已准备、执行中或中止中的目标镜像仍以迁移源为父。
  if (m_migration_spec.header_type != cls::rbd::MIGRATION_HEADER_TYPE_DST ||
      (m_migration_spec.state != cls::rbd::MIGRATION_STATE_PREPARED &&
       m_migration_spec.state != cls::rbd::MIGRATION_STATE_EXECUTING &&
       m_migration_spec.state != cls::rbd::MIGRATION_STATE_ABORTING)) {
    // 其他情况中，非源端若指定了池且尚未执行完毕，则描述不合法。
    if (m_migration_spec.header_type != cls::rbd::MIGRATION_HEADER_TYPE_SRC &&
        m_migration_spec.pool_id != -1 &&
        m_migration_spec.state != cls::rbd::MIGRATION_STATE_EXECUTED) {
      lderr(cct) << this << " " << __func__ << ": invalid migration spec"
                 << dendl;
      return -EINVAL;
    }

    // 无迁移、源端或已执行完毕时让调用者回到普通父关系。
    *migration_info_valid = false;
    return 0;
  }

  // 提供独立源描述时通过它定位源，父标识只需表明存在迁移源。
  if (!m_migration_spec.source_spec.empty()) {
    // use special pool id just to indicate a parent (migration source image)
    // exists
    // 用特殊池编号占位，避免把外部源当成本地池中的镜像查找。
    parent_md->spec.pool_id = std::numeric_limits<int64_t>::max();
    parent_md->spec.pool_namespace = "";
    parent_md->spec.image_id = "";
  } else {
    // 本地源直接使用描述中的池、命名空间和镜像编号。
    parent_md->spec.pool_id = m_migration_spec.pool_id;
    parent_md->spec.pool_namespace = m_migration_spec.pool_namespace;
    parent_md->spec.image_id = m_migration_spec.image_id;
  }
  // 先指向源 HEAD，重建各快照记录时再替换为具体源编号。
  parent_md->spec.snap_id = CEPH_NOSNAP;
  // HEAD 可回读的字节数受目标当前大小和迁移重叠值双重限制。
  parent_md->overlap = std::min(m_size, m_migration_spec.overlap);

  // 复制源到目标的编号对应表，补充 HEAD 映射时不修改原始迁移描述。
  auto snap_seqs = m_migration_spec.snap_seqs;
  // If new snapshots have been created on destination image after
  // migration stared, map the source CEPH_NOSNAP to the earliest of
  // these snapshots.
  // 以最后一项对应的目标编号为界，无初始快照时从零开始。
  snapid_t snap_id = snap_seqs.empty() ? 0 : snap_seqs.rbegin()->second;
  // 反向遍历降序编号得到升序范围，寻找严格大于边界的首个目标快照。
  auto it = std::upper_bound(m_snapc.snaps.rbegin(), m_snapc.snaps.rend(),
                             snap_id);
  // 存在迁移后新增快照时，最早的那个承接源 HEAD。
  if (it != m_snapc.snaps.rend()) {
    snap_seqs[CEPH_NOSNAP] = *it;
  } else {
    // 没有更新的快照时，源 HEAD 直接对应目标 HEAD。
    snap_seqs[CEPH_NOSNAP] = CEPH_NOSNAP;
  }

  std::set<uint64_t> snap_ids;
  // 收集映射表的目标编号并去重，供计算迁移整体重叠范围使用。
  for (auto& it : snap_seqs) {
    snap_ids.insert(it.second);
  }
  // 只有目标 HEAD 本身在映射中时才以其重叠长度为起点。
  uint64_t overlap = snap_ids.find(CEPH_NOSNAP) != snap_ids.end() ?
    parent_md->overlap : 0;
  // 遍历现存目标快照，仅让映射命中的版本参与最大值计算。
  for (size_t i = 0; i < m_snapc.snaps.size(); ++i) {
    if (snap_ids.find(m_snapc.snaps[i].val) != snap_ids.end()) {
      // 较大的历史快照可能超出当前 HEAD，迁移范围仍需覆盖它。
      overlap = std::max(overlap, m_snap_infos[i].image_size);
    }
  }

  // 汇总源定位、整体重叠字节数和扁平化选项，映射稍后单独填入。
  *migration_info = {m_migration_spec.pool_id, m_migration_spec.pool_namespace,
                     m_migration_spec.image_name, m_migration_spec.image_id,
                     m_migration_spec.source_spec, {}, overlap,
                     m_migration_spec.flatten};
  // 标记输出有效，使调用方优先采用此迁移源。
  *migration_info_valid = true;

  // 对全部源版本生成目标编号列表，每个列表首项用于反查直接对应的版本。
  deep_copy::util::compute_snap_map(m_image_ctx.cct, 0, CEPH_NOSNAP, {},
                                    snap_seqs, &migration_info->snap_map);
  return 0;
}

} // namespace image
} // namespace librbd

template class librbd::image::RefreshRequest<librbd::ImageCtx>;
