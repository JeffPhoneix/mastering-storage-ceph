// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Snapshot.h"
#include "cls/rbd/cls_rbd_types.h"
#include "common/errno.h"
#include "librbd/internal.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/api/Image.h"
#include "include/Context.h"
#include "common/Cond.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Snapshot: " << __func__ << ": "

using librados::snap_t;

namespace librbd {
namespace api {

namespace {

// 将组快照中保存的标识解析为调用方可见的名称。
class GetGroupVisitor {
public:
  // 使用所属镜像的进程上下文报告跨池查询错误。
  CephContext* cct;
  // 借用镜像元数据池连接创建组所在池的访问上下文。
  librados::IoCtx *image_ioctx;
  // 两次查询都成功后才填写调用方提供的结构。
  snap_group_namespace_t *group_snap;

  // 访问器仅在本次命名空间分派期间借用这些指针。
  explicit GetGroupVisitor(CephContext* cct, librados::IoCtx *_image_ioctx,
                           snap_group_namespace_t *group_snap)
    : cct(cct), image_ioctx(_image_ioctx), group_snap(group_snap) {};

  // 快照存在但类型不匹配时返回参数错误。
  template <typename T>
  inline int operator()(const T&) const {
    // ignore other than GroupSnapshotNamespace types.
    return -EINVAL;
  }

  // 组与成员镜像可能分属不同池，按记录中的组池定位。
  inline int operator()(
      const cls::rbd::GroupSnapshotNamespace& snap_namespace) {
    IoCtx group_ioctx;
    // 用组池编号建立连接，打开失败便无法解释后续两个 ID。
    int r = util::create_ioctx(*image_ioctx, "group", snap_namespace.group_pool,
                               {}, &group_ioctx);
    if (r < 0) {
      return r;
    }

    cls::rbd::GroupSnapshot group_snapshot;

    std::string group_name;
    // 从组目录反查当前组名，避免依赖创建时的名称。
    r = cls_client::dir_get_name(&group_ioctx, RBD_GROUP_DIRECTORY,
				 snap_namespace.group_id, &group_name);
    if (r < 0) {
      lderr(cct) << "failed to retrieve group name: " << cpp_strerror(r)
                 << dendl;
      return r;
    }

    // 组快照记录保存在按组 ID 定位的头对象中。
    std::string group_header_oid = util::group_header_name(snap_namespace.group_id);
    // 使用组快照 ID 查询，不能代入成员镜像的快照 ID。
    r = cls_client::group_snap_get_by_id(&group_ioctx,
					 group_header_oid,
					 snap_namespace.group_snapshot_id,
					 &group_snapshot);
    if (r < 0) {
      lderr(cct) << "failed to retrieve group snapshot: " << cpp_strerror(r)
                 << dendl;
      return r;
    }

    // 对外同时提供组池编号和两个解析后的名称。
    group_snap->group_pool = group_ioctx.get_id();
    group_snap->group_name = group_name;
    group_snap->group_snap_name = group_snapshot.name;
    return 0;
  }
};

// 提取被移入快照回收站之前的身份信息。
class GetTrashVisitor {
public:
  // 结果由调用方持有，访问器只写入原始信息。
  snap_trash_namespace_t *trash_snap;

  // 将输出地址绑定到本次访问。
  explicit GetTrashVisitor(snap_trash_namespace_t *trash_snap)
    : trash_snap(trash_snap) {
  }

  // 其他命名空间没有回收前身份，拒绝这种解释。
  template <typename T>
  inline int operator()(const T&) const {
    return -EINVAL;
  }

  // 将内部类型枚举转换为公开枚举并保留原名。
  inline int operator()(
      const cls::rbd::TrashSnapshotNamespace& snap_namespace) {
    trash_snap->original_namespace_type = static_cast<snap_namespace_type_t>(
      snap_namespace.original_snapshot_namespace_type);
    trash_snap->original_name = snap_namespace.original_name;
    return 0;
  }
};

// 将镜像同步快照的内部记录复制到公开结构。
class GetMirrorVisitor {
public:
  // 输出中的集合和字符串在访问结束后仍可使用。
  snap_mirror_namespace_t *mirror_snap;

  // 保存本次查询的输出指针。
  explicit GetMirrorVisitor(snap_mirror_namespace_t *mirror_snap)
    : mirror_snap(mirror_snap) {
  }

  // 非同步快照不能作为复制进度记录读取。
  template <typename T>
  inline int operator()(const T&) const {
    return -EINVAL;
  }

  // 从同一条快照记录提取状态、复制双方和进度。
  inline int operator()(
      const cls::rbd::MirrorSnapshotNamespace& snap_namespace) {
    // 状态和复制完成标记分别返回，调用方可独立判断。
    mirror_snap->state = static_cast<snap_mirror_state_t>(snap_namespace.state);
    mirror_snap->complete = snap_namespace.complete;
    // 保留对端集合以及对应主端快照的身份。
    mirror_snap->mirror_peer_uuids = snap_namespace.mirror_peer_uuids;
    mirror_snap->primary_mirror_uuid = snap_namespace.primary_mirror_uuid;
    mirror_snap->primary_snap_id = snap_namespace.primary_snap_id;
    // 进度单位为对象编号，不换算成字节偏移。
    mirror_snap->last_copied_object_number =
      snap_namespace.last_copied_object_number;
    return 0;
  }
};

} // anonymous namespace

// 查询成员快照对应的组快照，区分查无快照和类型错误。
template <typename I>
int Snapshot<I>::get_group_namespace(I *ictx, uint64_t snap_id,
                                     snap_group_namespace_t *group_snap) {
  // 刷新失败时直接返回，避免用旧的成员关系查询组。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 持共享锁覆盖访问器执行，防止刷新替换正在引用的快照记录。
  std::shared_lock image_locker{ictx->image_lock};
  auto snap_info = ictx->get_snap_info(snap_id);
  // 未找到成员快照时无需访问组池。
  if (snap_info == nullptr) {
    return -ENOENT;
  }

  // 以镜像元数据上下文为起点解析组信息。
  GetGroupVisitor ggv = GetGroupVisitor(ictx->cct, &ictx->md_ctx, group_snap);
  // 分派到实际类型，组目录和组头的错误也由此返回。
  r = snap_info->snap_namespace.visit(ggv);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 查询已移入回收站的快照原名。
template <typename I>
int Snapshot<I>::get_trash_namespace(I *ictx, uint64_t snap_id,
                                     snap_trash_namespace_t *trash_snap) {
  // 先接收可能改变快照命名空间的元数据更新。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 在共享锁内查找并读取，避免快照被并发移除。
  std::shared_lock image_locker{ictx->image_lock};
  auto snap_info = ictx->get_snap_info(snap_id);
  // ID 不存在与存在但尚未移入回收站分别返回不同错误。
  if (snap_info == nullptr) {
    return -ENOENT;
  }

  // 仅回收站类型能填写原名和原命名空间类型。
  auto visitor = GetTrashVisitor(trash_snap);
  r = snap_info->snap_namespace.visit(visitor);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 读取指定快照保存的镜像同步状态。
template <typename I>
int Snapshot<I>::get_mirror_namespace(
    I *ictx, uint64_t snap_id, snap_mirror_namespace_t *mirror_snap) {
  // 若无法刷新则不向调用方提供旧的复制进度。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 锁住本地快照表直到对端集合等字段复制完毕。
  std::shared_lock image_locker{ictx->image_lock};
  auto snap_info = ictx->get_snap_info(snap_id);
  // 快照已消失时没有可供分派的记录。
  if (snap_info == nullptr) {
    return -ENOENT;
  }

  // 由实际命名空间决定能否返回同步信息。
  auto gmv = GetMirrorVisitor(mirror_snap);
  r = snap_info->snap_namespace.visit(gmv);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 直接从快照记录识别类型，供迁移筛选快照。
template <typename I>
int Snapshot<I>::get_namespace_type(I *ictx, uint64_t snap_id,
                                snap_namespace_type_t *namespace_type) {
  // 先同步快照表，刷新错误与查无 ID 分开返回。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  // 共享锁使查到的记录在提取类型之前保持有效。
  std::shared_lock l{ictx->image_lock};
  auto snap_info = ictx->get_snap_info(snap_id);
  // 列举后若快照已被删除，此次查询可能失败。
  if (snap_info == nullptr) {
    return -ENOENT;
  }

  // 只转换类型标签，不解析命名空间中的外部引用。
  *namespace_type = static_cast<snap_namespace_type_t>(
    cls::rbd::get_snap_namespace_type(snap_info->snap_namespace));
  return 0;
}

// 将 ID 解析成 Operations 接受的命名空间与名称。
template <typename I>
int Snapshot<I>::remove(I *ictx, uint64_t snap_id) {
  ldout(ictx->cct, 20) << "snap_remove " << ictx << " " << snap_id << dendl;

  // 刷新后再确定删除目标，避免沿用过期的名称映射。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  cls::rbd::SnapshotNamespace snapshot_namespace;
  std::string snapshot_name;
  {
    // 在同一把读锁下取得成对的名称和命名空间。
    std::shared_lock image_locker{ictx->image_lock};
    auto it = ictx->snap_info.find(snap_id);
    // 缺少该 ID 时不发起删除。
    if (it == ictx->snap_info.end()) {
      return -ENOENT;
    }

    // 复制字段后即可释放读锁，后续请求还要自行查表。
    snapshot_namespace = it->second.snap_namespace;
    snapshot_name = it->second.name;
  }

  // 此时已释放镜像读锁，下层清理快照对象映射时可能需要该锁的写权限。
  C_SaferCond ctx;
  // 仅启用快速差异或日志时才由操作层协调持锁者，否则直接在本地执行。
  ictx->operations->snap_remove(snapshot_namespace, snapshot_name, &ctx);
  // 若仍有 v2 克隆引用，本次移入回收站可成功，按回收站身份再删则返回忙。
  r = ctx.wait();
  return r;
}

// 按 ID 读取名称，允许查询非用户快照。
template <typename I>
int Snapshot<I>::get_name(I *ictx, uint64_t snap_id, std::string *snap_name)
  {
    ldout(ictx->cct, 20) << "snap_get_name " << ictx << " " << snap_id << dendl;

    // 刷新失败时不再查询本地映射。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    // 共享锁防止复制名称期间记录被替换。
    std::shared_lock image_locker{ictx->image_lock};
    r = ictx->get_snap_name(snap_id, snap_name);

    return r;
  }

// 将用户可见名称解析为快照编号。
template <typename I>
int Snapshot<I>::get_id(I *ictx, const std::string& snap_name, uint64_t *snap_id)
  {
    ldout(ictx->cct, 20) << "snap_get_id " << ictx << " " << snap_name << dendl;

    // 先处理待刷新的快照增删或重命名。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    // 在读锁内按用户命名空间查表，忽略其他类型的同名记录。
    std::shared_lock image_locker{ictx->image_lock};
    *snap_id = ictx->get_snap_id(cls::rbd::UserSnapshotNamespace(), snap_name);
    // 将内部未命中标记转成接口错误。
    if (*snap_id == CEPH_NOSNAP)
      return -ENOENT;

    return 0;
  }

// 遍历本地快照表并向调用方追加结果。
template <typename I>
int Snapshot<I>::list(I *ictx, std::vector<snap_info_t>& snaps) {
  ldout(ictx->cct, 20) << "snap_list " << ictx << dendl;

  // 刷新失败时不追加任何条目。
  int r = ictx->state->refresh_if_required();
  if (r < 0)
    return r;

  // 整轮遍历持共享锁，防止迭代期间增删快照。
  std::shared_lock l{ictx->image_lock};
  // 每个 ID 都参与列举，迁移等调用方需另行筛选类型。
  for (auto &it : ictx->snap_info) {
    snap_info_t info;
    info.name = it.second.name;
    info.id = it.first;
    // 复制快照当时的镜像字节数，不能用当前头部大小替代。
    info.size = it.second.size;
    snaps.push_back(info);
  }

  return 0;
}

// 区分查询失败与指定快照确实不存在。
template <typename I>
int Snapshot<I>::exists(I *ictx, const cls::rbd::SnapshotNamespace& snap_namespace,
		        const char *snap_name, bool *exists) {
  ldout(ictx->cct, 20) << "snap_exists " << ictx << " " << snap_name << dendl;

  // 刷新出错时不写存在性结果。
  int r = ictx->state->refresh_if_required();
  if (r < 0)
    return r;

  // 读锁内匹配命名空间和名称，未命中只影响布尔输出。
  std::shared_lock l{ictx->image_lock};
  *exists = ictx->get_snap_id(snap_namespace, snap_name) != CEPH_NOSNAP;
  return 0;
}

// 将公开创建参数转换为用户快照操作。
template <typename I>
int Snapshot<I>::create(I *ictx, const char *snap_name, uint32_t flags,
                        ProgressContext& pctx) {
  ldout(ictx->cct, 20) << "snap_create " << ictx << " " << snap_name
                       << " flags: " << flags << dendl;

  uint64_t internal_flags = 0;
  // 校验并转换标志，失败时尚未发出创建请求。
  int r = util::snap_create_flags_api_to_internal(ictx->cct, flags,
                                                  &internal_flags);
  if (r < 0) {
    return r;
  }

  // 使用用户命名空间并将进度接收器传入实际创建流程。
  return ictx->operations->snap_create(cls::rbd::UserSnapshotNamespace(),
                                       snap_name, internal_flags, pctx);
}

// 按调用方要求依次解除克隆依赖和保护，再请求删除。
template <typename I>
int Snapshot<I>::remove(I *ictx, const char *snap_name, uint32_t flags,
                        ProgressContext& pctx) {
  ldout(ictx->cct, 20) << "snap_remove " << ictx << " " << snap_name << " flags: " << flags << dendl;

  int r = 0;

  // 先刷新镜像，避免在过期的快照视图上开始展平。
  r = ictx->state->refresh_if_required();
  if (r < 0)
    return r;

  // 只有显式要求时才为子镜像复制其依赖的父数据。
  if (flags & RBD_SNAP_REMOVE_FLATTEN) {
     r = Image<I>::flatten_children(ictx, snap_name, pctx);
     // 展平失败即停止，之前已展平的子镜像不会在此回滚。
     if (r < 0) {
	return r;
     }
  }

  bool protect;
  // 展平可能耗时，结束后再查询用户快照的保护状态。
  r = is_protected(ictx, snap_name, &protect);
  if (r < 0) {
    return r;
  }

  // 同时满足受保护和允许解除保护才发起修改。
  if (protect && flags & RBD_SNAP_REMOVE_UNPROTECT) {
    // 由操作层处理解除保护，失败时不再尝试删除。
    r = ictx->operations->snap_unprotect(cls::rbd::UserSnapshotNamespace(), snap_name);
    if (r < 0) {
      lderr(ictx->cct) << "failed to unprotect snapshot: " << snap_name << dendl;
      return r;
    }

    // 重新读取状态，核实解除保护操作的后置条件。
    r = is_protected(ictx, snap_name, &protect);
    if (r < 0) {
      return r;
    }
    // 操作成功却仍受保护会触发进程终止。
    if (protect) {
      lderr(ictx->cct) << "snapshot is still protected after unprotection" << dendl;
      ceph_abort();
    }
  }

  C_SaferCond ctx;
  // 未要求解除保护也会提交删除，操作层复查时若仍为受保护状态则返回忙。
  ictx->operations->snap_remove(cls::rbd::UserSnapshotNamespace(), snap_name, &ctx);

  // 等待回调，旧格式直接释放快照编号，新格式可能只完成移入回收站。
  r = ctx.wait();
  return r;
}

// 直接查当前快照表，此路径没有自行刷新或获取镜像读锁。
template <typename I>
int Snapshot<I>::get_timestamp(I *ictx, uint64_t snap_id, struct timespec *timestamp) {
  auto snap_it = ictx->snap_info.find(snap_id);
  // 找不到 ID 时不改写输出时间。
  if (snap_it == ictx->snap_info.end()) {
    return -ENOENT;
  }
  // 保留秒和纳秒分量，转换为公开接口的时间结构。
  utime_t time = snap_it->second.timestamp;
  time.to_timespec(timestamp);
  return 0;
}

// 从镜像头读取快照数量限制。
template <typename I>
int Snapshot<I>::get_limit(I *ictx, uint64_t *limit) {
  int r = cls_client::snapshot_get_limit(&ictx->md_ctx, ictx->header_oid,
                                         limit);
  // 仅对不支持该操作的旧端使用最大无符号值表示无限制。
  if (r == -EOPNOTSUPP) {
    *limit = UINT64_MAX;
    r = 0;
  }
  return r;
}

// 委托操作层修改限制，本地不直接改写头对象。
template <typename I>
int Snapshot<I>::set_limit(I *ictx, uint64_t limit) {
  return ictx->operations->snap_set_limit(limit);
}

// 只有明确解除保护才返回假，能否彻底删除还取决于克隆引用。
template <typename I>
int Snapshot<I>::is_protected(I *ictx, const char *snap_name, bool *protect) {
  ldout(ictx->cct, 20) << "snap_is_protected " << ictx << " " << snap_name
		       << dendl;

  // 刷新后再判断，避免遗漏刚完成的解除保护。
  int r = ictx->state->refresh_if_required();
  if (r < 0)
    return r;

  // 共享锁覆盖名称到 ID 以及 ID 到状态的两次查询。
  std::shared_lock l{ictx->image_lock};
  snap_t snap_id = ictx->get_snap_id(cls::rbd::UserSnapshotNamespace(), snap_name);
  // 不存在的快照不能当作未保护快照。
  if (snap_id == CEPH_NOSNAP)
    return -ENOENT;
  bool is_unprotected;
  // 只有明确处于未保护状态才允许将保护标志清零。
  r = ictx->is_snap_unprotected(snap_id, &is_unprotected);
  // consider both PROTECTED or UNPROTECTING to be 'protected',
  // since in either state they can't be deleted
  *protect = !is_unprotected;
  return r;
}

// 按输入限定的命名空间查找并返回完整记录。
template <typename I>
int Snapshot<I>::get_namespace(I *ictx, const char *snap_name,
                               cls::rbd::SnapshotNamespace *snap_namespace) {
  ldout(ictx->cct, 20) << "get_snap_namespace " << ictx << " " << snap_name
                       << dendl;

  // 刷新失败时保留调用方传入的命名空间。
  int r = ictx->state->refresh_if_required();
  if (r < 0)
    return r;
  // 读锁确保解析名称和回填记录使用同一份快照表。
  std::shared_lock l{ictx->image_lock};
  snap_t snap_id = ictx->get_snap_id(*snap_namespace, snap_name);
  // 指定命名空间未命中时不会尝试其他类型。
  if (snap_id == CEPH_NOSNAP)
    return -ENOENT;
  // 命中后用该 ID 的实际命名空间覆盖输入。
  r = ictx->get_snap_namespace(snap_id, snap_namespace);
  return r;
}

} // namespace api
} // namespace librbd

template class librbd::api::Snapshot<librbd::ImageCtx>;
