// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/api/Mirror.h"
#include "librbd/api/Namespace.h"
#include "librbd/ImageCtx.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Namespace: " << __func__ << ": "

namespace librbd {
namespace api {

namespace {

// 删除具名空间时逐个清理这些已知管理对象，操作限于目标命名空间。
const std::list<std::string> POOL_OBJECTS {
  RBD_CHILDREN,
  RBD_GROUP_DIRECTORY,
  RBD_INFO,
  RBD_MIRRORING,
  RBD_TASK,
  RBD_TRASH,
  RBD_DIRECTORY
};

} // anonymous namespace

// 先在默认空间登记名称，再初始化目标空间的管理对象。
template <typename I>
int Namespace<I>::create(librados::IoCtx& io_ctx, const std::string& name)
{
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 5) << "name=" << name << dendl;

  // 空名保留给默认命名空间，不能显式创建。
  if (name.empty()) {
    return -EINVAL;
  }

  // 从池连接查询集群允许的最低存储节点版本。
  librados::Rados rados(io_ctx);
  int8_t require_osd_release;
  // 以兼容版本下限判断能否使用命名空间功能。
  int r = rados.get_min_compatible_osd(&require_osd_release);
  // 无法确认版本时停止，尚未登记名称。
  if (r < 0) {
    lderr(cct) << "failed to retrieve min OSD release: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 兼容下限早于所需版本时返回功能不可用。
  if (require_osd_release < CEPH_RELEASE_NAUTILUS) {
    ldout(cct, 1) << "namespace support requires nautilus or later OSD"
                  << dendl;
    return -ENOSYS;
  }


  librados::IoCtx default_ns_ctx;
  // 复制上下文，避免切换调用方正在使用的命名空间。
  default_ns_ctx.dup(io_ctx);
  // 名称登记表固定放在默认空间。
  default_ns_ctx.set_namespace("");

  // 先占用名称，登记失败时不能清理其他创建者的对象。
  r = cls_client::namespace_add(&default_ns_ctx, name);
  // 包括名称冲突在内的登记错误直接返回。
  if (r < 0) {
    lderr(cct) << "failed to add namespace: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 回滚结果另存，保留触发失败的原始错误。
  int ret_val;
  librados::IoCtx ns_ctx;
  // 为目标对象单独复制上下文，保留默认空间句柄用于回滚。
  ns_ctx.dup(io_ctx);
  // 后续回收站和目录操作只作用于新空间。
  ns_ctx.set_namespace(name);

  // 非排他创建回收站，允许对象已存在。
  r = ns_ctx.create(RBD_TRASH, false);
  // 回收站创建失败只需尝试撤销名称登记。
  if (r < 0) {
    lderr(cct) << "failed to create trash: " << cpp_strerror(r) << dendl;
    goto remove_namespace;
  }

  // 将镜像目录置为就绪，使存在性检查可以通过。
  r = cls_client::dir_state_set(&ns_ctx, RBD_DIRECTORY,
                                cls::rbd::DIRECTORY_STATE_READY);
  // 初始化可能已经创建目录，需连同回收站一起清理。
  if (r < 0) {
    lderr(cct) << "failed to initialize image directory: " << cpp_strerror(r)
               << dendl;
    goto remove_dir_and_trash;
  }

  // 名称和两个管理对象都已就绪。
  return 0;

remove_dir_and_trash:
  // dir_state_set method may fail before or after implicitly creating
  // rbd_directory object
  // 优先清理可能已经产生的镜像目录。
  ret_val = ns_ctx.remove(RBD_DIRECTORY);
  // 目录尚未创建也满足清理目标，其他错误仅记录。
  if (ret_val < 0 && ret_val != -ENOENT) {
    lderr(cct) << "failed to remove image directory: " << cpp_strerror(ret_val)
               << dendl;
  }

  // 清理已经创建的回收站后继续撤销登记。
  ret_val = ns_ctx.remove(RBD_TRASH);
  // 回收站清理错误不阻断后续回滚。
  if (ret_val < 0) {
    lderr(cct) << "failed to remove trash: " << cpp_strerror(ret_val)
               << dendl;
  }

remove_namespace:
  // 在默认空间移除先前占用的名称。
  ret_val = cls_client::namespace_remove(&default_ns_ctx, name);
  // 注销失败可能留下登记项，只记录清理错误。
  if (ret_val < 0) {
    lderr(cct) << "failed to remove namespace: " << cpp_strerror(ret_val)
               << dendl;
  }

  // 返回原始创建失败原因。
  return r;
}

// 检查目录与回收站为空后关闭复制并清理目标空间。
template <typename I>
int Namespace<I>::remove(librados::IoCtx& io_ctx, const std::string& name)
{
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 5) << "name=" << name << dendl;

  // 禁止删除默认命名空间。
  if (name.empty()) {
    return -EINVAL;
  }

  librados::IoCtx default_ns_ctx;
  // 保留默认空间句柄，最后用它注销名称。
  default_ns_ctx.dup(io_ctx);
  default_ns_ctx.set_namespace("");

  librados::IoCtx ns_ctx;
  // 另建目标空间句柄，避免误删默认空间对象。
  ns_ctx.dup(io_ctx);
  ns_ctx.set_namespace(name);

  std::map<std::string, cls::rbd::TrashImageSpec> trash_entries;

  // 将空目录检查与目录删除组合到同一对象写操作。
  librados::ObjectWriteOperation dir_op;
  // 对象类在禁止新增前检查目录是否仍有镜像。
  librbd::cls_client::dir_state_set(
    &dir_op, cls::rbd::DIRECTORY_STATE_ADD_DISABLED);
  // 只有前一步通过才删除目录，避免两次操作间插入新镜像。
  dir_op.remove();

  // 在目标空间的镜像目录上原子执行这组操作。
  int r = ns_ctx.operate(RBD_DIRECTORY, &dir_op);
  // 目录非空进入恢复路径，最终报告忙。
  if (r == -EBUSY) {
    ldout(cct, 5) << "image directory not empty" << dendl;
    goto rollback;
  // 目录已缺失仍可继续清理，其他错误直接返回。
  } else if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to disable the namespace: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 只需一条回收站记录即可阻止删除。
  r = cls_client::trash_list(&ns_ctx, "", 1, &trash_entries);
  // 回收站缺失视为空，其他查询错误直接返回且不恢复目录。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to list trash directory: " << cpp_strerror(r)
               << dendl;
    return r;
  // 存在待回收镜像时尝试恢复目录可用性。
  } else if (!trash_entries.empty()) {
    ldout(cct, 5) << "image trash not empty" << dendl;
    goto rollback;
  }

  // 先关闭目标命名空间的复制，再移除复制元数据。
  r = Mirror<I>::mode_set(ns_ctx, RBD_MIRROR_MODE_DISABLED);
  // 关闭失败时保留名称登记，不进入忙状态回滚。
  if (r < 0) {
    lderr(cct) << "failed to disable mirroring: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 逐个清理已知管理对象，之前删除的目录也在清单中。
  for (auto& oid : POOL_OBJECTS) {
    // 删除仅针对当前目标空间中的对象名。
    r = ns_ctx.remove(oid);
    // 对象已不存在可继续，其余错误可能留下部分清理状态。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "failed to remove object '" << oid << "': "
                 << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 管理对象清理结束后才从默认空间注销名称。
  r = cls_client::namespace_remove(&default_ns_ctx, name);
  // 注销失败不会重新创建已删对象。
  if (r < 0) {
    lderr(cct) << "failed to remove namespace: " << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;

rollback:

  // 目录或回收站非空时尝试重建或恢复就绪目录。
  r = librbd::cls_client::dir_state_set(
    &ns_ctx, RBD_DIRECTORY, cls::rbd::DIRECTORY_STATE_READY);
  // 恢复失败只记录，调用方仍会收到忙错误。
  if (r < 0) {
    lderr(cct) << "failed to restore directory state: " << cpp_strerror(r)
               << dendl;
  }

  // 保留无法删除非空空间的语义。
  return -EBUSY;
}

// 按名称分页枚举默认空间登记表。
template <typename I>
int Namespace<I>::list(IoCtx& io_ctx, std::vector<std::string> *names)
{
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 5) << dendl;

  librados::IoCtx default_ns_ctx;
  // 复制后转到默认空间，以便从任意命名空间查询全池登记表。
  default_ns_ctx.dup(io_ctx);
  default_ns_ctx.set_namespace("");

  int r;
  // 每页最多一千零二十四个名称，初始游标为空。
  int max_read = 1024;
  std::string last_read = "";
  // 逐页追加，只有满页才需要继续获取。
  do {
    std::list<std::string> name_list;
    // 从上页最后一个名称之后开始读取。
    r = cls_client::namespace_list(&default_ns_ctx, last_read, max_read,
                                   &name_list);
    // 登记表不存在按枚举结束处理。
    if (r == -ENOENT) {
      return 0;
    // 其他错误直接返回，此前追加的页仍在输出中。
    } else if (r < 0) {
      lderr(cct) << "error listing namespaces: " << cpp_strerror(r) << dendl;
      return r;
    }

    // 将当前页按返回顺序追加给调用者。
    names->insert(names->end(), name_list.begin(), name_list.end());
    // 非空页才有可供下轮使用的末项。
    if (!name_list.empty()) {
      last_read = name_list.back();
    }
    // 以本页条数判断是否还有下一页。
    r = name_list.size();
  } while (r == max_read);

  return 0;
}

// 通过目标空间镜像目录的就绪状态判断是否可用。
template <typename I>
int Namespace<I>::exists(librados::IoCtx& io_ctx, const std::string& name, bool *exists)
{
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 5) << "name=" << name << dendl;

  // 先清除旧结果，仅断言成功才改为存在。
  *exists = false;
  // 空名不属于可查询的具名空间。
  if (name.empty()) {
    return -EINVAL;
  }

  librados::IoCtx ns_ctx;
  // 复制后定位目标空间，避免依赖默认空间登记表的中间状态。
  ns_ctx.dup(io_ctx);
  ns_ctx.set_namespace(name);

  // 直接在对象端核对目录是否就绪。
  int r = librbd::cls_client::dir_state_assert(&ns_ctx, RBD_DIRECTORY,
                                               cls::rbd::DIRECTORY_STATE_READY);
  // 只有目录存在且状态匹配才报告真。
  if (r == 0) {
    *exists = true;
  // 目录缺失或状态不符均可返回假，其他错误不能解释为不存在。
  } else if (r != -ENOENT) {
    lderr(cct) << "error asserting namespace: " << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

} // namespace api
} // namespace librbd

// 实例化具名空间管理入口。
template class librbd::api::Namespace<librbd::ImageCtx>;
