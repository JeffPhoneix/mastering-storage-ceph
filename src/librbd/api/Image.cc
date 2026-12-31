// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Image.h"
#include "include/rados/librados.hpp"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/AsioEngine.h"
#include "librbd/DeepCopyRequest.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/api/Trash.h"
#include "librbd/api/Utils.h"
#include "librbd/crypto/FormatRequest.h"
#include "librbd/crypto/LoadRequest.h"
#include "librbd/deep_copy/Handler.h"
#include "librbd/image/CloneRequest.h"
#include "librbd/image/RemoveRequest.h"
#include "librbd/image/PreRemoveRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include <boost/scope_exit.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Image: " << __func__ << ": "

using std::map;
using std::string;
using librados::snap_t;

namespace librbd {
namespace api {

namespace {

// 先把可共用同一个池上下文的后代排到一起，减少目录查询。
bool compare_by_pool(const librbd::linked_image_spec_t& lhs,
                     const librbd::linked_image_spec_t& rhs)
{
  // 池编号不同则优先按编号分组。
  if (lhs.pool_id != rhs.pool_id) {
    return lhs.pool_id < rhs.pool_id;
  // 同池内还要区分命名空间，各空间有独立目录。
  } else if (lhs.pool_namespace != rhs.pool_namespace) {
    return lhs.pool_namespace < rhs.pool_namespace;
  }
  // 同组内暂不区分镜像，名称补齐后再排序。
  return false;
}

// 用补齐后的名称整理后代结果，相同名称以编号区分。
bool compare(const librbd::linked_image_spec_t& lhs,
             const librbd::linked_image_spec_t& rhs)
{
  // 先按池名排序，便于按可读名称查找。
  if (lhs.pool_name != rhs.pool_name) {
    return lhs.pool_name < rhs.pool_name;
  // 同名池仍以池编号区分。
  } else if (lhs.pool_id != rhs.pool_id) {
    return lhs.pool_id < rhs.pool_id;
  // 同池按命名空间分开排列。
  } else if (lhs.pool_namespace != rhs.pool_namespace) {
    return lhs.pool_namespace < rhs.pool_namespace;
  // 同一目录内优先比较镜像名。
  } else if (lhs.image_name != rhs.image_name) {
    return lhs.image_name < rhs.image_name;
  // 同名记录再用稳定编号确定顺序。
  } else if (lhs.image_id != rhs.image_id) {
    return lhs.image_id < rhs.image_id;
  }
  // 所有排序字段相同时两项等价。
  return false;
}

// 在把镜像移入回收站前按编号检查能否执行普通删除。
template <typename I>
int pre_remove_image(librados::IoCtx& io_ctx, const std::string& image_id) {
  // 创建可写上下文，按编号定位避免依赖名称解析。
  I *image_ctx = I::create("", image_id, nullptr, io_ctx, false);
  // 预检跳过打开父镜像，只检查待删除镜像本身。
  int r = image_ctx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT);
  // 打开失败由状态机收尾，不能继续使用该上下文。
  if (r < 0) {
    return r;
  }

  // 等待预检回调后才能关闭临时镜像。
  C_SaferCond ctx;
  // 关闭强制删除标志，保留普通删除的限制。
  // 预检可能主动清理快照，遇到仍有子镜像依赖的快照会向上层报告。
  auto req = image::PreRemoveRequest<I>::create(image_ctx, false, &ctx);
  // 请求异步检查删除条件。
  req->send();

  // 保存预检结果供上层区分子镜像依赖等情况。
  r = ctx.wait();
  // 无论预检结果如何都关闭已打开的镜像，保留原结果。
  image_ctx->state->close();
  return r;
}

} // anonymous namespace

// 查询数据池编号，允许数据池本身已不可访问。
template <typename I>
int64_t Image<I>::get_data_pool_id(I *ictx) {
  // 有效数据上下文直接给出实际连接的池编号。
  if (ictx->data_ctx.is_valid()) {
    return ictx->data_ctx.get_id();
  }

  int64_t pool_id;
  // 没有可用上下文时改从元数据池的镜像头读取记录。
  int r = cls_client::get_data_pool(&ictx->md_ctx, ictx->header_oid, &pool_id);
  // 查询失败返回错误，不能使用未填充的编号。
  if (r < 0) {
    CephContext *cct = ictx->cct;
    lderr(cct) << "error getting data pool ID: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 头中记录的编号不保证该池仍存在。
  return pool_id;
}

// 读取镜像记录的操作特性位。
template <typename I>
int Image<I>::get_op_features(I *ictx, uint64_t *op_features) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "image_ctx=" << ictx << dendl;

  // 先处理可能待刷新的元数据，避免读取陈旧特性。
  int r = ictx->state->refresh_if_required();
  // 刷新失败时不修改输出。
  if (r < 0) {
    return r;
  }

  // 共享锁防止复制位集时与镜像状态更新交错。
  std::shared_lock image_locker{ictx->image_lock};
  // 输出操作特性，区别于镜像创建时的功能位。
  *op_features = ictx->op_features;
  return 0;
}

// 汇总旧版目录、第二版目录以及删除中断后仍可见的镜像。
template <typename I>
int Image<I>::list_images(librados::IoCtx& io_ctx,
                          std::vector<image_spec_t> *images) {
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 20) << "list " << &io_ctx << dendl;

  int r;
  // 本接口替换已有结果，后续各来源依次追加。
  images->clear();

  // 旧版镜像只在默认命名空间中查找。
  if (io_ctx.get_namespace().empty()) {
    bufferlist bl;
    // 读取目录对象的数据部分以解析旧版映射。
    r = io_ctx.read(RBD_DIRECTORY, bl, 0, 0);
    // 默认空间连目录对象都不存在时直接返回空列表。
    if (r == -ENOENT) {
      return 0;
    // 其他读取错误不能当作旧版目录为空。
    } else if (r < 0) {
      lderr(cct) << "error listing v1 images: " << cpp_strerror(r) << dendl;
      return r;
    }

    // V1 format images are in a tmap
    // 数据部分为空时跳过旧格式解码，仍需查询第二版目录。
    if (bl.length()) {
      auto p = bl.cbegin();
      bufferlist header;
      std::map<std::string, bufferlist> m;
      // 按旧格式先消费表头再解码名称映射。
      decode(header, p);
      decode(m, p);
      // 旧版记录只有名称，结果中的镜像编号留空。
      for (auto& it : m) {
        images->push_back({.id ="", .name = it.first});
      }
    }
  }

  // V2 format images
  std::map<std::string, std::string> image_names_to_ids;
  // 通过对象类分页获取第二版名称和编号。
  r = list_images_v2(io_ctx, &image_names_to_ids);
  // 查询失败时此前追加的旧版记录仍留在输出中。
  if (r < 0) {
    lderr(cct) << "error listing v2 images: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 按名称映射的顺序把第二版记录转为接口结构。
  for (const auto& img_pair : image_names_to_ids) {
    images->push_back({.id = img_pair.second,
                       .name = img_pair.first});
  }

  // include V2 images in a partially removed state
  std::vector<librbd::trash_image_info_t> trash_images;
  // 要求返回所有来源，才能找回已离开目录的删除中记录。
  r = Trash<I>::list(io_ctx, trash_images, false);
  // 不支持回收站时保留目录结果，其他错误上报。
  if (r < 0 && r != -EOPNOTSUPP) {
    lderr(cct) << "error listing trash images: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 逐项区分普通回收站镜像和未完成的删除。
  for (const auto& trash_image : trash_images) {
    // 仅把移除中来源的镜像补回普通列表。
    if (trash_image.source == RBD_TRASH_IMAGE_SOURCE_REMOVING) {
      images->push_back({.id = trash_image.id,
                         .name = trash_image.name});

    }
  }

  return 0;
}

// 分页读取第二版目录，向调用者的名称映射中插入结果。
template <typename I>
int Image<I>::list_images_v2(librados::IoCtx& io_ctx, ImageNameToIds *images) {
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 20) << "io_ctx=" << &io_ctx << dendl;

  // new format images are accessed by class methods
  int r;
  // 每次最多取一千零二十四项，以空名称作为初始游标。
  int max_read = 1024;
  string last_read = "";
  // 满页时继续，末尾可能还需读取一个空页。
  do {
    map<string, string> images_page;
    // 在当前命名空间从上一页末名之后开始查询。
    r = cls_client::dir_list(&io_ctx, RBD_DIRECTORY, last_read, max_read,
                             &images_page);
    // 除目录缺失外的错误中止枚举，已插入的记录仍保留。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "error listing image in directory: "
                 << cpp_strerror(r) << dendl;
      return r;
    // 目录不存在视为没有更多镜像。
    } else if (r == -ENOENT) {
      break;
    }
    // 逐项插入当前页，已有同名键不会被覆盖。
    for (map<string, string>::const_iterator it = images_page.begin();
         it != images_page.end(); ++it) {
      images->insert(*it);
    }
    // 有记录才可取最后一个名称作为新游标。
    if (!images_page.empty()) {
      last_read = images_page.rbegin()->first;
    }
    // 用实际条数决定是否继续读取。
    r = images_page.size();
  } while (r == max_read);

  return 0;
}

// 沿已打开的父链解析父镜像、快照身份及回收站状态。
template <typename I>
int Image<I>::get_parent(I *ictx,
                         librbd::linked_image_spec_t *parent_image,
                         librbd::snap_spec_t *parent_snap) {
  auto cct = ictx->cct;
  ldout(cct, 20) << "image_ctx=" << ictx << dendl;

  // 先刷新可能已变化的父子关系。
  int r = ictx->state->refresh_if_required();
  // 刷新失败时无法可靠确定当前父指针。
  if (r < 0) {
    return r;
  }

  // 共享锁稳定本镜像的迁移状态和父指针，防止并发更换父链。
  std::shared_lock image_locker{ictx->image_lock};

  // 仅绕过迁移源时才额外持有中间镜像的锁。
  bool release_image_lock = false;
  // 用作用域清理覆盖找不到父快照等提前返回路径。
  BOOST_SCOPE_EXIT_ALL(ictx, &release_image_lock) {
    // 只对实际加锁的迁移源执行解锁。
    if (release_image_lock) {
      // 此时外层镜像锁仍在，直接父指针尚可安全访问。
      ictx->parent->image_lock.unlock_shared();
    }
  };

  // if a migration is in-progress, the true parent is the parent
  // of the migration source image
  // 普通克隆直接使用当前父镜像。
  auto parent = ictx->parent;
  // 迁移期间直接父层可能是源镜像，需要再向上查一层。
  if (!ictx->migration_info.empty() && ictx->parent != nullptr) {
    // 记录退出时需要释放中间层的共享锁。
    release_image_lock = true;
    // 先稳定源镜像的父指针，再读取实际父层。
    ictx->parent->image_lock.lock_shared();

    // 对外报告迁移源的父镜像。
    parent = ictx->parent->parent;
  }

  // 普通镜像无父层或迁移源无父层都返回未找到。
  if (parent == nullptr) {
    return -ENOENT;
  }

  // 父镜像身份使用元数据池及其命名空间。
  parent_image->pool_id = parent->md_ctx.get_id();
  parent_image->pool_name = parent->md_ctx.get_pool_name();
  parent_image->pool_namespace = parent->md_ctx.get_namespace();

  // 共享锁保护实际父镜像的选定版本、快照表和名称。
  std::shared_lock parent_image_locker{parent->image_lock};
  // 先保存父版本编号，头版本没有快照表项。
  parent_snap->id = parent->snap_id;
  // 默认按用户命名空间填写，实际快照可覆盖此值。
  parent_snap->namespace_type = RBD_SNAP_NAMESPACE_TYPE_USER;
  // 只对具体快照解析名称及命名空间类型。
  if (parent->snap_id != CEPH_NOSNAP) {
    // 从被锁定的父快照表中查找选定编号。
    auto snap_info = parent->get_snap_info(parent->snap_id);
    // 引用的快照已不存在时不能返回完整父信息。
    if (snap_info == nullptr) {
      lderr(cct) << "error finding parent snap name: " << cpp_strerror(r)
                 << dendl;
      return -ENOENT;
    }

    // 将内部快照命名空间转换成对外枚举。
    parent_snap->namespace_type = static_cast<snap_namespace_type_t>(
      cls::rbd::get_snap_namespace_type(snap_info->snap_namespace));
    parent_snap->name = snap_info->name;
  }

  // 填入父镜像稳定编号及当前名称。
  parent_image->image_id = parent->id;
  parent_image->image_name = parent->name;
  // 先假定回收站查询能命中，缺失时再清除此标志。
  parent_image->trash = true;

  librbd::trash_image_info_t trash_info;
  // 在父镜像所在空间按编号查询，避免与同名新镜像混淆。
  r = Trash<I>::get(parent->md_ctx, parent->id, &trash_info);
  // 查无记录或集群不支持回收站时均按非回收站镜像返回。
  if (r == -ENOENT || r == -EOPNOTSUPP) {
    parent_image->trash = false;
  // 其他错误无法确定状态，保留错误返回。
  } else if (r < 0) {
    lderr(cct) << "error looking up trash status: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  return 0;
}

// 复用后代遍历，只列出第一层子镜像。
template <typename I>
int Image<I>::list_children(I *ictx,
                            std::vector<librbd::linked_image_spec_t> *images) {
  // 清除调用者旧结果，递归遍历本身采用追加方式。
  images->clear();
  // 深度一只收集直接依赖当前查询范围的子镜像。
  return list_descendants(ictx, 1, images);
}

// 将直接子镜像查询限制在指定父快照。
template <typename I>
int Image<I>::list_children(I *ictx,
                            const cls::rbd::ParentImageSpec &parent_spec,
                            std::vector<librbd::linked_image_spec_t> *images) {
  // 开始新查询前丢弃旧列表。
  images->clear();
  // 显式父规格跳过当前版本的快照枚举。
  return list_descendants(ictx, parent_spec, 1, images);
}

// 为递归枚举临时打开一个子镜像，完成后关闭。
template <typename I>
int Image<I>::list_descendants(
    librados::IoCtx& io_ctx, const std::string &image_id,
    const std::optional<size_t> &max_level,
    std::vector<librbd::linked_image_spec_t> *images) {
  // 按稳定编号只读打开，避免名称变化影响遍历。
  ImageCtx *ictx = new librbd::ImageCtx("", image_id, nullptr,
                                        io_ctx, true);
  CephContext *cct = ictx->cct;
  // 只需向下查依赖，跳过反向打开父链。
  int r = ictx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT);
  // 打开失败时区分并发删除和其他错误。
  if (r < 0) {
    // 镜像已经消失则终止这一分支，允许其他分支继续。
    if (r == -ENOENT) {
      return 0;
    }
    lderr(cct) << "failed to open descendant " << image_id
               << " from pool " << io_ctx.get_pool_name() << ":"
               << cpp_strerror(r) << dendl;
    // 其余错误向上层返回，不把不可读视为没有后代。
    return r;
  }

  // 以剩余深度继续向同一个结果向量追加。
  r = list_descendants(ictx, max_level, images);

  // 即使递归失败也要关闭已打开的子镜像。
  int r1 = ictx->state->close();
  // 关闭错误仅记录，避免覆盖遍历结果。
  if (r1 < 0) {
    lderr(cct) << "error when closing descendant " << image_id
               << " from pool " << io_ctx.get_pool_name() << ":"
               << cpp_strerror(r1) << dendl;
  }

  // 返回递归结果，可能已有部分后代写入向量。
  return r;
}

// 选择作为遍历起点的快照集合。
template <typename I>
int Image<I>::list_descendants(
    I *ictx, const std::optional<size_t> &max_level,
    std::vector<librbd::linked_image_spec_t> *images) {
  // 共享锁覆盖快照选择和后续遍历，稳定快照列表与分层特性。
  std::shared_lock l{ictx->image_lock};
  std::vector<librados::snap_t> snap_ids;
  // 已选定快照时只沿该快照的依赖关系向下查。
  if (ictx->snap_id != CEPH_NOSNAP) {
    snap_ids.push_back(ictx->snap_id);
  } else {
    // 头版本下需要遍历镜像的全部快照。
    snap_ids = ictx->snaps;
  }
  // 每个快照独立作为父节点，共用同一输出向量。
  for (auto snap_id : snap_ids) {
    // 以池、命名空间、镜像编号和快照编号完整标识父节点。
    cls::rbd::ParentImageSpec parent_spec{ictx->md_ctx.get_id(),
                                          ictx->md_ctx.get_namespace(),
                                          ictx->id, snap_id};
    // 每个起点都使用相同的初始深度限制。
    int r = list_descendants(ictx, parent_spec, max_level, images);
    // 任一快照枚举失败即返回，已追加的分支不撤销。
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

// 合并两种克隆格式的依赖记录，再按池批量解析名称。
template <typename I>
int Image<I>::list_descendants(
    I *ictx, const cls::rbd::ParentImageSpec &parent_spec,
    const std::optional<size_t> &max_level,
    std::vector<librbd::linked_image_spec_t> *images) {
  // 复制剩余层数，避免一个分支消耗同层其他分支的预算。
  auto child_max_level = max_level;
  // 未提供层数时保持无限递归。
  if (child_max_level) {
    // 显式零层表示不再查找子节点。
    if (child_max_level == 0) {
      return 0;
    }
    // 本轮消费一层，所有子节点共用递减后的值。
    (*child_max_level)--;
  }
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  // no children for non-layered or old format image
  // 使用调用者保护的特性位，未启用分层时无需跨池查找。
  if (!ictx->test_features(RBD_FEATURE_LAYERING, ictx->image_lock)) {
    return 0;
  }

  // 从父镜像元数据上下文取得集群连接。
  librados::Rados rados(ictx->md_ctx);

  // search all pools for clone v1 children dependent on this snapshot
  std::list<std::pair<int64_t, std::string> > pools;
  // 第一版克隆关系记录在子池中，需要枚举候选池。
  int r = rados.pool_list2(pools);
  // 无法取得池清单时不能保证结果完整。
  if (r < 0) {
    lderr(cct) << "error listing pools: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 逐池跳过已消失的池和缓存层。
  for (auto& it : pools) {
    int64_t base_tier;
    // 查出当前池对应的基础层编号。
    r = rados.pool_get_base_tier(it.first, &base_tier);
    // 枚举与查询间池可能被删除，此时跳过。
    if (r == -ENOENT) {
      ldout(cct, 1) << "pool " << it.second << " no longer exists" << dendl;
      continue;
    // 其他错误无法判断池的层级，直接上报。
    } else if (r < 0) {
      lderr(cct) << "error retrieving base tier for pool " << it.second
                 << dendl;
      return r;
    }
    // 当前编号不是基础层时不重复查询缓存池。
    if (it.first != base_tier) {
      // pool is a cache; skip it
      continue;
    }

    IoCtx ioctx;
    // 未显式指定命名空间时沿用源上下文的命名空间。
    r = librbd::util::create_ioctx(
            ictx->md_ctx, "child image", it.first, {}, &ioctx);
    // 创建上下文时池也可能消失，继续下一池。
    if (r == -ENOENT) {
      continue;
    // 其他访问错误直接中止遍历。
    } else if (r < 0) {
      return r;
    }

    std::set<std::string> image_ids;
    // 用父快照规格查询该池中第一版克隆的编号集合。
    r = cls_client::get_children(&ioctx, RBD_CHILDREN, parent_spec,
                                 image_ids);
    // 缺少关系记录视为没有匹配项，其他错误上报。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "error reading list of children from pool " << it.second
                 << dendl;
      return r;
    }

    // 每个命中编号先加入结果，再向下递归。
    for (auto& image_id : image_ids) {
      // 先保存位置和编号，名称留给批量查询补齐。
      images->push_back({
        it.first, "", ictx->md_ctx.get_namespace(), image_id, "", false});
      // 第一版分支即使剩余深度为零也会先进入按编号打开的重载。
      r = list_descendants(ioctx, image_id, child_max_level, images);
      // 递归失败时保留已经加入的子节点并返回错误。
      if (r < 0) {
        return r;
      }
    }
  }

  // retrieve clone v2 children attached to this snapshot
  IoCtx parent_io_ctx;
  // 第二版关系存放在父镜像头中，按规格指定的池和空间访问。
  r = librbd::util::create_ioctx(
          ictx->md_ctx, "parent image",parent_spec.pool_id,
          parent_spec.pool_namespace, &parent_io_ctx);
  // 父池访问失败时不能完成第二版查询。
  if (r < 0) {
    return r;
  }

  cls::rbd::ChildImageSpecs child_images;
  // 读取父头中挂在指定快照下的子镜像规格。
  r = cls_client::children_list(
          &parent_io_ctx, librbd::util::header_name(parent_spec.image_id),
          parent_spec.snap_id, &child_images);
  // 缺少记录或不支持第二版接口时仍保留第一版结果。
  if (r < 0 && r != -ENOENT && r != -EOPNOTSUPP) {
    lderr(cct) << "error retrieving children: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 第二版记录自带子池和命名空间，可跨空间定位。
  for (auto& child_image : child_images) {
    // 先登记直接子节点，递归时不依赖尚未解析的名称。
    images->push_back({
      child_image.pool_id, "", child_image.pool_namespace,
      child_image.image_id, "", false});
    // 仅在不限深度或仍有剩余层数时打开子镜像。
    if (!child_max_level || *child_max_level > 0) {
      IoCtx ioctx;
      // 使用子规格自己的命名空间创建访问上下文。
      r = librbd::util::create_ioctx(
              ictx->md_ctx, "child image", child_image.pool_id,
              child_image.pool_namespace, &ioctx);
      // 子池已消失则跳过下探，已追加的编号仍保留。
      if (r == -ENOENT) {
        continue;
      // 其他错误不能当成分支结束。
      } else if (r < 0) {
        return r;
      }
      // 按该子镜像的编号递归查找下一层。
      r = list_descendants(ioctx, child_image.image_id, child_max_level,
                           images);
      // 下层错误沿递归链返回。
      if (r < 0) {
        return r;
      }
    }
  }

  // batch lookups by pool + namespace
  // 先按池编号和命名空间分组，让相邻记录共用名称索引。
  std::sort(images->begin(), images->end(), compare_by_pool);

  // 负值表示尚未装入任何子池目录。
  int64_t child_pool_id = -1;
  librados::IoCtx child_io_ctx;
  // 反向索引由镜像编号映射到名称和回收站标志。
  std::map<std::string, std::pair<std::string, bool>> child_image_id_to_info;
  // 遍历累计结果，为每个编号补全池名和镜像信息。
  for (auto& image : *images) {
    // 首项、换池或切换命名空间时必须重建索引。
    if (child_pool_id == -1 || child_pool_id != image.pool_id ||
        child_io_ctx.get_namespace() != image.pool_namespace) {
      // 在新组所在的池和空间打开目录上下文。
      r = librbd::util::create_ioctx(
              ictx->md_ctx, "child image", image.pool_id, image.pool_namespace,
              &child_io_ctx);
      // 找不到池时保留编号并将两个名称置空，继续下一项。
      if (r == -ENOENT) {
        image.pool_name = "";
        image.image_name = "";
        continue;
      // 其他访问失败中止名称解析。
      } else if (r < 0) {
        return r;
      }
      // 成功取得上下文后才记录当前池编号。
      child_pool_id = image.pool_id;

      // 清除上一组映射，避免跨命名空间误用名称。
      child_image_id_to_info.clear();

      std::map<std::string, std::string> image_names_to_ids;
      // 获取本组第二版目录的名称到编号映射。
      r = list_images_v2(child_io_ctx, &image_names_to_ids);
      // 目录读取失败无法建立可靠的反向索引。
      if (r < 0) {
        lderr(cct) << "error listing v2 images: " << cpp_strerror(r) << dendl;
        return r;
      }

      // 将普通目录反转为按编号查询，初始标记为不在回收站。
      for (auto& [name, id] : image_names_to_ids) {
        child_image_id_to_info.insert({id, {name, false}});
      }

      std::vector<librbd::trash_image_info_t> trash_images;
      // 同时列出回收站全部来源，补足不再位于普通目录的编号。
      r = Trash<I>::list(child_io_ctx, trash_images, false);
      // 无回收站支持时仅依赖普通目录，其他错误不能忽略。
      if (r < 0 && r != -EOPNOTSUPP) {
        lderr(cct) << "error listing trash images: " << cpp_strerror(r)
                   << dendl;
        return r;
      }

      // 将回收站记录并入索引，插入不会替换已有普通目录记录。
      for (auto& it : trash_images) {
        // 移除中的镜像仍按普通镜像标记，其余来源标记为回收站。
        child_image_id_to_info.insert({
          it.id,
          {it.name,
           it.source == RBD_TRASH_IMAGE_SOURCE_REMOVING ? false : true}});
      }
    }

    // 在当前池和命名空间的索引中按编号反查。
    auto it = child_image_id_to_info.find(image.image_id);
    // 池可访问但两处都找不到编号时返回缺失错误。
    if (it == child_image_id_to_info.end()) {
          lderr(cct) << "error looking up name for image id "
                     << image.image_id << " in pool "
                     << child_io_ctx.get_pool_name()
                     << (image.pool_namespace.empty() ?
                          "" : "/" + image.pool_namespace) << dendl;
      return -ENOENT;
    }

    // 从同组上下文和反向索引填回对外名称及状态。
    image.pool_name = child_io_ctx.get_pool_name();
    image.image_name = it->second.first;
    image.trash = it->second.second;
  }

  // final sort by pool + image names
  // 最终按可读名称及编号排序，覆盖前面的批量查找顺序。
  std::sort(images->begin(), images->end(), compare);
  return 0;
}

// 根据源布局和父依赖创建目标，取得写入条件后开始深复制。
template <typename I>
int Image<I>::deep_copy(I *src, librados::IoCtx& dest_md_ctx,
                        const char *destname, ImageOptions& opts,
                        ProgressContext &prog_ctx) {
  CephContext *cct = (CephContext *)dest_md_ctx.cct();
  ldout(cct, 20) << src->name
                 << (src->snap_name.length() ? "@" + src->snap_name : "")
                 << " -> " << destname << " opts = " << opts << dendl;

  uint64_t features;
  uint64_t src_size;
  {
    // 共享锁让迁移判断、功能位和选定版本大小来自同一镜像状态。
    std::shared_lock image_locker{src->image_lock};

    // 迁移中的源镜像不允许深复制，创建目标前返回忙。
    if (!src->migration_info.empty()) {
      lderr(cct) << "cannot deep copy migrating image" << dendl;
      return -EBUSY;
    }

    // 保留源功能位作为缺省值，并按当前选定版本取得逻辑字节数。
    features = src->features;
    src_size = src->get_image_size(src->snap_id);
  }
  // 目标格式默认使用第二版。
  uint64_t format = 2;
  // 调用方未给出格式时将默认值补入可变选项。
  if (opts.get(RBD_IMAGE_OPTION_FORMAT, &format) != 0) {
    opts.set(RBD_IMAGE_OPTION_FORMAT, format);
  }
  // 其他目标格式在创建前返回参数错误。
  if (format != 2) {
    lderr(cct) << "unsupported destination image format: " << format << dendl;
    return -EINVAL;
  }
  // 缺省条带单元按源镜像的字节数设置。
  uint64_t stripe_unit = src->stripe_unit;
  // 只有未提供该选项才继承源条带单元。
  if (opts.get(RBD_IMAGE_OPTION_STRIPE_UNIT, &stripe_unit) != 0) {
    opts.set(RBD_IMAGE_OPTION_STRIPE_UNIT, stripe_unit);
  }
  // 条带数量独立于条带单元大小。
  uint64_t stripe_count = src->stripe_count;
  // 允许显式指定不同的目标条带数量。
  if (opts.get(RBD_IMAGE_OPTION_STRIPE_COUNT, &stripe_count) != 0) {
    opts.set(RBD_IMAGE_OPTION_STRIPE_COUNT, stripe_count);
  }
  // 对象大小以二为底的阶数表示。
  uint64_t order = src->order;
  // 未指定目标对象阶数时沿用源布局。
  if (opts.get(RBD_IMAGE_OPTION_ORDER, &order) != 0) {
    opts.set(RBD_IMAGE_OPTION_ORDER, order);
  }
  // 显式功能集优先，否则将源功能集写入创建选项。
  if (opts.get(RBD_IMAGE_OPTION_FEATURES, &features) != 0) {
    opts.set(RBD_IMAGE_OPTION_FEATURES, features);
  }
  // 请求包含库不识别的功能位时停止创建。
  if (features & ~RBD_FEATURES_ALL) {
    lderr(cct) << "librbd does not support requested features" << dendl;
    return -ENOSYS;
  }

  // 默认保留父关系，非零值要求展平。
  uint64_t flatten = 0;
  // 展平是复制策略，取出后从底层创建选项中移除。
  if (opts.get(RBD_IMAGE_OPTION_FLATTEN, &flatten) == 0) {
    opts.unset(RBD_IMAGE_OPTION_FLATTEN);
  }

  cls::rbd::ParentImageSpec parent_spec;
  // 要求展平时用无父池标记强制走独立创建路径。
  if (flatten > 0) {
    parent_spec.pool_id = -1;
  } else {
    // 重新持有源镜像共享锁，保护快照表和头版本父信息。
    std::shared_lock image_locker{src->image_lock};

    // use oldest snapshot or HEAD for parent spec
    // 有历史快照时从最早快照的父关系开始复制。
    if (!src->snap_info.empty()) {
      parent_spec = src->snap_info.begin()->second.parent.spec;
    } else {
      // 没有快照则沿用头版本父关系。
      parent_spec = src->parent_md.spec;
    }
  }

  int r;
  // 无父依赖时按源选定版本大小创建空目标。
  if (parent_spec.pool_id == -1) {
    // 普通创建使用目标池上下文和已补齐的选项。
    r = create(dest_md_ctx, destname, "", src_size, opts, "", "", false);
  } else {
    librados::IoCtx parent_io_ctx;
    // 保留依赖时先定位源镜像所依赖的父池和命名空间。
    r = librbd::util::create_ioctx(
            src->md_ctx, "parent image", parent_spec.pool_id,
            parent_spec.pool_namespace, &parent_io_ctx);
    // 无法访问父池时不尝试创建独立副本。
    if (r < 0) {
      return r;
    }

    // 克隆参数以目标集群配置副本为基础。
    ConfigProxy config{cct->_conf};
    // 应用目标池覆盖，避免把源池策略带到目标。
    api::Config<I>::apply_pool_overrides(dest_md_ctx, &config);

    C_SaferCond ctx;
    // 为新克隆生成独立镜像编号。
    std::string dest_id = librbd::util::generate_image_id(dest_md_ctx);
    // 从父镜像的指定快照建立目标克隆，后续再复制源变化。
    auto *req = image::CloneRequest<I>::create(
      config, parent_io_ctx, parent_spec.image_id, "", {}, parent_spec.snap_id,
      dest_md_ctx, destname, dest_id, opts, cls::rbd::MIRROR_IMAGE_MODE_JOURNAL,
      "", "", src->op_work_queue, &ctx);
    // 通过源工作队列推进异步克隆。
    req->send();
    // 等到克隆结束后才能打开目标头。
    r = ctx.wait();
  }
  // 普通创建和克隆共用失败出口。
  if (r < 0) {
    lderr(cct) << "header creation failed" << dendl;
    return r;
  }
  // 将此前选定的对象阶数写回调用者选项。
  opts.set(RBD_IMAGE_OPTION_ORDER, static_cast<uint64_t>(order));

  // 按名称以可写方式打开新目标。
  auto dest = new I(destname, "", nullptr, dest_md_ctx, false);
  // 完成打开后才能检查目标独占锁组件。
  r = dest->state->open(0);
  // 打开失败直接返回，此处没有删除已创建目标。
  if (r < 0) {
    lderr(cct) << "failed to read newly created header" << dendl;
    return r;
  }

  // 统一接收无需申请和异步申请两种结果。
  C_SaferCond lock_ctx;
  {
    // 独占保护目标所有权状态，防止检查与发起申请之间切换锁组件。
    std::unique_lock locker{dest->owner_lock};

    // 未使用独占锁或已持锁时无需向其他客户端申请。
    if (dest->exclusive_lock == nullptr ||
        dest->exclusive_lock->is_lock_owner()) {
      // 直接完成等待条件，复用下面的结果处理。
      lock_ctx.complete(0);
    } else {
      // 目标写入需要所有权时发起正式获取请求。
      dest->exclusive_lock->acquire_lock(&lock_ctx);
    }
  }

  // 离开本地所有权锁后等待，允许获取路径推进。
  r = lock_ctx.wait();
  // 申请失败时不启动数据复制。
  if (r < 0) {
    lderr(cct) << "failed to request exclusive lock: " << cpp_strerror(r)
               << dendl;
    // 关闭已打开的目标，优先返回申请错误。
    dest->state->close();
    return r;
  }

  // 将展平选择和进度回调传给已打开镜像间的复制入口。
  r = deep_copy(src, dest, flatten > 0, prog_ctx);

  // 无论复制成功与否都关闭目标。
  int close_r = dest->state->close();
  // 仅复制成功时才用关闭失败替换成功状态。
  if (r == 0 && close_r < 0) {
    r = close_r;
  }
  return r;
}

// 刷新源写入后复制从初始状态到选定版本的历史。
template <typename I>
int Image<I>::deep_copy(I *src, I *dest, bool flatten,
                        ProgressContext &prog_ctx) {
  // ensure previous writes are visible to dest
  // 以条件对象等待源镜像内部刷新。
  C_SaferCond flush_ctx;
  {
    // 共享保护源所有权状态，提交后即释放。
    std::shared_lock owner_locker{src->owner_lock};
    // 将源刷新完成通知接到本地等待条件。
    auto aio_comp = io::AioCompletion::create_and_start(&flush_ctx, src,
                                                        io::AIO_TYPE_FLUSH);
    // 内部刷新使之前的写入对复制路径可见。
    auto req = io::ImageDispatchSpec::create_flush(
      *src, io::IMAGE_DISPATCH_LAYER_INTERNAL_START,
      aio_comp, io::FLUSH_SOURCE_INTERNAL, {});
    // 在锁内提交，避免持锁等待异步完成。
    req->send();
  }
  // 刷新完成前不读取用于复制的版本边界。
  int r = flush_ctx.wait();
  // 刷新失败时不创建深复制请求。
  if (r < 0) {
    return r;
  }

  // 零起点表示从初始状态开始复制。
  librados::snap_t snap_id_start = 0;
  librados::snap_t snap_id_end;
  {
    // 在共享锁保护下固定本次复制的源终点。
    std::shared_lock image_locker{src->image_lock};
    snap_id_end = src->snap_id;
  }

  // 从源元数据上下文建立复制请求使用的工作队列。
  AsioEngine asio_engine(src->md_ctx);

  C_SaferCond cond;
  // 保存复制过程中建立的源与目标快照序列映射。
  SnapSeqs snap_seqs;
  // 将接口进度对象适配为深复制处理器。
  deep_copy::ProgressHandler progress_handler{&prog_ctx};
  // 目标也从零起始，未指定断点对象编号，按调用方要求决定是否展平。
  auto req = DeepCopyRequest<I>::create(
    src, dest, snap_id_start, snap_id_end, 0U, flatten, boost::none,
    asio_engine.get_work_queue(), &snap_seqs, &progress_handler, &cond);
  // 提交后由深复制请求推进快照、数据等阶段。
  req->send();
  // 等待最终通知，保证局部映射、进度处理器和队列仍有效。
  r = cond.wait();
  // 复制失败原样上报，此处不回滚已写入的目标数据。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 将快照命名空间和名称解析为编号后交由状态机切换。
template <typename I>
int Image<I>::snap_set(I *ictx,
                       const cls::rbd::SnapshotNamespace &snap_namespace,
                       const char *snap_name) {
  ldout(ictx->cct, 20) << "snap_set " << ictx << " snap = "
                       << (snap_name ? snap_name : "NULL") << dendl;

  // ignore return value, since we may be set to a non-existent
  // snapshot and the user is trying to fix that
  // 尽力刷新，旧快照消失导致的刷新失败不应阻止切回头版本。
  ictx->state->refresh_if_required();

  // 特殊编号表示头版本，空指针和空字符串均保留该选择。
  uint64_t snap_id = CEPH_NOSNAP;
  std::string name(snap_name == nullptr ? "" : snap_name);
  // 只有非空名称才需要查询快照表。
  if (!name.empty()) {
    // 持共享锁保护名称索引，避免查询时发生重命名或删除。
    std::shared_lock image_locker{ictx->image_lock};
    // 同名快照可能属于不同命名空间，必须联合查找。
    snap_id = ictx->get_snap_id(snap_namespace, snap_name);
    // 给了名称却查不到编号时返回缺失，不能当成切回头版本。
    if (snap_id == CEPH_NOSNAP) {
      return -ENOENT;
    }
  }

  // 释放名称查询锁后复用编号切换入口。
  return snap_set(ictx, snap_id);
}

// 按快照编号同步等待镜像状态机切换视图。
template <typename I>
int Image<I>::snap_set(I *ictx, uint64_t snap_id) {
  ldout(ictx->cct, 20) << "snap_set " << ictx << " "
                       << "snap_id=" << snap_id << dendl;

  // ignore return value, since we may be set to a non-existent
  // snapshot and the user is trying to fix that
  // 即使旧视图刷新失败也尝试切换到请求的版本。
  ictx->state->refresh_if_required();

  // 用条件对象承接状态机的完成结果。
  C_SaferCond ctx;
  // 请求切换到指定编号，特殊编号用于取消快照选择。
  ictx->state->snap_set(snap_id, &ctx);
  // 等状态机完成后再向调用方报告结果。
  int r = ctx.wait();
  // 切换失败以状态机返回值为准。
  if (r < 0) {
    // 目标快照不存在时省略错误日志，仍返回该错误。
    if (r != -ENOENT) {
      lderr(ictx->cct) << "failed to " << (snap_id == CEPH_NOSNAP ? "un" : "")
                       << "set snapshot: " << cpp_strerror(r) << dendl;
    }
    return r;
  }

  return 0;
}

// 按名称删除镜像，支持继续未完成的移除以及按策略保留回收站条目。
template <typename I>
int Image<I>::remove(IoCtx& io_ctx, const std::string &image_name,
                     ProgressContext& prog_ctx)
{
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << "name=" << image_name << dendl;

  // look up the V2 image id based on the image name
  std::string image_id;
  // 先通过第二版目录把名称解析为稳定编号。
  int r = cls_client::dir_get_id(&io_ctx, RBD_DIRECTORY, image_name,
                                 &image_id);
  // 目录中找不到名称可能是上次移除已完成了移入步骤。
  if (r == -ENOENT) {
    // check if it already exists in trash from an aborted trash remove attempt
    std::vector<trash_image_info_t> trash_entries;
    // 保留移除中来源，才能按原名称恢复中断操作。
    r = Trash<I>::list(io_ctx, trash_entries, false);
    // 回收站查询失败直接返回，无法确认是否已有移除记录。
    if (r < 0) {
      return r;
    }
    // 顺序查找第一条可继续的移除记录。
    for (auto& entry : trash_entries) {
      // 同名的普通回收站条目不能当作中断的删除处理。
      if (entry.name == image_name &&
          entry.source == RBD_TRASH_IMAGE_SOURCE_REMOVING) {
        cls::rbd::TrashImageSpec spec;
        // 按编号重读详细状态，判断移入流程是否已经结束。
        r = cls_client::trash_get(&io_ctx, entry.id, &spec);
        // 状态获取失败不能盲目继续删除。
        if (r < 0) {
          lderr(cct) << "error getting image id " << entry.id
                     << " info from trash: " << cpp_strerror(r) << dendl;
          return r;
        }
        // 移入尚未结束时先补完该步骤。
        if (spec.state == cls::rbd::TRASH_IMAGE_STATE_MOVING) {
          // 沿用记录中的来源、名称和编号，延迟秒数设为零。
          r = Trash<I>::move(io_ctx, entry.source, entry.name, entry.id, 0);
          // 补办移入失败时保留错误，暂不执行实际删除。
          if (r < 0) {
            return r;
          }
        }
        // 对找到的移除中记录强制执行回收站删除，复用进度对象。
        return Trash<I>::remove(io_ctx, entry.id, true, prog_ctx);
      }
    }

    // fall-through if we failed to locate the image in the V2 directory and
    // trash
  // 除名称缺失外的目录错误不进入兼容删除路径。
  } else if (r < 0) {
    lderr(cct) << "failed to retrieve image id: " << cpp_strerror(r) << dendl;
    return r;
  } else {
    // attempt to move the image to the trash (and optionally immediately
    // delete the image)
    // 找到第二版编号后，以进程配置副本确定删除策略。
    ConfigProxy config(cct->_conf);
    // 叠加池级设置，避免改变其他池的行为。
    Config<I>::apply_pool_overrides(io_ctx, &config);

    // 默认以移除中来源暂存，随后立即尝试删除。
    rbd_trash_image_source_t trash_image_source =
      RBD_TRASH_IMAGE_SOURCE_REMOVING;
    // 默认不设置额外保留秒数。
    uint64_t expire_seconds = 0;
    // 配置要求删除转入回收站时不做即时移除预检。
    if (config.get_val<bool>("rbd_move_to_trash_on_remove")) {
      // keep the image in the trash upon remove requests
      // 用户来源使后续流程在移入成功后停止。
      trash_image_source = RBD_TRASH_IMAGE_SOURCE_USER;
      // 从池生效配置取得延迟到期的秒数。
      expire_seconds = config.get_val<uint64_t>(
        "rbd_move_to_trash_on_remove_expire_seconds");
    } else {
      // attempt to pre-validate the removal before moving to trash and
      // removing
      // 准备立即删除时先检查快照和依赖等限制。
      r = pre_remove_image<I>(io_ctx, image_id);
      // 存在子依赖时单独判断父镜像保留策略。
      if (r == -ECHILD) {
        // 允许保留父镜像时改为等待子依赖解除。
        if (config.get_val<bool>("rbd_move_parent_to_trash_on_remove")) {
          // keep the image in the trash until the last child is removed
          // 标记为用户父镜像来源，移入后不立即删除。
          trash_image_source = RBD_TRASH_IMAGE_SOURCE_USER_PARENT;
        } else {
          lderr(cct) << "image has snapshots - not removing" << dendl;
          // 禁止保留时把子依赖转换为非空错误返回。
          return -ENOTEMPTY;
        }
      // 预检中的缺失允许继续尝试移入，其他错误提前结束。
      } else if (r < 0 && r != -ENOENT) {
        return r;
      }
    }

    // 按选定来源和延迟秒数把镜像移入回收站。
    r = Trash<I>::move(io_ctx, trash_image_source, image_name, image_id,
                       expire_seconds);
    // 移入成功后再决定是否执行实际删除。
    if (r >= 0) {
      // 只有移除中来源要求本次调用继续删除。
      if (trash_image_source == RBD_TRASH_IMAGE_SOURCE_REMOVING) {
        // proceed with attempting to immediately remove the image
        // 强制执行回收站删除，结果仍可能受快照等条件限制。
        r = Trash<I>::remove(io_ctx, image_id, true, prog_ctx);

        // 遇到非空、忙或链接过多时尝试恢复原名。
        if (r == -ENOTEMPTY || r == -EBUSY || r == -EMLINK) {
          // best-effort try to restore the image if the removal
          // failed for possible expected reasons
          // 仅恢复移除中来源，恢复结果不覆盖原始删除错误。
          Trash<I>::restore(io_ctx, {cls::rbd::TRASH_IMAGE_SOURCE_REMOVING},
                            image_id, image_name);
        }
      }
      // 保留策略返回移入结果，即时删除则返回实际删除结果。
      return r;
    // 只有移入接口不受支持时才继续走直接删除。
    } else if (r < 0 && r != -EOPNOTSUPP) {
      return r;
    }

    // fall-through if trash isn't supported
  }

  // 为旧格式或兼容删除路径准备工作队列。
  AsioEngine asio_engine(io_ctx);

  // might be a V1 image format that cannot be moved to the trash
  // and would not have been listed in the V2 directory -- or the OSDs
  // are too old and don't support the trash feature
  // 通过条件对象将异步移除转换为同步返回。
  C_SaferCond cond;
  // 按名称发起非强制、非回收站删除，交给请求解析实际格式。
  auto req = librbd::image::RemoveRequest<I>::create(
    io_ctx, image_name, "", false, false, prog_ctx,
    asio_engine.get_work_queue(), &cond);
  // 提交后由移除请求负责推进清理和进度通知。
  req->send();

  // 等待结束后才能释放本地队列和条件对象。
  return cond.wait();
}

// 逐个展平指定用户快照的直接子镜像。
template <typename I>
int Image<I>::flatten_children(I *ictx, const char* snap_name,
                               ProgressContext& pctx) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "children flatten " << ictx->name << dendl;

  // 先刷新镜像以取得当前快照表和分层信息。
  int r = ictx->state->refresh_if_required();
  // 刷新失败时不依据旧关系修改子镜像。
  if (r < 0) {
    return r;
  }

  // 父镜像共享锁贯穿枚举和逐个展平，保护本地快照及特性视图。
  std::shared_lock l{ictx->image_lock};
  // 在用户快照命名空间将目标名称解析成编号。
  snap_t snap_id = ictx->get_snap_id(cls::rbd::UserSnapshotNamespace(),
                                     snap_name);

  // 用父镜像完整位置和快照编号限定子关系查询。
  cls::rbd::ParentImageSpec parent_spec{ictx->md_ctx.get_id(),
                                        ictx->md_ctx.get_namespace(),
                                        ictx->id, snap_id};
  std::vector<librbd::linked_image_spec_t> child_images;
  // 只列直接子镜像，不递归展平更深层后代。
  r = list_children(ictx, parent_spec, &child_images);
  // 列表不完整时不开始修改。
  if (r < 0) {
    return r;
  }

  // 保存初始子镜像数作为进度分母。
  size_t size = child_images.size();
  // 没有直接依赖时无需打开任何子镜像。
  if (size == 0) {
    return 0;
  }

  librados::IoCtx child_io_ctx;
  // 负值表示还没有可复用的子池上下文。
  int64_t child_pool_id = -1;
  // 只对展平和关闭都成功的镜像计数。
  size_t i = 0;
  // 串行处理每个直接子镜像，错误会中止余下工作。
  for (auto &child_image : child_images){
    std::string pool = child_image.pool_name;
    // 首个镜像或池、命名空间改变时重新建立上下文。
    if (child_pool_id == -1 ||
        child_pool_id != child_image.pool_id ||
        child_io_ctx.get_namespace() != child_image.pool_namespace) {
      // 按子记录定位元数据池，避免沿用父镜像的命名空间。
      r = librbd::util::create_ioctx(
              ictx->md_ctx, "child image", child_image.pool_id,
              child_image.pool_namespace, &child_io_ctx);
      // 无法访问子池时此前完成的展平仍然生效。
      if (r < 0) {
        return r;
      }

      // 成功创建后才更新可复用的池编号。
      child_pool_id = child_image.pool_id;
    }

    // 使用稳定编号构造可写子镜像上下文。
    ImageCtx *imctx = new ImageCtx("", child_image.image_id, nullptr,
                                   child_io_ctx, false);
    // 正常打开父链，展平需要读取继承数据。
    r = imctx->state->open(0);
    // 打开失败时跳过本项后续操作并返回错误。
    if (r < 0) {
      lderr(cct) << "error opening image: " << cpp_strerror(r) << dendl;
      return r;
    }

    // 子镜像有快照但不支持深度展平时，历史版本仍可能依赖父层。
    if ((imctx->features & RBD_FEATURE_DEEP_FLATTEN) == 0 &&
        !imctx->snaps.empty()) {
      lderr(cct) << "snapshot in-use by " << pool << "/" << imctx->name
                 << dendl;
      // 关闭子镜像后返回忙，阻止继续移除父依赖。
      imctx->state->close();
      return -EBUSY;
    }

    // 忽略单镜像内部进度，对外按已完成镜像个数报告。
    librbd::NoOpProgressContext prog_ctx;
    // 通过子镜像操作接口执行展平。
    r = imctx->operations->flatten(prog_ctx);
    // 展平失败时先关闭上下文，再保留原错误。
    if (r < 0) {
      lderr(cct) << "error flattening image: " << pool << "/"
                 << (child_image.pool_namespace.empty() ?
                      "" : "/" + child_image.pool_namespace)
                 << child_image.image_name << cpp_strerror(r) << dendl;
      // 此处关闭结果不取代展平失败。
      imctx->state->close();
      return r;
    }

    // 成功展平后仍需确认关闭完成。
    r = imctx->state->close();
    // 关闭失败会中止遍历，当前项不计入进度。
    if (r < 0) {
      lderr(cct) << "failed to close image: " << cpp_strerror(r) << dendl;
      return r;
    }

    // 先递增完成数再通知调用者，此处未使用进度回调返回值。
    pctx.update_progress(++i, size);
    // 完成计数不能超过最初枚举的子镜像数。
    ceph_assert(i <= size);
  }

  return 0;
}

// 将接口选项转换成加密格式实例并同步等待格式化。
template <typename I>
int Image<I>::encryption_format(I* ictx, encryption_format_t format,
                                encryption_options_t opts, size_t opts_size,
                                bool c_api) {
  crypto::EncryptionFormat<I>* result_format;
  // 根据接口语言和结构字节数解析指定格式。
  auto r = util::create_encryption_format(
          ictx->cct, format, opts, opts_size, c_api, &result_format);
  // 参数无效或格式不可用时不启动格式化。
  if (r != 0) {
    return r;
  }

  // 格式化请求完成前保留栈上等待对象。
  C_SaferCond cond;
  // 将新建格式对象交给请求独占管理。
  auto req = librbd::crypto::FormatRequest<I>::create(
          ictx, std::unique_ptr<crypto::EncryptionFormat<I>>(result_format),
          &cond);
  // 提交后由格式化请求处理镜像变更。
  req->send();
  // 等最终回调返回真实结果。
  return cond.wait();
}

// 按给定顺序准备各层加密格式并交给加载请求。
template <typename I>
int Image<I>::encryption_load(I* ictx, const encryption_spec_t *specs,
                              size_t spec_count, bool c_api) {
  // 用独占指针保存已解析的格式，后续失败时自动回收。
  std::vector<std::unique_ptr<crypto::EncryptionFormat<I>>> formats;

  // 逐项解析规格，保持调用者给出的层次顺序。
  for (size_t i = 0; i < spec_count; ++i) {
    crypto::EncryptionFormat<I>* result_format;
    // 每项按自己的格式和结构大小解释选项。
    auto r = util::create_encryption_format(
            ictx->cct, specs[i].format, specs[i].opts, specs[i].opts_size,
            c_api, &result_format);
    // 任一规格无效时整批停止，尚未提交加载。
    if (r != 0) {
      return r;
    }

    // 将工厂返回的裸指针纳入容器管理。
    formats.emplace_back(result_format);
  }

  C_SaferCond cond;
  // 一次移交全部格式，空列表和父链匹配由加载请求判断。
  auto req = librbd::crypto::LoadRequest<I>::create(
          ictx, std::move(formats), &cond);
  // 发起沿镜像父链的异步加载。
  req->send();
  // 等加载请求完成后返回其状态。
  return cond.wait();
}

} // namespace api
} // namespace librbd

// 为实际镜像上下文实例化镜像管理接口。
template class librbd::api::Image<librbd::ImageCtx>;
