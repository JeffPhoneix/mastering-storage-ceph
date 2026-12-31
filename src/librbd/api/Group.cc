// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Cond.h"
#include "common/errno.h"

#include "librbd/ExclusiveLock.h"
#include "librbd/api/Group.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/ImageWatcher.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/group/ListSnapshotsRequest.h"
#include "librbd/internal.h"
#include "librbd/io/AioCompletion.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Group: " << __func__ << ": "

using std::map;
using std::pair;
using std::set;
using std::string;
using std::vector;
// list binds to list() here, so std::list is explicitly used below

using ceph::bufferlist;
using librados::snap_t;
using librados::IoCtx;
using librados::Rados;


namespace librbd {
namespace api {

namespace {

// 在单个镜像内按组快照命名空间查找本地快照号，无需知道成员快照名。
template <typename I>
snap_t get_group_snap_id(I* ictx,
                         const cls::rbd::SnapshotNamespace& in_snap_namespace) {
  // 调用方须持有镜像锁，防止刷新或增删快照时改写下方索引。
  ceph_assert(ceph_mutex_is_locked(ictx->image_lock));
  // 索引先按命名空间再按名称排列，从组类型的默认键开始找。
  auto it = ictx->snap_ids.lower_bound({cls::rbd::GroupSnapshotNamespace{},
                                        ""});
  // 逐项比较同一类型下的组池、组标识和组快照标识。
  for (; it != ictx->snap_ids.end(); ++it) {
    // 命名空间相等即可返回该镜像自己的快照号。
    if (it->first.first == in_snap_namespace) {
      return it->second;
    // 越过组快照区间后，后面的其他类型无需再查。
    } else if (!std::holds_alternative<cls::rbd::GroupSnapshotNamespace>(
		 it->first.first)) {
      break;
    }
  }
  // 未命中时交给调用阶段决定是报错还是允许成员快照缺失。
  return CEPH_NOSNAP;
}

// 把异步分页读取封装成同步接口，让调用方选择是否要求按创建顺序返回。
template <typename I>
int group_snap_list(librados::IoCtx& group_ioctx, const std::string& group_id,
                    bool try_to_sort, bool fail_if_not_sorted,
                    std::vector<cls::rbd::GroupSnapshot> *cls_snaps)
{
  // 栈上条件对象和输出向量都要活到请求最终回调。
  C_SaferCond cond;
  // 尝试排序时若缺少顺序信息，严格模式会重查一次，宽松模式可保留原序。
  auto req = group::ListSnapshotsRequest<I>::create(group_ioctx, group_id,
                                                    try_to_sort,
                                                    fail_if_not_sorted,
                                                    cls_snaps, &cond);
  // 请求自行推进各页并在结束时释放自身。
  req->send();
  // 等最终回调，不能把首批请求发出当作列表已齐。
  return cond.wait();
}

// 用稳定标识拼出各成员共用的内部快照名，组或快照改名后仍能重建。
std::string calc_ind_image_snap_name(uint64_t pool_id,
				     const std::string &group_id,
				     const std::string &snap_id)
{
  std::stringstream ind_snap_name_stream;
  // 十六进制部分取组所在池的编号，成员即使跨池也用同一个前缀。
  ind_snap_name_stream << ".group." << std::hex << pool_id << "_"
                       << group_id << "_" << snap_id;
  return ind_snap_name_stream.str();
}

// 读取组头中的成员标识和连接状态，保留尚未完成双向关联的条目。
int group_image_list(librados::IoCtx& group_ioctx, const char *group_name,
		     std::vector<cls::rbd::GroupImageStatus> *image_ids)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();

  string group_id;

  // 先在组目录解析名称，组头对象名由标识派生。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY,
				 group_name, &group_id);
  // 目录查询失败时尚未清空调用方的输出。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
	       << cpp_strerror(r)
	       << dendl;
    return r;
  }
  string group_header_oid = util::group_header_name(group_id);

  ldout(cct, 20) << "listing images in group name "
		 << group_name << " group id " << group_header_oid << dendl;
  // 确认组标识后从第一页重新累积结果。
  image_ids->clear();

  // 每页上限按成员条数计算，初始游标从头开始。
  const int max_read = 1024;
  cls::rbd::GroupImageSpec start_last;
  do {
    std::vector<cls::rbd::GroupImageStatus> image_ids_page;

    // 从上页末尾的池号和镜像标识之后继续读取。
    r = cls_client::group_image_list(&group_ioctx, group_header_oid,
				     start_last, max_read, &image_ids_page);

    // 中途出错会留下已读页，调用方须先检查返回值。
    if (r < 0) {
      lderr(cct) << "error reading image list from group: "
	<< cpp_strerror(-r) << dendl;
      return r;
    }
    // 按返回顺序拼接各页，回滚时会按此顺序比较成员。
    image_ids->insert(image_ids->end(),
		     image_ids_page.begin(), image_ids_page.end());

    // 空页没有末项可用作游标。
    if (image_ids_page.size() > 0)
      start_last = image_ids_page.rbegin()->spec;

    // 只有满页才继续，恰好整页时还需再读一次。
    r = image_ids_page.size();
  } while (r == max_read);

  return 0;
}

// 先把组侧成员标成未完成，再解除镜像反向引用，最后删除组侧条目。
int group_image_remove(librados::IoCtx& group_ioctx, string group_id,
		       librados::IoCtx& image_ioctx, string image_id)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();

  // 组头和镜像头各自在自己的池中按标识寻址。
  string group_header_oid = util::group_header_name(group_id);

  string image_header_oid = util::header_name(image_id);

  ldout(cct, 20) << "removing image " << image_id
		 << " image id " << image_header_oid << dendl;

  // 镜像头用组标识和组池号核对要解除的归属。
  cls::rbd::GroupSpec group_spec(group_id, group_ioctx.get_id());

  // 过渡状态让读者知道两端记录可能暂时不一致。
  cls::rbd::GroupImageStatus incomplete_st(image_id, image_ioctx.get_id(),
				cls::rbd::GROUP_IMAGE_LINK_STATE_INCOMPLETE);

  // 最后按镜像标识和镜像池号删除同一条成员记录。
  cls::rbd::GroupImageSpec spec(image_id, image_ioctx.get_id());

  // 在修改镜像头之前先把组侧状态写入组头。
  int r = cls_client::group_image_set(&group_ioctx, group_header_oid,
				      incomplete_st);

  // 未能标记过渡状态时保留镜像侧引用。
  if (r < 0) {
    lderr(cct) << "couldn't put image into removing state: "
	       << cpp_strerror(-r) << dendl;
    return r;
  }

  // 服务端核对原引用，指向其他组时会拒绝删除。
  r = cls_client::image_group_remove(&image_ioctx, image_header_oid,
				     group_spec);
  // 引用已不存在可继续清理组侧，其他错误则留下未完成条目。
  if ((r < 0) && (r != -ENOENT)) {
    lderr(cct) << "couldn't remove group reference from image"
	       << cpp_strerror(-r) << dendl;
    return r;
  // 只有镜像侧操作成功才通知观察者刷新镜像头。
  } else if (r >= 0) {
    ImageWatcher<>::notify_header_update(image_ioctx, image_header_oid);
  }

  // 反向引用解除后再清掉组侧成员键。
  r = cls_client::group_image_remove(&group_ioctx, group_header_oid, spec);
  // 末步失败不会恢复镜像引用，错误交给上层决定是否容忍。
  if (r < 0) {
    lderr(cct) << "couldn't remove image from group"
	       << cpp_strerror(-r) << dendl;
    return r;
  }

  return 0;
}

// 按快照记录中的历史成员逐个删除镜像快照，最后才删除组快照记录。
int group_snap_remove_by_record(librados::IoCtx& group_ioctx,
				const cls::rbd::GroupSnapshot& group_snap,
				const std::string& group_id,
				const std::string& group_header_oid) {

  CephContext *cct = (CephContext *)group_ioctx.cct();
  // 三个向量使用相同下标，分别保存成员池、打开的镜像和当前阶段的完成条件。
  std::vector<librados::IoCtx> ioctxs;
  std::vector<librbd::ImageCtx*> ictxs;
  std::vector<C_SaferCond*> on_finishes;
  int r, ret_code;

  // 用组池、组标识和快照标识定位成员快照，兼容记录中尚未填入快照号的情况。
  cls::rbd::GroupSnapshotNamespace ne{group_ioctx.get_id(), group_id,
				      group_snap.id};

  ldout(cct, 20) << "Removing snapshots" << dendl;
  // 删除范围由创建时的记录决定，不重新枚举当前成员。
  int snap_count = group_snap.snaps.size();

  // 先准备全部成员池，避免在部分镜像已经打开后才发现池不可用。
  for (int i = 0; i < snap_count; ++i) {
    librados::IoCtx image_io_ctx;
    // 沿用组的命名空间访问记录中的镜像池。
    r = util::create_ioctx(group_ioctx, "image", group_snap.snaps[i].pool, {},
                           &image_io_ctx);
    // 此时尚未提交打开请求，可直接返回创建池上下文的错误。
    if (r < 0) {
      return r;
    }
    ioctxs.push_back(std::move(image_io_ctx));
  }

  // 逐个按标识打开可写的镜像头，镜像改名不影响定位。
  for (int i = 0; i < snap_count; ++i) {
    librbd::ImageCtx* image_ctx = new ImageCtx("", group_snap.snaps[i].image_id,
					       nullptr, ioctxs[i], false);

    // 为每个打开请求单独保留完成条件，允许回调乱序到达。
    C_SaferCond* on_finish = new C_SaferCond;

    // 先发出整批打开请求，再按原下标等待。
    image_ctx->state->open(0, on_finish);

    // 保持镜像和回调一一对应，供后续删除及关闭使用。
    ictxs.push_back(image_ctx);
    on_finishes.push_back(on_finish);
  }

  ret_code = 0;
  // 即使已有失败也要收齐所有打开结果。
  for (int i = 0; i < snap_count; ++i) {
    r = on_finishes[i]->wait();
    // 完成后由等待方释放条件对象。
    delete on_finishes[i];
    // 打开失败时 ImageState 已在回调前删除镜像上下文，清空槽位以免再次关闭。
    if (r < 0) {
      ictxs[i] = nullptr;
      ret_code = r;
    }
  }
  // 任一镜像打不开就保留组记录，跳到统一关闭路径。
  if (ret_code != 0) {
    goto finish;
  }

  ldout(cct, 20) << "Opened participating images. " <<
		    "Deleting snapshots themselves." << dendl;

  // 全部打开后为每个成员重新分配删除阶段的完成条件。
  for (int i = 0; i < snap_count; ++i) {
    ImageCtx *ictx = ictxs[i];
    on_finishes[i] = new C_SaferCond;

    std::string snap_name;
    // 共享持锁覆盖从命名空间到快照号再到名称的两次查询，防止索引中途变化。
    ictx->image_lock.lock_shared();
    snap_t snap_id = get_group_snap_id(ictx, ne);
    // 从镜像快照元数据取得删除接口所需的实际名称。
    r = ictx->get_snap_name(snap_id, &snap_name);
    // 名称已经复制，调用会自行取锁的删除接口前释放读锁。
    ictx->image_lock.unlock_shared();

    // 只对查到名称的成员提交删除。
    if (r >= 0) {
      ldout(cct, 20) << "removing individual snapshot from image " << ictx->name
                     << dendl;
      // 由 Operations 根据快速差异或日志特性决定是否经锁持有者执行删除。
      ictx->operations->snap_remove(ne, snap_name, on_finishes[i]);
    } else {
      // We are ok to ignore missing image snapshots. The snapshot could have
      // been inconsistent in the first place.
      // 查不到名称也要就地完成该槽位，后面的统一等待才会返回。
      on_finishes[i]->complete(0);
    }
  }

  // 收齐删除回调后才能判断是否可以丢弃组记录。
  for (int i = 0; i < snap_count; ++i) {
    r = on_finishes[i]->wait();
    delete on_finishes[i];
    // 允许重试时成员快照已被删除，其他失败按遍历顺序保留最后一个。
    if (r < 0 && r != -ENOENT) {
      // if previous attempts to remove this snapshot failed then the image's
      // snapshot may not exist
      lderr(cct) << "Failed deleting image snapshot. Ret code: " << r << dendl;
      ret_code = r;
    }
  }

  // 保留组记录供下次重试，已删掉的成员快照不会恢复。
  if (ret_code != 0) {
    goto finish;
  }

  ldout(cct, 20) << "Removed images snapshots removing snapshot record."
                 << dendl;

  // 成员删除均成功或可忽略后，按稳定标识移除组头中的快照记录。
  r = cls_client::group_snap_remove(&group_ioctx, group_header_oid,
      group_snap.id);
  // 组记录删除失败也要关闭已打开的镜像。
  if (r < 0) {
    ret_code = r;
    goto finish;
  }

finish:
  // 成功和失败都只关闭仍有效的上下文。
  for (int i = 0; i < snap_count; ++i) {
    if (ictxs[i] != nullptr) {
      // 同步等待状态机关闭并回收镜像，关闭结果不覆盖删除结果。
      ictxs[i]->state->close();
    }
  }
  return ret_code;
}

// 在已通过成员校验的镜像上批量回滚，各镜像独立完成。
int group_snap_rollback_by_record(librados::IoCtx& group_ioctx,
                                  const cls::rbd::GroupSnapshot& group_snap,
                                  const std::string& group_id,
                                  ProgressContext& pctx) {
  CephContext *cct = (CephContext *)group_ioctx.cct();
  // 池上下文、镜像和完成条件按快照记录的成员下标配对。
  std::vector<librados::IoCtx> ioctxs;
  std::vector<librbd::ImageCtx*> ictxs;
  std::vector<C_SaferCond*> on_finishes;
  int r, ret_code;

  // 后续通过同一组命名空间在各镜像中分别查找目标快照。
  cls::rbd::GroupSnapshotNamespace ne{group_ioctx.get_id(), group_id,
                                      group_snap.id};

  ldout(cct, 20) << "Rolling back snapshots" << dendl;
  int snap_count = group_snap.snaps.size();

  // 先按历史记录准备所有池上下文，避免跨池失败时已有打开请求在途。
  for (int i = 0; i < snap_count; ++i) {
    librados::IoCtx image_io_ctx;
    // 继承组的命名空间，池号取自目标快照而非当前镜像名称。
    r = util::create_ioctx(group_ioctx, "image", group_snap.snaps[i].pool, {},
                           &image_io_ctx);
    // 尚未打开任何镜像，池访问失败可直接返回。
    if (r < 0) {
      return r;
    }
    ioctxs.push_back(std::move(image_io_ctx));
  }

  // 每个成员都按标识打开可写的当前版本，供回滚覆盖。
  for (int i = 0; i < snap_count; ++i) {
    librbd::ImageCtx* image_ctx = new ImageCtx("", group_snap.snaps[i].image_id,
                                               nullptr, ioctxs[i], false);

    // 不同镜像的打开结果通过各自的条件对象交回。
    C_SaferCond* on_finish = new C_SaferCond;

    // 异步打开后保存对应指针，待整批发出再等待。
    image_ctx->state->open(0, on_finish);

    ictxs.push_back(image_ctx);
    on_finishes.push_back(on_finish);
  }

  ret_code = 0;
  // 逐项收齐打开结果并回收本阶段条件对象。
  for (int i = 0; i < snap_count; ++i) {
    r = on_finishes[i]->wait();
    delete on_finishes[i];
    // 失败的上下文已由状态机删除，清空后关闭循环会跳过它。
    if (r < 0) {
      ictxs[i] = nullptr;
      ret_code = r;
    }
  }
  // 只要有镜像未打开，就不对其余镜像发起回滚。
  if (ret_code != 0) {
    goto finish;
  }

  ldout(cct, 20) << "Requesting exclusive locks for images" << dendl;
  // 先在全部支持独占锁的镜像上限制请求，再开始逐个申请锁。
  for (auto ictx: ictxs) {
    // 共享持有本地所有权锁，使本轮访问的独占锁指针不会被并发替换。
    std::shared_lock owner_lock{ictx->owner_lock};
    // 未启用独占锁的镜像无需设置请求限制。
    if (ictx->exclusive_lock != nullptr) {
      // 被锁策略拒绝的请求返回忙，实际阻塞写入由单镜像回滚请求负责。
      ictx->exclusive_lock->block_requests(-EBUSY);
    }
  }
  // 每个镜像单独申请独占锁，不跨镜像持有本地所有权锁。
  for (int i = 0; i < snap_count; ++i) {
    ImageCtx *ictx = ictxs[i];
    // 在共享锁内检查并调用独占锁对象，等待回调前退出该作用域。
    std::shared_lock owner_lock{ictx->owner_lock};

    // 每个槽位都分配条件，只有发起申请的成员才会收到回调。
    on_finishes[i] = new C_SaferCond;
    if (ictx->exclusive_lock != nullptr) {
      // 申请结果异步返回，不能在这里就开始覆盖数据。
      ictx->exclusive_lock->acquire_lock(on_finishes[i]);
    }
  }

  ret_code = 0;
  // 收齐各镜像的取锁结果，未申请锁的成员按成功计。
  for (int i = 0; i < snap_count; ++i) {
    r = 0;
    ImageCtx *ictx = ictxs[i];
    // 此处再次按锁指针判断是否等待，依赖申请到等待期间锁配置稳定。
    if (ictx->exclusive_lock != nullptr) {
      r = on_finishes[i]->wait();
    }
    // 无论是否等过回调，都回收该槽位的条件。
    delete on_finishes[i];
    // 记录申请失败并继续等待其他镜像。
    if (r < 0) {
      ret_code = r;
    }
  }
  // 取锁阶段失败就关闭整批镜像，由关闭流程收回已取得的锁。
  if (ret_code != 0) {
    goto finish;
  }

  // 所需锁均取得后，逐个提交回滚而不串行等待数据恢复。
  for (int i = 0; i < snap_count; ++i) {
    ImageCtx *ictx = ictxs[i];
    on_finishes[i] = new C_SaferCond;

    // 先持有所有权读锁以满足执行接口约束，再内嵌镜像读锁。
    std::shared_lock owner_locker{ictx->owner_lock};
    std::string snap_name;
    // 在同一份快照索引下从组命名空间查到成员快照名。
    ictx->image_lock.lock_shared();
    snap_t snap_id = get_group_snap_id(ictx, ne);
    r = ictx->get_snap_name(snap_id, &snap_name);
    // 释放镜像锁后执行接口可重新查验快照号和目标大小。
    ictx->image_lock.unlock_shared();

    // 只有名字解析成功才向单镜像操作层移交回滚。
    if (r >= 0) {
      ldout(cct, 20) << "rolling back to individual snapshot for image " << ictx->name
                     << dendl;
      // 各镜像共用进度接收者，具体对象恢复和对象映射回滚由下层请求推进。
      ictx->operations->execute_snap_rollback(ne, snap_name, pctx, on_finishes[i]);
    } else {
      // 查名失败也完成对应条件，和异步执行错误一起汇总。
      on_finishes[i]->complete(r);
    }
  }

  // 等全部成员请求结束，已有成功的镜像不会因其他成员失败而撤销回滚。
  for (int i = 0; i < snap_count; ++i) {
    r = on_finishes[i]->wait();
    delete on_finishes[i];
    // 此处忽略成员快照缺失的错误，其他负值才会改变组返回码。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "Failed rolling back group to snapshot. Ret code: " << r << dendl;
      ret_code = r;
    }
  }

finish:
  // 只关闭打开成功的成员，跳过已由打开失败路径销毁的上下文。
  for (int i = 0; i < snap_count; ++i) {
    if (ictxs[i] != nullptr) {
      // 关闭流程负责关闭独占锁对象，本函数未逐个调用解除请求限制接口。
      ictxs[i]->state->close();
    }
  }
  return ret_code;
}

// 用静默通知时保存的请求号逐个通知观察者恢复。
template <typename I>
void notify_unquiesce(std::vector<I*> &ictxs,
                      const std::vector<uint64_t> &requests) {
  // 跳过静默通知或组为空时没有请求需要配对。
  if (requests.empty()) {
    return;
  }

  // 请求号按镜像下标匹配，数量不同就无法安全配对。
  ceph_assert(requests.size() == ictxs.size());
  int image_count = ictxs.size();
  // 先固定条件数组大小，避免在途回调持有的地址失效。
  std::vector<C_SaferCond> on_finishes(image_count);

  // 先向全部镜像发送恢复通知，避免前一个应答阻塞后续发送。
  for (int i = 0; i < image_count; ++i) {
    ImageCtx *ictx = ictxs[i];

    // 使用原请求号关联该镜像上对应的静默操作。
    ictx->image_watcher->notify_unquiesce(requests[i], &on_finishes[i]);
  }

  // 等待所有通知完成以保证条件数组存活，忽略恢复通知的返回码。
  for (int i = 0; i < image_count; ++i) {
    on_finishes[i].wait();
  }
}

// 请求各镜像观察者静默，任一失败时先通知整组恢复再返回错误。
template <typename I>
int notify_quiesce(std::vector<I*> &ictxs, ProgressContext &prog_ctx,
                   std::vector<uint64_t> *requests) {
  int image_count = ictxs.size();
  // 每个观察者通知请求都需要独立的完成条件。
  std::vector<C_SaferCond> on_finishes(image_count);

  // 预留每个镜像的请求号，即使通知失败也保留用于恢复的编号。
  requests->resize(image_count);
  // 先发出全部静默请求，共用调用方提供的进度接收者。
  for (int i = 0; i < image_count; ++i) {
    auto ictx = ictxs[i];

    // 观察者接口写回请求号，最终结果通过对应条件返回。
    ictx->image_watcher->notify_quiesce(&(*requests)[i], prog_ctx,
                                        &on_finishes[i]);
  }

  int ret_code = 0;
  // 按成员顺序收齐应答，后遇到的失败会覆盖先前错误。
  for (int i = 0; i < image_count; ++i) {
    int r = on_finishes[i].wait();
    if (r < 0) {
      ret_code = r;
    }
  }

  // 任何失败都触发整组恢复，包括已经成功静默的成员。
  if (ret_code != 0) {
    // 恢复后仍保留请求号，忽略静默错误继续创建时可能再次发送恢复通知。
    notify_unquiesce(ictxs, *requests);
  }

  return ret_code;
}

// 把组头快照记录转成公开信息，成员名称按查询时的镜像目录解析。
int GroupSnapshot_to_group_snap_info2(
    librados::IoCtx& group_ioctx, const std::string& group_id,
    const cls::rbd::GroupSnapshot& cls_group_snap,
    group_snap_info2_t* group_snap)
{
  std::vector<group_image_snap_info_t> image_snaps;
  // 按历史成员数预留空间，先在局部容器中整理结果。
  image_snaps.reserve(cls_group_snap.snaps.size());

  // 遍历快照记录中的镜像，保留创建时记录的顺序和快照号。
  for (const auto& snap : cls_group_snap.snaps) {
    librados::IoCtx image_ioctx;
    // 按记录中的池号访问同一命名空间的镜像目录。
    int r = util::create_ioctx(group_ioctx, "image", snap.pool, {},
                               &image_ioctx);
    // 无法访问任一成员池就放弃整条转换。
    if (r < 0) {
      return r;
    }

    std::string image_name;
    // 以稳定镜像标识反查当前名称，镜像改名会反映在查询结果中。
    r = cls_client::dir_get_name(&image_ioctx, RBD_DIRECTORY, snap.image_id,
                                 &image_name);
    // 目录已无该镜像时返回错误，不交付缺少成员的记录。
    if (r < 0) {
      return r;
    }

    // 输出项保留镜像所在池和该镜像自己的数值快照号。
    image_snaps.push_back(
      group_image_snap_info_t {
        std::move(image_name),
        snap.pool,
        snap.snap_id
      });
  }

  // 全部名称解析成功后再写入组快照标识、名称和完成状态。
  group_snap->id = cls_group_snap.id;
  group_snap->name = cls_group_snap.name;
  group_snap->state = static_cast<group_snap_state_t>(cls_group_snap.state);
  // 对外报告用户组快照类型，成员镜像内部使用组快照命名空间。
  group_snap->namespace_type = RBD_GROUP_SNAP_NAMESPACE_TYPE_USER;
  // 只有非空组才填充共用的成员快照名，空组不会改写此字段。
  if (!image_snaps.empty()) {
    group_snap->image_snap_name = calc_ind_image_snap_name(
        group_ioctx.get_id(), group_id, cls_group_snap.id);
  }
  // 把已解析的成员列表整体移交给调用方。
  group_snap->image_snaps = std::move(image_snaps);

  return 0;
}

} // anonymous namespace

// 已知镜像标识时绕过镜像目录，直接按指定镜像池解除关联。
template <typename I>
int Group<I>::image_remove_by_id(librados::IoCtx& group_ioctx,
                                 const char *group_name,
                                 librados::IoCtx& image_ioctx,
                                 const char *image_id)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();
  ldout(cct, 20) << "io_ctx=" << &group_ioctx
    << " group name " << group_name << " image "
    << &image_ioctx << " id " << image_id << dendl;

  string group_id;

  // 仍需从组目录取得反向引用中保存的组标识。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY, group_name,
      &group_id);
  // 无法定位组时不改动镜像头。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
      << cpp_strerror(r)
      << dendl;
    return r;
  }

  ldout(cct, 20) << "removing image from group name " << group_name
		  << " group id " << group_id << dendl;

  // 沿用传入的镜像池和标识，此入口未另行比较两个命名空间。
  return group_image_remove(group_ioctx, group_id, image_ioctx, string(image_id));
}

// 先登记组名，再创建用于保存成员和快照的独立组头。
template <typename I>
int Group<I>::create(librados::IoCtx& io_ctx, const char *group_name)
{
  CephContext *cct = (CephContext *)io_ctx.cct();

  ldout(cct, 2) << "adding group to directory..." << dendl;

  // 复用镜像标识生成器，让组头寻址不依赖可变的组名。
  std::string group_id = util::generate_image_id(io_ctx);
  // 在组目录中建立名称和标识的映射。
  int r = cls_client::group_dir_add(&io_ctx, RBD_GROUP_DIRECTORY, group_name,
                                    group_id);
  // 登记失败就停止，避免生成无目录项的组头。
  if (r < 0) {
    lderr(cct) << "error adding group to directory: "
	       << cpp_strerror(r)
	       << dendl;
    return r;
  }

  // 从刚登记的标识派生对象名。
  std::string group_header_oid = util::group_header_name(group_id);
  // 排他创建组头，已有同名对象时不能直接复用。
  r = io_ctx.create(group_header_oid, true);
  // 目录项已存在，建头失败需尝试撤回登记。
  if (r < 0) {
    lderr(cct) << "error creating group header: " << cpp_strerror(r) << dendl;
    goto err_remove_from_dir;
  }

  return 0;

err_remove_from_dir:
  // 带上原组名和标识清理本次登记的映射。
  int remove_r = cls_client::group_dir_remove(&io_ctx, RBD_GROUP_DIRECTORY,
					      group_name, group_id);
  // 清理错误只记录，调用方仍收到创建组头的原始错误。
  if (remove_r < 0) {
    lderr(cct) << "error cleaning up group from rbd_directory "
	       << "object after creation failed: " << cpp_strerror(remove_r)
	       << dendl;
  }

  return r;
}

// 按快照、成员、组头和目录项的次序拆除组，允许部分步骤重复执行。
template <typename I>
int Group<I>::remove(librados::IoCtx& io_ctx, const char *group_name)
{
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << "group_remove " << &io_ctx << " " << group_name << dendl;

  std::string group_id;
  // 先取得组标识，后面清理组头和反向引用都需要它。
  int r = cls_client::dir_get_id(&io_ctx, RBD_GROUP_DIRECTORY,
				 std::string(group_name), &group_id);
  // 目录项缺失仍继续清理，此时组标识可能为空，其他错误直接返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error getting id of group" << dendl;
    return r;
  }
  string group_header_oid = util::group_header_name(group_id);

  std::vector<cls::rbd::GroupSnapshot> snaps;
  // 删除无需创建顺序，直接读取组头里的快照记录。
  r = group_snap_list<I>(io_ctx, group_id, false, false, &snaps);
  // 允许组头已不存在，其他读取错误会阻止后续拆除。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error listing group snapshots" << dendl;
    return r;
  }

  // 按每条记录的历史成员清理快照，包含未完成的记录。
  for (auto &snap : snaps) {
    // 先删除镜像快照，再删除对应组记录。
    r = group_snap_remove_by_record(io_ctx, snap, group_id, group_header_oid);
    // 任一快照清理失败就保留剩余组信息，不继续解除成员关系。
    if (r < 0) {
      return r;
    }
  }

  std::vector<cls::rbd::GroupImageStatus> images;
  // 快照清理结束后重新按组名列出当前成员。
  r = group_image_list(io_ctx, group_name, &images);
  // 组或组头已缺失时仍尝试后续删除。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error listing group images" << dendl;
    return r;
  }

  // 不筛选挂接状态，未完成的成员也需要解除关联。
  for (auto image : images) {
    IoCtx image_ioctx;
    // 切到成员所在池，保留组的命名空间。
    r = util::create_ioctx(io_ctx, "image", image.spec.pool_id, {},
                           &image_ioctx);
    // 成员池打不开时停止，前面已清理的成员不会重建。
    if (r < 0) {
      return r;
    }

    // 清理镜像反向引用以及组头中对应的成员键。
    r = group_image_remove(io_ctx, group_id, image_ioctx, image.spec.image_id);
    // 仅在对象或引用已缺失时容许继续拆除。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "error removing image from a group" << dendl;
      return r;
    }
  }

  string header_oid = util::group_header_name(group_id);

  // 成员清理后再删组头，若删除失败仍可从目录定位该组。
  r = io_ctx.remove(header_oid);
  // 组头已经删除可直接进入目录清理。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error removing header: " << cpp_strerror(-r) << dendl;
    return r;
  }

  // 最后按原名称和标识撤销组目录映射。
  r = cls_client::group_dir_remove(&io_ctx, RBD_GROUP_DIRECTORY,
				       group_name, group_id);
  // 重试时目录项也可能已被移除，此时视为完成。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error removing group from directory" << dendl;
    return r;
  }

  return 0;
}

// 在指定池和命名空间中按名称分页枚举组，将组名追加到输出。
template <typename I>
int Group<I>::list(IoCtx& io_ctx, vector<string> *names)
{
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 20) << "io_ctx=" << &io_ctx << dendl;

  // 每次最多读取一千零二十四个组，空字符串表示从头读。
  int max_read = 1024;
  string last_read = "";
  int r;
  do {
    // 每轮用新的映射接收本页组名及标识。
    map<string, string> groups;
    // 以上页最后一个名称为排他起点继续读取组目录。
    r = cls_client::group_dir_list(&io_ctx, RBD_GROUP_DIRECTORY, last_read,
                                   max_read, &groups);
    // 读页失败时保留先前追加的组名。
    if (r < 0) {
      // 除目录不存在外的错误都原样返回。
      if (r != -ENOENT) {
        lderr(cct) << "error listing group in directory: "
                   << cpp_strerror(r) << dendl;
      } else {
        // 尚无组目录等价于没有更多组。
        r = 0;
      }
      return r;
    }
    // 只追加映射的名称部分，调用方原有内容不会被清空。
    for (pair<string, string> group : groups) {
      names->push_back(group.first);
    }
    // 只有非空页才可取最大名称推进游标。
    if (!groups.empty()) {
      last_read = groups.rbegin()->first;
    }
    // 满页不能判定结束，短页或空页才结束遍历。
    r = groups.size();
  } while (r == max_read);

  return 0;
}

// 从组目录解析稳定标识，查询本身不打开组头。
template <typename I>
int Group<I>::get_id(IoCtx& io_ctx, const char *group_name,
                     std::string *group_id)
{
  CephContext *cct = (CephContext *)io_ctx.cct();
  ldout(cct, 20) << "io_ctx=" << &io_ctx << dendl;

  // 使用组目录而非普通镜像目录，允许两者各自按名寻址。
  int r = cls_client::dir_get_id(&io_ctx, RBD_GROUP_DIRECTORY, group_name,
                                 group_id);
  // 包括组名不存在在内的查询失败均原样传回。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
	       << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 分阶段建立组头成员条目和镜像头反向引用。
template <typename I>
int Group<I>::image_add(librados::IoCtx& group_ioctx, const char *group_name,
			librados::IoCtx& image_ioctx, const char *image_name)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();
  ldout(cct, 20) << "io_ctx=" << &group_ioctx
		 << " group name " << group_name << " image "
		 << &image_ioctx << " name " << image_name << dendl;

  // 两端只保存池号和标识，跨池可行，跨命名空间则无法依此还原位置。
  if (group_ioctx.get_namespace() != image_ioctx.get_namespace()) {
    lderr(cct) << "group and image cannot be in different namespaces" << dendl;
    return -EINVAL;
  }

  string group_id;

  // 在组池中解析目标组，用其标识定位组头。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY, group_name,
                                 &group_id);
  // 找不到组时尚未写入成员记录。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
	       << cpp_strerror(r)
	       << dendl;
    return r;
  }
  string group_header_oid = util::group_header_name(group_id);


  ldout(cct, 20) << "adding image to group name " << group_name
		 << " group id " << group_header_oid << dendl;

  string image_id;

  // 在镜像自己的目录中解析镜像标识。
  r = cls_client::dir_get_id(&image_ioctx, RBD_DIRECTORY, image_name,
                             &image_id);
  // 名称解析失败就停止，避免写入无法定位的成员。
  if (r < 0) {
    lderr(cct) << "error reading image id object: "
	       << cpp_strerror(-r) << dendl;
    return r;
  }

  // 镜像头将保存指向组的反向引用。
  string image_header_oid = util::header_name(image_id);

  ldout(cct, 20) << "adding image " << image_name
		 << " image id " << image_header_oid << dendl;

  // 两种状态共用镜像标识和池号，先登记未完成的链接。
  cls::rbd::GroupImageStatus incomplete_st(
    image_id, image_ioctx.get_id(),
    cls::rbd::GROUP_IMAGE_LINK_STATE_INCOMPLETE);
  // 镜像侧确认归属后才能把同一条目改成已挂接。
  cls::rbd::GroupImageStatus attached_st(
    image_id, image_ioctx.get_id(), cls::rbd::GROUP_IMAGE_LINK_STATE_ATTACHED);

  // 先让组头记录正在建立的关联，供中途失败后识别。
  r = cls_client::group_image_set(&group_ioctx, group_header_oid,
				  incomplete_st);

  // 反向引用保存的是组池号，可能与成员池号不同。
  cls::rbd::GroupSpec group_spec(group_id, group_ioctx.get_id());

  // 组侧登记失败时不修改镜像归属。
  if (r < 0) {
    lderr(cct) << "error adding image reference to group: "
	       << cpp_strerror(-r) << dendl;
    return r;
  }

  // 镜像头已指向同组时允许重试，指向其他组时服务端返回 -EEXIST。
  r = cls_client::image_group_add(&image_ioctx, image_header_oid, group_spec);
  // 反向引用写入失败时只尝试清掉本组的未完成记录。
  if (r < 0) {
    lderr(cct) << "error adding group reference to image: "
	       << cpp_strerror(-r) << dendl;
    cls::rbd::GroupImageSpec spec(image_id, image_ioctx.get_id());
    // 清理失败可能留下过渡状态，返回值仍取镜像侧错误。
    cls_client::group_image_remove(&group_ioctx, group_header_oid, spec);
    // Ignore errors in the clean up procedure.
    return r;
  }
  // 镜像头已更新，此时通知观察者，组侧最终状态尚未写回。
  ImageWatcher<>::notify_header_update(image_ioctx, image_header_oid);

  // 最后发布已挂接状态，失败时不会撤回刚写入的反向引用。
  r = cls_client::group_image_set(&group_ioctx, group_header_oid,
				  attached_st);

  return r;
}

// 按名称移除成员时先分别解析两个目录，再进入共用的解除关联流程。
template <typename I>
int Group<I>::image_remove(librados::IoCtx& group_ioctx, const char *group_name,
		           librados::IoCtx& image_ioctx, const char *image_name)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();
  ldout(cct, 20) << "io_ctx=" << &group_ioctx
		<< " group name " << group_name << " image "
		<< &image_ioctx << " name " << image_name << dendl;

  // 与按名称添加时相同，拒绝跨命名空间操作。
  if (group_ioctx.get_namespace() != image_ioctx.get_namespace()) {
    lderr(cct) << "group and image cannot be in different namespaces" << dendl;
    return -EINVAL;
  }

  string group_id;

  // 从组池取得待核对的组标识。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY, group_name,
      &group_id);
  // 组名缺失时无法构造要删除的反向引用。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
      << cpp_strerror(r)
      << dendl;
    return r;
  }

  ldout(cct, 20) << "removing image from group name " << group_name
    << " group id " << group_id << dendl;

  string image_id;
  // 在指定镜像池中用当前名称查出成员标识。
  r = cls_client::dir_get_id(&image_ioctx, RBD_DIRECTORY, image_name,
      &image_id);
  // 名称已失效时本入口无法继续，已知标识可走按标识移除的入口。
  if (r < 0) {
    lderr(cct) << "error reading image id object: "
      << cpp_strerror(-r) << dendl;
    return r;
  }

  // 两端都定位后才开始写入过渡状态并解除关联。
  r = group_image_remove(group_ioctx, group_id, image_ioctx, image_id);

  return r;
}

// 将组头的成员标识转换成带当前镜像名和挂接状态的公开列表。
template <typename I>
int Group<I>::image_list(librados::IoCtx& group_ioctx,
			 const char *group_name,
			 std::vector<group_image_info_t>* images)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();
  ldout(cct, 20) << "io_ctx=" << &group_ioctx
		 << " group name " << group_name << dendl;

  std::vector<cls::rbd::GroupImageStatus> image_ids;

  // 一次收齐各页成员，保留未完成状态供调用方识别。
  int r = group_image_list(group_ioctx, group_name, &image_ids);
  // 取列表失败时不继续解析可能残缺的成员集合。
  if (r < 0) {
    return r;
  }

  // 依照组头顺序逐项反查成员名称。
  for (auto image_id : image_ids) {
    IoCtx ioctx;
    // 用成员池号创建目录查询上下文，沿用组的命名空间。
    int r = util::create_ioctx(group_ioctx, "image", image_id.spec.pool_id, {},
                               &ioctx);
    // 访问池失败时已经追加的输出项仍在。
    if (r < 0) {
      return r;
    }

    std::string image_name;
    // 镜像改名后仍可通过组头保存的标识查到现名。
    r = cls_client::dir_get_name(&ioctx, RBD_DIRECTORY,
				 image_id.spec.image_id, &image_name);
    // 目录中找不到成员也会中止，不会静默略过该项。
    if (r < 0) {
      return r;
    }

    // 把名称、镜像池号和原始挂接状态一起追加到输出。
    images->push_back(
	group_image_info_t {
	   image_name,
	   ioctx.get_id(),
	   static_cast<group_image_state_t>(image_id.state)});
  }

  return 0;
}

// 只替换目录中的组名，组头和成员引用继续使用原标识。
template <typename I>
int Group<I>::rename(librados::IoCtx& io_ctx, const char *src_name,
                     const char *dest_name)
{
  CephContext *cct((CephContext *)io_ctx.cct());
  ldout(cct, 20) << "group_rename " << &io_ctx << " " << src_name
                 << " -> " << dest_name << dendl;

  std::string group_id;
  // 先按源名称取得本次改名针对的组标识。
  int r = cls_client::dir_get_id(&io_ctx, RBD_GROUP_DIRECTORY,
                                 std::string(src_name), &group_id);
  // 第一次查找时源名称不存在也会返回错误，只省略报错日志。
  if (r < 0) {
    if (r != -ENOENT)
      lderr(cct) << "error getting id of group" << dendl;
    return r;
  }

  // 带着原标识提交目录改名，避免只凭名称指定目标。
  r = cls_client::group_dir_rename(&io_ctx, RBD_GROUP_DIRECTORY,
                                   src_name, dest_name, group_id);
  // 此阶段才发现条目不存在时按成功返回，与前面的查找不同。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "error renaming group from directory" << dendl;
    return r;
  }

  return 0;
}


// 从已打开镜像的组引用反查所属组的当前名称。
template <typename I>
int Group<I>::image_get_group(I *ictx, group_info_t *group_info)
{
  // 先按需刷新镜像元数据，以便读取成员变更后的组引用。
  int r = ictx->state->refresh_if_required();
  // 刷新失败时不使用旧缓存回答归属。
  if (r < 0)
    return r;

  // 有效组池号表明需要在该池进一步解析组名。
  if (RBD_GROUP_INVALID_POOL != ictx->group_spec.pool_id) {
    IoCtx ioctx;
    // 以镜像元数据池为来源，沿用命名空间切到组池。
    r = util::create_ioctx(ictx->md_ctx, "group", ictx->group_spec.pool_id, {},
                           &ioctx);
    // 无法访问组池时返回错误，不能据此判定镜像未入组。
    if (r < 0) {
      return r;
    }

    std::string group_name;
    // 反向引用只存组标识，当前组名以组目录为准。
    r = cls_client::dir_get_name(&ioctx, RBD_GROUP_DIRECTORY,
				 ictx->group_spec.group_id, &group_name);
    // 有引用但目录查询失败时直接透传错误。
    if (r < 0)
      return r;
    // 名称解析完成后一起交付组池号和名称。
    group_info->pool = ioctx.get_id();
    group_info->name = group_name;
  } else {
    // 未入组是正常结果，用无效池号和空名称表示。
    group_info->pool = RBD_GROUP_INVALID_POOL;
    group_info->name = "";
  }

  return 0;
}

// 先登记未完成的组快照，等各镜像快照号齐全后再发布完成状态。
template <typename I>
int Group<I>::snap_create(librados::IoCtx& group_ioctx,
                          const char *group_name, const char *snap_name,
                          uint32_t flags) {
  CephContext *cct = (CephContext *)group_ioctx.cct();

  string group_id;
  // 组记录同时保存用户名称、独立标识、完成状态和成员快照明细。
  cls::rbd::GroupSnapshot group_snap;
  // 成员明细按列举顺序暂存，成功后补入每个镜像各自的快照号。
  vector<cls::rbd::ImageSnapshotSpec> image_snaps;
  // 所有成员使用同一个由组身份派生的内部快照名。
  std::string ind_snap_name;

  // 上下文和完成条件按成员下标配对，每阶段等待后更换条件对象。
  std::vector<librbd::ImageCtx*> ictxs;
  std::vector<C_SaferCond*> on_finishes;
  // 保存各镜像的静默请求号，供成功和失败路径配对恢复。
  std::vector<uint64_t> quiesce_requests;
  // 组创建接口不向外报告进度，给下层传入空进度接收者。
  NoOpProgressContext prog_ctx;
  uint64_t internal_flags = 0;

  // 将公开标志转成内部位，跳过静默和忽略静默失败不能同时指定。
  int r = util::snap_create_flags_api_to_internal(cct, flags, &internal_flags);
  // 未识别或互斥的标志在写入组记录前即被拒绝。
  if (r < 0) {
    return r;
  }

  // 先解析组标识，用于寻址组头和构建成员快照命名空间。
  r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY, group_name,
                             &group_id);
  // 无法确定组身份时不创建任何快照。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
	       << cpp_strerror(r)
	       << dendl;
    return r;
  }

  std::vector<cls::rbd::GroupImageStatus> images;
  // 重新按组名读取成员列表，包含连接状态尚未完成的条目。
  r = group_image_list(group_ioctx, group_name, &images);
  // 列举失败不能用已返回的部分成员创建快照。
  if (r < 0) {
    return r;
  }
  // 空组也可登记快照，此后各个按成员遍历的阶段都将跳过。
  int image_count = images.size();

  ldout(cct, 20) << "Found " << image_count << " images in group" << dendl;

  // 按成员数一次分配明细，使后续异步结果能按原下标填回。
  image_snaps = vector<cls::rbd::ImageSnapshotSpec>(image_count,
      cls::rbd::ImageSnapshotSpec());

  // 此处不筛选挂接状态，先记录每个镜像的池号和标识。
  for (int i = 0; i < image_count; ++i) {
    image_snaps[i].pool = images[i].spec.pool_id;
    image_snaps[i].image_id = images[i].spec.image_id;
  }

  // 后续两次写入都指向最初解析出的组头。
  string group_header_oid = util::group_header_name(group_id);

  // 为本次组快照生成独立标识，用户名称另存以支持改名。
  group_snap.id = util::generate_image_id(group_ioctx);
  group_snap.name = string(snap_name);
  // 此时仅知道参与镜像，明确标记为不可回滚的未完成状态。
  group_snap.state = cls::rbd::GROUP_SNAPSHOT_STATE_INCOMPLETE;
  // 先复制参与者列表，后面对局部明细的修改需要再次写回。
  group_snap.snaps = image_snaps;

  // 组池、组标识和本次快照标识共同区分各组快照。
  cls::rbd::GroupSnapshotNamespace ne{group_ioctx.get_id(), group_id,
                                      group_snap.id};

  // 首次写入由服务端检查重名并为未完成记录分配创建顺序。
  r = cls_client::group_snap_set(&group_ioctx, group_header_oid, group_snap);
  // 同名记录或已占用的快照键都可能触发冲突。
  if (r == -EEXIST) {
    lderr(cct) << "snapshot with this name already exists: "
	       << cpp_strerror(r)
	       << dendl;
  }
  int ret_code = 0;
  // 首次登记失败直接退出，不能清理可能属于其他请求的记录。
  if (r < 0) {
    ret_code = r;
    goto finish;
  }

  // 按成员顺序准备池上下文并立即提交打开请求。
  for (auto image: images) {
    librados::IoCtx image_io_ctx;
    // 从组上下文继承命名空间，池号取自当前成员。
    r = util::create_ioctx(group_ioctx, "image", image.spec.pool_id, {},
                           &image_io_ctx);
    // 这里直接转到关闭路径，绕过此前打开请求的集中等待和组记录删除。
    if (r < 0) {
      ret_code = r;
      goto finish;
    }

    ldout(cct, 20) << "Opening image with id " << image.spec.image_id << dendl;

    // 按镜像标识打开可写的当前版本，快照名参数为空。
    librbd::ImageCtx* image_ctx = new ImageCtx("", image.spec.image_id.c_str(),
					       nullptr, image_io_ctx, false);

    // 每个打开请求单独接收结果，等待方负责回收条件对象。
    C_SaferCond* on_finish = new C_SaferCond;

    // 提交异步打开，此时尚不能使用镜像的锁和快照索引。
    image_ctx->state->open(0, on_finish);

    // 按发送顺序记住上下文和完成条件，不依赖回调先后次序。
    ictxs.push_back(image_ctx);
    on_finishes.push_back(on_finish);
  }
  ldout(cct, 20) << "Issued open request waiting for the completion" << dendl;
  ret_code = 0;
  // 所有打开请求发出后才逐项等待，即使失败也要检查剩余槽位。
  for (int i = 0; i < image_count; ++i) {

    ldout(cct, 20) << "Waiting for completion on on_finish: " <<
      on_finishes[i] << dendl;

    // 等当前镜像打开结束后即可释放本阶段的条件对象。
    r = on_finishes[i]->wait();
    delete on_finishes[i];
    // 打开失败时状态机已销毁上下文，清空指针避免关闭时再次访问。
    if (r < 0) {
      ictxs[i] = nullptr;
      ret_code = r;
    }
  }
  // 整批未能打开时还没创建成员快照，只需撤销组记录并关闭成功项。
  if (ret_code != 0) {
    goto remove_record;
  }

  // 未指定跳过静默时，先请求各镜像观察者暂停相关活动。
  if ((internal_flags & SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE) == 0) {
    ldout(cct, 20) << "Sending quiesce notification" << dendl;
    // 等全部静默结果并保存请求号，失败时辅助函数已发出恢复通知。
    ret_code = notify_quiesce(ictxs, prog_ctx, &quiesce_requests);
    // 只有明确允许忽略静默失败才继续，否则撤销未完成的组记录。
    if (ret_code != 0 &&
        (internal_flags & SNAP_CREATE_FLAG_IGNORE_NOTIFY_QUIESCE_ERROR) == 0) {
      goto remove_record;
    }
  }

  ldout(cct, 20) << "Requesting exclusive locks for images" << dendl;

  // 先对全部镜像设置请求限制，再进入取锁阶段。
  for (auto ictx: ictxs) {
    // 共享持有本地所有权锁，防止刷新路径在访问期间更换独占锁对象。
    std::shared_lock owner_lock{ictx->owner_lock};
    // 无独占锁对象的镜像仍参与后续快照创建。
    if (ictx->exclusive_lock != nullptr) {
      // 请求受限时由独占锁策略决定是否放行，拒绝时使用忙错误。
      ictx->exclusive_lock->block_requests(-EBUSY);
    }
  }
  // 分别向支持独占锁的镜像提交申请，各镜像可并行取得锁。
  for (int i = 0; i < image_count; ++i) {
    ImageCtx *ictx = ictxs[i];
    // 共享锁只覆盖本轮指针检查和申请，不带到等待阶段。
    std::shared_lock owner_lock{ictx->owner_lock};

    // 复用打开阶段的槽位，为取锁结果分配新的条件对象。
    on_finishes[i] = new C_SaferCond;
    // 没有独占锁就不会发出申请，也不会有对应回调。
    if (ictx->exclusive_lock != nullptr) {
      ictx->exclusive_lock->acquire_lock(on_finishes[i]);
    }
  }

  // 从取锁阶段重新累计错误，前面获准忽略的静默错误不再影响结果。
  ret_code = 0;
  // 按发送顺序收齐结果，未要求独占锁的成员默认成功。
  for (int i = 0; i < image_count; ++i) {
    r = 0;
    ImageCtx *ictx = ictxs[i];
    // 等待时重新检查锁指针，依赖此期间锁配置与申请时一致。
    if (ictx->exclusive_lock != nullptr) {
      r = on_finishes[i]->wait();
    }
    // 未发出申请的成员也分配了条件对象，同样需要释放。
    delete on_finishes[i];
    // 记录失败并继续等待，避免关闭仍在申请锁的镜像。
    if (r < 0) {
      ret_code = r;
    }
  }
  // 取锁失败尚未提交单镜像快照，先恢复观察者再撤销组记录。
  if (ret_code != 0) {
    // 若跳过静默，请求号列表为空，此调用直接返回。
    notify_unquiesce(ictxs, quiesce_requests);
    goto remove_record;
  }

  // 从组池和两个稳定标识构造成员快照名，不嵌入用户提供的名称。
  ind_snap_name = calc_ind_image_snap_name(group_ioctx.get_id(), group_id,
					    group_snap.id);

  // 给每个镜像独立提交创建请求，全部发出后再收集结果。
  for (int i = 0; i < image_count; ++i) {
    ImageCtx *ictx = ictxs[i];

    // 单镜像操作可能立即报错完成，也可能异步回调。
    C_SaferCond* on_finish = new C_SaferCond;

    // 执行接口要求持有所有权锁，启用独占锁时还要求本客户端已取得锁。
    std::shared_lock owner_locker{ictx->owner_lock};
    // 日志操作号传零，组层已处理静默策略，单镜像请求跳过重复通知。
    ictx->operations->execute_snap_create(
        ne, ind_snap_name.c_str(), on_finish, 0,
        SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE, prog_ctx);

    // 保存本轮完成条件供下一轮等待，离开作用域即释放所有权读锁。
    on_finishes[i] = on_finish;
  }

  ret_code = 0;
  // 按原成员下标收集结果，即使部分失败也等其余请求完成。
  for (int i = 0; i < image_count; ++i) {
    // 等待单镜像请求完成，其创建流程会阻塞写入、保存父镜像信息并按需更新对象映射。
    r = on_finishes[i]->wait();
    delete on_finishes[i];
    // 任一失败都使整组转入清理，但仍要检查其余镜像。
    if (r < 0) {
      ret_code = r;
    } else {
      ImageCtx *ictx = ictxs[i];
      // 与下层写锁更新快照索引配对，在读锁内查询新建的快照号。
      ictx->image_lock.lock_shared();
      // 用组命名空间定位本镜像的快照，不能复用其他成员的快照号。
      snap_t snap_id = get_group_snap_id(ictx, ne);
      // 取到数值后释放镜像锁，后续只更新本地结果。
      ictx->image_lock.unlock_shared();
      // 创建回调成功但索引未命中时也不能发布完整组记录。
      if (snap_id == CEPH_NOSNAP) {
	ldout(cct, 20) << "Couldn't find created snapshot with namespace: "
                       << ne << dendl;
	ret_code = -ENOENT;
      } else {
	// 保存实际快照号、元数据池号和镜像标识，保持三者对应。
	image_snaps[i].snap_id = snapid_t(snap_id);
	image_snaps[i].pool = ictx->md_ctx.get_id();
	image_snaps[i].image_id = ictx->id;
      }
    }
  }
  // 有成员失败或快照号缺失时，检查并清除整批可能已建的快照。
  if (ret_code != 0) {
    goto remove_image_snaps;
  }

  // 用补齐快照号后的明细替换初次登记时的成员列表。
  group_snap.snaps = image_snaps;
  // 先在内存中标记完成，仍需下面的组头写入成功。
  group_snap.state = cls::rbd::GROUP_SNAPSHOT_STATE_COMPLETE;

  // 以同一组快照标识提交完成记录，回滚入口据此判断是否可用。
  r = cls_client::group_snap_set(&group_ioctx, group_header_oid, group_snap);
  // 最后写组头失败时成员快照可能已全部存在，仍走逐镜像清理。
  if (r < 0) {
    ret_code = r;
    goto remove_image_snaps;
  }

  ldout(cct, 20) << "Sending unquiesce notification" << dendl;
  // 成功发布后才通知各镜像恢复，通知结果不改变创建结果。
  notify_unquiesce(ictxs, quiesce_requests);

  // 保留完成记录和成员快照，直接进入关闭流程。
  goto finish;

remove_image_snaps:
  // 清理前先恢复观察者，避免让它们一直等到所有删除结束。
  notify_unquiesce(ictxs, quiesce_requests);

  // 逐镜像重新查找实际存在的快照，不只检查返回成功的成员。
  for (int i = 0; i < image_count; ++i) {
    ImageCtx *ictx = ictxs[i];
    ldout(cct, 20) << "Removing individual snapshot with name: " <<
      ind_snap_name << dendl;

    // 为每个成员准备删除完成条件，未找到快照时也要完成它。
    on_finishes[i] = new C_SaferCond;
    std::string snap_name;
    // 持镜像读锁连贯地解析快照号和名称，防止快照索引被中途更新。
    ictx->image_lock.lock_shared();
    snap_t snap_id = get_group_snap_id(ictx, ne);
    r = ictx->get_snap_name(snap_id, &snap_name);
    // 释放读锁后再进入可能重新获取镜像锁的删除流程。
    ictx->image_lock.unlock_shared();
    // 能解析出名称时按组命名空间提交删除，避免误删其他类型的同名快照。
    if (r >= 0) {
      // 通过常规删除入口，让下层处理父镜像引用和对象映射的清理。
      ictx->operations->snap_remove(ne, snap_name.c_str(), on_finishes[i]);
    } else {
      // Ignore missing image snapshots. The whole snapshot could have been
      // inconsistent.
      // 创建可能未成功，查不到成员快照就以成功完成本槽位。
      on_finishes[i]->complete(0);
    }
  }

  // 等待所有清理请求并释放条件对象，避免关闭时仍有删除在途。
  for (int i = 0, n = on_finishes.size(); i < n; ++i) {
    r = on_finishes[i]->wait();
    delete on_finishes[i];
    // 已不存在视作清理完成，其他错误只记录，仍继续移除组记录。
    if (r < 0 && r != -ENOENT) { // if previous attempts to remove this snapshot failed then the image's snapshot may not exist
      lderr(cct) << "Failed cleaning up image snapshot. Ret code: " << r << dendl;
      // just report error, but don't abort the process
    }
  }

remove_record:
  // 按本次标识撤销组记录，即使有个别镜像快照未能清理也会尝试。
  r = cls_client::group_snap_remove(&group_ioctx, group_header_oid,
      group_snap.id);
  // 清理失败可能留下未完成记录，返回码仍保留触发清理的原因。
  if (r < 0) {
    lderr(cct) << "error while cleaning up group snapshot" << dendl;
    // we ignore return value in clean up
  }

finish:
  // 只遍历实际登记过的上下文，数量可能少于最初列出的成员数。
  for (int i = 0, n = ictxs.size(); i < n; ++i) {
    // 跳过已在打开失败回调后置空的槽位。
    if (ictxs[i] != nullptr) {
      // 同步关闭镜像，由关闭请求关闭独占锁并释放资源，忽略关闭返回值。
      ictxs[i]->state->close();
    }
  }
  // 返回主流程累计的结果，清理阶段的错误不会取代它。
  return ret_code;
}

// 按用户名称寻找组快照，允许清理尚未完成的记录。
template <typename I>
int Group<I>::snap_remove(librados::IoCtx& group_ioctx, const char *group_name,
			  const char *snap_name)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();

  string group_id;
  // 先由目录确定保存目标快照记录的组。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY,
				 group_name, &group_id);
  // 查询失败时不能把组不存在当作快照已清理。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
	       << cpp_strerror(r)
	       << dendl;
    return r;
  }

  std::vector<cls::rbd::GroupSnapshot> snaps;
  // 只需按名匹配，无需读取快照创建顺序。
  r = group_snap_list<I>(group_ioctx, group_id, false, false, &snaps);
  // 列表不完整时不据此判断目标是否存在。
  if (r < 0) {
    return r;
  }

  cls::rbd::GroupSnapshot *group_snap = nullptr;
  // 遍历本次读取的记录，命中后借用向量中该项直到删除结束。
  for (auto &snap : snaps) {
    // 只比较用户快照名，不要求记录已标记完成。
    if (snap.name == string(snap_name)) {
      group_snap = &snap;
      break;
    }
  }
  // 组记录未找到时向调用方报告缺失，与允许个别镜像快照缺失不同。
  if (group_snap == nullptr) {
    return -ENOENT;
  }

  // 沿用查到的组标识构造删除记录所需的组头对象名。
  string group_header_oid = util::group_header_name(group_id);
  // 按该记录保存的成员和命名空间清理，返回实际删除结果。
  r = group_snap_remove_by_record(group_ioctx, *group_snap, group_id,
                                  group_header_oid);
  return r;
}

// 通过重写组快照记录改名，成员内部快照名仍由原标识派生。
template <typename I>
int Group<I>::snap_rename(librados::IoCtx& group_ioctx, const char *group_name,
                          const char *old_snap_name,
                          const char *new_snap_name) {
  CephContext *cct = (CephContext *)group_ioctx.cct();
  // 新旧名称相同时直接报告名称冲突，不查询组是否存在。
  if (0 == strcmp(old_snap_name, new_snap_name))
    return -EEXIST;

  std::string group_id;
  // 按组名确定目标快照所在的组头。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY,
                                 group_name, &group_id);
  // 组不存在直接返回，其他查询失败还会记录错误。
  if (r == -ENOENT) {
    return r;
  } else if (r < 0) {
    lderr(cct) << "error reading group id object: " << cpp_strerror(r) << dendl;
    return r;
  }

  std::vector<cls::rbd::GroupSnapshot> group_snaps;
  // 按名称查找无需排序，但必须成功取得记录列表。
  r = group_snap_list<I>(group_ioctx, group_id, false, false, &group_snaps);
  if (r < 0) {
    return r;
  }

  cls::rbd::GroupSnapshot group_snap;
  // 从列表复制首条旧名匹配的完整记录，保留其状态和成员明细。
  for (auto &snap : group_snaps) {
    if (snap.name == old_snap_name) {
      group_snap = snap;
      break;
    }
  }

  // 未命中时默认记录的标识为空，不能将改名误作创建。
  if (group_snap.id.empty()) {
    return -ENOENT;
  }

  std::string group_header_oid = util::group_header_name(group_id);
  // 仅改用户名称，保留组快照标识以维持各镜像中的命名空间。
  group_snap.name = new_snap_name;
  // 由服务端重新检查重名，未完成记录还会受已有快照键检查限制。
  r = cls_client::group_snap_set(&group_ioctx, group_header_oid, group_snap);
  // 写回失败直接返回，成员快照名称从未改动。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 按指定排序策略枚举组快照，所有成员信息解析成功后整体交付。
template <typename I>
int Group<I>::snap_list(librados::IoCtx& group_ioctx, const char *group_name,
                        bool try_to_sort, bool fail_if_not_sorted,
			std::vector<group_snap_info2_t> *group_snaps)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();

  std::string group_id;
  // 在当前组目录中取得查询和重建内部快照名所需的标识。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY,
                                 group_name, &group_id);
  // 无法定位组时保留调用方原有列表。
  if (r < 0) {
    lderr(cct) << "error reading group id object: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  std::vector<cls::rbd::GroupSnapshot> cls_group_snaps;
  // 将是否尝试按创建顺序排序及是否强制有序分别传给列表请求。
  r = group_snap_list<I>(group_ioctx, group_id, try_to_sort, fail_if_not_sorted,
                         &cls_group_snaps);
  // 读取或严格排序失败时不转换部分结果。
  if (r < 0) {
    return r;
  }

  // 按返回记录数预分配临时列表，保留请求给出的顺序。
  std::vector<group_snap_info2_t> group_snaps_tmp(cls_group_snaps.size());
  // 依次转换每条记录，未完成的组快照也会带着状态返回。
  for (size_t i = 0; i < cls_group_snaps.size(); i++) {
    // 从各成员池反查镜像名，补齐公开接口需要的明细。
    r = GroupSnapshot_to_group_snap_info2(group_ioctx, group_id,
                                          cls_group_snaps[i],
                                          &group_snaps_tmp[i]);
    // 任一记录转换失败都丢弃临时列表，保持调用方输出不变。
    if (r < 0) {
      return r;
    }
  }

  // 全部转换成功后替换原列表，空结果也会清除旧内容。
  *group_snaps = std::move(group_snaps_tmp);
  return 0;
}

// 只转换用户指定的组快照，其他记录的成员名称无需解析。
template <typename I>
int Group<I>::snap_get_info(librados::IoCtx& group_ioctx,
                            const char *group_name, const char *snap_name,
                            group_snap_info2_t* group_snap)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();

  std::string group_id;
  // 取得组标识以读取组头并重建成员快照名。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY,
                                 group_name, &group_id);
  // 组目录查询失败时不触碰输出记录。
  if (r < 0) {
    lderr(cct) << "error reading group id object: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  std::vector<cls::rbd::GroupSnapshot> cls_group_snaps;
  // 按名称定位目标，无需额外查询创建顺序。
  r = group_snap_list<I>(group_ioctx, group_id, false, false, &cls_group_snaps);
  // 读取失败时不能把部分列表当成完整查询结果。
  if (r < 0) {
    return r;
  }

  const cls::rbd::GroupSnapshot *cls_group_snap_ptr = nullptr;
  // 就地借用第一条名称匹配的记录，转换期间向量保持存活。
  for (const auto& cls_group_snap : cls_group_snaps) {
    if (cls_group_snap.name == snap_name) {
      cls_group_snap_ptr = &cls_group_snap;
      break;
    }
  }
  // 组存在但无匹配快照时返回未找到。
  if (cls_group_snap_ptr == nullptr) {
    return -ENOENT;
  }

  // 为目标记录解析成员名称并输出原始完成状态。
  r = GroupSnapshot_to_group_snap_info2(group_ioctx, group_id,
                                        *cls_group_snap_ptr, group_snap);
  // 即使组记录存在，成员目录查询失败仍会导致详情查询失败。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 先验证记录完整性和当前成员，再按记录向各镜像提交回滚。
template <typename I>
int Group<I>::snap_rollback(librados::IoCtx& group_ioctx,
                            const char *group_name, const char *snap_name,
                            ProgressContext& pctx)
{
  CephContext *cct = (CephContext *)group_ioctx.cct();

  string group_id;
  // 由当前组名取得回滚目标的组标识。
  int r = cls_client::dir_get_id(&group_ioctx, RBD_GROUP_DIRECTORY,
                                 group_name, &group_id);
  // 组目录查询失败时尚未打开任何参与镜像。
  if (r < 0) {
    lderr(cct) << "error reading group id object: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  std::vector<cls::rbd::GroupSnapshot> snaps;
  // 回滚按用户名称选择记录，不要求按创建时间排列。
  r = group_snap_list<I>(group_ioctx, group_id, false, false, &snaps);
  // 读取快照记录失败就停止，不使用部分列表。
  if (r < 0) {
    return r;
  }

  cls::rbd::GroupSnapshot *group_snap = nullptr;
  // 遍历记录并保留首个同名项，供下方校验和执行共用。
  for (auto &snap : snaps) {
    if (snap.name == string(snap_name)) {
      group_snap = &snap;
      break;
    }
  }
  // 未找到目标组快照时直接返回缺失错误。
  if (group_snap == nullptr) {
    return -ENOENT;
  }

  // 创建中或清理遗留的未完成记录不能作为回滚目标。
  if (group_snap->state != cls::rbd::GROUP_SNAPSHOT_STATE_COMPLETE) {
    lderr(cct) << "group snapshot is not complete" << dendl;
    return -EINVAL;
  }

  std::vector<cls::rbd::GroupImageSpec> rollback_images;
  // 按记录顺序提取历史成员的镜像标识和池号，不把快照号用于成员比较。
  for (const auto& snap : group_snap->snaps) {
    rollback_images.emplace_back(snap.image_id, snap.pool);
  }

  std::vector<cls::rbd::GroupImageStatus> images;
  // 重新列出组内现有成员，检查创建快照后成员是否发生变化。
  r = group_image_list(group_ioctx, group_name, &images);
  // 无法完整读取当前成员时不允许开始回滚。
  if (r < 0) {
    return r;
  }

  std::vector<cls::rbd::GroupImageSpec> current_images;
  // 按列表原序构造当前成员向量。
  for (const auto& image : images) {
    // 当前只计已挂接成员，添加或移除中的过渡条目不参与比较。
    if (image.state == cls::rbd::GROUP_IMAGE_LINK_STATE_ATTACHED) {
      current_images.push_back(image.spec);
    }
  }

  // 向量比较同时要求数量、顺序和每项身份一致，任一不符都在取锁前拒绝。
  if (rollback_images != current_images) {
    lderr(cct) << "group snapshot membership does not match group membership"
               << dendl;
    return -EINVAL;
  }

  // 校验通过才打开各镜像并回滚，进度接收者直接传给每个单镜像操作。
  r = group_snap_rollback_by_record(group_ioctx, *group_snap, group_id, pctx);
  return r;
}

} // namespace api
} // namespace librbd

// 在此生成默认镜像上下文对应的组接口实例。
template class librbd::api::Group<librbd::ImageCtx>;
