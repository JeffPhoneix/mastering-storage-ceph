// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Mirror.h"
#include "include/rados/librados.hpp"
#include "include/stringify.h"
#include "common/ceph_json.h"
#include "common/Cond.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Journal.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/api/Image.h"
#include "librbd/api/Namespace.h"
#include "librbd/mirror/DemoteRequest.h"
#include "librbd/mirror/DisableRequest.h"
#include "librbd/mirror/EnableRequest.h"
#include "librbd/mirror/GetInfoRequest.h"
#include "librbd/mirror/GetStatusRequest.h"
#include "librbd/mirror/GetUuidRequest.h"
#include "librbd/mirror/PromoteRequest.h"
#include "librbd/mirror/Types.h"
#include "librbd/MirroringWatcher.h"
#include "librbd/mirror/snapshot/CreatePrimaryRequest.h"
#include "librbd/mirror/snapshot/ImageMeta.h"
#include "librbd/mirror/snapshot/UnlinkPeerRequest.h"
#include "librbd/mirror/snapshot/Utils.h"
#include <boost/algorithm/string/trim.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/scope_exit.hpp>
#include "json_spirit/json_spirit.h"

#include <algorithm>
#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Mirror: " << __func__ << ": "

namespace librbd {
namespace api {

namespace {

// 从监视器读取集群配置键，允许上层自行决定缺省值。
int get_config_key(librados::Rados& rados, const std::string& key,
                   std::string* value) {
  std::string cmd =
    "{"
      "\"prefix\": \"config-key get\", "
      "\"key\": \"" + key + "\""
    "}";

  bufferlist out_bl;

  // 命令结果放在输出缓冲区，缺键也走下方的字符串赋值路径。
  int r = rados.mon_command(std::move(cmd), {}, &out_bl, nullptr);
  // 将监视器拒绝该命令的参数错误转换为接口不受支持。
  if (r == -EINVAL) {
    return -EOPNOTSUPP;
  } else if (r < 0 && r != -ENOENT) {
    // 其他读取错误直接返回，保留调用者原有的输出值。
    return r;
  }

  // 缺键且无返回内容时输出空串并返回成功。
  *value = out_bl.to_str();
  return 0;
}

// 按值是否为空选择删除或写入配置键。
int set_config_key(librados::Rados& rados, const std::string& key,
                   const std::string& value) {
  std::string cmd;
  // 空串约定为删除，无法借此保存一个空字符串值。
  if (value.empty()) {
    cmd = "{"
            "\"prefix\": \"config-key rm\", "
            "\"key\": \"" + key + "\""
          "}";
  } else {
    // 值直接嵌入命令，嵌套的属性对象需由调用方预先转义引号。
    cmd = "{"
            "\"prefix\": \"config-key set\", "
            "\"key\": \"" + key + "\", "
            "\"val\": \"" + value + "\""
          "}";
  }
  bufferlist out_bl;

  // 等监视器返回后再判断配置修改是否被接受。
  int r = rados.mon_command(std::move(cmd), {}, &out_bl, nullptr);
  // 与读取接口统一映射不支持的命令，缺键错误留给各调用方处理。
  if (r == -EINVAL) {
    return -EOPNOTSUPP;
  } else if (r < 0) {
    return r;
  }

  return 0;
}

// 用池编号和本地对端 UUID 组成键，同池各命名空间共用连接属性。
std::string get_peer_config_key_name(int64_t pool_id,
                                     const std::string& peer_uuid) {
  return RBD_MIRROR_PEER_CONFIG_KEY_PREFIX + stringify(pool_id) + "/" +
           peer_uuid;
}

// 移除对端前先尝试清理监视器中的连接配置。
int remove_peer_config_key(librados::IoCtx& io_ctx,
                           const std::string& peer_uuid) {
  // 从当前池取数值编号，避免用站点名定位属性。
  int64_t pool_id = io_ctx.get_id();
  auto key = get_peer_config_key_name(pool_id, peer_uuid);

  librados::Rados rados(io_ctx);
  // 传空值使配置辅助函数发出删除命令。
  int r = set_config_key(rados, key, "");
  // 缺键和 EPERM 都允许继续删除对端，后者可能留下配置。
  if (r < 0 && r != -ENOENT && r != -EPERM) {
    return r;
  }
  return 0;
}

// 为引导令牌选取可供另一集群连接的监视器地址。
std::string get_mon_host(CephContext* cct) {
  std::string mon_host;
  // 优先使用上下文已知的非空地址列表。
  if (auto mon_addrs = cct->get_mon_addrs();
      mon_addrs != nullptr && !mon_addrs->empty()) {
    CachedStackStringStream css;
    // 保留地址顺序，仅在相邻地址间插入逗号。
    for (auto it = mon_addrs->begin(); it != mon_addrs->end(); ++it) {
      if (it != mon_addrs->begin()) {
        *css << ",";
      }
      *css << *it;
    }
    mon_host = css->str();
  } else {
    ldout(cct, 20) << "falling back to mon_host in conf" << dendl;
    // 上下文没有可用地址时才读取配置值。
    mon_host = cct->_conf.get_val<std::string>("mon_host");
  }
  ldout(cct, 20) << "mon_host=" << mon_host << dendl;
  return mon_host;
}

// 复用集群约定的对端账号，返回不带实体前缀的 ID 和认证密钥。
int create_bootstrap_user(CephContext* cct, librados::Rados& rados,
                          std::string* peer_client_id, std::string* cephx_key) {
  ldout(cct, 20) << dendl;

  // retrieve peer CephX user from config-key
  // 先查共享客户端 ID，避免每次生成令牌都另建账号。
  int r = get_config_key(rados, RBD_MIRROR_PEER_CLIENT_ID_CONFIG_KEY,
                         peer_client_id);
  // 无权读取时不能把未知账号当成尚未配置。
  if (r == -EACCES) {
      ldout(cct, 5) << "insufficient permissions to get peer-client-id "
                    << "config-key" << dendl;
      return r;
  } else if (r < 0 && r != -ENOENT) {
    // 其他非缺键错误也中断引导。
    lderr(cct) << "failed to retrieve peer client id key: "
               << cpp_strerror(r) << dendl;
    return r;
  } else if (r == -ENOENT || peer_client_id->empty()) {
    // 缺键通常已被转换为空串，此时先登记默认 ID。
    ldout(cct, 20) << "creating new peer-client-id config-key" << dendl;

    *peer_client_id = "rbd-mirror-peer";
    // 先写配置再申请密钥，后续认证失败不会撤销这次写入。
    r = set_config_key(rados, RBD_MIRROR_PEER_CLIENT_ID_CONFIG_KEY,
                       *peer_client_id);
    // 权限不足与其他写入错误均阻止继续创建用户。
    if (r == -EACCES) {
      ldout(cct, 5) << "insufficient permissions to update peer-client-id "
                    << "config-key" << dendl;
      return r;
    } else if (r < 0) {
      lderr(cct) << "failed to update peer client id key: "
                 << cpp_strerror(r) << dendl;
      return r;
    }
  }
  ldout(cct, 20) << "peer_client_id=" << *peer_client_id << dendl;

  // create peer client user
  // 补上客户端实体前缀，要求现有账号的权限与引导所需权限一致。
  std::string cmd =
    R"({)" \
    R"(  "prefix": "auth get-or-create",)" \
    R"(  "entity": "client.)" + *peer_client_id + R"(",)" \
    R"(  "caps": [)" \
    R"(    "mon", "profile rbd-mirror-peer",)" \
    R"(    "osd", "profile rbd"],)" \
    R"(  "format": "json")" \
    R"(})";

  bufferlist out_bl;

  // 让监视器返回匹配账号的密钥，账号不存在时尝试创建。
  r = rados.mon_command(std::move(cmd), {}, &out_bl, nullptr);
  // 此处将参数错误视作已有账号权限不匹配，向上报告冲突。
  if (r == -EINVAL) {
    ldout(cct, 5) << "caps mismatch for existing user" << dendl;
    return -EEXIST;
  } else if (r == -EACCES) {
    // 无权操作账号时保留原权限错误。
    ldout(cct, 5) << "insufficient permissions to create user" << dendl;
    return r;
  } else if (r < 0) {
    lderr(cct) << "failed to create or update RBD mirroring bootstrap user: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // extract key from response
  bool json_valid = false;
  json_spirit::mValue json_root;
  // 按认证命令返回的数组格式解析首个账号。
  if(json_spirit::read(out_bl.to_str(), json_root)) {
    try {
      auto& json_obj = json_root.get_array()[0].get_obj();
      // 只有成功取出字符串密钥才能交给令牌生成方。
      *cephx_key = json_obj["key"].get_str();
      json_valid = true;
    } catch (std::runtime_error&) {
    }
  }

  // 解析或字段类型检查失败时报告响应格式错误。
  if (!json_valid) {
    lderr(cct) << "invalid auth keyring JSON received" << dendl;
    return -EBADMSG;
  }

  return 0;
}

// 在目标池登记一个对端，重复引导时按首条记录核对站点身份。
int create_bootstrap_peer(CephContext* cct, librados::IoCtx& io_ctx,
                          mirror_peer_direction_t direction,
                          const std::string& site_name, const std::string& fsid,
                          const std::string& client_id, const std::string& key,
                          const std::string& mon_host,
                          const std::string& cluster1,
                          const std::string& cluster2) {
  ldout(cct, 20) << dendl;

  std::string peer_uuid;
  std::vector<mirror_peer_site_t> peers;
  // 先查目标池中的对端，以决定新建还是复用已有 UUID。
  int r = Mirror<>::peer_site_list(io_ctx, &peers);
  // 无法确定现有对端时停止，避免误建另一站点。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to list mirror peers: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 仅空列表走新增路径，此时写入传入的方向和客户端名。
  if (peers.empty()) {
    r = Mirror<>::peer_site_add(io_ctx, &peer_uuid, direction, site_name,
                                "client." + client_id);
    if (r < 0) {
      lderr(cct) << "failed to add " << cluster1 << " peer to "
                 << cluster2 << " " << "cluster: " << cpp_strerror(r) << dendl;
      return r;
    }
  } else if (peers[0].site_name != site_name &&
             peers[0].site_name != fsid) {
    // 首条记录既不匹配站点名也不匹配其 FSID 时拒绝导入。
    // only support a single peer
    lderr(cct) << "multiple peers are not currently supported" << dendl;
    return -EINVAL;
  } else {
    // 复用已有记录不会在这里改写方向或客户端名。
    peer_uuid = peers[0].uuid;

    // 旧记录用 FSID 标识时尝试换成站点名，改名失败仍写连接属性。
    if (peers[0].site_name != site_name) {
      r = Mirror<>::peer_site_set_name(io_ctx, peer_uuid, site_name);
      if (r < 0) {
        // non-fatal attempt to update site name
        lderr(cct) << "failed to update peer site name" << dendl;
      }
    }
  }

  // 地址与密钥另存于监视器配置，使用刚确定的本地对端 UUID。
  Mirror<>::Attributes attributes {
    {"mon_host", mon_host},
    {"key", key}};
  // 覆盖连接属性失败时保留已创建或已改名的对端记录。
  r = Mirror<>::peer_site_set_attributes(io_ctx, peer_uuid, attributes);
  if (r < 0) {
    lderr(cct) << "failed to update " << cluster1 << " cluster connection "
               << "attributes in " << cluster2 << " cluster: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 逐页收集当前命名空间的本地镜像 ID，供批量停用或清理对端。
int list_mirror_images(librados::IoCtx& io_ctx,
                       std::set<std::string>& mirror_image_ids) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  // 空游标从目录起点读取，每页上限为 1024 条记录。
  std::string last_read = "";
  int max_read = 1024;
  int r;
  do {
    std::map<std::string, std::string> mirror_images;
    // 从上页末键之后继续，目录缺失可按空页处理。
    r =  cls_client::mirror_image_list(&io_ctx, last_read, max_read,
                                       &mirror_images);
    // 读取失败时集合可能仅含先前的页，调用方须停止批处理。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "error listing mirrored image directory: "
                 << cpp_strerror(r) << dendl;
      return r;
    }
    // 目录值是全局标识，此处只需本地键来打开镜像。
    for (auto it = mirror_images.begin(); it != mirror_images.end(); ++it) {
      mirror_image_ids.insert(it->first);
    }
    // 非空页才有可用的末键，满页需再查一次才能确认结束。
    if (!mirror_images.empty()) {
      last_read = mirror_images.rbegin()->first;
    }
    r = mirror_images.size();
  } while (r == max_read);

  return 0;
}

template <typename I>
const char *pool_or_namespace(I *ictx) {
  if (!ictx->md_ctx.get_namespace().empty()) {
    return "namespace";
  } else {
    return "pool";
  }
}

// 将内部镜像记录和角色查询结果合并到调用方提供的结构中。
struct C_ImageGetInfo : public Context {
  // 借用的输出对象须存活到完成回调。
  mirror_image_info_t *mirror_image_info;
  // 在查询出错或全部字段写好后通知原调用者。
  Context *on_finish;

  // 暂存目录中的全局 ID、启停状态和复制方式。
  cls::rbd::MirrorImage mirror_image;
  // 初值是主角色，信息请求会按日志标签或快照重新判定。
  mirror::PromotionState promotion_state = mirror::PROMOTION_STATE_PRIMARY;
  // 接收主站点标识，公开结果只保留本地是否为主。
  std::string primary_mirror_uuid;

  // 保存输出和回调，使异步查询可直接写入本上下文的成员。
  C_ImageGetInfo(mirror_image_info_t *mirror_image_info, Context *on_finish)
    : mirror_image_info(mirror_image_info), on_finish(on_finish) {
  }

  // 区分无法读取信息与没有镜像记录两种结果。
  void finish(int r) override {
    // Suppress ENOENT returned by GetInfoRequest when mirroring is
    // disabled -- mirror_image.state will indicate that anyway.
    // 除缺失外的查询错误直接传递，不发布部分结果。
    if (r < 0 && r != -ENOENT) {
      on_finish->complete(r);
      return;
    }

    // 将目录状态与角色分开返回，禁用状态也可作为有效查询结果。
    mirror_image_info->global_id = mirror_image.global_image_id;
    mirror_image_info->state = static_cast<mirror_image_state_t>(
      mirror_image.state);
    // 仅明确判为主时置真，未知角色不会被当作主。
    mirror_image_info->primary = (
      promotion_state == mirror::PROMOTION_STATE_PRIMARY);

    on_finish->complete(0);
  }
};

// 在通用信息回调上补充镜像名和各站点最近报告的状态。
struct C_ImageGetGlobalStatus : public C_ImageGetInfo {
  // 复制发起查询时的名称，避免完成时再访问原名称引用。
  std::string image_name;
  // 指向调用方的完整输出，基类负责其中的信息字段。
  mirror_image_global_status_t *mirror_image_global_status;

  // 在请求完成前持有内部站点状态列表。
  cls::rbd::MirrorImageStatus mirror_image_status_internal;

  // 把嵌套信息交给基类填写，共用一个最终回调。
  C_ImageGetGlobalStatus(
      const std::string &image_name,
      mirror_image_global_status_t *mirror_image_global_status,
      Context *on_finish)
    : C_ImageGetInfo(&mirror_image_global_status->info, on_finish),
      image_name(image_name),
      mirror_image_global_status(mirror_image_global_status) {
  }

  // 先转换各站点记录，再由基类发布角色并完成回调。
  void finish(int r) override {
    // 查询失败且非缺失时不清空调用方原有列表。
    if (r < 0 && r != -ENOENT) {
      on_finish->complete(r);
      return;
    }

    mirror_image_global_status->name = image_name;
    // 清除上次查询的站点状态，按本次记录数预留空间。
    mirror_image_global_status->site_statuses.clear();
    mirror_image_global_status->site_statuses.reserve(
      mirror_image_status_internal.mirror_image_site_statuses.size());
    // 逐站保留状态、描述和在线标记，更新时间只取整秒。
    for (auto& site_status :
           mirror_image_status_internal.mirror_image_site_statuses) {
      mirror_image_global_status->site_statuses.push_back({
        site_status.mirror_uuid,
        static_cast<mirror_image_status_state_t>(site_status.state),
        site_status.description, site_status.last_update.sec(),
        site_status.up});
    }
    // 所有站点写完后才交给基类通知调用方。
    C_ImageGetInfo::finish(0);
  }
};

// 复用完整信息查询，但只向外返回复制方式。
struct C_ImageGetMode : public Context {
  // 成功时写入调用方的模式变量。
  mirror_image_mode_t *mirror_image_mode;
  // 负责报告查询错误或模式转换结果。
  Context *on_finish;

  // 从目录记录同时检查启停状态和模式。
  cls::rbd::MirrorImage mirror_image;
  // 承接信息请求计算的角色，不参与模式转换。
  mirror::PromotionState promotion_state = mirror::PROMOTION_STATE_PRIMARY;
  // 保留主站点输出空间直到信息请求完成。
  std::string primary_mirror_uuid;

  // 绑定模式输出和最终通知对象。
  C_ImageGetMode(mirror_image_mode_t *mirror_image_mode,  Context *on_finish)
    : mirror_image_mode(mirror_image_mode), on_finish(on_finish) {
  }

  // 缺失记录按禁用状态判定，不能把默认模式交给调用方。
  void finish(int r) override {
    // Suppress ENOENT returned by GetInfoRequest when mirroring is
    // disabled -- mirror_image.state will indicate that anyway.
    // 真实查询错误优先于禁用检查。
    if (r < 0 && r != -ENOENT) {
      on_finish->complete(r);
      return;
    } else if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLED) {
      // 与信息查询不同，禁用镜像没有可返回的有效复制方式。
      on_finish->complete(-EINVAL);
      return;
    }

    // 通过状态检查后才转换内部模式枚举。
    *mirror_image_mode =
      static_cast<mirror_image_mode_t>(mirror_image.mode);

    on_finish->complete(0);
  }
};

// 将模式检查和主镜像快照创建串接起来。
template <typename I>
struct C_ImageSnapshotCreate : public Context {
  // 借用已打开的镜像，后续创建请求仍需访问它。
  I *ictx;
  // 保存由公开标志转换出的内部快照选项。
  uint64_t snap_create_flags;
  // 可选输出由创建请求填写本地快照编号。
  uint64_t *snap_id;
  // 校验失败时直接完成，成功时移交给创建请求。
  Context *on_finish;

  // 用目录记录校验模式并取得快照命名所需的全局 ID。
  cls::rbd::MirrorImage mirror_image;
  // 接收角色结果，创建资格由后续请求再次判断。
  mirror::PromotionState promotion_state;
  // 接收信息查询附带的主站点标识。
  std::string primary_mirror_uuid;

  // 跨越信息查询保留创建快照所需的输入和输出。
  C_ImageSnapshotCreate(I *ictx, uint64_t snap_create_flags, uint64_t *snap_id,
                        Context *on_finish)
    : ictx(ictx), snap_create_flags(snap_create_flags), snap_id(snap_id),
      on_finish(on_finish) {
  }

  // 信息查询结束后决定能否启动第二阶段。
  void finish(int r) override {
    // 非缺失错误直接结束，缺失则由下方启用状态检查拒绝。
    if (r < 0 && r != -ENOENT) {
      on_finish->complete(r);
      return;
    }

    // 日志模式和未完全启用的快照模式均不能从该接口建快照。
    if (mirror_image.mode != cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT ||
        mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
      lderr(ictx->cct) << "snapshot based mirroring is not enabled" << dendl;
      on_finish->complete(-EINVAL);
      return;
    }

    // 不指定已知干净的基准快照，也不强制创建或忽略空发送对端列表。
    auto req = mirror::snapshot::CreatePrimaryRequest<I>::create(
      ictx, mirror_image.global_image_id, CEPH_NOSNAP, snap_create_flags, 0U,
      snap_id, on_finish);
    // 最终回调已交给创建请求，此处不能再次完成。
    req->send();
  }
};

} // anonymous namespace

// 先核对管理策略和父镜像，再按复制方式准备特性并启用本地镜像。
template <typename I>
int Mirror<I>::image_enable(I *ictx, mirror_image_mode_t mode,
                            bool relax_same_pool_parent_check) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << " mode=" << mode
                 << " relax_same_pool_parent_check="
                 << relax_same_pool_parent_check <<  dendl;

  // 刷新过期的镜像视图，失败时不能据旧父关系或特性继续。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  cls::rbd::MirrorMode mirror_mode;
  // 从元数据所在命名空间读取管理策略，读取失败原样返回。
  r = cls_client::mirror_mode_get(&ictx->md_ctx, &mirror_mode);
  if (r < 0) {
    lderr(cct) << "cannot enable mirroring: failed to retrieve mirror mode: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 禁用和仅初始化都未开放逐镜像启用操作。
  if (mirror_mode == cls::rbd::MIRROR_MODE_DISABLED ||
      mirror_mode == cls::rbd::MIRROR_MODE_INIT_ONLY) {
    lderr(cct) << "cannot enable mirroring: mirroring is not enabled on a "
               << pool_or_namespace(ictx) << dendl;
    return -EINVAL;
  }

  // 整池管理时也拒绝单独启用，批量切换会先写入逐镜像模式。
  if (mirror_mode != cls::rbd::MIRROR_MODE_IMAGE) {
    lderr(cct) << "cannot enable mirroring: " << pool_or_namespace(ictx)
               << " is not in image mirror mode" << dendl;
    return -EINVAL;
  }

  // is mirroring not enabled for the parent?
  {
    // 持共享锁稳定父指针，防止刷新替换父上下文后仍沿旧指针查询。
    std::shared_lock image_locker{ictx->image_lock};
    ImageCtx *parent = ictx->parent;
    // 无父镜像时不涉及克隆链的复制依赖。
    if (parent) {
      // 批量启用只放宽同池父检查，跨池父镜像仍须查询。
      if (parent->md_ctx.get_id() != ictx->md_ctx.get_id() ||
          !relax_same_pool_parent_check) {
        cls::rbd::MirrorImage mirror_image_internal;
        // 在父镜像自己的元数据上下文中按本地 ID 查记录。
        r = cls_client::mirror_image_get(&(parent->md_ctx), parent->id,
                                         &mirror_image_internal);
        // 这里只拦截明确缺失，未检查父记录状态，也未在此返回其他查询错误。
        if (r == -ENOENT) {
          lderr(cct) << "mirroring is not enabled for the parent" << dendl;
          return -EINVAL;
        }
      }
    }
  }

  // 只有日志复制且尚未开启日志特性时才需要修改特性集。
  if (mode == RBD_MIRROR_IMAGE_MODE_JOURNAL &&
      !ictx->test_features(RBD_FEATURE_JOURNALING)) {
    uint64_t features = RBD_FEATURE_JOURNALING;
    // 日志依赖独占锁，将缺失的依赖并入同一次更新。
    if (!ictx->test_features(RBD_FEATURE_EXCLUSIVE_LOCK)) {
      features |= RBD_FEATURE_EXCLUSIVE_LOCK;
    }
    // 先完成特性更新，失败时不发启用请求。
    r = ictx->operations->update_features(features, true);
    if (r < 0) {
      lderr(cct) << "cannot enable journaling: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  C_SaferCond ctx;
  // 空的非主全局 ID 表示从本地发起启用，且不假设镜像内容干净。
  auto req = mirror::EnableRequest<ImageCtx>::create(
    ictx, static_cast<cls::rbd::MirrorImageMode>(mode), "", false, &ctx);
  req->send();

  // 等待启用请求最终结果，失败不会在此撤销先前增加的特性。
  r = ctx.wait();
  if (r < 0) {
    lderr(cct) << "cannot enable mirroring: " << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 将记录标为停用中，排除克隆依赖后再清理复制状态。
template <typename I>
int Mirror<I>::image_disable(I *ictx, bool force) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  // 先更新可能过期的快照和特性视图，刷新失败则不改目录。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  cls::rbd::MirrorMode mirror_mode;
  // 读取当前命名空间的管理模式，失败时无法确定能否单独停用。
  r = cls_client::mirror_mode_get(&ictx->md_ctx, &mirror_mode);
  if (r < 0) {
    lderr(cct) << "cannot disable mirroring: failed to retrieve pool "
      "mirroring mode: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 只有逐镜像模式允许走此路径，强制选项也不跳过此检查。
  if (mirror_mode != cls::rbd::MIRROR_MODE_IMAGE) {
    lderr(cct) << "cannot disable mirroring in the current pool mirroring "
      "mode" << dendl;
    return -EINVAL;
  }

  // is mirroring  enabled for the image?
  cls::rbd::MirrorImage mirror_image_internal;
  // 读取已有记录以保留全局标识和模式，供停用与出错恢复使用。
  r = cls_client::mirror_image_get(&ictx->md_ctx, ictx->id,
                                   &mirror_image_internal);
  // 记录已不存在即达到停用目的，重复调用成功。
  if (r == -ENOENT) {
    // mirroring is not enabled for this image
    ldout(cct, 20) << "ignoring disable command: mirroring is not enabled for "
                   << "this image" << dendl;
    return 0;
  } else if (r == -EOPNOTSUPP) {
    // 服务端不支持查询时保留错误，不能据此推断镜像已经停用。
    ldout(cct, 5) << "mirroring not supported by OSD" << dendl;
    return r;
  } else if (r < 0) {
    // 其他读取错误同样阻止修改记录。
    lderr(cct) << "failed to retrieve mirror image metadata: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 在检查子镜像之前先对外标记停用中。
  mirror_image_internal.state = cls::rbd::MIRROR_IMAGE_STATE_DISABLING;
  r = cls_client::mirror_image_set(&ictx->md_ctx, ictx->id,
                                   mirror_image_internal);
  // 写入失败时尚未安装退出清理，直接返回写错误。
  if (r < 0) {
    lderr(cct) << "cannot disable mirroring: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 后续失败路径显式置位，退出时才尝试恢复可见状态。
  bool rollback = false;
  BOOST_SCOPE_EXIT_ALL(ictx, &mirror_image_internal, &rollback) {
    // 该清理对象先于下方共享锁构造，提前返回时共享锁先释放。
    if (rollback) {
      // restore the mask bit for treating the non-primary feature as read-only
      // 独占修改只读掩码，恢复刷新时对非主特性的检查。
      ictx->image_lock.lock();
      ictx->read_only_mask |= IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
      ictx->image_lock.unlock();

      // 解锁后标记镜像需要更新，让下次刷新重新计算只读状态。
      ictx->state->handle_update_notification();

      // attempt to restore the image state
      CephContext *cct = ictx->cct;
      // 尝试写回已启用状态，不重建此前可能已删除的元数据。
      mirror_image_internal.state = cls::rbd::MIRROR_IMAGE_STATE_ENABLED;
      int r = cls_client::mirror_image_set(&ictx->md_ctx, ictx->id,
                                           mirror_image_internal);
      // 恢复失败只记录，调用者仍收到触发回退的原始错误。
      if (r < 0) {
        lderr(cct) << "failed to re-enable image mirroring: "
                   << cpp_strerror(r) << dendl;
      }
    }
  };

  // 共享锁稳定快照表，防止刷新或快照变更使遍历失效。
  std::shared_lock image_locker{ictx->image_lock};
  // 逐个快照构造包含池、命名空间和快照 ID 的父规格。
  for (const auto& info : ictx->snap_info) {
    cls::rbd::ParentImageSpec parent_spec{ictx->md_ctx.get_id(),
                                          ictx->md_ctx.get_namespace(),
                                          ictx->id, info.first};
    std::vector<librbd::linked_image_spec_t> child_images;
    // 列出从该快照克隆的子镜像，无法确认依赖时触发回退。
    r = Image<I>::list_children(ictx, parent_spec, &child_images);
    if (r < 0) {
      rollback = true;
      return r;
    }

    // 没有子镜像的快照不需要打开额外的池上下文。
    if (child_images.empty()) {
      continue;
    }

    librados::IoCtx child_io_ctx;
    // 负值表示本轮还没有可复用的子池上下文。
    int64_t child_pool_id = -1;
    // 逐个核实子镜像是否仍有复制记录。
    for (auto &child_image : child_images){
      std::string pool = child_image.pool_name;
      // 仅连续位于同池同命名空间的子镜像可复用上下文。
      if (child_pool_id == -1 ||
          child_pool_id != child_image.pool_id ||
          child_io_ctx.get_namespace() != child_image.pool_namespace) {
        // 切换到子镜像实际所在的目录，创建失败也要恢复父记录。
        r = util::create_ioctx(ictx->md_ctx, "child image",
                               child_image.pool_id,
                               child_image.pool_namespace,
                               &child_io_ctx);
        if (r < 0) {
          rollback = true;
          return r;
        }

        // 仅在打开成功后缓存池编号。
        child_pool_id = child_image.pool_id;
      }

      cls::rbd::MirrorImage child_mirror_image_internal;
      // 用子镜像本地 ID 查询其复制登记。
      r = cls_client::mirror_image_get(&child_io_ctx, child_image.image_id,
                                       &child_mirror_image_internal);
      // 只有明确缺失才放行，查到记录或其他读取错误均按忙返回。
      if (r != -ENOENT) {
        rollback = true;
        lderr(cct) << "mirroring is enabled on one or more children "
                   << dendl;
        return -EBUSY;
      }
    }
  }
  // 离开快照遍历后释放共享锁，后续修改掩码需要独占访问。
  image_locker.unlock();

  // 快照模式还要清理按池镜像 UUID 保存的重同步标记。
  if (mirror_image_internal.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    // don't let the non-primary feature bit prevent image updates
    // 独占清除非主只读检查位，保留其他只读原因。
    ictx->image_lock.lock();
    ictx->read_only_mask &= ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
    ictx->image_lock.unlock();

    // 解锁后刷新以应用新掩码，失败则经退出清理恢复。
    r = ictx->state->refresh();
    if (r < 0) {
      rollback = true;
      return r;
    }

    // remove any snapshot-based mirroring image-meta from image
    std::string mirror_uuid;
    // 先取得本地 UUID，无法构造元数据键时停止停用。
    r = uuid_get(ictx->md_ctx, &mirror_uuid);
    if (r < 0) {
      rollback = true;
      return r;
    }

    // 从镜像头移除该站点使用的快照复制元数据。
    r = ictx->operations->metadata_remove(
      mirror::snapshot::util::get_image_meta_key(mirror_uuid));
    // 缺键可继续，其他删除错误会触发回退。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "cannot remove snapshot image-meta key: " << cpp_strerror(r)
                 << dendl;
      rollback = true;
      return r;
    }
  }

  C_SaferCond ctx;
  // 将强制选项传给停用请求，并要求最终删除镜像登记。
  auto req = mirror::DisableRequest<ImageCtx>::create(ictx, force, true,
                                                      &ctx);
  req->send();

  // 等待请求收尾，失败时仍尝试恢复掩码和目录状态。
  r = ctx.wait();
  if (r < 0) {
    lderr(cct) << "cannot disable mirroring: " << cpp_strerror(r) << dendl;
    rollback = true;
    return r;
  }

  // 仅日志模式在停用成功后尝试关闭日志特性。
  if (mirror_image_internal.mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
    r = ictx->operations->update_features(RBD_FEATURE_JOURNALING, false);
    // 特性清理失败不撤销已经成功的停用，也不改变返回值。
    if (r < 0) {
      lderr(cct) << "cannot disable journaling: " << cpp_strerror(r) << dendl;
      // not fatal
    }
  }

  return 0;
}

// 通过同步等待复用异步晋升的刷新和收尾路径。
template <typename I>
int Mirror<I>::image_promote(I *ictx, bool force) {
  CephContext *cct = ictx->cct;

  C_SaferCond ctx;
  // 将等待对象交给异步入口，直到掩码恢复后才取得结果。
  Mirror<I>::image_promote(ictx, force, &ctx);
  int r = ctx.wait();
  // 直接传播刷新或晋升错误。
  if (r < 0) {
    lderr(cct) << "failed to promote image" << dendl;
    return r;
  }

  return 0;
}

// 晋升前暂时允许更新非主镜像，结束时恢复正常只读判断。
template <typename I>
void Mirror<I>::image_promote(I *ictx, bool force, Context *on_finish) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << ", "
                 << "force=" << force << dendl;

  // don't let the non-primary feature bit prevent image updates
  // 独占修改掩码的一个位，随后解锁以便异步刷新应用新设置。
  ictx->image_lock.lock();
  ictx->read_only_mask &= ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
  ictx->image_lock.unlock();

  // 刷新失败和晋升完成共用这个回调。
  auto on_promote = new LambdaContext([ictx, on_finish](int r) {
      // 独占恢复非主检查位，避免覆盖其他只读掩码位。
      ictx->image_lock.lock();
      ictx->read_only_mask |= IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
      ictx->image_lock.unlock();

      // 解锁后标记状态需更新，再将原结果交给调用者。
      ictx->state->handle_update_notification();
      on_finish->complete(r);
    });

  // 等刷新重新计算只读状态后才允许进入角色切换。
  auto on_refresh = new LambdaContext([ictx, force, on_promote](int r) {
      // 刷新出错也要走恢复掩码的路径。
      if (r < 0) {
        lderr(ictx->cct) << "refresh failed: " << cpp_strerror(r) << dendl;
        on_promote->complete(r);
        return;
      }

      // 明确为非主且未指定强制晋升时，请求会返回忙，已是主则拒绝重复晋升。
      auto req = mirror::PromoteRequest<>::create(*ictx, force, on_promote);
      req->send();
    });
  // 发起刷新后由回调链负责完成，当前函数不等待。
  ictx->state->refresh(on_refresh);
}

// 同步等待本地镜像退出主角色。
template <typename I>
int Mirror<I>::image_demote(I *ictx) {
  CephContext *cct = ictx->cct;

  C_SaferCond ctx;
  // 复用异步降级，等待其清理回调报告结果。
  Mirror<I>::image_demote(ictx, &ctx);
  int r = ctx.wait();
  // 刷新或角色切换失败时保留具体错误。
  if (r < 0) {
    lderr(cct) << "failed to demote image" << dendl;
    return r;
  }

  return 0;
}

// 串接刷新、降级和恢复只读检查三个阶段。
template <typename I>
void Mirror<I>::image_demote(I *ictx, Context *on_finish) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  // 统一收尾使刷新失败时也能重新启用非主保护。
  auto on_cleanup = new LambdaContext([ictx, on_finish](int r) {
      // 在镜像锁内恢复掩码位，再释放锁通知状态变化。
      ictx->image_lock.lock();
      ictx->read_only_mask |= IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
      ictx->image_lock.unlock();

      // 标记下次刷新需重算只读状态后才允许调用者继续。
      ictx->state->handle_update_notification();

      on_finish->complete(r);
    });
  auto on_refresh = new LambdaContext([ictx, on_cleanup](int r) {
      // 刷新失败不发送降级请求，直接转入清理。
      if (r < 0) {
        lderr(ictx->cct) << "refresh failed: " << cpp_strerror(r) << dendl;
        on_cleanup->complete(r);
        return;
      }

      // 将降级请求的最终结果接到同一清理回调。
      auto req = mirror::DemoteRequest<>::create(*ictx, on_cleanup);
      req->send();
    });

  // ensure we can create a snapshot after setting the non-primary
  // feature bit
  // 独占关闭非主只读检查，使设置非主特性后仍能创建降级快照。
  ictx->image_lock.lock();
  ictx->read_only_mask &= ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY;
  ictx->image_lock.unlock();

  // 释放镜像锁后启动刷新，等待通过回调完成。
  ictx->state->refresh(on_refresh);
}

// 向本地非主副本登记重同步意图，重建由后台重放器接手。
template <typename I>
int Mirror<I>::image_resync(I *ictx) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  // 刷新失败时不根据过期的本地视图发起重同步。
  int r = ictx->state->refresh_if_required();
  if (r < 0) {
    return r;
  }

  cls::rbd::MirrorImage mirror_image;
  mirror::PromotionState promotion_state;
  std::string primary_mirror_uuid;
  C_SaferCond get_info_ctx;
  // 同时查询复制方式、启用状态和角色，决定是否允许重建本地副本。
  auto req = mirror::GetInfoRequest<I>::create(*ictx, &mirror_image,
                                               &promotion_state,
                                               &primary_mirror_uuid,
                                               &get_info_ctx);
  req->send();

  // 等到请求填好栈上结果再判断，缺失记录交给状态检查。
  r = get_info_ctx.wait();
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirroring state, cannot resync: "
               << cpp_strerror(r) << dendl;
    return r;
  } else if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    // 未启用或处于切换过程的记录均不能接受重同步。
    lderr(cct) << "mirroring is not enabled, cannot resync" << dendl;
    return -EINVAL;
  } else if (promotion_state == mirror::PROMOTION_STATE_PRIMARY) {
    // 明确为主时拒绝重建，避免把当前主镜像作为待替换副本。
    lderr(cct) << "image is primary, cannot resync to itself" << dendl;
    return -EINVAL;
  }

  // 日志复制使用镜像日志的客户端元数据传递请求。
  if (mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL) {
    // flag the journal indicating that we want to rebuild the local image
    // 等待日志客户端写入重同步标记，后台准备重放时会检查该标记。
    r = Journal<I>::request_resync(ictx);
    if (r < 0) {
      lderr(cct) << "failed to request resync: " << cpp_strerror(r) << dendl;
      return r;
    }
  } else if (mirror_image.mode == cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
    // 快照复制使用镜像头中按本地 UUID 区分的元数据。
    std::string mirror_uuid;
    // 无法确定本地 UUID 时不能选择待写入的键。
    r = uuid_get(ictx->md_ctx, &mirror_uuid);
    if (r < 0) {
      return r;
    }

    // 用同一镜像和站点标识完成读取与保存。
    mirror::snapshot::ImageMeta image_meta(ictx, mirror_uuid);

    C_SaferCond load_meta_ctx;
    // 等待异步加载结束再改动栈上的元数据对象。
    image_meta.load(&load_meta_ctx);
    r = load_meta_ctx.wait();
    // 尚无元数据可从默认值开始，其他读取或解析错误不可覆盖。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "failed to load mirror image-meta: " << cpp_strerror(r)
                 << dendl;
      return r;
    }

    // 后台快照重放器还会检查远端是否为主，此标记不改变已复制对象编号。
    image_meta.resync_requested = true;

    C_SaferCond save_meta_ctx;
    // 保存会先写镜像头，再通知观察者，等待两阶段的最终结果。
    image_meta.save(&save_meta_ctx);
    r = save_meta_ctx.wait();
    // 通知失败也会返回错误，此时请求位可能已经写入。
    if (r < 0) {
      lderr(cct) << "failed to request resync: " << cpp_strerror(r) << dendl;
      return r;
    }
  } else {
    // 未知复制方式没有约定的请求存储位置。
    lderr(cct) << "unknown mirror mode" << dendl;
    return -EINVAL;
  }

  // 成功只表示请求已登记，后台是否完成重建需另查。
  return 0;
}

// 使用已打开的镜像查询信息，必要时先刷新本地视图。
template <typename I>
void Mirror<I>::image_get_info(I *ictx, mirror_image_info_t *mirror_image_info,
                               Context *on_finish) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  auto on_refresh = new LambdaContext(
    [ictx, mirror_image_info, on_finish](int r) {
      // 刷新失败直接完成外层回调，不再发起信息查询。
      if (r < 0) {
        lderr(ictx->cct) << "refresh failed: " << cpp_strerror(r) << dendl;
        on_finish->complete(r);
        return;
      }

      // 由回调对象持有内部结果，直到请求结束再转换到公开结构。
      auto ctx = new C_ImageGetInfo(mirror_image_info, on_finish);
      // 请求按复制方式从日志标签或快照推断角色。
      auto req = mirror::GetInfoRequest<I>::create(*ictx, &ctx->mirror_image,
                                                   &ctx->promotion_state,
                                                   &ctx->primary_mirror_uuid,
                                                   ctx);
      req->send();
    });

  // 视图过期时异步刷新，否则直接进入相同的查询回调。
  if (ictx->state->is_refresh_required()) {
    ictx->state->refresh(on_refresh);
  } else {
    on_refresh->complete(0);
  }
}

// 把已打开镜像的信息回调转换为同步返回值。
template <typename I>
int Mirror<I>::image_get_info(I *ictx, mirror_image_info_t *mirror_image_info) {
  C_SaferCond ctx;
  // 等待转换后的公开信息就绪，查询错误原样传给调用方。
  image_get_info(ictx, mirror_image_info, &ctx);

  int r = ctx.wait();
  if (r < 0) {
    return r;
  }
  return 0;
}

// 在没有已打开镜像上下文时按目录 ID 发起信息查询。
template <typename I>
void Mirror<I>::image_get_info(librados::IoCtx& io_ctx,
                               asio::ContextWQ *op_work_queue,
                               const std::string &image_id,
                               mirror_image_info_t *mirror_image_info,
                               Context *on_finish) {
  auto cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "pool_id=" << io_ctx.get_id() << ", image_id=" << image_id
                 << dendl;

  // 复用相同的结果转换，保持缺失记录的返回语义一致。
  auto ctx = new C_ImageGetInfo(mirror_image_info, on_finish);
  // 将元数据上下文和工作队列交给按 ID 查询的请求。
  auto req = mirror::GetInfoRequest<I>::create(io_ctx, op_work_queue, image_id,
                                               &ctx->mirror_image,
                                               &ctx->promotion_state,
                                               &ctx->primary_mirror_uuid, ctx);
  req->send();
}

// 为批量列举提供按本地 ID 同步取角色的入口。
template <typename I>
int Mirror<I>::image_get_info(librados::IoCtx& io_ctx,
                              asio::ContextWQ *op_work_queue,
                              const std::string &image_id,
                              mirror_image_info_t *mirror_image_info) {
  C_SaferCond ctx;
  // 等待单个镜像完成查询，返回后调用方才能复用输出空间。
  image_get_info(io_ctx, op_work_queue, image_id, mirror_image_info, &ctx);

  int r = ctx.wait();
  if (r < 0) {
    return r;
  }
  return 0;
}

// 通过信息请求读取目录中的复制方式。
template <typename I>
void Mirror<I>::image_get_mode(I *ictx, mirror_image_mode_t *mode,
                               Context *on_finish) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  // 专用回调负责拒绝禁用记录，避免输出无效模式。
  auto ctx = new C_ImageGetMode(mode, on_finish);
  // 传入完整信息请求所需的角色和主站点暂存区。
  auto req = mirror::GetInfoRequest<I>::create(*ictx, &ctx->mirror_image,
                                               &ctx->promotion_state,
                                               &ctx->primary_mirror_uuid, ctx);
  req->send();
}

// 同步取得单镜像的日志或快照模式。
template <typename I>
int Mirror<I>::image_get_mode(I *ictx, mirror_image_mode_t *mode) {
  C_SaferCond ctx;
  // 等待模式回调，禁用状态也会作为错误返回。
  image_get_mode(ictx, mode, &ctx);

  int r = ctx.wait();
  if (r < 0) {
    return r;
  }
  return 0;
}

// 按已打开镜像查询角色及各站点最近一次报告的状态。
template <typename I>
void Mirror<I>::image_get_global_status(I *ictx,
                                        mirror_image_global_status_t *status,
                                        Context *on_finish) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  // 先保存镜像名，异步完成时与内部状态一起转换。
  auto ctx = new C_ImageGetGlobalStatus(ictx->name, status, on_finish);
  // 请求先查镜像信息，仅对已启用的镜像按全局 ID 取站点状态。
  auto req = mirror::GetStatusRequest<I>::create(
    *ictx, &ctx->mirror_image_status_internal, &ctx->mirror_image,
    &ctx->promotion_state, ctx);
  req->send();
}

// 同步等待站点列表与镜像信息均转换完成。
template <typename I>
int Mirror<I>::image_get_global_status(I *ictx,
                                       mirror_image_global_status_t *status) {
  C_SaferCond ctx;
  // 由全局状态回调唤醒等待者并返回查询结果。
  image_get_global_status(ictx, status, &ctx);

  int r = ctx.wait();
  if (r < 0) {
    return r;
  }
  return 0;
}

// 从本地镜像 ID 找到全局 ID，再定位负责该镜像的实例。
template <typename I>
int Mirror<I>::image_get_instance_id(I *ictx, std::string *instance_id) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  cls::rbd::MirrorImage mirror_image;
  // 先查本地目录，实例记录按跨站点全局 ID 寻址。
  int r = cls_client::mirror_image_get(&ictx->md_ctx, ictx->id, &mirror_image);
  // 缺失由后续启用检查处理，其他读取失败直接返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirroring state: " << cpp_strerror(r)
               << dendl;
    return r;
  } else if (mirror_image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    // 尚未启用的镜像不能用来查询负责实例。
    lderr(cct) << "mirroring is not currently enabled" << dendl;
    return -EINVAL;
  }

  entity_inst_t instance;
  // 服务端结合状态记录和观察者判断实例是否仍然有效。
  r = cls_client::mirror_image_instance_get(&ictx->md_ctx,
                                            mirror_image.global_image_id,
                                            &instance);
  if (r < 0) {
    // 缺失或过期仅省略错误日志，错误码仍传给调用方。
    if (r != -ENOENT && r != -ESTALE) {
      lderr(cct) << "failed to get mirror image instance: " << cpp_strerror(r)
                 << dendl;
    }
    return r;
  }

  // 只公开实体名中的数字编号，不包含地址。
  *instance_id = stringify(instance.name.num());
  return 0;
}

// 从集群配置解析站点名，缺省身份使用集群 FSID。
template <typename I>
int Mirror<I>::site_name_get(librados::Rados& rados, std::string* name) {
  CephContext *cct = reinterpret_cast<CephContext *>(rados.cct());
  ldout(cct, 20) << dendl;

  // 查询监视器中的集群级站点名，与池的镜像 UUID 分开管理。
  int r = get_config_key(rados, RBD_MIRROR_SITE_NAME_CONFIG_KEY, name);
  // 不支持配置键时直接返回，不走空名称回退。
  if (r == -EOPNOTSUPP) {
    return r;
  } else if (r == -ENOENT || name->empty()) {
    // 空输出判断先于其余错误判断，输出为空也会尝试读取 FSID。
    // default to the cluster fsid
    // 回退后调用者收到的是查询 FSID 的结果。
    r = rados.cluster_fsid(name);
    if (r < 0) {
      lderr(cct) << "failed to retrieve cluster fsid: " << cpp_strerror(r)
                 << dendl;
    }
    return r;
  } else if (r < 0) {
    // 只有未进入回退分支的读取错误才在这里返回。
    lderr(cct) << "failed to retrieve site name: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  return 0;
}

// 设置站点配置，删除不存在的键也视作成功。
template <typename I>
int Mirror<I>::site_name_set(librados::Rados& rados, const std::string& name) {
  CephContext *cct = reinterpret_cast<CephContext *>(rados.cct());

  // 去除首尾空白只作用于副本，实际写入仍使用原始参数。
  std::string site_name{name};
  boost::algorithm::trim(site_name);
  ldout(cct, 20) << "site_name=" << site_name << dendl;

  // 原始名称为空串时删除站点键，下次查询将使用缺省值。
  int r = set_config_key(rados, RBD_MIRROR_SITE_NAME_CONFIG_KEY, name);
  // 命令不受支持时保留该错误，仅容忍键不存在。
  if (r == -EOPNOTSUPP) {
    return r;
  } else if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to update site name: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  return 0;
}

// 读取命名空间的管理模式并校验公开接口可识别的取值。
template <typename I>
int Mirror<I>::mode_get(librados::IoCtx& io_ctx,
                        rbd_mirror_mode_t *mirror_mode) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  cls::rbd::MirrorMode mirror_mode_internal;
  // 对象类客户端将缺失的目录视作禁用，其他读取错误不写调用方输出。
  int r = cls_client::mirror_mode_get(&io_ctx, &mirror_mode_internal);
  if (r < 0) {
    lderr(cct) << "failed to retrieve mirror mode: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 只放行禁用、逐镜像、整池和仅初始化四种模式。
  switch (mirror_mode_internal) {
  case cls::rbd::MIRROR_MODE_DISABLED:
  case cls::rbd::MIRROR_MODE_IMAGE:
  case cls::rbd::MIRROR_MODE_POOL:
  case cls::rbd::MIRROR_MODE_INIT_ONLY:
    *mirror_mode = static_cast<rbd_mirror_mode_t>(mirror_mode_internal);
    break;
  default:
    // 遇到未识别的服务端取值时拒绝直接转换。
    lderr(cct) << "unknown mirror mode ("
               << static_cast<uint32_t>(mirror_mode_internal) << ")"
               << dendl;
    return -EINVAL;
  }
  return 0;
}

// 经逐镜像模式完成策略切换，中途出错不会整体回滚。
template <typename I>
int Mirror<I>::mode_set(librados::IoCtx& io_ctx,
                        rbd_mirror_mode_t mirror_mode) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  cls::rbd::MirrorMode next_mirror_mode;
  // 在写入任何配置前校验目标模式并转换为服务端枚举。
  switch (mirror_mode) {
  case RBD_MIRROR_MODE_DISABLED:
  case RBD_MIRROR_MODE_IMAGE:
  case RBD_MIRROR_MODE_POOL:
  case RBD_MIRROR_MODE_INIT_ONLY:
    next_mirror_mode = static_cast<cls::rbd::MirrorMode>(mirror_mode);
    break;
  default:
    // 未知目标值不能进入模式切换流程。
    lderr(cct) << "unknown mirror mode ("
               << static_cast<uint32_t>(mirror_mode) << ")" << dendl;
    return -EINVAL;
  }

  // 仅初始化只允许用于池的默认命名空间。
  if (next_mirror_mode == cls::rbd::MIRROR_MODE_INIT_ONLY &&
      !io_ctx.get_namespace().empty()) {
    lderr(cct) << "init-only mode cannot be set on a namespace" << dendl;
    return -EINVAL;
  }

  int r;
  // 完全禁用前先确认没有已登记的对端。
  if (next_mirror_mode == cls::rbd::MIRROR_MODE_DISABLED) {
    // fail early if pool still has peers registered and attempting to disable
    std::vector<cls::rbd::MirrorPeer> mirror_peers;
    // 查询当前上下文的对端列表，目录缺失按没有对端处理。
    r = cls_client::mirror_peer_list(&io_ctx, &mirror_peers);
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "failed to list peers: " << cpp_strerror(r) << dendl;
      // 无法查清对端时停止，避免先改变池模式。
      return r;
    } else if (!mirror_peers.empty()) {
      lderr(cct) << "mirror peers still registered" << dendl;
      // 尚有对端时要求先移除，返回忙而不进入批量停用。
      return -EBUSY;
    }
  }

  cls::rbd::MirrorMode current_mirror_mode;
  // 保留切换前的模式，后面据此区分手动管理与批量管理。
  r = cls_client::mirror_mode_get(&io_ctx, &current_mirror_mode);
  if (r < 0) {
    lderr(cct) << "failed to retrieve mirror mode: " << cpp_strerror(r)
               << dendl;
    return r;
  }
  // 原模式等于目标时无需重写 UUID 或通知观察者。
  if (current_mirror_mode == next_mirror_mode) {
    return 0; // Nothing more to be done
  } else if (current_mirror_mode == cls::rbd::MIRROR_MODE_DISABLED) {
    // 从禁用状态启用时先生成新的镜像 UUID。
    uuid_d uuid_gen;
    uuid_gen.generate_random();
    // 写入失败就停止，后续设置模式失败也不会在此撤销 UUID。
    r = cls_client::mirror_uuid_set(&io_ctx, uuid_gen.to_string());
    if (r < 0) {
      lderr(cct) << "failed to allocate mirroring uuid: " << cpp_strerror(r)
                 << dendl;
      return r;
    }
  }

  // 逐镜像启停要求目录处于 IMAGE 模式，其他起点先切换到该模式。
  if (current_mirror_mode != cls::rbd::MIRROR_MODE_IMAGE) {
    r = cls_client::mirror_mode_set(&io_ctx, cls::rbd::MIRROR_MODE_IMAGE);
    // 中间模式写入失败时不能继续对单个镜像操作。
    if (r < 0) {
      lderr(cct) << "failed to set mirror mode to image: "
                 << cpp_strerror(r) << dendl;
      return r;
    }

    // 写成功后通知观察者，中间状态可能在最终模式之前被看到。
    r = MirroringWatcher<>::notify_mode_updated(io_ctx,
                                                cls::rbd::MIRROR_MODE_IMAGE);
    // 通知失败仅记录，不撤销已写入的模式。
    if (r < 0) {
      lderr(cct) << "failed to send update notification: " << cpp_strerror(r)
                 << dendl;
    }
  }

  // 目标就是逐镜像模式时保留现有镜像登记并结束。
  if (next_mirror_mode == cls::rbd::MIRROR_MODE_IMAGE) {
    return 0;
  }

  // 切到整池模式时先为已有且支持日志的镜像启用复制。
  if (next_mirror_mode == cls::rbd::MIRROR_MODE_POOL) {
    std::map<std::string, std::string> images;
    // 读取第二版镜像目录，以名称定位错误、以 ID 访问镜像头。
    r = Image<I>::list_images_v2(io_ctx, &images);
    if (r < 0) {
      lderr(cct) << "failed listing images: " << cpp_strerror(r) << dendl;
      return r;
    }

    // 逐个检查特性，避免打开无需纳入日志复制的镜像。
    for (const auto& img_pair : images) {
      uint64_t features;
      uint64_t incompatible_features;
      // 从镜像头读取特性，任一读取失败即停止本次批量切换。
      r = cls_client::get_features(&io_ctx, util::header_name(img_pair.second),
                                   true, &features, &incompatible_features);
      if (r < 0) {
        lderr(cct) << "error getting features for image " << img_pair.first
                   << ": " << cpp_strerror(r) << dendl;
        return r;
      }

      // Enable only journal based mirroring

      // 仅已有日志特性的镜像入选，不为其他镜像自动补开日志。
      if ((features & RBD_FEATURE_JOURNALING) != 0) {
        // 按本地 ID 创建可写上下文，打开失败时不发启用请求。
        I *img_ctx = I::create("", img_pair.second, nullptr, io_ctx, false);
        r = img_ctx->state->open(0);
        if (r < 0) {
          lderr(cct) << "error opening image "<< img_pair.first << ": "
                     << cpp_strerror(r) << dendl;
          return r;
        }

        // 放宽同池父检查，使本轮不依赖目录中父子镜像的先后顺序。
        r = image_enable(img_ctx, RBD_MIRROR_IMAGE_MODE_JOURNAL, true);
        // 启用失败也要关闭镜像，优先向上报告启用错误。
        int close_r = img_ctx->state->close();
        if (r < 0) {
          lderr(cct) << "error enabling mirroring for image "
                     << img_pair.first << ": " << cpp_strerror(r) << dendl;
          return r;
        } else if (close_r < 0) {
          // 启用成功后仍需检查关闭结果，失败则不写最终池模式。
          lderr(cct) << "failed to close image " << img_pair.first << ": "
                     << cpp_strerror(close_r) << dendl;
          return close_r;
        }
      }
    }
  } else if (next_mirror_mode == cls::rbd::MIRROR_MODE_DISABLED ||
             next_mirror_mode == cls::rbd::MIRROR_MODE_INIT_ONLY) {
    // 禁用和仅初始化都要排除仍然启用的镜像，每轮重新读取目录。
    while (true) {
      // 只有本轮遇忙后又成功停用其他镜像才值得重试。
      bool retry_busy = false;
      // 单独记住本轮是否遇忙，避免没有进展时无限循环。
      bool pending_busy = false;

      std::set<std::string> image_ids;
      // 重新枚举可跳过上一轮已删除的记录，列举失败则退出。
      r = list_mirror_images(io_ctx, image_ids);
      if (r < 0) {
        lderr(cct) << "failed listing images: " << cpp_strerror(r) << dendl;
        return r;
      }

      // 按切换前的策略决定仅核验记录还是主动停用。
      for (const auto& img_id : image_ids) {
        // 原先逐镜像管理的记录由用户显式停用，此处只检查。
        if (current_mirror_mode == cls::rbd::MIRROR_MODE_IMAGE) {
          cls::rbd::MirrorImage mirror_image;
          // 列举后记录可能消失，缺失可以继续，其他查询错误中止。
          r = cls_client::mirror_image_get(&io_ctx, img_id, &mirror_image);
          if (r < 0 && r != -ENOENT) {
            lderr(cct) << "failed to retrieve mirroring state for image id "
                       << img_id << ": " << cpp_strerror(r) << dendl;
            return r;
          }
          // 仍有明确启用的记录时拒绝切走，不擅自停用。
          if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
            lderr(cct) << "failed to disable mirror mode: there are still "
                       << "images with mirroring enabled" << dendl;
            return -EINVAL;
          }
        } else {
          // 其他起点按 ID 打开镜像逐个停用，打开失败直接退出。
          I *img_ctx = I::create("", img_id, nullptr, io_ctx, false);
          r = img_ctx->state->open(0);
          if (r < 0) {
            lderr(cct) << "error opening image id "<< img_id << ": "
                       << cpp_strerror(r) << dendl;
            return r;
          }

          // 不强制停用非主镜像，允许依赖检查报告忙。
          r = image_disable(img_ctx, false);
          // 无论停用结果如何先关闭，随后优先判断停用结果。
          int close_r = img_ctx->state->close();
          // 遇忙先继续扫描，后面的子镜像可能解除当前依赖。
          if (r == -EBUSY) {
            pending_busy = true;
          } else if (r < 0) {
            // 非忙错误不参加下一轮重试。
            lderr(cct) << "error disabling mirroring for image id " << img_id
                       << cpp_strerror(r) << dendl;
            return r;
          } else if (close_r < 0) {
            // 停用成功但关闭失败也会中断整个切换。
            lderr(cct) << "failed to close image id " << img_id << ": "
                       << cpp_strerror(close_r) << dendl;
            return close_r;
          } else if (pending_busy) {
            // at least one mirrored image was successfully disabled, so we can
            // retry any failures caused by busy parent/child relationships
            // 只有成功发生在遇忙之后才会置位，先成功后遇忙并不足够。
            retry_busy = true;
          }
        }
      }

      // 本轮遇忙后再无成功项，返回忙并保留已经完成的变更。
      if (!retry_busy && pending_busy) {
        lderr(cct) << "error disabling mirroring for one or more images"
                   << dendl;
        return -EBUSY;
      } else if (!retry_busy) {
        // 没有待重试的依赖才退出扫描并写最终模式。
        break;
      }
    }
  }

  // 逐镜像阶段结束后提交目标模式，失败时之前的更改仍然存在。
  r = cls_client::mirror_mode_set(&io_ctx, next_mirror_mode);
  if (r < 0) {
    lderr(cct) << "failed to set mirror mode: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 通知观察者已写入最终模式，不等待后台完成数据复制。
  r = MirroringWatcher<>::notify_mode_updated(io_ctx, next_mirror_mode);
  // 通知失败不改变模式写入成功的返回值。
  if (r < 0) {
    lderr(cct) << "failed to send update notification: " << cpp_strerror(r)
               << dendl;
  }
  return 0;
}

// 查询当前命名空间在远端使用的名称。
template <typename I>
int Mirror<I>::remote_namespace_get(librados::IoCtx& io_ctx,
                                    std::string* remote_namespace) {

  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  // 优先读取显式映射，避免把不同名称的两端错误配对。
  int r = cls_client::mirror_remote_namespace_get(&io_ctx, remote_namespace);
  if (r < 0) {
    // 只有映射缺失或接口不受支持时才允许回退。
    if (r != -ENOENT && r != -EOPNOTSUPP) {
      lderr(cct) << "failed to retrieve remote mirror namespace: "
                 << cpp_strerror(r) << dendl;
      return r;
    }
    // 兼容没有映射的配置，默认在远端使用本地名称。
    *remote_namespace = io_ctx.get_namespace();
  }
  return 0;
}


// 将远端名称写入当前命名空间的镜像配置。
template <typename I>
int Mirror<I>::remote_namespace_set(librados::IoCtx& io_ctx,
                                    const std::string& remote_namespace) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  // 写入错误原样返回，不能像读取那样用同名映射代替成功。
  int r = cls_client::mirror_remote_namespace_set(&io_ctx, remote_namespace);
  if (r < 0) {
    lderr(cct) << "failed to set remote mirror namespace: "
               << cpp_strerror(r) << dendl;
    return r;
  } 
  return 0;
}

// 同步读取该池默认命名空间的镜像 UUID。
template <typename I>
int Mirror<I>::uuid_get(librados::IoCtx& io_ctx, std::string* mirror_uuid) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  C_SaferCond ctx;
  // 等待异步读取填写字符串，再向调用者报告结果。
  uuid_get(io_ctx, mirror_uuid, &ctx);
  int r = ctx.wait();
  if (r < 0) {
    // 空 UUID 也按缺失返回，查询失败时请求已清空输出。
    if (r != -ENOENT) {
      lderr(cct) << "failed to retrieve mirroring uuid: " << cpp_strerror(r)
                 << dendl;
    }
    return r;
  }

  return 0;
}

// 发起本地镜像 UUID 查询，由请求直接通知调用者。
template <typename I>
void Mirror<I>::uuid_get(librados::IoCtx& io_ctx, std::string* mirror_uuid,
                         Context* on_finish) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  // 请求复制池上下文并切到默认命名空间，不改变调用者当前的命名空间。
  auto req = mirror::GetUuidRequest<I>::create(io_ctx, mirror_uuid, on_finish);
  req->send();
}

// 为另一集群生成包含本站身份和连接信息的引导令牌。
template <typename I>
int Mirror<I>::peer_bootstrap_create(librados::IoCtx& io_ctx,
                                     std::string* token) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  // 先按禁用初始化，缺失配置时不能继续导出凭据。
  auto mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  int r = cls_client::mirror_mode_get(&io_ctx, &mirror_mode);
  // 除缺失外的模式读取错误直接返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve mirroring mode: " << cpp_strerror(r)
               << dendl;
    return r;
  } else if (mirror_mode == cls::rbd::MIRROR_MODE_DISABLED) {
    // 禁用状态拒绝创建令牌，仅初始化状态可继续。
    return -EINVAL;
  }

  // retrieve the cluster fsid
  std::string fsid;
  librados::Rados rados(io_ctx);
  // 将实际集群 FSID 写进令牌，导入时用它核对连接目标。
  r = rados.cluster_fsid(&fsid);
  if (r < 0) {
    lderr(cct) << "failed to retrieve cluster fsid: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  std::string peer_client_id;
  std::string cephx_key;
  // 取得约定账号及密钥，失败时无法生成可用的令牌。
  r = create_bootstrap_user(cct, rados, &peer_client_id, &cephx_key);
  if (r < 0) {
    return r;
  }

  // 选择导入方连接本站所需的监视器地址。
  std::string mon_host = get_mon_host(cct);

  // format the token response
  bufferlist token_bl;
  // 把身份、凭据和地址放进同一对象，地址内的引号须转义。
  token_bl.append(
    R"({)" \
      R"("fsid":")" + fsid + R"(",)" + \
      R"("client_id":")" + peer_client_id + R"(",)" + \
      R"("key":")" + cephx_key + R"(",)" + \
      R"("mon_host":")" + \
        boost::replace_all_copy(mon_host, "\"", "\\\"") + R"(")" + \
    R"(})");
  ldout(cct, 20) << "token=" << token_bl.to_str() << dendl;

  bufferlist base64_bl;
  // 编码仅便于传递，令牌仍包含可还原的认证密钥。
  token_bl.encode_base64(base64_bl);
  *token = base64_bl.to_str();

  return 0;
}

// 验证令牌与实际远端身份后，按复制方向登记一端或两端。
template <typename I>
int Mirror<I>::peer_bootstrap_import(librados::IoCtx& io_ctx,
                                     rbd_mirror_peer_direction_t direction,
                                     const std::string& token) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  // 导入端必须能接收数据，拒绝仅发送和未知方向。
  if (direction != RBD_MIRROR_PEER_DIRECTION_RX &&
      direction != RBD_MIRROR_PEER_DIRECTION_RX_TX) {
    lderr(cct) << "invalid mirror peer direction" << dendl;
    return -EINVAL;
  }

  bufferlist token_bl;
  // 先还原令牌内容，编码错误在连接远端前返回参数错误。
  try {
    bufferlist base64_bl;
    base64_bl.append(token);
    token_bl.decode_base64(base64_bl);
  } catch (buffer::error& err) {
    lderr(cct) << "failed to decode base64" << dendl;
    return -EINVAL;
  }

  ldout(cct, 20) << "token=" << token_bl.to_str() << dendl;

  bool json_valid = false;
  std::string expected_remote_fsid;
  std::string remote_client_id;
  std::string remote_key;
  std::string remote_mon_host;

  json_spirit::mValue json_root;
  // 按导出格式解出四个字符串，声明的 FSID 留待连接后验证。
  if(json_spirit::read(token_bl.to_str(), json_root)) {
    try {
      auto& json_obj = json_root.get_obj();
      expected_remote_fsid = json_obj["fsid"].get_str();
      remote_client_id = json_obj["client_id"].get_str();
      remote_key = json_obj["key"].get_str();
      remote_mon_host = json_obj["mon_host"].get_str();
      // 全部字段读取成功才认可令牌结构。
      json_valid = true;
    } catch (std::runtime_error&) {
    }
  }

  // 无法解析或字段类型不符时不尝试连接。
  if (!json_valid) {
    lderr(cct) << "invalid bootstrap token JSON received" << dendl;
    return -EINVAL;
  }

  // sanity check import process
  std::string local_fsid;
  librados::Rados rados(io_ctx);
  // 先取得本地集群身份，用来排除把本站导入为对端。
  int r = rados.cluster_fsid(&local_fsid);
  if (r < 0) {
    lderr(cct) << "failed to retrieve cluster fsid: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  std::string local_site_name;
  // 站点名称独立于 FSID，双向登记也需要本地名称。
  r = site_name_get(rados, &local_site_name);
  if (r < 0) {
    lderr(cct) << "failed to retrieve cluster site name: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // attempt to connect to remote cluster
  librados::Rados remote_rados;
  // 单独初始化远端客户端，使令牌中的账号和地址只作用于远端连接。
  remote_rados.init(remote_client_id.c_str());

  auto remote_cct = reinterpret_cast<CephContext*>(remote_rados.cct());
  // 使用令牌指定的监视器和密钥配置远端上下文。
  remote_cct->_conf.set_val("mon_host", remote_mon_host);
  remote_cct->_conf.set_val("key", remote_key);

  // 连接失败时尚未修改本地池模式或登记对端。
  r = remote_rados.connect();
  if (r < 0) {
    lderr(cct) << "failed to connect to peer cluster: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  std::string remote_fsid;
  // 从已连接的集群取得真实 FSID，不能只依赖令牌声明。
  r = remote_rados.cluster_fsid(&remote_fsid);
  if (r < 0) {
    lderr(cct) << "failed to retrieve remote cluster fsid: "
               << cpp_strerror(r) << dendl;
    return r;
  } else if (local_fsid == remote_fsid) {
    // 即使令牌内容匹配也拒绝连接回本集群。
    lderr(cct) << "cannot import token for local cluster" << dendl;
    return -EINVAL;
  } else if (expected_remote_fsid != remote_fsid) {
    // 连接到的集群必须与令牌指定的目标一致。
    lderr(cct) << "unexpected remote cluster fsid" << dendl;
    return -EINVAL;
  }

  std::string remote_site_name;
  // 读取远端实际站点名，作为本地对端记录的名称。
  r = site_name_get(remote_rados, &remote_site_name);
  if (r < 0) {
    lderr(cct) << "failed to retrieve remote cluster site name: "
               << cpp_strerror(r) << dendl;
    return r;
  } else if (local_site_name == remote_site_name) {
    // 即使集群 ID 不同，也不允许两端使用相同站点名。
    lderr(cct) << "cannot import token for duplicate site name" << dendl;
    return -EINVAL;
  }

  librados::IoCtx remote_io_ctx;
  // 按本地池名打开远端同名池，不沿用本地数值池编号。
  r = remote_rados.ioctx_create(io_ctx.get_pool_name().c_str(), remote_io_ctx);
  if (r == -ENOENT) {
    // 远端缺池时直接返回，不自动创建池。
    ldout(cct, 10) << "remote pool does not exist" << dendl;
    return r;
  } else if (r < 0) {
    // 其他打开错误也会阻止模式检查。
    lderr(cct) << "failed to open remote pool '" << io_ctx.get_pool_name()
               << "': " << cpp_strerror(r) << dendl;
    return r;
  }

  auto remote_mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  // 先确认远端已初始化镜像配置，缺失时沿用禁用初值。
  r = cls_client::mirror_mode_get(&remote_io_ctx, &remote_mirror_mode);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve remote mirroring mode: "
               << cpp_strerror(r) << dendl;
    return r;
  } else if (remote_mirror_mode == cls::rbd::MIRROR_MODE_DISABLED) {
    // 远端禁用时无法作为导入配置的来源。
    return -ENOSYS;
  }

  auto local_mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  // 再查本地策略，已有非禁用模式时保留原设置。
  r = cls_client::mirror_mode_get(&io_ctx, &local_mirror_mode);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to retrieve local mirroring mode: " << cpp_strerror(r)
               << dendl;
    return r;
  } else if (local_mirror_mode == cls::rbd::MIRROR_MODE_DISABLED) {
    // copy mirror mode from remote peer
    // 本地禁用时走完整模式切换流程，后续登记失败不会撤销这次切换。
    r = mode_set(io_ctx, static_cast<rbd_mirror_mode_t>(remote_mirror_mode));
    if (r < 0) {
      return r;
    }
  }

  // 仅双向导入需要让远端也能连接本站。
  if (direction == RBD_MIRROR_PEER_DIRECTION_RX_TX) {
    // create a local mirror peer user and export it to the remote cluster
    std::string local_client_id;
    std::string local_key;
    // 为反向连接取得本地凭据，不能直接复用远端令牌中的账号密钥。
    r = create_bootstrap_user(cct, rados, &local_client_id, &local_key);
    if (r < 0) {
      return r;
    }

    // 提供本站的监视器地址供远端回连。
    std::string local_mon_host = get_mon_host(cct);

    // create local cluster peer in remote cluster
    // 先把本站登记到远端，失败则不继续在本地增加对端。
    r = create_bootstrap_peer(cct, remote_io_ctx,
                              RBD_MIRROR_PEER_DIRECTION_RX_TX, local_site_name,
                              local_fsid, local_client_id, local_key,
                              local_mon_host, "local", "remote");
    if (r < 0) {
      return r;
    }
  }

  // create remote cluster peer in local cluster
  // 两种方向都要在本地登记远端，此步失败不会删除先前的反向登记。
  r = create_bootstrap_peer(cct, io_ctx, direction, remote_site_name,
                            remote_fsid, remote_client_id, remote_key,
                            remote_mon_host, "remote", "local");
  if (r < 0) {
    return r;
  }

  return 0;
}

// 为给定站点分配池内对端 UUID 并登记连接所用的客户端。
template <typename I>
int Mirror<I>::peer_site_add(librados::IoCtx& io_ctx, std::string *uuid,
                             mirror_peer_direction_t direction,
                             const std::string &site_name,
                             const std::string &client_name) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "name=" << site_name << ", "
                 << "client=" << client_name << dendl;

  // 这里比较的是本地配置的集群名，导入流程还会另查两端站点名。
  if (cct->_conf->cluster == site_name) {
    lderr(cct) << "cannot add self as remote peer" << dendl;
    return -EINVAL;
  }

  // 手工新增不接受仅发送方向。
  if (direction == RBD_MIRROR_PEER_DIRECTION_TX) {
    return -EINVAL;
  }

  int r;
  // 每轮生成新的候选 UUID，只对标识碰撞重试。
  do {
    uuid_d uuid_gen;
    uuid_gen.generate_random();

    // 在提交前先写输出参数，只有调用成功才表示该 UUID 已登记。
    *uuid = uuid_gen.to_string();
    // 初次登记时远端镜像 UUID 留空，与本地生成的对端 UUID 分开。
    r = cls_client::mirror_peer_add(
      &io_ctx, {*uuid, static_cast<cls::rbd::MirrorPeerDirection>(direction),
                site_name, client_name, ""});
    // 服务端以 ESTALE 表示对端 UUID 已占用，下一轮重新生成。
    if (r == -ESTALE) {
      ldout(cct, 5) << "duplicate UUID detected, retrying" << dendl;
    } else if (r < 0) {
      // 站点名冲突等其他错误不能靠更换 UUID 解决。
      lderr(cct) << "failed to add mirror peer '" << site_name << "': "
                 << cpp_strerror(r) << dendl;
      return r;
    }
  } while (r == -ESTALE);
  return 0;
}

// 删除连接配置和对端记录后，跨命名空间清理残留的快照引用。
template <typename I>
int Mirror<I>::peer_site_remove(librados::IoCtx& io_ctx,
                                const std::string &uuid) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "uuid=" << uuid << dendl;

  // 先清理监视器配置，辅助函数未容忍的错误会阻止删除记录。
  int r = remove_peer_config_key(io_ctx, uuid);
  if (r < 0) {
    lderr(cct) << "failed to remove peer attributes '" << uuid << "': "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 再删除池中登记，已不存在时仍继续清理快照，便于重试。
  r = cls_client::mirror_peer_remove(&io_ctx, uuid);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to remove peer '" << uuid << "': "
               << cpp_strerror(r) << dendl;
    return r;
  }

  std::vector<std::string> names;
  // 枚举池内命名空间，此后出错不会重建已删除的对端。
  r = Namespace<I>::list(io_ctx, &names);
  if (r < 0) {
    return r;
  }

  // 另加空名称以覆盖默认命名空间。
  names.push_back("");

  librados::IoCtx ns_io_ctx;
  // 复制上下文，遍历时切换命名空间不会改变调用者的选择。
  ns_io_ctx.dup(io_ctx);

  // 每个命名空间都要从自己的镜像目录重新收集 ID。
  for (auto &name : names) {
    ns_io_ctx.set_namespace(name);

    std::set<std::string> image_ids;
    // 列举失败即停止，之前命名空间内的清理仍然生效。
    r = list_mirror_images(ns_io_ctx, image_ids);
    if (r < 0) {
      lderr(cct) << "failed listing images in "
                 << (name.empty() ? "default" : name) << " namespace : "
                 << cpp_strerror(r) << dendl;
      return r;
    }

    // 逐镜像核实当前复制方式，避免为日志复制打开镜像。
    for (const auto& image_id : image_ids) {
      cls::rbd::MirrorImage mirror_image;
      // 按本地 ID 重新读取记录，允许列举后被并发删除。
      r = cls_client::mirror_image_get(&ns_io_ctx, image_id, &mirror_image);
      if (r == -ENOENT) {
        continue;
      }
      // 除缺失外的读取错误不能当作无需清理。
      if (r < 0) {
        lderr(cct) << "error getting mirror info for image " << image_id
                   << ": " << cpp_strerror(r) << dendl;
        return r;
      }
      // 只有快照复制在镜像快照中保留对端 UUID 集合。
      if (mirror_image.mode != cls::rbd::MIRROR_IMAGE_MODE_SNAPSHOT) {
        continue;
      }

      // Snapshot based mirroring. Unlink the peer from mirroring snapshots.
      // TODO: optimize.

      // 为清理操作单独创建可写上下文。
      I *img_ctx = I::create("", image_id, nullptr, ns_io_ctx, false);
      // 在打开前取消非主只读限制，使非主副本也能解除快照关联。
      img_ctx->read_only_mask &= ~IMAGE_READ_ONLY_FLAG_NON_PRIMARY;

      // 打开时镜像可能已消失，此时跳到下一条记录。
      r = img_ctx->state->open(0);
      if (r == -ENOENT) {
        continue;
      }
      // 其他打开错误中断扫描，尚未进入快照解绑阶段。
      if (r < 0) {
        lderr(cct) << "error opening image " << image_id << ": "
                   << cpp_strerror(r) << dendl;
        return r;
      }

      std::list<uint64_t> snap_ids;
      {
        // 共享锁稳定快照表，只在锁内提取编号，避免异步操作期间持锁。
        std::shared_lock image_locker{img_ctx->image_lock};
        // 逐个区分快照命名空间，普通用户快照不参与解绑。
        for (auto &it : img_ctx->snap_info) {
          auto info = std::get_if<cls::rbd::MirrorSnapshotNamespace>(
            &it.second.snap_namespace);
          // 仅保留仍引用目标对端的镜像快照 ID。
          if (info && info->mirror_peer_uuids.count(uuid)) {
            snap_ids.push_back(it.first);
          }
        }
      }
      // 解锁后逐个发送解绑请求，允许请求重新访问和更新快照表。
      for (auto snap_id : snap_ids) {
        C_SaferCond cond;
        // 允许删除已有更新镜像快照且解绑后不再关联任何对端的旧快照。
        auto req = mirror::snapshot::UnlinkPeerRequest<I>::create(
          img_ctx, snap_id, uuid, true, &cond);
        req->send();
        // 等本次解绑完成再处理下一个编号，已消失的目标视作成功。
        r = cond.wait();
        if (r == -ENOENT) {
          r = 0;
        }
        // 其余错误先退出内层循环，以便仍能关闭已打开的镜像。
        if (r < 0) {
          break;
        }
      }

      // 无论解绑是否成功都关闭镜像，优先保留解绑错误。
      int close_r = img_ctx->state->close();
      if (r < 0) {
        lderr(cct) << "error unlinking peer for image " << image_id << ": "
                   << cpp_strerror(r) << dendl;
        return r;
      } else if (close_r < 0) {
        // 解绑全部完成后才单独报告关闭错误。
        lderr(cct) << "failed to close image " << image_id << ": "
                   << cpp_strerror(close_r) << dendl;
        return close_r;
      }
    }
  }

  return 0;
}

// 将内部对端目录转换为公开的站点列表。
template <typename I>
int Mirror<I>::peer_site_list(librados::IoCtx& io_ctx,
                              std::vector<mirror_peer_site_t> *peers) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << dendl;

  std::vector<cls::rbd::MirrorPeer> mirror_peers;
  // 记录缺失按空列表处理，其他错误保留调用方原有输出。
  int r = cls_client::mirror_peer_list(&io_ctx, &mirror_peers);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to list peers: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 成功读取后清空旧结果并为本次记录预留容量。
  peers->clear();
  peers->reserve(mirror_peers.size());
  // 逐条保留本地对端标识、复制方向和远端镜像服务标识。
  for (auto &mirror_peer : mirror_peers) {
    mirror_peer_site_t peer;
    peer.uuid = mirror_peer.uuid;
    peer.direction = static_cast<mirror_peer_direction_t>(
      mirror_peer.mirror_peer_direction);
    peer.site_name = mirror_peer.site_name;
    peer.mirror_uuid = mirror_peer.mirror_uuid;
    peer.client_name = mirror_peer.client_name;
    // 最近一次发现对端的时间只返回整秒部分。
    peer.last_seen = mirror_peer.last_seen.sec();
    peers->push_back(peer);
  }
  return 0;
}

// 修改对端记录所用的客户端名，不同时改写监视器中的密钥。
template <typename I>
int Mirror<I>::peer_site_set_client(librados::IoCtx& io_ctx,
                                    const std::string &uuid,
                                    const std::string &client_name) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "uuid=" << uuid << ", "
                 << "client=" << client_name << dendl;

  // 按本地对端 UUID 定位记录，更新失败直接返回服务端错误。
  int r = cls_client::mirror_peer_set_client(&io_ctx, uuid, client_name);
  if (r < 0) {
    lderr(cct) << "failed to update client '" << uuid << "': "
               << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 保持对端标识不变，修改其站点名。
template <typename I>
int Mirror<I>::peer_site_set_name(librados::IoCtx& io_ctx,
                                  const std::string &uuid,
                                  const std::string &site_name) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "uuid=" << uuid << ", "
                 << "name=" << site_name << dendl;

  // 与新增路径一致，禁止使用配置中的本地集群名。
  if (cct->_conf->cluster == site_name) {
    lderr(cct) << "cannot set self as remote peer" << dendl;
    return -EINVAL;
  }

  // 通过原有集群名设置接口写站点名，失败时保留具体错误。
  int r = cls_client::mirror_peer_set_cluster(&io_ctx, uuid, site_name);
  if (r < 0) {
    lderr(cct) << "failed to update site '" << uuid << "': "
               << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 修改已登记对端的复制方向。
template <typename I>
int Mirror<I>::peer_site_set_direction(librados::IoCtx& io_ctx,
                                       const std::string &uuid,
                                       mirror_peer_direction_t direction) {
  // 将公开方向值转换为对象类使用的枚举。
  cls::rbd::MirrorPeerDirection mirror_peer_direction = static_cast<
    cls::rbd::MirrorPeerDirection>(direction);

  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "uuid=" << uuid << ", "
                 << "direction=" << mirror_peer_direction << dendl;

  // 更新路径直接交由服务端校验方向并返回结果。
  int r = cls_client::mirror_peer_set_direction(&io_ctx, uuid,
                                                mirror_peer_direction);
  if (r < 0) {
    lderr(cct) << "failed to update direction '" << uuid << "': "
               << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 按池和对端 UUID 读取监视器中保存的连接属性。
template <typename I>
int Mirror<I>::peer_site_get_attributes(librados::IoCtx& io_ctx,
                                        const std::string &uuid,
                                        Attributes* attributes) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "uuid=" << uuid << dendl;

  // 先清掉旧值，读取失败时不沿用上次连接信息。
  attributes->clear();

  librados::Rados rados(io_ctx);
  std::string value;
  // 用池编号和对端标识取出整个属性对象。
  int r = get_config_key(rados, get_peer_config_key_name(io_ctx.get_id(), uuid),
                         &value);
  // 空值判断先于其他错误判断，读取失败且值为空也会返回缺失。
  if (r == -ENOENT || value.empty()) {
    return -ENOENT;
  } else if (r < 0) {
    // 只有未被空值分支接收的错误才会传到这里。
    lderr(cct) << "failed to retrieve peer attributes: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  bool json_valid = false;
  json_spirit::mValue json_root;
  // 将配置值解析成以属性名为键的对象。
  if(json_spirit::read(value, json_root)) {
    try {
      auto& json_obj = json_root.get_obj();
      // 逐项要求字符串值，后项转换失败时前面已写入的项不会清除。
      for (auto& pairs : json_obj) {
        (*attributes)[pairs.first] = pairs.second.get_str();
      }
      json_valid = true;
    } catch (std::runtime_error&) {
    }
  }

  if (!json_valid) {
    // 解析或类型错误时不能将部分属性视为完整连接配置。
    lderr(cct) << "invalid peer attributes JSON received" << dendl;
    return -EINVAL;
  }
  return 0;
}

// 将指定对端的整组连接属性保存为一个配置值。
template <typename I>
int Mirror<I>::peer_site_set_attributes(librados::IoCtx& io_ctx,
                                        const std::string &uuid,
                                        const Attributes& attributes) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "uuid=" << uuid << ", "
                 << "attributes=" << attributes << dendl;

  std::vector<mirror_peer_site_t> mirror_peers;
  // 先读取对端目录，查询失败时不写监视器配置。
  int r = peer_site_list(io_ctx, &mirror_peers);
  if (r < 0) {
    return r;
  }

  // 按本地 UUID 检查记录存在性，检查和后面的配置写入是两次操作。
  if (std::find_if(mirror_peers.begin(), mirror_peers.end(),
                   [&uuid](const librbd::mirror_peer_site_t& peer) {
                     return uuid == peer.uuid;
                   }) == mirror_peers.end()) {
    ldout(cct, 5) << "mirror peer uuid " << uuid << " does not exist" << dendl;
    // 目标未登记时拒绝创建孤立的属性键。
    return -ENOENT;
  }

  // 构造嵌入监视器命令的对象，空集合也会生成非空的花括号字符串。
  std::stringstream ss;
  ss << "{";
  // 为字段两侧的引号增加外层命令所需的转义。
  for (auto& pair : attributes) {
    ss << "\\\"" << pair.first << "\\\": "
       << "\\\"" << pair.second << "\\\"";
    // 最后一项后不追加分隔符。
    if (&pair != &(*attributes.rbegin())) {
      ss << ", ";
    }
  }
  ss << "}";

  librados::Rados rados(io_ctx);
  // 按池和对端整体覆盖旧配置，不与旧属性逐项合并。
  r = set_config_key(rados, get_peer_config_key_name(io_ctx.get_id(), uuid),
                     ss.str());
  // 该路径容忍缺键返回，其余写入错误向上传递。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to update peer attributes: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  return 0;
}

// 合并本地目录名称和一页站点状态，避免逐个打开镜像。
template <typename I>
int Mirror<I>::image_global_status_list(
    librados::IoCtx& io_ctx, const std::string &start_id, size_t max,
    IdToMirrorImageGlobalStatus *images) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  int r;

  std::map<std::string, std::string> id_to_name;
  {
    std::map<std::string, std::string> name_to_id;
    // 先取得第二版镜像的名称到 ID 映射，读取失败则无法构建名称索引。
    r = Image<I>::list_images_v2(io_ctx, &name_to_id);
    if (r < 0) {
      return r;
    }
    // 反转索引，便于用状态页中的本地镜像 ID 查名。
    for (auto it : name_to_id) {
      id_to_name[it.second] = it.first;
    }
  }

  std::map<std::string, cls::rbd::MirrorImage> images_;
  std::map<std::string, cls::rbd::MirrorImageStatus> statuses_;

  // 从起始 ID 之后同时获取镜像登记和对应状态，最多读取指定条数。
  r = librbd::cls_client::mirror_image_status_list(&io_ctx, start_id, max,
      					           &images_, &statuses_);
  // 目录缺失当作空页，其他错误在写入输出前返回。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to list mirror image statuses: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  const std::string STATUS_NOT_FOUND("status not found");
  // 按镜像登记遍历，使尚无站点上报的镜像也能出现在结果里。
  for (auto it = images_.begin(); it != images_.end(); ++it) {
    auto &image_id = it->first;
    auto &info = it->second;
    // 跳过已禁用记录，不为被过滤掉的条目另补一页。
    if (info.state == cls::rbd::MIRROR_IMAGE_STATE_DISABLED) {
      continue;
    }

    // 两次目录读取之间名称可能消失，查不到名称时用本地 ID 代替。
    auto &image_name = id_to_name[image_id];
    if (image_name.empty()) {
      lderr(cct) << "failed to find image name for image " << image_id << ", "
      	         << "using image id as name" << dendl;
      image_name = image_id;
    }

    // 按本地 ID 取得输出项，后续站点记录会追加到该项。
    mirror_image_global_status_t& global_status = (*images)[image_id];
    global_status.name = image_name;
    // 批量查询未解析角色，固定的假值不能证明该镜像是非主副本。
    global_status.info = mirror_image_info_t{
        info.global_image_id,
        static_cast<mirror_image_state_t>(info.state),
        false}; // XXX: To set "primary" right would require an additional call.

    // 对每个镜像分别追踪本地站点，远端有状态不代表本地也有。
    bool found_local_site_status = false;
    auto s_it = statuses_.find(image_id);
    // 找到状态记录才转换站点列表，缺失则走下方占位分支。
    if (s_it != statuses_.end()) {
      auto& status = s_it->second;

      global_status.site_statuses.reserve(
        status.mirror_image_site_statuses.size());
      // 逐站检查专用的本地 UUID 标记，避免重复补入本地项。
      for (auto& site_status : status.mirror_image_site_statuses) {
        if (site_status.mirror_uuid ==
              cls::rbd::MirrorImageSiteStatus::LOCAL_MIRROR_UUID) {
          found_local_site_status = true;
        }

        // 未知状态统一使用缺失说明，正常状态保留原描述和秒级更新时间。
        global_status.site_statuses.push_back(mirror_image_site_status_t{
          site_status.mirror_uuid,
          static_cast<mirror_image_status_state_t>(site_status.state),
          site_status.state == cls::rbd::MIRROR_IMAGE_STATUS_STATE_UNKNOWN ?
            STATUS_NOT_FOUND : site_status.description,
          site_status.last_update.sec(), site_status.up});
      }
    }

    // 本站未上报时补入未知、时间为零且未在线的占位记录。
    if (!found_local_site_status) {
      global_status.site_statuses.push_back(mirror_image_site_status_t{
        cls::rbd::MirrorImageSiteStatus::LOCAL_MIRROR_UUID,
        MIRROR_IMAGE_STATUS_STATE_UNKNOWN, STATUS_NOT_FOUND, 0, false});
    }
  }

  return 0;
}

// 以池级对端集合为依据汇总当前命名空间的镜像状态。
template <typename I>
int Mirror<I>::image_status_summary(librados::IoCtx& io_ctx,
                                    MirrorImageStatusStates *states) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  librados::IoCtx default_ns_io_ctx;
  // 复制上下文并切到默认命名空间，保留原上下文用于实际统计。
  default_ns_io_ctx.dup(io_ctx);
  default_ns_io_ctx.set_namespace("");
  std::vector<cls::rbd::MirrorPeer> mirror_peers;
  // 从默认命名空间获取对端，缺失时仍可按空对端集合汇总。
  int r = cls_client::mirror_peer_list(&default_ns_io_ctx, &mirror_peers);
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to list mirror peers: " << cpp_strerror(r) << dendl;
    return r;
  }

  std::map<cls::rbd::MirrorImageStatusState, int32_t> states_;
  // 交给对象类结合对端方向和站点报告统计原命名空间。
  r = cls_client::mirror_image_status_get_summary(&io_ctx, mirror_peers,
                                                  &states_);
  // 状态缺失不产生计数，其他错误中止转换。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to get mirror status summary: "
               << cpp_strerror(r) << dendl;
    return r;
  }
  // 仅覆盖服务端返回的状态键，不清除输出中其余键。
  for (auto &s : states_) {
    (*states)[static_cast<mirror_image_status_state_t>(s.first)] = s.second;
  }
  return 0;
}

// 分页查询本地镜像与当前负责实例的对应关系。
template <typename I>
int Mirror<I>::image_instance_id_list(
    librados::IoCtx& io_ctx, const std::string &start_image_id, size_t max,
    std::map<std::string, std::string> *instance_ids) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  std::map<std::string, entity_inst_t> instances;

  // 服务端从游标之后扫描镜像，跳过无法查到有效实例的记录。
  int r = librbd::cls_client::mirror_image_instance_list(
      &io_ctx, start_image_id, max, &instances);
  // 缺失按无结果处理，其他错误不发布本页。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to list mirror image instances: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 保留本地镜像 ID 作键，值只取实例实体名的数字部分。
  for (auto it : instances) {
    (*instance_ids)[it.first] = stringify(it.second.name.num());
  }

  return 0;
}

// 对启用记录按可选复制模式筛选，并逐个补查真实角色。
template <typename I>
int Mirror<I>::image_info_list(
    librados::IoCtx& io_ctx, mirror_image_mode_t *mode_filter,
    const std::string &start_id, size_t max,
    std::map<std::string, std::pair<mirror_image_mode_t,
                                    mirror_image_info_t>> *entries) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());
  ldout(cct, 20) << "pool=" << io_ctx.get_pool_name() << ", mode_filter="
                 << (mode_filter ? stringify(*mode_filter) : "null")
                 << ", start_id=" << start_id << ", max=" << max << dendl;

  // 从调用者指定的排他游标开始，先清空上一次的结果。
  std::string last_read = start_id;
  entries->clear();

  // 上限按最终入选条数计算，过滤后可能需要继续读取多页。
  while (entries->size() < max) {
    std::map<std::string, cls::rbd::MirrorImage> images;
    std::map<std::string, cls::rbd::MirrorImageStatus> statuses;

    // 借状态列表接口获取一页登记，站点状态本身不用于判断主角色。
    int r = librbd::cls_client::mirror_image_status_list(&io_ctx, last_read,
                                                         max, &images,
                                                         &statuses);
    // 分页错误中止整个查询，已写入的前几页结果仍在输出中。
    if (r < 0 && r != -ENOENT) {
      lderr(cct) << "failed to list mirror image statuses: "
                 << cpp_strerror(r) << dendl;
      return r;
    }

    // 空页表示没有可继续扫描的记录。
    if (images.empty()) {
      break;
    }

    // 本页按 ID 查询共用工作队列，每次同步等待后才继续。
    AsioEngine asio_engine(io_ctx);

    // 按本地 ID 顺序检查本页每条记录的模式和启用状态。
    for (auto &it : images) {
      auto &image_id = it.first;
      auto &image = it.second;
      auto mode = static_cast<mirror_image_mode_t>(image.mode);

      // 空过滤指针允许两种模式，未完全启用的记录始终跳过。
      if ((mode_filter && mode != *mode_filter) ||
          image.state != cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
        continue;
      }

      // need to call get_info for every image to retrieve promotion state

      mirror_image_info_t info;
      // 额外查询日志标签或快照所反映的角色，避免使用批量状态的占位值。
      r = image_get_info(io_ctx, asio_engine.get_work_queue(), image_id, &info);
      // 单个镜像查询失败时略过该项，不让它占用返回配额。
      if (r < 0) {
        continue;
      }

      // 把目录模式和后查的信息按 ID 配对，达到上限即停止收集。
      (*entries)[image_id] = std::make_pair(mode, info);
      if (entries->size() == max) {
        break;
      }
    }

    // 按原始页末键前进，即使整页都被过滤也不会重复扫描。
    last_read = images.rbegin()->first;
  }

  return 0;
}

// 同步等待本地镜像快照请求的最终回调。
template <typename I>
int Mirror<I>::image_snapshot_create(I *ictx, uint32_t flags,
                                     uint64_t *snap_id) {
  C_SaferCond ctx;
  // 将标志与可选输出交给异步入口，校验失败也由等待对象接收。
  Mirror<I>::image_snapshot_create(ictx, flags, snap_id, &ctx);

  return ctx.wait();
}

// 先转换公开标志并刷新视图，再查询是否允许创建镜像快照。
template <typename I>
void Mirror<I>::image_snapshot_create(I *ictx, uint32_t flags,
                                      uint64_t *snap_id, Context *on_finish) {
  CephContext *cct = ictx->cct;
  ldout(cct, 20) << "ictx=" << ictx << dendl;

  uint64_t snap_create_flags = 0;
  // 把公开标志转换为内部快照标志，保留给后续异步阶段。
  int r = util::snap_create_flags_api_to_internal(cct, flags,
                                                  &snap_create_flags);
  // 标志无效时立即完成回调，尚未发出刷新或创建请求。
  if (r < 0) {
    on_finish->complete(r);
    return;
  }

  // 按值保存转换结果和输出指针，使刷新结束后仍可继续创建。
  auto on_refresh = new LambdaContext(
    [ictx, snap_create_flags, snap_id, on_finish](int r) {
      // 刷新失败直接通知调用者，不能依据过期记录建快照。
      if (r < 0) {
        lderr(ictx->cct) << "refresh failed: " << cpp_strerror(r) << dendl;
        on_finish->complete(r);
        return;
      }

      // 将最终回调交给中间上下文，负责校验模式和移交创建请求。
      auto ctx = new C_ImageSnapshotCreate<I>(ictx, snap_create_flags, snap_id,
                                              on_finish);
      // 先获取全局 ID 和启用状态，此处发送的仍是查询请求。
      auto req = mirror::GetInfoRequest<I>::create(*ictx, &ctx->mirror_image,
                                                   &ctx->promotion_state,
                                                   &ctx->primary_mirror_uuid,
                                                   ctx);
      req->send();
    });

  // 视图过期时先刷新，否则直接触发同一回调进入信息查询。
  if (ictx->state->is_refresh_required()) {
    ictx->state->refresh(on_refresh);
  } else {
    on_refresh->complete(0);
  }
}

} // namespace api
} // namespace librbd

// 为默认镜像上下文生成上述接口的模板实例。
template class librbd::api::Mirror<librbd::ImageCtx>;
