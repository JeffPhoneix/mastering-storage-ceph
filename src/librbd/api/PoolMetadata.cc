// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/PoolMetadata.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/image/GetMetadataRequest.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::PoolMetadata: " << __func__ << ": "

namespace librbd {
namespace api {

namespace {

// 用全局配置时间戳通知客户端重新关注池覆盖变化。
void update_pool_timestamp(librados::IoCtx& io_ctx) {
  CephContext *cct = (CephContext *)io_ctx.cct();

  // 仅取当前时间的整秒值，同秒多次修改可能使用相同值。
  auto now = ceph_clock_now();
  // 通过监视器配置命令发布通知，实际覆盖值仍保存在池内。
  std::string cmd =
    R"({)"
      R"("prefix": "config set", )"
      R"("who": "global", )"
      R"("name": "rbd_config_pool_override_update_timestamp", )"
      R"("value": ")" + stringify(now.sec()) + R"(")"
    R"(})";

  // 复用当前池所属集群的连接发送命令。
  librados::Rados rados(io_ctx);
  std::string ss;
  // 等待监视器返回，此时元数据写入或删除已经成功。
  int r = rados.mon_command(std::move(cmd), {}, nullptr, &ss);
  // 通知失败只记录日志，不撤销元数据变更。
  if (r < 0) {
    lderr(cct) << "failed to notify clients of pool config update: "
               << cpp_strerror(r) << dendl;
  }
}

} // anonymous namespace

// 从当前命名空间的池信息对象读取单个键值。
template <typename I>
int PoolMetadata<I>::get(librados::IoCtx& io_ctx,
                     const std::string &key, std::string *value) {
  CephContext *cct = (CephContext *)io_ctx.cct();

  // 将指定键的值直接写入调用方字符串。
  int r = cls_client::metadata_get(&io_ctx, RBD_INFO, key, value);
  // 缺键属于预期查询结果，其他错误额外记日志。
  if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed reading metadata " << key << ": " << cpp_strerror(r)
               << dendl;
  }

  // 缺键也原样返回，由调用者区分空值和不存在。
  return r;
}

// 普通元数据直接写入，配置项额外校验并触发通知。
template <typename I>
int PoolMetadata<I>::set(librados::IoCtx& io_ctx, const std::string &key,
                         const std::string &value) {
  CephContext *cct = (CephContext *)io_ctx.cct();

  // 默认不因普通键变化更新全局配置。
  bool need_update_pool_timestamp = false;

  std::string config_key;
  // 只有配置前缀后带非空名称的键才进入配置校验。
  if (util::is_metadata_config_override(key, &config_key)) {
    // 按池级允许集合拒绝不支持的配置名。
    if (!librbd::api::Config<I>::is_option_name(io_ctx, config_key)) {
      lderr(cct) << "validation for " << key
                 << " failed: not allowed pool level override" << dendl;
      return -EINVAL;
    }
    // 在临时配置代理中解析值，避免校验改变当前进程配置。
    int r = ConfigProxy{false}.set_val(config_key.c_str(), value);
    // 解析失败统一返回参数错误，尚未修改池对象。
    if (r < 0) {
      lderr(cct) << "validation for " << key << " failed: " << cpp_strerror(r)
                 << dendl;
      return -EINVAL;
    }

    // 仅通过两项校验的配置覆盖需要在写后通知。
    need_update_pool_timestamp = true;
  }

  ceph::bufferlist bl;
  // 保存调用者传入的原始文本。
  bl.append(value);

  // 以完整元数据键写入池信息对象，保留配置前缀。
  int r = cls_client::metadata_set(&io_ctx, RBD_INFO, {{key, bl}});
  // 写入失败时不发布更新通知。
  if (r < 0) {
    lderr(cct) << "failed setting metadata " << key << ": " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 普通键写入成功可直接返回。
  if (need_update_pool_timestamp) {
    // 尝试更新时间戳，通知状态不改变本次写入结果。
    update_pool_timestamp(io_ctx);
  }

  return 0;
}

// 删除前显式检查键是否存在，保留缺键语义。
template <typename I>
int PoolMetadata<I>::remove(librados::IoCtx& io_ctx, const std::string &key) {
  CephContext *cct = (CephContext *)io_ctx.cct();

  std::string value;
  // 预读与删除是两次操作，中间仍可能有其他写入。
  int r = cls_client::metadata_get(&io_ctx, RBD_INFO, key, &value);
  // 预读失败不再尝试删除。
  if (r < 0) {
    // 缺键只降低日志级别，仍向调用者返回该错误。
    if (r == -ENOENT) {
      ldout(cct, 1) << "metadata " << key << " does not exist" << dendl;
    } else {
      lderr(cct) << "failed reading metadata " << key << ": " << cpp_strerror(r)
                 << dendl;
    }
    return r;
  }

  // 删除按键执行，没有对预读值做版本比较。
  r = cls_client::metadata_remove(&io_ctx, RBD_INFO, key);
  // 删除失败时不更新时间戳。
  if (r < 0) {
    lderr(cct) << "failed removing metadata " << key << ": " << cpp_strerror(r)
               << dendl;
    return r;
  }

  std::string config_key;
  // 按键前缀判断是否需要通知客户端撤去池覆盖。
  if (util::is_metadata_config_override(key, &config_key)) {
    // 删除已经生效，即使通知失败仍返回成功。
    update_pool_timestamp(io_ctx);
  }

  return 0;
}

// 借用元数据分页请求同步列出池信息对象中的键值。
template <typename I>
int PoolMetadata<I>::list(librados::IoCtx& io_ctx, const std::string &start,
                          uint64_t max,
                          std::map<std::string, ceph::bufferlist> *pairs) {
  CephContext *cct = (CephContext *)io_ctx.cct();

  // 本次读取替换调用者原有结果。
  pairs->clear();
  C_SaferCond ctx;
  // 不过滤内部键和前缀，按起始键及条数上限读取。
  auto req = image::GetMetadataRequest<I>::create(
    io_ctx, RBD_INFO, false, "", start, max, pairs, &ctx);
  // 请求自行翻页并将结果填入调用者的表。
  req->send();

  // 等待最后一页或错误通知，保证栈上条件仍有效。
  int r = ctx.wait();
  // 请求已将对象缺失和不支持枚举视作结束，其余错误在此透传。
  if (r < 0) {
    lderr(cct) << "failed listing metadata: " << cpp_strerror(r)
               << dendl;
    return r;
  }
  return 0;
}

} // namespace api
} // namespace librbd

// 为常规镜像上下文生成池元数据操作。
template class librbd::api::PoolMetadata<librbd::ImageCtx>;
