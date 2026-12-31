// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/cache/Types.h"
#include "librbd/cache/Utils.h"
#include "librbd/cache/pwl/ImageCacheState.h"
#include "librbd/ImageCtx.h"
#include "librbd/Operations.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/config_proxy.h"
#include "common/debug.h"
#include "common/environment.h"
#include "common/hostname.h"
#include "librbd/plugin/Api.h"

#include <shared_mutex> // for std::shared_lock

#undef dout_subsys
#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::ImageCacheState: " \
                           <<  __func__ << ": "

namespace librbd {
namespace cache {
namespace pwl {

using namespace std;

// 为没有可复用文件的镜像准备新缓存描述。
template <typename I>
void ImageCacheState<I>::init_from_config() {
  ldout(m_image_ctx->cct, 20) << dendl;

  // 新池尚不存在，初始既无条目也无待回写数据。
  present = false;
  empty = true;
  clean = true;
  // 丢弃旧位置，实际主机和路径由日志初始化阶段填写。
  host = "";
  path = "";
  ConfigProxy &config = m_image_ctx->config;
  // 取镜像生效的后端模式，容量留待建池时读取。
  mode = config.get_val<std::string>("rbd_persistent_cache_mode");
  size = 0;
}

// 按字段类型恢复缓存位置和状态，运行统计由日志重算。
template <typename I>
bool ImageCacheState<I>::init_from_metadata(json_spirit::mValue& json_root) {
  ldout(m_image_ctx->cct, 20) << dendl;

  try {
    // 根节点必须是对象，缺字段或类型不符可能使提取失败。
    auto& o = json_root.get_obj();
    // 文件存在标记、条目是否为空和是否干净是三个独立判断。
    present = o["present"].get_bool();
    empty = o["empty"].get_bool();
    clean = o["clean"].get_bool();
    // 保留旧主机和路径，防止用当前配置误开另一份日志。
    host = o["host"].get_str();
    path = o["path"].get_str();
    // 按原模式及字节容量重开已存在的池。
    mode = o["mode"].get_str();
    size = o["size"].get_uint64();
  // 返回失败时不回滚已读字段，严格打开路径会销毁该对象。
  } catch (std::runtime_error& e) {
    lderr(m_image_ctx->cct) << "failed to parse cache state: " << e.what()
                            << dendl;
    return false;
  }

  return true;
}

// 在缓存锁内生成一致的 JSON 字符串，再切换到镜像锁提交。
template <typename I>
void ImageCacheState<I>::write_image_cache_state(std::unique_lock<ceph::mutex>& locker,
                                                 Context *on_finish) {
  // 调用方必须持有保护当前缓存状态的锁。
  ceph_assert(ceph_mutex_is_locked_by_me(*locker.mutex()));
  // 时间戳记录采样时刻，并非元数据写入完成时刻。
  stats_timestamp = ceph_clock_now();
  json_spirit::mObject o;
  // 前七项供下次打开时判断能否复用本地池。
  o["present"] = present;
  o["empty"] = empty;
  o["clean"] = clean;
  o["host"] = host;
  o["path"] = path;
  o["mode"] = mode;
  o["size"] = size;
  // 时间按秒写出，其余容量值以字节计。
  o["stats_timestamp"] = stats_timestamp.sec();
  o["allocated_bytes"] = allocated_bytes;
  o["cached_bytes"] = cached_bytes;
  o["dirty_bytes"] = dirty_bytes;
  o["free_bytes"] = free_bytes;
  // 分别保存请求级命中次数与字节级命中量。
  o["hits_full"] = hits_full;
  o["hits_partial"] = hits_partial;
  o["misses"] = misses;
  o["hit_bytes"] = hit_bytes;
  o["miss_bytes"] = miss_bytes;
  // 在解锁前固化字符串，后续写入不再读取可变字段。
  std::string image_state_json = json_spirit::write(o);
  // 主动释放调用方传入的锁，避免持缓存锁获取镜像所有权锁。
  locker.unlock();

  // 共享持有所有权锁以提交镜像操作，异步完成不延长该锁的作用域。
  std::shared_lock owner_lock{m_image_ctx->owner_lock};
  ldout(m_image_ctx->cct, 20) << __func__ << " Store state: "
                              << image_state_json << dendl;
  // 状态键写入的结果由传入的完成回调接收。
  m_plugin_api.execute_image_metadata_set(m_image_ctx, PERSISTENT_CACHE_STATE,
                                          image_state_json, on_finish);
}

// 通过镜像操作清除状态键，保留特性位供调用方单独处理。
template <typename I>
void ImageCacheState<I>::clear_image_cache_state(Context *on_finish) {
  // 共享锁覆盖删除操作的提交阶段。
  std::shared_lock owner_lock{m_image_ctx->owner_lock};
  ldout(m_image_ctx->cct, 20) << __func__ << " Remove state: " << dendl;
  // 将删除结果直接交给丢弃请求的下一阶段。
  m_plugin_api.execute_image_metadata_remove(
    m_image_ctx, PERSISTENT_CACHE_STATE, on_finish);
}

// 打开时同时检查旧缓存依赖与本次镜像是否允许启用 PWL。
template <typename I>
ImageCacheState<I>* ImageCacheState<I>::create_image_cache_state(
    I* image_ctx, plugin::Api<I>& plugin_api, int &r) {
  std::string cache_state_str;
  ImageCacheState<I>* cache_state = nullptr;

  // 默认成功，只有配置冲突或解析错误会将结果改为负值。
  r = 0;
  // 脏缓存位提示可能需要恢复本地日志，并不直接给出待回写字节数。
  bool dirty_cache = plugin_api.test_image_features(image_ctx, RBD_FEATURE_DIRTY_CACHE);
  // 未置位时不读取旧状态，置位时也只使用读出的字符串判断有无内容。
  if (dirty_cache) {
    cls_client::metadata_get(&image_ctx->md_ctx, image_ctx->header_oid,
                             PERSISTENT_CACHE_STATE, &cache_state_str);
  }

  ldout(image_ctx->cct, 20) << "image_cache_state: " << cache_state_str << dendl;

  // 先检查编译支持及模式开关，再叠加镜像自身的限制。
  bool pwl_enabled = cache::util::is_pwl_enabled(*image_ctx);
  bool cache_desired = pwl_enabled;
  // 只读镜像不能建立写日志。
  cache_desired &= !image_ctx->read_only;
  // 迁移中或启用镜像日志的镜像不接入此缓存。
  cache_desired &= !plugin_api.test_image_features(image_ctx, RBD_FEATURE_MIGRATING);
  cache_desired &= !plugin_api.test_image_features(image_ctx, RBD_FEATURE_JOURNALING);
  // 排除旧格式镜像。
  cache_desired &= !image_ctx->old_format;

  // 无旧缓存依赖且无需启用时返回空指针和成功码。
  if (!dirty_cache && !cache_desired) {
    ldout(image_ctx->cct, 20) << "Do not desire to use image cache." << dendl;
  // 已有脏缓存标记时不能静默绕开被禁用的缓存。
  } else if (dirty_cache && !cache_desired) {
    lderr(image_ctx->cct) << "There's a dirty cache, but PWL cache is disabled."
                          << dendl;
    r = -EINVAL;
  // 启用条件满足且没有可读状态内容时按配置新建，即使特性位已置位。
  }else if ((!dirty_cache || cache_state_str.empty()) && cache_desired) {
    cache_state = new ImageCacheState<I>(image_ctx, plugin_api);
    // 从当前配置取模式，暂不声明本地文件存在。
    cache_state->init_from_config();
  } else {
    // 剩余路径要求存在非空的旧缓存描述。
    ceph_assert(!cache_state_str.empty());
    json_spirit::mValue json_root;
    // JSON 语法错误直接拒绝恢复，避免覆盖无法解释的旧日志。
    if (!json_spirit::read(cache_state_str.c_str(), json_root)) {
      lderr(image_ctx->cct) << "failed to parse cache state" << dendl;
      r = -EINVAL;
      return nullptr;
    }
    cache_state = new ImageCacheState<I>(image_ctx, plugin_api);
    // 字段解码失败时释放只填了一部分的对象并返回参数错误。
    if (!cache_state->init_from_metadata(json_root)) {
      delete cache_state;
      r = -EINVAL;
      return nullptr;
    }
    // 旧记录明确表示文件已移除时，重新采用当前配置。
    if (!cache_state->present) {
      cache_state->init_from_config();
    }
  }
  // 非空描述由调用方接管，仍需另行验证主机归属。
  return cache_state;
}

// 丢弃路径只尝试找回旧文件信息，允许解析不完整。
template <typename I>
ImageCacheState<I>* ImageCacheState<I>::get_image_cache_state(
    I* image_ctx, plugin::Api<I>& plugin_api) {
  ImageCacheState<I>* cache_state = nullptr;
  string cache_state_str;
  // 不依赖脏缓存位，直接查询镜像头上的状态键。
  cls_client::metadata_get(&image_ctx->md_ctx, image_ctx->header_oid,
			   PERSISTENT_CACHE_STATE, &cache_state_str);
  // 只有非空内容才分配描述，空内容让调用方跳过删键阶段。
  if (!cache_state_str.empty()) {
    // ignore errors, best effort
    cache_state = new ImageCacheState<I>(image_ctx, plugin_api);
    json_spirit::mValue json_root;
    // 语法错误仍返回默认描述，使调用方能继续清除状态键。
    if (!json_spirit::read(cache_state_str.c_str(), json_root)) {
      lderr(image_ctx->cct) << "failed to parse cache state" << dendl;
    } else {
      // 此处忽略字段解析返回值，因此非空对象不保证所有字段有效。
      cache_state->init_from_metadata(json_root);
    }
  }
  return cache_state;
}

// 按短主机名限制现存缓存的接管范围。
template <typename I>
bool ImageCacheState<I>::is_valid() {
  // 只有记录指向已有文件时才要求主机一致。
  if (this->present &&
      (host.compare(ceph_get_short_hostname()) != 0)) {
    auto cleanstring = "dirty";
    // 干净标记仅影响提示内容，不能放宽跨机限制。
    if (this->clean) {
      cleanstring = "clean";
    }
    lderr(m_image_ctx->cct) << "An image cache (PWL) remains on another host "
                            << host << " which is " << cleanstring
                            << ". Flush/close the image there to remove the "
                            << "image cache" << dendl;
    return false;
  }
  // 未建池或同机时通过，路径存在性由打开流程另查。
  return true;
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::ImageCacheState<librbd::ImageCtx>;
