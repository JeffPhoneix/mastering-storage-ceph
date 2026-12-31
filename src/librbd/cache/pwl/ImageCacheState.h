// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CACHE_RWL_IMAGE_CACHE_STATE_H
#define CEPH_LIBRBD_CACHE_RWL_IMAGE_CACHE_STATE_H

#include "json_spirit/json_spirit.h"
#include "librbd/ImageCtx.h"
#include "librbd/cache/Types.h"
#include <string>

namespace ceph {
  class Formatter;
}

namespace librbd {

namespace plugin { template <typename> struct Api; }

namespace cache {
namespace pwl {

// 保存镜像头中的本地日志描述及运行时统计快照。
template <typename ImageCtxT = ImageCtx>
class ImageCacheState {
private:
  // 借用镜像上下文定位元数据并获取所有权锁。
  ImageCtxT* m_image_ctx;
  // 通过插件接口查询镜像特性和提交元数据修改。
  plugin::Api<ImageCtxT>& m_plugin_api;
public:
  // 表示镜像记录指向已有日志池，打开前仍需检查文件。
  bool present = false;
  // 表示没有有效日志条目，已回写条目也可能仍占用空间。
  bool empty = true;
  // 表示缓存记录为干净，不能据此推断日志池为空。
  bool clean = true;
  // 记录创建缓存的短主机名，用于拒绝跨机接管。
  std::string host;
  // 本地日志文件路径，重开时沿用原值。
  std::string path;
  // 持久化的后端名称决定旧文件的解释方式。
  std::string mode;
  // 缓存描述中的字节容量，实际打开前还会对齐。
  uint64_t size = 0;
  /* After reloading, the following data does not need to be read,
   * but recalculated. */
  // 本次生成状态快照的时间，写入时取整秒。
  utime_t stats_timestamp;
  // 日志已分配的空间字节数，可能包含对齐开销。
  uint64_t allocated_bytes = 0;
  // 缓存有效数据的字节数，重复写只需保存模式数据。
  uint64_t cached_bytes = 0;
  // 尚待回写的逻辑字节数，包含丢弃影响的范围。
  uint64_t dirty_bytes = 0;
  // 分配上限减去已分配字节数，区别于文件系统剩余空间。
  uint64_t free_bytes = 0;
  // 全部由日志满足的读请求计数。
  uint64_t hits_full = 0;
  // 同时包含命中和缺口的读请求计数。
  uint64_t hits_partial = 0;
  // 总读请求数扣除全命中和部分命中后的差值。
  uint64_t misses = 0;
  // 由缓存满足的读字节总量。
  uint64_t hit_bytes = 0;
  // 从总读字节数扣除命中字节得到的缺口总量。
  uint64_t miss_bytes = 0;

  // 创建空描述，具体字段随后由配置或持久记录填充。
  ImageCacheState(ImageCtxT* image_ctx, plugin::Api<ImageCtxT>& plugin_api)
      : m_image_ctx(image_ctx), m_plugin_api(plugin_api) {}

  // 销毁描述不删除日志文件，也不清除镜像元数据。
  ~ImageCacheState() {}

  // 解析持久化模式名，后端是否可用由初始化请求判断。
  ImageCacheType get_image_cache_mode() const {
    // 保留对历史模式名的识别，以便上层报告不支持。
    if (mode == "rwl") {
      return IMAGE_CACHE_TYPE_RWL;
    // 当前 SSD 模式按精确字符串匹配。
    } else if (mode == "ssd") {
      return IMAGE_CACHE_TYPE_SSD;
    }
    // 未知名称不能隐式选择一种日志格式。
    return IMAGE_CACHE_TYPE_UNKNOWN;
  }

  // 初始化尚未创建文件的配置状态。
  void init_from_config();
  // 只恢复打开日志必需的字段，读取失败可能已填入部分字段。
  bool init_from_metadata(json_spirit::mValue& json_root);

  // 调用者持锁传入，快照序列化后该锁会被释放。
  void write_image_cache_state(std::unique_lock<ceph::mutex>& locker,
                               Context *on_finish);

  // 异步删除状态键，特性位由调用方单独维护。
  void clear_image_cache_state(Context *on_finish);

  // 打开时使用，空返回需结合输出错误码区分跳过与失败。
  static ImageCacheState<ImageCtxT>* create_image_cache_state(
    ImageCtxT* image_ctx, plugin::Api<ImageCtxT>& plugin_api, int &r);

  // 丢弃时尽力获取旧状态，不做启用条件和主机校验。
  static ImageCacheState<ImageCtxT>* get_image_cache_state(
    ImageCtxT* image_ctx, plugin::Api<ImageCtxT>& plugin_api);

  // 仅检查现存缓存的主机归属，不探测文件可读性。
  bool is_valid();
};

} // namespace pwl
} // namespace cache
} // namespace librbd

extern template class librbd::cache::pwl::ImageCacheState<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_CACHE_RWL_IMAGE_CACHE_STATE_H
