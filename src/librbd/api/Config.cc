// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Config.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/api/PoolMetadata.h"
#include "librbd/image/GetMetadataRequest.h"
#include <algorithm>
#include <boost/algorithm/string/predicate.hpp>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Config: " << __func__ << ": "

namespace librbd {
namespace api {

namespace {

// 池元数据每次最多取六十四个键，满页才继续查找。
const uint32_t MAX_KEYS = 64;

// 键借用配置模式中的名称，值保存配置文本和最终生效来源。
typedef std::map<std::string_view, std::pair<std::string, config_source_t>> Parent;

// 两级覆盖都排除这些选项，包含用于通知客户端的时间戳。
static std::set<std::string_view> EXCLUDE_OPTIONS {
    "rbd_auto_exclusive_lock_until_manual_request",
    "rbd_default_format",
    "rbd_default_pool",
    "rbd_discard_on_zeroed_write_same",
    "rbd_op_thread_timeout",
    "rbd_op_threads",
    "rbd_tracing",
    "rbd_validate_names",
    "rbd_validate_pool",
    "rbd_mirror_pool_replayers_refresh_interval",
    "rbd_config_pool_override_update_timestamp"
  };
// 镜像级额外排除创建布局及日志参数等选项。
static std::set<std::string_view> EXCLUDE_IMAGE_OPTIONS {
    "rbd_default_clone_format",
    "rbd_default_data_pool",
    "rbd_default_features",
    "rbd_default_format",
    "rbd_default_order",
    "rbd_default_stripe_count",
    "rbd_default_stripe_unit",
    "rbd_journal_order",
    "rbd_journal_pool",
    "rbd_journal_splay_width"
  };

// 先按作用域建立可用名称集合，需要取值时再读取覆盖项。
struct Options : Parent {
  // 独立的池上下文用于读取默认命名空间中的池级配置。
  librados::IoCtx m_io_ctx;

  // 布尔值为真时只保留允许应用到单个镜像的配置。
  Options(librados::IoCtx& io_ctx, bool image_apply_only_options) {
    // 复制上下文后再切换命名空间，避免改变调用方的访问目标。
    m_io_ctx.dup(io_ctx);
    // 所有命名空间中的镜像共用默认命名空间的池覆盖。
    m_io_ctx.set_namespace("");

    // 从同一集群连接取得进程配置和选项定义。
    CephContext *cct = reinterpret_cast<CephContext *>(m_io_ctx.cct());

    // 分开识别通用块设备配置与镜像复制服务配置。
    const std::string rbd_key_prefix("rbd_");
    const std::string rbd_mirror_key_prefix("rbd_mirror_");
    // 使用已注册的配置定义限制可识别名称。
    auto& schema = cct->_conf.get_schema();
    // 每项先过滤作用域，再为允许的键预留值和来源。
    for (auto& pair : schema) {
      // 跳过其他子系统的配置。
      if (!boost::starts_with(pair.first, rbd_key_prefix)) {
        continue;
      // 公共禁用表优先于池和镜像各自的筛选。
      } else if (EXCLUDE_OPTIONS.count(pair.first) != 0) {
        continue;
      // 只在镜像视图中过滤创建默认值等池级选项。
      } else if (image_apply_only_options &&
                 EXCLUDE_IMAGE_OPTIONS.count(pair.first) != 0) {
        continue;
      // 复制服务前缀下的参数也不允许单镜像覆盖。
      } else if (image_apply_only_options &&
                 boost::starts_with(pair.first, rbd_mirror_key_prefix)) {
        continue;
      }

      // 仅登记名称，使名称检查无需访问池元数据。
      insert({pair.first, {}});
    }
  }

  // 以进程当前配置为底，再按键覆盖池中显式设置的值。
  int init() {
    CephContext *cct = (CephContext *)m_io_ctx.cct();

    // 逐个填充已筛选的配置项，未被覆盖者保留这份值。
    for (auto& [k,v] : *this) {
      // 从进程配置读取文本，可能已包含集群配置的修改。
      int r = cct->_conf.get_val(k, &v.first);
      // 名称均来自同一配置模式，读取失败违反这里的前提。
      ceph_assert(r == 0);
      // 初始来源统一标为配置，后续命中池键时一起替换。
      v.second = RBD_CONFIG_SOURCE_CONFIG;
    }

    // 从配置前缀之后开始按键序读取，跳过更早的普通元数据。
    std::string last_key = ImageCtx::METADATA_CONF_PREFIX;
    bool more_results = true;

    // 满页且仍处于配置键范围时才需要下一轮。
    while (more_results) {
      std::map<std::string, bufferlist> pairs;

      // 从池信息对象读取游标之后的一页原始键值。
      int r = librbd::api::PoolMetadata<>::list(m_io_ctx, last_key, MAX_KEYS,
                                                &pairs);
      // 读取失败不能把已读的部分覆盖当作完整配置。
      if (r < 0) {
        return r;
      }

      // 空页没有可推进的末键，立即结束。
      if (pairs.empty()) {
        break;
      }

      // 短页表示到达末尾，满页则以最后一个键续查。
      more_results = (pairs.size() == MAX_KEYS);
      last_key = pairs.rbegin()->first;

      // 逐项剥离元数据前缀，查找实际配置名。
      for (auto kv : pairs) {
        std::string key;
        // 键有序，离开配置前缀范围后无需再读后续页。
        if (!util::is_metadata_config_override(kv.first, &key)) {
          more_results = false;
          break;
        }
        // 只接受构造时登记的键，忽略未知或作用域不符的覆盖。
        auto it = find(key);
        // 命中后连同来源一起替换进程值。
        if (it != end()) {
          // 按缓冲区实际字节数构造文本，避免依赖结尾空字符。
          it->second = {{kv.second.c_str(), kv.second.length()},
                        RBD_CONFIG_SOURCE_POOL};
        }
      }
    }
    return 0;
  }
};

} // anonymous namespace

// 仅用池级名称集合验证覆盖键是否合法。
template <typename I>
bool Config<I>::is_option_name(librados::IoCtx& io_ctx,
                               const std::string &name) {
  // 关闭镜像专属限制，保留允许的池级默认参数。
  Options opts(io_ctx, false);

  // 命中只说明名称可用，配置值由写入者另行验证。
  return (opts.find(name) != opts.end());
}

// 枚举池级可见的配置值及其来源。
template <typename I>
int Config<I>::list(librados::IoCtx& io_ctx,
                    std::vector<config_option_t> *options) {
  // 准备池级候选集，包含仅影响后续创建的选项。
  Options opts(io_ctx, false);

  // 先合并进程值和池覆盖。
  int r = opts.init();
  // 初始化失败时尚未向调用方追加任何选项。
  if (r < 0) {
    return r;
  }

  // 按配置名顺序导出，保留输出向量中原有内容。
  for (auto& [k,v] : opts) {
    // 将借用的名称复制为结果自行持有的字符串。
    options->push_back({std::string{k}, v.first, v.second});
  }

  return 0;
}

// 按镜像作用域校验名称，无需读取镜像头。
template <typename I>
bool Config<I>::is_option_name(I *image_ctx, const std::string &name) {
  // 取元数据池的配置模式并启用镜像级过滤。
  Options opts(image_ctx->md_ctx, true);

  // 未登记的名称即使带有配置前缀也不允许覆盖。
  return (opts.find(name) != opts.end());
}

// 以池级合并结果为基础叠加镜像头里的配置。
template <typename I>
int Config<I>::list(I *image_ctx, std::vector<config_option_t> *options) {
  CephContext *cct = image_ctx->cct;
  // 先剔除不允许单镜像使用的选项。
  Options opts(image_ctx->md_ctx, true);

  // 在默认命名空间加载池覆盖，建立镜像缺省值。
  int r = opts.init();
  // 底层配置读取失败时不继续构造镜像视图。
  if (r < 0) {
    return r;
  }

  // 本地结果表和条件对象都需存活到异步读取结束。
  std::map<std::string, bufferlist> pairs;
  C_SaferCond ctx;
  // 保留镜像自身的命名空间，从头对象过滤内部键并取全部配置前缀项。
  auto req = image::GetMetadataRequest<I>::create(
    image_ctx->md_ctx, image_ctx->header_oid, true,
    ImageCtx::METADATA_CONF_PREFIX, ImageCtx::METADATA_CONF_PREFIX, 0U, &pairs,
    &ctx);
  // 请求内部负责翻页，最终通过条件对象通知。
  req->send();

  // 等读取结束后才能遍历结果表。
  r = ctx.wait();
  // 读取失败直接返回，避免只交付池级视图。
  if (r < 0) {
    lderr(cct) << "failed reading image metadata: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 逐个检查镜像元数据中的配置覆盖。
  for (auto kv : pairs) {
    std::string key;
    // 去掉配置前缀，遇到非配置键结束扫描。
    if (!util::is_metadata_config_override(kv.first, &key)) {
      break;
    }
    // 用去掉前缀的名称查找已允许的镜像选项。
    auto it = opts.find(key);
    // 不让未知元数据扩展可配置集合。
    if (it != opts.end()) {
      // 镜像文本及来源同时覆盖此前的池值或进程值。
      it->second = {{kv.second.c_str(), kv.second.length()},
                    RBD_CONFIG_SOURCE_IMAGE};
    }
  }

  // 合并完成后才按名称顺序追加结果。
  for (auto& [k,v] : opts) {
    // 复制名称及最终来源，使结果独立于临时选项表。
    options->push_back({std::string{k}, v.first, v.second});
  }

  return 0;
}

// 尽力将池级显式覆盖应用到调用者提供的配置副本。
template <typename I>
void Config<I>::apply_pool_overrides(librados::IoCtx& io_ctx,
                                     ConfigProxy* config) {
  CephContext *cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  // 使用池级筛选规则，允许创建参数参与覆盖。
  Options opts(io_ctx, false);
  // 完整读完覆盖项再修改目标配置。
  int r = opts.init();
  // 初始化失败只记日志，目标仍保持调用前状态。
  if (r < 0) {
    lderr(cct) << "failed to read pool config overrides: " << cpp_strerror(r)
               << dendl;
    return;
  }

  // 逐项检查来源，避免用进程值重置调用方的其他设置。
  for (auto& [k,v] : opts) {
    // 只有池元数据命中的值需要写入。
    if (v.second == RBD_CONFIG_SOURCE_POOL) {
      // 通过配置代理解析并应用文本值。
      r = config->set_val(k, v.first);
      // 单项失败不回滚已成功的项，也不妨碍后续项继续应用。
      if (r < 0) {
        lderr(cct) << "failed to override pool config " << k << "="
                   << v.first << ": " << cpp_strerror(r) << dendl;
      }
    }
  }
}

} // namespace api
} // namespace librbd

// 为常规镜像上下文生成配置接口。
template class librbd::api::Config<librbd::ImageCtx>;
