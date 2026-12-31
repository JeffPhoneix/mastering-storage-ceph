// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/algorithm/string.hpp>
#include <boost/lexical_cast.hpp>

#include "librbd/Utils.h"
#include "include/random.h"
#include "include/rbd_types.h"
#include "include/stringify.h"
#include "include/neorados/RADOS.hpp"
#include "include/rbd/features.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Features.h"

#include <boost/algorithm/string/predicate.hpp>
#include <bitset>
#include <random>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::util::" << __func__ << ": "

namespace librbd {
namespace util {
namespace {

// 迁移配置用此前缀区分 MON 中的键名和直接给出的值。
const std::string CONFIG_KEY_URI_PREFIX{"config://"};

// 把默认静默策略映射为公开快照接口接受的标志。
uint32_t quiesce_mode_to_snap_create_flags(const std::string& mode) {
  // 零标志仍要求通知客户端进入静默状态，且保留通知错误。
  if (mode == "required") {
    return 0;
  } else if (mode == "ignore-error") {
    // 仍然发出静默通知，但允许创建流程忽略静默错误。
    return RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR;
  } else if (mode == "skip") {
    // 跳过静默通知，客户端不会收到本轮静默请求。
    return RBD_SNAP_CREATE_SKIP_QUIESCE;
  } else {
    // 配置应已限定可选值，遇到未知模式直接终止。
    ceph_abort_msg("invalid rbd_default_snapshot_quiesce_mode");
  }
}

} // anonymous namespace

// 按组标识定位组头，组名变化不影响这个对象名。
const std::string group_header_name(const std::string &group_id)
{
  return RBD_GROUP_HEADER_PREFIX + group_id;
}

// 先用镜像名找到存放镜像标识的映射对象。
const std::string id_obj_name(const std::string &name)
{
  return RBD_ID_PREFIX + name;
}

// 新格式用稳定的镜像标识拼出头对象名。
const std::string header_name(const std::string &image_id)
{
  return RBD_HEADER_PREFIX + image_id;
}

// 旧格式直接在镜像名后追加头对象后缀。
const std::string old_header_name(const std::string &image_name)
{
  return image_name + RBD_SUFFIX;
}

// 用实例地址区分进程内同名锁，地址不参与远端锁协议。
std::string unique_lock_name(const std::string &name, void *address) {
  return name + " (" + stringify(address) + ")";
}

// 把 RADOS 异步结果转交给调用方传入的完成上下文。
librados::AioCompletion *create_rados_callback(Context *on_finish) {
  return create_rados_callback<Context, &Context::complete>(on_finish);
}

// also used for group and group snapshot ids
// 为新建镜像或组生成候选标识，此处不查询目录也不预留名称。
std::string generate_image_id(librados::IoCtx &ioctx) {
  // 借用目标池所在的集群连接取得客户端身份。
  librados::Rados rados(ioctx);

  // 同一客户端可创建多个镜像，实例号只提供标识的前半部分。
  uint64_t bid = rados.get_instance_id();
  // 每次调用独立播种，再从完整的无符号 32 位区间取随机后缀。
  std::mt19937 generator{random_device_t{}()};
  std::uniform_int_distribution<uint32_t> distribution{0, 0xFFFFFFFF};
  uint32_t extra = distribution(generator);

  std::ostringstream bid_ss;
  // 两段均按十六进制直接拼接，不补齐固定宽度。
  bid_ss << std::hex << bid << std::hex << extra;
  std::string id = bid_ss.str();

  // ensure the image id won't overflow the fixed block name size
  // 超长时从左侧截去高位，保留末尾的随机部分。
  if (id.length() > RBD_MAX_IMAGE_ID_LENGTH) {
    id = id.substr(id.length() - RBD_MAX_IMAGE_ID_LENGTH);
  }

  return id;
}

// 从集群上下文读取创建镜像时使用的默认特性集合。
uint64_t get_rbd_default_features(CephContext* cct)
{
  auto value = cct->_conf.get_val<std::string>("rbd_default_features");
  // 交给特性解析器生成位掩码，此处不接收解析说明。
  return librbd::rbd_features_from_string(value, nullptr);
}


// 复制镜像时每次检查一块，只有一段待写数据齐备时才返回真。
bool calc_sparse_extent(const bufferptr &bp,
                        size_t sparse_size,
                        uint64_t length,
                        size_t *write_offset,
                        size_t *write_length,
                        size_t *offset) {
  size_t extent_size;
  // 扫描游标和长度都以缓冲区内的字节计，尾块只取剩余部分。
  if (*offset + sparse_size > length) {
    extent_size = length - *offset;
  } else {
    // 调用方已把零粒度替换为目标对象大小，正常块可按粒度前进。
    extent_size = sparse_size;
  }

  // 共享原缓冲区的这一段数据，避免为了判零再复制一份。
  bufferptr extent(bp, *offset, extent_size);
  // 先消费本块，即使它是分隔两段数据的全零块也不会再扫描。
  *offset += extent_size;

  // 只有整块全零才可跳过，块内的零字节仍随非零数据写出。
  bool extent_is_zero = extent.is_zero();
  if (!extent_is_zero) {
    // 连续非零块合并为一次目标镜像写入。
    *write_length += extent_size;
  }
  // 尚无待写数据时，跳过前导零块并同步移动写入起点。
  if (extent_is_zero && *write_length == 0) {
    *write_offset += extent_size;
  }

  // 遇零块或到达末尾才交出非空段，分隔零块不计入写长。
  if ((extent_is_zero || *offset == length) && *write_length != 0) {
    // 调用方取走该段后用当前游标重置写起点，并清零累计长度。
    return true;
  }
  // 可能还在累积非零块，调用方仍按游标判断是否继续。
  return false;
}

// 只识别配置覆盖键的形式，允许覆盖的选项和值由上层校验。
bool is_metadata_config_override(const std::string& metadata_key,
                                 std::string* config_key) {
  size_t prefix_len = librbd::ImageCtx::METADATA_CONF_PREFIX.size();
  // 前缀后至少还要有一个字符，单独的 conf_ 不算配置项。
  if (metadata_key.size() > prefix_len &&
      metadata_key.compare(0, prefix_len,
                           librbd::ImageCtx::METADATA_CONF_PREFIX) == 0) {
    // 去掉元数据前缀后才得到配置系统使用的选项名。
    *config_key = metadata_key.substr(prefix_len,
                                      metadata_key.size() - prefix_len);
    return true;
  }
  // 普通元数据不改写输出字符串。
  return false;
}

// 沿用源连接为指定池建立独立的对象访问上下文。
int create_ioctx(librados::IoCtx& src_io_ctx, const std::string& pool_desc,
                 int64_t pool_id,
                 const std::optional<std::string>& pool_namespace,
                 librados::IoCtx* dst_io_ctx) {
  auto cct = (CephContext *)src_io_ctx.cct();

  librados::Rados rados(src_io_ctx);
  // 按数值池标识打开，池描述仅用于区分错误来源。
  int r = rados.ioctx_create2(pool_id, *dst_io_ctx);
  // 池可能已被删除，保留不存在的错误供调用方判断。
  if (r == -ENOENT) {
    ldout(cct, 1) << pool_desc << " pool " << pool_id << " no longer exists"
                  << dendl;
    return r;
  } else if (r < 0) {
    // 其他打开错误也原样返回，失败时不设置目标命名空间。
    lderr(cct) << "error accessing " << pool_desc << " pool " << pool_id
               << dendl;
    return r;
  }

  // 未指定时继承源命名空间，显式空串则选择默认命名空间。
  dst_io_ctx->set_namespace(
    pool_namespace ? *pool_namespace : src_io_ctx.get_namespace());
  // 源上下文允许池满时仍尝试提交，目标也沿用该设置。
  if (src_io_ctx.get_pool_full_try()) {
    dst_io_ctx->set_pool_full_try();
  }
  return 0;
}

// 将公开快照标志转成内部通知策略，同时拒绝非法组合。
int snap_create_flags_api_to_internal(CephContext *cct, uint32_t api_flags,
                                      uint64_t *internal_flags) {
  // 从空掩码开始累加，调用方只能在返回成功后使用结果。
  *internal_flags = 0;

  // 跳过静默和忽略静默错误互斥，每次最多消费一个标志。
  if (api_flags & RBD_SNAP_CREATE_SKIP_QUIESCE) {
    *internal_flags |= SNAP_CREATE_FLAG_SKIP_NOTIFY_QUIESCE;
    // 仅清除已转换的位，以便末尾统一识别剩余输入。
    api_flags &= ~RBD_SNAP_CREATE_SKIP_QUIESCE;
  } else if (api_flags & RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR) {
    // 仍需发送静默通知，只改变通知失败后的处理方式。
    *internal_flags |= SNAP_CREATE_FLAG_IGNORE_NOTIFY_QUIESCE_ERROR;
    api_flags &= ~RBD_SNAP_CREATE_IGNORE_QUIESCE_ERROR;
  }

  // 同时指定两种策略时会剩下忽略静默错误的标志，和未知位一样被拒绝。
  if (api_flags != 0) {
    lderr(cct) << "invalid snap create flags: "
                     << std::bitset<32>(api_flags) << dendl;
    return -EINVAL;
  }

  return 0;
}

// 单镜像快照读取镜像配置视图，可反映镜像级覆盖。
uint32_t get_default_snap_create_flags(ImageCtx *ictx) {
  auto mode = ictx->config.get_val<std::string>(
      "rbd_default_snapshot_quiesce_mode");

  return quiesce_mode_to_snap_create_flags(mode);
}

// 组快照从组所在连接读取统一策略，不逐个查询成员镜像。
uint32_t get_default_snap_create_flags(librados::IoCtx& group_ioctx) {
  auto cct = reinterpret_cast<CephContext*>(group_ioctx.cct());
  auto mode = cct->_conf.get_val<std::string>(
      "rbd_default_snapshot_quiesce_mode");

  return quiesce_mode_to_snap_create_flags(mode);
}

// 把可选的写快照序号和快照列表转换为 SnapContext。
SnapContext get_snap_context(
    const std::optional<
      std::pair<std::uint64_t,
                std::vector<std::uint64_t>>>& write_snap_context) {
  SnapContext snapc;
  // 未提供写快照上下文时保留默认值。
  if (write_snap_context) {
    // 保留原序号和列表顺序，复制后不再依赖输入容器。
    snapc = SnapContext{write_snap_context->first,
                        {write_snap_context->second.begin(),
                         write_snap_context->second.end()}};
  }
  return snapc;
}

// 为本进程的异步操作分配序号，远端另用客户端身份区分来源。
uint64_t reserve_async_request_id() {
  static std::atomic<uint64_t> async_request_seq = 0;

  // 原子前置递增使并发调用各取一个序号，首次返回一。
  return ++async_request_seq;
}

// 只检查引用前缀，不访问 MON 验证键是否存在。
bool is_config_key_uri(const std::string& uri) {
  return boost::starts_with(uri, CONFIG_KEY_URI_PREFIX);
}

// 同步向 MON 读取配置键，成功后才覆盖调用方的输出值。
int get_config_key(librados::Rados& rados, const std::string& uri,
                   std::string* value) {
  auto cct = reinterpret_cast<CephContext*>(rados.cct());

  // 直接值不能当作配置键查询，避免向 MON 发送无效请求。
  if (!is_config_key_uri(uri)) {
    return -EINVAL;
  }

  // 去掉 URI 前缀，命令只携带存储在 MON 上的键名。
  std::string key = uri.substr(CONFIG_KEY_URI_PREFIX.size());
  std::string cmd =
    "{"
      "\"prefix\": \"config-key get\", "
      "\"key\": \"" + key + "\""
    "}";

  bufferlist in_bl;
  bufferlist out_bl;
  // 查询无需输入数据，取命令的二进制输出而非状态描述。
  int r = rados.mon_command(std::move(cmd), std::move(in_bl), &out_bl, nullptr);
  // 查询失败时保留原错误码和输出值，便于上层中止迁移准备。
  if (r < 0) {
    lderr(cct) << "failed to retrieve MON config key " << key << ": "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 按实际字节数构造结果，嵌入的空字符不会截断内容。
  *value = std::string(out_bl.c_str(), out_bl.length());
  return 0;
}

} // namespace util
} // namespace librbd
