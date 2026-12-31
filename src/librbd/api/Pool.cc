// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Pool.h"
#include "include/rados/librados.hpp"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "common/Throttle.h"
#include "cls/rbd/cls_rbd_client.h"
#include "osd/osd_types.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/api/Image.h"
#include "librbd/api/Trash.h"
#include "librbd/image/ValidatePoolRequest.h"

#define dout_subsys ceph_subsys_rbd

namespace librbd {
namespace api {

namespace {

#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Pool::ImageStatRequest: " \
                           << __func__ << " " << this << ": " \
                           << "(id=" << m_image_id << "): "

// 每个镜像占一个并发名额，先读头版本再按需读取快照大小。
template <typename I>
class ImageStatRequest {
public:
  // 借用本批镜像编号和累加器，外层等待所有请求结束才返回。
  ImageStatRequest(librados::IoCtx& io_ctx, SimpleThrottle& throttle,
                   const std::string& image_id, bool scan_snaps,
                   std::atomic<uint64_t>* bytes,
                   std::atomic<uint64_t>* max_bytes,
                   std::atomic<uint64_t>* snaps)
    : m_cct(reinterpret_cast<CephContext*>(io_ctx.cct())),
      m_io_ctx(io_ctx), m_throttle(throttle), m_image_id(image_id),
      m_scan_snaps(scan_snaps), m_bytes(bytes), m_max_bytes(max_bytes),
      m_snaps(snaps) {
    // 在提交头读取前申请名额，达到上限时暂停创建后续请求。
    m_throttle.start_op();
  }

  // 从头对象开始收集单个镜像的统计信息。
  void send() {
    // 先确定当前大小以及需要枚举的快照编号。
    get_head();
  }

protected:
  // 结束本镜像的统计并归还名额，此后请求自行销毁。
  void finish(int r) {
    // 每个请求只在收尾时累加一次所见最大大小，错误另行汇总。
    (*m_max_bytes) += m_max_size;
    // 先发布计数再唤醒等待者，外层据状态决定是否输出。
    m_throttle.end_op(r);

    // 结束后不能再访问本请求及其借用的计数器。
    delete this;
  }

private:
  // 借用集群上下文供异步错误记录使用。
  CephContext* m_cct;
  // 本批镜像头所在的池及命名空间。
  librados::IoCtx& m_io_ctx;
  // 同一批请求共用的并发限制和错误收集器。
  SimpleThrottle& m_throttle;
  // 引用外层编号数组中的元素，供重读头对象时复用。
  const std::string& m_image_id;
  // 请求最大容量或快照数时需要额外查询快照。
  bool m_scan_snaps;
  // 并发累加各头版本的逻辑字节数。
  std::atomic<uint64_t>* m_bytes;
  // 汇总各镜像在头版本和快照中的最大逻辑字节数。
  std::atomic<uint64_t>* m_max_bytes;
  // 并发累加从快照上下文读到的快照个数。
  std::atomic<uint64_t>* m_snaps;
  // 两阶段复用的对象读取响应，每轮发送前清空。
  bufferlist m_out_bl;

  // 单镜像最大字节数，先由头版本大小初始化。
  uint64_t m_max_size = 0;
  // 保存头读取返回的快照序列和编号列表。
  ::SnapContext m_snapc;

  // 将头大小和可选的快照上下文合并为一次读取。
  void get_head() {
    ldout(m_cct, 15) << dendl;

    librados::ObjectReadOperation op;
    // 特殊快照编号指向当前头版本。
    cls_client::get_size_start(&op, CEPH_NOSNAP);
    // 只统计当前容量时可以跳过快照上下文。
    if (m_scan_snaps) {
      // 将快照查询追加在大小查询之后，解码时须遵循相同顺序。
      cls_client::get_snapcontext_start(&op);
    }

    // 清掉上一轮响应，重试时也从新响应开头解码。
    m_out_bl.clear();
    // 绑定头读取完成函数，异步结果由它接手。
    auto aio_comp = util::create_rados_callback<
      ImageStatRequest<I>, &ImageStatRequest<I>::handle_get_head>(this);
    // 通过镜像编号定位头对象，无需完整打开镜像。
    int r = m_io_ctx.aio_operate(util::header_name(m_image_id), aio_comp, &op,
                                 &m_out_bl);
    // 此处只检查提交成功，读取错误随后从回调传入。
    ceph_assert(r == 0);
    // 释放提交者的完成句柄引用，异步操作仍持有完成路径。
    aio_comp->release();
  }

  // 解析头大小和快照列表，决定是否继续读取历史版本。
  void handle_get_head(int r) {
    ldout(m_cct, 15) << "r=" << r << dendl;

    auto it = m_out_bl.cbegin();
    // 只有对象读取成功才解码响应。
    if (r == 0) {
      uint8_t order;
      // 先取头大小作为后续比较的基准，布局阶数无需参与统计。
      r = cls_client::get_size_finish(&it, &m_max_size, &order);
      // 解码成功立即计入当前容量，重读头时也会再次累加。
      if (r == 0) {
        (*m_bytes) += m_max_size;
      }
    }
    // 仅在请求包含快照上下文且前项成功时继续解析。
    if (m_scan_snaps && r == 0) {
      // 从同一响应的后续字节取得快照编号列表。
      r = cls_client::get_snapcontext_finish(&it, &m_snapc);
      // 成功取到列表就计入快照总数，尚未读取各版本大小。
      if (r == 0) {
        (*m_snaps) += m_snapc.snaps.size();
      }
    }

    // 目录枚举后镜像可能已删除，交由限流器按缺失规则收尾。
    if (r == -ENOENT) {
      finish(r);
      return;
    // 其他读取或解码错误结束当前镜像并上报。
    } else if (r < 0) {
      lderr(m_cct) << "failed to stat image: " << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }

    // 快照序列不合法时不能据此构造批量查询。
    if (!m_snapc.is_valid()) {
      lderr(m_cct) << "snap context is invalid" << dendl;
      // 将无效快照上下文作为输入输出错误上报。
      finish(-EIO);
      return;
    }

    // 由下一阶段判断是否存在需要读取的快照。
    get_snaps();
  }

  // 在同一头对象上批量查询所有已列快照的逻辑大小。
  void get_snaps() {
    // 未请求扫描或列表为空时，头大小就是本轮最大值。
    if (!m_scan_snaps || m_snapc.snaps.empty()) {
      finish(0);
      return;
    }

    ldout(m_cct, 15) << dendl;
    librados::ObjectReadOperation op;
    // 按快照列表顺序为每个编号追加一次大小查询。
    for (auto snap_seq : m_snapc.snaps) {
      cls_client::get_size_start(&op, snap_seq);
    }

    // 头阶段数据已解析完毕，可以复用响应缓冲区。
    m_out_bl.clear();
    // 将第二阶段结果交给快照大小解析函数。
    auto aio_comp = util::create_rados_callback<
      ImageStatRequest<I>, &ImageStatRequest<I>::handle_get_snaps>(this);
    // 一次读取承载多个快照查询，仍沿用原并发名额。
    int r = m_io_ctx.aio_operate(util::header_name(m_image_id), aio_comp, &op,
                                 &m_out_bl);
    // 提交成功不代表所有快照仍存在。
    ceph_assert(r == 0);
    // 交出提交者的引用，等待异步回调接管。
    aio_comp->release();
  }

  // 取头版本与各快照的最大值，发现快照消失时重新读取头。
  void handle_get_snaps(int r) {
    ldout(m_cct, 15) << "r=" << r << dendl;

    auto it = m_out_bl.cbegin();
    // 按提交时的顺序消费响应，每个快照对应一项。
    for ([[maybe_unused]] auto snap_seq : m_snapc.snaps) {
      uint64_t size = 0;
      // 首个错误后不再向前解析响应。
      if (r == 0) {
        uint8_t order;
        // 每次解码取得一个快照的字节大小。
        r = cls_client::get_size_finish(&it, &size, &order);
      }
      // 只保留更大的版本，避免将各历史版本容量相加。
      if (r == 0 && m_max_size < size) {
        m_max_size = size;
      }
    }

    // 快照列表与大小查询之间可能发生删除。
    if (r == -ENOENT) {
      ldout(m_cct, 15) << "out-of-sync metadata" << dendl;
      // 沿用原名额重读头，先前已累加的头容量与快照数未在此扣回。
      get_head();
    // 其他失败不重试，由收尾路径上报。
    } else if (r < 0) {
      lderr(m_cct) << "failed to retrieve snap size: " << cpp_strerror(r)
                   << dendl;
      finish(r);
    } else {
      // 所有大小都已比较，统一计入单镜像最大值。
      finish(0);
    }
  }

};

// 将未请求的统计项转换为空指针，便于后续按需查询。
template <typename I>
void get_pool_stat_option_value(typename Pool<I>::StatOptions* stat_options,
                                rbd_pool_stat_option_t option,
                                uint64_t** value) {
  // 用统计项枚举查找调用者登记的输出地址。
  auto it = stat_options->find(option);
  // 缺项时清空地址，避免沿用上一组结果指针。
  if (it == stat_options->end()) {
    *value = nullptr;
  } else {
    // 命中则借用原地址，直到整批成功才写入。
    *value = it->second;
  }
}

// 对一组镜像并发读取头对象，等待结束后填写已请求的统计项。
template <typename I>
int get_pool_stats(librados::IoCtx& io_ctx, const ConfigProxy& config,
              const std::vector<std::string>& image_ids, uint64_t* image_count,
              uint64_t* provisioned_bytes, uint64_t* max_provisioned_bytes,
              uint64_t* snapshot_count) {

  // 最大容量和快照数量任一被请求都会触发快照扫描。
  bool scan_snaps = ((max_provisioned_bytes != nullptr) ||
                     (snapshot_count != nullptr));

  // 采用池配置的管理并发上限，忽略枚举后对象消失的错误。
  SimpleThrottle throttle(
    config.template get_val<uint64_t>("rbd_concurrent_management_ops"), true);
  // 各请求可能同时回调，三类总量分别用原子变量累加。
  std::atomic<uint64_t> bytes{0};
  std::atomic<uint64_t> max_bytes{0};
  std::atomic<uint64_t> snaps{0};
  // 每个候选编号启动一条独立的头读取链。
  for (auto& image_id : image_ids) {
    // 已知有不可忽略的错误时停止派发，仍须等待已发请求。
    if (throttle.pending_error()) {
      break;
    }

    // 请求借用本批局部计数器并在构造时占用并发名额。
    auto req = new ImageStatRequest<I>(io_ctx, throttle, image_id,
                                       scan_snaps, &bytes, &max_bytes, &snaps);
    // 发起读取，完成回调负责释放请求。
    req->send();
  }

  // 等到所有名额归还后才能读取计数或销毁局部对象。
  int r = throttle.wait_for_ret();
  // 本组失败时不将部分累加值写入输出。
  if (r < 0) {
    return r;
  }

  // 镜像数取候选编号数，包含枚举后才消失的镜像。
  if (image_count != nullptr) {
    *image_count = image_ids.size();
  }
  // 当前容量只来自头版本的大小。
  if (provisioned_bytes != nullptr) {
    *provisioned_bytes = bytes.load();
  }
  // 最大容量为各镜像各自最大值之和。
  if (max_provisioned_bytes != nullptr) {
    *max_provisioned_bytes = max_bytes.load();
  }
  // 仅在调用者登记快照数时回填该计数。
  if (snapshot_count != nullptr) {
    *snapshot_count = snaps.load();
  }

  return 0;
}

} // anonymous namespace

#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Pool: " << __func__ << ": "

// 初始化池中的块设备应用标记、回收站和可选能力校验。
template <typename I>
int Pool<I>::init(librados::IoCtx& io_ctx, bool force) {
  auto cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 10) << dendl;

  // 强制标志只传给应用启用操作。
  int r = io_ctx.application_enable(pg_pool_t::APPLICATION_NAME_RBD, force);
  // 应用标记失败时不继续创建管理对象。
  if (r < 0) {
    lderr(cct) << "failed to enable RBD application: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 非排他创建回收站，已有对象可复用。
  r = io_ctx.create(RBD_TRASH, false);
  // 创建失败不会撤销已启用的应用标记。
  if (r < 0) {
    lderr(cct) << "failed to create trash: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 复制进程配置，避免池级覆盖影响其他池。
  ConfigProxy config{cct->_conf};
  // 尝试叠加允许的池参数，校验开关本身在公共排除表中。
  api::Config<I>::apply_pool_overrides(io_ctx, &config);
  // 禁用校验时准备好回收站即可返回成功。
  if (!config.get_val<bool>("rbd_validate_pool")) {
    return 0;
  }

  // 为异步能力检查准备同步等待点。
  C_SaferCond ctx;
  // 通过专用请求检查池能否支持所需的快照和写入操作。
  auto req = image::ValidatePoolRequest<I>::create(io_ctx, &ctx);
  // 提交后由请求内部推进校验步骤。
  req->send();

  // 返回校验结果，失败不撤销先前的初始化步骤。
  return ctx.wait();
}

// 校验统计项编号并保存结果写入地址。
template <typename I>
int Pool<I>::add_stat_option(StatOptions* stat_options,
                             rbd_pool_stat_option_t option,
                             uint64_t* value) {
  // 普通镜像和回收站分别支持数量、当前容量、最大容量和快照数。
  switch (option) {
  case RBD_POOL_STAT_OPTION_IMAGES:
  case RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES:
  case RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES:
  case RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS:
  case RBD_POOL_STAT_OPTION_TRASH_IMAGES:
  case RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES:
  case RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES:
  case RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS:
    // 插入不替换已有键，重复登记仍返回成功。
    stat_options->emplace(option, value);
    return 0;
  default:
    break;
  }
  // 未识别的统计项返回找不到该选项。
  return -ENOENT;
}

// 分别构造普通镜像和回收站的候选集，按需执行两批统计。
template <typename I>
int Pool<I>::get_stats(librados::IoCtx& io_ctx, StatOptions* stat_options) {
  auto cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ldout(cct, 10) << dendl;

  // 本次统计单独使用进程配置副本。
  ConfigProxy config{cct->_conf};
  // 允许池级设置调整并发管理操作数。
  api::Config<I>::apply_pool_overrides(io_ctx, &config);

  // 两组统计复用这一组输出指针，每轮都重新查表。
  uint64_t* image_count;
  uint64_t* provisioned_bytes;
  uint64_t* max_provisioned_bytes;
  uint64_t* snapshot_count;

  std::vector<trash_image_info_t> trash_entries;
  // 保留正在移除的条目，后面按来源分配到不同组。
  int r = Trash<I>::list(io_ctx, trash_entries, false);
  // 兼容不支持回收站的池，其他枚举错误直接返回。
  if (r < 0 && r != -EOPNOTSUPP) {
    return r;
  }

  // 先取得普通镜像数量的输出地址。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_IMAGES, &image_count);
  // 查找当前头容量的输出地址。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_IMAGE_PROVISIONED_BYTES,
    &provisioned_bytes);
  // 查找包含历史版本的最大容量输出。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_IMAGE_MAX_PROVISIONED_BYTES,
    &max_provisioned_bytes);
  // 确认是否需要普通镜像的快照总数。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_IMAGE_SNAPSHOTS, &snapshot_count);
  // 至少请求一项普通镜像统计时才枚举目录。
  if (image_count != nullptr || provisioned_bytes != nullptr ||
      max_provisioned_bytes != nullptr || snapshot_count != nullptr) {
    typename Image<I>::ImageNameToIds images;
    // 只读取第二版目录，用稳定编号查询头对象。
    int r = Image<I>::list_images_v2(io_ctx, &images);
    // 目录查询失败时无法构造本组候选集。
    if (r < 0) {
      return r;
    }

    std::vector<std::string> image_ids;
    // 为目录镜像及可能归入本组的回收站条目预留空间。
    image_ids.reserve(images.size() + trash_entries.size());
    // 从名称映射中移出编号，统计阶段不依赖镜像名称。
    for (auto& it : images) {
      image_ids.push_back(std::move(it.second));
    }
    // 检查回收站中仍应归入普通镜像统计的记录。
    for (auto& it : trash_entries) {
      // 正在移除的记录计入普通镜像组。
      if (it.source == RBD_TRASH_IMAGE_SOURCE_REMOVING) {
        image_ids.push_back(std::move(it.id));
      }
    }

    // 等待普通镜像组统计完成并写入相应输出。
    r = get_pool_stats<I>(io_ctx, config, image_ids, image_count,
                          provisioned_bytes, max_provisioned_bytes,
                          snapshot_count);
    // 第一组失败时不再发起回收站统计。
    if (r < 0) {
      return r;
    }
  }

  // 将数量输出切换到回收站组。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_TRASH_IMAGES, &image_count);
  // 重新查找回收站头容量地址，缺项会清空旧指针。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_TRASH_PROVISIONED_BYTES,
    &provisioned_bytes);
  // 取回收站各镜像最大容量之和的输出地址。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_TRASH_MAX_PROVISIONED_BYTES,
    &max_provisioned_bytes);
  // 取回收站快照总数的输出地址。
  get_pool_stat_option_value<I>(
    stat_options, RBD_POOL_STAT_OPTION_TRASH_SNAPSHOTS, &snapshot_count);
  // 未登记任何回收站指标时跳过第二批请求。
  if (image_count != nullptr || provisioned_bytes != nullptr ||
      max_provisioned_bytes != nullptr || snapshot_count != nullptr) {

    std::vector<std::string> image_ids;
    image_ids.reserve(trash_entries.size());
    // 遍历先前已取回的条目，无需再次查询回收站。
    for (auto& it : trash_entries) {
      // 排除归入普通镜像组的移除中记录，避免重复计数。
      if (it.source == RBD_TRASH_IMAGE_SOURCE_REMOVING) {
        continue;
      }
      // 其余来源的编号进入回收站统计。
      image_ids.push_back(std::move(it.id));
    }

    // 用独立的累加器统计第二组镜像。
    r = get_pool_stats<I>(io_ctx, config, image_ids, image_count,
                          provisioned_bytes, max_provisioned_bytes,
                          snapshot_count);
    // 第二组失败时第一组已写出的结果不会回滚。
    if (r < 0) {
      return r;
    }
  }

  return 0;
}

} // namespace api
} // namespace librbd

// 为实际镜像类型实例化池操作。
template class librbd::api::Pool<librbd::ImageCtx>;
