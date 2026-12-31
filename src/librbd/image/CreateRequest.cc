// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/CreateRequest.h"
#include "include/ceph_assert.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/ceph_context.h"
#include "cls/rbd/cls_rbd_client.h"
#include "osdc/Striper.h"
#include "librbd/Features.h"
#include "librbd/Journal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/image/Types.h"
#include "librbd/image/ValidatePoolRequest.h"
#include "librbd/journal/CreateRequest.h"
#include "librbd/journal/RemoveRequest.h"
#include "librbd/journal/TypeTraits.h"
#include "librbd/mirror/EnableRequest.h"
#include "journal/Journaler.h"


#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::CreateRequest: " << __func__ \
                           << ": "

namespace librbd {
namespace image {

using util::create_rados_callback;
using util::create_context_callback;

namespace {

// 在登记名称前检查特性组合，此处只验证能力位，不获取运行时锁。
int validate_features(CephContext *cct, uint64_t features) {
  // 客户端无法解释的位以不支持返回。
  if (features & ~RBD_FEATURES_ALL) {
    lderr(cct) << "librbd does not support requested features." << dendl;
    return -ENOSYS;
  }
  // 禁止创建者直接指定由内部操作维护的状态位。
  if ((features & RBD_FEATURES_INTERNAL) != 0) {
    lderr(cct) << "cannot use internally controlled features" << dendl;
    return -EINVAL;
  }
  // 快速差异比较依赖对象映射记录变更状态。
  if ((features & RBD_FEATURE_FAST_DIFF) != 0 &&
      (features & RBD_FEATURE_OBJECT_MAP) == 0) {
    lderr(cct) << "cannot use fast diff without object map" << dendl;
    return -EINVAL;
  }
  // 对象映射要求独占锁特性，以协调写入方对映射的更新。
  if ((features & RBD_FEATURE_OBJECT_MAP) != 0 &&
      (features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0) {
    lderr(cct) << "cannot use object map without exclusive lock" << dendl;
    return -EINVAL;
  }
  // 日志也依赖独占锁，即使没有对象映射仍要检查。
  if ((features & RBD_FEATURE_JOURNALING) != 0 &&
      (features & RBD_FEATURE_EXCLUSIVE_LOCK) == 0) {
    lderr(cct) << "cannot use journaling without exclusive lock" << dendl;
    return -EINVAL;
  }

  return 0;
}

// 校验条带单元字节数和每组对象数能否构成有效布局。
int validate_striping(CephContext *cct, uint8_t order, uint64_t stripe_unit,
                      uint64_t stripe_count) {
  // 两项均为零表示默认布局，只给其中一项则拒绝。
  if ((stripe_unit && !stripe_count) ||
      (!stripe_unit && stripe_count)) {
    lderr(cct) << "must specify both (or neither) of stripe-unit and "
               << "stripe-count" << dendl;
    return -EINVAL;
  // 每个对象必须容纳整数个条带单元。
  } else if (stripe_unit && ((1ull << order) % stripe_unit || stripe_unit > (1ull << order))) {
    lderr(cct) << "stripe unit is not a factor of the object size" << dendl;
    return -EINVAL;
  // 即使可以整除，显式单元也不能小于五百一十二字节。
  } else if (stripe_unit != 0 && stripe_unit < 512) {
    lderr(cct) << "stripe unit must be at least 512 bytes" << dendl;
    return -EINVAL;
  }
  return 0;
}

// 根据布局和容量检查所需的映射项数。
bool validate_layout(CephContext *cct, uint64_t size, file_layout_t &layout) {
  // 对象数超过映射上限时拒绝创建。
  if (!librbd::ObjectMap<>::is_compatible(layout, size)) {
    lderr(cct) << "image size not compatible with object map" << dendl;
    return false;
  }

  return true;
}

// 从宽整数选项读取窄字段，转换本身不检查溢出。
int get_image_option(const ImageOptions &image_options, int option,
                     uint8_t *value) {
  uint64_t large_value;
  int r = image_options.get(option, &large_value);
  // 读取失败时不改输出，让调用方决定默认值。
  if (r < 0) {
    return r;
  }
  // 仅保留低八位，后续范围校验针对转换后的值。
  *value = static_cast<uint8_t>(large_value);
  return 0;
}

} // anonymous namespace

// 校验以二为底的对象字节数指数。
template<typename I>
int CreateRequest<I>::validate_order(CephContext *cct, uint8_t order) {
  // 对象大小限定在 4 KiB 到 32 MiB 之间，越界返回定义域错误。
  if (order > 25 || order < 12) {
    lderr(cct) << "order must be in the range [12, 25]" << dendl;
    return -EDOM;
  }
  return 0;
}

#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::CreateRequest: " << this << " " \
                           << __func__ << ": "

// 合并池配置和显式选项，准备创建与清理共用的对象名。
template<typename I>
CreateRequest<I>::CreateRequest(const ConfigProxy& config, IoCtx &ioctx,
                                const std::string &image_name,
                                const std::string &image_id, uint64_t size,
                                const ImageOptions &image_options,
                                uint32_t create_flags,
                                cls::rbd::MirrorImageMode mirror_image_mode,
                                const std::string &non_primary_global_image_id,
                                const std::string &primary_mirror_uuid,
                                asio::ContextWQ *op_work_queue,
                                Context *on_finish)
  : m_config(config), m_image_name(image_name), m_image_id(image_id),
    m_size(size), m_create_flags(create_flags),
    m_mirror_image_mode(mirror_image_mode),
    m_non_primary_global_image_id(non_primary_global_image_id),
    m_primary_mirror_uuid(primary_mirror_uuid),
    m_op_work_queue(op_work_queue), m_on_finish(on_finish) {

  // 复制元数据池上下文，供异步阶段独立使用。
  m_io_ctx.dup(ioctx);
  m_cct = reinterpret_cast<CephContext *>(m_io_ctx.cct());

  // 按名称定位编号对象，按编号定位镜像头。
  m_id_obj = util::id_obj_name(m_image_name);
  m_header_obj = util::header_name(m_image_id);
  // 新镜像没有快照，映射名对应当前版本。
  m_objmap_name = ObjectMap<>::object_map_name(m_image_id, CEPH_NOSNAP);
  // 非主副本默认强制启用复制，但保留调用者明确指定的跳过策略。
  if (!non_primary_global_image_id.empty() &&
      (m_create_flags & CREATE_FLAG_MIRROR_ENABLE_MASK) == 0) {
    m_create_flags |= CREATE_FLAG_FORCE_MIRROR_ENABLE;
  }

  // 未指定完整集合时才读取配置，并允许按服务端能力缩减特性。
  if (image_options.get(RBD_IMAGE_OPTION_FEATURES, &m_features) != 0) {
    m_features = librbd::rbd_features_from_string(
      m_config.get_val<std::string>("rbd_default_features"), nullptr);
    m_negotiate_features = true;
  }

  uint64_t features_clear = 0;
  uint64_t features_set = 0;
  // 缺省的增删掩码均为零，不改变基础特性。
  image_options.get(RBD_IMAGE_OPTION_FEATURES_CLEAR, &features_clear);
  image_options.get(RBD_IMAGE_OPTION_FEATURES_SET, &features_set);

  // 同时要求开启和关闭的位从两侧剔除，保留基础集合中的值。
  uint64_t features_conflict = features_clear & features_set;
  features_clear &= ~features_conflict;
  features_set &= ~features_conflict;
  // 应用剔除冲突后的增删要求。
  m_features |= features_set;
  m_features &= ~features_clear;

  // 清掉需由布局或状态推导的隐式位，避免直接继承父端内部状态。
  m_features &= ~RBD_FEATURES_IMPLICIT_ENABLE;
  // 只要启用对象映射就重新加入快速差异特性。
  if ((m_features & RBD_FEATURE_OBJECT_MAP) == RBD_FEATURE_OBJECT_MAP) {
      m_features |= RBD_FEATURE_FAST_DIFF;
  }

  // 条带单元缺失或为零时读取配置中的字节数。
  if (image_options.get(RBD_IMAGE_OPTION_STRIPE_UNIT, &m_stripe_unit) != 0 ||
      m_stripe_unit == 0) {
    m_stripe_unit = m_config.get_val<Option::size_t>("rbd_default_stripe_unit");
  }
  // 每组对象数独立回退到默认值。
  if (image_options.get(RBD_IMAGE_OPTION_STRIPE_COUNT, &m_stripe_count) != 0 ||
      m_stripe_count == 0) {
    m_stripe_count = m_config.get_val<uint64_t>("rbd_default_stripe_count");
  }
  // 对象大小指数为零或缺失时才采用池默认指数。
  if (get_image_option(image_options, RBD_IMAGE_OPTION_ORDER, &m_order) != 0 ||
      m_order == 0) {
    m_order = config.get_val<uint64_t>("rbd_default_order");
  }
  // 日志对象大小指数只在读取失败时回退。
  if (get_image_option(image_options, RBD_IMAGE_OPTION_JOURNAL_ORDER,
      &m_journal_order) != 0) {
    m_journal_order = m_config.get_val<uint64_t>("rbd_journal_order");
  }
  // 日志并行写入的对象数由独立宽度选项决定。
  if (get_image_option(image_options, RBD_IMAGE_OPTION_JOURNAL_SPLAY_WIDTH,
                       &m_journal_splay_width) != 0) {
    m_journal_splay_width = m_config.get_val<uint64_t>(
      "rbd_journal_splay_width");
  }
  // 未指定日志位置时沿用配置的日志池。
  if (image_options.get(RBD_IMAGE_OPTION_JOURNAL_POOL, &m_journal_pool) != 0) {
    m_journal_pool = m_config.get_val<std::string>("rbd_journal_pool");
  }
  // 数据对象可与元数据分池，未指定时先查默认数据池。
  if (image_options.get(RBD_IMAGE_OPTION_DATA_POOL, &m_data_pool) != 0) {
    m_data_pool = m_config.get_val<std::string>("rbd_default_data_pool");
  }

  // 将指数换算为对象字节数，供计算映射项数使用。
  m_layout.object_size = 1ull << m_order;
  // 参数不全时先构造整对象单条带布局，稍后仍检查原始参数。
  if (m_stripe_unit == 0 || m_stripe_count == 0) {
    m_layout.stripe_unit = m_layout.object_size;
    m_layout.stripe_count = 1;
  } else {
    // 两项齐全时使用实际条带布局。
    m_layout.stripe_unit = m_stripe_unit;
    m_layout.stripe_count = m_stripe_count;
  }

  // 只有数据池与元数据池不同时才标记分池存储。
  if (!m_data_pool.empty() && m_data_pool != ioctx.get_pool_name()) {
    m_features |= RBD_FEATURE_DATA_POOL;
  } else {
    // 同池时清空名称，池编号保持未指定值。
    m_data_pool.clear();
  }

  // 偏离每组一个整对象的布局才需要二代条带特性。
  if ((m_stripe_unit != 0 && m_stripe_unit != (1ULL << m_order)) ||
      (m_stripe_count != 0 && m_stripe_count != 1)) {
    m_features |= RBD_FEATURE_STRIPINGV2;
  }

  ldout(m_cct, 10) << "name=" << m_image_name << ", "
                   << "id=" << m_image_id << ", "
                   << "size=" << m_size << ", "
                   << "features=" << m_features << ", "
                   << "order=" << (uint64_t)m_order << ", "
                   << "stripe_unit=" << m_stripe_unit << ", "
                   << "stripe_count=" << m_stripe_count << ", "
                   << "journal_order=" << (uint64_t)m_journal_order << ", "
                   << "journal_splay_width="
                   << (uint64_t)m_journal_splay_width << ", "
                   << "journal_pool=" << m_journal_pool << ", "
                   << "data_pool=" << m_data_pool << dendl;
}

// 依次完成本地检查，此阶段失败无需撤销目录。
template<typename I>
void CreateRequest<I>::send() {
  ldout(m_cct, 20) << dendl;

  // 先排除缺少前置能力的特性组合。
  int r = validate_features(m_cct, m_features);
  if (r < 0) {
    complete(r);
    return;
  }

  // 在检查条带之前验证对象大小指数。
  r = validate_order(m_cct, m_order);
  if (r < 0) {
    complete(r);
    return;
  }

  // 使用原始参数才能识别只指定一项的情况。
  r = validate_striping(m_cct, m_order, m_stripe_unit, m_stripe_count);
  if (r < 0) {
    complete(r);
    return;
  }

  // 只有启用对象映射时才受其最大项数约束。
  if (((m_features & RBD_FEATURE_OBJECT_MAP) != 0) &&
      (!validate_layout(m_cct, m_size, m_layout))) {
    complete(-EINVAL);
    return;
  }

  // 校验通过后再解析实际数据池。
  validate_data_pool();
}

// 选择承载数据的池并按配置探测其能力。
template <typename I>
void CreateRequest<I>::validate_data_pool() {
  // 默认复用元数据池，分池时再替换上下文。
  m_data_io_ctx = m_io_ctx;
  // 独立数据池必须解析出可写入镜像头的编号。
  if ((m_features & RBD_FEATURE_DATA_POOL) != 0) {
    librados::Rados rados(m_io_ctx);
    // 通过同一集群连接按名称打开数据池。
    int r = rados.ioctx_create(m_data_pool.c_str(), m_data_io_ctx);
    // 即使禁用能力验证，打开数据池失败也必须返回。
    if (r < 0) {
      lderr(m_cct) << "data pool " << m_data_pool << " does not exist" << dendl;
      complete(r);
      return;
    }
    // 保存编号并让数据对象沿用元数据的命名空间。
    m_data_pool_id = m_data_io_ctx.get_id();
    m_data_io_ctx.set_namespace(m_io_ctx.get_namespace());
  }

  // 禁用探测时直接登记名称。
  if (!m_config.get_val<bool>("rbd_validate_pool")) {
    add_image_to_directory();
    return;
  }

  ldout(m_cct, 15) << dendl;

  auto ctx = create_context_callback<
    CreateRequest<I>, &CreateRequest<I>::handle_validate_data_pool>(this);
  // 由验证请求检查自管理快照和覆盖写支持。
  auto req = ValidatePoolRequest<I>::create(m_data_io_ctx, ctx);
  // 异步验证完成前不抢占镜像名称。
  req->send();
}

// 区分池能力不足与探测出错，均按原错误完成。
template <typename I>
void CreateRequest<I>::handle_validate_data_pool(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 参数错误在此表示池无法满足镜像要求。
  if (r == -EINVAL) {
    lderr(m_cct) << "pool does not support RBD images" << dendl;
    complete(r);
    return;
  } else if (r < 0) {
    lderr(m_cct) << "failed to validate pool: " << cpp_strerror(r) << dendl;
    // 其他验证失败也发生在写入目录之前。
    complete(r);
    return;
  }

  // 开始建立名称与编号之间的索引。
  add_image_to_directory();
}

// 把命名空间状态检查和登记合并为同一对象写操作。
template<typename I>
void CreateRequest<I>::add_image_to_directory() {
  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 非默认命名空间必须仍然可用，防止移除期间新增镜像。
  if (!m_io_ctx.get_namespace().empty()) {
    cls_client::dir_state_assert(&op, cls::rbd::DIRECTORY_STATE_READY);
  }
  // 登记双向索引，此时镜像头尚未创建。
  cls_client::dir_add_image(&op, m_image_name, m_image_id);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_add_image_to_directory>(this);
  // 异步写目录，冲突和状态检查结果由回调接收。
  int r = m_io_ctx.aio_operate(RBD_DIRECTORY, comp, &op);
  // 断言只检查提交成功，随后释放提交方的完成句柄引用。
  ceph_assert(r == 0);
  comp->release();
}

// 只有目录写入成功才承担撤销目录项的责任。
template<typename I>
void CreateRequest<I>::handle_add_image_to_directory(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 同名项属于已有镜像，直接返回冲突。
  if (r == -EEXIST) {
    ldout(m_cct, 5) << "directory entry for image " << m_image_name
                    << " already exists" << dendl;
    complete(r);
    return;
  } else if (!m_io_ctx.get_namespace().empty() && r == -ENOENT) {
    // 非默认命名空间缺失时不隐式创建它。
    ldout(m_cct, 5) << "namespace " << m_io_ctx.get_namespace()
                    << " does not exist" << dendl;
    complete(r);
    return;
  } else if (r < 0) {
    lderr(m_cct) << "error adding image to directory: " << cpp_strerror(r)
                 << dendl;
    // 其他错误包括编号已占用，沿用对象类返回码。
    complete(r);
    return;
  }

  // 目录已登记，再建立按名称直接读取编号的对象。
  create_id_object();
}

// 在一次排他创建中写入镜像编号。
template<typename I>
void CreateRequest<I>::create_id_object() {
  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 已有同名对象时不能覆盖它。
  op.create(true);
  // 把编号写入与对象创建合并提交。
  cls_client::set_id(&op, m_image_id);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_create_id_object>(this);
  // 等待编号对象写入结果再决定是否撤销目录。
  int r = m_io_ctx.aio_operate(m_id_obj, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 编号对象创建失败时只回滚本次已写入的目录项。
template<typename I>
void CreateRequest<I>::handle_create_id_object(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 同名对象可能早已存在，不将它当成本次产物删除。
  if (r == -EEXIST) {
    ldout(m_cct, 5) << "id object for  " << m_image_name << " already exists"
                    << dendl;
    m_r_saved = r;
    // 先保存重名错误再撤销登记。
    remove_from_dir();
    return;
  } else if (r < 0) {
    lderr(m_cct) << "error creating RBD id object: " << cpp_strerror(r)
                 << dendl;
    m_r_saved = r;
    // 其他失败也从目录开始回滚。
    remove_from_dir();
    return;
  }

  // 名称映射就绪，继续确定写入头的特性。
  negotiate_features();
}

// 仅允许按服务端支持范围裁剪默认特性。
template<typename I>
void CreateRequest<I>::negotiate_features() {
  // 显式集合直接用于建头，克隆传入的继承集合也走此路。
  if (!m_negotiate_features) {
    create_image();
    return;
  }

  ldout(m_cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 查询服务端对象类可识别的特性掩码。
  cls_client::get_all_features_start(&op);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_negotiate_features>(this);

  // 清空输出后借目录对象发起能力查询。
  m_outbl.clear();
  int r = m_io_ctx.aio_operate(RBD_DIRECTORY, comp, &op, &m_outbl);
  ceph_assert(r == 0);
  // 释放本地句柄引用，结果缓冲区仍由请求持有。
  comp->release();
}

// 协商失败时保留原集合继续创建。
template<typename I>
void CreateRequest<I>::handle_negotiate_features(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  uint64_t all_features = 0;
  // 读取成功才从返回数据解出支持位。
  if (r >= 0) {
    auto it = m_outbl.cbegin();
    r = cls_client::get_all_features_finish(&it, &all_features);
  }
  // 读取或解码失败只记录日志，不能用初始零值裁剪特性。
  if (r < 0) {
    ldout(m_cct, 10) << "error retrieving server supported features set: "
                     << cpp_strerror(r) << dendl;
  } else if ((m_features & all_features) != m_features) {
    // 去掉服务端不支持的位，不额外启用其他能力。
    m_features &= all_features;
    ldout(m_cct, 10) << "limiting default features set to server supported: "
		     << m_features << dendl;
  }

  // 使用协商结果或查询失败前的原值建头。
  create_image();
}

// 生成数据对象前缀并排他初始化镜像头。
template<typename I>
void CreateRequest<I>::create_image() {
  ldout(m_cct, 15) << dendl;
  // 指定独立数据池时须已取得其编号。
  ceph_assert(m_data_pool.empty() || m_data_pool_id != -1);

  std::ostringstream oss;
  oss << RBD_DATA_PREFIX;
  // 多个元数据池可共用数据池，前缀加入来源元数据池编号。
  if (m_data_pool_id != -1) {
    oss << stringify(m_io_ctx.get_id()) << ".";
  }
  // 用镜像编号区分同池不同镜像的数据对象。
  oss << m_image_id;
  // 前缀超限时尚未写头，从编号对象开始回滚。
  if (oss.str().length() > RBD_MAX_BLOCK_NAME_PREFIX_LENGTH) {
    lderr(m_cct) << "object prefix '" << oss.str() << "' too large" << dendl;
    m_r_saved = -EINVAL;
    remove_id_object();
    return;
  }

  librados::ObjectWriteOperation op;
  // 排他创建防止相同编号覆盖已有头。
  op.create(true);
  // 一次写入容量、对象指数、特性、前缀和数据池编号。
  cls_client::create_image(&op, m_size, m_order, m_features, oss.str(),
                           m_data_pool_id);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_create_image>(this);
  // 镜像头始终写入元数据池，等待回调确认。
  int r = m_io_ctx.aio_operate(m_header_obj, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 区分镜像头占用和普通写入失败，两者清理路径不同。
template<typename I>
void CreateRequest<I>::handle_create_image(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 头已存在时直接返回编号冲突，此分支不撤销编号对象和目录项。
  if (r == -EEXIST) {
    ldout(m_cct, 5) << "image id already in-use" << dendl;
    complete(-EBADF);
    return;
  } else if (r < 0) {
    lderr(m_cct) << "error writing header: " << cpp_strerror(r) << dendl;
    m_r_saved = r;
    // 其他失败从编号对象回滚，不删除未成功创建的头。
    remove_id_object();
    return;
  }

  // 头已就绪，再写可选的条带参数。
  set_stripe_unit_count();
}

// 默认布局可以由对象指数推导，省去额外更新。
template<typename I>
void CreateRequest<I>::set_stripe_unit_count() {
  // 全零或显式指定每组一个整对象时直接进入映射阶段。
  if ((!m_stripe_unit && !m_stripe_count) ||
      ((m_stripe_count == 1) && (m_stripe_unit == (1ull << m_order)))) {
    object_map_resize();
    return;
  }

  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 将条带单元字节数和每组对象数成对写入头。
  cls_client::set_stripe_unit_count(&op, m_stripe_unit, m_stripe_count);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_set_stripe_unit_count>(this);
  // 等条带写入回调后才初始化映射。
  int r = m_io_ctx.aio_operate(m_header_obj, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 条带设置失败时已经拥有镜像头。
template<typename I>
void CreateRequest<I>::handle_set_stripe_unit_count(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error setting stripe unit/count: "
                 << cpp_strerror(r) << dendl;
    m_r_saved = r;
    // 从头开始删除，再撤销编号和目录。
    remove_header_object();
    return;
  }

  // 按已生效的布局确定映射长度。
  object_map_resize();
}

// 直接初始化当前版本映射，不经已打开镜像的操作接口。
template<typename I>
void CreateRequest<I>::object_map_resize() {
  // 未启用对象映射时直接处理复制策略。
  if ((m_features & RBD_FEATURE_OBJECT_MAP) == 0) {
    fetch_mirror_mode();
    return;
  }

  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 按布局将容量换算为对象数，新项标记为本地对象尚不存在。
  cls_client::object_map_resize(&op, Striper::get_num_objects(m_layout, m_size),
                                OBJECT_NONEXISTENT);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_object_map_resize>(this);
  // 向元数据池写映射，完成回调确认初始化结果。
  int r = m_io_ctx.aio_operate(m_objmap_name, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 依据映射初始化结果选择继续或回滚。
template<typename I>
void CreateRequest<I>::handle_object_map_resize(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error creating initial object map: "
                 << cpp_strerror(r) << dendl;

    m_r_saved = r;
    // 映射写入失败时直接撤销已建的头。
    remove_header_object();
    return;
  }

  // 映射完成后再处理日志和复制。
  fetch_mirror_mode();
}

// 仅日志路径需要预先读取池级复制模式。
template<typename I>
void CreateRequest<I>::fetch_mirror_mode() {
  // 无日志时跳过模式查询和日志创建，仍须检查强制启用标志。
  if ((m_features & RBD_FEATURE_JOURNALING) == 0) {
    mirror_image_enable();
    return;
  }

  ldout(m_cct, 15) << dendl;

  librados::ObjectReadOperation op;
  // 构造读取池级复制策略的操作。
  cls_client::mirror_mode_get_start(&op);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_fetch_mirror_mode>(this);
  // 丢弃先前特性查询的输出，复用缓冲区接收池策略。
  m_outbl.clear();
  // 从元数据池的复制配置对象异步读取模式。
  int r = m_io_ctx.aio_operate(RBD_MIRRORING, comp, &op, &m_outbl);
  ceph_assert(r == 0);
  comp->release();
}

// 策略缺失视作禁用，读取或解码出错则撤销已建资源。
template<typename I>
void CreateRequest<I>::handle_fetch_mirror_mode(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  // 除对象缺失外的读错误都阻止后续日志创建。
  if ((r < 0) && (r != -ENOENT)) {
    lderr(m_cct) << "failed to retrieve mirror mode: " << cpp_strerror(r)
                 << dendl;

    m_r_saved = r;
    // 此时尚无日志，从可选映射开始清理。
    remove_object_map();
    return;
  }

  // 未读到配置时维持禁用状态。
  m_mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
  if (r == 0) {
    auto it = m_outbl.cbegin();
    // 从响应中解码实际池策略。
    r = cls_client::mirror_mode_get_finish(&it, &m_mirror_mode);
    // 编码无效不能按未配置处理，须保留错误并回滚。
    if (r < 0) {
      lderr(m_cct) << "Failed to retrieve mirror mode" << dendl;

      m_r_saved = r;
      remove_object_map();
      return;
    }
  }

  // 日志特性本身要求创建日志，与池是否启用复制无关。
  journal_create();
}

// 选择初始日志标签所属站点并注册镜像客户端。
template<typename I>
void CreateRequest<I>::journal_create() {
  ldout(m_cct, 15) << dendl;

  using klass = CreateRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_journal_create>(
    this);

  // only link to remote primary mirror uuid if in journal-based
  // mirroring mode
  // 仅日志模式的非主副本关联远端主站点。
  bool use_primary_mirror_uuid = (
    !m_non_primary_global_image_id.empty() &&
    m_mirror_image_mode == cls::rbd::MIRROR_IMAGE_MODE_JOURNAL);

  librbd::journal::TagData tag_data;
  // 其他情况使用本地站点作为初始标签所有者。
  tag_data.mirror_uuid = (use_primary_mirror_uuid ? m_primary_mirror_uuid :
                          librbd::Journal<I>::LOCAL_MIRROR_UUID);

  typename journal::TypeTraits<I>::ContextWQ* context_wq;
  // 取得日志子系统专用队列调度日志回调。
  Journal<>::get_work_queue(m_cct, &context_wq);

  // 传入独立日志布局、新标签类和固定镜像客户端标识。
  auto req = librbd::journal::CreateRequest<I>::create(
    m_io_ctx, m_image_id, m_journal_order, m_journal_splay_width,
    m_journal_pool, cls::journal::Tag::TAG_CLASS_NEW, tag_data,
    librbd::Journal<I>::IMAGE_CLIENT_ID, context_wq, ctx);
  // 等日志初始化与客户端注册完成后再继续。
  req->send();
}

// 日志创建失败由子请求处理内部清理，本层继续撤销映射。
template<typename I>
void CreateRequest<I>::handle_journal_create(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error creating journal: " << cpp_strerror(r)
                 << dendl;

    m_r_saved = r;
    // 保留日志错误，跳过针对成功建日志的删除步骤。
    remove_object_map();
    return;
  }

  // 日志就绪后才判断是否需要启用复制。
  mirror_image_enable();
}

// 合并池级策略和本次创建的显式复制标志。
template<typename I>
void CreateRequest<I>::mirror_image_enable() {
  // 只取控制启用方式的标志位。
  auto mirror_enable_flag = (m_create_flags & CREATE_FLAG_MIRROR_ENABLE_MASK);

  // 非池级模式需要显式强制启用，跳过标志可将启用推迟到克隆登记之后。
  if ((m_mirror_mode != cls::rbd::MIRROR_MODE_POOL &&
       mirror_enable_flag != CREATE_FLAG_FORCE_MIRROR_ENABLE) ||
      (mirror_enable_flag == CREATE_FLAG_SKIP_MIRROR_ENABLE)) {
    // 无需启用时保留已建镜像及附属资源。
    complete(0);
    return;
  }

  ldout(m_cct, 15) << dendl;
  auto ctx = create_context_callback<
    CreateRequest<I>, &CreateRequest<I>::handle_mirror_image_enable>(this);

  // 按编号启用复制，传入新镜像的干净状态及可选非主副本编号。
  auto req = mirror::EnableRequest<I>::create(
    m_io_ctx, m_image_id, m_mirror_image_mode,
    m_non_primary_global_image_id, true, m_op_work_queue, ctx);
  // 等待启用结果后再通知创建方。
  req->send();
}

// 启用复制是最后一个可能失败的创建阶段。
template<typename I>
void CreateRequest<I>::handle_mirror_image_enable(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "cannot enable mirroring: " << cpp_strerror(r)
                 << dendl;

    m_r_saved = r;
    // 启用失败从可选日志开始逆序清理。
    journal_remove();
    return;
  }

  // 所需资源均已建立才报告成功。
  complete(0);
}

// 释放数据池句柄和请求自身后再唤醒等待者。
template<typename I>
void CreateRequest<I>::complete(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 同池和分池两条路径都在此释放数据上下文引用。
  m_data_io_ctx.close();
  // 必须在销毁成员前取出回调指针。
  auto on_finish = m_on_finish;
  delete this;
  // 此时创建请求已销毁，调用方可继续打开镜像。
  on_finish->complete(r);
}

// cleanup
// 撤销已经成功建立的日志。
template<typename I>
void CreateRequest<I>::journal_remove() {
  // 无日志特性时直接转向对象映射。
  if ((m_features & RBD_FEATURE_JOURNALING) == 0) {
    remove_object_map();
    return;
  }

  ldout(m_cct, 15) << dendl;

  using klass = CreateRequest<I>;
  Context *ctx = create_context_callback<klass, &klass::handle_journal_remove>(
    this);

  typename journal::TypeTraits<I>::ContextWQ* context_wq;
  // 在日志专用队列上执行注销和移除。
  Journal<>::get_work_queue(m_cct, &context_wq);

  // 使用创建时相同的镜像编号和客户端标识定位日志。
  librbd::journal::RemoveRequest<I> *req =
    librbd::journal::RemoveRequest<I>::create(
      m_io_ctx, m_image_id, librbd::Journal<I>::IMAGE_CLIENT_ID, context_wq,
      ctx);
  // 等日志子请求完成再清理其他对象。
  req->send();
}

// 日志移除错误只记日志，不覆盖创建失败的原因。
template<typename I>
void CreateRequest<I>::handle_journal_remove(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error cleaning up journal after creation failed: "
                 << cpp_strerror(r) << dendl;
  }

  // 即使日志残留也继续清理映射。
  remove_object_map();
}

// 按特性决定是否删除当前版本的映射对象。
template<typename I>
void CreateRequest<I>::remove_object_map() {
  // 无映射时直接撤销镜像头。
  if ((m_features & RBD_FEATURE_OBJECT_MAP) == 0) {
    remove_header_object();
    return;
  }

  ldout(m_cct, 15) << dendl;

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_remove_object_map>(this);
  // 按创建时保存的对象名异步删除映射。
  int r = m_io_ctx.aio_remove(m_objmap_name, comp);
  ceph_assert(r == 0);
  comp->release();
}

// 映射删除结果只用于报告残留。
template<typename I>
void CreateRequest<I>::handle_remove_object_map(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error cleaning up object map after creation failed: "
                 << cpp_strerror(r) << dendl;
  }

  // 保持原错误并继续删除镜像头。
  remove_header_object();
}

// 撤销本次成功初始化的头。
template<typename I>
void CreateRequest<I>::remove_header_object() {
  ldout(m_cct, 15) << dendl;

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_remove_header_object>(this);
  // 按编号定位头，等删除回调后再动名称映射。
  int r = m_io_ctx.aio_remove(m_header_obj, comp);
  ceph_assert(r == 0);
  comp->release();
}

// 头删除失败也不阻断后续清理。
template<typename I>
void CreateRequest<I>::handle_remove_header_object(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error cleaning up image header after creation failed: "
                 << cpp_strerror(r) << dendl;
  }

  // 尝试清除按名称读取编号的入口。
  remove_id_object();
}

// 删除本次排他创建成功的编号对象。
template<typename I>
void CreateRequest<I>::remove_id_object() {
  ldout(m_cct, 15) << dendl;

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_remove_id_object>(this);
  // 目录项此时仍在，等待编号对象删除结果。
  int r = m_io_ctx.aio_remove(m_id_obj, comp);
  ceph_assert(r == 0);
  comp->release();
}

// 编号对象清理错误不替换触发回滚的原因。
template<typename I>
void CreateRequest<I>::handle_remove_id_object(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error cleaning up id object after creation failed: "
                 << cpp_strerror(r) << dendl;
  }

  // 最后尝试撤销目录中的双向索引。
  remove_from_dir();
}

// 按本次创建的名称和编号配对移除登记。
template<typename I>
void CreateRequest<I>::remove_from_dir() {
  ldout(m_cct, 15) << dendl;

  librados::ObjectWriteOperation op;
  // 由对象类核对名称和编号的对应关系，避免误删其他映射。
  cls_client::dir_remove_image(&op, m_image_name, m_image_id);

  using klass = CreateRequest<I>;
  librados::AioCompletion *comp =
    create_rados_callback<klass, &klass::handle_remove_from_dir>(this);
  // 等待目录操作完成再交还创建结果。
  int r = m_io_ctx.aio_operate(RBD_DIRECTORY, comp, &op);
  ceph_assert(r == 0);
  comp->release();
}

// 目录清理失败只记录残留，至此结束回滚。
template<typename I>
void CreateRequest<I>::handle_remove_from_dir(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  if (r < 0) {
    lderr(m_cct) << "error cleaning up image from rbd_directory object "
                 << "after creation failed: " << cpp_strerror(r) << dendl;
  }

  // 向调用者报告触发清理的创建错误。
  complete(m_r_saved);
}

} //namespace image
} //namespace librbd

template class librbd::image::CreateRequest<librbd::ImageCtx>;
