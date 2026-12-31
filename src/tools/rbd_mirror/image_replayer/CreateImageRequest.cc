// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "CreateImageRequest.h"
#include "CloseImageRequest.h"
#include "OpenImageRequest.h"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/image/CreateRequest.h"
#include "librbd/image/CloneRequest.h"
#include "tools/rbd_mirror/PoolMetaCache.h"
#include "tools/rbd_mirror/Types.h"
#include "tools/rbd_mirror/Threads.h"
#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "tools/rbd_mirror/image_sync/Utils.h"
#include <boost/algorithm/string/predicate.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::CreateImageRequest: " \
                           << this << " " << __func__ << ": "

using librbd::util::create_async_context_callback;
using librbd::util::create_context_callback;
using librbd::util::create_rados_callback;

namespace rbd {
namespace mirror {
namespace image_replayer {

// 固定本地副本身份和镜像模式，借用打开的远端镜像作为创建依据。
template <typename I>
CreateImageRequest<I>::CreateImageRequest(
    Threads<I>* threads,
    librados::IoCtx &local_io_ctx,
    const std::string &global_image_id,
    const std::string &remote_mirror_uuid,
    const std::string &local_image_name,
    const std::string &local_image_id,
    I *remote_image_ctx,
    PoolMetaCache* pool_meta_cache,
    cls::rbd::MirrorImageMode mirror_image_mode,
    Context *on_finish)
  : m_threads(threads), m_local_io_ctx(local_io_ctx),
    m_global_image_id(global_image_id),
    m_remote_mirror_uuid(remote_mirror_uuid),
    m_local_image_name(local_image_name), m_local_image_id(local_image_id),
    m_remote_image_ctx(remote_image_ctx),
    m_pool_meta_cache(pool_meta_cache),
    m_mirror_image_mode(mirror_image_mode), m_on_finish(on_finish) {
}

// 检查镜像头和所有快照指向的父关系，决定本地创建方式。
template <typename I>
void CreateImageRequest<I>::send() {
  // 先验证能否用同一个本地父快照表达源镜像的依赖。
  int r = validate_parent();
  // 同步校验失败也走异步通知，避免在发送栈内完成上层请求。
  if (r < 0) {
    error(r);
    return;
  }

  // 池编号为负一表示未发现任何父关系，可直接创建。
  if (m_remote_parent_spec.pool_id == -1) {
    create_image();
  } else {
    // 存在父关系时必须经全局标识查到本地父副本。
    get_parent_global_image_id();
  }
}

// 无父镜像时按远端布局和当前大小创建本地镜像。
template <typename I>
void CreateImageRequest<I>::create_image() {
  dout(10) << dendl;

  using klass = CreateImageRequest<I>;
  // 创建完成后由回调把标识冲突等错误传回模式实现。
  Context *ctx = create_context_callback<
    klass, &klass::handle_create_image>(this);

  // 共享锁保护源镜像的布局和大小，防止读取期间被刷新改写。
  std::shared_lock image_locker{m_remote_image_ctx->image_lock};

  // 创建发生在本地池，使用本地集群的配置。
  auto& config{
    reinterpret_cast<CephContext*>(m_local_io_ctx.cct())->_conf};

  librbd::ImageOptions image_options;
  // 根据源特性及本地可用数据池构造选项。
  populate_image_options(&image_options);

  // 以字节为单位传入源大小，并同时传递全局身份和远端站点标识。
  auto req = librbd::image::CreateRequest<I>::create(
    config, m_local_io_ctx, m_local_image_name, m_local_image_id,
    m_remote_image_ctx->size, image_options, 0U, m_mirror_image_mode,
    m_global_image_id, m_remote_mirror_uuid, m_remote_image_ctx->op_work_queue,
    ctx);
  // 提交后由创建回调报告结果，源镜像读锁不跨异步等待持有。
  req->send();
}

// 普通创建无需清理父镜像，直接交回结果。
template <typename I>
void CreateImageRequest<I>::handle_create_image(int r) {
  dout(10) << "r=" << r << dendl;
  // 本地标识已占用，保留特殊错误码让模式实现重新处理登记。
  if (r == -EBADF) {
    dout(5) << "image id " << m_local_image_id << " already in-use" << dendl;
    finish(r);
    return;
  } else if (r < 0) {
    // 其他创建失败也不在公共创建层重试。
    derr << "failed to create local image: " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 成功仅说明本地镜像已创建，数据同步由后续流程决定。
  finish(0);
}

// 用远端父镜像的池内标识读取其全局镜像身份。
template <typename I>
void CreateImageRequest<I>::get_parent_global_image_id() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 查询父镜像自己的镜像记录，不能用子镜像的全局标识代替。
  librbd::cls_client::mirror_image_get_start(&op,
                                             m_remote_parent_spec.image_id);

  librados::AioCompletion *aio_comp = create_rados_callback<
    CreateImageRequest<I>,
    &CreateImageRequest<I>::handle_get_parent_global_image_id>(this);
  // 清空共用响应区，供回调解码远端父记录。
  m_out_bl.clear();
  // 在远端父池的镜像关系对象上异步读取。
  int r = m_remote_parent_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op,
                                             &m_out_bl);
  // 断言仅核对提交结果，释放提交端引用后由回调接续。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 远端父镜像有镜像记录才可跨集群定位本地父镜像。
template <typename I>
void CreateImageRequest<I>::handle_get_parent_global_image_id(int r) {
  dout(10) << "r=" << r << dendl;
  // 读操作成功后才解析镜像记录。
  if (r == 0) {
    cls::rbd::MirrorImage mirror_image;
    auto iter = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_image_get_finish(&iter, &mirror_image);
    // 解码成功才缓存父镜像全局标识，供第二次查询使用。
    if (r == 0) {
      m_parent_global_image_id = mirror_image.global_image_id;
      dout(15) << "parent_global_image_id=" << m_parent_global_image_id
               << dendl;
    }
  }

  // 远端父镜像未登记时终止，不能退化成无父镜像创建。
  if (r == -ENOENT) {
    dout(10) << "parent image " << m_remote_parent_spec.image_id
             << " not mirrored" << dendl;
    finish(r);
    return;
  } else if (r < 0) {
    // 其他读取或解码失败原样返回。
    derr << "failed to retrieve global image id for parent image "
         << m_remote_parent_spec.image_id << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 切换到本地父池，按全局身份反查。
  get_local_parent_image_id();
}

// 将远端父镜像的全局身份转换为本地克隆所需的池内标识。
template <typename I>
void CreateImageRequest<I>::get_local_parent_image_id() {
  dout(10) << dendl;

  librados::ObjectReadOperation op;
  // 此处查询方向与远端相反，从全局标识查池内标识。
  librbd::cls_client::mirror_image_get_image_id_start(
    &op, m_parent_global_image_id);

  librados::AioCompletion *aio_comp = create_rados_callback<
    CreateImageRequest<I>,
    &CreateImageRequest<I>::handle_get_local_parent_image_id>(this);
  // 前一条记录已解码，响应区可复用于本地反查。
  m_out_bl.clear();
  // 查询本地父池，跨池克隆时它可能不同于目标池。
  int r = m_local_parent_io_ctx.aio_operate(RBD_MIRRORING, aio_comp, &op,
                                            &m_out_bl);
  // 提交成功后放下完成对象引用，等待回调取得本地标识。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 确认本地已有对应父镜像后再占用远端父句柄。
template <typename I>
void CreateImageRequest<I>::handle_get_local_parent_image_id(int r) {
  dout(10) << "r=" << r << dendl;

  // 从成功响应提取本地父镜像标识，不能沿用远端池内标识。
  if (r == 0) {
    auto iter = m_out_bl.cbegin();
    r = librbd::cls_client::mirror_image_get_image_id_finish(
      &iter, &m_local_parent_spec.image_id);
  }

  // 本地尚未登记父副本时返回缺失，本请求不递归创建父镜像。
  if (r == -ENOENT) {
    dout(10) << "parent image " << m_parent_global_image_id << " not "
             << "registered locally" << dendl;
    finish(r);
    return;
  } else if (r < 0) {
    // 其余错误也不能继续克隆。
    derr << "failed to retrieve local image id for parent image "
         << m_parent_global_image_id << ": " << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 接下来需把远端快照编号转成可在本地查找的名称。
  open_remote_parent_image();
}

// 临时打开远端父镜像以查快照元数据。
template <typename I>
void CreateImageRequest<I>::open_remote_parent_image() {
  dout(10) << dendl;

  Context *ctx = create_context_callback<
    CreateImageRequest<I>,
    &CreateImageRequest<I>::handle_open_remote_parent_image>(this);
  // 传入 true 以只读方式打开，克隆实际使用本地父镜像。
  OpenImageRequest<I> *request = OpenImageRequest<I>::create(
    m_remote_parent_io_ctx, &m_remote_parent_image_ctx,
    m_remote_parent_spec.image_id, true, ctx);
  // 打开回调成功后才可遍历远端父镜像的快照表。
  request->send();
}

// 划分无需清理和必须关闭远端父句柄的两条路径。
template <typename I>
void CreateImageRequest<I>::handle_open_remote_parent_image(int r) {
  dout(10) << "r=" << r << dendl;
  // 打开失败已清空输出，直接向上层传递错误。
  if (r < 0) {
    derr << "failed to open remote parent image " << m_parent_pool_name << "/"
         << m_remote_parent_spec.image_id << dendl;
    finish(r);
    return;
  }

  // 此后所有出口都要先关闭临时父镜像。
  clone_image();
}

// 只有目标父快照仍在且未发现本端同步快照时才发起克隆。
template <typename I>
void CreateImageRequest<I>::clone_image() {
  dout(10) << dendl;

  LocalPoolMeta local_parent_pool_meta;
  // 从本地父池而非子池取镜像站点身份，识别属于本端的同步快照。
  int r = m_pool_meta_cache->get_local_pool_meta(
    m_local_parent_io_ctx.get_id(), &local_parent_pool_meta);
  // 元数据不可用时无法判断父镜像同步情况，保存错误后关闭父句柄。
  if (r < 0) {
    derr << "failed to retrieve local parent mirror uuid for pool "
         << m_local_parent_io_ctx.get_id() << dendl;
    m_ret_val = r;
    close_remote_parent_image();
    return;
  }

  // ensure no image sync snapshots for the local cluster exist in the
  // remote image
  // 分开累计目标快照是否存在和其他快照是否提示同步未结束。
  bool found_parent_snap = false;
  bool found_image_sync_snap = false;
  std::string snap_name;
  cls::rbd::SnapshotNamespace snap_namespace;
  {
    // 根据本地父池站点标识构造远端同步快照名前缀。
    auto snap_prefix = image_sync::util::get_snapshot_name_prefix(
      local_parent_pool_meta.mirror_uuid);

    // 在父镜像读锁下遍历快照表，避免刷新改变条目及名称。
    std::shared_lock remote_image_locker(m_remote_parent_image_ctx->image_lock);
    // 即使找到目标也继续扫描，其他条目仍可能是同步快照。
    for (auto snap_info : m_remote_parent_image_ctx->snap_info) {
      // 远端编号只用于定位条目，复制名称和命名空间供本地查找。
      if (snap_info.first == m_remote_parent_spec.snap_id) {
        found_parent_snap = true;
        snap_name = snap_info.second.name;
        snap_namespace = snap_info.second.snap_namespace;
      } else if (boost::starts_with(snap_info.second.name, snap_prefix)) {
        // 仅对其他条目检查前缀，任一命中都会阻止本轮克隆。
        found_image_sync_snap = true;
      }
    }
  }

  // 释放父镜像读锁后处理缺失，避免持锁启动关闭。
  if (!found_parent_snap) {
    dout(15) << "remote parent image snapshot not found" << dendl;
    m_ret_val = -ENOENT;
    close_remote_parent_image();
    return;
  } else if (found_image_sync_snap) {
    // 同步快照仍在时也返回缺失，表示本地父副本尚不可用于克隆。
    dout(15) << "parent image not synced to local cluster" << dendl;
    m_ret_val = -ENOENT;
    close_remote_parent_image();
    return;
  }

  librbd::ImageOptions opts;
  // 复用普通创建的布局选择，并按源子镜像特性设置克隆格式。
  populate_image_options(&opts);

  // 读取目标集群配置用于本地克隆。
  auto& config{
    reinterpret_cast<CephContext*>(m_local_io_ctx.cct())->_conf};

  using klass = CreateImageRequest<I>;
  // 用克隆回调衔接远端父镜像的关闭。
  Context *ctx = create_context_callback<
    klass, &klass::handle_clone_image>(this);

  // 传入本地父标识和快照名、命名空间，用 CEPH_NOSNAP 避免套用远端编号。
  librbd::image::CloneRequest<I> *req = librbd::image::CloneRequest<I>::create(
    config, m_local_parent_io_ctx, m_local_parent_spec.image_id, snap_name,
    snap_namespace, CEPH_NOSNAP, m_local_io_ctx, m_local_image_name,
    m_local_image_id, opts, m_mirror_image_mode, m_global_image_id,
    m_remote_mirror_uuid, m_remote_image_ctx->op_work_queue, ctx);
  // 提交克隆，临时父句柄保持到克隆结果返回。
  req->send();
}

// 克隆成功和失败都汇入远端父镜像关闭路径。
template <typename I>
void CreateImageRequest<I>::handle_clone_image(int r) {
  dout(10) << "r=" << r << dendl;
  // 标识冲突也要跨关闭保存，交还模式实现处理。
  if (r == -EBADF) {
    dout(5) << "image id " << m_local_image_id << " already in-use" << dendl;
    m_ret_val = r;
  } else if (r < 0) {
    // 普通克隆失败保留底层错误，成功则沿用初始零值。
    derr << "failed to clone image " << m_parent_pool_name << "/"
         << m_remote_parent_spec.image_id << " to "
         << m_local_image_name << dendl;
    m_ret_val = r;
  }

  // 等父镜像清理完成再报告克隆结果。
  close_remote_parent_image();
}

// 仅关闭本请求打开的父镜像，源子镜像继续由启动层持有。
template <typename I>
void CreateImageRequest<I>::close_remote_parent_image() {
  dout(10) << dendl;
  Context *ctx = create_context_callback<
    CreateImageRequest<I>,
    &CreateImageRequest<I>::handle_close_remote_parent_image>(this);
  // 关闭请求接收指针地址，以便完成时撤回临时句柄。
  CloseImageRequest<I> *request = CloseImageRequest<I>::create(
    &m_remote_parent_image_ctx, ctx);
  request->send();
}

// 关闭阶段不覆盖前面查询或克隆的结果。
template <typename I>
void CreateImageRequest<I>::handle_close_remote_parent_image(int r) {
  dout(10) << "r=" << r << dendl;
  // 当前关闭请求固定回传零，这里仍保留对负值的检查。
  if (r < 0) {
    derr << "error encountered closing remote parent image: "
         << cpp_strerror(r) << dendl;
  }

  // 返回保存的业务结果，确保调用者能区分缺失和标识冲突。
  finish(m_ret_val);
}

// 把入口同步校验错误转到镜像工作队列。
template <typename I>
void CreateImageRequest<I>::error(int r) {
  dout(10) << "r=" << r << dendl;

  // 将失败码随完成回调入队，请求存活到队列执行该回调。
  m_threads->work_queue->queue(create_context_callback<
    CreateImageRequest<I>, &CreateImageRequest<I>::finish>(this), r);
}

// 将最终结果交给模式专属的本地创建流程，再销毁请求。
template <typename I>
void CreateImageRequest<I>::finish(int r) {
  dout(10) << "r=" << r << dendl;
  m_on_finish->complete(r);
  delete this;
}

// 从源镜像头和快照选出唯一父规格，并解析两端父池。
template <typename I>
int CreateImageRequest<I>::validate_parent() {
  // 先取所有权读锁再取镜像读锁，在一致视图中比较父信息与快照表。
  std::shared_lock owner_locker{m_remote_image_ctx->owner_lock};
  std::shared_lock image_locker{m_remote_image_ctx->image_lock};

  // 优先以当前镜像头的父规格作为比较基准。
  m_remote_parent_spec = m_remote_image_ctx->parent_md.spec;

  // scan all remote snapshots for a linked parent
  // 逐个检查历史快照，镜像头已无父关系也可能仍需克隆。
  for (auto &snap_info_pair : m_remote_image_ctx->snap_info) {
    auto &parent_spec = snap_info_pair.second.parent.spec;
    // 无父快照不参与比较，也不清除已有基准。
    if (parent_spec.pool_id == -1) {
      continue;
    } else if (m_remote_parent_spec.pool_id == -1) {
      // 尚无基准时采用首个有父关系的快照，留给后续条目核对。
      m_remote_parent_spec = parent_spec;
      continue;
    }

    // 不同父规格无法用本次单一克隆表达，立即拒绝创建。
    if (m_remote_parent_spec != parent_spec) {
      derr << "remote image parent spec mismatch" << dendl;
      return -EINVAL;
    }
  }

  // 全部条目都无父关系时无需打开父池。
  if (m_remote_parent_spec.pool_id == -1) {
    return 0;
  }

  // map remote parent pool to local parent pool
  // 按远端池编号及命名空间创建父镜像访问上下文。
  int r = librbd::util::create_ioctx(
    m_remote_image_ctx->md_ctx, "remote parent pool",
    m_remote_parent_spec.pool_id, m_remote_parent_spec.pool_namespace,
    &m_remote_parent_io_ctx);
  // 远端父池无法访问时返回底层错误，局部读锁随返回释放。
  if (r < 0) {
    derr << "failed to open remote parent pool " << m_remote_parent_spec.pool_id
         << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // 池编号只在集群内有效，跨集群改用父池名称匹配。
  m_parent_pool_name = m_remote_parent_io_ctx.get_pool_name();

  // 从目标池取得本地集群连接，打开同名父池。
  librados::Rados local_rados(m_local_io_ctx);
  r = local_rados.ioctx_create(m_parent_pool_name.c_str(),
                               m_local_parent_io_ctx);
  // 找不到或无法打开本地父池时不能建立克隆关系。
  if (r < 0) {
    derr << "failed to open local parent pool " << m_parent_pool_name << ": "
         << cpp_strerror(r) << dendl;
    return r;
  }
  // 沿用远端父池的命名空间，限定后续本地反查范围。
  m_local_parent_io_ctx.set_namespace(m_remote_parent_io_ctx.get_namespace());

  return 0;
}

// 组合源镜像布局、本地数据池策略和克隆格式。
template <typename I>
void CreateImageRequest<I>::populate_image_options(
    librbd::ImageOptions* image_options) {
  // 保留源镜像功能位，避免按目标集群默认特性重新选取。
  image_options->set(RBD_IMAGE_OPTION_FEATURES,
                     m_remote_image_ctx->features);
  // 对象大小为二的 order 次方字节，保留源对象粒度。
  image_options->set(RBD_IMAGE_OPTION_ORDER, m_remote_image_ctx->order);
  // 条带单元按字节计，条带数指定一轮条带跨越的对象数。
  image_options->set(RBD_IMAGE_OPTION_STRIPE_UNIT,
                     m_remote_image_ctx->stripe_unit);
  image_options->set(RBD_IMAGE_OPTION_STRIPE_COUNT,
                     m_remote_image_ctx->stripe_count);

  // Determine the data pool for the local image as follows:
  // 1. If the local pool has a default data pool, use it.
  // 2. If the remote image has a data pool different from its metadata pool and
  //    a pool with the same name exists locally, use it.
  // 3. Don't set the data pool explicitly.
  std::string data_pool;
  // 本地集群连接用于核实远端同名数据池是否存在。
  librados::Rados local_rados(m_local_io_ctx);
  // 优先读取本端配置的默认数据池名称。
  auto default_data_pool = g_ceph_context->_conf.get_val<std::string>("rbd_default_data_pool");
  // 比较远端元数据池和数据池名称，识别是否分池。
  auto remote_md_pool = m_remote_image_ctx->md_ctx.get_pool_name();
  auto remote_data_pool = m_remote_image_ctx->data_ctx.get_pool_name();

  // 已配置默认池时直接采用，不在此分支额外查池。
  if (default_data_pool != "") {
    data_pool = default_data_pool;
  } else if (remote_data_pool != remote_md_pool) {
    // 仅远端独立使用数据池时才尝试沿用同名池。
    // 查到非负池编号才指定同名池，查找失败则保留未指定状态。
    if (local_rados.pool_lookup(remote_data_pool.c_str()) >= 0) {
      data_pool = remote_data_pool;
    }
  }

  // 未选中数据池时不写该选项，交给底层创建逻辑处理。
  if (data_pool != "") {
    image_options->set(RBD_IMAGE_OPTION_DATA_POOL, data_pool);
  }

  // 只有克隆需要显式选择格式。
  if (m_remote_parent_spec.pool_id != -1) {
    // 默认使用第一版，源带有克隆子镜像操作特性时改用第二版。
    uint64_t clone_format = 1;
    if (m_remote_image_ctx->test_op_features(
            RBD_OPERATION_FEATURE_CLONE_CHILD)) {
      clone_format = 2;
    }
    // 让本地克隆使用按源特性选出的格式。
    image_options->set(RBD_IMAGE_OPTION_CLONE_FORMAT, clone_format);
  }
}

} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::CreateImageRequest<librbd::ImageCtx>;
