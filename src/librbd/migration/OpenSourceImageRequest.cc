// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/OpenSourceImageRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/TaskFinisher.h"
#include "librbd/Utils.h"
#include "librbd/io/ImageDispatcher.h"
#include "librbd/migration/FormatInterface.h"
#include "librbd/migration/ImageDispatch.h"
#include "librbd/migration/NativeFormat.h"
#include "librbd/migration/SourceSpecBuilder.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::OpenSourceImageRequest: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace migration {

// 保留目标池引用和两个输出地址，异步阶段通过同一请求传递源镜像与连接。
template <typename I>
OpenSourceImageRequest<I>::OpenSourceImageRequest(
    librados::IoCtx& dst_io_ctx, I* dst_image_ctx, uint64_t src_snap_id,
    const MigrationInfo &migration_info, I** src_image_ctx,
    librados::Rados** src_rados, Context* on_finish)
  : m_cct(reinterpret_cast<CephContext*>(dst_io_ctx.cct())),
    m_dst_io_ctx(dst_io_ctx), m_dst_image_ctx(dst_image_ctx),
    m_src_snap_id(src_snap_id), m_migration_info(migration_info),
    m_src_image_ctx(src_image_ctx), m_src_rados(src_rados),
    m_on_finish(on_finish) {
  ldout(m_cct, 10) << dendl;
}

// 先把旧迁移记录和显式导入描述统一成可解析的来源对象。
template <typename I>
void OpenSourceImageRequest<I>::send() {
  ldout(m_cct, 10) << dendl;

  // 有显式来源时默认只导入，原生来源也要满足导入快照要求。
  bool import_only = true;
  auto source_spec = m_migration_info.source_spec;
  // 旧记录没有来源字符串，改用同集群的池和镜像字段合成描述。
  if (source_spec.empty()) {
    // implies legacy migration from RBD image in same cluster
    source_spec = NativeFormat<I>::build_source_spec(
      m_migration_info.pool_id, m_migration_info.pool_namespace,
      m_migration_info.image_name, m_migration_info.image_id);
    // 旧迁移允许直接打开源头部。
    import_only = false;
  }

  ldout(m_cct, 15) << "source_spec=" << source_spec << ", "
                   << "source_snap_id=" << m_src_snap_id << ", "
                   << "import_only=" << import_only << dendl;

  json_spirit::mObject source_spec_object;
  // 解析出对象后才能检查格式类型，此时还未分配源镜像。
  int r = SourceSpecBuilder<I>::parse_source_spec(source_spec,
                                                  &source_spec_object);
  // 语法或对象结构错误直接清空输出并结束。
  if (r < 0) {
    lderr(m_cct) << "failed to parse migration source-spec: "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  // 原生镜像走自身状态机，其他类型交给格式工厂识别。
  if (NativeFormat<I>::is_source_spec(source_spec_object)) {
    open_native(source_spec_object, import_only);
  } else {
    open_format(source_spec_object);
  }
}

// 建立只读原生镜像，并在打开前设置父镜像读取策略。
template <typename I>
void OpenSourceImageRequest<I>::open_native(
    const json_spirit::mObject& source_spec_object, bool import_only) {
  ldout(m_cct, 10) << dendl;

  // 将目标视图对应的快照编号传入，必要时另建源集群连接。
  int r = NativeFormat<I>::create_image_ctx(m_dst_io_ctx, source_spec_object,
                                            import_only, m_src_snap_id,
                                            m_src_image_ctx, m_src_rados);
  // 创建失败时没有可交给状态机打开的镜像。
  if (r < 0) {
    lderr(m_cct) << "failed to create native image context: "
                 << cpp_strerror(r) << dendl;
    finish(r);
    return;
  }

  auto src_image_ctx = *m_src_image_ctx;
  // 源镜像记录反向关联，独立打开时子镜像可为空。
  src_image_ctx->child = m_dst_image_ctx;

  // 只有关联目标镜像时才继承它的父读配置。
  if (m_dst_image_ctx != nullptr) {
    // set rados flags for reading the source image
    // 均衡读取优先，两个选项同时开启时不会再设置本地化标志。
    if (m_dst_image_ctx->config.template get_val<bool>("rbd_balance_parent_reads")) {
      src_image_ctx->set_read_flag(librados::OPERATION_BALANCE_READS);
    // 未启用均衡时才考虑优先读取本地副本。
    } else if (m_dst_image_ctx->config.template get_val<bool>("rbd_localize_parent_reads")) {
      src_image_ctx->set_read_flag(librados::OPERATION_LOCALIZE_READS);
    }
  }

  uint64_t flags = 0;
  // 仅旧迁移且缺少镜像编号时强制按旧格式打开。
  if (src_image_ctx->id.empty() && !import_only) {
    flags |= OPEN_FLAG_OLD_FORMAT;
  }

  // open the source image
  // 将请求保留到状态机回调，提交打开本身还不能交付源镜像。
  auto ctx = util::create_context_callback<
    OpenSourceImageRequest<I>,
    &OpenSourceImageRequest<I>::handle_open_native>(this);
  // 由原生打开流程装载布局和快照元数据。
  src_image_ctx->state->open(flags, ctx);
}

// 区分已可读取的原生镜像与需要跨线程释放连接的失败路径。
template <typename I>
void OpenSourceImageRequest<I>::handle_open_native(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 打开失败时状态机已先删除镜像，这里只处理额外的源客户端。
  if (r < 0) {
    lderr(m_cct) << "failed to open native image: " << cpp_strerror(r)
                 << dendl;

    // m_src_rados must be deleted outside the scope of its task
    // finisher thread to avoid the finisher attempting to destroy
    // itself and locking up
    // since the local image (m_dst_image_ctx) may not be available,
    // redirect to the local rados' task finisher
    // 延后释放源连接，保留状态机返回的错误供最终回调使用。
    auto ctx = new LambdaContext([this](int r) {
      delete *m_src_rados;
      finish(r);
    });
    // 使用目标侧任务线程，避免源客户端在自己的收尾线程上析构。
    TaskFinisherSingleton::get_singleton(m_cct).queue(ctx, r);
    return;
  }

  // 原生路径直接进入注册阶段，无需再向格式层查询快照。
  finish(0);
}

// 外部格式借用目标池的镜像上下文接入统一读分派。
template <typename I>
void OpenSourceImageRequest<I>::open_format(
    const json_spirit::mObject& source_spec_object) {
  ldout(m_cct, 10) << dendl;

  // note that all source image ctx properties are placeholders
  // 先按只读头部创建空名镜像，后续由格式层补齐元数据。
  *m_src_image_ctx = I::create("", "", CEPH_NOSNAP, m_dst_io_ctx, true);
  // 外部流不向调用方交付额外的 RADOS 客户端。
  *m_src_rados = nullptr;

  auto src_image_ctx = *m_src_image_ctx;
  // 保持与原生路径一致的子镜像关联。
  src_image_ctx->child = m_dst_image_ctx;

  // use default layout values (can be overridden by migration formats later)
  // 默认对象大小为4 MiB，由 1 左移 22 位得到。
  src_image_ctx->order = 22;
  src_image_ctx->stripe_unit = 1ULL << src_image_ctx->order;
  // 每条带组先按一个对象布局，条带单元与对象等长。
  src_image_ctx->stripe_count = 1;
  src_image_ctx->layout = file_layout_t(src_image_ctx->stripe_unit,
                                        src_image_ctx->stripe_count,
                                        src_image_ctx->stripe_unit);

  SourceSpecBuilder<I> source_spec_builder{src_image_ctx};
  // 按来源类型构造格式处理器，后续查询通过同一实例完成。
  int r = source_spec_builder.build_format(source_spec_object, &m_format);
  // 构造失败时占位镜像已经存在，先走关闭流程。
  if (r < 0) {
    lderr(m_cct) << "failed to build migration format handler: "
                 << cpp_strerror(r) << dendl;
    close_image(r);
    return;
  }

  auto ctx = util::create_context_callback<
    OpenSourceImageRequest<I>,
    &OpenSourceImageRequest<I>::handle_open_format>(this);
  // 格式打开可能涉及底层流连接，等待回调再读取大小。
  m_format->open(ctx);
}

// 检查格式是否可用，失败时停止后续元数据查询。
template <typename I>
void OpenSourceImageRequest<I>::handle_open_format(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 保留打开错误，交给占位镜像关闭回调返回。
  if (r < 0) {
    lderr(m_cct) << "failed to open migration format: " << cpp_strerror(r)
                 << dendl;
    close_image(r);
    return;
  }

  // 先取得头部大小，再建立各快照的独立视图。
  get_image_size();
}

// 异步查询头部的逻辑字节数。
template <typename I>
void OpenSourceImageRequest<I>::get_image_size() {
  ldout(m_cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    OpenSourceImageRequest<I>,
    &OpenSourceImageRequest<I>::handle_get_image_size>(this);
  // 即使最终要读快照，这里也先填充头部大小。
  m_format->get_image_size(CEPH_NOSNAP, &m_image_size, ctx);
}

// 发布头部大小后再启动快照查询。
template <typename I>
void OpenSourceImageRequest<I>::handle_get_image_size(int r) {
  ldout(m_cct, 10) << "r=" << r << ", "
                   << "image_size=" << m_image_size << dendl;

  // 查询失败不能把初始零值当作空镜像交付。
  if (r < 0) {
    lderr(m_cct) << "failed to retrieve image size: " << cpp_strerror(r)
                 << dendl;
    close_image(r);
    return;
  }

  auto src_image_ctx = *m_src_image_ctx;
  // 独占镜像元数据锁更新大小，读侧不会看到写入中间状态。
  src_image_ctx->image_lock.lock();
  src_image_ctx->size = m_image_size;
  // 在调用外部格式前释放锁，避免跨异步查询持锁。
  src_image_ctx->image_lock.unlock();

  get_snapshots();
}

// 将快照表读到请求私有存储，成功后再整体装入源镜像。
template <typename I>
void OpenSourceImageRequest<I>::get_snapshots() {
  ldout(m_cct, 10) << dendl;

  auto ctx = util::create_context_callback<
    OpenSourceImageRequest<I>,
    &OpenSourceImageRequest<I>::handle_get_snapshots>(this);
  // 回调前由格式层填充编号到快照信息的映射。
  m_format->get_snapshots(&m_snap_infos, ctx);
}

// 把格式快照表转换成镜像索引、快照上下文和当前读视图。
template <typename I>
void OpenSourceImageRequest<I>::handle_get_snapshots(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 枚举失败时关闭占位镜像，不发布只有头部大小的结果。
  if (r < 0) {
    lderr(m_cct) << "failed to retrieve snapshots: " << cpp_strerror(r)
                 << dendl;
    close_image(r);
    return;
  }

  // copy snapshot metadata to image ctx
  auto src_image_ctx = *m_src_image_ctx;
  // 在同一写锁内重建各索引并切换读视图，避免读者看到不一致的编号与名称。
  src_image_ctx->image_lock.lock();

  // 同时清空编号列表、按编号查询的详情和按名称反查的索引。
  src_image_ctx->snaps.clear();
  src_image_ctx->snap_info.clear();
  src_image_ctx->snap_ids.clear();

  ::SnapContext snapc;
  // 按编号从大到小遍历，确保首项可作为快照序列号。
  for (auto it = m_snap_infos.rbegin(); it != m_snap_infos.rend(); ++it) {
    auto& [snap_id, snap_info] = *it;
    // 写入快照上下文的顺序与镜像编号列表一致。
    snapc.snaps.push_back(snap_id);

    ldout(m_cct, 10) << "adding snap: ns=" << snap_info.snap_namespace << ", "
                     << "name=" << snap_info.name << ", "
                     << "id=" << snap_id << dendl;
    // 同步建立三份索引，保留各快照自己的父镜像、大小和保护状态。
    src_image_ctx->add_snap(
      snap_info.snap_namespace, snap_info.name, snap_id,
      snap_info.size, snap_info.parent, snap_info.protection_status,
      snap_info.flags, snap_info.timestamp);
  }
  // 无快照时保留默认序列号，不访问空列表。
  if (!snapc.snaps.empty()) {
    snapc.seq = snapc.snaps[0];
  }
  // 发布完整快照上下文，读视图仍需单独选择。
  src_image_ctx->snapc = snapc;

  ldout(m_cct, 15) << "read snap id: " << m_src_snap_id << ", "
                   << "write snapc={"
                   << "seq=" << snapc.seq << ", "
                   << "snaps=" << snapc.snaps << "}" << dendl;

  // ensure data_ctx and data_io_context are pointing to correct snapshot
  // 头部沿用初始视图，指定快照则必须已存在于刚建立的索引。
  if (m_src_snap_id != CEPH_NOSNAP) {
    // 切换快照字段，并在数据池有效时重建读请求使用的上下文。
    int r = src_image_ctx->snap_set(m_src_snap_id);
    // 查不到编号时先释放写锁，再直接报告失败，此处分支未经过关闭流程。
    if (r < 0) {
      src_image_ctx->image_lock.unlock();

      lderr(m_cct) << "error setting source image snap id: "
                   << cpp_strerror(r) << dendl;
      finish(r);
      return;
    }
  }

  // 成功也要在通知上层前解锁，回调可立即读取镜像元数据。
  src_image_ctx->image_lock.unlock();

  finish(0);
}

// 在格式初始化失败后异步关闭占位镜像。
template <typename I>
void OpenSourceImageRequest<I>::close_image(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 忽略关闭回调的状态，向上层返回触发关闭的错误。
  auto ctx = new LambdaContext([this, r](int) {
    finish(r);
  });
  // 由状态机负责镜像销毁，关闭回调中不再解引用该镜像。
  (*m_src_image_ctx)->state->close(ctx);
}

// 为所有成功打开的源安装只读分派层。
template <typename I>
void OpenSourceImageRequest<I>::register_image_dispatch() {
  ldout(m_cct, 10) << dendl;

  // intercept any IO requests to the source image
  // 转移格式对象所有权，原生路径传入空指针以保留核心读路径。
  auto io_image_dispatch = ImageDispatch<I>::create(
    *m_src_image_ctx, std::move(m_format));
  // 先完成注册，确保上层拿到源时写操作已被拦截。
  (*m_src_image_ctx)->io_image_dispatcher->register_dispatch(io_image_dispatch);
}

// 统一处理输出可见性和请求释放。
template <typename I>
void OpenSourceImageRequest<I>::finish(int r) {
  ldout(m_cct, 10) << "r=" << r << dendl;

  // 失败仅清空两个输出槽，资源释放依赖此前走过的清理路径。
  if (r < 0) {
    *m_src_image_ctx = nullptr;
    *m_src_rados = nullptr;
  } else {
    // 成功才把格式处理器交给源镜像的分派器。
    register_image_dispatch();
  }

  // 回调可以立即消费输出，随后只销毁请求自身。
  m_on_finish->complete(r);
  delete this;
}

} // namespace migration
} // namespace librbd

template class librbd::migration::OpenSourceImageRequest<librbd::ImageCtx>;
