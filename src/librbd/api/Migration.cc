// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Migration.h"
#include "include/rados/librados.hpp"
#include "include/stringify.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "cls/rbd/cls_rbd_client.h"
#include "librbd/AsioEngine.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/Operations.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/api/Group.h"
#include "librbd/api/Image.h"
#include "librbd/api/Snapshot.h"
#include "librbd/api/Trash.h"
#include "librbd/deep_copy/Handler.h"
#include "librbd/deep_copy/ImageCopyRequest.h"
#include "librbd/deep_copy/MetadataCopyRequest.h"
#include "librbd/deep_copy/SnapshotCopyRequest.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/image/AttachChildRequest.h"
#include "librbd/image/AttachParentRequest.h"
#include "librbd/image/CloneRequest.h"
#include "librbd/image/CreateRequest.h"
#include "librbd/image/DetachChildRequest.h"
#include "librbd/image/DetachParentRequest.h"
#include "librbd/image/ListWatchersRequest.h"
#include "librbd/image/RemoveRequest.h"
#include "librbd/image/Types.h"
#include "librbd/internal.h"
#include "librbd/migration/FormatInterface.h"
#include "librbd/migration/OpenSourceImageRequest.h"
#include "librbd/migration/NativeFormat.h"
#include "librbd/mirror/DisableRequest.h"
#include "librbd/mirror/EnableRequest.h"

#include <boost/scope_exit.hpp>

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::Migration: " << __func__ << ": "

namespace librbd {

// 撤销时按池、命名空间和镜像 ID 对两份子列表去重，名称变化不影响匹配。
inline bool operator==(const linked_image_spec_t& rhs,
                       const linked_image_spec_t& lhs) {
  bool result = (rhs.pool_id == lhs.pool_id &&
                 rhs.pool_namespace == lhs.pool_namespace &&
                 rhs.image_id == lhs.image_id);
  return result;
}

namespace api {

using util::create_rados_callback;

namespace {

// 转发对象进度，并在单个镜像头上串行写入最新百分比。
class MigrationProgressContext : public ProgressContext {
public:
  // 绑定要更新的头对象、固定阶段和下一层进度接收器。
  MigrationProgressContext(librados::IoCtx& io_ctx,
                           const std::string &header_oid,
                           cls::rbd::MigrationState state,
                           ProgressContext *prog_ctx)
    : m_io_ctx(io_ctx), m_header_oid(header_oid), m_state(state),
      m_prog_ctx(prog_ctx), m_cct(reinterpret_cast<CephContext*>(io_ctx.cct())),
      m_lock(ceph::make_mutex(
	util::unique_lock_name("librbd::api::MigrationProgressContext",
			       this))) {
    // 每次更新都要向下转发，接收器必须有效。
    ceph_assert(m_prog_ctx != nullptr);
  }

  // 回调持有当前对象地址，析构前要等已提交的写操作结束。
  ~MigrationProgressContext() {
    wait_for_in_flight_updates();
  }

  // 调度器从零开始上报对象编号，最后一次上报也可能不到百分之百。
  int update_progress(uint64_t offset, uint64_t total) override {
    ldout(m_cct, 20) << "offset=" << offset << ", total=" << total << dendl;

    // 先转发给调用方或目标端进度对象，此处不传播其返回值。
    m_prog_ctx->update_progress(offset, total);

    // 按整数除法截取百分比，调用方需提供非零总数。
    std::string description = stringify(offset * 100 / total) + "% complete";

    // 仅对头对象上的文字更新去重，原始进度不受影响。
    send_state_description_update(description);

    // 固定返回成功，外层进度接收器的负值不会在这里中止对象调度。
    return 0;
  }

private:
  // 借用对应镜像的元数据池连接直至回调结束。
  librados::IoCtx& m_io_ctx;
  // 每个进度实例只更新一个镜像头。
  std::string m_header_oid;
  // 百分比写入始终携带本次执行阶段。
  cls::rbd::MigrationState m_state;
  // 源端可串接目标端，最内层才是调用方的接收器。
  ProgressContext *m_prog_ctx;

  // 取自池连接，用于记录异步写错误。
  CephContext* m_cct;
  // 进度上报、完成回调和析构共用此锁保护描述及在途计数。
  mutable ceph::mutex m_lock;
  // 供析构线程等待已提交的写请求退出。
  ceph::condition_variable m_cond;
  // 保存最近一次收到的文字，可能尚未写入头对象。
  std::string m_state_description;
  // 在途期间出现新文字时置位，多次变化合并为一次补写。
  bool m_pending_update = false;
  // 记录已提交但回调尚未结算的请求，同一实例最多一个。
  int m_in_flight_state_updates = 0;

  // 将并发上报合并成当前写和至多一份待写描述。
  void send_state_description_update(const std::string &description) {
    // 在同一临界区比较描述并决定是否提交，避免并发重复写。
    std::lock_guard locker{m_lock};

    // 比较的是上次收到的描述，即使上次写失败，相同百分比也不会触发重试。
    if (description == m_state_description) {
      return;
    }

    // 先覆盖最新值，完成回调只需读取这一份描述。
    m_state_description = description;

    // 已有写在途时不并发提交，以免旧百分比后到覆盖新值。
    if (m_in_flight_state_updates > 0) {
      m_pending_update = true;
      return;
    }

    // 没有在途请求时直接提交本次更新。
    set_state_description();
  }

  // 在持锁期间组装状态写并登记异步回调。
  void set_state_description() {
    ldout(m_cct, 20) << "state_description=" << m_state_description << dendl;

    // 调用方必须持锁，保证提交与增加计数之间回调不能先结算。
    ceph_assert(ceph_mutex_is_locked(m_lock));

    librados::ObjectWriteOperation op;
    // 写说明会同时覆盖迁移阶段，因此切换阶段前必须等在途写结束。
    cls_client::migration_set_state(&op, m_state, m_state_description);

    using klass = MigrationProgressContext;
    // 完成回调借用当前实例，寿命由析构等待保障。
    librados::AioCompletion *comp =
      create_rados_callback<klass, &klass::handle_set_state_description>(this);
    // 返回零只说明提交成功，实际写入结果由回调接收。
    int r = m_io_ctx.aio_operate(m_header_oid, comp, &op);
    ceph_assert(r == 0);
    // 释放提交方的完成对象引用，异步请求仍可回调。
    comp->release();

    // 锁释放前记入在途数，供析构等待判断。
    m_in_flight_state_updates++;
  }

  // 在完成线程上结算本次写，成功后决定补写或唤醒。
  void handle_set_state_description(int r) {
    ldout(m_cct, 20) << "r=" << r << dendl;

    // 与新进度串行，避免漏掉等待写入的最新值。
    std::lock_guard locker{m_lock};

    // 无论写入结果如何都先扣减在途数。
    m_in_flight_state_updates--;

    // 写失败只记日志，计数虽已归零，正在等待的析构线程却可能收不到唤醒。
    if (r < 0) {
      lderr(m_cct) << "failed to update migration state: " << cpp_strerror(r)
                   << dendl;
    // 上次写成功且有更新时，仍在锁内提交最新说明。
    } else if (m_pending_update) {
      set_state_description();
      // 补写已计入在途数，清除待写标志以接收下一轮变化。
      m_pending_update = false;
    } else {
      // 成功且没有补写时通知等待方重新检查计数。
      m_cond.notify_all();
    }
  }

  // 析构只等待已提交的更新，放弃尚未发送的描述。
  void wait_for_in_flight_updates() {
    // 用同一把锁检查计数，条件等待时临时释放给完成回调。
    std::unique_lock locker{m_lock};

    ldout(m_cct, 20) << "m_in_flight_state_updates="
                     << m_in_flight_state_updates << dendl;
    // 禁止当前在途写成功后再为旧阶段补写进度。
    m_pending_update = false;
    // 被唤醒后重新检查计数，归零才可销毁回调目标。
    m_cond.wait(locker, [this] { return m_in_flight_state_updates <= 0; });
  }
};

// 按指定来源和原名从回收站找回隐藏镜像的 ID。
int trash_search(librados::IoCtx &io_ctx, rbd_trash_image_source_t source,
                 const std::string &image_name, std::string *image_id) {
  std::vector<trash_image_info_t> entries;

  // 不在列举阶段过滤来源，由本次查找条件筛选。
  int r = Trash<>::list(io_ctx, entries, false);
  if (r < 0) {
    return r;
  }

  // 遍历到第一个来源和名称同时相符的条目就返回。
  for (auto &entry : entries) {
    if (entry.source == source && entry.name == image_name) {
      *image_id = entry.id;
      return 0;
    }
  }

  // 同名但来源不同的记录不能作为迁移源。
  return -ENOENT;
}

// 从任一端的名称定位迁移对，撤销时允许推迟打开目标。
template <typename I>
int open_images(librados::IoCtx& io_ctx, const std::string &image_name,
                I **src_image_ctx, I **dst_image_ctx,
                cls::rbd::MigrationSpec* src_migration_spec,
                cls::rbd::MigrationSpec* dst_migration_spec,
                bool skip_open_dst_image) {
  CephContext* cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  // 清空两个输出槽，使后续错误清理能区分已接管的上下文。
  *src_image_ctx = nullptr;
  *dst_image_ctx = nullptr;

  ldout(cct, 10) << "trying to open image by name " << io_ctx.get_pool_name()
                 << "/" << image_name << dendl;
  // 首次按名打开时忽略迁移限制，先辨认镜像角色。
  auto image_ctx = I::create(image_name, "", nullptr, io_ctx, false);
  int r = image_ctx->state->open(OPEN_FLAG_IGNORE_MIGRATING);
  // 目录找不到时，传入的名称可能属于已隐藏的源。
  if (r == -ENOENT) {
    // presume user passed the source image so we need to search the trash
    ldout(cct, 10) << "Source image is not found. Trying trash" << dendl;

    std::string src_image_id;
    // 只接受迁移留下的回收站记录，避免误用同名用户镜像。
    r = trash_search(io_ctx, RBD_TRASH_IMAGE_SOURCE_MIGRATION, image_name,
                     &src_image_id);
    if (r < 0) {
      lderr(cct) << "failed to determine image id: " << cpp_strerror(r)
                 << dendl;
      return r;
    }

    ldout(cct, 10) << "source image id from trash: " << src_image_id << dendl;
    // 用找回的 ID 再次打开源，绕过已移除的名称映射。
    image_ctx = I::create(image_name, src_image_id, nullptr, io_ctx, false);
    r = image_ctx->state->open(OPEN_FLAG_IGNORE_MIGRATING);
  }

  // 再次打开失败时只有非缺项错误会直接返回。
  if (r < 0) {
    if (r != -ENOENT) {
      lderr(cct) << "failed to open image: " << cpp_strerror(r) << dendl;
      return r;
    }
    // 缺项路径清空指针，后面读取迁移记录前没有再次判空。
    image_ctx = nullptr;
  }

  // 出错退出时分别关闭已分配到两端和仍在临时变量中的上下文。
  BOOST_SCOPE_EXIT_TPL(&r, &image_ctx, src_image_ctx, dst_image_ctx) {
    if (r != 0) {
      if (*src_image_ctx != nullptr) {
        (*src_image_ctx)->state->close();
      }
      if (*dst_image_ctx != nullptr) {
        (*dst_image_ctx)->state->close();
      }
      if (image_ctx != nullptr) {
        image_ctx->state->close();
      }
    }
  } BOOST_SCOPE_EXIT_END;

  // The opened image is either a source or destination
  cls::rbd::MigrationSpec migration_spec;
  // 读取首个镜像头中的迁移记录，后续按角色解释对端字段。
  r = cls_client::migration_get(&image_ctx->md_ctx, image_ctx->header_oid,
                                &migration_spec);
  if (r < 0) {
    lderr(cct) << "failed retrieving migration header: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  ldout(cct, 10) << "migration spec: " << migration_spec << dendl;
  // 从源端进入时记录中的池和镜像标识指向目标。
  if (migration_spec.header_type == cls::rbd::MIGRATION_HEADER_TYPE_SRC) {
    ldout(cct, 10) << "the source image is opened" << dendl;
    // 将上下文交给源端输出槽，同时清空临时引用以免重复关闭。
    *src_image_ctx = image_ctx;
    *src_migration_spec = migration_spec;
    image_ctx = nullptr;
  } else if (migration_spec.header_type ==
               cls::rbd::MIGRATION_HEADER_TYPE_DST) {
    ldout(cct, 10) << "the destination image is opened" << dendl;
    // 目标端先关闭探测用上下文，保留 ID 供按正常模式重建。
    std::string image_id = image_ctx->id;
    image_ctx->state->close();
    image_ctx = I::create(image_name, image_id, nullptr, io_ctx, false);

    // 撤销只需要预留上下文，其他操作在此加载正常迁移视图。
    if (!skip_open_dst_image) {
      ldout(cct, 10) << "re-opening the destination image" << dendl;
      r = image_ctx->state->open(0);
      if (r < 0) {
        // 打开失败的上下文由镜像状态机回收，清空后避免再次关闭。
        image_ctx = nullptr;
        lderr(cct) << "failed to re-open destination image: " << cpp_strerror(r)
                   << dendl;
        return r;
      }
    }

    // 即使推迟打开，也要保留探测时读取的目标记录。
    *dst_image_ctx = image_ctx;
    *dst_migration_spec = migration_spec;
    image_ctx = nullptr;
  } else {
    lderr(cct) << "unexpected migration header type: "
               << migration_spec.header_type << dendl;
    // 未知角色无法解释对端位置，设置错误以触发退出清理。
    r = -EINVAL;
    return r;
  }

  // attempt to open the other (paired) image
  // 用指向输出槽的指针统一处理需要补开的另一端。
  I** other_image_ctx = nullptr;
  std::string other_image_type;
  std::string other_image_name;
  std::string other_image_id;
  cls::rbd::MigrationSpec* other_migration_spec = nullptr;
  librados::IoCtx other_io_ctx;

  // 打开配对镜像时先忽略迁移限制，执行和提交稍后刷新目标。
  int flags = OPEN_FLAG_IGNORE_MIGRATING;
  // 仅普通迁移需要从目标记录反查独立源镜像，导入使用源描述。
  if (*src_image_ctx == nullptr &&
      dst_migration_spec->source_spec.empty()) {
    // 依照记录切换到源池及其命名空间。
    r = util::create_ioctx(io_ctx, "source image", migration_spec.pool_id,
                           migration_spec.pool_namespace, &other_io_ctx);
    if (r < 0) {
      return r;
    }

    other_image_type = "source";
    // 将后续打开结果和头记录写入源端输出。
    other_image_ctx = src_image_ctx;
    other_migration_spec = src_migration_spec;
    other_image_name = migration_spec.image_name;
    other_image_id = migration_spec.image_id;

    // 空 ID 表示旧格式源，须显式指定旧格式按名称打开。
    if (other_image_id.empty()) {
      ldout(cct, 20) << "trying to open v1 image by name "
                     << other_io_ctx.get_pool_name() << "/"
                     << other_image_name << dendl;
      flags |= OPEN_FLAG_OLD_FORMAT;
    } else {
      ldout(cct, 20) << "trying to open v2 image by id "
                     << other_io_ctx.get_pool_name() << "/"
                     << other_image_id << dendl;
    }

    // 创建配对源上下文，实际打开由后面的公共路径执行。
    *src_image_ctx = I::create(other_image_name, other_image_id, nullptr,
                               other_io_ctx, false);
  // 首先找到源端时，需要从源记录取得目标位置。
  } else if (*dst_image_ctx == nullptr) {
    // 连接目标所在池，跨池错误由退出清理负责收尾。
    r = util::create_ioctx(io_ctx, "destination image", migration_spec.pool_id,
                           migration_spec.pool_namespace, &other_io_ctx);
    if (r < 0) {
      return r;
    }

    other_image_name = migration_spec.image_name;
    // 撤销只保存目标 ID，不设置公共打开路径使用的输出槽。
    if (skip_open_dst_image) {
      other_image_id = migration_spec.image_id;
    } else {
      other_image_type = "destination";
      // 其他阶段需要实际打开目标并读回其迁移记录。
      other_image_ctx = dst_image_ctx;
      other_migration_spec = dst_migration_spec;
      other_image_id = migration_spec.image_id;
    }

    // 两种路径均创建目标上下文，供后续操作接管。
    *dst_image_ctx = I::create(other_image_name, other_image_id, nullptr,
                               other_io_ctx, false);
  }

  // 导入无独立源、或撤销推迟打开目标时可跳过此段。
  if (other_image_ctx != nullptr) {
    // 按已确定的格式和迁移标志打开配对镜像。
    r = (*other_image_ctx)->state->open(flags);
    if (r < 0) {
      lderr(cct) << "failed to open " << other_image_type << " image "
                 << other_io_ctx.get_pool_name()
                 << "/" << (other_image_id.empty() ?
                              other_image_name : other_image_id)
                 << ": " << cpp_strerror(r) << dendl;
      // 打开失败后清空对应输出，退出时只关闭其余上下文。
      *other_image_ctx = nullptr;
      return r;
    }

    // 读取另一端自己的记录，快照映射等信息不能由首端推断。
    r = cls_client::migration_get(&(*other_image_ctx)->md_ctx,
                                  (*other_image_ctx)->header_oid,
                                  other_migration_spec);
    if (r < 0) {
      lderr(cct) << "failed retrieving migration header: " << cpp_strerror(r)
                 << dendl;
      return r;
    }

    ldout(cct, 20) << other_image_type << " migration spec: "
                   << *other_migration_spec << dendl;
  }

  // 推迟打开目标时不在这里合并阶段信息。
  if (!skip_open_dst_image) {
    // legacy clients will only store status in the source images
    // 普通迁移沿用首次读到的阶段和说明，兼容旧版从源端查询。
    if (dst_migration_spec->source_spec.empty()) {
      dst_migration_spec->state = migration_spec.state;
      dst_migration_spec->state_description =
        migration_spec.state_description;
    }
  }

  return 0;
}

// 把撤销时的回拷与删除折算到同一条进度线上。
class SteppedProgressContext : public ProgressContext {
public:
  // 由调用方根据有无本地源决定步骤总数。
  SteppedProgressContext(ProgressContext* progress_ctx, size_t total_steps)
    : m_progress_ctx(progress_ctx), m_total_steps(total_steps) {
  }

  // 仅在还有下一步时才允许推进步骤编号。
  void next_step() {
    ceph_assert(m_current_step < m_total_steps);
    ++m_current_step;
  }

  // 以本次上报的对象总数为每一步的权重并转发结果。
  int update_progress(uint64_t object_number,
                      uint64_t object_count) override {
    // 当前对象位置加上前面完整步骤的份额。
    return m_progress_ctx->update_progress(
      object_number + (object_count * (m_current_step - 1)),
      object_count * m_total_steps);
  }

private:
  // 借用撤销入口传入的进度接收器。
  ProgressContext* m_progress_ctx;
  // 普通撤销分两步，仅删除目标时为一步。
  size_t m_total_steps;
  // 步骤从一开始，首步不加任何偏移。
  size_t m_current_step = 1;
};

} // anonymous namespace

// 检查本地源是否可迁移，并以源布局补足目标选项。
template <typename I>
int Migration<I>::prepare(librados::IoCtx& io_ctx,
                          const std::string &image_name,
                          librados::IoCtx& dest_io_ctx,
                          const std::string &dest_image_name_,
                          ImageOptions& opts) {
  CephContext* cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  // 不指定目标名时沿用原名，后续必须先腾出目录入口。
  std::string dest_image_name = dest_image_name_.empty() ? image_name :
    dest_image_name_;

  ldout(cct, 10) << io_ctx.get_pool_name() << "/" << image_name << " -> "
                 << dest_io_ctx.get_pool_name() << "/" << dest_image_name
                 << ", opts=" << opts << dendl;

  // 正常打开源以读取特性、布局和活动观察者。
  auto src_image_ctx = I::create(image_name, "", nullptr, io_ctx, false);
  int r = src_image_ctx->state->open(0);
  if (r < 0) {
    lderr(cct) << "failed to open image: " << cpp_strerror(r) << dendl;
    return r;
  }
  // 打开成功后无论校验还是准备失败都由此关闭源。
  BOOST_SCOPE_EXIT_TPL(src_image_ctx) {
    src_image_ctx->state->close();
  } BOOST_SCOPE_EXIT_END;

  std::list<obj_watch_t> watchers;
  // 排除本实例和镜像同步实例，只检查其余使用者。
  int flags = librbd::image::LIST_WATCHERS_FILTER_OUT_MY_INSTANCE |
              librbd::image::LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES;
  C_SaferCond on_list_watchers;
  // 异步列举观察者，结果写入当前作用域的列表。
  auto list_watchers_request = librbd::image::ListWatchersRequest<I>::create(
      *src_image_ctx, flags, &watchers, &on_list_watchers);
  list_watchers_request->send();
  // 等待列表完成，查询失败不能推定镜像空闲。
  r = on_list_watchers.wait();
  if (r < 0) {
    lderr(cct) << "failed listing watchers:" << cpp_strerror(r) << dendl;
    return r;
  }
  // 仍有其他观察者时拒绝隐藏源名。
  if (!watchers.empty()) {
    lderr(cct) << "image has watchers - not migrating" << dendl;
    return -EBUSY;
  }

  // 默认创建新版镜像，并把缺省值写回选项。
  uint64_t format = 2;
  if (opts.get(RBD_IMAGE_OPTION_FORMAT, &format) != 0) {
    opts.set(RBD_IMAGE_OPTION_FORMAT, format);
  }
  // 即便源为旧格式，目标也必须是格式二。
  if (format != 2) {
    lderr(cct) << "unsupported destination image format: " << format << dendl;
    return -EINVAL;
  }

  uint64_t features;
  {
    // 共享锁下取得源特性作为默认值，随后允许显式覆盖。
    std::shared_lock image_locker{src_image_ctx->image_lock};
    features = src_image_ctx->features;
  }
  // 用户提供特性时以指定集合为准。
  opts.get(RBD_IMAGE_OPTION_FEATURES, &features);
  // 拒绝本客户端无法识别的特性位。
  if ((features & ~RBD_FEATURES_ALL) != 0) {
    lderr(cct) << "librbd does not support requested features" << dendl;
    return -ENOSYS;
  }
  // 保存最终特性供后续校验克隆依赖。
  opts.set(RBD_IMAGE_OPTION_FEATURES, features);

  // 对象大小以二为底的指数默认沿用源布局。
  uint64_t order = src_image_ctx->order;
  if (opts.get(RBD_IMAGE_OPTION_ORDER, &order) != 0) {
    opts.set(RBD_IMAGE_OPTION_ORDER, order);
  }
  // 创建前校验指数范围，失败时源仍在目录内。
  r = image::CreateRequest<I>::validate_order(cct, order);
  if (r < 0) {
    return r;
  }

  // 未指定条带单元字节数时继承源值。
  uint64_t stripe_unit = src_image_ctx->stripe_unit;
  if (opts.get(RBD_IMAGE_OPTION_STRIPE_UNIT, &stripe_unit) != 0) {
    opts.set(RBD_IMAGE_OPTION_STRIPE_UNIT, stripe_unit);
  }
  // 每组条带跨越的对象数可单独覆盖。
  uint64_t stripe_count = src_image_ctx->stripe_count;
  if (opts.get(RBD_IMAGE_OPTION_STRIPE_COUNT, &stripe_count) != 0) {
    opts.set(RBD_IMAGE_OPTION_STRIPE_COUNT, stripe_count);
  }

  // 默认保留父关系，显式展平选项由迁移层消费。
  uint64_t flatten = 0;
  if (opts.get(RBD_IMAGE_OPTION_FLATTEN, &flatten) == 0) {
    // 从普通创建选项中移除该项，稍后据此选择创建或克隆。
    opts.unset(RBD_IMAGE_OPTION_FLATTEN);
  }

  ldout(cct, 20) << "updated opts=" << opts << dendl;

  // 预先分配目标 ID，便于创建前就把目标位置记到源头。
  auto dst_image_ctx = I::create(
    dest_image_name, util::generate_image_id(dest_io_ctx), nullptr,
    dest_io_ctx, false);
  // 共享锁下复制源身份，构造指回源的目标记录。
  src_image_ctx->image_lock.lock_shared();
  // 初始快照映射为空，重叠范围待目标快照复制完成后填写。
  cls::rbd::MigrationSpec dst_migration_spec{
    cls::rbd::MIGRATION_HEADER_TYPE_DST,
    src_image_ctx->md_ctx.get_id(), src_image_ctx->md_ctx.get_namespace(),
    src_image_ctx->name, src_image_ctx->id, "", {}, 0, false,
    cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, flatten > 0,
    cls::rbd::MIGRATION_STATE_PREPARING, ""};
  // 释放源元数据锁后再进入涉及异步请求的准备流程。
  src_image_ctx->image_lock.unlock_shared();

  // 准备入口没有对外进度接收器。
  Migration migration(src_image_ctx, dst_image_ctx, dst_migration_spec,
                      opts, nullptr);
  // 继续验证快照、隐藏源并建立目标。
  r = migration.prepare();

  return r;
}

// 打开源描述指定的数据源，单独创建导入目标。
template <typename I>
int Migration<I>::prepare_import(
    const std::string& source_spec, librados::IoCtx& dest_io_ctx,
    const std::string &dest_image_name, ImageOptions& opts) {
  // 导入无法从本地源目录推断目标，三项定位信息都必须有效。
  if (source_spec.empty() || !dest_io_ctx.is_valid() ||
      dest_image_name.empty()) {
    return -EINVAL;
  }

  auto cct = reinterpret_cast<CephContext *>(dest_io_ctx.cct());
  ldout(cct, 10) << source_spec << " -> "
                 << dest_io_ctx.get_pool_name() << "/"
                 << dest_image_name << ", opts=" << opts << dendl;

  I* src_image_ctx;
  librados::Rados* src_rados;
  C_SaferCond open_ctx;
  // 请求打开源的当前版本，原生 RBD 源可另建集群连接，其他格式由格式接口接管。
  auto req = migration::OpenSourceImageRequest<I>::create(
    dest_io_ctx, nullptr, CEPH_NOSNAP,
    {-1, "", "", "", source_spec, {}, 0, false}, &src_image_ctx, &src_rados,
    &open_ctx);
  req->send();

  // 等待源格式和连接初始化成功后才使用输出指针。
  int r = open_ctx.wait();
  if (r < 0) {
    lderr(cct) << "failed to open source image: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 先关闭源镜像再销毁其可能依赖的集群连接。
  BOOST_SCOPE_EXIT_TPL(src_image_ctx, src_rados) {
    src_image_ctx->state->close();
    delete src_rados;
  } BOOST_SCOPE_EXIT_END;

  // 导入默认使用格式二，并将缺省值写回创建选项。
  uint64_t image_format = 2;
  if (opts.get(RBD_IMAGE_OPTION_FORMAT, &image_format) != 0) {
    opts.set(RBD_IMAGE_OPTION_FORMAT, image_format);
  }
  // 非新版目标无法沿用此导入路径。
  if (image_format != 2) {
    lderr(cct) << "unsupported destination image format: " << image_format
               << dendl;
    return -EINVAL;
  }

  ldout(cct, 20) << "updated opts=" << opts << dendl;

  // use json-spirit to clean-up json formatting
  json_spirit::mObject source_spec_object;
  json_spirit::mValue json_root;
  // 尝试将源描述解析为对象以便统一序列化。
  if(json_spirit::read(source_spec, json_root)) {
    try {
      // 解析成功但根值不是对象时返回参数错误。
      source_spec_object = json_root.get_obj();
    } catch (std::runtime_error&) {
      lderr(cct) << "failed to clean source spec" << dendl;
      return -EINVAL;
    }
  }

  // 为导入目标分配新 ID，不改写外部源的目录。
  auto dst_image_ctx = I::create(
    dest_image_name, util::generate_image_id(dest_io_ctx), nullptr,
    dest_io_ctx, false);
  // 以负一标记未指定本地源池，保存源描述并要求展平。
  cls::rbd::MigrationSpec dst_migration_spec{
    cls::rbd::MIGRATION_HEADER_TYPE_DST, -1, "", "", "",
    json_spirit::write(source_spec_object), {},
    0, false, cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, true,
    cls::rbd::MIGRATION_STATE_PREPARING, ""};

  Migration migration(src_image_ctx, dst_image_ctx, dst_migration_spec,
                      opts, nullptr);
  // 直接建立目标，跳过本地源的隐藏和组迁移。
  return migration.prepare_import();
}

// 恢复已准备或执行中迁移的目标视图并开始搬移数据。
template <typename I>
int Migration<I>::execute(librados::IoCtx& io_ctx,
                          const std::string &image_name,
                          ProgressContext &prog_ctx) {
  CephContext* cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  ldout(cct, 10) << io_ctx.get_pool_name() << "/" << image_name << dendl;

  I *src_image_ctx;
  I *dst_image_ctx;
  cls::rbd::MigrationSpec src_migration_spec;
  cls::rbd::MigrationSpec dst_migration_spec;
  // 需要实际打开目标，普通迁移同时得到源上下文。
  int r = open_images(io_ctx, image_name, &src_image_ctx, &dst_image_ctx,
                      &src_migration_spec, &dst_migration_spec, false);
  if (r < 0) {
    return r;
  }

  // ensure the destination loads the migration info
  // 取消探测时的忽略标志，确保刷新装入迁移父关系。
  dst_image_ctx->ignore_migrating = false;
  r = dst_image_ctx->state->refresh();
  // 刷新失败在下方关闭守卫建立之前直接返回。
  if (r < 0) {
    lderr(cct) << "failed to refresh destination image: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  // 正常进入状态校验后，退出时先关目标再关可能存在的源。
  BOOST_SCOPE_EXIT_TPL(src_image_ctx, dst_image_ctx) {
    dst_image_ctx->state->close();
    if (src_image_ctx != nullptr) {
      src_image_ctx->state->close();
    }
  } BOOST_SCOPE_EXIT_END;

  // 允许中断后重入执行中阶段，拒绝未准备好或已经执行完的记录。
  if (dst_migration_spec.state != cls::rbd::MIGRATION_STATE_PREPARED &&
      dst_migration_spec.state != cls::rbd::MIGRATION_STATE_EXECUTING) {
    lderr(cct) << "current migration state is '" << dst_migration_spec.state
               << "' (should be 'prepared')" << dendl;
    return -EINVAL;
  }

  ldout(cct, 5) << "migrating ";
  if (!dst_migration_spec.source_spec.empty()) {
    *_dout << dst_migration_spec.source_spec;
  } else {
    *_dout << src_image_ctx->md_ctx.get_pool_name() << "/"
           << src_image_ctx->name;
  }
  *_dout << " -> " << dst_image_ctx->md_ctx.get_pool_name() << "/"
         << dst_image_ctx->name << dendl;

  ImageOptions opts;
  // 把调用方的进度对象借给本次执行过程。
  Migration migration(src_image_ctx, dst_image_ctx, dst_migration_spec,
                      opts, &prog_ctx);
  // 由实例方法负责推进阶段并等待对象迁移完成。
  r = migration.execute();
  if (r < 0) {
    return r;
  }

  return 0;
}

// 重建撤销所需的上下文，目标由撤销逻辑自行打开。
template <typename I>
int Migration<I>::abort(librados::IoCtx& io_ctx, const std::string &image_name,
                        ProgressContext &prog_ctx) {
  CephContext* cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  ldout(cct, 10) << io_ctx.get_pool_name() << "/" << image_name << dendl;

  I *src_image_ctx;
  I *dst_image_ctx;
  cls::rbd::MigrationSpec src_migration_spec;
  cls::rbd::MigrationSpec dst_migration_spec;
  // 推迟目标打开，以便在目标不完整时仍尝试恢复本地源。
  int r = open_images(io_ctx, image_name, &src_image_ctx, &dst_image_ctx,
                      &src_migration_spec, &dst_migration_spec, true);
  if (r < 0) {
    return r;
  }

  ldout(cct, 5) << "canceling incomplete migration ";
  if (!dst_migration_spec.source_spec.empty()) {
    *_dout << dst_migration_spec.source_spec;
  } else {
    *_dout << src_image_ctx->md_ctx.get_pool_name() << "/"
           << src_image_ctx->name;
  }
  *_dout << " -> " << dst_image_ctx->md_ctx.get_pool_name() << "/"
         << dst_image_ctx->name << dendl;

  ImageOptions opts;
  // 沿用记录中的目标身份和调用方提供的撤销进度。
  Migration migration(src_image_ctx, dst_image_ctx, dst_migration_spec,
                      opts, &prog_ctx);
  // 先处理目标清理和源恢复，再由外层关闭源。
  r = migration.abort();

  // 导入没有独立源上下文，普通迁移无论成功与否都关闭源。
  if (src_image_ctx != nullptr) {
    src_image_ctx->state->close();
  }

  if (r < 0) {
    return r;
  }

  return 0;
}

// 校验执行完毕后才允许开始不可逆的源清理。
template <typename I>
int Migration<I>::commit(librados::IoCtx& io_ctx,
                         const std::string &image_name,
                         ProgressContext &prog_ctx) {
  CephContext* cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  ldout(cct, 10) << io_ctx.get_pool_name() << "/" << image_name << dendl;

  I *src_image_ctx;
  I *dst_image_ctx;
  cls::rbd::MigrationSpec src_migration_spec;
  cls::rbd::MigrationSpec dst_migration_spec;
  // 重新打开迁移对并读取当前阶段。
  int r = open_images(io_ctx, image_name, &src_image_ctx, &dst_image_ctx,
                      &src_migration_spec, &dst_migration_spec, false);
  if (r < 0) {
    return r;
  }

  // 未执行完毕时关闭已打开的两端并返回参数错误。
  if (dst_migration_spec.state != cls::rbd::MIGRATION_STATE_EXECUTED) {
    lderr(cct) << "current migration state is '" << dst_migration_spec.state
              << "' (should be 'executed')" << dendl;
    dst_image_ctx->state->close();
    if (src_image_ctx != nullptr) {
      src_image_ctx->state->close();
    }
    return -EINVAL;
  }

  // ensure the destination loads the migration info
  // 恢复目标正常迁移视图，使收尾使用刷新后的元数据。
  dst_image_ctx->ignore_migrating = false;
  r = dst_image_ctx->state->refresh();
  // 刷新错误会在实例方法的关闭守卫生效前返回。
  if (r < 0) {
    lderr(cct) << "failed to refresh destination image: " << cpp_strerror(r)
               << dendl;
    return r;
  }

  ldout(cct, 5) << "migrating ";
  if (!dst_migration_spec.source_spec.empty()) {
    *_dout << dst_migration_spec.source_spec;
  } else {
    *_dout << src_image_ctx->md_ctx.get_pool_name() << "/"
           << src_image_ctx->name;
  }
  *_dout << " -> " << dst_image_ctx->md_ctx.get_pool_name() << "/"
         << dst_image_ctx->name << dendl;

  ImageOptions opts;
  // 将进度对象交给提交阶段用于报告源镜像删除进度。
  Migration migration(src_image_ctx, dst_image_ctx, dst_migration_spec,
                      opts, &prog_ctx);
  // 实例方法接管两端关闭职责，外层不再重复关闭。
  r = migration.commit();

  // image_ctx is closed in commit when removing src image
  if (r < 0) {
    return r;
  }

  return 0;
}

// 按给定名称查询两端身份、阶段和进度说明。
template <typename I>
int Migration<I>::status(librados::IoCtx& io_ctx,
                         const std::string &image_name,
                         image_migration_status_t *status) {
  CephContext* cct = reinterpret_cast<CephContext *>(io_ctx.cct());

  ldout(cct, 10) << io_ctx.get_pool_name() << "/" << image_name << dendl;

  I *src_image_ctx;
  I *dst_image_ctx;
  cls::rbd::MigrationSpec src_migration_spec;
  cls::rbd::MigrationSpec dst_migration_spec;
  // 取得配对记录，导入仅需目标和源描述。
  int r = open_images(io_ctx, image_name, &src_image_ctx, &dst_image_ctx,
                      &src_migration_spec, &dst_migration_spec, false);
  if (r < 0) {
    return r;
  }

  ldout(cct, 5) << "migrating ";
  if (!dst_migration_spec.source_spec.empty()) {
    *_dout << dst_migration_spec.source_spec;
  } else {
    *_dout << src_image_ctx->md_ctx.get_pool_name() << "/"
           << src_image_ctx->name;
  }
  *_dout << " -> " << dst_image_ctx->md_ctx.get_pool_name() << "/"
         << dst_image_ctx->name << dendl;

  ImageOptions opts;
  // 查询不搬移对象，因此不传进度接收器。
  Migration migration(src_image_ctx, dst_image_ctx, dst_migration_spec,
                      opts, nullptr);
  // 将内部记录映射到公开状态结构。
  r = migration.status(status);

  // 在返回查询结果前释放目标及存在的本地源。
  dst_image_ctx->state->close();
  if (src_image_ctx != nullptr) {
    src_image_ctx->state->close();
  }

  if (r < 0) {
    return r;
  }

  return 0;
}

// 为已打开的镜像返回可供迁移源接口使用的描述。
template <typename I>
int Migration<I>::get_source_spec(I* image_ctx, std::string* source_spec) {
  auto cct = image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 共享锁下复制迁移信息，释放后再做可能阻塞的头对象查询。
  image_ctx->image_lock.lock_shared();
  auto migration_info = image_ctx->migration_info;
  image_ctx->image_lock.unlock_shared();

  // 执行完成后本地可能没有迁移父信息，仍可直接查头。
  if (migration_info.empty()) {
    // attempt to directly read the spec in case the state is EXECUTED
    cls::rbd::MigrationSpec migration_spec;
    // 读取持久化记录，缺项时将不存在原样返回。
    int r = cls_client::migration_get(&image_ctx->md_ctx, image_ctx->header_oid,
                                      &migration_spec);
    if (r == -ENOENT) {
      return r;
    } else if (r < 0) {
      lderr(cct) << "failed retrieving migration header: " << cpp_strerror(r)
                 << dendl;
      return r;
    }

    // 仅取构造源描述需要的定位字段，无需复制快照映射。
    migration_info = {
      migration_spec.pool_id, migration_spec.pool_namespace,
      migration_spec.image_name, migration_spec.image_id,
      migration_spec.source_spec, {}, 0, false};
  }

  // 新记录已有源描述，直接交给调用方。
  if (!migration_info.source_spec.empty()) {
    *source_spec = migration_info.source_spec;
  } else {
    // legacy migration source
    // 旧记录按池、命名空间、名称和 ID 生成原生源描述。
    *source_spec = migration::NativeFormat<I>::build_source_spec(
      migration_info.pool_id,
      migration_info.pool_namespace,
      migration_info.image_name,
      migration_info.image_id);
  }

  return 0;
}

// 将目标记录和镜像上下文组合成两份相互指向的迁移信息。
template <typename I>
Migration<I>::Migration(ImageCtx* src_image_ctx,
                        ImageCtx* dst_image_ctx,
                        const cls::rbd::MigrationSpec& dst_migration_spec,
                        ImageOptions& opts, ProgressContext *prog_ctx)
  : m_cct(dst_image_ctx->cct),
    m_src_image_ctx(src_image_ctx), m_dst_image_ctx(dst_image_ctx),
    m_dst_io_ctx(dst_image_ctx->md_ctx), m_dst_image_name(dst_image_ctx->name),
    m_dst_image_id(dst_image_ctx->id),
    // 目标头按预分配的 ID 定位，不依赖之后的目录变动。
    m_dst_header_oid(util::header_name(m_dst_image_id)),
    m_image_options(opts), m_flatten(dst_migration_spec.flatten),
    m_mirroring(dst_migration_spec.mirroring),
    m_mirror_image_mode(dst_migration_spec.mirror_image_mode),
    m_prog_ctx(prog_ctx),
    // 构造源端视角的记录，位置指向目标而状态取自传入记录。
    m_src_migration_spec(cls::rbd::MIGRATION_HEADER_TYPE_SRC,
                         m_dst_io_ctx.get_id(), m_dst_io_ctx.get_namespace(),
                         m_dst_image_name, m_dst_image_id, "", {}, 0,
                         m_mirroring, m_mirror_image_mode, m_flatten,
                         dst_migration_spec.state,
                         dst_migration_spec.state_description),
    m_dst_migration_spec(dst_migration_spec) {
  // 复制独立的元数据访问上下文供后续创建和写头操作使用。
  m_dst_io_ctx.dup(dst_image_ctx->md_ctx);
}

// 本地准备按已完成的副作用选择不同的失败恢复步骤。
template <typename I>
int Migration<I>::prepare() {
  ldout(m_cct, 10) << dendl;

  // 目标上下文尚未被创建或删除流程接管时，由准备函数关闭。
  BOOST_SCOPE_EXIT_TPL(&m_dst_image_ctx) {
    if (m_dst_image_ctx != nullptr) {
      m_dst_image_ctx->state->close();
    }
  } BOOST_SCOPE_EXIT_END;

  // 改变目录和同步状态前先检查快照类型与子镜像依赖。
  int r = validate_src_snaps(m_src_image_ctx);
  if (r < 0) {
    return r;
  }

  // 保存原同步模式并停用，失败时还没有移除源名称。
  r = disable_mirroring(m_src_image_ctx, &m_mirroring, &m_mirror_image_mode);
  if (r < 0) {
    return r;
  }

  // 隐藏源镜像，为同名目标腾出目录位置。
  r = unlink_src_image(m_src_image_ctx);
  if (r < 0) {
    // 隐藏失败时尝试恢复同步，返回值仍取隐藏操作的错误。
    enable_mirroring(m_src_image_ctx, m_mirroring, m_mirror_image_mode);
    return r;
  }

  // 将去向写入已隐藏的源镜像头。
  r = set_src_migration(m_src_image_ctx);
  if (r < 0) {
    // 写源记录失败时依次尝试恢复目录和同步，保留原错误。
    relink_src_image(m_src_image_ctx);
    enable_mirroring(m_src_image_ctx, m_mirroring, m_mirror_image_mode);
    return r;
  }

  // 创建目标并复制快照和元数据，实际数据迁移留给执行阶段。
  r = create_dst_image(&m_dst_image_ctx);
  if (r < 0) {
    // 尝试撤销并保留创建错误，但目标打开阶段起可能已清空撤销所需的指针。
    abort();
    return r;
  }

  ldout(m_cct, 10) << "succeeded" << dendl;

  return 0;
}

// 导入不改动源目录，直接创建目标并准备源描述。
template <typename I>
int Migration<I>::prepare_import() {
  ldout(m_cct, 10) << dendl;

  // 退出时仅关闭尚未转交给创建流程的目标上下文。
  BOOST_SCOPE_EXIT_TPL(&m_dst_image_ctx) {
    if (m_dst_image_ctx != nullptr) {
      m_dst_image_ctx->state->close();
    }
  } BOOST_SCOPE_EXIT_END;

  // 复用目标创建流程，源描述决定是否跳过组和子镜像迁移。
  int r = create_dst_image(&m_dst_image_ctx);
  if (r < 0) {
    // 此处仍持有导入源，撤销时会进入有源分支，与重新按名称撤销导入不同。
    abort();
    return r;
  }

  return 0;
}

// 在对象迁移前后更新阶段，进度写的生命周期限制在两次更新之间。
template <typename I>
int Migration<I>::execute() {
  ldout(m_cct, 10) << dendl;

  // 先写执行中并清空旧说明，失败则不启动对象请求。
  int r = set_state(cls::rbd::MIGRATION_STATE_EXECUTING, "");
  if (r < 0) {
    return r;
  }

  {
    // 目标端进度写入自己的头，并将原始计数传给调用方。
    MigrationProgressContext dst_prog_ctx(
      m_dst_image_ctx->md_ctx, m_dst_image_ctx->header_oid,
      cls::rbd::MIGRATION_STATE_EXECUTING, m_prog_ctx);
    std::optional<MigrationProgressContext> src_prog_ctx;
    // 有独立源时再套一层，使两端分别合并各自的进度更新。
    if (m_src_image_ctx != nullptr) {
      src_prog_ctx.emplace(m_src_image_ctx->md_ctx, m_src_image_ctx->header_oid,
                           cls::rbd::MIGRATION_STATE_EXECUTING, &dst_prog_ctx);
    }

    // 每轮通过目标操作层执行迁移，由其选择本地或远端持锁者。
    while (true) {
      // 仍在当前重叠范围内的对象用空写触发复制，超出范围的对象按快照映射深复制。
      r = m_dst_image_ctx->operations->migrate(
        // 普通迁移由源端转发至目标端，导入只更新目标。
        *(src_prog_ctx ? &src_prog_ctx.value() : &dst_prog_ctx));
      // 操作层自行处理重启请求，这里只对返回的只读错误复查独占锁。
      if (r == -EROFS) {
        // 读锁保护锁指针，只有锁仍存在且不接受内部操作时才重试。
        std::shared_lock owner_locker{m_dst_image_ctx->owner_lock};
        if (m_dst_image_ctx->exclusive_lock != nullptr &&
          !m_dst_image_ctx->exclusive_lock->accept_ops()) {
          ldout(m_cct, 5) << "lost exclusive lock, retrying remote" << dendl;
          // 离开本轮即释放读锁，由操作层重新选择本地执行或转发。
          continue;
        }
      }
      // 未关停的锁在获取后处理阶段仍接受内部操作，此时只读错误也会结束循环。
      break;
    }
  }

  // 对象迁移失败不写执行完毕，保留执行中状态供重新进入。
  if (r < 0) {
    lderr(m_cct) << "migration failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 离开作用域时已等各端在途写结束，旧进度写不会再覆盖执行完毕状态。
  r = set_state(cls::rbd::MIGRATION_STATE_EXECUTED, "");
  if (r < 0) {
    return r;
  }

  // 阶段写入成功后通知目标观察者刷新。
  m_dst_image_ctx->notify_update();

  ldout(m_cct, 10) << "succeeded" << dendl;

  return 0;
}

// 撤销时先保护本地源，再处理目标数据、克隆关系和目录。
template <typename I>
int Migration<I>::abort() {
  ldout(m_cct, 10) << dendl;

  int r;
  // 导入通常没有本地源，此时无需申请源端独占锁。
  if (m_src_image_ctx != nullptr) {
    // 持所有权读锁检查独占锁指针及本实例是否已经持锁。
    m_src_image_ctx->owner_lock.lock_shared();
    if (m_src_image_ctx->exclusive_lock != nullptr &&
        !m_src_image_ctx->exclusive_lock->is_lock_owner()) {
      C_SaferCond ctx;
      // 异步申请源锁，避免回拷与其他所有者的更新冲突。
      m_src_image_ctx->exclusive_lock->acquire_lock(&ctx);
      // 等待前释放本地读锁，允许取锁回调推进所有权状态。
      m_src_image_ctx->owner_lock.unlock_shared();
      r = ctx.wait();
      // 未取得源锁时停止撤销，不开始目标清理。
      if (r < 0) {
        lderr(m_cct) << "error acquiring exclusive lock: " << cpp_strerror(r)
                     << dendl;
        return r;
      }
    } else {
      // 无需申请时同样释放所有权读锁。
      m_src_image_ctx->owner_lock.unlock_shared();
    }
  }

  group_info_t group_info;
  // 负一表示尚未取得需要恢复的组信息。
  group_info.pool = -1;

  // 此处直接使用预留的目标，未检查准备失败时创建流程是否已将它清空。
  r = m_dst_image_ctx->state->open(OPEN_FLAG_IGNORE_MIGRATING);
  if (r < 0) {
    ldout(m_cct, 1) << "failed to open destination image: " << cpp_strerror(r)
                    << dendl;
    // 打开失败就跳过目标清理，若也没有独立源，撤销会直接返回成功。
    m_dst_image_ctx = nullptr;
  } else {
    // 目标成功打开后，提前返回时由守卫关闭尚未移交的镜像。
    BOOST_SCOPE_EXIT_TPL(&m_dst_image_ctx) {
      if (m_dst_image_ctx != nullptr) {
        m_dst_image_ctx->state->close();
      }
    } BOOST_SCOPE_EXIT_END;

    std::list<obj_watch_t> watchers;
    // 排除当前实例和镜像同步实例，检查其他客户端是否仍在使用目标。
    int flags = librbd::image::LIST_WATCHERS_FILTER_OUT_MY_INSTANCE |
                librbd::image::LIST_WATCHERS_FILTER_OUT_MIRROR_INSTANCES;
    C_SaferCond on_list_watchers;
    // 将观察者列表交给异步查询填充。
    auto list_watchers_request = librbd::image::ListWatchersRequest<I>::create(
        *m_dst_image_ctx, flags, &watchers, &on_list_watchers);
    list_watchers_request->send();
    // 查询完成前不能据空列表决定删除目标。
    r = on_list_watchers.wait();
    if (r < 0) {
      lderr(m_cct) << "failed listing watchers:" << cpp_strerror(r) << dendl;
      return r;
    }
    // 仍有其他使用者时返回忙，尚未写入撤销中状态。
    if (!watchers.empty()) {
      lderr(m_cct) << "image has watchers - cannot abort migration" << dendl;
      return -EBUSY;
    }

    // ensure destination image is now read-only
    // 标记撤销中，正常刷新目标的可写客户端将收到只读错误。
    r = set_state(cls::rbd::MIGRATION_STATE_ABORTING, "");
    if (r < 0) {
      return r;
    }

    // 有源时把进度分为回拷和删除两步，导入通常只需删除。
    SteppedProgressContext progress_ctx(
      m_prog_ctx, (m_src_image_ctx != nullptr ? 2 : 1));
    // 只有存在源上下文时才会执行反向数据复制和子引用修复。
    if (m_src_image_ctx != nullptr) {
      // copy dst HEAD -> src HEAD
      // 将目标当前版本回拷给原源，此处没有检查复制返回值。
      revert_data(m_dst_image_ctx, m_src_image_ctx, &progress_ctx);
      // 即便回拷报错也会切换到下一步的进度区间。
      progress_ctx.next_step();

      ldout(m_cct, 10) << "relinking children" << dendl;
      // 先把克隆的父关系修回源，失败时保留目标供后续修复。
      r = relink_children(m_dst_image_ctx, m_src_image_ctx);
      if (r < 0) {
        return r;
      }
    }

    ldout(m_cct, 10) << "removing dst image snapshots" << dendl;
    std::vector<librbd::snap_info_t> snaps;
    // 枚举目标快照，删除镜像前必须先处理这些记录。
    r = Snapshot<I>::list(m_dst_image_ctx, snaps);
    if (r < 0) {
      lderr(m_cct) << "failed listing snapshots: " << cpp_strerror(r)
                   << dendl;
      return r;
    }

    // 按列举顺序逐个删除，遇错即停，之前的删除不会回滚。
    for (auto &snap : snaps) {
      librbd::NoOpProgressContext prog_ctx;
      // 按用户快照名请求解除保护并删除，不再要求展平子镜像。
      int r = Snapshot<I>::remove(m_dst_image_ctx, snap.name.c_str(),
                                  RBD_SNAP_REMOVE_UNPROTECT, prog_ctx);
      if (r < 0) {
        lderr(m_cct) << "failed removing snapshot: " << cpp_strerror(r)
                     << dendl;
        return r;
      }
    }

    ldout(m_cct, 10) << "removing group" << dendl;

    // 将目标移出组并暂存组信息，无组时仍可继续。
    r = remove_group(m_dst_image_ctx, &group_info);
    if (r < 0 && r != -ENOENT) {
      return r;
    }

    ldout(m_cct, 10) << "removing dst image" << dendl;

    // 删除时须继续忽略迁移状态，以免走普通迁移视图。
    ceph_assert(m_dst_image_ctx->ignore_migrating);

    // 保留异步引擎和池连接，删除请求会关闭目标上下文。
    auto asio_engine = m_dst_image_ctx->asio_engine;
    librados::IoCtx dst_io_ctx(m_dst_image_ctx->md_ctx);

    C_SaferCond on_remove;
    // 按普通目录中的镜像执行非强制删除，并借用分步进度。
    auto req = librbd::image::RemoveRequest<>::create(
      dst_io_ctx, m_dst_image_ctx, false, false, progress_ctx,
      asio_engine->get_work_queue(), &on_remove);
    req->send();
    // 等待删除请求收尾后才能检查其结果。
    r = on_remove.wait();

    // 上下文已交给删除请求，失败时也不能由退出守卫再次关闭。
    m_dst_image_ctx = nullptr;

    // 目标删除失败时不继续恢复源名称。
    if (r < 0) {
      lderr(m_cct) << "failed removing destination image '"
                   << dst_io_ctx.get_pool_name() << "/" << m_dst_image_name
                   << " (" << m_dst_image_id << ")': " << cpp_strerror(r)
                   << dendl;
      return r;
    }
  }

  // 本地源存在时才需要恢复其目录和服务状态。
  if (m_src_image_ctx != nullptr) {
    // 先恢复源名称，后续按名称加入组依赖这个入口。
    r = relink_src_image(m_src_image_ctx);
    if (r < 0) {
      return r;
    }

    // 将源重新加入从目标移除时记下的组。
    r = add_group(m_src_image_ctx, group_info);
    if (r < 0) {
      return r;
    }

    // 移除源头迁移标记，允许普通客户端重新按正常镜像打开。
    r = remove_migration(m_src_image_ctx);
    if (r < 0) {
      return r;
    }

    // 最后按原模式和当前池策略恢复同步，此时目录已恢复。
    r = enable_mirroring(m_src_image_ctx, m_mirroring, m_mirror_image_mode);
    if (r < 0) {
      return r;
    }
  }

  ldout(m_cct, 10) << "succeeded" << dendl;

  return 0;
}

// 提交先让目标脱离迁移，再清理本地源并恢复目标同步。
template <typename I>
int Migration<I>::commit() {
  ldout(m_cct, 10) << dendl;

  // 退出时关闭目标，源若已被删除请求接管则不再关闭。
  BOOST_SCOPE_EXIT_TPL(&m_dst_image_ctx, &m_src_image_ctx) {
    m_dst_image_ctx->state->close();
    if (m_src_image_ctx != nullptr) {
      m_src_image_ctx->state->close();
    }
  } BOOST_SCOPE_EXIT_END;

  // 先清除目标迁移记录，后续删除源失败也不会在此补回。
  int r = remove_migration(m_dst_image_ctx);
  if (r < 0) {
    return r;
  }

  // 外部导入没有独立源上下文，不删除外部数据源。
  if (m_src_image_ctx != nullptr) {
    // 删除函数通过二级指针告知守卫源上下文是否已经移交。
    r = remove_src_image(&m_src_image_ctx);
    if (r < 0) {
      return r;
    }
  }

  // 按目标池策略启用同步，失败时前面的清理已经发生。
  r = enable_mirroring(m_dst_image_ctx, m_mirroring, m_mirror_image_mode);
  if (r < 0) {
    return r;
  }

  ldout(m_cct, 10) << "succeeded" << dendl;

  return 0;
}

// 用两份相向的定位信息填充公开迁移状态。
template <typename I>
int Migration<I>::status(image_migration_status_t *status) {
  ldout(m_cct, 10) << dendl;

  // 目标记录保存的是源位置，导入时本地源字段可能为空。
  status->source_pool_id = m_dst_migration_spec.pool_id;
  status->source_pool_namespace = m_dst_migration_spec.pool_namespace;
  status->source_image_name = m_dst_migration_spec.image_name;
  status->source_image_id = m_dst_migration_spec.image_id;
  // 目标位置取自构造时生成的源端视角记录。
  status->dest_pool_id = m_src_migration_spec.pool_id;
  status->dest_pool_namespace = m_src_migration_spec.pool_namespace;
  status->dest_image_name = m_src_migration_spec.image_name;
  status->dest_image_id = m_src_migration_spec.image_id;

  // 显式映射内部枚举，调用方无需依赖内部数值。
  switch (m_src_migration_spec.state) {
  // 错误阶段与无法识别的阶段分开表示。
  case cls::rbd::MIGRATION_STATE_ERROR:
    status->state = RBD_IMAGE_MIGRATION_STATE_ERROR;
    break;
  // 准备中尚未达到允许执行的阶段。
  case cls::rbd::MIGRATION_STATE_PREPARING:
    status->state = RBD_IMAGE_MIGRATION_STATE_PREPARING;
    break;
  // 已准备允许首次执行对象迁移。
  case cls::rbd::MIGRATION_STATE_PREPARED:
    status->state = RBD_IMAGE_MIGRATION_STATE_PREPARED;
    break;
  // 执行中也可能表示上次迁移中断后尚未续做。
  case cls::rbd::MIGRATION_STATE_EXECUTING:
    status->state = RBD_IMAGE_MIGRATION_STATE_EXECUTING;
    break;
  // 执行完毕仍需单独提交才能完成源端清理。
  case cls::rbd::MIGRATION_STATE_EXECUTED:
    status->state = RBD_IMAGE_MIGRATION_STATE_EXECUTED;
    break;
  // 未单列的阶段包括撤销中，统一返回未知。
  default:
    status->state = RBD_IMAGE_MIGRATION_STATE_UNKNOWN;
    break;
  }

  // 文字说明独立返回，百分比可能落后于对象请求。
  status->state_description = m_src_migration_spec.state_description;

  return 0;
}

// 将阶段及说明同步写入指定镜像的头对象。
template <typename I>
int Migration<I>::set_state(I* image_ctx, const std::string& image_description,
                            cls::rbd::MigrationState state,
                            const std::string &description) {
  // 写入失败直接返回该端错误，由上层决定是否继续另一端。
  int r = cls_client::migration_set_state(&image_ctx->md_ctx,
                                          image_ctx->header_oid,
                                          state, description);
  if (r < 0) {
    lderr(m_cct) << "failed to set " << image_description << " "
                 << "migration header: " << cpp_strerror(r) << dendl;
    return r;
  }
  return 0;
}

// 按源后目标的顺序推进阶段，两端更新不具备跨对象原子性。
template <typename I>
int Migration<I>::set_state(cls::rbd::MigrationState state,
                            const std::string &description) {
  int r;
  // 无独立源时只更新目标，否则先写源并检查结果。
  if (m_src_image_ctx != nullptr) {
    r = set_state(m_src_image_ctx, "source", state, description);
    if (r < 0) {
      return r;
    }
  }

  // 目标写入失败时，已成功写入的源端状态不会自动回退。
  r = set_state(m_dst_image_ctx, "destination", state, description);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 列举后逐个校验命名空间，遇到不支持的类型会拒绝整次操作。
template <typename I>
int Migration<I>::list_src_snaps(I* image_ctx,
                                 std::vector<librbd::snap_info_t> *snaps) {
  ldout(m_cct, 10) << dendl;

  // 列举包含所有类型的快照，不能仅凭名称判断可否迁移。
  int r = Snapshot<I>::list(image_ctx, *snaps);
  if (r < 0) {
    lderr(m_cct) << "failed listing snapshots: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 针对每个快照 ID 单独查询类型，查询期间记录可能已变化。
  for (auto &snap : *snaps) {
    librbd::snap_namespace_type_t namespace_type;
    r = Snapshot<I>::get_namespace_type(image_ctx, snap.id,
                                        &namespace_type);
    // 无法确定命名空间时直接返回，不跳过该快照。
    if (r < 0) {
      lderr(m_cct) << "error getting snap namespace type: " << cpp_strerror(r)
                   << dendl;
      return r;
    }

    // 当前路径只支持用户快照，其他类型统一返回忙。
    if (namespace_type != RBD_SNAP_NAMESPACE_TYPE_USER) {
      // 回收站快照可能仍被克隆依赖，需要先处理子镜像。
      if (namespace_type == RBD_SNAP_NAMESPACE_TYPE_TRASH) {
        lderr(m_cct) << "image has snapshots with linked clones that must be "
                     << "deleted or flattened before the image can be migrated"
                     << dendl;
      } else {
        lderr(m_cct) << "image has non-user type snapshots "
                     << "that are not supported by migration" << dendl;
      }
      return -EBUSY;
    }
  }

  return 0;
}

// 验证目标是否有能力保留现有用户快照的子引用。
template <typename I>
int Migration<I>::validate_src_snaps(I* image_ctx) {
  ldout(m_cct, 10) << dendl;

  std::vector<librbd::snap_info_t> snaps;
  // 先排除非用户快照，这一步与是否启用分层无关。
  int r = list_src_snaps(image_ctx, &snaps);
  if (r < 0) {
    return r;
  }

  uint64_t dst_features = 0;
  // 公开准备入口已将最终目标特性写回选项。
  r = m_image_options.get(RBD_IMAGE_OPTION_FEATURES, &dst_features);
  ceph_assert(r == 0);

  // 源未启用分层时无需逐快照查询子镜像。
  if (!image_ctx->test_features(RBD_FEATURE_LAYERING)) {
    return 0;
  }

  // 逐个快照检查所有子引用，任一有依赖的快照都限制目标特性。
  for (auto &snap : snaps) {
    // 共享锁内按源池、命名空间、镜像和快照 ID 组成父标识。
    std::shared_lock image_locker{image_ctx->image_lock};
    cls::rbd::ParentImageSpec parent_spec{image_ctx->md_ctx.get_id(),
                                          image_ctx->md_ctx.get_namespace(),
                                          image_ctx->id, snap.id};
    std::vector<librbd::linked_image_spec_t> child_images;
    // 通过父标识列举子镜像，查找失败不能当作没有子项。
    r = api::Image<I>::list_children(image_ctx, parent_spec,
                                     &child_images);
    if (r < 0) {
      lderr(m_cct) << "failed listing children: " << cpp_strerror(r)
                   << dendl;
      return r;
    }
    // 只有已存在子镜像才要求目标继续支持分层。
    if (!child_images.empty()) {
      ldout(m_cct, 1) << image_ctx->name << "@" << snap.name
                      << " has children" << dendl;

      // 展平目标自身也不能消除其他镜像对这些快照的依赖。
      if ((dst_features & RBD_FEATURE_LAYERING) == 0) {
        lderr(m_cct) << "can't migrate to destination without layering feature: "
                     << "image has children" << dendl;
        return -EINVAL;
      }
    }
  }

  return 0;
}


// 让当前源上下文继续执行管理操作，并向其他客户端公布迁移去向。
template <typename I>
int Migration<I>::set_src_migration(I* image_ctx) {
  ldout(m_cct, 10) << dendl;

  // 本上下文后续刷新时忽略普通源镜像的迁移访问限制。
  image_ctx->ignore_migrating = true;

  // 把预先构造的目标位置写入源头，失败则由准备流程恢复源名。
  int r = cls_client::migration_set(&image_ctx->md_ctx, image_ctx->header_oid,
                                    m_src_migration_spec);
  if (r < 0) {
    lderr(m_cct) << "failed to set source migration header: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 写入成功后通知观察者重新加载镜像状态。
  image_ctx->notify_update();

  return 0;
}

// 清除指定端的迁移标记，供撤销恢复源或提交释放目标。
template <typename I>
int Migration<I>::remove_migration(I *image_ctx) {
  ldout(m_cct, 10) << dendl;

  int r;

  // 直接操作指定镜像头，不依赖本地缓存中的迁移信息。
  r = cls_client::migration_remove(&image_ctx->md_ctx, image_ctx->header_oid);
  // 标记已经消失也满足清理目标，允许重复清理。
  if (r == -ENOENT) {
    r = 0;
  }
  if (r < 0) {
    lderr(m_cct) << "failed removing migration header: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 清理成功后通知其他客户端刷新迁移视图。
  image_ctx->notify_update();

  return 0;
}

// 根据目录格式选择隐藏源名的方法，暂时保留源数据。
template <typename I>
int Migration<I>::unlink_src_image(I* image_ctx) {
  // 旧格式按名称修改目录，新格式可借助回收站保留 ID。
  if (image_ctx->old_format) {
    return v1_unlink_src_image(image_ctx);
  } else {
    return v2_unlink_src_image(image_ctx);
  }
}

// 旧格式只从旧目录移除名称，不删除镜像头。
template <typename I>
int Migration<I>::v1_unlink_src_image(I* image_ctx) {
  ldout(m_cct, 10) << dendl;

  // 在镜像读锁内使用稳定的源名称更新旧目录。
  std::shared_lock image_locker{image_ctx->image_lock};
  // 目录移除失败会阻止后续写入源迁移记录。
  int r = tmap_rm(image_ctx->md_ctx, image_ctx->name);
  if (r < 0) {
    lderr(m_cct) << "failed removing " << image_ctx->name << " from tmap: "
                 << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 新格式通过专用回收站来源隐藏源，保留撤销入口。
template <typename I>
int Migration<I>::v2_unlink_src_image(I* image_ctx) {
  ldout(m_cct, 10) << dendl;

  // 所有权读锁保护锁对象检查，防止检查期间指针被更换。
  image_ctx->owner_lock.lock_shared();
  // 仅本实例持有独占锁时需要主动交还给后续移动流程。
  if (image_ctx->exclusive_lock != nullptr &&
      image_ctx->exclusive_lock->is_lock_owner()) {
    C_SaferCond ctx;
    // 发起异步释放，另一个上下文随后可能需要重新取锁。
    image_ctx->exclusive_lock->release_lock(&ctx);
    // 放开本地读锁再等释放完成，避免阻碍所有权切换。
    image_ctx->owner_lock.unlock_shared();
    int r = ctx.wait();
     // 释放失败时不开始移入回收站。
     if (r < 0) {
      lderr(m_cct) << "error releasing exclusive lock: " << cpp_strerror(r)
                   << dendl;
      return r;
     }
  } else {
    // 未持有独占锁的路径也必须释放本地读锁。
    image_ctx->owner_lock.unlock_shared();
  }

  // 以迁移来源和零延迟移入，普通恢复和用户批量清理会排除此来源。
  int r = Trash<I>::move(image_ctx->md_ctx, RBD_TRASH_IMAGE_SOURCE_MIGRATION,
                         image_ctx->name, 0);
  if (r < 0) {
    lderr(m_cct) << "failed moving image to trash: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  return 0;
}

// 撤销时按源镜像原有格式恢复其目录入口。
template <typename I>
int Migration<I>::relink_src_image(I* image_ctx) {
  // 旧格式无需查询回收站，新格式按稳定 ID 恢复。
  if (image_ctx->old_format) {
    return v1_relink_src_image(image_ctx);
  } else {
    return v2_relink_src_image(image_ctx);
  }
}

// 在旧目录中重新登记源名称。
template <typename I>
int Migration<I>::v1_relink_src_image(I* image_ctx) {
  ldout(m_cct, 10) << dendl;

  // 读锁覆盖取名和写回旧目录，防止期间本地名称变化。
  std::shared_lock image_locker{image_ctx->image_lock};
  // 登记失败时将目录错误传给恢复调用方。
  int r = tmap_set(image_ctx->md_ctx, image_ctx->name);
  if (r < 0) {
    lderr(m_cct) << "failed adding " << image_ctx->name << " to tmap: "
                 << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

// 从专供迁移的回收站记录重建新版源目录。
template <typename I>
int Migration<I>::v2_relink_src_image(I* image_ctx) {
  ldout(m_cct, 10) << dendl;

  // 共享锁内读取源名称和 ID，恢复操作期间保持两者对应。
  std::shared_lock image_locker{image_ctx->image_lock};
  // 仅允许迁移来源，防止误恢复其他原因移入的同名镜像。
  int r = Trash<I>::restore(image_ctx->md_ctx,
                            {cls::rbd::TRASH_IMAGE_SOURCE_MIGRATION},
                            image_ctx->id, image_ctx->name);
  if (r < 0) {
    lderr(m_cct) << "failed restoring image from trash: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  return 0;
}

// 准备目标布局、快照和迁移记录，最后切换组成员与克隆关系。
template <typename I>
int Migration<I>::create_dst_image(I** image_ctx) {
  ldout(m_cct, 10) << dendl;

  uint64_t size;
  cls::rbd::ParentImageSpec parent_spec;
  {
    // 在源镜像读锁内一起取当前字节大小和用于建目标的父标识。
    std::shared_lock image_locker{m_src_image_ctx->image_lock};
    size = m_src_image_ctx->size;

    // use oldest snapshot or HEAD for parent spec
    // 有快照时以最老快照的父关系为准，否则采用当前版本。
    if (!m_src_image_ctx->snap_info.empty()) {
      parent_spec = m_src_image_ctx->snap_info.begin()->second.parent.spec;
    } else {
      parent_spec = m_src_image_ctx->parent_md.spec;
    }
  }

  ConfigProxy config{m_cct->_conf};
  // 将目标池配置覆盖到本次创建使用的配置副本。
  api::Config<I>::apply_pool_overrides(m_dst_io_ctx, &config);

  uint64_t mirror_image_mode;
  // 显式指定同步模式时覆盖从源端继承的启用情况和模式。
  if (m_image_options.get(RBD_IMAGE_OPTION_MIRROR_IMAGE_MODE,
                          &mirror_image_mode) == 0) {
    m_mirroring = true;
    m_mirror_image_mode = static_cast<cls::rbd::MirrorImageMode>(
      mirror_image_mode);
    // 移除已消费的选项，将同步设置留给后续收尾。
    m_image_options.unset(RBD_IMAGE_OPTION_MIRROR_IMAGE_MODE);
  }

  int r;
  C_SaferCond on_create;
  librados::IoCtx parent_io_ctx;
  // 没有父镜像或要求展平时，按源大小直接创建独立目标。
  if (parent_spec.pool_id == -1 || m_flatten) {
    // 使用预分配的名称和 ID 创建，显式跳过创建阶段自动启用同步。
    auto *req = image::CreateRequest<I>::create(
      config, m_dst_io_ctx, m_dst_image_name, m_dst_image_id, size,
      m_image_options, image::CREATE_FLAG_SKIP_MIRROR_ENABLE,
      cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, "", "",
      m_src_image_ctx->op_work_queue, &on_create);
    req->send();
  } else {
    // 需要保留父关系时先打开原父镜像所属的池和命名空间。
    r = util::create_ioctx(m_src_image_ctx->md_ctx, "parent image",
                           parent_spec.pool_id, parent_spec.pool_namespace,
                           &parent_io_ctx);
    if (r < 0) {
      return r;
    }

    // 从原父快照克隆目标，使源与目标共享相同的父版本。
    auto *req = image::CloneRequest<I>::create(
      config, parent_io_ctx, parent_spec.image_id, "", {}, parent_spec.snap_id,
      m_dst_io_ctx, m_dst_image_name, m_dst_image_id, m_image_options,
      cls::rbd::MIRROR_IMAGE_MODE_JOURNAL, "", "",
      m_src_image_ctx->op_work_queue, &on_create);
    req->send();
  }

  // 两条创建路径共用完成条件，等成功后才打开目标。
  r = on_create.wait();
  if (r < 0) {
    lderr(m_cct) << "header creation failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 取出准备阶段预留的上下文并绑定实际目标 ID。
  auto dst_image_ctx = *image_ctx;
  dst_image_ctx->id = m_dst_image_id;
  // 清空外层指针，后续打开失败由状态机回收，成功由本函数关闭。
  *image_ctx = nullptr; // prevent prepare from cleaning up the ImageCtx

  // 用忽略迁移限制的方式打开，允许在准备阶段继续修改元数据。
  r = dst_image_ctx->state->open(OPEN_FLAG_IGNORE_MIGRATING);
  if (r < 0) {
    lderr(m_cct) << "failed to open newly created header: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 成功打开后任何返回路径都会关闭目标并清理其锁资源。
  BOOST_SCOPE_EXIT_TPL(dst_image_ctx) {
    dst_image_ctx->state->close();
  } BOOST_SCOPE_EXIT_END;

  {
    // 在所有权读锁下进入操作层，内部等待取锁时会临时放开此锁。
    std::shared_lock owner_locker{dst_image_ctx->owner_lock};
    // 主动要求取得更新权限，失败时不开始复制快照。
    r = dst_image_ctx->operations->prepare_image_update(
      exclusive_lock::OPERATION_REQUEST_TYPE_GENERAL, true);
    if (r < 0) {
      lderr(m_cct) << "cannot obtain exclusive lock" << dendl;
      return r;
    }
    // 等待期间锁对象可能已更换，重新检查后阻塞未获策略豁免的管理请求。
    if (dst_image_ctx->exclusive_lock != nullptr) {
      dst_image_ctx->exclusive_lock->block_requests(0);
    }
  }

  // 保存源快照 ID 到目标快照 ID 的映射，供后续迁移读取。
  SnapSeqs snap_seqs;

  C_SaferCond on_snapshot_copy;
  // 从起点复制快照历史直至当前版本，按展平选项处理父关系。
  auto snapshot_copy_req = librbd::deep_copy::SnapshotCopyRequest<I>::create(
      m_src_image_ctx, dst_image_ctx, 0, CEPH_NOSNAP, 0, m_flatten,
      m_src_image_ctx->op_work_queue, &snap_seqs, &on_snapshot_copy);
  snapshot_copy_req->send();
  // 等待快照复制完成后才能使用输出映射。
  r = on_snapshot_copy.wait();
  if (r < 0) {
    lderr(m_cct) << "failed to copy snapshots: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 仅有头对象的源才走镜像元数据复制路径。
  if (!m_src_image_ctx->header_oid.empty()) {
    C_SaferCond on_metadata_copy;
    // 将源元数据复制到已建好快照的目标。
    auto metadata_copy_req = librbd::deep_copy::MetadataCopyRequest<I>::create(
        m_src_image_ctx, dst_image_ctx, &on_metadata_copy);
    metadata_copy_req->send();
    // 复制失败时不发布目标迁移记录。
    r = on_metadata_copy.wait();
    if (r < 0) {
      lderr(m_cct) << "failed to copy metadata: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 固化快照映射，源端与目标端的同名快照编号可能不同。
  m_dst_migration_spec.snap_seqs = snap_seqs;
  // 初始迁移重叠范围覆盖源当前版本的全部字节。
  m_dst_migration_spec.overlap = size;
  // 将收尾所需的同步设置和展平选择一并保存在目标端。
  m_dst_migration_spec.mirroring = m_mirroring;
  m_dst_migration_spec.mirror_image_mode = m_mirror_image_mode;
  m_dst_migration_spec.flatten = m_flatten;
  // 写入目标头后，后续调用可据此重新定位源及其快照。
  r = cls_client::migration_set(&m_dst_io_ctx, m_dst_header_oid,
                                m_dst_migration_spec);
  if (r < 0) {
    lderr(m_cct) << "failed to set migration header: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 只有本地迁移才转移组成员资格并写源端准备状态。
  if (m_dst_migration_spec.source_spec.empty()) {
    // 先将原组中的源成员替换成目标，失败则不继续推进阶段。
    r = update_group(m_src_image_ctx, dst_image_ctx);
    if (r < 0) {
      return r;
    }

    // 先写源端已准备，再单独更新目标头。
    r = set_state(m_src_image_ctx, "source",
                  cls::rbd::MIGRATION_STATE_PREPARED, "");
    if (r < 0) {
      return r;
    }
  }

  // 导入和本地迁移都要标记目标已准备，此时子引用可能尚未切换。
  r = set_state(dst_image_ctx, "destination",
                cls::rbd::MIGRATION_STATE_PREPARED, "");
  if (r < 0) {
    return r;
  }

  // 外部导入不重连原镜像的克隆子项。
  if (m_dst_migration_spec.source_spec.empty()) {
    // 刷新目标以取得复制后的快照表及父子关系。
    r = dst_image_ctx->state->refresh();
    if (r < 0) {
      lderr(m_cct) << "failed to refresh destination image: " << cpp_strerror(r)
                   << dendl;
      return r;
    }

    // 按同名快照将原源的子镜像重连到目标，失败交由准备入口撤销。
    r = relink_children(m_src_image_ctx, dst_image_ctx);
    if (r < 0) {
      return r;
    }
  }

  return 0;
}

// 摘除组成员前保留组位置，便于迁移或撤销时重新加入。
template <typename I>
int Migration<I>::remove_group(I *image_ctx, group_info_t *group_info) {
  // 查询镜像所属组，失败时不能推定它没有组。
  int r = librbd::api::Group<I>::image_get_group(image_ctx, group_info);
  if (r < 0) {
    lderr(m_cct) << "failed to get image group: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 池号负一表示无所属组，转为调用方可识别的缺项错误。
  if (group_info->pool == -1) {
    return -ENOENT;
  }

  // 后续按 ID 移除成员，要求镜像具有稳定编号。
  ceph_assert(!image_ctx->id.empty());

  ldout(m_cct, 10) << dendl;

  IoCtx group_ioctx;
  // 组可以位于另一池，因此另建组池访问上下文。
  r = util::create_ioctx(image_ctx->md_ctx, "group", group_info->pool, {},
                         &group_ioctx);
  if (r < 0) {
    return r;
  }

  // 源名可能已从目录隐藏，按镜像 ID 从组中移除。
  r = librbd::api::Group<I>::image_remove_by_id(group_ioctx,
                                                group_info->name.c_str(),
                                                image_ctx->md_ctx,
                                                image_ctx->id.c_str());
  if (r < 0) {
    lderr(m_cct) << "failed to remove image from group: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  return 0;
}

// 将已可按名称访问的镜像加入保存的组。
template <typename I>
int Migration<I>::add_group(I *image_ctx, group_info_t &group_info) {
  // 没有记录原组时不发起任何组操作。
  if (group_info.pool == -1) {
    return 0;
  }

  ldout(m_cct, 10) << dendl;

  IoCtx group_ioctx;
  // 使用保存的池号重新取得组连接。
  int r = util::create_ioctx(image_ctx->md_ctx, "group", group_info.pool, {},
                             &group_ioctx);
  if (r < 0) {
    return r;
  }

  // 在组池按组名定位，在镜像池按当前名称定位新成员。
  r = librbd::api::Group<I>::image_add(group_ioctx, group_info.name.c_str(),
                                       image_ctx->md_ctx,
                                       image_ctx->name.c_str());
  if (r < 0) {
    lderr(m_cct) << "failed to add image to group: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  return 0;
}

// 用两次独立的组操作把成员身份从一端转向另一端。
template <typename I>
int Migration<I>::update_group(I *from_image_ctx, I *to_image_ctx) {
  ldout(m_cct, 10) << dendl;

  group_info_t group_info;

  // 先摘除原成员并取得原组，缺项表示无需转移。
  int r = remove_group(from_image_ctx, &group_info);
  if (r < 0) {
    return r == -ENOENT ? 0 : r;
  }

  // 加入失败时直接返回，前一次移除不会在本函数内撤销。
  r = add_group(to_image_ctx, group_info);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 保存源同步设置并移除同步记录，避免迁移期间继续同步。
template <typename I>
int Migration<I>::disable_mirroring(
    I *image_ctx, bool *was_enabled,
    cls::rbd::MirrorImageMode *mirror_image_mode) {
  // 默认无需恢复，只有读到已启用记录才改写输出。
  *was_enabled = false;

  cls::rbd::MirrorImage mirror_image;
  // 按稳定 ID 检查同步记录，区分未配置和查询失败。
  int r = cls_client::mirror_image_get(&image_ctx->md_ctx, image_ctx->id,
                                       &mirror_image);
  // 未配置时直接成功，无需发出停用请求。
  if (r == -ENOENT) {
    ldout(m_cct, 10) << "mirroring is not enabled for this image" << dendl;
    return 0;
  }

  if (r < 0) {
    lderr(m_cct) << "failed to retrieve mirror image: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 只有已启用状态才保存原模式供后续恢复。
  if (mirror_image.state == cls::rbd::MIRROR_IMAGE_STATE_ENABLED) {
    *was_enabled = true;
    *mirror_image_mode = mirror_image.mode;
  }

  ldout(m_cct, 10) << dendl;

  C_SaferCond ctx;
  // 对存在的记录请求非强制停用并移除记录。
  auto req = mirror::DisableRequest<I>::create(image_ctx, false, true, &ctx);
  req->send();
  // 等待停用完成，失败时不能继续隐藏源镜像。
  r = ctx.wait();
  if (r < 0) {
    lderr(m_cct) << "failed to disable mirroring: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 此处写入源记录的标志只取决于停用成功，与先前状态输出分开。
  m_src_migration_spec.mirroring = true;

  return 0;
}

// 按收尾时所在池的策略决定是否启用镜像同步。
template <typename I>
int Migration<I>::enable_mirroring(
    I *image_ctx, bool was_enabled,
    cls::rbd::MirrorImageMode mirror_image_mode) {
  cls::rbd::MirrorMode mirror_mode;
  // 重新读取池模式，迁移的两端可能采用不同同步策略。
  int r = cls_client::mirror_mode_get(&image_ctx->md_ctx, &mirror_mode);
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed to retrieve mirror mode: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 禁用或仅初始化的池均不发起启用请求。
  if (mirror_mode == cls::rbd::MIRROR_MODE_DISABLED ||
      mirror_mode == cls::rbd::MIRROR_MODE_INIT_ONLY) {
    ldout(m_cct, 10) << "mirroring is not enabled for destination pool"
                     << dendl;
    return 0;
  }
  // 逐镜像模式只恢复先前要求启用的镜像，整池模式不受此判断限制。
  if (mirror_mode == cls::rbd::MIRROR_MODE_IMAGE && !was_enabled) {
    ldout(m_cct, 10) << "mirroring is not enabled for image" << dendl;
    return 0;
  }

  ldout(m_cct, 10) << dendl;

  C_SaferCond ctx;
  // 使用保存或指定的同步模式，不假定镜像已经清理完毕。
  auto req = mirror::EnableRequest<I>::create(
    image_ctx, mirror_image_mode, "", false, &ctx);
  req->send();
  // 等待实际启用结果，失败时由提交或撤销入口上报。
  r = ctx.wait();
  if (r < 0) {
    lderr(m_cct) << "failed to enable mirroring: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  return 0;
}

// When relinking children we should be careful as it my be interrupted
// at any moment by some reason and we may end up in an inconsistent
// state, which we have to be able to fix with "migration abort". Below
// are all possible states during migration (P1 - source parent, P2 -
// destination parent, C - child):
//
//   P1  P2    P1  P2    P1  P2    P1  P2
//   ^\         \  ^      \ /^        /^
//    \v         v/        v/        v/
//     C         C         C         C
//
//     1         2         3         4
//
// (1) and (4) are the initial and the final consistent states. (2)
// and (3) are intermediate inconsistent states that have to be fixed
// by relink_children running in "migration abort" mode. For this, it
// scans P2 for all children attached and relinks (fixes) states (3)
// and (4) to state (1). Then it scans P1 for remaining children and
// fixes the states (2).

// 以原源的快照集合为基准重连克隆，撤销时还修复中断留下的单向引用。
template <typename I>
int Migration<I>::relink_children(I *from_image_ctx, I *to_image_ctx) {
  ldout(m_cct, 10) << dendl;

  // 重连回原源表示正在撤销，此时迁移目标成为待脱离的一端。
  bool migration_abort = (to_image_ctx == m_src_image_ctx);

  std::vector<librbd::snap_info_t> snaps;
  // 两个方向都从原源列举，排除只在迁移目标上新增的快照。
  int r = list_src_snaps(
    migration_abort ? to_image_ctx : from_image_ctx, &snaps);
  if (r < 0) {
    return r;
  }

  // 每个快照单独维护两端子列表，防止跨快照混用引用。
  for (auto it = snaps.begin(); it != snaps.end(); it++) {
    auto &snap = *it;
    std::vector<librbd::linked_image_spec_t> src_child_images;

    // 撤销需要先保存原源的子列表，再转换本轮快照编号。
    if (from_image_ctx != m_src_image_ctx) {
      ceph_assert(migration_abort);

      // We run list snaps against the src image to get only those snapshots
      // that are migrated. If the "from" image is not the src image
      // (abort migration case), we need to remap snap ids.
      // Also collect the list of the children currently attached to the
      // source, so we could make a proper decision later about relinking.

      // 先持原源镜像读锁，用原源快照编号构造父标识。
      std::shared_lock src_image_locker{to_image_ctx->image_lock};
      cls::rbd::ParentImageSpec src_parent_spec{to_image_ctx->md_ctx.get_id(),
                                                to_image_ctx->md_ctx.get_namespace(),
                                                to_image_ctx->id, snap.id};
      // 记录原源仍能列出的子镜像，供第二轮修复不完整的切换。
      r = api::Image<I>::list_children(to_image_ctx, src_parent_spec,
                                       &src_child_images);
      if (r < 0) {
        lderr(m_cct) << "failed listing children: " << cpp_strerror(r)
                     << dendl;
        return r;
      }

      // 保持原源读锁，再锁迁移目标，按同名用户快照重查目标编号。
      std::shared_lock image_locker{from_image_ctx->image_lock};
      snap.id = from_image_ctx->get_snap_id(cls::rbd::UserSnapshotNamespace(),
                                            snap.name);
      // 目标尚未复制到这个快照时跳过本轮。
      if (snap.id == CEPH_NOSNAP) {
        ldout(m_cct, 5) << "skipping snapshot " << snap.name << dendl;
        continue;
      }
    }

    std::vector<librbd::linked_image_spec_t> child_images;
    {
      // 单独锁住本轮待脱离的父镜像，使用其本地快照编号。
      std::shared_lock image_locker{from_image_ctx->image_lock};
      cls::rbd::ParentImageSpec parent_spec{from_image_ctx->md_ctx.get_id(),
                                            from_image_ctx->md_ctx.get_namespace(),
                                            from_image_ctx->id, snap.id};
      // 列举该父快照仍登记的子镜像，释放读锁后再逐个修改。
      r = api::Image<I>::list_children(from_image_ctx, parent_spec,
                                       &child_images);
      if (r < 0) {
        lderr(m_cct) << "failed listing children: " << cpp_strerror(r)
                     << dendl;
        return r;
      }
    }

    // 对待脱离端列出的每个子项，同时修复子端父指针和父端列表。
    for (auto &child_image : child_images) {
      // 末参为真，要求在新父登记并从旧父移除子项。
      r = relink_child(from_image_ctx, to_image_ctx, snap, child_image,
                       migration_abort, true);
      // 中途失败立即返回，已经切换的子项可能与剩余子项处于不同阶段。
      if (r < 0) {
        return r;
      }

      // 从原源候选列表剔除已处理的子项，避免重复重连。
      src_child_images.erase(std::remove(src_child_images.begin(),
                                         src_child_images.end(), child_image),
                             src_child_images.end());
    }

    // 撤销时剩下的子项只在原源登记，子端却可能已经指向迁移目标。
    for (auto &child_image : src_child_images) {
      // 末参为假，只核实或修复子端父指针，保留已有父端登记。
      r = relink_child(from_image_ctx, to_image_ctx, snap, child_image,
                       migration_abort, false);
      if (r < 0) {
        return r;
      }
    }
  }

  return 0;
}

// 将单个克隆重连到另一端同名快照，先修改子端再调整父端。
template <typename I>
int Migration<I>::relink_child(I *from_image_ctx, I *to_image_ctx,
                               const librbd::snap_info_t &from_snap,
                               const librbd::linked_image_spec_t &child_image,
                               bool migration_abort, bool reattach_child) {
  ldout(m_cct, 10) << from_snap.name << " " << child_image.pool_name << "/"
                   << child_image.pool_namespace << "/"
                   << child_image.image_name << " (migration_abort="
                   << migration_abort << ", reattach_child=" << reattach_child
                   << ")" << dendl;

  librados::snap_t to_snap_id;
  {
    // 在新父镜像读锁内按用户快照名查找，不能直接复用旧父的编号。
    std::shared_lock image_locker{to_image_ctx->image_lock};
    to_snap_id = to_image_ctx->get_snap_id(cls::rbd::UserSnapshotNamespace(),
                                             from_snap.name);
    // 缺少对应快照时无法构造有效的新父引用。
    if (to_snap_id == CEPH_NOSNAP) {
      lderr(m_cct) << "no snapshot " << from_snap.name << " on destination image"
                   << dendl;
      return -ENOENT;
    }
  }

  librados::IoCtx child_io_ctx;
  // 子镜像可跨池和命名空间，按列举得到的完整位置建立连接。
  int r = util::create_ioctx(to_image_ctx->md_ctx,
                             "child image " + child_image.image_name,
                             child_image.pool_id, child_image.pool_namespace,
                             &child_io_ctx);
  if (r < 0) {
    return r;
  }

  // 按子镜像 ID 打开，避免名称变更影响定位。
  I *child_image_ctx = I::create("", child_image.image_id, nullptr,
                                 child_io_ctx, false);
  // 只读取子端记录，不沿着可能处于切换中的父链继续打开。
  r = child_image_ctx->state->open(OPEN_FLAG_SKIP_OPEN_PARENT);
  if (r < 0) {
    lderr(m_cct) << "failed to open child image: " << cpp_strerror(r) << dendl;
    return r;
  }
  // 后续任一校验或重连失败都由守卫关闭子镜像。
  BOOST_SCOPE_EXIT_TPL(child_image_ctx) {
    child_image_ctx->state->close();
  } BOOST_SCOPE_EXIT_END;

  // 默认按第一版克隆登记方式处理。
  uint32_t clone_format = 1;
  // 子镜像操作特性标明采用第二版克隆协议，与镜像格式号分开判断。
  if (child_image_ctx->test_op_features(RBD_OPERATION_FEATURE_CLONE_CHILD)) {
    clone_format = 2;
  }

  cls::rbd::ParentImageSpec parent_spec;
  uint64_t parent_overlap;
  {
    // 在同一把读锁下复制父标识及重叠字节数，避免两者来自不同版本。
    std::shared_lock image_locker{child_image_ctx->image_lock};

    // use oldest snapshot or HEAD for parent spec
    // 有历史快照时检查最老快照的父关系，否则读取当前版本。
    if (!child_image_ctx->snap_info.empty()) {
      parent_spec = child_image_ctx->snap_info.begin()->second.parent.spec;
      parent_overlap = child_image_ctx->snap_info.begin()->second.parent.overlap;
    } else {
      parent_spec = child_image_ctx->parent_md.spec;
      parent_overlap = child_image_ctx->parent_md.overlap;
    }
  }

  // 撤销时若已指回原源的正确快照，可以跳过子端重写。
  if (migration_abort &&
      parent_spec.pool_id == to_image_ctx->md_ctx.get_id() &&
      parent_spec.pool_namespace == to_image_ctx->md_ctx.get_namespace() &&
      parent_spec.image_id == to_image_ctx->id &&
      parent_spec.snap_id == to_snap_id) {
    ldout(m_cct, 10) << "no need for parent re-attach" << dendl;
  } else {
    // 否则逐项核对预期旧父，防止覆盖已经改变的父关系。
    if (parent_spec.pool_id != from_image_ctx->md_ctx.get_id() ||
        parent_spec.pool_namespace != from_image_ctx->md_ctx.get_namespace() ||
        parent_spec.image_id != from_image_ctx->id ||
        parent_spec.snap_id != from_snap.id) {
      lderr(m_cct) << "parent is not source image: " << parent_spec.pool_id
                   << "/" << parent_spec.pool_namespace << "/"
                   << parent_spec.image_id << "@" << parent_spec.snap_id
                   << dendl;
      // 任一定位字段不符都视为引用过期，停止修改此克隆。
      return -ESTALE;
    }

    // 仅替换父的位置和快照编号，保留原有重叠长度。
    parent_spec.pool_id = to_image_ctx->md_ctx.get_id();
    parent_spec.pool_namespace = to_image_ctx->md_ctx.get_namespace();
    parent_spec.image_id = to_image_ctx->id;
    parent_spec.snap_id = to_snap_id;

    C_SaferCond on_reattach_parent;
    // 重挂保留重叠字节数，后端不支持重挂时直接报错，不尝试旧接口。
    auto reattach_parent_req = image::AttachParentRequest<I>::create(
      *child_image_ctx, parent_spec, parent_overlap, true, &on_reattach_parent);
    reattach_parent_req->send();
    // 等子端写入成功后才可修改父端列表。
    r = on_reattach_parent.wait();
    if (r < 0) {
      lderr(m_cct) << "failed to re-attach parent: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 原源已有唯一登记时可略过此步，否则两端列表也要切换。
  if (reattach_child) {
    C_SaferCond on_reattach_child;
    // 第一版在子池登记并复查新父快照保护，第二版直接在新父头中登记。
    auto reattach_child_req = image::AttachChildRequest<I>::create(
      child_image_ctx, to_image_ctx, to_snap_id, from_image_ctx, from_snap.id,
      clone_format, &on_reattach_child);
    reattach_child_req->send();
    // 两种协议都先登记再解除旧引用，重挂时容许新登记已存在或旧登记已消失。
    r = on_reattach_child.wait();
    if (r < 0) {
      lderr(m_cct) << "failed to re-attach child: " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 所需修改都成功后才通知子镜像观察者刷新。
  child_image_ctx->notify_update();

  return 0;
}

// 提交时清理原源的快照、镜像数据和迁移回收站记录。
template <typename I>
int Migration<I>::remove_src_image(I** image_ctx) {
  ldout(m_cct, 10) << dendl;

  auto src_image_ctx = *image_ctx;

  std::vector<librbd::snap_info_t> snaps;
  // 重新核实源快照仍都是用户类型，避免按名称误删其他类型。
  int r = list_src_snaps(src_image_ctx, &snaps);
  if (r < 0) {
    return r;
  }

  // 按快照列表逆序从较新的快照开始删除。
  for (auto it = snaps.rbegin(); it != snaps.rend(); it++) {
    auto &snap = *it;

    librbd::NoOpProgressContext prog_ctx;
    // 允许解除保护，不要求展平，子引用应已在准备阶段切换。
    int r = Snapshot<I>::remove(src_image_ctx, snap.name.c_str(),
                                RBD_SNAP_REMOVE_UNPROTECT, prog_ctx);
    // 单个快照删除失败即停止，源上下文仍由提交守卫关闭。
    if (r < 0) {
      lderr(m_cct) << "failed removing source image snapshot '" << snap.name
                   << "': " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 源上下文须能绕过普通客户端受到的迁移限制。
  ceph_assert(src_image_ctx->ignore_migrating);

  // 先保留引擎、源 ID 和池连接，删除请求会关闭源上下文。
  auto asio_engine = src_image_ctx->asio_engine;
  auto src_image_id = src_image_ctx->id;
  librados::IoCtx src_io_ctx(src_image_ctx->md_ctx);

  C_SaferCond on_remove;
  // 以非强制、来自回收站的方式删除源，避免再次删除活动目录中的名称。
  auto req = librbd::image::RemoveRequest<I>::create(
      src_io_ctx, src_image_ctx, false, true, *m_prog_ctx,
      asio_engine->get_work_queue(), &on_remove);
  req->send();
  // 等待请求关闭镜像并完成删除流程。
  r = on_remove.wait();

  // 无论结果如何都取消外层关闭职责，避免使用已回收的上下文。
  *image_ctx = nullptr;

  // For old format image it will return -ENOENT due to expected
  // tmap_rm failure at the end.
  // 旧格式源已从目录摘除，但这里对两种格式都容许删除返回缺项。
  if (r < 0 && r != -ENOENT) {
    lderr(m_cct) << "failed removing source image: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 只有具备新版 ID 的源才可能留下回收站记录。
  if (!src_image_id.empty()) {
    // 单独清理回收站索引，缺项可接受，其他错误也只记录日志。
    r = cls_client::trash_remove(&src_io_ctx, src_image_id);
    if (r < 0 && r != -ENOENT) {
      lderr(m_cct) << "error removing image " << src_image_id
                   << " from rbd_trash object" << dendl;
    }
  }

  return 0;
}

// 撤销时以迁移目标为读取端，将当前版本回拷到原源。
template <typename I>
int Migration<I>::revert_data(I* src_image_ctx, I* dst_image_ctx,
                              ProgressContext* prog_ctx) {
  ldout(m_cct, 10) << dendl;

  cls::rbd::MigrationSpec migration_spec;
  // 从本次读取端的头取得准备时保存的快照映射。
  int r = cls_client::migration_get(&src_image_ctx->md_ctx,
                                    src_image_ctx->header_oid,
                                    &migration_spec);

  // 读不到记录就无法确定回拷起点，向调用方返回错误。
  if (r < 0) {
    lderr(m_cct) << "failed retrieving migration header: " << cpp_strerror(r)
                 << dendl;
    return r;
  }

  // 读取端必须是迁移目标，否则映射方向不符合回拷要求。
  if (migration_spec.header_type != cls::rbd::MIGRATION_HEADER_TYPE_DST) {
    lderr(m_cct) << "unexpected migration header type: "
                 << migration_spec.header_type << dendl;
    return -EINVAL;
  }

  // 默认从零到当前版本，写入端起点也设为零。
  uint64_t src_snap_id_start = 0;
  uint64_t src_snap_id_end = CEPH_NOSNAP;
  uint64_t dst_snap_id_start = 0;
  // 有映射时取最大源快照编号对应的目标编号作为读取起点。
  if (!migration_spec.snap_seqs.empty()) {
    src_snap_id_start = migration_spec.snap_seqs.rbegin()->second;
  }

  // we only care about the HEAD revision so only add a single mapping to
  // represent the most recent state
  SnapSeqs snap_seqs;
  // 只让当前版本对应当前版本，不在原源重建目标新增的快照。
  snap_seqs[CEPH_NOSNAP] = CEPH_NOSNAP;

  ldout(m_cct, 20) << "src_snap_id_start=" << src_snap_id_start << ", "
                   << "src_snap_id_end=" << src_snap_id_end << ", "
                   << "dst_snap_id_start=" << dst_snap_id_start << ", "
                   << "snap_seqs=" << snap_seqs << dendl;

  C_SaferCond ctx;
  // 把深复制的对象进度接入撤销流程的第一步。
  deep_copy::ProgressHandler progress_handler(prog_ctx);
  // 不要求展平，使用刚构造的范围和单项映射复制数据。
  auto request = deep_copy::ImageCopyRequest<I>::create(
    src_image_ctx, dst_image_ctx, src_snap_id_start, src_snap_id_end,
    dst_snap_id_start, false, {}, snap_seqs, &progress_handler, &ctx);
  request->send();

  // 等待回调后才销毁栈上的进度适配器并返回复制结果。
  r = ctx.wait();
  if (r < 0) {
    lderr(m_cct) << "error reverting destination image data blocks back to "
                 << "source image: " << cpp_strerror(r) << dendl;
    return r;
  }

  return 0;
}

} // namespace api
} // namespace librbd

template class librbd::api::Migration<librbd::ImageCtx>;
