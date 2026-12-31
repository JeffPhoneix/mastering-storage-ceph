// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/mirror/snapshot/ImageMeta.h"
#include "common/dout.h"
#include "common/errno.h"
#include "cls/rbd/cls_rbd_client.h"
#include "json_spirit/json_spirit.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/WatchNotifyTypes.h"
#include "librbd/mirror/snapshot/Utils.h"
#include "librbd/watcher/Notifier.h"

#define dout_subsys ceph_subsys_rbd

#undef dout_prefix
#define dout_prefix *_dout << "librbd::mirror::snapshot::ImageMeta: " \
                           << this << " " << __func__ << ": "

namespace librbd {
namespace mirror {
namespace snapshot {

using librbd::util::create_rados_callback;
using librbd::mirror::snapshot::util::get_image_meta_key;

// 保留本地站点标识，后续读写都据此构造同一个内部键。
template <typename I>
ImageMeta<I>::ImageMeta(I* image_ctx, const std::string& mirror_uuid)
  : m_image_ctx(image_ctx), m_mirror_uuid(mirror_uuid) {
}

// 读取本地镜像头上该站点的重同步请求。
template <typename I>
void ImageMeta<I>::load(Context* on_finish) {
  ldout(m_image_ctx->cct, 15) << "oid=" << m_image_ctx->header_oid << ", "
                              << "key=" << get_image_meta_key(m_mirror_uuid)
                              << dendl;

  librados::ObjectReadOperation op;
  // 键由内部镜像前缀和站点标识组成，独立于每份快照的复制进度。
  cls_client::metadata_get_start(&op, get_image_meta_key(m_mirror_uuid));

  // 清除先前应答，将本次调用者的完成通知带入读取回调。
  m_out_bl.clear();
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_load(on_finish, r);
    });
  auto aio_comp = create_rados_callback(ctx);
  // 读结果写入成员缓冲区，调用者须让本对象存活到回调结束。
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, aio_comp,
                                          &op, &m_out_bl);
  // 提交后释放本地句柄引用，读取状态由异步回调判断。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 分两层解析对象类应答和其中的结构化元数据。
template <typename I>
void ImageMeta<I>::handle_load(Context* on_finish, int r) {
  ldout(m_image_ctx->cct, 15) << "r=" << r << dendl;

  std::string data;
  // 读取成功后先取出保存的字符串。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = cls_client::metadata_get_finish(&it, &data);
  }

  // 没有内部键时不改内存标志，由上层决定是否接受缺失。
  if (r == -ENOENT) {
    ldout(m_image_ctx->cct, 15) << "no snapshot-based mirroring image-meta: "
                                << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  } else if (r < 0) {
    // 其余读取或解码错误直接返回，不再解析字符串。
    lderr(m_image_ctx->cct) << "failed to load snapshot-based mirroring "
                            << "image-meta: " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 只有完整取到布尔字段才认可本次加载。
  bool json_valid = false;
  json_spirit::mValue json_root;
  // 先检查文本语法，再校验根对象和字段类型。
  if (json_spirit::read(data, json_root)) {
    try {
      auto& json_obj = json_root.get_obj();
      // 成功取值后才覆盖上一次的重同步标志。
      resync_requested = json_obj["resync_requested"].get_bool();
      json_valid = true;
    } catch (std::runtime_error&) {
    }
  }

  // 语法错误、字段缺失或类型不符统一报告坏消息。
  if (!json_valid) {
    lderr(m_image_ctx->cct) << "invalid image-meta JSON received" << dendl;
    on_finish->complete(-EBADMSG);
    return;
  }

  // 结果已经可读，元数据对象仍归调用者所有。
  on_finish->complete(0);
}

// 把当前重同步意图保存到头对象，再通知正在观察的实例。
template <typename I>
void ImageMeta<I>::save(Context* on_finish) {
  ldout(m_image_ctx->cct, 15) << "oid=" << m_image_ctx->header_oid << ", "
                              << "key=" << get_image_meta_key(m_mirror_uuid)
                              << dendl;

  // simple implementation for now
  // 布尔值使用未加引号的文本，以便加载时按布尔类型取回。
  std::string json = "{\"resync_requested\": " +
                     std::string(resync_requested ? "true" : "false") + "}";

  bufferlist bl;
  // 将序列化的键值内容装入对象类写操作所需的缓冲区。
  bl.append(json);

  // avoid using built-in metadata_set operation since that would require
  // opening the non-primary image in read/write mode which isn't supported
  librados::ObjectWriteOperation op;
  // 直接设置站点专属内部键，无须以可写模式打开非主镜像。
  cls_client::metadata_set(&op, {{get_image_meta_key(m_mirror_uuid), bl}});

  // 把原完成通知传给写回调，成功后还要等待通知阶段。
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_save(on_finish, r);
    });
  auto aio_comp = create_rados_callback(ctx);
  // 异步更新镜像头，提交本身不能证明键值已写入。
  int r = m_image_ctx->md_ctx.aio_operate(m_image_ctx->header_oid, aio_comp,
                                          &op);
  // 提交方释放完成句柄引用，写回调继续持有本次操作的上下文。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 只有写入成功才向其他实例发布更新。
template <typename I>
void ImageMeta<I>::handle_save(Context* on_finish, int r) {
  ldout(m_image_ctx->cct, 15) << "r=" << r << dendl;

  // 头对象写失败就返回原错误，不发送更新通知。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "failed to save snapshot-based mirroring "
                            << "image-meta: " << cpp_strerror(r) << dendl;
    on_finish->complete(r);
    return;
  }

  // 键值已写入，继续等待头更新通知结果。
  notify_update(on_finish);
}

// 绕过需要可写打开的观察者发送路径，直接通知镜像头。
template <typename I>
void ImageMeta<I>::notify_update(Context* on_finish) {
  ldout(m_image_ctx->cct, 15) << dendl;

  // directly send header notification on image since you cannot
  // open a non-primary image read/write and therefore cannot re-use
  // the ImageWatcher to send the notification
  bufferlist bl;
  // 编码通用头更新消息，接收者需重新读取元数据才能获知标志值。
  encode(watch_notify::NotifyMessage(new watch_notify::HeaderUpdatePayload()),
         bl);

  // 清空共用的应答缓冲区，用于接收通知回复。
  m_out_bl.clear();
  auto ctx = new LambdaContext([this, on_finish](int r) {
      handle_notify_update(on_finish, r);
    });
  auto aio_comp = create_rados_callback(ctx);
  // 按通知器定义的五千毫秒超时发送，完成回调负责返回通知结果。
  int r = m_image_ctx->md_ctx.aio_notify(
    m_image_ctx->header_oid, aio_comp, bl, watcher::Notifier::NOTIFY_TIMEOUT,
    &m_out_bl);
  // 提交成功即可释放句柄引用，此时尚未确认通知完成。
  ceph_assert(r == 0);
  aio_comp->release();
}

// 通知是保存的最后一步，失败也不会撤销已写入的键值。
template <typename I>
void ImageMeta<I>::handle_notify_update(Context* on_finish, int r) {
  ldout(m_image_ctx->cct, 15) << "r=" << r << dendl;

  // 通知出错时保留错误码，供上层识别保存未完全成功。
  if (r < 0) {
    lderr(m_image_ctx->cct) << "failed to notify image update: "
                            << cpp_strerror(r) << dendl;
  }
  // 此回调只报告通知结果，不等待回放器执行重同步。
  on_finish->complete(r);
}

} // namespace snapshot
} // namespace mirror
} // namespace librbd

template class librbd::mirror::snapshot::ImageMeta<librbd::ImageCtx>;
