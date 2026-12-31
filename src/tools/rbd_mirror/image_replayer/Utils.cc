// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "tools/rbd_mirror/image_replayer/Utils.h"
#include "include/rados/librados.hpp"
#include "common/debug.h"
#include "common/errno.h"
#include "cls/journal/cls_journal_types.h"
#include "librbd/journal/Types.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::util::" \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace util {

// 根据镜像所在的 I/O 上下文拼出回放器标识所用的镜像路径。
std::string compute_image_spec(librados::IoCtx& io_ctx,
                               const std::string& image_name) {
  // 命名空间取自当前上下文，同一池内的同名镜像可分属不同命名空间。
  std::string name = io_ctx.get_namespace();
  // 默认命名空间省去整个中间段，避免池名后出现两个斜杠。
  if (!name.empty()) {
    name += "/";
  }

  // 最后一段使用调用者提供的当前镜像名，便于改名后更新标识。
  return io_ctx.get_pool_name() + "/" + name + image_name;
}

// 验证已有的日志客户端记录，引导时仅查无记录才发起注册，解码失败则终止引导。
bool decode_client_meta(const cls::journal::Client& client,
                        librbd::journal::MirrorPeerClientMeta* client_meta) {
  dout(15) << dendl;

  // 先解到临时对象，避免把不完整的数据写回调用方。
  librbd::journal::ClientData client_data;
  // 仅读取登记载荷，连接状态由调用方另查 client.state。
  auto it = client.data.cbegin();
  try {
    // 先按通用客户端格式解码，再核对其中的元数据类型。
    decode(client_data, it);
  } catch (const buffer::error &err) {
    // 缓冲区截断等解码错误统一返回假，由上层转换为 -EBADMSG。
    derr << "failed to decode client meta data: " << err.what() << dendl;
    return false;
  }

  // 日志可登记多种客户端，只有镜像对端类型才含有所需的镜像 ID 和同步点。
  auto local_client_meta = std::get_if<librbd::journal::MirrorPeerClientMeta>(
    &client_data.client_meta);
  // 即使载荷可以解码，其他类型的登记也不能用来恢复镜像同步状态。
  if (local_client_meta == nullptr) {
    derr << "unknown peer registration" << dendl;
    return false;
  }

  // 类型匹配后才复制结果，返回后调用方无需保留临时解码对象。
  *client_meta = *local_client_meta;
  dout(15) << "client found: client_meta=" << *client_meta << dendl;
  return true;
}

} // namespace util
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

