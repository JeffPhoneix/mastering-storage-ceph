// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/errno.h"
#include "include/neorados/RADOS.hpp"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/asio/ContextWQ.h"
#include "librbd/cache/ParentCacheObjectDispatch.h"
#include "librbd/io/ObjectDispatchSpec.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/plugin/Api.h"
#include "osd/osd_types.h"
#include "osdc/WritebackHandler.h"

#include <vector>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::ParentCacheObjectDispatch: " \
                           << this << " " << __func__ << ": "

using namespace std;
using namespace ceph::immutable_obj_cache;
using librbd::util::data_object_name;

namespace librbd {
namespace cache {

// 建立父镜像专用的本地缓存客户端。
template <typename I>
ParentCacheObjectDispatch<I>::ParentCacheObjectDispatch(
    I* image_ctx, plugin::Api<I>& plugin_api)
  : m_image_ctx(image_ctx), m_plugin_api(plugin_api),
    m_lock(ceph::make_mutex(
      "librbd::cache::ParentCacheObjectDispatch::lock", true, false)) {
  // 后续查询需要有效的数据池编号和命名空间。
  ceph_assert(m_image_ctx->data_ctx.is_valid());
  // 从进程配置取得守护进程监听的套接字路径。
  auto controller_path = image_ctx->cct->_conf.template get_val<std::string>(
    "immutable_object_cache_sock");
  // 这里只分配客户端，初始化时才启动连接。
  m_cache_client = new CacheClient(controller_path.c_str(), m_image_ctx->cct);
}

// 释放最后一次建连使用的客户端。
template <typename I>
ParentCacheObjectDispatch<I>::~ParentCacheObjectDispatch() {
  // 客户端析构负责清理其会话。
  delete m_cache_client;
  m_cache_client = nullptr;
}

// 核实父镜像身份后注册，再尝试连接本地缓存服务。
template <typename I>
void ParentCacheObjectDispatch<I>::init(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 5) << dendl;

  // 没有关联子镜像时不安装此分派层。
  if (m_image_ctx->child == nullptr) {
    ldout(cct, 5) << "non-parent image: skipping" << dendl;
    // 调用方提供了回调才通知参数错误。
    if (on_finish != nullptr) {
      // 返回注册前失败，插件仍负责释放实例。
      on_finish->complete(-EINVAL);
    }
    return;
  }

  // 先注册读入口，会话未就绪时读仍可继续下发。
  m_image_ctx->io_object_dispatcher->register_dispatch(this);

  // 首次建连与读触发的重连共用同一把锁。
  std::unique_lock locker{m_lock};
  // 首次连接复用构造时分配的客户端。
  create_cache_session(on_finish, false);
}

// 对可用会话提交一次整对象查询，收到应答再选择数据来源。
template <typename I>
bool ParentCacheObjectDispatch<I>::read(
    uint64_t object_no, io::ReadExtents* extents, IOContext io_context,
    int op_flags, int read_flags, const ZTracer::Trace &parent_trace,
    uint64_t* version, int* object_dispatch_flags,
    io::DispatchResult* dispatch_result, Context** on_finish,
    Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "object_no=" << object_no << " " << *extents << dendl;

  // 缓存文件无法返回对象版本，直接绕过。
  if (version != nullptr) {
    // we currently don't cache read versions
    return false;
  }

  // 将镜像内编号转成守护进程识别的对象名。
  string oid = data_object_name(m_image_ctx, object_no);

  /* if RO daemon still don't startup, or RO daemon crash,
   * or session occur any error, try to re-connect daemon.*/
  // 从检查会话到提交查询期间防止其他读替换客户端。
  std::unique_lock locker{m_lock};
  // 当前会话不可用时无需等待守护进程恢复。
  if (!m_cache_client->is_session_work()) {
    // 尝试为后续请求重连，本次读不挂接到重连回调。
    create_cache_session(nullptr, true);
    ldout(cct, 5) << "Parent cache try to re-connect to RO daemon. "
                  << "dispatch current request to lower object layer" << dendl;
    // 本次读立即由后续对象层处理。
    return false;
  }

  // 保留请求的区间、快照和继续分派入口，等待查询返回。
  CacheGenContextURef ctx = make_gen_lambda_context<ObjectCacheRequest*,
                                     std::function<void(ObjectCacheRequest*)>>
   ([this, extents, dispatch_result, on_dispatched, object_no, io_context,
     read_flags, &parent_trace]
   (ObjectCacheRequest* ack) {
      // 应答处理负责完成请求或恢复分派。
      handle_read_cache(ack, object_no, extents, io_context, read_flags,
                        parent_trace, dispatch_result, on_dispatched);
  });

  // 以命名空间、池、快照和对象名区分数据，附上完整对象大小。
  m_cache_client->lookup_object(m_image_ctx->data_ctx.get_namespace(),
                                m_image_ctx->data_ctx.get_id(),
                                io_context->get_read_snap(),
                                m_image_ctx->layout.object_size,
                                oid, std::move(ctx));
  // 返回真仅表示已接管查询，尚未确定命中。
  return true;
}

// 区分查询回退、对象缺失和有效本地路径三种应答。
template <typename I>
void ParentCacheObjectDispatch<I>::handle_read_cache(
     ObjectCacheRequest* ack, uint64_t object_no, io::ReadExtents* extents,
     IOContext io_context, int read_flags, const ZTracer::Trace &parent_trace,
     io::DispatchResult* dispatch_result, Context* on_dispatched) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 非读应答无法提供缓存文件，改由后续对象层读取。
  if(ack->type != RBDSC_READ_REPLY) {
    // go back to read rados
    // 保持原读请求继续分派。
    *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
    // 用零恢复分派，避免把缓存查询失败当成最终读错误。
    on_dispatched->complete(0);
    return;
  }

  ceph_assert(ack->type == RBDSC_READ_REPLY);
  // 确认应答类型后再提取本地对象路径。
  std::string file_path = ((ObjectCacheReadReplyData*)ack)->cache_path;
  // 空路径表示该对象缺失，可能需要沿父链继续查找。
  if (file_path.empty()) {
    // 禁止读取父级时必须保留对象不存在的语义。
    if ((read_flags & io::READ_FLAG_DISABLE_READ_FROM_PARENT) != 0) {
      // 负值直接终止本次分派。
      on_dispatched->complete(-ENOENT);
      return;
    }

    // 转读父级后由此回调接回原对象请求。
    auto ctx = new LambdaContext(
      [this, dispatch_result, on_dispatched](int r) {
        // 对象不存在是允许的查找结果，其他负值才记录为读失败。
        if (r < 0 && r != -ENOENT) {
          lderr(m_image_ctx->cct) << "failed to read parent: "
                                  << cpp_strerror(r) << dendl;
        }
        // 父级读取已经给出最终结果，无需再读当前对象。
        *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
        // 将字节数或负错误原样通知分派器。
        on_dispatched->complete(r);
      });
    // 按本次读取的快照与区间查找更上层的父镜像。
    m_plugin_api.read_parent(m_image_ctx, object_no, extents,
                             io_context->get_read_snap(),
                             parent_trace, ctx);
    return;
  }

  // 累计各段实际返回的字节数。
  int read_len = 0;
  // 按请求顺序从同一缓存文件读取每个对象内区间。
  for (auto& extent: *extents) {
    // try to read from parent image cache
    // 同步填充该段自己的缓冲区，完成通知由外层统一发送。
    int r = read_object(file_path, &extent.bl, extent.offset, extent.length,
                        on_dispatched);
    // 任一段本地读取失败都让整次请求回到下层。
    if (r < 0) {
      // cache read error, fall back to read rados
      // 从头清理本轮已经成功填入的缓冲区。
      for (auto& read_extent: *extents) {
        // clear read bufferlists
        // 遇到失败段即停止，后面的区间尚未读取。
        if (&read_extent == &extent) {
          break;
        }
        // 去掉先前读入的数据，避免下层重读时拼入旧内容。
        read_extent.bl.clear();
      }
      // 重新分派完整区间列表。
      *dispatch_result = io::DISPATCH_RESULT_CONTINUE;
      // 用成功状态恢复下发，最终结果取决于后续读取。
      on_dispatched->complete(0);
      return;
    }

    // 只按实际列表长度累计，未在此检查短读。
    read_len += r;
  }

  // 所有本地读取均未报错，本层给出最终结果。
  *dispatch_result = io::DISPATCH_RESULT_COMPLETE;
  // 一次通知整批区间的累计字节数。
  on_dispatched->complete(read_len);
}

// 将注册失败留作会话状态信息，允许镜像继续打开。
template <typename I>
int ParentCacheObjectDispatch<I>::handle_register_client(bool reg) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 失败仅记日志，不向打开路径返回负值。
  if (!reg) {
    lderr(cct) << "Parent cache register fails." << dendl;
  }
  return 0;
}

// 串联连接和注册，重连时重建客户端。
template <typename I>
void ParentCacheObjectDispatch<I>::create_cache_session(Context* on_finish,
                                                       bool is_reconnect) {
  // 调用方需持锁检查是否已经发起连接。
  ceph_assert(ceph_mutex_is_locked_by_me(m_lock));
  // 已有尝试时直接返回，此处不追加等待回调。
  if (m_connecting) {
    return;
  }
  // 在启动异步连接前标记正在建连。
  m_connecting = true;

  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << dendl;

  // 注册返回与连接失败共用同一条收尾路径。
  Context* register_ctx = new LambdaContext([this, cct, on_finish](int ret) {
    if (ret < 0) {
      lderr(cct) << "Parent cache fail to register client." << dendl;
    }
    // 把返回码转换成是否注册成功的布尔值。
    handle_register_client(ret < 0 ? false : true);

    // 核对回调对应尚未收尾的连接尝试。
    ceph_assert(m_connecting);
    // 回调直接清除连接标志，允许后续读触发新尝试。
    m_connecting = false;

    // 初次初始化可带通知，读触发的重连传入空指针。
    if (on_finish != nullptr) {
      // 即使注册失败也允许初始化成功，读路径可绕过缓存。
      on_finish->complete(0);
    }
  });

  // 连接成功才发注册请求，失败也要解除建连标记。
  Context* connect_ctx = new LambdaContext(
    [this, cct, register_ctx](int ret) {
    // 连接报错时跳过客户端注册。
    if (ret < 0) {
      lderr(cct) << "Parent cache fail to connect RO daemon." << dendl;
      // 复用注册收尾回调，避免一直处于建连中。
      register_ctx->complete(ret);
      return;
    }

    ldout(cct, 20) << "Parent cache connected to RO daemon." << dendl;

    // 会话连通后向守护进程登记客户端。
    m_cache_client->register_client(register_ctx);
  });

  // 只有重连才需要替换已有实例。
  if (m_cache_client != nullptr && is_reconnect) {
    // CacheClient's destruction will cleanup all details on old session.
    // 先由旧客户端析构清理原会话。
    delete m_cache_client;

    // create new CacheClient to connect RO daemon.
    // 重读配置以取得本次连接的套接字地址。
    auto controller_path = cct->_conf.template get_val<std::string>(
      "immutable_object_cache_sock");
    // 为新会话分配独立客户端。
    m_cache_client = new CacheClient(controller_path.c_str(), m_image_ctx->cct);
  }

  // 启动客户端事件处理后再提交连接。
  m_cache_client->run();
  // 将连接结果交给前面构造的注册流程。
  m_cache_client->connect(connect_ctx);
}

// 同步读取对象文件，返回长度或错误，保留外层回调给整批请求使用。
template <typename I>
int ParentCacheObjectDispatch<I>::read_object(
    std::string file_path, ceph::bufferlist* read_data, uint64_t offset,
    uint64_t length, Context *on_finish) {

  auto *cct = m_image_ctx->cct;
  ldout(cct, 20) << "file path: " << file_path << dendl;

  std::string error;
  // 从对象内字节偏移读取指定长度，错误说明单独保存。
  int ret = read_data->pread_file(file_path.c_str(), offset, length, &error);
  // 文件访问失败时保留负错误，交给调用方决定回退。
  if (ret < 0) {
    ldout(cct, 5) << "read from file return error: " << error
                  << "file path= " << file_path
                  << dendl;
    return ret;
  }
  // 成功时以输出缓冲区的实际字节数计入总量。
  return read_data->length();
}

} // namespace cache
} // namespace librbd

template class librbd::cache::ParentCacheObjectDispatch<librbd::ImageCtx>;
