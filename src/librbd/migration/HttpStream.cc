// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/HttpStream.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"
#include "librbd/asio/Utils.h"
#include "librbd/migration/HttpClient.h"
#include <boost/beast/http.hpp>

namespace librbd {
namespace migration {

namespace {

// 从流描述的地址字段选择远端资源。
const std::string URL_KEY {"url"};

} // anonymous namespace

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::HttpStream: " << this \
                           << " " << __func__ << ": "

// 构造阶段保留配置，尚未解析地址或建立连接。
template <typename I>
HttpStream<I>::HttpStream(I* image_ctx, const json_spirit::mObject& json_object)
  : m_image_ctx(image_ctx), m_cct(image_ctx->cct),
    m_asio_engine(image_ctx->asio_engine), m_json_object(json_object) {
}

// 成员析构负责释放客户端，这里不发起异步关闭。
template <typename I>
HttpStream<I>::~HttpStream() {
}

// 将配置校验与客户端连接分成两个阶段。
template <typename I>
void HttpStream<I>::open(Context* on_finish) {
  auto& url_value = m_json_object[URL_KEY];
  // 地址缺失或类型不符时立即返回参数错误。
  if (url_value.type() != json_spirit::str_type) {
    lderr(m_cct) << "failed to locate '" << URL_KEY << "' key" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  // 复制地址供客户端进一步解析协议、主机和路径。
  m_url = url_value.get_str();
  ldout(m_cct, 10) << "url=" << m_url << dendl;

  // 让客户端沿用镜像执行环境，直接接管打开回调。
  m_http_client.reset(HttpClient<I>::create(m_image_ctx, m_url));
  m_http_client->open(on_finish);
}

// 兼容地址校验未通过时的清理路径。
template <typename I>
void HttpStream<I>::close(Context* on_finish) {
  ldout(m_cct, 10) << dendl;

  // 没有客户端就没有会话需要等待。
  if (!m_http_client) {
    on_finish->complete(0);
    return;
  }

  // 已创建客户端时由其串行队列处理断开。
  m_http_client->close(on_finish);
}

// 查询远端资源长度，不读取正文。
template <typename I>
void HttpStream<I>::get_size(uint64_t* size, Context* on_finish) {
  ldout(m_cct, 10) << dendl;

  // 输出指针需保持有效直到响应头处理完毕。
  m_http_client->get_size(size, on_finish);
}

// 将区间所有权移入客户端，保留调用方的结果缓冲。
template <typename I>
void HttpStream<I>::read(io::Extents&& byte_extents, bufferlist* data,
                         Context* on_finish) {
  ldout(m_cct, 20) << "byte_extents=" << byte_extents << dendl;

  // 客户端负责拆分范围请求并在汇总后通知一次。
  m_http_client->read(std::move(byte_extents), data, on_finish);
}

// 对缺乏稀疏信息的资源给出保守结果。
template <typename I>
void HttpStream<I>::list_sparse_extents(io::Extents&& byte_extents,
                                        io::SparseExtents* sparse_extents,
                                        Context* on_finish) {
  // no sparseness information -- list the full range as DATA
  // 每段按原始字节位置插入数据标记，无需发送网络请求。
  for (auto [byte_offset, byte_length] : byte_extents) {
    sparse_extents->insert(byte_offset, byte_length,
                           {io::SPARSE_EXTENT_STATE_DATA, byte_length});
  }
  // 输出已经填好，可同步完成查询。
  on_finish->complete(0);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::HttpStream<librbd::ImageCtx>;
