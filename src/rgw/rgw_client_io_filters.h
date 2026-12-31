// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <type_traits>

#include <boost/optional.hpp>

#include "rgw_common.h"
#include "rgw_client_io.h"

namespace rgw {
namespace io {

// RGWRestfulIO 在过滤链最外层按下层返回的字节数记账，异常退出的调用不会累加。
template <typename T>
class AccountingFilter : public DecoratedRestfulClient<T>,
                         public Accounter {
  // 请求处理代码可分段开启计量，关闭时仍照常转发。
  bool enabled;
  // 累计计量期间下层报告的发送字节，可能包含分块边界。
  uint64_t total_sent;
  // 只统计经 recv_body 交付的请求体字节。
  uint64_t total_received;
  // 借用请求所属的上下文输出计量日志。
  CephContext *cct;

public:
  // 每个请求从零开始，默认跳过响应头等未开启计量的阶段。
  template <typename U>
  AccountingFilter(CephContext *cct, U&& decoratee)
    : DecoratedRestfulClient<T>(std::forward<U>(decoratee)),
      enabled(false),
      total_sent(0),
      total_received(0), cct(cct) {
  }

  // 先把状态码和原因短语交给下层，再按返回值计量状态行。
  size_t send_status(const int status,
                     const char* const status_name) override {
    const auto sent = DecoratedRestfulClient<T>::send_status(status,
                                                             status_name);
    lsubdout(cct, rgw, 30) << "AccountingFilter::send_status: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 只有状态行发送时已开启计量才并入总数。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 转发允许客户端继续上传的临时响应，保留其独立返回值。
  size_t send_100_continue() override {
    const auto sent = DecoratedRestfulClient<T>::send_100_continue();
    lsubdout(cct, rgw, 30) << "AccountingFilter::send_100_continue: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 临时响应也服从当前开关，不会自行启动正文计量。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 交给重排层暂存的头此时可返回零，不能按字段字符串长度估算。
  size_t send_header(const std::string_view& name,
                     const std::string_view& value) override {
    const auto sent = DecoratedRestfulClient<T>::send_header(name, value);
    lsubdout(cct, rgw, 30) << "AccountingFilter::send_header: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 计量开启时也只累加本次下层报告的字节。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 这里报告长度头的发送开销，参数 len 是声明的正文长度。
  size_t send_content_length(const uint64_t len) override {
    const auto sent = DecoratedRestfulClient<T>::send_content_length(len);
    lsubdout(cct, rgw, 30) << "AccountingFilter::send_content_length: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 状态码抑制长度头时，即使开启计量也只加零。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 让下层选择分块传输，后续各块由 send_body 分别计量。
  size_t send_chunked_transfer_encoding() override {
    const auto sent = DecoratedRestfulClient<T>::send_chunked_transfer_encoding();
    lsubdout(cct, rgw, 30) << "AccountingFilter::send_chunked_transfer_encoding: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 开关仅决定是否计入此次声明分块编码的开销。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 结束响应头时，下层可能一并交付先前暂存的多个字段。
  size_t complete_header() override {
    const auto sent = DecoratedRestfulClient<T>::complete_header();
    lsubdout(cct, rgw, 30) << "AccountingFilter::complete_header: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 常规回包在此后才开启正文计量，因此这批头通常不入账。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 最多读取 max 字节，短读时把实际交付量返回给上层。
  size_t recv_body(char* buf, size_t max) override {
    const auto received = DecoratedRestfulClient<T>::recv_body(buf, max);
    lsubdout(cct, rgw, 30) << "AccountingFilter::recv_body: e="
        << (enabled ? "1" : "0") << ", received=" << received << dendl;
    // 只在启用的读取区间累加，读到流尾返回零也不改变总数。
    if (enabled) {
      total_received += received;
    }
    return received;
  }

  // 将正文交给下层，缓冲路径会把发送量推迟到请求结束时报告。
  size_t send_body(const char* const buf,
                   const size_t len) override {
    const auto sent = DecoratedRestfulClient<T>::send_body(buf, len);
    lsubdout(cct, rgw, 30) << "AccountingFilter::send_body: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 分块路径的返回值还包含块长行和分隔符。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 请求结束时收取延迟正文或分块结束标记产生的发送量。
  size_t complete_request() override {
    const auto sent = DecoratedRestfulClient<T>::complete_request();
    lsubdout(cct, rgw, 30) << "AccountingFilter::complete_request: e="
        << (enabled ? "1" : "0") << ", sent=" << sent << ", total="
        << total_sent << dendl;
    // 收尾时的开关决定是否补记，未保存每次缓冲时的开关状态。
    if (enabled) {
      total_sent += sent;
    }
    return sent;
  }

  // 返回截至当前调用已经入账的发送字节。
  uint64_t get_bytes_sent() const override {
    return total_sent;
  }

  // 返回各次启用计量时读到的请求体字节总和。
  uint64_t get_bytes_received() const override {
    return total_received;
  }

  // 切换后续调用的计量范围，保留已累计的收发量。
  void set_account(bool enabled) override {
    this->enabled = enabled;
    lsubdout(cct, rgw, 30) << "AccountingFilter::set_account: e="
        << (enabled ? "1" : "0") << dendl;
  }
};


/* Filter for in-memory buffering incoming data and calculating the content
 * length header if it isn't present. */
// 响应既未指定长度也未选择分块时，先收齐正文再补长度头。
template <typename T>
class BufferingFilter : public DecoratedRestfulClient<T> {
  template<typename Td> friend class DecoratedRestfulClient;
protected:
  // 按写入顺序保存尚未交给下层的响应体。
  ceph::bufferlist data;

  // 显式长度和分块编码都会置位，表示已有方式确定消息边界。
  bool has_content_length;
  // 只有结束响应头时仍缺少边界信息才开始暂存正文。
  bool buffer_data;
  // 借用网关上下文记录推迟发送的字节量。
  CephContext *cct;

public:
  // 初始允许直接转发，等上层结束响应头时再决定是否缓冲。
  template <typename U>
  BufferingFilter(CephContext *cct, U&& decoratee)
    : DecoratedRestfulClient<T>(std::forward<U>(decoratee)),
      has_content_length(false),
      buffer_data(false), cct(cct) {
  }

  // 声明固定长度后无需根据正文反推长度。
  size_t send_content_length(const uint64_t len) override;
  // 选择分块后禁止收尾时再自动补长度。
  size_t send_chunked_transfer_encoding() override;
  // 缺少边界信息时连同头部结束符一起推迟。
  size_t complete_header() override;
  // 暂存的数据本次返回零，实际发送量在收尾时返回。
  size_t send_body(const char* buf, size_t len) override;
  // 补齐必要的头并送完缓存，再结束下层请求。
  size_t complete_request() override;
};

// 根据结束响应头时选定的模式处理本次正文。
template <typename T>
size_t BufferingFilter<T>::send_body(const char* const buf,
                                     const size_t len)
{
  // 延迟模式下复制这段字节，调用方返回后可复用原缓冲。
  if (buffer_data) {
    data.append(buf, len);

    lsubdout(cct, rgw, 30) << "BufferingFilter<T>::send_body: defer count = "
        << len << dendl;
    // 本次没有向下层写入，避免外层提前记账。
    return 0;
  }

  // 已有消息边界时直接交给下层封装或发送。
  return DecoratedRestfulClient<T>::send_body(buf, len);
}

// 记录上层已经声明长度，即使更内层按状态码抑制该头也不再补发。
template <typename T>
size_t BufferingFilter<T>::send_content_length(const uint64_t len)
{
  has_content_length = true;
  // 交由后续过滤器决定是否实际输出这个长度。
  return DecoratedRestfulClient<T>::send_content_length(len);
}

// 分块的终止块已经能标明正文结束，无需缓存求长。
template <typename T>
size_t BufferingFilter<T>::send_chunked_transfer_encoding()
{
  has_content_length = true;
  // 把分块声明传给负责添加块边界的内层。
  return DecoratedRestfulClient<T>::send_chunked_transfer_encoding();
}

// 在下层写出空行前决定是否还要插入长度头。
template <typename T>
size_t BufferingFilter<T>::complete_header()
{
  // 既无固定长度也无分块声明时，保留继续写头的机会。
  if (! has_content_length) {
    /* We will dump everything in complete_request(). */
    buffer_data = true;
    lsubdout(cct, rgw, 30) << "BufferingFilter<T>::complete_header: has_content_length="
        << (has_content_length ? "1" : "0") << dendl;
    return 0;
  }

  // 消息边界已知，立即结束头部即可开始流式发送。
  return DecoratedRestfulClient<T>::complete_header();
}

// 把此前延迟的响应按长度头、头部结束符、正文的顺序交给下层。
template <typename T>
size_t BufferingFilter<T>::complete_request()
{
  size_t sent = 0;

  // 未指定边界时即使正文为空也尝试声明零长度。
  if (! has_content_length) {
    /* It is not correct to count these bytes here,
     * because they can only be part of the header.
     * Therefore force count to 0.
     */
    // 此时缓存总字节数才可作为完整响应体长度。
    sent += DecoratedRestfulClient<T>::send_content_length(data.length());
    // 长度已交给下层，随后才能封闭头部。
    sent += DecoratedRestfulClient<T>::complete_header();
    lsubdout(cct, rgw, 30) <<
        "BufferingFilter::complete_request: !has_content_length: IGNORE: sent="
        << sent << dendl;
    // 外层此时可能已开始正文计量，剔除刚才补写的头部开销。
    sent = 0;
  }

  // 只在曾经推迟正文的路径回放缓存。
  if (buffer_data) {
    /* We are sending each buffer separately to avoid extra memory shuffling
     * that would occur on data.c_str() to provide a continuous memory area. */
    // 逐段直接调用下层，避免再次进入本层的缓冲分支。
    for (const auto& ptr : data.buffers()) {
      sent += DecoratedRestfulClient<T>::send_body(ptr.c_str(),
                                                   ptr.length());
    }
    // 全部写调用返回后释放缓存并退出延迟模式。
    data.clear();
    buffer_data = false;
    lsubdout(cct, rgw, 30) << "BufferingFilter::complete_request: buffer_data: sent="
        << sent << dendl;
  }

  // 即使没有缓存也要让分块层等完成收尾。
  return sent + DecoratedRestfulClient<T>::complete_request();
}

// 将缓冲层放在分块层外，使它能识别上层的分块声明。
template <typename T> static inline
BufferingFilter<T> add_buffering(
CephContext *cct,
T&& t) {
  return BufferingFilter<T>(cct, std::forward<T>(t));
}


// 为选择分块传输的响应添加 HTTP 块长、分隔符和终止块。
template <typename T>
class ChunkingFilter : public DecoratedRestfulClient<T> {
  template<typename Td> friend class DecoratedRestfulClient;
protected:
  // 当前响应是否已经请求分块编码。
  bool chunking_enabled;

public:
  // 默认按原样发送，不能给固定长度正文附加块边界。
  template <typename U>
  explicit ChunkingFilter(U&& decoratee)
    : DecoratedRestfulClient<T>(std::forward<U>(decoratee)),
      chunking_enabled(false) {
  }

  // 记住编码选择并把它转换成普通响应头交给下层。
  size_t send_chunked_transfer_encoding() override {
    chunking_enabled = true;
    return DecoratedRestfulClient<T>::send_header("Transfer-Encoding",
                                                  "chunked");
  }

  // 分块模式下每次正文调用都独立构成一个块。
  size_t send_body(const char* buf,
                   const size_t len) override {
    // 未启用分块时保留原始字节和下层返回值。
    if (! chunking_enabled) {
      return DecoratedRestfulClient<T>::send_body(buf, len);
    } else {
      // 块数据后只写回车换行，不发送字符串末尾的空字符。
      static constexpr char HEADER_END[] = "\r\n";
      /* https://www.w3.org/Protocols/rfc2616/rfc2616-sec3.html#sec3.6.1 */
      // TODO: we have no support for sending chunked-encoding
      // extensions/trailing headers.
      char chunk_size[32];
      // 用十六进制表示本块正文的字节数并结束长度行。
      const auto chunk_size_len = snprintf(chunk_size, sizeof(chunk_size),
                                           "%zx\r\n", len);
      size_t sent = 0;

      // 依次发送长度行、正文和块尾，累计三次调用的返回量。
      sent += DecoratedRestfulClient<T>::send_body(chunk_size, chunk_size_len);
      sent += DecoratedRestfulClient<T>::send_body(buf, len);
      sent += DecoratedRestfulClient<T>::send_body(HEADER_END,
                                                   sizeof(HEADER_END) - 1);
      return sent;
    }
  }

  // 结束分块流后仍需完成底层请求。
  size_t complete_request() override {
    size_t sent = 0;

    // 仅分块响应需要零长度块和随后的空行。
    if (chunking_enabled) {
      static constexpr char CHUNKED_RESP_END[] = "0\r\n\r\n";
      sent += DecoratedRestfulClient<T>::send_body(CHUNKED_RESP_END,
                                                   sizeof(CHUNKED_RESP_END) - 1);
    }

    // 返回值包括终止块和下层收尾报告的字节。
    return sent + DecoratedRestfulClient<T>::complete_request();
  }
};

// 在传输层外包装分块编码，使上层只需提交正文。
template <typename T> static inline
ChunkingFilter<T> add_chunking(T&& t) {
  return ChunkingFilter<T>(std::forward<T>(t));
}


/* Class that controls and inhibits the process of sending Content-Length HTTP
 * header where RFC 7230 requests so. The cases worth our attention are 204 No
 * Content as well as 304 Not Modified. */
// 依据已发送的状态码和兼容配置决定是否输出长度头。
template <typename T>
class ConLenControllingFilter : public DecoratedRestfulClient<T> {
protected:
  // 由状态行确定后续长度头的处理方式。
  enum class ContentLengthAction {
    // 允许下层输出声明的字节数。
    FORWARD,
    // 吞掉长度头并向调用方报告零字节。
    INHIBIT,
    // 尚未收到状态码，无法决定是否允许长度头。
    UNKNOWN
  } action;

public:
  // 新请求必须先经过状态行才能确定策略。
  template <typename U>
  explicit ConLenControllingFilter(U&& decoratee)
    : DecoratedRestfulClient<T>(std::forward<U>(decoratee)),
      action(ContentLengthAction::UNKNOWN) {
  }

  // 在转发状态行之前决定本响应的长度头策略。
  size_t send_status(const int status,
                     const char* const status_name) override {
    // 仅在兼容选项关闭且状态为 204 或 304 时抑制长度头。
    if ((204 == status || 304 == status) &&
        ! g_conf()->rgw_print_prohibited_content_length) {
      action = ContentLengthAction::INHIBIT;
    } else {
      // 其他状态或显式开启兼容选项时照常转发。
      action = ContentLengthAction::FORWARD;
    }

    // 无论长度头如何处理，状态行本身都继续向下传递。
    return DecoratedRestfulClient<T>::send_status(status, status_name);
  }

  // 对显式声明和缓冲层补出的长度头执行同一策略。
  size_t send_content_length(const uint64_t len) override {
    switch(action) {
    // 允许输出时保留下层实际报告的字节数。
    case ContentLengthAction::FORWARD:
      return DecoratedRestfulClient<T>::send_content_length(len);
    // 抑制时不调用传输层，也不产生可计量字节。
    case ContentLengthAction::INHIBIT:
      return 0;
    // 调用顺序异常时返回的负错误常量会转换为无符号 size_t。
    case ContentLengthAction::UNKNOWN:
    default:
      return -EINVAL;
    }
  }
};

// 将状态检查放到缓冲层内侧，使自动补发的长度头也受约束。
template <typename T> static inline
ConLenControllingFilter<T> add_conlen_controlling(T&& t) {
  return ConLenControllingFilter<T>(std::forward<T>(t));
}


/* Filter that rectifies the wrong behaviour of some clients of the RGWRestfulIO
 * interface. Should be removed after fixing those clients. */
// 允许调用者先给出头字段，在下层收到状态行后再补发。
template <typename T>
class ReorderingFilter : public DecoratedRestfulClient<T> {
protected:
  // 以状态行和头部结束这两个事件划分转发阶段。
  enum class ReorderState {
    // 初始阶段连专用的长度字段也要暂存。
    RGW_EARLY_HEADERS,  /* Got headers sent before calling send_status. */
    // 状态已知后长度可直传，普通字段仍排队。
    RGW_STATUS_SEEN,    /* Status has been seen. */
    // 进入正文阶段后不再把新字段留在待发队列。
    RGW_DATA            /* Header has been completed. */
  } phase;

  // 空值表示没有提前声明长度，显式零长度仍要回放。
  boost::optional<uint64_t> content_length;

  // 按调用顺序拥有字段名和值的副本，保留同名字段。
  std::vector<std::pair<std::string, std::string>> headers;

  // 普通头在头部完成前统一排队，避免早于状态行写出。
  size_t send_header(const std::string_view& name,
                     const std::string_view& value) override {
    switch (phase) {
    // 无论状态行是否已到，均复制视图内容以跨越调用方的存储期。
    case ReorderState::RGW_EARLY_HEADERS:
    case ReorderState::RGW_STATUS_SEEN:
      headers.emplace_back(std::make_pair(std::string(name.data(), name.size()),
                                          std::string(value.data(), value.size())));
      // 暂存时没有向下层交付字节。
      return 0;
    // 头部已经回放过，后到字段直接交给下层。
    case ReorderState::RGW_DATA:
      return DecoratedRestfulClient<T>::send_header(name, value);
    }

    // 未识别阶段的错误常量按无符号返回类型转换。
    return -EIO;
  }

public:
  // 每条响应从等待状态行开始。
  template <typename U>
  explicit ReorderingFilter(U&& decoratee)
    : DecoratedRestfulClient<T>(std::forward<U>(decoratee)),
      phase(ReorderState::RGW_EARLY_HEADERS) {
  }

  // 先切换阶段再下发状态行，让内层据此确定长度头策略。
  size_t send_status(const int status,
                     const char* const status_name) override {
    phase = ReorderState::RGW_STATUS_SEEN;

    return DecoratedRestfulClient<T>::send_status(status, status_name);
  }

  // 专用长度接口只推迟状态行之前的声明。
  size_t send_content_length(const uint64_t len) override {
    // 多次提前设置时只保留最后一次的字节数。
    if (ReorderState::RGW_EARLY_HEADERS == phase) {
      /* Oh great, someone tries to send content length before status. */
      content_length = len;
      return 0;
    } else {
      // 状态已知时可直接让内层决定是否输出长度。
      return DecoratedRestfulClient<T>::send_content_length(len);
    }
  }

  // 依次交付提前声明的长度、排队的普通头和头部结束请求。
  size_t complete_header() override {
    size_t sent = 0;

    /* Change state in order to immediately send everything we get. */
    // 先切到直传阶段，后来的头不再加入本轮队列。
    phase = ReorderState::RGW_DATA;

    /* Sent content length if necessary. */
    // 检查是否设置过长度，因此零字节响应也会进入此分支。
    if (content_length) {
      sent += DecoratedRestfulClient<T>::send_content_length(*content_length);
    }

    /* Header data in buffers are already counted. */
    // 按原顺序转发所有副本，并累计下层返回量。
    for (const auto& kv : headers) {
      sent += DecoratedRestfulClient<T>::send_header(kv.first, kv.second);
    }
    // 回放完释放字段副本。
    headers.clear();

    // 下层仍可推迟封闭头部以便稍后计算正文长度。
    return sent + DecoratedRestfulClient<T>::complete_header();
  }
};

// 在 Beast 的缓冲层之外先整理状态行和头字段的顺序。
template <typename T> static inline
ReorderingFilter<T> add_reordering(T&& t) {
  return ReorderingFilter<T>(std::forward<T>(t));
}

} /* namespace io */
} /* namespace rgw */
