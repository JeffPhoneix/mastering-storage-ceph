// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/NBDStream.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/AsioEngine.h"
#include "librbd/ImageCtx.h"

#include <libnbd.h>

namespace librbd {
namespace migration {

namespace {

// 设备地址由流描述中的必填字符串提供。
const std::string URI_KEY{"uri"};

// 将库错误转成负错误码，库未给出具体原因时仍须报告失败。
int from_nbd_errno(int rc) {
  // nbd_get_errno() needs a default/fallback error:
  // "Even when a call returns an error, nbd_get_errno() might return 0.
  // This does not mean there was no error. It means no additional errno
  // information is available for this error."
  return rc > 0 ? -rc : -EIO;
}

// 把设备返回的分配记录叠加到本轮预置的数据区间上。
int extent_cb(void* data, const char* metacontext, uint64_t offset,
              uint32_t* entries, size_t nr_entries, int* error) {
  // 回调参数指向本次同步状态查询的临时区间表。
  auto sparse_extents = reinterpret_cast<io::SparseExtents*>(data);

  // "[...] always check the metacontext field to ensure you are
  // receiving the data you expect."
  // 只有基础分配上下文的标志能按空洞和零位解释。
  if (strcmp(metacontext, LIBNBD_CONTEXT_BASE_ALLOCATION) == 0) {
    // 每两个元素描述一段，前者为字节长度，后者为状态位。
    for (size_t i = 0; i < nr_entries; i += 2) {
      auto length = entries[i];
      auto state = entries[i + 1];
      // 非空段只要标明空洞或全零，就覆盖为零区间。
      if (length > 0 && state & (LIBNBD_STATE_HOLE | LIBNBD_STATE_ZERO)) {
        sparse_extents->insert(offset, length,
                               {io::SPARSE_EXTENT_STATE_ZEROED, length});
      }
      // 数据段也占用地址空间，下一段起点必须按长度推进。
      offset += length;
    }
  }

  return 1;
}

} // anonymous namespace

// 将库调用集中到一个句柄，区分协议断开与本地句柄释放。
template <typename>
class NBDClient {
public:
  // 先分配包装对象，句柄由初始化步骤创建。
  static NBDClient* create() {
    return new NBDClient();
  }

  // 取得最近一次库失败的说明。
  const char* get_error() {
    return nbd_get_error();
  }

  // 错误号可能为零，调用方还需转换为可上报的失败码。
  int get_errno() {
    return nbd_get_errno();
  }

  // 接管新句柄，将空指针映射为库调用失败。
  int init() {
    m_handle.reset(nbd_create());
    return m_handle != nullptr ? 0 : -1;
  }

  // 连接之前声明希望协商的元数据上下文。
  int add_meta_context(const char* name) {
    return nbd_add_meta_context(m_handle.get(), name);
  }

  // 按地址同步连接指定导出设备。
  int connect_uri(const char* uri) {
    return nbd_connect_uri(m_handle.get(), uri);
  }

  // 查询导出字节数，负一表示查询失败。
  int64_t get_size() {
    return nbd_get_size(m_handle.get());
  }

  // 按绝对字节偏移填满指定缓冲，返回值表示调用状态。
  int pread(void* buf, size_t count, uint64_t offset, uint32_t flags) {
    return nbd_pread(m_handle.get(), buf, count, offset, flags);
  }

  // 将分配状态通过回调写入本轮临时表，返回范围可能偏离请求。
  int block_status(uint64_t count, uint64_t offset,
                   nbd_extent_callback extent_callback, uint32_t flags) {
    return nbd_block_status(m_handle.get(), count, offset, extent_callback,
                            flags);
  }

  // 请求协议层断开，句柄仍由包装对象持有。
  int shutdown(uint32_t flags) {
    return nbd_shutdown(m_handle.get(), flags);
  }

private:
  // 为库分配的句柄指定配套释放方式。
  struct nbd_handle_deleter {
    // 智能指针重置或析构时关闭本地句柄。
    void operator()(nbd_handle* h) {
      nbd_close(h);
    }
  };
  // 独占句柄，初始化失败时可保持为空。
  std::unique_ptr<nbd_handle, nbd_handle_deleter> m_handle;
};

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::NBDStream::ReadRequest: " \
                           << this << " " << __func__ << ": "

// 将一次多区间读取拆为串行队列上的多个同步设备调用。
template <typename I>
struct NBDStream<I>::ReadRequest {
  // 借用流的客户端和执行队列，流需存活至最后一轮。
  NBDStream* nbd_stream;
  // 按调用方顺序保留设备字节偏移和长度。
  io::Extents byte_extents;
  // 各段成功后依次追加到调用方的缓冲链。
  bufferlist* data;
  // 仅在全部读完或首次失败时通知。
  Context* on_finish;
  // 下标指向下一次尚未尝试读取的区间。
  size_t index = 0;

  // 移入区间列表以跨越各轮投递，输出仍归调用方。
  ReadRequest(NBDStream* nbd_stream, io::Extents&& byte_extents,
              bufferlist* data, Context* on_finish)
    : nbd_stream(nbd_stream), byte_extents(std::move(byte_extents)),
      data(data), on_finish(on_finish) {
    auto cct = nbd_stream->m_cct;
    ldout(cct, 20) << dendl;
  }

  // 第一轮开始前丢弃输出中原有的数据。
  void send() {
    data->clear();
    read();
  }

  // 每次只同步读取一段，避免一次任务连续占用队列。
  void read() {
    // 空请求和末段之后的下一轮都从这里成功结束。
    if (index >= byte_extents.size()) {
      finish(0);
      return;
    }

    auto cct = nbd_stream->m_cct;
    // 取出设备坐标并将下标移向下一段。
    auto [byte_offset, byte_length] = byte_extents[index++];
    ldout(cct, 20) << "byte_offset=" << byte_offset << " byte_length="
                   << byte_length << dendl;

    auto& nbd_client = nbd_stream->m_nbd_client;
    // 为这段字节单独分配页对齐缓冲，读成功后才加入输出。
    auto ptr = buffer::ptr_node::create(buffer::create_small_page_aligned(
      byte_length));
    // 直接指定设备偏移，零标志表示没有附加读选项。
    int rc = nbd_client->pread(ptr->c_str(), byte_length, byte_offset, 0);
    // 调用失败先获取库错误号，停止调度后续区间。
    if (rc == -1) {
      rc = nbd_client->get_errno();
      lderr(cct) << "pread " << byte_offset << "~" << byte_length << ": "
                 << nbd_client->get_error() << " (errno = " << rc << ")"
                 << dendl;
      // 缺少具体错误号也必须使整笔读取失败。
      finish(from_nbd_errno(rc));
      return;
    }

    // 转交已填满的缓冲节点，保留请求顺序。
    data->push_back(std::move(ptr));
    // 将下一轮放回同一队列，其他设备任务可以在段间运行。
    boost::asio::post(nbd_stream->m_strand, [this] { read(); });
  }

  // 统一处理部分成功和请求自释放。
  void finish(int r) {
    auto cct = nbd_stream->m_cct;
    ldout(cct, 20) << "r=" << r << dendl;

    // 任一段失败都撤销先前追加的数据。
    if (r < 0) {
      data->clear();
    }

    // 通知读结果消费者后不再访问外部缓冲。
    on_finish->complete(r);
    delete this;
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::NBDStream::ListSparseExtentsRequest: " \
                           << this << " " << __func__ << ": "

// 逐段查询分配状态，未知区间保守地按数据处理。
template <typename I>
struct NBDStream<I>::ListSparseExtentsRequest {
  // 复用流的串行队列和设备连接。
  NBDStream* nbd_stream;
  // 保存每轮用于查询及裁剪的字节范围。
  io::Extents byte_extents;
  // 借用最终输出，跨轮累加已裁剪区间。
  io::SparseExtents* sparse_extents;
  // 所有范围合并完毕后才回调。
  Context* on_finish;
  // 每次查询消费一个下标，不按设备返回长度推进。
  size_t index = 0;

  // 接管请求范围，保留调用方的输出表和通知地址。
  ListSparseExtentsRequest(NBDStream* nbd_stream, io::Extents&& byte_extents,
                           io::SparseExtents* sparse_extents, Context* on_finish)
    : nbd_stream(nbd_stream), byte_extents(std::move(byte_extents)),
      sparse_extents(sparse_extents), on_finish(on_finish) {
    auto cct = nbd_stream->m_cct;
    ldout(cct, 20) << dendl;
  }

  // 在流队列中启动首段查询。
  void send() {
    list_sparse_extents();
  }

  // 用局部区间表隔离设备少报、多报和多次回调的影响。
  void list_sparse_extents() {
    // 遍历结束即交付结果，空列表无需访问设备。
    if (index >= byte_extents.size()) {
      finish(0);
      return;
    }

    auto cct = nbd_stream->m_cct;
    // 保存本轮原始边界，供回调结束后裁剪。
    auto [byte_offset, byte_length] = byte_extents[index++];
    ldout(cct, 20) << "byte_offset=" << byte_offset << " byte_length="
                   << byte_length << dendl;

    // nbd_block_status() is specified to be really loose:
    // "The count parameter is a hint: the server may choose to
    // return less status, or the final block may extend beyond the
    // requested range. [...] It is possible for the extent function
    // to be called more times than you expect [...] It is also
    // possible that the extent function is not called at all, even
    // for metadata contexts that you requested."
    io::SparseExtents tmp_sparse_extents;
    // 整段先按数据覆盖，只有设备明确报告的零段才改变状态。
    tmp_sparse_extents.insert(byte_offset, byte_length,
                              {io::SPARSE_EXTENT_STATE_DATA, byte_length});

    auto& nbd_client = nbd_stream->m_nbd_client;
    // 同步查询期间允许回调多次更新栈上的临时表。
    int rc = nbd_client->block_status(byte_length, byte_offset,
                                      {extent_cb, &tmp_sparse_extents}, 0);
    // 查询失败仅记录错误，未得到状态的部分沿用数据标记。
    if (rc == -1) {
      rc = nbd_client->get_errno();
      lderr(cct) << "block_status " << byte_offset << "~" << byte_length << ": "
                 << nbd_client->get_error() << " (errno = " << rc << ")"
                 << dendl;
      // don't propagate errors -- we are set up to list any missing
      // parts of the range as DATA if nbd_block_status() returns less
      // status or none at all
    }

    // trim the result in case more status was returned
    // 只合并与本段相交的部分，防止设备越界报告覆盖其他段。
    sparse_extents->insert(tmp_sparse_extents.intersect(byte_offset,
                                                        byte_length));

    // 本轮临时结果已合并，下一轮可使用新的临时表。
    boost::asio::post(nbd_stream->m_strand, [this] { list_sparse_extents(); });
  }

  // 全部查询结束后通知调用方并释放遍历状态。
  void finish(int r) {
    auto cct = nbd_stream->m_cct;
    ldout(cct, 20) << "r=" << r << dendl;

    on_finish->complete(r);
    delete this;
  }
};

#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::NBDStream: " \
                           << this << " " << __func__ << ": "

// 每个流使用独立的串行队列调度设备任务。
template <typename I>
NBDStream<I>::NBDStream(I* image_ctx, const json_spirit::mObject& json_object)
  : m_cct(image_ctx->cct), m_asio_engine(image_ctx->asio_engine),
    m_json_object(json_object),
    m_strand(boost::asio::make_strand(*m_asio_engine)) {
}

// 默认由客户端智能指针收回仍持有的句柄。
template <typename I>
NBDStream<I>::~NBDStream() {
}

// 校验地址后按创建、协商准备、连接的顺序打开设备。
template <typename I>
void NBDStream<I>::open(Context* on_finish) {
  std::string uri;
  int rc;

  // 地址缺失直接拒绝，不能依赖默认导出设备。
  if (auto it = m_json_object.find(URI_KEY);
      it != m_json_object.end()) {
    // 只接受字符串，具体地址语法交给设备库。
    if (it->second.type() == json_spirit::str_type) {
      uri = it->second.get_str();
    } else {
      lderr(m_cct) << "invalid URI" << dendl;
      on_finish->complete(-EINVAL);
      return;
    }
  } else {
    lderr(m_cct) << "missing URI" << dendl;
    on_finish->complete(-EINVAL);
    return;
  }

  ldout(m_cct, 10) << "uri=" << uri << dendl;

  // 创建独立客户端并初始化底层句柄。
  m_nbd_client.reset(NBDClient<I>::create());
  rc = m_nbd_client->init();
  // 初始化失败时没有可用于协商的句柄，转换错误后立即回调。
  if (rc == -1) {
    rc = m_nbd_client->get_errno();
    lderr(m_cct) << "init: " << m_nbd_client->get_error()
                 << " (errno = " << rc << ")" << dendl;
    on_finish->complete(from_nbd_errno(rc));
    return;
  }

  // 连接前请求基础分配信息，供后续查询空洞和零区间。
  rc = m_nbd_client->add_meta_context(LIBNBD_CONTEXT_BASE_ALLOCATION);
  // 注册上下文失败会中止打开，与连接后的状态查询失败处理不同。
  if (rc == -1) {
    rc = m_nbd_client->get_errno();
    lderr(m_cct) << "add_meta_context: " << m_nbd_client->get_error()
                 << " (errno = " << rc << ")" << dendl;
    on_finish->complete(from_nbd_errno(rc));
    return;
  }

  // 使用已配置的句柄同步连接导出端。
  rc = m_nbd_client->connect_uri(uri.c_str());
  // 连接失败时将库错误传给打开请求，不继续读取容量。
  if (rc == -1) {
    rc = m_nbd_client->get_errno();
    lderr(m_cct) << "connect_uri: " << m_nbd_client->get_error()
                 << " (errno = " << rc << ")" << dendl;
    on_finish->complete(from_nbd_errno(rc));
    return;
  }

  // 设备连接就绪后才允许格式层使用。
  on_finish->complete(0);
}

// 尝试关闭只读连接并释放本地客户端。
template <typename I>
void NBDStream<I>::close(Context* on_finish) {
  ldout(m_cct, 20) << dendl;

  // 尚未创建客户端时也可直接完成关闭。
  if (m_nbd_client != nullptr) {
    // send a graceful shutdown to the server
    // ignore errors -- we are read-only, also from the client's
    // POV there is no disadvantage to abruptly closing the socket
    // in nbd_close()
    // 即使协议断开失败，重置客户端仍会触发句柄关闭。
    m_nbd_client->shutdown(0);
    m_nbd_client.reset();
  }

  on_finish->complete(0);
}

// 同步查询设备容量，只在成功时写输出。
template <typename I>
void NBDStream<I>::get_size(uint64_t* size, Context* on_finish) {
  ldout(m_cct, 20) << dendl;

  int64_t rc = m_nbd_client->get_size();
  // 负一是失败标记，不能转换成无符号容量。
  if (rc == -1) {
    rc = m_nbd_client->get_errno();
    lderr(m_cct) << "get_size: " << m_nbd_client->get_error()
                 << " (errno = " << rc << ")" << dendl;
    on_finish->complete(from_nbd_errno(rc));
    return;
  }

  // 先写回字节数再通知格式层。
  *size = rc;
  on_finish->complete(0);
}

// 让请求持有全部区间，调用线程只负责投递。
template <typename I>
void NBDStream<I>::read(io::Extents&& byte_extents,
                        bufferlist* data,
                        Context* on_finish) {
  ldout(m_cct, 20) << byte_extents << dendl;
  auto ctx = new ReadRequest(this, std::move(byte_extents), data, on_finish);
  // 首轮也要与同一流的状态查询串行执行。
  boost::asio::post(m_strand, [ctx] { ctx->send(); });
}

// 启动独立的区间遍历，调用方保持输出表有效到回调。
template <typename I>
void NBDStream<I>::list_sparse_extents(io::Extents&& byte_extents,
                                       io::SparseExtents* sparse_extents,
                                       Context* on_finish) {
  ldout(m_cct, 20) << byte_extents << dendl;
  auto ctx = new ListSparseExtentsRequest(this, std::move(byte_extents),
                                          sparse_extents, on_finish);
  // 与分段读取共用队列，避免同时在两个任务里操作设备。
  boost::asio::post(m_strand, [ctx] { ctx->send(); });
}

} // namespace migration
} // namespace librbd

template class librbd::migration::NBDStream<librbd::ImageCtx>;
