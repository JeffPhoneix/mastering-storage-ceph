// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include "common/dout.h"

// Opaque handle owned by the cuObject library. RGW never dereferences it.
// 注册句柄由外部库解释，主机内存另由缓冲池管理。
struct rdma_buffer;

// Thin abstraction over the cuObject server library, bound at runtime by
// the ABI shim in rgw_cuobj_dl.cc without the NVIDIA SDK.
// 将请求使用的传输接口与运行时装载的库符号隔离。
class RGWCuObjTransport {
public:
  // 通过基类指针释放时也需析构库中的服务实例。
  virtual ~RGWCuObjTransport() = default;

  // 传输对象构造成功后仍须单独确认连接状态。
  virtual bool is_connected() = 0;
  // 按字节申请主机内存，返回空指针表示分配失败。
  virtual void* alloc_host_buffer(size_t size) = 0;
  // 将指定内存区注册给传输库，成功后以句柄引用。
  virtual rdma_buffer* register_buffer(void* ptr, size_t size) = 0;
  // 释放主机内存之前必须先注销对应句柄。
  virtual void deregister_buffer(rdma_buffer* handle) = 0;
  // 为当前使用者领取传输通道编号。
  virtual uint16_t allocate_channel_id() = 0;
  // 将先前分配的编号归还给库。
  virtual void free_channel_id(uint16_t channel) = 0;

  // RDMA_READ from the client into the registered buffer.
  // 对象上传时读取远端绝对地址，写入本地字节偏移处并回填完成状态。
  virtual ssize_t put_object(const std::string& key, rdma_buffer* handle,
                             uint64_t remote_addr, size_t size,
                             const std::string& rdma_descr, uint16_t channel,
                             uint64_t local_offset, int* wc_status) = 0;
  // RDMA_WRITE from the registered buffer to the client.
  // 对象下载时从本地偏移写到远端地址，返回实际字节数或负错误。
  virtual ssize_t get_object(const std::string& key, rdma_buffer* handle,
                             uint64_t remote_addr, size_t size,
                             const std::string& rdma_descr, uint16_t channel,
                             uint64_t local_offset) = 0;

  // 只把传输所需参数传给库，缓冲池规模由网关单独管理。
  struct Params {
    // 创建服务所用的 RDMA 地址字符串。
    std::string rdma_ip;
    // 传给库构造函数的端口号。
    unsigned short rdma_port = 0;
    // 设置库的动态连接发起端数量。
    int num_dcis = 0;
    // 在服务构造成功后转换为库的遥测位图。
    std::string log_level; // off, error, info, debug
  };

  // Construct the transport. Returns nullptr and sets 'err' (negative errno)
  // on failure, including an absent or incompatible library.
  // The caller must check is_connected() before using the transport.
  // 创建失败通过输出参数传回负错误码，成功则转移传输对象所有权。
  static std::unique_ptr<RGWCuObjTransport> create(
      const DoutPrefixProvider* dpp, const Params& params, int& err);
};

// 进程共享传输实例和已注册内存，工作线程分别缓存通道号。
class RGWCuObjServer : public DoutPrefixProvider {
public:
  // 每个池项描述一整块可独占借用的注册内存。
  struct RDMABufEntry {
    // 网关拷贝对象数据时使用的主机地址。
    void* ptr = nullptr;
    // 缓冲区容量以字节计，与实际传输长度分开。
    size_t size = 0;
    // 传输调用使用注册句柄定位本地内存。
    struct rdma_buffer* handle = nullptr;
    // 只有原子地从空闲改为占用的请求才能使用该项。
    std::atomic<bool> in_use{false};
  };

  // 析构时先拆除缓冲池，再释放传输对象。
  ~RGWCuObjServer() override;

  std::ostream& gen_prefix(std::ostream& out) const override {
    return out << "rgw_cuobj: ";
  }
  CephContext* get_cct() const override { return m_cct; }
  unsigned get_subsys() const override { return ceph_subsys_rgw; }

  // 启动阶段初始化单例，失败后可再次尝试。
  static int init(CephContext* cct);
  // 停止使用缓冲区后由进程关闭路径销毁单例。
  static void shutdown();
  // 返回借用指针，未启用或初始化失败时为空。
  static RGWCuObjServer* get_instance();

  // True when RDMA transfers can be served: the transport was created and
  // the server is connected. S3 requests carrying an RDMA token fail with
  // 500 when this is false.
  // 带 RDMA 令牌的请求先核实单例存在且传输已连接。
  static bool available() {
    auto* server = get_instance();
    return server && server->is_available();
  }

  // 已持有实例时查询底层当前连接状态。
  bool is_available() const;

  // 同一线程可跨分块复用已领取的通道。
  uint16_t get_channel_id();
  // 仅归还调用线程缓存的通道。
  void release_channel_id();

  // 非阻塞地借用一个至少容纳指定字节数的池项。
  RDMABufEntry* acquire_buffer(size_t needed_size);
  // 使用结束后归还整块内存，注册关系保留到关闭。
  void release_buffer(RDMABufEntry* buf);

  // 从描述符第二段提取十六进制长度，解析失败返回零。
  static size_t parse_rdma_descriptor_size(const std::string& rdma_descr);

  // 上传时从客户端指定偏移读入池项起点，调用方检查是否足量。
  ssize_t rdma_read_from_client(const std::string& key,
                                RDMABufEntry* buf,
                                uint64_t remote_offset,
                                size_t size,
                                const std::string& rdma_descr);

  // 下载时从池项起点写向客户端偏移，短写由调用方判错。
  ssize_t rdma_write_to_client(const std::string& key,
                               RDMABufEntry* buf,
                               uint64_t remote_offset,
                               size_t size,
                               const std::string& rdma_descr);

private:
  friend class RGWCuObjServerTest;

  // 限制实例创建入口，统一由静态初始化函数管理。
  RGWCuObjServer() = default;

  // 连接建立后逐块分配并注册主机内存。
  int do_init(CephContext* cct);
  // 清理完整池或初始化失败时的部分池。
  void do_shutdown();

  // 独占传输对象，注销缓冲区期间仍须保持有效。
  std::unique_ptr<RGWCuObjTransport> m_server;
  // 记录数组槽位数，包含初始化尚未完成的槽位。
  size_t m_buf_count = 0;
  // 持有地址稳定的槽位数组，借用者只得到元素指针。
  std::unique_ptr<RDMABufEntry[]> m_buffer_pool;
  // 借用网关上下文以读取配置和提供日志环境。
  CephContext* m_cct = nullptr;

  // 单例拥有服务实例，请求不延长其寿命。
  static std::unique_ptr<RGWCuObjServer> s_instance;
  // 通道号按线程缓存，不随请求对象迁移。
  static thread_local uint16_t tls_channel_id;
  // 另设有效位，避免将编号零误作未分配。
  static thread_local bool tls_channel_valid;
};
