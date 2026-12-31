// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_cuobj.h"

#include <algorithm>
#include <cstdlib>
#include <optional>

#include "common/ceph_context.h"
#include "common/config.h"
#include "common/dout_fmt.h"
#include "common/strtol.h"
#include "include/random.h"

// 应用启动和退出路径分别建立和销毁这一进程级实例。
std::unique_ptr<RGWCuObjServer> RGWCuObjServer::s_instance;
// 每个线程独立记录编号和有效性，初始零值尚未向库申请。
thread_local uint16_t RGWCuObjServer::tls_channel_id = 0;
thread_local bool RGWCuObjServer::tls_channel_valid = false;

// 单次库调用最多传输一吉字节，整笔请求仍需能放进一个池项。
static constexpr size_t MAX_RDMA_OP_SIZE = 1ULL << 30; // 1 GiB per cuObj API

// 单例被重置时统一撤销已建立的注册关系。
RGWCuObjServer::~RGWCuObjServer()
{
  do_shutdown();
}

// 应用启动时建立可选的 RDMA 服务，负值交给启动方处理。
int RGWCuObjServer::init(CephContext* cct)
{
  // 已有实例时不重新读取配置或分配缓冲池。
  if (s_instance) {
    return 0;
  }
  // 先让单例接管新实例，以便失败时通过析构统一清理。
  s_instance.reset(new RGWCuObjServer());
  int r = s_instance->do_init(cct);
  // 初始化失败后移除实例，后续可用性查询将返回假。
  if (r < 0) {
    s_instance.reset();
  }
  return r;
}

// 关闭路径通过释放唯一所有者触发资源清理。
void RGWCuObjServer::shutdown()
{
  s_instance.reset();
}

// 请求只借用当前实例，取指针本身不检查连接。
RGWCuObjServer* RGWCuObjServer::get_instance()
{
  return s_instance.get();
}

// 先建立传输，再为每个池项分配并注册固定容量的内存。
int RGWCuObjServer::do_init(CephContext* cct)
{
  // 保存上下文供初始化及后续服务调用使用。
  m_cct = cct;

  auto rdma_ip = cct->_conf.get_val<std::string>("rgw_cuobj_rdma_ip");
  // 缺少 RDMA 地址时无法构造监听参数。
  if (rdma_ip.empty()) {
    ldpp_dout_fmt(this, -1, "ERROR: rgw_cuobj_rdma_ip not configured");
    return -EINVAL;
  }

  // 配置中的端口和发起端数量需适配库接口的整数宽度。
  auto rdma_port = static_cast<unsigned short>(cct->_conf.get_val<uint64_t>("rgw_cuobj_rdma_port"));
  auto num_dcis = static_cast<int>(cct->_conf.get_val<uint64_t>("rgw_cuobj_num_dcis"));
  // 分开读取每块容量的字节数和池项总数。
  auto buf_size = static_cast<size_t>(cct->_conf.get_val<Option::size_t>("rgw_cuobj_buffer_size"));
  auto buf_count = static_cast<size_t>(cct->_conf.get_val<uint64_t>("rgw_cuobj_buffer_count"));

  // 将地址、端口和通道配置交给运行时传输适配层。
  RGWCuObjTransport::Params params;
  params.rdma_ip = rdma_ip;
  params.rdma_port = rdma_port;
  params.num_dcis = num_dcis;
  params.log_level = cct->_conf.get_val<std::string>("rgw_cuobj_log_level");

  ldpp_dout_fmt(this, 1,
                "initializing cuObjServer on {}:{} dcis={} bufs={}x{}",
                rdma_ip, rdma_port, num_dcis, buf_count, buf_size);

  int err = 0;
  // 返回指针表示库对象是否建成，具体失败原因由 err 带回。
  m_server = RGWCuObjTransport::create(this, params, err);
  // 装载或构造失败时尚未分配池项，直接传递错误。
  if (!m_server) {
    return err;
  }
  ldpp_dout_fmt(this, 1, "telemetry log level={}", params.log_level);

  // 即使成功构造库对象也可能没有建立连接。
  if (!m_server->is_connected()) {
    ldpp_dout_fmt(this, -1, "ERROR: cuObjServer failed to connect");
    // 丢弃未连接的传输对象，向初始化方报告连接被拒绝。
    m_server.reset();
    return -ECONNREFUSED;
  }

  // 记录整个数组大小，清理时可遍历尚未填充的默认槽位。
  m_buf_count = buf_count;
  m_buffer_pool = std::make_unique<RDMABufEntry[]>(buf_count);
  // 逐槽完成分配和注册，全部成功才向启动方返回成功。
  for (size_t i = 0; i < buf_count; i++) {
    auto& entry = m_buffer_pool[i];
    // 先取得网关能够直接访问的主机内存。
    entry.ptr = m_server->alloc_host_buffer(buf_size);
    // 分配失败时此前槽位可能已有有效注册句柄。
    if (!entry.ptr) {
      ldpp_dout_fmt(this, -1, "ERROR: allocHostBuffer failed for buffer {}", i);
      // 回收先前各项后以内存不足结束。
      do_shutdown();
      return -ENOMEM;
    }
    // 记录可供借用的容量，再按相同范围注册。
    entry.size = buf_size;
    entry.handle = m_server->register_buffer(entry.ptr, buf_size);
    // 注册失败时本项只有主机指针，无需注销。
    if (!entry.handle) {
      ldpp_dout_fmt(this, -1, "ERROR: registerBuffer failed for buffer {}", i);
      // 先释放当前块并清空指针，防止后续全池清理重复释放。
      free(entry.ptr);
      entry.ptr = nullptr;
      // 撤销其余注册并将注册失败归为输入输出错误。
      do_shutdown();
      return -EIO;
    }
    // 初始化阶段尚未借出该项，设置初始空闲状态即可。
    entry.in_use.store(false, std::memory_order_relaxed);
  }

  ldpp_dout_fmt(this, 1, "initialized with {} RDMA buffers of {} bytes",
                buf_count, buf_size);
  return 0;
}

// 关闭时调用方应已停止使用池项，此处不等待占用位清零。
void RGWCuObjServer::do_shutdown()
{
  ldpp_dout_fmt(this, 1, "shutting down cuObjServer");
  // 遍历整个池，依据每项实际取得的资源处理部分初始化。
  for (size_t i = 0; i < m_buf_count; i++) {
    auto& entry = m_buffer_pool[i];
    // 只有成功注册且传输对象仍在时才能向库注销。
    if (entry.handle && m_server) {
      // 先停止库对该地址的注册，再释放底层主机内存。
      m_server->deregister_buffer(entry.handle);
      entry.handle = nullptr;
    }
    // 分配与注册可能只有前者成功，因此单独判断指针。
    if (entry.ptr) {
      free(entry.ptr);
      entry.ptr = nullptr;
    }
  }
  // 释放槽位并清零计数，使失败路径随后析构时无需再次遍历。
  m_buffer_pool.reset();
  m_buf_count = 0;
  // 所有注销完成后才销毁库服务。
  m_server.reset();
}

// 服务存在且库报告已连接时才接受传输。
bool RGWCuObjServer::is_available() const
{
  return m_server && m_server->is_connected();
}

// descriptor format: "addr:size:rkey:reserved:qp_num:lid:gid"
// all fields hex-encoded, colon-separated
// 上传路径从描述符解析整笔请求所需的缓冲区字节数。
size_t RGWCuObjServer::parse_rdma_descriptor_size(const std::string& rdma_descr)
{
  const DoutPrefix dpp(g_ceph_context, ceph_subsys_rgw, "rgw_cuobj: ");
  ldpp_dout_fmt(&dpp, 21, "parsing RDMA descriptor: {}", rdma_descr);
  // 跳过远端地址字段，定位长度字段的起点。
  auto first_colon = rdma_descr.find(':');
  // 分隔符缺失时用零通知上传路径拒绝描述符。
  if (first_colon == std::string::npos) {
    ldpp_dout_fmt(&dpp, -1, "ERROR: failed to parse RDMA descriptor: no colon found");
    return 0;
  }
  // 还需找到长度与后续字段之间的边界。
  auto second_colon = rdma_descr.find(':', first_colon + 1);
  if (second_colon == std::string::npos) {
    ldpp_dout_fmt(&dpp, -1,
                  "ERROR: failed to parse RDMA descriptor: second colon not found");
    return 0;
  }
  // 只截取两个冒号之间的内容，其余字段交给库。
  auto size_str = rdma_descr.substr(first_colon + 1, second_colon - first_colon - 1);
  ldpp_dout_fmt(&dpp, 21, "parsed size from RDMA descriptor: {}", size_str);
  // 十六进制转换失败与零长度都由上传方按无效参数处理。
  return ceph::parse<size_t>(size_str, 16).value_or(0);
}

// 单独解析远端基址，用可选值保留地址零与解析失败的区别。
static std::optional<uint64_t> parse_rdma_descriptor_addr(const std::string& rdma_descr)
{
  const DoutPrefix dpp(g_ceph_context, ceph_subsys_rgw, "rgw_cuobj: ");
  ldpp_dout_fmt(&dpp, 21, "parsing RDMA descriptor for address: {}", rdma_descr);
  auto first_colon = rdma_descr.find(':');
  // 缺少首个分隔符时无法确定地址边界。
  if (first_colon == std::string::npos) {
    ldpp_dout_fmt(&dpp, -1,
                  "ERROR: failed to parse RDMA descriptor for address: no colon found");
    return std::nullopt;
  }
  ldpp_dout_fmt(&dpp, 21, "parsed address from RDMA descriptor: {}",
                rdma_descr.substr(0, first_colon));
  // 按十六进制解析首段，不在此处解释注册密钥等后续字段。
  return ceph::parse<uint64_t>(rdma_descr.substr(0, first_colon), 16);
}

// 按工作线程惰性取得传输通道。
uint16_t RGWCuObjServer::get_channel_id()
{
  // 仅首次使用或主动归还后才需再向库申请。
  if (!tls_channel_valid) {
    tls_channel_id = m_server->allocate_channel_id();
    // 缓存有效性独立于库返回的编号。
    tls_channel_valid = true;
  }
  ldpp_dout_fmt(this, 21, "allocated channel ID {}", tls_channel_id);
  return tls_channel_id;
}

// 将当前线程的通道交还给服务，其他线程的缓存不受影响。
void RGWCuObjServer::release_channel_id()
{
  // 未申请或已经归还时跳过库调用。
  if (tls_channel_valid) {
    ldpp_dout_fmt(this, 21, "releasing channel ID {}", tls_channel_id);
    m_server->free_channel_id(tls_channel_id);
    // 下次传输需要重新领取通道。
    tls_channel_valid = false;
  }
}

// 从随机起点最多扫描一圈，不排队等待其他请求释放。
RGWCuObjServer::RDMABufEntry* RGWCuObjServer::acquire_buffer(size_t needed_size)
{
  ldpp_dout_fmt(this, 21, "acquiring RDMA buffer for size {}", needed_size);
  // Spread concurrent scans across the pool using a per-thread random engine.
  // 空池跳过随机取值，后面的循环也不会访问数组。
  size_t index = m_buf_count
      ? ceph::util::generate_random_number(m_buf_count - 1) : 0;
  // 每轮尝试一个槽位，扫描次数受池大小限制。
  for (size_t i = 0; i < m_buf_count; i++) {
    auto& entry = m_buffer_pool[index];
    // Avoid an atomic read-modify-write on entries that are already busy.
    // 容量不足或已被占用时直接换槽，初读空闲仍可能被抢先。
    if (entry.size >= needed_size &&
        !entry.in_use.load(std::memory_order_relaxed)) {
      bool expected = false;
      // 只有原子抢占成功者可用该块，获取操作与上一使用者的释放配对。
      if (entry.in_use.compare_exchange_strong(expected, true,
                                               std::memory_order_acquire)) {
        return &entry;
      }
    }
    // 到达数组末尾后回绕，继续检查随机起点前的槽位。
    if (++index == m_buf_count) {
      index = 0;
    }
  }
  ldpp_dout_fmt(this, -1, "ERROR: no available RDMA buffer for size {}", needed_size);
  // 无合适空闲块时返回空指针，上传操作据此报告服务不可用。
  return nullptr;
}

// 使用者结束对数据的访问后归还池项，保留注册句柄。
void RGWCuObjServer::release_buffer(RDMABufEntry* buf)
{
  ldpp_dout_fmt(this, 21, "releasing RDMA buffer");
  // 空指针无需归还。
  if (buf) {
    // 发布空闲状态，使下一位成功取得该项的线程可复用内存。
    buf->in_use.store(false, std::memory_order_release);
  }
}

// 服务端通过 RDMA 读取客户端的上传数据，返回值只表示传输进度。
ssize_t RGWCuObjServer::rdma_read_from_client(
    const std::string& key,
    RDMABufEntry* buf,
    uint64_t remote_offset,
    size_t size,
    const std::string& rdma_descr)
{
  // 先解析客户端基址，避免地址无效时分配通道。
  auto addr = parse_rdma_descriptor_addr(rdma_descr);
  // 无法解析时由上传操作释放已借用的池项。
  if (!addr) {
    return -EINVAL;
  }
  // 为本次调用的所有分块复用同一个线程通道。
  uint16_t channel = get_channel_id();
  // 远端从指定字节偏移开始，本地始终从池项开头填充。
  uint64_t client_addr = *addr + remote_offset;
  size_t total_read = 0;

  ldpp_dout_fmt(this, 21,
                "put_object key={} size={} client_addr={} channel={} "
                "buf_ptr={} buf_size={} descr={}",
                key, size, client_addr, channel, buf->ptr, buf->size, rdma_descr);

  // 每次按已读字节数同步推进两端位置。
  while (total_read < size) {
    // 剩余数据不足一次上限时只读尾段。
    size_t chunk = std::min(size - total_read, MAX_RDMA_OP_SIZE);
    int wc_status = 0; // ibv_wc_status, 0 == IBV_WC_SUCCESS
    // 库按对象操作命名，上传对应从客户端读取的 PUT。
    ssize_t ret = m_server->put_object(
        key, buf->handle, client_addr + total_read,
        chunk, rdma_descr, channel, total_read, &wc_status);
    // 任一段失败都直接返回负值，先前成功的部分不会作为完整上传交付。
    if (ret < 0) {
      ldpp_dout_fmt(this, -1,
                    "ERROR: put_object failed: ret={} wc_status={} chunk={} "
                    "local_offset={} remote_addr={}",
                    ret, wc_status, chunk, total_read,
                    client_addr + total_read);
      return ret;
    }
    // 只累计库实际读入的字节数。
    total_read += ret;
    // 短读包括零进展，停止分块并由上层核对期望总长。
    if (static_cast<size_t>(ret) < chunk) {
      break;
    }
  }

  ldpp_dout_fmt(this, 20, "RDMA read {} bytes for key={}", total_read, key);
  return static_cast<ssize_t>(total_read);
}

// 下载时将已填好的注册内存同步写到客户端。
ssize_t RGWCuObjServer::rdma_write_to_client(
    const std::string& key,
    RDMABufEntry* buf,
    uint64_t remote_offset,
    size_t size,
    const std::string& rdma_descr)
{
  // 从描述符提取目标基址，失败时不发起写入。
  auto addr = parse_rdma_descriptor_addr(rdma_descr);
  if (!addr) {
    return -EINVAL;
  }
  // 一次下载的各段共享当前线程的通道。
  uint16_t channel = get_channel_id();
  // 远端偏移相对客户端基址，本地偏移从零开始累计。
  uint64_t client_addr = *addr + remote_offset;
  size_t total_written = 0;

  ldpp_dout_fmt(this, 21,
                "get_object key={} size={} client_addr={} channel={} "
                "buf_ptr={} buf_size={} descr={}",
                key, size, client_addr, channel, buf->ptr, buf->size, rdma_descr);
  // 继续写出本地尚未发送的部分。
  while (total_written < size) {
    // 单段取剩余字节数和库上限中的较小值。
    size_t chunk = std::min(size - total_written, MAX_RDMA_OP_SIZE);
    // 下载对应库的 GET，远端绝对地址和本地偏移同步前移。
    ssize_t ret = m_server->get_object(
        key, buf->handle, client_addr + total_written,
        chunk, rdma_descr, channel, total_written);
    // 后续段失败时直接传回错误，已写入客户端的部分不会回滚。
    if (ret < 0) {
      ldpp_dout_fmt(this, -1,
                    "ERROR: get_object failed: ret={} chunk={} "
                    "local_offset={} remote_addr={}",
                    ret, chunk, total_written, client_addr + total_written);
      return ret;
    }
    // 以实际写入数累计下载进度。
    total_written += ret;
    // 短写时返回累计值，S3 响应路径会核对长度再决定能否回成功。
    if (static_cast<size_t>(ret) < chunk) {
      break;
    }
  }

  ldpp_dout_fmt(this, 20, "RDMA wrote {} bytes for key={}", total_written, key);
  return static_cast<ssize_t>(total_written);
}
