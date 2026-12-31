// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

// Runtime binding to NVIDIA's libcuobjserver. No NVIDIA header is included:
// the library is opened with dlopen() and the C++ entry points of the public
// cuObjServer / cuObjRDMATunable classes are resolved by their Itanium-ABI
// mangled names. Both classes are pimpl wrappers around one pointer and have
// no virtual functions, so a block of suitably aligned storage can stand in for
// an instance as long as it is at least sizeof(Impl*) bytes (the storage
// below is generously oversized).
//
// This must be kept in sync with cuobjserver.h of the supported library
// release (major version 2). A library whose symbols do not match is rejected
// at load time, never half-used.

#include "rgw_cuobj.h"

#include <dlfcn.h>

#include <cerrno>
#include <exception>
#include <iostream>

#include "common/dout_fmt.h"

namespace {

// The runtime package provides this SONAME; the unversioned .so needs the SDK.
// 运行时按主版本二装载，具体接口还需逐个检查符号。
constexpr char cuobj_library[] = "libcuobjserver.so.2";

// Values copied from the cuObject headers (cuobjserver.h / cuobjtelem.h).
// 服务构造使用库约定的动态连接协议编号。
constexpr unsigned CUOBJ_PROTO_RDMA_DC_V1 = 1001;
constexpr unsigned CUOBJ_LOG_PATH_INFO = 0x0001;
constexpr unsigned CUOBJ_LOG_PATH_DEBUG = 0x0002;
constexpr unsigned CUOBJ_LOG_PATH_ERROR = 0x0004;

// Oversized, aligned stand-in for a library-owned pimpl object.
// 为库在指定地址构造对象提供对齐空间，实际布局依赖库的二进制接口。
struct alignas(16) ObjectStorage {
  // 这里只保存对象本体的原始存储，成员由库构造和析构。
  unsigned char bytes[64];
};

unsigned telem_flags(const std::string& level)
{
  if (level == "debug") {
    return CUOBJ_LOG_PATH_ERROR | CUOBJ_LOG_PATH_INFO | CUOBJ_LOG_PATH_DEBUG;
  }
  if (level == "info") {
    return CUOBJ_LOG_PATH_ERROR | CUOBJ_LOG_PATH_INFO;
  }
  if (level == "off") {
    return 0;
  }
  return CUOBJ_LOG_PATH_ERROR;
}

// Mangled names of the cuObject server 2.x entry points we use.
// 非静态成员入口显式接收对象地址，调参对象和服务对象各自配对构造与析构。
using tunable_ctor_fn = void (*)(void*);
using tunable_dtor_fn = void (*)(void*);
// 调参入口将发起端数量写入临时配置对象。
using tunable_set_dcis_fn = void (*)(void*, int);
// 服务构造入口依次接收存储地址、网络参数、协议和调参对象地址。
using server_ctor_fn = void (*)(void*, const char*, unsigned short, unsigned,
                                const void*);
using server_dtor_fn = void (*)(void*);
// 连接查询独立于构造结果。
using is_connected_fn = bool (*)(void*);
// 主机内存分配按字节计，注册后改用不透明句柄引用。
using alloc_host_fn = void* (*)(void*, size_t);
using register_fn = rdma_buffer* (*)(void*, void*, size_t);
using deregister_fn = void (*)(void*, rdma_buffer*);
// 通道分配和释放沿用库的十六位编号。
using alloc_channel_fn = uint16_t (*)(void*);
using free_channel_fn = void (*)(void*, uint16_t);
// 上传与下载共用参数布局，分别传远端地址、本地偏移及可选完成状态。
using transfer_fn = ssize_t (*)(void*, const std::string&, rdma_buffer*,
                                uint64_t, size_t, const std::string&, uint16_t,
                                uint64_t, int*, void*);
using setup_telemetry_fn = void (*)(bool, std::ostream*);
using set_telem_flags_fn = void (*)(unsigned, unsigned);

// 每个传输实例保存解析后的入口表，全部必需符号就绪后才调用。
struct Symbols {
  // 在临时存储上建立库的调参对象。
  tunable_ctor_fn tunable_ctor = nullptr;
  // 服务构造结束后释放调参对象内部资源。
  tunable_dtor_fn tunable_dtor = nullptr;
  // 设置即将创建的服务使用的发起端数量。
  tunable_set_dcis_fn tunable_set_dcis = nullptr;
  // 在传输实例持有的存储上构造服务。
  server_ctor_fn server_ctor = nullptr;
  // 仅对构造完成的服务调用此析构入口。
  server_dtor_fn server_dtor = nullptr;
  // 供启动和请求阶段查询实际连接状态。
  is_connected_fn is_connected = nullptr;
  // 分配供网关读写的主机缓冲区。
  alloc_host_fn alloc_host = nullptr;
  // 为主机地址范围取得传输句柄。
  register_fn register_buffer = nullptr;
  // 释放内存前通过该入口注销句柄。
  deregister_fn deregister_buffer = nullptr;
  // 首次使用通道时向库取得编号。
  alloc_channel_fn alloc_channel = nullptr;
  // 归还已分配的通道号。
  free_channel_fn free_channel = nullptr;
  // 上传从客户端读取到注册内存。
  transfer_fn handle_put = nullptr;
  // 下载从注册内存写回客户端。
  transfer_fn handle_get = nullptr;
  setup_telemetry_fn setup_telemetry = nullptr;
  set_telem_flags_fn set_telem_flags = nullptr;

  // Returns the name of the first symbol that is missing, or nullptr.
  // 返回首个无法解析的符号名，空指针表示整表已绑定。
  const char* load(void* lib) {
    const char* missing = nullptr;
    // 按目标槽位声明的函数指针类型转换动态查找结果。
    auto bind = [&](auto& fn, const char* name) {
      // 首次失败后跳过后续查找，保留最先缺失的名称。
      if (missing) {
        return;
      }
      // 在本次打开的库中查找精确的 C++ 修饰名。
      fn = reinterpret_cast<std::remove_reference_t<decltype(fn)>>(
          dlsym(lib, name));
      // 空入口意味着当前库不能提供完整接口。
      if (!fn) {
        missing = name;
      }
    };
    // 先绑定构造服务所需的调参对象生命周期和设置入口。
    bind(tunable_ctor, "_ZN16cuObjRDMATunableC1Ev");
    bind(tunable_dtor, "_ZN16cuObjRDMATunableD1Ev");
    bind(tunable_set_dcis, "_ZN16cuObjRDMATunable10setNumDcisEi");
    // 服务的创建、销毁与连通性检查均为必需入口。
    bind(server_ctor, "_ZN11cuObjServerC1EPKctjRK16cuObjRDMATunable");
    bind(server_dtor, "_ZN11cuObjServerD1Ev");
    bind(is_connected, "_ZN11cuObjServer11isConnectedEv");
    // 分配、注册和注销必须成套可用才能管理缓冲池。
    bind(alloc_host, "_ZN11cuObjServer15allocHostBufferEm");
    bind(register_buffer, "_ZN11cuObjServer14registerBufferEPvm");
    bind(deregister_buffer, "_ZN11cuObjServer16deRegisterBufferEP11rdma_buffer");
    // 绑定成对的通道申请与归还入口。
    bind(alloc_channel, "_ZN11cuObjServer17allocateChannelIdEv");
    bind(free_channel, "_ZN11cuObjServer13freeChannelIdEt");
    // 两个传输符号还依赖字符串类型等参数的二进制表示。
    bind(handle_put,
         "_ZN11cuObjServer15handlePutObjectERKNSt7__cxx1112basic_stringIcSt11"
         "char_traitsIcESaIcEEEP11rdma_buffermmS7_tmP13ibv_wc_statusPv");
    bind(handle_get,
         "_ZN11cuObjServer15handleGetObjectERKNSt7__cxx1112basic_stringIcSt11"
         "char_traitsIcESaIcEEEP11rdma_buffermmS7_tmP13ibv_wc_statusPv");
    bind(setup_telemetry, "_ZN11cuObjServer14setupTelemetryEbPSo");
    bind(set_telem_flags, "_ZN11cuObjServer13setTelemFlagsEjj");
    // 调用者据此决定是否允许进入对象构造阶段。
    return missing;
  }
};

// 适配器把网关的虚函数调用转发到同一块库对象存储。
class DlTransport final : public RGWCuObjTransport {
public:
  // 保存本实例要调用的库入口。
  Symbols sym;
  // 服务对象存储随适配器存活，所有成员调用使用同一地址。
  ObjectStorage storage{};
  // 区分仅有存储和已完成构造，避免异常路径误析构。
  bool constructed = false;

  // 只销毁实例，进程级库状态继续存活。
  ~DlTransport() override {
    // 符号缺失或构造抛出异常时跳过服务析构。
    if (constructed) {
      sym.server_dtor(&storage);
    }
    // The library is intentionally never dlclose()d: it owns process-wide
    // telemetry state and may have started threads.
  }

  // 转发实时连接查询，不缓存启动时的结果。
  bool is_connected() override { return sym.is_connected(&storage); }
  // 将请求的字节容量原样传给库分配器。
  void* alloc_host_buffer(size_t size) override {
    return sym.alloc_host(&storage, size);
  }
  // 把主机地址和容量转换为库管理的注册句柄。
  rdma_buffer* register_buffer(void* ptr, size_t size) override {
    return sym.register_buffer(&storage, ptr, size);
  }
  // 注销句柄并保留主机内存供上层随后释放。
  void deregister_buffer(rdma_buffer* handle) override {
    sym.deregister_buffer(&storage, handle);
  }
  // 通道编号由当前库实例分配。
  uint16_t allocate_channel_id() override { return sym.alloc_channel(&storage); }
  // 通过同一服务实例归还通道。
  void free_channel_id(uint16_t channel) override {
    sym.free_channel(&storage, channel);
  }
  // 上传调用保留完成状态输出，字节数或错误码直接交回分块循环。
  ssize_t put_object(const std::string& key, rdma_buffer* handle,
                     uint64_t remote_addr, size_t size,
                     const std::string& rdma_descr, uint16_t channel,
                     uint64_t local_offset, int* wc_status) override {
    // 远端传入绝对地址，本地传入相对注册区起点的偏移。
    return sym.handle_put(&storage, key, handle, remote_addr, size, rdma_descr,
                          channel, local_offset, wc_status, nullptr);
  }
  // 下载仅使用库返回的传输长度或错误。
  ssize_t get_object(const std::string& key, rdma_buffer* handle,
                     uint64_t remote_addr, size_t size,
                     const std::string& rdma_descr, uint16_t channel,
                     uint64_t local_offset) override {
    // 末尾两个可选指针均留空，下载不另取完成状态。
    return sym.handle_get(&storage, key, handle, remote_addr, size, rdma_descr,
                          channel, local_offset, nullptr, nullptr);
  }
};

} // anonymous namespace

// 先验证库入口，再构造服务，成功后仍由上层检查连接。
std::unique_ptr<RGWCuObjTransport> RGWCuObjTransport::create(
    const DoutPrefixProvider* dpp, const Params& params, int& err)
{
  ldpp_dout_fmt(dpp, 1, "loading cuObject library {} through the ABI shim",
                cuobj_library);
  // 立即解析依赖，并限制所载符号在本次装载范围内可见。
  void* lib = dlopen(cuobj_library, RTLD_NOW | RTLD_LOCAL);
  // 打开失败统一以找不到库返回，详细原因留在装载器日志中。
  if (!lib) {
    ldpp_dout_fmt(dpp, -1,
                  "ERROR: cannot load cuObject library {}: {} "
                  "(S3 RDMA requests will fail)",
                  cuobj_library, dlerror());
    err = -ENOENT;
    return nullptr;
  }

  // 先建立尚未构造库服务的适配器，失败时由唯一指针回收。
  auto transport = std::make_unique<DlTransport>();
  // 缺少任一必需符号时拒绝使用部分绑定的入口表。
  if (const char* missing = transport->sym.load(lib)) {
    ldpp_dout_fmt(dpp, -1,
                  "ERROR: cuObject library {} lacks symbol {}: unsupported "
                  "library version",
                  cuobj_library, missing);
    // 将接口不匹配与无法打开库区分开来。
    err = -ENOSYS;
    return nullptr;
  }

  // 调参对象只需存活到服务构造结束。
  ObjectStorage tunable{};
  // 先在栈上预留的空间中调用库构造函数。
  transport->sym.tunable_ctor(&tunable);
  // 在服务读取调参对象之前写入配置的发起端数量。
  transport->sym.tunable_set_dcis(&tunable, params.num_dcis);
  try {
    // 将网络参数和固定协议号连同临时配置交给库。
    transport->sym.server_ctor(&transport->storage, params.rdma_ip.c_str(),
                               params.rdma_port, CUOBJ_PROTO_RDMA_DC_V1,
                               &tunable);
    // 只有构造正常返回才允许适配器析构服务。
    transport->constructed = true;
  // 此处捕获服务构造期间的标准异常，调参调用位于保护范围之外。
  } catch (const std::exception& e) {
    ldpp_dout_fmt(dpp, -1, "ERROR: cuObjServer construction failed: {}",
                  e.what());
    // 临时存储没有库对象的自动析构语义，异常路径也需显式释放。
    transport->sym.tunable_dtor(&tunable);
    // 将构造异常转换为上层使用的负错误码。
    err = -EIO;
    return nullptr;
  }
  // 正常路径同样在构造结束后销毁临时配置。
  transport->sym.tunable_dtor(&tunable);

  transport->sym.setup_telemetry(false, &std::cerr);
  // The second argument selects which ops emit telemetry spans; leave it at 0.
  transport->sym.set_telem_flags(telem_flags(params.log_level), 0);

  // 交出适配器所有权，清除输出错误码。
  err = 0;
  return transport;
}
