//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <strings.h>
#include <stdexcept>

#include <fcntl.h>
#include <seastar/coroutine/parallel_for_each.hh>

#include "crimson/common/log.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/errorator-utils.h"

#include "include/buffer.h"
#include "nvme_io_driver.h"
#include "crimson/os/seastore/logging.h"
#ifdef HAVE_CRIMSON_SPDK
#include "spdk_nvme_io_driver.h"
#endif

SET_SUBSYS(seastore_device);

namespace crimson::os::seastore::random_block_device::nvme {

/**
 * KernelNVMeIODriver
 *
 * Kernel/io_uring NVMe transport. The data path is plain dma_read/dma_write
 * against seastar::file handles (device for reads, io_device[stream] for
 * writes); the control plane uses NVME_IOCTL_* on those handles. The PI path
 * (nvme_read/nvme_write) submits passthrough commands carrying protection
 * information. This is the code that previously lived in NVMeBlockDevice,
 * decoupled from the RBM superblock: PI state and the formatted NVMe block size
 * are pushed in via set_protection_info().
 */
// 内核驱动分开持有读取及控制句柄和按流选择的写入句柄。
class KernelNVMeIODriver final : public NVMeIODriver {
  // 普通读取、丢弃和透传命令共用此文件。
  seastar::file device;
  // 普通写入按校正后的流下标选择文件。
  std::vector<seastar::file> io_device;
  // 打开阶段缓存识别结果，供设备层读取。
  caps_t caps;

  // 设备加载保护配置前默认走普通直接读写。
  bool pi_enabled = false;
  // 启用保护后用这个逻辑块字节数换算命令地址。
  uint32_t nvme_block_size = 0;
  // 命名空间识别时缓存，后续透传读写沿用。
  int namespace_id = 0;

  // 用于核对打开时的下标，当前循环没有递增此成员。
  uint32_t stream_index_to_open = WRITE_LIFE_NOT_SET;
  // 当前仅打开一个写句柄，非零提示会退回默认流。
  uint32_t stream_id_count = 1; // stream is disabled, defaultly.

  // 为普通写入单独打开与流数量对应的文件。
  open_ertr::future<> open_for_io(
    const std::string &in_path, seastar::open_flags mode)
  {
    // 先确定目标数组大小，再按位置依次填充句柄。
    io_device.resize(stream_id_count);
    for (auto &target_device : io_device) {
      // 每个写句柄都按主文件相同的路径和模式打开。
      auto file = co_await seastar::open_file_dma(in_path, mode);
      // 断言检查成员下标，实际赋值目标由范围循环选取。
      assert(io_device.size() > stream_index_to_open);
      target_device = std::move(file);
    }
  }

  // 通过主文件取得命名空间编号。
  nvme_command_ertr::future<int> get_nsid() {
    // 等待内核返回编号，后续识别命令需要指定它。
    auto ret = co_await device.ioctl(NVME_IOCTL_ID, nullptr
    ).handle_exception(
      [](auto e)->nvme_command_ertr::future<int> {
      LOG_PREFIX(KernelNVMeIODriver::get_nsid);
      ERROR("get_nsid: ioctl failed {}", e);
      // 查询异常转为输入输出错误，由识别调用方决定是否降级。
      return crimson::ct_error::input_output_error::make();
    });
    co_return ret;
  }

public:
  // 构造阶段尚未取得任何文件句柄。
  KernelNVMeIODriver() = default;

  // 返回本次打开后保存在驱动内的能力信息。
  const caps_t &get_caps() const final {
    return caps;
  }

  // 格式化命令复用已查询的命名空间号。
  int get_namespace_id() const final {
    return namespace_id;
  }

  // 同时保存保护模式和透传命令使用的块粒度。
  void set_protection_info(bool enabled, uint32_t block_size) final {
    pi_enabled = enabled;
    nvme_block_size = block_size;
  }

  // 依次建立主句柄、探测设备能力、确定容量并打开写句柄。
  open_ertr::future<seastar::stat_data> open(
    const std::string &in_path,
    seastar::open_flags mode) final
  {
    LOG_PREFIX(KernelNVMeIODriver::open);
    // 主文件打开后才能通过其发送识别命令。
    auto file = co_await seastar::open_file_dma(in_path, mode);
    device = std::move(file);
    // Get SSD's features from identify_controller and namespace command.
    // Do identify_controller first, and then identify_namespace.
    // 先探测控制器，缺少控制器信息时跳过命名空间探测。
    auto id_ctr_data = co_await identify_controller();
    std::optional<nvme_identify_namespace_data_t> id_ns_data;
    // 识别无结果仍可继续查询文件属性并打开普通读写路径。
    if (id_ctr_data) {
      // TODO: enable multi-stream if the nvme device supports
      caps.ctrl_identified = true;
      // 将协议中的零基原子写入单位还原为实际块数。
      caps.awupf = id_ctr_data->awupf + 1;
      // 取得命名空间信息，同时缓存后续命令用的编号。
      id_ns_data = co_await identify_namespace();
      // 只有返回识别页时才发布命名空间能力。
      if (id_ns_data) {
        caps.ns_identified = true;
        // 优选参数有效时保留其原始零基值，由设备层换算。
        if (id_ns_data->nsfeat.opterf == 1) {
          // NPWG and NPWA is 0'based value
          caps.opterf = true;
          caps.npwg = id_ns_data->npwg;
          caps.npwa = id_ns_data->npwa;
        }
      } else {
        DEBUG("identify_namespace failed.");
      }
    } else {
      DEBUG("identify_controller failed.");
    }

    // 获取目标文件属性，未识别命名空间时保留属性中的块大小。
    seastar::stat_data stat = co_await seastar::file_stat(
      in_path, seastar::follow_symlink::yes);
    // 设备容量以已打开句柄返回的字节数为准。
    stat.size = co_await device.size();
    // LBA format provides the LBA size (power of 2); fall back to the RBM
    // superblock size when identify is unavailable.
    // 有识别页时使用格式表第零项，未按当前格式下标选取。
    if (id_ns_data) {
      stat.block_size = (1 << (*id_ns_data).lbaf[0].lbads);
    }
    // 对外报告的块大小至少要容得下随机块超级块保留长度。
    if (stat.block_size < RBM_SUPERBLOCK_SIZE) {
      stat.block_size = RBM_SUPERBLOCK_SIZE;
    }

    // 等待写句柄也就绪后再交付设备属性。
    co_await open_for_io(in_path, mode);
    co_return stat;
  }

  // 依次关闭主文件和所有流的写文件。
  close_ertr::future<> close() final {
    LOG_PREFIX(KernelNVMeIODriver::close);
    DEBUG("close");
    // 将流下标恢复到默认值。
    stream_index_to_open = WRITE_LIFE_NOT_SET;
    // 主句柄关闭完成后才开始遍历写句柄。
    co_await device.close();
    // 逐个等待关闭，后续句柄不会在本循环中并发关闭。
    for (auto &target_device : io_device) {
      co_await target_device.close();
    }
  }

  // 读取控制器识别页，允许调用方在无结果时采用默认参数。
  seastar::future<std::optional<nvme_identify_controller_data_t>>
  identify_controller() final {
    // 命令清零后填写操作码，识别页留在协程帧中等待回填。
    nvme_admin_command_t admin_command{};
    nvme_identify_controller_data_t data;
    admin_command.common.opcode = nvme_admin_command_t::OPCODE_IDENTIFY;
    // 传入整页地址和字节长度。
    admin_command.common.addr = (uint64_t)&data;
    admin_command.common.data_len = sizeof(data);
    // 选择控制器信息而非某个命名空间。
    admin_command.identify.cns = nvme_identify_command_t::CNS_CONTROLLER;
    // 等待管理命令，把传输错误转换为负返回值。
    auto ret = co_await pass_admin(admin_command
    ).handle_error(crimson::ct_error::input_output_error::handle([] {
      return seastar::make_ready_future<int>(-1);
    }));
    // 这里仅将负值判为识别失败。
    if (ret < 0) {
      co_return std::nullopt;
    }
    co_return std::move(data);
  }

  // 先确定当前命名空间，再读取它的格式与性能字段。
  seastar::future<std::optional<nvme_identify_namespace_data_t>>
  identify_namespace() final {
    // 获取编号失败时用负值进入无结果分支。
    auto nsid = co_await get_nsid(
    ).handle_error(crimson::ct_error::input_output_error::handle([] {
      return seastar::make_ready_future<int>(-1);
    }));
    // 没有可用编号时跳过识别命令。
    if (nsid < 0) {
      co_return std::nullopt;
    }
    // 在识别页返回前已更新透传使用的编号。
    namespace_id = nsid;
    nvme_admin_command_t admin_command{};
    nvme_identify_namespace_data_t data;
    // 准备识别操作码和命名空间页接收缓冲。
    admin_command.common.opcode = nvme_admin_command_t::OPCODE_IDENTIFY;
    admin_command.common.addr = (uint64_t)&data;
    admin_command.common.data_len = sizeof(data);
    // 同时指定目标编号与命名空间选择值。
    admin_command.common.nsid = nsid;
    admin_command.identify.cns = nvme_identify_command_t::CNS_NAMESPACE;

    // 传输错误按负值处理，使打开流程可以继续。
    auto ret = co_await pass_admin(admin_command
    ).handle_error(crimson::ct_error::input_output_error::handle([] {
      return seastar::make_ready_future<int>(-1);
    }));
    // 只有负返回值在此转换为空结果。
    if (ret < 0) {
      co_return std::nullopt;
    }
    co_return std::move(data);
  }

  // 通过主文件提交管理命令并保留内核返回的状态码。
  nvme_command_ertr::future<int> pass_admin(
    nvme_admin_command_t &admin_cmd) final {
    // 等待控制接口完成，命令及其缓冲由调用方保持有效。
    auto ret = co_await device.ioctl(NVME_IOCTL_ADMIN_CMD, &admin_cmd
    ).handle_exception(
      [](auto e)->nvme_command_ertr::future<int> {
      LOG_PREFIX(KernelNVMeIODriver::pass_admin);
      ERROR("pass_admin: ioctl failed {}", e);
      // 将调用异常与正常返回的命令状态分开传递。
      return crimson::ct_error::input_output_error::make();
    });
    co_return ret;
  }

  // 将带保护字段的读写命令透传给内核。
  nvme_command_ertr::future<int> pass_through_io(
    nvme_io_command_t &io_cmd) final {
    // 等待数据命令结束后再把状态码交给读写路径。
    auto ret = co_await device.ioctl(NVME_IOCTL_IO_CMD, &io_cmd
    ).handle_exception(
      [](auto e)->nvme_command_ertr::future<int> {
      LOG_PREFIX(KernelNVMeIODriver::pass_through_io);
      ERROR("pass_through_io: ioctl failed {}", e);
      // 内核调用异常作为输入输出错误向上传播。
      return crimson::ct_error::input_output_error::make();
    });
    co_return ret;
  }

  // 把字节范围直接交给文件接口执行丢弃。
  discard_ertr::future<> discard(uint64_t offset, uint64_t len) final {
    co_return co_await device.discard(offset, len);
  }

  // ---- data path -------------------------------------------------------

  // 构造由设备处理保护信息的命名空间写命令。
  write_ertr::future<> nvme_write(
    uint64_t offset, size_t len, void *buffer_ptr) {
    // 清零未使用的命令位，指定写方向和目标编号。
    nvme_io_command_t cmd{};
    cmd.common.opcode = nvme_io_command_t::OPCODE_WRITE;
    cmd.common.nsid = namespace_id;
    // 通用头记录源缓冲的字节长度。
    cmd.common.data_len = len;
    // To perform checksum offload, we need to set PRACT to 1 and PRCHK to 4
    // according to NVMe spec.
    // 请求控制器处理保护信息并检查防护标签。
    cmd.rw.prinfo_pract = nvme_rw_command_t::PROTECT_INFORMATION_ACTION_ENABLE;
    cmd.rw.prinfo_prchk = nvme_rw_command_t::PROTECT_INFORMATION_CHECK_GUARD;
    // 透传使用源内存地址，等待期间不能释放缓冲。
    cmd.common.addr = (__u64)(uintptr_t)buffer_ptr;
    // 块大小必须已由设备层设置，移位换算依赖二的幂次粒度。
    ceph_assert(nvme_block_size > 0);
    auto lba_shift = ffsll(nvme_block_size) - 1;
    // 将字节偏移换成起始逻辑块号。
    cmd.rw.s_lba = offset >> lba_shift;
    // 长度须为正且按逻辑块对齐，命令块数按零基编码。
    cmd.rw.nlb = (len >> lba_shift) - 1;
    // 等待透传结束，调用异常经错误通道传播。
    auto ret = co_await pass_through_io(cmd);
    // 已返回的命令状态非零时直接终止进程。
    if (ret != 0) {
      LOG_PREFIX(KernelNVMeIODriver::nvme_write);
      ERROR("write nvm command with checksum offload fails : {}", ret);
      ceph_abort();
    }
  }

  // 保护读使用与保护写一致的逻辑块寻址方式。
  read_ertr::future<> nvme_read(
    uint64_t offset, size_t len, void *buffer_ptr) {
    nvme_io_command_t cmd{};
    // 指定读方向、目标命名空间及期望字节数。
    cmd.common.opcode = nvme_io_command_t::OPCODE_READ;
    cmd.common.nsid = namespace_id;
    cmd.common.data_len = len;
    // 请求控制器执行保护处理并核对防护标签。
    cmd.rw.prinfo_pract = nvme_rw_command_t::PROTECT_INFORMATION_ACTION_ENABLE;
    cmd.rw.prinfo_prchk = nvme_rw_command_t::PROTECT_INFORMATION_CHECK_GUARD;
    // 指向调用方的接收内存。
    cmd.common.addr = (__u64)(uintptr_t)buffer_ptr;
    // 由已配置的逻辑块大小计算地址换算所需的移位数。
    ceph_assert(nvme_block_size > 0);
    auto lba_shift = ffsll(nvme_block_size) - 1;
    // 将偏移转换为块号，将完整块数减一后放入命令。
    cmd.rw.s_lba = offset >> lba_shift;
    cmd.rw.nlb = (len >> lba_shift) - 1;
    // 等待读取与保护检查一起完成。
    auto ret = co_await pass_through_io(cmd);
    // 非零命令状态走终止路径，不在这里重试。
    if (ret != 0) {
      LOG_PREFIX(KernelNVMeIODriver::nvme_read);
      ERROR("read nvm command with checksum offload fails : {}", ret);
      ceph_abort();
    }
  }

  // 保护模式将分散读取拆成每个缓冲一条透传命令。
  read_ertr::future<> nvme_readv(
    uint64_t offset, std::vector<bufferptr> ptrs) {
    // 每项绑定独立的设备位置与接收缓冲。
    struct io_t {
      // 从设备起点算起的字节地址。
      uint64_t offset = 0;
      // 持有目标内存引用直到并发读取结束。
      bufferptr ptr;
    };
    std::vector<io_t> iov;
    // 累计前面各段占用的字节数。
    size_t off = 0;
    // 按向量原顺序确定每段位置，避免依赖异步完成顺序。
    for (auto &ptr : ptrs) {
      auto len = ptr.length();
      // 移动缓冲前已保存长度，可继续推进下一段位置。
      iov.emplace_back(offset + off, std::move(ptr));
      off += len;
    }
    // 延长整个请求数组的生命周期，覆盖所有透传命令。
    return seastar::do_with(
      std::move(iov),
      [this](auto &iov) {
      // 并发读取各段并汇总完成结果。
      return read_ertr::parallel_for_each(
        iov,
        [this](auto &io) {
        // 单个透传命令只接收当前段的目标指针和长度。
        return nvme_read(io.offset, io.ptr.length(), io.ptr.c_str());
      });
    });
  }

  // 单缓冲读按保护状态选择透传或普通文件路径。
  read_ertr::future<> read(
    device_id_t device_id,
    uint64_t offset,
    size_t len,
    bufferptr &bptr) final {
    LOG_PREFIX(KernelNVMeIODriver::read);
    DEBUG("block: read offset {} len {}", offset, len);
    // 空请求直接完成，避免构造块数减一的命令。
    if (len == 0) {
      co_return;
    }
    // 已启用保护时等透传完成后返回，避免重复读取。
    if (pi_enabled) {
      co_await nvme_read(offset, len, bptr.c_str());
      co_return;
    }
    // 普通读取直接填入调用方内存。
    auto ret = co_await device.dma_read(offset, bptr.c_str(), len
    ).handle_exception(
      [FNAME](auto e) -> read_ertr::future<size_t> {
      ERROR("read: dma_read got error{}", e);
      // 将文件读取异常转成设备输入输出错误。
      return crimson::ct_error::input_output_error::make();
    });
    // 文件操作正常结束仍须检查实际读取长度。
    if (ret != len) {
      ERROR("read: dma_read got error with not proper length");
      co_await read_ertr::future<>(
        crimson::ct_error::input_output_error::make());
    }
  }

  // 对同一个连续设备范围执行分散读取。
  read_ertr::future<> readv(
    device_id_t device_id,
    uint64_t offset,
    std::vector<bufferptr> ptrs) final {
    LOG_PREFIX(KernelNVMeIODriver::readv);
    DEBUG("block: read offset {}, {} buffers", offset, ptrs.size());
    // 空向量无需向内核提交请求。
    if (ptrs.size() == 0) {
      return read_ertr::now();
    }
    // 保护路径移交整组缓冲，按段构造命令。
    if (pi_enabled) {
      return nvme_readv(offset, std::move(ptrs));
    }
    std::vector<iovec> iov;
    size_t length = 0;
    // 普通路径累加总字节数并收集各目标的裸指针。
    for (auto &ptr : ptrs) {
      length += ptr.length();
      iov.emplace_back(ptr.c_str(), ptr.length());
    }
    // 只移交描述符，目标内存需要其他引用保持到完成。
    return device.dma_read(offset, std::move(iov)
    ).handle_exception(
      [FNAME](auto e) -> read_ertr::future<size_t> {
        ERROR("read: dma_read got error{}", e);
        // 文件接口异常在此转成读取错误。
        return crimson::ct_error::input_output_error::make();
      }).then([length, FNAME](auto result) -> read_ertr::future<> {
        // 以各段长度之和检查是否发生短读。
        if (result != length) {
          ERROR("read: dma_read got error with not proper length");
          return crimson::ct_error::input_output_error::make();
        }
        return read_ertr::now();
      });
  }

  // 保留基类中没有流参数的写入重载。
  using NVMeIODriver::write;
  using NVMeIODriver::writev;

  // 单缓冲写先规范流号，再决定是否走保护命令。
  write_ertr::future<> write(
    device_id_t device_id,
    uint64_t offset,
    bufferptr &bptr,
    uint16_t stream) final {
    LOG_PREFIX(KernelNVMeIODriver::write);
    // 保存期望字节数以检查实际写入结果。
    auto length = bptr.length();
    DEBUG("block: write offset {} len {}", offset, length);
    uint16_t supported_stream = stream;
    // 提示超出已打开的句柄数组时退回默认流。
    if (stream >= stream_id_count) {
      supported_stream = WRITE_LIFE_NOT_SET;
    }
    // 保护写通过主句柄透传，不使用分流文件。
    if (pi_enabled) {
      co_await nvme_write(offset, length, bptr.c_str());
      co_return;
    }
    // 普通写按有效流下标选择文件，等待源缓冲写完。
    auto ret = co_await io_device[supported_stream].dma_write(
      offset, bptr.c_str(), length).handle_exception(
      [FNAME](auto e) -> write_ertr::future<size_t> {
      ERROR("write: dma_write got error{}", e);
      // 文件写异常经输入输出错误通道返回。
      return crimson::ct_error::input_output_error::make();
    });
    // 返回字节数不符时同样报告写入失败。
    if (ret != length) {
      ERROR("write: dma_write got error with not proper length");
      co_await write_ertr::future<>(
        crimson::ct_error::input_output_error::make());
    }
  }

  // 向量写按保护方式选择连续透传或多组并发写入。
  write_ertr::future<> writev(
    device_id_t device_id,
    uint64_t offset,
    bufferlist &&bl,
    size_t block_size,
    uint16_t stream) final {
    LOG_PREFIX(KernelNVMeIODriver::writev);
    DEBUG("block: write offset {} len {}", offset, bl.length());
    uint16_t supported_stream = stream;
    // 流号越界时所有组统一退回默认写句柄。
    if (stream >= stream_id_count) {
      supported_stream = WRITE_LIFE_NOT_SET;
    }
    // 保护路径取得整条链的连续视图，只发一次透传写。
    if (pi_enabled) {
      co_await nvme_write(offset, bl.length(), bl.c_str());
      co_return;
    }
    // 普通路径先按设备块大小整理源缓冲。
    bl.rebuild_aligned(block_size);
    // 为各组准备向量描述、相对偏移和预期长度。
    auto iovs = bl.prepare_iovs();
    // 各完成回调共享只会从假变真的失败标记。
    auto has_error = seastar::make_lw_shared<bool>(false);
    // 等待所有组结束后统一决定总请求是否成功。
    co_await seastar::coroutine::parallel_for_each(
      iovs,
      [this, supported_stream, offset, has_error, device_id, FNAME](auto &p)
    {
      // 使用组内记录的相对偏移，允许不同组乱序完成。
      auto off = offset + p.offset;
      auto len = p.length;
      auto &iov = p.iov;
      // 每组把描述符移交同一个流的写句柄。
      return io_device[supported_stream].dma_write(off, std::move(iov)
      ).handle_exception(
        [off, len, has_error, device_id, FNAME](auto e) -> seastar::future<size_t>
      {
        ERROR("{} poffset={}~{} dma_write got error -- {}",
          device_id_printer_t{device_id}, off, len, e);
        // 记录异常并以零字节继续进入完成回调，使其他组能正常收尾。
        *has_error = true;
        return seastar::make_ready_future<size_t>(0);
      }).then([off, len, has_error, device_id, FNAME](size_t written) {
        // 短写也置失败标记，其他组成功不会清除此标记。
        if (written != len) {
          ERROR("{} poffset={}~{} dma_write len={} inconsistent",
            device_id_printer_t{device_id}, off, len, written);
          *has_error = true;
        }
        return seastar::now();
      });
    });
    // 汇总后只返回一次输入输出错误，已经写入的组不会回滚。
    if (*has_error) {
      co_await write_ertr::future<>(
        crimson::ct_error::input_output_error::make());
    }
  }
};

// 驱动工厂按传输标识选择实现，路径本身不参与分支判断。
NVMeIODriverRef make_nvme_io_driver(const std::string &path)
{
  // 标识非空时要求编译支持对应传输，缺少支持会抛参数异常。
  auto trid = crimson::common::local_conf().get_val<std::string>(
    "seastore_spdk_transport_id");
#ifdef HAVE_CRIMSON_SPDK
  if (!trid.empty()) {
    return std::make_unique<SPDKNVMeIODriver>(trid);
  }
#else
  if (!trid.empty()) {
    throw std::invalid_argument(
      "seastore_spdk_transport_id is set but this build has WITH_CRIMSON_SPDK=OFF");
  }
#endif
  // RBM is never ZBD, so no zoned guard is needed here.
  // 未配置专用传输时创建内核驱动，文件由后续打开流程取得。
  return std::make_unique<KernelNVMeIODriver>();
}

}
