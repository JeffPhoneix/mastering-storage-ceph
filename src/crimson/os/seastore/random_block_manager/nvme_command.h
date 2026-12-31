//-*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstdint>

#include <linux/nvme_ioctl.h>

namespace crimson::os::seastore::random_block_device::nvme {
/*
 * NVMe protocol structures (nvme_XX, identify_XX)
 *
 * All structures relative to NVMe protocol are following NVMe protocol v1.4
 * (latest). NVMe is protocol for fast interfacing between user and SSD device.
 * We selectively adopted features among various NVMe features to ease
 * implementation. NVMeIODriver provides generic command submission APIs for
 * IO and Admin commands: use NVMeIODriver::pass_through_io() and
 * NVMeIODriver::pass_admin().
 *
 * For more information about NVMe protocol, refer https://nvmexpress.org/
 */
// 识别命令在通用头之后指定要读取的数据结构。
struct nvme_identify_command_t {
  // 占据前十个命令双字，使后续位域对应第十号双字。
  uint32_t common_dw[10];

  // 选择控制器或命名空间识别页。
  uint32_t cns : 8;
  // 保留中间八位，避免控制器编号错位。
  uint32_t reserved : 8;
  // 控制器标识字段，本路径沿用命令初始化值。
  uint32_t cnt_id : 16;

  // 查询命名空间格式时使用零号选择值。
  static const uint8_t CNS_NAMESPACE = 0x00;
  // 查询控制器原子写入能力时使用一号选择值。
  static const uint8_t CNS_CONTROLLER = 0x01;
};

// 格式化命令把逻辑块格式与保护设置放在同一控制字中。
struct nvme_format_nvm_command_t {
  // 跳过由通用视图填写的命令头。
  uint32_t common_dw[10];

  // 从命名空间格式表选出的下标。
  uint8_t lbaf : 4;
  // 指定元数据传输方式，当前构造命令时保持零值。
  uint8_t mset : 1;
  // 指定要启用的保护信息类型。
  uint8_t pi : 3;
  // 指定保护信息在元数据中的位置。
  uint8_t pil : 1;

  // 格式化和挂载校验共同使用第二类保护。
  static const uint8_t PROTECT_INFORMATION_TYPE_2 = 2;
};

// 管理命令在同一块存储上提供通用头和专用参数视图。
struct nvme_admin_command_t {
  union {
    // 通用视图填写操作码、命名空间和数据缓冲地址。
    nvme_passthru_cmd common;
    // 识别视图设置要读取的能力页。
    nvme_identify_command_t identify;
    // 格式化视图设置格式下标和保护类型。
    nvme_format_nvm_command_t format;
  };

  // 读取设备识别信息的管理操作码。
  static const uint8_t OPCODE_IDENTIFY = 0x06;
  // 改变命名空间介质格式的管理操作码。
  static const uint8_t OPCODE_FORMAT_NVM = 0x80;
};

// Optional Admin Command Support (OACS)
// Indicates optional commands are supported by SSD or not
// 可选管理命令支持位图只展开指令支持位。
struct oacs_t {
  // 跳过低五位的其他管理能力。
  uint16_t unused : 5;
  // 支持指令不等同于驱动已打开多条写流。
  uint16_t support_directives : 1; // Support multi-stream
  // 补齐能力字段的剩余位。
  uint16_t unused2 : 10;
};

// 控制器识别页按协议偏移暴露写入能力。
struct nvme_identify_controller_data_t {
  union {
    struct {
      // 跨过前部字段，定位可选管理命令位图。
      uint8_t unused[256];  // [255:0]
      // 保存控制器声明的可选管理能力。
      oacs_t oacs;          // [257:256]
      // 跳过未解析的字段直到掉电原子写入单位。
      uint8_t unused2[270]; // [527:258]
      // 设备按零基编码，驱动读取后加一得到块数。
      uint16_t awupf;       // [529:528]
    };
    // 完整识别页用于内核回填或复制驱动缓存。
    uint8_t raw[4096];
  };
};

// End-to-end Data Protection Capabilities (DPC)
// Indicates type of E2E data protection supported by SSD
// 能力位描述可支持的保护方式，当前启用类型另查设置字段。
struct dpc_t {
  // 是否支持第一类保护。
  uint8_t support_type1 : 1;
  // 是否支持本实现格式化时请求的第二类保护。
  uint8_t support_type2 : 1;
  // 是否支持第三类保护。
  uint8_t support_type3 : 1;
  // 是否能将保护信息放在元数据开头。
  uint8_t support_first_meta : 1;
  // 是否能将保护信息放在元数据末端。
  uint8_t support_last_meta : 1;
  // 保持能力字段占一个字节。
  uint8_t reserved : 3;
};

// End-to-end Data Protection Type Settings (DPS)
// Indicates enabled type of E2E data protection
// 当前命名空间已生效的保护设置。
struct dps_t {
  // 格式化后和挂载时均检查此类型。
  uint8_t protection_type : 3;
  // 表示保护信息处于元数据的哪一端。
  uint8_t protection_info : 1;
  // 保留高四位以维持后续字段偏移。
  uint8_t reserved : 4;
};

// Namespace Features (NSFEAT)
// Indicates features of namespace
// 命名空间功能位决定优选写入参数能否使用。
struct nsfeat_t {
  // 精简配置能力位。
  uint8_t thinp : 1;
  // 命名空间是否提供独立的原子写入边界参数。
  uint8_t nsabp : 1;
  // 已释放或未写入块的错误报告能力位。
  uint8_t dae : 1;
  // 命名空间标识符复用相关能力位。
  uint8_t uid_reuse : 1;
  // 驱动据此决定是否采纳后面的写入粒度和对齐字段。
  uint8_t opterf : 1; // Support NPWG, NPWA
  // 保留高三位，补齐一个功能字节。
  uint8_t reserved : 3;
};

// LBA Format (LBAF)
// Indicates LBA format (metadata size, data size, performance)
// 每个格式项描述一个逻辑块的数据与元数据布局。
struct lbaf_t {
  // 每个逻辑块附带的元数据字节数。
  uint32_t ms : 16;
  // 此字段是数据字节数的二进制指数，将一左移对应位数即可还原。
  uint32_t lbads : 8;
  // 格式相对性能提示，当前选择仅检查元数据长度。
  uint32_t rp : 2;
  // 补齐单个格式项的三十二位布局。
  uint32_t reserved : 6;
};

// 描述当前已格式化的逻辑块布局。
struct flbas_t {
  // 挂载时用这个下标定位正在使用的格式项。
  uint8_t lba_index : 4;
  // 指示元数据是否随数据扩展传输。
  uint8_t ms_transferred :1;
  // 保留本视图未展开的高位。
  uint8_t reserved : 3;
};

// 命名空间识别页同时用于能力探测、格式选择和挂载核对。
struct nvme_identify_namespace_data_t {
  union {
    struct {
      // 略过容量等字段，保持功能字节位于偏移二十四处。
      uint8_t unused[24];   // [23:0]
      // 优选写入参数是否有效由此功能位图指示。
      nsfeat_t nsfeat;      // [24]
      // 格式数量按零基表示，选择循环直接以原值为排他上界。
      uint8_t nlbaf;      // [25]
      // 保存当前格式下标及元数据传输方式。
      flbas_t flbas;      // [26]
      // 跳过这里不解读的元数据能力字节。
      uint8_t unused2;   // [27]
      // 表示可支持的保护类型和位置。
      dpc_t dpc;            // [28]
      // 表示实际启用的保护设置。
      dps_t dps;            // [29]
      // 略过中间字段以定位写入性能参数。
      uint8_t unused3[34];  // [63:30]
      // 建议写入粒度的零基块数。
      uint16_t npwg;        // [65:64]
      // 建议写入起点对齐的零基块数。
      uint16_t npwa;        // [67:66]
      // 保持格式表从偏移一百二十八处开始。
      uint8_t unused4[60];  // [127:68]
      // 按格式下标查找元数据长度及逻辑块大小。
      lbaf_t lbaf[64];         // [383:128]
    };
    // 保留完整四千零九十六字节供设备返回识别页。
    uint8_t raw[4096];
  };
  // meta size value to use device-level checksum
  // 校验卸载要求每个逻辑块配八字节元数据。
  static const uint8_t METASIZE_FOR_CHECKSUM_OFFLOAD = 8;
};

// 透传读写命令按逻辑块寻址，通用头仍按字节描述缓冲。
struct nvme_rw_command_t {
  // 前十个双字与通用命令共享。
  uint32_t common_dw[10];

  // 起始逻辑块号由设备字节偏移换算。
  uint64_t s_lba;

  // 传输一个逻辑块时该字段填零。
  uint32_t nlb : 16; // 0's based value
  // 跳过块数与指令类型之间的保留位。
  uint32_t reserved : 4;
  // 指令类型可用于标识流写入。
  uint32_t d_type : 4;
  // 保留保护检查位之前的两个位置。
  uint32_t reserved2 : 2;
  // 选择设备要检查的保护信息组成项。
  uint32_t prinfo_prchk : 3;
  // 指示控制器执行保护信息处理。
  uint32_t prinfo_pract : 1;
  // 强制单次访问满足持久化要求的标志，当前保护命令未置位。
  uint32_t fua : 1;
  // 限制设备内部重试的标志。
  uint32_t lr : 1;

  // 保留低半字以定位指令参数。
  uint32_t reserved3 : 16;
  // 指令专用参数，可承载流标识。
  uint32_t dspec : 16;

  // 表示流指令的类型编号。
  static const uint32_t DTYPE_STREAM = 1;

  // 请求控制器处理保护信息。
  static const uint8_t PROTECT_INFORMATION_ACTION_ENABLE = 1;
  // 当前保护读写选择检查防护标签。
  static const uint8_t PROTECT_INFORMATION_CHECK_GUARD = 4;
  // 可选的应用标签检查位。
  static const uint8_t PROTECT_INFORMATION_CHECK_APPLICATION_TAG = 2;
  // 可选的逻辑引用标签检查位。
  static const uint8_t PROTECT_INFORMATION_CHECK_LOGICAL_REFERENCE_TAG = 1;
};

// 数据命令通过联合体共享通用透传字段与逻辑块参数。
struct nvme_io_command_t {
  union {
    // 指定数据方向、目标命名空间、地址和缓冲长度。
    nvme_passthru_cmd common;
    // 以专用视图填写逻辑块号、数量和保护位。
    nvme_rw_command_t rw;
  };
  // 将主机缓冲写到命名空间。
  static const uint8_t OPCODE_WRITE = 0x01;
  // 从命名空间读取到主机缓冲。
  static const uint8_t OPCODE_READ = 0x02;
};

}
