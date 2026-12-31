/*
 * plugin for Ceph - scalable distributed file system
 *
 * (C) Copyright IBM Corporation 2022
 * Author: Martin Ohmacht <mohmacht@us.ibm.com>
 *
 */

#include "ceph_ver.h"
#include "extblkdev/ExtBlkDevInterface.h"
#include "common/blkdev.h"
#include "include/stringify.h"
#include "include/compat.h"
#include "include/container_ios.h"
#include "common/debug.h"

//#define dout_subsys ceph_subsys_context
#define dout_context cct
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "fcm(" << this << ") "

#include <blkid/blkid.h>
#include <cstring>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <iostream>
#include <linux/nvme_ioctl.h>
#include <set>
#include <sstream>
#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <sys/capability.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>
#include <vector>
#include "common/ceph_context.h"
#include "common/perf_counters.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

// 每个实例对应一个顶层逻辑设备，向内核块设备接口提供卷级容量并单独发布整盘统计。
//! class managing one logical volume or partition, which may use one or more underlying FCM devices
class ExtBlkDevFcm : public ceph::ExtBlkDevInterface
{
  // 借用插件的上下文，读取丢弃配置并管理性能计数器。
  //! ceph context used for logging messages
  CephContext *cct;

  // 保留探测入口传入的设备名，查询卷大小时再拼接 /dev/。
  //! name of the top level logical device
  std::string logdevname;

  // 每个匹配的底层设备单独持有查询句柄，两种日志各有一块接收缓冲区。
  //! class managing one underlying FCM devices
  class fcm_dev{
    // 负值表示尚未打开，初始化中途失败时只需关闭已打开的盘。
    int fd = -1; //! file descriptor for underlying device, used for issueing log queries
    // 这里保存解析出的底层设备名，管理命令发往该设备。
    std::string fcm_devname; //! name of the underlying fcm device
    // 依次存放物理总量、物理用量、逻辑总量和逻辑用量，单位均为字节，首次读取前未初始化。
    uint64_t log[4]; //! utilization queried from device log page (0xCA)
    // 独立保存去重页原值，读取该页不会覆盖容量页。
    uint64_t dedup_log[4]; //! dedup stats queried from device log page (0xE0): [NAS, NML, NLO, SPU]

  public:
    // 收集设备时只记录名字，等列表构造完毕后再逐盘打开。
    fcm_dev(const std::string& name):fcm_devname(name){}
    // 正常释放和工厂初始化失败都通过析构回收底层设备句柄。
    ~fcm_dev(){
      // 描述符零也有效，关闭被信号中断时重试。
      if(fd>=0)
	VOID_TEMP_FAILURE_RETRY(::close(fd));
    }
    // 同步读取容量页中的四个连续字段，供本轮整盘汇总使用。
    int query_log()
    {
      // fetch only 4 numbers from the log

      // number of bytes to transfer
      // 四个 64 位字段共传输 32 字节。
      unsigned log_size=sizeof(log);
      // number of double word (32b) blocks
      // 命令按从零起算的双字计数，八个双字编码为七。
      uint32_t num_dw = (log_size >> 2) - 1;

      // 向所有命名空间查询，返回值涵盖整盘，后续才按卷分摊。
      struct nvme_passthru_cmd cmd = {
        .opcode     = 2, // get admin log page
        .nsid       = 0xffffffff, // nsid == all
        // 内核直接把数据写入本设备的容量数组，长度仍用字节表示。
        .addr       = (__u64)(uintptr_t)log,
        .data_len   = log_size,
        // 页号占低位，双字计数拆到两个命令字中。
        .cdw10      = 202 | ((num_dw & 0xffff)<<16), // log 202 contains phys util number
        .cdw11      = num_dw>>16,
        // 从容量页内的字节偏移 280 开始取数，偏移高位为零。
        .cdw12      = 280, // avail numbers start at offset 280
        .cdw13      = 0,
        .cdw14      = 0,
        .timeout_ms = 0,
      };

      // 管理命令在此同步返回，调用方随后直接读取成员数组。
      int rc=ioctl(fd, NVME_IOCTL_ADMIN_CMD, &cmd);
      // 仅负返回值转为负 errno，正的命令状态也会走到返回零的路径。
      if(rc<0)
	return -errno;
      return 0;
    }
    // 另读可选的去重页，容量查询成功并不保证这页可读。
    int query_dedup_log()
    {
      // fetch 4 dedup counters from log page 0xE0: NAS, NML, NLO, SPU
      // 按四个原始计数的字节长度计算从零起算的双字数。
      unsigned log_size = sizeof(dedup_log);
      uint32_t num_dw   = (log_size >> 2) - 1;

      // 对整盘请求去重统计，使用独立的接收地址和页号。
      struct nvme_passthru_cmd cmd = {
        .opcode     = 2,            // get admin log page
        .nsid       = 0xffffffff,   // nsid == all
        .addr       = (__u64)(uintptr_t)dedup_log,
        .data_len   = log_size,
        // 把计数低十六位放在页号之上，高位写入下一个命令字。
        .cdw10      = 0xE0 | ((num_dw & 0xffff) << 16), // log page 0xE0 (dedup stats)
        .cdw11      = num_dw >> 16,
        // 四项去重统计从页首开始，无需跳过容量页的前缀。
        .cdw12      = 0,            // NAS/NML/NLO/SPU start at offset 0
        .cdw13      = 0,
        .cdw14      = 0,
        .timeout_ms = 0,
      };

      // 同步填充去重数组，成功路径由上层一次汇总四项。
      int rc = ioctl(fd, NVME_IOCTL_ADMIN_CMD, &cmd);
      // 这里只传播负返回值，未单独判断正的设备状态码。
      if (rc < 0)
        return -errno;
      return 0;
    }
    // 初始化时为后续多次管理查询保留底层设备句柄。
    int open(CephContext *cct){
      // open file descriptor of underlying hardware device for state queries
      // 使用底层设备节点而非顶层卷节点发出管理命令。
      std::string path = std::string("/dev/") + fcm_devname;
      // 以读写方式打开，后续查询复用同一描述符。
      fd = ::open(path.c_str(), O_RDWR);
      // 打开失败时用 -4000 - errno，供工厂区分底层设备与卷的打开错误。
      if(fd<0){
	dout(1) << __func__ << " Can not open FCM device at path " << path << dendl;
	return -4000-errno;
      }
      return 0;
    }
    // 容量页第一项是整盘物理总字节数。
    uint64_t get_device_physical_size() const {return log[0];}
    // 第二项是物理已用字节数，不能直接当作空闲量。
    uint64_t get_device_physical_util() const {return log[1];}
    // 逐盘计算物理余量，再交给卷级逻辑求和。
    uint64_t get_device_physical_avail() const {
      // 无符号差值转入有符号变量后，负值按零计，避免把超用当成巨大余量。
      int64_t avail=get_device_physical_size()-get_device_physical_util();
      return avail<0 ? 0 : avail;}
    // 第三项给出整盘逻辑容量，参与计算卷所占比例。
    uint64_t get_device_logical_size() const {return log[2];}
    // 第四项给出逻辑已用量，与物理用量分开统计。
    uint64_t get_device_logical_util() const {return log[3];}
    // 按逻辑地址空间计算余量，供卷级逻辑可用量分摊。
    uint64_t get_device_logical_avail() const {
      // 差值转为有符号数后若为负，该盘贡献零个可用字节。
      int64_t avail=get_device_logical_size()-get_device_logical_util();
      return avail<0 ? 0 : avail;}
    // dedup log accessors (log page 0xE0)
    // NAS and NML are in units of DSS (Drive Slot Size = 16 kB, multiply by 16384 for bytes)
    // 活跃槽数保留硬件单位，每槽对应 16384 字节。
    uint64_t get_device_dedup_nas() const { return dedup_log[0]; } // active slots (DSS units, 16 kB)
    // 映射量也按槽大小计，不能直接与字节数相加。
    uint64_t get_device_dedup_nml() const { return dedup_log[1]; } // mapped LBAs (DSS units, 16 kB)
    // 覆写项是硬件累计值，读取时不计算相邻采样的差。
    uint64_t get_device_dedup_nlo() const { return dedup_log[2]; } // LBAs overwritten (monotonic counter)
    // 去重引擎占用的 NAND 空间已经是字节数。
    uint64_t get_device_dedup_spu() const { return dedup_log[3]; } // NAND bytes used by dedup (bytes)
  };

  // 列表只包含标识匹配的底层设备，可能少于逻辑卷实际依赖的设备数。
  std::vector<fcm_dev> fcm_devices;
  // 卷逻辑总字节数在初始化时取得，后续用作分摊比例的分子。
  int64_t lsize=0;  // total number of logical bytes of logical volume
  // 按比例估算的逻辑剩余字节数，未刷新时为零。
  int64_t lavail=0;  // total number of logical available bytes of logical volume
  // 按卷份额折算的物理总字节数，供 BlueStore 统计总容量。
  uint64_t psize=0; // total number of physical bytes of logical volume
  // 按卷份额折算的物理可用字节数，用于限制上报的空闲量。
  uint64_t pavail=0; // total number of physical available bytes of logical volume
  // 记录成功刷新所用的单调时钟采样值，初值零也参与缓存判断。
  struct timespec last_access = {0};
  // Dedup stats are raw whole-device hardware totals (not partition-apportioned).
  // Note: These should not be summed across multiple OSDs sharing the same physical FCM drive,
  // or they will multi-count the device-level statistics.
  // NAS and NML are in units of DSS (Drive Slot Size = 16 kB; multiply by 16384 to convert to bytes).
  // SPU is already reported in bytes.
  // 汇总所选整盘的活跃槽数，保留原始槽单位。
  uint64_t dedup_nas = 0; // NAS: number of active deduplicated slots (16 kB DSS units)
  // 汇总映射量，仍以每单位 16384 字节计。
  uint64_t dedup_nml = 0; // NML: number of LBAs mapped to slots (16 kB DSS units)
  // 记录各盘累计覆写量之和，每次成功采样直接替换。
  uint64_t dedup_nlo = 0; // NLO: LBAs overwritten (monotonic hardware counter)
  // 各盘去重引擎实际占用的 NAND 字节数之和。
  uint64_t dedup_spu = 0; // SPU: NAND bytes used by dedup engine (bytes)
  // 去重页独立计时，容量命中缓存时仍可能需要查询该页。
  struct timespec last_dedup_access = {0};
  // 首次成功取得状态时才注册，实例析构时负责移除并释放。
  PerfCounters *perfc = nullptr;

  // 只跟踪容量采样错误，去重页失败不会设置此告警。
  bool error_accessing_log = false;
  // 在探测时按全部底层设备数标记多设备卷，后续刷新不清除此标记。
  bool error_multivolume = false;

  // 返回分摊后的物理容量，不再访问硬件。
  uint64_t get_partition_physical_size() const {return psize;}
  // 返回顶层设备本身的逻辑长度。
  uint64_t get_partition_logical_size() const {return lsize;}
  // 返回卷的物理余量估计值，分配器可能另有更低的上限。
  uint64_t get_partition_physical_avail() const {return pavail;}
  // 返回按卷比例折算的逻辑余量。
  uint64_t get_partition_logical_avail() const {return lavail;}

  // 汇总最近读到的整盘物理容量，供元数据和性能统计使用。
  uint64_t get_device_physical_size() const {
    uint64_t sum=0;
    // 每块匹配盘计入全部容量，此处不乘卷份额。
    for (auto& d : fcm_devices) {
      sum += d.get_device_physical_size();
    }
    return sum;
  }
  // 为设备级用量指标汇总物理占用字节数。
  uint64_t get_device_physical_util() const {
    uint64_t sum=0;
    // 累加各盘直接报告的已用量，不从分摊后的余量反推。
    for (auto& d : fcm_devices) {
      sum += d.get_device_physical_util();
    }
    return sum;
  }
  // 取得所有匹配盘的逻辑总容量，便于与卷长度对照。
  uint64_t get_device_logical_size() const {
    uint64_t sum=0;
    // 逐盘累加容量页第三项，保留整盘口径。
    for (auto& d : fcm_devices) {
      sum += d.get_device_logical_size();
    }
    return sum;
  }
  // 为设备级指标汇总逻辑已用字节数。
  uint64_t get_device_logical_util() const {
    uint64_t sum=0;
    // 各盘贡献逻辑用量，不按压缩后的物理占用折算。
    for (auto& d : fcm_devices) {
      sum += d.get_device_logical_util();
    }
    return sum;
  }
  // 按需从各盘缓冲区重算活跃槽总数，状态上报另用成功批次的缓存。
  uint64_t get_device_dedup_nas() const {
    uint64_t sum=0;
    // 逐盘累加槽数，保留硬件单位。
    for (auto& d : fcm_devices) {
      sum += d.get_device_dedup_nas();
    }
    return sum;
  }
  // 从各盘去重页重算映射量，返回值以槽大小为单位。
  uint64_t get_device_dedup_nml() const {
    uint64_t sum=0;
    // 累加各盘映射项，不在这里换算为字节。
    for (auto& d : fcm_devices) {
      sum += d.get_device_dedup_nml();
    }
    return sum;
  }
  // 从各盘去重页重算累计覆写量。
  uint64_t get_device_dedup_nlo() const {
    uint64_t sum=0;
    // 每盘只计入当前读数一次，不跨采样累加。
    for (auto& d : fcm_devices) {
      sum += d.get_device_dedup_nlo();
    }
    return sum;
  }
  // 从各盘缓冲区重算去重引擎的 NAND 占用。
  uint64_t get_device_dedup_spu() const {
    uint64_t sum=0;
    // 直接累加字节数，无需乘以槽大小。
    for (auto& d : fcm_devices) {
      sum += d.get_device_dedup_spu();
    }
    return sum;
  }


  // 切换当前线程的有效管理能力，返回零表示已改变，一表示原本即为目标值。
  //! set the CAP_SYS_ADMIN in the effective capapbility set to value v
  static int set_cap(cap_flag_value_t v)
  {
    int rc=0;
    // 先取得当前能力集副本，以保留其他能力位。
    cap_t caps=cap_get_proc();
    // 取不到副本时直接返回内部错误码，无对象需要释放。
    if (caps == NULL){
      return -600;
    }
    do{
      // does the cap already have the target value?
      cap_flag_value_t cv;
      // 读取有效集中的管理位，读取失败以 -605 转入统一清理。
      if(cap_get_flag(caps, CAP_SYS_ADMIN, CAP_EFFECTIVE, &cv) == -1){
	rc=-605;
	break;
      }
      // if so, indicate a return code ==1 to caller
      // 已满足要求时返回一，让查询方保留原先就有的权限。
      if(cv==v){
	rc=1;
	break;
      }
      cap_value_t cap_list[1];
      // 只选中管理能力，避免改动其他有效位。
      cap_list[0] = CAP_SYS_ADMIN;
      // 先修改副本，失败时不向内核提交。
      if (cap_set_flag(caps, CAP_EFFECTIVE, 1, cap_list, v) == -1){
	rc=-601;
	break;
      }
      // 把修改应用到当前线程，失败以 -602 区别于副本修改失败。
      if (cap_set_proc(caps) == -1){
	rc=-602;
	break;
      }
    }while(0);
    // 无论是否改过权限都释放副本，释放失败会覆盖先前的返回码。
    if (cap_free(caps) == -1){
      return -604;
    }
    return rc;
  }


  // 刷新卷容量估计，返回零表示本轮更新，一表示复用缓存，负值表示失败。
  int get_fcm_utilization_core()
  {
    struct timespec tnow;
    // 按单调时钟的整秒值限频，时间取自查询开始前。
    clock_gettime(CLOCK_MONOTONIC_COARSE, &tnow);
    // have we retrieved log in past 15 seconds?
    // 未满十五秒即跳过整批查询，时钟秒数小于十五时初始零时间戳也会命中。
    if(tnow.tv_sec < last_access.tv_sec + 15){
      // just use cached numbers and indicate in return code
      return 1;
    }

    // set SYS_ADMIN capability in effective set, needed for NVME ioctl
    // 记下管理能力是否原本就有效，以便正常结束时按需清除。
    int was_set=set_cap(CAP_SET);
    // 权限准备失败时不碰设备，也不推进缓存时间。
    if(was_set<0){
      return was_set;
    }

    // 本轮物理和逻辑的总量、余量均先按字节局部累加。
    uint64_t sum_ps=0;
    uint64_t sum_pa=0;
    uint64_t sum_ls=0;
    uint64_t sum_la=0;

    // accumulate status across devices
    // 逐盘读取容量页，只有所有匹配盘通过校验才更新卷级结果。
    for (auto& dev : fcm_devices) {
      // 本次读取直接覆盖该盘缓冲区，后续盘失败不会回滚已读的盘。
      int rc=dev.query_log();
      // 查询失败直接返回，保留卷级缓存，但会跳过下方的权限恢复。
      if(rc<0)
	return rc;
      // 先取本盘物理容量和截断负值后的物理余量。
      uint64_t ps=dev.get_device_physical_size(); // physical size
      uint64_t pa=dev.get_device_physical_avail(); // physical available space
      // 逻辑总量用于计算比例，逻辑余量用于估算卷剩余空间。
      uint64_t ls=dev.get_device_logical_size();  // logical size
      uint64_t la=dev.get_device_logical_avail();  // logical available space
      // 任一总量为零即拒绝本批数据，此早退同样绕过权限恢复。
      if(ps==0 || ls==0){
	return -500;
      }
      // 先累加各盘总量与余量，稍后统一按卷份额折算。
      sum_ps+=ps;
      sum_pa+=pa;
      sum_ls+=ls;
      sum_la+=la;
    }

    // restore effective capability set if we changed it
    // 仅在本轮启用了管理能力时撤销，保留调用前已有的有效位。
    if(!was_set){
      int rc=set_cap(CAP_CLEAR);
      // 撤销失败也视作采样失败，不发布已算出的总量。
      if(rc<0)
	return rc;
    }

    // apportion space to OSD fractions
    // 以顶层卷长度除以匹配盘逻辑总量，假定卷按此比例分享底层设备空间。
    double frac=(double)get_partition_logical_size()/sum_ls;
    // 物理总量和两种余量使用相同比例，写回整数时舍去小数字节。
    psize = sum_ps*frac;
    pavail = sum_pa*frac;
    lavail = sum_la*frac;
    // 最后记录本次采样时间，失败路径不延后下次查询。
    last_access = tnow;

    return 0;
  }

  // 独立刷新整盘去重统计，只有完整批次才能替换上次结果。
  int get_fcm_dedup_core()
  {
    struct timespec tnow;
    // 取本轮开始时的单调时间，避免受系统日期调整影响。
    clock_gettime(CLOCK_MONOTONIC_COARSE, &tnow);
    // have we retrieved dedup log in past 15 seconds?
    // 按去重页自己的整秒时间戳限频，命中时沿用已有四项。
    if (tnow.tv_sec < last_dedup_access.tv_sec + 15)
      return 1; // cached

    // set SYS_ADMIN capability in effective set, needed for NVME ioctl
    // 查询前使管理能力生效，并区分本轮启用和原已启用。
    int was_set = set_cap(CAP_SET);
    // 权限准备失败时保留四项旧值及上次成功时间。
    if (was_set < 0)
      return was_set;

    // 四项临时总数从零开始，避免把硬件累计读数反复加到历史值上。
    uint64_t sum_nas=0, sum_nml=0, sum_nlo=0, sum_spu=0;
    // 遍历匹配的整盘，不按顶层卷大小缩减去重统计。
    for (auto& dev : fcm_devices) {
      // 每盘单独读取去重页，任一负返回值都放弃本批汇总。
      int rc = dev.query_dedup_log();
      // 负值并不能判定固件一定不支持该页，已有成功样本也不会被清零。
      if (rc < 0) {
        // dedup log page not supported by this firmware — soft failure, leave at 0
        dout(5) << __func__ << " FCM dedup log page 0xE0 query failed: " << rc << dendl;
        // 若本轮临时启用了管理能力，出错时也尝试撤销。
        if (!was_set) {
          // 此处忽略撤销结果，向上保留原始查询错误。
          set_cap(CAP_CLEAR);
        }
        return rc;
      }
      // 活跃槽与映射量都按硬件槽单位分别求和。
      sum_nas += dev.get_device_dedup_nas();
      sum_nml += dev.get_device_dedup_nml();
      // 覆写累计量与 NAND 占用字节数分别汇总，避免混用单位。
      sum_nlo += dev.get_device_dedup_nlo();
      sum_spu += dev.get_device_dedup_spu();
    }

    // restore effective capability set if we changed it
    // 所有盘读完后，只撤销本轮新增的有效权限。
    if (!was_set) {
      int rc = set_cap(CAP_CLEAR);
      // 正常收尾时若权限恢复失败，整批结果也不写入缓存。
      if (rc < 0) return rc;
    }

    // 用本批整盘总数替换旧值，多卷共享一盘时各自都会看到整盘统计。
    dedup_nas = sum_nas;
    dedup_nml = sum_nml;
    dedup_nlo = sum_nlo;
    dedup_spu = sum_spu;
    // 仅完整刷新才重置十五秒窗口，失败后下次调用仍可尝试。
    last_dedup_access = tnow;
    return 0;
  }

  // 将去重查询作为可选采样，调用方始终可继续上报容量。
  int get_fcm_dedup()
  {
    // best-effort: dedup log page may not be present on all firmware versions
    // 忽略缓存命中与失败的区别，两者都沿用已有值，首次失败时为零。
    get_fcm_dedup_core();
    return 0;
  }

  // 把容量刷新结果转换为可由健康检查读取的告警状态。
  int get_fcm_utilization() {
    // 初始化、状态查询和元数据收集共用这一份容量缓存。
    int result = get_fcm_utilization_core();
    // 权限、读盘或容量校验失败均置位，供后续收集告警。
    if (result < 0) {
      // raise alert status
      error_accessing_log = true;
    }
    // 只有本轮实际刷新成功才能解除先前的容量告警。
    if (result == 0) {
      // clear alert
      error_accessing_log = false;
    }
    // 缓存命中没有重新验证硬件，保留此前的告警状态。
    if (result > 0) {
      // We only retrieve log every 15s.
      // We did not retrieve it in this run, so no change on error_accessing_log.
    }
    return result;
  }

  // 从候选控制器目录读取整数属性，供设备标识配对。
  static int fcm_get_int_property(const std::string& devpath, const std::string& attr)
  {
    // fetch integer device attribute from sysfs
    // 在同一候选路径下选择 device 或 vendor 属性。
    std::string path = devpath + "/device/"+attr;
    // 每次只读打开一个属性，失败时将负 errno 交给扫描循环。
    int fd=::open(path.c_str(), O_RDONLY);
    if(fd<0)
      return -errno;
    int rc=-1;
    char buf[1024];
    // 预留一个字节用于结束符，便于按字符串解析属性。
    int r = ::read(fd, buf, sizeof(buf) - 1);
    // 读到内容后先封口，防止转换函数越过本次读取的范围。
    if (r > 0) {
      buf[r] = 0;
      // 基数零可识别带 0x 前缀的标识，这里没有校验解析终点。
      rc = strtol(buf,0,0);
    }else{
      // 空读也取当前 errno，不能保证此时一定得到负值。
      rc=-errno;
    }
    // 读取成功或失败均关闭属性文件，关闭被中断时重试。
    TEMP_FAILURE_RETRY(::close(fd));
    return rc;
  }

  // 取得当前 OSD 所用顶层设备的逻辑字节数，作为分摊依据。
  int get_lsize()
  {
    // retrieve size of logical device assigned to this OSD
    // this is used later on to apportion physical space accordingly

    // 按逻辑设备名打开卷或分区，底层设备长度另由容量页提供。
    std::string path = std::string("/dev/") + logdevname;
    int fd = ::open(path.c_str(), O_RDONLY);
    // 打开失败用 -2000 - errno，尚未持有可关闭的句柄。
    if(fd<0){
      dout(1) << __func__ << " Can not open logical device " << logdevname << dendl;
      return -2000-errno;
    }
    // 用现有描述符构造块设备视图，由本函数负责关闭。
    BlkDev bdfd(fd);
    // 把查询得到的字节数直接存到实例，后续刷新复用该长度。
    int rc=bdfd.get_size(&lsize);
    // 无论长度查询是否成功，先关闭只在初始化使用的句柄。
    VOID_TEMP_FAILURE_RETRY(::close(fd));
    // 查询失败按关闭后的 errno 编码返回，未直接转发 get_size 的返回值。
    if(rc<0){
      dout(1) << __func__ << " Can not get device size of " << logdevname << dendl;
      return -3000-errno;
    }
    return 0;
  }

public:
  // 构造时只借用上下文，设备探测交由工厂随后调用初始化入口。
  explicit ExtBlkDevFcm(CephContext *cct) : cct(cct) {}
  // 最后一个引用释放时先撤销计数器，随后成员析构关闭底层设备句柄。
  ~ExtBlkDevFcm(){
    unregister_perf_counters();
  }
  // 识别逻辑设备背后的 FCM 并建立查询所需的长期句柄。
  int init(const std::string& logdevname_a) override
  {
    // 保存顶层名字供卷大小查询和探测成功后的设备名回读。
    logdevname=logdevname_a;

    // determine device name for underlying hardware
    std::set<std::string> raw_devices;
    // 递归展开设备映射并尽量把分区归到整盘，集合可消除重复路径。
    get_raw_devices(logdevname, &raw_devices);
    // 逐个检查去重后的底层设备，未能识别的设备不进入查询列表。
    for (auto& d : raw_devices) {
      // 从块设备对应的 sysfs 目录向下寻找控制器标识。
      std::string devpath = "/sys/block/" + d + "/device/";
      uint32_t vendor;
      uint32_t device;
      // 只有同一候选项的两个标识都读到后才参与匹配。
      if (scan_device_and_vendor(devpath, vendor, device) == 0) {
        dout(10) << __func__ << "found device=" << device
                 << " vendor=" << vendor << " at " << devpath << dendl;
        // get vendor and device id of underlying hardware, compare with FCM ids
        // 厂商和设备编号必须同时匹配，单凭厂商不能认定为 FCM。
        if (vendor == 0x1014 && device == 0x0634) {
          // 先收集所有匹配设备，再统一打开，列表增长期间不持有打开的句柄。
          fcm_devices.push_back(fcm_dev(d));
          dout(1) << __func__ << " Found FCM vendor/device id on " << d << dendl;
        }
      }
    }

    // 没有匹配盘就拒绝接管，探测循环还可尝试其他插件。
    if(fcm_devices.empty()){
      return -1000;
    } else {
      // 多盘判断使用全部底层设备数，即使其中只有一块 FCM 也会告警。
      if (raw_devices.size() > 1) {
        // 记录不支持的布局但继续初始化，后续分摊只统计匹配盘。
        error_multivolume = true;
        derr << __func__ << "Device " << logdevname_a << " consist of "
             << raw_devices.size() << " devices: " << raw_devices << dendl;
        derr << "Multi-device volumes are unsupported for FCM plugin" << dendl;
      }
    }
    // get size of logical volume/partition
    // 先取得逻辑卷字节数，缺少分子时无法按份额估算容量。
    int rc=get_lsize();
    // 卷大小查询失败直接终止，此时尚未打开底层设备。
    if(rc<0)
      return rc;

    // open file handles for FCM devices
    // 为每个已匹配的设备建立可重复查询的描述符。
    for (auto& d : fcm_devices) {
      int rc=d.open(cct);
      // 中途失败交由工厂删除实例，已打开的描述符随成员析构关闭。
      if(rc<0)
	return rc;
    }

    // do initial query for utilization to maybe raise health warning
    // 首次查询只更新缓存和告警，失败仍允许工厂交付实例供后续重试。
    get_fcm_utilization();
    return 0;
  }
  // 计数器下标由首尾哨兵限定，设备项和卷项采用不同的统计范围。
  enum perf_counters: uint32_t
  {
    l_first,
    // 插件类型占一个指标位置，状态刷新时没有给该项赋值。
    l_name,
    // 两项整盘容量依次为物理和逻辑总字节数。
    l_dev_phy_size,
    l_dev_log_size,
    // 两项整盘用量分别对应物理占用和逻辑占用。
    l_dev_phy_util,
    l_dev_log_util,
    // 卷的物理总量由比例估算，逻辑总量来自顶层块设备。
    l_part_phy_size,
    l_part_log_size,
    // 两项卷余量分别对应分摊后的物理和逻辑可用字节数。
    l_part_phy_avail,
    l_part_log_avail,
    // 去重指标保持整盘口径，依次记录活跃槽、映射量、覆写量和 NAND 占用。
    l_dev_dedup_nas,  // NAS: active deduplicated slots (16 kB DSS units)
    l_dev_dedup_nml,  // NML: mapped LBAs (16 kB DSS units)
    l_dev_dedup_nlo,  // NLO: LBAs overwritten (monotonic counter)
    l_dev_dedup_spu,  // SPU: NAND bytes used by dedup engine (bytes)
    l_last
  };

  // 首次走到状态填充后的注册分支时建立此实例的性能计数器组。
  void register_perf_counters()
  {
    // 统一使用同一展示优先级，区分原始计数与字节量。
    auto constexpr useful = PerfCountersBuilder::PRIO_USEFUL;
    auto constexpr unone = unit_t::UNIT_NONE;
    auto constexpr ubytes= unit_t::UNIT_BYTES;

    // 用枚举边界建立扩展块设备指标组，后续按同一下标写值。
    PerfCountersBuilder b(cct, "extblkdev", l_first, l_last);
    // 以指标名标识插件类型，该项不带字节单位。
    b.add_u64(l_name, "fcm", "plugin type", "", useful, unone);
    // 为整盘的物理、逻辑总容量分别登记字节单位。
    b.add_u64(l_dev_phy_size, "dev_phy_size", "FCM device physical size", "", useful, ubytes);
    b.add_u64(l_dev_log_size, "dev_log_size", "FCM device logical size", "", useful, ubytes);
    // 整盘已用量可能随回收下降，分别登记为当前值。
    b.add_u64(l_dev_phy_util, "dev_phy_util", "FCM device physical util", "", useful, ubytes);
    b.add_u64(l_dev_log_util, "dev_log_util", "FCM device logical util", "", useful, ubytes);
    // 卷总量单列，避免把整盘容量直接归给当前 OSD。
    b.add_u64(l_part_phy_size, "part_phy_size", "FCM partition physical size", "", useful, ubytes);
    b.add_u64(l_part_log_size, "part_log_size", "FCM partition logical size", "", useful, ubytes);
    // 卷的两种余量也按当前字节数展示。
    b.add_u64(l_part_phy_avail, "part_phy_avail", "FCM partition physical avail", "", useful, ubytes);
    b.add_u64(l_part_log_avail, "part_log_avail", "FCM partition logical avail", "", useful, ubytes);
    // 槽数和映射量保留原始单位，未在导出前换算成字节。
    b.add_u64(l_dev_dedup_nas, "dev_dedup_nas", "FCM dedup active slots (NAS, 16 kB DSS units)", "", useful, unone);
    b.add_u64(l_dev_dedup_nml, "dev_dedup_nml", "FCM dedup mapped LBAs (NML, 16 kB DSS units)", "", useful, unone);
    // 覆写量按硬件累计计数器登记，采样时写入绝对值。
    b.add_u64_counter(l_dev_dedup_nlo, "dev_dedup_nlo", "FCM dedup LBAs overwritten (NLO)", "", useful, unone);
    // 去重引擎的 NAND 占用按当前字节数登记。
    b.add_u64(l_dev_dedup_spu, "dev_dedup_spu", "FCM dedup NAND bytes used (SPU)", "", useful, ubytes);

    // 全部指标定义完成后创建实例，并加入上下文的计数器集合。
    perfc = b.create_perf_counters();
    cct->get_perfcounters_collection()->add(perfc);
  }

  // 销毁设备实例前撤下已注册的性能指标。
  void unregister_perf_counters()
  {
    // 初始化失败或尚未上报状态时可能没有计数器组。
    if (perfc) {
      // 先从集合移除引用，随后释放对象并清空成员指针。
      cct->get_perfcounters_collection()->remove(perfc);
      delete perfc;
      perfc = nullptr;
    }
  }
  /*
    Scans provided directory for entries ?/device/device and ?/device/vendor.

    For example for "nvme0n1" device the required files are in:
    /sys/block/nvme0n1/device/nvme0/device/device and
    /sys/block/nvme0n1/device/nvme0/device/vendor
  */
  // 查找第一组可读的设备与厂商标识，是否属于 FCM 由初始化入口判断。
  int scan_device_and_vendor( const std::string& e,
                              uint32_t& vendor,
                              uint32_t& device) {
    DIR *dir;
    struct dirent *entry;
    // 打开该底层设备的控制器目录，无法打开时跳过这块盘。
    dir = opendir(e.c_str());
    if (dir == nullptr) {
      return -1;
    }
    // 默认没有找到成对标识，目录读尽也沿用此结果。
    int result = -1;
    // 依次尝试每个目录项，缺少任一属性就继续寻找下一项。
    while ((entry = readdir(dir)) != nullptr) {
      int vendor_i;
      // 先试读设备编号，过滤没有对应属性的路径。
      int device_i = fcm_get_int_property(e + entry->d_name, "device");
      // 设备编号非负才在同一目录项下读取厂商编号。
      if (device_i >= 0) {
        vendor_i = fcm_get_int_property(e + entry->d_name, "vendor");
        // 两个值都非负才一起写入输出参数，避免拼接不同控制器的标识。
        if (vendor_i >= 0) {
          device = device_i;
          vendor = vendor_i;
          result = 0;
          // 取得第一对即停止，即便上层随后发现编号不匹配也不会继续扫描。
          break;
        }
      }
    }
    // 找到标识或遍历结束都在返回前关闭目录。
    closedir(dir);
    return result;
  }

  // 探测成功后供注册表回读顶层设备名，引用随实例存活。
  const std::string& get_devname() const override {return logdevname;}
  // 为内核块设备填充卷级容量，BlueStore 用物理余量限制空闲量上报。
  int get_state(ExtBlkDevState& state) override
  {
    // 允许使用十五秒内的缓存，只有负值会阻止输出状态。
    int rc=get_fcm_utilization();
    // 容量失败时不改输出也不更新指标，BlueStore 会退回普通设备容量。
    if(rc<0)
      return rc;

    // 逻辑总量取自卷本身，逻辑余量取自按比例折算的缓存。
    state.set_logical_total(get_partition_logical_size());
    state.set_logical_avail(get_partition_logical_avail());
    // 两项物理数据均为卷的估算份额，写入状态不会改变分配器的空闲区间。
    state.set_physical_total(get_partition_physical_size());
    state.set_physical_avail(get_partition_physical_avail());

    // 首次走到状态输出路径才注册指标，后续采样复用同一组。
    if (!perfc) {
      register_perf_counters();
    }
    // 设备总量按底层设备缓冲区求和，可能大于上面返回的卷容量。
    perfc->set(l_dev_phy_size, get_device_physical_size());
    perfc->set(l_dev_log_size, get_device_logical_size());
    // 分别发布整盘物理和逻辑用量，保留硬件报告的差异。
    perfc->set(l_dev_phy_util, get_device_physical_util());
    perfc->set(l_dev_log_util, get_device_logical_util());
    // 卷总量指标与本次填入状态的物理、逻辑总量对应。
    perfc->set(l_part_phy_size, get_partition_physical_size());
    perfc->set(l_part_log_size, get_partition_logical_size());
    // 同时发布两种卷余量，便于对照物理空间与逻辑地址空间的限制。
    perfc->set(l_part_phy_avail, get_partition_physical_avail());
    perfc->set(l_part_log_avail, get_partition_logical_avail());

    // dedup stats from log page 0xE0 — best-effort, stale values acceptable
    // 去重页按独立周期尝试刷新，失败不改变容量查询的成功结果。
    get_fcm_dedup();
    // 使用上次完整汇总的槽数和映射量，避免发布部分盘的读数。
    perfc->set(l_dev_dedup_nas, dedup_nas);
    perfc->set(l_dev_dedup_nml, dedup_nml);
    // 覆写计数直接写入累计值，NAND 占用则写入当前字节数。
    perfc->set(l_dev_dedup_nlo, dedup_nlo);
    perfc->set(l_dev_dedup_spu, dedup_spu);

    return 0;
  }
  // 将带调用方前缀的卷与整盘容量写入块设备元数据表。
  int collect_metadata(const std::string& prefix, std::map<std::string,std::string> *pm) override
  {
    // 与状态入口共用容量刷新及告警逻辑，此处不查询去重页。
    int rc=get_fcm_utilization();
    // 失败时不写入任何 FCM 键，内核块设备仍可保留其他元数据。
    if(rc<0)
      return rc;
    // 先标记设备类型，前缀用于区分调用方收集的不同设备。
    (*pm)[prefix + "fcm"] = "true";
    // 卷级两项分别写入分摊的物理容量和实测的卷逻辑长度。
    (*pm)[prefix + "fcm_partition_physical_size"] = stringify(get_partition_physical_size());
    (*pm)[prefix + "fcm_partition_logical_size"] = stringify(get_partition_logical_size());
    // 整盘两项写入匹配盘容量之和，均以字节数字符串保存。
    (*pm)[prefix + "fcm_device_physical_size"] = stringify(get_device_physical_size());
    (*pm)[prefix + "fcm_device_logical_size"] = stringify(get_device_logical_size());
    return 0;
  }
  // 向探测方返回稳定的插件标识，供 BlueStore 创建时记录、重开时比对。
  int get_plugin_id(std::string& id_str) override
  {
    id_str = "fcm";
    return 0;
  };

  // 按已有采样状态和当前配置汇集告警，此处不重新访问硬件。
  void collect_alerts(osd_alert_list_t& alerts) override
  {
    // 仅容量页相关错误触发访问告警，可选去重页失败不进入此分支。
    if (error_accessing_log) {
      std::string& v = alerts["EXTBLKDEV"];
      // 同一告警键已有内容时追加分隔符，保留其他来源的提示。
      if (!v.empty()) {
        v += "; ";
      }
      v.append("failed accessing FCM utilization log");
    }
    // 未启用丢弃时提醒逻辑释放可能未通知底层设备，这里不执行回收。
    if (!cct->_conf->bdev_enable_discard) {
      std::string& v = alerts["EXTBLKDEV"];
      // 保留同一键下可能已有的容量访问错误。
      if (!v.empty()) {
        v += "; ";
      }
      v.append("bdev_enable_discard not enabled - free space will leak");
    }
    // 探测到多个底层设备时即使状态查询成功也继续提示布局不受支持。
    if (error_multivolume) {
      std::string& v = alerts["EXTBLKDEV"];
      // 把布局告警追加到已有消息后，避免覆盖前两项。
      if (!v.empty()) {
        v += "; ";
      }
      v.append("multivolume fcm will not work properly");
    }
  }
};

// 注册表持有插件工厂，每次探测为一个逻辑设备创建独立实例。
class ExtBlkDevPluginFcm : public ceph::ExtBlkDevPlugin {
public:
  // 把上下文交给插件基类，工厂创建实例时继续借用。
  explicit ExtBlkDevPluginFcm(CephContext *cct) : ExtBlkDevPlugin(cct) {}
  // 预加载阶段声明所需的许可位，供框架合并各插件的能力需求。
  int get_required_cap_set(cap_t caps)
  {
    cap_value_t adm[1];
    // 管理命令需要管理能力，此处只选取这一位。
    adm[0]=CAP_SYS_ADMIN;
    // set SYS_ADMIN capability in permitted set
    // 只修改传入的许可集，实际查询时再按需启用有效位。
    return cap_set_flag(caps, CAP_PERMITTED, 1, adm, CAP_SET);
  }
  // 探测方持注册表锁遍历插件，只有初始化成功才交出共享引用。
  int factory(const std::string& logdevname,
	      ceph::ExtBlkDevInterfaceRef& ext_blk_dev)
  {
    // 新实例在探测完成前由工厂独自持有。
    auto fcm = new ExtBlkDevFcm(cct);
    // 按传入的顶层设备名识别底层设备并打开查询句柄。
    int r = fcm->init(logdevname);
    // 初始化失败时销毁部分构造好的设备状态，输出引用保持原样。
    if (r != 0) {
      delete fcm;
      return r;
    }
    // 交由内核块设备的共享引用管理，最后一个引用释放时回收资源。
    ext_blk_dev.reset(fcm);
    return 0;
  }
};

// 向插件加载器提供版本字符串，用于加载时核对版本。
const char *__ceph_plugin_version() { return CEPH_GIT_NICE_VER; }

// 动态加载时用框架传入的类型和名称注册工厂。
int __ceph_plugin_init(CephContext *cct,
		       const std::string& type,
		       const std::string& name)
{
  // 只创建工厂，具体卷要等块设备探测时才确定。
  auto plg=new ExtBlkDevPluginFcm(cct);
  // 此分支仅检查空指针，没有捕获普通 new 的分配异常。
  if(plg==0) return -ENOMEM;
  // 注册成功由注册表持有工厂，返回码交给加载方。
  int rc=cct->get_plugin_registry()->add(type, name, plg);
  // 注册失败时工厂仍归本函数，删除后返回注册错误。
  if(rc!=0){
    delete plg;
  }
  return rc;
}
