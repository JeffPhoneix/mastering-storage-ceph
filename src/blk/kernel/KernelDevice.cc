// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <cerrno>
#include <limits>
#include <unistd.h>
#include <stdlib.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/file.h>
#include <sys/mman.h>
#include <chrono>

#include <boost/container/flat_map.hpp>
#include <boost/lockfree/queue.hpp>

#include "KernelDevice.h"
#include "log/Log.h"
#include "include/buffer_raw.h"
#include "include/intarith.h"
#include "include/types.h"
#include "include/compat.h"
#include "include/stringify.h"
#include "include/str_map.h"
#include "common/blkdev.h"
#include "common/buffer_instrumentation.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "BlockDevice.h"
#if defined(__FreeBSD__)
#include "bsm/audit_errno.h"
#include <sys/sysctl.h>
#endif
#include "common/debug.h"
#include "common/numa.h"

#include "global/global_context.h"
#include "io_uring.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_bdev
#undef dout_prefix
#define dout_prefix *_dout << "bdev(" << this << " " << path << ") "

using std::list;
using std::map;
using std::string;
using std::vector;
using namespace std::literals;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::make_timespan;
using ceph::mono_clock;
using ceph::operator <<;

// A disk is a block device on Linux. FreeBSD has no block devices: every
// disk, including GEOM providers and zvols, is a character device.
// 按平台识别磁盘，决定容量应走设备查询还是读取文件长度。
static bool is_disk(const struct stat& st)
{
#ifdef __FreeBSD__
  return S_ISCHR(st.st_mode);
#else
  return S_ISBLK(st.st_mode);
#endif
}

// 普通完成回调交给基类，丢弃回调单独保存，队列在打开设备前选定。
KernelDevice::KernelDevice(CephContext* cct, aio_callback_t cb, void *cbpriv, aio_callback_t d_cb, void *d_cbpriv, const char* dev_name)
  : BlockDevice(cct, cb, cbpriv),
    aio(false), dio(false),
    discard_callback(d_cb),
    discard_callback_priv(d_cbpriv),
    aio_stop(false),
    aio_thread(this),
    injecting_crash(0)
{
  // 先登记配置观察者，再读取初始排序模式，以便接收后续变更。
  cct->_conf.add_observer(this);
  // 此时尚未探测介质，自动模式留到实际提交时判断。
  _update_sort_io(cct->_conf);
  // 每种寿命提示预留一对槽位，负值使打开失败时能识别未取得的描述符。
  fd_directs.resize(WRITE_LIFE_MAX, -1);
  fd_buffereds.resize(WRITE_LIFE_MAX, -1);

  // 只有显式启用时才尝试创建探测环。
  bool use_ioring = cct->_conf.get_val<bool>("bdev_ioring");
  // 两种队列都采用配置的最大请求深度。
  unsigned int iodepth = cct->_conf->bdev_aio_max_queue_depth;

  // 基本能力探测通过后才读取正式环的两种轮询选项。
  if (use_ioring && ioring_queue_t::supported()) {
    // 分别控制设备完成轮询和内核提交线程轮询。
    bool use_ioring_hipri = cct->_conf.get_val<bool>("bdev_ioring_hipri");
    bool use_ioring_sqthread_poll = cct->_conf.get_val<bool>("bdev_ioring_sqthread_poll");
    // 这里仅构造队列对象，文件注册要等直接访问描述符全部打开。
    io_queue = std::make_unique<ioring_queue_t>(iodepth, use_ioring_hipri, use_ioring_sqthread_poll);
  } else {
    static bool once;
    // 主动关闭此后端时无需报告探测失败。
    if (use_ioring && !once) {
      derr << "WARNING: io_uring API is not supported! Fallback to libaio!"
           << dendl;
      once = true;
    }
    // 未选择或未通过探测时使用平台默认异步队列。
    io_queue = std::make_unique<aio_queue_t>(iodepth);
  }

  char name[128];
  sprintf(name, "blk-kernel-device-%s", dev_name);
  PerfCountersBuilder b(cct, name,
                       l_blk_kernel_device_first, l_blk_kernel_device_last);
  b.set_prio_default(PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_blk_kernel_device_discard_op, "discard_op",
            "Number of discard ops issued to kernel device");
  b.add_u64_counter(l_blk_kernel_discard_threads, "discard_threads",
            "Number of discard threads running");

  logger.reset(b.create_perf_counters());
  cct->get_perfcounters_collection()->add(logger.get());
}

// 设备关闭与对象析构分开，析构阶段撤销对外登记。
KernelDevice::~KernelDevice()
{
  if (logger) {
    cct->get_perfcounters_collection()->remove(logger.get());
    logger.reset();
  }
  // 解除配置订阅，避免后续变更再访问该设备。
  cct->_conf.remove_observer(this);
}

// 用默认直接访问描述符取得整文件独占建议锁，竞争时按配置等待。
int KernelDevice::_lock()
{
  // When the block changes, systemd-udevd will open the block,
  // read some information and close it. Then a failure occurs here.
  // So we need to try again here.
  // 锁依附于这个打开的文件描述，成功后保留描述符直到关闭。
  int fd = fd_directs[WRITE_LIFE_NOT_SET];
  dout(10) << __func__ << " fd=" << fd << dendl;
  uint64_t nr_tries = 0;
  // 每轮都先尝试非阻塞加锁，由外层循环控制重试节奏。
  for (;;) {
    // 起点和长度均默认为零，写锁从文件头覆盖到文件末尾及后续增长部分。
    struct flock fl = { .l_type = F_WRLCK,
                        .l_whence = SEEK_SET };
    // 优先申请与打开文件描述关联的写锁。
    int r = ::fcntl(fd, F_OFD_SETLK, &fl);
    if (r < 0) {
      // 仅在参数不被接受时改试非阻塞的整文件排他锁。
      if (errno == EINVAL) {
        r = ::flock(fd, LOCK_EX | LOCK_NB);
      }
    }
    // 任一方式成功即可继续打开流程。
    if (r == 0) {
      return 0;
    }
    // 只有暂时竞争才重试，其他错误立即交给打开路径清理。
    if (errno != EAGAIN) {
      return -errno;
    }
    dout(1) << __func__ << " flock busy on " << path << dendl;
    // 正上限只计首次尝试后的重试次数，零表示持续重试。
    if (const uint64_t max_retry =
	cct->_conf.get_val<uint64_t>("bdev_flock_retry");
        max_retry > 0 && nr_tries++ == max_retry) {
      return -EAGAIN;
    }
    // 每轮重新取以秒为单位的间隔，让短暂占用者有时间退出。
    double retry_interval =
      cct->_conf.get_val<double>("bdev_flock_retry_interval");
    std::this_thread::sleep_for(ceph::make_timespan(retry_interval));
  }
}

// 打开同一路径的直接和缓冲访问入口，完成锁定与能力探测后启动队列。
int KernelDevice::open(const string& p)
{
  // 保留调用方传入的路径，后续各寿命槽位都打开这个目标。
  path = p;
  int r = 0, i = 0;
  dout(1) << __func__ << " path " << path << dendl;

  struct stat statbuf;
  bool is_block;
  // 先按路径判断能否在第一次打开时请求块设备独占。
  r = stat(path.c_str(), &statbuf);
  // 尚未取得描述符，保存错误后也可走统一清理出口。
  if (r != 0) {
    r = -errno;
    derr << __func__ << " stat got: " << cpp_strerror(r) << dendl;
    goto out_fail;
  }
  // 这里专门判断块设备类型，与后续跨平台的磁盘容量判断用途不同。
  is_block = (statbuf.st_mode & S_IFMT) == S_IFBLK;
  // 每种寿命提示单独打开文件，以免在请求之间反复修改同一描述符的提示。
  for (i = 0; i < WRITE_LIFE_MAX; i++) {
    int flags = 0;
    // 仅首个直接访问入口申请块设备独占，共享分配器的 BlueFS 可预先关闭独占。
    if (lock_exclusive && is_block && (i == 0)) {
      // If opening block device use O_EXCL flag. It gives us best protection,
      // as no other process can overwrite the data for as long as we are running.
      // For block devices ::flock is not enough,
      // since 2 different inodes with same major/minor can be locked.
      // Exclusion by O_EXCL works in containers too.
      flags |= O_EXCL;
    }
    // 直接访问入口供异步队列注册，也供同步直接读写使用。
    int fd = ::open(path.c_str(), O_RDWR | O_DIRECT | flags);
    // 保存首次打开错误，停止创建后续槽位。
    if (fd  < 0) {
      r = -errno;
      break;
    }
    // 先记录已取得的描述符，使配对打开失败时仍能回收它。
    fd_directs[i] = fd;

    // 同一提示另开页缓存入口，供缓冲读写使用。
    fd  = ::open(path.c_str(), O_RDWR | O_CLOEXEC);
    // 配对失败时当前槽位只持有直接访问描述符。
    if (fd  < 0) {
      r = -errno;
      break;
    }
    fd_buffereds[i] = fd;
  }

  // 只有所有槽位成对就绪才允许后续按提示索引。
  if (i != WRITE_LIFE_MAX) {
    derr << __func__ << " open got: " << cpp_strerror(r) << dendl;
    goto out_fail;
  }

// 支持寿命提示时跳过默认槽，任一组设置失败就让选取逻辑统一退回默认槽。
#if defined(F_SET_FILE_RW_HINT)
  for (i = WRITE_LIFE_NONE; i < WRITE_LIFE_MAX; i++) {
    // 让槽位索引与内核寿命提示值一致，直接写按该索引选文件。
    if (fcntl(fd_directs[i], F_SET_FILE_RW_HINT, &i) < 0) {
      r = -errno;
      break;
    }
    // 缓冲入口独立打开，必须在配对的描述符上设置同一提示。
    if (fcntl(fd_buffereds[i], F_SET_FILE_RW_HINT, &i) < 0) {
      r = -errno;
      break;
    }
  }
  if (i != WRITE_LIFE_MAX) {
    // 即使仅部分槽位设置失败，也不再依赖任何非默认槽位。
    enable_wrt = false;
    dout(0) << "ioctl(F_SET_FILE_RW_HINT) on " << path << " failed: " << cpp_strerror(r) << dendl;
  }
#endif

  // 本实现开启直接访问，单次操作仍可指定使用页缓存。
  dio = true;
  aio = cct->_conf->bdev_aio;
  // 不支持以关闭异步队列的配置启动，不能据此选择纯同步模式。
  if (!aio) {
    ceph_abort_msg("non-aio not supported");
  }

  // disable readahead as it will wreak havoc on our mix of
  // directio/aio and buffered io.
  // 在默认缓冲入口上建议随机访问，减少与直接访问交错时的预读。
  r = posix_fadvise(fd_buffereds[WRITE_LIFE_NOT_SET], 0, 0, POSIX_FADV_RANDOM);
  // 此接口直接返回正错误码，需取负后交给设备层。
  if (r) {
    r = -r;
    // 无可调预读的设备允许忽略该建议，其余错误终止打开。
    if (r == -ENODEV) {
      // posix_fadvise() is advisory. FreeBSD only implements it for
      // regular files and returns ENODEV for anything else, which includes
      // every disk device (disks are character devices there). There is no
      // readahead to tune, so this is a no-op, not a failure.
      dout(10) << __func__ << " posix_fadvise not supported on this device, "
               << "ignoring: " << cpp_strerror(r) << dendl;
      r = 0;
    } else {
      derr << __func__ << " posix_fadvise got: " << cpp_strerror(r) << dendl;
      goto out_fail;
    }
  }

  // 共享设备跳过建议锁，独占打开则连普通文件也要检查重复使用。
  if (lock_exclusive) {
    // We need to keep soft locking (via flock()) because O_EXCL does not work for regular files.
    // This is as good as we can get. Other processes can still overwrite the data,
    // but at least we are protected from mounting same device twice in ceph processes.
    // We also apply soft locking for block devices, as it populates /proc/locks. (see lslocks)
    // 先取得锁再读取容量并启动线程，锁失败时不发布可用设备。
    r = _lock();
    if (r < 0) {
      derr << __func__ << " failed to lock " << path << ": " << cpp_strerror(r)
	   << dendl;
      goto out_fail;
    }
  }

  // 后续范围检查和唤醒读取都依赖对齐后的容量及块大小。
  r = refresh_size();
  // 这里重新读取 errno 覆盖刷新函数的负返回值，两者未必一致。
  if (r < 0) {
    r = -errno;
    goto out_fail;
  }

  {
    // 借用默认缓冲描述符查询设备拓扑与调度属性。
    BlkDev blkdev_buffered(fd_buffereds[WRITE_LIFE_NOT_SET]);

    char partition[PATH_MAX], devname[PATH_MAX];
    // 分区或整盘名称任一解析失败就跳过其余设备能力探测。
    if ((r = blkdev_buffered.partition(partition, PATH_MAX)) ||
	(r = blkdev_buffered.wholedisk(devname, PATH_MAX))) {
      derr << "unable to get device name for " << path << ": "
	<< cpp_strerror(r) << dendl;
      // 未知介质按旋转设备处理，会影响自动排序策略。
      rotational = true;
    } else {
      dout(20) << __func__ << " devname " << devname << dendl;
      // 记录介质类型，供提交时决定是否按物理偏移排序。
      rotational = blkdev_buffered.is_rotational();
      // 设备能力与配置开关共同决定能否实际下发丢弃。
      support_discard = blkdev_buffered.support_discard();
      // 保存设备建议的最优传输大小，不改变已确定的块对齐粒度。
      optimal_io_size = blkdev_buffered.get_optimal_io_size();
      // 插件识别和底层设备枚举使用整盘名。
      this->devname = devname;
    }
  }

  // 派生设备可在属性就绪后补充检查，失败则尚未启动完成线程。
  r = _post_open();
  if (r < 0) {
    goto out_fail;
  }

  // 至少容纳一个完整块才启动队列，关闭时需要读取首块唤醒线程。
  if (size >= block_size) {
    // 用已打开的直接访问描述符初始化选定后端。
    r = _aio_start();
    // 正式初始化失败直接回退到描述符清理，不在此切换后端。
    if (r < 0) {
      goto out_fail;
    }
  } else {
    // 不足一块时关闭异步路径，通常容量刷新已先拒绝这种设备。
    aio = false;
  }

  // 设备能力已确定，此时才能决定需要多少丢弃线程。
  _discard_update_threads();

  dout(1) << __func__
	  << " size " << size
	  << " (0x" << std::hex << size << std::dec << ", "
	  << byte_u_t(size) << ")"
	  << " block_size " << block_size
	  << " (" << byte_u_t(block_size) << ")"
	  << " " << (rotational ? "rotational device," : "non-rotational device,")
      << " discard " << (support_discard ? "supported" : "not supported")
	  << dendl;
  return 0;

// 失败时按打开顺序回收有效前缀，关闭持锁描述符也会释放对应锁。
out_fail:
  for (i = 0; i < WRITE_LIFE_MAX; i++) {
    // 直接槽为空说明本轮及后续槽位均未打开。
    if (fd_directs[i] >= 0) {
      VOID_TEMP_FAILURE_RETRY(::close(fd_directs[i]));
      fd_directs[i] = -1;
    } else {
      break;
    }
    // 缓冲槽可能恰好打开失败，此时上面的配对描述符已经关闭。
    if (fd_buffereds[i] >= 0) {
      VOID_TEMP_FAILURE_RETRY(::close(fd_buffereds[i]));
      fd_buffereds[i] = -1;
    } else {
      break;
    }
  }
  return r;
}

// 从已解析的整盘名展开底层设备集合。
int KernelDevice::get_devices(std::set<std::string> *ls) const
{
  // 无法解析名称时不追加设备，仍允许调用方继续。
  if (devname.empty()) {
    return 0;
  }
  // 把映射设备所依赖的原始设备加入调用方集合。
  get_raw_devices(devname, ls);
  return 0;
}

// 重新读取已打开目标的字节容量，舍弃尾部无法组成整块的部分。
int KernelDevice::refresh_size()
{
  // 未打开或已关闭时不能借用默认槽位做容量查询。
  if (fd_directs.empty() || fd_directs[WRITE_LIFE_NOT_SET] < 0) {
    return -ENODEV;
  }

  struct stat st;
  // 查询实际打开的对象，避免路径后来改指其他目标。
  int r = ::fstat(fd_directs[WRITE_LIFE_NOT_SET], &st);
  // 状态查询失败时尚未改写块大小或容量。
  if (r < 0) {
    r = -errno;
    derr << __func__ << " fstat failed: " << cpp_strerror(r) << dendl;
    return r;
  }

  // Operate as though the block size is 4 KB.  The backing file
  // blksize doesn't strictly matter except that some file systems may
  // require a read/modify/write if we write something smaller than
  // it.
  // 范围校验统一采用配置的块字节数。
  block_size = cct->_conf->bdev_block_size;
  // 系统建议的传输粒度不同只记录差异，不据此重划设备。
  if (block_size != (unsigned)st.st_blksize) {
    dout(1) << __func__ << " backing device/file reports st_blksize "
	    << st.st_blksize << ", using bdev_block_size "
	    << block_size << " anyway" << dendl;
  }

  int64_t new_size = 0;

  // 磁盘节点的文件长度不能代表介质容量。
  if (is_disk(st)) {
    BlkDev blkdev(fd_directs[WRITE_LIFE_NOT_SET]);
    // 通过设备接口获取字节数，失败时保留原容量并返回查询错误。
    r = blkdev.get_size(&new_size);
    if (r < 0) {
      derr << __func__ << " ioctl failed: " << cpp_strerror(r) << dendl;
      return r;
    }
  } else {
    // 普通后备文件直接采用当前文件长度。
    new_size = st.st_size;
  }

  // round size down to an even block
  // 先写入向下对齐的容量，设备尾部不足整块的字节不参与后续读写。
  size = p2align(new_size, int64_t(block_size));
  // 对齐后为空则返回无效参数，此时容量字段已经更新。
  if (size <= 0) {
    derr << __func__ << " backing device/file has no usable size ("
         << new_size << " bytes)" << dendl;
    return -EINVAL;
  }
  return 0;
}

// 在上层结束业务访问后停止后台线程，最后释放设备入口。
void KernelDevice::close()
{
  dout(1) << __func__ << dendl;
  // 先让完成线程退出并撤销队列对文件的注册。
  _aio_stop();
  // 有登记的工作线程时等待它们结束，避免丢弃操作使用已关闭的文件。
  if (_discard_started()) {
    _discard_stop();
  }
  // 派生类清理时仍能使用两组描述符。
  _pre_close();

  // 释放探测阶段可能取得的扩展设备引用。
  extblkdev::release_device(ebd_impl);

  // 正常关闭要求每个槽位完整，逐对关闭后重置为无效值。
  for (int i = 0; i < WRITE_LIFE_MAX; i++) {
    ceph_assert(fd_directs[i] >= 0);
    VOID_TEMP_FAILURE_RETRY(::close(fd_directs[i]));
    fd_directs[i] = -1;

    // 缓冲入口独立打开，也须单独关闭。
    ceph_assert(fd_buffereds[i] >= 0);
    VOID_TEMP_FAILURE_RETRY(::close(fd_buffereds[i]));
    fd_buffereds[i] = -1;
  }
  path.clear();
}

int KernelDevice::collect_metadata(const string& prefix, map<string,string> *pm) const
{
  (*pm)[prefix + "support_discard"] = stringify((int)(bool)support_discard);
  (*pm)[prefix + "rotational"] = stringify((int)(bool)rotational);
  (*pm)[prefix + "size"] = stringify(get_size());
  (*pm)[prefix + "block_size"] = stringify(get_block_size());
  (*pm)[prefix + "optimal_io_size"] = stringify(get_optimal_io_size());
  (*pm)[prefix + "driver"] = "KernelDevice";
  if (rotational) {
    (*pm)[prefix + "type"] = "hdd";
  } else {
    (*pm)[prefix + "type"] = "ssd";
  }
  // if compression device detected, collect meta data for device
  // VDO specific meta data has moved into VDO plugin
  if (ebd_impl) {
    ebd_impl->collect_metadata(prefix, pm);
  }

  {
    string res_names;
    std::set<std::string> devnames;
    if (get_devices(&devnames) == 0) {
      for (auto& dev : devnames) {
	if (!res_names.empty()) {
	  res_names += ",";
	}
	res_names += dev;
      }
      if (res_names.size()) {
	(*pm)[prefix + "devices"] = res_names;
      }
    }
  }

  struct stat st;
  int r = ::fstat(fd_buffereds[WRITE_LIFE_NOT_SET], &st);
  if (r < 0)
    return -errno;
  if (is_disk(st)) {
    (*pm)[prefix + "access_mode"] = "blk";

    char buffer[1024] = {0};
    BlkDev blkdev{fd_buffereds[WRITE_LIFE_NOT_SET]};
    if (r = blkdev.partition(buffer, sizeof(buffer)); r) {
      (*pm)[prefix + "partition_path"] = "unknown";
    } else {
      (*pm)[prefix + "partition_path"] = buffer;
    }
    buffer[0] = '\0';
    if (r = blkdev.partition(buffer, sizeof(buffer)); r) {
      (*pm)[prefix + "dev_node"] = "unknown";
    } else {
      (*pm)[prefix + "dev_node"] = buffer;
    }
    if (!r) {
      return 0;
    }
    buffer[0] = '\0';
    blkdev.model(buffer, sizeof(buffer));
    (*pm)[prefix + "model"] = buffer;

    buffer[0] = '\0';
    blkdev.dev(buffer, sizeof(buffer));
    (*pm)[prefix + "dev"] = buffer;

    // nvme exposes a serial number
    buffer[0] = '\0';
    blkdev.serial(buffer, sizeof(buffer));
    (*pm)[prefix + "serial"] = buffer;

    // numa
    int node;
    r = blkdev.get_numa_node(&node);
    if (r >= 0) {
      (*pm)[prefix + "numa_node"] = stringify(node);
    }
  } else {
    (*pm)[prefix + "access_mode"] = "file";
    (*pm)[prefix + "path"] = path;
  }
  return 0;
}

// 将物理用量查询委托给已识别的扩展设备插件。
int KernelDevice::get_ebd_state(ExtBlkDevState &state) const
{
  // use compression driver plugin to determine physical size and availability
  // VDO specific get_thin_utilization has moved into VDO plugin
  // 只有探测成功后才能按插件语义解释物理空间。
  if (ebd_impl) {
    return ebd_impl->get_state(state);
  }
  // 未绑定插件时不能用逻辑容量冒充物理用量。
  return -ENOENT;
}

// 按内核设备名查找插件并返回其标识。
int KernelDevice::detect_ebd(std::string& id)
{
  // check if any extended block device plugin recognizes this device
  // detect_vdo has moved into the VDO plugin
  // 复用此前命中的插件，未命中时允许再次探测。
  if (!ebd_impl) {
    // 探测结果写入设备成员，供后续查询和关闭共用。
    int rc = extblkdev::detect_device(cct, devname, ebd_impl);
    if (rc != 0) {
      dout(20) << __func__ << " no plugin volume maps to " << devname << dendl;
    }
  }
  // 以是否实际取得插件引用决定能否查询标识。
  if (ebd_impl) {
    return ebd_impl->get_plugin_id(id);
  }
  // 未取得引用时统一报告未找到插件。
  return -ENOENT;
}

// 按缓冲模式和寿命提示选择已打开的文件，无提示能力时忽略上层传值。
int KernelDevice::choose_fd(bool buffered, int write_hint) const
{
// 编译期缺少提示接口或运行期设置失败时都只使用默认槽。
#if defined(F_SET_FILE_RW_HINT)
  if (!enable_wrt)
    write_hint = WRITE_LIFE_NOT_SET;
#else
  // Without WRITE_LIFE capabilities, only one file is used.
  // And rocksdb sets this value also to > 0, so we need to catch this here
  // instead of trusting rocksdb to set write_hint.
  write_hint = WRITE_LIFE_NOT_SET;
#endif
  // 缓冲选项独立于寿命提示，直接访问组才注册到异步队列。
  return buffered ? fd_buffereds[write_hint] : fd_directs[write_hint];
}

// 合并并发刷盘请求，确保观察到完成的调用者等待相应数据同步结束。
int KernelDevice::flush()
{
  // protect flush with a mutex.  note that we are not really protecting
  // data here.  instead, we're ensuring that if any flush() caller
  // sees that io_since_flush is true, they block any racing callers
  // until the flush is observed.  that allows racing threads to be
  // calling flush while still ensuring that *any* of them that got an
  // aio completion notification will not return before that aio is
  // stable on disk: whichever thread sees the flag first will block
  // followers until the aio is stable.
  // 锁覆盖标志检查和整个同步调用，后来的线程不能趁标志已清零提前返回。
  std::lock_guard l(flush_mutex);

  bool expect = true;
  // 仅认领已置位的完成标志，清零后新到的完成会再次置位。
  if (!io_since_flush.compare_exchange_strong(expect, false)) {
    dout(10) << __func__ << " no-op (no ios since last flush), flag is "
	     << (int)io_since_flush.load() << dendl;
    // 未认领到新完成时，持锁的前一个刷盘者也已经退出。
    return 0;
  }

  dout(10) << __func__ << " start" << dendl;
  if (cct->_conf->bdev_inject_crash) {
    ++injecting_crash;
    // sleep for a moment to give other threads a chance to submit or
    // wait on io that races with a flush.
    derr << __func__ << " injecting crash. first we sleep..." << dendl;
    sleep(cct->_conf->bdev_inject_crash_flush_delay);
    derr << __func__ << " and now we die" << dendl;
    cct->_log->flush();
    _exit(1);
  }
  utime_t start = ceph_clock_now();
  // 同一目标的不同寿命槽共用默认直接访问描述符执行数据同步。
  int r = ::fdatasync(fd_directs[WRITE_LIFE_NOT_SET]);
  utime_t end = ceph_clock_now();
  utime_t dur = end - start;
  // 同步失败时无法兑现已完成写入的持久性要求，进程直接终止。
  if (r < 0) {
    r = -errno;
    derr << __func__ << " fdatasync got: " << cpp_strerror(r) << dendl;
    ceph_abort();
  }
  dout(5) << __func__ << " in " << dur << dendl;;
  return r;
}

// 先确认后端能够接收请求，再让完成线程进入轮询。
int KernelDevice::_aio_start()
{
  // 仅启用异步访问的设备需要建立队列和线程。
  if (aio) {
    dout(10) << __func__ << dendl;
// 使用 POSIX AIO 时先核对向量段数和进程队列下限，检查失败直接拒绝启动。
#if defined(HAVE_POSIXAIO)
    // FreeBSD's POSIX AIO limits are sysctls whose defaults are far below
    // what an OSD submits. vfs.aio.max_buf_aio counts iovecs and must
    // cover an aio_writev() of up to IOV_MAX segments.
    // vfs.aio.max_aio_queue_per_proc is per process, and an OSD opens at
    // least two KernelDevices with their own queue of
    // bdev_aio_max_queue_depth (BlueStore's block device, and BlueFS
    // opening the same device again), plus one more for each separate
    // db or wal device. If a limit is too low, submissions fail with
    // EAGAIN until submit_batch() gives up and aio_submit() asserts, so
    // refuse to start with a clear message instead.
    // vfs.aio.max_aio_queue is system-wide and shared by all OSDs on the
    // host, so it cannot be checked per process.
    // 将读取系统限制失败与限额不足区分开，前者保留系统错误。
    auto check_sysctl = [this, func = __func__](const char *name,
                                                int needed,
                                                const char *hint) {
      int value = 0;
      size_t len = sizeof(value);
      // 查询指定限制的当前整数值，不修改内核配置。
      if (::sysctlbyname(name, &value, &len, nullptr, 0) < 0) {
        int r = -errno;
        derr << func << " sysctl " << name << " failed: "
             << cpp_strerror(r) << dendl;
        return r;
      }
      // 低于启动下限就返回无效参数，避免运行中反复耗尽提交重试。
      if (value < needed) {
        derr << func << " " << name << " is " << value
             << ", but at least " << needed << " is required; raise it"
             << " with 'sysctl " << name << "=" << needed << "'"
             << hint << dendl;
        return -EINVAL;
      }
      return 0;
    };
    int depth = static_cast<int>(cct->_conf->bdev_aio_max_queue_depth);
    // 单个向量请求可能用满允许的段数。
    int r = check_sysctl("vfs.aio.max_buf_aio", IOV_MAX, "");
    // 首项通过后再按两个设备队列的深度估算进程最低需求。
    if (r == 0) {
      r = check_sysctl("vfs.aio.max_aio_queue_per_proc", 2 * depth,
                       " (each OSD opens its block device twice; add "
                       "bdev_aio_max_queue_depth for each separate db or "
                       "wal device)");
    }
    // 只有两项限制都满足才初始化事件队列。
    if (r == 0) {
      r = io_queue->init(fd_directs);
      if (r < 0) {
        derr << __func__ << " aio queue init (kqueue) failed: "
             << cpp_strerror(r) << dendl;
      }
    }
    // 检查或初始化失败时都不创建完成线程。
    if (r < 0) {
      return r;
    }
#else
    // 只传直接访问描述符，环后端会按该数组注册固定文件。
    int r = io_queue->init(fd_directs);
    // 初始化错误原样返回给打开路径，资源暂缺也不在此循环重试。
    if (r < 0) {
      if (r == -EAGAIN) {
        derr << __func__ << " io_setup(2) failed with EAGAIN; "
             << "try increasing /proc/sys/fs/aio-max-nr" << dendl;
      } else {
        derr << __func__ << " io_setup(2) failed: " << cpp_strerror(r) << dendl;
      }
      return r;
    }
#endif
    // 队列就绪后启动收割线程，避免访问未初始化的后端。
    aio_thread.create("bstore_aio");
  }
  return 0;
}

// 请求轮询循环退出，用一次实际读取缩短阻塞等待。
void KernelDevice::_aio_stop()
{
  // 未启用异步队列时没有线程需要唤醒。
  if (aio) {
    dout(10) << __func__ << dendl;
    // 先设置退出标志，轮询线程在下一轮开始时检查它。
    aio_stop = true;

    // 临时上下文不带业务回调，栈上对象保留到线程退出和队列关闭之后。
    IOContext wakeup_ctx(cct, nullptr, false);
    bufferlist bl;
    // 准备首个完整块的读取，结果仅用于唤醒等待。
    aio_read(0, block_size, &bl, &wakeup_ctx);
    // 将唤醒请求真正送入队列，单纯准备请求不会产生完成事件。
    aio_submit(&wakeup_ctx);

    // 等待轮询者停止访问队列，这里没有逐笔等待业务请求。
    aio_thread.join();

    if (cct->_conf->bdev_debug_aio) {
      for (auto& i: wakeup_ctx.running_aios) {
	debug_aio_unlink(i);
      }
    }

    // 清除退出标志后拆除后端，设备描述符仍由外层关闭。
    aio_stop = false;
    io_queue->shutdown();
  }
}

// 根据在线配置和实际设备能力调整丢弃线程数。
void KernelDevice::_discard_update_threads(bool discard_stop)
{
  // 在同一把锁下比较线程列表和目标数量，并同步发布停止标志。
  std::unique_lock l(discard_lock);

  // 当前数量只包含还登记在列表中的线程。
  uint64_t oldcount = discard_threads.size();
  uint64_t newcount = cct->_conf.get_val<uint64_t>("bdev_async_discard_threads");
  // 显式数量为零时仍检查旧布尔开关，开启则保留一个线程。
  if (newcount == 0) {
    //backward compatibility mode to make sure legacy "bdev_async_discard" is
    // taken into account if set.
    newcount = cct->_conf.get_val<bool>("bdev_async_discard") ? 1 : 0;
  }
  // 关闭功能、硬件不支持或正在停机都优先于配置的线程数。
  if (!cct->_conf.get_val<bool>("bdev_enable_discard") || !support_discard || discard_stop) {
    newcount = 0;
  }

  // Increase? Spawn now, it's quick
  // 扩容只创建差额，已有线程继续使用同一队列。
  if (newcount > oldcount) {
    dout(10) << __func__ << " starting " << (newcount - oldcount) << " additional discard threads" << dendl;
    // 预留目标容量后逐个加入并启动新线程。
    discard_threads.reserve(newcount);
    for(uint64_t i = oldcount; i < newcount; i++)
    {
      // All threads created with the same name
      // 先登记线程对象再启动，工作入口也要取得丢弃锁才能领任务。
      discard_threads.emplace_back(new DiscardThread(this));
      discard_threads.back()->create("bstore_discard");
    }
  // Decrease? Signal threads after telling them to stop
  // 缩容单独保留将退出的对象，离开共享列表后仍需等待它们。
  } else if (newcount < oldcount) {
    std::vector<DiscardThread*> discard_threads_to_stop;
    dout(10) << __func__ << " stopping " << (oldcount - newcount) << " existing discard threads" << dendl;

    // Signal the last threads to quit, and stop tracking them
    // 从尾部选出多余线程，标记后暂不销毁对象。
    for(uint64_t i = oldcount; i > newcount; i--) {
      discard_threads[i-1]->stop = true;
      discard_threads_to_stop.push_back(discard_threads[i-1]);
    }
    // 唤醒正在等待新区间的线程，让它们检查退出条件。
    discard_cond.notify_all();
    // 缩短列表后，退出者能判断是否还有其他线程负责清空余量。
    discard_threads.resize(newcount);
    // 等待前释放锁，否则退出者无法回到循环检查停止标志。
    l.unlock();
    // 每个线程退出后才释放其自身还会访问的对象。
    for (auto t : discard_threads_to_stop) {
      t->join();
      delete t;
    }
  }
  logger->set(l_blk_kernel_discard_threads, discard_threads.size());
}

// 关闭设备时忽略配置中的目标线程数。
void KernelDevice::_discard_stop()
{
  dout(10) << __func__ << dendl;
  // 强制缩至零并等待移出的线程结束。
  _discard_update_threads(true);
  dout(10) << __func__ << " stopped" << dendl;
}

// 查询当前是否有登记的丢弃线程，返回后不再持锁。
bool KernelDevice::_discard_started()
{
  // 与增减线程共用锁，查询本身不预留工作线程。
  std::unique_lock l(discard_lock);
  return !discard_threads.empty();
}

// 等待已接收的异步丢弃处理完毕，包括上层释放回调。
void KernelDevice::discard_drain()
{
  dout(10) << __func__ << dendl;
  // 持锁查看共享队列和本地在途计数，避免漏掉刚被领走的批次。
  std::unique_lock l(discard_lock);
  // 被唤醒后重新检查两个条件，其他线程可能仍持有本地批次。
  while (!discard_queued.empty() || (discard_running > 0)) {
    // 告知工作线程下次发现队列为空时需要广播。
    need_notify = true;
    // 等待期间释放锁，让工作线程能领取任务或递减在途计数。
    discard_cond.wait(l);
  }
}

// 列出允许按设备错误处理的负错误码，是否向上返回还取决于上下文。
static bool is_expected_ioerr(const int r)
{
  // https://lxr.missinglinkelectronics.com/linux+v4.15/block/blk-core.c#L135
  return (r == -EOPNOTSUPP || r == -ETIMEDOUT || r == -ENOSPC ||
	  r == -ENOLINK || r == -EREMOTEIO || r == -EAGAIN || r == -EIO ||
	  r == -ENODATA || r == -EILSEQ || r == -ENOMEM ||
#if defined(__linux__)
	  r == -EREMCHG || r == -EBADE
#elif defined(__FreeBSD__)
	  r == - BSM_ERRNO_EREMCHG || r == -BSM_ERRNO_EBADE
#endif
	  );
}

// 按完成项找回所属上下文，在通知上层前核对结果并更新刷盘标志。
void KernelDevice::_aio_thread()
{
  dout(10) << __func__ << " start" << dendl;
  int inject_crash_count = 0;
  // 每轮开始检查停止请求，已取回的这一批仍会逐项处理。
  while (!aio_stop) {
    dout(40) << __func__ << " polling" << dendl;
    // 本轮最多取回配置数量的请求，完成数组按该上限分配。
    int max = cct->_conf->bdev_aio_reap_max;
    aio_t *aio[max];
    // 等待时间以毫秒计，返回零只表示本轮没有取到结果。
    int r = io_queue->get_next_completed(cct->_conf->bdev_aio_poll_ms,
					 aio, max);
    // 队列收割本身失败时无法按请求分发，直接终止进程。
    if (r < 0) {
      derr << __func__ << " got " << cpp_strerror(r) << dendl;
      ceph_abort_msg("got unexpected error from io_getevents");
    }
    // 正数是本轮完成条数，单笔读写结果另存在请求中。
    if (r > 0) {
      dout(30) << __func__ << " got " << r << " completed aios" << dendl;
      // 同批结果可来自不同上下文，不能按提交批次统一通知。
      for (int i = 0; i < r; ++i) {
	// 从后端保存的私有指针找回计数和错误归属。
	IOContext *ioc = static_cast<IOContext*>(aio[i]->priv);
	_aio_log_finish(ioc, aio[i]->offset, aio[i]->length);
	if (aio[i]->queue_item.is_linked()) {
	  std::lock_guard l(debug_queue_lock);
	  debug_aio_unlink(*aio[i]);
	}

	// set flag indicating new ios have completed.  we do this *before*
	// any completion or notifications so that any user flush() that
	// follows the observed io completion will include this io.  Note
	// that an earlier, racing flush() could observe and clear this
	// flag, but that also ensures that the IO will be stable before the
	// later flush() occurs.
	// 读写完成都会置位，先于回调和唤醒使随后发起的刷盘能观察到它。
	io_since_flush.store(true);

	// 从当前节点读取实际字节数或负错误码。
	long r = aio[i]->get_return_value();
        // 单项失败先决定能否交给上层，再参与完成计数。
        if (r < 0) {
          derr << __func__ << " got r=" << r << " (" << cpp_strerror(r) << ")"
	       << dendl;
          // 只有上下文允许且错误在已知集合内才转换为统一的设备错误。
          if (ioc->allow_eio && is_expected_ioerr(r)) {
            derr << __func__ << " translating the error to EIO for upper layer"
		 << dendl;
            // 将失败保存在共享上下文里，后续成功项不会把它清零。
            ioc->set_return_value(-EIO);
          } else {
	    // 已知设备错误若不允许上报，则记录出错范围并终止。
	    if (is_expected_ioerr(r)) {
	      note_io_error_event(
		devname.c_str(),
		path.c_str(),
		r,
#if defined(HAVE_POSIXAIO)
                aio[i]->aio.aio_lio_opcode,
#else
                aio[i]->iocb.aio_lio_opcode,
#endif
		aio[i]->offset,
		aio[i]->length);
	      ceph_abort_msg(
		"Unexpected IO error. "
		"This may suggest a hardware issue. "
		"Please check your kernel log!");
	    }
	    // 未列入可识别集合的错误也不能继续走完成通知。
	    ceph_abort_msg(
	      "Unexpected IO error. "
	      "This may suggest HW issue. Please check your dmesg!");
          }
        // 非负结果必须精确等于请求长度，异步短读写不会在此补交。
        } else if (aio[i]->length != (uint64_t)r) {
          derr << "aio to 0x" << std::hex << aio[i]->offset
	       << "~" << aio[i]->length << std::dec
               << " but returned: " << r << dendl;
          ceph_abort_msg("unexpected aio return value: does not match length");
        }

        dout(10) << __func__ << " finished aio " << aio[i] << " r " << r
                 << " ioc " << ioc
                 << " with " << (ioc->num_running.load() - 1)
                 << " aios left" << dendl;

	// NOTE: once num_running and we either call the callback or
	// call aio_wake we cannot touch ioc or aio[] as the caller
	// may free it.
	// 私有参数非空的上下文走回调路径，由最后完成的一项触发。
	if (ioc->priv) {
	  // 每个请求只扣一次运行计数，尚有其他请求时不通知。
	  if (--ioc->num_running == 0) {
	    // 回调可能立即释放上下文和请求，本轮之后不能再访问它们。
	    aio_callback(aio_callback_priv, ioc->priv);
	  }
	} else {
          // 无私有参数时由上下文在等待锁内减计数，归零才广播给等待者。
          ioc->try_aio_wake();
	}
      }
    }
    if (cct->_conf->bdev_debug_aio) {
      utime_t now = ceph_clock_now();
      std::lock_guard l(debug_queue_lock);
      if (debug_oldest) {
	if (debug_stall_since == utime_t()) {
	  debug_stall_since = now;
	} else {
	  if (cct->_conf->bdev_debug_aio_suicide_timeout) {
            utime_t cutoff = now;
	    cutoff -= cct->_conf->bdev_debug_aio_suicide_timeout;
	    if (debug_stall_since < cutoff) {
	      derr << __func__ << " stalled aio " << debug_oldest
		   << " since " << debug_stall_since << ", timeout is "
		   << cct->_conf->bdev_debug_aio_suicide_timeout
		   << "s, suicide" << dendl;
	      ceph_abort_msg("stalled aio... buggy kernel or bad device?");
	    }
	  }
	}
      }
    }
    if (cct->_conf->bdev_inject_crash) {
      ++inject_crash_count;
      if (inject_crash_count * cct->_conf->bdev_aio_poll_ms / 1000 >
	  cct->_conf->bdev_inject_crash + cct->_conf->bdev_inject_crash_flush_delay) {
	derr << __func__ << " bdev_inject_crash trigger from aio thread"
	     << dendl;
	cct->_log->flush();
	_exit(1);
      }
    }
  }
  dout(10) << __func__ << " end" << dendl;
}

// 快速关闭时允许上层取走未领取区间，已领取批次仍须等待排空。
void KernelDevice::swap_discard_queued(interval_set<uint64_t>& other)
{
  // 与工作线程领批共用一把锁，避免同一区间被双方同时接手。
  std::unique_lock l(discard_lock);
  // 只交换区间集合，工作线程本地批次和在途计数不变。
  discard_queued.swap(other);
}

// 从共享队列分批领取字节区间，锁外执行设备操作和分配器回调。
void KernelDevice::_discard_thread(DiscardThread* thr)
{
  dout(10) << __func__ << " thread " << thr << " start" << dendl;

  // Thread-local list of processing discards
  // 线程独占本地集合，回调返回后才清空并用于下一轮。
  interval_set<uint64_t> discard_processing;

  // 持锁进入领取循环，所有线程按同一份待领集合分工。
  std::unique_lock l(discard_lock);
  discard_cond.notify_all();

  while (true) {
    // 上一批必须已交回上层，避免旧区间重复释放。
    ceph_assert(discard_processing.empty());
    // 共享队列为空时才进入空闲等待或直接退出。
    if (discard_queued.empty()) {
      // 已请求停止且无余量时无需再等新任务。
      if (thr->stop)
	break;
      dout(20) << __func__ << " sleep" << dendl;
      // 有排空者等待时广播，由等待者复查其他线程是否也已完成。
      if (need_notify) {
        discard_cond.notify_all(); // for the thread trying to drain...
        // 清除本次通知请求，未排空的等待者会重新登记。
        need_notify = false;
      }
      // 等待释放共享锁，唤醒后回到循环重新检查队列和停止状态。
      discard_cond.wait(l);
      dout(20) << __func__ << " wake" << dendl;
    } else {
      // If there are non-stopped discard threads and we have been requested
      // to stop, do so now. Otherwise, we need to proceed because
      // discard_queued is non-empty and at least one thread is needed to
      // drain it.
      // 有其他线程留守才允许带着余量退出，全部停止时仍需把队列领完。
      if (thr->stop && !discard_threads.empty())
        break;

      if (cct->_conf->bdev_debug_discard_sleep > 0)
        std::this_thread::sleep_for(std::chrono::milliseconds(cct->_conf->bdev_debug_discard_sleep));

      // Limit local processing to MAX_LOCAL_DISCARD items.
      // This will allow threads to work in parallel
      //      instead of a single thread taking over the whole discard_queued.
      // It will also allow threads to finish in a timely manner.
      // 每轮最多领取三十二个区间，单个区间仍可在设备层继续按字节拆分。
      constexpr unsigned MAX_LOCAL_DISCARD = 32;
      unsigned count = 0;
      size_t bytes_discarded = 0;
      // 从队首逐项转移，达到批量上限或队列耗尽就停止。
      for (auto it = discard_queued.begin();
           it != discard_queued.end() && count < MAX_LOCAL_DISCARD;
           ++count) {
        // 先记到本地集合，再累计本轮从共享队列移出的字节数。
        discard_processing.insert(it.get_start(), it.get_len());
	bytes_discarded += it.get_len();
        // 删除已领取区间并用返回的后继继续遍历。
        it = discard_queued.erase(it);
      }
      // 排队统计在领走时扣除，不等设备操作结束。
      discard_queue_bytes -= bytes_discarded;
      discard_queue_length = discard_queued.num_intervals();

      // there are multiple active threads -> must use a counter instead of a flag
      // 解锁前登记在途批次，避免排空者在队列刚清空时提前返回。
      discard_running ++;
      // 慢速设备调用和上层回调都不占用队列锁。
      l.unlock();
      dout(20) << __func__ << " finishing" << dendl;
      // 对本批每段分别尝试丢弃，单段返回错误也继续处理后续区间。
      for (auto p = discard_processing.begin(); p != discard_processing.end(); ++p) {
        _discard(p.get_start(), p.get_len());
      }
      logger->inc(l_blk_kernel_device_discard_op, discard_processing.num_intervals());

      // 把整批区间借给上层归还分配器，回调不携带设备丢弃结果。
      discard_callback(discard_callback_priv, static_cast<void*>(&discard_processing));
      // 回调返回后立即清空本地集合，接收方不能保留其地址供以后使用。
      discard_processing.clear();
      // 重新持锁后才结束本批记账，排空等待覆盖回调执行时间。
      l.lock();
      discard_running --;
      // 每次领批只能对应一次计数递减。
      ceph_assert(discard_running >= 0);
    }
  }

  dout(10) << __func__ << " thread " << thr << " finish" << dendl;
}

// this is private and is expected that the caller checks that discard
// threads are running via _discard_started()
// 在共享队列当前负载允许时接收整组区间，拒绝时由调用方负责释放。
bool KernelDevice::_queue_discard(interval_set<uint64_t> &to_release)
{
  // 空集合没有可交给工作线程的任务。
  if (to_release.empty())
    return false;

  auto max_pending = cct->_conf->bdev_async_discard_max_pending;

  // 将限额判断、插入与排队统计更新放在同一临界区。
  std::lock_guard l(discard_lock);

  // 区间上限为零时不检查数量，正上限只比较加入前的队列。
  if (max_pending > 0 && discard_queued.num_intervals() >= max_pending) {
    // 达到上限仍唤醒一个消费者，但不接收本批。
    discard_cond.notify_one();
    return false;
  }

  // 字节门槛也只看现有积压，本次插入后总量可能超过门槛。
  if(discard_queue_bytes >= cct->_conf->bdev_discard_max_bytes) {
    discard_cond.notify_one();
    return false;
  }

  // 将区间并入共享集合，调用方返回后可以清空自己的副本。
  discard_queued.insert(to_release);

  size_t discarded_bytes = 0;
  // 逐段累加本次传入的字节数，独立于合并后的区间个数。
  for(auto p = to_release.begin(); p != to_release.end(); ++p){
    discarded_bytes += p.get_len();
  }
  discard_queue_bytes += discarded_bytes;

  // 相邻范围可能合并，因此重新读取共享集合中的区间数。
  discard_queue_length = discard_queued.num_intervals();

  // 通知一个工作线程领取任务，返回真后释放责任转到异步路径。
  discard_cond.notify_one();
  return true;
}

// return true only if discard was queued, so caller won't have to do
// alloc->release, otherwise return false
// 尝试丢弃待释放范围，用返回值告诉上层是否还要自行归还空间。
bool KernelDevice::try_discard(interval_set<uint64_t> &to_release,
                               bool async,
                               bool force)
{
  // 强制模式只能越过配置开关，设备仍须支持丢弃。
  if (!support_discard || !(force || cct->_conf->bdev_enable_discard))
    return false;

  // 请求异步且已有工作线程时才尝试排队。
  if (async && _discard_started()) {
    // 队列拒绝时直接返回假，不再改为同步下发。
    return _queue_discard(to_release);
  } else {
    // 指定同步或没有工作线程时，在当前线程逐段尝试丢弃。
    for (auto p = to_release.begin(); p != to_release.end(); ++p) {
      _discard(p.get_start(), p.get_len());
    }
    logger->inc(l_blk_kernel_device_discard_op, to_release.num_intervals());
  }
  // 同步丢弃即使成功也没有后续回调，调用方仍要释放区间。
  return false;
}

void KernelDevice::collect_alerts(osd_alert_list_t& alerts, const std::string& device_name)
{
  BlockDevice::collect_alerts(alerts, device_name);
  if (ebd_impl) {
    ebd_impl->collect_alerts(alerts);
  }
}

void KernelDevice::_aio_log_start(
  IOContext *ioc,
  uint64_t offset,
  uint64_t length)
{
  dout(20) << __func__ << " 0x" << std::hex << offset << "~" << length
	   << std::dec << dendl;
  if (cct->_conf->bdev_debug_inflight_ios) {
    std::lock_guard l(debug_lock);
    if (debug_inflight.intersects(offset, length)) {
      derr << __func__ << " inflight overlap of 0x"
	   << std::hex
	   << offset << "~" << length << std::dec
	   << " with " << debug_inflight << dendl;
      ceph_abort();
    }
    debug_inflight.insert(offset, length);
  }
}

void KernelDevice::debug_aio_link(aio_t& aio)
{
  if (debug_queue.empty()) {
    debug_oldest = &aio;
  }
  debug_queue.push_back(aio);
}

void KernelDevice::debug_aio_unlink(aio_t& aio)
{
  if (aio.queue_item.is_linked()) {
    debug_queue.erase(debug_queue.iterator_to(aio));
    if (debug_oldest == &aio) {
      auto age = cct->_conf->bdev_debug_aio_log_age;
      if (age && debug_stall_since != utime_t()) {
        utime_t cutoff = ceph_clock_now();
	cutoff -= age;
	if (debug_stall_since < cutoff) {
	  derr << __func__ << " stalled aio " << debug_oldest
		<< " since " << debug_stall_since << ", timeout is "
		<< age
		<< "s" << dendl;
	}
      }

      if (debug_queue.empty()) {
	debug_oldest = nullptr;
      } else {
	debug_oldest = &debug_queue.front();
      }
      debug_stall_since = utime_t();
    }
  }
}

void KernelDevice::_aio_log_finish(
  IOContext *ioc,
  uint64_t offset,
  uint64_t length)
{
  dout(20) << __func__ << " " << aio << " 0x"
	   << std::hex << offset << "~" << length << std::dec << dendl;
  if (cct->_conf->bdev_debug_inflight_ios) {
    std::lock_guard l(debug_lock);
    debug_inflight.erase(offset, length);
  }
}

// 把当前待发请求整体移入运行链表，并仅向后端提交本次新增的区间。
void KernelDevice::aio_submit(IOContext *ioc)
{
  dout(20) << __func__ << " ioc " << ioc
	   << " pending " << ioc->num_pending.load()
	   << " running " << ioc->num_running.load()
	   << dendl;

  // 缓冲写可能已同步完成，没有待发节点就无需调用队列。
  if (ioc->num_pending.load() == 0) {
    return;
  }

  // Resolve auto here because the config observer can run during device
  // detection.
  // 每批只读取一次配置，设备探测完成后再解释自动模式。
  const auto sort_mode = sort_io_mode.load(std::memory_order_relaxed);
  // 强制开启时总是排序，自动模式仅为旋转介质排序。
  if (sort_mode == sort_io_t::ON ||
      (sort_mode == sort_io_t::AUTO && rotational)) {
    // BlueStore queues reads in blob order. Sorting by offset helps
    // adjacent reads merge.
    // list::sort() relinks nodes, preserving each iocb's iovec pointer.
    // 按设备字节偏移重排节点，保留节点内已准备好的向量地址。
    ioc->pending_aios.sort([](const aio_t& a, const aio_t& b) {
      return a.offset < b.offset;
    });
  }

  // move these aside, and get our end iterator position now, as the
  // aios might complete as soon as they are submitted and queue more
  // wal aio's.
  // 原运行链表的首项作为本批尾后边界，避免重新提交旧节点。
  list<aio_t>::iterator e = ioc->running_aios.begin();
  // 只转移链表节点，后端回传的请求地址在移交后仍有效。
  ioc->running_aios.splice(e, ioc->pending_aios);

  // 提交前先把整批计入运行数，防止首个快速完成的请求过早触发回调。
  int pending = ioc->num_pending.load();
  ioc->num_running += pending;
  // 待发计数与链表一起清空，当前提交者独占这批待发节点。
  ioc->num_pending -= pending;
  // 若仍有待发项，说明本次计数移交与链表边界不一致。
  ceph_assert(ioc->num_pending.load() == 0);  // we should be only thread doing this
  ceph_assert(ioc->pending_aios.size() == 0);

  if (cct->_conf->bdev_debug_aio) {
    list<aio_t>::iterator p = ioc->running_aios.begin();
    while (p != e) {
      dout(30) << __func__ << " " << *p << dendl;
      std::lock_guard l(debug_queue_lock);
      debug_aio_link(*p++);
    }
  }

  // 向后端传递上下文本身，完成时再从中取得业务私有参数。
  void *priv = static_cast<void*>(ioc);
  // 退避上限和初始微秒数供支持重试的后端使用，环后端不消费这些参数。
  int retry_max = cct->_conf->bdev_aio_submit_retry_max;
  int initial_delay_us = cct->_conf->bdev_aio_submit_retry_initial_delay_us;
  dout(20) << __func__
	   << " bdev_aio_submit_retry_max " << retry_max
	   << " bdev_aio_submit_retry_initial_delay_us " << initial_delay_us
	   << dendl;
  int r, retries = 0;
  // 只提交新移入的半开区间，调用期间请求就可能完成并被释放。
  r = io_queue->submit_batch(ioc->running_aios.begin(), e,
			     priv, &retries, retry_max, initial_delay_us);

  if (retries)
    derr << __func__ << " retries " << retries << dendl;
  // 此处只检查负值，环后端返回零或部分提交数时没有补交剩余节点。
  if (r < 0) {
    derr << " aio submit got " << cpp_strerror(r) << dendl;
    // 整批已记入运行数，提交失败没有撤销记账的恢复路径。
    ceph_assert(r == 0);
  }
}

// 在当前线程执行向量写，按实际写入量推进，全部成功才标记需要刷盘。
int KernelDevice::_sync_write(uint64_t off, bufferlist &bl, bool buffered, int write_hint)
{
  // 保留最初的总字节数，缓冲写回时仍需覆盖整个原始范围。
  uint64_t len = bl.length();
  dout(5) << __func__ << " 0x" << std::hex << off << "~" << len
	  << std::dec << " " << buffermode(buffered) << dendl;
  if (cct->_conf->bdev_inject_crash &&
      rand() % cct->_conf->bdev_inject_crash == 0) {
    derr << __func__ << " bdev_inject_crash: dropping io 0x" << std::hex
	 << off << "~" << len << std::dec << dendl;
    ++injecting_crash;
    return 0;
  }
  vector<iovec> iov;
  // 将缓冲链展开成独立的向量描述，续写时可直接调整段首。
  bl.prepare_iov(&iov);

  // 分别跟踪剩余字节、下次设备偏移和首个未写完的向量下标。
  auto left = len;
  auto o = off;
  size_t idx = 0;
  do {
    // 从未写完的首段开始提交，整个循环沿用同一缓冲方式与寿命提示。
    auto r = ::pwritev(choose_fd(buffered, write_hint),
      &iov[idx], iov.size() - idx, o);

    // 失败立即返回负错误码，此前已写入的前缀不会回滚。
    if (r < 0) {
      r = -errno;
      derr << __func__ << " pwritev error: " << cpp_strerror(r) << dendl;
      return r;
    }
    // 只按实际写入量移动设备位置，短写时还有尾部需要补写。
    o += r;
    left -= r;
    // 仍有剩余时把此次写入量换算成下一次的向量起点。
    if (left) {
      // skip fully processed IOVs
      // 逐个越过完全写完的段，剩下的数值就是段内进度。
      while (idx < iov.size() && (size_t)r >= iov[idx].iov_len) {
        r -= iov[idx++].iov_len;
      }
      // update partially processed one if any
      // 落在段中间时必须保留尚未写入的后缀。
      if (r) {
        ceph_assert(idx < iov.size());
        ceph_assert((size_t)r < iov[idx].iov_len);
        // 同步推进内存首地址并缩短长度，避免下一轮重写前缀。
        iov[idx].iov_base = static_cast<char*>(iov[idx].iov_base) + r;
        iov[idx].iov_len -= r;
        r = 0;
      }
      ceph_assert(r == 0);
    }
  // 直到字节余量归零才进入写回阶段。
  } while (left);

// 支持范围写回时对缓冲写发起并等待整段回写，最终数据同步仍由刷盘完成。
#ifdef HAVE_SYNC_FILE_RANGE
  if (buffered) {
    // initiate IO and wait till it completes
    // 用原始偏移和总长度覆盖所有短写轮次，等待既有和新发起的回写。
    auto r = ::sync_file_range(fd_buffereds[WRITE_LIFE_NOT_SET], off, len, SYNC_FILE_RANGE_WRITE|SYNC_FILE_RANGE_WAIT_AFTER|SYNC_FILE_RANGE_WAIT_BEFORE);
    // 回写报错也会使本次同步写失败。
    if (r < 0) {
      r = -errno;
      derr << __func__ << " sync_file_range error: " << cpp_strerror(r) << dendl;
      return r;
    }
  }
#endif

  // 在正常返回前置位，使随后执行的刷盘能够覆盖这次写入。
  io_since_flush.store(true);

  return 0;
}

// 校验同步写的设备范围并整理内存布局，再执行实际写入。
int KernelDevice::write(
  uint64_t off,
  bufferlist &bl,
  bool buffered,
  int write_hint)
{
  uint64_t len = bl.length();
  dout(20) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
	   << " " << buffermode(buffered) 
	   << dendl;
  // 设备偏移和长度须按块对齐，写入非空且不能越过可用容量。
  ceph_assert(is_valid_io(off, len));
  if (cct->_conf->objectstore_blackhole) {
    lderr(cct) << __func__ << " objectstore_blackhole=true, throwing out IO"
	       << dendl;
    return 0;
  }

  // 直接写需要对齐各段，缓冲写段数达到向量上限时也尝试重组。
  if ((!buffered || bl.get_num_buffers() >= IOV_MAX) &&
      bl.rebuild_aligned_size_and_memory(block_size, block_size, IOV_MAX)) {
    dout(20) << __func__ << " rebuilding buffer to be aligned" << dendl;
  }
  dout(40) << "data:\n";
  bl.hexdump(*_dout);
  *_dout << dendl;

  // 传递原缓冲方式和寿命提示，向调用方返回实际写入或回写错误。
  return _sync_write(off, bl, buffered, write_hint);
}

// 为直接异步写准备待发节点，其他路径在当前线程完成写入。
int KernelDevice::aio_write(
  uint64_t off,
  bufferlist &bl,
  IOContext *ioc,
  bool buffered,
  int write_hint)
{
  uint64_t len = bl.length();
  dout(20) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
	   << " " << buffermode(buffered)
	   << dendl;
  // 在切片前验证整个设备区间非空、块对齐且未越界。
  ceph_assert(is_valid_io(off, len));
  if (cct->_conf->objectstore_blackhole) {
    lderr(cct) << __func__ << " objectstore_blackhole=true, throwing out IO"
	       << dendl;
    return 0;
  }

  // 直接写或段数达到上限时才尝试重组，避免为小批缓冲写额外复制数据。
  if ((!buffered || bl.get_num_buffers() >= IOV_MAX) &&
      bl.rebuild_aligned_size_and_memory(block_size, block_size, IOV_MAX)) {
    dout(20) << __func__ << " rebuilding buffer to be aligned" << dendl;
  }
  dout(40) << "data:\n";
  bl.hexdump(*_dout);
  *_dout << dendl;

  _aio_log_start(ioc, off, len);

// 具备异步接口时也只有非缓冲的直接写进入待发链表。
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  if (aio && dio && !buffered) {
    if (cct->_conf->bdev_inject_crash &&
	rand() % cct->_conf->bdev_inject_crash == 0) {
      derr << __func__ << " bdev_inject_crash: dropping io 0x" << std::hex
	   << off << "~" << len << std::dec
	   << dendl;
      // generate a real io so that aio_wait behaves properly, but make it
      // a read instead of write, and toss the result.
      ioc->pending_aios.push_back(aio_t(ioc, choose_fd(false, write_hint)));
      ++ioc->num_pending;
      auto& aio = ioc->pending_aios.back();
      aio.bl.push_back(
        ceph::buffer::ptr_node::create(ceph::buffer::create_small_page_aligned(len)));
      aio.bl.prepare_iov(&aio.iov);
      aio.preadv(off, len);
      ++injecting_crash;
    } else {
      // 单次写得下时直接把输入链的存储交给一个请求。
      if (bl.length() <= RW_IO_MAX) {
	// fast path (non-huge write)
	// 按写入寿命选择已注册的直接访问描述符并在上下文中建立节点。
	ioc->pending_aios.push_back(aio_t(ioc, choose_fd(false, write_hint)));
	// 每个新节点贡献一次待发计数，尚未提交到内核。
	++ioc->num_pending;
	auto& aio = ioc->pending_aios.back();
	// 先从输入链生成向量，再转移链中缓冲以保持向量所指内存有效。
	bl.prepare_iov(&aio.iov);
	// 普通大小的写会取走输入链内容，由请求在异步期间持有。
	aio.bl.claim_append(bl);
	// 这里只记录写操作、字节偏移和长度，需另行提交。
	aio.pwritev(off, len);
	dout(30) << aio << dendl;
	dout(5) << __func__ << " 0x" << std::hex << off << "~" << len
		<< std::dec << " aio " << &aio << dendl;
      } else {
	// write in RW_IO_MAX-sized chunks
	// 已切分的字节数同时决定输入链起点和下一段设备偏移。
	uint64_t prev_len = 0;
	// 超长写从原链逐段取引用，原链长度不随切片缩短。
	while (prev_len < bl.length()) {
	  bufferlist tmp;
	  // 非末段取满单次上限，末段只截取实际余量。
	  if (prev_len + RW_IO_MAX < bl.length()) {
	    tmp.substr_of(bl, prev_len, RW_IO_MAX);
	  } else {
	    tmp.substr_of(bl, prev_len, bl.length() - prev_len);
	  }
	  auto len = tmp.length();
	  // 每片独立排队并复用同一寿命提示，完成计数也按片计算。
	  ioc->pending_aios.push_back(aio_t(ioc, choose_fd(false, write_hint)));
	  ++ioc->num_pending;
	  auto& aio = ioc->pending_aios.back();
	  // 向量引用本片缓冲，随后把临时链的持有权交给请求。
	  tmp.prepare_iov(&aio.iov);
	  aio.bl.claim_append(tmp);
	  // 将片内起点换算为设备上的绝对字节偏移。
	  aio.pwritev(off + prev_len, len);
	  dout(30) << aio << dendl;
	  dout(5) << __func__ << " 0x" << std::hex << off + prev_len
		  << "~" << len
		  << std::dec << " aio " << &aio << " (piece)" << dendl;
	  // 按实际切片长度推进，末段可以小于上限。
	  prev_len += len;
	}
      }
    }
  } else
#endif
  {
    // 缓冲写或无异步路径时直接执行同步写，不产生待发节点。
    int r = _sync_write(off, bl, buffered, write_hint);
    _aio_log_finish(ioc, off, len);
    // 同步分支的错误在此返回，无需等待完成线程。
    if (r < 0)
      return r;
  }
  // 异步分支返回零只代表请求已准备好，尚未确认写入。
  return 0;
}

// 将一个设备字节范围按配置上限拆成丢弃操作，返回首次失败或成功。
int KernelDevice::_discard(uint64_t offset, uint64_t len)
{
  int r = 0;
  if (cct->_conf->objectstore_blackhole) {
    lderr(cct) << __func__ << " objectstore_blackhole=true, throwing out IO"
	       << dendl;
    return 0;
  }
  // 上限以字节计，零表示不在这里拆分。
  uint64_t max_len = cct->_conf->bdev_max_discard_length;
  if (max_len) {
    // 只有前一片成功才继续，出错时其余范围不再下发。
    while (len > 0 && r == 0) {
      // 最后一片限制在原区间内，避免触及相邻分配。
      auto l = std::min(max_len, len);
      dout(10) << __func__
               << " 0x" << std::hex << offset << "~" << l << std::dec
               << dendl;
      // 对默认直接访问描述符发出当前片的丢弃请求。
      r = BlkDev{fd_directs[WRITE_LIFE_NOT_SET]}.discard((int64_t)offset, (int64_t)l);
      // 推进设备偏移并扣除本片长度，是否继续由返回码决定。
      offset += l;
      len -= l;
    }
  } else {
    dout(10) << __func__
             << " 0x" << std::hex << offset << "~" << len << std::dec
             << dendl;
    // 未限制单次长度时把完整区间交给设备接口。
    r = BlkDev{fd_directs[WRITE_LIFE_NOT_SET]}.discard((int64_t)offset, (int64_t)len);
  }
  return r;
}

// 为一种固定字节长度预先映射大页，读取结束后循环使用这些内存。
struct ExplicitHugePagePool {
  // 空闲队列只保存映射首地址，可由不同线程借出和归还。
  using region_queue_t = boost::lockfree::queue<void*>;
  // 给大页支持的原始缓冲附上专用标记。
  using instrumented_raw = ceph::buffer_instrumentation::instrumented_raw<
    BlockDevice::hugepaged_raw_marker_t>;

  // 将借出的映射包装成缓冲对象，让引用寿命决定归还时机。
  struct mmaped_buffer_raw : public instrumented_raw {
    // 借用所属池的空闲队列，因此池必须比借出的缓冲活得更久。
    region_queue_t& region_q; // for recycling

    // 用整块映射及所属池的固定长度初始化缓冲视图。
    mmaped_buffer_raw(void* mmaped_region, ExplicitHugePagePool& parent)
      : instrumented_raw(static_cast<char*>(mmaped_region), parent.buffer_size),
	region_q(parent.region_q) {
      // the `mmaped_region` has been passed to `raw` as the buffer's `data`
    }
    // 最后一个引用释放时归还映射，留给下一次相同长度的读请求。
    ~mmaped_buffer_raw() override {
      // don't delete nor unmmap; recycle the region instead
      // 只回收地址，解除映射由池析构统一负责。
      region_q.push(data);
    }
  };

  // 按配置的缓冲个数预建同一规格的映射。
  ExplicitHugePagePool(const size_t buffer_size, size_t buffers_in_pool)
    : buffer_size(buffer_size), region_q(buffers_in_pool) {
    // 每轮申请一块独立映射，零个缓冲时不申请内存。
    while (buffers_in_pool--) {
      // 申请可读写的匿名私有内存，具体大页标志按平台选择。
      void* const mmaped_region = ::mmap(
        nullptr,
        buffer_size,
        PROT_READ | PROT_WRITE,
#if defined(__FreeBSD__)
        // FreeBSD doesn't have MAP_HUGETLB nor MAP_POPULATE but it has
        // a different, more automated / implicit mechanisms. However,
        // we want to mimic the Linux behavior as closely as possible
        // also in the matter of error handling which is the reason
        // behind MAP_ALIGNED_SUPER.
        // See: https://lists.freebsd.org/pipermail/freebsd-questions/2014-August/260578.html
        MAP_PRIVATE | MAP_ANONYMOUS | MAP_PREFAULT_READ | MAP_ALIGNED_SUPER,
#else
        MAP_PRIVATE | MAP_ANONYMOUS | MAP_POPULATE | MAP_HUGETLB,
#endif // __FreeBSD__
        -1,
        0);
      // 预分配失败直接终止，与运行期池暂时耗尽的处理不同。
      if (mmaped_region == MAP_FAILED) {
        ceph_abort("can't allocate huge buffer;"
                   " /proc/sys/vm/nr_hugepages misconfigured?");
      } else {
        // 只有成功映射的地址才能进入空闲队列。
        region_q.push(mmaped_region);
      }
    }
  }
  // 销毁池时逐个解除已经归还的映射。
  ~ExplicitHugePagePool() {
    void* mmaped_region;
    // 队列弹空即停止，每个地址按建池时的固定字节数释放。
    while (region_q.pop(mmaped_region)) {
      ::munmap(mmaped_region, buffer_size);
    }
  }

  // 非阻塞借出一个缓冲，池空时由调用方另行分配。
  ceph::unique_leakable_ptr<buffer::raw> try_create() {
    // 只有成功取走空闲地址才为它创建新的持有对象。
    if (void* mmaped_region; region_q.pop(mmaped_region)) {
      return ceph::unique_leakable_ptr<buffer::raw> {
	new mmaped_buffer_raw(mmaped_region, *this)
      };
    } else {
      // oops, empty queue.
      // 暂时耗尽无需等待其他读请求归还映射。
      return nullptr;
    }
  }

  // 返回该池每个缓冲的字节数供精确匹配。
  size_t get_buffer_size() const {
    return buffer_size;
  }

private:
  // 所有映射共用的字节长度，借用和解除映射都使用它。
  const size_t buffer_size;
  // 仅存尚未借出或已归还的映射地址。
  region_queue_t region_q;
};

// 按读取长度组织多个独立的大页池。
struct HugePagePoolOfPools {
  // 配置表以字节长度为键，以预留个数为值。
  HugePagePoolOfPools(const std::map<size_t, size_t> conf)
    : pools(conf.size(), [conf] (size_t index, auto emplacer) {
        // 原地构造每个池之前确认索引仍在配置表范围内。
        ceph_assert(index < conf.size());
        // it could be replaced with a state-mutating lambda and
        // `conf::erase()` but performance is not a concern here.
        // 按键顺序取出本规格的长度和数量。
        const auto [buffer_size, buffers_in_pool] =
          *std::next(std::begin(conf), index);
        // 直接在容器槽位创建含不可移动队列的池对象。
        emplacer.emplace(buffer_size, buffers_in_pool);
      }) {
  }

  // 只从长度完全匹配的池借内存，不占用更大规格的缓冲。
  ceph::unique_leakable_ptr<buffer::raw> try_create(const size_t size) {
    // thankfully to `conf` being a `std::map` we store the pools
    // sorted by buffer sizes. this would allow to clamp to log(n)
    // but I doubt admins want to have dozens of accelerated buffer
    // size. let's keep this simple for now.
    // 按长度顺序查找，首次匹配后不再检查其他池。
    if (auto iter = std::find_if(std::begin(pools), std::end(pools),
                                 [size] (const auto& pool) {
                                   return size == pool.get_buffer_size();
                                 });
        iter != std::end(pools)) {
      // 即使命中规格也可能已被借空，此时同样返回空指针。
      return iter->try_create();
    }
    // 没有配置这种长度，交由常规对齐分配路径处理。
    return nullptr;
  }

  // 从配置文本构造所有规格的预分配池。
  static HugePagePoolOfPools from_desc(const std::string& conf);

private:
  // let's have some space inside (for 2 MB and 4 MB perhaps?)
  // NOTE: we need tiny_vector as the boost::lockfree queue inside
  // pool is not-movable.
  // 容器为两个池预留内嵌空间，实际规格数由配置决定。
  ceph::containers::tiny_vector<ExplicitHugePagePool, 2> pools;
};


// 将每对长度与数量转换成数值后一次性建立各规格的池。
HugePagePoolOfPools HugePagePoolOfPools::from_desc(const std::string& desc) {
  std::map<size_t, size_t> conf; // buffer_size -> buffers_in_pool
  std::map<std::string, std::string> exploded_str_conf;
  // 先拆分配置中的键值对，随后分别解析两侧数值。
  get_str_map(desc, &exploded_str_conf);
  // 每轮确定一个缓冲长度对应的预分配个数。
  for (const auto& [buffer_size_s, buffers_in_pool_s] : exploded_str_conf) {
    size_t buffer_size, buffers_in_pool;
    // 无法从键读取字节长度时无法确定映射大小，直接终止。
    if (sscanf(buffer_size_s.c_str(), "%zu", &buffer_size) != 1) {
      ceph_abort("can't parse a key in the configuration");
    }
    // 无法从值读取个数时也拒绝继续建池。
    if (sscanf(buffers_in_pool_s.c_str(), "%zu", &buffers_in_pool) != 1) {
      ceph_abort("can't parse a value in the configuration");
    }
    // 转为数值后相同的长度共用一个配置项。
    conf[buffer_size] = buffers_in_pool;
  }
  // 以解析完成的规格表初始化池集合。
  return HugePagePoolOfPools{std::move(conf)};
}

// create a buffer basing on user-configurable. it's intended to make
// our buffers THP-able.
// 根据读长度选取小页、预留大页或普通对齐内存。
ceph::unique_leakable_ptr<buffer::raw> KernelDevice::create_custom_aligned(
  const size_t len,
  IOContext* const ioc) const
{
  // just to preserve the logic of create_small_page_aligned().
  // 不足一页时沿用小缓冲分配方式，不触发大页池初始化。
  if (len < CEPH_PAGE_SIZE) {
    return ceph::buffer::create_small_page_aligned(len);
  } else {
    // 首次进入此分支时读取配置构造静态池，后续设备实例共用。
    static HugePagePoolOfPools hp_pools = HugePagePoolOfPools::from_desc(
      cct->_conf.get_val<std::string>("bdev_read_preallocated_huge_buffers")
    );
    // 只有规格匹配且有空闲映射才借用预留内存。
    if (auto lucky_raw = hp_pools.try_create(len); lucky_raw) {
      dout(20) << __func__ << " allocated from huge pool"
	       << " lucky_raw.data=" << (void*)lucky_raw->get_data()
	       << " bdev_read_preallocated_huge_buffers="
	       << cct->_conf.get_val<std::string>("bdev_read_preallocated_huge_buffers")
	       << dendl;
      // 提醒上层跳过读缓存，避免缓存长期占住有限的大页缓冲。
      ioc->flags |= IOContext::FLAG_DONT_CACHE;
      // 将映射包装对象交给读请求，直到最后一个引用释放才归池。
      return lucky_raw;
    } else {
      // fallthrough due to empty buffer pool. this can happen also
      // when the configurable was explicitly set to 0.
      dout(20) << __func__ << " cannot allocate from huge pool"
               << dendl;
    }
  }
  // 没有可借用的大页时按配置的字节边界对齐普通内存。
  const size_t custom_alignment = cct->_conf->bdev_read_buffer_alignment;
  dout(20) << __func__ << " with the custom alignment;"
           << " len=" << len
           << " custom_alignment=" << custom_alignment
           << dendl;
  // 按原始请求长度分配，额外对齐要求只作用于地址。
  return ceph::buffer::create_aligned(len, custom_alignment);
}

// 以指定缓冲方式同步读取整块范围，完整成功后才追加到输出链。
int KernelDevice::read(uint64_t off, uint64_t len, bufferlist *pbl,
		      IOContext *ioc,
		      bool buffered)
{
  dout(5) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
	  << " " << buffermode(buffered)
	  << dendl;
  // 要求非空请求的起点和长度均按块对齐且位于设备内。
  ceph_assert(is_valid_io(off, len));

  _aio_log_start(ioc, off, len);

  auto start1 = mono_clock::now();

  // 先单独持有目标内存，读取失败时不把未填满的缓冲交给调用者。
  auto p = ceph::buffer::ptr_node::create(create_custom_aligned(len, ioc));
  // 读取无需写入寿命提示，按缓冲选项选用默认描述符。
  int r = ::pread(choose_fd(buffered,  WRITE_LIFE_NOT_SET),
		  p->c_str(), len, off);
  auto age = cct->_conf->bdev_debug_aio_log_age;
  if (mono_clock::now() - start1 >= make_timespan(age)) {
    derr << __func__ << " stalled read "
         << " 0x" << std::hex << off << "~" << len << std::dec
         << " " << buffermode(buffered)
	 << " since " << start1 << ", timeout is "
	 << age
	 << "s" << dendl;
    add_stalled_read_event();
  }
  // 系统调用失败时保留负错误语义，不向输出链追加内容。
  if (r < 0) {
    // 调用方允许时把已知设备错误统一转换为输入输出错误。
    if (ioc->allow_eio && is_expected_ioerr(-errno)) {
      r = -EIO;
    } else {
      // 其余情况直接传回系统错误，区别于异步完成线程的终止策略。
      r = -errno;
    }
    derr << __func__ << " 0x" << std::hex << off << "~" << std::left
         << std::dec << " error: " << cpp_strerror(r) << dendl;
    goto out;
  }
  // 此接口要求一次读满，短读触发断言。
  ceph_assert((uint64_t)r == len);
  // 转移缓冲节点，保留输出链已有的数据。
  pbl->push_back(std::move(p));

  dout(40) << "data:\n"; 
  pbl->hexdump(*_dout);
  *_dout << dendl;

 out:
  _aio_log_finish(ioc, off, len);
  // 对外用零表示完整成功，负值表示读取失败。
  return r < 0 ? r : 0;
}

// 准备直接异步读并先把目标缓冲共享给输出链，完成后才能消费内容。
int KernelDevice::aio_read(
  uint64_t off,
  uint64_t len,
  bufferlist *pbl,
  IOContext *ioc)
{
  dout(5) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
	  << dendl;

  int r = 0;
// 仅在编入异步接口且运行时启用直接异步访问时准备请求。
#if defined(HAVE_LIBAIO) || defined(HAVE_POSIXAIO)
  if (aio && dio) {
    // 入队前核对块对齐、非空和容量边界。
    ceph_assert(is_valid_io(off, len));
    _aio_log_start(ioc, off, len);
    // 使用默认直接访问描述符建立请求，等待随后批量提交。
    ioc->pending_aios.push_back(aio_t(ioc, fd_directs[WRITE_LIFE_NOT_SET]));
    // 将本次读取纳入待发计数，尚未计入运行数。
    ++ioc->num_pending;
    aio_t& aio = ioc->pending_aios.back();
    // 由请求持有对齐缓冲，内核将直接写入其中。
    aio.bl.push_back(
      ceph::buffer::ptr_node::create(create_custom_aligned(len, ioc)));
    // 把目标内存展开成向量，再记录读取的字节范围。
    aio.bl.prepare_iov(&aio.iov);
    aio.preadv(off, len);
    dout(30) << aio << dendl;
    // 输出链与请求共享底层内存，此时追加成功不代表数据已就绪。
    pbl->append(aio.bl);
    dout(5) << __func__ << " 0x" << std::hex << off << "~" << len
	    << std::dec << " aio " << &aio << dendl;
  } else
#endif
  {
    // 无异步路径时立即执行直接读取，错误随本次调用返回。
    r = read(off, len, pbl, ioc, false);
  }

  return r;
}

// 用整块临时内存承接不满足直接访问对齐要求的随机读。
int KernelDevice::direct_read_unaligned(uint64_t off, uint64_t len, char *buf)
{
  // 起点向下取整，保留请求首字节所在的完整块。
  uint64_t aligned_off = p2align(off, block_size);
  // 结束位置向上取整，减去新起点得到覆盖整个请求的字节数。
  uint64_t aligned_len = p2roundup(off+len, block_size) - aligned_off;
  // 调用方地址可能未对齐，先准备满足直接读取要求的内部缓冲。
  bufferptr p = ceph::buffer::create_small_page_aligned(aligned_len);
  int r = 0;

  auto start1 = mono_clock::now();
  // 读取扩展后的整块范围，不向调用方暴露额外字节。
  r = ::pread(fd_directs[WRITE_LIFE_NOT_SET], p.c_str(), aligned_len, aligned_off);
  auto age = cct->_conf->bdev_debug_aio_log_age;
  if (mono_clock::now() - start1 >= make_timespan(age)) {
    derr << __func__ << " stalled read "
         << " 0x" << std::hex << off << "~" << len << std::dec
	 << " since " << start1 << ", timeout is "
	 << age
	 << "s" << dendl;
    add_stalled_read_event();
  }

  // 读取失败直接返回负错误码，不复制临时缓冲。
  if (r < 0) {
    r = -errno;
    derr << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
      << " error: " << cpp_strerror(r) << dendl;
    goto out;
  }
  // 要求读满扩大后的范围，再从块内偏移截取原请求。
  ceph_assert((uint64_t)r == aligned_len);
  // 跳过起点向下对齐产生的前缀，只复制调用方指定的长度。
  memcpy(buf, p.c_str() + (off - aligned_off), len);

  dout(40) << __func__ << " data:\n";
  bufferlist bl;
  bl.append(buf, len);
  bl.hexdump(*_dout);
  *_dout << dendl;

 out:
  return r < 0 ? r : 0;
}

// 允许任意设备内字节范围，按缓冲方式和对齐条件选择读取路径。
int KernelDevice::read_random(uint64_t off, uint64_t len, char *buf,
                       bool buffered)
{
  dout(5) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
          << "buffered " << buffered
	  << dendl;
  // 随机读放宽块对齐要求，但长度必须为正且范围不能越过设备末尾。
  ceph_assert(len > 0);
  ceph_assert(off < size);
  ceph_assert(off + len <= size);
  int r = 0;
  auto age = cct->_conf->bdev_debug_aio_log_age;

  //if it's direct io and unaligned, we have to use a internal buffer
  // 直接读只要偏移、长度或目标地址有一项不对齐，就改用内部缓冲。
  if (!buffered && ((off % block_size != 0)
                    || (len % block_size != 0)
                    || (uintptr_t(buf) % CEPH_PAGE_SIZE != 0)))
    return direct_read_unaligned(off, len, buf);

  auto start1 = mono_clock::now();
  // 缓冲读取允许短读，循环把剩余字节填入调用方内存。
  if (buffered) {
    //buffered read
    auto off0 = off;
    char *t = buf;
    uint64_t left = len;
    // 每轮只请求尚未读到的后缀，依赖读取持续取得进展。
    while (left > 0) {
      r = ::pread(fd_buffereds[WRITE_LIFE_NOT_SET], t, left, off);
      // 出错即停止，目标缓冲中先前读到的前缀仍然存在。
      if (r < 0) {
	r = -errno;
        derr << __func__ << " 0x" << std::hex << off << "~" << left
          << std::dec << " error: " << cpp_strerror(r) << dendl;
	goto out;
      }
      // 设备偏移和内存指针同步前进，按实际读取量减少余量。
      off += r;
      t += r;
      left -= r;
    }
    if (mono_clock::now() - start1 >= make_timespan(age)) {
      derr << __func__ << " stalled read "
	   << " 0x" << std::hex << off0 << "~" << len << std::dec
           << " (buffered) since " << start1 << ", timeout is "
	   << age
	   << "s" << dendl;
      add_stalled_read_event();
    }
  } else {
    //direct and aligned read
    // 满足直接访问对齐要求时直接填入调用方缓冲，省去中间复制。
    r = ::pread(fd_directs[WRITE_LIFE_NOT_SET], buf, len, off);
    if (mono_clock::now() - start1 >= make_timespan(age)) {
      derr << __func__ << " stalled read "
	   << " 0x" << std::hex << off << "~" << len << std::dec
           << " (direct) since " << start1 << ", timeout is "
	   << age
	   << "s" << dendl;
      add_stalled_read_event();
    }
    // 直接读失败保留系统错误，没有上下文参与错误转换。
    if (r < 0) {
      r = -errno;
      derr << __func__ << " direct_aligned_read" << " 0x" << std::hex
	   << off << "~" << std::left << std::dec << " error: " << cpp_strerror(r)
        << dendl;
      goto out;
    }
    // 与缓冲路径不同，直接读要求本次调用取得全部字节。
    ceph_assert((uint64_t)r == len);
  }

  dout(40) << __func__ << " data:\n";
  bufferlist bl;
  bl.append(buf, len);
  bl.hexdump(*_dout);
  *_dout << dendl;

 out:
  // 完整成功时统一返回零，不把最后一轮的字节数当作接口结果。
  return r < 0 ? r : 0;
}

// 请求内核放弃指定范围的页缓存，不负责刷盘或释放设备空间。
int KernelDevice::invalidate_cache(uint64_t off, uint64_t len)
{
  dout(5) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
	  << dendl;
  // 起点和长度都按设备块大小校验。
  ceph_assert(off % block_size == 0);
  ceph_assert(len % block_size == 0);
  // 通过缓冲入口给出缓存建议，不保证内核立即驱逐所有页面。
  int r = posix_fadvise(fd_buffereds[WRITE_LIFE_NOT_SET], off, len, POSIX_FADV_DONTNEED);
  // 接口直接返回错误编号，转为负值后再判断是否可以忽略。
  if (r) {
    r = -r;
    // 设备没有可丢弃的页缓存时按成功返回。
    if (r == -ENODEV) {
      // No page cache to drop: FreeBSD returns ENODEV for anything that
      // is not a regular file, including all disk devices.
      dout(20) << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
               << " posix_fadvise not supported on this device, ignoring" << dendl;
      return 0;
    }
    derr << __func__ << " 0x" << std::hex << off << "~" << len << std::dec
	 << " error: " << cpp_strerror(r) << dendl;
  }
  // 其他建议错误保留负值供调用方判断。
  return r;
}

// 订阅影响丢弃线程数量和批次排序策略的在线配置。
std::vector<std::string> KernelDevice::get_tracked_keys()
    const noexcept
{
  return {
    "bdev_async_discard_threads"s,
    "bdev_async_discard"s,
    "bdev_enable_discard"s,
    "bdev_sort_io"s,
  };
}

// 一次通知可能同时改变线程规模和排序策略，两组变更分别处理。
void KernelDevice::handle_conf_change(const ConfigProxy& conf,
			     const std::set <std::string> &changed)
{
  // 新旧线程配置或总开关任一变化都需重新计算目标数量。
  if (changed.count("bdev_async_discard_threads") || changed.count("bdev_async_discard") ||
      changed.count("bdev_enable_discard")) {
    // 结合设备能力按最新配置增减工作线程。
    _discard_update_threads();
  }
  // 排序模式可以单独更新，无需重建异步队列。
  if (changed.count("bdev_sort_io")) {
    _update_sort_io(conf);
  }
}

// 在配置锁内读取并发布模式，避免较早读取的旧值覆盖新设置。
void KernelDevice::_update_sort_io(const ConfigProxy& conf)
{
  // Hold the config lock through the store so an older update cannot win.
  std::string mode;
  // 取值回调结束前完成原子写入，与并发配置变更保持顺序。
  conf.with_val<std::string>("bdev_sort_io", [&](const std::string& val) {
    mode = val;
    // 显式开关直接生效，其他值留给提交路径按介质类型判断。
    sort_io_mode = mode == "on" ? sort_io_t::ON :
                   mode == "off" ? sort_io_t::OFF : sort_io_t::AUTO;
  });
  dout(10) << __func__ << " bdev_sort_io " << mode << dendl;
}
