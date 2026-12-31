// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2015 Hewlett-Packard Development Company, L.P.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "include/compat.h"

#ifdef __FreeBSD__
#include <sys/param.h>
#include <geom/geom_disk.h>
#include <sys/disk.h>
#include <fcntl.h>
#endif

#include <errno.h>
#include <sys/ioctl.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <dirent.h>
#include <boost/algorithm/string/replace.hpp>
//#include "common/debug.h"
#include "include/container_ios.h" // for stringify(std::set)
#include "include/scope_guard.h"
#include "include/uuid.h"
#include "include/stringify.h"
#include "blkdev.h"
#include "numa.h"

#include "json_spirit/json_spirit_reader.h"


// 从已存在的目录反查承载它的分区和整盘，供监视器识别存储设备。
int get_device_by_path(const char *path, char* partition, char* device,
		       size_t max)
{
  // 只读打开目录，后续两次查询使用同一个打开对象。
  int fd = ::open(path, O_RDONLY|O_DIRECTORY);
  // 路径不存在或不是目录时直接返回负错误码。
  if (fd < 0) {
    return -errno;
  }
  // 描述符归本函数所有，后续任一早退都由作用域守卫关闭。
  auto close_fd = make_scope_guard([fd] {
    ::close(fd);
  });
  // 包装对象仅借用目录描述符，设备号取自所在文件系统。
  BlkDev blkdev(fd);
  // 先输出分区路径，失败时不再查询整盘。
  if (auto ret = blkdev.partition(partition, max); ret) {
    return ret;
  }
  // 第二步失败也不会撤销已经写入的分区路径。
  if (auto ret = blkdev.wholedisk(device, max); ret) {
    return ret;
  }
  return 0;
}


#include "common/blkdev.h"

#ifdef __linux__
#include <libudev.h>
#include <linux/fs.h>
#include <linux/kdev_t.h>
#include <blkid/blkid.h>

#include <set>

#include "common/SubProcess.h"
#include "common/errno.h"


#define UUID_LEN 36

#endif

using namespace std::literals;

using std::string;

using ceph::bufferlist;


// 保留原描述符供状态查询和设备控制调用使用，不取得关闭责任。
BlkDev::BlkDev(int f)
  : fd(f)
{}

// 复制设备短名，按名查询无需预先持有设备描述符。
BlkDev::BlkDev(const std::string& devname)
  : devname(devname)
{}

// 统一取得块设备节点或承载文件系统的设备号。
int BlkDev::get_devid(dev_t *id) const
{
  struct stat st;
  int r;
  // 优先查询已打开对象，避免再次依赖路径解析。
  if (fd >= 0) {
    r = fstat(fd, &st);
  } else {
    char path[PATH_MAX];
    // 按名构造时在设备目录下查找对应节点。
    snprintf(path, sizeof(path), "/dev/%s", devname.c_str());
    r = stat(path, &st);
  }
  // 查询失败则保留调用方原有的设备号。
  if (r < 0) {
    return -errno;
  }
  // 块节点自身代表目标设备，普通文件和目录则要追到所在文件系统。
  *id = S_ISBLK(st.st_mode) ? st.st_rdev : st.st_dev;
  return 0;
}

#ifdef __linux__

// Linux 的整盘属性以系统设备树为根。
const char *BlkDev::sysfsdir() const {
  return "/sys";
}

// 优先直接读取字节容量，旧接口返回的扇区数按每扇区五百一十二字节换算。
int BlkDev::get_size(int64_t *psize) const
{
#ifdef BLKGETSIZE64
  int ret = ::ioctl(fd, BLKGETSIZE64, psize);
#elif defined(BLKGETSIZE)
  unsigned long sectors = 0;
  int ret = ::ioctl(fd, BLKGETSIZE, &sectors);
  *psize = sectors * 512ULL;
#else
// cppcheck-suppress preprocessorErrorDirective
# error "Linux configuration error (get_size)"
#endif
  // 控制调用失败时改用负错误码，调用方不能采用此时的容量。
  if (ret < 0)
    ret = -errno;
  return ret;
}

// 按整盘定位属性文件，将第一行内容交给调用方。
/**
 * get a block device property as a string
 *
 * store property in *val, up to maxlen chars
 * return 0 on success
 * return negative error on error
 */
int64_t BlkDev::get_string_property(const char* prop,
				    char *val, size_t maxlen) const
{
  char filename[PATH_MAX], wd[PATH_MAX];
  const char* dev = nullptr;

  // 由描述符进入时可能指向分区，需要先找整盘的属性目录。
  if (fd >= 0) {
    // sysfs isn't fully populated for partitions, so we need to lookup the sysfs
    // entry for the underlying whole disk.
    // 无法定位整盘就返回解析错误，不尝试读取分区上的同名属性。
    if (int r = wholedisk(wd, sizeof(wd)); r < 0)
      return r;
    dev = wd;
  } else {
    // 按名构造时直接使用传入名称，调用方应先完成整盘归一化。
    dev = devname.c_str();
  }
  // 拒绝被固定路径缓冲截断的文件名，避免读到另一个属性。
  if (snprintf(filename, sizeof(filename), "%s/block/%s/%s", sysfsdir(), dev,
	       prop) >= static_cast<int>(sizeof(filename))) {
    return -ERANGE;
  }

  // 每次查询只打开一个属性文件。
  FILE *fp = fopen(filename, "r");
  // 打开失败保留系统错误，便于区分属性不存在和访问失败。
  if (fp == NULL) {
    return -errno;
  }

  int r = 0;
  // 只读取首段文本，传给行读取函数的容量比调用方上限少一字节。
  if (fgets(val, maxlen - 1, fp)) {
    // truncate at newline
    char *p = val;
    // 遇到换行或字符串末尾就停止，不检查文件中是否还有剩余内容。
    while (*p && *p != '\n')
      ++p;
    // 将换行原位改成结束符，保留行内空格。
    *p = 0;
  } else {
    // 空文件和读取失败都按无效属性返回。
    r = -EINVAL;
  }
  // 成功打开的文件在两条读取路径汇合后关闭。
  fclose(fp);
  return r;
}

// 只解析行首连续的十进制数字，用于读取队列参数等非负属性。
/**
 * get a block device property
 *
 * return the value (we assume it is positive)
 * return negative error on error
 */
int64_t BlkDev::get_int_property(const char* prop) const
{
  char buff[256] = {0};
  // 复用整盘定位和首行读取，失败时原样返回负值。
  int r = get_string_property(prop, buff, sizeof(buff));
  if (r < 0)
    return r;
  // take only digits
  // 在首个非数字处截断，因此负号开头的文本会变成空串。
  for (char *p = buff; *p; ++p) {
    if (!isdigit(*p)) {
      *p = 0;
      break;
    }
  }
  char *endptr = 0;
  // 转换结果先存入整型局部变量，再由函数扩宽返回。
  r = strtoll(buff, &endptr, 10);
  // 这里只检查是否到达截断后的末尾，空串也能通过并得到零。
  if (endptr != buff + strlen(buff))
    r = -EINVAL;
  return r;
}

// 仅正的丢弃粒度表示设备支持丢弃，是否提交还取决于上层配置或强制标志。
bool BlkDev::support_discard() const
{
  return get_int_property("queue/discard_granularity") > 0;
}

// 对已打开的设备提交一段按字节计的丢弃请求。
int BlkDev::discard(int64_t offset, int64_t len) const
{
  // 内核依次接收无符号起点和长度，调用方须保证范围非负。
  uint64_t range[2] = {(uint64_t)offset, (uint64_t)len};
  // 直接返回控制调用结果，失败通常为负一，具体原因留在系统错误中。
  return ioctl(fd, BLKDISCARD, range);
}

// 取得队列建议的最优传输字节数，保留零值和读取错误。
int BlkDev::get_optimal_io_size() const
{
	return get_int_property("queue/optimal_io_size");
}

// 仅正值判为旋转介质，属性不可读也会得到假。
bool BlkDev::is_rotational() const
{
  return get_int_property("queue/rotational") > 0;
}

// 从设备拓扑属性读取节点号，沿用只接受数字前缀的转换规则。
int BlkDev::get_numa_node(int *node) const
{
  int numa = get_int_property("device/device/numa_node");
  // 将属性读取的负错误统一折为负一，不覆盖输出。
  if (numa < 0)
    return -1;
  // 零也会写回，原始文本为负一时负号已在解析阶段被截掉。
  *node = numa;
  return 0;
}

// 读取整盘的主次设备号文本，供按设备名查询的路径使用。
int BlkDev::dev(char *dev, size_t max) const
{
  return get_string_property("dev", dev, max);
}

// 在设备层级下查找厂商字段，缺失时沿用属性读取错误。
int BlkDev::vendor(char *vendor, size_t max) const
{
  return get_string_property("device/device/vendor", vendor, max);
}

// 读取型号作为设备管理器未提供可用标识时的候选。
int BlkDev::model(char *model, size_t max) const
{
  return get_string_property("device/model", model, max);
}

// 从同一设备目录读取序列号，供回退路径与型号组合。
int BlkDev::serial(char *serial, size_t max) const
{
  return get_string_property("device/serial", serial, max);
}

// 把设备号反查为设备节点路径，返回后不保留库分配的字符串。
int BlkDev::partition(char *partition, size_t max) const
{
  dev_t id;
  // 先从文件状态取得设备号，失败统一报告参数无效。
  int r = get_devid(&id);
  if (r < 0)
    return -EINVAL;  // hrm.

  // 请求块设备识别库分配对应路径，查不到时没有可复制的结果。
  char *t = blkid_devno_to_devname(id);
  if (!t) {
    return -EINVAL;
  }
  // 最多复制指定字节数，目标过小时这里不保证末尾有零字节。
  strncpy(partition, t, max);
  // 路径内容已复制，释放库分配的原字符串。
  free(t);
  return 0;
}

// 借助设备号将分区归到整盘，返回可用于属性目录的短名。
int BlkDev::wholedisk(char *device, size_t max) const
{
  dev_t id;
  // 获取设备号失败时不把未初始化的值交给识别库。
  int r = get_devid(&id);
  if (r < 0)
    return -EINVAL;  // hrm.

  // 直接写入调用方缓冲区，末参数为空表示无需返回整盘设备号。
  r = blkid_devno_to_wholedisk(id, device, max, nullptr);
  // 整盘解析失败也统一报告参数无效。
  if (r < 0) {
    return -EINVAL;
  }
  return 0;
}

// 将目录项名称追加到有序集合，供映射展开和槽位查找复用。
static int easy_readdir(const std::string& dir, std::set<std::string> *out)
{
  // 打开失败时保留系统错误，调用方可决定是否报告。
  DIR *h = ::opendir(dir.c_str());
  if (!h) {
    return -errno;
  }
  struct dirent *de = nullptr;
  // 逐项复制名称，读取返回空指针时结束，不另行区分错误和目录末尾。
  while ((de = ::readdir(h))) {
    // 跳过当前目录与父目录，避免把它们当成设备。
    if (strcmp(de->d_name, ".") == 0 ||
	strcmp(de->d_name, "..") == 0) {
      continue;
    }
    // 集合持有名称副本，下一次读取可复用目录项存储。
    out->insert(de->d_name);
  }
  // 枚举完成就关闭目录，后续递归只使用名称副本。
  closedir(h);
  return 0;
}

// 逐层展开设备映射依赖，同时保留中间映射名。
void get_dm_parents(const std::string& dev, std::set<std::string> *ls)
{
  // 内核在映射设备的从属目录中列出直接依赖。
  std::string p = std::string("/sys/block/") + dev + "/slaves";
  std::set<std::string> parents;
  // 列目录的错误未向上传递，失败时本层没有可遍历的子项。
  easy_readdir(p, &parents);
  // 逐个追加直接依赖，多个分支共享一个结果集合。
  for (auto& d : parents) {
    ls->insert(d);
    // recurse in case it is dm-on-dm
    // 只对同样以映射前缀开头的子设备继续递归。
    if (d.find("dm-") == 0) {
      get_dm_parents(d, ls);
    }
  }
}

// 将存储层提供的设备名展开为供守护进程上报的整盘集合。
void get_raw_devices(const std::string& in,
		     std::set<std::string> *ls)
{
  // 映射设备可能跨多块盘，不能直接当成一个物理设备。
  if (in.substr(0, 3) == "dm-") {
    std::set<std::string> o;
    // 先收集各层依赖，若列表为空此分支不会补入原映射名。
    get_dm_parents(in, &o);
    // 对每个依赖继续归一化，同一整盘的多条路径由集合去重。
    for (auto& d : o) {
      get_raw_devices(d, ls);
    }
  } else {
    // 普通设备按短名解析，分区与整盘都走这一分支。
    BlkDev d(in);
    std::string wholedisk;
    // 成功时只记录整盘名，避免把同盘分区重复上报。
    if (d.wholedisk(&wholedisk) == 0) {
      ls->insert(wholedisk);
    } else {
      // 非映射设备无法解析时仍保留输入名作为线索。
      ls->insert(in);
    }
  }
}

// 把编码型号转换为可拼接进硬件标识的形式。
std::string _decode_model_enc(const std::string& in)
{
  // 先还原以十六进制转义表示的空格，再处理填充和分隔符。
  auto v = boost::replace_all_copy(in, "\\x20", " ");
  // 只有存在非空格字符时才删除末尾填充。
  if (auto found = v.find_last_not_of(" "); found != v.npos) {
    v.erase(found + 1);
  }
  // 将剩余空格统一改成下划线。
  std::replace(v.begin(), v.end(), ' ', '_');

  // remove "__", which seems to come up on by ubuntu box for some reason.
  // 每次合并一对相邻下划线，直到更长的连续串也缩成一个。
  while (true) {
    auto p = v.find("__");
    if (p == std::string::npos) break;
    v.replace(p, 2, "_");
  }

  return v;
}

// 从设备管理器属性选择标识，属性组合不足时再尝试读取设备文件。
// trying to use udev first, and if it doesn't work, we fall back to 
// reading /sys/block/$devname/device/(vendor/model/serial).
std::string get_device_id(const std::string& devname,
			  std::string *err)
{
  struct udev_device *dev;
  // 此指针是函数内静态变量，每次调用都会重新赋值。
  static struct udev *udev;
  const char *data;

  // 新建查询上下文，创建失败时没有可供回退的设备对象。
  udev = udev_new();
  if (!udev) {
    // 调用方提供错误串时才写入上下文创建失败的原因。
    if (err) {
      *err = "udev_new failed";
    }
    return {};
  }
  // 用块子系统和内核短名定位设备，不能直接传完整设备路径。
  dev = udev_device_new_from_subsystem_sysname(udev, "block", devname.c_str());
  // 设备对象创建失败会提前结束，不进入后面的属性回退。
  if (!dev) {
    if (err) {
      *err = std::string("udev_device_new_from_subsystem_sysname failed on '")
	+ devname + "'";
    }
    // 此时仅取得上下文引用，释放后返回空标识。
    udev_unref(udev);
    return {};
  }

  // ****
  //   NOTE: please keep this implementation in sync with _get_device_id() in
  //   src/ceph-volume/ceph_volume/util/device.py
  // ****

  // 属性返回的字符指针依赖设备对象，先复制到独立字符串。
  std::string id_vendor, id_model, id_serial, id_serial_short, id_scsi_serial;
  // 厂商用于组装带有专用序列号的完整标识。
  data = udev_device_get_property_value(dev, "ID_VENDOR");
  if (data) {
    id_vendor = data;
  }
  // 型号既可能是硬件名称，也可能被逻辑卷信息覆盖。
  data = udev_device_get_property_value(dev, "ID_MODEL");
  if (data) {
    id_model = data;
    // sometimes, ID_MODEL is "LVM ..." but ID_MODEL_ENC is correct (but
    // encoded with \x20 for space).
    // 物理卷标签无法代表型号，优先改读编码字段。
    if (id_model.substr(0, 7) == "LVM PV ") {
      const char *enc = udev_device_get_property_value(dev, "ID_MODEL_ENC");
      // 有编码型号时先还原空格并归一化分隔符。
      if (enc) {
	id_model = _decode_model_enc(enc);
      } else {
	// ignore ID_MODEL then
	// 缺少替代字段就清空型号，避免把卷标签拼进标识。
	id_model.clear();
      }
    }
  }
  // 短序列号可和型号组合，无须另行提供厂商。
  data = udev_device_get_property_value(dev, "ID_SERIAL_SHORT");
  if (data) {
    id_serial_short = data;
  }
  // 单独保留磁盘协议提供的序列号，完整三元组会优先使用它。
  data = udev_device_get_property_value(dev, "ID_SCSI_SERIAL");
  if (data) {
    id_scsi_serial = data;
  }
  // 保留完整序列字段作为前两种组合都不可用时的选择。
  data = udev_device_get_property_value(dev, "ID_SERIAL");
  if (data) {
    id_serial = data;
  }
  // 所需属性均已复制，依次释放设备对象和查询上下文。
  udev_device_unref(dev);
  udev_unref(udev);

  // ID_SERIAL is usually $vendor_$model_$serial, but not always
  // ID_SERIAL_SHORT is mostly always just the serial
  // ID_MODEL is sometimes $vendor_$model, but
  // ID_VENDOR is sometimes $vendor and ID_MODEL just $model and ID_SCSI_SERIAL the real serial number, with ID_SERIAL and ID_SERIAL_SHORT gibberish (ick)
  std::string device_id;
  // 三个字段齐全时优先按厂商、型号和专用序列号拼接。
  if (id_vendor.size() && id_model.size() && id_scsi_serial.size()) {
    device_id = id_vendor + '_' + id_model + '_' + id_scsi_serial;
  } else if (id_model.size() && id_serial_short.size()) {
    // 其次采用型号与短序列号，避免强求独立厂商字段。
    device_id = id_model + '_' + id_serial_short;
  } else if (id_serial.size()) {
    // 前两种组合都不完整时直接采用已有的完整序列字段。
    device_id = id_serial;
    // 根据已知型号前缀补上缺失的厂商名。
    if (device_id.substr(0, 4) == "MTFD") {
      // Micron NVMes hide the vendor
      device_id = "Micron_" + device_id;
    }
  }
  // 已得到标识时替换空格后直接返回，跳过文件回退。
  if (device_id.size()) {
    std::replace(device_id.begin(), device_id.end(), ' ', '_');
    return device_id;
  }

  // either udev_device_get_property_value() failed, or succeeded but
  // returned nothing; trying to read from files.  note that the 'vendor'
  // file rarely contains the actual vendor; it's usually 'ATA'.
  std::string model, serial;
  char buf[1024] = {0};
  // 设备对象创建成功但属性不足时，改从整盘属性目录读取。
  BlkDev blkdev(devname);
  // 仅在读取成功时复制型号，避免把失败后的缓冲当成结果。
  if (!blkdev.model(buf, sizeof(buf))) {
    model = buf;
  }
  // 复用同一数组读取序列号，型号已由独立字符串持有。
  if (!blkdev.serial(buf, sizeof(buf))) {
    serial = buf;
  }
  // 缺字段检查也受错误指针控制，传空指针时会继续拼接残缺字段。
  if (err) {
    // 两个字段都缺失时给出整体失败原因。
    if (model.empty() && serial.empty()) {
      *err = std::string("fallback method has no model nor serial");
      return {};
    } else if (model.empty()) {
      // 只有序列号时报告缺少型号并保留已知值。
      *err = std::string("fallback method has serial '") + serial
        + "' but no model'";
      return {};
    } else if (serial.empty()) {
      // 只有型号时无法区分同型设备，给出缺少序列号的原因。
      *err = std::string("fallback method has model '") + model
        + "' but no serial'";
      return {};
    }
  }

  // 回退标识用下划线连接两项，再替换字段内的空格。
  device_id = model + "_" + serial;
  std::replace(device_id.begin(), device_id.end(), ' ', '_');
  return device_id;
}

static std::string get_device_vendor(const std::string& devname)
{
  struct udev_device *dev;
  static struct udev *udev;
  const char *data;

  udev = udev_new();
  if (!udev) {
    return {};
  }
  dev = udev_device_new_from_subsystem_sysname(udev, "block", devname.c_str());
  if (!dev) {
    udev_unref(udev);
    return {};
  }

  std::string id_vendor, id_model;
  data = udev_device_get_property_value(dev, "ID_VENDOR");
  if (data) {
    id_vendor = data;
  }
  data = udev_device_get_property_value(dev, "ID_MODEL");
  if (data) {
    id_model = data;
  }
  udev_device_unref(dev);
  udev_unref(udev);

  std::transform(id_vendor.begin(), id_vendor.end(), id_vendor.begin(),
		 ::tolower);
  std::transform(id_model.begin(), id_model.end(), id_model.begin(),
		 ::tolower);

  if (id_vendor.size()) {
    return id_vendor;
  }
  if (id_model.size()) {
    int pos = id_model.find(" ");
    if (pos > 0) {
      return id_model.substr(0, pos);
    } else {
      return id_model;
    }
  }

  std::string vendor, model;
  char buf[1024] = {0};
  BlkDev blkdev(devname);
  if (!blkdev.vendor(buf, sizeof(buf))) {
    vendor = buf;
  }
  if (!blkdev.model(buf, sizeof(buf))) {
    model = buf;
  }
  if (vendor.size()) {
    return vendor;
  }
  if (model.size()) {
     int pos = model.find(" ");
    if (pos > 0) {
      return model.substr(0, pos);
    } else {
      return model;
    }
  }

  return {};
}

// Privileged helper that runs the smartctl/nvme health queries for us; it
// is the only command sudoers.d/ceph-smartctl grants the ceph user, so the
// path here and there must match.
#define BLOCK_DEVICE_HEALTH_HELPER "/usr/libexec/ceph/block-device-health"

static int block_device_run_vendor_nvme(
  const string& devname, const string& vendor, int timeout,
  std::string *result)
{
  string device = "/dev/" + devname;

  // sudoers.d/ceph-smartctl only lets the ceph user run the helper, which
  // validates its arguments and execs the fixed nvme command line
  SubProcessTimed nvmecli(
    "sudo", SubProcess::CLOSE, SubProcess::PIPE, SubProcess::CLOSE,
    timeout);
  nvmecli.add_cmd_args(
    BLOCK_DEVICE_HEALTH_HELPER,
    "nvme",
    vendor.c_str(),
    device.c_str(),
    NULL);
  int ret = nvmecli.spawn();
  if (ret != 0) {
    *result = std::string("error spawning nvme command: ") + nvmecli.err();
    return ret;
  }

  bufferlist output;
  ret = output.read_fd(nvmecli.get_stdout(), 100*1024);
  if (ret < 0) {
    bufferlist err;
    err.read_fd(nvmecli.get_stderr(), 100 * 1024);
    *result = std::string("failed to execute nvme: ") + err.to_str();
  } else {
    ret = 0;
    *result = output.to_str();
  }

  if (nvmecli.join() != 0) {
    *result = std::string("nvme returned an error: ") + nvmecli.err();
    return -EINVAL;
  }

  return ret;
}

// 通过链接目标末段匹配设备，返回能描述槽位的链接路径。
std::string get_device_path(const std::string& devname,
			    std::string *err)
{
  std::set<std::string> links;
  // 将候选链接名读入有序集合，多个匹配时采用遍历到的第一个。
  int r = easy_readdir("/dev/disk/by-path", &links);
  // 枚举失败直接写入错误串，调用方在此路径必须传入有效指针。
  if (r < 0) {
    *err = "unable to list contents of /dev/disk/by-path: "s +
      cpp_strerror(r);
    return {};
  }
  // 逐个读取链接目标，不要求目标是绝对路径。
  for (auto& i : links) {
    char fn[PATH_MAX];
    char target[PATH_MAX+1];
    snprintf(fn, sizeof(fn), "/dev/disk/by-path/%s", i.c_str());
    // 返回值是写入的字节数，链接读取不会自动追加结束符。
    int r = readlink(fn, target, sizeof(target));
    // 读取失败或没有空间补结束符时跳过该候选。
    if (r < 0 || r >= (int)sizeof(target))
      continue;
    // 补齐字符串结束符后才能按名称比较。
    target[r] = 0;
    // 先检查长度，再要求设备名之前有斜线，防止只匹配到更长名称的后缀。
    if ((unsigned)r > devname.size() + 1 &&
	strncmp(target + r - devname.size(), devname.c_str(), r) == 0 &&
	target[r - devname.size() - 1] == '/') {
      // 返回链接本身，保留槽位信息而非目标设备名。
      return fn;
    }
  }
  // 所有候选均不匹配时写明缺失的设备名。
  *err = "no symlink to "s + devname + " in /dev/disk/by-path";
  return {};
}

static int block_device_run_smartctl(const string& devname, int timeout,
				     std::string *result)
{
  string device = "/dev/" + devname;

  // when using --json, smartctl will report its errors in JSON format to stdout 
  // sudoers.d/ceph-smartctl only lets the ceph user run the helper, which
  // validates the device path and execs `smartctl -x --json=o <dev>`
  SubProcessTimed smartctl(
    "sudo", SubProcess::CLOSE, SubProcess::PIPE, SubProcess::CLOSE,
    timeout);
  smartctl.add_cmd_args(
    BLOCK_DEVICE_HEALTH_HELPER,
    "smartctl",
    device.c_str(),
    NULL);

  int ret = smartctl.spawn();
  if (ret != 0) {
    *result = std::string("error spawning smartctl: ") + smartctl.err();
    return ret;
  }

  bufferlist output;
  ret = output.read_fd(smartctl.get_stdout(), 100*1024);
  if (ret < 0) {
    *result = std::string("failed read smartctl output: ") + cpp_strerror(-ret);
  } else {
    ret = 0;
    *result = output.to_str();
  }

  int joinerr = smartctl.join();
  // Bit 0: Command line did not parse.
  // Bit 1: Device open failed, device did not return an IDENTIFY DEVICE structure, or device is in a low-power mode (see '-n' option above).
  // Bit 2: Some SMART or other ATA command to the disk failed, or there was a checksum error in a SMART data structure (see '-b' option above).
  // Bit 3: SMART status check returned "DISK FAILING".
  // Bit 4: We found prefail Attributes <= threshold.
  // Bit 5: SMART status check returned "DISK OK" but we found that some (usage or prefail) Attributes have been <= threshold at some time in the past.
  // Bit 6: The device error log contains records of errors.
  // Bit 7: The device self-test log contains records of errors.  [ATA only] Failed self-tests outdated by a newer successful extended self-test are ignored.
  if (joinerr & 3) {
    *result = "smartctl returned an error ("s + stringify(joinerr) +
      "): stderr:\n"s + smartctl.err() + "\nstdout:\n"s + *result;
    return -EINVAL;
  }

  return ret;
}

static std::string escape_quotes(const std::string& s)
{
  std::string r = s;
  auto pos = r.find("\"");
  while (pos != std::string::npos) {
    r.replace(pos, 1, "\"");
    pos = r.find("\"", pos + 1);
  }
  return r;
}

int block_device_get_metrics(const string& devname, int timeout,
			     json_spirit::mValue *result)
{
  std::string s;

  // smartctl
  if (int r = block_device_run_smartctl(devname, timeout, &s);
      r != 0) {
    string orig = s;
    s = "{\"error\": \"smartctl failed\", \"dev\": \"/dev/";
    s += devname;
    s += "\", \"smartctl_error_code\": " + stringify(r);
    s += ", \"smartctl_output\": \"" + escape_quotes(orig);
    s += + "\"}";
  } else if (!json_spirit::read(s, *result)) {
    string orig = s;
    s = "{\"error\": \"smartctl returned invalid JSON\", \"dev\": \"/dev/";
    s += devname;
    s += "\",\"output\":\"";
    s += escape_quotes(orig);
    s += "\"}";
  }
  if (!json_spirit::read(s, *result)) {
    return -EINVAL;
  }

  json_spirit::mObject& base = result->get_obj();
  string vendor = get_device_vendor(devname);
  if (vendor.size()) {
    base["nvme_vendor"] = vendor;
    s.clear();
    json_spirit::mValue nvme_json;
    if (int r = block_device_run_vendor_nvme(devname, vendor, timeout, &s);
	r == 0) {
      if (json_spirit::read(s, nvme_json) != 0) {
	base["nvme_smart_health_information_add_log"] = nvme_json;
      } else {
	base["nvme_smart_health_information_add_log_error"] = "bad json output: "
	  + s;
      }
    } else {
      base["nvme_smart_health_information_add_log_error_code"] = r;
      base["nvme_smart_health_information_add_log_error"] = s;
    }
  } else {
    base["nvme_vendor"] = "unknown";
  }

  return 0;
}

#elif defined(__APPLE__)
#include <sys/disk.h>

// 苹果平台不使用 Linux 属性树，误入此接口会触发断言。
const char *BlkDev::sysfsdir() const {
  assert(false);  // Should never be called on Apple
  return "";
}

// 从已打开节点的文件状态生成十进制设备号文本。
int BlkDev::dev(char *dev, size_t max) const
{
  struct stat sb;

  // 读取状态失败时不写输出缓冲。
  if (fstat(fd, &sb) < 0)
    return -errno;

  // 这里直接格式化特殊设备号，不拆分主次编号。
  snprintf(dev, max, "%" PRIu64, (uint64_t)sb.st_rdev);

  return 0;
}

// 分别查询块大小和块数，两者都成功后才计算容量。
int BlkDev::get_size(int64_t *psize) const
{
  unsigned long blocksize = 0;
  // 第一次控制调用取得每块的字节数。
  int ret = ::ioctl(fd, DKIOCGETBLOCKSIZE, &blocksize);
  // 块大小查询失败时跳过块数查询，保留第一次错误。
  if (!ret) {
    unsigned long nblocks;
    // 取得介质块数后先扩宽再相乘，输出单位为字节。
    ret = ::ioctl(fd, DKIOCGETBLOCKCOUNT, &nblocks);
    if (!ret)
      *psize = (int64_t)nblocks * blocksize;
  }
  // 任一步失败都将系统错误转成负值返回。
  if (ret < 0)
    ret = -errno;
  return ret;
}

// 本平台没有实现属性文件解析，固定返回零。
int64_t BlkDev::get_int_property(const char* prop) const
{
  return 0;
}

// 能力探测固定关闭丢弃路径。
bool BlkDev::support_discard() const
{
  return false;
}

// 即使直接调用也不会向设备提交丢弃范围。
int BlkDev::discard(int64_t offset, int64_t len) const
{
  return -EOPNOTSUPP;
}

// 返回零表示此处没有提供传输大小建议。
int BlkDev::get_optimal_io_size() const
{
  return 0;
}

// 固定按非旋转介质报告，没有查询硬件转速。
bool BlkDev::is_rotational() const
{
  return false;
}

// 节点查询失败且不写调用方的输出。
int BlkDev::get_numa_node(int *node) const
{
  return -1;
}

// 型号接口不填充缓冲，返回操作不支持。
int BlkDev::model(char *model, size_t max) const
{
  return -EOPNOTSUPP;
}

// 序列号需由其他来源提供，本实现直接报告不支持。
int BlkDev::serial(char *serial, size_t max) const
{
  return -EOPNOTSUPP;
}

// 目录反查会在分区解析这一步收到不支持错误。
int BlkDev::partition(char *partition, size_t max) const
{
  return -EOPNOTSUPP;
}

// 无法从本平台实现取得整盘名。
int BlkDev::wholedisk(char *device, size_t max) const
{
  return -EOPNOTSUPP;
}


// 本平台没有映射层遍历，原集合保持不变。
void get_dm_parents(const std::string& dev, std::set<std::string> *ls)
{
}

// 此空实现也不会将输入名补入结果。
void get_raw_devices(const std::string& in,
		     std::set<std::string> *ls)
{
}

// 硬件标识查询返回空串，可选错误串标明尚未实现。
std::string get_device_id(const std::string& devname,
			  std::string *err)
{
  // FIXME: implement me
  if (err) {
    *err = "not implemented";
  }
  return std::string();
}

// 槽位查找同样缺失，上层可单独记录路径错误。
std::string get_device_path(const std::string& devname,
			    std::string *err)
{
  // FIXME: implement me
  if (err) {
    *err = "not implemented";
  }
  return std::string();
}

#elif defined(__FreeBSD__)

// 此平台通过设备控制接口取属性，不能访问 Linux 属性根目录。
const char *BlkDev::sysfsdir() const {
  assert(false);  // Should never be called on FreeBSD
  return "";
}

// 从文件状态取得特殊设备号，按十进制写入输出区。
int BlkDev::dev(char *dev, size_t max) const
{
  struct stat sb;

  // 状态读取失败时返回对应的负错误码。
  if (fstat(fd, &sb) < 0)
    return -errno;

  snprintf(dev, max, "%" PRIu64, (uint64_t)sb.st_rdev);

  return 0;
}

// 直接向介质查询总字节数，无需再乘以块大小。
int BlkDev::get_size(int64_t *psize) const
{
  int ret = ::ioctl(fd, DIOCGMEDIASIZE, psize);
  // 查询失败只返回负错误码，容量输出不可用。
  if (ret < 0)
    ret = -errno;
  return ret;
}

// 通用数字属性查询固定给出零，节点查询也会读到这个值。
int64_t BlkDev::get_int_property(const char* prop) const
{
  return 0;
}

// 启用相关编译选项后才查询可删除属性，查询失败或未启用均返回假。
bool BlkDev::support_discard() const
{
#ifdef FREEBSD_WITH_TRIM
  // there is no point to claim support of discard, but
  // unable to do so.
  struct diocgattr_arg arg;

  strlcpy(arg.name, "GEOM::candelete", sizeof(arg.name));
  arg.len = sizeof(arg.value.i);
  if (ioctl(fd, DIOCGATTR, &arg) == 0) {
    return (arg.value.i != 0);
  } else {
    return false;
  }
#endif
  return false;
}

// 即使探测到设备支持删除，这个提交接口仍固定报告不支持。
int BlkDev::discard(int64_t offset, int64_t len) const
{
  return -EOPNOTSUPP;
}

// 本实现没有给出建议传输长度。
int BlkDev::get_optimal_io_size() const
{
  return 0;
}

// 支持转速查询的版本仅在明确标为非旋转时返回假，旧版本和未知值按旋转处理。
bool BlkDev::is_rotational() const
{
#if __FreeBSD_version >= 1200049
  struct diocgattr_arg arg;

  strlcpy(arg.name, "GEOM::rotation_rate", sizeof(arg.name));
  arg.len = sizeof(arg.value.u16);

  int ioctl_ret = ioctl(fd, DIOCGATTR, &arg);
  bool ret;
  if (ioctl_ret < 0 || arg.value.u16 == DISK_RR_UNKNOWN)
    // DISK_RR_UNKNOWN usually indicates an old drive, which is usually spinny
    ret = true;
  else if (arg.value.u16 == DISK_RR_NON_ROTATING)
    ret = false;
  else if (arg.value.u16 >= DISK_RR_MIN && arg.value.u16 <= DISK_RR_MAX)
    ret = true;
  else
    ret = true;     // Invalid value.  Probably spinny?

  return ret;
#else
  return true;      // When in doubt, it's probably spinny
#endif
}

// 本分支的属性读取固定为零，因此成功返回的节点零并非探测结果。
int BlkDev::get_numa_node(int *node) const
{
  int numa = get_int_property("device/device/numa_node");
  if (numa < 0)
    return -1;
  *node = numa;
  return 0;
}

// 从磁盘描述中去掉首个字段，保留后面的型号文本。
int BlkDev::model(char *model, size_t max) const
{
  struct diocgattr_arg arg;

  // 指定描述属性名和接收字符串的容量。
  strlcpy(arg.name, "GEOM::descr", sizeof(arg.name));
  arg.len = sizeof(arg.value.str);
  // 控制调用失败时直接返回，避免解析未填充的描述。
  if (ioctl(fd, DIOCGATTR, &arg) < 0) {
    return -errno;
  }

  // The GEOM description is of the form "vendor product" for SCSI disks
  // and "ATA device_model" for ATA disks.  Some vendors choose to put the
  // vendor name in device_model, and some don't.  Strip the first bit.
  char *p = arg.value.str;
  // 空描述对应空型号，仍按查询成功返回。
  if (p == NULL || *p == '\0') {
    *model = '\0';
  } else {
    // 按第一个空格切开，后续复制依赖描述中存在分隔符。
    (void) strsep(&p, " ");
    snprintf(model, max, "%s", p);
  }

  return 0;
}

// 用专用设备标识查询取得序列号。
int BlkDev::serial(char *serial, size_t max) const
{
  char ident[DISK_IDENT_SIZE];

  // 查询失败不复制局部数组，保留系统错误。
  if (ioctl(fd, DIOCGIDENT, ident) < 0)
    return -errno;

  // 按调用方给定的容量回填序列号。
  snprintf(serial, max, "%s", ident);

  return 0;
}

// 此处没有枚举映射依赖，调用方集合不变。
void get_dm_parents(const std::string& dev, std::set<std::string> *ls)
{
}

// 此平台未把设备短名展开成底层盘集合。
void get_raw_devices(const std::string& in,
		     std::set<std::string> *ls)
{
}

// 缺少设备标识实现，提供错误缓冲时附带平台说明。
std::string get_device_id(const std::string& devname,
			  std::string *err)
{
  // FIXME: implement me for freebsd
  if (err) {
    *err = "not implemented for FreeBSD";
  }
  return std::string();
}

// 槽位路径不可用时返回空串，供元数据层记录缺项。
std::string get_device_path(const std::string& devname,
			    std::string *err)
{
  // FIXME: implement me for freebsd
  if (err) {
    *err = "not implemented for FreeBSD";
  }
  return std::string();
}

int block_device_run_smartctl(const char *device, int timeout,
			      std::string *result)
{
  // FIXME: implement me for freebsd
  return -EOPNOTSUPP;  
}

int block_device_get_metrics(const string& devname, int timeout,
                             json_spirit::mValue *result)
{
  // FIXME: implement me for freebsd
  return -EOPNOTSUPP;  
}

int block_device_run_nvme(const char *device, const char *vendor, int timeout,
             std::string *result)
{
  return -EOPNOTSUPP;
}

// 通过打开的描述符向内核请求设备名，复用于分区和整盘解析。
static int block_device_devname(int fd, char *devname, size_t max)
{
  struct fiodgname_arg arg;

  // 将调用方的缓冲地址与字节容量一起传给控制接口。
  arg.buf = devname;
  arg.len = max;
  // 查询失败立即保存系统错误的相反数。
  if (ioctl(fd, FIODGNAME, &arg) < 0)
    return -errno;
  return 0;
}

// 由内核设备名拼出带设备目录的分区路径。
int BlkDev::partition(char *partition, size_t max) const
{
  char devname[PATH_MAX];

  // 取名失败时不尝试拼接路径。
  if (block_device_devname(fd, devname, sizeof(devname)) < 0)
    return -errno;
  snprintf(partition, max, "/dev/%s", devname);
  return 0;
}

// 保留设备名前缀和第一段连续数字，去掉分区后缀。
int BlkDev::wholedisk(char *wd, size_t max) const
{
  char devname[PATH_MAX];

  // 先取得完整设备名，再依据字符位置拆出整盘。
  if (block_device_devname(fd, devname, sizeof(devname)) < 0)
    return -errno;

  // 首段数字的起点也是设备类型前缀的长度。
  size_t first_digit = strcspn(devname, "0123456789");
  // first_digit now indexes the first digit or null character of devname
  // 连续数字的长度加上起点得到要保留的总字符数。
  size_t next_nondigit = strspn(&devname[first_digit], "0123456789");
  next_nondigit += first_digit;
  // next_nondigit now indexes the first alphabetic or null character after the
  // unit number
  // 复制上限按名称计算，未使用传入容量，目标须容纳前缀、编号和结束符。
  strlcpy(wd, devname, next_nondigit + 1);
  return 0;
}

#else

// 其他平台没有系统属性树实现，调用该入口会触发断言。
const char *BlkDev::sysfsdir() const {
  assert(false);  // Should never be called on non-Linux
  return "";
}

// 兜底分支无法生成设备号文本。
int BlkDev::dev(char *dev, size_t max) const
{
  return -EOPNOTSUPP;
}

// 容量查询返回不支持，调用方不能读取大小输出。
int BlkDev::get_size(int64_t *psize) const
{
  return -EOPNOTSUPP;
}

// 未提供丢弃能力探测，默认关闭该路径。
bool BlkDev::support_discard() const
{
  return false;
}

// 此处带额外描述符参数的实现直接报告不支持。
int BlkDev::discard(int fd, int64_t offset, int64_t len) const
{
  return -EOPNOTSUPP;
}

// 此处按名查询的实现固定返回假，未读取介质特性。
bool BlkDev::is_rotational(const char *devname) const
{
  return false;
}

// 缺少型号查询接口时保留调用方缓冲。
int BlkDev::model(char *model, size_t max) const
{
  return -EOPNOTSUPP;
}

// 设备序列号不可用，返回不支持。
int BlkDev::serial(char *serial, size_t max) const
{
  return -EOPNOTSUPP;
}

// 兜底分支无法把设备号转换成分区路径。
int BlkDev::partition(char *partition, size_t max) const
{
  return -EOPNOTSUPP;
}

// 整盘名解析失败，字符串重载会保留先前的值。
int BlkDev::wholedisk(char *wd, size_t max) const
{
  return -EOPNOTSUPP;
}

// 无映射依赖可追加，原集合保持不变。
void get_dm_parents(const std::string& dev, std::set<std::string> *ls)
{
}

// 本分支不尝试按输入名推断底层设备。
void get_raw_devices(const std::string& in,
		     std::set<std::string> *ls)
{
}

// 返回空标识并按需填写未实现的原因。
std::string get_device_id(const std::string& devname,
			  std::string *err)
{
  // not implemented
  if (err) {
    *err = "not implemented";
  }
  return std::string();
}

// 返回空槽位路径，允许调用方省略错误缓冲。
std::string get_device_path(const std::string& devname,
			  std::string *err)
{
  // not implemented
  if (err) {
    *err = "not implemented";
  }
  return std::string();
}

int block_device_run_smartctl(const char *device, int timeout,
			      std::string *result)
{
  return -EOPNOTSUPP;
}

int block_device_get_metrics(const string& devname, int timeout,
                             json_spirit::mValue *result)
{
  return -EOPNOTSUPP;
}

int block_device_run_nvme(const char *device, const char *vendor, int timeout,
            std::string *result)
{
  return -EOPNOTSUPP;
}

#endif



// 将设备清单、硬件标识和槽位路径分别汇入守护进程元数据。
void get_device_metadata(
  const std::set<std::string>& devnames,
  std::map<std::string,std::string> *pm,
  std::map<std::string,std::string> *errs)
{
  // 先记录全部设备名，后续查询失败也不会将设备从清单剔除。
  (*pm)["devices"] = stringify(devnames);
  // 直接引用映射中的两个字符串，已有内容会继续追加。
  string &devids = (*pm)["device_ids"];
  string &devpaths = (*pm)["device_paths"];
  // 按集合顺序逐盘查询，错误串在每轮重新创建。
  for (auto& dev : devnames) {
    string err;
    // 提供有效错误缓冲，使标识回退路径也检查字段是否完整。
    string id = get_device_id(dev, &err);
    // 仅非空标识进入映射，失败时仍继续查询同一设备的槽位。
    if (id.size()) {
      // 已有条目才添加逗号，首个成功项前不留分隔符。
      if (!devids.empty()) {
	devids += ",";
      }
      // 记录设备名与标识的对应关系，避免依赖清单位置。
      devids += dev + "=" + id;
    } else {
      // 标识查询失败先写入该设备的错误说明。
      (*errs)[dev] = " no unique device id for "s + dev + ": " + err;
    }
    // 独立查找槽位路径，硬件标识缺失不阻止这一步。
    string path = get_device_path(dev, &err);
    // 路径映射只收录成功项，其条目数可能与标识映射不同。
    if (path.size()) {
      // 按路径列表自身的内容决定是否添加分隔符。
      if (!devpaths.empty()) {
	devpaths += ",";
      }
      devpaths += dev + "=" + path;
    } else {
      // 追加路径错误，保留同一设备此前的标识失败原因。
      (*errs)[dev] += " no unique device path for "s + dev + ": " + err;
    }
  }
}
