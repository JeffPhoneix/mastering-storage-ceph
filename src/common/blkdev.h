// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_COMMON_BLKDEV_H
#define __CEPH_COMMON_BLKDEV_H

#include <set>
#include <map>
#include <string>
#include "json_spirit/json_spirit_value.h"

// 从目录所在文件系统解析分区路径和整盘名，两个输出区各需容纳指定字节数。
extern int get_device_by_path(const char *path, char* partition, char* device, size_t max);

// 将设备管理器提供的编码型号归一化，供拼接设备标识。
extern std::string _decode_model_enc(const std::string& in);  // helper, exported only so we can unit test

// 按设备名查询硬件标识，可传入错误串接收缺失原因。
// get $vendor_$model_$serial style device id
extern std::string get_device_id(const std::string& devname,
				 std::string *err=0);

// 查找指向设备的槽位链接，Linux 失败分支会直接写错误串，调用时须提供存储。
// get /dev/disk/by-path/... style device id that is stable for a disk slot across reboots etc
extern std::string get_device_path(const std::string& devname,
				   std::string *err=0);

// 汇总设备集合并分别追加标识和槽位映射，失败信息按设备名保存。
// populate daemon metadata map with device info
extern void get_device_metadata(
  const std::set<std::string>& devnames,
  std::map<std::string,std::string> *pm,
  std::map<std::string,std::string> *errs);

// 将映射设备依赖的各层设备名追加到集合中。
extern void get_dm_parents(const std::string& dev, std::set<std::string> *ls);
extern int block_device_get_metrics(const std::string& devname, int timeout,
				    json_spirit::mValue *result);

// 展开映射层并把分区归到整盘，多个分支共享结果集合去重。
// do everything to translate a device to the raw physical devices that
// back it, including partitions -> wholedisks and dm -> constituent devices.
extern void get_raw_devices(const std::string& in,
			    std::set<std::string> *ls);

// 封装设备查询，描述符方式还可直接对已打开的设备执行操作。
class BlkDev {
public:
  // 借用打开的描述符，调用方须保持其有效。
  BlkDev(int fd);
  // 按内核设备名构造，查询时再解析路径，不主动打开设备。
  BlkDev(const std::string& devname);
  /* GoogleMock requires a virtual destructor */
  // 销毁包装对象不会关闭外部传入的描述符。
  virtual ~BlkDev() {}

  // 请求释放从字节偏移开始的指定字节范围，Linux 直接返回系统调用结果。
  // from an fd
  int discard(int64_t offset, int64_t len) const;
  // 查询设备总字节数，调用者须先检查返回值。
  int get_size(int64_t *psize) const;
  // 块设备节点取其设备号，目录等对象取所在文件系统的设备号。
  int get_devid(dev_t *id) const;
  // 把设备号对应的设备路径写入调用方缓冲区。
  int partition(char* partition, size_t max) const;
  // 查询设备是否报告可用的丢弃能力，实际请求仍可能失败。
  // from a device (e.g., "sdb")
  bool support_discard() const;
  // 返回建议的输入输出字节数，零表示没有可用建议。
  int get_optimal_io_size() const;
  // 给上层提供介质分类，各平台对未知属性的处理不同。
  bool is_rotational() const;
  // 成功时写入设备所在的内存访问节点编号。
  int get_numa_node(int *node) const;
  // 按平台格式写入设备号文本，长度上限以字节计。
  int dev(char *dev, size_t max) const;
  // 从设备属性读取厂商字符串。
  int vendor(char *vendor, size_t max) const;
  // 查询型号，供硬件标识缺失时使用。
  int model(char *model, size_t max) const;
  // 查询序列号以区分同型号的多块磁盘。
  int serial(char *serial, size_t max) const;

  // 提供 Linux 设备属性树的根目录。
  /* virtual for testing purposes */
  virtual const char *sysfsdir() const;
  // 解析整盘名供属性查找，不带设备目录前缀。
  virtual int wholedisk(char* device, size_t max) const;
  // 字符串重载暂存解析结果，只在非负返回时覆盖调用方的值。
  int wholedisk(std::string *s) const {
    char out[PATH_MAX] = {0};
    // 复用平台实现，传入临时数组的实际容量。
    int r = wholedisk(out, sizeof(out));
    // 失败时原样传递错误，保留调用方之前的字符串。
    if (r < 0) {
      return r;
    }
    // 复制到调用方拥有的字符串，避免借用栈上数组。
    *s = out;
    return r;
  }

protected:
  // 读取十进制设备属性，负返回值可表示读取失败。
  int64_t get_int_property(const char* prop) const;
  // 将属性首行读入外部缓冲区并去掉行尾换行。
  int64_t get_string_property(const char* prop, char *val,
    size_t maxlen) const;

private:
  // 负值表示没有借用描述符，支持按名查询的操作改用设备名。
  int fd = -1;
  // 持有设备名副本，供拼接设备节点和属性路径。
  std::string devname;
};

#endif
