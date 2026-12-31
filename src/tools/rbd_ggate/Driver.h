// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_GGATE_DRIVER_H
#define CEPH_RBD_GGATE_DRIVER_H

#include <map>
#include <string>

#include "ggate_drv.h"

namespace rbd {
namespace ggate {

struct Request;

// 封装一个 GEOM Gate 设备，收发线程共用创建时取得的控制句柄。
class Driver {
public:
  // 两项依次是裸设备名和创建时写入的描述，描述可用于反查镜像。
  typedef std::pair<std::string, std::string> DevInfo;
  // 尝试使内核提供 Gate 控制接口，失败返回负错误码。
  static int load();
  // 解除映射只需设备名，无需持有创建者的句柄。
  static int kill(const std::string &devname);
  // 成功时按单元号字符串重建所有 Gate 设备的索引，调用方再筛选 RBD。
  static int list(std::map<std::string, DevInfo> *devices);

  // 先保存映射参数，实际设备在 init 中创建。
  Driver(const std::string &devname, size_t sectorsize, size_t mediasize,
         bool readonly, const std::string &info);

  // 空名称允许自动分配，成功后可查询最终名称。
  int init();
  // 强制销毁设备并释放底层结构，此后不能复用该句柄。
  void shut_down();

  // 返回不含 /dev/ 前缀的名称。
  std::string get_devname() const;

  // 成功时交出一笔待应答请求，失败时不写输出指针。
  int recv(Request **req);
  // 无论应答是否成功都消耗请求，返回值只反映回送状态。
  int send(Request *req);

  // 按字节修改设备容量，镜像本身已由外部调整。
  int resize(size_t newsize);

private:
  // 用户指定的名称或创建成功后补入的自动名称。
  std::string m_devname;
  // 单个逻辑扇区的字节数，映射入口固定传入 512。
  size_t m_sectorsize;
  // 创建时的镜像字节数，后续只在设备改容成功后更新。
  size_t m_mediasize;
  // 为真时在创建设备时设置内核只读标志。
  bool m_readonly;
  // 以 RBD 前缀标识映射来源，包含池、可选命名空间、镜像及可选快照。
  std::string m_info;
  // 创建成功后指向控制描述符和单元号，销毁不会自动置空。
  ggate_drv_t m_drv = 0;
};

} // namespace ggate
} // namespace rbd

#endif // CEPH_RBD_GGATE_DRIVER_H

