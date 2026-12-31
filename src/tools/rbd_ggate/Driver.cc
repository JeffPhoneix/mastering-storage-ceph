// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <stdlib.h>

#include "common/debug.h"
#include "common/errno.h"
#include "Driver.h"
#include "Request.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd::ggate::Driver: " << this \
                           << " " << __func__ << ": "

namespace rbd {
namespace ggate {

// 将模块可用性检查交给 FreeBSD 驱动层。
int Driver::load() {

  return ggate_drv_load();
}

// 由独立的解除映射进程按名称发起销毁。
int Driver::kill(const std::string &devname) {

  // 这里传入的是去掉设备目录前缀的名称。
  int r = ggate_drv_kill(devname.c_str());

  return r;
}

// 先取得完整设备快照，再替换调用方用于查找映射的索引。
int Driver::list(std::map<std::string, DevInfo> *devices) {
  // 容量按记录数计，底层会回填实际所需条数。
  size_t size = 1024;
  ggate_drv_info *devs = nullptr;
  int r;

  // 每轮重新读取拓扑，所需条数超过上限时保留上轮的范围错误。
  while (size <= 1024 * 1024) {
    // 按最新条数换算分配字节数，此处没有检查分配失败。
    devs = static_cast<ggate_drv_info *>(
        realloc(static_cast<void *>(devs), size * sizeof(*devs)));
    // 同一个参数传入容量并接收本次枚举的总数。
    r = ggate_drv_list(devs, &size);
    // 只有容量不足才按回填条数重试。
    if (r != -ERANGE) {
      break;
    }
  }
  // 枚举失败时跳过清空操作，调用方原有索引保持不变。
  if (r < 0) {
    goto free;
  }

  // 成功取得空快照也要移除旧条目。
  devices->clear();
  // 遍历实际填入的记录，设备名和描述都复制到独立字符串中。
  for (size_t i = 0; i < size; i++) {
    auto &dev = devs[i];
    // 同一单元号再次出现时以后写入的记录为准。
    (*devices)[dev.id] = {dev.name, dev.info};
  }

free:
  // 成功和失败都在这里释放临时记录数组。
  free(devs);

  return r;
}

// 复制映射参数，使后续创建不依赖调用方的字符串存储。
Driver::Driver(const std::string &devname, size_t sectorsize, size_t mediasize,
               bool readonly, const std::string &info)
  : m_devname(devname), m_sectorsize(sectorsize), m_mediasize(mediasize),
    m_readonly(readonly), m_info(info) {
}

// 根据名称是否为空选择自动分配或指定名称创建。
int Driver::init() {
  dout(20) << dendl;

  char name[PATH_MAX];
  size_t namelen;

  // 空字符串请求自动命名，此时长度参数表示可回写的缓冲区容量。
  if (m_devname.empty()) {
    name[0] = '\0';
    namelen = PATH_MAX;
  } else {
    // 指定名称时传入不含结尾空字符的字节数。
    namelen = m_devname.size();
    // 本地数组必须还能容纳结尾空字符，内核字段另有限长检查。
    if (namelen >= PATH_MAX) {
      return -ENAMETOOLONG;
    }
    // 连同结尾空字符一起复制，供底层判断命名方式。
    strncpy(name, m_devname.c_str(), namelen + 1);
  }

  // 把扇区大小、镜像容量、只读标志和映射描述一次交给创建接口。
  int r = ggate_drv_create(name, namelen, m_sectorsize, m_mediasize, m_readonly,
                           m_info.c_str(), &m_drv);
  // 创建失败时不采用输出名称，也没有可供收发的有效句柄。
  if (r < 0) {
    return r;
  }

  // 只有自动命名时才需要保存按返回单元号拼出的设备名。
  if (m_devname.empty()) {
    m_devname = name;
  }

  return 0;
}

// 供映射入口拼接最终设备路径。
std::string Driver::get_devname() const {
  dout(30) << m_devname << dendl;

  return m_devname;
}

// 请求内核撤销映射，底层即使销毁失败也会释放句柄结构。
void Driver::shut_down() {
  dout(20) << dendl;

  // 此调用不等待服务线程或镜像回调退出。
  ggate_drv_destroy(m_drv);
}

// 将通知中重新取得的镜像容量同步给块设备。
int Driver::resize(size_t newsize) {
  dout(20) << "newsize=" << newsize << dendl;

  // 只修改介质字节数，保留原来的扇区大小。
  int r = ggate_drv_resize(m_drv, newsize);
  // 内核拒绝改容时保留旧值，由观察者决定如何停用设备。
  if (r < 0) {
    return r;
  }

  // 设备修改成功后再更新驱动记录的容量。
  m_mediasize = newsize;
  return 0;
}

// 取出一笔内核请求并为跨线程异步处理准备数据。
int Driver::recv(Request **req) {
  dout(20) << dendl;

  ggate_drv_req_t req_;

  // 等待内核交出带序号、范围和命令的控制块。
  int r = ggate_drv_recv(m_drv, &req_);
  // 取消也以负值返回，接收线程据此发起停机。
  if (r < 0) {
    return r;
  }

  // 让控制块随请求保留到回送阶段，以原序号应答。
  *req = new Request(req_);

  dout(20) << "req=" << *req << dendl;

  // 只有写入已携带有效载荷，读取仍需保留原缓冲区接收结果。
  if (ggate_drv_req_cmd(req_) == GGATE_DRV_CMD_WRITE) {
    // 从控制块摘下分配的内存，只把实际请求长度交给引用计数缓冲区。
    bufferptr ptr(buffer::claim_malloc(
                    ggate_drv_req_length(req_),
                    static_cast<char *>(ggate_drv_req_release_buf(req_))));
    // 将写数据引用保存在请求中，异步提交时无需再复制这段载荷。
    (*req)->bl.push_back(ptr);
  }

  return 0;
}

// 将镜像操作状态和必要的读数据交回原内核请求。
int Driver::send(Request *req) {
  dout(20) << "req=" << req << dendl;

  // 仅成功的读需要复制载荷，失败读只上报错误。
  if (ggate_drv_req_cmd(req->req) == GGATE_DRV_CMD_READ &&
      ggate_drv_req_error(req->req) == 0) {
    // 短读已由回调补零，此时必须恰好覆盖内核请求的全部字节。
    ceph_assert(req->bl.length() == ggate_drv_req_length(req->req));
    // TODO: avoid copying?
    // 按顺序将可能分段的读结果复制到内核接口使用的连续缓冲区。
    req->bl.begin().copy(ggate_drv_req_length(req->req),
                 static_cast<char *>(ggate_drv_req_buf(req->req)));
    dout(20) << "copied resulting " << req->bl.length() << " bytes to "
             << ggate_drv_req_buf(req->req) << dendl;
  }

  // 底层提交完成通知并释放控制块，返回值表示通知是否送达。
  int r = ggate_drv_send(m_drv, req->req);

  // 回送失败也释放包装对象及其缓冲区引用，不能拿原请求重试。
  delete req;
  return r;
}

} // namespace ggate
} // namespace rbd
