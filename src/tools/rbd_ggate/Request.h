// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_GGATE_REQUEST_H
#define CEPH_RBD_GGATE_REQUEST_H

#include "ggate_drv.h"

namespace rbd {
namespace ggate {

// 一笔内核请求从接收、镜像回调到回送都使用同一个包装对象。
struct Request {
  // 数值必须与驱动层命令枚举一致，取命令时直接转换。
  enum Command {
    // 未识别的内核操作会走接收线程的异常分支。
    Unknown = 0,
    // 写入随请求交来的数据。
    Write = 1,
    // 读取结果在回送前填入驱动缓冲区。
    Read = 2,
    // 刷新针对整个镜像，不使用请求范围。
    Flush = 3,
    // 丢弃指定字节区间，无需写入载荷。
    Discard = 4,
  };

  // 原始控制块由底层发送函数释放，包装对象没有代管它的析构逻辑。
  ggate_drv_req_t req;
  // 写时引用摘下的载荷，读时接收 librbd 汇总的结果。
  bufferlist bl;

  // 保留控制块指针，不复制其中的序号和范围。
  Request(ggate_drv_req_t req) : req(req) {
  }

  // 返回内核分配的请求序号，可跨异步阶段关联同一笔操作。
  uint64_t get_id() {
    return ggate_drv_req_id(req);
  }

  // 取驱动已从 BIO 类型转换出的命令编号。
  Command get_cmd() {
    return static_cast<Command>(ggate_drv_req_cmd(req));
  }

  // 返回请求字节数，成功读回送时也以此为目标长度。
  size_t get_length() {
    return ggate_drv_req_length(req);
  }

  // 返回镜像起点起算的字节偏移，无需乘以扇区大小。
  uint64_t get_offset() {
    return ggate_drv_req_offset(req);
  }

  // 读取控制块中的状态，零表示成功。
  uint64_t get_error() {
    return ggate_drv_req_error(req);
  }

  // 应答使用正的错误号，镜像返回的负错误码由回调转换。
  void set_error(int error) {
    ggate_drv_req_set_error(req, error);
  }
};

} // namespace ggate
} // namespace rbd

#endif // CEPH_RBD_GGATE_REQUEST_H
