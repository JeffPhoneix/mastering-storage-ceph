// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_GGATE_GGATE_DRV_H
#define CEPH_RBD_GGATE_GGATE_DRV_H

#ifdef __cplusplus
extern "C" {
#endif

#include <sys/param.h>

#include <stdbool.h>
#include <stdint.h>

// 不透明设备句柄，内部保存控制描述符和内核单元号。
typedef void *ggate_drv_t;
// 不透明请求句柄，贯穿一次内核取件和完成应答。
typedef void *ggate_drv_req_t;

/*
 * GGATE driver commands. They are mapped to GgateReq::Command.
 */
// 数值与 C++ 层的 Request::Command 一一对应。
enum {
  // 未映射的 BIO 命令不会被当成普通读写。
  GGATE_DRV_CMD_UNKNOWN = 0,
  // 写载荷由接收端取走。
  GGATE_DRV_CMD_WRITE = 1,
  // 读结果在应答时填回。
  GGATE_DRV_CMD_READ = 2,
  // 刷新无需指定数据范围。
  GGATE_DRV_CMD_FLUSH = 3,
  // 将内核删除操作表示为范围丢弃。
  GGATE_DRV_CMD_DISCARD = 4,
};

// 一条 Gate 拓扑记录，尚未根据映射来源筛选。
struct ggate_drv_info {
  // 内核单元号的字符串表示，作为设备索引键。
  char id[16];
  // 不带设备目录的 GEOM 名称。
  char name[NAME_MAX];
  // 创建时提供的描述，可包含镜像和快照路径。
  char info[2048]; /* G_GATE_INFOSIZE */
};

// 取得内核请求序号，用于关联异步应答。
uint64_t ggate_drv_req_id(ggate_drv_req_t req);
// 将 BIO 操作码转换为上面的跨语言命令编号。
int ggate_drv_req_cmd(ggate_drv_req_t req);
// 借用仍附在控制块上的数据区，不转移所有权。
void *ggate_drv_req_buf(ggate_drv_req_t req);
// 返回本笔操作的字节长度。
size_t ggate_drv_req_length(ggate_drv_req_t req);
// 返回设备内的字节偏移。
uint64_t ggate_drv_req_offset(ggate_drv_req_t req);
// 读取内核取件状态或上层填入的应答错误号。
int ggate_drv_req_error(ggate_drv_req_t req);

// 设置应答状态，成功填零，失败填正错误号。
void ggate_drv_req_set_error(ggate_drv_req_t req, int error);
// 摘下数据指针，调用方接管这块由 malloc 分配的内存。
void *ggate_drv_req_release_buf(ggate_drv_req_t req);

// 检查并尝试加载内核 Gate 模块。
int ggate_drv_load();

// 名称为空时长度表示输出容量，否则表示输入名称长度，成功后交出设备句柄。
int ggate_drv_create(char *name, size_t namelen, size_t sectorsize,
    size_t mediasize, bool readonly, const char *info, ggate_drv_t *drv);
// 按单元号强制销毁并释放句柄结构，不返回销毁结果。
void ggate_drv_destroy(ggate_drv_t drv);

// 等待一笔内核操作，成功时由调用方接管请求。
int ggate_drv_recv(ggate_drv_t drv, ggate_drv_req_t *req);
// 回送完成状态后释放请求，即使回送失败也不能再次使用。
int ggate_drv_send(ggate_drv_t drv, ggate_drv_req_t req);

// 将指定设备的介质容量改为给定字节数。
int ggate_drv_resize(ggate_drv_t drv, size_t newsize);

// 无需创建时的句柄，直接按设备名强制解除映射。
int ggate_drv_kill(const char *devname);
// 传入记录容量并回填所需条数，容量不足时返回负的范围错误。
int ggate_drv_list(struct ggate_drv_info *info, size_t *size);

#ifdef __cplusplus
}
#endif

#endif // CEPH_RBD_GGATE_GGATE_DRV_H
