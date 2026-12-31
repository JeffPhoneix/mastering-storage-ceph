// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_JOURNAL_UTILS_H
#define CEPH_LIBRBD_JOURNAL_UTILS_H

#include "include/common_fwd.h"
#include "include/int_types.h"
#include "include/Context.h"
#include "cls/journal/cls_journal_types.h"
#include <list>


namespace librbd {
namespace journal {

struct TagData;

namespace util {

// 把底层分配标签的回调转换为镜像日志可用的标签编号和属主信息。
struct C_DecodeTag : public Context {
  // 借用调用方的集群上下文记录分配或解码错误。
  CephContext *cct;
  // 调用者指定的互斥锁，同时保护编号和标签内容的写入。
  ceph::mutex *lock;
  // 指向接收新标签编号的位置，解码失败时也可能已经改写。
  uint64_t *tag_tid;
  // 原地接收属主和前驱，调用者须先检查完成状态。
  TagData *tag_data;
  // 接收分配或解码结果的下游回调。
  Context *on_finish;

  // 由 Journaler 异步填充的原始标签，存活至本回调销毁。
  cls::journal::Tag tag;

  // 绑定外部输出和锁，调用者需让它们保持有效直到处理结束。
  C_DecodeTag(CephContext *cct, ceph::mutex *lock, uint64_t *tag_tid,
              TagData *tag_data, Context *on_finish)
    : cct(cct), lock(lock), tag_tid(tag_tid), tag_data(tag_data),
      on_finish(on_finish) {
  }

  // 先在处理函数中更新输出并解锁，再允许下游回调重入日志。
  void complete(int r) override {
    on_finish->complete(process(r));
    // 业务结果已送出，调用基类完成流程释放本回调。
    Context::complete(0);
  }
  // 基类回收时无需再次通知调用者。
  void finish(int r) override {
  }

  // 分配成功后才读取原始标签，返回首个失败码。
  int process(int r);

  // 从给定游标解析标签内容，把缓冲区异常转成负错误码。
  static int decode(bufferlist::const_iterator *it, TagData *tag_data);

};

// 打开或刷新日志时，从查询结果中提取最新标签。
struct C_DecodeTags : public Context {
  // 沿用底层返回顺序，列表尾部对应最新标签。
  typedef std::list<cls::journal::Tag> Tags;

  // 供查询失败、空列表和解码失败路径记录原因。
  CephContext *cct;
  // 保护调用方提供的输出，刷新时可指向临时结果自己的锁。
  ceph::mutex *lock;
  // 接收尾部标签编号，不能单凭编号变化判定查询成功。
  uint64_t *tag_tid;
  // 接收与该编号对应的属主及前驱信息。
  TagData *tag_data;
  // 向打开或刷新流程报告查询和解码的最终状态。
  Context *on_finish;

  // 由底层查询直接填充，在完成通知前由当前对象保管。
  Tags tags;

  // 保存输出地址及其配套锁，查询期间不占用这把锁。
  C_DecodeTags(CephContext *cct, ceph::mutex *lock, uint64_t *tag_tid,
               TagData *tag_data, Context *on_finish)
    : cct(cct), lock(lock), tag_tid(tag_tid), tag_data(tag_data),
      on_finish(on_finish) {
  }

  // 处理函数返回时已经解锁，下游可安全地再次获取同一把锁。
  void complete(int r) override {
    on_finish->complete(process(r));
    // 基类负责销毁回调及其中保存的标签列表。
    Context::complete(0);
  }
  // 下游已在完成入口获知结果，回收阶段无需再转发。
  void finish(int r) override {
  }

  // 查询成功但列表为空时返回缺失错误，否则解析最后一项。
  int process(int r);
};

} // namespace util
} // namespace journal
} // namespace librbd

#endif // CEPH_LIBRBD_JOURNAL_UTILS_H
