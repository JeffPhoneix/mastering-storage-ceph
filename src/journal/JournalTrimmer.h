// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_JOURNAL_TRIMMER_H
#define CEPH_JOURNAL_JOURNAL_TRIMMER_H

#include "include/int_types.h"
#include "include/rados/librados.hpp"
#include "include/Context.h"
#include "common/AsyncOpTracker.h"
#include "journal/JournalMetadata.h"
#include "cls/journal/cls_journal_types.h"
#include <functional>

struct Context;

namespace journal {

// 汇集客户端提交进度并按整组回收不再需要的日志对象。
class JournalTrimmer {
public:
  // 组内位置由各分条上的对象号和条目标识组成。
  typedef cls::journal::ObjectSetPosition ObjectSetPosition;

  // 数据对象依前缀寻址，保留边界取自共享元数据。
  JournalTrimmer(librados::IoCtx &ioctx, const std::string &object_oid_prefix,
                 const ceph::ref_t<JournalMetadata> &journal_metadata);
  // 释放前须完成监听注销和异步排空。
  ~JournalTrimmer();

  // 催写未提交的位置，等待跟踪中的回调结束。
  void shut_down(Context *on_finish);

  // 显式清空可覆盖活动组，强制参数控制是否检查注册数量。
  void remove_objects(bool force, Context *on_finish);
  // 传入本地提交序号，允许业务完成顺序不同于分配顺序。
  void committed(uint64_t commit_tid);

private:
  // 延迟构造位置完成上下文，未推进的确认无需占用名额。
  typedef std::function<Context*()> CreateContext;

  // 把头对象变化转交给所属回收器重新计算保留范围。
  struct MetadataListener : public JournalMetadataListener {
    // 借用外层实例，关闭时必须先注销监听。
    JournalTrimmer *journal_trimmer;

    // 在注册之前固定通知的接收者。
    MetadataListener(JournalTrimmer *journal_trimmer)
      : journal_trimmer(journal_trimmer) {
    }
    // 收到通知后从共享元数据重新取客户端位置。
    void handle_update(JournalMetadata *) override {
      journal_trimmer->handle_metadata_updated();
    }
  };

  // 用上下文寿命覆盖一次位置更新，包括被更新位置替代的情况。
  struct C_CommitPositionSafe : public Context {
    // 跟踪器所在实例须存活到该上下文析构。
    JournalTrimmer *journal_trimmer;

    // 创建即计入排空范围，覆盖提交位置尚未写入日志头的等待时间。
    C_CommitPositionSafe(JournalTrimmer *_journal_trimmer)
      : journal_trimmer(_journal_trimmer) {
      journal_trimmer->m_async_op_tracker.start_op();
    }
    // 正常完成或过期释放都归还同一个名额。
    ~C_CommitPositionSafe() override {
      journal_trimmer->m_async_op_tracker.finish_op();
    }

    // 此处不按结果触发删除，删除依赖后续元数据通知。
    void finish(int r) override {
    }
  };

  // 同一组的全部删除请求共享计数和错误。
  struct C_RemoveSet;

  // 删除日志数据对象所用的池上下文副本。
  librados::IoCtx m_ioctx;
  // 从数据池句柄取得的进程上下文。
  CephContext *m_cct;
  // 与写入端共用的对象名前缀，末尾追加绝对对象号。
  std::string m_object_oid_prefix;

  // 保持头对象状态和客户端注册表可用。
  ceph::ref_t<JournalMetadata> m_journal_metadata;
  // 以稳定地址注册，关闭时用同一实例解绑。
  MetadataListener m_metadata_listener;

  // 跟踪位置上下文和整组删除，供关闭及显式清空等待。
  AsyncOpTracker m_async_op_tracker;

  // 串行化删除目标的合并、完成续接与关闭标记。
  ceph::mutex m_lock = ceph::make_mutex("JournalTrimmer::m_lock");

  // 表示已有一组发起删除，后续请求只需更新目标。
  bool m_remove_set_pending;
  // 正常裁剪时指首个保留组，显式清空时取无符号最大值。
  uint64_t m_remove_set;
  // 仅显式清空保存最终通知，后台裁剪留空。
  Context *m_remove_set_ctx;

  // 用于核对关闭只启动一次以及析构前已关闭。
  bool m_shutdown = false;

  // 由元数据层在连续提交前缀推进时调用。
  CreateContext m_create_commit_position_safe_context = [this]() {
      return new C_CommitPositionSafe(this);
    };

  // 合并新的排他上界，空闲时启动首组。
  void trim_objects(uint64_t minimum_set);
  // 持锁投递指定组的全部对象删除。
  void remove_set(uint64_t object_set);

  // 排除断开者后取各分条位置所在组的最小值。
  void handle_metadata_updated();
  // 汇总成功才前移边界，失败时结束当前删除链。
  void handle_set_removed(int r, uint64_t object_set);
};

} // namespace journal

#endif // CEPH_JOURNAL_JOURNAL_TRIMMER_H
