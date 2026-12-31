// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_JOURNAL_RECORDER_H
#define CEPH_JOURNAL_JOURNAL_RECORDER_H

#include "include/int_types.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/containers.h"
#include "common/Timer.h"
#include "journal/Future.h"
#include "journal/FutureImpl.h"
#include "journal/JournalMetadata.h"
#include "journal/ObjectRecorder.h"
#include <map>
#include <string>

namespace journal {

// 将同一标签下的条目轮流分布到各分条，并协调整组切换。
class JournalRecorder {
public:
  // 从元数据的活动组起写，每个对象独立应用在途批数限制。
  JournalRecorder(librados::IoCtx &ioctx, std::string_view object_oid_prefix,
                  ceph::ref_t<JournalMetadata> journal_metadata,
                  uint64_t max_in_flight_appends);
  // 解除监听时要求切组与关闭计数已经归零。
  ~JournalRecorder();

  // 刷出已接收的追加，必要时等活动组推进回调。
  void shut_down(Context *on_safe);

  // 设置条数、编码字节数和秒数阈值，对现有及后继对象生效。
  void set_append_batch_options(int flush_interval, uint64_t flush_bytes,
                                double flush_age);

  // 返回关联本次追加与先前追加顺序的凭据。
  Future append(uint64_t tag_tid, const bufferlist &bl);
  // 等待各分条的尾部凭据，完成通知经元数据工作队列转发。
  void flush(Context *on_safe);

  // 持总锁按组内偏移取强引用，换组后旧实例仍可存活。
  ceph::ref_t<ObjectRecorder> get_object(uint8_t splay_offset);

private:
  // 键为分条偏移，值为该槽当前接收追加的记录器。
  typedef std::map<uint8_t, ceph::ref_t<ObjectRecorder>> ObjectRecorderPtrs;
  // 批量持有分条锁，释放容器即可结束整组保护。
  typedef std::vector<std::unique_lock<ceph::mutex>> Lockers;

  // 监听其他写入者引起的活动组前移。
  struct Listener : public JournalMetadataListener {
    // 借用注册监听的外层记录器。
    JournalRecorder *journal_recorder;

    // 将通知目标固定为所属实例。
    Listener(JournalRecorder *_journal_recorder)
      : journal_recorder(_journal_recorder) {}

    // 通知只负责唤起检查，组号从共享元数据读取。
    void handle_update(JournalMetadata *) override {
      journal_recorder->handle_update();
    }
  };

  // 连接单对象的异步结果与整组切换逻辑。
  struct ObjectHandler : public ObjectRecorder::Handler {
    // 指向拥有分条表的协调者。
    JournalRecorder *journal_recorder;

    // 所有分条共用同一个回调接收者。
    ObjectHandler(JournalRecorder *_journal_recorder)
      : journal_recorder(_journal_recorder) {
    }

    // 延迟关闭完成后核销所属组的等待数。
    void closed(ObjectRecorder *object_recorder) override {
      journal_recorder->handle_closed(object_recorder);
    }
    // 将实际溢出的对象交给上层核验组号。
    void overflow(ObjectRecorder *object_recorder) override {
      journal_recorder->handle_overflow(object_recorder);
    }
  };

  // 为活动组更新保留一次异步返回入口。
  struct C_AdvanceObjectSet : public Context {
    // 由关闭等待逻辑保证推进回调能访问记录器。
    JournalRecorder *journal_recorder;

    // 记下本轮切换的发起者。
    C_AdvanceObjectSet(JournalRecorder *_journal_recorder)
      : journal_recorder(_journal_recorder) {
    }
    // 即使更新失败也须核销推进计数。
    void finish(int r) override {
      journal_recorder->handle_advance_object_set(r);
    }
  };

  // 创建各分条记录器所用的数据池句柄副本。
  librados::IoCtx m_ioctx;
  // 取自数据池的进程上下文。
  CephContext *m_cct = nullptr;
  // 与绝对对象号拼接得到数据对象名。
  std::string m_object_oid_prefix;

  // 共享序号分配、活动组状态及完成队列。
  ceph::ref_t<JournalMetadata> m_journal_metadata;

  // 待发条数阈值，零表示不按条数强制发送。
  uint32_t m_flush_interval = 0;
  // 待发编码字节阈值，零关闭此条件。
  uint64_t m_flush_bytes = 0;
  // 距上次发送的秒数阈值，在尝试发送时检查。
  double m_flush_age = 0;
  // 下发到各对象的在途追加批数参数。
  uint64_t m_max_in_flight_appends;

  // 在对象表就绪后注册的元数据监听器。
  Listener m_listener;
  // 接收各对象的关闭和溢出通知。
  ObjectHandler m_object_handler;

  // 保护组号、对象表、切换计数和追加顺序，先于分条锁取得。
  ceph::mutex m_lock = ceph::make_mutex("JournalerRecorder::m_lock");

  // 本地切组从决定推进到元数据回调返回都占用计数。
  uint32_t m_in_flight_advance_sets = 0;
  // 尚需异步报告关闭的旧对象数。
  uint32_t m_in_flight_object_closes = 0;
  // 目标组号，切换期间可能领先于表内对象的实际组号。
  uint64_t m_current_set;
  // 每个分条只公布一个当前记录器。
  ObjectRecorderPtrs m_object_ptrs;
  // 锁随分条槽长期存在，换组时新旧对象共用。
  ceph::containers::tiny_vector<ceph::mutex> m_object_locks;

  // 跨分条串起完成顺序，首条没有前驱。
  ceph::ref_t<FutureImpl> m_prev_future;

  // 刷写已结束但仍在推进活动组时暂存关闭通知。
  Context *m_on_object_set_advanced = nullptr;

  // 用目标组的对应对象接替已关闭的旧分条。
  void open_object_set();
  // 关闭异组对象，返回真表示无需等待异步关闭。
  bool close_object_set(uint64_t active_set);

  // 旧组关闭后请求发布本地目标组。
  void advance_object_set();
  // 收回推进名额并检查能否打开新组。
  void handle_advance_object_set(int r);

  // 只接受仍对应当前组的溢出事件。
  void close_and_advance_object_set(uint64_t object_set);

  // 用给定槽锁和当前批量参数创建单对象记录器。
  ceph::ref_t<ObjectRecorder> create_object_recorder(uint64_t object_number,
                                           ceph::mutex* lock);
  // 迁走旧队列并返回新对象是否也已满。
  bool create_next_object_recorder(ceph::ref_t<ObjectRecorder> object_recorder);

  // 跟随元数据中更大的活动组号。
  void handle_update();

  // 最后一个关闭通知决定直接开组还是先发布组号。
  void handle_closed(ObjectRecorder *object_recorder);
  // 将异步溢出换算成整组切换请求。
  void handle_overflow(ObjectRecorder *object_recorder);

  // 按槽顺序取锁，调用者持有返回值期间禁止分条状态变化。
  Lockers lock_object_recorders();
};

} // namespace journal

#endif // CEPH_JOURNAL_JOURNAL_RECORDER_H
