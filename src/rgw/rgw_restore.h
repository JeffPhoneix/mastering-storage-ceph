// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <array>
#include <string>
#include <iostream>

#include "common/debug.h"

#include "include/types.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/Cond.h"
#include "common/iso_8601.h"
#include "common/Thread.h"
#include "rgw_common.h"
#include "cls/rgw/cls_rgw_types.h"
#include "rgw_sal.h"
#include "rgw_restore_waiter.h"

#include <atomic>
#include <tuple>

// 分片计算先对该素数取模，初始化时也据此限制分片数。
#define HASH_PRIME 7877
#define MAX_ID_LEN 255
// 每个分片名由此前缀和从零开始的下标组成。
static constexpr std::string_view restore_oid_prefix = "restore";
// 处理器按分片对象申请同名排他锁。
static constexpr std::string_view restore_index_lock_name = "restore_process";

namespace rgw::restore {

/** Single Restore entry state */
// 后台恢复队列保存独立于前端请求生命周期的工作条目。
struct RestoreEntry {
  // 保存完整桶键，后台按它重新加载桶。
  rgw_bucket bucket;
  // 对象键包括版本实例，用于选分片和通知读者。
  rgw_obj_key obj_key;
  // 有值表示临时副本的保留天数，缺省走永久恢复路径。
  std::optional<uint64_t> days;
  // 记录发起区域，临时副本只允许在该区域处理。
  std::string zone_id; // or should it be zone name?
  // 初次入队显式写入初始状态，后续轮次据此区分首次发起与继续查询。
  rgw::sal::RGWRestoreStatus status;

  // 默认构造未给状态赋值，入队前由生产者填写。
  RestoreEntry() {}

  // 按版本一的字段顺序编码，保留天数是否存在的信息。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(bucket, bl);
    encode(obj_key, bl);
    encode(days, bl);
    encode(zone_id, bl);
    encode(status, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入顺序还原队列条目，供工作线程重新定位对象。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(bucket, bl);
    decode(obj_key, bl);
    decode(days, bl);
    decode(zone_id, bl);
    decode(status, bl);
    DECODE_FINISH(bl);
  }
  // 输出条目时将缺省天数表示为零。
  void dump(ceph::Formatter* f) const;
  // 从结构化输入读取状态数值并转回枚举。
  void decode_json(JSONObj* obj);
  static void generate_test_instances(std::list<rgw::restore::RestoreEntry*>& l);
};
WRITE_CLASS_ENCODER(RestoreEntry)

// 协调前端入队、后台分片扫描和本进程读穿等待。
class Restore : public DoutPrefixProvider {
  // 借用网关上下文读取扫描周期与分片配置。
  CephContext *cct;
  // 借用驱动以重新打开桶、解析放置层和发布事件。
  rgw::sal::Driver* driver;
  // 独占后端恢复队列接口，停止处理器后释放。
  std::unique_ptr<rgw::sal::Restore> sal_restore;
  // 初始化后为实际分片数，选分片要求其大于零。
  int max_objs{0};
  // 下标与队列及分片锁使用的对象名一一对应。
  std::vector<std::string> obj_names;
  // 停止方先置位，扫描和休眠循环据此退出。
  std::atomic<bool> down_flag = { false };
  // 与读请求共享本进程的等待表，关闭时取消仍在表内的请求。
  std::shared_ptr<RestoreWaiterRegistry> waiter_registry;

  // 单个后台线程周期扫描各恢复分片。
  class RestoreWorker : public Thread
  {
    // 借用外层服务提供线程日志上下文。
    const DoutPrefixProvider *dpp;
    // 线程每轮从上下文读取休眠秒数。
    CephContext *cct;
    // 回指拥有线程的服务，由服务等待线程退出。
    rgw::restore::Restore *restore;
    // 只协调本地休眠与唤醒，分片排他权由后端提供。
    ceph::mutex lock = ceph::make_mutex("RestoreWorker");
    // 新任务和停止请求均可提前结束本轮休眠。
    ceph::condition_variable cond;

  public:

    using lock_guard = std::lock_guard<std::mutex>;
    using unique_lock = std::unique_lock<std::mutex>;

    // 构造时绑定服务及上下文，实际启动由外层负责。
    RestoreWorker(const DoutPrefixProvider* _dpp, CephContext *_cct, rgw::restore::Restore *_restore) : dpp(_dpp), cct(_cct), restore(_restore) {}
    // 返回借用的服务指针，不转移所有权。
    rgw::restore::Restore* get_restore() { return restore; }
    // 为分片序列化器提供锁标识参数。
    std::string thr_name() {
      return std::string{"restore_thrd: "}; // + std::to_string(ix);
    }
    // 执行扫描和定时等待循环。
    void *entry() override;
    // 唤醒休眠线程，退出标记由外层预先设置。
    void stop();

    friend class Restore;
    friend class RGWRados;
  }; // RestoreWorker

  // 未启动或已经回收时为空。
  std::unique_ptr<Restore::RestoreWorker> worker;

public:
  // 先等待工作线程退出，再释放它访问的队列与等待表。
  ~Restore() {
    stop_processor();
    finalize();
  }

  friend class RGWRados;

  // 构造阶段尚无可用驱动或分片。
  Restore() : cct(nullptr), driver(nullptr), max_objs(0) {}

  // 建立分片名称表并把后端初始化结果返回调用方。
  int initialize(CephContext *_cct, rgw::sal::Driver* _driver);
  // 释放队列并通知仍在等待的读请求。
  void finalize();

  // 扫描循环通过此接口观察停止请求。
  bool going_down();
  // 创建服务持有的后台线程。
  void start_processor();
  // 发出停止信号并同步等待线程退出。
  void stop_processor();
  // 尝试唤醒本地线程，不等待任务完成。
  void wake_worker();
  // 读穿请求持有共享引用，以便退出时仍能注销。
  std::shared_ptr<RestoreWaiterRegistry> get_waiter_registry() const { return waiter_registry; }

  // 为后端调用提供当前网关上下文。
  CephContext *get_cct() const override { return cct; }
  // 借出底层队列指针，其寿命受服务控制。
  rgw::sal::Restore* get_restore() const { return sal_restore.get(); }
  unsigned get_subsys() const;

  std::ostream& gen_prefix(std::ostream& out) const;

  // 从随机起点遍历分片，首个负返回码结束本轮。
  int process(RestoreWorker* worker, optional_yield y);
  // 以桶名、对象名及版本实例计算分片下标。
  int choose_oid(const rgw::restore::RestoreEntry& e);
  // 在给定秒数的锁期限内扫描单个分片。
  int process(int index, int max_secs, optional_yield y);
  // 根据对象现有属性决定是否继续恢复，回填条目供重排判断。
  int process_restore_entry(rgw::restore::RestoreEntry& entry, optional_yield y);
  // 返回当前时间加一个恢复时间单位的时间戳。
  time_t thread_stop_at();

  /** Set the restore status for the given object */
  // 写对象的恢复状态属性，与队列条目状态分开维护。
  int set_cloud_restore_status(const DoutPrefixProvider* dpp, rgw::sal::Object* pobj,
		  	   optional_yield y,
			   const rgw::sal::RGWRestoreStatus& restore_status);

  /** Calculate expiration date based on expiry days */
  // 按当前时间和保留天数计算绝对过期时刻。
  void get_expiration_date(const DoutPrefixProvider* dpp,
                           int expiry_days, ceph::real_time& exp_date);

  /** Update expiry date for temp restored copies */
  // 为已有临时副本同步更新恢复过期时间和删除时间。
  int update_cloud_restore_exp_date(rgw::sal::Bucket* pbucket,
	       			       rgw::sal::Object* pobj, std::optional<uint64_t> days,
				             const DoutPrefixProvider* dpp, optional_yield y);

  /** Given <bucket, obj>, restore the object from the cloud-tier. In case the
   * object cannot be restored immediately, save that restore state(/entry) 
   * to be procesed later by RestoreWorker thread. */
  // 前端把请求移交队列，成功返回时副本可能尚不可读。
  int restore_obj_from_cloud(rgw::sal::Bucket* pbucket, rgw::sal::Object* pobj,
		  	     rgw::sal::PlacementTier* tier,
			     std::optional<uint64_t> days,
			     const DoutPrefixProvider* dpp,
			     optional_yield y);

  /**
   * Send notification incase of restore events
   */

  // 后台事件发布失败只记录日志，调用者不接收通知错误码。
  void send_notification(const DoutPrefixProvider* dpp,
                              rgw::sal::Driver* driver,
                              rgw::sal::Object* obj,
                              rgw::sal::Bucket* bucket,
                              const std::string& etag,
                              uint64_t size,
                              const std::string& version_id,
                              const rgw::notify::EventTypeList& event_types,
                              optional_yield y);
  // list restore status of objects in the bucket
  // 遍历桶中对象属性，可按状态文本过滤。
  int list(const DoutPrefixProvider* dpp, RestoreEntry& entry,
           std::optional<std::string> restore_status_filter, std::string& err_msg,
           RGWFormatterFlusher& flusher, optional_yield y);

  // restore status of an object in a bucket
  // 输出单对象已存在的恢复属性，不从队列推断进度。
  int status(const DoutPrefixProvider* dpp, RestoreEntry& entry,
             std::string& err_msg, RGWFormatterFlusher& flusher,
             optional_yield y);
};

} // namespace rgw::restore
