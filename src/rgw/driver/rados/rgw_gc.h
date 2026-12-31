// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/types.h"
#include "include/rados/librados.hpp"
#include "common/ceph_mutex.h"
#include "common/Cond.h"
#include "common/Thread.h"
#include "rgw_common.h"
#include "rgw_sal.h"
#include "rgw_rados.h"
#include "cls/rgw/cls_rgw_types.h"

#include <atomic>

// 一轮扫描共用一个管理器，跟踪尾对象操作和旧索引清理的完成状态。
class RGWGCIOManager;

// 接收按引用标签分组的尾对象链，按分片延迟释放引用。
class RGWGC : public DoutPrefixProvider {
  // 借用网关上下文读取队列容量、等待时间和并发限制。
  CephContext *cct;
  // 借用存储实例访问回收池及尾对象所在的数据池。
  RGWRados *store;
  // 初始化时确定的分片总数，同时限定哈希结果和各分片数组下标。
  int max_objs;
  // 本实例持有按分片号排列的回收日志对象名。
  std::string *obj_names;
  // 停止方置位后，扫描和等待路径都能在不持线程锁时检查退出请求。
  std::atomic<bool> down_flag = { false };

  // 固定哈希种子使相同分片配置下的网关能定位同一标签。
  static constexpr uint64_t seed = 8675309;

  // 将引用标签映射到回收日志分片。
  int tag_index(const std::string& tag);
  // 同步取得单段链的登记结果，供拆分方判断是否继续。
  int send_chain(const cls_rgw_obj_chain& chain, const std::string& tag, optional_yield y);

  // 工作线程周期性扫描到期记录，借用外层实例直到停止并汇合。
  class GCWorker : public Thread {
    // 扫描出错时沿用创建者的日志上下文。
    const DoutPrefixProvider *dpp;
    // 每轮从此上下文读取扫描周期。
    CephContext *cct;
    // 回调所属回收器执行扫描并查询退出标记。
    RGWGC *gc;
    // 只协调休眠和唤醒，跨网关分片互斥另由对象锁承担。
    ceph::mutex lock = ceph::make_mutex("GCWorker");
    // 让停止方可以提前唤醒正在等待下一周期的线程。
    ceph::condition_variable cond;

  public:
    // 记录借用关系，线程由外层启动。
    GCWorker(const DoutPrefixProvider *_dpp, CephContext *_cct, RGWGC *_gc) : dpp(_dpp), cct(_cct), gc(_gc) {}
    // 扫描耗时计入周期，超出周期时直接进入下一轮。
    void *entry() override;
    // 唤醒休眠者，退出条件由外层先行设置。
    void stop();
  };

  // 未启动或汇合并销毁线程后为空。
  GCWorker *worker;
public:
  // 先建立可安全析构的空实例，分片表留给初始化阶段分配。
  RGWGC() : cct(NULL), store(NULL), max_objs(0), obj_names(NULL), worker(NULL) {}
  // 线程仍可能读取对象名，必须等它退出再释放数组。
  ~RGWGC() {
    stop_processor();
    finalize();
  }
  // 按分片缓存是否已切换到队列读取，初值为假时仍需检查旧索引。
  std::vector<bool> transitioned_objects_cache;
  // 供本轮管理器按同一分片数分配记账空间。
  int get_max_objs() const { return max_objs; }
  // 成功时没有剩余链，失败时交还供调用方就地清理的对象。
  std::tuple<int, std::optional<cls_rgw_obj_chain>> send_split_chain(const cls_rgw_obj_chain& chain, const std::string& tag, optional_yield y);

  // 按标签异步删除旧索引，提交成功才由调用方接管完成句柄。
  int remove(int index, const std::vector<std::string>& tags, librados::AioCompletion **pc, optional_yield y);
  // 按条数同步移除队首记录，调用方先确认对应尾对象操作结果。
  int remove(int index, int num_entries, optional_yield y);

  // 建立分片名称并逐个尝试初始化新版队列。
  void initialize(CephContext *_cct, RGWRados *_store, optional_yield y);
  // 释放初始化分配的名称表，调用后不能继续扫描。
  void finalize();

  // 续列时一并传回分片号、位置和是否正在读队列，指定分片时限制扫描范围。
  int list(int& index, std::string& marker, uint32_t max, bool expired_only, std::list<cls_rgw_gc_obj_info>& result, bool& truncated, bool& processing_queue, std::optional<int> shard_id = std::nullopt);
  // 在单个分片的租约时间内调度回收，时间预算按秒给出。
  int process(int index, int process_max_secs, bool expired_only,
              RGWGCIOManager& io_manager, optional_yield y);
  // 指定分片或从随机起点遍历所有分片，结束时统一收尾。
  int process(bool expired_only, optional_yield y, std::optional<int> shard_id = std::nullopt);

  // 查询扫描和异步等待共用的退出条件。
  bool going_down();
  // 创建并启动本实例的后台扫描线程。
  void start_processor();
  // 请求退出并等待线程结束，再销毁线程对象。
  void stop_processor();

  CephContext *get_cct() const override { return store->ctx(); }
  unsigned get_subsys() const;

  std::ostream& gen_prefix(std::ostream& out) const;

};
