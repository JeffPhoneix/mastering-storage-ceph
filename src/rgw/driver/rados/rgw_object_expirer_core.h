// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <atomic>
#include <string>
#include <cerrno>
#include <sstream>
#include <iostream>

#include "auth/Crypto.h"

#include "common/armor.h"
#include "common/ceph_json.h"
#include "common/config.h"
#include "common/ceph_argparse.h"
#include "common/Formatter.h"
#include "common/errno.h"

#include "common/ceph_mutex.h"
#include "common/Cond.h"
#include "common/Thread.h"

#include "global/global_init.h"

#include "include/common_fwd.h"
#include "include/utime.h"
#include "include/str_list.h"

#include "rgw_sal_rados.h"

class RGWSI_Zone;
class RGWBucketInfo;
class cls_timeindex_entry;

// 将到期提示存入本区域日志池的时间索引，供后台按时间分页读取。
class RGWObjExpStore {
  // 借用网关配置确定写入时的提示分片数。
  CephContext *cct;
  // 从 RADOS 驱动取得区域日志池和集群句柄。
  rgw::sal::RadosStore* driver;
public:
  // 上下文和驱动由外层持有，须覆盖提示读写周期。
  RGWObjExpStore(CephContext *_cct, rgw::sal::RadosStore* _driver) : cct(_cct),
								     driver(_driver) {}

  // 按绝对到期时间登记桶实例与对象版本，返回索引写入结果。
  int objexp_hint_add(const DoutPrefixProvider *dpp, 
                      const ceph::real_time& delete_at,
                      const std::string& tenant_name,
                      const std::string& bucket_name,
                      const std::string& bucket_id,
                      const rgw_obj_index_key& obj_key);

  // 从指定分片取一页，调用方提供结果容器并用输出游标续读。
  int objexp_hint_list(const DoutPrefixProvider *dpp, 
                       const std::string& oid,
                       const ceph::real_time& start_time,
                       const ceph::real_time& end_time,
                       const int max_entries,
                       const std::string& marker,
                       std::list<cls_timeindex_entry>& entries, /* out */
                       std::string *out_marker,                 /* out */
                       bool *truncated);                   /* out */

  // 按本页时间和游标范围反复裁剪，允许目标分片已消失。
  int objexp_hint_trim(const DoutPrefixProvider *dpp, 
                       const std::string& oid,
                       const ceph::real_time& start_time,
                       const ceph::real_time& end_time,
                       const std::string& from_marker,
                       const std::string& to_marker, optional_yield y);
};

// 将对象写入路径生成的提示交给周期扫描线程复核。
class RGWObjectExpirer {
protected:
  // 借用驱动加载提示指定的桶实例。
  rgw::sal::Driver* driver;
  // 内嵌存储适配器供请求线程写入和扫描线程读取。
  RGWObjExpStore exp_store;

  // 每个工作线程独立维护上一轮扫描的时间下界。
  class OEWorker : public Thread, public DoutPrefixProvider {
    // 从配置取得轮询间隔秒数。
    CephContext *cct;
    // 回指负责逐片扫描和发布停止标志的宿主。
    RGWObjectExpirer *oe;
    // 仅协调本线程休眠与外部唤醒，分片互斥由对象锁承担。
    ceph::mutex lock = ceph::make_mutex("OEWorker");
    // 允许停止方提前结束轮间等待。
    ceph::condition_variable cond;

  public:
    // 线程退出前宿主与上下文都必须存活。
    OEWorker(CephContext * const cct,
             RGWObjectExpirer * const oe)
      : cct(cct),
        oe(oe) {
    }

    // 仅在各片都报告完成时推进时间下界。
    void *entry() override;
    // 唤醒休眠线程，退出条件由宿主另行设置。
    void stop();

    CephContext *get_cct() const override;
    unsigned get_subsys() const override;
    std::ostream& gen_prefix(std::ostream& out) const override;
  };

  // 宿主负责创建和回收线程，空指针表示没有待回收线程。
  OEWorker *worker{nullptr};
  // 停止方跨线程发布退出请求，初始允许扫描。
  std::atomic<bool> down_flag = { false };

public:
  // 存储适配器向下转换驱动，调用方须传入 RADOS 实现。
  explicit RGWObjectExpirer(rgw::sal::Driver* _driver)
    : driver(_driver),
      exp_store(_driver->ctx(), static_cast<rgw::sal::RadosStore*>(driver)),
      worker(NULL) {
  }
  // 成员销毁前先等扫描退出，避免线程继续访问存储适配器。
  ~RGWObjectExpirer() {
    stop_processor();
  }

  // 向对象写入方暴露提示登记接口，保留完整版本键。
  int hint_add(const DoutPrefixProvider *dpp, 
               const ceph::real_time& delete_at,
               const std::string& tenant_name,
               const std::string& bucket_name,
               const std::string& bucket_id,
               const rgw_obj_index_key& obj_key) {
    // 将登记错误原样交给调用方决定是否影响对象写入。
    return exp_store.objexp_hint_add(dpp, delete_at, tenant_name, bucket_name,
                                     bucket_id, obj_key);
  }

  // 加载桶并按对象现有属性复核到期状态。
  int garbage_single_object(const DoutPrefixProvider *dpp, objexp_hint_entry& hint);

  // 输出是否需要裁剪整页，不能据此统计成功删除的对象数。
  void garbage_chunk(const DoutPrefixProvider *dpp, 
                     std::list<cls_timeindex_entry>& entries, /* in  */
                     bool& need_trim);                        /* out */

  // 裁剪失败仅记录日志，调用方拿不到错误码。
  void trim_chunk(const DoutPrefixProvider *dpp, 
                  const std::string& shard,
                  const utime_t& from,
                  const utime_t& to,
                  const std::string& from_marker,
                  const std::string& to_marker, optional_yield y);

  // 返回假表示锁忙或处理超时，通知外层保留原时间下界。
  bool process_single_shard(const DoutPrefixProvider *dpp, 
                            const std::string& shard,
                            const utime_t& last_run,
                            const utime_t& round_start, optional_yield y);

  // 对所有分片使用同一时间窗口并汇总完成标志。
  bool inspect_all_shards(const DoutPrefixProvider *dpp, 
                          const utime_t& last_run,
                          const utime_t& round_start, optional_yield y);

  // 读取宿主发布的退出请求。
  bool going_down();
  // 创建扫描线程，调用前应确保没有在运行的旧线程。
  void start_processor();
  // 发布停止标志并等待线程退出，允许重复清理。
  void stop_processor();
};
