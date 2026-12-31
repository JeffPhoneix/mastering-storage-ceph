// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <fmt/chrono.h>
#include <string.h>
#include <iostream>
#include <map>
#include <algorithm>
#include <tuple>
#include <functional>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/variant.hpp>

#include "include/scope_guard.h"
#include "include/function2.hpp"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/Formatter.h"
#include "common/containers.h"
#include "common/split.h"
#include <common/errno.h>
#include "include/random.h"
#include "cls/lock/cls_lock_client.h"
#include "rgw_perf_counters.h"
#include "rgw_common.h"
#include "rgw_bucket.h"
#include "rgw_restore.h"
#include "rgw_restore_waiter.h"
#include "rgw_zone.h"
#include "rgw_string.h"
#include "rgw_multi.h"
#include "rgw_sal.h"
#include "common/dout.h"

#include "fmt/format.h"

#include "services/svc_sys_obj.h"
#include "services/svc_zone.h"
#include "services/svc_tier_rados.h"
#include "common/ceph_time.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw_restore


// 恢复时间单位默认按整天换算为秒。
constexpr int32_t hours_in_a_day = 24;
constexpr int32_t secs_in_a_day = hours_in_a_day * 60 * 60;
// 管理查询每次最多列出一千个桶索引项。
static constexpr size_t listing_max_entries = 1000;

using namespace std;
using namespace rgw::sal;

namespace rgw::restore {

// 将队列条目转为结构化输出，便于查看对象与来源区域。
void RestoreEntry::dump(Formatter *f) const
{
  encode_json("Bucket", bucket, f);
  encode_json("Object", obj_key, f);
  // 有保留期时输出请求中的天数。
  if (days) {
    encode_json("Days", days, f);
  } else {
    // 缺省天数在此输出为零，二进制队列仍保留可选值。
    encode_json("Days", 0, f);
  }
  encode_json("Zone_id", zone_id, f);
  encode_json("Status", static_cast<int>(status), f);
}

// 从结构化字段重建条目，状态通过整数中转。
void RestoreEntry::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("Bucket", bucket, obj);
  JSONDecoder::decode_json("Object", obj_key, obj);
  JSONDecoder::decode_json("Days", days, obj);
  JSONDecoder::decode_json("Zone_id", zone_id, obj);
  int st;
  JSONDecoder::decode_json("Status", st, obj);
  // 此处只转换枚举类型，没有逐值验证。
  status = static_cast<rgw::sal::RGWRestoreStatus>(st);
}

void RestoreEntry::generate_test_instances(std::list<RestoreEntry*>& l)
{
  auto p = new RestoreEntry;
  rgw_bucket bk("tenant1", "bucket1");
  rgw_obj_key obj("object1");
  rgw_obj_key obj2("object2");
  uint64_t days1 = 3;
  std::optional<uint64_t> days;
  std::string zone_id = "zone1";
  rgw::sal::RGWRestoreStatus status = rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress;
  
  p->bucket = bk;
  p->obj_key = obj;
  p->zone_id = zone_id;
  p->days = days;
  p->status = status;
  l.push_back(p);

  p = new RestoreEntry;
  days = days1;
  status = rgw::sal::RGWRestoreStatus::CloudRestored;
  p->bucket = bk;
  p->obj_key = obj2;
  p->zone_id = zone_id;
  p->days = days;
  p->status = status;
  l.push_back(p);

  l.push_back(new RestoreEntry);
}

// 后台事件使用固定身份和请求标识，不依赖原 HTTP 请求存活。
static std::string restore_id = "rgw restore";
static std::string restore_req_id = "0";

// 为恢复完成或临时副本过期发布事件，发布失败不改变对象处理结果。
void Restore::send_notification(const DoutPrefixProvider* dpp,
                              rgw::sal::Driver* driver,
                              rgw::sal::Object* obj,
                              rgw::sal::Bucket* bucket,
                              const std::string& etag,
                              uint64_t size,
                              const std::string& version_id,
                              const rgw::notify::EventTypeList& event_types,
                              optional_yield y) {
  // notification supported only for RADOS driver for now
  // 按桶、对象和事件类型向驱动申请通知上下文。
  auto notify = driver->get_notification(
      dpp, obj, nullptr, event_types, bucket, restore_id,
      const_cast<std::string&>(bucket->get_tenant()), restore_req_id, y);

  // 驱动未提供通知实现时跳过发布。
  if (!notify) {
    return;
  }

  // 先匹配通知配置并预留发布资源。
  int ret = notify->publish_reserve(dpp, nullptr);
  // 预留失败就结束本次通知，不再尝试提交。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: notify publish_reserve failed with error: "
                      << ret << " for restore object: " << obj->get_name()
                      << " for event_types: " << event_types << dendl;
    return;
  }
  // 以当前时间、大小、实体标签和版本补全事件。
  ret = notify->publish_commit(dpp, size, ceph::real_clock::now(), etag,
                               version_id);
  // 提交错误只记录在日志中，调用者不会据此重做恢复。
  if (ret < 0) {
    ldpp_dout(dpp, 5) << "WARNING: notify publish_commit failed with error: "
                      << ret << " for lc object: " << obj->get_name()
                      << " for event_types: " << event_types << dendl;
  }
}

// 配置本地等待表和后端队列，工作线程由启动阶段另行创建。
int Restore::initialize(CephContext *_cct, rgw::sal::Driver* _driver) {
  int ret = 0;
  // 保存服务运行期间借用的上下文与驱动。
  cct = _cct;
  driver = _driver;

  // Initialize waiter registry
  // 仅在没有注册表时创建，供前端和工作线程共享。
  if (!waiter_registry) {
    waiter_registry = std::make_shared<RestoreWaiterRegistry>();
  }

  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": initializing Restore handle" << dendl;
  /* max_objs indicates the number of shards or objects
   * used to store Restore Entries */
  // 配置值决定分片数，也决定选分片时的模数。
  max_objs = cct->_conf->rgw_restore_max_objs;
  // 第一次取模最多产生这么多个不同下标。
  if (max_objs > HASH_PRIME)
    max_objs = HASH_PRIME;

  // 重建名称表，让下标与后端初始化顺序一致。
  obj_names.clear();
  // 为每个分片生成独立的队列对象名。
  for (int i = 0; i < max_objs; i++) {
    std::string s = fmt::format("{}.{}", restore_oid_prefix, i);
    obj_names.push_back(s); 
    ldpp_dout(this, 30) << __PRETTY_FUNCTION__ << ": obj_name_i=" << obj_names[i] << dendl;
  }

  // 从当前驱动取得恢复队列实现。
  sal_restore = driver->get_restore();

  // 缺少后端时不能接受恢复任务。
  if (!sal_restore) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": failed to create sal_restore" << dendl;
    return -EINVAL;
  }

  // 同步初始化所有分片，并把后端返回码交还启动方。
  ret = sal_restore->initialize(this, null_yield, max_objs, obj_names);

  // 初始化失败保留原错误码，不在此处启动重试。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": failed to initialize sal_restore" << dendl;
  }

  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": initializing Restore handle completed" << dendl;

  return ret;	  
}

// 工作线程退出后撤销队列句柄和本地等待服务。
void Restore::finalize()
{
  // 清除本地句柄及名称表，不在此裁剪持久队列。
  sal_restore.reset(nullptr);
  obj_names.clear();
  // 注册表可能仍由读请求持有，先关闭再放弃服务引用。
  if (waiter_registry) {
    // 取消尚未摘取的等待项，使读请求能结束等待。
    waiter_registry->shutdown();
    waiter_registry.reset();
  }
  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": finalize Restore handle" << dendl;
}

static inline std::ostream& operator<<(std::ostream &os, RestoreEntry& ent) {
  os << "<ent: bucket=";
  os << ent.bucket;
  os << "; obj_key=";
  os << ent.obj_key;
  os << "; days=";
  os << ent.days;
  os << "; zone_id=";
  os << ent.zone_id;
  os << "; status=";
  os << rgw_restore_status_dump(ent.status);
  os << ">";

  return os;
}

// 配合外层停止标记唤醒正在休眠的线程。
void Restore::RestoreWorker::stop()
{
  // 与定时等待使用同一把本地锁，不接触后端分片锁。
  std::lock_guard l{lock};
  cond.notify_all();
}

// 在扫描条目和轮次切换处观察原子停止标记。
bool Restore::going_down()
{
  return down_flag;
}

// 服务持有线程对象，线程反向借用服务。
void Restore::start_processor()
{
  worker = std::make_unique<Restore::RestoreWorker>(this, cct, this);
  // 启动后由线程入口自行循环扫描。
  worker->create("rgw_restore");
}

// 停止请求先对扫描循环可见，再等待线程退出。
void Restore::stop_processor()
{
  // 即使未创建线程也记录停止状态。
  down_flag = true;
  // 仅在已有线程时需要唤醒和等待。
  if (worker) {
    worker->stop();
    // 等待正在执行的后端调用返回，随后才可销毁线程对象。
    worker->join();
  }
  worker.reset(nullptr);
}

// 新任务入队后尝试缩短本地线程的休眠时间。
void Restore::wake_worker()
{
  // 本实例未启动处理器时保留队列任务供后续扫描。
  if (worker) {
    // 在休眠锁下发信号，线程正在扫描时不会积存唤醒次数。
    std::lock_guard lock(worker->lock);
    worker->cond.notify_one();
  }
}

unsigned Restore::get_subsys() const
{
  return dout_subsys;
}

std::ostream& Restore::gen_prefix(std::ostream& out) const
{
  return out << "restore: ";
}

/* Hash based on both <bucket, obj> */
// 按桶名、对象名和实例选择分片，租户与区域不参与散列。
int Restore::choose_oid(const RestoreEntry& e) {
  int index;
  const auto& name = e.bucket.name + e.obj_key.name + e.obj_key.instance;
  // 分片数必须为正，先压到素数范围再映射到实际分片。
  index = ((ceph_str_hash_linux(name.data(), name.size())) % HASH_PRIME % max_objs);
  return static_cast<int>(index);
}

// 后台线程按轮扫描，错误只结束当前调用，下一轮仍可重试。
void *Restore::RestoreWorker::entry() {
  do {
    // 在扫描前记录实时时间，用于判断本轮是否超出周期。
    ceph_timespec start = ceph::real_clock::to_ceph_timespec(real_clock::now());
    int r = 0;
    // 工作线程同步执行后端调用，不借用请求协程。
    r = restore->process(this, null_yield);
    if (r < 0) {
      ldpp_dout(dpp, -1) << __PRETTY_FUNCTION__ << ": ERROR: restore process() returned error r=" << r << dendl;	    
    }
    // 收到停止请求后跳过本轮休眠。
    if (restore->going_down())
      break;
    ceph_timespec end = ceph::real_clock::to_ceph_timespec(real_clock::now());
    auto d = end - start;
    end = d;
    // 每轮重读配置中的休眠秒数。
    int secs = cct->_conf->rgw_restore_processor_period;

    // 耗时严格大于周期才直接进入下一轮。
    if (secs < d)
      continue; // next round

    // 条件等待释放本地锁，允许停止方或入队方发出唤醒。
    std::unique_lock locker{lock};
    // 这里等待完整周期，没有扣除本轮扫描耗时。
    cond.wait_for(locker, std::chrono::seconds(secs));
  } while (!restore->going_down());

  return NULL;

}

// 每轮随机选起始分片，再环绕访问其余分片。
int Restore::process(RestoreWorker* worker, optional_yield y)
{
  // 读取单个分片的锁期限，单位为秒。
  int max_secs = cct->_conf->rgw_restore_lock_max_time;

  // 随机起点减少多个处理器总从同一分片开始的机会。
  const int start = ceph::util::generate_random_number(0, max_objs - 1);
  for (int i = 0; i < max_objs; i++) {
    // 取模回绕，完整一轮中每个下标只访问一次。
    int index = (i + start) % max_objs;
    // 每次只为当前分片申请锁。
    int ret = process(index, max_secs, y);
    // 包括锁忙在内的负返回码会中止整轮，剩余分片留待下轮。
    if (ret < 0)
      return ret;
  }
  return 0;
}

// unique_lock expects an unlock() taking no arguments, but
// RadosRestoreSerializer::unlock() requires two. create an adapter that binds these
// additional args
// 把后端解锁所需参数绑定到标准锁管理器可调用的接口。
struct RestoreLockAdapter {
  // 借用当前分片的序列化器，其生命周期覆盖持锁区间。
  rgw::sal::RestoreSerializer& serializer;
  // 解锁时沿用本次扫描的日志上下文。
  const DoutPrefixProvider* dpp = nullptr;
  // 保留本轮后端操作的让出方式。
  optional_yield y;

  // 锁管理器释放时向后端发送解锁操作。
  void unlock() {
    // 解锁返回码未传回扫描方。
    serializer.unlock(dpp, y);
  }
};

/* 
 * Given an index, fetch a list of restore entries to process. After each
 * iteration, trim the list to the last marker read.
 *
 * While processing the entries, if any of their restore operation is still in
 * progress, such entries are added back to the list.
 */ 
// 完整遍历非空页面后才裁剪已读前缀，再追加仍需轮询的任务。
int Restore::process(int index, int max_secs, optional_yield y)
{
  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": process entered index="	
		      << index << ", max_secs=" << max_secs << dendl;

  /* list used to gather still IN_PROGRESS */
  // 跨页累积未完成任务，提前退出时原队列尚未裁剪。
  std::vector<RestoreEntry> r_entries;

  // 按分片对象名绑定排他锁，线程名作为后端锁的标识参数。
  std::unique_ptr<rgw::sal::RestoreSerializer> serializer =
  			sal_restore->get_serializer(std::string(restore_index_lock_name),
				       	std::string(obj_names[index]),
					worker->thr_name());
  // 本地截止时间从申请锁之前开始计算。
  utime_t end = ceph_clock_now();

  /* max_secs should be greater than zero. We don't want a zero max_secs
   * to be translated as no timeout, since we'd then need to break the
   * lock and that would require a manual intervention. In this case
   * we can just wait it out. */

  // 非正期限会失去有限租期语义，本轮返回稍后重试。
  if (max_secs <= 0)
    return -EAGAIN;

  // 同一秒数分别用于本地截止检查和后端租期。
  end += max_secs;
  const ceph::timespan time = std::chrono::seconds(max_secs);
  // 尝试独占当前分片，其他分片仍可由别的实例处理。
  int ret = serializer->try_lock(this, time, y);
  // 两类锁冲突统一上报忙，外层据此结束本轮。
  if (ret == -EBUSY || ret == -EEXIST) {
    /* already locked by another lc processor */
    ldpp_dout(this, 0) << __PRETTY_FUNCTION__ << ": failed to acquire lock on "	 
		       << obj_names[index] << dendl;
    return -EBUSY;
  }
  // 其余取锁错误在此按跳过分片返回成功。
  if (ret < 0)
    return 0;

  // 只接管已经取得的锁，避免再次向后端申请。
  auto lock_adapter = RestoreLockAdapter{*serializer, this, y};
  std::unique_lock<RestoreLockAdapter> lock(lock_adapter, std::adopt_lock);
  // 每次扫描从空游标开始，局部游标不会跨轮保存。
  std::string marker;
  // 后端用本页最后一项的位置回填下一次读取起点。
  std::string next_marker;
  // 是否继续翻页由后端单独报告。
  bool truncated = false;

  do {
    // 单页最多读取一百条，待重排集合不受此页大小限制。
    int max = 100;
    std::vector<RestoreEntry> entries;

    // 读取当前游标后的任务，读取本身不会删除队列条目。
    ret = sal_restore->list(this, y, index, marker, &next_marker, max, entries, &truncated);
    ldpp_dout(this, 20) << __PRETTY_FUNCTION__ <<
      ": list on shard:" << obj_names[index] << " returned:" << ret <<
      ", entries.size=" << entries.size() << ", truncated=" << truncated <<
      ", marker='" << marker << "'" <<
      ", next_marker='" << next_marker << "'" << dendl;

    // 列举失败直接解锁，前面已执行过的条目仍可能重放。
    if (ret < 0)
      goto done;

    // 空页直接返回，绕过下方的裁剪和重新入队。
    if (entries.size() == 0) {
      lock.unlock();
      return 0;
    }

    // 先保存整页末尾位置，只有走完循环才把它用于裁剪。
    marker = next_marker;
    std::vector<RestoreEntry>::iterator iter;
    // 逐个处理本页副本，状态变化通过待重排集合带到下一轮。
    for (iter = entries.begin(); iter != entries.end(); ++iter) {
      RestoreEntry entry = *iter;

      // 重新读取对象属性后决定是否仍需向云端发起操作。
      ret = process_restore_entry(entry, y);

      // 仅调用成功且状态仍在进行中的条目需要重新排队。
      if (!ret && entry.status == rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress) {
      	 r_entries.push_back(entry);
         ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": re-pushing entry: '" << entry
		 	 << "' on shard:"
  	  	         << obj_names[index] << dendl;	 
      }

      // Skip the entry of object/bucket which no longer exists
      // 允许已消失的桶或对象随前缀移除，其他负值阻止本轮裁剪。
      if (ret < 0 && (ret != -ENOENT))
        goto done;

      ///process all entries, trim and re-add
      utime_t now = ceph_clock_now();
      // 每项结束后检查期限，不能中断已发出的云端调用。
      if (now >= end) {
        goto done;
      }

      // 停机也保留原队列，后续扫描会再次核对对象状态。
      if (going_down()) {
 	// leave early, even if tag isn't removed, it's ok since it
	// will be picked up next time around
	goto done;
      }
    }
  // 有后续页就沿刚保存的游标继续，不在页间裁剪。
  } while (truncated);

  ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": trimming till marker: '" << marker
		 	 << "' on shard:"
  	  	         << obj_names[index] << dendl;    
  // 以最后一页末尾为界裁剪分片，尚未把进行中条目写回。
  ret = sal_restore->trim_entries(this, y, index, marker);
  // 裁剪失败仍可能继续追加，同一任务可能出现多份。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: failed to trim entries on "	    	  	         << obj_names[index] << dendl;
  }

  // 仅有待轮询任务时才需要第二次写队列。
  if (!r_entries.empty()) {
    // 追加结果会覆盖裁剪返回码，两次写入不构成一个事务。
    ret = sal_restore->add_entries(this, y, index, r_entries);
    // 若裁剪已成功，此处失败没有恢复原前缀的补偿操作。
    if (ret < 0) {
      ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: failed to add entries on "    
  	  	           << obj_names[index] << dendl;
    }
  }

  r_entries.clear();

done:
  // 正常收尾和提前退出都在返回前尝试释放分片锁。
  lock.unlock();

  return ret;
}

// 以队列状态选择首次或后续调用，再用对象属性核实任务仍然有效。
int Restore::process_restore_entry(RestoreEntry& entry, optional_yield y)
{
  int ret = 0;
  std::unique_ptr<rgw::sal::Bucket> bucket;
  std::unique_ptr<rgw::sal::Object> obj;
  std::unique_ptr<rgw::sal::PlacementTier> tier;
  // 沿用入队时的可选天数，决定是否限制处理区域。
  std::optional<uint64_t> days = entry.days;
  // 缺少恢复属性时按未处于恢复流程处理。
  rgw::sal::RGWRestoreStatus restore_status = rgw::sal::RGWRestoreStatus::None;
  rgw_placement_rule target_placement;

  // mark in_progress as false if the entry is being processed first time
  // 首次任务从假开始，后端通过同一引用返回是否还需等待。
  bool in_progress = ((entry.status == rgw::sal::RGWRestoreStatus::None) ? false : true);

  // Ensure its the same source zone processing temp entries as we do not
  // replicate temp restored copies
  // 判断可选值是否存在，零天也进入临时副本分支。
  if (days) { // temp copy
    auto& zone_id = entry.zone_id;
    // 非来源区域直接返回，条目状态保持原值，是否重排取决于外层判断。
    if (driver->get_zone()->get_id() != zone_id) {
      // XXX: Do we need to check if the zone is still valid
      return 0; // skip processing this entry in this zone
    }
  }

  // fill in the details from entry
  // bucket, obj, days, state=in_progress
  // 用持久条目重新打开桶，不再依赖发起请求的句柄。
  ret = driver->load_bucket(this, entry.bucket, &bucket, null_yield);
  // 加载失败走提前返回，未进入末尾的等待通知路径。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: get_bucket for "
	   		<< bucket->get_name()	  
		       << " failed" << dendl;
    return ret;
  }
  // 用包含版本实例的键定位恢复目标。
  obj = bucket->get_object(entry.obj_key);

  // 加载对象当前状态，避免只凭队列中的旧状态重复下载。
  ret = obj->load_obj_state(this, null_yield, true);

  // 对象读取出错直接交给分片循环区分缺失和其他错误。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: get_object for "
	   	       << entry.obj_key	  
		       << " failed" << dendl;
    return ret;
  }

  ldpp_dout(this, 10) << "Restore:: Processing restore entry of object(" << obj->get_key() << ") entry: " << entry << dendl;
  // 先从桶继承放置规则，再按对象属性覆盖存储类别。
  target_placement.inherit_from(bucket->get_placement_rule());

  auto& attrs = obj->get_attrs();
  auto attr_iter = attrs.find(RGW_ATTR_RESTORE_STATUS);
  // 有恢复状态属性才解码，否则保留初始值。
  if (attr_iter != attrs.end()) {
    bufferlist bl = attr_iter->second;
    auto iter = bl.cbegin();
    using ceph::decode;
    decode(restore_status, iter);
  }
  // check if its still in Progress state
  // 若已完成、已失败或缺少进行中标记，则跳过云端操作。
  if (restore_status != rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress) {
    ldpp_dout(this, 5) << __PRETTY_FUNCTION__ << ": Restore of object " << obj->get_key()
	   	       << " not in progress state" << dendl;

    // 用对象现状覆盖条目状态，外层不会把它加入轮询集合。
    entry.status = restore_status;  
    return 0;
  }

  attr_iter = attrs.find(RGW_ATTR_STORAGE_CLASS);
  // 对象记录的存储类别优先于桶默认值。
  if (attr_iter != attrs.end()) {
    target_placement.storage_class = attr_iter->second.to_str();
  } else {
    // 缺失时仅记日志，继续用继承的规则查找。
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: Attr RGW_ATTR_STORAGE_CLASS not found for object: " << obj->get_key() << dendl;
  }

  // 从当前区域组重新解析云层配置，队列中没有保存层句柄。
  ret = driver->get_zone()->get_zonegroup().get_placement_tier(target_placement, &tier);

  // 查找失败保留负返回码进入统一收尾。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: failed to fetch tier placement handle, target_placement = " << target_placement << ", for zonegroup = " << driver->get_zone()->get_zonegroup().get_name() << ", ret = " << ret << dendl;
    goto done;	  
  } else {
    ldpp_dout(this, 20) << __PRETTY_FUNCTION__ << ": getting tier placement handle"
	   		 << " cloud tier for " <<	  
                         " storage class " << target_placement.storage_class << dendl;
  }

  // 非 S3 层跳过下载，此分支没有另设错误码。
  if (!tier->is_tier_type_s3()) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: not s3 tier type - "
	   		<< tier->get_tier_type() << 	  
                      " for storage class " << target_placement.storage_class << dendl;
    goto done;
  }

  uint64_t size;
  // now go ahead with restoring object
  // RADOS 在提交副本时对临时恢复关闭操作日志标志，对永久恢复开启该标志。
  // 正常下载完成后才有恢复大小，RADOS 对零天请求会提前返回零而不下载。
  ret = obj->restore_obj_from_cloud(bucket.get(), tier.get(), cct, days, in_progress, size, 
		  		      this, y);
  // 下载失败时尝试把对象属性也改为失败。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": Restore of object(" << obj->get_key() << ") failed" << ret << dendl;	  
    // 回写失败状态与原下载结果分开记账。
    auto reset_ret = set_cloud_restore_status(this, obj.get(), y, rgw::sal::RGWRestoreStatus::RestoreFailed);
    // 回写失败不会替换最初的恢复错误。
    if (reset_ret < 0) {
      ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": Setting restore status ad RestoreFailed failed for object(" << obj->get_key() << ") " << reset_ret << dendl;	    
    }
    goto done;
  }

  // 调用成功仍可能只表示云端已接受请求。
  if (in_progress) {
    ldpp_dout(this, 15) << __PRETTY_FUNCTION__ << ": Restore of object " << obj->get_key() << " is still in progress" << dendl;
    // 标记为下一次轮询，交给分片循环收集。
    entry.status = rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress;
  } else {
    ldpp_dout(this, 15) << __PRETTY_FUNCTION__ << ": Restore of object " << obj->get_key() << " succeeded" << dendl;
    // 后端不再要求等待时，才在正常下载路径标记完成。
    entry.status = rgw::sal::RGWRestoreStatus::CloudRestored;
    
    string etag;
    // 从已有属性取得事件标签，缺失时按空值提交。
    attr_iter = attrs.find(RGW_ATTR_ETAG);
    if (attr_iter != attrs.end()) {
      etag = rgw_bl_str(attr_iter->second);
    }

    // send notification in case the restore is successfully completed
    // 向桶通知系统发布完成事件，与本进程等待读者分开通知。
    send_notification(this, driver, obj.get(), bucket.get(), etag, size,
                      obj->get_key().instance,
                      {rgw::notify::ObjectRestoreCompleted}, y);
  }

done:
  // 负返回值修改的是当前条目副本，不等同于已写回对象属性。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": Restore of entry:'" << entry << "' failed" << ret << dendl;	  
    entry.status = rgw::sal::RGWRestoreStatus::RestoreFailed;
  }

  // Notify any waiting GET requests
  // 仅到达此处且后端未保留进行中标志时唤醒本地读者。
  if (waiter_registry && !in_progress) {
    // 成功位只取决于返回码符号，没有再次读取对象属性。
    bool success = (ret >= 0);
    // 按入队的桶和对象键摘取等待组，传递本次结果。
    waiter_registry->notify_completion(
      entry.bucket,
      entry.obj_key,
      success,
      ret
    );
  }

  return ret;
}

// 计算一个恢复时间单位后的时间戳，分片锁另有独立期限。
time_t Restore::thread_stop_at()
{
  // 正的调试间隔替代默认一天的秒数。
  uint64_t interval = (cct->_conf->rgw_restore_debug_interval > 0)
    ? cct->_conf->rgw_restore_debug_interval : secs_in_a_day;

  return time(nullptr) + interval;
}

// 单独更新对象恢复状态，供前端查询和后台重放判断。
int Restore::set_cloud_restore_status(const DoutPrefixProvider* dpp,
			   rgw::sal::Object* pobj, optional_yield y,
	          	   const rgw::sal::RGWRestoreStatus& restore_status)
{
  int ret = -1;

  // 空对象直接返回初始负值。
  if (!pobj)
    return ret;

  // 在对象句柄上启用原子操作模式。
  pobj->set_atomic(true);

  bufferlist bl;
  using ceph::encode;
  // 将枚举编码为对象属性使用的二进制值。
  encode(restore_status, bl);

  // 最后一个参数为零，未使用默认的操作日志标志。
  ret = pobj->modify_obj_attrs(RGW_ATTR_RESTORE_STATUS, bl, y, dpp, false);

  return ret;
}

// 从当前时刻起算保留期，不从旧过期时间累加。
void Restore::get_expiration_date(const DoutPrefixProvider* dpp,
                               int expiry_days, ceph::real_time& exp_date) {
  constexpr int32_t secs_in_a_day = 24 * 60 * 60;
  ceph::real_time cur_time = real_clock::now();

  ldpp_dout(dpp, 5) << "Calculating expiration date for days:" << expiry_days << dendl;
  // 正的调试配置指定每个保留日折合的秒数。
  if (cct->_conf->rgw_restore_debug_interval > 0) {
    exp_date = cur_time + make_timespan(double(expiry_days)*cct->_conf->rgw_restore_debug_interval);
  } else {
    // 常规路径按每天八万六千四百秒计算。
    exp_date = cur_time + make_timespan(double(expiry_days) * secs_in_a_day);
  }
  ldpp_dout(dpp, 5) << "expiration date: " << exp_date << " , cur_time: " << cur_time << ", restore_interval: " << cct->_conf->rgw_restore_debug_interval  << dendl;
}

/*
 * As per AWS spec (https://docs.aws.amazon.com/AmazonS3/latest/API/API_RestoreObject.html), 
 * After restoring an archived object, you can update the restoration period by reissuing the
 * request with a new period. Amazon S3 updates the restoration period relative to the current time.
 * You cannot update the restoration period when Amazon S3 is actively processing your current restore
 * request for the object.
 */
// 为已恢复的临时副本重设期限，调用方负责检查是否仍在恢复。
int Restore::update_cloud_restore_exp_date(rgw::sal::Bucket* pbucket,
	       			       rgw::sal::Object* pobj,
				       std::optional<uint64_t> days,
				       const DoutPrefixProvider* dpp,
				       optional_yield y)
{
  int ret = -1;
  ceph::real_time cur_time = real_clock::now();

  // 无对象句柄时无法修改属性。
  if (!pobj)
    return ret;

  // 永久副本没有保留天数，拒绝为它设置删除时间。
  if (!days) {// days should be present as we should update
              // expiry date only for temp copies
    return ret;
  }

  // 先取得现有属性，再在同一集合上更新到期信息。
  ret = pobj->get_obj_attrs(y, dpp);
  // 读取失败时不提交任何属性修改。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to read object attrs " << cpp_strerror(-ret) << dendl;
    return ret;
  }

  ceph::real_time expiration_date;
  // 以本次请求给出的天数重新计算绝对到期时刻。
  get_expiration_date(dpp, days.value(), expiration_date);

  auto& attrs = pobj->get_attrs();
  {
    bufferlist bl;
    using ceph::encode;
    encode(expiration_date, bl);
    // 查询展示的过期时间和回收使用的删除时间共享同一编码值。
    // 到期处理器还会重读属性核实是否过期，旧的到期提示本身不足以回收副本。
    attrs[RGW_ATTR_RESTORE_EXPIRY_DATE] = attrs[RGW_ATTR_DELETE_AT] = bl;
  }
  {
    bufferlist bl;
    using ceph::encode;
    encode(cur_time, bl);
    // 单独记录本次修改的内部时间。
    attrs[RGW_ATTR_INTERNAL_MTIME] = bl;
  }

  // 提交属性前开启对象原子模式。
  pobj->set_atomic(true);


  // 同次提交更新后的属性集合，标志为零且没有待删除属性。
  ret = pobj->set_obj_attrs(dpp, &attrs, nullptr, y, 0);

  // 写入失败直接返回，不经过下方关闭原子模式的语句。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to update restore expiry date ret=" << ret << dendl;
    return ret;
  }

  ldpp_dout(dpp, 5) << "Updated Restore expiry time to: " << expiration_date << " , cur_time: " << cur_time << ", restore_interval: " << cct->_conf->rgw_restore_debug_interval  << dendl;
  // 成功后撤销本次设置的原子模式。
  pobj->set_atomic(false);


  return ret;
}

// 接受恢复请求并写入后台队列，实际下载由工作线程发起。
int Restore::restore_obj_from_cloud(rgw::sal::Bucket* pbucket,
	       			                      rgw::sal::Object* pobj,
                       			        rgw::sal::PlacementTier* tier,
                     				        std::optional<uint64_t> days,
                    				        const DoutPrefixProvider* dpp,
                    				        optional_yield y)
{
  int ret = 0;

  // 缺少桶或对象时在预留通知前拒绝请求。
  if (!pbucket || !pobj) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: Invalid bucket/object. Restore failed" << dendl;	  
    return -EINVAL;
  }

  // 为发起事件取得通知上下文，与后台完成事件分开处理。
  auto notify = driver->get_notification(
      dpp, pobj, nullptr,
      {rgw::notify::ObjectRestoreInitiated},
      pbucket, restore_id,
      const_cast<std::string&>(pbucket->get_tenant()), restore_req_id, y);

  // 驱动没有通知实现时仍可继续提交恢复请求。
  if (notify) {
    // 在改动对象前先预留发起通知。
    int ret = notify->publish_reserve(dpp, nullptr);
    // 预留失败阻止后续状态写入和入队。
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: notify publish_reserve failed with error: "
      	                << ret << " for restore object: " << pobj->get_name()
        	              << " for event_types: rgw::notify::ObjectRestoreInitiated" << dendl;
      return ret;
    }
  }

  // set restore_status as RESTORE_ALREADY_IN_PROGRESS
  // 先让对象属性显示进行中，工作线程会据此核实任务。
  ret = set_cloud_restore_status(this, pobj, y, rgw::sal::RGWRestoreStatus::RestoreAlreadyInProgress);
  // 属性更新失败时不产生队列条目。
  if (ret < 0) {
    ldpp_dout(this, 0) << __PRETTY_FUNCTION__ << ": Setting cloud restore status to RESTORE_ALREADY_IN_PROGRESS for the object(" << pobj->get_key() << " failed, ret=" << ret << dendl;	  
    return ret;
  }

  // now add the entry to the restore list to be processed by Restore worker thread
  // asynchronoudly
  RestoreEntry entry;
  // 复制桶键和对象版本，前端返回后仍可重新定位。
  entry.bucket = pbucket->get_key();
  entry.obj_key = pobj->get_key();
  // for first time mark status as None
  // 队列初始值表示尚未调用云端，与对象属性的进行中标记用途不同。
  entry.status = rgw::sal::RGWRestoreStatus::None;
  // 保留天数和发起区域共同约束临时副本处理。
  entry.days = days;
  entry.zone_id = driver->get_zone()->get_id(); 
 
  ldpp_dout(this, 10) << "Restore:: Adding restore entry of object(" << pobj->get_key() << ") entry: " << entry << dendl;

  // 依据本次条目的桶名和版本键选择目标分片。
  int index = choose_oid(entry);
  ldpp_dout(this, 10) << __PRETTY_FUNCTION__ << ": Adding restore entry of object(" << pobj->get_key() << ") entry: " << entry << ", to shard:" << obj_names[index] << dendl;

  std::vector<rgw::restore::RestoreEntry> r_entries;
  r_entries.push_back(entry);
  // 通过批量接口写入这一条任务，成功只表示已交给队列。
  ret = sal_restore->add_entries(this, y, index, r_entries);

  // 入队失败时对象已显示进行中，需要尝试补偿。
  if (ret < 0) {
    ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": ERROR: Adding restore entry of object(" << pobj->get_key() << ") failed" << ret << dendl;	    

    // 写失败状态使后续请求有机会重新发起恢复。
    auto reset_ret = set_cloud_restore_status(this, pobj, y, rgw::sal::RGWRestoreStatus::RestoreFailed);
    // 补偿也失败时可能留下进行中属性，仍返回原入队错误。
    if (reset_ret < 0) {
      ldpp_dout(this, -1) << __PRETTY_FUNCTION__ << ": Setting restore status as RestoreFailed failed for object(" << pobj->get_key() << ") " << reset_ret << dendl;	      
    }

    return ret;
  }

  // For cloud-s3 tier (not glacier), wake the restore worker immediately
  // to start the download instead of waiting for the next periodic cycle
  // 仅普通云端 S3 层主动唤醒本地线程，其他情况依赖周期扫描。
  if (tier && tier->get_tier_type() == "cloud-s3") {
    ldpp_dout(this, 10) << __PRETTY_FUNCTION__ << ": Waking restore worker for immediate processing (cloud-s3 tier)" << dendl;
    wake_worker();
  }

  ldpp_dout(this, 10) << __PRETTY_FUNCTION__ << ": Restore of object " << pobj->get_key() << " is in progress." << dendl;

  // 此时任务已入队，后面的通知错误不会撤销队列写入。
  if (notify) {
    auto& attrs = pobj->get_attrs();
    string etag;
    auto attr_iter = attrs.find(RGW_ATTR_ETAG);
    // 有实体标签才填入发起事件。
    if (attr_iter != attrs.end()) {
      etag = rgw_bl_str(attr_iter->second);
    }

    // 以请求对象的大小和版本提交发起事件。
    ret = notify->publish_commit(dpp, pobj->get_size(), ceph::real_clock::now(), etag,
		    		 pobj->get_key().instance);
    // 提交失败会保留负返回码，即使工作线程可能已经开始处理。
    if (ret < 0) {
      ldpp_dout(dpp, 5) << "WARNING: notify publish_commit failed with error: "
                        << ret << " for lc object: " << pobj->get_name()
                        << " for event_types: rgw::notify::ObjectRestoreInitiated" << dendl;
    }
  }


  return ret;
}

// 管理查询扫描桶索引并读取对象属性，不消费后台恢复队列。
int Restore::list(const DoutPrefixProvider* dpp, RestoreEntry& entry,
                  std::optional<string> restore_status_filter,
                  std::string& err_msg, RGWFormatterFlusher& flusher, optional_yield y)
{
  int ret = 0;
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 按请求中的租户和桶名加载查询范围。
  ret = driver->load_bucket(dpp, entry.bucket, &bucket, y);
  // 桶加载失败发生在响应开始之前。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not init bucket: " << cpp_strerror(-ret) << dendl;
    return ret;
  }
  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;
  // 版本桶请求列出版本，允许后端以非排序方式扫描。
  params.list_versions = bucket->versioned();
  params.allow_unordered = true;
  // 先开始响应，后续分页错误可能发生在输出已开始之后。
  flusher.start(0);
  auto f = flusher.get_formatter();
  f->open_object_section("restore_list");
  do {
    // 每页复用参数，RADOS 后端在成功时更新其中的游标。
    ret = bucket->list(dpp, params, listing_max_entries, results, y);
    // 列举失败原样返回后端错误。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: driver->list_objects(): " << cpp_strerror(-ret) << dendl;
      return ret;
    }
    // 遍历本页索引项，每个对象还需单独读取属性。
    for (vector<rgw_bucket_dir_entry>::iterator iter = results.objs.begin(); iter != results.objs.end(); ++iter) {
      // 此处只传对象名，没有沿用索引项的版本实例。
      std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(iter->key.name);
      // 无对象句柄时跳过该项。
      if (obj) {
        // 从对象读取恢复状态，索引项本身不提供此处的状态值。
        ret = obj->get_obj_attrs(y, dpp);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "ERROR: failed to stat object, returned error: " << cpp_strerror(-ret) << dendl;
          // 此路径对负错误码取反，向调用者返回正值。
          return -ret;
        }
        // 只从属性集合选取恢复状态，缺失时不输出该对象。
        for (map<string, bufferlist>::iterator getattriter = obj->get_attrs().begin(); getattriter != obj->get_attrs().end(); ++getattriter) {
          bufferlist& bl = getattriter->second;
          if (getattriter->first == RGW_ATTR_RESTORE_STATUS) {
            rgw::sal::RGWRestoreStatus rs;
            {
              using ceph::decode;
              try {
                // 按二进制枚举解码后再转换为筛选用文本。
                decode(rs, bl);
              // 此处只捕获指定的 JSON 异常类型。
              } catch (const JSONDecoder::err& e) {
                ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
                return EINVAL;
              }
            }
            // 过滤参数存在时要求状态文本完全相等。
            if (restore_status_filter) {
              if (restore_status_filter == rgw::sal::rgw_restore_status_dump(rs)) {
                f->dump_string(iter->key.name, rgw::sal::rgw_restore_status_dump(rs));
              }
            } else {
              // 未指定过滤器时输出每个已解码的状态。
              f->dump_string(iter->key.name, rgw::sal::rgw_restore_status_dump(rs));
            }
          }
        }
      }
    }
  // 后端报告截断时继续列举下一页。
  } while (results.is_truncated);
  f->close_section();
  // 所有页面结束后统一刷新结果。
  flusher.flush();

  return ret;
}

// 管理端按单对象键输出实际存在的恢复属性。
int Restore::status(const DoutPrefixProvider* dpp, RestoreEntry& entry,
                    std::string& err_msg, RGWFormatterFlusher& flusher,
                    optional_yield y)
{
  int ret = 0;
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 先确认桶可加载，再判断是否给出了非空对象名。
  ret = driver->load_bucket(dpp, entry.bucket, &bucket, y);
  // 桶查找错误原样传给管理操作。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not init bucket: " << cpp_strerror(-ret) << dendl;
    return ret;
  }
  // 空对象名跳过响应内容，沿用桶加载结果。
  if (!entry.obj_key.name.empty()) {
    flusher.start(0);
    auto f = flusher.get_formatter();
    f->open_object_section("object restore status");
    f->dump_string("name", entry.obj_key.name);
    // 按调用方提供的完整对象键取得句柄。
    std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(entry.obj_key);
    // 一次读取全部属性，随后按属性名选择解码类型。
    ret = obj->get_obj_attrs(y, dpp);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to stat object, returned error: " << cpp_strerror(-ret) << dendl;
      // 属性读取错误在这里也被取反为正值。
      return -ret;
    }
    map<string, bufferlist>::iterator iter;
    // 逐项提取可用字段，不为缺失的恢复属性补默认值。
    for (iter = obj->get_attrs().begin(); iter != obj->get_attrs().end(); ++iter) {
      bufferlist& bl = iter->second;
      {
        using ceph::decode;
        // 将恢复进度枚举转换为管理接口的状态文本。
        if (iter->first == RGW_ATTR_RESTORE_STATUS) {
          rgw::sal::RGWRestoreStatus rs;
          try {
            decode(rs, bl);
          // 各字段解码分支仅捕获此异常并返回正的参数错误码。
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          f->dump_string("RestoreStatus", rgw::sal::rgw_restore_status_dump(rs));
        // 恢复类型用于区分临时副本和永久恢复。
        } else if (iter->first == RGW_ATTR_RESTORE_TYPE) {
          rgw::sal::RGWRestoreType rt;
          try {
            decode(rt, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          f->dump_string("RestoreType", rgw::sal::rgw_restore_type_dump(rt));
        // 过期时间是绝对时刻，与请求中的保留天数不同。
        } else if (iter->first == RGW_ATTR_RESTORE_EXPIRY_DATE) {
          ceph::real_time restore_expiry_date;
          try {
            decode(restore_expiry_date, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          encode_json("RestoreExpiryDate", restore_expiry_date, f);
        // 恢复发生时间独立于副本过期时间。
        } else if (iter->first == RGW_ATTR_RESTORE_TIME) {
          ceph::real_time restore_time;
          try {
            decode(restore_time, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          encode_json("RestoreTime", restore_time, f);
        // 版本时期值用于关联恢复前的版本信息，按无符号整数输出。
        } else if (iter->first == RGW_ATTR_RESTORE_VERSIONED_EPOCH) {
          uint64_t versioned_epoch;
          try {
            decode(versioned_epoch, bl);
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
            return EINVAL;
          }
          f->dump_unsigned("RestoreVersionedEpoch", versioned_epoch);
        }
      }
    }
    f->close_section();
    // 全部属性处理完毕后刷新单对象响应。
    flusher.flush();
  }

  return ret;
}

} // namespace rgw::restore
