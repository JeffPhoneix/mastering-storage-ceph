// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <errno.h>
#include <iostream>
#include <sstream>
#include <string>


#include "auth/Crypto.h"

#include "common/armor.h"
#include "common/ceph_json.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/config.h"
#include "common/ceph_argparse.h"
#include "common/Formatter.h"
#include "common/errno.h"

#include "global/global_init.h"

#include "include/utime.h"
#include "include/str_list.h"

#include "rgw_user.h"
#include "rgw_bucket.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_log.h"
#include "rgw_formats.h"
#include "rgw_usage.h"
#include "rgw_object_expirer_core.h"
#include "rgw_zone.h"
#include "rgw_sal_rados.h"

#include "services/svc_zone.h"
#include "services/svc_sys_obj.h"
#include "services/svc_bi_rados.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/timeindex/cls_timeindex_client.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 同一锁名作用于不同的提示对象，各分片可由不同网关扫描。
static string objexp_lock_name = "gc_process";

// 将分片序号映射为登记和扫描双方共用的对象名。
static string objexp_hint_get_shardname(int shard_num)
{
  char buf[64];
  // 十位补零使相同序号始终定位到同一日志池对象。
  snprintf(buf, sizeof(buf), "obj_delete_at_hint.%010u", (unsigned)shard_num);
  return buf;
}

// 按对象版本键选择提示分片，桶索引自身的分片数不参与。
static int objexp_key_shard(const rgw_obj_index_key& key, int num_shards)
{
  // 拼入实例名使同名对象的不同版本也参与散列。
  string obj_key = key.name + key.instance;
  // 采用桶索引的散列算法，但模数来自提示分片配置。
  return RGWSI_BucketIndex_RADOS::bucket_shard_index(obj_key, num_shards);
}

// 给时间键追加桶与对象身份，用来区分同时到期的提示。
static string objexp_hint_get_keyext(const string& tenant_name,
                                     const string& bucket_name,
                                     const string& bucket_id,
                                     const rgw_obj_key& obj_key) {
  // 无租户时省去租户分隔符，桶实例标识仍保留。
  return tenant_name + (tenant_name.empty() ? "" : ":") + bucket_name + ":" + bucket_id +
    ":" + obj_key.name + ":" + obj_key.instance;
}

// 将扫描循环中的数字序号转成存储层接受的对象名。
static void objexp_get_shard(int shard_num,
                             string *shard)
{
  *shard = objexp_hint_get_shardname(shard_num);
}

// 从时间索引的值恢复删除目标，调用方不解析键后缀。
static int objexp_hint_parse(const DoutPrefixProvider *dpp, CephContext *cct, cls_timeindex_entry &ti_entry,
                             objexp_hint_entry *hint_entry)
{
  try {
    auto iter = ti_entry.value.cbegin();
    // 解码出桶实例、对象版本和登记时的到期时间。
    decode(*hint_entry, iter);
  // 捕获解码异常后仍返回零，调用方的负值分支无法拦住该记录。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: couldn't decode avail_pools" << dendl;
  }

  return 0;
}

// 在对象写入之外单独登记到期提示，失败不会在这里回滚对象。
int RGWObjExpStore::objexp_hint_add(const DoutPrefixProvider *dpp, 
                              const ceph::real_time& delete_at,
                              const string& tenant_name,
                              const string& bucket_name,
                              const string& bucket_id,
                              const rgw_obj_index_key& obj_key)
{
  // 构造同一时间戳下用于定位提示的键后缀。
  const string keyext = objexp_hint_get_keyext(tenant_name, bucket_name,
          bucket_id, obj_key);
  // 值中另存完整身份，扫描时无需按冒号拆分对象名。
  objexp_hint_entry he = {
      .tenant = tenant_name,
      .bucket_name = bucket_name,
      .bucket_id = bucket_id,
      .obj_key = obj_key,
      .exp_time = delete_at };
  bufferlist hebl;
  // 将结构编码为时间索引不透明保存的载荷。
  encode(he, hebl);
  librados::ObjectWriteOperation op;
  // 以绝对到期时间排序，此时只组装写操作。
  cls_timeindex_add(op, utime_t(delete_at), keyext, hebl);

  // 按配置的提示分片数计算落点，扫描方也按该配置枚举对象。
  string shard_name = objexp_hint_get_shardname(objexp_key_shard(obj_key, cct->_conf->rgw_objexp_hints_num_shards));
  rgw_rados_ref obj;
  // 通过本区域日志池取得目标分片的操作句柄。
  int r = rgw_get_rados_ref(dpp, driver->getRados()->get_rados_handle(),
			    { driver->svc()->zone->get_zone_params().log_pool,
			      shard_name },
			    &obj);
  // 打开失败时尚未提交时间索引操作。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to open obj=" << obj << " (r=" << r << ")" << dendl;
    return r;
  }
  // 同步提交并返回登记结果，实际过期处理留到扫描阶段。
  return obj.operate(dpp, std::move(op), null_yield);
}

// 读取固定时间窗中的一页提示，并单独返回续读位置与截断标志。
int RGWObjExpStore::objexp_hint_list(const DoutPrefixProvider *dpp, 
                               const string& oid,
                               const ceph::real_time& start_time,
                               const ceph::real_time& end_time,
                               const int max_entries,
                               const string& marker,
                               list<cls_timeindex_entry>& entries, /* out */
                               string *out_marker,                 /* out */
                               bool *truncated)                    /* out */
{
  librados::ObjectReadOperation op;
  // 将页大小、输入游标和接收结果的容器交给时间索引客户端。
  cls_timeindex_list(op, utime_t(start_time), utime_t(end_time), marker, max_entries, entries,
        out_marker, truncated);

  rgw_rados_ref obj;
  // 使用写入时的日志池和扫描方选定的分片名。
  int r = rgw_get_rados_ref(dpp, driver->getRados()->get_rados_handle(),
			    { driver->svc()->zone->get_zone_params().log_pool,
			      oid }, &obj);
  // 句柄获取错误直接上传，下面的空分片兼容只针对读操作。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to open obj=" << obj << " (r=" << r << ")" << dendl;
    return r;
  }
  bufferlist obl;
  // 等待读操作完成后再检查结果与分页输出。
  int ret = obj.operate(dpp, std::move(op), &obl, null_yield);

  // 除分片不存在外，读取错误均交给扫描循环。
  if ((ret < 0 ) && (ret != -ENOENT)) {
    return ret;
  }

  // 分片尚未创建时结束分页，调用方每页另备空列表。
  if ((ret == -ENOENT) && truncated) {
    *truncated = false;
  }

  return 0;
}

// 同一范围可能需要多次删除，直到对象类明确报告已无数据。
static int cls_timeindex_trim_repeat(const DoutPrefixProvider *dpp, 
                                rgw_rados_ref ref,
                                const string& oid,
                                const utime_t& from_time,
                                const utime_t& to_time,
                                const string& from_marker,
                                const string& to_marker, optional_yield y)
{
  bool done = false;
  // 每次重新构造操作，上一轮的写操作已经移交给 RADOS。
  do {
    librados::ObjectWriteOperation op;
    // 保持时间和游标边界不动，让已删条目从下一批自然消失。
    cls_timeindex_trim(op, from_time, to_time, from_marker, to_marker);
    // 此处固定同步等待，传入的协程上下文未用于提交。
    int r = rgw_rados_operate(dpp, ref.ioctx, oid, std::move(op), null_yield);
    // 普通成功还会再裁剪一次，只有无数据才正常结束。
    if (r == -ENODATA)
      done = true;
    // 其他错误立即中止，之前成功的批次不会回滚。
    else if (r < 0)
      return r;
  } while (!done);

  return 0;
}

// 将提示分页边界转换为时间索引裁剪请求。
int RGWObjExpStore::objexp_hint_trim(const DoutPrefixProvider *dpp, 
                               const string& oid,
                               const ceph::real_time& start_time,
                               const ceph::real_time& end_time,
                               const string& from_marker,
                               const string& to_marker, optional_yield y)
{
  rgw_rados_ref ref;
  // 在读取提示的同一日志池中定位待裁剪对象。
  auto ret = rgw_get_rados_ref(dpp, driver->getRados()->get_rados_handle(),
			       {driver->svc()->zone->get_zone_params().log_pool, oid},
			       &ref);
  // 取句柄失败时无法发起裁剪，保留原错误。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << "(): failed to open oid="
		      << oid << " (r=" << ret << ")" << dendl;
    return ret;
  }
  // 同时传递时间窗与页游标，避免按整个分片清空。
  ret = cls_timeindex_trim_repeat(dpp, ref, oid, utime_t(start_time), utime_t(end_time),
				  from_marker, to_marker, y);
  // 裁剪时对象已不存在也视为无需继续清理。
  if ((ret < 0 ) && (ret != -ENOENT)) {
    return ret;
  }

  return 0;
}

// 用提示定位对象，是否实际到期由存储层重新判断。
int RGWObjectExpirer::garbage_single_object(const DoutPrefixProvider *dpp, objexp_hint_entry& hint)
{
  RGWBucketInfo bucket_info;
  std::unique_ptr<rgw::sal::Bucket> bucket;

  // 带上原桶实例标识加载，避免仅凭同名桶选取目标。
  int ret = driver->load_bucket(dpp, rgw_bucket(hint.tenant, hint.bucket_name, hint.bucket_id), &bucket, null_yield);
  // 桶已消失时把提示归为前提失效，整页仍可裁剪。
  if (-ENOENT == ret) {
    ldpp_dout(dpp, 15) << "NOTICE: cannot find bucket = " \
        << hint.bucket_name << ". The object must be already removed" << dendl;
    return -ERR_PRECONDITION_FAILED;
  // 其他加载错误保留原码供逐项处理方区分。
  } else if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: could not init bucket = " \
        << hint.bucket_name << "due to ret = " << ret << dendl;
    return ret;
  }

  // 从索引键恢复对象名及版本实例。
  rgw_obj_key key = hint.obj_key;

  // 对象句柄借用本次加载的桶，处理结束后先于桶释放。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(key);
  // 下层重读属性并检查当前过期状态，未到期也可返回成功。
  ret = static_cast<rgw::sal::RadosObject*>(obj.get())->handle_obj_expiry(dpp, null_yield);

  return ret;
}

// 逐条尝试处理本页提示，独立汇总是否发起页级裁剪。
void RGWObjectExpirer::garbage_chunk(const DoutPrefixProvider *dpp, 
                                  list<cls_timeindex_entry>& entries,      /* in  */
                                  bool& need_trim)                         /* out */
{
  // 空页不触发裁剪，避免用空游标扩大删除范围。
  need_trim = false;

  // 每条记录使用独立的解码目标，单项失败不结束遍历。
  for (list<cls_timeindex_entry>::iterator iter = entries.begin();
       iter != entries.end();
       ++iter)
  {
    objexp_hint_entry hint;
    ldpp_dout(dpp, 15) << "got removal hint for: " << iter->key_ts.sec() \
        << " - " << iter->key_ext << dendl;

    // 从值中恢复身份后才可加载相应桶。
    int ret = objexp_hint_parse(dpp, driver->ctx(), *iter, &hint);
    // 只有解析器返回负值才跳过，当前解码异常只记日志。
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "cannot parse removal hint for " << hint.obj_key << dendl;
      continue;
    }

    /* PRECOND_FAILED simply means that our hint is not valid.
     * We can silently ignore that and move forward. */
    // 执行对象级复核，返回零也可能只是对象已被覆盖且尚未到期。
    ret = garbage_single_object(dpp, hint);
    // 前提失效按过时提示记录，不要求重试。
    if (ret == -ERR_PRECONDITION_FAILED) {
      ldpp_dout(dpp, 15) << "not actual hint for object: " << hint.obj_key << dendl;
    // 其他删除错误同样只记日志，随后仍设置裁剪标志。
    } else if (ret < 0) {
      ldpp_dout(dpp, 1) << "cannot remove expired object: " << hint.obj_key << dendl;
    }

    // 只要尝试过一项就允许裁剪整页，不保留逐项失败清单。
    need_trim = true;
  }

  return;
}

// 按刚读出的页边界清理提示，错误只在本层记录。
void RGWObjectExpirer::trim_chunk(const DoutPrefixProvider *dpp, 
                                  const string& shard,
                                  const utime_t& from,
                                  const utime_t& to,
                                  const string& from_marker,
                                  const string& to_marker, optional_yield y)
{
  ldpp_dout(dpp, 20) << "trying to trim removal hints to=" << to
                          << ", to_marker=" << to_marker << dendl;

  // 将扫描使用的两个时间点转换为存储接口的绝对时间。
  real_time rt_from = from.to_real_time();
  real_time rt_to = to.to_real_time();

  // 沿用输入和输出游标，裁剪范围与本次分页对应。
  int ret = exp_store.objexp_hint_trim(dpp, shard, rt_from, rt_to,
                                       from_marker, to_marker, y);
  // 失败不阻止外层移动页游标，也不直接使本轮报告未完成。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR during trim: " << ret << dendl;
  }

  return;
}

// 在单个分片租期预算内分页扫描本轮固定的时间窗口。
bool RGWObjectExpirer::process_single_shard(const DoutPrefixProvider *dpp, 
                                            const string& shard,
                                            const utime_t& last_run,
                                            const utime_t& round_start, optional_yield y)
{
  // 首次从空游标开始，后续页使用上一页返回的位置。
  string marker;
  string out_marker;
  // 首次列举若失败且截断标志未变，循环会直接结束。
  bool truncated = false;
  // 默认报告完成，只有超时分支会修改此变量。
  bool done = true;

  CephContext *cct = driver->ctx();
  // 每次列举最多请求配置数量的提示。
  int num_entries = cct->_conf->rgw_objexp_chunk_size;

  // 用轮询间隔秒数同时限制本片处理时间和对象锁租期。
  int max_secs = cct->_conf->rgw_objexp_gc_interval;
  utime_t end = ceph_clock_now();
  // 在申请锁前计算截止点，取锁时间也计入预算。
  end += max_secs;

  // 在日志池的提示对象上申请独占锁，协调不同扫描者。
  rados::cls::lock::Lock l(objexp_lock_name);

  utime_t time(max_secs, 0);
  // 本片扫描没有续租，耗时只在处理完一页后检查。
  l.set_duration(time);

  // 通过预先打开的日志池上下文锁定当前分片。
  int ret = l.lock_exclusive(&static_cast<rgw::sal::RadosStore*>(driver)->getRados()->objexp_pool_ctx, shard);
  // 仅锁忙会立即返回假，其他取锁错误仍会进入列举。
  if (ret == -EBUSY) { /* already locked by another processor */
    ldpp_dout(dpp, 5) << __func__ << "(): failed to acquire lock on " << shard << dendl;
    return false;
  }

  // 各页共用本轮开始时间，扫描中新增的更晚到期项留待下轮。
  do {
    real_time rt_last = last_run.to_real_time();
    real_time rt_start = round_start.to_real_time();

    // 每页重新创建列表，避免重用前页条目。
    list<cls_timeindex_entry> entries;
    // 分离输入与输出游标，裁剪时还需要本页起点。
    ret = exp_store.objexp_hint_list(dpp, shard, rt_last, rt_start,
                                     num_entries, marker, entries,
                                     &out_marker, &truncated);
    // 列举失败直接检查截断标志，既不移动游标也不检查截止时间。
    if (ret < 0) {
      ldpp_dout(dpp, 10) << "cannot get removal hints from shard: " << shard
                     << dendl;
      continue;
    }

    bool need_trim;
    // 先尝试对象处理，再决定是否删除提示。
    garbage_chunk(dpp, entries, need_trim);

    // 有处理尝试便按本页范围裁剪，无需每条删除都成功。
    if (need_trim) {
      trim_chunk(dpp, shard, last_run, round_start, marker, out_marker, y);
    }

    utime_t now = ceph_clock_now();
    // 即使已到末页，超过预算也会阻止外层推进时间下界。
    if (now >= end) {
      done = false;
      break;
    }

    // 只有截断时才用新游标继续读取本片。
    marker = out_marker;
  } while (truncated);

  // 正常结束和超时都尝试解锁，解锁结果不参与完成判定。
  l.unlock(&static_cast<rgw::sal::RadosStore*>(driver)->getRados()->objexp_pool_ctx, shard);
  return done;
}

/* Returns true if all shards have been processed successfully. */
// 汇总各分片报告的进度，单项删除错误不会直接反映在此结果中。
bool RGWObjectExpirer::inspect_all_shards(const DoutPrefixProvider *dpp, 
                                          const utime_t& last_run,
                                          const utime_t& round_start, optional_yield y)
{
  CephContext * const cct = driver->ctx();
  // 枚举范围取自提示分片配置，与桶的实际布局无关。
  int num_shards = cct->_conf->rgw_objexp_hints_num_shards;
  bool all_done = true;

  // 即使某片繁忙，也继续给其他分片清理机会。
  for (int i = 0; i < num_shards; i++) {
    string shard;
    // 由序号重建写入时采用的分片对象名。
    objexp_get_shard(i, &shard);

    ldpp_dout(dpp, 20) << "processing shard = " << shard << dendl;

    // 任一片返回假就保留全局时间下界，后续成功不会覆盖它。
    if (! process_single_shard(dpp, shard, last_run, round_start, y)) {
      all_done = false;
    }
  }

  return all_done;
}

// 扫描和轮间等待共用同一原子退出标志。
bool RGWObjectExpirer::going_down()
{
  return down_flag;
}

// 将扫描工作移交给持有宿主指针的独立线程。
void RGWObjectExpirer::start_processor()
{
  worker = new OEWorker(driver->ctx(), this);
  worker->create("rgw_obj_expirer");
}

// 先通知退出再回收线程，防止释放仍被扫描使用的成员。
void RGWObjectExpirer::stop_processor()
{
  down_flag = true;
  // 未启动或已回收时跳过唤醒和等待。
  if (worker) {
    // 唤醒轮间休眠，正在执行的分片操作仍需自行返回。
    worker->stop();
    // 等线程完全退出后才能删除线程对象。
    worker->join();
  }
  delete worker;
  // 清空指针使析构时再次停止也安全。
  worker = NULL;
}

// 在内存中维护轮次时间下界，线程重新创建时从零时间开始。
void *RGWObjectExpirer::OEWorker::entry() {
  utime_t last_run;
  do {
    // 先固定本轮上界，避免逐片读取时扩大窗口。
    utime_t start = ceph_clock_now();
    ldpp_dout(this, 2) << "object expiration: start" << dendl;
    // 仅所有分片都报告完成时才推进，未完成时下一轮会重扫原窗口。
    if (oe->inspect_all_shards(this, last_run, start, null_yield)) {
      /* All shards have been processed properly. Next time we can start
       * from this moment. */
      // 用本轮开始时刻衔接下一轮，覆盖扫描期间到期的提示。
      last_run = start;
    }
    ldpp_dout(this, 2) << "object expiration: stop" << dendl;


    // 整轮结束后才响应停止，不在页内取消对象操作。
    if (oe->going_down())
      break;

    utime_t end = ceph_clock_now();
    // 以整秒扣除本轮已用时间。
    end -= start;
    int secs = cct->_conf->rgw_objexp_gc_interval;

    // 扫描已占满间隔时直接检查循环条件，不额外休眠。
    if (secs <= end.sec())
      continue; // next round

    secs -= end.sec();

    // 与停止方共用等待锁，等待期间释放，返回时重新持有。
    std::unique_lock l{lock};
    // 这里没有带谓词复查，先于等待发生的通知可能要等超时才观察到退出。
    cond.wait_for(l, std::chrono::seconds(secs));
  } while (!oe->going_down());

  return NULL;
}

// 只唤醒等待者，退出标志已由宿主设置。
void RGWObjectExpirer::OEWorker::stop()
{
  // 持等待锁通知，避免与进入条件变量等待的临界区交错。
  std::lock_guard l{lock};
  cond.notify_all();
}

CephContext *RGWObjectExpirer::OEWorker::get_cct() const 
{ 
  return cct; 
}

unsigned RGWObjectExpirer::OEWorker::get_subsys() const 
{
    return dout_subsys;
}

std::ostream& RGWObjectExpirer::OEWorker::gen_prefix(std::ostream& out) const 
{ 
  return out << "rgw object expirer Worker thread: "; 
}
