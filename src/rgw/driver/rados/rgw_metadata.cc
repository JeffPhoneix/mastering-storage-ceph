// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_metadata.h"

#include "rgw_zone.h"
#include "rgw_mdlog.h"

#include "services/svc_zone.h"
#include "services/svc_cls.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 元数据日志历史使用固定对象名，区别于各时期的分片对象。
const std::string RGWMetadataLogHistory::oid = "meta.history";

struct obj_version;

// 根据调用方提供的哈希键选出日志分片并生成对象名。
void rgw_shard_name(const string& prefix, unsigned max_shards, const string& key, string& name, int *shard_id)
{
  // 按键的实际字节长度计算哈希，读写双方须使用相同的键。
  uint32_t val = ceph_str_hash_linux(key.c_str(), key.size());
  char buf[16];
  // 只需要对象名的调用方可以省略分片号输出。
  if (shard_id) {
    *shard_id = val % max_shards;
  }
  // 分片数须为正，十进制后缀与返回的分片号取自同一余数。
  snprintf(buf, sizeof(buf), "%u", (unsigned)(val % max_shards));
  name = prefix + buf;
}

// 同时考虑分区和条目名称来选择分片。
void rgw_shard_name(const string& prefix, unsigned max_shards, const string& section, const string& key, string& name)
{
  uint32_t val = ceph_str_hash_linux(key.c_str(), key.size());
  // 两段分别哈希后异或，与对拼接字符串求哈希的算法不同。
  val ^= ceph_str_hash_linux(section.c_str(), section.size());
  char buf[16];
  // 用非零分片数限定后缀范围，再拼到调用方的前缀后。
  snprintf(buf, sizeof(buf), "%u", (unsigned)(val % max_shards));
  name = prefix + buf;
}

// 直接使用已选定的编号构造对象名，批量复制时保留原分片。
void rgw_shard_name(const string& prefix, unsigned shard_id, string& name)
{
  char buf[16];
  snprintf(buf, sizeof(buf), "%u", shard_id);
  name = prefix + buf;
}

// 检查导入属性是否全部位于 RGW 允许的命名空间。
bool rgw_metadata_attrs_valid(const DoutPrefixProvider* dpp,
                              const map<string, bufferlist>& attrs)
{
  // 逐个检查属性名，属性值的编码不在此处验证。
  for (const auto& attr : attrs) {
    // 任一越界名称都会拒绝整张表，避免写入底层版本等内部属性。
    if (!attr.first.starts_with(RGW_ATTR_PREFIX)) {
      ldpp_dout(dpp, 0) << "ERROR: metadata attr " << attr.first
          << " is not under " << RGW_ATTR_PREFIX << dendl;
      return false;
    }
  }
  // 空属性表也满足前缀约束。
  return true;
}

// 按当前区域的记录策略向元数据日志追加一条变更。
int RGWMetadataLog::add_entry(const DoutPrefixProvider *dpp, const string& hash_key, const string& section, const string& key, bufferlist& bl, optional_yield y) {
  // 无须记录日志时直接成功，不触碰分片或待通知集合。
  if (!svc.zone->need_to_log_metadata())
    return 0;

  string oid;
  int shard_id;

  // 用调用者提供的哈希键和配置的分片总数定位日志对象。
  rgw_shard_name(prefix, cct->_conf->rgw_md_log_max_shards, hash_key, oid, &shard_id);
  // 在写入前加入待通知集合，即使后面失败也没有撤回该标记。
  mark_modified(shard_id);
  // 日志时间取追加时刻，可能不同于元数据自身的修改时间。
  real_time now = real_clock::now();
  // 将分区、条目键和编码载荷写入时间日志，操作结果直接返回上层。
  return svc.cls->timelog.add(dpp, oid, now, section, key, bl, y);
}

// 用与单条追加相同的规则计算分片，无须访问日志对象。
int RGWMetadataLog::get_shard_id(const string& hash_key, int *shard_id)
{
  string oid;

  // 只取编号供调用方定位，生成的对象名不参与后续操作。
  rgw_shard_name(prefix, cct->_conf->rgw_md_log_max_shards, hash_key, oid, shard_id);
  return 0;
}

// 将复制来的日志批次写入指定分片，允许调用者提供异步完成对象。
int RGWMetadataLog::store_entries_in_shard(const DoutPrefixProvider *dpp, vector<cls::log::entry>& entries, int shard_id, librados::AioCompletion *completion)
{
  string oid;

  // 批量写也先登记分片，通知只提示该分片可能变化。
  mark_modified(shard_id);
  // 已知目标编号时不再按每条记录重新分片。
  rgw_shard_name(prefix, shard_id, oid);
  // 关闭强制时间单调递增，传入完成对象时成功返回只表示异步提交成功。
  return svc.cls->timelog.add(dpp, oid, entries, completion, false, null_yield);
}

// 建立固定分片和时间范围的日志读取上下文。
void RGWMetadataLog::init_list_entries(int shard_id, const real_time& from_time, const real_time& end_time, 
                                       const string& marker, void **handle)
{
  // 上下文跨页保留，调用者结束读取时须配对释放。
  LogListCtx *ctx = new LogListCtx();

  // 一次枚举始终使用同一分片，不会自动切换到其他分片。
  ctx->cur_shard = shard_id;
  // 保存起始时间供每一页使用。
  ctx->from_time = from_time;
  // 保留结束时间，翻页不会重新取当前时间。
  ctx->end_time  = end_time;
  // 首次使用传入的标记，后续由每页结果推进。
  ctx->marker    = marker;

  // 提前解析分片对象名，避免分页中改变查询目标。
  get_shard_oid(ctx->cur_shard, ctx->cur_oid);

  // 把上下文交给调用方，读取完成或提前退出均需收回。
  *handle = (void *)ctx;
}

// 释放日志分页状态，句柄之后不能再用于续读。
void RGWMetadataLog::complete_list_entries(void *handle) {
  LogListCtx *ctx = static_cast<LogListCtx *>(handle);
  delete ctx;
}

// 在既定时间范围内读取一页，并在可继续时保存下一位置。
int RGWMetadataLog::list_entries(const DoutPrefixProvider *dpp, void *handle,
				 int max_entries,
				 vector<cls::log::entry>& entries,
				 string *last_marker,
				 bool *truncated,
				 optional_yield y) {
  LogListCtx *ctx = static_cast<LogListCtx *>(handle);

  // 请求零条时不访问存储，也不改变上下文中的游标。
  if (!max_entries) {
    *truncated = false;
    return 0;
  }

  std::string next_marker;
  // 以当前标记为起点读取至多指定条数，同时接收续列状态。
  int ret = svc.cls->timelog.list(dpp, ctx->cur_oid, ctx->from_time, ctx->end_time,
                                  max_entries, entries, ctx->marker,
                                  &next_marker, truncated, y);
  // 除分片不存在外，读取失败直接返回并保留旧标记。
  if ((ret < 0) && (ret != -ENOENT))
    return ret;

  // 正常读取或缺项时用本轮输出替换上下文的旧游标。
  ctx->marker = std::move(next_marker);
  // 需要外部保存进度时再复制一份更新后的标记。
  if (last_marker) {
    *last_marker = ctx->marker;
  }

  // 尚无日志对象的分片按空结果结束，不再请求下一页。
  if (ret == -ENOENT)
    *truncated = false;

  return 0;
}

// 读取分片日志头，无须遍历条目就能获得最新位置和时间。
int RGWMetadataLog::get_info(const DoutPrefixProvider *dpp, int shard_id, RGWMetadataLogInfo *info, optional_yield y)
{
  string oid;
  // 选取当前日志前缀下的指定分片。
  get_shard_oid(shard_id, oid);

  cls::log::header header;

  // 从时间日志头读取最大标记和最大时间。
  int ret = svc.cls->timelog.info(dpp, oid, &header, y);
  // 分片尚未创建时允许使用默认头，其他故障不更新输出。
  if ((ret < 0) && (ret != -ENOENT))
    return ret;

  // 将头部记录的最大位置和时间交给同步方作为分片进度。
  info->marker = header.max_marker;
  info->last_update = header.max_time;

  return 0;
}

// 在异步日志头读取结束后分发结果并归还在途引用。
static void _mdlog_info_completion(librados::completion_t cb, void *arg)
{
  // 回调参数是提交时绑定的包装对象，在途引用保证其仍有效。
  auto infoc = static_cast<RGWMetadataLogInfoCompletion *>(arg);
  // 完成与取消在同一互斥锁下检查回调，已取消时跳过业务通知。
  infoc->finish(cb);
  // 即使取消了业务通知也要归还引用，此后对象可能立即析构。
  infoc->put(); // drop the ref from get_info_async()
}

// 将底层完成通知绑定到当前实例，并保存同步协程提供的回调。
RGWMetadataLogInfoCompletion::RGWMetadataLogInfoCompletion(info_callback_t cb)
  : completion(librados::Rados::aio_create_completion((void *)this,
                                                      _mdlog_info_completion)),
    callback(cb)
{
}

// 包装对象的最后一个引用释放后才归还底层完成句柄。
RGWMetadataLogInfoCompletion::~RGWMetadataLogInfoCompletion()
{
  completion->release();
}

// 为同步协程提交分片头读取，结果通过完成回调交付。
int RGWMetadataLog::get_info_async(const DoutPrefixProvider *dpp, int shard_id, RGWMetadataLogInfoCompletion *completion)
{
  string oid;
  // 先确定读取目标，后续异步操作使用完成对象持有的资源。
  get_shard_oid(shard_id, oid);

  // 额外持有一次引用，调用方取消等待也不会提前释放结果缓冲区。
  completion->get(); // hold a ref until the completion fires

  // 立即提交失败会直接返回，本函数没有在该路径归还刚取得的引用。
  return svc.cls->timelog.info_async(dpp, completion->get_io_obj(), oid,
                                     &completion->get_header(),
                                     completion->get_completion());
}

// 将指定分片的时间与标记范围交给时间日志裁剪。
int RGWMetadataLog::trim(const DoutPrefixProvider *dpp, int shard_id, const real_time& from_time, const real_time& end_time,
                         const string& start_marker, const string& end_marker, optional_yield y)
{
  string oid;
  // 仅解析目标分片，其他分片的进度不受本次裁剪影响。
  get_shard_oid(shard_id, oid);

  // 不传异步完成对象，等待本次操作结果并将错误交还调用方。
  return svc.cls->timelog.trim(dpp, oid, from_time, end_time, start_marker,
                               end_marker, nullptr, y);
}
  
// 为日志池中的单个分片申请带期限的排他锁。
int RGWMetadataLog::lock_exclusive(const DoutPrefixProvider *dpp, int shard_id, timespan duration, string& zone_id, string& owner_id) {
  string oid;
  // 锁定对象与读写该分片时的对象名一致。
  get_shard_oid(shard_id, oid);

  // 底层以区域为标签、持有者为凭据并允许续租，失败由调用方处理。
  return svc.cls->lock.lock_exclusive(dpp, svc.zone->get_zone_params().log_pool, oid, duration, zone_id, owner_id);
}

// 使用原来的区域和持有者标识释放分片租约。
int RGWMetadataLog::unlock(const DoutPrefixProvider *dpp, int shard_id, string& zone_id, string& owner_id) {
  string oid;
  // 解锁也要定位到申请租约时的同一个分片对象。
  get_shard_oid(shard_id, oid);

  // 释放结果来自日志池的锁服务，不影响本地待通知集合。
  return svc.cls->lock.unlock(dpp, svc.zone->get_zone_params().log_pool, oid, zone_id, owner_id);
}

// 将同一分片的多次变化合并成一次待发送的通知。
void RGWMetadataLog::mark_modified(int shard_id)
{
  // 先共享读取本进程的待通知集合，避免已登记分片反复争用写锁。
  lock.get_read();
  // 已在集合中时通知线程尚未取走该项，无须重复插入。
  if (modified_shards.find(shard_id) != modified_shards.end()) {
    // 提前返回前释放读锁，让通知线程可以独占取走集合。
    lock.unlock();
    return;
  }
  // 先释放读锁再申请写锁，期间其他写者和通知线程都可能推进。
  lock.unlock();

  // 独占期间集合不能被通知线程交换，离开作用域时自动解锁。
  std::unique_lock wl{lock};
  // 集合插入会去重，若已有通知被取走则本次重新登记。
  modified_shards.insert(shard_id);
}

// 通知线程一次取走当前批次，后续写入留给下一轮。
void RGWMetadataLog::read_clear_modified(set<int> &modified)
{
  // 独占覆盖交换和清空，避免并发登记被误清除。
  std::unique_lock wl{lock};
  // 将待通知分片交给调用者，内部暂时接收调用者原有的集合。
  modified.swap(modified_shards);
  // 清掉交换进来的旧内容，已交出去的批次不受影响。
  modified_shards.clear();
}

// 将分片同步位置与最后更新时间编码到对外传输的日志信息中。
void RGWMetadataLogInfo::dump(Formatter *f) const
{
  encode_json("marker", marker, f);
  // 转为与接收方解码格式一致的时间表示。
  utime_t ut(last_update);
  encode_json("last_update", ut, f);
}

// 从远端返回的分片信息中恢复进度和更新时间。
void RGWMetadataLogInfo::decode_json(JSONObj *obj)
{
  // 保留原始标记供后续同步使用，不把它解释成时间值。
  JSONDecoder::decode_json("marker", marker, obj);
  utime_t ut;
  JSONDecoder::decode_json("last_update", ut, obj);
  // 将传输格式的时间还原为本地实时时钟类型。
  last_update = ut.to_real_time();
}

