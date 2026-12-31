// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>
#include <algorithm>
#include <cctype>

#include "include/utime.h"
#include "objclass/objclass.h"

#include "cls_user_ops.h"
#include "rgw/rgw_string.h"

using std::map;
using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 声明对象类的版本和加载名，具体可调用方法在文件末尾注册。
CLS_VER(1,0)
CLS_NAME(user)

// 把完整桶条目写到当前用户目录对象的单个 OMAP 键。
static int write_entry(cls_method_context_t hctx, const string& key, const cls_user_bucket_entry& entry)
{
  bufferlist bl;
  // 连同统计入账标记编码，供下次更新判断是否要先扣旧值。
  encode(entry, bl);

  // 通过当前操作上下文把键值变更加入事务，此处成功不代表已经落盘。
  int ret = cls_cxx_map_set_val(hctx, key, &bl);
  // 写键失败时让上层停止汇总，避免按未写入的条目更新头部。
  if (ret < 0)
    return ret;

  return 0;
}

// 从目录移除桶名，桶数据本身不在这个对象中。
static int remove_entry(cls_method_context_t hctx, const string& key)
{
  // 只执行删键，是否存在以及应扣多少统计由调用方预先读取。
  int ret = cls_cxx_map_remove_key(hctx, key);
  // 将删除错误交回调用方，阻止继续扣账。
  if (ret < 0)
    return ret;

  return 0;
}

// 桶目录直接用名称作键，同名桶更换实例后仍命中原位置。
static void get_key_by_bucket_name(const string& bucket_name, string *key)
{
  *key = bucket_name;
}

// 按桶名取回旧条目，区分无效名称、缺键和已存数据损坏。
static int get_existing_bucket_entry(cls_method_context_t hctx, const string& bucket_name,
                                     cls_user_bucket_entry& entry)
{
  // 空名属于无效输入，不能按缺键走新增分支。
  if (bucket_name.empty()) {
    return -EINVAL;
  }

  string key;
  // 与写入端共用桶名到目录键的映射。
  get_key_by_bucket_name(bucket_name, &key);

  bufferlist bl;
  // 在当前目录对象内点查，结果集为空时底层返回缺键错误。
  int rc = cls_cxx_map_get_val(hctx, key, &bl);
  // 保留原错误码，让更新和删除各自决定如何处理缺键。
  if (rc < 0) {
    CLS_LOG(10, "could not read entry %s", key.c_str());
    return rc;
  }
  try {
    auto iter = bl.cbegin();
    // 恢复桶身份、统计快照和是否已计入头部的标记。
    decode(entry, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode entry %s", key.c_str());
    // 无法解释已有值时报告存储错误，不能当作空桶覆盖。
    return -EIO;
  }

  return 0;
}

// 用户桶目录和账户资源索引共用读头流程，由调用方选择解码类型。
template <typename T>
static int read_header(cls_method_context_t hctx, T *header)
{
  bufferlist bl;

  // 读取当前对象的 OMAP 头，独立于按名称存放的各条记录。
  int ret = cls_cxx_map_read_header(hctx, &bl);
  // 读失败时不能用默认头替代已有汇总。
  if (ret < 0)
    return ret;

  // 只有成功读出的空头才按新目录初始化。
  if (bl.length() == 0) {
    // 按类型构造零统计或零资源计数。
    *header = T();
    return 0;
  }

  try {
    // 非空头必须符合调用方选定的持久化格式。
    decode(*header, bl);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode user header");
    // 将存量头解码失败与请求格式错误区分开。
    return -EIO;
  }

  return 0;
}

// 将一个桶的整份统计并入汇总，调用方负责避免重复计入。
static void add_header_stats(cls_user_stats *stats, cls_user_bucket_entry& entry)
{
  // 条目数累加的是桶内对象数。
  stats->total_entries += entry.count;
  // 原始字节和取整字节分别累加，保留两种计量口径。
  stats->total_bytes += entry.size;
  stats->total_bytes_rounded += entry.size_rounded;
}

// 撤销已入账桶的旧贡献，无符号减法依赖头部包含这些数值。
static void dec_header_stats(cls_user_stats *stats, cls_user_bucket_entry& entry)
{
  // 同时扣除两种字节数和对象数，便于随后加入新快照或直接删除。
  stats->total_bytes -= entry.size;
  stats->total_bytes_rounded -= entry.size_rounded;
  stats->total_entries -= entry.count;
}

// 统计同步只替换三个计量值，保留目录中的桶身份和创建时间。
static void apply_entry_stats(const cls_user_bucket_entry& src_entry, cls_user_bucket_entry *target_entry)
{
  // 输入是整桶快照，不能把这些值直接当增量。
  target_entry->size = src_entry.size;
  target_entry->size_rounded = src_entry.size_rounded;
  target_entry->count = src_entry.count;
}

// 在同一个目录对象操作中维护桶记录和用户统计头。
static int cls_user_set_buckets_info(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_user_set_buckets_op op;
  try {
    // 解出整批条目、添加模式和客户端记录的更新时间。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_user_add_op(): failed to decode op");
    // 请求无法解码时拒绝整批操作，尚未访问目录。
    return -EINVAL;
  }

  cls_user_header header;
  // 先取得本批共用的汇总基数和两个时间戳。
  int ret = read_header(hctx, &header);
  // 读头失败时没有可靠基数，直接返回底层错误。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to read user info header ret=%d", ret);
    return ret;
  }

  // 按请求顺序逐桶调整同一份内存汇总，循环结束后统一写头。
  for (auto iter = op.entries.begin(); iter != op.entries.end(); ++iter) {
    // 保留请求快照，另用局部条目承接旧值。
    cls_user_bucket_entry& update_entry = *iter;

    string key;

    // 用桶名而非实例编号定位需要替换的记录。
    get_key_by_bucket_name(update_entry.bucket.name, &key);

    cls_user_bucket_entry entry;
    // 读取旧快照以便扣账，并决定缺键时能否补建。
    ret = get_existing_bucket_entry(hctx, key, entry);

    // 只有缺键允许按请求模式恢复，其他读错误仍要返回。
    if (ret == -ENOENT) {
     // 统计同步可能晚于删桶到达，跳过该桶以免重新挂回目录。
     if (!op.add)
      continue; /* racing bucket removal */

     // 添加新桶时直接采用请求条目，RGW 新建条目默认尚未入账。
     entry = update_entry;

     // 已按新增处理缺键，清除错误以继续写入。
     ret = 0;
    // 添加模式命中旧桶时只刷新实例编号和创建时间，保留已有用量。
    } else if (op.add) {
      // bucket id may have changed (ie reshard)
      entry.bucket.bucket_id = update_entry.bucket.bucket_id;
      // creation date may have changed (ie delete/recreate bucket)
      entry.creation_time = update_entry.creation_time;
    }

    // 非缺键错误即使经过上面的局部赋值也不会写回。
    if (ret < 0) {
      CLS_LOG(0, "ERROR: get_existing_bucket_entry() key=%s returned %d", key.c_str(), ret);
      return ret;
    // 仅对标为已入账的条目撤销旧贡献，避免首次同步多扣。
    } else if (ret >= 0 && entry.user_stats_sync) {
      dec_header_stats(&header.stats, entry);
    }

    CLS_LOG(20, "storing entry for key=%s size=%lld count=%lld",
            key.c_str(), (long long)update_entry.size, (long long)update_entry.count);

    // sync entry stats when not an op.add, as when the case is op.add if its a
    // new entry we already have copied update_entry earlier, OTOH, for an existing entry
    // we end up clobbering the existing stats for the bucket
    if (!op.add){
      // 非添加模式用本次统计替换旧值，桶的其他字段沿用目录记录。
      apply_entry_stats(update_entry, &entry);
    }
    // 将入账状态随新快照保存，供下一次更新或移除使用。
    entry.user_stats_sync = true;

    // 先把更新后的条目加入当前对象事务。
    ret = write_entry(hctx, key, entry);
    // 写键失败就中止整批，不再构造成功的汇总头。
    if (ret < 0)
      return ret;

    // 按实际写出的快照计入，重复添加时加回保留的旧统计。
    add_header_stats(&header.stats, entry);
  }

  bufferlist bl;

  CLS_LOG(20, "header: total bytes=%lld entries=%lld", (long long)header.stats.total_bytes, (long long)header.stats.total_entries);

  // 即使所有缺失桶都被跳过，较新的请求时间仍会推进更新时刻。
  if (header.last_stats_update < op.time)
    header.last_stats_update = op.time;

  // 编码整份头部，保留此前的全量同步完成时间。
  encode(header, bl);
  
  // 与各桶键共用同一操作上下文，写头错误也作为方法错误返回。
  ret = cls_cxx_map_write_header(hctx, &bl);
  if (ret < 0)
    return ret;

  // 本方法只返回状态，事务提交由外层 OSD 继续处理。
  return 0;
}

// 记录调用方报告的全量同步完成时间，不重新扫描桶目录。
static int cls_user_complete_stats_sync(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_user_complete_stats_sync_op op;
  try {
    // 请求只携带完成时刻，格式错误时拒绝更新。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_user_add_op(): failed to decode op");
    return -EINVAL;
  }

  cls_user_header header;
  // 读出现有统计和最近更新时间，以便原样保留。
  int ret = read_header(hctx, &header);
  // 读头失败就无法只修改完成时刻。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to read user info header ret=%d", ret);
    return ret;
  }

  // 迟到或重复的完成通知不能把已有同步时间调早。
  if (header.last_stats_sync < op.time)
    header.last_stats_sync = op.time;

  bufferlist bl;

  // 即使时间没有推进，也按完整头格式重新编码。
  encode(header, bl);

  // 把完成标记写回当前目录对象。
  ret = cls_cxx_map_write_header(hctx, &bl);
  // 写入失败时让调用方看到同步标记未能成功更新。
  if (ret < 0)
    return ret;

  return 0;
}

// 从用户目录解绑一个桶，并按原记录决定是否冲减用量。
static int cls_user_remove_bucket(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_user_remove_bucket_op op;
  try {
    // 从请求中取出桶描述，损坏的输入返回参数错误。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_user_add_op(): failed to decode op");
    return -EINVAL;
  }

  cls_user_header header;
  // 先读汇总头，因此读头错误不会被后面的幂等分支吞掉。
  int ret = read_header(hctx, &header);
  // 不能取得汇总时停止，尚未删键。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to read user info header ret=%d", ret);
    return ret;
  }

  string key;

  // 仅使用请求中的桶名，未核对实例编号。
  get_key_by_bucket_name(op.bucket.name, &key);

  cls_user_bucket_entry entry;
  // 在删键前保存旧统计和入账标志。
  ret = get_existing_bucket_entry(hctx, key, entry);
  // 已无该键就视为删除完成，重复请求不会再次扣账。
  if (ret == -ENOENT) {
    return 0; /* idempotent removal */
  }
  // 其他错误无法证明桶已移除，原样上报。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: get existing bucket entry, key=%s ret=%d", key.c_str(), ret);
    return ret;
  }

  CLS_LOG(20, "removing entry at %s", key.c_str());

  // 将目录键的删除加入当前操作。
  ret = remove_entry(hctx, key);
  // 删键失败时不再修改汇总。
  if (ret < 0)
    return ret;

  // 未计入头部的旧条目只需删键，无须写头。
  if (!entry.user_stats_sync) {
    return 0;
  }

  // 依据删前快照扣除该桶全部贡献。
  dec_header_stats(&header.stats, entry);

  CLS_LOG(20, "header: total bytes=%lld entries=%lld", (long long)header.stats.total_bytes, (long long)header.stats.total_entries);

  bufferlist bl;
  // 删除路径只改用量，沿用两个时间戳。
  encode(header, bl);
  // 以写头状态结束本次解绑操作。
  return cls_cxx_map_write_header(hctx, &bl);
}

// 按桶名字典序列出开区间内的一页记录。
static int cls_user_list_buckets(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_user_list_buckets_op op;
  try {
    // 解出起点、页大小和可选终点，非法请求返回参数错误。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_user_list_op(): failed to decode op");
    return -EINVAL;
  }

  map<string, bufferlist> keys;

  // 起点是上次扫描到的键，本次从它之后读取。
  const string& from_index = op.marker;
  const string& to_index = op.end_marker;
  // 空终点表示不设置上界。
  const bool to_index_valid = !to_index.empty();

#define MAX_ENTRIES 1000
  // 先转为无符号大小，负的请求值也会被下方上限截到一千。
  size_t max_entries = op.max_entries;
  // 单次至多请求一千个键，底层还可能按字节数提前截断。
  if (max_entries > MAX_ENTRIES)
    max_entries = MAX_ENTRIES;

  string match_prefix;
  cls_user_list_buckets_ret ret;

  // 不按前缀过滤，先取得有序键值页和底层是否还有后续键的标志。
  int rc = cls_cxx_map_get_vals(hctx, from_index, match_prefix, max_entries, &keys, &ret.truncated);
  // 取页失败时不返回部分列表。
  if (rc < 0)
    return rc;

  CLS_LOG(20, "from_index=%s to_index=%s match_prefix=%s",
          from_index.c_str(),
          to_index.c_str(),
          match_prefix.c_str());

  auto& entries = ret.entries;
  auto iter = keys.begin();

  string marker;

  // 逐键检查上界和内容，解码失败也会消耗本页扫描名额。
  for (; iter != keys.end(); ++iter) {
    const string& index = iter->first;
    // 在解码前推进游标，坏记录位于页尾时下次也能越过它。
    marker = index;

    // 到达或越过排他终点后，剩余键都不在请求区间内。
    if (to_index_valid && to_index.compare(index) <= 0) {
      // 覆盖底层截断标志，防止调用方继续越界翻页。
      ret.truncated = false;
      break;
    }

    bufferlist& bl = iter->second;
    auto biter = bl.cbegin();
    try {
      cls_user_bucket_entry e;
      // 将存储值还原为包含桶信息及用量的条目。
      decode(e, biter);
      // 仅把完整解码的记录加入响应。
      entries.push_back(e);
    // 列表容忍单条损坏，记录日志后继续扫描下一键。
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: cls_user_list: could not decode entry, index=%s", index.c_str());
    }
  }

  // 只有区间内仍可能有后续记录时才返回续读位置。
  if (ret.truncated) {
    ret.marker = marker;
  }

  // 将条目、游标和截断标志一起交给客户端完成回调。
  encode(ret, *out);

  return 0;
}

// 直接返回目录中保存的统计头，不在读取时重算各桶用量。
static int cls_user_get_header(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_user_get_header_op op;
  try {
    // 无业务字段的请求仍要校验版本和长度，非法输入返回参数错误。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_user_get_header_op(): failed to decode op");
    return -EINVAL;
  }

  cls_user_get_header_ret op_ret;

  // 读入响应的嵌套头字段，空头按默认值返回。
  int ret = read_header(hctx, &op_ret.header);
  // 读头错误直接作为方法状态返回，输出不含有效响应。
  if (ret < 0)
    return ret;

  // 按响应结构再封装一层，客户端按同一格式解码。
  encode(op_ret, *out);

  return 0;
}

// 旧接口在一次类调用内逐页扫描，最后一次性替换统计头。
/// A method to reset the user.buckets header stats in accordance to
/// the values seen in the user.buckets omap keys. This is not be
/// equivalent to --sync-stats which also re-calculates the stats for
/// each bucket.
static int cls_user_reset_stats(cls_method_context_t hctx,
				bufferlist *in, bufferlist *out /*ignore*/)
{
  cls_user_reset_stats_op op;

  try {
    auto bliter = in->cbegin();
    // 解出重算时刻，输入无效时不启动扫描。
    decode(op, bliter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s failed to decode op", __func__);
    return -EINVAL;
  }

  // 从默认头开始，旧汇总和全量同步完成时间都不沿用。
  cls_user_header header;
  bool truncated = false;
  string from_index, prefix;
  // 每轮只保留本页键值，跨页保留汇总和最后扫描的桶名。
  do {
    map<string, bufferlist> keys;
    // 从上一页末键之后继续读取，空前缀覆盖整个桶目录。
    int rc = cls_cxx_map_get_vals(hctx, from_index, prefix, MAX_ENTRIES,
				  &keys, &truncated);
    // 取页失败就放弃内存中的部分汇总，尚未写头。
    if (rc < 0) {
      CLS_LOG(0, "ERROR: %s failed to retrieve omap key-values", __func__);
      return rc;
    }
    CLS_LOG(20, "%s: read %lu key-values, truncated=%d",
	    __func__, keys.size(), truncated);

    // 每条目录记录都参与重算，不按入账标志过滤。
    for (const auto& kv : keys) {
      cls_user_bucket_entry e;
      try {
	auto bl = kv.second;
	auto bliter = bl.cbegin();
	// 解码桶快照以取得对象数和两种字节数。
	decode(e, bliter);
      } catch (ceph::buffer::error& err) {
	CLS_LOG(0, "ERROR: %s failed to decode bucket entry for %s",
		__func__, kv.first.c_str());
	// 重算不能像列桶那样跳过坏值，否则会写入偏小的汇总。
	return -EIO;
      }
      // 将该桶贡献加到跨页共用的头部。
      add_header_stats(&header.stats, e);
    }
    // 仅在有记录时才能取末键作为下一轮排他起点。
    if (!keys.empty()) {
      from_index = keys.rbegin()->first;
    }
  // 底层仍有更多键时继续，直到整次扫描结束。
  } while (truncated);

  bufferlist bl;
  // 直接采用请求时间，不与旧头的更新时间比较。
  header.last_stats_update = op.time;
  // 编码新头，桶条目及其入账标志保持原样。
  encode(header, bl);

  CLS_LOG(20, "%s: updating header", __func__);
  // 用写头结果向调用方报告这次重算的状态。
  return cls_cxx_map_write_header(hctx, &bl);
} /* legacy cls_user_reset_stats */

// 分页接口每次只读一页，调用方依据返回的截断标志再次发起请求。
/// A method to reset the user.buckets header stats in accordance to
/// the values seen in the user.buckets omap keys. This is not be
/// equivalent to --sync-stats which also re-calculates the stats for
/// each bucket.
static int cls_user_reset_stats2(cls_method_context_t hctx,
				 buffer::list *in, buffer::list *out)
{
  cls_user_reset_stats2_op op;

  try {
    auto bliter = in->cbegin();
    // 解出本轮时刻、续读键及调用方传回的统计，格式错误返回参数错误。
    decode(op, bliter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s failed to decode op", __func__);
    return -EINVAL;
  }

  cls_user_header header;
  // 从请求指定的位置续读，首轮为空串。
  string from_index{op.marker}, prefix;
  // 响应统计从零开始，此处没有用请求中的 acc_stats 初始化它。
  cls_user_reset_stats2_ret ret;

  map<string, buffer::list> keys;
  // 只取当前页，把底层截断标志直接写进响应。
  int rc = cls_cxx_map_get_vals(hctx, from_index, prefix, MAX_ENTRIES,
				&keys, &ret.truncated);
  // 取页失败就返回，调用方得不到新的续读位置。
  if (rc < 0) {
    CLS_LOG(0, "ERROR: %s failed to retrieve omap key-values", __func__);
    return rc;
  }
  CLS_LOG(20, "%s: read %lu key-values, truncated=%d",
	  __func__, keys.size(), ret.truncated);

  // 依次汇总本页所有桶，包括尚未标记入账的记录。
  for (const auto& kv : keys) {
    cls_user_bucket_entry e;
    try {
      auto& bl = kv.second;
      auto bliter = bl.cbegin();
      // 读取旧条目的统计快照，不重新访问桶索引。
      decode(e, bliter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: %s failed to decode bucket entry for %s",
	      __func__, kv.first.c_str());
      // 任何坏值都会中止本轮，避免用残缺的一页更新头部。
      return -EIO;
    }
    // 累加目标是本次新建的响应，前一页的统计没有参与相加。
    add_header_stats(&ret.acc_stats, e);
  }

  // 只有末页才尝试替换持久化头部。
  if (! ret.truncated) {
    buffer::list bl;
    // 使用末次请求时间，新的头部未继承旧同步完成时刻。
    header.last_stats_update = op.time;
    // 多页时这里写入的仍只是末页合计。
    header.stats = ret.acc_stats;
    // 将本轮汇总与更新时间一起编码。
    encode(header, bl);

    CLS_LOG(20, "%s: updating header", __func__);
    // 保存写头状态，随后仍会构造返回数据。
    rc = cls_cxx_map_write_header(hctx, &bl);

    /* return final result */
    // 编码结果与写入状态分开传递，调用方还需检查返回码。
    encode(ret, *out);
    return rc;
  }

  /* try-update marker */
  // 非末页有键时才把最后扫描的桶名交给下次请求。
  if(!keys.empty())
    ret.marker = (--keys.cend())->first;

  /* return partial result */
  // 中间页只返回游标和本页合计，不写统计头。
  encode(ret, *out);
  return 0;
} /* cls_user_reset_stats2 */


// 账户资源用小写名称定位，资源路径不参与唯一性判断。
// account resource names must be unique and aren't distinguished by case, so
// convert all keys to lowercase
static std::string resource_key(std::string_view name)
{
  std::string key;
  // 按原名字节数预留输出，逐字节转换大小写。
  key.resize(name.size());
  // 先按无符号字符解释每个字节，再交给小写转换函数。
  std::transform(name.begin(), name.end(), key.begin(),
                 [](unsigned char c) { return std::tolower(c); });
  return key;
}

// 在账户索引中新增或覆盖资源，仅新增会消耗名额。
static int cls_account_resource_add(cls_method_context_t hctx,
                                    buffer::list *in, buffer::list *out)
{
  cls_user_account_resource_add_op op;
  try {
    auto bliter = in->cbegin();
    // 解出完整资源、排他要求和数量上限，非法输入返回参数错误。
    decode(op, bliter);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s failed to decode op", __func__);
    return -EINVAL;
  }

  CLS_LOG(20, "adding account resource name=%s path=%s",
          op.entry.name.c_str(), op.entry.path.c_str());

  // 统一名称大小写，值中仍保存调用方提供的拼写。
  const std::string key = resource_key(op.entry.name);

  // does this resource entry exist?
  bufferlist readbl; // unused
  // 这里只探测键是否存在，覆盖时无需解码旧元数据。
  int ret = cls_cxx_map_get_val(hctx, key, &readbl);
  // 只有缺键可以进入新增流程，其他读错误直接上报。
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }
  // 成功读到值就按已有资源处理。
  const bool exists = (ret == 0);

  // 可选头同时记录本次是否需要写回资源计数。
  std::optional<cls_user_account_header> header;
  // 已有键的覆盖不受新增数量上限约束。
  if (!exists) {
    // if this is a new entry, update the resource count in the account header
    // 在当前索引对象上读取资源数，空头按零处理。
    ret = read_header(hctx, &header.emplace());
    // 无法核实配额就终止新增。
    if (ret < 0) {
      CLS_LOG(0, "ERROR: failed to read account header ret=%d", ret);
      return ret;
    }
    // 达到上限即拒绝新增，上限为零时第一个资源也无法加入。
    if (header->count >= op.limit) {
      CLS_LOG(4, "account resource limit exceeded, %u >= %u",
              header->count, op.limit);
      // 用资源数超限错误区分同名冲突。
      return -EUSERS; // too many users
    }
    // 先递增内存计数，待条目写入成功再写头。
    header->count++;
  // 排他添加遇到同名资源时拒绝覆盖。
  } else if (op.exclusive) {
    return -EEXIST;
  }

  // write/overwrite the entry
  bufferlist writebl;
  // 将原名、路径和不透明元数据作为一个完整值保存。
  encode(op.entry, writebl);
  // 新增与非排他覆盖共用同一个规范化键。
  ret = cls_cxx_map_set_val(hctx, key, &writebl);
  // 写值失败时不继续写入递增后的计数。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to write account resource: %d", ret);
    return ret;
  }

  // write the updated account header
  // 只有新键才有待写回的头，覆盖到此即可成功返回。
  if (header) {
    bufferlist headerbl;
    // 将新计数编码为账户索引头。
    encode(*header, headerbl);
    // 让写头失败也能传回外层对象操作。
    return cls_cxx_map_write_header(hctx, &headerbl);
  }
  return 0;
} // cls_account_resource_add

// 按名称点查账户资源，返回原始拼写和资源类型专属数据。
static int cls_account_resource_get(cls_method_context_t hctx,
                                    bufferlist *in, bufferlist *out)
{
  cls_user_account_resource_get_op op;
  try {
    auto p = in->cbegin();
    // 解析查询名，输入损坏时不发起点查。
    decode(op, p);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s failed to decode op", __func__);
    return -EINVAL;
  }

  CLS_LOG(20, "reading account resource name=%s", op.name.c_str());

  // 与添加时使用相同的小写键。
  const std::string key = resource_key(op.name);

  bufferlist bl;
  // 读取该名称对应的单个资源值。
  int r = cls_cxx_map_get_val(hctx, key, &bl);
  // 缺键等错误原样返回，不构造空资源。
  if (r < 0) {
    return r;
  }

  cls_user_account_resource_get_ret ret;
  try {
    auto iter = bl.cbegin();
    // 只解开通用资源结构，元数据留给 RGW 按类型解释。
    decode(ret.entry, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode entry %s", key.c_str());
    // 存量记录损坏时报告读取错误。
    return -EIO;
  }

  // 以点查响应格式封装资源，供客户端回调解码。
  encode(ret, *out);
  return 0;
} // cls_account_resource_get

// 删除账户索引中的已存在资源，同时维护该索引的资源数。
static int cls_account_resource_rm(cls_method_context_t hctx,
                                   buffer::list *in, buffer::list *out)
{
  cls_user_account_resource_rm_op op;
  try {
    auto bliter = in->cbegin();
    // 解析待删资源名称，无效请求返回参数错误。
    decode(op, bliter);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s failed to decode op", __func__);
    return -EINVAL;
  }

  CLS_LOG(20, "removing account resource name=%s", op.name.c_str());

  // 按规范化名称定位，大小写差异不会形成独立键。
  const std::string key = resource_key(op.name);

  // verify that the resource entry exists, so we can return ENOENT otherwise.
  // remove_key() alone would return success either way
  bufferlist readbl; // unused
  // 先探测存在性，单独删键无法区分原先不存在的资源。
  int ret = cls_cxx_map_get_val(hctx, key, &readbl);
  // 保留缺键错误，重复删除不会再次减计数。
  if (ret < 0) {
    return ret;
  }

  // remove the resource entry
  // 确认存在后再将删键加入当前对象操作。
  ret = cls_cxx_map_remove_key(hctx, key);
  // 删除失败就停止，不改头部计数。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to remove account resource: %d", ret);
    return ret;
  }

  // update resource count in the account header
  cls_user_account_header header;
  // 在同一操作内读取需要递减的账户头。
  ret = read_header(hctx, &header);
  // 读头错误向外传播，此前的删键仍属于本次事务。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to read account header ret=%d", ret);
    return ret;
  }
  // 计数为零时保持零，避免无符号减法回绕。
  if (header.count) { // guard underflow
    header.count--;
  }

  bufferlist headerbl;
  // 即使原计数为零也会重新编码账户头。
  encode(header, headerbl);
  // 以写头结果结束资源删除。
  return cls_cxx_map_write_header(hctx, &headerbl);
} // cls_account_resource_rm

// 先按名称取一页，再按值中的路径前缀筛选资源。
static int cls_account_resource_list(cls_method_context_t hctx,
                                     bufferlist *in, bufferlist *out)
{
  cls_user_account_resource_list_op op;
  try {
    auto p = in->cbegin();
    // 解出续读键、路径前缀和扫描上限，非法输入返回参数错误。
    decode(op, p);
  } catch (const ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s failed to decode op", __func__);
    return -EINVAL;
  }
  CLS_LOG(20, "listing account resources from marker=%s path_prefix=%s max_entries=%d",
          op.marker.c_str(), op.path_prefix.c_str(), (int)op.max_entries);

  // 路径不在键中，取页时不能把它当作键前缀。
  const std::string prefix; // empty
  // 一页最多扫描一千条，匹配结果可能远少于此数。
  const uint32_t max_entries = std::min(op.max_entries, 1000u);
  std::map<std::string, bufferlist> entries;
  bool truncated = false;

  // 从上一页末键之后取值，截断状态反映过滤前的扫描进度。
  int rc = cls_cxx_map_get_vals(hctx, op.marker, prefix, max_entries,
                                &entries, &truncated);
  // 底层读失败时不返回空页冒充结束。
  if (rc < 0) {
    return rc;
  }

  cls_user_account_resource_list_ret ret;

  // copy matching decoded omap values into a vector
  // 按小写名称键的顺序遍历候选资源。
  for (auto& [key, bl] : entries) {
    // decode as cls_user_account_resource
    cls_user_account_resource entry;
    try {
      auto p = bl.cbegin();
      // 先还原通用记录才能判断路径是否匹配。
      decode(entry, p);
    } catch (const ceph::buffer::error& e) {
      CLS_LOG(1, "ERROR: %s failed to decode resource entry at key=%s",
              __func__, key.c_str());
      // 即使尚未判断路径，损坏记录也会使整页失败。
      return -EIO;
    }

    // filter entries by path prefix
    // 路径按原字符串匹配，空前缀接受全部资源。
    if (entry.path.starts_with(op.path_prefix)) {
      CLS_LOG(20, "included resource path=%s name=%s",
              entry.path.c_str(), entry.name.c_str());
      // 将匹配项移入响应，保留资源名原有大小写。
      ret.entries.push_back(std::move(entry));
    }
  }

  // 一页全部被过滤掉也可能还有下一页。
  ret.truncated = truncated;
  // 只要扫描到键就返回末键，末页也可能带有非空游标。
  if (!entries.empty()) {
    // 使用最后扫描的键，避免重复扫描被过滤的尾部记录。
    ret.marker = entries.rbegin()->first;
  }
  CLS_LOG(20, "entries=%d next_marker=%s truncated=%d",
          (int)ret.entries.size(), ret.marker.c_str(), (int)ret.truncated);

  // 同时返回匹配项和底层扫描进度。
  encode(ret, *out);
  return 0;
} // cls_account_resource_list


// 加载对象类时将客户端使用的方法描述绑定到 C++ 入口。
CLS_INIT(user)
{
  CLS_LOG(0, "Loaded user class!");

  // 类句柄供注册器使用，后续句柄分别接收各方法的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_user_set_buckets_info;
  cls_method_handle_t h_user_complete_stats_sync;
  cls_method_handle_t h_user_remove_bucket;
  cls_method_handle_t h_user_list_buckets;
  cls_method_handle_t h_user_get_header;
  cls_method_handle_t h_user_reset_stats;
  cls_method_handle_t h_user_reset_stats2;

  using namespace cls::user;
  // 用与客户端一致的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);
  // 注册器按方法标签声明读写能力，OSD 执行时会核对实际访问。
  ClassRegistrar<ClassId> cls(h_class);

  // 绑定目录增改、同步完成和解绑三个读写入口。
  cls.register_cxx_method(method::set_buckets_info,      cls_user_set_buckets_info,    &h_user_set_buckets_info);
  cls.register_cxx_method(method::complete_stats_sync,   cls_user_complete_stats_sync, &h_user_complete_stats_sync);
  cls.register_cxx_method(method::remove_bucket,         cls_user_remove_bucket,       &h_user_remove_bucket);
  // 列桶和读取汇总都只访问当前对象。
  cls.register_cxx_method(method::list_buckets,          cls_user_list_buckets,        &h_user_list_buckets);
  cls.register_cxx_method(method::get_header,            cls_user_get_header,          &h_user_get_header);
  // 同时保留单次全量重算和跨请求分页重算两套协议。
  cls.register_cxx_method(method::reset_user_stats,      cls_user_reset_stats,         &h_user_reset_stats);
  cls.register_cxx_method(method::reset_user_stats2,     cls_user_reset_stats2,        &h_user_reset_stats2);

  // account
  // 账户索引的四个方法使用各自的注册句柄。
  cls_method_handle_t h_account_resource_add;
  cls_method_handle_t h_account_resource_get;
  cls_method_handle_t h_account_resource_rm;
  cls_method_handle_t h_account_resource_list;

  // 账户方法与桶目录共用类名，目标对象由调用方选择。
  cls.register_cxx_method(method::account_resource_add,  cls_account_resource_add,     &h_account_resource_add);
  cls.register_cxx_method(method::account_resource_get,  cls_account_resource_get,     &h_account_resource_get);
  cls.register_cxx_method(method::account_resource_rm,   cls_account_resource_rm,      &h_account_resource_rm);
  cls.register_cxx_method(method::account_resource_list, cls_account_resource_list,    &h_account_resource_list);
}
