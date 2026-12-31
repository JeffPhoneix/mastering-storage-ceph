// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include <cerrno>
#include <map>
#include <string>
#include <vector>
#include <utility>

#include <fmt/format.h>

#include <boost/algorithm/string.hpp>

#include "objclass/objclass.h"
#include "cls/rgw/cls_rgw_ops.h"
#include "cls/rgw/cls_rgw_const.h"
#include "common/config_values.h"
#include "common/strtol.h"
#include "common/escape.h"
#include "osd/osd_types.h"

#include <boost/lexical_cast.hpp>

using std::pair;
using std::list;
using std::map;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::make_timespan;
using ceph::real_clock;
using ceph::real_time;
using ceph::timespan;

// 声明 OSD 加载的 rgw 对象类版本，具体调用入口在文件末尾注册。
CLS_VER(1,0)
CLS_NAME(rgw)

// special logging for bucket index transaction instrumentation; if
// instrumenting, log at level 0 and include string "BITX" in log
// message to make entries easier to find
#define CLS_LOG_BITX(is_bitx, level, fmt, ...) \
  if (is_bitx) \
  { CLS_LOG(0, "BITX: " fmt, ##__VA_ARGS__); } \
  else { CLS_LOG(level, fmt, ##__VA_ARGS__); }

// No UTF-8 character can begin with 0x80, so this is a safe indicator
// of a special bucket-index entry for the first byte. Note: although
// it has no impact, the 2nd, 3rd, or 4th byte of a UTF-8 character
// may be 0x80.
// 合法 UTF-8 名称不会以续字节 0x80 开头，内部索引借此与对象名共用一个 OMAP。
constexpr unsigned char BI_PREFIX_CHAR = 0x80;

#define BI_BUCKET_OBJS_INDEX          0
#define BI_BUCKET_LOG_INDEX           1
#define BI_BUCKET_OBJ_INSTANCE_INDEX  2
#define BI_BUCKET_OLH_DATA_INDEX      3
#define BI_BUCKET_RESHARD_LOG_INDEX   4

#define BI_BUCKET_LAST_INDEX          5

// 下标对应上面的索引编号，前缀的字节序同时决定各段的扫描边界。
static std::string bucket_index_prefixes[] = { "", /* special handling for the objs list index */
					       "0_",     /* bucket log index */
					       "1000_",  /* obj instance index */
					       "1001_",  /* olh data index */
					       "2001_",   /* reshard log index */

					       /* this must be the last index */
					       "9999_",};

// this string is greater than all ascii plain entries and less than
// all special entries
// 从这个单字节键起可能遇到内部记录。
static const std::string BI_PREFIX_BEGIN = string(1, static_cast<char>(BI_PREFIX_CHAR));

// this string is greater than all special entries and less than all
// non-ascii plain entries
// 末尾哨兵用于跨过内部索引，后面仍可能有普通对象。
static const std::string BI_PREFIX_END = string(1, static_cast<char>(BI_PREFIX_CHAR)) +
    bucket_index_prefixes[BI_BUCKET_LAST_INDEX];

/* Returns whether parameter is not a key for a special entry. Empty
 * strings are considered plain also, so, for example, an empty marker
 * is also considered plain. TODO: check to make sure all callers are
 * using appropriately.
 */
// 空起点也要进入普通对象扫描，只有非空键才检查首字节。
static bool bi_is_plain_entry(const std::string& s) {
  return (s.empty() || static_cast<unsigned char>(s[0]) != BI_PREFIX_CHAR);
}

// 按物理键所在区间返回内部编号，未知保留前缀返回负值。
static int bi_entry_type(const string& s)
{
  if (bi_is_plain_entry(s)) {
    return BI_BUCKET_OBJS_INDEX;
  }

  // 普通对象已提前返回，从日志前缀开始逐段匹配。
  for (size_t i = 1;
       i < sizeof(bucket_index_prefixes) / sizeof(bucket_index_prefixes[0]);
       ++i) {
    const string& t = bucket_index_prefixes[i];

    // 跳过已识别的保留字节，后面的对象名或日志编号不参与匹配。
    if (s.compare(1, t.size(), t) == 0) {
      return i;
    }
  }

  return -EINVAL;
}

/**
 * return: Plain, Instance, OLH or Invalid
 */
// 调用方负责确认外层前缀，按其长度剥离后再识别原索引。
BIIndexType bi_type(const string& s, const string& prefix ="")
{
  int ret = bi_entry_type(s.substr(prefix.size()));
  // 未识别的保留键不能按普通目录项解码。
  if (ret < 0) {
    return BIIndexType::Invalid;
  // 普通索引的内部编号为零，在线上枚举中需显式转成 Plain。
  } else if (ret == 0) {
    return BIIndexType::Plain;
  }
  // 直接转换只适用于实例和逻辑头，误传桶日志键会把编号 1 解作 Plain。
  return (BIIndexType)ret;
}

// GC 时间键按秒和纳秒分别补零，便于在同一前缀内按到期时间扫描。
static void get_time_key(real_time& ut, string *key)
{
  char buf[32];
  ceph_timespec ts = ceph::real_clock::to_ceph_timespec(ut);
  snprintf(buf, 32, "%011llu.%09u", (unsigned long long)ts.tv_sec, (unsigned int)ts.tv_nsec);
  *key = buf;
}

// 用分片头版本、PG 最近的用户版本和已处理子操作数区分同轮日志。
static void get_index_ver_key(cls_method_context_t hctx, uint64_t index_ver, string *key)
{
  char buf[48];
  snprintf(buf, sizeof(buf), "%011llu.%llu.%d", (unsigned long long)index_ver,
           (unsigned long long)cls_current_version(hctx),
           cls_current_subop_num(hctx));
  *key = buf;
}

// 重分片增量独占一段键空间，便于单独枚举和清理。
static void bi_reshard_log_prefix(string& key)
{
  key = BI_PREFIX_CHAR;
  key.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX]);
}

// 0x802001_idx
// 以原物理键作后缀，同一索引的后续修改覆盖先前记录。
static void bi_reshard_log_key(cls_method_context_t hctx, string& key, const string& idx)
{
  bi_reshard_log_prefix(key);
  key.append(idx);
}

// 将索引最终值或删除信息封装成可由重分片端回放的记录。
static int reshard_log_index_operation(cls_method_context_t hctx, const string& idx,
                                       const cls_rgw_obj_key& key, bufferlist* log_bl)
{
  string reshard_log_idx;
  bi_reshard_log_key(hctx, reshard_log_idx, idx);

  rgw_cls_bi_entry reshard_log_entry;
  // 调用方传入有效缓冲区，长度为零才表示删除，空指针不能代替它。
  if (log_bl && log_bl->length() == 0) {
    reshard_log_entry.type = BIIndexType::ReshardDeleted;
    rgw_bucket_deleted_entry delete_entry;
    // 墓碑保留对象名和实例供迁移方选择目标分片，实际删除仍用原物理键。
    delete_entry.key = key;
    encode(delete_entry, reshard_log_entry.data);
  } else {
    // 普通更新保留原编码，读取时再从键推断类型。
    reshard_log_entry.data = *log_bl;
  }
  // 内层保留不带日志前缀的目标键。
  reshard_log_entry.idx = idx;
  bufferlist bl;
  encode(reshard_log_entry, bl);
  // 通过当前 OSD 操作上下文追加 OMAP 写，返回值只反映此步执行结果。
  return cls_cxx_map_set_val(hctx, reshard_log_idx, &bl);
}

// 桶同步日志使用独立前缀，避免和按目标键覆盖的重分片记录混读。
static void bi_log_prefix(string& key)
{
  key = BI_PREFIX_CHAR;
  key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
}

// 对外游标只含编号，实际查表键还需拼上同步日志前缀。
static void bi_log_index_key(cls_method_context_t hctx, string& key, string& id, uint64_t index_ver)
{
  bi_log_prefix(key);
  get_index_ver_key(hctx, index_ver, &id);
  key.append(id);
}

// 把一次索引变更及其同步上下文写入分片的操作日志。
static int log_index_operation(cls_method_context_t hctx, const cls_rgw_obj_key& obj_key,
                               RGWModifyOp op, const string& tag, real_time timestamp,
                               const rgw_bucket_entry_ver& ver, RGWPendingState state, uint64_t index_ver,
                               string& max_marker, uint16_t bilog_flags, string *owner, string *owner_display_name, rgw_zone_set *zones_trace)
{
  bufferlist bl;

  rgw_bi_log_entry entry;

  // 名称和实例共同标识版本，时间戳采用调用方提供的事件时间。
  entry.object = obj_key.name;
  entry.instance = obj_key.instance;
  entry.timestamp = timestamp;
  entry.op = op;
  // 对象版本供消费方判断新旧，状态和分片版本分别描述操作阶段与索引进度。
  entry.ver = ver;
  entry.state = state;
  entry.index_ver = index_ver;
  // 标签关联同一请求，标志位保留版本化等同步语义。
  entry.tag = tag;
  entry.bilog_flags = bilog_flags;
  // 仅在调用方提供时携带所有者信息，显示名可单独缺省。
  if (owner) {
    entry.owner = *owner;
  }
  if (owner_display_name) {
    entry.owner_display_name = *owner_display_name;
  }
  // 访问过的区域集合移交给日志项，调用后不能假定原集合仍有内容。
  if (zones_trace) {
    entry.zones_trace = std::move(*zones_trace);
  }

  string key;
  // 同一编号既写入记录，也作为其 OMAP 键的后缀。
  bi_log_index_key(hctx, key, entry.id, index_ver);

  encode(entry, bl);

  // 只推进内存中的最大游标，调用方还要检查写入结果并保存分片头。
  if (entry.id > max_marker)
    max_marker = entry.id;

  // 日志值与索引修改复用同一个方法上下文。
  return cls_cxx_map_set_val(hctx, key, &bl);
}

/*
 * Read list of objects, skipping objects in the "ugly namespace". The
 * "ugly namespace" entries begin with BI_PREFIX_CHAR (0x80). Valid
 * UTF-8 object names can *both* preceed and follow the "ugly
 * namespace".
 */
// 按排他起点和名称前缀取一页普通键，必要时跨过内部索引补读一次。
static int get_obj_vals(cls_method_context_t hctx,
			const std::string& start,
			const std::string& filter_prefix,
                        int num_entries,
			std::map<std::string, bufferlist> *pkeys,
			bool *pmore)
{
  // 底层返回的更多标志描述原始键范围，过滤后本页可能不足额。
  int ret = cls_cxx_map_get_vals(hctx, start, filter_prefix,
				 num_entries, pkeys, pmore);
  if (ret < 0) {
    return ret;
  }

  // 空页没有可用于判定范围的首尾键。
  if (pkeys->empty()) {
    return 0;
  }

  auto last_element = pkeys->crbegin();
  // 有序结果的最大键仍在保留段之前，整批可直接使用。
  if (static_cast<unsigned char>(last_element->first[0]) < BI_PREFIX_CHAR) {
    /* if the first character of the last entry is less than the
     * prefix then all entries must preceed the "ugly namespace" and
     * we're done
     */
    return 0;
  }

  auto first_element = pkeys->cbegin();
  // 最小键已越过保留段时也无需过滤。
  if (static_cast<unsigned char>(first_element->first[0]) > BI_PREFIX_CHAR) {
    /* if the first character of the first entry is after the "ugly
     * namespace" then all entries must follow the "ugly namespace"
     * then all entries do and we're done
     */
    return 0;
  }

  /* at this point we know we have entries that could precede the
   * "ugly namespace", be in the "ugly namespace", and follow the
   * "ugly namespace", so let's rebuild the list, only keeping entries
   * outside the "ugly namespace"
   */

  auto comp = [](const pair<std::string, bufferlist>& l, const std::string &r) {
		return l.first < r;
	      };
  // 用下一个首字节构造半开区间的右边界。
  std::string new_start = {static_cast<char>(BI_PREFIX_CHAR + 1)};

  // 删除所有以 0x80 开头的记录，保留两侧的合法名称。
  auto lower = pkeys->lower_bound(string{static_cast<char>(BI_PREFIX_CHAR)});
  auto upper = std::lower_bound(lower, pkeys->end(), new_start, comp);
  pkeys->erase(lower, upper);

  // 已满页或后端已穷尽时无需再请求。
  if (num_entries == (int)pkeys->size() || !(*pmore)) {
    return 0;
  }

  // 若首批已经读到保留段之后，从已保留的最后一个键继续以免重复。
  if (pkeys->size() && new_start < pkeys->crbegin()->first) {
    new_start = pkeys->rbegin()->first;
  }

  std::map<std::string, bufferlist> new_keys;

  /* now get some more keys */
  // 沿用原过滤前缀，仅补缺额并以本次读取刷新后续页标志。
  ret = cls_cxx_map_get_vals(hctx, new_start, filter_prefix,
			     num_entries - pkeys->size(), &new_keys, pmore);
  if (ret < 0) {
    return ret;
  }

  // 合并补读结果，让调用方仍按物理键顺序遍历。
  pkeys->insert(std::make_move_iterator(new_keys.begin()),
                std::make_move_iterator(new_keys.end()));

  return 0;
}

/*
 * get a monotonically decreasing string representation.
 * For num = x, num = y, where x > y, str(x) < str(y)
 * Another property is that string size starts short and grows as num increases
 */
// 按数值区间选递减的首位，再用区间上界减去版本号并补零。
static void decreasing_str(uint64_t num, string *str)
{
  // This buffer must be big enough to hold the string representation of
  // the largest unsigned 64-bit integer value (+ 1 more char).
  char buf[32];
  // 小版本使用短后缀，跨区间时由首位保证较新的版本排在前面。
  if (num < 0x10) { /* 16 */
    snprintf(buf, sizeof(buf), "9%02" PRIu64, 0xF - num);
  } else if (num < 0x100) { /* 256 */
    snprintf(buf, sizeof(buf), "8%03" PRIu64, 0xFF - num);
  } else if (num < 0x1000) /* 4096 */ {
    snprintf(buf, sizeof(buf), "7%04" PRIu64, 0xFFF - num);
  } else if (num < 0x10000) /* 65536 */ {
    snprintf(buf, sizeof(buf), "6%05" PRIu64, 0xFFFF - num);
  } else if (num < 0x100000000) /* 4G */ {
    snprintf(buf, sizeof(buf), "5%010" PRIu64, 0xFFFFFFFF - num);
  } else if (num < 0x10000000000) /* 1T */ {
    snprintf(buf, sizeof(buf), "4%015" PRIu64, 0xFFFFFFFFFF - num);
  } else if (num < 0x1000000000000) /* 281T */ {
    snprintf(buf, sizeof(buf), "3%018" PRIu64, 0xFFFFFFFFFFFF - num);
  } else {
    // 最大区间使用无符号上限计算差值，覆盖完整的 64 位范围。
    snprintf(buf, sizeof(buf), "2%020" PRIu64,  std::numeric_limits<uint64_t>::max() - num);
  }

  *str = buf;
}

/*
 * We hold two different indexes for objects. The first one holds the
 * list of objects in the order that we want them to be listed. The
 * second one only holds the objects instances (for versioned
 * objects), and they're not arranged in any particular order. When
 * listing objects we'll use the first index, when doing operations on
 * the objects themselves we'll use the second index. Note that
 * regular objects only map to the first index anyway
 */

// 枚举键按对象名分组，同名版本按版本纪元从新到旧排列。
static void get_list_index_key(rgw_bucket_dir_entry& entry, string *index_key)
{
  *index_key = entry.key.name;

  string ver_str;
  // 使用目录项保存的排序纪元，不能从实例字符串推断先后。
  decreasing_str(entry.versioned_epoch, &ver_str);
  string instance_delim("\0i", 2);
  string ver_delim("\0v", 2);

  // 分隔符包含零字节，末尾实例用于区分排序纪元相同的记录。
  index_key->append(ver_delim);
  index_key->append(ver_str);
  index_key->append(instance_delim);
  index_key->append(entry.key.instance);
}

// Format an omap key for an object name that sorts after all versioned keys
// generated by get_list_index_key().
// 在名称后追加比零字节大的边界，一次跳过该名称的版本列表。
static std::string cls_rgw_after_versions(const std::string& key)
{
  // assert: ! key.empty()
  return key + '\1'; // suffix "\1" sorts after suffixes like "\0v123\0iabc"
}

// 实例索引按名称和实例直接寻址，不随版本排序纪元改变。
static void encode_obj_versioned_data_key(const cls_rgw_obj_key& key,
					  std::string* index_key,
					  bool append_delete_marker_suffix = false)
{
  static const std::string delim("\0i", 2);
  static const std::string dm("\0d", 2);

  *index_key = BI_PREFIX_CHAR;
  index_key->append(bucket_index_prefixes[BI_BUCKET_OBJ_INSTANCE_INDEX]);
  index_key->append(key.name);
  index_key->append(delim);
  index_key->append(key.instance);
  // 空实例的删除标记可另加后缀，与同名空实例数据分开。
  if (append_delete_marker_suffix) {
    index_key->append(dm);
  }
}

// 未指定实例时先查名称键，遇到版本占位项后再由读路径转向实例区。
static void encode_obj_index_key(const cls_rgw_obj_key& key, string *index_key)
{
  // NB -- something doesn't seem right; if there's no instance then
  // we just get the plain name, but if there is an instance we get
  // the BI_PREFIX_CHAR and the instance code and so forth....
  if (key.instance.empty()) {
    *index_key = key.name;
  } else {
    encode_obj_versioned_data_key(key, index_key);
  }
}

// 同名版本共享一个逻辑头，键中不拼接实例。
static void encode_olh_data_key(const cls_rgw_obj_key& key, string *index_key)
{
  *index_key = BI_PREFIX_CHAR;
  index_key->append(bucket_index_prefixes[BI_BUCKET_OLH_DATA_INDEX]);
  index_key->append(key.name);
}

// 读取指定物理键并按调用方选择的条目类型解码。
template <class T>
static int read_index_entry(cls_method_context_t hctx, string& name, T *entry);

// 将外部版本游标还原成可用于排他扫描的排序键。
static int encode_list_index_key(cls_method_context_t hctx, const cls_rgw_obj_key& key, string *index_key)
{
  // 未给版本时直接用名称定位，和显式指定空版本的语义不同。
  if (key.instance.empty()) {
    *index_key = key.name;
    return 0;
  }

  string obj_index_key;
  cls_rgw_obj_key tmp_key(key);
  // 外部字符串 null 在实例区以空串表示。
  if (tmp_key.instance == "null") {
    tmp_key.instance.clear();
  }
  encode_obj_versioned_data_key(tmp_key, &obj_index_key);

  rgw_bucket_dir_entry entry;

  // 需要先读实例记录才能取得生成排序键所需的纪元。
  int ret = read_index_entry(hctx, obj_index_key, &entry);
  // 空版本数据不存在时再尝试独立的删除标记键。
  if (ret == -ENOENT && tmp_key.instance.empty()) {
    /* a null delete marker has its own instance key */
    encode_obj_versioned_data_key(tmp_key, &obj_index_key, true);
    ret = read_index_entry(hctx, obj_index_key, &entry);
  }
  // 游标引用的版本已经消失时，从该名称的所有版本之后继续。
  if (ret == -ENOENT) {
   /* couldn't find the entry, set key value after the current object */
    char buf[2] = { 0x1, 0 };
    string s(buf);
    *index_key  = key.name + s;
    return 0;
  }
  // 其他读取错误不能当作游标已删除。
  if (ret < 0) {
    CLS_LOG(1, "ERROR: encode_list_index_key(): cls_cxx_map_get_val returned %d", ret);
    return ret;
  }

  // 用实际目录项重建与写入时一致的排序键。
  get_list_index_key(entry, index_key);

  return 0;
}

// 按内嵌零字节拆分名称及带类型标识的版本字段。
static void split_key(const string& key, list<string>& vals)
{
  size_t pos = 0;
  const char *p = key.c_str();
  // 每轮连同分隔符一起越过，仍按原字符串总长度判断结束。
  while (pos < key.size()) {
    size_t len = strlen(p);
    vals.push_back(p);
    pos += len + 1;
    p += len + 1;
  }
}

static std::string escape_str(const std::string& s)
{
  int len = escape_json_attr_len(s.c_str(), s.size());
  std::string escaped(len, 0);
  escape_json_attr(s.c_str(), s.size(), escaped.data());
  return escaped;
}

/*
 * list index key structure:
 *
 * <obj name>\0[v<ver>\0i<instance id>]
 */
// 还原枚举键中的名称、实例和排序数字部分。
static int decode_list_index_key(const string& index_key, cls_rgw_obj_key *key, uint64_t *ver)
{
  size_t len = strlen(index_key.c_str());

  // 先清空版本输出，以免普通键继承上次解码的实例。
  key->instance.clear();
  *ver = 0;

  // 首个字符串已占满整个键时没有附加字段。
  if (len == index_key.size()) {
    key->name = index_key;
    return 0;
  }

  list<string> vals;
  // 复合键必须至少有名称和一个附加字段。
  split_key(index_key, vals);

  if (vals.empty()) {
    CLS_LOG(0, "ERROR: %s: bad index_key (%s): split_key() returned empty vals", __func__, escape_str(index_key).c_str());
    return -EIO;
  }

  auto iter = vals.begin();
  key->name = *iter;
  ++iter;

  // 孤立的名称分隔符视为损坏的索引。
  if (iter == vals.end()) {
    CLS_LOG(0, "ERROR: %s: bad index_key (%s): no vals", __func__, escape_str(index_key).c_str());
    return -EIO;
  }

  // 按字段首字节区分实例和版本，其他标识不会进入这两个分支。
  for (; iter != vals.end(); ++iter) {
    string& val = *iter;
    if (val[0] == 'i') {
      key->instance = val.substr(1);
    } else if (val[0] == 'v') {
      // what we are dealing here with is the string representation of the versioned epoch (as converted to by
      // decreasing_str() func); the first char is always 'v' to indicate that it is the versioned epoch; the
      // second char is a digit in [9-2] range that is used to separate value ranges - in order to make
      // string representation sort in the opposite direction and to decrease string length - to speed up
      // the lexicographical comparison; hence +2 (1 for the value indicator and one for the range prefix);
      string err;
      // 跳过版本标识和区间首位，只解析十进制差值，不能据此直接得到原纪元。
      if (val.size() > 2) {
        const char *s = val.c_str() + 2;
        *ver = strict_strtoull(s, 10, &err);
        // 非法数字或缺少数字都作为索引格式错误返回。
        if (!err.empty()) {
          CLS_LOG(0, "ERROR: %s: bad index_key (%s): could not parse val (v=%s)", __func__, escape_str(index_key).c_str(), s);
          return -EIO;
        }
      } else {
        CLS_LOG(0, "ERROR: %s: bad index_key (%s): empty val", __func__, escape_str(index_key).c_str());
        return -EIO;
      }
    }
  }

  return 0;
}

// 读取分片共享的统计、版本、同步及重分片状态。
static int read_bucket_header(cls_method_context_t hctx,
			      rgw_bucket_dir_header *header)
{
  bufferlist bl;
  int rc = cls_cxx_map_read_header(hctx, &bl);
  // 读取失败原样返回，只有成功读到空头才使用默认值。
  if (rc < 0)
    return rc;

  if (bl.length() == 0) {
      *header = rgw_bucket_dir_header();
      return 0;
  }
  auto iter = bl.cbegin();
  try {
    // 已有头解码失败返回存储错误，避免用默认统计覆盖损坏内容。
    decode(*header, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: read_bucket_header(): failed to decode header\n");
    return -EIO;
  }

  return 0;
}

// 在单个分片上列出目录项，并把分片头和续读位置一起编码返回。
int rgw_bucket_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  // maximum number of calls to get_obj_vals we'll try; compromise
  // between wanting to return the requested # of entries, but not
  // wanting to slow down this op with too many omap reads
  // 首次扫描也占一轮，最多调用八次 get_obj_vals，避免在不可见版本上无限补读。
  constexpr int max_attempts = 8;

  auto iter = in->cbegin();

  rgw_cls_list_op op;
  try {
    // 请求格式错误在访问索引前返回参数错误。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  CLS_LOG(10, "entered %s start=%s count=%u prefix=%s delim=%s versioned=%d",
          __func__, op.start_obj.to_string().c_str(), op.num_entries,
          op.filter_prefix.c_str(), op.delimiter.c_str(), (int)op.list_versions);

  rgw_cls_list_ret ret;
  // 结果映射直接属于响应，普通项和公共前缀共用页容量。
  rgw_bucket_dir& new_dir = ret.dir;
  auto& name_entry_map = new_dir.m; // map of keys to entries

  // 即使只查询统计也要先取得分片头。
  int rc = read_bucket_header(hctx, &new_dir.header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // some calls just want the header and request 0 entries
  // 零容量请求只返回头且不提示续读。
  if (op.num_entries <= 0) {
    ret.is_truncated = false;
    encode(ret, *out);
    return 0;
  }

  // key that we can start listing at, one of a) sent in by caller, b)
  // last item visited, or c) when delimiter present, a key that will
  // move past the subdirectory
  std::string start_after_omap_key;
  // 此处未检查转换返回值，后续扫描直接使用输出字符串。
  encode_list_index_key(hctx, op.start_obj, &start_after_omap_key);

  // this is set whenever start_after_omap_key is set to keep them in
  // sync since this will be the returned marker when a marker is
  // returned
  // 对外游标保留对象和实例，和底层二进制排序键分开推进。
  cls_rgw_obj_key start_after_entry_key;

  // last key stored in result, so if we have to call get_obj_vals
  // multiple times, we do not add the overlap to result
  // 记住已输出的键，避免补读边界重复计入。
  std::string prev_omap_key;

  // last prefix_key stored in result, so we can skip over entries
  // with the same prefix_key
  // 同一公共前缀下多个对象只占一个返回位置。
  std::string prev_prefix_omap_key;

  bool done = false;   // whether we need to keep calling get_obj_vals
  bool more = true;    // output parameter of get_obj_vals
  bool has_delimiter = !op.delimiter.empty();

  // 起点已是过滤范围内的公共前缀时，越过整个子目录。
  if (has_delimiter &&
      start_after_omap_key > op.filter_prefix &&
      boost::algorithm::ends_with(start_after_omap_key, op.delimiter)) {
    // advance past all subdirectory entries if we start after a
    // subdirectory
    start_after_omap_key = cls_rgw_after_delim(start_after_omap_key);
  }

  // 仍有原始记录且结果未满时才继续补读，空批也会结束循环。
  for (int attempt = 0;
       attempt < max_attempts &&
	 more &&
	 !done &&
	 name_entry_map.size() < op.num_entries;
       ++attempt) {
    std::map<std::string, bufferlist> keys;

    // note: get_obj_vals skips past the "ugly namespace" (i.e.,
    // entries that start with the BI_PREFIX_CHAR), so no need to
    // check for such entries
    // 按剩余容量读取，内部索引由下层剔除。
    rc = get_obj_vals(hctx, start_after_omap_key, op.filter_prefix,
		      op.num_entries - name_entry_map.size(),
		      &keys, &more);
    if (rc < 0) {
      return rc;
    }
    CLS_LOG(20, "%s: on attempt %d get_obj_vls returned %ld entries, more=%d",
	    __func__, attempt, keys.size(), more);

    done = keys.empty();

    // 逐项解码后再判断版本可见性和目录折叠。
    for (auto kiter = keys.cbegin(); kiter != keys.cend(); ++kiter) {
      rgw_bucket_dir_entry entry;
      try {
	const bufferlist& entrybl = kiter->second;
	auto eiter = entrybl.cbegin();
        decode(entry, eiter);
      // 值无法解码会终止整页，和下面跳过坏键的策略不同。
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR: %s: failed to decode entry, key=%s",
		__func__, kiter->first.c_str());
        return -EINVAL;
      }

      // 过滤前先推进两个游标，整页不可见时也能把进度交还调用方。
      start_after_omap_key = kiter->first;
      start_after_entry_key = entry.key;
      CLS_LOG(20, "%s: working on key=%s len=%zu",
	      __func__, kiter->first.c_str(), kiter->first.size());

      cls_rgw_obj_key key;
      uint64_t ver;
      // 从排序键提取对象名，坏键跳过但保留扫描进度。
      int ret = decode_list_index_key(kiter->first, &key, &ver);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: %s: failed to decode list index key (%s)",
		__func__, escape_str(kiter->first).c_str());
        continue;
      }

      // 版本占位项只负责引导点查，不作为对象返回。
      if (!entry.is_valid()) {
        CLS_LOG(20, "%s: entry %s[%s] is not valid",
		__func__, key.name.c_str(), key.instance.c_str());
        continue;
      }

      // filter out noncurrent versions, delete markers, and initial marker
      // 普通列表跳过非当前版本、删除标记以及起点同名对象的剩余版本。
      if (!op.list_versions &&
	  (!entry.is_visible() || op.start_obj.name == key.name)) {
        CLS_LOG(20, "%s: entry %s[%s] is not visible",
		__func__, key.name.c_str(), key.instance.c_str());

        // advance past any versioned entries for this name
        // 同步推进下一批起点和本批迭代器，避免逐条扫描旧版本。
        start_after_omap_key = cls_rgw_after_versions(key.name);
        start_after_entry_key.set(start_after_omap_key);

        // 回退一步抵消循环末尾的自增，让下一轮恰好处理边界键。
        kiter = keys.lower_bound(start_after_omap_key);
        --kiter;
        continue;
      }

      if (has_delimiter) {
        // 仅在指定前缀之后查找分隔符，保留查询路径本身。
        int delim_pos = key.name.find(op.delimiter, op.filter_prefix.size());

        if (delim_pos >= 0) {
	  /* extract key with trailing delimiter */
          string prefix_key =
	    key.name.substr(0, delim_pos + op.delimiter.length());

	  // 已返回过的子目录无需重复构造代理项。
	  if (prefix_key == prev_prefix_omap_key) {
	    continue; // we've already added this;
	  } else {
	    prev_prefix_omap_key = prefix_key;
	  }

	  // 公共前缀也消耗一个名额，标志位供上层识别目录。
	  if (name_entry_map.size() < op.num_entries) {
	    rgw_bucket_dir_entry proxy_entry;
	    cls_rgw_obj_key proxy_key(prefix_key);
	    proxy_entry.key = cls_rgw_obj_key(proxy_key);
	    proxy_entry.flags = rgw_bucket_dir_entry::FLAG_COMMON_PREFIX;
	    name_entry_map[prefix_key] = proxy_entry;

	    CLS_LOG(20, "%s: got common prefix entry %s[%s] num entries=%lu",
		    __func__, proxy_key.name.c_str(), proxy_key.instance.c_str(),
		    name_entry_map.size());
	  }

	  // make sure that if this is the last item added to the
	  // result from this call to get_obj_vals, the next call will
	  // skip past rest of "subdirectory"
	  // 把续读边界移到该子目录之后，即使下轮跨页也跳过其余后代。
	  start_after_omap_key = cls_rgw_after_delim(prefix_key);
	  start_after_entry_key.set(start_after_omap_key);

	  // advance past this subdirectory, but then back up one,
	  // so the loop increment will put us in the right place
	  // 本批中同一子目录下的键也一并略过。
	  kiter = keys.lower_bound(start_after_omap_key);
	  --kiter;

          continue;
        }

	// no delimiter after prefix found, so this is a "top-level"
	// item and we can just fall through
      }

      // 普通记录按完整物理键去重，保留同名的不同版本。
      if (name_entry_map.size() < op.num_entries &&
	  kiter->first != prev_omap_key) {
        name_entry_map[kiter->first] = entry;
	prev_omap_key = kiter->first;
	CLS_LOG(20, "%s: got object entry %s[%s] num entries=%d",
		__func__, key.name.c_str(), key.instance.c_str(),
		int(name_entry_map.size()));
      }
    } // for (auto kiter...
  } // for (int attempt...

  // 只有后端仍有记录且本轮未遇空批时才交付续读游标。
  ret.is_truncated = more && !done;
  if (ret.is_truncated) {
    ret.marker = start_after_entry_key;
  }
  CLS_LOG(20, "%s: normal exit returning %ld entries, is_truncated=%d",
	  __func__, ret.dir.m.size(), ret.is_truncated);
  // 先编码游标，客户端的 ClsBucketIndexOpCtx 收到下方重试码时仍会尝试解码。
  encode(ret, *out);

  // 空页仍截断时，无序列表用新游标重试同一分片，游标未变则返回 -EIO。
  if (ret.is_truncated && name_entry_map.size() == 0) {
    CLS_LOG(5, "%s: returning value RGWBIAdvanceAndRetryError", __func__);
    return RGWBIAdvanceAndRetryError;
  } else {
    return 0;
  }
} // rgw_bucket_list

// 每次回写分片头先递增版本，随后将整个头编码到 OMAP。
static int write_bucket_header(cls_method_context_t hctx, rgw_bucket_dir_header *header)
{
  header->ver++;

  bufferlist header_bl;
  encode(*header, header_bl);
  // 经典 OSD 把写头操作加入当前对象事务，方法返回成功时仍需等待事务提交。
  return cls_cxx_map_write_header(hctx, &header_bl);
}

// 统一写入目录项或逻辑头，并在记录阶段同步保存重分片增量。
template <class T>
static int write_entry(cls_method_context_t hctx, T& entry, const string& key,
                       rgw_bucket_dir_header& header, bool count_entry = true)
{
  bufferlist bl;
  encode(entry, bl);
  // 主键写失败就停止，不为未完成的写生成增量。
  int ret = cls_cxx_map_set_val(hctx, key, &bl);
  if (ret < 0) {
    return ret;
  }
  // 只有记录阶段双写，同一物理键反复覆盖也会逐次计数。
  if (header.resharding_in_logrecord()) {
    ret = reshard_log_index_operation(hctx, key, entry.key, &bl);
    // 此处未按 count_entry 分支，计数随调用方后续写头才保存。
    header.reshardlog_entries++;
  }
  return ret;
}

// 删除原键后按需记录墓碑，让新分片能重放删除。
static int remove_entry(cls_method_context_t hctx, const string& idx,
                        const cls_rgw_obj_key& key,
                        rgw_bucket_dir_header& header)
{
  int ret = cls_cxx_map_remove_key(hctx, idx);
  // 原键删除失败时不再追加删除记录。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: cls_cxx_map_remove_key() idx=%s ret=%d", idx.c_str(), ret);
    return ret;
  }
  // 记录阶段用空缓冲区触发墓碑编码并返回增量写入状态。
  if (header.resharding_in_logrecord()) {
    header.reshardlog_entries++;
    bufferlist empty;
    return reshard_log_index_operation(hctx, idx, key, &empty);
  }
  return 0;
}

// 对指定类别覆盖统计或应用增减量，其他类别沿用原值。
int rgw_bucket_update_stats(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bucket_update_stats_op op;
  auto iter = in->cbegin();
  try {
    // 无法解码统计请求时不接触分片头。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 先取得现有分类统计，供同一轮增减共享。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // 按类别依次合并，缺失类别由映射创建。
  for (auto& s : op.stats) {
    auto& dest = header.stats[s.first];
    // 绝对模式替换整个类别，增量模式分别累计计费字节、取整字节、条数和实际字节。
    if (op.absolute) {
      dest = s.second;
    } else {
      dest.total_size += s.second.total_size;
      dest.total_size_rounded += s.second.total_size_rounded;
      dest.num_entries += s.second.num_entries;
      dest.actual_size += s.second.actual_size;
    }
  }

  // 扣减在增加后进行，同一类别可以同时出现在两组中。
  for (auto& s : op.dec_stats) {
    auto& dest = header.stats[s.first];
    // 绝对模式不接受扣减，此时内存中的改动还未写回。
    if (op.absolute) {
      CLS_LOG(0, "ERROR: %s: there can not be decribed stats when setting absolutly", __func__);
      return -EINVAL;
    } else {
      dest.total_size -= s.second.total_size;
      dest.total_size_rounded -= s.second.total_size_rounded;
      dest.num_entries -= s.second.num_entries;
      dest.actual_size -= s.second.actual_size;
    }
  }

  // 所有类别处理完毕后统一更新分片头版本。
  return write_bucket_header(hctx, &header);
}

// 初始化只检查分片头是否为空，不扫描已有的 OMAP 键。
int rgw_bucket_init_index(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  bufferlist header_bl;
  // 直接读取原始头以区分空值和已有编码。
  int rc = cls_cxx_map_read_header(hctx, &header_bl);
  if (rc < 0) {
    switch (rc) {
    // 缺少头或对象允许继续初始化，其他读取错误原样返回。
    case -ENODATA:
    case -ENOENT:
      break;
    default:
      return rc;
    }
  }

  // 即使已有头只含默认统计也拒绝覆盖。
  if (header_bl.length() != 0) {
    CLS_LOG(1, "ERROR: index already initialized\n");
    return -EINVAL;
  }

  rgw_bucket_dir dir;

  // 通过统一写头路径生成首个版本。
  return write_bucket_header(hctx, &dir.header);
}

// 设置本分片待完成标签的超时秒数，供后续修复判断。
int rgw_bucket_set_tag_timeout(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_tag_timeout_op op;
  auto iter = in->cbegin();
  // 超时配置解码失败时保持原值。
  try {
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_bucket_set_tag_timeout(): failed to decode request\n");
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 修改前保留头中已有的统计与日志进度。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_set_tag_timeout(): failed to read header\n");
    return rc;
  }

  // 零值留给清理路径按默认超时解释。
  header.tag_timeout = op.tag_timeout;

  return write_bucket_header(hctx, &header);
}

// 返回实际命中的物理键，供完成操作原位改写或删除。
static int read_key_entry(cls_method_context_t hctx, const cls_rgw_obj_key& key,
			  string *idx, rgw_bucket_dir_entry *entry,
                          bool special_delete_marker_name = false);

static std::string modify_op_str(RGWModifyOp op) {
  return std::string(to_string(op));
}

static std::string modify_op_str(uint8_t op) {
  return modify_op_str((RGWModifyOp) op);
}

// 仅在增量记录期间为保存日志计数额外写头。
static int write_header_while_logrecord(cls_method_context_t hctx,
                                        rgw_bucket_dir_header& header) {
  if (header.resharding_in_logrecord())
    return write_bucket_header(hctx, &header);
  return 0;
}

// 根据分片状态及增量积压决定是否允许继续修改索引。
static int guard_bucket_resharding(cls_method_context_t hctx,
                                   const rgw_bucket_dir_header& header,
                                   int error_code = -CLS_RGW_ERR_BUSY_RESHARDING)
{
  const ConfigValues& conf = cls_get_config_values(hctx);
  // 阈值采用当前 OSD 配置，比较的是头中累计的记录次数。
  const uint32_t reshardlog_threshold = conf.rgw_reshardlog_threshold;

  // 正在切换分片时直接阻止写入，记录阶段达到阈值才返回指定错误。
  if (header.resharding_in_progress() ||
      (header.resharding_in_logrecord() && header.reshardlog_entries >= reshardlog_threshold)) {
    CLS_LOG(4, "ERROR: writes are blocked while bucket is "
            "resharding, returning %d", error_code);
    return error_code;
  }

  return 0;
}

// 准备阶段只登记待完成操作，数据写入结果由后续完成请求决定。
int rgw_bucket_prepare_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  const ConfigValues& conf = cls_get_config_values(hctx);
  const object_info_t& oi = cls_get_object_info(hctx);

  // bucket index transaction instrumentation
  const bool bitx_inst =
    conf.rgw_bucket_index_transaction_instrumentation;

  CLS_LOG_BITX(bitx_inst, 10, "ENTERING %s for object oid=%s key=%s",
	       __func__, oi.soid.oid.name.c_str(), oi.soid.get_key().c_str());

  // decode request
  rgw_cls_obj_prepare_op op;
  auto iter = in->cbegin();
  try {
    // 从请求取出操作类型、目标键、定位信息和关联标签。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  // 空标签无法在完成阶段匹配待办项，直接拒绝。
  if (op.tag.empty()) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: tag is empty", __func__);
    return -EINVAL;
  }

  CLS_LOG_BITX(bitx_inst, 1,
	       "INFO: %s: request: op=%s name=%s tag=%s", __func__,
	       modify_op_str(op.op).c_str(), op.key.to_string().c_str(), op.tag.c_str());

  struct rgw_bucket_dir_header header;
  // 读取目标分片的当前状态，读失败不能继续登记。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // 在本方法内再次检查重分片限制，拒绝时尚未改动目录项。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  // get on-disk state
  std::string idx;

  rgw_bucket_dir_entry entry;
  // 读取实际实例和物理键，只有键缺失才可创建占位项。
  rc = read_key_entry(hctx, op.key, &idx, &entry);
  if (rc < 0 && rc != -ENOENT) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s could not read key entry, key=%s, rc=%d",
		 __func__, op.key.to_string().c_str(), rc);
    return rc;
  }

  bool noent = (rc == -ENOENT);

  rc = 0;

  // 新条目保留定位信息但标为不存在，此时不能增加对象统计。
  if (noent) { // no entry, initialize fields
    entry.key = op.key;
    entry.ver = rgw_bucket_entry_ver();
    entry.exists = false;
    entry.locator = op.locator;
  }

  // fill in proper state
  rgw_bucket_pending_info info;
  // 以服务端当前时间作为待办标签的超时起点。
  info.timestamp = real_clock::now();
  info.state = CLS_RGW_STATE_PENDING_MODIFY;
  info.op = op.op;
  CLS_LOG_BITX(bitx_inst, 20,
	       "INFO: %s: inserting tag %s op %s into pending map for entry %s",
	       __func__, op.tag.c_str(), modify_op_str(info.op).c_str(),
	       entry.key.to_string().c_str());
  // 待办使用多重映射，同一标签可有多项，完成时只擦除一次查找命中的那项。
  entry.pending_map.insert(pair<string, rgw_bucket_pending_info>(op.tag, info));

  // write out new key to disk
  CLS_LOG_BITX(bitx_inst, 20,
	       "INFO: %s: setting map entry at key=%s",
	       __func__, escape_str(idx).c_str());
  // 保存带标签的目录项，此路径没有另行写回分片头中的增量计数。
  rc = write_entry(hctx, entry, idx, header, false);
  // 主记录或重分片增量写失败都传回准备调用方。
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s could not set value for key, key=%s, rc=%d",
		 __func__, escape_str(idx).c_str(), rc);
    return rc;
  }

  CLS_LOG_BITX(bitx_inst, 10, "EXITING %s, returning 0", __func__);
  return 0;
} // rgw_bucket_prepare_op

// 按旧目录项所属类别撤销原统计，供替换和删除共用。
static void unaccount_entry(rgw_bucket_dir_header& header,
			    rgw_bucket_dir_entry& entry)
{
  // 仅有待办标签的占位项没有计入对象数，不能再扣减。
  if (entry.exists) {
    rgw_bucket_category_stats& stats = header.stats[entry.meta.category];
    stats.num_entries--;
    // 分别扣除计费字节及其按 4096 字节向上取整的值，实际大小取元数据中的 size。
    stats.total_size -= entry.meta.accounted_size;
    stats.total_size_rounded -=
      cls_rgw_get_rounded_size(entry.meta.accounted_size);
    stats.actual_size -= entry.meta.size;
  }
}

static void log_entry(const char *func, const char *str, rgw_bucket_dir_entry *entry)
{
  CLS_LOG(1, "%s: %s: ver=%ld:%llu name=%s instance=%s locator=%s", func, str,
          (long)entry->ver.pool, (unsigned long long)entry->ver.epoch,
          entry->key.name.c_str(), entry->key.instance.c_str(), entry->locator.c_str());
}

static void log_entry(const char *func, const char *str, rgw_bucket_olh_entry *entry)
{
  CLS_LOG(1, "%s: %s: epoch=%llu name=%s instance=%s tag=%s", func, str,
          (unsigned long long)entry->epoch, entry->key.name.c_str(), entry->key.instance.c_str(),
          entry->tag.c_str());
}

// 按物理键读取一个 OMAP 值，并区分底层读取失败和存储内容损坏。
template <class T>
static int read_omap_entry(cls_method_context_t hctx, const std::string& name,
                           T* entry)
{
  bufferlist current_entry;
  // 保留键不存在等错误，交给各业务路径判断能否新建。
  int rc = cls_cxx_map_get_val(hctx, name, &current_entry);
  if (rc < 0) {
    return rc;
  }

  auto cur_iter = current_entry.cbegin();
  try {
    // 已读到的数据与期望类型不符时返回 I/O 错误。
    decode(*entry, cur_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode entry", __func__);
    return -EIO;
  }
  return 0;
}

// 为目录项和逻辑头复用按类型解码的读路径。
template <class T>
static int read_index_entry(cls_method_context_t hctx, string& name, T* entry)
{
  // 只在完整解码成功后使用条目内容。
  int ret = read_omap_entry(hctx, name, entry);
  if (ret < 0) {
    return ret;
  }

  log_entry(__func__, "existing entry", entry);
  return 0;
}

// 解析名称键的版本占位标志，同时将最终查找位置交给写路径。
static int read_key_entry(cls_method_context_t hctx, const cls_rgw_obj_key& key,
			  string *idx, rgw_bucket_dir_entry *entry,
                          bool special_delete_marker_name)
{
  // 先按实例是否为空选择名称键或实例键，未命中也留下该键。
  encode_obj_index_key(key, idx);
  int rc = read_index_entry(hctx, *idx, entry);
  if (rc < 0) {
    return rc;
  }

  // 空实例命中版本占位项才需要二次查找。
  if (key.instance.empty() &&
      entry->flags & rgw_bucket_dir_entry::FLAG_VER_MARKER) {
    /* we only do it where key.instance is empty. In this case the
     * delete marker will have a separate entry in the index to avoid
     * collisions with the actual object, as it's mutable
     */
    // 请求优先找删除标记时先查专用后缀键，成功即结束。
    if (special_delete_marker_name) {
      encode_obj_versioned_data_key(key, idx, true);
      rc = read_index_entry(hctx, *idx, entry);
      if (rc == 0) {
        return 0;
      }
    }
    // 专用键未读成功或无需优先查找时，转查空实例数据键。
    encode_obj_versioned_data_key(key, idx);
    rc = read_index_entry(hctx, *idx, entry);
    if (rc < 0) {
      // 二次读取失败要清掉首次读出的占位内容，防止调用者误用。
      *entry = rgw_bucket_dir_entry(); /* need to reset entry because we initialized it earlier */
      return rc;
    }
  }

  return 0;
}

// called by rgw_bucket_complete_op() for each item in op.remove_objs
// 在主对象完成时清理附带指定的旧条目并调整分类统计。
static int complete_remove_obj(cls_method_context_t hctx,
                               rgw_bucket_dir_header& header,
                               const cls_rgw_obj_key& key)
{
  rgw_bucket_dir_entry entry;
  string idx;
  // 必须取得原项的大小和实际物理键才能扣账和删除。
  int ret = read_key_entry(hctx, key, &idx, &entry);
  if (ret < 0) {
    CLS_LOG(1, "%s: read_key_entry name=%s instance=%s failed with %d",
          __func__, key.name.c_str(), key.instance.c_str(), ret);
    return ret;
  }
  CLS_LOG(10, "%s: read entry name=%s instance=%s category=%d", __func__,
          entry.key.name.c_str(), entry.key.instance.c_str(),
          int(entry.meta.category));
  // 先改内存统计，后面的删除失败时本函数没有单独恢复统计。
  unaccount_entry(header, entry);

  // 删除结果交给外层决定是否中断整批清理。
  ret = remove_entry(hctx, idx, key, header);
  if (ret < 0) {
    CLS_LOG(1, "%s: cls_cxx_map_remove_key failed with %d", __func__, ret);
    return ret;
  }
  return ret;
}

// 根据目标版本和待办标签完成、取消或删除索引项，并汇总写回分片头。
int rgw_bucket_complete_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  const ConfigValues& conf = cls_get_config_values(hctx);
  const object_info_t& oi = cls_get_object_info(hctx);

  // bucket index transaction instrumentation
  const bool bitx_inst =
    conf.rgw_bucket_index_transaction_instrumentation;

  CLS_LOG_BITX(bitx_inst, 10, "ENTERING %s for object oid=%s key=%s",
	       __func__, oi.soid.oid.name.c_str(), oi.soid.get_key().c_str());

  // decode request
  rgw_cls_obj_complete_op op;
  auto iter = in->cbegin();
  try {
    // 请求解码失败时无法确定完成对象，返回参数错误。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  CLS_LOG_BITX(bitx_inst, 1,
	       "INFO: %s: request: op=%s name=%s ver=%lu:%llu tag=%s",
	       __func__,
	       modify_op_str(op.op).c_str(), op.key.to_string().c_str(),
	       (unsigned long)op.ver.pool, (unsigned long long)op.ver.epoch,
	       op.op_tag.c_str());

  rgw_bucket_dir_header header;
  // 这里将读头失败统一转换成参数错误。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to read header, rc=%d",
		 __func__, rc);
    return -EINVAL;
  }

  // 准备后分片状态可能已变，RGW 异步完成回调只把重分片忙错误转交重试线程。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  rgw_bucket_dir_entry entry;
  // 单独记录原物理键是否存在，区别于目录项的逻辑存在位。
  bool ondisk = true;

  std::string idx;
  // 重新读取待办集合和已完成版本，不能沿用准备时的快照。
  rc = read_key_entry(hctx, op.key, &idx, &entry);
  // 缺键时用请求构造临时条目，后面的标签和版本校验仍然生效。
  if (rc == -ENOENT) {
    entry.key = op.key;
    // 缺键且未带标签时，非零纪元会与这里复制的版本相等，随后按取消处理。
    entry.ver = op.ver;
    entry.meta = op.meta;
    entry.locator = op.locator;
    ondisk = false;
  // 其他读错不允许按缺键继续。
  } else if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1,
		 "ERROR: %s: read key entry failed, key=%s, rc=%d",
		 __func__, op.key.to_string().c_str(), rc);
    return rc;
  }

  // 条目记录写头递增之前的分片版本。
  entry.index_ver = header.ver;
  /* resetting entry flags, entry might have been previously a delete
   * marker */
  // 仅保留版本化标志，清除旧删除标记等状态。
  entry.flags &= rgw_bucket_dir_entry::FLAG_VER;

  // 只有显式携带标签才要求存在对应的准备记录。
  if (op.op_tag.size()) {
    auto pinter = entry.pending_map.find(op.op_tag);
    // 找不到待办标签时拒绝这次完成，不能重复消费它。
    if (pinter == entry.pending_map.end()) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "ERROR: %s: couldn't find tag for pending operation with tag %s",
		   __func__, op.op_tag.c_str());
      return -EINVAL;
    }
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: removing tag %s from pending map",
		   __func__, op.op_tag.c_str());
    // 只移除本请求对应的一项，其他在途操作仍需保留。
    entry.pending_map.erase(pinter);
  }

  // 带标签的显式取消无需再比较对象版本。
  if (op.op_tag.size() && op.op == CLS_RGW_OP_CANCEL) {
    CLS_LOG_BITX(bitx_inst, 20, "INFO: %s: op is cancel", __func__);
  // 同池且传入纪元非零时，旧版本或相同版本都按取消收尾。
  } else if (op.ver.pool == entry.ver.pool &&
             op.ver.epoch && op.ver.epoch <= entry.ver.epoch) {
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: skipping request, old epoch", __func__);
    op.op = CLS_RGW_OP_CANCEL;
  }

  // controls whether remove_objs deletions are logged
  // 索引内日志受分片暂停标志限制，FIFO 路径始终关闭 op.log_op，需要记日志时由 RGW 在提交前写入。
  const bool default_log_op = op.log_op && !header.syncstopped;
  // controls whether this operation is logged (depends on op.op and ondisk)
  bool log_op = default_log_op;

  // only an applied op moves the entry's version. a cancel, or an op
  // skipped above as stale, must not lower it: an older completion would
  // then pass the epoch check and overwrite the newer entry
  // 取消不能用迟到的版本覆盖当前版本。
  if (op.op != CLS_RGW_OP_CANCEL) {
    entry.ver = op.ver;
  }
  // 取消不记同步日志，未携带标签时也不改写该目录项。
  if (op.op == CLS_RGW_OP_CANCEL) {
    log_op = false; // don't log cancelation
    if (op.op_tag.size()) {
      // 对象不存在且最后一个待办已移除，才可清除占位键。
      if (!entry.exists && entry.pending_map.empty()) {
        // a racing delete succeeded, and we canceled the last pending op
        CLS_LOG_BITX(bitx_inst, 20,
                     "INFO: %s: removing map entry with key=%s",
                     __func__, escape_str(idx).c_str());
        // 删除失败直接返回，不继续写分片头。
        rc = remove_entry(hctx, idx, entry.key, header);
        if (rc < 0) {
          CLS_LOG_BITX(bitx_inst, 1,
                       "ERROR: %s: unable to remove map key, key=%s, rc=%d",
                       __func__, escape_str(idx).c_str(), rc);
          return rc;
        }

      } else {
        // we removed this tag from pending_map so need to write the changes
        CLS_LOG_BITX(bitx_inst, 20,
                     "INFO: %s: setting map entry at key=%s",
                     __func__, escape_str(idx).c_str());
        // 对象仍存在或还有其他请求时，写回去掉本标签后的条目。
        rc = write_entry(hctx, entry, idx, header);
        if (rc < 0) {
          CLS_LOG_BITX(bitx_inst, 1,
                       "ERROR: %s: unable to set map val, key=%s, rc=%d",
                       __func__, escape_str(idx).c_str(), rc);
          return rc;
        }
      }
    }
  } // CLS_RGW_OP_CANCEL
  else if (op.op == CLS_RGW_OP_DEL) {
    // unaccount deleted entry
    // 删除前按旧元数据扣账，不能使用请求中的新大小。
    unaccount_entry(header, entry);

    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: delete op, key=%s",
		 __func__, escape_str(idx).c_str());
    entry.meta = op.meta;
    // 物理键原本不存在时跳过删除及对应的同步日志。
    if (!ondisk) {
      // no entry to erase
      CLS_LOG_BITX(bitx_inst, 20,
		   "INFO: %s: key=%s not on disk, no action",
		   __func__, escape_str(idx).c_str());
      log_op = false;
    // 没有其他待办时才可直接移除物理键。
    } else if (!entry.pending_map.size()) {
	CLS_LOG_BITX(bitx_inst, 20,
		     "INFO: %s: removing map entry with key=%s",
		     __func__, escape_str(idx).c_str());
      rc = remove_entry(hctx, idx, entry.key, header);
      if (rc < 0) {
	  CLS_LOG_BITX(bitx_inst, 1,
		       "ERROR: %s: unable to remove map key, key=%s, rc=%d",
		       __func__, escape_str(idx).c_str(), rc);
        return rc;
      }
    } else {
      // 仍有在途请求时只清除存在位，保留供其完成的标签。
      entry.exists = false;
      CLS_LOG_BITX(bitx_inst, 20,
		   "INFO: %s: setting map entry at key=%s",
		   __func__, escape_str(idx).c_str());

      // 占位项也要经过增量记录路径，失败时中止完成操作。
      rc = write_entry(hctx, entry, idx, header);
      if (rc < 0) {
	CLS_LOG_BITX(bitx_inst, 1,
		     "ERROR: %s: unable to set map val, key=%s, rc=%d",
		     __func__, escape_str(idx).c_str(), rc);
        return rc;
      }
    }
  } // CLS_RGW_OP_DEL
  else if (op.op == CLS_RGW_OP_ADD) {
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: add op, key=%s",
		 __func__, escape_str(idx).c_str());
    // unaccount overwritten entry
    // 覆盖写先撤销旧类别的贡献，避免重复计数或跨类别错账。
    unaccount_entry(header, entry);

    rgw_bucket_dir_entry_meta& meta = op.meta;
    // 按新元数据选择统计类别，标记对象存在并保存成功请求的标签。
    rgw_bucket_category_stats& stats = header.stats[meta.category];
    entry.meta = meta;
    entry.key = op.key;
    entry.exists = true;
    entry.tag = op.op_tag;
    // account for new entry
    // 新对象分别累计条数、计费字节、按 4096 字节向上取整的计费量及实际字节。
    stats.num_entries++;
    stats.total_size += meta.accounted_size;
    stats.total_size_rounded += cls_rgw_get_rounded_size(meta.accounted_size);
    stats.actual_size += meta.size;
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: setting map entry at key=%s",
		 __func__, escape_str(idx).c_str());
    // 先写目录项，失败则不生成后续完成日志。
    rc = write_entry(hctx, entry, idx, header);
    if (rc < 0) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "ERROR: %s: unable to set map value at key=%s, rc=%d",
		   __func__, escape_str(idx).c_str(), rc);
      return rc;
    }
  } // CLS_RGW_OP_ADD

  // 按最终操作决定是否写日志，取消和缺键删除已关闭该开关。
  if (log_op) {
    // 使用条目修改时间和完成版本记录事件，同时推进内存中的最大游标。
    rc = log_index_operation(hctx, op.key, op.op, op.op_tag, entry.meta.mtime,
			     entry.ver, CLS_RGW_STATE_COMPLETE, header.ver,
			     header.max_marker, op.bilog_flags, NULL, NULL,
			     &op.zones_trace);
    // 主操作日志失败会终止完成流程。
    if (rc < 0) {
      CLS_LOG_BITX(bitx_inst, 0,
		   "ERROR: %s: log_index_operation failed with rc=%d",
		   __func__, rc);
      return rc;
    }
  }

  CLS_LOG_BITX(bitx_inst, 20, "INFO: %s: remove_objs.size()=%d",
	       __func__, (int)op.remove_objs.size());
  // 逐个清理请求附带的旧分段等索引，取消分支也会走到这里。
  for (const auto& remove_key : op.remove_objs) {
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: completing object remove key=%s",
		 __func__, escape_str(remove_key.to_string()).c_str());
    // 清理失败只告警并继续下一项，不用它覆盖主操作状态。
    rc = complete_remove_obj(hctx, header, remove_key);
    if (rc < 0) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "WARNING: %s: complete_remove_obj, failed to remove entry, "
		   "name=%s read_index_entry ret=%d, continuing",
		   __func__, escape_str(remove_key.to_string()).c_str(), rc);
      continue; // part cleanup errors are not fatal
    }
  } // remove loop

  CLS_LOG_BITX(bitx_inst, 20,
	       "INFO: %s: writing bucket header", __func__);
  // 取消也会走到写头步骤，返回值取写头结果，不能据此推断主对象已更新。
  rc = write_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 0,
		 "ERROR: %s: failed to write bucket header ret=%d",
		 __func__, rc);
  }

  CLS_LOG_BITX(bitx_inst, 10,
	       "EXITING %s: returning %d", __func__, rc);
  return rc;
} // rgw_bucket_complete_op

// 按名称查逻辑头，允许调用方区分尚未建头与底层读取错误。
static int read_olh(cls_method_context_t hctx,cls_rgw_obj_key& obj_key, rgw_bucket_olh_entry *olh_data_entry, string *index_key, bool *found)
{
  cls_rgw_obj_key olh_key;
  olh_key.name = obj_key.name;

  // 忽略实例后构造同名版本共享的逻辑头键。
  encode_olh_data_key(olh_key, index_key);
  int ret = read_index_entry(hctx, *index_key, olh_data_entry);
  // 缺头允许上层初始化，其他读取错误原样返回。
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_key.name.c_str(), ret);
    return ret;
  }
  // 仅在提供输出参数时报告物理记录是否存在。
  if (found) {
    *found = (ret != -ENOENT);
  }
  return 0;
}

// 将逻辑头变动加入待回放日志，同一纪元可包含多个动作。
static void update_olh_log(rgw_bucket_olh_entry& olh_data_entry, OLHLogOp op, const string& op_tag,
                           cls_rgw_obj_key& key, bool delete_marker, uint64_t epoch)
{
  CLS_LOG(20, "%s: op=%d op_tag=%s key=%s epoch=%lu", __func__,
          op, op_tag.c_str(), key.to_string().c_str(), epoch);
  // 以纪元分组，同组依追加顺序保存关联操作。
  vector<rgw_bucket_olh_log_entry>& log = olh_data_entry.pending_log[epoch];
  rgw_bucket_olh_log_entry log_entry;
  log_entry.epoch = epoch;
  log_entry.op = op;
  // 操作标签关联回放请求，目标键和删除标记描述变动对象。
  log_entry.op_tag = op_tag;
  log_entry.key = key;
  log_entry.delete_marker = delete_marker;
  // 此步只改内存，随后需连同逻辑头一起写回。
  log.push_back(log_entry);
}

// 保存按实例寻址的记录，供点查或只迁移实例时使用。
static int write_obj_instance_entry(cls_method_context_t hctx, rgw_bucket_dir_entry& instance_entry,
                                    const string& instance_idx, rgw_bucket_dir_header& header)
{
  CLS_LOG(20, "write_entry() instance=%s idx=%s flags=%d", escape_str(instance_entry.key.instance).c_str(),
          instance_idx.c_str(), instance_entry.flags);
  /* write the instance entry */
  // 通过统一入口使实例变更也能被重分片捕获。
  int ret = write_entry(hctx, instance_entry, instance_idx, header);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: write_entry() instance_key=%s ret=%d", escape_str(instance_idx).c_str(), ret);
    return ret;
  }
  return 0;
}

/*
 * write object instance entry, and if needed also the list entry
 */
// 同时维护用于点查的实例记录和用于枚举的排序记录。
static int write_obj_entries(cls_method_context_t hctx, rgw_bucket_dir_entry& instance_entry,
                             const string& instance_idx, rgw_bucket_dir_header& header)
{
  // 实例写失败时不再尝试生成枚举副本。
  int ret = write_obj_instance_entry(hctx, instance_entry, instance_idx, header);
  if (ret < 0) {
    return ret;
  }
  string instance_list_idx;
  // 从当前纪元推导新排序位置。
  get_list_index_key(instance_entry, &instance_list_idx);

  // 两种键不同时才写第二份相同内容，失败返回给上层。
  if (instance_idx != instance_list_idx) {
    CLS_LOG(20, "write_entry() idx=%s flags=%d", escape_str(instance_list_idx).c_str(), instance_entry.flags);
    /* write a new list entry for the object instance */
    ret = write_entry(hctx, instance_entry, instance_list_idx, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_entry() instance=%s instance_list_idx=%s ret=%d", instance_entry.key.instance.c_str(), instance_list_idx.c_str(), ret);
      return ret;
    }
  }
  return 0;
}


// 在一次类方法调用内管理单个版本的实例记录和列表副本。
class BIVerObjEntry {
  // 借用本次 OSD 请求上下文，所有读写作用于同一分片。
  cls_method_context_t hctx;
  // 保存目标名称及版本标识，用于重新构造实例键。
  cls_rgw_obj_key key;
  // 保存实际读写位置，空版本删除标记可能使用专用后缀。
  string instance_idx;

  // 两种索引共用的内存内容，修改纪元会改变枚举键。
  rgw_bucket_dir_entry instance_entry;

  // 标识是否已成功读取或就地构造删除标记。
  bool initialized;

public:
  // 构造时只绑定请求与目标，允许调用方稍后选择读取方式。
  BIVerObjEntry(cls_method_context_t& _hctx, const cls_rgw_obj_key& _key) : hctx(_hctx), key(_key), initialized(false) {
    // empty
  }

  // 初始化空版本时可优先查删除标记，必要时由调用方关闭。
  int init(bool check_delete_marker = true) {
    // 同时取得记录和物理位置，失败不设置初始化标志。
    int ret = read_key_entry(hctx, key, &instance_idx, &instance_entry,
                             check_delete_marker && key.instance.empty()); /* this is potentially a delete marker, for null objects we
                                                                              keep separate instance entry for the delete markers */

    if (ret < 0) {
      CLS_LOG(0, "ERROR: read_key_entry() idx=%s ret=%d", instance_idx.c_str(), ret);
      return ret;
    }
    initialized = true;
    CLS_LOG(20, "read instance_entry key.name=%s key.instance=%s flags=%d", instance_entry.key.name.c_str(), instance_entry.key.instance.c_str(), instance_entry.flags);
    return 0;
  }

  // 暴露本次操作持有的目录项供调用方检查或修改。
  rgw_bucket_dir_entry& get_dir_entry() {
    return instance_entry;
  }

  // 删除标记没有预先写入的数据实例，在内存中直接构造。
  void init_as_delete_marker(rgw_bucket_dir_entry_meta& meta) {
    /* a deletion marker, need to initialize it, there's no instance entry for it yet */
    instance_entry.key = key;
    // 用独立标志和固定标签识别删除标记，保留请求元数据。
    instance_entry.flags = rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
    instance_entry.meta = meta;
    instance_entry.tag = "delete-marker";

    // 后续写入无需重新读取不存在的实例。
    initialized = true;
  }

  // 调整枚举顺序使用的纪元，本身不迁移旧排序键。
  void set_epoch(uint64_t epoch) {
    instance_entry.versioned_epoch = epoch;
  }

  // 只撤下枚举副本，实例仍可由点查路径访问。
  int unlink_list_entry(rgw_bucket_dir_header& header) {
    string list_idx, list_sub_ver;
    /* this instance has a previous list entry, remove that entry */
    // 需在改变纪元前按原值重建旧排序键。
    get_list_index_key(instance_entry, &list_idx);
    CLS_LOG(20, "unlink_list_entry() list_idx=%s", escape_str(list_idx).c_str());
    // 移除失败时让上层停止换位。
    int ret = remove_entry(hctx, list_idx, instance_entry.key, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: remove_entry() list_idx=%s ret=%d", list_idx.c_str(), ret);
      return ret;
    }
    return 0;
  }

  // 从点查索引中移除已定位的实例，枚举副本由调用方另行清理。
  int unlink(rgw_bucket_dir_header& header, const cls_rgw_obj_key& key) {
    /* remove the instance entry */
    CLS_LOG(20, "unlink() idx=%s", escape_str(instance_idx).c_str());
    // 按缓存的物理键删除，同时传入逻辑键供记录墓碑。
    int ret = remove_entry(hctx, instance_idx, key, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: remove_entry() instance_idx=%s ret=%d", instance_idx.c_str(), ret);
      return ret;
    }
    return 0;
  }

  // 合并标志变更并将同一状态写到两个索引位置。
  int write_entries(uint64_t flags_set, uint64_t flags_reset,
                    rgw_bucket_dir_header& header) {
    // 尚未读过实例时先补读，避免覆盖已有元数据。
    if (!initialized) {
      int ret = init();
      if (ret < 0) {
        return ret;
      }
    }
    // 先清后置，两个掩码重叠的位最终为置位。
    instance_entry.flags &= ~flags_reset;
    instance_entry.flags |= flags_set;

    /* write the instance and list entries */
    // 只有无实例名的删除标记需要独立后缀。
    bool special_delete_marker_key = (instance_entry.is_delete_marker() && instance_entry.key.instance.empty());
    encode_obj_versioned_data_key(key, &instance_idx, special_delete_marker_key);
    // 按最新标志重新定位并同步写回实例与排序副本。
    int ret = write_obj_entries(hctx, instance_entry, instance_idx, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_obj_entries() instance_idx=%s ret=%d", instance_idx.c_str(), ret);
      return ret;
    }

    return 0;
  }

  // 将版本放到指定纪元的排序位置，可同时标为当前版本。
  int write(uint64_t epoch, bool current, rgw_bucket_dir_header& header) {
    // 已有非零纪元意味着需要先移除旧列表键。
    if (instance_entry.versioned_epoch > 0) {
      CLS_LOG(20, "%s: instance_entry.versioned_epoch=%lu epoch=%lu", __func__, instance_entry.versioned_epoch, epoch);
      /* this instance has a previous list entry, remove that entry */
      // 旧位置未能移除时不写新位置。
      int ret = unlink_list_entry(header);
      if (ret < 0) {
        return ret;
      }
    }

    // 始终设置版本标志，传入假值不会主动清除已有当前位。
    uint64_t flags = rgw_bucket_dir_entry::FLAG_VER;
    if (current) {
      flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
    }

    // 更换纪元后由统一写路径生成新键。
    instance_entry.versioned_epoch = epoch;
    return write_entries(flags, 0, header);
  }

  // 保留历史版本及排序位置，只清除两个副本中的当前位。
  int demote_current(rgw_bucket_dir_header& header) {
    return write_entries(0, rgw_bucket_dir_entry::FLAG_CURRENT, header);
  }

  // 判断该版本是否表示逻辑删除。
  bool is_delete_marker() {
    return instance_entry.is_delete_marker();
  }

  // 从当前排序位置向后找一个可接替逻辑头的同名版本。
  int find_next_key(cls_rgw_obj_key *next_key, bool *found) {
    string list_idx;
    /* this instance has a previous list entry, remove that entry */
    // 当前键仅作为排他起点，此处不删除它。
    get_list_index_key(instance_entry, &list_idx);
    /* this is the current head, need to update! */
    map<string, bufferlist> keys;
    bool more;
    string filter = key.name; /* list key starts with key name, filter it to avoid a case where we cross to
                                 different namespace */
    // 按名称前缀最多读取一条，倒序排列使下一条成为较旧候选。
    int ret = cls_cxx_map_get_vals(hctx, list_idx, filter, 1, &keys, &more);
    if (ret < 0) {
      return ret;
    }

    // 无候选是正常结果，通过输出标志报告。
    if (keys.size() < 1) {
      *found = false;
      return 0;
    }

    rgw_bucket_dir_entry next_entry;

    auto last = keys.rbegin();
    try {
      auto iter = last->second.cbegin();
      // 必须解码候选值才能核实完整名称，损坏则返回读取错误。
      decode(next_entry, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR; failed to decode entry: %s", last->first.c_str());
      return -EIO;
    }

    // 前缀相同可能只是名称更长，只有完全同名才能接任。
    *found = (key.name == next_entry.key.name);
    if (*found) {
      *next_key = next_entry.key;
    }

    return 0;
  }

  // 返回实例的修改时间，供链接条件和排序纪元判断使用。
  real_time mtime() {
    return instance_entry.meta.mtime;
  }
}; // class BIVerObjEntry


// 在请求内集中维护同名对象的逻辑头、纪元和待回放日志。
class BIOLHEntry {
  // 沿用分片操作上下文，写头时与实例修改共享请求。
  cls_method_context_t hctx;
  // 用目标中的名称定位共享逻辑头。
  cls_rgw_obj_key key;

  // 读取时生成的逻辑头物理键，缺头时也供新建使用。
  string olh_data_idx;
  // 暂存当前指向、标签、存在状态及分组日志。
  rgw_bucket_olh_entry olh_data_entry;

  // 标记初始化调用已成功，和逻辑头是否存在分开。
  bool initialized;
public:
  // 绑定对象键，延迟到初始化时读取分片。
  BIOLHEntry(cls_method_context_t& _hctx, const cls_rgw_obj_key& _key) : hctx(_hctx), key(_key), initialized(false) { }

  // 装入逻辑头并单独报告是否已有物理记录。
  int init(bool *exists) {
    /* read olh */
    // 即使没有旧记录也取得后续写入所需的键。
    int ret = read_olh(hctx, key, &olh_data_entry, &olh_data_idx, exists);
    if (ret < 0) {
      return ret;
    }

    initialized = true;
    return 0;
  }

  /**
   * This is called when a new instance of an object (in a versioned bucket) is added (via PUT) or an existing instance is removed.
   * A part of that process is to update the OLH entry (in the bucket index) with the correct modification timestamp (epoch).
   * This timestamp is then used later on to guard against OLH updates for add/remove instance ops that happened *before*
   * the latest op that updated the OLH entry.
   * @param candidate_epoch - this is provided (> 0) in the case when a remote epoch is coming in as the result of multisite sync;
   * @param replace - true to replace the epoch if larger than the old one;
   */
  // 比较候选纪元，允许只检查顺序而暂不更新头。
  bool start_modify (uint64_t candidate_epoch, bool replace = true) {
    // only update the olh.epoch if it is newer than the current one.
    // 严格较旧才拒绝，相同纪元仍能继续处理。
    if (candidate_epoch < olh_data_entry.epoch) {
      return false; /* olh cannot be modified, old epoch */
    }

    // 仅在调用方要求时采用候选纪元。
    if (replace) {
      olh_data_entry.epoch = candidate_epoch;
    }
    return true;
  }

  // 获取当前用于决定操作次序的纪元。
  uint64_t get_epoch() {
    return olh_data_entry.epoch;
  }

  // 在确定新头后直接设置纪元，不再执行新旧比较。
  void set_epoch(uint64_t epoch) {
    olh_data_entry.epoch = epoch;
  }

  // 提供逻辑头内容供链接和解链路径检查。
  rgw_bucket_olh_entry& get_entry() {
    return olh_data_entry;
  }

  // 切换目标时同时更新删除标记，避免沿用旧版本的可见性。
  void update(cls_rgw_obj_key& key, bool delete_marker) {
    olh_data_entry.delete_marker = delete_marker;
    olh_data_entry.key = key;
  }

  // 将指向和待回放日志作为一条逻辑头记录保存。
  int write(rgw_bucket_dir_header& header) {
    /* write the olh data entry */
    // 写入失败同时影响本次头变更的返回状态。
    int ret = write_entry(hctx, olh_data_entry, olh_data_idx, header);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_entry() olh_key=%s ret=%d", olh_data_idx.c_str(), ret);
      return ret;
    }

    return 0;
  }

  // 追加一次链接、解链或实例清理动作，可指定独立日志纪元。
  void update_log(OLHLogOp op, const string& op_tag, cls_rgw_obj_key& key, bool delete_marker, uint64_t epoch = 0) {
    // 未显式指定纪元时归入当前头所在的组。
    if (epoch == 0) {
      epoch = olh_data_entry.epoch;
    }
    // 在写头之前保留同组内的动作顺序。
    update_olh_log(olh_data_entry, op, op_tag, key, delete_marker, epoch);
  }

  // 判断逻辑头是否仍指向有效目标，物理记录可以继续存在。
  bool exists() { return olh_data_entry.exists; }

  // 更新逻辑存在位，留待统一写头。
  void set_exists(bool exists) {
    olh_data_entry.exists = exists;
  }

  // 判断最后一个目标移除后是否还在等待清理。
  bool pending_removal() { return olh_data_entry.pending_removal; }

  // 切换待清理状态，供重新链接时判断旧标签能否被替换。
  void set_pending_removal(bool pending_removal) {
    olh_data_entry.pending_removal = pending_removal;
  }

  // 返回当前逻辑头的身份标签供请求比对。
  const string& get_tag() { return olh_data_entry.tag; }
  // 初始化或接替旧头时记录新的身份标签。
  void set_tag(const string& tag) {
    olh_data_entry.tag = tag;
  }
};

// 在普通名称位置写入版本占位项，引导空实例查询转入实例区。
static int write_version_marker(cls_method_context_t hctx, cls_rgw_obj_key& key,
                                rgw_bucket_dir_header& header)
{
  rgw_bucket_dir_entry entry;
  entry.key = key;
  // 占位标志还使普通列表过滤掉这条导航记录。
  entry.flags = rgw_bucket_dir_entry::FLAG_VER_MARKER;
  // 名称键本身不带版本后缀，写失败不能视为转换完成。
  int ret = write_entry(hctx, entry, key.name, header);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: write_entry returned ret=%d", ret);
    return ret;
  }
  return 0;
}

/*
 * plain entries are the ones who were created when bucket was not
 * versioned, if we override these objects, we need to convert these
 * to versioned entries -- ones that have both data entry, and listing
 * key. Their version is going to be empty though
 */
// 将启用版本控制之前的普通对象迁移成空版本。
static int convert_plain_entry_to_versioned(cls_method_context_t hctx,
                                            cls_rgw_obj_key& key,
                                            bool demote_current,
                                            bool instance_only,
                                            rgw_bucket_dir_header& header,
                                            uint64_t& versioned_epoch)
{
  // 已有显式实例名的对象不适用这条迁移路径。
  if (!key.instance.empty()) {
    return -EINVAL;
  }

  rgw_bucket_dir_entry entry;

  string orig_idx;
  // 查找旧数据，缺失时仍需要在名称位置建立占位项。
  int ret = read_key_entry(hctx, key, &orig_idx, &entry);
  if (ret != -ENOENT) {
    if (ret < 0) {
      CLS_LOG(0, "ERROR: read_key_entry() returned ret=%d", ret);
      return ret;
    }

    // 以原修改时间距纪元的纳秒数作为初始排序值，并回传给调用方。
    entry.versioned_epoch = versioned_epoch =
          duration_cast<std::chrono::nanoseconds>(entry.meta.mtime.time_since_epoch()).count();
    entry.flags |= rgw_bucket_dir_entry::FLAG_VER;

    // 新版本将接任时清除旧项的当前位。
    if (demote_current) {
      entry.flags &= ~rgw_bucket_dir_entry::FLAG_CURRENT;
    }

    string new_idx;
    // 将旧对象改放在空实例对应的点查键下。
    encode_obj_versioned_data_key(key, &new_idx);

    // 只保留实例时不生成列表副本，否则同时维护两处。
    if (instance_only) {
      ret = write_obj_instance_entry(hctx, entry, new_idx, header);
    } else {
      ret = write_obj_entries(hctx, entry, new_idx, header);
    }
    // 迁移失败就返回，避免继续用占位项覆盖原名称键。
    if (ret < 0) {
      CLS_LOG(0, "ERROR: write_obj_entries new_idx=%s returned %d",
	      new_idx.c_str(), ret);
      return ret;
    }
  }

  // 完成实例迁移或确认无旧数据后再切换名称键。
  ret = write_version_marker(hctx, key, header);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

/*
 * Link an object version to an olh, update the relevant index
 * entries. It will also handle the deletion marker case. We have a
 * few entries that we need to take care of. For object 'foo',
 * instance BAR, we'd update the following (not actual encoding):
 *
 *  - olh data: [BI_BUCKET_OLH_DATA_INDEX]foo
 *  - object instance data: [BI_BUCKET_OBJ_INSTANCE_INDEX]foo,BAR
 *  - object instance list entry: foo,123,BAR
 *
 *  The instance list entry needs to be ordered by newer to older, so
 *  we generate an appropriate number string that follows the name.
 *  The top instance for each object is marked appropriately. We
 *  generate instance entry for deletion markers here, as they are not
 *  created prior.
 */
// 将一个实例或删除标记链接到逻辑头，并按纪元决定它是否成为当前版本。
static int rgw_bucket_link_olh(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  string olh_data_idx;
  string instance_idx;

  // decode request
  rgw_cls_link_olh_op op;
  auto iter = in->cbegin();
  try {
    // 解析实例、逻辑头身份、条件时间和同步参数。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_link_olh_op(): failed to decode request\n");
    return -EINVAL;
  }

  CLS_LOG(20, "%s: op_tag=%s key=%s olh_epoch=%lu", __func__,
          op.op_tag.c_str(), op.key.to_string().c_str(), op.olh_epoch);

  struct rgw_bucket_dir_header header;
  // 先取得承载本次多键修改的分片头。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s(): failed to read header\n", __func__);
    return rc;
  }

  // 重分片禁止写入时在修改任一版本前退出。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  /* read instance entry */
  BIVerObjEntry obj(hctx, op.key);
  // 创建删除标记时优先查询空版本的专用标记键。
  int ret = obj.init(op.delete_marker);

  /* NOTE: When a delete is issued, a key instance is always provided,
   * either the one for which the delete is requested or a new random
   * one when no instance is specified. So we need to see which of
   * these two cases we're dealing with. The variable `existed` will
   * be true if the instance was specified and false if it was
   * randomly generated. It might have been cleaner if the instance
   * were empty and randomly generated here and returned in the reply,
   * as that would better allow a typo in the instance id. This code
   * should be audited and possibly cleaned up. */

  // 保留首次查询是否命中，供条件时间及覆盖判断使用。
  bool existed = (ret == 0);
  // 仅新建删除标记允许实例尚不存在，普通链接须先有数据项。
  if (ret == -ENOENT && op.delete_marker) {
    ret = 0;
  }
  if (ret < 0) {
    return ret;
  }

  /* read olh */
  BIOLHEntry olh(hctx, op.key);
  bool olh_found = false;
  // 分开判断读取失败和首次建立逻辑头。
  ret = olh.init(&olh_found);
  if (ret < 0) {
    return ret;
  }

  // 用当前实时时钟距纪元的纳秒数作为本地操作顺序值。
  uint64_t now_epoch = duration_cast<std::chrono::nanoseconds>(real_clock::now().time_since_epoch()).count();

  // 只有已存在的实例且指定条件时间时才比较修改时间。
  if (existed && !real_clock::is_zero(op.unmod_since)) {
    timespec mtime = ceph::real_clock::to_timespec(obj.mtime());
    timespec unmod = ceph::real_clock::to_timespec(op.unmod_since);
    // 低精度请求把双方纳秒都清零，按整秒比较。
    if (!op.high_precision_time) {
      mtime.tv_nsec = 0;
      unmod.tv_nsec = 0;
    }
    // 相等也视作条件未满足，登记过期操作供上层收尾。
    if (mtime >= unmod) {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, false, now_epoch);
      // 保存过期动作后直接返回成功，尚未向响应编码候选纪元，也不切换当前版本。
      ret = olh.write(header);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: failed to update olh ret=%d", ret);
        return ret;
      }
      return 0; /* no need to set error, we just return 0 and avoid
		 * writing to the bi log */
    }
  }

  bool removing;

  /*
   * Special handling for null instance object / delete-marker. For
   * these objects we're going to have separate instances for a data
   * object vs. delete-marker to avoid collisions. We now check if we
   * got to overwrite a previous entry, and in that case we'll remove
   * its list entry.
   */
  // 空版本数据和删除标记可能分居两个物理键。
  if (op.key.instance.empty()) {
    BIVerObjEntry other_obj(hctx, op.key);
    // 按相反的删除标记偏好查找需要让位的条目。
    ret = other_obj.init(!op.delete_marker); /* try reading the other
					      * null versioned
					      * entry */
    // 这里重新判定是否存在数据实例，删除标记本身不算数据。
    existed = (ret >= 0 && !other_obj.is_delete_marker());
    // 如果类型将发生切换，先移除旧的枚举位置。
    if (ret >= 0 && other_obj.is_delete_marker() != op.delete_marker) {
      ret = other_obj.unlink_list_entry(header);
      if (ret < 0) {
        return ret;
      }
    }

    // 用删除标记替换现有数据时保留实例供后续日志驱动清理。
    removing = existed && op.delete_marker;
    // 其余空版本情形直接尝试移除另一实例键，失败即返回。
    if (!removing) {
      ret = other_obj.unlink(header, op.key);
      if (ret < 0) {
        return ret;
      }
    }
  } else {
    // 显式实例只有从已有数据变成删除标记时才需安排数据清理。
    removing = (existed && !obj.is_delete_marker() && op.delete_marker);
  }

  // 删除标记的元数据来自请求，无需事先完成数据写入。
  if (op.delete_marker) {
    /* a deletion marker, need to initialize entry as such */
    obj.init_as_delete_marker(op.meta);
  }

  // 保留修改前的纪元供判断是否发生并列。
  const uint64_t prev_epoch = olh.get_epoch();

  // op.olh_epoch is provided (> 0) in the case when a remote epoch is coming in as the result of multisite sync;
  // 优先使用请求携带的纪元，零值才采用本地时间。
  uint64_t candidate_epoch = op.olh_epoch ? op.olh_epoch : now_epoch;

  // 输出的是候选纪元，后续比较仍可能决定保留旧头。
  encode(candidate_epoch, *out);
  CLS_LOG(20, "%s: key=%s olh_epoch=%lu candidate_epoch=%lu",
          __func__, op.key.to_string().c_str(), op.olh_epoch, candidate_epoch);
  // 只有候选纪元不早于旧头时才进入竞争当前版本的路径。
  if (olh.start_modify(candidate_epoch)) {
    // promote this version to current if it's a newer epoch, or if it matches the
    // current epoch and sorts after the current instance
    // 较新纪元优先，同纪元时按实例名取字典序较小者或相同者。
    const bool promote = (olh.get_epoch() > prev_epoch) ||
        (olh.get_epoch() == prev_epoch &&
            olh.get_entry().key.instance >= op.key.instance);
    const bool epoch_collision = olh.get_epoch() == prev_epoch;

    // 已建头需要验证请求仍属于这一代逻辑头。
    if (olh_found) {
      const string &olh_tag = olh.get_tag();
      // 标签不符且旧头未待清理时取消，避免旧请求改写新头。
      if (op.olh_tag != olh_tag) {
        if (!olh.pending_removal()) {
          CLS_LOG(5, "NOTICE: op.olh_tag (%s) != olh.tag (%s)", op.olh_tag.c_str(), olh_tag.c_str());
          return -ECANCELED;
        }
        /* if pending removal, this is a new olh instance */
        // 待清理的旧头可以由新身份接替。
        olh.set_tag(op.olh_tag);
      }
      if (epoch_collision) {
        auto const &s_key = op.key.to_string();
        CLS_LOG(1, "NOTICE: versioned epoch collision (%lu) for object %s", prev_epoch, s_key.c_str());
      }
      // 只有本次胜出且已有有效目标，才需要考虑降级原目标。
      if (promote && olh.exists()) {
        rgw_bucket_olh_entry &olh_entry = olh.get_entry();
        /* found olh, previous instance is no longer the latest, need to update */
        // 重复链接同一实例无需先清除其当前位。
        if (!(olh_entry.key == op.key)) {
          BIVerObjEntry old_obj(hctx, olh_entry.key);

          // 将原目标降为历史版本，写失败就停止切换。
          ret = old_obj.demote_current(header);
          if (ret < 0) {
            CLS_LOG(0, "ERROR: could not demote current on previous key ret=%d", ret);
            return ret;
          }
        }
      }
      // 接受链接后撤销原来的待清理状态。
      olh.set_pending_removal(false);
    } else {
      // 首次以空版本删除标记建头时，旧数据只迁移实例副本。
      bool instance_only = (op.key.instance.empty() && op.delete_marker);
      cls_rgw_obj_key key(op.key.name);
      uint64_t versioned_epoch = candidate_epoch;
      // 迁移旧普通项，同时取回它原有的排序纪元。
      ret = convert_plain_entry_to_versioned(hctx, key, promote, instance_only, header, versioned_epoch);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: convert_plain_entry_to_versioned ret=%d", ret);
        return ret;
      }
      // 首次建头使用请求的身份标签。
      olh.set_tag(op.olh_tag);
      // 空实例随后换位时需用迁移所得纪元定位旧键。
      if (op.key.instance.empty()) {
        obj.set_epoch(versioned_epoch);
      }
    }

    /* update the olh log */
    // 链接动作按本地操作时间入组，与候选版本的排序纪元分开。
    olh.update_log(CLS_RGW_OLH_OP_LINK_OLH, op.op_tag, op.key, op.delete_marker, now_epoch);
    // 替换数据时在链接之后追加移除实例动作。
    if (removing) {
      olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
    }

    // 只有胜出的版本才改写逻辑头指向。
    if (promote) {
      olh.update(op.key, op.delete_marker);
    }
    // 接受链接后将头标为存在，即便目标是删除标记。
    olh.set_exists(true);

    /* write the instance and list entries */
    // 先写实例和列表副本，按竞争结果决定是否设置当前位。
    ret = obj.write(olh.get_epoch(), promote, header);
    if (ret < 0) {
      return ret;
    }

    // 再保存逻辑头及本次待回放动作。
    ret = olh.write(header);
  } else {
    // 较旧请求仍写入其排序位置，但不要求提升为当前版本。
    ret = obj.write(candidate_epoch, false, header);
    if (ret < 0) {
      return ret;
    }

    // no point here in adding CLS_RGW_OLH_OP_LINK_OLH to the pending log as we know that
    // the epoch is already stale compared to the current - so no point in applying it;

    // 对旧请求，需清理数据就记录移除动作，否则登记为过期。
    if (removing) {
      olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
    } else {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, false, now_epoch);
    }
    // 保留原头指向，只保存新增的回放信息。
    ret = olh.write(header);
  }

  // 两条路径都必须在头写成功后才能继续记录同步事件。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to update olh ret=%d", ret);
    return ret;
  }

  // 未请求桶日志时，仅在记录重分片增量期间额外写头。
  if (!op.log_op) {
    return write_header_while_logrecord(hctx, header);
  }

  // 暂停同步也要保留重分片计数的更新路径。
  if (header.syncstopped) {
    return write_header_while_logrecord(hctx, header);
  }

  rgw_bucket_dir_entry& entry = obj.get_dir_entry();

  rgw_bucket_entry_ver ver;
  // 同步事件携带本次候选纪元，即使它没有成为当前头。
  ver.epoch = candidate_epoch;

  string *powner = NULL;
  string *powner_display_name = NULL;

  // 删除标记需要在日志中附带所有者及显示名。
  if (op.delete_marker) {
    powner = &entry.meta.owner;
    powner_display_name = &entry.meta.owner_display_name;
  }

  // 区分普通链接与删除标记链接，两者都带版本化操作标志。
  RGWModifyOp operation = (op.delete_marker ? CLS_RGW_OP_LINK_OLH_DM : CLS_RGW_OP_LINK_OLH);
  // 日志记录修改时间和访问区域，写失败时直接返回错误，跳过分片头回写。
  ret = log_index_operation(hctx, op.key, operation, op.op_tag,
                            entry.meta.mtime, ver,
                            CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker, op.bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP,
                            powner, powner_display_name, &op.zones_trace);
  if (ret < 0)
    return ret;

  // 写回推进后的最大日志编号并递增分片版本。
  return write_bucket_header(hctx, &header); /* updates header version */
}

// 将完成操作更新的实例元数据同步到枚举副本，保留现有头指向。
static int rgw_bucket_refresh_instance(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  rgw_cls_refresh_instance_op op;
  auto iter = in->cbegin();
  try {
    // 请求需要提供待刷新的实例键。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 取得分片头，以便写入时同步维护重分片状态。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // 正在切换或增量过多时不执行刷新。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  rgw_bucket_dir_entry entry;
  string idx;
  // 用实际实例中的大小、修改时间等覆盖旧列表内容。
  rc = read_key_entry(hctx, op.key, &idx, &entry);
  // 实例已删除时按无需刷新返回成功，避免重建旧版本。
  if (rc == -ENOENT) {
    CLS_LOG(10, "%s: no instance entry for key=%s, nothing to refresh",
            __func__, op.key.to_string().c_str());
    return 0;
  }
  // 其他读取错误无法证明实例已消失，原样返回给调用方。
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: read_key_entry key=%s rc=%d",
            __func__, op.key.to_string().c_str(), rc);
    return rc;
  }

  /*
   * Only versioned instances have a separate list entry. complete_op
   * refreshes this instance's data entry (size/etag/mtime), but the
   * bucket version listing reads the list entry, so copy the refreshed
   * data entry into it and leave the data entry untouched. No OLH
   * change and no stats change; complete_op already accounted the size
   * delta.
   */
  // 普通对象没有单独的版本列表副本。
  if (!(entry.flags & rgw_bucket_dir_entry::FLAG_VER)) {
    CLS_LOG(10, "%s: key=%s is not a versioned instance, skipping",
            __func__, op.key.to_string().c_str());
    return 0;
  }

  string list_idx;
  // 按原排序纪元定位，刷新不会移动版本位置。
  get_list_index_key(entry, &list_idx);
  // 两键不同才复制，完成阶段已更新统计，这里不再计费。
  if (idx != list_idx) {
    rc = write_entry(hctx, entry, list_idx, header);
    if (rc < 0) {
      CLS_LOG(0, "ERROR: %s: write_entry key=%s rc=%d",
              __func__, op.key.to_string().c_str(), rc);
      return rc;
    }
  }

  // 版本化刷新以写回分片头结束。
  return write_bucket_header(hctx, &header); /* updates header version */
}

// 撤下指定版本，必要时让下一个同名版本接替逻辑头。
static int rgw_bucket_unlink_instance(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  string olh_data_idx;
  string instance_idx;

  // decode request
  rgw_cls_unlink_instance_op op;
  auto iter = in->cbegin();
  try {
    // 请求解码失败时不执行任何解链操作。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_rm_obj_instance_op(): failed to decode request\n");
    return -EINVAL;
  }

  CLS_LOG(20, "%s: op_tag=%s key=%s olh_epoch=%lu", __func__,
          op.op_tag.c_str(), op.key.to_string().c_str(), op.olh_epoch);

  cls_rgw_obj_key dest_key = op.key;

  struct rgw_bucket_dir_header header;
  // 读取分片头以检查当前写入条件。
  int ret = read_bucket_header(hctx, &header);
  if (ret < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_unlink_instance(): failed to read header\n");
    return ret;
  }

  // 在读取和改写实例前阻止受限的重分片操作。
  ret = guard_bucket_resharding(hctx, header);
  if (ret < 0) {
    return ret;
  }

  BIVerObjEntry obj(hctx, dest_key);
  BIOLHEntry olh(hctx, dest_key);

  // 必须先定位要移除的版本，缺失也会把错误返回调用方。
  ret = obj.init();
  if (ret < 0) {
    if (ret != -ENOENT) {
      CLS_LOG(0, "ERROR: obj.init() returned ret=%d", ret);
    }
    return ret;
  }

  bool olh_found;
  // 逻辑头缺失和读取失败分别进入迁移路径与错误路径。
  ret = olh.init(&olh_found);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: olh.init() returned ret=%d", ret);
    return ret;
  }

  // 本地纳秒时间用于日志分组，外部非零纪元优先用于排序判断。
  uint64_t now_epoch = duration_cast<std::chrono::nanoseconds>(real_clock::now().time_since_epoch()).count();
  uint64_t candidate_epoch = op.olh_epoch ? op.olh_epoch : now_epoch;

  // 回传这次解链使用的候选纪元。
  encode(candidate_epoch, *out);
  CLS_LOG(20, "%s: key=%s olh_epoch=%lu candidate_epoch=%lu",
          __func__, op.key.to_string().c_str(), op.olh_epoch, candidate_epoch);

  // 尚未建头时先把普通数据转换成可按版本处理的条目。
  if (!olh_found) {
    bool instance_only = false;
    cls_rgw_obj_key key(dest_key.name);
    // 默认把旧版本排在本次操作之前，迁移读到旧数据时会改用其修改时间。
    uint64_t versioned_epoch = candidate_epoch - 1;
    // 转换时生成枚举副本，供后续寻找接替者。
    ret = convert_plain_entry_to_versioned(hctx, key, true, instance_only, header, versioned_epoch);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: convert_plain_entry_to_versioned ret=%d", ret);
      return ret;
    }
    // 用目标与请求标签初始化逻辑头，保留迁移得到的原排序位置。
    olh.update(dest_key, false);
    olh.set_tag(op.olh_tag);

    obj.set_epoch(versioned_epoch);
  }

  // op.olh_epoch is provided (> 0) in the case when a remote epoch is coming in as the result of multisite sync;
  // 先只检查候选纪元，头的最终纪元由接替版本决定。
  if (olh.start_modify(candidate_epoch, false)) {
    rgw_bucket_olh_entry &olh_entry = olh.get_entry();
    cls_rgw_obj_key &olh_key = olh_entry.key;
    CLS_LOG(20, "%s: updating olh log: existing olh entry: %s[%s] (delete_marker=%d)", __func__,
            olh_key.name.c_str(), olh_key.instance.c_str(), olh_entry.delete_marker);

    // 只有移除当前目标才需要重新选择头指向。
    if (olh_key == dest_key) {
      /* this is the current head, need to update the OLH! */
      cls_rgw_obj_key next_key;
      bool found = false;
      // 从旧排序键之后寻找同名的下一版本，查找失败不能当作已无版本。
      ret = obj.find_next_key(&next_key, &found);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: obj.find_next_key() returned ret=%d", ret);
        return ret;
      }

      // 有候选时再读其实例副本以确定真实标志和纪元。
      if (found) {
        BIVerObjEntry next(hctx, next_key);
        ret = next.init();
        if (ret < 0) {
          CLS_LOG(0, "ERROR: next.init() returned ret=%d", ret);
          return ret;
        }

        uint64_t next_epoch = next.get_dir_entry().versioned_epoch;
        // 保留接替者原排序纪元，并在两个副本上设为当前。
        ret = next.write(next_epoch, true, header);
        if (ret < 0) {
          CLS_LOG(0, "ERROR: next.write() returned ret=%d", ret);
          return ret;
        }

        CLS_LOG(20, "%s: updating olh log: link olh -> %s[%s] (is_delete=%d)", __func__,
                next_key.name.c_str(), next_key.instance.c_str(), (int) next.is_delete_marker());

        // 接替者也可能是删除标记，需将此属性一并转交。
        olh.update(next_key, next.is_delete_marker());
        // 回放日志记录新目标，头自身采用接替者的纪元。
        olh.update_log(CLS_RGW_OLH_OP_LINK_OLH, op.op_tag, next_key, next.is_delete_marker(), now_epoch);
        // use the next entry's versioned_epoch in the olh entry since it's the new head now
        olh.set_epoch(next_epoch);
      } else {
        // next_key is empty, but we need to preserve its name in case this entry
        // gets resharded, because this key is used for hash placement
        // 没有接替者时只保留名称，清除实例和删除标志。
        next_key.name = dest_key.name;
        olh.update(next_key, false);
        // 仅在头还没有纪元时填入本次候选值。
        if (olh.get_epoch() == 0) {
          olh.set_epoch(candidate_epoch);
        }
        // 记录解链并标为待清理，让回放方能先消费日志。
        olh.update_log(CLS_RGW_OLH_OP_UNLINK_OLH, op.op_tag, next_key, false, now_epoch);
        olh.set_exists(false);
        olh.set_pending_removal(true);
      }
    }

    // 数据实例留给后续回放删除，删除标记则由本方法清除。
    if (!obj.is_delete_marker()) {
      olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
    } else {
      // 标记没有数据对象要移除，登记过期动作即可。
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, true, now_epoch);

      /* this is a delete marker, it's our responsibility to remove its
       * instance entry */
      // 删除标记仍有点查键，必须在此显式移除。
      ret = obj.unlink(header, op.key);
      if (ret < 0) {
        return ret;
      }
    }

    // 无论是否改变头指向，都撤下目标的枚举副本。
    ret = obj.unlink_list_entry(header);
    if (ret < 0) {
      return ret;
    }
  }
  else {
    // 较旧的解链请求也要撤掉原列表项，但不能改选当前头。
    ret = obj.unlink_list_entry(header);
    if (ret < 0) {
      return ret;
    }

    // 旧请求命中删除标记时只保存过期动作并提前返回。
    if (obj.is_delete_marker()) {
      olh.update_log(CLS_RGW_OLH_OP_STALE, op.op_tag, op.key, true, now_epoch);

      // 此处写头的结果直接作为方法结果，不再写桶同步日志。
      ret = olh.write(header);
      if (ret < 0) {
        CLS_LOG(0, "ERROR: failed to update olh ret=%d", ret);
      }

      return ret;
    }

    // 旧数据实例仍需留下待回放的移除动作。
    olh.update_log(CLS_RGW_OLH_OP_REMOVE_INSTANCE, op.op_tag, op.key, false, now_epoch);
  }

  // 保存新的指向及待处理日志，失败则停止后续同步记账。
  ret = olh.write(header);
  if (ret < 0) {
    return ret;
  }

  // 未要求同步日志时按重分片记录状态决定是否写分片头。
  if (!op.log_op) {
    return write_header_while_logrecord(hctx, header);
  }

  // 暂停同步时也只保存必要的增量计数。
  if (header.syncstopped) {
    return write_header_while_logrecord(hctx, header);
  }

  rgw_bucket_entry_ver ver;
  // 同步端收到解链请求的候选纪元，可能不同于接替者纪元。
  ver.epoch = candidate_epoch;

  real_time mtime = obj.mtime(); /* mtime has no real meaning in
                                  * instance removal context */
  // 日志写失败时内存中的最大游标可能已推进，但本次不会再写回分片头。
  ret = log_index_operation(hctx, op.key, CLS_RGW_OP_UNLINK_INSTANCE, op.op_tag,
                            mtime, ver,
                            CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker,
                            op.bilog_flags | RGW_BILOG_FLAG_VERSIONED_OP, NULL, NULL, &op.zones_trace);
  if (ret < 0)
    return ret;

  // 回写日志进度并生成新的分片头版本。
  return write_bucket_header(hctx, &header); /* updates header version */
}

// 按纪元分页读取指定逻辑头中等待回放的动作组。
static int rgw_bucket_read_olh_log(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_read_olh_log_op op;
  auto iter = in->cbegin();
  try {
    // 解析排他游标、头标签和是否保留过期动作。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_read_olh_log(): failed to decode request\n");
    return -EINVAL;
  }

  // 逻辑头按名称共享，拒绝带实例的查询。
  if (!op.olh.instance.empty()) {
    CLS_LOG(1, "bad key passed in (non empty instance)");
    return -EINVAL;
  }

  rgw_bucket_olh_entry olh_data_entry;
  string olh_data_key;
  // 构造共享头键并读取日志所在的完整记录。
  encode_olh_data_key(op.olh, &olh_data_key);
  int ret = read_index_entry(hctx, olh_data_key, &olh_data_entry);
  // 缺键仍进入标签比较，其他读错直接返回。
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  // 标签不同表示请求所依据的头已失效，取消读取。
  if (olh_data_entry.tag != op.olh_tag) {
    CLS_LOG(1, "NOTICE: %s: olh_tag_mismatch olh_data_entry.tag=%s op.olh_tag=%s", __func__, olh_data_entry.tag.c_str(), op.olh_tag.c_str());
    return -ECANCELED;
  }

  rgw_cls_read_olh_log_ret op_ret;

#define MAX_OLH_LOG_ENTRIES 1000
  // 分页上限按纪元组数计算，每组可以含多条动作。
  map<uint64_t, vector<rgw_bucket_olh_log_entry> >& log = olh_data_entry.pending_log;

  // 这里未先判空就访问首组，只有首组晚于游标且总组数未超限时才整批复制。
  if (log.begin()->first > op.ver_marker && log.size() <= MAX_OLH_LOG_ENTRIES) {
    op_ret.log = log;
    op_ret.is_truncated = false;
  } else {
    // 其他情况从严格大于已读纪元的位置续读。
    auto iter = log.upper_bound(op.ver_marker);

    // 一次复制完整的纪元组，避免把同一组拆到两页。
    for (int i = 0; i < MAX_OLH_LOG_ENTRIES && iter != log.end(); ++i, ++iter) {
      op_ret.log[iter->first] = iter->second;
    }
    // 是否截断由过滤过期动作前的迭代位置决定。
    op_ret.is_truncated = (iter != log.end());
  }

  // this is for backward compatibility
  // 旧调用方未要求过期动作时，仅从响应副本中剔除它们。
  if (!op.get_stales) {
    auto iter = op_ret.log.begin();
    // 逐组移除过期记录，整组为空时使用删除返回的下一位置。
    while (iter != op_ret.log.end()) {
      std::erase_if(iter->second, [](const auto& e) { return e.op == CLS_RGW_OLH_OP_STALE; });
      if (iter->second.empty()) {
        iter = op_ret.log.erase(iter);
      } else {
        ++iter;
      }
    }
  }

  // 编码剩余动作及截断状态，原头日志仍需另行裁剪。
  encode(op_ret, *out);

  return 0;
}

// 按回放方确认的纪元裁剪待处理日志，保留更晚的组。
static int rgw_bucket_trim_olh_log(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_trim_olh_log_op op;
  auto iter = in->cbegin();
  try {
    // 解析待确认的头身份和包含在内的截止纪元。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_trim_olh_log(): failed to decode request\n");
    return -EINVAL;
  }

  // 不允许按单个版本裁剪共享头日志。
  if (!op.olh.instance.empty()) {
    CLS_LOG(1, "bad key passed in (non empty instance)");
    return -EINVAL;
  }

  /* read olh entry */
  rgw_bucket_olh_entry olh_data_entry;
  string olh_data_key;
  // 先按名称读出包含全部待办动作的逻辑头。
  encode_olh_data_key(op.olh, &olh_data_key);
  int ret = read_index_entry(hctx, olh_data_key, &olh_data_entry);
  // 缺失时仍会核对默认条目的标签，其他错误中止请求。
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  // 防止此前一代头的确认误删新头的待办。
  if (olh_data_entry.tag != op.olh_tag) {
    CLS_LOG(1, "NOTICE: %s: olh_tag_mismatch olh_data_entry.tag=%s op.olh_tag=%s", __func__, olh_data_entry.tag.c_str(), op.olh_tag.c_str());
    return -ECANCELED;
  }

  /* remove all versions up to and including ver from the pending map */
  auto& log = olh_data_entry.pending_log;
  auto liter = log.begin();
  // 从最早纪元起删除所有不晚于确认点的组。
  while (liter != log.end() && liter->first <= op.ver) {
    auto rm_iter = liter;
    // 先取得下一组位置，避免删除后使用失效迭代器。
    ++liter;
    log.erase(rm_iter);
  }

  struct rgw_bucket_dir_header header;
  // 裁剪尚在内存中，写入前还需获取分片状态。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s(): failed to read header\n", __func__);
    return rc;
  }

  // 重分片受限时直接退出，尚未改写持久记录。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  /* write the olh data entry */
  // 裁剪只回写逻辑头，记录阶段虽会追加增量，本方法没有另写分片头保存计数。
  ret = write_entry(hctx, olh_data_entry, olh_data_key, header);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: write_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  return 0;
}

// 按身份清理逻辑头，并检查名称位置能否一同删除。
static int rgw_bucket_clear_olh(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bucket_clear_olh_op op;
  auto iter = in->cbegin();
  try {
    // 请求必须能解出名称和预期的逻辑头标签。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: rgw_bucket_clear_olh(): failed to decode request\n");
    return -EINVAL;
  }

  // 拒绝用具体实例键清理所有版本共享的头。
  if (!op.key.instance.empty()) {
    CLS_LOG(1, "bad key passed in (non empty instance)");
    return -EINVAL;
  }

  struct rgw_bucket_dir_header header;
  // 读取分片状态供两次删除共用。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s(): failed to read header\n", __func__);
    return rc;
  }

  // 重分片保护生效时保留原有头和名称键。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  /* read olh entry */
  rgw_bucket_olh_entry olh_data_entry;
  string olh_data_key, olh_sub_ver;
  // 从共享头键取得当前身份，缺键以外的错误立即返回。
  encode_olh_data_key(op.key, &olh_data_key);
  int ret = read_index_entry(hctx, olh_data_key, &olh_data_entry);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: read_index_entry() olh_key=%s ret=%d", olh_data_key.c_str(), ret);
    return ret;
  }

  // 标签变化时取消清理，防止迟到的操作删除重建的头。
  if (olh_data_entry.tag != op.olh_tag) {
    CLS_LOG(1, "NOTICE: %s: olh_tag_mismatch olh_data_entry.tag=%s op.olh_tag=%s", __func__, olh_data_entry.tag.c_str(), op.olh_tag.c_str());
    return -ECANCELED;
  }

  // 先移除逻辑头本身，并在需要时记录增量墓碑。
  ret = remove_entry(hctx, olh_data_key, olh_data_entry.key, header);
  if (ret < 0) {
    CLS_LOG(1, "NOTICE: %s: can't remove key %s ret=%d", __func__, olh_data_key.c_str(), ret);
    return ret;
  }

  rgw_bucket_dir_entry plain_entry;

  /* read plain entry, make sure it's a versioned place holder */
  // 直接检查名称位置的原始条目，不能沿占位项转到实例区。
  ret = read_index_entry(hctx, op.key.name, &plain_entry);
  // 名称键已不存在时无需二次删除。
  if (ret == -ENOENT) {
    /* we're done, no entry existing */
    return 0;
  }
  if (ret < 0) {
    CLS_LOG(0, "ERROR: read_index_entry key=%s ret=%d", op.key.name.c_str(), ret);
    return ret;
  }

  // 新写入的普通对象不带占位标志，必须保留。
  if ((plain_entry.flags & rgw_bucket_dir_entry::FLAG_VER_MARKER) == 0) {
    /* it's not a version marker, don't remove it */
    return 0;
  }

  // 确认仍为版本占位项后才删除名称键。
  ret = remove_entry(hctx, op.key.name, plain_entry.key, header);
  if (ret < 0) {
    CLS_LOG(1, "NOTICE: %s: can't remove key %s ret=%d", __func__, op.key.name.c_str(), ret);
    return ret;
  }

  return 0;
}

// 依据上层核查对象后的建议修复索引，重新核对版本与在途标签。
int rgw_dir_suggest_changes(cls_method_context_t hctx,
			    bufferlist *in, bufferlist *out)
{
  const ConfigValues& conf = cls_get_config_values(hctx);
  const object_info_t& oi = cls_get_object_info(hctx);

  // bucket index transaction instrumentation
  const bool bitx_inst =
    conf.rgw_bucket_index_transaction_instrumentation;

  CLS_LOG_BITX(bitx_inst, 10, "ENTERING %s for object oid=%s key=%s",
	       __func__, oi.soid.oid.name.c_str(), oi.soid.get_key().c_str());

  bufferlist header_bl;
  rgw_bucket_dir_header header;
  // 仅在分类统计发生变化时安排末尾写头。
  bool header_changed = false;

  // 一批建议共享同一份分片统计及同步状态。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // 先执行重分片保护，避免只应用部分建议后才发现禁止写入。
  rc = guard_bucket_resharding(hctx, header);
  if (rc < 0) {
    return rc;
  }

  // 读取待办操作过期配置作为分片未指定超时时的后备值。
  const uint64_t config_op_expiration =
    conf.rgw_pending_bucket_index_op_expiration;

  // priority order -- 1) bucket header, 2) global config, 3) DEFAULT;
  // a value of zero indicates go down the list
  // 超时按秒解释，优先分片设置，其次配置，二者均为零才用内置默认值。
  timespan tag_timeout(
    std::chrono::seconds(
      header.tag_timeout ?
      header.tag_timeout :
      (config_op_expiration ?
       config_op_expiration :
       CEPH_RGW_DEFAULT_TAG_TIMEOUT)));
  CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: tag_timeout=%ld", __func__, tag_timeout.count());

  auto in_iter = in->cbegin();

  // 输入是连续的操作字节与目录项对，逐对读取至缓冲区末尾。
  while (!in_iter.end()) {
    __u8 op;
    rgw_bucket_dir_entry cur_change;
    rgw_bucket_dir_entry cur_disk;
    try {
      // 任一对解码不完整都使本次请求返回参数错误。
      decode(op, in_iter);
      decode(cur_change, in_iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG_BITX(bitx_inst, 1,
		   "ERROR: %s: failed to decode request", __func__);
      return -EINVAL;
    }

    bufferlist cur_disk_bl;
    // check if the log op flag is set and strip it from the op
    // 先取出同步日志开关，再保留操作码以选择删除或更新。
    bool log_op = (op & CEPH_RGW_DIR_SUGGEST_LOG_OP) != 0;
    op &= CEPH_RGW_DIR_SUGGEST_OP_MASK;

    string cur_change_key;
    // 依据建议中的名称和实例重建要复查的物理键。
    encode_obj_index_key(cur_change.key, &cur_change_key);

    CLS_LOG_BITX(bitx_inst, 10,
		 "INFO: %s: op=%c, cur_change_key=%s, cur_change.exists=%d",
		 __func__, op, escape_str(cur_change_key).c_str(), cur_change.exists);
    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: setting map entry at key=%s",
		 __func__, escape_str(cur_change_key).c_str());
    // 建议生成后可能已有并发完成，必须重读当前内容。
    int ret = cls_cxx_map_get_val(hctx, cur_change_key, &cur_disk_bl);
    // 缺键以外的读取错误在此转换为参数错误。
    if (ret < 0 && ret != -ENOENT) {
      CLS_LOG_BITX(bitx_inst, 20,
		   "ERROR: %s: accessing map, key=%s error=%d", __func__,
		   escape_str(cur_change_key).c_str(), ret);
      return -EINVAL;
    }

    // 已被其他操作删除的记录不按旧建议重建。
    if (ret == -ENOENT) {
      CLS_LOG_BITX(bitx_inst, 20,
		   "WARNING: %s: accessing map, key not found key=%s, continuing",
		   __func__, escape_str(cur_change_key).c_str());
      continue;
    }

    // 非空存储值必须能解出原统计和待办集合。
    if (cur_disk_bl.length()) {
      auto cur_disk_iter = cur_disk_bl.cbegin();
      try {
        decode(cur_disk, cur_disk_iter);
      } catch (ceph::buffer::error& error) {
        CLS_LOG_BITX(bitx_inst, 1, "ERROR: %s: failed to decode cur_disk",
		     __func__);
        return -EINVAL;
      }

      // remove any pending entries whose tag timeout has expired. until expiry,
      // these pending entries will prevent us from applying suggested changes
      // 对当前目录项用同一时间点判断各标签是否过期。
      real_time cur_time = real_clock::now();
      auto iter = cur_disk.pending_map.begin();
      // 每轮先推进迭代器，再决定是否删除刚检查的标签。
      while (iter != cur_disk.pending_map.end()) {
        auto cur_iter = iter++; // IMPORTANT, cur_iter might be invalidated
        // 严格超过登记时间加超时才从内存副本剔除，边界相等仍保留。
        if (cur_time > (cur_iter->second.timestamp + timespan(tag_timeout))) {
	  CLS_LOG_BITX(bitx_inst, 0,
		       "WARNING: %s: expired pending map entry for \"%s\" "
		       "(pending_state=%d, op=%s) expired and was removed",
		       __func__,
		       cur_iter->first.c_str(),
		       cur_iter->second.state,
		       modify_op_str(iter->second.op).c_str());
          cur_disk.pending_map.erase(cur_iter);
        }
      } // while
    } // if

    CLS_LOG_BITX(bitx_inst, 20,
		 "INFO: %s: op=%c cur_disk.pending_map.empty()=%d cur_disk.exists=%d "
		 "cur_disk.index_ver=%d cur_change.exists=%d cur_change.index_ver=%d",
		 __func__, op, cur_disk.pending_map.empty(), cur_disk.exists,
		 (int)cur_disk.index_ver, cur_change.exists,
		 (int)cur_change.index_ver);

    // 建议基于更旧的分片版本时跳过，不能倒退已完成的索引。
    if (cur_change.index_ver < cur_disk.index_ver) {
      // a pending on-disk entry was completed since this suggestion was made,
      // don't apply it yet. if the index really is inconsistent, the next
      // listing will get the latest version and resend the suggestion
      continue;
    }

    // 仍有未过期待办就暂缓修复，避免覆盖正在写入的对象。
    if (cur_disk.pending_map.empty()) {
      CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: cur_disk.pending_map is empty", __func__);
      // 原项计入过统计时，先从其原类别扣除条数和三种大小。
      if (cur_disk.exists) {
        rgw_bucket_category_stats& old_stats = header.stats[cur_disk.meta.category];
	CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: stats.num_entries: %ld -> %ld",
		     __func__, old_stats.num_entries, old_stats.num_entries - 1);
        old_stats.num_entries--;
        old_stats.total_size -= cur_disk.meta.accounted_size;
        old_stats.total_size_rounded -= cls_rgw_get_rounded_size(cur_disk.meta.accounted_size);
        old_stats.actual_size -= cur_disk.meta.size;
        header_changed = true;
      }
      // 更新路径按建议中的新类别重新入账。
      rgw_bucket_category_stats& stats = header.stats[cur_change.meta.category];

      // 按去除日志标志后的操作码分别执行修复。
      switch(op) {
      case CEPH_RGW_REMOVE:
	CLS_LOG_BITX(bitx_inst, 10,
		     "INFO: %s: CEPH_RGW_REMOVE name=%s encoded=%s",
		     __func__, escape_str(cur_change.key.to_string()).c_str(),
		     escape_str(cur_change_key).c_str());

	CLS_LOG_BITX(bitx_inst, 20,
		     "INFO: %s: removing map entry with key=%s",
		     __func__, escape_str(cur_change_key).c_str());
	// 删除原物理键，失败就终止本批操作。
	ret = remove_entry(hctx, cur_change_key, cur_change.key, header);
	if (ret < 0) {
	  CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: unable to remove key, key=%s, error=%d",
		       __func__, escape_str(cur_change_key).c_str(), ret);
	  return ret;
	}
        // 仅真实存在的旧对象在要求且允许同步时记录删除。
        if (log_op && cur_disk.exists && !header.syncstopped) {
          // 删除事件使用旧对象的标签、修改时间和版本。
          ret = log_index_operation(hctx, cur_disk.key, CLS_RGW_OP_DEL, cur_disk.tag, cur_disk.meta.mtime,
                                    cur_disk.ver, CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker, 0, NULL, NULL, NULL);
          if (ret < 0) {
            CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: failed to log operation ret=%d",
			 __func__, ret);
            return ret;
          }
        }
        break;
      case CEPH_RGW_UPDATE:
	CLS_LOG_BITX(bitx_inst, 10,
		     "INFO: %s: CEPH_RGW_UPDATE name=%s stats.num_entries: %ld -> %ld",
		     __func__, escape_str(cur_change.key.to_string()).c_str(),
		     stats.num_entries, stats.num_entries + 1);

        // 更新建议按新元数据重新统计，前面已撤销旧值。
        stats.num_entries++;
        stats.total_size += cur_change.meta.accounted_size;
        stats.total_size_rounded += cls_rgw_get_rounded_size(cur_change.meta.accounted_size);
        stats.actual_size += cur_change.meta.size;
        header_changed = true;
        // 记录此次修复所依据的分片头版本。
        cur_change.index_ver = header.ver;

	CLS_LOG_BITX(bitx_inst, 20,
		     "INFO: %s: setting map entry at key=%s",
		     __func__, escape_str(cur_change.key.to_string()).c_str());
        // 用建议值覆盖原键，增量或主键写入失败都向上传递。
        ret = write_entry(hctx, cur_change, cur_change_key, header);
        if (ret < 0) {
	  CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: unable to set value for key, key=%s, error=%d",
		       __func__, escape_str(cur_change_key).c_str(), ret);
	  return ret;
	}
        // 按本项日志标志和分片同步状态决定是否记录新增事件。
        if (log_op && !header.syncstopped) {
          // 日志使用修复后的版本，失败时不继续下一条建议。
          ret = log_index_operation(hctx, cur_change.key, CLS_RGW_OP_ADD, cur_change.tag, cur_change.meta.mtime,
                                    cur_change.ver, CLS_RGW_STATE_COMPLETE, header.ver, header.max_marker, 0, NULL, NULL, NULL);
          if (ret < 0) {
	    CLS_LOG_BITX(bitx_inst, 0, "ERROR: %s: failed to log operation ret=%d", __func__, ret);
            return ret;
          }
        }
        break;
      } // switch(op)
    } // if (cur_disk.pending_map.empty())
  } // while (!in_iter.end())

  // 统计曾发生变化才统一保存分片头，否则直接成功返回。
  if (header_changed) {
    CLS_LOG_BITX(bitx_inst, 10, "INFO: %s: bucket header changed, writing", __func__);
    // 写头失败作为整批建议的结果交还调用方。
    int ret = write_bucket_header(hctx, &header);
    if (ret < 0) {
      CLS_LOG_BITX(bitx_inst, 0,
		   "ERROR: %s: failed to write bucket header ret=%d",
		   __func__, ret);
    } else {
      CLS_LOG_BITX(bitx_inst, 10, "EXITING %s, returning %d", __func__, ret);
    }
    return ret;
  }

  CLS_LOG_BITX(bitx_inst, 10, "EXITING %s, returning 0", __func__);
  return 0;
} // rgw_dir_suggest_changes

// 删除对象时按请求保留特定前缀的扩展属性。
static int rgw_obj_remove(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_remove_op op;
  auto iter = in->cbegin();
  try {
    // 解析需要保留的前缀集合，格式错误不能继续删除。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  // 未指定保留范围时直接返回对象删除结果。
  if (op.keep_attr_prefixes.empty()) {
    return cls_cxx_remove(hctx);
  }

  map<string, bufferlist> attrset;
  // 删除前取得全部属性，缺对象以外的失败会中止操作。
  int ret = cls_cxx_getxattrs(hctx, &attrset);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_getxattrs() returned %d", __func__, ret);
    return ret;
  }

  map<string, bufferlist> new_attrs;
  // 每个前缀在有序属性表中独立定位起点。
  for (auto iter = op.keep_attr_prefixes.begin();
       iter != op.keep_attr_prefixes.end(); ++iter) {
    auto& check_prefix = *iter;

    // 从首个不小于前缀的属性名开始收集。
    for (auto aiter = attrset.lower_bound(check_prefix);
         aiter != attrset.end(); ++aiter) {
      const string& attr = aiter->first;

      // 超过匹配区间后后面的属性也不会再命中。
      if (attr.substr(0, check_prefix.size()) > check_prefix) {
        break;
      }

      // 用属性名做键合并重叠前缀选中的内容。
      new_attrs[attr] = aiter->second;
    }
  }

  CLS_LOG(20, "%s: removing object", __func__);
  // 完成筛选后才移除原对象，删除失败不尝试重建。
  ret = cls_cxx_remove(hctx);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_remove returned %d", __func__, ret);
    return ret;
  }

  // 没有实际命中的属性就让对象保持删除状态。
  if (new_attrs.empty()) {
    /* no data to keep */
    return 0;
  }

  // 非排他地创建空对象作为保留属性的载体。
  ret = cls_cxx_create(hctx, false);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_create returned %d", __func__, ret);
    return ret;
  }

  // 逐个恢复筛选后的属性，不恢复原数据内容。
  for (auto aiter = new_attrs.begin();
       aiter != new_attrs.end(); ++aiter) {
    const auto& attr = aiter->first;

    // 任一属性写失败都结束本次方法并交回错误。
    ret = cls_cxx_setxattr(hctx, attr.c_str(), &aiter->second);
    CLS_LOG(20, "%s: setting attr: %s", __func__, attr.c_str());
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_setxattr (attr=%s) returned %d", __func__, attr.c_str(), ret);
      return ret;
    }
  }

  return 0;
}

// 把 PG 最近的用户版本编码为调用方指定的扩展属性。
static int rgw_obj_store_pg_ver(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_store_pg_ver_op op;
  auto iter = in->cbegin();
  try {
    // 属性名来自请求，解码失败时不能确定写入目标。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  bufferlist bl;
  // 从当前 PG 读取版本，以无符号 64 位整数的编码保存。
  uint64_t ver = cls_current_version(hctx);
  encode(ver, bl);
  // 属性写入失败直接返回，输出缓冲区不携带版本。
  int ret = cls_cxx_setxattr(hctx, op.attr.c_str(), &bl);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_setxattr (attr=%s) returned %d", __func__, op.attr.c_str(), ret);
    return ret;
  }

  return 0;
}

// 用属性前缀的存在性作为同一复合操作的执行条件。
static int rgw_obj_check_attrs_prefix(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_check_attrs_prefix op;
  auto iter = in->cbegin();
  try {
    // 解出目标前缀和预期触发失败的存在状态。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  // 禁止空前缀无差别匹配所有属性。
  if (op.check_prefix.empty()) {
    return -EINVAL;
  }

  map<string, bufferlist> attrset;
  // 对象缺失按没有匹配属性继续，其余读取错误直接返回。
  int ret = cls_cxx_getxattrs(hctx, &attrset);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_getxattrs() returned %d", __func__, ret);
    return ret;
  }

  bool exist = false;

  // 从前缀的有序下界检查可能匹配的属性。
  for (auto aiter = attrset.lower_bound(op.check_prefix);
       aiter != attrset.end(); ++aiter) {
    const auto& attr = aiter->first;

    // 前缀部分已越过目标时结束扫描。
    if (attr.substr(0, op.check_prefix.size()) > op.check_prefix) {
      break;
    }

    exist = true;
  }

  // 开关为真时命中即取消，为假时缺失才取消。
  if (exist == op.fail_if_exist) {
    return -ECANCELED;
  }

  return 0;
}

// 按请求的比较方向和时间精度检查对象修改时间。
static int rgw_obj_check_mtime(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_obj_check_mtime op;
  auto iter = in->cbegin();
  try {
    // 解析比较类型、参考时间及是否保留纳秒。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  real_time obj_ut;
  // 只查询修改时间，不需要对象大小。
  int ret = cls_cxx_stat2(hctx, NULL, &obj_ut);
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_stat() returned %d", __func__, ret);
    return ret;
  }
  // 缺对象只进入日志分支，控制流仍会执行下方时间比较。
  if (ret == -ENOENT) {
    CLS_LOG(10, "object does not exist, skipping check");
  }

  ceph_timespec obj_ts = ceph::real_clock::to_ceph_timespec(obj_ut);
  ceph_timespec op_ts = ceph::real_clock::to_ceph_timespec(op.mtime);

  // 关闭高精度时双方都截到整秒，秒内差异不参与判定。
  if (!op.high_precision_time) {
    obj_ts.tv_nsec = 0;
    op_ts.tv_nsec = 0;
  }

  CLS_LOG(10, "%s: obj_ut=%lld.%06lld op.mtime=%lld.%06lld", __func__,
          (long long)obj_ts.tv_sec, (long long)obj_ts.tv_nsec,
          (long long)op_ts.tv_sec, (long long)op_ts.tv_nsec);

  bool check;

  // 对象时间固定为左操作数，分别支持相等及带或不带等号的大小比较。
  switch (op.type) {
  case CLS_RGW_CHECK_TIME_MTIME_EQ:
    check = (obj_ts == op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_LT:
    check = (obj_ts < op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_LE:
    check = (obj_ts <= op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_GT:
    check = (obj_ts > op_ts);
    break;
  case CLS_RGW_CHECK_TIME_MTIME_GE:
    check = (obj_ts >= op_ts);
    break;
  // 无法识别的比较类型属于请求错误。
  default:
    return -EINVAL;
  };

  // 已知条件不成立则返回取消，供上层区分条件冲突与参数错误。
  if (!check) {
    return -ECANCELED;
  }

  return 0;
}

// 按请求的索引种类读取一条原始记录，连同类型及物理键返回。
static int rgw_bi_get_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bi_get_op op;
  auto iter = in->cbegin();
  try {
    // 先解出索引类型和逻辑对象键。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  string idx;

  // 这里只接受普通、实例和逻辑头三种点查请求。
  switch (op.type) {
    case BIIndexType::Plain:
      // 普通键直接取名称，保留该位置的原始占位内容。
      idx = op.key.name;
      break;
    case BIIndexType::Instance:
      // 实例请求复用键选择规则，空实例仍会生成名称键。
      encode_obj_index_key(op.key, &idx);
      break;
    case BIIndexType::OLH:
      // 逻辑头忽略具体版本，按同名共享键读取。
      encode_olh_data_key(op.key, &idx);
      break;
    default:
      CLS_LOG(10, "%s: invalid key type encoding: %d",
	      __func__, int(op.type));
      return -EINVAL;
  }

  rgw_cls_bi_get_ret op_ret;

  rgw_cls_bi_entry& entry = op_ret.entry;

  // 回显请求类型和实际查询键，便于上层按类型解释原始值。
  entry.type = op.type;
  entry.idx = idx;

  // 直接读取编码数据，底层缺键或其他错误均返回调用方。
  int r = cls_cxx_map_get_val(hctx, idx, &entry.data);
  if (r < 0) {
      CLS_LOG(10, "%s: cls_cxx_map_get_val() returned %d", __func__, r);
      return r;
  }

  // 仅在读取成功时封装响应。
  encode(op_ret, *out);

  return 0;
}

// 按物理键回放单条变动，初次搬迁时由迁移方在同一复合操作中另行更新分类统计。
static int rgw_bi_put_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bi_put_op op;
  auto iter = in->cbegin();
  try {
    // 解码失败明确返回参数错误。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  rgw_cls_bi_entry& entry = op.entry;
  // 墓碑表示删除目标键，其他类型直接使用所携带的原值。
  if (entry.type == BIIndexType::ReshardDeleted) {
    // 删除结果仅用于报错日志，此分支没有把负值传到方法出口。
    int r = cls_cxx_map_remove_key(hctx, entry.idx);
    if (r < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_map_remove_key() returned r=%d", __func__, r);
    }
  } else {
    // 覆盖写同样只记录底层失败，最终仍返回零。
    int r = cls_cxx_map_set_val(hctx, entry.idx, &entry.data);
    if (r < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_map_set_val() returned r=%d", __func__, r);
    }
  }

  return 0;
}

// 在目标分片批量回放索引记录，并按是否已有旧值调整统计。
static int rgw_bi_put_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  rgw_cls_bi_put_entries_op op;
  try {
    auto iter = in->cbegin();
    // 输入包含原始条目集合以及是否先核算旧值的开关。
    decode(op, iter);
  } catch (const ceph::buffer::error&) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  // 按 OSD 单次请求允许的 OMAP 条目数限制输入规模。
  const size_t limit = cls_get_config_values(hctx).osd_max_omap_entries_per_request;
  // 超过上限返回请求过大，尚未读写目标分片。
  if (op.entries.size() > limit) {
    int r = -E2BIG;
    CLS_LOG(0, "ERROR: %s: got too many entries (%zu > %zu), returning %d",
            __func__, op.entries.size(), limit, r);
    return r;
  }

  rgw_bucket_dir_header header;
  // 取得目标分片的现有统计，后续增减在同一份头上完成。
  int r = read_bucket_header(hctx, &header);
  if (r < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return r;
  }

  // 目标分片自身受重分片保护时拒绝导入。
  r = guard_bucket_resharding(hctx, header);
  if (r < 0) {
    return r;
  }

  // 重分片增量回放开启此开关，先撤销初次搬迁可能已写入的旧值统计。
  if (op.check_existing) {
    // fetch any existing keys and decrement their stats before overwriting
    std::set<std::string> keys;
    // 用集合合并重复目标键，批量读取时每个旧值只取一次。
    for (const auto& entry : op.entries) {
      keys.insert(entry.idx);
    }

    std::map<std::string, ceph::buffer::list> vals;
    // 一次查回已有键，读取失败时不能继续推算统计差额。
    r = cls_cxx_map_get_vals_by_keys(hctx, keys, &vals);
    if (r < 0) {
      CLS_LOG(0, "ERROR: %s: cls_cxx_map_get_vals_by_keys() returned r=%d",
              __func__, r);
      return r;
    }

    // 对命中的每个旧值按原键判断编码类型。
    for (auto& [idx, data] : vals) {
      rgw_cls_bi_entry entry;
      entry.type = bi_type(idx);
      entry.idx = std::move(idx);
      entry.data = std::move(data);

      cls_rgw_obj_key key;
      RGWObjCategory category;
      rgw_bucket_category_stats stats;
      // 只有存在的实例或无标志且存在的普通对象参与统计。
      const bool account = entry.get_info(&key, &category, &stats);
      if (account) {
        // 在原类别中撤销旧大小与条数，避免覆盖时重复累计。
        auto& dest = header.stats[category];
        dest.total_size -= stats.total_size;
        dest.total_size_rounded -= stats.total_size_rounded;
        dest.num_entries -= stats.num_entries;
        dest.actual_size -= stats.actual_size;
      }
    } // foreach vals
  } // if op.check_existing

  // 普通写入按物理键汇集，墓碑单独执行删除。
  std::map<std::string, ceph::buffer::list> new_vals;

  // 逐项处理输入，统计按条目计算，写入映射按键去重。
  for (auto& entry : op.entries) {
    // 墓碑不提供新增统计，也不能作为普通值写入目标。
    if (entry.type == BIIndexType::ReshardDeleted) {
      r = cls_cxx_map_remove_key(hctx, entry.idx);
      // 单个删除失败只记录并继续，区别于后面的批量写失败。
      if (r < 0) {
        CLS_LOG(0, "WARNING: %s: cls_cxx_map_remove_key(%s) returned r=%d",
                __func__, entry.idx.c_str(), r);
      } // not fatal
      continue;
    }

    cls_rgw_obj_key key;
    RGWObjCategory category;
    rgw_bucket_category_stats stats;
    // 从新记录解出类别和统计贡献，逻辑头及版本列表副本不重复计费。
    const bool account = entry.get_info(&key, &category, &stats);
    if (account) {
      // 将符合计费条件的条目加入目标类别。
      auto& dest = header.stats[category];
      dest.total_size += stats.total_size;
      dest.total_size_rounded += stats.total_size_rounded;
      dest.num_entries += stats.num_entries;
      dest.actual_size += stats.actual_size;
    }

    // 转移原始编码，重复键不会覆盖已插入的映射值。
    new_vals.emplace(std::move(entry.idx), std::move(entry.data));
  }

  // 合并提交目标键值，失败时不再写头。
  r = cls_cxx_map_set_vals(hctx, &new_vals);
  if (r < 0) {
    CLS_LOG(0, "ERROR: %s: cls_cxx_map_set_vals() returned r=%d", __func__, r);
    return r;
  }

  // 写头结果交回 OSD，迁移方从共享队列取出完成句柄，等待完成并读取结果后释放。
  return write_bucket_header(hctx, &header);
}

/* The plain entries in the bucket index are divided into two regions
 * divided by the special entries that begin with 0x80. Those below
 * ("Low") are ascii entries. Those above ("High") bring in unicode
 * entries. This enum allows either or both regions to be listed in
 * list_plain_entries(). It's convenient that "Both" be in between the
 * others so we can use "<= Both" or ">= Both" logic.
 */
// 利用枚举顺序选择保留区之前、两侧或之后的普通记录。
enum class PlainEntriesRegion {
  Low, Both, High
};


/* Queries the omap for plain entries in the range of start_after_key
 * to end_key, non-inclusive. Both of those values must either be
 * before the "ugly namespace" or after it.
 *
 * Negative return values indicate errors. Non-negative return values
 * indicate number of entries retrieved. */
// 在普通键的一个连续区间内追加原始条目，并返回本次追加数量。
static int list_plain_entries_help(cls_method_context_t hctx,
				   const std::string& name_filter,
				   const std::string& start_after_key, // exclusive
				   const std::string& end_key, // exclusive
				   uint32_t max,
				   std::list<rgw_cls_bi_entry>* entries,
				   bool& end_key_reached,
				   bool& more)
{
  CLS_LOG(10, "Entered %s: name_filter=\"%s\", start_after_key=\"%s\", end_key=\"%s\", max=%d",
	  __func__, escape_str(name_filter).c_str(), escape_str(start_after_key).c_str(),
	  escape_str(end_key).c_str(), max);
  int count = 0;
  std::map<std::string, bufferlist> raw_entries;
  // 排除起点，以名称作底层前缀筛选，后面再核对完整对象名。
  int ret = cls_cxx_map_get_vals(hctx, start_after_key, name_filter, max,
				 &raw_entries, &more);
  CLS_LOG(20, "%s: cls_cxx_map_get_vals ret=%d, raw_entries.size()=%lu, more=%d",
	  __func__, ret, raw_entries.size(), more);
  if (ret < 0) {
    return ret;
  }

  // 单独报告是否碰到区间终点，和底层是否还有键分开。
  end_key_reached = false;
  // 按键序遍历，越过排他上界前才允许解码普通目录项。
  for (auto iter : raw_entries) {
    if (!end_key.empty() && iter.first >= end_key) {
      CLS_LOG(20, "%s: end key reached at \"%s\"",
	      __func__, escape_str(iter.first).c_str());
      // 已进入其他区间，清除本段续读标志并返回已收集数量。
      end_key_reached = true;
      more = false;
      return count;
    }

    rgw_bucket_dir_entry e;
    auto biter = iter.second.cbegin();
    try {
      // 从值中取得完整对象名，损坏的数据不能按普通记录返回。
      decode(e, biter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: %s: failed to decode buffer for plain bucket index entry \"%s\"",
	      __func__, escape_str(iter.first).c_str());
      return -EIO;
    }

    // 前缀命中可能包含更长名称，超过指定名称即结束精确筛选。
    if (!name_filter.empty() && e.key.name > name_filter) {
      CLS_LOG(20, "%s: due to filter \"%s\", skipping entry.idx=\"%s\" e.key.name=\"%s\"",
	      __func__,
	      escape_str(name_filter).c_str(),
	      escape_str(iter.first).c_str(),
	      escape_str(e.key.name).c_str());
      // skip the rest of the entries
      more = false;
      end_key_reached = true;
      return count;
    }

    // 保留原物理键和编码，供迁移方直接重放。
    rgw_cls_bi_entry entry;
    entry.type = BIIndexType::Plain;
    entry.idx = iter.first;
    entry.data = iter.second;

    // 向已有结果尾部追加，计数只包含本段新增记录。
    entries->push_back(entry);
    count++;

    CLS_LOG(20, "%s: adding entry %d entry.idx=\"%s\" e.key.name=\"%s\"",
	    __func__,
	    count,
            escape_str(entry.idx).c_str(),
	    escape_str(e.key.name).c_str());

    // 达到本段预算即返回，底层更多标志留给上层。
    if (count >= int(max)) {
      // NB: this looks redundant, but leave in for time being
      return count;
    }
  } // iter for loop

  return count;
} // list_plain_entries_help

/*
 * Lists plain entries in either or both regions, the region of those
 * beginning with an ASCII character or a non-ASCII character, which
 * surround the "ugly" namespace used by special entries for versioned
 * buckets.
 *
 * The entries parameter is not cleared and additional entries are
 * appended to it.
 */
// 将被内部索引隔开的两段普通键按需拼入同一页。
static int list_plain_entries(cls_method_context_t hctx,
                              const std::string& name_filter,
                              const std::string& marker,
                              uint32_t max,
                              std::list<rgw_cls_bi_entry>* entries,
                              bool* pmore,
			      const PlainEntriesRegion region = PlainEntriesRegion::Both)
{
  CLS_LOG(10, "entered %s: name_filter=\"%s\", marker=\"%s\", max=%d, "
	  "region=%d",
	  __func__, escape_str(name_filter).c_str(),
	  escape_str(marker).c_str(), max, static_cast<int>(region));
  int r = 0;
  bool end_key_reached = false;
  bool more = false;
  // 先记住已有条数，以便返回净新增量。
  const size_t start_size = entries->size();

  // 请求包含低段且游标未越界时，从游标读到保留段之前。
  if (region <= PlainEntriesRegion::Both && marker < BI_PREFIX_BEGIN) {
    // listing ascii plain namespace
    // 以保留字节作为排他上界，避免将日志解成目录项。
    int r = list_plain_entries_help(hctx, name_filter, marker,
				    BI_PREFIX_BEGIN, max,
				    entries, end_key_reached, more);
    CLS_LOG(20, "%s: first list_plain_entries_help r=%d, end_key_reached=%d, more=%d",
	    __func__, r, end_key_reached, more);
    if (r < 0) {
      return r;
    }

    // see if we're done for this call (there may be more for a later call)
    // 已满、尚未碰到上界或只需低段时，按当前进度返回。
    if (r >= int(max) || !end_key_reached || (!more && region == PlainEntriesRegion::Low)) {
      if (pmore) {
	*pmore = more;
      }

      return int(entries->size() - start_size);
    }

    // 只有尚余容量时才可能用高段补齐。
    max = max - r;
  }

  // 请求高段时取游标和末尾哨兵中较大者，避免回扫内部键。
  if (region >= PlainEntriesRegion::Both) {
    const std::string start_after_key = std::max(marker, BI_PREFIX_END);

    // listing non-ascii plain namespace
    // 高段没有额外右边界，仍沿用原名称过滤条件。
    r = list_plain_entries_help(hctx, name_filter, start_after_key, {}, max,
				entries, end_key_reached, more);
    CLS_LOG(20, "%s: second list_plain_entries_help r=%d, end_key_reached=%d, more=%d",
	    __func__, r, end_key_reached, more);
    if (r < 0) {
      return r;
    }
  }

  // 调用方需要续读信息时交回最后一段的扫描状态。
  if (pmore) {
    *pmore = more;
  }

  return int(entries->size() - start_size);
}

// 枚举实例点查区，支持指定对象并包含其空版本。
static int list_instance_entries(cls_method_context_t hctx,
				 const std::string& name, // filters entries for this obj
				 const std::string& marker,
				 uint32_t max,
                                 std::list<rgw_cls_bi_entry>* entries,
				 bool* pmore)
{
  CLS_LOG(20, "%s: entry name=\"%s\" marker=\"%s\" max=%d",
	  __func__, escape_str(name).c_str(),
	  escape_str(marker).c_str(), (int)max);

  // make first_instance_idx of the form \801000_[name]\00[instance]
  cls_rgw_obj_key key(name); // includes name, instance, and namespace, latter two empty
  string first_instance_idx;
  // 用空实例构造该对象可能拥有的最小实例键。
  encode_obj_versioned_data_key(key, &first_instance_idx);

  std::string start_after_key; // where we start after
  // 有名称时限定到该对象，无名称时从实例区前缀开始。
  if (!name.empty()) {
    start_after_key = first_instance_idx;
  } else {
    start_after_key = BI_PREFIX_CHAR;
    start_after_key.append(bucket_index_prefixes[BI_BUCKET_OBJ_INSTANCE_INDEX]);
  }

  // if a name was provided then it will be used to filter index
  // entries; otherwise will filter my the instance prefix
  // 先保存筛选范围，不能用后续分页游标替代这个前缀。
  std::string filter = start_after_key;

  // advance to marker if it's after our current start_after_key
  // 起点不能早于外部游标，也不能早于目标区间。
  start_after_key = std::max(start_after_key, marker);

  int count = 0;
  std::map<std::string, bufferlist> keys;
  bufferlist k;
  // 范围读取排除起点，先点查以免漏掉恰好位于下界的空版本。
  int ret = cls_cxx_map_get_val(hctx, start_after_key, &k);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }

  // we need to include the exact match if a filter (name) is
  // specified and the marker has not yet advanced (i.e., been set)
  // 只有起点并非已消费的游标时，才把命中的首项算入页内。
  bool found_first = (ret == 0) && (start_after_key != marker);
  if (found_first) {
    --max;
  }
  // 为首项预留容量后再获取后续键。
  if (max > 0) {
    ret = cls_cxx_map_get_vals(hctx, start_after_key, string(), max,
			       &keys, pmore);
    CLS_LOG(20, "%s: start_after_key=\"%s\" first_instance_idx=\"%s\" "
	    "keys.size()=%d",
	    __func__, escape_str(start_after_key).c_str(),
	    escape_str(first_instance_idx).c_str(), (int)keys.size());
    if (ret < 0) {
      return ret;
    }
  }
  // 把点查项合回有序结果，统一执行范围及名称校验。
  if (found_first) {
    keys[start_after_key] = std::move(k);
  }

  // 逐项保留实例类型、物理键和原始值。
  for (auto iter = keys.begin(); iter != keys.end(); ++iter) {
    rgw_cls_bi_entry entry;
    entry.type = BIIndexType::Instance;
    entry.idx = iter->first;
    entry.data = iter->second;

    // check if we're past the range of the prefix filter and if so,
    // we're done
    // 一旦不再匹配原前缀就结束实例段，即使后端还有别的索引。
    if (!filter.empty() && entry.idx.compare(0, filter.size(), filter) != 0) {
      /* we are skipping the rest of the entries */
      if (pmore) {
	*pmore = false;
      }
      return count;
    }

    CLS_LOG(20, "%s: entry.idx=\"%s\"",
	    __func__, escape_str(entry.idx).c_str());

    auto biter = entry.data.cbegin();

    rgw_bucket_dir_entry e;
    try {
      // 解码实例以核对对象名，坏值返回存储错误。
      decode(e, biter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: %s: failed to decode buffer (size=%d)",
	      __func__, entry.data.length());
      return -EIO;
    }

    // 限定名称时只接受完全同名的版本。
    if (!name.empty() && e.key.name != name) {
      /* we are skipping the rest of the entries */
      if (pmore) {
	*pmore = false;
      }
      return count;
    }

    // 追加通过检查的实例并累计本段条数。
    entries->push_back(entry);
    count++;
    start_after_key = entry.idx;
  }

  return count;
} // list_instance_entries

// 在逻辑头区按名称或游标收集共享头的原始记录。
static int list_olh_entries(cls_method_context_t hctx,
			    const std::string& name, // filters entries for this obj
			    const std::string& marker,
			    uint32_t max,
                            std::list<rgw_cls_bi_entry>* entries,
			    bool* pmore)
{
  CLS_LOG(20, "%s: entry name=\"%s\" marker=\"%s\" max=%d",
	  __func__, escape_str(name).c_str(),
	  escape_str(marker).c_str(), (int)max);

  // make first_instance_idx of the form \801000_[name]\00[instance]
  cls_rgw_obj_key key(name); // includes name, instance, and namespace, latter two empty
  std::string first_instance_idx;
  // 目标名称对应的头键本身也可能是首条结果。
  encode_olh_data_key(key, &first_instance_idx);

  std::string start_after_key;
  // 指定名称用完整头键作下界，否则以整个头区为范围。
  if (!name.empty()) {
    start_after_key = first_instance_idx;
  } else {
    start_after_key = BI_PREFIX_CHAR;
    start_after_key.append(bucket_index_prefixes[BI_BUCKET_OLH_DATA_INDEX]);
  }

  // if a name was provided then it will be used to filter index
  // entries; otherwise will filter my the olh prefix
  // 范围前缀保持不变，分页只推高排他起点。
  std::string filter = start_after_key;

  start_after_key = std::max(start_after_key, marker);

  int count = 0;
  std::map<std::string, bufferlist> keys;
  int ret;
  bufferlist k;
  // 先点查起点，弥补范围查询不包含起点的语义。
  ret = cls_cxx_map_get_val(hctx, start_after_key, &k);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }
    // we need to include the exact match if a filter (name) is
   // specified and the marker has not yet advanced (i.e., been set)
  // 与已返回的游标相同则不能重复加入本页。
  bool found_first = (ret == 0) && (start_after_key != marker);
  if (found_first) {
    --max;
  }
  // 首项已占用的名额不再分给后续范围扫描。
  if (max > 0) {
    ret = cls_cxx_map_get_vals(hctx, start_after_key, string(), max,
			       &keys, pmore);
    CLS_LOG(20, "%s: start_after_key=\"%s\", first_instance_idx=\"%s\", "
	    "keys.size()=%d",
	    __func__, escape_str(start_after_key).c_str(),
	    escape_str(first_instance_idx).c_str(), (int)keys.size());
    if (ret < 0) {
      return ret;
    }
  }
  // 将命中的首个逻辑头放回按物理键排序的结果。
  if (found_first) {
    keys[start_after_key] = std::move(k);
  }

  // 逐条构造可直接回放的逻辑头记录。
  for (auto iter = keys.begin(); iter != keys.end(); ++iter) {
    rgw_cls_bi_entry entry;
    entry.type = BIIndexType::OLH;
    entry.idx = iter->first;
    entry.data = iter->second;

    // check if we're past the range of the prefix filter and if so,
    // we're done
    // 离开筛选前缀就清除本段更多标志并返回。
    if (!filter.empty() && entry.idx.compare(0, filter.size(), filter) != 0) {
      if (pmore) {
	*pmore = false;
      }
      return count;
    }

    CLS_LOG(20, "%s: entry.idx=\"%s\"",
	    __func__, escape_str(entry.idx).c_str());

    auto biter = entry.data.cbegin();

    rgw_bucket_olh_entry e;
    try {
      // 按逻辑头格式解码以验证完整名称，不能套用目录项格式。
      decode(e, biter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: %s: failed to decode buffer (size=%d)",
	      __func__, entry.data.length());
      return -EIO;
    }

    // 名称过滤要求精确相等，避免将同前缀的其他头一并返回。
    if (!name.empty() && e.key.name != name) {
      /* we are skipping the rest of the entries */
      if (pmore) {
	*pmore = false;
      }
      return count;
    }

    // 只累计实际加入响应的逻辑头。
    entries->push_back(entry);
    count++;
    start_after_key = entry.idx;
  }

  return count;
} // list_olh_entries

// 从重分片增量区读出可直接应用于新分片的索引变更。
static int reshard_log_list_entries(cls_method_context_t hctx, const string& marker,
                                    uint32_t max, list<rgw_cls_bi_entry>& entries, bool *truncated)
{
  string start_key, end_key;
  start_key = BI_PREFIX_CHAR;
  start_key.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX]);

  // 保存纯前缀长度，后面据此从外层键还原原索引类型。
  string bi_type_marker = start_key;

  // 以下一段前缀作为不包含在内的终点。
  end_key = BI_PREFIX_CHAR;
  end_key.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX + 1]);

  // 外部游标只含原索引键，续读前补回增量区前缀。
  if (!marker.empty()) {
    start_key.append(marker);
  }

  map<string, bufferlist> keys;
  // 按排他起点读取，后端截断状态还需结合段边界修正。
  int ret = cls_cxx_map_get_vals(hctx, start_key, string(), max, &keys, truncated);
  CLS_LOG(20, "%s(): start_key=%s keys.size()=%d", __func__, escape_str(start_key).c_str(), (int)keys.size());
  if (ret < 0) {
    return ret;
  }

  map<string, bufferlist>::iterator iter;
  // 顺序检查物理键，进入后续区间即停止并清除截断标志。
  for (iter = keys.begin(); iter != keys.end(); ++iter) {
    if (iter->first.compare(end_key) >= 0) {
      if (truncated) {
        *truncated = false;
      }
      return 0;
    }

    rgw_cls_bi_entry entry;
    auto biter = iter->second.cbegin();
    try {
      // 解码外层条目，保留其中不含日志前缀的目标键。
      decode(entry, biter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: %s: failed to decode buffer for rgw_cls_bi_entry \"%s\"",
	      __func__, escape_str(iter->first).c_str());
      return -EIO;
    }
    // 墓碑类型必须保留，其他记录剥掉外层前缀后重新分类。
    if (entry.type != BIIndexType::ReshardDeleted)
      entry.type = bi_type(iter->first, bi_type_marker);

    CLS_LOG(20, "reshard_log_list_entries key=%s bl.length=%d\n", entry.idx.c_str(), (int)iter->second.length());

    // 将还原后的变更交给迁移方，原增量仍保留到显式裁剪。
    entries.push_back(entry);
  }
  return 0;
}

// 为重建分片统计分别扫描普通项和实例项，避免重复计算列表副本。
static int check_index(cls_method_context_t hctx,
		       const rgw_bucket_dir_header& existing_header,
		       rgw_bucket_dir_header *calc_header)
{
  // 计算头显式沿用原超时、版本及暂停状态，统计从新头开始累积。
  calc_header->tag_timeout = existing_header.tag_timeout;
  calc_header->ver = existing_header.ver;
  calc_header->syncstopped = existing_header.syncstopped;

  std::list<rgw_cls_bi_entry> entries;
  string start_obj;
  string filter_prefix;

#define CHECK_CHUNK_SIZE 1000
  bool more;

  // 每批最多扫描一千条普通记录，按上一批末键续读。
  do {
    // 合并普通键的两段范围，任一段失败都中止重算。
    int rc = list_plain_entries(hctx, filter_prefix, start_obj, CHECK_CHUNK_SIZE, &entries, &more);
    if (rc < 0) {
      return rc;
    }

    // 逐条还原元数据供分类汇总，坏值使重建失败。
    for (const auto & bientry : entries) {
      rgw_bucket_dir_entry entry;
      auto diter = bientry.data.cbegin();
      try {
        decode(entry, diter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR:check_index(): failed to decode entry, key=%s", bientry.idx.c_str());
        return -EIO;
      }

      // 仅统计存在且没有任何标志的普通对象，版本数据在实例区另算。
      if (entry.exists && entry.flags == 0) {
        rgw_bucket_category_stats& stats = calc_header->stats[entry.meta.category];
        stats.num_entries++;
        stats.total_size += entry.meta.accounted_size;
        stats.total_size_rounded += cls_rgw_get_rounded_size(entry.meta.accounted_size);
        stats.actual_size += entry.meta.size;
      }
      // 即使未计费也推进物理游标，避免下页重扫。
      start_obj = bientry.idx;
    }
    // 清空本批副本，防止追加式读取造成重复统计。
    entries.clear();
  } while (more);

  // 切换到实例区前清空普通键游标。
  start_obj = "";
  do {
    // 分批列出所有名称下的实例，读取失败就停止重算。
    int rc = list_instance_entries(hctx, filter_prefix, start_obj, CHECK_CHUNK_SIZE, &entries, &more);
    if (rc < 0) {
      return rc;
    }

    // 逐个解码实例记录，取出所属类别和两种原始大小。
    for (const auto & bientry : entries) {
      rgw_bucket_dir_entry entry;
      auto diter = bientry.data.cbegin();
      try {
        decode(entry, diter);
      } catch (ceph::buffer::error& err) {
        CLS_LOG(1, "ERROR:check_index(): failed to decode entry, key=%s", bientry.idx.c_str());
        return -EIO;
      }

      // 实例按存在位计费，历史版本也可能贡献空间。
      if (entry.exists) {
        rgw_bucket_category_stats& stats = calc_header->stats[entry.meta.category];
        stats.num_entries++;
        stats.total_size += entry.meta.accounted_size;
        stats.total_size_rounded += cls_rgw_get_rounded_size(entry.meta.accounted_size);
        stats.actual_size += entry.meta.size;
      }
      // 使用实例物理键续读并在下一批前释放本批记录。
      start_obj = bientry.idx;
    }
    entries.clear();
  } while (more);

  return 0;
}

// 用重新扫描得到的分类统计替换分片头。
int rgw_bucket_rebuild_index(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  rgw_bucket_dir_header existing_header;
  // 读取旧头以取得重建时需沿用的字段。
  int rc = read_bucket_header(hctx, &existing_header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: check_index(): failed to read header\n");
    return rc;
  }

  // 重建涉及写头，须先通过重分片检查。
  rc = guard_bucket_resharding(hctx, existing_header);
  if (rc < 0) {
    return rc;
  }

  rgw_bucket_dir_header calc_header;
  // 两轮扫描全部成功后才允许替换原头。
  rc = check_index(hctx, existing_header, &calc_header);
  if (rc < 0)
    return rc;

  // 写入的是计算头，未复制的字段不会自动从旧头合并。
  return write_bucket_header(hctx, &calc_header);
}


int rgw_bucket_check_index(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  rgw_cls_check_index_ret ret;
  int rc = read_bucket_header(hctx, &ret.existing_header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: check_index(): failed to read header\n");
    return rc;
  }

  rc = check_index(hctx, ret.existing_header, &ret.calculated_header);
  if (rc < 0)
    return rc;

  encode(ret, *out);

  return 0;
}


/* Lists all the entries that appear in a bucket index listing,
 * or list all the entries in reshardlog namespace.
 *
 * It may not be obvious why this function calls three other "segment"
 * functions (list_plain_entries (twice), list_instance_entries,
 * list_olh_entries) that each list segments of the index space rather
 * than just move a marker through the space from start to end. The
 * reason is that a name filter may be provided in the op, and in that
 * case most entries will be skipped over, and small segments within
 * each larger segment will be listed.
 *
 * Ideally, each of the three segment functions should be able to
 * handle a marker and filter, if either/both is provided,
 * efficiently. So, for example, if the marker is after the segment,
 * ideally return quickly rather than iterating through entries in the
 * segment.
 *
 * Additionally, each of the three segment functions, if successful,
 * is expected to return the number of entries added to the output
 * list as a non-negative value. As per usual, negative return values
 * indicate error conditions.
 */
// 按物理键区间列出桶索引，或单独返回重分片增量。
static int rgw_bi_list_op(cls_method_context_t hctx,
			  bufferlist* in,
			  bufferlist* out)
{
  CLS_LOG(10, "entered %s", __func__);
  // decode request
  rgw_cls_bi_list_op op;
  auto iter = in->cbegin();
  try {
    // 解出游标、名称过滤条件、条数上限及增量模式。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: %s: failed to decode request", __func__);
    return -EINVAL;
  }

  constexpr uint32_t MAX_BI_LIST_ENTRIES = 1000;
  // 每次响应至多一千条，较小的请求限额仍然有效。
  const uint32_t max = std::min(op.max, MAX_BI_LIST_ENTRIES);

  CLS_LOG(20, "%s: op.marker=\"%s\", op.name_filter=\"%s\", op.max=%u "
	  "max=%u, op.reshardlog=%d",
	  __func__, escape_str(op.marker).c_str(),
	  escape_str(op.name_filter).c_str(),
	  op.max, max, op.reshardlog);

  int ret;
  rgw_cls_bi_list_ret op_ret;

  // 增量模式只读取重分片日志，不拼接常规索引段。
  if (op.reshardlog) {
    ret = reshard_log_list_entries(hctx, op.marker, max,
				   op_ret.entries,
				   &op_ret.is_truncated);
    if (ret < 0) {
      return ret;
    }
    CLS_LOG(20, "%s: returning %lu entries, is_truncated=%d",
	    __func__, op_ret.entries.size(), op_ret.is_truncated);
    // 增量读取成功即编码返回，截断状态来自专用扫描。
    encode(op_ret, *out);
    return 0;
  }

  uint32_t count = 0;
  bool more = false;

  // 从保留段前的普通键开始，四个区间共享总页容量。
  ret = list_plain_entries(hctx, op.name_filter, op.marker, max,
			   &op_ret.entries, &more, PlainEntriesRegion::Low);
  if (ret < 0) {
    CLS_LOG(0, "ERROR: %s: list_plain_entries (low) returned ret=%d, "
	    "marker=\"%s\", filter=\"%s\", max=%d",
	    __func__, ret, escape_str(op.marker).c_str(),
	    escape_str(op.name_filter).c_str(), max);
    return ret;
  }

  // 以本段实际新增条数作为后续扣除的容量。
  count = ret;
  CLS_LOG(20, "%s: found %d plain ascii (low) entries, count=%u",
	  __func__, ret, count);

  // 前段没有待续读记录才进入实例段，保持全局键序。
  if (!more) {
    // 沿用同一外部游标，各段自行判断从何处开始。
    ret = list_instance_entries(hctx, op.name_filter, op.marker,
				max - count, &op_ret.entries, &more);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: list_instance_entries returned ret=%d",
	      __func__, ret);
      return ret;
    }

    count += ret;
    CLS_LOG(20, "%s: found %d instance entries, count=%u",
	    __func__, ret, count);
  }

  // 实例段读尽后再以余量枚举逻辑头。
  if (!more) {
    ret = list_olh_entries(hctx, op.name_filter, op.marker, max - count,
			   &op_ret.entries, &more);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: list_olh_entries returned ret=%d",
	      __func__, ret);
      return ret;
    }

    count += ret;
    CLS_LOG(20, "%s: found %d olh entries, count=%u", __func__, ret, count);
  }

  // 最后补入保留区之后的普通对象，避免漏掉非 ASCII 起始的名称。
  if (!more) {
    ret = list_plain_entries(hctx, op.name_filter, op.marker, max - count,
			     &op_ret.entries, &more,
			     PlainEntriesRegion::High);
    if (ret < 0) {
      CLS_LOG(0, "ERROR: %s: list_plain_entries (high) returned ret=%d, "
	      "marker=\"%s\", filter=\"%s\", max=%d",
	      __func__, ret, escape_str(op.marker).c_str(),
	      escape_str(op.name_filter).c_str(), max);
      return ret;
    }

    count += ret;
    CLS_LOG(20, "%s: found %d non-ascii (high) plain entries, count=%u",
	    __func__, ret, count);
  }

  // 底层还有记录或合并数量超限都要提示截断。
  op_ret.is_truncated = (count > max) || more;
  // 从尾部裁去超额条目，维持调用方要求的最大返回数。
  while (count > max) {
    op_ret.entries.pop_back();
    count--;
  }

  CLS_LOG(20, "%s: returning %lu entries, is_truncated=%d",
	  __func__, op_ret.entries.size(), op_ret.is_truncated);
  // 响应携带各条目的原始物理键，调用方可取末键续读。
  encode(op_ret, *out);

  return 0;
} // rgw_bi_list_op


// 将已存桶日志还原为同步事件，损坏的记录返回读取错误。
int bi_log_record_decode(bufferlist& bl, rgw_bi_log_entry& e)
{
  auto iter = bl.cbegin();
  try {
    decode(e, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode rgw_bi_log_entry");
    return -EIO;
  }
  return 0;
}


// 在指定日志编号区间内按序解码并同步调用消费函数。
static int bi_log_iterate_entries(cls_method_context_t hctx,
				  const string& marker,
				  const string& end_marker,
				  string& key_iter,
				  uint32_t max_entries,
				  bool *truncated,
				  int (*cb)(cls_method_context_t, const string&, rgw_bi_log_entry&, void *),
				  void *param)
{
  CLS_LOG(10, "bi_log_iterate_range");

  map<string, bufferlist> keys;
  string filter_prefix, end_key;
  uint32_t i = 0;
  string key;

  // 初始按无后续记录处理，底层读取可覆盖这个标志。
  if (truncated)
    *truncated = false;

  string start_after_key;
  // 首次读取为外部编号补齐日志前缀，再次读取直接使用完整物理键。
  if (key_iter.empty()) {
    key = BI_PREFIX_CHAR;
    key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
    key.append(marker);

    start_after_key = key;
  } else {
    start_after_key = key_iter;
  }

  // 未给结束编号时以下一索引段前缀限制范围。
  if (end_marker.empty()) {
    end_key = BI_PREFIX_CHAR;
    end_key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX + 1]);
  } else {
    // 指定结束编号时也要补回与起点相同的日志前缀。
    end_key = BI_PREFIX_CHAR;
    end_key.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
    end_key.append(end_marker);
  }

  CLS_LOG(10, "bi_log_iterate_entries start_after_key=%s end_key=%s",
	  start_after_key.c_str(), end_key.c_str());

  string filter;

  // 按排他起点取一批原始值，读取失败原样返回。
  int ret = cls_cxx_map_get_vals(hctx, start_after_key, filter, max_entries,
				 &keys, truncated);
  if (ret < 0)
    return ret;

  auto iter = keys.begin();
  // 空批没有可供消费的日志，也不更新完整键游标。
  if (iter == keys.end())
    return 0;

  uint32_t num_keys = keys.size();

  // 按物理顺序逐条检查终点后再解码。
  for (; iter != keys.end(); ++iter,++i) {
    const string& key = iter->first;
    rgw_bi_log_entry e;

    CLS_LOG(10, "bi_log_iterate_entries key=%s bl.length=%d", key.c_str(), (int)iter->second.length());

    // 严格大于结束键才停止，因此指定的结束编号也会参与消费。
    if (key.compare(end_key) > 0) {
      key_iter = key;
      if (truncated) {
        *truncated = false;
      }
      return 0;
    }

    // 解码失败时不将不完整事件交给回调。
    ret = bi_log_record_decode(iter->second, e);
    if (ret < 0)
      return ret;

    // 回调同步消费当前记录，负返回值立即终止扫描。
    ret = cb(hctx, key, e, param);
    if (ret < 0)
      return ret;

    // 正常读完一批后保存最后消费的完整键。
    if (i == num_keys - 1) {
      key_iter = key;
    }
  }

  return 0;
}

// 将当前日志复制到调用方提供的响应列表。
static int bi_log_list_cb(cls_method_context_t hctx, const string& key, rgw_bi_log_entry& info, void *param)
{
  list<rgw_bi_log_entry> *l = (list<rgw_bi_log_entry> *)param;
  l->push_back(info);
  return 0;
}

// 从外部编号之后列出一批日志，终点默认为日志区末尾。
static int bi_log_list_entries(cls_method_context_t hctx, const string& marker,
			   uint32_t max, list<rgw_bi_log_entry>& entries, bool *truncated)
{
  string key_iter;
  string end_marker;
  // 列表在本次遍历期间有效，回调直接向其追加结果。
  int ret = bi_log_iterate_entries(hctx, marker, end_marker,
                              key_iter, max, truncated,
                              bi_log_list_cb, &entries);
  return ret;
}

// 将分片操作日志和是否仍有后续事件一起返回同步端。
static int rgw_bi_log_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_bi_log_list_op op;
  try {
    // 解码失败时无法确定读取起点与容量。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_bi_log_list(): failed to decode entry\n");
    return -EINVAL;
  }

  cls_rgw_bi_log_list_ret op_ret;
  // 将请求的编号和限额传给日志遍历器，失败不编码部分结果。
  int ret = bi_log_list_entries(hctx, op.marker, op.max, op_ret.entries, &op_ret.truncated);
  if (ret < 0)
    return ret;

  // 成功响应含日志本身及截断标志。
  encode(op_ret, *out);

  return 0;
}

// 裁剪起始编号之后、结束编号以内的桶同步日志。
static int rgw_bi_log_trim(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_bi_log_trim_op op;
  try {
    // 解析外部起止编号，二者均不带内部前缀。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_bi_log_list(): failed to decode entry\n");
    return -EINVAL;
  }

  // 用日志区前缀和起始编号构造排他查找起点。
  string key_begin(1, BI_PREFIX_CHAR);
  key_begin.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
  key_begin.append(op.start_marker);

  string key_end;
  // 未指定终点时以下一区间开头作为范围删除的上界。
  if (op.end_marker.empty()) {
    key_end = BI_PREFIX_CHAR;
    key_end.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX + 1]);
  } else {
    key_end = BI_PREFIX_CHAR;
    key_end.append(bucket_index_prefixes[BI_BUCKET_LOG_INDEX]);
    key_end.append(op.end_marker);
    // cls_cxx_map_remove_range() expects one-past-end
    // 在结束编号后补零字节，将包含终点的要求转为半开区间。
    key_end.append(1, '\0');
  }

  // list a single key to detect whether the range is empty
  const size_t max_entries = 1;
  std::set<std::string> keys;
  bool more = false;

  // 只探测起点之后第一条实际存在的键，避免误删起点本身。
  int rc = cls_cxx_map_get_keys(hctx, key_begin, max_entries, &keys, &more);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_get_keys failed rc=%d", rc);
    return rc;
  }

  // 后续无键时返回无数据，供调用方判断裁剪结束。
  if (keys.empty()) {
    CLS_LOG(20, "range is empty key_begin=%s", key_begin.c_str());
    return -ENODATA;
  }

  const std::string& first_key = *keys.begin();
  // 首个候选已超过上界时不触及后续索引。
  if (key_end < first_key) {
    CLS_LOG(20, "listed key %s past key_end=%s", first_key.c_str(), key_end.c_str());
    return -ENODATA;
  }

  CLS_LOG(20, "listed key %s, removing through %s",
          first_key.c_str(), key_end.c_str());

  // 从首个命中键开始执行范围删除，上界本身保留。
  rc = cls_cxx_map_remove_range(hctx, first_key, key_end);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_remove_range failed rc=%d", rc);
    return rc;
  }
  return 0;
}

// 写入恢复同步事件，并重新允许后续操作记录桶日志。
static int rgw_bi_log_resync(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  rgw_bucket_dir_header header;
  // 使用现有分片头的版本和最大游标生成控制记录。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_complete_op(): failed to read header\n");
    return rc;
  }

  bufferlist bl;

  rgw_bi_log_entry entry;

  // 恢复事件以服务端当前时间直接记为已完成。
  entry.timestamp = real_clock::now();
  entry.op = RGWModifyOp::CLS_RGW_OP_RESYNC;
  entry.state = RGWPendingState::CLS_RGW_STATE_COMPLETE;

  string key;
  // 与对象操作沿用同一套日志编号，消费方可按序看到切换点。
  bi_log_index_key(hctx, key, entry.id, header.ver);

  encode(entry, bl);

  // 只向前推进最大编号，随后解除暂停状态。
  if (entry.id > header.max_marker)
    header.max_marker = entry.id;

  header.syncstopped = false;

  // 先写控制记录，失败时不继续保存分片头。
  rc = cls_cxx_map_set_val(hctx, key, &bl);
  if (rc < 0)
    return rc;

  // 统一保存恢复状态及日志进度。
  return write_bucket_header(hctx, &header);
}

// 在日志中标明停止同步的边界，并设置分片暂停标志。
static int rgw_bi_log_stop(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  rgw_bucket_dir_header header;
  // 先取得生成停止事件所需的分片版本。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: rgw_bucket_complete_op(): failed to read header\n");
    return rc;
  }

  bufferlist bl;

  rgw_bi_log_entry entry;

  // 停止事件本身仍以已完成状态写入日志。
  entry.timestamp = real_clock::now();
  entry.op = RGWModifyOp::CLS_RGW_OP_SYNCSTOP;
  entry.state = RGWPendingState::CLS_RGW_STATE_COMPLETE;

  string key;
  // 为停止事件分配同一日志区内的编号。
  bi_log_index_key(hctx, key, entry.id, header.ver);

  encode(entry, bl);

  // 维护最大游标并在内存中关闭后续普通同步日志。
  if (entry.id > header.max_marker)
    header.max_marker = entry.id;
  header.syncstopped = true;

  // 控制记录写入失败则直接返回错误。
  rc = cls_cxx_map_set_val(hctx, key, &bl);
  if (rc < 0)
    return rc;

  // 将暂停标志和游标随分片版本一同保存。
  return write_bucket_header(hctx, &header);
}

// 成段删除重分片增量，并在成功后重置累计计数。
static int rgw_reshard_log_trim_op(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  // 以增量前缀和下一段前缀限定清理区间。
  string key_begin(1, BI_PREFIX_CHAR);
  key_begin.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX]);

  string key_end;
  key_end = BI_PREFIX_CHAR;
  key_end.append(bucket_index_prefixes[BI_BUCKET_RESHARD_LOG_INDEX + 1]);

  // list a single key to detect whether the range is empty
  const size_t max_entries = 1;
  std::set<std::string> keys;
  bool more = false;

  rgw_bucket_dir_header header;
  // 先读头，确保能在删除后更新分片计数。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(0, "ERROR: rgw_reshard_log_trim_op(): failed to read header\n");
    return rc;
  }

  // 探测增量前缀后的首个键，不必读出整段值。
  rc = cls_cxx_map_get_keys(hctx, key_begin, max_entries, &keys, &more);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_get_keys failed rc=%d", rc);
    return rc;
  }

  // 空范围直接返回无数据，不会进入后面的清零步骤。
  if (keys.empty()) {
    CLS_LOG(20, "range is empty key_begin=%s", key_begin.c_str());
    return -ENODATA;
  }

  const std::string& first_key = *keys.begin();
  // 首键已超过增量区时也没有可裁剪记录。
  if (key_end < first_key) {
    CLS_LOG(20, "listed key %s past key_end=%s", first_key.c_str(), key_end.c_str());
    return -ENODATA;
  }

  CLS_LOG(20, "listed key %s, removing through %s",
          first_key.c_str(), key_end.c_str());

  // 删除整个命中区间，失败时保留原计数。
  rc = cls_cxx_map_remove_range(hctx, first_key, key_end);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_remove_range failed rc=%d", rc);
    return rc;
  }

  // 成功后清零增量次数，使阈值检查使用新的累计值。
  header.reshardlog_entries = 0;
  // 写回失败仍须向请求方报告。
  rc = write_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(0, "ERROR: rgw_reshard_log_trim_op(): failed to write header\n");
    return rc;
  }
  return 0;
}

// 将用量记录的秒级时间戳补足十一位，供时间范围定位。
static void usage_record_prefix_by_time(uint64_t epoch, string& key)
{
  char buf[32];
  snprintf(buf, sizeof(buf), "%011llu", (long long unsigned)epoch);
  key = buf;
}

// 旧用户索引以原用户名开头，读取过渡期数据时仍需生成。
static void usage_record_prefix_by_user_old(const string& user, uint64_t epoch, string& key)
{
  key = fmt::format("{}_{:011}_", user, epoch);
}

// 构造新格式的用户扫描下界，使它与写入键采用相同转义。
static void usage_record_prefix_by_user(const string& user, uint64_t epoch, string& key)
{
  // 普通用户沿用旧布局，仅对以零开头的用户做区分。
  usage_record_prefix_by_user_old(user, epoch, key);
  if (user.starts_with('0')) {
    // Use ~ prefix for name_by_user records that have keys that could potentially
    // put them among name_by_time records.
    // 加上波浪号，避免用户索引混入以零开头的时间键范围。
    key.insert(0, 1, '~');
  }
}

// 时间索引按时间、付费用户和桶定位聚合记录。
static void usage_record_name_by_time(uint64_t epoch, const string& user, const string& bucket, string& key)
{
  key = fmt::format("{:011}_{}_{}", epoch, user, bucket);
}

// 旧格式把用户放在时间之前，供兼容清理定位原键。
static void usage_record_name_by_user_old(const string& user, uint64_t epoch, const string& bucket, string& key)
{
  key = fmt::format("{}_{:011}_{}", user, epoch, bucket);
}

// 构造按用户查询的副本键，时间和桶与主记录保持一致。
static void usage_record_name_by_user(const string& user, uint64_t epoch, const string& bucket, string& key)
{
  usage_record_name_by_user_old(user, epoch, bucket, key);
  // 以零开头的用户名需要与扫描前缀一样加上转义字符。
  if (user.starts_with('0')) {
    // Use ~ prefix for name_by_user records that have keys that could potentially
    // put them among name_by_time records.
    key.insert(0, 1, '~');
  }
}

// 解码已有用量值，损坏时返回参数错误并停止合并。
static int usage_record_decode(bufferlist& record_bl, rgw_usage_log_entry& e)
{
  auto kiter = record_bl.cbegin();
  try {
    decode(e, kiter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: usage_record_decode(): failed to decode record_bl\n");
    return -EINVAL;
  }

  return 0;
}

// 将本批用量合入历史值，并维护按时间和按用户查询的两份记录。
static int rgw_user_usage_log_add(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  auto in_iter = in->cbegin();
  rgw_cls_usage_log_add_op op;

  try {
    // 先解出整个批次，格式不完整时不开始逐项写入。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_user_usage_log_add(): failed to decode request\n");
    return -EINVAL;
  }

  const ConfigValues& conf = cls_get_config_values(hctx);
  // 配置决定更新时是否同时清理旧格式用户键。
  const bool key_transition = conf.rgw_usage_log_key_transition;

  rgw_usage_log_info& info = op.info;

  // 每轮以一个计费主体、桶和时间段为单位更新用量。
  for (auto iter = info.entries.begin(); iter != info.entries.end(); ++iter) {
    rgw_usage_log_entry& entry = *iter;
    string key_by_time;

    // 显式付费者优先，未指定时归属桶所有者。
    rgw_user *puser = (entry.payer.empty() ? &entry.owner : &entry.payer);

    // 时间键既用于查找已有累计值，也用于写回结果。
    usage_record_name_by_time(entry.epoch, puser->to_str(), entry.bucket, key_by_time);

    CLS_LOG(10, "rgw_user_usage_log_add user=%s bucket=%s", puser->to_str().c_str(), entry.bucket.c_str());

    bufferlist record_bl;
    // 缺键直接采用本次用量，其他读取失败不能当作零值。
    int ret = cls_cxx_map_get_val(hctx, key_by_time, &record_bl);
    if (ret < 0 && ret != -ENOENT) {
      CLS_LOG(1, "ERROR: rgw_user_usage_log_add(): cls_cxx_map_read_key returned %d", ret);
      return -EINVAL;
    }
    // 已有记录时先解码，失败则保留错误并退出。
    if (ret >= 0) {
      rgw_usage_log_entry e;
      ret = usage_record_decode(record_bl, e);
      if (ret < 0)
        return ret;
      CLS_LOG(10, "rgw_user_usage_log_add aggregating existing bucket\n");
      // 把历史统计累加到本次条目，避免增量覆盖此前用量。
      entry.aggregate(e);
    }

    bufferlist new_record_bl;
    // 两种索引写入同一份编码后的累计值。
    encode(entry, new_record_bl);
    // 先写时间键，失败立即停止本批更新。
    ret = cls_cxx_map_set_val(hctx, key_by_time, &new_record_bl);
    if (ret < 0)
      return ret;

    string key_by_user;
    // 用相同的计费主体生成用户键，供单用户查询。
    usage_record_name_by_user(puser->to_str(), entry.epoch, entry.bucket, key_by_user);
    // 用户键写失败则中止本批，不再尝试清理旧格式键。
    ret = cls_cxx_map_set_val(hctx, key_by_user, &new_record_bl);
    if (ret < 0)
      return ret;

    // 过渡期只清理实际发生键格式变化的用户。
    if (key_transition && puser->to_str().starts_with('0')) {
      string key_by_user_old;
      // 还原旧键后尽力删除，清理失败不覆盖新键写入状态。
      usage_record_name_by_user_old(puser->to_str(), entry.epoch, entry.bucket, key_by_user_old);
      (void)cls_cxx_map_remove_key(hctx, key_by_user_old);
    }
  }

  return 0;
}

// 扫描一批用量键，在时间和桶过滤后同步交给读取或裁剪回调。
static int usage_handle_range(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch,
                              const string& start_key, const string& end_key, const string& user_key,
                              const string& bucket, string& key_iter, uint32_t max_entries, bool& truncated,
                              int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                              void *param)
{
  string filter_prefix;
  bool truncated_status = false;
  map<string, bufferlist> usage_logs;
  // 用户前缀非空时按用户段边界停止，否则按时间键上界停止。
  bool by_user = !user_key.empty();
  int cnt = 0;

  CLS_LOG(20, "usage_handle_range start_key=%s", start_key.c_str());
  // 底层条数限制应用在过滤之前，命中数可能少于请求容量。
  int ret = cls_cxx_map_get_vals(hctx, start_key, filter_prefix, max_entries, &usage_logs, &truncated_status);
  if (ret < 0)
    return ret;

  // 先继承底层截断状态，遇到查询边界再将其清除。
  truncated = truncated_status;

  // 每个物理键都要推进扫描位置，即使它最终不匹配桶。
  for (auto log : usage_logs) {
    const string& key = log.first;
    rgw_usage_log_entry e;

    key_iter = key;
    // 时间索引不包含结束时间所在的记录。
    if (!by_user && key.compare(end_key) >= 0) {
      CLS_LOG(20, "usage_handle_range reached key=%s, done", key.c_str());
      truncated = false;
      break;
    }

    // 离开用户键前缀后无需继续扫描其他用户。
    if (by_user && key.compare(0, user_key.size(), user_key) != 0) {
      CLS_LOG(20, "usage_handle_range reached key=%s, done", key.c_str());
      truncated = false;
      break;
    }

    // 取得实际桶和时间戳，解码失败不可交给消费方。
    ret = usage_record_decode(log.second, e);
    if (ret < 0)
      return ret;

    // 指定桶时忽略同一用户或时间范围下的其他桶。
    if (!bucket.empty() && bucket.compare(e.bucket))
      continue;

    // 早于起始秒的条目跳过，等于起始秒允许消费。
    if (e.epoch < start_epoch)
      continue;

    /* keys are sorted by epoch, so once we're past end we're done */
    // 到达排他结束秒即终止当前范围，不再提示续页。
    if (e.epoch >= end_epoch) {
      truncated = false;
      break;
    }

    // 回调失败立即传播，不计入成功处理数。
    ret = cb(hctx, key, e, param);
    if (ret < 0)
      return ret;

    // 仅成功消费的记录占用跨新旧格式合并时的剩余预算。
    ++cnt;
  }

  return cnt;
}

// 按用户读取用量，过渡期间依次扫描旧键和新键。
static int usage_iterate_range_by_user(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch,
                            const string& user, const string& bucket, string& key_iter, uint32_t max_entries,
                            bool& truncated, int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                            void *param)
{
  // 此路径依赖非空用户，空用户由时间索引负责。
  ceph_assert(!user.empty());

  const ConfigValues& conf = cls_get_config_values(hctx);
  const bool key_transition = conf.rgw_usage_log_key_transition;

  // 仅过渡模式下以零开头的用户且游标尚未进入新段时查旧键。
  if (key_transition &&
      user.starts_with('0') &&
      (key_iter.empty() || key_iter.starts_with('0'))) {
    // During key transition for records that could have keys that fall within name_by_time records,
    // we need to go 2 passes to cover both the old keys and the new keys.
    // Remove this block when key_transition is deprecated.
    string user_key = user + "_";
    string start_key;
    // 暂存旧格式页的位置，防止跨段时沿用错误游标。
    string old_key_iter = key_iter;
    // 首次扫描用旧格式时间前缀，续页则沿用完整物理键。
    if (key_iter.empty()) {
      usage_record_prefix_by_user_old(user, start_epoch, start_key);
    } else {
      start_key = key_iter;
    }
    // 用旧用户前缀限定范围，并复用相同的桶与时间过滤。
    int ret = usage_handle_range(hctx, start_epoch, end_epoch, start_key, "", user_key,
                                 bucket, old_key_iter, max_entries, truncated, cb, param);
    if (ret < 0) {
      return ret;
    }

    // 旧段未读尽时把旧游标原样交回，下页仍先读旧段。
    if (truncated) {
      key_iter = old_key_iter;
      return 0;
    } else {
      // All old keys have been handled, start fresh on the new keys
      // 旧段结束后重置游标，从新段的时间下界重新开始。
      key_iter.clear();
    }
    // 从本页预算扣除旧段已被回调消费的条数。
    max_entries -= ret;
  }

  // 仍有容量才访问当前格式的用户索引。
  if (max_entries > 0) {
    string start_key;
    // 新段前缀需与写入时对首字符零的转义一致。
    string user_key = user.starts_with('0') ? (std::string("~") + user + "_") : (user + "_");
    // Handle new keys
    // 无新段游标时用请求起始秒构造下界。
    if (key_iter.empty()) {
      usage_record_prefix_by_user(user, start_epoch, start_key);
    } else {
      start_key = key_iter;
    }

    // 由范围扫描器更新新段续读位置与截断状态。
    return usage_handle_range(hctx, start_epoch, end_epoch, start_key, "", user_key,
                              bucket, key_iter, max_entries, truncated, cb, param);
  }

  return 0;
}

// 未限定用户时按时间索引跨用户遍历用量。
static int usage_iterate_range_by_time(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch,
                            const string& bucket, string& key_iter, uint32_t max_entries, bool& truncated,
                            int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                            void *param)
{
  CLS_LOG(10, "entered %s", __func__);

  string start_key, end_key;

  // 截止秒的短前缀排在该秒全部明细键之前。
  usage_record_prefix_by_time(end_epoch, end_key);

  // 首次从起始秒前缀之后读取，续页则跳过已处理的完整键。
  if (key_iter.empty()) {
    usage_record_prefix_by_time(start_epoch, start_key);
  } else {
    start_key = key_iter;
  }

  // 传空用户前缀启用时间键的排他上界检查。
  return usage_handle_range(hctx, start_epoch, end_epoch, start_key, end_key, "",
                            bucket, key_iter, max_entries, truncated, cb, param);
}

// 根据是否限定用户选择唯一一套索引，避免把同一用量读两遍。
static int usage_iterate_range(cls_method_context_t hctx, uint64_t start_epoch, uint64_t end_epoch, const string& user,
                            const string& bucket, string& key_iter, uint32_t max_entries, bool& truncated,
                            int (*cb)(cls_method_context_t, const string&, rgw_usage_log_entry&, void *),
                            void *param)
{
  CLS_LOG(10, "entered %s", __func__);

  // 全局查询走时间键，指定用户则走兼容新旧布局的用户键。
  if (user.empty()) {
    return usage_iterate_range_by_time(hctx, start_epoch, end_epoch, bucket, key_iter, max_entries, truncated, cb, param);
  } else {
    return usage_iterate_range_by_user(hctx, start_epoch, end_epoch, user, bucket, key_iter, max_entries, truncated, cb, param);
  }
}

// 将本页命中的多个时间段按付费主体和桶合并。
static int usage_log_read_cb(cls_method_context_t hctx, const string& key, rgw_usage_log_entry& entry, void *param)
{
  map<rgw_user_bucket, rgw_usage_log_entry> *usage = (map<rgw_user_bucket, rgw_usage_log_entry> *)param;
  rgw_user *puser;
  // 使用与写入时一致的归属规则，优先取付费用户。
  if (!entry.payer.empty()) {
    puser = &entry.payer;
  } else {
    puser = &entry.owner;
  }
  // 同一主体和桶共享一个响应槽位。
  rgw_user_bucket ub(puser->to_str(), entry.bucket);
  rgw_usage_log_entry& le = (*usage)[ub];
  // 累加当前时间段的各类请求及流量计数。
  le.aggregate(entry);

  return 0;
}

// 返回指定范围内的用量汇总及下一批的物理游标。
int rgw_user_usage_log_read(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  auto in_iter = in->cbegin();
  rgw_cls_usage_log_read_op op;

  try {
    // 解析时间范围、用户、桶和分页条件。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_user_usage_log_read(): failed to decode request\n");
    return -EINVAL;
  }

  rgw_cls_usage_log_read_ret ret_info;
  map<rgw_user_bucket, rgw_usage_log_entry> *usage = &ret_info.usage;
  // 从请求复制可修改的游标，扫描结束后按需交回。
  string iter = op.iter;
#define MAX_ENTRIES 1000
  // 零容量使用一千条默认值，显式非零值在此不再截顶。
  uint32_t max_entries = (op.max_entries ? op.max_entries : MAX_ENTRIES);

  // 读取回调直接累加到响应映射，遍历失败不输出部分汇总。
  int ret = usage_iterate_range(hctx, op.start_epoch, op.end_epoch, op.owner, op.bucket, iter, max_entries, ret_info.truncated, usage_log_read_cb, (void *)usage);
  if (ret < 0)
    return ret;

  // 只有范围尚未读尽才附加下一页起点。
  if (ret_info.truncated)
    ret_info.next_iter = iter;

  // 编码汇总和分页信息，方法成功返回零。
  encode(ret_info, *out);
  return 0;
}

// 裁剪回调与外层共享本批命中状态及旧键兼容设置。
struct usage_trim_param
{
  // 记录是否至少进入过一次删除回调，用于判定清理结束。
  bool found = false;
  // 本次裁剪固定沿用读取配置时的过渡开关。
  const bool key_transition = false;
};

// 从任一索引命中记录后，同步删除其时间和用户副本。
static int usage_log_trim_cb(cls_method_context_t hctx, const string& key, rgw_usage_log_entry& entry, void *param)
{
  usage_trim_param *trim_param = (usage_trim_param *)param;

  ceph_assert(trim_param != nullptr);

  // 先记下确实有匹配记录，实际删除错误另由返回值报告。
  trim_param->found = true;

  string key_by_time;
  string key_by_user;

  // 根据原记录还原付费主体，避免使用查询条件误删其他用户。
  string o = entry.payer.empty() ? entry.owner.to_str() : entry.payer.to_str();
  // 分别重建时间主键与当前格式的用户键。
  usage_record_name_by_time(entry.epoch, o, entry.bucket, key_by_time);
  usage_record_name_by_user(o, entry.epoch, entry.bucket, key_by_user);

  // 时间键删除失败直接中断，不再继续移除用户副本。
  int ret = cls_cxx_map_remove_key(hctx, key_by_time);
  if (ret < 0)
    return ret;

  // 对迁移中的特殊用户名额外尝试移除旧键。
  if (trim_param->key_transition && o.starts_with('0')) {
    string key_by_user_old;
    usage_record_name_by_user_old(o, entry.epoch, entry.bucket, key_by_user_old);
    // 旧键删除失败仍继续，当前格式用户键的删除结果决定本次回调是否成功。
    (void)cls_cxx_map_remove_key(hctx, key_by_user_old);
  }

  // 用当前用户索引的删除结果结束本条裁剪。
  return cls_cxx_map_remove_key(hctx, key_by_user);
}

// 分批删除指定范围的用量，以无数据错误通知上层停止重复调用。
int rgw_user_usage_log_trim(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  /* only continue if object exists! */
  // 对象不存在时保留查询错误，不为裁剪创建空对象。
  int ret = cls_cxx_stat(hctx, NULL, NULL);
  if (ret < 0)
    return ret;

  auto in_iter = in->cbegin();
  rgw_cls_usage_log_trim_op op;

  try {
    // 解析要裁剪的时间、用户和桶范围。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_user_log_usage_log_trim(): failed to decode request\n");
    return -EINVAL;
  }

  string iter;
  bool more;
  const ConfigValues& conf = cls_get_config_values(hctx);
  // 每次调用重置命中标志并读取旧格式兼容配置。
  usage_trim_param trim_param{false, conf.rgw_usage_log_key_transition};

#define MAX_USAGE_TRIM_ENTRIES 1000
  // 从范围起点扫描，单次传入一千条预算并由回调移除命中项。
  ret = usage_iterate_range(hctx, op.start_epoch, op.end_epoch, op.user, op.bucket, iter, MAX_USAGE_TRIM_ENTRIES, more, usage_log_trim_cb, (void *)&trim_param);

  // 扫描和删除错误优先于是否清理完毕的判断。
  if (ret < 0)
    return ret;

  // 只有没有后续页且本轮未命中才返回无数据，成功删过仍让上层再查。
  if (!more && !trim_param.found)
    return -ENODATA;

  return 0;
}

// 清空整个用量对象的 OMAP，涵盖两套索引。
int rgw_usage_log_clear(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  // 无需逐条重建键，直接清空映射。
  int ret = cls_cxx_map_clear(hctx);
  /* if object doesn't exist all the logs are cleared anyway */
  // 对象已消失与清空目标一致，转换为成功。
  if (ret == -ENOENT)
    ret = 0;

  return ret;
}

/*
 * We hold the garbage collection chain data under two different
 * indexes: the first 'name' index keeps them under a unique tag that
 * represents the chains, and a second 'time' index keeps them by
 * their expiration timestamp. Each is prefixed differently (see
 * gc_index_prefixes below).
 *
 * Since key-value data is listed in lexical order by keys, generally
 * the name entries are retrieved first and then the time entries.
 * When listing the entries via `gc_iterate_entries` one parameter is
 * a marker, and if we were to pass "1_" (i.e.,
 * gc_index_prefixes[GC_OBJ_TIME_INDEX]), the listing would skip over
 * the 'name' entries and begin with the 'time' entries.
 *
 * Furthermore, the times are converted to strings such that lexical
 * order correlates with chronological order, so the entries are
 * returned chronologically from the earliest expiring to the latest
 * expiring. This allows for starting at "1_" and to keep retrieving
 * chunks of entries, and as long as they are prior to the current
 * time, they're expired and processing can continue.
 */
#define GC_OBJ_NAME_INDEX 0
#define GC_OBJ_TIME_INDEX 1

// 标签区用于精确定位回收链，时间区用于按到期顺序枚举。
static string gc_index_prefixes[] = { "0_",
                                      "1_" };

// 将裸标签或时间串转换为所选索引的物理键。
static void prepend_index_prefix(const string& src, int index, string *dest)
{
  *dest = gc_index_prefixes[index];
  dest->append(src);
}

// 从指定索引读取并解码完整回收链信息。
static int gc_omap_get(cls_method_context_t hctx, int type, const string& key, cls_rgw_gc_obj_info *info)
{
  string index;
  // 调用方只传裸键，在这里统一补上索引前缀。
  prepend_index_prefix(key, type, &index);

  // 保留缺键与解码错误的区别，供延期和删除分别处理。
  int ret = read_omap_entry(hctx, index, info);
  if (ret < 0)
    return ret;

  return 0;
}

// 向标签区或时间区写入一份完整回收记录。
static int gc_omap_set(cls_method_context_t hctx, int type, const string& key, const cls_rgw_gc_obj_info *info)
{
  bufferlist bl;
  // 两个索引使用相同的链和到期时间编码。
  encode(*info, bl);

  string index = gc_index_prefixes[type];
  index.append(key);

  // 写入选定的物理键并传播底层错误。
  int ret = cls_cxx_map_set_val(hctx, index, &bl);
  if (ret < 0)
    return ret;

  return 0;
}

// 按指定区间移除一份回收记录，另一份由调用方处理。
static int gc_omap_remove(cls_method_context_t hctx, int type, const string& key)
{
  string index = gc_index_prefixes[type];
  index.append(key);

  // 是否容忍键已消失由上层具体操作决定。
  int ret = cls_cxx_map_remove_key(hctx, index);
  if (ret < 0)
    return ret;

  return 0;
}

// 通过物理前缀判断有序扫描是否仍处于目标区域。
static bool key_in_index(const string& key, int index_type)
{
  const string& prefix = gc_index_prefixes[index_type];
  return (key.compare(0, prefix.size(), prefix) == 0);
}


// 设置或延期回收链，替换标签对应的旧到期位置。
static int gc_update_entry(cls_method_context_t hctx, uint32_t expiration_secs,
                           cls_rgw_gc_obj_info& info)
{
  cls_rgw_gc_obj_info old_info;
  // 只有读到旧链才能清理原时间键，缺键或解码失败都会跳过清理并继续写新链。
  int ret = gc_omap_get(hctx, GC_OBJ_NAME_INDEX, info.tag, &old_info);
  if (ret == 0) {
    string key;
    // 从旧记录中的绝对到期时间重建原排序键。
    get_time_key(old_info.time, &key);
    // 时间副本已经消失可以继续，其他删除失败则中止更新。
    ret = gc_omap_remove(hctx, GC_OBJ_TIME_INDEX, key);
    if (ret < 0 && ret != -ENOENT) {
      CLS_LOG(0, "ERROR: failed to remove key=%s", key.c_str());
      return ret;
    }
  }

  // calculate time and time key
  // 从本次服务端时间重新计算期限，传入时长以秒为单位。
  info.time = ceph::real_clock::now();
  info.time += make_timespan(expiration_secs);
  string time_key;
  // 用新的绝对到期时间生成可按字典序扫描的键。
  get_time_key(info.time, &time_key);

  // 空链只触发告警，仍继续保存两个索引。
  if (info.chain.objs.empty()) {
    CLS_LOG(0,
	    "WARNING: %s setting GC log entry with zero-length chain, "
	    "tag='%s', timekey='%s'",
	    __func__, info.tag.c_str(), time_key.c_str());
  }

  // 先写标签副本，失败时不再创建时间副本。
  ret = gc_omap_set(hctx, GC_OBJ_NAME_INDEX, info.tag, &info);
  if (ret < 0)
    return ret;

  // 再写到期副本，失败转入补偿路径。
  ret = gc_omap_set(hctx, GC_OBJ_TIME_INDEX, time_key, &info);
  if (ret < 0)
    goto done_err;

  return 0;

done_err:

  CLS_LOG(0, "ERROR: gc_set_entry error info.tag=%s, ret=%d",
	  info.tag.c_str(), ret);
  // 尝试删除刚写的标签副本，保留时间键写失败的原错误。
  gc_omap_remove(hctx, GC_OBJ_NAME_INDEX, info.tag);

  return ret;
}

// 延期必须先找到已有回收链，不能仅凭标签创建新链。
static int gc_defer_entry(cls_method_context_t hctx, const string& tag, uint32_t expiration_secs)
{
  cls_rgw_gc_obj_info info;
  // 按标签取回原对象集合，缺失或解码失败都返回。
  int ret = gc_omap_get(hctx, GC_OBJ_NAME_INDEX, tag, &info);
  if (ret < 0)
    return ret;
  // 沿用原链，以新的秒数重算绝对到期时间。
  return gc_update_entry(hctx, expiration_secs, info);
}

// 将时间索引值解码为回收链，损坏时返回 I/O 错误。
int gc_record_decode(bufferlist& bl, cls_rgw_gc_obj_info& e)
{
  auto iter = bl.cbegin();
  try {
    decode(e, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: failed to decode cls_rgw_gc_obj_info");
    return -EIO;
  }
  return 0;
}

// 接收一条带相对到期时长的回收链。
static int rgw_cls_gc_set_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_set_entry_op op;
  try {
    // 请求格式错误时无法确定链及期限，拒绝更新。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_set_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  // 交给双索引更新路径完成新增或覆盖。
  return gc_update_entry(hctx, op.expiration_secs, op.info);
}

// 对已登记的回收链延后到期时间。
static int rgw_cls_gc_defer_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_defer_entry_op op;
  try {
    // 从输入解出原标签和新的等待秒数。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_defer_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  // 延期只依赖标签，待回收对象从现有记录取得。
  return gc_defer_entry(hctx, op.tag, op.expiration_secs);
}

// 按到期时间遍历回收链，可把范围限制到当前已经过期的记录。
static int gc_iterate_entries(cls_method_context_t hctx,
			      const string& marker,
			      bool expired_only,
                              string& out_marker,
			      uint32_t max_entries,
			      bool *truncated,
                              int (*cb)(cls_method_context_t,
					const string&,
					cls_rgw_gc_obj_info&,
					void *),
                              void *param)
{
  CLS_LOG(10, "gc_iterate_entries");

  map<string, bufferlist> keys;
  string filter_prefix, end_key;
  string key;

  // 初始无截断，读到后续物理键后再由范围判断修正。
  if (truncated)
    *truncated = false;

  string start_key;
  // 首次跳过标签区，后续页直接沿用完整时间键。
  if (marker.empty()) {
    prepend_index_prefix(marker, GC_OBJ_TIME_INDEX, &start_key);
  } else {
    start_key = marker;
  }

  // 只读过期记录时固定本轮时间边界，扫描期间不再移动。
  if (expired_only) {
    real_time now = ceph::real_clock::now();
    string now_str;
    // 将当前时间编码成与到期索引可直接比较的排他终点。
    get_time_key(now, &now_str);
    prepend_index_prefix(now_str, GC_OBJ_TIME_INDEX, &end_key);

    CLS_LOG(10, "gc_iterate_entries end_key=%s", end_key.c_str());
  }

  string filter;

  // 从上一页之后取一批键，错误时不调用消费回调。
  int ret = cls_cxx_map_get_vals(hctx, start_key, filter, max_entries,
				 &keys, truncated);
  if (ret < 0)
    return ret;

  auto iter = keys.begin();
  // 空批按已读尽处理，并检查底层未同时指示还有后页。
  if (iter == keys.end()) {
    // if keys empty must not come back as truncated
    ceph_assert(!truncated || !(*truncated));
    return 0;
  }

  // 仅记住成功消费的末键，指针在本批映射存活期间有效。
  const string* last_key = nullptr; // last key processed, for end-marker
  // 顺序检查每个时间键，达到边界即可提前结束。
  for (; iter != keys.end(); ++iter) {
    const string& key = iter->first;
    cls_rgw_gc_obj_info e;

    CLS_LOG(10, "gc_iterate_entries key=%s", key.c_str());

    // 等于当前时刻也不返回，之后的记录只会更晚。
    if (!end_key.empty() && key.compare(end_key) >= 0) {
      if (truncated)
        *truncated = false;
      return 0;
    }

    // 离开时间区时清除截断标志，避免把其他索引当成回收链。
    if (!key_in_index(key, GC_OBJ_TIME_INDEX)) {
      if (truncated)
	*truncated = false;
      return 0;
    }

    // 解码失败时不将不完整的链交给上层。
    ret = gc_record_decode(iter->second, e);
    if (ret < 0)
      return ret;

    // 回调同步消费后才推进已完成位置，失败直接返回。
    ret = cb(hctx, key, e, param);
    if (ret < 0)
      return ret;
    last_key = &(iter->first); // update when callback successful
  }

  // set the out marker if either caller does not capture truncated or
  // if they do capture and we are truncated
  // 未提供截断指针或确认仍有后页时，复制末键作为续读游标。
  if (!truncated || *truncated) {
    assert(last_key);
    out_marker = *last_key;
  }

  return 0;
}

// 将解码后的回收链追加到调用方持有的列表。
static int gc_list_cb(cls_method_context_t hctx, const string& key, cls_rgw_gc_obj_info& info, void *param)
{
  list<cls_rgw_gc_obj_info> *l = (list<cls_rgw_gc_obj_info> *)param;
  l->push_back(info);
  return 0;
}

// 将时间范围扫描适配为包含下一页位置的回收列表。
static int gc_list_entries(cls_method_context_t hctx, const string& marker,
			   uint32_t max, bool expired_only,
                           list<cls_rgw_gc_obj_info>& entries, bool *truncated, string& next_marker)
{
  // 回调在遍历期间直接填充响应列表，调用结束后不保留其地址。
  int ret = gc_iterate_entries(hctx, marker, expired_only,
                              next_marker, max, truncated,
                              gc_list_cb, &entries);
  return ret;
}

// 读取旧版 OMAP 回收记录，RGW 确认分片已切换后改用独立的队列类接口。
static int rgw_cls_gc_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_list_op op;
  try {
    // 解出起点、容量与只列过期项的开关。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_list(): failed to decode entry\n");
    return -EINVAL;
  }

  cls_rgw_gc_list_ret op_ret;
#define GC_LIST_ENTRIES_DEFAULT 128
  // 请求未指定条数时默认读取一百二十八条。
  int ret = gc_list_entries(hctx, op.marker, (op.max ? op.max : GC_LIST_ENTRIES_DEFAULT), op.expired_only,
   op_ret.entries, &op_ret.truncated, op_ret.next_marker);
  if (ret < 0)
    return ret;

  // 仅成功遍历后才编码整页结果。
  encode(op_ret, *out);

  return 0;
}

// 按标签清理两份回收索引，允许重复删除已经消失的记录。
static int gc_remove(cls_method_context_t hctx, vector<string>& tags)
{
  // 每轮处理一个标签，遇到非缺键错误停止后续清理。
  for (auto iter = tags.begin(); iter != tags.end(); ++iter) {
    string& tag = *iter;
    cls_rgw_gc_obj_info info;
    // 先查标签索引以取得该链当前的绝对到期时间。
    int ret = gc_omap_get(hctx, GC_OBJ_NAME_INDEX, tag, &info);
    // 已找不到标签时跳到下一条，无法再由它推导时间键。
    if (ret == -ENOENT) {
      CLS_LOG(0, "couldn't find tag in name index tag=%s", tag.c_str());
      continue;
    }

    if (ret < 0)
      return ret;

    string time_key;
    // 按原到期时间定位排序副本，先删时间键。
    get_time_key(info.time, &time_key);
    ret = gc_omap_remove(hctx, GC_OBJ_TIME_INDEX, time_key);
    // 缺少时间副本仍需继续清理标签，其他错误直接上报。
    if (ret < 0 && ret != -ENOENT)
      return ret;
    if (ret == -ENOENT) {
      CLS_LOG(0, "couldn't find key in time index key=%s", time_key.c_str());
    }

    // 最后移除标签索引，同样容忍键已经消失。
    ret = gc_omap_remove(hctx, GC_OBJ_NAME_INDEX, tag);
    if (ret < 0 && ret != -ENOENT)
      return ret;
  }

  return 0;
}

// 接收一批已处理回收链的标签并清理其索引。
static int rgw_cls_gc_remove(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_gc_remove_op op;
  try {
    // 标签向量无法解码时不进入部分删除。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_gc_remove(): failed to decode entry\n");
    return -EINVAL;
  }

  // 这里只删除回收记录，链中数据对象的处理由外层负责。
  return gc_remove(hctx, op.tags);
}

// 按指定的完整桶键获取一个生命周期任务。
static int rgw_cls_lc_get_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_get_entry_op op;
  try {
    // 点查请求中的游标直接作为目标键使用。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_set_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  cls_rgw_lc_entry lc_entry;
  // 未找到或解码失败时返回错误，不用默认任务替代。
  int ret = read_omap_entry(hctx, op.marker, &lc_entry);
  if (ret < 0)
    return ret;

  // 将读到的任务移入响应再编码供客户端解包。
  cls_rgw_lc_get_entry_ret op_ret(std::move(lc_entry));
  encode(op_ret, *out);
  return 0;
}


// 按桶键创建或覆盖生命周期任务状态。
static int rgw_cls_lc_set_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_set_entry_op op;
  try {
    // 解析完整任务，缺少有效编码时不覆盖旧状态。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_set_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  bufferlist bl;
  // 只把任务本身编码为值，外层请求不写入索引。
  encode(op.entry, bl);

  // 同桶后续更新复用该键并直接返回写入结果。
  int ret = cls_cxx_map_set_val(hctx, op.entry.bucket, &bl);
  return ret;
}

// 从生命周期任务表移除指定桶，不修改遍历进度头。
static int rgw_cls_lc_rm_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_rm_entry_op op;
  try {
    // 删除请求中携带任务，由其桶字段确定目标。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_rm_entry(): failed to decode entry\n");
    return -EINVAL;
  }

  // 只按桶键删除并将底层状态交回调用方。
  int ret = cls_cxx_map_remove_key(hctx, op.entry.bucket);
  return ret;
}

// 取排在给定游标之后的第一个生命周期任务。
static int rgw_cls_lc_get_next_entry(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();
  cls_rgw_lc_get_next_entry_ret op_ret;
  cls_rgw_lc_get_next_entry_op op;
  try {
    // 解析已处理到的桶键，空起点可从头遍历。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_get_next_entry: failed to decode op\n");
    return -EINVAL;
  }

  map<string, bufferlist> vals;
  string filter_prefix;
  bool more;
  // 范围查询排除当前键，最多取一项。
  int ret = cls_cxx_map_get_vals(hctx, op.marker, filter_prefix, 1, &vals, &more);
  if (ret < 0)
    return ret;
  cls_rgw_lc_entry entry;
  // 末尾没有下一项时保留默认任务并正常编码返回。
  if (!vals.empty()) {
    auto it = vals.begin();
    in_iter = it->second.begin();
    try {
      // 已命中的值必须能解码为任务，否则报告存储错误。
      decode(entry, in_iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(1, "ERROR: rgw_cls_lc_get_next_entry(): failed to decode entry\n");
      return -EIO;
    }
  }
  // 无论是否命中都使用相同的响应结构。
  op_ret.entry = entry;
  encode(op_ret, *out);
  return 0;
}

// 分页列出生命周期任务，同时兼容历史存储和响应格式。
static int rgw_cls_lc_list_entries(cls_method_context_t hctx, bufferlist *in,
				   bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_lc_list_entries_op op;
  auto in_iter = in->cbegin();
  try {
    // 解出页起点、容量和客户端请求的兼容版本。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_list_entries(): failed to decode op\n");
    return -EINVAL;
  }

  // 响应采用请求指定的兼容版本，独立于下方存储值的格式。
  cls_rgw_lc_list_entries_ret op_ret(op.compat_v);
  map<string, bufferlist> vals;
  string filter_prefix;
  // 直接把底层是否有后页写入响应的截断标志。
  int ret = cls_cxx_map_get_vals(hctx, op.marker, filter_prefix, op.max_entries,
				 &vals, &op_ret.is_truncated);
  if (ret < 0)
    return ret;
  // 按桶键顺序逐条解码，允许同页存在新旧格式。
  for (auto it = vals.begin(); it != vals.end(); ++it) {
    cls_rgw_lc_entry entry;
    auto iter = it->second.cbegin();
    try {
      // 优先尝试带开始时间的任务结构。
      decode(entry, iter);
    } catch (buffer::error& err) {
      /* try backward compat */
      pair<string, int> oe;
      try {
	// 新格式解析失败后回到值开头，尝试旧的桶名和状态二元组。
	iter = it->second.begin();
	decode(oe, iter);
	// 旧值没有开始时间，以零补齐后统一返回。
	entry = {oe.first, 0 /* start */, uint32_t(oe.second)};
      // 两种格式均不可读时终止整页。
      } catch(buffer::error& err) {
	CLS_LOG(
	  1, "ERROR: rgw_cls_lc_list_entries(): failed to decode entry\n");
	return -EIO;
      }
    }
   // 将转换后的任务按扫描顺序加入响应。
   op_ret.entries.push_back(entry);
  }
  // 一次编码所有任务和截断信息。
  encode(op_ret, *out);
  return 0;
}

// 将生命周期扫描进度保存在任务对象的 OMAP 头。
static int rgw_cls_lc_put_head(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_lc_put_head_op op;
  try {
    // 解析新的扫描头，失败不改变已记录的进度。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_lc_put_head(): failed to decode entry\n");
    return -EINVAL;
  }

  bufferlist bl;
  // 只编码头本身，和各桶任务的键值分开存放。
  encode(op.head, bl);
  // 将写头结果直接交回进度更新方。
  int ret = cls_cxx_map_write_header(hctx,&bl);
  return ret;
}

// 读取生命周期遍历进度，空头表示尚无已保存的扫描位置。
static int rgw_cls_lc_get_head(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  bufferlist bl;
  // 先区分读取失败和成功读到零长度头。
  int ret = cls_cxx_map_read_header(hctx, &bl);
  if (ret < 0)
    return ret;
  cls_rgw_lc_obj_head head;
  // 非空头按生命周期专用结构解析，损坏时返回参数错误。
  if (bl.length() != 0) {
    auto iter = bl.cbegin();
    try {
      decode(head, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: rgw_cls_lc_get_head(): failed to decode entry %s",err.what());
      return -EINVAL;
    }
  } else {
    // 空头将开始日期置零并清空游标，供调用方从头扫描。
    head.start_date = 0;
    head.marker.clear();
  }
  cls_rgw_lc_get_head_ret op_ret;
  // 将已有或初始化后的进度按统一响应格式返回。
  op_ret.head = head;
  encode(op_ret, *out);
  return 0;
}

// 覆盖同一上传分段的信息时保留历次清单前缀，并拒绝重复使用。
static int rgw_mp_upload_part_info_update(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_mp_upload_part_info_update_op op;
  auto in_iter = in->cbegin();
  try {
    // 请求给出分段物理键和准备替换的新清单信息。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_mp_upload_part_info_update(): failed to decode op\n");
    return -EINVAL;
  }

  RGWUploadPartInfo stored_info;

  // 分段键不存在时按无历史记录继续，其他读取错误会中止更新。
  int ret = read_omap_entry(hctx, op.part_key, &stored_info);
  if (ret < 0 && ret != -ENOENT) {
    return ret;
  }

  /* merge all the prior (stored) manifest prefixes to carry forward */
  // 旧清单非空时，其当前前缀也将成为历史前缀。
  if (!stored_info.manifest.empty()) {
    op.info.past_prefixes.insert(stored_info.manifest.get_prefix());
  }
  // 合并更早的覆盖历史，避免多次上传后丢失旧前缀。
  op.info.past_prefixes.merge(stored_info.past_prefixes);

  // 新前缀与任一历史前缀冲突时返回已存在，不覆盖分段记录。
  if (op.info.past_prefixes.contains(op.info.manifest.get_prefix())) {
    // Somehow the current chosen prefix collides with one of previous ones.
    // Better fail this part upload so it can pick a different one in the next.
    const object_info_t& oi = cls_get_object_info(hctx);
    CLS_LOG(1, "ERROR: oid [%s]: Current prefix %s is also a past prefix for part %s", 
            oi.soid.oid.name.c_str(),
            op.info.manifest.get_prefix().c_str(),
            op.part_key.c_str());
    return -EEXIST;
  }

  bufferlist bl;
  // 将合并后的历史集合随新清单一起编码。
  encode(op.info, bl);
  // 更新上传元数据对象中的分段键，外层复合操作另行递增版本。
  ret = cls_cxx_map_set_val(hctx, op.part_key, &bl);
  CLS_LOG(10, "part info update on key [%s]: %zu past prefixes, ret %d", op.part_key.c_str(), op.info.past_prefixes.size(), ret);
  return ret;
}

// 向重分片任务队列写入桶任务，可要求仅在尚未排队时创建。
static int rgw_reshard_add(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_reshard_add_op op;
  try {
    // 请求包含任务详情和是否允许覆盖已有任务的开关。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_reshard_add: failed to decode entry\n");
    return -EINVAL;
  }

  std::string key;
  // 从任务中的租户及桶名生成队列键。
  op.entry.get_key(&key);

  int ret;
  bufferlist bl;

  // 仅创建模式先查询同一队列键，避免替换已有任务。
  if (op.create_only) {
    ret = cls_cxx_map_get_val(hctx, key, &bl);
    // 任务已存在则返回冲突，只有明确缺键才继续。
    if (ret == 0) {
      // entry already exists; make no changes
      return -EEXIST;
    // 其他读取失败不能据此认定队列中没有任务。
    } else if (ret != -ENOENT) {
      CLS_ERR("error accessing reshard queue for %s with key %s",
	      op.entry.bucket_name.c_str(), key.c_str());
      return ret;
    }

    // we got a -ENOENT and can just fall through...
  }

  // 编码完整任务，允许覆盖时无需预读旧值。
  encode(op.entry, bl);
  // 写入的是排队记录，重分片执行结果由消费方另行处理。
  ret = cls_cxx_map_set_val(hctx, key, &bl);
  if (ret < 0) {
    CLS_ERR("error adding reshard job for bucket %s with key %s",
	    op.entry.bucket_name.c_str(), key.c_str());
    return ret;
  }

  return ret;
}

// 从给定队列游标之后分页读取重分片任务。
static int rgw_reshard_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_reshard_list_op op;
  auto in_iter = in->cbegin();
  try {
    // 解出请求的起点和最大任务数。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_reshard_list(): failed to decode entry\n");
    return -EINVAL;
  }
  cls_rgw_reshard_list_ret op_ret;
  map<string, bufferlist> vals;
  string filter_prefix;
#define MAX_RESHARD_LIST_ENTRIES 1000
  /* one extra entry for identifying truncation */
  // 底层读取上限为一千，零值也使用这一读取预算。
  int32_t max = (op.max && (op.max < MAX_RESHARD_LIST_ENTRIES) ? op.max : MAX_RESHARD_LIST_ENTRIES);
  // 是否还有后页直接取自底层扫描。
  int ret = cls_cxx_map_get_vals(hctx, op.marker, filter_prefix, max, &vals, &op_ret.is_truncated);
  if (ret < 0)
    return ret;
  cls_rgw_reshard_entry entry;
  int i = 0;
  // 输出循环仍受原请求条数约束，传零时即使读到了值也不会追加。
  for (auto it = vals.begin(); i < (int)op.max && it != vals.end(); ++it, ++i) {
    auto iter = it->second.cbegin();
    try {
      // 按任务结构解码每个队列值，损坏则终止本页。
      decode(entry, iter);
    } catch (ceph::buffer::error& err) {
      CLS_LOG(1, "ERROR: rgw_cls_reshard_list(): failed to decode entry\n");
      return -EIO;
   }
    // 保持队列键顺序追加任务。
    op_ret.entries.push_back(entry);
  }
  // 将任务列表和底层截断状态一起返回。
  encode(op_ret, *out);
  return 0;
}

// 按租户及桶名查询当前排队的重分片任务。
static int rgw_reshard_get(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_reshard_get_op op;
  try {
    // 请求只需提供足以生成队列键的任务信息。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_reshard_get: failed to decode entry\n");
    return -EINVAL;
  }

  string key;
  cls_rgw_reshard_entry  entry;
  // 使用与入队相同的构键规则查找当前任务。
  op.entry.get_key(&key);
  // 缺键或存储值损坏时把读取错误返回给查询方。
  int ret = read_omap_entry(hctx, key, &entry);
  if (ret < 0) {
    return ret;
  }

  cls_rgw_reshard_get_ret op_ret;
  // 响应携带队列中实际保存的任务详情。
  op_ret.entry = entry;
  encode(op_ret, *out);
  return 0;
}

// 移除排队任务前可核对桶实例，防止误删同名新桶的任务。
static int rgw_reshard_remove(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  auto in_iter = in->cbegin();

  cls_rgw_reshard_remove_op op;
  try {
    // 解析租户、桶名和可选的桶实例标识。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: rgw_cls_reshard_remove: failed to decode entry\n");
    return -EINVAL;
  }

  string key;
  cls_rgw_reshard_entry  entry;
  // 队列键只由租户和桶名生成，需要另读值才能核对实例。
  cls_rgw_reshard_entry::generate_key(op.tenant, op.bucket_name, &key);
  // 预读失败会原样返回，包括任务已不存在的情况。
  int ret = read_omap_entry(hctx, key, &entry);
  if (ret < 0) {
    return ret;
  }

  // 指定实例与队列记录不同则保留现有任务并返回成功。
  if (!op.bucket_id.empty() &&
      entry.bucket_id != op.bucket_id) {
    return 0;
  }

  // 通过身份检查才实际移除队列键。
  ret = cls_cxx_map_remove_key(hctx, key);
  // 此处删除失败只记录日志并返回零，与前面的读取失败不同。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: failed to remove key: key=%s ret=%d", key.c_str(), ret);
    return 0;
  }
  return ret;
}

// 在桶索引分片头上切换重分片状态，独立于任务队列。
static int rgw_set_bucket_resharding(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_set_bucket_resharding_op op;

  auto in_iter = in->cbegin();
  try {
    // 从请求取得目标阶段，解码失败不修改头。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rgw_set_bucket_resharding: failed to decode entry\n");
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 先读取原头，保留原有计数和统计。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // 仅采用请求中的重分片状态，其他头字段沿用原值。
  header.new_instance.set_status(op.entry.reshard_status);

  // 将状态切换随分片头版本一起写回。
  return write_bucket_header(hctx, &header);
}

// 清除分片头中记录的新实例状态，使后续保护检查读取清除后的值。
static int rgw_clear_bucket_resharding(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_clear_bucket_resharding_op op;

  auto in_iter = in->cbegin();
  try {
    // 即使清除不需要新状态也要验证请求编码。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rgw_clear_bucket_resharding: failed to decode entry\n");
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 读取当前头以免覆盖分片统计及同步游标。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }
  // 清除新实例字段，此处不删除重分片日志键。
  header.new_instance.clear();

  // 保存清除结果并推进头版本。
  return write_bucket_header(hctx, &header);
}

// 向复合操作提供单独的重分片前置检查方法。
static int rgw_guard_bucket_resharding(cls_method_context_t hctx, bufferlist *in,  bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);

  cls_rgw_guard_bucket_resharding_op op;
  try {
    auto in_iter = in->cbegin();
    // 请求可指定受限时应返回的错误码。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode entry", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 读取当前分片头，读失败与调用方指定的忙错误分开返回。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  // 复用写路径的状态和阈值判断，不在检查方法内修改分片。
  return guard_bucket_resharding(hctx, header, op.ret_err);
}

// 查询分片头中的重分片状态，供外部协调流程判断当前阶段。
static int rgw_get_bucket_resharding(cls_method_context_t hctx,
				     bufferlist *in, bufferlist *out)
{
  CLS_LOG(10, "entered %s", __func__);
  cls_rgw_get_bucket_resharding_op op;

  auto in_iter = in->cbegin();
  try {
    // 验证查询请求格式后再访问分片头。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: %s: failed to decode entry", __func__);
    return -EINVAL;
  }

  rgw_bucket_dir_header header;
  // 读取失败时返回错误，避免把默认状态误报为空闲。
  int rc = read_bucket_header(hctx, &header);
  if (rc < 0) {
    CLS_LOG(1, "ERROR: %s: failed to read header", __func__);
    return rc;
  }

  cls_rgw_get_bucket_resharding_ret op_ret;
  // 仅返回新实例状态，不暴露其余目录统计。
  op_ret.new_instance = header.new_instance;

  // 将状态封装成客户端约定的查询响应。
  encode(op_ret, *out);

  return 0;
}

// OSD 加载 rgw 对象类时，将客户端使用的方法标识绑定到本文件的实现。
CLS_INIT(rgw)
{
  CLS_LOG(0, "Loaded rgw class!");

  // 类句柄用于归集方法，下面各方法句柄接收注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_rgw_bucket_init_index;
  cls_method_handle_t h_rgw_bucket_set_tag_timeout;
  cls_method_handle_t h_rgw_bucket_list;
  cls_method_handle_t h_rgw_bucket_check_index;
  cls_method_handle_t h_rgw_bucket_rebuild_index;
  cls_method_handle_t h_rgw_bucket_update_stats;
  cls_method_handle_t h_rgw_bucket_prepare_op;
  cls_method_handle_t h_rgw_bucket_complete_op;
  cls_method_handle_t h_rgw_bucket_link_olh;
  cls_method_handle_t h_rgw_bucket_unlink_instance_op;
  cls_method_handle_t h_rgw_bucket_read_olh_log;
  cls_method_handle_t h_rgw_bucket_trim_olh_log;
  cls_method_handle_t h_rgw_bucket_clear_olh;
  cls_method_handle_t h_rgw_bucket_refresh_instance;
  cls_method_handle_t h_rgw_obj_remove;
  cls_method_handle_t h_rgw_obj_store_pg_ver;
  cls_method_handle_t h_rgw_obj_check_attrs_prefix;
  cls_method_handle_t h_rgw_obj_check_mtime;
  cls_method_handle_t h_rgw_bi_get_op;
  cls_method_handle_t h_rgw_bi_put_op;
  cls_method_handle_t h_rgw_bi_put_entries_op;
  cls_method_handle_t h_rgw_bi_list_op;
  cls_method_handle_t h_rgw_reshard_log_trim_op;
  cls_method_handle_t h_rgw_bi_log_list_op;
  cls_method_handle_t h_rgw_bi_log_trim_op;
  cls_method_handle_t h_rgw_bi_log_resync_op;
  cls_method_handle_t h_rgw_bi_log_stop_op;
  cls_method_handle_t h_rgw_dir_suggest_changes;
  cls_method_handle_t h_rgw_user_usage_log_add;
  cls_method_handle_t h_rgw_user_usage_log_read;
  cls_method_handle_t h_rgw_user_usage_log_trim;
  cls_method_handle_t h_rgw_usage_log_clear;
  cls_method_handle_t h_rgw_gc_set_entry;
  cls_method_handle_t h_rgw_gc_defer_entry;
  cls_method_handle_t h_rgw_gc_list;
  cls_method_handle_t h_rgw_gc_remove;
  cls_method_handle_t h_rgw_lc_get_entry;
  cls_method_handle_t h_rgw_lc_set_entry;
  cls_method_handle_t h_rgw_lc_rm_entry;
  cls_method_handle_t h_rgw_lc_get_next_entry;
  cls_method_handle_t h_rgw_lc_put_head;
  cls_method_handle_t h_rgw_lc_get_head;
  cls_method_handle_t h_rgw_lc_list_entries;
  cls_method_handle_t h_rgw_mp_upload_part_info_update;
  cls_method_handle_t h_rgw_reshard_add;
  cls_method_handle_t h_rgw_reshard_list;
  cls_method_handle_t h_rgw_reshard_get;
  cls_method_handle_t h_rgw_reshard_remove;
  cls_method_handle_t h_rgw_set_bucket_resharding;
  cls_method_handle_t h_rgw_clear_bucket_resharding;
  cls_method_handle_t h_rgw_guard_bucket_resharding;
  cls_method_handle_t h_rgw_get_bucket_resharding;


  using namespace cls::rgw;

  // 注册客户端调用所指定的对象类名，取得类句柄。
  cls_register(ClassId::name, &h_class);

  // 使用同一类的类型化注册器关联方法声明、访问权限和 C++ 回调。
  ClassRegistrar<ClassId> cls(h_class);

  using namespace method;

  // Bucket Index
  // 两个初始化方法名共用同一实现，兼容不同客户端入口。
  cls.register_cxx_method(bucket_init_index, rgw_bucket_init_index, &h_rgw_bucket_init_index);
  cls.register_cxx_method(bucket_init_index2, rgw_bucket_init_index, &h_rgw_bucket_init_index);
  // 将标签超时设置与目录分页查询分别绑定到分片头和列表路径。
  cls.register_cxx_method(bucket_set_tag_timeout, rgw_bucket_set_tag_timeout, &h_rgw_bucket_set_tag_timeout);
  cls.register_cxx_method(bucket_list, rgw_bucket_list, &h_rgw_bucket_list);
  cls.register_cxx_method(bucket_check_index, rgw_bucket_check_index, &h_rgw_bucket_check_index);
  // 重建会写回计算头，分类统计调整则直接应用请求中的数值。
  cls.register_cxx_method(bucket_rebuild_index, rgw_bucket_rebuild_index, &h_rgw_bucket_rebuild_index);
  cls.register_cxx_method(bucket_update_stats, rgw_bucket_update_stats, &h_rgw_bucket_update_stats);
  // 准备和完成是两个独立调用，依靠目录项中保存的标签关联。
  cls.register_cxx_method(bucket_prepare_op, rgw_bucket_prepare_op, &h_rgw_bucket_prepare_op);
  cls.register_cxx_method(bucket_complete_op, rgw_bucket_complete_op, &h_rgw_bucket_complete_op);
  // 链接与解链共同维护实例、枚举副本和逻辑头。
  cls.register_cxx_method(bucket_link_olh, rgw_bucket_link_olh, &h_rgw_bucket_link_olh);
  cls.register_cxx_method(bucket_unlink_instance, rgw_bucket_unlink_instance, &h_rgw_bucket_unlink_instance_op);
  // 日志读取、确认裁剪与清头分别执行，读取本身不会删除待办。
  cls.register_cxx_method(bucket_read_olh_log, rgw_bucket_read_olh_log, &h_rgw_bucket_read_olh_log);
  cls.register_cxx_method(bucket_trim_olh_log, rgw_bucket_trim_olh_log, &h_rgw_bucket_trim_olh_log);
  cls.register_cxx_method(bucket_clear_olh, rgw_bucket_clear_olh, &h_rgw_bucket_clear_olh);
  // 单独刷新列表副本，无需再次切换逻辑头。
  cls.register_cxx_method(bucket_refresh_instance, rgw_bucket_refresh_instance, &h_rgw_bucket_refresh_instance);

  // Object
  // 对象删除和 PG 版本属性写入作用于客户端选定的对象。
  cls.register_cxx_method(obj_remove, rgw_obj_remove, &h_rgw_obj_remove);
  cls.register_cxx_method(obj_store_pg_ver, rgw_obj_store_pg_ver, &h_rgw_obj_store_pg_ver);
  // 属性和修改时间检查可作为后续同一复合操作的条件。
  cls.register_cxx_method(obj_check_attrs_prefix, rgw_obj_check_attrs_prefix, &h_rgw_obj_check_attrs_prefix);
  cls.register_cxx_method(obj_check_mtime, rgw_obj_check_mtime, &h_rgw_obj_check_mtime);

  // Bucket Index (BI) / Resharding
  // 原始索引的点查、单条回放和批量回放各有独立的方法标识。
  cls.register_cxx_method(bi_get, rgw_bi_get_op, &h_rgw_bi_get_op);
  cls.register_cxx_method(bi_put, rgw_bi_put_op, &h_rgw_bi_put_op);
  cls.register_cxx_method(bi_put_entries, rgw_bi_put_entries, &h_rgw_bi_put_entries_op);
  // 分段枚举可用于搬迁，增量清理由专门的方法触发。
  cls.register_cxx_method(bi_list, rgw_bi_list_op, &h_rgw_bi_list_op);
  cls.register_cxx_method(reshard_log_trim, rgw_reshard_log_trim_op, &h_rgw_reshard_log_trim_op);

  // 桶同步日志有自己的分页与裁剪区间。
  cls.register_cxx_method(bi_log_list, rgw_bi_log_list, &h_rgw_bi_log_list_op);
  cls.register_cxx_method(bi_log_trim, rgw_bi_log_trim, &h_rgw_bi_log_trim_op);
  // 将上层核查对象后提交的建议交给带版本检查的修复路径。
  cls.register_cxx_method(dir_suggest_changes, rgw_dir_suggest_changes, &h_rgw_dir_suggest_changes);

  // 恢复及停止同步都会写入对应的控制事件。
  cls.register_cxx_method(bi_log_resync, rgw_bi_log_resync, &h_rgw_bi_log_resync_op);
  cls.register_cxx_method(bi_log_stop, rgw_bi_log_stop, &h_rgw_bi_log_stop_op);

  // Usage Logging
  // 用量写入和查询共享两套索引，范围裁剪与整表清空分开提供。
  cls.register_cxx_method(user_usage_log_add, rgw_user_usage_log_add, &h_rgw_user_usage_log_add);
  cls.register_cxx_method(user_usage_log_read, rgw_user_usage_log_read, &h_rgw_user_usage_log_read);
  cls.register_cxx_method(user_usage_log_trim, rgw_user_usage_log_trim, &h_rgw_user_usage_log_trim);
  cls.register_cxx_method(usage_log_clear, rgw_usage_log_clear, &h_rgw_usage_log_clear);

  // Garbage Collection
  // 此组入口维护基于 OMAP 的回收链，按标签更新并按时间枚举。
  cls.register_cxx_method(gc_set_entry, rgw_cls_gc_set_entry, &h_rgw_gc_set_entry);
  cls.register_cxx_method(method::gc_defer_entry, rgw_cls_gc_defer_entry, &h_rgw_gc_defer_entry);
  cls.register_cxx_method(gc_list, rgw_cls_gc_list, &h_rgw_gc_list);
  cls.register_cxx_method(method::gc_remove, rgw_cls_gc_remove, &h_rgw_gc_remove);

  // Lifecycle Bucket List
  // 生命周期任务以桶为键，支持点查、覆盖、删除及向后遍历。
  cls.register_cxx_method(lc_get_entry, rgw_cls_lc_get_entry, &h_rgw_lc_get_entry);
  cls.register_cxx_method(lc_set_entry, rgw_cls_lc_set_entry, &h_rgw_lc_set_entry);
  cls.register_cxx_method(lc_rm_entry, rgw_cls_lc_rm_entry, &h_rgw_lc_rm_entry);
  cls.register_cxx_method(lc_get_next_entry, rgw_cls_lc_get_next_entry, &h_rgw_lc_get_next_entry);
  // 扫描进度使用独立头读写接口，任务列表可另行分页读取。
  cls.register_cxx_method(lc_put_head, rgw_cls_lc_put_head, &h_rgw_lc_put_head);
  cls.register_cxx_method(lc_get_head, rgw_cls_lc_get_head, &h_rgw_lc_get_head);
  cls.register_cxx_method(lc_list_entries, rgw_cls_lc_list_entries, &h_rgw_lc_list_entries);

  // Multipart
  // 上传元数据更新通过专用入口合并历史清单前缀。
  cls.register_cxx_method(mp_upload_part_info_update, rgw_mp_upload_part_info_update, &h_rgw_mp_upload_part_info_update);

  // Resharding
  // 队列方法管理待执行的重分片任务，按桶定位或按页读取。
  cls.register_cxx_method(reshard_add, rgw_reshard_add, &h_rgw_reshard_add);
  cls.register_cxx_method(reshard_list, rgw_reshard_list, &h_rgw_reshard_list);
  cls.register_cxx_method(reshard_get, rgw_reshard_get, &h_rgw_reshard_get);
  cls.register_cxx_method(reshard_remove, rgw_reshard_remove, &h_rgw_reshard_remove);

  // Resharding Attribute
  // 分片状态的设置、清除、前置检查与查询分别注册。
  cls.register_cxx_method(set_bucket_resharding, rgw_set_bucket_resharding, &h_rgw_set_bucket_resharding);
  cls.register_cxx_method(clear_bucket_resharding, rgw_clear_bucket_resharding, &h_rgw_clear_bucket_resharding);
  cls.register_cxx_method(method::guard_bucket_resharding, rgw_guard_bucket_resharding, &h_rgw_guard_bucket_resharding);
  cls.register_cxx_method(get_bucket_resharding, rgw_get_bucket_resharding, &h_rgw_get_bucket_resharding);

  return;
}
