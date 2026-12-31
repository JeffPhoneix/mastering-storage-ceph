// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rgw/cls_rgw_types.h"
#include "common/ceph_json.h"
#include "include/utime.h"

using std::list;
using std::string;

using ceph::bufferlist;
using ceph::Formatter;

// 将兼容旧格式的单个字符串拆成区域和可选的位置键。
void rgw_zone_set_entry::from_str(const string& s)
{
  // 只查找第一个冒号，位置键内部的冒号仍属于键本身。
  auto pos = s.find(':');
  // 旧记录可能只携带区域名。
  if (pos == string::npos) {
    zone = s;
    // 复用条目时清除先前的位置，避免误匹配旧桶。
    location_key.reset();
  } else {
    // 分隔符之前的内容作为区域标识。
    zone = s.substr(0, pos);
    // 即使冒号位于末尾也保留已提供的空键，与没有键区分。
    location_key = s.substr(pos + 1);
  }
}

// 把同步目标拼回旧读端能够读取的单个字符串。
string rgw_zone_set_entry::to_str() const
{
  // 先保留区域名作为无位置键时的完整结果。
  string s = zone;
  // 判断的是可选值是否存在，空字符串仍要写出冒号。
  if (location_key) {
    s = s + ":" + *location_key;
  }
  return s;
}

// 复用字符串编码，让新条目能放入旧格式的字符串集合。
void rgw_zone_set_entry::encode(bufferlist &bl) const
{
  /* no ENCODE_START, ENCODE_END for backward compatibility */
  // 将区域和位置合成一个元素，不额外写入可选值标志。
  ceph::encode(to_str(), bl);
}

// 从旧集合的单个字符串恢复同步目标。
void rgw_zone_set_entry::decode(bufferlist::const_iterator &bl)
{
  /* no DECODE_START, DECODE_END for backward compatibility */
  string s;
  // 先消费完整字符串，再解析内部的分隔符。
  ceph::decode(s, bl);
  from_str(s);
}

// 跨区日志的目标数组用 entry 字段承载单个目标。
void rgw_zone_set_entry::dump(Formatter *f) const
{
  encode_json("entry", to_str(), f);
}

// 从日志数组的元素中取出与二进制格式共用的文本。
void rgw_zone_set_entry::decode_json(JSONObj *obj) {
  string s;
  // 读取条目字段后沿用首个冒号的拆分规则。
  JSONDecoder::decode_json("entry", s, obj);
  from_str(s);
}
void rgw_zone_set::dump(Formatter *f) const
{
  encode_json("entries", entries, f);
}

list<rgw_zone_set> rgw_zone_set::generate_test_instances()
{
  list<rgw_zone_set> o;
  o.emplace_back();
  o.emplace_back();
  std::optional<string> loc_key = "loc_key";
  o.back().insert("zone1", loc_key);
  o.back().insert("zone2", loc_key);
  o.back().insert("zone3", loc_key);
  return o;
}

// 把本次同步经过的区域与位置作为一个整体加入轨迹。
void rgw_zone_set::insert(const string& zone, std::optional<string> location_key)
{
  // 集合按两部分的组合去重，同一区域的不同桶可以并存。
  entries.insert(rgw_zone_set_entry(zone, location_key));
}

// 增量同步据此判断指定目标是否已经处理过这条变更。
bool rgw_zone_set::exists(const string& zone, std::optional<string> location_key) const
{
  // 按完整键查找，未提供位置不会通配同一区域的所有桶。
  return entries.find(rgw_zone_set_entry(zone, location_key)) != entries.end();
}

// 跨区接口直接在指定字段下输出集合，省去额外的包装层。
void encode_json(const char *name, const rgw_zone_set& zs, ceph::Formatter *f)
{
  encode_json(name, zs.entries, f);
}

// 直接按集合读取远端返回的目标数组。
void decode_json_obj(rgw_zone_set& zs, JSONObj *obj)
{
  decode_json_obj(zs.entries, obj);
}

// 把桶日志的二进制操作编号转换为跨区接口约定的名称。
std::string_view to_string(RGWModifyOp op)
{
  switch (op) {
    // 写入的协议名称是 write，解析端也按此名称识别。
    case CLS_RGW_OP_ADD: return "write";
    case CLS_RGW_OP_DEL: return "del";
    case CLS_RGW_OP_CANCEL: return "cancel";
    // 普通链接和创建删除标记使用不同名称。
    case CLS_RGW_OP_LINK_OLH: return "link_olh";
    case CLS_RGW_OP_LINK_OLH_DM: return "link_olh_del";
    case CLS_RGW_OP_UNLINK_INSTANCE: return "unlink_instance";
    // 停止和重新同步作为控制事件单独传递。
    case CLS_RGW_OP_SYNCSTOP: return "syncstop";
    case CLS_RGW_OP_RESYNC: return "resync";
    // 未定义的编号与显式未知值都输出同一名称。
    default:
    case CLS_RGW_OP_UNKNOWN: return "unknown";
  }
}

// 从远端桶日志精确匹配操作名，不做大小写转换。
RGWModifyOp parse_modify_op(std::string_view name)
{
  // 写入名称映射回索引的新增操作。
  if (name == "write") {
    return CLS_RGW_OP_ADD;
  } else if (name == "del") {
    // 普通删除与移除版本实例分别处理。
    return CLS_RGW_OP_DEL;
  } else if (name == "cancel") {
    // 取消记录供同步端跳过已撤销的修改。
    return CLS_RGW_OP_CANCEL;
  } else if (name == "link_olh") {
    // 普通链接把逻辑头指向对象实例。
    return CLS_RGW_OP_LINK_OLH;
  } else if (name == "link_olh_del") {
    // 链接删除标记不能按普通对象写入处理。
    return CLS_RGW_OP_LINK_OLH_DM;
  } else if (name == "unlink_instance") {
    // 此操作针对具体版本实例。
    return CLS_RGW_OP_UNLINK_INSTANCE;
  } else if (name == "syncstop") {
    // 停同步记录可使增量同步在此处截断本批处理范围。
    return CLS_RGW_OP_SYNCSTOP;
  } else if (name == "resync") {
    // 重新同步是控制记录，无需当作对象数据复制。
    return CLS_RGW_OP_RESYNC;
  } else {
    // 不认识的名称保留为未知操作，解析函数本身不报错。
    return CLS_RGW_OP_UNKNOWN;
  }
}

// 将桶统计类别转换为对应的稳定名称。
std::string_view to_string(RGWObjCategory c)
{
  switch (c) {
    case RGWObjCategory::None: return "rgw.none";
    case RGWObjCategory::Main: return "rgw.main";
    case RGWObjCategory::Shadow: return "rgw.shadow";
    case RGWObjCategory::MultiMeta: return "rgw.multimeta";
    // 分段头与分段上传元数据分别命名。
    case RGWObjCategory::CloudTiered: return "rgw.cloudtiered";
    case RGWObjCategory::MultiPart: return "rgw.multipart";
    // 未知编号不会落入表示未分类的 rgw.none。
    default: return "unknown";
  }
}

list<rgw_bucket_pending_info> rgw_bucket_pending_info::generate_test_instances()
{
  list<rgw_bucket_pending_info> o;
  rgw_bucket_pending_info i;
  i.state = CLS_RGW_STATE_COMPLETE;
  i.op = CLS_RGW_OP_DEL;
  o.push_back(std::move(i));
  o.emplace_back();
  return o;
}

void rgw_bucket_pending_info::dump(Formatter *f) const
{
  encode_json("state", (int)state, f);
  utime_t ut(timestamp);
  encode_json("timestamp", ut, f);
  encode_json("op", (int)op, f);
}

// 从索引 JSON 中读取待定请求的数值状态和操作编号。
void rgw_bucket_pending_info::decode_json(JSONObj *obj) {
  int val;
  // 状态字段按整数读取后直接转换为枚举。
  JSONDecoder::decode_json("state", val, obj);
  state = (RGWPendingState)val;
  // 时间只读到局部变量，函数结束前没有写回成员。
  utime_t ut(timestamp);
  JSONDecoder::decode_json("timestamp", ut, obj);
  // 操作编号最终收窄到目录项使用的一个字节。
  JSONDecoder::decode_json("op", val, obj);
  op = (uint8_t)val;
}

// 读入对象名及实例标识，供嵌套的索引记录复用。
void cls_rgw_obj_key::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("instance", instance, obj);
}

list<rgw_bucket_dir_entry_meta> rgw_bucket_dir_entry_meta::generate_test_instances()
{
  list<rgw_bucket_dir_entry_meta> o;
  rgw_bucket_dir_entry_meta m;
  m.category = RGWObjCategory::Main;
  m.size = 100;
  m.etag = "etag";
  m.owner = "owner";
  m.owner_display_name = "display name";
  m.content_type = "content/type";
  m.restore_status = 2; // CloudRestored
  m.restore_expiry_date = ceph::real_time{std::chrono::seconds(1234567890)};
  o.push_back(std::move(m));
  o.emplace_back();
  return o;
}

void rgw_bucket_dir_entry_meta::dump(Formatter *f) const
{
  encode_json("category", (int)category, f);
  encode_json("size", size, f);
  utime_t ut(mtime);
  encode_json("mtime", ut, f);
  encode_json("etag", etag, f);
  encode_json("storage_class",
	      rgw_placement_rule::get_canonical_storage_class(storage_class),
	      f);
  encode_json("owner", owner, f);
  encode_json("owner_display_name", owner_display_name, f);
  encode_json("content_type", content_type, f);
  encode_json("accounted_size", accounted_size, f);
  encode_json("user_data", user_data, f);
  encode_json("appendable", appendable, f);
  encode_json("restore_status", static_cast<int>(restore_status), f);
  encode_json("restore_expiry_date", restore_expiry_date, f);
}

// 从索引 JSON 恢复对象属性和按类别统计所需的大小。
void rgw_bucket_dir_entry_meta::decode_json(JSONObj *obj) {
  int val;
  // 分类按数字转换，与分类名称的输出接口不同。
  JSONDecoder::decode_json("category", val, obj);
  category = static_cast<RGWObjCategory>(val);
  // 实际大小与后续的计费大小分别读取。
  JSONDecoder::decode_json("size", size, obj);
  utime_t ut;
  // 将解析出的修改时间转回目录项的实时时钟类型。
  JSONDecoder::decode_json("mtime", ut, obj);
  mtime = ut.to_real_time();
  // 依次恢复实体标签、存储类别和所有者信息。
  JSONDecoder::decode_json("etag", etag, obj);
  JSONDecoder::decode_json("storage_class", storage_class, obj);
  JSONDecoder::decode_json("owner", owner, obj);
  JSONDecoder::decode_json("owner_display_name", owner_display_name, obj);
  JSONDecoder::decode_json("content_type", content_type, obj);
  // 直接读取计费大小，此路径没有旧二进制布局的大小回退。
  JSONDecoder::decode_json("accounted_size", accounted_size, obj);
  JSONDecoder::decode_json("user_data", user_data, obj);
  // 追加能力和恢复属性分别从独立字段取得。
  JSONDecoder::decode_json("appendable", appendable, obj);
  int rs_val = 0;
  JSONDecoder::decode_json("restore_status", rs_val, obj);
  // 只将恢复编号的低八位保存到元数据。
  restore_status = static_cast<uint8_t>(rs_val);
  JSONDecoder::decode_json("restore_expiry_date", restore_expiry_date, obj);
}

list<rgw_bucket_dir_entry> rgw_bucket_dir_entry::generate_test_instances()
{
  list<rgw_bucket_dir_entry> o;

  for (auto& m : rgw_bucket_dir_entry_meta::generate_test_instances()) {
    rgw_bucket_dir_entry e;
    e.key.name = "name";
    e.ver.pool = 1;
    e.ver.epoch = 1234;
    e.locator = "locator";
    e.exists = true;
    e.meta = m;
    e.tag = "tag";

    o.push_back(std::move(e));
  }
  o.emplace_back();
  return o;
}

// 在跨区日志中用池号和代次两个字段表示对象版本。
void rgw_bucket_entry_ver::dump(Formatter *f) const
{
  encode_json("pool", pool, f);
  encode_json("epoch", epoch, f);
}

// 从远端日志的嵌套版本字段读取池号和代次。
void rgw_bucket_entry_ver::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("pool", pool, obj);
  JSONDecoder::decode_json("epoch", epoch, obj);
}

list<rgw_bucket_entry_ver> rgw_bucket_entry_ver::generate_test_instances()
{
  list<rgw_bucket_entry_ver> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().pool = 123;
  ls.back().epoch = 12322;
  return ls;
}


void rgw_bucket_dir_entry::dump(Formatter *f) const
{
  encode_json("name", key.name, f);
  encode_json("instance", key.instance , f);
  encode_json("ver", ver , f);
  encode_json("locator", locator , f);
  encode_json("exists", exists , f);
  encode_json("meta", meta , f);
  encode_json("tag", tag , f);
  encode_json("flags", (int)flags , f);
  encode_json("pending_map", pending_map, f);
  encode_json("versioned_epoch", versioned_epoch , f);
}

// 从 JSON 重建普通项或版本实例，未读取独立的索引版本号。
void rgw_bucket_dir_entry::decode_json(JSONObj *obj) {
  // 名称和实例直接位于目录项中，需组合成对象键。
  JSONDecoder::decode_json("name", key.name, obj);
  JSONDecoder::decode_json("instance", key.instance , obj);
  // 还原数据对象版本、定位信息和存在状态。
  JSONDecoder::decode_json("ver", ver , obj);
  JSONDecoder::decode_json("locator", locator , obj);
  JSONDecoder::decode_json("exists", exists , obj);
  // 读取计费元数据及当前标签，待定请求由后面的映射恢复。
  JSONDecoder::decode_json("meta", meta , obj);
  JSONDecoder::decode_json("tag", tag , obj);
  int val;
  // 组合标志先按整数读取，再保存为十六位掩码。
  JSONDecoder::decode_json("flags", val , obj);
  flags = (uint16_t)val;
  // 待定映射保留未结操作，版本代次供排序使用。
  JSONDecoder::decode_json("pending_map", pending_map, obj);
  JSONDecoder::decode_json("versioned_epoch", versioned_epoch, obj);
}

static void dump_bi_entry(bufferlist bl, BIIndexType index_type, Formatter *formatter)
{
  auto iter = bl.cbegin();
  switch (index_type) {
    case BIIndexType::Plain:
    case BIIndexType::Instance:
      {
        rgw_bucket_dir_entry entry;
        decode(entry, iter);
        encode_json("entry", entry, formatter);
      }
      break;
    case BIIndexType::OLH:
      {
        rgw_bucket_olh_entry entry;
        decode(entry, iter);
        encode_json("entry", entry, formatter);
      }
      break;
    case BIIndexType::ReshardDeleted:
      {
        rgw_bucket_deleted_entry entry;
        decode(entry, iter);
        encode_json("entry", entry, formatter);
      }
      break;
    default:
      break;
  }
}

// 按索引类型将导入的结构化条目重新编码为 OMAP 值。
void rgw_cls_bi_entry::decode_json(JSONObj *obj, cls_rgw_obj_key *effective_key) {
  // 原始索引键与下方可选返回的对象键分别读取。
  JSONDecoder::decode_json("idx", idx, obj);
  string s;
  // 类型名称决定嵌套条目的解码布局。
  JSONDecoder::decode_json("type", s, obj);
  // 普通项和实例项的类型不同，但共享目录项布局。
  if (s == "plain") {
    type = BIIndexType::Plain;
  } else if (s == "instance") {
    type = BIIndexType::Instance;
  } else if (s == "olh") {
    // 逻辑头需要保留待回放的操作日志。
    type = BIIndexType::OLH;
  } else if (s == "resharddeleted") {
    // 重分片删除记录只保留对象键。
    type = BIIndexType::ReshardDeleted;
  } else {
    // 未识别的类型不会选用任何内层编码器。
    type = BIIndexType::Invalid;
  }
  using ceph::encode;
  // 仅对识别出的类型追加二进制数据。
  switch (type) {
    case BIIndexType::Plain:
    case BIIndexType::Instance:
      {
        // 两类目录项共用元数据、版本和待定映射。
        rgw_bucket_dir_entry entry;
        JSONDecoder::decode_json("entry", entry, obj);
        // 将还原的目录项追加到外层数据缓冲区。
        encode(entry, data);

        // 调用方需要计算分片时才回传实际对象键。
        if (effective_key) {
          *effective_key = entry.key;
        }
      }
      break;
    case BIIndexType::OLH:
      {
        // 先还原逻辑头指向与日志，再按逻辑头布局写入。
        rgw_bucket_olh_entry entry;
        JSONDecoder::decode_json("entry", entry, obj);
        encode(entry, data);

        // 从逻辑头内部取得实例键，不解析外层索引字符串。
        if (effective_key) {
          *effective_key = entry.key;
        }
      }
      break;
      case BIIndexType::ReshardDeleted:
      {
        // 删除记录没有目录元数据，单独按键编码。
        rgw_bucket_deleted_entry entry;
        JSONDecoder::decode_json("entry", entry, obj);
        encode(entry, data);

        // 即便删除了原对象，也可向调用方返回分片所需的键。
        if (effective_key) {
          *effective_key = entry.key;
        }
      }
      break;
    // 无效类型不追加数据，也不改写调用方的对象键。
    default:
      break;
  }
}

void rgw_cls_bi_entry::dump(Formatter *f) const
{
  string type_str;
  switch (type) {
  case BIIndexType::Plain:
    type_str = "plain";
    break;
  case BIIndexType::Instance:
    type_str = "instance";
    break;
  case BIIndexType::OLH:
    type_str = "olh";
    break;
  case BIIndexType::ReshardDeleted:
    type_str = "resharddeleted";
    break;
  default:
    type_str = "invalid";
  }
  encode_json("type", type_str, f);
  encode_json("idx", idx, f);
  dump_bi_entry(data, type, f);
}

// 为重分片提取对象键并计算单项统计，返回值决定能否合入桶头。
bool rgw_cls_bi_entry::get_info(cls_rgw_obj_key *key,
                                RGWObjCategory *category,
                                rgw_bucket_category_stats *accounted_stats) const
{
  using ceph::decode;
  // 从原值开头解码，格式错误由解码器抛出。
  auto iter = data.cbegin();
  // 逻辑头只提供分片键，不能重复计算其指向的版本。
  if (type == BIIndexType::OLH) {
    rgw_bucket_olh_entry entry;
    decode(entry, iter);
    // 交出对象键后立即返回，分类和统计输出均未写入。
    *key = std::move(entry.key);
    return false;
  }
  // 重分片删除记录不含可供统计的目录项。
  if (type == BIIndexType::ReshardDeleted) {
    rgw_bucket_deleted_entry entry;
    decode(entry, iter);
    // 仍要返回键，以便定位需要删除旧值的目标分片。
    *key = std::move(entry.key);
    return false;
  }

  // 其余类型先尝试按目录项解码，此处尚未判断是否计数。
  rgw_bucket_dir_entry entry;
  decode(entry, iter);
  // 提取分片所需的对象键和桶头统计类别。
  *key = entry.key;
  *category = entry.meta.category;
  // 先累加候选值，调用方应为每项提供独立的零初值统计。
  accounted_stats->num_entries++;
  accounted_stats->total_size += entry.meta.accounted_size;
  // 先对本项的计费字节数按块取整，再加入总量。
  accounted_stats->total_size_rounded += cls_rgw_get_rounded_size(entry.meta.accounted_size);
  // 实际大小直接取对象大小，不使用取整后的计费值。
  accounted_stats->actual_size += entry.meta.size;
  // 普通键可能也是版本列表项，只有存在且无任何标志才计数。
  if (type == BIIndexType::Plain) {
    return entry.exists && entry.flags == 0;
  } else if (type == BIIndexType::Instance) {
    // 实例键只检查存在位，历史版本无需是当前版本。
    return entry.exists;
  }
  // 其他类型即使成功读出目录项，也不能据此合并统计。
  return false;
}

list<rgw_cls_bi_entry> rgw_cls_bi_entry::generate_test_instances()
{
  using ceph::encode;
  list<rgw_cls_bi_entry> o;
  rgw_cls_bi_entry m;
  rgw_bucket_olh_entry entry;
  entry.delete_marker = true;
  entry.epoch = 1234;
  entry.tag = "tag";
  entry.key.name = "key.name";
  entry.key.instance = "key.instance";
  entry.exists = true;
  entry.pending_removal = true;
  m.type = BIIndexType::OLH;
  m.idx = "idx";
  encode(entry, m.data);
  o.push_back(std::move(m));
  o.emplace_back();
  return o;
}

void rgw_bucket_olh_entry::dump(Formatter *f) const
{
  encode_json("key", key, f);
  encode_json("delete_marker", delete_marker, f);
  encode_json("epoch", epoch, f);
  ceph::real_time tp {std::chrono::nanoseconds (epoch)};
  utime_t ut(tp);
  encode_json("epoch_timestamp", ut, f);
  encode_json("pending_log", pending_log, f);
  encode_json("tag", tag, f);
  encode_json("exists", exists, f);
  encode_json("pending_removal", pending_removal, f);
}

// 从索引记录恢复逻辑头指向和待回放操作。
void rgw_bucket_olh_entry::decode_json(JSONObj *obj)
{
  // 先恢复目标实例、删除属性及最新代次。
  JSONDecoder::decode_json("key", key, obj);
  JSONDecoder::decode_json("delete_marker", delete_marker, obj);
  JSONDecoder::decode_json("epoch", epoch, obj);
  // 读取各代日志和标识这轮逻辑头的标签。
  JSONDecoder::decode_json("pending_log", pending_log, obj);
  JSONDecoder::decode_json("tag", tag, obj);
  // 存在状态与待移除状态独立恢复。
  JSONDecoder::decode_json("exists", exists, obj);
  JSONDecoder::decode_json("pending_removal", pending_removal, obj);
}

list<rgw_bucket_olh_entry> rgw_bucket_olh_entry::generate_test_instances()
{
  list<rgw_bucket_olh_entry> o;
  rgw_bucket_olh_entry entry;
  entry.delete_marker = true;
  entry.epoch = 1234;
  entry.tag = "tag";
  entry.key.name = "key.name";
  entry.key.instance = "key.instance";
  entry.exists = true;
  entry.pending_removal = true;
  o.push_back(std::move(entry));
  o.emplace_back();
  return o;
}

void rgw_bucket_deleted_entry::dump(Formatter *f) const
{
  encode_json("key", key, f);
}

// 重分片删除记录只需从嵌套字段取回对象键。
void rgw_bucket_deleted_entry::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("key", key, obj);
}

list<rgw_bucket_deleted_entry> rgw_bucket_deleted_entry::generate_test_instances()
{
  list<rgw_bucket_deleted_entry> o;
  rgw_bucket_deleted_entry entry;
  entry.key.name = "key.name";
  entry.key.instance = "key.instance";
  o.push_back(std::move(entry));
  o.emplace_back();
  return o;
}

list<rgw_bucket_olh_log_entry> rgw_bucket_olh_log_entry::generate_test_instances()
{
  list<rgw_bucket_olh_log_entry> o;
  rgw_bucket_olh_log_entry entry;
  entry.epoch = 1234;
  entry.op = CLS_RGW_OLH_OP_LINK_OLH;
  entry.op_tag = "op_tag";
  entry.key.name = "key.name";
  entry.key.instance = "key.instance";
  entry.delete_marker = true;
  o.push_back(std::move(entry));
  o.emplace_back();
  return o;
}

void rgw_bucket_olh_log_entry::dump(Formatter *f) const
{
  encode_json("epoch", epoch, f);
  const char *op_str;
  switch (op) {
    case CLS_RGW_OLH_OP_LINK_OLH:
      op_str = "link_olh";
      break;
    case CLS_RGW_OLH_OP_UNLINK_OLH:
      op_str = "unlink_olh";
      break;
    case CLS_RGW_OLH_OP_REMOVE_INSTANCE:
      op_str = "remove_instance";
      break;
    case CLS_RGW_OLH_OP_STALE:
      op_str = "stale_olh_op";
      break;
    default:
      op_str = "unknown";
  }
  encode_json("op", op_str, f);
  encode_json("op_tag", op_tag, f);
  encode_json("key", key, f);
  encode_json("delete_marker", delete_marker, f);
}

// 将本区逻辑头日志的文本动作还原为回放操作。
void rgw_bucket_olh_log_entry::decode_json(JSONObj *obj)
{
  // 先读取操作所属的代次，再解释动作名。
  JSONDecoder::decode_json("epoch", epoch, obj);
  string op_str;
  JSONDecoder::decode_json("op", op_str, obj);
  // 链接操作更新逻辑头指向。
  if (op_str == "link_olh") {
    op = CLS_RGW_OLH_OP_LINK_OLH;
  } else if (op_str == "unlink_olh") {
    // 解除逻辑头与删除某个实例使用不同操作。
    op = CLS_RGW_OLH_OP_UNLINK_OLH;
  } else if (op_str == "remove_instance") {
    // 移除操作只针对日志指明的实例。
    op = CLS_RGW_OLH_OP_REMOVE_INSTANCE;
  } else if (op_str == "stale_olh_op") {
    // 过期操作仍可用于清理匹配的待定属性。
    op = CLS_RGW_OLH_OP_STALE;
  } else {
    // 未识别的动作保留未知编号。
    op = CLS_RGW_OLH_OP_UNKNOWN;
  }
  // 标签用于匹配待定属性，键及删除标记描述操作目标。
  JSONDecoder::decode_json("op_tag", op_tag, obj);
  JSONDecoder::decode_json("key", key, obj);
  JSONDecoder::decode_json("delete_marker", delete_marker, obj);
}

// 从远端返回的桶索引日志还原增量同步所需的记录。
void rgw_bi_log_entry::decode_json(JSONObj *obj)
{
  // 日志游标与操作标签分别读取，二者不可互换。
  JSONDecoder::decode_json("op_id", id, obj);
  JSONDecoder::decode_json("op_tag", tag, obj);
  string op_str;
  JSONDecoder::decode_json("op", op_str, obj);
  // 解析操作名后还要结合下方的状态判断是否应用。
  op = parse_modify_op(op_str);
  // 同步端按对象名和实例组合区分不同版本的修改。
  JSONDecoder::decode_json("object", object, obj);
  JSONDecoder::decode_json("instance", instance, obj);
  string state_str;
  JSONDecoder::decode_json("state", state_str, obj);
  // 待定变更尚不能作为完成的对象修改同步。
  if (state_str == "pending") {
    state = CLS_RGW_STATE_PENDING_MODIFY;
  } else if (state_str == "complete") {
    // 仅完整匹配完成状态时才标记为已完成。
    state = CLS_RGW_STATE_COMPLETE;
  } else {
    // 包括 invalid 在内的其他状态均保留为未知。
    state = CLS_RGW_STATE_UNKNOWN;
  }
  // 先恢复索引版本，再将文本时间转换为实时时刻。
  JSONDecoder::decode_json("index_ver", index_ver, obj);
  utime_t ut;
  JSONDecoder::decode_json("timestamp", ut, obj);
  timestamp = ut.to_real_time();
  uint32_t f;
  // 从原始标志读取版本语义，不依赖派生的布尔展示字段。
  JSONDecoder::decode_json("bilog_flags", f, obj);
  // 对象版本从独立的嵌套结构恢复。
  JSONDecoder::decode_json("ver", ver, obj);
  // 日志成员只保留标志值的低十六位。
  bilog_flags = (uint16_t)f;
  // 删除标记可携带所有者及显示名。
  JSONDecoder::decode_json("owner", owner, obj);
  JSONDecoder::decode_json("owner_display_name", owner_display_name, obj);
  // 恢复已同步的区域和位置，供下游按目标去重。
  JSONDecoder::decode_json("zones_trace", zones_trace, obj);
}

// 桶日志列举接口逐条输出此格式，由远端增量同步解析。
void rgw_bi_log_entry::dump(Formatter *f) const
{
  // 同时发送分页标识和操作标签。
  f->dump_string("op_id", id);
  f->dump_string("op_tag", tag);
  // 操作名称必须与远端解析器使用的名称一致。
  f->dump_string("op", to_string(op));
  f->dump_string("object", object);
  f->dump_string("instance", instance);

  // 将状态编号映射为接收端识别的文本。
  switch (state) {
    case CLS_RGW_STATE_PENDING_MODIFY:
      f->dump_string("state", "pending");
      break;
    case CLS_RGW_STATE_COMPLETE:
      f->dump_string("state", "complete");
      break;
    // 未知状态输出为无效值，接收端不会当作完成。
    default:
      f->dump_string("state", "invalid");
      break;
  }

  // 索引版本与下面的对象版本分开传输。
  f->dump_int("index_ver", index_ver);
  utime_t ut(timestamp);
  // 时间按协调世界时输出并保留纳秒部分。
  ut.gmtime_nsec(f->dump_stream("timestamp"));
  // 对象版本嵌套保存池号和代次。
  f->open_object_section("ver");
  ver.dump(f);
  f->close_section();
  // 原始掩码保留所有标志，额外的版本布尔值只反映其中一位。
  f->dump_int("bilog_flags", bilog_flags);
  f->dump_bool("versioned", (bilog_flags & RGW_BILOG_FLAG_VERSIONED_OP) != 0);
  // 所有者信息随删除标记传递。
  f->dump_string("owner", owner);
  f->dump_string("owner_display_name", owner_display_name);
  // 直接输出目标集合，供接收端恢复同步轨迹。
  encode_json("zones_trace", zones_trace, f);
}

list<rgw_bi_log_entry> rgw_bi_log_entry::generate_test_instances()
{
  list<rgw_bi_log_entry> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().id = "midf";
  ls.back().object = "obj";
  ls.back().timestamp = ceph::real_clock::from_ceph_timespec({ceph_le32(2), ceph_le32(3)});
  ls.back().index_ver = 4323;
  ls.back().tag = "tagasdfds";
  ls.back().op = CLS_RGW_OP_DEL;
  ls.back().state = CLS_RGW_STATE_PENDING_MODIFY;
  return ls;
}

list<rgw_bucket_category_stats> rgw_bucket_category_stats::generate_test_instances()
{
  list<rgw_bucket_category_stats> o;
  rgw_bucket_category_stats s;
  s.total_size = 1024;
  s.total_size_rounded = 4096;
  s.num_entries = 2;
  s.actual_size = 1024;
  o.push_back(std::move(s));
  o.emplace_back();
  return o;
}

void rgw_bucket_category_stats::dump(Formatter *f) const
{
  f->dump_unsigned("total_size", total_size);
  f->dump_unsigned("total_size_rounded", total_size_rounded);
  f->dump_unsigned("num_entries", num_entries);
  f->dump_unsigned("actual_size", actual_size);
}

list<rgw_bucket_dir_header> rgw_bucket_dir_header::generate_test_instances()
{
  list<rgw_bucket_dir_header> o;
  list<rgw_bucket_category_stats> l = rgw_bucket_category_stats::generate_test_instances();


  uint8_t i = 0;
  for (auto iter = l.begin(); iter != l.end(); ++iter, ++i) {
    RGWObjCategory c = static_cast<RGWObjCategory>(i);
    rgw_bucket_dir_header h;
    rgw_bucket_category_stats& s = *iter;
    h.stats[c] = s;

    o.push_back(std::move(h));
  }

  o.emplace_back();
  return o;
}

void rgw_bucket_dir_header::dump(Formatter *f) const
{
  f->dump_int("ver", ver);
  f->dump_int("master_ver", master_ver);
  f->open_array_section("stats");
  for (auto iter = stats.begin(); iter != stats.end(); ++iter) {
    f->dump_int("category", int(iter->first));
    f->open_object_section("category_stats");
    iter->second.dump(f);
    f->close_section();
  }
  f->close_section();
  ::encode_json("new_instance", new_instance, f);
  f->dump_int("reshardlog_entries", reshardlog_entries);
}

list<rgw_bucket_dir> rgw_bucket_dir::generate_test_instances()
{
  list<rgw_bucket_dir> o;

  list<rgw_bucket_dir_header> l = rgw_bucket_dir_header::generate_test_instances();

  for (auto iter = l.begin(); iter != l.end(); ++iter) {
    rgw_bucket_dir d;
    rgw_bucket_dir_header& h = *iter;
    d.header = h;

    list<rgw_bucket_dir_entry *> el;
    for (auto eiter = el.begin(); eiter != el.end(); ++eiter) {
      rgw_bucket_dir_entry *e = *eiter;
      d.m[e->key.name] = *e;

      delete e;
    }

    o.push_back(std::move(d));
  }

  o.emplace_back();
  return o;
}

void rgw_bucket_dir::dump(Formatter *f) const
{
  f->open_object_section("header");
  header.dump(f);
  f->close_section();
  auto iter = m.cbegin();
  f->open_array_section("map");
  for (; iter != m.cend(); ++iter) {
    f->dump_string("key", iter->first);
    f->open_object_section("dir_entry");
    iter->second.dump(f);
    f->close_section();
  }
  f->close_section();
}

list<rgw_s3select_usage_data> rgw_s3select_usage_data::generate_test_instances()
{
  list<rgw_s3select_usage_data> o;
  rgw_s3select_usage_data s;
  s.bytes_processed = 1024;
  s.bytes_returned = 512;
  o.push_back(std::move(s));
  o.emplace_back();
  return o;
}

void rgw_s3select_usage_data::dump(Formatter *f) const
{
  f->dump_unsigned("bytes_processed", bytes_processed);
  f->dump_unsigned("bytes_returned", bytes_returned);
}

list<rgw_usage_data> rgw_usage_data::generate_test_instances()
{
  list<rgw_usage_data> o;
  rgw_usage_data s;
  s.bytes_sent = 1024;
  s.bytes_received = 1024;
  s.ops = 2;
  s.successful_ops = 1;
  o.push_back(std::move(s));
  o.emplace_back();
  return o;
}

void rgw_usage_data::dump(Formatter *f) const
{
  f->dump_int("bytes_sent", bytes_sent);
  f->dump_int("bytes_received", bytes_received);
  f->dump_int("ops", ops);
  f->dump_int("successful_ops", successful_ops);
}

list<rgw_usage_log_info> rgw_usage_log_info::generate_test_instances()
{
  list<rgw_usage_log_info> o;
  rgw_usage_log_info s;
  std::string owner = "owner";
  std::string payer = "payer";
  std::string bucket = "bucket";

  rgw_usage_log_entry r(owner, payer, bucket);
  s.entries.push_back(r);
  o.push_back(std::move(s));
  o.emplace_back();
  return o;
}

void rgw_usage_log_info::dump(Formatter *f) const
{
  encode_json("entries", entries, f);
}

list<rgw_user_bucket> rgw_user_bucket::generate_test_instances()
{
  list<rgw_user_bucket> o;
  rgw_user_bucket s;
  s.user = "user";
  s.bucket = "bucket";
  o.push_back(std::move(s));
  o.emplace_back();
  return o;
}

void rgw_user_bucket::dump(Formatter *f) const
{
  f->dump_string("user", user);
  f->dump_string("bucket", bucket);
}

void rgw_usage_log_entry::dump(Formatter *f) const
{
  f->dump_string("owner", owner.to_str());
  f->dump_string("payer", payer.to_str());
  f->dump_string("bucket", bucket);
  f->dump_unsigned("epoch", epoch);

  f->open_object_section("total_usage");
  f->dump_unsigned("bytes_sent", total_usage.bytes_sent);
  f->dump_unsigned("bytes_received", total_usage.bytes_received);
  f->dump_unsigned("ops", total_usage.ops);
  f->dump_unsigned("successful_ops", total_usage.successful_ops);
  f->close_section();

  f->open_array_section("categories");
  if (usage_map.size() > 0) {
    for (auto it = usage_map.begin(); it != usage_map.end(); it++) {
      const rgw_usage_data& total_usage = it->second;
      f->open_object_section("entry");
      f->dump_string("category", it->first.c_str());
      f->dump_unsigned("bytes_sent", total_usage.bytes_sent);
      f->dump_unsigned("bytes_received", total_usage.bytes_received);
      f->dump_unsigned("ops", total_usage.ops);
      f->dump_unsigned("successful_ops", total_usage.successful_ops);
      f->close_section();
    }
  }
  f->close_section();

  f->open_object_section("s3select");
  f->dump_unsigned("bytes_processed", s3select_usage.bytes_processed);
  f->dump_unsigned("bytes_returned", s3select_usage.bytes_returned);
  f->close_section();
}

list<rgw_usage_log_entry> rgw_usage_log_entry::generate_test_instances()
{
  list<rgw_usage_log_entry> o;
  rgw_usage_log_entry entry;
  rgw_usage_data usage_data{1024, 2048};
  rgw_s3select_usage_data s3select_usage_data{8192, 4096};
  entry.owner = rgw_user("owner");
  entry.payer = rgw_user("payer");
  entry.bucket = "bucket";
  entry.epoch = 1234;
  entry.total_usage.bytes_sent = usage_data.bytes_sent;
  entry.total_usage.bytes_received = usage_data.bytes_received;
  entry.total_usage.ops = usage_data.ops;
  entry.total_usage.successful_ops = usage_data.successful_ops;
  entry.usage_map["get_obj"] = usage_data;
  entry.s3select_usage = s3select_usage_data;
  o.push_back(std::move(entry));
  o.emplace_back();
  return o;
}

std::string to_string(cls_rgw_reshard_initiator i) {
  switch (i) {
  case cls_rgw_reshard_initiator::Unknown:
    return "unknown";
  case cls_rgw_reshard_initiator::Admin:
    return "administrator";
  case cls_rgw_reshard_initiator::Dynamic:
    return "dynamic resharding";
  default:
    return "error";
  }
}

// 生成重分片队列使用的 OMAP 键，同租户同桶共享一个位置。
void cls_rgw_reshard_entry::generate_key(const string& tenant, const string& bucket_name, string *key)
{
  // 空租户仍保留开头的冒号，桶实例标识不参与拼接。
  *key = tenant + ":" + bucket_name;
}

// 用当前任务的桶身份定位队列项。
void cls_rgw_reshard_entry::get_key(string *key) const
{
  // 让队列写入与移除使用相同的租户和桶名组合。
  generate_key(tenant, bucket_name, key);
}

void cls_rgw_reshard_entry::dump(Formatter *f) const
{
  utime_t ut(time);
  encode_json("time", ut, f);
  encode_json("tenant", tenant, f);
  encode_json("bucket_name", bucket_name, f);
  encode_json("bucket_id", bucket_id, f);
  encode_json("old_num_shards", old_num_shards, f);
  encode_json("tentative_new_num_shards", new_num_shards, f);
  encode_json("initiator", to_string(initiator), f);
}

list<cls_rgw_reshard_entry> cls_rgw_reshard_entry::generate_test_instances()
{
  list<cls_rgw_reshard_entry> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().time = ceph::real_clock::from_ceph_timespec({ceph_le32(2), ceph_le32(3)});
  ls.back().tenant = "tenant";
  ls.back().bucket_name = "bucket1""";
  ls.back().bucket_id = "bucket_id";
  ls.back().old_num_shards = 8;
  ls.back().new_num_shards = 64;
  return ls;
}

void cls_rgw_bucket_instance_entry::dump(Formatter *f) const
{
  encode_json("reshard_status", to_string(reshard_status), f);
}

list<cls_rgw_bucket_instance_entry> cls_rgw_bucket_instance_entry::generate_test_instances()
{
  list<cls_rgw_bucket_instance_entry> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().reshard_status = RESHARD_STATUS::IN_PROGRESS;
  return ls;
}

void cls_rgw_lc_entry::dump(Formatter *f) const
{
  encode_json("bucket", bucket, f);
  encode_json("start_time", start_time, f);
  encode_json("status", status, f);
}

list<cls_rgw_lc_entry> cls_rgw_lc_entry::generate_test_instances()
{
  list<cls_rgw_lc_entry> o;
  cls_rgw_lc_entry s;
  s.bucket = "bucket";
  s.start_time = 10;
  s.status = 1;
  o.push_back(std::move(s));
  o.emplace_back();
  return o;
}

void cls_rgw_lc_obj_head::dump(Formatter *f) const 
{
  encode_json("start_date", start_date, f);
  encode_json("marker", marker, f);
}

list<cls_rgw_lc_obj_head> cls_rgw_lc_obj_head::generate_test_instances()
{
  return {};
}

std::ostream& operator<<(std::ostream& out, cls_rgw_reshard_status status) {
  switch (status) {
  case cls_rgw_reshard_status::NOT_RESHARDING:
    out << "NOT_RESHARDING";
    break;
  case cls_rgw_reshard_status::IN_LOGRECORD:
    out << "IN_LOGRECORD";
    break;
  case cls_rgw_reshard_status::IN_PROGRESS:
    out << "IN_PROGRESS";
    break;
  case cls_rgw_reshard_status::DONE:
    out << "DONE";
    break;
  default:
    out << "UNKNOWN_STATUS";
  }

  return out;
}
