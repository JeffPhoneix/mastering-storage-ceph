// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <iostream>
#include <sstream>
#include <string>

#include "cls/user/cls_user_types.h"

#include "rgw_account.h"
#include "rgw_basic_types.h"
#include "rgw_bucket.h"
#include "rgw_xml.h"

#include "common/ceph_json.h"
#include "common/Formatter.h"
#include "cls/user/cls_user_types.h"
#include "cls/rgw/cls_rgw_types.h"

using std::ostream;
using std::string;
using std::stringstream;

using namespace std;

// JSON 中的用户标识是单个字符串，由用户类型拆出各组成部分。
void decode_json_obj(rgw_user& val, JSONObj *obj)
{
  val.from_str(obj->get_data());
}

// 通过统一的用户字符串格式保留租户等限定信息。
void encode_json(const char *name, const rgw_user& val, Formatter *f)
{
  f->dump_string(name, val.to_str());
}

// 先生成同一份用户标识，再交给字符串的 XML 编码入口。
void encode_xml(const char *name, const rgw_user& val, Formatter *f)
{
  encode_xml(name, val.to_str(), f);
}

// 从用户桶记录还原网关桶，租户来自所属用户。
rgw_bucket::rgw_bucket(const rgw_user& u, const cls_user_bucket& b) :
    tenant(u.tenant),
    name(b.name),
    marker(b.marker),
    bucket_id(b.bucket_id),
    // 显式放置分别保留数据、额外数据和索引所在的池。
    explicit_placement(b.explicit_placement.data_pool,
                       b.explicit_placement.data_extra_pool,
                       b.explicit_placement.index_pool)
{
}

// 写回用户桶记录时只复制桶字段，租户由用户上下文提供。
void rgw_bucket::convert(cls_user_bucket *b) const
{
  // 桶名、标记和实例标识分别保留，避免同名重建后混淆实例。
  b->name = name;
  b->marker = marker;
  b->bucket_id = bucket_id;
  // 三种池分别转为存储记录使用的字符串表示。
  b->explicit_placement.data_pool = explicit_placement.data_pool.to_str();
  b->explicit_placement.data_extra_pool = explicit_placement.data_extra_pool.to_str();
  b->explicit_placement.index_pool = explicit_placement.index_pool.to_str();
}

// 按调用者给出的分隔符决定桶键是否包含租户和实例标识。
std::string rgw_bucket::get_key(char tenant_delim, char id_delim, size_t reserve) const
{
  // 按所有字段都存在估算容量，另加调用方后续追加所需的字节数。
  const size_t max_len = tenant.size() + sizeof(tenant_delim) +
      name.size() + sizeof(id_delim) + bucket_id.size() + reserve;

  std::string key;
  // 仅预留容量，未启用的字段不会留下占位字符。
  key.reserve(max_len);
  // 租户非空且分隔符非零时才生成租户前缀。
  if (!tenant.empty() && tenant_delim) {
    key.append(tenant);
    key.append(1, tenant_delim);
  }
  // 桶名是各类键共同保留的部分。
  key.append(name);
  // 需要区分桶实例时才追加非空实例标识。
  if (!bucket_id.empty() && id_delim) {
    key.append(1, id_delim);
    key.append(bucket_id);
  }
  return key;
}

list<rgw_bucket> rgw_bucket::generate_test_instances()
{
  list<rgw_bucket> o;
  rgw_bucket b;
  init_bucket(&b, "tenant", "name", "pool", ".index_pool", "marker", "123");
  o.push_back(std::move(b));
  o.emplace_back();
  return o;
}

// 在桶键之后按需附加索引分片编号。
std::string rgw_bucket_shard::get_key(char tenant_delim, char id_delim,
                                      char shard_delim, size_t reserve) const
{
  // 为分隔符和十进制编号预留容量，不向键中写入结束符。
  static constexpr size_t shard_len{12}; // ":4294967295\0"
  // 把分片后缀和外部预留量一次交给桶键生成器。
  auto key = bucket.get_key(tenant_delim, id_delim, reserve + shard_len);
  // 零号分片有效，负值或禁用分隔符时只返回桶键。
  if (shard_id >= 0 && shard_delim) {
    key.append(1, shard_delim);
    // 后缀使用十进制文本，不能作为固定宽度数值排序。
    key.append(std::to_string(shard_id));
  }
  return key;
}

// 二进制格式先写整个桶再写分片号，不受文本键分隔符影响。
void encode(const rgw_bucket_shard& b, bufferlist& bl, uint64_t f)
{
  // 向两项编码传递相同的特性掩码。
  encode(b.bucket, bl, f);
  encode(b.shard_id, bl, f);
}

// 从同一迭代器依次取出桶和紧随其后的分片编号。
void decode(rgw_bucket_shard& b, bufferlist::const_iterator& bl)
{
  decode(b.bucket, bl);
  decode(b.shard_id, bl);
}

// 区域在 JSON 中直接写为标识字符串，省去对象外层。
void encode_json_impl(const char *name, const rgw_zone_id& zid, Formatter *f)
{
  encode_json(name, zid.id, f);
}

// 对应地从当前字段值恢复区域标识。
void decode_json_obj(rgw_zone_id& zid, JSONObj *obj)
{
  decode_json_obj(zid.id, obj);
}

list<rgw_user> rgw_user::generate_test_instances()
{
  list<rgw_user> o;
  rgw_user u("tenant", "user");

  o.push_back(u);
  o.emplace_back();
  return o;
}

void rgw_data_placement_target::dump(Formatter *f) const
{
  encode_json("data_pool", data_pool, f);
  encode_json("data_extra_pool", data_extra_pool, f);
  encode_json("index_pool", index_pool, f);
}

// 从嵌套的显式放置对象中分别读取三个池。
void rgw_data_placement_target::decode_json(JSONObj *obj) {
  // 数据池与额外数据池分别保存，不能用索引池替代。
  JSONDecoder::decode_json("data_pool", data_pool, obj);
  JSONDecoder::decode_json("data_extra_pool", data_extra_pool, obj);
  JSONDecoder::decode_json("index_pool", index_pool, obj);
}

void rgw_bucket::dump(Formatter *f) const
{
  encode_json("name", name, f);
  encode_json("marker", marker, f);
  encode_json("bucket_id", bucket_id, f);
  encode_json("tenant", tenant, f);
  encode_json("explicit_placement", explicit_placement, f);
}

// 解码桶身份并兼容放置字段尚未嵌套的旧记录。
void rgw_bucket::decode_json(JSONObj *obj) {
  // 名称、标记、实例和租户共同恢复原桶的定位信息。
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("marker", marker, obj);
  JSONDecoder::decode_json("bucket_id", bucket_id, obj);
  JSONDecoder::decode_json("tenant", tenant, obj);
  // 优先读取新格式的嵌套放置对象。
  JSONDecoder::decode_json("explicit_placement", explicit_placement, obj);
  // 仅以数据池为空决定是否回退，单独缺少索引池不会触发回退。
  if (explicit_placement.data_pool.empty()) {
    /* decoding old format */
    // 旧布局使用顶层的 pool 表示数据池，另外两个池也从顶层读取。
    JSONDecoder::decode_json("pool", explicit_placement.data_pool, obj);
    JSONDecoder::decode_json("data_extra_pool", explicit_placement.data_extra_pool, obj);
    JSONDecoder::decode_json("index_pool", explicit_placement.index_pool, obj);
  }
}

namespace rgw {
namespace auth {
ostream& operator <<(ostream& m, const Principal& p) {
  if (p.is_wildcard()) {
    return m << "*";
  }
  if (p.is_service()) {
    return m << p.get_service();
  }

  m << "arn:aws:iam:" << p.get_account() << ":";
  if (p.is_account()) {
    return m << "root";
  }
  return m << (p.is_user() ? "user/" : "role/") << p.get_id();
}
}
}

// rgw_account_id
// 账户标识在 JSON 中没有额外的类型标签。
void encode_json_impl(const char* name, const rgw_account_id& id, Formatter* f)
{
  f->dump_string(name, id);
}

// 以底层字符串接收已知为账户标识的字段。
void decode_json_obj(rgw_account_id& id, JSONObj* obj)
{
  decode_json_obj(static_cast<std::string&>(id), obj);
}

// rgw_owner variant
// 无类型标记的所有者文本按账户标识格式决定变体分支。
rgw_owner parse_owner(const std::string& str)
{
  // 校验的是标识格式，此处不查询账户是否存在。
  if (rgw::account::validate_id(str)) {
    // 符合格式时优先解释为账户所有者。
    return rgw_account_id{str};
  } else {
    // 其余字符串交给用户标识解析，保留旧用户所有者的表示。
    return rgw_user{str};
  }
}

// 按当前变体生成单个可写入元数据的所有者字符串。
std::string to_string(const rgw_owner& o)
{
  // 为两种所有者分别选择对应的文本表示。
  struct visitor {
    // 账户直接使用标识原文。
    std::string operator()(const rgw_account_id& a) { return a; }
    // 用户需先拼回包含租户等限定信息的字符串。
    std::string operator()(const rgw_user& u) { return u.to_str(); }
  };
  // 由实际持有的类型选择转换，无需重新猜测文本格式。
  return std::visit(visitor{}, o);
}

std::ostream& operator<<(std::ostream& out, const rgw_owner& o)
{
  struct visitor {
    std::ostream& out;
    std::ostream& operator()(const rgw_account_id& a) { return out << a; }
    std::ostream& operator()(const rgw_user& u) { return out << u; }
  };
  return std::visit(visitor{out}, o);
}

// 所有者写成单个字符串，读取方须重新辨别账户与用户。
void encode_json_impl(const char *name, const rgw_owner& o, ceph::Formatter *f)
{
  encode_json(name, to_string(o), f);
}

// 先读出无标签文本，再按所有者解析规则还原变体。
void decode_json_obj(rgw_owner& o, JSONObj *obj)
{
  std::string str;
  // JSON 字符串解码成功后才进行类型判定。
  decode_json_obj(str, obj);
  // 使用与其他文本入口相同的账户优先规则。
  o = parse_owner(str);
}
