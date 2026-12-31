

#include "rgw_common.h"
#include "rgw_sync_policy.h"
#include "rgw_bucket.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 单端点与多区域配置共用桶键表示，避免同一通配桶得到不同的键。
string rgw_sync_bucket_entity::bucket_key() const
{
  return rgw_sync_bucket_entities::bucket_key(bucket);
}

// 把一条文本标签拆到当前对象中，只有空输入会报告失败。
bool rgw_sync_pipe_filter_tag::from_str(const string& s)
{
  // 空输入在写入任何字段前返回，原键值都保留。
  if (s.empty()) {
    return false;
  }

  // 只按首个等号切分，后面的等号属于值。
  auto pos = s.find('=');
  // 仅给键时不清空旧值，调用方逐条新建标签时值才默认为空。
  if (pos == string::npos) {
    key = s;
    return true;
  }

  // 等号可以位于首位，此处不拒绝空键。
  key = s.substr(0, pos);
  // 末尾等号没有后缀，复用实例时也会保留旧值。
  if (pos < s.size() - 1) {
    value = s.substr(pos + 1);
  }

  return true;
}

// 直接比较文本与标签，集合查找走的是另一条按键值排序的路径。
bool rgw_sync_pipe_filter_tag::operator==(const string& s) const
{
  // 空串即使面对默认构造的标签也不相等。
  if (s.empty()) {
    return false;
  }

  auto pos = s.find('=');
  // 无分隔符的输入只能匹配值为空的同名键。
  if (pos == string::npos) {
    return value.empty() && (s == key);
  }

  // 首项把等号前的子串与整个输入比较，因此含等号时必定短路为假。
  return s.compare(0, pos, s) == 0 &&
         s.compare(pos + 1, s.size() - pos - 1, value) == 0;
}

// 按版本一格式保存过滤条件，前缀的有无与标签集合分别编码。
void rgw_sync_pipe_filter::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  encode(prefix, bl);
  encode(tags, bl);
  ENCODE_FINISH(bl);
}

// 按写入顺序恢复可选前缀和去重后的标签对。
void rgw_sync_pipe_filter::decode(bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  decode(prefix, bl);
  decode(tags, bl);
  DECODE_FINISH(bl);
}

// 增量修改前缀，未给新值且未请求删除时保留原条件。
void rgw_sync_pipe_filter::set_prefix(std::optional<std::string> opt_prefix,
                                      bool prefix_rm)
{
  // 显式值优先于删除标志，空字符串也算显式值。
  if (opt_prefix) {
    prefix = *opt_prefix;    
  // 只有未传新值时才撤销前缀限制。
  } else if (prefix_rm) {
    prefix.reset();
  }
}

// 导出对象时先检查对象名起始部分，再由调用者检查标签。
bool rgw_sync_pipe_filter::check_prefix(const std::string& obj_name) const
{
  // 已设置的空前缀能匹配任何对象名。
  if (prefix.has_value()) {
    return boost::starts_with(obj_name, prefix.value());
  }
  // 未设置前缀时不按对象名排除候选。
  return true;
}

// 同一批变更先删后加，两个列表都有的标签最终保留。
void rgw_sync_pipe_filter::set_tags(std::list<std::string>& tags_add,
                                    std::list<std::string>& tags_rm)
{
  // 每次用新标签解析删除项，避免无值键继承上一项的值。
  for (auto& t : tags_rm) {
    rgw_sync_pipe_filter_tag tag;
    // 空输入直接跳过，删除不存在的键值对也不影响其他项。
    if (tag.from_str(t)) {
      // 按完整键值对删除，单给键不会删除该键的所有值。
      tags.erase(tag);
    }
  }

  // 逐项解析新增文本，允许同一个键对应多个不同值。
  for (auto& t : tags_add) {
    rgw_sync_pipe_filter_tag tag;
    // 仅插入解析成功的项，集合会合并完全相同的键值对。
    if (tag.from_str(t)) {
      tags.insert(tag);
    }
  }
}

// 按前缀包含关系和标签集合包含关系比较两份配置。
bool rgw_sync_pipe_filter::is_subset_of(const rgw_sync_pipe_filter& f) const
{
  // 仅当参照过滤器声明了前缀时才要求本端也声明前缀。
  if (f.prefix) {
    // 即使参照前缀是空串，缺省前缀也无法通过此项检查。
    if (!prefix) {
      return false;
    }
    /* f.prefix exists, and this->prefix is either equal or bigger,
     * therefore this->prefix also set */

    // 本端前缀必须等于参照前缀或在其后继续细分。
    if (!boost::starts_with(*prefix, *f.prefix)) {
      return false;
    }
  }

  /* prefix is subset, now check tags. All our tags should exist in f.tags */

  // 遍历的是本端配置，空集合会直接通过，即使对方要求标签。
  for (auto& t : tags) {
    // 缺少任何一个完整键值对就结束比较。
    if (f.tags.find(t) == f.tags.end()) {
      return false;
    }
  }

  return true;
}

// 将单条文本转为集合键后查找，绕过与字符串直接比较的重载。
bool rgw_sync_pipe_filter::check_tag(const string& s) const
{
  // 未配置标签时不要求输入能解析成有效标签。
  if (tags.empty()) { /* tag filter wasn't defined */
    return true;
  }

  // 字符串构造函数忽略解析结果，空串会以默认空键值参与查找。
  auto iter = tags.find(rgw_sync_pipe_filter_tag(s));
  return (iter != tags.end());
}

// 用对象元数据中已拆分的键值对精确查找规则。
bool rgw_sync_pipe_filter::check_tag(const string& k, const string& v) const
{
  // 空规则集合放行任意键值。
  if (tags.empty()) { /* tag filter wasn't defined */
    return true;
  }

  // 直接构造集合键，值内的等号不会被再次解析。
  auto iter = tags.find(rgw_sync_pipe_filter_tag(k, v));
  return (iter != tags.end());
}

// 只有非空集合才需要对象提供匹配标签。
bool rgw_sync_pipe_filter::has_tags() const
{
  return !tags.empty();
}

// 显式空串也会让策略被识别为含有前缀条件。
bool rgw_sync_pipe_filter::has_prefix() const
{
  return prefix.has_value();
}

// 文本列表中任意一项命中即可通过标签检查。
bool rgw_sync_pipe_filter::check_tags(const std::vector<string>& _tags) const
{
  // 未配置标签时，空输入列表也通过。
  if (tags.empty()) {
    return true;
  }

  // 遍历对象携带的标签，首个匹配项就能确定结果。
  for (auto& t : _tags) {
    if (check_tag(t)) {
      return true;
    }
  }
  // 有标签限制但对象无标签或全部不匹配时拒绝。
  return false;
}

// 从对象标签映射判断是否满足源端规则，供导出判断和拉取选参使用。
bool rgw_sync_pipe_filter::check_tags(const RGWObjTags::tag_map_t& _tags) const
{
  // 无标签限制时无需读取映射中的任何条目。
  if (tags.empty()) {
    return true;
  }

  // 按对象的键值对逐一尝试，不要求对象具备规则列出的所有标签。
  for (auto& item : _tags) {
    // 首次命中即放行，剩余标签不再影响本条规则。
    if (check_tag(item.first, item.second)) {
      return true;
    }
  }
  // 规则要求标签但映射中没有可用的匹配项。
  return false;
}

// 将当前生效的桶绑定到尚未指定桶名的端点。
void rgw_sync_bucket_entity::apply_bucket(std::optional<rgw_bucket> b)
{
  // 只有区域上下文时保留原桶选择条件。
  if (!b) {
    return;
  }

  // 未指定桶或桶名仍为通配时整体替换，已有具体桶名则保持跨桶映射。
  if (!bucket ||
      bucket->name.empty()) {
    bucket = b;
  }
}

// 增补端点覆盖的区域，并在显式集合和全区域之间切换。
void rgw_sync_bucket_entities::add_zones(const std::vector<rgw_zone_id>& new_zones) {
  // 按输入顺序合并区域，空列表不会改变现状。
  for (auto& z : new_zones) {
    // 星号覆盖此前所有显式区域，后续条目也无需再看。
    if (z == "*") {
      all_zones = true;
      // 清掉显式集合，使区域匹配走全选分支。
      zones.reset();
      return;
    }

    // 首次加入具名区域时才分配集合。
    if (!zones) {
      zones.emplace();
    }

    // 按区域标识去重，即使此前全选也只留下新列举的区域。
    zones->insert(z);

    all_zones = false;
  }
}

// 把一侧配置展开为端点列表，通配区域留给数据流匹配后再绑定。
std::vector<rgw_sync_bucket_entity> rgw_sync_bucket_entities::expand() const
{
  std::vector<rgw_sync_bucket_entity> result;
  // 缺省桶转为空桶，使每个端点都带有可继续填充的桶值。
  rgw_bucket b = get_bucket();
  // 全选只产生一个通配端点，无需在此枚举站点拓扑。
  if (all_zones) {
    rgw_sync_bucket_entity e;
    e.all_zones = true;
    e.bucket = b;
    result.push_back(e);
    return result;
  }

  // 未全选且没有区域集合时，这一侧不产生端点。
  if (!zones) {
    return result;
  }

  // 每个具名区域得到独立端点，沿用同一桶条件。
  for (auto& z : *zones) {
    rgw_sync_bucket_entity e;
    e.all_zones = false;
    e.bucket = b;
    e.zone = z;
    result.push_back(e);
  }

  return result;
}

// 从显式集合删除指定区域，同时取消全选。
void rgw_sync_bucket_entities::remove_zones(const std::vector<rgw_zone_id>& rm_zones) {
  // 即使删除列表为空也先退出全选，不计算全体区域的补集。
  all_zones = false;

  // 原先只有全选标志时，到这里已没有可匹配的区域。
  if (!zones) {
    return;
  }

  // 按标识逐个移除，删空后保留空集合。
  for (auto& z : rm_zones) {
    zones->erase(z);
  }
}

// 用可选输入区分保持原字段、改为通配和指定具体值。
static void set_bucket_field(std::optional<string> source, string *field) {
  // 未提供字段时不覆盖此前的选择。
  if (!source) {
    return;
  }
  // 星号在桶匹配时以空字符串表示。
  if (source == "*") {
    field->clear();
    return;
  }
  // 普通值直接覆盖对应字段。
  *field = *source;
}

// 局部更新租户、桶名和实例标识，未涉及的字段继续生效。
void rgw_sync_bucket_entities::set_bucket(std::optional<string> tenant,
                std::optional<string> bucket_name,
                std::optional<string> bucket_id)
{
  // 至少提供一项时才为原本无限制的端点创建桶。
  if ((!bucket) && (tenant || bucket_name || bucket_id)) {
    bucket.emplace();
  }

  // 无已有桶也无更新项时无需访问可选值。
  if (!bucket) {
    return;
  }

  // 租户约束与桶名分开更新，允许只限定租户。
  set_bucket_field(tenant, &bucket->tenant);
  // 桶名可以独立恢复为通配。
  set_bucket_field(bucket_name, &bucket->name);
  // 实例标识用于进一步限定同名桶。
  set_bucket_field(bucket_id, &bucket->bucket_id);

  // 三项均为通配时收回整个桶条件。
  if (bucket->tenant.empty() &&
      bucket->name.empty() &&
      bucket->bucket_id.empty()) {
    bucket.reset();
  }
}

// 以参数是否出现为准清除桶字段，不核对传入字符串与原值是否相等。
void rgw_sync_bucket_entities::remove_bucket(std::optional<string> tenant,
                                           std::optional<string> bucket_name,
                                           std::optional<string> bucket_id)
{
  // 无桶限制时重复删除没有副作用。
  if (!bucket) {
    return;
  }

  // 清除租户后允许其他租户参与匹配。
  if (tenant) {
    bucket->tenant.clear();
  }
  // 清除桶名仍可保留租户或实例限制。
  if (bucket_name) {
    bucket->name.clear();
  }
  // 清除实例限制后不再区分同名桶的实例。
  if (bucket_id) {
    bucket->bucket_id.clear();
  }

  // 最后一项限制撤销后恢复缺省桶表示。
  if (bucket->tenant.empty() &&
      bucket->name.empty() &&
      bucket->bucket_id.empty()) {
    bucket.reset();
  }
}


// 将可选桶条件转换为可传递的桶键文本。
string rgw_sync_bucket_entities::bucket_key(std::optional<rgw_bucket> b)
{
  // 完全未指定桶时用单个星号表示。
  if (!b) {
    return string("*");
  }

  // 在副本上补通配符，保留原条件中用于匹配的空字段。
  rgw_bucket _b = *b;

  // 只有桶名缺失时才补星号，租户和实例仍参与组键。
  if (_b.name.empty()) {
    _b.name = "*";
  }

  // 复用桶自身的键格式以便后续按桶键解析。
  return _b.get_key();
}

// 枚举两端的组合，调用方再将区域绑定到实际数据流。
std::vector<rgw_sync_bucket_pipe> rgw_sync_bucket_pipes::expand() const
{
  std::vector<rgw_sync_bucket_pipe> result;

  // 源侧没有端点时不会生成任何管道。
  auto sources = source.expand();
  // 目标侧独立展开，通配区域只占一个位置。
  auto dests = dest.expand();

  // 每个源端点都与全部目标端点配对。
  for (auto& s : sources) {
    for (auto& d : dests) {
      // 每对端点得到独立副本，保留原规则标识供追溯。
      rgw_sync_bucket_pipe pipe;
      pipe.id = id;
      pipe.source = s;
      pipe.dest = d;
      // 过滤条件、执行身份和目标写入参数随每个组合传递。
      pipe.params = params;
      result.push_back(pipe);
    }
  }

  return result;
}


// 为桶同步提示收集可能关联的具名桶，此处不判定策略是否已启用。
void rgw_sync_bucket_pipes::get_potential_related_buckets(const rgw_bucket& bucket,
                                                          std::set<rgw_bucket> *sources,
                                                          std::set<rgw_bucket> *dests) const
{
  // 当前桶能作目标时，反查可能向它发送对象的源桶。
  if (dest.match_bucket(bucket)) {
    // 从源区域配置取得候选，未选区域时没有可记录的源端点。
    auto expanded_sources = source.expand();

    // 多个区域可能给出相同桶，由输出集合去重。
    for (auto& s : expanded_sources) {
      // 通配桶名无法标识具体关联桶，跳过该项。
      if (s.bucket && !s.bucket->name.empty()) {
        sources->insert(*s.bucket);
      }
    }
  }

  // 当前桶也可能同时作源，因此两个方向分别检查。
  if (source.match_bucket(bucket)) {
    // 展开对端以取得目标桶，保留此前已收集的来源。
    auto expanded_dests = dest.expand();

    // 逐个检查目标端点，结果只记录桶身份。
    for (auto& d : expanded_dests) {
      // 仅把具名目标加入调用方持有的集合。
      if (d.bucket && !d.bucket->name.empty()) {
        dests->insert(*d.bucket);
      }
    }
  }
}

// 按流标识取得可修改的对称组，找不到时追加空组。
bool rgw_sync_data_flow_group::find_or_create_symmetrical(const string& flow_id, rgw_sync_symmetric_group **flow_group)
{
  // 从已有组中寻找首个同名项。
  for (auto& group : symmetrical) {
    if (flow_id == group.id) {
      // 返回向量元素的借用指针，后续扩容可能使其失效。
      *flow_group = &group;
      return true;
    }
  }

  // 新组先登记标识，区域由调用方继续填写。
  auto& group = symmetrical.emplace_back();
  *flow_group = &group;
  (*flow_group)->id = flow_id;
  return true;
}

// 按流标识删除整个对称组或其中指定的成员。
void rgw_sync_data_flow_group::remove_symmetrical(const string& flow_id, std::optional<std::vector<rgw_zone_id> > zones)
{
  // 没有对称组时不影响单向规则。
  if (symmetrical.empty()) {
    return;
  }

  auto& groups = symmetrical;

  auto iter = groups.begin();

  // 只处理首个匹配标识的组。
  for (; iter != groups.end(); ++iter) {
    if (iter->id == flow_id) {
      // 未提供区域列表表示整组删除，传入空列表则进入成员删除路径。
      if (!zones) {
        groups.erase(iter);
        if (groups.empty()) {
          symmetrical.clear();
        }
        // 擦除后迭代器已失效，直接结束。
        return;
      }
      // 已找到要删成员的组，保留迭代器供后续清理。
      break;
    }
  }

  // 未找到目标组时无需更改其他组。
  if (iter == groups.end()) {
    return;
  }

  auto& flow_group = *iter;

  // 仅从命中的组移除列出的区域。
  for (auto& z : *zones) {
    flow_group.zones.erase(z);
  }

  // 不保留空组，仍有一个成员时则继续保留。
  if (flow_group.zones.empty()) {
    groups.erase(iter);
  }
  if (groups.empty()) {
    symmetrical.clear();
  }
}

// 把有序的源、目标区域对作为单向规则的查找键。
bool rgw_sync_data_flow_group::find_or_create_directional(const rgw_zone_id& source_zone, const rgw_zone_id& dest_zone, rgw_sync_directional_rule **flow_group)
{
  // 逐条比对两个方向字段，反向规则可独立存在。
  for (auto& rule : directional) {
    if (source_zone == rule.source_zone &&
        dest_zone == rule.dest_zone) {
      // 复用向量里的规则，调用方不拥有返回的指针。
      *flow_group = &rule;
      return true;
    }
  }

  // 查找未命中才追加，避免重复登记同向边。
  auto& rule = directional.emplace_back();
  *flow_group = &rule;

  // 固定拉取方向，目标区域从源区域取数据。
  rule.source_zone = source_zone;
  rule.dest_zone = dest_zone;

  return true;
}

// 删除首条完全符合给定方向的区域规则。
void rgw_sync_data_flow_group::remove_directional(const rgw_zone_id& source_zone, const rgw_zone_id& dest_zone)
{
  // 单向列表为空时无需检查对称组。
  if (directional.empty()) {
    return;
  }

  // 按原顺序寻找指定区域对。
  for (auto iter = directional.begin(); iter != directional.end(); ++iter) {
    auto& rule = *iter;
    // 两端同时匹配才移除，擦除后立即退出遍历。
    if (source_zone == rule.source_zone &&
        dest_zone == rule.dest_zone) {
      directional.erase(iter);
      return;
    }
  }
}

// 用给定区域重建默认对称组，既有单向规则保持不变。
void rgw_sync_data_flow_group::init_default(const std::set<rgw_zone_id>& zones)
{
  // 丢弃旧的对称分组边界。
  symmetrical.clear();
  // 将全部给定区域纳入同一个互相同步的组。
  symmetrical.push_back(rgw_sync_symmetric_group("default", zones));
}

// 按组内标识查找管道，可选择在缺失时创建。
bool rgw_sync_policy_group::find_pipe(const string& pipe_id, bool create, rgw_sync_bucket_pipes **pipe)
{
  // 遍历到首个同名管道即返回其地址。
  for (auto& p : pipes) {
    if (pipe_id == p.id) {
      *pipe = &p;
      return true;
    }
  }

  // 只查找时以假报告缺失，不改写输出指针。
  if (!create) {
    return false;
  }

  // 新管道由组内向量持有，扩容后须重新取得元素地址。
  auto& p = pipes.emplace_back();
  *pipe = &p;
  // 先设置查找键，端点和参数留给调用方配置。
  p.id = pipe_id;

  return true;
}

// 按标识移除组内首个同名管道。
void rgw_sync_policy_group::remove_pipe(const string& pipe_id)
{
  // 顺序查找，未命中时原列表保持不变。
  for (auto iter = pipes.begin(); iter != pipes.end(); ++iter) {
    if (pipe_id == iter->id) {
      // 删除会使当前位置的迭代器失效，不再继续遍历。
      pipes.erase(iter);
      return;
    }
  }
}

// 将组内所有管道的潜在关联累加到同一对集合中。
void rgw_sync_policy_group::get_potential_related_buckets(const rgw_bucket& bucket,
                                                          std::set<rgw_bucket> *sources,
                                                          std::set<rgw_bucket> *dests) const
{
  // 不按对象过滤条件裁剪桶级提示。
  for (auto& pipe : pipes) {
    // 由管道区分当前桶是接收方还是发送方。
    pipe.get_potential_related_buckets(bucket, sources, dests);
  }
}

// 汇总整份策略涉及的候选来源和目标，供桶元数据变更时比较。
void rgw_sync_policy_info::get_potential_related_buckets(const rgw_bucket& bucket,
                                                         std::set<rgw_bucket> *sources,
                                                         std::set<rgw_bucket> *dests) const
{
  // 所有状态的组均参与候选收集，实际同步另行判定。
  for (auto& entry : groups) {
    auto& group = entry.second;
    // 跨组共用输出集合，重复关联只保留一份。
    group.get_potential_related_buckets(bucket, sources, dests);
  }
}

void rgw_sync_directional_rule::dump(Formatter *f) const
{
  encode_json("source_zone", source_zone, f);
  encode_json("dest_zone", dest_zone, f);
}

// 从两个独立字段恢复单向流，交换两端会改变拉取方向。
void rgw_sync_directional_rule::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("source_zone", source_zone, obj);
  JSONDecoder::decode_json("dest_zone", dest_zone, obj);
}

void rgw_sync_symmetric_group::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json("zones", zones, f);
}

// 将流标识与成员集合一起读入，供按标识增删成员。
void rgw_sync_symmetric_group::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("zones", zones, obj);
}

void rgw_sync_bucket_entity::dump(Formatter *f) const
{
  encode_json("zone", zone, f);
  encode_json("bucket", bucket_key(), f);
}

// 解析单区域端点的桶键，区域字段独立于桶解析结果。
void rgw_sync_bucket_entity::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("zone", zone, obj);
  string s;
  // 只有读到桶键才尝试改写已有桶。
  if (JSONDecoder::decode_json("bucket", s, obj)) {
    rgw_bucket b;
    // 通过临时桶接收解析结果，失败时不保留部分字段。
    int ret = rgw_bucket_parse_bucket_key(nullptr, s, &b, nullptr);
    // 成功才接纳解析出的租户、桶名和实例。
    if (ret >= 0) {
      bucket = b;
    } else {
      // 解析失败清除桶约束，此处不向上返回解析错误码。
      bucket.reset();
    }
  }
}

void rgw_sync_pipe_filter_tag::dump(Formatter *f) const
{
  encode_json("key", key, f);
  encode_json("value", value, f);
}

// 分开读入键和值，避免把字段中的等号解释为分隔符。
void rgw_sync_pipe_filter_tag::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("key", key, obj);
  JSONDecoder::decode_json("value", value, obj);
}

void rgw_sync_pipe_filter::dump(Formatter *f) const
{
  encode_json("prefix", prefix, f);
  encode_json("tags", tags, f);
}

// 从同一源端过滤器恢复对象名前缀和候选标签集合。
void rgw_sync_pipe_filter::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("prefix", prefix, obj);
  JSONDecoder::decode_json("tags", tags, obj);
}

void rgw_sync_pipe_acl_translation::dump(Formatter *f) const
{
  encode_json("owner", owner, f);
}

// 读取目标对象要采用的所有者，用户模式的归属检查在拉取时进行。
void rgw_sync_pipe_acl_translation::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("owner", owner, obj);
}

void rgw_sync_pipe_source_params::dump(Formatter *f) const
{
  encode_json("filter", filter, f);
}

// 从源端参数的嵌套字段取得对象选择条件。
void rgw_sync_pipe_source_params::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("filter", filter, obj);
}

void rgw_sync_pipe_dest_params::dump(Formatter *f) const
{
  encode_json("acl_translation", acl_translation, f);
  encode_json("storage_class", storage_class, f);
}

// 分别恢复目标所有者转换和存储类别，二者可独立配置。
void rgw_sync_pipe_dest_params::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("acl_translation", acl_translation, obj);
  JSONDecoder::decode_json("storage_class", storage_class, obj);
}

// 将管道参数转为策略交换格式，执行模式使用字符串表示。
void rgw_sync_pipe_params::dump(Formatter *f) const
{
  encode_json("source", source, f);
  encode_json("dest", dest, f);
  encode_json("priority", priority, f);
  string s;
  // 仅系统枚举输出为系统模式，其他值一律写为用户模式。
  switch (mode) {
    case MODE_SYSTEM:
      s = "system";
      break;
    default:
      s = "user";
  }
  encode_json("mode", s, f);
  // 未指定执行用户时省略该字段。
  if (user) {
    encode_json("user", *user, f);
  }
}

// 恢复规则的选择条件、写入参数和执行身份。
void rgw_sync_pipe_params::decode_json(JSONObj *obj)
{
  // 源端负责筛选对象，目标端提供命中后的写入选项。
  JSONDecoder::decode_json("source", source, obj);
  JSONDecoder::decode_json("dest", dest, obj);
  // 优先级用于多个候选规则均命中时选参。
  JSONDecoder::decode_json("priority", priority, obj);
  string s;
  JSONDecoder::decode_json("mode", s, obj);
  // 只有精确的系统模式字符串才选择系统身份。
  if (s == "system") {
    mode = MODE_SYSTEM;
  } else {
    // 缺失或不认识的模式文本也进入用户模式。
    mode = MODE_USER;
  }
  // 用户字段单独解码，此处不验证其是否具备复制权限。
  JSONDecoder::decode_json("user", user, obj);
}

// 把多区域选择编码为桶键和区域集合。
void rgw_sync_bucket_entities::dump(Formatter *f) const
{
  encode_json("bucket", rgw_sync_bucket_entities::bucket_key(bucket), f);
  // 已有显式集合时优先写出该集合，包括空集合。
  if (zones) {
    encode_json("zones", zones, f);
  // 全选且没有显式集合时，用只含星号的集合表示。
  } else if (all_zones) {
    set<string> z = { "*" };
    encode_json("zones", z, f);
  }
}

// 将策略文本中的桶和区域通配符还原为内部选择条件。
void rgw_sync_bucket_entities::decode_json(JSONObj *obj)
{
  string s;
  JSONDecoder::decode_json("bucket", s, obj);
  // 整个桶键为星号时不对任一桶字段设限。
  if (s == "*") {
    bucket.reset();
  } else {
    rgw_bucket b;
    // 复合桶键先拆分，再分别判断各字段是否通配。
    int ret = rgw_bucket_parse_bucket_key(nullptr, s, &b, nullptr);
    // 解析失败也会取消桶限制，仍继续读取区域条件。
    if (ret < 0) {
      bucket.reset();
    } else {
      // 租户星号允许跨租户匹配。
      if (b.tenant == "*") {
        b.tenant.clear();
      }
      // 空桶名让端点在绑定时采用当前生效的桶。
      if (b.name == "*") {
        b.name.clear();
      }
      // 实例星号允许匹配同名桶的不同实例。
      if (b.bucket_id == "*") {
        b.bucket_id.clear();
      }
      // 成功解析后保留桶值，即使各字段都已被清空。
      bucket = b;
    }
  }
  // 区域列表与桶键各自解码。
  JSONDecoder::decode_json("zones", zones, obj);
  // 只有去重后单独出现的星号才代表全选。
  if (zones && zones->size() == 1) {
    auto iter = zones->begin();
    // 星号与具名区域并存时不会进入全选分支。
    if (*iter == "*") {
      // 取消显式集合后，区域匹配才会读取全选标志。
      zones.reset();
      all_zones = true;
    }
  }
}

void rgw_sync_bucket_pipe::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json("source", source, f);
  encode_json("dest", dest, f);
  encode_json("params", params, f);
}

// 解析一对单区域端点和随该管道生效的参数。
void rgw_sync_bucket_pipe::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("source", source, obj);
  JSONDecoder::decode_json("dest", dest, obj);
  JSONDecoder::decode_json("params", params, obj);
}

void rgw_sync_bucket_pipes::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json("source", source, f);
  encode_json("dest", dest, f);
  encode_json("params", params, f);
}

// 读取尚未展开的管道配置，两端分别保留自己的区域选择。
void rgw_sync_bucket_pipes::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  // 分别解码源端和目标端，避免混用两侧桶条件。
  JSONDecoder::decode_json("source", source, obj);
  JSONDecoder::decode_json("dest", dest, obj);
  // 每个展开组合都将继承这份参数。
  JSONDecoder::decode_json("params", params, obj);
}

// 仅写出有成员的数据流列表，互同步和单向流可以同时存在。
void rgw_sync_data_flow_group::dump(Formatter *f) const
{
  if (!symmetrical.empty()) {
    encode_json("symmetrical", symmetrical, f);
  }

  if (!directional.empty()) {
    encode_json("directional", directional, f);
  }
}

// 分别恢复两类区域关系，均为空时由调用方查找默认流。
void rgw_sync_data_flow_group::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("symmetrical", symmetrical, obj);
  JSONDecoder::decode_json("directional", directional, obj);
}

// 将组状态编码为与策略输入约定一致的小写文本。
void rgw_sync_policy_group::dump(Formatter *f) const
{
  encode_json("id", id, f);
  encode_json("data_flow", data_flow, f);
  encode_json("pipes", pipes, f);
  string s;
  // 分别保留禁止、允许和启用的区别。
  switch (status) {
    case  rgw_sync_policy_group::Status::FORBIDDEN:
      s = "forbidden";
      break;
    case  rgw_sync_policy_group::Status::ALLOWED:
      s = "allowed";
      break;
    case  rgw_sync_policy_group::Status::ENABLED:
      s = "enabled";
      break;
    // 不能识别的枚举值统一写为未知状态。
    default:
      s = "unknown";
  }
  encode_json("status", s, f);
}

// 将组标识、区域关系、管道及生效状态读入同一策略组。
void rgw_sync_policy_group::decode_json(JSONObj *obj)
{
  JSONDecoder::decode_json("id", id, obj);
  // 区域关系限定可用方向，管道进一步限定两侧的桶。
  JSONDecoder::decode_json("data_flow", data_flow, obj);
  JSONDecoder::decode_json("pipes", pipes, obj);
  string s;
  JSONDecoder::decode_json("status", s, obj);
  // 忽略转换返回值，不能识别的状态以未知值留在组中。
  set_status(s);
}

// 策略交换格式使用组数组，组标识随各组内容写出。
void rgw_sync_policy_info::dump(Formatter *f) const
{
  Formatter::ArraySection section(*f, "groups");
  // 只写映射中的组对象，不额外输出映射键。
  for (auto& group : groups ) {
    encode_json("group", group.second, f);
  }
}

list<rgw_sync_policy_info> rgw_sync_policy_info::generate_test_instances()
{
  list<rgw_sync_policy_info> o;
  o.emplace_back();
  return o;
}

// 先解码组数组，再按组自身的标识建立索引。
void rgw_sync_policy_info::decode_json(JSONObj *obj)
{
  vector<rgw_sync_policy_group> groups_vec;

  // 先让解码器填充临时列表，完成后才修改组映射。
  JSONDecoder::decode_json("groups", groups_vec, obj);

  // 依次移入各组，未预先清空已有配置。
  for (auto& group : groups_vec) {
    // 相同标识不会覆盖已存在的组，数组内重复时先插入者保留。
    groups.emplace(std::make_pair(group.id, std::move(group)));
  }
}

