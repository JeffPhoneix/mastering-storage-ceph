// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string.h>

#include <iostream>
#include <map>

#include "include/types.h"

#include "driver/rados/rgw_user.h"
#include "rgw_lc_s3.h"


#define dout_subsys ceph_subsys_rgw_lifecycle

using namespace std;

// 过期与转换共用这一检查，只接受落在 UTC 零点的绝对时间。
static bool check_date(const string& _date)
{
  // 先把 ISO 8601 文本解析为时间点，后续按时间值判断日界。
  auto date = ceph::from_iso_8601(_date);
  // 解析失败时没有可供检查的秒数，由调用方报对应动作的 XML 错误。
  if (!date) {
    return false;
  }
  // 拆出自纪元起的秒数和不足一秒的纳秒部分。
  struct timespec time = ceph::real_clock::to_timespec(*date);
  // 整秒必须是 86400 的倍数，零点后即使只多一纳秒也不通过。
  if (time.tv_sec % (24*60*60) || time.tv_nsec) {
    return false;
  }
  return true;
}

// 把规则中分开保存的过期条件还原为单个 S3 子元素。
void LCExpiration_S3::dump_xml(Formatter *f) const {
  // 清理过期删除标记时只输出真值，跳过时间条件。
  if (dm_expiration) {
    encode_xml("ExpiredObjectDeleteMarker", "true", f);
  } else if (!days.empty()) {
    // 有相对天数时保留其原始文本。
    encode_xml("Days", days, f);
  } else {
    // 未启用删除标记清理且天数为空时走绝对日期分支。
    encode_xml("Date", date, f);
  }
}

// 逐类记录子元素是否出现，再检查 Expiration 的互斥约束。
void LCExpiration_S3::decode_xml(XMLObj *obj)
{
  // Days 先按文本接收，非空天数的正值约束由通用过期规则校验。
  bool has_days = RGWXMLDecoder::decode_xml("Days", days, obj);
  // 单独记录 Date 的存在性，空节点也会进入日期检查。
  bool has_date = RGWXMLDecoder::decode_xml("Date", date, obj);
  string dm;
  // 保留删除标记节点的原文，稍后单独判断是否启用。
  bool has_dm = RGWXMLDecoder::decode_xml("ExpiredObjectDeleteMarker", dm, obj);

  // 这里统计出现的字段种类，同名节点由标量解码器只取首个。
  int num = !!has_days + !!has_date + !!has_dm;

  // 缺少全部条件或混用多种条件都会使整个 PUT 解码失败。
  if (num != 1) {
    throw RGWXMLDecoder::err("bad Expiration section");
  }

  // 指定绝对日期时在 XML 层拒绝无法解析或偏离零点的值。
  if (has_date && !check_date(date)) {
    //We need return xml error according to S3
    throw RGWXMLDecoder::err("bad date in Date section");
  }

  // 节点存在就参与互斥检查，但只有小写 true 才打开清理开关。
  if (has_dm) {
    dm_expiration = (dm == "true");
  }
}

// 读取历史版本过期所需的版本数门槛和时间门槛。
void LCNoncurExpiration_S3::decode_xml(XMLObj *obj)
{
  // 可选数量指保留多少个较新的非当前版本，缺省空串转为零。
  RGWXMLDecoder::decode_xml("NewerNoncurrentVersions", newer_noncurrent, obj);
  // 末参要求节点存在，天数从版本变为非当前版本时起算。
  RGWXMLDecoder::decode_xml("NoncurrentDays", days, obj, true);
}

// 将历史版本过期条件写入调用方已打开的动作节点。
void LCNoncurExpiration_S3::dump_xml(Formatter *f) const
{
  // 按字符串是否为空判断是否回写，显式给出的 0 也会保留。
  if(has_newer()) {
    encode_xml("NewerNoncurrentVersions", newer_noncurrent, f);
  }
  // 无论是否指定保留数量，都输出历史版本的等待天数。
  encode_xml("NoncurrentDays", days, f);
}

// 读取未完成分段上传的中止期限。
void LCMPExpiration_S3::decode_xml(XMLObj *obj)
{
  // 以发起上传为起点计天，缺少该节点时由解码器抛错。
  RGWXMLDecoder::decode_xml("DaysAfterInitiation", days, obj, true);
}

// 将通用天数字段映射回中止上传动作的专用节点。
void LCMPExpiration_S3::dump_xml(Formatter *f) const
{
  encode_xml("DaysAfterInitiation", days, f);
}

// 先完整解码本次请求的规则，再补齐标识并检查配置容量。
void RGWLifecycleConfiguration_S3::decode_xml(XMLObj *obj)
{
  // 随机数和规则数上限都依赖上下文，默认构造后须先设置上下文。
  if (!cct) {
    throw RGWXMLDecoder::err("ERROR: RGWLifecycleConfiguration_S3 can't be decoded without cct initialized");
  }
  // 临时向量按 XML 遍历顺序接收规则，单条解码失败时尚未写入规则表。
  vector<LCRule_S3> rules;

  // 向量重载遍历所有 Rule，末参为真使缺少 Rule 的配置直接报错。
  RGWXMLDecoder::decode_xml("Rule", rules, obj, true);

  // 逐条补全规则表所用的键，保留客户端提供的非空 ID。
  for (auto& rule : rules) {
    // 省略 ID 和显式空 ID 都会触发生成。
    if (rule.get_id().empty()) {
      // S3 generates a 48 bit random ID, maybe we could generate shorter IDs
      // 此重载按字符数取样，实际生成 48 个小写字母或数字。
      static constexpr auto LC_ID_LENGTH = 48;
      string id = gen_rand_alphanumeric_lower(cct, LC_ID_LENGTH);
      // 先写回临时规则，确保表键和复制进去的规则 ID 一致。
      rule.set_id(id);
    }

    // 多重映射保留同名规则，待 rebuild 向目标配置添加时查重。
    add_rule(rule);
  }

  // 重复 ID 也占用名额，恰好达到上限仍允许继续。
  if (cct->_conf->rgw_lc_max_rules < rule_map.size()) {
    stringstream ss;
    ss << "Warn: The lifecycle config has too many rules, rule number is:" 
      << rule_map.size() << ", max number is:" << cct->_conf->rgw_lc_max_rules;
    // 超限时规则已经暂存，PUT 捕获异常后丢弃本次配置。
    throw RGWXMLDecoder::err(ss.str());
  }
}

// 按通用筛选器保存的条件重新组织 S3 筛选节点。
void LCFilter_S3::dump_xml(Formatter *f) const
{
  // 每个标签单计，前缀、标志集合和大小范围各至多计一项。
  bool multi = has_multi_condition();
  // 计数超过一项时先打开 And，让后续输出共享同一层级。
  if (multi) {
    f->open_array_section("And");
  }
  // 只输出非空的对象键前缀。
  if (has_prefix()) {
    encode_xml("Prefix", prefix, f);
  }
  // 有标签时由 S3 标签集逐个输出键值对。
  if (has_tags()) {
    const auto& tagset_s3 = static_cast<const RGWObjTagSet_S3 &>(obj_tags);
    tagset_s3.dump_xml(f);
  }
  // 标志集合还可能只记录 Filter 曾出现，需再检查具体扩展位。
  if (has_flags()) {
    // 归档区域条件以空元素的存在表示启用。
    if (have_flag(LCFlagType::ArchiveZone)) {
      encode_xml("ArchiveZone", "", f);
    }
  }
  // 按原文本回写排除边界值的对象大小下限，单位为字节。
  if (has_size_gt()) {
    encode_xml("ObjectSizeGreaterThan", size_gt, f);
  }
  // 上限可独立出现，同样不包含边界值。
  if (has_size_lt()) {
    encode_xml("ObjectSizeLessThan", size_lt, f);
  }
  // 只闭合本次为组合条件打开的 And。
  if (multi) {
    f->close_section(); // And
  }
}

// 选定筛选条件所在的 XML 层级，再收集前缀、扩展位、大小和标签。
void LCFilter_S3::decode_xml(XMLObj *obj)
{
  /*
   * The prior logic here looked for an And element, but did not
   * structurally parse the Filter clause (and incorrectly rejected
   * the base case where a Prefix and one Tag were supplied).  It
   * could not reject generally malformed Filter syntax.
   *
   * Empty filters are allowed:
   * https://docs.aws.amazon.com/AmazonS3/latest/dev/intro-lifecycle-rules.html
   */
  // 找到首个 And 后仅从其内部读取，外层同级条件不会合并进来。
  XMLObj* o = obj->find_first("And");
  // 没有 And 时直接在 Filter 下查找，也允许没有任何子项。
  if (o == nullptr){
    o = obj;
  }

  // 前缀可省略，缺失时标量解码器将其置为空串。
  RGWXMLDecoder::decode_xml("Prefix", prefix, o);

  /* parse optional ArchiveZone flag (extension) */
  // ArchiveZone 只检查节点是否存在，不解析节点文本的真假。
  if (o->find_first("ArchiveZone")) {
    // 按位合并归档标志，保留已有的其他标志位。
    flags |= make_flag(LCFlagType::ArchiveZone);
  }

  // 上下限均为可选的字节数字符串，缺失时对应方向不设限。
  RGWXMLDecoder::decode_xml("ObjectSizeGreaterThan", size_gt, o, false);
  RGWXMLDecoder::decode_xml("ObjectSizeLessThan", size_lt, o, false);
  // 两端非空时按字符串字典序比较，例如下限 9、上限 10 会被拒绝。
  if (has_size_gt() && has_size_lt() &&
      (size_lt <= size_gt)) {
    // 此处抛错会阻止规则进入后续把边界转换为整数的步骤。
    throw RGWXMLDecoder::err("Filter maximum object size must be larger than the minimum object size");
  }

  // 先清空原标签，使接下来的逐项插入只保留当前节点的条件。
  obj_tags.clear(); // why is this needed?
  // 在选定层级查找同名 Tag，允许一次列出多个标签。
  auto tags_iter = o->find("Tag");
  // 每轮只配对当前 Tag 下的键和值，迭代器耗尽时结束。
  while (auto tag_xml = tags_iter.get_next()){
    std::string _key,_val;
    // 两个字段均未设为必填，缺失的一侧由解码器填空串。
    RGWXMLDecoder::decode_xml("Key", _key, tag_xml);
    RGWXMLDecoder::decode_xml("Value", _val, tag_xml);
    // 直接移动到标签集合，此调用不执行 check_and_add_tag 的长度检查。
    obj_tags.emplace_tag(std::move(_key), std::move(_val));
  }
}

// 解码当前版本的转换时间和目标存储类别。
void LCTransition_S3::decode_xml(XMLObj *obj)
{
  // 分别记录相对天数和绝对日期节点是否出现。
  bool has_days = RGWXMLDecoder::decode_xml("Days", days, obj);
  bool has_date = RGWXMLDecoder::decode_xml("Date", date, obj);
  // 同时出现或均未出现都无法选定唯一的转换时间形式。
  if ((has_days && has_date) || (!has_days && !has_date)) {
    throw RGWXMLDecoder::err("bad Transition section");
  }

  // 日期形式与当前版本过期共用 UTC 零点约束。
  if (has_date && !check_date(date)) {
    //We need return xml error according to S3
    throw RGWXMLDecoder::err("bad Date in Transition section");
  }

  // 必须提供目标类别节点，返回值只反映节点存在性。
  if (!RGWXMLDecoder::decode_xml("StorageClass", storage_class, obj)) {
    throw RGWXMLDecoder::err("missing StorageClass in Transition section");
  }
}

// 回写当前版本的转换时间及其目标类别。
void LCTransition_S3::dump_xml(Formatter *f) const {
  // 按天数字符串是否非空选择时间形式，字符串 0 仍走天数分支。
  if (!days.empty()) {
    encode_xml("Days", days, f);
  } else {
    // 天数为空时输出绝对日期。
    encode_xml("Date", date, f);
  }
  // 两种时间形式都要携带目标存储类别。
  encode_xml("StorageClass", storage_class, f);
}

// 历史版本转换只读取相对天数和目标类别。
void LCNoncurTransition_S3::decode_xml(XMLObj *obj)
{
  // 缺少 NoncurrentDays 时即使给出 Date 也不能代替。
  if (!RGWXMLDecoder::decode_xml("NoncurrentDays", days, obj)) {
    throw RGWXMLDecoder::err("missing NoncurrentDays in NoncurrentVersionTransition section");
  }
  // 缺少目标类别时无法按类别建立转换表，立即报 XML 错误。
  if (!RGWXMLDecoder::decode_xml("StorageClass", storage_class, obj)) {
    throw RGWXMLDecoder::err("missing StorageClass in NoncurrentVersionTransition section");
  }
}

// 把历史版本的等待天数和目标类别写到同一转换节点。
void LCNoncurTransition_S3::dump_xml(Formatter *f) const
{
  encode_xml("NoncurrentDays", days, f);
  encode_xml("StorageClass", storage_class, f);
}

// 从单个 Rule 提取作用范围和动作，供配置层随后按 ID 收集。
void LCRule_S3::decode_xml(XMLObj *obj)
{
  // 重置规则标识、旧式前缀、状态和删除标记开关。
  id.clear();
  prefix.clear();
  status.clear();
  dm_expiration = false;

  // ID 可以缺省，等整组规则解析成功后再生成。
  RGWXMLDecoder::decode_xml("ID", id, obj);

  // 即使规则暂不启用，也必须显式给出状态。
  if (!RGWXMLDecoder::decode_xml("Status", status, obj)) {
    throw RGWXMLDecoder::err("missing Status in Rule");
  }
  // 按大小写精确匹配两个合法值，空状态也会被拒绝。
  if (status.compare("Enabled") != 0 && status.compare("Disabled") != 0) {
    throw RGWXMLDecoder::err("bad Status in Rule");
  }

  // 先在临时筛选器中解码新格式，旧格式前缀单独存放。
  LCFilter_S3 filter_s3;
  // 仅当 Filter 节点缺失时才回退，空 Filter 也算新格式。
  if (!RGWXMLDecoder::decode_xml("Filter", filter_s3, obj)) {
    // Ideally the following code should be deprecated and we should return
    // False here, The new S3 LC configuration xml spec. makes Filter mandatory
    // and Prefix optional. However older clients including boto2 still generate
    // xml according to the older spec, where Prefix existed outside of Filter
    // and S3 itself seems to be sloppy on enforcing the mandatory Filter
    // argument. A day will come when S3 enforces their own xml-spec, but it is
    // not this day

    // 旧格式必须有规则级 Prefix 节点，其内容允许为空。
    if (!RGWXMLDecoder::decode_xml("Prefix", prefix, obj)) {
      throw RGWXMLDecoder::err("missing Prefix in Filter");
    }
  } else {
    // 记录 Filter 曾出现，使空 Filter 回写时仍可与旧式 Prefix 区分。
    filter_s3.set_flag(LCFlagType::Filter);
  }
  // 只复制通用筛选字段，后续建索引时再选择有效前缀。
  filter = (LCFilter)filter_s3;

  // 三类过期动作各自暂存，允许同一条规则同时指定不同动作。
  LCExpiration_S3 s3_expiration;
  LCNoncurExpiration_S3 s3_noncur_expiration;
  LCMPExpiration_S3 s3_mp_expiration;
  LCFilter_S3 s3_filter;

  // 当前版本过期段还可能只要求清理过期删除标记。
  bool has_expiration = RGWXMLDecoder::decode_xml("Expiration", s3_expiration, obj);
  // 历史版本过期段单独接收保留数量和天数。
  bool has_noncur_expiration = RGWXMLDecoder::decode_xml("NoncurrentVersionExpiration", s3_noncur_expiration, obj);
  // 中止上传段只影响尚未完成的分段上传。
  bool has_mp_expiration = RGWXMLDecoder::decode_xml("AbortIncompleteMultipartUpload", s3_mp_expiration, obj);

  // 当前版本和历史版本分别收集转换列表，允许两者使用相同目标类别。
  vector<LCTransition_S3> transitions;
  vector<LCNoncurTransition_S3> noncur_transitions;

  // 向量重载收集全部当前版本转换，缺失时返回假。
  bool has_transition = RGWXMLDecoder::decode_xml("Transition", transitions, obj);
  // 另行收集历史版本转换，保留各自的非当前天数。
  bool has_noncur_transition = RGWXMLDecoder::decode_xml("NoncurrentVersionTransition", noncur_transitions, obj);

  // 五类动作至少要出现一类，只有筛选条件的禁用规则也不例外。
  if (!has_expiration &&
      !has_noncur_expiration &&
      !has_mp_expiration &&
      !has_transition &&
      !has_noncur_transition) {
    throw RGWXMLDecoder::err("bad Rule");
  }

  // 仅把请求实际提供的过期段转入通用规则。
  if (has_expiration) {
    // 这里按时间文本是否非空分流，与前面按节点存在性计数不同。
    if (s3_expiration.has_days() ||
        s3_expiration.has_date()) {
      // 时间型过期只需复制基类中的天数或日期。
      expiration = s3_expiration;
    } else {
      // 没有时间值时单独取出派生类的开关，避免复制基类时丢失。
      dm_expiration = s3_expiration.get_dm_expiration();
    }
  }
  // 保留历史版本的两个门槛，供构造生命周期操作时一并提取。
  if (has_noncur_expiration) {
    noncur_expiration = s3_noncur_expiration;
  }
  // 把上传等待期存入独立动作，避免与对象过期天数混用。
  if (has_mp_expiration) {
    mp_expiration = s3_mp_expiration;
  }
  // 逐项按目标存储类别插入当前版本转换表。
  for (auto& t : transitions) {
    // 同类目标即使时间不同也会插入失败，拒绝整条规则。
    if (!add_transition(t)) {
      throw RGWXMLDecoder::err("Failed to add transition");
    }
  }
  // 历史版本使用独立的类别索引，只在本组内查重。
  for (auto& t : noncur_transitions) {
    // 重复类别使解码抛错，已插入的动作随临时规则一起丢弃。
    if (!add_noncur_transition(t)) {
      throw RGWXMLDecoder::err("Failed to add non-current version transition");
    }
  }
}

// 为 GET 响应重建一条规则的标识、作用范围、状态及所有已配置动作。
void LCRule_S3::dump_xml(Formatter *f) const {
  // 返回规则最终保存的 ID，包括 PUT 时补出的随机值。
  encode_xml("ID", id, f);
  // In case of an empty filter and an empty Prefix, we defer to Prefix.
  // Filter 的存在标志也参与判空，因此显式空筛选器可走此分支。
  if (!filter.empty()) {
    const LCFilter_S3& lc_filter = static_cast<const LCFilter_S3&>(filter);
    // 由筛选器决定内部是否需要 And 包装。
    encode_xml("Filter", lc_filter, f);
  } else {
    // 旧格式直接在 Rule 下写 Prefix，空前缀也保留节点。
    encode_xml("Prefix", prefix, f);
  }
  // 回写原启用状态，禁用规则也继续输出动作定义。
  encode_xml("Status", status, f);
  // 单独启用删除标记清理时，时间字段虽为空也要输出 Expiration。
  if (!expiration.empty() || dm_expiration) {
    // 临时合并时间字段和规则级开关，交给过期节点选择输出形式。
    LCExpiration_S3 expir(expiration.get_days_str(), expiration.get_date(), dm_expiration);
    encode_xml("Expiration", expir, f);
  }
  // 历史版本过期有时间值时才输出对应动作。
  if (!noncur_expiration.empty()) {
    const LCNoncurExpiration_S3& noncur_expir = static_cast<const LCNoncurExpiration_S3&>(noncur_expiration);
    // 在历史版本节点内回写天数和可选保留数量。
    encode_xml("NoncurrentVersionExpiration", noncur_expir, f);
  }
  // 仅为设置了等待期的规则输出中止上传动作。
  if (!mp_expiration.empty()) {
    const LCMPExpiration_S3& mp_expir = static_cast<const LCMPExpiration_S3&>(mp_expiration);
    // 使用分段上传专用的外层动作名。
    encode_xml("AbortIncompleteMultipartUpload", mp_expir, f);
  }
  // 存在当前版本转换时按存储类别键的顺序展开。
  if (!transitions.empty()) {
    // 每个映射值单独生成一个 Transition，原请求顺序可能改变。
    for (auto &elem : transitions) {
      const LCTransition_S3& tran = static_cast<const LCTransition_S3&>(elem.second);
      encode_xml("Transition", tran, f);
    }
  }
  // 历史版本转换单独输出，避免混用两种天数字段。
  if (!noncur_transitions.empty()) {
    // 逐个类别还原为并列的 NoncurrentVersionTransition 节点。
    for (auto &elem : noncur_transitions) {
      const LCNoncurTransition_S3& noncur_tran = static_cast<const LCNoncurTransition_S3&>(elem.second);
      encode_xml("NoncurrentVersionTransition", noncur_tran, f);
    }
  }
}

// 把暂存规则重建到调用方的目标配置中，成功仅表示内存校验完成。
int RGWLifecycleConfiguration_S3::rebuild(RGWLifecycleConfiguration& dest)
{
  int ret = 0;
  multimap<string, LCRule>::iterator iter;
  // 按 ID 顺序遍历多重映射，重复键也会逐条交给目标检查。
  for (iter = rule_map.begin(); iter != rule_map.end(); ++iter) {
    // 借用源规则，目标配置自行保存规则副本。
    LCRule& src_rule = iter->second;
    // 检查动作有效性、重复 ID 和标签限制，再按前缀建立操作索引。
    ret = dest.check_and_add_rule(src_rule);
    // 首个错误原样返回，之前写入目标的规则由 PUT 随临时配置丢弃。
    if (ret < 0)
      return ret;
  }
  // 保留整体验证入口，当前基类实现固定返回真，查重已在逐条添加时完成。
  if (!dest.valid()) {
    // 若整体验证失败，向请求层报告无效请求。
    ret = -ERR_INVALID_REQUEST;
  }
  // 返回零后 PUT 才继续处理主站转发和本地桶配置写入。
  return ret;
}


// 输出配置内所有规则，外层 LifecycleConfiguration 由调用方打开。
void RGWLifecycleConfiguration_S3::dump_xml(Formatter *f) const
{
  // 遍历按 ID 保存的规则表，包含禁用规则，无须按执行前缀反查。
  for (auto iter = rule_map.begin(); iter != rule_map.end(); ++iter) {
    const LCRule_S3& rule = static_cast<const LCRule_S3&>(iter->second);
    // 每条规则各占一个 Rule 节点，内部字段交由规则编码器展开。
    encode_xml("Rule", rule, f);
  }
}

