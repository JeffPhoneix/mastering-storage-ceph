// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

//
#include "rgw_object_lock.h"

using namespace std;

// 内部 JSON 直接读取三个字段，不走请求 XML 的互斥校验。
void DefaultRetention::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("mode", mode, obj);
  JSONDecoder::decode_json("days", days, obj);
  JSONDecoder::decode_json("years", years, obj);
}

// 解析桶级默认期限，模式和值的校验分阶段进行。
void DefaultRetention::decode_xml(XMLObj *obj) {
  // 缺失必填模式时由解码器抛错。
  RGWXMLDecoder::decode_xml("Mode", mode, obj, true);
  // 只接受两种大写模式，其他值按 XML 解码失败上报。
  if (mode.compare("GOVERNANCE") != 0 && mode.compare("COMPLIANCE") != 0) {
    throw RGWXMLDecoder::err("bad Mode in lock rule");
  }
  // 分别记录两个节点是否出现，不能用数值零代替缺失。
  bool days_exist = RGWXMLDecoder::decode_xml("Days", days, obj);
  bool years_exist = RGWXMLDecoder::decode_xml("Years", years, obj);
  // 同时给出或都省略均拒绝，数值是否为正留给配置请求检查。
  if ((days_exist && years_exist) || (!days_exist && !years_exist)) {
    throw RGWXMLDecoder::err("either Days or Years must be specified, but not both");
  }
}

void DefaultRetention::dump(Formatter *f) const {
  encode_json("mode", mode, f);
  if (days > 0) {
    encode_json("days", days, f);
  } else {
    encode_json("years", years, f);
  }
}

// 向客户端返回默认模式和一个期限单位。
void DefaultRetention::dump_xml(Formatter *f) const {
  encode_xml("Mode", mode, f);
  // 天数为正时输出天数，否则选择年数字段。
  if (days > 0) {
    encode_xml("Days", days, f);
  } else {
    encode_xml("Years", years, f);
  }
}

// 从内部规则对象取出嵌套的默认保留设置。
void ObjectLockRule::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("defaultRetention", defaultRetention, obj);
}

// 请求一旦包含规则，就必须给出默认保留配置。
void ObjectLockRule::decode_xml(XMLObj *obj) {
  RGWXMLDecoder::decode_xml("DefaultRetention", defaultRetention, obj, true);
}

// 将默认策略写入外层规则节点。
void ObjectLockRule::dump_xml(Formatter *f) const {
  encode_xml("DefaultRetention", defaultRetention, f);
}

void ObjectLockRule::dump(Formatter *f) const {
  encode_json("defaultRetention", defaultRetention, f);
}

std::list<ObjectLockRule> ObjectLockRule::generate_test_instances() {
  std::list<ObjectLockRule> o;
  o.emplace_back();
  return o;
}

// 由内部配置的存在标记决定是否读取规则。
void RGWObjectLock::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("enabled", enabled, obj);
  JSONDecoder::decode_json("rule_exist", rule_exist, obj);
  // 无规则时不访问嵌套字段，启用状态单独保留。
  if (rule_exist) {
    JSONDecoder::decode_json("rule", rule, obj);
  }
}

// 解析桶级对象锁配置，允许只启用而不设置默认期限。
void RGWObjectLock::decode_xml(XMLObj *obj) {
  string enabled_str;
  // 请求必须显式提供启用节点，不能依赖构造时的默认值。
  RGWXMLDecoder::decode_xml("ObjectLockEnabled", enabled_str, obj, true);
  // 除 Enabled 外均拒绝，不能通过此节点关闭对象锁。
  if (enabled_str.compare("Enabled") != 0) {
    throw RGWXMLDecoder::err("invalid ObjectLockEnabled value");
  } else {
    // 值校验通过后记录启用状态。
    enabled = true;
  }
  // 以可选节点的解析结果标记规则是否存在，节点内部错误继续上抛。
  rule_exist = RGWXMLDecoder::decode_xml("Rule", rule, obj);
}

// 按配置状态组装客户端可读的对象锁节点。
void RGWObjectLock::dump_xml(Formatter *f) const {
  // 仅在启用时输出协议规定的文字值。
  if (enabled) {
    encode_xml("ObjectLockEnabled", "Enabled", f);
  }
  // 独立判断默认规则是否存在，避免输出空期限。
  if (rule_exist) {
    encode_xml("Rule", rule, f);
  }
}

void RGWObjectLock::dump(Formatter *f) const {
  if (enabled) {
    encode_json("enabled", enabled, f);
  }
  encode_json("rule_exist", rule_exist, f);
  if (rule_exist) {
    encode_json("rule", rule, f);
  }
}

// 将桶默认时长加到对象修改时间上，调用方决定是否应套用规则。
ceph::real_time RGWObjectLock::get_lock_until_date(const ceph::real_time& mtime) const {
  // 未配置规则时返回默认时间点，不把修改时间当作截止日期。
  if (!rule_exist) {
    return ceph::real_time();
  }
  // 正天数按每昼夜二十四小时累加。
  if (int days = get_days(); days > 0) {
    return mtime + std::chrono::days(days);
  }
  // 年数按标准库定义的平均年时长累加，不按日历逐年调整日期。
  return mtime + std::chrono::years(get_years());
}

list<RGWObjectLock> RGWObjectLock::generate_test_instances() {
  list<RGWObjectLock> o;
  RGWObjectLock obj;
  obj.enabled = true;
  obj.rule_exist = true;
  o.push_back(std::move(obj));
  obj = RGWObjectLock{};
  obj.enabled = false;
  obj.rule_exist = false;
  o.push_back(std::move(obj));
  return o;
}

// 解析针对具体对象版本的保留模式和绝对日期。
void RGWObjectRetention::decode_xml(XMLObj *obj) {
  // 模式必填，不能从桶默认值补齐这份请求。
  RGWXMLDecoder::decode_xml("Mode", mode, obj, true);
  // 非治理或合规模式时中止，避免继续接受无效策略。
  if (mode.compare("GOVERNANCE") != 0 && mode.compare("COMPLIANCE") != 0) {
    throw RGWXMLDecoder::err("bad Mode in retention");
  }
  string date_str;
  // 要求给出截止日期文本，不能用相对天数代替。
  RGWXMLDecoder::decode_xml("RetainUntilDate", date_str, obj, true);
  // 将协议日期转换为可直接比较的时间点。
  auto date = ceph::from_iso_8601(date_str);
  // 无法解析时报错，此处未比较日期与当前时间的先后。
  if (!date) {
    throw RGWXMLDecoder::err("invalid RetainUntilDate value");
  }
  // 只在解析成功后替换截止时间。
  retain_until_date = *date;
}

// 返回对象实际采用的模式和截止时间。
void RGWObjectRetention::dump_xml(Formatter *f) const {
  encode_xml("Mode", mode, f);
  // 先转成协议要求的日期字符串再写入响应。
  string date = ceph::to_iso_8601(retain_until_date);
  encode_xml("RetainUntilDate", date, f);
}

void RGWObjectRetention::dump(Formatter *f) const {
  encode_json("mode", mode, f);
  encode_json("retain_until_date", ceph::to_iso_8601(retain_until_date), f);
}

// 解析独立于保留期限的法律保留开关。
void RGWObjectLegalHold::decode_xml(XMLObj *obj) {
  // 请求必须给出状态，缺失不等于主动关闭。
  RGWXMLDecoder::decode_xml("Status", status, obj, true);
  // 拒绝大小写不符或未知的状态，防止静默解除保留。
  if (status.compare("ON") != 0 && status.compare("OFF") != 0) {
    throw RGWXMLDecoder::err("bad status in legal hold");
  }
}

// 在法律保留响应中回传原始开关值。
void RGWObjectLegalHold::dump_xml(Formatter *f) const {
  encode_xml("Status", status, f);
}

void RGWObjectLegalHold::dump(Formatter *f) const {
  encode_json("status", status, f);
}

// 仅精确匹配 ON 才生效，未设置的空状态也返回假。
bool RGWObjectLegalHold::is_enabled() const {
  return status.compare("ON") == 0;
}
