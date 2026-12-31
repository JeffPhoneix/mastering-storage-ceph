// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include "include/encoding.h"
#include "common/ceph_time.h"
#include "common/iso_8601.h"
#include "common/ceph_json.h"
#include "rgw_xml.h"

// 桶级默认保留策略给出模式和相对时长，写入对象时再换算为截止时间。
class DefaultRetention
{
protected:
  // 模式决定适用治理保留还是合规保留。
  std::string mode;
  // 以天计的期限，正值优先用于计算截止时间。
  int days;
  // 以年计的期限，合法规则只选择一种时间单位。
  int years;

public:
  // 两项时长初始都为零，尚未提供有效期限。
  DefaultRetention(): days(0), years(0) {};

  // 返回原始天数，调用方据其正负选择单位。
  int get_days() const {
    return days;
  }

  // 返回配置的年数，不在此换算为天。
  int get_years() const {
    return years;
  }

  // 供新对象继承桶规则指定的保留模式。
  std::string get_mode() const {
    return mode;
  }

  // 二进制记录同时保存两项时长，未选中的字段也占位。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(mode, bl);
    encode(days, bl);
    encode(years, bl);
    ENCODE_FINISH(bl);
  }

  // 按模式、天数、年数恢复规则，解码本身不检查期限合法性。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(mode, bl);
    decode(days, bl);
    decode(years, bl);
    DECODE_FINISH(bl);
  }

  // 从内部 JSON 字段读取模式与两种期限。
  void decode_json(JSONObj *obj);
  void dump(Formatter *f) const;
  // 从请求读取模式并检查期限元素是否恰好出现一个。
  void decode_xml(XMLObj *obj);
  // 按选用的时间单位输出默认保留配置。
  void dump_xml(Formatter *f) const;
};
WRITE_CLASS_ENCODER(DefaultRetention)

// 对应桶配置中的 Rule 节点，封装默认保留参数。
class ObjectLockRule
{
protected:
  // 规则内部必须包含默认期限，规则本身可在桶配置中省略。
  DefaultRetention defaultRetention;
public:
  // 透传天数供桶配置校验正值。
  int get_days() const {
    return defaultRetention.get_days();
  }

  // 透传年数供桶配置判断另一种期限。
  int get_years() const {
    return defaultRetention.get_years();
  }

  // 取出规则指定的模式，供对象创建时使用。
  std::string get_mode() const {
    return defaultRetention.get_mode();
  }

  // 将默认保留参数嵌入独立版本的规则结构。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(defaultRetention, bl);
    ENCODE_FINISH(bl);
  }

  // 读取嵌套策略，外层配置决定是否有此段数据。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(defaultRetention, bl);
    DECODE_FINISH(bl);
  }

  // 从内部规则字段恢复默认策略。
  void decode_json(JSONObj *obj);
  // 解析已出现的规则时要求包含默认保留节点。
  void decode_xml(XMLObj *obj);
  // 输出规则内部的默认期限节点。
  void dump_xml(Formatter *f) const;
  void dump(Formatter *f) const;
  static std::list<ObjectLockRule> generate_test_instances();
};
WRITE_CLASS_ENCODER(ObjectLockRule)

// 桶级对象锁配置区分启用状态与默认规则是否存在。
class RGWObjectLock
{
protected:
  // 配置中的启用标记，创建对象时还要检查桶信息中的开关。
  bool enabled;
  // 指示后续是否带规则，启用对象锁也可以不设默认期限。
  bool rule_exist;
  // 仅当存在标记为真时才应用这里的保留策略。
  ObjectLockRule rule;

public:
  // 默认配置启用对象锁但不给新对象指定期限。
  RGWObjectLock():enabled(true), rule_exist(false) {}

  // 从嵌套规则取天数，使用前应确认规则存在。
  int get_days() const {
    return rule.get_days();
  }

  // 天数未选中时用这里的年数计算期限。
  int get_years() const {
    return rule.get_years();
  }

  // 返回默认对象保留属性应采用的模式。
  std::string get_mode() const {
    return rule.get_mode();
  }

  // 配置请求在确认规则存在后调用，要求天数和年数恰有一项为正。
  bool retention_period_valid() const {
    // DefaultRetention requires either Days or Years.
    // You can't specify both at the same time.
    // see https://docs.aws.amazon.com/AmazonS3/latest/API/RESTBucketPUTObjectLockConfiguration.html
    return (get_years() > 0) != (get_days() > 0);
  }

  // 供写入路径判断是否需要补充默认保留属性。
  bool has_rule() const {
    return rule_exist;
  }

  // 保存启用和规则存在两个标记，后者决定记录长度。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(enabled, bl);
    encode(rule_exist, bl);
    // 未配置默认期限时省去整个规则结构。
    if (rule_exist) {
      encode(rule, bl);
    }
    ENCODE_FINISH(bl);
  }

  // 先读回标记，再决定是否消费嵌套的规则数据。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(enabled, bl);
    decode(rule_exist, bl);
    // 标记为假时不解码规则，读方也不能使用残留内容。
    if (rule_exist) {
      decode(rule, bl);
    }
    DECODE_FINISH(bl);
  }

  // 按存在标记读取内部配置。
  void decode_json(JSONObj *obj);
  // 校验请求中的启用值并接收可选规则。
  void decode_xml(XMLObj *obj);
  // 按两个标记分别输出启用节点和规则节点。
  void dump_xml(Formatter *f) const;
  // 以传入的修改时间为起点计算默认截止时间，无规则时返回默认时间点。
  ceph::real_time get_lock_until_date(const ceph::real_time& mtime) const;
  void dump(Formatter *f) const;
  static std::list<RGWObjectLock> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWObjectLock)

// 单个对象版本的保留属性，保存已经确定的绝对截止时间。
class RGWObjectRetention
{
protected:
  // 对象实际采用的保留模式，可由请求指定或来自桶默认规则。
  std::string mode;
  // 绝对截止时间，供修改或删除对象版本时与当前时间比较。
  ceph::real_time retain_until_date;
public:
  // 留给解码路径填充模式和日期。
  RGWObjectRetention() {}
  // 用已选模式和算好的截止时间创建可写入属性的记录。
  RGWObjectRetention(std::string _mode, ceph::real_time _date): mode(_mode), retain_until_date(_date) {}

  // 只更新模式，输入合法性由调用方负责。
  void set_mode(std::string _mode) {
    mode = _mode;
  }

  // 返回对象已有的模式供保留策略检查。
  std::string get_mode() const {
    return mode;
  }

  // 设置绝对截止时间，不在此叠加桶默认期限。
  void set_retain_until_date(ceph::real_time _retain_until_date) {
    retain_until_date = _retain_until_date;
  }

  // 提供与当前时间或新请求截止时间比较的时间点。
  ceph::real_time get_retain_until_date() const {
    return retain_until_date;
  }

  // 版本二保留旧时间编码，再追加可精确往返的时钟计数。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(mode, bl);
    // 先写版本一读者认识的时间字段。
    encode(retain_until_date, bl);
    // 再保存距时钟纪元的原始计数，供新读者还原。
    ceph::round_trip_encode(retain_until_date, bl);
    ENCODE_FINISH(bl);
  }

  // 先按公共布局读出模式和日期，兼容只有旧时间字段的记录。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(mode, bl);
    decode(retain_until_date, bl);
    // 版本二及以后用追加的计数覆盖旧格式解出的日期。
    if (struct_v >= 2) {
      ceph::round_trip_decode(retain_until_date, bl);
    }
    DECODE_FINISH(bl);
  }

  // 要求 XML 同时提供合法模式和可解析的截止日期。
  void decode_xml(XMLObj *obj);
  // 按协议日期格式输出对象保留设置。
  void dump_xml(Formatter *f) const;
  void dump(Formatter *f) const;
};
WRITE_CLASS_ENCODER(RGWObjectRetention)

// 法律保留由独立开关控制，不随定期保留的截止时间自动解除。
class RGWObjectLegalHold
{
protected:
  // 协议用 ON 或 OFF 表示该对象版本是否处于法律保留。
  std::string status;
public:
  // 空状态等待解析，尚未命中启用值。
  RGWObjectLegalHold() {}
  // 直接接收调用方提供的状态，不重复执行 XML 校验。
  RGWObjectLegalHold(std::string _status): status(_status) {}
  // 替换法律保留状态，不改动对象的定期保留属性。
  void set_status(std::string _status) {
    status = _status;
  }

  // 返回原始状态字符串供协议层读取。
  std::string get_status() const {
    return status;
  }

  // 对象属性只需保存开关字符串，无截止时间字段。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(status, bl);
    ENCODE_FINISH(bl);
  }

  // 从属性恢复状态，是否生效由精确匹配判断。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(status, bl);
    DECODE_FINISH(bl);
  }

  // 从请求读取并校验法律保留开关。
  void decode_xml(XMLObj *obj);
  // 在响应中写出当前状态。
  void dump_xml(Formatter *f) const;
  void dump(Formatter *f) const;
  // 仅明确的 ON 表示启用法律保留。
  bool is_enabled() const;
};
WRITE_CLASS_ENCODER(RGWObjectLegalHold)
