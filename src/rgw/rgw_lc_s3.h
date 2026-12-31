// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <map>
#include <string>
#include <iostream>
#include <include/types.h>

#include "include/str_list.h"
#include "rgw_lc.h"
#include "rgw_xml.h"
#include "rgw_tag_s3.h"


// 在 S3 的 Filter 或 And 节点与通用规则的筛选条件之间转换。
class LCFilter_S3 : public LCFilter
{
public:
  // 按基类的条件计数决定是否给筛选项包一层 And。
  void dump_xml(Formatter *f) const;
  // 从首个 And 或 Filter 本身读取条件，允许空筛选器。
  void decode_xml(XMLObj *obj);
};

// 让当前版本的过期时间和删除标记清理开关共用一个 Expiration 节点。
class LCExpiration_S3 : public LCExpiration
{
private:
  // 默认不清理过期删除标记，转入通用规则时此位与时间字段分开保存。
  bool dm_expiration{false};
public:
  // 供 XML 解码器创建尚未指定过期方式的临时对象。
  LCExpiration_S3() {}
  // 回写规则时合并天数字符串、绝对日期和规则单独保存的删除标记开关。
  LCExpiration_S3(std::string _days, std::string _date, bool _dm_expiration) : LCExpiration(_days, _date), dm_expiration(_dm_expiration) {}

  // 只输出一种过期方式，删除标记开关为真时优先输出该项。
  void dump_xml(Formatter *f) const;
  // 要求三种子元素中恰有一种出现，日期还须对齐 UTC 零点。
  void decode_xml(XMLObj *obj);

  // 只改变删除标记开关，已有的天数和日期保持原值。
  void set_dm_expiration(bool _dm_expiration) {
    dm_expiration = _dm_expiration;
  }

  // 供规则解码器在没有时间值时提取删除标记开关。
  bool get_dm_expiration() {
    return dm_expiration;
  }
};

// 用通用过期字段表示历史版本的保留天数和保留数量。
class LCNoncurExpiration_S3 : public LCExpiration
{
public:
  // 先构造空动作，供规则解码器接收可选的历史版本过期段。
  LCNoncurExpiration_S3() {}
  
  // 必须给出成为非当前版本后的天数，可另设保留的较新历史版本数。
  void decode_xml(XMLObj *obj);
  // 回写历史版本过期条件时保留可选的版本数限制。
  void dump_xml(Formatter *f) const;
};

// 用过期天数字段保存未完成分段上传从发起到中止的等待期。
class LCMPExpiration_S3 : public LCExpiration
{
public:
  // 未读到中止动作时保留空的等待期。
  LCMPExpiration_S3() {}

  // 从中止上传动作中读取必填的 DaysAfterInitiation。
  void decode_xml(XMLObj *obj);
  // 按分段上传协议的字段名回写等待天数。
  void dump_xml(Formatter *f) const;
};

// 描述当前版本在指定日期或经过指定天数后迁往的存储类别。
class LCTransition_S3 : public LCTransition
{
public:
  // 每个 Transition 子节点由解码器单独构造一个对象接收。
  LCTransition_S3() {}

  // 要求时间条件二选一并提供目标存储类别节点。
  void decode_xml(XMLObj *obj);
  // 输出选定的时间条件和对应的目标存储类别。
  void dump_xml(Formatter *f) const;
};

// 历史版本按成为非当前版本后的天数触发存储类别转换。
class LCNoncurTransition_S3 : public LCTransition
{
public:
  // 为每个历史版本转换节点独立保存天数和目标类别。
  LCNoncurTransition_S3() {}
  // 转换值由容器按值持有，销毁时随基类成员一起释放。
  ~LCNoncurTransition_S3() {}

  // 要求同时提供 NoncurrentDays 和 StorageClass 两个节点。
  void decode_xml(XMLObj *obj);
  // 以历史版本专用的天数字段回写转换动作。
  void dump_xml(Formatter *f) const;
};


// 把一个 S3 Rule 的筛选范围、启用状态及各类动作汇入通用规则。
class LCRule_S3 : public LCRule
{
public:
  // 向量解码器为每条规则新建实例，转换表从空表开始累积。
  LCRule_S3() {}

  // 按规则保存的筛选形式和动作集合生成 Rule 的子节点。
  void dump_xml(Formatter *f) const;
  // 校验状态、筛选入口和动作结构，规则 ID 的补全与查重留给配置层。
  void decode_xml(XMLObj *obj);
};

// 在 S3 规则集合与可按对象前缀查找的生命周期配置之间转换。
class RGWLifecycleConfiguration_S3 : public RGWLifecycleConfiguration
{
public:
  // PUT 传入请求上下文，供生成缺省 ID 和读取规则数上限使用。
  explicit RGWLifecycleConfiguration_S3(CephContext *_cct) : RGWLifecycleConfiguration(_cct) {}
  // GET 可先构造配置，再由请求设置上下文并解码桶属性。
  RGWLifecycleConfiguration_S3() : RGWLifecycleConfiguration(nullptr) {}

  // 将 XML 规则暂存到按 ID 排列的多重映射，允许重名进入后续校验。
  void decode_xml(XMLObj *obj);
  // 向调用方提供的目标逐条添加规则并建立前缀索引，负值返回时不回滚已添加项。
  int rebuild(RGWLifecycleConfiguration& dest);
  // 只输出各个 Rule，外层配置节点和命名空间由响应方提供。
  void dump_xml(Formatter *f) const;
};
