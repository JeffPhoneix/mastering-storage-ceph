// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <functional>
#include <vector>

#include <boost/asio/spawn.hpp>

#include "rgw_xml.h"
#include "rgw_common.h"

// 保存批量删除中的单个目标和仅对该目标生效的匹配条件。
class RGWMultiDelObject : public XMLObj
{
  // 必填的非空对象名，同名不同版本可分别出现。
  std::string key;
  // 缺省为空，显式指定版本时也用于请求级多因素认证检查。
  std::string version_id;
  // 借用标签节点的字符串缓冲区，空指针表示未指定匹配条件。
  const char *if_match{nullptr};
  // 保存解析后的修改时间，缺失时沿用默认时间点。
  ceph::real_time last_mod_time;
  // 可选字节数区分未指定和明确要求零字节。
  std::optional<uint64_t> size_match;
public:
  RGWMultiDelObject() {}
  ~RGWMultiDelObject() override {}
  // 对象结束时校验键并解析可选条件，失败会影响整份请求。
  bool xml_end(const char *el) override;

  // 借用对象名供调度层构造键。
  const std::string& get_key() const { return key; }
  // 读取原始版本标识，空字符串表示未显式选择版本。
  const std::string& get_version_id() const { return version_id; }
  // 将借用的标签指针传给单项删除参数。
  const char* get_if_match() const { return if_match; }
  // 以时间点引用提供最后修改时间匹配条件。
  const ceph::real_time& get_last_mod_time() const { return last_mod_time; }
  // 按值返回大小条件，保留是否给定的区别。
  const std::optional<uint64_t> get_size_match() const { return size_match; }
};

// 删除根节点汇总整批条目和响应模式。
class RGWMultiDelDelete : public XMLObj
{
public:
  // 请求未提供静默选项时默认返回成功项。
  RGWMultiDelDelete() :quiet(false) {}
  ~RGWMultiDelDelete() override {}
  // 在所有子节点关闭后读取静默选项并收集对象。
  bool xml_end(const char *el) override;

  // 按解析顺序保留每次出现的对象，不按名称去重。
  std::vector<RGWMultiDelObject> objects;
  // 为真时省略成功项的响应，错误项仍需报告。
  bool quiet;
  // 供操作层在开始响应前选择输出模式。
  bool is_quiet() { return quiet; }
};

// 承载批次级静默开关的原始文本。
class RGWMultiDelQuiet : public XMLObj
{
public:
  RGWMultiDelQuiet() {}
  ~RGWMultiDelQuiet() override {}
};

// 保存对象名称正文，父节点负责检查非空。
class RGWMultiDelKey : public XMLObj
{
public:
  RGWMultiDelKey() {}
  ~RGWMultiDelKey() override {}
};

// 保存可选版本正文，不与对象名拼接。
class RGWMultiDelVersionId : public XMLObj
{
public:
  RGWMultiDelVersionId() {}
  ~RGWMultiDelVersionId() override {}
};

// 批量删除使用独立节点类型区分整批选项与单项字段。
class RGWMultiDelXMLParser : public RGWXMLParser
{
  // 条件匹配字段可由通用文本节点承载。
  XMLObj *alloc_obj(const char *el) override;
public:
  RGWMultiDelXMLParser() {}
  ~RGWMultiDelXMLParser() override {}
};

namespace rgw::multi_delete {

// 调度记录只携带分组所需的键和回查原请求的位置。
struct Item {
  // 键包含对象名和版本，分组只使用对象名。
  rgw_obj_key key;
  // 从零开始的原对象数组下标，分组后仍据此找回匹配条件。
  size_t index{0};
};

// 单项执行回调接收是否延后逻辑头更新的标志以及本协程的让出上下文。
using Exec = std::function<void(const Item& item,
                                bool skip_update_olh,
                                boost::asio::yield_context yield)>;
// 对每个多项组按无版本的键尝试补做逻辑头更新，回调不向调度层返回更新结果。
using ApplyOlh = std::function<void(const rgw_obj_key& key,
                                    boost::asio::yield_context yield)>;
// 每次派发后可刷新已产生的响应片段，不能据此判定单项完成。
using OnDispatch = std::function<void()>;

// 批量删除按桶版本状态选择调度方式，生命周期清理也用版本分组路径并把并发上限设为一。
void dispatch(const std::vector<Item>& items,
              bool bucket_versioned,
              uint32_t max_aio,
              boost::asio::yield_context yield,
              Exec exec,
              ApplyOlh apply_olh,
              OnDispatch on_dispatch = {});

} // namespace rgw::multi_delete
