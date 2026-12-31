// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <signal.h>

#include "rgw_frontend.h"
#include "include/str_list.h"

#include "include/ceph_assert.h"


#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将一条前端描述拆成框架名和可重复的选项。
int RGWFrontendConfig::parse_config(const string& config,
				    std::multimap<string, string>& config_map)
{
  // 按空格取出各项，每轮单独保存本项的键和值。
  for (auto& entry : get_str_vec(config, " ")) {
    string key;
    string val;

    // 第一项确定采用哪个前端，跳过后续选项解析。
    if (framework.empty()) {
      framework = entry;
      dout(0) << "framework: " << framework << dendl;
      continue;
    }

    // 先区分单独出现的开关和带等号的赋值项。
    ssize_t pos = entry.find('=');
    // 未找到等号时仍保留键，用空串表示没有显式值。
    if (pos < 0) {
      dout(0) << "framework conf key: " << entry << dendl;
      config_map.emplace(std::move(entry), "");
      continue;
    }

    // 带值的选项使用通用键值解析规则。
    int ret = parse_key_value(entry, key, val);
    // 解析失败将原错误交给初始化方，之前插入的项仍在表中。
    if (ret < 0) {
      cerr << "ERROR: can't parse " << entry << std::endl;
      return ret;
    }

    dout(0) << "framework conf key: " << key << ", val: " << val << dendl;
    // 追加而不覆盖，允许同一前端多次指定相同键。
    config_map.emplace(std::move(key), std::move(val));
  }

  return 0;
}

// 只为当前实例缺少的选项补入同框架默认值。
void RGWFrontendConfig::set_default_config(RGWFrontendConfig& def_conf)
{
  // 借用默认配置表，实际插入时复制键值。
  const auto& def_conf_map = def_conf.get_config_map();

  // 逐项检查更新后的实例表，同名默认项只有首个能补入。
  for (auto& entry : def_conf_map) {
    // 显式写出的空值也算已配置。
    if (config_map.find(entry.first) == config_map.end()) {
      config_map.emplace(entry.first, entry.second);
    }
  }
}

// 在需要区分缺失和空值时返回可选字符串。
std::optional<string> RGWFrontendConfig::get_val(const std::string& key)
{
 // 单值查询只取一个匹配项。
 auto iter = config_map.find(key);
 // 找不到键才返回空的可选值。
 if (iter == config_map.end()) {
   return std::nullopt;
 }

 // 已配置的空串仍作为有效结果返回。
 return iter->second;
}

// 总是写入输出字符串，用布尔值标明是否命中配置。
bool RGWFrontendConfig::get_val(const string& key, const string& def_val,
				string *out)
{
 auto iter = config_map.find(key);
 // 缺项时写入调用者给的后备值并报告未命中。
 if (iter == config_map.end()) {
   *out = def_val;
   return false;
 }

 // 命中时保留原值，即使它恰好等于默认值。
 *out = iter->second;
 return true;
}

// 整数重载把解析错误转换为布尔值，返回语义与字符串重载不同。
bool RGWFrontendConfig::get_val(const string& key, int def_val, int *out)
{
  string str;
  // 先按字符串查询，区分缺项和显式空串。
  bool found = get_val(key, "", &str);
  // 仅缺项才使用默认整数并返回假。
  if (!found) {
    *out = def_val;
    return false;
  }
  string err;
  // 严格按十进制转换，先写输出再检查错误信息。
  *out = strict_strtol(str.c_str(), 10, &err);
  // 转换失败不会回填默认值，负的错误常量转为布尔真。
  if (!err.empty()) {
    cerr << "error parsing int: " << str << ": " << err << std::endl;
    return -EINVAL;
  }
  // 转换成功也返回假，无法凭返回值与缺项区分。
  return 0;
}

// 发出控制线程停止信号，等待退出由 join 另行完成。
void RGWProcessFrontend::stop()
{
  // 先关闭仍有效的套接字并由进程对象把描述符置为无效。
  pprocess->close_fd();
  // 向运行进程入口的控制线程发送信号。
  thread->kill(SIGUSR1);
}
