// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mgr/ServiceMap.h"

#include <fmt/format.h>

#include "common/Formatter.h"

#include <sstream>

using ceph::bufferlist;
using ceph::Formatter;

// Daemon

// 使用兼容第一版的布局，在原有注册信息后追加任务表。
void ServiceMap::Daemon::encode(bufferlist& bl, uint64_t features) const
{
  // 当前写第二版，最低兼容版本仍为第一版。
  ENCODE_START(2, 1, bl);
  // 先写实例编号，再按协议特性选择地址编码。
  encode(gid, bl);
  encode(addr, bl, features);
  // 注册版本和时间成对记录，后续任务更新无需改变注册时间。
  encode(start_epoch, bl);
  encode(start_stamp, bl);
  // 静态属性保持原位置，任务状态放在可跳过的尾部。
  encode(metadata, bl);
  encode(task_status, bl);
  ENCODE_FINISH(bl);
}

// 按写入顺序恢复实例，兼容尚无任务状态的旧记录。
void ServiceMap::Daemon::decode(bufferlist::const_iterator& p)
{
  // 先读取版本和记录边界，后面据此判断尾部字段是否存在。
  DECODE_START(2, p);
  // 还原同名实例的身份和注册来源。
  decode(gid, p);
  decode(addr, p);
  // 原样恢复注册版本、时间和静态属性。
  decode(start_epoch, p);
  decode(start_stamp, p);
  decode(metadata, p);
  // 第一版没有任务表，此分支跳过时不会主动清空已有字段。
  if (struct_v >= 2) {
    decode(task_status, p);
  }
  // 将迭代器推进到记录末尾，避免后续实例读到扩展字段。
  DECODE_FINISH(p);
}

void ServiceMap::Daemon::dump(Formatter *f) const
{
  f->dump_unsigned("start_epoch", start_epoch);
  f->dump_stream("start_stamp") << start_stamp;
  f->dump_unsigned("gid", gid);
  f->dump_string("addr", addr.get_legacy_str());
  f->open_object_section("metadata");
  for (auto& p : metadata) {
    f->dump_string(p.first.c_str(), p.second);
  }
  f->close_section();
  f->open_object_section("task_status");
  for (auto& p : task_status) {
    f->dump_string(p.first.c_str(), p.second);
  }
  f->close_section();
}

auto ServiceMap::Daemon::generate_test_instances() -> std::list<Daemon>
{
  std::list<Daemon> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().gid = 222;
  ls.back().metadata["this"] = "that";
  ls.back().task_status["task1"] = "running";
  return ls;
}

// Service

std::string ServiceMap::Service::get_summary() const
{
  if (!summary.empty()) {
    return summary;
  }
  if (daemons.empty()) {
    return "no daemons active";
  }

  // If "daemon_type" is present, this will be used in place of "daemon" when
  // reporting the count (e.g., "${N} daemons").
  //
  // We will additional break down the count by various groupings, based
  // on the following keys:
  //
  //   "hostname" -> host(s)
  //   "zone_id" -> zone(s)
  //
  // The `ceph -s` will be something likes:
  //    iscsi: 3 portals active (3 hosts)
  //      rgw: 3 gateways active (3 hosts, 1 zone)

  std::map<std::string, std::set<std::string>> groupings;
  std::string type("daemon");
  int num = 0;
  for (auto& d : daemons) {
    ++num;
    if (auto p = d.second.metadata.find("daemon_type");
	p != d.second.metadata.end()) {
      type = p->second;
    }
    for (auto k : {std::make_pair("zone", "zone_id"),
		   std::make_pair("host", "hostname")}) {
      auto p = d.second.metadata.find(k.second);
      if (p != d.second.metadata.end()) {
	groupings[k.first].insert(p->second);
      }
    }
  }

  std::ostringstream ss;
  ss << num << " " << type << (num > 1 ? "s" : "") << " active";
  if (groupings.size()) {
    ss << " (";
    for (auto i = groupings.begin(); i != groupings.end(); ++i) {
      if (i != groupings.begin()) {
	ss << ", ";
      }
      ss << i->second.size() << " " << i->first << (i->second.size() ? "s" : "");
    }
    ss << ")";
  }

  return ss.str();
}

// 任一实例报告了任务条目即可满足判断。
bool ServiceMap::Service::has_running_tasks() const
{
  // 即便状态文本为闲置，非空任务表也会返回真。
  return std::any_of(daemons.begin(), daemons.end(), [](auto& daemon) {
    return !daemon.second.task_status.empty();
  });
}

std::string ServiceMap::Service::get_task_summary(const std::string_view task_prefix) const
{
  // contruct a map similar to:
  //     {"service1 status" -> {"service1.0" -> "running"}}
  //     {"service2 status" -> {"service2.0" -> "idle"},
  //                           {"service2.1" -> "running"}}
  std::map<std::string, std::map<std::string, std::string>> by_task;
  for (const auto& [service_id, daemon] : daemons) {
    for (const auto& [task_name, status] : daemon.task_status) {
      by_task[task_name].emplace(fmt::format("{}.{}", task_prefix, service_id),
				 status);
    }
  }
  std::stringstream ss;
  for (const auto &[task_name, status_by_service] : by_task) {
    ss << "\n    " << task_name << ":";
    for (auto& [service, status] : status_by_service) {
      ss << "\n        " << service << ": " << status;
    }
  }
  return ss.str();
}

// 在输出表原有计数上累加各属性值对应的实例数。
void ServiceMap::Service::count_metadata(const std::string& field,
					std::map<std::string,int> *out) const
{
  // 每个实例贡献一次，缺失属性的实例也参与统计。
  for (auto& p : daemons) {
    auto q = p.second.metadata.find(field);
    // 缺少指定字段时归入统一的未知类别。
    if (q == p.second.metadata.end()) {
      (*out)["unknown"]++;
    } else {
      // 字段存在时按原值归类，空字符串也有自己的计数。
      (*out)[q->second]++;
    }
  }
}

// 编码同一类型下的全部实例及显式摘要。
void ServiceMap::Service::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  // 将特性传给内层记录，让实例地址采用匹配的格式。
  encode(daemons, bl, features);
  // 保留源摘要，空字符串也按原值传输。
  encode(summary, bl);
  ENCODE_FINISH(bl);
}

// 读取单个服务记录，内层实例各自判断版本。
void ServiceMap::Service::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  // 先恢复按名称索引的实例，再读取紧随其后的摘要。
  decode(daemons, p);
  decode(summary, p);
  DECODE_FINISH(p);
}

void ServiceMap::Service::dump(Formatter *f) const
{
  f->open_object_section("daemons");
  f->dump_string("summary", summary);
  for (auto& p : daemons) {
    f->dump_object(p.first.c_str(), p.second);
  }
  f->close_section();
}

auto ServiceMap::Service::generate_test_instances() -> std::list<Service>
{
  std::list<Service> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().daemons["one"].gid = 1;
  ls.back().daemons["two"].gid = 2;
  return ls;
}

// ServiceMap

// 将当前整张服务图写入报告，版本递增由发送方另行处理。
void ServiceMap::encode(bufferlist& bl, uint64_t features) const
{
  ENCODE_START(1, 1, bl);
  // 先写本次快照的版本和修改时间。
  encode(epoch, bl);
  encode(modified, bl);
  // 将协议特性逐层传给服务和实例。
  encode(services, bl, features);
  ENCODE_FINISH(bl);
}

// 从快照恢复完整服务图，本层不比较新旧版本。
void ServiceMap::decode(bufferlist::const_iterator& p)
{
  DECODE_START(1, p);
  // 先取图的版本和修改时间，再按服务类型还原嵌套记录。
  decode(epoch, p);
  decode(modified, p);
  decode(services, p);
  DECODE_FINISH(p);
}

void ServiceMap::dump(Formatter *f) const
{
  f->dump_unsigned("epoch", epoch);
  f->dump_stream("modified") << modified;
  f->open_object_section("services");
  for (auto& p : services) {
    f->dump_object(p.first.c_str(), p.second);
  }
  f->close_section();
}

std::list<ServiceMap> ServiceMap::generate_test_instances()
{
  std::list<ServiceMap> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().epoch = 123;
  ls.back().services["rgw"].daemons["one"].gid = 123;
  ls.back().services["rgw"].daemons["two"].gid = 344;
  ls.back().services["iscsi"].daemons["foo"].gid = 3222;
  return ls;
}
