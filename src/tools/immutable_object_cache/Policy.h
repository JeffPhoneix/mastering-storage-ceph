// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_POLICY_H
#define CEPH_CACHE_POLICY_H

#include <list>
#include <string>

namespace ceph {
namespace immutable_obj_cache {

// 查询返回值同时表达本次能否使用缓存以及是否应启动填充。
typedef enum {
  // 查无记录或撤销记录，首次获准填充的查询也返回此值。
  OBJ_CACHE_NONE = 0,
  // 已完成本地文件写入，可以返回路径。
  OBJ_CACHE_PROMOTED,
  // 本次绕过缓存，可能已有填充在途，也可能没有可用配额。
  OBJ_CACHE_SKIP,
  // 已从集群确认该对象不存在，可缓存这个否定结果。
  OBJ_CACHE_DNE,
} cache_status_t;

// 策略维护对象状态和淘汰选择，文件操作由存储层完成。
class Policy {
 public:
  // 基类不分配具体缓存条目。
  Policy() {}
  // 允许存储层通过策略指针销毁派生实现。
  virtual ~Policy() {}
  // 查询可能为首次访问分配条目并改变淘汰顺序。
  virtual cache_status_t lookup_object(std::string) = 0;
  // 请求移除指定键的策略记录。
  virtual int evict_entry(std::string) = 0;
  // 提交状态转换，完成填充时传入实际数据字节数。
  virtual void update_status(std::string, cache_status_t,
                             uint64_t size = 0) = 0;
  // 只检查状态，不触发填充或刷新访问顺序。
  virtual cache_status_t get_status(std::string) = 0;
  // 将候选键追加到调用方列表，供存储层逐个删除文件。
  virtual void get_evict_list(std::list<std::string>* obj_list) = 0;
};

}  // namespace immutable_obj_cache
}  // namespace ceph
#endif
