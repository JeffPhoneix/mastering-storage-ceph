// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <vector>
#include <string>

#include "osd/OSDMap.h"

#include "messages/MOSDOp.h"

// 汇总复合请求的访问需求，供 PG 鉴权、选择锁模式和分派操作。
class OpInfo {
public:
  // 每次对象类调用保留一条记录，鉴权时逐条匹配授权范围。
  struct ClassInfo {
    // 接管解出的名称，并固定方法声明的权限和类的许可状态。
    ClassInfo(std::string&& class_name, std::string&& method_name,
              bool read, bool write, bool allowed) :
      class_name(std::move(class_name)), method_name(std::move(method_name)),
      read(read), write(write), allowed(allowed)
    {}
    // 类名用于匹配针对特定对象类的授权。
    const std::string class_name;
    // 授权限定到方法时还须匹配此名。
    const std::string method_name;
    // 前两位描述方法读写需求，末位决定能否用通用类权限授权。
    const bool read, write, allowed;
  };

private:
  // 各子操作需求按位累积，零表示尚无可查询的分类。
  uint64_t rmw_flags = 0;
  // 按出现顺序保存调用，不能用整个请求的读写位代替逐项鉴权。
  std::vector<ClassInfo> classes;

  // 追加标志时保留先前子操作已提出的要求。
  void set_rmw_flags(int flags);

  // 同一类的不同方法可能要求不同权限，分别登记。
  void add_class(std::string&& class_name, std::string&& method_name,
                 bool read, bool write, bool allowed) {
    classes.emplace_back(std::move(class_name), std::move(method_name),
                          read, write, allowed);
  }

public:

  // 只重置分类位，先前登记的类调用仍在容器中。
  void clear() {
    rmw_flags = 0;
  }

  // 允许调用者直接检查尚未分类的零值。
  uint64_t get_flags() const {
    return rmw_flags;
  }

  // 分类后检查掩码中是否有任一位命中。
  bool check_rmw(int flag) const ;
  // 普通读和对象类读都参与读锁决策。
  bool may_read() const;
  // 指示是否按可能读取对象元数据缓存以外的信息处理。
  bool may_read_data() const;
  // 纠删码池的对象类读还需单独参与独占锁判断。
  bool may_read_data_for_ec() const;
  // 普通写或类写都会进入主 PG 的写请求判断。
  bool may_write() const;
  // 缓存操作也参与有序执行和重复请求检查。
  bool may_cache() const;
  // 查询是否显式要求与写操作排序。
  bool rwordered_forced() const;
  // 汇总强制排序、写和缓存三种排序来源。
  bool rwordered() const;
  // 识别须走 PG 级分派的子操作。
  bool includes_pg_op() const;
  // 普通读权限单独核验，类方法另查调用列表。
  bool need_read_cap() const;
  // 普通写权限与对象类写权限分别判断。
  bool need_write_cap() const;
  // 查询是否要求把对象提升到缓存层。
  bool need_promote() const;
  // 查询是否可跳过常规缓存处理。
  bool need_skip_handle_cache() const;
  // 查询代理路径是否可以省略提升步骤。
  bool need_skip_promote() const;
  // 判断请求是否允许返回各子操作的结果向量。
  bool allows_returnvec() const;
  // 指示纠删码读能否走本地分片路径。
  bool ec_direct_read() const;
  // 指示纠删码读是否使用同步后端接口。
  bool ec_sync_read() const;
  // 标出副本不能独立处理的请求。
  bool is_primary_only() const;

  // 登记普通读权限需求，包括只读元数据的操作。
  void set_read();
  // 登记会按普通写鉴权的修改操作。
  void set_write();
  // 记录缓存操作的排序需求。
  void set_cache();
  // 登记类读，并按目标池类型补充纠删码读标志。
  void set_class_read(bool is_erasure);
  // 类写参与写排序，具体授权交给方法列表。
  void set_class_write();
  // 标出包含 PG 级操作的复合请求。
  void set_pg_op();
  // 要求缓存层取得对象后再处理。
  void set_promote();
  // 为可直接处理的请求标记缓存处理例外。
  void set_skip_handle_cache();
  // 为可代理的访问保留跳过提升的提示。
  void set_skip_promote();
  // 允许无写入的请求也排在先前写之后。
  void set_force_rwordered();
  // 记录客户端对逐项结果的请求。
  void set_returnvec();
  // 将读数据需求纳入有序请求的锁选择。
  void set_read_data();
  // 为满足本地读取条件的纠删码请求选择直读路径。
  void set_ec_direct_read();
  // 为支持同步读的纠删码请求选择同步路径。
  void set_ec_sync_read();
  // 将依赖主 PG 状态的请求限制在主分片。
  void set_primary_only();

  // 从消息提取排序和返回要求，再按实际操作分类，失败返回负错误码。
  int set_from_op(
    const MOSDOp *m,
    const OSDMap &osdmap);
  // 在现有标志上累加各子操作需求，按目标 PG 查询池属性。
  int set_from_op(
    const std::vector<OSDOp> &ops,
    const pg_t &pg,
    const OSDMap &osdmap);

  // 返回鉴权所需的调用列表副本。
  std::vector<ClassInfo> get_classes() const {
    return classes;
  }
};

std::ostream& operator<<(std::ostream& out, const OpInfo::ClassInfo& i);
