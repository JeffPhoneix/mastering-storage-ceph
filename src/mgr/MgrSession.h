// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MGR_MGRSESSION_H
#define CEPH_MGR_MGRSESSION_H

#include "common/RefCountedObj.h"
#include "common/entity_name.h"
#include "msg/msg_types.h"
#include "MgrCap.h"


/**
 * Session state associated with the Connection.
 */
// 快速认证时将会话挂到连接，模块任务也可持有它。
struct MgrSession : public RefCountedObject {
  // 默认零，DaemonServer 快速认证路径未在此填入全局编号。
  uint64_t global_id = 0;
  // 保存认证得到的实体名，接纳 OSD 时从中提取编号。
  EntityName entity_name;
  // 认证时记录地址，处理命令时若实例名为空再从消息补齐。
  entity_inst_t inst;

  // 接纳 OSD 连接后用于索引连接集合，断连时按同一编号移除。
  int osd_id = -1;  ///< osd id (if an osd)

  // 接受完全授权或解析对端能力串，解码或解析失败会拒绝认证。
  MgrCap caps;

  // 按路径排序维护该连接声明的计数器，决定紧凑上报数据的解码顺序。
  std::set<std::string> declared_types;

  // 权限检查借用会话内的地址，引用寿命受会话限制。
  const entity_addr_t& get_peer_addr() const {
    return inst.addr;
  }

private:
  // 允许引用计数工厂调用私有构造函数。
  FRIEND_MAKE_REF(MgrSession);
  // 将进程上下文交给引用计数基类。
  explicit MgrSession(CephContext *cct) : RefCountedObject(cct) {}
  // 最后一个持有者释放时清理权限和计数器声明。
  ~MgrSession() override = default;
};

// 模块排队时按值捕获此引用，连接关闭后仍可使用会话。
using MgrSessionRef = ceph::ref_t<MgrSession>;


#endif
