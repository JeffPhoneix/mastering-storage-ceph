// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_AUTHSERVICEHANDLER_H
#define CEPH_AUTHSERVICEHANDLER_H

#include <stddef.h>              // for NULL
#include <stdint.h>              // for uint64_t
#include "common/entity_name.h"  // for EntityName
#include "include/common_fwd.h"
#include "include/buffer_fwd.h"  // for ceph::buffer::list

class KeyServer;
struct AuthCapsInfo;

// 记录监视器如何取得并确认本次连接的全局实例编号。
enum class global_id_status_t {
  // 尚未进入编号确认流程。
  NONE,
  // fresh client (global_id == 0); waiting for CephXAuthenticate
  // 已分配新编号，等待客户端回应挑战。
  NEW_PENDING,
  // connected client; new enough to correctly reclaim global_id
  // 新连接已表明支持后续按协议取回编号。
  NEW_OK,
  // connected client; unknown whether it can reclaim global_id correctly
  // 此次新连接尚未展示能否正确取回编号。
  NEW_NOT_EXPOSED,
  // reconnecting client (global_id != 0); waiting for CephXAuthenticate
  // 客户端声明沿用旧编号，仍待核对先前的票据。
  RECLAIM_PENDING,
  // reconnected client; correctly reclaimed global_id
  // 重连已证明对旧编号的持有关系。
  RECLAIM_OK,
  // reconnected client; did not properly prove prior global_id ownership
  // 兼容路径接受了未充分证明旧编号归属的重连。
  RECLAIM_INSECURE
};

std::ostream& operator<<(std::ostream& os,
			 global_id_status_t global_id_status);

// 监视器为每个认证会话保留独立处理器，续包沿用首包绑定的身份。
struct AuthServiceHandler {
protected:
  // 借用监视器上下文读取协议配置。
  CephContext *cct;
  // 首轮声明的实体名，在认证完成前仍待核实。
  EntityName entity_name;
  // 监视器为本轮选定的新编号或待取回的旧编号。
  uint64_t global_id = 0;
  // 单独跟踪编号的确认进度，编号非零不代表验证完成。
  global_id_status_t global_id_status = global_id_status_t::NONE;

public:
  // 构造阶段仅保存上下文，首包到来后再绑定身份。
  explicit AuthServiceHandler(CephContext *cct_) : cct(cct_) {}

  // 会话释放时一并销毁协议私有的挑战状态。
  virtual ~AuthServiceHandler() { }

  // 每个处理器只启动一次，布尔值为真表示监视器刚分配了编号。
  int start_session(const EntityName& entity_name,
		    uint64_t global_id,
		    bool is_new_global_id,
		    ceph::buffer::list *result,
		    AuthCapsInfo *caps);
  // 消费续包并按需输出密钥，返回一后监视器还要接纳会话权限。
  virtual int handle_request(ceph::buffer::list::const_iterator& indata,
			     size_t connection_secret_required_length,
			     ceph::buffer::list *result,
			     AuthCapsInfo *caps,
			     CryptoKey *session_key,
			     std::string *connection_secret) = 0;

  // 供监视器把处理器记录的实体名同步至会话。
  const EntityName& get_entity_name() { return entity_name; }
  // 取本轮绑定的实例编号，供后续消息关联。
  uint64_t get_global_id() { return global_id; }
  // 取编号核验结果，区分首次连接和重连。
  global_id_status_t get_global_id_status() { return global_id_status; }

private:
  // 子类在身份绑定完成后生成首轮回复，零要求继续，一表示完成。
  virtual int do_start_session(bool is_new_global_id,
			       ceph::buffer::list *result,
			       AuthCapsInfo *caps) = 0;
};

// 返回由监视器会话接管的新处理器，方法无实现时返回空指针。
extern AuthServiceHandler *get_auth_service_handler(int type, CephContext *cct, KeyServer *ks);

#endif
