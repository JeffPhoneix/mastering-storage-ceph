// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */


#ifndef CEPH_MLOCK_H
#define CEPH_MLOCK_H

#include "mds/locks.h"
#include "mds/SimpleLock.h"
#include "messages/MMDSOp.h"

// 在权威 MDS 与副本之间传递元数据锁状态转换及其应答，具体状态机由 Locker 选择。
class MLock final : public MMDSOp {
private:
  // 第 1 版为各种锁动作共用同一组载荷字段。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

  // 动作区分同步、收锁、回执等步骤，须结合接收端当前锁状态解释。
  int32_t     action = 0;  // action type
  // 记录发出本次动作的 MDS，权威端处理回执时用它消减等待副本集合。
  mds_rank_t  asker = 0;  // who is initiating this request
  // 保留远程锁请求标识，与消息头事务号分开编码。
  metareqid_t reqid;  // for remote lock requests
  
  // 同一 inode 可有多把锁，锁类型决定查找哪个成员及采用哪套状态机。
  __u16      lock_type = 0;  // lock object type
  // 保存锁所属缓存对象的定位信息，接收方据此查找本地对象。
  MDSCacheObjectInfo object_info;  
  
  // 按动作携带受锁保护的状态，单纯请求收锁时可以为空。
  ceph::buffer::list lockdata;  // and possibly some data
  
public:
  // 允许发送方直接把受保护状态编码到消息缓冲区。
  ceph::buffer::list& get_data() { return lockdata; }
  // 接收端只读借用缓冲区，由具体锁解释内容。
  const ceph::buffer::list& get_data() const { return lockdata; }
  // 返回发起该动作的节点编号，供等待集合核对来源。
  int get_asker() const { return asker; }
  // 锁处理器据此选择状态转换分支。
  int get_action() const { return action; }
  // 按值取出随锁消息传递的元数据请求标识。
  metareqid_t get_reqid() const { return reqid; }
  
  // 接收端将锁类型与对象信息一起交给 get_lock。
  int get_lock_type() const { return lock_type; }
  // 缓存对象已被淘汰时，Locker 找不到目标锁便丢弃消息。
  const MDSCacheObjectInfo &get_object_info() const { return object_info; }
  // 允许构造消息的一方补充锁所属对象的定位信息。
  MDSCacheObjectInfo &get_object_info() { return object_info; }

protected:
  // 解码前先建立锁消息，锁类型和动作由载荷提供。
  MLock() : MMDSOp{MSG_MDS_LOCK, HEAD_VERSION, COMPAT_VERSION} {}
  // 只指定动作和发起者时锁类型保持为零，尚未绑定具体锁。
  MLock(int ac, mds_rank_t as) :
    MMDSOp{MSG_MDS_LOCK, HEAD_VERSION, COMPAT_VERSION},
    action(ac), asker(as),
    lock_type(0) { }
  // 从现有锁提取类型和所属对象，适用于不附带状态的动作。
  MLock(SimpleLock *lock, int ac, mds_rank_t as) :
    MMDSOp{MSG_MDS_LOCK, HEAD_VERSION, COMPAT_VERSION},
    action(ac), asker(as),
    lock_type(lock->get_type()) {
    // 用父对象的可传输标识代替只在本进程有效的锁指针。
    lock->get_parent()->set_object_info(object_info);
  }
  // 构造携带锁状态的消息时接管调用方提供的缓冲区。
  MLock(SimpleLock *lock, int ac, mds_rank_t as, ceph::buffer::list& bl) :
    MMDSOp{MSG_MDS_LOCK, HEAD_VERSION, COMPAT_VERSION},
    action(ac), asker(as), lock_type(lock->get_type()) {
    // 先记录状态属于哪个对象，接收端通过该对象选择解码方法。
    lock->get_parent()->set_object_info(object_info);
    // 移动已有状态数据，调用方不能依赖原缓冲区仍保留这份内容。
    lockdata = std::move(bl);
  }
  ~MLock() final {}
  
public:
  std::string_view get_type_name() const override { return "ILock"; }
  void print(std::ostream& out) const override {
    out << "lock(a=" << SimpleLock::get_lock_action_name(action)
	<< " " << SimpleLock::get_lock_type_name(lock_type)
	<< " " << object_info
	<< ")";
  }
  
  // 需要关联元数据请求时可在编码前设置其标识。
  void set_reqid(metareqid_t ri) { reqid = ri; }
  // 向多个副本发送相同状态时，每条消息都可从同一只读缓冲区赋值。
  void set_data(const ceph::buffer::list& lockdata) {
    this->lockdata = lockdata;
  }
  
  // 先还原动作上下文和锁的定位信息，锁状态字节留给对应处理器。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 线上先读发起者再读动作，与成员声明顺序不同。
    decode(asker, p);
    decode(action, p);
    // 取出请求标识后再读锁类型和所属对象。
    decode(reqid, p);
    decode(lock_type, p);
    decode(object_info, p);
    // 此处只恢复缓冲区，例如简单锁收到同步动作后才解开状态并唤醒读等待者。
    decode(lockdata, p);
  }
  // 按接收端固定读取顺序封装各类锁动作。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 先标识发起者、动作和关联请求。
    encode(asker, payload);
    encode(action, payload);
    encode(reqid, payload);
    // 由锁类型和父对象共同定位目标，最后附上该动作携带的状态。
    encode(lock_type, payload);
    encode(object_info, payload);
    encode(lockdata, payload);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
