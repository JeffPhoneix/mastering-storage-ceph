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

#include "include/types.h"
#include "msg/msg_types.h"
#include "include/rados/librados.hpp"
#include "include/utime.h"

#include "cls/lock/cls_lock_ops.h"
#include "cls/lock/cls_lock_client.h"

using std::map;

using namespace librados;


namespace rados {
  namespace cls {
    namespace lock {

      // 将一次申请或续约封装为可与其他写入组合的对象类调用。
      void lock(ObjectWriteOperation *rados_op,
                const std::string& name, ClsLockType type,
                const std::string& cookie, const std::string& tag,
                const std::string& description,
                const utime_t& duration, uint8_t flags)
      {
        cls_lock_lock_op op;
        // 锁名和模式确定要申请的对象内锁，目标对象留到提交时指定。
        op.name = name;
        op.type = type;
        // 凭据区分同一实体的记录，标签约束所有并存的持有者。
        op.cookie = cookie;
        op.tag = tag;
        // 说明随记录保存，租期与策略位决定创建或续约行为。
        op.description = description;
        op.duration = duration;
        op.flags = flags;
        bufferlist in;
        // 按锁协议编码参数，来源实体由服务端取得。
        encode(op, in);
        // 仅追加调用，此时尚未向 OSD 提交。
        rados_op->exec(method::lock, in);
      }

      // 同步申请在本地构造独立写操作并等待其执行结果。
      int lock(IoCtx *ioctx,
               const std::string& oid,
               const std::string& name, ClsLockType type,
               const std::string& cookie, const std::string& tag,
               const std::string& description, const utime_t& duration,
	       uint8_t flags)
      {
        ObjectWriteOperation op;
        // 复用组合接口，使同步与异步提交使用相同报文。
        lock(&op, name, type, cookie, tag, description, duration, flags);
        // 在指定对象执行申请，直接返回冲突或写入结果。
        return ioctx->operate(oid, &op);
      }

      // 组装仅释放发起者自身记录的子操作。
      void unlock(ObjectWriteOperation *rados_op,
                  const std::string& name, const std::string& cookie)
      {
        cls_lock_unlock_op op;
        // 报文只需锁名与凭据，实体从请求来源补齐。
        op.name = name;
        op.cookie = cookie;
        bufferlist in;
        // 编码普通释放参数，不携带目标客户端。
        encode(op, in);

        // 将释放放到当前写操作的这个位置。
        rados_op->exec(method::unlock, in);
      }

      // 同步释放指定对象上匹配的持有记录。
      int unlock(IoCtx *ioctx, const std::string& oid,
                 const std::string& name, const std::string& cookie)
      {
        ObjectWriteOperation op;
        // 将普通解锁作为唯一子操作。
        unlock(&op, name, cookie);
        // 原样返回执行状态，已过期或已释放可返回 ENOENT。
        return ioctx->operate(oid, &op);
      }

      // 使用调用者提供的完成对象异步提交释放。
      int aio_unlock(IoCtx *ioctx, const std::string& oid,
		     const std::string& name, const std::string& cookie,
		     librados::AioCompletion *completion)
      {
        ObjectWriteOperation op;
        // 异步路径与同步路径使用同一普通解锁报文。
        unlock(&op, name, cookie);
        // 返回值只反映提交状态，提交成功后须从完成对象取得最终结果。
        return ioctx->aio_operate(oid, completion, &op);
      }

      // 为指定持有者构造强制释放子操作。
      void break_lock(ObjectWriteOperation *rados_op,
                      const std::string& name, const std::string& cookie,
                      const entity_name_t& locker)
      {
        cls_lock_break_op op;
        // 锁名选择属性，凭据与目标实体共同确定要移除的项。
        op.name = name;
        op.cookie = cookie;
        op.locker = locker;
        bufferlist in;
        // 编码时按协议将目标实体放在凭据之前。
        encode(op, in);
        // 追加强制释放，是否应当破锁由上层判断。
        rados_op->exec(method::break_lock, in);
      }

      // 同步提交针对指定客户端的强制释放。
      int break_lock(IoCtx *ioctx, const std::string& oid,
                     const std::string& name, const std::string& cookie,
                     const entity_name_t& locker)
      {
        ObjectWriteOperation op;
        // 将目标身份传给组包接口，避免误用请求来源。
        break_lock(&op, name, cookie, locker);
        // 等待服务端删除结果，目标已失效时也可能失败。
        return ioctx->operate(oid, &op);
      }

      // 同步枚举锁属性名，列表中的名称不保证仍有持有者。
      int list_locks(IoCtx *ioctx, const std::string& oid, std::list<std::string> *locks)
      {
        bufferlist in, out;
        // 使用空输入直接执行枚举，返回数据写入独立缓冲区。
        int r = ioctx->exec(oid, method::list_locks, in, out);
        // 请求失败时保留原错误，不解码输出。
        if (r < 0)
          return r;

        cls_lock_list_locks_reply ret;
        auto iter = std::cbegin(out);
        try {
          // 先把完整名称列表解到局部回复。
          decode(ret, iter);
        } catch (ceph::buffer::error& err) {
	  // 报文损坏时返回 EBADMSG，调用方列表保持原值。
	  return -EBADMSG;
        }

        // 成功后整体替换调用方提供的列表。
        *locks = ret.locks;

        return 0;
      }

      // 追加查询，结果随整个读操作的输出返回。
      void get_lock_info_start(ObjectReadOperation *rados_op,
			       const std::string& name)
      {
        bufferlist in;
        cls_lock_get_info_op op;
        // 只传锁名，服务端负责过滤过期项。
        op.name = name;
        encode(op, in);
        // 不绑定独立输出，后续从整体回复的相应位置解码。
        rados_op->exec(method::get_info, in);
      }
      // 为复合读取中的单个查询指定结果接收位置。
      void get_lock_info_start(ObjectReadOperation *rados_op,
			       const std::string& name,
                               ceph::bufferlist* obl,
                               int* prval)
      {
        bufferlist in;
        cls_lock_get_info_op op;
        // 使用与整体输出版本相同的查询格式。
        op.name = name;
        encode(op, in);
        // 将子操作回复和状态分别交给调用方提供的接收位置。
        rados_op->exec(method::get_info, in, obl, prval);
      }

      // 从当前迭代位置解析一份回复，再填充调用者选择的输出。
      int get_lock_info_finish(bufferlist::const_iterator *iter,
			       map<locker_id_t, locker_info_t> *lockers,
			       ClsLockType *type, std::string *tag)
      {
        cls_lock_get_info_reply ret;
        try {
          // 先完整解码并推进迭代器，避免只得到部分字段就改写输出。
          decode(ret, *iter);
        } catch (ceph::buffer::error& err) {
	  // 解码错误转换为消息错误，尚未向调用者复制任何字段。
	  return -EBADMSG;
        }

        // 请求持有者时返回过滤后的全表，空表也覆盖旧结果。
        if (lockers) {
          *lockers = ret.lockers;
        }

        // 可单独读取具体模式，空表时仍可能得到旧模式。
        if (type) {
          *type = ret.lock_type;
        }

        // 仅在提供接收位置时复制共同标签。
        if (tag) {
          *tag = ret.tag;
        }

        return 0;
      }

      // 用一次同步读完成查询组包、执行和结果解析。
      int get_lock_info(IoCtx *ioctx, const std::string& oid, const std::string& name,
                        map<locker_id_t, locker_info_t> *lockers,
                        ClsLockType *type, std::string *tag)
      {
        ObjectReadOperation op;
        // 只有一个子操作，使用整体输出即可。
        get_lock_info_start(&op, name);
	bufferlist out;
        // 等待对象读取完成后才能消费回复。
        int r = ioctx->operate(oid, &op, &out);
	// 操作失败时透传错误，不尝试解析缺失的回复。
	if (r < 0)
	  return r;
	auto it = std::cbegin(out);
	// 从缓冲区起点解出所需字段，并返回解码状态。
	return get_lock_info_finish(&it, lockers, type, tag);
      }

      // 把持锁条件加入复合操作，使服务端在执行到此处时检查。
      void assert_locked(librados::ObjectOperation *rados_op,
                         const std::string& name, ClsLockType type,
                         const std::string& cookie, const std::string& tag)
      {
        cls_lock_assert_op op;
        // 同时约束锁名和确切模式，不能只检查是否独占。
        op.name = name;
        op.type = type;
        // 凭据用于匹配请求者，标签用于匹配锁级约定。
        op.cookie = cookie;
        op.tag = tag;
        bufferlist in;
        // 编码检查条件，不发送续约时长。
        encode(op, in);
        // 断言通过状态码报告结果，无须接收数据。
        rados_op->exec(method::assert_locked, in);
      }

      // 追加一次带原持锁条件的凭据变更。
      void set_cookie(librados::ObjectWriteOperation *rados_op,
                      const std::string& name, ClsLockType type,
                      const std::string& cookie, const std::string& tag,
                      const std::string& new_cookie)
      {
        cls_lock_set_cookie_op op;
        // 以原锁名、模式、凭据和标签限定更新目标。
        op.name = name;
        op.type = type;
        op.cookie = cookie;
        op.tag = tag;
        // 新凭据单独传递，不能覆盖用于查找的旧值。
        op.new_cookie = new_cookie;
        bufferlist in;
        // 将旧条件和新键编码在同一个请求中。
        encode(op, in);
        // 服务端校验并替换键，调用方仍需提交写操作。
        rados_op->exec(method::set_cookie, in);
      }

      // 检查本实例是否仍是指定共享锁的持有者之一。
      void Lock::assert_locked_shared(ObjectOperation *op)
      {
        // 用保存的凭据和标签追加共享模式检查。
        assert_locked(op, name, ClsLockType::SHARED, cookie, tag);
      }

      // 检查当前身份持有的是普通独占锁。
      void Lock::assert_locked_exclusive(ObjectOperation *op)
      {
        // 指定普通独占，避免临时独占也通过检查。
        assert_locked(op, name, ClsLockType::EXCLUSIVE, cookie, tag);
      }

      // 检查专用对象上的临时独占记录。
      void Lock::assert_locked_exclusive_ephemeral(ObjectOperation *op)
      {
        // 显式发送临时模式，断言不改变生命周期。
        assert_locked(op, name, ClsLockType::EXCLUSIVE_EPHEMERAL, cookie, tag);
      }

      // 将共享申请并入调用方已有的写操作。
      void Lock::lock_shared(ObjectWriteOperation *op)
      {
        // 共享者沿用本实例的标签和独立租期。
        lock(op, name, ClsLockType::SHARED,
             cookie, tag, description, duration, flags);
      }

      // 在指定对象上同步申请共享锁。
      int Lock::lock_shared(IoCtx *ioctx, const std::string& oid)
      {
        // 将保存的续约策略交给同步接口并返回结果。
        return lock(ioctx, oid, name, ClsLockType::SHARED,
                    cookie, tag, description, duration, flags);
      }

      // 追加释放后保留对象的普通独占申请。
      void Lock::lock_exclusive(ObjectWriteOperation *op)
      {
        // 使用普通独占模式封装当前参数，等待外层提交。
        lock(op, name, ClsLockType::EXCLUSIVE,
             cookie, tag, description, duration, flags);
      }

      // 同步取得普通独占申请的执行状态。
      int Lock::lock_exclusive(IoCtx *ioctx, const std::string& oid)
      {
        // 把目标对象与当前实例的锁名分别传给同步接口。
        return lock(ioctx, oid, name, ClsLockType::EXCLUSIVE,
                    cookie, tag, description, duration, flags);
      }

      // 为专用对象追加临时独占申请。
      void Lock::lock_exclusive_ephemeral(ObjectWriteOperation *op)
      {
        // 临时模式决定释放时删除对象，时长仍独立决定是否过期。
        lock(op, name, ClsLockType::EXCLUSIVE_EPHEMERAL,
             cookie, tag, description, duration, flags);
      }

      // 同步申请可随锁一起删除的专用对象上的独占锁。
      int Lock::lock_exclusive_ephemeral(IoCtx *ioctx, const std::string& oid)
      {
        // 将临时类型传给同步申请路径，保留服务端错误码。
        return lock(ioctx, oid, name, ClsLockType::EXCLUSIVE_EPHEMERAL,
                    cookie, tag, description, duration, flags);
      }

      // 把自身释放请求并入已有写操作。
      void Lock::unlock(ObjectWriteOperation *op)
      {
	// 只取锁名和凭据，释放不要求重传标签与模式。
	rados::cls::lock::unlock(op, name, cookie);
      }

      // 同步释放指定对象上自己的持有记录。
      int Lock::unlock(IoCtx *ioctx, const std::string& oid)
      {
        // 由请求来源确定实体，直接返回服务端释放状态。
        return rados::cls::lock::unlock(ioctx, oid, name, cookie);
      }

      // 将针对另一指定实体的释放追加到写操作。
      void Lock::break_lock(ObjectWriteOperation *op, const entity_name_t& locker)
      {
	// 以传入实体搭配实例中保存的目标凭据。
	rados::cls::lock::break_lock(op, name, cookie, locker);
      }

      // 对指定对象同步执行强制释放。
      int Lock::break_lock(IoCtx *ioctx, const std::string& oid, const entity_name_t& locker)
      {
          // 同时传递目标实体和凭据，保留目标不存在等错误。
          return rados::cls::lock::break_lock(ioctx, oid, name, cookie, locker);
      }
    } // namespace lock
  } // namespace cls
} // namespace rados
