// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_LOCK_CLIENT_H
#define CEPH_CLS_LOCK_CLIENT_H

#include <chrono>

#include "include/rados/librados_fwd.hpp"
#include "cls/lock/cls_lock_types.h"

namespace rados {
  namespace cls {
    namespace lock {
      // 向已有写操作追加申请，调用者负责选定对象并提交。
      extern void lock(librados::ObjectWriteOperation *rados_op,
		       const std::string& name, ClsLockType type,
		       const std::string& cookie, const std::string& tag,
		       const std::string& description, const utime_t& duration,
		       uint8_t flags);

      // 追加普通释放，服务端只匹配请求者名下的凭据。
      extern void unlock(librados::ObjectWriteOperation *rados_op,
			 const std::string& name, const std::string& cookie);

      // 返回异步提交状态，提交成功后通过调用方提供的完成对象取得释放结果。
      extern int aio_unlock(librados::IoCtx *ioctx, const std::string& oid,
			    const std::string& name, const std::string& cookie,
			    librados::AioCompletion *completion);

      // 按指定实体和凭据追加强制释放，不负责判断对端是否存活。
      extern void break_lock(librados::ObjectWriteOperation *op,
			     const std::string& name, const std::string& cookie,
			     const entity_name_t& locker);

      // 把查询追加到读操作，回复从操作的整体输出中取得。
      extern void get_lock_info_start(librados::ObjectReadOperation *rados_op, const std::string& name);
      // 可单独接收该子操作的输出和状态，接收位置应保持到操作完成。
      extern void get_lock_info_start(librados::ObjectReadOperation *rados_op, const std::string& name, ceph::bufferlist* obl, int* prval);
      // 从当前位置消费一份回复，持有者、模式和标签输出均可单独省略。
      extern int get_lock_info_finish(ceph::bufferlist::const_iterator *out,
				      std::map<locker_id_t, locker_info_t> *lockers,
				      ClsLockType *type, std::string *tag);

      // 在受保护的子操作前追加持锁检查，断言本身不续约。
      extern void assert_locked(librados::ObjectOperation *rados_op,
                                const std::string& name, ClsLockType type,
                                const std::string& cookie,
                                const std::string& tag);

      // 按原模式、旧凭据和标签追加换键操作，保留原截止时刻。
      extern void set_cookie(librados::ObjectWriteOperation *rados_op,
                             const std::string& name, ClsLockType type,
                             const std::string& cookie, const std::string& tag,
                             const std::string& new_cookie);

// 同步接口直接对指定对象申请、释放或强制释放，返回操作状态。
// allow targets to hide the synchronous IoCtx overloads to force the
// use of async-enabled ObjectOperation overloads
// 枚举同步返回属性对应的锁名，查询同步解码有效持有者、模式和标签。
#ifndef CLS_CLIENT_HIDE_IOCTX
      extern int lock(librados::IoCtx *ioctx,
		      const std::string& oid,
		      const std::string& name, ClsLockType type,
		      const std::string& cookie, const std::string& tag,
		      const std::string& description, const utime_t& duration,
		      uint8_t flags);

      extern int unlock(librados::IoCtx *ioctx, const std::string& oid,
			const std::string& name, const std::string& cookie);

      extern int break_lock(librados::IoCtx *ioctx, const std::string& oid,
			    const std::string& name, const std::string& cookie,
			    const entity_name_t& locker);

      extern int list_locks(librados::IoCtx *ioctx, const std::string& oid,
			    std::list<std::string> *locks);
      extern int get_lock_info(librados::IoCtx *ioctx, const std::string& oid,
			       const std::string& name,
			       std::map<locker_id_t, locker_info_t> *lockers,
			       ClsLockType *type, std::string *tag);
#endif // !CLS_CLIENT_HIDE_IOCTX

      // 保存可复用的请求参数，构造和析构都不会改变服务端持锁状态。
      class Lock {
	// 仅指定对象内的锁名，对象由每次提交选择。
	std::string name;
	// 普通操作匹配自己的凭据，强制释放时匹配指定实体的凭据。
	std::string cookie;
	// 申请和断言共用的锁级标签。
	std::string tag;
	// 仅在申请或续约时写入持有者信息。
	std::string description;
	// 发送给服务端的相对租期，默认零表示不自动过期。
	utime_t duration;
	// 保存互斥的续约策略位，默认重复申请会失败。
	uint8_t flags;

      public:

	// 绑定锁名并以普通申请策略开始。
	Lock(const std::string& _n) : name(_n), flags(0) {}

	// 只改变后续组包使用的凭据，修改服务端记录须调用独立的换键接口。
	void set_cookie(const std::string& c) { cookie = c; }
	// 设置后续申请和断言所要求的标签。
	void set_tag(const std::string& t) { tag = t; }
	// 设置下次写入持有者表的说明。
	void set_description(const std::string& desc) { description = desc; }
	// 直接保存以秒和纳秒表示的时长。
	void set_duration(const utime_t& e) { duration = e; }
	// 将时间间隔转换为请求所用的相对时间值。
	void set_duration(const ceph::timespan& d) {
	  // 从零点起算以免把客户端当前时间加进租期。
	  duration = utime_t(ceph::real_clock::zero() + d);
	}

	// 开启后既可首次申请也可更新已有记录。
	void set_may_renew(bool renew) {
	  // 开启允许续约时同步取消强制续约，避免报文包含冲突标志。
	  if (renew) {
	    flags |= LOCK_FLAG_MAY_RENEW;
	    flags &= ~LOCK_FLAG_MUST_RENEW; // if may then not must
	  } else {
	    // 关闭时只清除此位，保留可能已选的强制续约。
	    flags &= ~LOCK_FLAG_MAY_RENEW;
	  }
	}

	// 开启后仅能更新仍存在的持有记录。
	void set_must_renew(bool renew) {
	  // 强制模式排除允许新建的策略。
	  if (renew) {
	    flags |= LOCK_FLAG_MUST_RENEW;
	    flags &= ~LOCK_FLAG_MAY_RENEW; // if must then not may
	  } else {
	    // 关闭强制续约不自动启用其他模式。
	    flags &= ~LOCK_FLAG_MUST_RENEW;
	  }
	}

        // 追加共享持有断言，要求当前凭据仍在共享表中。
        void assert_locked_shared(librados::ObjectOperation *rados_op);
        // 追加普通独占断言，临时独占不能满足此条件。
        void assert_locked_exclusive(librados::ObjectOperation *rados_op);
        // 追加临时独占断言，不触发过期对象删除。
        void assert_locked_exclusive_ephemeral(librados::ObjectOperation *rados_op);

	/* ObjectWriteOperation */
	// 追加共享申请，可与相同标签的共享持有者并存。
	void lock_shared(librados::ObjectWriteOperation *ioctx);
	// 追加普通独占申请，其他有效持有者会阻止获取。
	void lock_exclusive(librados::ObjectWriteOperation *ioctx);

	// Be careful when using an exclusive ephemeral lock; it is
	// intended strictly for cases when a lock object exists
	// solely for a lock in a given process and the object is no
	// longer needed when the lock is unlocked or expired, as the
	// cls back-end will make an effort to delete it.
	// 只对允许整体删除的专用对象追加临时独占申请。
	void lock_exclusive_ephemeral(librados::ObjectWriteOperation *ioctx);
	// 追加按当前凭据释放自身记录的操作。
	void unlock(librados::ObjectWriteOperation *ioctx);
	// 追加对指定客户端的强制释放，使用本实例保存的凭据。
	void break_lock(librados::ObjectWriteOperation *ioctx,
			const entity_name_t& locker);

// 同步重载直接提交三种申请、普通释放或强制释放，返回指定对象的执行结果。
#ifndef CLS_CLIENT_HIDE_IOCTX
	/* IoCtx */
	int lock_shared(librados::IoCtx *ioctx, const std::string& oid);
	int lock_exclusive(librados::IoCtx *ioctx, const std::string& oid);

	// NB: see above comment on exclusive ephemeral locks
	int lock_exclusive_ephemeral(librados::IoCtx *ioctx,
				     const std::string& oid);
	int unlock(librados::IoCtx *ioctx, const std::string& oid);
	int break_lock(librados::IoCtx *ioctx, const std::string& oid,
		       const entity_name_t& locker);
#endif // !CLS_CLIENT_HIDE_IOCTX
      };

    } // namespace lock
  }  // namespace cls
} // namespace rados

#endif
