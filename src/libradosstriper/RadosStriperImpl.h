// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2014 Sebastien Ponce <sebastien.ponce@cern.ch>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_LIBRADOSSTRIPER_RADOSSTRIPERIMPL_H
#define CEPH_LIBRADOSSTRIPER_RADOSSTRIPERIMPL_H

#include <string>

#include <boost/intrusive_ptr.hpp>

#include "include/rados/librados.h"
#include "include/rados/librados.hpp"
#include "include/radosstriper/libradosstriper.h"
#include "include/radosstriper/libradosstriper.hpp"
#include "MultiAioCompletionImpl.h"

#include "librados/IoCtxImpl.h"
#include "librados/AioCompletionImpl.h"
#include "common/RefCountedObj.h"
#include "common/ceph_context.h"

namespace libradosstriper {

// 新建时可用 false 接管初始引用，后续副本通过侵入式计数保活。
using MultiAioCompletionImplPtr =
    boost::intrusive_ptr<MultiAioCompletionImpl>;

// 把逻辑对象映射为一组普通对象，零号对象兼作布局、长度和锁的载体。
struct RadosStriperImpl {

  /**
   * exception wrapper around an error code
   */
  // 内部异常携带整数错误，捕获方可恢复原返回码。
  struct ErrorCode {
    // 原样保存传入的错误值，不转换符号。
    ErrorCode(int error) : m_code(error) {};
    // 删除路径捕获异常后向上返回此值。
    int m_code;
  };

  /*
   * Constructor
   * @param cluster_name name of the cluster, can be NULL
   * @param client_name has 2 meanings depending on cluster_name
   *          - if cluster_name is null : this is the client id
   *          - else : this is the full client name in format type.id
   */
  // 从已有池上下文构造，创建接口负责取得第一份实现引用。
  RadosStriperImpl(librados::IoCtx& ioctx, librados::IoCtxImpl *ioctx_impl);
  /// Destructor
  // 最后一份引用释放时随成员一起销毁集群和池句柄。
  ~RadosStriperImpl() {};

  // configuration
  // 设置新对象的条带单元字节数，要求非零且按最小单元对齐。
  int setObjectLayoutStripeUnit(unsigned int stripe_unit);
  // 指定每组轮转的对象数，零无法参与偏移映射。
  int setObjectLayoutStripeCount(unsigned int stripe_count);
  // 设置单对象容量，必须能容纳整数个当前条带单元。
  int setObjectLayoutObjectSize(unsigned int object_size);

  // xattrs
  // 按名读取零号对象的属性，成功时返回值长度。
  int getxattr(const object_t& soid, const char *name, bufferlist& bl);
  // 把属性值写在零号对象，其他分片不保存副本。
  int setxattr(const object_t& soid, const char *name, bufferlist& bl);
  // 枚举用户属性时剔除布局、逻辑长度和条带锁条目。
  int getxattrs(const object_t& soid, std::map<std::string, bufferlist>& attrset);
  // 按名删除头对象上的一个属性。
  int rmxattr(const object_t& soid, const char *name);

  // io
  // 从逻辑字节偏移写入指定长度，正常路径等待分片和解锁。
  int write(const std::string& soid, const bufferlist& bl, size_t len, uint64_t off);
  // 以打开时取得的旧长度为追加起点。
  int append(const std::string& soid, const bufferlist& bl, size_t len);
  // 先截到零，再从头写入整个缓冲链，两个操作之间可插入其他请求。
  int write_full(const std::string& soid, const bufferlist& bl);
  // 按逻辑末尾裁剪读取范围，成功时返回包含空洞的字节数。
  int read(const std::string& soid, bufferlist* pbl, size_t len, uint64_t off);

  // asynchronous io
  // 同步准备头对象后提交子写，最终结果经用户完成对象传回。
  int aio_write(const std::string& soid, librados::AioCompletionImpl *c,
		const bufferlist& bl, size_t len, uint64_t off);
  // 先取得追加偏移，再共用按布局拆分的异步写路径。
  int aio_append(const std::string& soid, librados::AioCompletionImpl *c,
		 const bufferlist& bl, size_t len);
  // 同步截断失败时直接返回，成功后才提交异步覆盖写。
  int aio_write_full(const std::string& soid, librados::AioCompletionImpl *c,
		     const bufferlist& bl);
  // 目标缓冲链需预留可切片空间并保持到读完成。
  int aio_read(const std::string& soid, librados::AioCompletionImpl *c,
	       bufferlist* pbl, size_t len, uint64_t off);
  // 借用调用者的字符数组，完成对象负责保存缓冲链描述。
  int aio_read(const std::string& soid, librados::AioCompletionImpl *c,
	       char* buf, size_t len, uint64_t off);
  // 先等待池内写，再等实现引用数降到一份以内。
  int aio_flush();

  // stat, deletion and truncation
  // 用头对象时间和逻辑长度属性合成秒级状态。
  int stat(const std::string& soid, uint64_t *psize, time_t *pmtime);
  // 保留纳秒精度，长度仍取自条带元数据。
  int stat2(const std::string& soid, uint64_t *psize, struct timespec *pts);
  // 按时间类型约束可传入的底层异步查询函数。
  template<class TimeType>
  struct StatFunction {
    // 成员函数的大小输出用于接收头对象自身的字节数。
    typedef int (librados::IoCtxImpl::*Type) (const object_t& oid,
					      librados::AioCompletionImpl *c,
					      uint64_t *psize, TimeType *pmtime);
  };
  // 并行查询时间和长度，两个回调都交账后报告状态。
  template<class TimeType>
  int aio_generic_stat(const std::string& soid, librados::AioCompletionImpl *c,
		       uint64_t *psize, TimeType *pmtime,
		       typename StatFunction<TimeType>::Type statFunction);
  // 选用输出秒数的底层成员函数。
  int aio_stat(const std::string& soid, librados::AioCompletionImpl *c,
	       uint64_t *psize, time_t *pmtime);
  // 选用输出秒和纳秒的底层成员函数。
  int aio_stat2(const std::string& soid, librados::AioCompletionImpl *c,
		uint64_t *psize, struct timespec *pts);
  // 同步等待尾部删除和最终头对象删除的结果。
  int remove(const std::string& soid, int flags=0);
  // 在头对象独占锁内按新旧字节数选择缩短或稀疏扩展。
  int trunc(const std::string& soid, uint64_t size);

  // asynchronous remove. Note that the removal is not 100% parallelized :
  // the removal of the first rados object of the striped object will be
  // done via a syncrhonous call after the completion of all other removals.
  // These are done asynchrounously and in parallel
  // 先取得独占锁，尾部删除成功后由汇总回调同步删除头对象。
  int aio_remove(const std::string& soid, librados::AioCompletionImpl *c, int flags=0);

  // reference counting
  // 包装句柄和异步上下文都通过同一把锁增加实现引用。
  void get() {
    std::lock_guard l{lock};
    m_refCnt ++ ;
  }
  // 归还一份引用，并通知可能正在等待的刷新线程。
  void put() {
    bool deleteme = false;
    // 在锁内决定销毁责任，和其他持有者的增减互斥。
    lock.lock();
    m_refCnt --;
    // 仅最后一份引用消失时安排销毁。
    if (m_refCnt == 0)
      deleteme = true;
    // 从两份降到一份也可能满足刷新条件，因此每次都唤醒。
    cond.notify_all();
    // 先解锁再删除，避免析构仍持有的互斥量。
    lock.unlock();
    if (deleteme)
      delete this;
  }

  // objectid manipulation
  // 用十六位十六进制序号构造底层名称，零号为头对象。
  std::string getObjectId(const object_t& soid, long long unsigned objectno);

  // opening and closing of striped objects
  // 打开后读取元数据失败时按原凭据同步解锁。
  void unlockObject(const std::string& soid,
		    const std::string& lockCookie);
  // 把读写收尾交给独立的异步解锁完成对象。
  void aio_unlockObject(const std::string& soid,
                        const std::string& lockCookie,
                        librados::AioCompletion *c);

  // internal versions of IO method
  // 已持共享锁时发起分片写，等待两路汇总回调及解锁完成。
  int write_in_open_object(const std::string& soid,
			   const ceph_file_layout& layout,
			   const std::string& lockCookie,
			   const bufferlist& bl,
			   size_t len,
			   uint64_t off);
  // 绑定用户完成对象和锁凭据，提交后由回调接手。
  int aio_write_in_open_object(const std::string& soid,
			       librados::AioCompletionImpl *c,
			       const ceph_file_layout& layout,
			       const std::string& lockCookie,
			       const bufferlist& bl,
			       size_t len,
			       uint64_t off);
  // 将逻辑区间映射到对象内区间，逐项登记并在末尾结束登记。
  int internal_aio_write(const std::string& soid,
			 MultiAioCompletionImplPtr c,
			 const bufferlist& bl,
			 size_t len,
			 uint64_t off,
			 const ceph_file_layout& layout);

  // 从属性表解析十进制布局值，区分缺键和格式错误。
  int extract_uint32_attr(std::map<std::string, bufferlist> &attrs,
			  const std::string& key,
			  ceph_le32 *value);

  // 解析逻辑长度属性，单位为字节。
  int extract_sizet_attr(std::map<std::string, bufferlist> &attrs,
			 const std::string& key,
			 size_t *value);

  // 接收已拼好序号的头对象名，一次取回布局和长度所需属性。
  int internal_get_layout_and_size(const std::string& oid,
				   ceph_file_layout *layout,
				   uint64_t *size);

  // 估算对象数后逆序提交非零号对象删除，头对象留给回调。
  int internal_aio_remove(const std::string& soid,
			  MultiAioCompletionImplPtr multi_completion,
			  int flags=0);

  /**
   * opens an existing striped object and takes a shared lock on it
   * @return 0 if everything is ok and the lock was taken. -errcode otherwise
   * In particulae, if the striped object does not exists, -ENOENT is returned
   * In case the return code in not 0, no lock is taken
   */
  // 成功时带回布局、逻辑长度和仍需释放的共享锁凭据。
  int openStripedObjectForRead(const std::string& soid,
			       ceph_file_layout *layout,
			       uint64_t *size,
			       std::string *lockCookie);

  /**
   * opens an existing striped object, takes a shared lock on it
   * and sets its size to the size it will have after the write.
   * In case the striped object does not exists, it will create it by
   * calling createOrOpenStripedObject.
   * @param layout this is filled with the layout of the file
   * @param size new size of the file (together with isFileSizeAbsolute)
   * In case of success, this is filled with the size of the file before the opening
   * @param isFileSizeAbsolute if false, this means that the given size should
   * be added to the current file size (append mode)
   * @return 0 if everything is ok and the lock was taken. -errcode otherwise
   * In case the return code in not 0, no lock is taken
   */
  // 绝对模式传入写入末端，相对模式传入增量，已有对象回填旧长度。
  int openStripedObjectForWrite(const std::string& soid,
				ceph_file_layout *layout,
				uint64_t *size,
				std::string *lockCookie,
				bool isFileSizeAbsolute);
  /**
   * creates an empty striped object with the given size and opens it calling
   * openStripedObjectForWrite, which implies taking a shared lock on it
   * Also deals with the cases where the object was created in the mean time
   * @param isFileSizeAbsolute if false, this means that the given size should
   * be added to the current file size (append mode). This of course only makes
   * sense in case the striped object already exists
   * @return 0 if everything is ok and the lock was taken. -errcode otherwise
   * In case the return code in not 0, no lock is taken
   */
  // 独占创建并初始化头属性，遇到已存在则按现有布局重新打开。
  int createAndOpenStripedObject(const std::string& soid,
				 ceph_file_layout *layout,
				 uint64_t size,
				 std::string *lockCookie,
				 bool isFileSizeAbsolute);

  /**
   * truncates an object synchronously. Should only be called with size < original_size
   */
  // 缩短时等待异步删除及更新长度的回调，外层负责解锁。
  int truncate(const std::string& soid,
	       uint64_t original_size,
	       uint64_t size,
	       ceph_file_layout &layout);

  /**
   * truncates an object asynchronously. Should only be called with size < original_size
   * note that the method is not 100% asynchronous, only the removal of rados objects
   * is, the (potential) truncation of the rados object residing just at the truncation
   * point is synchronous for lack of asynchronous truncation in the rados layer
   */
  // 整组尾部可异步删除，边界组逐对象决定截短还是删除。
  int aio_truncate(const std::string& soid,
		   MultiAioCompletionImplPtr c,
		   uint64_t original_size,
		   uint64_t size,
		   ceph_file_layout &layout);

  /**
   * grows an object (adding 0s). Should only be called with size > original_size
   */
  // 扩展只修改逻辑字节数，空洞由后续读取补零。
  int grow(const std::string& soid,
	   uint64_t original_size,
	   uint64_t size,
	   ceph_file_layout &layout);

  /**
   * creates a unique identifier
   */
  // 每次获取对象锁前生成区分持有者的随机字符串。
  static std::string getUUID();

  // 从关联集群取得分片映射和回调上下文使用的运行环境。
  CephContext *cct() {
    return (CephContext*)m_radosCluster.cct();
  }

  // reference counting
  // 刷新线程在此等引用减少，释放方每次递减都通知。
  std::condition_variable cond;
  // 计数包括外部句柄副本和内部上下文，不能直接当作在途请求数。
  int m_refCnt;
  // 本地互斥量只协调引用和等待，与头对象上的分布式锁分开。
  std::mutex lock;


  // Context
  // 从池句柄关联到原集群，为异步上下文提供环境。
  librados::Rados m_radosCluster;
  // 保留池句柄副本，所有底层对象读写都使用同一池上下文。
  librados::IoCtx m_ioCtx;
  // 同一上下文的实现指针，供底层查询和完成通知使用。
  librados::IoCtxImpl *m_ioCtxImpl;

  // Default layout
  // 创建头对象时写入这份默认布局，已有对象读写从头属性恢复布局。
  ceph_file_layout m_layout;
};
}
#endif
