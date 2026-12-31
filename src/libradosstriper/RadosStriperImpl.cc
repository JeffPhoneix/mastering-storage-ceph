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

#include <boost/algorithm/string/replace.hpp>

#include "libradosstriper/RadosStriperImpl.h"

#include <errno.h>

#include <sstream>
#include <iomanip>
#include <algorithm>

#include "include/types.h"
#include "include/uuid.h"
#include "include/ceph_fs.h"
#include "common/dout.h"
#include "common/strtol.h"
#include "common/RefCountedObj.h"
#include "osdc/Striper.h"
#include "librados/AioCompletionImpl.h"
#include <cls/lock/cls_lock_client.h>

/*
 * This file contents the actual implementation of the rados striped objects interface.
 *
 * Striped objects are stored in rados in a set of regular rados objects, after their
 * content has been striped using the osdc/Striper interface.
 *
 * The external attributes of the striped object are mapped to the attributes of the
 * first underlying object. This first object has a set of extra external attributes
 * storing the layout of the striped object for future read back. These attributes are :
 *  - striper.layout.object_size : the size of rados objects used.
 *                                 Must be a multiple of striper.layout.stripe_unit
 *  - striper.layout.stripe_unit : the size of a stripe unit
 *  - striper.layout.stripe_count : the number of stripes used
 *  - striper.size : total striped object size
 *
 * In general operations on striped objects are not atomic.
 * However, a certain number of safety guards have been put to make the interface closer
 * to atomicity :
 *  - each data operation takes a shared lock on the first rados object for the
 *    whole time of the operation
 *  - the remove and trunc operations take an exclusive lock on the first rados object
 *    for the whole time of the operation
 * This makes sure that no removal/truncation of a striped object occurs while
 * data operations are happening and vice versa. It thus makes sure that the layout
 * of a striped object does not change during data operation, which is essential for
 * data consistency.
 *
 * Still the writing to a striped object is not atomic. This means in particular that
 * the size of an object may not be in sync with its content at all times.
 * As the size is always guaranteed to be updated first and in an atomic way, and as
 * sparse striped objects are supported (see below), what will typically happen is
 * that a reader that comes too soon after a write will read 0s instead of the actual
 * data.
 *
 * Note that remove handles the pieces of the striped object in reverse order,
 * so that the head object is removed last, making the completion of the deletion atomic.
 *
 * Striped objects can be sparse, typically in case data was written at the end of the
 * striped object only. In such a case, some rados objects constituing the striped object
 * may be missing. Other can be partial (only the beginning will have data)
 * When dealing with such sparse striped files, missing objects are detected and
 * considered as full of 0s. They are however not created until real data is written
 * to them.
 *
 * There are a number of missing features/improvements that could be implemented.
 * Here are some ideas :
 *    - implementation of missing entry points (compared to rados)
 *      In particular : clone_range, sparse_read, exec, aio_flush_async, tmaps, omaps, ...
 *
 */

#define dout_subsys ceph_subsys_rados
#undef dout_prefix
#define dout_prefix *_dout << "libradosstriper: "

/// size of xattr buffer
// 这里定义属性缓冲大小，实际布局解析使用属性表中的变长缓冲链。
#define XATTR_BUFFER_SIZE 32

/// names of the different xattr entries
// 三个布局键分别保存轮转单元字节数、每组对象数和单对象容量。
#define XATTR_LAYOUT_STRIPE_UNIT "striper.layout.stripe_unit"
#define XATTR_LAYOUT_STRIPE_COUNT "striper.layout.stripe_count"
#define XATTR_LAYOUT_OBJECT_SIZE "striper.layout.object_size"
// 逻辑长度单独保存，稀疏对象不能靠各分片大小相加还原。
#define XATTR_SIZE "striper.size"
// 枚举用户属性时用此前缀和锁名拼出需要隐藏的键。
#define LOCK_PREFIX "lock."

/// name of the lock used on objects to ensure layout stability during IO
// 读写共享、删除和截断独占的都是零号对象上的这把锁。
#define RADOS_LOCK_NAME "striper.lock"

/// format of the extension of rados objects created for a given striped object
// 映射函数按此格式追加对象序号，必须与单独生成对象名的规则一致。
#define RADOS_OBJECT_EXTENSION_FORMAT ".%016llx"

/// default object layout
// 默认每组一个对象，单元和对象容量均为四兆字节，写满后切换对象。
static const struct ceph_file_layout default_file_layout = {
  ceph_le32(1<<22),	// fl_stripe_unit
  ceph_le32(1),		// fl_stripe_count
  ceph_le32(1<<22),	// fl_object_size
  ceph_le32(0),		// fl_cas_hash
  ceph_le32(0),		// fl_object_stripe_unit
  ceph_le32(-1),	// fl_unused
  ceph_le32(-1),	// fl_pg_pool
};

using std::map;
using std::pair;
using std::string;
using std::vector;
using libradosstriper::MultiAioCompletionImplPtr;

namespace {

///////////////////////// CompletionData /////////////////////////////

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous operations
 */
// 在提交栈退出后保留逻辑对象、锁凭据和用户完成通知所需的状态。
struct CompletionData : RefCountedObject {
  /// complete method
  // 将操作结果交给可选的用户完成对象。
  void complete(int r);
  /// striper to be used to handle the write completion
  // 构造时增加实现引用，异步收尾仍可使用原池句柄。
  libradosstriper::RadosStriperImpl *m_striper;
  /// striped object concerned by the write operation
  // 保存后续操作所需的名称，状态查询传入的是头对象名。
  std::string m_soid;
  /// shared lock to be released at completion
  // 读写解锁时必须复用原凭据，状态查询传空串。
  std::string m_lockCookie;
  /// completion handler
  // 用户完成适配器持有完成对象引用，同步分片写不安装它。
  librados::IoCtxImpl::C_aio_Complete *m_ack;
protected:
  // 派生上下文复用实现保活和用户通知的初始化。
  CompletionData(libradosstriper::RadosStriperImpl * striper,
		 const std::string& soid,
		 const std::string& lockCookie,
		 librados::AioCompletionImpl *userCompletion = 0);
  // 清理适配器并归还实现引用，基类不自动解锁。
  ~CompletionData() override;

};

// 将调用者栈上的名称和锁凭据复制到异步上下文。
CompletionData::CompletionData
(libradosstriper::RadosStriperImpl* striper,
 const std::string& soid,
 const std::string& lockCookie,
 librados::AioCompletionImpl *userCompletion) :
  RefCountedObject(striper->cct()),
  m_striper(striper), m_soid(soid), m_lockCookie(lockCookie), m_ack(0) {
  // 保留实现直到最后一份上下文引用释放，刷新也会等待该引用。
  m_striper->get();
  // 只有提供用户完成对象时才需要向外转发结果。
  if (userCompletion) {
    // 构造适配器时取得用户完成引用，由其完成函数归还。
    m_ack = new librados::IoCtxImpl::C_aio_Complete(userCompletion);
    // 让底层完成函数能找到投递用户回调的执行队列。
    userCompletion->io = striper->m_ioCtxImpl;
  }
}

// 各派生类清理专用资源后再释放公共状态。
CompletionData::~CompletionData() {
  // 直接调用过适配器的完成函数，适配器本身仍由这里删除。
  if (m_ack) delete m_ack;
  // 引用下降会唤醒等待条带操作收尾的刷新线程。
  m_striper->put();
}

// 把已有结果送入普通异步完成机制，没有适配器时由同步调用方自行取值。
void CompletionData::complete(int r) {
  // 此处会设置完成标志并按需排队回调，回调返回另有等待条件。
  if (m_ack) m_ack->finish(r);
}

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous read operations
 */
// 同时保存分片读结果和解锁所需状态，以便按逻辑顺序重组。
struct ReadCompletionData : CompletionData {
  /// bufferlist containing final result
  // 借用最终输出链，其生命周期需覆盖异步读取。
  bufferlist* m_bl;
  /// extents that will be read
  // 拥有对象区间向量，内部的缓冲区间给出逻辑排列顺序。
  std::vector<ObjectExtent>* m_extents;
  /// intermediate results
  // 每个对象区间对应同下标的一条结果链。
  std::vector<bufferlist>* m_resultbl;
  /// return code of read completion, to be remembered until unlocking happened
  // 保存汇总字节数或负错误码，交给解锁回调使用。
  int m_readRc;
  /// completion object for the unlocking of the striped object at the end of the read
  // 单独持有解锁句柄，避免把分片完成当成解锁完成。
  librados::AioCompletion *m_unlockCompletion;
  /// complete method for when reading is over
  // 按映射重组各对象数据并记录读结果。
  void complete_read(int r);
  /// complete method for when object is unlocked
  // 从解锁回调向用户报告读结果。
  void complete_unlock(int r);

private:
  FRIEND_MAKE_REF(ReadCompletionData);
  // 接管两个向量，输出缓冲链仍归调用方。
  ReadCompletionData(libradosstriper::RadosStriperImpl * striper,
		     const std::string& soid,
		     const std::string& lockCookie,
		     librados::AioCompletionImpl *userCompletion,
		     bufferlist* bl,
		     std::vector<ObjectExtent>* extents,
		     std::vector<bufferlist>* resultbl);
  // 释放解锁句柄和本次读拥有的中间容器。
  ~ReadCompletionData() override;
};

// 以零结果和空解锁句柄起步，提交子读前会补齐句柄。
ReadCompletionData::ReadCompletionData
(libradosstriper::RadosStriperImpl* striper,
 const std::string& soid,
 const std::string& lockCookie,
 librados::AioCompletionImpl *userCompletion,
 bufferlist* bl,
 std::vector<ObjectExtent>* extents,
 std::vector<bufferlist>* resultbl) :
  CompletionData(striper, soid, lockCookie, userCompletion),
  m_bl(bl), m_extents(extents), m_resultbl(resultbl), m_readRc(0),
  m_unlockCompletion(0) {}

// 解锁回调持有的引用退出后才可回收分片映射。
ReadCompletionData::~ReadCompletionData() {
  // 释放预先创建的解锁完成包装对象。
  m_unlockCompletion->release();
  // 两个向量均由发起读的一方在堆上分配。
  delete m_extents;
  delete m_resultbl;
}

// 按缓冲偏移还原逻辑数据，回调到达顺序不决定输出顺序。
void ReadCompletionData::complete_read(int r) {
  // gather data into final buffer
  Striper::StripedReadResult readResult;
  // 结果迭代器与对象区间迭代器同步前进。
  vector<bufferlist>::iterator bit = m_resultbl->begin();
  // 每轮取一个对象的连续读结果，还原它在逻辑缓冲区中的多个片段。
  for (vector<ObjectExtent>::iterator eit = m_extents->begin();
       eit != m_extents->end();
       ++eit, ++bit) {
    // 把本对象的数据与对应的目标区间一同加入重组器。
    readResult.add_partial_result(m_striper->cct(), *bit, eit->buffer_extents);
  }
  // 中间结果已引用所需片段，可以清掉原先预留的输出链。
  m_bl->clear();
  // 按逻辑顺序输出，末端缺失的数据也允许补零。
  readResult.assemble_result(m_striper->cct(), *m_bl, true);
  // Remember return code
  // 即使已经组装了缓冲区，负返回值仍需传给用户。
  m_readRc = r;
}

// 解锁回调使用先前的读结果，不把解锁状态覆盖到读长度上。
void ReadCompletionData::complete_unlock(int r) {
  // call parent's completion method
  // Note that we ignore the return code of the unlock as we cannot do much about it
  // 汇总值非零时原样传递，否则用组装后的字节数。
  CompletionData::complete(m_readRc?m_readRc:m_bl->length());
}

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous write operations
 */
// 分片完成、安全通知和解锁回调各持一份写上下文引用。
struct WriteCompletionData : CompletionData {
  /// safe completion handler
  // 安全路径另建适配器，和基类适配器指向同一用户完成对象。
  librados::IoCtxImpl::C_aio_Complete *m_safe;
  /// completion object for the unlocking of the striped object at the end of the write
  // 持有异步解锁句柄，同步写也通过它等待解锁。
  librados::AioCompletion *m_unlockCompletion;
  /// return code of write completion, to be remembered until unlocking happened
  // 从分片汇总回调传到解锁回调的写结果，初值为零。
  int m_writeRc;
  /// complete method for when writing is over
  // 仅保存写结果，不在这里调用基类通知。
  void complete_write(int r);
  /// complete method for when object is unlocked
  // 解锁回调通过基类适配器上报写结果。
  void complete_unlock(int r);
  /// safe method
  // 安全计数归零时可独立通知用户完成对象。
  void safe(int r);
private:
  FRIEND_MAKE_REF(WriteCompletionData);
  /// constructor
  // 用户完成对象可为空，此时由同步调用者等待汇总对象。
  WriteCompletionData(libradosstriper::RadosStriperImpl * striper,
		      const std::string& soid,
		      const std::string& lockCookie,
		      librados::AioCompletionImpl *userCompletion);
  /// destructor
  // 最后释放解锁句柄和安全适配器。
  ~WriteCompletionData() override;
};

// 先建立公共通知路径，再为安全回调取得独立的完成引用。
WriteCompletionData::WriteCompletionData
(libradosstriper::RadosStriperImpl* striper,
 const std::string& soid,
 const std::string& lockCookie,
 librados::AioCompletionImpl *userCompletion) :
  CompletionData(striper, soid, lockCookie, userCompletion),
  m_safe(0), m_unlockCompletion(0), m_writeRc(0) {
  // 同步写传空指针，不需要第二个用户通知适配器。
  if (userCompletion) {
    // 两个适配器调用相同的完成函数，都会设置同一个完成标志。
    m_safe = new librados::IoCtxImpl::C_aio_Complete(userCompletion);
  }
}

// 所有写上下文引用退出后回收两种专用资源。
WriteCompletionData::~WriteCompletionData() {
  // 解锁句柄在写入提交前已建立，由上下文统一释放。
  m_unlockCompletion->release();
  // 仅异步用户写安装了安全适配器。
  if (m_safe) delete m_safe;
}

// 用暂存的写结果完成基类通知，忽略解锁返回值。
void WriteCompletionData::complete_unlock(int r) {
  // call parent's completion method
  // Note that we ignore the return code of the unlock as we cannot do much about it
  CompletionData::complete(m_writeRc);
}

// 由整批完成回调在发起异步解锁后保存结果。
void WriteCompletionData::complete_write(int r) {
  // Remember return code
  m_writeRc = r;
}

// 安全通知直接进入用户完成路径，不等待解锁回调。
void WriteCompletionData::safe(int r) {
  // 若安装了适配器，此处也能使用户完成标志变为真。
  if (m_safe) m_safe->finish(r);
}

// 保存删除头对象所需的标志和独占锁凭据。
struct RemoveCompletionData : CompletionData {
  /// removal flags
  // 汇总成功后同步删除零号对象时使用这些标志。
  int flags;

private:
  FRIEND_MAKE_REF(RemoveCompletionData);
  /**
   * constructor
   * note that the constructed object will take ownership of the lock
   */
  // 接收已取得的独占锁凭据，构造函数自身不发起加锁。
  RemoveCompletionData(libradosstriper::RadosStriperImpl * striper,
		       const std::string& soid,
		       const std::string& lockCookie,
		       librados::AioCompletionImpl *userCompletion,
		       int flags = 0) :
  CompletionData(striper, soid, lockCookie, userCompletion), flags(flags) {}
};

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous truncate operations
 */
// 缩短操作以专用上下文把目标长度带到尾部删除回调。
struct TruncateCompletionData : RefCountedObject {
  /// striper to be used
  // 回调借此访问零号对象的属性接口。
  libradosstriper::RadosStriperImpl *m_striper;
  /// striped object concerned by the truncate operation
  // 保存逻辑名称，属性接口会补上零号后缀。
  std::string m_soid;
  /// the final size of the truncated object
  // 目标逻辑字节数，独立于各对象的截断位置。
  uint64_t m_size;

private:
  FRIEND_MAKE_REF(TruncateCompletionData);
  /// constructor
  // 保存缩短目标并延长条带实现寿命。
  TruncateCompletionData(libradosstriper::RadosStriperImpl* striper,
			 const std::string& soid,
			 uint64_t size) :
    RefCountedObject(striper->cct()),
    m_striper(striper), m_soid(soid), m_size(size) {
    // 删除回调可能晚于提交返回，需保留写属性所需的实现。
    m_striper->get();
  }
  /// destructor
  // 截断上下文销毁时归还实现引用。
  ~TruncateCompletionData() override {
    m_striper->put();
  }
};

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous read operations of a Rados File
 */
// 为单个对象的读回调保存短读补零所需的信息。
struct RadosReadCompletionData : RefCountedObject {
  /// the multi asynch io completion object to be used
  // 强引用整批汇总对象，回调可依次报告两路结果。
  MultiAioCompletionImplPtr m_multiAioCompl;
  /// the expected number of bytes
  // 期望字节数已按逻辑末尾裁剪，补零不应超过它。
  uint64_t m_expectedBytes;
  /// the bufferlist object where data have been written
  // 指向结果向量中的一项，所有权仍在整批读上下文。
  bufferlist *m_bl;

private:
  FRIEND_MAKE_REF(RadosReadCompletionData);
  /// constructor
  // 把对象区间长度与实际接收数据的缓冲链配对。
  RadosReadCompletionData(MultiAioCompletionImplPtr multiAioCompl,
			  uint64_t expectedBytes,
			  bufferlist *bl,
			  CephContext *context) :
    RefCountedObject(context),
    m_multiAioCompl(multiAioCompl), m_expectedBytes(expectedBytes), m_bl(bl) {}
};

/**
 * struct handling (most of) the data needed to pass to the call back
 * function in asynchronous stat operations.
 * Inherited by the actual type for adding time information in different
 * versions (time_t or struct timespec)
 */
// 并行查询头对象时间和逻辑长度，分别保留错误供最终回调取舍。
struct BasicStatCompletionData : CompletionData {
  // MultiAioCompletionImpl used to handle the double aysnc
  // call in the back (stat + getxattr)
  // 借用汇总对象，已登记的完成项各自持有引用。
  libradosstriper::MultiAioCompletionImpl *m_multiCompletion;
  // where to store the size of first objct
  // this will be ignored but we need a place to store it when
  // async stat is called
  // 单独接收物理大小，避免覆盖属性查询写出的逻辑长度。
  uint64_t m_objectSize;
  // where to store the file size
  // 指向调用方的逻辑长度输出，属性回调会直接写入。
  uint64_t *m_psize;
  /// the bufferlist object used for the getxattr call
  // 保存异步读取的十进制长度文本。
  bufferlist m_bl;
  /// return code of the stat
  // 当前状态回调只在头对象不存在时记录此项。
  int m_statRC;
  /// return code of the getxattr
  // 既保存属性读取错误，也保存十进制解析错误。
  int m_getxattrRC;

protected:
  /// constructor
  // 状态查询不持对象锁，两路独立错误初值均为成功。
  BasicStatCompletionData(libradosstriper::RadosStriperImpl* striper,
			  const std::string& soid,
			  librados::AioCompletionImpl *userCompletion,
			  libradosstriper::MultiAioCompletionImpl *multiCompletion,
			  uint64_t *psize) :
    CompletionData(striper, soid, "", userCompletion),
    m_multiCompletion(multiCompletion), m_psize(psize),
    m_statRC(0), m_getxattrRC(0) {};

};

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous stat operations.
 * Simple templated extension of BasicStatCompletionData.
 * The template parameter is the type of the time information
 * (used with time_t for stat and struct timespec for stat2)
 */
// 用同一套汇总逻辑支持秒级和纳秒级时间输出。
template<class TimeType>
struct StatCompletionData : BasicStatCompletionData {
  // where to store the file time
  // 由底层状态查询直接填写的调用方时间缓冲区。
  TimeType *m_pmtime;
private:
  FRIEND_MAKE_REF(StatCompletionData);
  /// constructor
  // 复用大小和错误字段，仅额外绑定对应类型的时间指针。
  StatCompletionData(libradosstriper::RadosStriperImpl* striper,
		     const std::string& soid,
		     librados::AioCompletionImpl *userCompletion,
		     libradosstriper::MultiAioCompletionImpl *multiCompletion,
		     uint64_t *psize,
		     TimeType *pmtime) :
    BasicStatCompletionData(striper, soid, userCompletion, multiCompletion, psize),
    m_pmtime(pmtime) {};
};

/**
 * struct handling the data needed to pass to the call back
 * function in asynchronous remove operations of a Rados File
 */
// 整体删除和缩短都用此上下文将单对象删除结果交给汇总方。
struct RadosRemoveCompletionData : RefCountedObject {
  /// the multi asynch io completion object to be used
  // 每个删除请求保留其所属批次的强引用。
  MultiAioCompletionImplPtr m_multiAioCompl;
private:
  FRIEND_MAKE_REF(RadosRemoveCompletionData);
  /// constructor
  // 复制汇总指针，使单对象回调能访问两路计数。
  RadosRemoveCompletionData(MultiAioCompletionImplPtr multiAioCompl,
			    CephContext *context) :
    RefCountedObject(context),
    m_multiAioCompl(multiAioCompl) {};
};


} // namespace {

///////////////////////// constructor /////////////////////////////

// 复用现有池及其实现，引用从零开始，由创建接口取得首份引用。
libradosstriper::RadosStriperImpl::RadosStriperImpl(librados::IoCtx& ioctx, librados::IoCtxImpl *ioctx_impl) :
  m_refCnt(0), m_radosCluster(ioctx), m_ioCtx(ioctx), m_ioCtxImpl(ioctx_impl),
  m_layout(default_file_layout) {}

///////////////////////// layout /////////////////////////////

// 校验条带单元的字节对齐，改变默认值不会重写已有头属性。
int libradosstriper::RadosStriperImpl::setObjectLayoutStripeUnit
(unsigned int stripe_unit)
{
  /* stripe unit must be non-zero, 64k increment */
  // 低位掩码检查最小单元的倍数，零也会使布局映射失效。
  if (!stripe_unit || (stripe_unit & (CEPH_MIN_STRIPE_UNIT-1)))
    return -EINVAL;
  // 此处只改条带单元，不重新检查原有对象容量。
  m_layout.fl_stripe_unit = stripe_unit;
  return 0;
}

// 设置每轮参与分配的对象数量。
int libradosstriper::RadosStriperImpl::setObjectLayoutStripeCount
(unsigned int stripe_count)
{
  /* stripe count must be non-zero */
  // 拒绝零宽度，避免计算对象组时除零。
  if (!stripe_count)
    return -EINVAL;
  // 后续新建头对象会把该数量写入布局属性。
  m_layout.fl_stripe_count = stripe_count;
  return 0;
}

// 以当前单元大小校验默认对象容量。
int libradosstriper::RadosStriperImpl::setObjectLayoutObjectSize
(unsigned int object_size)
{
  /* object size must be non-zero, 64k increment */
  // 先排除零容量和未按最小单元对齐的字节数。
  if (!object_size || (object_size & (CEPH_MIN_STRIPE_UNIT-1)))
    return -EINVAL;
  /* object size must be a multiple of stripe unit */
  // 一个对象至少容纳一个单元，且不能以半个单元结束。
  if (object_size < m_layout.fl_stripe_unit ||
      object_size % m_layout.fl_stripe_unit)
    return -EINVAL;
  // 两项检查都通过后才替换旧容量。
  m_layout.fl_object_size = object_size;
  return 0;
}

///////////////////////// xattrs /////////////////////////////

// 逻辑属性统一从零号对象读取。
int libradosstriper::RadosStriperImpl::getxattr(const object_t& soid,
                                                const char *name,
                                                bufferlist& bl)
{
  // 把不带序号的逻辑名转换为头对象名。
  std::string firstObjOid = getObjectId(soid, 0);
  // 单键查询直接透传底层长度或错误，不应用枚举过滤。
  return m_ioCtx.getxattr(firstObjOid, name, bl);
}

// 给逻辑对象写属性只需一次头对象操作。
int libradosstriper::RadosStriperImpl::setxattr(const object_t& soid,
                                                const char *name,
                                                bufferlist& bl)
{
  // 其他数据分片上无需同步这份属性。
  std::string firstObjOid = getObjectId(soid, 0);
  // 单键写入不在这里拦截布局或长度键。
  return m_ioCtx.setxattr(firstObjOid, name, bl);
}

// 枚举头对象属性后在本地隐藏内部键。
int libradosstriper::RadosStriperImpl::getxattrs(const object_t& soid,
                                                 map<string, bufferlist>& attrset)
{
  // 必须先定位头对象，不能从任意分片列举。
  std::string firstObjOid = getObjectId(soid, 0);
  // 底层填充完整属性表，过滤不改动存储中的属性。
  int rc = m_ioCtx.getxattrs(firstObjOid, attrset);
  // 查询失败时直接返回，不能把失败当成空表。
  if (rc) return rc;
  // cleanup internal attributes dedicated to striping and locking
  // 过滤三个布局参数及逻辑长度，避免把内部元数据列作用户属性。
  attrset.erase(XATTR_LAYOUT_STRIPE_UNIT);
  attrset.erase(XATTR_LAYOUT_STRIPE_COUNT);
  attrset.erase(XATTR_LAYOUT_OBJECT_SIZE);
  attrset.erase(XATTR_SIZE);
  // 锁属性的实际键名由固定前缀加锁名构成。
  attrset.erase(std::string(LOCK_PREFIX) + RADOS_LOCK_NAME);
  return rc;
}

// 根据逻辑名删除头对象上的指定属性。
int libradosstriper::RadosStriperImpl::rmxattr(const object_t& soid,
                                               const char *name)
{
  // 与写入时使用相同的零号后缀。
  std::string firstObjOid = getObjectId(soid, 0);
  // 直接返回底层删除结果，缺键不会在此转为成功。
  return m_ioCtx.rmxattr(firstObjOid, name);
}

///////////////////////// io /////////////////////////////

// 同步定位写先准备元数据和共享锁，再等待实际分片写完。
int libradosstriper::RadosStriperImpl::write(const std::string& soid,
					     const bufferlist& bl,
					     size_t len,
					     uint64_t off) 
{
  // open the object. This will create it if needed, retrieve its layout
  // and size and take a shared lock on it
  ceph_file_layout layout;
  std::string lockCookie;
  // 绝对模式用偏移加长度作为候选末尾，覆盖中间区间不会主动缩短。
  int rc = createAndOpenStripedObject(soid, &layout, len+off, &lockCookie, true);
  // 打开失败时没有可用布局，不能继续拆分。
  if (rc) return rc;
  // 带着共享锁凭据进入同步等待路径，解锁由汇总回调发起。
  return write_in_open_object(soid, layout, lockCookie, bl, len, off);
}

// 同步追加以打开阶段读到的旧末尾为起点。
int libradosstriper::RadosStriperImpl::append(const std::string& soid,
					      const bufferlist& bl,
					      size_t len) 
{
  // open the object. This will create it if needed, retrieve its layout
  // and size and take a shared lock on it
  ceph_file_layout layout;
  // 传入的是增量字节数，成功打开后同一变量保存旧长度。
  uint64_t size = len;
  std::string lockCookie;
  // 相对模式先从头属性取得原长度，再申请扩展。
  int rc = openStripedObjectForWrite(soid, &layout, &size, &lockCookie, false);
  // 未取得布局和共享锁时立即返回错误。
  if (rc) return rc;
  // 使用回填的旧长度作为偏移，共享锁并不串行化并发追加。
  return write_in_open_object(soid, layout, lockCookie, bl, len, size);
}

// 同步全量覆盖分为截断和重新写入两次操作。
int libradosstriper::RadosStriperImpl::write_full(const std::string& soid,
						  const bufferlist& bl) 
{
  // 先清掉可能超出新内容的旧尾部。
  int rc = trunc(soid, 0);
  // 允许对象尚不存在，其他截断错误会阻止重写。
  if (rc && rc != -ENOENT) return rc; // ENOENT is obviously ok
  // 从零写入完整缓冲链，失败不会自动恢复原内容。
  return write(soid, bl, bl.length(), 0);
}

// 同步读复用异步路径，用栈上的完成对象接收最终长度。
int libradosstriper::RadosStriperImpl::read(const std::string& soid,
					    bufferlist* bl,
					    size_t len,
					    uint64_t off)
{
  // create a completion object
  librados::AioCompletionImpl c;
  // call asynchronous method
  // 提交结果只决定是否进入等待，实际长度由完成对象提供。
  int rc = aio_read(soid, &c, bl, len, off);
  // and wait for completion
  // 提交报错时直接向上传递，避免等待未启动的读。
  if (!rc) {
    // wait for completion
    // 等待完成及回调退出后才能结束本次栈上等待。
    c.wait_for_complete_and_cb();
    // return result
    // 读取重组后的字节数或分片错误。
    rc = c.get_return_value();
  }
  return rc;
}

///////////////////////// asynchronous io /////////////////////////////

// 异步定位写仍同步创建或打开头对象，数据部分才分片提交。
int libradosstriper::RadosStriperImpl::aio_write(const std::string& soid,
						 librados::AioCompletionImpl *c,
						 const bufferlist& bl,
						 size_t len,
						 uint64_t off)
{
  ceph_file_layout layout;
  std::string lockCookie;
  // 先尝试把逻辑长度扩至写入末端，因此长度可能先于数据可见。
  int rc = createAndOpenStripedObject(soid, &layout, len+off, &lockCookie, true);
  // 元数据阶段失败不会进入子写登记。
  if (rc) return rc;
  // 用户完成对象和共享锁凭据一起交给异步写上下文。
  return aio_write_in_open_object(soid, c, layout, lockCookie, bl, len, off);
}

// 追加先确定旧长度，随后沿普通分片写路径异步提交。
int libradosstriper::RadosStriperImpl::aio_append(const std::string& soid,
						  librados::AioCompletionImpl *c,
						  const bufferlist& bl,
						  size_t len)
{
  ceph_file_layout layout;
  // 用增量初始化输入输出参数，后续作为追加偏移使用。
  uint64_t size = len;
  std::string lockCookie;
  // 相对模式按打开时读到的长度计算新末端。
  int rc = openStripedObjectForWrite(soid, &layout, &size, &lockCookie, false);
  // 打开失败时不再安排数据回调。
  if (rc) return rc;
  // create a completion object
  // 传入旧末尾和原始追加长度，返回的是提交结果。
  return aio_write_in_open_object(soid, c, layout, lockCookie, bl, len, size);
}

// 异步全量写先同步截断，只有后续写使用用户完成对象。
int libradosstriper::RadosStriperImpl::aio_write_full(const std::string& soid,
						      librados::AioCompletionImpl *c,
						      const bufferlist& bl)
{
  // 清除旧数据时会先尝试取得头对象独占锁。
  int rc = trunc(soid, 0);
  // 此路径连对象不存在也直接返回，与同步全量写不同。
  if (rc) return rc;
  // 截断成功后重新按普通定位写取得共享锁。
  return aio_write(soid, c, bl, bl.length(), 0);
}

// 解锁请求回调接管预留引用，并把先前的读结果交给用户。
static void rados_read_aio_unlock_complete(rados_striper_multi_completion_t c, void *arg)
{
  // 以不增计数的方式接管创建解锁句柄时取得的引用。
  auto cdata = ceph::ref_t<ReadCompletionData>(static_cast<ReadCompletionData*>(arg), false);
  // 解锁使用普通完成句柄，此处却按汇总类型转换，后续方法忽略该参数。
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  // 用户看到的值由读上下文保存的结果决定。
  cdata->complete_unlock(comp->rval);
}

// 所有读完成项到齐后发起解锁，并在当前回调内重组数据。
static void striper_read_aio_req_complete(rados_striper_multi_completion_t c, void *arg)
{
  // 借用解锁回调所持的上下文，当前函数没有另取引用。
  auto cdata = static_cast<ReadCompletionData*>(arg);
  // launch the async unlocking of the object
  // 这里只提交解锁，下面的组装并未等待它完成。
  cdata->m_striper->aio_unlockObject(cdata->m_soid, cdata->m_lockCookie, cdata->m_unlockCompletion);
  // complete the read part in parallel
  // 汇总回调已持有汇总锁，可直接读取结果字段。
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  // 在发起解锁之后才组装和记录结果，代码顺序本身不保证跨线程先后。
  cdata->complete_read(comp->rval);
}

// 单个对象读回后先还原稀疏区间，再向同一批次报告两路结果。
static void rados_req_read_complete(rados_completion_t c, void *arg)
{
  // 参数来自提交方分离的引用，此处仅转换为裸指针。
  auto data = static_cast<RadosReadCompletionData*>(arg);
  // 取底层实际读取的字节数或错误码。
  int rc = rados_aio_get_return_value(c);
  // We need to handle the case of sparse files here
  // 头对象打开成功后，缺失的数据分片按空洞解释。
  if (rc == -ENOENT) {
    // the object did not exist at all. This can happen for sparse files.
    // we consider we've read 0 bytes and it will fall into next case
    rc = 0;
  }
  // 保存用于逻辑长度累计的值，其他负错误不参与补零。
  ssize_t nread = rc;
  // 仅成功短读需要补足，目标长度已经受逻辑末尾限制。
  if (rc >= 0 && (((uint64_t)rc) < data->m_expectedBytes)) {
    // only partial data were present in the object (or the object did not
    // even exist if we've gone through previous case).
    // This is typical of sparse file and we need to complete with 0s.
    // 缺口以字节计，起点紧随实际读出的数据。
    unsigned int lenOfZeros = data->m_expectedBytes-rc;
    // 已预留空间可就地清零，最多清到期望长度。
    unsigned int existingDataToZero = std::min(data->m_bl->length()-rc, lenOfZeros);
    // 有可复用的尾部时保留前面的有效字节。
    if (existingDataToZero > 0) {
      // 从实际读取长度开始清除剩余旧内容。
      data->m_bl->zero(rc, existingDataToZero);
    }
    // 现有缓冲不足时只新分配尚未覆盖的差额。
    if (lenOfZeros > existingDataToZero) {
      ceph::bufferptr zeros(ceph::buffer::create(lenOfZeros-existingDataToZero));
      // 新分配内存先置零再拼入结果，避免暴露未初始化数据。
      zeros.zero();
      data->m_bl->push_back(zeros);
    }
    // 逻辑读取长度包含刚补出的空洞。
    nread = data->m_expectedBytes;
  }
  // 复制强引用，防止完成回调收尾时汇总对象提前消失。
  auto multi_aio_comp = data->m_multiAioCompl;
  // 完成路径累计补零后的长度，可能立即触发整批重组。
  multi_aio_comp->complete_request(nread);
  // 用同一次底层返回消减安全计数，正长度不会重复累计。
  multi_aio_comp->safe_request(rc);
}

// 持共享锁把逻辑读区间拆到对象，结果按缓冲区间重新排列。
int libradosstriper::RadosStriperImpl::aio_read(const std::string& soid,
						librados::AioCompletionImpl *c,
						bufferlist* bl,
						size_t len,
						uint64_t off)
{
  // open the object. This will retrieve its layout and size
  // and take a shared lock on it
  ceph_file_layout layout;
  uint64_t size;
  std::string lockCookie;
  // 先取得实际布局和逻辑长度，缺失头对象在此直接报错。
  int rc = openStripedObjectForRead(soid, &layout, &size, &lockCookie);
  // 打开失败没有子读，不能按稀疏分片补零。
  if (rc) return rc;
  // find out the actual number of bytes we can read
  uint64_t read_len;
  // 偏移到达或越过末尾时跳过映射，仍须沿空批次路径解锁。
  if (off >= size) {
    // nothing to read ! We are done.
    read_len = 0;
  } else {
    // 先排除越界偏移再做无符号减法，最多读取剩余字节。
    read_len = std::min(len, (size_t)(size-off));
  }
  // get list of extents to be read from
  // 区间表将由异步上下文接管，不能放在本次调用的栈上。
  vector<ObjectExtent> *extents = new vector<ObjectExtent>();
  // 空区间无需调用要求正长度的映射函数。
  if (read_len > 0) {
    std::string format = soid;
    // 转义逻辑名中的百分号，只让追加的序号格式参与替换。
    boost::replace_all(format, "%", "%%");
    format += RADOS_OBJECT_EXTENSION_FORMAT;
    file_layout_t l;
    // 将头属性恢复的旧布局转换为映射器所用的布局。
    l.from_legacy(layout);
    // 输入逻辑偏移和裁剪后长度，输出对象内位置及从零起算的缓冲偏移。
    Striper::file_to_extents(cct(), format.c_str(), &l, off, read_len,
			     0, *extents);
  }

  // create a completion object and transfer ownership of extents and resultbl
  // 一次分配所有结果槽，后续取出的元素地址在读期间保持稳定。
  vector<bufferlist> *resultbl = new vector<bufferlist>(extents->size());
  // 把映射和中间缓冲交给整批上下文，最终输出链仍由调用者持有。
  auto cdata = ceph::make_ref<ReadCompletionData>(this, soid, lockCookie, c, bl, extents, resultbl);
  // 在外层完成对象标明读操作并关联回调执行环境。
  c->is_read = true;
  c->io = m_ioCtxImpl;
  // create a completion for the unlocking of the striped object at the end of the read
  // 为解锁回调另取一份上下文引用，跨过本函数返回。
  librados::AioCompletion *unlock_completion =
    librados::Rados::aio_create_completion(cdata->get() /* create ref! */, rados_read_aio_unlock_complete);
  // 保存句柄，供整批读完成时提交解锁并在析构时释放。
  cdata->m_unlockCompletion = unlock_completion;
  // create the multiCompletion object handling the reads
  // 接管汇总对象初始引用，子读再各自登记两项。
  MultiAioCompletionImplPtr nc{new libradosstriper::MultiAioCompletionImpl,
			       false};
  // 只在完成计数归零时启动重组和解锁。
  nc->set_complete_callback(cdata.get(), striper_read_aio_req_complete);
  // go through the extents
  int r = 0, i = 0;
  // 每个对象区间发起一次读，返回顺序不影响结果下标。
  for (vector<ObjectExtent>::iterator p = extents->begin(); p != extents->end(); ++p) {
    // create a buffer list describing where to place data read from current extend
    // 同一对象的多个逻辑片段共用当前结果槽。
    bufferlist *oid_bl = &((*resultbl)[i++]);
    // 按对象内顺序遍历目标缓冲的偏移和字节数。
    for (vector<pair<uint64_t,uint64_t> >::iterator q = p->buffer_extents.begin();
        q != p->buffer_extents.end();
        ++q) {
      bufferlist buffer_bl;
      // 从调用方预留的输出链切出本片段的接收空间。
      buffer_bl.substr_of(*bl, q->first, q->second);
      // 拼成对象读所需的连续逻辑视图。
      oid_bl->append(buffer_bl);
    }
    // read all extends of a given object in one go
    // 提交前先登记，避免子读快速完成时找不到计数。
    nc->add_request();
    // we need 2 references on data as both rados_req_read_safe and rados_req_read_complete
    // will release one
    // 每个回调都能按本区间期望长度独立处理短读。
    auto data = ceph::make_ref<RadosReadCompletionData>(nc, p->length, oid_bl, cct());
    // 此处只注册一个回调，它会同时报告完成和安全两项。
    librados::AioCompletion *rados_completion =
      librados::Rados::aio_create_completion(data.detach(), rados_req_read_complete);
    // 使用对象内偏移和长度发读，返回值仅表示本次提交状态。
    r = m_ioCtx.aio_read(p->oid.name, rados_completion, oid_bl, p->length, p->offset);
    // 释放提交方的包装句柄，已受理的操作由底层继续持有。
    rados_completion->release();
    // 提交失败即停止后续区间，此处没有撤销已登记的两项。
    if (r < 0)
      break;
  }
  // 结束登记也能触发没有子读的末尾读回调。
  nc->finish_adding_requests();
  // 直接返回提交状态，读取字节数由用户完成对象报告。
  return r;
}

// 字符数组接口借用调用者内存，缓冲描述保存在普通完成对象中。
int libradosstriper::RadosStriperImpl::aio_read(const std::string& soid,
						librados::AioCompletionImpl *c,
						char* buf,
						size_t len,
						uint64_t off)
{
  // create a buffer list and store it inside the completion object
  // 清除上次缓冲描述，避免旧片段参与本次映射。
  c->bl.clear();
  // 静态缓冲不复制数组，调用者需保持其有效直到异步读结束。
  c->bl.push_back(buffer::create_static(len, buf));
  // call the bufferlist version of this method
  // 复用缓冲链版本的裁剪、补零和重组路径。
  return aio_read(soid, c, &c->bl, len, off);
}

// 先等待底层在途写，再等待条带层持有的实现引用减少。
int libradosstriper::RadosStriperImpl::aio_flush() 
{
  int ret;
  // pass to the rados level
  // 底层按写序号等待，条带回调可能仍在回调队列中。
  ret = m_ioCtx.aio_flush();
  // 底层刷新出错时跳过引用等待并返回原错误。
  if (ret < 0)
    return ret;
  //wait all CompletionData are released
  // 用与引用增减相同的互斥量检查等待条件。
  std::unique_lock l{lock};
  // 等待时释放锁给归还引用者，额外的外部句柄副本也会使条件不成立。
  cond.wait(l, [this] {return m_refCnt <= 1;});
  return ret;
}

///////////////////////// stat and deletion /////////////////////////////

// 同步查询以本地完成对象等待时间和长度两项异步结果。
int libradosstriper::RadosStriperImpl::stat(const std::string& soid, uint64_t *psize, time_t *pmtime)
{
  // create a completion object
  librados::AioCompletionImpl c;
  // call asynchronous version of stat
  // 输出指针由异步子查询填写，返回零只说明提交成功。
  int rc = aio_stat(soid, &c, psize, pmtime);
  // 提交失败则直接返回，不进入完成等待。
  if (rc == 0) {
    // wait for completion of the remove
    // 此处只等状态查询的完成标志，不额外检查回调槽。
    c.wait_for_complete();
    // get result
    // 最终错误由两项查询的汇总回调选定。
    rc = c.get_return_value();
  }
  return rc;
}

// 头对象状态回调专门记录不存在，供整批回调优先报告。
static void striper_stat_aio_stat_complete(rados_completion_t c, void *arg) {
  // 接管为状态请求预留的上下文引用，退出时自动归还。
  auto data = ceph::ref_t<BasicStatCompletionData>(static_cast<BasicStatCompletionData*>(arg), false);
  // 读取头对象查询结果，时间输出由底层另行填写。
  int rc = rados_aio_get_return_value(c);
  // 仅不存在写入专用字段，其他错误只传给汇总计数对象。
  if (rc == -ENOENT) {
    // remember this has failed
    data->m_statRC = rc;
  }
  // 此项只登记了完成通知，不能再递减安全计数。
  data->m_multiCompletion->complete_request(rc);
}

// 长度属性回调把十进制值转换为调用方需要的逻辑字节数。
static void striper_stat_aio_getxattr_complete(rados_completion_t c, void *arg) {
  // 接管长度查询独有的引用，另一项仍可独立完成。
  auto data = ceph::ref_t<BasicStatCompletionData>(static_cast<BasicStatCompletionData*>(arg), false);
  // 成功返回的属性长度不是逻辑对象大小。
  int rc = rados_aio_get_return_value(c);
  // We need to handle the case of sparse files here
  // 属性缺失等负结果直接保留，不能用物理对象大小替代。
  if (rc < 0) {
    // remember this has failed
    data->m_getxattrRC = rc;
  } else {
    // this intermediate string allows to add a null terminator before calling strtol
    std::string err;
    // 按实际属性长度构造字符串，避免依赖原缓冲区的结束符。
    std::string strsize(data->m_bl.c_str(), data->m_bl.length());
    // 直接写入调用者的大小输出，调用方须提供有效地址。
    *data->m_psize = strict_strtoll(strsize.c_str(), 10, &err);
    // 转换失败另记参数错误，输出值不能作为有效长度使用。
    if (!err.empty()) {
      lderr(data->m_striper->cct()) << XATTR_SIZE << " : " << err << dendl;
      data->m_getxattrRC = -EINVAL;
    }
    // 属性读取成功时只交回零，解析错误由专用字段传递。
    rc = 0;
  }
  // 先写好输出与错误字段，再让最后一项触发汇总。
  data->m_multiCompletion->complete_request(rc);
}

// 两个查询都交账后按专用字段决定用户结果，不读取汇总返回值。
static void striper_stat_aio_req_complete(rados_striper_multi_completion_t c,
					  void *arg) {
  // 接管注册整批回调时保留的最后一类上下文引用。
  auto data = ceph::ref_t<BasicStatCompletionData>(static_cast<BasicStatCompletionData*>(arg), false);
  // 头对象不存在优先于属性读取或解析失败。
  if (data->m_statRC) {
    data->complete(data->m_statRC);
  } else {
    // 头对象未记错时再检查逻辑长度是否可用。
    if (data->m_getxattrRC < 0) {
      data->complete(data->m_getxattrRC);
    } else {
      // 两个专用字段均无错误就报告成功，其他状态错误未在这里检查。
      data->complete(0);
    }
  }
}

// 用时间类型选择底层状态接口，另发一次属性读取得逻辑长度。
template<class TimeType>
int libradosstriper::RadosStriperImpl::aio_generic_stat
(const std::string& soid,
 librados::AioCompletionImpl *c,
 uint64_t *psize,
 TimeType *pmtime,
 typename libradosstriper::RadosStriperImpl::StatFunction<TimeType>::Type statFunction)
{
  // use a MultiAioCompletion object for dealing with the fact
  // that we'll do 2 asynchronous calls in parallel
  // 两项查询共用一个汇总对象，初始引用由当前智能指针接管。
  MultiAioCompletionImplPtr multi_completion{
    new libradosstriper::MultiAioCompletionImpl, false};
  // Data object used for passing context to asynchronous calls
  // 两次请求都针对零号对象，时间和长度并非一次原子读取。
  std::string firstObjOid = getObjectId(soid, 0);
  // 保留两种大小输出和时间指针，避免物理大小覆盖逻辑长度。
  auto cdata = ceph::make_ref<StatCompletionData<TimeType>>(this, firstObjOid, c, multi_completion.get(), psize, pmtime);
  // 整批回调单独取得引用，两个子查询任意一个都可能最后返回。
  multi_completion->set_complete_callback(cdata->get() /* create ref! */, striper_stat_aio_req_complete);
  // use a regular AioCompletion for the stat async call
  // 状态请求也持有一份上下文引用，供回调记录错误。
  librados::AioCompletion *stat_completion =
    librados::Rados::aio_create_completion(cdata->get() /* create ref! */, striper_stat_aio_stat_complete);
  // 这个接口实际只增加完成计数，状态请求没有独立安全通知。
  multi_completion->add_safe_request();
  object_t obj(firstObjOid);
  // 通过成员函数指针提交所选精度的查询，物理大小写到临时字段。
  int rc = (m_ioCtxImpl->*statFunction)(obj, stat_completion->pc,
					&cdata->m_objectSize, cdata->m_pmtime);
  // 提交后放掉包装句柄，不在当前线程等待状态返回。
  stat_completion->release();
  // 首项未受理就不再发属性读，此分支直接销毁上下文。
  if (rc < 0) {
    // nothing is really started so cancel everything
    // 分离智能指针后显式删除，已登记的汇总项在此没有配对通知。
    delete cdata.detach();
    return rc;
  }
  // use a regular AioCompletion for the getxattr async call
  // 为属性回调再保留一份引用，允许状态回调先返回。
  librados::AioCompletion *getxattr_completion =
    librados::Rados::aio_create_completion(cdata->get() /* create ref! */, striper_stat_aio_getxattr_complete);
  // 在发出属性读前把第二个完成项纳入同一批次。
  multi_completion->add_safe_request();
  // in parallel, get the pmsize from the first object asynchronously
  // 单独读逻辑长度属性，返回的原始文本由属性回调解析。
  rc = m_ioCtxImpl->aio_getxattr(obj, getxattr_completion->pc,
				 XATTR_SIZE, cdata->m_bl);
  // 释放属性请求的外层包装，保留上下文中的接收链。
  getxattr_completion->release();
  // 两项均已登记，若回调都先返回则在此同步汇总。
  multi_completion->finish_adding_requests();
  // 第二项提交失败时第一项可能仍在途，不能直接销毁共享上下文。
  if (rc < 0) {
    // the async stat is ongoing, so we need to go on
    // we mark the getxattr as failed in the data object
    // 先保存错误，防止补记完成时整批回调读到默认成功值。
    cdata->m_getxattrRC = rc;
    // 手动抵消没有底层回调的第二项，第一项仍能触发最终通知。
    multi_completion->complete_request(rc);
    return rc;
  }
  // 两次提交成功，查询内容和最终返回码仍由回调交付。
  return 0;
}

// 绑定秒级状态查询函数，沿通用路径获取逻辑长度。
int libradosstriper::RadosStriperImpl::aio_stat(const std::string& soid,
						librados::AioCompletionImpl *c,
						uint64_t *psize,
						time_t *pmtime)
{
  // 模板参数同时约束时间输出和成员函数的签名。
  return aio_generic_stat<time_t>(soid, c, psize, pmtime, &librados::IoCtxImpl::aio_stat);
}

// 将高精度异步状态查询包装成同步调用。
int libradosstriper::RadosStriperImpl::stat2(const std::string& soid, uint64_t *psize, struct timespec *pts)
{
  // create a completion object
  librados::AioCompletionImpl c;
  // call asynchronous version of stat
  // 使用栈上的完成对象接收两路查询的汇总通知。
  int rc = aio_stat2(soid, &c, psize, pts);
  // 仅提交成功才等待，失败时保留直接返回的错误。
  if (rc == 0) {
    // wait for completion of the remove
    // 等待完成标志以及普通完成对象的回调槽清空。
    c.wait_for_complete_and_cb();
    // get result
    // 读取整批回调选出的状态码，时间和大小经指针返回。
    rc = c.get_return_value();
  }
  return rc;
}

// 为纳秒精度查询选择对应的底层接口。
int libradosstriper::RadosStriperImpl::aio_stat2(const std::string& soid,
						librados::AioCompletionImpl *c,
						uint64_t *psize,
						struct timespec *pts)
{
  // 共用两项查询的错误优先级，只替换时间类型与函数。
  return aio_generic_stat<struct timespec>(soid, c, psize, pts, &librados::IoCtxImpl::aio_stat2);
}

// 单个非头对象删除完成后，把稀疏缺片归一化再递减两路计数。
static void rados_req_remove_complete(rados_completion_t c, void *arg)
{
  // 取出提交方传入的裸指针，这里未用智能指针接管额外引用。
  auto cdata = static_cast<RadosRemoveCompletionData*>(arg);
  // 取实际删除结果，区别于发起删除时的提交状态。
  int rc = rados_aio_get_return_value(c);
  // in case the object did not exist, it means we had a sparse file, all is fine
  // 已不存在的分片无需再次删除，按目标已达到处理。
  if (rc == -ENOENT) {
    rc = 0;
  }
  // 完成项归零可能同步进入删头对象或更新长度的回调。
  cdata->m_multiAioCompl->complete_request(rc);
  // 同一底层通知还需归还安全项引用。
  cdata->m_multiAioCompl->safe_request(rc);
}

// 整批尾部删除成功才移除携带布局和独占锁的头对象。
static void striper_remove_aio_req_complete(rados_striper_multi_completion_t c, void *arg)
{
  // 接管整批删除回调的引用，保留原始名称和删除标志。
  auto cdata = ceph::ref_t<RemoveCompletionData>(static_cast<RemoveCompletionData*>(arg), false);
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  ldout(cdata->m_striper->cct(), 10)
    << "RadosStriperImpl : striper_remove_aio_req_complete called for "
    << cdata->m_soid << dendl;
  // 当前位于汇总锁内，直接取已经合并的分片错误。
  int rc = comp->rval;
  // 尾部出现错误就保留头对象，已经删除的部分不会回滚。
  if (rc == 0) {
    // All went fine, synchronously remove first object
    // 持汇总锁同步删除零号对象，这次结果决定最终删除状态。
    rc = cdata->m_striper->m_ioCtx.remove(cdata->m_striper->getObjectId(cdata->m_soid, 0),
					  cdata->flags);
  } else {
    lderr(cdata->m_striper->cct())
      << "RadosStriperImpl : deletion/truncation incomplete for " << cdata->m_soid
      << ", as errors were encountered. The file is left present but it's content "
      << " has been partially removed"
      << dendl;
  }
  // 向用户报告尾部或删头结果，失败时这里没有显式解开仍存在的头对象锁。
  cdata->complete(rc);
}

// 同步删除借助普通完成对象等待整个删除过程。
int libradosstriper::RadosStriperImpl::remove(const std::string& soid, int flags)
{
  // create a completion object
  librados::AioCompletionImpl c;
  // call asynchronous version of remove
  // 调用异步入口会先同步尝试取得独占锁。
  int rc = aio_remove(soid, &c, flags);
  // 直接失败时保留提交错误，不再等待用户完成通知。
  if (rc == 0) {
    // wait for completion of the remove
    // 等待包含头对象处理在内的整批结果。
    c.wait_for_complete_and_cb();
    // get result
    // 返回最终删除状态，区别于子删除的提交结果。
    rc = c.get_return_value();
  }
  return rc;
}

// 在头对象上排除并发读写和截断后，开始异步删除其他对象。
int libradosstriper::RadosStriperImpl::aio_remove(const std::string& soid,
						  librados::AioCompletionImpl *c,
						  int flags)
{
  // the RemoveCompletionData object will lock the given soid for the duration
  // of the removal
  // 此凭据标识本次独占锁持有者。
  std::string lockCookie = getUUID();
  // 在提交任何分片删除前同步获取头对象锁。
  int rc = m_ioCtx.lock_exclusive(getObjectId(soid, 0), RADOS_LOCK_NAME, lockCookie, "", 0, 0);
  // 加锁失败立即退出，不创建删除回调。
  if (rc) return rc;
  // create CompletionData for the async remove call
  // 保存显式传入的标志，供最后同步删除头对象时使用。
  auto cdata = ceph::make_ref<RemoveCompletionData>(this, soid, lockCookie, c, flags);
  // 当前作用域接管初始引用，尾部请求会继续持有批次。
  MultiAioCompletionImplPtr multi_completion{
    new libradosstriper::MultiAioCompletionImpl, false};
  // 注册最后删头的回调，只有头对象时也需执行。
  multi_completion->set_complete_callback(cdata->get() /* create ref! */, striper_remove_aio_req_complete);
  // call asynchronous internal version of remove
  ldout(cct(), 10)
    << "RadosStriperImpl : Aio_remove starting for "
    << soid << dendl;
  // 这里未传入外部标志，尾部删除使用内部函数默认值零。
  rc = internal_aio_remove(soid, multi_completion);
  return rc;
}

// 根据逻辑长度估算尾部范围，逆序发出删除并把头对象留给汇总回调。
int libradosstriper::RadosStriperImpl::internal_aio_remove(
 const std::string& soid,
 MultiAioCompletionImplPtr multi_completion,
 int flags)
{
  std::string firstObjOid = getObjectId(soid, 0);
  try {
    // check size and get number of rados objects to delete
    // 计数包含头对象，表示候选对象范围而非实际存在的对象数。
    uint64_t nb_objects = 0;
    bufferlist bl2;
    // 先读逻辑长度属性，避免用头对象物理长度推算整组。
    int rc = getxattr(soid, XATTR_SIZE, bl2);
    // 任意属性读取错误都进入逐个探测的后备路径。
    if (rc < 0) {
      // no object size (or not able to get it)
      // try to find the number of object "by hand"
      uint64_t psize;
      time_t pmtime;
      // 从零号起连续探测，首个错误就停止，稀疏空洞可能遮住后续对象。
      while (!m_ioCtx.stat(getObjectId(soid, nb_objects), &psize, &pmtime)) {
        // 仅把状态查询成功的对象纳入候选范围。
        nb_objects++;
      }
    } else {
      // count total number of rados objects in the striped object
      std::string err;
      // this intermediate string allows to add a null terminator before calling strtol
      // 按属性字节数截取文本，供严格十进制转换使用。
      std::string strsize(bl2.c_str(), bl2.length());
      // 解析出逻辑字节数后才能换算对象组数量。
      uint64_t size = strict_strtoll(strsize.c_str(), 10, &err);
      // 格式错误直接返回，不走属性读取失败时的逐个探测。
      if (!err.empty()) {
        lderr(cct()) << XATTR_SIZE << " : " << err << dendl;
        
        // 此处尚未结束登记，也没有显式解开外层取得的独占锁。
        return -EINVAL;
      }
      // 这里取当前实例默认布局，未从被删对象的三个布局属性重新加载。
      uint64_t object_size = m_layout.fl_object_size;
      uint64_t su = m_layout.fl_stripe_unit;
      uint64_t stripe_count = m_layout.fl_stripe_count;
      // 一整组可容纳单对象容量乘以每组对象数的字节。
      uint64_t nb_complete_sets = size / (object_size*stripe_count);
      // 末组剩余字节单独计算，整组边界不会多算一个对象。
      uint64_t remaining_data = size % (object_size*stripe_count);
      // 不足一个条带单元的尾部也会占用一个单元。
      uint64_t remaining_stripe_units = (remaining_data + su -1) / su;
      // 末组轮转多次仍至多涉及一组对象。
      uint64_t remaining_objects = std::min(remaining_stripe_units, stripe_count);
      // 完整组对象数加上末组实际覆盖的候选数。
      nb_objects = nb_complete_sets * stripe_count + remaining_objects;
    }
    // delete rados objects in reverse order
    // Note that we do not drop the first object. This one will only be dropped
    // if all other removals have been successful, and this is done in the
    // callback of the multi_completion object
    int rcr = 0;
    // 从最大候选序号向前提交，刻意跳过零号，完成顺序仍可不同。
    for (int i = nb_objects-1; i >= 1; i--) {
      // 先计入两路通知，单个底层回调负责同时归还。
      multi_completion->add_request();
      // 为本次删除持有对应汇总对象的强引用。
      auto data = ceph::make_ref<RadosRemoveCompletionData>(multi_completion, cct());
      // 给裸指针回调额外取得一份上下文引用。
      librados::AioCompletion *rados_completion =
	librados::Rados::aio_create_completion(data->get() /* create ref! */,
					       rados_req_remove_complete);
      // 默认标志走普通重载，非零时才显式传给底层。
      if (flags == 0) {
        // 将当前序号拼成实际对象名后提交异步删除。
        rcr = m_ioCtx.aio_remove(getObjectId(soid, i), rados_completion);
      } else {
        // 带标志重载只作用于当前尾部对象。
        rcr = m_ioCtx.aio_remove(getObjectId(soid, i), rados_completion, flags);
      }
      // 提交方释放包装句柄，实际结果由删除回调获取。
      rados_completion->release();
      // 除缺片外的提交错误终止循环，此处没有补减本轮计数。
      if (rcr < 0 and -ENOENT != rcr) {
        lderr(cct()) << "RadosStriperImpl::remove : deletion incomplete for " << soid
		     << ", as " << getObjectId(soid, i) << " could not be deleted (rc=" << rc << ")"
		     << dendl;
        break;
      }
    }
    // we are over adding requests to the multi_completion object
    // 停止登记后允许最后的完成项删头，空尾部则当场触发。
    multi_completion->finish_adding_requests();
    // return
    // 这里只返回最后一次提交状态，单对象执行错误经回调传递。
    return rcr;
  // 若内部抛出封装错误，向外恢复其中的整数错误码。
  } catch (ErrorCode &e) {
    // error caught when trying to take the exclusive lock
    return e.m_code;
  }

}

// 截断和扩展共用头对象独占锁，避免布局在计算边界时被更换。
int libradosstriper::RadosStriperImpl::trunc(const std::string& soid, uint64_t size)
{
  // lock the object in exclusive mode
  // 只锁零号对象，所有遵循条带协议的读写也会访问它。
  std::string firstObjOid = getObjectId(soid, 0);
  librados::ObjectWriteOperation op;
  // 把存在性检查和独占加锁放在一次操作内，防止截断创建缺失对象。
  op.assert_exists();
  // 生成本次解锁要复用的持有者凭据。
  std::string lockCookie = RadosStriperImpl::getUUID();
  utime_t dur = utime_t();
  // 把独占锁请求追加到同一个头对象操作。
  rados::cls::lock::lock(&op, RADOS_LOCK_NAME, ClsLockType::EXCLUSIVE, lockCookie, "", "", dur, 0);
  // 同步执行组合操作，成功后才可读取原长度。
  int rc = m_ioCtx.operate(firstObjOid, &op);
  // 加锁未成功就直接返回，无需进入解锁路径。
  if (rc) return rc;
  // load layout and size
  ceph_file_layout layout;
  uint64_t original_size;
  // 在独占期间读取该对象实际使用的布局和原始字节数。
  rc = internal_get_layout_and_size(firstObjOid, &layout, &original_size);
  // 元数据错误跳过修改，但仍走下面的公共解锁。
  if (!rc) {
    // 缩短需处理超出新末尾的数据对象。
    if (size < original_size) {
      // 等待尾部删除和边界截短后再退出独占区间。
      rc = truncate(soid, original_size, size, layout);
    // 扩展只更新长度，相等时不必修改任何数据。
    } else if (size > original_size) {
      // 利用稀疏读取补零，无需给新增区间分配对象。
      rc = grow(soid, original_size, size, layout);
    }
  }
  // unlock object, ignore return code as we cannot do much
  // 用同一凭据尝试解锁，保留先前操作结果。
  m_ioCtx.unlock(firstObjOid, RADOS_LOCK_NAME, lockCookie);
  // final return
  return rc;
}


///////////////////////// private helpers /////////////////////////////

// 将逻辑名称和从零起算的序号拼成映射器可识别的对象名。
std::string libradosstriper::RadosStriperImpl::getObjectId(const object_t& soid,
                                                           long long unsigned objectno)
{
  std::ostringstream s;
  // 序号按十六进制补足十六位，与批量映射的格式串保持一致。
  s << soid << '.' << std::setfill ('0') << std::setw(16) << std::hex << objectno;
  return s.str();
}

// 打开后元数据处理失败时同步尝试归还共享锁。
void libradosstriper::RadosStriperImpl::unlockObject(const std::string& soid,
						     const std::string& lockCookie)
{
  // unlock the shared lock on the first rados object
  // 锁始终位于零号对象，即使数据区间只涉及其他对象。
  std::string firstObjOid = getObjectId(soid, 0);
  // 按原锁名和凭据释放本次持有的份额，错误未向外返回。
  m_ioCtx.unlock(firstObjOid, RADOS_LOCK_NAME, lockCookie);
}

// 分片完成后提交异步解锁，交由预先创建的普通完成对象收尾。
void libradosstriper::RadosStriperImpl::aio_unlockObject(const std::string& soid,
						         const std::string& lockCookie,
                                                         librados::AioCompletion *c)
{
  // unlock the shared lock on the first rados object
  // 从逻辑名称还原共享锁所在的头对象。
  std::string firstObjOid = getObjectId(soid, 0);
  // 底层另发一次对象操作，此处没有检查解锁的即时提交错误。
  m_ioCtx.aio_unlock(firstObjOid, RADOS_LOCK_NAME, lockCookie, c);
}

// 异步解锁回调用写上下文中的暂存结果完成基类通知。
static void rados_write_aio_unlock_complete(rados_striper_multi_completion_t c, void *arg)
{
  // 接管创建解锁句柄时额外取得的引用，退出时自动归还。
  auto cdata = ceph::ref_t<WriteCompletionData>(static_cast<WriteCompletionData*>(arg), false);
  // 此句柄来自普通解锁操作，却被按汇总类型读取，后续方法不使用传入值。
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  // 实际转交用户的是保存的写结果，解锁错误不替换它。
  cdata->complete_unlock(comp->rval);
}

// 全部子写报告完成后，启动共享锁释放并保存汇总结果。
static void striper_write_aio_req_complete(rados_striper_multi_completion_t c, void *arg)
{
  // 接管完成路径的专用引用，安全和解锁路径各有自己的引用。
  auto cdata = ceph::ref_t<WriteCompletionData>(static_cast<WriteCompletionData*>(arg), false);
  // launch the async unlocking of the object
  // 发起新的异步对象操作，返回时不能据此断言锁已释放。
  cdata->m_striper->aio_unlockObject(cdata->m_soid, cdata->m_lockCookie, cdata->m_unlockCompletion);
  // complete the write part in parallel
  // 汇总函数持锁调用此回调，可直接读取已经合并的返回码。
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  // 在提交解锁之后才记录写结果，供解锁回调取用。
  cdata->complete_write(comp->rval);
}

// 安全计数全部归零时经独立适配器通知同一用户完成对象。
static void striper_write_aio_req_safe(rados_striper_multi_completion_t c, void *arg)
{
  // 接管登记安全回调时保留的引用。
  auto cdata = ceph::ref_t<WriteCompletionData>(static_cast<WriteCompletionData*>(arg), false);
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  // 此路径不等待解锁完成，同步写因未安装用户适配器而只结束回调。
  cdata->safe(comp->rval);
}

// 已持共享锁的同步写要等两路汇总通知并另等解锁。
int libradosstriper::RadosStriperImpl::write_in_open_object(const std::string& soid,
							    const ceph_file_layout& layout,
							    const std::string& lockCookie,
							    const bufferlist& bl,
							    size_t len,
							    uint64_t off) {
  // create a completion object to be passed to the callbacks of the multicompletion
  // we need 3 references as striper_write_aio_req_complete will release two and
  // striper_write_aio_req_safe will release one
  // 空用户指针表示由当前线程直接从汇总对象取结果。
  auto cdata = ceph::make_ref<WriteCompletionData>(this, soid, lockCookie, nullptr);
  // create a completion object for the unlocking of the striped object at the end of the write
  // 为解锁回调预留引用，同时保留句柄供当前线程等待。
  librados::AioCompletion *unlock_completion =
    librados::Rados::aio_create_completion(cdata->get() /* create ref! */, rados_write_aio_unlock_complete);
  // 将句柄交给上下文析构时释放。
  cdata->m_unlockCompletion = unlock_completion;
  // create the multicompletion that will handle the write completion
  // 接管汇总对象初始引用，等待期间仍由本地智能指针保活。
  MultiAioCompletionImplPtr c{new libradosstriper::MultiAioCompletionImpl,
                              false};
  // 完成回调负责发起解锁和暂存写状态。
  c->set_complete_callback(cdata->get() /* create ref! */, striper_write_aio_req_complete);
  // 安全回调单独取得引用，退出后相应等待谓词才能成立。
  c->set_safe_callback(cdata->get() /* create ref! */, striper_write_aio_req_safe);
  // call the asynchronous API
  // 把同一逻辑写拆成若干异步对象写。
  int rc = internal_aio_write(soid, c, bl, len, off, layout);
  // 提交失败时直接返回，已经受理的子写不会在此取消。
  if (!rc) {
    // wait for completion and safety of data
    // 先等完成回调退出，确保已走到发起解锁的步骤。
    c->wait_for_complete_and_cb();
    // 再等安全回调退出，不能只看完成项计数。
    c->wait_for_safe_and_cb();
    // wait for the unlocking
    // 独立等待解锁操作的完成标志，不检查其结果。
    unlock_completion->wait_for_complete();
    // return result
    // 返回整批写结果，解锁返回值不参与合并。
    rc = c->get_return_value();
  }
  return rc;
}

// 异步写将用户完成、分片汇总和解锁分配给不同对象。
int libradosstriper::RadosStriperImpl::aio_write_in_open_object(const std::string& soid,
								librados::AioCompletionImpl *c,
								const ceph_file_layout& layout,
								const std::string& lockCookie,
								const bufferlist& bl,
								size_t len,
								uint64_t off) {
  // create a completion object to be passed to the callbacks of the multicompletion
  // we need 3 references as striper_write_aio_req_complete will release two and
  // striper_write_aio_req_safe will release one
  // 两个通知适配器都关联传入的普通用户完成对象。
  auto cdata = ceph::make_ref<WriteCompletionData>(this, soid, lockCookie, c);
  // 额外取得池实现引用，此处没有为用户完成对象登记底层写序号。
  m_ioCtxImpl->get();
  // 指定用户回调使用的池上下文。
  c->io = m_ioCtxImpl;
  // create a completion object for the unlocking of the striped object at the end of the write
  // 解锁完成对象独立于各分片句柄，另持一份写上下文引用。
  librados::AioCompletion *unlock_completion =
    librados::Rados::aio_create_completion(cdata->get() /* create ref! */, rados_write_aio_unlock_complete);
  // 保存到上下文以便最后一个完成项提交解锁。
  cdata->m_unlockCompletion = unlock_completion;
  // create the multicompletion that will handle the write completion
  // 由智能指针接管初始引用，返回后未完成的登记项继续保活。
  libradosstriper::MultiAioCompletionImplPtr nc{
    new libradosstriper::MultiAioCompletionImpl, false};
  // 完成回调提交解锁，再由解锁回调走基类通知。
  nc->set_complete_callback(cdata->get() /* create ref! */, striper_write_aio_req_complete);
  // 安全回调可直接设置用户完成标志，无需等待前一路解锁。
  nc->set_safe_callback(cdata->get() /* create ref! */, striper_write_aio_req_safe);
  // internal asynchronous API
  // 当前调用只返回拆分和提交状态，不等待任一回调。
  int rc = internal_aio_write(soid, nc, bl, len, off, layout);
  return rc;
}

// 每个普通对象写只安装这个回调，一次返回同时承担两路通知。
static void rados_req_write_complete(rados_completion_t c, void *arg)
{
  // 裸指针由登记时增加的两份引用保护。
  auto comp = reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(arg);
  // 先合并底层执行结果，最后一项可以在这里触发解锁提交。
  comp->complete_request(rados_aio_get_return_value(c));
  // 同一结果再消减安全项，不能据此推断收到第二次存储端应答。
  comp->safe_request(rados_aio_get_return_value(c));
}

// 将逻辑写区间按布局拆分，每个对象区间只提交一次普通异步写。
int
libradosstriper::RadosStriperImpl::internal_aio_write(const std::string& soid,
						      libradosstriper::MultiAioCompletionImplPtr c,
						      const bufferlist& bl,
						      size_t len,
						      uint64_t off,
						      const ceph_file_layout& layout)
{
  // 空写没有底层提交，初始成功值保留到结束登记。
  int r = 0;
  // Do not try anything if we are called with empty buffer,
  // file_to_extents would raise an exception
  // 长度为零时跳过映射，仍需触发整批回调来释放共享锁。
  if (len > 0) {
    // get list of extents to be written to
    vector<ObjectExtent> extents;
    std::string format = soid;
    // 转义逻辑名中的百分号，防止它被当作序号占位符。
    boost::replace_all(format, "%", "%%");
    // 仅最后追加的格式项用于填入实际对象编号。
    format += RADOS_OBJECT_EXTENSION_FORMAT;
    file_layout_t l;
    // 将头对象中读出的布局转换为分片映射参数。
    l.from_legacy(layout);
    // 从逻辑字节偏移和长度算出对象偏移，源缓冲从下标零开始。
    Striper::file_to_extents(cct(), format.c_str(), &l, off, len, 0, extents);
    // go through the extents
    // 每轮处理一个对象区间，提交成功后继续下一项，无需等待回包。
    for (vector<ObjectExtent>::iterator p = extents.begin(); p != extents.end(); ++p) {
      // assemble pieces of a given object into a single buffer list
      bufferlist oid_bl;
      // 同一个对象可对应源缓冲中不相邻的多个条带单元。
      for (vector<pair<uint64_t,uint64_t> >::iterator q = p->buffer_extents.begin();
	   q != p->buffer_extents.end();
	   ++q) {
        bufferlist buffer_bl;
        // 按源缓冲内的字节偏移和长度截取片段。
        buffer_bl.substr_of(bl, q->first, q->second);
        // 按对象内顺序拼接片段，构成当前子写的数据。
        oid_bl.append(buffer_bl);
      }
      // and write the object
      // 提交前同时登记完成和安全项，早到回调只能消减已登记计数。
      c->add_request();
      // 子写使用普通完成对象，实参指向本批次的汇总对象。
      librados::AioCompletion *rados_completion =
        librados::Rados::aio_create_completion(c.get(),
					       rados_req_write_complete);
      // 通过 C++ 池接口进入底层写队列和对象请求提交，零返回只表示已受理。
      r = m_ioCtx.aio_write(p->oid.name, rados_completion, oid_bl,
			    p->length, p->offset);
      // 释放本地包装句柄，已提交的请求仍持有底层完成引用。
      rados_completion->release();
      // 即时拒绝会停止后续提交，若无回调则本轮两项计数没有在此撤销。
      if (r < 0)
        break;
    }
  }
  // 结束登记后才允许整批通知，空写或已全部回调时由当前线程触发。
  c->finish_adding_requests();
  // 这里只返回提交状态，各子写的最终错误保存在汇总对象中。
  return r;
}

// 从头对象属性表恢复一个小端布局字段。
int libradosstriper::RadosStriperImpl::extract_uint32_attr
(std::map<std::string, bufferlist> &attrs,
 const std::string& key,
 ceph_le32 *value)
{
  // 按完整键名查找，避免取值时插入缺失项。
  std::map<std::string, bufferlist>::iterator attrsIt = attrs.find(key);
  // 只有找到键才能把属性内容解释为数字。
  if (attrsIt != attrs.end()) {
    // this intermediate string allows to add a null terminator before calling strtol
    // 按实际字节长度复制，为十进制转换补上字符串结束符。
    std::string strvalue(attrsIt->second.c_str(), attrsIt->second.length());
    std::string err;   
    // 转换结果写入小端字段，未在这里重复布局设置时的对齐检查。
    *value = strict_strtol(strvalue.c_str(), 10, &err);
    // 有转换错误时返回参数错误，调用者不能使用已写的字段。
    if (!err.empty()) {
      lderr(cct()) << key << " : " << err << dendl;
      return -EINVAL;
    }
  } else {
    // 缺少必要布局键单独返回不存在，不回退到默认布局。
    return -ENOENT;
  }
  return 0;
}

// 将逻辑长度属性读入本机大小类型的临时变量。
int libradosstriper::RadosStriperImpl::extract_sizet_attr
(std::map<std::string, bufferlist> &attrs,
 const std::string& key,
 size_t *value)
{
  // 查找指定长度键，和内容格式错误分别处理。
  std::map<std::string, bufferlist>::iterator attrsIt = attrs.find(key);
  // 缺键时不会尝试把空值解释为零长度。
  if (attrsIt != attrs.end()) {
    // this intermediate string allows to add a null terminator before calling strtol
    // 从二进制缓冲按长度构造可解析的文本。
    std::string strvalue(attrsIt->second.c_str(), attrsIt->second.length());
    std::string err;   
    // 用长整数转换读取十进制字节数，再赋给大小类型。
    *value = strict_strtoll(strvalue.c_str(), 10, &err);
    // 转换失败按无效参数返回，不能据此裁剪读请求。
    if (!err.empty()) {
      lderr(cct()) << key << " : " << err << dendl;
      return -EINVAL;
    }
  } else {
    // 没有长度属性时无法由稀疏分片反推出逻辑末尾。
    return -ENOENT;
  }
  return 0;
}

// 直接读取未过滤的头对象属性，一次恢复布局和逻辑长度。
int libradosstriper::RadosStriperImpl::internal_get_layout_and_size(
  const std::string& oid,
  ceph_file_layout *layout,
  uint64_t *size)
{
  // get external attributes of the first rados object
  std::map<std::string, bufferlist> attrs;
  // 使用底层枚举保留内部键，条带层的公开枚举会过滤它们。
  int rc = m_ioCtx.getxattrs(oid, attrs);
  // 头对象查询失败时不再解析任何字段。
  if (rc) return rc;
  // deal with stripe_unit
  // 先恢复每个条带单元的字节数。
  rc = extract_uint32_attr(attrs, XATTR_LAYOUT_STRIPE_UNIT, &layout->fl_stripe_unit);
  // 单元缺失或格式错误时无法计算轮转位置。
  if (rc) return rc;
  // deal with stripe_count
  // 再恢复一组对象的轮转宽度。
  rc = extract_uint32_attr(attrs, XATTR_LAYOUT_STRIPE_COUNT, &layout->fl_stripe_count);
  // 宽度解析失败不能继续推算对象序号。
  if (rc) return rc;
  // deal with object_size
  // 单对象容量决定何时跨到下一组。
  rc = extract_uint32_attr(attrs, XATTR_LAYOUT_OBJECT_SIZE, &layout->fl_object_size);
  // 容量不可用时直接保留对应错误。
  if (rc) return rc;
  // deal with size
  size_t ssize;
  // 逻辑长度由独立属性给出，允许超出已分配的物理数据量。
  rc = extract_sizet_attr(attrs, XATTR_SIZE, &ssize);
  // 长度解析失败时不向调用方发布临时值。
  if (rc) {
    return rc;
  }
  // 四项均成功后才回填逻辑末尾。
  *size = ssize;
  // make valgrind happy by setting unused fl_pg_pool
  // 池由已有上下文选择，补齐布局转换可能读取的占位字段。
  layout->fl_pg_pool = 0;
  return 0;
}

// 先在已有头对象上取共享锁，再单独读取布局和长度。
int libradosstriper::RadosStriperImpl::openStripedObjectForRead(
  const std::string& soid,
  ceph_file_layout *layout,
  uint64_t *size,
  std::string *lockCookie)
{
  // take a lock the first rados object, if it exists and gets its size
  // check, lock and size reading must be atomic and are thus done within a single operation
  librados::ObjectWriteOperation op;
  // 把存在性断言放在加锁前，读缺失对象不应创建新头。
  op.assert_exists();
  // 每次打开有独立凭据，可只释放当前读者的锁。
  *lockCookie = getUUID();
  utime_t dur = utime_t();
  // 共享模式允许其他读写持有相同标签的锁，排斥删除和截断。
  rados::cls::lock::lock(&op, RADOS_LOCK_NAME, ClsLockType::SHARED, *lockCookie, "Tag", "", dur, 0);
  // 组合操作只发往承载锁的零号对象。
  std::string firstObjOid = getObjectId(soid, 0);
  // 此次原子操作只包含检查与加锁，下面的属性读取另发请求。
  int rc = m_ioCtx.operate(firstObjOid, &op);
  // 加锁失败直接返回，头对象不存在也不能当作数据空洞。
  if (rc) {
    // error case (including -ENOENT)
    return rc;
  }
  // 持共享锁取布局，其他共享写者仍可能更新长度。
  rc = internal_get_layout_and_size(firstObjOid, layout, size);
  // 取元数据失败后没有后续读回调负责解锁。
  if (rc) {
    // 本线程尝试释放刚取得的共享锁，向上保留读取错误。
    unlockObject(soid, *lockCookie);
    lderr(cct()) << "RadosStriperImpl::openStripedObjectForRead : "
		 << "could not load layout and size for "
		 << soid << " : rc = " << rc << dendl;
  }
  return rc;
}

// 打开已有对象并按需扩展长度，成功后共享锁交给写路径。
int libradosstriper::RadosStriperImpl::openStripedObjectForWrite(const std::string& soid,
								 ceph_file_layout *layout,
								 uint64_t *size,
								 std::string *lockCookie,
								 bool isFileSizeAbsolute)
{
  // take a lock the first rados object, if it exists
  // check and lock must be atomic and are thus done within a single operation
  librados::ObjectWriteOperation op;
  // 同一次操作内先确认头对象存在，缺失时交给创建路径初始化。
  op.assert_exists();
  // 生成独立凭据供本次写入结束后释放共享锁。
  *lockCookie = getUUID();
  utime_t dur = utime_t();
  // 与普通读使用相同共享标签，不排斥另一笔追加。
  rados::cls::lock::lock(&op, RADOS_LOCK_NAME, ClsLockType::SHARED, *lockCookie, "Tag", "", dur, 0);
  std::string firstObjOid = getObjectId(soid, 0);
  // 同步执行存在检查和锁操作，尚未提交数据写。
  int rc = m_ioCtx.operate(firstObjOid, &op);
  // 打开失败时仅对缺失头对象尝试创建。
  if (rc) {
    // 其他加锁错误不能通过覆盖头属性来恢复。
    if (rc == -ENOENT) {
      // object does not exist, delegate to createEmptyStripedObject
      // 沿用绝对或增量模式创建，再由创建路径重新打开。
      int rc = createAndOpenStripedObject(soid, layout, *size, lockCookie, isFileSizeAbsolute);
      // return original size
      // 该分支固定回填零，即使创建时另一个客户端已抢先建好对象。
      *size = 0;
      return rc; 
    } else {
      // 非缺失错误直接返回，不继续读取或修改长度。
      return rc;
    }
  }
  // all fine
  uint64_t curSize;
  // 按头属性恢复已有布局和当前逻辑末尾，不能套用新对象默认值。
  rc = internal_get_layout_and_size(firstObjOid, layout, &curSize);
  // 读取失败时尚未移交锁凭据，必须在本地收尾。
  if (rc) {
    // 尝试解锁后返回原元数据错误。
    unlockObject(soid, *lockCookie);
    lderr(cct()) << "RadosStriperImpl::openStripedObjectForWrite : "
		   << "could not load layout and size for "
		   << soid << " : rc = " << rc << dendl;
    return rc;
  }
  // atomically update object size, only if smaller than current one
  // 相对模式把增量换算为候选末尾，绝对模式已由调用方算好。
  if (!isFileSizeAbsolute)
    // 形成候选值依赖先前读取的长度，并发追加可能读到相同起点。
    *size += curSize;
  librados::ObjectWriteOperation writeOp;
  // 仅当候选值大于存储中的长度时允许后续赋值，防止覆盖写缩短对象。
  writeOp.cmpxattr(XATTR_SIZE, LIBRADOS_CMPXATTR_OP_GT, *size);
  std::ostringstream oss;
  // 将候选字节数编码成读路径使用的十进制文本。
  oss << *size;
  bufferlist bl;
  bl.append(oss.str());
  // 设置属性和比较放在同一个头对象操作中。
  writeOp.setxattr(XATTR_SIZE, bl);
  // 比较与更新一起执行，后续各分片写仍是独立请求。
  rc = m_ioCtx.operate(firstObjOid, &writeOp);
  // return current size
  // 把此前读到的旧末尾交回追加方，未重新读取竞争后的值。
  *size = curSize;
  // handle case where objectsize is already bigger than size
  // 比较条件不成立说明无需再扩长，按打开成功处理。
  if (-ECANCELED == rc) 
    rc = 0;
  // 其他更新错误不能继续提交数据写。
  if (rc) {
    // 失败时仍由打开方归还共享锁，成功时留给写回调。
    unlockObject(soid, *lockCookie);
    lderr(cct()) << "RadosStriperImpl::openStripedObjectForWrite : "
		   << "could not set new size for "
		   << soid << " : rc = " << rc << dendl;
  }
  return rc;
}

// 尝试原子创建头对象及其属性，再沿已有对象路径加锁。
int libradosstriper::RadosStriperImpl::createAndOpenStripedObject(const std::string& soid,
								  ceph_file_layout *layout,
								  uint64_t size,
								  std::string *lockCookie,
								  bool isFileSizeAbsolute)
{
  // build atomic write operation
  librados::ObjectWriteOperation writeOp;
  // 要求排他创建，若已有头对象就不能覆盖原布局。
  writeOp.create(true);
  // object_size
  std::ostringstream oss_object_size;
  // 默认容量按十进制字节数编码，供后续恢复对象组边界。
  oss_object_size << m_layout.fl_object_size;
  bufferlist bl_object_size;
  bl_object_size.append(oss_object_size.str());
  // 将容量随头对象创建一起提交。
  writeOp.setxattr(XATTR_LAYOUT_OBJECT_SIZE, bl_object_size);
  // stripe unit
  std::ostringstream oss_stripe_unit;
  // 记录新对象的条带单元字节数。
  oss_stripe_unit << m_layout.fl_stripe_unit;
  bufferlist bl_stripe_unit;
  bl_stripe_unit.append(oss_stripe_unit.str());
  // 以后打开时按此属性切片，避免依赖其他客户端的默认配置。
  writeOp.setxattr(XATTR_LAYOUT_STRIPE_UNIT, bl_stripe_unit);
  // stripe count
  std::ostringstream oss_stripe_count;
  // 每组对象数是轮转宽度，按整数文本保存。
  oss_stripe_count << m_layout.fl_stripe_count;
  bufferlist bl_stripe_count;
  bl_stripe_count.append(oss_stripe_count.str());
  // 将轮转宽度加入同一创建操作。
  writeOp.setxattr(XATTR_LAYOUT_STRIPE_COUNT, bl_stripe_count);
  // size
  std::ostringstream oss_size;
  // 绝对写直接给出末端，追加先设零，重新打开时才加上增量。
  oss_size << (isFileSizeAbsolute?size:0);
  bufferlist bl_size;
  bl_size.append(oss_size.str());
  // 初始逻辑大小与三项布局属性在同一个头对象操作中写入。
  writeOp.setxattr(XATTR_SIZE, bl_size);
  // effectively change attributes
  // 只有零号对象负责保存这些内部属性。
  std::string firstObjOid = getObjectId(soid, 0);
  // 此时只创建元数据，尚未取得后续数据写的共享锁。
  int rc = m_ioCtx.operate(firstObjOid, &writeOp);
  // in case of error (but no EEXIST which would mean the object existed), return
  // 已存在可转入打开流程，其他创建错误立即返回。
  if (rc && -EEXIST != rc) return rc;
  // Otherwise open the object
  // 用局部变量接收重新打开时回填的旧长度。
  uint64_t fileSize = size;
  // 无论谁成功创建，都从现有头对象重新取得布局和共享锁。
  return openStripedObjectForWrite(soid, layout, &fileSize, lockCookie, isFileSizeAbsolute);
}

// 异步删除项汇总成功时把缩短后的逻辑长度写回头对象。
static void striper_truncate_aio_req_complete(rados_striper_multi_completion_t c, void *arg)
{
  // 接管登记整批回调时保留的截断上下文。
  auto cdata = ceph::ref_t<TruncateCompletionData>(static_cast<TruncateCompletionData*>(arg), false);
  libradosstriper::MultiAioCompletionImpl *comp =
    reinterpret_cast<libradosstriper::MultiAioCompletionImpl*>(c);
  // 这里只检查异步汇总结果，同步截短的直接错误另由外层保存。
  if (0 == comp->rval) {
    // all went fine, change size in the external attributes
    std::ostringstream oss;
    // 将目标逻辑长度转换成十进制属性值。
    oss << cdata->m_size;
    bufferlist bl;
    bl.append(oss.str());
    // 此处同步更新头属性，但没有把更新失败写回汇总结果。
    cdata->m_striper->setxattr(cdata->m_soid, XATTR_SIZE, bl);
  }
}

// 在外层独占锁内等待尾部清理及修改长度的回调。
int libradosstriper::RadosStriperImpl::truncate(const std::string& soid,
						uint64_t original_size,
						uint64_t size,
						ceph_file_layout &layout) 
{
  // 上下文保存目标字节数，供结束登记或最后一个删除回调使用。
  auto cdata = ceph::make_ref<TruncateCompletionData>(this, soid, size);
  // 接管汇总对象的初始引用以覆盖整个等待过程。
  libradosstriper::MultiAioCompletionImplPtr multi_completion{
    new libradosstriper::MultiAioCompletionImpl, false};
  // 先绑定长度更新回调，确保没有异步删除时也能触发。
  multi_completion->set_complete_callback(cdata->get() /* create ref! */, striper_truncate_aio_req_complete);
  // call asynchrous version of truncate
  // 直接返回值反映同步截短或异步删除提交阶段的错误。
  int rc = aio_truncate(soid, multi_completion, original_size, size, layout);
  // wait for completion of the truncation
  // 即使前一步失败也结束登记，空批次会在这里立即执行回调。
  multi_completion->finish_adding_requests();
  // 等到完成回调返回，避免外层过早释放独占锁。
  multi_completion->wait_for_complete_and_cb();
  // return result
  // 优先保留直接错误，只有本地步骤成功才取异步汇总值。
  if (rc == 0) {
    // 取得已登记删除项的结果，不包含未记录的属性写错误。
    rc = multi_completion->get_return_value();
  }
  return rc;
}

// 逆序清理末尾整组，再对边界组内每个对象计算应保留的长度。
int libradosstriper::RadosStriperImpl::aio_truncate
(const std::string& soid,
 libradosstriper::MultiAioCompletionImplPtr multi_completion,
 uint64_t original_size,
 uint64_t size,
 ceph_file_layout &layout)
{
  // handle the underlying rados objects. 3 cases here :
  //  -- the objects belonging to object sets entirely located
  //     before the truncation are unchanged
  //  -- the objects belonging to the object set where the
  //     truncation took place are truncated or removed
  //  -- the objects belonging to object sets entirely located
  //     after the truncation are removed
  // Note that we do it backward and that we change the size in
  // the external attributes only at the end. This make sure that
  // no rados object stays behind if we remove the striped object
  // after a truncation has failed
  // 每组容量为单对象容量乘以轮转宽度，商给出新末尾所在组号。
  uint64_t trunc_objectsetno = size / layout.fl_object_size / layout.fl_stripe_count;
  // 原长度恰好落在组边界时会多得到一个候选组，后续按起点筛掉。
  uint64_t last_objectsetno = original_size / layout.fl_object_size / layout.fl_stripe_count;
  bool exists = false;
  // 从旧末尾候选组的最后一个对象倒推，先处理完全越过截断点的组。
  for (int64_t objectno = (last_objectsetno+1) * layout.fl_stripe_count-1;
       objectno >= (int64_t)((trunc_objectsetno + 1) * layout.fl_stripe_count);
       objectno--) {
    // if no object existed so far, check object existence
    // 尚未遇到逻辑范围内的对象时才需逐个检查起点。
    if (!exists) {
      // 商为此前完整组数，余数为当前对象在组内的位置。
      uint64_t nb_full_object_set = objectno / layout.fl_stripe_count;
      uint64_t object_index_in_set = objectno % layout.fl_stripe_count;
      // 用整组容量换算组首在逻辑文件中的字节偏移。
      uint64_t set_start_off = nb_full_object_set * layout.fl_object_size * layout.fl_stripe_count;
      // 组内每个对象的首个单元依次相隔一个条带单元。
      uint64_t object_start_off = set_start_off + object_index_in_set * layout.fl_stripe_unit;
      // 原长度必须越过首字节才算候选，这里没有查询实际分配状态。
      exists = (original_size > object_start_off);
    }
    // 一旦进入原逻辑范围，更小的对象号沿用该判断。
    if (exists) {
      // remove asynchronously
      // 每个尾部删除先在同一批次登记两路通知。
      multi_completion->add_request();
      // 给删除回调保留批次引用以复用稀疏缺片处理。
      auto data = ceph::make_ref<RadosRemoveCompletionData>(multi_completion, cct());
      // 把单对象删除上下文交给普通完成回调。
      librados::AioCompletion *rados_completion =
	librados::Rados::aio_create_completion(data->get() /* create ref! */,
					       rados_req_remove_complete);
      // 整个位于新末尾之后的对象可直接异步删除。
      int rc = m_ioCtx.aio_remove(getObjectId(soid, objectno), rados_completion);
      // 释放本地句柄，后续由汇总对象统一等待。
      rados_completion->release();
      // in case the object did not exist, it means we had a sparse file, all is fine
      // 非缺片错误立即交回外层，已登记项仍由外层结束登记并等待。
      if (rc && rc != -ENOENT) return rc;
    }
  }
  // 边界组从末对象向前遍历，之前各组完整保留。
  for (int64_t objectno = ((trunc_objectsetno + 1) * layout.fl_stripe_count) -1;
       objectno >= (int64_t)(trunc_objectsetno * layout.fl_stripe_count);
       objectno--) {
    // if no object existed so far, check object existence
    // 若前一轮未进入原范围，继续按本分支的起点公式筛选。
    if (!exists) {
      // 这里组号只乘单对象容量，与上方按整组容量计算的公式有差异。
      uint64_t object_start_off = ((objectno / layout.fl_stripe_count) * layout.fl_object_size) +
	((objectno % layout.fl_stripe_count) * layout.fl_stripe_unit);
      // 起点恰在旧末尾时跳过该候选对象。
      exists = (original_size > object_start_off);
    }
    // 只对推算已进入原范围的对象计算保留量。
    if (exists) {
      // truncate
      file_layout_t l;
      // 转换实际布局，以便按条带轮转规则换算对象内长度。
      l.from_legacy(layout);
      // 同一个逻辑截断点在不同对象上可能对应不同的保留字节数。
      uint64_t new_object_size = Striper::object_truncate_size(cct(), &l, objectno, size);
      int rc;
      // 有保留数据的对象需要截短，零号即使清空也要保留属性和锁。
      if (new_object_size > 0 or 0 == objectno) {
	// trunc is synchronous as there is no async version
	// but note that only a single object will be truncated
	// reducing the overload to a fixed amount
	// 对当前对象同步截短，结果直接返回给本轮判断。
	rc = m_ioCtx.trunc(getObjectId(soid, objectno), new_object_size);
      } else {
	// removes are asynchronous in order to speed up truncations of big files
	// 无需保留的非头对象改走异步删除，计入同一批次。
	multi_completion->add_request();
	// 通过专用上下文把当前对象关联到整批删除结果。
	auto data = ceph::make_ref<RadosRemoveCompletionData>(multi_completion, cct());
	// 与整组删除共用缺片归一化及两路计数回调。
	librados::AioCompletion *rados_completion =
	  librados::Rados::aio_create_completion(data->get() /* create ref! */,
						 rados_req_remove_complete);
	// 提交边界组中目标长度为零的非头对象删除。
	rc = m_ioCtx.aio_remove(getObjectId(soid, objectno), rados_completion);
	// 提交后只释放本地包装，外层等待回调完成。
	rados_completion->release();
      }
      // in case the object did not exist, it means we had a sparse file, all is fine
      // 缺片符合稀疏语义，其他直接错误终止剩余对象处理。
      if (rc && rc != -ENOENT) return rc;
    }
  }
  // 此时只完成了同步步骤及提交，异步删除还可能在途。
  return 0;
}  

// 扩展利用稀疏读补零，只改头属性而不创建尾部对象。
int libradosstriper::RadosStriperImpl::grow(const std::string& soid,
					    uint64_t original_size,
					    uint64_t size,
					    ceph_file_layout &layout) 
{
  // handle the underlying rados objects. As we support sparse objects,
  // we only have to change the size in the external attributes
  std::ostringstream oss;
  // 将新的逻辑字节数编码为十进制文本。
  oss << size;
  bufferlist bl;
  bl.append(oss.str());
  // 在外层独占锁内写入头对象，直接向上传递属性更新结果。
  int rc = m_ioCtx.setxattr(getObjectId(soid, 0), XATTR_SIZE, bl);
  return rc;
}  

// 为本次对象锁生成独立的字符串凭据。
std::string libradosstriper::RadosStriperImpl::getUUID()
{
  struct uuid_d uuid;
  // 每次获取锁都生成新的随机标识，以区分并发持有者。
  uuid.generate_random();
  // 标准文本占三十六个字符，另留一字节给结束符。
  char suuid[37];
  // 输出可随异步上下文复制的文本形式。
  uuid.print(suuid);
  return std::string(suuid);
}
