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

#include <errno.h>

#include "libradosstriper/RadosStriperImpl.h"
#include "libradosstriper/MultiAioCompletionImpl.h"

#include "include/types.h"

#include "include/radosstriper/libradosstriper.h"
#include "include/radosstriper/libradosstriper.hpp"
#include "librados/RadosXattrIter.h"

/*
 * This file implements the rados striper API.
 * There are 2 flavours of it :
 *   - the C API, found in include/rados/libradosstriper.h
 *   - the C++ API, found in include/rados/libradosstriper.hpp
 */

///////////////////////////// C++ API //////////////////////////////

// 销毁包装对象时要求实现只剩一份引用。
libradosstriper::MultiAioCompletion::~MultiAioCompletion()
{
  // 若仍有已登记通知持有引用，此处的独占假设便不成立。
  ceph_assert(pc->ref == 1);
  // 归还实现引用，最后一次归还会删除实现。
  pc->put();
}

// 安装整批完成时调用的函数和不透明实参。
int libradosstriper::MultiAioCompletion::set_complete_callback
(void *cb_arg, rados_callback_t cb)
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 实现层在汇总锁内同时替换函数和参数。
  return c->set_complete_callback(cb_arg, cb);
}

// 安全通知使用独立的回调槽。
int libradosstriper::MultiAioCompletion::set_safe_callback
(void *cb_arg, rados_callback_t cb)
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 传入的参数仅与这一路回调配对。
  return c->set_safe_callback(cb_arg, cb);
}

// 等待已登记的完成项归零，结果需另行查询。
void libradosstriper::MultiAioCompletion::wait_for_complete()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 等待谓词没有检查是否仍可登记新项。
  c->wait_for_complete();
}

// 等待安全计数归零，不包含额外发出的解锁操作。
void libradosstriper::MultiAioCompletion::wait_for_safe()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 只有完成项的批次可能从一开始就满足此条件。
  c->wait_for_safe();
}

// 非阻塞查询当前是否已无待完成项。
bool libradosstriper::MultiAioCompletion::is_complete()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 返回锁内取得的计数快照，构建期间还可能改变。
  return c->is_complete();
}

// 查询安全项计数，不能据此判断整批操作成功。
bool libradosstriper::MultiAioCompletion::is_safe()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 此处不检查安全回调是否已经清空。
  return c->is_safe();
}

// 同时等待所有完成项和已安装的整批完成函数。
void libradosstriper::MultiAioCompletion::wait_for_complete_and_cb()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 实现层以完成计数为零且回调指针为空作为返回条件。
  c->wait_for_complete_and_cb();
}

// 等待安全计数耗尽且对应回调退出。
void libradosstriper::MultiAioCompletion::MultiAioCompletion::wait_for_safe_and_cb()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 该等待不读取汇总错误，调用方仍需另取结果。
  c->wait_for_safe_and_cb();
}

// 非阻塞检查完成通知及对应回调是否都已结束。
bool libradosstriper::MultiAioCompletion::is_complete_and_cb()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 实现层在同一临界区观察计数和函数指针。
  return c->is_complete_and_cb();
}

// 同时检查安全计数与安全回调槽。
bool libradosstriper::MultiAioCompletion::is_safe_and_cb()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 不额外检查完成回调可能启动的解锁请求。
  return c->is_safe_and_cb();
}

// 读取当前累计字节数或保留下来的错误码。
int libradosstriper::MultiAioCompletion::get_return_value()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 此查询本身不会等待最后一项返回。
  return c->get_return_value();
}

// 显式释放包装对象时还会执行上面的析构函数。
void libradosstriper::MultiAioCompletion::release()
{
  MultiAioCompletionImpl *c = (MultiAioCompletionImpl *)pc;
  // 先归还一次实现引用，若仅剩一份则此处已删除实现。
  c->put();
  // 删除包装对象会再次访问并归还实现引用，需留意两次释放的前提。
  delete this;
}

// 默认构造只产生空句柄，尚未绑定任何池。
libradosstriper::RadosStriper::RadosStriper() :
  rados_striper_impl(0)
{
}

// 导出与当前包装对象共享实现的 C 句柄。
void libradosstriper::RadosStriper::to_rados_striper_t(RadosStriper &striper, rados_striper_t *s)
{
  // 输出的是实现地址，临时包装对象可随后离开作用域。
  *s = (rados_striper_t)striper.rados_striper_impl;
  // 为导出的句柄另取一份引用，由销毁接口归还。
  striper.rados_striper_impl->get();
}

// 复制条带句柄共享池和默认布局，不克隆实现。
libradosstriper::RadosStriper::RadosStriper(const RadosStriper& rs)
{
  rados_striper_impl = rs.rados_striper_impl;
  // 空句柄不取引用，有效副本会增加刷新所见的引用数。
  if (rados_striper_impl) {
    rados_striper_impl->get();
  }
}

// 赋值按先释放旧实现、再引用目标实现的顺序执行。
libradosstriper::RadosStriper& libradosstriper::RadosStriper::operator=(const RadosStriper& rs)
{
  // 旧句柄非空才归还引用，此处没有单独排除自赋值。
  if (rados_striper_impl)
    rados_striper_impl->put();
  rados_striper_impl = rs.rados_striper_impl;
  // 这里直接访问新实现，要求来源句柄有效。
  rados_striper_impl->get();
  return *this;
}

// 包装对象退出时只归还自身持有的引用。
libradosstriper::RadosStriper::~RadosStriper()
{
  // 默认构造的空句柄无需释放，其他副本仍可持有实现。
  if (rados_striper_impl)
    rados_striper_impl->put();
  rados_striper_impl = 0;
}

// 从已有池句柄创建条带实现并把首份引用交给输出对象。
int libradosstriper::RadosStriper::striper_create(librados::IoCtx& ioctx,
						  RadosStriper *striper)
{
  try {
    // 同时传入公开池接口和它对应的底层实现指针。
    striper->rados_striper_impl = new libradosstriper::RadosStriperImpl(ioctx, ioctx.io_ctx_impl);
    // 新实现的计数从零开始，这次递增代表输出句柄。
    striper->rados_striper_impl->get();
  // 这里只把整数异常转换为返回码。
  } catch (int rc) {
    return rc;
  }
  return 0;
}

// 为后续创建设置条带单元的字节数。
int libradosstriper::RadosStriper::set_object_layout_stripe_unit
(unsigned int stripe_unit)
{
  // 由实现层检查非零和最小单位对齐。
  return rados_striper_impl->setObjectLayoutStripeUnit(stripe_unit);
}

// 设置同一对象组内的轮转宽度。
int libradosstriper::RadosStriper::set_object_layout_stripe_count
(unsigned int stripe_count)
{
  // 透传零宽度校验结果，不改变已有头属性。
  return rados_striper_impl->setObjectLayoutStripeCount(stripe_count);
}

// 指定每个底层对象的容量上限。
int libradosstriper::RadosStriper::set_object_layout_object_size
(unsigned int object_size)
{
  // 根据当前单元字节数检查整除关系。
  return rados_striper_impl->setObjectLayoutObjectSize(object_size);
}

// 按逻辑名获取单个属性，值写入调用方缓冲链。
int libradosstriper::RadosStriper::getxattr(const std::string& oid, const char *name, bufferlist& bl)
{
  // 实现层补齐零号后缀并返回属性长度或错误。
  return rados_striper_impl->getxattr(oid, name, bl);
}

// 将一条属性写入逻辑对象的头分片。
int libradosstriper::RadosStriper::setxattr(const std::string& oid, const char *name, bufferlist& bl)
{
  // 值按缓冲链长度传递，允许包含零字节。
  return rados_striper_impl->setxattr(oid, name, bl);
}

// 删除指定属性，保留同一对象上的其他键。
int libradosstriper::RadosStriper::rmxattr(const std::string& oid, const char *name)
{
  // 由实现定位头对象并透传底层删除状态。
  return rados_striper_impl->rmxattr(oid, name);
}

// 通过映射表返回过滤后的逻辑对象属性。
int libradosstriper::RadosStriper::getxattrs(const std::string& oid,
					     std::map<std::string, bufferlist>& attrset)
{
  // 布局、长度及锁键由实现层剔除。
  return rados_striper_impl->getxattrs(oid, attrset);
}

// 同步写入从逻辑偏移开始的指定字节数。
int libradosstriper::RadosStriper::write(const std::string& soid,
					 const bufferlist& bl,
					 size_t len,
					 uint64_t off)
{
  // 底层按实际布局拆分，正常路径等汇总和解锁后返回。
  return rados_striper_impl->write(soid, bl, len, off);
}

// 用整条缓冲链覆盖原有逻辑内容。
int libradosstriper::RadosStriper::write_full(const std::string& soid,
					      const bufferlist& bl)
{
  // 实现先截断再写入，旧尾部不会因短写而保留。
  return rados_striper_impl->write_full(soid, bl);
}

// 追加偏移由打开头对象时读到的长度确定。
int libradosstriper::RadosStriper::append(const std::string& soid,
					  const bufferlist& bl,
					  size_t len)
{
  // 传递追加字节数，由实现计算新末端。
  return rados_striper_impl->append(soid, bl, len);
}

// 异步定位写使用普通用户完成对象接收条带层结果。
int libradosstriper::RadosStriper::aio_write(const std::string& soid,
					     librados::AioCompletion *c,
					     const bufferlist& bl,
					     size_t len,
					     uint64_t off)
{
  // 传入完成实现指针，返回值反映准备与提交状态。
  return rados_striper_impl->aio_write(soid, c->pc, bl, len, off);
}

// 全量异步写仍有同步截断的前置步骤。
int libradosstriper::RadosStriper::aio_write_full(const std::string& soid,
						  librados::AioCompletion *c,
						  const bufferlist& bl)
{
  // 截断失败时直接返回错误，不会进入后续子写。
  return rados_striper_impl->aio_write_full(soid, c->pc, bl);
}

// 追加请求以长度作为增量，调用者无需指定偏移。
int libradosstriper::RadosStriper::aio_append(const std::string& soid,
					      librados::AioCompletion *c,
					      const bufferlist& bl,
					      size_t len)
{
  // 用户完成对象由内部写上下文关联到两路汇总通知。
  return rados_striper_impl->aio_append(soid, c->pc, bl, len);
}

// 同步读预留输出空间，供各对象按逻辑偏移切片。
int libradosstriper::RadosStriper::read(const std::string& soid,
					bufferlist* bl,
					size_t len,
					uint64_t off)
{
  // 清除旧链，避免复用过期的目标区间。
  bl->clear();
  // 按请求字节数分配，实际输出还受逻辑末尾限制。
  bl->push_back(buffer::create(len));
  // 等待分片重组后返回逻辑字节数或错误。
  return rados_striper_impl->read(soid, bl, len, off);
}

// 异步读使用调用方的输出链，需保持到回调完成。
int libradosstriper::RadosStriper::aio_read(const std::string& soid,
					    librados::AioCompletion *c,
					    bufferlist* bl,
					    size_t len,
					    uint64_t off)
{
  // 清除原结果，建立从零偏移开始的新接收区。
  bl->clear();
  // 在提交前一次分配全部请求空间，供子读共享。
  bl->push_back(buffer::create(len));
  // 这里只返回提交结果，最终长度由完成对象提供。
  return rados_striper_impl->aio_read(soid, c->pc, bl, len, off);
}

// 同步取得逻辑大小和头对象秒级修改时间。
int libradosstriper::RadosStriper::stat(const std::string& soid, uint64_t *psize, time_t *pmtime)
{
  // 大小来自专用属性，不能用头对象物理大小代替。
  return rados_striper_impl->stat(soid, psize, pmtime);
}

// 提交两项异步查询，输出地址须在查询完成前有效。
int libradosstriper::RadosStriper::aio_stat(const std::string& soid,
					    librados::AioCompletion *c,
					    uint64_t *psize,
					    time_t *pmtime)
{
  // 普通完成对象负责接收整批状态码。
  return rados_striper_impl->aio_stat(soid, c->pc, psize, pmtime);
}

// 同步状态接口的高精度版本保留纳秒字段。
int libradosstriper::RadosStriper::stat2(const std::string& soid, uint64_t *psize, struct timespec *pts)
{
  // 实现用同一逻辑大小属性配合高精度时间。
  return rados_striper_impl->stat2(soid, psize, pts);
}

// 异步查询逻辑长度及高精度修改时间。
int libradosstriper::RadosStriper::aio_stat2(const std::string& soid,
					    librados::AioCompletion *c,
					    uint64_t *psize,
					    struct timespec *pts)
{
  // 传入普通完成实现，由两项子查询共同决定通知时机。
  return rados_striper_impl->aio_stat2(soid, c->pc, psize, pts);
}

// 使用默认标志同步删除整个逻辑对象。
int libradosstriper::RadosStriper::remove(const std::string& soid)
{
  // 等待尾部处理并取得最终头对象删除结果。
  return rados_striper_impl->remove(soid);
}

// 异步删除先同步获取头对象独占锁。
int libradosstriper::RadosStriper::aio_remove(const std::string& soid,
					      librados::AioCompletion *c)
{
  // 实现层在尾部成功后才执行最后的删头操作。
  return rados_striper_impl->aio_remove(soid, c->pc);
}

// 带标志的同步删除沿用同一分片删除流程。
int libradosstriper::RadosStriper::remove(const std::string& soid, int flags)
{
  // 标志传到内部上下文，最终删头时使用。
  return rados_striper_impl->remove(soid, flags); 
}

// 带标志提交异步删除，执行结果由完成对象接收。
int libradosstriper::RadosStriper::aio_remove(const std::string& soid,
					      librados::AioCompletion *c,
					      int flags)
{
  // 条带实现保留标志用于头对象，尾部调用采用默认参数。
  return rados_striper_impl->aio_remove(soid, c->pc, flags);
}

// 将逻辑长度调整到指定字节数。
int libradosstriper::RadosStriper::trunc(const std::string& soid, uint64_t size)
{
  // 实现层在独占锁内选择缩短、保持或稀疏扩展。
  return rados_striper_impl->trunc(soid, size);
}

// 等待底层写及条带引用收尾，接口本身会阻塞。
int libradosstriper::RadosStriper::aio_flush()
{
  // 向调用者保留底层刷新可能返回的错误。
  return rados_striper_impl->aio_flush();
}

// 创建尚未登记请求、没有回调的汇总句柄。
libradosstriper::MultiAioCompletion* libradosstriper::RadosStriper::multi_aio_create_completion()
{
  // 新实现自带一份初始引用。
  MultiAioCompletionImpl *c = new MultiAioCompletionImpl;
  // 包装构造只保存指针，此处没有再次增加计数。
  return new MultiAioCompletion(c);
}

// 创建带可选完成和安全回调的汇总包装对象。
libradosstriper::MultiAioCompletion*
libradosstriper::RadosStriper::multi_aio_create_completion(void *cb_arg,
							   librados::callback_t cb_complete,
							   librados::callback_t cb_safe)
{
  MultiAioCompletionImpl *c;
  // 复用 C 工厂将同一实参分别绑定到非空回调。
  int r = rados_striper_multi_aio_create_completion(cb_arg, cb_complete, cb_safe, (void**)&c);
  // 包装前要求工厂成功，失败不会返回空包装。
  ceph_assert(r == 0);
  // 用工厂交出的实现指针构造外层对象。
  return new MultiAioCompletion(c);
}

///////////////////////////// C API //////////////////////////////

// 从池的 C 句柄创建能独立持有实现引用的条带句柄。
extern "C" int rados_striper_create(rados_ioctx_t ioctx,
				    rados_striper_t *striper)
{
  librados::IoCtx ctx;
  // 先把原有池上下文包装成 C++ 接口，复用其创建流程。
  librados::IoCtx::from_rados_ioctx_t(ioctx, ctx);
  libradosstriper::RadosStriper striperp;
  // 临时条带对象接收首份实现引用。
  int rc = libradosstriper::RadosStriper::striper_create(ctx, &striperp);
  // 仅成功时填写输出句柄，错误时保留原返回码。
  if (0 == rc)
    // 导出时增加引用，临时包装析构后实现仍然有效。
    libradosstriper::RadosStriper::to_rados_striper_t(striperp, striper);
  return rc;
}

// 销毁 C 句柄只归还导出时增加的一份引用。
extern "C" void rados_striper_destroy(rados_striper_t striper)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 其他句柄或异步上下文仍持有引用时实现继续存在。
  impl->put();
}

// 以字节设置新对象的默认条带单元。
extern "C" int rados_striper_set_object_layout_stripe_unit(rados_striper_t striper,
							   unsigned int stripe_unit)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 直接转交实现校验，错误时保留原值。
  return impl->setObjectLayoutStripeUnit(stripe_unit);
}

// 为默认布局指定每组轮转的对象数量。
extern "C" int rados_striper_set_object_layout_stripe_count(rados_striper_t striper,
							    unsigned int stripe_count)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 零宽度会由实现拒绝。
  return impl->setObjectLayoutStripeCount(stripe_count);
}

// 按字节设置单个底层对象的容量。
extern "C" int rados_striper_set_object_layout_object_size(rados_striper_t striper,
							   unsigned int object_size)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 当前条带单元决定可接受的容量倍数。
  return impl->setObjectLayoutObjectSize(object_size);
}

// 从字符数组复制指定长度，按逻辑偏移同步写入。
extern "C" int rados_striper_write(rados_striper_t striper,
				   const char *soid,
				   const char *buf,
				   size_t len,
				   uint64_t off)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 按字节数复制，不依赖字符串结束符。
  bl.append(buf, len);
  // 返回条带写状态，成功值不表示写入字节数。
  return impl->write(soid, bl, len, off);
}

// 把给定字节区间作为完整的新内容。
extern "C" int rados_striper_write_full(rados_striper_t striper,
					const char *soid,
					const char *buf,
					size_t len)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 复制整段输入，缓冲链长度就是覆盖后的目标长度。
  bl.append(buf, len);
  // 旧内容的清除和新内容写入分别执行。
  return impl->write_full(soid, bl);
}


// 按指定长度同步追加二进制数据。
extern "C" int rados_striper_append(rados_striper_t striper,
				    const char *soid,
				    const char *buf,
				    size_t len)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 复制输入以便按条带边界切分。
  bl.append(buf, len);
  // 追加起点由头对象的逻辑长度决定。
  return impl->append(soid, bl, len);
}

// 尝试直接读入调用者数组，重组后必要时再复制。
extern "C" int rados_striper_read(rados_striper_t striper,
				  const char *soid,
				  char *buf,
				  size_t len,
				  uint64_t off)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 静态缓冲借用数组，容量由调用者给出的字节数限定。
  bufferptr bp = buffer::create_static(len, buf);
  // 把借用的空间包装成可供分片定位的输出链。
  bl.push_back(bp);
  // 同步等待读结果组装完毕再检查实际存放位置。
  int ret = impl->read(soid, &bl, len, off);
  // 只有非负结果才允许把缓冲内容交给调用方。
  if (ret >= 0) {
    // 若结果超出目标容量则返回范围错误，避免越界复制。
    if (bl.length() > len)
      return -ERANGE;
    // 若结果已在原数组中就省掉额外复制。
    if (!bl.is_provided_buffer(buf))
      // 重组改用了其他存储时按实际链长复制回原数组。
      bl.begin().copy(bl.length(), buf);
    // 以最终输出链长度作为成功返回值。
    ret = bl.length();    // hrm :/
  }
  return ret;
}

// 用默认删除标志同步移除逻辑对象。
extern "C" int rados_striper_remove(rados_striper_t striper, const char* soid)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 透传包含头对象处理在内的删除结果。
  return impl->remove(soid);
}

// 把字节数作为新的绝对逻辑长度。
extern "C" int rados_striper_trunc(rados_striper_t striper, const char* soid, uint64_t size)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 按当前大小决定是否清理尾部或仅改长度属性。
  return impl->trunc(soid, size);
}

// 同步读取一个属性，目标数组容量由调用者提供。
extern "C" int rados_striper_getxattr(rados_striper_t striper,
				      const char *oid,
				      const char *name,
				      char *buf,
				      size_t len)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  object_t obj(oid);
  bufferlist bl;
  // 先从头对象取得完整属性值，再决定能否复制。
  int ret = impl->getxattr(oid, name, bl);
  // 读取错误原样返回，不改写输出数组。
  if (ret >= 0) {
    // 缓冲区太小时返回范围错误，不做部分复制。
    if (bl.length() > len)
      return -ERANGE;
    // 复制原始属性字节，不额外追加字符串结束符。
    bl.begin().copy(bl.length(), buf);
    // 成功时返回实际复制的字节数。
    ret = bl.length();
  }
  return ret;
}

// 设置可包含零字节的属性值。
extern "C" int rados_striper_setxattr(rados_striper_t striper,
				      const char *oid,
				      const char *name,
				      const char *buf,
				      size_t len)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  object_t obj(oid);
  bufferlist bl;
  // 按传入长度构造缓冲链，保留二进制内容。
  bl.append(buf, len);
  // 由实现层把逻辑名转换为属性所在的头对象名。
  return impl->setxattr(obj, name, bl);
}

// 按名称删除单个逻辑对象属性。
extern "C" int rados_striper_rmxattr(rados_striper_t striper,
				     const char *oid,
				     const char *name)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  object_t obj(oid);
  // 直接传递底层错误，缺失属性不会在这里被忽略。
  return impl->rmxattr(obj, name);
}

// 将已过滤的属性表保存在跨调用存活的迭代器内。
extern "C" int rados_striper_getxattrs(rados_striper_t striper,
				       const char *oid,
				       rados_xattrs_iter_t *iter)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  object_t obj(oid);
  // 分配与普通池属性枚举接口兼容的迭代器。
  librados::RadosXattrsIter *it = new librados::RadosXattrsIter();
  // 若未取得迭代器则返回内存不足。
  if (!it)
    return -ENOMEM;
  // 一次取回属性表，后续遍历无需重复访问头对象。
  int ret = impl->getxattrs(obj, it->attrset);
  // 枚举失败时回收尚未移交给调用者的迭代器。
  if (ret) {
    delete it;
    return ret;
  }
  // 从过滤后的第一项开始，空表的起点即终点。
  it->i = it->attrset.begin();
  // 成功后把释放责任交给调用方的结束遍历接口。
  *iter = it;
  return 0;
}

// 获取下一对属性名和值，长度以字节为单位。
extern "C" int rados_striper_getxattrs_next(rados_xattrs_iter_t iter,
					    const char **name,
					    const char **val,
					    size_t *len)
{
  // 复用普通属性迭代器的取值和推进逻辑。
  return rados_getxattrs_next(iter, name, val, len);
}

// 结束枚举并释放迭代器保存的属性数据。
extern "C" void rados_striper_getxattrs_end(rados_xattrs_iter_t iter)
{
  // 与普通池枚举使用相同的回收函数。
  return rados_getxattrs_end(iter);
}

// 同步读取逻辑长度及秒级修改时间。
extern "C" int rados_striper_stat(rados_striper_t striper,
				  const char* soid,
				  uint64_t *psize,
				  time_t *pmtime)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 通过实现层等待两项状态查询的合并结果。
  return impl->stat(soid, psize, pmtime);
}

// 以秒和纳秒接收头对象修改时间。
extern "C" int rados_striper_stat2(rados_striper_t striper,
				  const char* soid,
				  uint64_t *psize,
				  struct timespec *pmtime)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 使用高精度时间查询，逻辑长度仍以字节为单位。
  return impl->stat2(soid, psize, pmtime);
}

// 单独创建汇总句柄，和读写接口接收的普通完成句柄类型不同。
extern "C" int rados_striper_multi_aio_create_completion(void *cb_arg,
							 rados_callback_t cb_complete,
							 rados_callback_t cb_safe,
							 rados_striper_multi_completion_t *pc)
{
  // 初始引用随输出句柄交给调用者，当前仍可登记子请求。
  libradosstriper::MultiAioCompletionImpl *c = new libradosstriper::MultiAioCompletionImpl;
  // 完成函数可省略，提供时才绑定公共实参。
  if (cb_complete)
    c->set_complete_callback(cb_arg, cb_complete);
  // 安全函数独立可选，无需同时安装完成函数。
  if (cb_safe)
    c->set_safe_callback(cb_arg, cb_safe);
  // 输出实现本身的地址，释放时直接归还其引用。
  *pc = c;
  return 0;
}

// 阻塞到当前完成项计数为零，操作状态需另取。
extern "C" void rados_striper_multi_aio_wait_for_complete(rados_striper_multi_completion_t c)
{
  // 使用汇总对象自己的条件变量，未检查登记结束标志。
  ((libradosstriper::MultiAioCompletionImpl*)c)->wait_for_complete();
}

// 等待安全项归零，不推断底层应答次数。
extern "C" void rados_striper_multi_aio_wait_for_safe(rados_striper_multi_completion_t c)
{
  // 若从未登记安全项，等待条件一开始就成立。
  ((libradosstriper::MultiAioCompletionImpl*)c)->wait_for_safe();
}

// 非阻塞查询当前完成计数是否为零。
extern "C" int rados_striper_multi_aio_is_complete(rados_striper_multi_completion_t c)
{
  // 将实现返回的布尔快照转换成 C 接口整数。
  return ((libradosstriper::MultiAioCompletionImpl*)c)->is_complete();
}

// 判断是否仍有尚未报告的安全项。
extern "C" int rados_striper_multi_aio_is_safe(rados_striper_multi_completion_t c)
{
  // 返回真也不代表汇总结果没有错误。
  return ((libradosstriper::MultiAioCompletionImpl*)c)->is_safe();
}

// 等待完成项耗尽且相应回调槽已清空。
extern "C" void rados_striper_multi_aio_wait_for_complete_and_cb(rados_striper_multi_completion_t c)
{
  // 由同一把汇总锁保护计数和回调返回状态。
  ((libradosstriper::MultiAioCompletionImpl*)c)->wait_for_complete_and_cb();
}

// 等待安全通知及其整批回调退出。
extern "C" void rados_striper_multi_aio_wait_for_safe_and_cb(rados_striper_multi_completion_t c)
{
  // 不包含其他回调另外启动的异步对象操作。
  ((libradosstriper::MultiAioCompletionImpl*)c)->wait_for_safe_and_cb();
}

// 同时轮询完成计数和完成函数是否已清空。
extern "C" int rados_striper_multi_aio_is_complete_and_cb(rados_striper_multi_completion_t c)
{
  // 两个条件都成立才返回非零。
  return ((libradosstriper::MultiAioCompletionImpl*)c)->is_complete_and_cb();
}

// 轮询安全项及对应回调的结束状态。
extern "C" int rados_striper_multi_aio_is_safe_and_cb(rados_striper_multi_completion_t c)
{
  // 只检查安全一路，错误码由独立接口返回。
  return ((libradosstriper::MultiAioCompletionImpl*)c)->is_safe_and_cb();
}

// 获取汇总对象当前保留的结果。
extern "C" int rados_striper_multi_aio_get_return_value(rados_striper_multi_completion_t c)
{
  // 直接读取锁内快照，不隐含完成等待。
  return ((libradosstriper::MultiAioCompletionImpl*)c)->get_return_value();
}

// 释放创建接口交给调用者的汇总引用。
extern "C" void rados_striper_multi_aio_release(rados_striper_multi_completion_t c)
{
  // 尚有子请求引用时对象会继续存活。
  ((libradosstriper::MultiAioCompletionImpl*)c)->put();
}

// 条带异步写入口接收普通完成句柄，内部另建分片汇总对象。
extern "C" int rados_striper_aio_write(rados_striper_t striper,
				       const char* soid,
				       rados_completion_t completion,
				       const char *buf,
				       size_t len,
				       uint64_t off)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 复制输入字节，后续切片无需借用原字符数组。
  bl.append(buf, len);
  // 转交逻辑偏移和长度，此处成功只表示准备及提交未报错。
  return impl->aio_write(soid, (librados::AioCompletionImpl*)completion, bl, len, off);
}

// 异步追加由实现读取旧长度来确定起点。
extern "C" int rados_striper_aio_append(rados_striper_t striper,
					const char* soid,
					rados_completion_t completion,
					const char *buf,
					size_t len)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 按追加字节数复制输入，不扫描字符串结束符。
  bl.append(buf, len);
  // 普通完成句柄接收后续结果，直接返回值用于检查提交。
  return impl->aio_append(soid, (librados::AioCompletionImpl*)completion, bl, len);
}

// 以给定数组替换全部内容，截断阶段仍是同步的。
extern "C" int rados_striper_aio_write_full(rados_striper_t striper,
					    const char* soid,
					    rados_completion_t completion,
					    const char *buf,
					    size_t len)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  bufferlist bl;
  // 缓冲链只包含指定长度的数据。
  bl.append(buf, len);
  // 直接返回截断或提交阶段的状态。
  return impl->aio_write_full(soid, (librados::AioCompletionImpl*)completion, bl);
}

// 异步读借用输出数组，调用者需维持其有效直到读取结束。
extern "C" int rados_striper_aio_read(rados_striper_t striper,
				      const char *soid,
				      rados_completion_t completion,
				      char *buf,
				      size_t len,
				      uint64_t off)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 由字符数组重载把静态缓冲描述保存在普通完成对象中。
  return impl->aio_read(soid, (librados::AioCompletionImpl*)completion, buf, len, off);
}

// 通过普通完成句柄接收整个条带对象的删除结果。
extern "C" int rados_striper_aio_remove(rados_striper_t striper,
					const char* soid,
					rados_completion_t completion)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 加锁或提交可直接失败，受理后的执行状态由回调报告。
  return impl->aio_remove(soid, (librados::AioCompletionImpl*)completion);
}

// C 刷新入口阻塞等待，但没有错误码输出。
extern "C" void rados_striper_aio_flush(rados_striper_t striper)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 实现返回的刷新状态在这个无返回值接口中被丢弃。
  impl->aio_flush();
}

// 提交秒级状态查询，大小和时间输出需跨越异步调用。
extern "C" int rados_striper_aio_stat(rados_striper_t striper,
				      const char* soid,
				      rados_completion_t completion,
				      uint64_t *psize,
				      time_t *pmtime)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 把普通完成对象交给实现层合并两个底层查询。
  return impl->aio_stat(soid, (librados::AioCompletionImpl*)completion, psize, pmtime);
}

// 异步获取逻辑长度和纳秒精度的头对象时间。
extern "C" int rados_striper_aio_stat2(rados_striper_t striper,
				      const char* soid,
				      rados_completion_t completion,
				      uint64_t *psize,
				      struct timespec *pmtime)
{
  libradosstriper::RadosStriperImpl *impl = (libradosstriper::RadosStriperImpl *)striper;
  // 时间指针直接用于底层高精度查询，长度另由属性回调填写。
  return impl->aio_stat2(soid, (librados::AioCompletionImpl*)completion, psize, pmtime);
}
