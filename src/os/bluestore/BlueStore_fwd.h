// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPH_OSD_BLUESTORE_BLUESTORE_COMPONENTS_FWD_H
#define CEPH_OSD_BLUESTORE_BLUESTORE_COMPONENTS_FWD_H
#include <boost/intrusive_ptr.hpp>

namespace bluestore {
  // Types held by boost::intrusive_ptr below get their refcounting hooks
  // from hidden friends (Blob, Onode, SharedBlob) or from RefCountedObject
  // (OpSequencer). Neither is found until the type is complete, so declare
  // the hooks here for code that uses a *Ref before then.
  // 集合作为对象查找、缓存归属和事务排序的共同入口。
  struct Collection;
  // 事务和待回收列表通过此引用延长集合的存活期。
  typedef boost::intrusive_ptr<Collection> CollectionRef;
  // Blob 描述逻辑数据对应的物理布局及压缩、校验信息。
  struct Blob;
  // 映射和写计划可同时持有同一 Blob，替换映射时旧布局仍可访问。
  typedef boost::intrusive_ptr<Blob> BlobRef;
  // 在类型尚未完整定义处允许智能指针取得内存引用。
  void intrusive_ptr_add_ref(Blob *b);
  // 释放内存引用，物理区间引用另由映射变更维护。
  void intrusive_ptr_release(Blob *b);
  // 对象元数据节点承载逻辑映射和对象级缓冲空间。
  struct Onode;
  // 集合索引及在途事务都用此引用保持节点存活。
  typedef boost::intrusive_ptr<Onode> OnodeRef;
  // 取得节点时同步增加存活计数和用于缓存固定的计数。
  void intrusive_ptr_add_ref(Onode *o);
  // 释放时先检查是否可重入淘汰链，再判断是否销毁节点。
  void intrusive_ptr_release(Onode *o);
  // 集合内按对象标识索引已打开的元数据节点。
  struct OnodeSpace;
  // 多个集合可共用一个负责元数据淘汰的缓存分片。
  struct OnodeCacheShard;
  // 单段映射把对象字节范围关联到某个 Blob 内的位置。
  struct Extent;
  // 管理对象的有序逻辑映射及按需载入的分片。
  struct ExtentMap;
  // 被覆盖的旧映射保留原 Blob 信息，供回收估算与写收尾使用。
  struct OldExtent;
  // 共享数据的物理区间引用可由多个 Blob 共同维护。
  struct SharedBlob;
  // 持有共享记录的内存对象，允许事务稍后统一编码引用表。
  typedef boost::intrusive_ptr<SharedBlob> SharedBlobRef;
  // 智能指针取得共享记录时增加内存引用。
  void intrusive_ptr_add_ref(SharedBlob *b);
  // 最后一份引用释放时还需协调集合索引中的裸指针。
  void intrusive_ptr_release(SharedBlob *b);
  // 集合按共享编号查找已打开的记录，索引本身不持强引用。
  struct SharedBlobSet;
  // 一批对象事务从准备到最终回收共用的状态和资源。
  struct TransContext;
  // 聚合同一排序器的待执行延迟写及其设备完成事件。
  struct DeferredBatch;
  // 按集合约束提交次序和延迟写完成后的空间复用。
  class OpSequencer;
  // 在途事务持有排序器，避免集合移除后失去排队依据。
  typedef boost::intrusive_ptr<OpSequencer> OpSequencerRef;
  // 预先声明取引用入口，具体实现转交排序器的引用计数基类。
  inline void intrusive_ptr_add_ref(OpSequencer *o);
  // 预先声明释放入口，供只看见排序器声明的引用持有者使用。
  inline void intrusive_ptr_release(OpSequencer *o);
  // 串起参与延迟写调度的排序器，每个排序器另管自己的批次。
  struct deferred_osr_queue_t;
  // 记录一次对象写的布局选择、分配计划和旧映射。
  struct WriteContext;
  // 试算大写复用已有设备区间所需的补读和映射。
  struct BigDeferredWriteContext;
  // 估算覆盖压缩数据后搬迁剩余片段能节省多少分配单元。
  struct GarbageCollector;
  // 让普通事务和延迟批次分别接收设备完成事件。
  struct AioContext;
  struct printer;
}

#endif
