// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

//
#include "include/ceph_assert.h"

#include "common/RefCountedObj.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "common/valgrind.h"

namespace TOPNSPC::common {
// 只有最后一份引用已经归还的对象才应进入基类析构。
RefCountedObject::~RefCountedObject()
{
  // 直接删除仍被引用的对象会使其他持有者悬空。
  ceph_assert(nref == 0);
}

// 归还一份引用，仅由递减到零的线程触发动态析构。
void RefCountedObject::put() const {
  // 先保存上下文，减计数后另一线程可能随即释放最后一份引用。
  CephContext *local_cct = cct;
  // 使用原子递减自身返回的值判定是否负责删除，避免再次读取对象。
  auto v = --nref;
  if (local_cct) {
    lsubdout(local_cct, refs, 1) << "RefCountedObject::put " << this << " "
		   << (v + 1) << " -> " << v
		   << dendl;
  }
  // 唯一观察到本次递减结果为零的线程接管回收。
  if (v == 0) {
    ANNOTATE_HAPPENS_AFTER(&nref);
    ANNOTATE_HAPPENS_BEFORE_FORGET_ALL(&nref);
    // 经虚析构释放派生对象，此后不能再访问任何成员。
    delete this;
  } else {
    ANNOTATE_HAPPENS_BEFORE(&nref);
  }
}

// 从已有存活引用派生一份新引用。
void RefCountedObject::_get() const {
  // 原子增加持有数，业务字段仍需各自的同步保护。
  auto v = ++nref;
  // 新值必须大于一，禁止从零引用状态复活对象。
  ceph_assert(v > 1); /* it should never happen that _get() sees nref == 0 */
  if (cct) {
    lsubdout(cct, refs, 1) << "RefCountedObject::get " << this << " "
	     << (v - 1) << " -> " << v << dendl;
  }
}

}
