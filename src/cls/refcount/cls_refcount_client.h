// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

// cls_refcount_get 向写操作追加一份目标引用，同一标签只占一个键，src_tag 可指定源对象删除时使用的标签。
// cls_refcount_put 追加释放请求，最后一个键消失时删除整个对象，默认不启用通配回退。
// cls_refcount_set 追加全量替换请求，重复标签会合并，空列表会删除对象。
// 以上三个接口由调用方另行提交写操作，构造请求时没有服务端结果。
// cls_refcount_read 同步执行查询，成功时覆盖非空指针所指的列表，失败时返回负错误码并保留原列表。
// 开启 implicit_ref 后，缺属性的对象按一份空字符串标签处理，读取本身不写回该标签。
#ifndef CEPH_CLS_REFCOUNT_CLIENT_H
#define CEPH_CLS_REFCOUNT_CLIENT_H

#include <list>
#include <string>

#include "include/rados/librados_fwd.hpp"
#include "include/types.h"

/*
 * refcount objclass
 *
 * The refcount objclass implements a refcounting scheme that allows having multiple references
 * to a single rados object. The canonical way to use it is to add a reference and to remove a
 * reference using a specific tag. This way we ensure that refcounting operations are idempotent,
 * that is, a single client can only increase/decrease the refcount once using a single tag, so
 * any replay of operations (implicit or explicit) is possible.
 *
 * So, the regular usage would be to create an object, to increase the refcount. Then, when
 * wanting to have another reference to it, increase the refcount using a different tag. When
 * removing a reference it is required to drop the refcount (using the same tag that was used
 * for that reference). When the refcount drops to zero, the object is removed automatically.
 *
 * In order to maintain backwards compatibility with objects that were created without having
 * their refcount increased, the implicit_ref was added. Any object that was created without
 * having it's refcount increased (explicitly) is having an implicit refcount of 1. Since
 * we don't have a tag for this refcount, we consider this tag as a wildcard. So if the refcount
 * is being decreased by an unknown tag and we still have one wildcard tag, we'll accept it
 * as the relevant tag, and the refcount will be decreased.
 *
 * A get may pass src_tag, the tag the source object's delete will put. If the wildcard has no
 * owner and src_tag has no ref of its own, live or retired, src_tag becomes the owner and only
 * a put with that tag may drop the wildcard. Retired tags are dropped once the wildcard has
 * an owner or is gone, since a replayed put can no longer drop it.
 */

void cls_refcount_get(librados::ObjectWriteOperation& op, const std::string& tag, bool implicit_ref = false,
                      const std::string& src_tag = {});
void cls_refcount_put(librados::ObjectWriteOperation& op, const std::string& tag, bool implicit_ref = false);
void cls_refcount_set(librados::ObjectWriteOperation& op, std::list<std::string>& refs);
// these overloads which call io_ctx.operate() or io_ctx.exec() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()/exec()
#ifndef CLS_CLIENT_HIDE_IOCTX
int cls_refcount_read(librados::IoCtx& io_ctx, std::string& oid, std::list<std::string> *refs, bool implicit_ref = false);
#endif

#endif
