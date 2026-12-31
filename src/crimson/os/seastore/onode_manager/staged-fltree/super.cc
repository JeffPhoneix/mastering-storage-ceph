// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "super.h"
#include "node.h"

namespace crimson::os::seastore::onode {

// 在当前树内按事务对象身份查找已经绑定的根。
Ref<Node> RootNodeTrackerIsolated::get_root(Transaction& t) const
{
  auto iter = tracked_supers.find(&t);
  // 没有登记只说明需要访问后端，集合是否存在由后端判定。
  if (iter == tracked_supers.end()) {
    return nullptr;
  } else {
    // 入口必须已绑定根才能取得强引用，这里不会等待同一事务中尚未完成的加载。
    return iter->second->get_p_root();
  }
}

Ref<Node> RootNodeTrackerShared::get_root(Transaction&) const
{
  if (is_clean()) {
    return nullptr;
  } else {
    return tracked_super->get_p_root();
  }
}

}
