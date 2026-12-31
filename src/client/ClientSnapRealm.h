// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_SNAPREALM_H
#define CEPH_CLIENT_SNAPREALM_H

#include <iostream>
#include <set>
#include <vector>

#include "include/container_ios.h"
#include "include/types.h"
#include "common/snap_types.h"
#include "include/xlist.h"

struct Inode;

// 同一快照域内持有能力的 inode 共用一条父链及其派生的写入上下文。
struct SnapRealm {
  // 客户端按域根的 inode 号查找和复用此域。
  inodeno_t ino;
  // 由 Client 配对增减，归零时摘除父子关系并释放父域引用。
  int nref;
  // 域的创建序号用于拆分时判断 inode 是否已属于更新的域。
  snapid_t created;
  // MDS 通报的本域序号，合并祖先后上下文序号可能更大。
  snapid_t seq;
  
  // 记录 MDS 指定的父域编号，供更新时判断是否换父。
  inodeno_t parent;
  // 允许从现父域继承的最小快照编号，包含该值。
  snapid_t parent_since;
  // 保留改挂之前仍适用的历史快照。
  std::vector<snapid_t> prior_parent_snaps;  // snaps prior to parent_since
  // 本域直接拥有的快照编号，尚未合并祖先。
  std::vector<snapid_t> my_snaps;

  // 持有现父域的引用，换父时由 Client 先解除旧关联。
  SnapRealm *pparent;
  // 反向登记子域，父域变化时沿此集合向下清除缓存。
  std::set<SnapRealm*> pchildren;
  // 快照域元数据中的修改时间，供虚拟快照目录使用。
  utime_t last_modified;
  // 即使序号未推进，更大的属性变更值也会触发域信息更新。
  uint64_t change_attr;
  // 默认允许查找快照目录，收到域元数据后按其可见性判断。
  bool is_snapdir_visible = true;

private:
  // 缓存合并结果，序号为零时下次访问会重新计算。
  SnapContext cached_snap_context;  // my_snaps + parent snaps + past_parent_snaps
  friend std::ostream& operator<<(std::ostream& out, const SnapRealm& r);

public:
  // 域内持有能力的 inode 链表，新增快照时逐个保存旧上下文。
  xlist<Inode*> inodes_with_caps;

  // 先按编号建空域，引用计数由取得它的 Client 增加。
  explicit SnapRealm(inodeno_t i) :
    ino(i), nref(0), created(0), seq(0),
    pparent(NULL), last_modified(utime_t()), change_attr(0) { }

  // 根据当前父链和本域记录覆盖缓存。
  void build_snap_context();
  // 只清本域的派生值，后代由 Client 遍历失效。
  void invalidate_cache() {
    // 同时重置序号和编号列表，保留重建所需的原始记录。
    cached_snap_context.clear();
  }

  // 返回域内缓存的借用引用，跨域更新保存旧状态时需复制。
  const SnapContext& get_snap_context() {
    // 用序号判定是否重建，空列表也可以有有效的非零序号。
    if (cached_snap_context.seq == 0)
      // 首次访问或失效后按需合并父链。
      build_snap_context();
    return cached_snap_context;
  }

  void dump(Formatter *f) const;
};

inline std::ostream& operator<<(std::ostream& out, const SnapRealm& r) {
  return out << "snaprealm(" << r.ino << " nref=" << r.nref << " c=" << r.created << " seq=" << r.seq
	     << " parent=" << r.parent
	     << " my_snaps=" << r.my_snaps
	     << " cached_snapc=" << r.cached_snap_context
	     << " last_modified=" << r.last_modified
	     << " change_attr=" << r.change_attr
             << " is_snapdir_visible=" << r.is_snapdir_visible
	     << ")";
}

#endif
