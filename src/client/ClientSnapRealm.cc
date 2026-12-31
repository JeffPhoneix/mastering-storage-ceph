// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ClientSnapRealm.h"
#include "common/Formatter.h"
#include "include/container_ios.h"

using std::set;
using std::vector;

// 合并当前域及父系快照，供后续对象写入携带同一份快照上下文。
void SnapRealm::build_snap_context()
{
  // 三个来源可能包含同一编号，先按编号去重并排序。
  set<snapid_t> snaps;
  // 序号从本域开始，即使本域的快照已全部删除也保留其更新进度。
  snapid_t max_seq = seq;

  // start with prior_parents?
  // 旧父域留下的编号已由 MDS 选好，无需再按当前父域的起点过滤。
  for (unsigned i=0; i<prior_parent_snaps.size(); i++)
    snaps.insert(prior_parent_snaps[i]);

  // current parent's snaps
  // 没有关联父域时，只合并历史记录和本域快照。
  if (pparent) {
    // 父域缓存也可能失效，先沿父链取得重建后的结果。
    const SnapContext& psnapc = pparent->get_snap_context();
    // 父域上下文已包含更上层继承的快照，逐个检查本次继承边界。
    for (unsigned i=0; i<psnapc.snaps.size(); i++)
      // 切换到当前父域时的编号也属于本域，早于它的编号不从这里继承。
      if (psnapc.snaps[i] >= parent_since)
	snaps.insert(psnapc.snaps[i]);
    // 即使没有编号通过筛选，父域更大的序号仍要传给写请求。
    if (psnapc.seq > max_seq)
      max_seq = psnapc.seq;
  }

  // my snaps
  // 本域直接创建的快照不受父域切换时间限制。
  for (unsigned i=0; i<my_snaps.size(); i++)
    snaps.insert(my_snaps[i]);

  // ok!
  // 保存两级序号的较大值，不能用幸存快照的最大编号代替。
  cached_snap_context.seq = max_seq;
  // 清掉旧列表再按去重后的数量预留空间，避免残留已删除的快照。
  cached_snap_context.snaps.resize(0);
  cached_snap_context.snaps.reserve(snaps.size());
  // 逆序遍历有序集合，使最新的快照编号排在上下文首位。
  for (set<snapid_t>::reverse_iterator p = snaps.rbegin(); p != snaps.rend(); ++p)
    cached_snap_context.snaps.push_back(*p);
}

void SnapRealm::dump(Formatter *f) const
{
  f->dump_stream("ino") << ino;
  f->dump_int("nref", nref);
  f->dump_stream("created") << created;
  f->dump_stream("seq") << seq;
  f->dump_stream("parent_ino") << parent;
  f->dump_stream("parent_since") << parent_since;

  f->open_array_section("prior_parent_snaps");
  for (vector<snapid_t>::const_iterator p = prior_parent_snaps.begin(); p != prior_parent_snaps.end(); ++p)
    f->dump_stream("snapid") << *p;
  f->close_section();
  f->open_array_section("my_snaps");
  for (vector<snapid_t>::const_iterator p = my_snaps.begin(); p != my_snaps.end(); ++p)
    f->dump_stream("snapid") << *p;
  f->close_section();

  f->open_array_section("children");
  for (set<SnapRealm*>::const_iterator p = pchildren.begin(); p != pchildren.end(); ++p)
    f->dump_stream("child") << (*p)->ino;
  f->close_section();
}
