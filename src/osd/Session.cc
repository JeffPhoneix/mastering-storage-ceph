// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PG.h"
#include "Session.h"

#include "common/debug.h"

#define dout_context cct
#define dout_subsys ceph_subsys_osd

using std::map;
using std::set;

// PG 分配编号后构造共享记录，两侧索引将引用同一个范围和状态。
Backoff::Backoff(spg_t pgid, PGRef pg, ceph::ref_t<Session> s,
                 uint64_t i,
                 const hobject_t& b, const hobject_t& e)
: RefCountedObject(g_ceph_context),
  pgid(pgid),
  id(i),
  pg(pg),
  // 接管传入的会话引用，解除或断连时再断开关联。
  session(std::move(s)),
  begin(b),
  end(e) {}

// 重置只拆除本会话的暂停记录，避免持会话索引锁反向等待 PG。
void Session::clear_backoffs()
{
  // 局部索引在解锁后继续持有所有待清理记录。
  map<spg_t,map<hobject_t,set<ceph::ref_t<Backoff>>>> ls;
  {
    // 与确认和 PG 主动移除互斥，一次取走当前整张表。
    std::lock_guard l(backoff_lock);
    // 交换后新查询只能看到会话上留下的空表或后续新增记录。
    ls.swap(backoffs);
    // 在同一临界区归零，使快速查询与新表一致。
    backoff_count = 0;
  }
  // 放开会话索引锁后，按分片和起点遍历旧表。
  for (auto& i : ls) {
    for (auto& p : i.second) {
      // 同一起点的每个编号都有独立的归属引用要清理。
      for (auto& b : p.second) {
	// 与 PG 解除路径串行，取得锁后重新检查两侧是否仍挂接。
	std::lock_guard l(b->lock);
	// PG 仍在时需要从它的索引中撤下这条记录。
	if (b->pg) {
	  ceph_assert(b->session == this);
	  // 尚挂在 PG 上的记录只可能在等确认或已确认。
	  ceph_assert(b->is_new() || b->is_acked());
	  // PG 可能已把记录取出准备解除，移除接口容许查找落空。
	  b->pg->rm_backoff(b);
	  // 摘除索引后断开两侧强引用，防止相互持有。
	  b->pg.reset();
	  b->session.reset();
	// PG 已先解除但仍挂着会话时，只剩等待确认的记录要收尾。
	} else if (b->session) {
	  ceph_assert(b->session == this);
	  ceph_assert(b->is_deleting());
	  // 连接已重置，无需再保留会话等客户端确认。
	  b->session.reset();
	}
      }
    }
  }
}

// 收到客户端暂停确认后，按当前状态保留或移除对应记录。
void Session::ack_backoff(
  CephContext *cct,
  spg_t pgid,
  uint64_t id,
  const hobject_t& begin,
  const hobject_t& end)
{
  // 持会话索引锁完成查找和删除，状态通过原子字段访问。
  std::lock_guard l(backoff_lock);
  auto p = backoffs.find(pgid);
  // 分片已清理时忽略迟到确认，不重新建立索引。
  if (p == backoffs.end()) {
    dout(20) << __func__ << " " << pgid << " " << id << " [" << begin << ","
	     << end << ") pg not found" << dendl;
    return;
  }
  // 确认按原始起点精确查找，不能用范围包含关系代替。
  auto q = p->second.find(begin);
  // 起点已移除时无需改动其他桶。
  if (q == p->second.end()) {
    dout(20) << __func__ << " " << pgid << " " << id << " [" << begin << ","
	     << end << ") begin not found" << dendl;
    return;
  }
  // 遍历同一起点的记录，用会话序号区分不同批次的暂停。
  for (auto i = q->second.begin(); i != q->second.end(); ++i) {
    Backoff *b = (*i).get();
    // 只有编号相同的通知才能推进这条记录的状态。
    if (b->id == id) {
      // 首次确认仅表示客户端已暂停，仍需等待 PG 解除。
      if (b->is_new()) {
	b->state = Backoff::STATE_ACKED;
	dout(20) << __func__ << " now " << *b << dendl;
      // 若 PG 先解除，迟到确认使会话侧可以移除这条记录。
      } else if (b->is_deleting()) {
	dout(20) << __func__ << " deleting " << *b << dendl;
	// 删除后裸指针可能失效，后续只维护计数和桶。
	q->second.erase(i);
	--backoff_count;
      }
      // 编号唯一，重复确认已确认的记录也在此结束。
      break;
    }
  }
  // 最后一条待确认记录移除后回收起点桶。
  if (q->second.empty()) {
    dout(20) << __func__ << " clearing begin bin " << q->first << dendl;
    p->second.erase(q);
    // 分片不再有暂停范围时也移除分片键。
    if (p->second.empty()) {
      dout(20) << __func__ << " clearing pg bin " << p->first << dendl;
      backoffs.erase(p);
    }
  }
  // 确认路径退出前检查计数和索引是否同时为空。
  ceph_assert(!backoff_count == backoffs.empty());
}

// PG 用返回值决定是否终止当前请求，命中暂停或断连都返回真。
bool Session::check_backoff(
  CephContext *cct, spg_t pgid, const hobject_t& oid, const Message *m)
{
  // 先查该分片中覆盖目标的暂停记录，包括尚未收到确认的记录。
  auto b = have_backoff(pgid, oid);
  // 命中时停止本次处理，不把请求转入映射等待队列。
  if (b) {
    dout(10) << __func__ << " session " << this << " has backoff " << *b
	     << " for " << *m << dendl;
    ceph_assert(!b->is_acked() || !g_conf()->osd_debug_crash_on_ignored_backoff);
    return true;
  }
  // we may race with ms_handle_reset.  it clears session->con before removing
  // backoffs, so if we see con is cleared here we have to abort this
  // request.
  // 重置先断连接再清表，即使没有查到暂停也要复查连接。
  if (!con) {
    dout(10) << __func__ << " session " << this << " disconnected" << dendl;
    return true;
  }
  // 仅表示通过本次暂停检查，后面还有 PG 状态与权限判断。
  return false;
}
