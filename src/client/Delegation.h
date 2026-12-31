// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef _CEPH_CLIENT_DELEGATION_H
#define _CEPH_CLIENT_DELEGATION_H

#include "common/Clock.h"
#include "common/Timer.h"
#include "include/cephfs/ceph_ll_client.h"

/* Commands for manipulating delegation state */
#ifndef CEPH_DELEGATION_NONE
# define CEPH_DELEGATION_NONE	0
# define CEPH_DELEGATION_RD	1
# define CEPH_DELEGATION_WR	2
#endif

/* Converts CEPH_DELEGATION_* to cap mask */
// 申请与撤权共用这份掩码，归还命令 NONE 由调用方单独分流。
int ceph_deleg_caps_for_type(unsigned type);

/*
 * A delegation is a container for holding caps on behalf of a client that
 * wants to be able to rely on them until recalled.
 */
// inode 按打开句柄保存委托，借助长期持有的 cap 引用支撑应用的缓存承诺。
class Delegation {
public:
  // 调用方先确认现有授权足够，再为这个句柄占用所需的能力位。
  Delegation(Fh *_fh, unsigned _type, ceph_deleg_cb_t _cb, void *_priv);
  // 从委托列表移除时负责撤销计时并归还当前类型的引用。
  ~Delegation();
  // 返回借用的句柄地址，供 inode 按同一打开实例匹配委托。
  Fh *get_fh() { return fh; }
  // 返回当前委托类型，读委托和写委托的冲突范围不同。
  unsigned get_type() { return type; }
  // 首次通知后时间戳非零，委托仍在列表中就表示归还尚未完成。
  bool is_recalled() { return !recall_time.is_zero(); }
  // 检查是否为写委托，供允许读委托继续存在的操作判断冲突。
  bool is_write_delegated() {
    return type == CEPH_DELEGATION_WR;
  }

  // 同一句柄重新申请时复用原记录，调用方须先排除正在召回的委托。
  void reinit(unsigned _type, ceph_deleg_cb_t _recall_cb, void *_priv);
  // skip_read 为真时只召回写委托，重复通知不会延长时限。
  void recall(bool skip_read);
private:
  // Filehandle against which it was acquired
  // 不持有句柄所有权，归还或关闭时须在句柄失效前移除委托。
  Fh				*fh;

  // opaque token that will be passed to the callback
  // 应用保管这块私有数据，召回时按原地址传回。
  void				*priv;

  // CEPH_DELEGATION_* type
  // 此类型决定析构时应归还哪一组 cap 引用。
  unsigned			type;

  // callback into application to recall delegation
  // 同步通知应用发起归还，回调返回后仍须等待委托被移除。
  ceph_deleg_cb_t		recall_cb;

  // time of first recall
  // 零值表示尚未召回，首次回调返回后才记录客户端时钟。
  utime_t			recall_time;

  // timer for unreturned delegations
  // 保存交给客户端定时器的事件地址，供归还时尝试取消。
  Context			*timeout_event;

  // 以客户端配置的秒数安排一次超时检查。
  void arm_timeout();
  // 只撤销尚在定时器队列中的事件。
  void disarm_timeout();
};

#endif /* _CEPH_CLIENT_DELEGATION_H */
