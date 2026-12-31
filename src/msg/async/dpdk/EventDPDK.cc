// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
  *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "common/errno.h"
#include "DPDKStack.h"
#include "EventDPDK.h"

#include "common/dout.h"
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_ms

#undef dout_prefix
#define dout_prefix *_dout << "DPDKDriver."

// 用户态管理器已随驱动构造，此处无需按事件数预分配。
int DPDKDriver::init(EventCenter *c, int nevent)
{
	return 0;
}

// 将本轮新增的读写兴趣交给管理器，与已有监听合并。
int DPDKDriver::add_event(int fd, int cur_mask, int add_mask)
{
	ldout(cct, 20) << __func__ << " add event fd=" << fd << " cur_mask=" << cur_mask
								 << " add_mask=" << add_mask << dendl;

	// 已提前激活的方向在登记时也有机会进入就绪队列。
	int r = manager.listen(fd, add_mask);
	// 描述符越界或槽位已关闭时管理器返回负值。
	if (r < 0) {
		lderr(cct) << __func__ << " add fd=" << fd << " failed. "
		           << cpp_strerror(-r) << dendl;
		// 这里对线程的 errno 取负，可能与管理器错误码不同，事件中心收到负值会终止。
		return -errno;
	}

	return 0;
}

// 按位撤销监听，管理器负责剔除已无匹配方向的待处理项。
int DPDKDriver::del_event(int fd, int cur_mask, int delmask)
{
	ldout(cct, 20) << __func__ << " del event fd=" << fd << " cur_mask=" << cur_mask
								 << " delmask=" << delmask << dendl;
	int r = 0;

	// 空掩码无需访问描述符表。
	if (delmask != EVENT_NONE) {
		// 撤销失败时保留管理器给出的错误码。
		if ((r = manager.unlisten(fd, delmask)) < 0) {
			lderr(cct) << __func__ << " delete fd=" << fd << " delmask=" << delmask
								 << " failed." << cpp_strerror(-r) << dendl;
			// 事件中心容许描述符已不存在，其他负值会触发终止。
			return r;
		}
	}
	return 0;
}

// 事件槽位由管理器分配描述符时扩展，驱动无需调整容量。
int DPDKDriver::resize_events(int newsize)
{
	return 0;
}

// 将用户态就绪队列转换为事件中心稍后逐项派发的记录。
int DPDKDriver::event_wait(std::vector<FiredFileEvent> &fired_events, struct timeval *tvp)
{
	// 每轮最多取 512 项，超出的项留在管理器中。
	int num_events = 512;
	int events[num_events];
  int masks[num_events];

	// 管理器当前只扫描已有通知，不按传入的超时时间休眠。
	int retval = manager.poll(events, masks, num_events, tvp);
	// 只有正数才有待填充的记录，事件中心调用前已清空输出。
	if (retval > 0) {
		fired_events.resize(retval);
		// 两个数组用相同下标配对，掩码是激活位与监听位的交集。
		for (int i = 0; i < retval; i++) {
			fired_events[i].fd = events[i];
			fired_events[i].mask = masks[i];
		}
	}
	// 事件中心以返回条数为界，再核对当前监听后调用读写回调。
	return retval;
}
