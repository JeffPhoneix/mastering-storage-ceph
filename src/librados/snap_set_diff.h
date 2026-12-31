// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef __CEPH_OSDC_SNAP_SET_DIFF_H
#define __CEPH_OSDC_SNAP_SET_DIFF_H

#include "include/common_fwd.h"
#include "include/rados/rados_types.hpp"
#include "include/interval_set.h"

// 按从旧到新的克隆链计算起止快照间可能变化的对象字节区间，调用方须提供全部输出存储。
// 先检查 whole_object，若为真则需按整对象处理，不能据空差集判断内容相同。
// 正常路径用 end_exists 区分空对象和缺失对象，存在时另给出末态字节数及所在克隆的快照上界。
void calc_snap_set_diff(CephContext *cct,
			const librados::snap_set_t& snap_set,
			librados::snap_t start, librados::snap_t end,
			interval_set<uint64_t> *diff, uint64_t *end_size,
			bool *end_exists, librados::snap_t *clone_end_snap_id,
			bool *whole_object);

#endif
