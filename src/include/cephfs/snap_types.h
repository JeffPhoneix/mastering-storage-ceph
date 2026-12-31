// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * snap_types.h - Contains types associated with CephFS snapshots that needs
 * to be imported in Cython (Python bindings). Placing these types in ceph_fs.h
 * (where it was initially place) causes an Cython import error.
 *
 * LGPL-2.1 or LGPL-3.0
 */


/*
 * snapshot metadata operations
 *
 * XXX: DON'T FORGET to update cephfs.pyx if any changes are made to this enum.
 */
// Client 只接受下面四种用法，其他位组合在发往 MDS 前返回 -EINVAL。
enum {
        // allows both, snap MD create and update
	// 单独使用时既可新增键，也可覆盖该快照已有的同名值。
	CEPH_SNAP_MD_OP_CREATE    = (1 << 0),
        // when passed with CREATE, allows only snap MD create and rejects
        // update
	// 只能与 CREATE 一起用，MDS 发现键已存在就拒绝覆盖。
	CEPH_SNAP_MD_OP_EXCL      = (1 << 1),
	// 删除的是快照中的一项元数据，缺少该键时操作失败。
	CEPH_SNAP_MD_OP_REMOVE    = (1 << 2),
        // update only; fails if key is absent
	// 仅替换已有键的值，避免更新请求意外创建新键。
	CEPH_SNAP_MD_OP_UPDATE    = (1 << 3),
};
