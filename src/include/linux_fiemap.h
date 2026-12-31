/*
 * FS_IOC_FIEMAP ioctl infrastructure.
 *
 * Some portions copyright (C) 2007 Cluster File Systems, Inc
 *
 * Authors: Mark Fasheh <mfasheh@suse.com>
 *          Kalpak Shah <kalpak.shah@sun.com>
 *          Andreas Dilger <adilger@sun.com>
 */
#ifndef _LINUX_FIEMAP_H
#define _LINUX_FIEMAP_H

#if defined(__linux__)
#include <linux/types.h>
#elif defined(__FreeBSD_)
#include <sys/types.h>
#endif

#include "include/int_types.h"

// 内核返回的一段文件映射，偏移和长度均以字节为单位。
struct fiemap_extent {
	// 从文件开头计算的逻辑起点，可用于定位文件内的空洞。
	__u64 fe_logical;  /* logical offset in bytes for the start of
			    * the extent from the beginning of the file */
	// 从设备起点计算的物理位置，使用前须核对位置是否已确定。
	__u64 fe_physical; /* physical offset in bytes for the start
			    * of the extent from the beginning of the disk */
	// 映射的字节跨度，逻辑起点加长度得到右开边界。
	__u64 fe_length;   /* length in bytes for this extent */
	// 保留内核接口规定的两个宽字段。
	__u64 fe_reserved64[2];
	// 每段单独报告位置、分配和数据布局状态。
	__u32 fe_flags;    /* FIEMAP_EXTENT_* flags for this extent */
	// 保留尾部空间，使数组中下一项的偏移符合接口布局。
	__u32 fe_reserved[3];
};

// 查询头和结果数组使用同一块由调用方提供的缓冲。
struct fiemap {
	// 查询从该文件逻辑字节位置开始，包含起点。
	__u64 fm_start;		/* logical offset (inclusive) at
				 * which to start mapping (in) */
	// 请求覆盖的字节长度，与输出数组容量分开指定。
	__u64 fm_length;	/* logical length of mapping which
				 * userspace wants (in) */
	// 输入请求选项，返回时也可携带标志反馈。
	__u32 fm_flags;		/* FIEMAP_FLAG_* flags for request (in/out) */
	// 返回映射段数，容量为零的计数查询不能据此访问数组。
	__u32 fm_mapped_extents;/* number of extents that were mapped (out) */
	// 输入可容纳的记录数，填零可先查询数量。
	__u32 fm_extent_count;  /* size of fm_extents array (in) */
	// 为接口扩展预留，构造请求时应置零。
	__u32 fm_reserved;
	// 零长尾数组不占头部大小，取明细时需另留各段的存储空间。
	struct fiemap_extent fm_extents[0]; /* array of mapped extents (out) */
};

// 全一的无符号偏移可用于请求覆盖到文件末尾。
#define FIEMAP_MAX_OFFSET	(~0ULL)

// 要求在查询映射前同步文件数据。
#define FIEMAP_FLAG_SYNC	0x00000001 /* sync file data before map */
// 切换到扩展属性树的映射。
#define FIEMAP_FLAG_XATTR	0x00000002 /* map extended attribute tree */

// 此接口列出的兼容请求位由同步和扩展属性选项组成。
#define FIEMAP_FLAGS_COMPAT	(FIEMAP_FLAG_SYNC | FIEMAP_FLAG_XATTR)

// 标记文件最后一段，数组填满本身不能证明已经到达末尾。
#define FIEMAP_EXTENT_LAST		0x00000001 /* Last extent in file. */
// 位置未知时不能直接采用物理偏移。
#define FIEMAP_EXTENT_UNKNOWN		0x00000002 /* Data location unknown. */
// 延迟分配尚未确定位置，同时带有位置未知标记。
#define FIEMAP_EXTENT_DELALLOC		0x00000004 /* Location still pending.
						    * Sets EXTENT_UNKNOWN. */
// 数据经过编码，不能把设备上的字节直接当作文件内容。
#define FIEMAP_EXTENT_ENCODED		0x00000008 /* Data can not be read
						    * while fs is unmounted */
// 文件系统负责加密该段数据。
#define FIEMAP_EXTENT_DATA_ENCRYPTED	0x00000080 /* Data is encrypted by fs.
						    * Sets EXTENT_NO_BYPASS. */
// 偏移可能不满足块对齐要求。
#define FIEMAP_EXTENT_NOT_ALIGNED	0x00000100 /* Extent offsets may not be
						    * block aligned. */
// 数据嵌在元数据内，不能按独占整块解释。
#define FIEMAP_EXTENT_DATA_INLINE	0x00000200 /* Data mixed with metadata.
						    * Sets EXTENT_NOT_ALIGNED.*/
// 多个文件共用块内空间，尾部可能不对齐。
#define FIEMAP_EXTENT_DATA_TAIL		0x00000400 /* Multiple files in block.
						    * Sets EXTENT_NOT_ALIGNED.*/
// 空间已分配但尚未写入，逻辑读取为零。
#define FIEMAP_EXTENT_UNWRITTEN		0x00000800 /* Space allocated, but
						    * no data (i.e. zero). */
// 返回段可能合并了多个底层映射。
#define FIEMAP_EXTENT_MERGED		0x00001000 /* File does not natively
						    * support extents. Result
						    * merged for efficiency. */
// 同一物理空间还被其他文件共享。
#define FIEMAP_EXTENT_SHARED		0x00002000 /* Space shared with other
						    * files. */

#endif /* _LINUX_FIEMAP_H */
