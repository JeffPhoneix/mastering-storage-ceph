#ifndef FS_CEPH_IOCTL_H
#define FS_CEPH_IOCTL_H

#include "include/int_types.h"

#if defined(__linux__)
#include <linux/ioctl.h>
#include <linux/types.h>
#elif defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/ioctl.h>
#include <sys/types.h>
#endif

// Ceph 文件系统命令共用此类型号，具体操作由序号、方向和参数大小区分。
#define CEPH_IOCTL_MAGIC 0x97

/* just use u64 to align sanely on all archs */
// 用户态布局结构采用固定宽度，查询时只传递条带参数和数据池编号。
struct ceph_ioctl_layout {
	// 依次为每个条带单元的字节数、轮转对象数和单个对象的容量字节数。
	__u64 stripe_unit, stripe_count, object_size;
	// 对应文件布局的池编号，不能据此直接确定承载对象的 OSD。
	__u64 data_pool;
	// 保留此槽以维持结构大小，FUSE 查询分支未给它赋值。
	__s64 unused;
};

// 从已打开文件读取布局，这是本头文件中接入 fuse_ll_ioctl 的命令。
#define CEPH_IOC_GET_LAYOUT _IOR(CEPH_IOCTL_MAGIC, 1,		\
				   struct ceph_ioctl_layout)
// 向文件写入布局参数，当前 FUSE 分派表没有对应处理分支。
#define CEPH_IOC_SET_LAYOUT _IOW(CEPH_IOCTL_MAGIC, 2,		\
				   struct ceph_ioctl_layout)
// 目录布局策略有独立命令号，不能用查询布局的处理路径设置。
#define CEPH_IOC_SET_LAYOUT_POLICY _IOW(CEPH_IOCTL_MAGIC, 5,	\
				   struct ceph_ioctl_layout)

/*
 * Extract identity, address of the OSD and object storing a given
 * file offset.
 */
// 描述文件位置到对象和 OSD 的查询结果，当前 FUSE 入口未实现该查询。
struct ceph_ioctl_dataloc {
	// 文件内字节位置由调用方传入，接口允许结果覆盖该字段。
	__u64 file_offset;           /* in+out: file offset */
	// 相对目标对象起点的字节偏移。
	__u64 object_offset;         /* out: offset in object */
	// 文件布局中的对象序号，用来区分同一文件的不同对象。
	__u64 object_no;             /* out: object # */
	// 布局规定的对象大小，单位为字节。
	__u64 object_size;           /* out: object size */
	// 固定长度的对象名缓冲区，可与对象序号一起标识查询结果。
	char object_name[64];        /* out: object name */
	// 查询位置相对于所在块起点的字节数。
	__u64 block_offset;          /* out: offset in block */
	// 计算块内偏移所用的块长度，单位为字节。
	__u64 block_size;            /* out: block length */
	// 存储位置对应的 OSD 编号，与布局中的数据池编号分属不同层次。
	__s64 osd;                   /* out: osd # */
	// 保存该 OSD 的套接字地址，地址族由结果携带。
	struct sockaddr_storage osd_addr; /* out: osd address */
};

// 双向传递同一个位置结构，输入文件偏移并接收映射结果。
#define CEPH_IOC_GET_DATALOC _IOWR(CEPH_IOCTL_MAGIC, 3,	\
				   struct ceph_ioctl_dataloc)

// 此命令不携带结构参数，定义命令号本身不会让 FUSE 启用延迟一致性。
#define CEPH_IOC_LAZYIO _IO(CEPH_IOCTL_MAGIC, 4)

#endif
