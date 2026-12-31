
#ifndef __LIBCEPHFSD_PROXY_H__
#define __LIBCEPHFSD_PROXY_H__

#include <string.h>
#include <errno.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>

// 握手主版本用于判断双方能否使用同一代理协议。
#define LIBCEPHFSD_MAJOR 0

// Legacy version without negotiation support
// 旧次版本直接进入请求阶段，不交换特性集合。
#define LIBCEPHFSD_MINOR 2
// Current version with negotiation support
// 此次版本在主连接上增加特性和协议版本协商。
#define LIBCEPHFSD_MINOR_NEG 3

// 服务端据此识别发起握手的代理库客户端。
#define LIBCEPHFS_LIB_CLIENT 0xe3e5f0e8 // 'ceph' xor 0x80808080

// 双方未指定其他地址时使用同一路径建立本地连接。
#define PROXY_SOCKET "/run/libcephfsd.sock"
// 此环境变量可覆盖默认套接字路径。
#define PROXY_SOCKET_ENV "LIBCEPHFSD_SOCKET"

// 以版本成员的大小确定对应协议头的发送字节数。
#define field_size(_type, _field) sizeof(((_type *)0)->_field)

// 按成员相对结构起点的字节偏移定位变长记录等内容。
#define offset_of(_type, _field) ((uintptr_t) & ((_type *)0)->_field)

// 从内嵌工作项或回调参数的地址找回所属对象。
#define container_of(_ptr, _type, _field) \
	((_type *)((uintptr_t)(_ptr) - offset_of(_type, _field)))

// 协商结果按位保存，调用方只检查已启用的能力。
enum {
	/* Support for asynchronous I/O operations, like
	 * ceph_ll_nonblocking_readv_writev and ceph_ll_nonblocking_fsync */
	// 此位允许提交非阻塞读写和同步请求。
	PROXY_FEAT_ASYNC_IO = 0x00000001,

	/* Support for embedding the user credentials inside the request itself
	 * instead of using ceph_userperm_new/ceph_userperm_destroy */
	// 启用后请求直接携带身份及附加组，省去独立权限句柄。
	PROXY_FEAT_EMBEDDED_PERMS = 0x00000002,

	/* Mask of all features requiring the asynchronous callback handling. */
	// 与此掩码相交才需要在握手后另建回调通道。
	PROXY_FEAT_ASYNC_CBK = 0x00000001,

	/* Mask of all supported/known features. */
	// 服务端用全部已知位声明支持范围，实际启用集合由握手确定。
	PROXY_FEAT_ALL = 0x00000003
};

// 管理器和实例池通过嵌入的链表节点组织对象。
struct _list;
typedef struct _list list_t;

// 监听端和挂载实例共享的运行设置。
struct _proxy_settings;
typedef struct _proxy_settings proxy_settings_t;

// 前置声明缓冲区操作类型，允许接口仅持有指针。
struct _proxy_buffer_ops;
typedef struct _proxy_buffer_ops proxy_buffer_ops_t;

// 缓冲区的内部布局不由此公共头规定。
struct _proxy_buffer;
typedef struct _proxy_buffer proxy_buffer_t;

// 输出回调以同一不透明对象作为参数。
struct _proxy_output;
typedef struct _proxy_output proxy_output_t;

struct _proxy_log_handler;
typedef struct _proxy_log_handler proxy_log_handler_t;

// 单条连接交给管理器登记的工作项。
struct _proxy_worker;
typedef struct _proxy_worker proxy_worker_t;

// 管理器跟踪运行中和等待回收的工作项。
struct _proxy_manager;
typedef struct _proxy_manager proxy_manager_t;

// 双方用链路对象保存主套接字和停止判断入口。
struct _proxy_link;
typedef struct _proxy_link proxy_link_t;

// 握手交换的各版本字段共同构成协商状态。
struct _proxy_link_negotiate;
typedef struct _proxy_link_negotiate proxy_link_negotiate_t;

// 主连接之外的通知通道由异步对象描述。
struct _proxy_async;
typedef struct _proxy_async proxy_async_t;

// 输出写入入口接收输出对象并返回整型状态。
typedef int32_t (*proxy_output_write_t)(proxy_output_t *);
// 输出已满时使用的独立回调签名。
typedef int32_t (*proxy_output_full_t)(proxy_output_t *);

typedef void (*proxy_log_callback_t)(proxy_log_handler_t *, int32_t, int32_t,
				     const char *);

// 工作线程以登记时的工作项为入口参数。
typedef void (*proxy_worker_start_t)(proxy_worker_t *);
// 管理器等待线程结束后调用可选的销毁函数。
typedef void (*proxy_worker_destroy_t)(proxy_worker_t *);

// 管理器把自身传给服务入口并取得运行结果。
typedef int32_t (*proxy_manager_start_t)(proxy_manager_t *);

// 接入回调接收监听链路、共享设置和新连接描述符。
typedef int32_t (*proxy_link_start_t)(proxy_link_t *, proxy_settings_t *,
				      int32_t);
// 链路等待被中断时据此判断是否应结束等待。
typedef bool (*proxy_link_stop_t)(proxy_link_t *);

// 双向循环链表使用相同结构表示表头和内嵌节点。
struct _list {
	// 沿此指针正向遍历，回到表头时结束。
	list_t *next;
	// 删除时通过前驱接回后继，无需从表头重新查找。
	list_t *prev;
};

// 设置中的字符串由外部持有，连接只借用其地址。
struct _proxy_settings {
	// 指定监听的本地套接字文件位置。
	const char *socket_path;
	// 配置副本使用的目录，监听期间保存解析后的路径。
	const char *work_dir;
	// 为真时跳过配置文件复制，直接使用给定路径。
	bool disable_copy;
};

#endif
