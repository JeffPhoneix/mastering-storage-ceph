
#ifndef __LIBCEPHFSD_PROXY_REQUESTS_H__
#define __LIBCEPHFSD_PROXY_REQUESTS_H__

#include "include/cephfs/libcephfs.h"

#include "proxy.h"
#include "proxy_link.h"

/* Macros to add and get data from communication buffers. */

// 将调用方的缓冲区地址和字节数登记到下一槽，计数随之递增，数据仍由调用方持有。
#define CEPH_BUFF_ADD(_data, _ptr, _size)                             \
	do {                                                          \
		_data##_iov[_data##_count].iov_base = (void *)(_ptr); \
		_data##_iov[_data##_count].iov_len = (_size);         \
		_data##_count++;                                      \
	} while (0)

// 把长度先写入协议字段，再按该字段的值挂接数据段，使收发双方按相同长度划分载荷。
#define CEPH_DATA_ADD(_data, _field, _ptr, _size)           \
	do {                                                \
		(_data)._field = (_size);                   \
		CEPH_BUFF_ADD(_data, _ptr, (_data)._field); \
	} while (0)

// 非空指针连同结尾零字节一起发送，空串因此占一字节，空指针只写零长度。
#define CEPH_STR_ADD(_data, _field, _str)                                     \
	do {                                                                  \
		if ((_str) != NULL) {                                         \
			CEPH_DATA_ADD(_data, _field, _str, strlen(_str) + 1); \
		} else {                                                      \
			(_data)._field = 0;                                   \
		}                                                             \
	} while (0)

// 长度为零时还原空指针，其余情况沿用当前地址，下一段的起点由调用方另算。
#define CEPH_STR_GET(_data, _field, _ptr)   \
	({                                  \
		const void *__ptr = (_ptr); \
		if ((_data)._field == 0) {  \
			__ptr = NULL;       \
		}                           \
		__ptr;                      \
	})

// 将版本号拼成联合体成员名，取整个版本结构的字节数，包含公共头和对齐填充。
#define PROTO_VERSION_SIZE_EXPAND(_data, _ver) \
	field_size(__typeof__(_data), v##_ver)

// 先展开协议常量再拼接，使 PROXY_PROTOCOL_V0 对应成员 v0。
#define PROTO_VERSION_SIZE(_data, _ver) PROTO_VERSION_SIZE_EXPAND(_data, _ver)

// 协商版本达到指定值才改写首段长度，后续字符串和二进制段不随之改变。
#define PROTO_VERSION(_neg, _data, _ver) \
	do { \
		if ((_neg)->v2.protocol >= (_ver)) { \
			_data##_iov[0].iov_len = PROTO_VERSION_SIZE(_data, \
								    _ver); \
		} \
	} while (false)

// 为固定头额外预留一个槽，先登记 v0 布局，调用方给出的数量只覆盖附加段。
#define CEPH_DATA(_name, _data, _data_count)         \
	proxy_##_name##_##_data##_t _data;           \
	struct iovec _data##_iov[(_data_count) + 1]; \
	int32_t _data##_count = 0;                   \
	CEPH_BUFF_ADD(_data, &_data,                 \
		      PROTO_VERSION_SIZE(_data, PROXY_PROTOCOL_V0))

// 请求和应答各自维护向量及计数，读操作通常在应答侧预留数据缓冲区。
#define CEPH_REQ(_name, _req, _req_count, _ans, _ans_count) \
	CEPH_DATA(_name, _req, _req_count);                 \
	CEPH_DATA(_name, _ans, _ans_count)

// 完成通知只构造发送向量，由异步通道接收端匹配原调用。
#define CEPH_CBK(_name, _cbk, _cbk_count) \
	CEPH_DATA(_name, _cbk, _cbk_count)

// 发完请求才接收应答，返回值反映链路收发情况，业务结果另取应答头的 result。
#define CEPH_CALL(_sd, _op, _req, _ans)                                      \
	proxy_link_request((_sd), _op, _req##_iov, _req##_count, _ans##_iov, \
			   _ans##_count)

// 通知沿异步连接按请求格式单向发送，发送方不在这里等待回执。
#define CEPH_CALL_CBK(_sd, _op, _cbk) \
	proxy_link_req_send((_sd), _op, _cbk##_iov, _cbk##_count)

// 将操作结果写进应答头并发送已登记的各段，发送失败由服务循环收尾。
#define CEPH_RET(_sd, _res, _ans) \
	proxy_link_ans_send((_sd), (_res), _ans##_iov, _ans##_count)

// 请求头的操作号直接索引服务端分发表，新增操作应追加到末尾以保留旧编号。
enum {
	// 零号没有处理函数，服务端对表内空槽回复不支持该操作。
	LIBCEPHFSD_OP_NULL = 0,

	// 查询库版本与管理独立权限对象都可使用全局连接。
	LIBCEPHFSD_OP_VERSION,
	LIBCEPHFSD_OP_USERPERM_NEW,
	LIBCEPHFSD_OP_USERPERM_DESTROY,
	// 创建和释放代理挂载对象，实际挂载与卸载另有操作号。
	LIBCEPHFSD_OP_CREATE,
	LIBCEPHFSD_OP_RELEASE,
	// 配置操作区分读取配置文件、查询单项和写入单项。
	LIBCEPHFSD_OP_CONF_READ_FILE,
	LIBCEPHFSD_OP_CONF_GET,
	LIBCEPHFSD_OP_CONF_SET,
	// 初始化、选择文件系统和挂载分别应答，挂载根路径随挂载请求传入。
	LIBCEPHFSD_OP_INIT,
	LIBCEPHFSD_OP_SELECT_FILESYSTEM,
	LIBCEPHFSD_OP_MOUNT,
	LIBCEPHFSD_OP_UNMOUNT,
	// 低层查询区分文件系统统计、按名称查找、按编号取引用和获取挂载根。
	LIBCEPHFSD_OP_LL_STATFS,
	LIBCEPHFSD_OP_LL_LOOKUP,
	LIBCEPHFSD_OP_LL_LOOKUP_INODE,
	LIBCEPHFSD_OP_LL_LOOKUP_ROOT,
	// 归还节点引用与沿路径解析节点使用不同入口。
	LIBCEPHFSD_OP_LL_PUT,
	LIBCEPHFSD_OP_LL_WALK,
	// 工作目录操作使用挂载上下文，目录枚举还需要已打开的目录流。
	LIBCEPHFSD_OP_CHDIR,
	LIBCEPHFSD_OP_GETCWD,
	LIBCEPHFSD_OP_READDIR,
	LIBCEPHFSD_OP_REWINDDIR,
	// 打开已有节点与按名创建都可返回文件句柄，创建特殊节点只返回节点引用。
	LIBCEPHFSD_OP_LL_OPEN,
	LIBCEPHFSD_OP_LL_CREATE,
	LIBCEPHFSD_OP_LL_MKNOD,
	// 关闭使用文件句柄，改名使用两组父目录和名称。
	LIBCEPHFSD_OP_LL_CLOSE,
	LIBCEPHFSD_OP_LL_RENAME,
	// 定位、读取和写入都针对打开的文件，返回位置与读写字节数的编码不同。
	LIBCEPHFSD_OP_LL_LSEEK,
	LIBCEPHFSD_OP_LL_READ,
	LIBCEPHFSD_OP_LL_WRITE,
	// 硬链接指定已有节点，删除目录项只需父目录和名称。
	LIBCEPHFSD_OP_LL_LINK,
	LIBCEPHFSD_OP_LL_UNLINK,
	// 属性查询按所需字段取值，修改按掩码选取输入字段。
	LIBCEPHFSD_OP_LL_GETATTR,
	LIBCEPHFSD_OP_LL_SETATTR,
	// 空间分配携带文件区间，同步请求按句柄选择同步范围。
	LIBCEPHFSD_OP_LL_FALLOCATE,
	LIBCEPHFSD_OP_LL_FSYNC,
	// 扩展属性区分枚举名称、按名取值、设值和删除。
	LIBCEPHFSD_OP_LL_LISTXATTR,
	LIBCEPHFSD_OP_LL_GETXATTR,
	LIBCEPHFSD_OP_LL_SETXATTR,
	LIBCEPHFSD_OP_LL_REMOVEXATTR,
	// 读取链接使用节点句柄，创建链接传入名称和目标文本。
	LIBCEPHFSD_OP_LL_READLINK,
	LIBCEPHFSD_OP_LL_SYMLINK,
	// 目录流的打开与释放独立于目录项的创建和删除。
	LIBCEPHFSD_OP_LL_OPENDIR,
	LIBCEPHFSD_OP_LL_MKDIR,
	LIBCEPHFSD_OP_LL_RMDIR,
	LIBCEPHFSD_OP_LL_RELEASEDIR,
	// 查询挂载权限仅适用于使用远端权限句柄的连接。
	LIBCEPHFSD_OP_MOUNT_PERMS,
	// 异步读和写共享提交入口，方向由请求中的 write 指定。
	LIBCEPHFSD_OP_LL_NONBLOCKING_RW,
	// 密钥操作以挂载为范围，策略和加密状态操作还指定节点。
	LIBCEPHFSD_OP_ADD_FSCRYPT_KEY,
	LIBCEPHFSD_OP_REMOVE_FSCRYPT_KEY,
	LIBCEPHFSD_OP_GET_FSCRYPT_KEY_STATUS,
	LIBCEPHFSD_OP_LL_SET_FSCRYPT_POLICY_V2,
	LIBCEPHFSD_OP_LL_GET_FSCRYPT_POLICY_V2,
	LIBCEPHFSD_OP_LL_IS_ENCRYPTED,
	// 异步同步单独按节点提交，批量读目录则按对端支持的操作号选择。
	LIBCEPHFSD_OP_LL_NONBLOCKING_FSYNC,
	LIBCEPHFSD_OP_BATCH_READDIR,

	/* Add more operations above this comment. */

	// 此值是分发表长度，达到该值的操作号由服务端以 ENOSYS 拒绝。
	LIBCEPHFSD_OP_TOTAL_OPS
};

// 异步接收线程使用独立编号表，同一数字在普通连接上可能表示另一种操作。
enum {
	// 零号回调未注册，接收端将其视为不支持的通知。
	LIBCEPHFSD_CBK_NULL = 0,
	// 读写通知可能携带读出的数据，同步通知只传关联标识和结果。
	LIBCEPHFSD_CBK_LL_NONBLOCKING_RW,
	LIBCEPHFSD_CBK_LL_NONBLOCKING_FSYNC,

	/* Add more callbacks above this comment. */

	// 接收端先按此上界检查编号，再检查对应槽是否注册。
	LIBCEPHFSD_CBK_TOTAL_OPS
};

// 同一段存储的解释取决于协商的嵌入权限特性，不能按附加组数量判断。
typedef union {
	// 未启用嵌入时传回服务端生成的权限句柄，由服务端用全局校验信息还原。
	uint64_t ptr;
	struct {
		// 启用嵌入时直接传调用者的用户号和主组号，附加组数组另随载荷发送。
		uint32_t uid;
		uint32_t gid;
	};
} embedded_perms_t;

// 三个包装宏分别标出请求、应答和通知的字段列表，展开时保留其中的版本参数。
#define PROTO_REQ(_fields...) _fields
#define PROTO_ANS(_fields...) _fields
#define PROTO_CBK(_fields...) _fields

// 将新增字段放在版本名之前，便于递归时把旧字段直接接到新字段前面。
#define PROTO_VER(_name, _fields) _fields, _name

// 有名称时生成版本成员，名称为空时生成可直接访问字段的匿名结构。
#define PROTO_STRUCT(_name, _fields) \
	struct { \
		_fields \
	} _name;

// 版本槽未使用时吞掉后续结构参数，避免声明空的版本成员。
#define PROTO_VOID(_a...)

// 版本名缺省时预处理器会省去前面的逗号，使第三个参数从 PROTO_STRUCT 变为 PROTO_VOID。
#define PROTO_STRUCT_COND_SELECT(_a, _b, _c, _d...) _c

/* This macro outputs a version structure only if the "name" is present.
 * Otherwise it returns empty.
 *
 * Following this macro call, it's expected to find the normal arguments for
 * a PROTO_STRUCT() macro.
 *
 * Example: PROTO_STRUCT_COND(name)(name, fields) */
// 只为显式给出的版本名生成具名视图。
#define PROTO_STRUCT_COND(_name...) \
	PROTO_STRUCT_COND_SELECT(, ## _name, PROTO_STRUCT, PROTO_VOID)

/* These macros are prepared to create up to 4 version structures. If more are
 * needed, just create a PROTO_BUILD_5 similar to PROTO_BUILD_4 and call it
 * from PROTO_TYPE.
 *
 * The last version of the structure is also declared as an anonymous
 * substructure to make access to the fields safer and cleaner.
 *
 * This approach is needed to be able to define full structures for each
 * protocol version (i.e. v1 structure also contains all fields from v0), but
 * without having to explicitly write them in the protocol definitions. This
 * prevents a lot of copy&paste, it's less error prone, and makes the protocol
 * extensions cleaner. */
// 递归结束时再暴露一份包含全部累积字段的匿名视图。
#define PROTO_BUILD_1(_fields, _name) \
	PROTO_STRUCT_COND(_name)(_name, _fields) \
	PROTO_STRUCT(,_fields)

// 保留当前版本，再把本版字段作为下一版布局的前缀。
#define PROTO_BUILD_2(_fields, _name, _more...) \
	PROTO_STRUCT_COND(_name)(_name, _fields) \
	PROTO_BUILD_1(_fields _more,)

// 将已经累积的字段继续传给剩余两个版本槽。
#define PROTO_BUILD_3(_fields, _name, _more...) \
	PROTO_STRUCT_COND(_name)(_name, _fields) \
	PROTO_BUILD_2(_fields _more,)

// 从首版开始展开，未提供的版本槽不会产生额外的具名成员。
#define PROTO_BUILD_4(_fields, _name, _more...) \
	PROTO_STRUCT_COND(_name)(_name, _fields) \
	PROTO_BUILD_3(_fields _more,)

// 各版本视图共用起始地址，线上只传选中版本所占的字节。
#define PROTO_TYPE(_name, _fields...) \
	typedef union { PROTO_BUILD_4(_fields) } _name

// 同一接口生成两种类型，请求头承载操作号，应答头承载处理结果。
#define PROTO_CALL(_name, _req, _ans) \
	PROTO_TYPE(proxy_##_name##_req_t, proxy_link_req_t header; _req); \
	PROTO_TYPE(proxy_##_name##_ans_t, proxy_link_ans_t header; _ans)

// 回调复用请求头的操作号与长度字段，在异步连接上按回调表解码。
#define PROTO_NOTIFY(_name, _cbk) \
	PROTO_TYPE(proxy_##_name##_cbk_t, proxy_link_req_t header; _cbk)

/* Declaration of types used to transfer requests and answers. */

// 版本查询只发公共头，客户端缓存返回的库版本供后续查询。
PROTO_CALL(ceph_version,
	PROTO_REQ(
		PROTO_VER(v0,
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 三个整数分别给出主版本、次版本和补丁号，调用者可独立读取。
			int32_t major;
			int32_t minor;
			int32_t patch;
			// 版本文本在应答附加段中，长度包括字符串结束符。
			int16_t text;
		)
	)
);

// 未协商嵌入权限时才向守护进程申请权限对象，否则客户端在本地保存身份。
PROTO_CALL(ceph_userperm_new,
	PROTO_REQ(
		PROTO_VER(v0,
			// 用户号和主组号构成基础身份，主组不占用附加组计数。
			uint32_t uid;
			uint32_t gid;
			// 这里按组计数，随后发送的数组占 groups 乘以 sizeof(gid_t) 个字节。
			uint32_t groups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 创建成功才返回可跨挂载请求使用的权限句柄，分配失败只回错误头。
			uint64_t userperm;
		)
	)
);

// 在全局连接上归还远端权限对象，本地嵌入对象由客户端直接释放。
PROTO_CALL(ceph_userperm_destroy,
	PROTO_REQ(
		PROTO_VER(v0,
			// 服务端校验创建时返回的句柄后才销毁对应的权限对象。
			uint64_t userperm;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 创建代理挂载上下文，后续配置和挂载操作都引用这次返回的对象。
PROTO_CALL(ceph_create,
	PROTO_REQ(
		PROTO_VER(v0,
			// 客户端标识字符串的字节数，零长度向服务端表示未指定标识。
			int16_t id;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 句柄由服务端按当前连接编码，客户端保存它供后续请求填入 cmount。
			uint64_t cmount;
		)
	)
);

// 释放指定的代理挂载上下文，结果由公共应答头返回。
PROTO_CALL(ceph_release,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 服务端为指定挂载读取配置文件，客户端只发送路径列表。
PROTO_CALL(ceph_conf_read_file,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 路径列表包含结尾零字节，零长度时还原为空指针。
			uint16_t path;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在指定挂载上查询单个配置项，值通过应答附加段返回。
PROTO_CALL(ceph_conf_get,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 调用方可接收的字节数限制服务端取值缓冲区的大小。
			uint32_t size;
			// 配置项名称在请求头之后，长度包含结束符。
			uint16_t option;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 成功时记录实际回传的配置值字节数，包含结束符。
			uint16_t value;
		)
	)
);

// 对该挂载设置配置项，载荷依次存放名称和值。
PROTO_CALL(ceph_conf_set,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 两个长度各自包含结束符，按名称长度跳过第一段即可定位值。
			uint16_t option;
			uint16_t value;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 初始化先前创建的挂载上下文，无需附加数据。
PROTO_CALL(ceph_init,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 为挂载选择文件系统，名称随请求传递。
PROTO_CALL(ceph_select_filesystem,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 文件系统名称的字节数决定是否向选择接口传入空指针。
			uint16_t fs;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在指定上下文中挂载，服务端据此建立该客户端可见的根目录。
PROTO_CALL(ceph_mount,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 根路径跟在固定头后，零长度表示未传路径。
			uint16_t root;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 卸载由 cmount 标识的挂载，释放上下文另走 release。
PROTO_CALL(ceph_unmount,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 服务端校验挂载和节点句柄后查询统计量，成功时另附 statvfs 结构。
PROTO_CALL(ceph_ll_statfs,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t inode;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 按父目录和单个名称查找，服务端把挂载根下的上级目录请求限制在根内。
PROTO_CALL(ceph_ll_lookup,
	PROTO_REQ(
		PROTO_VER(v0,
			// 挂载限定查找范围，权限联合体按该连接协商的特性解释。
			uint64_t cmount;
			embedded_perms_t userperm;
			// 父节点使用服务端返回的句柄，不能直接填文件系统节点号。
			uint64_t parent;
			// want 指定所需的 statx 字段，flags 控制查询行为。
			uint32_t want;
			uint32_t flags;
			// 按含结束符的名称长度跳过首段，余下位置才是嵌入权限的附加组。
			uint16_t name;
		),
		PROTO_VER(v1,
			// v1 追加组数，未嵌入时填零，嵌入身份也可能没有附加组。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 成功时固定头返回节点句柄，另一个应答段写入 ceph_statx。
			uint64_t inode;
		)
	)
);

// 用文件系统节点号换取当前连接可引用的节点句柄。
PROTO_CALL(ceph_ll_lookup_inode,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 这里传入实际节点号，无需先拥有该节点的远端句柄。
			struct inodeno_t ino;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 返回值经服务端编码，可作为后续低层操作的 inode 参数。
			uint64_t inode;
		)
	)
);

// 服务端为挂载时缓存的根节点增加引用，以保留代理挂载的根视图。
PROTO_CALL(ceph_ll_lookup_root,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 该根句柄对应当前挂载的根，可能与底层客户端的根不同。
			uint64_t inode;
		)
	)
);

// 按挂载和节点句柄归还一次低层节点引用，打开的文件句柄另行关闭。
PROTO_CALL(ceph_ll_put,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t inode;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 代理按挂载视图和调用者身份解析整条路径，返回末端节点及属性。
PROTO_CALL(ceph_ll_walk,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			// 属性掩码和查询标志随路径一起传给代理的路径解析函数。
			uint32_t want;
			uint32_t flags;
			// 路径字节数用于定位随后的附加组数组，v1 才带数组元素数。
			uint16_t path;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 节点句柄放在固定应答中，属性通过独立缓冲区接收。
			uint64_t inode;
		)
	)
);

// 切换该挂载的工作目录，客户端仅在远端成功后替换本地路径缓存。
PROTO_CALL(ceph_chdir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 请求携带目标路径的字节数，字符串本身位于附加段。
			uint16_t path;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 服务端保留工作目录查询协议，当前代理的 ceph_getcwd 直接读取本地缓存。
PROTO_CALL(ceph_getcwd,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 若走此协议，应答以该长度标明附带的工作目录字符串。
			uint16_t path;
		)
	)
);

// 对端不支持批量操作时，客户端按目录流逐项读取。
PROTO_CALL(ceph_readdir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 目录流句柄记录遍历位置，来自打开目录的应答。
			uint64_t dir;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 到达目录末尾时为真，否则从附加段取下一条目录记录。
			bool eod;
		)
	)
);

// 重置指定目录流的位置，成功后客户端丢弃未消费的批次并清除末尾标记。
PROTO_CALL(ceph_rewinddir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t dir;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在指定挂载下以调用者权限打开已有节点，服务端校验节点句柄后才调用低层接口。
PROTO_CALL(ceph_ll_open,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// 打开标志决定访问方式，附加组在支持 v1 的请求中另行计数。
			int32_t flags;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 返回的文件句柄供读写、定位和关闭使用，节点引用仍独立管理。
			uint64_t fh;
		)
	)
);

// 在父目录中按名创建并打开文件，成功后同时交回节点引用和文件句柄。
PROTO_CALL(ceph_ll_create,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 服务端以该身份在指定父目录下执行创建。
			embedded_perms_t userperm;
			uint64_t parent;
			// mode 给出新文件权限，oflags 指定打开方式。
			mode_t mode;
			int32_t oflags;
			// want 和 flags 控制返回的节点属性，与打开标志分开传递。
			uint32_t want;
			uint32_t flags;
			// 名称先于附加组发送，v1 记录名称之后的组元素数。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 固定应答同时携带两个句柄，属性写入独立的 statx 缓冲区。
			uint64_t inode;
			uint64_t fh;
		)
	)
);

// 使用挂载和调用者权限在指定父目录下创建节点，无需打开文件。
PROTO_CALL(ceph_ll_mknod,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t parent;
			// mode 指定节点类型及权限，创建设备节点时 rdev 提供设备号。
			mode_t mode;
			dev_t rdev;
			// 查询掩码和标志决定随新节点返回的属性。
			uint32_t want;
			uint32_t flags;
			// 先按名称字节数定位组数组，再按 v1 的组数构造临时身份。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 成功返回节点句柄和附带的属性，后续打开还需单独请求。
			uint64_t inode;
		)
	)
);

// 在所属挂载上关闭打开时返回的 fh，结果通过公共应答头传回。
PROTO_CALL(ceph_ll_close,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t fh;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 同一次改名在一个挂载和调用者身份下解析源、目标两个目录项。
PROTO_CALL(ceph_ll_rename,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			// 两个父节点句柄分别限定原名和新名的查找目录，允许跨目录移动。
			uint64_t old_parent;
			uint64_t new_parent;
			// 载荷依次放原名、新名和可选的附加组，两个名称长度均包含结束符。
			uint16_t old_name;
			uint16_t new_name;
		),
		PROTO_VER(v1,
			// 跳过两个名称后按此元素数读取调用者的附加组。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 调整指定挂载下打开文件的位置，位置值单独放入应答字段。
PROTO_CALL(ceph_ll_lseek,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t fh;
			// whence 选择定位基准，offset 给出相对该基准的有符号字节偏移。
			off_t offset;
			int32_t whence;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 成功返回新的文件位置，定位失败则通过公共结果传递负错误码。
			off_t offset;
		)
	)
);

// 服务端按挂载和文件句柄读取，成功应答只附上实际读出的字节。
PROTO_CALL(ceph_ll_read,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t fh;
			// 偏移以文件字节为单位，条带和对象位置由下层客户端换算。
			int64_t offset;
			// 这是请求上限，短读时以应答头的结果为准，零字节无需接收载荷。
			uint64_t len;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 将已打开文件的写入区间交给底层客户端，应答头返回写入字节数或错误。
PROTO_CALL(ceph_ll_write,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t fh;
			// 起点是文件偏移，代理无需把数据预先切分到各个对象。
			int64_t offset;
			// 写入数据紧随请求头，占 len 字节，写入返回并不保证缓存已刷到存储端。
			uint64_t len;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 以指定身份为已有节点在目标父目录下增加一个硬链接。
PROTO_CALL(ceph_ll_link,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			// inode 指向已有节点，parent 指向将容纳新名称的目录。
			uint64_t inode;
			uint64_t parent;
			// 名称字节数划定新目录项名称与 v1 附加组数组的边界。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 按挂载、调用者和父目录定位待删除的名称，无需传入目标节点句柄。
PROTO_CALL(ceph_ll_unlink,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t parent;
			// 名称含结束符，后续可选的组数组按 ngroups 个元素解释。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 以给定权限查询挂载中的指定节点，属性通过应答附加段返回。
PROTO_CALL(ceph_ll_getattr,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// want 选择属性字段，flags 指定查询方式，服务端将两者传给低层接口。
			uint32_t want;
			uint32_t flags;
		),
		PROTO_VER(v1,
			// 请求没有名称前缀，嵌入身份的组数组从载荷起点开始。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在指定挂载下按调用者身份修改节点属性。
PROTO_CALL(ceph_ll_setattr,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// mask 选择输入 statx 中要应用的字段，结构本身作为请求数据发送。
			int32_t mask;
		),
		PROTO_VER(v1,
			// 客户端在 statx 后追加这些附加组，计数只包含组元素。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 对打开的文件执行区间空间操作，服务端先校验挂载与文件句柄。
PROTO_CALL(ceph_ll_fallocate,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t fh;
			// 起始偏移和区间长度都以字节计，不能将 length 当作结束位置。
			int64_t offset;
			int64_t length;
			// 操作模式随区间原样交给 ceph_ll_fallocate。
			int32_t mode;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 对挂载中的文件句柄发起同步，调用结果直接写回应答头。
PROTO_CALL(ceph_ll_fsync,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t fh;
			// 非零时请求数据同步，零时请求完整文件同步。
			int32_t dataonly;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 以指定身份枚举节点的扩展属性名，长度查询无需接收列表内容。
PROTO_CALL(ceph_ll_listxattr,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// 接收缓冲区按字节计，传零只查询所需容量。
			size_t size;
		),
		PROTO_VER(v1,
			// 只有嵌入权限时才从请求载荷取出这些附加组。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 成功时回传列表字节数，即使请求容量为零也可据此分配缓冲区。
			size_t size;
		)
	)
);

// 在当前挂载内按调用者身份读取节点上的单个扩展属性。
PROTO_CALL(ceph_ll_getxattr,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// 容量为零时仅从公共结果取得值长度，有空间时才附带值字节。
			size_t size;
			// 跳过属性名及结束符后，才是 v1 记录的附加组数据。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 使用指定权限向节点写入扩展属性，载荷按名称、值和附加组排列。
PROTO_CALL(ceph_ll_setxattr,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// 值按二进制字节数截取，其中的零字节不会截断内容。
			size_t size;
			// 设置标志约束属性的创建或替换行为。
			int32_t flags;
			// 名称长度决定值的起点，再跨过 size 字节才能按 ngroups 取组。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 从指定节点移除一个属性，服务端按挂载和调用者权限执行。
PROTO_CALL(ceph_ll_removexattr,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// 请求只携带属性名和可选组数组，跳过名称后无需再跳过属性值。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 以调用者身份读取符号链接节点的目标，调用方按容量预留应答空间。
PROTO_CALL(ceph_ll_readlink,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
			// 服务端将读取上限限制在自身缓冲区容量以内，单位为字节。
			size_t size;
		),
		PROTO_VER(v1,
			// 嵌入权限时请求数据从附加组开始，链接内容来自节点。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在指定挂载的父目录下按给定身份创建符号链接。
PROTO_CALL(ceph_ll_symlink,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t parent;
			// 属性掩码和查询标志用于取得新链接自身的属性。
			uint32_t want;
			uint32_t flags;
			// 第一个字符串指定父目录中的新名称，第二个字符串保存链接目标文本。
			uint16_t name;
			uint16_t target;
		),
		PROTO_VER(v1,
			// 服务端依次跨过两个字符串后取出这些附加组。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 服务端成功时在固定头中返回新链接的节点句柄，并另附 statx。
			uint64_t inode;
		)
	)
);

// 按调用者权限打开挂载中的目录节点，后续遍历通过目录流保持位置。
PROTO_CALL(ceph_ll_opendir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t inode;
		),
		PROTO_VER(v1,
			// 请求载荷只需承载嵌入身份的附加组。
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 客户端将远端目录流句柄保存在本地目录对象中，与批量缓存分开维护。
			uint64_t dir;
		)
	)
);

// 在指定挂载的父目录中按调用者权限创建子目录。
PROTO_CALL(ceph_ll_mkdir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t parent;
			// mode 指定新目录权限，want 和 flags 控制返回的属性。
			mode_t mode;
			uint32_t want;
			uint32_t flags;
			// 目录名占用的字节数包含结束符，后面可跟 v1 指定数量的附加组。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 应答返回新目录节点，遍历前仍需打开目录流。
			uint64_t inode;
		)
	)
);

// 在该挂载和身份下按父目录与名称删除子目录。
PROTO_CALL(ceph_ll_rmdir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			embedded_perms_t userperm;
			uint64_t parent;
			// 跳过目录名及结束符即可定位附加组，服务端再依据组数还原身份。
			uint16_t name;
		),
		PROTO_VER(v1,
			uint32_t ngroups;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 释放该挂载中打开的目录流，目录节点的引用由另一接口管理。
PROTO_CALL(ceph_ll_releasedir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t dir;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 请求指定挂载的权限对象，启用嵌入权限时客户端直接拒绝此查询。
PROTO_CALL(ceph_mount_perms,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 返回挂载已有权限的编码句柄，供后续操作传递该身份。
			uint64_t userperm;
		)
	)
);

// 协商异步读写后才提交，普通应答报告提交结果，完成通知走独立连接。
PROTO_CALL(ceph_ll_nonblocking_readv_writev,
	PROTO_REQ(
		PROTO_VER(v0,
			// 挂载和文件句柄由服务端校验，关联标识则由客户端在回调时校验。
			uint64_t cmount;
			// 客户端为原 io_info 编码，服务端经 priv 原样带回，无需解引用客户端地址。
			uint64_t info;
			uint64_t fh;
			// 文件起始偏移以字节计，所有向量描述同一段连续文件区间。
			int64_t off;
			// 客户端累加各向量的字节数，服务端据此为读操作分配连续缓冲区。
			uint64_t size;
			// 写请求把各段数据依次附在头后，读请求只在完成通知中接收数据。
			bool write;
			// fsync 决定是否追加同步，syncdataonly 选择数据同步或完整同步。
			bool fsync;
			bool syncdataonly;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 公共头成功后仍需检查此提交返回值，底层立即报错时服务端回收异步上下文。
			int64_t res;
		)
	)
);

// 为指定挂载添加密钥，成功时通过应答附加段返回密钥标识。
PROTO_CALL(ceph_add_fscrypt_key,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 用户号指定密钥所属用户，独立于前述文件操作的权限联合体。
			uint32_t user;
			// 此处给出标识缓冲区的字节数，服务端要求与固定标识长度一致。
			uint32_t kid;
			// 密钥材料按此字节数发送，可含零字节。
			uint16_t key;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在指定挂载和用户范围内移除密钥，参数结构同时用于传回操作状态。
PROTO_CALL(ceph_remove_fscrypt_key,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint32_t user;
			// 记录移除参数结构的字节数，服务端核对大小后才使用请求数据。
			uint32_t arg;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 在挂载内查询密钥状态，调用方用同一参数缓冲区接收更新后的结构。
PROTO_CALL(ceph_get_fscrypt_key_status,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 此长度对应整个状态查询结构，密钥标识在附加结构中。
			uint32_t arg;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 为指定挂载中的节点设置第二版加密策略。
PROTO_CALL(ceph_ll_set_fscrypt_policy_v2,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t inode;
			// 固定头只写策略结构的字节数，实际策略随请求发送。
			uint32_t policy;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 从指定挂载的节点读取第二版加密策略。
PROTO_CALL(ceph_ll_get_fscrypt_policy_v2,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t inode;
			// 这里声明期望接收的结构大小，服务端校验后在应答中附上策略。
			uint32_t policy;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 校验挂载与节点后查询加密状态，接口返回值放在公共应答头。
PROTO_CALL(ceph_ll_is_encrypted,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t inode;
			// 标签按字符串传递，长度为零时向底层接口传入空指针。
			uint16_t tag;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
		)
	)
);

// 异步同步使用节点句柄提交，完成时通过独立通知找到原调用者。
PROTO_CALL(ceph_ll_nonblocking_fsync,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			// 标识由客户端的异步上下文生成，服务端只保留到完成通知中回传。
			uint64_t info;
			// 传入挂载中的节点句柄，区别于同步版 fsync 使用的打开文件句柄。
			uint64_t inode;
			// 为真时只请求数据同步，为假时请求完整同步。
			bool syncdataonly;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 此字段保存提交阶段的返回值，最终同步结果由回调通知携带。
			int32_t res;
		)
	)
);

// 对端支持批量读取且本地目录缓存已耗尽时，按目录流请求下一批记录。
PROTO_CALL(ceph_batch_readdir,
	PROTO_REQ(
		PROTO_VER(v0,
			uint64_t cmount;
			uint64_t dir;
			// 这是接收区的字节容量，实际条目数由公共结果返回，逐条按 d_reclen 前进。
			uint32_t size;
		)
	),
	PROTO_ANS(
		PROTO_VER(v0,
			// 末批可同时包含有效记录和末尾标记，客户端先消费缓存再报告目录结束。
			bool eod;
		)
	)
);

// 服务循环用同一块空间接收不同操作的固定头，变长数据由第二个接收向量承接。
typedef union _proxy_req {
	// 先读取操作号和头部长度，分发后只按该操作对应的成员解释其余字节。
	proxy_link_req_t header;

	// 版本查询无需挂载，权限创建和销毁则使用全局权限句柄体系。
	proxy_ceph_version_req_t version;
	proxy_ceph_userperm_new_req_t userperm_new;
	proxy_ceph_userperm_destroy_req_t userperm_destroy;
	// 创建请求带客户端标识，释放请求带已分配的挂载句柄。
	proxy_ceph_create_req_t create;
	proxy_ceph_release_req_t release;
	// 三种配置请求分别解释路径、选项名或名称和值组成的载荷。
	proxy_ceph_conf_read_file_req_t conf_read_file;
	proxy_ceph_conf_get_req_t conf_get;
	proxy_ceph_conf_set_req_t conf_set;
	// 初始化只需上下文，选择和挂载分别附带文件系统名称与根路径，卸载复用上下文。
	proxy_ceph_init_req_t init;
	proxy_ceph_select_filesystem_req_t select_filesystem;
	proxy_ceph_mount_req_t mount;
	proxy_ceph_unmount_req_t unmount;
	// 统计请求使用节点句柄，名称查询还要还原父目录及调用者身份。
	proxy_ceph_ll_statfs_req_t ll_statfs;
	proxy_ceph_ll_lookup_req_t ll_lookup;
	// 按号查找与取挂载根都返回节点引用，归还时使用 ll_put 视图。
	proxy_ceph_ll_lookup_inode_req_t ll_lookup_inode;
	proxy_ceph_ll_lookup_root_req_t ll_lookup_root;
	proxy_ceph_ll_put_req_t ll_put;
	// 路径解析携带权限和属性要求，工作目录的切换与查询则依赖挂载状态。
	proxy_ceph_ll_walk_req_t ll_walk;
	proxy_ceph_chdir_req_t chdir;
	proxy_ceph_getcwd_req_t getcwd;
	// 单项读取和回卷定位同一个远端目录流。
	proxy_ceph_readdir_req_t readdir;
	proxy_ceph_rewinddir_req_t rewinddir;
	// 打开传节点，创建文件和特殊节点传父目录，关闭则消费文件句柄。
	proxy_ceph_ll_open_req_t ll_open;
	proxy_ceph_ll_create_req_t ll_create;
	proxy_ceph_ll_mknod_req_t ll_mknod;
	proxy_ceph_ll_close_req_t ll_close;
	// 改名同时解析两个父节点，定位只需一个打开文件和定位参数。
	proxy_ceph_ll_rename_req_t ll_rename;
	proxy_ceph_ll_lseek_req_t ll_lseek;
	// 读写虽有相同区间字段，附加数据在两个操作中的传输方向相反。
	proxy_ceph_ll_read_req_t ll_read;
	proxy_ceph_ll_write_req_t ll_write;
	// 增加硬链接需要源节点，删除名称时无需解析源节点句柄。
	proxy_ceph_ll_link_req_t ll_link;
	proxy_ceph_ll_unlink_req_t ll_unlink;
	// 取属性要构造返回数据，设置属性要读取请求中的结构和掩码。
	proxy_ceph_ll_getattr_req_t ll_getattr;
	proxy_ceph_ll_setattr_req_t ll_setattr;
	// 文件区间操作与按句柄同步各有自己的模式字段。
	proxy_ceph_ll_fallocate_req_t ll_fallocate;
	proxy_ceph_ll_fsync_req_t ll_fsync;
	// 属性列表查询和单值查询都可先以零容量询问所需长度。
	proxy_ceph_ll_listxattr_req_t ll_listxattr;
	proxy_ceph_ll_getxattr_req_t ll_getxattr;
	// 设置属性要从载荷分离出值，删除属性只需解析名称和身份。
	proxy_ceph_ll_setxattr_req_t ll_setxattr;
	proxy_ceph_ll_removexattr_req_t ll_removexattr;
	// 读链接传目标缓冲区大小，建链接传两个字符串的长度。
	proxy_ceph_ll_readlink_req_t ll_readlink;
	proxy_ceph_ll_symlink_req_t ll_symlink;
	// 打开目录取得流句柄，创建和删除目录则按父目录中的名字操作。
	proxy_ceph_ll_opendir_req_t ll_opendir;
	proxy_ceph_ll_mkdir_req_t ll_mkdir;
	proxy_ceph_ll_rmdir_req_t ll_rmdir;
	// 释放目录流成功后客户端才释放本地目录对象。
	proxy_ceph_ll_releasedir_req_t ll_releasedir;
	// 读取挂载身份的请求只需挂载句柄。
	proxy_ceph_mount_perms_req_t mount_perms;
	// 读和写共用这一视图，处理函数按方向准备异步缓冲区。
	proxy_ceph_ll_nonblocking_readv_writev_req_t ll_nonblocking_rw;
	// 添加密钥传原始材料，移除和查询使用各自的参数结构。
	proxy_ceph_add_fscrypt_key_req_t add_fscrypt_key;
	proxy_ceph_remove_fscrypt_key_req_t remove_fscrypt_key;
	proxy_ceph_get_fscrypt_key_status_req_t get_fscrypt_key_status;
	// 策略设置和获取按相反方向传输结构，状态查询另带标签。
	proxy_ceph_ll_set_fscrypt_policy_v2_req_t ll_set_fscrypt_policy_v2;
	proxy_ceph_ll_get_fscrypt_policy_v2_req_t ll_get_fscrypt_policy_v2;
	proxy_ceph_ll_is_encrypted_req_t ll_is_encrypted;
	// 异步同步按节点提交，批量读目录则指定目录流和接收区容量。
	proxy_ceph_ll_nonblocking_fsync_req_t ll_nonblocking_fsync;
	proxy_ceph_batch_readdir_req_t batch_readdir;
} proxy_req_t;

// 服务端在读写完成时回传关联标识与结果，通知发送失败也会释放异步上下文。
PROTO_NOTIFY(ceph_ll_nonblocking_readv_writev,
	PROTO_CBK(
		PROTO_VER(v0,
			// 客户端校验此标识后取回原 io_info，校验失败就跳过用户回调。
			uint64_t info;
			// 成功读取时另附 res 字节，客户端先将数据分散到原向量，再调用完成函数。
			int64_t res;
		)
	)
);

// 同步完成通知无需数据段，服务端发送后释放本次同步的异步上下文。
PROTO_NOTIFY(ceph_ll_nonblocking_fsync,
	PROTO_CBK(
		PROTO_VER(v0,
			// 客户端按提交时的标识找到等待同步完成的调用信息。
			uint64_t info;
			// 客户端将此结果写入原调用信息的 result 后再触发回调。
			int64_t res;
		)
	)
);

// 异步线程用独立联合体接收完成通知，附加读数据由另一个向量接收。
typedef union _proxy_cbk {
	// 公共头的操作号决定使用下方哪种通知视图。
	proxy_link_req_t header;
	// 读写处理函数还要依据原调用的方向决定是否回填数据。
	proxy_ceph_ll_nonblocking_readv_writev_cbk_t ll_nonblocking_rw;
	// 同步处理函数只需恢复调用信息并交付结果。
	proxy_ceph_ll_nonblocking_fsync_cbk_t ll_nonblocking_fsync;
} proxy_cbk_t;

#endif
