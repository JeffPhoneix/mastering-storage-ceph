
#include <stdlib.h>

#include <linux/fscrypt.h>

#include "proxy_log.h"
#include "proxy_helpers.h"
#include "proxy_requests.h"
#include "proxy_async.h"

// 每个打开的目录预留 64 KiB 接收区，单批能容纳的条目数取决于名字长度。
#define PROXY_READDIR_BUFFER 65536

/* We override the definition of UserPerm structure to contain internal user
 * credentials. This is already a black box for libcephfs users, so this won't
 * be noticed. */
// 启用内嵌凭据时由调用进程持有这份副本，旧协议只在本地保存远端句柄。
struct UserPerm {
	// 随请求传给守护进程的用户身份。
	uid_t uid;
	// 主组单独编码，不计入下方的附加组数。
	gid_t gid;
	// 记录附加组的元素个数，组列表的传输字节数还需乘以元素大小。
	uint32_t count;
	// 附加组紧随结构体分配，创建后不再借用调用者的数组。
	gid_t groups[];
};

/* We override the definition of the ceph_mount_info structure to contain
 * internal proxy information. This is already a black box for libcephfs users,
 * so this won't be noticed. */
// 每次创建都建立独立连接，把本地状态与守护进程中的挂载对象关联起来。
struct ceph_mount_info {
	// 普通请求和应答共用此套接字，负描述符表示已断开。
	proxy_link_t link;
	// 保存这条连接协商出的协议版本、功能位和对端操作数。
	proxy_link_negotiate_t neg;
	// 启用异步回调后，工作线程通过独立描述符接收完成消息并校验请求标识。
	proxy_async_t async;
	// 保存最近一次成功切换时传入的路径，供本地查询和字符串比较。
	char *cwd_path;
	// 守护进程返回的挂载标识只供原连接回传，本地不能解引用。
	uint64_t cmount;
};

/* We override the definition of the ceph_dir_result structure to support
 * batched reads. This is already a black box for libcephfs users, so this
 * won't be noticed.*/
// 本地目录对象把远端目录流和已取回但尚未交付的记录放在一起。
struct ceph_dir_result {
	// 指向本批下一条记录，初次读取和成功回卷后为空。
	struct dirent *current;
	// 后续取批、回卷和关闭都要回传同一个远端目录标识。
	uint64_t dirp;
	// 接收区容量按字节计，填充下一批时仍可用全部空间。
	uint32_t size;
	// 每交付一条便递减，归零后才考虑再向服务端读取。
	uint32_t count;
	// 服务端已读到目录末尾时，本批仍可能有未交付的条目。
	bool eod;
	// 按每条记录的实际长度紧密排列，不能用固定数组下标遍历。
	struct dirent entries[];
};

/* The global_cmount is used to stablish an initial connection to serve requests
 * not related to a real cmount, like ceph_version or ceph_userperm_new. */
// 无挂载参数的接口按需共用此连接，零标识不对应业务挂载。
static struct ceph_mount_info global_cmount = {
	.link = PROXY_LINK_DISCONNECTED,
	.neg = {},
	.cmount = 0
};

// 握手读写被信号中断时返回假，让链路层继续重试。
static bool client_stop(proxy_link_t *link)
{
	return false;
}

// 握手层已处理协议兼容性，此回调不再对协商结果施加额外限制。
static int32_t proxy_negotiation_check(proxy_link_negotiate_t *neg)
{
	proxy_log(LOG_INFO, 0,
		  "Version: %u, Size: %u, Flags: %02x, Features enabled: %08x, "
		  "Protocol: %u, Daemon ops: %u",
		  neg->v0.version, neg->v0.size, neg->v0.flags, neg->v1.enabled,
		  neg->v2.protocol, neg->v0.num_ops);

	return 0;
}

// 为全局查询或单个挂载连接本机守护进程，成功返回套接字描述符。
static int32_t proxy_connect(proxy_link_t *link)
{
	char *path, *env;
	int32_t sd;

	// 默认连接编译时指定的 Unix 域套接字。
	path = PROXY_SOCKET;
	// 每次新建连接都重新读取路径覆盖值。
	env = getenv(PROXY_SOCKET_ENV);
	// 只要环境变量存在就使用其内容，空字符串也会覆盖默认值。
	if (env != NULL) {
		path = env;
	}

	// 链路层在连接被信号中断时重试，成功后将描述符写入连接对象。
	sd = proxy_link_client(link, path, client_stop);
	// 连接失败时保留底层负错误码，调用者不能继续握手。
	if (sd < 0) {
		return sd;
	}

	return sd;
}

// 关闭主套接字并将描述符置为负值，使后续连接检查失败。
static void proxy_disconnect(proxy_link_t *link)
{
	proxy_link_close(link);
}

// 版本和凭据接口没有挂载参数，首次使用或断开后在这里建立全局连接。
static int32_t proxy_global_connect(void)
{
	int32_t err;

	// 复用已有描述符时直接返回成功。
	err = 0;

	// 这里只检查本地描述符，连接是否仍可通信要到收发时才能确认。
	if (!proxy_link_is_connected(&global_cmount.link)) {
		// 暂用返回的描述符完成握手，尚未得到任何挂载标识。
		err = proxy_connect(&global_cmount.link);
		// 建连失败时跳过协商，下次调用仍可重新尝试。
		if (err < 0) {
			return err;
		}

		// 声明支持全部已知功能，只主动请求内嵌凭据，不要求对端必须支持。
		proxy_link_negotiate_init(&global_cmount.neg, 0, PROXY_FEAT_ALL,
					  0,
					  PROXY_FEAT_EMBEDDED_PERMS,
					  PROXY_LINK_PROTOCOL_VERSION, 0, 0);

		// 将协商结果留在全局对象中，供凭据创建和销毁选择相同表示。
		err = proxy_link_handshake_client(&global_cmount.link, err,
						  &global_cmount.neg,
						  proxy_negotiation_check);
		// 握手失败必须清除已连接状态，避免复用未经协商的套接字。
		if (err < 0) {
			proxy_disconnect(&global_cmount.link);
		}
	}

	return err;
}

// 先检查收发是否完成，再把应答头中的业务结果交给接口调用者。
static int32_t proxy_check(struct ceph_mount_info *cmount, int32_t err,
			   int32_t result)
{
	// 收发失败时无法依靠本次应答判断远端操作是否生效。
	if (err < 0) {
		// 断开这条连接，不自动重放可能已经执行的请求。
		proxy_disconnect(&cmount->link);
		proxy_log(LOG_ERR, err, "Disconnected from libcephfsd");

		return err;
	}

	// 即使服务端返回负的业务错误码，也保留可继续通信的连接。
	return result;
}

/* Macros to simplify communication with the server. */
// 在同一描述符上先发送再接收，宏本身不对并发调用加锁。
#define CEPH_RUN(_cmount, _op, _req, _ans)                                 \
	({                                                                 \
		int32_t __err =                                            \
			CEPH_CALL((_cmount)->link.sd, _op, _req, _ans);    \
		__err = proxy_check(_cmount, __err, (_ans).header.result); \
		__err;                                                     \
	})

// 连接有效时填入挂载标识并发出请求，断开后直接返回负的 ENOTCONN。
#define CEPH_PROCESS(_cmount, _op, _req, _ans)                      \
	({                                                          \
		int32_t __err = -ENOTCONN;                          \
		if (proxy_link_is_connected(&(_cmount)->link)) {    \
			(_req).cmount = (_cmount)->cmount;          \
			__err = CEPH_RUN(_cmount, _op, _req, _ans); \
		}                                                   \
		__err;                                              \
	})

// 内嵌时把附加组接在已有载荷之后，句柄模式不传组数据并将组数置零。
#define PROXY_EMBED_PERMS(_client, _req, _perms) \
	do { \
		if (proxy_embed_perms(_client, &_req.userperm, _perms)) { \
			_req.ngroups = _perms->count; \
			CEPH_BUFF_ADD(_req, _perms->groups, \
				      sizeof(gid_t) * _perms->count); \
		} else { \
			_req.ngroups = 0; \
		} \
	} while (false)

// 按挂载连接的协商结果选择凭据表示，返回值指示是否还要追加组列表。
static bool proxy_embed_perms(struct ceph_mount_info *cmount,
			      embedded_perms_t *embed, const UserPerm *perms)
{
	// 只有内嵌模式下才能把入参当作本地结构读取。
	if ((cmount->neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		// 固定头携带用户和主组，服务端合并附加组构造本次调用的凭据。
		embed->uid = perms->uid;
		embed->gid = perms->gid;
		return true;
	}

	// 旧模式透传全局连接取得的凭据标识，由守护进程校验并还原。
	embed->ptr = ptr_value(perms);

	return false;
}

// 切换远端工作目录，只有成功后才替换本地保存的路径。
__public int ceph_chdir(struct ceph_mount_info *cmount, const char *path)
{
	// 请求头外为路径预留一个向量，应答只需要固定头。
	CEPH_REQ(ceph_chdir, req, 1, ans, 0);
	char *new_path;
	int32_t err;

	// 比较的是输入文本，完全相同就直接成功，连连接状态也不会检查。
	if (strcmp(path, cmount->cwd_path) == 0) {
		return 0;
	}

	// 先复制路径，避免远端已切换后才发现本地无空间保存新值。
	new_path = proxy_strdup(path);
	// 分配失败时尚未发出切换请求。
	if (new_path == NULL) {
		return -ENOMEM;
	}

	// 把含终止符的路径作为变长数据发送。
	CEPH_STR_ADD(req, path, path);

	// 由守护进程在该挂载的目录上下文中解析路径。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_CHDIR, req, ans);
	// 失败时保留旧路径，成功时才交换指针。
	if (err >= 0) {
		// 原子交换取回旧指针，不能延长其他读者已取得的字符串寿命。
		new_path = __atomic_exchange_n(&cmount->cwd_path, new_path,
					       __ATOMIC_SEQ_CST);
	}
	// 成功时释放被替换的旧值，失败时释放未采用的新值。
	proxy_free(new_path);

	return err;
}

// 读取指定挂载的配置项，返回值写入调用者提供的缓冲区。
__public int ceph_conf_get(struct ceph_mount_info *cmount, const char *option,
			   char *buf, size_t len)
{
	CEPH_REQ(ceph_conf_get, req, 1, ans, 1);

	// 向服务端声明可接收的字节数。
	req.size = len;

	// 请求体携带配置名，长度包含末尾的空字符。
	CEPH_STR_ADD(req, option, option);
	// 将应答的变长部分直接接到调用者的缓冲区。
	CEPH_BUFF_ADD(ans, buf, len);

	// 返回配置查询状态，缓冲区容量不代表实际字符串长度。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_CONF_GET, req, ans);
}

// 让守护进程为该挂载读取配置文件。
__public int ceph_conf_read_file(struct ceph_mount_info *cmount,
				 const char *path_list)
{
	CEPH_REQ(ceph_conf_read_file, req, 1, ans, 0);

	// 路径列表为空指针时长度记零，与传入空字符串有别。
	CEPH_STR_ADD(req, path, path_list);

	// 发送路径列表，文件内容由服务端读取。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_CONF_READ_FILE, req, ans);
}

// 在远端挂载上下文中设置一项配置。
__public int ceph_conf_set(struct ceph_mount_info *cmount, const char *option,
			   const char *value)
{
	CEPH_REQ(ceph_conf_set, req, 2, ans, 0);

	// 按名称、值的顺序拼接两段字符串，服务端按各自长度拆分。
	CEPH_STR_ADD(req, option, option);
	CEPH_STR_ADD(req, value, value);

	// 等待服务端返回设置结果，本地不维护配置副本。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_CONF_SET, req, ans);
}

// 创建本地代理对象并取得远端挂载标识，实际挂载由后续接口发起。
__public int ceph_create(struct ceph_mount_info **cmount, const char *const id)
{
	CEPH_REQ(ceph_create, req, 1, ans, 0);
	struct ceph_mount_info *ceph_mount;
	int32_t sd, err;

	// 在连接前分配容纳链路和回调状态的本地对象。
	ceph_mount = proxy_malloc(sizeof(struct ceph_mount_info));
	// 分配失败时输出指针保持原值。
	if (ceph_mount == NULL) {
		return -ENOMEM;
	}
	// 先以根路径作为本地工作目录的初值。
	ceph_mount->cwd_path = proxy_strdup("/");
	// 复制失败时尚无套接字，只需回收外层对象。
	if (ceph_mount->cwd_path == NULL) {
		err = -ENOMEM;
		goto failed;
	}

	// 为此挂载单独建连，后续句柄由这条连接对应的服务端上下文校验。
	err = proxy_connect(&ceph_mount->link);
	// 建连失败时链路层已处理套接字，直接进入本地清理。
	if (err < 0) {
		goto failed;
	}
	// 保留描述符，后面的握手返回值会覆盖错误变量。
	sd = err;

	// 主动请求异步读写和内嵌凭据，同时告知对端可处理的回调操作数。
	proxy_link_negotiate_init(&ceph_mount->neg, 0, PROXY_FEAT_ALL, 0,
				  PROXY_FEAT_ASYNC_IO |
				  PROXY_FEAT_EMBEDDED_PERMS,
				  PROXY_LINK_PROTOCOL_VERSION, 0,
				  LIBCEPHFSD_CBK_TOTAL_OPS);


	// 在创建远端对象前确定双方实际启用的功能和请求布局。
	err = proxy_link_handshake_client(&ceph_mount->link, sd,
					  &ceph_mount->neg,
					  proxy_negotiation_check);
	// 协商失败时已经持有描述符，须先关闭连接。
	if (err < 0) {
		goto failed_link;
	}

	// 只在协商启用了依赖回调的功能时接收第二条通道。
	if ((ceph_mount->neg.v1.enabled & PROXY_FEAT_ASYNC_CBK) != 0) {
		// 从主连接接收回调描述符，并让工作线程使用本挂载的异步状态。
		err = proxy_async_client(&ceph_mount->async, &ceph_mount->link,
					 sd);
		// 回调通道初始化报错时不再发送创建请求。
		if (err < 0) {
			goto failed_link;
		}
	}

	// 客户端身份可为空指针，此时请求不附带身份字符串。
	CEPH_STR_ADD(req, id, id);

	// 此时还没有挂载标识，直接用已握手的描述符发送创建请求。
	err = CEPH_CALL(sd, LIBCEPHFSD_OP_CREATE, req, ans);
	// 先检查通信错误，只有收发成功才读取远端创建结果。
	if ((err < 0) || ((err = ans.header.result) < 0)) {
		goto failed_link;
	}

	// 保存应答中的不透明标识，后续挂载请求由宏自动填入。
	ceph_mount->cmount = ans.cmount;

	// 直到远端创建成功才向调用者发布本地对象。
	*cmount = ceph_mount;

	return 0;

failed_link:
	// 握手及后续阶段失败都在这里关闭主连接。
	proxy_disconnect(&ceph_mount->link);

failed:
	// 此处只释放外层对象，未单独释放此前可能已复制的工作目录。
	proxy_free(ceph_mount);

	return err;
}

// 返回挂载对象内部的路径，后续成功切换目录可能释放这段存储。
__public const char *ceph_getcwd(struct ceph_mount_info *cmount)
{
	return cmount->cwd_path;
}

// 用创建阶段取得的标识请求初始化远端客户端。
__public int ceph_init(struct ceph_mount_info *cmount)
{
	CEPH_REQ(ceph_init, req, 0, ans, 0);

	// 守护进程只标记实例已初始化，实际客户端初始化可推迟到挂载时。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_INIT, req, ans);
}

// 按打开时取得的文件句柄请求远端关闭文件。
__public int ceph_ll_close(struct ceph_mount_info *cmount,
			   struct Fh *filehandle)
{
	CEPH_REQ(ceph_ll_close, req, 0, ans, 0);

	// 保留远端句柄的编码值，本地不访问文件对象。
	req.fh = ptr_value(filehandle);

	// 关闭结果由服务端返回，挂载连接可继续承载其他请求。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_CLOSE, req, ans);
}

// 在父目录下创建并打开文件，同时接收属性、节点和打开句柄。
__public int ceph_ll_create(struct ceph_mount_info *cmount, Inode *parent,
			    const char *name, mode_t mode, int oflags,
			    Inode **outp, Fh **fhp, struct ceph_statx *stx,
			    unsigned want, unsigned lflags,
			    const UserPerm *perms)
{
	// 请求可附带名称和组列表，应答为属性结构预留一段空间。
	CEPH_REQ(ceph_ll_create, req, 2, ans, 1);
	int32_t err;

	// 对端协议达到第一版时才扩展固定头以容纳附加组计数。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 父目录标识决定名称解析起点，模式位与打开标志分别传递。
	req.parent = ptr_value(parent);
	req.mode = mode;
	req.oflags = oflags;
	// 指定要返回的属性字段和查询标志。
	req.want = want;
	req.flags = lflags;

	// 先放文件名，便于服务端跳过名称后定位组列表。
	CEPH_STR_ADD(req, name, name);
	// 随创建操作传入调用者身份，由远端执行权限检查。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 属性写入调用者的结构，两个对象标识则从应答头取出。
	CEPH_BUFF_ADD(ans, stx, sizeof(*stx));

	// 让守护进程一次执行创建和打开。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_CREATE, req, ans);
	// 只有成功时才同时交付节点和文件句柄，两者分别通过释放节点和关闭文件归还。
	if (err >= 0) {
		*outp = value_ptr(ans.inode);
		*fhp = value_ptr(ans.fh);
	}

	return err;
}

// 把文件空间操作的模式和逻辑范围交给远端文件句柄处理。
__public int ceph_ll_fallocate(struct ceph_mount_info *cmount, struct Fh *fh,
			       int mode, int64_t offset, int64_t length)
{
	CEPH_REQ(ceph_ll_fallocate, req, 0, ans, 0);

	// 句柄选定文件，模式决定对范围执行的操作。
	req.fh = ptr_value(fh);
	req.mode = mode;
	// 起点和长度均以文件字节计，代理不拆分对象区间。
	req.offset = offset;
	req.length = length;

	// 返回整次范围操作的结果。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_FALLOCATE, req, ans);
}

// 在指定文件句柄上同步等待远端同步操作返回。
__public int ceph_ll_fsync(struct ceph_mount_info *cmount, struct Fh *fh,
			   int syncdataonly)
{
	CEPH_REQ(ceph_ll_fsync, req, 0, ans, 0);

	// 选择已打开的文件，非零标志请求仅同步数据所需的内容。
	req.fh = ptr_value(fh);
	req.dataonly = syncdataonly;

	// 通过独立同步请求取得结果，普通写入返回的字节数不能替代它。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_FSYNC, req, ans);
}

// 按调用者身份查询已有节点的指定属性。
__public int ceph_ll_getattr(struct ceph_mount_info *cmount, struct Inode *in,
			     struct ceph_statx *stx, unsigned int want,
			     unsigned int flags, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_getattr, req, 1, ans, 1);

	// 依据协商版本确定是否发送带组数的扩展请求头。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 节点标识定位对象，掩码选择字段，标志控制查询行为。
	req.inode = ptr_value(in);
	req.want = want;
	req.flags = flags;

	// 传入本次属性查询所用的凭据。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 为固定大小的属性结果登记接收地址。
	CEPH_BUFF_ADD(ans, stx, sizeof(*stx));

	// 查询状态从应答头返回，属性经数据段交付。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_GETATTR, req, ans);
}

// 按名称读取扩展属性，也可用零容量查询值的长度。
__public int ceph_ll_getxattr(struct ceph_mount_info *cmount, struct Inode *in,
			      const char *name, void *value, size_t size,
			      const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_getxattr, req, 2, ans, 1);

	// 为支持内嵌凭据的协议准备带组数的请求头。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 将节点和可接收的最大字节数一同告知服务端。
	req.inode = ptr_value(in);
	req.size = size;

	// 扩展属性名带终止符，属性值按二进制字节接收。
	CEPH_STR_ADD(req, name, name);
	// 服务端从名称之后读取内嵌的附加组。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 容量为零时服务端只返回长度，不附带属性值。
	CEPH_BUFF_ADD(ans, value, size);

	// 成功结果是属性值字节数，失败则透传负错误码。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_GETXATTR, req, ans);
}

// 在目标目录下为已有节点建立硬链接。
__public int ceph_ll_link(struct ceph_mount_info *cmount, struct Inode *in,
			  struct Inode *newparent, const char *name,
			  const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_link, req, 2, ans, 0);

	// 兼容旧请求头，新版才携带附加组计数。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 区分被链接的节点和容纳新目录项的父节点。
	req.inode = ptr_value(in);
	req.parent = ptr_value(newparent);

	// 传送新目录项的名称，无需传送源路径。
	CEPH_STR_ADD(req, name, name);
	// 为远端链接操作提供调用身份。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 仅返回建立目录项的状态，不创建本地节点副本。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_LINK, req, ans);
}

// 枚举扩展属性名，列表容量和返回的长度分别传递。
__public int ceph_ll_listxattr(struct ceph_mount_info *cmount, struct Inode *in,
			       char *list, size_t buf_size, size_t *list_size,
			       const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_listxattr, req, 1, ans, 1);
	int32_t err;

	// 按对端协议选择容纳凭据字段的头长度。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 将节点与列表的字节容量传给守护进程。
	req.inode = ptr_value(in);
	req.size = buf_size;

	// 由远端按给定身份枚举属性。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 零容量查询只需应答头中的长度字段。
	CEPH_BUFF_ADD(ans, list, buf_size);

	// 等待属性名列表及其有效长度返回。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_LISTXATTR, req, ans);
	// 失败时不改写长度输出，成功时即使未接收内容也能取得所需字节数。
	if (err >= 0) {
		*list_size = ans.size;
	}

	return err;
}

// 在给定父目录下查找一个名称，同时取得节点标识和属性。
__public int ceph_ll_lookup(struct ceph_mount_info *cmount, Inode *parent,
			    const char *name, Inode **out,
			    struct ceph_statx *stx, unsigned want,
			    unsigned flags, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_lookup, req, 2, ans, 1);
	int32_t err;

	// 协商到第一版时扩展查找请求头，旧端仍接收原长度。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 按父节点限定查找范围，并指定要获取的属性及查询标志。
	req.parent = ptr_value(parent);
	req.want = want;
	req.flags = flags;

	// 名称单独传送，挂载根上的双点名称由守护进程限制在根内。
	CEPH_STR_ADD(req, name, name);
	// 服务端按名称长度找到后续组数据，再还原查找凭据。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 将属性接收到调用者的结构中，节点标识另存于应答头。
	CEPH_BUFF_ADD(ans, stx, sizeof(*stx));

	// 远端客户端按配置检查查找权限，目录缓存无法回答时才向元数据服务查询。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_LOOKUP, req, ans);
	// 查找失败时保留调用者原有的输出指针。
	if (err >= 0) {
		*out = value_ptr(ans.inode);
	}

	return err;
}

// 直接凭节点号查询，不需要父目录和名称。
__public int ceph_ll_lookup_inode(struct ceph_mount_info *cmount,
				  struct inodeno_t ino, Inode **inode)
{
	CEPH_REQ(ceph_ll_lookup_inode, req, 0, ans, 0);
	int32_t err;

	// 这里传的是文件系统节点号，并非先前取得的远端对象标识。
	req.ino = ino;

	// 由服务端将节点号解析为当前连接可用的节点引用。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_LOOKUP_INODE, req, ans);
	// 只在成功时把编码后的引用交给调用者。
	if (err >= 0) {
		*inode = value_ptr(ans.inode);
	}

	return err;
}

// 取得当前挂载所选根目录的节点引用。
__public int ceph_ll_lookup_root(struct ceph_mount_info *cmount, Inode **parent)
{
	CEPH_REQ(ceph_ll_lookup_root, req, 0, ans, 0);
	int32_t err;

	// 挂载标识已足以确定根目录，请求不携带路径。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_LOOKUP_ROOT, req, ans);
	// 成功取得的父节点可作为后续相对查找的起点。
	if (err >= 0) {
		*parent = value_ptr(ans.inode);
	}

	return err;
}

// 在远端打开文件上移动位置，返回新的文件偏移或负错误码。
__public off_t ceph_ll_lseek(struct ceph_mount_info *cmount,
			     struct Fh *filehandle, off_t offset, int whence)
{
	CEPH_REQ(ceph_ll_lseek, req, 0, ans, 0);
	int32_t err;

	// 文件句柄保存位置状态，偏移量按字节解释，基准由调用者指定。
	req.fh = ptr_value(filehandle);
	req.offset = offset;
	req.whence = whence;

	// 交由服务端按指定基准计算新位置。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_LSEEK, req, ans);
	// 成功时从独立偏移字段取值，避免用较窄的状态码表示文件位置。
	if (err >= 0) {
		return ans.offset;
	}

	return err;
}

// 在父目录下新建子目录并取回其节点和属性。
__public int ceph_ll_mkdir(struct ceph_mount_info *cmount, Inode *parent,
			   const char *name, mode_t mode, Inode **out,
			   struct ceph_statx *stx, unsigned want,
			   unsigned flags, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_mkdir, req, 2, ans, 1);
	int32_t err;

	// 根据协议版本决定固定头是否包含附加组数。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 父节点限定创建位置，模式给出新目录的权限位。
	req.parent = ptr_value(parent);
	req.mode = mode;
	// 指定需要随新目录返回的属性及查询标志。
	req.want = want;
	req.flags = flags;

	// 传入父目录下的单个名称。
	CEPH_STR_ADD(req, name, name);
	// 在名称之后附上创建者凭据所需的组数据。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 预留新目录属性的接收空间。
	CEPH_BUFF_ADD(ans, stx, sizeof(*stx));

	// 等待远端创建目录并返回节点标识。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_MKDIR, req, ans);
	// 失败时不能把应答头当作有效目录引用。
	if (err >= 0) {
		*out = value_ptr(ans.inode);
	}

	return err;
}

// 在父目录中按指定文件类型和模式创建节点。
__public int ceph_ll_mknod(struct ceph_mount_info *cmount, Inode *parent,
			   const char *name, mode_t mode, dev_t rdev,
			   Inode **out, struct ceph_statx *stx, unsigned want,
			   unsigned flags, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_mknod, req, 2, ans, 1);
	int32_t err;

	// 新协议通过扩展头传递附加组数量。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 父目录确定位置，模式携带节点类型和权限位。
	req.parent = ptr_value(parent);
	req.mode = mode;
	// 设备节点还需要设备号，其他类型如何解释由远端决定。
	req.rdev = rdev;
	// 限定创建结果中所需的属性和查询行为。
	req.want = want;
	req.flags = flags;

	// 先发送目录项名称，再按协商方式携带创建身份。
	CEPH_STR_ADD(req, name, name);
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 用独立应答段接收新节点属性。
	CEPH_BUFF_ADD(ans, stx, sizeof(*stx));

	// 让远端按模式和设备号创建节点。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_MKNOD, req, ans);
	// 仅在创建成功后交付节点标识。
	if (err >= 0) {
		*out = value_ptr(ans.inode);
	}

	return err;
}

// 以指定身份打开已有节点，获得与节点引用分开管理的文件句柄。
__public int ceph_ll_open(struct ceph_mount_info *cmount, struct Inode *in,
			  int flags, struct Fh **fh, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_open, req, 1, ans, 0);
	int32_t err;

	// 保留旧版头长度，协商支持时才扩展凭据字段。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 节点指定文件，打开标志决定访问方式。
	req.inode = ptr_value(in);
	req.flags = flags;

	// 将本次打开操作的凭据交给守护进程还原。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 由远端执行打开，后续读写凭返回的句柄定位文件。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_OPEN, req, ans);
	// 成功后才写出句柄，调用者不能在本进程解引用它。
	if (err >= 0) {
		*fh = value_ptr(ans.fh);
	}

	return err;
}

// 打开远端目录流，并为本地批量读取分配缓存。
__public int ceph_ll_opendir(struct ceph_mount_info *cmount, struct Inode *in,
			     struct ceph_dir_result **dirpp,
			     const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_opendir, req, 1, ans, 0);
	struct ceph_dir_result *dirp;
	uint32_t size;
	int32_t err;

	// 目录控制字段与变长记录区一次分配，关闭时可一起释放。
	size = sizeof(struct ceph_dir_result) + PROXY_READDIR_BUFFER;
	dirp = proxy_malloc(size);
	// 分配失败就不打开远端目录，避免留下无处保存的标识。
	if (dirp == NULL) {
		return -ENOMEM;
	}

	// 初始没有缓存条目，也未见目录末尾，首次批读需要向远端取数。
	dirp->current = NULL;
	dirp->size = PROXY_READDIR_BUFFER;
	dirp->count = 0;
	dirp->eod = false;

	// 依协商版本为打开目录的凭据选择头长度。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 传入已取得的目录节点标识。
	req.inode = ptr_value(in);

	// 按打开目录的调用身份编码凭据。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 先取得远端目录流，后续读目录不再重复提交节点和身份。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_OPENDIR, req, ans);
	// 成功后把远端标识装入本地包装对象，再发布给调用者。
	if (err >= 0) {
		dirp->dirp = ans.dir;
		*dirpp = dirp;
	} else {
		// 打开失败时一并释放尚未使用的批读空间。
		proxy_free(dirp);
	}

	return err;
}

// 归还低层查找或创建取得的节点引用。
__public int ceph_ll_put(struct ceph_mount_info *cmount, struct Inode *in)
{
	CEPH_REQ(ceph_ll_put, req, 0, ans, 0);

	// 将原标识交还持有实际节点的进程。
	req.inode = ptr_value(in);

	// 减少远端节点引用不涉及删除目录项。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_PUT, req, ans);
}

// 从已打开文件的逻辑字节范围读取数据。
__public int ceph_ll_read(struct ceph_mount_info *cmount, struct Fh *filehandle,
			  int64_t off, uint64_t len, char *buf)
{
	CEPH_REQ(ceph_ll_read, req, 0, ans, 1);

	// 以打开句柄定位文件，代理不再单独传递用户凭据。
	req.fh = ptr_value(filehandle);
	// 传入文件偏移和请求字节数，对象布局由下游客户端解释。
	req.offset = off;
	req.len = len;

	// 接收区按请求上限登记，短读只填充实际返回的部分。
	CEPH_BUFF_ADD(ans, buf, len);

	// 成功时返回实际读取字节数，读到文件尾可返回零。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_READ, req, ans);
}

// 按符号链接节点读取目标内容。
__public int ceph_ll_readlink(struct ceph_mount_info *cmount, struct Inode *in,
			      char *buf, size_t bufsize, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_readlink, req, 1, ans, 1);

	// 根据协商版本决定凭据计数是否进入请求头。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 将链接节点标识和目标缓冲区的字节容量交给服务端。
	req.inode = ptr_value(in);
	req.size = bufsize;

	// 提供读取链接时使用的用户和组信息。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 本端虽登记了接收区，当前守护进程读取链接后未将内容附回应答。
	CEPH_BUFF_ADD(ans, buf, bufsize);

	// 透传远端结果，本地不解析目标路径。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_READLINK, req, ans);
}

// 请求关闭目录流，并按远端结果决定是否回收本地缓存。
__public int ceph_ll_releasedir(struct ceph_mount_info *cmount,
				struct ceph_dir_result *dir)
{
	CEPH_REQ(ceph_ll_releasedir, req, 0, ans, 0);
	int32_t err;

	// 只发送远端目录标识，无需回传尚未消费的目录项。
	req.dir = dir->dirp;

	// 等待服务端释放目录流的结果。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_RELEASEDIR, req, ans);
	// 成功才释放整个目录对象，失败路径仍保留本地存储。
	if (err >= 0) {
		proxy_free(dir);
	}

	return err;
}

// 按节点和名称移除单个扩展属性。
__public int ceph_ll_removexattr(struct ceph_mount_info *cmount,
				 struct Inode *in, const char *name,
				 const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_removexattr, req, 2, ans, 0);

	// 允许新版请求携带附加组数量。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 以节点标识定位属性所属文件。
	req.inode = ptr_value(in);

	// 删除只传属性名，随后附上权限检查所需的凭据。
	CEPH_STR_ADD(req, name, name);
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 直接返回删除状态，无需接收旧值。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_REMOVEXATTR, req, ans);
}

// 用一次请求描述目录项从原位置到目标位置的变更。
__public int ceph_ll_rename(struct ceph_mount_info *cmount,
			    struct Inode *parent, const char *name,
			    struct Inode *newparent, const char *newname,
			    const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_rename, req, 3, ans, 0);

	// 按协商协议确定双名称请求的固定头长度。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 分别传递源和目标父目录，使跨目录移动也能表达。
	req.old_parent = ptr_value(parent);
	req.new_parent = ptr_value(newparent);

	// 两个名称按旧名、新名排列，服务端依次按长度取出。
	CEPH_STR_ADD(req, old_name, name);
	CEPH_STR_ADD(req, new_name, newname);
	// 两段名称之后才是本次重命名所用的附加组。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 两端路径交给同一次远端操作处理。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_RENAME, req, ans);
}

// 回卷远端目录流，成功时同时丢弃本地预读状态。
__public void ceph_rewinddir(struct ceph_mount_info *cmount,
			     struct ceph_dir_result *dirp)
{
	CEPH_REQ(ceph_rewinddir, req, 0, ans, 0);
	int32_t err;

	// 回卷针对已打开的目录流，不重新打开节点。
	req.dir = dirp->dirp;

	// 先等待远端重置位置，避免失败时丢掉未交付的记录。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_REWINDDIR, req, ans);
	// 接口没有错误返回值，远端失败时保留全部本地游标状态。
	if (err >= 0) {
		// 清空余量并撤销末尾标记，使下一次批读重新取数。
		dirp->current = NULL;
		dirp->count = 0;
		dirp->eod = false;
	}
}

// 按父节点和子目录名请求删除目录。
__public int ceph_ll_rmdir(struct ceph_mount_info *cmount, struct Inode *in,
			   const char *name, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_rmdir, req, 2, ans, 0);

	// 新版头允许服务端取得内嵌凭据的组数。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 此处节点参数指向父目录，待删目录由名称指定。
	req.parent = ptr_value(in);

	// 传入子目录名及发起删除的用户凭据。
	CEPH_STR_ADD(req, name, name);
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 删除条件由远端检查，代理仅返回执行结果。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_RMDIR, req, ans);
}

// 按掩码更新已有节点的部分属性。
__public int ceph_ll_setattr(struct ceph_mount_info *cmount, struct Inode *in,
			     struct ceph_statx *stx, int mask,
			     const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_setattr, req, 2, ans, 0);

	// 根据协议版本选择是否发送附加组计数。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 节点指定更新对象，掩码决定属性结构中哪些字段生效。
	req.inode = ptr_value(in);
	req.mask = mask;

	// 属性结构作为请求数据发送，服务端跳过它后才能读取附加组。
	CEPH_BUFF_ADD(req, stx, sizeof(*stx));
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 应答只有状态，本地不会用返回数据刷新属性结构。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_SETATTR, req, ans);
}

// 为节点设置带名称的二进制扩展属性。
__public int ceph_ll_setxattr(struct ceph_mount_info *cmount, struct Inode *in,
			      const char *name, const void *value, size_t size,
			      int flags, const UserPerm *perms)
{
	// 请求最多依次附带属性名、属性值和附加组三段数据。
	CEPH_REQ(ceph_ll_setxattr, req, 3, ans, 0);

	// 对端支持时扩展固定头，以便从值之后读取正确数量的组。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 指定目标节点和值的字节数，标志约束创建或替换行为。
	req.inode = ptr_value(in);
	req.size = size;
	req.flags = flags;

	// 名称按字符串传送，值按显式长度传送以保留其中的零字节。
	CEPH_STR_ADD(req, name, name);
	CEPH_BUFF_ADD(req, value, size);
	// 在值之后附加本次更新所需的身份数据。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 等待远端设置结果，不在本地缓存属性值。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_SETXATTR, req, ans);
}

// 查询节点所在文件系统的空间和容量统计。
__public int ceph_ll_statfs(struct ceph_mount_info *cmount, struct Inode *in,
			    struct statvfs *stbuf)
{
	CEPH_REQ(ceph_ll_statfs, req, 0, ans, 1);

	// 使用已有节点标识确定查询对象。
	req.inode = ptr_value(in);

	// 为完整的文件系统统计结构登记应答空间。
	CEPH_BUFF_ADD(ans, stbuf, sizeof(*stbuf));

	// 接口返回查询状态，统计值由应答数据段写入。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_STATFS, req, ans);
}

// 在父目录创建符号链接，分别传入链接名和目标文本。
__public int ceph_ll_symlink(struct ceph_mount_info *cmount, Inode *in,
			     const char *name, const char *value, Inode **out,
			     struct ceph_statx *stx, unsigned want,
			     unsigned flags, const UserPerm *perms)
{
	// 声明三个请求附加段和一个应答附加段，固定头各自另占一段。
	CEPH_REQ(ceph_ll_symlink, req, 3, ans, 1);
	int32_t err;

	// 按协商版本决定请求头是否带有组计数。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 传入父目录以及希望获取的新链接属性和查询标志。
	req.parent = ptr_value(in);
	req.want = want;
	req.flags = flags;

	// 服务端按顺序解出链接名和目标字符串。
	CEPH_STR_ADD(req, name, name);
	CEPH_STR_ADD(req, target, value);
	// 启用内嵌凭据时，组列表已占用第三个请求附加段。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 这里把属性追加到请求侧，名称和目标齐全且内嵌凭据时会超出预留段数。
	CEPH_BUFF_ADD(req, stx, sizeof(*stx));

	// 服务端成功时会回送属性，但本端未登记应答数据段，接收层会报缓冲区不足。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_SYMLINK, req, ans);
	// 仅在调用成功后读取应答头中的链接节点。
	if (err >= 0) {
		*out = value_ptr(ans.inode);
	}

	return err;
}

// 从指定父目录解除一个名称与节点的关联。
__public int ceph_ll_unlink(struct ceph_mount_info *cmount, struct Inode *in,
			    const char *name, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_unlink, req, 2, ans, 0);

	// 根据协议选择含组数或不含组数的请求头。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 传递父目录标识，删除目标由其下的名称确定。
	req.parent = ptr_value(in);

	// 按名称、附加组的顺序组织删除请求。
	CEPH_STR_ADD(req, name, name);
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 返回解除链接的状态，未在此归还调用者持有的节点引用。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_UNLINK, req, ans);
}

// 让守护进程在挂载上下文中解析整条路径并返回末端节点。
__public int ceph_ll_walk(struct ceph_mount_info *cmount, const char *name,
			  Inode **i, struct ceph_statx *stx, unsigned int want,
			  unsigned int flags, const UserPerm *perms)
{
	CEPH_REQ(ceph_ll_walk, req, 2, ans, 1);
	int32_t err;

	// 扩展头仅对支持新版协议的连接生效。
	PROTO_VERSION(&cmount->neg, req, PROXY_PROTOCOL_V1);

	// 选择末端节点需要返回的属性和路径查询标志。
	req.want = want;
	req.flags = flags;

	// 这里发送整条路径，无需逐级往返查找父目录。
	CEPH_STR_ADD(req, path, name);
	// 路径之后携带解析各级目录时使用的凭据。
	PROXY_EMBED_PERMS(cmount, req, perms);

	// 接收解析所得节点的属性。
	CEPH_BUFF_ADD(ans, stx, sizeof(*stx));

	// 等待远端完成路径解析。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_WALK, req, ans);
	// 只有解析成功时才交付末端节点标识。
	if (err >= 0) {
		*i = value_ptr(ans.inode);
	}

	return err;
}

// 通过打开句柄写入一段连续的文件数据。
__public int ceph_ll_write(struct ceph_mount_info *cmount,
			   struct Fh *filehandle, int64_t off, uint64_t len,
			   const char *data)
{
	CEPH_REQ(ceph_ll_write, req, 1, ans, 0);

	// 回传打开时取得的标识，服务端校验后再调用真正的文件接口。
	req.fh = ptr_value(filehandle);
	// 偏移和长度均按文件字节传递，代理不计算条带或对象编号。
	req.offset = off;
	req.len = len;
	// 把调用者的数据作为请求载荷，长度与请求头声明的字节数相同。
	CEPH_BUFF_ADD(req, data, len);

	// 返回远端写入结果，缓冲写可在对象缓存中的脏数据写回前返回。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_WRITE, req, ans);
}

// 将此前创建的代理挂载对象关联到选定的文件系统根路径。
__public int ceph_mount(struct ceph_mount_info *cmount, const char *root)
{
	CEPH_REQ(ceph_mount, req, 1, ans, 0);

	// 空指针编码为零长度，由服务端默认选择根目录。
	CEPH_STR_ADD(req, root, root);

	// 服务端解析路径并检查目录类型，本地直接返回挂载状态。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_MOUNT, req, ans);
}

// 把一批变长目录记录逐条交给两种读目录接口共用。
static int ceph_batch_readdir(struct ceph_mount_info *cmount,
			      struct ceph_dir_result *dirp, struct dirent **pde)
{
	CEPH_REQ(ceph_batch_readdir, req, 0, ans, 1);
	struct dirent *de;
	int32_t err;

	// 只有当前批耗尽且远端尚未报告结束时，才需要再取一批。
	if ((dirp->count == 0) && !dirp->eod) {
		// 用原目录流继续读取，并按本地接收区的字节容量限制本批大小。
		req.dir = dirp->dirp;
		req.size = dirp->size;

		// 让应答直接填入目录对象尾部，下一批会覆盖上一批记录。
		CEPH_BUFF_ADD(ans, dirp->entries, dirp->size);

		// 请求一次可容纳的多条记录，返回值按条目计数。
		err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_BATCH_READDIR, req,
				   ans);
		// 取批失败时不推进本地游标，也不向调用者交付记录。
		if (err < 0) {
			return err;
		}

		// 先记下远端是否已结束，最后一批仍可能包含有效记录。
		dirp->eod = ans.eod;
		// 以返回条数初始化剩余量，并将游标放到批首。
		dirp->count = err;
		dirp->current = dirp->entries;
	}

	// 即使已知后面没有新批次，也要先交付本批剩余记录。
	if (dirp->count > 0) {
		// 保存本次要交付的地址，再扣减未读条数。
		de = dirp->current;
		dirp->count--;
		// 服务端按名称长度对齐记录，必须按记录字节数移动游标。
		dirp->current = (struct dirent *)((uintptr_t)de + de->d_reclen);

		// 返回借用的缓存地址，调用者若需长期保留应复制记录。
		*pde = de;

		return 1;
	}

	// 没有剩余记录时明确清空输出，返回零表示目录结束。
	*pde = NULL;

	return 0;
}

/* The return value of this function has the same meaning as the original
 * ceph_readdir_r():
 *
 * Returned values:
 *
 *    1 if we got a dirent
 *    0 for end of directory
 *   <0 for error
 */
// 将一条目录记录写入调用者的存储，按对端操作范围选择读取方式。
__public int ceph_readdir_r(struct ceph_mount_info *cmount,
			    struct ceph_dir_result *dirp, struct dirent *de)
{
	CEPH_REQ(ceph_readdir, req, 0, ans, 1);
	struct dirent *ptr;
	int32_t err;

	// 对端公布的操作数必须覆盖批读操作码，否则沿用单条协议。
	if (proxy_op_supported(&cmount->neg, LIBCEPHFSD_OP_BATCH_READDIR)) {
		// 优先消费目录对象内已有的记录。
		err = ceph_batch_readdir(cmount, dirp, &ptr);
		// 仅在取得记录时按其实际长度复制，结束和错误都不读取临时指针。
		if (err > 0) {
			memcpy(de, ptr, ptr->d_reclen);
		}
		return err;
	}

	// 旧协议每次都用远端目录标识请求一条记录。
	req.dir = dirp->dirp;

	// 为单条应答提供完整目录项结构的空间。
	CEPH_BUFF_ADD(ans, de, sizeof(struct dirent));

	// 通过普通挂载通道取得条目和结束标志。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_READDIR, req, ans);
	// 先传递错误，不能把失败当作目录结束。
	if (err < 0) {
		return err;
	}
	// 单条协议由应答头单独表示末尾，非末尾时返回一条。
	if (ans.eod) {
		return 0;
	}

	return 1;
}

// 将读目录结果转换为借用指针，末尾和失败都返回空指针。
__public struct dirent *ceph_readdir(struct ceph_mount_info *cmount,
				     struct ceph_dir_result *dirp)
{
	// 单条模式复用静态记录，两条路径还共享静态结果指针。
	static struct dirent de, *ptr;
	int res;

	// 支持批读时直接借用目录缓存中的记录，省去复制。
	if (proxy_op_supported(&cmount->neg, LIBCEPHFSD_OP_BATCH_READDIR)) {
		res = ceph_batch_readdir(cmount, dirp, &ptr);
	} else {
		// 单条模式让可重入接口把内容写到本函数的静态存储中。
		ptr = &de;
		res = ceph_readdir_r(cmount, dirp, ptr);
	}

	// 没有条目可交付时以空指针结束本次调用。
	if (res <= 0) {
		// 仅错误才将负返回值转成正的错误号，正常末尾不清除原错误号。
		if (res < 0) {
			errno = -res;
		}
		return NULL;
	}

	// 后续读取可能覆盖记录，调用者不能自行释放该地址。
	return ptr;
}

// 通知守护进程释放挂载对象，此函数没有回收本地包装对象。
__public int ceph_release(struct ceph_mount_info *cmount)
{
	CEPH_REQ(ceph_release, req, 0, ans, 0);

	// 仅发送挂载标识并返回释放状态，不在此关闭主连接。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_RELEASE, req, ans);
}

// 为后续挂载选择目标文件系统。
__public int ceph_select_filesystem(struct ceph_mount_info *cmount,
				    const char *fs_name)
{
	CEPH_REQ(ceph_select_filesystem, req, 1, ans, 0);

	// 将文件系统名作为变长字符串交给服务端。
	CEPH_STR_ADD(req, fs, fs_name);

	// 选择结果作用于当前远端挂载上下文。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_SELECT_FILESYSTEM, req, ans);
}

// 请求卸载当前挂载，保留本地连接对象。
__public int ceph_unmount(struct ceph_mount_info *cmount)
{
	CEPH_REQ(ceph_unmount, req, 0, ans, 0);

	// 卸载和释放使用不同操作码，此处只等待卸载结果。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_UNMOUNT, req, ans);
}

// 按创建凭据时使用的表示选择本地释放或远端销毁。
__public void ceph_userperm_destroy(UserPerm *perms)
{
	CEPH_REQ(ceph_userperm_destroy, req, 0, ans, 0);

	/* We need to make use of the negotiation of the global mount since we
	 * don't have access to cmount here. Both negotiations should have
	 * the same setting for the embedded perms feature. */
	// 全局协商启用了内嵌凭据时，用户信息和组数组属于同一块本地内存。
	if ((global_cmount.neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		proxy_free(perms);
	} else {
		// 旧协议的凭据由守护进程持有，需回传原标识。
		req.userperm = ptr_value(perms);

		// 直接使用全局连接，不重新建连，接口也不向调用者返回销毁错误。
		CEPH_RUN(&global_cmount, LIBCEPHFSD_OP_USERPERM_DESTROY, req,
			 ans);
	}
}

// 创建可供多个挂载请求使用的凭据，具体存储位置取决于全局协商。
__public UserPerm *ceph_userperm_new(uid_t uid, gid_t gid, int ngids,
				     gid_t *gidlist)
{
	CEPH_REQ(ceph_userperm_new, req, 1, ans, 0);
	UserPerm *perms;
	int32_t err;

	// 即使最终只分配本地副本，也要先确定守护进程支持的凭据格式。
	err = proxy_global_connect();
	// 建连失败时用空指针和正的错误号报告原因。
	if (err < 0) {
		errno = -err;
		return NULL;
	}

	/* We need to make use of the negotiation of the global mount since we
	 * don't have access to cmount here. Both negotiations should have
	 * the same setting for the embedded perms feature. */
	// 内嵌模式下每次请求自行携带身份，无需向服务端登记对象。
	if ((global_cmount.neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		// 按附加组个数为尾部数组分配空间，主组已在固定字段中。
		perms = proxy_malloc(sizeof(UserPerm) + sizeof(gid_t) * ngids);
		// 这条分配失败路径直接把负的 ENOMEM 写入错误号。
		if (perms == NULL) {
			errno = -ENOMEM;
			return NULL;
		}

		// 保存用户、主组和附加组数量，供后续请求编码。
		perms->uid = uid;
		perms->gid = gid;
		perms->count = ngids;
		// 复制组数组，使凭据不依赖调用者原数组的寿命。
		memcpy(perms->groups, gidlist, sizeof(gid_t) * ngids);

		return perms;
	}

	// 旧协议请求头按元素数声明附加组，数据段按字节数发送。
	req.uid = uid;
	req.gid = gid;
	req.groups = ngids;
	// 组列表随这次创建请求传送，后续操作只需携带凭据标识。
	CEPH_BUFF_ADD(req, gidlist, sizeof(gid_t) * ngids);

	// 通过全局连接让守护进程创建可复用的凭据。
	err = CEPH_RUN(&global_cmount, LIBCEPHFSD_OP_USERPERM_NEW, req, ans);
	// 成功时将远端标识包装为不透明指针，本地不能读取其字段。
	if (err >= 0) {
		return value_ptr(ans.userperm);
	}

	// 远端创建失败时将负返回值转为正的错误号。
	errno = -err;

	return NULL;
}

// 首次成功查询后复用进程内保存的版本字符串和数字。
__public const char *ceph_version(int *major, int *minor, int *patch)
{
	// 应答字符串存放在静态数组中，返回后仍可读取。
	static char cached_version[128];
	// 用负的主版本号标记尚未取得有效结果。
	static int32_t cached_major = -1, cached_minor, cached_patch;

	// 缓存命中时跳过建连和查询，此处没有锁来串行化首次查询。
	if (cached_major < 0) {
		CEPH_REQ(ceph_version, req, 0, ans, 1);
		int32_t err;

		// 版本文本走数据段，三个版本号由应答头提供。
		CEPH_BUFF_ADD(ans, cached_version, sizeof(cached_version));

		// 版本查询无需已创建的业务挂载。
		err = proxy_global_connect();
		// 只有全局连接可用时才发送版本请求。
		if (err >= 0) {
			err = CEPH_RUN(&global_cmount, LIBCEPHFSD_OP_VERSION,
				       req, ans);
		}

		// 失败时输出三个零并保留未命中标记，下次调用可重新查询。
		if (err < 0) {
			*major = 0;
			*minor = 0;
			*patch = 0;

			return "Unknown";
		}

		// 查询成功后保存各版本分量，后续调用直接复用。
		cached_major = ans.major;
		cached_minor = ans.minor;
		cached_patch = ans.patch;
	}

	// 首次成功和缓存命中都从静态字段填充调用者的输出。
	*major = cached_major;
	*minor = cached_minor;
	*patch = cached_patch;

	return cached_version;
}

// 查询挂载默认凭据，此接口只支持返回远端标识的模式。
__public UserPerm *ceph_mount_perms(struct ceph_mount_info *cmount)
{
	CEPH_REQ(ceph_mount_perms, req, 0, ans, 0);
	int32_t err;

	// 内嵌模式下直接拒绝查询，并将负的 EOPNOTSUPP 写入错误号。
	if ((cmount->neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		errno = -EOPNOTSUPP;
		return NULL;
	}

	// 通过实际挂载连接取得该挂载使用的凭据标识。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_MOUNT_PERMS, req, ans);
	// 请求失败时以空指针返回，并把负结果转成正的错误号。
	if (err < 0) {
		errno = -err;
		return NULL;
	}

	// 返回服务端持有的挂载凭据标识，本地没有对应的组数组。
	return value_ptr(ans.userperm);
}

// 在主连接上提交向量读写，完成结果由独立回调通道交付。
__public int64_t ceph_ll_nonblocking_readv_writev(
	struct ceph_mount_info *cmount, struct ceph_ll_io_info *io_info)
{
	// 写请求为每段数据预留向量，读请求的主应答不携带文件内容。
	CEPH_REQ(ceph_ll_nonblocking_readv_writev, req,
		 io_info->write ? io_info->iovcnt : 0, ans, 0);
	int32_t i, err;

	// 未协商异步读写时立即拒绝，不回退为同步调用。
	if ((cmount->neg.v1.enabled & PROXY_FEAT_ASYNC_IO) == 0) {
		return -EOPNOTSUPP;
	}

	// 回调线程凭校验标识找回原请求，完成前须保持请求对象和读向量有效。
	req.info = ptr_checksum(&cmount->async.random, io_info);
	// 文件句柄由服务端校验，偏移按文件字节传递。
	req.fh = (uintptr_t)io_info->fh;
	req.off = io_info->off;
	// 总长度从零累加，读写方向决定是否随请求发送数据。
	req.size = 0;
	req.write = io_info->write;
	// 分别传递写后是否同步和同步时是否仅要求数据的选项。
	req.fsync = io_info->fsync;
	req.syncdataonly = io_info->syncdataonly;

	// 按原向量顺序汇总所有分段，远端只需要连续数据或总接收长度。
	for (i = 0; i < io_info->iovcnt; i++) {
		// 只有写操作把各段内容放入主请求，读缓冲区留在本地供回调填充。
		if (io_info->write) {
			CEPH_BUFF_ADD(req, io_info->iov[i].iov_base,
				      io_info->iov[i].iov_len);
		}
		// 读写都按字节累加，读时服务端据此分配接收空间。
		req.size += io_info->iov[i].iov_len;
	}

	// 等待主连接上的提交应答，回调通道可独立推进。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_NONBLOCKING_RW, req, ans);
	// 通信或远端准备阶段报错时不能读取提交结果字段。
	if (err < 0) {
		return err;
	}

	// 这里返回底层提交值，完成时工作线程另写结果、分发读数据并调用原回调。
	return ans.res;
}

// 将密钥材料交给挂载端，并接收固定长度的密钥标识。
__public int32_t ceph_add_fscrypt_key(struct ceph_mount_info *cmount,
				      const char *key_data, int32_t key_len,
				      char *kid, int32_t user)
{
	CEPH_REQ(ceph_add_fscrypt_key, req, 1, ans, 1);

	// 透传用户参数，同时声明接收标识的字节数供服务端核对。
	req.user = user;
	req.kid = FSCRYPT_KEY_IDENTIFIER_SIZE;

	// 密钥按显式字节长度传送，允许内容中包含零字节。
	CEPH_DATA_ADD(req, key, key_data, key_len);

	// 为应答中的密钥标识登记固定大小的输出区。
	CEPH_BUFF_ADD(ans, kid, FSCRYPT_KEY_IDENTIFIER_SIZE);

	// 接口返回添加状态，标识本身通过应答数据交付。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_ADD_FSCRYPT_KEY, req, ans);
}

// 提交移除密钥的参数并在原结构中接收执行结果。
__public int32_t ceph_remove_fscrypt_key(struct ceph_mount_info *cmount,
					 struct fscrypt_remove_key_arg *arg,
					 int32_t user)
{
	CEPH_REQ(ceph_remove_fscrypt_key, req, 1, ans, 1);

	// 用户参数与移除参数结构分开编码。
	req.user = user;

	// 将结构大小写入请求头，服务端按移除参数的类型核对。
	CEPH_DATA_ADD(req, arg, arg, sizeof(struct fscrypt_remove_key_arg));

	// 先发后收使同一块存储可用于接收更新后的移除状态。
	CEPH_BUFF_ADD(ans, arg, sizeof(struct fscrypt_remove_key_arg));

	// 返回远端移除操作的结果。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_REMOVE_FSCRYPT_KEY, req, ans);
}

// 按密钥状态查询结构准备双向缓冲区。
__public int32_t ceph_get_fscrypt_key_status(
	struct ceph_mount_info *cmount, struct fscrypt_get_key_status_arg *arg)
{
	CEPH_REQ(ceph_get_fscrypt_key_status, req, 1, ans, 1);

	// 请求中声明的是状态查询结构的大小。
	CEPH_DATA_ADD(req, arg, arg, sizeof(struct fscrypt_get_key_status_arg));

	// 预期服务端将状态字段写回同一个参数结构。
	CEPH_BUFF_ADD(ans, arg, sizeof(struct fscrypt_get_key_status_arg));

	// 此处实际发送移除密钥的操作码，守护进程会按移除参数检查长度。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_REMOVE_FSCRYPT_KEY, req, ans);
}

// 为远端节点设置第二版文件系统加密策略。
__public int32_t ceph_ll_set_fscrypt_policy_v2(
	struct ceph_mount_info *cmount, Inode *in,
	const struct fscrypt_policy_v2 *policy)
{
	CEPH_REQ(ceph_ll_set_fscrypt_policy_v2, req, 1, ans, 0);

	// 通过挂载连接下的节点标识选择策略作用对象。
	req.inode = ptr_value(in);

	// 发送完整策略结构及其字节数，供服务端校验布局。
	CEPH_DATA_ADD(req, policy, policy, sizeof(struct fscrypt_policy_v2));

	// 设置操作只返回状态，无需接收策略副本。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_SET_FSCRYPT_POLICY_V2, req,
			    ans);
}

// 读取指定节点的第二版加密策略。
__public int32_t ceph_ll_get_fscrypt_policy_v2(struct ceph_mount_info *cmount,
					       Inode *in,
					       struct fscrypt_policy_v2 *policy)
{
	CEPH_REQ(ceph_ll_get_fscrypt_policy_v2, req, 0, ans, 1);

	// 指定目标节点并声明本端能接收的策略结构大小。
	req.inode = ptr_value(in);
	req.policy = sizeof(struct fscrypt_policy_v2);

	// 服务端校验大小后将策略写入这段应答空间。
	CEPH_BUFF_ADD(ans, policy, sizeof(struct fscrypt_policy_v2));

	// 查询状态和策略内容分别从应答头和数据段取得。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_GET_FSCRYPT_POLICY_V2, req,
			    ans);
}

// 将节点和加密标签交给服务端判断加密状态。
__public int32_t ceph_ll_is_encrypted(struct ceph_mount_info *cmount,
				      Inode *in, char *enctag)
{
	CEPH_REQ(ceph_ll_is_encrypted, req, 1, ans, 0);

	// 回传目标节点标识，实际节点由守护进程还原。
	req.inode = ptr_value(in);

	// 标签按字符串作为输入发送，本次应答没有标签输出段。
	CEPH_STR_ADD(req, tag, enctag);

	// 直接返回远端判断结果或负错误码。
	return CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_IS_ENCRYPTED, req, ans);
}

// 为指定节点提交非阻塞同步请求，完成时通过原请求对象通知调用者。
__public int64_t ceph_ll_nonblocking_fsync(struct ceph_mount_info *cmount,
					   Inode *in,
					   struct ceph_ll_io_info *io_info)
{
	CEPH_REQ(ceph_ll_nonblocking_fsync, req, 0, ans, 0);
	int32_t err;

	// 没有异步能力就无法接收完成消息，直接返回不支持。
	if ((cmount->neg.v1.enabled & PROXY_FEAT_ASYNC_IO) == 0) {
		return -EOPNOTSUPP;
	}

	// 回调端要校验标识并找回原请求，调用者须在完成前保持该对象有效。
	req.info = ptr_checksum(&cmount->async.random, io_info);
	// 同步目标由节点标识指定，数据同步范围取自请求对象。
	req.inode = ptr_value(in);
	req.syncdataonly = io_info->syncdataonly;

	// 主通道只负责交换提交请求和应答，最终结果由回调线程写入。
	err = CEPH_PROCESS(cmount, LIBCEPHFSD_OP_LL_NONBLOCKING_FSYNC, req,
			   ans);
	// 收发或服务端准备失败时优先返回该错误。
	if (err < 0) {
		return err;
	}

	// 此处只透传提交值，最终同步结果由工作线程在调用回调前写入。
	return ans.res;
}
