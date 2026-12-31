
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <sys/uio.h>
#include <getopt.h>
#include <endian.h>
#include <string.h>
#include <stdarg.h>

#include <linux/fscrypt.h>

#include "proxy_manager.h"
#include "proxy_link.h"
#include "proxy_helpers.h"
#include "proxy_log.h"
#include "proxy_requests.h"
#include "proxy_mount.h"
#include "proxy_async.h"

// 监听端把新连接交给同一管理器登记。
typedef struct _proxy_server {
	// 内嵌监听链路，接入回调可据此找回服务器。
	proxy_link_t link;
	// 借用进程管理器跟踪各连接的工作线程。
	proxy_manager_t *manager;
	// 新客户继承进程配置，创建挂载时继续使用。
	proxy_settings_t *settings;
} proxy_server_t;

// 每条主连接单独保存协商结果、句柄编码和收发空间。
typedef struct _proxy_client {
	// 管理器通过此成员启动并回收连接。
	proxy_worker_t worker;
	// 本次握手启用的特性决定请求中凭据的解释方式。
	proxy_link_negotiate_t neg;
	// 完成通知走独立套接字，允许主连接继续应答。
	proxy_async_t async;
	// 保存接入此客户的链路指针。
	proxy_link_t *link;
	// 挂载实例由此取得配置文件复制策略。
	proxy_settings_t *settings;
	// 同一连接发出的挂载、节点和打开句柄用这组参数还原。
	proxy_random_t random;
	// 同步应答复用的输出空间，异步读另行分配以免被后续请求覆盖。
	void *buffer;
	// 记录可直接复用的字节数，超出时另行分配。
	uint32_t buffer_size;
	// 主套接字承载请求头、附加数据和同步应答。
	int32_t sd;
} proxy_client_t;

// 进程级状态的生存期覆盖监听和连接工作线程。
typedef struct _proxy {
	// 统一管理线程退出和回收。
	proxy_manager_t manager;
	proxy_log_handler_t log_handler;
	// 启动时确定的设置供各连接共享。
	proxy_settings_t settings;
} proxy_t;

// 分派器传入请求头和附加数据字节数，负返回值会终止请求循环。
typedef int32_t (*proxy_handler_t)(proxy_client_t *, proxy_req_t *,
				   const void *data, int32_t data_size);

// 将底层回调参数与发送完成通知所需的状态放在一起。
typedef struct _proxy_async_io {
	// 底层经此结构回填结果并调用完成函数。
	struct ceph_ll_io_info io_info;
	// 服务端用一段连续空间对应客户端的多段读写。
	struct iovec iov;
	// 借用发起连接的回调通道，完成时仍需有效。
	proxy_async_t *async;
} proxy_async_io_t;

/* This is used for requests that are not associated with a cmount. */
// 独立创建的权限对象可跨挂载使用，编码参数由进程共享。
static proxy_random_t global_random;

// 只发送通用错误头，避免带出未填好的成功应答字段。
static int32_t send_error(proxy_client_t *client, int32_t error)
{
	proxy_link_ans_t ans;
	struct iovec iov[1];

	// 错误应答只占一个向量，无附加数据。
	iov[0].iov_base = &ans;
	iov[0].iov_len = sizeof(ans);

	// 业务错误写入应答，返回值表明发送是否成功。
	return proxy_link_ans_send(client->sd, error, iov, 1);
}

/* Macro to simplify request handling. */
// 业务结果只求值一次，负值改发错误头，非负值随专用应答发送。
#define CEPH_COMPLETE(_client, _err, _ans)                          \
	({                                                          \
		int32_t __err = (_err);                             \
		if (__err < 0) {                                    \
			__err = send_error(_client, __err);         \
		} else {                                            \
			__err = CEPH_RET(_client->sd, __err, _ans); \
		}                                                   \
		__err;                                              \
	})

#ifdef PROXY_TRACE
#define TRACE(_fmt, _args...) printf(_fmt "\n", ##_args)
#else
#define TRACE(_fmt, _args...) do { } while (0)
#endif

// 根据协商结果取得本次操作使用的身份，并交代调用方是否负责销毁。
static int32_t validate_perms(proxy_client_t *client, embedded_perms_t *embed,
			      uint32_t count, const gid_t *groups,
			      UserPerm **pperms, bool *embedded)
{
	UserPerm *perms;

	// 未启用内嵌凭据时，同一字段保存的是先前创建的权限句柄。
	if ((client->neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) == 0) {
		*embedded = false;
		// 借用已有对象，解码失败也不能由本次请求释放它。
		return ptr_check(&global_random, embed->ptr, (void **)pperms);
	}

	// 组数以 gid_t 元素计，UserPerm 构造时借用本帧中的组数组。
	perms = ceph_userperm_new(embed->uid, embed->gid, count,
				  (gid_t *)groups);
	// 分配失败时调用方仍沿用预置的未持有状态。
	if (perms == NULL) {
		return -ENOMEM;
	}

	// 只有新建成功才把销毁责任交给当前处理函数。
	*embedded = true;
	*pperms = perms;

	return 0;
}

// 查询服务端实际链接的库版本，供客户端取得版本号和文本。
static int32_t libcephfsd_version(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_version, ans, 1);
	const char *text;
	int32_t major, minor, patch;

	// 一次调用同时取出三个版本分量和说明串。
	text = ceph_version(&major, &minor, &patch);
	TRACE("ceph_version(%d, %d, %d) -> %s", major, minor, patch, text);

	ans.major = major;
	ans.minor = minor;
	ans.patch = patch;

	// 版本文本连同结尾零字节放入附加区。
	CEPH_STR_ADD(ans, text, text);

	return CEPH_RET(client->sd, 0, ans);
}

// 为使用独立凭据句柄的客户端创建可重复引用的身份。
static int32_t libcephfsd_userperm_new(proxy_client_t *client, proxy_req_t *req,
				       const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_userperm_new, ans, 0);
	UserPerm *userperm;
	int32_t err;

	// 内嵌模式不接受独立创建请求，此处直接向分派器返回负值。
	if ((client->neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		return -EOPNOTSUPP;
	}

	// 固定头提供主身份和组数，构造函数借用正文中的组数组而未复制。
	userperm = ceph_userperm_new(req->userperm_new.uid,
				     req->userperm_new.gid,
				     req->userperm_new.groups, (gid_t *)data);
	TRACE("ceph_userperm_new(%u, %u, %u) -> %p", req->userperm_new.uid,
	      req->userperm_new.gid, req->userperm_new.groups, userperm);

	// 默认按分配失败应答，只有非空对象才能发出句柄。
	err = -ENOMEM;
	if (userperm != NULL) {
		// 后续请求即使使用不同挂载也按全局参数解码。
		ans.userperm = ptr_checksum(&global_random, userperm);
		err = 0;
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 结束独立权限对象的使用期。
static int32_t libcephfsd_userperm_destroy(proxy_client_t *client,
					   proxy_req_t *req, const void *data,
					   int32_t data_size)
{
	CEPH_DATA(ceph_userperm_destroy, ans, 0);
	UserPerm *perms;
	int32_t err;

	// 内嵌凭据由各操作自行清理，不接受单独销毁。
	if ((client->neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		return -EOPNOTSUPP;
	}

	// 按创建时使用的全局参数还原权限对象。
	err = ptr_check(&global_random, req->userperm_destroy.userperm,
			(void **)&perms);

	// 解码出错时跳过销毁，交给通用错误应答。
	if (err >= 0) {
		ceph_userperm_destroy(perms);
		TRACE("ceph_userperm_destroy(%p)", perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 建立代理挂载对象，文件系统根目录留到挂载请求再确定。
static int32_t libcephfsd_create(proxy_client_t *client, proxy_req_t *req,
				 const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_create, ans, 0);
	proxy_mount_t *mount;
	const char *id;
	int32_t err;

	// 标识长度为零时把空指针传给创建接口。
	id = CEPH_STR_GET(req->create, id, data);

	// 让挂载层按客户端标识和共享设置建立实例。
	err = proxy_mount_create(&mount, client->settings, id);
	TRACE("ceph_create(%p, '%s') -> %d", mount, id, err);

	// 创建成功才向本连接发放挂载句柄。
	if (err >= 0) {
		ans.cmount = ptr_checksum(&client->random, mount);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 请求释放挂载对象，保留底层拒绝释放时的错误。
static int32_t libcephfsd_release(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_release, ans, 0);
	proxy_mount_t *mount;
	int32_t err;

	// 先按当前连接解码，避免对解码失败的值执行释放。
	err = ptr_check(&client->random, req->release.cmount, (void **)&mount);
	if (err >= 0) {
		// 实例释放成功后挂载层也会回收外层对象。
		err = proxy_mount_release(mount);
		TRACE("ceph_release(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 将客户端指定的配置文件交给对应挂载实例。
static int32_t libcephfsd_conf_read_file(proxy_client_t *client,
					 proxy_req_t *req, const void *data,
					 int32_t data_size)
{
	CEPH_DATA(ceph_conf_read_file, ans, 0);
	proxy_mount_t *mount;
	const char *path;
	int32_t err;

	// 先确定配置所属的挂载，失败时无需解析路径。
	err = ptr_check(&client->random, req->conf_read_file.cmount,
			(void **)&mount);
	if (err >= 0) {
		// 路径字段记录含终止符的长度，零表示未指定。
		path = CEPH_STR_GET(req->conf_read_file, path, data);

		// 文件复制和配置记录策略由挂载层决定。
		err = proxy_mount_config(mount, path);
		TRACE("ceph_conf_read_file(%p, '%s') ->%d", mount, path, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 在双方缓冲区都能容纳的范围内查询配置值。
static int32_t libcephfsd_conf_get(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_conf_get, ans, 1);
	proxy_mount_t *mount;
	const char *option;
	void *buffer;
	uint32_t size;
	int32_t err;

	// 借用本连接的缓冲区保存返回字符串。
	buffer = client->buffer;
	size = client->buffer_size;
	// 调用方给出的字节上限更小时按该上限查询。
	if (req->conf_get.size < size) {
		size = req->conf_get.size;
	}
	// 选项名只在挂载句柄通过校验后使用。
	err = ptr_check(&client->random, req->conf_get.cmount,
			(void **)&mount);
	if (err >= 0) {
		option = CEPH_STR_GET(req->conf_get, option, data);

		// 将容量限制传到底层，避免发送截断的选项值。
		err = proxy_mount_get(mount, option, buffer, size);
		TRACE("ceph_conf_get(%p, '%s', '%s') -> %d", mount, option,
		      (char *)buffer, err);

		// 仅成功时附上实际字符串及末尾零字节。
		if (err >= 0) {
			CEPH_DATA_ADD(ans, value, buffer, strlen(buffer) + 1);
		}
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 从连续存放的选项名和值更新挂载配置。
static int32_t libcephfsd_conf_set(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_conf_set, ans, 0);
	proxy_mount_t *mount;
	const char *option, *value;
	int32_t err;

	// 解码失败则不对实例作任何修改。
	err = ptr_check(&client->random, req->conf_set.cmount, (void **)&mount);
	if (err >= 0) {
		option = CEPH_STR_GET(req->conf_set, option, data);
		// 按选项名的编码字节数跳到值的起点。
		value = CEPH_STR_GET(req->conf_set, value,
				     (const char *)(data) + req->conf_set.option);

		// 将这对配置交给实例层记录和应用。
		err = proxy_mount_set(mount, option, value);
		TRACE("ceph_conf_set(%p, '%s', '%s') -> %d", mount, option,
		      value, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 初始化已创建的实例，挂载根路径由后续操作设置。
static int32_t libcephfsd_init(proxy_client_t *client, proxy_req_t *req,
			       const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_init, ans, 0);
	proxy_mount_t *mount;
	int32_t err;

	// 只有成功还原挂载对象才能进入初始化阶段。
	err = ptr_check(&client->random, req->init.cmount, (void **)&mount);
	if (err >= 0) {
		// 将实例初始化结果直接作为业务状态。
		err = proxy_mount_init(mount);
		TRACE("ceph_init(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 为挂载选择目标文件系统。
static int32_t libcephfsd_select_filesystem(proxy_client_t *client,
					    proxy_req_t *req, const void *data,
					    int32_t data_size)
{
	CEPH_DATA(ceph_select_filesystem, ans, 0);
	proxy_mount_t *mount;
	const char *fs;
	int32_t err;

	// 先定位挂载实例，再读取可选的文件系统名。
	err = ptr_check(&client->random, req->select_filesystem.cmount,
			(void **)&mount);
	if (err >= 0) {
		fs = CEPH_STR_GET(req->select_filesystem, fs, data);

		// 将名称交给挂载层参与实例配置。
		err = proxy_mount_select(mount, fs);
		TRACE("ceph_select_filesystem(%p, '%s') -> %d", mount, fs, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 建立该挂载独有的根目录与当前目录视图。
static int32_t libcephfsd_mount(proxy_client_t *client, proxy_req_t *req,
				const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_mount, ans, 0);
	proxy_mount_t *mount;
	const char *root;
	int32_t err;

	// 校验创建阶段返回的挂载句柄。
	err = ptr_check(&client->random, req->mount.cmount, (void **)&mount);
	if (err >= 0) {
		// 未指定路径时挂载层会从文件系统根目录开始。
		root = CEPH_STR_GET(req->mount, root, data);

		// 挂载层取得底层实例后解析根路径，失败时负责撤销引用。
		err = proxy_mount_mount(mount, root);
		TRACE("ceph_mount(%p, '%s') -> %d", mount, root, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 卸载当前视图，挂载对象仍由单独的释放请求管理。
static int32_t libcephfsd_unmount(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_unmount, ans, 0);
	proxy_mount_t *mount;
	int32_t err;

	// 先核对连接上的挂载句柄，失败时保留原状态。
	err = ptr_check(&client->random, req->unmount.cmount, (void **)&mount);

	if (err >= 0) {
		// 挂载层先放下根和当前目录引用，再退出实例挂载。
		err = proxy_mount_unmount(mount);
		TRACE("ceph_unmount(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 查询指定节点所见的文件系统容量统计。
static int32_t libcephfsd_ll_statfs(proxy_client_t *client, proxy_req_t *req,
				    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_statfs, ans, 1);
	struct statvfs st;
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	int32_t err;

	// 先还原挂载上下文，再解码统计所针对的节点。
	err = ptr_check(&client->random, req->ll_statfs.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_statfs.inode,
				(void **)&inode);
	}

	// 两次校验均成功才登记应答所借用的栈上结构。
	if (err >= 0) {
		CEPH_BUFF_ADD(ans, &st, sizeof(st));

		// 底层填充统计字段，失败时通用错误头会省略该结构。
		err = ceph_ll_statfs(proxy_cmount(mount), inode, &st);
		TRACE("ceph_ll_statfs(%p, %p) -> %d", mount, inode, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 在指定父目录下查找一个名字，成功时同时返回节点和属性。
static int32_t libcephfsd_ll_lookup(proxy_client_t *client, proxy_req_t *req,
				    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_lookup, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *parent = NULL, *out = NULL;
	const char *name;
	UserPerm *perms = NULL;
	uint32_t want, flags;
	int32_t err;
	bool embedded;

	// 在任何可能失败的校验前标记尚未取得临时凭据。
	embedded = false;

	// 取出单个目录项名，越过其全部字节后才是附加组。
	name = CEPH_STR_GET(req->ll_lookup, name, data);
	data = (const char *)data + req->ll_lookup.name;

	// 挂载句柄决定本次查找使用的根边界。
	err = ptr_check(&client->random, req->ll_lookup.cmount,
			(void **)&mount);
	// 挂载解码成功后才取父节点。
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_lookup.parent,
				(void **)&parent);
	}
	// 用协商的凭据格式解释组列表或复用权限句柄。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_lookup.userperm,
				     req->ll_lookup.ngroups, data, &perms,
				     &embedded);
	}
	// 凭据就绪后透传属性掩码和查找标志。
	if (err >= 0) {
		want = req->ll_lookup.want;
		flags = req->ll_lookup.flags;

		// 登记属性输出地址，实际发送发生在查找之后。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 长度为零会解出空指针，不能继续比较目录名。
		if (name == NULL) {
			err = proxy_log(LOG_ERR, EINVAL,
					"NULL name passed to ceph_ll_lookup()");
		} else {
			// Forbid going outside of the root mount point
			// 只在代理根处把上级改为自身，子目录仍可正常向上查找。
			if ((parent == mount->root) &&
			    (strcmp(name, "..") == 0)) {
				name = ".";
			}

			// Client 按配置检查父目录访问权限，再遍历路径并为成功结果增加引用。
			err = ceph_ll_lookup(proxy_cmount(mount), parent, name,
					     &out, &stx, want, flags, perms);
		}

		TRACE("ceph_ll_lookup(%p, %p, '%s', %p, %x, %x, %p) -> %d",
		      mount, parent, name, out, want, flags, perms, err);

		// 成功才发布节点句柄，随后可用 ll_put 归还引用。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, out);
		}
	}

	// 即使查找失败也要销毁本次构造的身份。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 按节点号取得引用，无需在代理中逐段解析路径。
static int32_t libcephfsd_ll_lookup_inode(proxy_client_t *client,
					  proxy_req_t *req, const void *data,
					  int32_t data_size)
{
	CEPH_DATA(ceph_ll_lookup_inode, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode;
	struct inodeno_t ino;
	int32_t err;

	// 先确定节点号所属的底层挂载。
	err = ptr_check(&client->random, req->ll_lookup_inode.cmount,
			(void **)&mount);
	if (err >= 0) {
		ino = req->ll_lookup_inode.ino;

		// 由低层接口查找节点号并交出节点引用。
		err = ceph_ll_lookup_inode(proxy_cmount(mount), ino, &inode);
		TRACE("ceph_ll_lookup_inode(%p, %lu, %p) -> %d", mount, ino.val,
		      inode, err);

		// 只将成功取得的指针编码给本连接。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, inode);
		}
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 返回本次挂载选定的根，允许多个视图共享底层实例。
static int32_t libcephfsd_ll_lookup_root(proxy_client_t *client,
					 proxy_req_t *req, const void *data,
					 int32_t data_size)
{
	CEPH_DATA(ceph_ll_lookup_root, ans, 0);
	proxy_mount_t *mount;
	int32_t err;

	// 挂载句柄校验后才能使用缓存的根节点及其编号。
	err = ptr_check(&client->random, req->ll_lookup_root.cmount,
			(void **)&mount);
	if (err >= 0) {
		/* The libcephfs view of the root of the mount could be
		 * different than ours, so we can't rely on
		 * ceph_ll_lookup_root(). We fake it by returning the cached
		 * root inode at the time of mount. */
		// 通过按号查找为此次返回另取引用，保留挂载自身的引用。
		err = proxy_inode_ref(mount, mount->root_ino);
		TRACE("ceph_ll_lookup_root(%p, %p) -> %d", mount, mount->root,
		      err);

		// 引用取得成功后才向客户端返回缓存节点。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, mount->root);
		}
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 归还一次低层节点引用。
static int32_t libcephfsd_ll_put(proxy_client_t *client, proxy_req_t *req,
				 const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_put, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	int32_t err;

	// 依次恢复挂载和待归还节点，保留首次解码错误。
	err = ptr_check(&client->random, req->ll_put.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_put.inode,
				(void **)&inode);
	}

	// 只有两者都可解码时才调用底层放引用。
	if (err >= 0) {
		err = ceph_ll_put(proxy_cmount(mount), inode);
		TRACE("ceph_ll_put(%p, %p) -> %d", mount, inode, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 从代理根或当前目录出发解析完整路径。
static int32_t libcephfsd_ll_walk(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_walk, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *inode;
	const char *path;
	UserPerm *perms = NULL;
	uint32_t want, flags;
	int32_t err;
	bool embedded;

	embedded = false;

	// 跳过路径字符串，后续字节供内嵌组列表使用。
	path = CEPH_STR_GET(req->ll_walk, path, data);
	data = (const char *)data + req->ll_walk.path;

	// 从挂载中取得路径解析所需的独立目录视图。
	err = ptr_check(&client->random, req->ll_walk.cmount, (void **)&mount);
	// 挂载有效后才按请求身份准备路径遍历。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_walk.userperm,
				     req->ll_walk.ngroups, data, &perms,
				     &embedded);
	}
	// 属性掩码和标志决定解析时需要的元数据。
	if (err >= 0) {
		want = req->ll_walk.want;
		flags = req->ll_walk.flags;

		// 成功应答附带最后一个节点的属性。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 此处只需节点和属性，无需分配规范化路径字符串。
		err = proxy_path_resolve(mount, path, &inode, &stx, want, flags,
					 perms, NULL);
		TRACE("ceph_ll_walk(%p, '%s', %p, %x, %x, %p) -> %d", mount,
		      path, inode, want, flags, perms, err);

		// 返回节点供后续低层操作引用。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, inode);
		}
	}

	// 遍历中途失败也按凭据来源决定是否销毁。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 切换代理挂载的当前目录，保持共享实例的目录状态不变。
static int32_t libcephfsd_chdir(proxy_client_t *client, proxy_req_t *req,
				const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_chdir, ans, 0);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *inode;
	const char *path;
	char *realpath;
	int32_t err;

	// 从请求指定的挂载取出原有目录视图。
	err = ptr_check(&client->random, req->chdir.cmount, (void **)&mount);
	if (err >= 0) {
		path = CEPH_STR_GET(req->chdir, path, data);

		/* Since the libcephfs mount may be shared, we can't really
		 * change the current directory to avoid interferences with
		 * other users, so we just lookup the new directory and keep an
		 * internal reference. */
		// 用挂载身份解析路径，同时取得新引用、节点号和路径文本。
		err = proxy_path_resolve(mount, path, &inode, &stx,
					 CEPH_STATX_INO, 0, mount->perms,
					 &realpath);
		TRACE("ceph_chdir(%p, '%s') -> %d", mount, path, err);
		// 解析失败保留旧目录，成功后才释放原引用并接管新引用。
		if (err >= 0) {
			ceph_ll_put(proxy_cmount(mount), mount->cwd);
			mount->cwd = inode;
			mount->cwd_ino = stx.stx_ino;

			/* TODO: This path may become outdated if the parent
			 *       directories are moved, however this seems the
			 *       best we can do for now. */
			// 替换旧路径，缓存长度按字节计算且不含终止符。
			proxy_free(mount->cwd_path);
			mount->cwd_path = realpath;
			mount->cwd_path_len = strlen(realpath);
		}
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 读取挂载本地保存的工作目录名。
static int32_t libcephfsd_getcwd(proxy_client_t *client, proxy_req_t *req,
				 const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_getcwd, ans, 1);
	proxy_mount_t *mount;
	const char *path;
	int32_t err;

	// 先还原视图，避免从共享实例读取其他目录状态。
	err = ptr_check(&client->random, req->getcwd.cmount, (void **)&mount);

	if (err >= 0) {
		/* We just return the cached name from the last chdir(). */
		path = mount->cwd_path;
		TRACE("ceph_getcwd(%p) -> '%s'", mount, path);
		// 发送缓存字符串的副本内容，所有权仍在挂载对象。
		CEPH_STR_ADD(ans, path, path);
		err = 0;
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 从已打开的目录流取一项，并单独标记目录末尾。
static int32_t libcephfsd_readdir(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_readdir, ans, 1);
	struct dirent de;
	proxy_mount_t *mount;
	struct ceph_dir_result *dirp = NULL;
	int32_t err;

	// 先后校验挂载和保存遍历位置的目录句柄。
	err = ptr_check(&client->random, req->readdir.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->readdir.dir,
				(void **)&dirp);
	}

	// 校验成功后把下一项写入本地结构。
	if (err >= 0) {
		err = ceph_readdir_r(proxy_cmount(mount), dirp, &de);
		TRACE("ceph_readdir_r(%p, %p, %p) -> %d", mount, dirp, &de,
		      err);
		// 零表示到达末尾，负值由错误应答截走。
		ans.eod = true;
		// 正值才携带目录项，名称只发到末尾零字节。
		if (err > 0) {
			ans.eod = false;
			CEPH_BUFF_ADD(ans, &de,
				      offset_of(struct dirent, d_name) +
					      strlen(de.d_name) + 1);
		}
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 将已有目录流的遍历位置复位。
static int32_t libcephfsd_rewinddir(proxy_client_t *client, proxy_req_t *req,
				    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_rewinddir, ans, 0);
	proxy_mount_t *mount;
	struct ceph_dir_result *dirp = NULL;
	int32_t err;

	// 在当前连接恢复挂载和目录流，任一步失败都不移动游标。
	err = ptr_check(&client->random, req->rewinddir.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->rewinddir.dir,
				(void **)&dirp);
	}

	// 底层复位没有返回值，正常应答沿用校验成功状态。
	if (err >= 0) {
		ceph_rewinddir(proxy_cmount(mount), dirp);
		TRACE("ceph_rewinddir(%p, %p)", mount, dirp);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 用请求身份打开已查到的节点并返回文件句柄。
static int32_t libcephfsd_ll_open(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_open, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	UserPerm *perms = NULL;
	struct Fh *fh;
	int32_t flags, err;
	bool embedded;

	embedded = false;

	// 先定位挂载，再还原被打开的节点。
	err = ptr_check(&client->random, req->ll_open.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_open.inode,
				(void **)&inode);
	}
	// 打开请求没有前置路径，正文从附加组开始。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_open.userperm,
				     req->ll_open.ngroups, data, &perms,
				     &embedded);
	}
	// 校验通过后取出调用方的打开标志。
	if (err >= 0) {
		flags = req->ll_open.flags;

		// 底层根据节点、访问模式和身份建立打开状态。
		err = ceph_ll_open(proxy_cmount(mount), inode, flags, &fh,
				   perms);
		TRACE("ceph_ll_open(%p, %p, %x, %p, %p) -> %d", mount, inode,
		      flags, fh, perms, err);

		// 仅成功时发放供读写和关闭使用的句柄。
		if (err >= 0) {
			ans.fh = ptr_checksum(&client->random, fh);
		}
	}

	// 打开状态由文件句柄持有，请求临时凭据在此归还。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 在父目录下创建并打开文件，同时交回节点和文件句柄。
static int32_t libcephfsd_ll_create(proxy_client_t *client, proxy_req_t *req,
				    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_create, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *parent = NULL, *inode;
	struct Fh *fh;
	const char *name;
	UserPerm *perms = NULL;
	mode_t mode;
	uint32_t want, flags;
	int32_t oflags, err;
	bool embedded;

	embedded = false;

	// 新文件名占据正文首段，其后才是组数组。
	name = CEPH_STR_GET(req->ll_create, name, data);
	data = (const char *)data + req->ll_create.name;

	// 按连接先校验挂载，再校验创建所在的父目录。
	err = ptr_check(&client->random, req->ll_create.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_create.parent,
				(void **)&parent);
	}
	// 父目录解码成功后才构造本次创建使用的身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_create.userperm,
				     req->ll_create.ngroups, data, &perms,
				     &embedded);
	}
	// 区分创建模式、打开标志和属性查询参数。
	if (err >= 0) {
		mode = req->ll_create.mode;
		oflags = req->ll_create.oflags;
		want = req->ll_create.want;
		flags = req->ll_create.flags;

		// 将属性输出空间加入成功应答。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 一次底层调用同时产生节点引用和打开状态。
		err = ceph_ll_create(proxy_cmount(mount), parent, name, mode,
				     oflags, &inode, &fh, &stx, want, flags,
				     perms);
		TRACE("ceph_ll_create(%p, %p, '%s', %o, %x, %p, %p, %x, %x, "
		      "%p) -> %d",
		      mount, parent, name, mode, oflags, inode, fh, want, flags,
		      perms, err);

		// 两种句柄分别供关闭文件和归还节点使用。
		if (err >= 0) {
			ans.fh = ptr_checksum(&client->random, fh);
			ans.inode = ptr_checksum(&client->random, inode);
		}
	}

	// 创建失败也需释放已构造的临时权限对象。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 创建指定类型的节点，仅返回节点引用及属性。
static int32_t libcephfsd_ll_mknod(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_mknod, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *parent = NULL, *inode;
	const char *name;
	UserPerm *perms = NULL;
	dev_t rdev;
	mode_t mode;
	uint32_t want, flags;
	int32_t err;
	bool embedded;

	embedded = false;

	// 按名称字节数定位紧随其后的附加组。
	name = CEPH_STR_GET(req->ll_mknod, name, data);
	data = (const char *)data + req->ll_mknod.name;

	// 挂载和父目录均须在本连接上解码成功。
	err = ptr_check(&client->random, req->ll_mknod.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_mknod.parent,
				(void **)&parent);
	}
	// 为创建节点取得请求身份，失败则跳过底层操作。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_mknod.userperm,
				     req->ll_mknod.ngroups, data, &perms,
				     &embedded);
	}
	// 模式包含节点类型，设备节点还需传入设备号。
	if (err >= 0) {
		mode = req->ll_mknod.mode;
		rdev = req->ll_mknod.rdev;
		want = req->ll_mknod.want;
		flags = req->ll_mknod.flags;

		// 预留返回属性的向量位置。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 连同属性选择参数提交建节点操作。
		err = ceph_ll_mknod(proxy_cmount(mount), parent, name, mode,
				    rdev, &inode, &stx, want, flags, perms);
		TRACE("ceph_ll_mknod(%p, %p, '%s', %o, %lx, %p, %x, %x, %p) -> "
		      "%d",
		      mount, parent, name, mode, rdev, inode, want, flags,
		      perms, err);

		// 成功时编码新节点，此操作没有打开文件句柄。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, inode);
		}
	}

	// 仅内嵌模式在这里结束权限对象的生存期。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 关闭打开状态，节点引用另由 ll_put 归还。
static int32_t libcephfsd_ll_close(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_close, ans, 0);
	proxy_mount_t *mount;
	struct Fh *fh = NULL;
	int32_t err;

	// 依次解码挂载和打开时返回的文件句柄。
	err = ptr_check(&client->random, req->ll_close.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_close.fh,
				(void **)&fh);
	}

	// 通过校验才将关闭请求交给底层释放打开状态。
	if (err >= 0) {
		err = ceph_ll_close(proxy_cmount(mount), fh);
		TRACE("ceph_ll_close(%p, %p) -> %d", mount, fh, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 在同一挂载的一对父目录之间重命名目录项。
static int32_t libcephfsd_ll_rename(proxy_client_t *client, proxy_req_t *req,
				    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_rename, ans, 0);
	proxy_mount_t *mount;
	struct Inode *old_parent = NULL, *new_parent = NULL;
	const char *old_name, *new_name;
	UserPerm *perms = NULL;
	int32_t err;
	bool embedded;

	embedded = false;

	// 两个名字按旧名、新名排列，分别按含终止符的长度前进。
	old_name = CEPH_STR_GET(req->ll_rename, old_name, data);
	data = (const char *)data + req->ll_rename.old_name;
	new_name = CEPH_STR_GET(req->ll_rename, new_name, data);
	data = (const char *)data + req->ll_rename.new_name;

	// 确定共同挂载后先恢复源目录。
	err = ptr_check(&client->random, req->ll_rename.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_rename.old_parent,
				(void **)&old_parent);
	}
	// 目标父目录可与源目录不同，需要单独解码。
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_rename.new_parent,
				(void **)&new_parent);
	}
	// 两个名称之后的正文才可解释为组列表。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_rename.userperm,
				     req->ll_rename.ngroups, data, &perms,
				     &embedded);
	}
	// 所有参数就绪后将两组目录和名字交给一次重命名调用。
	if (err >= 0) {
		err = ceph_ll_rename(proxy_cmount(mount), old_parent, old_name,
				     new_parent, new_name, perms);
		TRACE("ceph_ll_rename(%p, %p, '%s', %p, '%s', %p) -> %d", mount,
		      old_parent, old_name, new_parent, new_name, perms, err);
	}

	// 无论重命名结果如何，仅清理临时构造的身份。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 按指定基准调整文件位置，用应答字段保留完整偏移。
static int32_t libcephfsd_ll_lseek(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_lseek, ans, 0);
	proxy_mount_t *mount;
	struct Fh *fh = NULL;
	off_t offset, pos;
	int32_t whence, err;

	// 文件位置属于打开句柄，需在挂载之后单独还原。
	err = ptr_check(&client->random, req->ll_lseek.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_lseek.fh,
				(void **)&fh);
	}
	// 字节偏移与计算基准共同决定新位置。
	if (err >= 0) {
		offset = req->ll_lseek.offset;
		whence = req->ll_lseek.whence;

		// 调用底层定位并立即保存取负后的 errno。
		pos = ceph_ll_lseek(proxy_cmount(mount), fh, offset, whence);
		err = -errno;
		TRACE("ceph_ll_lseek(%p, %p, %ld, %d) -> %ld (%d)", mount, fh,
		      offset, whence, pos, -err);

		// 非负位置包括文件起点，此时忽略此前保存的 errno。
		if (pos >= 0) {
			ans.offset = pos;
			err = 0;
		}
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 同步读取指定字节范围，按实际读取量组织应答。
static int32_t libcephfsd_ll_read(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_read, ans, 1);
	proxy_mount_t *mount;
	struct Fh *fh = NULL;
	void *buffer;
	uint64_t len;
	int64_t offset;
	uint32_t size;
	int32_t err;

	// 小请求默认借用连接空间，发送结束前不能覆盖。
	buffer = client->buffer;

	// 先恢复挂载和文件句柄，避免无效请求占用额外读空间。
	err = ptr_check(&client->random, req->ll_read.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_read.fh,
				(void **)&fh);
	}
	// 读起点和期望长度均按字节传递。
	if (err >= 0) {
		offset = req->ll_read.offset;
		len = req->ll_read.len;

		size = client->buffer_size;
		// 大于复用容量时单独申请完整请求长度。
		if (len > size) {
			buffer = proxy_malloc(len);
			// 分配失败转入错误应答，不执行底层读取。
			if (buffer == NULL) {
				err = -ENOMEM;
			}
		}
		// 读取结果同时表示错误或可发送的字节数。
		if (err >= 0) {
			err = ceph_ll_read(proxy_cmount(mount), fh, offset, len,
					   buffer);
			TRACE("ceph_ll_read(%p, %p, %ld, %lu) -> %d", mount, fh,
			      offset, len, err);

			// 短读只发有效前缀，读到末尾可返回零字节。
			if (err >= 0) {
				CEPH_BUFF_ADD(ans, buffer, err);
			}
		}
	}

	// 发送会引用读缓冲区，必须先完成发送再回收。
	err = CEPH_COMPLETE(client, err, ans);

	// 独立分配的空间即使发送失败也在这里释放。
	if (buffer != client->buffer) {
		proxy_free(buffer);
	}

	return err;
}

// 同步写入请求正文，将实际写入量交给调用方。
static int32_t libcephfsd_ll_write(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_write, ans, 0);
	proxy_mount_t *mount;
	struct Fh *fh = NULL;
	uint64_t len;
	int64_t offset;
	int32_t err;

	// 两个句柄都通过解码后才允许写入。
	err = ptr_check(&client->random, req->ll_write.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_write.fh,
				(void **)&fh);
	}
	// 直接采用请求头中的字节偏移和长度。
	if (err >= 0) {
		offset = req->ll_write.offset;
		len = req->ll_write.len;

		// 借用当前帧数据完成写调用，此处没有追加同步操作。
		err = ceph_ll_write(proxy_cmount(mount), fh, offset, len, data);
		TRACE("ceph_ll_write(%p, %p, %ld, %lu) -> %d", mount, fh,
		      offset, len, err);
	}

	// 返回写入字节数或错误，发送失败另由连接循环处理。
	return CEPH_COMPLETE(client, err, ans);
}

// 在目标目录为已有节点增加硬链接。
static int32_t libcephfsd_ll_link(proxy_client_t *client, proxy_req_t *req,
				  const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_link, ans, 0);
	proxy_mount_t *mount;
	struct Inode *parent = NULL, *inode = NULL;
	const char *name;
	UserPerm *perms = NULL;
	int32_t err;
	bool embedded;

	embedded = false;

	// 跳过新链接名称后才能读取附加组。
	name = CEPH_STR_GET(req->ll_link, name, data);
	data = (const char *)data + req->ll_link.name;

	// 先在挂载上下文中还原要链接的源节点。
	err = ptr_check(&client->random, req->ll_link.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_link.inode,
				(void **)&inode);
	}
	// 目标父目录独立于源节点，需要另行校验。
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_link.parent,
				(void **)&parent);
	}
	// 在所有句柄可用后取得创建链接的身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_link.userperm,
				     req->ll_link.ngroups, data, &perms,
				     &embedded);
	}
	// 将已有节点和新目录项一起提交，不复制文件内容。
	if (err >= 0) {
		err = ceph_ll_link(proxy_cmount(mount), inode, parent, name,
				   perms);
		TRACE("ceph_ll_link(%p, %p, %p, '%s', %p) -> %d", mount, inode,
		      parent, name, perms, err);
	}

	// 链接调用结束后销毁请求独享的凭据。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 从父目录删除指定名字的目录项。
static int32_t libcephfsd_ll_unlink(proxy_client_t *client, proxy_req_t *req,
				    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_unlink, ans, 0);
	proxy_mount_t *mount;
	struct Inode *parent = NULL;
	const char *name;
	UserPerm *perms = NULL;
	int32_t err;
	bool embedded;

	embedded = false;

	// 提取待删名称并把正文指针移到附加组。
	name = CEPH_STR_GET(req->ll_unlink, name, data);
	data = (const char *)data + req->ll_unlink.name;

	// 删除按父目录和名字定位，只需解码挂载及父目录。
	err = ptr_check(&client->random, req->ll_unlink.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_unlink.parent,
				(void **)&parent);
	}
	// 父目录有效时再准备删除操作使用的身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_unlink.userperm,
				     req->ll_unlink.ngroups, data, &perms,
				     &embedded);
	}
	// 以请求身份执行解除链接，底层决定能否删除。
	if (err >= 0) {
		err = ceph_ll_unlink(proxy_cmount(mount), parent, name, perms);
		TRACE("ceph_ll_unlink(%p, %p, '%s', %p) -> %d", mount, parent,
		      name, perms, err);
	}

	// 调用结束即释放内嵌身份，独立句柄继续有效。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 查询已有节点的指定属性并随应答返回。
static int32_t libcephfsd_ll_getattr(proxy_client_t *client, proxy_req_t *req,
				     const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_getattr, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	UserPerm *perms = NULL;
	uint32_t want, flags;
	int32_t err;
	bool embedded;

	embedded = false;

	// 先验证挂载，再取得目标节点，失败则不查询。
	err = ptr_check(&client->random, req->ll_getattr.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_getattr.inode,
				(void **)&inode);
	}
	// 正文起点直接提供本次查询所需的附加组。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_getattr.userperm,
				     req->ll_getattr.ngroups, data, &perms,
				     &embedded);
	}
	// 将所需属性集合和查询标志原样交给底层。
	if (err >= 0) {
		want = req->ll_getattr.want;
		flags = req->ll_getattr.flags;

		// 先登记输出地址，查询失败时不发属性块。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 使用请求身份填充 statx 结果。
		err = ceph_ll_getattr(proxy_cmount(mount), inode, &stx, want,
				      flags, perms);
		TRACE("ceph_ll_getattr(%p, %p, %x, %x, %p) -> %d", mount, inode,
		      want, flags, perms, err);
	}

	// 释放临时身份不会改变栈上的查询结果。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 按掩码把请求中的属性应用于目标节点。
static int32_t libcephfsd_ll_setattr(proxy_client_t *client, proxy_req_t *req,
				     const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_setattr, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	UserPerm *perms = NULL;
	int32_t mask, err;
	bool embedded;

	embedded = false;

	// 只有挂载和节点都还原成功才能修改属性。
	err = ptr_check(&client->random, req->ll_setattr.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_setattr.inode,
				(void **)&inode);
	}
	// 此处把正文起点传作组列表，而发送端先放 statx 再追加组。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_setattr.userperm,
				     req->ll_setattr.ngroups, data, &perms,
				     &embedded);
	}
	// 掩码限定本次允许更新的属性字段。
	if (err >= 0) {
		mask = req->ll_setattr.mask;

		// 底层从同一正文起点读取 statx 结构。
		err = ceph_ll_setattr(proxy_cmount(mount), inode, (void *)data,
				      mask, perms);
		TRACE("ceph_ll_setattr(%p, %p, %x, %p) -> %d", mount, inode,
		      mask, perms, err);
	}

	// 修改失败时同样需要清理临时凭据。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 对打开文件的指定字节区间执行空间管理操作。
static int32_t libcephfsd_ll_fallocate(proxy_client_t *client, proxy_req_t *req,
				       const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_fallocate, ans, 0);
	proxy_mount_t *mount;
	struct Fh *fh = NULL;
	int64_t offset, len;
	mode_t mode;
	int32_t err;

	// 挂载解码成功后取出文件句柄，失败则跳过空间操作。
	err = ptr_check(&client->random, req->ll_fallocate.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_fallocate.fh,
				(void **)&fh);
	}
	// 模式决定区间操作的语义，偏移和长度均以字节计。
	if (err >= 0) {
		mode = req->ll_fallocate.mode;
		offset = req->ll_fallocate.offset;
		len = req->ll_fallocate.length;

		// 将整个区间交给低层接口，代理不自行划分对象。
		err = ceph_ll_fallocate(proxy_cmount(mount), fh, mode, offset,
					len);
		TRACE("ceph_ll_fallocate(%p, %p, %o, %ld, %lu) -> %d", mount,
		      fh, mode, offset, len, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 在主连接上等待打开文件的同步调用返回。
static int32_t libcephfsd_ll_fsync(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_fsync, ans, 0);
	proxy_mount_t *mount;
	struct Fh *fh = NULL;
	int32_t dataonly, err;

	// 先解码挂载和文件句柄，定位要同步的打开文件。
	err = ptr_check(&client->random, req->ll_fsync.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_fsync.fh,
				(void **)&fh);
	}
	// 非零时请求只同步数据，零时也要求同步元数据。
	if (err >= 0) {
		dataonly = req->ll_fsync.dataonly;

		// 底层同步结果直接进入主应答，无另一路完成通知。
		err = ceph_ll_fsync(proxy_cmount(mount), fh, dataonly);
		TRACE("ceph_ll_fsync(%p, %p, %d) -> %d", mount, fh, dataonly,
		      err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 支持先查询扩展属性名列表长度，再按容量读取列表。
static int32_t libcephfsd_ll_listxattr(proxy_client_t *client, proxy_req_t *req,
				       const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_listxattr, ans, 1);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	UserPerm *perms = NULL;
	void *buffer;
	size_t size;
	int32_t err;
	bool embedded;

	// 默认复用连接空间，提前失败时也能统一收尾。
	buffer = client->buffer;
	embedded = false;

	// 在当前挂载内定位待枚举属性的节点。
	err = ptr_check(&client->random, req->ll_listxattr.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_listxattr.inode,
				(void **)&inode);
	}
	// 节点解码成功才为枚举操作取得凭据。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_listxattr.userperm,
				     req->ll_listxattr.ngroups, data, &perms,
				     &embedded);
	}
	// 请求字段给出可接收的字节数，零表示只问长度。
	if (err >= 0) {
		size = req->ll_listxattr.size;
		// 超过常驻空间时按请求容量临时分配。
		if (size > client->buffer_size) {
			buffer = proxy_malloc(size);
			// 内存不足时仍要经过凭据清理和错误应答。
			if (buffer == NULL) {
				err = -ENOMEM;
				goto done;
			}
		}
		// 同一变量先传入容量，再接收底层给出的列表长度。
		err = ceph_ll_listxattr(proxy_cmount(mount), inode,
					buffer, size, &size, perms);
		TRACE("ceph_ll_listxattr(%p, %p, %lu, %p) -> %d", mount, inode,
		      size, perms, err);

		// 成功时始终返回长度，原始容量非零才附上列表。
		if (err >= 0) {
			ans.size = size;
			if (req->ll_listxattr.size > 0) {
				CEPH_BUFF_ADD(ans, buffer, size);
			}
		}
	}

done:
	// 枚举和分配两条失败路径共用此处释放临时身份。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	// 应答向量借用列表内存，须先发送再释放。
	err = CEPH_COMPLETE(client, err, ans);

	// 连接持有的常驻空间留给下一次请求。
	if (buffer != client->buffer) {
		proxy_free(buffer);
	}

	return err;
}

// 读取一个扩展属性的二进制值或查询其字节长度。
static int32_t libcephfsd_ll_getxattr(proxy_client_t *client, proxy_req_t *req,
				      const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_getxattr, ans, 1);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	const char *name;
	UserPerm *perms = NULL;
	void *buffer;
	size_t size;
	int32_t err;
	bool embedded;

	// 先选用连接空间，后续按请求容量决定是否扩充。
	buffer = client->buffer;
	embedded = false;

	// 名称以零结尾，后面的字节用于携带组信息。
	name = CEPH_STR_GET(req->ll_getxattr, name, data);
	data = (const char *)data + req->ll_getxattr.name;

	// 顺序还原挂载和属性所属节点，保留最先出现的错误。
	err = ptr_check(&client->random, req->ll_getxattr.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_getxattr.inode,
				(void **)&inode);
	}
	// 使用名称之后的组数据构造临时身份或借用已有凭据。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_getxattr.userperm,
				     req->ll_getxattr.ngroups, data, &perms,
				     &embedded);
	}
	// 仅在身份就绪后才按客户端容量准备输出。
	if (err >= 0) {
		size = req->ll_getxattr.size;

		// 属性值可能超出常驻空间，此时使用独立缓冲区。
		if (size > client->buffer_size) {
			buffer = proxy_malloc(size);
			// 申请失败直接进入统一清理，避免继续调用读取接口。
			if (buffer == NULL) {
				err = -ENOMEM;
				goto done;
			}
		}
		// 底层以返回值报告属性字节数或负错误。
		err = ceph_ll_getxattr(proxy_cmount(mount), inode, name,
				       buffer, size, perms);
		TRACE("ceph_ll_getxattr(%p, %p, '%s', %p) -> %d", mount, inode,
		      name, perms, err);

		// 容量为零时只回长度，否则按实际长度发送二进制值。
		if ((err >= 0) && (size > 0)) {
			CEPH_BUFF_ADD(ans, buffer, err);
		}
	}

done:
	// 回包无需再使用查询身份，可先释放临时对象。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	// 待发送使用完属性值后才能回收临时空间。
	err = CEPH_COMPLETE(client, err, ans);

	// 仅释放本次额外申请的属性缓冲区。
	if (buffer != client->buffer) {
		proxy_free(buffer);
	}

	return err;
}

// 将请求正文中的二进制值写入指定扩展属性。
static int32_t libcephfsd_ll_setxattr(proxy_client_t *client, proxy_req_t *req,
				      const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_setxattr, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	const char *name, *value;
	UserPerm *perms = NULL;
	size_t size;
	int32_t flags, err;
	bool embedded;

	embedded = false;

	// 先越过属性名，保留值的起始地址供底层借用。
	name = CEPH_STR_GET(req->ll_setxattr, name, data);
	data = (const char *)data + req->ll_setxattr.name;
	value = data;
	// 值可能含零字节，按显式长度跳到组数组。
	size = req->ll_setxattr.size;
	data = (const char *)data + size;

	// 依次校验挂载和要更新的节点。
	err = ptr_check(&client->random, req->ll_setxattr.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_setxattr.inode,
				(void **)&inode);
	}
	// 从值末尾开始解析写入身份的附加组。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_setxattr.userperm,
				     req->ll_setxattr.ngroups, data, &perms,
				     &embedded);
	}
	// 取得约束创建或替换行为的标志。
	if (err >= 0) {
		flags = req->ll_setxattr.flags;

		// 传入原始值和确切字节数，由底层执行写入。
		err = ceph_ll_setxattr(proxy_cmount(mount), inode, name, value,
				       size, flags, perms);
		TRACE("ceph_ll_setxattr(%p, %p, '%s', %p, %x, %p) -> %d", mount,
		      inode, name, value, flags, perms, err);
	}

	// 写入结果不影响临时凭据的释放责任。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 按名称移除节点的一个扩展属性。
static int32_t libcephfsd_ll_removexattr(proxy_client_t *client,
					 proxy_req_t *req, const void *data,
					 int32_t data_size)
{
	CEPH_DATA(ceph_ll_removexattr, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	const char *name;
	UserPerm *perms = NULL;
	int32_t err;
	bool embedded;

	embedded = false;

	// 此操作没有属性值，名称之后直接排列组数据。
	name = CEPH_STR_GET(req->ll_removexattr, name, data);
	data = (const char *)data + req->ll_removexattr.name;

	// 还原挂载和节点，解码失败时不提交删除。
	err = ptr_check(&client->random, req->ll_removexattr.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_removexattr.inode,
				(void **)&inode);
	}
	// 取得本次删除使用的身份及其所有权标记。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_removexattr.userperm,
				     req->ll_removexattr.ngroups, data,
				     &perms, &embedded);
	}
	// 所有前提满足后才向低层接口传递属性名。
	if (err >= 0) {
		err = ceph_ll_removexattr(proxy_cmount(mount), inode, name,
					  perms);
		TRACE("ceph_ll_removexattr(%p, %p, '%s', %p) -> %d", mount,
		      inode, name, perms, err);
	}

	// 只销毁为移除属性临时创建的权限对象。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 将符号链接目标读到本连接的输出空间。
static int32_t libcephfsd_ll_readlink(proxy_client_t *client, proxy_req_t *req,
				      const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_readlink, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	UserPerm *perms = NULL;
	size_t size;
	int32_t err;
	bool embedded;

	embedded = false;

	// 从挂载和节点句柄定位符号链接本身。
	err = ptr_check(&client->random, req->ll_readlink.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_readlink.inode,
				(void **)&inode);
	}
	// 用正文中的组信息或已有句柄取得读取身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_readlink.userperm,
				     req->ll_readlink.ngroups, data, &perms,
				     &embedded);
	}
	// 调用方指定的是目标缓冲区容量，单位为字节。
	if (err >= 0) {
		size = req->ll_readlink.size;

		// 超出连接容量时直接缩小读取上限，不再分配。
		if (size > client->buffer_size) {
			size = client->buffer_size;
		}
		// 底层写入连接缓冲区，返回值保存在业务状态中。
		err = ceph_ll_readlink(proxy_cmount(mount), inode,
				       client->buffer, size, perms);
		TRACE("ceph_ll_readlink(%p, %p, %p) -> %d", mount, inode, perms,
		      err);
	}

	// 目标内容与临时凭据分开存放，读取结束即可销毁凭据。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	// 此路径未将目标缓冲区加入应答向量，只发应答头。
	return CEPH_COMPLETE(client, err, ans);
}

// 在父目录创建指向指定文本路径的符号链接。
static int32_t libcephfsd_ll_symlink(proxy_client_t *client, proxy_req_t *req,
				     const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_symlink, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *parent = NULL, *inode;
	UserPerm *perms = NULL;
	const char *name, *value;
	uint32_t want, flags;
	int32_t err;
	bool embedded;

	embedded = false;

	// 正文先放链接名，接着是目标路径。
	name = CEPH_STR_GET(req->ll_symlink, name, data);
	data = (const char *)data + req->ll_symlink.name;
	value = CEPH_STR_GET(req->ll_symlink, target, data);
	// 目标长度包含终止符，越过后才是组数组。
	data = (const char *)data + req->ll_symlink.target;

	// 核对挂载和新链接所在的父目录。
	err = ptr_check(&client->random, req->ll_symlink.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_symlink.parent,
				(void **)&parent);
	}
	// 以两段字符串之后的数据准备创建身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_symlink.userperm,
				     req->ll_symlink.ngroups, data, &perms,
				     &embedded);
	}
	// 请求掩码和标志用于选择新节点的返回属性。
	if (err >= 0) {
		want = req->ll_symlink.want;
		flags = req->ll_symlink.flags;

		// 将属性结构作为独立数据段返回。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 将目标路径原样交给底层创建链接。
		err = ceph_ll_symlink(proxy_cmount(mount), parent, name, value,
				      &inode, &stx, want, flags, perms);
		TRACE("ceph_ll_symlink(%p, %p, '%s', '%s', %p, %x, %x, %p) -> "
		      "%d",
		      mount, parent, name, value, inode, want, flags, perms,
		      err);

		// 仅成功时发布链接节点的句柄。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, inode);
		}
	}

	// 创建调用结束即归还请求私有的凭据。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 从目录节点取得可持续遍历的目录流。
static int32_t libcephfsd_ll_opendir(proxy_client_t *client, proxy_req_t *req,
				     const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_opendir, ans, 0);
	proxy_mount_t *mount;
	struct Inode *inode = NULL;
	struct ceph_dir_result *dirp;
	UserPerm *perms = NULL;
	int32_t err;
	bool embedded;

	embedded = false;

	// 先恢复挂载，再取出待打开的节点。
	err = ptr_check(&client->random, req->ll_opendir.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_opendir.inode,
				(void **)&inode);
	}
	// 目录访问使用请求身份，解码错误时不打开目录。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_opendir.userperm,
				     req->ll_opendir.ngroups, data, &perms,
				     &embedded);
	}

	// 底层成功时交出保存遍历位置的目录流。
	if (err >= 0) {
		err = ceph_ll_opendir(proxy_cmount(mount), inode, &dirp, perms);
		TRACE("ceph_ll_opendir(%p, %p, %p, %p) -> %d", mount, inode,
		      dirp, perms, err);

		// 将目录流编码供读取、复位和释放请求复用。
		if (err >= 0) {
			ans.dir = ptr_checksum(&client->random, dirp);
		}
	}

	// 打开目录后只保留目录流，临时身份在此销毁。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 在给定父目录创建子目录并返回其节点及属性。
static int32_t libcephfsd_ll_mkdir(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_mkdir, ans, 1);
	struct ceph_statx stx;
	proxy_mount_t *mount;
	struct Inode *parent = NULL, *inode;
	const char *name;
	UserPerm *perms = NULL;
	mode_t mode;
	uint32_t want, flags;
	int32_t err;
	bool embedded;

	embedded = false;

	// 目录名占据正文首段，组数组从其后开始。
	name = CEPH_STR_GET(req->ll_mkdir, name, data);
	data = (const char *)data + req->ll_mkdir.name;

	// 挂载校验成功后再恢复父目录节点。
	err = ptr_check(&client->random, req->ll_mkdir.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_mkdir.parent,
				(void **)&parent);
	}
	// 父目录解码成功后取得创建子目录所用的请求身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_mkdir.userperm,
				     req->ll_mkdir.ngroups, data, &perms,
				     &embedded);
	}
	// 新目录模式与所需返回属性分别传递。
	if (err >= 0) {
		mode = req->ll_mkdir.mode;
		want = req->ll_mkdir.want;
		flags = req->ll_mkdir.flags;

		// 登记属性输出空间，失败时只回错误头。
		CEPH_BUFF_ADD(ans, &stx, sizeof(stx));

		// 将父节点、名称和模式一起交由底层创建。
		err = ceph_ll_mkdir(proxy_cmount(mount), parent, name, mode,
				    &inode, &stx, want, flags, perms);
		TRACE("ceph_ll_mkdir(%p, %p, '%s', %o, %p, %x, %x, %p) -> %d",
		      mount, parent, name, mode, inode, want, flags, perms,
		      err);

		// 新目录节点在成功应答中以连接句柄表示。
		if (err >= 0) {
			ans.inode = ptr_checksum(&client->random, inode);
		}
	}

	// 临时凭据在提交建目录结果前释放。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 按父节点和目录项名请求删除子目录。
static int32_t libcephfsd_ll_rmdir(proxy_client_t *client, proxy_req_t *req,
				   const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_rmdir, ans, 0);
	proxy_mount_t *mount;
	struct Inode *parent = NULL;
	const char *name;
	UserPerm *perms = NULL;
	int32_t err;
	bool embedded;

	embedded = false;

	// 提取子目录名并越过其编码长度以定位附加组。
	name = CEPH_STR_GET(req->ll_rmdir, name, data);
	data = (const char *)data + req->ll_rmdir.name;

	// 从同一连接依次恢复挂载与父节点。
	err = ptr_check(&client->random, req->ll_rmdir.cmount, (void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_rmdir.parent,
				(void **)&parent);
	}
	// 父目录可用后再准备删除身份。
	if (err >= 0) {
		err = validate_perms(client, &req->ll_rmdir.userperm,
				     req->ll_rmdir.ngroups, data, &perms,
				     &embedded);
	}
	// 是否允许删除由底层目录操作判定。
	if (err >= 0) {
		err = ceph_ll_rmdir(proxy_cmount(mount), parent, name, perms);
		TRACE("ceph_ll_rmdir(%p, %p, '%s', %p) -> %d", mount, parent,
		      name, perms, err);
	}

	// 删除被拒绝时也要释放本次新建的权限对象。
	if (embedded) {
		ceph_userperm_destroy(perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 结束目录遍历并归还目录流。
static int32_t libcephfsd_ll_releasedir(proxy_client_t *client,
					proxy_req_t *req, const void *data,
					int32_t data_size)
{
	CEPH_DATA(ceph_ll_releasedir, ans, 0);
	proxy_mount_t *mount;
	struct ceph_dir_result *dirp = NULL;
	int32_t err;

	// 在相应挂载中恢复打开目录时发出的流句柄。
	err = ptr_check(&client->random, req->ll_releasedir.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_releasedir.dir,
				(void **)&dirp);
	}

	// 校验失败时不调用底层释放接口。
	if (err >= 0) {
		err = ceph_ll_releasedir(proxy_cmount(mount), dirp);
		TRACE("ceph_ll_releasedir(%p, %p) -> %d", mount, dirp, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 为使用独立权限句柄的客户端取得挂载默认身份。
static int32_t libcephfsd_mount_perms(proxy_client_t *client, proxy_req_t *req,
				      const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_mount_perms, ans, 0);
	proxy_mount_t *mount;
	UserPerm *perms;
	int32_t err;

	// 内嵌模式不提供此句柄，直接返回分派错误。
	if ((client->neg.v1.enabled & PROXY_FEAT_EMBEDDED_PERMS) != 0) {
		return -EOPNOTSUPP;
	}

	// 通过挂载句柄定位保存默认身份的实例。
	err = ptr_check(&client->random, req->mount_perms.cmount,
			(void **)&mount);
	if (err >= 0) {
		// 从底层挂载借用默认权限对象。
		perms = ceph_mount_perms(proxy_cmount(mount));
		TRACE("ceph_mount_perms(%p) -> %p", mount, perms);

		// 与独立创建的权限句柄一样按全局参数编码。
		ans.userperm = ptr_checksum(&global_random, perms);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 将底层读写完成结果经独立通道发回原客户端。
static void libcephfsd_ll_nonblocking_rw_cbk(struct ceph_ll_io_info *cb_info)
{
	CEPH_CBK(ceph_ll_nonblocking_readv_writev, cbk, 1);
	proxy_async_io_t *async_io;
	proxy_async_t *async;
	int32_t err;

	// 从嵌入成员找回请求上下文和借用的连接通道。
	async_io = container_of(cb_info, proxy_async_io_t, io_info);
	async = async_io->async;

	// 原样回送客户端标识，实际字节数或错误取自完成结果。
	cbk.info = (uintptr_t)cb_info->priv;
	cbk.res = cb_info->result;

	// 只有成功的读需要附加数据，短读按实际长度发送。
	if ((cbk.res >= 0) && !cb_info->write) {
		CEPH_BUFF_ADD(cbk, cb_info->iov->iov_base, cbk.res);
	}

	// 通知使用回调操作码，不与主连接的提交应答共用帧。
	err = CEPH_CALL_CBK(async->fd, LIBCEPHFSD_CBK_LL_NONBLOCKING_RW, cbk);
	// 发送失败只记录错误，此处不会重发或改写主应答。
	if (err < 0) {
		proxy_log(LOG_ERR, -err,
			  "Failed to send nonblocking rw completion "
			  "notification");
	}

	// 读缓冲区由本请求持有，写数据则由接收循环管理。
	if (!cb_info->write) {
		proxy_free(cb_info->iov->iov_base);
	}

	// 通知发送尝试结束后回收封装及其内嵌向量。
	proxy_free(async_io);
}

// 把一帧非阻塞读写转换为底层单向量调用，分开报告提交和完成。
static int32_t libcephfsd_ll_nonblocking_rw(proxy_client_t *client,
					    proxy_req_t *req,
					    const void *data, int32_t data_size)
{
	CEPH_DATA(ceph_ll_nonblocking_readv_writev, ans, 0);
	struct ceph_ll_io_info *io_info;
	proxy_mount_t *mount;
	proxy_async_io_t *async_io;
	int64_t res;
	int32_t err;

	// 未协商异步能力时直接返回负值，外层会退出请求循环。
	if ((client->neg.v1.enabled & PROXY_FEAT_ASYNC_IO) == 0) {
		return -EOPNOTSUPP;
	}

	// 挂载解码失败时还没有分配回调上下文。
	err = ptr_check(&client->random, req->ll_nonblocking_rw.cmount,
			(void **)&mount);
	if (err < 0) {
		goto done;
	}

	// 回调可能晚于本函数返回，参数与向量须放在堆上。
	async_io = proxy_malloc(sizeof(proxy_async_io_t));
	// 无法分配时走主连接错误应答，不会触发回调。
	if (async_io == NULL) {
		err = -ENOMEM;
		goto done;
	}
	io_info = &async_io->io_info;

	// 清空未指定字段并安装服务端完成入口。
	memset(io_info, 0, sizeof(struct ceph_ll_io_info));
	io_info->callback = libcephfsd_ll_nonblocking_rw_cbk;
	// 此标识只由客户端还原，服务端通过私有字段透传。
	io_info->priv = (void *)(uintptr_t)req->ll_nonblocking_rw.info;
	// 发送端已合并各段长度，服务端只需一个连续向量。
	io_info->iov = &async_io->iov;
	io_info->iovcnt = 1;
	// 字节偏移和方向决定在何处读或写。
	io_info->off = req->ll_nonblocking_rw.off;
	io_info->write = req->ll_nonblocking_rw.write;
	// 分别传递写后是否同步以及同步是否限于数据。
	io_info->fsync = req->ll_nonblocking_rw.fsync;
	io_info->syncdataonly = req->ll_nonblocking_rw.syncdataonly;

	// 文件句柄按连接参数还原，与透传的客户端标识不同。
	err = ptr_check(&client->random, req->ll_nonblocking_rw.fh,
			(void **)&io_info->fh);
	// 此处直接跳到应答，已分配的上下文尚未交给回调也未释放。
	if (err < 0) {
		goto done;
	}

	// 写请求借用本帧正文，Client 在提交过程中将内容复制到缓冲链。
	if (io_info->write) {
		async_io->iov.iov_len = data_size;
		async_io->iov.iov_base = (void *)data;
	} else {
		// 读请求没有写入正文，按客户端各向量的总容量分配结果空间。
		async_io->iov.iov_len = req->ll_nonblocking_rw.size;
		async_io->iov.iov_base = proxy_malloc(async_io->iov.iov_len);
		// 读空间分配失败时先撤销外层上下文，再回报内存不足。
		if (async_io->iov.iov_base == NULL) {
			proxy_free(async_io);
			err = -ENOMEM;
			goto done;
		}
	}

	// 提交前绑定通知通道，底层可能在返回前就调用完成函数。
	async_io->async = &client->async;

	// Client 按缓存配置和文件能力选择读写路径，条带映射由下层执行。
	res = ceph_ll_nonblocking_readv_writev(proxy_cmount(mount), io_info);
	TRACE("ceph_ll_nonblocking_readv_writev(%p) -> %ld", mount, res);

	// 主应答只记录本次调用的直接返回值。
	ans.res = res;
	// 直接返回负值时按未移交处理，读操作还需回收结果空间。
	if (res < 0) {
		if (!io_info->write) {
			proxy_free(async_io->iov.iov_base);
		}
		proxy_free(async_io);
	}

	// 提交结果已放入专用字段，外层状态置零以发送完整应答。
	err = 0;

done:
	return CEPH_COMPLETE(client, err, ans);
}

// 代理添加文件系统加密密钥并返回固定长度的标识。
static int32_t libcephfsd_add_fscrypt_key(proxy_client_t *client,
					  proxy_req_t *req, const void *data,
					  int32_t data_size)
{
	CEPH_DATA(ceph_add_fscrypt_key, ans, 1);
	char kid[FSCRYPT_KEY_IDENTIFIER_SIZE];
	proxy_mount_t *mount;
	uint32_t user;
	int32_t err;

	// 先确定密钥操作所属挂载。
	err = ptr_check(&client->random, req->add_fscrypt_key.cmount,
			(void **)&mount);
	// 对端声明的标识长度须与本地输出数组一致。
	if ((err >= 0) &&
	    (req->add_fscrypt_key.kid != sizeof(kid))) {
		err = proxy_log(LOG_ERR, EINVAL, "Invalid size of key id");
	}
	// 只有长度和挂载均通过校验才取用户编号。
	if (err >= 0) {
		user = req->add_fscrypt_key.user;

		// 成功应答只附带生成的标识字节。
		CEPH_BUFF_ADD(ans, kid, sizeof(kid));

		// 将正文、请求声明的密钥字节数及用户编号传入库接口。
		err = ceph_add_fscrypt_key(proxy_cmount(mount), data,
					   req->add_fscrypt_key.key, kid,
					   user);
		TRACE("add_fscrypt_key(%p, %u) -> %d", mount, user, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 将移除密钥的参数结构原地用作结果载体。
static int32_t libcephfsd_remove_fscrypt_key(proxy_client_t *client,
					     proxy_req_t *req, const void *data,
					     int32_t data_size)
{
	CEPH_DATA(ceph_remove_fscrypt_key, ans, 1);
	proxy_mount_t *mount;
	uint32_t user;
	int32_t err;

	// 先校验执行移除的挂载句柄。
	err = ptr_check(&client->random, req->remove_fscrypt_key.cmount,
			(void **)&mount);
	// 声明的结构长度不符时拒绝按本地布局解释正文。
	if ((err >= 0) &&
	    (req->remove_fscrypt_key.arg !=
	     sizeof(struct fscrypt_remove_key_arg))) {
		err = proxy_log(LOG_ERR, EINVAL,
				"Invalid size of key remove arg");
	}
	// 校验通过后取出此次操作指定的用户。
	if (err >= 0) {
		user = req->remove_fscrypt_key.user;

		// 应答引用同一块内存，以便返回底层更新的状态字段。
		CEPH_BUFF_ADD(ans, data, sizeof(struct fscrypt_remove_key_arg));

		// 使用请求结构和用户编号执行移除。
		err = ceph_remove_fscrypt_key(
			proxy_cmount(mount),
			(struct fscrypt_remove_key_arg *)data, user);
		TRACE("remove_fscrypt_key(%p, %u) -> %d", mount, user, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 查询挂载中指定密钥的状态。
static int32_t libcephfsd_get_fscrypt_key_status(proxy_client_t *client,
						 proxy_req_t *req,
						 const void *data,
						 int32_t data_size)
{
	CEPH_DATA(ceph_get_fscrypt_key_status, ans, 1);
	proxy_mount_t *mount;
	int32_t err;

	// 还原挂载失败时保留解码错误。
	err = ptr_check(&client->random, req->get_fscrypt_key_status.cmount,
			(void **)&mount);
	// 仅在挂载有效时核对状态结构声明的字节数。
	if ((err >= 0) &&
	    (req->get_fscrypt_key_status.arg !=
	     sizeof(struct fscrypt_get_key_status_arg))) {
		err = proxy_log(LOG_ERR, EINVAL,
				"Invalid size of key status arg");
	}
	// 登记原请求结构用于回送查询结果。
	if (err >= 0) {
		CEPH_BUFF_ADD(ans, data,
			      sizeof(struct fscrypt_get_key_status_arg));

		// 底层直接在输入结构中填写状态。
		err = ceph_get_fscrypt_key_status(
			proxy_cmount(mount),
			(struct fscrypt_get_key_status_arg *)data);
		TRACE("get_fscrypt_key_status(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 把第二版加密策略应用到指定节点。
static int32_t libcephfsd_ll_set_fscrypt_policy_v2(proxy_client_t *client,
						   proxy_req_t *req,
						   const void *data,
						   int32_t data_size)
{
	CEPH_DATA(ceph_ll_set_fscrypt_policy_v2, ans, 0);
	proxy_mount_t *mount;
	Inode *inode = NULL;
	int32_t err;

	// 依次校验挂载和接收策略的节点。
	err = ptr_check(&client->random, req->ll_set_fscrypt_policy_v2.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random,
				req->ll_set_fscrypt_policy_v2.inode,
				(void **)&inode);
	}
	// 声明长度必须匹配本地第二版策略结构。
	if ((err >= 0) &&
	    (req->ll_set_fscrypt_policy_v2.policy !=
	     sizeof(struct fscrypt_policy_v2))) {
		err = proxy_log(LOG_ERR, EINVAL,
				"Invalid size of fscrypt_policy_v2");
	}
	// 验证通过后直接借用请求正文设置策略。
	if (err >= 0) {
		err = ceph_ll_set_fscrypt_policy_v2(proxy_cmount(mount), inode,
						    data);
		TRACE("ll_set_fscrypt_policy_v2(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 读取节点的第二版加密策略并返回完整结构。
static int32_t libcephfsd_ll_get_fscrypt_policy_v2(proxy_client_t *client,
						   proxy_req_t *req,
						   const void *data,
						   int32_t data_size)
{
	CEPH_DATA(ceph_ll_get_fscrypt_policy_v2, ans, 1);
	struct fscrypt_policy_v2 policy;
	proxy_mount_t *mount;
	Inode *inode = NULL;
	int32_t err;

	// 先还原挂载，再解码需要查询策略的节点。
	err = ptr_check(&client->random, req->ll_get_fscrypt_policy_v2.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random,
				req->ll_get_fscrypt_policy_v2.inode,
				(void **)&inode);
	}
	// 对端要求的返回大小不匹配时拒绝发送策略。
	if ((err >= 0) &&
	    (req->ll_get_fscrypt_policy_v2.policy !=
	     sizeof(struct fscrypt_policy_v2))) {
		err = proxy_log(LOG_ERR, EINVAL,
				"Invalid size of fscrypt_policy_v2");
	}
	// 成功应答借用本地策略结构。
	if (err >= 0) {
		CEPH_BUFF_ADD(ans, &policy, sizeof(policy));

		// 由底层填充策略，失败时只发送错误码。
		err = ceph_ll_get_fscrypt_policy_v2(proxy_cmount(mount), inode,
						    &policy);
		TRACE("ll_get_fscrypt_policy_v2(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 查询节点加密状态并传递请求中的可选标签。
static int32_t libcephfsd_ll_is_encrypted(proxy_client_t *client,
					  proxy_req_t *req, const void *data,
					  int32_t data_size)
{
	CEPH_DATA(ceph_ll_is_encrypted, ans, 0);
	proxy_mount_t *mount;
	Inode *inode = NULL;
	char *tag;
	int32_t err;

	// 挂载和节点都解码成功后才能查询。
	err = ptr_check(&client->random, req->ll_is_encrypted.cmount,
			(void **)&mount);
	if (err >= 0) {
		err = ptr_check(&client->random, req->ll_is_encrypted.inode,
				(void **)&inode);
	}
	// 零长度标签按空指针传递。
	if (err >= 0) {
		tag = (char *)CEPH_STR_GET(req->ll_is_encrypted, tag, data);

		// 检查结果直接作为业务返回值，无额外数据段。
		err = ceph_ll_is_encrypted(proxy_cmount(mount), inode, tag);
		TRACE("ll_is_encrypted(%p) -> %d", mount, err);
	}

	return CEPH_COMPLETE(client, err, ans);
}

// 发出非阻塞同步完成通知，消息中只需标识和结果。
static void libcephfsd_ll_nonblocking_fsync_cbk(struct ceph_ll_io_info *cb_info)
{
	CEPH_CBK(ceph_ll_nonblocking_fsync, cbk, 0);
	proxy_async_io_t *async_io;
	proxy_async_t *async;
	int32_t err;

	// 通过嵌入的回调参数找回发送通道。
	async_io = container_of(cb_info, proxy_async_io_t, io_info);
	async = async_io->async;

	// 复制原客户端标识，便于按请求匹配同步结果。
	cbk.info = (uintptr_t)cb_info->priv;
	cbk.res = cb_info->result;

	// 用专用操作码发送，客户端据此选择同步回调。
	err = CEPH_CALL_CBK(async->fd, LIBCEPHFSD_CBK_LL_NONBLOCKING_FSYNC,
			    cbk);
	// 发送失败没有重试，随后仍回收上下文。
	if (err < 0) {
		proxy_log(LOG_ERR, -err,
			  "Failed to send nonblocking fsync completion "
			  "notification");
	}

	// 同步请求没有另行分配读缓冲区。
	proxy_free(async_io);
}

// 按节点发起非阻塞同步，由完成回调另行通知结果。
static int32_t libcephfsd_ll_nonblocking_fsync(proxy_client_t *client,
					       proxy_req_t *req,
					       const void *data,
					       int32_t data_size)
{
	CEPH_DATA(ceph_ll_nonblocking_fsync, ans, 0);
	struct ceph_ll_io_info *io_info;
	proxy_mount_t *mount;
	proxy_async_io_t *async_io;
	struct Inode *inode;
	int64_t res;
	int32_t err;

	// 只有协商启用异步操作的连接才能提交。
	if ((client->neg.v1.enabled & PROXY_FEAT_ASYNC_IO) == 0) {
		return -EOPNOTSUPP;
	}

	// 无法恢复挂载时直接沿主连接返回错误。
	err = ptr_check(&client->random, req->ll_nonblocking_fsync.cmount,
			(void **)&mount);
	if (err < 0) {
		goto done;
	}

	// 为跨越提交函数生存期的完成参数申请空间。
	async_io = proxy_malloc(sizeof(proxy_async_io_t));
	// 分配失败时尚无任何底层同步任务。
	if (async_io == NULL) {
		err = -ENOMEM;
		goto done;
	}
	io_info = &async_io->io_info;

	// 清空读写相关字段并安装同步专用回调。
	memset(io_info, 0, sizeof(struct ceph_ll_io_info));
	io_info->callback = libcephfsd_ll_nonblocking_fsync_cbk;
	// 保留原请求标识和是否仅同步数据的选择。
	io_info->priv = (void *)(uintptr_t)req->ll_nonblocking_fsync.info;
	io_info->syncdataonly = req->ll_nonblocking_fsync.syncdataonly;

	// 此接口接收节点，区别于同步版本使用的文件句柄。
	err = ptr_check(&client->random, req->ll_nonblocking_fsync.inode,
			(void **)&inode);
	// 节点解码失败时上下文仍属提交方，必须就地回收。
	if (err < 0) {
		proxy_free(async_io);
		goto done;
	}

	// 先绑定回调通道，以便立即完成时也能发送。
	async_io->async = &client->async;

	// 底层启动同步状态机，直接返回值与完成结果分别传输。
	res = ceph_ll_nonblocking_fsync(proxy_cmount(mount), inode, io_info);
	TRACE("ceph_ll_nonblocking_fsync(%p) -> %ld", mount, res);

	// 将提交值保存在专用应答内，负值路径由提交方释放。
	ans.res = res;
	if (res < 0) {
		proxy_free(async_io);
	}

	// 用通用成功状态保留包含提交值的应答体。
	err = 0;

done:
	return CEPH_COMPLETE(client, err, ans);
}

// 将多条目录记录紧凑排列，按条数返回本批结果。
static int32_t libcephfsd_batch_readdir(proxy_client_t *client,
					proxy_req_t *req, const void *data,
					int32_t data_size)
{
	CEPH_DATA(ceph_batch_readdir, ans, 1);
	struct dirent *de;
	proxy_mount_t *mount;
	struct ceph_dir_result *dirp;
	char *buffer;
	uint32_t size, len, space, count;
	int32_t err;

	// 小批次借用连接输出区，出错时也据此判断是否需要释放。
	buffer = client->buffer;

	// 先取得挂载，失败时不触碰目录游标。
	err = ptr_check(&client->random, req->batch_readdir.cmount,
			(void **)&mount);
	if (err < 0) {
		goto done;
	}

	// 目录流保存跨批次位置，解码失败则直接回错。
	err = ptr_check(&client->random, req->batch_readdir.dir,
			(void **)&dirp);
	if (err < 0) {
		goto done;
	}

	// 客户端指定的批次上限按字节计算。
	size = req->batch_readdir.size;

	len = client->buffer_size;
	// 只有请求容量超过连接缓存时才临时扩容。
	if (size > len) {
		buffer = proxy_malloc(size);
		// 分配失败恢复默认指针，统一收尾时无需释放额外空间。
		if (buffer == NULL) {
			buffer = client->buffer;
			err = -ENOMEM;
			goto done;
		}
	}

	// 分别累计已用字节和有效条数，初始尚未确认目录结束。
	space = 0;
	count = 0;
	de = (struct dirent *)buffer;
	ans.eod = false;
	// 剩余空间至少能放一个完整结构才读取，避免提前移动游标。
	while (size >= sizeof(struct dirent)) {
		// 直接写入下一条记录的起始位置。
		err = ceph_readdir_r(proxy_cmount(mount), dirp, de);
		TRACE("ceph_readdir_r(%p, %p, %p) -> %d", mount, dirp, de, err);
		// 首条即失败则保留错误，已有记录时优先交付本批数据。
		if (err < 0) {
			/* If we have read some entries already, return them
			 * and ignore the error. The client will eventually
			 * try to read the next entries and, if it fails again
			 * without reading any, we'll return the error. */
			if (count > 0) {
				err = 0;
			}
			break;
		}
		// 只有底层明确返回零才能标记末尾，空间不足不算结束。
		if (err == 0) {
			ans.eod = true;
			break;
		}

		// 记录只保留固定前缀、实际名称和结尾零字节。
		len = offset_of(struct dirent, d_name);
		len += strlen(de->d_name) + 1;
		// 向上取整到目录项的对齐边界，供接收端按记录长度跳转。
		len += __alignof__(struct dirent) - 1;
		len &= ~(__alignof__(struct dirent) - 1);
		de->d_reclen = len;

		// 按对齐后的字节数定位下一条记录。
		de = (struct dirent *)((uintptr_t)de + len);

		// 条数用于业务返回值，字节数用于发送及剩余容量判断。
		count++;
		space += len;
		size -= len;
	}

	// 成功时只发送已填充的记录区，结果字段保存条数。
	if (err >= 0) {
		CEPH_BUFF_ADD(ans, buffer, space);
		err = count;
	}

done:
	// 即使中途出错也由同一出口决定发送错误头还是整批记录。
	err = CEPH_COMPLETE(client, err, ans);

	// 向量发送完毕后回收本次扩容空间。
	if (buffer != client->buffer) {
		proxy_free(buffer);
	}

	return err;
}

// 主连接按操作码直接索引，未登记的槽位由分派器单独拒绝。
static proxy_handler_t libcephfsd_handlers[LIBCEPHFSD_OP_TOTAL_OPS] = {
	[LIBCEPHFSD_OP_VERSION] = libcephfsd_version,
	[LIBCEPHFSD_OP_USERPERM_NEW] = libcephfsd_userperm_new,
	[LIBCEPHFSD_OP_USERPERM_DESTROY] = libcephfsd_userperm_destroy,
	[LIBCEPHFSD_OP_CREATE] = libcephfsd_create,
	[LIBCEPHFSD_OP_RELEASE] = libcephfsd_release,
	[LIBCEPHFSD_OP_CONF_READ_FILE] = libcephfsd_conf_read_file,
	[LIBCEPHFSD_OP_CONF_GET] = libcephfsd_conf_get,
	[LIBCEPHFSD_OP_CONF_SET] = libcephfsd_conf_set,
	[LIBCEPHFSD_OP_INIT] = libcephfsd_init,
	[LIBCEPHFSD_OP_SELECT_FILESYSTEM] = libcephfsd_select_filesystem,
	[LIBCEPHFSD_OP_MOUNT] = libcephfsd_mount,
	[LIBCEPHFSD_OP_UNMOUNT] = libcephfsd_unmount,
	[LIBCEPHFSD_OP_LL_STATFS] = libcephfsd_ll_statfs,
	[LIBCEPHFSD_OP_LL_LOOKUP] = libcephfsd_ll_lookup,
	[LIBCEPHFSD_OP_LL_LOOKUP_INODE] = libcephfsd_ll_lookup_inode,
	[LIBCEPHFSD_OP_LL_LOOKUP_ROOT] = libcephfsd_ll_lookup_root,
	[LIBCEPHFSD_OP_LL_PUT] = libcephfsd_ll_put,
	[LIBCEPHFSD_OP_LL_WALK] = libcephfsd_ll_walk,
	[LIBCEPHFSD_OP_CHDIR] = libcephfsd_chdir,
	[LIBCEPHFSD_OP_GETCWD] = libcephfsd_getcwd,
	[LIBCEPHFSD_OP_READDIR] = libcephfsd_readdir,
	[LIBCEPHFSD_OP_REWINDDIR] = libcephfsd_rewinddir,
	[LIBCEPHFSD_OP_LL_OPEN] = libcephfsd_ll_open,
	[LIBCEPHFSD_OP_LL_CREATE] = libcephfsd_ll_create,
	[LIBCEPHFSD_OP_LL_MKNOD] = libcephfsd_ll_mknod,
	[LIBCEPHFSD_OP_LL_CLOSE] = libcephfsd_ll_close,
	[LIBCEPHFSD_OP_LL_RENAME] = libcephfsd_ll_rename,
	[LIBCEPHFSD_OP_LL_LSEEK] = libcephfsd_ll_lseek,
	[LIBCEPHFSD_OP_LL_READ] = libcephfsd_ll_read,
	[LIBCEPHFSD_OP_LL_WRITE] = libcephfsd_ll_write,
	[LIBCEPHFSD_OP_LL_LINK] = libcephfsd_ll_link,
	[LIBCEPHFSD_OP_LL_UNLINK] = libcephfsd_ll_unlink,
	[LIBCEPHFSD_OP_LL_GETATTR] = libcephfsd_ll_getattr,
	[LIBCEPHFSD_OP_LL_SETATTR] = libcephfsd_ll_setattr,
	[LIBCEPHFSD_OP_LL_FALLOCATE] = libcephfsd_ll_fallocate,
	[LIBCEPHFSD_OP_LL_FSYNC] = libcephfsd_ll_fsync,
	[LIBCEPHFSD_OP_LL_LISTXATTR] = libcephfsd_ll_listxattr,
	[LIBCEPHFSD_OP_LL_GETXATTR] = libcephfsd_ll_getxattr,
	[LIBCEPHFSD_OP_LL_SETXATTR] = libcephfsd_ll_setxattr,
	[LIBCEPHFSD_OP_LL_REMOVEXATTR] = libcephfsd_ll_removexattr,
	[LIBCEPHFSD_OP_LL_READLINK] = libcephfsd_ll_readlink,
	[LIBCEPHFSD_OP_LL_SYMLINK] = libcephfsd_ll_symlink,
	[LIBCEPHFSD_OP_LL_OPENDIR] = libcephfsd_ll_opendir,
	[LIBCEPHFSD_OP_LL_MKDIR] = libcephfsd_ll_mkdir,
	[LIBCEPHFSD_OP_LL_RMDIR] = libcephfsd_ll_rmdir,
	[LIBCEPHFSD_OP_LL_RELEASEDIR] = libcephfsd_ll_releasedir,
	[LIBCEPHFSD_OP_MOUNT_PERMS] = libcephfsd_mount_perms,
	[LIBCEPHFSD_OP_LL_NONBLOCKING_RW] = libcephfsd_ll_nonblocking_rw,
	[LIBCEPHFSD_OP_ADD_FSCRYPT_KEY] = libcephfsd_add_fscrypt_key,
	[LIBCEPHFSD_OP_REMOVE_FSCRYPT_KEY] = libcephfsd_remove_fscrypt_key,
	[LIBCEPHFSD_OP_GET_FSCRYPT_KEY_STATUS] =
		libcephfsd_get_fscrypt_key_status,
	[LIBCEPHFSD_OP_LL_SET_FSCRYPT_POLICY_V2] =
		libcephfsd_ll_set_fscrypt_policy_v2,
	[LIBCEPHFSD_OP_LL_GET_FSCRYPT_POLICY_V2] =
		libcephfsd_ll_get_fscrypt_policy_v2,
	[LIBCEPHFSD_OP_LL_IS_ENCRYPTED] = libcephfsd_ll_is_encrypted,
	[LIBCEPHFSD_OP_LL_NONBLOCKING_FSYNC] = libcephfsd_ll_nonblocking_fsync,
	[LIBCEPHFSD_OP_BATCH_READDIR] = libcephfsd_batch_readdir,
};

// 在一个工作线程中逐帧接收并分派该连接的主请求。
static void serve_binary(proxy_client_t *client)
{
	proxy_req_t req;
	struct iovec req_iov[2];
	void *buffer;
	uint32_t size;
	int32_t err;

	/* This buffer will be used by most of the requests. For requests that
	 * require more space (probably just some writes), a new temporary
	 * buffer will be allocated by proxy_link_req_recv() code. */
	// 每条连接另备 64 KiB 接收区，与处理函数的输出区分离。
	size = 65536;
	buffer = proxy_malloc(size);
	// 无法准备接收区时退出，由连接入口关闭套接字。
	if (buffer == NULL) {
		return;
	}

	// 每轮重置接收向量，撤销上轮接收对地址和长度的调整。
	while (true) {
		req_iov[0].iov_base = &req;
		req_iov[0].iov_len = sizeof(req);
		req_iov[1].iov_base = buffer;
		req_iov[1].iov_len = size;

		// 接收层先读头，正文过大时会替换第二段地址。
		err = proxy_link_req_recv(client->sd, req_iov, 2);
		// 对端关闭或接收失败都停止分派，转到循环外清理。
		if (err <= 0) {
			break;
		}

		// 操作码越界时先回报未知操作，避免越界查表。
		if (req.header.op >= LIBCEPHFSD_OP_TOTAL_OPS) {
			err = send_error(client, -ENOSYS);
		// 表内空槽表示当前服务端没有对应实现。
		} else if (libcephfsd_handlers[req.header.op] == NULL) {
			err = send_error(client, -EOPNOTSUPP);
		} else {
			// 将实际正文地址和头中声明的字节数交给处理函数。
			err = libcephfsd_handlers[req.header.op](
				client, &req, req_iov[1].iov_base,
				req.header.data_len);
		}
		// 已成功发送的业务错误允许继续收包，处理函数直接返回负值则断开。
		if (err < 0) {
			break;
		}

		// 本帧处理完成即可释放临时正文，下一轮重新使用常驻接收区。
		if (req_iov[1].iov_base != buffer) {
			/* Free the buffer if it was temporarily allocated. */
			proxy_free(req_iov[1].iov_base);
		}
	}

	// 接收或分派中途退出也要检查本帧是否换过缓冲区。
	if (req_iov[1].iov_base != buffer) {
		proxy_free(req_iov[1].iov_base);
	}
	// 最后释放连接循环独占的接收区。
	proxy_free(buffer);
}

static int32_t server_negotiation_check(proxy_link_negotiate_t *neg)
{
	proxy_log(LOG_INFO, 0,
		  "Version: %u, Size: %u, Flags: %02x, Features enabled: %08x, "
		  "Protocol: %u, Client cbks: %u",
		  neg->v0.version, neg->v0.size, neg->v0.flags, neg->v1.enabled,
		  neg->v2.protocol, neg->v0.num_cbks);

	return 0;
}

// 为新连接协商协议，必要时先建立回调通道再接收请求。
static void serve_connection(proxy_worker_t *worker)
{
	proxy_client_t *client;
	int32_t err;

	// 由管理器传入的工作项定位整条连接的状态。
	client = container_of(worker, proxy_client_t, worker);

	// 声明服务端支持的特性集合、协议版本和操作码范围。
	proxy_link_negotiate_init(&client->neg, 0, PROXY_FEAT_ALL, 0, 0,
				  PROXY_LINK_PROTOCOL_VERSION,
				  LIBCEPHFSD_OP_TOTAL_OPS, 0);

	// 在主套接字上完成握手并保存双方协商结果。
	err = proxy_link_handshake_server(client->link, client->sd,
					  &client->neg,
					  server_negotiation_check);
	// 握手失败时尚不能按业务协议收包。
	if (err < 0) {
		goto done;
	}

	// 只在启用需要回调的特性时传递额外套接字。
	if ((client->neg.v1.enabled & PROXY_FEAT_ASYNC_CBK) != 0) {
		err = proxy_async_server(&client->async, client->sd);
		// 回调通道建立失败则不接收已经协商的异步请求。
		if (err < 0) {
			goto done;
		}
	}

	// 主请求串行分派，底层完成通知独立发送。
	serve_binary(client);

done:
	// 握手失败和收包结束均关闭主描述符，此处未等待在途回调。
	close(client->sd);
}

// 管理器回收工作线程时释放连接持有的内存。
static void destroy_connection(proxy_worker_t *worker)
{
	proxy_client_t *client;

	// 从已结束的工作项找回分配时的外层对象。
	client = container_of(worker, proxy_client_t, worker);

	// 先释放输出空间，再释放连接对象，这里未单独关闭异步描述符。
	proxy_free(client->buffer);
	proxy_free(client);
}

// 为已接入的套接字准备独立状态并移交给工作线程。
static int32_t accept_connection(proxy_link_t *link, proxy_settings_t *settings,
				 int32_t sd)
{
	proxy_server_t *server;
	proxy_client_t *client;
	int32_t err;

	// 通过监听链路找回负责登记线程的管理器。
	server = container_of(link, proxy_server_t, link);

	// 为每条连接单独分配句柄参数和协商状态。
	client = proxy_malloc(sizeof(proxy_client_t));
	// 尚未建立连接对象时只需关闭已接入的描述符。
	if (client == NULL) {
		err = -ENOMEM;
		goto failed_close;
	}

	// 借用监听端提供的进程设置。
	client->settings = settings;

	// 分配 64 KiB 常驻输出空间，供同步读取和目录枚举复用。
	client->buffer_size = 65536;
	client->buffer = proxy_malloc(client->buffer_size);
	// 输出空间分配失败时先撤销连接对象。
	if (client->buffer == NULL) {
		err = -ENOMEM;
		goto failed_client;
	}

	// 在线程可见之前初始化句柄编码参数和主连接信息。
	random_init(&client->random);
	client->sd = sd;
	client->link = link;

	/* TODO: Make request management asynchronous and avoid creating a
	 *       thread for each connection. */
	// 将服务入口和销毁入口一并登记，成功后由管理器安排回收。
	err = proxy_manager_launch(server->manager, &client->worker,
				   serve_connection, destroy_connection);
	// 返回负值时由接入方逆序释放已取得的资源。
	if (err < 0) {
		goto failed_buffer;
	}

	return 0;

failed_buffer:
	// 工作线程未接管时输出区仍由本函数负责。
	proxy_free(client->buffer);

failed_client:
	// 释放连接对象后仍可用局部描述符关掉套接字。
	proxy_free(client);

failed_close:
	// 所有接入失败路径最终归还已接受的描述符。
	close(sd);

	return err;
}

// 将监听循环的停止判断转交给所属管理器。
static bool check_stop(proxy_link_t *link)
{
	proxy_server_t *server;

	server = container_of(link, proxy_server_t, link);

	// 返回真时监听端可停止等待新连接。
	return proxy_manager_stop(server->manager);
}

// 为监听期间准备共享工作目录和接入回调。
static int32_t server_start(proxy_manager_t *manager)
{
	proxy_server_t server;
	struct stat st;
	proxy_t *proxy;
	const char *path;
	char *wd;
	int32_t err;

	// 从管理器定位进程级设置，供各连接继承。
	proxy = container_of(manager, proxy_t, manager);

	server.manager = manager;
	server.settings = &proxy->settings;

	// 保存原路径，监听期间改用解析后的绝对路径。
	path = proxy->settings.work_dir;
	wd = realpath(path, NULL);
	// 解析失败时没有待释放的路径副本。
	if (wd == NULL) {
		return proxy_log(LOG_ERR, errno,
				 "Failed to resolve the working directory");
	}

	// 读取目录元数据失败后仍需回收已解析的路径。
	if (stat(wd, &st) < 0) {
		err = proxy_log(LOG_ERR, errno,
				"Failed to check the working directory");
		goto done;
	}

	// 拒绝普通文件等无法容纳配置副本的路径。
	if (!S_ISDIR(st.st_mode)) {
		err = proxy_log(LOG_ERR, EINVAL,
				"The provided path for the working directory "
				"is not a directory");
		goto done;
	}

	// 让新挂载在监听期间使用统一的工作目录。
	proxy->settings.work_dir = wd;

	// 由链路层接收连接，接入和停止分别交给两个回调。
	err = proxy_link_server(&server.link, &proxy->settings,
				accept_connection, check_stop);

	// 先恢复原设置，避免继续引用即将释放的路径。
	proxy->settings.work_dir = path;

done:
	// 所有成功解析路径的分支都在此归还副本。
	free(wd);

	return err;
}

static void log_format(struct iovec *iov, char *buffer, size_t size,
		       const char *fmt, const char *err, ...)
{
	va_list args;
	int32_t len;

	va_start(args, err);
	len = vsnprintf(buffer, size, fmt, args);
	va_end(args);

	if (len < 0) {
		iov->iov_base = (void *)err;
		iov->iov_len = strlen(err);
	} else {
		if (len >= size) {
			memcpy(buffer + size - 6, "[...]", 6);
			len = size - 1;
		}

		iov->iov_base = buffer;
		iov->iov_len = len;
	}
}

static void log_print(proxy_log_handler_t *handler, int32_t level, int32_t err,
		      const char *msg)
{
	static const char level_chars[] = "CEWID";

	char emsg[256];
	char header[8];
	struct iovec iov[3];

	log_format(&iov[0], header, sizeof(header), "[%c] ", "[?] ",
		   level_chars[level]);

	iov[1].iov_base = (void *)msg;
	iov[1].iov_len = strlen(msg);

	if (err != 0) {
		log_format(&iov[2], emsg, sizeof(emsg), " (error %d: %s)\n",
			   " (error ?)\n", err, strerror(err));
	} else {
		iov[2].iov_base = "\n";
		iov[2].iov_len = 1;
	}

	writev(STDOUT_FILENO, iov, 3);
}

static struct option main_opts[] = {
	{"socket",              required_argument, NULL, 's'},
	{"work-dir",            required_argument, NULL, 'w'},
	{"disable-safe-config", no_argument,       NULL, 'u'},
	{}
};

static const char short_opts[] = ":s:w:u";

// 初始化进程共享状态并由管理器驱动监听服务。
int32_t main(int32_t argc, char *argv[])
{
	struct timespec now;
	proxy_t proxy;
	char *env;
	int32_t err, val;

	// 取单调时钟的纳秒分量作为随机种子。
	clock_gettime(CLOCK_MONOTONIC, &now);
	srand(now.tv_nsec);

	// 在接收独立凭据请求之前初始化全局句柄参数。
	random_init(&global_random);

	proxy_log_register(&proxy.log_handler, log_print);

	proxy.settings.socket_path = PROXY_SOCKET;
	proxy.settings.work_dir = ".";
	proxy.settings.disable_copy = false;

	env = getenv(PROXY_SOCKET_ENV);
	if (env != NULL) {
		proxy.settings.socket_path = env;
	}

	while ((val = getopt_long(argc, argv, short_opts, main_opts, NULL)) >= 0) {
		if (val == 's') {
			proxy.settings.socket_path = optarg;
		} else if (val == 'w') {
			proxy.settings.work_dir = optarg;
		} else if (val == 'u') {
			proxy.settings.disable_copy = true;
		} else if (val == ':') {
			proxy_log(LOG_ERR, ENODATA,
				  "Argument missing for '%s'\n", optopt);
			return 1;
		} else if (val == '?') {
			proxy_log(LOG_ERR, EINVAL,
				  "Unknown option '%s'\n", optopt);
			return 1;
		} else {
			proxy_log(LOG_ERR, EINVAL,
				  "Unexpected error parsing the options\n");
			return 1;
		}
	}
	if (optind < argc) {
		proxy_log(LOG_ERR, EINVAL,
			  "Unexpected arguments in command line");
		return 1;
	}

	// 由管理器启动监听并协调工作线程退出。
	err = proxy_manager_run(&proxy.manager, server_start);

	proxy_log_deregister(&proxy.log_handler);

	// 将管理器负错误映射为进程失败状态。
	return err < 0 ? 1 : 0;
}
