
#include "proxy_mount.h"
#include "proxy_helpers.h"

#include <stdio.h>
#include <unistd.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <ctype.h>

/* Maximum number of symlinks to visit while resolving a path before returning
 * ELOOP. */
// 单次路径遍历累计最多展开十六次符号链接。
#define PROXY_MAX_SYMLINKS 16

// 链接目标和原路径后缀通过同一种节点串接。
struct _proxy_linked_str;
typedef struct _proxy_linked_str proxy_linked_str_t;

/* This structure is used to handle symlinks found during the walk of a path.
 *
 * We'll start with an initial string representing a path. If one of the
 * components is found to be a symlink, a new proxy_linked_str_t will be
 * created with the content of the symlink. Then the new string will point
 * to the old string, which may still contain some additional path components.
 * The new string will be traversed resolving symlinks as they are found in the
 * same way. Once it finished, the old string is recovered and traversal
 * continues from the point it was left. */
// 每个节点拥有一段可原地切分的字符串。
struct _proxy_linked_str {
	// 当前段耗尽后恢复的外层路径。
	proxy_linked_str_t *next;
	// 指向下一段待扫描文本，空指针表示本节点已耗尽。
	char *remaining;
	// 与节点一次分配的字符串副本，切分不会改写请求载荷。
	char data[];
};

/* This structure is used to traverse a path while resolving any symlink
 * found. At the end, it will contain the realpath of the entry and its
 * inode. */
// 单次解析独享遍历状态，底层客户端可以由多个挂载共用。
typedef struct _proxy_path_iterator {
	// 保存最近一次分量查找的属性，模式位用于识别符号链接。
	struct ceph_statx stx;
	// 从当前实例借用的底层挂载句柄。
	struct ceph_mount_info *cmount;
	// 栈顶优先扫描，展开链接时把目标压到原路径前面。
	proxy_linked_str_t *lstr;
	// 本次查找与读链接共用的调用者权限。
	UserPerm *perms;
	// 虚拟根引用由挂载持有，绝对链接从这里重新开始。
	struct Inode *root;
	// 下一次查找所用的起点，所有权由释放标志区分。
	struct Inode *base;
	// 按需维护的路径缓冲区，成功后可移交调用方。
	char *realpath;
	// 绝对链接重置起点时使用的根编号。
	uint64_t root_ino;
	// 跟随当前起点更新的 inode 编号。
	uint64_t base_ino;
	// 已分配的字节容量，包含终止符空间。
	uint32_t realpath_size;
	// 路径的逻辑字节长度，不计终止符。
	uint32_t realpath_len;
	// 跨所有路径段累计的链接展开次数。
	uint32_t symlinks;
	// 为真时迭代器持有当前起点的一份查找引用。
	bool release;
	// 是否按请求跟随末尾的符号链接。
	bool follow;
} proxy_path_iterator_t;

// 配置复制和摘要计算共用一次顺序读取的状态。
typedef struct _proxy_config {
	// 打开的原文件描述符，复制前后都对它取属性。
	int32_t src;
	// 尚未发布到目标路径的匿名文件描述符。
	int32_t dst;
	// 单次读取的缓冲区容量，单位为字节。
	int32_t size;
	// 完整写入副本的累计字节数。
	int32_t total;
	// 供当前块写入和摘要更新共同读取的存储。
	void *buffer;
} proxy_config_t;

// 一次配置操作对应一条按顺序参与摘要的记录。
typedef struct _proxy_change {
	// 嵌入实例的变更链，失败时从尾部撤回。
	list_t list;
	// 所有参数连同各自终止符的字节总数。
	uint32_t size;
	// 依次存放操作名、参数和可选值。
	char data[];
} proxy_change_t;

// 摘要回调使用链表游标逐条提供配置记录。
typedef struct _proxy_iter {
	// 借用所属实例以识别链表哨兵。
	proxy_instance_t *instance;
	// 下一条待送入摘要的记录节点。
	list_t *item;
} proxy_iter_t;

// 进程内按配置摘要索引已挂载客户端。
typedef struct _proxy_instance_pool {
	// 一把锁覆盖所有桶和活动实例的备用链表。
	pthread_mutex_t mutex;
	// 首字节选出一个桶，桶内再比较完整摘要。
	list_t hash[256];
} proxy_mount_pool_t;

// 静态零初始化的桶在第一次使用时才建立自环。
static proxy_mount_pool_t instance_pool = {
	.mutex = PTHREAD_MUTEX_INITIALIZER,
};

/* Ceph client instance sharing
 *
 * The main purpose of the libcephfs proxy is to avoid the multiple independent
 * data caches that are created when libcephfs is used from different processes.
 * However the cache is not created per process but per client instance, so each
 * call to `ceph_create()` creates its own private data cache instance. Just
 * forwarding the libcephfs API calls to a single proxy process is not enough to
 * solve the problem.
 *
 * The proxy will try to reuse existing client instances to reduce the number of
 * independent caches. However it's not always possible to map all proxy clients
 * to a single libcephfs instance. When different settings are used, separate
 * Ceph instances are required to avoid unwanted behaviors.
 *
 * Even though it's possible that some Ceph options may be compatible even if
 * they have different values, the proxy won't try to handle these cases. It
 * will consider the configuration as a black box, and only 100% equal
 * configurations will share the Ceph client instance.
 */

/* Ceph configuration file management
 *
 * We won't try to parse Ceph configuration files. The proxy only wants to know
 * if a configuration is equal or not. To do so, when a configuration file is
 * passed to the proxy, it will create a private copy and compute an SHA256
 * hash. If the hash doesn't match, the configuration is considered different,
 * even if it's not a real difference (like additional empty lines or the order
 * of the options).
 *
 * The private copy is necessary to enforce that the settings are not changed
 * concurrently, which could make us believe that two configurations are equal
 * when they are not.
 *
 * Besides a configuration file, the user can also make manual configuration
 * changes by using `ceph_conf_set()`. These changes are also tracked and
 * compared to be sure that the active configuration matches. Only if the
 * configuration file is exactly equal and all the applied changes are the same,
 * and in the same order, the Ceph client instance will be shared.
 */

// 通过按号查找为已知 inode 增加一份低层引用。
int32_t proxy_inode_ref(proxy_mount_t *mount, uint64_t inode)
{
	inodeno_t ino;
	struct Inode *tmp;
	int32_t err;

	/* There's no way to tell libcephfs to increase the reference counter of
	 * an inode, so we do a full lookup for now. */

	// 把虚拟挂载保存的编号装入底层接口要求的类型。
	ino.val = inode;

	// 成功时保留查找引用，调用方通过已有的同一 inode 指针归还。
	err = ceph_ll_lookup_inode(proxy_cmount(mount), ino, &tmp);
	// 查找失败没有新增引用，原错误码继续交给调用方。
	if (err < 0) {
		proxy_log(LOG_ERR, -err, "ceph_ll_loolkup_inode() failed");
	}

	return err;
}

// 为一段路径建立独立副本，记录完成后应恢复的外层节点。
static proxy_linked_str_t *proxy_linked_str_create(const char *str,
						   proxy_linked_str_t *next)
{
	proxy_linked_str_t *lstr;
	uint32_t len;

	// 终止符也放入尾部数组，节点和字符串可一次释放。
	len = strlen(str) + 1;
	lstr = proxy_malloc(sizeof(proxy_linked_str_t) + len);
	// 分配失败返回空指针，不改变外层链。
	if (lstr != NULL) {
		lstr->next = next;
		// 非空文本从副本首字节开始扫描。
		if (len > 1) {
			lstr->remaining = lstr->data;
			memcpy(lstr->data, str, len);
		} else {
			// 空串直接标为已耗尽，下一轮可以弹出。
			lstr->remaining = NULL;
		}
	}

	return lstr;
}

// 弹出当前字符串，返回尚未处理的外层路径。
static proxy_linked_str_t *proxy_linked_str_next(proxy_linked_str_t *lstr)
{
	proxy_linked_str_t *next;

	// 释放前保存链接，返回后原分量指针不再有效。
	next = lstr->next;
	proxy_free(lstr);

	return next;
}

// 提前退出时逐层释放还没有扫描完的路径。
static void proxy_linked_str_destroy(proxy_linked_str_t *lstr)
{
	while (lstr != NULL) {
		// 每次释放栈顶并恢复上一层。
		lstr = proxy_linked_str_next(lstr);
	}
}

// 以游标是否为空区分耗尽与尚待扫描的空分量。
static bool proxy_linked_str_empty(proxy_linked_str_t *lstr)
{
	return lstr->remaining == NULL;
}

// 在可写副本上切出当前分量并保存后续扫描位置。
static char *proxy_linked_str_scan(proxy_linked_str_t *lstr, char ch)
{
	char *current;

	// 保留本段开头作为返回值，再寻找下一个分隔符。
	current = lstr->remaining;
	lstr->remaining = strchr(lstr->remaining, ch);
	// 找到分隔符时就地截断并越过它，找不到时游标已为空。
	if (lstr->remaining != NULL) {
		*lstr->remaining++ = 0;
	}

	return current;
}

// 根据路径类型和调用方输出需求准备遍历起点。
static int32_t 	proxy_path_iterator_init(proxy_path_iterator_t *iter,
					proxy_mount_t *mount, const char *path,
					UserPerm *perms, bool realpath,
					bool follow)
{
	uint32_t len;
	char ch;

	// 空指针无法扫描，与可表示当前起点的空字符串分开处理。
	if (path == NULL) {
		return proxy_log(LOG_ERR, EINVAL, "NULL path received");
	}

	// 首次查找前没有上一分量的链接类型信息。
	memset(&iter->stx, 0, sizeof(iter->stx));
	// 固定本轮使用的客户端和权限，后续分量沿用。
	iter->cmount = proxy_cmount(mount);
	iter->perms = perms;
	// 保存虚拟根，以便绝对链接重新定位。
	iter->root = mount->root;
	iter->root_ino = mount->root_ino;
	// 默认从当前目录借用起点，适用于相对路径。
	iter->base = mount->cwd;
	iter->base_ino = mount->cwd_ino;
	// 新一次遍历重新计数，借用的起点无需额外归还。
	iter->symlinks = 0;
	iter->release = false;
	// 末项是否跟随由外层根据查找标志决定。
	iter->follow = follow;

	len = strlen(path) + 1;

	ch = *path;
	// 绝对路径改从虚拟根起步，并跳过已消费的首个斜线。
	if (ch == '/') {
		iter->base = mount->root;
		iter->base_ino = mount->root_ino;
		path++;
	}

	// 不要求返回路径时保持空指针，后续只维护 inode。
	iter->realpath = NULL;
	iter->realpath_len = 0;
	iter->realpath_size = 0;

	// 仅为需要路径文本的调用分配缓冲区。
	if (realpath) {
		// 相对输入还要容纳当前目录前缀。
		if (ch != '/') {
			len += mount->cwd_path_len;
		}
		// 将初始容量向上取整到六十四字节的倍数。
		len = (len + 63) & ~63;
		iter->realpath_size = len;

		// 分配失败时还未创建路径节点。
		iter->realpath = proxy_malloc(len);
		if (iter->realpath == NULL) {
			return -ENOMEM;
		}
		// 相对路径复制当前目录及其终止符。
		if (ch != '/') {
			memcpy(iter->realpath, mount->cwd_path,
			       mount->cwd_path_len + 1);
			iter->realpath_len = mount->cwd_path_len;
		} else {
			// 绝对路径的已解析前缀初始只有根分隔符。
			iter->realpath[0] = '/';
			iter->realpath[1] = 0;
			iter->realpath_len = 1;
		}
	}

	// 创建最外层路径，后续链接目标可压在它之前。
	iter->lstr = proxy_linked_str_create(path, NULL);
	if (iter->lstr == NULL) {
		// 节点分配失败时撤销可选路径缓冲区。
		proxy_free(iter->realpath);
		return -ENOMEM;
	}

	return 0;
}

// 跳过耗尽的字符串节点，返回下一个斜线分隔的分量。
static char *proxy_path_iterator_next(proxy_path_iterator_t *iter)
{
	// 链接目标处理完后可能连续遇到多层已耗尽的外层路径。
	while (proxy_linked_str_empty(iter->lstr)) {
		iter->lstr = proxy_linked_str_next(iter->lstr);
		// 所有层都已弹出时向遍历循环报告结束。
		if (iter->lstr == NULL) {
			return NULL;
		}
	}

	// 返回值借用当前节点存储，弹出节点前必须用完。
	return proxy_linked_str_scan(iter->lstr, '/');
}

// 判断是否触发末项链接处理，循环条件始终检查栈顶节点。
static bool proxy_path_iterator_is_last(proxy_path_iterator_t *iter)
{
	proxy_linked_str_t *lstr;

	lstr = iter->lstr;
	// 即使局部游标向后移动，判空对象仍是栈顶，外层剩余分量未被复查。
	while (proxy_linked_str_empty(iter->lstr)) {
		lstr = lstr->next;
		// 栈顶已空时沿链走到末尾即返回真。
		if (lstr == NULL) {
			return true;
		}
	}

	return false;
}

// 清理本轮仍持有的引用和未移交的路径存储。
static void proxy_path_iterator_destroy(proxy_path_iterator_t *iter)
{
	// 初始根或当前目录是借用的，只有查找所得起点需要归还。
	if (iter->release) {
		ceph_ll_put(iter->cmount, iter->base);
	}

	// 成功移交路径时指针已清空，失败时在这里释放。
	proxy_free(iter->realpath);
	// 释放因查找失败而未遍历完的所有路径段。
	proxy_linked_str_destroy(iter->lstr);
}

// 读取当前链接并把目标放到待扫描路径的最前面。
static int32_t proxy_path_iterator_resolve(proxy_path_iterator_t *iter)
{
	// 临时文本按线程复用，压栈时会另做副本。
	static __thread char path[PATH_MAX];
	proxy_linked_str_t *lstr;
	char *ptr;
	int32_t err;

	// 先计入本次展开，第十七次在读链接前返回循环错误。
	if (++iter->symlinks > PROXY_MAX_SYMLINKS) {
		return proxy_log(LOG_ERR, ELOOP, "Too many symbolic links");
	}

	// 使用同一份权限读取当前链接，失败时保留迭代器供统一清理。
	err = ceph_ll_readlink(iter->cmount, iter->base, path, sizeof(path),
			       iter->perms);
	if (err < 0) {
		return proxy_log(LOG_ERR, -err, "ceph_ll_readlink() failed");
	}

	ptr = path;
	// 绝对目标从虚拟根重走，相对目标不经过这个重置分支。
	if (*ptr == '/') {
		// 切换到借用的根之前归还持有的链接引用。
		if (iter->release) {
			ceph_ll_put(iter->cmount, iter->base);
		}
		// 同步替换起点和编号，并清除引用所有权。
		iter->base = iter->root;
		iter->base_ino = iter->root_ino;
		iter->release = false;
		// 若正在生成路径文本，也把前缀截回根。
		if (iter->realpath != NULL) {
			iter->realpath[1] = 0;
			iter->realpath_len = 1;
		}

		// 跳过已经表示根的斜线。
		ptr++;
	}

	// 复制目标并保留原路径当前游标，以便目标耗尽后继续扫描。
	lstr = proxy_linked_str_create(ptr, iter->lstr);
	// 分配失败时原来的路径链仍可由销毁函数释放。
	if (lstr == NULL) {
		return -ENOMEM;
	}
	// 成功后才替换栈顶。
	iter->lstr = lstr;

	return 0;
}

// 在结果路径末尾追加一个分量，按需扩容。
static int32_t proxy_path_iterator_append(proxy_path_iterator_t *iter,
					  const char *name)
{
	uint32_t len, size;
	int32_t err;

	// 新名字的长度包含终止符，还要为可能的分隔符留位。
	len = strlen(name) + 1;
	size = iter->realpath_size;
	// 恰好填满时也扩容，避免插入斜线后越界。
	if (iter->realpath_len + len >= size) {
		do {
			// 连续倍增直到可以容纳整个新分量。
			size <<= 1;
		} while (iter->realpath_len + len >= size);
		// 调整成功前保持原容量记录。
		err = proxy_realloc((void **)&iter->realpath, size);
		if (err < 0) {
			return err;
		}
		iter->realpath_size = size;
	}

	// 根前缀本身已有斜线，其他目录才补分隔符。
	if (iter->realpath_len > 1) {
		iter->realpath[iter->realpath_len++] = '/';
	}
	// 连终止符一起复制，但逻辑长度只计入名字。
	memcpy(iter->realpath + iter->realpath_len, name, len);
	iter->realpath_len += len - 1;

	return 0;
}

// 遇到父目录分量时向前回退路径的逻辑末尾。
static void proxy_path_iterator_remove(proxy_path_iterator_t *iter)
{
	// 倒扫到斜线或起点即停，此处没有写入新的字符串终止符。
	while ((iter->realpath_len > 0) &&
	       (iter->realpath[--iter->realpath_len] != '/')) {
	}
}

// 将父节点、名字、属性要求和权限一起交给底层查找。
static int32_t proxy_path_lookup(struct ceph_mount_info *cmount,
				 struct Inode *parent, const char *name,
				 struct Inode **inode, struct ceph_statx *stx,
				 uint32_t want, uint32_t flags, UserPerm *perms)
{
	int32_t err;

	// 底层 Client::ll_lookupx 按权限策略检查查找权限，成功后为结果增加低层引用。
	err = ceph_ll_lookup(cmount, parent, name, inode, stx, want, flags,
			     perms);
	// 日志入口接收正错误码并返回原负值。
	if (err < 0) {
		return proxy_log(LOG_ERR, -err, "ceph_ll_lookup() failed");
	}

	return err;
}

// 推进一次路径遍历，同时管理旧起点和新查找引用。
static int32_t proxy_path_iterator_lookup(proxy_path_iterator_t *iter,
					  const char *name)
{
	struct Inode *inode;
	int32_t err;

	// 上次属性仍为链接时直接展开并返回，本次传入的名字不会在此分支查找。
	if (S_ISLNK(iter->stx.stx_mode)) {
		return proxy_path_iterator_resolve(iter);
	}

	// 中间步骤只取编号和类型，要求底层保留链接本身供代理判断。
	err = proxy_path_lookup(iter->cmount, iter->base, name, &inode,
				&iter->stx, CEPH_STATX_INO | CEPH_STATX_MODE,
				AT_SYMLINK_NOFOLLOW, iter->perms);
	// 查找失败尚未替换起点，原引用留给统一收尾。
	if (err < 0) {
		return err;
	}

	// 需要文本结果时才同步更新路径前缀。
	if (iter->realpath != NULL) {
		// 只有完整的双点分量才回退，普通名称追加到末尾。
		if ((name[0] == '.') && (name[1] == '.') && (name[2] == 0)) {
			proxy_path_iterator_remove(iter);
		} else {
			// 追加失败时新 inode 尚未交给迭代器。
			err = proxy_path_iterator_append(iter, name);
			if (err < 0) {
				// 先归还新引用，旧起点仍由迭代器管理。
				ceph_ll_put(iter->cmount, inode);
				return err;
			}
		}
	}

	// 新分量准备好后才释放上一轮自行取得的引用。
	if (iter->release) {
		ceph_ll_put(iter->cmount, iter->base);
	}
	// 同步保存新节点和编号，标记后续必须归还。
	iter->base = inode;
	iter->base_ino = iter->stx.stx_ino;
	iter->release = true;

	// 允许跟随且判定为末项链接时立即展开目标。
	if (iter->follow && S_ISLNK(iter->stx.stx_mode) &&
	    proxy_path_iterator_is_last(iter)) {
		return proxy_path_iterator_resolve(iter);
	}

	return 0;
}

/* Implements a path walk ensuring that it's not possible to go higher than the
 * root mount point used in ceph_mount(). This means that it handles absolute
 * paths and ".." entries in a special way, including paths found in symbolic
 * links. */
// 在当前虚拟挂载的根与工作目录之间选择起点并逐段查找。
int32_t proxy_path_resolve(proxy_mount_t *mount, const char *path,
			   struct Inode **inode, struct ceph_statx *stx,
			   uint32_t want, uint32_t flags, UserPerm *perms,
			   char **realpath)
{
	proxy_path_iterator_t iter;
	char *name, c;
	int32_t err;

	// 输出指针决定是否生成路径，未设置禁止跟随标志时允许展开末项。
	err = proxy_path_iterator_init(&iter, mount, path, perms,
				       realpath != NULL,
				       (flags & AT_SYMLINK_NOFOLLOW) == 0);
	// 初始化失败已经清理其局部分配，无需销毁未就绪的迭代器。
	if (err < 0) {
		return err;
	}

	// 每轮先检查上次结果，失败后不再消费路径。
	while ((err >= 0) &&
	       ((name = proxy_path_iterator_next(&iter)) != NULL)) {
		c = *name;
		// 单点表示当前位置，双点还须判断是否已在虚拟根。
		if (c == '.') {
			c = name[1];
			// 仅在根处跳过完整双点，双点开头的其他文件名仍要查找。
			if ((c == '.') && (iter.base == mount->root)) {
				c = name[2];
			}
		}
		// 空分量、单点和根处双点都不改变起点。
		if (c == 0) {
			continue;
		}

		// 其余分量交给迭代器更新引用和可选路径。
		err = proxy_path_iterator_lookup(&iter, name);
	}

	// 遍历成功后用空名重新查找当前节点，取得调用方要求的属性和独立引用。
	if (err >= 0) {
		err = proxy_path_lookup(proxy_cmount(mount), iter.base, "",
					inode, stx, want, flags, iter.perms);
	}

	// 只有最终查找成功才交付路径文本。
	if ((err >= 0) && (realpath != NULL)) {
		*realpath = iter.realpath;
		// 清空迭代器中的指针，防止收尾时释放已交付的结果。
		iter.realpath = NULL;
	}

	// 无论成功失败都归还遍历期间取得的临时引用。
	proxy_path_iterator_destroy(&iter);

	return err;
}

// 打开配置源文件并保存读取前的属性快照。
static int32_t proxy_config_source_prepare(const char *config, struct stat *st)
{
	int32_t fd, err;

	// 只读打开原路径，后续检查都针对同一描述符。
	fd = open(config, O_RDONLY);
	if (fd < 0) {
		return proxy_log(LOG_ERR, errno, "open() failed");
	}

	// 取属性失败时必须关闭已经打开的文件。
	if (fstat(fd, st) < 0) {
		err = proxy_log(LOG_ERR, errno, "fstat() failed");
		goto failed;
	}

	// 只接受普通文件，拒绝目录和其他特殊文件。
	if (!S_ISREG(st->st_mode)) {
		err = proxy_log(LOG_ERR, EINVAL,
				"Configuration file is not a regular file");
		goto failed;
	}

	return fd;

failed:
	// 失败时描述符尚未交给复制流程，由本函数关闭。
	close(fd);

	return err;
}

// 复制结束后释放源文件描述符。
static void proxy_config_source_close(int32_t fd)
{
	close(fd);
}

// 单次读取配置块，零表示到达文件末尾。
static int32_t proxy_config_source_read(int32_t fd, void *buffer, size_t size)
{
	ssize_t len;

	// 返回实际读取量，短读仍可作为有效块送入摘要。
	len = read(fd, buffer, size);
	if (len < 0) {
		return proxy_log(LOG_ERR, errno, "read() failed");
	}

	return len;
}

// 比较读取前后的文件属性，返回一表示一致，零表示发现变化。
static int32_t proxy_config_source_validate(int32_t fd, struct stat *before,
					    int32_t size)
{
	struct stat after;

	// 再次读取原描述符属性，系统错误通过负值上报。
	if (fstat(fd, &after) < 0) {
		return proxy_log(LOG_ERR, errno, "fstat() failed");
	}

	// 同时比较实际复制量、文件长度、分配块数和纳秒级变更及修改时间。
	if ((before->st_size != size) || (before->st_size != after.st_size) ||
	    (before->st_blocks != after.st_blocks) ||
	    (before->st_ctim.tv_sec != after.st_ctim.tv_sec) ||
	    (before->st_ctim.tv_nsec != after.st_ctim.tv_nsec) ||
	    (before->st_mtim.tv_sec != after.st_mtim.tv_sec) ||
	    (before->st_mtim.tv_nsec != after.st_mtim.tv_nsec)) {
		proxy_log(LOG_WARN, 0,
			  "Configuration file has been modified while "
			  "reading it");

		// 发现变化只返回零，上层仅对负值中止。
		return 0;
	}

	return 1;
}

// 在工作目录所在文件系统创建尚无目录项的配置副本。
static int32_t proxy_config_destination_prepare(proxy_settings_t *settings)
{
	int32_t fd;

	// 仅给所有者读写权限，在发布前通过描述符写入。
	fd = open(settings->work_dir, O_TMPFILE | O_WRONLY, 0600);
	if (fd < 0) {
		return proxy_log(LOG_ERR, errno, "openat() failed");
	}

	return fd;
}

// 关闭匿名副本，未建立硬链接的内容随最后一个引用释放。
static void proxy_config_destination_close(int32_t fd)
{
	close(fd);
}

// 一个配置块必须完整写入才可参与摘要。
static int32_t proxy_config_destination_write(int32_t fd, void *data,
					      size_t size)
{
	ssize_t len;

	// 写入长度以本次源文件实际读取字节数为准。
	len = write(fd, data, size);
	if (len < 0) {
		return proxy_log(LOG_ERR, errno, "write() failed");
	}
	// 短写直接按空间不足处理，不把部分块计入摘要。
	if (len != size) {
		return proxy_log(LOG_ERR, ENOSPC, "Partial write");
	}

	return size;
}

// 将写完的匿名副本链接到由内容和文件名确定的路径。
static int32_t proxy_config_destination_commit(proxy_settings_t *settings,
					       int32_t fd, const char *path)
{
	char fd_path[32];
	int32_t len;

	// 建立目录项前先同步文件，失败时不继续发布。
	if (fsync(fd) < 0) {
		return proxy_log(LOG_ERR, errno, "fsync() failed");
	}

	// 先尝试直接从匿名文件描述符建立硬链接。
	if (linkat(fd, "", AT_FDCWD, path, AT_EMPTY_PATH) < 0) {
		// 同名副本已经存在就沿用，不覆盖原目录项。
		if (errno == EEXIST) {
			return 0;
		}

		/* This may fail if the user doesn't have CAP_DAC_READ_SEARCH.
		 * In this case we attempt to link it using the /proc
		 * filesystem. */
	}

	// 首次链接成功也会继续构造描述符路径，只有上面的同名分支提前返回。
	len = proxy_snprintf(fd_path, sizeof(fd_path), "/proc/self/fd/%d", fd);
	if (len < 0) {
		return len;
	}

	// 通过进程的描述符路径再次尝试链接，跟随其符号链接。
	if (linkat(AT_FDCWD, fd_path, AT_FDCWD, path, AT_SYMLINK_FOLLOW) < 0) {
		// 已有目标可接受，其他失败才向上传递。
		if (errno != EEXIST) {
			return proxy_log(LOG_ERR, errno, "linkat() failed");
		}
	}

	return 0;
}

// 摘要回调每轮复制一块，依靠文件偏移推进而无需块序号。
static int32_t proxy_config_transfer(void **ptr, void *data, int32_t idx)
{
	proxy_config_t *cfg;
	int32_t len, err;

	cfg = data;

	// 从源文件读取下一块，零结束摘要，负值中止计算。
	len = proxy_config_source_read(cfg->src, cfg->buffer, cfg->size);
	if (len <= 0) {
		return len;
	}

	// 先写入相同内容，失败的块不交给摘要函数。
	err = proxy_config_destination_write(cfg->dst, cfg->buffer, len);
	if (err < 0) {
		return err;
	}

	// 只累计已完整写入的字节数。
	cfg->total += len;

	// 返回本轮缓冲区及有效长度，下一轮读取时才覆盖。
	*ptr = cfg->buffer;

	return len;
}

/* Copies and checksums a given configuration to a file and makes sure that it
 * has not been modified. */
// 生成供底层读取的配置路径，按策略选择原路径或私有副本。
static int32_t proxy_config_prepare(proxy_settings_t *settings,
				    const char *config, char *path,
				    int32_t size)
{
	char hash[65];
	proxy_config_t cfg;
	struct stat before;
	const char *name;
	int32_t err;

	// 禁用复制时直接返回路径长度，跳过摘要、属性检查和发布。
	if (settings->disable_copy) {
		return proxy_snprintf(path, size, "%s", config);
	}

	// 每次最多搬运四千零九十六字节，整次复制复用一个缓冲区。
	cfg.size = 4096;
	cfg.buffer = proxy_malloc(cfg.size);
	if (cfg.buffer == NULL) {
		return -ENOMEM;
	}
	// 已写字节数从零开始，最终用于校验和命名。
	cfg.total = 0;

	// 打开源并保存初始属性，失败时仅需释放内存。
	cfg.src = proxy_config_source_prepare(config, &before);
	if (cfg.src < 0) {
		err = cfg.src;
		goto done_mem;
	}

	// 目标创建失败时还需关闭源文件。
	cfg.dst = proxy_config_destination_prepare(settings);
	if (cfg.dst < 0) {
		err = cfg.dst;
		goto done_src;
	}

	// 摘要函数反复调用搬运回调，得到对应副本内容的十六进制摘要。
	err = proxy_hash_hex(hash, sizeof(hash), proxy_config_transfer, &cfg);
	if (err < 0) {
		goto done_dst;
	}

	// 复查源属性，返回零只表示发现变化，此处仍继续生成路径。
	err = proxy_config_source_validate(cfg.src, &before, cfg.total);
	if (err < 0) {
		goto done_dst;
	}

	// 用内容摘要和实际字节数构造目录名，返回长度作为追加位置。
	err = proxy_snprintf(path, size, "%s/%s_%d", settings->work_dir,
			     hash, cfg.total);
	if (err < 0) {
		goto done_dst;
	}

	// 目录仅向所有者开放，允许复用已存在的目录。
	if (mkdir(path, 0700) < 0) {
		if (errno != EEXIST) {
			err = proxy_log(LOG_ERR, errno,
					"Failed to create a directory");
			goto done_dst;
		}
	}

	// 取最后一个斜线后的原文件名，没有斜线则使用整个输入名。
	name = strrchr(config, '/');
	if (name == NULL) {
		name = config;
	} else {
		name++;
	}

	// 按剩余容量追加文件名，截断时放弃发布。
	err = proxy_snprintf(path + err, size - err, "/%s", name);
	if (err < 0) {
		goto done_dst;
	}

	// 内容写完且路径就绪后才将副本链接到目标位置。
	err = proxy_config_destination_commit(settings, cfg.dst, path);

done_dst:
	// 无论发布是否成功都关闭匿名文件描述符。
	proxy_config_destination_close(cfg.dst);

done_src:
	// 保留先前错误并释放源文件。
	proxy_config_source_close(cfg.src);

done_mem:
	// 最后归还跨块复用的缓冲区。
	proxy_free(cfg.buffer);

	return err;
}

/* Record changes to the configuration. */
// 将一次操作的参数复制为独立记录，保留顺序供挂载时比较。
static int32_t proxy_instance_change_add(proxy_instance_t *instance,
					 const char *arg1, const char *arg2,
					 const char *arg3)
{
	proxy_change_t *change;
	int32_t len[3], total;

	// 首项是操作标签，各字符串连同终止符一起计算。
	len[0] = strlen(arg1) + 1;
	// 第二项为空指针时写入固定占位文本。
	if (arg2 == NULL) {
		arg2 = "<null>";
	}
	len[1] = strlen(arg2) + 1;
	len[2] = 0;
	// 第三项缺失时完全省略，存在时包括末尾空字符。
	if (arg3 != NULL) {
		len[2] = strlen(arg3) + 1;
	}

	total = len[0] + len[1] + len[2];

	// 节点和参数一次分配，失败不会留下半条记录。
	change = proxy_malloc(sizeof(proxy_change_t) + total);
	if (change == NULL) {
		return -ENOMEM;
	}
	change->size = total;

	// 按标签、参数、可选值的顺序紧密排列。
	memcpy(change->data, arg1, len[0]);
	memcpy(change->data + len[0], arg2, len[1]);
	if (arg3 != NULL) {
		memcpy(change->data + len[0] + len[1], arg3, len[2]);
	}

	// 记录完成后尾插，交换两次配置调用也会改变摘要输入。
	list_add_tail(&change->list, &instance->changes);

	return 0;
}

// 从非空变更链撤销最近一条记录。
static void proxy_instance_change_del(proxy_instance_t *instance)
{
	proxy_change_t *change;

	// 先定位尾项再摘下，保持之前的操作次序不变。
	change = list_last_entry(&instance->changes, proxy_change_t, list);
	list_del(&change->list);

	// 释放节点时一并释放复制的参数。
	proxy_free(change);
}

/* Destroy a Ceph client instance */
// 销毁不再由池共享的实例，也用于创建中途失败的清理。
static void proxy_instance_destroy(proxy_instance_t *instance)
{
	// 只有已完成挂载的实例才尝试卸载。
	if (instance->mounted) {
		ceph_unmount(instance->cmount);
	}

	// 创建底层句柄之前的失败路径没有句柄可释放。
	if (instance->cmount != NULL) {
		ceph_release(instance->cmount);
	}

	// 从尾到头清空所有配置记录，再释放实例本身。
	while (!list_empty(&instance->changes)) {
		proxy_instance_change_del(instance);
	}

	proxy_free(instance);
}

/* Create a new Ceph client instance with the provided id */
// 创建带初始身份记录的私有客户端，暂不加入实例池。
static int32_t proxy_instance_create(proxy_instance_t **pinstance,
				     proxy_settings_t *settings, const char *id)
{
	struct ceph_mount_info *cmount;
	proxy_instance_t *instance;
	int32_t err;

	// 先分配代理状态，失败时没有底层对象需要回收。
	instance = proxy_malloc(sizeof(proxy_instance_t));
	if (instance == NULL) {
		return -ENOMEM;
	}

	// 新实例既无共享副本也无配置历史。
	list_init(&instance->siblings);
	list_init(&instance->changes);
	// 借用运行设置并建立可安全执行失败清理的初始状态。
	instance->settings = settings;
	instance->cmount = NULL;
	instance->inited = false;
	instance->mounted = false;

	// 客户端身份是摘要输入的第一项，记录失败就放弃创建。
	err = proxy_instance_change_add(instance, "id", id, NULL);
	if (err < 0) {
		goto failed;
	}

	// 创建真实句柄，是否需要实际挂载留到配置完成后决定。
	err = ceph_create(&cmount, id);
	if (err < 0) {
		proxy_log(LOG_ERR, -err, "ceph_create() failed");
		goto failed;
	}

	// 成功后才把底层句柄纳入实例所有权。
	instance->cmount = cmount;

	// 仅向调用方交付完整实例。
	*pinstance = instance;

	return 0;

failed:
	// 按已有状态清理身份记录和实例，保留创建错误。
	proxy_instance_destroy(instance);

	return err;
}

// 拒绝直接释放仍在使用的活动实例。
static int32_t proxy_instance_release(proxy_instance_t *instance)
{
	// 必须先执行卸载，让池处理共享关系和根引用。
	if (instance->mounted) {
		return proxy_log(LOG_ERR, EISCONN,
				 "Cannot release an active connection");
	}

	// 已脱离活动挂载的实例可以连同配置记录销毁。
	proxy_instance_destroy(instance);

	return 0;
}

// 读取选项并把观察到的值加入配置历史。
static int32_t proxy_instance_option_get(proxy_instance_t *instance,
					 const char *name, char *value,
					 size_t size)
{
	int32_t err, res;

	// 缺少名称无法查询，也不能构造操作记录。
	if (name == NULL) {
		return proxy_log(LOG_ERR, EINVAL, "NULL option name");
	}

	// 底层按调用方给出的字节容量写值，失败时不记账。
	res = ceph_conf_get(instance->cmount, name, value, size);
	if (res < 0) {
		return proxy_log(
			LOG_ERR, -res,
			"Failed to get configuration from a client instance");
	}

	// 即使只是读取也记录名称和值，记录失败时输出缓冲区可能已经写入。
	err = proxy_instance_change_add(instance, "get", name, value);
	if (err < 0) {
		return err;
	}

	// 保留底层读取的成功返回值。
	return res;
}

// 在挂载前设置选项，底层拒绝时撤销预先添加的记录。
static int32_t proxy_instance_option_set(proxy_instance_t *instance,
					 const char *name, const char *value)
{
	int32_t err;

	// 名称和值都必须存在，空指针不作为清空选项的指令。
	if ((name == NULL) || (value == NULL)) {
		return proxy_log(LOG_ERR, EINVAL, "NULL value or option name");
	}

	// 活动实例可能被多个挂载使用，禁止在这里更改配置。
	if (instance->mounted) {
		return proxy_log(LOG_ERR, EISCONN,
				 "Cannot configure a mounted instance");
	}

	// 先确保能记录变更，再把新值交给客户端。
	err = proxy_instance_change_add(instance, "set", name, value);
	if (err < 0) {
		return err;
	}

	// 底层写入失败时不能让本次尝试留在共享摘要中。
	err = ceph_conf_set(instance->cmount, name, value);
	if (err < 0) {
		proxy_log(LOG_ERR, -err,
			  "Failed to configure a client instance");
		// 只撤回刚追加的设置，之前的操作仍然有效。
		proxy_instance_change_del(instance);
	}

	return err;
}

// 检查一个密钥环候选路径并把有效路径追加到结果列表。
static int32_t proxy_instance_keyring_check(proxy_instance_t *instance,
					    char *path, char **plist)
{
	char private[strlen(instance->settings->work_dir) + strlen(path) + 80];
	struct stat st;
	char *tmp;
	int32_t len1, len2, err;

	/* Remove any leading white-space characters. */
	// 在可写配置副本中跳过每项开头的空白。
	while (isspace(*path)) {
		path++;
	}

	/* Remove any trailing white-space characters. */
	len1 = strlen(path);
	// 从尾部缩短有效长度，直到遇到非空白字符。
	while ((len1 > 0) && isspace(path[len1 - 1])) {
		len1--;
	}
	// 空项无需查文件，也不贡献分隔符。
	if (len1 == 0) {
		return 0;
	}
	// 就地终止去除空白后的路径。
	path[len1] = 0;

	// 先检查候选是否存在，再决定是否准备副本。
	if (stat(path, &st) < 0) {
		// 路径缺失或某级不是目录时忽略该候选，其他错误向上传递。
		if ((errno == ENOENT) || (errno == ENOTDIR)) {
			return 0;
		}

		return proxy_log(LOG_ERR, errno,
				 "Failed to check keyring file (%s)", path);
	}

	// 为存在的候选生成可供底层读取的私有路径。
	err = proxy_config_prepare(instance->settings, path, private,
				   sizeof(private));
	if (err < 0) {
		return err;
	}

	// 新项连同终止符一起追加。
	len2 = strlen(private) + 1;

	/* Create/update the list of valid keyring entries separated by comma
	 * (','). */
	tmp = *plist;
	// 第一项只需容纳路径，无需前置逗号。
	if (tmp == NULL) {
		len1 = 0;
		tmp = proxy_malloc(len2);
		if (tmp == NULL) {
			return -ENOMEM;
		}
	} else {
		// 后续项复用旧终止符的位置写入分隔符。
		len1 = strlen(tmp) + 1;
		// 通过局部指针扩容，失败时不发布新地址。
		err = proxy_realloc((void **)&tmp, len1 + len2);
		if (err < 0) {
			return err;
		}
		tmp[len1 - 1] = ',';
	}

	// 复制新路径和终止符，形成完整的逗号分隔列表。
	memcpy(tmp + len1, private, len2);

	// 构造成功后才回写可能移动的缓冲区。
	*plist = tmp;

	return 0;
}

// 按原次序筛选密钥环候选并用副本路径重设选项。
static int32_t proxy_instance_keyring(proxy_instance_t *instance)
{
	char value[1024];
	char *path, *next, *list;
	int32_t err;

	// 禁止复制时连选项读取和重写都跳过。
	if (instance->settings->disable_copy) {
		return 0;
	}

	// 读取当前列表并留下读取记录，失败时尚无列表需要回收。
	err = proxy_instance_option_get(instance, "keyring", value,
					sizeof(value));
	if (err < 0) {
		return err;
	}

	list = NULL;
	path = value;
	// 每轮就地截出一项，保存下一项的起点。
	while ((next = strchr(path, ',')) != NULL) {
		*next++ = 0;
		// 验证并追加当前候选，出错时统一清理已构造的列表。
		err = proxy_instance_keyring_check(instance, path, &list);
		if (err < 0) {
			goto done;
		}
		path = next;
	}

	// 最后一项后没有逗号，循环结束后还要单独检查。
	err = proxy_instance_keyring_check(instance, path, &list);
	if (err < 0) {
		goto done;
	}

	// 没有有效候选时传入空字符串，成功设置也会写入历史。
	err = proxy_instance_option_set(instance, "keyring", list ?: "");

done:
	// 选项及记录已各自处理输入，可释放临时列表。
	if (list != NULL) {
		proxy_free(list);
	}

	// 失败的设置已自行撤回，此时尾项是先前的密钥环读取记录。
	if (err < 0) {
		/* Remove the "keyring" option get in case of error */
		proxy_instance_change_del(instance);
	}

	return err;
}

/* Assign a configuration file to the instance. */
// 记录配置来源并读取配置，再处理由配置决定的密钥环。
static int32_t proxy_instance_config(proxy_instance_t *instance,
				     const char *config)
{
	// 数组长度在后续判空前就使用配置字符串，传入空指针并不安全。
	char path[strlen(instance->settings->work_dir) + strlen(config) + 80];
	char *ppath;
	int32_t err;

	// 已挂载的共享实例不能重新读取配置。
	if (instance->mounted) {
		return proxy_log(LOG_ERR, EISCONN,
				 "Cannot configure a mounted instance");
	}

	ppath = NULL;
	// 显式路径先按复制策略转换，准备失败时还未追加记录。
	if (config != NULL) {
		err = proxy_config_prepare(instance->settings, config, path,
					   sizeof(path));
		if (err < 0) {
			return err;
		}
		ppath = path;
	}

	// 记录实际交给底层的路径，包含副本目录和文件名。
	err = proxy_instance_change_add(instance, "conf", ppath, NULL);
	if (err < 0) {
		return err;
	}

	// 读取成功后才能从新配置中取得密钥环候选。
	err = ceph_conf_read_file(instance->cmount, ppath);
	if (err >= 0) {
		// 密钥环处理失败也会使本次配置请求返回失败。
		err = proxy_instance_keyring(instance);
	}

	// 撤回配置记录，不会反向恢复底层已经读取的选项。
	if (err < 0) {
		proxy_instance_change_del(instance);
	}

	return err;
}

// 选择目标文件系统并把成功的选择纳入共享判断。
static int32_t proxy_instance_select(proxy_instance_t *instance, const char *fs)
{
	int32_t err;

	// 活动实例不能切换文件系统。
	if (instance->mounted) {
		return proxy_log(
			LOG_ERR, EISCONN,
			"Cannot select a filesystem on a mounted instance");
	}

	// 在调用底层前保存名称，记录失败时不执行选择。
	err = proxy_instance_change_add(instance, "fs", fs, NULL);
	if (err < 0) {
		return err;
	}

	// 让底层客户端接受目标文件系统。
	err = ceph_select_filesystem(instance->cmount, fs);
	if (err < 0) {
		proxy_log(LOG_ERR, -err,
			  "Failed to select a filesystem on a client instance");
		// 底层拒绝时删除刚才预留的记录。
		proxy_instance_change_del(instance);
	}

	return err;
}

// 仅记录代理层初始化意图，避免给将被替换的实例启动线程。
static int32_t proxy_instance_init(proxy_instance_t *instance)
{
	// 已挂载或已标记初始化时重复调用直接成功。
	if (instance->mounted || instance->inited) {
		return 0;
	}

	/* ceph_init() does start several internal threads. However, an instance
         * may not end up being mounted if the configuration matches with
	 * another mounted instance. Since ceph_mount() also calls ceph_init()
	 * if not already done, we avoid initializing it here to reduce resource
         * consumption. */

	// 设置此标志不会在这里调用底层初始化函数。
	instance->inited = true;

	return 0;
}

// 摘要回调按链表游标依次返回配置记录的参数字节。
static int32_t proxy_instance_hash(void **ptr, void *data, int32_t idx)
{
	proxy_iter_t *iter;
	proxy_change_t *change;

	iter = data;

	// 游标回到表头时以零长度结束输入。
	if (iter->item == &iter->instance->changes) {
		return 0;
	}

	// 从嵌入节点取出本轮记录，先将游标推进到下一项。
	change = list_entry(iter->item, proxy_change_t, list);
	iter->item = iter->item->next;

	// 只对参数内容计算摘要，虚拟根路径未记入变更链，不参与实例匹配。
	*ptr = change->data;

	return change->size;
}

/* Check if an existing instance matches the configuration used for the current
 * one. If so, share the mount. Otherwise, create a new mount. */
// 按配置摘要复用活动客户端，未命中时在池锁内完成新挂载。
static int32_t proxy_instance_mount(proxy_instance_t **pinstance)
{
	proxy_instance_t *instance, *existing;
	proxy_iter_t iter;
	list_t *list;
	int32_t err;

	instance = *pinstance;

	// 同一活动实例不能再次作为待挂载的私有实例加入池。
	if (instance->mounted) {
		return proxy_log(LOG_ERR, EISCONN,
				 "Cannot mount and already mounted instance");
	}

	// 从最早的身份记录开始遍历全部配置操作。
	iter.instance = instance;
	iter.item = instance->changes.next;

	/* Create a hash that includes all settings. */
	// 私有实例尚未入池，先在锁外计算摘要，失败无需撤销共享关系。
	err = proxy_hash(instance->hash, sizeof(instance->hash),
			 proxy_instance_hash, &iter);
	if (err < 0) {
		return err;
	}

	// 首字节只负责选桶，不能单独证明配置匹配。
	list = &instance_pool.hash[instance->hash[0]];

	// 从查找到登记共用池锁，防止并发挂载重复创建或卸载摘走命中项。
	proxy_mutex_lock(&instance_pool.mutex);

	// 从未使用的桶只有零值，首次访问才初始化哨兵。
	if (list->next == NULL) {
		list_init(list);
	} else {
		// 逐个检查桶中已经取得底层根的活动实例。
		list_for_each_entry(existing, list, list) {
			// 比较完整三十二字节摘要，命中后不再逐条比较配置。
			if (memcmp(existing->hash, instance->hash, 32) == 0) {
				/* A match has been found. Instead of destroying
				 * the current instance, it's stored as a
				 * sibling of the one found. It will be
				 * reassigned to an instance when someone
				 * unmounts. */
				// 把本次私有实例存作备用，多一个备用节点代表多一个共享使用者。
				list_add(&instance->list, &existing->siblings);
				// 命中后跳过底层挂载，直接进入共同解锁路径。
				goto found;
			}
		}
	}

	/* No matching instance has been found. Just create a new one. The root
	 * is always "/". Each virtual mount point will locally store its root
	 * path. */
	// 未命中时持池锁挂载文件系统根，虚拟子目录稍后单独解析。
	err = ceph_mount(instance->cmount, "/");
	if (err >= 0) {
		// 底层挂载成功后再取得供各虚拟挂载借用的根引用。
		err = ceph_ll_lookup_root(instance->cmount, &instance->root);
		if (err >= 0) {
			// 只有根可用时才设置活动标志并加入桶。
			instance->inited = true;
			instance->mounted = true;
			list_add(&instance->list, list);
		} else {
			// 根查找失败就撤销刚才的底层挂载，保留查找错误。
			ceph_unmount(instance->cmount);
		}
	}

	// 清除遍历游标，表示本次没有复用其他实例。
	existing = NULL;

found:
	// 命中、创建和失败都在这里释放池锁。
	proxy_mutex_unlock(&instance_pool.mutex);

	// 挂载或取根失败时不替换调用方的实例指针。
	if (err < 0) {
		return proxy_log(LOG_ERR, -err, "ceph_mount() failed");
	}

	// 只有命中才把虚拟挂载切换到池中已有的客户端。
	if (existing != NULL) {
		proxy_log(LOG_INFO, 0, "Shared a client instance (%p)",
			  existing);
		// 后续通过此指针共享同一底层句柄及其客户端缓存。
		*pinstance = existing;
	} else {
		proxy_log(LOG_INFO, 0, "Created a new client instance (%p)",
			  instance);
	}

	return 0;
}

// 从共享关系中退出，最后一个使用者才执行底层卸载。
static int32_t proxy_instance_unmount(proxy_instance_t **pinstance)
{
	proxy_instance_t *instance, *sibling;
	int32_t err;

	instance = *pinstance;

	// 未挂载实例没有可从池中撤销的活动关系。
	if (!instance->mounted) {
		return proxy_log(LOG_ERR, ENOTCONN,
				 "Cannot unmount an already unmount instance");
	}

	sibling = NULL;

	// 与新挂载的查找和备用节点插入互斥，确保只有一个退出者取走每个副本。
	proxy_mutex_lock(&instance_pool.mutex);

	// 备用链为空意味着没有其他共享挂载。
	if (list_empty(&instance->siblings)) {
		/* This is the last mount using this instance. We unmount it. */
		// 先从池中摘除并清除活动标志，后来的挂载不能再命中它。
		list_del(&instance->list);
		instance->mounted = false;
	} else {
		/* There are other mounts sharing this instance. Take one of the
		 * saved siblings, which share the exact same configuration but
		 * are not mounted, to assign it to the current mount. */
		// 仍有共享者时取任一同配置备用实例交给退出方。
		sibling = list_first_entry(&instance->siblings,
					   proxy_instance_t, list);
		// 摘下后此备用实例不再计入共享人数。
		list_del_init(&sibling->list);
	}

	// 池内关系已经确定，释放锁后再执行可能阻塞的底层卸载。
	proxy_mutex_unlock(&instance_pool.mutex);

	// 没有取到备用实例时由当前退出者归还实例级根引用。
	if (sibling == NULL) {
		ceph_ll_put(instance->cmount, instance->root);

		// 底层卸载失败时池节点已经摘除，此处没有重新入池。
		err = ceph_unmount(instance->cmount);
		if (err < 0) {
			return proxy_log(LOG_ERR, -err,
					 "ceph_unmount() failed");
		}
	} else {
		// 退出者改持未挂载的备用实例，其他使用者继续沿用原客户端。
		*pinstance = sibling;
	}

	return 0;
}

// 为一次创建请求分配独立的虚拟挂载对象。
int32_t proxy_mount_create(proxy_mount_t **pmount, proxy_settings_t *settings,
			   const char *id)
{
	proxy_mount_t *mount;
	int32_t err;

	mount = proxy_malloc(sizeof(proxy_mount_t));
	if (mount == NULL) {
		return -ENOMEM;
	}
	// 尚未解析虚拟根，其他路径状态在挂载阶段建立。
	mount->root = NULL;

	// 创建私有实例，失败时只需回收外层挂载对象。
	err = proxy_instance_create(&mount->instance, settings, id);
	if (err < 0) {
		proxy_free(mount);
		return err;
	}

	// 内外两层均就绪后才写出句柄。
	*pmount = mount;

	return 0;
}

// 将配置文件交给当前实例准备并记录。
int32_t proxy_mount_config(proxy_mount_t *mount, const char *config)
{
	return proxy_instance_config(mount->instance, config);
}

// 在当前实例上设置选项，挂载状态由实例层检查。
int32_t proxy_mount_set(proxy_mount_t *mount, const char *name,
			const char *value)
{
	return proxy_instance_option_set(mount->instance, name, value);
}

// 将调用方的输出容量传给实例层，读取也会影响配置历史。
int32_t proxy_mount_get(proxy_mount_t *mount, const char *name, char *value,
			size_t size)
{
	return proxy_instance_option_get(mount->instance, name, value, size);
}

// 把文件系统选择绑定到客户端实例，虚拟根稍后另行处理。
int32_t proxy_mount_select(proxy_mount_t *mount, const char *fs)
{
	return proxy_instance_select(mount->instance, fs);
}

// 接受初始化请求，底层线程是否启动取决于后续挂载。
int32_t proxy_mount_init(proxy_mount_t *mount)
{
	return proxy_instance_init(mount->instance);
}

// 先取得共享或新建的底层挂载，再为本次请求建立独立路径视图。
int32_t proxy_mount_mount(proxy_mount_t *mount, const char *root)
{
	struct ceph_statx stx;
	struct ceph_mount_info *cmount;
	int32_t err;

	// 此调用可能替换实例指针，失败时还未持有虚拟根引用。
	err = proxy_instance_mount(&mount->instance);
	if (err < 0) {
		return err;
	}

	// 必须在共享判断之后从最终实例取得底层句柄。
	cmount = proxy_cmount(mount);

	// 使用底层挂载的默认权限解析请求指定的子目录。
	mount->perms = ceph_mount_perms(cmount);

	// 未指定子目录时从文件系统根建立视图。
	if (root == NULL) {
		root = "/";
	}

	/* Temporarily set the root and cwd inodes to make proxy_path_resolve()
	 * to work correctly. */
	// 暂借实例根作为绝对路径起点，不为这一步增加引用。
	mount->root = mount->instance->root;
	mount->root_ino = CEPH_INO_ROOT;

	// 相对形式的挂载路径也从同一实例根开始解析。
	mount->cwd = mount->instance->root;
	mount->cwd_ino = CEPH_INO_ROOT;

	/* Resolve the desired root directory. */
	// 请求完整属性并允许跟随末项链接，成功后取得独立的虚拟根引用。
	err = proxy_path_resolve(mount, root, &mount->root, &stx,
				 CEPH_STATX_ALL_STATS, 0, mount->perms, NULL);
	// 查找失败没有取得结果引用，直接撤销本次实例挂载。
	if (err < 0) {
		goto failed;
	}
	// 即使查找成功，非目录也不能作为根，须先归还结果引用。
	if (!S_ISDIR(stx.stx_mode)) {
		err = proxy_log(LOG_ERR, ENOTDIR,
				"The root path is not a directory");
		goto failed_root;
	}

	// 虚拟视图内的初始目录始终显示为根，与底层子目录名称无关。
	mount->cwd_path = proxy_strdup("/");
	// 路径分配失败时已持有虚拟根，进入对应清理层。
	if (mount->cwd_path == NULL) {
		err = -ENOMEM;
		goto failed_root;
	}
	// 根路径只计一个斜线字节。
	mount->cwd_path_len = 1;

	// 用实际子目录编号替换临时文件系统根编号。
	mount->root_ino = stx.stx_ino;

	// 当前目录与根初始相同，额外取一次引用以便以后分别归还。
	err = proxy_inode_ref(mount, stx.stx_ino);
	if (err < 0) {
		// 补取失败还要释放已经分配的路径文本。
		goto failed_path;
	}

	// 两份引用均就绪后才将当前目录切换到虚拟根。
	mount->cwd = mount->root;
	mount->cwd_ino = stx.stx_ino;

	return 0;

failed_path:
	// 先释放尚未交付的当前目录字符串。
	proxy_free(mount->cwd_path);

failed_root:
	// 只归还最终查找取得的根引用，临时借用的起点无需归还。
	ceph_ll_put(proxy_cmount(mount), mount->root);

failed:
	// 退出共享或卸载新实例，向上保留建立虚拟根时的原始错误。
	proxy_instance_unmount(&mount->instance);

	return err;
}

// 先用原客户端归还虚拟路径资源，再解除实例共享。
int32_t proxy_mount_unmount(proxy_mount_t *mount)
{
	// 释放虚拟根引用并清除对应指针和编号。
	ceph_ll_put(proxy_cmount(mount), mount->root);
	mount->root = NULL;
	mount->root_ino = 0;

	// 当前目录可以已被切换，即便仍等于根也有单独的引用。
	ceph_ll_put(proxy_cmount(mount), mount->cwd);
	mount->cwd = NULL;
	mount->cwd_ino = 0;

	// 路径文本由虚拟挂载独占。
	proxy_free(mount->cwd_path);

	// 此后实例可能被替换，前面的引用必须在切换之前归还。
	return proxy_instance_unmount(&mount->instance);
}

// 释放虚拟挂载前确认底层实例允许销毁。
int32_t proxy_mount_release(proxy_mount_t *mount)
{
	int32_t err;

	// 若实例仍处于活动状态，返回错误并保留外层句柄。
	err = proxy_instance_release(mount->instance);
	if (err >= 0) {
		// 实例已销毁后才释放虚拟挂载自身。
		proxy_free(mount);
	}

	return err;
}
