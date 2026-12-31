
#ifndef __LIBCEPHFSD_PROXY_MOUNT_H__
#define __LIBCEPHFSD_PROXY_MOUNT_H__

#include "proxy.h"
#include "proxy_list.h"

#include "include/cephfs/libcephfs.h"

// 代理实例保存一套客户端配置，挂载时可被多个虚拟挂载共用。
typedef struct _proxy_instance {
	// 挂载前按配置操作顺序计算的三十二字节摘要，首字节选桶。
	uint8_t hash[32];
	// 活动实例挂入池桶，闲置副本则挂入活动实例的备用链表。
	list_t list;
	// 每多一个共享挂载就保留一个未挂载副本，供任一挂载退出时取走。
	list_t siblings;
	// 按调用顺序保存身份、配置读写和文件系统选择记录。
	list_t changes;
	// 借用守护进程的工作目录和复制策略。
	proxy_settings_t *settings;
	// 真正交给 libcephfs 的句柄，命中池时多个挂载经同一实例访问它。
	struct ceph_mount_info *cmount;
	// 活动实例持有的文件系统根引用，最后一次卸载时归还。
	struct Inode *root;
	// 代理已接受初始化或已挂载，不能据此判断底层线程已启动。
	bool inited;
	// 底层挂载并取得根后置位，最后一次退出时在池锁内清除。
	bool mounted;
} proxy_instance_t;

// 每个虚拟挂载单独维护路径视图，共享实例时也可有不同的根。
typedef struct _proxy_mount {
	// 挂载命中时切换到活动实例，退出共享时可换回备用实例。
	proxy_instance_t *instance;
	// 从底层挂载取得的默认权限，供解析根目录和切换目录使用。
	UserPerm *perms;
	// 虚拟绝对路径的起点，也是向上查找的边界。
	struct Inode *root;
	// 相对路径的起点，即便与根相同也单独持有引用。
	struct Inode *cwd;
	// 当前目录在虚拟根下的路径副本，目录移动后可能过期。
	char *cwd_path;
	// 虚拟根的 inode 号，用于按号补取引用。
	uint64_t root_ino;
	// 与当前目录指针一起更新的 inode 号。
	uint64_t cwd_ino;
	// 当前目录路径字节数，不含结尾空字符。
	uint32_t cwd_path_len;
} proxy_mount_t;

// 每次经当前实例取底层句柄，以反映挂载共享时的指针替换。
static inline struct ceph_mount_info *proxy_cmount(proxy_mount_t *mount)
{
	return mount->instance->cmount;
}

// 按 inode 号重新查找以增加一份需配对归还的引用。
int32_t proxy_inode_ref(proxy_mount_t *mount, uint64_t inode);

// 创建尚未挂载的私有实例，成功后才写出挂载对象。
int32_t proxy_mount_create(proxy_mount_t **pmount, proxy_settings_t *settings,
			   const char *id);

// 读取配置文件并按复制策略处理密钥环路径。
int32_t proxy_mount_config(proxy_mount_t *mount, const char *config);

// 挂载前设置选项，成功的写入计入共享判断。
int32_t proxy_mount_set(proxy_mount_t *mount, const char *name,
			const char *value);

// 把选项读入指定字节容量的缓冲区，并记录读出的值。
int32_t proxy_mount_get(proxy_mount_t *mount, const char *name, char *value,
			size_t size);

// 在挂载前选择文件系统并记录选择顺序。
int32_t proxy_mount_select(proxy_mount_t *mount, const char *fs);

// 记录初始化请求，实际客户端初始化延后到需要新挂载时。
int32_t proxy_mount_init(proxy_mount_t *mount);

// 取得底层实例后解析虚拟根，空指针表示文件系统根。
int32_t proxy_mount_mount(proxy_mount_t *mount, const char *root);

// 归还本挂载的路径引用，最后一个使用者才卸载底层客户端。
int32_t proxy_mount_unmount(proxy_mount_t *mount);

// 只能释放已脱离活动挂载的对象，失败时外层对象仍保留。
int32_t proxy_mount_release(proxy_mount_t *mount);

// 按给定权限和属性掩码查找，成功时调用方接管结果引用及可选路径。
int32_t proxy_path_resolve(proxy_mount_t *mount, const char *path,
			   struct Inode **inode, struct ceph_statx *stx,
			   uint32_t want, uint32_t flags, UserPerm *perms,
			   char **realpath);

#endif
