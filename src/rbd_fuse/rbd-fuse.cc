/*
 * rbd-fuse
 */
#include "include/int_types.h"

#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <pthread.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>
#include <getopt.h>
#include <assert.h>
#include <string>
#include <mutex>
#include <limits.h>

#if defined(__FreeBSD__)
#include <sys/param.h>
#endif

#include "include/compat.h"
#include "include/rbd/librbd.h"
#include "include/ceph_assert.h"

#include "common/ceph_argparse.h"
#include "common/ceph_context.h"
#include "include/ceph_fuse.h"

#include "global/global_init.h"
#include "global/global_context.h"

// 仅在连接、存储池和命名空间都就绪后置位，供文件回调检查。
static int gotrados = 0;
// 挂载时选定的存储池决定共享 I/O 上下文的作用范围。
char *pool_name;
// 空字符串选择池的默认命名空间。
char *nspace_name;
// 空指针表示列出全部镜像，非空时在枚举结果中筛选名称。
char *mount_image_name;
// 挂载实例持有集群连接，销毁时最后关闭。
rados_t cluster;
// 枚举、打开和修改镜像共用这个已选定命名空间的上下文。
rados_ioctx_t ioctx;

// 枚举和回调遍历用此锁互斥，打开表及锁外查找不受它统一保护。
std::mutex readdir_lock;

// 每个打开槽位保存最近一次查询的镜像属性。
struct rbd_stat {
	// 打开时置位，删除时清零，读取大小的宏没有检查此标记。
	u_char valid;
	// 保存逻辑字节数、对象大小和对象数，供属性查询和扩容判断使用。
	rbd_image_info_t rbd_info;
};

// FUSE 按字段偏移写入挂载选项，初始化时再取出使用。
struct rbd_options {
	// 指定创建 I/O 上下文所用的池。
	char *pool_name;
	// 指定池内的命名空间。
	char *nspace_name;
	// 限制枚举后加入目录的镜像名。
	char *image_name;
};

// 每个链表节点代表一个通过挂载筛选的目录项。
struct rbd_image {
	// 名字借自枚举数组，节点本身不拥有字符串。
	char *image_name;
	// 头插时指向此前的首项。
	struct rbd_image *next;
};
// 将供遍历的筛选结果和持有名称的完整列表放在一起。
struct rbd_image_data {
	// 链表为空也可能只是没有名称通过筛选。
	struct rbd_image *images;
	// 数组由本模块分配，各项的名称和标识由 librbd 填入。
	rbd_image_spec_t *image_specs;
	// 调用前表示数组容量，返回时表示所需或实际条目数。
	size_t image_spec_count;
};
// 所有目录操作共享一份枚举结果。
struct rbd_image_data rbd_image_data;

// 打开表将文件句柄下标映射到可复用的镜像和属性。
struct rbd_openimage {
	// 独立复制名称，使查表键不随目录刷新而释放。
	char *image_name;
	// 空句柄标识可分配槽位，读写直接使用非空句柄。
	rbd_image_t image;
	// 同名打开共享这份属性，调整大小后需要重新查询。
	struct rbd_stat rbd_stat;
};
// 一个挂载实例最多容纳 128 个镜像槽位。
#define MAX_RBD_IMAGES		128
// 静态零初始化使首次扫描时所有槽位都可用。
struct rbd_openimage opentbl[MAX_RBD_IMAGES];

// 默认枚举 rbd 池默认命名空间中的全部镜像。
struct rbd_options rbd_options = {(char*) "rbd", (char*) "", NULL};

// 写入用逻辑字节数判断请求末端是否越界。
#define rbdsize(fd)	opentbl[fd].rbd_stat.rbd_info.size
// 文件属性借用单个对象的字节数作为块大小。
#define rbdblksize(fd)	opentbl[fd].rbd_stat.rbd_info.obj_size
// 此处直接取对象数量，没有折算为 512 字节块数。
#define rbdblkcnt(fd)	opentbl[fd].rbd_stat.rbd_info.num_objs

// 新镜像默认逻辑容量为 1 GiB，可通过根目录扩展属性修改。
uint64_t imagesize = 1024ULL * 1024 * 1024;
// 对象大小以 2 的指数表示，默认 22 对应 4 MiB。
uint64_t imageorder = 22ULL;
// 创建时使用的特性位掩码，初值只设置最低位。
uint64_t imagefeatures = 1ULL;

// Minimize calls to rbd_list: marks bracketing of opendir/<ops>/releasedir
// 记录尚未释放的目录打开次数，供属性查询决定是否复用列表。
int in_opendir;

/* prototypes */
// 成功时向调用者交付已连接的集群句柄。
int connect_to_cluster(rados_t *pcluster);
// 重建共享目录列表，调用者负责持有目录锁。
void enumerate_images(struct rbd_image_data *data);
// 按不含前导斜杠的镜像名返回槽位下标或负值。
int open_rbd_image(const char *image_name);
// 仅按名字查表，未命中返回负一。
int find_openrbd(const char *path);

void simple_err(const char *msg, int err);

// 刷新当前池和命名空间下的镜像列表，再按挂载选项构造目录项。
void
enumerate_images(struct rbd_image_data *data)
{
	// 通过头指针直接替换调用者持有的链表。
	struct rbd_image **head = &data->images;
	struct rbd_image *im, *next;
	int ret;

	// 只有旧链表非空才清理旧数组，筛选结果为空时会跳过此处。
	if (*head != NULL) {
		// 先摘除借用名称的节点，保存后继才能在释放后继续遍历。
		for (im = *head; im != NULL;) {
			next = im->next;
			free(im);
			im = next;
		}
		*head = NULL;
		// 由 librbd 逐项释放名称和标识，再释放本地分配的数组。
		rbd_image_spec_list_cleanup(data->image_specs,
					    data->image_spec_count);
		free(data->image_specs);
		// 清空指针和容量，使下一次调用重新探测条目数。
		data->image_specs = NULL;
		data->image_spec_count = 0;
	}

	// 两次列举之间镜像数可能增长，因此扩容后仍需检查容量。
	while (true) {
		// 首次以零容量探测，成功时计数改为实际返回的镜像数。
		ret = rbd_list2(ioctx, data->image_specs,
				&data->image_spec_count);
		// 容量不足时按返回的条目数换算为字节重新分配。
		if (ret == -ERANGE) {
			data->image_specs = static_cast<rbd_image_spec_t *>(
				realloc(data->image_specs,
					sizeof(rbd_image_spec_t) * data->image_spec_count));
		// 其他错误只打印后继续循环，持续失败会一直占用调用者的目录锁。
		} else if (ret < 0) {
			simple_err("Failed to list images", ret);
		} else {
			// 只有列举成功才开始引用数组内的字符串。
			break;
		}
	}

	if (*nspace_name != '\0') {
	    fprintf(stderr, "pool/namespace %s/%s: ", pool_name, nspace_name);
	} else {
	    fprintf(stderr, "pool %s: ", pool_name);
	}
	// 逐项检查完整列表，筛选不会缩小原数组。
	for (size_t idx = 0; idx < data->image_spec_count; ++idx) {
		// 未指定名称时全部接纳，显式空串则连一个镜像也不匹配。
		if ((mount_image_name == NULL) ||
		    ((strlen(mount_image_name) > 0) &&
		    (strcmp(data->image_specs[idx].name, mount_image_name) == 0))) {
			fprintf(stderr, "%s, ", data->image_specs[idx].name);
			// 只为可见项分配节点，名称仍由数组持有。
			im = static_cast<rbd_image*>(malloc(sizeof(*im)));
			im->image_name = data->image_specs[idx].name;
			// 头插使遍历顺序与匹配项在数组中的顺序相反。
			im->next = *head;
			*head = im;
		}
	}
	fprintf(stderr, "\n");
}

// 按镜像名线性查找第一个匹配槽位，供打开和删除共用。
int
find_openrbd(const char *path)
{
	int i;

	/* find in opentbl[] entry if already open */
	// 槽位可在删除后复用，扫描不能在第一个空位停下。
	for (i = 0; i < MAX_RBD_IMAGES; i++) {
		// 此处仅检查名称，命中并不能证明镜像句柄仍有效。
		if ((opentbl[i].image_name != NULL) &&
		    (strcmp(opentbl[i].image_name, path) == 0)) {
			return i;
		}
	}
	return -1;
}

// 先确认名字在当前目录可见，再复用或打开镜像并刷新属性。
int
open_rbd_image(const char *image_name)
{
	struct rbd_image *im;
	struct rbd_openimage *rbd = NULL;
	int fd;

	// 空指针没有可查找的镜像名。
	if (image_name == (char *)NULL) 
		return -1;

	// relies on caller to keep rbd_image_data up to date
	// 此处不自行加锁，调用者若已解锁，列表可能在查找期间被替换。
	for (im = rbd_image_data.images; im != NULL; im = im->next) {
		if (strcmp(im->image_name, image_name) == 0) {
			break;
		}
	}
	// 即使打开表中留有同名项，也不绕过目录筛选。
	if (im == NULL)
		return -1;

	/* find in opentbl[] entry if already open */
	// 已有同名项时沿用原槽位，后续仍会查询属性。
	if ((fd = find_openrbd(image_name)) != -1) {
		rbd = &opentbl[fd];
	} else {
		int i;
		// allocate an opentbl[] and open the image
		// 从表头起选第一个空句柄，查找和占用之间没有专用表锁。
		for (i = 0; i < MAX_RBD_IMAGES; i++) {
			if (opentbl[i].image == NULL) {
				fd = i;
				rbd = &opentbl[fd];
				// 在打开前复制名称，避免持有下一轮枚举会释放的字符串。
				rbd->image_name = strdup(image_name);
				break;
			}
		}
		// 表满时不淘汰其他镜像，直接向调用者报告失败。
		if (i == MAX_RBD_IMAGES || !rbd)
			return -1;
		// 快照名为空表示打开镜像当前版本，成功后由 librbd 写入句柄。
		int ret = rbd_open(ioctx, rbd->image_name, &(rbd->image), NULL);
		// 失败时返回原错误，已复制的名称仍可能被下次按名查找命中。
		if (ret < 0) {
			simple_err("open_rbd_image: can't open: ", ret);
			return ret;
		}
	}
	// 新开和复用都尝试更新大小及布局，供后续文件操作读取。
	rbd_stat(rbd->image, &(rbd->rbd_stat.rbd_info),
		 sizeof(rbd_image_info_t));
	// 这里未检查查询结果，标志置位并不能证明属性刷新成功。
	rbd->rbd_stat.valid = 1;
	return fd;
}

// 在目录锁内同步遍历可见镜像，把调用者的上下文原样交给回调。
static void
iter_images(void *cookie,
	    void (*iter)(void *cookie, const char *image))
{
	struct rbd_image *im;

	// 从取表头到最后一次回调结束都阻止并发枚举释放名称。
	readdir_lock.lock();

	// 每个节点调用一次，回调不能再次获取同一把非递归锁。
	for (im = rbd_image_data.images; im != NULL; im = im->next)
		iter(cookie, im->image_name);
	readdir_lock.unlock();
}

// 将当前可见项计入调用者提供的计数器。
static void count_images_cb(void *cookie, const char *image)
{
	(*((unsigned int *)cookie))++;
}

// 为根目录链接数重新统计可见镜像。
static int count_images(void)
{
	unsigned int count = 0;

	// 刷新时独占共享列表，完成后先解锁，避免遍历时重复取锁。
	readdir_lock.lock();
	enumerate_images(&rbd_image_data);
	readdir_lock.unlock();

	// 遍历会重新加锁，两段临界区之间可能已有其他请求刷新列表。
	iter_images(&count, count_images_cb);
	return count;
}

extern "C" {

// 为根目录合成目录属性，为镜像文件查询实际容量和对象布局。
static int rbdfs_getattr(const char *path, struct stat *stbuf
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                         , struct fuse_file_info *fi
#endif
                        )
{
	int fd;
	time_t now;

	// 集群上下文未就绪时不能列举或打开镜像。
	if (!gotrados)
		return -ENXIO;

	// 空路径既不表示根目录，也没有可提取的镜像名。
	if (path[0] == 0)
		return -ENOENT;

	// 未显式提供的属性统一保持为零。
	memset(stbuf, 0, sizeof(struct stat));

	// 只有根路径按目录返回，不尝试打开同名镜像。
	if (strcmp(path, "/") == 0) {

		// 目录时间取本次查询时刻，所有者取挂载进程的身份。
		now = time(NULL);
		stbuf->st_mode = S_IFDIR + 0755;
		// 在两个基础链接上加上本次统计的可见镜像数。
		stbuf->st_nlink = 2+count_images();
		stbuf->st_uid = getuid();
		stbuf->st_gid = getgid();
		// 目录大小和块信息使用固定值，与镜像总容量无关。
		stbuf->st_size = 1024;
		stbuf->st_blksize = 1024;
		stbuf->st_blocks = 1;
		stbuf->st_atime = now;
		stbuf->st_mtime = now;
		stbuf->st_ctime = now;

		return 0;
	}

	// 目录打开期间尝试复用已有列表，此处读取计数时没有持锁。
	if (!in_opendir) {
		// 仅刷新过程持锁，后续按名打开在锁外执行。
		readdir_lock.lock();
		enumerate_images(&rbd_image_data);
		readdir_lock.unlock();
	}
	// 跳过路径首个斜杠，按目录中的裸名称查找镜像。
	fd = open_rbd_image(path + 1);
	// 不可见、表满和底层打开失败都向属性查询返回路径不存在。
	if (fd < 0)
		return -ENOENT;

	// 镜像呈现为普通文件，时间取查询时刻。
	now = time(NULL);
	stbuf->st_mode = S_IFREG | 0666;
	stbuf->st_nlink = 1;
	stbuf->st_uid = getuid();
	stbuf->st_gid = getgid();
	// 文件长度取逻辑字节数，块大小和块数直接沿用镜像对象信息。
	stbuf->st_size = rbdsize(fd);
	stbuf->st_blksize = rbdblksize(fd);
	stbuf->st_blocks = rbdblkcnt(fd);
	stbuf->st_atime = now;
	stbuf->st_mtime = now;
	stbuf->st_ctime = now;

	return 0;
}


// 打开时刷新目录并把镜像表下标交给后续文件回调。
static int rbdfs_open(const char *path, struct fuse_file_info *fi)
{
	int fd;

	// 未建立共享上下文时拒绝访问镜像。
	if (!gotrados)
		return -ENXIO;

	// 空路径无法去掉前导斜杠后查名。
	if (path[0] == 0)
		return -ENOENT;

	// 即使目录已打开也重新枚举，锁只覆盖列表重建。
	readdir_lock.lock();
	enumerate_images(&rbd_image_data);
	readdir_lock.unlock();
	// 按最新可见名称查表，未命中时尝试打开当前版本。
	fd = open_rbd_image(path + 1);
	// 所有负值统一映射为文件不存在，底层错误码在此丢失。
	if (fd < 0)
		return -ENOENT;

	// 保存的是进程内槽位号，零也是有效句柄。
	fi->fh = fd;
	return 0;
}

// 从指定镜像字节偏移同步读取，向 FUSE 返回累计读到的长度。
static int rbdfs_read(const char *path, char *buf, size_t size,
			off_t offset, struct fuse_file_info *fi)
{
	size_t numread;
	struct rbd_openimage *rbd;

	// 连接未就绪时直接返回设备不可用。
	if (!gotrados)
		return -ENXIO;

	// 使用打开时保存的槽位，避免每次读取都按路径重新枚举。
	rbd = &opentbl[fi->fh];
	numread = 0;
	// 每轮请求全部剩余字节，只有正的短读才需要继续补读。
	while (size > 0) {
		ssize_t ret;

		// librbd 在镜像分派后按布局拆分对象请求，汇总完成后才返回本轮结果。
		ret = rbd_read(rbd->image, offset, size, buf);

		// 零表示没有更多数据，负值也终止循环，错误码不会直接交给 FUSE。
		if (ret <= 0)
			break;
		// 按实际读入量同步推进目标缓冲区和镜像偏移，扣减剩余长度。
		buf += ret;
		size -= ret;
		offset += ret;
		numread += ret;
	}

	// 首轮就失败时累计值为零，调用者无法由此区分错误和文件末尾。
	return numread;
}

// 将文件写入映射到镜像字节区间，必要时先扩大镜像。
static int rbdfs_write(const char *path, const char *buf, size_t size,
			 off_t offset, struct fuse_file_info *fi)
{
	size_t numwritten;
	struct rbd_openimage *rbd;

	// 未连接时不访问打开表或提交写入。
	if (!gotrados)
		return -ENXIO;

	// 沿用打开时的镜像句柄和同槽位保存的容量。
	rbd = &opentbl[fi->fh];
	numwritten = 0;
	// 每轮只提交尚未写完的部分，零长度请求不触发扩容。
	while (size > 0) {
		ssize_t ret;

		// 比较写入区间的排他末端与缓存容量，恰好写到末尾无需扩容。
		if ((size_t)(offset + size) > rbdsize(fi->fh)) {
			int r;
			fprintf(stderr, "rbdfs_write resizing %s to 0x%" PRIxMAX "\n",
				path, offset+size);
			// 按字节将容量调到请求末端，成功后才能写入新增范围。
			r = rbd_resize(rbd->image, offset+size);
			// 扩容失败直接返回负错误码，尚未提交本轮数据。
			if (r < 0)
				return r;

			// 重新获取调整后的容量和对象数，供同槽位后续操作使用。
			r = rbd_stat(rbd->image, &(rbd->rbd_stat.rbd_info),
				 sizeof(rbd_image_info_t));
			// 查询失败直接返回，已完成的扩容不会因本次失败回滚。
			if (r < 0)
				return r;
		}
		// 对象分段和缓存策略由 librbd 处理，同步写返回不代表已执行刷新。
		ret = rbd_write(rbd->image, offset, size, buf);

		// 写错误只结束累计，若返回零则本轮没有进展且循环仍会继续。
		if (ret < 0)
			break;
		// 按本轮实际写入量推进源指针和偏移，剩余区间的末端保持不变。
		buf += ret;
		size -= ret;
		offset += ret;
		numwritten += ret;
	}

	// 只报告成功写入的字节数，首次写失败时这里返回零。
	return numwritten;
}

// 为文件系统统计分别累计目录项数和可打开镜像的逻辑容量。
static void rbdfs_statfs_image_cb(void *num, const char *image)
{
	int	fd;

	// 先计入文件数，即使随后打开失败也保留该项。
	((uint64_t *)num)[0]++;

	// 遍历回调仍持目录锁，打开及属性查询期间其他枚举需要等待。
	fd = open_rbd_image(image);
	// 只有取得槽位才把其记录的逻辑字节数加入总量。
	if (fd >= 0)
		((uint64_t *)num)[1] += rbdsize(fd);
}

// 用可见镜像合成文件系统统计，不查询存储池的实际剩余空间。
static int rbdfs_statfs(const char *path, struct statvfs *buf)
{
	uint64_t num[2];

	// 统计需要枚举和打开镜像，连接未就绪时拒绝请求。
	if (!gotrados)
		return -ENXIO;

	// 文件数从根目录这一项起算，容量从零字节开始。
	num[0] = 1;
	num[1] = 0;
	// 先持锁刷新，再释放锁供遍历函数自行获取。
	readdir_lock.lock();
	enumerate_images(&rbd_image_data);
	readdir_lock.unlock();
	// 回调共享同一对计数器，遍历结束后即可读取合计值。
	iter_images(num, rbdfs_statfs_image_cb);

// 统计容量以 4096 字节为一块。
#define	RBDFS_BSIZE	4096
	buf->f_bsize = RBDFS_BSIZE;
	buf->f_frsize = RBDFS_BSIZE;
	// 先合计字节再整除，不足一块的尾数舍去。
	buf->f_blocks = num[1] / RBDFS_BSIZE;
	// 可用块和空闲文件数均填零，不能据此判断池已满。
	buf->f_bfree = 0;
	buf->f_bavail = 0;
	// 包含根目录和全部通过筛选的镜像。
	buf->f_files = num[0];
	buf->f_ffree = 0;
	buf->f_favail = 0;
	buf->f_fsid = 0;
	buf->f_flag = 0;
	// 名称长度上限在这里取系统路径上限。
	buf->f_namemax = PATH_MAX;

	return 0;
}

// 将两种文件同步请求都转为对整个镜像的刷新。
static int rbdfs_fsync(const char *path, int datasync,
			 struct fuse_file_info *fi)
{
	// 未连接时无法对指定槽位执行刷新。
	if (!gotrados)
		return -ENXIO;
	// 同步等待 librbd 刷新，但忽略其返回值，即使刷新失败也向 FUSE 返回成功。
	rbd_flush(opentbl[fi->fh].image);
	return 0;
}

// 打开唯一目录时重建列表，供后续列目录和属性查询复用。
static int rbdfs_opendir(const char *path, struct fuse_file_info *fi)
{
	// only one directory, so global "in_opendir" flag should be fine
	// 在同一把锁内增加打开计数并刷新列表，与释放目录的递减互斥。
	readdir_lock.lock();
	in_opendir++;
	// 每次打开都会重新枚举，多个目录句柄共享最新列表。
	enumerate_images(&rbd_image_data);
	readdir_lock.unlock();
	return 0;
}

// 将本次目录读取的输出缓冲区和填充函数一起传给遍历回调。
struct rbdfs_readdir_info {
	// 由 FUSE 提供，生命周期覆盖本次同步遍历。
	void *buf;
	// 按当前 FUSE 接口向缓冲区添加目录项。
	fuse_fill_dir_t filler;
};

// 将一个可见镜像名交给本次目录读取的填充函数。
static void rbdfs_readdir_cb(void *_info, const char *name)
{
	struct rbdfs_readdir_info *info = (struct rbdfs_readdir_info*) _info;

        // 不附带属性或续读位置，填充函数的返回值也不会中断遍历。
        filler_compat(info->filler, info->buf, name, NULL, 0);
}

// 从头列出根目录的特殊项和当前镜像名，不按传入偏移续读。
static int rbdfs_readdir(const char *path, void *buf, fuse_fill_dir_t filler,
			 off_t offset, struct fuse_file_info *fi
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                         , enum fuse_readdir_flags
#endif
                         )
{
	// 栈上上下文只在下方同步遍历期间借给回调。
	struct rbdfs_readdir_info info = { buf, filler };

	// 连接未就绪时不向调用者填充目录项。
	if (!gotrados)
		return -ENXIO;
	if (!in_opendir)
		fprintf(stderr, "in readdir, but not inside opendir?\n");

	// 镜像都位于根目录下，不支持进入子目录。
	if (strcmp(path, "/") != 0)
		return -ENOENT;

	// 先提供当前目录和父目录，再按共享链表顺序填写镜像。
	filler_compat(filler, buf, ".", NULL, 0);
	filler_compat(filler, buf, "..", NULL, 0);
	// 持锁遍历已有列表，本次读取不主动重新枚举。
	iter_images(&info, rbdfs_readdir_cb);

	return 0;
}
// 释放目录只减少共享计数，保留列表供下次查找。
static int rbdfs_releasedir(const char *path, struct fuse_file_info *fi)
{
	// see opendir comments
	// 与打开目录使用同一把锁，最后一次递减后普通文件属性查询会尝试刷新。
	readdir_lock.lock();
	in_opendir--;
	readdir_lock.unlock();
	return 0;
}

// 在 FUSE 初始化阶段建立整个挂载实例共享的 RADOS 上下文。
void *
rbdfs_init(struct fuse_conn_info *conn
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
           , struct fuse_config *cfg
#endif
          )
{
	int ret;

	// init cannot fail, so if we fail here, gotrados remains at 0,
	// causing other operations to fail immediately with ENXIO

	// 接续主函数的派生前初始化并连接集群。
	ret = connect_to_cluster(&cluster);
	// 实际连接失败会以状态码 90 退出进程。
	if (ret < 0)
		exit(90);

	// 从解析结果借用池名、命名空间及可选的单镜像筛选条件。
	pool_name = rbd_options.pool_name;
	nspace_name = rbd_options.nspace_name;
	mount_image_name = rbd_options.image_name;
	// 先按池创建上下文，再在该上下文上选择命名空间。
	ret = rados_ioctx_create(cluster, pool_name, &ioctx);
	// 建立池上下文失败以状态码 91 退出，不再进入文件服务。
	if (ret < 0)
		exit(91);
#if FUSE_VERSION >= FUSE_MAKE_VERSION(2, 8) && FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
	conn->want |= FUSE_CAP_BIG_WRITES;
#endif
	// 后续列举和按名操作都使用这里选定的命名空间。
	rados_ioctx_set_namespace(ioctx, nspace_name);
	// 至此才允许检查该标志的文件回调访问集群。
	gotrados = 1;

	// init's return value shows up in fuse_context.private_data,
	// also to void (*destroy)(void *); useful?
	return NULL;
}

// 卸载时先关闭表中的镜像，再销毁池上下文和集群连接。
void
rbdfs_destroy(void *unused)
{
	// 初始化尚未完成时跳过共享资源清理。
	if (!gotrados)
		return;
	// 扫描全部槽位，空洞之后仍可能有其他打开的镜像。
	for (int i = 0; i < MAX_RBD_IMAGES; ++i) {
		// 仅关闭仍有句柄的项，已删除的镜像会跳过。
		if (opentbl[i].image) {
			// 关闭后清空句柄，此处未根据关闭结果重试。
			rbd_close(opentbl[i].image);
			opentbl[i].image = NULL;
		}
	}
	// 所有镜像关闭后再释放它们使用的池上下文。
	rados_ioctx_destroy(ioctx);
	// 最后断开挂载实例的集群连接。
	rados_shutdown(cluster);
}

// 为创建和改名检查去掉前导斜杠后的目标名称。
int
rbdfs_checkname(const char *checkname)
{
    // 排除快照分隔符和路径分隔符，限制为单层镜像名。
    const char *extra[] = {"@", "/"};
    std::string strCheckName(checkname);
    
    // 根路径去掉斜杠后为空，不能作为镜像名。
    if (strCheckName.empty())
        return -EINVAL;

    unsigned int sz = sizeof(extra) / sizeof(const char*);
    // 逐个查找禁用字符，任一位置出现即拒绝该名称。
    for (unsigned int i = 0; i < sz; i++)
    {
        std::string ex(extra[i]);
        if (std::string::npos != strCheckName.find(ex))
            return -EINVAL;
    }

    return 0;
}

// return -errno on error.  fi->fh is not set until open time

// 使用挂载实例当前的创建参数在所选命名空间中新建镜像。
int
rbdfs_create(const char *path, mode_t mode, struct fuse_file_info *fi)
{
         int r;
         // 将对象大小指数复制到局部变量，隔离创建接口对参数的回写。
         int order = imageorder;

         // 只校验去掉首个斜杠的名称，失败时原样返回校验错误。
         r = rbdfs_checkname(path+1);
         if (r != 0)
         {
            return r;  
         }

         // 传入逻辑字节数和特性掩码，直接返回创建结果，此处未填写文件句柄。
         r = rbd_create2(ioctx, path+1, imagesize, imagefeatures, &order);
         return r;
}

// 在同一池和命名空间内按名称重命名镜像。
int
rbdfs_rename(const char *path, const char *destname
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
             , unsigned int flags
#endif
            )
{
    int r;

    // 目标名须满足与新建镜像相同的限制。
    r = rbdfs_checkname(destname+1);
    // 目标非法时不提交改名操作。
    if (r != 0)
    {
      return r;
    }

    // 根目录本身没有对应的源镜像。
    if (strcmp(path, "/") == 0)
        return -EINVAL;

    // 直接转交两个裸名称，未同步改写打开表中的旧名称或处理额外标志。
    return rbd_rename(ioctx, path+1, destname+1);
}

// 时间更新请求直接成功，后续属性查询仍按查询时刻生成时间。
int
rbdfs_utimens(const char *path, const struct timespec tv[2]
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
              , struct fuse_file_info *fi
#endif
             )
{
	// called on create; not relevant
	return 0;
}

// 删除镜像前先关闭本挂载实例按名称找到的句柄。
int
rbdfs_unlink(const char *path)
{
	// 查表不触发新打开，未命中也会继续按名称删除。
	int fd = find_openrbd(path+1);
	// 命中时直接清理共享槽位，没有跟踪其他文件句柄的引用次数。
	if (fd != -1) {
		struct rbd_openimage *rbd = &opentbl[fd];
		// 不检查关闭结果就将槽位标记为可重新分配。
		rbd_close(rbd->image);
		rbd->image = 0;
		// 名称释放后指针未置空，后续按名称查表仍可能访问它。
		free(rbd->image_name);
		// 撤销属性有效标记，槽位内的旧大小仍保留。
		rbd->rbd_stat.valid = 0;
	}
	// 删除失败也不会恢复先前关闭的句柄，错误码直接交给 FUSE。
	return rbd_remove(ioctx, path+1);
}


// 将文件截断或扩展请求转换为镜像逻辑容量调整。
int
rbdfs_truncate(const char *path, off_t size
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
               , struct fuse_file_info *fi
#endif
              )
{
	int fd;
	int r;
	struct rbd_openimage *rbd;

	// 使用已有目录列表按路径打开，列表未命中或打开失败均报文件不存在。
	if ((fd = open_rbd_image(path+1)) < 0)
		return -ENOENT;

	rbd = &opentbl[fd];
	fprintf(stderr, "truncate %s to %" PRIdMAX " (0x%" PRIxMAX ")\n",
          path, size, size);
	// 目标大小以字节为单位，既可缩小也可扩大镜像。
	r = rbd_resize(rbd->image, size);
	// 调整失败时保留槽位中先前记录的属性。
	if (r < 0)
		return r;

	// 容量改变后重新读取属性，使后续写入能按新的末端判断是否扩容。
	r = rbd_stat(rbd->image, &(rbd->rbd_stat.rbd_info),
		 sizeof(rbd_image_info_t));
	// 属性查询失败会返回错误，但不会撤销已完成的大小变更。
	if (r < 0)
		return r;
	return 0;
}

/**
 * set an xattr on path, with name/value, length size.
 * Presumably flags are from Linux, as in XATTR_CREATE or 
 * XATTR_REPLACE (both "set", but fail if exist vs fail if not exist.
 *
 * We accept xattrs only on the root node.
 *
 * All values converted with strtoull, so can be expressed in any base
 */

// 将扩展属性名映射到挂载进程内的镜像创建参数。
struct rbdfuse_attr {
	// 名称为空指针表示映射表结束。
	char *attrname;
	// 指向创建操作读取的全局数值，修改它不会调整现有镜像。
	uint64_t *attrvalp;
} attrs[] = {
    // 分别暴露容量字节数、对象大小指数和特性掩码。
    { (char*) "user.rbdfuse.imagesize", &imagesize },
    { (char*) "user.rbdfuse.imageorder", &imageorder },
    { (char*) "user.rbdfuse.imagefeatures", &imagefeatures },
    { NULL, NULL }
};

// 通过根目录扩展属性修改后续创建镜像使用的默认值。
int
rbdfs_setxattr(const char *path, const char *name, const char *value,
	       size_t size,
	       int flags
#if defined(DARWIN)
	       ,uint32_t pos
#endif
    )
{
	struct rbdfuse_attr *ap;
	// 普通镜像文件不接受这组参数的写入。
	if (strcmp(path, "/") != 0)
		return -EINVAL;

	// 按名称逐项查找，遇到空名称即停止。
	for (ap = attrs; ap->attrname != NULL; ap++) {
		// 只更新命中的参数，未区分仅创建和仅替换标志。
		if (strcmp(name, ap->attrname) == 0) {
			// 按前缀自动识别进制，转换时未用传入长度限定读取范围或校验结果。
			*ap->attrvalp = strtoull(value, NULL, 0);
			fprintf(stderr, "rbd-fuse: %s set to 0x%" PRIx64 "\n",
				ap->attrname, *ap->attrvalp);
			return 0;
		}
	}
	// 表中没有对应的创建参数时拒绝写入。
	return -EINVAL;
}

// 按名称读取全局创建参数，返回其十进制文本长度。
int
rbdfs_getxattr(const char *path, const char *name, char *value,
		 size_t size
#if defined(DARWIN)
	       ,uint32_t position
#endif
  )
{
	struct rbdfuse_attr *ap;
	char buf[128];
	// allow gets on other files; ls likes to ask for things like
	// security.*

	// 此处不限制路径，查询任意文件都使用同一张参数表。
	for (ap = attrs; ap->attrname != NULL; ap++) {
		if (strcmp(name, ap->attrname) == 0) {
			// 将数值转换为十进制，读取结果不保留设置时的进制。
			sprintf(buf, "%" PRIu64, *ap->attrvalp);
			// 长度检查未计结尾空字符，容量刚好等于文本长度时复制会多写一字节。
			if (value != NULL && size >= strlen(buf))
				strcpy(value, buf);
			fprintf(stderr, "rbd-fuse: get %s\n", ap->attrname);
			// 即使未提供缓冲区或空间不足，也返回不含结尾空字符的长度。
			return (strlen(buf));
		}
	}
	// 未知属性按零长度返回。
	return 0;
}

// 列出根目录支持的创建参数名称，允许先查询所需空间。
int
rbdfs_listxattr(const char *path, char *list, size_t len)
{
	struct rbdfuse_attr *ap;
	size_t required_len = 0;

	// 仅根目录支持枚举这组属性名。
	if (strcmp(path, "/") != 0)
		return -EINVAL;

	// 每个名称都需要独立的结尾空字符，计入总字节数。
	for (ap = attrs; ap->attrname != NULL; ap++)
		required_len += strlen(ap->attrname) + 1;
	// 只有空间足够时才写入完整列表，否则只返回所需长度。
	if (len >= required_len) {
		for (ap = attrs; ap->attrname != NULL; ap++) {
			sprintf(list, "%s", ap->attrname);
			// 跳过刚写入的结尾空字符，使各名称连续排列。
			list += strlen(ap->attrname) + 1;
		}
	}
	return required_len;
}

// FUSE 按此表将文件、目录和挂载生命周期操作分发到本模块。
const static struct fuse_operations rbdfs_oper = {
  getattr:    rbdfs_getattr,
  readlink:   0,
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  getdir:     0,
#endif
  mknod:      0,
  mkdir:      0,
  // 删除和改名直接操作池中的镜像名称。
  unlink:     rbdfs_unlink,
  rmdir:      0,
  symlink:    0,
  rename:     rbdfs_rename,
  link:       0,
  chmod:      0,
  chown:      0,
  // 截断通过调整镜像容量实现。
  truncate:   rbdfs_truncate,
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  utime:      0,
#endif
  // 打开回调写入的槽位号由读写回调直接使用。
  open:	      rbdfs_open,
  read:	      rbdfs_read,
  write:      rbdfs_write,
  statfs:     rbdfs_statfs,
  // 未注册逐文件刷新和释放回调，显式同步由下方的 fsync 承接。
  flush:      0,
  release:    0,
  fsync:      rbdfs_fsync,
  // 扩展属性接口读写挂载级创建参数。
  setxattr:   rbdfs_setxattr,
  getxattr:   rbdfs_getxattr,
  listxattr:  rbdfs_listxattr,
  removexattr: 0,
  // 目录打开与释放维护计数，读取遍历共享列表。
  opendir:    rbdfs_opendir,
  readdir:    rbdfs_readdir,
  releasedir: rbdfs_releasedir,
  fsyncdir:   0,
  // 初始化和销毁分别负责建立和拆除共享连接。
  init:	      rbdfs_init,
  destroy:    rbdfs_destroy,
  access:     0,
  // 创建回调只建镜像，打开表的填充另由打开路径负责。
  create:     rbdfs_create,
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  ftruncate:  0,
  fgetattr:   0,
#endif
  lock:       0,
  utimens:    rbdfs_utimens,
  /* skip unimplemented */
};

} /* extern "C" */

// 区分交给选项回调的键和各挂载参数的长短形式。
enum {
	KEY_HELP,
	KEY_VERSION,
	KEY_RADOS_POOLNAME,
	KEY_RADOS_POOLNAME_LONG,
	KEY_RADOS_NSPACENAME,
	KEY_RADOS_NSPACENAME_LONG,
	KEY_RBD_IMAGENAME,
	KEY_RBD_IMAGENAME_LONG
};

// 通过字段偏移把存储池、命名空间和镜像筛选条件写入挂载选项。
static struct fuse_opt rbdfs_opts[] = {
	FUSE_OPT_KEY("-h", KEY_HELP),
	FUSE_OPT_KEY("--help", KEY_HELP),
	FUSE_OPT_KEY("-V", KEY_VERSION),
	FUSE_OPT_KEY("--version", KEY_VERSION),
	// 两种池名写法都定位到同一字段。
	{"-p %s", offsetof(struct rbd_options, pool_name), KEY_RADOS_POOLNAME},
	{"--poolname=%s", offsetof(struct rbd_options, pool_name),
	 KEY_RADOS_POOLNAME_LONG},
	// 命名空间独立于池名，初始化时在池上下文上设置。
	{"-s %s", offsetof(struct rbd_options, nspace_name), KEY_RADOS_NSPACENAME},
	{"--namespace=%s", offsetof(struct rbd_options, nspace_name),
	 KEY_RADOS_NSPACENAME_LONG},
	// 镜像名仅用于缩小目录列表的可见范围。
	{"-r %s", offsetof(struct rbd_options, image_name), KEY_RBD_IMAGENAME},
	{"--image=%s", offsetof(struct rbd_options, image_name),
	KEY_RBD_IMAGENAME_LONG},
	FUSE_OPT_END
};

static void usage(const char *progname)
{
	fprintf(stderr,
"Usage: %s mountpoint [options]\n"
"\n"
"General options:\n"
"    -h   --help            print help\n"
"    -V   --version         print version\n"
"    -c   --conf            ceph configuration file [/etc/ceph/ceph.conf]\n"
"    -p   --poolname        rados pool name [rbd]\n"
"    -s   --namespace       rados namespace name []\n"
"    -r   --image           RBD image name\n"
"\n", progname);
}

// 按 FUSE 传入的选项键决定是否消费参数或继续转交。
static int rbdfs_opt_proc(void *data, const char *arg, int key,
			    struct fuse_args *outargs)
{
	if (key == KEY_HELP) {
		usage(outargs->argv[0]);
		fuse_opt_add_arg(outargs, "-ho");
		fuse_main(outargs->argc, outargs->argv, &rbdfs_oper, NULL);
		exit(1);
	}

	if (key == KEY_VERSION) {
		fuse_opt_add_arg(outargs, "--version");
		fuse_main(outargs->argc, outargs->argv, &rbdfs_oper, NULL);
		exit(0);
	}

	// 若回调收到短池名键，则用选项前缀后的内容替换池名。
	if (key == KEY_RADOS_POOLNAME) {
		// 替换前尝试释放已有值，此分支假定旧指针可释放。
		if (rbd_options.pool_name != NULL) {
			free(rbd_options.pool_name);
			rbd_options.pool_name = NULL;
		}
		// 复制去掉两个前缀字符后的文本并从输出参数中移除此项。
		rbd_options.pool_name = strdup(arg+2);
		return 0;
	}

	// 收到短命名空间键时替换挂载所用的命名空间。
	if (key == KEY_RADOS_NSPACENAME) {
		// 非空旧值在保存新副本前释放。
		if (rbd_options.nspace_name != NULL) {
			free(rbd_options.nspace_name);
			rbd_options.nspace_name = NULL;
		}
		// 取短选项后的文本作为命名空间，并标记该选项已消费。
		rbd_options.nspace_name = strdup(arg+2);
		return 0;
	}

	// 收到短镜像键时更新枚举所用的名称筛选条件。
	if (key == KEY_RBD_IMAGENAME) {
		// 已有筛选值时先释放旧名称。
		if (rbd_options.image_name!= NULL) {
			free(rbd_options.image_name);
			rbd_options.image_name = NULL;
		}
		// 保留名称副本供后续枚举使用，参数本身不再转交。
		rbd_options.image_name = strdup(arg+2);
		return 0;
	}

	// 其余参数保留在 FUSE 输出参数列表中。
	return 1;
}

void
simple_err(const char *msg, int err)
{
	fprintf(stderr, "%s: %s\n", msg, strerror(-err));
	return;
}

// 在 FUSE 初始化回调内完成 Ceph 初始化并交付集群连接。
int
connect_to_cluster(rados_t *pcluster)
{
	int r;
	// 与主函数的派生前准备配对，在此阶段启动公共运行环境。
	global_init_postfork_start(g_ceph_context);
	common_init_finish(g_ceph_context);
	global_init_postfork_finish(g_ceph_context);

	// 复用已解析配置的 Ceph 上下文创建集群句柄。
	r = rados_create_with_context(pcluster, g_ceph_context);
	// 创建失败时没有可供连接的句柄，直接上报错误。
	if (r < 0) {
		simple_err("Could not create cluster handle", r);
		return r;
	}

	// 句柄创建成功后才尝试与集群建立连接。
	r = rados_connect(*pcluster);
	// 连接失败时需先释放已经创建的句柄，再返回原错误。
	if (r < 0) {
		simple_err("Error connecting to cluster", r);
		rados_shutdown(*pcluster);
		return r;
	}

	return 0;
}

// 用负值区分未出现的选项与有效的原始参数下标。
#define OPT_NOT_FOUND -1

// 先解析 Ceph 参数，再把挂载选项和文件操作表交给 FUSE。
int main(int argc, const char *argv[])
{
	// 首次枚举从空链表和零容量数组开始。
	memset(&rbd_image_data, 0, sizeof(rbd_image_data));

	// librados will filter out -r/-f/-d options from command-line
	std::map<std::string, int> filter_options = {
		{"-r", OPT_NOT_FOUND},
		{"-f", OPT_NOT_FOUND},
		{"-d", OPT_NOT_FOUND}};

	// 需要恢复的三个短选项中只有镜像筛选还要带上后一个参数。
	std::set<std::string> require_arg_options = {"-r"};

	std::vector<const char*> arg_vector;
	// 保留原参数顺序，并记录可能被 Ceph 解析器消费的选项位置。
	for (auto idx = 0; idx < argc; ++idx) {
		auto it = filter_options.find(argv[idx]);
		// 同一短选项重复出现时只记录最后一次的位置。
		if (it != filter_options.end()) {
			it->second = idx;
		}
		arg_vector.push_back(argv[idx]);
	}

	// 以客户端身份解析 Ceph 配置，供挂载后的连接初始化复用。
	auto cct = global_init(NULL, arg_vector, CEPH_ENTITY_TYPE_CLIENT,
			       CODE_ENVIRONMENT_DAEMON,
			       CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);
	// 禁用 PID 文件，并为后续派生前后初始化设置守护进程模式。
	g_ceph_context->_conf.set_val_or_die("pid_file", "");
	g_ceph_context->_conf.set_val_or_die("daemonize", "true");

	// 派生前准备失败时退出，避免进入 FUSE 请求循环。
	if (global_init_prefork(g_ceph_context) < 0) {
		fprintf(stderr, "Failed to initialize librados\n");
		exit(1);
	}

	// 按记录逐项补回出现过的短选项，未出现的保持缺省。
	for (auto& it : filter_options) {
		if (it.second != OPT_NOT_FOUND) {
			arg_vector.push_back(it.first.c_str());
			// 只有需要取值且原参数仍有下一项时才一起补回。
			if (require_arg_options.count(it.first) &&
			    it.second + 1 < argc) {
				arg_vector.push_back(argv[it.second + 1]);
			}
		}
	}

	// 使用整理后的参数向量构造 FUSE 解析入口。
	struct fuse_args args = FUSE_ARGS_INIT((int)arg_vector.size(),
					       (char**)&arg_vector.front());
	// 解析挂载参数并保留其余 FUSE 参数，失败时不启动文件系统。
	if (fuse_opt_parse(&args, &rbd_options, rbdfs_opts,
			   rbdfs_opt_proc) == -1) {
		exit(1);
	}

	// 将操作表交给 FUSE，后续由初始化回调连接集群并服务文件请求。
	return fuse_main(args.argc, args.argv, &rbdfs_oper, NULL);
}
