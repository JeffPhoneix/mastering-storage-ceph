/*
 * Permission is hereby granted, free of charge, to any person obtaining a
 * copy of this software and associated documentation files (the "Software"),
 * to deal in the Software without restriction, including without limitation
 * the rights to use, copy, modify, merge, publish, distribute, sublicense,
 * and/or sell copies of the Software, and to permit persons to whom the
 * Software is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
 * DEALINGS IN THE SOFTWARE.
 */
#include <sys/types.h>
#include <sys/stat.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
#include <fcntl.h>
#include <sys/un.h>
#include <jni.h>

#include "ScopedLocalRef.h"
#include "JniConstants.h"

#include "include/ceph_fs.h" // for CEPH_XATTR_*
#include "include/cephfs/libcephfs.h"
#include "common/dout.h"

#define dout_subsys ceph_subsys_javaclient

#include "com_ceph_fs_CephMount.h"

// JNI 查类使用斜杠分隔包名，结果类型和异常类型须与 Java 包路径一致。
#define CEPH_STAT_CP "com/ceph/fs/CephStat"
#define CEPH_STAT_VFS_CP "com/ceph/fs/CephStatVFS"
#define CEPH_FILE_EXTENT_CP "com/ceph/fs/CephFileExtent"
#define CEPH_MOUNT_CP "com/ceph/fs/CephMount"
#define CEPH_NOTMOUNTED_CP "com/ceph/fs/CephNotMountedException"
#define CEPH_FILEEXISTS_CP "com/ceph/fs/CephFileAlreadyExistsException"
#define CEPH_ALREADYMOUNTED_CP "com/ceph/fs/CephAlreadyMountedException"
#define CEPH_NOTDIR_CP "com/ceph/fs/CephNotDirectoryException"

/*
 * Flags to open(). must be synchronized with CephMount.java
 *
 * There are two versions of flags: the version in Java and the version in the
 * target library (e.g. libc or libcephfs). We control the Java values and map
 * to the target value with fixup_* functions below. This is much faster than
 * keeping the values in Java and making a cross-JNI up-call to retrieve them,
 * and makes it easy to keep any platform specific value changes in this file.
 */
// 这些位由 CephMount 定义，不能直接作为系统的打开标志传递。
#define JAVA_O_RDONLY    1
#define JAVA_O_RDWR      2
#define JAVA_O_APPEND    4
#define JAVA_O_CREAT     8
#define JAVA_O_TRUNC     16
#define JAVA_O_EXCL      32
#define JAVA_O_WRONLY    64
#define JAVA_O_DIRECTORY 128

/*
 * Whence flags for seek(). sync with CephMount.java if changed.
 *
 * Mapping of SEEK_* done in seek function.
 */
// 定位基准三选一，调用时按枚举值转换。
#define JAVA_SEEK_SET 1
#define JAVA_SEEK_CUR 2
#define JAVA_SEEK_END 3

/*
 * File attribute flags. sync with CephMount.java if changed.
 */
// 掩码只选择要修改的字段，实际值来自同一次调用传入的 CephStat。
#define JAVA_SETATTR_MODE  1
#define JAVA_SETATTR_UID   2
#define JAVA_SETATTR_GID   4
#define JAVA_SETATTR_MTIME 8
#define JAVA_SETATTR_ATIME 16

/*
 * Setxattr flags. sync with CephMount.java if changed.
 */
// 值 3 代表不限制创建或替换，不能拆成两个同时生效的标志。
#define JAVA_XATTR_CREATE   1
#define JAVA_XATTR_REPLACE  2
#define JAVA_XATTR_NONE     3

/*
 * flock flags. sync with CephMount.java if changed.
 */
// 非阻塞位可与文件锁操作组合，映射后还要检查未知位。
#define JAVA_LOCK_SH 1
#define JAVA_LOCK_EX 2
#define JAVA_LOCK_NB 4
#define JAVA_LOCK_UN 8

using namespace std;

/* Map JAVA_O_* open flags to values in libc */
// 从空掩码逐位合并系统标志，未列出的 Java 位会被忽略。
static inline int fixup_open_flags(jint jflags)
{
	int ret = 0;

// 只有输入包含对应 Java 位才合入平台常量，这里不检查访问模式互斥性。
#define FIXUP_OPEN_FLAG(name) \
	if (jflags & JAVA_##name) \
		ret |= name;

	// 即使平台的只读常量为零，Java 端仍用独立的非零位表示只读。
	FIXUP_OPEN_FLAG(O_RDONLY)
	FIXUP_OPEN_FLAG(O_RDWR)
	// 追加、创建、截断和排他创建分别保留，具体组合交由客户端解释。
	FIXUP_OPEN_FLAG(O_APPEND)
	FIXUP_OPEN_FLAG(O_CREAT)
	FIXUP_OPEN_FLAG(O_TRUNC)
	FIXUP_OPEN_FLAG(O_EXCL)
	// 只写模式和要求目标为目录的限制也按平台取值传递。
	FIXUP_OPEN_FLAG(O_WRONLY)
	FIXUP_OPEN_FLAG(O_DIRECTORY)

#undef FIXUP_OPEN_FLAG

	return ret;
}

/* Map JAVA_SETATTR_* to values in ceph lib */
// 将 Java 更新意图转换为 ceph_setattrx 识别的字段集合。
static inline int fixup_attr_mask(jint jmask)
{
	int mask = 0;

// 只映射显式选中的位，字段值为零也可以请求修改。
#define FIXUP_ATTR_MASK(name) \
	if (jmask & JAVA_##name) \
		mask |= CEPH_##name;

	// 模式和属主、属组分别可选，未选中的字段不会因结构体清零而被要求改写。
	FIXUP_ATTR_MASK(SETATTR_MODE)
	FIXUP_ATTR_MASK(SETATTR_UID)
	FIXUP_ATTR_MASK(SETATTR_GID)
	// 修改时间和访问时间各有独立开关，文件长度另走截断接口。
	FIXUP_ATTR_MASK(SETATTR_MTIME)
	FIXUP_ATTR_MASK(SETATTR_ATIME)

#undef FIXUP_ATTR_MASK

	return mask;
}

/* Cached field IDs for com.ceph.fs.CephStat */
// 模式字段同时承载文件类型和权限位。
static jfieldID cephstat_mode_fid;
// 属主编号用于查询回填和按掩码更新。
static jfieldID cephstat_uid_fid;
// 属组编号独立于属主编号。
static jfieldID cephstat_gid_fid;
// 文件逻辑长度以字节返回。
static jfieldID cephstat_size_fid;
// 保存建议的输入输出块大小，单位为字节。
static jfieldID cephstat_blksize_fid;
// 保存占用块数，不与文件字节长度混用。
static jfieldID cephstat_blocks_fid;
// 访问时间在 Java 端以毫秒表示。
static jfieldID cephstat_a_time_fid;
// 修改时间也按毫秒读写。
static jfieldID cephstat_m_time_fid;
// 仅普通文件的类型判断为真。
static jfieldID cephstat_is_file_fid;
// 目录标记从同一份模式位推导。
static jfieldID cephstat_is_directory_fid;
// 查询链接本身时才可据其模式识别符号链接。
static jfieldID cephstat_is_symlink_fid;

/* Cached field IDs for com.ceph.fs.CephStatVFS */
// 文件系统块大小以字节回填。
static jfieldID cephstatvfs_bsize_fid;
// 容量计数采用的基本块大小，单位为字节。
static jfieldID cephstatvfs_frsize_fid;
// 文件系统总块数，换算容量时需结合基本块大小。
static jfieldID cephstatvfs_blocks_fid;
// 可供普通用户使用的块数取自 f_bavail。
static jfieldID cephstatvfs_bavail_fid;
// 保留文件系统报告的文件节点计数。
static jfieldID cephstatvfs_files_fid;
// 文件系统标识与挂载对象的本地地址分别保存。
static jfieldID cephstatvfs_fsid_fid;
// 单个文件名的长度上限，区别于完整路径长度。
static jfieldID cephstatvfs_namemax_fid;

/* Cached field IDs for com.ceph.fs.CephMount */
// 创建成功后通过该字段把挂载指针保存到对应的 Java 实例。
static jfieldID cephmount_instance_ptr_fid;

/* Cached field IDs for com.ceph.fs.CephFileExtent */
// 后续查询要实例化区间对象，故跨调用保留类的全局引用。
static jclass cephfileextent_cls;
// 构造器依次接收文件偏移、区间长度和 OSD 编号数组。
static jmethodID cephfileextent_ctor_fid;

/*
 * Exception throwing helper. Adapted from Apache Hadoop header
 * org_apache_hadoop.h by adding the do {} while (0) construct.
 */
// 查到异常类后挂起 Java 异常并删除局部引用，宏本身不会跳出调用函数。
#define THROW(env, exception_name, message) \
	do { \
		jclass ecls = env->FindClass(exception_name); \
		if (ecls) { \
			int ret = env->ThrowNew(ecls, message); \
			if (ret < 0) { \
				printf("(CephFS) Fatal Error\n"); \
			} \
			env->DeleteLocalRef(ecls); \
		} \
	} while (0)


// 必填引用缺失时向 Java 指出空参数。
static void cephThrowNullArg(JNIEnv *env, const char *msg)
{
	THROW(env, "java/lang/NullPointerException", msg);
}

// 本地缓冲区分配失败时通知 Java 内存不足。
static void cephThrowOutOfMemory(JNIEnv *env, const char *msg)
{
	THROW(env, "java/lang/OutOfMemoryError", msg);
}

// 用于报告无法取得 JNI 数据等内部错误。
static void cephThrowInternal(JNIEnv *env, const char *msg)
{
	THROW(env, "java/lang/InternalError", msg);
}

// 数组读写长度为负或超过容量时报告越界。
static void cephThrowIndexBounds(JNIEnv *env, const char *msg)
{
	THROW(env, "java/lang/IndexOutOfBoundsException", msg);
}

// 枚举或标志无法映射时拒绝参数。
static void cephThrowIllegalArg(JNIEnv *env, const char *msg)
{
	THROW(env, "java/lang/IllegalArgumentException", msg);
}

// 将路径不存在映射到 Java 标准文件异常。
static void cephThrowFNF(JNIEnv *env, const char *msg)
{
	THROW(env, "java/io/FileNotFoundException", msg);
}

// 目标重名时让调用者能够单独捕获创建冲突。
static void cephThrowFileExists(JNIEnv *env, const char *msg)
{
	THROW(env, CEPH_FILEEXISTS_CP, msg);
}

// 路径需要目录却遇到其他类型时保留专用异常。
static void cephThrowNotDir(JNIEnv *env, const char *msg)
{
	THROW(env, CEPH_NOTDIR_CP, msg);
}

// 按 libcephfs 返回的负错误码选择异常，调用者仍须完成本地清理。
static void handle_error(JNIEnv *env, int rc)
{
	switch (rc) {
		// 缺失、已存在和非目录各自抛出后立即返回，避免再抛通用异常。
		case -ENOENT:
			cephThrowFNF(env, "");
			return;
		case -EEXIST:
			cephThrowFileExists(env, "");
			return;
		case -ENOTDIR:
			cephThrowNotDir(env, "");
			return;
		default:
			break;
	}

	// 其他错误先还原为正的 errno 再生成异常消息。
	THROW(env, "java/io/IOException", strerror(-rc));
}

// 必填引用为空时挂起异常并按当前 JNI 返回类型给出占位值。
#define CHECK_ARG_NULL(v, m, r) do { \
	if (!(v)) { \
		cephThrowNullArg(env, (m)); \
		return (r); \
	} } while (0)

// 条件为真表示越界，检查应在取得数组元素之前完成。
#define CHECK_ARG_BOUNDS(c, m, r) do { \
	if ((c)) { \
		cephThrowIndexBounds(env, (m)); \
		return (r); \
	} } while (0)

// 未挂载时挂起专用异常并返回，这次状态检查本身不锁定挂载生命周期。
#define CHECK_MOUNTED(_c, _r) do { \
	if (!ceph_is_mounted((_c))) { \
		THROW(env, CEPH_NOTMOUNTED_CP, "not mounted"); \
		return (_r); \
	} } while (0)

/*
 * Cast a jlong to ceph_mount_info. Each JNI function is expected to pass in
 * the class instance variable instance_ptr. Passing a parameter is faster
 * than reaching back into Java via an upcall to retrieve this pointer.
 */
// 还原 Java 保存的本地指针，转换不增加引用计数，也不检验指针是否过期。
static inline struct ceph_mount_info *get_ceph_mount(jlong j_mntp)
{
	return (struct ceph_mount_info *)j_mntp;
}

/*
 * Setup cached field IDs
 */
// 在本地库初始化时解析结果字段和构造器，后续请求直接使用缓存的标识。
static void setup_field_ids(JNIEnv *env, jclass clz)
{
	jclass cephstat_cls;
	jclass cephstatvfs_cls;
	jclass tmp_cephfileextent_cls;

/*
 * Get a fieldID from a class with a specific type
 *
 * clz: jclass
 * field: field in clz
 * type: integer, long, etc..
 *
 * This macro assumes some naming convention that is used
 * only in this file:
 *
 *   GETFID(cephstat, mode, I) gets translated into
 *     cephstat_mode_fid = env->GetFieldID(cephstat_cls, "mode", "I");
 */
// 字段名或类型不符时立即退出初始化，让虚拟机的查找异常向上传播。
#define GETFID(clz, field, type) do { \
	clz ## _ ## field ## _fid = env->GetFieldID(clz ## _cls, #field, #type); \
	if ( ! clz ## _ ## field ## _fid ) \
		return; \
	} while (0)

	/* Cache CephStat fields */

	// 先解析属性容器，查类失败时不能继续以空类引用取字段。
	cephstat_cls = env->FindClass(CEPH_STAT_CP);
	if (!cephstat_cls)
		return;

	// 模式与身份编号使用整数，长度、块信息和毫秒时间使用长整数。
	GETFID(cephstat, mode, I);
	GETFID(cephstat, uid, I);
	GETFID(cephstat, gid, I);
	GETFID(cephstat, size, J);
	GETFID(cephstat, blksize, J);
	GETFID(cephstat, blocks, J);
	GETFID(cephstat, a_time, J);
	GETFID(cephstat, m_time, J);
	// 三个类型判断均写入布尔字段，签名须与 Java 声明一致。
	GETFID(cephstat, is_file, Z);
	GETFID(cephstat, is_directory, Z);
	GETFID(cephstat, is_symlink, Z);

	/* Cache CephStatVFS fields */

	// 文件系统统计有独立的结果类型，查找失败会中断后续缓存建立。
	cephstatvfs_cls = env->FindClass(CEPH_STAT_VFS_CP);
	if (!cephstatvfs_cls)
		return;

	// 统计字段统一按 Java long 访问，避免把块计数按 int 写入。
	GETFID(cephstatvfs, bsize, J);
	GETFID(cephstatvfs, frsize, J);
	GETFID(cephstatvfs, blocks, J);
	GETFID(cephstatvfs, bavail, J);
	GETFID(cephstatvfs, files, J);
	GETFID(cephstatvfs, fsid, J);
	GETFID(cephstatvfs, namemax, J);

	/* Cache CephFileExtent fields */

	// 单独取得区间类，查找失败时不再解析构造器。
	tmp_cephfileextent_cls = env->FindClass(CEPH_FILE_EXTENT_CP);
	if (!tmp_cephfileextent_cls)
		return;

	// 先提升为全局引用再删除临时句柄，这里没有单独检查提升是否成功。
	cephfileextent_cls = (jclass)env->NewGlobalRef(tmp_cephfileextent_cls);
	env->DeleteLocalRef(tmp_cephfileextent_cls);

	// 描述符要求两个 long 和一个 int 数组，查不到构造器就停止初始化。
	cephfileextent_ctor_fid = env->GetMethodID(cephfileextent_cls, "<init>", "(JJ[I)V");
	if (!cephfileextent_ctor_fid)
		return;

  // 为后续 OSD 地址转换准备网络类的全局引用。
  JniConstants::init(env);

#undef GETFID

	// 最后在传入的 CephMount 类上定位保存本地指针的 long 字段。
	cephmount_instance_ptr_fid = env->GetFieldID(clz, "instance_ptr", "J");
}


/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_initialize
 * Signature: ()V
 */
// CephNativeLoader 加载本地库后调用此入口，早于挂载实例的创建。
JNIEXPORT void JNICALL Java_com_ceph_fs_CephMount_native_1initialize
	(JNIEnv *env, jclass clz)
{
	setup_field_ids(env, clz);
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_create
 * Signature: (Lcom/ceph/fs/CephMount;Ljava/lang/String;)I
 */
// 创建未挂载的上下文，成功后才将指针交给 Java 实例。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1create
	(JNIEnv *env, jclass clz, jobject j_cephmount, jstring j_id)
{
	struct ceph_mount_info *cmount;
	const char *c_id = NULL;
	int ret;

	// 必须有接收指针的实例，客户端标识则可以省略。
	CHECK_ARG_NULL(j_cephmount, "@mount is null", -1);

	// 未指定身份时向 ceph_create 传空指针以使用默认身份。
	if (j_id) {
		c_id = env->GetStringUTFChars(j_id, NULL);
		// 身份字符串转换失败时还没有创建需要销毁的挂载对象。
		if (!c_id) {
			cephThrowInternal(env, "Failed to pin memory");
			return -1;
		}
	}

	// 创建配置和挂载上下文，实际连接文件系统留给 mount。
	ret = ceph_create(&cmount, c_id);

	// 仅归还本次借用的标识字符，创建失败也走这一步。
	if (c_id)
		env->ReleaseStringUTFChars(j_id, c_id);

	// 创建失败时抛出运行时异常，构造函数不会设置 initialized。
	if (ret) {
		THROW(env, "java/lang/RuntimeException", "failed to create Ceph mount object");
		return ret;
	}

	// 后续调用从 Java 传回此地址，避免每次重新查找实例字段。
	env->SetLongField(j_cephmount, cephmount_instance_ptr_fid, (long)cmount);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_mount
 * Signature: (JLjava/lang/String;)I
 */
// Java 持实例写锁执行挂载，与同一实例的卸载和持读锁的文件操作互斥。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1mount
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_root)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_root = NULL;
	int ret;

	/*
	 * Toss a message up if we are already mounted.
	 */
	// 已挂载时保留原挂载，直接报告重复挂载。
	if (ceph_is_mounted(cmount)) {
		THROW(env, CEPH_ALREADYMOUNTED_CP, "");
		return -1;
	}

	// 空根路径使用默认根，显式路径需要在挂载调用期间保持可用。
	if (j_root) {
		c_root = env->GetStringUTFChars(j_root, NULL);
		// 根路径无法转换时尚未改变挂载状态。
		if (!c_root) {
			cephThrowInternal(env, "Failed to pin memory");
			return -1;
		}
	}

	ldout(cct, 10) << "jni: ceph_mount: " << (c_root ? c_root : "<NULL>") << dendl;

	// 将指定子树作为挂载根，等待底层挂载操作返回。
	ret = ceph_mount(cmount, c_root);

	ldout(cct, 10) << "jni: ceph_mount: exit ret " << ret << dendl;

	// 先归还可选路径，再把挂载失败原因交给 Java。
	if (c_root)
		env->ReleaseStringUTFChars(j_root, c_root);

	// 非零状态经统一映射抛出，当前入口不自动重挂。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_unmount
 * Signature: (J)I
 */
// 在 Java 实例写锁内停用挂载，保留上下文供后续再次挂载。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1unmount
  (JNIEnv *env, jclass clz, jlong j_mntp)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	ldout(cct, 10) << "jni: ceph_unmount enter" << dendl;

	// 未挂载时直接报告状态错误，避免对同一挂载重复卸载。
	CHECK_MOUNTED(cmount, -1);

	// 底层完成卸载后仍由 Java 实例持有挂载指针。
	ret = ceph_unmount(cmount);

	ldout(cct, 10) << "jni: ceph_unmount exit ret " << ret << dendl;

	// 卸载失败向调用者传播，此处不接着销毁上下文。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_release
 * Signature: (J)I
 */
// Java 清理已初始化的实例时尝试释放本地上下文。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1release
  (JNIEnv *env, jclass clz, jlong j_mntp)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	ldout(cct, 10) << "jni: ceph_release called" << dendl;

	// 尚在挂载时底层返回 EISCONN，成功销毁后原指针不可再用。
	ret = ceph_release(cmount);

	// 释放失败仍走异常映射，Java 的 finalize 会捕获该异常。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_conf_set
 * Signature: (JLjava/lang/String;Ljava/lang/String;)I
 */
// 在挂载上下文中设置配置项，允许在实际挂载前调用。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1conf_1set
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_opt, jstring j_val)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_opt, *c_val;
	int ret;

	// 键和值都必须提供，先校验再借用任一字符串。
	CHECK_ARG_NULL(j_opt, "@option is null", -1);
	CHECK_ARG_NULL(j_val, "@value is null", -1);

	// 先转换键名，失败时无需归还配置值。
	c_opt = env->GetStringUTFChars(j_opt, NULL);
	if (!c_opt) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 值转换失败时必须归还已经取得的键名。
	c_val = env->GetStringUTFChars(j_val, NULL);
	if (!c_val) {
		env->ReleaseStringUTFChars(j_opt, c_opt);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: conf_set: opt " << c_opt << " val " << c_val << dendl;

	// 将键值对交给当前上下文解析，JNI 不自行解释选项类型。
	ret = ceph_conf_set(cmount, c_opt, c_val);

	ldout(cct, 10) << "jni: conf_set: exit ret " << ret << dendl;

	// 配置解析返回后同时归还键和值。
	env->ReleaseStringUTFChars(j_opt, c_opt);
	env->ReleaseStringUTFChars(j_val, c_val);

	// 无法设置的配置项通过异常报告。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_conf_get
 * Signature: (JLjava/lang/String;)Ljava/lang/String;
 */
// 读取可变长配置值，键不存在时允许返回空引用。
JNIEXPORT jstring JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1conf_1get
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_opt)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_opt;
	jstring value = NULL;
	int ret, buflen;
	char *buf;

	// 查询键不能为空，无需挂载即可读取上下文配置。
	CHECK_ARG_NULL(j_opt, "@option is null", NULL);

	// 转换失败直接返回，尚未分配结果缓冲区。
	c_opt = env->GetStringUTFChars(j_opt, NULL);
	if (!c_opt) {
		cephThrowInternal(env, "failed to pin memory");
		return NULL;
	}

	// 从 128 字节开始试读，分配失败也要归还键名。
	buflen = 128;
	buf = new (std::nothrow) char[buflen];
	if (!buf) {
		cephThrowOutOfMemory(env, "head allocation failed");
		goto out;
	}

	// 每轮清空缓冲区再读取同一个选项，避免沿用上轮字符。
	while (1) {
		memset(buf, 0, sizeof(char)*buflen);
		ldout(cct, 10) << "jni: conf_get: opt " << c_opt << " len " << buflen << dendl;
		// 仅在配置值装不下而返回 ENAMETOOLONG 时扩容，其他返回值结束试读。
		ret = ceph_conf_get(cmount, c_opt, buf, buflen);
		if (ret == -ENAMETOOLONG) {
			// 释放旧数组后以双倍字节数重试，分配失败走公共出口。
			buflen *= 2;
			delete [] buf;
			buf = new (std::nothrow) char[buflen];
			if (!buf) {
				cephThrowOutOfMemory(env, "head allocation failed");
				goto out;
			}
		} else
			break;
	}

	ldout(cct, 10) << "jni: conf_get: ret " << ret << dendl;

	// 成功时复制为 Java 字符串，缺项保留初始空值，其余错误抛异常。
	if (ret == 0)
		value = env->NewStringUTF(buf);
	else if (ret != -ENOENT)
		handle_error(env, ret);

	// 转换完成后结果不再依赖本地数组。
	delete [] buf;

out:
	// 所有取得键名的分支最终都在这里归还字符。
	env->ReleaseStringUTFChars(j_opt, c_opt);
	return value;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_conf_read_file
 * Signature: (JLjava/lang/String;)I
 */
// 从显式文件路径加载配置，供当前上下文后续挂载使用。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1conf_1read_1file
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// Java 入口要求路径引用非空，无法取得路径字符时不读配置。
	CHECK_ARG_NULL(j_path, "@path is null", -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: conf_read_file: path " << c_path << dendl;

	// 由 libcephfs 读取文件并把配置应用到对应挂载上下文。
	ret = ceph_conf_read_file(cmount, c_path);

	ldout(cct, 10) << "jni: conf_read_file: exit ret " << ret << dendl;

	// 文件读取失败也先归还路径，再映射错误。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 读取或解析错误直接交给调用方。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_statfs
 * Signature: (JLjava/lang/String;Lcom/ceph/fs/CephStatVFS;)I
 */
// 按挂载内的路径查询文件系统统计，成功后写入调用者提供的对象。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1statfs
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jobject j_cephstatvfs)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	struct statvfs st;
	int ret;

	// 路径和输出对象缺一不可，未挂载时也不能读取统计。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_cephstatvfs, "@stat is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 路径转换失败时直接退出，输出对象保持原值。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: statfs: path " << c_path << dendl;

	// 先把统计写入本地结构，避免查询失败时读取无效字段。
	ret = ceph_statfs(cmount, c_path, &st);

	ldout(cct, 10) << "jni: statfs: exit ret " << ret << dendl;

	// 查询结束即可释放路径，后续只访问统计副本。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 失败时先抛异常并返回，跳过整组字段写入。
	if (ret) {
		handle_error(env, ret);
		return ret;
	}

	// 同时传回块大小和基本块大小，供调用方解释容量单位。
	env->SetLongField(j_cephstatvfs, cephstatvfs_bsize_fid, st.f_bsize);
	env->SetLongField(j_cephstatvfs, cephstatvfs_frsize_fid, st.f_frsize);
	// 总块数与普通用户可用块数均保留原计数。
	env->SetLongField(j_cephstatvfs, cephstatvfs_blocks_fid, st.f_blocks);
	env->SetLongField(j_cephstatvfs, cephstatvfs_bavail_fid, st.f_bavail);
	// 文件节点计数、文件系统标识和文件名限制分别写回。
	env->SetLongField(j_cephstatvfs, cephstatvfs_files_fid, st.f_files);
	env->SetLongField(j_cephstatvfs, cephstatvfs_fsid_fid, st.f_fsid);
	env->SetLongField(j_cephstatvfs, cephstatvfs_namemax_fid, st.f_namemax);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_getcwd
 * Signature: (J)Ljava/lang/String;
 */
// 返回该挂载自己的工作目录，供 Java 解释相对路径。
JNIEXPORT jstring JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1getcwd
	(JNIEnv *env, jclass clz, jlong j_mntp)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_cwd;

	// 工作目录需要有效挂载，未挂载时返回空引用并挂起异常。
	CHECK_MOUNTED(cmount, NULL);

	ldout(cct, 10) << "jni: getcwd: enter" << dendl;

	// 获取挂载维护的目录字符串，此处把空指针当成内存不足。
	c_cwd = ceph_getcwd(cmount);
	if (!c_cwd) {
		cephThrowOutOfMemory(env, "ceph_getcwd");
		return NULL;
	}

	ldout(cct, 10) << "jni: getcwd: exit ret " << c_cwd << dendl;

	// 复制成 Java 字符串，调用者无需管理底层路径存储。
	return env->NewStringUTF(c_cwd);
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_chdir
 * Signature: (JLjava/lang/String;)I
 */
// 修改此挂载后续相对路径解析的起点。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1chdir
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 先验证目录路径与挂载状态，避免为无效请求借用字符。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 无法取得路径时不调用客户端改变目录。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: chdir: path " << c_path << dendl;

	// 由客户端解析路径并检查目标是否可作为工作目录。
	ret = ceph_chdir(cmount, c_path);

	ldout(cct, 10) << "jni: chdir: exit ret " << ret << dendl;

	// 切换结束后归还路径，失败信息由返回码携带。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 目标缺失和非目录等情况由统一入口区分。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_listdir
 * Signature: (JLjava/lang/String;)[Ljava/lang/String;
 */
// 分批读取目录名并过滤自身和父目录，最后一次性构造 Java 数组。
JNIEXPORT jobjectArray JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1listdir
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	struct ceph_dir_result *dirp;
	list<string>::iterator it;
	// 每批缓冲区都会重用，跨批次保留目录名副本。
	list<string> contents;
	const char *c_path;
	jobjectArray dirlist;
	string *ent;
	int ret, buflen, bufpos, i;
	jstring name;
	char *buf;

	// 目录路径必须有效且实例已挂载，错误以空引用配合异常返回。
	CHECK_ARG_NULL(j_path, "@path is null", NULL);
	CHECK_MOUNTED(cmount, NULL);

	// 取得的路径要保持到打开目录失败或最终关闭目录为止。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return NULL;
	}

	ldout(cct, 10) << "jni: listdir: opendir: path " << c_path << dendl;

	/* ret < 0 also includes -ENOTDIR which should return NULL */
	// 成功打开后由 dirp 保存跨批次的读取位置。
	ret = ceph_opendir(cmount, c_path, &dirp);
	// 打开失败只需归还路径，非目录也会由 handle_error 挂起异常。
	if (ret) {
		env->ReleaseStringUTFChars(j_path, c_path);
		handle_error(env, ret);
		return NULL;
	}

	ldout(cct, 10) << "jni: listdir: opendir: exit ret " << ret << dendl;

	/* buffer for ceph_getdnames() results */
	// 先分配 256 字节接收一批以零字节分隔的名字。
	buflen = 256;
	buf = new (std::nothrow) char[buflen];
	// 此时目录已打开，内存不足也必须到出口关闭目录。
	if (!buf)  {
		cephThrowOutOfMemory(env, "heap allocation failed");
		goto out;
	}

	// 沿同一个目录游标读取，直到返回零或遇到无法恢复的错误。
	while (1) {
		ldout(cct, 10) << "jni: listdir: getdnames: enter" << dendl;
		// 返回值按字节计数，一批可包含多个名字。
		ret = ceph_getdnames(cmount, dirp, buf, buflen);
		// 容量不足时丢弃旧缓冲区并加倍，已经收集的名字仍保留。
		if (ret == -ERANGE) {
			delete [] buf;
			buflen *= 2;
			buf = new (std::nothrow) char[buflen];
			// 扩容失败时旧数组已释放，公共出口只需处理路径和目录。
			if (!buf)  {
				cephThrowOutOfMemory(env, "heap allocation failed");
				goto out;
			}
			// 新数组尚未填充，立即重新读取当前批次。
			continue;
		}

		ldout(cct, 10) << "jni: listdir: getdnames: exit ret " << ret << dendl;

		// 零表示枚举结束，负值留到释放缓冲区后处理。
		if (ret <= 0)
			break;

		/* got at least one name */
		bufpos = 0;
		// 在本批有效字节范围内逐个取出以零结尾的名字。
		while (bufpos < ret) {
			ent = new (std::nothrow) string(buf + bufpos);
			// 临时对象分配失败时先释放批次数组，再关闭目录。
			if (!ent) {
				delete [] buf;
				cephThrowOutOfMemory(env, "heap allocation failed");
				goto out;
			}

			/* filter out dot files: xref: java.io.File::list() */
			// 只排除单点和双点，普通隐藏文件仍按读取顺序加入列表。
			if (ent->compare(".") && ent->compare("..")) {
				contents.push_back(*ent);
				ldout(cct, 20) << "jni: listdir: take path " << *ent << dendl;
			}

			// 被过滤的名字也要越过末尾零字节，再销毁临时副本。
			bufpos += ent->size() + 1;
			delete ent;
		}
	}

	// 批次已全部复制或读取出错，两种情况都不再需要字符数组。
	delete [] buf;

	// 遇到读取错误时丢弃此前收集的部分结果。
	if (ret < 0) {
		handle_error(env, ret);
		goto out;
	}

	/* directory list */
	// 以过滤后的条目数分配数组，空目录成功返回零长度数组。
	dirlist = env->NewObjectArray(contents.size(), env->FindClass("java/lang/String"), NULL);
	// 分配失败保留虚拟机异常并关闭目录。
	if (!dirlist)
		goto out;

	/*
	* Fill directory listing array.
	*
	* FIXME: how should a partially filled array be cleaned-up properly?
	*/
	// 按列表顺序逐项转换，任何一次创建失败都放弃整个结果。
	for (i = 0, it = contents.begin(); it != contents.end(); ++it) {
		name = env->NewStringUTF(it->c_str());
		if (!name)
			goto out;
		// 写入数组后检查异常，避免在异常挂起时继续填充。
		env->SetObjectArrayElement(dirlist, i++, name);
		if (env->ExceptionOccurred())
			goto out;
		// 数组已持有字符串，及时删除局部引用以免随目录大小累积。
		env->DeleteLocalRef(name);
	}

	// 正常返回前归还路径并关闭目录，关闭状态未纳入返回值。
	env->ReleaseStringUTFChars(j_path, c_path);
	ceph_closedir(cmount, dirp);

	return dirlist;

out:
	// 打开成功后的失败分支也关闭游标，不向 Java 返回半填充数组。
	env->ReleaseStringUTFChars(j_path, c_path);
	ceph_closedir(cmount, dirp);
	return NULL;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_link
 * Signature: (JLjava/lang/String;Ljava/lang/String;)I
 */
// 在同一挂载内为已有文件增加一个目录项。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1link
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_oldpath, jstring j_newpath)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_oldpath, *c_newpath;
	int ret;

	// 源路径和新名字均须提供，路径解析依赖当前挂载。
	CHECK_ARG_NULL(j_oldpath, "@oldpath is null", -1);
	CHECK_ARG_NULL(j_newpath, "@newpath is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 先借用源路径，失败时尚未取得目标路径。
	c_oldpath = env->GetStringUTFChars(j_oldpath, NULL);
	if (!c_oldpath) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 目标路径转换失败时先释放源路径再退出。
	c_newpath = env->GetStringUTFChars(j_newpath, NULL);
	if (!c_newpath) {
		env->ReleaseStringUTFChars(j_oldpath, c_oldpath);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: link: oldpath " << c_oldpath <<
		" newpath " << c_newpath << dendl;

	// 由客户端将新名字链接到原 inode，原名字仍然存在。
	ret = ceph_link(cmount, c_oldpath, c_newpath);

	ldout(cct, 10) << "jni: link: exit ret " << ret << dendl;

	// 两个路径在链接调用返回后都可归还。
	env->ReleaseStringUTFChars(j_oldpath, c_oldpath);
	env->ReleaseStringUTFChars(j_newpath, c_newpath);

	// 重名或源文件不存在等错误在这里分流到对应异常。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_unlink
 * Signature: (JLjava/lang/String;)I
 */
// 删除一个目录项，其他硬链接和已打开的句柄仍有各自的生命周期。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1unlink
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 空路径引用或未挂载时不发起删除。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 无法取得路径字符就提前返回，避免将空指针传给客户端。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: unlink: path " << c_path << dendl;

	// 交给客户端解除该名字与 inode 的关联。
	ret = ceph_unlink(cmount, c_path);

	ldout(cct, 10) << "jni: unlink: exit ret " << ret << dendl;

	// 归还字符串后再报告路径解析或删除错误。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 失败时不在 JNI 内重复删除同一名字。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_rename
 * Signature: (JLjava/lang/String;Ljava/lang/String;)I
 */
// 在同一挂载中将源目录项改到目标路径。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1rename
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_from, jstring j_to)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_from, *c_to;
	int ret;

	// 两个路径必须同时存在于参数中，目标目录项本身可以尚未创建。
	CHECK_ARG_NULL(j_from, "@from is null", -1);
	CHECK_ARG_NULL(j_to, "@to is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 源路径转换失败时不再访问目标字符串。
	c_from = env->GetStringUTFChars(j_from, NULL);
	if (!c_from) {
		cephThrowInternal(env, "Failed to pin memory!");
		return -1;
	}

	// 第二次转换失败时归还先取得的源字符串。
	c_to = env->GetStringUTFChars(j_to, NULL);
	if (!c_to) {
		env->ReleaseStringUTFChars(j_from, c_from);
		cephThrowInternal(env, "Failed to pin memory.");
		return -1;
	}

	ldout(cct, 10) << "jni: rename: from " << c_from << " to " << c_to << dendl;

	// 将两个名字交给一次重命名操作，避免分步链接和删除。
	ret = ceph_rename(cmount, c_from, c_to);

	ldout(cct, 10) << "jni: rename: exit ret " << ret << dendl;

	// 底层调用结束后不再保留任一路径。
	env->ReleaseStringUTFChars(j_from, c_from);
	env->ReleaseStringUTFChars(j_to, c_to);

	// 重命名失败直接上报，JNI 不另行移动目录项。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_mkdir
 * Signature: (JLjava/lang/String;I)I
 */
// 在已有父目录下创建一级目录。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1mkdir
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jint j_mode)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 只有已挂载且路径引用有效时才借用目录名。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 路径转换失败时还未尝试创建目录。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: mkdir: path " << c_path << " mode " << (int)j_mode << dendl;

	// 权限模式原样传递，父目录查找和创建权限由客户端处理。
	ret = ceph_mkdir(cmount, c_path, (int)j_mode);

	ldout(cct, 10) << "jni: mkdir: exit ret " << ret << dendl;

	// 目录名仅在本次创建调用内使用。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 父目录缺失或目标重名时把具体错误交给 Java。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_mkdirs
 * Signature: (JLjava/lang/String;I)I
 */
// 使用一次客户端调用沿路径补建缺少的目录。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1mkdirs
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jint j_mode)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 递归创建也要求有效的挂载和路径。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 不能取得路径时直接退出，无需清理已创建的目录。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: mkdirs: path " << c_path << " mode " << (int)j_mode << dendl;

	// 传递整条路径和创建模式，逐级解析由底层完成。
	ret = ceph_mkdirs(cmount, c_path, (int)j_mode);

	ldout(cct, 10) << "jni: mkdirs: exit ret " << ret << dendl;

	// 归还原路径，不在 JNI 中保存各级目录名。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 失败时仅上报错误，这里没有回滚先前创建的父目录。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_rmdir
 * Signature: (JLjava/lang/String;)I
 */
// 请求删除指定目录，入口本身不递归删除子项。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1rmdir
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 挂载和目录路径检查先于本地资源获取。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 无法转换目录名时不发起删除请求。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: rmdir: path " << c_path << dendl;

	// 由底层检查目标类型和目录是否为空。
	ret = ceph_rmdir(cmount, c_path);

	ldout(cct, 10) << "jni: rmdir: exit ret " << ret << dendl;

	// 返回码已足以描述结果，可以先归还目录名。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 非目录等错误保留相应的 Java 异常类型。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_readlink
 * Signature: (JLjava/lang/String;)Ljava/lang/String;
 */
// 读取符号链接保存的目标文本，容许查询长度与实际读取之间链接发生变化。
JNIEXPORT jstring JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1readlink
  (JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	char *linkname;
	struct ceph_statx stx;
	jstring j_linkname;

	// 必须指定挂载中的链接路径，链接指向的目标无需存在。
	CHECK_ARG_NULL(j_path, "@path is null", NULL);
	CHECK_MOUNTED(cmount, NULL);

	// 字符串取得失败时尚未进入重试循环。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "failed to pin memory");
		return NULL;
	}

	// 每轮重新查询链接长度，重试期间只保留路径字符。
	for (;;) {
		ldout(cct, 10) << "jni: readlink: lstatx " << c_path << dendl;
		// 禁止跟随末级链接，取得的是链接文本的字节数。
		int ret = ceph_statx(cmount, c_path, &stx, CEPH_STATX_SIZE,
				     AT_SYMLINK_NOFOLLOW);
		ldout(cct, 10) << "jni: readlink: lstat exit ret " << ret << dendl;
		// 查不到链接时释放路径并结束，不能沿用上轮长度。
		if (ret) {
			env->ReleaseStringUTFChars(j_path, c_path);
			handle_error(env, ret);
			return NULL;
		}

		// 多留一字节用于探测增长并在成功时存放终止符。
		linkname = new (std::nothrow) char[stx.stx_size + 1];
		// 内存不足时归还路径，退出而不继续试读。
		if (!linkname) {
			env->ReleaseStringUTFChars(j_path, c_path);
			cephThrowOutOfMemory(env, "head allocation failed");
			return NULL;
		}

		ldout(cct, 10) << "jni: readlink: size " << stx.stx_size << " path " << c_path << dendl;

		// 将额外一字节也交给读取操作，以区分刚好装下与长度已增长。
		ret = ceph_readlink(cmount, c_path, linkname, stx.stx_size + 1);

		ldout(cct, 10) << "jni: readlink: exit ret " << ret << dendl;

		// 读取失败同时释放本轮数组和跨轮借用的路径。
		if (ret < 0) {
			delete [] linkname;
			env->ReleaseStringUTFChars(j_path, c_path);
			handle_error(env, ret);
			return NULL;
		}

		/* re-stat and try again */
		// 读到了额外字节说明旧长度不够，丢弃本轮内容重新查询。
		if (ret > (int)stx.stx_size) {
			delete [] linkname;
			continue;
		}

		// 链接也可能缩短，按实际读取字节数补终止符。
		linkname[ret] = '\0';
		break;
	}

	// 跳出循环后只需使用已复制的目标文本。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 创建 Java 结果后即释放本地数组，包括字符串创建失败的情况。
	j_linkname = env->NewStringUTF(linkname);
	delete [] linkname;

	return j_linkname;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_symlink
 * Signature: (JLjava/lang/String;Ljava/lang/String;)I
 */
// 把第一个参数作为链接内容保存在第二个参数指定的位置。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1symlink
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_oldpath, jstring j_newpath)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_oldpath, *c_newpath;
	int ret;

	// 两个字符串都必填，目标文本本身可以是相对路径。
	CHECK_ARG_NULL(j_oldpath, "@oldpath is null", -1);
	CHECK_ARG_NULL(j_newpath, "@newpath is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 转换目标文本失败时不会创建链接。
	c_oldpath = env->GetStringUTFChars(j_oldpath, NULL);
	if (!c_oldpath) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 链接名转换失败仍要归还先取得的目标文本。
	c_newpath = env->GetStringUTFChars(j_newpath, NULL);
	if (!c_newpath) {
		env->ReleaseStringUTFChars(j_oldpath, c_oldpath);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: symlink: oldpath " << c_oldpath <<
		" newpath " << c_newpath << dendl;

	// 创建符号链接时无需像硬链接那样定位已有目标 inode。
	ret = ceph_symlink(cmount, c_oldpath, c_newpath);

	ldout(cct, 10) << "jni: symlink: exit ret " << ret << dendl;

	// 无论创建结果如何，目标文本和链接名均不再借用。
	env->ReleaseStringUTFChars(j_oldpath, c_oldpath);
	env->ReleaseStringUTFChars(j_newpath, c_newpath);

	// 创建冲突等错误在释放两份字符后报告。
	if (ret)
		handle_error(env, ret);

	return ret;
}

// 统一声明三种属性查询所需的身份、大小、块数和时间字段。
#define CEPH_J_CEPHSTAT_MASK (CEPH_STATX_UID|CEPH_STATX_GID|CEPH_STATX_SIZE|CEPH_STATX_BLOCKS|CEPH_STATX_MTIME|CEPH_STATX_ATIME)

// 将一次成功查询的属性转换到 Java 已分配的 CephStat 中。
static void fill_cephstat(JNIEnv *env, jobject j_cephstat, struct ceph_statx *stx)
{
	// 保留原始模式和数字身份，供调用方读取权限及属主信息。
	env->SetIntField(j_cephstat, cephstat_mode_fid, stx->stx_mode);
	env->SetIntField(j_cephstat, cephstat_uid_fid, stx->stx_uid);
	env->SetIntField(j_cephstat, cephstat_gid_fid, stx->stx_gid);
	// 文件长度、建议块大小和占用块数分别传递，不能相互替代。
	env->SetLongField(j_cephstat, cephstat_size_fid, stx->stx_size);
	env->SetLongField(j_cephstat, cephstat_blksize_fid, stx->stx_blksize);
	env->SetLongField(j_cephstat, cephstat_blocks_fid, stx->stx_blocks);

	// 修改时间先将整秒换算成毫秒，再加上纳秒部分的整毫秒。
	long long time = stx->stx_mtime.tv_sec;
	time *= 1000;
	time += stx->stx_mtime.tv_nsec / 1000000;
	env->SetLongField(j_cephstat, cephstat_m_time_fid, time);

	// 访问时间独立换算，丢弃不足一毫秒的精度。
	time = stx->stx_atime.tv_sec;
	time *= 1000;
	time += stx->stx_atime.tv_nsec / 1000000;
	env->SetLongField(j_cephstat, cephstat_a_time_fid, time);

	// 普通文件、目录和符号链接分别判定，特殊文件可能三项均为假。
	env->SetBooleanField(j_cephstat, cephstat_is_file_fid,
			S_ISREG(stx->stx_mode) ? JNI_TRUE : JNI_FALSE);

	env->SetBooleanField(j_cephstat, cephstat_is_directory_fid,
			S_ISDIR(stx->stx_mode) ? JNI_TRUE : JNI_FALSE);

	// 能否看见链接自身取决于查询时是否跟随末级链接。
	env->SetBooleanField(j_cephstat, cephstat_is_symlink_fid,
			S_ISLNK(stx->stx_mode) ? JNI_TRUE : JNI_FALSE);
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_lstat
 * Signature: (JLjava/lang/String;Lcom/ceph/fs/CephStat;)I
 */
// 查询路径末端对象自身的属性，允许识别悬空符号链接。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1lstat
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jobject j_cephstat)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	struct ceph_statx stx;
	int ret;

	// 路径和接收属性的对象均必填，检查挂载后再转换路径。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_cephstat, "@stat is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 无法借用路径时不改动调用者的属性对象。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: lstat: path " << c_path << dendl;

	// 禁止跟随最后一级符号链接，其模式将用于判断 is_symlink。
	ret = ceph_statx(cmount, c_path, &stx, CEPH_J_CEPHSTAT_MASK, AT_SYMLINK_NOFOLLOW);

	ldout(cct, 10) << "jni: lstat exit ret " << ret << dendl;

	// 归还路径后仅靠本地属性结构即可回填。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 查询失败时不把未初始化的属性交给 Java。
	if (ret) {
	    handle_error(env, ret);
	    return ret;
	}

	// 将链接自身或普通路径对象的属性写入调用方容器。
	fill_cephstat(env, j_cephstat, &stx);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_stat
 * Signature: (JLjava/lang/String;Lcom/ceph/fs/CephStat;)I
 */
// 按通常的路径解析规则查询最终目标属性。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1stat
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jobject j_cephstat)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	struct ceph_statx stx;
	int ret;

	// 校验输入路径、结果容器和挂载，避免成功查询后无处写入。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_cephstat, "@stat is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 字符转换失败时直接报告内部错误。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: stat: path " << c_path << dendl;

	// 标志为零会跟随末级符号链接，悬空链接可能在这里报缺失。
	ret = ceph_statx(cmount, c_path, &stx, CEPH_J_CEPHSTAT_MASK, 0);

	ldout(cct, 10) << "jni: stat exit ret " << ret << dendl;

	// 查询返回后即可解除路径借用。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 目标解析失败时保留输出对象的原内容。
	if (ret) {
		handle_error(env, ret);
		return ret;
	}

	// 只将成功取得的目标属性转换成 Java 字段。
	fill_cephstat(env, j_cephstat, &stx);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_setattr
 * Signature: (JLjava/lang/String;Lcom/ceph/fs/CephStat;I)I
 */
// 按调用者选择的字段修改路径目标的属性。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1setattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jobject j_cephstat, jint j_mask)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	struct ceph_statx stx;
	// 将选择位转换为 Ceph 掩码，不能用字段值是否为零判断更新意图。
	int ret, mask = fixup_attr_mask(j_mask);

	// 需要同时提供目标路径和字段来源，并在已挂载实例上调用。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_cephstat, "@stat is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 路径不可用时跳过全部字段读取。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	// 清零未填的结构成员，实际生效范围仍由掩码控制。
	memset(&stx, 0, sizeof(stx));

	// 读取模式和身份编号，即使只选中了其中一项也会取齐三个值。
	stx.stx_mode = env->GetIntField(j_cephstat, cephstat_mode_fid);
	stx.stx_uid = env->GetIntField(j_cephstat, cephstat_uid_fid);
	stx.stx_gid = env->GetIntField(j_cephstat, cephstat_gid_fid);
	// 两个时间字段都以 Java 毫秒值输入。
	long mtime_msec = env->GetLongField(j_cephstat, cephstat_m_time_fid);
	long atime_msec = env->GetLongField(j_cephstat, cephstat_a_time_fid);
	// 商给出整秒，毫秒余数乘一百万得到纳秒部分。
	stx.stx_mtime.tv_sec = mtime_msec / 1000;
	stx.stx_mtime.tv_nsec = (mtime_msec % 1000) * 1000000;
	stx.stx_atime.tv_sec = atime_msec / 1000;
	stx.stx_atime.tv_nsec = (atime_msec % 1000) * 1000000;
	
	ldout(cct, 10) << "jni: setattr: path " << c_path << " mask " << mask << dendl;

	// 最后一个参数为零，沿符号链接修改目标并由客户端检查权限。
	ret = ceph_setattrx(cmount, c_path, &stx, mask, 0);

	ldout(cct, 10) << "jni: setattr: exit ret " << ret << dendl;

	// 归还路径后再处理属性修改结果。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 权限拒绝等错误上报给调用者，不在本地放宽掩码重试。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_chmod
 * Signature: (JLjava/lang/String;I)I
 */
// 按路径修改目标权限模式。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1chmod
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jint j_mode)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 确认路径引用非空且已挂载后才取得路径字符。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 转换失败不会向底层提交权限修改。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: chmod: path " << c_path << " mode " << (int)j_mode << dendl;

	// 模式位直接传入 chmod 接口，无需构造多字段更新掩码。
	ret = ceph_chmod(cmount, c_path, (int)j_mode);

	ldout(cct, 10) << "jni: chmod: exit ret " << ret << dendl;

	// 归还路径不依赖权限修改是否成功。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 客户端拒绝修改时保留原错误含义。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_fchmod
 * Signature: (JII)I
 */
// 通过已打开的描述符修改权限，省去再次解析路径。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1fchmod
  (JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jint j_mode)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 描述符必须在有效挂载的客户端中查找。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: fchmod: fd " << (int)j_fd << " mode " << (int)j_mode << dendl;

	// 将描述符及模式交给客户端验证并修改。
	ret = ceph_fchmod(cmount, (int)j_fd, (int)j_mode);

	ldout(cct, 10) << "jni: fchmod: exit ret " << ret << dendl;

	// 无效描述符和权限错误都通过负错误码报告。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_truncate
 * Signature: (JLjava/lang/String;J)I
 */
// 按路径设定文件新的逻辑字节长度。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1truncate
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jlong j_size)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	int ret;

	// 在路径引用非空且已挂载时才继续处理长度请求。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 无法取得路径时不执行截断。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: truncate: path " << c_path << " size " << (loff_t)j_size << dendl;

	// 传递绝对目标长度，底层决定缩短或扩展文件。
	ret = ceph_truncate(cmount, c_path, (loff_t)j_size);

	ldout(cct, 10) << "jni: truncate: exit ret " << ret << dendl;

	// 完成路径操作后立即归还字符。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 目标长度或权限不符合要求时向 Java 报告失败。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_open
 * Signature: (JLjava/lang/String;II)I
 */
// 按普通打开规则取得当前 Ceph 客户端的文件描述符。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1open
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jint j_flags, jint j_mode)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	// 访问模式和创建选项来自 Java 位集，权限模式另由 j_mode 提供。
	int ret, flags = fixup_open_flags(j_flags);

	// 只有挂载有效且给出了路径才尝试打开。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 无法取得路径时没有需要关闭的文件句柄。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: open: path " << c_path << " flags " << flags
		<< " mode " << (int)j_mode << dendl;

	// 客户端使用挂载的默认身份，根据路径是否存在及创建标志选择权限检查。
	// 已有文件在无需截断、能力足够且能验证绝对路径访问权时可省去 OPEN 请求。
	ret = ceph_open(cmount, c_path, flags, (int)j_mode);

	ldout(cct, 10) << "jni: open: exit ret " << ret << dendl;

	// 描述符不依赖 Java 路径的存储，返回前即可释放字符。
	env->ReleaseStringUTFChars(j_path, c_path);

	// 非负值都是有效结果，只有负数才表示打开失败。
	if (ret < 0)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_open_layout
 * Signature: (JLjava/lang/String;IIIIILjava/lang/String;)I
 */
// 接收创建时的条带和数据池参数，打开已有文件不会据此重排数据。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1open_1layout
  (JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jint j_flags, jint j_mode,
   jint stripe_unit, jint stripe_count, jint object_size, jstring j_data_pool)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	// 空指针表示没有显式指定数据池，路径则必须提供。
	const char *c_path, *c_data_pool = NULL;
	// 与普通打开共用访问位转换，布局参数不参与权限模式计算。
	int ret, flags = fixup_open_flags(j_flags);

	// Java 持实例读锁调用，阻止同一实例在打开期间被写锁路径卸载。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 先取得必填路径，失败时尚未借用池名。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	// 允许省略池名，客户端创建时只解析非空的池名。
	if (j_data_pool) {
		// 创建时客户端通过 OSDMap 将指定的非空池名解析成编号，找不到池会拒绝创建。
		c_data_pool = env->GetStringUTFChars(j_data_pool, NULL);
		// 第二个字符串获取失败时归还路径，不再尝试打开。
		if (!c_data_pool) {
			env->ReleaseStringUTFChars(j_path, c_path);
			cephThrowInternal(env, "Failed to pin memory");
			return -1;
		}
	}

	ldout(cct, 10) << "jni: open_layout: path " << c_path << " flags " << flags
		<< " mode " << (int)j_mode << " stripe_unit " << stripe_unit
		<< " stripe_count " << stripe_count << " object_size " << object_size
		<< " data_pool " << (c_data_pool ? c_data_pool : "<NULL>") << dendl;

	// 条带单元和对象大小以字节传入，条带数指定一轮条带跨越的对象数。
	// 客户端创建分支把布局写入 CREATE 请求，已存在且要求排他创建时返回 EEXIST。
	ret = ceph_open_layout(cmount, c_path, flags, (int)j_mode,
			(int)stripe_unit, (int)stripe_count, (int)object_size, c_data_pool);

	ldout(cct, 10) << "jni: open_layout: exit ret " << ret << dendl;

	// 打开成功或失败都归还路径，池名仅在实际借用后归还。
	env->ReleaseStringUTFChars(j_path, c_path);
	if (j_data_pool)
		env->ReleaseStringUTFChars(j_data_pool, c_data_pool);

	// 负值映射为异常，成功的描述符可继续交给读写和布局查询入口。
	if (ret < 0)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_close
 * Signature: (JI)I
 */
// 关闭当前挂载的文件描述符，结束 Java 对该句柄的使用。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1close
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 先确认挂载有效，描述符是否仍存在由客户端判断。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: close: fd " << (int)j_fd << dendl;

	// 客户端负责从自己的描述符表移除句柄并释放打开引用。
	ret = ceph_close(cmount, (int)j_fd);

	ldout(cct, 10) << "jni: close: ret " << ret << dendl;

	// 关闭报错时向上抛出，不能据此推断原描述符仍可重用。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_lseek
 * Signature: (JIJI)J
 */
// 按指定基准移动文件位置，返回从文件开头算起的字节偏移。
JNIEXPORT jlong JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1lseek
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jlong j_offset, jint j_whence)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int whence;
	jlong ret;

	// 定位依赖挂载内仍然有效的文件句柄。
	CHECK_MOUNTED(cmount, -1);

	// 三种基准互斥，分别相对文件起点、当前位置和文件末尾。
	switch (j_whence) {
	case JAVA_SEEK_SET:
		whence = SEEK_SET;
		break;
	case JAVA_SEEK_CUR:
		whence = SEEK_CUR;
		break;
	case JAVA_SEEK_END:
		whence = SEEK_END;
		break;
	// 未知值在 JNI 层即被拒绝，文件位置不会改变。
	default:
		cephThrowIllegalArg(env, "Unknown whence value");
		return -1;
	}

	ldout(cct, 10) << "jni: lseek: fd " << (int)j_fd << " offset "
		<< (long)j_offset << " whence " << whence << dendl;

	// 传入有符号字节位移，新的绝对位置由客户端计算。
	ret = ceph_lseek(cmount, (int)j_fd, (long)j_offset, whence);

	ldout(cct, 10) << "jni: lseek: exit ret " << ret << dendl;

	// 零是合法的文件起点，只有负结果才按错误处理。
	if (ret < 0)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_read
 * Signature: (JI[BJJ)J
 */
// 从指定文件偏移读取到 Java 数组起始处，返回实际读取的字节数。
JNIEXPORT jlong JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1read
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jbyteArray j_buf, jlong j_size, jlong j_offset)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	jsize buf_size;
	jbyte *c_buf;
	long ret;

	// 即使读取零字节也要求数组引用非空，负长度直接报越界。
	CHECK_ARG_NULL(j_buf, "@buf is null", -1);
	CHECK_ARG_BOUNDS(j_size < 0, "@size is negative", -1);
	// Java 持有的读锁允许其他文件操作并发，句柄的隐式位置由客户端另外协调。
	CHECK_MOUNTED(cmount, -1);

	// 文件偏移不参与数组下标计算，请求字节数不能超过整个数组。
	buf_size = env->GetArrayLength(j_buf);
	CHECK_ARG_BOUNDS(j_size > buf_size, "@size > @buf.length", -1);

	// JVM 可能提供数组副本，读取结束后需要显式提交更改。
	c_buf = env->GetByteArrayElements(j_buf, NULL);
	// 数组获取失败时尚未发起文件读取。
	if (!c_buf) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: read: fd " << (int)j_fd << " len " << (long)j_size <<
		" offset " << (long)j_offset << dendl;

	// 负偏移让客户端使用句柄当前位置，显式偏移则按给定字节位置读取。
	// 缓存读若需等待补齐数据，客户端释放自身的锁等待回调，返回 JNI 时已有最终读取结果。
	ret = ceph_read(cmount, (int)j_fd, (char*)c_buf, (long)j_size, (long)j_offset);

	ldout(cct, 10) << "jni: read: exit ret " << ret << dendl;

	// 负值分支只抛异常，未归还上面取得的数组元素。
	if (ret < 0)
		handle_error(env, (int)ret);
	else
		// 模式零把副本中的数据写回 Java 并释放借用，短读和零字节也走这里。
		env->ReleaseByteArrayElements(j_buf, c_buf, 0);

	// 有效数据由实际返回长度界定，不能假定填满整个请求。
	return (jlong)ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_write
 * Signature: (JI[BJJ)J
 */
// 从 Java 数组前缀向文件写入，返回客户端接受的字节数。
JNIEXPORT jlong JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1write
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jbyteArray j_buf, jlong j_size, jlong j_offset)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	jsize buf_size;
	jbyte *c_buf;
	long ret;

	// 先拒绝空数组和负长度，再检查挂载是否仍可用。
	CHECK_ARG_NULL(j_buf, "@buf is null", -1);
	CHECK_ARG_BOUNDS(j_size < 0, "@size is negative", -1);
	CHECK_MOUNTED(cmount, -1);

	// 用源数组实际容量约束写入量，避免客户端读到数组之外。
	buf_size = env->GetArrayLength(j_buf);
	CHECK_ARG_BOUNDS(j_size > buf_size, "@size > @buf.length", -1);

	// 获取只作输入的字节区，虚拟机可以返回副本或直接地址。
	// 客户端会把待写字节复制到自己的缓冲链，异步写回无需保留 Java 数组地址。
	c_buf = env->GetByteArrayElements(j_buf, NULL);
	// 获取失败时尚未修改文件。
	if (!c_buf) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: write: fd " << (int)j_fd << " len " << (long)j_size <<
		" offset " << (long)j_offset << dendl;

	// 客户端检查写模式和能力，允许缓冲写时可先写入对象缓存，返回字节数不代表写回完成。
	// 负偏移使用句柄位置，追加模式在该路径下取文件末尾。
	ret = ceph_write(cmount, (int)j_fd, (char*)c_buf, (long)j_size, (long)j_offset);

	ldout(cct, 10) << "jni: write: exit ret " << ret << dendl;

	// 写失败时只映射错误，当前分支没有配对释放数组元素。
	if (ret < 0)
		handle_error(env, (int)ret);
	else
		// 输入数据无需回写 Java，JNI_ABORT 只丢弃数组副本，不撤销文件写入。
		env->ReleaseByteArrayElements(j_buf, c_buf, JNI_ABORT);

	// 将实际写入量交回 Java，后续同步需另行调用 fsync。
	// 缓存路径按布局拆成对象区间，脏数据交给 Objecter 后仍需提交回调确认写回结果。
	return ret;
}


/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_ftruncate
 * Signature: (JIJ)I
 */
// 通过打开的句柄调整文件长度，避免重新解析文件名。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1ftruncate
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jlong j_size)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 描述符的查找范围由当前挂载确定。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: ftruncate: fd " << (int)j_fd <<
		" size " << (loff_t)j_size << dendl;

	// 目标为从文件起点算起的总字节数，与句柄当前位置无关。
	ret = ceph_ftruncate(cmount, (int)j_fd, (loff_t)j_size);

	ldout(cct, 10) << "jni: ftruncate: exit ret " << ret << dendl;

	// 将句柄无效或截断被拒等错误传给 Java。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_fsync
 * Signature: (JIZ)I
 */
// 等待单个文件同步，调用者选择是否一并等待元数据。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1fsync
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jboolean j_dataonly)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	ldout(cct, 10) << "jni: fsync: fd " << (int)j_fd <<
		" dataonly " << (j_dataonly ? 1 : 0) << dendl;

	// 底层检查挂载并等待数据写回，传零时还处理脏能力和未安全提交的元数据请求。
	// 启用对象缓存时客户端在等待刷新回调前释放客户端锁，醒来后重新持锁。
	ret = ceph_fsync(cmount, (int)j_fd, j_dataonly ? 1 : 0);

	ldout(cct, 10) << "jni: fsync: exit ret " << ret << dendl;

	// 同步返回的错误也可能来自此前的写回，不能仅检查 write 的返回值。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_flock
 * Signature: (JIZ)I
 */
// 把 Java 文件锁请求及所有者标识交给 CephFS 的整文件锁接口。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1flock
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jint j_operation, jlong j_owner)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	ldout(cct, 10) << "jni: flock: fd " << (int)j_fd <<
		" operation " << j_operation << " owner " << j_owner << dendl;

	// 独立累积平台操作位，原输入逐步变成尚未识别的位集。
	int operation = 0;

// 每识别一位就从输入中清除，便于在调用前检查剩余位。
#define MAP_FLOCK_FLAG(JNI_MASK, NATIVE_MASK) do {	\
	if ((j_operation & JNI_MASK) != 0) {		\
		operation |= NATIVE_MASK; 		\
		j_operation &= ~JNI_MASK;		\
	} 						\
	} while(0)
	// 共享和排他决定锁类型，非阻塞位控制冲突时是否等待，解锁位请求释放。
	MAP_FLOCK_FLAG(JAVA_LOCK_SH, LOCK_SH);
	MAP_FLOCK_FLAG(JAVA_LOCK_EX, LOCK_EX);
	MAP_FLOCK_FLAG(JAVA_LOCK_NB, LOCK_NB);
	MAP_FLOCK_FLAG(JAVA_LOCK_UN, LOCK_UN);
	// 任何未知位都会拒绝整次请求，已识别位的组合仍由底层判断。
	// 例如同时设置共享和排他可通过剩余位检查，但客户端去掉非阻塞位后会拒绝该组合。
	if (j_operation != 0) {
		cephThrowIllegalArg(env, "flock flags");
		return -EINVAL;
	}
#undef MAP_FLOCK_FLAG

	// 所有者按无符号 64 位传递，客户端在自己的锁下查找描述符并执行文件锁操作。
	// 客户端向元数据服务请求整文件锁，Java 实例读锁只协调挂载生命周期。
	ret = ceph_flock(cmount, (int)j_fd, operation, (uint64_t) j_owner);

	ldout(cct, 10) << "jni: flock: exit ret " << ret << dendl;

	// 非阻塞冲突等失败交给 Java，JNI 不循环等待。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_fstat
 * Signature: (JILcom/ceph/fs/CephStat;)I
 */
// 从已打开的描述符读取属性，沿用按路径查询的结果格式。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1fstat
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd, jobject j_cephstat)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	struct ceph_statx stx;
	int ret;

	// 先确认有接收属性的容器和可查找句柄的挂载。
	CHECK_ARG_NULL(j_cephstat, "@stat is null", -1);
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: fstat: fd " << (int)j_fd << dendl;

	// 使用与 stat 相同的字段集合，直接从句柄定位 inode。
	ret = ceph_fstatx(cmount, (int)j_fd, &stx, CEPH_J_CEPHSTAT_MASK, 0);

	ldout(cct, 10) << "jni: fstat exit ret " << ret << dendl;

	// 无效句柄等错误不能带出未填充的属性。
	if (ret) {
		handle_error(env, ret);
		return ret;
	}

	// 复用时间换算和类型判断，保持三种查询的返回单位一致。
	fill_cephstat(env, j_cephstat, &stx);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_sync_fs
 * Signature: (J)I
 */
// 请求同步当前挂载的文件系统状态，作用范围超出单个描述符。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1sync_1fs
	(JNIEnv *env, jclass clz, jlong j_mntp)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	ldout(cct, 10) << "jni: sync_fs: enter" << dendl;

	// 由 libcephfs 检查挂载并调用客户端的整体同步入口。
	ret = ceph_sync_fs(cmount);

	ldout(cct, 10) << "jni: sync_fs: exit ret " << ret << dendl;

	// 非零同步状态转为 Java 异常。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_getxattr
 * Signature: (JLjava/lang/String;Ljava/lang/String;[B)J
 */
// 跟随末级符号链接读取扩展属性，允许只查询值的字节长度。
JNIEXPORT jlong JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1getxattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jstring j_name, jbyteArray j_buf)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	const char *c_name;
	jsize buf_size;
	jbyte *c_buf = NULL; /* please gcc with goto */
	long ret;

	// 路径和属性名必填，接收值的数组可以省略。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_name, "@name is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 路径转换失败时无需归还其他资源。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	// 属性名不可用时先释放已借用的路径。
	c_name = env->GetStringUTFChars(j_name, NULL);
	if (!c_name) {
		env->ReleaseStringUTFChars(j_path, c_path);
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	/* just lookup the size if buf is null */
	// 空数组引用保留空数据指针并以零容量执行长度查询。
	if (!j_buf) {
		buf_size = 0;
		goto do_getxattr;
	}

	// 需要接收二进制值时才借用数组，获取失败要归还两个字符串。
	c_buf = env->GetByteArrayElements(j_buf, NULL);
	if (!c_buf) {
		env->ReleaseStringUTFChars(j_path, c_path);
		env->ReleaseStringUTFChars(j_name, c_name);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 直接以数组字节数作为容量，属性值可以含零字节。
	buf_size = env->GetArrayLength(j_buf);

do_getxattr:

	ldout(cct, 10) << "jni: getxattr: path " << c_path << " name " << c_name <<
		" len " << buf_size << dendl;

	// 读取目标属性，返回值按字节计数。
	ret = ceph_getxattr(cmount, c_path, c_name, c_buf, buf_size);
	// 数组过小时只重新查询所需长度，调用者需自行扩容后再读。
	if (ret == -ERANGE)
		ret = ceph_getxattr(cmount, c_path, c_name, c_buf, 0);

	ldout(cct, 10) << "jni: getxattr: exit ret " << ret << dendl;

	// 两次查询都结束后再归还路径和属性名。
	env->ReleaseStringUTFChars(j_path, c_path);
	env->ReleaseStringUTFChars(j_name, c_name);
	// 仅在借用数组时提交并释放元素，最终调用报错也经过此处。
	if (j_buf)
		env->ReleaseByteArrayElements(j_buf, c_buf, 0);

	// 最后一次调用仍失败才抛异常，长度结果可能大于数组容量。
	if (ret < 0)
		handle_error(env, (int)ret);

	return (jlong)ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_lgetxattr
 * Signature: (JLjava/lang/String;Ljava/lang/String;[B)I
 */
// 查询末级链接自身的扩展属性，保留只探测长度的用法。
JNIEXPORT jlong JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1lgetxattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jstring j_name, jbyteArray j_buf)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	const char *c_name;
	jsize buf_size;
	jbyte *c_buf = NULL; /* please gcc with goto */
	long ret;

	// 属性定位需要路径和名字，只有输出数组可为空。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_name, "@name is null", -1);
	CHECK_MOUNTED(cmount, -1);

	// 先取得链接路径，若失败则不再借用属性名。
	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	c_name = env->GetStringUTFChars(j_name, NULL);
	// 属性名转换失败时撤销路径借用。
	if (!c_name) {
		env->ReleaseStringUTFChars(j_path, c_path);
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	/* just lookup the size if buf is null */
	// 省略数组时将容量置零并跳过数组访问。
	if (!j_buf) {
		buf_size = 0;
		goto do_lgetxattr;
	}

	// 取得接收区失败时必须释放路径和名字。
	c_buf = env->GetByteArrayElements(j_buf, NULL);
	if (!c_buf) {
		env->ReleaseStringUTFChars(j_path, c_path);
		env->ReleaseStringUTFChars(j_name, c_name);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 用实际数组长度限制可写的属性字节数。
	buf_size = env->GetArrayLength(j_buf);

do_lgetxattr:

	ldout(cct, 10) << "jni: lgetxattr: path " << c_path << " name " << c_name <<
		" len " << buf_size << dendl;

	// 不跟随末级链接，读取值和探测长度都针对同一条路径。
	ret = ceph_lgetxattr(cmount, c_path, c_name, c_buf, buf_size);
	// 容量不足时仍用不跟随链接的接口重查长度，不在这里分配更大数组。
	if (ret == -ERANGE)
		ret = ceph_lgetxattr(cmount, c_path, c_name, c_buf, 0);

	ldout(cct, 10) << "jni: lgetxattr: exit ret " << ret << dendl;

	// 路径和名字要保留到可能的第二次查询结束。
	env->ReleaseStringUTFChars(j_path, c_path);
	env->ReleaseStringUTFChars(j_name, c_name);
	// 存在输出数组时归还元素并提交副本。
	if (j_buf)
		env->ReleaseByteArrayElements(j_buf, c_buf, 0);

	// 仅最后的负返回值表示失败，非负数也可能只是所需容量。
	if (ret < 0)
		handle_error(env, (int)ret);

	return (jlong)ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_listxattr
 * Signature: (JLjava/lang/String;)[Ljava/lang/String;
 */
// 枚举目标对象上的扩展属性名，按原顺序返回字符串数组。
JNIEXPORT jobjectArray JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1listxattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	jobjectArray xattrlist;
	const char *c_path;
	string *ent;
	jstring name;
	list<string>::iterator it;
	list<string> contents;
	int ret, buflen, bufpos, i;
	char *buf;

	// 必须先取得有效挂载和非空路径引用才可请求属性列表。
	CHECK_ARG_NULL(j_path, "@path is null", NULL);
	CHECK_MOUNTED(cmount, NULL);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 路径转换失败时还没有分配列表缓冲区。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return NULL;
	}

	// 首次用 1024 字节容纳整份名字列表。
	buflen = 1024;
	buf = new (std::nothrow) char[buflen];
	// 分配失败走公共出口归还路径。
	if (!buf) {
		cephThrowOutOfMemory(env, "head allocation failed");
		goto out;
	}

	// 每次都从头请求完整列表，只有容量不足才重试。
	while (1) {
		ldout(cct, 10) << "jni: listxattr: path " << c_path << " len " << buflen << dendl;
		// 跟随末级符号链接，成功返回包括各终止符在内的总字节数。
		ret = ceph_listxattr(cmount, c_path, buf, buflen);
		// 丢弃过小的数组，容量加倍后重新查询。
		if (ret == -ERANGE) {
			delete [] buf;
			buflen *= 2;
			buf = new (std::nothrow) char[buflen];
			// 扩容失败时原数组已释放，不能再按读取错误清理一次。
			if (!buf)  {
				cephThrowOutOfMemory(env, "heap allocation failed");
				goto out;
			}
			continue;
		}
		break;
	}

	ldout(cct, 10) << "jni: listxattr: ret " << ret << dendl;

	// 其他错误先释放字符数组，再挂起异常并归还路径。
	if (ret < 0) {
		delete [] buf;
		handle_error(env, ret);
		goto out;
	}

	bufpos = 0;
	// 每轮从当前偏移取一个零结尾的名字，零字节结果自然跳过遍历。
	while (bufpos < ret) {
		ent = new (std::nothrow) string(buf + bufpos);
		// 名字分配失败时释放承载整份列表的数组。
		if (!ent) {
			delete [] buf;
			cephThrowOutOfMemory(env, "heap allocation failed");
			goto out;
		}
		// 先保存副本，再跨过名字和终止符并销毁临时对象。
		contents.push_back(*ent);
		bufpos += ent->size() + 1;
		delete ent;
	}

	// 名字已独立存放，原始字节区可以释放。
	delete [] buf;

	// 以名字个数而非总字节数分配 Java 数组，失败时保留虚拟机异常。
	xattrlist = env->NewObjectArray(contents.size(), env->FindClass("java/lang/String"), NULL);
	if (!xattrlist)
		goto out;

	// 按收集顺序创建字符串，转换失败时不返回部分列表。
	for (i = 0, it = contents.begin(); it != contents.end(); ++it) {
		name = env->NewStringUTF(it->c_str());
		if (!name)
			goto out;
		// 数组赋值后检查异常，出错立即停止后续 JNI 写入。
		env->SetObjectArrayElement(xattrlist, i++, name);
		if (env->ExceptionOccurred())
			goto out;
		// 数组已持有该名字，及时删除本轮局部引用。
		env->DeleteLocalRef(name);
	}

	// 完整列表构造成功后解除路径借用。
	env->ReleaseStringUTFChars(j_path, c_path);
	return xattrlist;

out:
	// 所有失败出口都归还路径并以空引用返回。
	env->ReleaseStringUTFChars(j_path, c_path);
	return NULL;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_llistxattr
 * Signature: (JLjava/lang/String;)[Ljava/lang/String;
 */
// 列出路径末端对象本身的属性名，符号链接不会被解引用。
JNIEXPORT jobjectArray JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1llistxattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	jobjectArray xattrlist;
	const char *c_path;
	string *ent;
	jstring name;
	list<string>::iterator it;
	list<string> contents;
	int ret, buflen, bufpos, i;
	char *buf;

	// 先校验路径和挂载状态，防止无效请求进入分配循环。
	CHECK_ARG_NULL(j_path, "@path is null", NULL);
	CHECK_MOUNTED(cmount, NULL);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 不能取得路径字符时不尝试枚举。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return NULL;
	}

	// 用 1024 字节作为首轮完整列表的容量。
	buflen = 1024;
	buf = new (std::nothrow) char[buflen];
	// 初次分配失败时仍需归还已借用的路径。
	if (!buf) {
		cephThrowOutOfMemory(env, "head allocation failed");
		goto out;
	}

	// 沿用同一条路径重复请求整份属性名列表。
	while (1) {
		ldout(cct, 10) << "jni: llistxattr: path " << c_path << " len " << buflen << dendl;
		// 每次都保持不跟随链接的查询语义。
		ret = ceph_llistxattr(cmount, c_path, buf, buflen);
		// 缓冲区不足时释放旧空间并翻倍，不能拼接两次查询的结果。
		if (ret == -ERANGE) {
			delete [] buf;
			buflen *= 2;
			buf = new (std::nothrow) char[buflen];
			// 新数组分配失败直接跳到路径清理处。
			if (!buf)  {
				cephThrowOutOfMemory(env, "heap allocation failed");
				goto out;
			}
			continue;
		}
		break;
	}

	ldout(cct, 10) << "jni: llistxattr: ret " << ret << dendl;

	// 非容量错误不再重试，释放数组后报告失败。
	if (ret < 0) {
		delete [] buf;
		handle_error(env, ret);
		goto out;
	}

	bufpos = 0;
	// 只解析返回范围内的名字，空列表不会进入循环。
	while (bufpos < ret) {
		ent = new (std::nothrow) string(buf + bufpos);
		// 单个名字分配失败时放弃本轮枚举并释放底层数组。
		if (!ent) {
			delete [] buf;
			cephThrowOutOfMemory(env, "heap allocation failed");
			goto out;
		}
		// 列表保存字符串副本，下一项从终止符之后开始。
		contents.push_back(*ent);
		bufpos += ent->size() + 1;
		delete ent;
	}

	// 转换 Java 对象之前即可释放原始名字缓冲区。
	delete [] buf;

	// 分配与名字数量相同的数组，失败则不进入填充循环。
	xattrlist = env->NewObjectArray(contents.size(), env->FindClass("java/lang/String"), NULL);
	if (!xattrlist)
		goto out;

	// 每轮只创建一个局部字符串，构造失败即转入清理。
	for (i = 0, it = contents.begin(); it != contents.end(); ++it) {
		name = env->NewStringUTF(it->c_str());
		if (!name)
			goto out;
		// 保存元素后先检查异常，避免在失败后继续向数组写入。
		env->SetObjectArrayElement(xattrlist, i++, name);
		if (env->ExceptionOccurred())
			goto out;
		// 删除本轮局部句柄，数组中的元素引用仍有效。
		env->DeleteLocalRef(name);
	}

	// 成功时归还路径并返回完整数组。
	env->ReleaseStringUTFChars(j_path, c_path);
	return xattrlist;

out:
	// 失败时释放路径且不把已填部分交给调用方。
	env->ReleaseStringUTFChars(j_path, c_path);
	return NULL;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_removexattr
 * Signature: (JLjava/lang/String;Ljava/lang/String;)I
 */
// 从路径最终指向的对象删除指定扩展属性。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1removexattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jstring j_name)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	const char *c_name;
	int ret;

	// 先检查路径、属性名和挂载，删除操作不需要值缓冲区。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_name, "@name is null", -1);
	CHECK_MOUNTED(cmount, -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 路径获取失败时没有其他借用需要解除。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	c_name = env->GetStringUTFChars(j_name, NULL);
	// 属性名转换失败会先归还路径再退出。
	if (!c_name) {
		env->ReleaseStringUTFChars(j_path, c_path);
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: removexattr: path " << c_path << " name " << c_name << dendl;

	// 跟随末级链接，由底层检查目标上的属性和删除权限。
	ret = ceph_removexattr(cmount, c_path, c_name);

	ldout(cct, 10) << "jni: removexattr: exit ret " << ret << dendl;

	// 调用结束后同时归还路径和属性名。
	env->ReleaseStringUTFChars(j_path, c_path);
	env->ReleaseStringUTFChars(j_name, c_name);

	// 删除失败按返回码抛异常，未在这里忽略缺失的属性。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_lremovexattr
 * Signature: (JLjava/lang/String;Ljava/lang/String;)I
 */
// 删除路径末端对象自己的扩展属性，不跟随最后一级链接。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1lremovexattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jstring j_name)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	const char *c_name;
	int ret;

	// 必须同时确定挂载、路径和要删除的名字。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_name, "@name is null", -1);
	CHECK_MOUNTED(cmount, -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		// 不能转换链接路径时不再尝试读取属性名。
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	c_name = env->GetStringUTFChars(j_name, NULL);
	if (!c_name) {
		// 取得第二个参数失败时清理已取得的路径。
		env->ReleaseStringUTFChars(j_path, c_path);
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: lremovexattr: path " << c_path << " name " << c_name << dendl;

	// 使用不跟随链接的接口，避免误删目标文件的同名属性。
	ret = ceph_lremovexattr(cmount, c_path, c_name);

	ldout(cct, 10) << "jni: lremovexattr: exit ret " << ret << dendl;

	// 无论属性是否存在都归还两个输入字符串。
	env->ReleaseStringUTFChars(j_path, c_path);
	env->ReleaseStringUTFChars(j_name, c_name);

	// 将底层返回的删除错误传回 Java。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_setxattr
 * Signature: (JLjava/lang/String;Ljava/lang/String;[BJI)I
 */
// 按指定的存在性条件写入路径目标的二进制扩展属性。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1setxattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jstring j_name,
	 jbyteArray j_buf, jlong j_size, jint j_flags)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	const char *c_name;
	jsize buf_size;
	jbyte *c_buf;
	int ret, flags;

	// 路径、名字和值数组都必填，即使长度为零也要提供数组。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_name, "@name is null", -1);
	CHECK_ARG_NULL(j_buf, "@buf is null", -1);
	// 负长度先报越界，挂载有效后再检查数组上界。
	CHECK_ARG_BOUNDS(j_size < 0, "@size is negative", -1);
	CHECK_MOUNTED(cmount, -1);

	// 只允许读取值数组内的前 j_size 个字节。
	buf_size = env->GetArrayLength(j_buf);
	CHECK_ARG_BOUNDS(j_size > buf_size, "@size > @buf.length", -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	// 路径字符获取失败时还没有其他本地资源。
	if (!c_path) {
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	c_name = env->GetStringUTFChars(j_name, NULL);
	// 名字获取失败时释放已借用的路径。
	if (!c_name) {
		env->ReleaseStringUTFChars(j_path, c_path);
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	// 最后取得二进制值，失败时同时归还路径和名字。
	c_buf = env->GetByteArrayElements(j_buf, NULL);
	if (!c_buf) {
		env->ReleaseStringUTFChars(j_path, c_path);
		env->ReleaseStringUTFChars(j_name, c_name);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 三个标志是互斥枚举，不能按独立位拆解。
	switch (j_flags) {
	// 仅当属性尚不存在时才允许创建。
	case JAVA_XATTR_CREATE:
		flags = CEPH_XATTR_CREATE;
		break;
	// 仅当属性已经存在时才允许覆盖。
	case JAVA_XATTR_REPLACE:
		flags = CEPH_XATTR_REPLACE;
		break;
	// Java 的 NONE 对应底层零标志，允许创建或覆盖。
	case JAVA_XATTR_NONE:
		flags = 0;
		break;
	// 未知枚举值必须先归还两个字符串和输入数组，再抛参数异常。
	default:
		env->ReleaseStringUTFChars(j_path, c_path);
		env->ReleaseStringUTFChars(j_name, c_name);
		env->ReleaseByteArrayElements(j_buf, c_buf, JNI_ABORT);
		cephThrowIllegalArg(env, "setxattr flag");
		return -1;
	}

	ldout(cct, 10) << "jni: setxattr: path " << c_path << " name " << c_name
		<< " len " << j_size << " flags " << flags << dendl;

	// 沿末级链接写入目标属性，显式字节数允许值中包含零字节。
	ret = ceph_setxattr(cmount, c_path, c_name, c_buf, j_size, flags);

	ldout(cct, 10) << "jni: setxattr: exit ret " << ret << dendl;

	// 无论底层是否接受写入，都结束对两个字符串的借用。
	env->ReleaseStringUTFChars(j_path, c_path);
	env->ReleaseStringUTFChars(j_name, c_name);
	// 数组只作输入，释放时无需把临时副本复制回 Java。
	env->ReleaseByteArrayElements(j_buf, c_buf, JNI_ABORT);

	// 属性存在性条件未满足等错误交给调用方决定是否重试。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_lsetxattr
 * Signature: (JLjava/lang/String;Ljava/lang/String;[BJI)I
 */
// 按创建或替换条件修改末级链接本身的扩展属性。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1lsetxattr
	(JNIEnv *env, jclass clz, jlong j_mntp, jstring j_path, jstring j_name,
	 jbyteArray j_buf, jlong j_size, jint j_flags)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_path;
	const char *c_name;
	jsize buf_size;
	jbyte *c_buf;
	int ret, flags;

	// 路径、属性名和值数组均不能是空引用。
	CHECK_ARG_NULL(j_path, "@path is null", -1);
	CHECK_ARG_NULL(j_name, "@name is null", -1);
	CHECK_ARG_NULL(j_buf, "@buf is null", -1);
	// 写入长度不能为负，且操作须在已挂载实例上进行。
	CHECK_ARG_BOUNDS(j_size < 0, "@size is negative", -1);
	CHECK_MOUNTED(cmount, -1);

	// 校验值数组实际容量，防止越过给定字节区读取。
	buf_size = env->GetArrayLength(j_buf);
	CHECK_ARG_BOUNDS(j_size > buf_size, "@size > @buf.length", -1);

	c_path = env->GetStringUTFChars(j_path, NULL);
	if (!c_path) {
		// 路径无法转换时跳过后续资源获取。
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	c_name = env->GetStringUTFChars(j_name, NULL);
	if (!c_name) {
		// 属性名转换失败时仅需归还链接路径。
		env->ReleaseStringUTFChars(j_path, c_path);
		cephThrowInternal(env, "Failed to pin memory");
		return -1;
	}

	c_buf = env->GetByteArrayElements(j_buf, NULL);
	// 数组借用失败则回收前面取得的两份字符。
	if (!c_buf) {
		env->ReleaseStringUTFChars(j_path, c_path);
		env->ReleaseStringUTFChars(j_name, c_name);
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	// 将 Java 的存在性选项逐一映射为底层标志。
	switch (j_flags) {
	// 创建选项拒绝覆盖已有属性。
	case JAVA_XATTR_CREATE:
		flags = CEPH_XATTR_CREATE;
		break;
	// 替换选项要求同名属性已存在。
	case JAVA_XATTR_REPLACE:
		flags = CEPH_XATTR_REPLACE;
		break;
	// 不限制是否已存在时清空底层条件位。
	case JAVA_XATTR_NONE:
		flags = 0;
		break;
	// 非法选项不提交写操作，先解除全部借用再报告参数错误。
	default:
		env->ReleaseStringUTFChars(j_path, c_path);
		env->ReleaseStringUTFChars(j_name, c_name);
		env->ReleaseByteArrayElements(j_buf, c_buf, JNI_ABORT);
		cephThrowIllegalArg(env, "lsetxattr flag");
		return -1;
	}

	ldout(cct, 10) << "jni: lsetxattr: path " << c_path << " name " << c_name
		<< " len " << j_size << " flags " << flags << dendl;

	// 使用不跟随链接的接口，仅传递数组中选定长度的值。
	ret = ceph_lsetxattr(cmount, c_path, c_name, c_buf, j_size, flags);

	ldout(cct, 10) << "jni: lsetxattr: exit ret " << ret << dendl;

	// 先归还路径和名字，再丢弃只读输入数组可能产生的副本。
	env->ReleaseStringUTFChars(j_path, c_path);
	env->ReleaseStringUTFChars(j_name, c_name);
	env->ReleaseByteArrayElements(j_buf, c_buf, JNI_ABORT);

	// 底层拒绝写入时不会改用跟随链接的接口重试。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_file_stripe_unit
 * Signature: (JI)I
 */
// 查询已打开文件布局中的条带单元字节数。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1file_1stripe_1unit
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 布局来自当前挂载的描述符表，必须先确认挂载有效。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: get_file_stripe_unit: fd " << (int)j_fd << dendl;

	// 读取该文件的实际布局，不用创建时的输入参数推断结果。
	ret = ceph_get_file_stripe_unit(cmount, (int)j_fd);

	ldout(cct, 10) << "jni: get_file_stripe_unit: exit ret " << ret << dendl;

	// 非负返回值直接作为字节数，负值才表示查询错误。
	if (ret < 0)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_file_replication
 * Signature: (JI)I
 */
// 通过文件所在的数据池查询池配置的大小。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1file_1replication
	(JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 未挂载时不能解析文件描述符对应的池。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: get_file_replication: fd " << (int)j_fd << dendl;

	// 底层先取文件布局的池编号，再从 OSDMap 读取池的 size。
	ret = ceph_get_file_replication(cmount, (int)j_fd);

	ldout(cct, 10) << "jni: get_file_replication: exit ret " << ret << dendl;

	// 池不存在等错误单独上报，成功值不表示某次写入收到的确认数。
	if (ret < 0)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_file_pool_name
 * Signature: (JI)Ljava/lang/String;
 */
// 根据已打开文件的布局取得数据池名，允许两次查询之间名字变长。
JNIEXPORT jstring JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1file_1pool_1name
  (JNIEnv *env, jclass clz, jlong j_mntp, jint j_fd)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	jstring pool = NULL;
	int ret, buflen = 0;
	char *buf = NULL;

	// 先确认挂载有效，再由底层根据描述符解析池编号。
	CHECK_MOUNTED(cmount, NULL);

	ldout(cct, 10) << "jni: get_file_pool_name: fd " << (int)j_fd << dendl;

	// 每轮重新探测名称长度，避免沿用已过期的容量。
	for (;;) {
		/* get pool name length (len==0) */
		// 零容量只查询名字字节数，返回长度不包括终止符。
		ret = ceph_get_file_pool_name(cmount, (int)j_fd, NULL, 0);
		// 探测失败时退出循环，交给统一错误分支。
		if (ret < 0)
			break;

		/* allocate buffer */
		// 若因容量变化重试，先释放上轮数组再按新长度分配。
		if (buf)
			delete [] buf;
		buflen = ret;
		buf = new (std::nothrow) char[buflen+1]; /* +1 for '\0' */
		// 分配失败时直接走清理出口，保留内存不足异常。
		if (!buf) {
			cephThrowOutOfMemory(env, "head allocation failed");
			goto out;
		}
		// 多清零一个字节，即使底层恰好写满也有字符串终止符。
		memset(buf, 0, (buflen+1)*sizeof(*buf));

		/* handle zero-length pool name!? */
		// 空名沿用已清零的数组，避免再次以零容量探测。
		if (buflen == 0)
			break;

		/* fill buffer */
		// 第二次调用只交出名字所占空间，保留额外的末尾零字节。
		ret = ceph_get_file_pool_name(cmount, (int)j_fd, buf, buflen);
		// 名字变长则重新探测，其他结果直接结束循环。
		if (ret == -ERANGE) /* size changed! */
			continue;
		else
			break;
	}

	ldout(cct, 10) << "jni: get_file_pool_name: ret " << ret << dendl;

	// 负结果抛异常，成功才复制池名为 Java 字符串。
	if (ret < 0)
		handle_error(env, ret);
	else
		pool = env->NewStringUTF(buf);

out:
	// 正常返回和探测失败都要释放可能仍持有的数组。
	if (buf)
	delete [] buf;

	return pool;
}

/**
 * Class: com_ceph_fs_CephMount
 * Method: native_ceph_get_default_data_pool_name
 * Signature: (J)Ljava/lang/String;
 */
// 读取文件系统默认数据池名，无需提供已打开的文件。
JNIEXPORT jstring JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1default_1data_1pool_1name
  (JNIEnv *env, jclass clz, jlong j_mntp)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	jstring pool = NULL;
	int ret, buflen = 0;
	char *buf = NULL;
        
	// 从挂载获得默认池，未挂载时直接报告状态异常。
	CHECK_MOUNTED(cmount, NULL);
	 
	ldout(cct, 10) << "jni: get_default_data_pool_name" << dendl;

	// 先以零容量查询默认池名占用的字节数。
	ret = ceph_get_default_data_pool_name(cmount, NULL, 0);
	// 首次探测失败直接返回初始空引用，此分支没有调用错误映射。
	if (ret < 0)
		goto out;
	buflen = ret;
	// 为名称额外预留一个终止字节，分配失败时挂起内存异常。
	buf = new (std::nothrow) char[buflen+1]; /* +1 for '\0' */
	if (!buf) {
		cephThrowOutOfMemory(env, "head allocation failed");
		goto out;
	}
	// 将整个数组清零，确保底层写满指定长度后仍可按字符串读取。
	memset(buf, 0, (buflen+1)*sizeof(*buf));
	// 仅按首次探测的容量读取一次，这里没有变长重试循环。
	ret = ceph_get_default_data_pool_name(cmount, buf, buflen);
	
	ldout(cct, 10) << "jni: get_default_data_pool_name: ret " << ret << dendl;
	
	// 第二次读取失败会抛异常，成功则复制到 Java 字符串。
	if (ret < 0)
		handle_error(env, ret);
	else
		pool = env->NewStringUTF(buf);

out:
	// 结果已经复制或查询失败，统一释放本地名称数组。
	if (buf)
	delete [] buf;

	return pool;        
}


/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_localize_reads
 * Signature: (JZ)I
 */
// 切换当前客户端的就近读取偏好，不改变文件的条带布局。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1localize_1reads
	(JNIEnv *env, jclass clz, jlong j_mntp, jboolean j_on)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	// 将 Java 布尔值转换成底层使用的开关值。
	int ret, val = j_on ? 1 : 0;

	// 只有激活的挂载才有可调整的客户端。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: localize_reads: val " << val << dendl;

	// 非零设置 LOCALIZE_READS，零清除此标志，实际选址由下层处理。
	ret = ceph_localize_reads(cmount, val);

	ldout(cct, 10) << "jni: localize_reads: exit ret " << ret << dendl;

	// 设置失败时向调用者报告状态。
	if (ret)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_stripe_unit_granularity
 * Signature: (J)I
 */
// 查询条带单元的最小粒度，供设置布局时选择字节数。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1stripe_1unit_1granularity
	(JNIEnv *env, jclass clz, jlong j_mntp)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 即使结果是常量，此接口仍要求实例已挂载。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: get_stripe_unit_granularity" << dendl;

	// 底层返回 CEPH_MIN_STRIPE_UNIT，无需查询具体文件。
	ret = ceph_get_stripe_unit_granularity(cmount);

	ldout(cct, 10) << "jni: get_stripe_unit_granularity: exit ret " << ret << dendl;

	// 负结果走异常路径，成功值按字节返回。
	if (ret < 0)
		handle_error(env, ret);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_pool_id
 * Signature: (JLjava/lang/String;)I
 */
// 将数据池名称解析成 Java 可接收的整数编号。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1pool_1id
  (JNIEnv *env, jclass clz, jlong j_mntp, jstring jname)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	const char *c_name;
	int ret;

	// 先检查挂载，再拒绝空名称引用，空字符串另由底层判断。
	CHECK_MOUNTED(cmount, -1);
	CHECK_ARG_NULL(jname, "@name is null", -1);

	c_name = env->GetStringUTFChars(jname, NULL);
	// 取得名称失败时没有可用于查表的键。
	if (!c_name) {
		cephThrowInternal(env, "failed to pin memory");
		return -1;
	}

	ldout(cct, 10) << "jni: get_pool_id: name " << c_name << dendl;

	// 根据池名查询编号，底层保留负值范围用于错误。
	ret = ceph_get_pool_id(cmount, c_name);
	// 负结果挂起异常后仍继续执行名称清理。
	if (ret < 0)
		handle_error(env, ret);

	ldout(cct, 10) << "jni: get_pool_id: ret " << ret << dendl;

	// 归还查表用的字符，返回的整数不依赖名称存储。
	env->ReleaseStringUTFChars(jname, c_name);

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_pool_replication
 * Signature: (JI)I
 */
// 直接按池编号查询配置大小，省去通过文件布局定位池的步骤。
JNIEXPORT jint JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1pool_1replication
  (JNIEnv *env, jclass clz, jlong j_mntp, jint jpoolid)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
	int ret;

	// 查询依赖挂载客户端维护的集群映射。
	CHECK_MOUNTED(cmount, -1);

	ldout(cct, 10) << "jni: get_pool_replication: poolid " << jpoolid << dendl;

	// 客户端从当前 OSDMap 查池，缺失时返回 ENOENT。
	ret = ceph_get_pool_replication(cmount, jpoolid);
	// 保留非负配置值，查找失败则交给异常映射。
	if (ret < 0)
		handle_error(env, ret);

	ldout(cct, 10) << "jni: get_pool_replication: ret " << ret << dendl;

	return ret;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_file_extent_osds
 * Signature: (JIJ)Lcom/ceph/fs/CephFileExtent;
 */
// 从指定文件偏移开始，返回本条带单元的剩余长度和当前负责该对象的 OSD。
JNIEXPORT jobject JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1file_1extent_1osds
  (JNIEnv *env, jclass clz, jlong mntp, jint fd, jlong off)
{
  struct ceph_mount_info *cmount = get_ceph_mount(mntp);
  CephContext *cct = ceph_get_mount_context(cmount);
  // 只有构造器成功后才有区间结果，失败出口默认返回空引用。
  jobject extent = NULL;
  int ret, nosds, *osds = NULL;
  jintArray osd_array;
  loff_t len;

	// Java 实例读锁阻止卸载，但不会把两次查询固定在同一版 OSDMap。
	CHECK_MOUNTED(cmount, NULL);

	ldout(cct, 10) << "jni: get_file_extent_osds: fd " << fd << " off " << off << dendl;

  // 每轮都重新取得所需的编号个数，文件偏移始终不变。
  for (;;) {
    /* get pg size */
    // 客户端按该偏移的一字节定位对象，经 Objecter 查询 PG 的实际服务集合。
    ret = ceph_get_file_extent_osds(cmount, fd, off, NULL, NULL, 0);
    // 无效描述符或空服务集合等错误直接结束探测。
    if (ret < 0)
      break;

    /* alloc osd id array */
    // 重试前丢弃上轮数组，按本轮的元素个数分配整型空间。
    if (osds)
      delete [] osds;
    nosds = ret;
    // 这里使用普通数组分配，未像池名缓冲区那样显式转换内存不足错误。
    osds = new int[nosds];

    /* get osd ids */
    // 再查时同时取回编号和距下一条带边界的字节数，长度未按文件末尾裁剪。
    ret = ceph_get_file_extent_osds(cmount, fd, off, &len, osds, nosds);
    // 两次查询间集合变大才会容量不足，重新探测而不返回残缺的编号列表。
    if (ret == -ERANGE)
      continue;
    else
      break;
  }

	ldout(cct, 10) << "jni: get_file_extent_osds: ret " << ret << dendl;

  // 其余负结果经异常映射后统一清理，不构造区间。
  if (ret < 0) {
    handle_error(env, ret);
    goto out;
  }

  // 集合也可能缩小，复制数量以第二次查询的实际返回值为准。
  nosds = ret;

  // 按实际元素数分配 Java 数组，失败时仍要释放本地数组。
  osd_array = env->NewIntArray(nosds);
  if (!osd_array)
    goto out;

  // 从下标零复制整组编号，保留底层返回顺序。
  env->SetIntArrayRegion(osd_array, 0, nosds, osds);
  // 数组填充出错时不能继续调用 Java 构造器。
  if (env->ExceptionOccurred())
    goto out;

  // 以请求偏移为起点构造区间，长度为条带单元大小减去单元内偏移。
  extent = env->NewObject(cephfileextent_cls, cephfileextent_ctor_fid, off, len, osd_array);
  // 构造失败保留虚拟机异常并进入同一清理路径。
  if (!extent)
    goto out;

out:
  // 编号已复制到 Java 数组，成功与失败都可释放本地存储。
  if (osds)
    delete [] osds;

  return extent;
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_osd_crush_location
 * Signature: (JI)[Ljava/lang/String;
 */
// 把 OSD 所在的 CRUSH 层级转换成类型与名称交替出现的字符串数组。
JNIEXPORT jobjectArray JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1osd_1crush_1location
  (JNIEnv *env, jclass clz, jlong j_mntp, jint osdid)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
  jobjectArray path = NULL;
  // 暂存每层的两个字符串，供 Java 按相邻下标组装 Bucket。
  vector<string> str_path;
	int ret, bufpos, buflen = 0;
  char *buf = NULL;

	// 查询拓扑需要已挂载客户端持有的集群映射。
	CHECK_MOUNTED(cmount, NULL);

  ldout(cct, 10) << "jni: osd loc: osd " << osdid << dendl;

  // 拓扑路径可能在两次读取间变化，每轮重新探测所需空间。
  for (;;) {
    /* get length of the location path */
    // 返回的是所有类型、名称及各自终止符的总字节数。
    ret = ceph_get_osd_crush_location(cmount, osdid, NULL, 0);
    // 探测失败不再分配，退出循环处理错误。
    if (ret < 0)
      break;

    /* alloc path buffer */
    // 重试时先释放旧路径，再按新字节数准备缓冲区。
    if (buf)
      delete [] buf;
    buflen = ret;
    // 此处按字节分配路径，普通数组分配失败没有本地异常转换分支。
    buf = new char[buflen+1];
    memset(buf, 0, buflen*sizeof(*buf));

    /* empty path */
    // 空路径省去第二次调用，后面生成零长度数组。
    if (buflen == 0)
      break;

    /* get the path */
    // 读取完整路径，返回值界定随后可以解析的字节范围。
    ret = ceph_get_osd_crush_location(cmount, osdid, buf, buflen);
    // 空间不足时放弃已写入的前缀，重新获取整个层级。
    if (ret == -ERANGE)
      continue;
    else
      break;
  }

  ldout(cct, 10) << "jni: osd loc: osd " << osdid << " ret " << ret << dendl;

  // 其他错误不能解释成空路径，抛出异常后清理。
  if (ret < 0) {
    handle_error(env, ret);
    goto out;
  }

  bufpos = 0;
  // 每轮消费一对以零结尾的字符串，直到达到实际返回的字节数。
  while (bufpos < ret) {
    string type(buf + bufpos);
    // 跨过类型的终止符后才是同层名称。
    bufpos += type.size() + 1;
    string name(buf + bufpos);
    // 名称之后是下一层，保存顺序须与 Java 的二元分组一致。
    bufpos += name.size() + 1;
    str_path.push_back(type);
    str_path.push_back(name);
  }

  // 数组长度是层级数的两倍，分配失败跳到本地清理。
  path = env->NewObjectArray(str_path.size(), env->FindClass("java/lang/String"), NULL);
  if (!path)
    goto out;

  // 逐项复制类型和名称，字符串创建失败时保留虚拟机异常。
  for (unsigned i = 0; i < str_path.size(); i++) {
    jstring ent = env->NewStringUTF(str_path[i].c_str());
    if (!ent)
      goto out;
    // 写数组后检查异常，避免继续填入后续层级。
    env->SetObjectArrayElement(path, i, ent);
    if (env->ExceptionOccurred())
      goto out;
    // 已存入数组的字符串不再需要独立局部引用。
    env->DeleteLocalRef(ent);
  }

out:
  // 无论在哪一步停止，都释放最近一轮的路径缓冲区。
  if (buf)
    delete [] buf;

  return path;
}

/*
 * sockaddrToInetAddress uses with the following license, and is adapted for
 * use in this project by using Ceph JNI exception utilities.
 *
 * ----
 *
 * Copyright (C) 2010 The Android Open Source Project
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// 将原生地址转换为 Java IP 地址，可选地另行返回主机字节序端口。
jobject sockaddrToInetAddress(JNIEnv* env, const sockaddr_storage& ss, jint* port) {
    // Convert IPv4-mapped IPv6 addresses to IPv4 addresses.
    // The RI states "Java will never return an IPv4-mapped address".
    const sockaddr_in6& sin6 = reinterpret_cast<const sockaddr_in6&>(ss);
    // 仅当地址族是 IPv6 且符合 IPv4 映射前缀时提取其中的四字节地址。
    if (ss.ss_family == AF_INET6 && IN6_IS_ADDR_V4MAPPED(&sin6.sin6_addr)) {
        // Copy the IPv6 address into the temporary sockaddr_storage.
        // 在副本中重排字段，保留调用方传入的原始地址。
        sockaddr_storage tmp;
        memset(&tmp, 0, sizeof(tmp));
        memcpy(&tmp, &ss, sizeof(sockaddr_in6));
        // Unmap it into an IPv4 address.
        sockaddr_in& sin = reinterpret_cast<sockaddr_in&>(tmp);
        // 改写地址族并保留网络字节序端口，从末四字节取出 IPv4 地址。
        sin.sin_family = AF_INET;
        sin.sin_port = sin6.sin6_port;
        memcpy(&sin.sin_addr.s_addr, &sin6.sin6_addr.s6_addr[12], 4);
        // Do the regular conversion using the unmapped address.
        // 递归时地址族已变为 IPv4，直接复用普通地址转换路径。
        return sockaddrToInetAddress(env, tmp, port);
    }

    const void* rawAddress;
    size_t addressLength;
    // 端口和作用域默认为零，只有对应地址族提供时才更新。
    int sin_port = 0;
    int scope_id = 0;
    // IPv4 地址保留网络序的四个字节，只对端口转换字节序。
    if (ss.ss_family == AF_INET) {
        const sockaddr_in& sin = reinterpret_cast<const sockaddr_in&>(ss);
        rawAddress = &sin.sin_addr.s_addr;
        addressLength = 4;
        sin_port = ntohs(sin.sin_port);
    // IPv6 需要十六字节地址，并保留区分链路范围的作用域编号。
    } else if (ss.ss_family == AF_INET6) {
        const sockaddr_in6& sin6 = reinterpret_cast<const sockaddr_in6&>(ss);
        rawAddress = &sin6.sin6_addr.s6_addr;
        addressLength = 16;
        sin_port = ntohs(sin6.sin6_port);
        scope_id = sin6.sin6_scope_id;
    // 本地套接字先按路径取字节，后续会拒绝作为 OSD 地址返回。
    } else if (ss.ss_family == AF_UNIX) {
        const sockaddr_un& sun = reinterpret_cast<const sockaddr_un&>(ss);
        rawAddress = &sun.sun_path;
        addressLength = strlen(sun.sun_path);
    } else {
        // We can't throw SocketException. We aren't meant to see bad addresses, so seeing one
        // really does imply an internal error.
        //jniThrowExceptionFmt(env, "java/lang/IllegalArgumentException",
        //                     "sockaddrToInetAddress unsupported ss_family: %i", ss.ss_family);
        // 未识别的地址族立即抛参数异常，避免读取未确定的地址长度。
        cephThrowIllegalArg(env, "sockaddrToInetAddress unsupposed ss_family");
        return NULL;
    }
    // 只有调用方提供输出位置才写回端口，OSD 地址入口会省略它。
    if (port != NULL) {
        *port = sin_port;
    }

    // 用作用域对象管理临时字节数组，所有正常返回路径都会清理局部引用。
    ScopedLocalRef<jbyteArray> byteArray(env, env->NewByteArray(addressLength));
    // 数组分配失败时直接返回，保留虚拟机异常。
    if (byteArray.get() == NULL) {
        return NULL;
    }
    // 将地址原始字节复制到 Java 数组，后续工厂无需解析字符串。
    env->SetByteArrayRegion(byteArray.get(), 0, addressLength,
			    reinterpret_cast<jbyte*>(const_cast<void*>(rawAddress)));

    // 即使路径长度碰巧为四或十六，也不能按 IP 地址解释本地套接字。
    if (ss.ss_family == AF_UNIX) {
        // Note that we get here for AF_UNIX sockets on accept(2). The unix(7) man page claims
        // that the peer's sun_path will contain the path, but in practice it doesn't, and the
        // peer length is returned as 2 (meaning only the sun_family field was set).
        //
        // Ceph Note: this isn't supported. inetUnixAddress appears to just be
        // something in Dalvik/Android stuff.
        cephThrowInternal(env, "OSD address should never be a UNIX socket");
        return NULL;
        //static jmethodID ctor = env->GetMethodID(JniConstants::inetUnixAddressClass, "<init>", "([B)V");
        //return env->NewObject(JniConstants::inetUnixAddressClass, ctor, byteArray.get());
    }

    // 四字节地址使用不带作用域参数的静态工厂。
    if (addressLength == 4) {
      // 首次进入该分支时按完整签名缓存方法标识。
      static jmethodID getByAddressMethod = env->GetStaticMethodID(JniConstants::inetAddressClass,
          "getByAddress", "(Ljava/lang/String;[B)Ljava/net/InetAddress;");
      // 方法查找失败时不调用空标识，静态变量也不会在下次调用时重新初始化。
      if (getByAddressMethod == NULL) {
        return NULL;
      }
      // 主机名传空，仅用地址字节构造 InetAddress。
      return env->CallStaticObjectMethod(JniConstants::inetAddressClass, getByAddressMethod,
          NULL, byteArray.get());
    // 十六字节地址选择可接收作用域编号的 IPv6 重载。
    } else if (addressLength == 16) {
      // 单独缓存 IPv6 工厂的方法标识，其返回类型与四字节分支不同。
      static jmethodID getByAddressMethod = env->GetStaticMethodID(JniConstants::inet6AddressClass,
          "getByAddress", "(Ljava/lang/String;[BI)Ljava/net/Inet6Address;");
      // 找不到指定重载时直接退出，临时数组由作用域对象清理。
      if (getByAddressMethod == NULL) {
        return NULL;
      }
      // 将作用域与地址字节一起传给工厂，保留链路本地地址所需的信息。
      return env->CallStaticObjectMethod(JniConstants::inet6AddressClass, getByAddressMethod,
          NULL, byteArray.get(), scope_id);
    } else {
      // 经过地址族筛选后长度只能是四或十六，违反该条件会终止进程。
      abort();
      return NULL;
    }
}

/*
 * Class:     com_ceph_fs_CephMount
 * Method:    native_ceph_get_osd_addr
 * Signature: (JI)Ljava/net/InetAddress;
 */
// 查询指定 OSD 在当前映射中的网络地址，返回不含端口的 Java 对象。
JNIEXPORT jobject JNICALL Java_com_ceph_fs_CephMount_native_1ceph_1get_1osd_1addr
  (JNIEnv *env, jclass clz, jlong j_mntp, jint osd)
{
	struct ceph_mount_info *cmount = get_ceph_mount(j_mntp);
	CephContext *cct = ceph_get_mount_context(cmount);
  struct sockaddr_storage addr;
  int ret;

	// 查址需要已挂载的客户端，未挂载时不读取地址结构。
	CHECK_MOUNTED(cmount, NULL);

  ldout(cct, 10) << "jni: get_osd_addr: osd " << osd << dendl;

  // 客户端从 OSDMap 取该编号的首个地址，底层将其复制到本地结构。
  ret = ceph_get_osd_addr(cmount, osd, &addr);

  ldout(cct, 10) << "jni: get_osd_addr: ret " << ret << dendl;

  // 编号不存在等错误先转成异常，避免转换未填充的地址。
  if (ret < 0) {
    handle_error(env, ret);
    return NULL;
  }

  // 传空端口指针，仅返回 InetAddress，临时字节数组由转换函数管理。
  return sockaddrToInetAddress(env, addr, NULL);
}
