/* SPDX-License-Identifier: GPL-2.0 WITH Linux-syscall-note */
/*
 * fscrypt user API
 *
 * These ioctls can be used on filesystems that support fscrypt.  See the
 * "User API" section of Documentation/filesystems/fscrypt.rst.
 */
#ifndef _UAPI_LINUX_FSCRYPT_H
#define _UAPI_LINUX_FSCRYPT_H
#if defined(__linux__)

#include <linux/fscrypt.h>

// FUSE 受限设置策略命令按整个联合体大小检查输入。
struct fscrypt_policy_arg {
  // 两种布局共用起始版本字节，分派前先判版本。
  union {
    // 版本零对应旧策略，客户端在设置路径返回不支持。
    struct fscrypt_policy_v1 v1;
    // 受支持的策略使用主密钥标识符，由客户端检查内容和名称模式。
    struct fscrypt_policy_v2 v2;
  } policy;
}; /* output */

/* Struct passed to FS_IOC_ADD_ENCRYPTION_KEY */
// 为携带固定容量原始密钥的 ioctl 提供命令大小，接收端按通用参数头解析。
struct fscrypt_add_key64_arg {
	// FUSE 添加路径只接受标识符类型，成功后回填派生出的标识符。
	struct fscrypt_key_specifier key_spec;
	// 指明尾部实际传给 Client 的密钥字节数。
	__u32 raw_size;
	// 为零时接收端额外检查输入是否覆盖参数头和全部原始字节。
	__u32 key_id;
	// 保留与 Linux 参数头一致的尾部数据起点。
	__u32 __reserved[8];
	// 固定命令为密钥数据预留 64 字节，实际长度由 raw_size 指定。
	__u8 raw[64];
};

// 受限设置命令用联合体包装策略，使参数大小进入 ioctl 编号。
#define FS_IOC_SET_ENCRYPTION_POLICY_RESTRICTED       _IOWR('f', 19, struct fscrypt_policy_arg)
// 扩展查询命令使用带策略大小的返回结构。
#define FS_IOC_GET_ENCRYPTION_POLICY_EX_RESTRICTED    _IOWR('f', 22, struct fscrypt_get_policy_ex_arg) /* size + version */
// 固定长度命令和通用添加命令在 FUSE 中共用处理分支。
#define FS_IOC_ADD_ENCRYPTION_KEY64           _IOWR('f', 23, struct fscrypt_add_key64_arg)
#endif
#endif
