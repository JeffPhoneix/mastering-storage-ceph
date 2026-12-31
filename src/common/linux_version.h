#ifndef CEPH_LINUX_VERSION_H
#define CEPH_LINUX_VERSION_H

#ifdef __cplusplus
extern "C" {
#endif

#ifdef HAVE_LINUX_VERSION_H
# include <linux/version.h>
#endif

// 系统头未提供版本宏时，按主版本左移十六位、次版本左移八位再加补丁号。
#ifndef KERNEL_VERSION
# define KERNEL_VERSION(a,b,c) (((a) << 16) + ((b) << 8) + (c))
#endif

// 返回运行内核的版本编码，查询失败或无法识别时返回零。
int get_linux_version(void);

#ifdef __cplusplus
}
#endif

#endif /* CEPH_LINUX_VERSION_H */
