#include "common/linux_version.h"

#include <stdio.h>
#include <string.h>
#include <sys/utsname.h>

// 从运行系统的发布字符串提取 Linux 版本，供数值比较。
int get_linux_version(void)
{
	struct utsname ubuf;
	int a, b, c;
	int n;

	// 查询失败时短路，避免读取未填充的系统名，其他系统也返回零。
	if (uname(&ubuf) || strcmp(ubuf.sysname, "Linux"))
		return 0;

	// 只统计开头成功读出的点分整数，发行版后缀不要求耗尽。
	n = sscanf(ubuf.release, "%d.%d.%d", &a, &b, &c);
	switch (n) {
	// 三段齐全时把补丁号一并交给版本宏编码。
	case 3:
		return KERNEL_VERSION(a, b, c);
	// 只有主次版本时补零，避免使用未赋值的第三段。
	case 2:
		return KERNEL_VERSION(a, b, 0);
	// 不足两段时无法形成这里要求的版本号。
	default:
		return 0;
	}
}
