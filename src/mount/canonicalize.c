/*
 * canonicalize.c -- canonicalize pathname by removing symlinks
 * Copyright (C) 1993 Rick Sladkey <jrs@world.std.com>
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU Library Public License as published by
 * the Free Software Foundation; either version 2, or (at your option)
 * any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU Library Public License for more details.
 *
 */

/*
 * This routine is part of libc.  We include it nevertheless,
 * since the libc version has some security flaws.
 *
 * TODO: use canonicalize_file_name() when exist in glibc
 */
#include <stdio.h>
#include <string.h>
#include <ctype.h>
#include <unistd.h>
#include <errno.h>
#include <stdlib.h>
#include <limits.h>

#ifndef MAXSYMLINKS
# define MAXSYMLINKS 256
#endif

// 将本地挂载点逐段展开到调用者的缓冲区，失败时由上层决定如何记账。
static char *
myrealpath(const char *path, char *resolved_path, int maxreslth) {
	int readlinks = 0;
	char *npath;
	char *link_path;
	int n;
	char *buf = NULL;

	// 写指针始终指向已展开前缀之后，后退时无需移动整段路径。
	npath = resolved_path;

	/* If it's a relative pathname use getcwd for starters. */
	// 相对路径需要从当前工作目录开始，获取失败就无法构造绝对路径。
	if (*path != '/') {
		if (!getcwd(npath, maxreslth-2))
			return NULL;
		npath += strlen(npath);
		// 当前目录为根时已有分隔符，避免重复追加。
		if (npath[-1] != '/')
			*npath++ = '/';
	} else {
		// 绝对路径先固定根目录，后续回退不能越过它。
		*npath++ = '/';
		path++;
	}

	/* Expand each slash-separated pathname component. */
	// 为链接内容额外留一个字节，供读满 PATH_MAX 字节后补结束符。
	link_path = malloc(PATH_MAX+1);
	if (!link_path)
		return NULL;
	// 每轮消费一个路径分量，遇到链接会把待处理输入换成目标和原后缀。
	while (*path != '\0') {
		/* Ignore stray "/" */
		// 连续斜杠不产生需要查询的目录项。
		if (*path == '/') {
			path++;
			continue;
		}
		// 仅跳过独立的点，保留以点开头的文件名。
		if (*path == '.' && (path[1] == '\0' || path[1] == '/')) {
			/* Ignore "." */
			path++;
			continue;
		}
		// 双点必须独占一段，回退针对已展开链接后的目录。
		if (*path == '.' && path[1] == '.' &&
		    (path[2] == '\0' || path[2] == '/')) {
			/* Backup for ".." */
			path += 2;
			// 从尾部分隔符向前找上一层边界，根目录只保留首个斜杠。
			while (npath > resolved_path+1 &&
			       (--npath)[-1] != '/')
				;
			continue;
		}
		/* Safely copy the next pathname component. */
		// 逐字节复制到下一个斜杠，未消费的后缀留给下一轮。
		while (*path != '\0' && *path != '/') {
			// 当前字节之后还需留出写入字符串结束符的位置。
			if (npath-resolved_path > maxreslth-2) {
				errno = ENAMETOOLONG;
				goto err;
			}
			*npath++ = *path++;
		}

		/* Protect against infinite loops. */
		// 每次尝试读链接都计数，普通目录也会消耗这份探测预算。
		if (readlinks++ > MAXSYMLINKS) {
			errno = ELOOP;
			goto err;
		}

		/* See if last pathname component is a symlink. */
		// 暂时封闭当前前缀，以便只查询刚追加的分量。
		*npath = '\0';

		// 返回值是目标字节数，负值还要区分普通目录项和查询失败。
		n = readlink(resolved_path, link_path, PATH_MAX);
		if (n < 0) {
			/* EINVAL means the file exists but isn't a symlink. */
			// 除普通非链接项外，缺失或无权访问等错误都终止展开。
			if (errno != EINVAL)
				goto err;
		} else {
			int m;
			char *newbuf;

			/* Note: readlink doesn't add the null byte. */
			link_path[n] = '\0';
			// 绝对目标舍弃已有目录，循环末尾会重新写入根斜杠。
			if (*link_path == '/')
				/* Start over for an absolute symlink. */
				npath = resolved_path;
			else
				/* Otherwise back up over this component. */
				// 相对目标以链接所在目录为基准，只撤销链接名本身。
				while (*(--npath) != '/')
					;

			/* Insert symlink contents into path. */
			// 剩余输入可能仍引用上一轮的缓冲区，拼接完成前必须保留它。
			m = strlen(path);
			newbuf = malloc(m + n + 1);
			if (!newbuf)
				goto err;
			// 把目标放在原后缀之前，使目标内的链接和双点也经过同一轮解析。
			memcpy(newbuf, link_path, n);
			memcpy(newbuf + n, path, m + 1);
			// 旧输入已复制完毕，后续只需持有新拼出的字符串。
			free(buf);
			path = buf = newbuf;
		}
		// 给下一段预留目录边界，链接分支会从回退后的位置继续写。
		*npath++ = '/';
	}
	/* Delete trailing slash but don't whomp a lone slash. */
	// 普通路径去掉尾斜杠，根路径必须保留唯一的斜杠。
	if (npath != resolved_path+1 && npath[-1] == '/')
		npath--;
	/* Make sure it's null terminated. */
	*npath = '\0';

	// 释放两块临时空间，结果仍由调用者持有。
	free(link_path);
	free(buf);
	return resolved_path;

 err:
	// 失败时丢弃尚未解析的输入，输出缓冲区交还调用者清理。
	free(link_path);
	free(buf);
	return NULL;
}

/*
 * Converts private "dm-N" names to "/dev/mapper/<name>"
 *
 * Since 2.6.29 (patch 784aae735d9b0bba3f8b9faef4c8b30df3bf0128) kernel sysfs
 * provides the real DM device names in /sys/block/<ptname>/dm/name
 */
// 从设备映射器的内核短名查找供挂载表记录的设备路径。
char *
canonicalize_dm_name(const char *ptname)
{
	FILE	*f;
	size_t	sz;
	char	path[268], name[256], *res = NULL;

	// 用最后一个路径分量定位对应块设备的 sysfs 名称文件。
	snprintf(path, sizeof(path), "/sys/block/%s/dm/name", ptname);
	// 名称文件不可读时让上层沿用已展开的路径。
	if (!(f = fopen(path, "r")))
		return NULL;

	/* read "<name>\n" from sysfs */
	// 按名称后跟换行的格式读取，只有换行时不构造映射路径。
	if (fgets(name, sizeof(name), f) && (sz = strlen(name)) > 1) {
		name[sz - 1] = '\0';
		snprintf(path, sizeof(path), "/dev/mapper/%s", name);
		// 复制栈上的路径，使调用者能在函数返回后持有并释放它。
		res = strdup(path);
	}
	// 打开成功后无论是否取得名称都要关闭文件。
	fclose(f);
	return res;
}

// 为挂载表生成独立的路径副本，解析失败时尽量保留原始拼写。
char *
canonicalize_path(const char *path)
{
	char *canonical;
	char *p;

	// 没有输入时无法提供可供复制的挂载点。
	if (path == NULL)
		return NULL;

	// 为展开结果及末尾分隔符和结束符分配空间。
	canonical = malloc(PATH_MAX+2);
	if (!canonical)
		return NULL;
	// 展开失败可能只写入了部分前缀，记账时改用原始路径副本。
	if (!myrealpath(path, canonical, PATH_MAX+1)) {
		free(canonical);
		return strdup(path);
	}


	// 只检查末段的 dm- 前缀和紧随的首个数字。
	p = strrchr(canonical, '/');
	if (p && strncmp(p, "/dm-", 4) == 0 && isdigit(*(p + 4))) {
		// 去掉前导斜杠后再按块设备名查找映射。
		p = canonicalize_dm_name(p+1);
		// 只有取得替代路径才释放原来的绝对路径。
		if (p) {
			free(canonical);
			return p;
		}
	}

	// 普通挂载点和未查到映射名的设备都沿用展开结果。
	return canonical;
}


