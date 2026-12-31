// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#if defined(__FreeBSD__) || defined(_AIX)
#include <sys/socket.h>
#include <netinet/in.h>
#endif
#include <netdb.h>

// 输出从 128 字节起步，扩容时也按此粒度向上取整。
#define BUF_SIZE 128
#define ROUND_UP_128(x) (-(-(x) & -128))

// 从上次的终止符位置追加字符串，返回下一次写入的字节偏移。
int safe_cat(char **pstr, int *plen, int pos, const char *src)
{
  // 输入片段不含末尾零的长度决定游标增量。
  size_t len2 = strlen(src);
  // 申请空间时还要给新的终止符留一个字节。
  size_t new_size = pos + len2 + 1;
  // 这里只读取调用方的容量值，扩容后未回写，超过初始容量的后续追加仍会请求重分配。
  if (*plen < new_size) {
    size_t round_up = ROUND_UP_128(new_size);
    // 重分配可能移动整个结果串，先用临时指针接收。
    void* p = realloc(*pstr, round_up);
    // 与首次分配失败不同，追加途中内存不足会直接终止进程。
    if (!p) {
      printf("Out of memory\n");
      exit(1);
    } else {
      // 把可能变化的基址传回解析循环，已有偏移仍然有效。
      *pstr = p;
    }
  }
  // 连同末尾零一起复制，使每次追加后的结果都能作为 C 字符串读取。
  memcpy(*pstr + pos, src, len2 + 1);
  return pos + len2;
}

// 同步展开监视器主机列表，成功时调用方负责释放新分配的数字地址串。
char *resolve_addrs(const char *orig_str)
{
  int len = BUF_SIZE;
  // 输出与可修改的分词副本分开分配，便于单独移交结果。
  char *new_str = (char *)malloc(len);

  // 尚未创建分词副本，分配失败可直接向调用方返回空指针。
  if (!new_str) {
    return NULL;
  }

  // 分词进度保存在本次调用的栈上，各次解析互不共用游标。
  char *saveptr = NULL;
  // 分隔端口和括号时要原地写零，原始配置串保持不变。
  char *buf = strdup(orig_str);
  const char *delim = ",; ";

  // 跳过连续分隔符，取出第一个非空主机项。
  char *tok = strtok_r(buf, delim, &saveptr);

  // 结果串从首次追加开始才有终止符，空输入或仅含分隔符时内容未初始化。
  int pos = 0;

  // 每个主机项独立拆分端口，并可能展开成多个地址。
  while (tok) {
    struct addrinfo hint;
    struct addrinfo *res, *ores;
    char *firstcolon, *lastcolon, *bracecolon;
    int r;
    // 方括号状态按输入项重置，同一项的多条解析结果共用它。
    int brackets = 0;

    // 比较首尾冒号的位置，避免把裸 IPv6 的最后一段误当成端口。
    firstcolon = strchr(tok, ':');
    lastcolon = strrchr(tok, ':');
    bracecolon = strstr(tok, "]:");

    char *port_str = 0;
    // 只有一个冒号时将其替换为主机名的结束符。
    if (firstcolon && firstcolon == lastcolon) {
      /* host:port or a.b.c.d:port */
      *firstcolon = 0;
      port_str = firstcolon + 1;
    // 多个冒号时只识别右方括号后紧跟的端口分隔符。
    } else if (bracecolon) {
      /* [ipv6addr]:port */
      port_str = bracecolon + 1;
      // 先保留主机部分的右括号，再让端口指针越过冒号。
      *port_str = 0;
      port_str++;
    }
    // 空端口按未提供服务名处理，输出也省去冒号。
    if (port_str && !*port_str)
      port_str = NULL;

    // 解析器需要去掉成对括号的主机文本，输出时再按标记补回。
    if (*tok == '[' &&
	tok[strlen(tok)-1] == ']') {
      tok[strlen(tok)-1] = 0;
      tok++;
      brackets = 1;
    }

    //printf("name '%s' port '%s'\n", tok, port_str);

    // FIPS zeroization audit 20191115: this memset is fine.
    // 清空未指定的查询选项，同时允许两种地址族的 TCP 流地址。
    memset(&hint, 0, sizeof(hint));
    hint.ai_family = AF_UNSPEC;
    hint.ai_socktype = SOCK_STREAM;
    hint.ai_protocol = IPPROTO_TCP;

    // 当前线程等待系统解析主机和服务，结果链由本轮负责释放。
    r = getaddrinfo(tok, port_str, &hint, &res);
    // 这里仅对负返回值走失败路径，已拼好的其他主机地址也一并丢弃。
    if (r < 0) {
      printf("server name not found: %s (%s)\n", tok,
	     gai_strerror(r));
      free(new_str);
      free(buf);
      return 0;
    }

    /* build resolved addr list */
    // 遍历会推进结果指针，另存链首供整链释放。
    ores = res;
    while (res) {
      char host[40], port[40];
      // 请求数字主机和数字端口以便下游直接解析，这里未检查转换返回值。
      getnameinfo(res->ai_addr, res->ai_addrlen,
		  host, sizeof(host),
		  port, sizeof(port),
		  NI_NUMERICSERV | NI_NUMERICHOST);
      /*printf(" host %s port %s flags %d family %d socktype %d proto %d sanonname %s\n",
	host, port,
	res->ai_flags, res->ai_family, res->ai_socktype, res->ai_protocol,
	res->ai_canonname);*/
      // 遇到 IPv6 后同一输入项剩余的结果也会带括号。
      if (res->ai_family == AF_INET6)
	brackets = 1;  /* always surround ipv6 addrs with brackets */
      // 先写左括号再写主机，每次追加都沿用返回的末尾偏移。
      if (brackets)
	pos = safe_cat(&new_str, &len, pos, "[");
      pos = safe_cat(&new_str, &len, pos, host);
      // 右括号把 IPv6 内部的冒号与后续端口隔开。
      if (brackets)
	pos = safe_cat(&new_str, &len, pos, "]");
      // 仅在输入提供服务时追加解析出的数字端口。
      if (port_str) {
	pos = safe_cat(&new_str, &len, pos, ":");
	pos = safe_cat(&new_str, &len, pos, port);
      }
      // 同一主机还有下一条解析结果时才写内层逗号。
      res = res->ai_next;
      if (res)
	pos = safe_cat(&new_str, &len, pos, ",");
    }
    // 数字文本已复制到输出串，可以归还本轮地址链。
    freeaddrinfo(ores);

    // 沿保存的分词进度取下一项，项间统一使用逗号。
    tok = strtok_r(NULL, delim, &saveptr);
    if (tok)
      pos = safe_cat(&new_str, &len, pos, ",");

  }

  //printf("new_str is '%s'\n", new_str);
  // 释放分词副本，返回值中不再引用其中的主机或端口。
  free(buf);
  return new_str;
}
