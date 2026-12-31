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

#include <string.h>
#include <stdio.h>
#include <unistd.h>
#include <errno.h>
#include <fcntl.h>
#include <keyutils.h>

#include "include/compat.h"
#include "common/armor.h"
#include "common/safe_io.h"

// 读取密钥文件首行，输出仍为文本，解码留给内核密钥提交路径。
int read_secret_from_file(const char *filename, char *secret, size_t max_len)
{
  char *end;
  int fd;
  int len;

  // 只读打开，成功后由本函数负责关闭描述符。
  fd = open(filename, O_RDONLY);
  // 打开失败时尚未取得描述符，可直接返回负错误码。
  if (fd < 0) {
    perror("unable to read secretfile");
    return -errno;
  }
  // 最多读取指定字节数，底层遇到中断重试，文件结束可短读。
  len = safe_read(fd, secret, max_len);
  // 空文件与读取失败都不能提供密钥内容。
  if (len <= 0) {
    perror("unable to read secret from file");
    // 先归还描述符，再保留读错误或把零字节转换为无数据错误。
    close(fd);
    return len ? len : -ENODATA;
  }
  end = secret;
  // 只保留首个空字符、换行或回车前的内容，首行为空仍可能返回成功。
  while (end < secret + len && *end && *end != '\n' && *end != '\r')
    end++;
  // 若读满且未遇到分隔符，终止符会写到下标 max_len，目标需另留一字节。
  *end = '\0';
  // 文本已经留在调用方缓冲区，关闭文件后无需再持有描述符。
  close(fd);

  return 0;
}

// 将文本密钥解码为二进制并按名称提交到进程密钥环。
int set_kernel_secret(const char *secret, const char *key_name)
{
  /* try to submit key to kernel via the keys api */
  key_serial_t serial;
  int ret;
  // 输入按以空字符结尾的文本计长。
  int secret_len = strlen(secret);
  // 按每四个编码字符对应三个字节估算栈上空间并留出余量。
  char payload[((secret_len * 3) / 4) + 4];

  // 空文本在调用解码器前即被拒绝。
  if (!secret_len) {
    fprintf(stderr, "secret is empty.\n");
    return -EINVAL;
  }

  // 输入和输出各自传入尾后地址，成功返回有效载荷字节数。
  ret = ceph_unarmor(payload, payload+sizeof(payload), secret, secret+secret_len);
  // 解码失败时原样返回负错误码，不向内核提交部分结果。
  if (ret < 0) {
    char error_buf[80];
    fprintf(stderr, "secret is not valid base64: %s.\n",
	    ceph_strerror_r(-ret, error_buf, sizeof(error_buf)));
    return ret;
  }

  // 二进制内容可以含零字节，因此按解码长度提交。
  serial = add_key("ceph", key_name, payload, ret, KEY_SPEC_PROCESS_KEYRING);
  // 内核失败时将系统错误转换成调用方约定的负值。
  if (serial == -1) {
    ret = -errno;
  }

  // 成功返回解码字节数，内核分配的序号只用于判错。
  return ret;
}

// 按类型和名称请求已有密钥，只向上层报告能否取得。
int is_kernel_secret(const char *key_name)
{
  key_serial_t serial;
  // 使用用户密钥环作为请求目标，未提供额外的调用信息。
  serial = request_key("ceph", key_name, NULL, KEY_SPEC_USER_KEYRING);
  // 所有请求失败都折叠为假，调用方无法据此区分失败原因。
  return serial != -1;
}
