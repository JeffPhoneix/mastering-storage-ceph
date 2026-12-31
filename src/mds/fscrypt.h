// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *

 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#ifndef CEPHFS_FSCRYPT_H
#define CEPHFS_FSCRYPT_H

// 加密文件缩短时由客户端准备末块，线上逐字段编码，不能按本地结构体布局拷贝。
struct ceph_fscrypt_last_block_header {
        // 客户端用版本一封装整段末块数据，版本字节由编码宏写入。
        __u8  ver;
        // 最低兼容版本也为一，接收端通过解码宏检查兼容性。
        __u8  compat;

        /* If the last block is located in a file hole the length
	 * will be sizeof(i_version + file_offset + block_size),
	 * or will plus to extra BLOCK SIZE.
	 */
        // 记录三个字段共二十字节及可选密文的总长，线上长度由编码结束宏回填。
        uint32_t data_len;

	/* inode change attr version */
        // 持有文件排他锁后与投影 inode 的变更号比较，不符就返回负 EAGAIN 让客户端重试。
        uint64_t change_attr;

	/*
	 * For a file hole, this will be 0, or it will be the offset from
	 * which will write the last block
	 */
        // 密文写回从此文件字节偏移开始，首块也可为零，不能仅凭零偏移判定空洞。
        uint64_t file_offset;

	/* It should always be the fscrypt block size */
        // 块长以字节计，缓存按此长度取出密文，空洞则用它扩大截断范围。
        uint32_t block_size;
};

#endif
