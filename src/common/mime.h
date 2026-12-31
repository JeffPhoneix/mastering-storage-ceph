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

#ifndef CEPH_COMMON_MIME_H
#define CEPH_COMMON_MIME_H

#ifdef __cplusplus
extern "C" {
#endif

/* Encode a buffer as quoted-printable.
 *
 * The input is a null-terminated string.
 * The output is a null-terminated string representing the input encoded as
 * a MIME quoted-printable.
 *
 * Returns the length of the buffer we would need to do the encoding.
 * If we don't have enough buffer space, the output will be truncated.
 *
 * You may call mime_encode_as_qp(input, NULL, 0) to find the size of the
 * buffer you will need.
 */
// 按字节计算含结尾零的容量，网关先传空指针和零容量，再按返回值分配。
signed int mime_encode_as_qp(const char *input, char *output, int outlen);

/* Decode a quoted-printable buffer.
 *
 * The input is a null-terminated string encoded as a MIME quoted-printable.
 * The output is a null-terminated string representing the input decoded.
 *
 * Returns a negative error code if the input is not a valid quoted-printable
 * buffer.
 * Returns the length of the buffer we would need to do the encoding.
 * If we don't have enough buffer space, the output will be truncated.
 *
 * You may call mime_decode_as_qp(input, NULL, 0) to find the size of the
 * buffer you will need. The output will never be longer than the input for
 * this function.
 */
// 成功时返回含结尾零的所需字节数，负值表示编码非法，已写前缀不会回滚。
signed int mime_decode_from_qp(const char *input, char *output, int outlen);

#ifdef __cplusplus
}
#endif

#endif
