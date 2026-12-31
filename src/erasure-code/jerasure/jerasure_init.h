// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2013, 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#ifndef CEPH_JERASURE_INIT_H
#define CEPH_JERASURE_INIT_H

// 以 C 链接导出初始化入口，按数组元素个数读取以位为单位的字宽。
extern "C" int jerasure_init(int count, int *words);
// 由析构属性安排卸载时清理库级缓存，单个编码器析构时不调用。
void jerasure_finish() __attribute__((destructor));

#endif

