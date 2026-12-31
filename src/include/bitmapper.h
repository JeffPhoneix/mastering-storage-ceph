// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef CEPH_BITMAPPER_H
#define CEPH_BITMAPPER_H

// 在调用方提供的连续字节上直接读写位，索引必须在零到总位数减一之间。
class bitmapper {
  // 借用可写缓冲，重新绑定或析构都不释放它。
  char *_data;
  // 长度以字节计，访问时不会自动检查边界。
  int _len;

 public:
  // 空视图只能查询长度，绑定存储后才能访问位。
  bitmapper() : _data(0), _len(0) { }
  // 沿用原缓冲中的位值，不复制也不清零。
  bitmapper(char *data, int len) : _data(data), _len(len) { }

  // 同时更换基址和字节长度，旧存储仍由调用方管理。
  void set_data(char *data, int len) { _data = data; _len = len; }

  // 返回绑定时提供的字节数。
  int bytes() const { return _len; }
  // 按每字节八位换算，结果须能用整数表示。
  int bits() const { return _len * 8; }

  // 下标读取返回布尔值，不能借此对位赋值。
  bool operator[](int b) const {
    return get(b);
  }
  // 位号从零开始，每个字节先使用低位。
  bool get(int b) const {
    // 高位确定字节下标，低三位确定字节内的掩码。
    return _data[b >> 3] & (1 << (b&7));
  }
  // 按位或只置目标位，同一字节的并发修改需外部同步。
  void set(int b) {
    _data[b >> 3] |= 1 << (b&7);
  }
  // 用反向掩码把目标位清零，保留同字节其他位。
  void clear(int b) {
    _data[b >> 3] &= ~(1 << (b&7));
  }
  // 异或翻转当前值，连续翻转两次会恢复原值。
  void toggle(int b) {
    _data[b >> 3] ^= 1 << (b&7);
  }
};

#endif
