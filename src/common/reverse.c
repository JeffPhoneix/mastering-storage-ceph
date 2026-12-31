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

#include "reverse.h"

// 将哈希低位移到高位，使共享低位的值在反转后具有相同前缀。
uint32_t reverse_bits(uint32_t v) {
  // 全零反转后不变，可以省去后续各级交换。
  if (v == 0)
    return v;

  /* reverse bits
   * swap odd and even bits
   */
  // 掩码选出每对中的低位，两路移位后合并不会相互覆盖。
  v = ((v >> 1) & 0x55555555) | ((v & 0x55555555) << 1);
  /* swap consecutive pairs */
  // 交换相邻两位组后，每个四位组内部已经反序。
  v = ((v >> 2) & 0x33333333) | ((v & 0x33333333) << 2);
  /* swap nibbles ... */
  // 交换每个字节的两个半字节，完成字节内部的位反转。
  v = ((v >> 4) & 0x0F0F0F0F) | ((v & 0x0F0F0F0F) << 4);
  /* swap bytes */
  // 在每个半字内调换两个已反转的字节。
  v = ((v >> 8) & 0x00FF00FF) | ((v & 0x00FF00FF) << 8);
  /* swap 2-byte long pairs */
  // 最后对调高低半字，完成全部三十二位的反转。
  v = ( v >> 16             ) | ( v               << 16);                                
  return v;
}

// 按十六进制数位翻转哈希，供对象的半字节顺序缓存使用。
uint32_t reverse_nibbles(uint32_t retval) {
  /* reverse nibbles */
  // 直接从四位组开始交换，保留每个十六进制数位的值。
  retval = ((retval & 0x0f0f0f0f) << 4) | ((retval & 0xf0f0f0f0) >> 4);
  // 再交换相邻字节，使每个半字中的四个数位逆序。
  retval = ((retval & 0x00ff00ff) << 8) | ((retval & 0xff00ff00) >> 8);
  // 调换两个半字后，原最低数位成为最高数位。
  retval = ((retval & 0x0000ffff) << 16) | ((retval & 0xffff0000) >> 16);
  return retval;
}
