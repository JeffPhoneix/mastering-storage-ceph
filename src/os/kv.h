// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_KV_H
#define CEPH_OS_KV_H

#include <string>
#include "include/byteorder.h"

// some key encoding helpers
// 将无符号数按大端追加到复合键，使等宽字段的字节序比较与数值顺序一致。
template<typename T>
inline static void _key_encode_u32(uint32_t u, T *key) {
  // 大端主机保留原值，小端主机交换字节，未知字节序在编译期报错。
  uint32_t bu;
#ifdef CEPH_BIG_ENDIAN
  bu = u;
#elif defined(CEPH_LITTLE_ENDIAN)
  bu = swab(u);
#else
# error wtf
#endif
  // 明确追加四字节，数值中的零字节也属于键。
  key->append((char*)&bu, 4);
}

// 从字节位置 pos 覆写已有字段，BlueStore 用它更新 extent 分片偏移。
template<typename T>
inline static void _key_encode_u32(uint32_t u, size_t pos, T *key) {
  // 覆写与追加必须得到相同的大端表示，才能定位同一个键。
  uint32_t bu;
#ifdef CEPH_BIG_ENDIAN
  bu = u;
#elif defined(CEPH_LITTLE_ENDIAN)
  bu = swab(u);
#else
# error wtf
#endif
  // BlueStore 已检查键长和末尾的类型标记，只替换标记前的四字节偏移。
  key->replace(pos, sizeof(bu), (char*)&bu, sizeof(bu));
}

// 从复合键读回四字节无符号字段，调用方负责确认剩余长度。
inline static const char *_key_decode_u32(const char *key, uint32_t *pu) {
  uint32_t bu;
  // 键内地址可能未对齐，先复制到局部整数，再按主机字节序还原。
  memcpy(&bu, key, 4);
#ifdef CEPH_BIG_ENDIAN
  *pu = bu;
#elif defined(CEPH_LITTLE_ENDIAN)
  *pu = swab(bu);
#else
# error wtf
#endif
  // 返回紧随字段的地址，方便继续解析下一段键。
  return key + 4;
}

// 将八字节无符号字段按大端追加，例如延迟写序号或对象快照号。
template<typename T>
inline static void _key_encode_u64(uint64_t u, T *key) {
  // 此处只转换字节序，BlueStore 构造对象键时先偏移池编号，构造池统计键时直接传入原值。
  uint64_t bu;
#ifdef CEPH_BIG_ENDIAN
  bu = u;
#elif defined(CEPH_LITTLE_ENDIAN)
  bu = swab(u);
#else
# error wtf
#endif
  // 固定宽度保留前导零，延迟写记录可在同一前缀下按序号扫描，清理时按原序号重建键。
  key->append((char*)&bu, 8);
}

// 从调用方保证可读的八字节键段恢复主机序数值。
inline static const char *_key_decode_u64(const char *key, uint64_t *pu) {
  uint64_t bu;
  // 先按字节复制，避免对复合键中间的位置做未对齐整数访问。
  memcpy(&bu, key, 8);
#ifdef CEPH_BIG_ENDIAN
  *pu = bu;
#elif defined(CEPH_LITTLE_ENDIAN)
  *pu = swab(bu);
#else
# error wtf
#endif
  // 越过本字段，后续解析不依赖字符串终止符。
  return key + 8;
}

#endif
