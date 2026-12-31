#ifndef CEPH_HASH_H
#define CEPH_HASH_H

#include "acconfig.h"

#include <cstdint>

// Robert Jenkins' function for mixing 32-bit values
// http://burtleburtle.net/bob/hash/evahash.html
// a, b = random bits, c = input and output

// 三个参数都会被多次读写，调用方要传入独立的可写整数。
#define hashmix(a,b,c) \
	a=a-b;  a=a-c;  a=a^(c>>13); \
	b=b-c;  b=b-a;  b=b^(a<<8);  \
	c=c-a;  c=c-b;  c=c^(b>>13); \
	a=a-b;  a=a-c;  a=a^(c>>12); \
	b=b-c;  b=b-a;  b=b^(a<<16); \
	c=c-a;  c=c-b;  c=c^(b>>5);  \
	a=a-b;  a=a-c;  a=a^(c>>3); \
	b=b-c;  b=b-a;  b=b^(a<<10); \
	c=c-a;  c=c-b;  c=c^(b>>15);


//namespace ceph {

// 通用模板没有调用运算符，键宽由下方显式特化选择。
template <class _Key> struct rjhash { };

// 在无符号六十四位范围内混合快照号等整数键。
inline uint64_t rjhash64(uint64_t key) {
  key = (~key) + (key << 21); // key = (key << 21) - key - 1;
  // 右移把高位变化带回低位，供后续移位加法扩散。
  key = key ^ (key >> 24);
  key = (key + (key << 3)) + (key << 8); // key * 265
  key = key ^ (key >> 14);
  key = (key + (key << 2)) + (key << 4); // key * 21
  // 再折入高位后完成最后一次移位相加。
  key = key ^ (key >> 28);
  key = key + (key << 31);
  return key;
}

// 将整块折叠后的三十二位值混合成容器散列。
inline uint32_t rjhash32(uint32_t a) {
  a = (a+0x7ed55d16) + (a<<12);
  // 右移异或让高位差异也能影响低位桶号。
  a = (a^0xc761c23c) ^ (a>>19);
  a = (a+0x165667b1) + (a<<5);
  a = (a+0xd3a2646c) ^ (a<<9);
  a = (a+0xfd7046c5) + (a<<3);
  // 最后一轮将高半字折入低半字。
  a = (a^0xb55a4f09) ^ (a>>16);
  return a;
}


// 地址散列的累积字使用三十二位特化。
template<> struct rjhash<uint32_t> {
  // 混合完才转换为容器要求的返回宽度。
  inline size_t operator()(const uint32_t x) const {
    return rjhash32(x);
  }
};

// 快照号保留全部六十四位参与混合。
template<> struct rjhash<uint64_t> {
  // 返回值最终受平台的 size_t 宽度限制。
  inline size_t operator()(const uint64_t x) const {
    return rjhash64(x);
  }
};

//}



#endif
