#ifndef CEPH_PAGE_H
#define CEPH_PAGE_H

namespace ceph {
  // these are in common/page.cc
  // 初始化时从操作系统读取的每页字节数。
  extern unsigned _page_size;
  // 页大小减一再按位取反，与地址相与可向下对齐到页首。
  extern unsigned long _page_mask;
  // 页大小为二的幂时，字节偏移右移该位数即得页号。
  extern unsigned _page_shift;
}

#endif


// 这些宏引用运行期初始化的变量，缓冲区按页对齐时不能假定页长固定为 4096 字节。
#define CEPH_PAGE_SIZE ceph::_page_size
#define CEPH_PAGE_MASK ceph::_page_mask
#define CEPH_PAGE_SHIFT ceph::_page_shift


