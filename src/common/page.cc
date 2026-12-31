#include <unistd.h>

#ifdef _WIN32
#include <windows.h>
#endif

namespace ceph {

  // page size crap, see page.h
  // 计算非负数的有效位数，供页大小减一后推导页内偏移宽度。
  int _get_bits_of(int v) {
    int n = 0;
    // 每轮去掉最低一位，输入零时无需任何偏移位。
    while (v) {
      n++;
      v = v >> 1;
    }
    return n;
  }

  // 平台分支分别从系统信息或系统配置读取每页字节数。
  #ifdef _WIN32
  unsigned _get_page_size() {
    SYSTEM_INFO system_info;
    GetSystemInfo(&system_info);
    return system_info.dwPageSize;
  }

  unsigned _page_size = _get_page_size();
  #else
  unsigned _page_size = sysconf(_SC_PAGESIZE);
  #endif
  // 页大小为二的幂时，掩码按位与地址即可向下对齐到页首。
  unsigned long _page_mask = ~(unsigned long)(_page_size - 1);
  // 例如四千零九十六字节页的低十二位是页内偏移，右移十二位得到页号。
  unsigned _page_shift = _get_bits_of(_page_size - 1);

}
