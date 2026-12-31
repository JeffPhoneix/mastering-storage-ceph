#include "common/errno.h"
#include "acconfig.h"
#include "include/compat.h"

#include <sstream>
#include <string.h>

// 把调用方持有的错误值转换成可独立保存的文本。
std::string cpp_strerror(int err)
{
  // 本次调用独占临时缓冲区，避免线程间复用同一写入空间。
  char buf[128];
  char *errmsg;

  // 系统查询使用正编号，先还原 Ceph 返回值的符号。
  if (err < 0)
    err = -err;
  std::ostringstream oss;

  // 兼容层可能返回缓冲区以外的地址，读取其返回指针。
  errmsg = ceph_strerror_r(err, buf, sizeof(buf));

  // 在栈缓冲失效前复制说明，同时保留便于核对的数字。
  oss << "(" << err << ") " << errmsg;

  return oss.str();
}
