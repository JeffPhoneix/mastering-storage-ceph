#ifndef CEPH_ERRNO_H
#define CEPH_ERRNO_H

#include <string>

// 接受正 errno 或 Ceph 的负错误返回值，返回包含正编号和系统说明的字符串。
/* Return a given error code as a string */
std::string cpp_strerror(int err);

// Windows 原生错误另有显式传码和读取最近错误两种入口。
#ifdef _WIN32
// While cpp_strerror handles errors defined in errno.h, this one
// accepts standard Windows error codes.
std::string win32_strerror(int err);
std::string win32_lasterror_str();
#endif /* _WIN32 */

#endif
