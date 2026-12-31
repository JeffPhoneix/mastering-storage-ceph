// 与 <sys/socket.h> 共用 Winsock 兼容层，缺少 _AFUNIX_ 定义时由该层补齐带 108 字节路径数组的 sockaddr_un。
#include "include/win32/winsock_compat.h"
