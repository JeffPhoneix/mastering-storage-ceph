// 让包含 <sys/socket.h> 的网络代码取得 Winsock 声明，兼容层还在缺少 poll 宏时将其映射到 WSAPoll。
#include "winsock_compat.h"
