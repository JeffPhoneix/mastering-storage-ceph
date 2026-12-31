// 通过 Winsock 提供 getaddrinfo 等解析接口，遍历结果时需保留链表头供 freeaddrinfo 一次释放。
#include "winsock_compat.h"
