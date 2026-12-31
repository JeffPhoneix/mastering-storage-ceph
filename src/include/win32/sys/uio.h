// 从兼容层引入 iovec，prepare_iovs 用 iov_base 和 iov_len 记录每段缓冲的首地址和字节数。
// 描述符只借用地址，使用期间调用方须保持对应的底层存储有效。
#include "include/compat.h"
