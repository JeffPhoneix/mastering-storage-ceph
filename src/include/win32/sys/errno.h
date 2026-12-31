// 将 <sys/errno.h> 转到运行库错误码定义，供 ceph_unarmor 用 -EINVAL 表示输入非法、用 -ERANGE 表示输出空间不足。
#include <errno.h>
