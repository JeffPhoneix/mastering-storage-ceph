#ifndef CEPH_SECRET_H
#define CEPH_SECRET_H

#ifdef __cplusplus
extern "C" {
#endif

// 首行文本写入调用方缓冲区，最多读入指定字节数，另需预留终止符空间。
int read_secret_from_file(const char *filename, char *secret, size_t max_len);

// 成功返回提交的二进制字节数，失败返回负错误码。
int set_kernel_secret(const char *secret, const char *key_name);

// 按名称查询内核能否提供该密钥，返回布尔结果。
int is_kernel_secret(const char *key_name);

#ifdef __cplusplus
}
#endif

#endif
