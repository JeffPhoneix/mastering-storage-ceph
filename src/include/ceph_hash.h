#ifndef FS_CEPH_HASH_H
#define FS_CEPH_HASH_H

// 目录布局和存储池记录算法编号，读写两端需按相同编号解释名称。
#define CEPH_STR_HASH_LINUX      0x1  /* linux dcache hash */
#define CEPH_STR_HASH_RJENKINS   0x2  /* robert jenkins' */

// 按字节数计算 Linux 散列，名称中间的零字节也参与。
extern unsigned ceph_str_hash_linux(const char *s, unsigned len);
// 对指定长度的字节串执行 Jenkins 混合，尾块按剩余长度读取。
extern unsigned ceph_str_hash_rjenkins(const char *s, unsigned len);

// 未知编号返回无符号的负一，不能仅凭散列值判定编号有效。
extern unsigned ceph_str_hash(int type, const char *s, unsigned len);
// 未识别的算法统一返回静态名称 unknown。
extern const char *ceph_str_hash_name(int type);
// 目前只有上面两种编号能进入对应实现。
extern bool ceph_str_hash_valid(int type);

#endif
