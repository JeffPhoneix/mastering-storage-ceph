#ifndef _SRC_MOUNT_MOUNT_CEPH_H
#define _SRC_MOUNT_MOUNT_CEPH_H

#ifdef __cplusplus
extern "C" {
#endif

/*
 * See class CryptoKey
 *
 * 2 (for the type of secret) +
 * 8 (for the timestamp) +
 * 2 (for the length of secret) +
 * 256 (for the secret key, allowing for aES-256 with room)
 */
// 序列化密钥的字节预算还要容纳类型、时间戳和长度字段。
#define MAX_RAW_SECRET_LEN (2 + 8 + 2 + 256)

/* Max length of base64 encoded secret. 4/3 original size (rounded up) */
#define MAX_SECRET_LEN ((MAX_RAW_SECRET_LEN + (3 - 1)) * 4 / 3)

/* Max Including null terminator */
// 父子进程都按这个字节数检查编码文本及末尾的空字符。
#define SECRET_BUFSIZE (MAX_SECRET_LEN + 1)

/* 2k should be enough for anyone? */
// 地址列表共用这块空间，剩余字节不足时只保留已收集的完整端点。
#define MON_LIST_BUFSIZE	2048

// 集群标识按 36 个可见字符和一个结束符存放。
#define CLUSTER_FSID_LEN        37

void mount_ceph_debug(const char *fmt, ...);

// 子进程在共享映射中逐项填值，父进程等待退出后才复制所缺字段。
struct ceph_config_info {
	// 首字节为零时没有可供父进程导入的密钥文本。
	char		cci_secret[SECRET_BUFSIZE];	// auth secret
	// 同一轮只返回所选协议的地址，多个端点以逗号分隔。
	char		cci_mons[MON_LIST_BUFSIZE];	// monitor addrs
	// 保存集群 UUID 的文本形式，与文件系统名称分开传递。
	char		cci_fsid[CLUSTER_FSID_LEN];	// cluster fsid
};

// 按完整客户端实体名和指定协议查找本地配置，允许只填回部分字段。
void mount_ceph_get_config_info(const char *config_file, const char *name,
				bool v2_addrs, struct ceph_config_info *cci);

#ifdef __cplusplus
}
#endif

#endif /* _SRC_MOUNT_MOUNT_CEPH_H */
