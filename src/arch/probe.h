#ifndef CEPH_ARCH_PROBE_H
#define CEPH_ARCH_PROBE_H

#ifdef __cplusplus
extern "C" {
#endif

// 仅记录初始化流程是否结束，普通整数读写不能同步多个线程的首次探测。
extern int ceph_arch_probed;  /* non-zero if we've probed features */

// 在读取架构标志前调用，返回 1 后仍须逐项检查所需能力。
extern int ceph_arch_probe(void);

#ifdef __cplusplus
}
#endif

#endif
