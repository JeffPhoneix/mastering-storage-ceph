// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "arch/probe.h"

#include "arch/intel.h"
#include "arch/arm.h"
#include "arch/ppc.h"
#include "arch/s390x.h"
#include "arch/riscv.h"

// 按编译目标填充进程级能力标志，供 CRC32C 选择器和插件工厂读取。
int ceph_arch_probe(void)
{
  // 校验和选择器可能先于本文件的动态初始化调用此处，后到的一方复用结果。
  if (ceph_arch_probed)
    return 1;
  // 只调用目标架构的探测器，具体能力由运行时查询决定。
#if defined(__i386__) || defined(__x86_64__)
  // 这里也接收 i386，但只有 x86_64 实现会读取 CPUID。
  ceph_arch_intel_probe();
#elif defined(__arm__) || defined(__aarch64__)
  // 两种位宽共用向量标志，CRC32 和 PMULL 则由 AArch64 分别报告。
  ceph_arch_arm_probe();
#elif defined(__powerpc__) || defined(__ppc__)
  // 由 PowerPC 实现进一步限定可使用向量校验的构建目标。
  ceph_arch_ppc_probe();
#elif defined(__riscv)
  // 分开记录压缩和校验所需的向量与无进位乘法扩展。
  ceph_arch_riscv_probe();
#elif defined(__s390__)
  // 依据内核报告的向量设施决定是否允许选择 s390x 校验实现。
  ceph_arch_s390x_probe();
#endif
  // 即使没有匹配的架构或底层查询失败也标记完成，后续调用不会重试。
  ceph_arch_probed = 1;
  // 动态初始化会把返回值写回完成标志，首次调用和早退都要返回非零值。
  return 1;
}

// do this once using the magic of c++.
// 动态初始化前此变量已零初始化，探测函数可据此识别首次调用。
int ceph_arch_probed = ceph_arch_probe();
