/**
 * Runtime detection of RISC-V vector crypto support.
 */

#include <asm/hwprobe.h>
#include <sys/syscall.h>
#include <unistd.h>

// zlib 工厂用向量扩展位判断是否可启用对应的 ISA-L 路径。
int ceph_arch_riscv_rvv = 0;
// 标量无进位乘法可在向量校验不可用时单独加速 CRC。
int ceph_arch_riscv_zbc = 0;
// 向量无进位乘法对应选择器优先检查的 RISC-V 校验路径。
int ceph_arch_riscv_zvbc = 0;

// 以下掩码只在系统头缺少对应定义时补齐，实际支持情况仍取自内核。
#ifndef RISCV_HWPROBE_IMA_V
#define RISCV_HWPROBE_IMA_V (1ULL << 2)
#endif

#ifndef RISCV_HWPROBE_EXT_ZBC
#define RISCV_HWPROBE_EXT_ZBC (1ULL << 7)
#endif

#ifndef RISCV_HWPROBE_EXT_ZVBC
#define RISCV_HWPROBE_EXT_ZVBC (1ULL << 18)
#endif

// 同步查询扩展能力，内核将结果写回调用方提供的键值对数组。
static int do_hwprobe(struct riscv_hwprobe *pairs, size_t count)
{
    // count 按键值对计数，零长度和空指针让内核查询所有在线处理器的共同能力。
    return syscall(__NR_riscv_hwprobe, pairs, count, 0, NULL, 0);
}

// 一次查询取得三项扩展位，分别供压缩和校验选择器使用。
void ceph_arch_riscv_probe(void)
{
    // 三项能力同属首组扩展，一个栈上条目即可接收结果。
    struct riscv_hwprobe pairs[] = {
        { .key = RISCV_HWPROBE_KEY_IMA_EXT_0 },
    };

    // 仅在系统调用成功时更新全局值，首次失败时三项均保持零。
    if (do_hwprobe(pairs, 1) == 0) {
        // 后续按位与保留原始位权，消费者应判断非零。
        unsigned long long ext = pairs[0].value;
        // 基础向量扩展可独立存在，不能据此推断支持向量无进位乘法。
        ceph_arch_riscv_rvv  = (ext & RISCV_HWPROBE_IMA_V);
        // 保留标量路径的独立依据，即使未编入向量实现也能使用。
        ceph_arch_riscv_zbc  = (ext & RISCV_HWPROBE_EXT_ZBC);
        // 选择器在编入 Zvbc 实现时优先检查此位，再考虑标量路径。
        ceph_arch_riscv_zvbc = (ext & RISCV_HWPROBE_EXT_ZVBC);
    }
}
