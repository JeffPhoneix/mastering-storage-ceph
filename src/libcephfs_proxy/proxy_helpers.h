
#ifndef __LIBCEPHFS_PROXY_HELPERS_H__
#define __LIBCEPHFS_PROXY_HELPERS_H__

#include <stdlib.h>
#include <signal.h>
#include <pthread.h>
#include <stdint.h>
#include <stdbool.h>

#include "proxy_log.h"

// 代理库对外提供的接口使用默认符号可见性。
#define __public __attribute__((__visibility__("default")))

// 经本机指针宽度转换为协议中的固定宽度句柄值。
#define ptr_value(_ptr) ((uint64_t)(uintptr_t)(_ptr))
// 把传输值装回指针类型，服务端句柄在客户端只供回传。
#define value_ptr(_val) ((void *)(uintptr_t)(_val))

// 每组参数用于同一范围内的句柄编码与解码。
typedef struct _proxy_random {
	// 旋转后的数值与此掩码异或，解码时再异或一次。
	uint64_t mask;
	// 编码乘数取奇数，使其在无符号整数环上可逆。
	uint64_t factor;
	// 解码使用对应逆元还原乘法前的值。
	uint64_t factor_inv;
	// 依据输入置位数量从该值选取旋转位数。
	uint64_t shift;
} proxy_random_t;

/* Generate a 64-bits random number different than 0. */
// 为句柄变换参数生成非零的 64 位值。
static inline uint64_t random_u64(void)
{
	uint64_t value;
	int32_t i;

	// 一轮拼接结果为零时丢弃整轮并重新取值。
	do {
		value = 0;
		// 每轮向左腾出十六位，再填入一次抽样的中间十六位。
		for (i = 0; i < 4; i++) {
			value <<= 16;
			value ^= (random() >> 8) & 0xffff;
		}
	} while (value == 0);

	return value;
}

/* Randomly initialize the data used to scramble pointers. */
// 一次初始化配齐同一批句柄往返所需的参数。
static inline void random_init(proxy_random_t *rnd)
{
	uint64_t inv;

	// 先为可逆异或步骤选择非零掩码。
	rnd->mask = random_u64();

	/* Generate an odd multiplicative factor different than 1. */
	// 强制最低位置位，若得到一则重选以免乘法不起作用。
	do {
		rnd->factor = random_u64() | 1;
	} while (rnd->factor == 1);

	/* Compute the inverse of 'factor' modulo 2^64. */
	// 从低两位开始逐步扩大乘法逆元的有效位数。
	inv = rnd->factor & 0x3;
	inv *= 0x000000012 - rnd->factor * inv;
	inv *= 0x000000102 - rnd->factor * inv;
	inv *= 0x000010002 - rnd->factor * inv;
	inv *= 0x100000002 - rnd->factor * inv;
	// 保存完整宽度的逆元，后续每次解码直接复用。
	rnd->factor_inv = inv * (2 - rnd->factor * inv);

	// 单独生成用于选择旋转量的参数。
	rnd->shift = random_u64();
}

/* Obfuscate a pointer. */
// 将带校验字节的地址变换成对端只需原样回传的值。
static inline uint64_t random_scramble(proxy_random_t *rnd, uint64_t value)
{
	uint32_t bits;

	// 旋转不会改变置位总数，解码端因此能重算旋转量。
	bits = __builtin_popcountll(value);

	/* rnd->shift is rotated by the amount of bits set to 1 in the original
	 * value, and the lowest 6 bits are extracted. This generates a
	 * pseudo-random number that depends on the number of bits of the
	 * value. */
	// 低六位给出在一个 64 位字内的旋转距离。
	bits = ((rnd->shift >> bits) | (rnd->shift << (64 - bits))) & 0x3f;

	/* The value is rotated by the amount just computed. */
	// 先按选出的距离旋转，再应用掩码和乘数。
	value = (value << bits) | (value >> (64 - bits));

	/* The final result is masked with a random number. */
	value ^= rnd->mask;

	/* And multiplied by a random factor modulo 2^64. */
	return value * rnd->factor;
}

/* Recover a pointer. */
// 按编码的相反次序恢复带校验字节的地址。
static inline uint64_t random_unscramble(proxy_random_t *rnd, uint64_t value)
{
	uint32_t bits;

	/* Divide by the random factor (i.e. multiply by the inverse of the
	 * factor). */
	// 先撤销最后一次无符号乘法。
	value *= rnd->factor_inv;

	/* Remove the mask. */
	// 消去掩码后才能按置位数恢复旋转距离。
	value ^= rnd->mask;

	/* Get the number of bits the pointer was rotated. */
	bits = __builtin_popcountll(value);
	bits = ((rnd->shift >> bits) | (rnd->shift << (64 - bits))) & 0x3f;

	/* Undo the rotation to recover the original value. */
	// 反向旋转后仍须由调用方验证校验字节。
	return (value >> bits) | (value << (64 - bits));
}

// 将八个字节的和折叠到低八位，供地址编码和检查共用。
static inline uint64_t uint64_checksum(uint64_t value)
{
	// 先并行合并相邻字节，再合并相邻的十六位和三十二位分组。
	value = (value & 0xff00ff00ff00ffULL) +
		((value >> 8) & 0xff00ff00ff00ffULL);
	value += value >> 16;
	value += value >> 32;

	// 只保留字节和模 256 的余数。
	return value & 0xff;
}

// 把本地指针转换为可随协议传递的带校验句柄。
static inline uint64_t ptr_checksum(proxy_random_t *rnd, void *ptr)
{
	uint64_t value;

	// 空指针约定编码为零，跳过后续变换。
	if (ptr == NULL) {
		return 0;
	}

	value = (uint64_t)(uintptr_t)ptr;
	/* Many current processors don't use the full 64-bits for the virtual
         * address space, and Linux assigns the lower 128 TiB (47 bits) for
         * user-space applications on most architectures, so the highest 8 bits
         * of all valid addressess are always 0.
         *
         * We use this to encode a checksum in the high byte of the address to
         * be able to do a verification before dereferencing the pointer,
	 * avoiding crashes if the client passes an invalid or corrupted pointer
	 * value.
         *
         * Alternatives like using indexes in a table or registering valid
	 * pointers require access to a shared data structure that will require
	 * thread synchronization, making it slower. */
	// 高字节须空出且地址须按八字节对齐，否则本地编码前提不成立。
	if ((value & 0xff00000000000007ULL) != 0) {
		proxy_log(LOG_ERR, EINVAL,
			  "Unexpected pointer value");
		// 本地地址无法按约定表示时终止进程。
		abort();
	}

	// 在最高字节写入补数，使整个值的字节和模 256 为零。
	value -= uint64_checksum(value) << 56;

	// 用当前作用域的参数变换地址及其校验信息。
	return random_scramble(rnd, value);
}

// 恢复句柄并核对编码格式，对象生存期仍由使用方维护。
static inline int32_t ptr_check(proxy_random_t *rnd, uint64_t value,
				void **pptr)
{
	// 零值成功解出空指针，调用方须自行判断是否接受空值。
	if (value == 0) {
		*pptr = NULL;
		return 0;
	}

	// 使用发放句柄时的同一组参数撤销变换。
	value = random_unscramble(rnd, value);

	// 校验和或对齐不符时返回负错误，不写入输出指针。
	if ((uint64_checksum(value) != 0) || ((value & 7) != 0)) {
		proxy_log(LOG_ERR, EFAULT, "Unexpected pointer value");
		return -EFAULT;
	}

	// 去掉高位校验字节后才交出本机地址。
	*pptr = (void *)(uintptr_t)(value & 0xffffffffffffffULL);

	return 0;
}

// 按字节申请空间，保留空指针供调用方选择失败路径。
static inline void *proxy_malloc(size_t size)
{
	void *ptr;

	ptr = malloc(size);
	// 申请失败只记录原因，回滚由持有其他资源的调用方负责。
	if (ptr == NULL) {
		proxy_log(LOG_ERR, errno, "Failed to allocate memory");
	}

	return ptr;
}

// 通过二级指针交回可能已迁移的缓冲区。
static inline int32_t proxy_realloc(void **pptr, size_t size)
{
	void *ptr;

	ptr = realloc(*pptr, size);
	// 非零大小的扩容失败时不覆盖原指针，调用方仍可释放旧空间。
	if (ptr == NULL) {
		return proxy_log(LOG_ERR, errno, "Failed to reallocate memory");
	}

	// 成功后替换调用方保存的地址。
	*pptr = ptr;

	return 0;
}

// 归还代理分配的空间，允许传入空指针。
static inline void proxy_free(void *ptr)
{
	free(ptr);
}

// 为需要跨请求保留的字符串建立独立副本。
static inline char *proxy_strdup(const char *str)
{
	char *ptr;

	ptr = strdup(str);
	// 复制失败返回空指针，原字符串仍由原持有者管理。
	if (ptr == NULL) {
		proxy_log(LOG_ERR, errno, "Failed to copy a string");
		return NULL;
	}

	return ptr;
}

// 初始化进程内互斥锁，供管理器或实例池保护各自的链表。
static inline int32_t proxy_mutex_init(pthread_mutex_t *mutex)
{
	int32_t err;

	err = pthread_mutex_init(mutex, NULL);
	// 初始化失败时将线程库的错误号转成负值交给创建方。
	if (err != 0) {
		return proxy_log(LOG_ERR, err, "Failed to initialize a mutex");
	}

	return 0;
}

// 独占调用方指定的临界区，例如实例池的查找和登记。
static inline void proxy_mutex_lock(pthread_mutex_t *mutex)
{
	int32_t err;

	err = pthread_mutex_lock(mutex);
	// 获取失败时终止，避免无锁修改共享链表。
	if (err != 0) {
		proxy_abort(err, "Mutex cannot be acquired");
	}
}

// 结束互斥访问，使其他线程可以检查更新后的共享状态。
static inline void proxy_mutex_unlock(pthread_mutex_t *mutex)
{
	int32_t err;

	err = pthread_mutex_unlock(mutex);
	// 解锁失败时无法保证后续线程可进入，按致命错误处理。
	if (err != 0) {
		proxy_abort(err, "Mutex cannot be released");
	}
}

// 创建允许并发读取和独占修改的进程内读写锁。
static inline int32_t proxy_rwmutex_init(pthread_rwlock_t *mutex)
{
	int32_t err;

	err = pthread_rwlock_init(mutex, NULL);
	// 初始化不成功时返回负值，调用方不能继续使用该锁。
	if (err != 0) {
		return proxy_log(LOG_ERR, err,
				 "Failed to initialize a rwmutex");
	}

	return 0;
}

// 以共享方式进入读区，持锁期间写方不能更换受保护对象。
static inline void proxy_rwmutex_rdlock(pthread_rwlock_t *mutex)
{
	int32_t err;

	err = pthread_rwlock_rdlock(mutex);
	// 未取得读锁就不能沿用调用方对对象稳定性的假设。
	if (err != 0) {
		proxy_abort(err, "RWMutex cannot be acquired for read");
	}
}

// 独占修改共享对象，等待读者离开后才允许写入。
static inline void proxy_rwmutex_wrlock(pthread_rwlock_t *mutex)
{
	int32_t err;

	err = pthread_rwlock_wrlock(mutex);
	// 无法排除其他读写者时终止当前进程。
	if (err != 0) {
		proxy_abort(err, "RWMutex cannot be acquired for write");
	}
}

// 离开读区或写区，解除对冲突访问的阻塞。
static inline void proxy_rwmutex_unlock(pthread_rwlock_t *mutex)
{
	int32_t err;

	err = pthread_rwlock_unlock(mutex);
	// 释放失败意味着锁状态不再符合调用方预期。
	if (err != 0) {
		proxy_abort(err, "RWMutex cannot be released");
	}
}

// 为管理器等待工作项退出等状态变化建立条件变量。
static inline int32_t proxy_condition_init(pthread_cond_t *condition)
{
	int32_t err;

	err = pthread_cond_init(condition, NULL);
	// 无法建立等待机制时向初始化路径返回负错误。
	if (err != 0) {
		return proxy_log(LOG_ERR, err,
				 "Failed to initialize a condition variable");
	}

	return 0;
}

// 通知等待线程重新检查共享条件，状态本身由调用方维护。
static inline void proxy_condition_signal(pthread_cond_t *condition)
{
	int32_t err;

	err = pthread_cond_signal(condition);
	// 通知失败可能使回收线程一直等待，按致命错误处理。
	if (err != 0) {
		proxy_abort(err, "Condition variable cannot be signaled");
	}
}

// 在持有互斥锁时等待状态变化，返回后调用方须重新检查条件。
static inline void proxy_condition_wait(pthread_cond_t *condition,
					pthread_mutex_t *mutex)
{
	int32_t err;

	// 等待时原子释放互斥锁，让工作线程更新队列，唤醒后重新持锁。
	err = pthread_cond_wait(condition, mutex);
	// 等待失败时不允许调用方继续按正常唤醒路径访问队列。
	if (err != 0) {
		proxy_abort(err, "Condition variable cannot be waited");
	}
}

// 用默认属性启动可等待的线程，入口直接接收调用方提供的参数。
static inline int32_t proxy_thread_create(pthread_t *tid,
					  void *(*start)(void *), void *arg)
{
	int32_t err;

	// 线程可能在本函数返回前访问参数，启动前须完成共享状态初始化。
	err = pthread_create(tid, NULL, start, arg);
	// 创建失败只记日志，返回值保留线程库原始错误号。
	if (err != 0) {
		proxy_log(LOG_ERR, err, "Failed to create a thread");
	}

	return err;
}

// 向指定线程发送信号，管理器用它打断等待以检查停止状态。
static inline void proxy_thread_kill(pthread_t tid, int32_t signum)
{
	int32_t err;

	err = pthread_kill(tid, signum);
	// 发信失败时终止，避免把未通知的线程当作已唤醒。
	if (err != 0) {
		proxy_abort(err, "Failed to send a signal to a thread");
	}
}

// 等待指定线程退出并丢弃线程返回值。
static inline void proxy_thread_join(pthread_t tid)
{
	int32_t err;

	err = pthread_join(tid, NULL);
	// 等待失败仅记录错误，接口不向调用方传递失败状态。
	if (err != 0) {
		proxy_log(LOG_ERR, err, "Unable to join a thread");
	}
}

// 配置信号动作，可通过输出参数保留原动作。
static inline int32_t proxy_signal_set(int32_t signum, struct sigaction *action,
				       struct sigaction *old)
{
	// 系统调用失败时将 errno 转换为代理使用的负错误码。
	if (sigaction(signum, action, old) < 0) {
		return proxy_log(LOG_ERR, errno,
				 "Failed to configure a signal");
	}

	return 0;
}

// 按从零开始的序号索取片段，输出至少需要 32 字节。
int32_t proxy_hash(uint8_t *hash, size_t size,
		   int32_t (*feed)(void **, void *, int32_t), void *data);

// 同样的分段输入可输出为 64 个十六进制字符，另需一字节存放终止符。
int32_t proxy_hash_hex(char *digest, size_t size,
		       int32_t (*feed)(void **, void *, int32_t), void *data);

// 容量包含末尾零字节，截断返回负错误而非所需长度。
int32_t proxy_snprintf(char *buffer, int32_t size, const char *fmt, ...);

#endif
