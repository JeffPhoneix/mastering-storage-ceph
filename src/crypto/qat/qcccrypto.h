#ifndef QCCCRYPTO_H
#define QCCCRYPTO_H

#include <atomic>
#include <stdio.h>
#include <stdlib.h>
#include <unistd.h>
#include <pthread.h>
#include <thread>
#include <mutex>
#include <queue>
#include <memory>
#include "common/async/yield_context.h"
#include <memory>
#include "common/ceph_mutex.h"
#include <vector>
#include <functional>
#include <span>
#include <boost/circular_buffer.hpp>
#include <boost/asio/any_completion_handler.hpp>
#include <boost/asio/thread_pool.hpp>
#include <boost/asio/use_future.hpp>
extern "C" {
#ifdef HAVE_QATDRV
#include "cpa.h"
#include "cpa_cy_sym_dp.h"
#include "cpa_cy_im.h"
#include "lac/cpa_cy_sym.h"
#include "lac/cpa_cy_im.h"
#include "qae_mem.h"
#include "icp_sal_user.h"
#include "icp_sal_poll.h"
#include "qae_mem_utils.h"
#else
#include <qat/cpa.h>
#include <qat/cpa_cy_im.h>
#include <qat/cpa_cy_sym_dp.h>
#include <qat/cpa_cy_sym.h>
#include <qat/qae_mem.h>
#include <qat/icp_sal_user.h>
#include <qat/icp_sal_poll.h>
#endif
}

// 管理设备实例及其可复用内存，按请求为借出的实例配置 CBC 会话。
class QccCrypto {
    // 允许批次完成对象访问引擎内部成员。
    friend class QatCrypto;
    // 每个设备操作最多处理的字节数，也决定相邻 IV 对应的数据间距。
    size_t chunk_size{0};
    // 保存初始化时的请求预算，重试初始化时据此计算等待队列容量。
    size_t max_requests{0};

    // 单工作线程串行操作空闲表和等待队列，并接收批次完成通知。
    boost::asio::thread_pool my_pool{1};

    // 实例耗尽时按到达顺序保留等待者，回调参数是实例下标或失败标记。
    boost::circular_buffer<boost::asio::any_completion_handler<void(int)>> instance_completions;

    // 用同一分配流程支持协程挂起和通过 future 阻塞等待。
    template <typename CompletionToken>
    auto async_get_instance(CompletionToken&& token);

  public:
    // 此成员未参与批处理，实际方向由每次调用的参数指定。
    CpaCySymCipherDirection qcc_op_type;

    // 构造时尚未枚举设备，外层加速器随后调用初始化入口。
    QccCrypto()  {};
    // 析构时按就绪标志判断是否还需释放设备资源。
    ~QccCrypto() { destroy(); };

    // 建立共享设备环境，重复调用可能跳过初始化，当前对象还需检查自身就绪标志。
    bool init(const size_t chunk_size, const size_t max_requests);
    // 停止轮询并释放实例资源，未完成初始化时返回假。
    bool destroy();
    // 一次调用独占一个实例，调用方需让输入、输出、密钥和逐块 IV 在等待期间保持有效。
    bool perform_op_batch(unsigned char* out, const unsigned char* in, size_t size,
                          Cpa8U *iv,
                          Cpa8U *key,
                          CpaCySymCipherDirection op_type,
                          optional_yield y);

  private:
    // Currently only supporting AES_256_CBC.
    // To-Do: Needs to be expanded
    // 每块起始向量占 16 字节，按此步长读取连续的 IV 数组。
    static const size_t AES_256_IV_LEN = 16;
    // 会话的 AES 密钥长度以字节计，32 字节对应 256 位。
    static const size_t AES_256_KEY_SIZE = 32;
    // 一次最多向设备提交 32 个操作，超过时分批复用同一组槽位。
    static const size_t MAX_NUM_SYM_REQ_BATCH = 32;

    /*
     * Struct to hold an instance of QAT to handle the crypto operations. These
     * will be identified at the start and held until the destructor is called
     * To-Do:
     * The struct was creating assuming that we will use all the instances.
     * Expand current implementation to allow multiple instances to operate
     * independently.
     */
    // 实例表由当前引擎持有，句柄、会话和操作内存使用相同下标。
    struct QCCINST {
      // 启动和停止时遍历句柄，提交时只取借到的下标对应的句柄。
      CpaInstanceHandle *cy_inst_handles;
      // 每个标志决定轮询线程是否主动收取该实例的完成事件。
      CpaBoolean *is_polled;
      // 枚举所得实例总数决定各表长度和空闲队列容量。
      Cpa16U num_instances;
    } *qcc_inst;

    /*
     * QAT Crypto Session
     * Crypto Session Context and setupdata holds
     * priority, type of crypto operation (cipher/chained),
     * cipher algorithm (AES, DES, etc),
     * single crypto or multi-buffer crypto.
     */
    // 每个设备实例保留一份对称密码上下文，与用户登录会话无关。
    struct QCCSESS {
      // 预留的上下文字节数字段，当前分配使用初始化函数内的局部长度。
      Cpa32U sess_ctx_sz;
      // 首次使用时分配的设备会话内存，重建会话时可复用该地址。
      CpaCySymSessionCtx sess_ctx;
    } *qcc_sess;

    /*
     * Cipher Memory Allocations
     * Holds bufferlist, flatbuffer, cipher opration data and buffermeta needed
     * by QAT to perform the operation. Also buffers for IV, SRC, DEST.
     */
    // 每个实例独占一组操作槽，各数组同一下标对应同一分块。
    struct QCCOPMEM {
      // Op common  items
      // 全部槽位分配完即置真，此时会话可能尚未初始化成功。
      bool is_mem_alloc;
      // 归还时清零，实际批次完成由回调计数判定。
      bool op_complete;
      // 每槽一个设备描述符，包含会话、数据地址和回调标记。
      CpaCySymDpOpData *sym_op_data[MAX_NUM_SYM_REQ_BATCH];
      // 每槽按分块上限分配，设备在同一缓冲区读入和写回。
      Cpa8U *src_buff[MAX_NUM_SYM_REQ_BATCH];
      // 每槽独立保存本次分块的 IV 副本。
      Cpa8U *iv_buff[MAX_NUM_SYM_REQ_BATCH];
    } *qcc_op_mem;

    /*
     * Handle queue with free instances to handle op
     */
    // 保存尚未借出的实例下标，运行期的出入队交给单线程池。
    boost::circular_buffer<int> open_instances;
    // 异步归还下标，优先交给等待最久的请求。
    void QccFreeInstance(int entry);
    // 独立线程轮询设备，销毁实例表前需等待其退出。
    std::thread qat_poll_thread;
    // 销毁路径写入、轮询循环读取的退出标志，声明为普通布尔量。
    bool thread_stop{false};

    /*
     * Contiguous Memory Allocator and de-allocator. We are using the usdm
     * driver that comes along with QAT to get us direct memory access using
     * hugepages.
     * To-Do: A kernel based one.
     */
    // 释放设备连续内存并清空调用方的指针槽。
    static inline void qcc_contig_mem_free(void **ptr) {
      // 空指针无需交还给 NUMA 分配器。
      if (*ptr) {
        qaeMemFreeNUMA(ptr);
        *ptr = NULL;
      }
    }

    // 以字节指定长度和对齐要求，返回设备接口使用的状态码。
    static inline CpaStatus qcc_contig_mem_alloc(void **ptr, Cpa32U size, Cpa32U alignment = 1) {
      // 从节点 0 申请可供设备访问的缓冲区。
      *ptr = qaeMemAllocNUMA(size, 0, alignment);
      // 无可用内存时将空指针转换为资源不足状态。
      if (NULL == *ptr)
      {
        return CPA_STATUS_RESOURCE;
      }
      return CPA_STATUS_SUCCESS;
    }

    /*
     * Malloc & free calls masked to maintain consistency and future kernel
     * alloc support.
     */
    // 普通堆上的管理表用配对的释放函数回收。
    static inline void qcc_os_mem_free(void **ptr) {
      // 仅释放非空地址，随后清除原表指针。
      if (*ptr) {
        free(*ptr);
        *ptr = NULL;
      }
    }

    // 按字节申请管理结构，分配器不会将字段初始化为零。
    static inline CpaStatus qcc_os_mem_alloc(void **ptr, Cpa32U size) {
      *ptr = malloc(size);
      // 分配失败时保留空指针并报告资源不足。
      if (*ptr == NULL)
      {
        return CPA_STATUS_RESOURCE;
      }
      return CPA_STATUS_SUCCESS;
    }

    // 当前对象启动轮询线程后才置真，区别于全局初始化已开始。
    std::atomic<bool> is_init = { false };

    /*
     * Function to cleanup memory if constructor fails
     */
    // 初始化失败时停止服务并重置标志，不逐项回收已分配的表。
    void cleanup();

    /*
     * Crypto Polling Function & helpers
     * This helps to retrieve data from the QAT rings and dispatching the
     * associated callbacks. For synchronous operation (like this one), QAT
     * library creates an internal callback for the operation.
     */
    // 遍历要求轮询的实例，由设备库派发完成回调。
    void poll_instances(void);
    // 连续空转的剩余轮数，提交方在每次尝试前重置。
    std::atomic<size_t> poll_retry_num{0};

    // 将输入拆成多个硬件批次，逐批等待并按原偏移写回。
    bool symPerformOp(int avail_inst,
                      CpaCySymSessionCtx sessionCtx,
                      const Cpa8U *pSrc,
                      Cpa8U *pDst,
                      Cpa32U size,
                      Cpa8U *pIv,
                      Cpa32U ivLen,
                      optional_yield y);

    // 按给定密钥和方向在指定设备上建会话，空上下文需要先分配。
    CpaStatus initSession(CpaInstanceHandle cyInstHandle,
                          CpaCySymSessionCtx *sessionCtx,
                          Cpa8U *pCipherKey,
                          CpaCySymCipherDirection cipherDirection);

    // 提供原地更新密钥和方向的接口，当前批处理采用移除后重建。
    CpaStatus updateSession(CpaCySymSessionCtx sessionCtx,
                            Cpa8U *pCipherKey,
                            CpaCySymCipherDirection cipherDirection);


};

// 汇总一次设备投递的回调，所有描述符借用同一个对象地址。
class QatCrypto {
 private:
  // 将完成通知投递回引擎线程池，避免直接在设备回调中恢复等待者。
  boost::asio::any_io_executor ex;
  // 持有当前尝试的完成处理器，入队失败或最后一个回调负责移交。
  boost::asio::any_completion_handler<void(CpaStatus stat)> completion_handler;
  // 尚待收齐的描述符回调数，提交前按实际批量设置。
  std::atomic<std::size_t> count;
 public:
  // 每个带标记的回调扣减一次，只有减到零的调用负责通知。
  void complete();

  // 创建时没有在途操作，执行器由所属引擎提供。
  QatCrypto (boost::asio::any_io_executor ex) : ex(ex), count(0) {}
  // 禁止复制，以免一批操作对应两份回调状态。
  QatCrypto (const QatCrypto &qat) = delete;
  // 禁止移动，设备回调持有原对象的地址。
  QatCrypto (QatCrypto &&qat) = delete;
  // 禁止用另一批的状态覆盖当前计数和处理器。
  void operator=(const QatCrypto &qat) = delete;
  // 禁止通过移动赋值替换仍被描述符引用的状态。
  void operator=(QatCrypto &&qat) = delete;

  // 描述符由调用方持有，完成令牌决定如何等待本批状态。
  template <typename CompletionToken>
  auto async_perform_op(std::span<CpaCySymDpOpData*> pOpDataVec, CompletionToken&& token);
};
#endif //QCCCRYPTO_H
