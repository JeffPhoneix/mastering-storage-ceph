#include "qcccrypto.h"
#include  <iostream>
#include "string.h"
#include <pthread.h>
#include <condition_variable>
#include "common/debug.h"
#include "include/scope_guard.h"
#include "common/dout.h"
#include "common/errno.h"
#include <atomic>
#include <utility>
#include <future>
#include <chrono>

#include <boost/asio/append.hpp>
#include <boost/asio/async_result.hpp>
#include "boost/container/static_vector.hpp"

// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_crypto
#undef dout_prefix
#define dout_prefix _prefix(_dout)

static std::ostream& _prefix(std::ostream* _dout)
{
  return *_dout << "QccCrypto: ";
}
// -----------------------------------------------------------------------------

/*
 * Callback function
 */
// 设备每完成一个描述符就回调一次，此处未传递单项状态和校验结果。
static void symDpCallback(CpaCySymDpOpData *pOpData,
                        CpaStatus status,
                        CpaBoolean verifyResult)
{
  // 仅带批次标记的描述符能找到对应等待者。
  if (nullptr != pOpData->pCallbackTag)
  {
    // 标记借用当前批次的栈对象，每个回调只扣减一次计数。
    static_cast<QatCrypto*>(pOpData->pCallbackTag)->complete();
  }
}

// 初始化入口用全局锁串行检查标志和启动服务，销毁路径未取此锁。
static std::mutex qcc_eng_mutex;
// 全局标志在启动前置真，不能单独证明某个对象已经就绪。
static std::atomic<bool> init_called = { false };
// 轮询线程用此锁进入条件等待，提交方通过原子计数更新谓词。
static std::mutex poll_inst_mutex;
// 提交方通知正在短暂休眠的轮询线程重新检查剩余轮数。
static std::condition_variable poll_inst_cv;

// 用负值区分分配失败和从零开始的合法实例下标。
#define NON_INSTANCE -1
// 连续空转达到 100 轮才短暂休眠，与设备入队重试次数分开计算。
#define RETRY_MAX_NUM 100

// 将申请转交单线程池，统一决定立即分配、排队或拒绝。
template <typename CompletionToken>
auto QccCrypto::async_get_instance(CompletionToken&& token) {
  using Signature = void(int);
  // 把调用方令牌转换为接收一个实例编号的处理器。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler) {
        // 移交处理器所有权，使取号与归还在同一线程上串行执行。
        boost::asio::post(my_pool, [this, handler = std::move(handler)]()mutable{
          // 有空闲实例时先从队首移除，下一次申请便不会取得同一下标。
          if (!open_instances.empty()) {
            int avail_inst = open_instances.front();
            open_instances.pop_front();
            // 下标已由当前请求独占，再异步通知等待方。
            boost::asio::post(boost::asio::append(std::move(handler), avail_inst));
          // 全部借出时仅在还有等待名额的情况下保留请求。
          } else if (!instance_completions.full()) {
            // keep a few objects to wait QAT instance to make sure qat full utilization as much as possible,
            // that is, QAT don't need to wait for new objects to ensure
            // that QAT will not be in a free state as much as possible
            // 将处理器留给归还路径，当前任务不再发送完成通知。
            instance_completions.push_back(std::move(handler));
          } else {
            // 等待队列已满或容量为零，通知调用方改走软件路径。
            boost::asio::post(boost::asio::append(std::move(handler), NON_INSTANCE));
          }
        });
      }, token);
}

// 退出请求作用域时排入归还任务，实际交接发生在线程池中。
void QccCrypto::QccFreeInstance(int entry) {
  // 捕获下标值，调用栈退出后仍可据此找到实例。
  boost::asio::post(my_pool, [this, entry]()mutable{
    // 有等待者时直接移交，避免新申请越过已排队的请求。
    if (!instance_completions.empty()) {
      // 取走队首处理器并携带刚归还的下标调度它。
      boost::asio::dispatch(boost::asio::append(
          std::move(instance_completions.front()), entry));
      // 移除已交接的等待项，下一次归还处理下一位。
      instance_completions.pop_front();
    } else {
      // 无人等待时才把编号放回空闲表。
      open_instances.push_back(entry);
    }
  });
}

// 初始化中途失败时停止服务，驱动版还会销毁内存环境。
void QccCrypto::cleanup() {
  // 此处未逐项释放先前申请的实例表和会话表。
  icp_sal_userStop();
#ifdef HAVE_QATDRV
  qaeMemDestroy();
#endif
  // 同时撤销本对象就绪状态和全局标志，允许后续请求再尝试初始化。
  is_init = false;
  init_called = false;
  derr << "Failure during QAT init sequence. Quitting" << dendl;
}

// 在独立线程上收取设备响应，连续多轮没有进展时限时等待。
void QccCrypto::poll_instances(void) {
  CpaStatus stat = CPA_STATUS_SUCCESS;
  // 从完整轮询预算开始，避免启动后立即休眠。
  poll_retry_num = RETRY_MAX_NUM;
  // 每轮开始检查销毁方设置的退出标志。
  while (!thread_stop) {
    // 本轮只统计轮询未返回成功的实例，与空闲队列长度无关。
    int free_instance_num = 0;
    // 每轮遍历全部句柄，跳过未标为主动轮询的实例。
    for (int iter = 0; iter < qcc_inst->num_instances; iter++) {
      if (qcc_inst->is_polled[iter] == CPA_TRUE) {
        // 响应配额传零，取回的完成事件由已注册的回调处理。
        stat = icp_sal_CyPollDpInstance(qcc_inst->cy_inst_handles[iter], 0);
        // 所有非成功状态都计入本轮无进展次数。
        if (stat != CPA_STATUS_SUCCESS) {
          free_instance_num++;
        }
      }
    }
    // 只有计数等于实例总数才扣一轮，跳过的实例也在分母中。
    if (free_instance_num == qcc_inst->num_instances) {
      poll_retry_num--;
    } else {
      // 其余情况重新给足连续轮询预算。
      poll_retry_num = RETRY_MAX_NUM;
    }
    // 预算用尽后才进入条件等待，减少空转。
    if (0 == poll_retry_num) {
      // 等待时释放此锁，返回前重新持锁检查等待结果。
      std::unique_lock lock{poll_inst_mutex};
      // 最多等待 1 毫秒，提交方补足预算后通知可提前结束等待。
      poll_inst_cv.wait_for(lock, std::chrono::milliseconds(1), [this](){return poll_retry_num > 0;});
      // 即使超时也重新轮询，避免一直等到下次提交。
      poll_retry_num = RETRY_MAX_NUM;
    }
  }
}

/*
 * We initialize QAT instance and everything that is common for all ops
*/
// 为后续请求准备设备句柄、按实例索引的管理表和轮询线程。
bool QccCrypto::init(const size_t chunk_size, const size_t max_requests) {

  // 持锁覆盖全局标志检查和整个启动过程，防止两个初始化入口同时枚举设备。
  std::lock_guard<std::mutex> l(qcc_eng_mutex);
  CpaStatus stat = CPA_STATUS_SUCCESS;
  // 在检查重复调用前保存分块字节数和请求预算，供后续重试使用。
  this->chunk_size = chunk_size;
  this->max_requests = max_requests;

  // 已有初始化调用时直接返回真，此分支不会设置本对象的就绪标志。
  if (init_called) {
    dout(10) << "Init sequence already called. Skipping duplicate call" << dendl;
    return true;
  }

  // First call to init
  dout(15) << "First init for QAT" << dendl;
  // 先标记启动已开始，驱动版内存初始化失败时通过清理路径撤销。
  init_called = true;

#ifdef HAVE_QATDRV
  // Find if the usermode memory driver is available. We need to this to
  // create contiguous memory needed by QAT.
  stat = qaeMemInit();
  if (stat != CPA_STATUS_SUCCESS) {
    derr << "Unable to load memory driver" << dendl;
    this->cleanup();
    return false;
  }
#endif
  // 使用 CEPH 服务名启动用户态加速服务，成功后才能枚举实例。
  stat = icp_sal_userStart("CEPH");
  // 启动失败时重置初始化状态并向上返回假。
  if (stat != CPA_STATUS_SUCCESS) {
    derr << "Unable to start qat device" << dendl;
    this->cleanup();
    return false;
  }

  // 先申请实例管理结构，用来接收设备数量和句柄表。
  qcc_os_mem_alloc((void **)&qcc_inst, sizeof(QCCINST));
  // 管理结构为空时停止服务，不能继续写入枚举结果。
  if (qcc_inst == NULL) {
    derr << "Unable to alloc mem for instance struct" << dendl;
    this->cleanup();
    return false;
  }

  // Initialize contents of qcc_inst
  // 枚举前把数量和句柄表设为尚无实例的状态。
  qcc_inst->num_instances = 0;
  qcc_inst->cy_inst_handles = NULL;

  // 查询密码实例总数，后续各数组均按该值分配。
  stat = cpaCyGetNumInstances(&(qcc_inst->num_instances));
  // 查询出错或没有实例都无法分派请求，清理后返回假。
  if ((stat != CPA_STATUS_SUCCESS) || (qcc_inst->num_instances <= 0)) {
    derr << "Unable to find available instances" << dendl;
    this->cleanup();
    return false;
  }

  // 按每个实例一个句柄申请普通堆内存。
  qcc_os_mem_alloc((void **)&qcc_inst->cy_inst_handles,
      ((int)qcc_inst->num_instances * sizeof(CpaInstanceHandle)));
  // 缺少句柄数组时终止枚举并撤销启动标志。
  if (qcc_inst->cy_inst_handles == NULL) {
    derr << "Unable to allocate instances array memory" << dendl;
    this->cleanup();
    return false;
  }

  // 将实际句柄按下标填入刚分配的数组。
  stat = cpaCyGetInstances(qcc_inst->num_instances, qcc_inst->cy_inst_handles);
  // 取句柄失败时不启动任何实例，交由通用清理路径收尾。
  if (stat != CPA_STATUS_SUCCESS) {
    derr << "Unable to get instances" << dendl;
    this->cleanup();
    return false;
  }
  dout(1) << "Get instances num: " << qcc_inst->num_instances << dendl;
  // 仅超出设备数量的请求预算用于排队，预算较小也不裁减实例。
  if (max_requests > qcc_inst->num_instances) {
    instance_completions.set_capacity(max_requests - qcc_inst->num_instances);
  }
  // 空闲表需能同时容纳全部已归还的实例。
  open_instances.set_capacity(qcc_inst->num_instances);

  int iter = 0;
  //Start Instances
  // 逐个启动枚举到的设备，全部成功后再查询轮询方式。
  for (iter = 0; iter < qcc_inst->num_instances; iter++) {
    stat = cpaCyStartInstance(qcc_inst->cy_inst_handles[iter]);
    // 任一启动失败即停止服务，不继续尝试余下设备。
    if (stat != CPA_STATUS_SUCCESS) {
      derr << "Unable to start instance" << dendl;
      this->cleanup();
      return false;
    }
  }

  // 为每个实例分配轮询标志表，此处未检查分配结果。
  qcc_os_mem_alloc((void **)&qcc_inst->is_polled,
      ((int)qcc_inst->num_instances * sizeof(CpaBoolean)));
  CpaInstanceInfo2 info;
  // 按句柄逐项查询，查询失败的实例按无需主动轮询记录。
  for (iter = 0; iter < qcc_inst->num_instances; iter++) {
    qcc_inst->is_polled[iter] = cpaCyInstanceGetInfo2(qcc_inst->cy_inst_handles[iter],
        &info) == CPA_STATUS_SUCCESS ? info.isPolled : CPA_FALSE;
  }

  // Allocate memory structures for all instances
  // 只分配会话管理表，具体上下文等到实例首次借出时再建。
  qcc_os_mem_alloc((void **)&qcc_sess,
      ((int)qcc_inst->num_instances * sizeof(QCCSESS)));
  // 表分配失败时停止初始化，后续无法按下标保存会话。
  if (qcc_sess == NULL) {
    derr << "Unable to allocate memory for session struct" << dendl;
    this->cleanup();
    return false;
  }

  // 另行为每个实例预留一组描述符和数据缓冲区指针。
  qcc_os_mem_alloc((void **)&qcc_op_mem,
      ((int)qcc_inst->num_instances * sizeof(QCCOPMEM)));
  // 此处仍检查会话表，未检查刚分配的操作内存表。
  if (qcc_sess == NULL) {
    derr << "Unable to allocate memory for opmem struct" << dendl;
    this->cleanup();
    return false;
  }

  //At this point we are only doing an user-space version.
  // 逐个配置设备访问内存和返回结果所需的接口。
  for (iter = 0; iter < qcc_inst->num_instances; iter++) {
    // 注册虚拟地址到设备物理地址的转换函数。
    stat = cpaCySetAddressTranslation(qcc_inst->cy_inst_handles[iter],
                                       qaeVirtToPhysNUMA);
    // 地址转换设置成功后才把下标放入空闲表。
    if (stat == CPA_STATUS_SUCCESS) {
      open_instances.push_back(iter);
      // 首次借出时仍需为该实例分配全部操作槽。
      qcc_op_mem[iter].is_mem_alloc = false;

      // 每个实例共用同一回调，通过描述符标记区分批次。
      stat = cpaCySymDpRegCbFunc(qcc_inst->cy_inst_handles[iter], symDpCallback);
      // 注册失败时直接返回假，未走清理路径，全局启动标志仍为真。
      if (stat != CPA_STATUS_SUCCESS) {
        dout(1) << "QAT init error, Unable to register callback function for instance " << iter << " with status = " << stat << dendl;
        if (stat == CPA_STATUS_FAIL) {
          dout(1) << "QAT init: check that 'ServicesEnabled' in '/etc/sysconfig/qat' is configured with 'sym'" << dendl;
        }
        return false;
      }
    } else {
      dout(1) << "Unable to find address translations of instance " << iter << dendl;
      // 地址转换设置失败则撤销启动状态，后续请求可以重新初始化。
      this->cleanup();
      return false;
    }
  }

  // 所有实例绑定回调后再启动轮询，线程会读取已经填好的实例表。
  qat_poll_thread = make_named_thread("qat_poll", &QccCrypto::poll_instances, this);

  // 此时才允许当前对象的批处理入口申请实例。
  is_init = true;
  dout(10) << "Init complete" << dendl;
  return true;
}

// 正常销毁要求调用方已结束设备请求，再停止线程和回收各层资源。
bool QccCrypto::destroy() {
  // 未就绪或已经清理过时跳过释放，涵盖外层和成员连续析构的情况。
  if((!is_init) || (!init_called)) {
    dout(15) << "QAT not initialized here. Nothing to do" << dendl;
    return false;
  }

  // 先请求轮询退出，避免回收实例表后线程仍访问句柄。
  thread_stop = true;
  // 只在轮询线程可等待时加入，等待其离开轮询循环。
  if (qat_poll_thread.joinable()) {
    qat_poll_thread.join();
  }
  // 等待线程池中的分配、归还和通知任务结束。
  my_pool.join();

  dout(10) << "Destroying QAT crypto & related memory" << dendl;
  int iter = 0;

  // Free up op related memory
  // 按实例遍历全部槽位，这里没有按首次分配标志筛选。
  for (iter =0; iter < qcc_inst->num_instances; iter++) {
    // 每个槽位的指针须已有效或为空，普通堆分配本身不会清零。
    for (size_t i = 0; i < MAX_NUM_SYM_REQ_BATCH; i++) {
      // 依次释放原地运算区、IV 副本和设备描述符。
      qcc_contig_mem_free((void **)&(qcc_op_mem[iter].src_buff[i]));
      qcc_contig_mem_free((void **)&(qcc_op_mem[iter].iv_buff[i]));
      qcc_contig_mem_free((void **)&(qcc_op_mem[iter].sym_op_data[i]));
    }
  }

  // Free up Session memory
  // 在设备停止之前逐个移除会话，此处未区分是否首次使用过实例。
  for (iter = 0; iter < qcc_inst->num_instances; iter++) {
    cpaCySymDpRemoveSession(qcc_inst->cy_inst_handles[iter], qcc_sess[iter].sess_ctx);
    // 不检查移除返回值，随后释放保存上下文的连续内存。
    qcc_contig_mem_free((void **)&(qcc_sess[iter].sess_ctx));
  }

  // Stop QAT Instances
  // 会话清理后才逐个停止设备，停止状态未并入返回值。
  for (iter = 0; iter < qcc_inst->num_instances; iter++) {
    cpaCyStopInstance(qcc_inst->cy_inst_handles[iter]);
  }

  // Free up the base structures we use
  // 先释放操作表和会话表，再释放句柄与轮询标志，最后释放实例结构。
  qcc_os_mem_free((void **)&qcc_op_mem);
  qcc_os_mem_free((void **)&qcc_sess);
  qcc_os_mem_free((void **)&(qcc_inst->cy_inst_handles));
  qcc_os_mem_free((void **)&(qcc_inst->is_polled));
  qcc_os_mem_free((void **)&qcc_inst);

  //Un-init memory driver and QAT HW
  // 停止用户态服务，驱动版还需在连续内存释放后销毁分配环境。
  icp_sal_userStop();
#ifdef HAVE_QATDRV
  qaeMemDestroy();
#endif
  // 清除两级标志，返回真表示执行过这条销毁路径。
  init_called = false;
  is_init = false;
  return true;
}

// 借一个实例配置本次请求的会话，所有硬件批次结束后统一归还。
bool QccCrypto::perform_op_batch(unsigned char* out, const unsigned char* in, size_t size,
    Cpa8U *iv,
    Cpa8U *key,
    CpaCySymCipherDirection op_type,
    optional_yield y)
{
  // 只有全局启动标志为假才用保存的参数重试初始化。
  if (!init_called) {
    dout(10) << "QAT not intialized yet. Initializing now..." << dendl;
    // 本次初始化仍失败时直接交回调用方，不进入实例队列。
    if (!QccCrypto::init(chunk_size, max_requests)) {
      derr << "QAT init failed" << dendl;
      return false;
    }
  }

  // 全局启动不代表本对象已就绪，未就绪时跳过设备操作。
  if (!is_init)
  {
    dout(1) << "QAT not initialized in this instance or init failed" << dendl;
    return is_init;
  }
  CpaStatus status = CPA_STATUS_SUCCESS;
  // 未拿到下标前先用失败标记占位。
  int avail_inst = NON_INSTANCE;

  // 有协程上下文时挂起当前协程，直到分配方交付下标。
  if (y) {
    boost::asio::yield_context yield = y.get_yield_context();
    avail_inst = async_get_instance(yield);
  } else {
    // 无协程时通过同一队列申请，由当前线程阻塞取得结果。
    auto result = async_get_instance(boost::asio::use_future);
    avail_inst = result.get();
  }

  // 没有空闲实例且无法排队时返回假，此时无需归还。
  if (avail_inst == NON_INSTANCE) {
    return false;
  }

  dout(15) << "Using dp_batch inst " << avail_inst << dendl;

  // 取得下标后立即安装作用域守卫，分配或建会话失败也会执行。
  auto sg = make_scope_guard([this, avail_inst] {
      //free up the instance irrespective of the op status
      dout(15) << "Completed task under " << avail_inst << dendl;
      // 清除操作标记后异步归还，下一个请求可复用该实例的内存。
      qcc_op_mem[avail_inst].op_complete = false;
      QccCrypto::QccFreeInstance(avail_inst);
      });

  /*
   * Allocate buffers for this version of the instance if not already done.
   * Hold onto to most of them until destructor is called.
  */
  // 仅首次借出或上次未分配完整时申请设备内存。
  if (qcc_op_mem[avail_inst].is_mem_alloc == false) {
    // 一次备齐最大批量的槽位，即使此次请求只用其中一部分。
    for (size_t i = 0; i < MAX_NUM_SYM_REQ_BATCH; i++) {
      // Allocate IV memory
      // 为每槽的 16 字节 IV 申请按 8 字节对齐的连续内存。
      status = qcc_contig_mem_alloc((void **)&(qcc_op_mem[avail_inst].iv_buff[i]), AES_256_IV_LEN, 8);
      // 分配失败时守卫仍归还实例，此处未逐项回收已经分配的槽位。
      if (status != CPA_STATUS_SUCCESS) {
        derr << "Unable to allocate iv_buff memory" << dendl;
        return false;
      }

      // Allocate src memory
      // 原地运算区按完整分块大小分配，尾块只使用有效前缀。
      status = qcc_contig_mem_alloc((void **)&(qcc_op_mem[avail_inst].src_buff[i]), chunk_size, 8);
      // 数据区不足时不提交本次请求，整组分配标志仍为假。
      if (status != CPA_STATUS_SUCCESS) {
        derr << "Unable to allocate src_buff memory" << dendl;
        return false;
      }

      //Setup OpData
      // 设备还要读取描述符本身，因此也从连续内存分配。
      status = qcc_contig_mem_alloc((void **)&(qcc_op_mem[avail_inst].sym_op_data[i]),
          sizeof(CpaCySymDpOpData), 8);
      // 描述符缺失时不能组成批次，提前返回并触发归还。
      if (status != CPA_STATUS_SUCCESS) {
        derr << "Unable to allocate opdata memory" << dendl;
        return false;
      }
    }

    // Set memalloc flag so that we don't go through this exercise again.
    // 标记只表示槽位已备齐，后续建会话失败也不会撤销。
    qcc_op_mem[avail_inst].is_mem_alloc = true;
    // 清空首次使用的上下文指针，引导初始化函数查询大小并分配。
    qcc_sess[avail_inst].sess_ctx = nullptr;
    // 首次建会话直接使用本次密钥和方向，此路径没有重试循环。
    status = initSession(qcc_inst->cy_inst_handles[avail_inst],
                             &(qcc_sess[avail_inst].sess_ctx),
                             (Cpa8U *)key,
                             op_type);
  } else {
    // 槽位已备齐时重建会话，避免沿用上次请求的密钥和方向。
    do {
      // 移除旧会话但保留上下文存储，此调用的返回值没有参与重试判断。
      cpaCySymDpRemoveSession(qcc_inst->cy_inst_handles[avail_inst], qcc_sess[avail_inst].sess_ctx);
      // 用本次参数初始化上下文，若地址为空仍会尝试分配。
      status = initSession(qcc_inst->cy_inst_handles[avail_inst],
                           &(qcc_sess[avail_inst].sess_ctx),
                           (Cpa8U *)key,
                           op_type);
      // 仅初始化返回重试状态时重复移除和重建，此循环未设次数上限。
      if (unlikely(status == CPA_STATUS_RETRY)) {
        dout(1) << "cpaCySymDpRemoveSession and initSession retry" << dendl;
      }
    } while (status == CPA_STATUS_RETRY);
  }
  // 未建成会话就返回假，由作用域守卫安排归还实例。
  if (unlikely(status != CPA_STATUS_SUCCESS)) {
    derr << "Unable to init session with status =" << status << dendl;
    return false;
  }

  // 在同一实例上处理全部分块，长度传入 32 位参数，每块消耗 16 字节 IV。
  return symPerformOp(avail_inst,
                      qcc_sess[avail_inst].sess_ctx,
                      in,
                      out,
                      size,
                      reinterpret_cast<Cpa8U*>(iv),
                      AES_256_IV_LEN, y);
}

/*
 * Perform session update
 */
// 此接口可直接更新已有会话，当前批处理路径未调用它。
CpaStatus QccCrypto::updateSession(CpaCySymSessionCtx sessionCtx,
                               Cpa8U *pCipherKey,
                               CpaCySymCipherDirection cipherDirection) {
  CpaStatus status = CPA_STATUS_SUCCESS;
  CpaCySymSessionUpdateData sessionUpdateData = {0};

  // 同时声明密钥和方向需要更新，其他会话配置保持原值。
  sessionUpdateData.flags = CPA_CY_SYM_SESUPD_CIPHER_KEY;
  sessionUpdateData.flags |= CPA_CY_SYM_SESUPD_CIPHER_DIR;
  // 填入与更新标志对应的两项新参数。
  sessionUpdateData.pCipherKey = pCipherKey;
  sessionUpdateData.cipherDirection = cipherDirection;

  // 将更新交给设备库，非成功状态只记录并原样返回。
  status = cpaCySymUpdateSession(sessionCtx, &sessionUpdateData);

  if (unlikely(status != CPA_STATUS_SUCCESS)) {
    dout(10) << "cpaCySymUpdateSession failed with status = " << status << dendl;
  }

  return status;
}

// 用本次请求的密钥和方向建立仅执行 AES-CBC 的设备会话。
CpaStatus QccCrypto::initSession(CpaInstanceHandle cyInstHandle,
                             CpaCySymSessionCtx *sessionCtx,
                             Cpa8U *pCipherKey,
                             CpaCySymCipherDirection cipherDirection) {
  CpaStatus status = CPA_STATUS_SUCCESS;
  Cpa32U sessionCtxSize = 0;
  CpaCySymSessionSetupData sessionSetupData;
  // 清零未显式配置的选项，再填写本次密码操作所需的字段。
  memset(&sessionSetupData, 0, sizeof(sessionSetupData));

  // 选择普通优先级和纯密码操作，不配置消息认证阶段。
  sessionSetupData.sessionPriority = CPA_CY_PRIORITY_NORMAL;
  sessionSetupData.symOperation = CPA_CY_SYM_OP_CIPHER;
  // 固定算法为 CBC 模式的 AES，密钥长度按字节传入。
  sessionSetupData.cipherSetupData.cipherAlgorithm = CPA_CY_SYM_CIPHER_AES_CBC;
  sessionSetupData.cipherSetupData.cipherKeyLenInBytes = AES_256_KEY_SIZE;
  // 密钥和加解密方向在本次会话内共用，IV 留给每个描述符指定。
  sessionSetupData.cipherSetupData.pCipherKey = pCipherKey;
  sessionSetupData.cipherSetupData.cipherDirection = cipherDirection;

  // 已有上下文存储时跳过查询和分配，仍需重新初始化会话。
  if (nullptr == *sessionCtx) {
    // 由设备根据实例和算法配置给出所需上下文字节数。
    status = cpaCySymDpSessionCtxGetSize(cyInstHandle, &sessionSetupData, &sessionCtxSize);
    // 只有查询成功才按实际大小申请连续内存并回填指针。
    if (likely(CPA_STATUS_SUCCESS == status)) {
      status = qcc_contig_mem_alloc((void **)(sessionCtx), sessionCtxSize);
    } else {
      dout(1) << "cpaCySymDpSessionCtxGetSize failed with status = " << status << dendl;
    }
  }
  // 查询或分配出错时保留原状态，不向设备传递无效上下文。
  if (likely(CPA_STATUS_SUCCESS == status)) {
    // 在选定实例上把配置写入首次分配或复用的会话存储。
    status = cpaCySymDpInitSession(cyInstHandle,
                                   &sessionSetupData,
                                   *sessionCtx);
    if (unlikely(status != CPA_STATUS_SUCCESS)) {
      dout(1) << "cpaCySymDpInitSession failed with status = " << status << dendl;
    }
  } else {
    dout(1) << "Session alloc failed with status = " << status << dendl;
  }
  // 透传设备状态，供外层区分成功、可重试和其他失败。
  return status;
}

// 把一次入队尝试包装成等待整个批次完成的异步操作。
template <typename CompletionToken>
auto QatCrypto::async_perform_op(std::span<CpaCySymDpOpData*> pOpDataVec, CompletionToken&& token) {
  using Signature = void(CpaStatus);
  // 由令牌生成接收设备状态的处理器，传入的指针数组仍由调用方持有。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, std::span<CpaCySymDpOpData*> pOpDataVec) {
        // 先接管处理器，确保设备开始回调时已经有通知目标。
        completion_handler = std::move(handler);

        // 按实际描述符数设置倒计数，最后一批可能不足 32 项。
        count = pOpDataVec.size();
        // 提交方已恢复轮询预算，唤醒可能正在等待的轮询线程。
        poll_inst_cv.notify_one();
        // 最后一个参数要求立即启动处理，入队成功后仍须等回调。
        CpaStatus status = cpaCySymDpEnqueueOpBatch(pOpDataVec.size(), pOpDataVec.data(), CPA_TRUE);

        // 入队未成功时直接投递该状态，包括可由外层重试的状态。
        if (status != CPA_STATUS_SUCCESS) {
          boost::asio::post(bind_executor(ex,
              boost::asio::append(std::move(completion_handler), status)));
        }
      }, token, pOpDataVec);
}

// 由最后一个到达的描述符回调通知批次等待方。
void QatCrypto::complete() {
  // 每项应恰好回调一次，原子递减到零的回调独占处理器。
  if (--count == 0) {
    // 投递的成功表示回调已收齐，这里没有汇总各项的设备状态。
    boost::asio::post(bind_executor(ex,
        boost::asio::append(std::move(completion_handler), CPA_STATUS_SUCCESS)));
  }
  return;
}

// 将一次请求按设备批量上限切分，等待当前批次结束后再复用槽位。
bool QccCrypto::symPerformOp(int avail_inst,
                              CpaCySymSessionCtx sessionCtx,
                              const Cpa8U *pSrc,
                              Cpa8U *pDst,
                              Cpa32U size,
                              Cpa8U *pIv,
                              Cpa32U ivLen,
                              optional_yield y) {
  CpaStatus status = CPA_STATUS_SUCCESS;
  // 以字节计算一批可覆盖的范围，要求分块大小非零。
  Cpa32U one_batch_size = chunk_size * MAX_NUM_SYM_REQ_BATCH;
  // IV 序号随请求持续递增，不随批内槽位从零重排。
  Cpa32U iv_index = 0;
  // 重试次数跨批次累计，之前成功的批次不会重置它。
  size_t perform_retry_num = 0;
  // 每轮从下一批的首字节开始，零长度输入不会提交描述符。
  for (Cpa32U off = 0; off < size; off += one_batch_size) {
    // 该栈对象供本批所有描述符回调使用，等待结束前保持存活。
    QatCrypto helper{my_pool.get_executor()};
    // 只把本轮实际使用的描述符指针放进固定容量的数组。
    boost::container::static_vector<CpaCySymDpOpData*, MAX_NUM_SYM_REQ_BATCH> pOpDataVec;
    // 同时受剩余输入和槽位数限制，每轮为一个分块准备操作。
    for (Cpa32U offset = off, i = 0; offset < size && i < MAX_NUM_SYM_REQ_BATCH; offset += chunk_size, i++) {
      // 通过实例下标和批内序号取出配套的描述符、数据区和 IV 区。
      CpaCySymDpOpData *pOpData = qcc_op_mem[avail_inst].sym_op_data[i];
      Cpa8U *pSrcBuffer = qcc_op_mem[avail_inst].src_buff[i];
      Cpa8U *pIvBuffer = qcc_op_mem[avail_inst].iv_buff[i];
      // 尾块只提交剩余字节，不把槽位中未使用的空间算入消息。
      Cpa32U process_size = offset + chunk_size <= size ? chunk_size : size - offset;
      // copy source into buffer
      // 将当前输入复制到设备可访问的内存，原输入不参与原地写回。
      memcpy(pSrcBuffer, pSrc + offset, process_size);
      // copy IV into buffer
      // 按全局分块序号复制 IV，重试同一批时不再推进序号。
      memcpy(pIvBuffer, &pIv[iv_index * ivLen], ivLen);
      iv_index++;

      //pOpData assignment
      // 描述符自身也要提供设备可访问的物理地址。
      pOpData->thisPhys = qaeVirtToPhysNUMA(pOpData);
      // 批内各项共用借到的设备句柄和本次请求的会话。
      pOpData->instanceHandle = qcc_inst->cy_inst_handles[avail_inst];
      pOpData->sessionCtx = sessionCtx;
      // 标记指回本批计数对象，完成顺序无需与提交顺序一致。
      pOpData->pCallbackTag = &helper;
      // 数据已从槽首开始存放，只对实际复制的字节执行变换。
      pOpData->cryptoStartSrcOffsetInBytes = 0;
      pOpData->messageLenToCipherInBytes = process_size;
      // 同时提供 IV 的物理地址、进程内指针和字节长度。
      pOpData->iv = qaeVirtToPhysNUMA(pIvBuffer);
      pOpData->pIv = pIvBuffer;
      pOpData->ivLenInBytes = ivLen;
      // 源和目标使用同一物理地址，结果将覆盖槽内输入副本。
      pOpData->srcBuffer = qaeVirtToPhysNUMA(pSrcBuffer);
      pOpData->srcBufferLen = process_size;
      pOpData->dstBuffer = qaeVirtToPhysNUMA(pSrcBuffer);
      pOpData->dstBufferLen = process_size;

      // 保持槽位顺序，回写时即可按原偏移定位结果。
      pOpDataVec.push_back(pOpData);
    }

    do {
      // 每次入队前恢复轮询预算，使随后发出的通知能满足等待谓词。
      poll_retry_num = RETRY_MAX_NUM;
      // 协程路径让出执行权，等待入队失败通知或整批回调收齐。
      if (y) {
        boost::asio::yield_context yield = y.get_yield_context();
        status = helper.async_perform_op(std::span<CpaCySymDpOpData*>(pOpDataVec), yield);
      } else {
        // 非协程路径阻塞取得同一批次的最终通知状态。
        auto result = helper.async_perform_op(std::span<CpaCySymDpOpData*>(pOpDataVec), boost::asio::use_future);
        status = result.get();
      }
      // 仅入队返回可重试时才用原描述符再次提交。
      if (status == CPA_STATUS_RETRY) {
        // 整次请求累计第四次收到重试状态时停止尝试。
        if (++perform_retry_num > 3) {
          // 请求设备立即处理已排队操作，随后直接返回假，跳过末尾清零。
          cpaCySymDpPerformOpNow(qcc_inst->cy_inst_handles[avail_inst]);
          return false;
        }
      }
    // 除重试状态外都离开循环，按结果选择回写或收尾。
    } while (status == CPA_STATUS_RETRY);

    // 收到批次成功通知后才读取各槽位的原地运算结果。
    if (likely(CPA_STATUS_SUCCESS == status)) {
      // 按准备阶段相同的偏移和槽位顺序回写，避免依赖回调顺序。
      for (Cpa32U offset = off, i = 0; offset < size && i < MAX_NUM_SYM_REQ_BATCH; offset += chunk_size, i++) {
        Cpa8U *pSrcBuffer = qcc_op_mem[avail_inst].src_buff[i];
        // 最后一个槽位仅复制有效字节，避免覆盖输出区末尾之外的数据。
        Cpa32U process_size = offset + chunk_size <= size ? chunk_size : size - offset;
        memcpy(pDst + offset, pSrcBuffer, process_size);
      }
    } else {
      dout(1) << "async_perform_op failed with status = " << status << dendl;
      // 其他失败停止后续批次，此前已写入输出区的结果不会回滚。
      break;
    }
  }

  // 槽位跨批复用，需要清理的槽数最多为一批的容量。
  Cpa32U max_used_buffer_num = iv_index > MAX_NUM_SYM_REQ_BATCH ? MAX_NUM_SYM_REQ_BATCH : iv_index;
  // 对使用过的每个槽清零整个分块空间及 IV，内存留待下次借用。
  for (Cpa32U i = 0; i < max_used_buffer_num; i++) {
    memset(qcc_op_mem[avail_inst].src_buff[i], 0, chunk_size);
    memset(qcc_op_mem[avail_inst].iv_buff[i], 0, ivLen);
  }
  // 返回末次状态是否成功，失败时由 RGW 从输入起点重新计算。
  return (CPA_STATUS_SUCCESS == status);
}
