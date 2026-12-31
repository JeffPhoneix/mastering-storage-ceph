/* 
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2024 Huawei Technologies Co., Ltd All rights reserved.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <atomic>
#include <mutex>
#include "unistd.h"
#include "common/debug.h"
#include "UadkAccel.h"

using std::ostream;
using std::string;

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_compressor
#undef dout_prefix
#define dout_prefix _prefix(_dout)

// 本次输入只消费了一部分，需要更换输出区后继续。
#define NEED_MORE_OUT_BUFFER  5
// 当前输入已耗尽，但解码器还没有报告流结束。
#define PROCESS_NOT_FINISH    6
// 每轮输出区至少分配 32 KiB。
#define UADK_MIN_BUFFER       (32*1024)
// 单次提交的输入和单次分配的输出各以 8 MiB 为上限。
#define UADK_MAX_BUFFER       (8*1024*1024)

static ostream&
_prefix(std::ostream* _dout)
{
  return *_dout << "UadkAccel: ";
}

// 成功建立共享引擎后置位，初始化快路径和销毁路径都读取它。
static std::atomic<bool> init_called = false;
// 计数按初始化调用增加，失败时撤回，不随每次编解码变化。
static std::atomic<size_t> uadk_compressor_thread_num = 0;
// 只串行化慢路径初始化，销毁路径没有获取这把锁。
static std::mutex uadk_lock;

// 保存跨会话复用的设备资源，直到最后一次释放。
struct UadkEngine {
  // 上下文数组及总数同时供库初始化和末次清理使用。
  struct wd_ctx_config ctx_cfg;
  // 轮询调度器按操作方向分配不同区间的上下文。
  struct wd_sched *sched;
  // 记录设备所在的 NUMA 节点，建会话时使用同一节点。
  int numa_id;
} engine;

// helper function, can be reserved for custom scheduling policy, in here, munged to 0 if ret is positive.
// 向调度器提供轮询回调，完成数量通过指针交回。
static int lib_poll_func(__u32 pos, __u32 expect, __u32 *count)
{
  // 在指定位置轮询期望的完成数。
  int ret = wd_comp_poll_ctx(pos, expect, count);
  // 负错误码原样上传，非负结果统一表示调用成功。
  if (ret < 0)
    return ret;
  return 0;
}

// 持有初始化锁时建立共享引擎，任一步失败都要释放已取得的资源。
static int uadk_init()
{
  dout(10) << __func__ << ": uadk_init()." << dendl;
  // 等锁期间其他调用可能已经完成初始化，锁内再查一次。
  if (init_called) {
    dout(10) << __func__ << ": UADK already init." << dendl;
    return 0;
  }

  int ret = 0;
  // 为压缩和解压分配轮转调度器，并注册轮询回调。
  engine.sched = wd_sched_rr_alloc(SCHED_POLICY_RR, 2, 4, lib_poll_func);

  // 调度器分配失败时还没有申请设备资源。
  if (engine.sched == nullptr) {
    derr << __func__ << ": wd_sched_rr_alloc fail" << dendl;
    return -ENOMEM;
  }
  // 为接下来注册的调度区间设置调度器名称。
  engine.sched->name = "sched_rr";

  // 按算法能力查找能执行 zlib 的设备。
  struct uacce_dev *uadk_dev = wd_get_accel_dev("zlib");
  // 设备不可用时只需撤销先前的调度器分配。
  if (uadk_dev == nullptr) {
    derr << __func__ << ": cannot get uadk device " << dendl;
    // 释放调度器并清空共享指针，留待下次初始化。
    wd_sched_rr_release(engine.sched);
    engine.sched = nullptr;
    return -ECANCELED;
  }
  // 在释放设备描述之前保存调度所需的节点号。
  engine.numa_id = uadk_dev->numa_id;
  // 配置给出两个方向共用的同步上下文总数。
  uint64_t cmprs_ctx_num = g_ceph_context->_conf.get_val<uint64_t>("uadk_wd_sync_ctx_num");
  // 保存总数并分配对应槽位，实际设备句柄还要逐个申请。
  engine.ctx_cfg.ctx_num = cmprs_ctx_num;
  engine.ctx_cfg.ctxs = new wd_ctx[cmprs_ctx_num];

  unsigned int i;

  /******** request ctxs (compress ctx num + decompress ctx num) ********/
  // 逐槽申请，失败时下标 i 正好等于已取得的句柄数。
  for (i = 0; i != cmprs_ctx_num; ++i) {
    engine.ctx_cfg.ctxs[i].ctx = wd_request_ctx(uadk_dev);
    // 当前槽为空，清理范围必须排除它。
    if (!engine.ctx_cfg.ctxs[i].ctx) {
      derr << __func__ << ": UADK ctx ERROR !" << dendl;
      // 保留失败原因后转入公共清理路径。
      ret = -ECANCELED;
      goto out_fill;
    }
  }

  struct sched_params param;
  /******** create sched instance for compress ctx ********/
  // 前半段只接收同步压缩请求，奇数总量时向下取整。
  for(unsigned int m = 0; m != cmprs_ctx_num / 2; ++m) {
    engine.ctx_cfg.ctxs[m].op_type = WD_DIR_COMPRESS;
    engine.ctx_cfg.ctxs[m].ctx_mode = CTX_MODE_SYNC;
  }
  // 为设备所在节点登记压缩方向和同步模式。
  param.numa_id = engine.numa_id;
  param.type = WD_DIR_COMPRESS;
  param.mode = CTX_MODE_SYNC;
  // 调度区间包含两端，计算末下标要求前半段至少有一个槽位。
  param.begin = 0;
  param.end = cmprs_ctx_num / 2 - 1;

  // 将前半段绑定到轮转调度器的压缩方向。
  ret = wd_sched_rr_instance((const struct wd_sched *)engine.sched, &param);
  // 注册失败时所有上下文均已申请，需要全部回收。
  if (ret < 0) {
    derr << __func__ << ": Fail to fill compress sched region."
	 << "(" << ret << ")" << dendl;
    goto out_fill;
  }

  /******** create sched instance for decompress ctx ********/
  // 从分界点到数组末尾均用于同步解压，包括奇数时多出的一个槽位。
  for(unsigned int m = cmprs_ctx_num / 2; m != cmprs_ctx_num; ++m) {
    engine.ctx_cfg.ctxs[m].op_type = WD_DIR_DECOMPRESS;
    engine.ctx_cfg.ctxs[m].ctx_mode = CTX_MODE_SYNC;
  }
  // 复用同一节点参数，将方向和闭区间切换到后半段。
  param.type = WD_DIR_DECOMPRESS;
  param.mode = CTX_MODE_SYNC;
  param.begin = cmprs_ctx_num / 2;
  param.end = cmprs_ctx_num - 1;
  // 让解压会话只能调度到解压上下文。
  ret = wd_sched_rr_instance((const struct wd_sched *)engine.sched, &param);
  // 第二次注册失败时连同前一个区间一起销毁调度器。
  if (ret < 0) {
    derr << __func__ << ": Fail to fill decompress sched region."
	 << "(" << ret << ")" << dendl;
    goto out_fill;
  }

  // 两个方向都就绪后才把上下文和调度器交给压缩库。
  ret = wd_comp_init(&engine.ctx_cfg, engine.sched);
  // 库初始化以零为成功，非零均进入资源回收路径。
  if (ret != 0) {
    derr << __func__ << ": fail to init UADK !"
	 << "(" << ret << ")" << dendl;
    goto out_fill;
  }

  // 成功后只释放临时设备描述，上下文继续归共享引擎持有。
  free(uadk_dev);
  uadk_dev = nullptr;
  // 全部资源就绪后发布标志，后续调用可以跳过建引擎步骤。
  init_called = true;
  return 0;

out_fill:
  // 只释放下标小于 i 的有效句柄，兼顾申请中途和全部申请后的失败。
  for (unsigned int j = 0; j != i; ++j)
    wd_release_ctx(engine.ctx_cfg.ctxs[j].ctx);

  // 句柄归还后再释放数组及已登记的调度区间。
  delete[] engine.ctx_cfg.ctxs;
  wd_sched_rr_release(engine.sched);
  engine.sched = nullptr;
  // 失败路径也释放设备描述，初始化标志保持未就绪。
  free(uadk_dev);
  uadk_dev = nullptr;
  // 将出错步骤的返回值交给外层撤销使用计数。
  return ret;
}

// 为本次使用登记引用，必要时建立共享引擎。
bool UadkAccel::init()
{
  dout(10) << __func__ << ": UadkAccel::init" << dendl;
  // 先增加计数，复用已有引擎的调用也需要对应的释放。
  ++uadk_compressor_thread_num;

  // 已经就绪时无需再次申请上下文。
  if (init_called) {
    dout(10) << __func__ << ": UADK already init." << dendl;
    return true;
  }

  // 首次使用者在此排队，进入锁后由 uadk_init 再核对标志。
  uadk_lock.lock();
  int ret = uadk_init();
  // 建立或回收资源结束后释放锁，计数回退使用原子操作。
  uadk_lock.unlock();

  // 本次初始化失败，不为它保留引擎引用。
  if (ret != 0) {
    derr << __func__ << ": fail to init uadk.(ret=" << ret << ")" << dendl;
    // 撤销入口处的增量，返回假使 zlib 后端不启用这条路径。
    --uadk_compressor_thread_num;
    return false;
  }

  return true;
}

// 为一整条压缩流分配会话，让连续请求共享流状态。
handle_t UadkAccel::create_comp_session()
{
  struct wd_comp_sess_setup setup;
  struct sched_params ss_param = {0};

  // 选择 zlib 压缩方向，固定使用一级压缩和 8 KiB 窗口。
  setup.op_type = WD_DIR_COMPRESS;
  setup.alg_type = WD_ZLIB;
  setup.comp_lv = WD_COMP_L1;
  setup.win_sz = WD_COMP_WS_8K;

  // 用方向和设备节点匹配初始化时登记的压缩区间。
  ss_param.type = setup.op_type;
  ss_param.numa_id = engine.numa_id;
  setup.sched_param = &ss_param;
  // 返回库给出的句柄，外层没有单独检查分配结果。
  handle_t h_comp_sess = wd_comp_alloc_sess(&setup);
  return h_comp_sess;
}

// 释放单条流的状态，不影响同一引擎上的其他会话。
void UadkAccel::free_session(handle_t h_comp_sess)
{
  // 空句柄跳过库释放调用。
  if (h_comp_sess) {
    wd_comp_free_sess(h_comp_sess);
    // 这里清零的是按值传入的局部副本。
    h_comp_sess = 0;
  }
}

// 为一条输入流建立解压会话。
handle_t UadkAccel::create_decomp_session()
{
  struct wd_comp_sess_setup de_setup;
  struct sched_params ss_de_param = {0};

  // 使用 zlib 解压方向，窗口设为 32 KiB。
  de_setup.op_type = WD_DIR_DECOMPRESS;
  de_setup.alg_type = WD_ZLIB;
  de_setup.comp_lv = WD_COMP_L1;
  de_setup.win_sz = WD_COMP_WS_32K;

  // 指定解压区间和设备节点，避免使用压缩方向的上下文。
  ss_de_param.type = de_setup.op_type;
  ss_de_param.numa_id = engine.numa_id;
  de_setup.sched_param = &ss_de_param;
  // 直接返回库分配结果，外层按此句柄继续调用。
  handle_t h_decomp_sess = wd_comp_alloc_sess(&de_setup);
  return h_decomp_sess;
}

// 同步提交一段输入，把库回填的长度转换为外层循环的推进量。
int UadkAccel::uadk_do_compress(handle_t h_sess, const unsigned char* in, unsigned int &inlen,
		                           unsigned char *out, unsigned int &outlen, bool last_packet)
{
  struct wd_comp_req req;

  // 请求使用压缩方向，源长度是本轮允许读取的字节数。
  req.op_type = WD_DIR_COMPRESS;
  req.src = const_cast<unsigned char*>(in);
  req.src_len = inlen;
  // 目标长度先表示可写容量，调用后表示实际输出字节数。
  req.dst = out;
  req.dst_len = outlen;
  // 使用连续内存且不设异步回调，返回后即可读取结果。
  req.data_fmt = WD_FLAT_BUF;
  req.cb = nullptr;
  // 只有最后一段的最后一批输入才请求结束流。
  req.last = last_packet;
  // 在同一会话上继续前一批的压缩状态。
  int ret = wd_do_comp_strm(h_sess, &req);
  // 库调用成功后还要区分输入是否用尽。
  if (ret == 0) {
    // 只消费了前缀时回填两个实际长度，提示外层保留后缀继续。
    if (inlen > req.src_len) {
      inlen = req.src_len;
      outlen = req.dst_len;
      return NEED_MORE_OUT_BUFFER;
    } else {
      // 全部消费时原输入长度已准确，只需更新输出字节数。
      outlen = req.dst_len;
      return ret;
    }
  }

  // 调用出错时不按请求结构中的长度推进输入。
  return ret;
}

// 按输入段连续压缩，跨段保留会话和首字节标记状态。
int UadkAccel::compress(const bufferlist &in, bufferlist &out)
{
  // 整张表只申请一次会话，正常结束和负值返回都要释放。
  handle_t h_comp_sess = create_comp_session();
  // 首个输出区为变体标记预留一字节。
  unsigned int begin = 1;
  unsigned int out_len = 0;
  // 外层按内存段遍历，内层负责消耗该段的全部字节。
  for (ceph::bufferlist::buffers_t::const_iterator i = in.buffers().begin(); i != in.buffers().end();) {
    const unsigned char* c_in = (unsigned char*) (*i).c_str();
    // len 跟踪段内剩余量，in_len 还会被限制为单次请求大小。
    unsigned int len = (*i).length();
    unsigned int in_len = len;
    int ret = 0;
    // 提前推进迭代器以判断手中的这一段是否为末段。
    ++i;

    bool last_ptr = (i == in.buffers().end());

    do {
      // 按剩余字节数的两倍估算输出空间，小段至少给 32 KiB。
      if (len * 2 < UADK_MIN_BUFFER) {
        out_len = UADK_MIN_BUFFER;
      } else {
        // 较大输入也只分配至多 8 MiB，余下部分留给后续轮次。
        out_len = std::min<size_t>(UADK_MAX_BUFFER, len * 2);
      }
      // 分配页对齐缓冲区，首次将库的写入起点移到标记之后。
      bufferptr ptr = buffer::create_small_page_aligned(out_len);
      unsigned char* c_out = (unsigned char*)ptr.c_str() + begin;
      // 限制本轮交给库的输入量，超出的字节保留在 len 中。
      in_len = std::min<size_t>(UADK_MAX_BUFFER, in_len);
      // 只有首轮写标记并从可用容量中扣除它。
      if (begin) {
        // put a compressor variation mark in front of compressed stream, not used at the moment
        ptr.c_str()[0] = 0;
	out_len -= begin;
      }

      // 必须同时处于末段且本批覆盖所有剩余字节才能结束流。
      bool last_packet = last_ptr && (in_len == len);
      // 清零可写区，不覆盖前面预留的标记。
      memset(c_out, 0, out_len);
      // 调用后按回填的实际消耗和产出字节数推进。
      ret = uadk_do_compress(h_comp_sess, c_in, in_len, c_out, out_len, last_packet);
      // 负值中止整条流，已追加到 out 的前缀不会撤销。
      if (ret < 0) {
        derr << __func__ << ": UADK deflation failed."
	     << "(" << ret << ")" << dendl;
	// 先释放会话再将库错误原样交还上层。
	free_session(h_comp_sess);
	return ret;
      }

      // 跳过已经消费的前缀，把剩余字节数作为下一轮输入预算。
      c_in += in_len;
      in_len = len - in_len;
      len = in_len;

      // 首次追加包含标记，以后只追加库实际写出的部分。
      out.append(ptr, 0, out_len + begin);
      begin = 0;
    // 输出不足或因单次输入上限仍有余量时继续本段。
    } while (ret == NEED_MORE_OUT_BUFFER || len > 0);
  }

  // 所有段处理完后释放会话，输出缓冲由 out 持有。
  free_session(h_comp_sess);
  return 0;
}

// 同步解压一批数据，分别报告输入剩余和流未结束两种续调条件。
int UadkAccel::uadk_do_decompress(handle_t h_sess, const unsigned char *in, unsigned int &inlen,
		                             unsigned char *out, unsigned int &outlen)
{
  struct wd_comp_req req;

  // 解压请求使用连续缓冲区，在当前调用中取得结果。
  req.op_type = WD_DIR_DECOMPRESS;
  req.data_fmt = WD_FLAT_BUF;
  req.cb = nullptr;

  // 输入长度限定可读字节数，输出长度限定可写容量。
  req.src = const_cast<unsigned char*>(in);
  req.src_len = inlen;
  req.dst = out;
  req.dst_len = outlen;

  // 同一会话保留跨缓冲区的解码状态。
  int ret = wd_do_comp_strm(h_sess, &req);

  // 调用成功也不一定到达压缩流末尾。
  if (ret == 0) {
    // 输入只用掉一部分时优先报告需要更多输出空间。
    if (inlen > req.src_len) {
      inlen = req.src_len;
      outlen = req.dst_len;
      return NEED_MORE_OUT_BUFFER;
    // 输入已用完但尚未见流尾，外层需结合后续段决定是否再调。
    } else if (req.status != WD_STREAM_END) {
      inlen = req.src_len;
      outlen = req.dst_len;
      return PROCESS_NOT_FINISH;
    } else {
      // 到达流尾且输入全部消费时只需回填输出长度。
      outlen = req.dst_len;
      return ret;
    }
  }

  // 透传库错误，外层负责释放会话。
  return ret;
}

// 根据本轮产出与消耗的整数比估计下轮输出容量的左移位数。
unsigned int cal_approx_ratio(unsigned int n, unsigned m)
{
  unsigned int x = 0;
  // 分母为实际消费字节数，此处要求本轮有输入进展。
  m /= n;
  // 逐位右移直到商为零，累计其二进制位数。
  while (m != 0) {
    m >>= 1;
    ++x;
  }
  // 在位数上再加一作为余量，商为零时也返回一。
  return x + 1;
}

// 按载荷长度限制迭代器读取范围，在连续段之间延续解码状态。
int UadkAccel::decompress(bufferlist::const_iterator &p, size_t compressed_len, bufferlist &dst)
{
  // 各轮共用一个解压会话，避免在分段处重置流。
  handle_t h_decomp_sess = create_decomp_session();
  // 只在首个连续段剥去变体标记。
  unsigned int begin = 1;
  unsigned int out_len = 0;
  // 初次按输入的四倍估算，随后根据实际产出修正移位数。
  unsigned int probe_ratio = 2;
  bufferptr ptr;
  // 取可读字节数和声明长度的较小值，避免读入尾部填充。
  size_t remaining = std::min<size_t>(p.get_remaining(), compressed_len);

  // 外层只跟踪尚未从迭代器领取的字节。
  while (remaining) {
    const char *c_in;
    // 取出当前连续段时迭代器已前移，段内未消费部分由内层管理。
    unsigned int len = p.get_ptr_and_advance(remaining, &c_in) - begin;
    unsigned int in_len = len;
    // 首段把输入指针移过标记，后续段从首字节开始。
    unsigned char *in = (unsigned char *)c_in + begin;
    int ret = 0;

    // 从总预算扣除整段和其中的标记，下一段不再跳过字节。
    remaining -= (in_len + begin);
    begin = 0;

    do {
      // 按段内剩余量和估算倍率分配，最少保留 32 KiB。
      if ((len << probe_ratio) < UADK_MIN_BUFFER) {
        out_len = UADK_MIN_BUFFER;
      } else {
        // 大块解压分轮进行，每轮输出容量最多 8 MiB。
        out_len = std::min<size_t>(UADK_MAX_BUFFER, (len << probe_ratio));
      }
      // 为本轮结果分配独立的页对齐缓冲区。
      ptr = buffer::create_small_page_aligned(out_len);
      unsigned char* out = (unsigned char*)ptr.c_str();
      // 单次交给设备的输入也限制在 8 MiB 以内。
      in_len = std::min<size_t>(UADK_MAX_BUFFER, in_len);
      // 清零目标区后同步解码，由调用回填实际消耗量和产出量。
      memset(out, 0, out_len);
      ret = uadk_do_decompress(h_decomp_sess, in, in_len, out, out_len);
      // 负值终止解压，迭代器和此前已追加的输出均不回退。
      if (ret < 0) {
        derr << __func__ << ": UADK inflation failed.(ret=" << ret << ")" << dendl;
	// 释放流会话后把错误交还调用方。
	free_session(h_decomp_sess);
	return ret;
      }

     // 用本轮实际长度更新下一轮估值，这里没有单独跳过零消耗的情况。
     probe_ratio = cal_approx_ratio(in_len, out_len);
     // 只跳过库已消费的前缀，将段内余量留待续调。
     in += in_len;
     in_len = len - in_len;
     len = in_len;
     // 目标表仅接收本轮产生的有效字节。
     dst.append(ptr, 0, out_len);
    // 段内有余量或输出不足就续调，流未结束且还有后续段时可转到外层取数。
    } while (ret == NEED_MORE_OUT_BUFFER || (ret == PROCESS_NOT_FINISH && remaining ==0) || len > 0);
  }

  // 输入循环结束后释放解压会话。
  free_session(h_decomp_sess);
  return 0;
}

// 按共享使用计数拆除引擎，此路径没有与初始化慢路径共用互斥锁。
void UadkAccel::destroy()
{
  // 引擎未就绪时没有可拆除的设备上下文。
  if (!init_called) {
    return;
  }

  // 减计数后仍有使用者就保留整套共享资源。
  if (--uadk_compressor_thread_num != 0) {
    dout(10) << __func__ << ": " << uadk_compressor_thread_num << " threads need uadk zip" << dendl;
    return;
  }

  // 最后一个使用者先终止库对上下文的使用。
  wd_comp_uninit();

  // 逐个归还两个方向的设备句柄。
  for (unsigned int i = 0; i < engine.ctx_cfg.ctx_num; i++) {
    wd_release_ctx(engine.ctx_cfg.ctxs[i].ctx);
  }
  // 释放句柄数组及调度器，清空调度器指针。
  delete[] engine.ctx_cfg.ctxs;
  wd_sched_rr_release(engine.sched);
  engine.sched = nullptr;
  // 清理完成后撤销就绪标志，后续初始化需重建设备资源。
  init_called = false;
}
