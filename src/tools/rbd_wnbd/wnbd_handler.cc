/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd

#include "wnbd_handler.h"

#define _NTSCSI_USER_MODE_
#include <rpc.h>
#include <ddk/scsi.h>

#include <boost/thread/tss.hpp>

#include "common/debug.h"
#include "common/errno.h"
#include "common/safe_io.h"
#include "common/SubProcess.h"
#include "common/Formatter.h"

#include "global/global_context.h"

// 磁盘创建成功后，析构按停止调度、等待应答、关闭磁盘的顺序收尾。
WnbdHandler::~WnbdHandler()
{
  // 只有已标记启动且有磁盘句柄才进入整个释放分支。
  if (started && wnbd_disk) {
    dout(10) << __func__ << ": terminating" << dendl;

    // 映射可能已经调用过关闭，内部终止标志避免重复请求移除。
    shutdown();
    // 等待应答池中的任务退出，它们发送时仍要使用磁盘句柄。
    reply_tpool->join();

    // 应答线程退出后才关闭 WNBD 磁盘。
    WnbdClose(wnbd_disk);

    started = false;

    // 线程池在构造阶段分配，但释放也受上面的启动条件限制。
    delete reply_tpool;
    delete admin_hook;
  }
}

// 等待驱动请求调度器退出，将原始等待结果传给映射。
int WnbdHandler::wait()
{
  int err = 0;
  // 未创建磁盘时跳过等待，保留默认成功值。
  if (started && wnbd_disk) {
    dout(10) << "waiting for WNBD mapping: " << instance_name << dendl;

    // 此处等待调度器，析构时还要另行等待应答线程池。
    err = WnbdWaitDispatcher(wnbd_disk);
    // 等待失败保留驱动错误码，服务仍会尝试清理。
    if (err) {
      derr << __func__ << ": failed waiting for dispatcher to stop: "
           << instance_name
           << ". Error: " << err << dendl;
    } else {
      dout(10) << "WNBD mapping disconnected: " << instance_name << dendl;
    }
  }

  return err;
}

WnbdAdminHook::WnbdAdminHook(WnbdHandler *handler, AdminSocket* admin_socket)
  : m_handler(handler)
  , m_admin_socket(admin_socket)
{
  if (m_admin_socket) {
    m_admin_socket->register_command(
      std::string("wnbd stats ") + m_handler->instance_name,
      this, "get WNBD stats");
  } else {
    dout(0) << "no admin socket provided, skipped registering wnbd hooks"
            << dendl;
  }
}

int WnbdAdminHook::call (
  std::string_view command, const cmdmap_t& cmdmap,
  const bufferlist&,
  Formatter *f,
  std::ostream& errss,
  bufferlist& out)
{
  if (command == "wnbd stats " + m_handler->instance_name) {
    return m_handler->dump_stats(f);
  }
  return -ENOSYS;
}

int WnbdHandler::dump_stats(Formatter *f)
{
  if (!f) {
    return -EINVAL;
  }

  WNBD_USR_STATS stats = { 0 };
  DWORD err = WnbdGetUserspaceStats(wnbd_disk, &stats);
  if (err) {
    derr << "Failed to retrieve WNBD userspace stats. Error: " << err << dendl;
    return -EINVAL;
  }

  f->open_object_section("stats");
  f->dump_int("TotalReceivedRequests", stats.TotalReceivedRequests);
  f->dump_int("TotalSubmittedRequests", stats.TotalSubmittedRequests);
  f->dump_int("TotalReceivedReplies", stats.TotalReceivedReplies);
  f->dump_int("UnsubmittedRequests", stats.UnsubmittedRequests);
  f->dump_int("PendingSubmittedRequests", stats.PendingSubmittedRequests);
  f->dump_int("PendingReplies", stats.PendingReplies);
  f->dump_int("ReadErrors", stats.ReadErrors);
  f->dump_int("WriteErrors", stats.WriteErrors);
  f->dump_int("FlushErrors", stats.FlushErrors);
  f->dump_int("UnmapErrors", stats.UnmapErrors);
  f->dump_int("InvalidRequests", stats.InvalidRequests);
  f->dump_int("TotalRWRequests", stats.TotalRWRequests);
  f->dump_int("TotalReadBlocks", stats.TotalReadBlocks);
  f->dump_int("TotalWrittenBlocks", stats.TotalWrittenBlocks);

  f->close_section();
  return 0;
}

// 请求驱动移除磁盘并等调度器停止。
void WnbdHandler::shutdown()
{
  // 同一处理器的关闭入口共用此锁，等待期间其他关闭调用不能重复移除。
  std::unique_lock l{shutdown_lock};
  // 已走完关闭流程或没有磁盘句柄时直接跳过。
  if (!terminated && wnbd_disk) {
    // We're requesting the disk to be removed but continue serving IO
    // requests until the driver sends us the "Disconnect" event.
    // TODO: expose PWNBD_REMOVE_OPTIONS, we're using the defaults ATM.
    // 用默认参数请求移除，驱动通知断开前仍可能有请求到达。
    WnbdRemove(wnbd_disk, NULL);
    // 等待调度器返回，这里不向上层传播移除或等待的错误码。
    wait();
    // 标志表示已经执行关闭流程，不能据此判断驱动操作成功。
    terminated = true;
  }
}

// 把一次镜像请求的汇总结果转成驱动状态，再交给独立线程应答。
void WnbdHandler::aio_callback(librbd::completion_t cb, void *arg)
{
  // 从回调句柄取回提交时创建的完成对象。
  librbd::RBD::AioCompletion *aio_completion =
    reinterpret_cast<librbd::RBD::AioCompletion*>(cb);

  // 用户参数指向本次请求上下文，保留驱动句柄和原始字节范围。
  WnbdHandler::IOContext* ctx = static_cast<WnbdHandler::IOContext*>(arg);
  // 读取镜像级完成值，成功读返回字节数，负数表示错误。
  int ret = aio_completion->get_return_value();

  dout(20) << __func__ << ": " << *ctx << dendl;

  // 这里按错误码统一屏蔽 EINVAL，没有核实是否真的发生过缩容。
  if (ret == -EINVAL) {
    // if shrinking an image, a pagecache writeback might reference
    // extents outside of the range of the new image extents
    dout(0) << __func__ << ": masking IO out-of-bounds error" << *ctx << dendl;
    // 丢弃已有数据并当作零字节成功，读请求会在下面补齐整段。
    ctx->data.clear();
    ret = 0;
  }

  // 其余负值都走错误应答，不进入短读补零分支。
  if (ret < 0) {
    // 上下文保留正的错误号，驱动接收的是下方构造的 SCSI 状态。
    ctx->err_code = -ret;
    // TODO: check the actual error.
    // 各类剩余错误统一报告为介质错误和不可恢复错误。
    ctx->set_sense(SCSI_SENSE_MEDIUM_ERROR,
                   SCSI_ADSENSE_UNRECOVERED_ERROR);
  // 只有读操作按返回字节数检查短读，写入成功的零值无需补齐。
  } else if ((ctx->req_type == WnbdReqTypeRead) &&
              ret < static_cast<int>(ctx->req_size)) {
    // 以驱动请求长度减去实际读取量计算尾部缺口。
    int pad_byte_count = static_cast<int> (ctx->req_size) - ret;
    // 在有效数据后追加零字节，使返回长度与请求一致。
    ctx->data.append_zero(pad_byte_count);
    dout(20) << __func__ << ": " << *ctx << ": Pad byte count: "
             << pad_byte_count << dendl;
    ctx->err_code = 0;
  } else {
    // 完整读取和其他成功操作都清零本地错误号。
    ctx->err_code = 0;
  }

  // 按值捕获上下文指针，应答任务可独立于本次回调继续运行。
  boost::asio::post(
    *ctx->handler->reply_tpool,
    [&, ctx]()
    {
      // 由应答线程接管上下文并等待本次驱动发送结束。
      ctx->handler->send_io_response(ctx);
    });

  // 投递后释放 librbd 完成对象，应答所需状态已保存在上下文中。
  aio_completion->release();
}

// 在应答线程上向 WNBD 回送同一请求的状态和数据。
void WnbdHandler::send_io_response(WnbdHandler::IOContext *ctx) {
  // 接管裸指针，正常返回和提前退出都会销毁本次上下文。
  std::unique_ptr<WnbdHandler::IOContext> pctx{ctx};
  // 检查实际携带的数据长度是否超过驱动单次传输上限。
  ceph_assert(WNBD_DEFAULT_MAX_TRANSFER_LENGTH >= pctx->data.length());

  WNBD_IO_RESPONSE wnbd_rsp = {0};
  // 用原句柄和操作类型匹配在途请求，复制回调准备的状态。
  wnbd_rsp.RequestHandle = pctx->req_handle;
  wnbd_rsp.RequestType = pctx->req_type;
  wnbd_rsp.Status = pctx->wnbd_status;
  int err = 0;

  // Use TLS to store an overlapped structure so that we avoid
  // recreating one each time we send a reply.
  // 每个应答线程独享一个重叠操作结构，避免不同线程共用完成事件。
  static boost::thread_specific_ptr<OVERLAPPED> overlapped_tls(
    // Cleanup routine
    [](LPOVERLAPPED p_overlapped)
    {
      // 线程局部对象清理时先关闭事件，再释放结构。
      if (p_overlapped->hEvent) {
        CloseHandle(p_overlapped->hEvent);
      }
      delete p_overlapped;
    });

  // 首次发送才为当前线程分配结构和事件。
  LPOVERLAPPED overlapped = overlapped_tls.get();
  if (!overlapped)
  {
    overlapped = new OVERLAPPED{0};
    // 创建初始有信号的手动复位事件，发送前统一复位。
    HANDLE overlapped_evt = CreateEventA(0, TRUE, TRUE, NULL);
    // 创建失败直接放弃本次发送，此时结构尚未交给线程局部指针。
    if (!overlapped_evt) {
      err = GetLastError();
      derr << "Could not create event. Error: " << err << dendl;
      return;
    }

    // 绑定事件后才交由线程局部清理器管理。
    overlapped->hEvent = overlapped_evt;
    overlapped_tls.reset(overlapped);
  }

  // 清掉上次完成信号，复位失败时不提交这次应答。
  if (!ResetEvent(overlapped->hEvent)) {
    err = GetLastError();
    derr << "Could not reset event. Error: " << err << dendl;
    return;
  }

  // 提交状态、数据地址和实际长度，等待期间上下文必须保持有效。
  err = WnbdSendResponseEx(
    pctx->handler->wnbd_disk,
    &wnbd_rsp,
    pctx->data.c_str(),
    pctx->data.length(),
    overlapped);
  // 只有异步挂起才进入等待分支，其他返回值在这里不重试。
  if (err == ERROR_IO_PENDING) {
    DWORD returned_bytes = 0;
    err = 0;
    // We've got ERROR_IO_PENDING, which means that the operation is in
    // progress. We'll use GetOverlappedResult to wait for it to complete
    // and then retrieve the result.
    // 最后一个参数要求阻塞等待，返回后本线程才能复用事件和结构。
    if (!GetOverlappedResult(pctx->handler->wnbd_disk, overlapped,
                             &returned_bytes, TRUE)) {
      // 等待失败只记录系统错误，本次上下文仍随函数退出释放。
      err = GetLastError();
      derr << "Could not send response. Request id: " << wnbd_rsp.RequestHandle
           << ". Error: " << err << dendl;
    }
  }
}

// 需要附带错误位置等信息时使用扩展的感知数据接口。
void WnbdHandler::IOContext::set_sense(uint8_t sense_key, uint8_t asc, uint64_t info)
{
  // 将附加信息和错误类别一并写入待发送的状态。
  WnbdSetSenseEx(&wnbd_status, sense_key, asc, info);
}

// 通用镜像错误只提供感知键和附加感知码。
void WnbdHandler::IOContext::set_sense(uint8_t sense_key, uint8_t asc)
{
  // 就地更新状态，稍后由应答线程复制到响应头。
  WnbdSetSense(&wnbd_status, sense_key, asc);
}

// 将驱动给出的块范围转换为单次镜像异步读。
void WnbdHandler::Read(
  PWNBD_DISK Disk,
  UINT64 RequestHandle,
  PVOID Buffer,
  UINT64 BlockAddress,
  UINT32 BlockCount,
  BOOLEAN ForceUnitAccess)
{
  WnbdHandler* handler = nullptr;
  // 取回创建磁盘时绑定的处理器以定位镜像和逻辑块大小。
  ceph_assert(!WnbdGetUserContext(Disk, (PVOID*)&handler));

  // 为异步回调保留独立上下文，读结果写入其中的数据链。
  WnbdHandler::IOContext* ctx = new WnbdHandler::IOContext();
  ctx->handler = handler;
  // 保存请求句柄与读类型，回调据此识别短读并匹配应答。
  ctx->req_handle = RequestHandle;
  ctx->req_type = WnbdReqTypeRead;
  // 块数换算为请求字节数，起始块地址换算为镜像字节偏移。
  ctx->req_size = BlockCount * handler->block_size;
  ctx->req_from = BlockAddress * handler->block_size;
  // 提交前确认预期读结果未超过驱动上限。
  ceph_assert(ctx->req_size <= WNBD_DEFAULT_MAX_TRANSFER_LENGTH);

  int op_flags = 0;
  // 驱动要求强制单元访问时将 FUA 标志传给 librbd。
  if (ForceUnitAccess) {
    op_flags |= LIBRADOS_OP_FLAG_FADVISE_FUA;
  }

  dout(20) << *ctx << ": start" << dendl;

  // 把上下文作为完成参数，整个镜像读只对应一次上层回调。
  librbd::RBD::AioCompletion *c = new librbd::RBD::AioCompletion(ctx, aio_callback);
  // 由 librbd 分解对象范围并汇总到数据链，不直接填入入口的 Buffer。
  handler->image.aio_read2(ctx->req_from, ctx->req_size, ctx->data, c, op_flags);

  dout(20) << *ctx << ": submitted" << dendl;
}

// 将驱动提供的写数据保存到请求上下文，再提交镜像写。
void WnbdHandler::Write(
  PWNBD_DISK Disk,
  UINT64 RequestHandle,
  PVOID Buffer,
  UINT64 BlockAddress,
  UINT32 BlockCount,
  BOOLEAN ForceUnitAccess)
{
  WnbdHandler* handler = nullptr;
  // 从磁盘找回所属处理器，避免跨映射使用错误的镜像。
  ceph_assert(!WnbdGetUserContext(Disk, (PVOID*)&handler));

  // 让写入数据和驱动句柄随上下文一起保留到应答阶段。
  WnbdHandler::IOContext* ctx = new WnbdHandler::IOContext();
  ctx->handler = handler;
  // 标记写操作，完成值为零时不会进入短读处理。
  ctx->req_handle = RequestHandle;
  ctx->req_type = WnbdReqTypeWrite;
  // 将逻辑块长度和起点换成镜像接口需要的字节单位。
  ctx->req_size = BlockCount * handler->block_size;
  ctx->req_from = BlockAddress * handler->block_size;

  // 按请求长度复制驱动缓冲区，使异步写不依赖入口指针。
  bufferptr ptr((char*)Buffer, ctx->req_size);
  // 将数据片段挂入提交给镜像的缓冲链。
  ctx->data.push_back(ptr);

  int op_flags = 0;
  // 仅当这次写带有强制单元访问要求时设置 FUA。
  if (ForceUnitAccess) {
    op_flags |= LIBRADOS_OP_FLAG_FADVISE_FUA;
  }

  dout(20) << *ctx << ": start" << dendl;

  // 关联统一完成回调，分段写的汇总由 librbd 完成。
  librbd::RBD::AioCompletion *c = new librbd::RBD::AioCompletion(ctx, aio_callback);
  // 此处未检查同步返回值，正常提交后靠回调应答，提交本身不表示落盘。
  handler->image.aio_write2(ctx->req_from, ctx->req_size, ctx->data, c, op_flags);

  dout(20) << *ctx << ": submitted" << dendl;
}

// 将驱动刷新请求转换为镜像级异步刷新。
void WnbdHandler::Flush(
  PWNBD_DISK Disk,
  UINT64 RequestHandle,
  UINT64 BlockAddress,
  UINT32 BlockCount)
{
  WnbdHandler* handler = nullptr;
  // 从当前磁盘找到要刷新的镜像。
  ceph_assert(!WnbdGetUserContext(Disk, (PVOID*)&handler));

  // 为没有写入载荷的刷新操作保留独立应答上下文。
  WnbdHandler::IOContext* ctx = new WnbdHandler::IOContext();
  ctx->handler = handler;
  // 保存驱动句柄和刷新类型供回送状态。
  ctx->req_handle = RequestHandle;
  ctx->req_type = WnbdReqTypeFlush;
  // 字节范围只记录在上下文中，下面的刷新接口没有范围参数。
  ctx->req_size = BlockCount * handler->block_size;
  ctx->req_from = BlockAddress * handler->block_size;

  dout(20) << *ctx << ": start" << dendl;

  // 复用异步完成路径，刷新出错也由回调转换状态。
  librbd::RBD::AioCompletion *c = new librbd::RBD::AioCompletion(ctx, aio_callback);
  // 对整个镜像提交刷新，等待完成回调再向驱动应答。
  handler->image.aio_flush(c);

  dout(20) << *ctx << ": submitted" << dendl;
}

// 将 SCSI 的块释放请求转换成镜像范围丢弃，磁盘映射仍保留。
void WnbdHandler::Unmap(
  PWNBD_DISK Disk,
  UINT64 RequestHandle,
  PWNBD_UNMAP_DESCRIPTOR Descriptors,
  UINT32 Count)
{
  WnbdHandler* handler = nullptr;
  // 从驱动上下文取得当前映射及块大小。
  ceph_assert(!WnbdGetUserContext(Disk, (PVOID*)&handler));
  // 创建磁盘时限定每次一个描述符，这里检查该前提。
  ceph_assert(1 == Count);

  // 丢弃不携带写数据，仍需跟踪原请求直到应答。
  WnbdHandler::IOContext* ctx = new WnbdHandler::IOContext();
  ctx->handler = handler;
  // 保存驱动请求标识，按块释放类型回送结果。
  ctx->req_handle = RequestHandle;
  ctx->req_type = WnbdReqTypeUnmap;
  // 从唯一描述符提取块数与地址并换算为字节范围。
  ctx->req_size = Descriptors[0].BlockCount * handler->block_size;
  ctx->req_from = Descriptors[0].BlockAddress * handler->block_size;

  dout(20) << *ctx << ": start" << dendl;

  // 由统一回调接收丢弃结果并安排应答。
  librbd::RBD::AioCompletion *c = new librbd::RBD::AioCompletion(ctx, aio_callback);
  // 向 librbd 提交指定范围，实际丢弃粒度由镜像层处理。
  handler->image.aio_discard(ctx->req_from, ctx->req_size, c);

  dout(20) << *ctx << ": submitted" << dendl;
}

void WnbdHandler::LogMessage(
  WnbdLogLevel LogLevel,
  const char* Message,
  const char* FileName,
  UINT32 Line,
  const char* FunctionName)
{
  // We're already passing the log level to WNBD, so we'll use the highest
  // log level here.
  dout(0) << "libwnbd.dll!" << FunctionName << " "
          << WnbdLogLevelToStr(LogLevel) << " " << Message << dendl;
}

// 将镜像容量通知同步到 Windows 磁盘。
int WnbdHandler::resize(uint64_t new_size)
{
  int err = 0;
  
  // 字节数整除逻辑块大小，只向驱动报告完整块。
  uint64_t new_block_count = new_size / block_size;

  dout(5) << "Resizing disk. Block size: " << block_size
          << ". New block count: " << new_block_count
          << ". Old block count: "
          << wnbd_disk->Properties.BlockCount << "." << dendl;
  // 使用新块数更新已创建的磁盘，初始块数字段不在这里改写。
  err = WnbdSetDiskSize(wnbd_disk, new_block_count);
  // 失败传回监听回调，使其保留原有容量基准。
  if (err) {
    derr << "WNBD: Setting disk size failed with error: "
         << win32_strerror(err) << dendl;
    return -EINVAL;
  }

  dout(5) << "Successfully resized disk to: " << new_block_count << " blocks"
          << dendl;
  return 0;
}

// 声明单盘能力，创建驱动实例后启动请求调度。
int WnbdHandler::start()
{
  int err = 0;
  WNBD_PROPERTIES wnbd_props = {0};

  // 将映射设备标识写入驱动固定长度的实例名字段。
  instance_name.copy(wnbd_props.InstanceName, sizeof(wnbd_props.InstanceName));
  // 确认所有者标记能放入字段，枚举时据此过滤其他应用的设备。
  ceph_assert(strlen(RBD_WNBD_OWNER_NAME) < WNBD_MAX_OWNER_LENGTH);
  strncpy(wnbd_props.Owner, RBD_WNBD_OWNER_NAME, WNBD_MAX_OWNER_LENGTH);

  // 用总块数和每块字节数共同描述磁盘容量。
  wnbd_props.BlockCount = block_count;
  wnbd_props.BlockSize = block_size;
  // 将单次丢弃限制为一个范围，与 Unmap 的断言对应。
  wnbd_props.MaxUnmapDescCount = 1;

  // 只读属性来自快照选择或显式只读参数。
  wnbd_props.Flags.ReadOnly = readonly;
  // 向驱动声明支持块释放。
  wnbd_props.Flags.UnmapSupported = 1;
  // 仅在映射传入的缓存开关开启时通告 FUA 和刷新能力。
  if (rbd_cache_enabled) {
    wnbd_props.Flags.FUASupported = 1;
    wnbd_props.Flags.FlushSupported = 1;
  }

  // 注册四个请求入口并绑定自身，后续回调通过磁盘找回处理器。
  err = WnbdCreate(&wnbd_props, (const PWNBD_INTERFACE) &RbdWnbdInterface,
                   this, &wnbd_disk);
  // 创建失败直接返回，尚未设置启动标志。
  if (err)
    goto exit;

  // 此标志在磁盘创建后即置位，即使调度启动失败也会进入析构清理。
  started = true;

  // 用请求线程数启动调度，应答线程池已在构造时单独创建。
  err = WnbdStartDispatcher(wnbd_disk, io_req_workers);
  // 保留启动错误供映射层转换，已创建的磁盘留待关闭路径回收。
  if (err) {
      derr << "Could not start WNBD dispatcher. Error: " << err << dendl;
  }

exit:
  return err;
}

std::ostream &operator<<(std::ostream &os, const WnbdHandler::IOContext &ctx) {

  os << "[" << std::hex << ctx.req_handle;

  switch (ctx.req_type)
  {
  case WnbdReqTypeRead:
    os << " READ ";
    break;
  case WnbdReqTypeWrite:
    os << " WRITE ";
    break;
  case WnbdReqTypeFlush:
    os << " FLUSH ";
    break;
  case WnbdReqTypeUnmap:
    os << " TRIM ";
    break;
  default:
    os << " UNKNOWN(" << ctx.req_type << ") ";
    break;
  }

  os << ctx.req_from << "~" << ctx.req_size << " "
     << std::dec << ntohl(ctx.err_code) << "]";

  return os;
}
