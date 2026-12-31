// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/api/Io.h"
#include "include/intarith.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Cond.h"
#include "common/EventTrace.h"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/Types.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::api::Io " << __func__ << ": "

namespace librbd {
namespace api {

namespace {

// 在创建分派请求前检查数据池，失败也要交付完成通知。
template <typename I>
bool is_valid_io(I& image_ctx, io::AioCompletion* aio_comp) {
  auto cct = image_ctx.cct;

  // 元数据池可用并不意味着镜像引用的数据池仍存在。
  if (!image_ctx.data_ctx.is_valid()) {
    lderr(cct) << "missing data pool" << dendl;

    // 用设备缺失错误结束请求，调用者据此停止发送。
    aio_comp->fail(-ENODEV);
    return false;
  }

  return true;
}

} // anonymous namespace

// 同步读直接采用异步读汇总出的字节数或错误码。
template <typename I>
ssize_t Io<I>::read(
    I &image_ctx, uint64_t off, uint64_t len, io::ReadResult &&read_result,
    int op_flags) {
  auto cct = image_ctx.cct;

  ldout(cct, 20) << "ictx=" << &image_ctx << ", off=" << off << ", "
                 << "len = " << len << dendl;

  // 条件对象留在栈上，直到完成回调交回结果。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 移交结果描述并关闭原生事件通知，范围由镜像分派器裁剪。
  aio_read(image_ctx, aio_comp, off, len, std::move(read_result), op_flags,
           false);
  // 等待各分段读完并组装到目标缓冲区。
  return ctx.wait();
}

// 同步写先确定可返回的覆盖长度，再走异步写路径。
template <typename I>
ssize_t Io<I>::write(
    I &image_ctx, uint64_t off, uint64_t len, bufferlist &&bl, int op_flags) {
  auto cct = image_ctx.cct;
  ldout(cct, 20) << "ictx=" << &image_ctx << ", off=" << off << ", "
                 << "len = " << len << dendl;

  // 共享锁让快照存在性和数据区大小来自同一份镜像状态。
  image_ctx.image_lock.lock_shared();
  // 非空请求起点必须在数据区内，越过末尾的部分从长度中扣除。
  int r = clip_io(util::get_image_ctx(&image_ctx), off, &len,
                  io::ImageArea::DATA);
  // 在提交和等待前释放锁，允许调整大小等路径更新镜像。
  image_ctx.image_lock.unlock_shared();
  // 快照消失或范围非法时还没有提交任何写。
  if (r < 0) {
    lderr(cct) << "invalid IO request: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 用条件回调接收整笔写的状态。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 将缓冲区交给异步路径，同步调用无需事件套接字通知。
  aio_write(image_ctx, aio_comp, off, len, std::move(bl), op_flags, false);

  // 等到写完成才允许栈上的条件对象销毁。
  r = ctx.wait();
  // 子请求出错时优先返回错误，不能用长度掩盖失败。
  if (r < 0) {
    return r;
  }
  // 成功按入口裁剪的长度计数，缓存策略决定何时向下回写。
  return len;
}

// 同步丢弃以逻辑请求长度报告成功。
template <typename I>
ssize_t Io<I>::discard(
    I &image_ctx, uint64_t off, uint64_t len,
    uint32_t discard_granularity_bytes) {
  auto cct = image_ctx.cct;
  ldout(cct, 20) << "ictx=" << &image_ctx << ", off=" << off << ", "
                 << "len = " << len << dendl;

  // 共享读取当前快照和数据区边界，避免与镜像缩放交错读取。
  image_ctx.image_lock.lock_shared();
  // 先裁到镜像末尾，对象内的粒度限制留给下层。
  int r = clip_io(util::get_image_ctx(&image_ctx), off, &len,
                  io::ImageArea::DATA);
  // 离开范围检查后不持锁等待丢弃。
  image_ctx.image_lock.unlock_shared();
  // 起点越界等错误直接返回，尚未触及对象。
  if (r < 0) {
    lderr(cct) << "invalid IO request: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 将丢弃完成状态传给同步等待者。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 保留调用者指定的字节粒度，关闭原生事件通知。
  aio_discard(image_ctx, aio_comp, off, len, discard_granularity_bytes, false);

  // 等待分派层处理完所有保留的对象区间。
  r = ctx.wait();
  // 丢弃失败仍返回下层错误。
  if (r < 0) {
    return r;
  }
  // 即使下层按粒度跳过部分区间，这里也返回裁剪后的逻辑长度。
  return len;
}

// 同步重复写区分模式大小与总写入长度。
template <typename I>
ssize_t Io<I>::write_same(
    I &image_ctx, uint64_t off, uint64_t len, bufferlist &&bl, int op_flags) {
  auto cct = image_ctx.cct;
  ldout(cct, 20) << "ictx=" << &image_ctx << ", off=" << off << ", "
                 << "len = " << len << ", data_len " << bl.length() << dendl;

  // 在共享锁内按当前快照的数据区大小核定范围。
  image_ctx.image_lock.lock_shared();
  // 只缩短覆盖范围，保留用于重复的原模式。
  int r = clip_io(util::get_image_ctx(&image_ctx), off, &len,
                  io::ImageArea::DATA);
  // 释放镜像锁后才进入异步分派。
  image_ctx.image_lock.unlock_shared();
  // 范围检查失败时不消费模式缓冲区。
  if (r < 0) {
    lderr(cct) << "invalid IO request: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 为整笔重复写建立同步等待点。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 传递模式和操作标志，完成由条件回调接收。
  aio_write_same(image_ctx, aio_comp, off, len, std::move(bl), op_flags, false);

  // 等待所有对象上的模式写汇总。
  r = ctx.wait();
  // 下层失败时不返回成功字节数。
  if (r < 0) {
    return r;
  }
  // 返回覆盖长度，可能大于模式本身。
  return len;
}

// 同步清零对丢弃和显式写零提供相同的长度语义。
template <typename I>
ssize_t Io<I>::write_zeroes(I& image_ctx, uint64_t off, uint64_t len,
                            int zero_flags, int op_flags) {
  auto cct = image_ctx.cct;
  ldout(cct, 20) << "ictx=" << &image_ctx << ", off=" << off << ", "
                 << "len = " << len << dendl;

  // 共享锁保护裁剪时所用的快照和容量。
  image_ctx.image_lock.lock_shared();
  // 在选择清零策略前限定数据区范围。
  int r = clip_io(util::get_image_ctx(&image_ctx), off, &len,
                  io::ImageArea::DATA);
  // 不跨清零子请求的完成等待持有镜像锁。
  image_ctx.image_lock.unlock_shared();
  // 非法范围在分配异步完成对象前返回。
  if (r < 0) {
    lderr(cct) << "invalid IO request: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 多段清零也只需一个对外等待点。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 清零策略标志与普通写标志分别传递。
  aio_write_zeroes(image_ctx, aio_comp, off, len, zero_flags, op_flags, false);

  // 等待选中的丢弃或写入路径完成。
  r = ctx.wait();
  // 任一汇总错误都会取代成功长度。
  if (r < 0) {
    return r;
  }
  // 返回裁剪后的清零字节数。
  return len;
}

// 同步比较写将条件判断与替换作为同一请求下发。
template <typename I>
ssize_t Io<I>::compare_and_write(
    I &image_ctx, uint64_t off, uint64_t len, bufferlist &&cmp_bl,
    bufferlist &&bl, uint64_t *mismatch_off, int op_flags) {
  auto cct = image_ctx.cct;
  ldout(cct, 20) << "compare_and_write ictx=" << &image_ctx << ", off="
                 << off << ", " << "len = " << len << dendl;

  // 共享锁保护边界读取，数据比较由对象层执行。
  image_ctx.image_lock.lock_shared();
  // 按镜像数据区限制本次比较写的长度。
  int r = clip_io(util::get_image_ctx(&image_ctx), off, &len,
                  io::ImageArea::DATA);
  // 先释放镜像锁再等待对象端判断。
  image_ctx.image_lock.unlock_shared();
  // 范围不合法时不发起比较。
  if (r < 0) {
    lderr(cct) << "invalid IO request: " << cpp_strerror(r) << dendl;
    return r;
  }

  // 条件回调将比较写的完成状态交回当前线程。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 两份缓冲区同时移交，失配位置仍写入调用者提供的地址。
  aio_compare_and_write(image_ctx, aio_comp, off, len, std::move(cmp_bl),
                        std::move(bl), mismatch_off, op_flags, false);

  // 等待比较结果及可能的替换写结束。
  r = ctx.wait();
  // 失配等错误直接透传，避免把未写入算成成功。
  if (r < 0) {
    return r;
  }
  // 仅成功替换后报告裁剪长度。
  return len;
}

// 同步刷新将用户刷新请求的结果归一为零或负错误码。
template <typename I>
int Io<I>::flush(I &image_ctx) {
  auto cct = image_ctx.cct;
  ldout(cct, 20) << "ictx=" << &image_ctx << dendl;

  // 用本地条件承接异步刷新结果。
  C_SaferCond ctx;
  auto aio_comp = io::AioCompletion::create(&ctx);
  // 关闭原生通知，仍保留用户刷新来源。
  aio_flush(image_ctx, aio_comp, false);

  // 等待刷新完成，提交返回本身不能解除等待。
  int r = ctx.wait();
  // 刷新失败交由调用方决定如何恢复。
  if (r < 0) {
    return r;
  }

  // 刷新成功没有字节计数。
  return 0;
}

// 从镜像数据区发起异步读，结果描述随请求下传。
template <typename I>
void Io<I>::aio_read(I &image_ctx, io::AioCompletion *aio_comp, uint64_t off,
                     uint64_t len, io::ReadResult &&read_result, int op_flags,
                     bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: read", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 在可能提前失败前绑定镜像和读类型。
  aio_comp->init_time(util::get_image_ctx(&image_ctx), io::AIO_TYPE_READ);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << ", off=" << off << ", "
                 << "len=" << len << ", " << "flags=" << op_flags << dendl;

  // 只有原生异步调用且事件套接字有效时才额外通知轮询者。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // 缺少数据池时校验函数已负责完成，不能再次发送。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 以单个镜像字节区间和当前数据上下文进入分派，保留读结果的接收方式。
  auto req = io::ImageDispatchSpec::create_read(
      image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
      {{off, len}}, io::ImageArea::DATA, std::move(read_result),
      image_ctx.get_data_io_context(), op_flags, 0, trace);
  // 后续由镜像请求按条带映射对象，再由完成对象汇总各段。
  // 对象读可能由已注册的缓存层接手，各段按缓冲区偏移放回原位置。
  req->send();
}

// 异步写将镜像范围和写数据一起交给分派链。
template <typename I>
void Io<I>::aio_write(I &image_ctx, io::AioCompletion *aio_comp, uint64_t off,
                      uint64_t len, bufferlist &&bl, int op_flags,
                      bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: write", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 标记写类型，使提前失败与正常完成使用同一完成对象。
  aio_comp->init_time(util::get_image_ctx(&image_ctx), io::AIO_TYPE_WRITE);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << ", off=" << off << ", "
                 << "len=" << len << ", flags=" << op_flags << dendl;

  // 同步包装调用不向事件套接字投递完成通知。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // 数据池无效时通过已有完成对象报错并停止。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 此处移交整段数据，对象切分和缓存策略由后续层决定。
  // 写快照上下文留到镜像请求发送对象分段时再取，以反映取得独占锁后的状态。
  auto req = io::ImageDispatchSpec::create_write(
      image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
      {{off, len}}, io::ImageArea::DATA, std::move(bl), op_flags, trace);
  // 发送后通过完成回调获知结果，不能据此判断已落盘。
  // 镜像分派器还会检查只读状态和快照选择，拒写时通过完成对象返回只读错误。
  req->send();
}

// 异步丢弃保留调用者对部分对象的粒度要求。
template <typename I>
void Io<I>::aio_discard(I &image_ctx, io::AioCompletion *aio_comp, uint64_t off,
                        uint64_t len, uint32_t discard_granularity_bytes,
                        bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: discard", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 在进入校验前登记丢弃类型。
  aio_comp->init_time(util::get_image_ctx(&image_ctx), io::AIO_TYPE_DISCARD);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << ", off=" << off << ", "
                 << "len=" << len << dendl;

  // 轮询通知需要原生异步模式和可用套接字同时成立。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // 缺失数据池时不再创建对象丢弃请求。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 传入字节粒度，由镜像请求映射后裁剪对象区间。
  auto req = io::ImageDispatchSpec::create_discard(
      image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
      {{off, len}}, io::ImageArea::DATA, discard_granularity_bytes, trace);
  // 提交丢弃，完成状态由分派链返回。
  req->send();
}

// 异步重复写只传一份模式及逻辑覆盖区间。
template <typename I>
void Io<I>::aio_write_same(I &image_ctx, io::AioCompletion *aio_comp,
                           uint64_t off, uint64_t len, bufferlist &&bl,
                           int op_flags, bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: writesame", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 以重复写类型登记这次操作。
  aio_comp->init_time(util::get_image_ctx(&image_ctx), io::AIO_TYPE_WRITESAME);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << ", off=" << off << ", "
                 << "len=" << len << ", data_len = " << bl.length() << ", "
                 << "flags=" << op_flags << dendl;

  // 仅对启用事件套接字的原生异步请求追加通知。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // 数据池校验失败已经触发错误完成。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 移交模式缓冲区，避免在入口按总长度展开。
  auto req = io::ImageDispatchSpec::create_write_same(
      image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
      {{off, len}}, io::ImageArea::DATA, std::move(bl), op_flags, trace);
  // 分派后由下层按各对象对应的缓冲区区间构造写入。
  req->send();
}

// 异步清零按是否要求厚置备选择丢弃或显式写零。
template <typename I>
void Io<I>::aio_write_zeroes(I& image_ctx, io::AioCompletion *aio_comp,
                             uint64_t off, uint64_t len, int zero_flags,
                             int op_flags, bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: write_zeroes", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 默认允许以丢弃实现清零。
  auto io_type = io::AIO_TYPE_DISCARD;
  // 厚置备要求写入零数据，不能仅释放对象。
  if ((zero_flags & RBD_WRITE_ZEROES_FLAG_THICK_PROVISION) != 0) {
    // 消去已识别的标志，便于随后拒绝未知位。
    zero_flags &= ~RBD_WRITE_ZEROES_FLAG_THICK_PROVISION;
    io_type = io::AIO_TYPE_WRITESAME;
  }

  // 暂按所选策略登记类型，小范围写零还会改为普通写。
  aio_comp->init_time(util::get_image_ctx(&image_ctx), io_type);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << ", off=" << off << ", "
                 << "len=" << len << dendl;

  // 先配置事件通知，使非法标志也能沿完成路径返回。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // validate the supported flags
  // 剩余任意标志位都不受支持。
  if (zero_flags != 0U) {
    // 参数错误在数据池检查和请求拆分前完成。
    aio_comp->fail(-EINVAL);
    return;
  }

  // 校验失败后无需再为各段分配完成对象。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 仅厚置备路径需要对齐重复写模式。
  if (io_type == io::AIO_TYPE_WRITESAME) {
    // write-same needs to be aligned to its buffer but librbd has never forced
    // block alignment. Hide that requirement from the user by adding optional
    // writes.
    // 以一个五百一十二字节零块作为重复单位。
    const uint64_t data_length = 512;
    // 起点向上、排他终点向下取整，只让完整块参与重复写。
    uint64_t write_same_offset = p2roundup(off, data_length);
    uint64_t write_same_offset_end = p2align(off + len, data_length);
    uint64_t write_same_length = 0;
    // 两端取整后可能交错，此时中段保持零长。
    if (write_same_offset_end > write_same_offset) {
      write_same_length = write_same_offset_end - write_same_offset;
    }

    // 头段从原起点延伸到下一个对齐边界。
    uint64_t prepend_offset = off;
    uint64_t prepend_length = write_same_offset - off;
    // 尾段紧接中段，只有进入拆分路径时才实际使用这些长度。
    uint64_t append_offset = write_same_offset + write_same_length;
    uint64_t append_length = len - prepend_length - write_same_length;
    ldout(cct, 20) << "prepend_offset=" << prepend_offset << ", "
                   << "prepend_length=" << prepend_length << ", "
                   << "write_same_offset=" << write_same_offset << ", "
                   << "write_same_length=" << write_same_length << ", "
                   << "append_offset=" << append_offset << ", "
                   << "append_length=" << append_length << dendl;
    ceph_assert(prepend_length + write_same_length + append_length == len);

    // 中段不足两个完整块时直接覆盖原范围，避免使用短请求的头尾拆分值。
    if (write_same_length <= data_length) {
      // unaligned or small write-zeroes request -- use single write
      bufferlist bl;
      // 单次普通写需要准备全部请求长度的零。
      bl.append_zero(len);

      // 修正完成类型以匹配实际发送的普通写。
      aio_comp->aio_type = io::AIO_TYPE_WRITE;
      // 沿用外层完成对象，无需额外汇总。
      auto req = io::ImageDispatchSpec::create_write(
          image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
          {{off, len}}, io::ImageArea::DATA, std::move(bl), op_flags, trace);
      // 发送后直接返回，防止继续进入丢弃路径。
      req->send();
      return;
    // 两端对齐且中段足够长时只需一次重复写。
    } else if (prepend_length == 0 && append_length == 0) {
      // fully aligned -- use a single write-same image request
      bufferlist bl;
      // 单块零模式可重复覆盖全部请求。
      bl.append_zero(data_length);

      // 总长度仍为原请求字节数。
      auto req = io::ImageDispatchSpec::create_write_same(
          image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
          {{off, len}}, io::ImageArea::DATA, std::move(bl), op_flags, trace);
      // 单个重复写直接负责对外完成。
      req->send();
      return;
    }

    // to reach this point, we need at least one prepend/append write along with
    // a write-same -- therefore we will need to wrap the provided AioCompletion
    // 先为必有的中段预留一次完成。
    auto request_count = 1;
    // 非空头段独立写入，占用一个完成名额。
    if (prepend_length > 0) {
      ++request_count;
    }
    // 非空尾段也需独立回报结果。
    if (append_length > 0) {
      ++request_count;
    }

    // 拆分路径至少包含中段和一个边界段。
    ceph_assert(request_count > 1);
    // 父操作本身不直接分派，需要在此启动跟踪。
    aio_comp->start_op();
    // 发送前一次登记总数，防止先完成的子请求提前结束父操作。
    // 完成对象保留首个非忽略错误，仍会等其余段交回结果，不撤销已成功的分段。
    aio_comp->set_request_count(request_count);

    // 仅对未对齐的起始部分发普通写。
    if (prepend_length > 0) {
      bufferlist bl;
      // 只填充到第一个完整块的起点。
      bl.append_zero(prepend_length);

      // 子完成通过回调向父操作交回一次结果。
      Context* prepend_ctx = new io::C_AioRequest(aio_comp);
      // 独立完成对象允许头段继续按对象拆分。
      auto prepend_aio_comp = io::AioCompletion::create_and_start(
        prepend_ctx, &image_ctx, io::AIO_TYPE_WRITE);
      // 限制写入范围，避免覆盖中段。
      auto prepend_req = io::ImageDispatchSpec::create_write(
          image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, prepend_aio_comp,
          {{prepend_offset, prepend_length}}, io::ImageArea::DATA,
          std::move(bl), op_flags, trace);
      // 无需等待头段就可以提交互不重叠的其余区间。
      prepend_req->send();
    }

    // 若结束位置未对齐，单独补写末尾字节。
    if (append_length > 0) {
      bufferlist bl;
      // 尾段缓冲区只容纳最后不足一块的零。
      bl.append_zero(append_length);

      // 尾段完成同样归入原始清零请求。
      Context* append_ctx = new io::C_AioRequest(aio_comp);
      // 为尾段内部的对象请求单独计数。
      auto append_aio_comp = io::AioCompletion::create_and_start(
        append_ctx, &image_ctx, io::AIO_TYPE_WRITE);
      // 从中段排他终点开始写到请求末尾。
      auto append_req = io::ImageDispatchSpec::create_write(
          image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, append_aio_comp,
          {{append_offset, append_length}}, io::ImageArea::DATA,
          std::move(bl), op_flags, trace);
      // 尾段可以先于中段完成，父操作仍保留中段名额。
      append_req->send();
    }

    bufferlist bl;
    // 中段只需保留一块可重复的零。
    bl.append_zero(data_length);

    // 将重复写结果接回同一个父完成对象。
    Context* write_same_ctx = new io::C_AioRequest(aio_comp);
    // 子操作按重复写类型启动。
    auto write_same_aio_comp = io::AioCompletion::create_and_start(
      write_same_ctx, &image_ctx, io::AIO_TYPE_WRITESAME);
    // 仅向对齐的中段应用零模式。
    auto req = io::ImageDispatchSpec::create_write_same(
        image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, write_same_aio_comp,
        {{write_same_offset, write_same_length}}, io::ImageArea::DATA,
        std::move(bl), op_flags, trace);
    // 最后提交的段未必最后完成，父计数归零才交付结果。
    req->send();
    return;
  }

  // enable partial discard (zeroing) of objects
  // 零粒度允许清零不足整对象的部分，避免留下旧数据。
  uint32_t discard_granularity_bytes = 0;

  // 非厚置备直接复用丢弃请求，不分配零缓冲区。
  auto req = io::ImageDispatchSpec::create_discard(
      image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
      {{off, len}}, io::ImageArea::DATA, discard_granularity_bytes, trace);
  // 由这一笔丢弃完成原始清零请求。
  req->send();
}

// 异步比较写把比较条件与待写内容绑定在一次分派中。
template <typename I>
void Io<I>::aio_compare_and_write(I &image_ctx, io::AioCompletion *aio_comp,
                                  uint64_t off, uint64_t len,
                                  bufferlist &&cmp_bl,
                                  bufferlist &&bl, uint64_t *mismatch_off,
                                  int op_flags, bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: compare_and_write", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 使用独立的比较写类型跟踪完成。
  aio_comp->init_time(util::get_image_ctx(&image_ctx),
                      io::AIO_TYPE_COMPARE_AND_WRITE);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << ", off=" << off << ", "
                 << "len=" << len << dendl;

  // 只有显式原生异步调用才可能启用事件通知。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // 数据池缺失时校验函数已经报告错误。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 同时移交旧值和新值，保留失配偏移的输出指针。
  auto req = io::ImageDispatchSpec::create_compare_and_write(
      image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
      {{off, len}}, io::ImageArea::DATA, std::move(cmp_bl), std::move(bl),
      mismatch_off, op_flags, trace);
  // 对象范围限制在镜像请求映射后检查。
  req->send();
}

// 异步刷新从用户层进入，让下层识别首次用户刷新等策略条件。
template <typename I>
void Io<I>::aio_flush(I &image_ctx, io::AioCompletion *aio_comp,
                      bool native_async) {
  auto cct = image_ctx.cct;
  FUNCTRACE(cct);
  ZTracer::Trace trace;
  if (image_ctx.blkin_trace_all) {
    trace.init("io: flush", &image_ctx.trace_endpoint);
    trace.event("init");
  }

  // 在检查数据池前标记刷新类型。
  aio_comp->init_time(util::get_image_ctx(&image_ctx), io::AIO_TYPE_FLUSH);
  ldout(cct, 20) << "ictx=" << &image_ctx << ", "
                 << "completion=" << aio_comp << dendl;

  // 原生异步刷新可通过有效事件套接字报告完成。
  if (native_async && image_ctx.event_socket.is_valid()) {
    aio_comp->set_event_notify(true);
  }

  // 数据池不可用时直接以错误结束刷新。
  if (!is_valid_io(image_ctx, aio_comp)) {
    return;
  }

  // 用户刷新来源与差异遍历发起的内部刷新分开传递。
  // 对象缓存若配置为首次用户刷新前直写，会据此判断是否启用脏数据缓存。
  auto req = io::ImageDispatchSpec::create_flush(
    image_ctx, io::IMAGE_DISPATCH_LAYER_API_START, aio_comp,
    io::FLUSH_SOURCE_USER, trace);
  // 发送后由刷新完成链通知原调用方。
  req->send();
}

} // namespace api
} // namespace librbd

// 为实际镜像上下文生成上述同步和异步入口。
template class librbd::api::Io<librbd::ImageCtx>;
