// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * rbd-nbd - RBD in userspace
 *
 * Copyright (C) 2015 - 2016 Kylin Corporation
 *
 * Author: Yunchuan Wen <yunchuan.wen@kylin-cloud.com>
 *         Li Wang <li.wang@kylin-cloud.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#include "acconfig.h"
#include "include/int_types.h"
#include "include/scope_guard.h"

#include <boost/endian/conversion.hpp>

#include <libgen.h>
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <errno.h>
#include <fcntl.h>
#include <poll.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>

#include <linux/nbd.h>
#include <linux/fs.h>
#include <sys/ioctl.h>
#include <sys/socket.h>
#include <sys/syscall.h>

#include "nbd-netlink.h"
#include <libnl3/netlink/genl/genl.h>
#include <libnl3/netlink/genl/ctrl.h>
#include <libnl3/netlink/genl/mngt.h>

#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <regex>
#include <boost/algorithm/string/predicate.hpp>
#include <boost/lexical_cast.hpp>

#include "common/JSONFormatter.h"
#include "common/XMLFormatter.h"
#include "common/Preforker.h"
#include "common/SubProcess.h"
#include "common/TextTable.h"
#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/event_socket.h"
#include "common/module.h"
#include "common/safe_io.h"
#include "common/version.h"

#include "global/global_init.h"
#include "global/signal_handler.h"

#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include "include/stringify.h"
#include "include/xlist.h"

#include "mon/MonClient.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-nbd: "

using namespace std;
namespace fs = std::filesystem;

using boost::endian::big_to_native;
using boost::endian::native_to_big;

// 命令决定是启动镜像服务，还是查找已有设备并结束连接。
enum Command {
  // 未识别到操作时保留此值，解析结束前必须排除。
  None,
  // 新建映射时允许内核选择设备号。
  Map,
  // 直接请求内核断开设备。
  Unmap,
  // 给已有设备重新提供数据连接。
  Attach,
  // 只通知当前服务进程退出，给重新接入留出机会。
  Detach,
  List
};

// 同一结构也用于从运行中进程的命令行还原映射身份。
struct Config {
  // 零表示加载模块时省略设备数参数。
  int nbds_max = 0;
  // 分区上限默认取 255，传零时省略该模块参数。
  int max_part = 255;
  // 单次请求超时以秒计，负值表示沿用内核设置。
  int io_timeout = -1;
  // 断线重接的秒数也用作等待旧进程退出的期限。
  int reattach_timeout = 30;

  // 打开镜像后主动申请独占锁，失败则放弃映射。
  bool exclusive = false;
  // 置位后不向内核声明支持丢弃区间。
  bool notrim = false;
  // 同时控制静默监听的注册和执行钩子的线程。
  bool quiesce = false;
  // 显式只读会同时影响协议标志和块设备属性。
  bool readonly = false;
  // 区分用户指定的分区上限与内置默认值。
  bool set_max_part = false;
  bool show_cookie = false;

  // 未显式指定池时从客户端配置取得默认池名。
  std::string poolname;
  // 在打开镜像前应用到池上下文，空串选默认命名空间。
  std::string nsname;
  // 只保存镜像名，快照在打开后另选。
  std::string imgname;
  // 按名指定的快照也参与设备只读判断。
  std::string snapname;
  // 新建时可留空，接入已有设备必须给出路径。
  std::string devpath;
  // 静默和恢复共用程序，由最后一个参数选择动作。
  std::string quiesce_hook = CMAKE_INSTALL_LIBEXECDIR "/rbd-nbd/rbd-nbd_quiesce";

  std::string format;
  bool pretty_format = false;

  // 每项决定同下标口令构造哪一种加载选项。
  std::vector<librbd::encryption_format_t> encryption_formats;
  // 保存文件路径，直到打开目标镜像后才读取口令。
  std::vector<std::string> encryption_passphrase_files;

  // 校验完成后才记录可分派的命令。
  Command command = None;
  // 从现有映射查得服务进程号，零表示尚未定位。
  int pid = 0;
  // 新建时可生成随机后端标识，重接时与内核记录比对。
  std::string cookie;
  // 哨兵表示未按编号选择快照，仍可能按名称选择。
  uint64_t snapid = CEPH_NOSNAP;

  // 拼出按名称描述的镜像路径，按编号选择的快照不会出现在这里。
  std::string image_spec() const {
    // 总是带上解析后的池名。
    std::string spec = poolname + "/";

    // 默认命名空间不占额外的路径段。
    if (!nsname.empty()) {
      spec += nsname + "/";
    }
    spec += imgname;

    // 有快照名时才追加分隔符和名称。
    if (!snapname.empty()) {
      spec += "@" + snapname;
    }

    return spec;
  }
};

static void usage()
{
  std::cout << "Usage: rbd-nbd [options] map <image-or-snap-spec>    Map image to nbd device\n"
            << "               detach <device|image-or-snap-spec>    Detach image from nbd device\n"
            << "               [options] attach <image-or-snap-spec> Attach image to nbd device\n"
            << "               unmap <device|image-or-snap-spec>     Unmap nbd device\n"
            << "               [options] list-mapped                 List mapped nbd devices\n"
            << "Map and attach options:\n"
            << "  --device <device path>        Specify nbd device path (/dev/nbd{num})\n"
            << "  --encryption-format luks|luks1|luks2\n"
            << "                                Image encryption format (default: luks)\n"
            << "  --encryption-passphrase-file  Path of file containing passphrase for unlocking image encryption\n"
            << "  --exclusive                   Forbid writes by other clients\n"
            << "  --notrim                      Turn off trim/discard\n"
            << "  --io-timeout <sec>            Set nbd IO timeout\n"
            << "  --max_part <limit>            Override for module param max_part\n"
            << "  --nbds_max <limit>            Override for module param nbds_max\n"
            << "  --quiesce                     Use quiesce callbacks\n"
            << "  --quiesce-hook <path>         Specify quiesce hook path\n"
            << "                                (default: " << Config().quiesce_hook << ")\n"
            << "  --read-only                   Map read-only\n"
            << "  --reattach-timeout <sec>      Set nbd re-attach timeout\n"
            << "                                (default: " << Config().reattach_timeout << ")\n"
            << "  --show-cookie                 Show device cookie\n"
            << "  --cookie                      Specify device cookie\n"
            << "  --snap-id <snap-id>           Specify snapshot by ID instead of by name\n"
            << "\n"
            << "Unmap and detach options:\n"
            << "  --device <device path>        Specify nbd device path (/dev/nbd{num})\n"
            << "  --snap-id <snap-id>           Specify snapshot by ID instead of by name\n"
            << "\n"
            << "List options:\n"
            << "  --format plain|json|xml Output format (default: plain)\n"
            << "  --pretty-format         Pretty formatting (json and xml)\n"
            << std::endl;
  generic_server_usage();
}

// 块设备描述符供配置和断开使用，与传送请求的套接字分开。
static int nbd = -1;
// 记录内核分配或调用者指定的设备号，供后续控制消息定位。
static int nbd_index = -1;
// 信号处理和析构共用此入口唤醒阻塞在轮询中的读线程。
static EventSocket terminate_event_sock;

// 以字节表示基本扇区大小，也用于换算系统报告的扇区数。
#define RBD_NBD_BLKSIZE 512UL

#define HELP_INFO 1
#define VERSION_INFO 2

// 命令入口和进程扫描共用解析规则，负值表示参数不可用。
static int parse_args(vector<const char*>& args, std::ostream *err_msg,
                      Config *cfg);
// 返回一提示调用者改用设备控制接口，负值表示断开失败。
static int netlink_disconnect(int index);
// 按设备号提交新容量，有后端标识时一并传递。
static int netlink_resize(int nbd_index, const std::string& cookie,
                          uint64_t size);

// 同步执行指定设备的静默或恢复动作，失败返回负值。
static int run_quiesce_hook(const std::string &quiesce_hook,
                            const std::string &devpath,
                            const std::string &command);

// 从内核读取后端标识，读不到时返回空串。
static std::string get_cookie(const std::string &devpath);

// 读线程接收块请求，镜像回调交出完成结果，写线程串行返回应答。
class NBDServer
{
public:
  // 注册静默监听后由镜像填入，完成通知和注销必须使用同一值。
  uint64_t quiesce_watch_handle = 0;

private:
  // 借用套接字对的服务端，最终由映射函数关闭。
  int fd;
  // 所有请求共用已选择快照和加密视图的镜像。
  librbd::Image &image;
  // 静默线程通过借用的配置取得设备路径和钩子。
  Config *cfg;

public:
  // 绑定线程入口，并按镜像的有效配置决定能否主动刷新。
  NBDServer(int fd, librbd::Image& image, Config *cfg)
    : fd(fd)
    , image(image)
    , cfg(cfg)
    , reader_thread(*this, &NBDServer::reader_entry)
    , writer_thread(*this, &NBDServer::writer_entry)
    , quiesce_thread(*this, &NBDServer::quiesce_entry)
  {
    std::vector<librbd::config_option_t> options;
    // 查询镜像级选项，未取得明确关闭值时保留保守默认值。
    image.config_list(&options);
    // 遍历到任一允许内部刷新的配置便可停止。
    for (auto &option : options) {
      // 禁用缓存或禁用首次刷新前直写时，内部刷新不会提前触发该策略切换。
      if ((option.name == std::string("rbd_cache") ||
           option.name == std::string("rbd_cache_writethrough_until_flush")) &&
          option.value == "false") {
        allow_internal_flush = true;
        break;
      }
    }
  }

  // 允许调用方读取服务绑定的原配置对象。
  Config *get_cfg() const {
    return cfg;
  }

private:
  // 读线程同时监听此事件和数据连接，启动前尚无描述符。
  int terminate_event_fd = -1;
  // 将主线程进入断开等待和读线程发出通知串行化。
  ceph::mutex disconnect_lock =
    ceph::make_mutex("NBDServer::DisconnectLocker");
  // 只供等待连接结束的主线程使用，队列变化另行通知。
  ceph::condition_variable disconnect_cond;
  // 读线程停止接单后置位，写线程仍需等待在途回调。
  std::atomic<bool> terminated = { false };
  // 读线程提交外部刷新后允许静默线程发起内部刷新。
  std::atomic<bool> allow_internal_flush = { false };

  // 一笔内核请求从收包到回包共用此对象，回调通过它找到所属队列。
  struct IOContext
  {
    // 同一链表节点在待完成队列和可应答队列间迁移。
    xlist<IOContext*>::item item;
    // 异步回调借此把结果交回原连接。
    NBDServer *server = nullptr;
    // 请求头的范围字段在接收后转成本机字节序。
    struct nbd_request request;
    // 应答保留原句柄，错误码按网络字节序发送。
    struct nbd_reply reply;
    // 写入时持有收到的数据，读取时接收镜像汇总的结果。
    bufferlist data;
    // 从类型低十六位取操作码，排除高位标志。
    int command = 0;

    // 链表节点反向指向请求，出队时可直接接管整个上下文。
    IOContext()
      : item(this)
    {}
  };

  friend std::ostream &operator<<(std::ostream &os, const IOContext &ctx);

  // 两个请求队列和静默状态共用此锁，回调迁移节点时写线程不能取走半成品。
  ceph::mutex lock = ceph::make_mutex("NBDServer::Locker");
  // 多类等待者共用通知，各自重查队列或静默条件。
  ceph::condition_variable cond;
  // 提交前即登记，避免快速完成的回调找不到节点。
  xlist<IOContext*> io_pending;
  // 按回调入队顺序应答，内核靠句柄匹配原请求。
  xlist<IOContext*> io_finished;

  // 在交给镜像前把请求计入尚不能回收的集合。
  void io_start(IOContext *ctx)
  {
    // 与完成回调及清理线程互斥地追加节点。
    std::lock_guard l{lock};
    io_pending.push_back(&ctx->item);
  }

  // 把已经填好应答的请求移交给写线程。
  void io_finish(IOContext *ctx)
  {
    // 持锁完成摘除和插入，等待者不会在两步之间误判队列已空。
    std::lock_guard l{lock};
    // 回调应当只接收已登记的请求。
    ceph_assert(ctx->item.is_on_list());
    ctx->item.remove_myself();
    io_finished.push_back(&ctx->item);
    // 同时唤醒等待应答和等待在途清空的线程。
    cond.notify_all();
  }

  // 每次取出一个可发送结果，停收且所有请求已排空才返回空指针。
  IOContext *wait_io_finish()
  {
    // 等待时释放队列锁，回调才能入队并唤醒写线程。
    std::unique_lock l{lock};
    cond.wait(l, [this] {
                   // 有完成项便先发送，终止标记本身不足以结束等待。
                   return !io_finished.empty() ||
                          (io_pending.empty() && terminated);
                 });

    // 此时无结果意味着读线程已停且没有待回调请求。
    if (io_finished.empty())
      return NULL;

    // 锁内摘下队首，返回后由写线程独占并释放。
    IOContext *ret = io_finished.front();
    io_finished.pop_front();

    return ret;
  }

  // 发送失败后等待已登记的回调，再丢弃无法送达的结果。
  void wait_clean()
  {
    std::unique_lock l{lock};
    // 等待期间让回调取得锁，重新持锁后才检查是否还有在途项。
    cond.wait(l, [this] { return io_pending.empty(); });

    // 逐项摘链后由本轮智能指针析构，避免留下悬空节点。
    while(!io_finished.empty()) {
      std::unique_ptr<IOContext> free_ctx(io_finished.front());
      io_finished.pop_front();
    }
  }

  // 服务析构时核对收发线程已退出且没有遗留请求。
  void assert_clean()
  {
    // 在操作队列所用的同一把锁下核验两个队列。
    std::unique_lock l{lock};

    ceph_assert(!reader_thread.is_started());
    ceph_assert(!writer_thread.is_started());
    ceph_assert(io_pending.empty());
    ceph_assert(io_finished.empty());
  }

  // 将整笔镜像操作的完成值编码成一份内核应答。
  static void aio_callback(librbd::completion_t cb, void *arg)
  {
    // 从库传回的完成句柄取得结果，原请求由另一参数携带。
    librbd::RBD::AioCompletion *aio_completion =
    reinterpret_cast<librbd::RBD::AioCompletion*>(cb);

    IOContext *ctx = reinterpret_cast<IOContext *>(arg);
    // 读取成功值表示实际字节数，负值表示镜像操作失败。
    int ret = aio_completion->get_return_value();

    dout(20) << __func__ << ": " << *ctx << dendl;

    // 这里按错误码统一屏蔽参数错误，没有进一步验证是否发生缩容。
    if (ret == -EINVAL) {
      // if shrinking an image, a pagecache writeback might reference
      // extents outside of the range of the new image extents
      dout(0) << __func__ << ": masking IO out-of-bounds error" << dendl;
      // 丢弃已有内容并按零字节成功处理，读请求随后会补齐整个范围。
      ctx->data.clear();
      ret = 0;
    }

    // 其余失败转为正的网络序错误号，写线程将只发送应答头。
    if (ret < 0) {
      ctx->reply.error = native_to_big<uint32_t>(-ret);
    // 只有成功的短读需要补足内核期望的固定长度。
    } else if ((ctx->command == NBD_CMD_READ) &&
                ret < static_cast<int>(ctx->request.len)) {
      // 按请求字节数减实际读出量计算尾部零填充量。
      int pad_byte_count = static_cast<int> (ctx->request.len) - ret;
      ctx->data.append_zero(pad_byte_count);
      dout(20) << __func__ << ": " << *ctx << ": Pad byte count: "
               << pad_byte_count << dendl;
      ctx->reply.error = native_to_big<uint32_t>(0);
    } else {
      // 完整读取和成功的非读操作都以零错误码应答。
      ctx->reply.error = native_to_big<uint32_t>(0);
    }
    // 入队后写线程即可释放上下文，回调不能再访问它。
    ctx->server->io_finish(ctx);

    // 单独释放本次提交持有的完成句柄引用。
    aio_completion->release();
  }

  // 从流中依次取完整请求，将可执行的操作异步交给镜像。
  void reader_entry()
  {
    struct pollfd poll_fds[2];
    memset(poll_fds, 0, sizeof(struct pollfd) * 2);
    // 第一个轮询项等待内核发来的请求头。
    poll_fds[0].fd = fd;
    poll_fds[0].events = POLLIN;
    // 第二个轮询项让本地终止请求无需等待新的块操作。
    poll_fds[1].fd = terminate_event_fd;
    poll_fds[1].events = POLLIN;

    // 每轮新建上下文，移交前的任何退出都由智能指针清理。
    while (true) {
      std::unique_ptr<IOContext> ctx(new IOContext());
      // 回调需要通过此指针找到对应服务的完成队列。
      ctx->server = this;

      dout(20) << __func__ << ": waiting for nbd request" << dendl;

      // 无限等待任一描述符就绪。
      int r = poll(poll_fds, 2, -1);
      if (r == -1) {
        // 信号打断时尚未消费请求，可以重新轮询。
        if (errno == EINTR) {
          continue;
        }
        // 其他轮询错误转入主动断开路径。
        r = -errno;
        derr << "failed to poll nbd: " << cpp_strerror(r) << dendl;
        goto error;
      }

      // 同时收到数据和终止事件时优先停收。
      if ((poll_fds[1].revents & POLLIN) != 0) {
        dout(0) << __func__ << ": terminate received" << dendl;
        goto signal;
      }

      // 没有可读标志时跳过本轮，不尝试读取请求头。
      if ((poll_fds[0].revents & POLLIN) == 0) {
        dout(20) << __func__ << ": nothing to read" << dendl;
        continue;
      }

      // 先读满定长头，才能确定后续写数据的边界。
      r = safe_read_exact(fd, &ctx->request, sizeof(struct nbd_request));
      // 头部不完整时无法继续按帧解析，主动断开连接。
      if (r < 0) {
	derr << "failed to read nbd request header: " << cpp_strerror(r)
	     << dendl;
	goto error;
      }

      // 魔数不符直接通知线程退出，跳过主动断开分支。
      if (ctx->request.magic != htonl(NBD_REQUEST_MAGIC)) {
	derr << "invalid nbd request header" << dendl;
	goto signal;
      }

      // 把字节偏移、类型和字节长度转换为本机值。
      ctx->request.from = big_to_native(ctx->request.from);
      ctx->request.type = big_to_native(ctx->request.type);
      ctx->request.len = big_to_native(ctx->request.len);

      // 应答头预填网络序魔数，句柄按原字节回送以支持乱序完成。
      ctx->reply.magic = native_to_big<uint32_t>(NBD_REPLY_MAGIC);
      memcpy(ctx->reply.handle, ctx->request.handle, sizeof(ctx->reply.handle));

      // 高位请求标志不参与下方两次命令分派。
      ctx->command = ctx->request.type & 0x0000ffff;

      dout(20) << *ctx << ": start" << dendl;

      // 先处理断开和带负载的写入，其他操作只需请求头。
      switch (ctx->command)
      {
        // 断开命令不登记镜像请求，也不排队发送普通应答。
        case NBD_CMD_DISC:
          // NBD_DO_IT will return when pipe is closed
	  dout(0) << "disconnect request received" << dendl;
          goto signal;
        case NBD_CMD_WRITE:
          // 按声明的字节数分配负载空间，满足镜像写入对缓冲长度的要求。
          bufferptr ptr(ctx->request.len);
	  // 在读取下一帧前必须消费完这笔写入的全部数据。
	  r = safe_read_exact(fd, ptr.c_str(), ctx->request.len);
          // 负载不全时放弃本次写入并断开，避免发送残缺数据。
          if (r < 0) {
	    derr << *ctx << ": failed to read nbd request data: "
		 << cpp_strerror(r) << dendl;
            goto error;
	  }
          // 让请求缓冲链持有数据，局部缓冲指针离开作用域后仍可使用。
          ctx->data.push_back(ptr);
          break;
      }

      // 从此由后续队列和写线程接管上下文，读线程不再自动释放。
      IOContext *pctx = ctx.release();
      // 先登记在途项，再允许镜像调用触发完成回调。
      io_start(pctx);
      // 每笔内核请求只绑定一个镜像完成句柄，分段汇总留给库内完成。
      librbd::RBD::AioCompletion *c = new librbd::RBD::AioCompletion(pctx, aio_callback);
      switch (pctx->command)
      {
        case NBD_CMD_WRITE:
          // 按镜像字节范围提交整笔写入，库内按对象拆分并汇总，回调成功不代表已绕过回写缓存。
          image.aio_write(pctx->request.from, pctx->request.len, pctx->data, c);
          break;
        case NBD_CMD_READ:
          // 库内按对象分段读取，再按缓冲区偏移组装到此缓冲链，回调后才可发送。
          image.aio_read(pctx->request.from, pctx->request.len, pctx->data, c);
          break;
        case NBD_CMD_FLUSH:
          // 将内核刷新作为用户刷新下传，完成状态仍走统一回调。
          image.aio_flush(c);
          // 此处以已提交为准开放内部刷新，无需等本次回调成功。
          allow_internal_flush = true;
          break;
        case NBD_CMD_TRIM:
          // 把丢弃的字节范围交给镜像，粒度处理由下游负责。
          image.aio_discard(pctx->request.from, pctx->request.len, c);
          break;
        default:
	  derr << *pctx << ": invalid request command" << dendl;
          // 未知命令只释放完成句柄，已登记的节点没有对应回调将它移出。
          c->release();
          goto signal;
      }
    }
error:
    {
      // 仅轮询或读流失败走这里，先按设备号尝试断开。
      int r = netlink_disconnect(nbd_index);
      // 只有控制通道初始化不可用时才改用块设备描述符。
      if (r == 1) {
        ioctl(nbd, NBD_DISCONNECT);
      }
    }
signal:
    // 先在队列锁下发布停收状态，唤醒应答与静默等待者。
    std::lock_guard l{lock};
    terminated = true;
    cond.notify_all();

    // 仍持队列锁时再取断开锁，单独通知等待连接结束的主线程。
    std::lock_guard disconnect_l{disconnect_lock};
    disconnect_cond.notify_all();

    dout(20) << __func__ << ": terminated" << dendl;
  }

  // 串行写出应答头和可选读数据，避免多笔结果在字节流上交错。
  void writer_entry()
  {
    while (true) {
      dout(20) << __func__ << ": waiting for io request" << dendl;
      // 每轮接管一个已完成请求，无论写出成功或失败都在离开时释放。
      std::unique_ptr<IOContext> ctx(wait_io_finish());
      // 两个请求队列已排空且停止接单，可以关闭数据通道。
      if (!ctx) {
	dout(20) << __func__ << ": no io requests, terminating" << dendl;
        goto done;
      }

      dout(20) << __func__ << ": got: " << *ctx << dendl;

      // 先发含原句柄和错误号的固定头，再决定有无负载。
      int r = safe_write(fd, &ctx->reply, sizeof(struct nbd_reply));
      // 头部发送失败时无法确认帧边界，放弃后续应答。
      if (r < 0) {
	derr << *ctx << ": failed to write reply header: " << cpp_strerror(r)
	     << dendl;
        goto error;
      }
      // 只有无错误的读请求携带数据，短读已在回调中补零。
      if (ctx->command == NBD_CMD_READ && ctx->reply.error == htonl(0)) {
	// 直接写出缓冲链中的各段，保持汇总后的字节顺序。
	r = ctx->data.write_fd(fd);
        // 数据发送失败也不能从下一份应答头继续。
        if (r < 0) {
	  derr << *ctx << ": failed to write replay data: " << cpp_strerror(r)
	       << dendl;
          goto error;
	}
      }
      dout(20) << *ctx << ": finish" << dendl;
    }
  error:
    // 传输失败时先等在途请求完成，再释放未发送的结果。
    wait_clean();
  done:
    // 关闭套接字双向传输，描述符由外层统一回收。
    ::shutdown(fd, SHUT_RDWR);

    dout(20) << __func__ << ": terminated" << dendl;
  }

  // 等待镜像请求静默，返回假时工作线程结束循环。
  bool wait_quiesce() {
    dout(20) << __func__ << dendl;

    // 等待会释放状态锁，通知回调才能设置静默位。
    std::unique_lock locker{lock};
    cond.wait(locker, [this] { return quiesce || terminated; });

    // 终止与静默同时到达时不再启动新钩子。
    if (terminated) {
      return false;
    }

    dout(20) << __func__ << ": got quiesce request" << dendl;
    return true;
  }

  // 调用者传入已持有的锁，恢复请求或终止都允许执行解冻。
  void wait_unquiesce(std::unique_lock<ceph::mutex> &locker) {
    dout(20) << __func__ << dendl;

    // 睡眠期间释放锁，醒来后重新核对本轮静默是否结束。
    cond.wait(locker, [this] { return !quiesce || terminated; });

    dout(20) << __func__ << ": got unquiesce request" << dendl;
  }

  // 在缓存策略和锁归属允许时同步刷新镜像，不直接等待本地应答队列清空。
  void wait_inflight_io() {
    // 避免内部刷新先于内核首次刷新触发缓存转为回写。
    if (!allow_internal_flush) {
        return;
    }

    uint64_t features = 0;
    // 查询镜像是否启用了独占锁特性，此处未单独处理查询错误。
    image.features(&features);
    // 只有启用独占锁时才进一步检查当前客户端身份。
    if ((features & RBD_FEATURE_EXCLUSIVE_LOCK) != 0) {
      bool is_owner = false;
      // 检查当前句柄是否持锁，不主动发起锁申请。
      image.is_exclusive_lock_owner(&is_owner);
      // 未确认持锁就跳过本次刷新。
      if (!is_owner) {
        return;
      }
    }

    dout(20) << __func__ << dendl;

    // 同步等待刷新返回，失败只记录，不改变静默钩子的结果。
    int r = image.flush();
    if (r < 0) {
      derr << "flush failed: " << cpp_strerror(r) << dendl;
    }
  }

  // 工作线程依次执行静默、完成通知和恢复动作。
  void quiesce_entry()
  {
    // 仅在启用静默监听的服务上启动此线程。
    ceph_assert(cfg->quiesce);

    // 每轮等待一个静默请求，终止后不再接收下一轮。
    while (wait_quiesce()) {

      // 不持队列锁运行外部钩子，允许收发线程继续处理钩子触发的请求。
      int r = run_quiesce_hook(cfg->quiesce_hook, cfg->devpath, "quiesce");

      // 即使钩子失败也按缓存和锁条件尝试刷新。
      wait_inflight_io();

      {
        // 重新持锁确认本轮仍在静默状态，避免恢复通知与状态变更交错。
        std::unique_lock locker{lock};
        ceph_assert(quiesce == true);

        // 用注册句柄回报钩子结果，刷新错误不会覆盖该值。
        image.quiesce_complete(quiesce_watch_handle, r);

        // 钩子失败时自行清除静默位，跳过等待和恢复钩子。
        if (r < 0) {
          quiesce = false;
          continue;
        }

        // 成功后等镜像要求恢复，终止也会解除这次等待。
        wait_unquiesce(locker);
      }

      // 释放状态锁后运行恢复钩子，其返回值不再反馈给本轮静默请求。
      run_quiesce_hook(cfg->quiesce_hook, cfg->devpath, "unquiesce");
    }

    dout(20) << __func__ << ": terminated" << dendl;
  }

  // 把服务成员函数适配到线程基类的统一入口。
  class ThreadHelper : public Thread
  {
  public:
    // 三个线程均以无参数成员函数作为工作入口。
    typedef void (NBDServer::*entry_func)();
  private:
    // 借用服务实例，析构必须先等所有线程退出。
    NBDServer &server;
    // 每个线程只执行构造时选定的成员函数。
    entry_func func;
  public:
    // 绑定实例和操作，实际启动延后到事件描述符就绪。
    ThreadHelper(NBDServer &_server, entry_func _func)
      :server(_server)
      ,func(_func)
    {}
  protected:
    // 线程调度到此后在绑定的服务上执行对应循环。
    void* entry() override
    {
      (server.*func)();
      return NULL;
    }
  } reader_thread, writer_thread, quiesce_thread;

  // 标记服务是否已启动，防止重复创建或回收线程。
  bool started = false;
  // 表示当前轮次尚未恢复，读写均由队列锁保护。
  bool quiesce = false;

public:
  // 先建立可中断轮询的事件通道，再启动各工作线程。
  void start()
  {
    // 已启动时保留原有线程和事件描述符。
    if (!started) {
      dout(10) << __func__ << ": starting" << dendl;

      started = true;

      // 创建初值为零的非阻塞事件计数器，供读线程轮询。
      terminate_event_fd = eventfd(0, EFD_NONBLOCK);
      ceph_assert(terminate_event_fd > 0);
      // 把同一描述符交给信号通知入口，初始化失败会触发断言。
      int r = terminate_event_sock.init(terminate_event_fd,
                                        EVENT_SOCKET_TYPE_EVENTFD);
      ceph_assert(r >= 0);

      // 分开收请求和发应答，使后续请求无需等待前一笔完成。
      reader_thread.create("rbd_reader");
      writer_thread.create("rbd_writer");
      // 仅需要执行静默钩子时才创建第三个线程。
      if (cfg->quiesce) {
        quiesce_thread.create("rbd_quiesce");
      }
    }
  }

  // 通过 Netlink 建连时，主线程在此等待读线程通知断开。
  void wait_for_disconnect()
  {
    // 未启动就没有读线程会发来通知。
    if (!started)
      return;

    // 等待时释放断开锁，此处没有用终止标记复查此前已发出的通知。
    std::unique_lock l{disconnect_lock};
    disconnect_cond.wait(l);
  }

  // 把监听回调转为工作线程可消费的静默请求。
  void notify_quiesce() {
    dout(10) << __func__ << dendl;

    ceph_assert(cfg->quiesce);

    // 在状态锁内核对上一轮已结束，再置位并唤醒等待者。
    std::unique_lock locker{lock};
    ceph_assert(quiesce == false);
    quiesce = true;
    cond.notify_all();
  }

  // 由恢复回调结束当前静默轮次。
  void notify_unquiesce() {
    dout(10) << __func__ << dendl;

    ceph_assert(cfg->quiesce);

    // 与工作线程共用锁，先清除状态再通知其运行恢复钩子。
    std::unique_lock locker{lock};
    ceph_assert(quiesce == true);
    quiesce = false;
    cond.notify_all();
  }

  // 在外层关闭镜像和套接字前回收所有借用它们的线程。
  ~NBDServer()
  {
    // 仅回收已启动服务持有的资源。
    if (started) {
      dout(10) << __func__ << ": terminating" << dendl;

      // 让仍在轮询的读线程转入终止路径。
      terminate_event_sock.notify();

      // 先等读线程停收，再等写线程处理完已登记的请求。
      reader_thread.join();
      writer_thread.join();
      // 只有创建过静默线程才等待其退出。
      if (cfg->quiesce) {
        quiesce_thread.join();
      }

      // 关闭事件通道前确认两个请求队列都已清空。
      assert_clean();

      // 工作线程不再轮询后才能关闭事件描述符。
      close(terminate_event_fd);
      started = false;
    }
  }
};

std::ostream &operator<<(std::ostream &os, const NBDServer::IOContext &ctx) {

  os << "[" << std::hex << big_to_native(*((uint64_t *)ctx.request.handle));

  switch (ctx.command)
  {
  case NBD_CMD_WRITE:
    os << " WRITE ";
    break;
  case NBD_CMD_READ:
    os << " READ ";
    break;
  case NBD_CMD_FLUSH:
    os << " FLUSH ";
    break;
  case NBD_CMD_TRIM:
    os << " TRIM ";
    break;
  case NBD_CMD_DISC:
    os << " DISC ";
    break;
  default:
    os << " UNKNOWN(" << ctx.command << ") ";
    break;
  }

  os << ctx.request.from << "~" << ctx.request.len << " "
     << std::dec << big_to_native(ctx.reply.error) << "]";

  return os;
}

// 把镜像静默监听适配为服务线程的状态通知。
class NBDQuiesceWatchCtx : public librbd::QuiesceWatchCtx
{
public:
  // 注册监听前绑定本次映射的服务实例。
  NBDQuiesceWatchCtx(NBDServer *server) : server(server) {
  }

  // 只唤醒工作线程，静默结果稍后由工作线程单独回报。
  void handle_quiesce() override {
    server->notify_quiesce();
  }

  // 通知工作线程退出静默等待并执行恢复动作。
  void handle_unquiesce() override {
    server->notify_unquiesce();
  }

private:
  // 借用服务指针，正常退出时先注销监听再销毁服务。
  NBDServer *server;
};

// 将镜像更新通知合并到独立线程，按最新容量同步内核设备。
class NBDWatchCtx : public librbd::UpdateWatchCtx
{
private:
  // 对应块设备，供清理页缓存、改容量和重读分区使用。
  int fd;
  // 控制消息按此设备号寻址。
  int nbd_index;
  // 沿用映射建立时选定的容量更新接口。
  bool use_netlink;
  // 保留映射使用的池上下文引用，容量查询通过镜像进行。
  librados::IoCtx &io_ctx;
  // 借用已打开的镜像查询容量并使客户端缓存失效。
  librbd::Image &image;
  // 以字节记录初始容量或最近一次设置成功的容量。
  uint64_t size;
  // 单线程串行执行设备变更，避免两次调整同时写入容量。
  std::thread handle_notify_thread;
  // 更新通知和析构都通过此条件唤醒工作线程。
  ceph::condition_variable cond;
  // 只保护待处理和终止标志，耗时的设备调用在锁外执行。
  ceph::mutex lock = ceph::make_mutex("NBDWatchCtx::Locker");
  // 多次通知可合并成一次重新查询，不累计事件数。
  bool notify = false;
  // 析构置位后工作线程不再开始下一轮查询。
  bool terminated = false;
  // 重配置时沿用创建连接所用的后端标识。
  std::string cookie;

  // 消费一次更新标志，若接到终止请求则结束。
  bool wait_notify() {
    dout(10) << __func__ << dendl;

    // 等待期间释放状态锁，允许监听回调或析构线程修改条件。
    std::unique_lock locker{lock};
    cond.wait(locker, [this] { return notify || terminated; });

    // 终止优先于尚未消费的更新。
    if (terminated) {
      return false;
    }

    dout(10) << __func__ << ": got notify request" << dendl;
    // 锁内清除本轮标志，查询期间的新通知留给下一轮。
    notify = false;
    return true;
  }

  // 比较镜像和设备的字节容量，变化时按顺序更新两侧缓存与分区视图。
  void handle_notify_entry() {
    dout(10) << __func__ << dendl;

    // 每轮消费合并后的通知，实际大小以重新查询为准。
    while (wait_notify()) {
      uint64_t new_size;
      // 通知本身不携带容量，从当前镜像视图读取。
      int ret = image.size(&new_size);
      // 查询失败保留旧值，等待后续通知再检查。
      if (ret < 0) {
        derr << "getting image size failed: " << cpp_strerror(ret) << dendl;
        continue;
      }
      // 其他元数据更新也能触发通知，容量相同时跳过设备操作。
      if (new_size == size) {
        continue;
      }
      dout(5) << "resize detected" << dendl;
      // 改变设备边界前尝试清理内核页缓存，失败仍继续改容量。
      if (ioctl(fd, BLKFLSBUF, NULL) < 0) {
        derr << "invalidate page cache failed: " << cpp_strerror(errno)
             << dendl;
      }
      // 按建连方式选择控制接口，本轮失败时不切换接口。
      if (use_netlink) {
        // 携带原设备号和后端标识更新字节数。
        ret = netlink_resize(nbd_index, cookie, new_size);
      } else {
        // 旧接口直接在已打开的块设备上设置容量。
        ret = ioctl(fd, NBD_SET_SIZE, new_size);
        if (ret < 0) {
          derr << "ioctl resize failed: " << cpp_strerror(errno) << dendl;
        }
      }
      // 仅成功时推进比较基准，失败后下次通知仍可重试。
      if (!ret) {
        size = new_size;
      }
      // 即使设置容量失败也尝试重新读取分区表。
      if (ioctl(fd, BLKRRPART, NULL) < 0) {
        derr << "rescan of partition table failed: " << cpp_strerror(errno)
             << dendl;
      }
      // 最后单独使镜像缓存失效，内核页缓存清理不能替代这一步。
      if (image.invalidate_cache() < 0) {
        derr << "invalidate rbd cache failed" << dendl;
      }
    }
  }

public:
  // 保存本次映射的设备参数和初始容量，并启动更新线程。
  NBDWatchCtx(int _fd,
              int _nbd_index,
              bool _use_netlink,
              librados::IoCtx &_io_ctx,
              librbd::Image &_image,
              unsigned long _size,
              std::string _cookie)
    : fd(_fd)
    , nbd_index(_nbd_index)
    , use_netlink(_use_netlink)
    , io_ctx(_io_ctx)
    , image(_image)
    , size(_size)
    , cookie(std::move(_cookie))
  {
    // 成员初始化完毕再启动线程，后续监听注册才会投递更新。
    handle_notify_thread = make_named_thread("rbd_handle_notify",
                                             &NBDWatchCtx::handle_notify_entry,
                                             this);
  }

  // 停止接收新一轮工作，并等待正在执行的设备操作结束。
  ~NBDWatchCtx() override
  {
    dout(10) << __func__ << ": terminating" << dendl;
    // 持锁发布终止标志并唤醒可能正在等待的线程。
    std::unique_lock locker{lock};
    terminated = true;
    cond.notify_all();
    // 等待退出前必须解锁，否则工作线程无法重新取得锁并检查终止标志。
    locker.unlock();

    // 确保退出作用域后不再使用借入的设备和镜像。
    handle_notify_thread.join();
    dout(10) << __func__ << ": finish" << dendl;
  }

  // 镜像回调只登记更新，避免直接在回调中执行阻塞的设备操作。
  void handle_notify() override
  {
    dout(10) << __func__ << dendl;

    // 持锁置位再通知，避免与工作线程消费标志的操作互相覆盖。
    std::unique_lock locker{lock};
    notify = true;
    cond.notify_all();
  }
};

// 为重接、分离和解除映射查找设备对应的服务进程。
class NBDListIterator {
public:
  // 从上次停下的设备号继续，找到可还原的映射就返回一项。
  bool get(Config *cfg) {
    // 逐号检查设备，遇到首个不可访问的设备目录便停止枚举。
    while (true) {
      std::string nbd_path = "/sys/block/nbd" + stringify(m_index);
      if(access(nbd_path.c_str(), F_OK) != 0) {
        return false;
      }

      // 清除上一项的配置并提前递增游标，跳过失败项时也能前进。
      *cfg = Config();
      cfg->devpath = "/dev/nbd" + stringify(m_index++);

      int pid;
      std::ifstream ifs;
      // 优先读取内核记录的服务进程号，打不开就跳到下一台设备。
      ifs.open(nbd_path + "/pid", std::ifstream::in);
      if (!ifs.is_open()) {
        continue;
      }
      ifs >> pid;
      ifs.close();

      // If the rbd-nbd is re-attached the pid may store garbage
      // here. We are sure this is the case when it is negative or
      // zero. Then we just try to find the attached process scanning
      // /proc fs. If it is positive we check the process with this
      // pid first and if it is not rbd-nbd fallback to searching the
      // attached process.
      do {
        // 非正编号不能定位进程，改按设备路径查找重新接入的服务。
        if (pid <= 0) {
          pid = find_attached(cfg->devpath);
          // 找不到候选进程便结束当前设备的尝试。
          if (pid <= 0) {
            break;
          }
        }

        // 只有进程命令行能还原为映射时才把配置交给调用者。
        if (get_mapped_info(pid, cfg) >= 0) {
          return true;
        }
        // 正编号验证失败后转入按路径扫描的分支。
        pid = -1;
      } while (true);
    }
  }

private:
  // 保存下次要查看的设备编号，从零开始。
  int m_index = 0;
  // 按进程号缓存解析结果，空设备路径也可记录已排除的候选。
  std::map<int, Config> m_mapped_info_cache;

  // 核对进程身份并从启动参数还原镜像与设备的对应关系。
  int get_mapped_info(int pid, Config *cfg) {
    // 调用者必须先指定正在查找的设备。
    ceph_assert(!cfg->devpath.empty());

    // 同一次枚举中先查缓存，避免为每台设备重读所有进程。
    auto it = m_mapped_info_cache.find(pid);
    if (it != m_mapped_info_cache.end()) {
      // 设备不符或命中过滤占位项都不能返回给当前调用者。
      if (it->second.devpath != cfg->devpath) {
        return -EINVAL;
      }
      // 命中同一设备就直接复制缓存配置。
      *cfg = it->second;
      return 0;
    }

    // 先放入空配置，后续检查失败时保留为排除记录。
    m_mapped_info_cache[pid] = {};

    int r;
    std::string path = "/proc/" + stringify(pid) + "/comm";
    std::ifstream ifs;
    std::string comm;
    // 先读进程短名，进程已消失或无权读取时放弃。
    ifs.open(path.c_str(), std::ifstream::in);
    if (!ifs.is_open())
      return -1;
    ifs >> comm;
    // 过滤其他程序，避免按映射参数解释任意命令行。
    if (comm != "rbd-nbd") {
      return -EINVAL;
    }
    ifs.close();

    path = "/proc/" + stringify(pid) + "/cmdline";
    std::string cmdline;
    std::vector<const char*> args;

    // 再读完整启动参数，进程可能已经在两次读取之间退出。
    ifs.open(path.c_str(), std::ifstream::in);
    if (!ifs.is_open())
      return -1;
    ifs >> cmdline;

    // 空命令行无法确认启动程序和目标镜像。
    if (cmdline.empty()) {
      return -EINVAL;
    }

    // 各参数以零字节分隔，指针借用本地字符串直到解析结束。
    for (unsigned i = 0; i < cmdline.size(); i++) {
      char *arg = &cmdline[i];
      // 首项只核对程序文件名，不作为子命令传入。
      if (i == 0) {
        if (strcmp(basename(arg) , "rbd-nbd") != 0) {
          return -EINVAL;
        }
      } else {
        // 从第二项开始保留每个参数的起始地址。
        args.push_back(arg);
      }

      // 跳到本参数末尾，外层递增后指向下一项。
      while (cmdline[i] != '\0') {
        i++;
      }
    }

    std::ostringstream err_msg;
    Config c;
    // 用与服务启动相同的规则解析池名、快照和设备路径。
    r = parse_args(args, &err_msg, &c);
    // 无法还原配置时保留缓存中的排除记录。
    if (r < 0) {
      return r;
    }

    // 只有创建或接入映射的进程才可能提供数据服务。
    if (c.command != Map && c.command != Attach) {
      return -ENOENT;
    }

    // 记录实际进程号，撤掉预先写入的失败占位。
    c.pid = pid;
    m_mapped_info_cache.erase(pid);
    // 显式指定设备时可以缓存对应关系，供后续设备查询复用。
    if (!c.devpath.empty()) {
      m_mapped_info_cache[pid] = c;
      // 当前设备与命令行不符时保留缓存供其他设备使用。
      if (c.devpath != cfg->devpath) {
        return -ENOENT;
      }
    } else {
      // 自动分配时命令行没有路径，沿用当前枚举到的设备。
      c.devpath = cfg->devpath;
    }

    // 返回前从设备补取运行时后端标识。
    c.cookie = get_cookie(cfg->devpath);
    *cfg = c;
    return 0;
  }

  // 在内核记录不足以定位服务时按路径搜索接入进程。
  int find_attached(const std::string &devpath) {
    // 只查看进程文件系统中可解释为进程号的目录。
    for (auto &entry : fs::directory_iterator("/proc")) {
      if (!fs::is_directory(entry.status())) {
        continue;
      }

      int pid;
      try {
        // 目录名不能转换为数字时跳过本项。
        pid = boost::lexical_cast<uint64_t>(entry.path().filename().c_str());
      } catch (boost::bad_lexical_cast&) {
        continue;
      }

      Config cfg;
      cfg.devpath = devpath;
      // 既要匹配设备路径，又要确认该进程以接入命令启动。
      if (get_mapped_info(pid, &cfg) >=0 && cfg.command == Attach) {
        return cfg.pid;
      }
    }

    // 所有候选都不匹配时返回负值，让枚举继续换设备。
    return -1;
  }
};

// 管理加载期间各层加密选项，提前退出也会析构已收集的条目。
struct EncryptionOptions {
  // 按参数顺序保存格式、选项指针和结构大小。
  std::vector<librbd::encryption_spec_t> specs;

  // 按构造时的实际类型擦除口令后释放选项。
  ~EncryptionOptions() {
    // 逐项处理已加入列表的选项，涵盖加载中途失败的情况。
    for (auto& spec : specs) {
      switch (spec.format) {
      // 通用格式使用自动识别版本的选项结构。
      case RBD_ENCRYPTION_FORMAT_LUKS: {
        auto opts =
            static_cast<librbd::encryption_luks_format_options_t*>(spec.opts);
        // 在释放字符串存储前覆盖有效口令字节。
        ceph_memzero_s(opts->passphrase.data(), opts->passphrase.size(),
                       opts->passphrase.size());
        delete opts;
        break;
      }
      // 第一版选项需要按对应结构取出口令并销毁。
      case RBD_ENCRYPTION_FORMAT_LUKS1: {
        auto opts =
            static_cast<librbd::encryption_luks1_format_options_t*>(spec.opts);
        ceph_memzero_s(opts->passphrase.data(), opts->passphrase.size(),
                       opts->passphrase.size());
        delete opts;
        break;
      }
      // 第二版选项也在释放前清零口令内容。
      case RBD_ENCRYPTION_FORMAT_LUKS2: {
        auto opts =
            static_cast<librbd::encryption_luks2_format_options_t*>(spec.opts);
        ceph_memzero_s(opts->passphrase.data(), opts->passphrase.size(),
                       opts->passphrase.size());
        delete opts;
        break;
      }
      // 未知类型无法安全还原选项指针，视为内部约定被破坏。
      default:
        ceph_abort();
      }
    }
  }
};

// 根据设备节点名从系统文件读取后端标识。
static std::string get_cookie(const std::string &devpath)
{
  std::string cookie;
  std::ifstream ifs;
  // 去掉设备目录前缀后构造该块设备的后端属性路径。
  std::string path = "/sys/block/" + devpath.substr(sizeof("/dev/") - 1) + "/backend";

  ifs.open(path, std::ifstream::in);
  // 只有打开成功才读首行，否则沿用空串，调用者无法区分未支持与读取失败。
  if (ifs.is_open()) {
    std::getline(ifs, cookie);
    ifs.close();
  }
  return cookie;
}

// 映射前确认内核块设备模块可用，已加载时沿用现有参数。
static int load_module(Config *cfg)
{
  ostringstream param;
  int ret;

  // 仅非零设备数才写入加载参数。
  if (cfg->nbds_max)
    param << "nbds_max=" << cfg->nbds_max;

  // 分区上限为零时同样省略该参数。
  if (cfg->max_part)
    param << " max_part=" << cfg->max_part;

  // 模块已存在就直接成功，无法在这里重新设置参数。
  if (!access("/sys/module/nbd", F_OK)) {
    // 只有指定设备数或显式设置分区上限时才提示参数被忽略。
    if (cfg->nbds_max || cfg->set_max_part)
      cerr << "rbd-nbd: ignoring kernel module parameter options: nbd module already loaded"
           << std::endl;
    return 0;
  }

  // 首次加载时传入拼好的参数，失败由映射路径收回连接资源。
  ret = module_load("nbd", param.str().c_str());
  if (ret < 0)
    cerr << "rbd-nbd: failed to load nbd kernel module: " << cpp_strerror(-ret)
         << std::endl;

  return ret;
}

// 用内核报告的扇区数复核镜像容量，识别旧内核可能出现的截断。
static int check_device_size(int nbd_index, unsigned long expected_size)
{
  // There are bugs with some older kernel versions that result in an
  // overflow for large image sizes. This check is to ensure we are
  // not affected.

  unsigned long size = 0;
  std::string path = "/sys/block/nbd" + stringify(nbd_index) + "/size";
  std::ifstream ifs;
  // 按最终选中的设备号读取容量文件，打不开即终止校验。
  ifs.open(path.c_str(), std::ifstream::in);
  if (!ifs.is_open()) {
    cerr << "rbd-nbd: failed to open " << path << std::endl;
    return -EINVAL;
  }
  ifs >> size;
  // 每扇区按 512 字节换算，与镜像的字节数使用相同单位。
  size *= RBD_NBD_BLKSIZE;

  // 连接前零值可能只是内核尚未公布容量，此处按成功放行。
  if (size == 0) {
    // Newer kernel versions will report real size only after nbd
    // connect. Assume this is the case and return success.
    return 0;
  }

  // 非零但不相等时禁止继续对外提供映射。
  if (size != expected_size) {
    cerr << "rbd-nbd: kernel reported invalid device size (" << size
         << ", expected " << expected_size << ")" << std::endl;
    return -EINVAL;
  }

  return 0;
}

// 从设备路径提取控制消息需要的数字编号。
static int parse_nbd_index(const std::string& devpath)
{
  int index, ret;

  // 按固定前缀扫描十进制编号，此处没有检查数字后的剩余字符。
  ret = sscanf(devpath.c_str(), "/dev/nbd%d", &index);
  if (ret <= 0) {
    // mean an early matching failure. But some cases need a negative value.
    // 匹配失败的零返回值须转负，避免与合法设备零混淆。
    if (ret == 0)
      ret = -EINVAL;
    cerr << "rbd-nbd: invalid device path: " <<  devpath
         << " (expected /dev/nbd{num})" << std::endl;
    return ret;
  }

  return index;
}

// 在控制通道不可用时通过设备描述符绑定套接字并设置块设备参数。
static int try_ioctl_setup(Config *cfg, int fd, uint64_t size,
                           uint64_t blksize, uint64_t flags)
{
  int index = 0, r;

  // 未指定目标时逐号尝试，以成功绑定套接字为选中条件。
  if (cfg->devpath.empty()) {
    char dev[64];
    const char *path = "/sys/module/nbd/parameters/nbds_max";
    int nbds_max = -1;
    // 尝试读取内核设备数上限，无法读取时保留未知值。
    if (access(path, F_OK) == 0) {
      std::ifstream ifs;
      ifs.open(path, std::ifstream::in);
      if (ifs.is_open()) {
        ifs >> nbds_max;
        ifs.close();
      }
    }

    // 每轮构造一个候选节点，打开并尝试占用它。
    while (true) {
      snprintf(dev, sizeof(dev), "/dev/nbd%d", index);

      // 需要可读写的设备描述符来执行控制操作。
      nbd = open(dev, O_RDWR);
      if (nbd < 0) {
        // 此处比较的是打开调用的返回值，未读取具体错误号，另要求仍有候选编号。
        if (nbd == -EPERM && nbds_max != -1 && index < (nbds_max-1)) {
          ++index;
          continue;
        }
        // 无法继续搜索时将打开失败值返回给映射流程。
        r = nbd;
        cerr << "rbd-nbd: failed to find unused device" << std::endl;
        goto done;
      }

      // 尝试把内核端套接字绑定到当前候选设备。
      r = ioctl(nbd, NBD_SET_SOCK, fd);
      if (r < 0) {
        // 绑定失败先关闭本轮设备，再尝试更大的编号。
        close(nbd);
        ++index;
        continue;
      }

      // 成功后回填实际路径供监听、钩子和调用者使用。
      cfg->devpath = dev;
      break;
    }
  } else {
    // 指定路径时先核对编号，解析失败不搜索其他设备。
    r = parse_nbd_index(cfg->devpath);
    if (r < 0)
      goto done;
    index = r;

    // 只打开指定节点，失败即返回。
    nbd = open(cfg->devpath.c_str(), O_RDWR);
    if (nbd < 0) {
      r = nbd;
      cerr << "rbd-nbd: failed to open device: " << cfg->devpath << std::endl;
      goto done;
    }

    // 指定设备绑定失败时保留错误号并关闭设备，不自动换号。
    r = ioctl(nbd, NBD_SET_SOCK, fd);
    if (r < 0) {
      r = -errno;
      cerr << "rbd-nbd: the device " << cfg->devpath << " is busy" << std::endl;
      close(nbd);
      goto done;
    }
  }

  // 先设置逻辑块字节数，加密映射在这条路径上传入 4096。
  r = ioctl(nbd, NBD_SET_BLKSIZE, blksize);
  // 已绑定套接字，设置失败须先解除绑定再关闭设备。
  if (r < 0) {
    r = -errno;
    cerr << "rbd-nbd: NBD_SET_BLKSIZE failed" << std::endl;
    goto close_nbd;
  }

  // 以总字节数设置容量，无需除以逻辑块大小。
  r = ioctl(nbd, NBD_SET_SIZE, size);
  // 容量设置失败时也撤销先前的绑定。
  if (r < 0) {
    cerr << "rbd-nbd: NBD_SET_SIZE failed" << std::endl;
    r = -errno;
    goto close_nbd;
  }

  // 下发刷新、丢弃和只读等标志，此处未检查返回值。
  ioctl(nbd, NBD_SET_FLAGS, flags);

  // 负值保留内核默认超时，显式零仍会下发。
  if (cfg->io_timeout >= 0) {
    r = ioctl(nbd, NBD_SET_TIMEOUT, (unsigned long)cfg->io_timeout);
    // 超时设置失败时沿用已绑定设备的清理路径。
    if (r < 0) {
      r = -errno;
      cerr << "rbd-nbd: failed to set IO timeout: " << cpp_strerror(r)
           << std::endl;
      goto close_nbd;
    }
  }

  dout(10) << "ioctl setup complete for " << cfg->devpath << dendl;
  // 全部必要配置成功后发布设备号，保留打开的描述符供服务使用。
  nbd_index = index;
  return 0;

close_nbd:
  if (r < 0) {
    // 清除内核保存的套接字关联，再关闭本地设备描述符。
    ioctl(nbd, NBD_CLEAR_SOCK);
    cerr << "rbd-nbd: failed to map, status: " << cpp_strerror(-r) << std::endl;
  }
  close(nbd);
done:
  return r;
}

// 关闭控制通道并释放库对象，不影响单独传输块数据的连接。
static void netlink_cleanup(struct nl_sock *sock)
{
  // 未取得套接字时没有需要回收的资源。
  if (!sock)
    return;

  nl_close(sock);
  nl_socket_free(sock);
}

// 建立通用控制连接并通过输出参数返回内核分配的协议族编号。
static struct nl_sock *netlink_init(int *id)
{
  struct nl_sock *sock;
  int ret;

  // 分配失败时直接返回空指针，由各操作决定是否回退。
  sock = nl_socket_alloc();
  if (!sock) {
    cerr << "rbd-nbd: Could not allocate netlink socket." << std::endl;
    return NULL;
  }

  // 连接通用协议失败时只释放已分配的库对象。
  ret = genl_connect(sock);
  if (ret < 0) {
    cerr << "rbd-nbd: Could not connect netlink socket. Error " << ret
         << std::endl;
    goto free_sock;
  }

  // 运行时查询块设备协议族，失败时还需关闭已经连通的套接字。
  *id = genl_ctrl_resolve(sock, "nbd");
  if (*id < 0)
    //  nbd netlink interface not supported.
    goto close_sock;

  // 成功后控制套接字由调用者负责关闭。
  return sock;

close_sock:
  nl_close(sock);
free_sock:
  nl_socket_free(sock);
  return NULL;
}

// 请求内核按设备号断开连接，区分通道不可用和请求执行失败。
static int netlink_disconnect(int index)
{
  struct nl_sock *sock;
  struct nl_msg *msg;
  int ret, nl_id;

  // 为本次断开单独打开控制通道。
  sock = netlink_init(&nl_id);
  // 初始化失败才返回一，让上层尝试旧接口。
  if (!sock)
    // Try ioctl
    return 1;

  // 断开无需读取新设备号，使用通用回复处理器。
  nl_socket_modify_cb(sock, NL_CB_VALID, NL_CB_CUSTOM, genl_handle_msg, NULL);

  // 分配消息失败时只需回收控制套接字。
  msg = nlmsg_alloc();
  if (!msg) {
    cerr << "rbd-nbd: Could not allocate netlink message." << std::endl;
    goto free_sock;
  }

  // 写入断开命令头，构造失败时消息仍归本函数。
  if (!genlmsg_put(msg, NL_AUTO_PORT, NL_AUTO_SEQ, nl_id, 0, 0,
                   NBD_CMD_DISCONNECT, 0)) {
    cerr << "rbd-nbd: Could not setup message." << std::endl;
    goto nla_put_failure;
  }

  // 目标由设备编号确定，属性写入失败转到消息清理出口。
  NLA_PUT_U32(msg, NBD_ATTR_INDEX, index);

  // 同步发送会接管消息，返回后只需关闭控制通道。
  ret = nl_send_sync(sock, msg);
  netlink_cleanup(sock);
  // 已发送路径的错误统一映射为输入输出错误，不再尝试第二次断开。
  if (ret < 0) {
    cerr << "rbd-nbd: netlink disconnect failed: " << nl_geterror(-ret)
         << std::endl;
    return -EIO;
  }

  return 0;

nla_put_failure:
  // 仅在提交前构造失败时自行释放消息。
  nlmsg_free(msg);
free_sock:
  netlink_cleanup(sock);
  return -EIO;
}

// 将解除映射使用的设备路径转换为控制接口的编号。
static int netlink_disconnect_by_path(const std::string& devpath)
{
  int index;

  // 编号解析失败直接返回，不能对其他设备发出断开请求。
  index = parse_nbd_index(devpath);
  if (index < 0)
    return index;

  // 保留底层的成功、回退和失败三种结果。
  return netlink_disconnect(index);
}

// 在已有连接上只重设设备容量，保留原数据套接字。
static int netlink_resize(int nbd_index, const std::string& cookie,
                          uint64_t size)
{
  struct nl_sock *sock;
  struct nl_msg *msg;
  int nl_id, ret;

  // 重新打开短期控制通道，失败时由监听线程保留旧容量。
  sock = netlink_init(&nl_id);
  if (!sock) {
    derr << __func__ << ": netlink interface not supported" << dendl;
    return -EINVAL;
  }

  // 调整容量无需解析设备分配回包。
  nl_socket_modify_cb(sock, NL_CB_VALID, NL_CB_CUSTOM, genl_handle_msg, NULL);

  // 构造新的控制消息，分配失败跳过消息释放。
  msg = nlmsg_alloc();
  if (!msg) {
    derr << __func__ << ": could not allocate netlink message" << dendl;
    goto free_sock;
  }

  // 使用重配置命令修改已有设备，组头失败时释放未发送消息。
  if (!genlmsg_put(msg, NL_AUTO_PORT, NL_AUTO_SEQ, nl_id, 0, 0,
                   NBD_CMD_RECONFIGURE, 0)) {
    derr << __func__ << ": could not setup netlink message" << dendl;
    goto free_msg;
  }

  // 设备编号按 32 位传递，新容量按 64 位字节数传递。
  NLA_PUT_U32(msg, NBD_ATTR_INDEX, nbd_index);
  NLA_PUT_U64(msg, NBD_ATTR_SIZE_BYTES, size);
  // 只有已有标识时才将其随重配置请求提交。
  if (!cookie.empty())
    NLA_PUT_STRING(msg, NBD_ATTR_BACKEND_IDENTIFIER, cookie.c_str());

  // 等待内核处理结果，消息由同步发送接口回收。
  ret = nl_send_sync(sock, msg);
  // 发送失败只清理套接字，不重复释放已移交的消息。
  if (ret < 0) {
    derr << __func__ << ": netlink resize failed: " << nl_geterror(ret)
         << dendl;
    goto free_sock;
  }

  netlink_cleanup(sock);
  dout(10) << "netlink resize complete for nbd" << nbd_index << dendl;
  return 0;

nla_put_failure:
free_msg:
  // 组头或填充属性失败时仍由本地持有消息。
  nlmsg_free(msg);
free_sock:
  netlink_cleanup(sock);
  return -EIO;
}

// 新建连接的回复回调负责把实际分配的设备号交回映射流程。
static int netlink_connect_cb(struct nl_msg *msg, void *arg)
{
  // 取出通用消息头以定位后续属性区。
  struct genlmsghdr *gnlh = (struct genlmsghdr *)nlmsg_data(nlmsg_hdr(msg));
  Config *cfg = (Config *)arg;
  // 按协议属性编号索引，额外保留零号槽位。
  struct nlattr *msg_attr[NBD_ATTR_MAX + 1];
  uint32_t index;
  int ret;

  // 将属性区解析为索引表，解析失败不能继续确定设备。
  ret = nla_parse(msg_attr, NBD_ATTR_MAX, genlmsg_attrdata(gnlh, 0),
                  genlmsg_attrlen(gnlh, 0), NULL);
  if (ret) {
    cerr << "rbd-nbd: Unsupported netlink reply" << std::endl;
    return -NLE_MSGTYPE_NOSUPPORT;
  }

  // 缺失设备号时即使收到回包也无法定位新映射。
  if (!msg_attr[NBD_ATTR_INDEX]) {
    cerr << "rbd-nbd: netlink connect reply missing device index." << std::endl;
    return -NLE_MSGTYPE_NOSUPPORT;
  }

  // 同一编号既用于打开设备节点，也用于后续控制消息。
  index = nla_get_u32(msg_attr[NBD_ATTR_INDEX]);
  cfg->devpath = "/dev/nbd" + stringify(index);
  nbd_index = index;

  return NL_OK;
}

// 构造新建或重接消息，把数据套接字和设备能力一起交给内核。
static int netlink_connect(Config *cfg, struct nl_sock *sock, int nl_id, int fd,
                           uint64_t size, uint64_t flags, bool reconnect)
{
  struct nlattr *sock_attr;
  struct nlattr *sock_opt;
  struct nl_msg *msg;
  int ret;

  // 重接已有目标时沿用指定编号，只需通用回复处理器。
  if (reconnect) {
    dout(10) << "netlink try reconnect for " << cfg->devpath << dendl;

    nl_socket_modify_cb(sock, NL_CB_VALID, NL_CB_CUSTOM, genl_handle_msg, NULL);
  } else {
    // 新建时让回调把内核实际选择的设备路径写回配置。
    nl_socket_modify_cb(sock, NL_CB_VALID, NL_CB_CUSTOM, netlink_connect_cb,
                        cfg);
  }

  // 分配消息失败直接报告内存不足，控制套接字由上层回收。
  msg = nlmsg_alloc();
  if (!msg) {
    cerr << "rbd-nbd: Could not allocate netlink message." << std::endl;
    return -ENOMEM;
  }

  // 重接用重配置替换已有连接，新映射则请求建立连接。
  if (!genlmsg_put(msg, NL_AUTO_PORT, NL_AUTO_SEQ, nl_id, 0, 0,
                   reconnect ? NBD_CMD_RECONFIGURE : NBD_CMD_CONNECT, 0)) {
    cerr << "rbd-nbd: Could not setup message." << std::endl;
    goto free_msg;
  }

  // 未指定路径时省略编号属性，允许内核分配设备。
  if (!cfg->devpath.empty()) {
    ret = parse_nbd_index(cfg->devpath);
    // 路径无效时放弃尚未发送的消息。
    if (ret < 0)
      goto free_msg;

    // 指定路径时发送其数字编号。
    NLA_PUT_U32(msg, NBD_ATTR_INDEX, ret);
    // 重接没有分配设备的回调，直接保存请求中的编号。
    if (reconnect) {
      nbd_index = ret;
    }
  }

  // 仅显式配置时才覆盖内核的请求超时秒数。
  if (cfg->io_timeout >= 0)
    NLA_PUT_U64(msg, NBD_ATTR_TIMEOUT, cfg->io_timeout);

  // 容量按字节传递，这条路径固定使用 512 字节逻辑块。
  NLA_PUT_U64(msg, NBD_ATTR_SIZE_BYTES, size);
  NLA_PUT_U64(msg, NBD_ATTR_BLOCK_SIZE_BYTES, RBD_NBD_BLKSIZE);
  // 传入服务支持的操作以及连接失效后等待重接的秒数。
  NLA_PUT_U64(msg, NBD_ATTR_SERVER_FLAGS, flags);
  NLA_PUT_U64(msg, NBD_ATTR_DEAD_CONN_TIMEOUT, cfg->reattach_timeout);
  // 兼容未提供后端标识的连接，空串时省略该属性。
  if (!cfg->cookie.empty())
    NLA_PUT_STRING(msg, NBD_ATTR_BACKEND_IDENTIFIER, cfg->cookie.c_str());

  // 先创建套接字列表的外层属性，失败则放弃整个消息。
  sock_attr = nla_nest_start(msg, NBD_ATTR_SOCKETS);
  if (!sock_attr) {
    cerr << "rbd-nbd: Could not init sockets in netlink message." << std::endl;
    goto free_msg;
  }

  // 列表内再建立单个套接字条目，当前连接只提供一项。
  sock_opt = nla_nest_start(msg, NBD_SOCK_ITEM);
  if (!sock_opt) {
    cerr << "rbd-nbd: Could not init sock in netlink message." << std::endl;
    goto free_msg;
  }

  // 填入套接字对的内核端描述符，再从内到外封闭嵌套属性。
  NLA_PUT_U32(msg, NBD_SOCK_FD, fd);
  nla_nest_end(msg, sock_opt);
  nla_nest_end(msg, sock_attr);

  // 同步发送并处理回复，发送接口接管消息所有权。
  ret = nl_send_sync(sock, msg);
  // 请求执行失败向上传递负值，避免误入旧接口重试。
  if (ret < 0) {
    cerr << "rbd-nbd: netlink connect failed: " << nl_geterror(ret)
         << std::endl;
    return -EIO;
  }

  dout(10) << "netlink connect complete for " << cfg->devpath << dendl;
  return 0;

nla_put_failure:
free_msg:
  // 未提交时由构造方释放不完整的消息。
  nlmsg_free(msg);
  return -EIO;
}

// 尝试通过控制消息建连，成功后再打开实际块设备供后续操作。
static int try_netlink_setup(Config *cfg, int fd, uint64_t size, uint64_t flags,
                             bool reconnect)
{
  struct nl_sock *sock;
  int nl_id, ret;

  // 先取得协议族编号，初始化失败用正值提示可回退。
  sock = netlink_init(&nl_id);
  if (!sock) {
    cerr << "rbd-nbd: Netlink interface not supported. Using ioctl interface."
         << std::endl;
    return 1;
  }

  dout(10) << "netlink interface supported." << dendl;

  // 提交连接参数后即可释放控制套接字，数据仍走套接字对。
  ret = netlink_connect(cfg, sock, nl_id, fd, size, flags, reconnect);
  netlink_cleanup(sock);

  // 建连失败直接返回，不能把请求错误当成接口不可用。
  if (ret != 0)
    return ret;

  // 按回填的路径打开设备，此时内核建连步骤已成功。
  nbd = open(cfg->devpath.c_str(), O_RDWR);
  // 打开失败直接返回负值，此处没有显式发送断开消息。
  if (nbd < 0) {
    cerr << "rbd-nbd: failed to open device: " << cfg->devpath << std::endl;
    return nbd;
  }

  return 0;
}

// 同步运行设备钩子并把非零退出状态转换为负值。
static int run_quiesce_hook(const std::string &quiesce_hook,
                            const std::string &devpath,
                            const std::string &command) {
  dout(10) << __func__ << ": " << quiesce_hook << " " << devpath << " "
           << command << dendl;

  // 关闭子进程标准输入，输出和错误使用管道。
  SubProcess hook(quiesce_hook.c_str(), SubProcess::CLOSE, SubProcess::PIPE,
                  SubProcess::PIPE);
  // 将设备路径和静默或恢复动作作为两个独立参数传入。
  hook.add_cmd_args(devpath.c_str(), command.c_str(), NULL);
  bufferlist err;
  // 启动失败时保留原负值，无需等待子进程。
  int r = hook.spawn();
  if (r < 0) {
    err.append("subprocess spawn failed");
  } else {
    // 等待退出前最多读取 16384 字节的标准错误内容。
    err.read_fd(hook.get_stderr(), 16384);
    // 取得子进程退出状态，正值取反以符合静默完成接口的失败约定。
    r = hook.join();
    if (r > 0) {
      r = -r;
    }
  }
  if (r < 0) {
    derr << __func__ << ": " << quiesce_hook << " " << devpath << " "
         << command << " failed: " << err.to_str() << dendl;
  } else {
    dout(10) << " succeeded: " << err.to_str() << dendl;
  }

  return r;
}

// 把中断和终止信号转交读线程，由收发循环负责收尾。
static void handle_signal(int signum)
{
  ceph_assert(signum == SIGINT || signum == SIGTERM);
  derr << "*** Got signal " << sig_str(signum) << " ***" << dendl;

  dout(20) << __func__ << ": " << "notifying terminate" << dendl;

  // 信号回调依赖启动阶段已建立的事件通道。
  ceph_assert(terminate_event_sock.is_valid());
  // 唤醒轮询中的读线程，不在此处直接销毁镜像。
  terminate_event_sock.notify();
}

// 创建服务并在终止事件就绪后接入异步信号处理。
static NBDServer *start_server(int fd, librbd::Image& image, Config *cfg)
{
  NBDServer *server;

  // 借用外层镜像与配置，返回的服务由映射函数销毁。
  server = new NBDServer(fd, image, cfg);
  // 先启动收发线程，使内核接入后即可提交请求。
  server->start();

  // 初始化信号分派，重载信号与一次性退出信号分别注册。
  init_async_signal_handler();
  register_async_signal_handler(SIGHUP, sighup_handler);
  register_async_signal_handler_oneshot(SIGINT, handle_signal);
  register_async_signal_handler_oneshot(SIGTERM, handle_signal);

  return server;
}

// 在映射准备好后进入服务等待，断开时撤销信号处理。
static void run_server(Preforker& forker, NBDServer *server, bool netlink_used)
{
  // 后台运行时完成派生后的初始化并通知等待中的父进程。
  if (g_conf()->daemonize) {
    global_init_postfork_finish(g_ceph_context);
    forker.daemonize();
  }

  // 控制消息已启动连接，主线程只需等待读线程报告断开。
  if (netlink_used)
    server->wait_for_disconnect();
  else
    // 旧接口需要在此发起阻塞的设备服务调用。
    ioctl(nbd, NBD_DO_IT);

  // 返回后先注销各信号回调，再停止异步信号处理。
  unregister_async_signal_handler(SIGHUP, sighup_handler);
  unregister_async_signal_handler(SIGINT, handle_signal);
  unregister_async_signal_handler(SIGTERM, handle_signal);
  shutdown_async_signal_handler();
}

// Eventually it should be removed when pidfd_open is widely supported.

// 缺少进程描述符支持时，每半秒检查一次目标进程是否仍存在。
static int wait_for_terminate_legacy(int pid, int timeout)
{
  // 首次立即检查，之后每轮休眠半秒直到达到时间上限。
  for (int i = 0; ; i++) {
    // 零号信号只探测进程状态，不重复发送终止信号。
    if (kill(pid, 0) == -1) {
      // 仅进程不存在视为退出成功，其他失败保留系统错误号。
      if (errno == ESRCH) {
        return 0;
      }
      int r = -errno;
      cerr << "rbd-nbd: kill(" << pid << ", 0) failed: "
           << cpp_strerror(r) << std::endl;
      return r;
    }
    // 将秒数换算为半秒间隔数，零超时仍会探测一次。
    if (i >= timeout * 2) {
      break;
    }
    // 每次等待五十万微秒，超出轮数后报告超时。
    usleep(500000);
  }

  cerr << "rbd-nbd: waiting for process exit timed out" << std::endl;
  return -ETIMEDOUT;
}

// Eventually it should be replaced with glibc' pidfd_open
// when it is widely available.

// 有系统调用号时直接打开进程描述符，否则以未实现错误触发轮询回退。
#ifdef __NR_pidfd_open
static int pidfd_open(pid_t pid, unsigned int flags)
{
  return syscall(__NR_pidfd_open, pid, flags);
}
#else
static int pidfd_open(pid_t pid, unsigned int flags)
{
  errno = ENOSYS;
  return -1;
}
#endif

// 在指定秒数内等待服务进程退出，优先监听进程描述符。
static int wait_for_terminate(int pid, int timeout)
{
  // 为当前进程实例取得可轮询的描述符。
  int fd = pidfd_open(pid, 0);
  if (fd == -1) {
    // 仅缺少系统调用支持时改用按进程号重复探测。
    if (errno == ENOSYS) {
      return wait_for_terminate_legacy(pid, timeout);
    }
    // 打开前进程已经退出也满足等待条件。
    if (errno == ESRCH) {
      return 0;
    }
    // 其他错误无法确认退出，直接传回调用方。
    int r = -errno;
    cerr << "rbd-nbd: pidfd_open(" << pid << ") failed: "
         << cpp_strerror(r) << std::endl;
    return r;
  }

  struct pollfd poll_fds[1];
  memset(poll_fds, 0, sizeof(struct pollfd));
  // 监听进程退出对应的可读事件。
  poll_fds[0].fd = fd;
  poll_fds[0].events = POLLIN;

  // 秒数换成毫秒传入轮询，失败时保留错误并跳转关闭描述符。
  int r = poll(poll_fds, 1, timeout * 1000);
  if (r == -1) {
    r = -errno;
    cerr << "rbd-nbd: failed to poll rbd-nbd process: " << cpp_strerror(r)
         << std::endl;
    goto done;
  } else {
    r = 0;
  }

  // 未出现可读事件就按超时处理，包括轮询返回零的情况。
  if ((poll_fds[0].revents & POLLIN) == 0) {
    cerr << "rbd-nbd: waiting for process exit timed out" << std::endl;
    r = -ETIMEDOUT;
  }

done:
  // 成功、超时和轮询失败都需释放进程描述符。
  close(fd);

  return r;
}

// 将指定镜像视图接到新建或重接的块设备，并管理服务直至退出。
static int do_map(int argc, const char *argv[], Config *cfg, bool reconnect)
{
  int r;

  // 集群、池和镜像句柄在服务及监听线程退出前都要保持有效。
  librados::Rados rados;
  librbd::RBD rbd;
  librados::IoCtx io_ctx;
  librbd::Image image;

  // 块层只读开关与协议能力标志分别传递。
  int read_only = 0;
  unsigned long flags;
  // 容量和块大小均以字节计，旧接口接收本机无符号长整型。
  unsigned long size;
  unsigned long blksize = RBD_NBD_BLKSIZE;
  // 优先通过控制消息建连，只有初始化不可用时才切换。
  bool use_netlink = true;

  // 下标零交给内核，下标一供服务收发请求和应答。
  int fd[2];

  librbd::image_info_t info;

  // 后台启动时父进程等待子进程完成映射准备。
  Preforker forker;
  NBDServer *server;

  auto args = argv_to_vec(argc, argv);
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  // 以客户端身份初始化守护进程环境，保留集群配置供后续连接复用。
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         CODE_ENVIRONMENT_DAEMON,
                         CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS);
  // 清空进程号文件配置，映射查找另从设备和进程信息取证。
  g_ceph_context->_conf.set_val_or_die("pid_file", "");

  // 需要后台运行时先派生进程，避免父子进程共用已建立的数据连接。
  if (global_init_prefork(g_ceph_context) >= 0) {
    std::string err;
    // 派生失败时尚未创建套接字和镜像资源，可直接返回。
    r = forker.prefork(err);
    if (r < 0) {
      cerr << err << std::endl;
      return r;
    }
    // 父进程只等待启动结果，失败统一报告设备不可用。
    if (forker.is_parent()) {
      if (forker.parent_wait(err) != 0) {
        return -ENXIO;
      }
      return 0;
    }
    // 子进程继续完成派生后的初始化。
    global_init_postfork_start(g_ceph_context);
  }

  // 完成公共运行环境设置并切换到配置的工作目录。
  common_init_finish(g_ceph_context);
  global_init_chdir(g_ceph_context);

  // 创建本地双向流，失败时没有套接字需要关闭。
  if (socketpair(AF_UNIX, SOCK_STREAM, 0, fd) == -1) {
    r = -errno;
    goto close_ret;
  }

  // 用已有配置初始化集群客户端，自此失败需回收套接字对。
  r = rados.init_with_context(g_ceph_context);
  if (r < 0)
    goto close_fd;

  // 先连接集群，再为目标池创建访问上下文。
  r = rados.connect();
  if (r < 0)
    goto close_fd;

  // 指定池无法打开时停止映射，不尝试其他池。
  r = rados.ioctx_create(cfg->poolname.c_str(), io_ctx);
  if (r < 0)
    goto close_fd;

  // 在镜像查找之前设置命名空间，避免打开同池的同名镜像。
  io_ctx.set_namespace(cfg->nsname);

  // 先按名称打开镜像，快照选择和加密加载都依赖此句柄。
  r = rbd.open(io_ctx, image, cfg->imgname.c_str());
  if (r < 0)
    goto close_fd;

  // 要求独占时必须先成功取得镜像锁，失败不能降级成共享映射。
  if (cfg->exclusive) {
    r = image.lock_acquire(RBD_LOCK_MODE_EXCLUSIVE);
    if (r < 0) {
      cerr << "rbd-nbd: failed to acquire exclusive lock: " << cpp_strerror(r)
           << std::endl;
      goto close_fd;
    }
  }

  // 显式编号优先定位快照，失败时不退回镜像当前版本。
  if (cfg->snapid != CEPH_NOSNAP) {
    r = image.snap_set_by_id(cfg->snapid);
    if (r < 0) {
      cerr << "rbd-nbd: failed to set snap id: " << cpp_strerror(r)
           << std::endl;
      goto close_fd;
    }
  // 未给编号而指定名称时切换到对应快照，失败同样撤销映射。
  } else if (!cfg->snapname.empty()) {
    r = image.snap_set(cfg->snapname.c_str());
    if (r < 0) {
      cerr << "rbd-nbd: failed to set snap name: " << cpp_strerror(r)
           << std::endl;
      goto close_fd;
    }
  }

  // 有加密参数时先加载各层选项，再读取对外可见的镜像容量。
  if (!cfg->encryption_formats.empty()) {
    EncryptionOptions encryption_options;
    // 为各层规格预留空间，选项由局部对象统一清理。
    encryption_options.specs.reserve(cfg->encryption_formats.size());

    // 格式与口令路径已校验等长，按相同下标逐项构造。
    for (size_t i = 0; i < cfg->encryption_formats.size(); ++i) {
      // 以二进制方式读取口令文件，不按空白拆分。
      std::ifstream file(cfg->encryption_passphrase_files[i],
                         std::ios::in | std::ios::binary);
      // 任一文件打不开就退出，离开作用域会清理此前构造的选项。
      if (file.fail()) {
        r = -errno;
        std::cerr << "rbd-nbd: unable to open passphrase file '"
                  << cfg->encryption_passphrase_files[i] << "': "
                  << cpp_strerror(r) << std::endl;
        goto close_fd;
      }
      // 读取整个文件内容，末尾换行也属于口令字节。
      std::string passphrase((std::istreambuf_iterator<char>(file)),
                             std::istreambuf_iterator<char>());
      file.close();

      // 按指定格式构造匹配的选项，记录实际结构大小供库校验。
      switch (cfg->encryption_formats[i]) {
      case RBD_ENCRYPTION_FORMAT_LUKS: {
        // 通用格式让库识别具体版本，口令移入选项对象。
        auto opts = new librbd::encryption_luks_format_options_t{
            std::move(passphrase)};
        encryption_options.specs.push_back(
            {RBD_ENCRYPTION_FORMAT_LUKS, opts, sizeof(*opts)});
        break;
      }
      case RBD_ENCRYPTION_FORMAT_LUKS1: {
        // 指定第一版时使用对应的口令字段和格式标签。
        auto opts = new librbd::encryption_luks1_format_options_t{
            .passphrase = std::move(passphrase)};
        encryption_options.specs.push_back(
            {RBD_ENCRYPTION_FORMAT_LUKS1, opts, sizeof(*opts)});
        break;
      }
      case RBD_ENCRYPTION_FORMAT_LUKS2: {
        // 指定第二版时保存第二版结构及其长度。
        auto opts = new librbd::encryption_luks2_format_options_t{
            .passphrase = std::move(passphrase)};
        encryption_options.specs.push_back(
            {RBD_ENCRYPTION_FORMAT_LUKS2, opts, sizeof(*opts)});
        break;
      }
      // 参数解析已限制格式集合，其他枚举值违反内部约定。
      default:
        ceph_abort();
      }
    }

    // 一次提交按序构造的所有规格，返回后局部选项即可清理。
    r = image.encryption_load2(encryption_options.specs.data(),
                               encryption_options.specs.size());
    // 加载失败不能继续用未解锁的视图提供块服务。
    if (r != 0) {
      cerr << "rbd-nbd: failed to load encryption: " << cpp_strerror(r)
           << std::endl;
      goto close_fd;
    }

    // luks2 block size can vary upto 4096, while luks1 always uses 512
    // currently we don't have an rbd API for querying the loaded encryption
    // 这个局部块大小只传给旧接口，控制消息仍使用基本扇区大小。
    blksize = 4096;
  }

  // 在选定快照和加载加密后获取当前视图的容量。
  r = image.stat(info, sizeof(info));
  if (r < 0)
    goto close_fd;

  // 默认声明支持刷新，内核才能向服务提交刷新请求。
  flags = NBD_FLAG_SEND_FLUSH | NBD_FLAG_HAS_FLAGS;
  // 除非显式禁用，否则也声明支持按区间丢弃。
  if (!cfg->notrim) {
    flags |= NBD_FLAG_SEND_TRIM;
  }
  // 只读判断检查快照名和显式只读选项，单独指定快照编号不会命中此条件。
  if (!cfg->snapname.empty() || cfg->readonly) {
    flags |= NBD_FLAG_READ_ONLY;
    // 协议标志之外还要把只读值交给块层设置。
    read_only = 1;
  }

  // 缩窄到本机容量类型之前拒绝无法表示的大镜像。
  if (info.size > ULONG_MAX) {
    r = -EFBIG;
    cerr << "rbd-nbd: image is too large (" << byte_u_t(info.size)
         << ", max is " << byte_u_t(ULONG_MAX) << ")" << std::endl;
    goto close_fd;
  }

  // 校验通过才保存设备初始化所需的字节数。
  size = info.size;

  // 确认内核模块可用后才启动服务，失败仍只需回收连接资源。
  r = load_module(cfg);
  if (r < 0)
    goto close_fd;

  // 先让服务监听第二端，内核绑定第一端后即可收发请求。
  server = start_server(fd[1], image, cfg);

  // generate when the cookie is not supplied at CLI
  // 新建且未指定标识时生成随机值，重接不能自行更换标识。
  if (!reconnect && cfg->cookie.empty()) {
    uuid_d uuid_gen;
    uuid_gen.generate_random();
    cfg->cookie = uuid_gen.to_string();
  }
  // 把第一端和镜像容量交给内核，重接标志决定使用哪种命令。
  r = try_netlink_setup(cfg, fd[0], size, flags, reconnect);
  // 负值表示设置失败，回收已经启动的线程。
  if (r < 0) {
    goto free_server;
  // 只有返回一才允许切换到旧接口。
  } else if (r == 1) {
    use_netlink = false;
  }

  if (!use_netlink) {
    // 回退时显式传入本地选定的逻辑块大小。
    r = try_ioctl_setup(cfg, fd[0], size, blksize, flags);
    if (r < 0)
      goto free_server;
  }

  // 用最终设备号复查容量，失败时已持有设备，需先解除关联。
  r = check_device_size(nbd_index, size);
  if (r < 0)
    goto close_nbd;

  // 将此前计算的只读状态应用到块层，设置失败同样撤销映射。
  r = ioctl(nbd, BLKROSET, (unsigned long) &read_only);
  if (r < 0) {
    r = -errno;
    goto close_nbd;
  }

  {
    // 监听上下文借用当前服务，正常路径在离开作用域前注销。
    NBDQuiesceWatchCtx quiesce_watch_ctx(server);
    // 只有启用静默时才注册监听并取得后续完成通知所需的句柄。
    if (cfg->quiesce) {
      r = image.quiesce_watch(&quiesce_watch_ctx,
                              &server->quiesce_watch_handle);
      // 无法注册所需的静默服务时中止映射。
      if (r < 0) {
        goto close_nbd;
      }
    }

    uint64_t handle;

    // 以初始容量和实际控制接口创建更新线程，保存重配置所需的标识。
    NBDWatchCtx watch_ctx(nbd, nbd_index, use_netlink, io_ctx, image,
                          info.size, cfg->cookie);
    // 注册镜像变更监听，后续更新由工作线程重新查询容量。
    r = image.update_watch(&watch_ctx, &handle);
    // 注册失败直接进入设备清理，跳过下方正常路径的监听注销。
    if (r < 0)
      goto close_nbd;

    std::string cookie;
    // 控制消息方式建连后回读内核标识，允许内核未提供该属性。
    if (use_netlink) {
      cookie = get_cookie(cfg->devpath);
      ceph_assert(cookie == cfg->cookie || cookie.empty());
    }
    if (cfg->show_cookie && !cookie.empty()) {
      cout << cfg->devpath << " " << cookie << std::endl;
    } else {
      cout << cfg->devpath << std::endl;
    }

    // 服务准备好后等待断开，期间两个栈上监听对象持续有效。
    run_server(forker, server, use_netlink);

    // 正常退出时先撤销可选的静默监听，核对注销结果。
    if (cfg->quiesce) {
      r = image.quiesce_unwatch(server->quiesce_watch_handle);
      ceph_assert(r == 0);
    }

    // 再撤销更新监听，离开作用域时析构会等待更新线程退出。
    r = image.update_unwatch(handle);
    ceph_assert(r == 0);
  }

close_nbd:
  // 仅失败回滚需要主动解除设备关联，正常退出已结束服务等待。
  if (r < 0) {
    if (use_netlink) {
      // 按建连时记录的编号请求内核断开。
      netlink_disconnect(nbd_index);
    } else {
      // 旧接口直接清除先前绑定的数据套接字。
      ioctl(nbd, NBD_CLEAR_SOCK);
      cerr << "rbd-nbd: failed to map, status: " << cpp_strerror(-r)
	   << std::endl;
    }
  }
  // 服务配置阶段打开的块设备在此关闭。
  close(nbd);
free_server:
  // 服务析构会通知读线程并等待工作线程结束。
  delete server;
close_fd:
  // 线程不再访问数据流后关闭套接字对的两端。
  close(fd[0]);
  close(fd[1]);
close_ret:
  // 先关闭镜像，再释放池上下文和集群连接。
  image.close();
  io_ctx.close();
  rados.shutdown();

  // 将最终结果折算为进程退出状态交给派生管理器。
  forker.exit(r < 0 ? EXIT_FAILURE : 0);
  // Unreachable;
  return r;
}

// 分离时只终止已定位的服务进程，保留重新接入的机会。
static int do_detach(Config *cfg)
{
  // 向目标服务发送终止信号，交由其事件通道唤醒读线程。
  int r = kill(cfg->pid, SIGTERM);
  // 信号发送失败直接返回，不等待未确认收到请求的进程。
  if (r == -1) {
    r = -errno;
    cerr << "rbd-nbd: failed to terminate " << cfg->pid << ": "
         << cpp_strerror(r) << std::endl;
    return r;
  }

  // 信号送出后还要等待进程退出，超时会传给调用方。
  return wait_for_terminate(cfg->pid, cfg->reattach_timeout);
}

// 解除映射先断开内核设备，已知服务进程时再等待它退出。
static int do_unmap(Config *cfg)
{
  /*
   * The netlink disconnect call supports devices setup with netlink or ioctl,
   * so we always try that first.
   */
  // 按路径解析设备号后尝试通用断开命令。
  int r = netlink_disconnect_by_path(cfg->devpath);
  // 请求本身失败时直接返回，避免对同一设备重复断开。
  if (r < 0) {
    return r;
  }

  // 控制通道不可用时才打开目标设备走旧接口。
  if (r == 1) {
    int nbd = open(cfg->devpath.c_str(), O_RDWR);
    // 打开失败时无法发送断开请求。
    if (nbd < 0) {
      cerr << "rbd-nbd: failed to open device: " << cfg->devpath << std::endl;
      return nbd;
    }

    // 直接对设备发出断开命令，结果保留到描述符关闭后再判断。
    r = ioctl(nbd, NBD_DISCONNECT);
    if (r < 0) {
      cerr << "rbd-nbd: the device is not used" << std::endl;
    }

    // 即使断开失败也要释放本次临时打开的设备。
    close(nbd);

    // 旧接口失败时不再等待服务进程。
    if (r < 0) {
      return r;
    }
  }

  // 已定位服务时额外等待其退出，但下方固定返回成功，不传播等待错误。
  if (cfg->pid > 0) {
    r = wait_for_terminate(cfg->pid, cfg->reattach_timeout);
  }

  return 0;
}

// 从镜像描述中分离池、命名空间、镜像和可选快照名。
static int parse_imgpath(const std::string &imgpath, Config *cfg,
                         std::ostream *err_msg) {
  // 四个捕获组依次对应上述字段，池和命名空间可以省略。
  std::regex pattern("^(?:([^/]+)/(?:([^/@]+)/)?)?([^@]+)(?:@([^/@]+))?$");
  std::smatch match;
  // 整串不匹配时拒绝继续，避免仅凭部分路径选择镜像。
  if (!std::regex_match(imgpath, match, pattern)) {
    std::cerr << "rbd-nbd: invalid spec '" << imgpath << "'" << std::endl;
    return -EINVAL;
  }

  // 只有显式池名才覆盖配置中的默认池。
  if (match[1].matched) {
    cfg->poolname = match[1];
  }

  // 存在命名空间段时才改变池内查找范围。
  if (match[2].matched) {
    cfg->nsname = match[2];
  }

  // 第三组是打开镜像所需的名称。
  cfg->imgname = match[3];

  // 快照名单独保存，后续还要排除与编号同时指定的情况。
  if (match[4].matched)
    cfg->snapname = match[4];

  return 0;
}

static int do_list_mapped_devices(const std::string &format, bool pretty_format)
{
  bool should_print = false;
  std::unique_ptr<ceph::Formatter> f;
  TextTable tbl;

  if (format == "json") {
    f.reset(new JSONFormatter(pretty_format));
  } else if (format == "xml") {
    f.reset(new XMLFormatter(pretty_format));
  } else if (!format.empty() && format != "plain") {
    std::cerr << "rbd-nbd: invalid output format: " << format << std::endl;
    return -EINVAL;
  }

  if (f) {
    f->open_array_section("devices");
  } else {
    tbl.define_column("id", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("pool", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("namespace", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("image", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("snap", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("device", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("cookie", TextTable::LEFT, TextTable::LEFT);
  }

  Config cfg;
  NBDListIterator it;
  while (it.get(&cfg)) {
    std::string snap = (cfg.snapid != CEPH_NOSNAP ?
        "@" + std::to_string(cfg.snapid) : cfg.snapname);
    if (f) {
      f->open_object_section("device");
      f->dump_int("id", cfg.pid);
      f->dump_string("pool", cfg.poolname);
      f->dump_string("namespace", cfg.nsname);
      f->dump_string("image", cfg.imgname);
      f->dump_string("snap", snap);
      f->dump_string("device", cfg.devpath);
      f->dump_string("cookie", cfg.cookie);
      f->close_section();
    } else {
      should_print = true;
      tbl << cfg.pid << cfg.poolname << cfg.nsname << cfg.imgname
          << (snap.empty() ? "-" : snap) << cfg.devpath << cfg.cookie
	  << TextTable::endrow;
    }
  }

  if (f) {
    f->close_section(); // devices
    f->flush(std::cout);
  }
  if (should_print) {
    std::cout << tbl;
  }
  return 0;
}

// 按镜像身份查找映射，重接检查可排除调用进程自身。
static bool find_mapped_dev_by_spec(Config *cfg, int skip_pid=-1) {
  Config c;
  NBDListIterator it;
  // 逐项比较池、命名空间、镜像及两种快照选择信息。
  while (it.get(&c)) {
    // 指定设备时还要求路径相同，避免把其他设备上的同镜像映射视为目标。
    if (c.pid != skip_pid &&
        c.poolname == cfg->poolname && c.nsname == cfg->nsname &&
        c.imgname == cfg->imgname && c.snapname == cfg->snapname &&
        (cfg->devpath.empty() || c.devpath == cfg->devpath) &&
        c.snapid == cfg->snapid) {
      // 命中后用现有服务配置覆盖查询参数，带回进程号和真实路径。
      *cfg = c;
      return true;
    }
  }
  return false;
}

// 根据设备路径从现有映射反查服务进程。
static int find_proc_by_dev(Config *cfg) {
  Config c;
  NBDListIterator it;
  // 扫描到首个路径相同的配置就返回，找不到则保留输入参数。
  while (it.get(&c)) {
    if (c.devpath == cfg->devpath) {
      *cfg = c;
      return true;
    }
  }
  return false;
}

// 先解析公共客户端配置，再校验各命令所需的设备和镜像参数。
static int parse_args(vector<const char*>& args, std::ostream *err_msg,
                      Config *cfg) {
  std::string conf_file_list;
  std::string cluster;
  // 提前取出客户端身份、集群和配置文件列表，确定默认池的配置来源。
  CephInitParameters iparams = ceph_argparse_early_args(
          args, CEPH_ENTITY_TYPE_CLIENT, &cluster, &conf_file_list);

  // 使用局部配置对象，使扫描其他进程时也能按其启动参数解析。
  ConfigProxy config{false};
  config->name = iparams.name;
  config->cluster = cluster;

  // 显式指定配置文件时使用给定列表，否则查找默认配置。
  if (!conf_file_list.empty()) {
    config.parse_config_files(conf_file_list.c_str(), nullptr, 0);
  } else {
    config.parse_config_files(nullptr, nullptr, 0);
  }
  // 依次应用环境变量和命令行选项，再取默认镜像池。
  config.parse_env(CEPH_ENTITY_TYPE_CLIENT);
  config.parse_argv(args);
  cfg->poolname = config.get_val<std::string>("rbd_default_pool");

  std::vector<const char*>::iterator i;
  std::ostringstream err;
  std::string arg_value;
  long long snapid;

  // 已识别的选项会从参数序列移除，其他项留给后面的命令解析。
  for (i = args.begin(); i != args.end(); ) {
    if (ceph_argparse_flag(args, i, "-h", "--help", (char*)NULL)) {
      return HELP_INFO;
    } else if (ceph_argparse_flag(args, i, "-v", "--version", (char*)NULL)) {
      return VERSION_INFO;
    } else if (ceph_argparse_witharg(args, i, &cfg->devpath, "--device", (char *)NULL)) {
    } else if (ceph_argparse_witharg(args, i, &cfg->io_timeout, err,
                                     "--io-timeout", (char *)NULL)) {
      // 数值转换失败先返回解析错误，不用默认值掩盖错误输入。
      if (!err.str().empty()) {
        *err_msg << "rbd-nbd: " << err.str();
        return -EINVAL;
      }
      // 负值只用于内部表示未指定，命令行允许零秒。
      if (cfg->io_timeout < 0) {
        *err_msg << "rbd-nbd: Invalid argument for io-timeout!";
        return -EINVAL;
      }
    } else if (ceph_argparse_witharg(args, i, &cfg->nbds_max, err, "--nbds_max", (char *)NULL)) {
      // 设备数必须先成功转换为整数。
      if (!err.str().empty()) {
        *err_msg << "rbd-nbd: " << err.str();
        return -EINVAL;
      }
      // 设备数不能为负，零表示加载时不传此参数。
      if (cfg->nbds_max < 0) {
        *err_msg << "rbd-nbd: Invalid argument for nbds_max!";
        return -EINVAL;
      }
    } else if (ceph_argparse_witharg(args, i, &cfg->max_part, err, "--max_part", (char *)NULL)) {
      // 分区上限解析失败时不改变显式设置标志。
      if (!err.str().empty()) {
        *err_msg << "rbd-nbd: " << err.str();
        return -EINVAL;
      }
      // 模块参数只接受零到 255 的分区上限。
      if ((cfg->max_part < 0) || (cfg->max_part > 255)) {
        *err_msg << "rbd-nbd: Invalid argument for max_part(0~255)!";
        return -EINVAL;
      }
      // 记录用户明确给过选项，便于区分模块已加载时被忽略的设置。
      cfg->set_max_part = true;
    } else if (ceph_argparse_flag(args, i, "--quiesce", (char *)NULL)) {
      // 启用静默监听，单独指定钩子路径不会设置此标志。
      cfg->quiesce = true;
    } else if (ceph_argparse_witharg(args, i, &cfg->quiesce_hook,
                                     "--quiesce-hook", (char *)NULL)) {
    } else if (ceph_argparse_flag(args, i, "--read-only", (char *)NULL)) {
      // 记录显式只读要求，稍后与快照名共同决定设备标志。
      cfg->readonly = true;
    } else if (ceph_argparse_witharg(args, i, &cfg->reattach_timeout, err,
                                     "--reattach-timeout", (char *)NULL)) {
      // 重接期限解析失败时拒绝继续配置连接。
      if (!err.str().empty()) {
        *err_msg << "rbd-nbd: " << err.str();
        return -EINVAL;
      }
      // 重接时间按非负秒数传给内核，也供等待进程退出使用。
      if (cfg->reattach_timeout < 0) {
        *err_msg << "rbd-nbd: Invalid argument for reattach-timeout!";
        return -EINVAL;
      }
    } else if (ceph_argparse_flag(args, i, "--exclusive", (char *)NULL)) {
      // 要求映射前主动取得镜像独占锁。
      cfg->exclusive = true;
    } else if (ceph_argparse_flag(args, i, "--notrim", (char *)NULL)) {
      // 禁止向内核声明丢弃能力。
      cfg->notrim = true;
    } else if (ceph_argparse_witharg(args, i, &cfg->io_timeout, err,
                                     "--timeout", (char *)NULL)) {
      // 旧超时参数写入相同字段，转换失败仍视为无效输入。
      if (!err.str().empty()) {
        *err_msg << "rbd-nbd: " << err.str();
        return -EINVAL;
      }
      // 与新参数一样拒绝显式负值，合法输入只给出弃用提示。
      if (cfg->io_timeout < 0) {
        *err_msg << "rbd-nbd: Invalid argument for timeout!";
        return -EINVAL;
      }
      *err_msg << "rbd-nbd: --timeout is deprecated (use --io-timeout)";
    } else if (ceph_argparse_witharg(args, i, &cfg->format, err, "--format",
                                     (char *)NULL)) {
    } else if (ceph_argparse_flag(args, i, "--pretty-format", (char *)NULL)) {
      cfg->pretty_format = true;
    } else if (ceph_argparse_flag(args, i, "--try-netlink", (char *)NULL)) {
      // netlink used by default. option not required anymore.
      // accept for compatibility.
    } else if (ceph_argparse_flag(args, i, "--show-cookie", (char *)NULL)) {
      cfg->show_cookie = true;
    } else if (ceph_argparse_witharg(args, i, &cfg->cookie, "--cookie", (char *)NULL)) {
    } else if (ceph_argparse_witharg(args, i, &snapid, err,
                                     "--snap-id", (char *)NULL)) {
      // 快照编号先按有符号数解析，转换失败不写入配置。
      if (!err.str().empty()) {
        *err_msg << "rbd-nbd: " << err.str();
        return -EINVAL;
      }
      // 排除负值后再存入无符号编号，避免负数转换成大编号。
      if (snapid < 0) {
        *err_msg << "rbd-nbd: Invalid argument for snap-id!";
        return -EINVAL;
      }
      cfg->snapid = snapid;
    } else if (ceph_argparse_witharg(args, i, &arg_value,
                                     "--encryption-format", (char *)NULL)) {
      // 按出现顺序记录版本，允许不同层分别指定格式。
      if (arg_value == "luks1") {
        cfg->encryption_formats.push_back(RBD_ENCRYPTION_FORMAT_LUKS1);
      } else if (arg_value == "luks2") {
        cfg->encryption_formats.push_back(RBD_ENCRYPTION_FORMAT_LUKS2);
      } else if (arg_value == "luks") {
        cfg->encryption_formats.push_back(RBD_ENCRYPTION_FORMAT_LUKS);
      } else {
        // 未识别的格式不能交给后面的选项构造流程。
        *err_msg << "rbd-nbd: Invalid encryption format";
        return -EINVAL;
      }
    } else if (ceph_argparse_witharg(args, i, &arg_value,
                                     "--encryption-passphrase-file",
                                     (char *)NULL)) {
      // 路径顺序决定与格式的配对关系，此阶段不读取文件。
      cfg->encryption_passphrase_files.push_back(arg_value);
    } else {
      // 未被选项解析器消费的参数先保留，继续检查后面的选项。
      ++i;
    }
  }

  // 只提供口令文件时为每一项补上自动识别版本的通用格式。
  if (cfg->encryption_formats.empty() &&
      !cfg->encryption_passphrase_files.empty()) {
    cfg->encryption_formats.resize(cfg->encryption_passphrase_files.size(),
                                   RBD_ENCRYPTION_FORMAT_LUKS);
  }

  // 显式提供格式时必须逐一对应，避免加载阶段按下标越界。
  if (cfg->encryption_formats.size() != cfg->encryption_passphrase_files.size()) {
    *err_msg << "rbd-nbd: Encryption formats count does not match "
             << "passphrase files count";
    return -EINVAL;
  }

  Command cmd = None;
  // 取剩余首项作为命令，未知名称立即拒绝。
  if (args.begin() != args.end()) {
    if (strcmp(*args.begin(), "map") == 0) {
      cmd = Map;
    } else if (strcmp(*args.begin(), "unmap") == 0) {
      cmd = Unmap;
    } else if (strcmp(*args.begin(), "attach") == 0) {
      cmd = Attach;
    } else if (strcmp(*args.begin(), "detach") == 0) {
      cmd = Detach;
    } else if (strcmp(*args.begin(), "list-mapped") == 0) {
      cmd = List;
    } else {
      *err_msg << "rbd-nbd: unknown command: " <<  *args.begin();
      return -EINVAL;
    }
    // 消费命令名后只应剩下该操作需要的位置参数。
    args.erase(args.begin());
  }

  // 没有命令时不能仅凭已解析的选项推断操作。
  if (cmd == None) {
    *err_msg << "rbd-nbd: must specify command";
    return -EINVAL;
  }

  std::string cookie;
  switch (cmd) {
    case Attach:
      // 重接必须指定现有设备，不能请求自动分配。
      if (cfg->devpath.empty()) {
        *err_msg << "rbd-nbd: must specify device to attach";
        return -EINVAL;
      }
      // Allowing attach without --cookie option for kernel without
      // NBD_ATTR_BACKEND_IDENTIFIER support for compatibility
      // 从目标设备读取当前后端标识，决定是否要求调用者提供匹配值。
      cookie = get_cookie(cfg->devpath);
      // 内核返回非空标识时，缺失和不匹配都必须拒绝。
      if (!cookie.empty()) {
        if (cfg->cookie.empty()) {
          *err_msg << "rbd-nbd: must specify cookie to attach";
          return -EINVAL;
	} else if (cookie != cfg->cookie) {
          *err_msg << "rbd-nbd: cookie mismatch";
          return -EINVAL;
        }
      // 未读到内核标识时也不接受单方面提供的标识。
      } else if (!cfg->cookie.empty()) {
        *err_msg << "rbd-nbd: kernel does not have cookie support";
        return -EINVAL;
      }
      // 重接校验通过后继续复用新建映射的镜像解析规则。
      [[fallthrough]];
    case Map:
      // 新建与重接都必须提供镜像或快照描述。
      if (args.begin() == args.end()) {
        *err_msg << "rbd-nbd: must specify image-or-snap-spec";
        return -EINVAL;
      }
      // 解析失败时不允许以默认配置继续打开镜像。
      if (parse_imgpath(*args.begin(), cfg, err_msg) < 0) {
        return -EINVAL;
      }
      args.erase(args.begin());
      break;
    case Detach:
    case Unmap:
      // 分离和解除映射都要求提供一个可定位目标的位置参数。
      if (args.begin() == args.end()) {
        *err_msg << "rbd-nbd: must specify nbd device or image-or-snap-spec";
        return -EINVAL;
      }
      // 设备路径直接用于反查进程，其他输入按镜像描述解析。
      if (boost::starts_with(*args.begin(), "/dev/")) {
        cfg->devpath = *args.begin();
      } else {
        if (parse_imgpath(*args.begin(), cfg, err_msg) < 0) {
          return -EINVAL;
        }
      }
      args.erase(args.begin());
      break;
    default:
      //shut up gcc;
      break;
  }

  // 名称和编号不能同时选择快照，避免打开与查找使用不同身份。
  if (cfg->snapid != CEPH_NOSNAP && !cfg->snapname.empty()) {
    *err_msg << "rbd-nbd: use either snapname or snapid, not both";
    return -EINVAL;
  }

  // 命令要求的目标消费完后，任何剩余项都视为错误。
  if (args.begin() != args.end()) {
    *err_msg << "rbd-nbd: unknown args: " << *args.begin();
    return -EINVAL;
  }

  // 仅在所有校验通过后公布可执行的命令。
  cfg->command = cmd;
  return 0;
}

// 将校验后的命令分派给建连、分离和解除映射流程。
static int rbd_nbd(int argc, const char *argv[])
{
  int r;
  Config cfg;
  auto args = argv_to_vec(argc, argv);
  std::ostringstream err_msg;
  // 从原始参数副本解析配置，映射初始化仍使用原始参数。
  r = parse_args(args, &err_msg, &cfg);
  if (r == HELP_INFO) {
    usage();
    return 0;
  } else if (r == VERSION_INFO) {
    std::cout << pretty_version_to_str() << std::endl;
    return 0;
  // 解析失败直接返回，不触碰设备。
  } else if (r < 0) {
    cerr << err_msg.str() << std::endl;
    return r;
  }

  if (!err_msg.str().empty()) {
    cerr << err_msg.str() << std::endl;
  }

  switch (cfg.command) {
    case Attach:
      // 重接必须有指定路径，查重时跳过正在执行本命令的进程。
      ceph_assert(!cfg.devpath.empty());
      // 同一设备和镜像已有其他匹配进程时拒绝重接。
      if (find_mapped_dev_by_spec(&cfg, getpid())) {
        cerr << "rbd-nbd: " << cfg.devpath << " has process " << cfg.pid
             << " connected" << std::endl;
        return -EBUSY;
      }
      // 检查通过后与新映射共用镜像打开及服务启动流程。
      [[fallthrough]];
    case Map:
      // 空镜像名不能用于打开目标。
      if (cfg.imgname.empty()) {
        cerr << "rbd-nbd: image name was not specified" << std::endl;
        return -EINVAL;
      }

      // 只有接入命令传入重接标志，底层失败在这里归为参数错误。
      r = do_map(argc, argv, &cfg, cfg.command == Attach);
      if (r < 0)
        return -EINVAL;
      break;
    case Detach:
      // 按镜像分离时必须先查出设备及服务进程。
      if (cfg.devpath.empty()) {
        if (!find_mapped_dev_by_spec(&cfg)) {
          cerr << "rbd-nbd: " << cfg.image_spec() << " is not mapped"
               << std::endl;
          return -ENOENT;
        }
      // 按设备分离同样必须找到进程，否则没有发送信号的目标。
      } else if (!find_proc_by_dev(&cfg)) {
        cerr << "rbd-nbd: no process attached to " << cfg.devpath << " found"
             << std::endl;
        return -ENOENT;
      }
      // 给已核实的服务发送终止信号并等待退出。
      r = do_detach(&cfg);
      if (r < 0)
        return -EINVAL;
      break;
    case Unmap:
      // 按镜像解除映射需要先取得实际设备路径。
      if (cfg.devpath.empty()) {
        if (!find_mapped_dev_by_spec(&cfg)) {
          cerr << "rbd-nbd: " << cfg.image_spec() << " is not mapped"
               << std::endl;
          return -ENOENT;
        }
      // 已给设备路径时即使查不到进程也可直接请求内核断开。
      } else if (!find_proc_by_dev(&cfg)) {
        // still try to send disconnect to the device
      }
      // 断开失败在命令层统一转换为负的参数错误。
      r = do_unmap(&cfg);
      if (r < 0)
        return -EINVAL;
      break;
    case List:
      r = do_list_mapped_devices(cfg.format, cfg.pretty_format);
      if (r < 0)
        return -EINVAL;
      break;
    default:
      usage();
      break;
  }

  return 0;
}

// 将命令层的负错误码转换为进程失败状态。
int main(int argc, const char *argv[])
{
  // 完成参数解析和命令执行后只区分成功与失败。
  int r = rbd_nbd(argc, argv);
  if (r < 0) {
    return EXIT_FAILURE;
  }
  return 0;
}
