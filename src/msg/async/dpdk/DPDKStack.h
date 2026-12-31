// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 XSky <haomai@xsky.com>
 *
 * Author: Haomai Wang <haomaiwang@gmail.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#ifndef CEPH_MSG_DPDKSTACK_H
#define CEPH_MSG_DPDKSTACK_H

#include <functional>
#include <optional>

#include "common/ceph_context.h"

#include "msg/async/Stack.h"
#include "net.h"
#include "const.h"
#include "IP.h"
#include "Packet.h"
#include "dpdk_rte.h"

class interface;

template <typename Protocol>
class NativeConnectedSocketImpl;

// DPDKServerSocketImpl
// 将本线程的 TCP 监听队列暴露给异步消息接收端。
template <typename Protocol>
class DPDKServerSocketImpl : public ServerSocketImpl {
  // 持有协议监听器，排队的连接和监听事件号均归它管理。
  typename Protocol::listener _listener;
 public:
  // 记录地址类型和槽号，真正登记端口要再调用监听方法。
  DPDKServerSocketImpl(Protocol& proto, uint16_t port, const SocketOptions &opt,
		       int type, unsigned addr_slot);
  // 端口冲突返回负错误码，成功后才有可监听的事件号。
  int listen() {
    return _listener.listen();
  }
  // 每次最多移出一条连接，队列耗尽返回暂不可用。
  virtual int accept(ConnectedSocket *s, const SocketOptions &opts, entity_addr_t *out, Worker *w) override;
  // 丢弃待接连接并撤销端口和事件号。
  virtual void abort_accept() override;
  // 返回供本线程事件中心订阅的用户态描述符。
  virtual int fd() const override {
    return _listener.fd();
  }
  // 该后端忽略套接字优先级设置。
  virtual void set_priority(int sd, int prio, int domain) override {}
};

// NativeConnectedSocketImpl
// 在字节流套接字与用户态 TCP 的分片包之间转换。
template <typename Protocol>
class NativeConnectedSocketImpl : public ConnectedSocketImpl {
  // 持有连接句柄，收发和关闭最终都落到同一 TCP 控制块。
  typename Protocol::connection _conn;
  // 指向当前接收包中下一片的下标。
  uint32_t _cur_frag = 0;
  // 下一片相对包首的字节偏移，供共享切片使用。
  uint32_t _cur_off = 0;
  // 保留尚未逐片取完的 TCP 包。
  std::optional<Packet> _buf;
  // 保存已取出但尚未完全复制给调用者的片段尾部。
  std::optional<bufferptr> _cache_ptr;

 public:
  // 主动建连和被动接收都将连接句柄移入此处。
  explicit NativeConnectedSocketImpl(typename Protocol::connection conn)
          : _conn(std::move(conn)) {}
  // 此移动构造引用了源对象的 buf，当前声明的接收成员名为 _buf。
  NativeConnectedSocketImpl(NativeConnectedSocketImpl &&rhs)
      : _conn(std::move(rhs._conn)), _buf(std::move(rhs.buf))  {}
  // 负值表示连接错误，零使异步连接继续等待，正值才可进入协议握手。
  virtual int is_connected() override {
    return _conn.is_connected();
  }

  // 尽量填满调用者指定的字节数，允许跨多个片段读取。
  virtual ssize_t read(char *buf, size_t len) override {
    // 用剩余空间和目标偏移分别跟踪尚需字节与已复制字节。
    size_t left = len;
    ssize_t r = 0;
    size_t off = 0;
    // 每轮消费一个缓存片段或填满本次请求。
    while (left > 0) {
      // 上次留下的尾部优先于从 TCP 再取一个片段。
      if (!_cache_ptr) {
        _cache_ptr.emplace();
        // 先取得共享视图，向调用者的字符数组交付时仍要复制。
        r = zero_copy_read(*_cache_ptr);
        // 未取得有效数据时撤销刚建立的缓存槽。
        if (r <= 0) {
          _cache_ptr.reset();
          // 暂时无数据时保留本次已读进度，交给循环后的返回逻辑。
          if (r == -EAGAIN)
            break;
          // 结束或其他错误直接返回，即使前面已经复制过字节。
          return r;
        }
      }
      // 整片放得下时一次复制并推进目标位置。
      if (_cache_ptr->length() <= left) {
        _cache_ptr->copy_out(0, _cache_ptr->length(), buf+off);
        left -= _cache_ptr->length();
        off += _cache_ptr->length();
        // 放掉当前视图，下次循环才能取下一片。
        _cache_ptr.reset();
      } else {
        // 只复制剩余空间能容纳的前缀。
        _cache_ptr->copy_out(0, left, buf+off);
        // 同步移动起点并缩短长度，下次从未读尾部继续。
        _cache_ptr->set_offset(_cache_ptr->offset() + left);
        _cache_ptr->set_length(_cache_ptr->length() - left);
        left = 0;
        break;
      }
    }
    // 有进度时返回实际字节数，零进度时报告稍后再读。
    return len - left ? len - left : -EAGAIN;
  }

private:
  // 取出一个共享片段，交由缓冲区的释放回调维持底层包寿命。
  ssize_t zero_copy_read(bufferptr &data) {
    // 先查询 TCP 终止状态，零或负值优先于取新包。
    auto err = _conn.get_errno();
    if (err <= 0)
      return err;

    // 当前包尚有片段时沿用游标，避免提前消费下一个包。
    if (!_buf) {
      // 从连接接手已到达的数据包。
      _buf = std::move(_conn.read());
      // 空结果表示此刻无包，等待下一次可读通知。
      if (!_buf)
        return -EAGAIN;
    }

    // 按片号取得地址与长度，再按累计偏移共享同一段数据。
    fragment &f = _buf->frag(_cur_frag);
    Packet p = _buf->share(_cur_off, f.size);
    // 空操作本身无需释放内存，绑定的包副本随删除器销毁才释放引用。
    auto del = std::bind(
            [](Packet &p) {}, std::move(p));
    // 将原地址交给缓冲区使用，无需在这一步复制片段。
    data = buffer::claim_buffer(
            f.size, f.base, make_deleter(std::move(del)));
    // 最后一片已由输出视图持有，可清空当前包并复位两个游标。
    if (++_cur_frag == _buf->nr_frags()) {
      _cur_frag = 0;
      _cur_off = 0;
      _buf.reset();
    } else {
      // 非末片只推进累计字节位置，片号已在条件中递增。
      _cur_off += f.size;
    }
    // 成功返回的共享片段必须非空。
    ceph_assert(data.length());
    return data.length();
  }
  // 按 TCP 当前可接收的字节数提交前缀，此处未使用合并提示。
  virtual ssize_t send(bufferlist &bl, bool more) override {
    // 连接已有错误时原样上报，尚未从调用方取走任何数据。
    auto err = _conn.get_errno();
    if (err < 0)
      return (ssize_t)err;

    // 只有已建立连接才提供发送额度，额度来自用户发送队列。
    size_t available = _conn.peek_sent_available();
    // 暂无空间时保留整个列表，TCP 收到完整段的确认并归还额度时会通知可写。
    if (available == 0) {
      return 0;
    }

    // 片段只记录地址和长度，后面还要保留实际缓冲区的所有权。
    std::vector<fragment> frags;
    auto pb = bl.buffers().begin();
    uint64_t len = 0;
    uint64_t seglen = 0;
    // 按原顺序选取片段，达到额度或遍历完列表即停止。
    while (len < available && pb != bl.buffers().end()) {
      seglen = pb->length();
      // Buffer length is zero, no need to send, so skip it
      // 跳过零长度项，避免产生无法转换为发送段的空片。
      if (seglen == 0) {
        ++pb;
        continue;
      }
      // 当前整片超过剩余额度时，再看本轮是否已有可发数据。
      if (len + seglen > available) {
        // don't continue if we enough at least 1 fragment since no available
        // space for next ptr.
        // 已有完整前缀就先发送，下一片整体留给后续调用。
        if (len > 0)
          break;
        // 首片自身就过大时允许截短，避免每次都无进展。
        seglen = std::min(seglen, available);
      }
      // 累计选中字节并记录其视图，暂不改变源列表。
      len += seglen;
      frags.push_back(fragment{(char*)pb->c_str(), seglen});
      ++pb;
    }

    // 部分提交时只从调用者列表切出已选前缀。
    if (len != bl.length()) {
      bufferlist swapped;
      // 原列表留下未提交的后缀，异步连接据此决定是否继续监听可写。
      bl.splice(0, len, &swapped);
      // 将前缀绑定到包的删除器，避免异步发送期间片段悬空。
      auto del = std::bind(
              [](bufferlist &bl) {}, std::move(swapped));
      // 返回 TCP 接受的字节数，此时仍可能尚未解析下一跳地址。
      return _conn.send(Packet(std::move(frags), make_deleter(std::move(del))));
    } else {
      // 全部可提交时直接转移整个列表，省去拆分操作。
      auto del = std::bind(
              [](bufferlist &bl) {}, std::move(bl));

      // TCP 可继续持有包供排队和重传，返回值不代表对端已确认。
      return _conn.send(Packet(std::move(frags), make_deleter(std::move(del))));
    }
  }

public:
  // 请求关闭写端，未确认数据可能使 TCP 延后最终清理。
  virtual void shutdown() override {
    _conn.close_write();
  }
  // FIXME need to impl close
  // 当前关闭入口也只调用写端关闭流程。
  virtual void close() override {
    _conn.close_write();
  }
  // 事件中心使用连接控制块分配的用户态编号。
  virtual int fd() const override {
    return _conn.fd();
  }
};

// 按端口创建监听器，基类保留消息地址类型和监听槽号。
template <typename Protocol>
DPDKServerSocketImpl<Protocol>::DPDKServerSocketImpl(
  Protocol& proto, uint16_t port, const SocketOptions &opt,
  int type, unsigned addr_slot)
  : ServerSocketImpl(type, addr_slot), _listener(proto.listen(port)) {}

// 从本地监听队列取出连接，交给上层创建消息连接对象。
template <typename Protocol>
int DPDKServerSocketImpl<Protocol>::accept(ConnectedSocket *s, const SocketOptions &options, entity_addr_t *out, Worker *w) {
  // 先传播监听器已有的错误，避免继续消费队列。
  if (_listener.get_errno() < 0)
    return _listener.get_errno();
  // 每次移走队首，调用者可循环接收直到队列为空。
  auto c = _listener.accept();
  // 暂无连接时结束本轮接收，等待下次就绪通知。
  if (!c)
    return -EAGAIN;

  // 调用者需要对端信息时才写入远端 IP 和监听地址类型。
  if (out) {
    *out = c->remote_addr();
    out->set_type(addr_type);
  }
  // 将连接所有权从临时结果移入套接字实现。
  std::unique_ptr<NativeConnectedSocketImpl<Protocol>> csi(
          new NativeConnectedSocketImpl<Protocol>(std::move(*c)));
  // 输出套接字接手实现，后续消息协议握手由上层驱动。
  *s = ConnectedSocket(std::move(csi));
  return 0;
}

// 让协议监听器清空队列并关闭用户态事件号。
template <typename Protocol>
void DPDKServerSocketImpl<Protocol>::abort_accept() {
  _listener.abort_accept();
}

// 工作线程以自己的事件中心驱动一个队列对及其协议栈。
class DPDKWorker : public Worker {
  // 将依赖端口就绪的成员延迟到工作线程初始化阶段创建。
  struct Impl {
    // 对应设备队列槽号，析构时按此下标撤销。
    unsigned id;
    // 在设备队列和各网络层协议之间分派以太网帧。
    interface _netif;
    // 共享端口的强引用跨越整个本地实现的寿命。
    std::shared_ptr<DPDKDevice> _dev;
    // 本线程的地址配置、ARP 缓存和 TCP 状态都通过该实例访问。
    ipv4 _inet;
    // 在指定事件中心上组装接口和协议栈。
    Impl(CephContext *cct, unsigned i, EventCenter *c, std::shared_ptr<DPDKDevice> dev);
    // 退出时清除设备持有的本地队列。
    ~Impl();
  };
  // 初始化完成后由工作线程独占，销毁时整体释放。
  std::unique_ptr<Impl> _impl;

  // 协调各线程建队和启动共享端口的顺序。
  virtual void initialize() override;
  // 将过滤器安装到该线程的 IPv4 接收路径。
  void set_ipv4_packet_filter(ip_packet_filter* filter) {
    _impl->_inet.set_packet_filter(filter);
  }
  // 监听器使用 IPv4 特化的 TCP 协议。
  using tcp4 = tcp<ipv4_traits>;

 public:
  // 先让基类建立线程身份，协议栈留待初始化屏障之后创建。
  explicit DPDKWorker(CephContext *c, unsigned i): Worker(c, i) {}
  // 在本地 TCP 端口表登记监听并输出服务套接字。
  virtual int listen(entity_addr_t &addr, unsigned addr_slot,
		     const SocketOptions &opts, ServerSocket *) override;
  // 交回主动连接句柄，握手是否完成须另行查询。
  virtual int connect(const entity_addr_t &addr, const SocketOptions &opts, ConnectedSocket *socket) override;
  // 跨线程学习事件到达后只更新本地缓存并唤起本地等待者。
  void arp_learn(ethernet_address l2, ipv4_address l3) {
    _impl->_inet.learn(l2, l3);
  }
  // 撤销本地实现，其他工作线程仍可持有共享端口。
  virtual void destroy() override {
    _impl.reset();
  }

  friend class DPDKServerSocketImpl<tcp4>;
};

using namespace dpdk;
// 将网络栈工作循环安排到环境抽象层管理的逻辑核上。
class DPDKStack : public NetworkStack {
  // 保存传给远端入口的函数对象，执行期间其地址必须稳定。
  std::vector<std::function<void()> > funcs;

  // 为每个工作编号创建独立的事件中心和协议栈宿主。
  virtual Worker* create_worker(CephContext *c, unsigned worker_id) override {
    return new DPDKWorker(c, worker_id);
  }
  // 这里不为环境抽象层的线程另设名称。
  virtual void rename_thread(unsigned id) override {}

 public:
  // 构造时只准备运行环境和函数存储，启动留给工作线程入口。
  explicit DPDKStack(CephContext *cct): NetworkStack(cct), eal(cct) {
    // 按配置线程数预留容量，避免追加时使已传出的函数地址失效。
    funcs.reserve(cct->_conf->ms_async_op_threads);
  }
  // 每个线程都有自己的监听表，接入连接留在接受它的线程。
  virtual bool support_local_listen_table() const override { return true; }

  // 在下一个工作核上启动给定函数。
  virtual void spawn_worker(std::function<void ()> &&func) override;
  // 等待指定线程退出，顺序回收至末尾时停止主线程。
  virtual void join_worker(unsigned i) override;
 private:
  // 负责在主线程上串行执行逻辑核启动和等待操作。
  dpdk::eal eal;
};

#endif
