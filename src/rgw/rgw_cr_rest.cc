// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_cr_rest.h"

#include "rgw_coroutine.h"

// re-include our assert to clobber the system one; fix dout:
#include "include/ceph_assert.h"

#include <boost/asio/yield.hpp>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 在读请求提交前把接收回调与所属协程的事件标识关联起来。
RGWCRHTTPGetDataCB::RGWCRHTTPGetDataCB(RGWCoroutinesEnv *_env, RGWCoroutine *_cr, RGWHTTPStreamRWRequest *_req) : env(_env), cr(_cr), req(_req) {
  // 同时匹配可读和控制事件，让请求结束也能唤醒等待尾部数据的协程。
  io_id = req->get_io_id(RGWHTTPClient::HTTPCLIENT_IO_READ |RGWHTTPClient::HTTPCLIENT_IO_CONTROL);
  // 请求借用当前回调，读端销毁前需先结束请求。
  req->set_in_cb(this);
}

// 读窗口按正文计算，单个窗口为 2 MiB。
#define GET_DATA_WINDOW_SIZE 2 * 1024 * 1024

// 从响应流分离前置元数据，再根据待取正文量通知读端或请求暂停。
int RGWCRHTTPGetDataCB::handle_data(bufferlist& bl, bool *pause) {
  // 本批追加前若积压低于 1 MiB，允许下次达到窗口时重新通知。
  if (data.length() < GET_DATA_WINDOW_SIZE / 2) {
    notified = false;
  }

  {
    // 保存本批可用于补齐前缀的字节数。
    uint64_t bl_len = bl.length();

    // 与取走正文的 claim_data 互斥，避免追加和移除同时改动缓冲链。
    std::lock_guard l{lock};

    // 只有前缀尚未收齐时才从本批开头截取元数据。
    if (!got_all_extra_data) {
      // 响应头给出前缀总字节数，扣除前几批已保存的部分。
      uint64_t max = extra_data_len - extra_data.length();
      // 本批不足以补齐时只取现有字节，下一次回调继续。
      if (max > bl_len) {
        max = bl_len;
      }
      // 移走前缀后，原缓冲剩余部分才属于对象正文。
      bl.splice(0, max, &extra_data);
      bl_len -= max;
      // 长度相等才允许解码，前缀长度为零时也可立即满足。
      got_all_extra_data = extra_data.length() == extra_data_len;
    }

    // 追加剩余正文，随后离开锁作用域再通知协程。
    data.append(bl);
  }

  // 在锁外读取积压量，阈值判断与上面的追加并非同一原子操作。
  uint64_t data_len = data.length();
  // 达到 2 MiB 且尚未通知时唤醒一次，避免每批重复投递。
  if (data_len >= GET_DATA_WINDOW_SIZE && !notified) {
    notified = true;
    // 把可读事件交给协程管理器，正文仍由读端自行取走。
    env->manager->io_complete(cr, io_id);
  }
  // 积压达到 4 MiB 时请求底层暂停后续接收，本批已保存。
  if (data_len >= 2 * GET_DATA_WINDOW_SIZE) {
    // 通过输出参数通知传输层，并在回调内记下曾经要求暂停。
    *pause = true;
    paused = true;
  }
  // 返回零表示本批已全部接收，外层可清空输入链。
  return 0;
}

// 将最多指定字节的正文移交给拼接协程，消费后检查是否可恢复接收。
void RGWCRHTTPGetDataCB::claim_data(bufferlist *dest, uint64_t max) {
  bool need_to_unpause = false;

  {
    // 在同一把锁内检查可用量并移走数据，避免与接收回调的追加交错。
    std::lock_guard l{lock};

    // 暂时没有正文时保持目标缓冲不变。
    if (data.length() == 0) {
      return;
    }

    // 最后一批可能小于调用方给出的上限。
    if (data.length() < max) {
      max = data.length();
    }

    // 从队首转移本轮字节，剩余部分留给下次读取。
    data.splice(0, max, dest);
    // 曾请求暂停且积压降至 2 MiB 以内时才尝试恢复。
    need_to_unpause = (paused && data.length() <= GET_DATA_WINDOW_SIZE);
  }

  // 先释放缓冲锁再进入请求自身的加锁路径。
  if (need_to_unpause) {
    // 此处调用恢复接口，未在回调对象中清除 paused 标记。
    req->unpause_receive();
  }
}

// 读端持有请求，析构时先结束可能仍引用接收回调的传输。
RGWStreamReadHTTPResourceCRF::~RGWStreamReadHTTPResourceCRF()
{
  // 初始化未安装请求时无需清理。
  if (req) {
    // 先发出取消请求，随后等待其结束再释放对象。
    req->cancel();
    auto dpp = NoDoutPrefix{cct, ceph_subsys_rgw};
    // 析构阶段同步等待，不把等待结果作为读取结果返回。
    req->wait(&dpp, null_yield);
    delete req;
  }
}

// 启动派生类已经准备好的源端 HTTP 请求。
int RGWStreamReadHTTPResourceCRF::init(const DoutPrefixProvider *dpp)
{
  // 先给请求分配事件编号并绑定当前协程栈。
  env->stack->init_new_io(req);

  // 就地创建回调，使接收数据时已有有效的通知目标。
  in_cb.emplace(env, caller, req);

  // 将读请求提交给 HTTP 管理器，后续由回调接收内容。
  int r = req->send(http_manager);
  // 提交失败直接返回，拼接协程不会再等待数据。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 启动已配置发送长度和请求头的目标端传输。
int RGWStreamWriteHTTPResourceCRF::send()
{
  // 为写端独立分配事件编号，以区分同栈中的读取事件。
  env->stack->init_new_io(req);

  // 在提交前安装队列消耗通知，便于写入受阻时唤醒协程。
  req->set_write_drain_cb(&write_drain_notify_cb);

  // 提交成功只表示请求已启动，正文由后续写调用补入。
  int r = req->send(http_manager);
  // 无法启动时将错误传给拼接协程。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 仅报告读流程是否经过属性阶段，前置元数据另有完成标记。
bool RGWStreamReadHTTPResourceCRF::has_attrs()
{
  return got_attrs;
}

// 取走请求保存的响应头，底层交换后会清空内部表。
void RGWStreamReadHTTPResourceCRF::get_attrs(std::map<string, string> *attrs)
{
  req->get_out_headers(attrs);
}

// 默认解码仅保留响应头，源对象大小和访问策略由特定读端解析。
int RGWStreamReadHTTPResourceCRF::decode_rest_obj(const DoutPrefixProvider *dpp, map<string, string>& headers, bufferlist& extra_data) {
  /* basic generic implementation */
  // 遍历响应头，将每个字段按原键归入对象属性。
  for (auto header : headers) {
    const string& val = header.second;

    // 同名字段以当前读到的值为准。
    rest_obj.attrs[header.first] = val;
  }

  return 0;
}

// 通过可重入状态区分等待事件、交付一批正文和流结束。
int RGWStreamReadHTTPResourceCRF::read(const DoutPrefixProvider *dpp, bufferlist *out, uint64_t max_size, bool *io_pending)
{
    // 从上次让出的位置继续，不重复初始化等待掩码。
    reenter(&read_state) {
    // 可读通知和请求完成都应唤醒此读端。
    io_read_mask = req->get_io_id(RGWHTTPClient::HTTPCLIENT_IO_READ | RGWHTTPClient::HTTPCLIENT_IO_CONTROL);
    // 请求已经结束时仍须取尽回调中残留的正文。
    while (!req->is_done() ||
           in_cb->has_data()) {
      // 先要求上层重入，只有可交付数据时才撤销该标记。
      *io_pending = true;
      // 缓冲为空才等待，已有数据无需再等一次阈值通知。
      if (!in_cb->has_data()) {
        // 按源请求编号挂起，控制事件也能让不足窗口的尾批继续处理。
        yield caller->io_block(0, io_read_mask);
      }
      // 读流程已经越过首次等待，允许上层检查属性状态。
      got_attrs = true;
      // 要求前置元数据的派生读端只在首次收齐时解码。
      if (need_extra_data() && !got_extra_data) {
        // 前缀跨批到来时返回循环等待余下字节。
        if (!in_cb->has_all_extra_data()) {
          continue;
        }
        // 将完整前缀转入读端，避免它混入目标对象正文。
        extra_data.claim_append(in_cb->get_extra_data());
        map<string, string> attrs;
        // 取走响应头，与前缀中的属性一起交给派生实现。
        req->get_out_headers(&attrs);
        // AWS 同步在这里提取对象长度并解码访问策略。
        int ret = decode_rest_obj(dpp, attrs, extra_data);
        // 解码失败立即打断拼接，不能用不完整属性启动写端。
        if (ret < 0) {
          ldout(cct, 0) << "ERROR: " << __func__ << " decode_rest_obj() returned ret=" << ret << dendl;
          return ret;
        }
        // 解码成功后后续批次不再重复消费前缀和响应头。
        got_extra_data = true;
      }
      // 本轮准备交付正文，通知外层可检查输出缓冲。
      *io_pending = false;
      // 从回调队列取出至多 max_size 字节。
      in_cb->claim_data(out, max_size);
      // 仅收到前缀时继续读取，避免将空批误作对象结束。
      if (out->length() == 0) {
        /* this may happen if we just read the prepended extra_data and didn't have any data
         * after. In that case, retry reading, so that caller doesn't assume it's EOF.
         */
        continue;
      }
      // 请求还在进行或已达到本批上限时先让上层处理这批正文。
      if (!req->is_done() || out->length() >= max_size) {
        yield;
      }
    }
  }
  return 0;
}

// 这里只查询 HTTP 请求是否结束，缓冲是否取尽需由调用方另判。
bool RGWStreamReadHTTPResourceCRF::is_done()
{
  return req->is_done();
}

// 写端销毁时终止仍可能触发排空通知的请求。
RGWStreamWriteHTTPResourceCRF::~RGWStreamWriteHTTPResourceCRF()
{
  // 没有安装目标请求时无需等待或释放。
  if (req) {
    // 发出取消后仍保留请求及回调，直到等待返回。
    req->cancel();
    auto dpp = NoDoutPrefix{cct, ceph_subsys_rgw};
    // 同步等待后释放由写端接管的请求。
    req->wait(&dpp, null_yield);
    delete req;
  }
}

// 默认写端直接使用读端提供的对象长度和属性。
void RGWStreamWriteHTTPResourceCRF::send_ready(const DoutPrefixProvider *dpp, const rgw_rest_obj& rest_obj)
{
  // 按正文的字节数设置发送长度，前缀不计入正文。
  req->set_send_length(rest_obj.content_len);
  // 逐个把对象属性追加到尚未提交的请求头。
  for (auto h : rest_obj.attrs) {
    req->append_header(h.first, h.second);
  }
}

// 待发送队列按 1 MiB 窗口限制继续写入。
#define PENDING_WRITES_WINDOW (1 * 1024 * 1024)

// HTTP 发送回调依据消费后的剩余字节数决定是否唤醒写端。
void RGWStreamWriteHTTPResourceCRF::write_drain_notify(uint64_t pending_size)
{
  // 与写协程登记阻塞共用一把锁，将检查和撤销等待标记放在一起。
  lock_guard l(blocked_lock);
  // 仅有等待者且积压严格低于 512 KiB 时才通知。
  if (is_blocked && (pending_size < PENDING_WRITES_WINDOW / 2)) {
    // 按当前写请求的写入和控制事件编号投递完成通知。
    env->manager->io_complete(caller, req->get_io_id(RGWHTTPClient::HTTPCLIENT_IO_WRITE | RGWHTTPClient::HTTPCLIENT_IO_CONTROL));
    // 锁内清除标记，后续消耗回调不再为这次等待重复通知。
    is_blocked = false;
  }
}

// 将底层报告的剩余字节数转交给持有阻塞状态的写端。
void RGWStreamWriteHTTPResourceCRF::WriteDrainNotify::notify(uint64_t pending_size)
{
  crf->write_drain_notify(pending_size);
}

// 每轮先检查待发队列，再决定挂起或接管本批正文。
int RGWStreamWriteHTTPResourceCRF::write(bufferlist& data, bool *io_pending)
{
  // 重入时沿用上次写入的暂停位置。
  reenter(&write_state) {
    // 请求已经结束时停止追加并返回请求状态。
    while (!req->is_done()) {
      // 新一轮先允许上层在交付本批后继续读取。
      *io_pending = false;
      // 队列已达 1 MiB 时先等待消费，本批还没有入队。
      if (req->get_pending_send_size() >= PENDING_WRITES_WINDOW) {
        // 要求拼接协程保留当前缓冲并重入本方法。
        *io_pending = true;
        {
          // 只在登记等待者时持锁，前面的队列长度由请求自己的锁保护。
          lock_guard l(blocked_lock);
          // 让排空回调知道需要投递一次唤醒。
          is_blocked = true;

          /* it's ok to unlock here, even if io_complete() arrives before io_block(), it'll wakeup
           * correctly */
        }
        // 释放标记锁后等待写或控制事件，协程栈能记录先到的完成通知。
        yield caller->io_block(0, req->get_io_id(RGWHTTPClient::HTTPCLIENT_IO_WRITE | RGWHTTPClient::HTTPCLIENT_IO_CONTROL));
      }
      // 请求接管缓冲链并恢复发送，交出控制权时数据仍可能在队列中。
      yield req->add_send_data(data);
    }
    // 传输已结束时把请求状态交还上层。
    return req->get_status();
  }
  return 0;
}

// 所有正文交付后声明输入结束，再等待目标请求的最终结果。
int RGWStreamWriteHTTPResourceCRF::drain_writes(bool *need_retry)
{
  // 排空使用独立于分批写入的恢复位置。
  reenter(&drain_state) {
    // 首次让出后还需重入，不能把结束输入当成收到应答。
    *need_retry = true;
    // 标记不再追加正文并让暂停的发送端继续消耗队列。
    yield req->finish_write();
    // 恢复后根据请求完成状态决定是否还需等待。
    *need_retry = !req->is_done();
    // 只要请求尚未结束，就继续等待控制事件。
    while (!req->is_done()) {
      yield caller->io_block(0, req->get_io_id(RGWHTTPClient::HTTPCLIENT_IO_CONTROL));
      // 每次恢复都重查状态，避免仅凭唤醒就宣告完成。
      *need_retry = !req->is_done();
    }

    map<string, string> headers;
    // 请求结束后取走最终响应头。
    req->get_out_headers(&headers);
    // 让具体写端提取后续步骤所需的字段，例如分片的 ETag。
    handle_headers(headers);

    // 最终向上层返回请求完成码，不能只看本地队列是否为空。
    return req->get_req_retcode();
  }
  return 0;
}

// 共享两端对象的所有权，让请求和回调跨越协程挂起点。
RGWStreamSpliceCR::RGWStreamSpliceCR(CephContext *_cct, RGWHTTPManager *_mgr,
                           shared_ptr<RGWStreamReadHTTPResourceCRF>& _in_crf,
                           shared_ptr<RGWStreamWriteHTTPResourceCRF>& _out_crf) : RGWCoroutine(_cct), cct(_cct), http_manager(_mgr),
                                                               in_crf(_in_crf), out_crf(_out_crf) {}
// 析构时释放两端共享引用，最后一个持有者负责触发各端清理。
RGWStreamSpliceCR::~RGWStreamSpliceCR() { }

// 将源端正文逐批转交给目标端，并在最后等待写请求结束。
int RGWStreamSpliceCR::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
    {
      // 先启动源请求，目标请求需等源对象属性可用。
      int ret = in_crf->init(dpp);
      // 读端无法启动时直接结束协程，不创建目标传输。
      if (ret < 0) {
        return set_cr_error(ret);
      }
    }

    // 每轮完成一批从源端到目标端的交接。
    do {

      // 上一批写入循环结束后才能复用中转缓冲。
      bl.clear();

      // 读端要求重入时保留本轮缓冲并继续同一次读取。
      do {
        yield {
          // 每次向读端请求至多 4 MiB 正文，是否挂起由读端决定。
          ret = in_crf->read(dpp, &bl, 4 * 1024 * 1024, &need_retry);
          // 读取或属性解码同步返回负值时立即结束。
          if (ret < 0)  {
            return set_cr_error(ret);
          }
        }

        // 恢复后另查协程返回码，错误分支实际传给 set_cr_error 的是成员 ret。
        if (retcode < 0) {
          ldout(cct, 20) << __func__ << ": in_crf->read() retcode=" << retcode << dendl;
          return set_cr_error(ret);
        }
      } while (need_retry);

      ldout(cct, 20) << "read " << bl.length() << " bytes" << dendl;

      // 属性尚未就绪时只允许空批，不能提前启动目标请求。
      if (!in_crf->has_attrs()) {
        assert (bl.length() == 0);
        continue;
      }

      // 第一批属性就绪时只启动一次写请求，即便对象正文为空。
      if (!sent_attrs) {
        // 先让具体写端建立目标请求或分片请求。
        int ret = out_crf->init();
        // 初始化失败时尚未提交目标请求。
        if (ret < 0) {
          return set_cr_error(ret);
        }
        // 用读出的对象信息准备长度和请求头，再提交写端。
        out_crf->send_ready(dpp, in_crf->get_rest_obj());
        // 提交目标请求后才能把正文排入发送队列。
        ret = out_crf->send();
        // 提交失败不设置已启动标记，直接向调用者报告错误。
        if (ret < 0) {
          return set_cr_error(ret);
        }
        // 后续批次共用同一请求，避免重复发送头部。
        sent_attrs = true;
      }

      // 同时满足本批为空和源请求结束才转到写端收尾。
      if (bl.length() == 0 && in_crf->is_done()) {
        break;
      }

      // 按读出量累加字节，同一批多次重入写端只统计一次。
      total_read += bl.length();

      // 写端要求继续时保持当前批次，不提前读下一批。
      do {
        yield {
          ldout(cct, 20) << "writing " << bl.length() << " bytes" << dendl;
          // 写端可能先等待队列腾出空间，再接管缓冲。
          ret = out_crf->write(bl, &need_retry);
          // 写入直接报错时终止转发，不再进入正常排空流程。
          if (ret < 0)  {
            return set_cr_error(ret);
          }
        }

        // 此处判断协程的 retcode，传递的错误值仍取自成员 ret。
        if (retcode < 0) {
          ldout(cct, 20) << __func__ << ": out_crf->write() retcode=" << retcode << dendl;
          return set_cr_error(ret);
        }
      } while (need_retry);
    } while (true);

    // 源端读完后单独驱动写端收尾，等待目标请求返回。
    do {
      yield {
        // 重入排空流程不会再次标记输入结束。
        int ret = out_crf->drain_writes(&need_retry);
        // 将目标请求的负完成码交还上层同步协程。
        if (ret < 0) {
          return set_cr_error(ret);
        }
      }
    } while (need_retry);

    // 读写循环和排空阶段均未报告错误才标记拼接完成。
    return set_cr_done();
  }
  return 0;
}

