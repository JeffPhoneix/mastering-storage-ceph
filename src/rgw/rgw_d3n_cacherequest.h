// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <fcntl.h>
#include <stdlib.h>
#include <aio.h>

#include <boost/asio/spawn.hpp>

#include "include/rados/librados.hpp"
#include "include/Context.h"
#include "common/async/completion.h"

#include <errno.h>
#include "common/error_code.h"
#include "common/errno.h"

#include "rgw_aio.h"
#include "rgw_cache.h"

#include "xxhash.h"


// 每个 get_obj_data 单独持有一份缓存回填同步状态。
struct D3nGetObjData {
  // 消费完成队列时持锁选取对象并调用缓存写入，析构时取同一把锁等待该段退出。
  std::mutex d3n_lock;
};

// 一次本地缓存读的发起器，提交后的状态由完成对象独立持有。
struct D3nL1CacheRequest {
  // 外层发起器在提交返回后即可销毁，这条日志不能证明文件已读完。
  ~D3nL1CacheRequest() {
    lsubdout(g_ceph_context, rgw_datacache, 30) << "D3nDataCache: " << __func__ << "(): Read From Cache, complete" << dendl;
  }

  // unique_ptr with custom deleter for struct aiocb
  // 让初始化失败和异步完成共用控制块的释放路径。
  struct libaio_aiocb_deleter {
    // 随控制块释放本次打开的缓存文件。
    void operator()(struct aiocb* c) {
      // 这里只关闭正数描述符，若打开返回零则会跳过关闭。
      if(c->aio_fildes > 0) {
        // 关闭失败仅记日志，仍继续释放控制块。
        if( ::close(c->aio_fildes) != 0) {
          lsubdout(g_ceph_context, rgw_datacache, 2) << "D3nDataCache: " << __func__ << "(): Error - can't close file, errno=" << -errno << dendl;
        }
      }
      // 缓冲区由结果链持有，释放控制块时无需再释放其指针。
      delete c;
    }
  };

  // 独占控制块，移动操作状态时一并转交关闭责任。
  using unique_aio_cb_ptr = std::unique_ptr<struct aiocb, libaio_aiocb_deleter>;

  // 将文件读的目标内存与通知所需的控制块保存在同一个操作中。
  struct AsyncFileReadOp {
    // 持有内核写入的那段内存，完成后整体移交给读结果。
    bufferlist result;
    // 从初始化到检查异步状态期间保持控制块有效。
    unique_aio_cb_ptr aio_cb;
    // 回调同时接收系统错误码和数据，不能仅凭数据长度认定成功。
    using Signature = void(boost::system::error_code, bufferlist);
    // 完成对象把处理器及其执行器与本次读状态绑定。
    using Completion = ceph::async::Completion<Signature, AsyncFileReadOp>;

    // 准备指定文件的字节区间和通知参数，返回零仅表示可以提交。
    int init_async_read(const DoutPrefixProvider *dpp, const std::string& location, off_t read_ofs, off_t read_len, void* arg) {
      ldpp_dout(dpp, 20) << "D3nDataCache: " << __func__ << "(): location=" << location << dendl;
      // 替换旧控制块时由定制删除器收尾。
      aio_cb.reset(new struct aiocb);
      // 先清空本次读没有显式设置的控制字段。
      memset(aio_cb.get(), 0, sizeof(struct aiocb));
      // 只读打开缓存文件，遇中断重试，并限制描述符跨程序执行继承。
      aio_cb->aio_fildes = TEMP_FAILURE_RETRY(::open(location.c_str(), O_RDONLY|O_CLOEXEC|O_BINARY));
      // 打开失败时先保存错误号，避免日志调用改变返回值。
      if(aio_cb->aio_fildes < 0) {
        int err = errno;
        ldpp_dout(dpp, 1) << "ERROR: D3nDataCache: " << __func__ << "(): can't open " << location << " : " << cpp_strerror(err) << dendl;
        return -err;
      }
      // 非默认访问建议作用于从零到文件末尾的范围，建议失败不阻断读取。
      if (g_conf()->rgw_d3n_l1_fadvise != POSIX_FADV_NORMAL)
        posix_fadvise(aio_cb->aio_fildes, 0, 0, g_conf()->rgw_d3n_l1_fadvise);

      // 按请求字节数分配目标空间，控制块只借用裸指针。
      bufferptr bp(read_len);
      aio_cb->aio_buf = bp.c_str();
      // 在局部变量离开作用域前将内存所有权移入结果链。
      result.append(std::move(bp));

      // 读长度和文件起点均以字节计，偏移相对于此缓存文件。
      aio_cb->aio_nbytes = read_len;
      aio_cb->aio_offset = read_ofs;
      // 由系统在线程中调用通知函数，使用默认线程属性。
      aio_cb->aio_sigevent.sigev_notify = SIGEV_THREAD;
      aio_cb->aio_sigevent.sigev_notify_function = libaio_cb_aio_dispatch;
      aio_cb->aio_sigevent.sigev_notify_attributes = nullptr;
      // 通知携带完成对象地址，提交成功后由通知函数接管。
      aio_cb->aio_sigevent.sigev_value.sival_ptr = arg;

      return 0;
    }

    // 从文件完成通知恢复操作状态，再向绑定的执行器交付结果。
    static void libaio_cb_aio_dispatch(sigval sigval) {
      lsubdout(g_ceph_context, rgw_datacache, 20) << "D3nDataCache: " << __func__ << "()" << dendl;
      // 重建唯一所有权，配对提交成功路径上的 release。
      auto p = std::unique_ptr<Completion>{static_cast<Completion*>(sigval.sival_ptr)};
      // 先移出操作，使控制块在派发完成对象期间仍然有效。
      auto op = std::move(p->user_data);
      // 此处只检查异步错误，未按实际读回字节数裁剪短读结果。
      const int ret = -aio_error(op.aio_cb.get());
      boost::system::error_code ec;
      // 将正的文件错误号还原为系统类别的错误码。
      if (ret < 0) {
          ec.assign(-ret, boost::system::system_category());
      }

      // 即使出错也移交已分配的结果链，接收者须先检查错误码。
      ceph::async::dispatch(std::move(p), ec, std::move(op.result));
    }

    // 为每次发起创建独立的完成对象，接管调用方传入的处理器。
    template <typename Executor1, typename CompletionHandler>
    static auto create(const Executor1& ex1, CompletionHandler&& handler) {
      auto p = Completion::create(ex1, std::move(handler));
      return p;
    }
  };

  // 将完成令牌适配为文件读处理器，提交失败也走异步通知。
  template <typename Executor, typename CompletionToken>
  auto async_read(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& location,
                  off_t read_ofs, off_t read_len, CompletionToken&& token) {
    using Op = AsyncFileReadOp;
    using Signature = typename Op::Signature;
    // 由令牌决定发起方式和返回类型，实际提交发生在下面的回调内。
    return boost::asio::async_initiate<CompletionToken, Signature>(
        [] (auto handler, const DoutPrefixProvider *dpp,
            const Executor& ex, const std::string& location,
            off_t read_ofs, off_t read_len) {
          // 在发起阶段保持唯一所有权，初始化时只把地址借给通知参数。
          auto p = Op::create(ex, std::move(handler));
          auto& op = p->user_data;

          ldpp_dout(dpp, 20) << "D3nDataCache: " << __func__ << "(): location=" << location << dendl;
          // 打开文件并备好缓冲区后才允许向系统排队。
          int ret = op.init_async_read(dpp, location, read_ofs, read_len, p.get());
          // 初始化错误直接进入下方失败通知，避免提交无效描述符。
          if(0 == ret) {
            // 返回零表示已受理，文件读取结果由通知线程查询。
            ret = ::aio_read(op.aio_cb.get());
          }
          ldpp_dout(dpp, 20) << "D3nDataCache: " << __func__ << "(): ::aio_read(), ret=" << ret << dendl;
          // 初始化返回负错误号，而 aio_read 提交失败返回负一，此处统一取反。
          if(ret < 0) {
            auto ec = boost::system::error_code{-ret, boost::system::system_category()};
            // 未排队时不会有文件通知，主动投递空结果并移交完成对象。
            ceph::async::post(std::move(p), ec, bufferlist{});
          // 已排队的操作由通知线程回收，发起端放弃所有权。
          } else {
            // coverity[leaked_storage:SUPPRESS]
            (void)p.release();
          }

        }, token, dpp, ex, location, read_ofs, read_len);
  }

  // 在协程执行器上把一次文件读完成归还给 RGW 的在途请求队列。
  struct d3n_libaio_handler {
    // 借用发起读的调度器，回调时必须仍然有效。
    rgw::Aio* throttle = nullptr;
    // 引用调度器分配的结果槽，交还后不再访问。
    rgw::AioResult& r;
    // read callback
    // 先填好状态和数据，再通知等待本次读的消费者。
    void operator()(boost::system::error_code ec, bufferlist bl) const {
      // 将系统错误转换成 RGW 使用的负错误码，成功为零。
      r.result = -ec.value();
      // 移动缓冲链避免复制缓存内容。
      r.data = std::move(bl);
      // 交回结果槽并释放本次读占用的在途额度。
      throttle->put(r);
    }
  };

  // 与缓存写入端使用相同的对象标识摘要来定位文件。
  static std::string generate_oid_digest(const std::string& oid) {
    // 哈希覆盖标识的全部字节，包括可能出现的内嵌零。
    XXH128_hash_t hash = XXH3_128bits(oid.c_str(), oid.size());
    // 高低两半各补足十六位十六进制数，保持文件名定长。
    std::string digest = fmt::format("{:016x}{:016x}", hash.high64, hash.low64);
    return std::string(digest);
  }

  // 当前调用方仅在非头对象命中缓存且文件内偏移为零时发起本地读。
  void file_aio_read_abstract(const DoutPrefixProvider *dpp, boost::asio::yield_context yield,
                              std::string& cache_location, off_t read_ofs, off_t read_len,
                              rgw::Aio* aio, rgw::AioResult& r) {
    // 调用方已断言存在协程，取其执行器以串行交回读结果。
    auto ex = yield.get_executor();
    ldpp_dout(dpp, 20) << "D3nDataCache: " << __func__ << "(): oid=" << r.obj.oid << dendl;
    // 用结果槽中的原始对象标识选文件，将回调绑定到发起协程的执行器。
    async_read(dpp, ex, cache_location+"/"+generate_oid_digest(r.obj.oid), read_ofs, read_len, bind_executor(ex, d3n_libaio_handler{aio, r}));
  }

};
