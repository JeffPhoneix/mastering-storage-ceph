// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "buffer_io.h"

#include <seastar/core/reactor.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/do_with.hh>

#include "include/buffer.h"

namespace crimson {

// 把各段依次送入同一输出流，任一步失败都沿返回的异步结果上报。
seastar::future<> write_file(ceph::buffer::list&& bl,
                             seastar::sstring fn,
                             seastar::file_permissions permissions)
{
  // 只写打开时创建缺失文件，已有文件在写入首段前就会被截短。
  const auto flags = (seastar::open_flags::wo |
                      seastar::open_flags::create |
                      seastar::open_flags::truncate);
  seastar::file_open_options foo;
  // 把指定权限传给创建操作，已有文件不在这里改权限。
  foo.create_permissions = permissions;
  // 打开期间由回调持有整条缓冲链，失败就跳过建流。
  return seastar::open_file_dma(fn, flags, foo).then(
    [bl=std::move(bl)](seastar::file f) {
    // 等输出流建好再移交文件句柄和待写数据。
    return seastar::make_file_output_stream(f).then(
      [bl=std::move(bl), f=std::move(f)](seastar::output_stream<char> out) {
      // 让流、文件和缓冲链一起存活到内部异步操作结束，供回调借用。
      return seastar::do_with(std::move(out),
                              std::move(f),
                              std::move(bl),
                              [](seastar::output_stream<char>& out,
                                 seastar::file& f,
                                 ceph::buffer::list& bl) {
        // 逐段等待写入，空链也会进入成功关闭路径。
        return seastar::do_for_each(bl.buffers(), [&out](auto& buf) {
          // 按实际字节数写出，段内零字节不会截断内容。
          return out.write(buf.c_str(), buf.length());
        }).then([&out] {
          // 所有段写入成功才显式关闭流，失败时这里不会回滚已截断的文件。
          return out.close();
        });
      });
    });
  });
}

// 读取配置或元数据文件，打开和读取错误由上层按用途处理。
seastar::future<seastar::temporary_buffer<char>>
read_file(const seastar::sstring fn)
{
  // 只读打开，不为缺失的候选配置文件创建空文件。
  return seastar::open_file_dma(fn, seastar::open_flags::ro).then(
    [] (seastar::file f) {
    // 把句柄留到查询完成，取得的字节数决定本次读请求的范围。
    return f.size().then([f = std::move(f)](size_t s) {
      // 让输入流跨过异步读取存活，调用方只接收读出的缓冲区。
      return seastar::do_with(seastar::make_file_input_stream(f),
			      [s](seastar::input_stream<char>& in) {
        // 按先前大小请求数据，期间新增的尾部不会触发第二次读取。
        return in.read_exactly(s);
      });
    });
  });
}

}
