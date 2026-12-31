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

#ifndef CEPH_UadkAccel_H
#define CEPH_UadkAccel_H

#include "include/buffer.h"

extern "C" {
#include <uadk/wd_comp.h>
#include <uadk/wd.h>
#include <uadk/wd_sched.h>
}

// zlib 后端共用设备上下文，每次流式编解码另建会话。
class UadkAccel {
  public:
      // 构造时不申请设备，启用后由调用方显式初始化。
      UadkAccel() {  }
      // 析构时尝试释放共享引擎的使用计数。
      ~UadkAccel() { destroy(); }

      // 初始化成功才允许使用设备，失败时由上层选择其他实现。
      bool init();
      // 使用计数减到零时拆除设备上下文和调度器。
      void destroy();

      // 把分段输入作为一条流压缩，负值表示输出不可用。
      int compress(const bufferlist &in, bufferlist &out);
      // 从当前位置读取最多指定字节数，解压结果逐段追加到目标表。
      int decompress(bufferlist::const_iterator &p, size_t compressed_len, bufferlist &dst);
  private:
      // 两个长度按字节传入并回填实际用量，末包标志用于结束压缩流。
      int uadk_do_compress(handle_t h_sess, const unsigned char *in, unsigned int &inlen, unsigned char *out, unsigned int &outlen, bool last_packet);
      // 正值区分仍有输入未消费和已消费但流尚未结束。
      int uadk_do_decompress(handle_t h_sess, const unsigned char *in, unsigned int &inlen, unsigned char *out, unsigned int &outlen);
      // 按压缩方向向共享调度器申请流会话。
      handle_t create_comp_session();
      // 解压会话使用独立的调度区间和窗口大小。
      handle_t create_decomp_session();
      // 仅释放本次请求的会话，不拆除共享引擎。
      void free_session(handle_t h_sess);
};

#endif
