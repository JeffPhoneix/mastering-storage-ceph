// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>
#include <seastar/core/file-types.hh>

#include "include/buffer_fwd.h"

namespace crimson {
  // 接管分段数据并截断重写文件，权限仅用于创建，成功结果包含输出流关闭。
  seastar::future<> write_file(ceph::buffer::list&& bl,
                               seastar::sstring fn,
                               seastar::file_permissions= // 0644
                                 (seastar::file_permissions::user_read |
                                  seastar::file_permissions::user_write |
                                  seastar::file_permissions::group_read |
                                  seastar::file_permissions::others_read));
  // 按打开后查询的文件长度读取，返回拥有数据的缓冲区。
  seastar::future<seastar::temporary_buffer<char>>
  read_file(const seastar::sstring fn);
}
