// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "include/expected.hpp"

#include "include/buffer.h"
#include "include/encoding.h"

namespace crimson::common {

/**
 * do_tmap_up
 *
 * Performs tmap update instructions encoded in buffer referenced by in.
 *
 * @param [in] in iterator to buffer containing encoded tmap update operations
 * @param [in] contents current contents of object
 * @return buffer containing new object contents,
 *   -EINVAL for decoding errors,
 *   -EEXIST for CEPH_OSD_TMAP_CREATE on a key that exists
 *   -ENOENT for CEPH_OSD_TMAP_RM on a key that does not exist 
 */
// 成功值是可供整对象写入的字节串，失败值是负错误码。
using do_tmap_up_ret = tl::expected<bufferlist, int>;
// 在传入的旧内容上顺序应用更新，调用方负责把成功结果加入事务。
do_tmap_up_ret do_tmap_up(bufferlist::const_iterator in, bufferlist contents);

/**
 * do_tmap_put
 *
 * Validates passed buffer pointed to by in and returns resulting object buffer.
 *
 * @param [in] in iterator to buffer containing tmap encoding
 * @return buffer containing validated tmap encoded by in
 *   -EINVAL for decoding errors,
 */
// 整体替换也用同一结果类型，解码失败不返回部分内容。
using do_tmap_up_ret = tl::expected<bufferlist, int>;
// 从完整输入重新生成按键排列的对象内容，不读取旧对象。
do_tmap_up_ret do_tmap_put(bufferlist::const_iterator in);

}
