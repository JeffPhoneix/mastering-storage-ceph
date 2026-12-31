// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/ceph_assert.h"
#include "msg/async/compression_onwire.h"

namespace ceph::compression::onwire {

// 此实现不支持线上压缩，误入发送压缩路径会直接终止，不能靠空结果回退。
std::optional<ceph::bufferlist> TxHandler::compress(const ceph::bufferlist&)
{
  ceph_abort_msg("on-wire compression is not supported by crimson");
}

// 发送侧也没有可结束的压缩批次，调用收尾接口同样终止。
void TxHandler::done()
{
  ceph_abort_msg("on-wire compression is not supported by crimson");
}

// 收到需要解压的内容时无法还原消息，桩实现直接终止。
std::optional<ceph::bufferlist> RxHandler::decompress(const ceph::bufferlist&)
{
  ceph_abort_msg("on-wire decompression is not supported by crimson");
}

} // namespace ceph::compression::onwire
