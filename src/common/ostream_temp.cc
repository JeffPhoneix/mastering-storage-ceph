// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/ostream_temp.h"

// 创建本条集群日志的独立缓冲区，接收端由外部持有。
OstreamTemp::OstreamTemp(clog_type type_, OstreamTempSink *parent_)
  : type(type_), parent(parent_)
{
}

// 临时对象销毁时才把链式写入的内容交给接收端。
OstreamTemp::~OstreamTemp()
{
  // 探看读位置而不取走首字符，无可读内容或无接收端时跳过提交。
  if (ss.peek() != EOF && parent)
    // 同步借出成员流，是否排队发送给监视器由接收端决定。
    parent->do_log(type, ss);
}
