// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

//

#pragma once

namespace rgw::s3select {
// 对象 POST 带有查询类型参数时，由工厂提供实现流式查询的对象读取操作。
RGWOp* create_s3select_op();
}

