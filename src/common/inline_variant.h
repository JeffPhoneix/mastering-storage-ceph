// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef INLINE_VARIANT_H
#define INLINE_VARIANT_H

#include <utility>
#include <variant>

// 把各分支的调用运算符合成重载集，按当前备选类型选择处理函数。
template <class... Functions>
struct overloaded : Functions... { using Functions::operator()...; };

// 纠删码事务借此分派初始化操作，各分支接收只读的备选值。
template <typename Variant, typename... Functions>
auto match(Variant const& variant, Functions... functions)
{
    // 将按值传入的处理函数转交给临时访问器，本次调用同步返回所选分支的结果。
    return std::visit(overloaded{std::forward<Functions>(functions)...}, variant);
}

#endif
