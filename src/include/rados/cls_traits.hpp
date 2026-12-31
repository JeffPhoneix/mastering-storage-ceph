#pragma once
#include <type_traits>
#include "cls_flags.hpp"

// 将注册用的标志组合编码进类型，客户端可在构造请求前检查方法是否允许写入。
template <int Flags>
struct MethodTag {};

// Tags representing flags.
// 仅读取对象，如查询持锁者的 get_info。
using RdTag       = MethodTag<CLS_METHOD_RD>;
// 只声明写入，若方法还会增加读计数，就需要同时声明读位。
using WrTag       = MethodTag<CLS_METHOD_WR>;
// 单独指定分层策略，不声明读写能力。
using PromoteTag  = MethodTag<CLS_METHOD_PROMOTE>;

// Combinations of flags.
// 方法可以先读取现有状态再更新对象，如 break_lock。
using RdWrTag     = MethodTag<CLS_METHOD_RD | CLS_METHOD_WR>;
// assert_locked 只检查锁状态，同时要求缓存层禁止代理到底层池。
using RdPromoteTag = MethodTag<CLS_METHOD_RD | CLS_METHOD_PROMOTE>;
// 写方法禁止代理到底层池，提升对象的要求不会补上读位。
using WrPromoteTag = MethodTag<CLS_METHOD_WR | CLS_METHOD_PROMOTE>;
// lock 既检查又更新锁状态，并禁止缓存层代理该调用。
using RdWrPromoteTag = MethodTag<CLS_METHOD_RD | CLS_METHOD_WR | CLS_METHOD_PROMOTE>;

// 客户端与注册端共用方法描述，注册器的 ClassDef 限定它能接收哪个对象类的方法。
template <typename Tag, typename ClassDef>
struct ClsMethod {
  // 客户端用类名定位对象类，注册端则已持有对应的类句柄。
  const char* cls;
  // 类内方法名既是注册键，也是客户端构造调用时传给 OSD 的查找键。
  const char* name;

  // 从类定义取得类名并借用传入的方法名，两段字符串都须在使用期间保持有效。
  constexpr ClsMethod(const char* n) : cls(ClassDef::name), name(n) {}
};

// Traits to map Tags to properties
// 主模板不提供默认权限，其他标签要提供特化才能查询属性。
template <typename T> struct FlagTraits;

// 从标签类型还原整组标志，供注册器和客户端分别取用。
template <int Flags>
struct FlagTraits<MethodTag<Flags>> {

  // ClassRegistrar 将完整位掩码交给 OSD 注册，保留独立于读写位的分层要求。
  static constexpr int value = Flags;
  // 只读接口只排除写位，因此 PromoteTag 即使没有读位也能通过 aio_exec 的静态检查。
  static constexpr bool is_readonly = (Flags & CLS_METHOD_WR) == 0;
};

// 供模板直接查询只读兼容性，方法实际执行时的读写仍由 OSD 核对。
template <typename Tag>
constexpr bool is_safe_for_ro_v = FlagTraits<Tag>::is_readonly;