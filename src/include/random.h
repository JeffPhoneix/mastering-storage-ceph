// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2017 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#ifndef CEPH_RANDOM_H
#define CEPH_RANDOM_H 1

#include <mutex>
#include <optional>
#include <random>
#include <type_traits>

// Workaround for https://gcc.gnu.org/bugzilla/show_bug.cgi?id=85494
// 按编译环境选择取种子的设备类型，伪随机序列由后面的引擎维护。
#ifdef __MINGW32__
#include <boost/random/random_device.hpp>

using random_device_t = boost::random::random_device;
#else
using random_device_t = std::random_device;
#endif

// Basic random number facility (see N3551 for inspiration):
namespace ceph::util {

inline namespace version_1_0_3 {

namespace detail {

// 仅按占用字节数选择端点类型，等宽时左端优先，混合符号时须留意转换。
template <typename T0, typename T1>
using larger_of = typename std::conditional<
                    sizeof(T0) >= sizeof(T1), 
                    T0, T1>
                  ::type;

// avoid mixing floating point and integers:
// 两端必须同属整数或同属浮点，防止混用两种区间语义。
template <typename NumberT0, typename NumberT1>
using has_compatible_numeric_types =
            std::disjunction<
                std::conjunction<
                    std::is_floating_point<NumberT0>, std::is_floating_point<NumberT1>
                >,
                std::conjunction<
                    std::is_integral<NumberT0>, std::is_integral<NumberT1>
                >
            >;


// Select the larger of type compatible numeric types:
// 兼容性检查失败就排除此重载，否则以较宽类型生成结果。
template <typename NumberT0, typename NumberT1>
using select_number_t = std::enable_if_t<detail::has_compatible_numeric_types<NumberT0, NumberT1>::value,
                                         detail::larger_of<NumberT0, NumberT1>>;

} // namespace detail

namespace detail {

// Choose default distribution for appropriate types:
// 整数均匀分布包含上下界，选择数组下标时最大值应为长度减一。
template <typename NumberT, 
          bool IsIntegral>
struct select_distribution
{
 using type = std::uniform_int_distribution<NumberT>;
};

// 浮点均匀分布采用左闭右开区间，适合与概率阈值比较。
template <typename NumberT>
struct select_distribution<NumberT, false>
{
 using type = std::uniform_real_distribution<NumberT>;
};

// 按结果类型选择默认分布，调用方也可显式指定分布类型。
template <typename NumberT>
using default_distribution = typename
    select_distribution<NumberT, std::is_integral<NumberT>::value>::type;

} // namespace detail

namespace detail {

// 返回当前线程中该引擎类型的持久状态。
template <typename EngineT>
EngineT& engine();

// 为共享引擎设置指定种子，使下一次抽样从新序列开始。
template <typename MutexT, typename EngineT, 
          typename SeedT = typename EngineT::result_type>
void randomize_rng(const SeedT seed, MutexT& m, EngineT& e)
{
  // 与共享抽样持同一把锁，避免重置和推进引擎状态交错。
  std::lock_guard<MutexT> lg(m);
  e.seed(seed);
}

// 用新的设备读数重置调用方提供的引擎。
template <typename MutexT, typename EngineT>
void randomize_rng(MutexT& m, EngineT& e)
{
  // 先在锁外构造本次取种子的设备。
  random_device_t rd;
 
  // 取值和播种都在锁内完成，离开作用域即放锁。
  std::lock_guard<MutexT> lg(m);
  e.seed(rd());
}

// 指定种子只影响当前线程中对应类型的引擎。
template <typename EngineT = std::default_random_engine,
          typename SeedT = typename EngineT::result_type>
void randomize_rng(const SeedT n)
{
  detail::engine<EngineT>().seed(n);
}

// 为本线程重新取种子，无需与其他线程争用引擎锁。
template <typename EngineT = std::default_random_engine>
void randomize_rng()
{
  random_device_t rd;
  detail::engine<EngineT>().seed(rd());
}

// 按线程和引擎类型延迟初始化，后续抽样沿用已推进的状态。
template <typename EngineT>
EngineT& engine()
{
  // 空值标记本线程还没有构造这种引擎。
  thread_local std::optional<EngineT> rng_engine;

  // 仅首次访问需要初始化，避免每次抽样都重新播种。
  if (!rng_engine) {
    // 先使可选值有效，播种函数再次进入此入口时就不会递归初始化。
    rng_engine.emplace(EngineT());
    // 设备播种若抛出异常，前一步构造的引擎已经存在。
    randomize_rng<EngineT>();
  }

  // 返回引用让分布直接推进同一个序列。
  return *rng_engine;
}

} // namespace detail

namespace detail {

// 显式引擎版本不加锁，由调用者保证访问期间没有并发修改。
template <typename NumberT,
          typename DistributionT = detail::default_distribution<NumberT>,
          typename EngineT>
NumberT generate_random_number(const NumberT min, const NumberT max,
                               EngineT& e)
{
  // 本次调用独立构造分布，不跨调用共享分布状态。
  DistributionT d { min, max };

  using param_type = typename DistributionT::param_type;
  // 按传入区间消费引擎并返回一次抽样结果。
  return d(e, param_type { min, max });
}

// 共享引擎版本由调用方同时提供与之配套的锁。
template <typename NumberT,
          typename MutexT,
          typename DistributionT = detail::default_distribution<NumberT>,
          typename EngineT>
NumberT generate_random_number(const NumberT min, const NumberT max,
                               MutexT& m, EngineT& e)
{
  // 先在本地准备区间，减少访问共享引擎的持锁时间。
  DistributionT d { min, max };
 
  using param_type = typename DistributionT::param_type;
 
  // 锁覆盖一次抽样需要的全部引擎调用，与重新播种互斥。
  std::lock_guard<MutexT> lg(m);
  return d(e, param_type { min, max });
}

// 未传入实例时复用线程本地引擎，走无需互斥量的路径。
template <typename NumberT,
          typename DistributionT = detail::default_distribution<NumberT>,
          typename EngineT>
NumberT generate_random_number(const NumberT min, const NumberT max)
{
  return detail::generate_random_number<NumberT, DistributionT, EngineT>
          (min, max, detail::engine<EngineT>());
}

// 共享引擎的无边界入口默认按非负整数范围取值。
template <typename MutexT, 
          typename EngineT,
          typename NumberT = int,
          typename DistributionT = detail::default_distribution<NumberT>>
NumberT generate_random_number(MutexT& m, EngineT& e)
{
  return detail::generate_random_number<NumberT, MutexT, DistributionT, EngineT>
          (0, std::numeric_limits<NumberT>::max(), m, e);
}

// 只提供上界时补零为下界，仍沿用共享引擎的锁。
template <typename NumberT, typename MutexT, typename EngineT>
NumberT generate_random_number(const NumberT max, MutexT& m, EngineT& e)
{
  return generate_random_number<NumberT>(0, max, m, e);
}

} // namespace detail

// 公开的重新播种入口只重置调用线程的序列。
template <typename EngineT = std::default_random_engine>
void randomize_rng()
{
  detail::randomize_rng<EngineT>();
}

// 无参入口从零开始，即使结果类型有符号也不会取其负半区。
template <typename NumberT = int,
          typename DistributionT = detail::default_distribution<NumberT>,
          typename EngineT = std::default_random_engine>
NumberT generate_random_number()
{
  return detail::generate_random_number<NumberT, DistributionT, EngineT>
          (0, std::numeric_limits<NumberT>::max());
}

// 两端转换到选定类型后再构造默认分布，调用方需保证转换后的上下界有序。
template <typename NumberT0, typename NumberT1,
          typename NumberT = detail::select_number_t<NumberT0, NumberT1>
         >
NumberT generate_random_number(const NumberT0 min, const NumberT1 max)
{
  return detail::generate_random_number<NumberT,
                                        detail::default_distribution<NumberT>,
                                        std::default_random_engine>
                                       (static_cast<NumberT>(min), static_cast<NumberT>(max)); 
}

// 指定分布和外部引擎时直接使用所给状态，内部不代管同步。
template <typename NumberT0, typename NumberT1,
          typename DistributionT,
          typename EngineT,
          typename NumberT = detail::select_number_t<NumberT0, NumberT1>
		 >
NumberT generate_random_number(const NumberT min, const NumberT max,
                               EngineT& e)
{
 return detail::generate_random_number<NumberT,
                       DistributionT,
                       EngineT>(static_cast<NumberT>(min), static_cast<NumberT>(max), e);
}

// 单上界入口把零作为同类型下界，整数结果可能等于上界。
template <typename NumberT>
NumberT generate_random_number(const NumberT max)
{
 return generate_random_number<NumberT>(0, max);
}

// Function object:
// 对象形式把引擎保存在实例内，多个线程可通过加锁的调用运算符共享序列。
template <typename NumberT>
class random_number_generator final
{
  // 保护本实例经抽样和播种接口进行的状态变更。
  std::mutex l;
  // 供访问器返回的设备，默认播种辅助函数另建局部设备。
  random_device_t rd;
  // 同一实例的所有抽样都推进这个引擎。
  std::default_random_engine e;

  // 种子类型跟随引擎输出类型，与抽样结果类型分开。
  using seed_type = typename decltype(e)::result_type;
 
  public:
  // 对外声明分布结果及可直接访问的引擎和设备类型。
  using number_type         = NumberT;
  using random_engine_type  = decltype(e);
  using random_device_type  = decltype(rd);

  public:
  // 返回设备引用时不持锁，调用方自行安排并发访问。
  random_device_type& random_device() noexcept { return rd; } 
  // 直接操作引擎会绕开实例锁，不能和受锁抽样无同步地并发使用。
  random_engine_type& random_engine() noexcept { return e; }
 
  public:
  // 默认构造时用设备读数初始化实例序列。
  random_number_generator() {
    detail::randomize_rng(l, e);
  }
 
  // 显式参数用作种子，抽样范围仍由调用运算符决定。
  explicit random_number_generator(const seed_type seed) {
    detail::randomize_rng(seed, l, e);
  }

  // 移动只转移引擎状态，锁和设备重新构造，调用方须排除并发访问。
  random_number_generator(random_number_generator&& rhs)
   : e(std::move(rhs.e))
  {}
 
  public:
  // 禁止复制包含互斥量和设备的生成器。
  random_number_generator(const random_number_generator&)            = delete;
  random_number_generator& operator=(const random_number_generator&) = delete;
 
  public:
  // 无参辅助函数默认以 int 抽样，再转换为本实例的结果类型。
  NumberT operator()() { 
    return detail::generate_random_number(l, e); 
  }
 
  // 单上界调用在实例锁保护下从零开始取值。
  NumberT operator()(const NumberT max) { 
    return detail::generate_random_number<NumberT>(max, l, e); 
  }
 
  // 双端点调用保留指定类型对应的整数或浮点边界规则。
  NumberT operator()(const NumberT min, const NumberT max) { 
    return detail::generate_random_number<NumberT>(min, max, l, e); 
  }
 
  public:
  // 重置与抽样共用实例锁，后续调用从指定种子继续。
  void seed(const seed_type n) { 
    detail::randomize_rng(n, l, e); 
  }
};

// 推导指引只决定模板类型，构造时实参仍作为种子。
template <typename NumberT>
random_number_generator(const NumberT max) -> random_number_generator<NumberT>;

} // inline namespace version_*

} // namespace ceph::util

#endif
