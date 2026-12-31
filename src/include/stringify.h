#ifndef __CEPH_STRINGIFY_H
#define __CEPH_STRINGIFY_H

#include <string>
#include <sstream>

// 通过类型自身的流插入运算生成字符串，返回值独立于流的寿命。
template<typename T>
inline std::string stringify(const T& a) {
// 指定的 GCC 分支按线程和模板实例复用流，只清空内容，格式标志和错误状态可保留。
// 其他分支每次调用都构造局部流。
#if defined(__GNUC__) && !(defined(__clang__) || defined(__INTEL_COMPILER))
  static __thread std::ostringstream ss;
  ss.str("");
#else
  std::ostringstream ss;
#endif
  // 插入操作决定文本表示，同线程递归复用同一实例时会共用缓冲区。
  ss << a;
  return ss.str();
}

// 按迭代顺序拼接半开区间内的字符串，空区间返回默认构造的结果。
template <class T, class A>
T joinify(const A &begin, const A &end, const T &t)
{
  T result;
  // 每轮追加当前元素，结束迭代器本身不解引用。
  for (A it = begin; it != end; it++) {
    // 按已累积的内容判断是否加分隔符，因此开头的空元素不会留下分隔符。
    if (!result.empty())
      result.append(t);
    // 即便当前元素为空，也保留本轮已经追加的分隔符。
    result.append(*it);
  }
  return result;
}

#endif
