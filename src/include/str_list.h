#ifndef CEPH_STRLIST_H
#define CEPH_STRLIST_H

#include <list>
#include <string>
#include <string_view>
#include <vector>

namespace ceph {

// 逐段借用输入字符，回调若要长期保存内容需自行复制或维持原串寿命。
/// Split a string using the given delimiters, passing each piece as a
/// (non-null-terminated) std::string_view to the callback.
template <typename Func> // where Func(std::string_view) is a valid call
void for_each_substr(std::string_view s, const char *delims, Func&& f)
{
  // 跳过开头任意多个分隔字符，空串和全分隔符输入都不回调。
  auto pos = s.find_first_not_of(delims);
  // 每轮从下一个非分隔字符开始，因此不会产生空字段。
  while (pos != s.npos) {
    // 只移动视图起点，后续位置都相对新起点计算。
    s.remove_prefix(pos); // trim delims from the front
    // 任一分隔字符都可结束本段，找不到时取到串尾。
    auto end = s.find_first_of(delims);
    // 同步交付当前视图，末尾不保证有空字符。
    f(s.substr(0, end));
    // 跳过连续分隔符，最后一段没有分隔符时搜索也随之结束。
    pos = s.find_first_not_of(delims, end);
  }
}

} // namespace ceph

// 用默认分隔字符拆分并替换原链表，等号也会切开字段。
/**
 * Split **str** into a list of strings, using the ";,= \t" delimiters and output the result in **str_list**.
 * 
 * @param [in] str String to split and save as list
 * @param [out] str_list List modified containing str after it has been split
**/
extern void get_str_list(const std::string& str,
			 std::list<std::string>& str_list);

// 先清空输出链表，再按出现顺序复制各个非空片段。
/**
 * Split **str** into a list of strings, using the **delims** delimiters and output the result in **str_list**.
 * 
 * @param [in] str String to split and save as list
 * @param [in] delims characters used to split **str**
 * @param [out] str_list List modified containing str after it has been split
**/
extern void get_str_list(const std::string& str,
                         const char *delims,
			 std::list<std::string>& str_list);

// 返回独立持有字符的链表，省略分隔集时使用默认规则。
std::list<std::string> get_str_list(const std::string& str,
                                    const char *delims = ";,= \t");

// 默认规则会跳过重复分隔符，输出向量不保留旧内容。
/**
 * Split **str** into a vector of strings, using the ";,= \t" delimiters and output the result in **str_vec**.
 * 
 * @param [in] str String to split and save as Vector
 * @param [out] str_vec Vector modified containing str after it has been split
**/
void get_str_vec(std::string_view str, std::vector<std::string>& str_vec);

// 自定义分隔集中的每个字符都单独生效，结果复制到向量。
/**
 * Split **str** into a vector of strings, using the **delims** delimiters and output the result in **str_vec**.
 * 
 * @param [in] str String to split and save as Vector
 * @param [in] delims characters used to split **str**
 * @param [out] str_vec Vector modified containing str after it has been split
**/
void get_str_vec(std::string_view str,
                 const char *delims,
                 std::vector<std::string>& str_vec);

// 按值返回拆分结果，原视图失效后仍可使用其中的字符串。
std::vector<std::string> get_str_vec(std::string_view str,
                                     const char *delims = ";,= \t");

// 只在相邻元素之间拼接分隔串，保留空元素的位置。
/**
 * Return a String containing the vector **v** joined with **sep**
 * 
 * If **v** is empty, the function returns an empty string
 * For each element in **v**,
 * it will concatenate this element and **sep** with result
 * 
 * @param [in] v Vector to join as a String
 * @param [in] sep String used to join each element from **v**
 * @return empty string if **v** is empty or concatenated string
**/
inline std::string str_join(const std::vector<std::string>& v, const std::string& sep)
{
  // 空向量没有首项，直接返回空串。
  if (v.empty())
    return std::string();
  // 用首项初始化结果，避免开头多出分隔串。
  auto i = v.cbegin();
  std::string r = *i;
  // 从第二项开始，每轮先加分隔串再加元素本身。
  for (++i; i != v.cend(); ++i) {
    r += sep;
    r += *i;
  }
  return r;
}

#endif
