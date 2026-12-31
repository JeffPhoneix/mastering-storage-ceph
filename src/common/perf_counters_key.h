#pragma once

#include <optional>
#include <string>
#include <utility>

namespace ceph::perf_counters {

// 名称和值都借用原字节区，使用期间须保持底层存储有效。
/// A key/value pair representing a perf counter label
using label_pair = std::pair<std::string_view, std::string_view>;


// 排序去重后返回拥有全部字节的键，字段内不能含分隔用的零字节。
/// \brief Construct a key for a perf counter and set of labels.
///
/// Returns a string of the form "counter_name\0key1\0val1\0key2\0val2\0",
/// where label pairs are sorted by key with duplicates removed.
///
/// This string representation avoids extra memory allocations associated
/// with map<string, string>. It also supports the hashing and comparison
/// operators required for use as a key in unordered and ordered containers.
///
/// Example:
/// \code
///   std::string key = key_create("counter_name", {
///         {"key1", "val1"}, {"key2", "val2"}
///       });
/// \endcode
template <std::size_t Count>
std::string key_create(std::string_view counter_name,
                       label_pair (&&labels)[Count]);

// 无标签键也保留名称后的终止符。
/// \brief Construct a key for a perf counter without labels.
/// \overload
std::string key_create(std::string_view counter_name);

// 向有序键合并新标签，遇到与旧键同名的标签时采用新值。
/// \brief Insert additional labels into an existing key.
///
/// This returns a new string without modifying the input. The returned
/// string has labels in sorted order and no duplicate keys.
template <std::size_t Count>
std::string key_insert(std::string_view key,
                       label_pair (&&labels)[Count]);

// 只借用首个分隔符之前的名称，供集合按组归类。
/// \brief Return the counter name for a given key.
std::string_view key_name(std::string_view key);


// 每步解析一对标签，迭代器及其视图都依赖原键的存储。
/// A forward iterator over label_pairs encoded in a key
class label_iterator {
 public:
  // 按字节指针限定范围，内嵌零字节不会截断整个键。
  using base_iterator = const char*;
  // 用有符号差值表示位置间距。
  using difference_type = std::ptrdiff_t;
  // 解引用得到名称和值的视图对。
  using value_type = label_pair;
  // 指针和引用都只允许读取当前缓存的标签。
  using pointer = const value_type*;
  using reference = const value_type&;

  // 默认空状态充当结束位置。
  label_iterator() = default;
  // 从给定区间预读首个完整标签。
  label_iterator(base_iterator begin, base_iterator end);

  // 前置递增返回推进后的自身。
  label_iterator& operator++();
  // 后置递增保留旧位置的副本。
  label_iterator operator++(int);

  // 引用随迭代器推进而更新，留存时应复制视图对。
  reference operator*() const { return state->label; }
  // 返回内部标签地址，不能在迭代器销毁后使用。
  pointer operator->() const { return &state->label; }

  // 空状态之间相等，残缺尾部与正常耗尽共用终点。
  auto operator<=>(const label_iterator& rhs) const = default;

 private:
  // 非空状态保存本次解析结果和下次扫描范围。
  struct iterator_state {
    // 下一个标签名的起点。
    base_iterator pos; // end of current label
    // 查找终止符时不可越过原标签区尾端。
    base_iterator end; // end of buffer
    // 两个视图均不含字段终止符。
    label_pair label; // current label

    // 迭代器副本按游标、终点和当前标签比较。
    auto operator<=>(const iterator_state& rhs) const = default;
  };
  // an empty state represents a past-the-end iterator
  // 没有完整字段对时不保留解析状态。
  std::optional<iterator_state> state;

  // find the next two delimiters and construct the label string views
  // 找到两个分隔符才交付下一对视图。
  static void advance(std::optional<iterator_state>& s);

  // try to parse the first label pair
  // 从半开区间建立初始状态，空区间直接得到终点。
  static auto make_state(base_iterator begin, base_iterator end)
      -> std::optional<iterator_state>;
};

// 借用名称后面的字节区，按需生成只读迭代器。
/// A sorted range of label_pairs
class label_range {
  // 长度包含最后一个标签值的终止符。
  std::string_view buffer;
 public:
  // 两种遍历入口共享只读迭代器类型。
  using iterator = label_iterator;
  using const_iterator = label_iterator;

  // 保存视图时不复制标签内容。
  label_range(std::string_view buffer) : buffer(buffer) {}

  // 每次开始遍历都独立解析首对字段。
  const_iterator begin() const { return {buffer.begin(), buffer.end()}; }
  const_iterator cbegin() const { return {buffer.begin(), buffer.end()}; }

  // 普通和常量遍历都以空状态结束。
  const_iterator end() const { return {}; }
  const_iterator cend() const { return {}; }
};

// 跳过计数器名后按完整标签对遍历。
/// \brief Return the sorted range of label_pairs for a given key.
///
/// Example:
/// \code
///   for (label_pair label : key_labels(key)) {
///     std::cout << label.first << ":" << label.second << std::endl;
///   }
/// \endcode
label_range key_labels(std::string_view key);


namespace detail {

// 原地重排输入标签，将编码结果写到新串。
std::string create(std::string_view counter_name,
                   label_pair* begin, label_pair* end);

// 旧键按字节读取，新增标签区间可就地排序。
std::string insert(const char* begin1, const char* end1,
                   label_pair* begin2, label_pair* end2);

} // namespace detail

// 利用数组边界确定标签数量，统一交给编码实现。
template <std::size_t Count>
std::string key_create(std::string_view counter_name,
                       label_pair (&&labels)[Count])
{
  return detail::create(counter_name, std::begin(labels), std::end(labels));
}

// 传递完整键长，避免第一个零字节截断其余字段。
template <std::size_t Count>
std::string key_insert(std::string_view key,
                       label_pair (&&labels)[Count])
{
  return detail::insert(key.begin(), key.end(),
                        std::begin(labels), std::end(labels));
}

} // namespace ceph::perf_counters
