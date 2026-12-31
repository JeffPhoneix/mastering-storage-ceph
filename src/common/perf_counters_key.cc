#include "common/perf_counters_key.h"

#include <algorithm>
#include <iterator>
#include <numeric>

namespace ceph::perf_counters {
namespace detail {

// use a null character to delimit strings
// 零字节计入键长，查找和比较都需保留它之后的内容。
constexpr char DELIMITER = '\0';


// write a delimited string to the output
// 写入一个字段并返回下个字段的起点。
auto write(std::string_view str, std::output_iterator<char> auto out)
{
  // 按视图长度复制正文，再显式补一个终止符。
  out = std::copy(str.begin(), str.end(), out);
  *(out++) = DELIMITER;
  return out;
}

// return the encoded size of a label
// 每对标签有两个分隔符，空值也占一个终止字节。
inline std::size_t label_size(const label_pair& l)
{
  return l.first.size() + sizeof(DELIMITER)
      + l.second.size() + sizeof(DELIMITER);
}

// an output iterator that writes label_pairs to a flat buffer
// 把按标签对输出的算法适配到连续字节区。
template <std::contiguous_iterator Iterator>
class label_insert_iterator {
  // 底层位置按字节移动，外层算法按标签推进。
  using base_iterator = Iterator;

  // 由赋值代理记录变长字段实际消耗的空间。
  struct label_writer {
    // 始终指向下个字段的首字节。
    base_iterator pos; // write position

    // 先写名再写值，每次接续上次返回的游标。
    label_writer& operator=(const label_pair& l) {
      pos = write(l.first, pos);
      pos = write(l.second, pos);
      return *this;
    }
  };
  // 保存真实写入位置，供合并后裁剪结果。
  label_writer label;

 public:
  using difference_type = std::ptrdiff_t;
  using value_type = label_writer;
  using reference = value_type&;

  // 默认构造尚未指定可写位置。
  label_insert_iterator() = default;
  // 从已扩展字符串的空闲区起点开始写。
  label_insert_iterator(base_iterator begin) : label{begin} {
    static_assert(std::output_iterator<label_insert_iterator, label_pair>);
  }

  // increments are noops
  // 赋值时已跨过整对字段，递增不能再跳过字节。
  label_insert_iterator& operator++() { return *this; }
  label_insert_iterator operator++(int) { return *this; }

  // can only dereference to assign
  // 返回代理引用，让赋值更新当前迭代器的游标。
  reference operator*() { return label; }

  // return the wrapped iterator position
  // 取实际尾后位置以计算编码长度。
  base_iterator base() { return label.pos; }
};

// compare label_pairs by their key only
// 按名排序让同名不同值的标签排在一起。
bool label_key_less(const label_pair& lhs, const label_pair& rhs)
{
  return lhs.first < rhs.first;
}
// 去重也只比较名称，与集合合并的顺序一致。
bool label_key_equal(const label_pair& lhs, const label_pair& rhs)
{
  return lhs.first == rhs.first;
}

// 先确定规范化键的长度，再一次写完所有字段。
std::string create(std::string_view counter_name,
                   label_pair* begin, label_pair* end)
{
  // sort the input labels and remove duplicate keys
  // 排序不稳定，同批重复名不能依赖原顺序选择保留值。
  std::sort(begin, end, label_key_less);
  // 缩短有效区间，计长和复制都忽略重复项。
  end = std::unique(begin, end, label_key_equal);

  // calculate the total size and preallocate the buffer
  // 从名称及其终止符起算，累加各对标签占用的字节。
  auto size = std::accumulate(begin, end,
                              counter_name.size() + sizeof(DELIMITER),
                              [] (std::size_t sum, const label_pair& l) {
                                return sum + label_size(l);
                              });
  std::string result;
  // 先建立可写范围，避免写入期间扩容使游标失效。
  result.resize(size);

  // copy out the counter name and labels
  auto out = result.begin();
  // 写完组名后按排序结果连续写入标签。
  out = write(counter_name, out);
  std::copy(begin, end, label_insert_iterator{out});

  return result;
}

// 把新增标签与原键中的有序标签合并，保留原输入。
std::string insert(const char* begin1, const char* end1,
                   label_pair* begin2, label_pair* end2)
{
  // sort the input labels and remove duplicate keys
  // 新增区间先单独排序去重，原键应已按同一规则排序。
  std::sort(begin2, end2, label_key_less);
  end2 = std::unique(begin2, end2, label_key_equal);

  // find the first delimiter that marks the end of the counter name
  // 首个分隔符之前是名称，找不到时整段都是名称。
  auto pos = std::find(begin1, end1, DELIMITER);

  // calculate the total size and preallocate the buffer
  // 先按没有跨区间重名的情况估算长度上限。
  auto size = std::distance(begin1, end1);
  // 普通名称可能没有终止符，需为它额外留一个字节。
  if (pos == end1) { // add a delimiter if the key doesn't have one
    size += sizeof(DELIMITER);
  }
  // 仅为本轮去重后保留的标签预留空间。
  size = std::accumulate(begin2, end2, size,
                         [] (std::size_t sum, const label_pair& l) {
                           return sum + label_size(l);
                         });
  std::string result;
  result.resize(size);

  // copy the counter name without the delimiter
  // 先复制名称正文，统一在新串中添加终止符。
  auto out = std::copy(begin1, pos, result.begin());
  // 若旧键有分隔符，把输入位置推进到首个标签。
  if (pos != end1) {
    ++pos; // advance past the delimiter
  }
  // 无论原键是否带终止符，名称后都只写一个。
  *(out++) = DELIMITER;

  // merge the two sorted input ranges, drop any duplicate keys, and write
  // them to output. the begin2 range is first so that new input labels can
  // replace existing duplicates
  // 新标签作第一输入，集合并集遇到同名旧项时保留新值。
  auto end = std::set_union(begin2, end2,
                            label_iterator{pos, end1},
                            label_iterator{end1, end1},
                            label_insert_iterator{out},
                            label_key_less);
  // fix up the size in case set_union() removed any duplicates
  // 按代理实际写入长度截短结果，避免尾部多余零字节参与键比较。
  result.resize(std::distance(result.begin(), end.base()));

  return result;
}

// 返回名称视图，没有分隔符时覆盖完整输入。
std::string_view name(const char* begin, const char* end)
{
  auto pos = std::find(begin, end, DELIMITER);
  return {begin, pos};
}

// 截取名称终止符之后的字节供标签迭代。
std::string_view labels(const char* begin, const char* end)
{
  auto pos = std::find(begin, end, DELIMITER);
  // 没有标签时直接返回空视图，避免越过尾后位置。
  if (pos == end) {
    return {};
  }
  return {std::next(pos), end};
}

} // namespace detail


// 无标签也走统一编码路径，保留组名终止符。
std::string key_create(std::string_view counter_name)
{
  label_pair* end = nullptr;
  return detail::create(counter_name, end, end);
}

// 按完整边界切出名称，无需分配新串。
std::string_view key_name(std::string_view key)
{
  return detail::name(key.begin(), key.end());
}

// 返回惰性范围，遍历时才解析各对字段。
label_range key_labels(std::string_view key)
{
  return detail::labels(key.begin(), key.end());
}


// 预读第一对，使非空迭代器构造后即可解引用。
label_iterator::label_iterator(base_iterator begin, base_iterator end)
    : state(make_state(begin, end))
{
  static_assert(std::forward_iterator<label_iterator>);
}

// 从上次停留位置读取下一对，残缺尾部按结束处理。
void label_iterator::advance(std::optional<iterator_state>& s)
{
  // 先在剩余区间内寻找标签名终点。
  auto d = std::find(s->pos, s->end, detail::DELIMITER);
  // 名称不完整则清空状态，终止遍历。
  if (d == s->end) { // no delimiter for label key
    s = std::nullopt;
    return;
  }
  // 借用名称字节并跳到值的起点。
  s->label.first = std::string_view{s->pos, d};
  s->pos = std::next(d);

  // 值也必须有终止符，相邻分隔符可以表示空值。
  d = std::find(s->pos, s->end, detail::DELIMITER);
  // 值缺少终止符时连同刚读到的名称一起丢弃。
  if (d == s->end) { // no delimiter for label name
    s = std::nullopt;
    return;
  }
  // 保存完整值视图并越过终止符，为下次扫描定位。
  s->label.second = std::string_view{s->pos, d};
  s->pos = std::next(d);
}

// 先建立有界游标，再按递增时的规则解析首对。
auto label_iterator::make_state(base_iterator begin, base_iterator end)
    -> std::optional<iterator_state>
{
  std::optional state = iterator_state{begin, end};
  // 空输入或残缺首对都会产生结束状态。
  advance(state);
  return state;
}

// 原地推进后返回自身，供连续遍历。
label_iterator& label_iterator::operator++()
{
  advance(state);
  return *this;
}

// 先复制游标和当前标签，再推进原迭代器。
label_iterator label_iterator::operator++(int)
{
  label_iterator tmp = *this;
  advance(state);
  return tmp;
}

} // namespace ceph::perf_counters
