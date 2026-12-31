#include "debug.h"

#include "include/compat.h"

#include "MemoryModel.h"
#if defined(__linux__)
#include <malloc.h>
#endif

#include <charconv>

#include "common/fmt_common.h"


#define dout_subsys ceph_subsys_

using namespace std;
// 采样结果沿用公开快照类型，未读到的字段保留初值。
using mem_snap_t = MemoryModel::mem_snap_t;

// 按标签提取状态行中的十进制数值，保留文件原单位。
inline bool MemoryModel::cmp_against(
    const std::string &ln,
    std::string_view param,
    long &v) const
{
  // 标签后不足十个字符的短行直接跳过。
  if (ln.size() < (param.size() + 10)) {
    return false;
  }
  // 只接受行首匹配，避免误把其他字段中的同名文本当成标签。
  if (ln.starts_with(param)) {
    auto p = ln.c_str();
    auto s = p + param.size();
    // charconv does not like leading spaces
    // 跳过数值前的空格和制表符，定位首个数字。
    while (*s && isblank(*s)) {
      s++;
    }
    // 只读取数字前缀，不转换尾部单位，也不检查转换错误。
    from_chars(s, p + ln.size(), v);
    // 命中标签即计为找到一项，即便转换未写入新值。
    return true;
  }
  return false;
}


// 从可读写映射中筛选匿名段及指定标签，累加虚拟地址跨度。
tl::expected<int64_t, std::string> MemoryModel::get_mapped_heap()
{
  // 构造时未能打开映射文件则向上层报告，交由完整采样降级。
  if (!proc_maps.is_open()) {
    return tl::unexpected("unable to open proc/maps");
  }
  // always rewind before reading
  // 先清除上轮读到末尾的状态，才能回到文件开头。
  proc_maps.clear();
  proc_maps.seekg(0);

  int64_t heap = 0;

  // 每轮解析一条映射，直到文件末尾。
  while (proc_maps.is_open() && !proc_maps.eof()) {
    string line;
    getline(proc_maps, line);

    // 长度不足预期最短记录时忽略整行。
    if (line.length() < 48) {
      // a malformed line. We expect at least
      // '560c03f8d000-560c03fae000 rw-p 00000000 00:00 0'
      continue;
    }

    const char* start = line.c_str();
    const char* dash = start;
    // 找到起止地址之间的连字符，缺失时无法计算跨度。
    while (*dash && *dash != '-')
      dash++;
    if (!*dash)
      continue;
    const char* end = dash + 1;
    // 再找结束地址后的空格，缺失时跳过该段。
    while (*end && *end != ' ')
      end++;
    if (!*end)
      continue;

    // 保存地址字段的右边界，再前进到权限字段。
    auto addr_end = end;
    end++;
    const char* mode = end;

    /*
     * anything 'rw' and anon is assumed to be heap.
     * But we should count lines with inode '0' and '[heap]' as well
     */
    // 只计同时允许读写的区域，排除只读和只执行映射。
    if (mode[0] != 'r' || mode[1] != 'w') {
      continue;
    }

    // 越过四字符权限和一个空格，检查偏移、设备号和索引节点号。
    auto the_rest = line.substr(5 + end - start);
    // 仅保留以这组零值开头的记录。
    if (!the_rest.starts_with("00000000 00:00 0")) {
      continue;
    }

    // 用视图检查剩余标记，避免复制路径。
    std::string_view final_token{the_rest.begin() + sizeof("00000000 00:00 0") - 1,
                                 the_rest.end()};
    // 尾部很短或以堆、栈标签结尾都纳入估算，不能据此推断实际存活对象大小。
    if (final_token.size() < 3 ||
        final_token.ends_with("[heap]") || final_token.ends_with("[stack]")) {
      // calculate and sum the size of the heap segment
      uint64_t as{0ull};
      // 起止地址均按十六进制读取，转换结果未另行校验。
      from_chars(start, dash, as, 16);
      uint64_t ae{0ull};
      from_chars(dash + 1, addr_end, ae, 16);
      //     fmt::print("\t\tas:{:x} ae:{:x} -> {}\n", as, ae, ((ae - as) >> 10));
      // 结束地址不属于区间，直接相减即本段字节数。
      long size = ae - as;
      heap += size;
    }
  }

  return heap;
}


// 组合状态计数与映射估算，两次读取并非同一时刻的原子快照。
tl::expected<mem_snap_t, std::string> MemoryModel::full_sample()
{
  // 缺少主状态文件时不能提供快照，返回错误给维护线程。
  if (!proc_status.is_open()) {
    return tl::unexpected("unable to open proc/status");
  }
  // always rewind before reading
  // 清除上次采样的流状态并从头读取当前内容。
  proc_status.clear();
  proc_status.seekg(0);

  // 每轮重新置零，避免缺失字段沿用旧样本。
  mem_snap_t s;
  // we will be looking for 6 entries
  int yet_to_find = 6;

  // 找够六项就提前停止，文件先结束也保留已读部分。
  while (!proc_status.eof() && yet_to_find > 0) {
    string ln;
    getline(proc_status, ln);

    // 按短路顺序匹配各标签，一行最多消耗一个名额。
    if (cmp_against(ln, "VmSize:", s.size) ||
	cmp_against(ln, "VmRSS:", s.rss) || cmp_against(ln, "VmHWM:", s.hwm) ||
	cmp_against(ln, "VmLib:", s.lib) ||
	cmp_against(ln, "VmPeak:", s.peak) ||
	cmp_against(ln, "VmData:", s.data)) {
      yet_to_find--;
    }
  }

  // get heap size
  // 映射文件不可用时仅把估算值置零，其余字段照常返回。
  s.heap = static_cast<long>(get_mapped_heap().value_or(0));
  return s;
}
