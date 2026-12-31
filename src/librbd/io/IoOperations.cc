// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/algorithm/string.hpp>
#include <boost/lexical_cast/try_lexical_convert.hpp>

#include "librbd/io/Types.h"
#include "librbd/io/IoOperations.h"

#include <map>
#include <vector>

namespace librbd {
namespace io {

#define RBD_IO_OPERATION_NAME_READ                 "read"
#define RBD_IO_OPERATION_NAME_WRITE                "write"
#define RBD_IO_OPERATION_NAME_DISCARD              "discard"
#define RBD_IO_OPERATION_NAME_WRITE_SAME           "write_same"
#define RBD_IO_OPERATION_NAME_COMPARE_AND_WRITE    "compare_and_write"

// 镜像配置用此表解析限速排除项，反向转换也按名称排序。
static const std::map<std::string, uint64_t> RBD_IO_OPERATION_MAP = {
  {RBD_IO_OPERATION_NAME_READ, RBD_IO_OPERATION_READ},
  {RBD_IO_OPERATION_NAME_WRITE, RBD_IO_OPERATION_WRITE},
  {RBD_IO_OPERATION_NAME_DISCARD, RBD_IO_OPERATION_DISCARD},
  {RBD_IO_OPERATION_NAME_WRITE_SAME, RBD_IO_OPERATION_WRITE_SAME},
  {RBD_IO_OPERATION_NAME_COMPARE_AND_WRITE, RBD_IO_OPERATION_COMPARE_AND_WRITE},
};
// 若新增更高位的操作，编译期提示同步核对名称表。
static_assert((RBD_IO_OPERATION_COMPARE_AND_WRITE << 1) > RBD_IO_OPERATIONS_ALL,
		          "new RBD io operation added");

// 输出已识别的操作名，未识别的位只用于可选提示。
std::string rbd_io_operations_to_string(uint64_t operations,
                                        std::ostream *err)
{
  std::string r;
  // 按字符串键顺序遍历，输出顺序与位编号无关。
  for (auto& i : RBD_IO_OPERATION_MAP) {
    // 只输出掩码中已置位的操作。
    if (operations & i.second) {
      // 从第二个名称起添加分隔符，空掩码返回空串。
      if (!r.empty()) {
      r += ",";
      }
      // 追加当前名称后清除对应位，便于最后识别未知位。
      r += i.first;
      operations &= ~i.second;
    }
  }
  // 只在提供错误流且仍有未知位时报告剩余掩码。
  if (err && operations) {
    *err << "ignoring unknown io operation mask 0x"
	 << std::hex << operations << std::dec;
  }
  return r;
}

// 解析限速排除项时优先尝试把整串作为数值读取。
uint64_t rbd_io_operations_from_string(const std::string& orig_value,
		                       std::ostream *err)
{
  // 从空掩码开始，名称路径会逐项累加。
  uint64_t operations = 0;
  std::string value = orig_value;
  // 只清理副本两端的空白，保留调用方输入。
  boost::trim(value);

  // empty string means default operations
  // 全空白与空串同样返回默认掩码，当前值为零。
  if (!value.size()) {
    return RBD_IO_OPERATIONS_DEFAULT;
  }

  // Try to parse as numeric value first
  // 整串转换成功后按数值处理，不再逐项匹配名称。
  if (boost::conversion::try_lexical_convert(value, operations)) {
    // drop unrecognized bits
    // 用已知位的补集提取无法识别的部分。
    uint64_t unsupported_operations = (operations & ~RBD_IO_OPERATIONS_ALL);
    // 数字输入含有未知位时也保留其中的有效操作。
    if (unsupported_operations != 0ull) {
      // 无论是否报告错误，都先滤掉不支持的位。
      operations &= RBD_IO_OPERATIONS_ALL;
      // ImageCtx 读取 rbd_qos_exclude_ops 时传空错误流，只把有效位交给限速层。
      if (err) {
	*err << "ignoring unknown operation mask 0x"
             << std::hex << unsupported_operations << std::dec;
      }
    }
  } else {
    // operation name list?
    // 只跟踪是否已经输出过错误，以便分隔多条提示。
    bool errors = false;
    std::vector<std::string> operation_names;
    // 按逗号拆分，连续分隔符会留下空名称。
    boost::split(operation_names, value, boost::is_any_of(","));
    // 逐项去掉两侧空白，再按原大小写精确查表。
    for (auto operation_name: operation_names) {
      boost::trim(operation_name);
      auto operation_it = RBD_IO_OPERATION_MAP.find(operation_name);
      // 已知名称参与计算，未知项不阻断后续解析。
      if (operation_it != RBD_IO_OPERATION_MAP.end()) {
	// 这里使用加法，重复输入两个读操作会进位为写操作位。
	operations += operation_it->second;
      // 未知名称仅在指定错误流时报告。
      } else if (err) {
	// 后续错误前添加分隔符，首条错误只设置标记。
	if (errors) {
	  *err << ", ";
	} else {
	  errors = true;
	}
	*err << "ignoring unknown operation " << operation_name;
      }
    }
  }
  // 名称路径直接返回累加结果，没有再次按已知位过滤。
  return operations;
}

} // namespace io
} // namespace librbd
