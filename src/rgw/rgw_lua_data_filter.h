#pragma once

#include "rgw_op.h"

class DoutPrefixProvider;

namespace rgw::lua {

// 读写过滤器共用脚本执行入口，每次调用只借用当前数据缓冲区。
class RGWObjFilter {
  // 保留请求状态指针，调用期间请求及其环境必须有效。
  req_state* const s;
  // 按值保存脚本，供同一请求的多次数据回调复用。
  const rgw::lua::LuaCodeType script;

public:
  // 构造时绑定请求和脚本，执行时再创建独立的解释器状态。
  RGWObjFilter(req_state* s,
      const rgw::lua::LuaCodeType& script) :
    s(s), script(script) {}

  // 将缓冲区、偏移与操作名暴露给脚本，返回值只反映脚本执行阶段。
  int execute(bufferlist& bl, off_t offset, const char* op_name) const;
};

// 读链在向下一层发送数据前调用脚本。
class RGWGetObjFilter : public RGWGetObj_Filter {
  // 复用请求与脚本配置，解释器状态不跨回调保存。
  const RGWObjFilter filter;

public:
  // 下游由读过滤链管理，本层只持有转发入口。
  RGWGetObjFilter(req_state* s,
      const rgw::lua::LuaCodeType& script,
      RGWGetObj_Filter* next) : RGWGetObj_Filter(next), filter(s, script) 
  {}

  // 随读过滤器释放本层保存的脚本。
  ~RGWGetObjFilter() override = default;

  // 脚本能看到整个缓冲区，下游仍按给定偏移和长度消费切片。
  int handle_data(bufferlist& bl,
                  off_t bl_ofs,
                  off_t bl_len) override;

};

// 写链在移交输入缓冲区之前允许脚本查看当前数据。
class RGWPutObjFilter : public rgw::putobj::Pipe {
  // 保存写请求对应的脚本执行配置。
  const RGWObjFilter filter;

public:
  // 绑定下游数据处理器，写入顺序由外层组装管线时决定。
  RGWPutObjFilter(req_state* s,
      const rgw::lua::LuaCodeType& script,
      rgw::sal::DataProcessor* next) : rgw::putobj::Pipe(next), filter(s, script) 
  {}

  // 释放本层配置，写入收尾仍由外层驱动。
  ~RGWPutObjFilter() override = default;

  // 保留逻辑字节偏移并向下游移交输入，包括空的冲刷请求。
  int process(bufferlist&& data, uint64_t logical_offset) override;
};
} // namespace rgw::lua

