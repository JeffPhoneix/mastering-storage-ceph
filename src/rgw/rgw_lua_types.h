#pragma once

#include <string>
#include <vector>

namespace rgw::lua {

// Can hold Lua script or bytecode
// 字符串承载源码，字符向量按实际字节数保存可含零字节的编译结果。
using LuaCodeType = std::variant<std::string, std::vector<char>>;
}
