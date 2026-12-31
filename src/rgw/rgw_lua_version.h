#pragma once

#include <lua.hpp>
#include <string>

namespace rgw::lua {

// 以编译所用 Lua 的主次版本拼接模块搜索目录，省略补丁版本。
const std::string CEPH_LUA_VERSION(LUA_VERSION_MAJOR "." LUA_VERSION_MINOR);

}

