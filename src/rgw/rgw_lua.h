#pragma once

#include <string>
#include <set>
#include "rgw_lua_version.h"
#include "rgw_lua_types.h"
#include "common/async/yield_context.h"
#include "common/dout.h"
#include "rgw_sal_fwd.h"

class DoutPrefixProvider;
class lua_State;
class rgw_user;
class DoutPrefixProvider;
namespace rgw::sal {
  class RadosStore;
  class LuaManager;
}

namespace rgw::lua {

// 脚本按执行阶段分开存放，同一租户可分别配置各阶段。
enum class context {
  // 普通请求在身份初始化和停用检查后、资源权限处理前运行。
  preRequest,
  // 普通 REST 请求通过限流后、执行前运行，批量删除则在各项实际删除前运行。
  postAuth,
  // 普通 REST 请求只要已有操作，提前失败也会进入收尾脚本入口，脚本返回码在此被忽略。
  postRequest,
  // 由后台线程使用空租户周期性读取。
  background,
  // 读取对象时接入下行数据过滤器。
  getData,
  // 写入对象时接入上行数据过滤器。
  putData,
  // 无法识别的阶段名以此值表示。
  none
};

// get context enum from string 
// the expected string the same as the enum (case insensitive)
// return "none" if not matched
// 将外部阶段名按忽略大小写的规则归一化。
context to_context(const std::string& s);

// 返回用于拼接脚本对象名的小写阶段名。
std::string to_string(context ctx);

// verify a lua script
// 只检查脚本能否加载，失败时通过引用交回原因。
bool verify(const std::string& script, std::string& err_msg);

// driver a lua script in a context
// 按租户与阶段写入源码，调用方另行决定是否预检。
int write_script(const DoutPrefixProvider *dpp, rgw::sal::LuaManager* manager, const std::string& tenant, optional_yield y, context ctx, const std::string& script);

// read the stored lua script from a context
// 只取源码，适用于后台执行及需要文本的调用者。
int read_script(const DoutPrefixProvider *dpp, rgw::sal::LuaManager* manager, const std::string& tenant, optional_yield y, context ctx, std::string& script);

// 同时返回代码载荷和状态码，请求入口先检查状态再使用载荷。
std::tuple<LuaCodeType, int> read_script_or_bytecode(const DoutPrefixProvider *dpp, rgw::sal::LuaManager* manager, const std::string& tenant, optional_yield y, context ctx);

// delete the stored lua script from a context
// 删除指定阶段的脚本，管理器缺失时返回不存在。
int delete_script(const DoutPrefixProvider *dpp, rgw::sal::LuaManager* manager, const std::string& tenant, optional_yield y, context ctx);

// 以完整包名去重，允许列表和安装失败列表共用此类型。
using packages_t = std::set<std::string>;

#ifdef WITH_RADOSGW_LUA_PACKAGES

// add a lua package to the allowlist
int add_package(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, optional_yield y, const std::string& package_name, bool allow_compilation);

// remove a lua package from the allowlist
int remove_package(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, optional_yield y, const std::string& package_name);

// list lua packages in the allowlist
int list_packages(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, optional_yield y, packages_t& packages);

// reload lua packages
int reload_packages(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, optional_yield y);

// install all packages from the allowlist
// return (by reference) the list of packages that failed to install
// and return (by reference) the temporary director in which the packages were installed
int install_packages(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
                     optional_yield y, const std::string& luarocks_path,
                     packages_t& failed_packages,
                     std::string& install_dir);

#endif
}

