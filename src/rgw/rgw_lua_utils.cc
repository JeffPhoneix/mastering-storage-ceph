#include <charconv> // for std::to_chars()
#include <string>
#include <variant>
#include <lua.hpp>
#include "common/ceph_context.h"
#include "common/debug.h"
#include "rgw_lua_utils.h"
#include "rgw_lua_version.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::lua {

// TODO - add the following generic functions
// lua_push(lua_State* L, const std::string& str)
// template<typename T> lua_push(lua_State* L, const std::optional<T>& val)
// lua_push(lua_State* L, const ceph::real_time& tp)

constexpr const char* RGWDebugLogAction{"RGWDebugLog"};

int RGWDebugLog(lua_State* L) 
{
  auto cct = reinterpret_cast<CephContext*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));

  auto message = luaL_checkstring(L, 1);
  ldout(cct, 20) << "Lua INFO: " << message << dendl;
  return 0;
}

void create_debug_action(lua_State* L, CephContext* cct) {
  lua_pushlightuserdata(L, cct);
  lua_pushcclosure(L, RGWDebugLog, ONE_UPVAL);
  lua_setglobal(L, RGWDebugLogAction);
}


void stack_dump(lua_State* L) {
  const auto top = lua_gettop(L);
  std::cout << std::endl << " ----------------  Stack Dump ----------------" << std::endl;
  std::cout << "Stack Size: " << top << std::endl;
  for (int i = 1, j = -top; i <= top; i++, j++) {
		std::cout << "[" << i << "," << j << "][" << luaL_typename(L, i) << "]: ";
    switch (lua_type(L, i)) {
      case LUA_TNUMBER:
        std::cout << lua_tonumber(L, i);
        break;
      case LUA_TSTRING:
        std::cout << lua_tostring(L, i);
        break;
      case LUA_TBOOLEAN:
        std::cout << (lua_toboolean(L, i) ? "true" : "false");
        break;
      case LUA_TNIL:
        std::cout << "nil";
        break;
      default:
        std::cout << lua_topointer(L, i);
        break;
    }
		std::cout << std::endl;
  }
  std::cout << "--------------- Stack Dump Finished ---------------" << std::endl;
}

// 为当前解释器设置与编译版本对应的脚本和动态模块搜索路径。
void set_package_path(lua_State* L, const std::string& install_dir) {
  // 没有安装目录时沿用原搜索配置。
  if (install_dir.empty()) {
    return;
  }
  // 只有全局包表存在时才能写入搜索字段。
  if (lua_getglobal(L, "package") != LUA_TTABLE) {
    return;
  }
  // 以模块名替换问号，通过版本目录选择源码。
  const auto path = install_dir+"/share/lua/"+CEPH_LUA_VERSION+"/?.lua";
  pushstring(L, path);
  // 用新模板覆盖原有源码搜索路径。
  lua_setfield(L, -2, "path");
  
  // 动态库依次从普通库目录和六十四位库目录查找。
  const auto cpath = install_dir+"/lib/lua/"+CEPH_LUA_VERSION+"/?.so;"+install_dir+"/lib64/lua/"+CEPH_LUA_VERSION+"/?.so";
  pushstring(L, cpath);
  // 将两个模板一起写入原生模块搜索字段。
  lua_setfield(L, -2, "cpath");
}

// 加载标准库后删去部分脚本入口，作用范围是当前解释器。
void open_standard_libs(lua_State* L) {
  // 先创建标准库全局项，后续才能按名称移除。
  luaL_openlibs(L);
  // 清除全局动态加载及文件执行函数。
  unsetglobal(L, "load");
  unsetglobal(L, "loadfile");
  unsetglobal(L, "loadstring");
  unsetglobal(L, "dofile");
  // 移除全局调试库名称。
  unsetglobal(L, "debug");
  // remove os.exit()
  // 操作系统表存在时只清除其中的退出函数。
  if (lua_getglobal(L, "os") == LUA_TTABLE) {
    lua_pushstring(L, "exit");
    lua_pushnil(L);
    // 用空值覆盖退出字段，其他字段仍保留。
    lua_settable(L, -3);
  }
}

// allocator function that verifies against maximum allowed memory value
// 按解释器分别核算分配字节数，并在扩容前检查限额。
void* allocator(void* ud, void* ptr, std::size_t osize, std::size_t nsize) {
  // 分配器的用户数据指向创建此状态的守卫。
  auto guard = reinterpret_cast<lua_state_guard*>(ud);
  auto mem_in_use = guard->get_mem_in_use();

  // free memory
  // 零目标大小表示释放，无需再走扩容检查。
  if (nsize == 0) {
    // 只有原指针非空时旧大小才代表应扣减的已用字节。
    if (ptr) {
      guard->set_mem_in_use(mem_in_use - osize);
    }
    // 释放旧块并按解释器约定返回空指针。
    free(ptr);
    return nullptr;
  }
  // re/alloc memory
  // 首次分配不扣旧大小，调整现有块时只计入大小差。
  const std::size_t new_total = mem_in_use - (ptr ? osize : 0) + nsize;
  // 零上限关闭限制，恰好达到限额仍允许申请。
  if (guard->get_max_memory() > 0 && new_total > guard->get_max_memory()) {
    return nullptr;
  }
  // 先更新账面用量再调用系统分配器，此处没有失败回滚。
  guard->set_mem_in_use(new_total);
  return realloc(ptr, nsize);
}

// create new lua state together with reference to the guard
// 将守卫作为分配器上下文，并为未受保护的解释器错误注册回调。
lua_State* newstate(lua_state_guard* guard) {
#if LUA_VERSION_NUM >= 505
  lua_State* L = lua_newstate(allocator, guard, 0);
#else
  lua_State* L = lua_newstate(allocator, guard);
#endif
  // 只有状态创建成功后才能安装异常处理函数。
  if (L) {
    // 将未被保护调用截获的错误转为宿主可捕获的运行时异常。
    lua_atpanic(L, [](lua_State* L) -> int {
      const char* msg = lua_tostring(L, -1);
      // 栈顶错误无法转换为文本时以固定消息代替空指针。
      if (msg == nullptr) msg = "error object is not a string";
      throw std::runtime_error(msg);
    });
  }
  return L;
}

// lua_state_guard ctor
// 建立单个解释器的内存账本和从构造时开始的运行时预算。
lua_state_guard::lua_state_guard(std::size_t _max_memory,
                                 std::uint64_t _max_runtime,
                                 const DoutPrefixProvider* _dpp)
    // 初始化分配器依赖的字节上限及当前用量。
    : max_memory(_max_memory),
      mem_in_use(0),
      // 配置值按毫秒解释，起点早于解释器创建和脚本加载。
      max_runtime(std::chrono::milliseconds(_max_runtime)),
      start_time(ceph::real_clock::now()),
      dpp(_dpp),
      // 创建状态时分配器已经可以访问前面初始化的成员。
      state(newstate(this)) {
  // 创建失败时保留空指针，不登记虚拟机计数。
  if (state) {
    // 正时限才启用周期检查，零值关闭运行时限制。
    if (max_runtime.count() > 0) {
      set_runtime_hook();
    }
    // 仅在网关计数器可用时登记存活虚拟机。
    if (perfcounter) {
      perfcounter->inc(l_rgw_lua_current_vms, 1);
    }
  }
}

// lua_state_guard dtor
// 解除资源限制并关闭解释器，回收期间守卫仍可供分配器访问。
lua_state_guard::~lua_state_guard() {
  lua_State* L = state;
  // 空状态未登记计数，也无需关闭。
  if (!L) {
    return;
  }
  // 临时保存原内存上限，用于区分是否启用了用量检查。
  int temp_max_memory = max_memory;
  if (mem_in_use > 0) {
    ldpp_dout(dpp, 20) << "Lua is using: " << mem_in_use << " bytes ("
                       << std::to_string(100.0 -
                                         (100.0 * mem_in_use / max_memory))
                       << "%)" << dendl;
  }
  // dont limit memory during cleanup
  // 关闭期间允许终结器继续申请内存。
  max_memory = 0;
  // clear any runtime hooks
  // 撤销计时回调，避免清理过程中再次触发超时。
  lua_sethook(L, nullptr, 0, 0);
  try {
    // 关闭状态时触发用户数据终结和内存释放。
    lua_close(L);
  // 清理异常只记录，继续执行后续记账。
  } catch (const std::runtime_error& e) {
    ldpp_dout(dpp, 20) << "Lua cleanup failed with: " << e.what() << dendl;
  }

  // Check for memory leaks
  // 仅在原先启用限额且账本仍有余额时报告残留。
  if (temp_max_memory > 0 && mem_in_use > 0) {
    ldpp_dout(dpp, 1) << "ERROR: Lua memory leak detected: " << mem_in_use
                      << " bytes still in use" << dendl;
  }

  // 与创建成功时的存活计数配对。
  if (perfcounter) {
    perfcounter->dec(l_rgw_lua_current_vms, 1);
  }
}

// 分配器按调整后的总字节数覆盖该状态的账本。
void lua_state_guard::set_mem_in_use(std::size_t _mem_in_use) {
  mem_in_use = _mem_in_use;
}

// 在解释器触发行或指令计数事件时检查累计耗时。
void lua_state_guard::runtime_hook(lua_State* L, lua_Debug* ar) {
  // 读取实时时钟，包含自守卫构造以来的等待时间。
  auto now = ceph::real_clock::now();
  // 从当前状态的注册表取回守卫持有的时限。
  lua_getfield(L, LUA_REGISTRYINDEX, max_runtime_key);
  auto max_runtime =
      *static_cast<std::chrono::milliseconds*>(lua_touserdata(L, -1));
  // 同一注册表中还保存本次解释器的计时起点。
  lua_getfield(L, LUA_REGISTRYINDEX, start_time_key);
  auto start_time =
      *static_cast<ceph::real_clock::time_point*>(lua_touserdata(L, -1));
  // 弹出两个临时值，避免每次检查都增加栈深度。
  lua_pop(L, 2);
  // 将起点至今的差值截为整毫秒后比较。
  auto elapsed =
      std::chrono::duration_cast<std::chrono::milliseconds>(now - start_time);

  // 只有严格超过预算才在当前钩子处中止脚本。
  if (elapsed > max_runtime) {
    // +1 for max digit, +1 for null terminator
    // 为十进制毫秒数和字符串终止符预留栈空间。
    constexpr size_t max_digits = std::numeric_limits<decltype(elapsed)::rep>::digits10 + 2;
    char elapsed_str[max_digits] = {};
    // 在固定缓冲区直接生成数字，避免跨脚本错误路径保留动态字符串。
    auto [ptr, ec] = std::to_chars(std::begin(elapsed_str), std::end(elapsed_str), elapsed.count());
    // buffer too small, should never happen though
    assert(ec == std::errc{});
    // 转换函数不写终止符，需要在输出末端补零。
    *ptr = '\0';
    // luaL_error() never returns, so we have to format the number in the hard way instead of
    // using std::to_string or fmt::to_string
    // 将超限作为解释器错误交还受保护调用。
    luaL_error(L, "Lua runtime limit exceeded: total elapsed time is %s ms", elapsed_str);
  }
}

// 将守卫成员地址绑定到本状态，再安装计时回调。
void lua_state_guard::set_runtime_hook() {
  // 注册表只借用时限对象，守卫必须活到钩子撤销。
  lua_pushlightuserdata(state,
                        const_cast<std::chrono::milliseconds*>(&max_runtime));
  lua_setfield(state, LUA_REGISTRYINDEX, max_runtime_key);
  // 保存同一计时起点，后续检查不会重置预算。
  lua_pushlightuserdata(state,
                        const_cast<ceph::real_clock::time_point*>(&start_time));
  lua_setfield(state, LUA_REGISTRYINDEX, start_time_key);

  // Check runtime after each line or every 1000 VM instructions
  // 行事件或累计一千条虚拟机指令时检查，不能保证到点立即中断。
  lua_sethook(state, runtime_hook, LUA_MASKLINE | LUA_MASKCOUNT, 1000);
}

// helper type for the visitor
// 将源码和字节码两种处理函数组合成变体访问器。
template<class... Ts>
struct overloads : Ts... { using Ts::operator()...; };
// 根据传入的闭包推导访问器基类列表。
template<class... Ts> overloads(Ts...) -> overloads<Ts...>;

// 按载荷类型执行脚本，调用状态与栈上的脚本返回值分别处理。
int lua_execute(lua_State* L, const DoutPrefixProvider* dpp, const LuaCodeType& code) {
  // execute the lua script or bytecode
  // 由变体当前持有的类型选择加载方式。
  return std::visit(overloads {
        [L, dpp](const std::string& script) -> int {
          // 源码执行成功后保留结果，请求层从栈顶读取整数，识别 RGW_ABORT_REQUEST。
          if (luaL_dostring(L, script.c_str()) != LUA_OK) {
            // 取出解释器栈顶的失败原因再清理错误对象。
            const std::string err(lua_tostring(L, -1));
            ldpp_dout(dpp, 1) << "Lua ERROR: failed to execute script : " << err << dendl;
            // 弹出错误并以负值通知调用方，避免把错误当脚本返回值。
            lua_pop(L, 1);
            return -1;
          }
          return 0;
        },
        [L, dpp](const std::vector<char>& bytecode) -> int  {
          // 字节码可能含零字节，必须按向量长度加载。
          if (luaL_loadbuffer(L, bytecode.data(), bytecode.size(), "bytecode_chunk") != LUA_OK) {
            const std::string err(lua_tostring(L, -1));
            ldpp_dout(dpp, 1) << "Lua ERROR: failed to load buffer for bytecode : " << err << dendl;
            // 加载失败时移除错误并提前返回，不执行无效代码块。
            lua_pop(L, 1);
            return -1;
          }
          // 字节码调用要求零个结果，即使脚本返回 RGW_ABORT_REQUEST，请求层也取不到该返回值。
          if (lua_pcall(L, 0, 0, 0) != LUA_OK) {
            const std::string err(lua_tostring(L, -1));
            ldpp_dout(dpp, 1) << "Lua ERROR: failed to execute bytecode : " << err << dendl;
            // 执行失败也清除栈顶错误并返回统一失败状态。
            lua_pop(L, 1);
            return -1;
          }
          return 0;
      }
    }, code);
}

} // namespace rgw::lua

