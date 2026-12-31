#include "rgw_lua_data_filter.h"
#include "rgw_lua_utils.h"
#include "rgw_lua_request.h"
#include "rgw_lua_background.h"
#include "rgw_process_env.h"
#include <lua.hpp>

namespace rgw::lua {

// 将当前位置的一字节作为定长字符串压栈，零字节也能原样返回。
void push_bufferlist_byte(lua_State* L, bufferlist::iterator& it) {
    char byte[1];
    // 从迭代器读出一个字节，调用方需先确保位置有效。
    it.copy(1, byte);
    lua_pushlstring(L, byte, 1);
}

// 为脚本中的数据表提供按下标读取、逐字节遍历和取长度操作。
struct BufferlistMetaTable : public EmptyMetaTable {
  // 将脚本的一基下标转换为缓冲区的零基字节位置。
  static int IndexClosure(lua_State* L) {
    std::ignore = table_name_upvalue(L);
    // 第一个闭包值是表名，第二个才是本次调用借用的缓冲区。
    auto bl = reinterpret_cast<bufferlist*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    // 栈上第二个参数为下标，无法转换为整数时由脚本接口报错。
    const auto index = luaL_checkinteger(L, 2);
    // 越界时返回空值，在减一之前排除零和负数。
    if (index <= 0 || index > bl->length()) {
      // lua arrays start from 1
      lua_pushnil(L);
      return ONE_RETURNVAL;
    }
    // 以字节位置定位，避免先将整段数据转换为字符串。
    auto it = bl->begin(index-1);
    // 有效位置只向脚本交付一个字节，尾后位置返回空值。
    if (it != bl->end()) {
      push_bufferlist_byte(L, it);
    } else {
      lua_pushnil(L);
    }
    
    return ONE_RETURNVAL;
  }

  // 用通用遍历助手封装当前缓冲区和无状态迭代函数。
  static int PairsClosure(lua_State* L) {
    return Pairs<bufferlist, stateless_iter>(L);
  }
  
  // 用上轮返回的下标推导下一位置，无需在缓冲区中保存游标。
  static int stateless_iter(lua_State* L) {
    std::ignore = table_name_upvalue(L);
    // 从遍历闭包恢复与按下标访问相同的缓冲区。
    auto bl = reinterpret_cast<bufferlist*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    lua_Integer index;
    // 首次控制值为空，从脚本下标一开始。
    if (lua_isnil(L, -1)) {
      index = 1;
    } else {
      // 后续调用传回上一轮的键，递增后即为本轮下标。
      index = luaL_checkinteger(L, -1) + 1;
    }

    // lua arrays start from 1
    // 正常遍历完最后一个字节时，此位置恰好是尾后迭代器。
    auto it = bl->begin(index-1);

    // 空缓冲区或已到末尾时以空键通知脚本停止遍历。
    if (index > bl->length()) {
      // index of the last element was provided
      lua_pushnil(L);
      lua_pushnil(L);
      // return nil, nil
    } else {
      // 先返回一基下标作为下轮控制值，再返回对应字节。
      lua_pushinteger(L, index);
      push_bufferlist_byte(L, it);
      // return key, value
    }

    return TWO_RETURNVALS;
  }
  
  // 脚本取长度时报告整个缓冲区的字节数。
  static int LenClosure(lua_State* L) {
    // 长度闭包未捕获表名，缓冲区地址位于第一个闭包值。
    const auto bl = reinterpret_cast<bufferlist*>(lua_touserdata(L, lua_upvalueindex(1)));

    lua_pushinteger(L, bl->length());

    return ONE_RETURNVAL;
  }
};

// 为单次数据回调创建受限脚本环境，并在退出作用域时释放。
int RGWObjFilter::execute(bufferlist& bl, off_t offset, const char* op_name) const {
  // 每次按请求配置限制解释器的内存和运行时间。
  lua_state_guard lguard(s->cct->_conf->rgw_lua_max_memory_per_state,
                         s->cct->_conf->rgw_lua_max_runtime_per_state, s);
  auto L = lguard.get();
  // 分配状态失败时返回内存错误，外层过滤器仍可继续转发。
  if (!L) {
    ldpp_dout(s, 1) << "Failed to create state for Lua data context" << dendl;
    return -ENOMEM;
  }
  try {
    // 初始化脚本可用的标准库，再安装网关提供的调试动作。
    open_standard_libs(L);

    create_debug_action(L, s->cct);  

    // create the "Data" table
    static const char* data_metatable_name = "Data";
    // 将当前缓冲区地址绑定到全局数据表，脚本同步执行期间地址有效。
    create_metatable<BufferlistMetaTable>(L, "", data_metatable_name, true, &bl);
    // 从全局表取回并核实注册结果是表。
    lua_getglobal(L, data_metatable_name);
    ceph_assert(lua_istable(L, -1));

    // create the "Request" table
    // 将请求状态和本次读写操作名提供给脚本。
    request::create_top_metatable(L, s, op_name);

    // create the "Offset" variable
    // 原样公开调用方传入的偏移，读写两条路径的偏移基准不同。
    lua_pushinteger(L, offset);
    lua_setglobal(L, "Offset");

    // 仅后台脚本环境存在时才暴露共享的网关表。
    if (s->penv.lua.background) {
      // create the "RGW" table
      s->penv.lua.background->create_background_metatable(L);
    }
    // 在已绑定本次数据和请求信息的状态中执行保存的脚本。
    auto rc = rgw::lua::lua_execute(L, s, script);
    // 脚本返回非零状态时统一报告参数错误。
    if (rc) {
      return -EINVAL;
    }
  // 初始化或执行抛出的运行时异常也转换为同一错误码。
  } catch (const std::runtime_error& e) {
    ldpp_dout(s, 1) << "Lua ERROR: " << e.what() << dendl;
    return -EINVAL;
  }

  return 0;
}

// 读侧先执行脚本，再按原切片转发数据。
int RGWGetObjFilter::handle_data(bufferlist& bl,
                  off_t bl_ofs,
                  off_t bl_len) {
  // 此处传入缓冲区内偏移，脚本数据表没有按本次长度截断。
  filter.execute(bl, bl_ofs, "get_obj");
  // return value is ignored since we don't want to fail execution if lua script fails
  // 忽略脚本返回码，只把下游读取处理结果传给上层。
  return RGWGetObj_Filter::handle_data(bl, bl_ofs, bl_len);
}

// 写侧在移动缓冲区前同步运行脚本，保留原逻辑偏移。
int RGWPutObjFilter::process(bufferlist&& data, uint64_t logical_offset) {
  // 此处没有过滤空输入，冲刷调用也会进入脚本。
  filter.execute(data, logical_offset, "put_obj");
  // return value is ignored since we don't want to fail execution if lua script fails
  // 脚本失败仍转移数据所有权，后续压缩或写入错误则照常向上传播。
  return rgw::putobj::Pipe::process(std::move(data), logical_offset); 
}

} // namespace rgw::lua

