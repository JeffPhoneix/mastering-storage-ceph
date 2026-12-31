#pragma once

#include <algorithm>
#include <array>
#include <concepts>
#include <ranges>
#include <type_traits>
#include <variant>
#include <string.h>
#include <iterator>
#include <memory>
#include <map>
#include <string>
#include <string_view>
#include <ctime>
#include <lua.hpp>
#include <chrono>

#include <boost/algorithm/string/predicate.hpp>

#include "include/common_fwd.h"
#include "rgw_perf_counters.h"
#include <common/ceph_time.h>
#include "rgw_lua_types.h"

// 默认按单一值处理，只有变体特化才递归访问活动成员。
template <typename ValueT>
inline constexpr bool is_variant_v = false;

// 标识可由访问器分派的标准变体，供压栈和遍历共用。
template <typename... Ts>
inline constexpr bool is_variant_v<std::variant<Ts...>> = true;

class DoutPrefixProvider;

namespace rgw::lua {

// push ceph time in string format: "%Y-%m-%d %H:%M:%S"
// 将网关时间点转换成解释器可读的本地时间文本。
template <typename CephTime>
const char* pushtime(lua_State* L, const CephTime& tp)
{
  // 通过时间点所属时钟转换为秒级日历时间。
  const auto tt = CephTime::clock::to_time_t(tp);
  // 使用进程本地时区，复制转换结果后再格式化。
  const auto tm = *std::localtime(&tt);
  char buff[64];
  // 输出到秒，丢弃原时间点的亚秒部分。
  const auto len = std::strftime(buff, sizeof(buff), "%Y-%m-%d %H:%M:%S", &tm);
  // 传入的长度额外包含末尾的零字节。
  return lua_pushlstring(L, buff, len+1);
}

// 按视图的实际字节数压栈，保留中间的零字节。
static inline const char* pushstring(lua_State* L, std::string_view str)
{
  return lua_pushlstring(L, str.data(), str.size());
}

// 校验指定栈参数并借用解释器持有的文本缓冲区。
inline std::string_view lua_checkstring_view(lua_State * const L, const int arg)
{
  std::size_t size = 0;
  // 让解释器同时给出数据地址和长度，类型不兼容时报告参数错误。
  const auto text = luaL_checklstring(L, arg, &size);

  // 视图不持有底层字符串，跨解释器生命周期保存时需要复制。
  return {text, size};
}

// 将不支持类型的编译错误推迟到对应模板分支实例化时。
template <typename>
inline constexpr bool always_false_v = false;

// 按宿主值的实际类型向脚本栈压入一个结果。
template <typename ValueT>
void push_lua_value(lua_State* L, const ValueT& value)
{
  // 布尔值也满足整型约束，必须先分派以保留真假语义。
  if constexpr (std::same_as<ValueT, bool>) {
    lua_pushboolean(L, value);
  // 整数保留整型表示，避免经过浮点转换。
  } else if constexpr (std::integral<ValueT>) {
    lua_pushinteger(L, value);
  // 浮点值使用解释器的数字类型。
  } else if constexpr (std::floating_point<ValueT>) {
    lua_pushnumber(L, value);
  // 可转成字符串视图的值按显式长度复制。
  } else if constexpr (std::is_convertible_v<ValueT, std::string_view>) {
    pushstring(L, std::string_view {value});
  // 变体只访问当前成员，再用相同规则压入对应标量。
  } else if constexpr (is_variant_v<ValueT>) {
    std::visit([L](const auto& item) {
      push_lua_value(L, item);
    }, value);
  } else {
    // 未定义映射的类型在实例化时拒绝，避免静默返回错误类型。
    static_assert(always_false_v<ValueT>, "unsupported Lua value type");
  }
}

// 将全局名称赋为空值，移除脚本对该全局项的直接引用。
inline void unsetglobal(lua_State* L, const char* name) 
{
  lua_pushnil(L);
  lua_setglobal(L, name);
}

// dump the lua stack to stdout
void stack_dump(lua_State* L);

// 统一持有解释器、分配器账本及运行时钩子引用的计时数据。
class lua_state_guard {
  // 每个状态独立的分配上限，单位字节，零表示不限制。
  std::size_t max_memory;
  // 自定义分配器维护的当前占用字节数。
  std::size_t mem_in_use;
  // 以毫秒计的累计运行时预算，零表示不安装检查钩子。
  std::chrono::milliseconds max_runtime;
  // 记录守卫构造时的实时时钟值，每次检查沿用同一起点。
  ceph::real_clock::time_point start_time;
  // 借用日志上下文，纯加载校验可传空指针。
  const DoutPrefixProvider* const dpp;
  // 持有解释器直到析构，创建失败时值为空。
  lua_State* const state;

  // 行事件和指令计数事件共用的超时检查入口。
  static void runtime_hook(lua_State* L, lua_Debug* ar);
  // 将预算和起点的地址登记到当前解释器。
  void set_runtime_hook();

 public:
  // 构造参数依次指定内存字节数、运行毫秒数和日志上下文。
  lua_state_guard(std::size_t _max_memory, std::uint64_t _max_runtime,
                  const DoutPrefixProvider* _dpp);
  // 关闭状态前撤销钩子并放宽清理阶段的内存限制。
  ~lua_state_guard();
  // 仅借出解释器指针，调用者需判断创建是否成功。
  lua_State* get() { return state; }

  // 分配前读取当前字节预算，清理时可能已经置零。
  std::size_t get_max_memory() const { return max_memory; }
  // 取当前账面用量，供调整分配大小时计算差额。
  std::size_t get_mem_in_use() const { return mem_in_use; }
  // 接收调整后总量，而非本次增减的字节数。
  void set_mem_in_use(std::size_t _mem_in_use);
};

// 声明文本执行入口，支持多种载荷的分派另见 lua_execute。
int dostring(lua_State* L, const char* str);

// keys for the lua registry
// 注册表中定位当前守卫时限地址的键。
static constexpr const char* max_runtime_key = "runtimeguard_max_runtime";
// 注册表中定位当前守卫计时起点的键。
static constexpr const char* start_time_key = "runtimeguard_start_time";

// 脚本写入单条记录时，键和值合计最多一千字节。
constexpr const int MAX_LUA_VALUE_SIZE = 1000;
// 限制脚本可新增的表项数量，满表仍允许覆盖。
constexpr const int MAX_LUA_KEY_ENTRIES = 100000;

// 创建闭包时指定从栈顶取走的捕获值数量。
constexpr auto ONE_UPVAL    = 1;
constexpr auto TWO_UPVALS   = 2;
constexpr auto THREE_UPVALS = 3;
constexpr auto FOUR_UPVALS  = 4;
constexpr auto FIVE_UPVALS  = 5;

// 读取捕获值时使用从一开始的槽位编号。
constexpr auto FIRST_UPVAL    = 1;
constexpr auto SECOND_UPVAL   = 2;
constexpr auto THIRD_UPVAL    = 3;
constexpr auto FOURTH_UPVAL   = 4;
constexpr auto FIFTH_UPVAL    = 5;

// 回调返回的整数表示栈顶结果数量，零个结果与返回一个空值不同。
constexpr auto NO_RETURNVAL    = 0;
constexpr auto ONE_RETURNVAL    = 1;
constexpr auto TWO_RETURNVALS   = 2;
constexpr auto THREE_RETURNVALS = 3;
constexpr auto FOUR_RETURNVALS  = 4;

// 为缺失字段压入一个空值并报告一个结果。
inline int return_nil(lua_State * const L)
{
  lua_pushnil(L);

  return ONE_RETURNVAL;
}

// 以空键和空值结束键值对遍历。
inline int return_nil_pair(lua_State * const L)
{
  lua_pushnil(L);
  lua_pushnil(L);

  return TWO_RETURNVALS;
}

// 元表适配器必须为读取、写入、遍历和取长度提供整数返回的回调。
template <typename MetaTableT>
concept lua_metatable = requires(lua_State * const L) {
  { MetaTableT::IndexClosure(L) } -> std::same_as<int>;
  { MetaTableT::NewIndexClosure(L) } -> std::same_as<int>;
  { MetaTableT::PairsClosure(L) } -> std::same_as<int>;
  { MetaTableT::LenClosure(L) } -> std::same_as<int>;
};

// 智能指针重载还需由元表声明其绑定的宿主对象类型。
template <typename MetaTableT>
concept typed_lua_metatable =
  lua_metatable<MetaTableT> &&
  requires { typename MetaTableT::Type; };

// create_metatable() is a utility functions to create a metatable
// and tie it to an unnamed table
//
// it add an __index method to it, to allow reading values
// if "readonly" parameter is set to "false", it will also add
// a __newindex method to it, to allow writing values
// if the "toplevel" parameter is set to "true", it will name the
// table as well as the metatable, this would allow direct access from
// the lua script.
// the name of the metatable will be a fully qualified name, based on the names
// of the metatables that contain it, separated by dots.
// it also adds a __len and  __pairs methods for iterable entities.
//
// The MetaTable is expected to be a class with the following members:
// IndexClosure (static function return "int" and accept "lua_State*")
// NewIndexClosure (static function return "int" and accept "lua_State*")
// PairsClosure (static function return "int" and accept "lua_State*")
// LenClosure (static function return "int" and accept "lua_State*")
//
// The unique_ptr overload additionally requires:
// Type (typename) - the type of the "upvalue" (the type that the meta table represents)
//
// e.g.
// struct MyStructMetaTable {
//
//   using Type = MyStruct;
//
//   static int IndexClosure(lua_State* L) {
//     const auto name = tatable_name_upvalue(L);
//     const auto value = reinterpret_cast<const Type*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
//     ...
//   }

//   static int NewIndexClosure(lua_State* L) {
//     const auto name = table_name_upvalue(L);
//     auto value = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
//     ...
//   }
// };
//
// If the structs inherits from EmptyMetatable then the only function that needs 
// to be implemented is IndexClosure. The other functions are implemented in 
// the base class stating that the table is "readonly" and "not-iterable".

// 为宿主对象创建代理表，同一解释器内按限定名称复用元表。
template<lua_metatable MetaTable, typename... Upvalues>
void create_metatable(lua_State* L, std::string_view parent_name, std::string_view field_name,
    bool toplevel, Upvalues... upvalues)
{
  // 仅在存在父表时插入分隔点，区分不同层级的同名字段。
  const std::string qualified_name(fmt::format("{}{}{}", 
        parent_name,
        (parent_name.empty() ? "" : "."),
        field_name));
  // 统计调用方传入的指针数量，表名由各回调按需另加。
  constexpr auto upvals_size = sizeof...(upvalues);
  // 按参数顺序暂存借用地址，闭包不会接管宿主对象。
  const std::array<void*, upvals_size> upvalue_arr = {upvalues...};
  // create table
  // 每次创建新的代理表，元表则可以复用。
  lua_newtable(L);
  // 只有顶层表才需要通过全局名称访问。
  if (toplevel) {
    // duplicate the table to make sure it remain in the stack
    // 复制栈引用，因为设置全局变量会弹出一个值。
    lua_pushvalue(L, -1);
    // give table a name (in cae of "toplevel")
    // 将副本登记为全局变量，原表仍留在栈上等待绑定。
    lua_setglobal(L, qualified_name.c_str());
  }

  // create/reuse metatable
  // 按限定名称查找已有元表或创建新表。
  const auto metatable_is_new = luaL_newmetatable(L, qualified_name.c_str());
  // 命中时沿用首次创建的闭包及捕获地址，不重新绑定传入指针。
  if (!metatable_is_new) {
    // tie metatable to table
    // 直接关联已有元表后返回，栈顶保留代理表。
    lua_setmetatable(L, -2);
    return;
  }

  // 记录元表绝对栈位置，后续压入键和捕获值不会改变该索引。
  const auto table_stack_pos = lua_gettop(L);

  // add "index" closure to metatable
  // 读字段时由索引回调解析宿主数据。
  lua_pushliteral(L, "__index");
  // 首个捕获值保存限定名称，其后按序放入各宿主指针。
  pushstring(L, qualified_name);
  // 每个地址均作为轻量用户数据压栈，不复制对象。
  for (const auto upvalue : upvalue_arr) {
    lua_pushlightuserdata(L, upvalue);
  }
  // 将表名和全部指针封装进读取闭包。
  lua_pushcclosure(L, MetaTable::IndexClosure, upvals_size+1);
  // 直接写入元表，避免触发元方法分派。
  lua_rawset(L, table_stack_pos);

  // add "newindex" closure to metatable
  // 注册写入入口，是否可写由适配器的回调决定。
  lua_pushliteral(L, "__newindex");
  pushstring(L, qualified_name);
  // 写回调按与读取相同的次序借用宿主对象。
  for (const auto upvalue : upvalue_arr) {
    lua_pushlightuserdata(L, upvalue);
  }
  // 写入闭包同样以表名占用首个捕获槽。
  lua_pushcclosure(L, MetaTable::NewIndexClosure, upvals_size+1);
  lua_rawset(L, table_stack_pos);

  // add "pairs" closure to metatable
  // 注册脚本遍历入口，表名用于定位迭代器元数据。
  lua_pushliteral(L, "__pairs");
  pushstring(L, qualified_name);
  // 把宿主地址依次传给遍历入口。
  for (const auto upvalue : upvalue_arr) {
    lua_pushlightuserdata(L, upvalue);
  }
  // 遍历闭包同时持有表名与宿主地址。
  lua_pushcclosure(L, MetaTable::PairsClosure, upvals_size+1);
  lua_rawset(L, table_stack_pos);

  // add "len" closure to metatable
  // 长度回调直接读取容器，不额外捕获限定名称。
  lua_pushliteral(L, "__len");
  // 第一个宿主地址因此占用首槽。
  for (const auto upvalue : upvalue_arr) {
    lua_pushlightuserdata(L, upvalue);
  }
  // "name" is not needed at the "len" closure
  // 捕获数量仅包含调用者提供的指针。
  lua_pushcclosure(L, MetaTable::LenClosure, upvals_size);
  lua_rawset(L, table_stack_pos);

  // tie metatable to table
  // 弹出元表并绑定到其下的代理表。
  lua_setmetatable(L, -2);
}

// 将可空的独占指针映射成借用对象的代理表或脚本空值。
template<typed_lua_metatable MetaTable>
void create_metatable(lua_State* L, const std::string_view parent_name, const std::string_view field_name,
    bool toplevel, std::unique_ptr<typename MetaTable::Type>& ptr)
{
  // 有对象时只传递底层指针，所有权留在原智能指针中。
  if (ptr) {
    create_metatable<MetaTable>(L, parent_name, field_name, toplevel, reinterpret_cast<void*>(ptr.get()));
  } else {
    // 对象缺失时压入空值，不创建空代理表。
    lua_pushnil(L);
  }
}
// following struct may be used as a base class for other MetaTable classes
// note, however, this is not mandatory to use it as a base
// 给只提供字段读取的适配器补齐默认拒绝行为。
struct EmptyMetaTable {
  // by default everything is "readonly"
  // to change, overload this function in the derived
  // 未显式支持写入的字段在赋值时报告只读错误。
  static int NewIndexClosure(lua_State* L) {
    return luaL_error(L, "trying to write to readonly field");
  }
  
  // by default nothing is iterable
  // to change, overload this function in the derived
  // 未定义遍历协议时拒绝脚本枚举字段。
  static int PairsClosure(lua_State* L) {
    return luaL_error(L, "trying to iterate over non-iterable field");
  }
  
  // by default nothing is iterable
  // to change, overload this function in the derived
  // 未定义长度语义时报告错误，不把对象当作空容器。
  static int LenClosure(lua_State* L) {
    return luaL_error(L, "trying to get length of non-iterable field");
  }

  // 未知字段错误同时指出脚本索引和所在表。
  static int error_unknown_field(lua_State* L, const std::string& index, const std::string& table) {
    return luaL_error(L, "unknown field name: %s provided to: %s",
                      index.c_str(), table.c_str());
  }
};

// 从闭包首个捕获值取得表的限定名称。
inline const char* table_name_upvalue(lua_State* L);

// 将当前解释器和访问路径交给字段取值回调。
struct lua_field_context {
  // 回调向这个解释器的栈写入结果。
  lua_State *L;
  // 借用父表限定名，用于构造嵌套表或报告错误。
  std::string_view table_name;
  // 保留本次访问的原始拼写，查找时另做忽略大小写比较。
  std::string_view field_name;
};

// 把脚本可见名称与目标类型对应的取值函数配对。
template <typename TargetT>
struct lua_field {
  // 字段名视图必须在分派期间保持有效。
  std::string_view name;
  // 回调借用目标对象并返回压入的结果数量。
  int (*push)(lua_field_context ctx, TargetT& target);
};

// 将编译期指定的成员按其类型转换成一个脚本值。
template <typename TargetT, auto Member>
int lua_push_member(lua_field_context ctx, TargetT& target)
{
  // 对目标应用成员指针，再复用通用类型转换。
  push_lua_value(ctx.L, target.*Member);
  return ONE_RETURNVAL;
}

// 从成员指针类型反推出包含该字段的宿主类。
template <typename MemberT>
struct lua_member_target;

// 分解成员值类型与所属类，只保留所属类作为访问目标。
template <typename ClassT, typename ValueT>
struct lua_member_target<ValueT ClassT::*> {
  using type = ClassT;
};

// 使用具体成员指针推导字段描述所需的目标类型。
template <auto Member>
using lua_member_target_t = typename lua_member_target<decltype(Member)>::type;

// 从回调签名提取取值函数要访问的对象类型。
template <typename CallbackT>
struct lua_callback_target;

// 对具有明确调用运算符的闭包转而分析其成员函数指针。
template <typename CallbackT>
requires requires { &CallbackT::operator(); }
struct lua_callback_target<CallbackT> :
  lua_callback_target<decltype(&CallbackT::operator())> {
};

// 匹配接收字段上下文和目标引用的常量调用运算符。
template <typename ClassT, typename ReturnT, typename ContextT, typename TargetT>
struct lua_callback_target<
  ReturnT (ClassT::*)(ContextT, TargetT&) const> {
  // 约束返回值为栈结果数，首个参数必须是字段上下文。
  static_assert(std::same_as<ReturnT, int>);
  static_assert(std::same_as<ContextT, lua_field_context>);
  // 保留目标本身的常量限定，以匹配字段表签名。
  using type = TargetT;
};

// 去掉回调对象外层限定后推导其目标类型。
template <typename CallbackT>
using lua_callback_target_t =
  typename lua_callback_target<std::remove_cvref_t<CallbackT>>::type;

// 构建面向只读宿主对象的成员取值描述。
template <auto Member>
constexpr auto lua_member(std::string_view name)
{
  // 将所属类限定为常量，读取时不能修改目标对象。
  using TargetT = const lua_member_target_t<Member>;
  return lua_field<TargetT> {name, lua_push_member<TargetT, Member>};
}

// 为非常量目标生成读取描述，写入权限仍由写回调决定。
template <auto Member>
constexpr auto lua_mutable_member(std::string_view name)
{
  // 保留所属类的可变类型以匹配同表其他回调。
  using TargetT = lua_member_target_t<Member>;
  return lua_field<TargetT> {name, lua_push_member<TargetT, Member>};
}

// 为需要自定义转换的字段登记回调。
template <typename CallbackT>
constexpr auto lua_callback(std::string_view name, CallbackT callback)
{
  // 从回调第二个参数推导目标，确保字段表中函数签名一致。
  using TargetT = lua_callback_target_t<CallbackT>;
  return lua_field<TargetT> {name, callback};
}

// 在固定字段表中查找脚本索引并调用匹配的取值函数。
template <typename TargetT, std::size_t N>
int lua_dispatch_fields(lua_State * const L,
                        TargetT& target,
                        const std::array<lua_field<TargetT>, N>& fields)
{
  // 从闭包和第二个栈参数分别取得表名与访问字段。
  const std::string_view table_name = table_name_upvalue(L);
  const auto field_name = lua_checkstring_view(L, 2);

  // 顺序查找第一个忽略大小写后相等的名称。
  const auto field = std::ranges::find_if(fields, [field_name](const auto& f) {
    return boost::iequals(field_name, f.name);
  });

  // 未声明的固定字段触发错误，区别于动态映射中的缺失键。
  if (field == std::end(fields)) {
    return EmptyMetaTable::error_unknown_field(
      L, std::string {field_name}, std::string {table_name});
  }

  // 将原始访问路径和目标传给回调，沿用其报告的结果数。
  return field->push({L, table_name, field_name}, target);
}

// create a debug log action
// it expects CephContext to be captured
// it expects one string parameter, which is the message to log
// could be executed from any context that has CephContext
// e.g.
//    RGWDebugLog("hello world from lua")
//
void create_debug_action(lua_State* L, CephContext* cct);

// set the packages search path according to:
// package.path  = "<install_dir>/share/lua/5.3/?.lua"
// package.cpath = "<install_dir>/lib/lua/5.3/?.so"
// 根据当前 Lua 版本替换源码和原生模块的查找模板。
void set_package_path(lua_State* L, const std::string& install_dir);

// open standard lua libs and remove the following functions:
// os.exit()
// load()
// loadfile()
// loadstring()
// dofile()
// and the "debug" library
// 加载标准库并移除列出的全局入口及退出函数。
void open_standard_libs(lua_State* L);

// 遍历和写入模板以此函数类型接收可替换的回调。
typedef int MetaTableClosure(lua_State* L);

// get iterator name from table name
// 为每张表派生独立的迭代器注册名，避免与表自身元数据冲突。
inline std::string get_iterator_name(const std::string_view name) {
  return fmt::format("{}.Iterator", name);
}

// the fully qualified name of the table is expected to be the 1st upvalue of the closure
// 取回创建代理表时放在首槽的限定名。
inline const char* table_name_upvalue(lua_State* L) {
  const auto name = reinterpret_cast<const char*>(lua_tostring(L, lua_upvalueindex(FIRST_UPVAL)));
  // 需要表名的闭包必须遵守首槽为字符串的约定。
  ceph_assert(name);
  return name;
}

// copy the input iterator into a new iterator with memory allocated as userdata
// - allow for string conversion of the iterator (into its key)
// - storing the iterator in the metadata table to be used for iterator invalidation handling
// - since we have only one iterator per map/table we don't allow for nested loops or another iterationn
// after breaking out of an iteration
// 为每个限定表名维护一个遍历位置，上一轮到达末尾后才可复用。
template<typename MapType>
typename MapType::iterator* create_iterator_metadata(lua_State* L, const std::string_view name, 
    const typename MapType::iterator& start_it, const typename MapType::iterator& end_it) {
  using Iterator = typename MapType::iterator;
  // create metatable for userdata
  // metatable is created before the userdata to save on allocation if the metatable already exists
  // 先查找迭代器专用元表，以决定复用旧位置还是分配新空间。
  const auto metatable_is_new = luaL_newmetatable(L, get_iterator_name(name).c_str());
  // 保存绝对栈位置，压入用户数据后仍可定位元表。
  const auto metatable_pos = lua_gettop(L);
  int userdata_pos;
  Iterator* new_it = nullptr;
  // 已有元表意味着此前创建过该表的迭代器。
  if (!metatable_is_new) {
    // metatable already exists
    // 直接读出保存的迭代器地址，绕过普通字段查找。
    lua_pushliteral(L, "__iterator");
    const auto type = lua_rawget(L, metatable_pos);
		ceph_assert(type != LUA_TNIL);
    // 取回上次遍历使用的宿主迭代器指针。
    auto old_it = reinterpret_cast<typename MapType::iterator*>(lua_touserdata(L, -1));
    // verify we are not mid-iteration
    // 旧位置未到末尾就报错，提前跳出循环也可能触发此分支。
    if (*old_it != end_it) {
      luaL_error(L, "Trying to iterate '%s' before previous iteration finished", name.data());
      return nullptr;
    } 
    // we use the same memory buffer
    // 沿用原存储空间并重置为本轮首项。
    new_it = old_it;
    *new_it = start_it;
    // push the userdata so it could be tied to the metatable
    // 此次压入的是借用地址，区别于首次分配的完整用户数据。
    lua_pushlightuserdata(L, new_it);
    userdata_pos = lua_gettop(L);
  } else {
    // new metatable
    // 首次遍历向解释器申请足以放置宿主迭代器的空间。
    auto it_buff = lua_newuserdata(L, sizeof(Iterator));
    userdata_pos = lua_gettop(L);
    // 在这块空间原位构造指向首项的迭代器。
    new_it = new (it_buff) Iterator(start_it);
  }
  // push the metatable again so it could be tied to the userdata
  // 保留元表副本，待回调注册完毕再绑定用户数据。
  lua_pushvalue(L, metatable_pos);
  // store the iterator pointer in the metatable
  // 元表只保存轻量指针，单凭这个地址不能阻止解释器回收首次分配的用户数据。
  lua_pushliteral(L, "__iterator");
  lua_pushlightuserdata(L, new_it);
  lua_rawset(L, metatable_pos); 
  // add indication that we are "mid iteration"
  // add "tostring" closure to metatable
  // 让脚本可把迭代器形式的键转成当前条目的文本键。
  lua_pushliteral(L, "__tostring");
  lua_pushlightuserdata(L, new_it);
  // 字符串转换闭包捕获的是可移动的遍历位置。
  lua_pushcclosure(L, [](lua_State* L) {
      // the key of the table is expected to be convertible to char*
      static_assert(std::is_constructible<typename MapType::key_type, const char*>());
      auto iter = reinterpret_cast<Iterator*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
      ceph_assert(iter);
      // 转换时读取当前位置的键，不保存历史键副本。
      pushstring(L, (*iter)->first);
      return ONE_RETURNVAL;
    }, ONE_UPVAL);
  lua_rawset(L, metatable_pos);
  // define a finalizer of the iterator
  // 为原位构造的宿主迭代器登记终结函数。
  lua_pushliteral(L, "__gc");
  lua_pushlightuserdata(L, new_it);
  lua_pushcclosure(L, [](lua_State* L) {
      // 终结回调按捕获的地址定位需要析构的迭代器。
      auto iter = reinterpret_cast<Iterator*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
      ceph_assert(iter);
      // 只显式析构对象，底层用户数据内存由解释器管理。
      iter->~Iterator();
      return NO_RETURNVAL;
    }, ONE_UPVAL);
  lua_rawset(L, metatable_pos);
  // tie userdata and metatable
  // 绑定元表后将迭代器地址交给下一项读取逻辑。
  lua_setmetatable(L, userdata_pos);
  return new_it;
}

// when a value of a table is erased while the table is being iterated
// this function allows updating the stored iterator with a new valid one
// 删除映射项时尝试修正本解释器记录的当前遍历位置。
template<typename MapType>
void update_erased_iterator(lua_State* L, const std::string_view name, const typename MapType::iterator& old_it, const typename MapType::iterator& new_it) {
  // a metatable exists for the iterator
  // 没有迭代器元表说明尚未为该表建立遍历记录。
  if (luaL_getmetatable(L, get_iterator_name(name).c_str()) != LUA_TNIL) {
    const auto metatable_pos = lua_gettop(L);
    lua_pushliteral(L, "__iterator");
    // 仅在元表中存在位置字段时读取其地址。
    if (lua_rawget(L, metatable_pos) != LUA_TNIL) {
      // an iterator was stored
      auto stored_it = reinterpret_cast<typename MapType::iterator*>(lua_touserdata(L, -1));
      ceph_assert(stored_it);
      // 只在删除位置与保存位置相同时改写游标。
      if (old_it == *stored_it) {
        // changed the stored iterator to the iteator
        // 使用容器删除操作返回的后继位置，可能已经是末尾。
        *stored_it = new_it;
      }
    }
  }
}

// 检测键比较器是否声明支持异构查找。
template <typename MapType>
concept has_transparent_string_lookup = requires {
  typename MapType::key_compare::is_transparent;
};

// 按容器比较器能力选择字符串视图或拥有数据的字符串作为查询键。
template <typename MapType>
auto find_string_map_entry(MapType& map, const std::string_view key)
{
  // 透明比较器可直接查找借用视图，避免构造临时键。
  if constexpr (has_transparent_string_lookup<MapType>) {
    return map.find(key);
  }

  // 其他容器先按视图长度复制字符串。
  return map.find(std::string { key });
}

// 可写映射的键和值都必须能从脚本文本视图构造。
template <typename MapType>
concept lua_string_map =
  requires {
    typename MapType::key_type;
    typename MapType::mapped_type;
  } &&
  std::constructible_from<typename MapType::key_type, std::string_view> &&
  std::constructible_from<typename MapType::mapped_type, std::string_view>;

// __newindex implementation for any map type holding strings
// or other types constructible from std::string_view
// this function allow deletion of an entry by setting "nil" to the entry
// it also limits the size of the entry: key + value cannot exceed MAX_LUA_VALUE_SIZE
// and limits the number of entries in the map, to not exceed MAX_LUA_KEY_ENTRIES
// 为文本映射实现脚本侧删除、覆盖和有容量限制的新增。
template<lua_string_map MapType=std::map<std::string, std::string>>
int StringMapWriteableNewIndex(lua_State* L) {
  // 通过表名定位遍历记录，通过第二个捕获值取得实际容器。
  const auto name = table_name_upvalue(L);
  const auto map = reinterpret_cast<MapType*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
  ceph_assert(map);

  // 赋值表达式的第二个栈参数是键。
  const auto index = lua_checkstring_view(L, 2);

  // 将空值赋给键等价于删除，跳过后续文本转换。
  if (lua_isnil(L, 3)) {
    // In Lua, "t[index] = nil" removes the entry at "t[index]".
    // 只有键存在时才删除，缺失键保持原状。
    if (const auto it = find_string_map_entry(*map, index); it != map->end()) {
      // 把删除返回的位置传给迭代器修正函数。
      update_erased_iterator<MapType>(L, name, it, map->erase(it));
    }

    return NO_RETURNVAL;
  }

  // 非删除操作从第三个栈参数读取带长度的文本值。
  const auto value = lua_checkstring_view(L, 3);

  // 键和值的总字节数超过限制时拒绝本次修改。
  if (MAX_LUA_VALUE_SIZE < std::size(index) + std::size(value)) {
    return luaL_error(L, "Lua maximum size of entry limit exceeded");
  }

  // 满表时仍允许覆盖已有键，新增键才需要空余名额。
  if (const auto existing = find_string_map_entry(*map, index);
      existing == map->end() && MAX_LUA_KEY_ENTRIES <= std::size(*map)) {
    return luaL_error(L, "Lua max number of entries limit exceeded");
  }

  // 构造容器自己的键值类型，不直接保存栈上的临时视图。
  map->insert_or_assign(typename MapType::key_type { index },
                        typename MapType::mapped_type { value });

  return NO_RETURNVAL;
}

// implements the lua next() function for iterating over a table
// first argument is a table and the second argument is an index in this table
// returns the next index of the table and its associated value
// when input index is nil, the function returns the initial value and index
// when the it reaches the last entry of the table it return nil as the index and value
// 将脚本传回的遍历位置推进到下一项，返回位置和值。
template<typename MapType, typename ValueMetaType=void>
int next(lua_State* L) {
  using Iterator = typename MapType::iterator;
  // 从闭包还原表名及映射地址，遍历期间直接访问原容器。
  const auto name = table_name_upvalue(L);
  auto map = reinterpret_cast<MapType*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
  ceph_assert(map);
  Iterator* next_it = nullptr;

  // 初次调用的控制变量为空，从容器首项开始。
  if (lua_isnil(L, 2)) {
    // pop the 2 nils
    // 移除初始状态参数，为作为键返回的用户数据腾出栈顶。
    lua_pop(L, 2);
    // create userdata
    // 传入首尾位置以判断上一轮是否遍历完毕。
    next_it = create_iterator_metadata<MapType>(L, name, map->begin(), map->end());
  } else {
    // 后续调用把上轮返回的用户数据解释为迭代器地址。
    next_it = reinterpret_cast<Iterator*>(lua_touserdata(L, 2));
    // 即使删除回调已把位置改为后继，这里仍会再前进一步。
    *next_it = std::next(*next_it);
  }
  ceph_assert(next_it);

  // 空容器和遍历完成都以一对空值结束。
  if (*next_it == map->end()) {
    // index of the last element was provided
    return return_nil_pair(L);
    // return nil, nil
  }

  // key (userdata iterator) is already on the stack
  // push the value
  using ValueType = typename MapType::mapped_type;
  // 只在确认未到末尾后访问当前值。
  auto& value = (*next_it)->second;
  // 文本值直接按字符串压栈。
  if constexpr(std::is_constructible_v<std::string, ValueType>) {
    // as an std::string
    pushstring(L, value);
  // 共享表的变体值按当前活动类型返回。
  } else if constexpr (is_variant_v<ValueType>) {
    // as an std::variant
    push_lua_value(L, value);
  } else {
    // as a metatable
    // 复合值以当前键为子表名，借用容器中元素的地址。
    create_metatable<ValueMetaType>(L, name, (*next_it)->first,
        false, &(value));
  }

  // return key, value
  // 栈顶两个结果分别是遍历位置和对应值。
  return TWO_RETURNVALS;
}

// a generic "Pairs" utility function that could be used as the metatable's "PairsClosure" function
// 构造遍历函数及空初始状态，允许适配器替换推进逻辑。
template<typename MapType, MetaTableClosure Next=next<MapType>>
int Pairs(lua_State* L) {
    // 从元方法捕获值恢复表名和容器指针。
    const auto name = table_name_upvalue(L);
    auto map = reinterpret_cast<MapType*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    ceph_assert(map);
    // 只向下一项回调传表名和容器，不传递其他捕获值。
    pushstring(L, name);
    lua_pushlightuserdata(L, map);
    // 将两个值封装进推进闭包，每轮由脚本传回控制变量。
    lua_pushcclosure(L, Next, TWO_UPVALS); // push the "next()" function
    // 空初始状态让推进函数从第一项开始。
    lua_pushnil(L);                        // indicate this is the first call
    // return next, nil

    return TWO_RETURNVALS;
}

// 默认提供只读映射，模板参数可替换赋值策略。
template<typename MapType=std::map<std::string, std::string>,
  MetaTableClosure NewIndex=EmptyMetaTable::NewIndexClosure>
struct StringMapMetaTable : public EmptyMetaTable {
  // 按脚本索引查询动态映射，不将缺失键当成非法字段。
  static int IndexClosure(lua_State* L) {
    std::ignore = table_name_upvalue(L);
    // 借用第二个捕获槽中的映射，首槽留给表名。
    const auto map = reinterpret_cast<MapType*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    // 读取第二个参数中的键名及其字节长度。
    const auto index = lua_checkstring_view(L, 2);

    // 使用适合此容器的键查找方式，避免读取时插入。
    const auto it = find_string_map_entry(*map, index);
    // 键不存在时返回一个空值。
    if (it == map->end()) {
      return return_nil(L);
    }

    // 命中时按映射值类型压入脚本栈。
    push_lua_value(L, it->second);
    return ONE_RETURNVAL;
  }

  // 转交模板指定的写入回调，缺省行为是拒绝修改。
  static int NewIndexClosure(lua_State* L) {
    return NewIndex(L);
  }

  // 使用通用映射迭代器枚举键值对。
  static int PairsClosure(lua_State* L) {
    return Pairs<MapType>(L);
  }
  
  // 长度闭包省略表名，从首个捕获槽取容器。
  static int LenClosure(lua_State* L) {
    const auto map = reinterpret_cast<MapType*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));

    // 直接报告宿主映射条目数。
    lua_pushinteger(L, map->size());

    return ONE_RETURNVAL;
  }
};

// 索引适配器要求能查询长度并按位置随机访问。
template <typename ContainerT>
concept lua_indexable_container =
  std::ranges::random_access_range<ContainerT> &&
  std::ranges::sized_range<ContainerT> &&
  requires(ContainerT& container, std::size_t index) {
    container[index];
  };

// 将宿主容器的零基下标同时用于脚本直接读取和遍历。
template <lua_indexable_container ContainerT, typename ElementMetaTableT = void, auto PushElement = nullptr>
struct IndexedContainerMetaTable : public EmptyMetaTable {
  // 暴露绑定类型，供智能指针形式的元表创建接口使用。
  using Type = ContainerT;

  // 按整数下标取单个元素，越界时返回空值。
  static int IndexClosure(lua_State* L)
  {
    // 取出表名和容器，复合元素需要父表名来构造子表。
    const auto name = table_name_upvalue(L);
    auto container = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    ceph_assert(container);

    // 校验下标能表示为解释器整数。
    const auto index = luaL_checkinteger(L, 2);

    // 先排除负数，再用无符号长度检查上界，零是有效首项。
    if (index < 0 || static_cast<std::size_t>(index) >= std::size(*container)) {
      return return_nil(L);
    }

    // 直接读取和遍历复用同一元素转换规则。
    push_indexed_value<ElementMetaTableT>(
      L, name, static_cast<std::size_t>(index), (*container)[index]);
    return ONE_RETURNVAL;
  }

  // 用整数位置替换通用映射的有状态迭代器。
  static int PairsClosure(lua_State* L)
  {
    return Pairs<Type, stateless_iter>(L);
  }

  // 根据上一次返回的下标计算下一项，闭包不保存可变位置。
  static int stateless_iter(lua_State* L)
  {
    // 从遍历闭包读取名称及原容器地址。
    const auto name = table_name_upvalue(L);
    auto container = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    ceph_assert(container);

    // 初次传入空值时从零开始。
    std::size_t next_index = 0;
    // 有前一个下标才加一，避免跳过首项。
    if (!lua_isnil(L, -1)) {
      next_index = static_cast<std::size_t>(luaL_checkinteger(L, -1)) + 1;
    }

    // 到达当前长度时返回空键空值，空容器也走此分支。
    if (next_index >= std::size(*container)) {
      return return_nil_pair(L);
    }

    // 先压入下轮控制变量，再压入相应元素。
    lua_pushinteger(L, next_index);
    push_indexed_value<ElementMetaTableT>(
      L, name, next_index, (*container)[next_index]);
    return TWO_RETURNVALS;
  }

  // 从首个捕获值访问容器长度，不需要表名。
  static int LenClosure(lua_State* L)
  {
    const auto container = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
    ceph_assert(container);

    // 返回元素个数，最后一个有效下标比它小一。
    lua_pushinteger(L, std::size(*container));
    return ONE_RETURNVAL;
  }

private:
  // 按模板设置选择直接压值、自定义转换或创建子表。
  template <typename MetaTableT, typename ValueT>
  static void push_indexed_value(lua_State * const L,
                                 const std::string_view name,
                                 const std::size_t index,
                                 ValueT& value)
  {
    // 没有元素元表时才考虑标量和自定义回调。
    if constexpr (std::same_as<MetaTableT, void>) {
      // 未指定回调则使用通用值转换规则。
      if constexpr (PushElement == nullptr) {
        push_lua_value(L, value);
      } else {
        // 自定义回调同时取得父表名、零基位置和元素引用。
        PushElement(L, name, index, value);
      }
    } else {
      // 复合元素用十进制下标作为子表名，借用原元素地址。
      create_metatable<MetaTableT>(
        L, name, std::to_string(index), false, &value);
    }
  }
};

// 返回码描述加载和执行结果，只有源码路径会把脚本自身的返回值留在栈上。
int lua_execute(lua_State* L, const DoutPrefixProvider* dpp, const rgw::lua::LuaCodeType& code);

} // namespace rgw::lua
