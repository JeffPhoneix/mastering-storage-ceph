/*
 * Lua module wrapping librados::bufferlist
 */
#include <errno.h>
#include <string>
#include <sstream>
#include <math.h>
#include <lua.hpp>
#include "include/types.h"
#include "include/buffer.h"
#include "objclass/objclass.h"
#include "cls/lua/cls_lua.h"

// 注册和校验用户数据时共用这个元表名。
#define LUA_BUFFERLIST "ClsLua.Bufferlist"

// Lua 只分配包装结构，底层缓冲区可以来自本次类调用。
struct bufferlist_wrap {
  // 指向实际读写的链表，对借入的输出追加数据会直接改变方法回包。
  bufferlist *bl;
  // 非零表示包装对象负责释放链表，零表示生命周期由外部控制。
  int gc; /* do garbage collect? */
};

// 统一校验接收者或运算数，避免把其他类型的用户数据当作缓冲区。
static inline struct bufferlist_wrap *to_blwrap(lua_State *L, int pos = 1)
{
  // 元表不匹配会抛出 Lua 参数错误，调用方不会拿到错误类型的指针。
  return (bufferlist_wrap *)luaL_checkudata(L, pos, LUA_BUFFERLIST);
}

// 为对象类绑定取出指定参数中的缓冲区，不转移释放责任。
bufferlist *clslua_checkbufferlist(lua_State *L, int pos)
{
  // 先验证包装类型，再访问其中的 C++ 对象。
  struct bufferlist_wrap *blw = to_blwrap(L, pos);
  return blw->bl;
}

/*
 * Pushes a new bufferlist userdata object onto the stack. If @set is non-null
 * it is assumed to be a bufferlist that should not be garbage collected.
 */
// 在栈顶创建脚本可用的缓冲区对象，同时把同一指针交给绑定函数填充。
bufferlist *clslua_pushbufferlist(lua_State *L, bufferlist *set)
{
  // 包装结构本身随 Lua 用户数据回收。
  bufferlist_wrap *blw = static_cast<bufferlist_wrap *>(lua_newuserdata(L, sizeof(*blw)));
  // 读结果需要新容器，处理函数的输入和输出则直接借用已有容器。
  blw->bl = set ? set : new bufferlist();
  // 只有本次分配的链表才允许由终结方法删除。
  blw->gc = set ? 0 : 1;
  // 从注册表取回模块初始化时安装的方法和回收规则。
  luaL_getmetatable(L, LUA_BUFFERLIST);
  // 将元表绑定到下方的用户数据，栈顶重新露出包装对象。
  lua_setmetatable(L, -2);
  return blw->bl;
}

/*
 * Create a new bufferlist
 */
// 为脚本的 bufferlist.new 创建可独立回收的空链表。
static int bl_new(lua_State *L)
{
  // 空指针让包装层负责分配，栈顶对象就是唯一返回值。
  clslua_pushbufferlist(L, NULL);
  return 1;
}

/*
 * Convert bufferlist to Lua string
 */
// 将分段存储的内容作为一个 Lua 字符串返回。
static int bl_str(lua_State *L)
{
  // 默认检查第一个参数，即调用 str 的对象。
  bufferlist *bl = clslua_checkbufferlist(L);
  // 显式传入字节数，内容中的零字节也会进入字符串。
  lua_pushlstring(L, bl->c_str(), bl->length());
  return 1;
}

/*
 * Append a Lua string to bufferlist
 */
// 原地扩展接收者，脚本可借此填写第二个处理参数中的回复。
static int bl_append(lua_State *L)
{
  // 先取得目标链表，后续追加不会替换包装指针。
  bufferlist *bl = clslua_checkbufferlist(L);
  // 要求实参本身就是字符串，数字不会被隐式转成文本。
  luaL_checktype(L, 2, LUA_TSTRING);

  size_t len;
  // 同时取出字符串地址和字节数，避免按终止符截断。
  const char *data = lua_tolstring(L, 2, &len);
  // 按长度复制到链表末尾，调用结束后无需保留 Lua 字符串。
  bl->append(data, len);

  return 0;
}

/*
 * Return the length in bytes of bufferlist
 */
// 返回所有分段合计的字节数，供 Lua 长度运算使用。
static int bl_len(lua_State *L)
{
  bufferlist *bl = clslua_checkbufferlist(L);
  // 直接取链表长度，无需先拼成连续字符串。
  lua_pushinteger(L, bl->length());
  return 1;
}

/*
 * Perform byte-for-byte bufferlist equality test
 */
// 比较两个缓冲区的字节内容，独立分配的对象也可能相等。
static int bl_eq(lua_State *L)
{
  // 分别验证两个操作数，比较时解引用以避开指针身份判断。
  bufferlist *bl1 = clslua_checkbufferlist(L, 1);
  bufferlist *bl2 = clslua_checkbufferlist(L, 2);
  // 将底层相等判定作为一个 Lua 布尔值返回。
  lua_pushboolean(L, *bl1 == *bl2 ? 1 : 0);
  return 1;
}

/*
 * Bufferlist < operator
 */
// 将 Lua 的严格小于运算委托给链表比较器。
static int bl_lt(lua_State *L)
{
  // 保留栈中左右操作数的次序，避免颠倒排序方向。
  bufferlist *bl1 = clslua_checkbufferlist(L, 1);
  bufferlist *bl2 = clslua_checkbufferlist(L, 2);
  // 解引用后按内容比较，相等时返回假。
  lua_pushboolean(L, *bl1 < *bl2 ? 1 : 0);
  return 1;
}

/*
 * Bufferlist <= operator
 */
// 为非严格比较提供独立的元方法。
static int bl_le(lua_State *L)
{
  // 两侧都必须是已绑定同一缓冲区元表的用户数据。
  bufferlist *bl1 = clslua_checkbufferlist(L, 1);
  bufferlist *bl2 = clslua_checkbufferlist(L, 2);
  // 直接使用底层小于等于运算，内容相等时也成立。
  lua_pushboolean(L, *bl1 <= *bl2 ? 1 : 0);
  return 1;
}

/*
 * Bufferlist concatentation
 */
// 拼接生成第三个缓冲区，两个原操作数保持各自内容。
static int bl_concat(lua_State *L)
{
  // 在分配结果之前先确认左右两侧都能提供字节序列。
  bufferlist *bl1 = clslua_checkbufferlist(L, 1);
  bufferlist *bl2 = clslua_checkbufferlist(L, 2);
  // 新结果由 Lua 持有，不沿用任一操作数的借用标记。
  bufferlist *ret = clslua_pushbufferlist(L, NULL);
  // 先按完整长度复制左侧内容作为前缀。
  ret->append(bl1->c_str(), bl1->length());
  // 再追加右侧全部字节，结果仍在栈顶。
  ret->append(bl2->c_str(), bl2->length());
  return 1;
}

/*
 * Garbage collect bufferlist
 */
// 用户数据终结时根据创建时记录的归属决定是否释放底层链表。
static int bl_gc(lua_State *L)
{
  // 取回包装结构以同时检查指针和释放标志。
  struct bufferlist_wrap *blw = to_blwrap(L);
  ceph_assert(blw);
  // 已完成初始化的包装对象应持有有效的链表指针。
  ceph_assert(blw->bl);
  // 跳过外部传入的输入和回包，避免关闭解释器时删除调用方对象。
  if (blw->gc)
    delete blw->bl;
  return 0;
}

// 普通实例方法和运算、终结元方法共用一张注册表。
static const struct luaL_Reg bufferlist_methods[] = {
  {"str", bl_str},
  {"append", bl_append},
  {"__concat", bl_concat},
  {"__len", bl_len},
  {"__lt", bl_lt},
  {"__le", bl_le},
  {"__gc", bl_gc},
  {"__eq", bl_eq},
  {NULL, NULL}
};

// 模块表只提供构造入口，实例方法由元表查找。
static const struct luaL_Reg bllib_f[] = {
  {"new", bl_new},
  {NULL, NULL}
};

// 先建立实例行为，再返回含构造函数的模块表。
int luaopen_bufferlist(lua_State *L)
{
  /* Setup bufferlist user-data type */
  // 用固定名称创建或取得该解释器中的用户数据元表。
  luaL_newmetatable(L, LUA_BUFFERLIST);
  // 复制表引用，让元表自身也能作为实例查找方法的索引。
  lua_pushvalue(L, -1);
  lua_setfield(L, -2, "__index");

  // 将比较、拼接和回收等操作安装到元表。
  luaL_setfuncs(L, bufferlist_methods, 0);
  // 注册表仍持有元表，移除栈上副本以便独立构造模块。
  lua_pop(L, 1);

  // 另建公开的模块表，供初始化代码以全局名 bufferlist 发布。
  lua_newtable(L);
  // 仅将 new 注册到这个表中。
  luaL_setfuncs(L, bllib_f, 0);

  return 1;
}
