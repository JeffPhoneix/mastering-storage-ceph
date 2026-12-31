/*
 * Lua Bindings for RADOS Object Class
 */
#include <errno.h>
#include <setjmp.h>
#include <memory>
#include <string>
#include <sstream>
#include <lua.hpp>
#include "include/types.h"
#include "objclass/objclass.h"
#include "json_spirit/json_spirit.h"
#include "cls_lua.h"
#include "cls_lua_ops.h"

using namespace std;

// 声明对象类版本和加载名，两个执行入口在文件末尾一并注册。
CLS_VER(1,0)
CLS_NAME(lua)

/*
 * Jump point for recovering from Lua panic.
 *
 * Each call has its own jump point, in the stack frame of eval_generic(),
 * as several calls may be running at the same time. Its address is kept in
 * the extra space of the Lua state: reading it there needs no memory and
 * cannot fail, which matters as we may be handling an allocation failure.
 */
// 从当前解释器的额外存储取出本次调用的跳转点引用。
static jmp_buf*& cls_lua_panic_jump(lua_State *L)
{
  // 只读写预留的指针槽，内存耗尽时也无需再向 Lua 栈压值。
  return *static_cast<jmp_buf**>(lua_getextraspace(L));
}

/*
 * Handle Lua panic.
 */
// 未受保护的 Lua 错误通过当前请求的跳转点回到执行入口。
static int cls_lua_atpanic(lua_State *lua)
{
  CLS_ERR("error: Lua panic: %s", lua_tostring(lua, -1));
  // 跳回 eval_generic 的非零分支，由该栈帧统一关闭解释器。
  longjmp(*cls_lua_panic_jump(lua), 1);
  return 0;
}

// 在 Lua 错误对象之外保存绑定层的原始返回码。
struct clslua_err {
  // 为真时才有待消费的错误码，脚本通过包装后的 pcall 捕获后清零。
  bool error;
  // 记录失败子操作的返回值，或绑定层自行报告的负 errno。
  int ret;
};

/*
 * Input parameter encoding.
 */
// 由对象类方法选定解包方式，执行阶段不再猜测请求格式。
enum InputEncoding {
  // 文本入口要求顶层为含脚本和处理名的 JSON 对象。
  JSON_ENC,
  // 二进制入口使用客户端编码的 cls_lua_eval_op。
  BUFFERLIST_ENC,
};

// 将一次对象类调用的借用资源和解包结果关联到独立的 Lua 状态。
struct clslua_hctx {
  // 脚本内的 pcall 和最外层保护调用共用这份错误记录。
  struct clslua_err error;
  // 指定如何从原始请求中拆出脚本和参数。
  InputEncoding in_enc;
  // 保存正常退出保护调用时要交还 OSD 的方法状态，也可以为负。
  int ret;

  // 指向 eval_generic 的句柄参数，各绑定通过它复用同一 OSD 操作上下文。
  cls_method_context_t *hctx;
  // 借用完整方法负载，只有解包阶段需要读取外层格式。
  bufferlist *inbl;   // raw cls input
  // 借用类方法输出，处理函数可以直接向其中追加字节。
  bufferlist *outbl;  // raw cls output

  // 保存解包后的脚本，供加载器编译并执行顶层代码。
  string script;      // lua script
  // 脚本运行后再按此名查全局函数，空名允许仅执行顶层。
  string handler;     // lua handler
  // 持有解包后的处理参数，直到 Lua 状态关闭后才随上下文销毁。
  bufferlist input;   // lua handler input
};

/* Lua registry key for method context */
// 各解释器以同一静态地址作键，值分别指向各自的请求栈帧。
static char clslua_hctx_reg_key;

/*
 * Grabs the full method handler context
 */
// 取回当前调用的完整上下文，并保持原有 Lua 栈布局。
static clslua_hctx *__clslua_get_hctx(lua_State *L)
{
  /* lookup registry value */
  // 压入与 eval_generic 保存上下文时完全相同的地址键。
  lua_pushlightuserdata(L, &clslua_hctx_reg_key);
  // 注册表查找会用对应值替换栈顶的键。
  lua_gettable(L, LUA_REGISTRYINDEX);

  /* check cls_lua assumptions */
  // 执行脚本前必须已登记上下文，缺失属于绑定初始化错误。
  ceph_assert(!lua_isnil(L, -1));
  // 这里只接受保存借用地址的轻量用户数据。
  ceph_assert(lua_type(L, -1) == LUA_TLIGHTUSERDATA);

  /* cast and cleanup stack */
  // 还原指向请求栈帧的指针，注册表不接管它的生命周期。
  clslua_hctx *hctx = (struct clslua_hctx *)lua_touserdata(L, -1);
  // 弹出临时查找结果，避免干扰调用方按栈顶计算返回值个数。
  lua_pop(L, 1);

  return hctx;
}

/*
 * Get the method context out of the registry. This is called at the beginning
 * of each clx_cxx_* wrapper, and must be set before there is any chance a Lua
 * script calling a 'cls' module function that requires it.
 */
// 只向对象操作绑定提供当前 OSD 方法句柄。
static cls_method_context_t clslua_get_hctx(lua_State *L)
{
  // 由解释器定位请求，脚本参数无需携带目标对象标识。
  struct clslua_hctx *hctx = __clslua_get_hctx(L);
  // 解引用外层保存的句柄地址，传给 cls_cxx 接口。
  return *hctx->hctx;
}

/*
 * Returns a reference to cls_lua error state from registry.
 */
// 返回请求内可修改的错误记录，让抛错和捕获两端共享状态。
struct clslua_err *clslua_checkerr(lua_State *L)
{
  // 从当前状态取址，避免并行请求相互消费错误。
  struct clslua_hctx *hctx = __clslua_get_hctx(L);
  struct clslua_err *err = &hctx->error;
  return err;
}


/* Registry key for real `pcall` function */
// 单独保存基础库的 pcall，替换全局函数后仍可调用原实现。
static char clslua_pcall_reg_key;

/*
 * Wrap Lua pcall to check for errors thrown by cls_lua (e.g. I/O errors or
 * bufferlist decoding errors). The global error is cleared before returning
 * to the caller.
 */
// 保留原生保护调用的结果序列，绑定层失败时额外返回错误码。
static int clslua_pcall(lua_State *L)
{
  // 先数清目标函数及其实参，稍后插入的原生 pcall 不计入其中。
  int nargs = lua_gettop(L);
  // 按初始化时保存的私有键查找原函数，避免递归进入包装层。
  lua_pushlightuserdata(L, &clslua_pcall_reg_key);
  lua_gettable(L, LUA_REGISTRYINDEX);
  // 把原生 pcall 放在目标函数之前，使原来的整组栈值成为它的参数。
  lua_insert(L, 1);
  // 保留成功标志和全部结果，失败时栈顶为错误对象。
  lua_call(L, nargs, LUA_MULTRET);
  // 检查这次受保护调用是否留下绑定层错误。
  struct clslua_err *err = clslua_checkerr(L);
  ceph_assert(err);
  // 普通 Lua 错误没有附加状态，直接保持原生返回布局。
  if (err->error) {
    // 消费标志后脚本可继续调用对象接口，不会把旧错误带到下一次调用。
    err->error = false;
    // 将原始返回码压到错误对象上方。
    lua_pushinteger(L, err->ret);
    // 调整为失败标志、错误码、错误对象三个返回值。
    lua_insert(L, -2);
  }
  // 栈上只剩要交还脚本的结果，数量可随目标函数变化。
  return lua_gettop(L);
}


/*
 * cls_log
 */
// 将脚本参数拼成一条日志，并把同一文本作为 Lua 返回值。
static int clslua_log(lua_State *L)
{
  int nargs = lua_gettop(L);

  // 无参数时既不输出也不返回字符串。
  if (!nargs)
    return 0;

  // 默认把所有参数当作正文，只有识别出级别才跳过首项。
  int loglevel = LOG_LEVEL_DEFAULT;
  bool custom_ll = false;

  /* check if first arg can be a log level */
  // 至少保留一项正文，单独传入数字时仍按正文打印。
  if (nargs > 1 && lua_isnumber(L, 1)) {
    int ll = (int)lua_tonumber(L, 1);
    // 转成整数后为负则沿用默认级别，首项也参与拼接。
    if (ll >= 0) {
      loglevel = ll;
      custom_ll = true;
    }
  }

  /* check space for args and seperators (" ") */
  // 每段正文占一格，相邻两段之间另需一格空格。
  int nelems = ((nargs - (custom_ll ? 1 : 0)) * 2) - 1;
  // 一次检查所需额外栈空间，不足时由 Lua 报错。
  luaL_checkstack(L, nelems, "rados.log(..)");

  // 按原顺序遍历正文，显式级别不进入结果字符串。
  for (int i = custom_ll ? 2 : 1; i <= nargs; i++) {
    // 先尝试使用 Lua 对字符串和数字的直接转换。
    const char *part = lua_tostring(L, i);
    // 无法直接转换时，布尔值显示真伪，其余值显示类型名称。
    if (!part) {
      if (lua_type(L, i) == LUA_TBOOLEAN)
        part = lua_toboolean(L, i) ? "true" : "false";
      else
        part = luaL_typename(L, i);
    }
    lua_pushstring(L, part);
    // 只在还有下一段时压入分隔符，保证数量与预留一致。
    if ((i+1) <= nargs)
      lua_pushstring(L, " ");
  }

  /* join string parts and send to Ceph/reply log */
  // 合并新增的正文和空格，原始参数仍在它们下方。
  lua_concat(L, nelems);
  CLS_LOG(loglevel, "%s", lua_tostring(L, -1));

  /* concat leaves result at top of stack */
  // 栈顶拼接结果同时作为脚本可用的唯一返回值。
  return 1;
}

// 此键对应本次脚本的处理函数登记表，按函数对象而非名称索引。
static char clslua_registered_handle_reg_key;

/*
 * Register a function to be used as a handler target
 */
// 登记可供请求选取的函数，同一个函数对象只能登记一次。
static int clslua_register(lua_State *L)
{
  // 注册参数必须是函数本身，不能仅传全局名称。
  luaL_checktype(L, 1, LUA_TFUNCTION);

  /* get table of registered handlers */
  // 从注册表取得执行顶层代码前建好的空表或已有登记的表。
  lua_pushlightuserdata(L, &clslua_registered_handle_reg_key);
  lua_gettable(L, LUA_REGISTRYINDEX);
  ceph_assert(lua_type(L, -1) == LUA_TTABLE);

  /* lookup function argument */
  // 复制函数作查找键，保留原参数供写入时使用。
  lua_pushvalue(L, 1);
  lua_gettable(L, -2);

  // 只有未登记过的函数才能新增条目。
  if (lua_isnil(L, -1)) {
    // 以同一函数同时作键和值，调用前可按对象身份复核。
    lua_pushvalue(L, 1);
    lua_pushvalue(L, 1);
    // 消耗两个副本写入表，原查找结果仍位于表上方。
    lua_settable(L, -4);
  } else {
    // 即使全局别名不同，重复登记同一函数仍会抛错。
    lua_pushstring(L, "Cannot register handler more than once");
    return lua_error(L);
  }

  return 0;
}

/*
 * Check if a function is registered as a handler
 */
// 校验全局查到的函数确实是脚本登记过的对象。
static void clslua_check_registered_handler(lua_State *L)
{
  // 栈顶必须保留即将调用的函数。
  luaL_checktype(L, -1, LUA_TFUNCTION);

  /* get table of registered handlers */
  // 取回本次执行专用的登记表，不能沿用其他请求的注册结果。
  lua_pushlightuserdata(L, &clslua_registered_handle_reg_key);
  lua_gettable(L, LUA_REGISTRYINDEX);
  ceph_assert(lua_type(L, -1) == LUA_TTABLE);

  /* lookup function argument */
  // 用表下方的目标函数副本查找，保留原函数待调用。
  lua_pushvalue(L, -2);
  lua_gettable(L, -2);

  // 若全局名称已改指未登记的函数，原始身份比较就会失败。
  if (!lua_rawequal(L, -1, -3)) {
    lua_pushstring(L, "Handler is not registered");
    // 此处未设置绑定错误码，未捕获时由外层映射为通用错误。
    lua_error(L);
  }

  // 只移除查找结果和登记表，让原函数重新位于栈顶。
  lua_pop(L, 2);
}

/*
 * Handle result of a cls_cxx_* call. If @ok is non-zero then we return with
 * the number of Lua return arguments on the stack. Otherwise we save error
 * information in the registry and throw a Lua error.
 */
// 将对象操作结果转换成 Lua 返回值个数或带原始状态的异常。
static int clslua_opresult(lua_State *L, int ok, int ret, int nargs,
    bool error_on_stack = false)
{
  // 取得与当前解释器关联的错误槽，供后续保护调用读取。
  struct clslua_err *err = clslua_checkerr(L);

  ceph_assert(err);
  // 上一错误尚未被消费就再次返回操作结果，说明错误状态已失配。
  if (err->error) {
    CLS_ERR("error: cls_lua state machine: unexpected error");
    // 无法确定应传播哪个错误，直接终止而不覆盖旧记录。
    ceph_abort();
  }

  /* everything is cherry */
  // 各接口自行判定成功，读取到正数字节也可以成功。
  if (ok)
    // 只报告栈顶已有的返回值个数，底层状态码不会自动压栈。
    return nargs;

  /* set error in registry */
  // 先标记错误并保存返回码，抛出后控制流将离开当前绑定。
  err->error = true;
  err->ret = ret;

  /* push error message */
  // 参数校验可能已准备好更具体的消息，此时沿用栈顶内容。
  if (!error_on_stack)
    // 将负返回码转为 strerror 接受的正错误号。
    lua_pushfstring(L, "%s", strerror(-ret));

  // 交由最近的保护调用捕获，脚本未捕获时传播到 eval_generic。
  return lua_error(L);
}

/*
 * cls_cxx_create
 */
// 在当前对象上发起创建子操作，由外层请求统一处理事务。
static int clslua_create(lua_State *lua)
{
  // 目标对象取自方法句柄，脚本只需选择是否独占创建。
  cls_method_context_t hctx = clslua_get_hctx(lua);
  // 遵循 Lua 真值规则，省略参数为假，数字零也会被视为真。
  int exclusive = lua_toboolean(lua, 1);

  // 独占标志使已存在且非白化的对象触发负 EEXIST。
  int ret = cls_cxx_create(hctx, exclusive);
  // 创建成功不压入结果，失败交给保护调用处理。
  return clslua_opresult(lua, (ret == 0), ret, 0);
}

/*
 * cls_cxx_remove
 */
// 删除类调用所针对的对象，删除范围不限于对象数据区。
static int clslua_remove(lua_State *lua)
{
  // 复用外层操作上下文，删除与其他脚本写入共用事务。
  cls_method_context_t hctx = clslua_get_hctx(lua);

  // 将删除交给 OSD 的 DELETE 路径判断对象状态。
  int ret = cls_cxx_remove(hctx);
  // 只有零表示成功，负状态不会作为普通脚本返回值传递。
  return clslua_opresult(lua, (ret == 0), ret, 0);
}

/*
 * cls_cxx_stat
 */
// 将对象大小和修改时间按固定顺序交给脚本。
static int clslua_stat(lua_State *L)
{
  // 查询当前请求所见的对象状态。
  cls_method_context_t hctx = clslua_get_hctx(L);

  uint64_t size;
  time_t mtime;
  // 由对象类接口解码大小和时间，解码失败也会返回负值。
  int ret = cls_cxx_stat(hctx, &size, &mtime);
  // 仅成功时两个输出参数才可用。
  if (!ret) {
    // 第一项是对象逻辑长度，单位为字节。
    lua_pushinteger(L, size);
    // 第二项为修改时间的整秒部分，未携带纳秒。
    lua_pushinteger(L, mtime);
  }
  // 成功返回两个整数，失败时不读取未填充的输出。
  return clslua_opresult(L, (ret == 0), ret, 2);
}

/*
 * cls_cxx_read
 */
// 同步读取当前对象的一段数据，返回承载实际读取内容的缓冲区。
static int clslua_read(lua_State *L)
{
  // 通过现有方法句柄在本次请求内执行读取。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 前两项依次是字节偏移和请求字节数，绑定层均以 int 接收。
  int offset = luaL_checkinteger(L, 1);
  int length = luaL_checkinteger(L, 2);
  // 先创建由 Lua 回收的结果容器，使读取接口可以直接填入数据。
  bufferlist *bl = clslua_pushbufferlist(L, NULL);
  // 底层同步读取返回实际字节数，可能小于请求长度。
  int ret = cls_cxx_read(hctx, offset, length, bl);
  // 零字节也是成功，脚本只收到缓冲区。
  return clslua_opresult(L, (ret >= 0), ret, 1);
}

/*
 * cls_cxx_write
 */
// 将指定区间的写入加入当前对象的操作上下文。
static int clslua_write(lua_State *L)
{
  // 写入沿用外层事务，子操作返回时尚不能据此判断提交完成。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 前两项按字节指定起点和长度，长度独立于第三项给出的数据。
  int offset = luaL_checkinteger(L, 1);
  int length = luaL_checkinteger(L, 2);
  // 校验第三项的缓冲区类型，绑定层不自行裁剪数据。
  bufferlist *bl = clslua_checkbufferlist(L, 3);
  // 传入整个链表，OSD 会拒绝声明长度与实际字节数不符的写入。
  int ret = cls_cxx_write(hctx, offset, length, bl);
  // 正常写入不返回字节计数，错误通过异常传出。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_cxx_write_full
 */
// 以一个缓冲区替换对象的全部数据内容。
static int clslua_write_full(lua_State *L)
{
  // 全量写仍受本次类调用的对象范围约束。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 唯一的数据参数同时决定写入内容和新长度。
  bufferlist *bl = clslua_checkbufferlist(L, 1);
  // 底层使用 WRITEFULL，从零偏移写入并按链表长度确定大小。
  int ret = cls_cxx_write_full(hctx, bl);
  // 子操作成功时不向脚本返回额外状态。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_cxx_getxattr
 */
// 按扩展属性名读取二进制属性值。
static int clslua_getxattr(lua_State *L)
{
  // 属性与数据区属于同一次调用指定的对象。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 底层按 C 字符串取得属性名长度，嵌入零字节会截断名称。
  const char *name = luaL_checkstring(L, 1);
  // 为属性值单独分配链表，允许它在绑定返回后继续使用。
  bufferlist  *bl = clslua_pushbufferlist(L, NULL);
  // 接口把属性内容移入链表，成功状态为值的字节数。
  int ret = cls_cxx_getxattr(hctx, name, bl);
  // 空属性值也有有效的返回容器，负数才抛错。
  return clslua_opresult(L, (ret >= 0), ret, 1);
}

/*
 * cls_cxx_getxattrs
 */
// 将当前对象的扩展属性集合转换为按名称索引的 Lua 表。
static int clslua_getxattrs(lua_State *L)
{
  // 在当前对象上下文中一次读取全部属性。
  cls_method_context_t hctx = clslua_get_hctx(L);

  map<string, bufferlist> attrs;
  // 先由底层解码完整映射，避免逐个名称再次查询。
  int ret = cls_cxx_getxattrs(hctx, &attrs);
  // 读取或解码失败时抛出原错误，不能用空表代替。
  if (ret < 0)
    return clslua_opresult(L, 0, ret, 0);

  // 按属性数量预留散列表空间，空集合仍会生成有效表。
  lua_createtable(L, 0, attrs.size());

  // 每轮放入一个属性名和一个可独立持有的值。
  for (auto it = attrs.cbegin(); it != attrs.cend(); it++) {
    // 名称先入栈，作为随后赋值的键。
    lua_pushstring(L, it->first.c_str());
    // 给每个属性新建包装对象，避免引用即将销毁的局部映射成员。
    bufferlist  *bl = clslua_pushbufferlist(L, NULL);
    // 复制链表以保留底层数据引用，局部映射退出后仍可读取。
    *bl = it->second; // xfer ownership... will be GC'd
    // 消耗键和值，把表重新留在栈顶供下轮使用。
    lua_settable(L, -3);
  }

  // 将构造好的整张表作为唯一结果。
  return clslua_opresult(L, 1, ret, 1);
}

/*
 * cls_cxx_setxattr
 */
// 使用名称和二进制缓冲区设置当前对象的扩展属性。
static int clslua_setxattr(lua_State *L)
{
  // 属性更新随外层对象事务处理。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 名称按字符串读取，属性内容必须另以缓冲区传入。
  const char *name = luaL_checkstring(L, 1);
  bufferlist *bl = clslua_checkbufferlist(L, 2);
  // 底层按链表字节数写值，数据中的零字节会保留。
  int ret = cls_cxx_setxattr(hctx, name, bl);
  // 成功时未压入新值却返回一项，按两个参数调用时返回栈顶的值缓冲区。
  return clslua_opresult(L, (ret == 0), ret, 1);
}

/*
 * cls_cxx_map_get_val
 */
// 读取单个 OMAP 键的值，区分缺键和存在但内容为空。
static int clslua_map_get_val(lua_State *L)
{
  // 从当前对象的 OMAP 查询，脚本无需再次指定对象。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 首参按字符串作为精确匹配的键。
  const char *key = luaL_checkstring(L, 1);
  // 先压入可由 Lua 持有的结果，供底层填充。
  bufferlist  *bl = clslua_pushbufferlist(L, NULL);
  // 底层对单键集合发起查询，结果集合为空时返回负 ENOENT。
  int ret = cls_cxx_map_get_val(hctx, key, bl);
  // 成功状态为零，返回的是值链表而非匹配数。
  return clslua_opresult(L, (ret == 0), ret, 1);
}

/*
 * cls_cxx_map_set_val
 */
// 将一个键及其缓冲区值写入当前对象的 OMAP。
static int clslua_map_set_val(lua_State *L)
{
  // 取得本次调用共享的写入上下文。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 此单键接口接受字符串键和缓冲区值，区别于批量接口的字符串值。
  const char *key = luaL_checkstring(L, 1);
  bufferlist *val = clslua_checkbufferlist(L, 2);
  // 由底层编码为只有一项的 OMAPSETVALS 子操作。
  int ret = cls_cxx_map_set_val(hctx, key, val);
  // 成功时没有 Lua 返回值，失败保留底层错误码。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_cxx_map_clear
 */
// 清除对象的 OMAP 键值和头部，保留对象数据区。
static int clslua_map_clear(lua_State *L)
{
  // 清理范围限于当前句柄对应的对象。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 交由 OSD 检查池的 OMAP 支持和对象是否存在。
  int ret = cls_cxx_map_clear(hctx);
  // 对已有对象清空成功无需额外结果，错误照常抛出。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_cxx_map_get_keys
 */
// 列出一页 OMAP 键，使用键到真值的映射表示集合。
static int clslua_map_get_keys(lua_State *L)
{
  // 分页查询沿用本次调用的对象上下文。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 起始键本身不计入本页，从其后开始枚举。
  const char *start_after = luaL_checkstring(L, 1);
  // 上限按键的个数计算，绑定层未额外校验正负。
  int max_to_get = luaL_checkinteger(L, 2);

  std::set<string> keys;
  bool more;
  // 底层同时填充键集合和是否还有后续结果的标志。
  int ret = cls_cxx_map_get_keys(hctx, start_after, max_to_get, &keys, &more);
  // 非负返回值为本页键数，负数才是查询失败。
  if (ret < 0)
    return clslua_opresult(L, 0, ret, 0);

  // 以键数量预留散列表空间，不创建按序号访问的数组。
  lua_createtable(L, 0, keys.size());

  // 遍历底层有序集合，转为 Lua 表后不保证遍历顺序。
  for (auto it = keys.cbegin(); it != keys.cend(); it++) {
    const std::string& key = *it;
    // 直接用键名作为下标，脚本可据此检查成员资格。
    lua_pushstring(L, key.c_str());
    // 用真值表示存在，无需再读取该键的内容。
    lua_pushboolean(L, 1);
    // 写入一项后只保留结果表，供下一轮填充。
    lua_settable(L, -3);
  }

  // 只返回集合表，底层的 more 标志没有传给脚本。
  return clslua_opresult(L, 1, ret, 1);
}

/*
 * cls_cxx_map_get_vals
 */
// 按起点和前缀读取一页 OMAP 键值对。
static int clslua_map_get_vals(lua_State *L)
{
  // 在当前对象上同时应用分页和筛选条件。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 从指定键之后开始，随后只保留匹配前缀的键。
  const char *start_after = luaL_checkstring(L, 1);
  const char *filter_prefix= luaL_checkstring(L, 2);
  // 第三个参数限制返回条目数，不是值的字节预算。
  int max_to_get = luaL_checkinteger(L, 3);

  map<string, bufferlist> kvpairs;
  bool more;
  // 底层把本页内容和续页标志分别写入两个输出参数。
  int ret = cls_cxx_map_get_vals(hctx, start_after, filter_prefix,
      max_to_get, &kvpairs, &more);
  // 查询或解码失败时立即抛错，空页则继续建表。
  if (ret < 0)
    return clslua_opresult(L, 0, ret, 0);

  // 根据实际匹配数为字符串下标预留空间。
  lua_createtable(L, 0, kvpairs.size());

  // 将本页每个键映射到自己的缓冲区包装对象。
  for (auto it = kvpairs.cbegin(); it != kvpairs.cend(); it++) {
    // 先压入键，后续的值将与它一起写入结果表。
    lua_pushstring(L, it->first.c_str());
    // 由 Lua 持有新链表，避免借用局部映射中元素的地址。
    bufferlist  *bl = clslua_pushbufferlist(L, NULL);
    // 赋值后即使局部映射销毁，结果仍持有对应的数据段。
    *bl = it->second; // xfer ownership... will be GC'd
    // 将键值对写入下方的表并弹出这两个临时栈项。
    lua_settable(L, -3);
  }

  // 只返回本页映射，脚本没有直接取得 more 或底层计数。
  return clslua_opresult(L, 1, ret, 1);
}

/*
 * cls_cxx_map_read_header
 */
// 单独读取 OMAP 头部，无需枚举任何键。
static int clslua_map_read_header(lua_State *L)
{
  // 获取与键值区相同的对象上下文。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 让 Lua 管理头部结果，避免覆盖方法输出缓冲区。
  bufferlist *bl = clslua_pushbufferlist(L, NULL);
  // 底层把 OMAPGETHEADER 返回的原始字节移入结果。
  int ret = cls_cxx_map_read_header(hctx, bl);
  // 只要读取未失败就返回一个链表，包括空头部。
  return clslua_opresult(L, (ret >= 0), ret, 1);
}

/*
 * cls_cxx_map_write_header
 */
// 用脚本提供的缓冲区更新 OMAP 头部。
static int clslua_map_write_header(lua_State *L)
{
  // 头部更新并入当前对象的操作上下文。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 直接取得传入链表的地址，未为头部另建副本。
  bufferlist *bl = clslua_checkbufferlist(L, 1);
  // 底层将链表移入子操作，调用后不能依赖原缓冲区仍保留内容。
  int ret = cls_cxx_map_write_header(hctx, bl);
  // 成功不返回旧头部，失败按绑定层约定抛错。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_cxx_map_set_vals
 */
// 先完整校验 Lua 表并转换键值，再一次性提交批量 OMAP 更新。
static int clslua_map_set_vals(lua_State *L)
{
  // 所有条目都写入本次类调用所针对的同一对象。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 首参必须是表，类型错误由 Lua 参数检查直接抛出。
  luaL_checktype(L, 1, LUA_TTABLE);

  // 暂存转换结果，遍历中途失败不会发出这一批写入。
  map<string, bufferlist> kvpairs;

  // 从空键开始迭代，每轮只弹出值，保留原键供 lua_next 继续定位。
  for (lua_pushnil(L); lua_next(L, 1); lua_pop(L, 1)) {
    /*
     * In the case of a numeric key a copy is made on the stack because
     * converting to a string would otherwise manipulate the original key and
     * cause problems for iteration.
     */
    string key;
    // 栈顶是值，下一格才是决定转换方式的键。
    int type_code = lua_type(L, -2);
    switch (type_code) {
      case LUA_TSTRING:
        // 未取显式长度，字符串键按首个零字节截断。
        key.assign(lua_tolstring(L, -2, NULL));
        break;

      case LUA_TNUMBER:
        // 仅转换数字键的副本，保持遍历游标的类型和值不变。
        lua_pushvalue(L, -2);
        // 将数字的 Lua 文本表示作为实际 OMAP 键。
        key.assign(lua_tolstring(L, -1, NULL));
        // 弹出副本，让原值恢复到栈顶。
        lua_pop(L, 1);
        break;

      default:
        // 对其他键类型生成具体错误消息，停止本批转换。
        lua_pushfstring(L, "map_set_vals: invalid key type (%s)",
            lua_typename(L, type_code));
        // 最后一个参数为真，保留栈顶消息并附带负 EINVAL。
        return clslua_opresult(L, 0, -EINVAL, 0, true);
    }

    bufferlist val;
    // 键转换已经结束，现在按原值的实际类型进行检查。
    type_code = lua_type(L, -1);
    switch (type_code) {
      // 批量接口只接受字符串值，不会自动转换数字或缓冲区对象。
      case LUA_TSTRING:
        {
          size_t len;
          // 取显式字节数，值中可以包含零字节。
          const char *data = lua_tolstring(L, -1, &len);
          // 将当前值复制到链表中，后续弹出栈项不影响待写数据。
          val.append(data, len);
        }
        break;

      default:
        // 值不合法时一并报告对应键，便于脚本定位失败条目。
        lua_pushfstring(L, "map_set_vals: invalid val type (%s) for key (%s)",
            lua_typename(L, type_code), key.c_str());
        // 复用已生成的消息抛错，不会提交先前暂存的条目。
        return clslua_opresult(L, 0, -EINVAL, 0, true);
    }

    // 不同键转换成同一字符串时，后遍历到的值覆盖先前暂存值。
    kvpairs[key] = val;
  }

  // 全表转换完成后，底层把整个映射编码为一条 OMAPSETVALS。
  int ret = cls_cxx_map_set_vals(hctx, &kvpairs);

  // 一次返回整批的处理状态，不逐键返回结果。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_cxx_map_remove_key
 */
// 从当前对象的 OMAP 删除一个指定键。
static int clslua_map_remove_key(lua_State *L)
{
  // 取得当前对象句柄，删除范围不涉及其他对象。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 将第一个参数作为待删除键名。
  const char *key = luaL_checkstring(L, 1);
  // 底层把单键包装成集合并发出移除子操作。
  int ret = cls_cxx_map_remove_key(hctx, key);
  // 只检查操作是否成功，不返回被移除的值。
  return clslua_opresult(L, (ret == 0), ret, 0);
}

/*
 * cls_current_version
 */
// 向脚本公开当前 PG 的最近用户版本。
static int clslua_current_version(lua_State *L)
{
  // 通过对象类句柄找到本次操作所属的 PG。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 读取的是 PG 的 last_user_version，不能当成本次写入的最终版本。
  uint64_t version = cls_current_version(hctx);
  // 将版本作为 Lua 整数返回，此查询没有单独的错误状态。
  lua_pushinteger(L, version);
  return clslua_opresult(L, 1, 0, 1);
}

/*
 * cls_current_subop_num
 */
// 取得当前操作上下文累计处理的子操作数。
static int clslua_current_subop_num(lua_State *L)
{
  // 同一类调用中的嵌套对象操作共享该计数。
  cls_method_context_t hctx = clslua_get_hctx(L);
  // 读取 OSD 遍历子操作时维护的 processed_subop_count。
  int num = cls_current_subop_num(hctx);
  // 数值零也是有效结果，按一个整数交还脚本。
  lua_pushinteger(L, num);
  return clslua_opresult(L, 1, 0, 1);
}

/*
 * cls_current_subop_version
 */
// 取得由 PG 用户版本和当前子操作计数组成的文本。
static int clslua_current_subop_version(lua_State *L)
{
  // 两部分都从同一方法句柄所关联的上下文取得。
  cls_method_context_t hctx = clslua_get_hctx(L);
  string s;
  // 由公共接口按版本号、点号、子操作数的顺序格式化。
  cls_cxx_subop_version(hctx, &s);
  // 保留文本形式，以免把两段编号误解为浮点数。
  lua_pushstring(L, s.c_str());
  return clslua_opresult(L, 1, 0, 1);
}

/*
 * Functions registered in the 'cls' module.
 */
// 这些名称安装在全局 objclass 表中，供脚本顶层和处理函数共同使用。
static const luaL_Reg clslua_lib[] = {
  // mgmt
  // 登记处理函数与写日志均在当前解释器中完成。
  {"register", clslua_register},
  {"log", clslua_log},

  // data
  // 数据操作通过方法上下文指向本次请求的对象。
  {"create", clslua_create},
  {"remove", clslua_remove},
  {"stat", clslua_stat},
  {"read", clslua_read},
  {"write", clslua_write},
  {"write_full", clslua_write_full},

  // xattr
  // 扩展属性按名称访问，值保留缓冲区形式。
  {"getxattr", clslua_getxattr},
  {"getxattrs", clslua_getxattrs},
  {"setxattr", clslua_setxattr},

  // omap
  // OMAP 入口分别提供键值分页、头部访问和写入操作。
  {"map_clear", clslua_map_clear},
  {"map_get_keys", clslua_map_get_keys},
  {"map_get_vals", clslua_map_get_vals},
  {"map_read_header", clslua_map_read_header},
  {"map_write_header", clslua_map_write_header},
  {"map_get_val", clslua_map_get_val},
  {"map_set_val", clslua_map_set_val},
  {"map_set_vals", clslua_map_set_vals},
  {"map_remove_key", clslua_map_remove_key},

  // env
  // 版本查询读取 OSD 上下文，调用本身不发起数据读写。
  {"current_version", clslua_current_version},
  {"current_subop_num", clslua_current_subop_num},
  {"current_subop_version", clslua_current_subop_version},

  // 空名称标记注册项结束，供 luaL_setfuncs 遍历。
  {NULL, NULL}
};

/*
 * Set const int in table at top of stack
 */
// 将常量名和整数值写到栈顶模块表，脚本可按名称引用错误号。
#define SET_INT_CONST(var) do { \
  lua_pushinteger(L, var); \
  lua_setfield(L, -2, #var); \
} while (0)

/*
 *
 */
// 创建对象操作模块，让脚本从同一个表取得函数和错误号。
static int luaopen_objclass(lua_State *L)
{
  // 新表在初始化完成前始终留在栈上，供后续注册写入。
  lua_newtable(L);

  /*
   * Register cls functions (cls.log, etc...)
   */
  // 需要对象句柄的绑定自行查询注册表，注册函数时无需捕获上值。
  luaL_setfuncs(L, clslua_lib, 0);

  /*
   * Register generic errno values under 'cls'
   */
  // 表中保存正的 errno 常量，与绑定返回的负错误码比较时需取反。
  SET_INT_CONST(EPERM);
  SET_INT_CONST(ENOENT);
  SET_INT_CONST(ESRCH);
  SET_INT_CONST(EINTR);
  SET_INT_CONST(EIO);
  SET_INT_CONST(ENXIO);
  SET_INT_CONST(E2BIG);
  SET_INT_CONST(ENOEXEC);
  SET_INT_CONST(EBADF);
  SET_INT_CONST(ECHILD);
  SET_INT_CONST(EAGAIN);
  SET_INT_CONST(ENOMEM);
  SET_INT_CONST(EACCES);
  SET_INT_CONST(EFAULT);
  SET_INT_CONST(EBUSY);
  SET_INT_CONST(EEXIST);
  SET_INT_CONST(EXDEV);
  SET_INT_CONST(ENODEV);
  SET_INT_CONST(ENOTDIR);
  SET_INT_CONST(EISDIR);
  SET_INT_CONST(EINVAL);
  SET_INT_CONST(ENFILE);
  SET_INT_CONST(EMFILE);
  SET_INT_CONST(ENOTTY);
  SET_INT_CONST(EFBIG);
  SET_INT_CONST(ENOSPC);
  SET_INT_CONST(ESPIPE);
  SET_INT_CONST(EROFS);
  SET_INT_CONST(EMLINK);
  SET_INT_CONST(EPIPE);
  SET_INT_CONST(EDOM);
  SET_INT_CONST(ERANGE);

  // 将完成注册的模块表交给 luaL_requiref 发布。
  return 1;
}

/*
 * Setup the execution environment. Our sandbox currently is not
 * sophisticated. With a new Lua state per-request we don't need to work about
 * users stepping on each other, but we do rip out access to the local file
 * system. All this will change when/if we decide to use some shared Lua
 * states, most likely for performance reasons.
 */
// 在运行用户代码之前装入本次请求需要的基础函数和对象接口。
static void clslua_setup_env(lua_State *L)
{
  // 先打开基础库，才能取得待包装的原生 pcall。
  luaL_requiref(L, "_G", luaopen_base, 1);
  // 全局环境已保留模块，移除栈上多余引用。
  lua_pop(L, 1);

  /*
   * Wrap `pcall` to intercept errors. First save a reference to the default
   * Lua `pcall` function, and then replace `pcall` with our version.
   */
  // 以私有地址为键保存原生函数，脚本重定义全局名也不会改变此引用。
  lua_pushlightuserdata(L, &clslua_pcall_reg_key);
  lua_getglobal(L, "pcall");
  lua_settable(L, LUA_REGISTRYINDEX);

  // 用能消费对象类错误记录的包装函数替换全局 pcall。
  lua_pushcfunction(L, clslua_pcall);
  lua_setglobal(L, "pcall");

  /* mask unsafe */
  // 清除从本地文件加载代码的全局入口。
  lua_pushnil(L);
  lua_setglobal(L, "loadfile");

  /* mask unsafe */
  // 同时移除直接执行文件的基础库函数。
  lua_pushnil(L);
  lua_setglobal(L, "dofile");

  /* not integrated into our error handling */
  // 移除未接入错误槽消费流程的另一保护调用入口。
  lua_pushnil(L);
  lua_setglobal(L, "xpcall");

  // 分别开放表、字符串和数学库，每次注册后移除栈上副本。
  luaL_requiref(L, LUA_TABLIBNAME, luaopen_table, 1);
  lua_pop(L, 1);

  // 字符串库供脚本处理从缓冲区取出的字节串。
  luaL_requiref(L, LUA_STRLIBNAME, luaopen_string, 1);
  lua_pop(L, 1);

  // 数学函数单独加载，不在此批量打开所有标准库。
  luaL_requiref(L, LUA_MATHLIBNAME, luaopen_math, 1);
  lua_pop(L, 1);

  // 使用实际全局名 objclass 发布对象操作和正错误号。
  luaL_requiref(L, "objclass", luaopen_objclass, 1);
  lua_pop(L, 1);

  // 在脚本创建或接收缓冲区前安装其元表和构造函数。
  luaL_requiref(L, "bufferlist", luaopen_bufferlist, 1);
  lua_pop(L, 1);
}

/*
 * Schema:
 * {
 *   "script": "...",
 *   "handler": "...",
 *   "input": "..." # optional
 * }
 */
// 校验 JSON 请求字段，失败时用非零返回值通知调用方并另存方法错误码。
static int unpack_json_command(lua_State *L, struct clslua_hctx *ctx,
    std::string& script, std::string& handler, std::string& input,
    size_t *input_len)
{
  // the input is not null-terminated
  // 按完整链表长度取得文本，避免越过未附加终止符的输入。
  std::string json_input = ctx->inbl->to_str();
  json_spirit::mValue value;

  // 无法解析时将方法状态设为负 EINVAL，跳过脚本加载。
  if (!json_spirit::read(json_input, value)) {
    CLS_ERR("error: unparseable JSON");
    ctx->ret = -EINVAL;
    return 1;
  }

  // 只有顶层对象才允许按字段名提取请求。
  if (value.type() != json_spirit::obj_type) {
    CLS_ERR("error: input not a JSON object");
    ctx->ret = -EINVAL;
    return 1;
  }
  // 类型已经确认，后续可直接在对象映射上查找。
  json_spirit::mObject obj = value.get_obj();

  // grab the script
  // 脚本为必填字段，先区分字段缺失和类型错误。
  std::map<std::string, json_spirit::mValue>::const_iterator it = obj.find("script");
  // 迭代器指向末尾表示缺少脚本，下方日志中的 found 与此条件相反。
  if (it == obj.end()) {
    CLS_ERR("error: 'script' field found in JSON object");
    ctx->ret = -EINVAL;
    return 1;
  }

  // 脚本必须是字符串，拒绝隐式转换其他 JSON 值。
  if (it->second.type() != json_spirit::str_type) {
    CLS_ERR("error: script is not a string");
    ctx->ret = -EINVAL;
    return 1;
  }
  // 保存源码，稍后由公共执行路径加载。
  script = it->second.get_str();

  // grab the target function/handler name
  // 处理名字段必须出现，即使请求只想执行顶层代码。
  it = obj.find("handler");
  // 缺失字段会在执行脚本前返回参数错误。
  if (it == obj.end()) {
    CLS_ERR("error: no target handler found in JSON object");
    ctx->ret = -EINVAL;
    return 1;
  }

  // 只接受字符串形式的名称，空串仍符合此检查。
  if (it->second.type() != json_spirit::str_type) {
    CLS_ERR("error: target handler is not a string");
    ctx->ret = -EINVAL;
    return 1;
  }
  // 将名称留到顶层脚本完成注册后再解析。
  handler = it->second.get_str();

  // grab the input (optional)
  // 输入字段可以省略，此时沿用调用方初始化的空串和零长度。
  it = obj.find("input");
  // 仅字段存在时才尝试提取数据。
  if (it != obj.end()) {
    // 显式提供的空值或其他非字符串类型均为参数错误。
    if (it->second.type() != json_spirit::str_type) {
      CLS_ERR("error: handler input is not a string");
      ctx->ret = -EINVAL;
      return 1;
    }
    // 保存解码后的字符串，长度取实际内容而非 JSON 转义文本长度。
    input = it->second.get_str();
    // 按字节记录长度，后续复制不会在内嵌零处停止。
    *input_len = input.size();
  }

  // 这里只表示解包完成，脚本执行状态仍待确定。
  return 0;
}

/*
 * Runs the script, and calls handler.
 */
// 在外层保护调用内解包请求、执行脚本并按需调用已登记的入口。
static int clslua_eval(lua_State *L)
{
  // 从注册表取回请求，外层调用无需把上下文作为脚本参数传入。
  struct clslua_hctx *ctx = __clslua_get_hctx(L);
  // 预置通用失败状态，后续明确完成的路径再写入实际结果。
  ctx->ret = -EIO; /* assume failure */

  /*
   * Load modules, errno value constants, and other environment goodies. Must
   * be done before loading/compiling the chunk.
   */
  // 在加载脚本前准备绑定，保证顶层代码也可访问对象接口。
  clslua_setup_env(L);

  /*
   * Deserialize the input that contains the script, the name of the handler
   * to call, and the handler input.
   */
  // 依据已注册的方法选择协议，两种格式最终填充同一上下文。
  switch (ctx->in_enc) {
    case JSON_ENC:
      {
        // 省略可选输入时保持空字符串和零字节长度。
        std::string input_str;
        size_t input_str_len = 0;

        // if there is an error decoding json then ctx->ret will be set and we
        // return normally from this function.
        // 解包失败已写入方法错误，正常结束 Lua 调用以免覆盖该错误码。
        if (unpack_json_command(L, ctx, ctx->script, ctx->handler, input_str,
              &input_str_len))
          return 0;

        // 按实际字节数复制输入，使局部字符串销毁后数据仍有效。
        bufferptr bp(input_str.c_str(), input_str_len);
        // 将这段数据交给与二进制入口共用的处理参数。
        ctx->input.push_back(bp);
      }
      break;

    case BUFFERLIST_ENC:
      {
        // 临时请求结构与客户端编码时使用的类型一致。
        cls_lua_eval_op op;

        try {
          // 从整个方法负载的起始位置读取版本化请求。
          auto it = ctx->inbl->cbegin();
          // 一次解出脚本、处理名和输入链表。
          decode(op, it);
        } catch (const buffer::error &err) {
          // 解码异常后不再使用可能只填了一部分的请求。
          CLS_ERR("error: could not decode ceph encoded input");
          // 通过上下文报告参数错误，零返回值仅表示没有 Lua 结果。
          ctx->ret = -EINVAL;
          return 0;
        }

        // 交换两个字符串，将其存储转交给当前请求。
        ctx->script.swap(op.script);
        ctx->handler.swap(op.handler);
        // 保留输入数据段的引用，临时请求退出后处理函数仍能访问。
        ctx->input = op.input;
      }
      break;

    // 编码由两个固定入口传入，其他值代表内部调用约定失效。
    default:
      CLS_ERR("error: unknown encoding type");
      ctx->ret = -EFAULT;
      // 此分支直接终止，不会把上面的错误码正常返回给客户端。
      ceph_abort();
      return 0;
  }

  /*
   * Create table to hold registered (valid) handlers.
   *
   * Must be done before running the script for the first time because the
   * script will immediately try to register one or more handlers using
   * cls.register(function), which depends on this table.
   */
  // 在脚本第一次调用 register 前为本次请求建立专用登记表。
  lua_pushlightuserdata(L, &clslua_registered_handle_reg_key);
  lua_newtable(L);
  // 将空表存入注册表，使顶层代码和后续校验能按同一键访问。
  lua_settable(L, LUA_REGISTRYINDEX);

  /* load and compile chunk */
  // 加载失败时栈顶已有编译错误，直接交给外层保护调用。
  if (luaL_loadstring(L, ctx->script.c_str()))
    return lua_error(L);

  /* execute chunk */
  // 先无参执行顶层代码并丢弃返回值，此时已可注册函数或操作对象。
  lua_call(L, 0, 0);

  /* no error, but nothing left to do */
  // 空名称只省略处理函数调用，顶层执行产生的操作已经发生。
  if (!ctx->handler.size()) {
    CLS_LOG(10, "no handler name provided");
    // 顶层正常结束即可成功，不使用脚本顶层的返回值。
    ctx->ret = 0; /* success */
    return 0;
  }

  // 顶层代码执行完毕后，才按请求给出的名称解析全局对象。
  lua_getglobal(L, ctx->handler.c_str());
  // 找不到全局函数时直接记录负 EOPNOTSUPP，不触发 Lua 异常。
  if (lua_type(L, -1) != LUA_TFUNCTION) {
    CLS_ERR("error: unknown handler or not function: %s", ctx->handler.c_str());
    ctx->ret = -EOPNOTSUPP;
    return 0;
  }

  /* throw error if function is not registered */
  // 即使全局名对应函数，也须通过按函数身份执行的登记校验。
  clslua_check_registered_handler(L);

  /* setup the input/output bufferlists */
  // 第一个参数借用已解包的输入，脚本不会看到协议外层。
  clslua_pushbufferlist(L, &ctx->input);
  // 第二个参数直接借用方法输出，追加内容无需再次编码。
  clslua_pushbufferlist(L, ctx->outbl);

  /*
   * Call the target Lua object class handler. If the call is successful then
   * we will examine the return value here and store it in the context. Errors
   * that occur are handled in the top-level eval() function.
   */
  // 记录含目标函数及两个参数的栈高，用来区分无返回值和显式返回值。
  int top = lua_gettop(L);
  // 调用会消耗三个栈项，并保留处理函数的全部返回值。
  lua_call(L, 2, LUA_MULTRET);

  /* store return value in context */
  // 调用后栈高比原来少三项表示没有返回值，补零作为成功状态。
  if (!(lua_gettop(L) + 3 - top))
    lua_pushinteger(L, 0);
  // 多值时仅取最后一项，无法转为整数会触发 Lua 错误。
  ctx->ret = luaL_checkinteger(L, -1);

  // 方法状态已存入上下文，无需给外层保护调用返回栈值。
  return 0;
}

/*
 * Main handler. Proxies the Lua VM and the Lua-defined handler.
 */
// 为一次类调用建立独立解释器，并把执行结果归并为对象类方法状态。
static int eval_generic(cls_method_context_t hctx, bufferlist *in, bufferlist *out,
    InputEncoding in_enc)
{
  // 上下文先于解释器构造，关闭解释器时借用的输入仍然有效。
  struct clslua_hctx ctx;
  // 各次调用使用各自的恢复点，避免并发执行时跳到其他请求的栈帧。
  jmp_buf panic_jump;
  // 若创建解释器失败，尚无 Lua 错误对象可读，直接沿用通用错误。
  int ret = -EIO;

  /* stash context for use in Lua VM */
  // 保存句柄参数的地址，嵌套对象操作通过它复用外层 OSD 上下文。
  ctx.hctx = &hctx;
  // 原始负载和解码方式配套保存，稍后在保护调用内解包。
  ctx.inbl = in;
  ctx.in_enc = in_enc;
  // 输出由类方法调用者持有，解释器关闭时不负责释放。
  ctx.outbl = out;
  // 首次进入脚本时没有待消费的绑定错误，错误码字段暂不可读。
  ctx.error.error = false;

  /*
   * build lua vm state. It is closed on any way out of this function,
   * including an exception thrown by a cls_cxx_* call made by the script.
   */
  // 定制释放器让正常返回和 C++ 异常展开都能关闭 Lua 状态。
  auto close_state = [](lua_State *state) { lua_close(state); };
  // 每次执行创建新状态，脚本全局变量和登记表不会跨请求保留。
  std::unique_ptr<lua_State, decltype(close_state)> state{luaL_newstate()};
  // 以下 Lua 接口借用裸指针，所有权仍由局部智能指针持有。
  lua_State * const L = state.get();
  // 分配失败时不能再安装恢复点或调用任何 Lua 接口。
  if (!L) {
    CLS_ERR("error creating new Lua state");
    return ret;
  }

  /* panic handler for unhandled errors */
  // 将当前栈帧的跳转点地址存入解释器预留空间。
  cls_lua_panic_jump(L) = &panic_jump;
  // 为未被保护调用接住的错误安装独立恢复入口。
  lua_atpanic(L, &cls_lua_atpanic);

  // 初次进入返回零，发生 panic 跳回时绕过整个执行分支。
  if (setjmp(panic_jump) == 0) {

    /*
     * Stash the handler context in the register. It contains the objclass
     * method context, global error state, and the command and reply structs.
     */
    // 在允许任何脚本代码运行前先发布本次请求的上下文地址。
    lua_pushlightuserdata(L, &clslua_hctx_reg_key);
    lua_pushlightuserdata(L, &ctx);
    // 注册表只保存轻量指针，实际对象仍由当前栈帧持有。
    lua_settable(L, LUA_REGISTRYINDEX);

    /* Process the input and run the script */
    // 将整个解包和脚本执行过程作为一个受保护的 C 函数调用。
    lua_pushcfunction(L, clslua_eval);
    // 不传参数也不取栈结果，此处返回值只描述 Lua 调用是否异常。
    ret = lua_pcall(L, 0, 0, 0);

    /* Encountered an error? */
    // 非零表示控制流被 Lua 错误打断，需要区分错误来源。
    if (ret) {
      // 读取脚本内层 pcall 尚未消费的错误记录。
      struct clslua_err *err = clslua_checkerr(L);
      // 已登记上下文却无法取得错误槽，属于内部状态失效。
      if (!err) {
        CLS_ERR("error: cls_lua state machine: unexpected error");
        ceph_abort();
      }

      /* Error origin a cls_cxx_* method? */
      // 绑定层抛错时优先保留原始负错误码。
      if (err->error) {
        ret = err->ret; /* cls_cxx_* return value */

        /* Errors always abort. Fix up ret and log error */
        // 已标记失败却留下非负状态时，改报负 EFAULT 以免误判成功。
        if (ret >= 0) {
          CLS_ERR("error: unexpected handler return value");
          ret = -EFAULT;
        }

      } else
        // 未携带绑定错误码的编译、登记或运行异常统一映射为负 EIO。
        ret = -EIO; /* Generic error code */

      CLS_ERR("error: %s", lua_tostring(L, -1));

    } else {
      /*
       * No Lua error encountered while running the script, but the handler
       * may still have returned an error code (e.g. an errno value).
       */
      // 保护调用正常结束仍可能是解包失败、入口缺失或处理函数主动返回负值。
      ret = ctx.ret;
    }

  } else {
    // 只有未受保护的 panic 才从跳转点到达这里，不重新执行脚本。
    CLS_ERR("error: recovering from Lua panic");
    // 用负 EFAULT 结束本次方法调用，随后仍由智能指针关闭状态。
    ret = -EFAULT;
  }

  // 将方法状态交还 OSD，事务处理和回复组装由外层继续完成。
  return ret;
}

// 文本入口只指定 JSON 解包方式，输出仍由处理函数直接填写。
static int eval_json(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  return eval_generic(hctx, in, out, JSON_ENC);
}

// 客户端 exec 对应的二进制入口，沿用公共的执行与错误处理流程。
static int eval_bufferlist(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  return eval_generic(hctx, in, out, BUFFERLIST_ENC);
}

// 对象类加载时向 ClassHandler 注册两个可读写的 C++ 方法。
CLS_INIT(lua)
{
  CLS_LOG(0, "Loaded lua class!");

  // 类句柄供注册器定位对象类，两个方法分别接收各自的注册句柄。
  cls_handle_t h_class;
  cls_method_handle_t h_eval_json;
  cls_method_handle_t h_eval_bufferlist;

  using namespace cls::lua;
  // 以客户端方法描述使用的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);
  // 将注册器绑定到相同的类标识，方法描述同时提供读写标志。
  ClassRegistrar<ClassId> cls(h_class);

  // 将文本方法名关联到选择 JSON 解码的入口。
  cls.register_cxx_method(method::eval_json,       eval_json,       &h_eval_json);
  // 将客户端使用的方法名关联到版本化二进制解码入口。
  cls.register_cxx_method(method::eval_bufferlist, eval_bufferlist, &h_eval_bufferlist);
}
