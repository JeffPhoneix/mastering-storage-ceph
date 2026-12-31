#pragma once

#include <string>
#include "include/common_fwd.h"
#include "rgw_sal_fwd.h"

struct lua_State;
class req_state;
class RGWREST;
class OpsLogSink;
class RGWOp;

namespace rgw::lua::request {

// create the request metatable
// 将请求状态和操作名绑定到全局请求表，批量删除时可另指定当前对象。
void create_top_metatable(lua_State* L, req_state* s, const char* op_name, const rgw::sal::Object* multi_delete_obj = nullptr);

// execute a lua script in the Request context
// 只返回解释器执行结果，调用方通过此重载不会取得脚本的拒绝码。
int execute(
    RGWREST* rest,
    OpsLogSink* olog,
    req_state *s, 
    RGWOp* op,
    const rgw::lua::LuaCodeType& code,
    const rgw::sal::Object* multi_delete_obj = nullptr);

// 仅在成功且栈顶为整数时写回脚本结果，调用前应初始化输出参数。
int execute(
    RGWREST* rest,
    OpsLogSink* olog,
    req_state *s, 
    RGWOp* op,
    const rgw::lua::LuaCodeType& code,
    int& script_return_code,
    const rgw::sal::Object* multi_delete_obj = nullptr);
} // namespace rgw::lua::request
