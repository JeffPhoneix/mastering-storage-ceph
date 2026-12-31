#include <array>
#include <sstream>
#include <utility>
#include <stdexcept>
#include <type_traits>
#include <lua.hpp>
#include "common/dout.h"
#include "services/svc_zone.h"
#include "rgw_lua_utils.h"
#include "rgw_lua.h"
#include "rgw_common.h"
#include "rgw_log.h"
#include "rgw_op.h"
#include "rgw_process_env.h"
#include "rgw_zone.h"
#include "rgw_acl.h"
#include "rgw_lua_background.h"
#include "rgw_perf_counters.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::lua::request {

// closure that perform ops log action
// e.g.
//    Request.Log()
//
// 以这个字段名把显式记录操作的闭包挂到请求表。
constexpr const char* RequestLogAction{"Log"};

// 脚本主动记录本次操作时，返回日志调用的结果给脚本。
int RequestLog(lua_State* L) 
{
  // 按注册闭包时的顺序取回路由、日志接收端、请求和操作的借用指针。
  const auto rest = reinterpret_cast<RGWREST*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));
  const auto olog = reinterpret_cast<OpsLogSink*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
  const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(THIRD_UPVAL)));
  const auto op(reinterpret_cast<RGWOp*>(lua_touserdata(L, lua_upvalueindex(FOURTH_UPVAL))));

  // 有请求状态才能从中提取身份、目标和响应信息。
  if (s) {
    // 这里立即调用操作日志接口，返回值不会直接改写请求结果。
    const auto rc = rgw_log_op(rest, s, op, olog);
    lua_pushinteger(L, rc);
  } else {
    ldpp_dout(s, 1) << "Lua ERROR: missing request state, cannot use ops log"  << dendl;
    // 缺失请求上下文时给脚本一个负参数错误。
    lua_pushinteger(L, -EINVAL);
  }

  // 返回的是压入栈中的结果个数。
  return ONE_RETURNVAL;
}

int SetAttribute(lua_State* L)  {
  auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(1)));

  if (!s->trace || !s->trace->IsRecording()) {
    return 0;
  }

  const auto key = luaL_checkstring(L, 1);
  const auto value_type = lua_type(L, 2);

  switch (value_type) {
    case LUA_TSTRING:
      s->trace->SetAttribute(key, lua_tostring(L, 2));
      break;

    case LUA_TNUMBER:
      if (lua_isinteger(L, 2)) {
        s->trace->SetAttribute(key, static_cast<int64_t>(lua_tointeger(L, 2)));
        break;
      }

      s->trace->SetAttribute(key, static_cast<double>(lua_tonumber(L, 2)));
      break;

    default:
      luaL_error(L, "unsupported value type for SetAttribute");
  }
  return 0;
}

int AddEvent(lua_State* L)  {
  auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(1)));

  if (!s->trace || !s->trace->IsRecording()) {
    return 0;
  }

  if (const auto args = lua_gettop(L); args == 1) {
    const auto log = luaL_checkstring(L, 1);
    s->trace->AddEvent(log);
  } else if (args == 2) {
    const auto event_name = luaL_checkstring(L, 1);
    std::unordered_map<const char*, jspan_attribute> event_values;
    lua_pushnil(L);
    while (lua_next(L, 2) != 0) {
      if (lua_type(L, -2) != LUA_TSTRING) {
        // skip pair if key is not a string
        lua_pop(L, 1);
        continue;
      }

      const auto key = luaL_checkstring(L, -2);
      const auto value_type = lua_type(L, -1);
      switch (value_type) {
        case LUA_TSTRING:
          event_values.emplace(key, lua_tostring(L, -1));
          break;

        case LUA_TNUMBER:
          if (lua_isinteger(L, -1)) {
            event_values.emplace(key, static_cast<int64_t>(lua_tointeger(L, -1)));
          } else {
            event_values.emplace(key, static_cast<double>(lua_tonumber(L, -1)));
          }
          break;
      }
      lua_pop(L, 1);
    }
    lua_pop(L, 1);
    s->trace->AddEvent(event_name, event_values);
  }
  return 0;
}

// 直接映射当前请求的错误状态，写入只影响内存中的字段。
struct ResponseMetaTable : public EmptyMetaTable {
  // 通过闭包捕获的错误对象读取当前阶段的响应信息。
  static int IndexClosure(lua_State* L) {
    const auto err = reinterpret_cast<const rgw_err*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      // 对外的数字状态与下方网关内部返回码可分别读取。
      lua_member<&rgw_err::http_ret>("HTTPStatusCode"),
      lua_member<&rgw_err::ret>("RGWCode"),
      // 该字符串是协议错误名，附加说明另存于消息字段。
      lua_member<&rgw_err::err_code>("HTTPStatus"),
      lua_member<&rgw_err::message>("Message"),
    };

    // 按字段名忽略大小写查找，未声明的名称交给公共错误处理。
    return lua_dispatch_fields(L, *err, fields);
  }
  
  // 赋值时第三个栈元素是新值，每次只修改被指定的字段。
  static int NewIndexClosure(lua_State* L) {
    auto err = reinterpret_cast<rgw_err*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      // 修改待回包的数字状态，已发送的响应不会由此重发。
      lua_callback("HTTPStatusCode", [](lua_field_context ctx, rgw_err& err) {
        err.http_ret = luaL_checkinteger(ctx.L, 3);
        return NO_RETURNVAL;
      }),
      // 内部返回码单独写入，不触发协议错误映射。
      lua_callback("RGWCode", [](lua_field_context ctx, rgw_err& err) {
        err.ret = luaL_checkinteger(ctx.L, 3);
        return NO_RETURNVAL;
      }),
      // 设置协议错误名时不联动数字状态码。
      lua_callback("HTTPStatus", [](lua_field_context ctx, rgw_err& err) {
        err.err_code.assign(luaL_checkstring(ctx.L, 3));
        return NO_RETURNVAL;
      }),
      // 将脚本提供的说明复制到请求错误对象。
      lua_callback("Message", [](lua_field_context ctx, rgw_err& err) {
        err.message.assign(luaL_checkstring(ctx.L, 3));
        return NO_RETURNVAL;
      }),
    };

    // 仅允许上面列出的响应字段进入赋值回调。
    return lua_dispatch_fields(L, *err, fields);
  }
};

// 提供桶配额的只读视图，访问时不重新统计用量。
struct QuotaMetaTable : public EmptyMetaTable {
  // 从桶信息中借用配额配置。
  static int IndexClosure(lua_State* L) {
    const auto info = reinterpret_cast<const RGWQuotaInfo*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      // 容量上限按字节表示，对象数量上限单独给出。
      lua_member<&RGWQuotaInfo::max_size>("MaxSize"),
      lua_member<&RGWQuotaInfo::max_objects>("MaxObjects"),
      // 是否执行配额检查由启用标志表示。
      lua_member<&RGWQuotaInfo::enabled>("Enabled"),
      lua_callback("Rounded", [](lua_field_context ctx, const RGWQuotaInfo& info) {
        // 使用原始大小检查时，脚本看到的取整标志为假。
        lua_pushboolean(ctx.L, !info.check_on_raw);
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *info, fields);
  }
};

// 将放置目标与存储类别作为两个独立字段公开。
struct PlacementRuleMetaTable : public EmptyMetaTable {
  // 读取当前桶配置中的放置规则。
  static int IndexClosure(lua_State* L) {
    const auto rule = reinterpret_cast<const rgw_placement_rule*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_member<&rgw_placement_rule::name>("Name"),
      lua_member<&rgw_placement_rule::storage_class>("StorageClass"),
    };

    return lua_dispatch_fields(L, *rule, fields);
  }
};

// 用户标识由租户和用户编号组成，不能只凭编号区分跨租户身份。
struct UserMetaTable : public EmptyMetaTable {
  // 从请求用户或桶所有者借用同一种用户标识。
  static int IndexClosure(lua_State* L) {
    const auto user = reinterpret_cast<const rgw_user*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_member<&rgw_user::tenant>("Tenant"),
      lua_member<&rgw_user::id>("Id"),
    };

    return lua_dispatch_fields(L, *user, fields);
  }
};

struct TraceMetaTable : public EmptyMetaTable {
  static int IndexClosure(lua_State* L) {
    const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_mutable_member<&req_state::trace_enabled>("Enable"),
      lua_callback("SetAttribute", [](lua_field_context ctx, req_state& s) {
        lua_pushlightuserdata(ctx.L, &s);
        lua_pushcclosure(ctx.L, SetAttribute, ONE_UPVAL);
        return ONE_RETURNVAL;
      }),
      lua_callback("AddEvent", [](lua_field_context ctx, req_state& s) {
        lua_pushlightuserdata(ctx.L, &s);
        lua_pushcclosure(ctx.L, AddEvent, ONE_UPVAL);
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *s, fields);
  }

  static int NewIndexClosure(lua_State* L) {
    const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_callback("Enable", [](lua_field_context ctx, req_state& s) {
        s.trace_enabled = lua_toboolean(ctx.L, 3);
        return NO_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *s, fields);
  }
};

// 访问控制策略中的所有者同时提供显示名和可序列化的标识。
struct OwnerMetaTable : public EmptyMetaTable {
  // 从闭包获取当前策略或请求持有的所有者。
  static int IndexClosure(lua_State* L) {
    const auto owner = reinterpret_cast<const ACLOwner*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_member<&ACLOwner::display_name>("DisplayName"),
      lua_callback("User", [](lua_field_context ctx, const ACLOwner& owner) {
        // 将所有者标识转为字符串，这里的用户字段不返回用户子表。
        pushstring(ctx.L, to_string(owner.id));
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *owner, fields);
  }
};

// 桶标签以编码后的属性保存在请求中，访问时才解码。
struct BucketTagsTable : public EmptyMetaTable {
  // 按脚本提供的键读取单个标签。
  static int IndexClosure(lua_State* L) {
    const auto bl = reinterpret_cast<bufferlist*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    // 第二个参数是索引键，首个参数为被访问的表。
    const auto key = lua_checkstring_view(L, 2);

    try {
      RGWObjTags tags;
      // 每次从属性开头创建独立游标，避免上次读取改变本次起点。
      auto bl_it = bl->cbegin();
      // 解码得到标签集合后才可按名称查找。
      tags.decode(bl_it);

      const auto& tag_map = tags.get_tags();
      // 命中时只把值复制到 Lua 栈。
      if (const auto tag_it = find_string_map_entry(tag_map, key); tag_it != tag_map.end()) {
        pushstring(L, tag_it->second);
        return ONE_RETURNVAL;
      }
    // 属性损坏和标签缺失都向脚本返回空值。
    } catch (const buffer::error& err) {
      return return_nil(L);
    }

    return return_nil(L);
  }

  // 长度操作只捕获属性指针，因此从第一个闭包参数取值。
  static int LenClosure(lua_State* L) {
    const auto bl = reinterpret_cast<bufferlist*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));

    try {
      RGWObjTags tags;
      auto bl_it = bl->cbegin();
      // 统计解码后的键值对数，编码缓冲区长度不代表标签数。
      tags.decode(bl_it);
      lua_pushinteger(L, tags.get_tags().size());
      return ONE_RETURNVAL;
    // 解码失败时长度退化为零，与空标签集相同。
    } catch (const buffer::error& err) {
      lua_pushinteger(L, 0);
      return ONE_RETURNVAL;
    }
  }
};

// 桶字段随请求阶段变化，尚未装入桶时只能访问初始桶名。
struct BucketMetaTable : public EmptyMetaTable {
  // 每次索引都从请求重新取得当前桶。
  static int IndexClosure(lua_State* L) {
    const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    const auto bucket = s->bucket.get();

    const auto index = lua_checkstring_view(L, 2);

    // 桶不存在或为空时不能访问存储层的桶信息。
    if (rgw::sal::Bucket::empty(bucket)) {
      // 早期脚本仍能读取从 URL 提取的名称。
      if (boost::iequals(index, "Name")) {
        pushstring(L, s->init_state.url_bucket);
        return ONE_RETURNVAL;
      }

      // 其他字段在此阶段没有可用值。
      return return_nil(L);
    }

    static constexpr std::array fields {
      // 已解析的桶以存储层给出的租户为准。
      lua_callback("Tenant", [](lua_field_context ctx, req_state& s) {
        pushstring(ctx.L, s.bucket->get_tenant());
        return ONE_RETURNVAL;
      }),
      // 桶就绪后使用实际名称，忽略初始 URL 中的候选值。
      lua_callback("Name", [](lua_field_context ctx, req_state& s) {
        pushstring(ctx.L, s.bucket->get_name());
        return ONE_RETURNVAL;
      }),
      // 桶标记与下方的桶实例编号分别暴露。
      lua_callback("Marker", [](lua_field_context ctx, req_state& s) {
        pushstring(ctx.L, s.bucket->get_marker());
        return ONE_RETURNVAL;
      }),
      // 同名桶重建后可通过实例编号区分。
      lua_callback("Id", [](lua_field_context ctx, req_state& s) {
        pushstring(ctx.L, s.bucket->get_bucket_id());
        return ONE_RETURNVAL;
      }),
      // 取桶所属区域组标识，名称和端点另由请求提供。
      lua_callback("ZoneGroupId", [](lua_field_context ctx, req_state& s) {
        pushstring(ctx.L, s.bucket->get_info().zonegroup);
        return ONE_RETURNVAL;
      }),
      // 把桶创建时间转换为脚本时间表示。
      lua_callback("CreationTime", [](lua_field_context ctx, req_state& s) {
        pushtime(ctx.L, s.bucket->get_creation_time());
        return ONE_RETURNVAL;
      }),
      // 修改时间取自桶本身，与请求时间分开。
      lua_callback("MTime", [](lua_field_context ctx, req_state& s) {
        pushtime(ctx.L, s.bucket->get_modification_time());
        return ONE_RETURNVAL;
      }),
      lua_callback("Tags", [](lua_field_context ctx, req_state& s) {
        // 仅读取请求已加载的桶属性，缺少标签属性时返回空值。
        if (const auto it = find_string_map_entry(s.bucket_attrs, RGW_ATTR_TAGS); it != s.bucket_attrs.end()) {
          // 子表借用编码缓冲区，具体键的解码推迟到索引时。
          create_metatable<BucketTagsTable>(
            ctx.L, ctx.table_name, ctx.field_name, false, &(it->second));
          return ONE_RETURNVAL;
        }

        return return_nil(ctx.L);
      }),
      lua_callback("Quota", [](lua_field_context ctx, req_state& s) {
        // 绑定桶当前的配额配置，字段读取由配额子表完成。
        create_metatable<QuotaMetaTable>(
          ctx.L, ctx.table_name, ctx.field_name, false, &(s.bucket->get_info().quota));
        return ONE_RETURNVAL;
      }),
      lua_callback("PlacementRule", [](lua_field_context ctx, req_state& s) {
        // 借用桶信息中的放置规则，无需重新选择存储目标。
        create_metatable<PlacementRuleMetaTable>(ctx.L, ctx.table_name, ctx.field_name, false,
                                                 &(s.bucket->get_info().placement_rule));
        return ONE_RETURNVAL;
      }),
      lua_callback("User", [](lua_field_context ctx, req_state& s) {
        // 所有者为用户时才创建用户子表，账户所有者在此得到空值。
        if (const auto u = std::get_if<rgw_user>(&s.bucket->get_owner()); u) {
          create_metatable<UserMetaTable>(
            ctx.L, ctx.table_name, ctx.field_name, false, const_cast<rgw_user*>(u));
          return ONE_RETURNVAL;
        }

        return return_nil(ctx.L);
      }),
      lua_callback("Account", [](lua_field_context ctx, req_state& s) {
        // 账户所有者直接返回账户编号，用户所有者不走此分支。
        if (const auto a = std::get_if<rgw_account_id>(&s.bucket->get_owner()); a) {
          pushstring(ctx.L, *a);
          return ONE_RETURNVAL;
        }

        return return_nil(ctx.L);
      }),
    };

    return lua_dispatch_fields(L, *s, fields);
  }
  
  // 桶名改写仅作用于尚未解析为桶实例的请求。
  static int NewIndexClosure(lua_State* L) {
    const auto name = table_name_upvalue(L);
    const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    const auto bucket = s->bucket.get();

    const auto index = lua_checkstring_view(L, 2);

    // 已有有效桶时跳过全部写入逻辑。
    if (rgw::sal::Bucket::empty(bucket)) {
      if (boost::iequals(index, "Name")) {
        // 替换初始解析结果，后续解析可读取新名称，此处不执行桶重命名。
        s->init_state.url_bucket = luaL_checkstring(L, 3);
        return NO_RETURNVAL;
      }
    }

    // 对已解析桶的赋值和其他字段写入都交给字段错误处理。
    return error_unknown_field(L, std::string {index}, name);
  }
};

// 按需展示请求目标、复制源或批量删除当前项的对象信息。
struct ObjectMetaTable : public EmptyMetaTable {
  // 这些入口都借用存储抽象层的对象。
  using Type = rgw::sal::Object;

  // 只读取已绑定对象，不在索引时发起额外的对象查询。
  static int IndexClosure(lua_State* L) {
    const auto obj = reinterpret_cast<const Type*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      // 名称是对象键，版本实例另有独立字段。
      lua_callback("Name", [](lua_field_context ctx, const Type& obj) {
        push_lua_value(ctx.L, obj.get_name());
        return ONE_RETURNVAL;
      }),
      // 返回当前对象标识中携带的版本实例。
      lua_callback("Instance", [](lua_field_context ctx, const Type& obj) {
        push_lua_value(ctx.L, obj.get_instance());
        return ONE_RETURNVAL;
      }),
      // 向脚本提供存储层生成的对象标识。
      lua_callback("Id", [](lua_field_context ctx, const Type& obj) {
        push_lua_value(ctx.L, obj.get_oid());
        return ONE_RETURNVAL;
      }),
      // 读取对象当前记录的字节数。
      lua_callback("Size", [](lua_field_context ctx, const Type& obj) {
        push_lua_value(ctx.L, obj.get_size());
        return ONE_RETURNVAL;
      }),
      // 将对象修改时间压入脚本栈。
      lua_callback("MTime", [](lua_field_context ctx, const Type& obj) {
        pushtime(ctx.L, obj.get_mtime());
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *obj, fields);
  }
};

// 单条授权记录按被授权者类型提供不同的可选字段。
struct GrantMetaTable : public EmptyMetaTable {
  // 所有字段都引用授权集合中的同一项。
  static int IndexClosure(lua_State* L) {
    const auto grant = reinterpret_cast<ACLGrant*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_callback("Type", [](lua_field_context ctx, ACLGrant& grant) {
        // 先取得被授权者类别的整数表示。
        lua_pushinteger(ctx.L, grant.get_type().get_type());
        return ONE_RETURNVAL;
      }),
      lua_callback("User", [](lua_field_context ctx, ACLGrant& grant) {
        // 只有用户授权才提供用户标识，其他类别返回空值。
        if (const auto user = grant.get_user(); user) {
          pushstring(ctx.L, to_string(user->id));
          return ONE_RETURNVAL;
        }

        return return_nil(ctx.L);
      }),
      lua_callback("Permission", [](lua_field_context ctx, ACLGrant& grant) {
        // 权限以位掩码返回，一条记录可以包含多个权限位。
        lua_pushinteger(ctx.L, grant.get_permission().get_permissions());
        return ONE_RETURNVAL;
      }),
      lua_callback("GroupType", [](lua_field_context ctx, ACLGrant& grant) {
        // 只有组授权才有可读取的组类别。
        if (const auto group = grant.get_group(); group) {
          lua_pushinteger(ctx.L, group->type);
          return ONE_RETURNVAL;
        }

        return return_nil(ctx.L);
      }),
      lua_callback("Referer", [](lua_field_context ctx, ACLGrant& grant) {
        // 来源地址授权返回匹配规则，其他授权没有此值。
        if (const auto referer = grant.get_referer(); referer) {
          pushstring(ctx.L, referer->url_spec);
          return ONE_RETURNVAL;
        }

        return return_nil(ctx.L);
      }),
    };

    return lua_dispatch_fields(L, *grant, fields);
  }
};

// 将授权集合适配为可查键、遍历和取长度的脚本表。
struct GrantsMetaTable : public EmptyMetaTable {
  // 定义授权集合在脚本中的名称。
  static std::string TableName() {return "Grants";}
  // 为集合元表派生独立名称。
  static std::string Name() {return TableName() + "Meta";}

  // 直接引用访问控制列表内部的授权映射。
  using Type = ACLGrantMap;

  // 按脚本键查找一条授权记录。
  static int IndexClosure(lua_State* L) {
    const auto name = table_name_upvalue(L);
    const auto map = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    const auto index = lua_checkstring_view(L, 2);

    // 查找只取匹配位置，不合并同键授权的权限位。
    const auto it = find_string_map_entry(*map, index);

    // 键缺失时返回空值，不构造空授权项。
    if (it == map->end()) {
      return return_nil(L);
    }

    // 将找到的记录绑定到子表，后续再读取具体权限。
    create_metatable<GrantMetaTable>(L, name, index, false, &(it->second));
    return ONE_RETURNVAL;
  }
  
  // 通过公共迭代器逐项返回授权键及其记录子表。
  static int PairsClosure(lua_State* L) {
    return Pairs<Type, next<Type, GrantMetaTable>>(L);
  }
  
  // 长度操作直接取得映射指针并统计记录数。
  static int LenClosure(lua_State* L) {
    const auto map = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(FIRST_UPVAL)));

    lua_pushinteger(L, map->size());

    return ONE_RETURNVAL;
  }
};

// 将同一份访问控制策略拆成所有者和授权集合。
struct ACLMetaTable : public EmptyMetaTable {
  // 该类型复用于用户、桶和对象三个层次。
  using Type = RGWAccessControlPolicy;

  // 索引时从闭包取出对应层次的访问控制策略。
  static int IndexClosure(lua_State* L) {
    const auto acl = reinterpret_cast<Type*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_callback("Owner", [](lua_field_context ctx, Type& acl) {
        // 绑定策略所有者，保留其身份与显示名称。
        create_metatable<OwnerMetaTable>(
          ctx.L, ctx.table_name, ctx.field_name, false, &(acl.get_owner()));
        return ONE_RETURNVAL;
      }),
      lua_callback("Grants", [](lua_field_context ctx, Type& acl) {
        // 从策略内部的访问控制列表借用授权映射。
        create_metatable<GrantsMetaTable>(
          ctx.L, ctx.table_name, ctx.field_name, false, &(acl.get_acl().get_grant_map()));
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *acl, fields);
  }
};

// 沿用 IAM 语句的流输出格式生成脚本可读文本。
static std::string statement_to_string(const rgw::IAM::Statement& statement)
{
  std::stringstream ss;
  ss << statement;
  return ss.str();
}

// 为索引容器提供单条语句的压栈函数。
static void push_statement(lua_State * const L,
                           const std::string_view,
                           const std::size_t,
                           rgw::IAM::Statement& statement)
{
  // TODO: policy language could be interpreted to lua and executed as such
  // 脚本得到语句文本，读取动作不执行策略判定。
  pushstring(L, statement_to_string(statement));
}

// 语句列表使用从零开始的下标，越界返回空值。
struct StatementsMetaTable :
  IndexedContainerMetaTable<std::vector<rgw::IAM::Statement>, void, push_statement> {
};

// 策略视图分别提供原文、可选标识和解析后的语句集合。
struct PolicyMetaTable : public EmptyMetaTable {
  // 读取请求持有的策略对象，写入沿用基类的只读限制。
  static int IndexClosure(lua_State* L) {
    const auto policy = reinterpret_cast<rgw::IAM::Policy*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      // 原文与下方逐条格式化的语句来自不同字段。
      lua_mutable_member<&rgw::IAM::Policy::text>("Text"),
      lua_callback("Id", [](lua_field_context ctx, rgw::IAM::Policy& policy) {
        // TODO create pushstring for std::unique_ptr
        // 策略可不带标识，此时不能解引用标识指针。
        if (!policy.id) {
          return return_nil(ctx.L);
        }

        pushstring(ctx.L, policy.id.get());
        return ONE_RETURNVAL;
      }),
      lua_callback("Statements", [](lua_field_context ctx, rgw::IAM::Policy& policy) {
        // 绑定已经解析好的语句向量，按索引再转成文字。
        create_metatable<StatementsMetaTable>(
          ctx.L, ctx.table_name, ctx.field_name, false, &(policy.statements));
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *policy, fields);
  }
};

// 身份策略按从零开始的下标访问，每一项返回独立的策略视图。
struct PoliciesMetaTable :
  IndexedContainerMetaTable<std::vector<rgw::IAM::Policy>, PolicyMetaTable> {
};

// 暴露入站请求已经解析的 HTTP 信息，读写分别使用独立的字段表。
struct HTTPMetaTable : public EmptyMetaTable {
  // 从参数访问器推导映射类型，去掉返回值的引用和常量限定。
  using http_args_map = std::remove_cvref_t<
    decltype(std::declval<RGWHTTPArgs&>().get_params())>;

  // 字段读取使用请求中的现有解析结果。
  static int IndexClosure(lua_State* L) {
    const auto info = reinterpret_cast<req_info*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_callback("Parameters", [](lua_field_context ctx, req_info& info) {
        // 普通查询参数通过只读映射访问。
        create_metatable<StringMapMetaTable<http_args_map>>(
          ctx.L, ctx.table_name, ctx.field_name, false, &(info.args.get_params()));
        return ONE_RETURNVAL;
      }),
      lua_callback("Resources", [](lua_field_context ctx, req_info& info) {
        // TODO: add non-const api to get resources
        // 子资源单独取自解析器，移除常量限定后仍沿用只读元表。
        create_metatable<StringMapMetaTable<http_args_map>>(
          ctx.L, ctx.table_name, ctx.field_name, false,
          const_cast<http_args_map *>(&(info.args.get_sub_resources())));
        return ONE_RETURNVAL;
      }),
      lua_callback("Metadata", [](lua_field_context ctx, req_info& info) {
        // 元数据允许新增、覆盖和用空值删除，写入直接作用于请求映射。
        create_metatable<StringMapMetaTable<meta_map_t, StringMapWriteableNewIndex<meta_map_t>>>(
          ctx.L, ctx.table_name, ctx.field_name, false, &(info.x_meta_map));
        return ONE_RETURNVAL;
      }),
      // 主机和方法取自请求信息，不会因读取而重新路由。
      lua_mutable_member<&req_info::host>("Host"),
      lua_mutable_member<&req_info::method>("Method"),
      // 保留 URI 和查询串的文本形式，解析后的参数在上方另取。
      lua_mutable_member<&req_info::request_uri>("URI"),
      lua_mutable_member<&req_info::request_params>("QueryString"),
      // 域名和存储类别也能读取，直接赋值范围由下方决定。
      lua_mutable_member<&req_info::domain>("Domain"),
      lua_mutable_member<&req_info::storage_class>("StorageClass"),
    };

    return lua_dispatch_fields(L, *info, fields);
  }

  // 对 HTTP 表本身的赋值只接受存储类别。
  static int NewIndexClosure(lua_State* L) {
    auto info = reinterpret_cast<req_info*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_callback("StorageClass", [](lua_field_context ctx, req_info& info) {
        // 将第三个参数复制到请求信息，供后续读取存储类别的代码使用。
        info.storage_class = luaL_checkstring(ctx.L, 3);
        return NO_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *info, fields);
  }
};

// 复制操作的源位置独立于请求的目标桶和对象。
struct CopyFromMetaTable : public EmptyMetaTable {
  // 从同一请求提取源端租户、桶和对象。
  static int IndexClosure(lua_State* L) {
    const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      // 源租户名和源桶名来自复制参数的解析结果。
      lua_mutable_member<&req_state::src_tenant_name>("Tenant"),
      lua_mutable_member<&req_state::src_bucket_name>("Bucket"),
      lua_callback("Object", [](lua_field_context ctx, req_state& s) {
        // 复用对象视图展示源端对象，智能指针为空时返回空值。
        create_metatable<ObjectMetaTable>(ctx.L, ctx.table_name, ctx.field_name, false, s.src_object);
        return ONE_RETURNVAL;
      }),
    };

    return lua_dispatch_fields(L, *s, fields);
  }
};

// 展示请求记录的区域组名称和访问端点。
struct ZoneGroupMetaTable : public EmptyMetaTable {
  // 区域组信息直接来自请求，无需再读取桶配置。
  static int IndexClosure(lua_State* L) {
    const auto s = reinterpret_cast<const req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));

    static constexpr std::array fields {
      lua_member<&req_state::zonegroup_name>("Name"),
      lua_member<&req_state::zonegroup_endpoint>("Endpoint"),
    };

    return lua_dispatch_fields(L, *s, fields);
  }
};

// 在一次字段分派期间组合请求、操作名和可选的逐项删除目标。
struct request_lua_context {
  // 引用本次请求，使子表能看到当前阶段已填充的状态。
  req_state& s;
  // 借用操作名，没有操作时由执行入口提供占位名称。
  const char *op_name;
  // 仅逐对象执行的删除脚本需要覆盖请求的默认对象。
  rgw::sal::Object *multi_delete_obj;
};

// 顶层请求表按索引创建子视图，字段可用性取决于执行钩子的阶段。
struct RequestMetaTable : public EmptyMetaTable {
  // 第一个闭包参数留给表名，其余参数顺序与创建入口一致。
  static int IndexClosure(lua_State* L) {
    const auto s = reinterpret_cast<req_state*>(lua_touserdata(L, lua_upvalueindex(SECOND_UPVAL)));
    const auto op_name = reinterpret_cast<const char*>(lua_touserdata(L, lua_upvalueindex(THIRD_UPVAL)));
    const auto multi_delete_obj = reinterpret_cast<rgw::sal::Object*>(
      lua_touserdata(L, lua_upvalueindex(FOURTH_UPVAL)));
    // 临时上下文只用于本次分派，子表持有的是原请求中的数据。
    request_lua_context ctx {*s, op_name, multi_delete_obj};

    static constexpr std::array fields {
      // 返回选定操作的名称，同一 HTTP 方法可以对应不同操作。
      lua_callback("RGWOp", [](lua_field_context field, request_lua_context& ctx) {
        pushstring(field.L, ctx.op_name);
        return ONE_RETURNVAL;
      }),
      // 此处提供解码后的路径，原始请求信息可从 HTTP 子表读取。
      lua_callback("DecodedURI", [](lua_field_context field, request_lua_context& ctx) {
        pushstring(field.L, ctx.s.decoded_uri);
        return ONE_RETURNVAL;
      }),
      // 内容长度按字节取自请求状态，不统计脚本实际读取的数据。
      lua_callback("ContentLength", [](lua_field_context field, request_lua_context& ctx) {
        lua_pushinteger(field.L, ctx.s.content_length);
        return ONE_RETURNVAL;
      }),
      lua_callback("GenericAttributes", [](lua_field_context field, request_lua_context& ctx) {
        // 通用属性映射只供读取，与可写的 HTTP 元数据分开。
        create_metatable<StringMapMetaTable<>>(
          field.L, field.table_name, field.field_name, false, &(ctx.s.generic_attrs));
        return ONE_RETURNVAL;
      }),
      lua_callback("Response", [](lua_field_context field, request_lua_context& ctx) {
        // 响应表直接引用请求错误结构，脚本写入与后续错误处理共享状态。
        create_metatable<ResponseMetaTable>(field.L, field.table_name, field.field_name, false, &(ctx.s.err));
        return ONE_RETURNVAL;
      }),
      lua_callback("SwiftAccountName", [](lua_field_context field, request_lua_context& ctx) {
        // 仅 Swift 方言提供账户名，其他请求得到空值。
        if ("swift" == ctx.s.dialect) {
          pushstring(field.L, ctx.s.account_name);
          return ONE_RETURNVAL;
        }

        return return_nil(field.L);
      }),
      lua_callback("Bucket", [](lua_field_context field, request_lua_context& ctx) {
        // 传递整个请求，使桶视图能在实例缺失时回退到初始名称。
        create_metatable<BucketMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s);
        return ONE_RETURNVAL;
      }),
      lua_callback("Object", [](lua_field_context field, request_lua_context& ctx) {
        // 批量删除优先展示正在处理的单项，普通请求使用自身目标。
        create_metatable<ObjectMetaTable>(
          field.L, field.table_name, field.field_name, false,
          ctx.multi_delete_obj ? ctx.multi_delete_obj : ctx.s.object.get());
        return ONE_RETURNVAL;
      }),
      lua_callback("CopyFrom", [](lua_field_context field, request_lua_context& ctx) {
        // 仅复制对象操作公开源端信息，其他操作返回空值。
        if (RGW_OP_COPY_OBJ == ctx.s.op_type) {
          create_metatable<CopyFromMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s);
          return ONE_RETURNVAL;
        }

        return return_nil(field.L);
      }),
      lua_callback("ObjectOwner", [](lua_field_context field, request_lua_context& ctx) {
        // 此字段取请求记录的所有者，各级策略另有自己的所有者。
        create_metatable<OwnerMetaTable>(field.L, field.table_name, field.field_name, false, &(ctx.s.owner));
        return ONE_RETURNVAL;
      }),
      lua_callback("ZoneGroup", [](lua_field_context field, request_lua_context& ctx) {
        // 从请求取得区域组信息，避免依赖桶是否已经加载。
        create_metatable<ZoneGroupMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s);
        return ONE_RETURNVAL;
      }),
      lua_callback("UserACL", [](lua_field_context field, request_lua_context& ctx) {
        // 绑定用户层的访问控制策略。
        create_metatable<ACLMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s.user_acl);
        return ONE_RETURNVAL;
      }),
      lua_callback("BucketACL", [](lua_field_context field, request_lua_context& ctx) {
        // 桶策略与对象策略分开暴露，读取它们不会触发授权检查。
        create_metatable<ACLMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s.bucket_acl);
        return ONE_RETURNVAL;
      }),
      lua_callback("ObjectACL", [](lua_field_context field, request_lua_context& ctx) {
        // 读取当前请求已有的对象访问控制列表。
        create_metatable<ACLMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s.object_acl);
        return ONE_RETURNVAL;
      }),
      lua_callback("Environment", [](lua_field_context field, request_lua_context& ctx) {
        // 这里展示 IAM 条件求值使用的环境键值。
        create_metatable<StringMapMetaTable<rgw::IAM::Environment>>(
          field.L, field.table_name, field.field_name, false, &(ctx.s.env));
        return ONE_RETURNVAL;
      }),
      lua_callback("Policy", [](lua_field_context field, request_lua_context& ctx) {
        // TODO: create a wrapper to std::optional
        // 请求尚无资源策略时返回空值，不能解引用可选对象。
        if (!ctx.s.iam_policy) {
          return return_nil(field.L);
        }

        // 视图直接引用已解析的资源策略。
        create_metatable<PolicyMetaTable>(
          field.L, field.table_name, field.field_name, false, ctx.s.iam_policy.get_ptr());
        return ONE_RETURNVAL;
      }),
      lua_callback("UserPolicies", [](lua_field_context field, request_lua_context& ctx) {
        // 身份关联的策略可以有多条，因此返回列表视图。
        create_metatable<PoliciesMetaTable>(
          field.L, field.table_name, field.field_name, false, &(ctx.s.iam_identity_policies));
        return ONE_RETURNVAL;
      }),
      lua_callback("RGWId", [](lua_field_context field, request_lua_context& ctx) {
        // 网关主机标识与请求编号、事务编号分别提供。
        pushstring(field.L, ctx.s.host_id);
        return ONE_RETURNVAL;
      }),
      lua_callback("HTTP", [](lua_field_context field, request_lua_context& ctx) {
        // HTTP 子表引用原请求信息，允许的写入会保留在同一请求中。
        create_metatable<HTTPMetaTable>(field.L, field.table_name, field.field_name, false, &(ctx.s.info));
        return ONE_RETURNVAL;
      }),
      lua_callback("Time", [](lua_field_context field, request_lua_context& ctx) {
        // 返回请求记录的时间，访问字段时不重新取当前时间。
        pushtime(field.L, ctx.s.time);
        return ONE_RETURNVAL;
      }),
      lua_callback("Dialect", [](lua_field_context field, request_lua_context& ctx) {
        // 协议方言来自实际选定的处理路径。
        pushstring(field.L, ctx.s.dialect);
        return ONE_RETURNVAL;
      }),
      lua_callback("Id", [](lua_field_context field, request_lua_context& ctx) {
        // 返回这次请求的标识以便关联操作记录。
        pushstring(field.L, ctx.s.req_id);
        return ONE_RETURNVAL;
      }),
      lua_callback("TransactionId", [](lua_field_context field, request_lua_context& ctx) {
        // 事务标识与请求标识分别取值。
        pushstring(field.L, ctx.s.trans_id);
        return ONE_RETURNVAL;
      }),
      lua_callback("Tags", [](lua_field_context field, request_lua_context& ctx) {
        // 此处取请求标签集合，桶标签另从编码属性中解析。
        create_metatable<StringMapMetaTable<RGWObjTags::tag_map_t>>(
          field.L, field.table_name, field.field_name, false, &(ctx.s.tagset.get_tags()));
        return ONE_RETURNVAL;
      }),
      lua_callback("User", [](lua_field_context field, request_lua_context& ctx) {
        // 尚未设置用户时直接返回空值。
        if (!ctx.s.user) {
          return return_nil(field.L);
        }

        // 只公开用户标识的租户和编号，不把整个用户对象交给脚本。
        create_metatable<UserMetaTable>(
          field.L, field.table_name, field.field_name, false, const_cast<rgw_user*>(&(ctx.s.user->get_id())));
        return ONE_RETURNVAL;
      }),
      lua_callback("Trace", [](lua_field_context field, request_lua_context& ctx) {
        create_metatable<TraceMetaTable>(field.L, field.table_name, field.field_name, false, &ctx.s);
        return ONE_RETURNVAL;
      }),
    };

    // 在已声明的顶层字段中按名称分派，未知名称触发字段错误。
    return lua_dispatch_fields(L, ctx, fields);
  }
};

// 为本次解释器建立全局请求表并将其取回栈顶。
void create_top_metatable(lua_State* L, req_state* s, const char* op_name,
                          const rgw::sal::Object* multi_delete_obj) {
  static const char* request_table_name = "Request";
  // 按固定顺序绑定借用指针，脚本执行期间这些对象必须仍然有效。
  create_metatable<RequestMetaTable>(L, "", request_table_name, true, s,
    const_cast<char*>(op_name), const_cast<rgw::sal::Object*>(multi_delete_obj));
  // 取回全局表，后续原始写入以它为目标。
  const auto type = lua_getglobal(L, request_table_name);
  // 建表失败属于入口约定被破坏，不能继续挂接闭包。
  ceph_assert(type == LUA_TTABLE);
}

// 独立返回解释器状态和脚本整数结果，是否终止请求由调用阶段决定。
int execute(
    RGWREST* rest,
    OpsLogSink* olog,
    req_state* s, 
    RGWOp* op,
    const rgw::lua::LuaCodeType& code,
    int& script_return_code,
    const rgw::sal::Object* multi_delete_obj)
{
  // 每次调用单独管理解释器，内存上限以字节计，运行期限以毫秒计。
  lua_state_guard lguard(s->cct->_conf->rgw_lua_max_memory_per_state,
                         s->cct->_conf->rgw_lua_max_runtime_per_state, s);
  auto L = lguard.get();
  // 状态创建失败时直接返回内存错误，脚本输出参数保持原值。
  if (!L) {
    ldpp_dout(s, 1) << "Failed to create state for Lua request context" << dendl;
    return -ENOMEM;
  }
  // 允许没有具体操作的上下文，仍为脚本提供可读取的名称。
  const char* op_name = op ? op->name() : "Unknown";

  int rc = 0;
  try {
    // 先开放允许的标准库，再配置脚本包的搜索路径。
    open_standard_libs(L);
    // 从请求环境的脚本管理器取得模块安装位置。
    set_package_path(L, s->penv.lua.manager->luarocks_path());

    create_debug_action(L, s->cct);  
  
    // 在运行代码前将本次请求及可选删除目标绑定到解释器。
    create_top_metatable(L, s, const_cast<char*>(op_name), multi_delete_obj);

    //Make special error code available to lua scripts
    // 普通请求的前置和授权后钩子识别这个负值，后置钩子忽略返回码。
    lua_pushinteger(L, -EPERM);
    lua_setglobal(L, "RGW_ABORT_REQUEST");
    // add the ops log action
    // 先压入字段名，再依次捕获日志调用需要的四个指针。
    pushstring(L, RequestLogAction);
    lua_pushlightuserdata(L, rest);
    lua_pushlightuserdata(L, olog);
    lua_pushlightuserdata(L, s);
    lua_pushlightuserdata(L, op);
    // 闭包消费四个参数，栈顶留下待写入表的键和值。
    lua_pushcclosure(L, RequestLog, FOUR_UPVALS);
    // 绕过请求表的常规写入限制，直接安装日志方法。
    lua_rawset(L, -3);
  
    // 仅在后台脚本服务存在时开放其共享表。
    if (s->penv.lua.background) {
      s->penv.lua.background->create_background_metatable(L);
    }
    // 分派源码或字节码执行，返回值表示加载和执行是否成功。
    rc = rgw::lua::lua_execute(L, s, code);

    // 执行失败时不能把栈上残留内容解释为脚本结果。
    if (!rc) {
      // 只读取栈顶整数，当前字节码路径调用时要求零个返回值。
      if (lua_isinteger(L, -1)) {
        // 脚本明确返回拒绝码也可以是一次成功的解释器执行。
        script_return_code = static_cast<int>(lua_tointeger(L, -1));
        ldpp_dout(s, 20) << "Lua script executed successfully and returned code: " << script_return_code << dendl;
      // 没有整数结果时保留调用者预设的输出值。
      } else {
        ldpp_dout(s, 20) << "Lua script executed, but did not return an integer. Ignoring return code." << dendl;
      }
    }
  // 将初始化或执行阶段抛出的运行时异常转换成执行失败。
  } catch (const std::runtime_error& e) {
    ldpp_dout(s, 1) << "Lua ERROR: " << e.what() << dendl;
    rc = -1;
  }
  if (perfcounter) {
    perfcounter->inc((rc == -1 ? l_rgw_lua_script_fail : l_rgw_lua_script_ok), 1);
  }

  // 返回执行状态，局部守卫随作用域退出释放解释器。
  return rc;
}

// 供只关注脚本能否执行的调用使用。
int execute(
    RGWREST* rest,
    OpsLogSink* olog,
    req_state* s, 
    RGWOp* op,
    const rgw::lua::LuaCodeType& code,
    const rgw::sal::Object* multi_delete_obj)
{
  // 临时变量接收并丢弃脚本整数结果，调用方只看到执行状态。
  int dummy_script_return_code = 0;
  return execute(
    rest, olog, s, op, code, dummy_script_return_code, multi_delete_obj);
}

} // namespace rgw::lua::request
