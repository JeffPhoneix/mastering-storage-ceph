// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#pragma once

#include <optional>
#include <string>
#include <vector>

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/common_fwd.h"

namespace ceph {
  class Formatter;
}

namespace rgw::keystone {

// Import ceph encode/decode templates for visibility
using ceph::encode;
using ceph::decode;

// Forward declaration
class TokenEnvelope;

/**
 * Keystone authentication scope information.
 *
 * This structure captures the OpenStack Keystone authentication context
 * including project, user, and roles. It's used throughout the
 * authentication and logging pipeline.
 *
 * The structure supports:
 * - Binary encoding/decoding for RADOS backend (ops log storage)
 * - JSON formatting for file/socket backend (ops log output)
 * - Granular control via configuration flags (include_user, include_roles)
 */
// 保存供操作日志使用的身份快照，不参与请求权限判定。
struct ScopeInfo {
  /**
   * Keystone domain information.
   * Domains provide namespace isolation in Keystone.
   */
  // 项目和用户分别保存自己的域，不能相互代填。
  struct domain_t {
    // 域记录独立使用版本一封装。
    static constexpr uint8_t kEncV = 1;
    // 关联同一命名空间的稳定标识。
    std::string id;
    // 禁止记录名称时保持空串。
    std::string name;

    // 将域标识和名称依次写入带版本的记录。
    void encode(bufferlist &bl) const {
      ENCODE_START(kEncV, kEncV, bl);
      encode(id, bl);
      encode(name, bl);
      ENCODE_FINISH(bl);
    }
    // 从外层游标恢复域并前进到该记录末尾。
    void decode(bufferlist::const_iterator &p) {
      DECODE_START(kEncV, p);
      decode(id, p);
      decode(name, p);
      DECODE_FINISH(p);
    }
  };

  /**
   * Keystone project (tenant) information.
   * Projects are the primary authorization scope in Keystone.
   */
  // 即使不记录登录用户，项目仍是日志的基本范围。
  struct project_t {
    // 项目记录的编码版本独立于内嵌域。
    static constexpr uint8_t kEncV = 1;
    // 关联授权项目的编号。
    std::string id;
    // 仅在允许记录名称时填入项目名。
    std::string name;
    // 所属域随项目一起保存。
    domain_t domain;

    // 按项目编号、名称、所属域的顺序编码。
    void encode(bufferlist &bl) const {
      ENCODE_START(kEncV, kEncV, bl);
      encode(id, bl);
      encode(name, bl);
      // 复用域的版本封装，保持嵌套记录边界。
      domain.encode(bl);
      ENCODE_FINISH(bl);
    }
    // 按写入顺序恢复项目及其命名空间。
    void decode(bufferlist::const_iterator &p) {
      DECODE_START(kEncV, p);
      decode(id, p);
      decode(name, p);
      // 项目名称之后的游标指向嵌套域记录。
      domain.decode(p);
      DECODE_FINISH(p);
    }
  };

  /**
   * Keystone user information.
   * Optional based on rgw_keystone_scope_include_user configuration.
   */
  // 整个用户对象可缺省，缺省时不记录用户编号。
  struct user_t {
    // 用户记录从版本一开始独立编码。
    static constexpr uint8_t kEncV = 1;
    // 标识实际发起认证的用户。
    std::string id;
    // 记录令牌中的用户名。
    std::string name;
    // 单独保留用户所属域以区分跨域身份。
    domain_t domain;

    // 用户存在时把标识、名称与用户域写为一组。
    void encode(bufferlist &bl) const {
      ENCODE_START(kEncV, kEncV, bl);
      encode(id, bl);
      encode(name, bl);
      // 让用户域沿用域记录的编码格式。
      domain.encode(bl);
      ENCODE_FINISH(bl);
    }
    // 从可选项的有效载荷中解出用户。
    void decode(bufferlist::const_iterator &p) {
      DECODE_START(kEncV, p);
      decode(id, p);
      decode(name, p);
      // 用户域紧随名称，解码后继续读取外层字段。
      domain.decode(p);
      DECODE_FINISH(p);
    }
  };

  /**
   * Keystone application credential information.
   * Only present when authentication used application credentials.
   */
  // 记录应用凭据的可审计属性，不包含密码。
  struct app_cred_t {
    // 凭据子记录也有独立版本头。
    static constexpr uint8_t kEncV = 1;
    // 即使关闭名称记录仍保留凭据编号。
    std::string id;
    // 只有允许记录用户信息时才复制凭据名。
    std::string name;
    // 保留签发方的限制标志，构造快照时显式赋值。
    bool restricted;

    // 将凭据标识、可选填充的名称和限制状态写入日志。
    void encode(bufferlist &bl) const {
      ENCODE_START(kEncV, kEncV, bl);
      encode(id, bl);
      encode(name, bl);
      // 限制状态占据固定字段位置，不随名称开关省略。
      encode(restricted, bl);
      ENCODE_FINISH(bl);
    }
    // 从凭据子记录恢复签发时的限制状态。
    void decode(bufferlist::const_iterator &p) {
      DECODE_START(kEncV, p);
      decode(id, p);
      decode(name, p);
      // 读回布尔值后才结束这一层解码。
      decode(restricted, p);
      DECODE_FINISH(p);
    }
  };

  // Fields
  // 开启范围记录后必有项目对象。
  project_t project;                        // Always present
  // 未开启用户记录时整个可选值为空。
  std::optional<user_t> user;               // Optional (controlled by include_user config)
  // 按令牌顺序保存角色名，空列表在文本输出中省略。
  std::vector<std::string> roles;           // May be empty (controlled by include_roles config)
  // 即使没有用户对象也可能带有应用凭据。
  std::optional<app_cred_t> app_cred;       // Optional (present only for app cred auth)

  // Serialization for RADOS backend
  // 外层版本约束四个字段的读取顺序。
  static constexpr uint8_t kEncV = 1;
  // 追加到操作日志条目的二进制缓冲区。
  void encode(bufferlist &bl) const;
  // 消费一条范围记录并推进日志游标。
  void decode(bufferlist::const_iterator &p);

  // JSON formatting for file/socket backend
  // 按已保存的快照输出，避免重新读取当前开关。
  void dump(ceph::Formatter *f) const;
};

// Free function wrappers at namespace level for std::optional encoding support
// 允许通用编码模板按域类型找到成员编码器。
inline void encode(const ScopeInfo::domain_t& v, bufferlist& bl) { v.encode(bl); }
// 将通用解码调用转交给域记录。
inline void decode(ScopeInfo::domain_t& v, bufferlist::const_iterator& p) { v.decode(p); }
// 让外层记录按类型写入嵌套项目。
inline void encode(const ScopeInfo::project_t& v, bufferlist& bl) { v.encode(bl); }
// 按项目自己的版本边界推进外层游标。
inline void decode(ScopeInfo::project_t& v, bufferlist::const_iterator& p) { v.decode(p); }
// 为有值的可选用户编码实际内容。
inline void encode(const ScopeInfo::user_t& v, bufferlist& bl) { v.encode(bl); }
// 在可选用户存在时恢复其内层字段。
inline void decode(ScopeInfo::user_t& v, bufferlist::const_iterator& p) { v.decode(p); }
// 供可选凭据编码器写出凭据载荷。
inline void encode(const ScopeInfo::app_cred_t& v, bufferlist& bl) { v.encode(bl); }
// 供可选凭据解码器读取凭据载荷。
inline void decode(ScopeInfo::app_cred_t& v, bufferlist::const_iterator& p) { v.decode(p); }
// 让日志条目的可选范围字段复用成员编码。
inline void encode(const ScopeInfo& v, bufferlist& bl) { v.encode(bl); }
// 从日志条目中读回存在的范围对象。
inline void decode(ScopeInfo& v, bufferlist::const_iterator& p) { v.decode(p); }

// ScopeInfo encode/decode implementations (defined after free functions for visibility)
// 按固定顺序写入四个字段，空可选项也保留存在标记。
inline void ScopeInfo::encode(bufferlist &bl) const {
  ENCODE_START(kEncV, kEncV, bl);
  // 首项始终是项目，读取时无需额外判断。
  encode(project, bl);
  // 用户是否存在与角色列表是否为空相互独立。
  encode(user, bl);
  encode(roles, bl);
  // 最后写凭据，使其不依赖用户项的取值。
  encode(app_cred, bl);
  ENCODE_FINISH(bl);
}

// 按磁盘记录恢复快照，不根据当前日志配置跳过字段。
inline void ScopeInfo::decode(bufferlist::const_iterator &p) {
  DECODE_START(kEncV, p);
  // 从必有的项目开始，按编码顺序读取可选用户和角色列表。
  decode(project, p);
  decode(user, p);
  decode(roles, p);
  // 消费末尾的可选凭据后结束外层记录。
  decode(app_cred, p);
  DECODE_FINISH(p);
}

/**
 * Build ScopeInfo from Keystone token and configuration.
 *
 * This helper function eliminates code duplication between TokenEngine
 * and EC2Engine by centralizing the scope building logic.
 *
 * @param cct CephContext for configuration access
 * @param token TokenEnvelope containing Keystone authentication data
 * @return ScopeInfo if scope logging enabled, nullopt otherwise
 */
// 由令牌认证和 EC2 认证共享，关闭记录时返回空值。
std::optional<ScopeInfo> build_scope_info(
    CephContext* cct,
    const TokenEnvelope& token);

} // namespace rgw::keystone
