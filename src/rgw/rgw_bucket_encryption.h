// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once
#include <algorithm>
#include <utility>
#include <include/types.h>
#include "include/encoding.h"

class XMLObj;
namespace ceph { class Formatter; }

// 描述新写入对象可继承的默认加密参数，本身不执行正文加密。
class ApplyServerSideEncryptionByDefault
{
  // 保存 KMS 密钥标识，空串表示配置未指定标识。
  std::string kmsMasterKeyID;
  // 算法名为空时没有可供请求继承的默认算法。
  std::string sseAlgorithm;

public:
  // 默认构造允许外层规则仅包含禁用列表。
  ApplyServerSideEncryptionByDefault() {};
  // 直接构造保存调用方的参数，不经过 XML 枚举校验。
  ApplyServerSideEncryptionByDefault(const std::string &algorithm,
     const std::string &key_id)
   : kmsMasterKeyID(key_id), sseAlgorithm(algorithm) {};

  // 借用配置中的密钥标识，供 S3 请求合并加密参数。
  const std::string& kms_master_key_id() const {
    return kmsMasterKeyID;
  }

  // 返回桶默认算法，显式请求算法可在请求层覆盖它。
  const std::string& sse_algorithm() const {
    return sseAlgorithm;
  }

  // 二进制格式先写密钥标识再写算法，与 XML 输出顺序不同。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(kmsMasterKeyID, bl);
    encode(sseAlgorithm, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本一的固定顺序恢复两个字符串。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(kmsMasterKeyID, bl);
    decode(sseAlgorithm, bl);
    DECODE_FINISH(bl);
  }

  // 解析默认参数块时要求算法存在且受支持。
  void decode_xml(XMLObj *obj);
  // 向默认参数块写入算法和可选密钥标识。
  void dump_xml(Formatter *f) const;
};
WRITE_CLASS_ENCODER(ApplyServerSideEncryptionByDefault)

// 单条规则同时携带写入默认值和客户端加密方式限制。
class ServerSideEncryptionConfiguration
{
protected:
  // 缺少默认参数块时内部两个字符串均可为空。
  ApplyServerSideEncryptionByDefault applyServerSideEncryptionByDefault;
  // 记录请求配置的桶密钥开关，不代表已生成密钥。
  bool bucketKeyEnabled;
  // 保留规则给出的禁用类型列表，供写请求检查。
  std::vector<std::string> blockedEncryptionTypes;

public:
  // 空规则不启用桶密钥。
  ServerSideEncryptionConfiguration(): bucketKeyEnabled(false) {};
  // 用算法构造默认加密规则，密钥标识及开关均可省略。
  ServerSideEncryptionConfiguration(const std::string &algorithm,
    const std::string &keyid="", bool enabled = false)
      : applyServerSideEncryptionByDefault(algorithm, keyid),
        bucketKeyEnabled(enabled) {}
  // 接管禁用列表时保持默认算法为空。
  explicit ServerSideEncryptionConfiguration(
      std::vector<std::string> blocked_encryption_types)
      : bucketKeyEnabled(false),
        blockedEncryptionTypes(std::move(blocked_encryption_types)) {}

  // 转交本条规则中默认参数的密钥标识。
  const std::string& kms_master_key_id() const {
    return applyServerSideEncryptionByDefault.kms_master_key_id();
  }

  // 调用方用空串识别没有默认算法的规则。
  const std::string& sse_algorithm() const {
    return applyServerSideEncryptionByDefault.sse_algorithm();
  }

  // 读取规则声明的桶密钥开关。
  bool bucket_key_enabled() const {
    return bucketKeyEnabled;
  }

  // 按保存顺序提供全部禁用类型，引用随规则失效。
  const std::vector<std::string>& blocked_encryption_types() const {
    return blockedEncryptionTypes;
  }

  // 只要任一项精确等于 SSE-C 就阻止使用客户提供的密钥。
  bool sse_c_blocked() const {
    return std::find(blockedEncryptionTypes.begin(),
                     blockedEncryptionTypes.end(),
                     "SSE-C") != blockedEncryptionTypes.end();
  }

  // 版本二在旧有默认参数和开关之后追加禁用列表。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 1, bl);
    encode(applyServerSideEncryptionByDefault, bl);
    encode(bucketKeyEnabled, bl);
    encode(blockedEncryptionTypes, bl);
    ENCODE_FINISH(bl);
  }

  // 先恢复两个版本共有的参数，再按版本读取扩展部分。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(2, bl);
    decode(applyServerSideEncryptionByDefault, bl);
    decode(bucketKeyEnabled, bl);
    // 版本一不含此字段，解到新规则时列表保持为空。
    if (struct_v >= 2) {
      decode(blockedEncryptionTypes, bl);
    }
    DECODE_FINISH(bl);
  }

  // 检查规则层级和每个禁用类型的取值。
  void decode_xml(XMLObj *obj);
  // 回送规则时省略空的可选配置块。
  void dump_xml(Formatter *f) const;
};
WRITE_CLASS_ENCODER(ServerSideEncryptionConfiguration)

// 桶属性中的加密配置以存在位区分无规则与仅含限制的规则。
class RGWBucketEncryptionConfig
{
protected:
  // 该标志决定二进制记录是否还带有规则内容。
  bool rule_exist;
  // 内嵌规则由配置持有，访问器直接读取其字段。
  ServerSideEncryptionConfiguration rule;

public:
  // 尚未加载策略时默认不含规则。
  RGWBucketEncryptionConfig(): rule_exist(false) {}
  // 提供默认算法即构造一条存在的规则。
  RGWBucketEncryptionConfig(const std::string &algorithm,
    const std::string &keyid = "", bool enabled = false)
      : rule_exist(true), rule(algorithm, keyid, enabled) {}
  // 即使未设置算法，传入禁用列表也会标记为有规则。
  explicit RGWBucketEncryptionConfig(
      std::vector<std::string> blocked_encryption_types)
      : rule_exist(true), rule(std::move(blocked_encryption_types)) {}

  // 取得请求未显式指定密钥时可用的桶级标识。
  const std::string& kms_master_key_id() const {
    return rule.kms_master_key_id();
  }

  // 供请求层将非空默认算法补入加密参数。
  const std::string& sse_algorithm() const {
    return rule.sse_algorithm();
  }

  // 向请求层暴露保存的桶密钥设置。
  bool bucket_key_enabled() const {
    return rule.bucket_key_enabled();
  }

  // S3 写入路径用此结果决定是否拒绝 SSE-C 请求。
  bool sse_c_blocked() const {
    return rule.sse_c_blocked();
  }

  // 判断是否保存了规则，不推断这条规则是否指定算法。
  bool has_rule() const {
    return rule_exist;
  }

  // 将外层配置编码为桶加密策略属性的值。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(rule_exist, bl);
    // 无规则时只保存存在位，不写默认构造的占位规则。
    if (rule_exist) {
      encode(rule, bl);
    }
    ENCODE_FINISH(bl);
  }

  // 从桶属性还原配置，缓冲区解码错误交由读取方处理。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(rule_exist, bl);
    // 不存在规则时不再读流，也不会重置已有的内嵌规则。
    if (rule_exist) {
      decode(rule, bl);
    }
    DECODE_FINISH(bl);
  }

  // 校验根节点中规则的数量并解析唯一规则。
  void decode_xml(XMLObj *obj);
  // 仅在配置存在时输出 Rule 节点。
  void dump_xml(Formatter *f) const;
  void dump(Formatter *f) const;
  static std::list<RGWBucketEncryptionConfig> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWBucketEncryptionConfig)
