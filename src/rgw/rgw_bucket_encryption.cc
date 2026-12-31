// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

//
#include "rgw_bucket_encryption.h"
#include "rgw_xml.h"
#include "common/ceph_json.h"

#include <initializer_list>
#include <string_view>

// a misspelled or misplaced element would otherwise read as absent
// 逐层检查当前节点的直接子元素，防止拼错可选字段后悄悄丢失配置。
static void check_known_children(XMLObj *obj, std::initializer_list<std::string_view> known) {
  auto iter = obj->find_first();
  // 遍历同层所有名称，重复次数由具体规则另行约束。
  for (std::string name; iter.get_name(name); iter.get_next()) {
    // 遇到本层不认识的名称就抛出 XML 错误，由配置写入操作拒绝整个请求。
    if (std::find(known.begin(), known.end(), name) == known.end()) {
      throw RGWXMLDecoder::err("unknown element " + name);
    }
  }
}

// 解析默认加密参数，只有出现该配置块时才要求给出算法。
void ApplyServerSideEncryptionByDefault::decode_xml(XMLObj *obj) {
  // 默认参数内不能混入规则级的桶密钥开关或禁用列表。
  check_known_children(obj, {"KMSMasterKeyID", "SSEAlgorithm"});
  // 密钥标识可省略，它与算法的组合由桶加密写入操作检查。
  RGWXMLDecoder::decode_xml("KMSMasterKeyID", kmsMasterKeyID, obj, false);
  // 算法元素必填，缺失时解码器直接报错。
  RGWXMLDecoder::decode_xml("SSEAlgorithm", sseAlgorithm, obj, true);
  // 按精确拼写接受两种算法，空串和其他名称都不能作为显式默认值。
  if (sseAlgorithm != "AES256" && sseAlgorithm != "aws:kms") {
    throw RGWXMLDecoder::err("invalid SSEAlgorithm: '" + sseAlgorithm + "'");
  }
}

// 回送默认加密配置时始终写出算法。
void ApplyServerSideEncryptionByDefault::dump_xml(Formatter *f) const {
  encode_xml("SSEAlgorithm", sseAlgorithm, f);
  // 未提供密钥标识时省略该节点。
  if (kmsMasterKeyID != "") {
    encode_xml("KMSMasterKeyID", kmsMasterKeyID, f);
  }
}

// 同一条规则可以只限制加密类型，无需同时指定默认算法。
void ServerSideEncryptionConfiguration::decode_xml(XMLObj *obj) {
  // 先检查规则层级，再分别解码各个可选子项。
  check_known_children(obj, {"ApplyServerSideEncryptionByDefault", "BucketKeyEnabled",
                             "BlockedEncryptionTypes"});
  // 默认参数块缺失时不进入其内部的必填算法检查。
  RGWXMLDecoder::decode_xml("ApplyServerSideEncryptionByDefault", applyServerSideEncryptionByDefault, obj, false);
  // 读取桶密钥开关，默认构造的规则从关闭状态开始。
  RGWXMLDecoder::decode_xml("BucketKeyEnabled", bucketKeyEnabled, obj, false);

  // 仅在找到禁用列表容器时读取其内部的类型。
  if (XMLObj *blocked = obj->find_first("BlockedEncryptionTypes"); blocked) {
    // 容器中只允许重复出现加密类型元素。
    check_known_children(blocked, {"EncryptionType"});
    RGWXMLDecoder::decode_xml("EncryptionType", blockedEncryptionTypes, blocked);
    // 逐项检查列表，任何未知值都会使整条规则解析失败。
    for (const auto& type : blockedEncryptionTypes) {
      // 允许 NONE 作为列表值，后续判断是否禁用客户密钥时只查 SSE-C。
      if (type != "SSE-C" && type != "NONE") {
        throw RGWXMLDecoder::err("invalid EncryptionType: '" + type + "'");
      }
    }
  }
}

// 按规则实际包含的内容生成 S3 查询响应。
void ServerSideEncryptionConfiguration::dump_xml(Formatter *f) const {
  // 没有算法时省略整个默认参数块，避免生成空算法。
  if (!sse_algorithm().empty()) {
    encode_xml("ApplyServerSideEncryptionByDefault", applyServerSideEncryptionByDefault, f);
  }
  // 非空列表才需要外层容器，内部逐个输出类型。
  if (!blockedEncryptionTypes.empty()) {
    f->open_object_section("BlockedEncryptionTypes");
    encode_xml("EncryptionType", blockedEncryptionTypes, f);
    f->close_section();
  }
  // 只显式回送开启状态，关闭时省略该字段。
  if (bucketKeyEnabled) {
    encode_xml("BucketKeyEnabled", true, f);
  }
}

// 桶加密配置的 XML 请求必须恰好包含一条规则。
void RGWBucketEncryptionConfig::decode_xml(XMLObj *obj) {
  // 根节点的直接子元素只能是规则。
  check_known_children(obj, {"Rule"});
  // only the first Rule is decoded, so a second one would be dropped
  // 迭代器连续取到两项即可判重，无需解析第二条内容。
  if (auto rules = obj->find("Rule"); rules.get_next() && rules.get_next()) {
    throw RGWXMLDecoder::err("more than one Rule");
  }
  // 必填解码同时检查缺失情形，成功后才更新存在标志。
  rule_exist = RGWXMLDecoder::decode_xml("Rule", rule, obj, true);
}

// 查询响应按存在标志决定是否输出规则，不能用算法是否为空代替。
void RGWBucketEncryptionConfig::dump_xml(Formatter *f) const {
  if (rule_exist) {
    encode_xml("Rule", rule, f);
  }
}

void RGWBucketEncryptionConfig::dump(Formatter *f) const {
  encode_json("rule_exist", has_rule(), f);
  if (has_rule()) {
    encode_json("sse_algorithm", sse_algorithm(), f);
    encode_json("kms_master_key_id", kms_master_key_id(), f);
    encode_json("bucket_key_enabled", bucket_key_enabled(), f);
    encode_json("blocked_encryption_types", rule.blocked_encryption_types(), f);
  }
}
