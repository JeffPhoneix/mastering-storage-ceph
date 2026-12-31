#include "ConfigStructures.h"

#include "common/ceph_json.h"

using namespace ceph::messaging::config;

// 按监视器的命令格式编码一项配置变更。
void ConfigSetRequest::dump(Formatter* f) const {
  // 选择设置分支，空值也不会把命令改为删除。
  encode_json("prefix", "config set", f);
  // 将目标原文交给监视器拆分为配置段和掩码。
  encode_json("who", who, f);
  // 名称与目标分开传递，接收端据此拼出配置键。
  encode_json("name", name, f);
  // 即使配置项是数值类型，也先按文本传送。
  encode_json("value", value, f);
  // 仅有值时才写出强制选项，为真可跳过选项检查，目标仍须合法。
  encode_json("force", force, f);
}

// 从选定的配置命令中逐项取值，不在这里修改配置库。
void ConfigSetRequest::decode_json(JSONObj* obj) {
  // 目标缺失时清空原字符串，合法性留给接收端判断。
  JSONDecoder::decode_json("who", who, obj);
  // 按请求原文读取名称，不在解码时规范化。
  JSONDecoder::decode_json("name", name, obj);
  // 保留配置值文本，不按名称推断其类型。
  JSONDecoder::decode_json("value", value, obj);
  // 缺键会重置可选值，布尔转换抛出解码错误时也会先重置再上抛。
  JSONDecoder::decode_json("force", force, obj);
}