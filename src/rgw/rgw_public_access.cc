#include "rgw_public_access.h"
#include "rgw_xml.h"

// 先校验所有子元素的名称和唯一性，再把配置写入四个布尔字段。
void PublicAccessBlockConfiguration::decode_xml(XMLObj *obj) {
  // a misspelled flag would otherwise read as false, a repeated one as its first value
  // 从配置根元素的第一个子节点开始检查，允许省略单项开关。
  XMLObjIter iter = obj->find_first();
  // 只借用上一个元素名，遍历期间名称由 XML 节点持有。
  std::string_view prev; // children are sorted by name, so a repeat follows the first
  // 逐项核对直接子元素，遇到首个不合法的名称就中止。
  while (const XMLObj *child = iter.get_next()) {
    const std::string& name = child->get_obj_type();
    // 只接受协议定义的四种精确拼写，避免误拼被当成缺省值。
    if (name != "BlockPublicAcls" && name != "IgnorePublicAcls" &&
        name != "BlockPublicPolicy" && name != "RestrictPublicBuckets") {
      // 桶配置写入操作会把此异常映射为 MalformedXML，并停止转发和存储。
      throw RGWXMLDecoder::err("unknown element " + name);
    }
    // 同名节点在迭代顺序中相邻，即使值相同也拒绝重复设置。
    if (name == prev) {
      throw RGWXMLDecoder::err("duplicate element " + name);
    }
    // 当前名称通过检查后才成为下一轮的比较基准。
    prev = name;
  }
  // 以下字段均为可选，解码器会将缺失的布尔值置为假。
  RGWXMLDecoder::decode_xml("BlockPublicAcls", BlockPublicAcls, obj);
  // 单独读取授权时是否忽略公共 ACL，不能从写入限制推断。
  RGWXMLDecoder::decode_xml("IgnorePublicAcls", IgnorePublicAcls, obj);
  // 读取新策略的公开性检查开关。
  RGWXMLDecoder::decode_xml("BlockPublicPolicy", BlockPublicPolicy, obj);
  // 读取已有公开桶策略下的访问限制。
  RGWXMLDecoder::decode_xml("RestrictPublicBuckets", RestrictPublicBuckets, obj);
}

// 为 S3 获取配置操作生成 XML 响应主体。
void PublicAccessBlockConfiguration::dump_xml(Formatter *f) const {
  // 用作用域管理配置根元素，退出时自动闭合。
  Formatter::ObjectSection os(*f, "PublicAccessBlockConfiguration");
  // Note: AWS spec mentions the values to be ALL CAPs, but clients seem to
  // require all small letters, and S3 itself doesn't seem to follow the API
  // spec here
  // 即使某项关闭也显式输出其布尔值，让客户端看到完整配置。
  f->dump_bool("BlockPublicAcls", BlockPublicAcls);
  f->dump_bool("IgnorePublicAcls", IgnorePublicAcls);
  f->dump_bool("BlockPublicPolicy", BlockPublicPolicy);
  f->dump_bool("RestrictPublicBuckets", RestrictPublicBuckets);
}


std::ostream& operator<< (std::ostream& os, const PublicAccessBlockConfiguration& access_conf)
{
    std::ios oldState(nullptr);
    oldState.copyfmt(os);

    os << std::boolalpha
       << "BlockPublicAcls: " << access_conf.BlockPublicAcls << std::endl
       << "IgnorePublicAcls: " << access_conf.IgnorePublicAcls << std::endl
       << "BlockPublicPolicy" << access_conf.BlockPublicPolicy << std::endl
       << "RestrictPublicBuckets" << access_conf.RestrictPublicBuckets << std::endl;

    os.copyfmt(oldState);
    return os;
}

// 计算请求使用的有效限制，保留桶和账户各自存储的配置。
auto config_union(const PublicAccessBlockConfiguration& lhs,
                  const PublicAccessBlockConfiguration& rhs)
  -> PublicAccessBlockConfiguration
{
  return {
    // 逐项取逻辑或，某层关闭一项无法抵消另一层开启的同一项。
    .BlockPublicAcls = lhs.BlockPublicAcls || rhs.BlockPublicAcls,
    .IgnorePublicAcls = lhs.IgnorePublicAcls || rhs.IgnorePublicAcls,
    .BlockPublicPolicy = lhs.BlockPublicPolicy || rhs.BlockPublicPolicy,
    .RestrictPublicBuckets = lhs.RestrictPublicBuckets || rhs.RestrictPublicBuckets,
  };
}
