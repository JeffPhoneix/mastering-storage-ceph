// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_b64.h"
#include "rgw_common.h"
#include "rgw_coroutine.h"
#include "rgw_sync_module.h"
#include "rgw_data_sync.h"
#include "rgw_sync_module_es.h"
#include "rgw_sync_module_es_rest.h"
#include "rgw_rest_conn.h"
#include "rgw_cr_rados.h"
#include "rgw_cr_rest.h"
#include "rgw_op.h"
#include "rgw_es_query.h"
#include "rgw_zone.h"

#include "services/svc_zone.h"

#include "include/str_list.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

using namespace std;

/*
 * allowlist utility. Config string is a list of entries, where an entry is either an item,
 * a prefix, or a suffix. An item would be the name of the entity that we'd look up,
 * a prefix would be a string ending with an asterisk, a suffix would be a string starting
 * with an asterisk. For example:
 *
 *      bucket1, bucket2, foo*, *bar
 */
// 桶名和桶所有者分别维护一份匹配规则，两者都通过才处理事件。
class ItemList {
  // 单独的星号或允许全部的空配置可绕过逐项匹配。
  bool approve_all{false};

  // 未带通配符的名称按完整字符串查找。
  set<string> entries;
  // 去掉末尾星号后按字典序保存前缀。
  set<string> prefixes;
  // 去掉开头星号后保存待逐个检查的后缀。
  set<string> suffixes;

  // 将逗号分隔的规则按通配符所在位置分类。
  void parse(const string& str) {
    list<string> l;

    // 先拆分列表，再清理每一项两端的空白。
    get_str_list(str, ",", l);

    // 每项只进入一种规则集合。
    for (auto& entry : l) {
      entry = rgw_trim_whitespace(entry);
      // 跳过空项，避免读取不存在的首尾字符。
      if (entry.empty()) {
        continue;
      }

      // 全匹配已决定结果，无需继续解析后面的规则。
      if (entry == "*") {
        approve_all = true;
        return;
      }

      // 首字符判断优先，两端都有星号时尾星号仍属于后缀文本。
      if (entry[0] == '*') {
        suffixes.insert(entry.substr(1));
        continue;
      }

      // 只在末尾带星号时保存前缀部分。
      if (entry.back() == '*') {
        prefixes.insert(entry.substr(0, entry.size() - 1));
        continue;
      }

      // 其余名称进入精确匹配集合。
      entries.insert(entry);
    }
  }

public:
  ItemList() {}
  // 只有原始配置串为空时才采用调用方指定的默认策略。
  void init(const string& str, bool def_val) {
    if (str.empty()) {
      approve_all = def_val;
    } else {
      // 非空配置即使只含空白也要按列表解析。
      parse(str);
    }
  }

  // 依次检查全匹配、精确名称、前缀和后缀。
  bool exists(const string& entry) {
    // 放行全部时省去集合查找。
    if (approve_all) {
      return true;
    }

    // 完整名称命中即可通过。
    if (entries.find(entry) != entries.end()) {
      return true;
    }

    // 只取不大于待查名称的最后一个前缀候选。
    auto i = prefixes.upper_bound(entry);
    // 有前驱才可将迭代器回退一项。
    if (i != prefixes.begin()) {
      --i;
      // 候选不匹配时直接转查后缀，不回溯更短前缀。
      if (boost::algorithm::starts_with(entry, *i)) {
        return true;
      }
    }

    // 后缀按项尝试，任意一项匹配即放行。
    for (i = suffixes.begin(); i != suffixes.end(); ++i) {
      if (boost::algorithm::ends_with(entry, *i)) {
        return true;
      }
    }

    // 所有检查都未命中时跳过该名称。
    return false;
  }
};

#define ES_NUM_SHARDS_MIN 5

#define ES_NUM_SHARDS_DEFAULT 16
#define ES_NUM_REPLICAS_DEFAULT 1

// 以主次版本的字典序选择映射和文档路径。
using ESVersion = std::pair<int,int>;
// 从 5.0 开始区分分词文本与关键字。
static constexpr ESVersion ES_V5{5,0};
// 文档路径和映射外层对 7.0 这个边界采用不同的判断。
static constexpr ESVersion ES_V7{7,0};

// 接收搜索服务根路径返回的节点、集群和版本信息。
struct ESInfo {
  // 当前应答节点的名称。
  std::string name;
  // 服务端报告的集群名称。
  std::string cluster_name;
  // 集群标识随响应保留，路径选择只读取版本。
  std::string cluster_uuid;
  // 主次版本供后续创建索引和定位文档共用。
  ESVersion version;

  // 解开根响应以及内嵌的版本对象。
  void decode_json(JSONObj *obj);

  std::string get_version_str(){
    return std::to_string(version.first) + "." + std::to_string(version.second);
  }
};

// simple wrapper structure to wrap the es version nested type
// 从嵌套对象读取版本字符串，忽略补丁号等尾部信息。
struct es_version_decoder {
  // 仅保存决定兼容分支的两个整数。
  ESVersion version;

  // 提取版本开头的主次编号。
  int parse_version(const std::string& s) {
    int major, minor;
    int ret = sscanf(s.c_str(), "%d.%d", &major, &minor);
    // 缺少任一编号都不能据此选择映射。
    if (ret < 2) {
      return -EINVAL;
    }
    version = std::make_pair(major,minor);
    return 0;
  }

  // 把版本解析错误转换成外层响应解码器可识别的异常。
  void decode_json(JSONObj *obj) {
    std::string s;
    // 版本对象内部的 number 字段才是待解析文本。
    JSONDecoder::decode_json("number",s,obj);
    if (parse_version(s) < 0)
      throw JSONDecoder::err("Failed to parse ElasticVersion");
  }
};


// 将根请求的结果填入共享配置中的服务信息。
void ESInfo::decode_json(JSONObj *obj)
{
  // 分别读取应答节点和所属集群。
  JSONDecoder::decode_json("name", name, obj);
  JSONDecoder::decode_json("cluster_name", cluster_name, obj);
  JSONDecoder::decode_json("cluster_uuid", cluster_uuid, obj);
  es_version_decoder esv;
  // 交由专用解码器处理嵌套版本，再保留比较所需的数值。
  JSONDecoder::decode_json("version", esv, obj);
  version = std::move(esv.version);
}

// 同一份配置供初始化、文档更新和搜索入口共享。
struct ElasticConfig {
  // 数据同步状态提供的实例号，默认路径只取低三十二位。
  uint64_t sync_instance{0};
  // 以端点区分搜索连接。
  string id;
  // 实例初始化后确定的索引根路径。
  string index_path;
  // 配置独占连接，在途协程通过共享配置维持其寿命。
  std::unique_ptr<RGWRESTConn> conn;
  // 默认只索引桶搜索配置声明过的自定义字段。
  bool explicit_custom_meta{true};
  // 非空时直接指定索引路径，不再拼接域和实例号。
  string override_index_path;
  // 根据目标桶名筛选增删操作。
  ItemList index_buckets;
  // 根据目标桶所有者筛选，独立于对象访问策略。
  ItemList allow_owners;
  // 搜索索引的主分片数，与数据日志分片数无关。
  uint32_t num_shards{0};
  // 每个主分片配置的副本数。
  uint32_t num_replicas{0};
  // 默认发送 JSON，请求认证信息也在此处集中保存。
  std::map <string,string> default_headers = {{ "Content-Type", "application/json" }};
  // 根请求回填的版本决定后续请求格式。
  ESInfo es_info;

  // 解析站点配置，此时还没有访问远端验证索引。
  void init(CephContext *cct, const JSONFormattable& config) {
    string elastic_endpoint = config["endpoint"];
    id = string("elastic:") + elastic_endpoint;
    // 用配置端点构造连接，不指定签名区域。
    conn.reset(new RGWRESTConn(cct, (rgw::sal::Driver*)nullptr, id, { elastic_endpoint }, nullopt /* region */ ));
    // 未配置时启用显式字段限制。
    explicit_custom_meta = config["explicit_custom_meta"](true);
    // 两份名单在原始字符串为空时都默认放行。
    index_buckets.init(config["index_buckets_list"], true); /* approve all buckets by default */
    allow_owners.init(config["approved_owners_list"], true); /* approve all bucket owners by default */
    // 保留显式路径，待实例号可用后决定是否生成默认值。
    override_index_path = config["override_index_path"];
    // 主分片默认十六个，小于五个时提升到五个。
    num_shards = config["num_shards"](ES_NUM_SHARDS_DEFAULT);
    if (num_shards < ES_NUM_SHARDS_MIN) {
      num_shards = ES_NUM_SHARDS_MIN;
    }
    // 副本数默认一个，不套用主分片的下限。
    num_replicas = config["num_replicas"](ES_NUM_REPLICAS_DEFAULT);
    // 用户名和密码同时非空才构造基本认证头。
    if (string user = config["username"], pw = config["password"];
        !user.empty() && !pw.empty()) {
      auto auth_string = user + ":" + pw;
      // 将凭据组合编码后放入共享头，后续请求按各自参数选用。
      default_headers.emplace("AUTHORIZATION", "Basic " + rgw::to_base64(auth_string));
    }

  }

  // 根据持久化实例号确定本轮同步使用的索引。
  void init_instance(const RGWRealm& realm, uint64_t instance_id) {
    sync_instance = instance_id;

    // 显式路径优先，直接返回避免附加实例后缀。
    if (!override_index_path.empty()) {
      index_path = override_index_path;
      return;
    }

    char buf[32];
    // 将低三十二位转成八位十六进制后缀。
    snprintf(buf, sizeof(buf), "-%08x", (uint32_t)(sync_instance & 0xFFFFFFFF));

    // 用域名和后缀组合默认索引路径。
    index_path = "/rgw-" + realm.get_name() + buf;
  }

  // 复制根路径，调用方可继续追加文档或查询资源名。
  string get_index_path() {
    return index_path;
  }

  // 借出配置中的头表，修改会影响共用此配置的请求。
  map<string, string>& get_request_headers() {
    return default_headers;
  }

  // 写入和删除共用桶实例号、对象名和版本组成的文档标识。
  string get_obj_path(const RGWBucketInfo& bucket_info, const rgw_obj_key& key) {
    // 从 7.0 起使用 _doc，空版本以字面量 null 参与编码。
    if (es_info.version >= ES_V7) {
      return index_path+ "/_doc/" + url_encode(bucket_info.bucket.bucket_id + ":" + key.name + ":" + (key.instance.empty() ? "null" : key.instance));
;
    } else {
      // 旧版沿用 object 类型，整个文档标识作为一个路径段编码。
      return index_path +  "/object/" + url_encode(bucket_info.bucket.bucket_id + ":" + key.name + ":" + (key.instance.empty() ? "null" : key.instance));
    }
  }

  // 只允许桶名和桶所有者均命中的目标桶。
  bool should_handle_operation(RGWBucketInfo& bucket_info) {
    return index_buckets.exists(bucket_info.bucket.name) &&
           allow_owners.exists(to_string(bucket_info.owner));
  }
};

// 在异步请求之间共享连接、过滤规则和探测结果。
using ElasticConfigRef = std::shared_ptr<ElasticConfig>;

// 将字段枚举转成创建索引请求中的类型名称。
static const char *es_type_to_str(const ESType& t) {
  switch (t) {
  case ESType::String: return "string";
  case ESType::Text: return "text";
  case ESType::Keyword: return "keyword";
  case ESType::Long: return "long";
  case ESType::Integer: return "integer";
  case ESType::Short: return "short";
  case ESType::Byte: return "byte";
  case ESType::Double: return "double";
  case ESType::Float: return "float";
  case ESType::Half_Float: return "half_float";
  case ESType::Scaled_Float: return "scaled_float";
  case ESType::Date: return "date";
  case ESType::Boolean: return "boolean";
  case ESType::Integer_Range: return "integer_range";
  case ESType::Float_Range: return "float_range";
  // 此分支和日期范围输出相同的名称，当前对象映射未使用该类型。
  case ESType::Double_Range: return "date_range";
  case ESType::Date_Range: return "date_range";
  case ESType::Geo_Point: return "geo_point";
  case ESType::Ip: return "ip";
  // 未列出的枚举值会输出未知类型占位符。
  default:
    return "<unknown>";
  }
}

// 旧版映射使用字符串形式的分词选项。
struct es_type_v2 {
  // 保存字段的逻辑类型。
  ESType estype;
  // 非空时附带日期等字段的格式限制。
  const char *format{nullptr};
  // 缺省与显式关闭分词在输出时需要区分。
  std::optional<bool> analyzed;

  // 先指定字段类型，其余选项由映射构造器补充。
  es_type_v2(ESType et) : estype(et) {}

  // 序列化旧版字段定义。
  void dump(Formatter *f) const {
    // 先写类型名，再按需写入格式。
    const char *type_str = es_type_to_str(estype);
    encode_json("type", type_str, f);
    if (format) {
      encode_json("format", format, f);
    }

    auto is_analyzed = analyzed;

    // 字符串未指定分词策略时默认按原值索引。
    if (estype == ESType::String &&
        !is_analyzed) {
      is_analyzed = false;
    }

    // 判断可选值是否存在，显式的假值也要输出。
    if (is_analyzed) {
      encode_json("index", (is_analyzed.value() ? "analyzed" : "not_analyzed"), f);
    }
  }
};

// 新版映射通过字段类型表达字符串是否分词。
struct es_type_v5 {
  // 保存转换前的通用字段类型。
  ESType estype;
  // 日期字段可指定多种输入格式。
  const char *format{nullptr};
  // 对字符串决定选择文本还是关键字。
  std::optional<bool> analyzed;
  // 可选布尔开关缺省时交给服务端决定是否索引。
  std::optional<bool> index;

  // 从通用类型构造新版字段定义。
  es_type_v5(ESType et) : estype(et) {}

  // 在输出请求时完成字符串类型转换。
  void dump(Formatter *f) const {
    ESType new_estype;
    // 数值和日期等类型保持原样。
    if (estype != ESType::String) {
      new_estype = estype;
    } else {
      // 缺省不分词，只有显式启用才选择文本类型。
      bool is_analyzed = analyzed.value_or(false);
      new_estype = (is_analyzed ? ESType::Text : ESType::Keyword);
      /* index = true; ... Not setting index=true, because that's the default,
       * and dumping a boolean value *might* be a problem when backporting this
       * because value might get quoted
       */
    }

    // 按转换后的枚举输出服务端识别的名称。
    const char *type_str = es_type_to_str(new_estype);
    encode_json("type", type_str, f);
    // 未指定格式时省略该字段。
    if (format) {
      encode_json("format", format, f);
    }
    // 仅显式设置索引开关时才写布尔值。
    if (index) {
      encode_json("index", index.value(), f);
    }
  }
};

// 让两代映射共用链式字段配置接口。
template <class T>
struct es_type : public T {
  // 保留具体版本的序列化实现。
  es_type(T t) : T(t) {}
  // 格式字符串按指针保存，此处调用者使用字符串常量。
  es_type& set_format(const char *f) {
    T::format = f;
    return *this;
  }

  // 将分词偏好交给具体版本解释。
  es_type& set_analyzed(bool a) {
    T::analyzed = a;
    return *this;
  }
};

// 组合对象顶层字段、普通元数据和分类型的自定义字段。
template <class T>
struct es_index_mappings {
  // 版本决定是否包裹旧式对象类型层。
  ESVersion es_version;
  // 字符串统一交给版本适配器转换。
  ESType string_type {ESType::String};

  // 固定本次建索引时探测到的版本。
  es_index_mappings(ESVersion esv):es_version(esv) {
  }

  // 为每个字段创建独立定义，避免格式设置影响其他字段。
  es_type<T> est(ESType t) const {
    return es_type<T>(t);
  }

  // 用嵌套映射保持自定义字段名称和值的对应关系。
  void dump_custom(const char *section, ESType type, const char *format, Formatter *f) const {
    f->open_object_section(section);
    ::encode_json("type", "nested", f);
    f->open_object_section("properties");
    // 名称始终按字符串存储，值按所属分组指定类型和格式。
    encode_json("name", est(string_type), f);
    encode_json("value", est(type).set_format(format), f);
    f->close_section(); // entry
    f->close_section(); // custom-string
  }

  // 输出与对象文档序列化结构对应的索引映射。
  void dump(Formatter *f) const {
    // 恰好 7.0 时仍输出 object 外层，文档路径此时已使用 _doc。
    if (es_version <= ES_V7)
      f->open_object_section("object");
    f->open_object_section("properties");
    // 桶名、对象名和版本标识按字符串映射，代次用长整数。
    encode_json("bucket", est(string_type), f);
    encode_json("name", est(string_type), f);
    encode_json("instance", est(string_type), f);
    encode_json("versioned_epoch", est(ESType::Long), f);
    // 在元数据子对象中声明内容头、存储类别和实体标签。
    f->open_object_section("meta");
    f->open_object_section("properties");
    encode_json("cache_control", est(string_type), f);
    encode_json("content_disposition", est(string_type), f);
    encode_json("content_encoding", est(string_type), f);
    encode_json("content_language", est(string_type), f);
    encode_json("content_type", est(string_type), f);
    encode_json("storage_class", est(string_type), f);
    encode_json("etag", est(string_type), f);
    encode_json("expires", est(string_type), f);
    // 修改时间接受严格日期时间或纪元毫秒数。
    encode_json("mtime", est(ESType::Date)
                         .set_format("strict_date_optional_time||epoch_millis"), f);
    // 字节数使用长整数，便于按大小比较。
    encode_json("size", est(ESType::Long), f);
    // 三组嵌套字段分别约束字符串、整数和日期值。
    dump_custom("custom-string", string_type, nullptr, f);
    dump_custom("custom-int", ESType::Long, nullptr, f);
    dump_custom("custom-date", ESType::Date, "strict_date_optional_time||epoch_millis", f);
    f->close_section(); // properties
    f->close_section(); // meta
    f->close_section(); // properties

    // 仅在前面打开类型层时关闭它。
    if (es_version <= ES_V7)
    f->close_section(); // object
  }
};

// 创建索引时单独提交分片布局。
struct es_index_settings {
  // 每个主分片的副本数由配置提供。
  uint32_t num_replicas;
  // 主分片数已经过最小值校正。
  uint32_t num_shards;

  // 参数按副本数、主分片数的顺序传入。
  es_index_settings(uint32_t _replicas, uint32_t _shards) : num_replicas(_replicas), num_shards(_shards) {}

  // 将布局转换为搜索服务的设置字段。
  void dump(Formatter *f) const {
    encode_json("number_of_replicas", num_replicas, f);
    encode_json("number_of_shards", num_shards, f);
  }
};

// 让同一请求类型可以持有不同版本的映射实现。
struct es_index_config_base {
  virtual ~es_index_config_base() {}
  // 由运行时选中的实现输出完整建索引请求体。
  virtual void dump(Formatter *f) const = 0;
};

// 将通用布局和按版本实例化的字段映射组装为请求。
template <class T>
struct es_index_config : public es_index_config_base {
  // 复制本次索引的分片布局。
  es_index_settings settings;
  // 模板参数决定字段序列化方式，版本还控制外层结构。
  es_index_mappings<T> mappings;

  // 在发出请求前固定布局和版本。
  es_index_config(es_index_settings& _s, ESVersion esv) : settings(_s), mappings(esv) {
  }

  // 设置与映射作为并列的顶层字段编码。
  void dump(Formatter *f) const {
    encode_json("settings", settings, f);
    encode_json("mappings", mappings, f);
  }
};

// 识别不应作为普通可搜索字段输出的内部属性。
static bool is_sys_attr(const std::string& attr_name){
  // 按完整名称排除同步版本、内部标识以及临时访问密钥等属性。
  static constexpr std::initializer_list<const char*> rgw_sys_attrs =
                                                         {RGW_ATTR_PG_VER,
                                                          RGW_ATTR_SOURCE_ZONE,
                                                          RGW_ATTR_ID_TAG,
                                                          RGW_ATTR_TEMPURL_KEY1,
                                                          RGW_ATTR_TEMPURL_KEY2,
                                                          RGW_ATTR_UNIX1,
                                                          RGW_ATTR_UNIX_KEY1
  };

  // 只有名单内的名称才由这一步过滤。
  return std::find(rgw_sys_attrs.begin(), rgw_sys_attrs.end(), attr_name) != rgw_sys_attrs.end();
}

// 计算属性文本长度，最多去掉末尾一个零字节。
static size_t attr_len(const bufferlist& val)
{
  size_t len = val.length();
  // 非空时才检查最后一个字节，保留中间的零字节。
  if (len && val[len - 1] == '\0') {
    --len;
  }

  return len;
}

// 将一次源端属性查询转换成搜索文档，请求中没有对象正文。
struct es_obj_metadata {
  // 属性异常日志使用此前缀指针，下面的构造函数未显式初始化它。
  const DoutPrefixProvider *dpp;
  // 保留调用方的网关上下文。
  CephContext *cct;
  // 共享自定义字段收录策略。
  ElasticConfigRef es_conf;
  // 目标桶快照提供索引中的桶名和字段类型声明。
  RGWBucketInfo bucket_info;
  // 对象名与版本组成文档身份的一部分。
  rgw_obj_key key;
  // 记录源对象的修改时间，输出时转成标准日期文本。
  ceph::real_time mtime;
  // 以字节记录源对象大小。
  uint64_t size;
  // 从查询回调移入二进制属性，供序列化时分类解码。
  map<string, bufferlist> attrs;
  // 日志中的版本代次单独写入文档。
  uint64_t versioned_epoch;

  // 复制身份和标量，接管属性表后调用方不能再依赖原内容。
  es_obj_metadata(CephContext *_cct, ElasticConfigRef _es_conf, const RGWBucketInfo& _bucket_info,
                  const rgw_obj_key& _key, ceph::real_time& _mtime, uint64_t _size,
                  map<string, bufferlist>& _attrs, uint64_t _versioned_epoch) : cct(_cct), es_conf(_es_conf), bucket_info(_bucket_info), key(_key),
                                                     mtime(_mtime), size(_size), attrs(std::move(_attrs)), versioned_epoch(_versioned_epoch) {}

  // 将扩展属性分流为元数据、可读主体和标签。
  void dump(Formatter *f) const {
    // 普通字段去掉网关前缀后按名称输出。
    map<string, string> out_attrs;
    // 用户元数据暂存到桶级类型检查阶段。
    map<string, string> custom_meta;
    // 对象访问策略提供文档中的所有者。
    RGWAccessControlPolicy policy;
    // 集合对所有者和有读取权限的用户去重。
    set<string> permissions;
    // 对象标签在元数据层结束后独立输出。
    RGWObjTags obj_tags;

    // 逐个识别属性，专用解码分支优先于通用文本转换。
    for (auto i : attrs) {
      const string& attr_name = i.first;
      bufferlist& val = i.second;

      // 非网关命名空间的属性直接排除。
      if (!boost::algorithm::starts_with(attr_name, RGW_ATTR_PREFIX)) {
        continue;
      }

      // 用户字段先剥离完整元数据前缀，保留原值供后续分组。
      if (boost::algorithm::starts_with(attr_name, RGW_ATTR_META_PREFIX)) {
        custom_meta.emplace(attr_name.substr(sizeof(RGW_ATTR_META_PREFIX) - 1),
                            string(val.c_str(), attr_len(val)));
        continue;
      }

      // 加密相关的内部属性不进入搜索文档。
      if (boost::algorithm::starts_with(attr_name, RGW_ATTR_CRYPT_PREFIX)) {
        continue;
      }

      // 跳过维护版本逻辑头的内部信息。
      if (boost::algorithm::starts_with(attr_name, RGW_ATTR_OLH_PREFIX)) {
        // skip versioned object olh info
        continue;
      }

      // 访问策略按二进制格式解码，不能直接当成字符串。
      if (attr_name == RGW_ATTR_ACL) {
        try {
          auto i = val.cbegin();
          decode(policy, i);
        } catch (buffer::error& err) {
          ldpp_dout(dpp, 0) << "ERROR: failed to decode acl for " << bucket_info.bucket << "/" << key << dendl;
          // 解码异常时跳过当前属性，仍继续生成其余字段。
          continue;
        }

        // 从已解码策略取得授权列表。
        const RGWAccessControlList& acl = policy.get_acl();

        // 先纳入对象所有者，再检查各条授权。
        permissions.insert(to_string(policy.get_owner().id));
        for (const auto& acliter : acl.get_grant_map()) {
          const ACLGrant& grant = acliter.second;
          // 只采集能解析为用户且包含读取权限的主体。
          const auto* user = grant.get_user();
          if (user && (grant.get_permission().get_permissions() & RGW_PERM_READ) != 0) {
            permissions.insert(to_string(user->id));
          }
        }
      } else if (attr_name == RGW_ATTR_TAGS) {
        // 标签单独解码，保留键和值之间的对应关系。
        try {
          auto tags_bl = val.cbegin();
          decode(obj_tags, tags_bl);
        } catch (buffer::error& err) {
          ldpp_dout(dpp, 0) << "ERROR: failed to decode obj tags for "
                       << bucket_info.bucket << "/" << key << dendl;
          // 标签解码失败不终止其他属性的遍历。
          continue;
        }
      } else if (attr_name == RGW_ATTR_COMPRESSION) {
        // 压缩信息只提取算法类型。
        RGWCompressionInfo cs_info;
        try {
          auto vals_bl = val.cbegin();
          decode(cs_info, vals_bl);
        } catch (buffer::error& err) {
          ldpp_dout(dpp, 0) << "ERROR: failed to decode compression attr for "
                       << bucket_info.bucket << "/" << key << dendl;
          // 无法读取压缩描述时略过该项。
          continue;
        }
        out_attrs.emplace("compression",std::move(cs_info.compression_type));
      } else {
        // 其余属性先排除内部名单，再去除网关前缀及尾零。
        if (!is_sys_attr(attr_name)) {
          out_attrs.emplace(attr_name.substr(sizeof(RGW_ATTR_PREFIX) - 1),
                            std::string(val.c_str(), attr_len(val)));
        }
      }
    }
    // 输出目标桶名和源键名，桶实例号已用于请求路径。
    ::encode_json("bucket", bucket_info.bucket.name, f);
    ::encode_json("name", key.name, f);
    string instance = key.instance;
    // 空版本规范成与文档路径一致的字符串。
    if (instance.empty())
      instance = "null";
    ::encode_json("instance", instance, f);
    // 版本代次与访问主体位于文档顶层。
    ::encode_json("versioned_epoch", versioned_epoch, f);
    ::encode_json("owner", policy.get_owner(), f);
    ::encode_json("permissions", permissions, f);
    // 对象大小和修改时间放在元数据子对象中。
    f->open_object_section("meta");
    ::encode_json("size", size, f);

    string mtime_str;
    // 将源时间转换为日期映射可识别的格式。
    rgw_to_iso8601(mtime, &mtime_str);
    ::encode_json("mtime", mtime_str, f);
    // 逐项写入已经筛选的普通属性。
    for (auto i : out_attrs) {
      ::encode_json(i.first.c_str(), i.second, f);
    }
    // 三组暂存值都保留文本形式，整数依靠索引映射解释。
    map<string, string> custom_str;
    map<string, string> custom_int;
    map<string, string> custom_date;

    // 逐个用剥离前缀后的用户字段名查目标桶配置。
    for (auto i : custom_meta) {
      auto config = bucket_info.mdsearch_config.find(i.first);
      // 未声明的字段由显式收录开关决定去留。
      if (config == bucket_info.mdsearch_config.end()) {
        // 关闭限制才把未声明字段当作字符串，否则跳过。
        if (!es_conf->explicit_custom_meta) {
          /* default custom meta is of type string */
          custom_str[i.first] = i.second;
        } else {
          ldpp_dout(dpp, 20) << "custom meta entry key=" << i.first << " not found in bucket mdsearch config: " << bucket_info.mdsearch_config << dendl;
        }
        continue;
      }
      // 已声明的日期、整数分别归类，其余类型按字符串输出。
      switch (config->second) {
        case ESEntityTypeMap::ES_ENTITY_DATE:
          custom_date[i.first] = i.second;
          break;
        case ESEntityTypeMap::ES_ENTITY_INT:
          custom_int[i.first] = i.second;
          break;
        default:
          custom_str[i.first] = i.second;
      }
    }

    // 有字符串字段才创建对应数组。
    if (!custom_str.empty()) {
      f->open_array_section("custom-string");
      // 每个数组元素携带完整名称和值，匹配嵌套映射。
      for (auto i : custom_str) {
        f->open_object_section("entity");
        ::encode_json("name", i.first.c_str(), f);
        ::encode_json("value", i.second, f);
        f->close_section();
      }
      f->close_section();
    }
    // 整数组为空时省略该字段。
    if (!custom_int.empty()) {
      f->open_array_section("custom-int");
      // 按原始文本逐项输出，这里没有预先校验整数。
      for (auto i : custom_int) {
        f->open_object_section("entity");
        ::encode_json("name", i.first.c_str(), f);
        ::encode_json("value", i.second, f);
        f->close_section();
      }
      f->close_section();
    }
    // 日期组非空才开始转换。
    if (!custom_date.empty()) {
      f->open_array_section("custom-date");
      // 每个日期独立解析，一项无效不影响其余日期。
      for (auto i : custom_date) {
        /*
         * try to explicitly parse date field, otherwise elasticsearch could reject the whole doc,
         * which will end up with failed sync
         */
        real_time t;
        // 先验证输入能否转成网关时间。
        int r = parse_time(i.second.c_str(), &t);
        // 无效日期不生成数组元素，避免整篇文档因该值被拒。
        if (r < 0) {
          ldpp_dout(dpp, 20) << __func__ << "(): failed to parse time (" << i.second << "), skipping encoding of custom date attribute" << dendl;
          continue;
        }

        string time_str;
        // 有效值统一转成标准日期文本后再写入。
        rgw_to_iso8601(t, &time_str);

        f->open_object_section("entity");
        ::encode_json("name", i.first.c_str(), f);
        ::encode_json("value", time_str.c_str(), f);
        f->close_section();
      }
      f->close_section();
    }
    f->close_section(); // meta
    // 取出解码后的标签，作为与元数据并列的字段。
    const auto& m = obj_tags.get_tags();
    // 没有标签时省略整个数组。
    if (m.size() > 0){
      f->open_array_section("tagging");
      // 每对标签键值形成一个独立元素。
      for (const auto &it : m) {
        f->open_object_section("tag");
        ::encode_json("key", it.first, f);
        ::encode_json("value",it.second, f);
        f->close_section();
      }
      f->close_section(); // tagging
    }
  }
};

// 通过根资源读取搜索服务版本，供建索引和恢复同步共用。
class RGWElasticGetESInfoCBCR : public RGWCoroutine {
public:
  // 共享配置以便异步请求直接回填探测结果。
  RGWElasticGetESInfoCBCR(RGWDataSyncCtx *_sc, 
                          ElasticConfigRef _conf) : RGWCoroutine(_sc->cct),
                                                    sc(_sc), sync_env(_sc->env),
                                                    conf(_conf) {}
  // 等待服务信息读取及响应解码结束。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      ldpp_dout(dpp, 5) << conf->id << ": get elasticsearch info for zone: " << sc->source_zone << dendl;
      // 将默认请求头与结果地址传给读取协程。
      yield call(new RGWReadRESTResourceCR<ESInfo> (sync_env->cct,
                                                    conf->conn.get(),
                                                    sync_env->http_manager,
                                                    "/", nullptr /*params*/,
                                                    &(conf->default_headers),
                                                    &(conf->es_info)));
      // 探测失败时向上返回，避免依据未确认的版本发请求。
      if (retcode < 0) {
        ldpp_dout(dpp, 5) << conf->id << ": get elasticsearch failed: " << retcode << dendl;
        return set_cr_error(retcode);
      }

      ldpp_dout(dpp, 5) << conf->id << ": got elastic version=" << conf->es_info.get_version_str() << dendl;
      return set_cr_done();
    }
    return 0;
  }
private:
  // 借用发起探测的源站点上下文。
  RGWDataSyncCtx *sc;
  // 从同步环境取得请求管理器。
  RGWDataSyncEnv *sync_env;
  // 探测结果保存在后续步骤共用的配置中。
  ElasticConfigRef conf;
};

// 创建索引并识别远端已经存在索引的响应。
class RGWElasticPutIndexCBCR : public RGWCoroutine {
public:
  // 将已探测的配置保留到异步建索引结束。
  RGWElasticPutIndexCBCR(RGWDataSyncCtx *_sc,
                         ElasticConfigRef _conf) : RGWCoroutine(_sc->cct),
                                                   sc(_sc), sync_env(_sc->env),
                                                   conf(_conf) {}
  // 按版本选择映射，等待索引请求返回。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      ldpp_dout(dpp, 5) << conf->id << ": put elasticsearch index for zone: " << sc->source_zone << dendl;

      yield {
        // 使用实例确定的根路径，建索引时没有对象标识。
        string path = conf->get_index_path();
        // 先传副本数，再传主分片数。
        es_index_settings settings(conf->num_replicas, conf->num_shards);
        // 临时独占具体版本的配置，供构造请求时编码。
        std::unique_ptr<es_index_config_base> index_conf;

        // 从 5.0 起使用区分文本和关键字的映射。
        if (conf->es_info.version >= ES_V5) {
          ldpp_dout(dpp, 0) << "elasticsearch: index mapping: version >= 5" << dendl;
          index_conf.reset(new es_index_config<es_type_v5>(settings, conf->es_info.version));
        } else {
          ldpp_dout(dpp, 0) << "elasticsearch: index mapping: version < 5" << dendl;
          // 较早版本仍使用旧式字符串分词选项。
          index_conf.reset(new es_index_config<es_type_v2>(settings, conf->es_info.version));
        }
        // 写协程构造时就把局部映射编码到自有缓冲区，错误结果则回填到父协程成员。
        call(new RGWPutRESTResourceCR<es_index_config_base, int, _err_response> (sc->cct,
                                                             conf->conn.get(),
                                                             sync_env->http_manager,
                                                             path, nullptr /*params*/,
                                                             &(conf->default_headers),
                                                             *index_conf, nullptr, &err_response));
      }
      // 请求失败后检查服务端错误类型，不能笼统忽略冲突。
      if (retcode < 0) {

        // 仅两种已存在错误允许沿用原索引，这里没有核验现有映射。
        if (err_response.error.type != "index_already_exists_exception" &&
	          err_response.error.type != "resource_already_exists_exception") {
          ldpp_dout(dpp, 0) << "elasticsearch: failed to initialize index: response.type=" << err_response.error.type << " response.reason=" << err_response.error.reason << dendl;
          return set_cr_error(retcode);
        }

        ldpp_dout(dpp, 0) << "elasticsearch: index already exists, assuming external initialization" << dendl;
      }
      // 新建成功或接受已有索引后结束初始化。
      return set_cr_done();
    }
    return 0;
  }

private:
  // 保存创建请求所需的上下文。
  RGWDataSyncCtx *sc;
  // 借用环境的异步网络管理器。
  RGWDataSyncEnv *sync_env;
  // 维持目标连接和默认请求头的生命周期。
  ElasticConfigRef conf;

    // 错误响应存为协程成员，挂起恢复后仍可检查。
    struct _err_response {
    // 嵌套原因与外层错误使用相同的解码结构。
    struct err_reason {
      // 保留服务返回的根因列表。
      vector<err_reason> root_cause;
      // 外层类型决定能否把重复创建视为成功。
      string type;
      // 原因文本供报告未接受的错误。
      string reason;
      // 记录远端指出的索引名称。
      string index;

      // 同时解码根因和当前层的错误字段。
      void decode_json(JSONObj *obj) {
        JSONDecoder::decode_json("root_cause", root_cause, obj);
        JSONDecoder::decode_json("type", type, obj);
        JSONDecoder::decode_json("reason", reason, obj);
        JSONDecoder::decode_json("index", index, obj);
      }
    } error;

    // 从响应顶层取出错误对象供建索引协程判断。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("error", error, obj);
    }
  } err_response;
};

// 把依赖服务版本的建索引操作排在探测之后。
class RGWElasticInitConfigCBCR : public RGWCoroutine {
  // 两个子协程使用同一同步上下文。
  RGWDataSyncCtx *sc;
  // 保留环境指针，子请求从上下文获取服务。
  RGWDataSyncEnv *sync_env;
  // 探测写入的版本经共享配置交给建索引步骤。
  ElasticConfigRef conf;

public:
  // 在首次构建同步映射前绑定本实例。
  RGWElasticInitConfigCBCR(RGWDataSyncCtx *_sc,
                          ElasticConfigRef _conf) : RGWCoroutine(_sc->cct),
                                                    sc(_sc), sync_env(_sc->env),
                                                    conf(_conf) {}
  // 串行执行两个阶段，任一阶段失败都终止初始化。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {

      // 等待版本写入配置后才能选择字段表示。
      yield call(new RGWElasticGetESInfoCBCR(sc, conf));

      // 探测失败时不提交创建请求。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }

      // 利用已探测版本提交索引布局和映射。
      yield call(new RGWElasticPutIndexCBCR(sc, conf));
      // 未被接受的创建错误会阻止本次全量初始化继续。
      if (retcode < 0) {
          return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }

};

// 源端属性到齐后把元数据写入目标索引。
class RGWElasticHandleRemoteObjCBCR : public RGWStatRemoteObjCBCR {
  // 保存同步管道，源桶用于查询，目标桶用于组织文档。
  rgw_bucket_sync_pipe sync_pipe;
  // 共享连接和已确定的索引路径。
  ElasticConfigRef conf;
  // 保留事件代次作为文档字段。
  uint64_t versioned_epoch;
public:
  // 将源桶和对象键交给回调基类，同时复制目标信息。
  RGWElasticHandleRemoteObjCBCR(RGWDataSyncCtx *_sc,
                          rgw_bucket_sync_pipe& _sync_pipe, rgw_obj_key& _key,
                          ElasticConfigRef _conf, uint64_t _versioned_epoch) : RGWStatRemoteObjCBCR(_sc, _sync_pipe.info.source_bs.bucket, _key),
                                                                               sync_pipe(_sync_pipe), conf(_conf),
                                                                               versioned_epoch(_versioned_epoch) {}
  // 组装文档并等待搜索服务应答。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      ldpp_dout(dpp, 10) << ": stat of remote obj: z=" << sc->source_zone
                               << " b=" << sync_pipe.info.source_bs.bucket << " k=" << key
                               << " size=" << size << " mtime=" << mtime << dendl;

      yield {
        // 用目标桶实例号定位文档，使同键重放落到相同路径。
        string path = conf->get_obj_path(sync_pipe.dest_bucket_info, key);
        // 文档构造会移走回调的属性集合。
        es_obj_metadata doc(sync_env->cct, conf, sync_pipe.dest_bucket_info, key, mtime, size, attrs, versioned_epoch);

        // 构造写协程时即编码局部文档，随后等待请求应答，不等待搜索刷新。
        call(new RGWPutRESTResourceCR<es_obj_metadata, int>(sync_env->cct, conf->conn.get(),
                                                            sync_env->http_manager,
                                                            path, nullptr /* params */,
                                                            &(conf->default_headers),
                                                            doc, nullptr /* result */));

      }
      // 仅完成阶段的 -ERR_INTERNAL_ERROR 可由写协程重发，最多尝试 20 次，最终错误交给查询父协程。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }
};

// 先查源端属性，再为该事件生成索引回调。
class RGWElasticHandleRemoteObjCR : public RGWCallStatRemoteObjCR {
  // 管道副本跨越远端查询，保留目标桶配置。
  rgw_bucket_sync_pipe sync_pipe;
  // 从查询到写入期间共用搜索配置。
  ElasticConfigRef conf;
  // 查询结果不提供日志代次，需从事件单独携带。
  uint64_t versioned_epoch;
public:
  // 查询使用源桶，后续回调再取管道中的目标桶。
  RGWElasticHandleRemoteObjCR(RGWDataSyncCtx *_sc,
                        rgw_bucket_sync_pipe& _sync_pipe, rgw_obj_key& _key,
                        ElasticConfigRef _conf, uint64_t _versioned_epoch) : RGWCallStatRemoteObjCR(_sc, _sync_pipe.info.source_bs.bucket, _key),
                                                           sync_pipe(_sync_pipe),
                                                           conf(_conf), versioned_epoch(_versioned_epoch) {
  }

  ~RGWElasticHandleRemoteObjCR() override {}

  // 仅在查询成功后分配文档写入协程。
  RGWStatRemoteObjCBCR *allocate_callback() override {
    return new RGWElasticHandleRemoteObjCBCR(sc, sync_pipe, key, conf, versioned_epoch);
  }
};

// 按文档标识删除索引项，无需再次读取源对象。
class RGWElasticRemoveRemoteObjCBCR : public RGWCoroutine {
  // 同步上下文标识事件来源。
  RGWDataSyncCtx *sc;
  // 删除请求使用环境提供的网络管理器。
  RGWDataSyncEnv *sync_env;
  // 管道中的目标桶决定文档所属实例。
  rgw_bucket_sync_pipe sync_pipe;
  // 保留键的版本部分以定位对应文档。
  rgw_obj_key key;
  // 事件时间仅供日志使用，删除请求未附时间条件。
  ceph::real_time mtime;
  // 通过共享配置复用路径规则和连接。
  ElasticConfigRef conf;
public:
  // 复制删除事件参数，允许调用者在等待期间保留自己的状态。
  RGWElasticRemoveRemoteObjCBCR(RGWDataSyncCtx *_sc,
                          rgw_bucket_sync_pipe& _sync_pipe, rgw_obj_key& _key, const ceph::real_time& _mtime,
                          ElasticConfigRef _conf) : RGWCoroutine(_sc->cct), sc(_sc), sync_env(_sc->env),
                                                        sync_pipe(_sync_pipe), key(_key),
                                                        mtime(_mtime), conf(_conf) {}
  // 按写入时的路径规则发送删除请求。
  int operate(const DoutPrefixProvider *dpp) override {
    reenter(this) {
      ldpp_dout(dpp, 10) << ": remove remote obj: z=" << sc->source_zone
                               << " b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " mtime=" << mtime << dendl;
      yield {
        // 用目标桶和版本键重建同一文档路径。
        string path = conf->get_obj_path(sync_pipe.dest_bucket_info, key);

        // 此调用只传连接和路径，未显式传入配置中的默认请求头。
        call(new RGWDeleteRESTResourceCR(sync_env->cct, conf->conn.get(),
                                         sync_env->http_manager,
                                         path, nullptr /* params */));
      }
      // 此处原样返回删除错误，桶同步驱动收到 -ENOENT 后仍可完成该条目。
      if (retcode < 0) {
        return set_cr_error(retcode);
      }
      return set_cr_done();
    }
    return 0;
  }

};

// 将数据同步事件转换成索引初始化、文档写入和文档删除。
class RGWElasticDataSyncModule : public RGWDataSyncModule {
  // 实例与各个在途协程共享一个配置对象。
  ElasticConfigRef conf;
public:
  // 在处理器创建时解析端点和过滤策略。
  RGWElasticDataSyncModule(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config) : conf(std::make_shared<ElasticConfig>()) {
    conf->init(cct, config);
  }
  ~RGWElasticDataSyncModule() override {}

  // 取得同步实例号后再结合域名确定路径。
  void init(RGWDataSyncCtx *sc, uint64_t instance_id) override {
    conf->init_instance(sc->env->svc->zone->get_realm(), instance_id);
  }

  // 处于构建全量映射阶段就探测版本并尝试建索引，重入该阶段时索引可能已存在。
  RGWCoroutine *init_sync(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc) override {
    ldpp_dout(dpp, 5) << conf->id << ": init" << dendl;
    return new RGWElasticInitConfigCBCR(sc, conf);
  }

  // 恢复到同步阶段时只重新探测版本，不补建索引，探测失败会阻止本轮启动分片。
  RGWCoroutine *start_sync(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc) override {
    ldpp_dout(dpp, 5) << conf->id << ": start_sync" << dendl;
    // try to get elastic search version
    return new RGWElasticGetESInfoCBCR(sc, conf);
  }

  // 先检查目标桶策略，再决定是否查询源端。
  RGWCoroutine *sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, std::optional<uint64_t> versioned_epoch, const rgw_zone_set_entry& source_trace_entry, rgw_zone_set *zones_trace) override {
    ldpp_dout(dpp, 10) << conf->id << ": sync_object: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " versioned_epoch=" << versioned_epoch.value_or(0) << dendl;
    // 任一名单未通过就返回空任务，不访问源对象或索引。
    if (!conf->should_handle_operation(sync_pipe.dest_bucket_info)) {
      ldpp_dout(dpp, 10) << conf->id << ": skipping operation (bucket not approved)" << dendl;
      return nullptr;
    }
    // 缺省版本代次以零写入文档。
    return new RGWElasticHandleRemoteObjCR(sc, sync_pipe, key, conf, versioned_epoch.value_or(0));
  }
  // 删除事件按键定位索引项，无需构造版本代次条件。
  RGWCoroutine *remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override {
    /* versioned and versioned epoch params are useless in the elasticsearch backend case */
    ldpp_dout(dpp, 10) << conf->id << ": rm_object: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " mtime=" << mtime << " versioned=" << versioned << " versioned_epoch=" << versioned_epoch << dendl;
    // 与写入使用相同的目标桶筛选，未通过时不会删除旧文档。
    if (!conf->should_handle_operation(sync_pipe.dest_bucket_info)) {
      ldpp_dout(dpp, 10) << conf->id << ": skipping operation (bucket not approved)" << dendl;
      return nullptr;
    }
    // 只有通过筛选才创建远端删除协程。
    return new RGWElasticRemoveRemoteObjCBCR(sc, sync_pipe, key, mtime, conf);
  }
  // 删除标记事件返回空任务，不复用普通删除路径。
  RGWCoroutine *create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime,
                                     rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override {
    ldpp_dout(dpp, 10) << conf->id << ": create_delete_marker: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " mtime=" << mtime
                            << " versioned=" << versioned << " versioned_epoch=" << versioned_epoch << dendl;
    ldpp_dout(dpp, 10) << conf->id << ": skipping operation (not handled)" << dendl;
    // 空任务使调用栈返回成功，索引中不会因此创建删除标记。
    return NULL;
  }
  // 连接所有权保留在配置中。
  RGWRESTConn *get_rest_conn() {
    return conf->conn.get();
  }

  // 对外提供当前实例的索引根路径。
  string get_index_path() {
    return conf->get_index_path();
  }

  // 让查询请求复用同步配置中的头表。
  map<string, string>& get_request_headers() {
    return conf->get_request_headers();
  }
};

// 为每个模块实例创建独占的索引处理器。
RGWElasticSyncModuleInstance::RGWElasticSyncModuleInstance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config)
{
  data_handler = std::unique_ptr<RGWElasticDataSyncModule>(new RGWElasticDataSyncModule(dpp, cct, config));
}

// 向数据同步框架借出实例内部的处理器。
RGWDataSyncModule *RGWElasticSyncModuleInstance::get_data_handler()
{
  return data_handler.get();
}

// 供元数据搜索入口使用同一远端连接。
RGWRESTConn *RGWElasticSyncModuleInstance::get_rest_conn()
{
  return data_handler->get_rest_conn();
}

// 搜索入口在此路径后追加查询资源名。
string RGWElasticSyncModuleInstance::get_index_path() {
  return data_handler->get_index_path();
}

// 返回引用以便查询路径读取默认头和可选认证信息。
map<string, string>& RGWElasticSyncModuleInstance::get_request_headers() {
  return data_handler->get_request_headers();
}

// 按协议决定是否接管原请求管理器。
RGWRESTMgr *RGWElasticSyncModuleInstance::get_rest_filter(int dialect, RGWRESTMgr *orig) {
  // 其他协议原样返回，所有权不变。
  if (dialect != RGW_REST_S3) {
    return orig;
  }
  // S3 分支释放原管理器，交回元数据搜索实现。
  delete orig;
  return new RGWRESTMgr_MDSearch_S3();
}

// 工厂创建本地实例，端点可用性留到同步初始化时探测。
int RGWElasticSyncModule::create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) {
  ldpp_dout(dpp, -1)
      << "WARNING: The Elasticsearch sync module is "
         "deprecated in Vampire and will be removed in the X release of Ceph."
      << dendl;
  string endpoint = config["endpoint"];
  // 通过共享引用交付实例，弃用提示不阻止创建。
  instance->reset(new RGWElasticSyncModuleInstance(dpp, cct, config));
  return 0;
}

