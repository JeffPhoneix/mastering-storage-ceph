// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_sync_module_es.h"
#include "rgw_sync_module_es_rest.h"
#include "rgw_es_query.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_sal_rados.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 从每条命中的源文档还原对象信息，返回结果时不再逐个读取源桶。
struct es_index_obj_response {
  // 桶名随命中返回，跨桶检索时用于区分同名对象。
  string bucket;
  // 名称和版本实例共同标识命中的对象版本。
  rgw_obj_key key;
  // 版本纪元与实例字符串分别输出，初值为零。
  uint64_t versioned_epoch{0};
  // 保存索引中的所有者标识和显示名。
  ACLOwner owner;
  // 索引写入时收集所有者和获读权限的用户，响应不逐项输出这份集合。
  set<string> read_permissions;

  // 汇集源文档中嵌套在元数据字段下的标准属性和自定义属性。
  struct {
    // 对象大小以字节计，输出时保持整数。
    uint64_t size{0};
    // 将索引中的修改时间转成网关时间类型供统一格式化。
    ceph::real_time mtime;
    // 响应层再为实体标签补双引号。
    string etag;
    // 保存索引记录的媒体类型。
    string content_type;
    // 存储类别沿用命中时的文档值。
    string storage_class;
    // 按属性名保存字符串，后续按键序输出。
    map<string, string> custom_str;
    // 整数属性保留有符号数值，避免按文本输出。
    map<string, int64_t> custom_int;
    // 日期属性保留原字符串，与修改时间的转换路径不同。
    map<string, string> custom_date;

    // 三种自定义数组共用名称和值的结构，模板参数决定值的解码类型。
    template <class T>
    struct _custom_entry {
      // 用名称作为对应类型映射中的键。
      string name;
      // 值类型由所属数组决定。
      T value;
      // 从单个数组元素取出属性名及其对应值。
      void decode_json(JSONObj *obj) {
        JSONDecoder::decode_json("name", name, obj);
        JSONDecoder::decode_json("value", value, obj);
      }
    };

    // 先解码标准属性，再把三类自定义条目分别归并到映射。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("size", size, obj);
      string mtime_str;
      // 修改时间先按字符串读取，交给时间解析函数转换。
      JSONDecoder::decode_json("mtime", mtime_str, obj);
      // 此处没有检查时间转换返回值。
      parse_time(mtime_str.c_str(), &mtime);
      // 依次取出响应中需要原样保留的标签、内容类型和存储类别。
      JSONDecoder::decode_json("etag", etag, obj);
      JSONDecoder::decode_json("content_type", content_type, obj);
      JSONDecoder::decode_json("storage_class", storage_class, obj);
      list<_custom_entry<string> > str_entries;
      // 将字符串属性数组解码到临时列表。
      JSONDecoder::decode_json("custom-string", str_entries, obj);
      // 同一类型内名称重复时，后读到的值覆盖先前的值。
      for (auto& e : str_entries) {
        custom_str[e.name] = e.value;
      }
      list<_custom_entry<int64_t> > int_entries;
      // 按整数类型解码，供响应层直接输出数值。
      JSONDecoder::decode_json("custom-int", int_entries, obj);
      // 整数属性独立归并，不覆盖同名字符串属性。
      for (auto& e : int_entries) {
        custom_int[e.name] = e.value;
      }
      list<_custom_entry<string> > date_entries;
      // 日期列表按文本接收，不对日期再次换算。
      JSONDecoder::decode_json("custom-date", date_entries, obj);
      // 日期属性按名称去重后单独保留。
      for (auto& e : date_entries) {
        custom_date[e.name] = e.value;
      }
    }
  } meta;

  // 解开源文档顶层字段，把对象标识与嵌套属性合并为一条结果。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("bucket", bucket, obj);
    // 将名称和实例分别写入同一个对象键。
    JSONDecoder::decode_json("name", key.name, obj);
    JSONDecoder::decode_json("instance", key.instance, obj);
    JSONDecoder::decode_json("versioned_epoch", versioned_epoch, obj);
    // 从同一份文档读取权限与所有者，身份过滤已在查询阶段施加。
    JSONDecoder::decode_json("permissions", read_permissions, obj);
    JSONDecoder::decode_json("owner", owner, obj);
    // 递归解码标准元数据和自定义数组。
    JSONDecoder::decode_json("meta", meta, obj);
  }
};

// 搜索响应同时携带执行统计与命中页，分页判断只使用当前页。
struct es_search_response {
  // 后端报告的查询耗时以毫秒计。
  uint32_t took;
  // 记录后端超时标志，本操作没有据此单独返回错误。
  bool timed_out;
  // 分片统计与实际命中数分开解码。
  struct {
    // 参与查询的分片总数。
    uint32_t total;
    // 成功执行查询的分片数。
    uint32_t successful;
    // 失败分片数不会直接改变本操作的返回码。
    uint32_t failed;
    // 分别读取分片总数和成功、失败计数。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("total", total, obj);
      JSONDecoder::decode_json("successful", successful, obj);
      JSONDecoder::decode_json("failed", failed, obj);
    }
  } shards;
  // 每条命中同时携带搜索引擎的文档标识和网关写入的源文档。
  struct obj_hit {
    // 命中所在的索引名。
    string index;
    // 后端返回的文档类型。
    string type;
    // 后端文档标识与对象键分开存放。
    string id;
    // double score
    // 对象响应的内容取自此源文档。
    es_index_obj_response source;
    // 先读取命中外层标识，再交由对象解码器读取源文档。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("_index", index, obj);
      JSONDecoder::decode_json("_type", type, obj);
      JSONDecoder::decode_json("_id", id, obj);
      JSONDecoder::decode_json("_source", source, obj);
    }
  };
  // 外层命中对象包含总数和本次请求截取的列表。
  struct {
    // 命中总数按整数接收，不用于推算下一页。
    uint32_t total;
    // double max_score;
    // 维持后端返回的命中次序。
    list<obj_hit> hits;
    // 分别解码总量与当前页，忽略评分。
    void decode_json(JSONObj *obj) {
      JSONDecoder::decode_json("total", total, obj);
      // JSONDecoder::decode_json("max_score", max_score, obj);
      JSONDecoder::decode_json("hits", hits, obj);
    }
  } hits;
  // 在根节点分派执行统计、分片统计及命中对象的解码。
  void decode_json(JSONObj *obj) {
    JSONDecoder::decode_json("took", took, obj);
    JSONDecoder::decode_json("timed_out", timed_out, obj);
    JSONDecoder::decode_json("_shards", shards, obj);
    JSONDecoder::decode_json("hits", hits, obj);
  }
};

// 将客户端搜索表达式与服务端附加条件编译为索引查询。
class RGWMetadataSearchOp : public RGWOp {
  // 在请求结束前持有模块，保证借用的连接及配置仍有效。
  RGWSyncModuleInstanceRef sync_module_ref;
  // 此指针依赖搜索模块安装的专用请求管理器来保证具体类型。
  RGWElasticSyncModuleInstance *es_module;
protected:
  // 保存客户端提交的查询文本。
  string expression;
  // 协议层指定自定义元数据字段的识别前缀。
  string custom_prefix;
#define MAX_KEYS_DEFAULT 100
  // 缺省每页请求一百条命中。
  uint64_t max_keys{MAX_KEYS_DEFAULT};
  // 保留客户端偏移原文供查询和响应回显。
  string marker_str;
  // 数值偏移用于判断是否传递起点和计算下一页。
  uint64_t marker{0};
  // 下一页起点按请求页长预先计算。
  string next_marker;
  // 返回页达到请求上限时置位。
  bool is_truncated{false};
  // 编译器写入的错误说明可随请求错误返回。
  string err;

  // 解码后的命中列表保留到发送响应阶段。
  es_search_response response;

public:
  // 先复制共享引用，再从该引用借用具体实例。
  RGWMetadataSearchOp(const RGWSyncModuleInstanceRef& sync_module) : sync_module_ref(sync_module) {
    es_module = static_cast<RGWElasticSyncModuleInstance *>(sync_module_ref.get());
  }

  // 此阶段直接放行，普通用户的读取范围在执行时通过索引条件限定。
  int verify_permission(optional_yield) override {
    return 0;
  }
  // 派生类负责把协议参数转换为查询及分页状态。
  virtual int get_params() = 0;
  // 执行搜索前沿用桶和对象操作的公共准备流程。
  void pre_exec() override;
  // 查询模块配置的索引，结果或错误留给响应阶段。
  void execute(optional_yield y) override;

  // 为请求统计标识元数据检索操作。
  const char* name() const override { return "metadata_search"; }
  // 用独立操作类型区分搜索与普通对象读取。
  virtual RGWOpType get_type() override { return RGW_OP_METADATA_SEARCH; }
  // 按读操作参与网关操作掩码检查。
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 搜索请求也执行网关通用的桶对象前置步骤。
void RGWMetadataSearchOp::pre_exec()
{
  // 按请求需要发送继续响应，再输出请求状态中的桶信息。
  rgw_bucket_object_pre_exec(s);
}

// 编译、发送并解码本页查询，各阶段失败均保留操作返回码。
void RGWMetadataSearchOp::execute(optional_yield y)
{
  // 先校验分页参数，失败时不发起后端请求。
  op_ret = get_params();
  if (op_ret < 0)
    return;

  // 将服务端限定范围的条件与用户表达式分开构造。
  list<pair<string, string> > conds;

  // 仅系统用户免加读取主体条件。
  if (!s->user->get_info().system) {
    // 以当前用户标识匹配索引中的可读主体。
    conds.push_back(make_pair("permissions", s->user->get_id().to_str()));
  }

  // 桶级搜索再限定桶名，未指定桶名时不加此条件。
  if (!s->bucket_name.empty()) {
    conds.push_back(make_pair("bucket", s->bucket_name));
  }

  // 编译器逐个用逻辑与连接附加条件和用户表达式，用户表达式不能放宽范围。
  ESQueryCompiler es_query(expression, &conds, custom_prefix);
  
  // 按大小写不敏感的别名表把协议字段映射到实际文档路径。
  static map<string, string, ltstr_nocase> aliases = {
                                  { "bucket", "bucket" }, /* forces lowercase */
                                  { "name", "name" },
                                  { "key", "name" },
                                  { "instance", "instance" },
                                  { "etag", "meta.etag" },
                                  { "size", "meta.size" },
                                  { "mtime", "meta.mtime" },
                                  { "lastmodified", "meta.mtime" },
                                  { "last_modified", "meta.mtime" },
                                  { "contenttype", "meta.content_type" },
                                  { "content_type", "meta.content_type" },
                                  { "storageclass", "meta.storage_class" },
                                  { "storage_class", "meta.storage_class" },
  };
  // 允许对象键名等别名引用同一索引字段。
  es_query.set_field_aliases(&aliases);

  // 为标准字段指定比较类型，大小和时间需要不同于字符串的转换。
  static map<string, ESEntityTypeMap::EntityType> generic_map = { {"bucket", ESEntityTypeMap::ES_ENTITY_STR},
                                                           {"name", ESEntityTypeMap::ES_ENTITY_STR},
                                                           {"instance", ESEntityTypeMap::ES_ENTITY_STR},
                                                           {"permissions", ESEntityTypeMap::ES_ENTITY_STR},
                                                           {"meta.etag", ESEntityTypeMap::ES_ENTITY_STR},
                                                           {"meta.content_type", ESEntityTypeMap::ES_ENTITY_STR},
                                                           {"meta.mtime", ESEntityTypeMap::ES_ENTITY_DATE},
                                                           {"meta.size", ESEntityTypeMap::ES_ENTITY_INT},
                                                           {"meta.storage_class", ESEntityTypeMap::ES_ENTITY_STR} };
  ESEntityTypeMap gm(generic_map);
  // 编译期间借用本次请求栈上的类型映射。
  es_query.set_generic_type_map(&gm);

  // 权限字段只供服务端附加条件使用，限制客户端直接查询。
  static set<string> restricted_fields = { {"permissions"} };
  es_query.set_restricted_fields(&restricted_fields);

  map<string, ESEntityTypeMap::EntityType> custom_map;
  // 逐项读取桶的搜索配置，确定各自定义属性的比较类型。
  for (auto& i : s->bucket->get_info().mdsearch_config) {
    custom_map[i.first] = (ESEntityTypeMap::EntityType)i.second;
  }

  ESEntityTypeMap em(custom_map);
  // 自定义字段另用一张类型表，避免混入标准字段命名空间。
  es_query.set_custom_type_map(&em);

  // 生成查询前检查表达式，并保留编译器给出的错误详情。
  bool valid = es_query.compile(&err);
  // 编译失败按无效请求返回，跳过连接访问。
  if (!valid) {
    ldpp_dout(this, 10) << "invalid query, failed generating request json" << dendl;
    op_ret = -EINVAL;
    return;
  }

  JSONFormatter f;
  // 将编译结果写入搜索请求的正文。
  encode_json("root", es_query, &f);

  // 借用同步模块访问索引所用的连接。
  RGWRESTConn *conn = es_module->get_rest_conn();

  bufferlist in;
  bufferlist out;

  stringstream ss;

  // 将格式化结果转入请求缓冲区，响应使用独立缓冲区。
  f.flush(ss);
  in.append(ss.str());

  // 在实例配置的索引路径下访问搜索接口。
  string resource = es_module->get_index_path() + "/_search";
  param_vec_t params;
  static constexpr int BUFSIZE = 32;
  char buf[BUFSIZE];
  // 将页长转成十进制查询参数。
  snprintf(buf, sizeof(buf), "%lld", (long long)max_keys);
  params.push_back(param_pair_t("size", buf));
  // 数值起点为零时沿用后端默认偏移，否则传入原始文本。
  if (marker > 0) {
    params.push_back(param_pair_t("from", marker_str.c_str()));
  }
  ldpp_dout(this, 20) << "sending request to elasticsearch, payload=" << string(in.c_str(), in.length()) << dendl;
  // 复用模块配置的请求头。
  auto& extra_headers = es_module->get_request_headers();
  // 携带查询正文读取资源，允许通过调用方提供的上下文让出执行。
  op_ret = conn->get_resource(s, resource, &params, &extra_headers,
                              out, &in, nullptr, y);
  // 请求失败时直接传播连接返回码，不尝试解释响应正文。
  if (op_ret < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to fetch resource (r=" << resource << ", ret=" << op_ret << ")" << dendl;
    return;
  }

  ldpp_dout(this, 20) << "response: " << string(out.c_str(), out.length()) << dendl;

  JSONParser jparser;
  // 先检查整个响应是否能解析成合法的文档。
  if (!jparser.parse(out.c_str(), out.length())) {
    ldpp_dout(this, 0) << "ERROR: failed to parse elasticsearch response" << dendl;
    op_ret = -EINVAL;
    return;
  }

  try {
    // 按搜索响应结构解码各级命中及源字段。
    decode_json_obj(response, &jparser);
  // 字段解码抛错同样映射为无效参数，避免发送部分结果。
  } catch (const JSONDecoder::err& e) {
    ldpp_dout(this, 0) << "ERROR: failed to decode JSON input: " << e.what() << dendl;
    op_ret = -EINVAL;
    return;
  }

}

// 在搜索操作上实现请求参数读取与对象列表响应。
class RGWMetadataSearch_ObjStore_S3 : public RGWMetadataSearchOp {
public:
  // 约定客户端以对象元数据请求头的前缀引用自定义属性。
  explicit RGWMetadataSearch_ObjStore_S3(const RGWSyncModuleInstanceRef& _sync_module) : RGWMetadataSearchOp(_sync_module) {
    custom_prefix = "x-amz-meta-";
  }

  // 将分页参数解释为搜索结果中的数值偏移和请求条数。
  int get_params() override {
    // 查询内容留给表达式编译器校验。
    expression = s->info.args.get("query");
    bool exists;
    string max_keys_str = s->info.args.get("max-keys", &exists);
#define MAX_KEYS_MAX 10000
    // 只有显式指定页长才覆盖缺省值。
    if (exists) {
      string err;
      // 先按十进制有符号数解析，再赋给无符号页长。
      max_keys = strict_strtoll(max_keys_str.c_str(), 10, &err);
      // 数字转换失败直接拒绝请求。
      if (!err.empty()) {
        return -EINVAL;
      }
      // 超限时截到一万条，转换为无符号大数的负值也会落入此分支。
      if (max_keys > MAX_KEYS_MAX) {
        max_keys = MAX_KEYS_MAX;
      }
    }
    // 保存偏移原文，以便响应回显本页起点。
    marker_str = s->info.args.get("marker", &exists);
    // 缺省起点保持为零，显式传值时才进行数值转换。
    if (exists) {
      string err;
      marker = strict_strtoll(marker_str.c_str(), 10, &err);
      // 此处只检查转换错误，没有额外判断偏移是否为负。
      if (!err.empty()) {
        return -EINVAL;
      }
    }
    // 下一页偏移按本页起点加请求条数计算，与最后一条对象键无关。
    uint64_t nm = marker + max_keys;
    static constexpr int BUFSIZE = 32;
    char buf[BUFSIZE];
    // 将偏移转换成响应使用的十进制字符串。
    snprintf(buf, sizeof(buf), "%lld", (long long)nm);
    next_marker = buf;
    return 0;
  }
  // 先发送状态和头部，成功后再逐条输出当前页。
  void send_response() override {
    // 把操作错误及可用的查询错误详情交给公共响应逻辑。
    if (op_ret) {
      s->err.message = err;
      set_req_state_err(s, op_ret);
    }
    // 通过网关统一的错误映射生成响应状态。
    dump_errno(s);
    end_header(s, this, "application/xml");

    // 失败路径到头部为止，不输出对象集合。
    if (op_ret < 0) {
      return;
    }

    // 满页就提示可能还有结果，即使恰好是最后一页也会给出下一页起点。
    is_truncated = (response.hits.hits.size() >= max_keys);

    s->formatter->open_object_section("SearchMetadataResponse");
    // 回显请求传入的偏移文本，未传时为空串。
    s->formatter->dump_string("Marker", marker_str);
    s->formatter->dump_string("IsTruncated", (is_truncated ? "true" : "false"));
    // 只有被判为截断的页才附加下次请求的偏移。
    if (is_truncated) {
      s->formatter->dump_string("NextMarker", next_marker);
    }
    // 仅在这种输出格式下为各条记录增加显式数组容器。
    if (s->format == RGWFormat::JSON) {
      s->formatter->open_array_section("Objects");
    }
    // 按返回顺序逐条展开源文档，跳过搜索引擎自身的文档标识。
    for (auto& i : response.hits.hits) {
      s->formatter->open_object_section("Contents");
      es_index_obj_response& e = i.source;
      s->formatter->dump_string("Bucket", e.bucket);
      s->formatter->dump_string("Key", e.key.name);
      // 空实例以字面字符串“null”表示。
      string instance = (!e.key.instance.empty() ? e.key.instance : "null");
      s->formatter->dump_string("Instance", instance.c_str());
      s->formatter->dump_int("VersionedEpoch", e.versioned_epoch);
      // 修改时间按网关格式输出，大小按字节输出。
      dump_time(s, "LastModified", e.meta.mtime);
      s->formatter->dump_int("Size", e.meta.size);
      // 为响应中的实体标签加上双引号。
      s->formatter->dump_format("ETag", "\"%s\"", e.meta.etag.c_str());
      s->formatter->dump_string("ContentType", e.meta.content_type.c_str());
      s->formatter->dump_string("StorageClass", e.meta.storage_class.c_str());
      // 使用命中文档记录的所有者生成归属信息。
      dump_owner(s, e.owner.id, e.owner.display_name);
      // 把三类自定义属性放入同一个响应数组。
      s->formatter->open_array_section("CustomMetadata");
      // 先按名称顺序输出文本属性。
      for (auto& m : e.meta.custom_str) {
        s->formatter->open_object_section("Entry");
        s->formatter->dump_string("Name", m.first.c_str());
        s->formatter->dump_string("Value", m.second);
        s->formatter->close_section();
      }
      // 整数项使用数值输出接口，保留原类型。
      for (auto& m : e.meta.custom_int) {
        s->formatter->open_object_section("Entry");
        s->formatter->dump_string("Name", m.first.c_str());
        s->formatter->dump_int("Value", m.second);
        s->formatter->close_section();
      }
      // 日期项按索引返回的文本输出。
      for (auto& m : e.meta.custom_date) {
        s->formatter->open_object_section("Entry");
        s->formatter->dump_string("Name", m.first.c_str());
        s->formatter->dump_string("Value", m.second);
        s->formatter->close_section();
      }
      s->formatter->close_section();
      // 每条记录的自定义属性写完后刷新已生成的内容。
      rgw_flush_formatter(s, s->formatter);
      s->formatter->close_section();
    };
    // 只关闭前面显式打开的对象数组。
    if (s->format == RGWFormat::JSON) {
      s->formatter->close_section();
    }
    s->formatter->close_section();
   // 发送剩余闭合内容并重置格式化器。
   rgw_flush_formatter_and_reset(s, s->formatter);
  }
};

// 专用处理器按查询参数区分执行检索与查看桶搜索配置。
class RGWHandler_REST_MDSearch_S3 : public RGWHandler_REST_S3 {
protected:
  // 同时带有两种参数时优先执行查询。
  RGWOp *op_get() override {
    if (s->info.args.exists("query")) {
      // 从驱动取得当前模块引用，交给操作对象持有。
      return new RGWMetadataSearch_ObjStore_S3(driver->get_sync_module());
    }
    // 读取搜索配置要求网址中给出桶名。
    if (!s->init_state.url_bucket.empty() &&
        s->info.args.exists("mdsearch")) {
      return new RGWGetBucketMetaSearch_ObjStore_S3;
    }
    // 缺少支持的参数组合时不创建操作。
    return nullptr;
  }
  // 此处理器不为仅取头部的请求分配操作。
  RGWOp *op_head() override {
    return nullptr;
  }
  // 提交请求也不进入元数据搜索流程。
  RGWOp *op_post() override {
    return nullptr;
  }
public:
  // 继承对象存储协议处理器的认证策略。
  explicit RGWHandler_REST_MDSearch_S3(const rgw::auth::StrategyRegistry& auth_registry) : RGWHandler_REST_S3(auth_registry) {}
  virtual ~RGWHandler_REST_MDSearch_S3() {}
};


// 从请求头解析资源层级，再决定是否安装搜索处理器。
RGWHandler_REST* RGWRESTMgr_MDSearch_S3::get_handler(rgw::sal::Driver* driver,
						     req_state* const s,
                                                     const rgw::auth::StrategyRegistry& auth_registry,
                                                     const std::string& frontend_prefix)
{
  // 沿用对象存储协议的请求头解析逻辑，默认响应格式为 XML。
  int ret =
    RGWHandler_REST_S3::init_from_header(driver, s,
					RGWFormat::XML, true);
  // 初始化出错时终止分派。
  if (ret < 0) {
    return nullptr;
  }

  // 只支持服务级或桶级查询，拒绝带对象键的路径。
  if (!s->object->empty()) {
    return nullptr;
  }

  // 将带认证策略的处理器交给请求框架管理。
  RGWHandler_REST *handler = new RGWHandler_REST_MDSearch_S3(auth_registry);

  ldpp_dout(s, 20) << __func__ << " handler=" << typeid(*handler).name()
		    << dendl;
  return handler;
}

