// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include "include/encoding.h"
#include "include/expected.hpp"
#include "rgw_arn.h"
#include "common/async/yield_context.h"
#include <boost/algorithm/string/predicate.hpp>
#include "lancedb.h"

namespace ceph {
class Formatter;
}
class JSONObj;
class JSONParser;
class DoutPrefixProvider;

namespace arrow {
class Array;
}

namespace rgw::sal {
class Bucket;
class Driver;
class User;
}

namespace rgw::s3vector {

// 表级距离约定同时用于索引描述和后台向量索引配置。
enum class DistanceMetric {
  // 缺少或无法识别表属性时保留未知状态。
  UNKNOWN,
  // 以余弦距离比较方向。
  COSINE,
  // 欧氏距离映射到后端 L2。
  EUCLIDEAN,
};

// 过滤列允许三种标量及其同类型列表。
enum class FilterableMetadataType {
  // 字符串列以 UTF-8 保存。
  STRING,
  // 元数据数字使用双精度，区别于向量分量。
  NUMBER,
  // 布尔列保存单个真假值。
  BOOLEAN,
  // 每行可有不同数量的字符串。
  STRING_LIST,
  // 数字列表的元素同样使用双精度。
  NUMBER_LIST,
  // 布尔列表按行组织多个真假值。
  BOOLEAN_LIST,
};

// 单个可过滤键的声明对应一列 Arrow 字段。
struct filterable_metadata_key_t {
  // 同时作为 JSON 键名和表列名。
  std::string name;
  // 缺省类型为字符串，影响写入转换和查询过滤。
  FilterableMetadataType type = FilterableMetadataType::STRING;
  // 为真时缺字段会使写入失败，建表时该列不可空。
  bool must_exist = false;

  // 输出键名、协议类型及必填约束。
  void dump(ceph::Formatter* f) const;
  // 解析必填名称并拒绝不支持的类型文本。
  void decode_json(JSONObj* obj);
};

// Backend type for S3 Vector storage
// 服务端选择向量数据库的访问方式。
enum class BackendType {
  // 在配置目录下按限定桶名建连。
  LOCAL, // Local filesystem storage (default)
  // 由内部提供者经 SAL 访问对象。
  RGW    // RGW Storage Abstraction Layer (internal)
};

// Convert string to backend type (case-insensitive)
// Returns 0 on success, -EINVAL for unrecognized values
// 忽略大小写解析后端，失败时不改写输出参数。
inline int get_backend_type(const std::string& str, BackendType& type) {
  // 本地模式无需 RGW 对象提供者。
  if (boost::iequals(str, "local")) {
    type = BackendType::LOCAL;
    return 0;
  }
  // RGW 模式还需为具体桶确定数据位置。
  if (boost::iequals(str, "rgw")) {
    type = BackendType::RGW;
    return 0;
  }
  // 配置拼写错误不能静默切换到本地目录。
  return -EINVAL;
}

// Helper functions to check backend type
// 判断是否使用本地数据库路径。
inline bool is_local_backend(BackendType type) {
  return type == BackendType::LOCAL;
}

// 判断建连时是否需要注册 RGW 提供者。
inline bool is_rgw_backend(BackendType type) {
  return type == BackendType::RGW;
}

// the namespace of a vector bucket. the name of a vector bucket is unique in the
// account that owns it, or in the tenant of its owner when the owner does not
// belong to an account
// 分开保存桶的所有者范围和普通 S3 桶所在租户。
struct bucket_namespace_t {
  // the tenant of the owner. with the RGW backend, this is also the tenant of
  // the backing S3 bucket
  // 访问同名普通桶时始终使用此租户。
  std::string tenant;
  // the ID of the account that owns the vector bucket. empty when the owner
  // does not belong to an account
  // 非空时优先用于区分同租户下的不同账号。
  std::string account;

  // the ID of the account when there is one, and the tenant otherwise.
  // this is the "account" of the ARNs of the vector bucket, and the "tenant"
  // of its metadata key
  // 返回对象内的账号或租户引用，供 ARN 和向量桶元数据共用。
  const std::string& name() const {
    return account.empty() ? tenant : account;
  }
};

// Where the LanceDB data of a vector bucket is stored, when the backend is "rgw".
// The choice is made when the vector bucket is created (from the
// rgw_s3vector_data_s3_bucket option) and then recorded on the bucket as an
// immutable attribute; it never changes afterwards.
// RGW 数据位置在创建时确定，后续从桶属性恢复。
enum class StorageMode {
  // 数据对象走向量桶入口。
  VECTOR_BUCKET,  // store the data inside the vector bucket itself (default)
  // 数据对象走同名普通桶入口。
  S3_BUCKET, // store the data in a same-name S3 bucket
};

// Values persisted in the bucket attribute.
// 原生向量桶模式的持久化拼写。
constexpr const char* storage_mode_vector = "vector_bucket";
// 普通桶承载模式的持久化拼写。
constexpr const char* storage_mode_s3 = "s3_bucket";

// 写入桶属性时使用约定文本，避免依赖枚举序号。
inline const char* to_string(StorageMode mode) {
  return mode == StorageMode::S3_BUCKET ? storage_mode_s3 : storage_mode_vector;
}

// Convert string to storage mode. Returns 0 on success, -EINVAL otherwise.
// 解析已有桶属性，只有两种已知文本可以确定数据位置。
inline int get_storage_mode(const std::string& str, StorageMode& mode) {
  // 原生模式按向量桶命名空间查找对象。
  if (boost::iequals(str, storage_mode_vector)) {
    mode = StorageMode::VECTOR_BUCKET;
    return 0;
  }
  // 普通桶模式按租户访问同名桶。
  if (boost::iequals(str, storage_mode_s3)) {
    mode = StorageMode::S3_BUCKET;
    return 0;
  }
  // 未知属性直接失败，不能套用创建默认值。
  return -EINVAL;
}

// 仅 RGW 后端用此判断区分原生存储和需要另查普通桶权限的路径。
inline bool uses_vector_bucket_storage(StorageMode mode) {
  return mode == StorageMode::VECTOR_BUCKET;
}

// Server-resolved settings, separate from the REST request representation.
// 服务端解析的执行配置，客户端 JSON 不能直接指定数据位置。
struct BackendConfig {
  // 决定连接本地目录还是 RGW 对象存储。
  BackendType backend_type;
  // Unset for requests without a target bucket, such as ListVectorBuckets.
  // 无单桶目标时可为空，面向具体桶的操作入口会检查它。
  std::optional<StorageMode> storage_mode;
};

// Internal execution input. Only rest_config participates in JSON decoding/dumping.
// 将协议请求和服务端解析结果合并后交给执行函数。
template<typename RestConfig>
struct VectorBucketConfig {
  // 只有这部分接受请求体解码。
  RestConfig rest_config;
  // 上层在执行前填充后端类型与适用的桶模式。
  BackendConfig backend_config{};
};

// Resolve from loaded metadata, or the creation default when bucket is null.
// 已加载的桶必须有合法属性，传空指针才读取创建默认值。
int get_bucket_storage_mode(const DoutPrefixProvider* dpp,
    rgw::sal::Bucket* bucket, StorageMode& mode);

// Read the immutable storage mode. Before creation, use the configured default.
// Metadata read errors and invalid attributes are returned to the caller.
// 以所有者范围查桶，仅查无此桶时回退到创建配置。
int get_bucket_storage_mode(const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver, const bucket_namespace_t& ns,
    const std::string& vector_bucket_name, StorageMode& mode, optional_yield y);

// Create a LanceDB session with RGW provider. The namespace is the owner
// account/tenant for native vector storage, or the tenant for S3 backing storage.
// use_vector_bucket selects the entrypoint namespace of the object operations.
// 为指定命名空间和桶入口创建会话，失败返回空指针，成功后由调用方管理句柄。
LanceDBSession* create_rgw_session(const DoutPrefixProvider* dpp,
    rgw::sal::Driver* driver,
    const std::string& tenant,
    bool use_vector_bucket,
    const void* options = nullptr);

/*
  {
    "dataType": "string",
    "dimension": number,
    "distanceMetric": "string",
    "indexName": "string",
    "metadataConfiguration": {
      "nonFilterableMetadataKeys": [ "string" ]
    },
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 描述新索引的向量格式和元数据约束。
struct create_index_t {
  // 请求只接受 float32 元素。
  std::string data_type;
  // 每条向量的分量数，决定定长列表宽度。
  unsigned int dimension; /* 1 - 4096 */
  // 建表后另存为表属性的距离类型。
  DistanceMetric distance_metric;
  // 同一桶内用此名称创建 LanceDB 表。
  std::string index_name;
  // 禁止出现在过滤条件中的键，另存为表级 JSON。
  std::vector<std::string> non_filterable_metadata_keys;
  // 需要从每行元数据提取为独立列的声明。
  std::vector<filterable_metadata_key_t> filterable_metadata_keys;
  // 按 ARN 定位桶时保留区域与账号信息。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 从名称或资源段取得的实际桶名。
  std::string vector_bucket_name;

  // 将向量格式和两组键声明写回协议结构。
  void dump(ceph::Formatter* f) const;
  // 检查类型、维度和距离，声明间冲突留给创建阶段。
  void decode_json(JSONObj* obj);
};

// 创建索引成功后返回的资源标识。
struct create_index_reply_t {
  // 包含桶路径和新索引名的完整 ARN。
  std::string index_arn;

  // 将资源标识写入响应对象。
  void dump(ceph::Formatter* f) const;
};

/*
  {
    "vectorBucketName": "string"
  }
*/
// 新建向量桶只需指定桶名。
struct create_vector_bucket_t {
  // 最终命名空间由 REST 层结合身份确定。
  std::string vector_bucket_name;

  // 输出创建请求中的直接名称。
  void dump(ceph::Formatter* f) const;
  // 要求提供名称并检查长度。
  void decode_json(JSONObj* obj);
};

// 创建成功后供其他操作引用的桶标识。
struct create_vector_bucket_reply_t {
  // 由区域、所有者范围及桶名构成的 ARN。
  std::string vector_bucket_arn;

  // 输出新桶的完整资源标识。
  void dump(ceph::Formatter* f) const;
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
  }
*/
// 删除整张索引表所需的定位信息。
struct delete_index_t {
  // 可一次提供桶和索引路径的资源标识。
  boost::optional<rgw::ARN> index_arn;
  // 传给删表接口的表名。
  std::string index_name;
  // 决定在哪个数据库执行删除。
  std::string vector_bucket_name;

  // 输出索引 ARN 或名称对。
  void dump(ceph::Formatter* f) const;
  // 将两种删除目标表示解析为名称对。
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 删除向量桶时提供的资源定位参数。
struct delete_vector_bucket_t {
  // 显式指定资源时保留其所有者范围。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 用于加载待删除的向量桶。
  std::string vector_bucket_name;

  // 只输出一种桶定位形式。
  void dump(ceph::Formatter* f) const;
  // 对桶名和 ARN 做互斥及长度检查。
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 移除策略只需指定目标桶。
struct delete_vector_bucket_policy_t {
  // 可选资源标识供上层解析策略所属范围。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 指定要移除策略属性的向量桶。
  std::string vector_bucket_name;

  // 输出删除策略所需的桶标识。
  void dump(ceph::Formatter* f) const;
  // 从直接名称或 ARN 提取策略目标。
  void decode_json(JSONObj* obj);
};

// 向量分量按维度顺序连续保存为单精度数。
using VectorData = std::vector<float>;
/*
  {
    "distance": "float",
    "key": "string",
    "data": {"float32": ["float"]},
    "metadata": {}
  }
*/
// 按键读取、列举和近邻查询共用的单行响应。
struct vector_item_t {
  // 未设置时省略距离，零值仍是有效结果。
  std::optional<float> distance;
  // 所有投影都返回的向量标识。
  std::string key;
  // 只有请求分量的读取路径才建立此数组。
  std::optional<VectorData> data;
  // 保存完整元数据文本，空串时不输出该字段。
  std::string metadata; // JSON string

  // 按可选值是否存在决定具体输出字段。
  void dump(ceph::Formatter* f) const;
};

// 供 REST 校验失败响应逐项定位请求问题。
struct validation_error_t {
  // 指向请求字段，数组下标从零开始。
  std::string path;
  // 说明违反的约束及必要的实际值。
  std::string message;
};

// 单条向量的元数据文本最多四十 KiB。
inline constexpr size_t max_metadata_size = 40*1024;
// 单个元数据对象最多五十个字段。
inline constexpr size_t max_metadata_keys = 50;

// the vectors of a PutVectors request, as the arrow arrays that are written
// to the index. the arrays are filled directly from the payload of the request.
// the schema of the index is not known when the payload is parsed, so:
// - the values of all the vectors are held in one flat array, that is turned
//   into a list of vectors (without copying) once the dimension is known
// - the filterable metadata columns are extracted from the metadata array
// the vectors that follow a vector of a different dimension are not added to the arrays
// 解析阶段暂存列数组，开表后再按实际模式组装记录批次。
struct put_vectors_data_t {
  // 字符串键按请求中成功入列的行排列。
  std::shared_ptr<arrow::Array> keys;     // strings
  // 所有行共用扁平浮点数组，按维度切分后无需逐行复制。
  std::shared_ptr<arrow::Array> values;   // floats, "dimension" values per vector
  // 与键列一一对应，缺少元数据的行标记为空值。
  std::shared_ptr<arrow::Array> metadata; // JSON strings, null when there is no metadata
  // the number of vectors in the request
  // 包含超限或发现维度异常后只计数的向量。
  size_t num_vectors = 0;
  // the number of vectors in the arrays
  // 仅统计各列都成功追加的行，可能小于请求总数。
  size_t num_rows = 0;
  // the dimension of the first vector, all other vectors must match it
  // 初始零表示尚未由首条有效向量确定宽度。
  size_t dimension = 0;
  // the index and dimension of the first vector that does not match
  // 保存首个异宽向量的零基位置及实际分量数，开表后据此报错。
  std::optional<std::pair<size_t, size_t>> dimension_mismatch;
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string",
    "vectors": [
      {
        "key": "string",
        "data": {"float32": ["float"]},
        "metadata": {}
      }
    ]
  }
*/
// 批量写入使用专用解析器，避免再遍历整份 JSON 对象树。
struct put_vectors_t {
  // 可选索引标识供上层解析目标命名空间。
  boost::optional<rgw::ARN> index_arn;
  // 用于打开待合并的索引表。
  std::string index_name;
  // 由请求直接给出或从索引路径拆出。
  std::string vector_bucket_name;
  // 请求持有批次数据直到备用栈写入返回。
  put_vectors_data_t data;
};

// parse the JSON payload of a PutVectors request (implemented in rgw_s3vector_parse.cc).
// the payload has a fixed structure, anything else is rejected with -EINVAL.
// the parsing stops at the first invalid vector, with -EINVAL and a validation error.
// in this case, fields of the request that follow the vectors are not read.
// the number of vectors, and their dimension, are verified by put_vectors()
// REST 在资源授权前解析载荷，遇到非法向量时可按错误列表回包，此时可能尚未读到桶名。
int parse_put_vectors(const DoutPrefixProvider* dpp, std::string_view payload, put_vectors_t& request,
    std::vector<validation_error_t>& errors);

// set the names of the index and its vector bucket from the fields of a
// request: either the ARN of the index, or the names of both.
// returns -EINVAL if they are invalid
// 对专用解析器提取的文本应用通用索引规则，失败返回负错误码。
int resolve_index_name(const DoutPrefixProvider* dpp, const std::string& str_arn,
    std::string& vector_bucket_name, std::string& index_name, boost::optional<rgw::ARN>& arn);

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
    "keys": ["string"],
    "returnData": boolean,
    "returnMetadata": boolean,
  }
*/
// 通过一组键读取同一索引内的向量。
struct get_vectors_t {
  // 若提供资源路径则从中解析两个名称。
  boost::optional<rgw::ARN> index_arn;
  // 作为键集合查询的目标表。
  std::string index_name;
  // 限定目标表所属的向量数据库。
  std::string vector_bucket_name;
  // 单次请求一至一百个键。
  std::vector<std::string> keys;
  // 默认省略向量分量以减少列读取。
  bool return_data = false;
  // 独立控制是否读取完整元数据。
  bool return_metadata = false;

  // 输出键集合和投影选项。
  void dump(ceph::Formatter* f) const;
  // 校验目标、键数量及各键字节长度。
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectors": [vector_item_t]
  }
*/
// 保存按键条件实际命中的行。
struct get_vectors_reply_t {
  // 由查询批次顺序决定结果位置。
  std::vector<vector_item_t> vectors;

  // 将命中项逐行写入向量数组。
  void dump(ceph::Formatter* f) const;
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string",
    "maxResults": number,
    "nextToken": "string",
    "returnData": boolean,
    "returnMetadata": boolean,
    "segmentCount": number,
    "segmentIndex": number
  }
*/
// 按行偏移分页扫描单张向量表。
struct list_vectors_t {
  // 可选的完整索引路径。
  boost::optional<rgw::ARN> index_arn;
  // 用于打开分页查询的目标表。
  std::string index_name;
  // 标明在哪个桶中列举向量。
  std::string vector_bucket_name;
  // 省略页长时最多取五百行。
  static constexpr unsigned int default_max_results = 500;
  // 实际请求页长允许一至一千行。
  unsigned int max_results = default_max_results;
  // 从字符串令牌解出的跳过行数，零表示首页。
  unsigned int offset = 0; // from nextToken
  // 开启时额外投影定长向量列。
  bool return_data = false;
  // 开启时额外投影元数据文本列。
  bool return_metadata = false;
  // 零表示未指定，当前最多允许一段。
  unsigned int segment_count = 0;
  // 唯一支持的分段下标为零。
  unsigned int segment_index = 0;

  // 输出行偏移及已指定的分段信息。
  void dump(ceph::Formatter* f) const;
  // 校验页长和分段限制，并将令牌转为行偏移。
  void decode_json(JSONObj* obj);
};

/*
  {
    "nextToken": "string",
    "vectors": [vector_item_t]
  }
*/
// 一页向量与继续扫描所需的位置。
struct list_vectors_reply_t {
  // 仍有后续行时保存下一行偏移的十进制文本。
  std::string next_token;
  // 实际返回行数用于推进偏移。
  std::vector<vector_item_t> vectors;

  // 末页省略令牌，向量数组始终输出。
  void dump(ceph::Formatter* f) const;
};

/*
  {
    "maxResults": number,
    "nextToken": "string",
    "prefix": "string"
  }
*/
// 在用户范围内列桶，无需预选单桶存储模式。
struct list_vector_buckets_t {
  // 省略页长时采用五百个桶。
  static constexpr unsigned int default_max_results = 500;
  // 单次列桶数限制在一至五百之间。
  unsigned int max_results = default_max_results;
  // REST 层据此确定起始标记。
  std::string next_token;
  // 用于缩小名称范围并排除边界处不匹配的桶。
  std::string prefix;

  // 序列化桶列表分页条件。
  void dump(ceph::Formatter* f) const;
  // 检查页长以及标记和前缀的字节上限。
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 获取单个向量桶的请求标识。
struct get_vector_bucket_t {
  // 提供 ARN 时可指定目标所有者范围。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 供上层查找桶元数据的名称。
  std::string vector_bucket_name;

  // 还原查询时使用的桶标识形式。
  void dump(ceph::Formatter* f) const;
  // 将桶资源路径归一为名称。
  void decode_json(JSONObj* obj);
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
  }
*/
// 获取单个索引的结构与创建属性。
struct get_index_t {
  // 显式 ARN 可直接用于成功响应。
  boost::optional<rgw::ARN> index_arn;
  // 决定读取哪张表的结构。
  std::string index_name;
  // 决定在哪个数据库开表。
  std::string vector_bucket_name;

  // 输出完整标识或桶名与索引名。
  void dump(ceph::Formatter* f) const;
  // 解析索引路径并校验两个名称。
  void decode_json(JSONObj* obj);
};

/*
  {
    "index": {
      "creationTime": number,
      "dataType": "string",
      "dimension": number,
      "distanceMetric": "string",
      "indexArn": "string",
      "indexName": "string",
      "metadataConfiguration": {
         "nonFilterableMetadataKeys": [ "string" ]
      },
      "vectorBucketName": "string"
    }
  }
 */
// 从表结构、属性和版本列表还原的索引描述。
struct get_index_reply_t {
  // 首个返回版本的时间戳，单位为秒，取不到时为零。
  unsigned int creation_time;
  // 当前固定返回单精度浮点格式。
  std::string data_type;
  // 从定长数据列读出的每行分量数。
  unsigned int dimension; /* 1 - 4096 */
  // 表属性不可用时可为未知。
  DistanceMetric distance_metric;
  // 沿用请求 ARN 或由区域和名称补齐。
  std::string index_arn;
  // 与后端表名对应的索引名称。
  std::string index_name;
  // 从独立表属性恢复的禁止过滤键。
  std::vector<std::string> non_filterable_metadata_keys;
  // 从用户列类型和可空性恢复的声明。
  std::vector<filterable_metadata_key_t> filterable_metadata_keys;
  // 索引资源路径中的桶名。
  std::string vector_bucket_name;

  // 将索引描述封装到响应的 index 对象。
  void dump(ceph::Formatter* f) const;
};

// 查询表内向量索引的覆盖情况。
struct get_index_stats_t {
  // 承载向量索引的表名。
  std::string index_name;
  // 指向表所属的向量桶。
  std::string vector_bucket_name;
  // 可替代名称对提供完整路径。
  boost::optional<rgw::ARN> index_arn;

  // 输出解析后的两个名称。
  void dump(ceph::Formatter* f) const;
  // 允许按 ARN 或名称对定位统计目标。
  void decode_json(JSONObj* obj);
};

// 已建立的向量索引覆盖范围及其分段情况。
struct get_index_stats_reply_t {
  // 已被向量索引覆盖的行数。
  size_t num_indexed_rows = 0;
  // 尚未覆盖的行数，无向量索引时取全表行数。
  size_t num_unindexed_rows = 0;
  // 由后端索引数量字段取得的分段数。
  unsigned int num_index_segments = 0;

  // 将三项计数写入索引统计对象。
  void dump(ceph::Formatter* f) const;
};

// 表存在但内部向量索引缺失时仍可返回未索引行数。
int get_index_stats(const VectorBucketConfig<get_index_stats_t>& operation, rgw::sal::Driver* driver, const rgw::sal::User* user, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_index_stats_reply_t& reply);

/*
  {
    "maxResults": number,
    "nextToken": "string",
    "prefix": "string",
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 在指定向量桶内按表名游标列举索引。
struct list_indexes_t {
  // 未指定页长时扫描五百个名称。
  static constexpr unsigned int default_max_results = 500;
  // 限制前缀过滤前检查的名称数。
  unsigned int max_results = default_max_results;
  // 下一次从该表名之后继续。
  std::string next_token;
  // 在本页候选表名中匹配的前缀。
  std::string prefix;
  // 上层补齐后用于生成每项摘要的 ARN。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 提供数据库连接目标。
  std::string vector_bucket_name;

  // 输出分页条件及桶的资源标识。
  void dump(ceph::Formatter* f) const;
  // 同时检查分页边界并解析目标桶。
  void decode_json(JSONObj* obj);
};

/*
  {
     "creationTime": number,
     "indexArn": "string",
     "indexName": "string",
     "vectorBucketName": "string"
  }
 */
// 列表中单张表的简要资源信息。
struct index_summary_t {
  // 以秒为单位，开表或读取时间失败时保留零。
  unsigned int creation_time;
  // 由桶 ARN 的区域和账号加上表名生成。
  std::string index_arn;
  // 当前匹配前缀的表名。
  std::string index_name;
  // 摘要所属的向量桶。
  std::string vector_bucket_name;

  // 输出时间及三个资源定位字段。
  void dump(ceph::Formatter* f) const;
  // 从摘要对象读取时间和标识。
  void decode_json(JSONObj* obj);
};

/*
  {
    "indexes": [
      {
         "creationTime": number,
         "indexArn": "string",
         "indexName": "string",
         "vectorBucketName": "string"
      }
    ],
    "nextToken": "string"
  }
*/
// 单页匹配摘要和后端扫描进度。
struct list_indexes_reply_t {
  // 只收录通过前缀过滤的候选项。
  std::vector<index_summary_t> indexes;
  // 记录过滤前的页末表名，空结果也可能有令牌。
  std::string next_token;

  // 输出摘要数组和非空续查标记。
  void dump(ceph::Formatter* f) const;
};

/*
  {
    "policy": "string",
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 更新向量桶策略所需的正文和目标。
struct put_vector_bucket_policy_t {
  // 经初步 JSON 语法检查的策略字符串。
  std::string policy;
  // 以资源标识指定策略作用范围。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 实际写入策略属性的桶名。
  std::string vector_bucket_name;

  // 输出策略文本和一种桶标识。
  void dump(ceph::Formatter* f) const;
  // 拒绝空策略与不能解析的 JSON 文本。
  void decode_json(JSONObj* obj);
};

/*
  {
    "vectorBucketArn": "string",
    "vectorBucketName": "string"
  }
*/
// 读取桶策略时使用的目标信息。
struct get_vector_bucket_policy_t {
  // 可携带所有者范围的桶标识。
  boost::optional<rgw::ARN> vector_bucket_arn;
  // 供 REST 层查找策略属性的桶名。
  std::string vector_bucket_name;

  // 序列化策略读取目标。
  void dump(ceph::Formatter* f) const;
  // 解出桶名并保留可选 ARN。
  void decode_json(JSONObj* obj);
};

/*
  {
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
    "keys": ["string"],
  }
*/
// 从单个索引中删除给定键集合对应的行。
struct delete_vectors_t {
  // 可由索引资源段同时定位桶和表。
  boost::optional<rgw::ARN> index_arn;
  // 待删除行所在的表。
  std::string index_name;
  // 限定删除操作的数据库范围。
  std::string vector_bucket_name;
  // 每次最多五百个键，数量也用于后台通知。
  std::vector<std::string> keys;

  // 输出删除范围和键集合。
  void dump(ceph::Formatter* f) const;
  // 拒绝空集合、超限批次或非法长度的键。
  void decode_json(JSONObj* obj);
};

/*
  {
    "filter": {},
    "indexArn": "string",
    "indexName": "string",
    "vectorBucketName": "string"
    "queryVector": {"float32": [float]},
    "returnDistance": boolean,
    "returnMetadata": boolean,
    "topK": number,
    "postFiltering": boolean,
  }
*/
// 描述近邻搜索的目标、候选数量和过滤方式。
struct query_vectors_t {
  // REST 层将非空过滤文本另行解析后交给查询。
  std::string filter;
  // 可替代名称对的索引资源标识。
  boost::optional<rgw::ARN> index_arn;
  // 用于读取表结构和执行搜索。
  std::string index_name;
  // 决定使用哪个桶的会话。
  std::string vector_bucket_name;
  // 分量数必须与数据列的定长宽度相符。
  VectorData query_vector;
  // 请求返回距离，后过滤裁剪也可能临时读取距离。
  bool return_distance = false;
  // 控制响应是否带元数据，后过滤仍可在内部读取该列。
  bool return_metadata = false;
  // 请求的最近邻数，允许一至一万。
  unsigned int top_k;
  // 开启时不给过滤构造器提供独立列声明，改对候选元数据求值。
  bool post_filtering = false;
  bool explain_plan = false;
  bool explain_only = false;

  // 输出查询分量、过滤选项和近邻上限。
  void dump(ceph::Formatter* f) const;
  // 拒绝空查询向量及越界的近邻数量。
  void decode_json(JSONObj* obj);
};

/*
{
  "distanceMetric": "string",
  "vectors": [vector_item_t]
}
*/

// 保存经过过滤及必要裁剪后的近邻结果。
struct query_vectors_reply_t {
  // 取自索引的距离属性，读取失败时为未知。
  DistanceMetric distance_metric;
  // 匹配不足时可少于请求的近邻数。
  std::vector<vector_item_t> vectors;
  std::optional<std::string> query_plan;

  // 将距离名称和各命中行编码为查询响应。
  void dump(ceph::Formatter* f) const;
};

// 用区域、账号或租户及两级资源路径构造索引 ARN。
inline rgw::ARN index_arn(const std::string& zonegroup, const std::string& account, const std::string& vector_bucket_name, std::string_view index_name) {
  return rgw::ARN(rgw::Partition::aws,
      rgw::Service::s3vectors,
      zonegroup,
      account,
      fmt::format("bucket/{}/index/{}", vector_bucket_name, index_name)
    );
}

// 桶 ARN 只包含桶资源段，供上层定位与鉴权。
inline rgw::ARN vector_bucket_arn(const std::string& zonegroup, const std::string& account, const std::string& vector_bucket_name) {
  return rgw::ARN(rgw::Partition::aws,
      rgw::Service::s3vectors,
      zonegroup,
      account,
      fmt::format("bucket/{}", vector_bucket_name)
    );
}

// names of the internal columns of the index table. all of them start with an
// underscore, which is why a metadata key name may not start with one
// 合并、按键查找及删除共用的字符串列。
inline constexpr const char* key_field = "_key";
// 定长单精度向量列，宽度在建表时确定。
inline constexpr const char* data_field = "_data";
// 表内向量索引名，与协议层的索引表名不同。
inline constexpr const char* vector_index_name = "_data_idx";
// 保存完整元数据供响应及后过滤读取。
inline constexpr const char* metadata_field = "_metadata";
// 近邻查询生成的距离列。
inline constexpr const char* distance_field = "_distance";

// maximum length of a metadata key name declared at CreateIndex
// 声明时按字符串字节数限制键名长度。
inline constexpr size_t max_metadata_key_name_length = 63;

// existing and future internal columns (and only them) must start with underscore
// 保留此前缀以便从表结构排除所有内部列。
inline constexpr char internal_column_prefix = '_';

// 只检查起始字符，后续位置的下划线不受限制。
inline bool is_internal_column(const std::string& name) {
  return name.starts_with(internal_column_prefix);
}

// a column name handed to datafusion is parsed as a SQL identifier, so an
// unquoted name is lowercased and stripped of its surrounding whitespace, and a
// name wrapped in quotes or backticks is unwrapped. in such a case the column
// names won't match the filter expression.
// this is needed only for filterable metadata keys. keys of the
// metadata JSON document are treated as string literals
// 为过滤列生成带双引号的标识符，保留大小写及首尾空白。
inline std::string quote_column_name(const std::string& name) {
  std::string quoted;
  // 先为原名和外层引号预留空间。
  quoted.reserve(name.size() + 2);
  quoted += '"';
  // 逐字节复制名称，内部双引号写两次以保留字面含义。
  for (const auto c : name) {
    // an interior double quote is escaped by doubling it
    if (c == '"') quoted += '"';
    quoted += c;
  }
  // 补齐末尾引号后交给列表达式构造方。
  quoted += '"';
  return quoted;
}

// the result of validating a metadata key name: either valid, or the reason it
// is not. the reason is a string literal with no subject, so that the caller
// could prefix it with the name as it appears in its own context
// 成功不带值，失败借用静态原因文本供调用方拼接字段路径。
using key_name_validation = tl::expected<void, std::string_view>;

// 将不含具体键名的原因包装成失败结果。
inline key_name_validation invalid_key_name(std::string_view reason) {
  return tl::make_unexpected(reason);
}

// validate the name of a metadata key
// 检查写入字段和创建声明共用的命名限制。
inline key_name_validation validate_metadata_key_name(const std::string& name) {
  // 键名至少要有一个字节。
  if (name.empty()) {
    return invalid_key_name("must not be empty");
  }
  // 防止用户字段与内部列共用保留前缀。
  if (is_internal_column(name)) {
    static_assert(internal_column_prefix == '_', "keep the message below in step with the prefix");
    return invalid_key_name("must not start with '_'");
  }
  // 禁止在键名中包含点号。
  if (name.find('.') != std::string::npos) {
    return invalid_key_name("must not contain '.'");
  }
  return {};
}

// validate the name of a metadata key that is declared at CreateIndex, in either
// filterableMetadataKeys or nonFilterableMetadataKeys
// 对建索引时显式声明的两组键追加长度与字符限制。
inline key_name_validation validate_declared_metadata_key_name(const std::string& name) {
  // 先返回通用规则遇到的首个错误。
  if (const auto result = validate_metadata_key_name(name); !result) {
    return result;
  }
  // 按字节比较，恰好六十三字节仍允许。
  if (name.size() > max_metadata_key_name_length) {
    static_assert(max_metadata_key_name_length == 63, "keep the message below in step with the limit");
    return invalid_key_name("must not exceed 63 characters");
  }
  // 声明中还要拒绝反引号。
  if (name.find('`') != std::string::npos) {
    return invalid_key_name("must not contain a backtick (`)");
  }
  return {};
}

// 创建表、键索引和属性，字段问题经错误列表返回。
int create_index(const VectorBucketConfig<create_index_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, std::vector<validation_error_t>& errors);
// 只验证连接和列举能力，调用方在 RGW 原生模式下先建桶，其他模式下验证成功后才建桶。
int create_vector_bucket(const VectorBucketConfig<create_vector_bucket_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y);
// 删除指定索引表，明确缺失时返回资源不存在。
int delete_index(const VectorBucketConfig<delete_index_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y);
// 禁止清空时有表即返回 -ENOTEMPTY，允许清空时逐表删除，中途失败不恢复已删表。
int remove_indexes(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const bucket_namespace_t& ns, const std::string& vector_bucket_name, bool delete_indexes, optional_yield y);
// 此入口仅记录请求，实际策略移除由 REST 操作完成。
int delete_vector_bucket_policy(const delete_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y);
// 开表后按实际维度校验整批向量，合并成功无需等待后台索引重建。
int put_vectors(const VectorBucketConfig<put_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, std::vector<validation_error_t>& errors);
// 仅返回匹配给定键集合的行和请求的列。
int get_vectors(const VectorBucketConfig<get_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_vectors_reply_t& reply);
// 按行偏移取页，依据实际返回数生成续查令牌。
int list_vectors(const VectorBucketConfig<list_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, list_vectors_reply_t& reply);
// 读取表结构和属性，缺少请求 ARN 时用传入区域补齐。
int get_index(const VectorBucketConfig<get_index_t>& operation, const std::string& region, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_index_reply_t& reply);
// 按表名续查并在当前页内过滤前缀。
int list_indexes(const VectorBucketConfig<list_indexes_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, list_indexes_reply_t& reply);
// 策略写入接口声明，实际属性更新路径见 REST 层。
int put_vector_bucket_policy(const put_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y);
// 策略读取接口声明，实际属性查找路径见 REST 层。
int get_vector_bucket_policy(const get_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y);
// 对匹配键集合的行执行条件删除。
int delete_vectors(const VectorBucketConfig<delete_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y);
// 接收上层已解析的过滤对象，分别执行列过滤和候选行过滤。
int query_vectors(const VectorBucketConfig<query_vectors_t>& operation, std::optional<JSONParser>& filter, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, query_vectors_reply_t& reply, std::vector<validation_error_t>& errors);


// utility functions used by the background manager
// 创建独立短连接，空指针时从结果参数取得错误码。
LanceDBConnection* connect(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const bucket_namespace_t& ns, const std::string& vector_bucket_name, const BackendConfig& backend_config, int& result);
// 此声明未带后端配置参数，文件内的列举路径调用带配置的重载。
LanceDBTable* open_table(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver, const bucket_namespace_t& ns, const std::string& vector_bucket_name, const std::string& index_name, int& result);
// 表属性缺失或读取失败时返回未知距离。
DistanceMetric get_distance_metric(const LanceDBTable* table, DoutPrefixProvider* dpp);
// 将余弦映射到对应后端类型，欧氏和未知均映射为 L2。
LanceDBDistanceType to_lancedb_distance(DistanceMetric metric);

}

