// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

// parsing of the JSON payload of the s3vector PutVectors request.
// the payload holds the vectors, and may be large. so, it is parsed in a single
// pass into the arrow arrays that are written to the index, without building a
// tree of JSON objects, or keeping an intermediate representation of all the vectors.
// the payload is read by glaze, according to the fields of the structures below.
// each vector is read into a structure that is reused, and from it added to the arrays.
// a payload that is not valid JSON, or does not have the structure of the request,
// fails the parsing. vectors that are invalid in any other way are kept as
// validation errors, to be sent to the client.

#include "rgw_s3vector.h"
#include "common/dout.h"
#include "common/ceph_context.h"
#include <arrow/api.h>
#include <fmt/format.h>
#include <glaze/json.hpp>
#include <algorithm>

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3vector {

namespace {

  // nothing may follow the JSON that is read, and there is no need for a null after it.
  // the metadata of a vector, and the values of the fields of the metadata, are skipped
  // and kept as is. by default, glaze only verifies the structure of what it skips,
  // here it is verified to be valid JSON
  // 按请求体给出的长度解析，同时校验暂时只保留原文的元数据。
  struct json_opts_t : glz::opts {
    // 跳过字段值的对象构造时仍检查其 JSON 语法。
    bool validate_skipped = true;
    // 完整请求后只允许空白，防止遗漏第二段内容。
    bool validate_trailing_whitespace = true;
  };
  // 输入视图有明确长度，末尾无需额外可读的零字节。
  constexpr json_opts_t json_opts{{.null_terminated = false}};

  // the structures below are read by glaze, according to the fields that are listed in
  // their "glaze" structure. a field that is missing from the JSON is left as is, an unknown
  // field is an error, and when a field is repeated the last one is used.

  // 限定向量数据对象可识别的坐标格式。
  struct vector_data_t {
    // 连续保存当前向量的各维值，元素数就是本行维度。
    std::vector<float> float32;

    // 把协议中的数据类型名绑定到浮点数组。
    struct glaze {
      static constexpr auto value = glz::object("float32", &vector_data_t::float32);
    };
  };

  // a vector: {"key": "string", "data": {"float32": [float, ...]}, "metadata": {...}}
  // fields may come in any order. the metadata is optional, it is either a JSON object,
  // or a string that holds a JSON object, and is read as is
  // 当前元素的临时表示只需存活到这一行追加完成。
  struct vector_t {
    // 向量键用于后端按键插入或更新。
    std::string key;
    // 坐标与键分开收集，后续按固定维度组装行。
    vector_data_t data;
    // 借用请求体中的原始片段，缺失时视图为空。
    glz::raw_json_view metadata;

    // 按字段名取值，使元数据可以先于键和坐标出现。
    struct glaze {
      static constexpr auto value = glz::object(
          "key", &vector_t::key,
          "data", &vector_t::data,
          "metadata", &vector_t::metadata);
    };
  };

  // the top level fields of the metadata of a vector, without parsing their values
  // 保留各次出现的顶层键，便于发现重复名而不覆盖前值。
  using metadata_fields_t = std::vector<std::pair<std::string, glz::raw_json_view>>;

  // reads a vector, and adds it to the arrays. a single one is used for all of the vectors
  // 全批共享一个读取器，以同一组列构造器接收每个元素。
  struct vector_reader_t {
    // 借用请求结果和错误列表，向量上限在开始读取前确定。
    vector_reader_t(put_vectors_data_t& _data, std::vector<validation_error_t>& _errors, size_t _max_vectors) :
      data(_data), errors(_errors), max_vectors(_max_vectors) {}
    // set the arrays in the result of the parsing. returns false on failure
    // 依次封存三列，任一列失败都由外层丢弃整批结果。
    bool finish() {
      // 键和元数据每行各一项，坐标列则按维度平铺。
      return keys.Finish(&data.keys).ok() &&
        values.Finish(&data.values).ok() &&
        metadata.Finish(&data.metadata).ok();
    }

  private:
    // the result of the parsing, other than the arrays
    // 计数和维度在读取过程中直接更新到请求对象。
    put_vectors_data_t& data;
    // the validation error of the first invalid vector
    // 外层凭字段路径生成校验回包，清空向量数据时仍保留错误。
    std::vector<validation_error_t>& errors;
    // 限制实际追加的向量数，超额部分仍参与请求总数统计。
    const size_t max_vectors;
    // the builders of the arrays that are filled while parsing
    // 每个完整行需要一个向量键。
    arrow::StringBuilder keys;
    // 连续追加各行坐标，稍后由索引维度确定行边界。
    arrow::FloatBuilder values;
    // 可选元数据缺失时也要占一个空值位置。
    arrow::StringBuilder metadata;
    // the vector that was read
    // 移动接收本轮元素，下一轮覆盖它之前已完成列追加。
    vector_t vector;
    // objects that are reused between the vectors, to avoid allocations
    // 保存解除外层字符串转义后的元数据，供字段视图借用。
    std::string metadata_str;
    // 暂存当前对象的字段名及原始值，逐项做约束检查。
    metadata_fields_t metadata_fields;

    // called by glaze with a vector that it read, and only if reading it did not fail.
    // vectors that are over the maximum, or follow a vector of a different dimension,
    // are only counted. returning false stops the parsing
    // 每读完一个结构合法的向量就回调一次，返回值控制是否继续读。
    bool vector_read(vector_t&& _vector) {
      // 先接管本行的字符串和坐标，避免另做一份向量副本。
      vector = std::move(_vector);
      // 达到上限或已发现维度冲突就短路，继续读取但不再向三列追加。
      const bool added = data.num_vectors >= max_vectors || data.dimension_mismatch || add_vector();
      // 计数发生在校验之后，出错回报使用递增前的零基下标。
      ++data.num_vectors;
      return added;
    }

    // add a validation error
    // 把出错字段和原因一起交给操作层，供响应中的字段列表使用。
    void add_error(std::string path, std::string message) {
      errors.push_back({std::move(path), std::move(message)});
    }

    // verify the vector that was read, and add it to the arrays.
    // the first vector sets the dimension, the other vectors must match it.
    // returns false if the vector is invalid, after adding a validation error,
    // or on failure to add to the arrays
    // 先校验当前行，三列全部追加成功才增加可用行数。
    bool add_vector() {
      // 此时计数只包含先前读过的元素。
      const auto vi = data.num_vectors;
      const auto& vector_values = vector.data.float32;
      // 未提供键和显式空键都会落入同一字段错误。
      if (vector.key.empty()) {
        add_error(fmt::format("vectors[{}].key", vi), "must not be empty");
        return false;
      }
      // 坐标数组缺失或为空时无法确定有效维度。
      if (vector_values.empty()) {
        add_error(fmt::format("vectors[{}].data", vi), "missing data");
        return false;
      }
      // 以首个非空坐标数组建立批内基准，尚未读取索引定义。
      if (data.dimension == 0) {
        data.dimension = vector_values.size();
      } else if (vector_values.size() != data.dimension) {
        // 只记录首个偏离基准的行，等后端确定索引维度再判断应报告哪一行。
        // reported once the dimension of the index is known, so the parsing goes on
        data.dimension_mismatch.emplace(vi, vector_values.size());
        // 让解析继续，以便后续总数检查仍能看到全部向量。
        return true;
      }
      // 依次追加坐标、键和元数据，中途失败可能已有部分列写入。
      if (!values.AppendValues(vector_values.data(), vector_values.size()).ok() ||
          !keys.Append(vector.key).ok() ||
          !add_vector_metadata()) {
        return false;
      }
      // 完整行数与已读向量数分开维护，跳过的行不进入记录批次。
      ++data.num_rows;
      return true;
    }

    // verify the metadata of the vector that was read, and add it to the array of metadata.
    // returns false if the metadata is invalid, after adding a validation error,
    // or on failure to add to the array
    // 校验单行元数据并保持元数据列与键列位置一致。
    bool add_vector_metadata() {
      // 仅在需要报错时拼出当前向量的字段路径。
      const auto path = [this] { return fmt::format("vectors[{}].metadata", data.num_vectors); };
      std::string_view value = vector.metadata.str;
      // 缺少元数据时写入空值，避免后续各行错位。
      if (value.empty()) {
        return metadata.AppendNull().ok();
      }
      // 字节上限按原始片段计算，字符串外层引号和转义也占空间。
      if (value.size() > max_metadata_size) {
        add_error(path(), fmt::format("size ({}) must not exceed {} bytes", value.size(), max_metadata_size));
        return false;
      }
      // 字符串形式先解开外层 JSON 编码，再把内容按对象解析。
      if (value.front() == '"') {
        // 解码失败时把错误定位到本行元数据，停止追加。
        if (glz::read<json_opts>(metadata_str, value)) {
          add_error(path(), "invalid JSON");
          return false;
        }
        // 后续视图指向读取器持有的解码文本。
        value = metadata_str;
        // 空字符串与字段缺失一样写成空值。
        if (value.empty()) {
          return metadata.AppendNull().ok();
        }
      }
      const auto& fields = metadata_fields;
      // 拆出顶层键值对，无法按此结构读取就拒绝该行。
      if (glz::read<json_opts>(metadata_fields, value)) {
        add_error(path(), "invalid JSON");
        return false;
      }
      // 按出现顺序校验每个顶层字段，首个错误即结束本批读取。
      for (auto field = fields.begin(); field != fields.end(); ++field) {
        const auto& name = field->first;
        // 只查当前项之前的键，既能识别重复也不会匹配自身。
        if (std::any_of(fields.begin(), field, [&name](const auto& other) { return other.first == name; })) {
          add_error(fmt::format("{}.{}", path(), name), "field name must not be duplicated");
          return false;
        }
        // 零基下标达到上限就意味着当前项已超额。
        if (size_t(field - fields.begin()) >= max_metadata_keys) {
          add_error(path(), fmt::format("must not have more than {} fields", max_metadata_keys));
          return false;
        }
        // 与查询过滤共用键名规则，保留具体的拒绝原因。
        if (const auto result = validate_metadata_key_name(name); !result) {
          add_error(fmt::format("{}.{}", path(), name), fmt::format("field name {}", result.error()));
          return false;
        }
        // 拒绝裸空值，带引号的同名字符串仍是普通文本。
        if (field->second.str == "null") {
          add_error(fmt::format("{}.{}", path(), name), "null values are not supported");
          return false;
        }
      }
      // 完整对象通过检查后复制到列中，下一行可以复用临时缓冲区。
      return metadata.Append(value).ok();
    }

  public:
    // glaze reads a vector, and then calls this with it. setting an error stops the parsing
    // 将逐行追加结果反馈给解析器，统一终止当前读取。
    struct vector_read_t {
      // 只有当前向量结构已解析成功才会进入该回调。
      void operator()(vector_reader_t& reader, vector_t&& vector, glz::context& ctx) const {
        // 字段校验和列追加失败都通过上下文错误中止，详情另存于错误列表。
        if (!reader.vector_read(std::move(vector))) {
          ctx.error = glz::error_code::syntax_error;
        }
      }
    };

    // 为读取器注册自定义读回调，无需提供反向序列化函数。
    struct glaze {
      static constexpr auto value = glz::custom<vector_read_t{}, nullptr>;
    };
  };

  // the vectors: [vector, ...]
  // glaze reads a JSON array into any container that has the interface of a standard one.
  // it has a single element that is used for all of the vectors
  // 向解析器提供容器接口，实际所有元素共用一个追加入口。
  struct vectors_t {
    // 整个数组绑定到同一批结果、校验错误和数量上限。
    vectors_t(put_vectors_data_t& data, std::vector<validation_error_t>& errors, size_t max_vectors) :
      reader{data, errors, max_vectors} {}

    // what glaze needs in order to read into it as a container. it always looks empty
    // 容器的元素类型是接收向量的读取器。
    using value_type = vector_reader_t;
    // 返回引用以便沿用已有列构造器。
    using reference = vector_reader_t&;
    // 迭代器只用于表达没有可覆盖的旧元素。
    using iterator = vector_reader_t*;
    // 始终报告零个存量元素，真实数量记录在请求结果中。
    size_t size() const { return 0; }
    // 空范围没有可供原地解码的首项。
    iterator begin() { return nullptr; }
    // 首尾相同使每次读取都转入追加路径。
    iterator end() { return nullptr; }

    // 请求新位置时返回已有读取器，无需保存全部临时向量。
    reference emplace_back() {
      return reader;
    }
    // 该成员持有本批尚未封存的三列。
    vector_reader_t reader;
  };

  // the request: {"indexName": "string", "vectorBucketName": "string", "indexArn": "string", "vectors": [...]}
  // 先接收请求中的索引定位字段和向量数组，最后统一解析资源名。
  struct request_t {
    // 在读取任何字段前建立列构造器，允许向量数组先出现。
    request_t(put_vectors_data_t& data, std::vector<validation_error_t>& errors, size_t max_vectors) :
      vectors{data, errors, max_vectors} {}
    // 按名称定位时使用的索引名。
    std::string index_name;
    // 与索引名配套的向量桶名。
    std::string vector_bucket_name;
    // 可供后续拆出桶名和索引名的资源标识文本。
    std::string index_arn;
    // 向量数组通过回调写列，不保留逐项对象树。
    vectors_t vectors;

    // the fields that glaze reads
    // 将协议字段映射到本次解析的临时请求。
    struct glaze {
      static constexpr auto value = glz::object(
          "indexName", &request_t::index_name,
          "vectorBucketName", &request_t::vector_bucket_name,
          "indexArn", &request_t::index_arn,
          "vectors", &request_t::vectors);
    };

    // 整份文档读完后才封存数组，防止把半份请求交给后端。
    bool finish() {
      return vectors.reader.finish();
    }
  };

} // anonymous namespace

// 在操作初始化阶段把请求体转成列数组，操作权限和索引维度仍待后续核验。
int parse_put_vectors(const DoutPrefixProvider* dpp, std::string_view payload, put_vectors_t& request,
    std::vector<validation_error_t>& errors) {
  auto& data = request.data;
  // 重置上批的列、计数和可选资源标识，错误列表由调用方持有。
  data = {};
  request.index_arn = boost::none;

  // 从请求上下文读取单批向量上限，区别于前端限制的请求字节数。
  request_t parsed(data, errors, dpp->get_cct()->_conf->rgw_s3vector_max_put_vectors);

  // 按显式长度一次读取整个请求，回调中止也会返回解析错误。
  if (const auto error = glz::read<json_opts>(parsed, payload); error) {
    // 没有字段错误时只记录解析详情，不合成向量校验条目。
    if (errors.empty()) {
      ldpp_dout(dpp, 1) << "ERROR: failed to parse JSON s3vector PutVectors payload: "
        << glz::format_error(error, payload) << dendl;
    } else {
      // the parsing was stopped at an invalid vector
      ldpp_dout(dpp, 1) << "ERROR: s3vector invalid vector in PutVectors payload. "
        << errors.front().path << ": " << errors.front().message << dendl;
    }
    // 丢弃已经填入的计数和列，保留错误路径供提前回包。
    data = {};
    return -EINVAL;
  }
  // 封存失败也可能已有列写回，不能把部分结果当成有效输入。
  if (!parsed.finish()) {
    ldpp_dout(dpp, 1) << "ERROR: failed to convert s3vector PutVectors payload to arrow arrays" << dendl;
    data = {};
    return -EINVAL;
  }
  // the number of vectors is verified in put_vectors()
  // 三列都成功后移交名称，数量限制留给执行阶段。
  request.index_name = std::move(parsed.index_name);
  request.vector_bucket_name = std::move(parsed.vector_bucket_name);
  // 校验名称或拆解资源标识，失败直接返回，此处不会再次清空已封存的列。
  return resolve_index_name(dpp, parsed.index_arn, request.vector_bucket_name, request.index_name, request.index_arn);
}

} // namespace rgw::s3vector

