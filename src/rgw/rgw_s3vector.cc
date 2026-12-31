// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_s3vector.h"
#include "common/ceph_json.h"
#include "common/Formatter.h"
#include "common/dout.h"
#include "common/ceph_context.h"
#include <arrow/type_fwd.h>
#include <fmt/format.h>
#include "lancedb.h"
#include <arrow/api.h>
#include <arrow/c/bridge.h>
#include <algorithm>
#include <charconv>
#include <cmath>
#include <set>
#include "rgw_s3vector_background.h"
#include "rgw_s3vector_filter.h"
#include "rgw/rgw_sal.h"
#include "rgw/rgw_op.h"

#ifdef WITH_RADOSGW_LANCEDB
#include "lancedb_rgw_store.h"
#endif

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3vector {

  // 把连接和命中的共享会话一起交给请求，避免后台移除缓存时提前放掉会话引用。
  struct LanceDBSessionConnHandle {
    // 走短会话分支时这里为空，不能用它判断连接是否成功。
    std::shared_ptr<const LanceDBSession> session_keepalive;
    // 连接是裸指针，离开结构体作用域不会自动调用连接释放接口。
    LanceDBConnection* conn = nullptr;

    // 两种会话路径都以连接是否取得为准。
    explicit operator bool() const {
      return conn != nullptr;
    }
  };

  // 打开索引后随表保留建连时取得的会话引用。
  struct LanceDBSessionTableHandle {
    // 移入原连接句柄，延续共享会话的生命周期。
    LanceDBSessionConnHandle conn_handle;
    // 调用方用这张表访问单个索引并显式释放表句柄。
    LanceDBTable* table = nullptr;

    // 建连成功仍可能找不到索引，只有拿到表才算打开成功。
    explicit operator bool() const {
      return table != nullptr;
    }
  };

  // convert LanceDBError to linux error codes
  // 将后端状态转成 RGW 操作返回值，具体 HTTP 回包由 REST 层决定。
  int lancedb_error_to_errno(LanceDBError err) {
    switch (err) {
      // 后端明确成功才返回零。
      case LANCEDB_SUCCESS:
        return 0;
      // 参数、表名、模式和 Arrow 输入错误统一归为无效参数。
      case LANCEDB_INVALID_ARGUMENT:
      case LANCEDB_INVALID_TABLE_NAME:
      case LANCEDB_INVALID_INPUT:
      case LANCEDB_SCHEMA:
      case LANCEDB_ARROW:
        return -EINVAL;
      // 丢失的资源可能是库、表或表内索引，调用点再决定是否容忍。
      case LANCEDB_TABLE_NOT_FOUND:
      case LANCEDB_DATABASE_NOT_FOUND:
      case LANCEDB_INDEX_NOT_FOUND:
      case LANCEDB_EMBEDDING_FUNCTION_NOT_FOUND:
      case LANCEDB_NOT_FOUND:
        return -ENOENT;
      // 保留后端拒绝访问的语义，区别于前置 IAM 校验。
      case LANCEDB_PERMISSION_DENIED:
        return -EACCES;
      // 库或表重名时向创建方报告冲突。
      case LANCEDB_DATABASE_ALREADY_EXISTS:
      case LANCEDB_TABLE_ALREADY_EXISTS:
        return -EEXIST;
      // 将缺少后端能力与参数错误分开。
      case LANCEDB_NOT_SUPPORTED:
        return -EOPNOTSUPP;
      // 仅向上报告可重试状态，此处不重放操作。
      case LANCEDB_RETRY:
        return -EAGAIN;
      // 超时映射为忙，不能据此断言写入已回滚。
      case LANCEDB_TIMEOUT:
        return -EBUSY;
      // 其余运行时、存储和传输故障归为输入输出错误。
      case LANCEDB_CREATE_DIR:
      case LANCEDB_RUNTIME:
      case LANCEDB_OBJECT_STORE:
      case LANCEDB_LANCE:
      case LANCEDB_HTTP:
      case LANCEDB_OTHER:
      case LANCEDB_NAMESPACE:
      case LANCEDB_UNKNOWN:
        return -EIO;
    }
    // 未列出的枚举值也按失败返回。
    return -EIO;
  }

  // the RGW provider is registered under the "s3" scheme, and not under one of
  // its own. an unknown scheme is committed with the "unsafe" handler,
  // which overwrites the manifest of a table without any precondition,
  // so that concurrent writers lose each other's data.
  // 沿用已知的 s3 提交协议，避免并发提交无条件覆盖表清单。
  static constexpr const char* RGW_PROVIDER_SCHEME = "s3";

  // Create a LanceDB session with RGW provider.
  // Returns a new session on success, nullptr on failure.
  // 启用 RGW 支持时依次检查驱动、创建注册表、注册提供者并用传入选项建会话，未启用时返回空指针。
  LanceDBSession* create_rgw_session(const DoutPrefixProvider* dpp,
      rgw::sal::Driver* driver,
      const std::string& tenant,
      bool use_vector_bucket,
      const void* options) {
    // 提供者按命名空间和桶类型访问 SAL，注册失败会释放错误串，创建或注册失败会清理已分配的注册表。
#ifdef WITH_RADOSGW_LANCEDB
    if (!driver) {
      ldpp_dout(dpp, 1) << "ERROR: RGW backend requires a valid driver" << dendl;
      return nullptr;
    }

    LanceDBObjectStoreRegistry* registry = lancedb_registry_new();
    if (!registry) {
      ldpp_dout(dpp, 1) << "ERROR: failed to create LanceDB registry" << dendl;
      return nullptr;
    }

    LanceDBObjectStoreProvider* provider = rgw_lancedb_store_create_provider(driver, dpp, tenant.c_str(), use_vector_bucket);
    if (!provider) {
      ldpp_dout(dpp, 1) << "ERROR: failed to create RGW LanceDB provider" << dendl;
      lancedb_registry_free(registry);
      return nullptr;
    }

    char* reg_error = nullptr;
    if (lancedb_registry_insert_provider(registry, RGW_PROVIDER_SCHEME, provider, &reg_error) != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: failed to insert provider: "
                        << (reg_error ? reg_error : "unknown") << dendl;
      if (reg_error)
        lancedb_free_string(reg_error);
      lancedb_registry_free(registry);
      return nullptr;
    }

    LanceDBSession* session = lancedb_session_new_with_registry(
        static_cast<const LanceDBSessionOptions*>(options), registry);
    if (!session) {
      ldpp_dout(dpp, 1) << "ERROR: failed to create RGW session" << dendl;
      lancedb_registry_free(registry);
    }
    return session;
#else
    ldpp_dout(dpp, 1) << "ERROR: no LanceDB RGW backend support" << dendl;
    return nullptr;
#endif
  }

  // Build RGW backend URI
  // the tenant is not part of the URI, it is stored in the session.
  // the backing S3 bucket is per tenant, and not per account. so, the storage of
  // a vector bucket that belongs to an account is kept under the ID of the account,
  // since two accounts of the same tenant may use the same vector bucket name
  // 为会话内的桶生成数据库地址，租户由提供者保存。
  std::string make_rgw_uri(const bucket_namespace_t& ns, const std::string& bucket) {
    // 无账号的桶直接使用根路径。
    if (ns.account.empty()) {
      return fmt::format("{}://{}/", RGW_PROVIDER_SCHEME, bucket);
    }
    // 同租户下不同账号可使用同名桶，路径中保留账号以隔离数据。
    return fmt::format("{}://{}/{}/", RGW_PROVIDER_SCHEME, bucket, ns.account);
  }

  // REST 层仅在 RGW 后端加载到向量桶时传入桶对象，本地后端即使查到桶也传空指针。
  int get_bucket_storage_mode(const DoutPrefixProvider* dpp,
      rgw::sal::Bucket* bucket, StorageMode& mode) {
    // 只有未提供桶对象时才读取当前配置，开启选项会选用同名普通桶。
    if (!bucket) {
      // CreateVectorBucket may connect before writing its metadata.
      mode = dpp->get_cct()->_conf.get_val<bool>("rgw_s3vector_data_s3_bucket")
          ? StorageMode::S3_BUCKET : StorageMode::VECTOR_BUCKET;
      return 0;
    }
    // 已有桶以自身属性为准，后续配置变化不会迁移其数据。
    const auto& attrs = bucket->get_attrs();
    const auto it = attrs.find(RGW_ATTR_S3VECTOR_STORAGE);
    // 属性缺失与桶不存在含义不同，不能猜测旧数据位置。
    if (it == attrs.end()) {
      return -EINVAL;
    }
    // 对持久化文本做枚举校验，未知值也会拒绝。
    return get_storage_mode(it->second.to_str(), mode);
  }

  // 给只有桶名的调用方加载向量桶并解析存储位置。
  int get_bucket_storage_mode(const DoutPrefixProvider* dpp,
      rgw::sal::Driver* driver, const bucket_namespace_t& ns,
      const std::string& vector_bucket_name, StorageMode& mode, optional_yield y) {
    // 本次查询独占加载的桶对象，返回时只带出模式。
    std::unique_ptr<rgw::sal::VectorBucket> bucket;
    // 用账号优先的元数据键查向量桶，沿用调用方的让出上下文。
    int ret = driver->load_vector_bucket(dpp,
        rgw_bucket(ns.name(), vector_bucket_name), &bucket, y);
    // 只有查无此桶才走创建前的默认值分支。
    if (ret == -ENOENT) {
      return get_bucket_storage_mode(dpp, nullptr, mode);
    }
    // 其他加载错误直接上交，避免错误地切换数据位置。
    if (ret < 0) {
      return ret;
    }
    // 在桶对象释放前解析属性。
    return get_bucket_storage_mode(dpp, bucket.get(), mode);
  }

  // the storage of a vector bucket is per namespace, since two accounts, or two
  // tenants, may use the same vector bucket name. account IDs and tenant names
  // are limited to alphanumeric characters and "_", so they need no encoding to
  // be used as a path component
  // 将向量桶命名空间编码进本地目录名。
  std::string qualified_name(const bucket_namespace_t& ns, const std::string& vector_bucket_name) {
    const auto& ns_name = ns.name();
    // 空命名空间沿用不带分隔符的桶名。
    if (ns_name.empty()) {
      return vector_bucket_name;
    }
    // 用美元符分开命名空间和桶名，区分不同所有者的同名桶。
    return fmt::format("{}${}", ns_name, vector_bucket_name);
  }

  // utility functions for connection creation and opening table

  // 用独立短会话连接向量桶，失败时用输出参数保留负错误码。
  LanceDBConnection* connect(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
      const bucket_namespace_t& ns,
      const std::string& vector_bucket_name, const BackendConfig& backend_config,
      int& result) {
    // 从请求上下文读取本地路径，后端类型取自上层已解析的配置。
    CephContext* cct = dpp->get_cct();
    const auto& conf = cct->_conf;
    const auto backend_type = backend_config.backend_type;

    std::string uri;
    LanceDBConnectBuilder* builder = nullptr;
    bool use_vector_bucket = false;

    // 本地后端按限定桶名在配置根目录下连接。
    if (is_local_backend(backend_type)) {
      // Local filesystem backend (default)
      const std::string local_path = conf.get_val<std::string>("rgw_s3vector_local_path");
      // 根目录为空时拒绝建连，防止拼成文件系统根目录下的路径。
      if (local_path.empty()) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector local backend requires "
                          << "rgw_s3vector_local_path to be configured" << dendl;
        result = -EIO;
        return nullptr;
      }
      uri = fmt::format("{}/{}", local_path, qualified_name(ns, vector_bucket_name));
      // 先按目录创建构造器，此时尚未取得数据库连接。
      builder = lancedb_connect(uri.c_str());
      // 构造器为空时没有可执行的连接请求。
      if (!builder) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create connection builder for: " << uri << dendl;
        result = -EIO;
        return nullptr;
      }
      ldpp_dout(dpp, 10) << "INFO: s3vector connecting to local backend: " << uri << dendl;
    } else if (is_rgw_backend(backend_type)) {
      // RGW 提供者需要明确的桶类型才能选择 SAL 入口。
      if (!backend_config.storage_mode) {
        result = -EINVAL;
        return nullptr;
      }
      // 将不可变存储模式转换为提供者识别的向量桶开关。
      use_vector_bucket = uses_vector_bucket_storage(*backend_config.storage_mode);
      // 地址标识桶及账号路径，实际访问的命名空间在建会话时指定。
      uri = make_rgw_uri(ns, vector_bucket_name);
      builder = lancedb_connect(uri.c_str());
      // 构造器创建失败时还没有会话需要释放。
      if (!builder) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create connection builder for: " << uri << dendl;
        result = -EIO;
        return nullptr;
      }

      ldpp_dout(dpp, 10) << "INFO: s3vector connecting to RGW backend: " << uri << dendl;
    }

    // connect() is used for vector bucket and index operations and therfore is using a short-lived session
    // for vector operations that needs a loned lived session with a cache, use: connect_with_session_handle()
    // 桶和索引操作只使用短会话，两个缓存选项都设为一。
    LanceDBSessionOptions opts = {1, 1};
    // 原生向量桶按账号或租户定位，普通 S3 桶始终按租户定位，本地路径使用默认提供者。
    LanceDBSession* session = is_rgw_backend(backend_type) ?
        create_rgw_session(dpp, driver, use_vector_bucket ? ns.name() : ns.tenant,
                           use_vector_bucket, &opts) : lancedb_session_new(&opts);
    // 会话创建失败时释放尚未执行的构造器。
    if (!session) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create session for: " << uri << dendl;
      lancedb_connect_builder_free(builder);
      result = -EIO;
      return nullptr;
    }
    {
      // the builder is holding a reference of its own to the session
      // 将会话附到连接配置后立即释放本地会话句柄。
      LanceDBConnectBuilder* new_builder = lancedb_connect_builder_session(builder, session);
      lancedb_session_free(session);
      // 附加失败时清理原构造器并报告建连失败。
      if (!new_builder) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to attach session to connection builder" << dendl;
        lancedb_connect_builder_free(builder);
        result = -EIO;
        return nullptr;
      }
      // 后续执行必须使用附加会话后返回的构造器。
      builder = new_builder;
    }

    LanceDBConnection* conn = nullptr;
    char* error_message = nullptr;
    // 执行建连后再根据后端状态决定是否交出连接。
    const auto rc = lancedb_connect_builder_execute(builder, &conn, &error_message);
    if (rc != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to connect to: " << uri
        << " error: " << (error_message ? error_message : "unknown") << dendl;
      // 释放后端错误文本，保留可由上层区分的错误码。
      lancedb_free_string(error_message);
      result = lancedb_error_to_errno(rc);
      return nullptr;
    }
    // 成功时同时交付连接和零状态。
    result = 0;
    return conn;
  }

  // 向量读写优先复用后台缓存的桶会话，无法使用时改走独立连接。
  LanceDBSessionConnHandle connect_with_session_handle(const DoutPrefixProvider* dpp,
      rgw::sal::Driver* driver,
      const bucket_namespace_t& ns, const std::string& vector_bucket_name,
      const BackendConfig& backend_config, int& result) {
    CephContext* cct = dpp->get_cct();
    const auto& conf = cct->_conf;
    const auto backend_type = backend_config.backend_type;

    // 管理器在读锁内复制会话引用，解锁后即使缓存项被移除，本次建连仍可用它。
    auto session_sp = rgw::s3vector::get_session(dpp, ns, vector_bucket_name);
    if (!session_sp) {
      // No cached session — create a short-lived connection using caller's driver/dpp
      // 尝试将桶标识交给后台创建会话，管理器未启动或队列满也不影响本次短连接。
      rgw::s3vector::notify_session_create(dpp, ns, vector_bucket_name);
      // 本次直接建短连接，结果由独立建连路径填写。
      return LanceDBSessionConnHandle{
        .conn = connect(dpp, driver, ns, vector_bucket_name, backend_config, result)
      };
    }

    std::string uri;
    // 已有会话仍需按本地目录或 RGW 地址构造本次连接。
    if (is_local_backend(backend_type)) {
      const std::string local_path = conf.get_val<std::string>("rgw_s3vector_local_path");
      uri = fmt::format("{}/{}", local_path, qualified_name(ns, vector_bucket_name));
    } else {
      // 账号路径必须与短会话访问同一数据库。
      uri = make_rgw_uri(ns, vector_bucket_name);
    }

    // 复用的是会话，每次仍新建连接构造器。
    LanceDBConnectBuilder* builder = lancedb_connect(uri.c_str());
    // 构造器不可用时让独立建连路径重新检查配置。
    if (!builder) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create connection builder for: " << uri << dendl;
      return LanceDBSessionConnHandle{
        .conn = connect(dpp, driver, ns, vector_bucket_name, backend_config, result)
      };
    }

    // Cached session exists — attach it to the builder
    // 此处直接使用绑定会话后的构造器，未像短会话路径那样单独检查返回指针。
    builder = lancedb_connect_builder_session(builder, session_sp.get());
    LanceDBConnection* conn = nullptr;
    char* error_message = nullptr;
    // 使用缓存会话尝试建连。
    const auto rc = lancedb_connect_builder_execute(builder, &conn, &error_message);
    if (rc != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to connect using session to: " << uri
        << " error: " << (error_message ? error_message : "unknown")
        << " falling back to connect without session" << dendl;
      // 清理首次错误文本，最终状态以短会话重试结果为准。
      lancedb_free_string(error_message);
      return LanceDBSessionConnHandle{
        .conn = connect(dpp, driver, ns, vector_bucket_name, backend_config, result)
      };
    }

    result = 0;
    // 将共享引用随连接移出，使其在函数返回后仍有效。
    return LanceDBSessionConnHandle{
      .session_keepalive = std::move(session_sp),
      .conn = conn
    };
  }

  // 通过短连接按索引名打开表，建连与开表共用错误输出。
  LanceDBTable* open_table(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
      const bucket_namespace_t& ns,
      const std::string& vector_bucket_name, const std::string& index_name,
      const BackendConfig& backend_config, int& result) {
    // 连接失败时沿用原错误码，避免再发起开表操作。
    LanceDBConnection* conn = connect(dpp, driver, ns, vector_bucket_name, backend_config, result);
    if (!conn) {
      return nullptr;
    }
    LanceDBTable* table = nullptr;
    char* error_message = nullptr;
    // 索引名在当前向量桶对应的数据库中查找。
    if (const LanceDBError err = lancedb_connection_open_table(conn, index_name.c_str(), &table, &error_message); err != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to open index: " << index_name << " in: " << vector_bucket_name
        << ", error: " << (error_message ? error_message : "unknown") << dendl;
      // 开表失败时释放错误串和已取得的连接。
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      result = lancedb_error_to_errno(err);
      return nullptr;
    }
    // 成功路径只返回表指针，这里没有显式释放连接。
    result = 0;
    return table;
  }

  // 为向量操作打开表并保留可能命中的共享会话。
  LanceDBSessionTableHandle open_table_with_session_handle(const DoutPrefixProvider* dpp,
      rgw::sal::Driver* driver,
      const bucket_namespace_t& ns, const std::string& vector_bucket_name,
      const std::string& index_name, const BackendConfig& backend_config, int& result) {
    // 先完成缓存选择和必要的短连接回退。
    auto conn_handle = connect_with_session_handle(dpp, driver, ns, vector_bucket_name, backend_config, result);
    // 空句柄表示建连阶段已写入错误码。
    if (!conn_handle) {
      return {};
    }
    LanceDBTable* table = nullptr;
    char* error_message = nullptr;
    // 建连后才查表，开表错误不会触发会话回退。
    if (const LanceDBError err = lancedb_connection_open_table(conn_handle.conn, index_name.c_str(), &table, &error_message); err != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to open index: " << index_name << " in: " << vector_bucket_name
        << ", error: " << (error_message ? error_message : "unknown") << dendl;
      // 开表失败显式释放连接，局部共享引用随返回销毁。
      lancedb_free_string(error_message);
      lancedb_connection_free(conn_handle.conn);
      result = lancedb_error_to_errno(err);
      return {};
    }
    result = 0;
    // 成功时将连接句柄和表一并交给请求。
    return LanceDBSessionTableHandle{
      .conn_handle = std::move(conn_handle),
      .table = table
    };
  }
  
  // get creation time from the first version of a table
  // returns 0 on failure
  // 以返回的首个版本时间作为创建时间，单位为秒。
  uint64_t get_table_creation_time(const LanceDBTable* table, DoutPrefixProvider* dpp) {
    LanceDBVersion* versions = nullptr;
    size_t count = 0;
    char* error_message = nullptr;
    // 列版本失败时只将时间降为零，不把错误传给索引查询。
    if (const auto result = lancedb_table_list_versions(table, &versions, nullptr, &count, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to list table versions: " << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return 0;
    }
    // 空版本列表没有可读的首项，释放后也返回零。
    if (count == 0) {
      lancedb_free_versions(versions, count);
      return 0;
    }
    // 先复制秒值再释放后端版本数组。
    const uint64_t creation_time = versions[0].timestamp_seconds;
    lancedb_free_versions(versions, count);
    return creation_time;
  }

  // utility functions for JSON encoding/decoding

  // 将有边界的数值文本完整解析到目标类型。
  template <typename T>
  void decode_from_chars(T& val, std::string_view sv) {
    const char* start = sv.data();
    const char* end = start + sv.length();

    // 直接按视图范围转换，无需以空字符结尾。
    const auto result = std::from_chars(start, end, val);

    // 没有可转换前缀时报告格式错误。
    if (result.ec == std::errc::invalid_argument) {
      throw JSONDecoder::err("failed to parse number");
    }
    // 超出目标数值范围时单独报告溢出。
    if (result.ec == std::errc::result_out_of_range) {
      throw JSONDecoder::err("out of range number");
    }
    // 拒绝只解析数字前缀后仍有残留字符的输入。
    if (result.ptr != end) {
      throw JSONDecoder::err("trailing characters after number");
    }
  }

  // 从指定字段下的 float32 数组按原顺序还原查询向量。
  void decode_json(const char* field_name, VectorData& data, JSONObj* obj) {
    // 清空旧分量，缺少外层字段时用原字段名报错。
    data.clear();
    auto it = obj->find(field_name);
    if (it.end()) {
      throw JSONDecoder::err(std::string("missing field: ") + field_name);
    }
    // 向量对象必须提供受支持的分量类型。
    auto arr_it = (*it)->find("float32");
    if (arr_it.end()) {
      throw JSONDecoder::err(std::string("missing field: ") + field_name + ".float32");
    }
    JSONObj* arr = *arr_it;
    // 即使只有一个分量也要求数组形式。
    if (!arr->is_array()) {
      throw JSONDecoder::err(std::string("field is not an array: ") + field_name + ".float32");
    }
    // 逐项严格转换，首个非法分量会中断解码。
    for (auto value_it = arr->find_first(); !value_it.end(); ++value_it) {
      float value;
      decode_from_chars(value, (*value_it)->get_data());
      data.push_back(value);
    }
  }

  // 按协议将连续分量封装到具名对象的 float32 数组中。
  void encode_json(const char* field_name, const VectorData& data, ceph::Formatter* f) {
    f->open_object_section(field_name);
    f->open_array_section("float32");
    // 保留分量次序，数组位置对应向量维度。
    for (auto value : data) {
      f->dump_float("", value);
    }
    f->close_section();
    f->close_section();
  }

  // 对传入的桶名或索引名按字符串字节数检查闭区间。
  void verify_name(const std::string& name) {
    if (name.length() < 3 || name.length() > 63) {
      throw JSONDecoder::err(fmt::format("'{}' length ({}) must be between 3 and 63 characters", name, name.length()));
    }
  }

  // 要求名称和 ARN 恰好有一个非空，解析资源标识本身不授予访问权。
  void verify_name_or_arn(const char* name_field, const char* arn_field, const std::string& str_arn, const std::string& name, boost::optional<rgw::ARN>& arn) {
    // 两者都缺失时无法定位目标。
    if (str_arn.empty() && name.empty()) {
      throw JSONDecoder::err(fmt::format("either {} or {} must be specified", name_field, arn_field));
    }
    // 同时给出两种表示时拒绝选择优先级。
    if (!str_arn.empty() && !name.empty()) {
      throw JSONDecoder::err(fmt::format("only one of {} and {} must be specified", name_field, arn_field));
    }
    // 仅在使用 ARN 时解析结构，失败抛出请求解码异常。
    if (!str_arn.empty()) {
      arn = rgw::ARN::parse(str_arn);
      if (!arn) throw JSONDecoder::err(fmt::format("failed to parse ARN {}", str_arn));
    }
  }

  // 先按可选字段读取两种表示，再联合检查互斥性。
  void decode_name_or_arn(const char* name_field, const char* arn_field, std::string& name, boost::optional<rgw::ARN>& arn, JSONObj* obj) {
    std::string str_arn;
    JSONDecoder::decode_json(arn_field, str_arn, obj);
    JSONDecoder::decode_json(name_field, name, obj);
    // 保留解析后的 ARN 供 REST 层确定所有者命名空间。
    verify_name_or_arn(name_field, arn_field, str_arn, name, arn);
  }

  // 统一得到桶名，同时保留请求中可能携带的 ARN。
  void decode_vector_bucket_name(std::string& vector_bucket_name, boost::optional<rgw::ARN>& arn, JSONObj* obj) {
    decode_name_or_arn("vectorBucketName", "vectorBucketArn", vector_bucket_name, arn, obj);
    // 使用 ARN 时桶名应由资源段提供。
    if (arn) {
      ceph_assert(vector_bucket_name.empty());
      constexpr std::string_view prefix = "bucket/";
      std::string_view resource{arn->resource};
      // 前缀不符时不能按向量桶资源取名。
      if (!resource.starts_with(prefix)) {
        throw JSONDecoder::err(
            fmt::format("invalid vector bucket ARN. expected: 'bucket/<bucket_name>' got: {}", resource));
      }
      // 截去前缀后对两种来源的名称执行同一长度检查。
      vector_bucket_name = resource.substr(prefix.size());
    }
    verify_name(vector_bucket_name);
  }

  // extract the names of the vector bucket and the index from the ARN of the index
  // 从索引资源段分离所属向量桶和表名。
  void split_index_arn(const rgw::ARN& arn, std::string& vector_bucket_name, std::string& index_name) {
    constexpr std::string_view bucket_prefix = "bucket/";
    constexpr std::string_view index_prefix = "/index/";
    std::string_view resource{arn.resource};
    // 先确认资源从桶开始，再在剩余部分寻找索引分隔符。
    if (!resource.starts_with(bucket_prefix)) {
      throw JSONDecoder::err(
          fmt::format("invalid index ARN. expected: 'bucket/<bucket_name>/index/<index_name>' got: {}", resource));
    }
    // Remove "bucket/" prefix
    resource.remove_prefix(bucket_prefix.size());
    // Find "/index/" separator
    auto index_pos = resource.find(index_prefix);
    // 缺少索引段时不能把桶 ARN 当作索引 ARN。
    if (index_pos == std::string_view::npos) {
      throw JSONDecoder::err(
          fmt::format("invalid index ARN. expected: 'bucket/<bucket_name>/index/<index_name>' got: {}", resource));
    }
    // 以首个分隔符为界复制两段名称。
    vector_bucket_name = resource.substr(0, index_pos);
    index_name = resource.substr(index_pos + index_prefix.size());
  }

  // 将普通 JSON 请求中的索引定位信息归一为桶名和索引名。
  void decode_index_name(std::string& vector_bucket_name, std::string& index_name, boost::optional<rgw::ARN>& arn, JSONObj* obj) {
    decode_name_or_arn("indexName", "indexArn", index_name, arn, obj);
    // 有索引 ARN 时直接由它提供两个名称。
    if (arn) {
      ceph_assert(index_name.empty());
      split_index_arn(*arn, vector_bucket_name, index_name);
    } else {
      // 只给索引名时必须同时提供所属桶名。
      JSONDecoder::decode_json("vectorBucketName", vector_bucket_name, obj, true);
    }
    // 两个名称分别校验，防止空资源段通过。
    verify_name(index_name);
    verify_name(vector_bucket_name);
  }

  // 为单独解析载荷的 PutVectors 提供返回错误码的名称解析入口。
  int resolve_index_name(const DoutPrefixProvider* dpp, const std::string& str_arn,
      std::string& vector_bucket_name, std::string& index_name, boost::optional<rgw::ARN>& arn) {
    try {
      // 与普通请求共用索引名和 ARN 的互斥规则。
      verify_name_or_arn("indexName", "indexArn", str_arn, index_name, arn);
      if (arn) {
        // ARN 路径会覆盖传入的桶名和索引名。
        split_index_arn(*arn, vector_bucket_name, index_name);
      }
      // 无论名称来自载荷还是 ARN，拆分后都要分别检查长度。
      verify_name(index_name);
      verify_name(vector_bucket_name);
    } catch (const JSONDecoder::err& e) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector invalid index name: " << e.what() << dendl;
      // 将解码异常收敛为请求解析器使用的无效参数错误。
      return -EINVAL;
    }
    return 0;
  }

  template<typename T>
  void log_configuration(DoutPrefixProvider* dpp, const std::string& op_name, const T& configuration) {
    JSONFormatter f;
    configuration.dump(&f);
    std::stringstream ss;
    f.flush(ss);
    ldpp_dout(dpp, 20) << "INFO: executing s3vector " << op_name << " with: " << ss.str() << dendl;
  }

  // index operations: create, delete, get, list
  //////////////////////////////////////////////

  // create index

  // 表级距离配置独立于每行向量的元数据。
  static constexpr const char* distance_metric_key[] = {"distance_metric"};

  // 按协议拼写输出距离名称，未知值保留为可识别的占位文本。
  const char* distance_metric_to_string(DistanceMetric metric) {
    switch (metric) {
      case DistanceMetric::COSINE: return "cosine";
      case DistanceMetric::EUCLIDEAN: return "euclidean";
      case DistanceMetric::UNKNOWN: return "unknown";
    }
    return "unknown";
  }

  // 按大小写精确识别两种距离，其他文本交调用方处理。
  DistanceMetric string_to_distance_metric(const std::string& str) {
    if (str == "cosine") {
      return DistanceMetric::COSINE;
    } else if (str == "euclidean") {
      return DistanceMetric::EUCLIDEAN;
    }
    return DistanceMetric::UNKNOWN;
  }

  // 建表后将距离写入表级元数据，供查询和后台建索引读取。
  int set_table_distance_metric(const LanceDBTable* table, DistanceMetric metric, DoutPrefixProvider* dpp) {
    const char* value = distance_metric_to_string(metric);
    char* error_message = nullptr;
    // 一次只写距离这一项，失败后释放错误串并传回后端状态。
    if (const auto result = lancedb_table_set_metadata(table, distance_metric_key, &value, 1, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set distance_metric metadata: " << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return lancedb_error_to_errno(result);
    }
    return 0;
  }

  // 将过滤列类型还原为区分标量与列表的协议名称。
  void filterable_metadata_key_t::dump(ceph::Formatter* f) const {
    ::encode_json("name", name, f);
    switch (type) {
      case FilterableMetadataType::STRING: ::encode_json("type", "String", f); break;
      case FilterableMetadataType::NUMBER: ::encode_json("type", "Number", f); break;
      case FilterableMetadataType::BOOLEAN: ::encode_json("type", "Boolean", f); break;
      case FilterableMetadataType::STRING_LIST: ::encode_json("type", "StringList", f); break;
      case FilterableMetadataType::NUMBER_LIST: ::encode_json("type", "NumberList", f); break;
      case FilterableMetadataType::BOOLEAN_LIST: ::encode_json("type", "BooleanList", f); break;
    }
    // 同时输出必填约束，以便从表结构还原声明。
    ::encode_json("mustExist", must_exist, f);
  }

  // 解析单个过滤列声明，名称必填而类型和必填性可省略。
  void filterable_metadata_key_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("name", name, obj, true);
    std::string type_str;
    JSONDecoder::decode_json("type", type_str, obj);
    // 空类型沿用字符串，显式类型按协议大小写匹配。
    if (type_str.empty() || type_str == "String") {
      type = FilterableMetadataType::STRING;
    } else if (type_str == "Number") {
      type = FilterableMetadataType::NUMBER;
    } else if (type_str == "Boolean") {
      type = FilterableMetadataType::BOOLEAN;
    } else if (type_str == "StringList") {
      // 列表单独区分元素类型，后续据此构造 Arrow 子字段。
      type = FilterableMetadataType::STRING_LIST;
    } else if (type_str == "NumberList") {
      type = FilterableMetadataType::NUMBER_LIST;
    } else if (type_str == "BooleanList") {
      type = FilterableMetadataType::BOOLEAN_LIST;
    } else {
      // 不支持的类型在建表之前即被拒绝。
      throw JSONDecoder::err(fmt::format("invalid filterable metadata type: '{}'. Must be String, Number, Boolean, StringList, NumberList, or BooleanList", type_str));
    }
    // 必填标志决定列是否允许空值。
    JSONDecoder::decode_json("mustExist", must_exist, obj);
  }

  // 用单独的表属性保存不参与过滤的键名集合。
  static constexpr const char* nonfilterable_metadata_key[] = {"nonfilterable_metadata"};

  // 将不可过滤键列表序列化为一条表级配置。
  int set_nonfilterable_metadata(const LanceDBTable* table, const std::vector<std::string>& keys, DoutPrefixProvider* dpp) {
    // 没有声明时跳过写入，不会清除已有属性。
    if (keys.empty()) {
      return 0;
    }
    JSONFormatter f;
    // 用 keys 包装数组，与读取端约定的对象结构一致。
    f.open_object_section("");
    ::encode_json("keys", keys, &f);
    f.close_section();
    std::stringstream ss;
    f.flush(ss);
    // 保留序列化字符串直到后端调用结束。
    const auto json_str = ss.str();
    const char* value = json_str.c_str();
    char* error_message = nullptr;
    // 写入失败释放错误信息并把失败交给创建流程。
    if (const auto result = lancedb_table_set_metadata(table, nonfilterable_metadata_key, &value, 1, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set " << nonfilterable_metadata_key <<
        " metadata: " << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return lancedb_error_to_errno(result);
    }
    return 0;
  }

  // 读取并解码表级不可过滤键，未找到属性时保持输出不变。
  int get_nonfilterable_metadata(const LanceDBTable* table, DoutPrefixProvider* dpp, std::vector<std::string>& non_filterable_metadata_keys) {
    char** keys_out = nullptr;
    char** values_out = nullptr;
    size_t count = 0;
    char* error_message = nullptr;
    // 只请求一个属性，读取失败按后端错误码返回。
    if (const auto result = lancedb_table_get_metadata(table, nonfilterable_metadata_key, 1, &keys_out, &values_out, &count, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to get " << nonfilterable_metadata_key <<
        "  metadata: " << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return lancedb_error_to_errno(result);
    }
    // 有匹配项才可访问首个值。
    if (count > 0) {
      JSONParser parser;
      // 先检查 JSON 语法，失败时释放整组键值。
      if (!parser.parse(values_out[0], strlen(values_out[0]))) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to parse nonfilterable metadata JSON" << dendl;
        lancedb_free_metadata(keys_out, values_out, count);
        return -EINVAL;
      }
      try {
        // 再提取键列表，字段解码异常也需清理后端数组。
        JSONDecoder::decode_json("keys", non_filterable_metadata_keys, &parser);
      } catch (const JSONDecoder::err& e) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to decode nonfilterable metadata JSON: " << e.what() << dendl;
        lancedb_free_metadata(keys_out, values_out, count);
        return -EINVAL;
      }
      // 输出已独立保存键名，可释放原始元数据。
      lancedb_free_metadata(keys_out, values_out, count);
    }
    return 0;
  }


  // 读取表的距离设置，读取失败、缺项和未知文本都返回未知枚举。
  DistanceMetric get_distance_metric(const LanceDBTable* table, DoutPrefixProvider* dpp) {
    char** keys_out = nullptr;
    char** values_out = nullptr;
    size_t count = 0;
    char* error_message = nullptr;
    // 后端错误仅释放错误串并返回未知状态。
    if (const auto result = lancedb_table_get_metadata(table, distance_metric_key, 1, &keys_out, &values_out, &count, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to get distance_metric metadata: " << (error_message ? error_message : "unknown") << dendl;
      lancedb_free_string(error_message);
      return DistanceMetric::UNKNOWN;
    }
    DistanceMetric metric = DistanceMetric::UNKNOWN;
    // 只有返回了值才尝试解释首项，随后释放键值数组。
    if (count > 0) {
      metric = string_to_distance_metric(values_out[0]);
    }
    lancedb_free_metadata(keys_out, values_out, count);
    return metric;
  }

  // 将协议距离转换为后端枚举，未知值在此转换时与欧氏距离一样使用 L2。
  LanceDBDistanceType to_lancedb_distance(DistanceMetric metric) {
    switch (metric) {
      case DistanceMetric::COSINE: return LANCEDB_DISTANCE_COSINE;
      case DistanceMetric::EUCLIDEAN:
      case DistanceMetric::UNKNOWN: return LANCEDB_DISTANCE_L2;
    }
    return LANCEDB_DISTANCE_L2;
  }

  // 输出建索引参数，将两组元数据声明放在同一配置对象下。
  void create_index_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("dataType", data_type, f);
    ::encode_json("dimension", dimension, f);
    ::encode_json("distanceMetric", distance_metric_to_string(distance_metric), f);
    ::encode_json("indexName", index_name, f);
    f->open_object_section("metadataConfiguration");
    ::encode_json("nonFilterableMetadataKeys", non_filterable_metadata_keys, f);
    ::encode_json("filterableMetadataKeys", filterable_metadata_keys, f);
    f->close_section();
    // 保留请求所用的桶定位形式，避免同时输出名称和 ARN。
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 在建表前校验分量格式、维度和距离，再读取索引及桶信息。
  void create_index_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("dataType", data_type, obj, true);
    // 只接受与存储列元素类型一致的 float32。
    if (data_type != "float32") {
      throw JSONDecoder::err(fmt::format("invalid dataType: {}. Only 'float32' is supported.", data_type));
    }
    JSONDecoder::decode_json("dimension", dimension, obj, true);
    // 每行分量数须在一到四千零九十六之间。
    if (dimension < 1 || dimension > 4096) {
      throw JSONDecoder::err(fmt::format("dimension must be between 1 and 4096, got {}", dimension));
    }
    std::string metric_str;
    JSONDecoder::decode_json("distanceMetric", metric_str, obj, true);
    // 创建请求不接受未知距离，不能依赖后端的 L2 兜底。
    distance_metric = string_to_distance_metric(metric_str);
    if (distance_metric == DistanceMetric::UNKNOWN) {
      throw JSONDecoder::err("invalid distanceMetric: " + metric_str);
    }
    JSONDecoder::decode_json("indexName", index_name, obj, true);
    // 元数据配置可省略，存在时分别读取禁止过滤和独立成列的键。
    auto md_it = obj->find("metadataConfiguration");
    if (!md_it.end()) {
      JSONDecoder::decode_json("nonFilterableMetadataKeys", non_filterable_metadata_keys, *md_it);
      JSONDecoder::decode_json("filterableMetadataKeys", filterable_metadata_keys, *md_it);
    }
    // 最后解析所属桶，保留跨命名空间定位所需的 ARN。
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);
  }

  // 建表成功后只向客户端返回索引 ARN。
  void create_index_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("indexArn", index_arn, f);
    f->close_section();
  }

  // the field names themselves are defined in the header, since they are also
  // needed when building filter expressions
  // 用字符串形式查找 Arrow 定长分量列。
  static const std::string data_field_str{data_field};
  // 按列名取键，避免依赖查询投影顺序。
  static const std::string key_field_str{key_field};
  // 用原始元数据列还原返回值。
  static const std::string metadata_field_str{metadata_field};
  // 距离列由近邻查询产生。
  static const std::string distance_field_str{distance_field};
  // 只取键的投影也用于指定标量索引列。
  static constexpr const char* key_columns[] = {key_field};
  // 返回分量时同时保留向量键。
  static constexpr const char* table_columns[] = {key_field, data_field};
  // 同时请求分量和元数据时读取三列。
  static constexpr const char* table_columns_with_metadata[] = {key_field, data_field, metadata_field};
  // 只需元数据时跳过较大的向量列。
  static constexpr const char* key_and_metadata_columns[] = {key_field, metadata_field};
  // 键索引只覆盖一列。
  static constexpr int num_key_columns = 1;

  // 每次近邻查询最多请求一万条结果。
  static constexpr unsigned int max_top_k = 10000;
  // 不可过滤键和过滤列分别计数，各自最多十项。
  static constexpr size_t max_nonfilterable_metadata_keys = 10;
  static constexpr size_t max_filterable_metadata_keys = 10;

  // 根据两个返回开关选择列数组及其长度。
  std::pair<const char* const*, unsigned long> get_select_columns(bool return_data, bool return_metadata) {
    // 两项都请求时选全三列，只开一项时在键之外追加对应列。
    if (return_data && return_metadata) {
      return {table_columns_with_metadata, 3};
    } else if (return_data) {
      return {table_columns, 2};
    } else if (return_metadata) {
      return {key_and_metadata_columns, 2};
    }
    // 两项都关闭时仍须返回键。
    return {key_columns, 1};
  }

  // 将过滤声明映射到 Arrow 类型，数值元数据采用双精度。
  std::shared_ptr<arrow::DataType> filterable_type_to_arrow(FilterableMetadataType type) {
    switch (type) {
      case FilterableMetadataType::STRING: return arrow::utf8();
      case FilterableMetadataType::NUMBER: return arrow::float64();
      case FilterableMetadataType::BOOLEAN: return arrow::boolean();
      // 列表用可变长度容器，与定长向量列分开。
      case FilterableMetadataType::STRING_LIST: return arrow::list(arrow::utf8());
      case FilterableMetadataType::NUMBER_LIST: return arrow::list(arrow::float64());
      case FilterableMetadataType::BOOLEAN_LIST: return arrow::list(arrow::boolean());
    }
    // 枚举超出已知类型时退回字符串，正常请求已在解码阶段排除未知类型。
    return arrow::utf8();
  }

  // 从表字段反推协议类型，无法表达的类型返回空值。
  std::optional<FilterableMetadataType> arrow_to_filterable_type(const std::shared_ptr<arrow::DataType>& type) {
    switch (type->id()) {
      case arrow::Type::STRING:
        return FilterableMetadataType::STRING;
      case arrow::Type::DOUBLE:
        return FilterableMetadataType::NUMBER;
      case arrow::Type::BOOL:
        return FilterableMetadataType::BOOLEAN;
      // 列表还需按子元素区分三种声明。
      case arrow::Type::LIST: {
        const auto& value_type = std::static_pointer_cast<arrow::ListType>(type)->value_type();
        switch (value_type->id()) {
          case arrow::Type::STRING:
            return FilterableMetadataType::STRING_LIST;
          case arrow::Type::DOUBLE:
            return FilterableMetadataType::NUMBER_LIST;
          case arrow::Type::BOOL:
            return FilterableMetadataType::BOOLEAN_LIST;
          // 不将未知列表元素误判为字符串。
          default:
            return std::nullopt;
        }
      }
      // 不支持的标量或容器不生成过滤声明。
      default:
        return std::nullopt;
    }
  }

  // 从可识别的非内部列重建过滤配置。
  std::vector<filterable_metadata_key_t> get_filterable_keys_from_schema(const std::shared_ptr<arrow::Schema>& schema) {
    std::vector<filterable_metadata_key_t> keys;
    // 按表字段顺序遍历，跳过所有保留下划线列。
    for (const auto& field : schema->fields()) {
      const auto& name = field->name();
      if (is_internal_column(name)) {
        continue;
      }
      // 只收录能映射到协议类型的列，非空约束对应必填。
      if (const auto type = arrow_to_filterable_type(field->type()); type.has_value()) {
        keys.push_back({name, *type, !field->nullable()});
      }
    }
    return keys;
  }

  // 将基础列和额外过滤列组合成可传给 LanceDB 的 C 模式。
  int create_table_schema(unsigned int dimension, const std::vector<filterable_metadata_key_t>& filterable_keys, DoutPrefixProvider* dpp, ArrowSchema* c_schema) {
    // 固定前三列依次保存键、定长浮点向量和完整元数据文本。
    arrow::FieldVector fields = {
      arrow::field(key_field, arrow::utf8()),
      arrow::field(data_field, arrow::fixed_size_list(arrow::float32(), dimension)),
      arrow::field(metadata_field, arrow::utf8())
    };
    // 每项声明新增一列，必填时关闭该列的可空标志。
    for (const auto& fk : filterable_keys) {
      fields.push_back(arrow::field(fk.name, filterable_type_to_arrow(fk.type), !fk.must_exist));
    }
    const auto schema = arrow::schema(fields);
    // 导出失败时停止建表，避免传递不完整的 C 结构。
    if (const auto status = arrow::ExportSchema(*schema, c_schema); !status.ok()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to export schema to C ABI: " << status.ToString() << dendl;
      return -EINVAL;
    }
    return 0;
  }

  // 从已导入模式中取得单个向量的分量数。
  int get_vector_dimension(const std::string& index_name, const std::shared_ptr<arrow::Schema>& schema, DoutPrefixProvider* dpp, unsigned int& dimension) {
    auto data_f = schema->GetFieldByName(data_field_str);
    // 缺少内部数据列时无法核对请求维度。
    if (!data_f) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector schema missing " << data_field_str << " field for index: " << index_name << dendl;
      return -EINVAL;
    }
    // 先确认列为定长列表再转换具体类型。
    if (data_f->type()->id() != arrow::Type::FIXED_SIZE_LIST) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector " << data_field_str << " field is not a FixedSizeList for index: " << index_name << dendl;
      return -EINVAL;
    }
    // 列表宽度表示每行分量数，与表中行数无关。
    dimension = std::static_pointer_cast<arrow::FixedSizeListType>(data_f->type())->list_size();
    return 0;
  }

  // 把后端返回的 C 模式导入可共享的 Arrow 对象。
  int import_table_schema(const std::string& index_name, LanceDBTable* table, DoutPrefixProvider* dpp, std::shared_ptr<arrow::Schema>& schema) {
    struct ArrowSchema* c_schema_ptr = nullptr;
    char* error_message = nullptr;
    // 先获取表结构，后端错误沿用统一映射。
    if (const LanceDBError result = lancedb_table_arrow_schema(
          table,
          reinterpret_cast<FFI_ArrowSchema**>(&c_schema_ptr),
          &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to get schema for index: " << index_name
                        << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      return lancedb_error_to_errno(result);
    }
    // 导入失败也要释放后端分配的模式外壳。
    auto imported = arrow::ImportSchema(c_schema_ptr);
    if (!imported.ok()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to import schema for index: " << index_name
                        << ". error: " << imported.status().ToString() << dendl;
      lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
      return -EINVAL;
    }
    // 保存导入后的共享对象，再交还 C 结构。
    schema = *imported;
    lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
    return 0;
  }

  // 为只持有表句柄的调用方读取向量维度。
  int get_vector_dimension(const std::string& index_name, LanceDBTable* table, DoutPrefixProvider* dpp, unsigned int& dimension) {
    std::shared_ptr<arrow::Schema> schema;
    // 模式读取失败时保留错误，不能把维度当成零继续。
    if (int ret = import_table_schema(index_name, table, dpp, schema); ret < 0) {
      return ret;
    }
    // 复用定长列表检查和宽度提取。
    return get_vector_dimension(index_name, schema, dpp, dimension);
  }

  // 在切换执行栈期间借用建索引请求并带回校验结果。
  struct CreateIndexCtx {
    // 同时提供客户端声明与服务端确定的存储模式。
    const VectorBucketConfig<create_index_t>* configuration;
    // 供 RGW 会话访问存储抽象层。
    rgw::sal::Driver* driver;
    // 指向已解析的桶所有者命名空间。
    const bucket_namespace_t* ns;
    // 提供当前请求的配置和日志上下文。
    DoutPrefixProvider* dpp;
    // 回填可定位到具体声明的字段错误。
    std::vector<validation_error_t>* errors;
    // 供外层在回调返回后读取最终状态。
    int result;
  };

  // 在备用栈上依次校验声明、建表、建键索引并写入表属性。
  static void create_index_impl(void* user_data) {
    // 还原外层借出的请求和错误列表，所有早退都通过上下文传递状态。
    auto* ctx = static_cast<CreateIndexCtx*>(user_data);
    auto* dpp = ctx->dpp;
    auto* driver = ctx->driver;
    const auto& ns = *ctx->ns;
    const auto& configuration = ctx->configuration->rest_config;
    auto& errors = *ctx->errors;

    // 先连接目标桶，失败时连接函数已填好结果。
    LanceDBConnection* conn = connect(dpp, driver, ns, configuration.vector_bucket_name, ctx->configuration->backend_config, ctx->result);
    if (!conn) {
      return;
    }

    // validate the number of non/filterable metadata keys
    // 分别记录两组声明超限，允许一次报告两处数量问题。
    if (configuration.filterable_metadata_keys.size() > max_filterable_metadata_keys) {
      errors.push_back({"metadataConfiguration.filterableMetadataKeys",
          fmt::format("must not have more than {} keys, got {}",
            max_filterable_metadata_keys, configuration.filterable_metadata_keys.size())});
    }
    // 不可过滤键有独立额度，不与过滤列共用。
    if (configuration.non_filterable_metadata_keys.size() > max_nonfilterable_metadata_keys) {
      errors.push_back({"metadataConfiguration.nonFilterableMetadataKeys",
          fmt::format("must not have more than {} keys, got {}",
            max_nonfilterable_metadata_keys, configuration.non_filterable_metadata_keys.size())});
    }
    // 超限时释放连接，不再为每个键构造错误。
    if (!errors.empty()) {
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    // validate metadata key names
    // 保留已见的过滤列名，按声明次序定位首个非法项。
    std::set<std::string> filterable_names;
    for (unsigned int i = 0; i < configuration.filterable_metadata_keys.size(); ++i) {
      const auto& name = configuration.filterable_metadata_keys[i].name;
      // 错误路径指向对象数组中具体的名称字段。
      if (const auto result = validate_declared_metadata_key_name(name); !result) {
        errors.push_back({fmt::format("metadataConfiguration.filterableMetadataKeys[{}].name", i),
            fmt::format("'{}' {}", name, result.error())});
        break;
      }
      // each key is a column of the table, and a column may be declared only once
      // 插入失败说明同名列已声明，停止检查本组。
      if (!filterable_names.insert(name).second) {
        errors.push_back({fmt::format("metadataConfiguration.filterableMetadataKeys[{}].name", i),
            fmt::format("'{}' must not be duplicated", name)});
        break;
      }
    }
    // 有问题的过滤列不能进入 Arrow 模式。
    if (!errors.empty()) {
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }
    // 不可过滤键是字符串数组，报错直接定位数组下标。
    std::set<std::string> nonfilterable_names;
    for (unsigned int i = 0; i < configuration.non_filterable_metadata_keys.size(); ++i) {
      const auto& name = configuration.non_filterable_metadata_keys[i];
      // 两组键遵循相同的声明命名规则。
      if (const auto result = validate_declared_metadata_key_name(name); !result) {
        errors.push_back({fmt::format("metadataConfiguration.nonFilterableMetadataKeys[{}]", i),
            fmt::format("'{}' {}", name, result.error())});
        break;
      }
      // 在本组内单独判重，跨组冲突留到下一阶段。
      if (!nonfilterable_names.insert(name).second) {
        errors.push_back({fmt::format("metadataConfiguration.nonFilterableMetadataKeys[{}]", i),
            fmt::format("'{}' must not be duplicated", name)});
        break;
      }
    }
    // 本组校验失败也要归还建连时取得的资源。
    if (!errors.empty()) {
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    // verify no overlap between filterable and non-filterable metadata keys.
    // the keys are looked up one by one, and not intersected, so that the error
    // could point at the offending entry of the request
    // 再按输入顺序遍历过滤列，收集所有同时被禁止过滤的键。
    for (unsigned int i = 0; i < configuration.filterable_metadata_keys.size(); ++i) {
      const auto& name = configuration.filterable_metadata_keys[i].name;
      // 同名声明会让过滤许可相互矛盾。
      if (nonfilterable_names.contains(name)) {
        errors.push_back({fmt::format("metadataConfiguration.filterableMetadataKeys[{}].name", i),
            fmt::format("'{}' appears in both filterable and non-filterable metadata keys", name)});
      }
    }
    // 交集非空时停止，尚未创建表。
    if (!errors.empty()) {
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    struct ArrowSchema c_schema;
    // 用请求维度和过滤列生成模式，导出失败仅需释放连接。
    if (int ret = create_table_schema(configuration.dimension, configuration.filterable_metadata_keys, dpp, &c_schema); ret < 0) {
      lancedb_connection_free(conn);
      ctx->result = ret;
      return;
    }
    char* error_message = nullptr;
    LanceDBTable* table = nullptr;
    // 每个协议索引对应一张表，后续初始化失败时这里没有删表回滚。
    if (const LanceDBError result = lancedb_table_create(conn, configuration.index_name.c_str(),
          reinterpret_cast<FFI_ArrowSchema*>(&c_schema),
          nullptr, &table, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector creating index: " << configuration.index_name << ", lancedb error code: " << result << ", error: " << error_message << dendl;
      // 将指定的模式和输入类失败定位到过滤列配置，复制错误文本后释放原串。
      if (result == LANCEDB_SCHEMA || result == LANCEDB_INVALID_INPUT || result == LANCEDB_ARROW || result == LANCEDB_LANCE) {
        errors.push_back({"metadataConfiguration.filterableMetadataKeys", error_message});
        lancedb_free_string(error_message);
        lancedb_connection_free(conn);
        ctx->result = -EINVAL;
        return;
      }
      // 其他错误保留重名等后端语义，清理后交由 REST 层映射。
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      ctx->result = lancedb_error_to_errno(result);
      return;
    }
    // create the main index on the table (vector index will be created only after vectors are added)
    // 对键列允许替换已有标量索引。
    const LanceDBScalarIndexConfig scalar_config = {
      .replace = 1                     // replace existing index
    };
    // 在键上建立 B 树供按键访问，向量近邻索引另由后台维护。
    if (const LanceDBError result = lancedb_table_create_scalar_index(
          table, key_columns, num_key_columns, LANCEDB_INDEX_BTREE, &scalar_config, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector creating scalar index: " << configuration.index_name << "on 'key' columns, error: " << error_message << dendl;
      // 失败只释放表句柄、错误串和连接，重试可能遇到已存在的表。
      lancedb_table_free(table);
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      ctx->result = lancedb_error_to_errno(result);
      return;
    }
    // 键索引成功后记录查询距离，失败时停止后续属性写入。
    if (int ret = set_table_distance_metric(table, configuration.distance_metric, dpp); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = ret;
      return;
    }
    // 最后保存不可过滤键，失败仍保留之前已完成的步骤。
    if (int ret = set_nonfilterable_metadata(table, configuration.non_filterable_metadata_keys, dpp); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = ret;
      return;
    }
    // 全部步骤成功才释放两个句柄并向外层报告零。
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    ctx->result = 0;
    return;
  }

  // 用栈上上下文将建索引操作交给备用栈执行。
  int create_index(const VectorBucketConfig<create_index_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, std::vector<validation_error_t>& errors) {
    // 即使选择本地后端，此入口也要求已解析目标桶模式。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "CreateIndex", configuration);
    // 将调用方的错误列表借给回调，避免复制各字段的校验信息。
    CreateIndexCtx ctx{&operation, driver, &ns, dpp, &errors, 0};
    // 备用栈调用返回后立即读取回调结果，传入的上下文仍在作用域内。
    lancedb_run_on_stack(create_index_impl, &ctx, 256*1024, 1024*1024);
    return ctx.result;
  }

  // delete index

  // 删除目标优先输出完整索引 ARN，否则同时输出桶名和索引名。
  void delete_index_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (index_arn) {
      ::encode_json("indexArn", index_arn->to_string(), f);
    } else {
      ::encode_json("indexName", index_name, f);
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 解析删除目标的两种表示，供上层按桶检查权限。
  void delete_index_t::decode_json(JSONObj* obj) {
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
  }

  // 删除前先探测表是否存在，删除成功后通知后台停止维护。
  int delete_index(const VectorBucketConfig<delete_index_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y) {
    // 缺少目标桶模式时不能继续删除。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "DeleteIndex", configuration);
    int connect_result = 0;
    // 使用独立连接，建连失败直接保留原错误。
    LanceDBConnection* conn = connect(dpp, driver, ns, configuration.vector_bucket_name, operation.backend_config, connect_result);
    if (!conn) {
      return connect_result;
    }
    LanceDBTable* table = nullptr;
    char* open_error_message = nullptr;
    // lancedb API allows to drop a table that does not exist
    // but we want to return ENOENT in this case
    // 先尝试打开表，以区分索引缺失和其他打开故障。
    if (const LanceDBError result = lancedb_connection_open_table(conn,
          configuration.index_name.c_str(), &table, &open_error_message);
        result == LANCEDB_SUCCESS) {
      // 探测成功后只需保留连接，删除按表名进行。
      lancedb_table_free(table);
    } else if (lancedb_error_to_errno(result) == -ENOENT) {
      ldpp_dout(dpp, 10) << "INFO: s3vector index: " << configuration.index_name <<
        " does not exist, and cannot be deleted" << dendl;
      // 明确缺失时释放错误串与连接并返回资源不存在。
      lancedb_free_string(open_error_message);
      lancedb_connection_free(conn);
      return -ENOENT;
    } else {
      // in case of any other failure we will try to delete the index
      ldpp_dout(dpp, 5) << "WARNING: s3vector failed to open index: " << configuration.index_name <<
        " before deleting it. error: " << (open_error_message ? open_error_message : "unknown") << dendl;
      // 其他探测错误清理后仍尝试删除，以实际删表结果为准。
      lancedb_free_string(open_error_message);
    }

    char* error_message;
    // 删除整张表，失败时释放错误串和连接且不发移除通知。
    if (const LanceDBError result = lancedb_connection_drop_table(conn,
          configuration.index_name.c_str(), nullptr, &error_message);
        result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to delete index: " << configuration.index_name << ". error: " << error_message  << dendl;
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      return lancedb_error_to_errno(result);
    }
    // we are not failing the operation if we cannot notify the background process on index removal
    // 删除成功才通知后台移除索引状态，通知返回值不影响本次结果。
    notify_index_remove(dpp, ns, configuration.vector_bucket_name, configuration.index_name);
    lancedb_connection_free(conn);
    return 0;
  }

  // get index

  // 按请求的定位形式输出待查索引。
  void get_index_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (index_arn) {
      ::encode_json("indexArn", index_arn->to_string(), f);
    } else {
      ::encode_json("indexName", index_name, f);
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 解出索引名及所属桶，保留可选的原始 ARN。
  void get_index_t::decode_json(JSONObj* obj) {
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
  }

  // 将表结构和表属性组装成协议中的索引对象。
  void get_index_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    f->open_object_section("index");
    ::encode_json("creationTime", creation_time, f);
    ::encode_json("dataType", data_type, f);
    ::encode_json("dimension", dimension, f);
    ::encode_json("distanceMetric", distance_metric_to_string(distance_metric), f);
    ::encode_json("indexArn", index_arn, f);
    ::encode_json("indexName", index_name, f);
    // 将两种来源的键声明合并到元数据配置下。
    f->open_object_section("metadataConfiguration");
    ::encode_json("nonFilterableMetadataKeys", non_filterable_metadata_keys, f);
    ::encode_json("filterableMetadataKeys", filterable_metadata_keys, f);
    f->close_section();
    ::encode_json("vectorBucketName", vector_bucket_name, f);
    f->close_section();
    f->close_section();
  }


  // 查表并还原建索引参数，缺失的创建时间可用零表示。
  int get_index(const VectorBucketConfig<get_index_t>& operation, const std::string& region, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_index_reply_t& reply) {
    // 未解析桶模式时拒绝读取。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "GetIndex", configuration);
    int connect_result = 0;
    // 用目标桶的后端配置建连，失败不尝试查表。
    LanceDBConnection* conn = connect(dpp, driver, ns, configuration.vector_bucket_name, operation.backend_config, connect_result);
    if (!conn) {
      return connect_result;
    }
    LanceDBTable* table = nullptr;
    char* open_error_message = nullptr;
    // 打不开指定索引时清理连接并保留后端错误。
    if (const LanceDBError err = lancedb_connection_open_table(conn, configuration.index_name.c_str(), &table, &open_error_message); err != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to open index: " << configuration.index_name
        << " in: " << configuration.vector_bucket_name
        << ", error: " << (open_error_message ? open_error_message : "unknown") << dendl;
      lancedb_free_string(open_error_message);
      lancedb_connection_free(conn);
      return lancedb_error_to_errno(err);
    }

    std::shared_ptr<arrow::Schema> schema;
    // 一次导入表结构，供维度和过滤列共用。
    if (int ret = import_table_schema(configuration.index_name, table, dpp, schema); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return ret;
    }
    reply.dimension = 0;
    // 数据列不符合定长约定时释放表和连接，不输出错误维度。
    if (int ret = get_vector_dimension(configuration.index_name, schema, dpp, reply.dimension); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return ret;
    }
    // 不可过滤键单独保存在表属性中，读取失败会中断响应组装。
    if (int ret = get_nonfilterable_metadata(table, dpp, reply.non_filterable_metadata_keys); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return ret;
    }
    // 从非内部字段及其可空性反推过滤声明。
    reply.filterable_metadata_keys = get_filterable_keys_from_schema(schema);

    // 向量元素类型固定，距离从表属性读取，读不到时允许返回未知。
    reply.data_type = "float32";
    reply.distance_metric = get_distance_metric(table, dpp);
    reply.index_name = configuration.index_name;
    reply.vector_bucket_name = configuration.vector_bucket_name;

    // 客户端给出 ARN 时沿用原标识。
    if (configuration.index_arn) {
      reply.index_arn = configuration.index_arn->to_string();
    } else {
      // 仅给名称时用调用方区域和桶命名空间补齐资源标识。
      reply.index_arn = index_arn(
            region,
            ns.name(),
            configuration.vector_bucket_name,
            configuration.index_name).to_string();
    }

    // 取完版本时间再释放表及连接，时间为零不改变成功状态。
    reply.creation_time = get_table_creation_time(table, dpp);
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    return 0;
  }

  // get index stats

  // 统计请求输出解析后的名称对，即使输入曾使用 ARN。
  void get_index_stats_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("indexName", index_name, f);
    ::encode_json("vectorBucketName", vector_bucket_name, f);
    f->close_section();
  }

  // 复用索引资源解析规则定位统计目标。
  void get_index_stats_t::decode_json(JSONObj* obj) {
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
  }

  // 在统计对象内分别返回已索引行数、未索引行数和分段数。
  void get_index_stats_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    f->open_object_section("indexStats");
    ::encode_json("numIndexedRows", num_indexed_rows, f);
    ::encode_json("numUnindexedRows", num_unindexed_rows, f);
    ::encode_json("numIndexSegments", num_index_segments, f);
    f->close_section();
    f->close_section();
  }

  // 查询内部向量索引的覆盖情况，调用方已负责用户权限检查。
  int get_index_stats(const VectorBucketConfig<get_index_stats_t>& operation, rgw::sal::Driver* driver, [[maybe_unused]] const rgw::sal::User* user, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_index_stats_reply_t& reply) {
    // 没有桶模式时先返回参数错误。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "GetIndexStats", configuration);
    int open_result = 0;
    // 通过可复用会话打开表，统计期间保留连接句柄。
    auto table_handle = open_table_with_session_handle(dpp, driver, ns, configuration.vector_bucket_name, configuration.index_name, operation.backend_config, open_result);
    // 此处把所有打开失败统一报告为不存在，未透传具体原因。
    if (!table_handle) {
      return -ENOENT;
    }
    LanceDBTable* table = table_handle.table;
    LanceDBConnection* conn = table_handle.conn_handle.conn;

    char* error_message = nullptr;
    LanceDBIndexStats stats = {};
    // 只查向量索引，键上的 B 树不计入覆盖率。
    if (const auto err = lancedb_table_index_stats(table, vector_index_name, &stats, &error_message);
        err == LANCEDB_SUCCESS) {
      // 后端给出的索引数量在协议中作为分段数。
      reply.num_indexed_rows = stats.num_indexed_rows;
      reply.num_unindexed_rows = stats.num_unindexed_rows;
      reply.num_index_segments = stats.num_indices;
    } else if (err == LANCEDB_INDEX_NOT_FOUND) {
      // benign, expected state: the index metadata exists but the vector index
      // has not been built yet (e.g. before the background rebuild runs). Report
      // all rows as unindexed rather than failing the request.
      // 表存在但向量索引尚未建立时，统计请求仍可成功。
      if (error_message) {
        lancedb_free_string(error_message);
      }
      // 将表的全部行计为未索引，已索引行和分段都为零。
      reply.num_indexed_rows = 0;
      reply.num_unindexed_rows = lancedb_table_count_rows(table);
      reply.num_index_segments = 0;
    } else {
      // a genuine backend failure (IO, corruption, runtime, ...). Do not mask it
      // behind fabricated stats — surface it so GetIndexStats fails cleanly.
      ldpp_dout(dpp, 1) << "ERROR: failed to get index stats for "
          << configuration.index_name << ": "
          << (error_message ? error_message : "unknown") << dendl;
      // 其他统计故障清理可选错误串和两级句柄后统一报内部错误。
      if (error_message) {
        lancedb_free_string(error_message);
      }
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -ERR_INTERNAL_ERROR;
    }

    // 两种成功路径共用表和连接清理。
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    return 0;
  }

  // list indexes

  // 输出索引分页条件和所属向量桶标识。
  void list_indexes_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("maxResults", max_results, f);
    ::encode_json("nextToken", next_token, f);
    ::encode_json("prefix", prefix, f);
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 解码单桶索引列表的页长、游标与名称前缀。
  void list_indexes_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("maxResults", max_results, default_max_results, obj);
    JSONDecoder::decode_json("nextToken", next_token, obj);
    JSONDecoder::decode_json("prefix", prefix, obj);
    // 分页参数不能替代目标桶定位信息。
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);

    // 页长至少为一，后续取本页末项作为续查位置。
    if (max_results < 1 || max_results > 500) {
      throw JSONDecoder::err(fmt::format("maxResults must be between 1 and 500, got {}", max_results));
    }

    // an empty token means that it was not specified
    // 空令牌表示首查，只检查字节数上限。
    if (next_token.length() > 512) {
      throw JSONDecoder::err(fmt::format("nextToken length must be between 1 and 512, got {}", next_token.length()));
    }

    // an empty prefix means that it was not specified
    // 空前缀允许列出全部名称。
    if (prefix.length() > 63) {
      throw JSONDecoder::err(fmt::format("prefix length must be between 1 and 63, got {}", prefix.length()));
    }
  }

  // 每个索引摘要仅输出创建秒值及资源标识。
  void index_summary_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("creationTime", creation_time, f);
    ::encode_json("indexArn", index_arn, f);
    ::encode_json("indexName", index_name, f);
    ::encode_json("vectorBucketName", vector_bucket_name, f);
    f->close_section();
  }

  // 从摘要对象恢复时间与名称字段，不在此打开表。
  void index_summary_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("creationTime", creation_time, obj);
    JSONDecoder::decode_json("indexArn", index_arn, obj);
    JSONDecoder::decode_json("indexName", index_name, obj);
    JSONDecoder::decode_json("vectorBucketName", vector_bucket_name, obj);
  }

  // 将本页摘要逐个写入数组，末页省略续查令牌。
  void list_indexes_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    f->open_array_section("indexes");
    for (const auto& index : indexes) {
      index.dump(f);
    }
    f->close_section();
    // 页内可能没有匹配项，是否续查只看令牌。
    if (!next_token.empty()) {
      ::encode_json("nextToken", next_token, f);
    }
    f->close_section();
  }

  // 先按表名分页再匹配前缀，页长限制的是检查的表名数。
  int list_indexes(const VectorBucketConfig<list_indexes_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, list_indexes_reply_t& reply) {
    // 单桶列举需要明确的存储模式。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "ListIndexes", configuration);
    int connect_result = 0;
    // 连接所属桶的数据库，后续共用连接读取各表时间。
    LanceDBConnection* conn = connect(dpp, driver, ns, configuration.vector_bucket_name, operation.backend_config, connect_result);
    if (!conn) {
      return connect_result;
    }
    // 取得可设置分页条件的表名构造器，失败时释放连接。
    LanceDBTableNamesBuilder* builder = lancedb_connection_table_names_builder(conn);
    if (!builder) {
      lancedb_connection_free(conn);
      return -EIO;
    }
    // list one index more than requested, so that the existence of a next page is known.
    // the extra index is not returned, and would be listed again on the next call
    // 多取一个表名探测是否还有下一页。
    if (builder = lancedb_table_names_builder_limit(builder, configuration.max_results + 1); !builder) {
      lancedb_connection_free(conn);
      return -EIO;
    }
    // 从令牌指定的表名之后开始，避免重复上一页末项。
    if (builder = lancedb_table_names_builder_start_after(builder, configuration.next_token.c_str()); !builder) {
      lancedb_connection_free(conn);
      return -EIO;
    }
    char** table_names;
    size_t name_count;
    char* error_message;
    // 执行后取得表名数组和实际数量，失败释放错误串及连接。
    if (const LanceDBError result = lancedb_table_names_builder_execute(builder, &table_names, &name_count, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector listing indexes of: " << configuration.vector_bucket_name << ", error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      return lancedb_error_to_errno(result);
    }
    const bool has_prefix = !configuration.prefix.empty();
    // 只检查本页范围，额外探测项留给下一次请求。
    const size_t listed_count = std::min<size_t>(configuration.max_results, name_count);
    ldpp_dout(dpp, 20) << "INFO: s3vector listing: " << configuration.vector_bucket_name << ", found: " << listed_count << " indexes" << dendl;
    // 遍历后端返回的原始页，跳过不匹配的表时不补取。
    for (size_t i = 0; i < listed_count; i++) {
      // TODO: once/if this is resolved: https://github.com/lancedb/lancedb/issues/2895 we can prefix filtering at the builder level
      std::string_view name{table_names[i]};
      if (has_prefix) {
        // 前缀不符时也无需开表读取时间。
        if (!name.starts_with(configuration.prefix)) {
          ldpp_dout(dpp, 20) << "INFO: on s3vector listing, index: " << name << " is filtered out" << dendl;
          continue;
        }
      }
      // 上层须已补齐桶 ARN，摘要会沿用其中的区域和账号。
      ceph_assert(configuration.vector_bucket_arn);
      uint64_t creation_time = 0;
      LanceDBTable* table = nullptr;
      char* open_error_message = nullptr;
      // 成功开表才读取首版本时间，取完立即释放该表。
      if (const LanceDBError err = lancedb_connection_open_table(conn, table_names[i], &table, &open_error_message); err == LANCEDB_SUCCESS) {
        creation_time = get_table_creation_time(table, dpp);
        lancedb_table_free(table);
      } else {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to open index: " << name << " in: " << configuration.vector_bucket_name
          << " while listing, error: " << (open_error_message ? open_error_message : "unknown") << dendl;
        // 开表失败仍返回摘要，创建时间沿用零。
        lancedb_free_string(open_error_message);
      }
      // 将名称复制到响应并以桶 ARN 的范围构造索引 ARN。
      reply.indexes.emplace_back(
          creation_time,
          index_arn(
            configuration.vector_bucket_arn->region,
            configuration.vector_bucket_arn->account,
            configuration.vector_bucket_name,
            name).to_string(),
          std::string(name),
          configuration.vector_bucket_name
        );
        ldpp_dout(dpp, 20) << "INFO: on s3vector listing, index: " << name << " is added to list" << dendl;
    }
    // 仅当探测到额外表名时才有下一页。
    if (name_count > listed_count) {
      // more indexes exist beyond this page. note that the token is the last index
      // that was listed, and not the last one that was returned, since the indexes
      // that were filtered out should not be listed again
      // 游标取过滤前最后检查的表名，即使本页没有匹配项也能前进。
      reply.next_token = table_names[listed_count-1];
    }
    // 摘要和游标已独立保存，释放完整数组及连接。
    lancedb_free_table_names(table_names, name_count);
    lancedb_connection_free(conn);
    return 0;
  }

  // vector bucket  operations: create, delete, get, list, put/get/delete policy
  //////////////////////////////////////////////////////////////////////////////

  // delete vector bucket

  // 删除桶时只输出一种桶标识。
  void delete_vector_bucket_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 统一解析待删除的桶名和可选 ARN。
  void delete_vector_bucket_t::decode_json(JSONObj* obj) {
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);
  }

  // 为删桶前的索引检查或清空保存备用栈调用参数。
  struct RemoveIndexesCtx {
    // 指向待检查的向量桶名。
    const std::string* vector_bucket_name;
    // 提供桶后端连接所需的存储驱动。
    rgw::sal::Driver* driver;
    // 保留桶所有者范围以定位数据库和后台状态。
    const bucket_namespace_t* ns;
    // 借用调用方的配置及日志上下文。
    const DoutPrefixProvider* dpp;
    // 为假时仅允许空桶通过，为真时逐表删除。
    bool delete_indexes;
    // 切栈前已确定的后端和存储位置副本。
    BackendConfig backend_config;
    // 返回建连、列举或删表时遇到的失败。
    int result;
  };

  // 列出桶内全部表，按删除开关决定是否允许清空。
  static void remove_indexes_impl(void* user_data) {
    auto* ctx = static_cast<RemoveIndexesCtx*>(user_data);
    const auto* dpp = ctx->dpp;
    const auto& bucket_name = *ctx->vector_bucket_name;

    // 用预解析的位置建连，失败时保留连接函数写入的状态。
    LanceDBConnection* conn = connect(dpp, ctx->driver, *ctx->ns, bucket_name, ctx->backend_config, ctx->result);
    if (!conn) {
      return;
    }
    char** table_names;
    size_t name_count;
    char* error_message;
    // 一次取得待检查的表名，列举失败时不能据此认定为空桶。
    if (const LanceDBError err = lancedb_connection_table_names(conn, &table_names, &name_count, &error_message); err != LANCEDB_SUCCESS) {
      const int result = lancedb_error_to_errno(err);
      // 后端不存在时仍将缺失状态交给上层决定是否继续清理桶元数据。
      if (result == -ENOENT) {
        // the backend of the bucket does not exist, so there are no indexes to check for.
        // the caller is expected to delete the metadata of the bucket regardless
        ldpp_dout(dpp, 5) << "WARNING: the backend of s3vector bucket: " << bucket_name <<
          " does not exist. error: " << error_message << dendl;
      } else {
        ldpp_dout(dpp, 1) << "ERROR: failed to list indexes of s3vector bucket: " << bucket_name << ". error: " << error_message << dendl;
      }
      // 两类列举错误都释放错误串和连接后退出。
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      ctx->result = result;
      return;
    }
    // 未要求清空且仍有表时返回非空错误，不删除任何表。
    if (name_count > 0 && !ctx->delete_indexes) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector bucket: " << bucket_name << " cannot be deleted, it still has " <<
        name_count << " indexes" << dendl;
      lancedb_free_table_names(table_names, name_count);
      lancedb_connection_free(conn);
      ctx->result = -ENOTEMPTY;
      return;
    }
    // 顺序处理列举得到的表，后续失败不会恢复之前已删除的表。
    for (size_t i = 0; i < name_count; ++i) {
      // 逐个按表名删除，只有明确的表缺失可作为已删除继续。
      if (const LanceDBError err = lancedb_connection_drop_table(conn, table_names[i], nullptr, &error_message);
          err == LANCEDB_TABLE_NOT_FOUND) {
        ldpp_dout(dpp, 10) << "INFO: s3vector index: " << table_names[i] << " does not exist" << dendl;
        // 清理并发删除或先前移除留下的缺表错误信息。
        lancedb_free_string(error_message);
      } else if (err != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: failed to delete index: " << table_names[i] << " of s3vector bucket: " <<
          bucket_name << ". error: " << error_message << dendl;
        // 其他删除错误会中止遍历并清理整份名称数组和连接。
        lancedb_free_string(error_message);
        lancedb_free_table_names(table_names, name_count);
        lancedb_connection_free(conn);
        ctx->result = lancedb_error_to_errno(err);
        return;
      } else { // successfully deleted the index
        // we are not failing the operation if we cannot notify the background process on index removal
        // 仅对本次确实删掉的表通知后台移除维护状态。
        notify_index_remove(dpp, *ctx->ns, bucket_name, table_names[i]);
      }
    }
    // 完整遍历或空桶检查通过后释放表名数组。
    lancedb_free_table_names(table_names, name_count);
    ldpp_dout(dpp, 20) << "INFO: deleting in-memory session (if it exists) for bucket: " << bucket_name << dendl;
    // 只通知后台移除缓存项，已取得共享引用的请求仍可保留会话。
    rgw::s3vector::notify_session_delete(dpp, *ctx->ns, bucket_name);
    lancedb_connection_free(conn);
    ctx->result = 0;
  }

  // 为只有桶标识的删除路径重新解析服务端配置。
  int remove_indexes(const DoutPrefixProvider* dpp, rgw::sal::Driver* driver,
      const bucket_namespace_t& ns, const std::string& vector_bucket_name, bool delete_indexes, optional_yield y) {
    // Administrative cleanup has no REST configuration. Resolve on the caller's
    // stack before passing the backend into LanceDB's alternate stack.
    BackendType backend_type;
    const auto backend_name = dpp->get_cct()->_conf.get_val<std::string>("rgw_s3vector_backend");
    // 未识别的后端配置在此按服务端错误处理。
    if (get_backend_type(backend_name, backend_type) < 0) {
      return -EIO;
    }
    StorageMode storage_mode = StorageMode::VECTOR_BUCKET;
    // 仅 RGW 后端查桶，查无此桶时仍按默认位置清理，其他加载错误才中止。
    if (is_rgw_backend(backend_type)) {
      if (int ret = get_bucket_storage_mode(dpp, driver, ns,
          vector_bucket_name, storage_mode, y); ret < 0) {
        return ret;
      }
    }
    // 将模式副本和删除开关传入备用栈，回调结束后读取最终状态。
    RemoveIndexesCtx ctx{&vector_bucket_name, driver, &ns, dpp, delete_indexes, BackendConfig{backend_type, storage_mode}, 0};
    lancedb_run_on_stack(remove_indexes_impl, &ctx, 256*1024, 1024*1024);
    return ctx.result;
  }

  // delete vector bucket policy

  // 删除策略请求只需序列化所属桶标识。
  void delete_vector_bucket_policy_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 解析待移除策略所属的桶，不在解码时更改策略。
  void delete_vector_bucket_policy_t::decode_json(JSONObj* obj) {
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);
  }

  // 此函数仅记录参数并返回零，实际策略属性删除在 REST 操作中完成。
  int delete_vector_bucket_policy(const delete_vector_bucket_policy_t& configuration, DoutPrefixProvider* dpp, optional_yield y) {
    log_configuration(dpp, "DeleteVectorBucketPolicy", configuration);
    // policy TODO: implement
    return 0;
  }

  // create vector bucket

  // 创建桶时只输出请求中的新桶名。
  void create_vector_bucket_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("vectorBucketName", vector_bucket_name, f);
    f->close_section();
  }

  // 新桶必须直接提供名称，并通过字节长度检查。
  void create_vector_bucket_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("vectorBucketName", vector_bucket_name, obj, true);
    verify_name(vector_bucket_name);
  }

  // 创建成功后按协议返回向量桶 ARN。
  void create_vector_bucket_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("vectorBucketArn", vector_bucket_arn, f);
    f->close_section();
  }

  // 在备用栈上验证新桶数据位置所需的请求上下文。
  struct CreateVectorBucketCtx {
    // 引用新桶名称和创建时选定的后端。
    const VectorBucketConfig<create_vector_bucket_t>* configuration;
    // 用于向 RGW 提供者传递存储驱动。
    rgw::sal::Driver* driver;
    // 区分不同所有者的同名新桶。
    const bucket_namespace_t* ns;
    // 供短连接读取配置并关联请求。
    DoutPrefixProvider* dpp;
    // 回传连接及列举是否成功。
    int result;
  };

  // 通过连接并列举表验证数据库可用性，此处不写桶元数据。
  static void create_vector_bucket_impl(void* user_data) {
    auto* ctx = static_cast<CreateVectorBucketCtx*>(user_data);
    auto* dpp = ctx->dpp;
    auto* driver = ctx->driver;
    const auto& ns = *ctx->ns;
    const auto& bucket_name = ctx->configuration->rest_config.vector_bucket_name;

    // The metadata may not exist yet. Do not cache a session based on a
    // creation default that could change before the bucket is created.
    // 本地或同名普通桶路径此时尚未创建向量桶，短连接不会把临时选择写入会话缓存。
    LanceDBConnection* conn = connect(dpp, driver, ns, bucket_name, ctx->configuration->backend_config, ctx->result);
    if (!conn) {
      return;
    }
    char** table_names;
    size_t name_count;
    char* error_message;
    // 只要求能够列出表，不要求返回数量为零。
    if (const LanceDBError result = lancedb_connection_table_names(conn, &table_names, &name_count, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to verify connectivity for: " << bucket_name << ", error: " << error_message << dendl;
      // 列举失败释放后端消息和连接，将具体状态带回外层。
      lancedb_free_string(error_message);
      lancedb_connection_free(conn);
      ctx->result = lancedb_error_to_errno(result);
      return;
    }
    // 验证结束后不保留表名和连接。
    lancedb_free_table_names(table_names, name_count);
    lancedb_connection_free(conn);
    ctx->result = 0;
  }

  // 在调用方选定创建模式后检查向量桶的数据后端。
  int create_vector_bucket(const VectorBucketConfig<create_vector_bucket_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y) {
    // 未确定创建位置时不能发起验证。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "CreateVectorBucket", configuration);
    // 原生向量桶已由 REST 层预先创建，切栈检查失败时由它尝试回滚该桶。
    CreateVectorBucketCtx ctx{&operation, driver, &ns, dpp, 0};
    lancedb_run_on_stack(create_vector_bucket_impl, &ctx, 256*1024, 1024*1024);
    return ctx.result;
  }

  // get vector bucket

  // 查询桶时按原输入形式输出 ARN 或名称。
  void get_vector_bucket_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 解析桶资源段供上层加载元数据。
  void get_vector_bucket_t::decode_json(JSONObj* obj) {
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);
  }

  // list vector buckets

  // 桶列表只输出分页和前缀条件，无需指定单桶。
  void list_vector_buckets_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("maxResults", max_results, f);
    ::encode_json("nextToken", next_token, f);
    ::encode_json("prefix", prefix, f);
    f->close_section();
  }

  // 解码桶列表条件，缺省页长为五百。
  void list_vector_buckets_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("maxResults", max_results, default_max_results, obj);
    JSONDecoder::decode_json("nextToken", next_token, obj);
    JSONDecoder::decode_json("prefix", prefix, obj);

    // 拒绝零页长和超过五百的请求。
    if (max_results < 1 || max_results > 500) {
      throw JSONDecoder::err(fmt::format("maxResults must be between 1 and 500, got {}", max_results));
    }

    // an empty token means that it was not specified
    // 首次列举允许空游标，最长五百一十二字节。
    if (next_token.length() > 512) {
      throw JSONDecoder::err(fmt::format("nextToken length must be between 1 and 512, got {}", next_token.length()));
    }

    // an empty prefix means that it was not specified
    // 前缀可空，最大长度与桶名上限一致。
    if (prefix.length() > 63) {
      throw JSONDecoder::err(fmt::format("prefix length must be between 1 and 63, got {}", prefix.length()));
    }
  }

  // put vector bucket policy

  // 将策略作为字符串与目标桶标识一起输出。
  void put_vector_bucket_policy_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    ::encode_json("policy", policy, f);
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 读取策略正文和目标桶，对正文做初步语法检查。
  void put_vector_bucket_policy_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("policy", policy, obj, true);
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);

    // 必填字段存在仍可能是空串，需另行拒绝。
    if (policy.empty()) {
      throw JSONDecoder::err("Invalid JSON policy");
    }

    JSONParser parser;
    // 这里只检查嵌套文本能否解析为 JSON，策略语义由上层处理。
    if(!parser.parse(policy.c_str(), policy.length())) {
      throw JSONDecoder::err("Invalid JSON policy");
    }
  }

  // get vector bucket policy

  // 获取策略时只需写出目标桶 ARN 或名称。
  void get_vector_bucket_policy_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (vector_bucket_arn) {
      ::encode_json("vectorBucketArn", vector_bucket_arn->to_string(), f);
    } else {
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    f->close_section();
  }

  // 从获取策略请求中解析目标桶。
  void get_vector_bucket_policy_t::decode_json(JSONObj* obj) {
    decode_vector_bucket_name(vector_bucket_name, vector_bucket_arn, obj);
  }

  // vector operations: put/get/delete/query
  //////////////////////////////////////////

  // put vectors

  // 根据每行实际携带的可选结果生成向量对象。
  void vector_item_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    // 按是否有值输出距离，零距离也会保留。
    if (distance) {
      f->dump_float("distance", *distance);
    }
    // 键始终返回，分量存在时才构造 float32 对象。
    ::encode_json("key", key, f);
    if (data) {
      rgw::s3vector::encode_json("data", *data, f);
    }
    // 元数据非空时按保存的字符串交给编码器。
    if (!metadata.empty()) {
      ::encode_json("metadata", metadata, f);
    }
    f->close_section();
  }

  // 跨执行栈传递已解析的向量批次及校验错误，不复制整批数据。
  struct PutVectorsCtx {
    // 请求持有 Arrow 数组和已确定的后端配置。
    const VectorBucketConfig<put_vectors_t>* configuration;
    // 由存储驱动为目标桶取得连接。
    rgw::sal::Driver* driver;
    // 以目标桶的所有者范围查找共享会话。
    const bucket_namespace_t* ns;
    // 借用当前请求上下文读取配置。
    DoutPrefixProvider* dpp;
    // 供 REST 层构造带字段路径的校验失败响应。
    std::vector<validation_error_t>* errors;
    // 回调通过该值交回写入状态。
    int result;
  };

  // 对照实际表结构校验整批向量，再按键合并写入。
  static void put_vectors_impl(void* user_data) {
    // 从调用方栈上的上下文取得输入和可写错误列表。
    auto* ctx = static_cast<PutVectorsCtx*>(user_data);
    auto* dpp = ctx->dpp;
    auto* driver = ctx->driver;
    const auto& ns = *ctx->ns;
    const auto& configuration = ctx->configuration->rest_config;
    auto& errors = *ctx->errors;

    // 通过会话句柄打开目标表，失败时沿用开表阶段的结果。
    auto table_handle = open_table_with_session_handle(dpp, driver, ns, configuration.vector_bucket_name, configuration.index_name, ctx->configuration->backend_config, ctx->result);
    if (!table_handle) {
      return;
    }
    LanceDBTable* table = table_handle.table;
    LanceDBConnection* conn = table_handle.conn_handle.conn;
    // the arrays that were filled when the request was parsed
    const auto& data = configuration.data;
    // 无键数组时释放已打开的表和连接并返回成功，不提交写入。
    if (!data.keys) {
      ldpp_dout(dpp, 10) << "WARNING: s3vector no vectors provided" << dendl;
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = 0;
      return;
    }

    // get the schema, dimension, and filterable keys from the table
    std::shared_ptr<arrow::Schema> schema;
    // 解析载荷时尚不知道表结构，现在读取维度和额外列的共同依据。
    if (int ret = import_table_schema(configuration.index_name, table, dpp, schema); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = ret;
      return;
    }
    unsigned int dimension = 0;
    // 不能确定定长列表宽度时释放表和连接，保留原错误。
    if (int ret = get_vector_dimension(configuration.index_name, schema, dpp, dimension); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = ret;
      return;
    }
    // 以表中可识别的用户列决定要从元数据提取哪些值。
    const auto filterable_keys = get_filterable_keys_from_schema(schema);

    // the vectors were already validated when the request was parsed, other
    // than their dimension. only the first invalid vector is reported
    // 首行维度与表不符时优先报告第零行。
    if (data.dimension != 0 && data.dimension != dimension) {
      errors.push_back({"vectors[0].data",
        fmt::format("expected dimension {} but got {}", dimension, data.dimension)});
    } else if (data.dimension_mismatch) {
      // 首行符合时再报告解析器记录的第一条异宽向量。
      errors.push_back({fmt::format("vectors[{}].data", data.dimension_mismatch->first),
        fmt::format("expected dimension {} but got {}", dimension, data.dimension_mismatch->second)});
    }
    // 维度错误会阻止整批写入，已经解析的前缀也不提交。
    if (!errors.empty()) {
      for (const auto& error : errors) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector invalid vector. " << error.path << ": " << error.message << dendl;
      }
      // 清理两级句柄，具体行号仍保留在调用方错误列表中。
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }
    // 按同一行号访问键和元数据，数组由请求继续持有。
    const auto& keys = static_cast<const arrow::StringArray&>(*data.keys);
    const auto& metadata = static_cast<const arrow::StringArray&>(*data.metadata);

    // create builders for filterable columns
    // 每个过滤列将声明约束和累积各行值的构造器放在一起。
    struct FilterableBuilder {
      // 决定标量转换方式或列表子元素类型。
      FilterableMetadataType type;
      // 用列名从每行原始 JSON 查找字段。
      std::string name;
      // 缺失时据此决定报错还是补空值。
      bool must_exist;
      // 独占当前列的构造器直到整批转换结束。
      std::unique_ptr<arrow::ArrayBuilder> builder;
    };
    std::vector<FilterableBuilder> filterable_builders;
    // 按模式顺序建立各列，后续拼装批次时必须保持同序。
    for (const auto& fk : filterable_keys) {
      FilterableBuilder fb;
      fb.type = fk.type;
      fb.name = fk.name;
      fb.must_exist = fk.must_exist;
      // 为三种标量选择与建表类型一致的构造器。
      switch (fk.type) {
        case FilterableMetadataType::STRING:
          fb.builder = std::make_unique<arrow::StringBuilder>();
          break;
        case FilterableMetadataType::NUMBER:
          fb.builder = std::make_unique<arrow::DoubleBuilder>();
          break;
        case FilterableMetadataType::BOOLEAN:
          fb.builder = std::make_unique<arrow::BooleanBuilder>();
          break;
        // 列表另有元素构造器，外层记录每一行的列表边界。
        case FilterableMetadataType::STRING_LIST:
          fb.builder = std::make_unique<arrow::ListBuilder>(
              arrow::default_memory_pool(), std::make_unique<arrow::StringBuilder>());
          break;
        // 数字列表的每个元素按双精度保存。
        case FilterableMetadataType::NUMBER_LIST:
          fb.builder = std::make_unique<arrow::ListBuilder>(
              arrow::default_memory_pool(), std::make_unique<arrow::DoubleBuilder>());
          break;
        // 布尔列表与标量布尔列使用同样的元素表示。
        case FilterableMetadataType::BOOLEAN_LIST:
          fb.builder = std::make_unique<arrow::ListBuilder>(
              arrow::default_memory_pool(), std::make_unique<arrow::BooleanBuilder>());
          break;
      }
      // 转移构造器所有权，供所有向量行依次追加。
      filterable_builders.push_back(std::move(fb));
    }

    // 使用已进入数组的行数，避免按请求总数越界读取。
    const unsigned int num_rows = data.num_rows;
    // the filterable metadata columns are extracted from the metadata.
    // this is skipped when the index has no filterable metadata keys
    // 无过滤列时省去再次解析元数据的开销，否则逐行提取。
    for (size_t vi = 0; vi < num_rows && !filterable_builders.empty(); ++vi) {
      const auto vector_key = keys.GetView(vi);
      const auto vector_metadata = metadata.GetView(vi);
      // parse metadata JSON if exists
      // 用空值位图区分缺失元数据和存在的 JSON 文本。
      const bool has_metadata = !metadata.IsNull(vi);
      JSONParser parser;
      // 有文本却不能解析时定位到当前行并停止遍历。
      if (has_metadata && !parser.parse(vector_metadata.data(), vector_metadata.size())) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector invalid metadata JSON for key: " << vector_key << dendl;
        errors.push_back({fmt::format("vectors[{}].metadata", vi), "invalid JSON"});
        break;
      }
      // add filterable metadata columns
      // 整行没有元数据时仍要给每个可选列补一个空值。
      if (!filterable_builders.empty() && !has_metadata) {
        for (auto& fb : filterable_builders) {
          // 遇到必填列即记录缺失路径，当前行不能写入。
          if (fb.must_exist) {
            errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), "field is required"});
            break;
          }
          // 补空值保持列与向量行对齐，这里没有检查追加是否成功。
          fb.builder->AppendNull().ok();
        }
        // 缺必填项则停止整批，否则继续下一行。
        if (!errors.empty()) break;
        continue;
      }
      // 当前行有元数据时才按键查找并校验每个过滤值。
      if (has_metadata && !filterable_builders.empty()) {
        // 只遍历已声明的过滤列，其他字段保留在原始元数据中。
        for (auto& fb : filterable_builders) {
          bool is_list_type = false;
          // 先按声明区分标量和列表，以便校验字段形状。
          switch (fb.type) {
            case FilterableMetadataType::STRING:
            case FilterableMetadataType::NUMBER:
            case FilterableMetadataType::BOOLEAN:
              break;
            case FilterableMetadataType::STRING_LIST:
            case FilterableMetadataType::NUMBER_LIST:
            case FilterableMetadataType::BOOLEAN_LIST:
              is_list_type = true;
              break;
          }
          // 使用声明中的原始键名查找当前对象的值。
          auto* field_obj = parser.find_obj(fb.name);
          if (!field_obj) {
            // 单个字段缺失也受必填约束。
            if (fb.must_exist) {
              errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), "field is required"});
              break;
            }
            // 可选字段缺失只补空值，不影响同一行其他列。
            fb.builder->AppendNull().ok();
            continue;
          }
          // 数组和标量不能互换，即使数组只有一个元素。
          if (is_list_type != field_obj->is_array()) {
            // column/field type mismatch with JSON value type
            errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), "invalid type"});
            break;
          }
          std::vector<std::string> values;
          std::string value_str;
          try {
            // 先取得文本形式的元素序列或单值，再依声明转换。
            if (is_list_type) {
              decode_json_obj(values, field_obj);
            } else {
              decode_json_obj(value_str, field_obj);
            }
          } catch (const JSONDecoder::err& e) {
            ldpp_dout(dpp, 1) << "ERROR: s3vector failed to decode metadata field '"
              << fb.name << "' for key: " << vector_key << ". error: " << e.what() << dendl;
            // 解码异常统一标记为该行该字段的类型错误。
            errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), "invalid type"});
            break;
          }
          // 逐列按建表时选择的构造器类型追加值。
          switch (fb.type) {
            case FilterableMetadataType::STRING:
              // anything can go into a string column
              // 字符串直接使用解码后的文本。
              static_cast<arrow::StringBuilder*>(fb.builder.get())->Append(value_str).ok();
              break;
            case FilterableMetadataType::NUMBER:
              try {
                double val;
                // 数值必须完整解析为双精度，转换错误保留具体原因。
                decode_from_chars(val, value_str);
                static_cast<arrow::DoubleBuilder*>(fb.builder.get())->Append(val).ok();
              } catch (const JSONDecoder::err& err) {
                ldpp_dout(dpp, 1) << "ERROR: s3vector filterable metadata field '"
                  << fb.name << "' for key: " << vector_key << " expected number but got:"  << value_str
                  << ". error: " << err.what() << dendl;
                errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), err.what()});
              }
              break;
            case FilterableMetadataType::BOOLEAN:
              // 仅接受小写真假文本，其他表示记为字段错误。
              if (value_str == "true") {
                static_cast<arrow::BooleanBuilder*>(fb.builder.get())->Append(true).ok();
              } else if (value_str == "false") {
                static_cast<arrow::BooleanBuilder*>(fb.builder.get())->Append(false).ok();
              } else {
                ldpp_dout(dpp, 1) << "ERROR: s3vector filterable metadata field '"
                  << fb.name << "' for key: " << vector_key << " expected boolean but got: " << value_str << dendl;
                errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), "expected boolean"});
              }
              break;
            case FilterableMetadataType::STRING_LIST: {
              auto* list_builder = static_cast<arrow::ListBuilder*>(fb.builder.get());
              auto* value_builder = static_cast<arrow::StringBuilder*>(list_builder->value_builder());
              // 先开始本行列表，再逐个追加字符串，空列表也占一行。
              list_builder->Append().ok();
              for (const auto& v : values) {
                value_builder->Append(v).ok();
              }
              break;
            }
            case FilterableMetadataType::NUMBER_LIST: {
              auto* list_builder = static_cast<arrow::ListBuilder*>(fb.builder.get());
              auto* value_builder = static_cast<arrow::DoubleBuilder*>(list_builder->value_builder());
              // 数值列表先记录行边界，再逐项转换并写入子列。
              list_builder->Append().ok();
              for (const auto& v : values) {
                try {
                  double val;
                  decode_from_chars(val, v);
                  value_builder->Append(val).ok();
                } catch (const JSONDecoder::err& err) {
                  ldpp_dout(dpp, 1) << "ERROR: s3vector filterable metadata field '"
                    << fb.name << "' for key: " << vector_key << " expected number in list but got: " << v
                    << ". error: " << err.what() << dendl;
                  // 任一元素转换失败即停止该列表，已有元素不会单独提交。
                  errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), err.what()});
                  break;
                }
              }
              break;
            }
            case FilterableMetadataType::BOOLEAN_LIST: {
              auto* list_builder = static_cast<arrow::ListBuilder*>(fb.builder.get());
              auto* value_builder = static_cast<arrow::BooleanBuilder*>(list_builder->value_builder());
              // 布尔列表同样先开一行，逐项识别真假文本。
              list_builder->Append().ok();
              for (const auto& v : values) {
                if (v == "true") {
                  value_builder->Append(true).ok();
                } else if (v == "false") {
                  value_builder->Append(false).ok();
                } else {
                  ldpp_dout(dpp, 1) << "ERROR: s3vector filterable metadata field '"
                    << fb.name << "' for key: " << vector_key << " expected boolean in list but got: " << v << dendl;
                  // 遇到非法元素记录所属键并退出元素循环。
                  errors.push_back({fmt::format("vectors[{}].metadata.{}", vi, fb.name), "expected boolean"});
                  break;
                }
              }
              break;
            }
          }
          // 将元素转换失败传出到列循环。
          if (!errors.empty()) break;
        }
      }
      // 当前行失败后停止读后续行。
      if (!errors.empty()) break;
    }

    // 任一字段校验失败都释放表和连接，返回参数错误和具体路径。
    if (!errors.empty()) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    // the values of all the vectors are in one flat array. now that the dimension
    // is known, the list of vectors is built on top of it, without copying the values
    std::shared_ptr<arrow::Array> data_array;
    // 按表中定长列表类型包装扁平浮点数组，复用原有分量缓冲区。
    if (const auto status = arrow::FixedSizeListArray::FromArrays(data.values,
          schema->GetFieldByName(data_field_str)->type()).Value(&data_array); !status.ok()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to build the vectors array: " << status.ToString() << dendl;
      // 包装失败时尚未交给后端，清理句柄并终止。
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    // 先放入与建表顺序一致的三列，再逐列追加提取出的过滤值。
    arrow::ArrayVector arrays = {data.keys, data_array, data.metadata};
    for (auto& fb : filterable_builders) {
      std::shared_ptr<arrow::Array> arr;
      // 取出构造完成的列数组，此处未检查 Finish 的返回状态。
      fb.builder->Finish(&arr).ok();
      arrays.push_back(arr);
    }

    // 按同一模式和实际行数组装单个记录批次。
    auto record_batch = arrow::RecordBatch::Make(schema, num_rows, arrays);
    ldpp_dout(dpp, 20) << "INFO: s3vector created record batch with " << num_rows << " rows" << dendl;
    struct ArrowArray c_array = {};
    struct ArrowSchema c_schema = {};
    // 将批次和模式导出到 C 接口，供后端读取。
    if (const auto status = arrow::ExportRecordBatch(*record_batch, &c_array, &c_schema); !status.ok()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to export record batch to C ABI: " << status.ToString() << dendl;
      // 导出失败时按已设置的释放回调清理模式，再关闭表和连接。
      if (c_schema.release) c_schema.release(&c_schema);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    LanceDBRecordBatchReader* batch_reader = nullptr;
    char* reader_error_message = nullptr;
    // 将导出结构交给 LanceDB 创建合并写入需要的批次读取器。
    if (const auto reader_result = lancedb_record_batch_reader_from_arrow(
        reinterpret_cast<FFI_ArrowArray*>(&c_array),
        reinterpret_cast<FFI_ArrowSchema*>(&c_schema),
        &batch_reader,
        &reader_error_message); reader_result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create record batch reader from arrow arrays: "
          << (reader_error_message ? reader_error_message : "unknown") << dendl;
      // 创建失败后仅调用仍有效的数组和模式释放回调，再关闭句柄。
      lancedb_free_string(reader_error_message);
      if (c_array.release) c_array.release(&c_array);
      if (c_schema.release) c_schema.release(&c_schema);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = -EINVAL;
      return;
    }

    // upsert data into table: update existing keys, insert new ones
    ldpp_dout(dpp, 10) << "INFO: s3vector attempting to upsert " << num_rows << " vectors with dimension " << dimension << dendl;
    // 键命中则更新整行，未命中则插入整行。
    const LanceDBMergeInsertConfig merge_config = {
      .when_matched_update_all = 1,
      .when_not_matched_insert_all = 1
    };
    char* error_message;
    // 仅以内部键列匹配，整批一次交给合并接口。
    const LanceDBError result = lancedb_table_merge_insert(
          table,
          batch_reader,
          key_columns,
          num_key_columns,
          &merge_config,
          &error_message);

    // 合并失败时清理句柄并跳过通知，即使返回 LANCEDB_RETRY 也只上报 -EAGAIN。
    if (result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to upsert record batch to index. error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      ctx->result = lancedb_error_to_errno(result);
      return;
    }
    // we are not failing the operation if we cannot notify the background process on index update
    // 管理器按命名空间、桶和索引登记待维护项，不接管请求的 Arrow 数组。
    notify_index_update(dpp, ns, configuration.vector_bucket_name, configuration.index_name, num_rows);
    // 合并成功后即使通知失败也返回成功，无需等待后台重建索引。
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    ctx->result = 0;
  }

  // 在进入备用栈前按请求总数检查写入批量。
  int put_vectors(const VectorBucketConfig<put_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, std::vector<validation_error_t>& errors) {
    // 必须已由上层确定桶的数据位置。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& data = operation.rest_config.data;
    // 采用解析器计入的全部向量，包括未追加到数组的超限项。
    const size_t num_vectors = data.num_vectors;
    const size_t max_vectors = dpp->get_cct()->_conf->rgw_s3vector_max_put_vectors;
    // 空批次或超出配置上限时返回针对整个向量数组的校验错误。
    if (num_vectors == 0 || num_vectors > max_vectors) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector invalid number of vectors in request, got "
        << num_vectors << " maximum is " << max_vectors << dendl;
      errors.push_back({"vectors",
        fmt::format("must contain 1-{} items, got {}", max_vectors, num_vectors)});
      return -EINVAL;
    }
    // 切栈调用借用请求数组和错误列表，返回时直接读取栈上结果，后台维护另行通知。
    PutVectorsCtx ctx{&operation, driver, &ns, dpp, &errors, 0};
    lancedb_run_on_stack(put_vectors_impl, &ctx, 256*1024, 1024*1024);
    return ctx.result;
  }

  // get vectors

  // 输出按键读取的目标、键集合和两项返回开关。
  void get_vectors_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (index_arn) {
      ::encode_json("indexArn", index_arn->to_string(), f);
    } else {
      ::encode_json("indexName", index_name, f);
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    ::encode_json("keys", keys, f);
    ::encode_json("returnData", return_data, f);
    ::encode_json("returnMetadata", return_metadata, f);
    f->close_section();
  }

  // 解析索引和必填键列表，独立读取分量与元数据开关。
  void get_vectors_t::decode_json(JSONObj* obj) {
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
    JSONDecoder::decode_json("keys", keys, obj, true);
    JSONDecoder::decode_json("returnData", return_data, obj);
    JSONDecoder::decode_json("returnMetadata", return_metadata, obj);

    // 单次按键读取允许一至一百个键。
    if (keys.empty() || keys.size() > 100) {
      throw JSONDecoder::err(fmt::format("keys array must contain 1-100 items, got {}", keys.size()));
    }

    // 逐键按字节计长，遇到空键或超过一千零二十四字节即拒绝。
    for (const auto& key : keys) {
      if (key.empty() || key.length() > 1024) {
        throw JSONDecoder::err(fmt::format("each key must be 1-1024 characters long, got key of length {}", key.length()));
      }
    }
  }

  // 逐条输出后端命中的向量，未命中的键不补占位项。
  void get_vectors_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    f->open_array_section("vectors");
    for (const auto& vector : vectors) {
      vector.dump(f);
    }
    f->close_section();
    f->close_section();
  }

  // 将多个 Arrow 批次追加到响应，按可选匹配位和列开关筛选。
  int populate_vectors_from_arrow(
      DoutPrefixProvider* dpp,
      struct ArrowArray** c_arrays_ptr,
      size_t count,
      struct ArrowSchema* c_schema_ptr,
      std::vector<vector_item_t>& vectors,
      const std::string& index_name,
      bool use_data,
      bool use_distance,
      bool vector_query,
      bool use_metadata,
      const bool* matches = nullptr) {
    // 先导入各批次共用的模式，失败时归还整组数组与模式。
    const auto schema = arrow::ImportSchema(c_schema_ptr);
    if (!schema.ok()) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to import schema from arrow C ABI for index: " <<
        index_name << ". error: " << schema.status().ToString() << dendl;
      lancedb_free_arrow_arrays(reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr), count);
      lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
      return -EINVAL;
    }

    // the results may be split between several record batches
    // "matches" holds an entry for each row of all batches, in the order of the batches
    // 匹配位按所有批次的行顺序连续排列，换批时不能归零。
    size_t match_index = 0;
    // 依次导入批次，转换失败时释放全部 C 结构并报告错误。
    for (size_t batch = 0; batch < count; ++batch) {
      const auto array = arrow::ImportRecordBatch(reinterpret_cast<struct ArrowArray*>(c_arrays_ptr[batch]), *schema);
      if (!array.ok()) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to import record batch from arrow arrays for index: " <<
          index_name << ". error: " << array.status().ToString() << dendl;
        lancedb_free_arrow_arrays(reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr), count);
        lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
        return -EINVAL;
      }
      const auto& record_batch = *array;
      const auto num_columns = static_cast<unsigned int>(record_batch->num_columns());
      // 按批内行号取值，匹配数组则按跨批行号前进。
      for (auto row = 0U; row < record_batch->num_rows(); row++) {
        // 即使一行被过滤掉也要消耗它对应的匹配位。
        if (matches && !matches[match_index++]) continue;
        vector_item_t vector_item;
        // 请求分量时先建立空数组，数据列为空时仍保留此容器。
        if (use_data) vector_item.data.emplace();
        // 逐列按名称识别结果，允许不同请求投影不同列。
        for (auto col = 0U; col < num_columns; col++) {
          auto column = record_batch->column(col);
          auto field = record_batch->schema()->field(col);

          // 每个结果都需要键，空值时使用空字符串。
          if (field->name() == key_field_str) {
            const auto key_array = std::static_pointer_cast<arrow::StringArray>(column);
            if (!key_array->IsNull(row)) {
              vector_item.key = key_array->GetString(row);
            } else {
              vector_item.key = "";
            }
          } else if (field->name() == data_field_str && vector_item.data) {
            // 仅在启用分量返回时解包定长列表。
            const auto data_array = std::static_pointer_cast<arrow::FixedSizeListArray>(column);
            if (!data_array->IsNull(row)) {
              const auto values = std::static_pointer_cast<arrow::FloatArray>(data_array->values());
              // 用本行在子数组中的起点和固定宽度复制各维分量。
              const auto start = data_array->value_offset(row);
              const auto length = data_array->value_length();
              for (auto i = 0; i < length; i++) {
                vector_item.data->push_back(values->Value(start + i));
              }
            } else {
              ldpp_dout(dpp, 5) << "WARNING: s3vector got no data in record batch for index: " << index_name <<dendl;
            }
          } else if (field->name() == distance_field_str) {
            // 未要求读取距离时跳过，空距离保持未设置。
            if (!use_distance) continue;
            const auto distance_array = std::static_pointer_cast<arrow::FloatArray>(column);
            if (!distance_array->IsNull(row)) {
              vector_item.distance = distance_array->Value(row);
            } else {
              ldpp_dout(dpp, 5) << "WARNING: s3vector got no distance in record batch for index: " << index_name <<dendl;
            }
          } else if (field->name() == metadata_field_str) {
            // 查询可能为过滤而读取元数据，是否写入响应另由开关决定。
            if (!use_metadata) continue;
            const auto metadata_array = std::static_pointer_cast<arrow::StringArray>(column);
            if (!metadata_array->IsNull(row)) {
              vector_item.metadata = metadata_array->GetString(row);
            }
          } else {
            ldpp_dout(dpp, 5) << "WARNING: s3vector got unknown field: " << field->name() <<
              " in record batch for index: " << index_name <<dendl;
            // 其他列不参与向量对象组装。
            continue;
          }
        }
        // 一行的各列都读取后再追加结果。
        vectors.push_back(vector_item);
      }
    }

    // 所有保留字段都已复制，可归还后端数组和模式。
    lancedb_free_arrow_arrays(reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr), count);
    lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
    return 0;
  }

  // 将普通查询或近邻查询结果转换为统一的向量列表。
  int populate_vectors_from_query(
      DoutPrefixProvider* dpp,
      LanceDBQueryResult* query_result,
      std::vector<vector_item_t>& vectors,
      const std::string& index_name,
      bool use_data,
      bool use_distance,
      bool vector_query,
      bool use_metadata) {
    // distance can be used only with vector queries
    // 只有近邻查询才允许请求距离列。
    ceph_assert(!use_distance || vector_query);
    struct ArrowArray** c_arrays_ptr = nullptr;
    struct ArrowSchema* c_schema_ptr = nullptr;
    size_t count_out;
    char* error_message;
    // 一次取得共享模式和记录批次数，转换失败返回后端错误。
    if (const LanceDBError result = lancedb_query_result_to_arrow(
          query_result,
          reinterpret_cast<FFI_ArrowArray***>(&c_arrays_ptr),
          reinterpret_cast<FFI_ArrowSchema**>(&c_schema_ptr),
          &count_out,
          &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to convert query result to arrow arrays for index: " << index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      return lancedb_error_to_errno(result);
    }
    // 零批次是成功的空结果，仍需释放返回的容器。
    if (count_out == 0) {
      // no results
      lancedb_free_arrow_arrays(reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr), count_out);
      lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
      return 0;
    }
    // 非空时由逐批转换函数接管数组和模式的清理。
    return populate_vectors_from_arrow(dpp, c_arrays_ptr, count_out, c_schema_ptr, vectors, index_name, use_data, use_distance, vector_query, use_metadata);
  }

  // 在目标表上构造键集合过滤条件并按请求选择返回列。
  int get_vectors(const VectorBucketConfig<get_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, get_vectors_reply_t& reply) {
    // 未确定桶模式时不打开表。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "GetVectors", configuration);
    int open_result = 0;
    // 保留会话引用直到按键查询结束，打开失败透传原状态。
    auto table_handle = open_table_with_session_handle(dpp, driver, ns, configuration.vector_bucket_name, configuration.index_name, operation.backend_config, open_result);
    if (!table_handle) {
      return open_result;
    }
    LanceDBTable* table = table_handle.table;
    LanceDBConnection* conn = table_handle.conn_handle.conn;

    // 普通查询创建失败时释放表和连接。
    LanceDBQuery* query = lancedb_query_new(table);
    if (!query) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create query for index: " << configuration.index_name << dendl;
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EIO;
    }

    char* error_message;
    {
      // 只读取响应需要的列，键列始终包含在内。
      const auto [columns, count] = get_select_columns(configuration.return_data, configuration.return_metadata);
      // 设置投影失败时释放错误串、查询、表和连接。
      if (const LanceDBError result = lancedb_query_select(query, columns, count, &error_message) ; result != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set select columns for query on index: " << configuration.index_name << ". error: " << error_message << dendl;
        lancedb_free_string(error_message);
        lancedb_query_free(query);
        lancedb_table_free(table);
        lancedb_connection_free(conn);
        return lancedb_error_to_errno(result);
      }
    }

    // build datafusion expression: key IN ("k1", "k2", ...)
    // 为每个请求键构造独立的字符串字面量，避免拼接查询文本。
    std::vector<LanceDBExpr*> key_exprs(configuration.keys.size());
    for (size_t i = 0; i < configuration.keys.size(); ++i) {
      key_exprs[i] = lancedb_expr_literal_string(configuration.keys[i].c_str());
      // 构造中途失败时只释放之前已成功分配的表达式。
      if (!key_exprs[i]) {
        for (size_t j = 0; j < i; ++j) {
          lancedb_expr_free(key_exprs[j]);
        }
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create literal expression for key: " << configuration.keys[i] << dendl;
        // 清理未执行的查询及两级句柄，拒绝不完整的键集合。
        lancedb_query_free(query);
        lancedb_table_free(table);
        lancedb_connection_free(conn);
        return -EINVAL;
      }
    }
    // 以内部键列构造正向集合匹配，假值表示不取反。
    LanceDBExpr* in_expr = lancedb_expr_in_list(
        lancedb_expr_column(key_field),
        key_exprs.data(),
        key_exprs.size(),
        false,
        &error_message);
    // 组合表达式失败时不能继续执行无过滤查询。
    if (!in_expr) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to build filter expression for index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_query_free(query);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EINVAL;
    }
    // 将集合条件交给查询，失败时清理查询资源并转换错误。
    if (const LanceDBError result = lancedb_query_df_filter(query, in_expr, &error_message); result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set filter expression for query on index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_query_free(query);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return lancedb_error_to_errno(result);
    }

    // 执行过滤后的查询，空结果句柄表示执行失败。
    LanceDBQueryResult* query_result = lancedb_query_execute(query);
    if (!query_result) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to execute query on index: " << configuration.index_name << dendl;
      lancedb_query_free(query);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EIO;
    }

    // 普通查询不读取距离，转换完成后无论成败都关闭表和连接。
    const auto result = populate_vectors_from_query(dpp, query_result, reply.vectors, configuration.index_name, configuration.return_data, false, false, configuration.return_metadata);
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    return result;
  }

  // list vectors

  // 输出列举条件，内部以行偏移表示续查位置。
  void list_vectors_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (index_arn) {
      ::encode_json("indexArn", index_arn->to_string(), f);
    } else {
      ::encode_json("indexName", index_name, f);
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    ::encode_json("maxResults", max_results, f);
    ::encode_json("nextToken", offset, f);
    ::encode_json("returnData", return_data, f);
    ::encode_json("returnMetadata", return_metadata, f);
    // 仅指定正的分段数时才一并输出段号。
    if (segment_count > 0) {
      ::encode_json("segmentCount", segment_count, f);
      ::encode_json("segmentIndex", segment_index, f);
    }
    f->close_section();
  }

  // 解码向量分页参数，当前仅支持单段扫描。
  void list_vectors_t::decode_json(JSONObj* obj) {
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
    JSONDecoder::decode_json("maxResults", max_results, default_max_results, obj);
    // 先读取字符串令牌，稍后严格转换为无符号行偏移。
    std::string next_token;
    JSONDecoder::decode_json("nextToken", next_token, obj);
    JSONDecoder::decode_json("returnData", return_data, obj);
    JSONDecoder::decode_json("returnMetadata", return_metadata, obj);
    JSONDecoder::decode_json("segmentCount", segment_count, obj);
    JSONDecoder::decode_json("segmentIndex", segment_index, obj);

    // 单页向量数上限为一千，区别于索引列表上限。
    if (max_results < 1 || max_results > 1000) {
      throw JSONDecoder::err(fmt::format("maxResults must be between 1 and 1000, got {}", max_results));
    }

    // according to the AWS spec the "nextToken" should be a string, between 1 and 2048 characters, and be opaque to the client
    // however, in lancedb, fetching all vectors in pages is done using offsets
    // 空令牌从头开始，非空令牌必须整体为合法数字。
    if (!next_token.empty()) {
      decode_from_chars(offset, next_token);
    }

    // segmented listing is not implemented
    // if implemented the segment_count shoud be between 1 and 16, and the segment_index should be between 0 and segment_count-1
    // 零和一均可通过，超过一段的扫描暂不支持。
    if (segment_count > 1) {
      throw JSONDecoder::err(fmt::format("segmented listing is not supported. segmentCount must be 1, got {}", segment_count));
    }
    // 即使未传分段数也只允许第零段。
    if (segment_index != 0) {
      throw JSONDecoder::err(fmt::format("segmented listing is not supported. segmentIndex must be 0, got {}", segment_index));
    }
  }

  // 输出本页向量，存在后续行时才附带字符串令牌。
  void list_vectors_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (!next_token.empty()) {
      ::encode_json("nextToken", next_token, f);
    }
    f->open_array_section("vectors");
    // 按查询返回顺序逐项序列化。
    for (const auto& vector : vectors) {
      vector.dump(f);
    }
    f->close_section();
    f->close_section();
  }

  // 从指定行偏移读取一页向量并计算下次起点。
  int list_vectors(const VectorBucketConfig<list_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, list_vectors_reply_t& reply) {
    // 先检查请求已携带目标桶模式。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "ListVectors", configuration);
    int open_result = 0;
    // 这里通过短连接版本开表，调用方仅取得表句柄。
    LanceDBTable* table = open_table(dpp, driver, ns, configuration.vector_bucket_name, configuration.index_name, operation.backend_config, open_result);
    if (!table) {
      return open_result;
    }

    // 查询创建失败时释放已取得的表。
    LanceDBQuery* query = lancedb_query_new(table);
    if (!query) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create query for index: " << configuration.index_name << dendl;
      lancedb_table_free(table);
      return -EIO;
    }

    char* error_message;
    {
      // 按两个返回开关选择投影，避免无条件读取分量和元数据。
      const auto [columns, count] = get_select_columns(configuration.return_data, configuration.return_metadata);
      // 投影失败清理错误文本、查询和表并返回映射状态。
      if (const LanceDBError result = lancedb_query_select(query, columns, count, &error_message) ; result != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set select columns for query on index: " << configuration.index_name << ". error: " << error_message << dendl;
        lancedb_free_string(error_message);
        lancedb_query_free(query);
        lancedb_table_free(table);
        return lancedb_error_to_errno(result);
      }
    }

    // 只取要求的页长，后续另查总行数判断是否还有下一页。
    if (const LanceDBError result = lancedb_query_limit(query, configuration.max_results, &error_message) ; result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set query limit on index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_query_free(query);
      lancedb_table_free(table);
      return lancedb_error_to_errno(result);
    }

    // 首行无需设置偏移，续查时跳过已返回的行。
    if (configuration.offset > 0) {
      // 偏移设置失败时中止，防止错误地重发第一页。
      if (const LanceDBError result = lancedb_query_offset(query, configuration.offset, &error_message) ; result != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set query offset on index: " << configuration.index_name << ". error: " << error_message << dendl;
        lancedb_free_string(error_message);
        lancedb_query_free(query);
        lancedb_table_free(table);
        return lancedb_error_to_errno(result);
      }
    }

    // 查询执行失败时释放查询和表，按输入输出错误返回。
    LanceDBQueryResult* query_result = lancedb_query_execute(query);
    if (!query_result) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to execute query on index: " << configuration.index_name << dendl;
      lancedb_query_free(query);
      lancedb_table_free(table);
      return -EIO;
    }

    int ret;
    // 结果成功转换为向量后才计算下一页位置。
    if (ret = populate_vectors_from_query(dpp, query_result, reply.vectors, configuration.index_name, configuration.return_data, false, false, configuration.return_metadata); ret == 0) {
      // 另取表行数作比较，游标本身不包含表版本。
      const auto total_row_count = lancedb_table_count_rows(table);
      // 使用本次实际返回数推进，不能直接加请求上限。
      const auto next_offset = reply.vectors.size() + configuration.offset;
      // 起点已达总行数时省略续查令牌。
      if (next_offset < total_row_count) {
        reply.next_token = std::to_string(next_offset);
      }
    }
    // 释放表后返回转换状态。
    lancedb_table_free(table);
    return ret;
  }

  // delete vectors

  // 输出批量删除所针对的索引和键列表。
  void delete_vectors_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (index_arn) {
      ::encode_json("indexArn", index_arn->to_string(), f);
    } else {
      ::encode_json("indexName", index_name, f);
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    ::encode_json("keys", keys, f);
    f->close_section();
  }

  // 解码删除目标并限制一次提交的键数和每个键的长度。
  void delete_vectors_t::decode_json(JSONObj* obj) {
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
    JSONDecoder::decode_json("keys", keys, obj, true);

    // 删除批量允许一至五百个键。
    if (keys.empty() || keys.size() > 500) {
      throw JSONDecoder::err(fmt::format("keys array must contain 1-500 items, got {}", keys.size()));
    }

    // 逐键检查一至一千零二十四字节的长度范围。
    for (const auto& key : keys) {
      if (key.empty() || key.length() > 1024) {
        throw JSONDecoder::err(fmt::format("each key must be 1-1024 characters long, got key of length {}", key.length()));
      }
    }
  }

  // 用键集合删除匹配行，成功后通知后台维护器。
  int delete_vectors(const VectorBucketConfig<delete_vectors_t>& operation, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y) {
    // 缺少桶模式时拒绝发起删除。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "DeleteVectors", configuration);
    int open_result = 0;
    // 打开目标索引并保留会话，失败时不构造删除条件。
    auto table_handle = open_table_with_session_handle(dpp, driver, ns, configuration.vector_bucket_name, configuration.index_name, operation.backend_config, open_result);
    if (!table_handle) {
      return open_result;
    }
    LanceDBTable* table = table_handle.table;
    LanceDBConnection* conn = table_handle.conn_handle.conn;
    // build datafusion expression: key IN ("k1", "k2", ...)
    std::vector<LanceDBExpr*> key_exprs(configuration.keys.size());
    // 将每个键独立编码为字面量，避免将键内容解释成表达式。
    for (size_t i = 0; i < configuration.keys.size(); ++i) {
      key_exprs[i] = lancedb_expr_literal_string(configuration.keys[i].c_str());
      // 部分构造失败时释放已生成的前缀以及表和连接。
      if (!key_exprs[i]) {
        for (size_t j = 0; j < i; ++j) {
          lancedb_expr_free(key_exprs[j]);
        }
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create literal expression for key: " << configuration.keys[i] << dendl;
        lancedb_table_free(table);
        lancedb_connection_free(conn);
        return -EINVAL;
      }
    }
    char* error_message = nullptr;
    // 用正向集合匹配限定删除范围，假值表示不反选。
    LanceDBExpr* in_expr = lancedb_expr_in_list(
        lancedb_expr_column(key_field),
        key_exprs.data(),
        key_exprs.size(),
        false,
        &error_message);
    // 条件构造失败直接终止，不能执行无条件删除。
    if (!in_expr) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to build delete expression for index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EINVAL;
    }
    // 由表接口执行一次条件删除，失败时释放错误信息。
    LanceDBError result = lancedb_table_df_delete(table, in_expr, &error_message);
    if (result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to delete vectors from index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
    }
    // 无论是否成功都先释放表和连接。
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    if (result == LANCEDB_SUCCESS) {
    // upon deleting vectors, it needs to verify whether to re-build the index
      // 通知中的数量是请求键数，不能据此推算实际删除行数。
      notify_index_delete(dpp, ns, configuration.vector_bucket_name, configuration.index_name, configuration.keys.size());
    }
    // 后台通知不改变前台删除结果。
    return lancedb_error_to_errno(result);
  }

  // query vectors

  // 输出近邻查询的索引标识、查询向量和过滤选项。
  void query_vectors_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    // 没有过滤文本时省略该字段。
    if (!filter.empty()) {
      ::encode_json("filter", filter, f);
    }
    if (index_arn) {
      ::encode_json("indexArn", index_arn->to_string(), f);
    } else {
      ::encode_json("indexName", index_name, f);
      ::encode_json("vectorBucketName", vector_bucket_name, f);
    }
    // 查询分量仍使用协议约定的 float32 包装。
    rgw::s3vector::encode_json("queryVector", query_vector, f);
    ::encode_json("returnDistance", return_distance, f);
    ::encode_json("returnMetadata", return_metadata, f);
    ::encode_json("topK", top_k, f);
    ::encode_json("postFiltering", post_filtering, f);
    if (explain_plan) {
      ::encode_json("explainPlan", explain_plan, f);
    }
    if (explain_only) {
      ::encode_json("explainOnly", explain_only, f);
    }
    f->close_section();
  }

  // 解析近邻查询参数，过滤文本的进一步解析由 REST 调用方负责。
  void query_vectors_t::decode_json(JSONObj* obj) {
    JSONDecoder::decode_json("filter", filter, obj);
    // 先确定目标索引，再从嵌套数组解出查询向量。
    decode_index_name(vector_bucket_name, index_name, index_arn, obj);
    rgw::s3vector::decode_json("queryVector", query_vector, obj);
    JSONDecoder::decode_json("returnDistance", return_distance, obj);
    JSONDecoder::decode_json("returnMetadata", return_metadata, obj);
    // 请求必须明确给出需要的最近邻数量。
    JSONDecoder::decode_json("topK", top_k, obj, true);
    JSONDecoder::decode_json("postFiltering", post_filtering, obj);
    JSONDecoder::decode_json("explainPlan", explain_plan, obj);
    JSONDecoder::decode_json("explainOnly", explain_only, obj);

    // 请求上限在应用后过滤候选倍率之前检查。
    if (top_k < 1 || top_k > max_top_k) {
      throw JSONDecoder::err(fmt::format("topK must be between 1 and {}, got {}", max_top_k, top_k));
    }

    // 先拒绝空向量，与索引维度是否一致要等开表后判断。
    if (query_vector.empty()) {
      throw JSONDecoder::err("queryVector cannot be empty");
    }

  }

  // 序列化近邻查询结果，距离名称来自表属性。
  void query_vectors_reply_t::dump(ceph::Formatter* f) const {
    f->open_object_section("");
    if (query_plan) {
      ::encode_json("queryPlan", *query_plan, f);
    }
    // 没有计划文本时即使零命中也返回距离类型和空数组。
    if (!vectors.empty() || !query_plan) {
      ::encode_json("distanceMetric", distance_metric_to_string(distance_metric), f);
      f->open_array_section("vectors");
      for (const auto& vector : vectors) {
        vector.dump(f);
      }
      f->close_section();
    }
    f->close_section();
  }

  // 对已授权索引执行近邻查询，按过滤表达式决定是否对候选行再筛选。
  int query_vectors(const VectorBucketConfig<query_vectors_t>& operation, std::optional<JSONParser>& filter, rgw::sal::Driver* driver, const bucket_namespace_t& ns, DoutPrefixProvider* dpp, optional_yield y, query_vectors_reply_t& reply, std::vector<validation_error_t>& errors) {
    // 未解析目标桶模式时在开表前失败。
    if (!operation.backend_config.storage_mode) {
      return -EINVAL;
    }
    const auto& configuration = operation.rest_config;
    log_configuration(dpp, "QueryVectors", configuration);
    int open_result = 0;
    // 打开索引并保留会话供本次查询使用，失败时透传打开状态。
    auto table_handle = open_table_with_session_handle(dpp, driver, ns, configuration.vector_bucket_name, configuration.index_name, operation.backend_config, open_result);
    if (!table_handle) {
      return open_result;
    }
    LanceDBTable* table = table_handle.table;
    LanceDBConnection* conn = table_handle.conn_handle.conn;

    std::shared_ptr<arrow::Schema> schema;
    // 导入模式供维度和过滤列检查，此失败分支只显式释放表。
    if (int ret = import_table_schema(configuration.index_name, table, dpp, schema); ret < 0) {
      lancedb_table_free(table);
      return ret;
    }

    unsigned int table_dimension;
    // 读取定长向量宽度失败时同时关闭表与连接。
    if (int ret = get_vector_dimension(configuration.index_name, schema, dpp, table_dimension); ret < 0) {
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return ret;
    }

    const auto query_dimension = configuration.query_vector.size();
    // 分量数量不等时直接返回参数错误，不创建近邻查询。
    if (table_dimension != query_dimension) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector query vector dimension (" << query_dimension << ") does not match index: " <<
        configuration.index_name << " vector dimension (" << table_dimension << ")" << dendl;
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EINVAL;
    }

    // 将连续浮点分量和分量数交给查询构造器，创建失败则清理句柄。
    LanceDBVectorQuery* query = lancedb_vector_query_new(table, configuration.query_vector.data(), query_dimension);
    if (!query) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to create vector query for index: " << configuration.index_name << dendl;
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EIO;
    }

    char* error_message;

    // parse filter before setting up select columns, since a JSON filter
    // requires the metadata column to be included in the query results
    LanceDBExpr* json_filter_expr = nullptr;
    // 只有上层提供已解析的过滤对象才需检查元数据声明。
    if (filter) {
      // 强制后过滤时传空列集合，让条件改用原始 JSON 求值。
      const auto filterable_keys = configuration.post_filtering
          ? std::vector<filterable_metadata_key_t>{}
          : get_filterable_keys_from_schema(schema);
      std::vector<std::string> nonfilterable_keys;
      // 两种过滤方式都必须读取禁止过滤的键，读取失败不能跳过限制。
      if (int ret = get_nonfilterable_metadata(table, dpp, nonfilterable_keys); ret < 0) {
        lancedb_vector_query_free(query);
        lancedb_table_free(table);
        lancedb_connection_free(conn);
        return ret;
      }
      // 将条件分成后端列谓词和候选行 JSON 谓词，校验问题写入错误列表。
      auto filter_exprs = build_filter_expr(*filter, filterable_keys, nonfilterable_keys, dpp, errors);
      // 无法构造合法条件时释放查询、表和连接并拒绝请求。
      if (!filter_exprs) {
        lancedb_vector_query_free(query);
        lancedb_table_free(table);
        lancedb_connection_free(conn);
        return -EINVAL;
      }
      // 存在列谓词时先交给后端参与候选筛选。
      if (filter_exprs->column_expr) {
        if (const LanceDBError result = lancedb_vector_query_df_filter(query, filter_exprs->column_expr, &error_message); result != LANCEDB_SUCCESS) {
          ldpp_dout(dpp, 1) << "ERROR: s3vector failed to apply column filter for vector query on index: " << configuration.index_name << ". error: " << error_message << dendl;
          lancedb_free_string(error_message);
          // 列谓词设置失败，尚未使用的 JSON 表达式也要释放。
          lancedb_expr_free(filter_exprs->json_expr);
          lancedb_vector_query_free(query);
          lancedb_table_free(table);
          lancedb_connection_free(conn);
          return lancedb_error_to_errno(result);
        }
      }
      // 保留剩余条件，等拿到候选批次再判断。
      json_filter_expr = filter_exprs->json_expr;
    }

    // 即使客户端不取元数据，后过滤也依赖原始 JSON 列。
    const bool need_metadata = configuration.return_metadata || json_filter_expr;
    {
      // 只投影键和必要的元数据，查询向量列单独指定。
      const auto num_columns = need_metadata ? 2UL : 1UL;
      const auto* columns = need_metadata ? key_and_metadata_columns : key_columns;
      // 选择列失败时释放错误串、待用表达式和查询相关句柄。
      if (const LanceDBError result = lancedb_vector_query_select(query, columns, num_columns, &error_message) ; result != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set select columns for vector query on index: " << configuration.index_name << ". error: " << error_message << dendl;
        lancedb_free_string(error_message);
        lancedb_expr_free(json_filter_expr);
        lancedb_vector_query_free(query);
        lancedb_table_free(table);
        lancedb_connection_free(conn);
        return lancedb_error_to_errno(result);
      }
    }

    // 将内部定长向量列指定为近邻搜索目标。
    if (const LanceDBError result = lancedb_vector_query_column(query, data_field, &error_message) ; result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set select columns for vector query on index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      // 搜索列设置失败时不再需要后过滤表达式。
      lancedb_expr_free(json_filter_expr);
      lancedb_vector_query_free(query);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return lancedb_error_to_errno(result);
    }

    // 仅当有 JSON 条件时按配置倍率调整候选数并四舍五入。
    const auto effective_top_k = json_filter_expr
        ? static_cast<unsigned int>(std::lround(configuration.top_k * dpp->get_cct()->_conf->rgw_s3vector_topk_post_filter_factor))
        : configuration.top_k;
    // 将候选上限交给后端，失败时清理表达式、查询、表及连接。
    if (const LanceDBError result = lancedb_vector_query_limit(query, effective_top_k, &error_message) ; result != LANCEDB_SUCCESS) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to set top-k for vector query on index: " << configuration.index_name << ". error: " << error_message << dendl;
      lancedb_free_string(error_message);
      lancedb_expr_free(json_filter_expr);
      lancedb_vector_query_free(query);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return lancedb_error_to_errno(result);
    }

    // get the query plan before execute (explain_plan does NOT consume the query)
    if (configuration.explain_plan || configuration.explain_only) {
      char* plan_str = nullptr;
      if (const LanceDBError result = lancedb_vector_query_explain_plan(query, true, &plan_str, &error_message); result != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to get explain plan for index: " << configuration.index_name << ". error: " << error_message << dendl;
        lancedb_free_string(error_message);
        // non-fatal: continue without the plan
      } else {
        reply.query_plan = std::string(plan_str);
        lancedb_free_string(plan_str);
      }
    }

    // if explain_only, skip query execution entirely
    if (configuration.explain_only) {
      lancedb_vector_query_free(query);
      lancedb_expr_free(json_filter_expr);
      reply.distance_metric = get_distance_metric(table, dpp);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return 0;
    }

    // execute consumes query regardless of success/failure
    // 执行近邻查询，空句柄按执行失败处理。
    LanceDBQueryResult* query_result = lancedb_vector_query_execute(query);
    if (!query_result) {
      ldpp_dout(dpp, 1) << "ERROR: s3vector failed to execute query on index: " << configuration.index_name << dendl;
      // 失败时释放尚未参与匹配的表达式和两级句柄。
      lancedb_expr_free(json_filter_expr);
      lancedb_table_free(table);
      lancedb_connection_free(conn);
      return -EIO;
    }

    int ret;
    // 有剩余条件时先导出候选批次，不能直接生成响应。
    if (json_filter_expr) {
      struct ArrowArray** c_arrays_ptr = nullptr;
      struct ArrowSchema* c_schema_ptr = nullptr;
      size_t count_out;
      // 取得数组、共享模式及批次数，供 JSON 匹配和逐行转换共用。
      if (const LanceDBError result = lancedb_query_result_to_arrow(
            query_result,
            reinterpret_cast<FFI_ArrowArray***>(&c_arrays_ptr),
            reinterpret_cast<FFI_ArrowSchema**>(&c_schema_ptr),
            &count_out,
            &error_message); result != LANCEDB_SUCCESS) {
        ldpp_dout(dpp, 1) << "ERROR: s3vector failed to convert query result to arrow arrays for index: " << configuration.index_name << ". error: " << error_message << dendl;
        // 导出失败时释放错误串、表达式和表，此分支未显式释放连接。
        lancedb_free_string(error_message);
        lancedb_expr_free(json_filter_expr);
        lancedb_table_free(table);
        return lancedb_error_to_errno(result);
      }

      // 匹配结果按行排列，批次数与匹配位数量含义不同。
      bool* matches = nullptr;
      size_t match_count = 0;
      // 只有非空批次集合才提交表达式求值。
      if (count_out > 0) {
        // 对候选批次求出跨批次连续的匹配位，后续按位跳过未命中行。
        if (const LanceDBError result = lancedb_json_matches(
              reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr),
              reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr),
              count_out,
              json_filter_expr,
              &matches,
              &match_count,
              &error_message); result != LANCEDB_SUCCESS) {
          ldpp_dout(dpp, 1) << "ERROR: s3vector failed to apply JSON metadata filter for index: " << configuration.index_name << ". error: " << error_message << dendl;
          // 匹配失败释放错误串、数组、模式和表，此处也未显式释放连接。
          lancedb_free_string(error_message);
          lancedb_free_arrow_arrays(reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr), count_out);
          lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
          lancedb_table_free(table);
          return lancedb_error_to_errno(result);
        }
      }

      // 没有批次时无需匹配，归还空结果结构和未使用的表达式。
      if (count_out == 0) {
        lancedb_free_arrow_arrays(reinterpret_cast<FFI_ArrowArray**>(c_arrays_ptr), count_out);
        lancedb_free_arrow_schema(reinterpret_cast<FFI_ArrowSchema*>(c_schema_ptr));
        lancedb_expr_free(json_filter_expr);
        ret = 0;
      } else {
        // 放大候选数后可能需要按距离裁剪，即使客户端未要求距离也先读取。
        const bool need_distance = configuration.return_distance || (effective_top_k > configuration.top_k);
        // 只转换匹配行，是否返回元数据仍按请求决定。
        ret = populate_vectors_from_arrow(dpp, c_arrays_ptr, count_out, c_schema_ptr, reply.vectors, configuration.index_name,
            false, need_distance, true, configuration.return_metadata, matches);
        // 只有转换成功且命中数超过请求上限时才排序截断。
        if (ret == 0 && reply.vectors.size() > configuration.top_k) {
          // if we received more than k vectors (due to using the factor when post filtering)
          // we return the top k ones based on distance
          // 按距离升序保留最近项，比较器假定每个候选都有距离。
          std::sort(reply.vectors.begin(), reply.vectors.end(),
              [](const vector_item_t& a, const vector_item_t& b) {
                return *a.distance < *b.distance;
              });
          reply.vectors.resize(configuration.top_k);
          // 清除临时距离只发生在截断分支，命中数未超限时不会进入这里。
          if (!configuration.return_distance) {
            // if distance was not asked by the client
            // we remove it from the reply
            for (auto& v : reply.vectors) v.distance.reset();
          }
        }
      }
      // 逐行转换结束后归还匹配位数组。
      lancedb_free_json_matches(matches);
    } else {
      // 没有 JSON 后过滤时直接转换查询结果，无需额外匹配。
      ret = populate_vectors_from_query(dpp, query_result, reply.vectors, configuration.index_name, false, configuration.return_distance, true, configuration.return_metadata);
    }

    // 此时查询已经执行，读取的距离属性只用于响应，读取失败也不覆盖转换结果。
    reply.distance_metric = get_distance_metric(table, dpp);
    lancedb_table_free(table);
    lancedb_connection_free(conn);
    return ret;
  }

}
