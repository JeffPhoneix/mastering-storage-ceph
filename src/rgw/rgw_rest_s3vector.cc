// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "rgw_op.h"
#include "rgw_rest_s3vector.h"
#include "rgw_rest_s3.h"
#include "rgw_s3vector.h"
#include "rgw_process_env.h"
#include "rgw_zone.h"
#include "common/async/yield_context.h"
#include "common/ceph_json.h"
#include "rgw_arn.h"
#include "rgw_account.h"
#include "rgw_zone.h"
#include "rgw_s3vector_background.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw
using rgw::IAM::Policy;
namespace {

// 把向量接口的正文解析、命名空间选择和两层资源授权集中在请求操作中。
class RGWS3VectorBase : public RGWDefaultResponseOp {
protected:
  // 接管处理器预读的正文，认证后才按具体操作解码。
  bufferlist in_data;
  // 保存字段路径和原因，供提前失败或执行完成时构造校验错误。
  std::vector<rgw::s3vector::validation_error_t> validation_errors;
  // 持有当前操作加载的向量桶，供权限检查和执行阶段共用。
  std::unique_ptr<rgw::sal::VectorBucket> vector_bucket;
  // 账号优先于租户作为向量桶的元数据命名空间。
  rgw::s3vector::bucket_namespace_t bucket_ns;
public:
  // 移入请求缓冲区，避免为每个操作再复制一份向量数据。
  explicit RGWS3VectorBase(bufferlist&& data) : in_data(std::move(data)) {}
protected:
  // the namespace of the request is the one of the user making it
  // 按认证结果初始化默认查找范围，随后可由资源 ARN 改写。
  void init_namespace() {
    // 默认租户由认证后的处理器设置。
    bucket_ns.tenant = s->bucket_tenant;
    // 只有请求所有者是账号时才用账号覆盖默认查找范围。
    if (const auto* account_id = std::get_if<rgw_account_id>(&s->owner.id); account_id) {
      bucket_ns.account = *account_id;
    }
  }

  // resolve the backend of the request, and the storage mode of the vector bucket.
  // the vector bucket is looked up in the namespace of the request, so this must be
  // called after resolve_namespace(). the name of the vector bucket is empty when
  // the request has no individual target bucket
  // 在进入数据库调用前确定后端类型和目标桶的存储模式。
  int init_backend(rgw::s3vector::BackendConfig& backend_config,
                   const std::string& vector_bucket_name,
                   optional_yield y) {
    // 后端类型来自网关配置，不能由请求正文指定。
    const auto backend_name = s->cct->_conf.get_val<std::string>("rgw_s3vector_backend");
    // 无法识别的后端使操作初始化失败。
    if (rgw::s3vector::get_backend_type(backend_name, backend_config.backend_type) < 0) {
      return -EINVAL;
    }

    // Resolve storage mode before entering LanceDB's alternate stack.
    // 列举全部向量桶没有单桶目标，跳过存储模式查询。
    if (!vector_bucket_name.empty()) {
      std::unique_ptr<rgw::sal::VectorBucket> bucket;
      // 用已解析的命名空间预读桶，此处的局部句柄只用于选模式。
      int ret = driver->load_vector_bucket(this,
          rgw_bucket(bucket_ns.name(), vector_bucket_name),
          &bucket, y);
      // 建桶前允许目标不存在，其他加载错误直接上交。
      if (ret < 0 && ret != -ENOENT) {
        return ret;
      }
      rgw::s3vector::StorageMode mode;
      // 已存在的网关后端桶读取固定属性，传空指针则按当前配置选模式。
      ret = rgw::s3vector::get_bucket_storage_mode(this,
          ret == 0 && rgw::s3vector::is_rgw_backend(backend_config.backend_type)
              ? bucket.get() : nullptr,
          mode);
      // 已有桶的存储属性缺失或非法时不能继续。
      if (ret < 0) {
        return ret;
      }
      // 缓存选择结果供后端权限检查和执行共用。
      backend_config.storage_mode = mode;
    }
    return 0;
  }

  // 按请求配置类型选择可用的 ARN 字段和后端初始化路径。
  template<typename RestConfig>
  int do_init_processing(rgw::s3vector::VectorBucketConfig<RestConfig>& configuration,
                         optional_yield y) {
    // 分开保存客户端参数与服务端决定的后端配置。
    auto& rest_config = configuration.rest_config;
    auto& backend_config = configuration.backend_config;
    // 清除先前模式，避免无单桶目标时沿用旧值。
    backend_config.storage_mode.reset();

    // 在解码资源标识前建立调用者的默认命名空间。
    init_namespace();

    // 空正文连空参数对象也未提供，直接按参数错误返回。
    if (in_data.length() == 0) {
      ldpp_dout(this, 1) << "ERROR: JSON s3vector payload missing" << dendl;
      return -EINVAL;
    }

    JSONParser parser;
    // 先检查完整 JSON 语法，失败时不访问任何字段。
    if (!parser.parse(in_data.c_str(), in_data.length())) {
      ldpp_dout(this, 1) << "ERROR: failed to parse JSON s3vector payload" << dendl;
      return -EINVAL;
    }
    try {
      // 按具体操作的字段约束解码参数。
      decode_json_obj(rest_config, &parser);
    // 将字段解码异常统一转换为请求参数错误。
    } catch (const JSONDecoder::err& e) {
      ldpp_dout(this, 1) << "ERROR: failed to decode JSON s3vector payload: " << e.what() << dendl;
      return -EINVAL;
    }

    int rc = 0;
    // 编译期选择桶级配置暴露的资源标识。
    if constexpr (requires { rest_config.vector_bucket_arn; }) {
      // 按桶 ARN 解析资源所有者。
      rc = resolve_namespace(rest_config.vector_bucket_arn, y);
    // 索引类请求从索引 ARN 取得所属命名空间。
    } else if constexpr (requires { rest_config.index_arn; }) {
      rc = resolve_namespace(rest_config.index_arn, y);
    }
    // 解析目标账号失败时禁止回退到调用者所在空间。
    if (rc < 0) {
      return rc;
    }
    // ListVectorBuckets has no individual target bucket.
    // 具有桶名字段的操作按解码后的名称查找存储模式。
    if constexpr (requires { rest_config.vector_bucket_name; }) {
      return init_backend(backend_config, rest_config.vector_bucket_name, y);
    } else {
      // 全局列表只需确定后端类型。
      return init_backend(backend_config, std::string{}, y);
    }
  }

  // a vector bucket that is identified by name is looked up in the namespace of
  // the user making the request. one that is identified by ARN is looked up in
  // the namespace of the ARN, which is how the vector buckets of other accounts,
  // and tenants, are reached when their policies allow it. an ARN without an
  // account refers to the namespace of the user
  // 将跨租户或跨账号的资源定位与后续授权分开。
  int resolve_namespace(const boost::optional<rgw::ARN>& arn, optional_yield y) {
    // 未指定外部所有者时保留请求身份提供的查找范围。
    if (!arn || arn->account.empty() || arn->account == bucket_ns.name()) {
      return 0;
    }
    // 不符合账号标识格式的资源所有者按租户名解释。
    if (!rgw::account::validate_id(arn->account)) {
      // the owner of the vector bucket does not belong to an account, and the
      // ARN holds its tenant
      bucket_ns.tenant = arn->account;
      // 清空原账号以便后续名称选择落到目标租户。
      bucket_ns.account.clear();
      return 0;
    }
    RGWAccountInfo info;
    rgw::sal::Attrs attrs;
    RGWObjVersionTracker objv;
    // 跨账号时还需查出实际租户，供普通 S3 后备桶定位。
    const int ret = driver->load_account_by_id(this, y, arn->account, info, attrs, objv);
    // 账号不存在或读取失败都不能继续查桶。
    if (ret < 0) {
      ldpp_dout(this, 5) << "WARNING: failed to load the account of ARN " << *arn
                         << ". error: " << ret << dendl;
      // a vector bucket of an account that does not exist, does not exist
      return (ret == -ENOENT) ? -ENOENT : ret;
    }
    // 分别保存后备桶租户和向量桶账号。
    bucket_ns.tenant = info.tenant;
    bucket_ns.account = arn->account;
    return 0;
  }

  // Check access to the RGW backend, which writes through SAL and bypasses
  // S3 API permission checks.
  // an object operation is verified against any object of the bucket, since
  // LanceDB spreads the data of a vector bucket over objects whose names are not
  // known here. the operations needed by each request were taken from the SAL
  // calls that it makes: note that "s3:GetObject" covers the head of an object as
  // well, and that removing vectors writes deletion files, and deletes nothing
  // Native vector data uses its own bucket's permissions; a separate S3 backing
  // bucket uses that bucket's ACL and policies.
  // 按实际存储方式决定是否还需核对普通 S3 桶权限。
  int verify_backend_permission(const std::string& bucket_name,
                                  const rgw::s3vector::BackendConfig& backend_config,
                                  std::initializer_list<uint64_t> s3_ops,
                                  optional_yield y) {
    // 缺少存储模式时无法判断访问范围，拒绝继续。
    if (!backend_config.storage_mode) {
      return -EINVAL;
    }
    // 本地后端没有额外的 S3 桶授权步骤。
    if (!rgw::s3vector::is_rgw_backend(backend_config.backend_type)) {
      return 0;
    }

    // 原生存储沿用向量操作的授权结果。
    if (rgw::s3vector::uses_vector_bucket_storage(*backend_config.storage_mode)) {
      // The caller has already authorized the S3 Vectors operation. Native
      // storage needs no additional S3 permissions; an owner-only check here
      // would reject access granted by the vector bucket's policy.
      return 0;
    }

    std::unique_ptr<rgw::sal::Bucket> s3_bucket;
    // 独立后备桶按所属租户和桶名查找，不使用账号作为租户。
    int ret = driver->load_bucket(this,
        rgw_bucket(bucket_ns.tenant, bucket_name), &s3_bucket, y);
    // 这里对所有加载错误均返回成功，未对不可读的后备桶求值。
    if (ret < 0) {
      return 0;
    }

    RGWAccessControlPolicy bucket_acl;
    // 单独读取后备桶属性，避免覆盖向量桶的策略上下文。
    auto& attrs = s3_bucket->get_attrs();
    auto aiter = attrs.find(RGW_ATTR_ACL);
    // 有 ACL 时采用持久化的授权信息。
    if (aiter != attrs.end()) {
      auto iter = aiter->second.cbegin();
      try {
        // 从二进制属性恢复后备桶的授权列表。
        bucket_acl.decode(iter);
      // 损坏的 ACL 返回读取错误，不能按缺失处理。
      } catch (buffer::error&) {
        ldpp_dout(this, 0) << "ERROR: could not decode bucket ACL for " << bucket_name << dendl;
        return -EIO;
      }
    } else {
      // 未设置 ACL 时按后备桶所有者构造默认权限。
      bucket_acl.create_default(s3_bucket->get_info().owner, "");
    }

    // 以实际租户为上下文解析后备桶资源策略。
    auto bucket_policy = get_iam_policy_from_attr(
        s->cct, s3_bucket->get_attrs(), bucket_ns.tenant);

    // 逐项核验该操作需要的底层动作，任一拒绝即结束。
    for (const uint64_t s3_op : s3_ops) {
      // 列举以桶为资源，其他动作以桶中任意对象为资源。
      const rgw::ARN arn = (s3_op == rgw::IAM::s3ListBucket) ?
          rgw::ARN(s3_bucket->get_key()) : rgw::ARN(s3_bucket->get_key(), "*");
      // 联合用户与桶的访问列表、资源策略、身份策略和会话策略求值。
      if (!verify_bucket_permission(this, s, arn,
          s->user_acl, bucket_acl, bucket_policy,
          s->iam_identity_policies, s->session_policies, s3_op)) {
        return -EACCES;
      }
    }
    return 0;
  }

  // 将目标向量桶权限材料写入请求状态，供各动作共用。
  int load_vector_bucket_policy_context(const std::string& bucket_name,
                                        optional_yield y) {
    // 用账号优先的命名空间构造向量桶键。
    const rgw_bucket bucket_id(bucket_ns.name(), bucket_name);
    // 操作保留加载出的桶句柄，后续策略读写直接使用。
    int ret = driver->load_vector_bucket(this, bucket_id, &vector_bucket, y);
    // 桶读取失败时不使用请求中原有的权限材料。
    if (ret < 0) {
      // 只有确认桶不存在时才通知后台使缓存会话失效。
      if (ret == -ENOENT) {
        // 通知结果不改变原始加载错误，也不等待后台清理完成。
        rgw::s3vector::notify_session_delete(this, bucket_ns, bucket_id.name);
      }
      ldpp_dout(this, 1) << "ERROR: failed to load s3vector bucket " << bucket_id << ". error: " << ret << dendl;
      return ret;
    }

    // 用正文中的真实桶名和属性替换路径分派时的信息。
    s->bucket_name = bucket_name;
    s->bucket_attrs = vector_bucket->get_attrs();
    // 在请求属性快照中查找桶 ACL。
    auto acl = s->bucket_attrs.find(RGW_ATTR_ACL);
    // 存在显式 ACL 时从属性解码。
    if (acl != s->bucket_attrs.end()) {
      auto iter = acl->second.cbegin();
      try {
        s->bucket_acl.decode(iter);
      // 解码失败按存储错误退出。
      } catch (buffer::error&) {
        return -EIO;
      }
    } else {
      // 无 ACL 属性则以向量桶所有者生成默认列表。
      s->bucket_acl.create_default(vector_bucket->get_info().owner, "");
    }
    // 后续根身份例外以 ACL 提供的所有者为准。
    s->bucket_owner = s->bucket_acl.get_owner();

    try {
      // 按向量桶命名空间解释策略中的主体。
      s->iam_policy = get_iam_policy_from_attr(
          s->cct, s->bucket_attrs, bucket_ns.name());
    // 策略无法读取时返回访问拒绝，避免当作没有策略。
    } catch (const std::exception& e) {
      ldpp_dout(this, 0) << "ERROR: failed to read vector bucket policy: "
                         << e.what() << dendl;
      return -EACCES;
    }
    return 0;
  }

  // 仅供管理桶策略的操作判断所有者根身份例外。
  bool can_bypass_bucket_policy() {

    // If the user is the root account of the bucket owner,
    // and x-amz-confirm-remove-self-bucket-access was not set,
    // then the user can access / modify the bucket policy without policy check.
    // 必须同时满足根身份和未记录移除自身访问权的标记。
    return s->auth.identity->is_root_of(s->bucket_owner.id) &&
           s->bucket_attrs.find(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS) == s->bucket_attrs.end();
  }

  // 在向量桶资源上评估调用方指定的向量动作。
  int verify_vector_bucket_permission(const std::string& bucket_name,
                                      uint64_t iam_op,
                                      optional_yield y) {
    // 先取得实际桶和策略，读取失败保留原错误。
    int ret = load_vector_bucket_policy_context(bucket_name, y);
    if (ret < 0) {
      return ret;
    }

    // 用区域组、目标命名空间和桶名构造向量资源。
    const auto arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name, bucket_ns.name(), bucket_name);
    // 结合请求身份、会话策略和桶策略检查该动作。
    if (!verify_bucket_permission(this, s, arn, s->user_acl, s->bucket_acl,
                                   s->iam_policy, s->iam_identity_policies,
                                   s->session_policies, iam_op)) {
      // 向框架报告授权拒绝，交由统一流程决定是否允许管理员覆盖。
      return -EACCES;
    }
    return 0;
  }

  // 执行阶段出现字段错误时发送独立的 JSON 校验响应。
  void send_validation_error_response() {
    // 先填入客户端可识别的校验错误状态和说明。
    s->err.http_ret = 400;
    s->err.err_code = "ValidationException";
    s->err.message = "The requested action isn't valid.";
    // 保留已设置的校验错误码和 HTTP 状态，登记操作返回值后输出状态行。
    set_req_state_err(s, op_ret);
    dump_errno(s);

    // 先生成完整正文以确定响应长度的字节数。
    const auto body = validation_error_body();
    // 指定自定义错误正文，避免公共路径再生成一份。
    end_header(s, this, "application/json", body.size(), false, true);
    // 头部结束后发送带字段清单的正文。
    dump_body(s, body);
  }

  // the body of the reply to a request that has validation errors
  // 为提前失败和正常完成路径生成相同的校验错误结构。
  std::string validation_error_body() const {
    JSONFormatter f;
    f.open_object_section("");
    // 顶层错误说明概括整个请求失败。
    ::encode_json("code", std::string("ValidationException"), &f);
    ::encode_json("message", std::string("The requested action isn't valid."), &f);
    f.open_array_section("fieldList");
    // 逐项保留字段路径和具体原因，供客户端定位输入问题。
    for (const auto& err : validation_errors) {
      f.open_object_section("");
      ::encode_json("path", err.path, &f);
      ::encode_json("message", err.message, &f);
      f.close_section();
    }
    f.close_section(); // fieldList
    f.close_section(); // root
    std::stringstream ss;
    // 将独立格式化器中的完整对象转成响应字符串。
    f.flush(ss);
    return ss.str();
  }
};

// 在现有向量桶中创建索引，成功后返回索引资源标识。
class RGWS3VectorCreateIndex : public RGWS3VectorBase {
  // 将索引参数与该桶的存储模式一起交给后端。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::create_index_t> configuration;
public:
  // 把创建索引的正文移交给公共解析层。
  explicit RGWS3VectorCreateIndex(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 按向量动作和底层数据访问顺序检查权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector CreateIndex" << dendl;
    // 在目标桶上检查创建索引权限并取得桶句柄。
    int ret = verify_vector_bucket_permission(configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsCreateIndex, y);
    // 向量授权未通过时停止后备桶检查。
    if (ret < 0) {
      return ret;
    }
    // 独立后备桶需允许列举、读取和写入索引对象。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject, rgw::IAM::s3PutObject}, y);
  }

  // 操作名、规范名和类型区分索引创建与其他 POST 请求。
  const char* name() const override { return "s3vector_create_index"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.CreateIndex", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_CREATE_INDEX; }
  // 创建索引要求写操作掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 初始化索引参数并确定目标桶后端。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 建索引依赖授权阶段取得的有效向量桶。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 将后端错误和字段级问题分别保存，供完成阶段选择响应。
    op_ret = rgw::s3vector::create_index(configuration, driver, bucket_ns, this, y, validation_errors);
  }

  // 按字段错误、普通错误或成功三种情况返回结果。
  void send_response() override {
    // 已有字段详情时自定义响应会完成发送，必须立即返回。
    if (op_ret < 0 && !validation_errors.empty()) {
      send_validation_error_response();
      return;
    }
    // 其他非零状态沿用网关错误映射。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 失败时不生成可能误示创建成功的索引 ARN。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    // 用实际命名空间和请求索引名拼出新资源标识。
    rgw::s3vector::create_index_reply_t reply{
      rgw::s3vector::index_arn(s->zonegroup_name, bucket_ns.name(), configuration.rest_config.vector_bucket_name, configuration.rest_config.index_name).to_string()
    };
    const auto f = s->formatter;
    // 将索引标识写入请求格式化器并发送后复位。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 按存储方式安排向量桶元数据与数据库初始化的先后顺序。
class RGWS3VectorCreateVectorBucket : public RGWS3VectorBase {
  // 保存新桶名称和创建时选定的后端模式。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::create_vector_bucket_t> configuration;
public:
  // 接收建桶正文供认证后解析。
  explicit RGWS3VectorCreateVectorBucket(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 新桶尚无资源策略，先检查创建者身份和用户权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector CreateVectorBucket" << dendl;
    // 匿名请求不能取得新桶所有权。
    if (s->auth.identity->is_anonymous()) {
      return -EACCES;
    }

    // 以拟创建的向量桶为授权资源。
    const rgw::ARN arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name, bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    // 允许按用户类型决定是否强制策略授权，账号用户仍要求显式允许。
    if (!verify_user_permission(this, s, arn, rgw::IAM::s3vectorsCreateVectorBucket, false)) {
      return -EACCES;
    }

    // 目标租户与身份租户不同时额外限制身份类型。
    if (s->auth.identity->get_tenant() != s->bucket_tenant) {
      //AssumeRole is meant for cross account access
      // 仅角色身份可通过这里的跨租户检查。
      if (s->auth.identity->get_identity_type() != TYPE_ROLE) {
        ldpp_dout(this, 5) << "WARNING: user cannot create an s3vector bucket in a different tenant"
                        << " (user_id.tenant=" << s->user->get_tenant()
                        << " requested=" << s->bucket_tenant << ")"
                        << dendl;
        return -EACCES;
      }
    }

    // 独立后备桶还需允许列举和写对象。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3PutObject}, y);
  }

  // 为建桶分派提供内部名称、协议名称和操作类型。
  const char* name() const override { return "s3vector_create_vector_bucket"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.CreateVectorBucket", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_CREATE_VECTOR_BUCKET; }
  // 创建桶属于元数据写操作。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 从请求参数和当前配置确定新桶的存储位置。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // create the vector bucket metadata entity, recording the (immutable) storage mode
  // 创建向量桶元数据，原生存储还需选择可建索引的放置位置。
  int create_bucket_entity(rgw::s3vector::StorageMode mode, bool vector_storage, optional_yield y) {
    // 从当前站点取得区域组供归属和放置选择使用。
    const auto& zonegroup = s->penv.site->get_zonegroup();

    rgw::sal::VectorBucket::CreateParams createparams;
    // as with ordinary buckets, a vector bucket belongs to the account of the user
    // creating it, when it has one, and to the user itself otherwise
    // 以请求所有者登记桶，账号成员创建的桶归账号。
    createparams.owner = s->owner.id;
    // 记录区域组标识和请求存储类别作为放置输入。
    createparams.zonegroup_id = zonegroup.id;
    createparams.placement_rule.storage_class = s->info.storage_class;
    // Only native RGW storage needs placement and a bucket index.
    // 仅原生数据需要在当前区域选择放置规则。
    if (vector_storage) {
      // 结合区域组和用户信息选择规则，失败直接上交。
      if (int r = select_bucket_placement(this, zonegroup, s->user->get_info(),
                                          createparams.placement_rule); r < 0) {
        return r;
      }
      // 将规则解析成当前区域实际可用的放置配置。
      createparams.zone_placement = rgw::find_zone_placement(
          this, s->penv.site->get_zone_params(), createparams.placement_rule);
      // 找不到匹配位置时返回位置约束错误。
      if (!createparams.zone_placement) {
        return -ERR_INVALID_LOCATION_CONSTRAINT;
      }
    }
    // 原生模式要求普通桶索引，其他索引类型无法用于此路径。
    if (vector_storage && createparams.zone_placement->index_type != rgw::BucketIndexType::Normal) {
      return -ERR_INVALID_LOCATION_CONSTRAINT;
    }
    // Persist the creation choice so later config changes cannot move the data.
    bufferlist bl;
    // 将创建时的模式写成固定属性，供后续请求读取。
    bl.append(rgw::s3vector::to_string(mode));
    createparams.attrs[RGW_ATTR_S3VECTOR_STORAGE] = std::move(bl);

    // 由持有的桶句柄提交创建参数并返回驱动结果。
    return vector_bucket->create(this, createparams, y);
  }

  // 先排除同名桶，再按后端依赖决定是否需要回滚。
  void execute(optional_yield y) override {
    // 在解析后的命名空间内检查名称占用。
    const rgw_bucket bucket_id(bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    const int ret = driver->load_vector_bucket(this, bucket_id, &vector_bucket, y);
    // 查到已有桶时报告冲突，不能重复初始化其后端。
    if (ret == 0) {
      ldpp_dout(this, 5) << "WARNING: s3vector bucket " << bucket_id << " already exists" << dendl;
      op_ret = -EEXIST;
      return;
    }
    // 仅明确不存在时允许继续创建。
    if (ret != -ENOENT) {
      ldpp_dout(this, 1) << "ERROR: failed to load s3vector bucket " << bucket_id << ". error: " << ret << dendl;
      op_ret = ret;
      return;
    }

    // 解引用前确认已选出存储模式。
    if (!configuration.backend_config.storage_mode) {
      op_ret = -EINVAL;
      return;
    }
    const auto mode = *configuration.backend_config.storage_mode;
    // the storage mode only governs the "rgw" backend; with the "local" backend the
    // data is on the local filesystem and no bucket is involved
    const auto backend_type = configuration.backend_config.backend_type;

    // Native storage needs its bucket index before LanceDB can connect.
    // 只有网关后端且数据存入向量桶自身时才依赖原生索引。
    const bool vector_storage =
        rgw::s3vector::is_rgw_backend(backend_type) &&
        rgw::s3vector::uses_vector_bucket_storage(mode);

    // 原生模式先建实体，数据库连接才能访问桶索引。
    if (vector_storage) {
      op_ret = create_bucket_entity(mode, vector_storage, y);
      // 元数据创建失败时无需启动后端。
      if (op_ret < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to create s3vector bucket " << bucket_id << ". error: " << op_ret << dendl;
        return;
      }
    }

    // Check separate backends before creating metadata so a failed request
    // leaves no bucket behind.
    // 初始化数据库后端，此时独立存储尚未创建向量桶元数据。
    op_ret = rgw::s3vector::create_vector_bucket(configuration, driver, bucket_ns, this, y);
    // 初始化失败时保留后端错误作为请求结果。
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to initialize the backend of s3vector bucket " << bucket_id <<
        ". error: " << op_ret << dendl;
      // Roll back the native bucket created by this request.
      // 只撤销本次已创建的原生桶。
      if (vector_storage) {
        // 回滚允许删除子项，清理失败仅记录且不覆盖原错误。
        if (const int r = vector_bucket->remove(this, true, y); r < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to roll back s3vector bucket " << bucket_id
            << " after backend failure. error: " << r << dendl;
        }
      }
      return;
    }

    // 独立存储在后端成功后才写入桶实体。
    if (!vector_storage) {
      op_ret = create_bucket_entity(mode, vector_storage, y);
      // 此处元数据写失败直接返回，未再次调用后端清理。
      if (op_ret < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to create s3vector bucket " << bucket_id << ". error: " << op_ret << dendl;
        return;
      }
    }
  }

  // 按名称冲突、系统请求和普通成功分别构造建桶结果。
  void send_response() override {
    // 将两种同名错误补充为同一条可读提示。
    if (op_ret == -EEXIST || op_ret == -ERR_BUCKET_EXISTS) {
      s->err.message = "A vector bucket with this name already exists. Choose a different name and try again.";
    }

    // 将操作状态映射到请求并固定使用 JSON 回包。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    s->format = RGWFormat::JSON;
    end_header(s, this, to_mime_type(s->format));
    // 失败时不输出新桶信息。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);
    JSONFormatter f; /* use json formatter for system requests output */

    // 仅成功的系统请求额外返回内部版本和桶信息。
    if (op_ret == 0 && s->system_request) {

      ceph_assert(vector_bucket);
      ceph_assert(!vector_bucket->empty());
      // 分别取桶信息及入口对象版本，二者在响应中独立编码。
      const RGWBucketInfo& info = vector_bucket->get_info();
      const obj_version& ep_objv = vector_bucket->get_version();
      f.open_object_section("info");
      encode_json("entry_point_object_ver", ep_objv, &f);
      encode_json("object_ver", info.objv_tracker.read_version, &f);
      encode_json("bucket_info", info, &f);
      f.close_section();
    }

    // 常规响应按区域组和所有者命名空间返回向量桶 ARN。
    rgw::s3vector::create_vector_bucket_reply_t reply{
      rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name,
        bucket_ns.name(),
        configuration.rest_config.vector_bucket_name).to_string()
    };
    // 将建桶结果追加到本地格式化器并一次发送。
    reply.dump(&f);
    rgw_flush_formatter_and_reset(s, &f);
  }
};

// 删除整个索引，需要与删除单条向量不同的底层对象权限。
class RGWS3VectorDeleteIndex : public RGWS3VectorBase {
  // 保存待删索引及其所在桶的后端配置。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::delete_index_t> configuration;
public:
  // 接管索引删除参数正文。
  explicit RGWS3VectorDeleteIndex(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 在删除索引前依次检查向量桶和实际数据桶。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector DeleteIndex" << dendl;
    // 先按目标向量桶检查索引删除动作。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsDeleteIndex, y);
    // 桶加载或授权失败时保留该错误。
    if (ret < 0) {
      return ret;
    }
    // 清除独立后备桶中的索引对象要求列举、读取和删除权限。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject, rgw::IAM::s3DeleteObject}, y);
  }

  // 以索引删除的名称和类型标识本次 POST。
  const char* name() const override { return "s3vector_delete_index"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.DeleteIndex", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_DELETE_INDEX; }
  // 移除索引按写操作限制。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 解析索引定位信息，确定实际访问的命名空间。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 依赖权限阶段取得的非空桶执行索引删除。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 后端结果交给继承的默认响应逻辑。
    op_ret = rgw::s3vector::delete_index(configuration, driver, bucket_ns, this, y);
  }
};

// 按目标桶标识删除向量桶，保留非递归删除语义。
class RGWS3VectorDeleteVectorBucket : public RGWS3VectorBase {
  // 保存名称或 ARN 解析出的桶及存储模式。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::delete_vector_bucket_t> configuration;
public:
  // 将删除请求正文交给基类暂存。
  explicit RGWS3VectorDeleteVectorBucket(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 删除桶前先检查向量桶动作及后备存储读取权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector DeleteVectorBucket" << dendl;
    // 加载目标桶并核验桶删除权限。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsDeleteVectorBucket, y);
    // 未取得向量桶权限时不继续检查后备存储。
    if (ret < 0) {
      return ret;
    }
    // 此处对后备桶仅要求列举和读对象。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject}, y);
  }

  // 提供桶删除操作的内部名、规范名及类型。
  const char* name() const override { return "s3vector_delete_vector_bucket"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.DeleteVectorBucket", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_DELETE_VECTOR_BUCKET; }
  // 删除桶元数据受写掩码限制。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 统一两种目标表示，供后续阶段引用桶资源。
  int init_processing(optional_yield y) override {
    // 先解码请求并解析可能跨账号的命名空间。
    int ret = do_init_processing(configuration, y);
    // 初始化失败时不能从残缺参数构造资源。
    if (ret < 0) {
      return ret;
    }
    // 仅提供桶名时补出完整 ARN，保留客户端已有的标识。
    if (!configuration.rest_config.vector_bucket_arn) {
      configuration.rest_config.vector_bucket_arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name,
        bucket_ns.name(),
        configuration.rest_config.vector_bucket_name
      );
    }

    // 先把资源部分写入请求，策略加载时再设置实际桶名。
    s->bucket_name = configuration.rest_config.vector_bucket_arn->resource;
    ldpp_dout(this, 20) << "INFO: s3vector bucket ARN: " << configuration.rest_config.vector_bucket_arn.get() << dendl;
    return 0;
  }

  // 使用验证阶段持有的桶句柄执行删除。
  void execute(optional_yield y) override {
    {
      JSONFormatter f;
      configuration.rest_config.dump(&f);
      std::stringstream ss;
      f.flush(ss);
      ldpp_dout(this, 20) << "INFO: executing s3vector DeleteVectorBucket with: " << ss.str() << dendl;
    }
    // 删除依赖非空的目标桶。
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 不要求驱动连同子项一起清除，删除失败由默认响应报告。
    op_ret = vector_bucket->remove(this, false, y);
    if (op_ret < 0) {
      const rgw_bucket bucket_id(bucket_ns.name(), configuration.rest_config.vector_bucket_name);
      ldpp_dout(this, 1) << "ERROR: failed to delete s3vector bucket " << bucket_id << ". error: " << op_ret << dendl;
    }
  }
};

// 同时清除向量桶策略与限制根身份访问的标记。
class RGWS3VectorDeleteVectorBucketPolicy : public RGWS3VectorBase {
  // 保存需要撤销策略的桶定位参数。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::delete_vector_bucket_policy_t> configuration;
public:
  // 接收策略删除请求的原始正文。
  explicit RGWS3VectorDeleteVectorBucketPolicy(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 在当前策略上下文中判断请求者能否撤销策略。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector DeleteVectorBucketPolicy" << dendl;
    // 先取得所有者和访问标记，加载失败不能走根身份例外。
    int ret = load_vector_bucket_policy_context(configuration.rest_config.vector_bucket_name, y);
    if (ret < 0) {
      return ret;
    }

    // 符合所有者根身份例外时直接允许删除策略。
    if (can_bypass_bucket_policy()) {
      return 0;
    }
    // 其余身份以目标向量桶 ARN 为资源。
    const auto arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name, bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    // 综合现有桶策略和调用者权限检查策略删除动作。
    if (!verify_bucket_permission(this, s, arn, s->user_acl, s->bucket_acl,
                                   s->iam_policy, s->iam_identity_policies,
                                   s->session_policies,
                                   rgw::IAM::s3vectorsDeleteVectorBucketPolicy)) {
      // 未获准修改策略时向框架返回访问拒绝。
      return -EACCES;
    }
    return 0;
  }

  // 将策略删除与桶删除区分为不同操作。
  const char* name() const override { return "s3vector_delete_vector_bucket_policy"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.DeleteVectorBucketPolicy", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_DELETE_VECTOR_BUCKET_POLICY; }
  // 删除授权材料属于写操作。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 通过公共解析层确定要移除策略的桶。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 在每轮版本重试中删除两项属性并写回。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 首次更新冲突后最多再进行十五轮刷新与重试。
    op_ret = retry_raced_bucket_write(this, vector_bucket.get(), [this] {
      // 每轮从当前桶重新取得属性，避免覆盖并发写入的其他键。
      rgw::sal::Attrs& attrs = vector_bucket->get_attrs();
      // 删除策略文本，缺少该键也可继续。
      attrs.erase(RGW_ATTR_IAM_POLICY);
      // 同步移除根身份访问限制，避免无策略时残留。
      attrs.erase(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS);
      // 非独占写回桶信息并把冲突码返回重试器。
      op_ret = vector_bucket->put_info(this, false, real_time(), s->yield);
      return op_ret;
    }, y);
  }

// 将最终的策略删除结果转换为无正文成功或错误响应。
void send_response() override {
    // 只在写回成功时选择 HTTP 204。
    if (!op_ret) {
        /* A successful DeleteVectorBucketPolicy returns 204 on success */
        op_ret = STATUS_NO_CONTENT;
    }
    // 将成功状态或负错误码映射到请求并结束响应头。
    if (op_ret) {
        set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");
}
};

// 批量写入向量，解析阶段和执行阶段均可报告字段错误。
class RGWS3VectorPutVectors : public RGWS3VectorBase {
  // 保存直接转换出的向量数组及目标索引配置。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::put_vectors_t> configuration;
public:
  // 取得可能较大的原始向量正文。
  explicit RGWS3VectorPutVectors(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 写入前核对向量写动作与底层对象操作。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector PutVectors" << dendl;
    // 加载向量桶并检查批量写入权限。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsPutVectors, y);
    // 目标桶校验失败时不再查询后备桶。
    if (ret < 0) {
      return ret;
    }
    // 独立存储的写入还会列举和读取已有对象。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject, rgw::IAM::s3PutObject}, y);
  }

  // 用批量写入操作名和类型区分其他向量请求。
  const char* name() const override { return "s3vector_put_vectors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.PutVectors", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_PUT_VECTORS; }
  // 修改索引内容要求写掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // the payload of PutVectors holds the vectors, and may be large. so, it is not
  // decoded into an intermediate representation as done for the other requests.
  // it is parsed directly into the arrays that are written to the index
  // 将大正文直接转成后端写入数组，跳过通用中间对象。
  int init_processing(optional_yield y) override {
    // 分开取得请求参数与服务端后端选项。
    auto& rest_config = configuration.rest_config;
    auto& backend_config = configuration.backend_config;
    // 先清除模式，再以认证身份初始化默认命名空间。
    backend_config.storage_mode.reset();

    init_namespace();

    // 缺少正文时无法解析向量批次。
    if (in_data.length() == 0) {
      ldpp_dout(this, 1) << "ERROR: JSON s3vector payload missing" << dendl;
      return -EINVAL;
    }
    // an invalid vector fails the request here, with a validation error.
    // see error_handler() for the reply
    // 按缓冲区实际字节数解析，首个非法向量可使初始化提前失败。
    if (const int ret = rgw::s3vector::parse_put_vectors(this,
          std::string_view(in_data.c_str(), in_data.length()), rest_config, validation_errors); ret < 0) {
      // 保留解析器返回值和字段清单，供提前失败路径使用。
      return ret;
    }
    // the vectors were converted, the payload is not needed anymore
    // 转换成功即释放原始缓冲区引用，后续使用已构造的数组。
    in_data.clear();

    // 根据索引标识修正命名空间，失败时不再选择后端。
    if (const int ret = resolve_namespace(rest_config.index_arn, y); ret < 0) {
      return ret;
    }
    // 用最终桶名解析存储方式。
    return init_backend(backend_config, rest_config.vector_bucket_name, y);
  }

  // called when the request fails before it is executed. when the payload has an invalid
  // vector, the reply holds the validation error. the parsing of the payload stops at the
  // invalid vector, possibly before the names of the vector bucket and index were read.
  // so, this reply is sent before the permissions of the request are verified
  // 执行前的失败由提前退出流程接收自定义正文。
  int error_handler(int err_no, std::string* error_content, optional_yield y) override {
    // 先保留基类对错误码和正文的处理。
    err_no = RGWS3VectorBase::error_handler(err_no, error_content, y);
    // 仅有负错误及具体字段问题时替换为校验异常。
    if (err_no < 0 && !validation_errors.empty()) {
      s->err.http_ret = 400;
      s->err.err_code = "ValidationException";
      // 交由提前失败流程按正文长度发送 JSON，避免公共错误文档覆盖字段清单。
      *error_content = validation_error_body();
    }
    return err_no;
  }

  // 在取得桶权限后提交已转换的向量批次。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 后端仍可能发现依赖索引定义的校验问题。
    op_ret = rgw::s3vector::put_vectors(configuration, driver, bucket_ns, this, y, validation_errors);
  }

  // 处理已进入执行阶段的写入结果。
  void send_response() override {
    // 有字段错误时发送完整校验响应并停止常规回包。
    if (op_ret < 0 && !validation_errors.empty()) {
      send_validation_error_response();
      return;
    }
    // 其他错误走统一映射，成功无需返回向量数据。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");
  }
};

// 按键从指定索引读取向量。
class RGWS3VectorGetVectors : public RGWS3VectorBase {
  // 保存待查键及返回字段选项。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::get_vectors_t> configuration;
  // 后端填充的向量结果保留到完成阶段。
  rgw::s3vector::get_vectors_reply_t reply;
public:
  // 暂存按键查询的请求体。
  explicit RGWS3VectorGetVectors(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 分别核验向量读取和后备对象读取权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector GetVectors" << dendl;
    // 在向量桶上检查按键读取动作。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsGetVectors, y);
    // 向量权限失败时不进入后备对象检查。
    if (ret < 0) {
      return ret;
    }
    // 读取索引数据需能列举和读取独立后备桶对象。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject}, y);
  }

  // 为按键读取提供操作标识和规范名称。
  const char* name() const override { return "s3vector_get_vectors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.GetVectors", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_GET_VECTORS; }
  // 即使经 POST 分派，按键读取仍使用读掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 用索引定位参数选择桶和存储后端。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 在桶已加载后查询指定键。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 将向量写入结果成员，返回码单独控制回包。
    op_ret = rgw::s3vector::get_vectors(configuration, driver, bucket_ns, this, y, reply);
  }

  // 读取失败时只走错误响应，成功时输出结果对象。
  void send_response() override {
    // 把非零查询结果映射到请求状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 已有错误时禁止输出可能不完整的向量。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    const auto f = s->formatter;
    // 序列化按键查询结果，发送并复位格式化器。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 在索引内按列表请求返回一页向量。
class RGWS3VectorListVectors : public RGWS3VectorBase {
  // 保存索引、分页参数及返回字段选择。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::list_vectors_t> configuration;
  // 持有当前页结果供响应阶段输出。
  rgw::s3vector::list_vectors_reply_t reply;
public:
  // 接管列表参数的正文缓冲区。
  explicit RGWS3VectorListVectors(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 先检查列表动作，再核验索引数据的读取权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector ListVectors" << dendl;
    // 列举向量使用独立于按键读取的授权动作。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsListVectors, y);
    // 保留向量桶校验错误并跳过下一层检查。
    if (ret < 0) {
      return ret;
    }
    // 独立后备桶需允许枚举和读取对象。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject}, y);
  }

  // 为分页列举向量提供名称和请求类型。
  const char* name() const override { return "s3vector_list_vectors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.ListVectors", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_LIST_VECTORS; }
  // 列举不修改向量，按读操作检查掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 从列表参数解析目标索引所在的桶。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 确认授权阶段已取得有效桶后读取一页结果。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 后端根据请求配置填充本页向量及分页信息。
    op_ret = rgw::s3vector::list_vectors(configuration, driver, bucket_ns, this, y, reply);
  }

  // 在发送当前页之前完成状态映射。
  void send_response() override {
    // 把列表错误交给网关统一处理。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 读取失败时不能返回未完成的页面。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    const auto f = s->formatter;
    // 输出本页结果并清空请求格式化器。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

// the vector bucket listing is ordered by bucket name, but has no prefix filtering
// (the "match_prefix" of the underlying omap listing is not exposed by cls_user).
// the markers are used instead to narrow the listing down to the range of the prefix.
// both markers are exclusive

// the greatest name that is guaranteed to be smaller than any name with that prefix
// 用去掉末字节的前缀作为排他下界，保留名称恰好等于前缀的桶。
std::string prefix_start_marker(std::string_view prefix) {
  // a proper prefix of a string is always smaller than the string itself
  return std::string(prefix.substr(0, prefix.size() - 1));
}

// the smallest name that is guaranteed to be greater than any name with that prefix.
// empty if no such name exists, in which case the listing is not bounded from above
// 计算按字节排序的排他上界，空串表示不设上界。
std::string prefix_end_marker(std::string_view prefix) {
  std::string marker(prefix);
  // 从末尾寻找可以递增的字节。
  while (!marker.empty()) {
    // 转为无符号数以正确识别最大字节值。
    const auto last = static_cast<unsigned char>(marker.back());
    // 找到可进位位置就递增并返回已截短的前缀。
    if (last != 0xff) {
      marker.back() = static_cast<char>(last + 1);
      return marker;
    }
    // 末字节已满时移除它并向前进位。
    marker.pop_back();
  }
  // 全部字节都已满时没有有限上界。
  return marker;
}

// 在当前所有者名下分页列举向量桶，并用前缀缩小候选范围。
class RGWS3VectorListVectorBuckets : public RGWS3VectorBase {
  // 记录前缀、续页令牌和单页条数上限。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::list_vector_buckets_t> configuration;
  // 驱动返回的候选桶和下一页标记，过滤只修改桶列表。
  rgw::sal::BucketList listing;
  // 保存区域组的接口名称，供授权和响应构造一致的资源标识。
  std::string zonegroup_name;
public:
  // 暂存全局列桶请求的参数。
  explicit RGWS3VectorListVectorBuckets(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 全局列表按用户及命名空间授权，无需预先加载单桶。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector ListVectorBuckets" << dendl;
    // 匿名身份没有可列举的所有者范围。
    if (s->auth.identity->is_anonymous()) {
      return -EACCES;
    }

    // 取当前区域组的接口名作为资源区域。
    zonegroup_name = s->penv.site->get_zonegroup().api_name;
    // 以命名空间内全部向量桶作为授权范围。
    const auto arn = rgw::s3vector::vector_bucket_arn(zonegroup_name, bucket_ns.name(), "*");
    // 检查用户列桶动作，账号身份仍须获得策略允许。
    if (!verify_user_permission(this, s, arn, rgw::IAM::s3vectorsListVectorBuckets, false)) {
      return -EACCES;
    }
    return 0;
  }

  // 标识列举桶而非列举桶内索引的请求。
  const char* name() const override { return "s3vector_list_vector_buckets"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.ListVectorBuckets", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_LIST_VECTOR_BUCKETS; }
  // 列桶只要求读操作掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 解码分页选项，跳过单桶存储模式查询。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 合并前缀范围与续页位置后请求一页候选桶。
  void execute(optional_yield y) override {
    {
      JSONFormatter f;
      configuration.rest_config.dump(&f);
      std::stringstream ss;
      f.flush(ss);
      ldpp_dout(this, 20) << "INFO: executing s3vector ListVectorBuckets with: " << ss.str() << dendl;
    }

    // 默认从客户端上次收到的标记之后继续。
    std::string start_marker = configuration.rest_config.next_token;
    std::string end_marker;
    // 提供前缀时才收窄两端边界。
    if (!configuration.rest_config.prefix.empty()) {
      // 取更靠后的下界，避免翻页时重新扫描已返回的名称。
      start_marker = std::max(start_marker, prefix_start_marker(configuration.rest_config.prefix));
      // 用前缀的字节进位结果排除后续名称。
      end_marker = prefix_end_marker(configuration.rest_config.prefix);
    }

    // 按请求所有者、目标命名空间及条数上限查询驱动。
    op_ret = driver->list_vector_buckets(this, s->owner.id, bucket_ns.name(),
        start_marker, end_marker, configuration.rest_config.max_results, listing, y);
    // 驱动失败时保留错误并跳过本地筛选。
    if (op_ret < 0) {
      ldpp_dout(this, 20) << "ERROR: failed to execute ListVectorBuckets. error: " << op_ret << dendl;
      return;
    }
    // 下界可能包含相邻名称，仍需逐桶核实前缀。
    if (!configuration.rest_config.prefix.empty()) {
      // the markers only bound the listing to the range of the prefix, so the
      // names at the edges of that range still have to be filtered out here
      // won't be needed once https://tracker.ceph.com/issues/79532 is implemented
      // 从本页移除误入范围的桶，不额外请求补满页面。
      std::erase_if(listing.buckets, [this](const RGWBucketEnt& bucket) {
        // 删除谓词为假表示保留此前缀匹配项。
        if (bucket.bucket.name.starts_with(configuration.rest_config.prefix)) {
          return false;
        }
        ldpp_dout(this, 20) << "INFO: on s3vector listing, vector bucket: " << bucket.bucket.name << " is filtered out" << dendl;
        return true;
      });
    }
  }

  // 将驱动列表转换成向量接口的分页 JSON。
  void send_response() override {
    // 先输出驱动错误对应的 HTTP 状态。
    if (op_ret < 0) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 列举失败不生成空列表冒充成功。
    if (op_ret < 0) {
      return;
    }

    // convert BucketList to AWS S3 Vector Buckets format
    JSONFormatter f;
    f.open_object_section("");
    // 沿用驱动的下一页标记，即使当前页经过过滤。
    if (!listing.next_marker.empty()) {
      ::encode_json("nextToken", listing.next_marker, &f);
    }
    f.open_array_section("vectorBuckets");
    // 只为保留下来的桶构造返回项。
    for (const auto& bucket : listing.buckets) {
      f.open_object_section("");
      // the AWS API encodes timestamps as seconds since the epoch
      // 将创建时刻转换为自纪元起的整秒。
      ::encode_json("creationTime", static_cast<uint64_t>(ceph::real_clock::to_time_t(bucket.creation_time)), &f);
      // 以授权时使用的区域组和命名空间构造每个桶的 ARN。
      const auto arn = rgw::s3vector::vector_bucket_arn(zonegroup_name, bucket_ns.name(), bucket.bucket.name);
      ::encode_json("vectorBucketArn", arn.to_string(), &f);
      ::encode_json("vectorBucketName", bucket.bucket.name, &f);
      f.close_section();
    }
    f.close_section(); // vectorBuckets
    f.close_section(); // root object
    std::stringstream ss;
    // 完成整个页面的编码后一次写入响应。
    f.flush(ss);
    dump_body(s, ss.str());
  }
};

// 查询单个向量桶的标识与创建时间。
class RGWS3VectorGetVectorBucket : public RGWS3VectorBase {
  // 保存客户端指定或按名称补出的桶 ARN。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::get_vector_bucket_t> configuration;
public:
  // 将桶查询参数移交公共解析层。
  explicit RGWS3VectorGetVectorBucket(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 获取桶元数据只检查向量桶读取动作。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector GetVectorBucket" << dendl;
    // 权限求值同时装入目标桶句柄。
    return verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsGetVectorBucket, y);
  }

  // 标明本次读取的是桶自身的元数据。
  const char* name() const override { return "s3vector_get_vector_bucket"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.GetVectorBucket", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_GET_VECTOR_BUCKET; }
  // 获取桶信息使用读掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 统一按名称和按 ARN 查询时的响应标识。
  int init_processing(optional_yield y) override {
    // 先完成参数解析与目标命名空间选择。
    int ret = do_init_processing(configuration, y);
    // 参数失败时不使用尚未初始化的资源标识。
    if (ret < 0) {
      return ret;
    }
    // 只有请求没有 ARN 时才从区域组、命名空间和桶名构造。
    if (!configuration.rest_config.vector_bucket_arn) {
      configuration.rest_config.vector_bucket_arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name,
        bucket_ns.name(),
        configuration.rest_config.vector_bucket_name
      );
    }

    // 把资源部分暂存到请求，供后续阶段使用。
    s->bucket_name = configuration.rest_config.vector_bucket_arn->resource;
    ldpp_dout(this, 20) << "INFO: s3vector bucket ARN: " << configuration.rest_config.vector_bucket_arn.get() << dendl;
    return 0;
  }

  // 权限校验后再次读取桶，以此次加载结果生成响应。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    {
      JSONFormatter f;
      configuration.rest_config.dump(&f);
      std::stringstream ss;
      f.flush(ss);
      ldpp_dout(this, 20) << "INFO: executing s3vector GetVectorBucket with: " << ss.str() << dendl;
    }
    // 使用解析后的桶键，避免把操作名当成真实桶名。
    const rgw_bucket bucket_id(bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    // 更新操作持有的桶句柄，捕获授权后的并发变化。
    op_ret = driver->load_vector_bucket(this, bucket_id, &vector_bucket, y);
    // 重新加载失败时保留原错误，不返回先前快照。
    if (op_ret < 0) {
      // 桶已消失时通知后台清除相应缓存会话。
      if (op_ret == -ENOENT) {
        rgw::s3vector::notify_session_delete(this, bucket_ns, bucket_id.name);
      }
      ldpp_dout(this, 1) << "ERROR: failed to load s3vector bucket " << bucket_id << ". error: " << op_ret << dendl;
    }
  }

  // 成功时输出一个桶对象，失败时只发送错误响应。
  void send_response() override {
    // 将重新加载错误映射为协议状态。
    if (op_ret < 0) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 读取失败后不得再访问桶句柄。
    if (op_ret < 0) {
      return;
    }

    // convert BucketList to AWS S3 Vector Buckets format
    JSONFormatter f;
    f.open_object_section("");
    f.open_object_section("vectorBucket");
    // the AWS API encodes timestamps as seconds since the epoch
    // 以纪元秒输出创建时间，资源标识沿用初始化结果。
    ::encode_json("creationTime", static_cast<uint64_t>(ceph::real_clock::to_time_t(vector_bucket->get_creation_time())), &f);
    ::encode_json("vectorBucketArn", configuration.rest_config.vector_bucket_arn->to_string(), &f);
    // 桶名取自本次成功加载的实体。
    ::encode_json("vectorBucketName", vector_bucket->get_name(), &f);
    f.close_section(); // vectorBucket
    f.close_section(); // root object
    std::stringstream ss;
    // 将单桶 JSON 刷入字符串并发给客户端。
    f.flush(ss);
    dump_body(s, ss.str());
  }
};

// 读取指定索引的定义及资源信息。
class RGWS3VectorGetIndex : public RGWS3VectorBase {
  // 保存索引定位参数和后端存储选择。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::get_index_t> configuration;
  // 持有后端生成的索引说明，供完成阶段编码。
  rgw::s3vector::get_index_reply_t reply;
public:
  // 接管索引查询的 JSON 正文。
  explicit RGWS3VectorGetIndex(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 获取索引定义前依次检查两层读取权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector GetIndex" << dendl;
    // 先核验目标桶上的索引读取动作。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsGetIndex, y);
    // 向量桶加载或权限失败时保留原错误。
    if (ret < 0) {
      return ret;
    }
    // 独立后备桶需要列举和对象读取权限。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject}, y);
  }

  // 以索引定义查询的操作名和类型标识请求。
  const char* name() const override { return "s3vector_get_index"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.GetIndex", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_GET_INDEX; }
  // 获取定义按只读请求限制。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 解码索引标识并确定后端。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 读取定义前要求授权阶段已得到非空桶。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 传入区域组供后端组织索引结果中的资源标识。
    op_ret = rgw::s3vector::get_index(configuration, s->zonegroup_name, driver, bucket_ns, this, y, reply);
  }

  // 将索引读取结果转换为 JSON 响应。
  void send_response() override {
    // 非零结果先走统一状态映射。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 失败时不序列化尚未填好的定义。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    const auto f = s->formatter;
    // 写出索引详情后复位请求格式化器。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 读取索引行数和分段统计，走独立的桶加载路径。
class RGWS3VectorGetIndexStats : public RGWS3VectorBase {
  // 保存统计目标索引及其存储配置。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::get_index_stats_t> configuration;
  // 保存已建索引行数、未建索引行数及分段数。
  rgw::s3vector::get_index_stats_reply_t reply;
public:
  // 暂存统计请求，供初始化阶段解码。
  explicit RGWS3VectorGetIndexStats(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 此钩子直接返回成功，框架仍单独检查身份和操作掩码，此处未检查两类桶权限。
  int verify_permission(optional_yield y) override {
    return 0;
  }

  // 按独立的索引统计操作记录请求。
  const char* name() const override { return "s3vector_get_index_stats"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.GetIndexStats", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_GET_INDEX_STATS; }
  // 框架仍按读掩码检查统计请求。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 从参数解析统计目标与命名空间。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 执行阶段自行确认桶存在，再读取索引统计。
  void execute(optional_yield y) override {
    // 用解析后的所有者和向量桶名构造元数据键。
    const rgw_bucket bucket_id(bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    std::unique_ptr<rgw::sal::VectorBucket> bucket;
    // 使用局部句柄加载桶，未复用策略检查上下文。
    op_ret = driver->load_vector_bucket(this, bucket_id, &bucket, y);
    // 桶加载失败时不能继续访问索引。
    if (op_ret < 0) {
      // 仅缺桶时通知后台失效该桶的会话。
      if (op_ret == -ENOENT) {
        rgw::s3vector::notify_session_delete(this, bucket_ns, bucket_id.name);
      }
      ldpp_dout(this, 1) << "ERROR: failed to load s3vector bucket " << bucket_id << ". error: " << op_ret << dendl;
      return;
    }
    // 后端负责区分尚未建立向量索引与统计读取失败。
    op_ret = rgw::s3vector::get_index_stats(configuration, driver, s->user.get(), bucket_ns, this, y, reply);
  }

  // 仅统计成功时返回各项计数。
  void send_response() override {
    // 保留后端错误对应的协议状态。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 出错后不能把未填充的计数作为零值返回。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    const auto f = s->formatter;
    // 序列化统计结果并刷新请求输出。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 列举桶内索引，兼容桶存在但后端尚未初始化的情况。
class RGWS3VectorListIndexes : public RGWS3VectorBase {
  // 保存索引列表范围及所属向量桶。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::list_indexes_t> configuration;
  // 列表结果可在缺少后端时保持为空。
  rgw::s3vector::list_indexes_reply_t reply;
public:
  // 接管索引列表的分页请求。
  explicit RGWS3VectorListIndexes(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 分别检查向量桶列索引动作与后备数据访问。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector ListIndexes" << dendl;
    // 先加载桶并核验索引列举权限。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsListIndexes, y);
    // 此处桶不存在直接报错，不适用执行阶段的空列表规则。
    if (ret < 0) {
      return ret;
    }
    // 对独立后备桶追加列举和对象读取检查。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject}, y);
  }

  // 以索引列表名称和类型区别向量列表。
  const char* name() const override { return "s3vector_list_indexes"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.ListIndexes", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_LIST_INDEXES; }
  // 列举索引只要求读掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 解析桶名或桶 ARN 及分页要求。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 在已确认桶存在的前提下读取索引列表。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 按名称请求时为后端补齐所属桶 ARN。
    if (!configuration.rest_config.vector_bucket_arn) {
      configuration.rest_config.vector_bucket_arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name,
        bucket_ns.name(),
        configuration.rest_config.vector_bucket_name
      );
    }
    // 将索引列表写入响应成员。
    op_ret = rgw::s3vector::list_indexes(configuration, driver, bucket_ns, this, y, reply);
    // 仅此处后端返回不存在时按尚无索引处理。
    if (op_ret == -ENOENT) {
      // the backend of the bucket does not exist. this happens when the bucket was
      // created, but its backend was never initialized. such a bucket has no indexes,
      // so an empty list is returned, and the bucket could still be deleted
      ldpp_dout(this, 5) << "WARNING: s3vector bucket " << vector_bucket->get_key() <<
        " has no backend. listing no indexes" << dendl;
      // 清除该错误，使完成阶段走正常列表响应。
      op_ret = 0;
    }
  }

  // 用同一成功路径发送实际列表或兼容性空列表。
  void send_response() override {
    // 未转换的错误交给网关状态映射。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 其他后端失败时不输出索引列表。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    const auto f = s->formatter;
    // 输出当前页并复位格式化器。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

// 校验并更新向量桶策略及所有者根身份访问标记。
class RGWS3VectorPutVectorBucketPolicy : public RGWS3VectorBase {
  // 保留拟写入的策略文本和目标桶信息。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::put_vector_bucket_policy_t> configuration;
public:
  // 接管请求正文，授权时仍使用桶上现有的策略。
  explicit RGWS3VectorPutVectorBucketPolicy(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 在替换策略前检查调用者对现有资源的管理权。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector PutVectorBucketPolicy" << dendl;
    // 先加载现有策略、所有者和移除自身访问权的标记。
    int ret = load_vector_bucket_policy_context(configuration.rest_config.vector_bucket_name, y);
    // 上下文不完整时停止，避免误用根身份例外。
    if (ret < 0) {
      return ret;
    }

    // 所有者根身份未被限制时可直接管理策略。
    if (can_bypass_bucket_policy()) {
      return 0;
    }
    // 为其余身份构造目标向量桶的授权资源。
    const auto arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name, bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    // 用当前策略与身份材料核验策略写入动作。
    if (!verify_bucket_permission(this, s, arn, s->user_acl, s->bucket_acl,
                                   s->iam_policy, s->iam_identity_policies,
                                   s->session_policies,
                                   rgw::IAM::s3vectorsPutVectorBucketPolicy)) {
      // 未获准时不进入新策略解析和持久化。
      return -EACCES;
    }
    return 0;
  }

  // 区分策略写入和向量数据写入操作。
  const char* name() const override { return "s3vector_put_vector_bucket_policy"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.PutVectorBucketPolicy", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_PUT_VECTOR_BUCKET_POLICY; }
  // 替换策略要求写操作掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 先解码外层请求，策略语义在执行时检查。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 解析新策略并在版本竞争后重新合并属性。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    try {
      // 以目标命名空间解析策略，是否拒绝无效主体取决于配置。
      const Policy p(s->cct, &bucket_ns.name(), configuration.rest_config.policy,
                      s->cct->_conf.get_val<bool> ("rgw_policy_reject_invalid_principals"));

      // 请求上下文启用阻止公共策略时拒绝公开授权。
      if(s->public_access_block.BlockPublicPolicy && rgw::IAM::is_public(this, p)) {
        op_ret = -EACCES;
        return;
      }
      // 冲突后刷新桶再重做属性修改，最多追加十五轮。
      op_ret = retry_raced_bucket_write(this, vector_bucket.get(), [&p, this] {
              // 每轮重新取得最新属性集，保留本次无关的并发更新。
              rgw::sal::Attrs& attrs = vector_bucket->get_attrs();
              // 清空旧文本后追加已解析策略，避免拼接两份策略。
              attrs[RGW_ATTR_IAM_POLICY].clear();
              attrs[RGW_ATTR_IAM_POLICY].append(p.text);
              // 仅检查确认头是否存在，未按布尔字符串解析头值。
              if (s->info.env->exists("HTTP_X_AMZ_CONFIRM_REMOVE_SELF_BUCKET_ACCESS")) {
                // 保留值为空的属性键即可禁止根身份例外。
                attrs[RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS].clear();
              } else {
                // 未携带确认头时删除旧标记，恢复例外判断。
                attrs.erase(RGW_ATTR_IAM_POLICY_REMOVE_SELF_ACCESS);
              }
              // 将更新后的属性交还桶句柄。
              vector_bucket->set_attrs(attrs);
              // 以非独占方式写回桶信息，返回码决定是否需要刷新重试。
              return vector_bucket->put_info(this, false, real_time(), s->yield); }, y);
    // 策略语法或主体解析失败时按参数错误回报解析原因。
    } catch (rgw::IAM::PolicyParseException& e) {
      ldpp_dout(this, 5) << "failed to parse the policy" << e.what() << dendl;
      op_ret = -EINVAL;
      s->err.message = e.what();
    }
  }

 // 将策略写入结果映射为协议状态。
 void send_response() override {
    // 成功时选择无正文状态码。
    if (!op_ret) {
      op_ret = STATUS_NO_CONTENT;
    }
    // 同时处理成功状态和写入失败的错误映射。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");
    // 此处无条件调用正文输出，即使上面已设置 HTTP 204。
    dump_body(s, configuration.rest_config.policy);
}
};

// 读取向量桶上实际保存的策略文本。
class RGWS3VectorGetVectorBucketPolicy : public RGWS3VectorBase {
  // 保存目标桶定位参数。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::get_vector_bucket_policy_t> configuration;
  // 将策略二进制属性保留到响应编码阶段。
  bufferlist policy;
public:
  // 接管策略读取请求的桶参数。
  explicit RGWS3VectorGetVectorBucketPolicy(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 依据现有桶所有者和策略判断读取权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector GetVectorBucketPolicy" << dendl;
    // 加载桶属性，供根身份判断和执行阶段共同使用。
    int ret = load_vector_bucket_policy_context(configuration.rest_config.vector_bucket_name, y);
    // 读取失败时不能根据缺失的属性授予例外。
    if (ret < 0) {
      return ret;
    }

    // 未移除自身访问权的所有者根身份可直接读取。
    if (can_bypass_bucket_policy()) {
      return 0;
    }
    // 其余请求按目标桶 ARN 评估。
    const auto arn = rgw::s3vector::vector_bucket_arn(
        s->zonegroup_name, bucket_ns.name(), configuration.rest_config.vector_bucket_name);
    // 核验读取策略动作，区别于获取桶元数据。
    if (!verify_bucket_permission(this, s, arn, s->user_acl, s->bucket_acl,
                                   s->iam_policy, s->iam_identity_policies,
                                   s->session_policies,
                                   rgw::IAM::s3vectorsGetVectorBucketPolicy)) {
      // 策略拒绝时交由框架处理访问错误。
      return -EACCES;
    }
    return 0;
  }

  // 标识读取策略文本的请求名称和类型。
  const char* name() const override { return "s3vector_get_vector_bucket_policy"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.GetVectorBucketPolicy", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_GET_VECTOR_BUCKET_POLICY; }
  // 查看策略按读操作限制。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  // 解析目标桶及其命名空间。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 从授权时取得的桶快照中提取策略原文。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 直接访问已加载属性，无需再次读桶。
    const rgw::sal::Attrs& attrs = vector_bucket->get_attrs();
    auto attr = attrs.find(RGW_ATTR_IAM_POLICY);
    // 缺少策略键时返回专用错误并补充说明。
    if (attr == attrs.end()) {
      ldpp_dout(this, 20) << "can't find vector bucket IAM POLICY attr bucket_name = "
        << configuration.rest_config.vector_bucket_name << dendl;
      op_ret = -ERR_NO_SUCH_BUCKET_POLICY;
      s->err.message = "The vector bucket policy does not exist";
      return;
    } else {
      // 保存属性内容供后续响应使用。
      policy = attr->second;

      // 存在键但策略长度为零也按策略不存在返回。
      if (policy.length() == 0) {
        ldpp_dout(this, 10) << "The vector bucket policy does not exist, bucket_policy = "
          << configuration.rest_config.vector_bucket_name << dendl;
          op_ret = -ERR_NO_SUCH_BUCKET_POLICY;
          return;
      }
    }
  }
  // 将有效策略作为 JSON 字符串字段输出。
  void send_response() override {
    // 映射缺少策略等操作错误。
    if (op_ret) {
        set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");
    // 失败时不追加策略正文。
    if (op_ret < 0) {
        return;
    }
    dump_start(s);
    const auto f = s->formatter;
    f->open_object_section("GetVectorBucketPolicyResult");
    // 将策略原文作为字符串编码，保留其内部 JSON 文本。
    encode_json("policy", policy.to_str(), f);
    f->close_section();
    // 发送并重置本次请求的格式化器。
    rgw_flush_formatter_and_reset(s, f);
}
};

// 按键删除向量，底层通过写入删除记录实现。
class RGWS3VectorDeleteVectors : public RGWS3VectorBase {
  // 保存目标索引和待删除的向量键。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::delete_vectors_t> configuration;
public:
  // 接管批量删除正文。
  explicit RGWS3VectorDeleteVectors(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 检查向量删除动作及实际读写所需的权限。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector DeleteVectors" << dendl;
    // 先在向量桶上授权删除指定向量。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsDeleteVectors, y);
    // 授权失败则停止后备桶检查。
    if (ret < 0) {
      return ret;
    }
    // 删除记录需要写对象，因此这里要求写入而非删除对象权限。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject, rgw::IAM::s3PutObject}, y);
  }

  // 以向量删除的操作名和类型区分整索引删除。
  const char* name() const override { return "s3vector_delete_vectors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.DeleteVectors", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_DELETE_VECTORS; }
  // 删除记录会改变索引内容，使用写掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 按索引标识解析存储位置和请求参数。
  int init_processing(optional_yield y) override {
    return do_init_processing(configuration, y);
  }

  // 要求目标桶已加载后提交批量删除。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 将删除结果留给默认完成响应。
    op_ret = rgw::s3vector::delete_vectors(configuration, driver, bucket_ns, this, y);
  }
};

// 在指定索引执行可选过滤的向量相似性查询。
class RGWS3VectorQueryVectors : public RGWS3VectorBase {
  // 保存查询向量、目标索引和过滤条件等参数。
  rgw::s3vector::VectorBucketConfig<rgw::s3vector::query_vectors_t> configuration;
  // 持有查询命中结果，执行成功后才可发送。
  rgw::s3vector::query_vectors_reply_t reply;
  // 仅有过滤条件时构造解析器，保持解析结果到执行阶段。
  std::optional<JSONParser> filter_parser;
public:
  // 取得查询正文供分阶段解析。
  explicit RGWS3VectorQueryVectors(bufferlist&& data) : RGWS3VectorBase(std::move(data)) {}
private:
  // 查询动作和后备对象访问分别授权。
  int verify_permission(optional_yield y) override {
    ldpp_dout(this, 10) << "INFO: verifying permission for s3vector QueryVectors" << dendl;
    // 对目标桶核验向量查询权限。
    int ret = verify_vector_bucket_permission(
        configuration.rest_config.vector_bucket_name, rgw::IAM::s3vectorsQueryVectors, y);
    // 向量授权失败时不继续访问后备存储。
    if (ret < 0) {
      return ret;
    }
    // 独立后备桶需要列举及读取索引对象的权限。
    return verify_backend_permission(
        configuration.rest_config.vector_bucket_name, configuration.backend_config, {rgw::IAM::s3ListBucket, rgw::IAM::s3GetObject}, y);
  }

  // 标识相似性查询，区别于按键获取向量。
  const char* name() const override { return "s3vector_query_vectors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.S3VECTOR.QueryVectors", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_S3VECTOR_QUERY_VECTORS; }
  // 查询通过 POST 提交，操作掩码仍为只读。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }

  // 先解析外层查询，再单独解析过滤表达式。
  int init_processing(optional_yield y) override {
    // 公共步骤确定目标命名空间及后端模式。
    int ret = do_init_processing(configuration, y);
    // 外层参数错误时不能继续使用过滤字段。
    if (ret < 0) {
      return ret;
    }
    // 无过滤条件时保留未构造的可选解析器。
    if (!configuration.rest_config.filter.empty()) {
      filter_parser.emplace();
      // 按过滤字符串的实际字节数解析，语法错误在执行前返回。
      if (!filter_parser->parse(configuration.rest_config.filter.c_str(), configuration.rest_config.filter.size())) {
        ldpp_dout(this, 1) << "ERROR: failed to parse filter JSON: " << configuration.rest_config.filter << dendl;
        return -EINVAL;
      }
    }
    return 0;
  }

  // 向已授权的目标索引提交查询。
  void execute(optional_yield y) override {
    ceph_assert(vector_bucket);
    ceph_assert(!vector_bucket->empty());
    // 把可选过滤器交给后端，分别收集命中结果和字段问题。
    op_ret = rgw::s3vector::query_vectors(configuration, filter_parser, driver, bucket_ns, this, y, reply, validation_errors);
  }

  // 根据校验详情决定使用专用错误正文还是常规查询响应。
  void send_response() override {
    // 字段错误已由专用函数发送，不能再次生成响应。
    if (op_ret < 0 && !validation_errors.empty()) {
      send_validation_error_response();
      return;
    }
    // 其他返回码沿用网关错误映射。
    if (op_ret) {
      set_req_state_err(s, op_ret);
    }
    dump_errno(s);
    end_header(s, this, "application/json");

    // 后端失败时不输出可能不完整的命中项。
    if (op_ret < 0) {
      return;
    }

    dump_start(s);

    const auto f = s->formatter;
    // 序列化查询命中项并刷新到客户端。
    reply.dump(f);
    rgw_flush_formatter_and_reset(s, f);
  }
};

}

// 在操作分派与认证前读取向量正文并准备签名所需的摘要。
int RGWHandler_REST_s3Vector::init(rgw::sal::Driver* driver, req_state *s, rgw::io::BasicClient *cio) {
  // 标记向量协议，供公共处理流程识别。
  s->dialect = "s3vectors";
  // 先由基类绑定驱动、客户端和请求状态，失败即退出。
  if (const auto ret = RGWHandler_REST::init(driver, s, cio); ret < 0) {
    return ret;
  }
  // 固定使用 JSON 格式，分配失败时不读取正文。
  if (const auto ret = RGWHandler_REST::allocate_formatter(s, RGWFormat::JSON, false); ret < 0) {
    return ret;
  }
  // an s3vector request is signed as a non-s3 one, without the
  // "x-amz-content-sha256" header. so, the payload must be read, and its hash
  // calculated, before the request is authenticated.
  // the payload of PutVectors holds the vectors themselves, so its size is
  // limited separately from the parameters of the other REST requests
  // 所有向量操作共用独立的请求体字节上限。
  const auto max_size = s->cct->_conf.get_val<Option::size_t>("rgw_s3vector_max_request_size");
  int ret;
  // 要求提供正文长度，禁止无长度的分块读取路径。
  std::tie(ret, bl_post_body) = rgw_rest_read_all_input(s, max_size, false);
  // 将超出字节上限的错误映射为请求过大。
  if (ret == -ERANGE) {
    ldpp_dout(s, 1) << "ERROR: s3vector payload of " << s->init_state.url_bucket <<
      " is larger than the maximum of " << max_size << " bytes" << dendl;
    return -ERR_TOO_LARGE;
  }
  // 其他读取错误原样交给处理器初始化失败路径。
  if (ret < 0) {
    ldpp_dout(s, 1) << "ERROR: failed to read s3vector payload of " <<
      s->init_state.url_bucket << ". error: " << ret << dendl;
    return ret;
  }
  // PayloadHash is present if the request was forwarded from another zone
  // 已有摘要参数时保留原值，避免重复计算。
  if (!s->info.args.exists("PayloadHash")) {
    // 创建摘要上下文并按原始正文字节更新。
    auto sha256_hash = calc_hash_sha256_open_stream();
    calc_hash_sha256_update_stream(sha256_hash, bl_post_body.c_str(), bl_post_body.length());
    // 完成摘要并把结果放入请求参数供后续认证读取。
    s->info.args.append("PayloadHash", calc_hash_sha256_close_stream(&sha256_hash));
  }
  return 0;
}

// 认证成功后从身份确定默认租户，路径只携带操作名。
int RGWHandler_REST_s3Vector::postauth_init(optional_yield y) {
  // the URL of an s3vector request holds the name of the operation, and not a
  // bucket, so it cannot hold a tenant either. the tenant of the request is the
  // one of the user making it, as implied by its credentials
  // 从认证策略建立的身份读取租户。
  const auto& tenant = s->auth.identity->get_tenant();
  // 租户名无效时在操作初始化前返回错误。
  if (const auto ret = rgw_validate_tenant_name(tenant); ret < 0) {
    ldpp_dout(s, 1) << "ERROR: invalid tenant name: " << tenant << ". error: " << ret << dendl;
    return ret;
  }
  // 将已验证的租户写入请求，供后续命名空间初始化。
  s->bucket_tenant = tenant;
  return 0;
}

// 通过共享 S3 认证策略验证请求者，具体资源权限留给操作。
int RGWHandler_REST_s3Vector::authorize(const DoutPrefixProvider* dpp, optional_yield y) {
  return RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
}

// 身份认证前按路径首段精确匹配操作名，命中时移交已预读的正文。
RGWOp* RGWHandler_REST_s3Vector::op_post() {
  // 主路由借用桶名槽位保存操作名，真实资源从 JSON 获取。
  const auto& op_name = s->init_state.url_bucket;
  // 为已有向量桶创建索引。
  if (op_name == "CreateIndex")
    return new RGWS3VectorCreateIndex(std::move(bl_post_body));
  // 建桶需要单独安排元数据和后端的创建顺序。
  if (op_name == "CreateVectorBucket")
    return new RGWS3VectorCreateVectorBucket(std::move(bl_post_body));
  // 大批量向量使用直接解析数组的专用操作。
  if (op_name == "PutVectors")
    return new RGWS3VectorPutVectors(std::move(bl_post_body));
  // 策略替换需要校验新策略及确认头。
  if (op_name == "PutVectorBucketPolicy")
    return new RGWS3VectorPutVectorBucketPolicy(std::move(bl_post_body));
  // 按键删除只写入向量删除记录。
  if (op_name == "DeleteVectors")
    return new RGWS3VectorDeleteVectors(std::move(bl_post_body));
  // 整体移除索引使用独立的删除动作。
  if (op_name == "DeleteIndex")
    return new RGWS3VectorDeleteIndex(std::move(bl_post_body));
  // 删除桶不隐式递归删除子项。
  if (op_name == "DeleteVectorBucket")
    return new RGWS3VectorDeleteVectorBucket(std::move(bl_post_body));
  // 移除策略时一并清除自身访问标记。
  if (op_name == "DeleteVectorBucketPolicy")
    return new RGWS3VectorDeleteVectorBucketPolicy(std::move(bl_post_body));
  // 请求索引定义时走索引读取授权。
  if (op_name == "GetIndex")
    return new RGWS3VectorGetIndex(std::move(bl_post_body));
  // 索引统计有独立的加载及权限路径。
  if (op_name == "GetIndexStats")
    return new RGWS3VectorGetIndexStats(std::move(bl_post_body));
  // 按键获取向量无需相似性查询。
  if (op_name == "GetVectors")
    return new RGWS3VectorGetVectors(std::move(bl_post_body));
  // 桶信息请求只需读取向量桶元数据。
  if (op_name == "GetVectorBucket")
    return new RGWS3VectorGetVectorBucket(std::move(bl_post_body));
  // 策略读取使用专门的所有者例外判断。
  if (op_name == "GetVectorBucketPolicy")
    return new RGWS3VectorGetVectorBucketPolicy(std::move(bl_post_body));
  // 在一个向量桶中列出索引。
  if (op_name == "ListIndexes")
    return new RGWS3VectorListIndexes(std::move(bl_post_body));
  // 按索引的分页参数列出向量。
  if (op_name == "ListVectors")
    return new RGWS3VectorListVectors(std::move(bl_post_body));
  // 在请求所有者范围内列桶，无单一目标桶。
  if (op_name == "ListVectorBuckets")
    return new RGWS3VectorListVectorBuckets(std::move(bl_post_body));
  // 相似性查询可带单独解析的过滤条件。
  if (op_name == "QueryVectors")
    return new RGWS3VectorQueryVectors(std::move(bl_post_body));
  // 未知操作返回空指针，由请求框架按方法不允许提前结束。
  return nullptr;
}
