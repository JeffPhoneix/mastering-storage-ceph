// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/dout.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_arn.h"
#include "rgw_auth_s3.h"
#include "rgw_url.h"
#include "rgw_bucket_logging.h"
#include "rgw_rest_bucket_logging.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

namespace {
  // 三种操作都要求在具名桶上访问无值的 logging 子资源。
  int verify_bucket_logging_params(const DoutPrefixProvider* dpp,  const req_state* s) {
    bool exists;
    // 单独查询存在标志，区分缺失参数和合法的空值。
    const auto no_value = s->info.args.get("logging", &exists);
    // 缺少子资源标记时拒绝把普通桶请求当成日志请求。
    if (!exists) {
      ldpp_dout(dpp, 1) << "ERROR: missing required param 'logging'" << dendl;
      return -EINVAL;
    }
    // 参数值不能用来指定日志目标，目标由配置决定。
    if (no_value.length() > 0) {
      ldpp_dout(dpp, 1) << "ERROR: param 'logging' should not have any value" << dendl;
      return -EINVAL;
    }
    // 服务级请求没有可供读写配置的源桶。
    if (s->bucket_name.empty()) {
      ldpp_dout(dpp, 1) << "ERROR: logging request must be on a bucket" << dendl;
      return -EINVAL;
    }
    return 0;
  }

  // 将配置修改时间写入待保存的桶属性集合。
  void update_mtime_attribute(const DoutPrefixProvider* dpp, rgw::sal::Attrs& attrs) {
    bufferlist mtime_bl;
    // 记录当前墙上时钟时间，供后续 GET 返回修改时间。
    const auto mtime = ceph::coarse_real_time::clock::now();
    // 使用 Ceph 二进制编码与读取端的时间解码配对。
    encode(mtime, mtime_bl);
    // 此处只更新内存中的属性，持久化由调用方与配置一并完成。
    attrs[RGW_ATTR_BUCKET_LOGGING_MTIME] = std::move(mtime_bl);
    ldpp_dout(dpp, 20) << "INFO: logging config modified at: " << mtime << dendl;
  }
}

// GET /<bucket name>/?logging
// reply is XML encoded
// 从源桶属性还原 S3 日志配置，允许桶尚未开启日志。
class RGWGetBucketLoggingOp : public RGWOp {
  // 默认关闭，找到配置属性后才标记为启用。
  rgw::bucketlogging::configuration configuration;
  // 仅在时间属性成功解码后才有值。
  std::optional<ceph::real_time> mtime;

public:
  // 读取配置只检查源桶的日志读取权限。
  int verify_permission(optional_yield y) override {
    // 先检查策略是否引用资源标签，按需准备条件上下文。
    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
    // 有桶标签条件时才把标签加入策略求值环境。
    if (has_s3_resource_tag)
      rgw_iam_add_buckettags(this, s);

    // 常规读权限不能代替专门的日志配置读取动作。
    if (!verify_bucket_permission(this, s, rgw::IAM::s3GetBucketLogging)) {
      return -EACCES;
    }

    return 0;
  }

  // 分开处理配置缺失、配置损坏和可选时间损坏。
  void execute(optional_yield y) override {
    // 在访问存储前验证桶名与子资源参数。
    op_ret = verify_bucket_logging_params(this, s);
    // 保留参数错误供响应阶段转换成协议状态。
    if (op_ret < 0) {
      return;
    }

    std::unique_ptr<rgw::sal::Bucket> src_bucket;
    {
      // 用请求租户限定同名桶的查找范围。
      const rgw_bucket src_bucket_id(s->bucket_tenant, s->bucket_name);
      // 通过 SAL 加载源桶及其属性，不读取日志对象内容。
      op_ret = driver->load_bucket(this, src_bucket_id,
                                 &src_bucket, y);
      // 加载失败须传播驱动错误，不能按未启用日志返回。
      if (op_ret < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to get bucket '" << src_bucket_id << "', ret = " << op_ret << dendl;
        return;
      }
    }
    const auto src_bucket_id = src_bucket->get_key();
    // 属性存在性决定是否需要解码启用配置。
    if (auto iter = src_bucket->get_attrs().find(RGW_ATTR_BUCKET_LOGGING); iter != src_bucket->get_attrs().end()) {
      try {
        // 持久化格式未保存启用标志，由属性存在性补足。
        configuration.enabled = true;
        decode(configuration, iter->second);
        // 旧配置可能没有对应的修改时间，单独尝试读取。
        if (auto mtime_it = src_bucket->get_attrs().find(RGW_ATTR_BUCKET_LOGGING_MTIME);
            mtime_it != src_bucket->get_attrs().end()) {
          try {
            ceph::real_time tmp_mtime;
            // 先解码到临时值，避免失败后误发时间头。
            decode(tmp_mtime, mtime_it->second);
            mtime = std::move(tmp_mtime);
          // 时间损坏只省略响应头，保留已经读出的配置。
          } catch (buffer::error& err) {
            ldpp_dout(this, 5) << "WARNING: failed to decode logging mtime attribute '" << RGW_ATTR_BUCKET_LOGGING_MTIME
              << "' for bucket '" << src_bucket_id << "', error: " << err.what() << dendl;
          }
        } else {
          ldpp_dout(this, 5) << "WARNING: no logging mtime attribute '" << RGW_ATTR_BUCKET_LOGGING_MTIME
            << "' for bucket '" << src_bucket_id << "'" << dendl;
        }
      // 主配置损坏时不能把不完整的字段当成有效配置。
      } catch (buffer::error& err) {
        ldpp_dout(this, 1) << "WARNING: failed to decode logging attribute '" << RGW_ATTR_BUCKET_LOGGING
          << "' for bucket '" << src_bucket_id << "', error: " << err.what() << dendl;
        // 将二进制解码异常转换为存储读取错误。
        op_ret = -EIO;
        return;
      }
    // 没有配置时沿用加载成功的状态及默认关闭的配置。
    } else {
      ldpp_dout(this, 5) << "WARNING: no logging configuration on bucket '" << src_bucket_id << "'" << dendl;
      return;
    }
    ldpp_dout(this, 20) << "INFO: found logging configuration on bucket '" << src_bucket_id << "'"
      << "'. configuration: " << configuration.to_json_str() << dendl;
  }

  // 将操作状态和可选修改时间写入响应头，再输出配置。
  void send_response() override {
    // 根据执行结果确定 HTTP 状态，随后结束响应头。
    set_req_state_err(s, op_ret);
    dump_errno(s);
    // 只有已解码的时间才会生成 Last-Modified。
    if (mtime) {
      dump_last_modified(s, *mtime);
    }
    end_header(s, this, to_mime_type(s->format));
    dump_start(s);

    // 关闭日志时仍输出状态根元素，省略启用配置。
    s->formatter->open_object_section_in_ns("BucketLoggingStatus", XMLNS_AWS_S3);
    configuration.dump_xml(s->formatter);
    s->formatter->close_section();
    // 发送已编码的状态并清空格式化缓冲。
    rgw_flush_formatter_and_reset(s, s->formatter);
  }

  // 标识内部配置查询操作。
  const char* name() const override { return "get_bucket_logging"; }
  // 按 HTTP 方法生成访问日志中的规范操作名。
  std::string canonical_name() const override { return fmt::format("REST.{}.LOGGING", s->info.method); }
  // 让分发层识别具体的桶日志查询类型。
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_LOGGING; }
  // 以只读操作参与请求权限掩码检查。
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// PUT /<bucket name>/?logging
// actual configuration is XML encoded in the body of the message
// 先解析配置并鉴权，再更新源桶属性及目标桶的来源记录。
class RGWPutBucketLoggingOp : public RGWDefaultResponseOp {
  // following data members are set in verify_permission()
  // and usd in execute()
  // 初始化阶段解析的请求配置，后续鉴权和执行共用。
  rgw::bucketlogging::configuration configuration;
  // 仅启用日志时加载并持有目标桶，关闭时从旧配置清理。
  std::unique_ptr<rgw::sal::Bucket> target_bucket;
  // 接收清理或轮转返回的最近提交名称，供响应使用。
  std::string old_obj; // used when conf change triggers a rollover

  // 在鉴权需要目标资源之前解析 XML 并解析目标桶。
  int init_processing(optional_yield y) override {
    // 参数无效时不读取请求体。
    if (const auto ret = verify_bucket_logging_params(this, s); ret < 0) {
      return ret;
    }

    // 按网关配置限制 XML 请求体的字节数。
    const auto max_size = s->cct->_conf->rgw_max_put_param_size;
    bufferlist data;
    int ret = 0;
    // 一次读入受限的配置数据，读取失败原样返回。
    if (std::tie(ret, data) = read_all_input(s, max_size, false); ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to read XML logging payload, ret = " << ret << dendl;
      return ret;
    }
    // 空请求体无效，关闭日志也需要合法的状态文档。
    if (data.length() == 0) {
      ldpp_dout(this, 1) << "ERROR: XML logging payload missing" << dendl;
      return -EINVAL;
    }

    RGWXMLDecoder::XMLParser parser;
    // 解析器自身初始化失败映射为参数错误。
    if (!parser.init()){
      ldpp_dout(this, 1) << "ERROR: failed to initialize XML parser" << dendl;
      return -EINVAL;
    }
    // 按完整文档解析，语法错误返回 S3 的 XML 格式错误。
    if (!parser.parse(data.c_str(), data.length(), 1)) {
      ldpp_dout(this, 1) << "ERROR: failed to parse XML logging payload" << dendl;
      return -ERR_MALFORMED_XML;
    }
    // 请求未指定轮转时间时使用网关配置的秒数。
    configuration.default_obj_roll_time = get_cct()->_conf->rgw_bucket_logging_obj_roll_time;
    try {
      // 要求存在状态根元素，内部是否含启用节点决定开关。
      RGWXMLDecoder::decode_xml("BucketLoggingStatus", configuration, &parser, true);
    // 字段解码失败与文档语法错误使用相同的协议错误。
    } catch (RGWXMLDecoder::err& err) {
      ldpp_dout(this, 1) << "ERROR: failed to parse XML logging payload. error: " << err << dendl;
      return -ERR_MALFORMED_XML;
    }

    // 关闭请求不提供新目标，跳过解析与加载。
    if (!configuration.enabled) {
      // when disabling logging, there is no target bucket
      return 0;
    }

    rgw_bucket target_bucket_id;
    // 将目标名解析为桶标识，未显式指定租户时沿用源桶租户。
    if (const auto ret = rgw::bucketlogging::get_bucket_id(configuration.target_bucket, s->bucket_tenant, target_bucket_id); ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to parse logging bucket '" << configuration.target_bucket << "', ret = " << ret << dendl;
      return ret;
    }

    // 提前加载目标桶，以便鉴权时使用实际桶键和策略。
    if (const auto ret = driver->load_bucket(this, target_bucket_id,
                                 &target_bucket, y); ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to get logging bucket '" << target_bucket_id << "', ret = " << ret << dendl;
      return ret;
    }

    return 0;
  }

  // 先检查源桶所有权与配置权限，启用时再检查投递权限。
  int verify_permission(optional_yield y) override {
    // 查询策略条件以确定是否需要源桶标签。
    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
    // 仅在策略引用资源标签时填充桶标签。
    if (has_s3_resource_tag)
      rgw_iam_add_buckettags(this, s);

    // 源桶所有权是此操作独立检查的前提。
    if (!s->auth.identity->is_owner_of(s->bucket->get_info().owner)) {
      ldpp_dout(this, 1) << "ERROR: user '" << s->auth.identity->get_aclowner().id << "' is not the owner of bucket '" <<
        s->bucket_name << "'. owner is '" << s->bucket->get_info().owner << "'" << dendl;
      return -EACCES;
    }

    // 所有者仍须通过写日志配置的权限检查。
    if (!verify_bucket_permission(this, s, rgw::IAM::s3PutBucketLogging)) {
      return -EACCES;
    }

    // 关闭时没有新投递目的地，无需解引用目标桶。
    if (!configuration.enabled) {
      // when disabling logging, there is no target bucket
      return 0;
    }

    // 将目标前缀纳入授权资源，限制日志可写入的位置。
    const auto target_resource_arn = rgw::ARN(target_bucket->get_key(), configuration.target_prefix);
    // 检查日志投递方对该目标资源的写入权限。
    return rgw::bucketlogging::verify_target_bucket_policy(this, target_bucket.get(), target_resource_arn, s);
  }

  // 标识内部配置修改操作。
  const char* name() const override { return "put_bucket_logging"; }
  // 让访问日志按请求方法区分日志子资源操作。
  std::string canonical_name() const override { return fmt::format("REST.{}.LOGGING", s->info.method); }
  // 将配置变更与手动轮转分为不同操作类型。
  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_LOGGING; }
  // 修改桶属性需要写操作掩码。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 源桶配置写入决定启用结果，后续来源维护和旧日志轮转各自处理失败。
  void execute(optional_yield y) override {

    // 关闭时按已存配置清理，不走下方新目标校验。
    if (!configuration.enabled) {
      // 请求删除源桶配置，并尝试提交旧目标的待处理日志。
      op_ret = rgw::bucketlogging::source_bucket_cleanup(this, driver, s->bucket.get(), true, y, &old_obj);
      return;
    }

    // 取实际桶键比较源和目标，避免仅按裸桶名判断。
    const auto src_bucket_id = s->bucket->get_key();
    const auto& target_bucket_id = target_bucket->get_key();
    // 禁止源桶将访问日志投递给自身。
    if (target_bucket_id == src_bucket_id) {
      // target bucket must be different from source bucket (cannot change later on)
      ldpp_dout(this, 1) << "ERROR: logging bucket '" << target_bucket_id << "' must be different from source bucket" << dendl;
      op_ret = -EINVAL;
      return;
    }
    const auto& target_info = target_bucket->get_info();
    // 两桶必须属于同一域组，跨域组配置在写属性之前拒绝。
    if (target_info.zonegroup != s->bucket->get_info().zonegroup) {
      // target bucket must be in the same zonegroup as source bucket (cannot change later on)
      ldpp_dout(this, 1) << "ERROR: logging bucket '" << target_bucket_id << "' zonegroup '" <<
        target_info.zonegroup << "' is different from the source bucket '" << src_bucket_id  <<
        "' zonegroup '" << s->bucket->get_info().zonegroup << "'" << dendl;
      op_ret = -EINVAL;
      return;
    }

    // following checks need to also be done on every write to the log bucket
    // 检查请求者付费、目标自身日志及默认加密等可变属性。
    if (const auto ret = rgw::bucketlogging::verify_target_bucket_attributes(this, target_bucket.get()); ret < 0) {
      op_ret = ret;
      return;
    }

    // 留存可解码的旧配置，写入后据此选择来源维护和轮转路径。
    std::optional<rgw::bucketlogging::configuration> old_conf;
    bufferlist conf_bl;
    // 新配置在重试间不变，只编码一次。
    encode(configuration, conf_bl);
    // 借用请求持有的源桶，供后续按旧配置生成日志对象名。
    auto src_bucket = s->bucket.get();
    // 遇到版本冲突时最多再尝试十五轮，刷新桶信息成功后重新执行闭包。
    op_ret = retry_raced_bucket_write(this, s->bucket.get(), [this, &conf_bl, &old_conf, y] {
      // 每轮从当前桶属性重新定位配置，避免复用刷新前的迭代器。
      auto& attrs = s->bucket->get_attrs();
      auto it = attrs.find(RGW_ATTR_BUCKET_LOGGING);
      // 已有属性时先恢复旧值，判断是否需要重写及清理。
      if (it != attrs.end()) {
        try {
          rgw::bucketlogging::configuration tmp_conf;
          // 属性存在即表示启用，解码补齐其余配置字段。
          tmp_conf.enabled = true;
          decode(tmp_conf, it->second);
          // 只有完整解码后才替换闭包外保存的旧配置。
          old_conf = std::move(tmp_conf);
        // 解码异常只告警，之前重试轮次留下的旧值不会在此清空。
        } catch (buffer::error& err) {
          ldpp_dout(this, 1) << "WARNING: failed to decode existing logging attribute '" << RGW_ATTR_BUCKET_LOGGING
              << "' for bucket '" << s->bucket->get_key() << "', error: " << err.what() << dendl;
        }
        // 没有可用旧值或配置不同才覆盖原属性。
        if (!old_conf || (old_conf && *old_conf != configuration)) {
          // conf changed (or was unknown) - update
          it->second = conf_bl;
          // 在同一次属性写入中更新修改时间。
          update_mtime_attribute(this, attrs);
          // 返回存储结果，让外层识别版本冲突。
          return s->bucket->merge_and_store_attrs(this, attrs, y);
        }
        // nothing to update
        // 相同配置直接成功，保留原修改时间。
        return 0;
      }
      // conf was added
      // 首次添加时同时填入配置与修改时间。
      attrs.insert(std::make_pair(RGW_ATTR_BUCKET_LOGGING, conf_bl));
      update_mtime_attribute(this, attrs);
      // 源桶保存配置后，后续对象写入才能按日志类型和键过滤条件决定是否记账。
      return s->bucket->merge_and_store_attrs(this, attrs, y);
    }, y);
    // 源桶写入失败时停止，不更新目标来源或轮转日志。
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to set logging attribute '" << RGW_ATTR_BUCKET_LOGGING << "' to bucket '" <<
        src_bucket_id << "', ret = " << op_ret << dendl;
      return;
    }
    // 没有旧配置可供比较时，仅尝试登记新来源。
    if (!old_conf) {
      ldpp_dout(this, 20) << "INFO: new logging configuration added to bucket '" << src_bucket_id << "'. configuration: " <<
        configuration.to_json_str() << dendl;
      // 来源登记失败只告警，已经写入的源桶配置不回滚。
      if (const auto ret = rgw::bucketlogging::update_bucket_logging_sources(this, target_bucket, src_bucket_id, true, y); ret < 0) {
        ldpp_dout(this, 1) << "WARNING: failed to add source bucket '" << src_bucket_id << "' to logging sources of logging bucket '" <<
          target_bucket_id << "', ret = " << ret << dendl;
      }
    // 只有配置确实变化时才尝试提交旧日志。
    } else if (*old_conf != configuration) {
      // conf changed - do cleanup
      // 按配置中的目标桶字符串判断是否需要重新定位旧桶。
      const bool target_changed = old_conf->target_bucket != configuration.target_bucket;
      rgw_bucket old_target_bucket_id;
      std::unique_ptr<rgw::sal::Bucket> old_target_bucket;
      // 目标未变时可复用已加载的桶，即使前缀发生了变化。
      if (target_changed) {
        // 从旧配置解析原投递位置，解析失败只记录告警。
        if (const auto ret = rgw::bucketlogging::get_bucket_id(
              old_conf->target_bucket, s->bucket_tenant, old_target_bucket_id);
            ret < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to flush pending logging object "
            << "when updating logging configuration of bucket '" << src_bucket_id
            << "'. due to invalid bucket name '" << old_conf->target_bucket
            << "', ret = " << ret << dendl;
        // 旧桶加载失败会跳过其轮转，仍会继续维护来源记录。
        } else if (const auto ret = driver->load_bucket(this, old_target_bucket_id,
                                                &old_target_bucket, y);
            ret < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to flush pending logging object "
            << "when updating logging configuration of bucket '" << src_bucket_id
            << "' because original target bucket '" << old_target_bucket_id
            << "' could not be loaded, ret = " << ret << dendl;
        }
      }

      // 此处新建版本跟踪器，下方查询旧名称时未传入它。
      RGWObjVersionTracker objv_tracker;
      std::string obj_name;

      // 更换目标后只有成功取得旧桶才能轮转旧日志。
      if (!target_changed || old_target_bucket) {
        // 选择实际接收旧记录的桶，避免在新目标提交旧对象。
        auto& flush_target_bucket = target_changed ? old_target_bucket : target_bucket;
        const auto& flush_target_bucket_id = flush_target_bucket->get_key();
        // 按旧前缀查询待提交名称，查询报错后仍继续尝试轮转。
        if (int ret = flush_target_bucket->get_logging_object_name(
              obj_name, old_conf->target_prefix, y, this, nullptr);
            ret < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to flush pending logging object "
            << "when updating logging configuration of bucket '" << src_bucket_id
            << "' because of failure to get name of logging object "
            << "of logging bucket '" << flush_target_bucket_id
            << "' and prefix '" << old_conf->target_prefix
            << "', ret = " << ret << dendl;
        }

        // 取域组的 API 名称作为生成日志对象名所需的区域。
        const auto region = driver->get_zone()->get_zonegroup().get_api_name();
        // 同步轮转时允许旧对象提交失败，轮转错误也只告警。
        if (const auto ret = rollover_logging_object(*old_conf,
              flush_target_bucket,
              obj_name,
              this,
              region,
              src_bucket,
              y,
              false, // rollover should happen even if commit failed
              &objv_tracker,
              false,
              &old_obj); ret < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to flush pending logging object '" << obj_name << "'"
              << " to target bucket '" << flush_target_bucket_id << "'. "
              << "' when updating logging configuration of bucket '" << src_bucket->get_key() << "', ret = " << ret << dendl;
        } else {
          ldpp_dout(this, 20) << "INFO: flushed pending logging object '" << old_obj
            << "' to target bucket '" << flush_target_bucket_id << "' when updating logging configuration of bucket '"
            << src_bucket->get_key() << "'" << dendl;
        }
      }

      // 仅切换目标桶时才需要迁移来源关系。
      if (target_changed) {
        // 即使旧桶加载失败也会按旧标识尝试移除来源。
        if (const auto ret = rgw::bucketlogging::update_bucket_logging_sources(this, driver, old_target_bucket_id, src_bucket_id, false, y); ret < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to remove source bucket '" << src_bucket_id << "' from logging sources of original logging bucket '" <<
            old_target_bucket_id << "', ret = " << ret << dendl;
        }
        // 移除失败不阻断新目标登记，两次更新都不改写源桶操作结果。
        if (const auto ret = rgw::bucketlogging::update_bucket_logging_sources(this, target_bucket, src_bucket_id, true, y); ret < 0) {
          ldpp_dout(this, 1) << "WARNING: failed to add source bucket '" << src_bucket_id << "' to logging sources of logging bucket '" <<
            target_bucket_id << "', ret = " << ret << dendl;
        }
      }
      ldpp_dout(this, 20) << "INFO: wrote logging configuration to bucket '" << src_bucket_id << "'. configuration: " <<
        configuration.to_json_str() << dendl;
    // 相同配置不会触发轮转或重新登记来源。
    } else {
      ldpp_dout(this, 20) << "INFO: logging configuration of bucket '" << src_bucket_id << "' did not change" << dendl;
    }
  }

  // 以配置操作结果应答，有返回名称时再附带 XML。
  void send_response() override {
    // 将源桶操作结果映射为响应状态。
    set_req_state_err(s, op_ret);
    dump_errno(s);
    end_header(s, this, to_mime_type(s->format));
    // 名称可能是先前一次提交的结果，不能单凭非空确认本次轮转成功。
    if (!old_obj.empty()) {
      dump_start(s);
      s->formatter->open_object_section_in_ns("PutBucketLoggingOutput", XMLNS_AWS_S3);
      s->formatter->dump_string("FlushedLoggingObject", old_obj);
      s->formatter->close_section();
      // 将附带的日志对象名发送给客户端。
      rgw_flush_formatter_and_reset(s, s->formatter);
    }
  }
};

// Post /<bucket name>/?logging
// 按源桶当前配置主动轮转日志，要求同步提交。
class RGWPostBucketLoggingOp : public RGWDefaultResponseOp {
  // following data members are set in verify_permission()
  // and usd in execute()
  // 从源桶属性恢复投递前缀及对象命名规则。
  rgw::bucketlogging::configuration configuration;
  // 持有实际执行名称切换和对象提交的目标桶。
  std::unique_ptr<rgw::sal::Bucket> target_bucket;
  // 保留源桶以便解析配置并生成分区名称。
  std::unique_ptr<rgw::sal::Bucket> source_bucket;
  // 保存驱动返回的最近提交名称，可能为空。
  std::string old_obj;

  // 在权限检查前定位已配置的源桶和目标桶。
  int init_processing(optional_yield y) override {
    // 拒绝带值或缺少桶名的日志子资源请求。
    if (const auto ret = verify_bucket_logging_params(this, s); ret < 0) {
      return ret;
    }

    {
      // 由请求租户和桶名定位需要轮转日志的源桶。
      const rgw_bucket src_bucket_id{s->bucket_tenant, s->bucket_name};
      // 加载失败时直接返回，避免用空源桶查找配置。
      if (const auto ret = driver->load_bucket(this, src_bucket_id,
                                 &source_bucket, y); ret < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to get bucket '" << src_bucket_id << "', ret = " << ret << dendl;
        return ret;
      }
    }
    // 从现有属性解析配置并加载目标，未配置时传播查询错误。
    return rgw::bucketlogging::get_target_and_conf_from_source(this, driver, source_bucket.get(), s->bucket_tenant, configuration, target_bucket, y);
  }

  // 手动轮转同时受源桶操作权限和目标投递策略约束。
  int verify_permission(optional_yield y) override {
    // 先确认权限条件是否需要桶标签。
    auto [has_s3_existing_tag, has_s3_resource_tag] = rgw_check_policy_condition(this, s, false);
    // 为按资源标签授权的策略补齐上下文。
    if (has_s3_resource_tag)
      rgw_iam_add_buckettags(this, s);

    // 手动轮转使用独立于修改配置的授权动作。
    if (!verify_bucket_permission(this, s, rgw::IAM::s3PostBucketLogging)) {
      return -EACCES;
    }

    // 使用当前配置的目标前缀构造投递资源。
    const auto target_resource_arn = rgw::ARN(target_bucket->get_key(), configuration.target_prefix);
    // 再次验证目标策略，防止沿用配置时的旧授权。
    return rgw::bucketlogging::verify_target_bucket_policy(this, target_bucket.get(), target_resource_arn, s);
  }

  // 标识内部手动轮转操作。
  const char* name() const override { return "post_bucket_logging"; }
  // 将本次请求记录为日志子资源的 POST 操作。
  std::string canonical_name() const override { return fmt::format("REST.{}.LOGGING", s->info.method); }
  // 向请求框架报告独立的轮转类型。
  RGWOpType get_type() override { return RGW_OP_POST_BUCKET_LOGGING; }
  // 轮转会切换待写对象名，需要写操作权限。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }

  // 读取当前名称和版本后切换写入目标，再提交切换前的日志。
  void execute(optional_yield y) override {
    const auto& target_bucket_id = target_bucket->get_key();
    // make sure that the logging source attribute is up-to-date
    // 尝试补齐目标桶的来源记录，失败不阻止本次轮转。
    if (const auto ret = rgw::bucketlogging::update_bucket_logging_sources(this, target_bucket, source_bucket->get_key(), true, y); ret < 0) {
      ldpp_dout(this, 5) << "WARNING: failed to update logging sources attribute '" << RGW_ATTR_BUCKET_LOGGING_SOURCES
        << "' in logging target '" << target_bucket_id << "'. error: " << ret << dendl;
    }
    std::string obj_name;
    // 跟踪保存待写名称的对象版本，供轮转检测并发修改。
    RGWObjVersionTracker objv_tracker;
    // 按目标前缀取得待写名称及对应版本。
    op_ret = target_bucket->get_logging_object_name(obj_name, configuration.target_prefix, y, this, &objv_tracker);
    // 除名称尚不存在外，读取错误都阻止后续切换。
    if (op_ret < 0 && op_ret != -ENOENT) {
      ldpp_dout(this, 1) << "ERROR: failed to get pending logging object name from logging bucket '" << target_bucket_id <<
        "'. error: " << op_ret << dendl;
      return;
    }
    // 首次轮转没有旧名称，仍进入轮转函数生成名称并尝试提交。
    if (op_ret == -ENOENT) {
      // no pending object - nothing to flush
      ldpp_dout(this, 5) << "INFO: no pending logging object in logging bucket '" << target_bucket_id << "'. new object should be created" << dendl;
    }
    // 取域组对外使用的区域名参与新对象命名。
    const auto region = driver->get_zone()->get_zonegroup().get_api_name();
    // 要求同步提交旧日志，RADOS 写入引用临时数据的对象头后仍以异步方式提交桶索引更新。
    op_ret = rgw::bucketlogging::rollover_logging_object(configuration, target_bucket, obj_name, this, region, source_bucket.get(), y, true, &objv_tracker, false, &old_obj);
    // 将轮转错误交给响应层，不在此撤销已发生的名称切换。
    if (op_ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to flush pending logging object '" << obj_name << "'"
          << " to logging bucket '" << target_bucket_id << "'. "
          << " last committed object is '" << old_obj <<
          "'. error: " << op_ret << dendl;
      return;
    }
    ldpp_dout(this, 20) << "INFO: flushed pending logging object '" << old_obj
                << "' to logging bucket '" << target_bucket_id << "'" << dendl;
  }

  // 返回轮转状态和驱动提供的最近提交名称。
  void send_response() override {
    // HTTP 状态取自轮转结果，不能从返回的名称推断成功。
    set_req_state_err(s, op_ret);
    dump_errno(s);
    end_header(s, this, to_mime_type(s->format));
    dump_start(s);
    s->formatter->open_object_section_in_ns("PostBucketLoggingOutput", XMLNS_AWS_S3);
    // 即使没有返回名称也输出该字段。
    s->formatter->dump_string("FlushedLoggingObject", old_obj);
    s->formatter->close_section();
    // 发送轮转结果并重置格式化缓冲。
    rgw_flush_formatter_and_reset(s, s->formatter);
  }
};

// S3 桶 POST 分支为每次手动轮转分配独立状态。
RGWOp* RGWHandler_REST_BucketLogging_S3::create_post_op() {
  return new RGWPostBucketLoggingOp();
}

// S3 桶 PUT 分支创建日志配置操作。
RGWOp* RGWHandler_REST_BucketLogging_S3::create_put_op() {
  return new RGWPutBucketLoggingOp();
}

// S3 桶 GET 分支创建日志状态读取操作。
RGWOp* RGWHandler_REST_BucketLogging_S3::create_get_op() {
  return new RGWGetBucketLoggingOp();
}
