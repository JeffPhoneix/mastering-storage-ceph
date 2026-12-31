// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_rest_s3control.h"

#include <concepts>

#include "rgw_account.h"
#include "rgw_auth_s3.h"
#include "rgw_process_env.h"
#include "common/errno.h"

// 用账号版本检测并发更新，冲突后在最新属性上重做本次变更。
template <std::invocable<> F>
int retry_raced_account_write(const DoutPrefixProvider* dpp, optional_yield y,
                              rgw::sal::Driver* driver, RGWAccountInfo& info,
                              rgw::sal::Attrs& attrs, RGWObjVersionTracker& objv,
                              const F& f)
{
  // 首次写直接使用调用者加载的版本，不计入后续十轮。
  int r = f();
  // 仅上一步返回取消码时继续，其他读写错误终止循环。
  for (int i = 0; i < 10 && r == -ECANCELED; ++i) {
    // 丢弃失效版本，避免重读时沿用旧条件。
    objv.clear();
    // 按原账号重新取得信息、全部属性和相应版本。
    r = driver->load_account_by_id(dpp, y, info.id, info, attrs, objv);
    // 重读失败时禁止使用残留属性重写账号。
    if (r >= 0) {
      // 回调只重做本地变更，不重复向主站转发。
      r = f();
    }
  }
  // 达到上限仍冲突时把最后的取消码交给操作回包。
  return r;
}

// 身份认证后绑定目标账号，让授权和存储使用同一个标识。
static int get_account_id(req_state* s, rgw_account_id& account_id)
{
  // 从请求元数据中提取账号头。
  auto id = s->info.x_meta_map.find("x-amz-account-id");
  // 缺少字段时为提前失败响应保留具体原因。
  if (id == s->info.x_meta_map.end()) {
    s->err.message = "Missing required header x-amz-account-id";
    return -EINVAL;
  }
  // 将头值复制到操作对象供后续阶段使用。
  account_id = id->second;
  // 头存在但为空也不能用作账号查询条件。
  if (account_id.empty()) {
    s->err.message = "Missing required value for x-amz-account-id";
    return -EINVAL;
  }

  // 管理员可以指定其他账号，仍须满足上面的必填检查。
  if (!s->auth.identity->is_admin()) {
    // verify that the requester belongs to the specified account
    // 以认证身份所属账号约束普通请求。
    const auto& account = s->auth.identity->get_account();
    // 未加入账号的身份不能使用这个账号接口。
    if (!account) {
      return -ERR_METHOD_NOT_ALLOWED;
    }
    // 指定其他账号按参数错误返回，此时尚未评估操作策略。
    if (account_id != account->id) {
      s->err.message = "x-amz-account-id must match the requester";
      return -EINVAL;
    }
  }
  return 0;
}

// GetPublicAccessBlock
// 读取账号属性中的公共访问阻止配置。
class RGWGetPublicAccessBlock_S3Control : public RGWOp {
  // 保存与认证身份核对过的目标账号。
  rgw_account_id account_id;
  // 仅解码成功后才可输出的配置。
  PublicAccessBlockConfiguration public_access_block;

 public:
  // 在操作授权前确定目标。
  int init_processing(optional_yield y) override;
  // 检查账号级读取动作。
  int verify_permission(optional_yield y) override;
  // 从账号属性恢复配置并区分缺项与损坏。
  void execute(optional_yield y) override;
  // 仅成功时返回配置正文。
  void send_response() override;

  // 标识读取配置的请求。
  const char* name() const override { return "get_public_access_block"; }
  // 为框架提供读取操作类型。
  RGWOpType get_type() override { return RGW_OP_GET_PUBLIC_ACCESS_BLOCK; }
};

// 初始化阶段拒绝缺失或不匹配的账号头。
int RGWGetPublicAccessBlock_S3Control::init_processing(optional_yield y)
{
  return get_account_id(s, account_id);
}

// 对目标账号根资源评估读取权限。
int RGWGetPublicAccessBlock_S3Control::verify_permission(optional_yield y)
{
  // 从已核验的账号标识构造资源。
  const auto arn = rgw::account::root_arn(account_id);
  // 要求策略检查账号级读取动作，允许时返回零。
  if (verify_user_permission(this, s, arn, rgw::IAM::s3GetAccountPublicAccessBlock, true)) {
    return 0;
  }
  // 交由请求框架处理权限拒绝及管理员例外。
  return -EACCES;
}

// 读取账号快照并提取其中的配置。
void RGWGetPublicAccessBlock_S3Control::execute(optional_yield y)
{
  RGWAccountInfo account;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 同次加载取得账号、属性和版本，结果保存在操作对象中。
  op_ret = driver->load_account_by_id(this, y, account_id, account, attrs, objv);
  // 加载失败时保留驱动错误，不能据此判定配置缺失。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to load account id "
        << account_id << ": " << cpp_strerror(op_ret) << dendl;
    return;
  }

  // 在已加载的账号上查找二进制配置。
  auto i = attrs.find(RGW_ATTR_PUBLIC_ACCESS);
  // 属性不存在时返回专用错误，不合成默认配置。
  if (i == attrs.end()) {
    op_ret = -ERR_NO_SUCH_PUBLIC_ACCESS_BLOCK_CONFIGURATION;
    return;
  }

  try {
    // 从属性起点按存储编码恢复配置。
    auto p = i->second.cbegin();
    decode(public_access_block, p);
  // 存储内容损坏按读取错误报告。
  } catch (const buffer::error&) {
    op_ret = -EIO;
    return;
  }
}

// 完成阶段把操作结果映射为 HTTP 响应。
void RGWGetPublicAccessBlock_S3Control::send_response()
{
  // 失败时跳过正文构造，避免输出未解码的字段。
  if (!op_ret) {
    dump_start(s); // <?xml block ?>
    // 将内存配置转换为协议 XML。
    public_access_block.dump_xml(s->formatter);
  }

  // 先设置请求状态，再输出状态码并结束响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// PutPublicAccessBlock
// 接受配置 XML 并替换目标账号的单项属性。
class RGWPutPublicAccessBlock_S3Control : public RGWOp {
  // 策略资源与存储定位共用的账号标识。
  rgw_account_id account_id;
  // 保留原始正文供跨站转发。
  bufferlist data;
  // 经 XML 校验的配置供本地二进制编码。
  PublicAccessBlockConfiguration public_access_block;

 public:
  // 在写入前校验目标与正文。
  int init_processing(optional_yield y) override;
  // 检查账号配置修改权限。
  int verify_permission(optional_yield y) override;
  // 协调主站转发和本地更新。
  void execute(optional_yield y) override;
  // 返回写入状态，无需回显配置。
  void send_response() override;

  // 标识替换配置的请求。
  const char* name() const override { return "put_public_access_block"; }
  // 将请求归类为公共访问配置写入。
  RGWOpType get_type() override { return RGW_OP_PUT_PUBLIC_ACCESS_BLOCK; }
};

// 在操作权限检查前解析有大小上限的配置正文。
int RGWPutPublicAccessBlock_S3Control::init_processing(optional_yield y)
{
  // 先核对账号，避免为无效目标读取正文。
  int ret = get_account_id(s, account_id);
  // 保留账号检查给出的错误。
  if (ret < 0) {
    return ret;
  }

  // 采用网关参数正文的字节上限。
  const auto max_size = s->cct->_conf->rgw_max_put_param_size;
  // 读取完整正文并执行签名收尾，当前操作封装未将第三个参数传给底层读取函数。
  std::tie(ret, data) = read_all_input(s, max_size, false);
  // 读取失败时不将残缺数据交给解析器。
  if (ret < 0) {
    return ret;
  }

  RGWXMLDecoder::XMLParser parser;
  // 解析器初始化失败按无效参数返回。
  if (!parser.init()) {
    return -EINVAL;
  }
  // 将缓冲区作为最后一段解析，语法错误返回 XML 格式错误。
  if (!parser.parse(data.c_str(), data.length(), 1)) {
    return -ERR_MALFORMED_XML;
  }
  try {
    // 要求配置根元素存在并将子项解码至操作成员。
    RGWXMLDecoder::decode_xml("PublicAccessBlockConfiguration",
                              public_access_block, &parser, true);
  // 结构不符时为错误响应保留解码器的说明。
  } catch (RGWXMLDecoder::err& err) {
    ldpp_dout(this, 5) << "unexpected xml:" << err << dendl;
    s->err.message = err.what();
    return -ERR_MALFORMED_XML;
  }
  return 0;
}

// 用写路径构造的根资源评估账号修改策略。
int RGWPutPublicAccessBlock_S3Control::verify_permission(optional_yield y)
{
  // 显式传入根资源和目标账号构造 ARN。
  const rgw::ARN arn{"", "root", account_id, false}; // XXX
  // 检查账号级写动作，拒绝时向框架返回访问错误。
  if (verify_user_permission(this, s, arn, rgw::IAM::s3PutAccountPublicAccessBlock, true)) {
    return 0;
  }
  return -EACCES;
}

// 先确认账号可读，再按站点角色转发并更新本地属性。
void RGWPutPublicAccessBlock_S3Control::execute(optional_yield y)
{
  RGWAccountInfo account;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 取得初次条件写所需的版本及应保留的其他属性。
  op_ret = driver->load_account_by_id(this, y, account_id, account, attrs, objv);
  // 加载错误发生在主站转发之前。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to load account id "
        << account_id << ": " << cpp_strerror(op_ret) << dendl;
    return;
  }

  // 将原始 XML 和请求信息交给转发逻辑，沿用请求错误上下文。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         &data, nullptr, s->info, s->err, y);
  // 转发失败则停止，避免继续修改本地副本。
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  bufferlist conf_bl;
  // 将已验证的配置编码一次，供所有本地尝试复用。
  encode(public_access_block, conf_bl);

  // 引用捕获使回调能看到重载后的账号、属性与版本。
  op_ret = retry_raced_account_write(this, y, driver, account, attrs, objv,
      [this, y, &conf_bl, &account, &attrs, &objv] {
        // 每轮都以当前快照作为驱动更新时的旧信息。
        const RGWAccountInfo old_info = account;
        // 只覆盖公共访问属性，保留本轮读到的其余属性。
        attrs[RGW_ATTR_PUBLIC_ACCESS] = conf_bl;

        // 允许更新已有账号，版本条件仍由跟踪器传入。
        constexpr bool exclusive = false;
        // 驱动返回的冲突码决定外层是否重读。
        return driver->store_account(this, y, exclusive, account,
                                     &old_info, attrs, objv);
      });
}

// 把转发或本地写入的最终结果送入统一响应流程。
void RGWPutPublicAccessBlock_S3Control::send_response()
{
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// DeletePublicAccessBlock
// 删除配置属性，账号已无配置也视为完成。
class RGWDeletePublicAccessBlock_S3Control : public RGWOp {
  // 保存删除操作指定的目标账号。
  rgw_account_id account_id;

 public:
  // 在授权前解析账号头。
  int init_processing(optional_yield y) override;
  // 删除复用配置写权限。
  int verify_permission(optional_yield y) override;
  // 按最新版本删除属性，冲突后复查是否存在。
  void execute(optional_yield y) override;
  // 成功时发送无正文状态。
  void send_response() override;

  // 区分删除与同权限的写入请求。
  const char* name() const override { return "delete_public_access_block"; }
  // 为框架提供独立的删除操作类型。
  RGWOpType get_type() override { return RGW_OP_DELETE_PUBLIC_ACCESS_BLOCK; }
};

// 删除无配置正文，只需绑定账号。
int RGWDeletePublicAccessBlock_S3Control::init_processing(optional_yield y)
{
  return get_account_id(s, account_id);
}

// 在目标根资源上检查与替换配置相同的写权限。
int RGWDeletePublicAccessBlock_S3Control::verify_permission(optional_yield y)
{
  const rgw::ARN arn{"", "root", account_id, false}; // XXX
  // 删除也要求允许修改账号公共访问配置。
  if (verify_user_permission(this, s, arn, rgw::IAM::s3PutAccountPublicAccessBlock, true)) {
    return 0;
  }
  return -EACCES;
}

// 先协调主站，再在本地按版本移除属性。
void RGWDeletePublicAccessBlock_S3Control::execute(optional_yield y)
{
  RGWAccountInfo account;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv;
  // 获取账号与属性集，供删除时保留无关字段。
  op_ret = driver->load_account_by_id(this, y, account_id, account, attrs, objv);
  // 账号加载失败不能按配置已删除处理。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to load account id "
        << account_id << ": " << cpp_strerror(op_ret) << dendl;
    return;
  }

  // 删除不携带配置正文，仍传递原请求信息和错误上下文。
  op_ret = rgw_forward_request_to_master(this, *s->penv.site, s->owner.id,
                                         nullptr, nullptr, s->info, s->err, y);
  // 主站转发失败时不进入本地删除。
  if (op_ret < 0) {
    ldpp_dout(this, 20) << "forward_request_to_master returned ret=" << op_ret << dendl;
    return;
  }

  // 版本竞争后在新属性集上重新判断删除条件。
  op_ret = retry_raced_account_write(this, y, driver, account, attrs, objv,
      [this, y, &account, &attrs, &objv] {
        // 记录本轮更新前的账号信息供驱动比较。
        const RGWAccountInfo old_info = account;

        // 每轮重取迭代器，避免沿用旧属性集中的位置。
        auto i = attrs.find(RGW_ATTR_PUBLIC_ACCESS);
        // 若并发请求已删除该项则直接成功，省去再次写入。
        if (i == attrs.end()) {
          return 0;
        }
        // 只移除目标配置，其余属性随账号写回。
        attrs.erase(i);

        // 非独占更新已有账号，保留版本检查。
        constexpr bool exclusive = false;
        // 把条件写结果交给外层重试循环。
        return driver->store_account(this, y, exclusive, account,
                                     &old_info, attrs, objv);
      });
}

// 将删除成功和幂等命中统一转换为无正文响应。
void RGWDeletePublicAccessBlock_S3Control::send_response()
{
  // 仅零返回值改为 HTTP 204，错误码保持原值。
  if (!op_ret) {
    op_ret = STATUS_NO_CONTENT;
  }
  // 用最终状态完成公共响应头处理。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s, this);
}

// 资源由路径选定后，框架按 HTTP 方法创建操作。
class RGWHandler_PublicAccessBlock : public RGWHandler_REST {
  // 借用服务级认证策略注册表供本次验签使用。
  const rgw::auth::StrategyRegistry& auth_registry;

  // 删除只清除账号上的配置属性。
  RGWOp* op_delete() override { return new RGWDeletePublicAccessBlock_S3Control; }
  // 查询返回已保存的配置。
  RGWOp* op_get() override { return new RGWGetPublicAccessBlock_S3Control; }
  // 写入接受完整配置正文。
  RGWOp* op_put() override { return new RGWPutPublicAccessBlock_S3Control; }
public:
  // 从资源管理器接收认证策略引用。
  RGWHandler_PublicAccessBlock(const rgw::auth::StrategyRegistry& auth_registry)
    : auth_registry(auth_registry)
  {}

  // 绑定客户端前设置控制接口的协议和响应格式。
  int init(rgw::sal::Driver* driver, req_state *s, rgw::io::BasicClient *cio) {
    // 将协议名和控制接口标志写入请求状态。
    s->dialect = "s3control";
    s->prot_flags = RGW_REST_S3CONTROL;
    // 默认使用 XML 并允许选择格式。
    int r = RGWHandler_REST::allocate_formatter(s, RGWFormat::XML, true);
    // 格式化器分配失败直接终止初始化。
    if (r < 0) {
      return r;
    }
    // 让基类保存驱动、请求状态和客户端连接。
    return RGWHandler_REST::init(driver, s, cio);
  }
  // 由请求者校验入口调用 S3 主认证策略，账号归属检查留给具体操作。
  int authorize(const DoutPrefixProvider* dpp, optional_yield y) override {
    return RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
  }
  // 认证后无需再从路径解析桶或对象。
  int postauth_init(optional_yield y) override { return 0; }
};

// 为配置路径的末级资源提供请求处理器。
class RGWRESTMgr_S3Control_PublicAccessBlock : public RGWRESTMgr {
 public:
  // 每次请求单独创建处理器并共享认证策略。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver, req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& prefix) {
    return new RGWHandler_PublicAccessBlock(auth_registry);
  }
};

// 在版本根下注册配置目录及公共访问子资源。
RGWRESTMgr_S3Control::RGWRESTMgr_S3Control()
{
  // register nested resources
  // 先建立中间目录以容纳具体配置接口。
  auto cfg = std::make_unique<RGWRESTMgr>();
  // 命中末级名称才进入按方法分派的处理器。
  cfg->register_resource("publicAccessBlock",
                         new RGWRESTMgr_S3Control_PublicAccessBlock);
  // 将整个配置子树的所有权交给上层资源管理器。
  register_resource("configuration", cfg.release());
}
