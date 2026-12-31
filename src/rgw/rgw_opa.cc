// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_opa.h"
#include "rgw_http_client.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// REST 请求在操作掩码及跨域检查后向外部策略服务申请授权。
int rgw_opa_authorize(RGWOp *& op,
                      req_state * const s)
{

  ldpp_dout(op, 2) << "authorizing request using OPA" << dendl;

  /* get OPA url */
  // 从本次请求的网关配置读取策略查询地址。
  const string& opa_url = s->cct->_conf->rgw_opa_url;
  // 已启用外部授权却缺少地址时直接拒绝，不能跳过决策。
  if (opa_url == "") {
    ldpp_dout(op, 2) << "OPA_URL not provided" << dendl;
    return -ERR_INVALID_REQUEST;
  }
  ldpp_dout(op, 2) << "OPA URL= " << opa_url.c_str() << dendl;

  /* get authentication token for OPA */
  // 使用网关访问策略服务的令牌，与请求用户的身份信息分开传递。
  const string& opa_token = s->cct->_conf->rgw_opa_token;

  int ret;
  // 响应正文保存在本地缓冲区，供传输完成后解析。
  bufferlist bl;
  // 以独立的提交请求发送策略输入，接收端将正文写入缓冲区。
  RGWHTTPTransceiver req(s->cct, "POST", opa_url, &bl);

  /* set required headers for OPA request */
  // 设置策略服务认证令牌和正文格式。
  req.append_header("X-Auth-Token", opa_token);
  req.append_header("Content-Type", "application/json");
  // 声明发送正文前期望收到继续传输的中间响应。
  req.append_header("Expect", "100-continue");

  /* check if we want to verify OPA server SSL certificate */
  // 按网关配置决定是否验证策略服务器证书。
  req.set_verify_ssl(s->cct->_conf->rgw_opa_verify_ssl);

  /* create json request body */
  // 构造外层对象，策略所见的请求资料统一放在输入子对象内。
  JSONFormatter jf;
  jf.open_object_section("");
  jf.open_object_section("input");
  // 从原请求环境读取方法，字段缺失时不附加该项。
  const char *request_method = s->info.env->get("REQUEST_METHOD");
  if (request_method) {
    jf.dump_string("method", request_method);
  }
  // 分开传递相对路径和解码路径，保留两种表示。
  jf.dump_string("relative_uri", s->relative_uri.c_str());
  jf.dump_string("decoded_uri", s->decoded_uri.c_str());
  // 查询参数与签名使用的请求路径作为独立字段提供。
  jf.dump_string("params", s->info.request_params.c_str());
  jf.dump_string("request_uri_aws4", s->info.request_uri_aws4.c_str());
  // 仅在已经解析出对象时提供对象名。
  if (s->object) {
    jf.dump_string("object_name", s->object->get_name().c_str());
  }
  // 有认证身份时补充子用户，独立于下方用户资料。
  if (s->auth.identity) {
    jf.dump_string("subuser", s->auth.identity->get_subuser().c_str());
  }
  // 存在用户句柄时序列化当前用户信息。
  if (s->user) {
    jf.dump_object("user_info", s->user->get_info());
  }
  // 已绑定桶时才向策略服务提供桶信息。
  if (s->bucket) {
    jf.dump_object("bucket_info", s->bucket->get_info());
  }
  // 依次结束输入对象和外层对象，准备序列化正文。
  jf.close_section();
  jf.close_section();

  std::stringstream ss;
  // 将完整决策输入写入字符串流。
  jf.flush(ss);
  // 发送内容与声明的字节长度来自同一份序列化结果。
  req.set_post_data(ss.str());
  req.set_send_length(ss.str().length());

  /* send request */
  // 沿用请求的让出上下文等待传输结果，再读取响应。
  ret = req.process(op, s->yield);
  // 客户端返回负值时原样传播，不尝试解释响应为允许。
  if (ret < 0) {
    ldpp_dout(op, 2) << "OPA process error:" << bl.c_str() << dendl;
    return ret;
  }

  /* check OPA response */
  try {
    // 从响应缓冲区解析策略决策对象。
    const auto response = ceph_json::parse(bl);
    // 明确拒绝时返回 -EPERM，调用方立即退出，后面的管理员例外只适用于本地权限检查。
    if (!ceph_json::require<bool>(response, "result")) {
      ldpp_dout(op, 2) << "OPA rejecting request" << dendl;
      return -EPERM;
    }
  // 解码异常与策略明确拒绝分开报告，前者返回参数错误。
  } catch (const JSONDecoder::err& err) {
    ldpp_dout(op, 2) << "OPA parse error: " << err.what() << dendl;
    return -EINVAL;
  }

  ldpp_dout(op, 2) << "OPA accepting request" << dendl;
  // 外部检查通过，调用方下一步仍要验证具体操作的资源权限。
  return 0;
}
