#include "CephxProtocol.h"
#include "CephxAuthorizeHandler.h"
#include "common/dout.h"

#define dout_subsys ceph_subsys_auth

// 将协议校验结果交给连接层，具体服务仍需解释票内权限。
bool CephxAuthorizeHandler::verify_authorizer(
  CephContext *cct,
  const KeyStore& keys,
  const ceph::bufferlist& authorizer_data,
  size_t connection_secret_required_len,
  ceph::bufferlist *authorizer_reply,
  EntityName *entity_name,
  uint64_t *global_id,
  AuthCapsInfo *caps_info,
  CryptoKey *session_key,
  std::string *connection_secret,
  std::unique_ptr<AuthAuthorizerChallenge> *challenge)
{
  // 从凭据头开始读，保留调用方的原始缓冲区。
  auto iter = authorizer_data.cbegin();

  // 空请求连票据头都没有，直接拒绝且不生成挑战。
  if (!authorizer_data.length()) {
    ldout(cct, 1) << "verify authorizer, authorizer_data.length()=0" << dendl;
    return false;
  }

  // 暂存解出的票据，避免在挑战尚未完成时写入对端身份。
  CephXServiceTicketInfo auth_ticket_info;

  // 由协议层按密钥版本验票，并按调用方要求生成挑战或带连接秘密的回包。
  bool isvalid = cephx_verify_authorizer(cct, keys, iter,
					 connection_secret_required_len,
					 auth_ticket_info,
					 challenge, connection_secret,
					 authorizer_reply);

  // 最终回包生成成功才填写四项输出，经典 OSD 还要把权限解析到 Session。
  if (isvalid) {
    // 权限取自签发给目标服务的票据，供上层检查操作范围。
    *caps_info = auth_ticket_info.ticket.caps;
    // 实体名和全局编号共同标识这次认证的对端。
    *entity_name = auth_ticket_info.ticket.name;
    *global_id = auth_ticket_info.ticket.global_id;
    // 交给会话层的是票内共享密钥，连接秘密另由协议层填写。
    *session_key = auth_ticket_info.session_key;
  }

  // 返回假时，经典 MonClient 仅在首包新建挑战时继续握手，否则清除挑战并报错。
  return isvalid;
}

// Return type of crypto used for this session's data;  for cephx, symmetric authentication

// 向会话层报告 CephX 使用的认证方式。
int CephxAuthorizeHandler::authorizer_session_crypto() 
{
  return SESSION_SYMMETRIC_AUTHENTICATE;
}
