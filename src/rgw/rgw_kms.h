// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/**
 * Server-side encryption integrations with Key Management Systems (SSE-KMS)
 */

#pragma once

#include <string>

static const std::string RGW_SSE_KMS_BACKEND_TESTING = "testing";
// 通过 Keystone 令牌向 Barbican 请求密钥载荷。
static const std::string RGW_SSE_KMS_BACKEND_BARBICAN = "barbican";
// Vault 路径还需按引擎区分直接读密钥和生成数据密钥。
static const std::string RGW_SSE_KMS_BACKEND_VAULT = "vault";
// KMIP 路径按名称查找后再按唯一标识取钥。
static const std::string RGW_SSE_KMS_BACKEND_KMIP = "kmip";

// 令牌模式由网关从文件加载认证头。
static const std::string RGW_SSE_KMS_VAULT_AUTH_TOKEN = "token";
// 代理模式下网关跳过本地令牌文件读取。
static const std::string RGW_SSE_KMS_VAULT_AUTH_AGENT = "agent";

// Transit 支持生成和解封对象数据密钥以及兼容旧版导出。
static const std::string RGW_SSE_KMS_VAULT_SE_TRANSIT = "transit";
// 键值引擎按标识直接取出已存的密钥。
static const std::string RGW_SSE_KMS_VAULT_SE_KV = "kv";

// 当前 KMIP 适配器固定采用按名取钥的模式。
static const std::string RGW_SSE_KMS_KMIP_SE_KV = "kv";

namespace rgw::kms {
  // 请求环境可以传入共享缓存，空指针表示直接访问后端。
  class KMSCache;
}

/**
 * Retrieves the actual server-side encryption key from a KMS system given a
 * key ID. Currently supported KMS systems are OpenStack Barbican and HashiCorp
 * Vault, but keys can also be retrieved from Ceph configuration file (if
 * kms is set to 'local').
 *
 * \params
 * TODO
 * \return
 */
// 准备写对象的明文密钥，Vault 可能同时向属性中写入封装后的数据密钥。
int make_actual_key_from_kms(const DoutPrefixProvider *dpp,
                             std::map<std::string, bufferlist>& attrs,
                             rgw::kms::KMSCache* kms_cache,
                             optional_yield y,
                             std::string& actual_key);
// 从已有对象属性恢复明文密钥，调用者还要检查算法要求的长度。
int reconstitute_actual_key_from_kms(const DoutPrefixProvider *dpp,
                                     std::map<std::string, bufferlist>& attrs,
                                     rgw::kms::KMSCache* kms_cache,
                                     optional_yield y,
                                     std::string& actual_key);
// 使用 SSE-S3 专用配置和桶密钥标识准备对象写入。
int make_actual_key_from_sse_s3(const DoutPrefixProvider *dpp,
                                std::map<std::string, bufferlist>& attrs,
                                optional_yield y,
                                std::string& actual_key);
// 读取已有 SSE-S3 对象时按保存的属性恢复密钥。
int reconstitute_actual_key_from_sse_s3(const DoutPrefixProvider *dpp,
                                        std::map<std::string, bufferlist>& attrs,
                                        optional_yield y,
                                        std::string& actual_key);

// 参数是桶密钥名称，成功后由调用方另行保存桶属性。
int create_sse_s3_bucket_key(const DoutPrefixProvider *dpp,
                             const std::string& actual_key,
                             optional_yield y);

// 调用方先判定该桶密钥可删除，再传入已保存的名称。
int remove_sse_s3_bucket_key(const DoutPrefixProvider *dpp,
                             const std::string& actual_key,
                             optional_yield y);

/**
 * SecretEngine Interface
 * Defining interface here such that we can use both a real implementation
 * of this interface, and a mock implementation in tests.
**/
// 统一按标识取钥的接口，后端各自负责解析服务端响应。
class SecretEngine {

public:
  // 成功时输出二进制密钥，负值表示无法取回可用材料。
  virtual int get_key(const DoutPrefixProvider *dpp, std::string_view key_id,
                      optional_yield y, std::string& actual_key) = 0;
  // 允许通过接口指针析构具体引擎。
  virtual ~SecretEngine(){};
};
