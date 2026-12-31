// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * RGW Etag Verifier is an RGW filter which enables the objects copied using
 * multisite sync to be verified using their ETag from source i.e. the MD5
 * checksum of the object is computed at the destination and is verified to be
 * identical to the ETag stored in the object HEAD at source cluster.
 * 
 * For MPU objects, a different filter named RGWMultipartEtagFilter is applied
 * which re-computes ETag using RGWObjManifest. This computes the ETag using the
 * same algorithm used at the source cluster i.e. MD5 sum of the individual ETag
 * on the MPU parts.
 */

#pragma once

#include "rgw_putobj.h"
#include "rgw_op.h"
#include "common/static_ptr.h"

namespace rgw::putobj {

// 跨站接收时旁路计算摘要，正文仍沿原有写入管道传递。
class ETagVerifier : public rgw::putobj::Pipe
{
protected:
  // 借用接收端上下文读取日志配置。
  CephContext* cct;
  // 普通对象累计整个数据流的摘要，分段对象只累计当前段。
  MD5 hash;
  // 空串表示尚未生成供上层比较的文本。
  std::string calculated_etag;

public:
  // 保存下游处理器，摘要只用于复现源端 ETag。
  ETagVerifier(CephContext* cct_, rgw::sal::DataProcessor *next)
    : Pipe(next), cct(cct_) {
      // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
      hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    }

  // 调用方在数据流结束后显式收尾。
  virtual void calculate_etag() = 0;
  // 只取缓存值，读取本身不会结束摘要。
  std::string get_calculated_etag() { return calculated_etag;}

}; /* ETagVerifier */

// 普通对象即使跨多个物理条带也只计算一次 MD5。
class ETagVerifier_Atomic : public ETagVerifier
{
public:
  // 直接接入已有写入链，无需保存条带边界。
  ETagVerifier_Atomic(CephContext* cct_, rgw::sal::DataProcessor *next)
    : ETagVerifier(cct_, next) {}

  // 按到达顺序累计正文并保留逻辑偏移。
  int process(bufferlist&& data, uint64_t logical_offset) override;
  // 输出不带分段数的十六进制摘要。
  void calculate_etag() override;

}; /* ETagVerifier_Atomic */

// 分段上传按源端分段边界重建两级摘要。
class ETagVerifier_MPU : public ETagVerifier
{
  // 按顺序保存每段在未压缩正文中的起始字节偏移。
  std::vector<uint64_t> part_ofs;
  // 两个下标分别指向正在累计的段和下一条切分边界。
  uint64_t cur_part_index{0}, next_part_index{1};
  // 外层摘要依次吸收各段的二进制 MD5。
  MD5 mpu_etag_hash;
 
  // 结束当前段并把两个下标移到下一段。
  void process_end_of_MPU_part();

public:
  // 接管工厂还原的偏移表，后续不再依赖源清单。
  ETagVerifier_MPU(CephContext* cct,
                             std::vector<uint64_t> part_ofs,
                             rgw::sal::DataProcessor *next)
    : ETagVerifier(cct, next),
      part_ofs(std::move(part_ofs))
  {
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  }

  // 只拆分摘要输入，下游仍收到完整缓冲区。
  int process(bufferlist&& data, uint64_t logical_offset) override;
  // 在外层摘要后附加清单中收集到的段数。
  void calculate_etag() override;

}; /* ETagVerifier_MPU */

// 按较大的实现预留原地构造空间。
constexpr auto max_etag_verifier_size = std::max(
    sizeof(ETagVerifier_Atomic),
    sizeof(ETagVerifier_MPU)
  );
// 接收回调持有具体校验器并通过基类接入管道。
using etag_verifier_ptr = ceph::static_ptr<ETagVerifier, max_etag_verifier_size>;

// 成功时构造与源清单匹配的过滤器，失败时由调用方决定是否继续同步。
int create_etag_verifier(const DoutPrefixProvider *dpp, 
                         CephContext* cct, rgw::sal::DataProcessor* next,
                         const bufferlist& manifest_bl,
                         const std::optional<RGWCompressionInfo>& compression,
                         etag_verifier_ptr& verifier);

} // namespace rgw::putobj
