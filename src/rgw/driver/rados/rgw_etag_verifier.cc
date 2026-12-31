// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_etag_verifier.h"
#include "rgw_obj_manifest.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::putobj {

// 根据源对象的首条布局规则选择摘要算法。
int create_etag_verifier(const DoutPrefixProvider *dpp, 
                         CephContext* cct, rgw::sal::DataProcessor* filter,
                         const bufferlist& manifest_bl,
                         const std::optional<RGWCompressionInfo>& compression,
                         etag_verifier_ptr& verifier)
{
  RGWObjManifest manifest;

  try {
    // 从属性副本读取清单，不改变原缓冲区。
    auto miter = manifest_bl.cbegin();
    decode(manifest, miter);
  // 清单损坏时返回初始化错误，跨站接收回调沿用原过滤链继续接收。
  } catch (buffer::error& err) {
    ldpp_dout(dpp, 0) << "ERROR: couldn't decode manifest" << dendl;
    return -EIO;
  }

  RGWObjManifestRule rule;
  // 用零偏移定位起始规则，不能按底层对象个数判断是否分段。
  bool found = manifest.get_rule(0, &rule);
  // 缺少规则时无法确定算法，显式清单也可能走到这里。
  if (!found) {
    ldpp_dout(dpp, -1) << "ERROR: manifest->get_rule() could not find rule" << dendl;
    return -EIO;
  }

  // 起始段号为零时按整个数据流计算，无需换算压缩块边界。
  if (rule.start_part_num == 0) {
    /* Atomic object */
    // 原地构造过滤器并把原管道作为下游。
    verifier.emplace<ETagVerifier_Atomic>(cct, filter);
    return 0;
  }

  // 以最大偏移作哨兵，让第一个零偏移也能入表。
  uint64_t cur_part_ofs = UINT64_MAX;
  std::vector<uint64_t> part_ofs;

  /*
   * We must store the offset of each part to calculate the ETAGs for each
   * MPU part. These part ETags then become the input for the MPU object
   * Etag.
   */
  // 清单按条带推进，一个上传段可能对应多次迭代。
  for (auto mi = manifest.obj_begin(dpp); mi != manifest.obj_end(dpp); ++mi) {
    // 同一段的后续条带不应增加最终 ETag 的段数。
    if (cur_part_ofs == mi.get_part_ofs())
      continue;
    // 记录新段起点供下一轮去重。
    cur_part_ofs = mi.get_part_ofs();
    ldpp_dout(dpp, 20) << "MPU Part offset:" << cur_part_ofs << dendl;
    part_ofs.push_back(cur_part_ofs);
  }

  // 源端压缩时，清单坐标与进入过滤器的正文坐标不同。
  if (compression) {
    // if the source object was compressed, the manifest is storing
    // compressed part offsets. transform the compressed offsets back to
    // their original offsets by finding the first block of each part
    const auto& blocks = compression->blocks;
    // 段起点有序，下一次查找可从上一次命中处继续。
    auto block = blocks.begin();
    // 逐项把存储偏移替换为解压后的字节偏移。
    for (auto& ofs : part_ofs) {
      // find the compression_block with new_ofs == ofs
      constexpr auto less = [] (const compression_block& block, uint64_t ofs) {
        return block.new_ofs < ofs;
      };
      // 按压缩后起点查找首个不小于目标的块。
      block = std::lower_bound(block, blocks.end(), ofs, less);
      // 找到更大的起点也无法准确切段，放弃构造校验器。
      if (block == blocks.end() || block->new_ofs != ofs) {
        ldpp_dout(dpp, 4) << "no match for compressed offset " << ofs
            << ", disabling etag verification" << dendl;
        return -EIO;
      }
      // 只有块首精确匹配时才使用对应的原文起点。
      ofs = block->old_ofs;
      ldpp_dout(dpp, 20) << "MPU Part uncompressed offset:" << ofs << dendl;
    }
  }

  // 移交偏移表，工厂返回后过滤器独立持有分段信息。
  verifier.emplace<ETagVerifier_MPU>(cct, std::move(part_ofs), filter);
  return 0;
}

// 转交缓冲区前先把正文并入整对象摘要。
int ETagVerifier_Atomic::process(bufferlist&& in, uint64_t logical_offset)
{
  bufferlist out;
  // 空缓冲区只向下游传递刷新信号。
  if (in.length() > 0)
    hash.Update((const unsigned char *)in.c_str(), in.length());

  // 下游错误直接上送，当前摘要已经吸收本次输入。
  return Pipe::process(std::move(in), logical_offset);
}

// 将最终的二进制摘要转换为源端比较所用的文本。
void ETagVerifier_Atomic::calculate_etag()
{
  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];

  /* Return early if ETag has already been calculated */
  // 已收尾时复用结果，避免再次结束同一摘要。
  if (!calculated_etag.empty())
    return;

  // 即使正文为空也要生成空串的 MD5。
  hash.Final(m);
  calculated_etag.clear();
  // 每个摘要字节占两个十六进制字符。
  calculated_etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(m, std::back_inserter(calculated_etag));
  ldout(cct, 20) << "Single part object: " << " etag:" << calculated_etag
                 << dendl;
}

// 把一个已结束的分段折入外层摘要并准备接收下一段。
void ETagVerifier_MPU::process_end_of_MPU_part()
{
  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
  std::string calculated_etag_part;

  // 先取出本段的固定长度摘要。
  hash.Final(m);
  // 外层输入使用原始字节，十六进制文本仅供显示。
  mpu_etag_hash.Update((const unsigned char *)m, sizeof(m));
  // 只重置内层状态，保留已累计的各段摘要。
  hash.Restart();

  if (cct->_conf->subsys.should_gather(dout_subsys, 20)) {
    calculated_etag_part.clear();
    calculated_etag_part.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);

    buf_to_hex(m, std::back_inserter(calculated_etag_part));
    ldout(cct, 20) << "Part etag: " << calculated_etag_part << dendl;
  }

  // 同步推进当前段和下一边界，末段的下一下标等于段数。
  cur_part_index++;
  next_part_index++;
}

// 按逻辑字节范围切分摘要输入，一次调用至多跨一条边界进行拆分。
int ETagVerifier_MPU::process(bufferlist&& in, uint64_t logical_offset)
{
  // 这里算出的是缓冲区末字节之后的位置。
  uint64_t bl_end = in.length() + logical_offset;

  /* Handle the last MPU part */
  // 末段没有下一个起点，剩余输入全部留给最终收尾。
  if (size_t(next_part_index) == part_ofs.size()) {
    hash.Update((const unsigned char *)in.c_str(), in.length());
    goto done;
  }

  /* Incoming bufferlist spans two MPU parts. Calculate separate ETags */
  // 只有越过边界才拆分，末端恰好等于边界时走整块分支。
  if (bl_end > part_ofs[next_part_index]) {

    // 以当前块起点到下一段起点的距离截取前半段。
    uint64_t part_one_len = part_ofs[next_part_index] - logical_offset;
    hash.Update((const unsigned char *)in.c_str(), part_one_len);
    // 先结算旧段，再用更新后的当前下标定位余下字节。
    process_end_of_MPU_part();

    // 余下的字节从新段的零偏移开始累计。
    hash.Update((const unsigned char *)in.c_str() + part_one_len,
      bl_end - part_ofs[cur_part_index]);
    /*
     * If we've moved to the last part of the MPU, avoid usage of
     * parts_ofs[next_part_index] as it will lead to our-of-range access.
     */
    // 进入末段后直接转发，避免再取越界的下一段起点。
    if (size_t(next_part_index) == part_ofs.size())
      goto done;
  } else {
    // 未越过下一段起点时只更新当前段。
    hash.Update((const unsigned char *)in.c_str(), in.length());
  }

  /* Update the MPU Etag if the current part has ended */
  // 此处比较的是排他末端再加一，恰好对齐边界时不会在此结段。
  if (logical_offset + in.length() + 1 == part_ofs[next_part_index])
    process_end_of_MPU_part();

done:
  // 两段共用原输入，仅向下游移交一次并透传返回码。
  return Pipe::process(std::move(in), logical_offset);
}

// 收齐正文后补入末段并生成带段数的复合 ETag。
void ETagVerifier_MPU::calculate_etag()
{
  // 后缀取偏移表的条目数，与源端最大段号可能不同。
  const uint32_t parts = part_ofs.size();
  constexpr auto digits10 = std::numeric_limits<uint32_t>::digits10;
  constexpr auto extra = 2 + digits10; // add "-%u\0" at the end

  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE], mpu_m[CEPH_CRYPTO_MD5_DIGESTSIZE];

  /* Return early if ETag has already been calculated */
  // 重复读取结果时不能把末段再次并入。
  if (!calculated_etag.empty())
    return;

  // 为十六进制正文和十进制段数后缀预留空间。
  calculated_etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + extra);

  // 末段没有后继边界，由流结束触发收尾。
  hash.Final(m);
  mpu_etag_hash.Update((const unsigned char *)m, sizeof(m));

  /* Refer RGWCompleteMultipart::execute() for ETag calculation for MPU object */
  // 先结束外层摘要再转成文本，段数不参与 MD5。
  mpu_etag_hash.Final(mpu_m);
  buf_to_hex(mpu_m, std::back_inserter(calculated_etag));
  // 连字符及段数是最终比较字符串的一部分。
  fmt::format_to(std::back_inserter(calculated_etag), "-{}", parts);

  ldout(cct, 20) << "MPU calculated ETag:" << calculated_etag << dendl;
}

} // namespace rgw::putobj
