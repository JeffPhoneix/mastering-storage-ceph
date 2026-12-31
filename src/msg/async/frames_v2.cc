// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "frames_v2.h"

#include <ostream>

#include <fmt/format.h>

namespace ceph::msgr::v2 {

// 按前导声明的逻辑长度裁掉尾部填充，不检查填充字节的内容。
// Unpads bufferlist to unpadded_len.
static void unpad_zero(bufferlist& bl, uint32_t unpadded_len) {
  // 缓冲长度不足时无法通过裁剪恢复原段。
  ceph_assert(bl.length() >= unpadded_len);
  // 仅在有多余字节时移除逻辑末尾之后的部分。
  if (bl.length() > unpadded_len) {
    bl.splice(unpadded_len, bl.length() - unpadded_len);
  }
}

// 从最后一个非空段确定发送段数，保留中间空段的固定下标。
// Discards trailing empty segments, unless there is just one segment.
// A frame always has at least one (possibly empty) segment.
static size_t calc_num_segments(const bufferlist segment_bls[],
                                size_t segment_count) {
  // 输入必须至少提供一个槽位且不超过前导容量。
  ceph_assert(segment_count > 0 && segment_count <= MAX_NUM_SEGMENTS);
  // 倒序查找，遇到非空段即确定需要保留的前缀。
  for (size_t i = segment_count; i-- > 0; ) {
    if (segment_bls[i].length() > 0) {
      return i + 1;
    }
  }
  // 全部为空时仍编码一段，空载荷控制帧也有合法前导。
  return 1;
}

// 依据发送端相同的种子复算单段校验值。
static void check_segment_crc(const bufferlist& segment_bl,
                              uint32_t expected_crc) {
  uint32_t crc = segment_bl.crc32c(-1);
  // 校验不符抛出帧错误，协议层不会把它当作发送方主动中止。
  if (crc != expected_crc) {
    throw FrameError(fmt::format(
        "bad segment crc calculated={} expected={}", crc, expected_crc));
  }
}

// 解读新版尾部状态，区分正常完成、主动中止和非法编码。
// Returns true if the frame is ready for dispatching, or false if
// it was aborted by the sender and must be dropped.
static bool check_epilogue_late_status(__u8 late_status) {
  // 只取低四位判断，忽略高位保留字段。
  __u8 aborted = late_status & FRAME_LATE_STATUS_ABORTED_MASK;
  // 除两个合法码字外都视为帧错误。
  if (aborted != FRAME_LATE_STATUS_ABORTED &&
      aborted != FRAME_LATE_STATUS_COMPLETE) {
    throw FrameError(fmt::format("bad late_status"));
  }
  // 合法中止返回假，接收方可释放限流额度并继续读下一帧。
  return aborted == FRAME_LATE_STATUS_COMPLETE;
}

// 将最终段描述和标志写入前导，供接收方规划后续读取。
void FrameAssembler::fill_preamble(Tag tag,
                                   preamble_block_t& preamble) const {
  // 清零保留位及未用段槽，使其也具有确定的校验输入。
  preamble = {};
  // 标签决定接收端进入哪个协议处理分支。
  preamble.tag = static_cast<__u8>(tag);
  // 按原顺序写入段长和对齐要求，长度尚未计入加密填充。
  for (size_t i = 0; i < m_descs.size(); i++) {
    preamble.segments[i].length = m_descs[i].logical_len;
    preamble.segments[i].alignment = m_descs[i].align;
  }
  // 段数只覆盖保留的槽位，压缩标志随前导传递。
  preamble.num_segments = m_descs.size();
  preamble.flags = m_flags;  

  // 用零作种子覆盖校验字段之前的所有前导字节。
  preamble.crc = ceph_crc32c(
      0, reinterpret_cast<const unsigned char*>(&preamble),
      sizeof(preamble) - sizeof(preamble.crc));
}

// 汇总当前描述中的有效字节，压缩成功后这里反映压缩长度。
uint64_t FrameAssembler::get_frame_logical_len() const {
  ceph_assert(!m_descs.empty());
  uint64_t logical_len = 0;
  // 按段累加到六十四位总数，不含前导、填充和尾部。
  for (size_t i = 0; i < m_descs.size(); i++) {
    logical_len += m_descs[i].logical_len;
  }
  return logical_len;
}

// 按当前协议版本和保护方式计算整帧实际传输字节数。
uint64_t FrameAssembler::get_frame_onwire_len() const {
  ceph_assert(!m_descs.empty());
  // 前导可能已经包含首段的一部分及其认证标签。
  uint64_t onwire_len = get_preamble_onwire_len();
  // 每段只计前导之外仍需传输的字节。
  for (size_t i = 0; i < m_descs.size(); i++) {
    onwire_len += get_segment_onwire_len(i);
  }
  // 加上本格式要求的尾部，单段新版帧此项为零。
  onwire_len += get_epilogue_onwire_len();
  return onwire_len;
}

// 旧版校验和格式使用固定尾部存放所有段的校验值。
bufferlist FrameAssembler::asm_crc_rev0(const preamble_block_t& preamble,
                                        bufferlist segment_bls[]) const {
  // 零初始化使中止位和未用校验槽保持为零。
  epilogue_crc_rev0_block_t epilogue{};

  // 为固定前导和尾部预留空间，段数据从原链移入。
  bufferlist frame_bl(sizeof(preamble) + sizeof(epilogue));
  frame_bl.append(reinterpret_cast<const char*>(&preamble), sizeof(preamble));
  // 包括中间空段在内，每段都按原下标占一个校验槽。
  for (size_t i = 0; i < m_descs.size(); i++) {
    ceph_assert(segment_bls[i].length() == m_descs[i].logical_len);
    // 禁用数据校验仍保留槽位并填零。
    epilogue.crc_values[i] = m_with_data_crc ? segment_bls[i].crc32c(-1) : 0;
    // 只有非空段需要转移底层缓冲。
    if (segment_bls[i].length() > 0) {
      frame_bl.claim_append(segment_bls[i]);
    }
  }
  // 即便只有一段，旧版也要追加尾部。
  frame_bl.append(reinterpret_cast<const char*>(&epilogue), sizeof(epilogue));
  return frame_bl;
}

// 旧版安全格式把前导、各段和尾部作为一个认证单元。
bufferlist FrameAssembler::asm_secure_rev0(const preamble_block_t& preamble,
                                           bufferlist segment_bls[]) const {
  // 先把固定前导序列化到独立输入链。
  bufferlist preamble_bl(sizeof(preamble));
  preamble_bl.append(reinterpret_cast<const char*>(&preamble),
                     sizeof(preamble));

  // 零值尾部表示未中止，随段数据一同加密。
  epilogue_secure_rev0_block_t epilogue{};
  bufferlist epilogue_bl(sizeof(epilogue));
  epilogue_bl.append(reinterpret_cast<const char*>(&epilogue),
                     sizeof(epilogue));

  // preamble + MAX_NUM_SEGMENTS + epilogue
  // 长度序列依次覆盖前导、已填充的各段和尾部。
  uint32_t onwire_lens[MAX_NUM_SEGMENTS + 2];
  onwire_lens[0] = preamble_bl.length();
  // 描述下标偏移一位，为首项前导留位。
  for (size_t i = 0; i < m_descs.size(); i++) {
    onwire_lens[i + 1] = segment_bls[i].length();  // already padded
  }
  onwire_lens[m_descs.size() + 1] = epilogue_bl.length();
  // 按实际段数预留整个单元的输出，只在末尾生成一次标签。
  m_crypto->tx->reset_tx_handler(onwire_lens,
                                 onwire_lens + m_descs.size() + 2);
  // 先输入前导，接收方会从这里开始同一轮解密。
  m_crypto->tx->authenticated_encrypt_update(preamble_bl);
  // 依次送入非空段，空段不产生密文字节。
  for (size_t i = 0; i < m_descs.size(); i++) {
    if (segment_bls[i].length() > 0) {
      m_crypto->tx->authenticated_encrypt_update(segment_bls[i]);
    }
  }
  // 尾部也受本轮认证保护。
  m_crypto->tx->authenticated_encrypt_update(epilogue_bl);
  // 取回整帧密文和唯一的末尾标签。
  return m_crypto->tx->authenticated_encrypt_final();
}

// 新版校验和格式把首段校验值紧跟在首段之后。
bufferlist FrameAssembler::asm_crc_rev1(const preamble_block_t& preamble,
                                        bufferlist segment_bls[]) const {
  epilogue_crc_rev1_block_t epilogue{};
  // 多段帧须显式写入合法完成码，零值不表示完成。
  epilogue.late_status |= FRAME_LATE_STATUS_COMPLETE;

  // 预留固定字段空间，是否实际写入首段校验值和尾部由段布局决定。
  bufferlist frame_bl(sizeof(preamble) + FRAME_CRC_SIZE + sizeof(epilogue));
  frame_bl.append(reinterpret_cast<const char*>(&preamble), sizeof(preamble));

  ceph_assert(segment_bls[0].length() == m_descs[0].logical_len);
  // 空首段没有附加校验字段，非空时即便关闭校验也要写四字节。
  if (segment_bls[0].length() > 0) {
    // 移走原链前先计算校验值，再把它编码到段尾。
    uint32_t crc = m_with_data_crc ? segment_bls[0].crc32c(-1) : 0;
    frame_bl.claim_append(segment_bls[0]);
    encode(crc, frame_bl);
  }
  // 单段帧到此结束，接收方不会再读尾部。
  if (m_descs.size() == 1) {
    return frame_bl;  // no epilogue if only one segment
  }

  // 余段从下标一开始，尾部的校验数组从零开始。
  for (size_t i = 1; i < m_descs.size(); i++) {
    ceph_assert(segment_bls[i].length() == m_descs[i].logical_len);
    // 每段在尾部的槽位比原段下标小一。
    epilogue.crc_values[i - 1] =
            m_with_data_crc ? segment_bls[i].crc32c(-1) : 0;
    // 空段保留校验位置但不拼接数据。
    if (segment_bls[i].length() > 0) {
      frame_bl.claim_append(segment_bls[i]);
    }
  }
  // 多段帧最后写入完成状态和余段校验数组。
  frame_bl.append(reinterpret_cast<const char*>(&epilogue), sizeof(epilogue));
  return frame_bl;
}

// 新版安全格式分别认证含内联区的前导、首段余部以及其余段和尾部。
bufferlist FrameAssembler::asm_secure_rev1(const preamble_block_t& preamble,
                                           bufferlist segment_bls[]) const {
  bufferlist preamble_bl;
  // 首段放不下时只取固定长度的前缀，剩余数据留在原链。
  if (segment_bls[0].length() > FRAME_PREAMBLE_INLINE_SIZE) {
    // first segment is partially inlined, inline buffer is full
    preamble_bl.reserve(sizeof(preamble));
    preamble_bl.append(reinterpret_cast<const char*>(&preamble),
                       sizeof(preamble));
    // 将首段前缀移至前导之后，防止后面重复发送。
    segment_bls[0].splice(0, FRAME_PREAMBLE_INLINE_SIZE, &preamble_bl);
  } else {
    // first segment is fully inlined, inline buffer may need padding
    // 首段全部内联时计算填满固定区域还需多少零字节。
    uint32_t pad_len = FRAME_PREAMBLE_INLINE_SIZE - segment_bls[0].length();
    preamble_bl.reserve(sizeof(preamble) + pad_len);
    preamble_bl.append(reinterpret_cast<const char*>(&preamble),
                       sizeof(preamble));
    // 移走整段后原链为空，后面无需为首段另开一轮。
    preamble_bl.claim_append(segment_bls[0]);
    // 即使首段为空也要补足内联区，让前导读长保持固定。
    if (pad_len > 0) {
      preamble_bl.append_zero(pad_len);
    }
  }

  // 为前导和内联区单独开启一轮认证。
  m_crypto->tx->reset_tx_handler({preamble_bl.length()});
  // 一起加密固定前导和首段前缀。
  m_crypto->tx->authenticated_encrypt_update(preamble_bl);
  // 首个标签使接收方可以先验证前导再按段长继续读取。
  auto frame_bl = m_crypto->tx->authenticated_encrypt_final();

  // 只有内联区之外还有首段字节时才需要第二个认证单元。
  if (segment_bls[0].length() > 0) {
    // 用剩余长度重置，避免把已认证的内联前缀重复计入。
    m_crypto->tx->reset_tx_handler({segment_bls[0].length()});
    m_crypto->tx->authenticated_encrypt_update(segment_bls[0]);
    // 将余部密文及其独立标签接在前导之后。
    frame_bl.claim_append(m_crypto->tx->authenticated_encrypt_final());
  }
  // 即使首段拆成两次认证，单段帧仍然没有尾部。
  if (m_descs.size() == 1) {
    return frame_bl;  // no epilogue if only one segment
  }

  // 多段帧把完成码放进最后一轮加密的尾部。
  epilogue_secure_rev1_block_t epilogue{};
  epilogue.late_status |= FRAME_LATE_STATUS_COMPLETE;
  bufferlist epilogue_bl(sizeof(epilogue));
  epilogue_bl.append(reinterpret_cast<const char*>(&epilogue),
                     sizeof(epilogue));

  // MAX_NUM_SEGMENTS - 1 + epilogue
  uint32_t onwire_lens[MAX_NUM_SEGMENTS];
  // 长度数组跳过首段，从零开始排列各余段的填充后长度。
  for (size_t i = 1; i < m_descs.size(); i++) {
    onwire_lens[i - 1] = segment_bls[i].length();  // already padded
  }
  // 最后一项留给尾部，数组有效项数恰好等于段数。
  onwire_lens[m_descs.size() - 1] = epilogue_bl.length();
  // 后续段共用一次认证，空段不单独消耗一次重置。
  m_crypto->tx->reset_tx_handler(onwire_lens, onwire_lens + m_descs.size());
  // 依序加密每个非空余段，保持与接收端相同的输入顺序。
  for (size_t i = 1; i < m_descs.size(); i++) {
    if (segment_bls[i].length() > 0) {
      m_crypto->tx->authenticated_encrypt_update(segment_bls[i]);
    }
  }
  // 最后输入尾部，使完成状态也在认证范围内。
  m_crypto->tx->authenticated_encrypt_update(epilogue_bl);
  // 追加本轮密文和标签后，整帧缓冲才构造完成。
  frame_bl.claim_append(m_crypto->tx->authenticated_encrypt_final());
  return frame_bl;
}

// 把分段载荷组装为可交给连接写出的缓冲链，此处尚未发送。
bufferlist FrameAssembler::assemble_frame(Tag tag, bufferlist segment_bls[],
                                          const uint16_t segment_aligns[],
                                          size_t segment_count) {  
  // 清除上一帧的压缩标志，避免本帧回退时沿用。
  m_flags = 0;
  // 去掉末尾空槽，按实际段数重建描述表。
  m_descs.resize(calc_num_segments(segment_bls, segment_count));
  // 先记录原始字节数和对齐要求，供压缩和前导编码使用。
  for (size_t i = 0; i < m_descs.size(); i++) {
    m_descs[i].logical_len = segment_bls[i].length();
    m_descs[i].align = segment_aligns[i];
  }

  // 连接启用压缩后仍需逐帧尝试，失败可继续使用原段。
  if (m_compression->tx) {   
    asm_compress(segment_bls);
  }

  preamble_block_t preamble;
  // 压缩可能改变长度和标志，必须在尝试结束后生成前导。
  fill_preamble(tag, preamble);

  // 成对安装的处理器以接收指针是否存在区分安全与校验和路径。
  if (m_crypto->rx) {
    // 安全模式逐段补齐，前导中的长度继续指向未填充部分。
    for (size_t i = 0; i < m_descs.size(); i++) {
      ceph_assert(segment_bls[i].length() == m_descs[i].logical_len);
      // We're padding segments to biggest cipher's block size. Although
      // AES-GCM can live without that as it's a stream cipher, we don't
      // want to be fixed to stream ciphers only.
      // 按协议块大小向上取整，与分配缓冲区的地址对齐要求分开。
      uint32_t padded_len = get_segment_padded_len(i);
      // 已对齐时不追加字节，否则只在段尾补足差额。
      if (padded_len > segment_bls[i].length()) {
        uint32_t pad_len = padded_len - segment_bls[i].length();
        segment_bls[i].reserve(pad_len);
        segment_bls[i].append_zero(pad_len);
      }
    }
    // 新版独立保护首段，旧版整帧共用一个认证标签。
    if (m_is_rev1) {
      return asm_secure_rev1(preamble, segment_bls);
    }
    return asm_secure_rev0(preamble, segment_bls);
  }
  // 非安全模式也按修订版选择首段校验值所在位置。
  if (m_is_rev1) {
    return asm_crc_rev1(preamble, segment_bls);
  }
  return asm_crc_rev0(preamble, segment_bls);
}

// 先解析固定前导并保存段描述，后续读取才能确定各段长度。
Tag FrameAssembler::disassemble_preamble(bufferlist& preamble_bl) {
  // 安全模式从前导开始新一轮接收认证。
  if (m_crypto->rx) {
    m_crypto->rx->reset_rx_handler();
    // 新版前导包含内联区和独立标签，可以立即验证。
    if (m_is_rev1) {
      ceph_assert(preamble_bl.length() == FRAME_PREAMBLE_WITH_INLINE_SIZE +
                                          get_auth_tag_len());
      // 验证后保留已解密内联区，稍后用它恢复首段。
      m_crypto->rx->authenticated_decrypt_update_final(preamble_bl);
    } else {
      // 旧版仅解密前导，整帧认证要等尾部到齐。
      ceph_assert(preamble_bl.length() == sizeof(preamble_block_t));
      m_crypto->rx->authenticated_decrypt_update(preamble_bl);
    }
  } else {
    // 普通模式前导只含固定结构。
    ceph_assert(preamble_bl.length() == sizeof(preamble_block_t));
  }

  // I expect ceph_le32 will make the endian conversion for me. Passing
  // everything through ::Decode is unnecessary.
  // 取得连续前导视图，小端字段按对应包装类型读取。
  auto preamble = reinterpret_cast<const preamble_block_t*>(
      preamble_bl.c_str());
  // check preamble crc before any further processing
  // 即使禁用了数据段校验也要验证前导。
  uint32_t crc = ceph_crc32c(
      0, reinterpret_cast<const unsigned char*>(preamble),
      sizeof(*preamble) - sizeof(preamble->crc));
  // 前导损坏时拒绝据其长度安排后续读取。
  if (crc != preamble->crc) {
    throw FrameError(fmt::format(
        "bad preamble crc calculated={} expected={}", crc, (uint32_t)preamble->crc));
  }

  // see calc_num_segments()
  // 段数须能索引固定描述数组，也必须为首段留出位置。
  if (preamble->num_segments < 1 ||
      preamble->num_segments > MAX_NUM_SEGMENTS) {
    throw FrameError(fmt::format(
        "bad number of segments num_segments={}", preamble->num_segments));
  }
  // 多段帧不允许尾段为空，中间空段和单个空段仍合法。
  if (preamble->num_segments > 1 &&
      preamble->segments[preamble->num_segments - 1].length == 0) {
    throw FrameError("last segment empty");
  }

  // 通过布局检查后才按对端给出的数量更新当前帧描述。
  m_descs.resize(preamble->num_segments);
  // 保存每段未填充的字节数和接收缓冲对齐要求。
  for (size_t i = 0; i < m_descs.size(); i++) {
    m_descs[i].logical_len = preamble->segments[i].length;
    m_descs[i].align = preamble->segments[i].alignment;
  }

  // 新帧标志覆盖旧值，解压路径据此决定是否工作。
  m_flags = preamble->flags;
  // If frame has been compressed, 
  // we need to make sure the compression handler has been setup
  // 声明压缩却未安装接收处理器会触发强制断言。
  ceph_assert_always(!is_compressed() || m_compression->rx);

  // 返回帧类型供协议状态机选择读取和分发路径。
  return static_cast<Tag>(preamble->tag);
}

// 旧版普通帧从尾部按原段下标取得所有校验值。
bool FrameAssembler::disasm_all_crc_rev0(bufferlist segment_bls[],
                                         bufferlist& epilogue_bl) const {
  ceph_assert(epilogue_bl.length() == sizeof(epilogue_crc_rev0_block_t));
  auto epilogue = reinterpret_cast<const epilogue_crc_rev0_block_t*>(
      epilogue_bl.c_str());

  // 每段应恰好读到逻辑长度，校验开启时再逐段核对内容。
  for (size_t i = 0; i < m_descs.size(); i++) {
    ceph_assert(segment_bls[i].length() == m_descs[i].logical_len);
    if (m_with_data_crc) {
      check_segment_crc(segment_bls[i], epilogue->crc_values[i]);
    }
  }
  // 旧版用单个中止位决定是否交付，置位时直接返回假。
  return !(epilogue->late_flags & FRAME_LATE_FLAG_ABORTED);
}

// 延续前导阶段启动的解密状态，直到旧版尾部才验证整帧。
bool FrameAssembler::disasm_all_secure_rev0(bufferlist segment_bls[],
                                            bufferlist& epilogue_bl) const {
  // 按填充后长度核对每段，空段无需输入密码库。
  for (size_t i = 0; i < m_descs.size(); i++) {
    ceph_assert(segment_bls[i].length() == get_segment_padded_len(i));
    if (segment_bls[i].length() > 0) {
      // 原地解密后按描述去掉填充，此时仍不能分发。
      m_crypto->rx->authenticated_decrypt_update(segment_bls[i]);
      unpad_zero(segment_bls[i], m_descs[i].logical_len);
    }
  }

  // 尾部还应包含覆盖前导和所有段的标签。
  ceph_assert(epilogue_bl.length() == sizeof(epilogue_secure_rev0_block_t) +
                                      get_auth_tag_len());
  // 最终认证通过后才能读取尾部中止位。
  m_crypto->rx->authenticated_decrypt_update_final(epilogue_bl);
  auto epilogue = reinterpret_cast<const epilogue_secure_rev0_block_t*>(
      epilogue_bl.c_str());
  // 将发送方中止与认证抛错分开向上报告。
  return !(epilogue->late_flags & FRAME_LATE_FLAG_ABORTED);
}

// 新版普通帧从首段自身末尾取得校验值。
void FrameAssembler::disasm_first_crc_rev1(bufferlist& preamble_bl,
                                           bufferlist& segment_bl) const {
  ceph_assert(preamble_bl.length() == sizeof(preamble_block_t));
  // 只有非空首段才附带四字节校验字段。
  if (m_descs[0].logical_len > 0) {
    ceph_assert(segment_bl.length() == m_descs[0].logical_len +
                                       FRAME_CRC_SIZE);
    // 从逻辑数据末尾开始解码，避免把数据本身当作校验字段。
    bufferlist::const_iterator it(&segment_bl, m_descs[0].logical_len);
    uint32_t expected_crc;
    decode(expected_crc, it);
    // 无论是否校验，都要剥离附加字段再向上交付。
    segment_bl.splice(m_descs[0].logical_len, FRAME_CRC_SIZE);
    // 开启数据校验时只对剥离后的有效载荷复算。
    if (m_with_data_crc) {
      check_segment_crc(segment_bl, expected_crc);
    }
  } else {
    // 空首段不应额外读入任何字节。
    ceph_assert(segment_bl.length() == 0);
  }
}

// 新版普通帧的尾部仅校验首段之后的段。
bool FrameAssembler::disasm_remaining_crc_rev1(bufferlist segment_bls[],
                                               bufferlist& epilogue_bl) const {
  ceph_assert(epilogue_bl.length() == sizeof(epilogue_crc_rev1_block_t));
  auto epilogue = reinterpret_cast<const epilogue_crc_rev1_block_t*>(
      epilogue_bl.c_str());

  // 跳过已单独处理的首段，余段长度应与前导声明一致。
  for (size_t i = 1; i < m_descs.size(); i++) {
    ceph_assert(segment_bls[i].length() == m_descs[i].logical_len);
    // 启用校验时用前移一位的槽号匹配发送端布局。
    if (m_with_data_crc) {
      check_segment_crc(segment_bls[i], epilogue->crc_values[i - 1]);
    }
  }
  // 校验通过后还要区分完成、中止和非法尾部状态。
  return check_epilogue_late_status(epilogue->late_status);
}

// 将已验证的内联前缀与可选的首段余部拼回原顺序。
void FrameAssembler::disasm_first_secure_rev1(bufferlist& preamble_bl,
                                              bufferlist& segment_bl) const {
  ceph_assert(preamble_bl.length() == FRAME_PREAMBLE_WITH_INLINE_SIZE);
  // 依据填充后长度判断是否还有独立传输的首段密文。
  uint32_t padded_len = get_segment_padded_len(0);
  // 超出内联区时，另读部分应包含独立标签。
  if (padded_len > FRAME_PREAMBLE_INLINE_SIZE) {
    ceph_assert(segment_bl.length() == padded_len + get_auth_tag_len() -
                                       FRAME_PREAMBLE_INLINE_SIZE);
    // 与发送端对应地重新开始一轮，只验证首段余部。
    m_crypto->rx->reset_rx_handler();
    m_crypto->rx->authenticated_decrypt_update_final(segment_bl);
    // prepend the inline buffer (already decrypted) to segment_bl
    bufferlist tmp;
    // 先暂存余部，腾出目标链放置内联前缀。
    segment_bl.swap(tmp);
    // 从固定前导之后切出已解密的内联区。
    preamble_bl.splice(sizeof(preamble_block_t), FRAME_PREAMBLE_INLINE_SIZE,
                       &segment_bl);
    // 把验证过的余部接回前缀之后。
    segment_bl.claim_append(std::move(tmp));
  } else {
    // 完全内联时没有额外输入，首段全部来自前导。
    ceph_assert(segment_bl.length() == 0);
    preamble_bl.splice(sizeof(preamble_block_t), FRAME_PREAMBLE_INLINE_SIZE,
                       &segment_bl);
  }
  // 按逻辑长度同时去掉块填充和未使用的内联空间。
  unpad_zero(segment_bl, m_descs[0].logical_len);
  ceph_assert(segment_bl.length() == m_descs[0].logical_len);
}

// 新版多段帧的最后一个认证单元从第二段开始。
bool FrameAssembler::disasm_remaining_secure_rev1(
    bufferlist segment_bls[], bufferlist& epilogue_bl) const {
  // 前导和首段已独立处理，此处开启余段共用的接收状态。
  m_crypto->rx->reset_rx_handler();
  // 跳过首段并核对各余段按块补齐后的长度。
  for (size_t i = 1; i < m_descs.size(); i++) {
    ceph_assert(segment_bls[i].length() == get_segment_padded_len(i));
    // 非空段就地解密并去填充，暂不交给解码器。
    if (segment_bls[i].length() > 0) {
      m_crypto->rx->authenticated_decrypt_update(segment_bls[i]);
      unpad_zero(segment_bls[i], m_descs[i].logical_len);
    }
  }

  ceph_assert(epilogue_bl.length() == sizeof(epilogue_secure_rev1_block_t) +
                                      get_auth_tag_len());
  // 以带标签的尾部结束本轮，认证失败会阻止读取完成状态。
  m_crypto->rx->authenticated_decrypt_update_final(epilogue_bl);
  auto epilogue = reinterpret_cast<const epilogue_secure_rev1_block_t*>(
      epilogue_bl.c_str());
  // 只有通过认证的尾部才能决定是否丢弃本帧。
  return check_epilogue_late_status(epilogue->late_status);
}

// 在全部缓冲到齐后执行拆帧，返回值供协议层区分完成与主动中止。
bool FrameAssembler::disassemble_segments(bufferlist& preamble_bl, 
  bufferlist segments_bls[], bufferlist& epilogue_bl) const {
  // 先处理可单独验证的新版首段，旧版在下一步统一处理。
  disassemble_first_segment(preamble_bl, segments_bls[0]);
  // 只有剩余部分验证成功且未中止时才继续。
  if (disassemble_remaining_segments(segments_bls, epilogue_bl)) {
    // 仅按本帧标志解压，连接已协商压缩也可能收到原始帧。
    if (is_compressed()) {
      disassemble_decompress(segments_bls);
    }
    // 此时可继续解码消息或控制字段，尚未执行上层分发。
    return true;
  }

  // 主动中止时由协议层释放限流额度并继续读帧。
  return false;
}

// 依据修订版决定首段能否独立恢复。
void FrameAssembler::disassemble_first_segment(bufferlist& preamble_bl,
                                               bufferlist& segment_bl) const {
  ceph_assert(!m_descs.empty());
  // 只有新版在此阶段处理首段。
  if (m_is_rev1) {
    // 安全模式重组内联字节，普通模式剥离首段校验字段。
    if (m_crypto->rx) {
      disasm_first_secure_rev1(preamble_bl, segment_bl);
    } else {
      disasm_first_crc_rev1(preamble_bl, segment_bl);
    }
  } else {
    // noop, everything is handled in disassemble_remaining_segments()
  }
}

// 按版本和保护方式完成余段验证，并解释尾部状态。
bool FrameAssembler::disassemble_remaining_segments(
    bufferlist segment_bls[], bufferlist& epilogue_bl) const {
  ceph_assert(!m_descs.empty());
  // 新版首段已经处理完毕，单段帧没有待验证的尾部。
  if (m_is_rev1) {
    if (m_descs.size() == 1) {
      // no epilogue if only one segment
      ceph_assert(epilogue_bl.length() == 0);
      return true;
    // 多段安全帧还需验证余段共享的标签。
    } else if (m_crypto->rx) {
      return disasm_remaining_secure_rev1(segment_bls, epilogue_bl);
    } else {
      // 普通多段帧核对余段校验数组和完成码。
      return disasm_remaining_crc_rev1(segment_bls, epilogue_bl);
    }
  // 旧版安全帧沿用前导开始的认证状态处理全部段。
  } else if (m_crypto->rx) {
    return disasm_all_secure_rev0(segment_bls, epilogue_bl);
  } 
  
  // 旧版普通帧连首段一起按尾部校验。
  return disasm_all_crc_rev0(segment_bls, epilogue_bl);
}

std::ostream& operator<<(std::ostream& os, const FrameAssembler& frame_asm) {
  if (!frame_asm.m_descs.empty()) {
    os << frame_asm.get_preamble_onwire_len();
    for (size_t i = 0; i < frame_asm.m_descs.size(); i++) {
      os << " + " << frame_asm.get_segment_onwire_len(i)
         << " (logical " << frame_asm.m_descs[i].logical_len
         << "/" << frame_asm.m_descs[i].align << ")";
    }
    os << " + " << frame_asm.get_epilogue_onwire_len() << " ";
  }
  os << "rev1=" << frame_asm.m_is_rev1
     << " rx=" << frame_asm.m_crypto->rx.get()
     << " tx=" << frame_asm.m_crypto->tx.get()
     << " comp rx=" << frame_asm.m_compression->rx.get()
     << " comp tx=" << frame_asm.m_compression->tx.get()
     << " compressed=" << frame_asm.is_compressed();
  return os;
}

// 暂存每段压缩结果，避免中途失败留下混合格式。
void FrameAssembler::asm_compress(bufferlist segment_bls[]) {
  std::array<bufferlist, MAX_NUM_SEGMENTS> compressed;

  // 用原始各段总字节数重置本帧阈值判断和长度统计。
  m_compression->tx->reset_handler(m_descs.size(), get_frame_logical_len());

  bool abort = false;
  // 按顺序尝试各段，首个无值结果阻止后续尝试。
  for (size_t i = 0; (i < m_descs.size()) && !abort; i++) {
      auto out = m_compression->tx->compress(segment_bls[i]);
      // 未达阈值或压缩器报错时放弃本次整帧替换。
      if (!out) {
        abort = true;
      } else {
        // 有值的空链也保留原下标，不能当作失败。
        compressed[i] = std::move(*out);
      }
  }

  // 只有全部成功才采用压缩结果，不再比较压缩前后大小。
  if (!abort) {
    // 在替换原链前结束本帧压缩统计。
    m_compression->tx->done();

    // 逐段换入暂存结果，同时更新即将写进前导的长度。
    for (size_t i = 0; i < m_descs.size(); i++) {
      segment_bls[i].swap(compressed[i]);
      m_descs[i].logical_len = segment_bls[i].length();
    }

    // 最后设置整帧标志，接收端据此对全部段解压。
    m_flags |= FRAME_EARLY_DATA_COMPRESSED;
  }
}

// 将通过完整性检查的压缩段逐个还原为消息解码所需的缓冲链。
void FrameAssembler::disassemble_decompress(bufferlist segment_bls[]) const {
  // 按描述表遍历，保留空段和非空段的相对位置。
  for (size_t i = 0; i < m_descs.size(); i++) {
    auto out = m_compression->rx->decompress(segment_bls[i]);
    // 任一段失败就抛出帧错误，先前已还原的段也不可交付。
    if (!out) {
      throw FrameError("Segment decompression failed");
    } else {
      // 直接移入解压结果，描述表仍记录前导中的压缩长度。
      segment_bls[i] = std::move(*out);
    }
  }
}

}  // namespace ceph::msgr::v2
