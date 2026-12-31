// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2009 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "CephxSessionHandler.h"
#include "CephxProtocol.h"

#include <errno.h>

#include "common/config.h"
#include "include/Context.h"
#include "include/ceph_features.h"
#include "msg/Message.h"

#define dout_subsys ceph_subsys_auth

namespace {
// 收发时从 Crimson 的本地配置或传统进程的上下文读取当前签名开关。
#ifdef WITH_CRIMSON
  crimson::common::ConfigProxy& conf(CephContext*) {
    return crimson::common::local_conf();
  }
#else
  ConfigProxy& conf(CephContext* cct) {
    return cct->_conf;
  }
#endif
}

// 从消息头尾已有的字段计算会话签名，整个过程无需重新遍历消息正文。
int CephxSessionHandler::_calc_signature(Message *m, uint64_t *psig)
{
  // 消息头提供头部校验值、各段长度和发送序号。
  const ceph_msg_header& header = m->get_header();
  // 只取消息尾中的分段校验值，避免把待比较的签名本身计入输入。
  const ceph_msg_footer& footer = m->get_footer();

  // 双方未协商 CEPHX_V2 时沿用旧版封装，确保两端计算所用的字节序列一致。
  if (!HAVE_FEATURE(features, CEPHX_V2)) {
    // legacy pre-mimic behavior for compatibility

    // optimized signature calculation
    // - avoid temporary allocated buffers from encode_encrypt[_enc_bl]
    // - skip the leading 4 byte wrapper from encode_encrypt
    // 紧凑排列旧版封装和四个小端校验值，避免编译器在字段间插入填充。
    struct {
      // 版本字节固定为 1，标识旧版加密封装。
      __u8 v;
      // 固定魔数占据旧版封装中版本号之后的八个字节。
      ceph_le64 magic;
      // 长度只计后面四个校验值，共 16 字节。
      ceph_le32 len;
      // 先放消息头校验值，再按前段、中段和数据段的顺序放入消息尾中的校验值。
      ceph_le32 header_crc;
      ceph_le32 front_crc;
      ceph_le32 middle_crc;
      ceph_le32 data_crc;
    } __attribute__ ((packed)) sigblock = {
      1, ceph_le64(AUTH_ENC_MAGIC), ceph_le32(4 * 4),
      ceph_le32(header.crc), ceph_le32(footer.front_crc),
      ceph_le32(footer.middle_crc), ceph_le32(footer.data_crc)
    };

    // 在栈上为加密输出预留额外的分组填充空间。
    char exp_buf[CryptoKey::get_max_outbuf_size(sizeof(sigblock))];

    try {
      // 输入视图覆盖整个旧版封装，包含版本、魔数和长度。
      const CryptoKey::in_slice_t in {
	sizeof(sigblock),
	reinterpret_cast<const unsigned char*>(&sigblock)
      };
      // 输出视图给出缓冲区容量，供密钥处理器直接写入密文。
      const CryptoKey::out_slice_t out {
	sizeof(exp_buf),
	reinterpret_cast<unsigned char*>(&exp_buf)
      };
      // 使用当前会话密钥同步加密，两个视图指向的栈内存此时仍有效。
      key.encrypt(cct, in, out);
    } catch (std::exception& e) {
      lderr(cct) << __func__ << " failed to encrypt signature block" << dendl;
      // 加密异常时不写出签名，由收发入口向协议层返回失败。
      return -1;
    }

    // 旧格式只取密文开头的八个字节，按小端解释为签名值。
    *psig = *reinterpret_cast<ceph_le64*>(exp_buf);
  } else {
    // newer mimic+ signatures
    // 新格式固定为八个小端 32 位字，每段校验值后紧跟该段的字节数。
    struct {
      // 首字沿用消息头校验值。
      ceph_le32 header_crc;
      // 前段承载消息编码后的主要内容。
      ceph_le32 front_crc;
      ceph_le32 front_len;
      // 即使中段为空也保留这两个字的位置。
      ceph_le32 middle_crc;
      ceph_le32 middle_len;
      // 数据段长度取自消息头，与消息尾的数据校验值配对。
      ceph_le32 data_crc;
      ceph_le32 data_len;
      // 末字只保存消息序号的低 32 位。
      ceph_le32 seq_lower_word;
    } __attribute__ ((packed)) sigblock = {
      ceph_le32(header.crc),
      ceph_le32(footer.front_crc),
      ceph_le32(header.front_len),
      ceph_le32(footer.middle_crc),
      ceph_le32(header.middle_len),
      ceph_le32(footer.data_crc),
      ceph_le32(header.data_len),
      ceph_le32(header.seq)
    };

    // 新格式仍按会话密钥类型分流，类型编号不超过 AES 时使用加密结果。
    if (key.get_type() <= CEPH_CRYPTO_AES) {
      // 输出容量包含可能的填充字节，后续只使用前 32 字节。
      char exp_buf[CryptoKey::get_max_outbuf_size(sizeof(sigblock))];

      try {
        // 直接引用紧凑排列的签名块，省去旧版封装。
        const CryptoKey::in_slice_t in {
          sizeof(sigblock),
            reinterpret_cast<const unsigned char*>(&sigblock)
        };
        // 将整块输出空间交给加密实现，避免按最终签名的八字节长度限制密文。
        const CryptoKey::out_slice_t out {
          sizeof(exp_buf),
            reinterpret_cast<unsigned char*>(&exp_buf)
        };
        // 用会话密钥加密这 32 字节，供两端按相同规则折叠。
        key.encrypt(cct, in, out);
      } catch (std::exception& e) {
        lderr(cct) << __func__ << " failed to encrypt signature block" << dendl;
        // 加密未完成时不能继续读取输出缓冲区。
        return -1;
      }

      // 用四个对齐的 64 位字接收密文前缀，编译期检查缓冲区容量。
      uint64_t blocks[4];
      static_assert(sizeof(blocks) <= sizeof(exp_buf), "AES encryption output buffer is smaller than block evaluation array");
      std::memcpy(blocks, exp_buf, sizeof(blocks));
      // 将四个字异或成消息尾可容纳的 64 位签名，再从小端转为本机字节序。
      *psig = boost::endian::little_to_native(blocks[0] ^ blocks[1] ^ blocks[2] ^ blocks[3]);
    } else {
      // 类型编号高于 AES 时保存完整的 HMAC-SHA256 摘要。
      sha256_digest_t exp_buf;

      try {
        // 摘要路径与加密路径共用相同的新格式输入布局。
        const CryptoKey::in_slice_t in {
          sizeof(sigblock),
            reinterpret_cast<const unsigned char*>(&sigblock)
        };
        // 由会话密钥处理器计算带密钥的消息认证码。
        exp_buf = key.hmac_sha256(cct, in);
      } catch (std::exception& e) {
        lderr(cct) << __func__ << " failed to encrypt signature block" << dendl;
        // 摘要计算抛出异常时直接失败，调用方不会使用未写出的签名。
        return -1;
      }

      // 编译期要求四个字恰好覆盖整份摘要，确保复制时没有截断。
      uint64_t blocks[4];
      static_assert(sizeof(blocks) == sizeof(sha256_digest_t), "HMAC digest size does not match blocks evaluation array size");
      std::memcpy(blocks, &exp_buf, sizeof(blocks));
      // 折叠全部摘要字并统一字节序，使消息尾仍使用同一个 64 位字段。
      *psig = boost::endian::little_to_native(blocks[0] ^ blocks[1] ^ blocks[2] ^ blocks[3]);
    }
  }

  ldout(cct, 10) << __func__ << " seq " << m->get_seq()
		 << " front_crc_ = " << footer.front_crc
		 << " middle_crc = " << footer.middle_crc
		 << " data_crc = " << footer.data_crc
		 << " sig = " << *psig
		 << dendl;
  return 0;
}

// 在 ProtocolV1 组包前更新消息尾，是否在线上传送签名由协议层选择的尾部格式决定。
int CephxSessionHandler::sign_message(Message *m)
{
  // If runtime signing option is off, just return success without signing.
  // 每条消息都读取运行时开关，关闭时不改写已有签名或标志。
  if (!conf(cct)->cephx_sign_messages) {
    return 0;
  }

  uint64_t sig;
  // 先在局部变量中计算，避免失败时只更新消息尾的一部分。
  int r = _calc_signature(m, &sig);
  // ProtocolV1 收到负值会记录失败，随后仍继续组包。
  if (r < 0)
    return r;

  ceph_msg_footer& f = m->get_footer();
  // 先写入计算结果，再保留其他尾部标志并置上已签名位。
  f.sig = sig;
  f.flags = (unsigned)f.flags | CEPH_MSG_FOOTER_SIGNED;
  ldout(cct, 20) << "Putting signature in client message(seq # " << m->get_seq()
		 << "): sig = " << sig << dendl;
  return 0;
}

// 在消息解码后、接收序号检查前决定是否允许协议层继续处理。
int CephxSessionHandler::check_message_signature(Message *m)
{
  // If runtime signing option is off, just return success without checking signature.
  // 本地关闭签名时，即使连接支持消息认证也跳过比较。
  if (!conf(cct)->cephx_sign_messages) {
    return 0;
  }
  // 未协商 MSG_AUTH 时对端发送的旧版消息尾没有签名字段。
  if ((features & CEPH_FEATURE_MSG_AUTH) == 0) {
    // it's fine, we didn't negotiate this feature.
    return 0;
  }

  uint64_t sig;
  // 用本端会话密钥和收到的头尾字段重算期望值，保留对端签名供比较。
  int r = _calc_signature(m, &sig);
  // 本地计算失败也会中止接收，不能继续比较未初始化的结果。
  if (r < 0)
    return r;

  // 只有签名值不一致才进入失败分支，已签名位仅用于补充日志。
  if (sig != m->get_footer().sig) {
    // Should have been signed, but signature check failed.  PLR
    if (!(m->get_footer().flags & CEPH_MSG_FOOTER_SIGNED)) {
      ldout(cct, 0) << "SIGN: MSG seq " << m->get_seq() << " Sender did not set CEPH_MSG_FOOTER_SIGNED." << dendl;
    }
    ldout(cct, 0) << "SIGN: MSG seq " << m->get_seq() << " Message signature does not match contents." << dendl;
    ldout(cct, 0) << "SIGN: MSG seq " << m->get_seq() << " Signature on message:" << dendl;
    ldout(cct, 0) << "SIGN: MSG seq " << m->get_seq() << "          sig: " << m->get_footer().sig << dendl;
    ldout(cct, 0) << "SIGN: MSG seq " << m->get_seq() << " Locally calculated signature:" << dendl;
    ldout(cct, 0) << "SIGN: MSG seq " << m->get_seq() << "    sig_check: " << sig << dendl;
    ldout(cct, 30) << "key: " << key << dendl;
    ldout(cct, 30) << "protocol: " << protocol << dendl;
    ldout(cct, 30) << "features: " << features << dendl;
    ldout(cct, 30) << "message: " << *m << dendl;

    // For the moment, printing an error message to the log and
    // returning failure is sufficient.  In the long term, we should
    // probably have code parsing the log looking for this kind of
    // security failure, particularly when there are large numbers of
    // them, since the latter is a potential sign of an attack.  PLR

    ldout(cct, 0) << "Signature failed." << dendl;
    // ProtocolV1 将非零结果交给连接故障处理，当前消息不会进入分发队列。
    return (SESSION_SIGNATURE_FAILURE);
  }

  // 走到这里表示签名值相符，消息序号仍由协议层另行检查。
  return 0;
}
