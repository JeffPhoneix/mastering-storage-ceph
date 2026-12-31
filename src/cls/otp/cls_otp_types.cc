// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "objclass/objclass.h"
#include "common/Formatter.h"
#include "common/Clock.h"
#include "common/ceph_json.h"

#include "include/utime.h"

#include "cls/otp/cls_otp_types.h"

using std::string;

using ceph::Formatter;

using namespace rados::cls::otp;

// 为 RGW 的设备元数据导出配置，保留种子文本而省略二进制副本。
void otp_info_t::dump(Formatter *f) const
{
  // 算法使用数字编号，设备标识和种子则保留原字符串。
  encode_json("type", (int)type, f);
  encode_json("id", id, f);
  encode_json("seed", seed, f);
  string st;
  // 种子类型使用导入逻辑可识别的小写名称。
  switch (seed_type) {
    // 十六进制种子保持原文本，只标记其格式。
    case rados::cls::otp::OTP_SEED_HEX:
      st = "hex";
      break;
    // 为 Base32 文本写入对应的格式名。
    case rados::cls::otp::OTP_SEED_BASE32:
      st = "base32";
      break;
    // 未识别的枚举统一导出为未知类型。
    default:
      st = "unknown";
  }
  // 将格式名与种子文本配对，供接收端重新解析。
  encode_json("seed_type", st, f);
  // 原样输出秒偏移、每步秒数和允许搜索的步数。
  encode_json("time_ofs", time_ofs, f);
  encode_json("step_size", step_size, f);
  encode_json("window", window, f);
}

// 从设备元数据恢复文本配置，不在此处解析或验证种子。
void otp_info_t::decode_json(JSONObj *obj)
{
  int t{-1};
  // 读取数字类型后直接转成枚举，不检查算法是否受支持。
  JSONDecoder::decode_json("type", t, obj);
  type = (OTPType)t;
  // 标识用于定位设备，种子文本留待设置时转换。
  JSONDecoder::decode_json("id", id, obj);
  JSONDecoder::decode_json("seed", seed, obj);
  string st;
  // 按字符串读取种子格式，后续比较区分大小写。
  JSONDecoder::decode_json("seed_type", st, obj);
  // 识别与导出端一致的十六进制名称。
  if (st == "hex") {
    seed_type = OTP_SEED_HEX;
  // 只有匹配该名称才会选择 Base32 解码。
  } else if (st == "base32") {
    seed_type = OTP_SEED_BASE32;
  // 其他名称标为未知，服务端解析时会按十六进制尝试。
  } else {
    seed_type = OTP_SEED_UNKNOWN;
  }
  // 这些整数按可选字段读取，缺失时解码器会将其置零。
  JSONDecoder::decode_json("time_ofs", time_ofs, obj);
  // 零步长可以保留到实例中，实际校验时再采用库默认值。
  JSONDecoder::decode_json("step_size", step_size, obj);
  // 窗口按步数读取，不随步长换算为秒。
  JSONDecoder::decode_json("window", window, obj);
}
