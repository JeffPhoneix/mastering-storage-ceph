// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2015 CERN
 *
 * Author: Joaquim Rocha <joaquim.rocha@cern.ch>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 *
 */

/** \file
 *
 * This is an OSD class that implements methods for object numeric options on
 * its omap values.
 *
 */

#include "objclass/objclass.h"
#include <errno.h>
#include <iomanip>
#include <string>
#include <sstream>
#include <cstdio>
#include <include/compat.h>

#include "cls_numops_ops.h"

// 默认浮点格式按十位有效数字写回，下一次运算会重新解析这段文本。
#define DECIMAL_PRECISION 10

using ceph::bufferlist;
using std::string;
using ceph::decode;
using ceph::encode;

// 导出对象类的版本和名称，方法名另由初始化入口注册。
CLS_VER(1,0)
CLS_NAME(numops)

// 在当前对象的 OMAP 中累加指定键，只返回状态，out 不携带新值。
static int add(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  // 对象由调用上下文确定，输入只需指定键和带符号的增量。
  string key, diff_str;

  auto iter = in->cbegin();
  try {
    // 按客户端的编码顺序读取两个带长度的字符串。
    decode(key, iter);
    // 减法调用在这里读到的也是增量，客户端已对减数取负。
    decode(diff_str, iter);
  } catch (const ceph::buffer::error &err) {
    // 任一字段解码失败都在访问 OMAP 前拒绝请求。
    CLS_LOG(20, "add: invalid decode of input");
    return -EINVAL;
  }

  char *end_ptr = 0;
  // 记录数值转换停止的位置，以便检查增量末尾的字符。
  double difference = strtod(diff_str.c_str(), &end_ptr);

  // 只检查停止处是否为零字符，空串也会通过并给出零增量。
  if (end_ptr && *end_ptr != '\0') {
    CLS_ERR("add: invalid input value: %s", diff_str.c_str());
    return -EINVAL;
  }

  bufferlist bl;
  // 通过本次类调用的上下文读取单键，缺键时接口返回 -ENOENT 并留下空缓冲区。
  int ret = cls_cxx_map_get_val(hctx, key, &bl);

  double value;

  // 空缓冲区优先于负返回码判断，连未填充 bl 的其他读错误也会按零处理。
  if (ret == -ENODATA || bl.length() == 0) {
    // 缺键或空值的首次累加从零开始。
    value = 0;
  } else if (ret < 0) {
    // 走到这里时已有非空数据，-ENOENT 只免去日志，仍会返回给调用方。
    if (ret != -ENOENT) {
      CLS_ERR("add: error reading omap key %s: %d", key.c_str(), ret);
    }
    // 透传剩余读错误，跳过本次写回。
    return ret;
  } else {
    // OMAP 保存裸文本，按实际字节数构造字符串供 strtod 读取。
    std::string stored_value(bl.c_str(), bl.length());
    end_ptr = 0;
    value = strtod(stored_value.c_str(), &end_ptr);

    // 旧值含未解析的尾随字符时用 -EBADMSG 区别于请求参数错误，并保留原值。
    if (end_ptr && *end_ptr != '\0') {
      CLS_ERR("add: invalid stored value: %s", stored_value.c_str());
      return -EBADMSG;
    }
  }

  // 在服务端将增量应用到刚读出的值，客户端无需另发读请求。
  value += difference;

  std::stringstream stream;
  // 按写回精度格式化求和结果，可能舍入低位。
  stream << std::setprecision(DECIMAL_PRECISION) << value;

  bufferlist new_value;
  // 直接追加数字文本，不带请求中字符串的长度前缀。
  new_value.append(stream.str());

  // 把同一键的更新加入当前操作的事务，返回子操作状态，提交由外层 OSD 负责。
  return cls_cxx_map_set_val(hctx, key, &new_value);
}

// 在对象端把 OMAP 旧值乘以请求中的因子，结果写回原键，out 留空。
static int mul(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  // 此处沿用增量的变量名，第二个字段实际存放乘数文本。
  string key, diff_str;

  auto iter = in->cbegin();
  try {
    // 先定位当前对象内的键，再从同一迭代器读取乘数。
    decode(key, iter);
    // 除法请求在客户端已换算为乘倒数。
    decode(diff_str, iter);
  } catch (const ceph::buffer::error &err) {
    // 字符串编码不完整时返回参数错误，不读取旧值。
    CLS_LOG(20, "mul: invalid decode of input");
    return -EINVAL;
  }

  char *end_ptr = 0;
  // 将客户端格式化过的乘数还原为浮点数。
  double difference = strtod(diff_str.c_str(), &end_ptr);

  // 尾随非零字符触发 -EINVAL，未检查是否成功消费字符或乘数是否有限。
  if (end_ptr && *end_ptr != '\0') {
    CLS_ERR("mul: invalid input value: %s", diff_str.c_str());
    return -EINVAL;
  }

  bufferlist bl;
  // 用调用上下文查询被乘数，单键查询没有命中时 bl 仍为空。
  int ret = cls_cxx_map_get_val(hctx, key, &bl);

  double value;

  // -ENODATA 或空结果都先进入此分支，读失败留下空缓冲区也不例外。
  if (ret == -ENODATA || bl.length() == 0) {
    // 缺键时以零作被乘数，乘以有限数后仍会写回零。
    value = 0;
  } else if (ret < 0) {
    // 仅非空结果伴随的其余负码会到这里，-ENOENT 不记错误日志。
    if (ret != -ENOENT) {
      CLS_ERR("mul: error reading omap key %s: %d", key.c_str(), ret);
    }
    // 读错误原样返回，不使用缓冲区中的数据做乘法。
    return ret;
  } else {
    // 旧值是按字节存放的数字文本，无需再解码字符串长度。
    std::string stored_value(bl.c_str(), bl.length());
    end_ptr = 0;
    value = strtod(stored_value.c_str(), &end_ptr);

    // 旧值解析停在非零字符时报告数据错误，避免用部分解析的乘积覆盖它。
    if (end_ptr && *end_ptr != '\0') {
      CLS_ERR("mul: invalid stored value: %s", stored_value.c_str());
      return -EBADMSG;
    }
  }

  // 直接使用收到的因子，除法也在此执行一次浮点乘法。
  value *= difference;

  std::stringstream stream;
  // 乘积按与加法相同的有效位数写回，供后续两种操作读取。
  stream << std::setprecision(DECIMAL_PRECISION) << value;

  bufferlist new_value;
  // 只把格式化后的文本作为 OMAP 值。
  new_value.append(stream.str());

  // 在原操作上下文中登记单键写入，向调用框架透传写入状态。
  return cls_cxx_map_set_val(hctx, key, &new_value);
}

// 加载 numops 时把客户端可调用的两个方法绑定到本文件的实现。
CLS_INIT(numops)
{
  CLS_LOG(0, "loading cls_numops");

  // 类句柄确定两个方法所属的注册表。
  cls_handle_t h_class;
  // 两个输出句柄分别接收加法和乘法的注册结果。
  cls_method_handle_t h_add;
  cls_method_handle_t h_mul;

  using namespace rados::cls::numops;
  // 使用与客户端 exec 共享的类名取得类句柄。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述中提取名称和读写标志。
  ClassRegistrar<ClassId> cls(h_class);

  // 加减请求都由 add 回调读取旧值并写回和。
  cls.register_cxx_method(method::add, add, &h_add);
  // 乘除请求共用 mul 回调，服务端无需再注册 div。
  cls.register_cxx_method(method::mul, mul, &h_mul);
}
