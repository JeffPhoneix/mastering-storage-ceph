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

#include "include/types.h"
#include "msg/msg_types.h"
#include "include/rados/librados.hpp"
#include "include/utime.h"

using std::list;
using std::string;
using namespace librados;

#include "cls/otp/cls_otp_ops.h"
#include "cls/otp/cls_otp_client.h"

#include "common/random_string.h" /* for gen_rand_alphanumeric */

namespace rados {
  namespace cls {
    namespace otp {

      // 将单设备创建包装成一次设置，提交时机由调用方决定。
      void OTP::create(librados::ObjectWriteOperation *rados_op,
                       const otp_info_t& config) {
        cls_otp_set_otp_op op;
        // 单项列表与批量设置采用同一请求格式。
        op.entries.push_back(config);
        bufferlist in;
        // 先序列化配置，供对象类按列表解码。
        encode(op, in);
        // 只追加类调用，已有标识会走服务端更新路径。
        rados_op->exec(method::set, in);
      }

      // 将一批配置加入调用方已有的对象写操作。
      void OTP::set(librados::ObjectWriteOperation *rados_op,
                       const list<otp_info_t>& entries) {
        cls_otp_set_otp_op op;
        // 按原顺序复制条目，未列出的设备不会由设置方法删除。
        op.entries = entries;
        bufferlist in;
        // 整批编码成一次类调用的输入。
        encode(op, in);
        // 调用方可在同一写操作中组合对象版本和修改时间更新。
        rados_op->exec(method::set, in);
      }

      // 为指定设备追加删除操作，保留对象内其他设备。
      void OTP::remove(librados::ObjectWriteOperation *rados_op,
                       const string& id) {
        cls_otp_remove_otp_op op;
        // 服务端接收标识列表，此接口每次只填一项。
        op.ids.push_back(id);
        bufferlist in;
        // 将待删标识编码为删除请求。
        encode(op, in);
        // 由外层统一提交，当前函数没有服务端执行结果。
        rados_op->exec(method::remove, in);
      }

      // 先同步提交一次校验，再读取该次尝试的业务结论。
      int OTP::check(CephContext *cct, librados::IoCtx& ioctx, const string& oid,
                     const string& id, const string& val, otp_check_t *result) {
        cls_otp_check_otp_op op;
        // 对象名定位设备集合，请求内的标识再选中具体设备。
        op.id = id;
        op.val = val;
#define TOKEN_LEN 16
        // 用上下文的随机源生成十六字符令牌，关联两次独立调用。
        op.token = gen_rand_alphanumeric(cct, TOKEN_LEN);
        
        bufferlist in;
        bufferlist out;
        // 编码完整请求并保留输入缓冲区供第二阶段复用。
        encode(op, in);
        librados::ObjectWriteOperation wop;
        // 校验需要记录失败尝试，因此加入写操作。
        wop.exec(method::check, in);
        // 等待写操作返回后才发起结果查询。
        int r = ioctx.operate(oid, &wop);
        // 写阶段出错直接传回，调用方不能使用结果输出。
        if (r < 0) {
          return r;
        }

        cls_otp_get_result_op op2;
        // 构造仅含令牌的请求，但下方实际调用仍使用首阶段输入。
        op2.token = op.token;
        bufferlist in2;
        bufferlist out2;
        // 此处生成的短请求缓冲区未传给服务端。
        encode(op2, in2);
        // 复用原输入以匹配服务端解码的完整校验结构，回复写入原输出缓冲区。
        r = ioctx.exec(oid, method::get_result, in, out);
        // 查询失败无法撤销前一阶段可能已记录的尝试。
        if (r < 0) {
          return r;
        }

        auto iter = out.cbegin();
        cls_otp_get_result_reply ret;
        try {
          // 从实际接收回复的缓冲区解出记录。
          decode(ret, iter);
        // 回复格式损坏返回坏消息错误，不向调用方交付半条记录。
        } catch (ceph::buffer::error& err) {
	  return -EBADMSG;
        }

        // 调用方仍须判断记录中的结论，未知和失败都能正常返回。
        *result = ret.result;

        return 0;
      }

      // 将配置查询追加到可选的读操作，并同步执行整个操作。
      int OTP::get(librados::ObjectReadOperation *rop,
                   librados::IoCtx& ioctx, const string& oid,
                   const list<string> *ids, bool get_all, list<otp_info_t> *result) {
        librados::ObjectReadOperation _rop;
        // 未提供读操作时使用局部对象，否则保留调用方预置的子操作。
        if (!rop) {
          rop = &_rop;
        }
        cls_otp_get_otp_op op;
        // 空指针表示不提供标识列表，全量读取另由标志决定。
        if (ids) {
          op.ids = *ids;
        }
        // 全量标志为真时服务端会用目录替换指定列表。
        op.get_all = get_all;
        bufferlist in;
        bufferlist out;
        int op_ret;
        // 将选择方式和标识列表一并编码。
        encode(op, in);
        // 为此子操作单独接收输出和返回码。
        rop->exec(method::get, in, &out, &op_ret);
        // 一次提交所有子操作，包括调用方预先加入的版本读取等操作。
        int r = ioctx.operate(oid, rop, nullptr);
        // 整体操作失败时不读取子操作输出。
        if (r < 0) {
          return r;
        }
        // 整体成功后仍检查配置查询自身的返回码。
        if (op_ret < 0) {
          return op_ret;
        }

        cls_otp_get_otp_reply ret;
        auto iter = out.cbegin();
        try {
          // 解出服务端实际找到的配置，允许结果为空。
          decode(ret, iter);
        // 回复损坏时保留调用方原有列表并返回解码错误。
        } catch (ceph::buffer::error& err) {
	  return -EBADMSG;
        }

        // 完整解码后以命中列表替换输出。
        *result = ret.found_entries;;

        return 0;
      }

      // 将单设备读取转换为指定列表查询，并区分设备不存在的情形。
      int OTP::get(librados::ObjectReadOperation *op,
                   librados::IoCtx& ioctx, const string& oid,
                    const string& id, otp_info_t *result) {
        list<string> ids{ id };
        list<otp_info_t> ret;

        // 关闭全量标志，限制结果只包含请求的设备。
        int r = get(op, ioctx, oid, &ids, false, &ret);
        // 保留底层读取或回复解码的错误码。
        if (r < 0) {
          return r;
        }
        // 批量读取允许空结果，单项接口将其转换为未找到。
        if (ret.empty()) {
          return -ENOENT;
        }
        // 仅在确认命中后写入调用方提供的配置。
        *result = ret.front();

        return 0;
      }

      // 读取当前对象目录中登记的所有设备。
      int OTP::get_all(librados::ObjectReadOperation *op, librados::IoCtx& ioctx, const string& oid,
                       list<otp_info_t> *result) {
        // 不传候选列表，显式启用全量模式。
        return get(op, ioctx, oid, nullptr, true, result);
      }

      // 同步读取执行该对象请求的服务端时钟。
      int OTP::get_current_time(librados::IoCtx& ioctx, const string& oid,
                                ceph::real_time *result) {
        cls_otp_get_current_time_op op;
        bufferlist in;
        bufferlist out;
        int op_ret;
        // 无业务参数的取时操作仍需发送带版本的请求。
        encode(op, in);
        ObjectReadOperation rop;
        // 单独接收取时方法的回复和状态。
        rop.exec(method::get_current_time, in, &out, &op_ret);
        // 通过目标对象路由此次读操作。
        int r = ioctx.operate(oid, &rop, nullptr);
        // 整体读取失败时立即返回。
        if (r < 0) {
          return r;
        }
        // 方法自身失败时没有可解码的时钟值。
        if (op_ret < 0) {
          return op_ret;
        }

        cls_otp_get_current_time_reply ret;
        auto iter = out.cbegin();
        try {
          // 从回复结构恢复服务端采样时刻。
          decode(ret, iter);
        // 回复格式无效时返回坏消息错误，不能改用本机时间。
        } catch (ceph::buffer::error& err) {
	  return -EBADMSG;
        }

        // 仅在成功解码后更新调用方的时间输出。
        *result = ret.time;

        return 0;
      }
    } // namespace otp
  } // namespace cls
} // namespace rados
