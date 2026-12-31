// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_OTP_CLIENT_H
#define CEPH_CLS_OTP_CLIENT_H

#include "include/rados/librados_fwd.hpp"
#include "cls/otp/cls_otp_types.h"

namespace rados {
  namespace cls {
    namespace otp {

      // 提供设备配置操作和分两阶段执行的口令校验。
      class OTP {
      public:
        // 追加单项设置，调用方负责提交，已有标识也可更新。
        static void create(librados::ObjectWriteOperation *op, const otp_info_t& config);
        // 追加一批设备配置，保留未指定的设备。
        static void set(librados::ObjectWriteOperation *op, const std::list<otp_info_t>& entries);
        // 追加按标识删除的请求，未登记的标识由服务端跳过。
        static void remove(librados::ObjectWriteOperation *op, const std::string& id);
        // 同步读取一项配置，可传空操作指针，未命中返回不存在。
        static int get(librados::ObjectReadOperation *op,
                       librados::IoCtx& ioctx, const std::string& oid,
                       const std::string& id, otp_info_t *result);
        // 同步提交给定读操作并返回目录中所有配置，允许空列表。
        static int get_all(librados::ObjectReadOperation *op,
                           librados::IoCtx& ioctx, const std::string& oid,
                           std::list<otp_info_t> *result);
// these overloads which call io_ctx.operate() or io_ctx.exec() should not be called in the rgw.
// rgw_rados_operate() should be called after the overloads w/o calls to io_ctx.operate()/exec()
// 下方 get 重载允许传空标识列表指针，只有全量标志为真才枚举目录。
// check 返回零后仍须检查结果字段，只有明确成功才通过认证。
// get_current_time 同步读取目标对象所在服务端的采样时刻。
#ifndef CLS_CLIENT_HIDE_IOCTX
        static int get(librados::ObjectReadOperation *op,
                       librados::IoCtx& ioctx, const std::string& oid,
                       const std::list<std::string> *ids, bool get_all, std::list<otp_info_t> *result);
        static int check(CephContext *cct, librados::IoCtx& ioctx, const std::string& oid,
                         const std::string& id, const std::string& val, otp_check_t *result);
        static int get_current_time(librados::IoCtx& ioctx, const std::string& oid,
                                    ceph::real_time *result);
#endif
      };

      // 用设备标识和文本种子组装时间口令配置。
      class TOTPConfig {
        // 持有独立配置副本，未设置的字段沿用类型默认值。
        otp_info_t config;
        public:
          // 指定时间口令类型，文本种子的实际解析留给服务端。
          TOTPConfig(const std::string& id, const std::string& seed) {
            config.type = OTP_TOTP;
            config.id = id;
            config.seed = seed;
          }
          // 以秒设置步长，直接写入无符号字段，不在此校验范围。
          void set_step_size(int step_size) {
            config.step_size = step_size;
          }
          // 设置允许搜索的相邻步数，与尝试次数上限分开。
          void set_window(int window) {
            config.window = window;
          }
          // 复制当前配置到调用方提供的输出对象。
          void get_config(otp_info_t *conf) {
            *conf = config;
          }
      };
    } // namespace otp
  }  // namespace cls
} // namespace rados

#endif
