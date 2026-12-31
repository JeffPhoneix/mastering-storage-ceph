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

// 四个接口借用可写的 ioctx，在对象 oid 的 OMAP 中更新 key，同步返回操作状态。
// add 把增量加到旧值上，缺键或空值按零起算。
// sub 以减数的相反数调用 add，减去负数会增加键值。
// mul 把乘积写回原键，缺键时用零作被乘数。
// div 用除数的倒数调用 mul，除数为零时在本地返回 -EINVAL。
#ifndef CEPH_LIBRBD_CLS_NUMOPS_CLIENT_H
#define CEPH_LIBRBD_CLS_NUMOPS_CLIENT_H

#include "include/rados/librados_fwd.hpp"
#include "cls_numops_ops.h"
#include <string>

namespace rados {
  namespace cls {
    namespace numops {

      extern int add(librados::IoCtx *ioctx,
                     const std::string& oid,
                     const std::string& key,
                     double value_to_add);

      extern int sub(librados::IoCtx *ioctx,
                     const std::string& oid,
                     const std::string& key,
                     double value_to_subtract);

      extern int mul(librados::IoCtx *ioctx,
                     const std::string& oid,
                     const std::string& key,
                     double value_to_multiply);

      extern int div(librados::IoCtx *ioctx,
                     const std::string& oid,
                     const std::string& key,
                     double value_to_divide);

    } // namespace numops
  } // namespace cls
} // namespace rados

#endif // CEPH_LIBRBD_CLS_NUMOPS_CLIENT_H

