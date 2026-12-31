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

#include "cls/numops/cls_numops_client.h"
#include "include/encoding.h"
#include "include/rados/librados.hpp"

#include <errno.h>
#include <sstream>

using namespace rados::cls::numops;

namespace rados {
  namespace cls {
    namespace numops {

      // 把键和增量封装成一次对象类写操作，由 OSD 完成读改写。
      int add(librados::IoCtx *ioctx,
              const std::string& oid,
              const std::string& key,
              double value_to_add)
      {
        bufferlist in;
        // 首个字段是对象内的 OMAP 键，目标对象另由 operate 指定。
        encode(key, in);

        std::stringstream stream;
        // 默认流精度为六位有效数字，增量在发送前就可能被舍入。
        stream << value_to_add;

        // 以带长度的字符串编码增量，供服务端解码后调用 strtod。
        encode(stream.str(), in);

        librados::ObjectWriteOperation op;
        // exec 只把 numops.add 调用加入操作列表，不请求数值回包。
        op.exec(method::add, in);

        // 通过调用方的池和命名空间提交到 oid，同步返回整次写操作的状态。
        return ioctx->operate(oid, &op);
      }

      // 减法复用加法的编码和错误返回约定。
      int sub(librados::IoCtx *ioctx,
              const std::string& oid,
              const std::string& key,
              double value_to_subtract)
      {
        // 先取相反数再格式化，服务端只收到一次带符号的累加请求。
        return add(ioctx, oid, key, -value_to_subtract);
      }

      // 将乘数交给对象端应用，客户端无需取得当前键值。
      int mul(librados::IoCtx *ioctx,
              const std::string& oid,
              const std::string& key,
              double value_to_multiply)
      {
        // 仅 in 传给 exec，局部变量 out 没有接收乘积。
        bufferlist in, out;
        // 与服务端 mul 的解码顺序一致，键排在乘数之前。
        encode(key, in);

        std::stringstream stream;
        // 乘数或预先求出的倒数按流的默认精度转为文本。
        stream << value_to_multiply;

        // 将文本作为第二个字符串字段追加到同一输入缓冲区。
        encode(stream.str(), in);

        librados::ObjectWriteOperation op;
        // 方法描述提供类名和方法名，写操作允许调用读写型方法。
        op.exec(method::mul, in);

        // 在指定对象上提交调用，等待完成后将状态传回乘法或除法调用方。
        return ioctx->operate(oid, &op);
      }

      // 除法在本地求倒数，远端只执行乘法。
      int div(librados::IoCtx *ioctx,
              const std::string& oid,
              const std::string& key,
              double value_to_divide)
      {
        // 正零和负零均在提交前被拒绝，目标对象不会被访问。
        if (value_to_divide == 0)
          return -EINVAL;

        // 倒数还会经过乘数的文本格式化，结果可能与直接做除法不同。
        return mul(ioctx, oid, key, 1 / value_to_divide);
      }

    } // namespace numops
  } // namespace cls
} // namespace rados
