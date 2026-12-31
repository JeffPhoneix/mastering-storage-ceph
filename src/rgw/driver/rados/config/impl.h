// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "include/rados/librados.hpp"
#include "common/dout.h"
#include "rgw_basic_types.h"
#include "rgw_tools.h"
#include "rgw_sal_config.h"

namespace rgw::rados {

// write options that control object creation
// 指定本次写入对目标配置对象是否已存在的要求。
enum class Create {
  // 用于抢占新名称等场景，已有同名记录时拒绝覆盖。
  MustNotExist, // fail with EEXIST if the object already exists
  // 初始化或替换配置时允许目标处于任一状态。
  MayExist, // create if the object didn't exist, overwrite if it did
  // 持有写入器再更新时，目标已删除就让本次更新失败。
  MustExist, // fail with ENOENT if the object doesn't exist
};

// 为多站点配置提供单对象操作，关联对象的写入顺序由各配置类型安排。
struct ConfigImpl {
  // 配置存储独用此客户端，工厂连接成功后才交给各配置操作复用。
  librados::Rados rados;

  // 保存域详情、名称映射、默认域标识和监听用的控制对象。
  const rgw_pool realm_pool;
  // 保存周期各版本、最新版本指针及按域区分的周期配置。
  const rgw_pool period_pool;
  // 默认区域组标识按域区分，与区域组详情及名称映射共用此池。
  const rgw_pool zonegroup_pool;
  // 区域参数、名称和各域的默认区域标识均在此池查找。
  const rgw_pool zone_pool;

  // 从配置快照选定根池，后续调用直接使用这些只读成员。
  ConfigImpl(const ceph::common::ConfigProxy& conf);

  // 读取指定池中一个对象的全部字节，传空跟踪器可省去版本读取。
  int read(const DoutPrefixProvider* dpp, optional_yield y,
           const rgw_pool& pool, const std::string& oid,
           bufferlist& bl, RGWObjVersionTracker* objv);

  // 将配置对象解码到调用方提供的类型，只有返回成功才能使用结果。
  template <typename T>
  int read(const DoutPrefixProvider* dpp, optional_yield y,
           const rgw_pool& pool, const std::string& oid,
           T& data, RGWObjVersionTracker* objv)
  {
    bufferlist bl;
    // 先按原始字节读取，版本跟踪也在这次存储操作内完成。
    int r = read(dpp, y, pool, oid, bl, objv);
    // 对象缺失等读取错误须原样返回，供上层区分首次创建与读取失败。
    if (r < 0) {
      return r;
    }
    try {
      // 从缓冲区起点按配置类型的编码格式解析。
      auto p = bl.cbegin();
      // 直接写入输出对象，解码中途失败时不会回滚已填字段。
      decode(data, p);
    } catch (const buffer::error& err) {
      // 记录无法解码的池和对象名，便于定位损坏的配置记录。
      ldpp_dout(dpp, 0) << "ERROR: failed to decode obj from "
          << pool << ":" << oid << dendl;
      // 即使底层读取成功，内容无法解析也按输入输出错误报告。
      return -EIO;
    }
    // 读取和解码都成功后才交付配置。
    return 0;
  }

  // 按创建条件整对象写入现成字节，可选的版本校验与写入一起生效。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const rgw_pool& pool, const std::string& oid, Create create,
            const bufferlist& bl, RGWObjVersionTracker* objv);

  // 将结构化配置编码后复用原始字节写入路径。
  template <typename T>
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const rgw_pool& pool, const std::string& oid, Create create,
            const T& data, RGWObjVersionTracker* objv)
  {
    bufferlist bl;
    // 先在本地生成完整内容，编码阶段尚未提交对象操作。
    encode(data, bl);

    // 将存在性要求和版本跟踪器一并传给底层写入。
    return write(dpp, y, pool, oid, create, bl, objv);
  }

  // 只删除给定对象，传入含读版本的跟踪器可拒绝删除已变化的记录。
  int remove(const DoutPrefixProvider* dpp, optional_yield y,
             const rgw_pool& pool, const std::string& oid,
             RGWObjVersionTracker* objv);

  // 按池游标扫描对象并筛出一页配置名称或标识，结果借用调用方的数组。
  int list(const DoutPrefixProvider* dpp, optional_yield y,
           const rgw_pool& pool, const std::string& marker,
           std::regular_invocable<std::string> auto filter,
           std::span<std::string> entries,
           sal::ListResult<std::string>& result)
  {
    librados::IoCtx ioctx;
    // 列举也允许创建缺失的池，此处使用同步迭代器而不通过协程等待。
    int r = rgw_init_ioctx(dpp, &rados, pool, ioctx, true, false);
    // 池初始化错误直接返回，不能把无法访问当成空页。
    if (r < 0) {
      return r;
    }
    librados::ObjectCursor oc;
    // 空标记从池头开始，其他标记必须能还原为对象游标。
    if (!oc.from_str(marker)) {
      ldpp_dout(dpp, 10) << "failed to parse cursor: " << marker << dendl;
      // 无效游标返回参数错误，避免静默从头重复列举。
      return -EINVAL;
    }
    // 只统计已放入输出数组的有效条目，跳过的对象不占页容量。
    std::size_t count = 0;
    try {
      // 从上次保存的位置开始，迭代范围受池及其命名空间限制。
      auto iter = ioctx.nobjects_begin(oc);
      // 用结束迭代器判断底层对象是否已经扫描完。
      const auto end = ioctx.nobjects_end();
      // 每轮检查一个对象，填满输出数组或到达池尾时停止。
      for (; count < entries.size() && iter != end; ++iter) {
        // 由调用方识别对象名前后缀并提取业务名称或周期标识。
        std::string entry = filter(iter->get_oid());
        // 空串表示当前对象不属于所列配置，继续推进游标。
        if (!entry.empty()) {
          // 把有效结果紧凑地写入数组前部并增加已用槽位数。
          entries[count++] = std::move(entry);
        }
      }
      // 即使恰好装满一页，也要检查迭代器是否已到末尾。
      if (iter == end) {
        // 清空续页标记，调用方据此停止请求下一页。
        result.next.clear();
      } else {
        // 保存下一个待检查对象的位置，余下对象仍可能全部被过滤。
        result.next = iter.get_cursor().to_str();
      }
    } catch (const std::exception& e) {
      // 迭代或筛选期间抛出的标准异常会终止整页读取。
      ldpp_dout(dpp, 10) << "NObjectIterator exception " << e.what() << dendl;
      // 已写入的部分槽位不作为成功页返回。
      return -EIO;
    }
    // 只暴露本页已填充的范围，调用方复用数组前须消费这些条目。
    result.entries = entries.first(count);
    return 0;
  }

  // 通知载荷由调用方编码，超时单位为毫秒，返回值仅描述通知操作。
  int notify(const DoutPrefixProvider* dpp, optional_yield y,
             const rgw_pool& pool, const std::string& oid,
             bufferlist& bl, uint64_t timeout_ms);
};

// 返回借用的名称视图，调用方需保证被选中的字符串仍然有效。
inline std::string_view name_or_default(std::string_view name,
                                        std::string_view default_name)
{
  // 非空配置优先，按原值使用而不裁剪空白。
  if (!name.empty()) {
    return name;
  }
  // 只有空名称才选用调用方给出的缺省值。
  return default_name;
}

} // namespace rgw::rados
