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

#include "common/dout.h"
#include "common/errno.h"
#include "rgw_zone.h"
#include "driver/rados/config/store.h"

#include "impl.h"

namespace rgw::rados {

// period oids
// 同一前缀下既有各版正文，也有每个阶段的最新版本记录。
constexpr std::string_view period_info_oid_prefix = "periods.";
// 最新版本记录默认以此后缀标识，枚举时也按它筛选。
constexpr std::string_view period_latest_epoch_info_oid = ".latest_epoch";
// 暂存标记属于阶段 ID，决定正文对象名是否携带版本号。
constexpr std::string_view period_staging_suffix = ":staging";

// 将阶段 ID 和阶段内的 epoch 映射到正文对象。
static std::string period_oid(std::string_view period_id, uint32_t epoch)
{
  // omit the epoch for the staging period
  // 同一暂存 ID 的多次编辑共用一个对象，传入不同 epoch 也不会分开保存。
  if (period_id.ends_with(period_staging_suffix)) {
    return string_cat_reserve(period_info_oid_prefix, period_id);
  }
  // 正式版本各占一个对象，允许按指定 epoch 直接读取历史正文。
  return fmt::format("{}{}.{}", period_info_oid_prefix, period_id, epoch);
}

// 以阶段 ID 定位单独的最新版本记录，配置未指定后缀时使用默认值。
static std::string latest_epoch_oid(const ceph::common::ConfigProxy& conf,
                                    std::string_view period_id)
{
  return string_cat_reserve(
      period_info_oid_prefix, period_id,
      name_or_default(conf->rgw_period_latest_epoch_info_oid,
                      period_latest_epoch_info_oid));
}

// 读取阶段内最新的 epoch，更新和删除路径还可同时取得记录的对象版本。
static int read_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                             ConfigImpl* impl, std::string_view period_id,
                             uint32_t& epoch, RGWObjVersionTracker* objv)
{
  const auto& pool = impl->period_pool;
  // 读写必须用同一套后缀配置才能找到相同的记录。
  const auto latest_oid = latest_epoch_oid(dpp->get_cct()->_conf, period_id);
  RGWPeriodLatestEpochInfo latest;
  // objv 为空时只取内容，非空时还为后续条件操作保留读版本。
  int r = impl->read(dpp, y, pool, latest_oid, latest, objv);
  // 读取或解码失败时保留调用方的初值，删除路径依赖这个行为。
  if (r >= 0) {
    epoch = latest.epoch;
  }
  return r;
}

// 将目标 epoch 写入索引，大小比较由调用方在写前完成。
static int write_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                              ConfigImpl* impl, bool exclusive,
                              std::string_view period_id, uint32_t epoch,
                              RGWObjVersionTracker* objv)
{
  const auto& pool = impl->period_pool;
  const auto latest_oid = latest_epoch_oid(dpp->get_cct()->_conf, period_id);
  // 首次发布要求对象不存在，已有记录则允许写入并由 objv 提供版本条件。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;
  // 索引只编码阶段内的版本号，不包含阶段正文。
  RGWPeriodLatestEpochInfo latest{epoch};
  // 创建条件、对象版本操作和全量写入由同一次 RADOS 操作提交。
  return impl->write(dpp, y, pool, latest_oid, create, latest, objv);
}

// 删除指定阶段的最新版本记录，沿用查找删除上界时取得的版本。
static int delete_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                               ConfigImpl* impl, std::string_view period_id,
                               RGWObjVersionTracker* objv)
{
  const auto& pool = impl->period_pool;
  const auto latest_oid = latest_epoch_oid(dpp->get_cct()->_conf, period_id);
  // 将删除结果原样交回，包括索引不存在或版本不匹配的错误。
  return impl->remove(dpp, y, pool, latest_oid, objv);
}

// 只推进同一阶段的最新 epoch，跨阶段的先后关系由上层比较 realm_epoch。
int RadosConfigStore::update_latest_epoch(const DoutPrefixProvider* dpp, optional_yield y,
                                          std::string_view period_id, uint32_t epoch)
{
  // 首次尝试也计入上限，持续冲突时最多执行二十轮。
  static constexpr int MAX_RETRIES = 20;

  // 每轮都重新读取最新值，不能拿上一次比较的结果直接重写。
  for (int i = 0; i < MAX_RETRIES; i++) {
    uint32_t existing_epoch = 0;
    // 对象版本只约束这条索引，与正文中的 epoch 分开维护。
    RGWObjVersionTracker objv;
    // 默认按已有记录更新，只有本轮确认缺失才切换为独占创建。
    bool exclusive = false;

    // read existing epoch
    // 将比较依据和随后提交的版本条件取自同一次读。
    int r = read_latest_epoch(dpp, y, impl.get(), period_id, existing_epoch, &objv);
    // 记录缺失时可能有多个发布者同时准备初始化。
    if (r == -ENOENT) {
      // use an exclusive create to set the epoch atomically
      exclusive = true;
      // 为新建的索引生成写版本，供后续更新者校验。
      objv.generate_new_write_ver(dpp->get_cct());
      ldpp_dout(dpp, 20) << "creating initial latest_epoch=" << epoch
          << " for period=" << period_id << dendl;
    } else if (r < 0) {
      // 读取失败时无法判断是否会回退版本，终止本次发布。
      ldpp_dout(dpp, 0) << "ERROR: failed to read latest_epoch" << dendl;
      return r;
    } else if (epoch <= existing_epoch) {
      // 重放相同或更旧的版本时直接报告已存在，区别于下方可重试的创建冲突。
      r = -EEXIST; // fail with EEXIST if epoch is not newer
      ldpp_dout(dpp, 10) << "found existing latest_epoch " << existing_epoch
          << " >= given epoch " << epoch << ", returning r=" << r << dendl;
      return r;
    } else {
      ldpp_dout(dpp, 20) << "updating latest_epoch from " << existing_epoch
          << " -> " << epoch << " on period=" << period_id << dendl;
    }

    // 初建靠排他条件竞争，更新则校验本轮读到的有效版本。
    r = write_latest_epoch(dpp, y, impl.get(), exclusive, period_id, epoch, &objv);
    // 别的发布者已先建好索引，重读后才知道目标值是否仍领先。
    if (r == -EEXIST) {
      continue; // exclusive create raced with another update, retry
    // 本轮读取后索引版本发生变化，丢弃旧条件再比较。
    } else if (r == -ECANCELED) {
      continue; // write raced with a conflicting version, retry
    }
    // 其他写错误直接上报，已单独保存的正文不会在这里撤销。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to write latest_epoch" << dendl;
      return r;
    }
    // 此时最新版本记录已写成功，尚未切换领域或通知网关。
    return 0; // return success
  }

  // 耗尽重试次数后由上层决定是否再发起更新。
  return -ECANCELED; // fail after max retries
}

// 保存一份阶段正文，调用方另行决定是否发布为最新版本。
int RadosConfigStore::create_period(const DoutPrefixProvider* dpp,
                                    optional_yield y, bool exclusive,
                                    const RGWPeriod& info)
{
  // 缺少 ID 时无法确定正文所属的阶段。
  if (info.get_id().empty()) {
    ldpp_dout(dpp, 0) << "period cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 暂存对象名虽省略版本号，写入的正文仍须具有非零 epoch。
  if (info.get_epoch() == 0) {
    ldpp_dout(dpp, 0) << "period cannot have an empty epoch" << dendl;
    return -EINVAL;
  }
  const auto& pool = impl->period_pool;
  // 对正式阶段只定位本次提交的版本，不检查其他版本是否存在。
  const auto info_oid = period_oid(info.get_id(), info.get_epoch());
  // 非独占推送可覆盖同一对象，即使稍后更新索引时判定为重复。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;
  RGWObjVersionTracker objv;
  // 为这次正文写入生成独立版本，不沿用最新版本记录的版本条件。
  objv.generate_new_write_ver(dpp->get_cct());
  // 整体编码阶段信息并写入，存储错误直接交给提交或推送路径。
  int r = impl->write(dpp, y, pool, info_oid, create, info, &objv);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 指定 epoch 时直接读取对应正文，省略时先解析最新版本。
int RadosConfigStore::read_period(const DoutPrefixProvider* dpp,
                                  optional_yield y,
                                  std::string_view period_id,
                                  std::optional<uint32_t> epoch,
                                  RGWPeriod& info)
{
  int r = 0;
  // 判断的是可选值是否存在，显式传零仍会跳过索引查询。
  if (!epoch) {
    // 先为输出参数提供存放位置，零本身不代表已查到最新版本。
    epoch = 0;
    // 纯读取不保留索引的并发更新条件。
    r = read_latest_epoch(dpp, y, impl.get(), period_id, *epoch, nullptr);
    // 找不到索引时直接返回，哪怕池中已经保存了某版正文。
    if (r < 0) {
      return r;
    }
  }

  const auto& pool = impl->period_pool;
  // 取到版本号后再定位正文，两次读取之间没有跨对象快照。
  const auto info_oid = period_oid(period_id, *epoch);
  // 正文缺失或解码失败时不会自动降级到前一个 epoch。
  return impl->read(dpp, y, pool, info_oid, info, nullptr);
}

// 按已记录的上界逐版删除正文，最后才移除最新版本记录。
int RadosConfigStore::delete_period(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view period_id)
{
  const auto& pool = impl->period_pool;

  // read the latest_epoch
  // 缺少索引时保留零上界，仍能通过不带版本号的对象名删除暂存正文。
  uint32_t latest_epoch = 0;
  RGWObjVersionTracker latest_objv;
  // 同时保存索引版本，以便最后检查清理期间是否有人推进了上界。
  int r = read_latest_epoch(dpp, y, impl.get(), period_id, latest_epoch, &latest_objv);
  // 除不存在外的读错误使删除范围无法确定，尚未删除任何正文。
  if (r < 0 && r != -ENOENT) { // just delete epoch=0 on ENOENT
    ldpp_dout(dpp, 0) << "failed to read latest epoch for period "
        << period_id << ": " << cpp_strerror(r) << dendl;
    return r;
  }

  // 从零遍历到读出的上界并包含末版，不扫描未被索引覆盖的更高版本。
  for (uint32_t epoch = 0; epoch <= latest_epoch; epoch++) {
    const auto info_oid = period_oid(period_id, epoch);
    // 正文删除不附带版本条件，索引的版本检查只发生在最后一步。
    r = impl->remove(dpp, y, pool, info_oid, nullptr);
    // 允许跳过版本空洞，其他错误会留下已删除的部分和原索引。
    if (r < 0 && r != -ENOENT) { // ignore ENOENT
      ldpp_dout(dpp, 0) << "failed to delete period " << info_oid
          << ": " << cpp_strerror(r) << dendl;
      return r;
    }
  }

  // 即使先前未找到索引也会尝试删除，此处不会吞掉返回的缺失错误。
  return delete_latest_epoch(dpp, y, impl.get(), period_id, &latest_objv);
}

// 通过枚举最新版本记录列出阶段 ID，避免每份历史正文各占一项。
int RadosConfigStore::list_period_ids(const DoutPrefixProvider* dpp,
                                      optional_yield y,
                                      const std::string& marker,
                                      std::span<std::string> entries,
                                      sal::ListResult<std::string>& result)
{
  const auto& pool = impl->period_pool;
  constexpr auto prefix = [] (std::string oid) -> std::string {
      // 先排除同池中不属于阶段对象的配置。
      if (!oid.starts_with(period_info_oid_prefix)) {
        return {};
      }
      // 此处固定匹配默认后缀，自定义后缀的索引可能不会入列。
      if (!oid.ends_with(period_latest_epoch_info_oid)) {
        return {};
      }
      // trim the prefix and suffix
      // 去掉两端的固定部分，保留完整阶段 ID。
      const std::size_t count = oid.size() -
          period_info_oid_prefix.size() -
          period_latest_epoch_info_oid.size();
      return oid.substr(period_info_oid_prefix.size(), count);
    };

  // marker 是池对象遍历位置，结果借用 entries 的有效部分并给出下一页游标。
  return impl->list(dpp, y, pool, marker, prefix, entries, result);
}

} // namespace rgw::rados
