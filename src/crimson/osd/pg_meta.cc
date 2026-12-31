// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "pg_meta.h"

#include <string_view>

#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"

using std::string;
using std::string_view;
// prefix pgmeta_oid keys with _ so that PGLog::read_log_and_missing() can
// easily skip them
using crimson::os::FuturizedStore;

// 绑定加载目标，打开集合留到各次异步读取时执行。
PGMeta::PGMeta(crimson::os::BackendStore store, spg_t pgid)
  : store{store},
    pgid{pgid}
{}

namespace {
  // 让调用方区分键不存在和已找到但无法解码两种情况。
  template<typename T>
  std::optional<T> find_value(const FuturizedStore::Shard::omap_values_t& values,
                              string_view key)
  {
    auto found = values.find(key);
    // 缺键返回空值，由具体字段的读取方决定能否省略。
    if (found == values.end()) {
      return {};
    }
    // 从该键的值缓冲区起始位置解码。
    auto p = found->second.cbegin();
    T value;
    // 按调用者指定的磁盘类型读取，解码异常向外传播。
    decode(value, p);
    return std::make_optional(std::move(value));
  }
}

// 创建内存 PG 前先取得磁盘状态对应的地图纪元。
seastar::future<epoch_t> PGMeta::get_epoch()
{
  // 用带分片号的集合标识取得本次读取所需的句柄。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::open_collection>(
    store, coll_t{pgid}).then([this](auto ch) {
    // 只向元数据对象请求格式版本和纪元，避免提前加载完整历史。
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
                                 store, ch,
                                 pgid.make_pgmeta_oid(),
                                 std::set<std::string>{
                                  string{infover_key},
                                  string{epoch_key}},
                                 0).safe_then(
    [](auto&& values) {
      {
        // sanity check
        // 格式版本是必需的单字节字段。
        auto infover = find_value<__u8>(values, infover_key);
        assert(infover);
        // 低于第十版时终止加载，避免按新布局解释旧数据。
        if (*infover < 10) {
          throw std::runtime_error("incompatible pg meta");
        }
      }
      {
        // 纪元键必须存在，缺失时不能直接用最新地图代替。
        auto epoch = find_value<epoch_t>(values, epoch_key);
        assert(epoch);
        // 加载方将用这个纪元取图并构造 PG。
        return seastar::make_ready_future<epoch_t>(*epoch);
      }
    },
    // 存储层声明的读取错误统一触发断言。
    FuturizedStore::Shard::read_errorator::assert_all(
      "PGMeta::get_epoch: unable to read pgmeta"
    ));
  });
}

// 为已构造的 PG 还原基础信息、历史区间和可选增量。
seastar::future<std::tuple<pg_info_t, PastIntervals>> PGMeta::load()
{
  // 重新打开目标集合，取得本次异步读取的句柄。
  return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::open_collection>(
    store, coll_t{pgid}).then([this](auto ch) {
    // 在一次有选择的读取中取齐四类元数据键。
    return crimson::os::with_store<&crimson::os::FuturizedStore::Shard::omap_get_values>(
                                 store, ch,
                                 pgid.make_pgmeta_oid(),
                                 std::set<std::string>{
                                  string{infover_key},
                                  string{info_key},
                                  string{biginfo_key},
                                  string{fastinfo_key}},
                                  0);
  }).safe_then([](auto&& values) {
    {
      // sanity check
      // 完整加载也要独立核对必需的格式版本。
      auto infover = find_value<__u8>(values, infover_key);
      assert(infover);
      // 拒绝无法按当前布局解码的旧版本。
      if (infover < 10) {
        throw std::runtime_error("incompatible pg meta");
      }
    }
    pg_info_t info;
    {
      // 先取得必需的基础记录，后面的字段以它为合并目标。
      auto found = find_value<pg_info_t>(values, info_key);
      assert(found);
      info = *std::move(found);
    }
    PastIntervals past_intervals;
    {
      // 大字段按历史区间和已清除快照集合的顺序成对编码。
      using biginfo_t = std::pair<PastIntervals, decltype(info.purged_snaps)>;
      auto big_info = find_value<biginfo_t>(values, biginfo_key);
      assert(big_info);
      // 历史区间单独返回，已清除快照则放回基础信息。
      past_intervals = std::move(big_info->first);
      info.purged_snaps = std::move(big_info->second);
    }
    {
      // 快速更新记录允许缺省，此时保留基础记录。
      auto fast_info = find_value<pg_fast_info_t>(values, fastinfo_key);
      if (fast_info) {
        // 仅当增量的最后更新版本更高时才覆盖相应字段。
        fast_info->try_apply_to(&info);
      }
    }
    // 将合并结果交给 PG 继续恢复对等状态。
    return seastar::make_ready_future<std::tuple<pg_info_t, PastIntervals>>(
      std::make_tuple(std::move(info), std::move(past_intervals)));
  },
  // 读取错误不能当成缺少可选增量来忽略。
  FuturizedStore::Shard::read_errorator::assert_all(
    "PGMeta::load: unable to read pgmeta"
  ));
}
