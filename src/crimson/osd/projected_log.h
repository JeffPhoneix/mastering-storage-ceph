// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <cstddef>
#include <cstdint>
#include <utility>
#include <vector>

#include <boost/container/small_vector.hpp>

#include "include/ceph_assert.h"
#include "osd/osd_types.h"

namespace crimson::osd {

/**
 * Lightweight in-flight primary log tracking entries submitted to the backend
 * that have not yet been committed via PG::log_operation().
 *
 * Unlike PGLog::IndexedLog, ProjectedLog retains no dups list, dup index, or
 * per-object/reqid hash maps: trimmed entries move synchronously into
 * PeeringState::pg_log in the same reactor turn, and typical in-flight depth
 * fits within the inline small_vector buffer without heap allocations.
 */
// 主 PG 在调用后端前登记日志，使查重和回填能看到尚未并入正式日志的版本。
class ProjectedLog {
public:
  // 前八项可用内嵌空间，裁掉的前缀在压缩前仍占槽位。
  using container_t = boost::container::small_vector<pg_log_entry_t, 8>;
  // 正向只读遍历按提交版本递增。
  using const_iterator = container_t::const_iterator;
  // 反向只读遍历便于从最近的请求开始找。
  using const_reverse_iterator = container_t::const_reverse_iterator;

  // PG 还要把原日志交给后端，这个入口保留一份副本。
  void add(const pg_log_entry_t& e) {
    add_impl(e);
  }

  // 调用者放弃条目时直接转移其内容。
  void add(pg_log_entry_t&& e) {
    add_impl(std::move(e));
  }

  // 主 PG 在同一轮先裁掉不晚于 s 的投影，再将本批追加到内存日志。
  void trim(const eversion_t& s) {
    // 版本严格递增，遇到第一条更新的记录即可停下。
    // 复制后端此时尚未提交本地存储事务，裁剪水位不能用作落盘水位。
    while (head_idx < entries.size() && entries[head_idx].version <= s) {
      ++head_idx;
    }
    // 全部移交时复用容器并将有效起点归零，仍保留版本水位。
    if (head_idx == entries.size()) {
      entries.clear();
      head_idx = 0;
    // 至少积累八个废槽且占一半以上才搬移剩余条目。
    } else if (head_idx >= 8 && head_idx * 2 >= entries.size()) {
      entries.erase(entries.begin(), entries.begin() + head_idx);
      head_idx = 0;
    }
    // 重复裁剪或较旧的边界不能让已移交水位倒退。
    if (tail < s) {
      tail = s;
    }
  }

  // PG 重置时连同版本历史一起丢弃，允许从新基线追加。
  void clear() {
    entries.clear();
    head_idx = 0;
    head = eversion_t();
    tail = eversion_t();
  }

  // 逻辑起点追上物理末尾就没有在途条目。
  bool empty() const noexcept {
    return head_idx == entries.size();
  }

  // 对外只计算尚未移交的部分。
  std::size_t size() const noexcept {
    return entries.size() - head_idx;
  }

  // 返回最近追加的版本，即使最后一项已经裁掉。
  const eversion_t& get_head() const noexcept {
    return head;
  }

  // 返回已裁剪到的版本，初始为零。
  const eversion_t& get_tail() const noexcept {
    return tail;
  }

  // 跳过尚未回收的无效前缀。
  const_iterator begin() const noexcept {
    return entries.begin() + head_idx;
  }
  // 追加端没有废槽，直接用物理末尾。
  const_iterator end() const noexcept {
    return entries.end();
  }
  // 从最早仍在途的条目开始读。
  const_iterator cbegin() const noexcept {
    return begin();
  }
  // 与正向遍历共用尾后位置。
  const_iterator cend() const noexcept {
    return end();
  }

  // 从最新追加的版本开始回查。
  const_reverse_iterator rbegin() const noexcept {
    return entries.rbegin();
  }
  // 反向终点也要排除已裁掉的前缀。
  const_reverse_iterator rend() const noexcept {
    return entries.rend() - static_cast<container_t::difference_type>(head_idx);
  }
  // 只读回查从容器尾部起步。
  const_reverse_iterator crbegin() const noexcept {
    return rbegin();
  }
  // 回查到首条有效记录之前停止。
  const_reverse_iterator crend() const noexcept {
    return rend();
  }

  // 回填先扫正式日志，再按版本顺序补上严格晚于边界的投影。
  template <typename Func>
  void scan_log_after(const eversion_t& bound, Func&& f) const {
    auto iter = crbegin();
    const auto r_end = crend();
    // 从末尾只回退需要补扫的版本数。
    while (iter != r_end && iter->version > bound) {
      ++iter;
    }
    // 反向迭代器的基址恰好指向第一条超过边界的记录。
    for (auto fwd = iter.base(), fwd_end = cend(); fwd != fwd_end; ++fwd) {
      // 逐条调用与正式日志相同的回填回调。
      f(*fwd);
    }
  }

  // 命中时还原请求结果，未命中由 PG 继续查正式日志。
  // 命中后 PG 调用 request_committed，复制后端会等待该版本剩余的确认，纠删码后端直接返回。
  bool get_request(
    const osd_reqid_t& r,
    eversion_t* version,
    version_t* user_version,
    int* return_code,
    std::vector<pg_log_op_return_item_t>* op_returns) const
  {
    // 版本、用户版本和返回码必须有接收位置，逐操作结果可省略。
    ceph_assert(version);
    ceph_assert(user_version);
    ceph_assert(return_code);
    bool has_extra = false;
    // 优先从新到旧找主请求，同时记下是否值得再查附带请求。
    for (auto it = crbegin(), r_end = crend(); it != r_end; ++it) {
      const auto& e = *it;
      // 任一条有附带编号就保留第二轮搜索的可能。
      if (!e.extra_reqids.empty()) {
        has_extra = true;
      }
      // 只有允许建立请求索引的记录才能按主编号命中。
      if (e.reqid_is_indexed() && e.reqid == r) {
        // 主请求直接沿用整条日志的版本和执行结果。
        *version = e.version;
        *user_version = e.user_version;
        *return_code = e.return_code;
        // 仅在调用方需要重放子操作结果时复制。
        if (op_returns) {
          *op_returns = e.op_returns;
        }
        return true;
      }
    }
    // 全部记录都没有附带请求时省去第二次遍历。
    if (!has_extra) {
      return false;
    }
    // 附带请求按正序匹配，取最早命中的记录。
    for (auto it = cbegin(), f_end = cend(); it != f_end; ++it) {
      const auto& e = *it;
      // 返回码映射按本条日志内从零开始的位置索引。
      uint32_t idx = 0;
      for (const auto& extra : e.extra_reqids) {
        // 附带请求共用日志版本，但有自己的用户版本。
        if (extra.first == r) {
          *version = e.version;
          *user_version = extra.second;
          *return_code = e.return_code;
          // 附带编号没有单独的子操作输出，仍取所属日志的结果。
          if (op_returns) {
            *op_returns = e.op_returns;
          }
          // 整条日志失败时保留其错误，成功时才考虑单独的返回码。
          if (*return_code >= 0) {
            auto rc_it = e.extra_reqid_return_codes.find(idx);
            // 没有覆盖值时沿用所属日志的返回码。
            if (rc_it != e.extra_reqid_return_codes.end()) {
              *return_code = rc_it->second;
            }
          }
          return true;
        }
        // 未命中也要计入位置，保持与返回码索引对齐。
        ++idx;
      }
    }
    // 两种编号都未找到，不能据此断定请求从未执行。
    return false;
  }

private:
  // 复制和移动追加共用版本检查及空间回收规则。
  template <typename Entry>
  void add_impl(Entry&& e) {
    // 完整版本必须递增，已有非零序号时即使跨纪元也不能复用序号。
    ceph_assert(e.version > head);
    ceph_assert(head.version == 0 || e.version.version > head.version);
    // 在转移条目之前记住最新版本。
    head = e.version;
    // 即将扩容时优先回收废槽，不受常规压缩阈值限制。
    if (head_idx > 0 && entries.size() >= entries.capacity()) {
      entries.erase(entries.begin(), entries.begin() + head_idx);
      head_idx = 0;
    }
    // 保留调用者选择的复制或移动语义。
    entries.push_back(std::forward<Entry>(e));
  }

  // 物理数组可能同时含有已移交前缀和有效后缀。
  container_t entries;
  // 首条有效记录的物理下标，零表示没有待回收前缀。
  std::size_t head_idx = 0;
  // 最新追加水位用于约束下一次提交。
  eversion_t head;
  // 裁剪水位记录已移交的上界。
  eversion_t tail;
};

} // namespace crimson::osd
