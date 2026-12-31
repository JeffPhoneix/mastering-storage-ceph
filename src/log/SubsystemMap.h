// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LOG_SUBSYSTEMS
#define CEPH_LOG_SUBSYSTEMS

#include <array>
#include <cstdint>
#include <string>
#include <vector>
#include <algorithm>

#include "common/likely.h"
#include "common/subsys_types.h"

#include "include/ceph_assert.h"

namespace ceph {
namespace logging {

// 把生产者频繁查询的采集上限与输出时查询的详细配置分开存放。
class SubsystemMap {
  // Access to the current gathering levels must be *FAST* as they are
  // read over and over from all places in the code (via should_gather()
  // by i.e. dout).
  // 按子系统编号缓存两种级别的较大值，避免漏掉需要直接输出的记录。
  std::array<uint8_t, ceph_subsys_get_num()> m_gather_levels;

  // The rest. Should be as small as possible to not unnecessarily
  // enlarge md_config_t and spread it other elements across cache
  // lines. Access can be slow.
  // 每项保留名称及独立的输出、采集级别，便于单独调整。
  std::vector<ceph_subsys_item_t> m_subsys;

  // 允许日志器直接枚举完整配置。
  friend class Log;

public:
  // 按编译期定义的编号顺序建立两张表。
  SubsystemMap() {
    // 读取各子系统的默认名称和两级阈值。
    constexpr auto s = ceph_subsys_get_as_array();
    // 一次为全部配置项预留空间。
    m_subsys.reserve(s.size());

    std::size_t i = 0;
    // 每轮同步填入同一编号的完整配置和快速判断值。
    for (const ceph_subsys_item_t& item : s) {
      // 复制默认项，后续配置变更只修改运行时副本。
      m_subsys.emplace_back(item);
      // 即使采集级别较低，也必须让满足输出级别的记录进入队列。
      m_gather_levels[i++] = std::max(item.log_level, item.gather_level);
    }
  }

  // 返回合法编号的开区间上界。
  constexpr static std::size_t get_num() {
    return ceph_subsys_get_num();
  }

  // 从静态名称表取得最长子系统名的长度。
  constexpr static std::size_t get_max_subsys_len() {
    return ceph_subsys_max_name_length();
  }

  // 刷新时按当前输出级别决定普通记录是否送往后端。
  int get_log_level(unsigned subsys) const {
    // 未知编号按零号默认子系统处理。
    if (subsys >= get_num())
      subsys = 0;
    return m_subsys[subsys].log_level;
  }

  // 返回单独配置的采集级别，可能小于实际入队判断所用的上限。
  int get_gather_level(unsigned subsys) const {
    // 查询越界时沿用默认项的采集配置。
    if (subsys >= get_num())
      subsys = 0;
    return m_subsys[subsys].gather_level;
  }

  // TODO(rzarzynski): move to string_view?
  // 结构化日志从静态表取名称，不依赖运行时配置副本的存活期。
  constexpr const char* get_name(unsigned subsys) const {
    // 无效编号对应默认子系统名。
    if (subsys >= get_num())
      subsys = 0;
    return ceph_subsys_get_as_array()[subsys].name;
  }

  // 常量子系统和级别在构造日志流之前即可校验。
  template <unsigned SubV, int LvlV>
  bool should_gather() const {
    // 模板参数越界时直接拒绝编译。
    static_assert(SubV < get_num(), "wrong subsystem ID");
    static_assert(LvlV >= -1 && LvlV <= 200);

    // 级别为 -1 和 0 的记录无需读取运行时表即可通过采集判断。
    if constexpr (LvlV <= 0) {
      // handle the -1 and 0 levels entirely at compile-time.
      // Such debugs are intended to be gathered regardless even
      // of the user configuration.
      return true;
    } else {
      // we expect that setting level different than the default
      // is rather unusual.
      // 默认值只用于预测分支，实际结果取决于当前缓存上限。
      return expect(LvlV <= static_cast<int>(m_gather_levels[SubV]),
		    LvlV <= ceph_subsys_get_max_default_level(SubV));
    }
  }
  // 动态级别走运行时比较，调用者须传入有效编号。
  bool should_gather(const unsigned sub, int level) const {
    // 采集路径直接索引缓存，越界会触发断言。
    ceph_assert(sub < m_subsys.size());
    // 等于上限也会构造条目，输出时再检查单独的日志级别。
    return level <= static_cast<int>(m_gather_levels[sub]);
  }

  // 修改普通输出级别并同步生产者使用的采集上限。
  void set_log_level(unsigned subsys, uint8_t log)
  {
    // 拒绝向不存在的子系统写入配置。
    ceph_assert(subsys < m_subsys.size());
    // 保留新输出值供刷新线程查询。
    m_subsys[subsys].log_level = log;
    // 降低输出级别时仍须采集历史记录所需的细节。
    m_gather_levels[subsys] = \
      std::max(log, m_subsys[subsys].gather_level);
  }

  // 单独调整历史采集范围，保持普通输出配置不变。
  void set_gather_level(unsigned subsys, uint8_t gather)
  {
    // 写入前先验证两张表共用的下标。
    ceph_assert(subsys < m_subsys.size());
    // 保存原始采集值以供后续重新计算。
    m_subsys[subsys].gather_level = gather;
    // 即使降低采集级别也不能屏蔽应直接输出的消息。
    m_gather_levels[subsys] = \
      std::max(m_subsys[subsys].log_level, gather);
  }
};

}
}

#endif
