#include "DaemonHealthMetricCollector.h"

#include <fmt/format.h>

#include "include/container_ios.h"
#include "include/health.h"
#include "include/types.h"

#include <sstream>
#include <vector>

namespace {

using std::unique_ptr;
using std::vector;
using std::ostringstream;

// 将 OSD 和 MON 的慢操作汇成一条集群告警。
class SlowOps final : public DaemonHealthMetricCollector {
  // 只接收带操作数和阻塞时长的慢操作指标。
  bool _is_relevant(daemon_metric type) const override {
    return type == daemon_metric::SLOW_OPS;
  }
  // 每轮汇总使检查项计数加一，实际慢操作数写入摘要。
  health_check_t& _get_check(health_check_map_t& cm) const override {
    return cm.get_or_add("SLOW_OPS", HEALTH_WARN, "", 1);
  }
  // 合并单个来源的慢操作，返回是否需要列出该守护进程。
  bool _update(const DaemonKey& daemon,
               const DaemonHealthMetric& metric) override {
    // 两个分量分别表示操作数和该来源最老操作的阻塞秒数。
    auto num_slow = metric.get_n1();
    auto blocked_time = metric.get_n2();
    // 操作数可以相加，阻塞时长只取所有来源中的最大值。
    value.n1 += num_slow;
    value.n2 = std::max(value.n2, blocked_time);
    // 即使数量为零，非零阻塞时间也足以使该来源入列。
    if (num_slow || blocked_time) {
      daemons.push_back(daemon);
      return true;
    } else {
      // 双零报告不新增来源，也不会抵消此前的告警。
      return false;
    }
  }
  // 用累计数量、最长阻塞时间和受影响的来源组成摘要。
  void _summarize(health_check_t& check) const override {
    // 没有可列举的来源时保留检查项现状。
    if (daemons.empty()) {
      return;
    }
    // Note this message format is used in mgr/prometheus, so any change in format
    // requires a corresponding change in the mgr/prometheus module.
    ostringstream ss;
    // 多个来源按收集顺序列举，单个来源直接使用守护进程键。
    if (daemons.size() > 1) {
      // 名单超过十项时只显示前十项，统计仍覆盖全部来源。
      if (daemons.size() > 10) {
        ss << "daemons " << vector<DaemonKey>(daemons.begin(), daemons.begin()+10)
           << "..." << " have slow ops.";
      } else {
        ss << "daemons " << daemons << " have slow ops.";
      }
    } else {
      ss << daemons.front() << " has slow ops";
    }
    // 按 Prometheus 模块依赖的格式输出秒数和来源。
    check.summary =
        fmt::format("{} slow ops, oldest one blocked for {} sec, {}",
                    value.n1, value.n2, ss.str());
    // No detail
  }
  // 按命中顺序保存来源，截断仅发生在生成摘要时。
  vector<DaemonKey> daemons;
};


// 汇总各 OSD 尚待创建的主 PG 数。
class PendingPGs final : public DaemonHealthMetricCollector {
  // 只对待创建 PG 指标使用整份单值载荷。
  bool _is_relevant(daemon_metric type) const override {
    return type == daemon_metric::PENDING_CREATING_PGS;
  }
  // 将告警计数加一，PG 总数单独保存在摘要中。
  health_check_t& _get_check(health_check_map_t& cm) const override {
    return cm.get_or_add("PENDING_CREATING_PGS", HEALTH_WARN, "", 1);
  }
  // 按上报的数量累计，不在这里按 PG 标识去重。
  bool _update(const DaemonKey& osd,
               const DaemonHealthMetric& metric) override {
    // 生产者以单值发送，累加时读取全部 64 位。
    value.n += metric.get_n();
    // 仅把仍有待创建 PG 的 OSD 加入详情名单。
    if (metric.get_n()) {
      osds.push_back(osd);
      return true;
    } else {
      // 零值表示这个 OSD 无需列入告警。
      return false;
    }
  }
  // 摘要给出等待总数，详情保留全部相关 OSD。
  void _summarize(health_check_t& check) const override {
    // 没有非零报告时不追加详情。
    if (osds.empty()) {
      return;
    }
    // 使用所有来源的计数之和，不能用 OSD 数代替。
    check.summary = fmt::format("{} PGs pending on creation", value.n);
    ostringstream ss;
    // 多个 OSD 列出整组键，只有一个时直接取首项。
    if (osds.size() > 1) {
      ss << "osds " << osds << " have pending PGs.";
    } else {
      ss << osds.front() << " has pending PGs";
    }
    // 将本轮名单作为一条详情附到同名检查项。
    check.detail.push_back(ss.str());
  }
  // 保存上报非零计数的 OSD，供汇总后定位来源。
  vector<DaemonKey> osds;
};

// 统计调试级别偏高的子系统数量，并保留跨进程的最高级别。
class HighDebugLevel final : public DaemonHealthMetricCollector {
  // 只接收已在上报端按调试阈值筛选过的指标。
  bool _is_relevant(daemon_metric type) const override {
    return type == daemon_metric::HIGH_DEBUG_LEVEL;
  }
  // 以统一告警码记录本轮检查，严重程度为警告。
  health_check_t& _get_check(health_check_map_t& cm) const override {
    return cm.get_or_add("HIGH_DEBUG_LEVEL", HEALTH_WARN, "", 1);
  }
  // 合并单个守护进程的子系统统计，阈值由上报端判定。
  bool _update(const DaemonKey& daemon,
               const DaemonHealthMetric& metric) override {
    // n1 = number of elevated subsystems, n2 = max level
    auto num_elevated = metric.get_n1();
    auto max_level = metric.get_n2();
    // 不同进程中同名的子系统也分别计数。
    value.n1 += num_elevated;
    // 先更新最高级别，再按数量判断该来源是否入列。
    value.n2 = std::max(value.n2, max_level);
    // 只有超限数量非零才触发，单独的级别值不足以触发告警。
    if (num_elevated) {
      daemons.push_back(daemon);
      return true;
    }
    return false;
  }
  // 同时报告子系统总数、来源条数和最高调试级别。
  void _summarize(health_check_t& check) const override {
    // 没有超限来源时无需生成摘要。
    if (daemons.empty()) {
      return;
    }
    ostringstream ss;
    // 多个来源按列表展示，单个来源只输出自身的键。
    if (daemons.size() > 1) {
      // 最多展示前十个键，省略的来源仍计入下方总数。
      if (daemons.size() > 10) {
        ss << vector<DaemonKey>(daemons.begin(), daemons.begin()+10) << "...";
      } else {
        ss << daemons;
      }
    } else {
      ss << daemons.front();
    }
    // 使用完整名单的长度，避免把展示上限当作受影响的进程数。
    check.summary =
      fmt::format("{} subsystems across {} daemon(s) have high debug levels (max {}): {}",
                  value.n1, daemons.size(), value.n2, ss.str());
  }
  // 保存各次非零报告的来源键，不在收集器内去重。
  vector<DaemonKey> daemons;
};

} // anonymous namespace

// 为报告中首次出现的类型选择累计规则，由调用方在本轮复用。
unique_ptr<DaemonHealthMetricCollector>
DaemonHealthMetricCollector::create(daemon_metric m)
{
  switch (m) {
  // 慢操作按数量求和并取最久阻塞时间。
  case daemon_metric::SLOW_OPS:
    return std::make_unique<SlowOps>();
  // 待创建 PG 使用单值求和。
  case daemon_metric::PENDING_CREATING_PGS:
    return std::make_unique<PendingPGs>();
  // 高调试级别同时统计超限数量和最高级别。
  case daemon_metric::HIGH_DEBUG_LEVEL:
    return std::make_unique<HighDebugLevel>();
  // NONE 或无法识别的类型交由 DaemonServer 记录后跳过。
  default:
    return {};
  }
}
