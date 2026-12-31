// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
#include "config_values.h"

#include "config.h"
#if WITH_CRIMSON
#include "crimson/common/log.h"
#endif

// 将新值写入指定来源，再判断调用者是否需要刷新消费者。
ConfigValues::set_value_result_t
ConfigValues::set_value(const std::string_view key,
                        Option::value_t&& new_value,
                        int level)
{  
  // 先查外层名称，以复用其他来源已经建立的条目。
  if (auto p = values.find(key); p != values.end()) {
    // 同一键允许文件、环境和覆盖值同时存在。
    auto q = p->second.find(level);
    if (q != p->second.end()) {
      // 同层重复写在移动输入前返回，不改变任何来源记录。
      if (new_value == q->second) {
        return SET_NO_CHANGE;
      }
      // 替换这一层的旧对象，其他来源仍可在撤销覆盖时恢复。
      q->second = std::move(new_value);
    } else {
      // 为已知键补上此前没有的来源层。
      p->second[level] = std::move(new_value);
    }
    // 写入后再比较最高编号，被遮盖的值也已保存在表内。
    if (p->second.rbegin()->first > level) {
      // there was a higher priority value; no effect
      return SET_NO_EFFECT;
    } else {
      // 这一层现居最高位，交给上层刷新旧字段或通知集合。
      return SET_HAVE_EFFECT;
    }
  } else {
    // 首次插入会保留传入的键名视图，值则归内层表持有。
    values[key][level] = std::move(new_value);
    return SET_HAVE_EFFECT;
  }
}

// 删除一层并告诉上层是否需要重新选择有效来源。
int ConfigValues::rm_val(const std::string_view key, int level)
{
  auto i = values.find(key);
  // 从未记录过该键时无需建立空条目。
  if (i == values.end()) {
    return -ENOENT;
  }
  auto j = i->second.find(level);
  // 有其他来源也不能替代本次要求删除的层。
  if (j == i->second.end()) {
    return -ENOENT;
  }
  // 删除前记住是否命中最高层，删除后该迭代器即失效。
  bool matters = (j->first == i->second.rbegin()->first);
  // 只移除内层节点，外层遍历可继续使用原来的位置。
  i->second.erase(j);
  // 最高层被移除时应回退到下一层或选项自带的默认值。
  if (matters) {
    return SET_HAVE_EFFECT;
  } else {
    return SET_NO_EFFECT;
  }
}

// 返回值副本和命中标志，内置默认值由配置实现另行选择。
std::pair<Option::value_t, bool>
ConfigValues::get_value(const std::string_view name, int level) const
{
  auto p = values.find(name);
  // 最后一层被删除后仍可能找到键，空表不能取反向首项。
  if (p != values.end() && !p->second.empty()) {
    // use highest-priority value available (see CONF_*)
    // 负层号取优先级最高的记录，不依赖各来源写入的先后。
    if (level < 0) {
      return {p->second.rbegin()->second, true};
    // 非负层号用于单查某个来源，例如编码显式默认值。
    } else if (auto found = p->second.find(level);
               found != p->second.end()) {
      return {found->second, true};
    }
  }
  // 缺失用独立标志表示，合法的零值和空串仍可算命中。
  return {Option::value_t{}, false};
}

// 将已解析的调试选项同步到对应子系统的两个阈值。
void ConfigValues::set_logging(int which, const char* val)
{
  int log, gather;
  // 首个整数控制日志输出，斜线后的整数控制内存收集。
  int r = sscanf(val, "%d/%d", &log, &gather);
  // 连首个整数也读不到时保留两个原阈值。
  if (r >= 1) {
    // 只给一个级别时让收集阈值跟随输出阈值。
    if (r < 2) {
      gather = log;
    }
    // 按选项登记的子系统下标更新输出过滤条件。
    subsys.set_log_level(which, log);
    // 收集阈值独立保存，允许缓存比实际输出更详细的日志。
    subsys.set_gather_level(which, gather);
#if WITH_CRIMSON
    crimson::get_logger(which).set_level(crimson::to_log_level(log));
#endif
  }
}

// 编码被忽略的监视器值时用外层键判断是否已写过该项。
bool ConfigValues::contains(const std::string_view key) const
{
  return values.count(key);
}
