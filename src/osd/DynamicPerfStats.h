// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef DYNAMIC_PERF_STATS_H
#define DYNAMIC_PERF_STATS_H

#include <list>
#include <map>
#include <string>
#include <vector>

#include "include/random.h"
#include "include/stringify.h"
#include "messages/MOSDOp.h"
#include "mgr/OSDPerfMetricTypes.h"

// PG 按查询归集请求样本，经典 OSD 在 PG 锁内换出本轮数据，解锁后再跨 PG 汇总。
class DynamicPerfStats {
public:
  // 空汇总表在合并首个分组时才创建对应查询。
  DynamicPerfStats() {
  }

  // 采集前先备好带当前查询的空表，交换后 PG 能立即为下一轮记账。
  DynamicPerfStats(const std::list<OSDPerfMetricQuery> &queries) {
    // 只建立查询入口，等请求匹配后再为具体分组分配计数器。
    for (auto &query : queries) {
      data[query];
    }
  }

  // 把换出的样本累加到汇总表，源表保持原样，重复合并会重复计数。
  void merge(const DynamicPerfStats &dps) {
    // 查询的比较同时考虑分组规则和计数器描述序列，保证相同下标的含义一致。
    for (auto &query_it : dps.data) {
      auto &query = query_it.first;
      // 只合并实际出现的键，源查询没有分组时不会在目标表中新增入口。
      for (auto &key_it : query_it.second) {
        auto &key = key_it.first;
        // 每个分组从第一个源计数器开始，与目标表按描述符顺序同步推进。
        auto counter_it = key_it.second.begin();
        auto update_counter_fnc =
            [&counter_it](const PerformanceCounterDescriptor &d,
                          PerformanceCounter *c) {
              // 时延要分别合并纳秒总和与样本数，才能在各 PG 请求量不同时按样本求均值。
              c->first  += counter_it->first;
              c->second += counter_it->second;
              counter_it++;
            };

        // 源向量至少要覆盖已有目标槽位，新建目标时还依赖采样端已按完整描述序列填充源向量。
        ceph_assert(key_it.second.size() >= data[query][key].size());
        // update_counters 会为缺少的目标槽位补零，再逐项调用上面的累加函数。
        query.update_counters(update_counter_fnc, &data[query][key]);
      }
    }
  }

  // 管理端更新查询时保留仍在订阅的分组，避免配置变更抹掉本轮已采集的样本。
  void set_queries(const std::list<OSDPerfMetricQuery> &queries) {
    // 新表只接收本次下发的查询，未续订的分组留在旧表中。
    std::map<OSDPerfMetricQuery,
             std::map<OSDPerfMetricKey, PerformanceCounters>> new_data;
    // 调用方从查询映射提取互异的键，每个旧分组表只交换一次。
    for (auto &query : queries) {
      // 已有查询移入原计数，新查询通过下标访问取得空分组表。
      std::swap(new_data[query], data[query]);
    }
    // 换入新配置，旧表随局部变量析构并释放已取消的分组。
    std::swap(data, new_data);
  }

  // 有查询就需要尝试匹配，即使本轮尚无任何分组命中。
  bool is_enabled() {
    return !data.empty();
  }

  // 经典 OSD 和 Crimson 共用按请求采样的逻辑，经典路径传入从收包到记账的时延，包含排队等待。
  template <typename OpRequest>
  void add(int osd, const pg_info_t &pg_info, const OpRequest& op,
           uint64_t inb, uint64_t outb, const utime_t &latency) {

    // 每个描述符独立选取本次请求的贡献，读写混合请求可以同时命中两类指标。
    auto update_counter_fnc =
        [&op, inb, outb, &latency](const PerformanceCounterDescriptor &d,
                                   PerformanceCounter *c) {
          // 进入计数回调前要求描述符受支持，不能跳过未知项后继续按原布局上报。
          ceph_assert(d.is_supported());

          switch(d.type) {
          case PerformanceCounterType::OPS:
            // 同一次 add 对该分组只计一个请求，无论消息内有多少个子操作。
            c->first++;
            return;
          case PerformanceCounterType::WRITE_OPS:
            // 缓存操作也归入写类，即便本次没有写入有效载荷。
            if (op.may_write() || op.may_cache()) {
              c->first++;
            }
            return;
          case PerformanceCounterType::READ_OPS:
            // 按请求的读标记计次，返回零字节的读仍可计入。
            if (op.may_read()) {
              c->first++;
            }
            return;
          case PerformanceCounterType::BYTES:
            // 总流量直接累加调用方提供的输入和输出字节数。
            c->first += inb + outb;
            return;
          case PerformanceCounterType::WRITE_BYTES:
            // 写和缓存请求只取输入字节，混合请求的读结果另计。
            if (op.may_write() || op.may_cache()) {
              c->first += inb;
            }
            return;
          case PerformanceCounterType::READ_BYTES:
            // 仅读请求标记成立时才把输出字节计入读流量。
            if (op.may_read()) {
              c->first += outb;
            }
            return;
          case PerformanceCounterType::LATENCY:
            // 第一项累加纳秒，第二项记录样本数，零时延也占一个样本。
            c->first += latency.to_nsec();
            c->second++;
            return;
          case PerformanceCounterType::WRITE_LATENCY:
            // 写类时延沿用写次数的筛选条件，累计整个请求的耗时。
            if (op.may_write() || op.may_cache()) {
              c->first += latency.to_nsec();
              c->second++;
            }
            return;
          case PerformanceCounterType::READ_LATENCY:
            // 混合请求在读类中也记完整耗时，不按读写字节比例拆分。
            if (op.may_read()) {
              c->first += latency.to_nsec();
              c->second++;
            }
            return;
          default:
            // 已通过支持性检查却没有对应实现，继续记账会留下无意义的计数。
            ceph_abort_msg("unknown counter type");
          }
        };

    // 每个子键先选出请求或执行位置的一个字段，再用查询的捕获组提取分组值。
    auto get_subkey_fnc =
        [osd, &pg_info, &op](const OSDPerfMetricSubKeyDescriptor &d,
                              OSDPerfMetricSubKey *sub_key) {
          // 未知字段属于描述符错误，不能当作普通的正则未命中。
          ceph_assert(d.is_supported());

          // 从两种请求包装中取出同一类客户端操作消息。
          auto m = op.template get_req<MOSDOp>();
          std::string match_string;
          switch(d.type) {
          case OSDPerfMetricSubKeyType::CLIENT_ID:
            // 取请求标识里的实体名，排除随每次请求变化的事务号。
            match_string = stringify(m->get_reqid().name);
            break;
          // 地址取连接对端，Crimson 从请求包装取连接，经典路径从消息取连接。
          case OSDPerfMetricSubKeyType::CLIENT_ADDRESS:
#ifdef WITH_CRIMSON
	    match_string = stringify(op.get_connection().get_peer_addr());
#else
            match_string = stringify(m->get_connection()->get_peer_addr());
#endif
            break;
          case OSDPerfMetricSubKeyType::POOL_ID:
            // 从消息指定的目标分片 PG 中提取池号。
            match_string = stringify(m->get_spg().pool());
            break;
          case OSDPerfMetricSubKeyType::NAMESPACE:
            // 命名空间单独参与匹配，可区分同一池中的同名对象。
            match_string = m->get_hobj().nspace;
            break;
          case OSDPerfMetricSubKeyType::OSD_ID:
            // 以实际采样的 OSD 编号分组。
            match_string = stringify(osd);
            break;
          case OSDPerfMetricSubKeyType::PG_ID:
            // 使用执行请求的 PG 信息，保留其分片标识。
            match_string = stringify(pg_info.pgid);
            break;
          case OSDPerfMetricSubKeyType::OBJECT_NAME:
            // 只在对象名上搜索，允许从名称的一部分提取共享分组。
            match_string = m->get_oid().name;
            break;
          case OSDPerfMetricSubKeyType::SNAP_ID:
            // 将消息指定的快照编号转成正则可匹配的文本。
            match_string = stringify(m->get_snapid());
            break;
          default:
            // 缺少字段提取实现时中止，避免把空字符串误当作字段值。
            ceph_abort_msg("unknown counter type");
          }

          std::smatch match;
          // 允许只匹配字段的一部分，搜索失败会使当前查询的整个复合键失效。
          if (!std::regex_search(match_string, match, d.regex)) {
            return false;
          }
          // 第零项是整体匹配，即使搜索成功，没有捕获组也无法生成子键。
          if (match.size() <= 1) {
            return false;
          }
          // 按捕获组编号保留各分量，可选组未匹配时仍以空串占位。
          for (size_t i = 1; i < match.size(); i++) {
            sub_key->push_back(match[i].str());
          }
          return true;
        };

    // 每条查询独立构造复合键，前一条未命中不影响后续查询。
    for (auto &it : data) {
      auto &query = it.first;
      OSDPerfMetricKey key;
      // 所有子键都提取成功才访问分组表，避免为部分匹配留下空计数器。
      if (query.get_key(get_subkey_fnc, &key)) {
        // 首次命中时按描述符补齐槽位，此后同键请求累加到原向量。
        query.update_counters(update_counter_fnc, &it.second[key]);
      }
    }
  }

  // 将汇总后的分组按当前查询限制打包到管理端载荷，抽样只影响本次输出。
  void add_to_reports(
      const std::map<OSDPerfMetricQuery, OSDPerfMetricLimits> &limits,
      std::map<OSDPerfMetricQuery, OSDPerfMetricReport> *reports) {
    // 各查询有独立的计数器布局和限制集合。
    for (auto &it : data) {
      auto &query = it.first;
      // 只有仍列在配置中的查询才能上报，查不到配置与配置中没有限额含义不同。
      auto limit_it = limits.find(query);
      if (limit_it == limits.end()) {
        continue;
      }
      auto &query_limits = limit_it->second;
      auto &counters = it.second;
      // 同一查询的各条限制共用一份按分组键索引的报告。
      auto &report = (*reports)[query];

      // 将计数器的编码顺序随报告带给接收端，各分组只需打包对应的值。
      query.get_performance_counter_descriptors(
          &report.performance_counter_descriptors);

      auto &descriptors = report.performance_counter_descriptors;
      // 有效查询至少指定一项指标，否则没有可供编码或抽样的列。
      ceph_assert(descriptors.size() > 0);

      // 没有限制或任一限额能容纳全部分组时，直接输出全集。
      if (!is_limited(query_limits, counters.size())) {
        // 每个键对应独立缓冲区，按查询描述符依次编码该键的全部指标。
        for (auto &it_counters : counters) {
          auto &bl = report.group_packed_performance_counters[it_counters.first];
          query.pack_counters(it_counters.second, &bl);
        }
        // 全集已经覆盖所有限制可能选出的键，无需再抽样。
        continue;
      }

      // 每条限制独立选样，最终报告取各轮样本的并集，可能超过单条限额。
      for (auto &limit : query_limits) {
        size_t index = 0;
        // 按报告的列顺序定位权重，不能直接把指标类型的枚举值当作下标。
        for (; index < descriptors.size(); index++) {
          if (descriptors[index] == limit.order_by) {
            break;
          }
        }
        // 找不到指定指标时仅跳过这条限制，其余限制仍可贡献样本。
        if (index == descriptors.size()) {
          // should not happen
          continue;
        }

        // Weighted Random Sampling (Algorithm A-Chao):
        // Select the first [0, max_count) samples, randomly replace
        // with samples from [max_count, end) using weighted
        // probability, and return [0, max_count) as the result.

        // 进入抽样路径时每条限额都小于分组数，填满样本后仍有候选键。
        ceph_assert(limit.max_count < counters.size());
        // 样本只保存指向汇总表的迭代器，替换时无需复制键和整组计数器。
        typedef std::map<OSDPerfMetricKey, PerformanceCounters>::iterator
            Iterator;
        std::vector<Iterator> counter_iterators;
        // 预留本轮的样本槽位，实际元素由下面的首批分组填入。
        counter_iterators.reserve(limit.max_count);

        // 每条限制都从表头重新扫描，累计权重只属于当前选定的指标。
        Iterator it_counters = counters.begin();
        uint64_t wsum = 0;
        // 先按键序填满样本，权重取计数器第一项，时延指标用纳秒总和。
        for (size_t i = 0; i < limit.max_count; i++) {
          wsum += it_counters->second[index].first;
          // 保存当前分组后推进，填满时迭代器恰好指向首个未选分组。
          counter_iterators.push_back(it_counters++);
        }
        // 后续每个候选只尝试替换一次，未入选和已被换出的分组仍计入累计权重。
        for (; it_counters != counters.end(); it_counters++) {
          wsum += it_counters->second[index].first;
          // 整数抽样包含两端且比较允许相等，因此累计权重为零时也会进入替换分支。
          if (ceph::util::generate_random_number(0, wsum) <=
              it_counters->second[index].first) {
            // 在已有槽位中均匀选一个替换，这里依赖 max_count 大于零才有合法下标。
            auto i = ceph::util::generate_random_number(0, limit.max_count - 1);
            counter_iterators[i] = it_counters;
          }
        }

        // 等本轮替换全部结束再编码，避免把中途淘汰的键写入报告。
        for (auto it_counters : counter_iterators) {
          auto &bl =
              report.group_packed_performance_counters[it_counters->first];
          // 同一键可能被多条限制选中，已有编码时跳过，避免在缓冲区重复追加。
          if (bl.length() == 0) {
            query.pack_counters(it_counters->second, &bl);
          }
        }
      }
    }
  }

private:
  // 仅当至少有一条限制且每条都要求缩减分组数时才需要抽样。
  static bool is_limited(const OSDPerfMetricLimits &limits,
                         size_t counters_size) {
    // 已配置查询的空限制集合表示全量上报。
    if (limits.empty()) {
      return false;
    }

    // 报告取并集，只要一条限制覆盖全集，其他限制就无需单独选样。
    for (auto &limit : limits) {
      if (limit.max_count >= counters_size) {
        return false;
      }
    }

    return true;
  }

  // 外层以查询区分分组规则和指标布局，内层把复合键映射到按描述符排列的计数器向量。
  std::map<OSDPerfMetricQuery,
           std::map<OSDPerfMetricKey, PerformanceCounters>> data;
};

#endif // DYNAMIC_PERF_STATS_H
