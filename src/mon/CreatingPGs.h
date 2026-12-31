// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <set>
#include <vector>

#include "include/encoding.h"
#include "include/utime.h"

#include "osd/osd_types.h"

// OSDMonitor 在 creating_pgs_lock 下复制当前创建进度，在副本上推进下一版 OSDMap 的提案。
struct creating_pgs_t {
  // 扫描后记下当前 OSDMap 的版本，零表示尚无扫描边界；下发创建请求要求映射版本严格更新。
  epoch_t last_scan_epoch = 0;

  // 从池队列展开一个 PG 后，持续记录它在等待创建回报期间经历的映射变化。
  struct pg_create_info {
    // 随创建请求下发的起始版本，后续主 OSD 变更时仍保留此值。
    epoch_t create_epoch;
    // 采用监视器的创建时间戳，供 OSD 初始化 PG 的巡检时间。
    utime_t create_stamp;

    // NOTE: pre-octopus instances of this class will have a
    // zeroed-out history
    // 上次记录的目标 OSD 列表，列表变化时推进 same_up_since。
    std::vector<int> up;
    // 目标主 OSD 的编号，尚未确定时为 -1。
    int up_primary = -1;
    // 上次实际承担该 PG 的 OSD 列表，判断区间变化时与下一版映射对照。
    std::vector<int> acting;
    // 实际主 OSD 的编号，初值 -1；主 OSD 切换时推进 same_primary_since。
    int acting_primary = -1;
    // epoch_created 为零时需要初始化历史，非零时才将历史附到创建消息中。
    pg_history_t history;
    // 保存等待创建期间已结束的映射区间，与 history 一起交给接收创建请求的 OSD。
    PastIntervals past_intervals;

    // 按监视器集群支持的格式写入单个 PG 的创建信息，外层版本决定如何读回。
    void encode(ceph::buffer::list& bl, uint64_t features) const {
      using ceph::encode;
      // 旧读端直接读取版本和时间，不能在这两个字段前插入结构头。
      if (!HAVE_FEATURE(features, SERVER_OCTOPUS)) {
	// was pair<epoch_t,utime_t> prior to octopus
	encode(create_epoch, bl);
	encode(create_stamp, bl);
	return;
      }
      // 新格式为每条记录单独标记版本和长度，便于跳过兼容的扩展字段。
      ENCODE_START(1, 1, bl);
      // 先保存创建起点，恢复时即使历史尚未初始化也能据此补齐。
      encode(create_epoch, bl);
      encode(create_stamp, bl);
      // 依次写入目标和实际映射，各自主 OSD 紧跟对应列表。
      encode(up, bl);
      encode(up_primary, bl);
      encode(acting, bl);
      encode(acting_primary, bl);
      // 连同映射保存历史，下一次提案才能接着判断区间是否变化。
      encode(history, bl);
      encode(past_intervals, bl);
      // 回填本条记录的长度，边界止于下一条 PG 键之前。
      ENCODE_FINISH(bl);
    }
    // 外层旧格式已读走 PG 键，只消费剩下的二元组，保留新建条目的默认映射和历史。
    void decode_legacy(ceph::buffer::list::const_iterator& p) {
      using ceph::decode;
      decode(create_epoch, p);
      decode(create_stamp, p);
    }
    // 从带独立结构头的记录恢复单个 PG，迭代器由外层容器继续使用。
    void decode(ceph::buffer::list::const_iterator& p) {
      using ceph::decode;
      // 校验兼容版本和可读长度，格式错误由解码异常向外传递。
      DECODE_START(1, p);
      // 恢复最初的创建版本和时间，重发时沿用原值。
      decode(create_epoch, p);
      decode(create_stamp, p);
      // 还原两套映射，作为下一轮检查新区间的旧值。
      decode(up, p);
      decode(up_primary, p);
      decode(acting, p);
      decode(acting_primary, p);
      // 恢复历史中的版本边界和此前区间，避免从当前映射重新起算。
      decode(history, p);
      decode(past_intervals, p);
      // 检查是否越过记录末尾，并跳过本版本不认识的尾部字段。
      DECODE_FINISH(p);
    }
    void dump(ceph::Formatter *f) const {
      f->dump_unsigned("create_epoch", create_epoch);
      f->dump_stream("create_stamp") << create_stamp;
      f->open_array_section("up");
      for (auto& i : up) {
	f->dump_unsigned("osd", i);
      }
      f->close_section();
      f->dump_int("up_primary", up_primary);
      f->open_array_section("acting");
      for (auto& i : acting) {
	f->dump_unsigned("osd", i);
      }
      f->close_section();
      f->dump_int("acting_primary", up_primary);
      f->dump_object("pg_history", history);
      f->dump_object("past_intervals", past_intervals);
    }
    static std::list<pg_create_info> generate_test_instances() {
      std::list<pg_create_info> o;
      o.emplace_back();
      o.back().create_epoch = 10;
      o.emplace_back();
      o.back().create_epoch = 1;
      o.back().create_stamp = utime_t(2, 3);
      o.back().up = {1, 2, 3};
      o.back().up_primary = 1;
      o.back().acting = {1, 2, 3};
      o.back().acting_primary = 1;
      return o;
    }

    // 旧格式解码按 PG 键默认构造条目，随后从二元组填入创建版本。
    pg_create_info() 
      : create_epoch(0) {}
    // 展开队列时只继承池的创建版本和时间，映射取自稍后计算的下一版 OSDMap。
    pg_create_info(epoch_t e, utime_t t)
      : create_epoch(e),
	create_stamp(t) {
      // NOTE: we don't initialize the other fields here; see
      // OSDMonitor::update_pending_pgs()
    }
  };

  /// pgs we are currently creating
  // 按 PG 标识跟踪已展开的请求，发送消息后仍保留，收到有效回报后由提案移除。
  std::map<pg_t, pg_create_info> pgs;

  // 用一个连续的池内编号范围描述尚未展开为单个 PG 的工作。
  struct pool_create_info {
    // 扫描时取池的 last_change，作为这批 PG 的创建版本。
    epoch_t created;
    // 取本次 OSDMap 增量的修改时间，同批 PG 共用该时间戳。
    utime_t modified;
    // 下一个待展开的池内 PG 编号，新池从零开始。
    uint64_t start = 0;
    // 以入队时的 pg_num 为排他上界，最后一个有效编号为 pg_num - 1。
    uint64_t end = 0;
    // 仅判断队列范围是否耗尽，已展开的 PG 仍可能在等待 OSD 回报。
    bool done() const {
      return start >= end;
    }
    // 队列值按固定顺序编码，是否含队列由外层版本标识。
    void encode(ceph::buffer::list& bl) const {
      using ceph::encode;
      // 先写入后续每个 PG 都要继承的创建信息。
      encode(created, bl);
      encode(modified, bl);
      // 保存剩余范围的两个端点，读回后从 start 继续展开。
      encode(start, bl);
      encode(end, bl);
    }
    // 外层已读出池编号，这里恢复该池的创建信息和剩余范围。
    void decode(ceph::buffer::list::const_iterator& p) {
      using ceph::decode;
      // 保留原提案的版本和时间，避免恢复时改用当前值。
      decode(created, p);
      decode(modified, p);
      // 按写入顺序恢复左闭右开的编号区间。
      decode(start, p);
      decode(end, p);
    }
  };

  /// queue of pgs we still need to create (poolid -> <created, set of ps>)
  // 按池编号排序，update_pending_pgs 每次展开首项的整个剩余范围后将其移除。
  std::map<int64_t,pool_create_info> queue;

  /// pools that exist in the osdmap for which at least one pg has been created
  // 扫描去重用的池编号集合，入队时就登记，因此即使尚无 PG 创建回报也可能命中。
  std::set<int64_t> created_pools;

  // 供 encode_pending 判断池是否仍需保留 CREATING 标志。
  bool still_creating_pool(int64_t poolid) {
    // 任一已展开的 PG 属于该池，就还有创建请求未收尾。
    for (auto& i : pgs) {
      if (i.first.pool() == poolid) {
	return true;
      }
    }
    // 即使尚未展开出首个 PG，池的队列项也足以阻止清除标志。
    if (queue.count(poolid)) {
      return true;
    }
    // 两处都没有待办项，扫描去重集合中的记录不影响此判断。
    return false;
  }
  // 将通过扫描筛选的新池登记一次，稍后再按池内编号逐个生成 PG 条目。
  void create_pool(int64_t poolid, uint32_t pg_num,
		   epoch_t created, utime_t modified) {
    // 调用方必须先排除已登记的池，重复入队违反此约定。
    ceph_assert(created_pools.count(poolid) == 0);
    // 新队列项的起点默认为零，创建版本和修改时间随整批 PG 传递。
    auto& c = queue[poolid];
    c.created = created;
    c.modified = modified;
    // 覆盖从零到 pg_num 之前的全部池内编号。
    c.end = pg_num;
    // 立即登记，防止同一轮扫描现有池和增量池时重复排队。
    created_pools.insert(poolid);
  }
  // 池被删除时同时撤销已展开的请求、扫描记录和未展开的队列项。
  unsigned remove_pool(int64_t removed_pool) {
    // 返回值只统计从 pgs 移除的条目，先记下删除前的总数。
    const unsigned total = pgs.size();
    // pg_t 先按池再按编号排序，以本池和下一池的零号键界定删除范围。
    auto first = pgs.lower_bound(pg_t{0, (uint64_t)removed_pool});
    auto last = pgs.lower_bound(pg_t{0, (uint64_t)removed_pool + 1});
    // 区间右端不参与删除，本池没有条目时两个迭代器相等。
    pgs.erase(first, last);
    // 即使没有已展开的请求，也要清除池级记录，防止随后再展开已删除的池。
    created_pools.erase(removed_pool);
    queue.erase(removed_pool);
    return total - pgs.size();
  }
  // 将整份创建进度写入缓冲区，由 encode_pending 在同一事务中另存到 creating 键。
  void encode(ceph::buffer::list& bl, uint64_t features) const {
    // 第三版支持逐 PG 保存映射及历史，较旧的监视器仍使用第二版的二元组。
    unsigned v = 3;
    if (!HAVE_FEATURE(features, SERVER_OCTOPUS)) {
      v = 2;
    }
    // 结构版本描述存储布局，与 OSDMap 的版本号分别记录。
    ENCODE_START(v, 1, bl);
    // 先保存扫描边界，恢复后据此过滤没有新变化的池。
    encode(last_scan_epoch, bl);
    // 向每个 PG 传递同一组特性，确保记录布局与外层版本一致。
    encode(pgs, bl, features);
    // 分别保留已登记的池和待展开的范围，避免恢复后重复排队或遗漏工作。
    encode(created_pools, bl);
    encode(queue, bl);
    // 回填整份创建进度的编码长度。
    ENCODE_FINISH(bl);
  }
  // update_from_paxos 在创建进度锁内读回快照，按存储版本选择逐 PG 的解码方式。
  void decode(ceph::buffer::list::const_iterator& bl) {
    // 先检查兼容版本和结构长度，解码异常向调用方传播，本函数不回滚已写入的字段。
    DECODE_START(3, bl);
    // 恢复上次扫描所依据的 OSDMap 版本。
    decode(last_scan_epoch, bl);
    // 第三版起每个值都有结构头，可交给通用映射解码器逐项还原。
    if (struct_v >= 3) {
      decode(pgs, bl);
    } else {
      // legacy pg encoding
      // 清除旧条目，避免同名 PG 沿用本次二元组中没有的映射和历史。
      pgs.clear();
      uint32_t num;
      // 旧映射以条目数开头，逐项消费键和二元组才能定位后面的池集合。
      decode(num, bl);
      while (num--) {
	pg_t pgid;
	// 先按键定位新条目，再只读创建版本和时间，历史留待后续提案初始化。
	decode(pgid, bl);
	pgs[pgid].decode_legacy(bl);
      }
    }
    // 所有版本都保存扫描去重集合，不能仅由尚未完成的 PG 反推。
    decode(created_pools, bl);
    // 第二版才加入队列，读取第一版时不会覆盖或清空对象原有的队列。
    if (struct_v >= 2)
      decode(queue, bl);
    // 校验读取位置，跳过兼容版本追加的未知尾部。
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("last_scan_epoch", last_scan_epoch);
    f->open_array_section("creating_pgs");
    for (auto& pg : pgs) {
      f->open_object_section("pg");
      f->dump_stream("pgid") << pg.first;
      f->dump_object("pg_create_info", pg.second);
      f->close_section();
    }
    f->close_section();
    f->open_array_section("queue");
    for (auto& p : queue) {
      f->open_object_section("pool");
      f->dump_unsigned("pool", p.first);
      f->dump_unsigned("created", p.second.created);
      f->dump_stream("modified") << p.second.modified;
      f->dump_unsigned("ps_start", p.second.start);
      f->dump_unsigned("ps_end", p.second.end);
      f->close_section();
    }
    f->close_section();
    f->open_array_section("created_pools");
    for (auto pool : created_pools) {
      f->dump_unsigned("pool", pool);
    }
    f->close_section();
  }
  static std::list<creating_pgs_t> generate_test_instances() {
    std::list<creating_pgs_t> o;
    auto c = creating_pgs_t{};
    c.last_scan_epoch = 17;
    c.pgs.emplace(pg_t{42, 2}, pg_create_info(31, utime_t{891, 113}));
    c.pgs.emplace(pg_t{44, 2}, pg_create_info(31, utime_t{891, 113}));
    c.created_pools = {0, 1};
    o.push_back(c);
    c = creating_pgs_t{};
    c.last_scan_epoch = 18;
    c.pgs.emplace(pg_t{42, 3}, pg_create_info(31, utime_t{891, 113}));
    c.created_pools = {};
    o.push_back(c);
    return o;
  }
};
// 单个 PG 和外层快照都依赖特性选择编码，池队列项则始终使用固定布局。
WRITE_CLASS_ENCODER_FEATURES(creating_pgs_t::pg_create_info)
WRITE_CLASS_ENCODER(creating_pgs_t::pool_create_info)
WRITE_CLASS_ENCODER_FEATURES(creating_pgs_t)
