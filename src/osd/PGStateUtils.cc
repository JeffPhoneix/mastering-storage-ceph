// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "PGStateUtils.h"
#include "common/Clock.h"

using ceph::Formatter;

/*------NamedState----*/
// 构造时只采样一次时钟，使退出统计与嵌套记录使用同一个进入时刻。
NamedState::NamedState(PGStateHistory *pgsh, const char *state_name)
  : pgsh(pgsh), state_name(state_name), enter_time(ceph_clock_now()) {
  // 未接入历史记录的状态仍保留名称和进入时刻。
  if(pgsh) {
    // 将本层压入所属 PG 的活动栈，父状态继续计时。
    pgsh->enter(enter_time, state_name);
  }
}

// 状态机销毁本层对象时闭合对应的时间区间。
NamedState::~NamedState() {
  // 只有构造时登记过的状态才配对出栈。
  if(pgsh) {
    pgsh->exit(state_name);
  }
}

/*---------PGStateHistory---------*/
// 同一外层状态下的多次子状态切换共用一组记录。
void PGStateHistory::enter(const utime_t entime, const char* state)
{
  // 首次进入或上一组已归档时才分配，地图版本变化本身不会另起一组。
  if (pi == nullptr) {
    pi = std::make_unique<PGStateInstance>();
  }
  // 新组的首层和已有组的子层都按进入顺序入栈。
  pi->enter_state(entime, state);
}

// 退出顺序由状态对象析构保证，这里直接闭合栈顶，无需按名称搜索。
void PGStateHistory::exit(const char* state) {
  // 每层退出都重新读取 PG 地图版本，后退出的父状态会覆盖子状态留下的版本。
  pi->setepoch(es.get_osdmap_epoch());
  // 用当前时刻补齐栈顶记录并弹出这一层。
  pi->exit_state(ceph_clock_now());
  // 父状态尚在时继续积累记录，最后一层退出才把整组移入环形缓冲区。
  if (pi->empty()) {
    reset();
  }
}

void PGStateHistory::dump(Formatter* f) const {
  f->open_array_section("history");
  for (auto pi = buffer.begin(); pi != buffer.end(); ++pi) {
    f->open_object_section("epochs");
    f->dump_stream("epoch") << (*pi)->this_epoch;
    f->open_array_section("states");
    for (auto she : (*pi)->state_history) {
      f->open_object_section("state");
      f->dump_string("state", std::get<2>(she));
      f->dump_stream("enter") << std::get<0>(she);
      f->dump_stream("exit") << std::get<1>(she);
      f->close_section();
    }
    f->close_section();
    f->close_section();
  }
  f->close_section();
}
