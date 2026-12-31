// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "MonSub.h"

// 只检查待发变更，保留着持续订阅也可能返回假。
bool MonSub::have_new() const {
  return !sub_new.empty();
}

// 旧协议按回执确定的单调时间检查续订。
bool MonSub::need_renew() const
{
  // 恰好到达阈值还不触发，等下一次检查。
  return ceph::coarse_mono_clock::now() > renew_after;
}

// 把本次交给发送路径的变更合入可重放记录。
void MonSub::renewed()
{
  // 连续提交多批时保留最早的未确认时间，避免推迟续订。
  if (clock::is_zero(renew_sent)) {
    renew_sent = clock::now();
  }
  // update sub_sent with sub_new
  // 插入不会覆盖同名键，因此新请求的起点和标志优先。
  sub_new.insert(sub_sent.begin(), sub_sent.end());
  // 交换后已发集合包含新旧主题的并集。
  std::swap(sub_new, sub_sent);
  // 清空交换过来的旧表，下一批只携带后续变更。
  sub_new.clear();
}

// 订阅回执只更新续订时间，不代表已经收到映射。
void MonSub::acked(uint32_t interval)
{
  // 缺少发送时间时忽略多余回执。
  if (!clock::is_zero(renew_sent)) {
    // NOTE: this is only needed for legacy (infernalis or older)
    // mons; see MonClient::tick().
    // 从发送时刻起算，往返延迟也计入租期。
    renew_after = renew_sent;
    // 按秒取半个间隔，浮点除法保留奇数秒的一半。
    renew_after += ceph::make_timespan(interval / 2.0);
    // 让下一批请求重新记录首次发送时间。
    renew_sent = clock::zero();
  }
}

// 新会话需要重报订阅，即使旧会话已发过。
bool MonSub::reload()
{
  // 遍历已发项时保留原表，直到下一次发送记账。
  for (auto& [what, sub] : sub_sent) {
    // 同名待发项可能已更改起点，不能用旧记录覆盖。
    if (sub_new.count(what) == 0) {
      sub_new[what] = sub;
    }
  }
  // 即使没有旧记录，也要带上重连前积累的新请求。
  return have_new();
}

// 用消费者报告的版本更新一个主题，优先检查待发项。
void MonSub::got(const std::string& what, version_t have)
{
  // 找到新要求后本轮不再修改同名已发项。
  if (auto i = sub_new.find(what); i != sub_new.end()) {
    auto& sub = i->second;
    // 迟到的低版本不能满足更高的起点。
    if (sub.start <= have) {
      // 其他路径已送达所需版本时，撤下尚未发出的单次请求。
      if (sub.flags & CEPH_SUBSCRIBE_ONETIME) {
        sub_new.erase(i);
      } else {
        // 持续订阅从已收版本的下一版接续。
        sub.start = have + 1;
      }
    }
  // 没有待发变更时才维护旧会话的重放位置。
  } else if (auto i = sub_sent.find(what); i != sub_sent.end()) {
    auto& sub = i->second;
    // 已发记录也要防止重复或乱序来图使起点回退。
    if (sub.start <= have) {
      // 已满足的单次请求无需在下次重连时重放。
      if (sub.flags & CEPH_SUBSCRIBE_ONETIME) {
        sub_sent.erase(i);
      } else {
        // 只更新已发记录，收图本身不会生成新消息。
        sub.start = have + 1;
      }
    }
  }
}

// 登记精确的订阅要求，允许显式回退起点或切换模式。
bool MonSub::want(const std::string& what, version_t start, unsigned flags)
{
  // 待发项的起点和标志都相同时无需重写。
  if (auto sub = sub_new.find(what);
      sub != sub_new.end() &&
      sub->second.start == start &&
      sub->second.flags == flags) {
    return false;
  // 即使待发项不同，命中已发项也会直接返回并保留待发项。
  } else if (auto sub = sub_sent.find(what);
      sub != sub_sent.end() &&
      sub->second.start == start &&
      sub->second.flags == flags) {
	return false;
  } else {
    // 两处都未命中才把起点和标志一起写入待发集合。
    sub_new[what].start = start;
    sub_new[what].flags = flags;
    return true;
  }
}

// 按当前优先记录单调提高起点，避免重复请求较早版本。
bool MonSub::inc_want(const std::string& what, version_t start, unsigned flags)
{
  // 已有待发项时只与它比较，不再参照已发项。
  if (auto sub = sub_new.find(what); sub != sub_new.end()) {
    // 相同起点也拒绝更新，单改标志须走普通登记接口。
    if (sub->second.start >= start) {
      return false;
    } else {
      // 起点前移时同步替换单次或持续订阅标志。
      sub->second.start = start;
      sub->second.flags = flags;
      return true;
    }
  // 无待发项时允许新增主题，已有主题则必须超过已发起点。
  } else if (auto sub = sub_sent.find(what);
             sub == sub_sent.end() || sub->second.start < start) {
    // 单独创建待发项，保留已发记录直到发送记账。
    auto& item = sub_new[what];
    item.start = start;
    item.flags = flags;
    return true;
  } else {
    // 已发起点已覆盖请求，无需再次发送。
    return false;
  }
}

// 停止本地跟踪，调用处没有向监视器发送退订消息。
void MonSub::unwant(const std::string& what)
{
  // 先消除重连时会被重新装载的记录。
  sub_sent.erase(what);
  // 同时移除下一批待发变更。
  sub_new.erase(what);
}
