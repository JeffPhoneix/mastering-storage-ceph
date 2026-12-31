// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <map>
#include <utility>

#include <seastar/core/semaphore.hh>

namespace crimson::osd {

// Register a turn synchronously, before releasing an upstream ordering stage.
// Different keys proceed independently. Entries live until their last turn is
// released, including turns whose acquisition future has not resumed yet.
// PG 发布交接按 spg_t 排队，客户端限流准入则按对象头排队，两处各自维护队列。
template <typename Key>
class RequestOrderer {
  // 每个键独享一个入口，其他键无需等待本队列交接。
  struct Entry {
    // 唯一许可覆盖取到轮次至调用方完成交接的区间。
    seastar::semaphore sem{1};
    // 用户数同时包括排队者、已获许可但回调尚未执行者和持有者。
    size_t users = 0;
  };
  // 有序表插入其他键不会使在途回调保存的迭代器失效。
  using entries_t = std::map<Key, Entry>;
  // 表属于当前排序器，调用方须让它活到所有轮次归还。
  entries_t entries;

public:
  // 新建时没有任何键占用许可。
  RequestOrderer() = default;
  // 禁止复制带有在途等待的信号量及其计数。
  RequestOrderer(const RequestOrderer&) = delete;
  // 覆盖整个表会使已发出的轮次失去归还位置。
  RequestOrderer &operator=(const RequestOrderer&) = delete;

  // 把释放许可的责任随返回值交给下游，离开作用域也能交接下一位。
  class [[nodiscard("keep the turn until the ordered handoff is complete")]] Turn {
    // 空指针表示已释放或已移交，无需再次扣减人数。
    RequestOrderer *owner;
    // 直接定位登记时的队列，避免释放时重新按键查找。
    typename entries_t::iterator entry;
    // 持有这一份许可期间，同键后继不能通过。
    seastar::semaphore_units<> units;

  public:
    // 成功取到许可才构造轮次，沿用排队前已登记的用户数。
    Turn(RequestOrderer &owner, typename entries_t::iterator entry,
         seastar::semaphore_units<> units)
      : owner(&owner), entry(entry), units(std::move(units)) {}
    // 同一份登记只能有一个归还者。
    Turn(const Turn&) = delete;
    // 移走许可时解除原对象的清理责任。
    Turn(Turn &&other) noexcept
      : owner(std::exchange(other.owner, nullptr)), entry(other.entry),
        units(std::move(other.units)) {}
    // 异常退出也会释放当前轮次。
    ~Turn() { reset(); }

    // PG 查找方调用 with_pg 后即可交接，对象准入方则在同步进入 wait_pg_ready 后交接。
    void reset() {
      // 先置空使显式释放和析构合计只生效一次。
      if (auto *orderer = std::exchange(owner, nullptr)) {
        // 趁信号量所在节点还有效时归还许可。
        units.return_all();
        // 尚有人排队时保留原节点，防止后来的请求新建队列抢先。
        if (--entry->second.users == 0) {
          orderer->entries.erase(entry);
        }
      }
    }
  };

  // 即使 PG 已可见，只要仍有交接未完成，新请求就应入队。
  bool contains(const Key &key) const { return entries.contains(key); }

  // 返回前同步登记顺序，调用方须让取消源和排序器存活到取许可的回调结束。
  seastar::future<Turn> get(const Key &key,
                           seastar::abort_source *abort = nullptr) {
    // 已取消的请求直接携原异常返回，不占队列位置。
    if (abort && abort->abort_requested()) {
      return seastar::make_exception_future<Turn>(
        abort->abort_requested_exception_ptr());
    }
    // 同键复用同一信号量，从首次申请起就能被 contains 观察到。
    auto entry = entries.try_emplace(key).first;
    // 等待前计数，避免上一轮释放时误删当前节点。
    ++entry->second.users;
    // 只有提供取消源的等待才会订阅中止通知。
    auto units = abort ? seastar::get_units(entry->second.sem, 1, *abort)
                       : seastar::get_units(entry->second.sem, 1);
    // 成败都要接管登记，失败路径没有轮次析构替它清理。
    return units.then_wrapped(
      [this, entry, abort](auto result) -> seastar::future<Turn> {
        // 取许可失败时先取出异常，再撤销本次登记。
        if (result.failed()) {
          auto error = result.get_exception();
          // 若这是最后一个等待者，连同空队列一起回收。
          if (--entry->second.users == 0) {
            entries.erase(entry);
          }
          // Preserve the caller's interruption reason rather than exposing
          // the semaphore's generic cancellation exception.
          // 已有明确中断原因时将其传回上层的异常分类逻辑。
          if (abort && abort->abort_requested()) {
            error = abort->abort_requested_exception_ptr();
          }
          return seastar::make_exception_future<Turn>(error);
        }
        // 成功后由轮次接管许可，稍后发生的取消由调用方检查并释放轮次。
        return seastar::make_ready_future<Turn>(
          *this, entry, result.get());
      });
  }
};

}
