// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <memory>

#include "crimson/common/type_helpers.h"

#include "fwd.h"

namespace crimson::os::seastore::onode {

class Node;
class Super;

/**
 * RootNodeTracker
 *
 * An abstracted tracker to get the root node by Transaction.
 */
// 跟踪已登记的根入口，避免同一事务反复加载同一棵树。
class RootNodeTracker {
 public:
  virtual ~RootNodeTracker() = default;
  // 没有存活的根入口时才允许销毁跟踪器。
  virtual bool is_clean() const = 0;
  // 按后端的隔离规则借助根入口取得强引用，未登记时返回空。
  virtual Ref<Node> get_root(Transaction&) const = 0;
  // 由节点后端决定根对象是否按事务隔离。
  static RootNodeTrackerURef create(bool read_isolated);
 protected:
  RootNodeTracker() = default;
  // 根入口保存跟踪器引用，注册期间不能复制或迁移跟踪器。
  RootNodeTracker(const RootNodeTracker&) = delete;
  RootNodeTracker(RootNodeTracker&&) = delete;
  RootNodeTracker& operator=(const RootNodeTracker&) = delete;
  RootNodeTracker& operator=(RootNodeTracker&&) = delete;
  // 由根入口在构造时登记自身，此刻根节点可能仍在加载。
  virtual void do_track_super(Transaction&, Super&) = 0;
  // 由入口析构时撤销登记，防止后续查找命中悬空地址。
  virtual void do_untrack_super(Transaction&, Super&) = 0;
  friend class Super;
};

/**
 * Super
 *
 * The parent of root node. It contains the relationship between a Transaction
 * and a root node address.
 */
// 根节点持有这个入口，换根时可将入口转交给新根。
class Super {
 public:
  // 独占所有权保证每个入口只在销毁时注销一次。
  using URef = std::unique_ptr<Super>;
  // 跟踪器以对象地址登记入口，转交时只移动持有它的指针。
  Super(const Super&) = delete;
  Super(Super&&) = delete;
  Super& operator=(const Super&) = delete;
  Super& operator=(Super&&) = delete;
  // 释放入口前根必须已经解除反向关联。
  virtual ~Super() {
    assert(tracked_root_node == nullptr);
    // 使用构造时的事务撤销登记，包括尚未挂上根就退出的情况。
    tracker.do_untrack_super(t, *this);
  }

  // 加载节点前先取得当前事务里的根逻辑地址。
  virtual laddr_t get_root_laddr() const = 0;
  // 换根时同步更新事务中的根地址，持久化由外层提交负责。
  virtual void write_root_laddr(context_t, laddr_t) = 0;

  // 只有空入口可以绑定新根，换根前必须先摘除旧根。
  void do_track_root(Node& root) {
    assert(tracked_root_node == nullptr);
    tracked_root_node = &root;
  }
  // 仅允许当前绑定的根解除关联。
  void do_untrack_root(Node& root) {
    assert(tracked_root_node == &root);
    tracked_root_node = nullptr;
  }
  // 已登记且完成绑定后才能解引用根指针。
  Node* get_p_root() const {
    assert(tracked_root_node != nullptr);
    return tracked_root_node;
  }

 protected:
  // 加载时先登记入口，Node::load_root 的回调暂持它，读根成功后再交给根节点。
  Super(Transaction& t, RootNodeTracker& tracker)
      : t{t}, tracker{tracker} {
    tracker.do_track_super(t, *this);
  }

 private:
  // 事务对象地址是隔离模式下的查找键。
  Transaction& t;
  // 跟踪器由树拥有，必须活到入口注销之后。
  RootNodeTracker& tracker;
  // 非拥有指针避免与持有入口的根节点形成引用环。
  Node* tracked_root_node = nullptr;
};

/**
 * RootNodeTrackerIsolated
 *
 * A concrete RootNodeTracker implementation which provides root node isolation
 * between Transactions for Seastore backend.
 */
// 每个事务单独登记入口，防止读取其他事务的节点副本。
class RootNodeTrackerIsolated final : public RootNodeTracker {
 public:
  // 析构时检查所有事务的入口均已注销。
  ~RootNodeTrackerIsolated() override { assert(is_clean()); }
 protected:
  // 仅当最后一个事务入口离开后整棵树才无登记。
  bool is_clean() const override {
    return tracked_supers.empty();
  }
  // 同一事务不能覆盖仍存活的入口。
  void do_track_super(Transaction& t, Super& super) override {
    assert(tracked_supers.find(&t) == tracked_supers.end());
    tracked_supers[&t] = &super;
  }
  // 删除该事务的唯一登记，重复注销会触发断言。
  void do_untrack_super(Transaction& t, Super& super) override {
    [[maybe_unused]] auto removed = tracked_supers.erase(&t);
    assert(removed);
  }
  // 只在指定事务的入口中查根。
  ::Ref<Node> get_root(Transaction& t) const override;
  // 键和值都借用对象地址，登记表不延长两者寿命。
  std::map<Transaction*, Super*> tracked_supers;
};

/**
 * RootNodeTrackerShared
 *
 * A concrete RootNodeTracker implementation which has no isolation between
 * Transactions for Dummy backend.
 */
class RootNodeTrackerShared final : public RootNodeTracker {
 public:
  ~RootNodeTrackerShared() override { assert(is_clean()); }
 protected:
  bool is_clean() const override {
    return tracked_super == nullptr;
  }
  void do_track_super(Transaction&, Super& super) override {
    assert(is_clean());
    tracked_super = &super;
  }
  void do_untrack_super(Transaction&, Super& super) override {
    assert(tracked_super == &super);
    tracked_super = nullptr;
  }
  ::Ref<Node> get_root(Transaction&) const override;
  Super* tracked_super = nullptr;
};

// 按后端读隔离能力选择登记方式，跟踪器由该集合树独占。
inline RootNodeTrackerURef RootNodeTracker::create(bool read_isolated) {
  // SeaStore 要求按事务区分根入口，不能复用其他事务的根。
  if (read_isolated) {
    return RootNodeTrackerURef(new RootNodeTrackerIsolated());
  } else {
    // Dummy 后端只有一个共享入口，查根时忽略事务身份。
    return RootNodeTrackerURef(new RootNodeTrackerShared());
  }
}

}
