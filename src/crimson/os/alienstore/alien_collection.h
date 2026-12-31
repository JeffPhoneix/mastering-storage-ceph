// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "os/ObjectStore.h"

#include "crimson/os/futurized_collection.h"
#include "crimson/os/futurized_store.h"
#include "alien_store.h"

namespace crimson::os {

// 同一集合标识复用一个包装对象，让多次打开取得的引用共用事务提交锁。
class AlienCollection final : public FuturizedCollection {
public:
  // 传入的句柄必须非空，基类据此保存用于选择工作队列的集合标识。
  AlienCollection(ObjectStore::CollectionHandle ch)
  : FuturizedCollection(ch->cid),
    collection(ch) {}

  // 卸载时已由工作线程断开缓存中的底层句柄，外层引用可以稍后析构。
  ~AlienCollection() {}

  // 独占锁覆盖回调返回的异步操作，事务路径只在锁内等到入队调用返回。
  template <typename Func, typename Result = std::invoke_result_t<Func>>
  seastar::futurize_t<Result> with_lock(Func&& func) {
    // newer versions of Seastar provide two variants of `with_lock`
    //   - generic, friendly towards throwing move constructors of Func,
    //   - specialized for `noexcept`.
    // unfortunately, the former has a limitation: the return value
    // of `Func` must be compatible with `current_exception_as_future()`
    // which boils down to returning `seastar::future<void>`.
    // 要求闭包移动不抛异常，以便锁内任务能返回携带入队状态码的 future。
    static_assert(std::is_nothrow_move_constructible_v<Func>);
    // 由 with_lock 在任务成功或失败后解锁，锁外再等后端提交通知。
    return seastar::with_lock(mutex, std::forward<Func>(func));
  }

private:
  // 保存实际传给 ObjectStore 的句柄，重新打开同名集合时可能被替换。
  ObjectStore::CollectionHandle collection;
  // 这里只用独占模式串行提交，同集合的读请求没有经过这把锁。
  seastar::shared_mutex mutex;
  // 允许适配器取用句柄并在卸载前主动释放它。
  friend AlienStore;
};
}
