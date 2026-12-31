// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ObjectDispatchSpec.h"
#include "include/Context.h"
#include "librbd/io/ObjectDispatcherInterface.h"

namespace librbd {
namespace io {

// 层回调返回时先检查执行结果，再决定是否继续访问后续层。
void ObjectDispatchSpec::C_Dispatcher::complete(int r) {
  // 负值优先于继续标记，失败后不得再向下发送。
  if (r < 0) {
    // 即使回写方标记了失败会重试，本次描述也沿最终完成链传错并释放。
    finish(r);
    return;
  }

  // 成功时按接管方写入的分派结果推进。
  switch (object_dispatch_spec->dispatch_result) {
  // 当前层已完成自己的前置工作，仍需后续层执行。
  case DISPATCH_RESULT_CONTINUE:
    // 复用当前描述，从已记录层之后重新查找。
    object_dispatch_spec->send();
    break;
  // 当前层已给出最终结果，或分派器已遍历所有层。
  case DISPATCH_RESULT_COMPLETE:
    // 保留回调返回值，交给最终完成链。
    finish(r);
    break;
  // 对象链不接受未设置的结果，也不支持从头重启。
  case DISPATCH_RESULT_INVALID:
  case DISPATCH_RESULT_RESTART:
    // 成功回调违反分派协议时立即终止，避免重复发送。
    ceph_abort();
    break;
  }
}

// 最终通知与释放只在终态执行一次。
void ObjectDispatchSpec::C_Dispatcher::finish(int r) {
  // 先通知完成链入口，包装回调可能只把原始回调投递到工作队列。
  on_finish->complete(r);
  // 内嵌回调随宿主一起销毁，此后不能再访问成员。
  delete object_dispatch_spec;
}

// 初次下发和继续分派共用同一入口。
void ObjectDispatchSpec::send() {
  // 分派器读取描述中的层位置，允许同步完成并释放本对象。
  object_dispatcher->send(this);
}

// 将主动失败统一接入层回调的错误分支。
void ObjectDispatchSpec::fail(int r) {
  // 非负值会进入正常分派判断，不能用于此入口。
  ceph_assert(r < 0);
  // 触发错误收尾，调用方不再持有描述。
  dispatcher_ctx.complete(r);
}

} // namespace io
} // namespace librbd
