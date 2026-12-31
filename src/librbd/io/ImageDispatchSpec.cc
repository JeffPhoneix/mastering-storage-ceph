// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/ImageCtx.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"

namespace librbd {
namespace io {

// 根据处理层留下的决定恢复发送、报告失败或释放整笔请求规格。
void ImageDispatchSpec::C_Dispatcher::complete(int r) {
  switch (image_dispatch_spec->dispatch_result) {
  // 重启要求再次访问当前层，起始哨兵不能继续回退。
  case DISPATCH_RESULT_RESTART:
    ceph_assert(image_dispatch_spec->dispatch_layer != 0);
    // 游标减一后再查严格后继，使解除写阻塞的请求能重新检查原层条件。
    image_dispatch_spec->dispatch_layer = static_cast<ImageDispatchLayer>(
      image_dispatch_spec->dispatch_layer - 1);
    // 重启与继续共用错误检查和发送入口。
    [[fallthrough]];
  case DISPATCH_RESULT_CONTINUE:
    // 任何负结果都终止恢复，不能把失败请求继续下传。
    if (r < 0) {
      // bubble dispatch failure through AioCompletion
      // 先转终态，避免完成链回到这里时再次进入失败分支。
      image_dispatch_spec->dispatch_result = DISPATCH_RESULT_COMPLETE;
      // 通过整笔完成对象通知调用方，规格留到完成链回收。
      image_dispatch_spec->fail(r);
      return;
    }

    // 成功恢复时沿用原请求编号与已处理的参数。
    image_dispatch_spec->send();
    break;
  // 终态只回收规格，不再向汇总对象贡献一次结果。
  case DISPATCH_RESULT_COMPLETE:
    finish(r);
    break;
  // 层接手后未指定结果就回调属于协议错误。
  case DISPATCH_RESULT_INVALID:
    ceph_abort();
    break;
  }
}

// 内嵌上下文随所属规格一起释放，不能单独删除。
void ImageDispatchSpec::C_Dispatcher::finish(int r) {
  delete image_dispatch_spec;
}

// 初次发送和异步恢复都由同一镜像调度器驱动。
void ImageDispatchSpec::send() {
  image_dispatcher->send(this);
}

// 预处理或中间层失败时把回调路径切到终态。
void ImageDispatchSpec::fail(int r) {
  dispatch_result = DISPATCH_RESULT_COMPLETE;
  // 交给尚未设定分段数的完成对象处理阻塞和通知。
  aio_comp->fail(r);
}

} // namespace io
} // namespace librbd
