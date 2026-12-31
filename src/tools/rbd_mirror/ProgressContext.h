// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef RBD_MIRROR_PROGRESS_CONTEXT_H
#define RBD_MIRROR_PROGRESS_CONTEXT_H

namespace rbd {
namespace mirror {

// 向镜像引导流程报告当前阶段或复制百分比。
class ProgressContext
{
public:
  // 允许通过接口指针析构具体的进度接收器。
  virtual ~ProgressContext() {}
  // 引导实现先更新描述，默认还请求刷新镜像状态，此处不提交回放位置。
  virtual void update_progress(const std::string &description,
			       bool flush = true) = 0;
};

} // namespace mirror
} // namespace rbd

#endif // RBD_MIRROR_PROGRESS_CONTEXT_H
