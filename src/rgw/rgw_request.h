// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_common.h"
#include "rgw_acl.h"
#include "driver/rados/rgw_user.h"
#include "rgw_op.h"

#include "common/QueueRing.h"

#include <atomic>

// 前端用这个轻量对象关联请求编号和处理期间可见的指针。
struct RGWRequest
{
  // Asio 前端向驱动领取编号，分发时再生成区域内唯一的请求标识。
  uint64_t id;
  // 由显式调用 init_state 的路径绑定，流式入口另在栈上维护状态。
  req_state *s;
  // 流式入口调度通过后才记录操作，处理器回收操作后不可再解引用。
  RGWOp *op;

  // 创建请求时尚未关联状态或选定操作。
  explicit RGWRequest(uint64_t id) : id(id), s(NULL), op(NULL) {}

  // 允许通过基类销毁派生请求，两个借用指针都不在这里释放。
  virtual ~RGWRequest() {}

  // 库前端可绑定自身维护的状态，其生存期须覆盖后续访问。
  void init_state(req_state *_s) {
    s = _s;
  }
}; /* RGWRequest */

struct RGWLoadGenRequest : public RGWRequest {
	std::string method;
	std::string resource;
	int content_length;
	std::atomic<bool>* fail_flag = nullptr;

RGWLoadGenRequest(uint64_t req_id, const std::string& _m, const std::string& _r, int _cl,
		std::atomic<bool> *ff)
	: RGWRequest(req_id), method(_m), resource(_r), content_length(_cl),
		fail_flag(ff) {}
};
