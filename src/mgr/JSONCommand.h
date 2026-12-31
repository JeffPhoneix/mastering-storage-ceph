// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 John Spray <john.spray@redhat.com>
 * Copyright (C) 2026 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#ifndef MGR_JSON_COMMAND_H_
#define MGR_JSON_COMMAND_H_

#include "MgrContext.h"
#include "common/ceph_json.h"

// Mgr 初始化时用它向 MON 异步查询元数据或键名，在等待端解析回包。
class JSONCommand : public Command
{
public:
  // 仅在 wait 返回且 r 为零后读取，数组形状和各字段类型仍由调用方检查。
  ceph_json::value json_result;

  // 把 MON 命令完成和本地 JSON 解析的结果合并到继承的 r 中。
  void wait() override
  {
    // 先等 MonClient 完成通知并取得返回码，此后才能消费输出缓冲区。
    Command::wait();

    // 保留命令本身的非零返回码，避免解析错误掩盖原始失败。
    if (0 != r) {
      return;
    }

    // 解析承载数据的 outbl，另一路 outs 保存命令的文字说明。
    if (!ceph_json::parse(outbl, json_result)) {
	// 即使 MON 报告成功，无法解析的正文也要让上层的成功检查失败。
	r = -EINVAL;
    }
  }
};

#endif
