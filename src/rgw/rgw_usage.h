// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include <map>

#include "common/Formatter.h"
#include "common/dout.h"
#include "rgw_formats.h"
#include "driver/rados/rgw_user.h"
#include "rgw_sal_fwd.h"


// 用量日志记录请求活动，清理这些记录不会释放对象占用的配额。
class RGWUsage
{
public:
  // 按桶、用户或全局范围分页读取日志，明细与汇总可分别选择。
  static int show(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
		  rgw::sal::User* user , rgw::sal::Bucket* bucket,
		  uint64_t start_epoch, uint64_t end_epoch, bool show_log_entries,
		  bool show_log_sum,
		  std::map<std::string, bool> *categories, RGWFormatterFlusher& flusher);

  // 按起止时间戳裁剪日志，同时传入桶和用户时以桶为准。
  static int trim(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
		  rgw::sal::User* user , rgw::sal::Bucket* bucket,
		  uint64_t start_epoch, uint64_t end_epoch, optional_yield y);

  // 请求驱动清空全局用量日志，返回后端执行结果。
  static int clear(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver, optional_yield y);
};
