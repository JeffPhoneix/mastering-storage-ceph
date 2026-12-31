// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab ft=cpp

#pragma once

#include <string>

// forward declarations
namespace rgw { class SiteConfig; }
namespace rgw::sal {
  class RadosStore;
}
class DoutPrefixProvider;

namespace rgw::bucketlogging {

  // 启动进程内唯一的桶日志提交管理器，重复初始化返回假。
  // initialize the bucket logging commit manager
  bool init(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store,
            const rgw::SiteConfig& site);

  // 请求后台线程退出并释放管理器，未启动时可直接调用。
  // shutdown the bucket logging commit manager
  void shutdown();

  // 先登记目标日志名与临时对象的对应关系，再向全局清单登记目标清单。
  // 成功仅表示两次清单写入成功，日志对象的提交由后台另行执行。
  int add_commit_target_entry(const DoutPrefixProvider* dpp,
                              rgw::sal::RadosStore* store,
                              const rgw::sal::Bucket* log_bucket,
                              const std::string& prefix,
                              const std::string& obj_name,
                              const std::string& tail_obj_name,
                              const rgw_pool& temp_data_pool,
                              optional_yield y);

int list_pending_commit_objects(const DoutPrefixProvider* dpp,
                                rgw::sal::RadosStore* store,
                                const rgw::sal::Bucket* log_bucket,
                                const std::string& prefix,
                                std::set<std::string>& entries,
                                optional_yield y);

}

