// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include <optional>

#include <errno.h>
#include <stdlib.h>
#include <unistd.h>

#include "common/errno.h"
//#include "common/dout.h"

#include "common/async/blocked_completion.h"

#include "rgw_sal.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_sal_rados.h"
#endif
#include "driver/rados/config/store.h"
#include "driver/json_config/store.h"
#ifdef WITH_RADOSGW_RADOS
#include "rgw_d3n_datacache.h"
#endif

#ifdef WITH_RADOSGW_DBSTORE
#include "rgw_sal_dbstore.h"
#include "driver/dbstore/config/store.h"
#endif
#ifdef WITH_RADOSGW_POSIX
#include "driver/posix/rgw_sal_posix.h"
#include "driver/dbstore/config/store.h"
#endif
#ifdef WITH_RADOSGW_D4N
#include "driver/d4n/rgw_sal_d4n.h" 
#endif

#ifdef WITH_RADOSGW_DAOS
#include "driver/daos/rgw_sal_daos.h"
#endif

#define dout_subsys ceph_subsys_rgw
//#define dout_context g_ceph_context

extern "C" {
// 只有编入对应后端时才声明其工厂，运行配置需与编译选项匹配。
#ifdef WITH_RADOSGW_RADOS
extern rgw::sal::Driver* newRadosStore(void* io_context, CephContext* cct);
#endif
#ifdef WITH_RADOSGW_DBSTORE
extern rgw::sal::Driver* newDBStore(CephContext *cct);
#endif
#ifdef WITH_RADOSGW_POSIX
extern rgw::sal::Driver* newPOSIXDriver(CephContext *cct);
#endif
#ifdef WITH_RADOSGW_DAOS
extern rgw::sal::Driver* newDaosStore(CephContext *cct);
#endif
// 过滤器接收下层驱动，调用方以后从最外层进入同一套接口。
extern rgw::sal::Driver* newBaseFilter(rgw::sal::Driver* next);
#ifdef WITH_RADOSGW_D4N
extern rgw::sal::Driver* newD4NFilter(rgw::sal::Driver* next, boost::asio::io_context& io_context, bool admin);
#endif
}


#ifdef WITH_RADOSGW_RADOS
extern std::optional<neorados::RADOS>
make_neorados(
    CephContext* cct,
    boost::asio::io_context& io_context,
    std::optional<std::string> objecter_admin_socket_name);
#endif

// 为网关装配数据驱动，站点配置和配置存储由启动方提供。
rgw::sal::Driver* DriverManager::init_storage_provider(const DoutPrefixProvider* dpp,
						     CephContext* cct,
						     const Config& cfg,
						     boost::asio::io_context& io_context,
						     const rgw::SiteConfig& site_config,
						     bool use_gc_thread,
						     bool use_lc_thread,
					             bool use_restore_thread,
						     bool quota_threads,
						     bool run_sync_thread,
						     bool run_reshard_thread,
						     bool run_notification_thread,
						     bool run_bucket_logging_thread,
						     bool use_cache,
						     bool use_gc,
						     bool background_tasks,
						    optional_yield y, rgw::sal::ConfigStore* cfgstore, bool admin)
{
  // 未匹配到已编译的后端时，底层指针保持为空。
  rgw::sal::Driver* driver{nullptr};

  // 普通 RADOS 从工厂结果直接获取底层实例，随后分别设置元数据缓存、垃圾回收和工作线程开关。
  if (cfg.store_name.compare("rados") == 0) {
    // 先连接集群并启动站点服务，再由驱动构造区域视图，最后完成初始化，任一步返回负值都删除驱动。
#ifdef WITH_RADOSGW_RADOS
    driver = newRadosStore(&io_context, cct);
    RGWRados* rados = static_cast<rgw::sal::RadosStore* >(driver)->getRados();

    if ((*rados).set_use_cache(use_cache)
                .set_use_datacache(false)
                .set_use_gc(use_gc)
                .set_run_gc_thread(use_gc_thread)
                .set_run_lc_thread(use_lc_thread)
		.set_run_restore_thread(use_restore_thread)
                .set_run_quota_threads(quota_threads)
                .set_run_sync_thread(run_sync_thread)
                .set_run_reshard_thread(run_reshard_thread)
                .set_run_notification_thread(run_notification_thread)
                .set_run_bucket_logging_thread(run_bucket_logging_thread)
	              .init_begin(cct, dpp, background_tasks, site_config, cfgstore) < 0) {
      delete driver;
      return nullptr;
    }
    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
    if (rados->init_complete(dpp, y, cfgstore) < 0) {
      delete driver;
      return nullptr;
    }
#endif
  }
  // D3N 先取得异步客户端，失败即返回空，成功才将启用数据缓存的实现与 RadosStore 双向关联。
#ifdef WITH_RADOSGW_RADOS
  else if (cfg.store_name.compare("d3n") == 0) {
    auto neorados = make_neorados(cct, io_context, "RadosStore");
    if (!neorados) {
      return nullptr;
    }
    driver = new rgw::sal::RadosStore(*neorados);
    RGWRados* rados = new D3nRGWDataCache<RGWRados>;
    dynamic_cast<rgw::sal::RadosStore*>(driver)->setRados(rados);
    rados->set_store(static_cast<rgw::sal::RadosStore* >(driver));

    if ((*rados).set_use_cache(use_cache)
                .set_use_datacache(true)
                .set_run_gc_thread(use_gc_thread)
                .set_run_lc_thread(use_lc_thread)
		.set_run_restore_thread(use_restore_thread)
                .set_run_quota_threads(quota_threads)
                .set_run_sync_thread(run_sync_thread)
                .set_run_reshard_thread(run_reshard_thread)
                .set_run_notification_thread(run_notification_thread)
                .set_run_bucket_logging_thread(run_bucket_logging_thread)
	              .init_begin(cct, dpp, background_tasks, site_config, cfgstore) < 0) {
      delete driver;
      return nullptr;
    }
    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
    if (rados->init_complete(dpp, y, cfgstore) < 0) {
      delete driver;
      return nullptr;
    }

    lsubdout(cct, rgw, 1) << "rgw_d3n: rgw_d3n_l1_local_datacache_enabled=" <<
      cct->_conf->rgw_d3n_l1_local_datacache_enabled << dendl;
    lsubdout(cct, rgw, 1) << "rgw_d3n: rgw_d3n_l1_datacache_persistent_path='" <<
      cct->_conf->rgw_d3n_l1_datacache_persistent_path << "'" << dendl;
    lsubdout(cct, rgw, 1) << "rgw_d3n: rgw_d3n_l1_datacache_size=" <<
      cct->_conf->rgw_d3n_l1_datacache_size << dendl;
    lsubdout(cct, rgw, 1) << "rgw_d3n: rgw_d3n_l1_evict_cache_on_start=" <<
      cct->_conf->rgw_d3n_l1_evict_cache_on_start << dendl;
    lsubdout(cct, rgw, 1) << "rgw_d3n: rgw_d3n_l1_fadvise=" <<
      cct->_conf->rgw_d3n_l1_fadvise << dendl;
    lsubdout(cct, rgw, 1) << "rgw_d3n: rgw_d3n_l1_eviction_policy=" <<
      cct->_conf->rgw_d3n_l1_eviction_policy << dendl;
  }
#endif
  // DBStore 在初始化前单独接收生命周期线程开关，失败时释放刚创建的实例。
#ifdef WITH_RADOSGW_DBSTORE
  else if (cfg.store_name.compare("dbstore") == 0) {
    driver = newDBStore(cct);

    if ((*(rgw::sal::DBStore*)driver).set_run_lc_thread(use_lc_thread)
                                    .initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
  }
#endif

  // POSIX 直接走驱动初始化，负返回值阻止后续包装。
#ifdef WITH_RADOSGW_POSIX
  else if (cfg.store_name.compare("posix") == 0) {
    driver = newPOSIXDriver(cct);

    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
  }
#endif

  // DAOS 在完整启动路径先检查工厂返回的指针，再把任意非零初始化结果视为失败。
#ifdef WITH_RADOSGW_DAOS
  else if (cfg.store_name.compare("daos") == 0) {
    driver = newDaosStore(cct);
    if (driver == nullptr) {
      ldpp_dout(dpp, 0) << "newDaosStore() failed!" << dendl;
      return driver;
    }
    int ret = driver->initialize(cct, dpp);
    if (ret != 0) {
      ldpp_dout(dpp, 20) << "ERROR: store->initialize() failed: " << ret << dendl;
      delete driver;
      return nullptr;
    }
  }
#endif
  ldpp_dout(dpp, 20) << "Filter name: " << cfg.filter_name << dendl;

  // 按配置选择包装层，这里没有额外检查下层是否为空。
  if (cfg.filter_name.compare("base") == 0) {
    // 保存下层指针，便于包装失败时分别清理两层。
    rgw::sal::Driver* next = driver;
    // 此后对外暴露过滤器，让它有机会转发或包装下层返回的对象。
    driver = newBaseFilter(next);

    // 包装层初始化失败也不能把已经初始化的下层当作成功结果返回。
    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      delete next;
      return nullptr;
    }
  } 
  // D4N 是独立的过滤器，构造时还要传入事件循环和管理模式，失败同样释放两层。
#ifdef WITH_RADOSGW_D4N 
  else if (cfg.filter_name.compare("d4n") == 0) {
    rgw::sal::Driver* next = driver;
    driver = newD4NFilter(next, io_context, admin);

    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      delete next;
      return nullptr;
    }
  }
#endif

  // 返回最外层入口，调用方仍需检查是否为空。
  return driver;
}

// 为只需基础服务的调用方打开后端，省去完整网关的后台任务装配。
rgw::sal::Driver* DriverManager::init_raw_storage_provider(const DoutPrefixProvider* dpp, CephContext* cct,
							   const Config& cfg, boost::asio::io_context& io_context,
							   const rgw::SiteConfig& site_config, rgw::sal::ConfigStore* cfgstore)
{
  // 原始路径只识别下面明确列出的后端，没有单独的 D3N 分支。
  rgw::sal::Driver* driver = nullptr;
  // RADOS 先绑定上下文并连接集群，原始服务初始化忽略后台任务参数。
  if (cfg.store_name.compare("rados") == 0) {
    // 连接、服务或驱动初始化返回负值时均释放实例，这条路径不调用 init_complete。
#ifdef WITH_RADOSGW_RADOS
    driver = newRadosStore(&io_context, cct);
    RGWRados* rados = static_cast<rgw::sal::RadosStore* >(driver)->getRados();

    rados->set_context(cct);

    if (rados->init_rados() < 0) {
      delete driver;
      return nullptr;
    }

    int ret = rados->init_svc(true, dpp, false, site_config, cfgstore);
    if (ret < 0) {
      ldout(cct, 0) << "ERROR: failed to init services (ret=" << cpp_strerror(-ret) << ")" << dendl;
      delete driver;
      return nullptr;
    }

    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
#endif
  // 原始 DBStore 直接初始化，未编入该后端时显式保留空结果。
  } else if (cfg.store_name.compare("dbstore") == 0) {
#ifdef WITH_RADOSGW_DBSTORE
    driver = newDBStore(cct);

    if ((*(rgw::sal::DBStore*)driver).initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
#else
    driver = nullptr;
#endif
  // POSIX 在原始路径也需要完成驱动初始化才能交给上层。
  } else if (cfg.store_name.compare("posix") == 0) {
#ifdef WITH_RADOSGW_POSIX
    driver = newPOSIXDriver(cct);

    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
#else
    driver = nullptr;
#endif
  // 原始 DAOS 路径直接使用工厂结果，只在初始化返回负值时清理。
  } else if (cfg.store_name.compare("daos") == 0) {
#ifdef WITH_RADOSGW_DAOS
    driver = newDaosStore(cct);

    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      return nullptr;
    }
#else
    driver = nullptr;
#endif
  }

  // 原始路径只包装基础过滤器，配置为 D4N 时不会进入此分支。
  if (cfg.filter_name.compare("base") == 0) {
    // 在覆盖返回指针前保留下层，以便初始化失败时释放。
    rgw::sal::Driver* next = driver;
    driver = newBaseFilter(next);

    // 包装失败时先销毁过滤器，再销毁它引用的驱动。
    if (driver->initialize(cct, dpp) < 0) {
      delete driver;
      delete next;
      return nullptr;
    }
  }

  // 交回原始驱动或包装层，未创建实例时可返回空。
  return driver;
}

// 关闭时从调用方持有的最外层驱动开始收尾。
void DriverManager::close_storage(rgw::sal::Driver* driver)
{
  // 启动失败未取得驱动时也允许走统一清理路径。
  if (!driver)
    return;

  // 先让驱动在成员仍有效时停止服务，再释放实例。
  driver->finalize();

  delete driver;
}

// 将运行配置映射为本次启动要实例化的后端名和过滤器名。
DriverManager::Config DriverManager::get_config(bool admin, CephContext* cct)
{
  // 未匹配的存储类型保留空字符串，后面没有默认后端兜底。
  DriverManager::Config cfg;

  // 独立模式提前选定 POSIX，跳过后面的缓存及过滤器选择。
#ifdef WITH_RADOSGW_STANDALONE
  {
    /* Shortcut the whole thing, and only allow POSIXDriver for Standalone */
    cfg.store_name = "posix";
    return cfg;
  }
#endif /* WITH_RADOSGW_STANDALONE */

  // Get the store backend
  // 此处读取对象数据后端，站点配置的存储类型由另一工厂接收。
  const auto& config_store = g_conf().get_val<std::string>("rgw_backend_store");
  // 非管理模式下，启用本地缓存、块与条带等长且 Beast 支持异步让出时才改选 D3N。
  if (config_store == "rados") {
    // 任一缓存前提不满足都保留普通 RADOS，其他后端也只在编入相应实现时才会选中。
#ifdef WITH_RADOSGW_RADOS
    cfg.store_name = "rados";

    /* Check to see if d3n is configured, but only for non-admin */
    const auto& d3n = g_conf().get_val<bool>("rgw_d3n_l1_local_datacache_enabled");
    if (!admin && d3n) {
      if (g_conf().get_val<Option::size_t>("rgw_max_chunk_size") !=
	  g_conf().get_val<Option::size_t>("rgw_obj_stripe_size")) {
	lsubdout(cct, rgw_datacache, 0) << "rgw_d3n:  WARNING: D3N DataCache disabling (D3N requires that the chunk_size equals stripe_size)" << dendl;
      } else if (!g_conf().get_val<bool>("rgw_beast_enable_async")) {
	lsubdout(cct, rgw_datacache, 0) << "rgw_d3n:  WARNING: D3N DataCache disabling (D3N requires yield context - rgw_beast_enable_async=true)" << dendl;
      } else {
	cfg.store_name = "d3n";
      }
    }
#endif
  }
#ifdef WITH_RADOSGW_DBSTORE
  else if (config_store == "dbstore") {
    cfg.store_name = "dbstore";
  }
#endif
#ifdef WITH_RADOSGW_POSIX
  else if (config_store == "posix") {
    cfg.store_name = "posix";
  }
#endif
#ifdef WITH_RADOSGW_DAOS
  else if (config_store == "daos") {
    cfg.store_name = "daos";
  }
#endif

  // Get the filter
  // 不识别的过滤器配置沿用无过滤器的默认值。
  cfg.filter_name = "none";
  const auto& config_filter = g_conf().get_val<std::string>("rgw_filter");
  // 基础过滤器可独立于具体存储类型选择。
  if (config_filter == "base") {
    cfg.filter_name = "base";
  }
  // 只有编入 D4N 时才把该名称传给后续装配阶段。
#ifdef WITH_RADOSGW_D4N
  else if (config_filter == "d4n") {
    cfg.filter_name= "d4n";
  }
#endif

  return cfg;
}

// 按配置源构造站点配置存储，返回值由启动方独占。
auto DriverManager::create_config_store(const DoutPrefixProvider* dpp,
                                       std::string_view type)
  -> std::unique_ptr<rgw::sal::ConfigStore>
{
  // 后端工厂抛出的标准异常在此统一转为空指针。
  try {
    // 独立模式固定从数据库读取配置，即使对象数据由 POSIX 保存。
#ifdef WITH_RADOSGW_STANDALONE
    { /* For Standalone, only allow DBStore config */
      const auto uri = g_conf().get_val<std::string>("dbstore_config_uri");
      return rgw::dbstore::create_config_store(dpp, uri);
    }
#endif
    // RADOS 配置源直接使用集群实现，数据库和 POSIX 分支都按数据库连接地址打开配置。
#ifdef WITH_RADOSGW_RADOS
    if (type == "rados") {
      return rgw::rados::create_config_store(dpp);
    }
#endif
#ifdef WITH_RADOSGW_DBSTORE
    if (type == "dbstore") {
      const auto uri = g_conf().get_val<std::string>("dbstore_config_uri");
      return rgw::dbstore::create_config_store(dpp, uri);
    }
#endif
#ifdef WITH_RADOSGW_POSIX
    if (type == "posix") {
      const auto uri = g_conf().get_val<std::string>("dbstore_config_uri");
      return rgw::dbstore::create_config_store(dpp, uri);
    }
#endif
    // 其余类型中仅 JSON 会尝试打开配置文件。
    if (type == "json") {
      // 文件名来自网关配置，文件解析交给专用工厂。
      auto filename = g_conf().get_val<std::string>("rgw_json_config");
      return rgw::sal::create_json_config_store(dpp, filename);
    } else {
      // 无法识别或未编入的配置源不会回退到其他存储。
      ldpp_dout(dpp, -1) << "ERROR: unrecognized config store type '"
          << type << "'" << dendl;
      return nullptr;
    }
  } catch (const std::exception& e) {
    ldpp_dout(dpp, -1) << "ERROR: failed to initialize config store '"
        << type << "': " << e.what() << dendl;
  }
  // 异常已记录，由调用方决定如何处理缺失的配置源。
  return nullptr;
}

namespace rgw::sal {
// 将请求范围原地换算为从零开始、包含末字节的区间。
int Object::range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end)
{
  // 负起点表示取末尾若干字节，原来的结束位置不再参与计算。
  if (ofs < 0) {
    // 加上对象字节数，把相对末尾的偏移换成绝对位置。
    ofs += obj_size;
    // 请求的后缀比对象长时从首字节开始。
    if (ofs < 0)
      ofs = 0;
    // 后缀范围始终延伸到对象末尾。
    end = obj_size - 1;
  // 非负起点配负终点表示一直读到末尾。
  } else if (end < 0) {
    end = obj_size - 1;
  }

  // 空对象跳过越界检查，不能仅凭成功返回就认定有字节可读。
  if (obj_size > 0) {
    // 非空对象的起点等于长度时也已经没有可读字节。
    if (ofs >= (off_t)obj_size) {
      return -ERANGE;
    }
    // 只有终点越界时仍保留范围内的部分。
    if (end >= (off_t)obj_size) {
      end = obj_size - 1;
    }
  }
  return 0;
}


std::string_view rgw_restore_status_dump(rgw::sal::RGWRestoreStatus status)
{
  switch (status)
  {
  case RGWRestoreStatus::None:
    return "None";
  case RGWRestoreStatus::RestoreAlreadyInProgress:
    return "RestoreAlreadyInProgress";
  case RGWRestoreStatus::CloudRestored:
    return "CloudRestored";
  case RGWRestoreStatus::RestoreFailed:
    return "RestoreFailed";
  default:
    return "";
  }
}

std::string_view rgw_restore_type_dump(rgw::sal::RGWRestoreType type)
{
  switch (type)
  {
  case RGWRestoreType::None:
    return "None";
  case RGWRestoreType::Temporary:
    return "Temporary";
  case RGWRestoreType::Permanent:
    return "Permanent";
  default:
    return "";
  }
}

} // namespace rgw::sal
