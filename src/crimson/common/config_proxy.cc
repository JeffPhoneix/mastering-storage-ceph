// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "config_proxy.h"

#include <filesystem>

#include "crimson/common/buffer_io.h"

namespace crimson::common {

// 只在零号分片构造配置实现，其余代理等待启动阶段分发。
ConfigProxy::ConfigProxy(const EntityName& name, std::string_view cluster)
{
  // 其他分片此时还没有可访问的配置快照。
  if (seastar::this_shard_id() != 0) {
    return;
  }
  // set the initial value on CPU#0
  // 在所属分片创建共享快照，让后续更新能定位写入方。
  values.reset(seastar::make_lw_shared<ConfigValues>());
  // 先填入实体和集群身份，供配置项展开变量。
  values.get()->name = name;
  values.get()->cluster = cluster;
  // and the only copy of md_config_impl<> is allocated on CPU#0
  // 唯一的配置实现绑定初值和所属分片的观察者管理器。
  local_config.reset(new md_config_t{*values, obs_mgr, true});
  // 元数据服务的默认密钥环跟随其数据目录。
  if (name.is_mds()) {
    local_config->set_val_default(*values, obs_mgr,
				  "keyring", "$mds_data/keyring");
  // OSD 使用自身数据目录，其他实体保留原有默认值。
  } else if (name.is_osd()) {
    local_config->set_val_default(*values, obs_mgr,
				  "keyring", "$osd_data/keyring");
  }
}

// 把启动期间改过的配置和实现地址分发给其他分片。
seastar::future<> ConfigProxy::start()
{
  // populate values and config to all other shards
  // 尚未持有快照的代理没有可发布的内容。
  if (!values) {
    return seastar::make_ready_future<>();
  }
  // 'values' may have been modified in place (name, cluster) since the
  // ctor and since the owner's cache was last emptied
  // 重建固定地址副本并丢弃按旧身份查出的缓存值。
  local_values = *values;
  invalidate_cache();
  // 等待其余代理都安装初始快照后再报告启动完成。
  return container().invoke_on_others([this](auto& proxy) {
    // 复制跨分片引用，同时把配置实现的非拥有指针交给目标代理。
    return values.copy().then([config=local_config.get(),
			       &proxy](auto foreign_values) {
      // 先释放目标此前持有的引用，再安装新快照。
      proxy.values.reset();
      proxy.values = std::move(foreign_values);
      // 刷新本地副本和实现入口，清空旧缓存后才能按新配置读值。
      proxy.local_values = *proxy.values;
      proxy.remote_config = config;
      proxy.invalidate_cache();
      return seastar::make_ready_future<>();
    });
  });
}

void ConfigProxy::show_config(ceph::Formatter* f) const {
  get_config().show_config(*values, f);
}

// 按顺序尝试候选配置，首个成功应用的文件结束搜索。
seastar::future<> ConfigProxy::parse_config_files(const std::string& conf_files)
{
  // 空列表交由配置实现解析默认路径，显式列表按守护进程环境展开。
  auto conffile_paths =
    get_config().get_conffile_paths(*values,
                                    conf_files.empty() ? nullptr : conf_files.c_str(),
                                    &std::cerr,
                                    CODE_ENVIRONMENT_DAEMON);
  // 保持路径容器存活，循环中的迭代器会跨越异步读取。
  return seastar::do_with(std::move(conffile_paths), [this] (auto& paths) {
    // 每轮沿用上次推进后的位置，不重复读取失败的候选。
    return seastar::repeat([path=paths.begin(), e=paths.end(), this]() mutable {
      // 候选耗尽也正常结束，完成本身不能证明读到了文件。
      if (path == e) {
        // tried all conffile, none of them works
        return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::yes);
      }
      // 发起读取时就推进路径，失败回调只需决定是否继续。
      return crimson::read_file(*path++).then([this](auto&& buf) {
        // 把文件内容移入变更回调，在快照所属分片上解析副本。
        return do_change([buf=std::move(buf), this](ConfigValues& values) {
          // 按实际读到的字节数解析，返回零后才同步旧式字段。
          if (get_config().parse_buffer(values, obs_mgr,
                                        buf.get(), buf.size(),
                                        &std::cerr) == 0) {
            // 让直接访问配置成员的代码也能看到解析结果。
            get_config().update_legacy_vals(values);
          } else {
            // 解析失败抛出异常，阻止本次副本进入发布阶段。
            throw std::invalid_argument("parse error");
          }
        }).then([] {
          // this one works!
	  // 本轮变更传播成功后不再读取后续路径。
	  return seastar::make_ready_future<seastar::stop_iteration>(
            seastar::stop_iteration::yes);
        });
      }).handle_exception_type([] (const std::filesystem::filesystem_error&) {
        // 文件系统异常允许切换到下一候选。
        return seastar::make_ready_future<seastar::stop_iteration>(
          seastar::stop_iteration::no);
      }).handle_exception_type([] (const std::invalid_argument&) {
        // 无效参数也继续搜索，其他异常类型由外层调用者接收。
        return seastar::make_ready_future<seastar::stop_iteration>(
         seastar::stop_iteration::no);
      });
    });
  });
}

// 进程内各分片代理共用这个服务容器。
ConfigProxy::ShardedConfig ConfigProxy::sharded_conf;
}
