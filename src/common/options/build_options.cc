// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "build_options.h"

#include <algorithm>
#include <cstring>

// 以下函数由 y2c.py 按配置文件生成，各自返回一批可移入总表的选项定义。
// 全局定义自带的服务范围直接沿用，允许服务列表为空。
std::vector<Option> get_global_options();
// 管理器和监视器分别提供各自的控制面配置。
std::vector<Option> get_mgr_options();
std::vector<Option> get_mon_options();
// Crimson 和传统 OSD 分开定义选项，汇总时共用 osd 服务名。
std::vector<Option> get_crimson_options();
std::vector<Option> get_osd_options();
// 对象网关的配置单独成组，供汇总时补齐网关服务名。
std::vector<Option> get_rgw_options();
// 块设备客户端、镜像守护进程和不可变对象缓存各有独立的服务归属。
std::vector<Option> get_rbd_options();
std::vector<Option> get_rbd_mirror_options();
std::vector<Option> get_immutable_object_cache_options();
// 文件系统的元数据服务、客户端和镜像进程分别提供配置定义。
std::vector<Option> get_mds_options();
std::vector<Option> get_mds_client_options();
std::vector<Option> get_cephfs_mirror_options();
std::vector<Option> get_ceph_exporter_options();

// 在初始化 ceph_options 时汇总各组定义，供 md_config_t 按名称建立引用索引。
std::vector<Option> build_options()
{
  // 直接用全局表作起点，避免给跨服务选项统一追加某个服务名。
  std::vector<Option> result = get_global_options();

  // 每次同步消耗一组临时定义，引用捕获让各组按调用顺序追加到同一张表。
  auto ingest = [&result](std::vector<Option>&& options, const char* svc) {
    // 逐项保留生成时声明的全部服务，只补当前组缺少的归属。
    for (auto &o : options) {
      // 空列表也满足条件，已有任一匹配项就跳过追加。
      if (std::none_of(o.services.begin(), o.services.end(),
                       [svc](const char* known_svc) {
                         // 生成代码和调用点的同名字符串可能地址不同，按内容判等。
                         return std::strcmp(known_svc, svc) == 0;
                       })) {
        // add_service 只保存指针，下面传入的字符串字面量在临时向量销毁后仍有效。
        o.add_service(svc);
      }
      // 无论是否补过服务名都移入总表，重名配置键留给 md_config_t 构造时检查。
      result.push_back(std::move(o));
    }
  };

  // 例如 crimson_cpu_set 未列出服务，在这里归入 osd。
  ingest(get_crimson_options(), "osd");
  // 分别补齐管理器和监视器的服务名，保留选项已声明的其他使用方。
  ingest(get_mgr_options(), "mgr");
  ingest(get_mon_options(), "mon");
  // 传统 OSD 定义继续追加，共用服务名不会合并两组配置键。
  ingest(get_osd_options(), "osd");
  // 网关选项若已声明 rgw，只移入定义。
  ingest(get_rgw_options(), "rgw");
  // 块设备客户端与镜像进程使用不同标签，后者沿用带连字符的服务名。
  ingest(get_rbd_options(), "rbd");
  ingest(get_rbd_mirror_options(), "rbd-mirror");
  // 缓存服务的配置按独立服务名收录。
  ingest(get_immutable_object_cache_options(), "immutable-object-cache");
  // 元数据服务端与客户端分组，客户端的缓存限制不因此归入 mds。
  ingest(get_mds_options(), "mds");
  // client_cache_size 已声明 mds_client，按此拼写匹配可避免重复追加。
  ingest(get_mds_client_options(), "mds_client");
  // 文件系统镜像与块设备镜像分别标记，便于区分两类镜像选项。
  ingest(get_cephfs_mirror_options(), "cephfs-mirror");
  ingest(get_ceph_exporter_options(), "ceph-exporter");

  // 全部追加完才交给常量表 ceph_options，后续索引引用的元素不会再因追加而搬迁。
  return result;
}
