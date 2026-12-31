// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "common/dout.h"
#include "common/errno.h"
#include "rgw_realm_watcher.h"
#include "rgw_zone.h"
#include "driver/rados/config/store.h"

#include "impl.h"

namespace rgw::rados {

// realm oids
// 名称索引以领域名为键，值中保存稳定的领域 ID。
constexpr std::string_view realm_names_oid_prefix = "realms_names.";
// 领域正文和控制对象共用前缀，随后拼接领域 ID。
constexpr std::string_view realm_info_oid_prefix = "realms.";
// 控制对象多出这个后缀，供网关订阅配置通知。
constexpr std::string_view realm_control_oid_suffix = ".control";
// 未指定默认领域对象名时使用此固定名称。
constexpr std::string_view default_realm_info_oid = "default.realm";

// 按 ID 定位保存当前阶段和领域代次的正文。
static std::string realm_info_oid(std::string_view realm_id)
{
  return string_cat_reserve(realm_info_oid_prefix, realm_id);
}
// 形参虽名为 realm_id，调用处实际传入领域名称来构造反查键。
static std::string realm_name_oid(std::string_view realm_id)
{
  return string_cat_reserve(realm_names_oid_prefix, realm_id);
}
// 控制对象按 ID 寻址，领域改名无需迁移通知目标。
static std::string realm_control_oid(std::string_view realm_id)
{
  return string_cat_reserve(realm_info_oid_prefix, realm_id,
                            realm_control_oid_suffix);
}
// 默认领域指针使用配置指定的完整对象名，配置为空时回退到内置值。
static std::string default_realm_oid(const ceph::common::ConfigProxy& conf)
{
  return std::string{name_or_default(conf->rgw_default_realm_info_oid,
                                     default_realm_info_oid)};
}


// 将选定领域的 ID 保存为默认入口。
int RadosConfigStore::write_default_realm_id(const DoutPrefixProvider* dpp,
                                             optional_yield y, bool exclusive,
                                             std::string_view realm_id)
{
  const auto& pool = impl->realm_pool;
  // 在领域池中定位唯一的默认选择记录。
  const auto oid = default_realm_oid(dpp->get_cct()->_conf);
  // 独占模式避免覆盖已选定的默认领域。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;

  RGWDefaultSystemMetaObjInfo default_info;
  // 默认记录仅引用领域 ID，不复制名称或当前阶段。
  default_info.default_id = realm_id;

  // 不带旧版本条件写入，也不在这里验证目标领域是否存在。
  return impl->write(dpp, y, pool, oid, create, default_info, nullptr);
}

// 只解析默认领域 ID，调用方可据此查找该领域的默认区域或区域组。
int RadosConfigStore::read_default_realm_id(const DoutPrefixProvider* dpp,
                                            optional_yield y,
                                            std::string& realm_id)
{
  const auto& pool = impl->realm_pool;
  // 与设置默认领域时使用相同的配置键。
  const auto oid = default_realm_oid(dpp->get_cct()->_conf);

  RGWDefaultSystemMetaObjInfo default_info;
  // 将默认记录读入临时对象，避免失败时覆盖调用方的 ID。
  int r = impl->read(dpp, y, pool, oid, default_info, nullptr);
  // 仅在解码成功后交出保存的 ID。
  if (r >= 0) {
    realm_id = default_info.default_id;
  }
  return r;
}

// 撤销默认选择，保留领域正文、名称映射和控制对象。
int RadosConfigStore::delete_default_realm_id(const DoutPrefixProvider* dpp,
                                              optional_yield y)
{
  const auto& pool = impl->realm_pool;
  // 从配置解析待删的默认入口，不按领域 ID 删除正文。
  const auto oid = default_realm_oid(dpp->get_cct()->_conf);

  // 删除不校验原来指向哪个领域，缺失错误也直接返回。
  return impl->remove(dpp, y, pool, oid, nullptr);
}


// 将后续修改绑定到取得的领域身份和正文版本。
class RadosRealmWriter : public sal::RealmWriter {
  // 借用配置存储实现，使用写入器期间必须保留其所属存储。
  ConfigImpl* impl;
  // 跟踪领域正文的版本，名称和控制对象不共享这项检查。
  RGWObjVersionTracker objv;
  // 保存稳定 ID，删除时无需调用方再次传入领域信息。
  std::string realm_id;
  // 记录当前名称，成功改名后随之更新。
  std::string realm_name;
 public:
  // 接管版本状态并复制两个字符串视图，避免依赖读入缓冲区的寿命。
  RadosRealmWriter(ConfigImpl* impl, RGWObjVersionTracker objv,
                   std::string_view realm_id, std::string_view realm_name)
    : impl(impl), objv(std::move(objv)),
      realm_id(realm_id), realm_name(realm_name)
  {
  }

  // 在保留领域身份的前提下更新当前阶段等字段。
  int write(const DoutPrefixProvider* dpp, optional_yield y,
            const RGWRealm& info) override
  {
    // 拒绝更换 ID 或绕过改名流程修改名称，否则会与名称索引脱节。
    if (realm_id != info.get_id() || realm_name != info.get_name()) {
      return -EINVAL; // can't modify realm id or name directly
    }

    const auto& pool = impl->realm_pool;
    // 以不变的 ID 寻址，改动不触及控制对象。
    const auto info_oid = realm_info_oid(info.get_id());
    // 要求正文存在并附上版本条件，成功后底层更新写入器持有的版本。
    return impl->write(dpp, y, pool, info_oid, Create::MustExist, info, &objv);
  }

  // 保持领域 ID 不变，依次建立新索引、改正文、清理旧索引。
  int rename(const DoutPrefixProvider* dpp, optional_yield y,
             RGWRealm& info, std::string_view new_name) override
  {
    // 传入的必须是写入器所对应的原领域和原名。
    if (realm_id != info.get_id() || realm_name != info.get_name()) {
      return -EINVAL; // can't modify realm id or name directly
    }
    // 空名无法作为有效的领域查找入口。
    if (new_name.empty()) {
      ldpp_dout(dpp, 0) << "realm cannot have an empty name" << dendl;
      return -EINVAL;
    }

    const auto& pool = impl->realm_pool;
    // 新旧映射指向同一 ID，先算出旧键以免随后改名丢失它。
    const auto name = RGWNameToId{info.get_id()};
    const auto info_oid = realm_info_oid(info.get_id());
    const auto old_oid = realm_name_oid(info.get_name());
    const auto new_oid = realm_name_oid(new_name);

    // link the new name
    RGWObjVersionTracker new_objv;
    // 新索引单独生成版本，供正文写失败时有条件地撤销。
    new_objv.generate_new_write_ver(dpp->get_cct());
    // 独占占用新名称，同名已存在时不会覆盖原映射。
    int r = impl->write(dpp, y, pool, new_oid, Create::MustNotExist,
                        name, &new_objv);
    // 未拿到新名称就返回，此时尚未改动传入的领域。
    if (r < 0) {
      return r;
    }

    // write the info with updated name
    // 先修改调用方的内存对象，后续写失败也不会把名称改回去。
    info.set_name(std::string{new_name});
    // 两个名称此时都可能可查，正文更新须通过原版本检查。
    r = impl->write(dpp, y, pool, info_oid, Create::MustExist, info, &objv);
    // 正文提交失败时保留旧索引和写入器中的原名。
    if (r < 0) {
      // on failure, unlink the new name
      // 尝试只撤销本次建立的映射，清理错误不覆盖正文写错误。
      (void) impl->remove(dpp, y, pool, new_oid, &new_objv);
      return r;
    }

    // unlink the old name
    // 旧索引无条件删除，失败时即使旧名称残留也仍报告改名成功。
    (void) impl->remove(dpp, y, pool, old_oid, nullptr);

    // 将后续身份校验和删除切换到新名称。
    realm_name = new_name;
    return 0;
  }

  // 先按版本删除领域正文，再尽力移除名称和通知入口。
  int remove(const DoutPrefixProvider* dpp, optional_yield y) override
  {
    const auto& pool = impl->realm_pool;
    const auto info_oid = realm_info_oid(realm_id);
    // 用写入器保存的版本防止删除已经更新的领域。
    int r = impl->remove(dpp, y, pool, info_oid, &objv);
    // 正文删除失败就保留两个关联对象。
    if (r < 0) {
      return r;
    }
    const auto name_oid = realm_name_oid(realm_name);
    // 名称清理不检查版本，其失败也不会阻止清理控制对象。
    (void) impl->remove(dpp, y, pool, name_oid, nullptr);
    const auto control_oid = realm_control_oid(realm_id);
    // 删除通知目标后直接返回成功，不连带删除阶段或默认领域记录。
    (void) impl->remove(dpp, y, pool, control_oid, nullptr);
    return 0;
  }
}; // RadosRealmWriter


// 分三次写入领域正文、名称索引与控制对象，失败时按已完成步骤清理。
int RadosConfigStore::create_realm(const DoutPrefixProvider* dpp,
                                   optional_yield y, bool exclusive,
                                   const RGWRealm& info,
                                   std::unique_ptr<sal::RealmWriter>* writer)
{
  // ID 同时决定正文和通知目标，缺失时不能创建。
  if (info.get_id().empty()) {
    ldpp_dout(dpp, 0) << "realm cannot have an empty id" << dendl;
    return -EINVAL;
  }
  // 创建领域必须同时提供可供反查的名称。
  if (info.get_name().empty()) {
    ldpp_dout(dpp, 0) << "realm cannot have an empty name" << dendl;
    return -EINVAL;
  }

  const auto& pool = impl->realm_pool;
  // 独占要求分别作用于正文和名称，控制对象允许已存在。
  const auto create = exclusive ? Create::MustNotExist : Create::MayExist;

  // write the realm info
  const auto info_oid = realm_info_oid(info.get_id());
  RGWObjVersionTracker objv;
  // 记录本次正文写入的版本，供回滚或交给后续写入器。
  objv.generate_new_write_ver(dpp->get_cct());

  // 正文先写，成功后才对外建立按名称查找的入口。
  int r = impl->write(dpp, y, pool, info_oid, create, info, &objv);
  // 首步失败无需撤销名称或控制对象。
  if (r < 0) {
    return r;
  }

  // write the realm name
  const auto name_oid = realm_name_oid(info.get_name());
  // 名称对象只保存 ID，读取完整领域仍需访问正文。
  const auto name = RGWNameToId{info.get_id()};
  RGWObjVersionTracker name_objv;
  // 单独标记名称对象的写版本，以便控制对象创建失败时清理。
  name_objv.generate_new_write_ver(dpp->get_cct());

  // 发布名称映射，此时正文已可按 ID 读取。
  r = impl->write(dpp, y, pool, name_oid, create, name, &name_objv);
  // 映射失败时保留该错误，即使补偿删除也失败。
  if (r < 0) {
    // 按本次版本尝试删除正文，非独占覆盖时不会恢复先前的内容。
    (void) impl->remove(dpp, y, pool, info_oid, &objv);
    return r;
  }

  // create control object for watch/notify
  // 以领域 ID 建立固定通知目标，通知载荷随后由 notify 单独发送。
  const auto control_oid = realm_control_oid(info.get_id());
  bufferlist empty_bl;
  // 控制对象允许已存在，写入空内容即可供监听使用。
  r = impl->write(dpp, y, pool, control_oid, Create::MayExist,
                  empty_bl, nullptr);
  // 最后一步失败时按相反顺序撤销前两次写入。
  if (r < 0) {
    // 限定名称版本，避免无条件删除后来被改写的映射。
    (void) impl->remove(dpp, y, pool, name_oid, &name_objv);
    // 即使名称清理失败仍尝试删除本次正文，最终上报控制对象写错误。
    (void) impl->remove(dpp, y, pool, info_oid, &objv);
    return r;
  }

  // 三步都成功后才按需交出绑定正文版本的写入器。
  if (writer) {
    *writer = std::make_unique<RadosRealmWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 按稳定 ID 直接读取领域及其正文版本。
int RadosConfigStore::read_realm_by_id(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       std::string_view realm_id,
                                       RGWRealm& info,
                                       std::unique_ptr<sal::RealmWriter>* writer)
{
  const auto& pool = impl->realm_pool;
  // 跳过名称和默认入口，直接定位领域正文。
  const auto info_oid = realm_info_oid(realm_id);
  RGWObjVersionTracker objv;
  // 同一次读取取得当前阶段信息和后续条件写所需的版本。
  int r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 正文不可读时不创建写入器。
  if (r < 0) {
    return r;
  }

  // 需要修改时把读版本和正文身份一起移交给调用方。
  if (writer) {
    *writer = std::make_unique<RadosRealmWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 先解析领域名，再按找到的 ID 读取领域正文。
int RadosConfigStore::read_realm_by_name(const DoutPrefixProvider* dpp,
                                         optional_yield y,
                                         std::string_view realm_name,
                                         RGWRealm& info,
                                         std::unique_ptr<sal::RealmWriter>* writer)
{
  const auto& pool = impl->realm_pool;

  // look up realm id by name
  RGWNameToId name;
  const auto name_oid = realm_name_oid(realm_name);
  // 这里只需要映射值，不把名称对象的版本用于正文更新。
  int r = impl->read(dpp, y, pool, name_oid, name, nullptr);
  // 入口缺失或损坏时不再尝试读取正文。
  if (r < 0) {
    return r;
  }

  // 第二步使用索引中的 ID，两次读取之间可能发生改名。
  const auto info_oid = realm_info_oid(name.obj_id);
  RGWObjVersionTracker objv;
  // 读取目标正文并单独获取其版本，不复核查找时使用的名称。
  r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 残留索引指向已删除领域时，按正文读取错误返回。
  if (r < 0) {
    return r;
  }

  // 写入器绑定正文里的名称，可能与查询时使用的旧名称不同。
  if (writer) {
    *writer = std::make_unique<RadosRealmWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 未显式指定领域时，沿默认记录读取对应的领域及可选写入器。
int RadosConfigStore::read_default_realm(const DoutPrefixProvider* dpp,
                                         optional_yield y,
                                         RGWRealm& info,
                                         std::unique_ptr<sal::RealmWriter>* writer)
{
  const auto& pool = impl->realm_pool;

  // read default realm id
  RGWDefaultSystemMetaObjInfo default_info;
  const auto default_oid = default_realm_oid(dpp->get_cct()->_conf);
  // 先解码全局默认入口，不给它附加正文的版本跟踪器。
  int r = impl->read(dpp, y, pool, default_oid, default_info, nullptr);
  // 缺少默认记录时直接返回，由调用方决定是否允许无领域运行。
  if (r < 0) {
    return r;
  }

  // 用刚取得的 ID 选定目标，后续默认选择变化不会重定向这次读。
  const auto info_oid = realm_info_oid(default_info.default_id);
  RGWObjVersionTracker objv;
  // 获取目标领域的正文和对象版本。
  r = impl->read(dpp, y, pool, info_oid, info, &objv);
  // 默认记录存在并不保证被引用的领域仍可读取。
  if (r < 0) {
    return r;
  }

  // 写入器只对读出的领域生效，不锁定默认选择。
  if (writer) {
    *writer = std::make_unique<RadosRealmWriter>(
        impl.get(), std::move(objv), info.get_id(), info.get_name());
  }
  return 0;
}

// 仅做名称到 ID 的反查，不验证对应领域正文。
int RadosConfigStore::read_realm_id(const DoutPrefixProvider* dpp,
                                    optional_yield y,
                                    std::string_view realm_name,
                                    std::string& realm_id)
{
  const auto& pool = impl->realm_pool;
  RGWNameToId name;

  // look up realm id by name
  const auto name_oid = realm_name_oid(realm_name);
  // 读取轻量映射即可，不获取用于修改正文的版本。
  int r = impl->read(dpp, y, pool, name_oid, name, nullptr);
  // 映射不可读时保留调用方原有的输出。
  if (r < 0) {
    return r;
  }
  // 成功后将索引内的 ID 移交给调用方。
  realm_id = std::move(name.obj_id);
  return 0;
}

// 将阶段推送与网关重载按消费顺序编码到同一条领域通知。
int RadosConfigStore::realm_notify_new_period(const DoutPrefixProvider* dpp,
                                              optional_yield y,
                                              const RGWPeriod& period)
{
  const auto& pool = impl->realm_pool;
  // 按阶段所属领域选择控制对象，避免误发到当前默认领域。
  const auto control_oid = realm_control_oid(period.get_realm());

  bufferlist bl;
  using ceph::encode;
  // push the period to dependent zonegroups/zones
  // 首个类型标记让监听器选中阶段推送处理者。
  encode(RGWRealmNotify::ZonesNeedPeriod, bl);
  // 推送处理者须消费这份正文，读位置才会落到下一个事件头。
  encode(period, bl);
  // reload the gateway with the new period
  // 重载只带类型标记，接收方自行调度重新加载。
  encode(RGWRealmNotify::Reload, bl);

  // 超时参数以毫秒计，零值直接传给底层通知接口。
  constexpr uint64_t timeout_ms = 0;
  // 返回通知调用结果，监听端在解码前就能应答，不能据此确认远端已应用配置。
  return impl->notify(dpp, y, pool, control_oid, bl, timeout_ms);
}

// 从名称索引分页列出领域，避免把控制对象当成独立领域。
int RadosConfigStore::list_realm_names(const DoutPrefixProvider* dpp,
                                       optional_yield y,
                                       const std::string& marker,
                                       std::span<std::string> entries,
                                       sal::ListResult<std::string>& result)
{
  const auto& pool = impl->realm_pool;
  constexpr auto prefix = [] (std::string oid) -> std::string {
      // 不匹配名称前缀时返回空串，让池迭代器跳过该对象。
      if (!oid.starts_with(realm_names_oid_prefix)) {
        return {};
      }
      // 去掉索引前缀即为名称，不再读正文核对映射。
      return oid.substr(realm_names_oid_prefix.size());
    };
  // 结果引用调用方提供的条目空间，下一页由池遍历游标续读。
  return impl->list(dpp, y, pool, marker, prefix, entries, result);
}

} // namespace rgw::rados
