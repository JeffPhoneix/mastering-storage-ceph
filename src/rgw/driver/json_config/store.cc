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

#include <system_error>
#include "include/buffer.h"
#include "common/errno.h"
#include "common/ceph_json.h"
#include "rgw_zone.h"
#include "driver/immutable_config/store.h"
#include "store.h"

namespace rgw::sal {

namespace {

// 汇集单站点配置的三部分，解析函数和工厂各自持有一份独立实例。
struct DecodedConfig {
  // 组内按区域标识登记成员，并按放置目标名关联区域的池映射。
  RGWZoneGroup zonegroup;
  // 本地区域给出各放置目标的桶索引池和各存储类别的数据池。
  RGWZoneParams zone;
  // 周期配置承载配额和限流参数，不参与下面的区域成员校验。
  RGWPeriodConfig period_config;

  // 三个顶层字段都可省略，解码器会把缺失字段置为对应类型的默认值。
  void decode_json(JSONObj *obj)
  {
    // 从根对象读取区域组的成员和放置目标。
    JSONDecoder::decode_json("zonegroup", zonegroup, obj);
    // 单独解码本地区域参数，组内的成员记录不包含完整池映射。
    JSONDecoder::decode_json("zone", zone, obj);
    // 周期级策略与区域组、区域处于同一层级。
    JSONDecoder::decode_json("period_config", period_config, obj);
  }
};

// 同步检查文件能否读出并解码，正常返回时不向调用方传递解码结果。
static void parse_config(const DoutPrefixProvider* dpp, const char* filename)
{
  bufferlist bl;
  std::string errmsg;
  // 将文件内容读入本次调用的缓冲区，另存读取失败的详细原因。
  int r = bl.read_file(filename, &errmsg);
  // 读取失败时保留系统错误码，避免把路径或权限问题归为格式错误。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to read json config file '" << filename
        << "': " << errmsg << dendl;
    // 文件接口返回负错误码，构造系统异常时取其相反数。
    throw std::system_error(-r, std::system_category());
  }

  JSONParser p;
  // 按缓冲区的字节数解析 JSON，语法解析失败就以参数无效终止初始化。
  if (!p.parse(bl.c_str(), bl.length())) {
    ldpp_dout(dpp, 0) << "failed to parse json config file" << dendl;
    throw std::system_error(make_error_code(std::errc::invalid_argument));
  }

  // 此局部对象在函数退出时销毁，文件中的字段不会进入工厂的同名对象。
  DecodedConfig config;
  try {
    // 以解析树根节点调用 DecodedConfig 的字段解码逻辑。
    decode_json_obj(config, &p);
  } catch (const JSONDecoder::err& e) {
    // 字段解码错误的具体原因留在日志中，对外与语法错误使用相同错误码。
    ldpp_dout(dpp, 0) << "failed to decode JSON input: " << e.what() << dendl;
    throw std::system_error(make_error_code(std::errc::invalid_argument));
  }
}

// 就地补齐单区域配置，当前工厂传入的是默认构造的对象。
void sanity_check_config(const DoutPrefixProvider* dpp, DecodedConfig& config)
{
  // 组标识和组名分别补缺，已有其中一项时不会用它推导另一项。
  if (config.zonegroup.id.empty()) {
    config.zonegroup.id = "default";
  }
  if (config.zonegroup.name.empty()) {
    config.zonegroup.name = "default";
  }
  // 对外使用的名称缺省时沿用上面已补齐的组名。
  if (config.zonegroup.api_name.empty()) {
    config.zonegroup.api_name = config.zonegroup.name;
  }

  // 先确定成员表要用的区域标识，再补齐生成默认池名所需的区域名。
  if (config.zone.id.empty()) {
    config.zone.id = "default";
  }
  if (config.zone.name.empty()) {
    config.zone.name = "default";
  }

  // add default placement if it doesn't exist
  rgw_pool pool;
  RGWZonePlacementInfo placement;
  // 传入空池对象使标准存储类别具有可补名的数据池，空指针则保留原压缩设置。
  placement.storage_classes.set_storage_class(
      RGW_STORAGE_CLASS_STANDARD, &pool, nullptr);
  // 同名映射已存在时保留整项，不向其中追加标准存储类别。
  config.zone.placement_pools.emplace("default-placement",
                                      std::move(placement));

  // 单区域初始化没有传入其他区域已占用的池名。
  std::set<rgw_pool> pools;
  // 分别补齐桶索引池和对象数据池等名称，此处既不写正文也不更新桶索引。
  int r = rgw::init_zone_pool_names(dpp, null_yield, pools, config.zone);
  // 若池名初始化返回负值，立即抛出系统异常，不再组装区域组。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "failed to set default zone pool names" << dendl;
    throw std::system_error(-r, std::system_category());
  }

  // verify that config.zonegroup only contains config.zone
  // 这里只能描述一个本地区域，多个成员会被判为无效参数。
  if (config.zonegroup.zones.size() > 1) {
    ldpp_dout(dpp, 0) << "zonegroup cannot contain multiple zones" << dendl;
    throw std::system_error(make_error_code(std::errc::invalid_argument));
  }

  // 已有唯一成员时逐项核对，任一不符都直接拒绝，不改写成员记录。
  if (config.zonegroup.zones.size() == 1) {
    auto z = config.zonegroup.zones.begin();
    // 先确认用本地区域标识能在成员表中查到这一项。
    if (z->first != config.zone.id) {
      ldpp_dout(dpp, 0) << "zonegroup contains unknown zone id="
          << z->first << dendl;
      throw std::system_error(make_error_code(std::errc::invalid_argument));
    }
    // 表键正确仍需核对成员记录自身保存的标识。
    if (z->second.id != config.zone.id) {
      ldpp_dout(dpp, 0) << "zonegroup contains unknown zone id="
          << z->second.id << dendl;
      throw std::system_error(make_error_code(std::errc::invalid_argument));
    }
    // 同一标识对应的区域名也必须与本地参数一致。
    if (z->second.name != config.zone.name) {
      ldpp_dout(dpp, 0) << "zonegroup contains unknown zone name="
          << z->second.name << dendl;
      throw std::system_error(make_error_code(std::errc::invalid_argument));
    }
    // 已有成员必须被明确指定为主区域，主区域标识留空也会失败。
    if (config.zonegroup.master_zone != config.zone.id) {
      ldpp_dout(dpp, 0) << "zonegroup contains unknown master_zone="
          << config.zonegroup.master_zone << dendl;
      throw std::system_error(make_error_code(std::errc::invalid_argument));
    }
  } else {
    // add the zone to the group
    // 工厂新建的组没有成员，显式将本地区域设为可写的主区域。
    const bool is_master = true;
    const bool read_only = false;
    // 不指定访问端点，也不增删显式同步来源。
    std::list<std::string> endpoints;
    std::list<std::string> sync_from;
    std::list<std::string> sync_from_rm;
    // 这两组参数调整成员声明的支持能力，本次不移除任何能力。
    rgw::zone_features::set enable_features;
    rgw::zone_features::set disable_features;

    // 新成员声明支持当前实现认识的全部区域特性。
    enable_features.insert(rgw::zone_features::supported.begin(),
                           rgw::zone_features::supported.end());

    // 登记成员时也按区域池映射补齐组内目标，保留分层类型、全量来源开关、重定向和索引分片上限的默认值。
    int r = rgw::add_zone_to_group(dpp, config.zonegroup, config.zone,
                                   &is_master, &read_only, endpoints,
                                   nullptr, nullptr, sync_from, sync_from_rm,
                                   nullptr, std::nullopt,
                                   enable_features, disable_features);
    // 加入失败时抛出对应系统异常，工厂不会发布部分填充的组。
    if (r < 0) {
      ldpp_dout(dpp, 0) << "failed to add zone to zonegroup: "
          << cpp_strerror(r) << dendl;
      throw std::system_error(-r, std::system_category());
    }

    // 成员登记成功后，组级只追加默认启用的特性，区别于成员支持的全集。
    config.zonegroup.enabled_features.insert(rgw::zone_features::enabled.begin(),
                                             rgw::zone_features::enabled.end());
  }

  // insert the default placement target if it doesn't exist
  // 组内目标与区域池映射按名称对应，已登记的同名目标保留原设置。
  auto target = RGWZoneGroupPlacementTarget{.name = "default-placement"};
  config.zonegroup.placement_targets.emplace(target.name, target);
  // 仅在默认规则未指定目标时填入名称，保留规则中的存储类别。
  if (config.zonegroup.default_placement.name.empty()) {
    config.zonegroup.default_placement.name = target.name;
  }
}

} // anonymous namespace

// DriverManager 选择 JSON 配置后调用此工厂，初始化异常由上层捕获并转为空指针。
auto create_json_config_store(const DoutPrefixProvider* dpp,
                              const std::string& filename)
    -> std::unique_ptr<ConfigStore>
{
  // 这份配置独立于解析函数内部的临时对象。
  DecodedConfig config;
  // 只传文件路径和日志上下文，解析成功也不会改动上面的配置。
  parse_config(dpp, filename.c_str());
  // 因此这里走空组补成员的路径，文件中解码出的成员不会触发上述一致性检查。
  sanity_check_config(dpp, config);
  // 只读仓库复制补齐后的区域组、区域和默认周期配置，返回后不依赖局部对象。
  return create_immutable_config_store(dpp, config.zonegroup, config.zone,
                                       config.period_config);
}

} // namespace rgw::sal
