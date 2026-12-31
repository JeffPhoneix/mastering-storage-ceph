// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_obj_manifest.h"

#include "services/svc_zone.h"
#include "rgw_rados.h"
#include "rgw_bucket.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 写入器在换条带和最终收尾时用累计字节数推进同一个生成器。
int RGWObjManifest::generator::create_next(uint64_t ofs)
{
  // 偏移倒退会使已生成的布局失效，在改动清单前拒绝。
  if (ofs < last_ofs) /* only going forward */
    return -EINVAL;

  // 头部容量由写入准备阶段选定，可能为零。
  uint64_t max_head_size = manifest->get_max_head_size();

  // 正文尚未填满头部时只记录实际占用字节。
  if (ofs < max_head_size) {
    manifest->set_head_size(ofs);
  }

  // 到达边界就开始计算尾条带，即使本次只是以该长度结束对象。
  if (ofs >= max_head_size) {
    // 尾部增长不再改变头部占用。
    manifest->set_head_size(max_head_size);
    // 扣掉头部后按尾条带容量整除，要求规则给出非零容量。
    cur_stripe = (ofs - max_head_size) / rule.stripe_max_size;
    // 后续写入器按尾条带上限切分数据。
    cur_stripe_size = rule.stripe_max_size;

    // 普通对象有头部时零号留给头部，首个尾条带从一开始。
    if (cur_part_id == 0 && max_head_size > 0) {
      cur_stripe++;
    }
  }

  // 记录进度供下次检查，允许以相同偏移收尾。
  last_ofs = ofs;
  // 保存实际数据流长度，压缩时可能不同于计费长度。
  manifest->set_obj_size(ofs);

  // 这里只推导下一写入位置，普通写入还要等尾部写完再提交头对象和桶索引。
  manifest->get_implicit_location(cur_part_id, cur_stripe, ofs, NULL, &cur_obj);

  return 0;
}

// 合并上传段清单，尽量让相邻分段共用一条寻址规则。
int RGWObjManifest::append(const DoutPrefixProvider *dpp, RGWObjManifest& m, const RGWZoneGroup& zonegroup,
                           const RGWZoneParams& zone_params)
{
  // 任一侧已逐条列出位置时，先统一成显式布局。
  if (explicit_objs || m.explicit_objs) {
    return append_explicit(dpp, m, zonegroup, zone_params);
  }

  // 目标还没有规则时直接采用首份清单的布局。
  if (rules.empty()) {
    *this = m;
    return 0;
  }

  string override_prefix;

  // 未指定公共前缀时沿用传入清单的前缀。
  if (prefix.empty()) {
    prefix = m.prefix;
  }

  // 此处只保存前缀差异，后面按每条规则的有效前缀判断能否合并。
  if (prefix != m.prefix) {
    override_prefix = m.prefix;
  }

  map<uint64_t, RGWObjManifestRule>::iterator miter = m.rules.begin();
  // 来源没有可用规则时退回逐条带追加。
  if (miter == m.rules.end()) {
    return append_explicit(dpp, m, zonegroup, zone_params);
  }

  // 按源偏移检查能否延续目标末条规则，遇到首个不兼容处就整体追加余项。
  for (; miter != m.rules.end(); ++miter) {
    // 合并成功时沿用末条规则，不必为每个段新建条目。
    map<uint64_t, RGWObjManifestRule>::reverse_iterator last_rule = rules.rbegin();

    RGWObjManifestRule& rule = last_rule->second;

    // 零表示原先没有固定段长，追加前用已知对象末端封闭该段。
    if (rule.part_size == 0) {
      rule.part_size = obj_size - rule.start_ofs;
    }

    RGWObjManifestRule& next_rule = miter->second;
    // 同样补齐来源段长，这一步会改动传入清单。
    if (!next_rule.part_size) {
      next_rule.part_size = m.obj_size - next_rule.start_ofs;
    }

    // 先以目标公共前缀为准，再检查本段是否另有命名。
    string rule_prefix = prefix;
    if (!rule.override_prefix.empty()) {
      rule_prefix = rule.override_prefix;
    }

    string next_rule_prefix = m.prefix;
    // 来源也要解析覆盖值，避免只比较两个清单的公共前缀。
    if (!next_rule.override_prefix.empty()) {
      next_rule_prefix = next_rule.override_prefix;
    }

    // 段长、条带容量或实际命名不同都会使原规则推导出错误位置。
    if (rule.part_size != next_rule.part_size ||
        rule.stripe_max_size != next_rule.stripe_max_size ||
        rule_prefix != next_rule_prefix) {
      // 与目标公共前缀不同时把来源前缀显式写入后续规则。
      if (next_rule_prefix != prefix) {
        append_rules(m, miter, &next_rule_prefix);
      } else {
        // 空指针表示保留源规则自带的覆盖值。
        append_rules(m, miter, NULL);
      }
      break;
    }

    // 零段长时只按相邻段号推算，避免除零。
    uint64_t expected_part_num = rule.start_part_num + 1;
    // 对固定段长按拼接后的字节距离计算预期段号。
    if (rule.part_size > 0) {
      expected_part_num = rule.start_part_num + (obj_size + next_rule.start_ofs - rule.start_ofs) / rule.part_size;
    }

    // 段号跳跃时保留独立规则，否则可能访问未上传的段。
    if (expected_part_num != next_rule.start_part_num) {
      append_rules(m, miter, NULL);
      break;
    }
  }

  // 即使没有新增规则，拼接后的可寻址范围也必须增长。
  set_obj_size(obj_size + m.obj_size);

  return 0;
}

// 从首个无法合并的位置开始，将剩余规则搬到目标坐标系。
void RGWObjManifest::append_rules(RGWObjManifest& m, map<uint64_t, RGWObjManifestRule>::iterator& miter,
                                  string *override_prefix)
{
  // 消耗调用者传入的迭代器直至来源末尾。
  for (; miter != m.rules.end(); ++miter) {
    // 复制后再平移，避免把目标起点写回源规则。
    RGWObjManifestRule rule = miter->second;
    // 此时目标总长仍是追加前的字节数。
    rule.start_ofs += obj_size;
    // 指定覆盖前缀时它会作用于本轮余下的每条规则。
    if (override_prefix)
      rule.override_prefix = *override_prefix;
    // 映射键与调整后的规则起点保持一致。
    rules[rule.start_ofs] = rule;
  }
}

// 将按规则推算的条带逐一物化为位置和长度。
void RGWObjManifest::convert_to_explicit(const DoutPrefixProvider *dpp, const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params)
{
  // 已显式记录的位置无需再次转换。
  if (explicit_objs) {
    return;
  }
  // 迭代期间仍依赖原规则，全部展开后才能清空。
  obj_iterator iter = obj_begin(dpp);

  // 每轮以条带在整对象中的起点建立一项。
  while (iter != obj_end(dpp)) {
    RGWObjManifestPart& part = objs[iter.get_stripe_ofs()];
    const rgw_obj_select& os = iter.get_location();
    // 先解析实际池和对象名，供尾条带反推逻辑对象。
    const rgw_raw_obj& raw_loc = os.get_raw_obj(zonegroup, zone_params);
    // 隐式条带在各自底层对象内从零开始。
    part.loc_ofs = 0;

    uint64_t ofs = iter.get_stripe_ofs();

    // 零偏移项直接采用清单保存的头对象身份。
    if (ofs == 0) {
      part.loc = obj;
    } else {
      // 其余位置按尾部所属桶还原，跨桶复制时可能不同于头部。
      RGWSI_Tier_RADOS::raw_obj_to_obj(tail_placement.bucket, raw_loc, &part.loc);
    }
    // 先推进到下一条带或对象末端，再计算当前有效长度。
    ++iter;
    uint64_t next_ofs = iter.get_stripe_ofs();

    // 相邻起点之差允许末条带短于规则上限。
    part.size = next_ofs - ofs;
  }

  // 切换寻址方式后不再依赖规则表和公共前缀。
  explicit_objs = true;
  rules.clear();
  prefix.clear();
}

// 在两侧都能逐项寻址后拼接显式清单。
int RGWObjManifest::append_explicit(const DoutPrefixProvider *dpp, RGWObjManifest& m, const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params)
{
  // 先展开目标，保留现有条带的原偏移。
  if (!explicit_objs) {
    convert_to_explicit(dpp, zonegroup, zone_params);
  }
  // 来源也会被原地转换，调用者不能假定其规则仍在。
  if (!m.explicit_objs) {
    m.convert_to_explicit(dpp, zonegroup, zone_params);
  }
  map<uint64_t, RGWObjManifestPart>::iterator iter;
  // 固定追加基址，避免每轮重复计入已经移动的长度。
  uint64_t base = obj_size;
  // 逐项平移逻辑起点，底层对象内的偏移保持原值。
  for (iter = m.objs.begin(); iter != m.objs.end(); ++iter) {
    RGWObjManifestPart& part = iter->second;
    objs[base + iter->first] = part;
  }
  // 仅扩展清单描述的长度，不复制底层正文。
  obj_size += m.obj_size;

  return 0;
}

// 查找覆盖指定字节偏移的规则并复制给调用方。
bool RGWObjManifest::get_rule(uint64_t ofs, RGWObjManifestRule *rule) const
{
  // 空表返回失败，输出参数保持原样。
  if (rules.empty()) {
    return false;
  }

  // 先找到起点严格大于请求偏移的首条规则。
  map<uint64_t, RGWObjManifestRule>::const_iterator iter = rules.upper_bound(ofs);
  // 有前驱就回退一项，查询早于首键时仍取首条。
  if (iter != rules.begin()) {
    --iter;
  }

  // 返回规则副本，调用方修改副本不会改变表项。
  *rule = iter->second;

  return true;
}

// 按上传段号定位首条带，未命中统一返回末端。
auto RGWObjManifest::obj_find_part(const DoutPrefixProvider *dpp,
                                   int part_num) const
    -> obj_iterator
{
  const obj_iterator end = obj_end(dpp);
  // 末端推导出的段号为零时按普通对象处理。
  if (end.get_cur_part_id() == 0) { // not mulitipart
    return end;
  }

  // linear search over parts/stripes
  // 按条带顺序扫描，同一段可占多个条带。
  for (obj_iterator i = obj_begin(dpp); i != end; ++i) {
    // 首次命中即是该段的起点。
    if (i.get_cur_part_id() == part_num) {
      return i;
    }
    // 段号递增，越过目标后无需再查。
    if (i.get_cur_part_id() > part_num) {
      return end;
    }
  }
  return end;
}

// 写入准备阶段绑定清单、放置规则和首个写入位置。
int RGWObjManifest::generator::create_begin(CephContext *cct, RGWObjManifest *_m,
                                            const rgw_placement_rule& head_placement_rule,
                                            const rgw_placement_rule *tail_placement_rule,
                                            const rgw_bucket& _b, const rgw_obj& _obj)
{
  // 后续推进直接修改调用者持有的清单。
  manifest = _m;

  // 没有单独指定尾部放置时复用头部规则。
  if (!tail_placement_rule) {
    manifest->set_tail_placement(head_placement_rule, _b);
  } else {
    // 在副本上补齐缺失配置，保留调用者显式指定的尾部选项。
    rgw_placement_rule new_tail_rule = *tail_placement_rule;
    new_tail_rule.inherit_from(head_placement_rule);
    // 将合成后的规则与尾部所属桶成对保存。
    manifest->set_tail_placement(new_tail_rule, _b);
  }

  // 初始头部实际长度为零，容量上限来自先前设置的布局规则。
  manifest->set_head(head_placement_rule, _obj, 0);
  last_ofs = 0;

  // 保留分段上传预设的前缀，只有缺省时才随机命名。
  if (manifest->get_prefix().empty()) {
    char buf[33];
    // 生成本次写入的尾对象名称主体。
    gen_rand_alphanumeric(cct, buf, sizeof(buf) - 1);

    string oid_prefix = ".";
    oid_prefix.append(buf);
    oid_prefix.append("_");

    // 将公共前缀存入清单，以便读路径重建同一批对象名。
    manifest->set_prefix(oid_prefix);
  }

  // 生成器只缓存起始规则，调用者须先配置布局。
  bool found = manifest->get_rule(0, &rule);
  // 此时头尾放置已写入清单，缺规则返回错误且不回滚这些字段。
  if (!found) {
    derr << "ERROR: manifest->get_rule() could not find rule" << dendl;
    return -EIO;
  }

  uint64_t head_size = manifest->get_head_size();

  // 按已有头长选择初始容量，上面刚将头长设为零。
  if (head_size > 0) {
    cur_stripe_size = head_size;
  } else {
    // 空头时按规则提供的条带上限初始化。
    cur_stripe_size = rule.stripe_max_size;
  }
  
  // 起始段号决定首条带采用普通还是分段命名。
  cur_part_id = rule.start_part_num;

  // 先解析零偏移位置，后续再随累计写入量推进。
  manifest->get_implicit_location(cur_part_id, cur_stripe, 0, NULL, &cur_obj);

  // Normal object which not generated through copy operation 
  // 普通新写入沿用头对象版本来定位后续尾对象。
  manifest->set_tail_instance(_obj.key.instance);

  return 0;
}

std::list<RGWObjManifestPart> RGWObjManifestPart::generate_test_instances()
{
  std::list<RGWObjManifestPart> o;

  o.emplace_back();

  RGWObjManifestPart p;
  rgw_bucket b;
  init_bucket(&b, "tenant", "bucket", ".pool", ".index_pool", "marker_", "12");

  p.loc = rgw_obj(b, "object");
  p.loc_ofs = 512 * 1024;
  p.size = 128 * 1024;
  o.push_back(std::move(p));

  return o;
}

std::list<RGWObjManifest> RGWObjManifest::generate_test_instances()
{
  std::list<RGWObjManifest> o;

  RGWObjManifest m;
  map<uint64_t, RGWObjManifestPart> objs;
  uint64_t total_size = 0;
  for (int i = 0; i<10; i++) {
    RGWObjManifestPart p;
    rgw_bucket b;
    init_bucket(&b, "tenant", "bucket", ".pool", ".index_pool", "marker_", "12");
    p.loc = rgw_obj(b, "object");
    p.loc_ofs = 0;
    p.size = 512 * 1024;
    total_size += p.size;
    objs[total_size] = p;
  }
  m.set_explicit(total_size, objs);
  o.push_back(std::move(m));
  o.emplace_back();
  return o;
}

void RGWObjManifestPart::dump(Formatter *f) const
{
  f->open_object_section("loc");
  loc.dump(f);
  f->close_section();
  f->dump_unsigned("loc_ofs", loc_ofs);
  f->dump_unsigned("size", size);
}

void RGWObjManifest::obj_iterator::dump(Formatter *f) const
{
  f->dump_unsigned("part_ofs", part_ofs);
  f->dump_unsigned("stripe_ofs", stripe_ofs);
  f->dump_unsigned("ofs", ofs);
  f->dump_unsigned("stripe_size", stripe_size);
  f->dump_int("cur_part_id", cur_part_id);
  f->dump_int("cur_stripe", cur_stripe);
  f->dump_string("cur_override_prefix", cur_override_prefix);
  f->dump_object("location", location);
}

void RGWObjManifest::dump(Formatter *f) const
{
  map<uint64_t, RGWObjManifestPart>::const_iterator iter = objs.begin();
  f->open_array_section("objs");
  for (; iter != objs.end(); ++iter) {
    f->dump_unsigned("ofs", iter->first);
    f->open_object_section("part");
    iter->second.dump(f);
    f->close_section();
  }
  f->close_section();
  f->dump_unsigned("obj_size", obj_size);
  ::encode_json("explicit_objs", explicit_objs, f);
  ::encode_json("head_size", head_size, f);
  ::encode_json("max_head_size", max_head_size, f);
  ::encode_json("prefix", prefix, f);
  ::encode_json("rules", rules, f);
  ::encode_json("tail_instance", tail_instance, f);
  ::encode_json("tail_placement", tail_placement, f);
  ::encode_json("tier_type", tier_type, f);

  if (RGWTierType::is_tier_type_supported(tier_type)) {
    ::encode_json("tier_config", tier_config, f);
  }

  // nullptr being passed into iterators since there
  // is no cct and we aren't doing anything with these
  // iterators that would write do the log
  f->dump_object("begin_iter", obj_begin(nullptr));
  f->dump_object("end_iter", obj_end(nullptr));
}

void RGWObjManifestRule::dump(Formatter *f) const
{
  encode_json("start_part_num", start_part_num, f);
  encode_json("start_ofs", start_ofs, f);
  encode_json("part_size", part_size, f);
  encode_json("stripe_max_size", stripe_max_size, f);
  encode_json("override_prefix", override_prefix, f);
}

std::list<RGWObjManifestRule> RGWObjManifestRule::generate_test_instances()
{
  std::list<RGWObjManifestRule> o;
  RGWObjManifestRule r;
  r.start_part_num = 0;
  r.start_ofs = 0;
  r.part_size = 512 * 1024;
  r.stripe_max_size = 512 * 1024 * 1024;
  r.override_prefix = "override_prefix";
  o.push_back(std::move(r));
  o.emplace_back();
  return o;
}

void rgw_obj_select::dump(Formatter *f) const
{
  f->dump_string("placement_rule", placement_rule.to_str());
  f->dump_object("obj", obj);
  f->dump_object("raw_obj", raw_obj);
  f->dump_bool("is_raw", is_raw);
}

void RGWObjTier::dump(Formatter *f) const
{
  encode_json("name", name, f);
  encode_json("tier_placement", tier_placement, f);
  encode_json("is_multipart_upload", is_multipart_upload, f);
}

std::list<RGWObjTier> RGWObjTier::generate_test_instances()
{
  std::list<RGWObjTier> o;
  RGWObjTier t;
  t.name = "name";
  for (auto& tier : RGWZoneGroupPlacementTier::generate_test_instances()) {
    t.tier_placement = tier;
  }
  t.is_multipart_upload = true;
  o.push_back(std::move(t));
  o.emplace_back();
  return o;
}

// returns true on success, false on failure
// 由区域放置配置解析对象所属的数据池。
static bool rgw_get_obj_data_pool(const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params,
                                  const rgw_placement_rule& head_placement_rule,
                                  const rgw_obj& obj, rgw_pool *pool)
{
  // 指定规则无法定位时再尝试区域组默认放置。
  if (!zone_params.get_head_data_pool(head_placement_rule, obj, pool)) {
    RGWZonePlacementInfo placement;
    // 默认放置也不存在时向上返回失败。
    if (!zone_params.get_placement(zonegroup.default_placement.name, &placement)) {
      return false;
    }

    // 普通数据按默认存储类别选池。
    if (!obj.in_extra_data) {
      *pool = placement.get_data_pool(zonegroup.default_placement.storage_class);
    } else {
      // 标记为额外数据的对象使用独立的额外数据池。
      *pool = placement.get_data_extra_pool();
    }
  }

  return true;
}

// 将逻辑键转换为包含对象名、定位键和池的 RADOS 地址。
static bool rgw_obj_to_raw(const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params,
                           const rgw_placement_rule& head_placement_rule,
                           const rgw_obj& obj, rgw_raw_obj *raw_obj)
{
  // 先计算对象名和定位键，即使后续选池失败也已填写这两项。
  get_obj_bucket_and_oid_loc(obj, raw_obj->oid, raw_obj->loc);

  // 将选池结果作为整个转换的成功标志。
  return rgw_get_obj_data_pool(zonegroup, zone_params, head_placement_rule, obj, &raw_obj->pool);
}

// 按选择器当前保存的地址形式返回底层位置。
rgw_raw_obj rgw_obj_select::get_raw_obj(const RGWZoneGroup& zonegroup, const RGWZoneParams& zone_params) const
{
  // 逻辑对象需要结合区域配置才能确定池。
  if (!is_raw) {
    rgw_raw_obj r;
    // 这里没有检查转换布尔值，返回地址本身不能证明选池成功。
    rgw_obj_to_raw(zonegroup, zone_params, placement_rule, obj, &r);
    return r;
  }
  // 已给出原始地址时不再按当前放置配置重算。
  return raw_obj;
}

#ifdef WITH_RADOSGW_RADOS 
// returns true on success, false on failure
bool RGWRados::get_obj_data_pool(const rgw_placement_rule& placement_rule, const rgw_obj& obj, rgw_pool *pool)
{
  return rgw_get_obj_data_pool(svc.zone->get_zonegroup(), svc.zone->get_zone_params(), placement_rule, obj, pool);
}
#endif
