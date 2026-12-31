// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "driver/rados/rgw_obj_manifest.h"

#include "rgw_bucket.h" // RGW_OBJ_NS_SHADOW and RGW_OBJ_NS_MULTIPART

using namespace std;

// 沿清单前进一个条带，调用方用逻辑字节偏移与末尾迭代器比较。
void RGWObjManifest::obj_iterator::operator++()
{
  // 显式清单逐项给出位置，前进时无需根据条带上限推算。
  if (manifest->explicit_objs) {
    // 调用者须保证当前项有效，末尾游标不可再递增。
    ++explicit_iter;

    // 越过最后一项后只能设置结束位置，不能再解引用条目。
    if (explicit_iter == manifest->objs.end()) {
      // 用整个对象的字节数作为结束偏移，跳过位置刷新。
      ofs = manifest->obj_size;
      stripe_size = 0;
      return;
    }

    // 先按新条目的键重算逻辑区间。
    update_explicit_pos();

    // 再让下一次访问指向该条目记录的存储对象。
    update_location();
    return;
  }

  // 规则清单分别使用对象总长和头对象实际承载的字节数。
  uint64_t obj_size = manifest->get_obj_size();
  uint64_t head_size = manifest->get_head_size();

  // 隐式游标到达末尾后保持原位，即使还有可用规则。
  if (ofs == obj_size) {
    return;
  }

  // 缺少规则时没有条带步长，不能继续推算。
  if (manifest->rules.empty()) {
    return;
  }

  /* are we still pointing at the head? */
  // 头部内任意位置前进一步都跳过整个头部。
  if (ofs < head_size) {
    // 切到描述尾部的首条规则。
    rule_iter = manifest->rules.begin();
    const RGWObjManifestRule *rule = &rule_iter->second;
    // 下一段从头部末端开始，纯头对象在此到达末尾。
    ofs = std::min(head_size, obj_size);
    // 将条带起点对齐到新的逻辑偏移。
    stripe_ofs = ofs;
    // 头部占用编号零，首个尾条带从一开始命名。
    cur_stripe = 1;
    // 首条带最多覆盖对象剩余字节，也不能超过规则上限。
    stripe_size = std::min(obj_size - ofs, rule->stripe_max_size);
    // 分段长度已知时再按分段边界截短。
    if (rule->part_size > 0) {
      stripe_size = std::min(stripe_size, rule->part_size);
    }
    // 以新的编号和偏移重新选择存储位置。
    update_location();
    return;
  }

  // 先用当前规则试算下一条带，跨段后规则可能改变。
  const RGWObjManifestRule *rule = &rule_iter->second;

  // 先按条带上限推算下一起点，若越过短段末尾再退回段边界。
  stripe_ofs += rule->stripe_max_size;
  // 条带序号只在当前分段内连续。
  cur_stripe++;
  ldpp_dout(dpp, 20) << "RGWObjManifest::operator++(): rule->part_size=" << rule->part_size << " rules.size()=" << manifest->rules.size() << dendl;

  // 正的分段长度才提供可计算的换段边界。
  if (rule->part_size > 0) {
    /* multi part, multi stripes object */

    ldpp_dout(dpp, 20) << "RGWObjManifest::operator++(): stripe_ofs=" << stripe_ofs << " part_ofs=" << part_ofs << " rule->part_size=" << rule->part_size << dendl;

    // 恰好落在右边界也属于下一段，不能沿用旧段编号。
    if (stripe_ofs >= part_ofs + rule->part_size) {
      /* moved to the next part */
      // 新分段的首条带重新从零编号。
      cur_stripe = 0;
      // 以上一段的实际长度推进，消除末条带未填满造成的偏差。
      part_ofs += rule->part_size;
      // 将试算位置收回到新段开头，避免跳过数据。
      stripe_ofs = part_ofs;

      // 先确认有后继规则才能读取它的起始偏移。
      bool last_rule = (next_rule_iter == manifest->rules.end());
      /* move to the next rule? */
      // 仅在换段且到达后继规则的生效位置时切换。
      if (!last_rule && stripe_ofs >= next_rule_iter->second.start_ofs) {
        // 当前游标接管原先预留的后继规则。
        rule_iter = next_rule_iter;
        last_rule = (next_rule_iter == manifest->rules.end());
        // 将后继游标移向下一处可能变化的布局。
        if (!last_rule) {
          ++next_rule_iter;
        }
        // 新规则可重指定分段号，未必紧接上一段。
        cur_part_id = rule_iter->second.start_part_num;
      } else {
        // 同一规则下按连续分段号生成名字。
        cur_part_id++;
      }

      // 换段后用生效规则的长度和前缀计算当前位置。
      rule = &rule_iter->second;
    }

    // 限制本条带不能跨过段尾，末条带可以短于最大跨度。
    stripe_size = std::min(rule->part_size - (stripe_ofs - part_ofs), rule->stripe_max_size);
  }

  // 同步规则指定的命名前缀，以便定位由不同来源拼接的条带。
  cur_override_prefix = rule->override_prefix;

  // 顺序推进后逻辑位置落在条带起点。
  ofs = stripe_ofs;
  // 只有越过对象末尾才在这里清零长度，恰好到末尾靠偏移判停。
  if (ofs > obj_size) {
    ofs = obj_size;
    // 同步裁剪条带起点，避免向调用方暴露越界位置。
    stripe_ofs = ofs;
    stripe_size = 0;
  }

  ldpp_dout(dpp, 20) << "RGWObjManifest::operator++(): result: ofs=" << ofs << " stripe_ofs=" << stripe_ofs << " part_ofs=" << part_ofs << " rule->part_size=" << rule->part_size << dendl;
  // 编号、偏移和前缀都确定后才能刷新目标对象。
  update_location();
}

// 按对象内的字节偏移定位条带，外层 obj_find 会把请求限制到对象末尾。
void RGWObjManifest::obj_iterator::seek(uint64_t o)
{
  // 隐式布局保留请求位置，显式布局命中后会改为条目起点。
  ofs = o;
  // 显式布局按逻辑起点排序，直接查找覆盖该位置的条目。
  if (manifest->explicit_objs) {
    // 首个严格大于目标的键让边界上的请求归入新条目。
    explicit_iter = manifest->objs.upper_bound(ofs);
    // 有前驱才可回退，正常布局由首项覆盖偏移零。
    if (explicit_iter != manifest->objs.begin()) {
      --explicit_iter;
    }
    // 仅对有效数据位置计算区间，末尾不再当作最后一段的数据。
    if (ofs < manifest->obj_size) {
      update_explicit_pos();
    } else {
      // 越界请求统一用对象总长标记结束。
      ofs = manifest->obj_size;
    }
    // 即使缓存了最后一项的位置，调用方仍须先判定是否已结束。
    update_location();
    return;
  }

  // 只有实际写入头部的字节才走头部捷径。
  if (o < manifest->get_head_size()) {
    rule_iter = manifest->rules.begin();
    // 头部整体作为一个从零开始的条带。
    stripe_ofs = 0;
    stripe_size = manifest->get_head_size();
    // 有规则才读取首段编号和前缀，空规则也能定位头部。
    if (rule_iter != manifest->rules.end()) {
      cur_part_id = rule_iter->second.start_part_num;
      cur_override_prefix = rule_iter->second.override_prefix;
    }
    // 直接按头对象及其放置规则定位。
    update_location();
    return;
  }

  // 以规则起始偏移查找严格晚于请求位置的第一条规则。
  rule_iter = manifest->rules.upper_bound(ofs);
  // 保存后继供顺序推进跨段时使用。
  next_rule_iter = rule_iter;
  // 回退到覆盖目标的规则，若目标早于首条则留在首条。
  if (rule_iter != manifest->rules.begin()) {
    --rule_iter;
  }

  // 空规则表没有可解引用的布局，只刷新位置后返回。
  if (rule_iter == manifest->rules.end()) {
    update_location();
    return;
  }

  const RGWObjManifestRule& rule = rule_iter->second;

  /* A small head-only object can end before the first tail rule. For example,
   * obj_end() for a 7-byte object (head_size==obj_size==7) with seek offset at 7, 
   * while its tail manifest rule starts at 4 MiB. The head check above is ofs < head_size, 
   * so that offset falls through to the tail rule calculation.
   *
   * Calculating (ofs - rule.start_ofs) below results in underflow for such small objects. 
   * Comparing against obj_size or head_size instead would break multipart end iterators, 
   * which need this calculation to determine the part after the last one. 
   *
   * start_ofs identifies whether the current ofs is covered by the manifest rule. */
  // 首条规则尚未生效时用空区间表示当前位置，避免无符号偏移相减回绕。
  if (ofs < rule.start_ofs) {
    stripe_ofs = ofs;
    stripe_size = 0;
    // 保留原请求偏移用于末尾比较，位置本身不表示仍有数据。
    update_location();
    return;
  }

  // 定长分段可用相对规则起点的整除结果求段号，段尾归入下一段。
  if (rule.part_size > 0) {
    cur_part_id = rule.start_part_num + (ofs - rule.start_ofs) / rule.part_size;
  } else {
    // 未给出分段长度时沿用规则起始段号，避免除零。
    cur_part_id = rule.start_part_num;
  }
  // 把段号差换算回分段在整个对象内的起始字节。
  part_ofs = rule.start_ofs + (cur_part_id - rule.start_part_num) * rule.part_size;

  // 只有非零条带跨度才能从段内偏移反推条带号。
  if (rule.stripe_max_size > 0) {
    cur_stripe = (ofs - part_ofs) / rule.stripe_max_size;

    // 先用从零开始的段内序号算字节位置，再处理命名编号。
    stripe_ofs = part_ofs + cur_stripe * rule.stripe_max_size;
    // 普通对象有头部时跳过已占用的零号，分段对象各自从零开始。
    if (!cur_part_id && manifest->get_head_size() > 0) {
      cur_stripe++;
    }
  } else {
    // 无条带跨度时将位置对齐到分段起点。
    cur_stripe = 0;
    stripe_ofs = part_ofs;
  }

  // 没有固定段长时由整个对象的末尾限制可读长度。
  if (!rule.part_size) {
    stripe_size = rule.stripe_max_size;
    // 最后一个条带只覆盖实际剩余的字节。
    stripe_size = std::min(manifest->get_obj_size() - stripe_ofs, stripe_size);
  } else {
    // 有固定段长时取条带末端和段末端中较早的一个。
    uint64_t next = std::min(stripe_ofs + rule.stripe_max_size, part_ofs + rule.part_size);
    // 右端点不属于本条带，二者之差即长度。
    stripe_size = next - stripe_ofs;
  }

  // 随机定位也须采用命中规则的前缀，保持与顺序遍历一致。
  cur_override_prefix = rule.override_prefix;

  // 将计算出的分段号和条带号映射到实际对象。
  update_location();
}

// 用相邻显式条目的逻辑起点推算跨度，要求当前迭代器可解引用。
void RGWObjManifest::obj_iterator::update_explicit_pos()
{
  // 显式表的键是对象内的逻辑偏移，与存储对象内的 loc_ofs 分开。
  ofs = explicit_iter->first;
  stripe_ofs = ofs;

  // 用副本探查后继，保留当前条目供位置查询。
  auto next_iter = explicit_iter;
  ++next_iter;
  // 有后继时以其起点为当前区间的右端点，该字节属于后继条目。
  if (next_iter != manifest->objs.end()) {
    // 这里缓存逻辑跨度，显式布局的 get_stripe_size 另取条目记录的 size。
    stripe_size = next_iter->first - ofs;
  } else {
    // 末项缺少后继，由清单总字节数补齐右端点。
    stripe_size = manifest->obj_size - ofs;
  }
}

// 刷新游标缓存的对象选择信息，实际读取由使用清单的调用方发起。
void RGWObjManifest::obj_iterator::update_location()
{
  // 显式条目已经记录目标，无需拼装尾对象名。
  if (manifest->explicit_objs) {
    // 空清单没有首项可读，清掉缓存位置。
    if (manifest->empty()) {
      location = rgw_obj_select{};
    } else {
      // 直接沿用显式条目的位置，条目内偏移由 location_ofs 单独提供。
      location = explicit_iter->second.loc;
    }
    return;
  }

  // 隐式布局先按实际头长判断是否仍在头对象中。
  if (ofs < manifest->get_head_size()) {
    location = manifest->get_obj();
    // 头部使用自己的放置规则，尾部可落在不同存储位置。
    location.set_placement_rule(manifest->get_head_placement_rule());
    return;
  }

  // 将当前规则前缀和段内编号交给写入生成器共用的定位函数。
  manifest->get_implicit_location(cur_part_id, cur_stripe, ofs, &cur_override_prefix, &location);
}

// 根据清单生成逻辑对象及放置规则，供写入生成条带和读取还原位置共用。
void RGWObjManifest::get_implicit_location(uint64_t cur_part_id, uint64_t cur_stripe,
                                           uint64_t ofs, const string *override_prefix, rgw_obj_select *location) const
{
  rgw_obj loc;

  // 直接填写逻辑键的名称与命名空间，后续再编码为底层对象标识。
  string& oid = loc.key.name;
  string& ns = loc.key.ns;

  // 写入生成器可传空指针，规则未覆盖前缀时也使用清单默认值。
  if (!override_prefix || override_prefix->empty()) {
    oid = prefix;
  } else {
    // 指定前缀时沿用该段自己的命名，避免定位到其他来源的条带。
    oid = *override_prefix;
  }

  // 零号表示普通对象布局，非零段号参与分段上传的命名。
  if (!cur_part_id) {
    // 写入时头部可能尚未填满，按可容纳的最大字节数区分头尾。
    if (ofs < max_head_size) {
      // 头部沿用原对象及其放置规则，不再拼接条带名。
      location->set_placement_rule(head_placement_rule);
      *location = obj;
      return;
    } else {
      char buf[16];
      // 普通尾对象在前缀后直接追加十进制条带号。
      snprintf(buf, sizeof(buf), "%d", (int)cur_stripe);
      oid += buf;
      // 将尾数据放入内部命名空间，避免与用户键混用。
      ns = RGW_OBJ_NS_SHADOW;
    }
  } else {
    char buf[32];
    // 每个上传分段的零号条带使用分段自身的名字。
    if (cur_stripe == 0) {
      snprintf(buf, sizeof(buf), ".%d", (int)cur_part_id);
      oid += buf;
      // 分段首条带归入 multipart 命名空间。
      ns= RGW_OBJ_NS_MULTIPART;
    } else {
      // 同一分段的后续条带同时带段号和段内序号。
      snprintf(buf, sizeof(buf), ".%d_%d", (int)cur_part_id, (int)cur_stripe);
      oid += buf;
      // 后续条带使用与普通尾数据相同的内部命名空间。
      ns = RGW_OBJ_NS_SHADOW;
    }
  }

  // 清单可显式指定尾数据所在桶，不能总从头对象推断。
  if (!tail_placement.bucket.name.empty()) {
    loc.bucket = tail_placement.bucket;
  } else {
    // 未记录独立尾桶时回用头对象的桶。
    loc.bucket = obj.bucket;
  }

  // Always overwrite instance with tail_instance
  // to get the right shadow object location
  // 空实例也要覆盖，防止把头对象版本带入尾对象定位。
  loc.key.set_instance(tail_instance);

  // 交付尾部放置规则和逻辑键，具体池与底层对象名由下游解析。
  location->set_placement_rule(tail_placement.placement_rule);
  *location = loc;
}

