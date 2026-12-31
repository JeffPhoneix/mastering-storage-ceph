// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph distributed storage system
 *
 * Copyright (C) 2014 Cloudwatt <libre.licensing@cloudwatt.com>
 * Copyright (C) 2014 Red Hat <contact@redhat.com>
 *
 * Author: Loic Dachary <loic@dachary.org>
 *
 *  This library is free software; you can redistribute it and/or
 *  modify it under the terms of the GNU Lesser General Public
 *  License as published by the Free Software Foundation; either
 *  version 2.1 of the License, or (at your option) any later version.
 * 
 */

#include <algorithm>
#include <cerrno>

#include "ErasureCode.h"

#include "common/strtol.h"
#include "include/buffer.h"
#include "crush/CrushWrapper.h"
#include "osd/osd_types.h"

// 未指定放置范围时从默认根开始，按主机划分 OSD 故障域。
#define DEFAULT_RULE_ROOT "default"
#define DEFAULT_RULE_OSD_FAILURE_DOMAIN "host"

using std::make_pair;
using std::map;
using std::ostream;
using std::pair;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;

namespace ceph {
// 供插件按向量指令访问的分片缓冲区按六十四字节对齐。
const unsigned ErasureCode::SIMD_ALIGN = 64;

// 解析插件共用的 CRUSH 放置参数，成功后才更新实例配置快照。
int ErasureCode::init(
  ErasureCodeProfile &profile,
  std::ostream *ss)
{
  int err = 0;
  // 读取选取设备的起始根，缺失或空值会把默认根写回配置。
  err |= to_string("crush-root", profile,
		   &rule_root,
		   DEFAULT_RULE_ROOT, ss);
  // Try new key first, fall back to old key for backward compatibility
  // 按新键是否存在决定优先级，即使其值为空也不再读取旧键。
  if (profile.find("crush-osd-failure-domain") != profile.end()) {
    err |= to_string("crush-osd-failure-domain", profile,
                     &rule_osd_failure_domain,
                     DEFAULT_RULE_OSD_FAILURE_DOMAIN, ss);
  } else {
    // 旧配置沿用原故障域键，未指定时默认按主机分散。
    err |= to_string("crush-failure-domain", profile,
                     &rule_osd_failure_domain,
                     DEFAULT_RULE_OSD_FAILURE_DOMAIN, ss);
  }
  // 故障域数量单独判断新旧键，允许与故障域类型使用不同版本的键名。
  if (profile.find("crush-num-osd-failure-domains") != profile.end()) {
    err |= to_int("crush-num-osd-failure-domains", profile,
                  &rule_num_osd_failure_domains,
                  "0", ss);
  } else {
    // 旧键同样以零为缺省域数，转换错误累积到本次初始化结果。
    err |= to_int("crush-num-failure-domains", profile,
                  &rule_num_osd_failure_domains,
                  "0", ss);
  }
  // 每域的设备数决定单区域规则是否需要分两级选取。
  err |= to_int("crush-osds-per-failure-domain", profile,
		&rule_osds_per_failure_domain,
		"0", ss);
  // 设备类别缺省为空，生成规则时还可由调用者覆盖。
  err |= to_string("crush-device-class", profile,
		   &rule_device_class,
		   "", ss);
  // 任一解析出错都不更新快照，已补入调用方配置的默认项仍保留。
  if (err)
    return err;
  // 保存完整配置供工厂核对，包括具体算法先前填入的参数。
  _profile = profile;
  return 0;
}

// 将池的区域布局和配置中的放置约束转换成 CRUSH 规则，直接返回建规则结果。
int ErasureCode::create_rule(
  const std::string &name,
  int num_zones,
  const std::string &root,
  const std::string &zone_failure_domain,
  const std::string &osd_failure_domain,
  const std::optional<std::string> &device_class,
  CrushWrapper &crush,
  std::ostream *ss) const
{
  // std::nullopt inherits the profile's crush-device-class; an explicit value
  // (including an empty string, meaning no device class) is used verbatim.
  // 只有未提供类别覆盖值时才继承配置，显式空串清除类别限制。
  const std::string rule_class = device_class.value_or(rule_device_class);
  // 跨区域规则优先于下面的单区域域内设备数判断。
  if (num_zones > 1) {
    // the Monitor resolves the zone type of a pool over zones
    // 监视器必须已解析出区域对应的故障域类型，否则无法分区选片。
    if (zone_failure_domain.empty()) {
      if (ss)
        *ss << "a rule over " << num_zones << " zones needs a zone failure domain";
      // 即使没有接收错误信息的流也拒绝缺少区域类型的请求。
      return -EINVAL;
    }
    // 由插件报告的数据片数和总片数推得需要跨区域放置的冗余片数。
    unsigned int k = get_data_chunk_count();
    unsigned int m = get_chunk_count() - k;
    // 传入全部分片数和区域数，空根或空 OSD 故障域分别沿用配置。
    return crush.add_simple_stretch_rule(
      name,
      root.empty() ? rule_root : root,
      zone_failure_domain,
      osd_failure_domain.empty() ? rule_osd_failure_domain : osd_failure_domain,
      num_zones,
      k + m,
      rule_class,
      "indep",
      pg_pool_t::TYPE_ERASURE,
      false,
      ss);
  }
  // 单区域且每域至多一个设备时采用普通独立选取规则。
  if (rule_osds_per_failure_domain <= 1) {
    // 由 CRUSH 根据指定的域数和设备类别选择分片位置。
    return crush.add_simple_rule(
      name,
      root.empty() ? rule_root : root,
      osd_failure_domain.empty() ? rule_osd_failure_domain : osd_failure_domain,
      rule_num_osd_failure_domains,
      rule_class,
      "indep",
      pg_pool_t::TYPE_ERASURE,
      ss);
  } else {
    // 每域要求多个设备时还需要明确选择多少个故障域。
    if (rule_num_osd_failure_domains < 1)  {
      // 此处错误返回嵌在流指针判断内，流为空时仍会继续调用下方建规则接口。
      if (ss) {
        *ss << "crush-num-failure-domains " << rule_num_osd_failure_domains
	    << " must be >= 1 if crush-osds-per-failure-domain specified";
	return -EINVAL;
      }
    }
    // 分别传入故障域数量和每域设备数量，让规则按两级约束独立选取。
    return crush.add_indep_multi_osd_per_failure_domain_rule(
      name,
      root.empty() ? rule_root : root,
      osd_failure_domain.empty() ? rule_osd_failure_domain : osd_failure_domain,
      rule_num_osd_failure_domains,
      rule_osds_per_failure_domain,
      rule_class,
      ss);
  }
}

// 检查算法的基本分片数量约束，失败时直接向调用方提供的流写明原因。
int ErasureCode::sanity_check_k_m(int k, int m, ostream *ss)
{
  // 数据片少于两片不符合此处的编码布局要求。
  if (k < 2) {
    *ss << "k=" << k << " must be >= 2" << std::endl;
    return -EINVAL;
  }
  // 至少需要一片冗余才能满足这里的校验片下限。
  if (m < 1) {
    *ss << "m=" << m << " must be >= 1" << std::endl;
    return -EINVAL;
  }
  // 取分片编号底层类型的最大值作为总片数上限。
  auto max_k_plus_m = std::numeric_limits<decltype(shard_id_t::id)>::max();
  // 总数超过该上限时拒绝配置，避免后续按分片类型遍历时越界。
  if (k+m > max_k_plus_m) {
    *ss << "(k+m)=" << (k+m) << " must be <= " << max_k_plus_m << std::endl;
    return -EINVAL;
  }
  return 0;
}

// 将算法按数据片在前排列的序号转换为后端使用的分片号。
shard_id_t ErasureCode::chunk_index(raw_shard_id_t i) const
{
  // 只在映射覆盖该下标时查表，空映射或未覆盖的位置沿用原号。
  return chunk_mapping.size() > uint64_t(i) ? chunk_mapping[static_cast<int>(i)] : shard_id_t(int8_t(i));
}

// 旧接口也按相同映射定位分片，再将结果转回无符号整数。
[[deprecated]]
unsigned int ErasureCode::chunk_index(unsigned int i) const
{
  return static_cast<unsigned int>(chunk_mapping.size() > uint64_t(i) ? chunk_mapping[i] : shard_id_t(i));
}

// 兼容读路径先判断能否直取目标，只有缺片才按默认算法凑齐重建输入。
[[deprecated]]
int ErasureCode::_minimum_to_decode(const set<int> &want_to_read,
                                   const set<int> &available_chunks,
                                   set<int> *minimum)
{
  // 两个有序集合可直接做包含检查，目标齐全时不要求已有 k 片。
  if (includes(available_chunks.begin(), available_chunks.end(),
               want_to_read.begin(), want_to_read.end())) {
    // 直接读取只需要目标本身，额外的可用校验片无需拉取。
    *minimum = want_to_read;
  } else {
    // 默认恢复策略假定任意 k 个可用分片足以重建。
    unsigned int k = get_data_chunk_count();
    // 目标缺失且输入不足时返回读错误，交由后端判断有无其他来源。
    if (available_chunks.size() < (unsigned)k)
      return -EIO;
    set<int>::iterator i;
    unsigned j;
    // 按集合迭代顺序选满 k 片，调用方应传入空集合以免混入旧计划。
    for (i = available_chunks.begin(), j = 0; j < (unsigned)k; ++i, j++)
      minimum->insert(*i);
  }
  return 0;
}

// 为使用分片类型的读流水线计算所需片号，特殊编码布局可覆盖这个策略。
int ErasureCode::_minimum_to_decode(const shard_id_set &want_to_read,
                                   const shard_id_set &available_chunks,
                                   shard_id_set *minimum)
{
  // 例如四个数据片中只请求一个已在场的片，只需读该片即可。
  if (available_chunks.includes(want_to_read)) {
    *minimum = want_to_read;
  } else {
    // 只要有目标不可直读，就转入默认的 k 片重建路径。
    unsigned int k = get_data_chunk_count();
    // 可用片数不足时不写入候选计划，向上层报告无法恢复。
    if (available_chunks.size() < (unsigned)k)
      return -EIO;
    shard_id_set::const_iterator i;
    unsigned j;
    // 选取迭代顺序中的前 k 个实际片号，不区分数据片和校验片。
    for (i = available_chunks.begin(), j = 0; j < (unsigned)k; ++i, j++)
      minimum->insert(*i);
  }
  return 0;
}

// 兼容读计划需要子块范围，基类为选中的每个分片请求整个片。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCode::minimum_to_decode(const set<int> &want_to_read,
                                   const set<int> &available_chunks,
                                   map<int, vector<pair<int, int>>> *minimum)
{
  set<int> minimum_shard_ids;
  // 先通过可覆盖的选片方法确定需要访问哪些分片。
  int r = _minimum_to_decode(want_to_read, available_chunks, &minimum_shard_ids);
  // 选片失败直接传回错误，避免生成不完整的子块计划。
  if (r != 0) {
    return r;
  }
  vector<pair<int, int>> default_subchunks;
  // 区间从第零个子块开始，第二项是子块数量而非字节长度。
  default_subchunks.push_back(make_pair(0, get_sub_chunk_count()));
  // 每个选中片都使用相同的完整区间，插入时不会覆盖已有同名项。
  for (auto &&id : minimum_shard_ids) {
    minimum->insert(make_pair(id, default_subchunks));
  }
  return 0;
}
END_IGNORE_DEPRECATED

// 新接口直接输出分片集合，无需为每片构造子块范围表。
int ErasureCode::minimum_to_decode(const shard_id_set &want_to_read,
                                   const shard_id_set &available_chunks,
                                   shard_id_set &minimum_set)
{
  // 保留虚调用，让具有局部恢复能力的插件自行决定选片。
  return _minimum_to_decode(want_to_read, available_chunks, &minimum_set);
}

// 兼容代价接口只复用可用片号，基类未实现按读取代价排序。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCode::minimum_to_decode_with_cost(const set<int> &want_to_read,
                                             const map<int, int> &available,
                                             set<int> *minimum)
{
  set <int> available_chunks;
  // 遍历代价表的键，忽略各片对应的代价值。
  for (map<int, int>::const_iterator i = available.begin();
       i != available.end();
       ++i)
    available_chunks.insert(i->first);
  // 将可用集合交给整数片号的解码规划方法。
  return _minimum_to_decode(want_to_read, available_chunks, minimum);
}
END_IGNORE_DEPRECATED

// 基类对带代价请求仍采用普通选片策略，代价较低的片未必入选。
int ErasureCode::minimum_to_decode_with_cost(const shard_id_set &want_to_read,
                                             const shard_id_map<int> &available,
                                             shard_id_set *minimum)
{
  shard_id_set available_chunks;
  // 从每个条目提取实际分片号，构造选片所需的集合。
  for (shard_id_map<int>::const_iterator i = available.begin();
       i != available.end();
       ++i)
    available_chunks.insert(i->first);
  // 由具体选片实现判断能否直接读取或完成重建。
  return _minimum_to_decode(want_to_read, available_chunks, minimum);
}

// 为旧编码接口切分输入，补齐末尾数据并分配校验空间。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCode::encode_prepare(const bufferlist &raw,
                                map<int, bufferlist> &encoded) const
{
  // 前 k 个原始序号承载数据，其余 m 个留作校验输出。
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;
  // 以插件给出的单片字节数切分，后续整除要求该值非零。
  unsigned blocksize = get_chunk_size(raw.length());
  // 扣除完整数据片后，余数所在片和后续全零片都计入待填充数量。
  unsigned padded_chunks = k - raw.length() / blocksize;
  // 复制缓冲链描述供切片使用，底层数据仍可能与输入共享。
  bufferlist prepared = raw;

  // 按逻辑顺序逐片截取完整块，存放位置则按映射决定。
  for (unsigned int i = 0; i < k - padded_chunks; i++) {
    bufferlist &chunk = encoded[chunk_index(i)];
    // 截取的起点以原始序号乘单片字节数计算。
    chunk.substr_of(prepared, i * blocksize, blocksize);
    // 整理为对齐的单段缓冲区，供算法按连续地址访问。
    chunk.rebuild_aligned_size_and_memory(blocksize, SIMD_ALIGN, 1);
    // 确认一次指针访问能覆盖整片。
    ceph_assert(chunk.is_contiguous());
  }
  // 存在未填满的数据片时，将最后的有效字节与补零放在同一块内。
  if (padded_chunks) {
    // 扣除完整片占用的字节数，恰好整除时剩余字节可为零。
    unsigned remainder = raw.length() - (k - padded_chunks) * blocksize;
    // 为需要补零的片新建对齐空间，避免改写原输入。
    bufferptr buf(buffer::create_aligned(blocksize, SIMD_ALIGN));

    // 只复制仍属于原数据的尾部字节。
    raw.begin((k - padded_chunks) * blocksize).copy(remainder, buf.c_str());
    // 从有效数据末尾一直补零到单片长度。
    buf.zero(remainder, blocksize - remainder);
    // 将补齐的缓冲区移交给第一个未满的数据片。
    encoded[chunk_index(k-padded_chunks)].push_back(std::move(buf));

    // 剩余数据位置没有原始字节，每片都分配独立的全零块。
    for (unsigned int i = k - padded_chunks + 1; i < k; i++) {
      bufferptr buf(buffer::create_aligned(blocksize, SIMD_ALIGN));
      // 初始化整片，避免未写入的内存参与校验计算。
      buf.zero();
      encoded[chunk_index(i)].push_back(std::move(buf));
    }
  }
  // 为每个校验位置准备与数据片等长的空间，内容留给编码算法写入。
  for (unsigned int i = k; i < k + m; i++) {
    bufferlist &chunk = encoded[chunk_index(i)];
    chunk.push_back(buffer::create_aligned(blocksize, SIMD_ALIGN));
  }

  return 0;
}
END_IGNORE_DEPRECATED

// 为分片映射准备等长缓冲区，将逻辑输入转换成插件可访问的布局。
int ErasureCode::encode_prepare(const bufferlist &raw,
                                shard_id_map<bufferlist> &encoded) const
{
   // 数据片和冗余片共用原始序号空间，以 k 为分界。
   unsigned int k = get_data_chunk_count();
   unsigned int m = get_chunk_count() - k;
   // 单片字节数由插件对齐规则确定，必须非零才能计算完整片数。
   unsigned blocksize = get_chunk_size(raw.length());
   // 未形成完整输入块的所有数据位置都需要填充。
   unsigned padded_chunks = k - raw.length() / blocksize;
   // 通过缓冲链副本截取数据，完整片可继续引用输入存储。
   bufferlist prepared = raw;

  // 原始序号决定输入偏移，映射后的分片号决定输出表键。
  for (raw_shard_id_t i; i < k - padded_chunks; ++i) {
    bufferlist &chunk = encoded[chunk_index(i)];
    // 每轮截取一个完整块，不把校验位置计入输入偏移。
    chunk.substr_of(prepared, (int)i * blocksize, blocksize);
    // 将分散或未对齐的片段整理成满足向量运算要求的单块。
    chunk.rebuild_aligned_size_and_memory(blocksize, SIMD_ALIGN, 1);
    // 编码阶段只取首段指针，因此必须能连续访问整片。
    ceph_assert(chunk.is_contiguous());
  }
  // 未填满 k 片时先处理可能含有有效尾部的第一个空缺位置。
  if (padded_chunks) {
    // 余数是有效字节数，原数据恰好占满若干片时可以为零。
    unsigned remainder = raw.length() - (k - padded_chunks) * blocksize;
    // 单独分配对齐内存以容纳有效尾部和填充。
    bufferptr buf(buffer::create_aligned(blocksize, SIMD_ALIGN));

    // 从最后一个完整块之后复制剩余输入。
    raw.begin((k - padded_chunks) * blocksize).copy(remainder, buf.c_str());
    // 清零未被输入覆盖的后缀，使校验计算使用确定的填充值。
    buf.zero(remainder, blocksize - remainder);
    // 把首个补齐块放到映射后的实际数据片位置。
    encoded[chunk_index(raw_shard_id_t(k - padded_chunks))].push_back(std::move(buf));

    // 后续位置全部落在输入末尾之外，逐个建立等长零片。
    for (raw_shard_id_t i(k - padded_chunks + 1); i < k; ++i) {
      bufferptr buf(buffer::create_aligned(blocksize, SIMD_ALIGN));
      // 整片清零后将缓冲区所有权移入对应的结果链。
      buf.zero();
      encoded[chunk_index(i)].push_back(std::move(buf));
    }
  }
  // 从原始序号 k 开始为冗余结果分配空间，无需复制输入。
  for (raw_shard_id_t i(k); i < k + m; ++i) {
    bufferlist &chunk = encoded[chunk_index(i)];
    // 校验输出也使用对齐的单块内存，由插件填入计算结果。
    chunk.push_back(buffer::create_aligned(blocksize, SIMD_ALIGN));
  }

  return 0;
}

// 兼容路径先构造完整编码布局，运算结束后才筛掉未请求的分片。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCode::encode(const set<int> &want_to_encode,
                        const bufferlist &in,
                        map<int, bufferlist> *encoded)
{
  // 以插件的实际总片数限定后续清理范围。
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;
  bufferlist out;
  // 在同一输出表内准备数据和校验缓冲区。
  int err = encode_prepare(in, *encoded);
  // 准备失败时不能把未齐备的缓冲区交给算法。
  if (err)
    return err;
  // 旧包装层没有检查插件编码返回码，随后仍执行结果筛选。
  encode_chunks(want_to_encode, encoded);
  // 按实际片号遍历全部位置，删除请求集合之外的临时分片。
  for (unsigned int i = 0; i < k + m; i++) {
    if (want_to_encode.count(i) == 0)
      encoded->erase(i);
  }
  return 0;
}
END_IGNORE_DEPRECATED

// 把逻辑字节流编码为请求的分片集合，此处只完成内存运算。
int ErasureCode::encode(const shard_id_set &want_to_encode,
                        const bufferlist &in,
                        shard_id_map<bufferlist> *encoded)
{
  // 用数据片数划分输入输出角色，以总片数限定遍历范围。
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;

  // 拒绝空指针和非空表，避免在旧缓冲链之后追加新条带。
  if (!encoded || !encoded->empty()){
      return -EINVAL;
    }
  // 先备齐数据和校验空间，即使最终只请求其中几片。
  int err = encode_prepare(in, *encoded);
  // 准备失败直接返回，后续不会取用未准备好的片指针。
  if (err)
    return err;

  // 两张表分别引用已准备的数据片和可写校验片内存。
  shard_id_map<bufferptr> in_shards(get_chunk_count());
  shard_id_map<bufferptr> out_shards(get_chunk_count());

  // 按编码顺序遍历，避免重排后用实际片号误判片的角色。
  for (raw_shard_id_t raw_shard; raw_shard < get_chunk_count(); ++raw_shard) {
    // 通过映射定位准备阶段存入的缓冲链。
    shard_id_t shard = chunk_index(raw_shard);
    // 对没有对应缓冲区的片跳过指针提取。
    if (!encoded->contains(shard)) continue;

    // 取首段的共享指针，插件写入同一内存时结果表可直接看到内容。
    auto bp = encoded->at(shard).begin().get_current_ptr();
    // 首段必须覆盖整片，否则传给插件的长度会被截短。
    ceph_assert(bp.length() == encoded->at(shard).length());

    // 以原始序号是否小于 k 区分数据输入和校验输出，表仍按实际片号索引。
    if (raw_shard < k) in_shards[shard] = bp;
      else out_shards[shard] = bp;
    }

    // 这里未检查编码返回码，也未将插件替换的输出指针重新写回缓冲链。
    encode_chunks(in_shards, out_shards);
  // 完成计算后再遍历实际片号，保留调用方请求的结果。
  for (shard_id_t i; i < k + m; ++i) {
    // 未请求的片只用作本次编码的中间数据。
    if (want_to_encode.count(i) == 0)
      encoded->erase(i);}

  return 0;
}

// 兼容解码先尝试直接引用目标，缺片时才构造完整的重建工作表。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCode::_decode(const set<int> &want_to_read,
			 const map<int, bufferlist> &chunks,
			 map<int, bufferlist> *decoded)
{
  vector<int> have;
  // 预留已收片号列表，按输入表的有序遍历顺序填入。
  have.reserve(chunks.size());
  // 只收集键即可判断目标是否齐全，不必复制分片内容。
  for (map<int, bufferlist>::const_iterator i = chunks.begin();
       i != chunks.end();
       ++i) {
    have.push_back(i->first);
  }
  // 已有片覆盖全部请求时无需调用插件的恢复算法。
  if (includes(
	have.begin(), have.end(), want_to_read.begin(), want_to_read.end())) {
    // 逐个引用请求的数据，避免把其余输入片也作为直读结果返回。
    for (set<int>::iterator i = want_to_read.begin();
	 i != want_to_read.end();
	 ++i) {
      (*decoded)[*i] = chunks.find(*i)->second;
    }
    return 0;
  }
  // 进入恢复路径后需要为全部数据和校验位置准备缓冲区。
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;
  // 兼容路径直接取首片字节数，调用者须确保恢复输入非空且等长。
  unsigned blocksize = (*chunks.begin()).second.length();
  // 逐个检查实际片号，使插件能在结果表中找到完整布局。
  for (unsigned int i =  0; i < k + m; i++) {
    // 缺失位置需要新空间，不能引用不存在的输入。
    if (chunks.find(i) == chunks.end()) {
      bufferlist tmp;
      // 为待恢复片分配与已收片等长的对齐缓冲区。
      bufferptr ptr(buffer::create_aligned(blocksize, SIMD_ALIGN));
      tmp.push_back(ptr);
      // 先把已有链移到新块之后，再交换回输出表，正常调用时原链为空。
      tmp.claim_append((*decoded)[i]);
      (*decoded)[i].swap(tmp);
    } else {
      // 已收片以共享方式放入结果表，并按需重建对齐布局。
      (*decoded)[i] = chunks.find(i)->second;
      (*decoded)[i].rebuild_aligned(SIMD_ALIGN);
    }
  }
  // 把原始可用片和工作表交给算法，恢复失败码由此传回。
  return decode_chunks(want_to_read, chunks, decoded);
}
END_IGNORE_DEPRECATED

// 将已收分片整理为直接读取结果或插件重建所需的输入输出表。
int ErasureCode::_decode(const shard_id_set &want_to_read,
			 const shard_id_map<bufferlist> &chunks,
			 shard_id_map<bufferlist> *decoded)
{
  shard_id_set have;

  // 输出必须指向空表，防止旧结果被当成本次恢复的一部分。
  if (!decoded || !decoded->empty()){
    return -EINVAL;
  }
  // 非空请求没有任何输入时直接返回负一，避免访问空表首项。
  if (!want_to_read.empty() && chunks.empty()) {
    return -1;
  }

  // 汇总实际收到的分片号，判断是否仍有目标需要计算。
  for (auto &&[shard, _] : chunks) {
    have.insert(shard);
  }
  // 请求全部命中时走直读，空请求也在此成功结束。
  if (have.includes(want_to_read)) {
    // 只引用请求片的缓冲链，不为其他位置分配内存。
    for (auto &&shard : want_to_read) {
      (*decoded)[shard] = chunks.at(shard);
    }
    return 0;
  }
  // 缺片时按完整布局准备工作空间，能否解码仍取决于可用片组合。
  unsigned int k = get_data_chunk_count();
  unsigned int m = get_chunk_count() - k;
  // 使用首个已收片的实际字节数分配缺片空间，输入应等长。
  unsigned blocksize = (*chunks.begin()).second.length();
  // 记录所有缺失位置，后续据此划分插件的读入和写出缓冲区。
  shard_id_set erasures;
  // 遍历全部实际片号，重建路径的结果表可能比请求集合更大。
  for (shard_id_t i; i < k + m; ++i) {
    // 未收到的片先占好输出位置，此时尚无有效恢复数据。
    if (!chunks.contains(i)) {
      bufferlist tmp;
      // 为缺片分配独立的对齐块，长度与首个输入片一致。
      bufferptr ptr(buffer::create_aligned(blocksize, SIMD_ALIGN));
      tmp.push_back(ptr);
      // 将该位置原链并入临时链后交换回结果，此入口已要求结果表为空。
      tmp.claim_append((*decoded)[i]);
      (*decoded)[i].swap(tmp);
      // 登记为缺失片，防止把刚分配的空间当成有效输入。
      erasures.insert(i);
    } else {
      // 已收到的片先复用原缓冲链，再按需调整对齐。
      (*decoded)[i] = chunks.find(i)->second;
      (*decoded)[i].rebuild_aligned(SIMD_ALIGN);
    }
    bufferlist &bl = (*decoded)[i];
    // 对齐后的缓冲链若仍有多段，需合并后才能只传一个指针。
    if (!bl.is_contiguous()) {
      bl.rebuild();
    }
  }
  // 分别建立有效输入和待写结果的指针表，底层空间由结果链持有。
  shard_id_map<bufferptr> in(get_chunk_count());
  shard_id_map<bufferptr> out(get_chunk_count());
  // 逐片提取连续缓冲区，避免额外复制整份恢复数据。
  for (auto&& [shard, list] : *decoded) {
    auto bp = list.begin().get_current_ptr();
    // 保证交给插件的首段指针覆盖当前片全部字节。
    ceph_assert(bp.length() == list.length());
    // 只有原先存在的片可以作为输入，缺片一律放入输出表。
    if (erasures.find(shard) == erasures.end()) in[shard] = bp;
    else out[shard] = bp;
  }
  // 让插件根据目标执行恢复并透传错误，失败时不能把已分配的块视为恢复结果。
  return decode_chunks(want_to_read, in, out);
}

// 旧入口不使用显式片长，具体恢复方法可由派生类覆盖。
[[deprecated]]
int ErasureCode::decode(const set<int> &want_to_read,
                        const map<int, bufferlist> &chunks,
                        map<int, bufferlist> *decoded, int chunk_size)
{
  return _decode(want_to_read, chunks, decoded);
}

// 基类从收到的缓冲区推导长度，将分片集合交给内部解码方法。
int ErasureCode::decode(const shard_id_set &want_to_read,
                        const shard_id_map<bufferlist> &chunks,
                        shard_id_map<bufferlist> *decoded, int chunk_size)
{
  return _decode(want_to_read, chunks, decoded);
}

// 派生插件解析算法参数时可先复用这里的公共映射解析。
int ErasureCode::parse(const ErasureCodeProfile &profile,
		       ostream *ss)
{
  return to_mapping(profile, ss);
}

// 向调用者借出实例维护的原始序号到实际片号的映射。
const vector<shard_id_t> &ErasureCode::get_chunk_mapping() const {
  return chunk_mapping;
}

// 按配置串中各位置的角色构造数据在前、校验在后的索引表。
int ErasureCode::to_mapping(const ErasureCodeProfile &profile,
			    ostream *ss)
{
  // 未提供映射时保留现有向量，新实例的空向量表示同号映射。
  if (profile.find("mapping") != profile.end()) {
    std::string mapping = profile.find("mapping")->second;
    // 位置从零开始计数，对应实际分片号。
    int position = 0;
    // 暂存校验位置，等所有数据位置确定后再追加。
    vector<int> coding_chunk_mapping;
    // 每个字符占一个分片位置，两类位置各自保持出现顺序。
    for(std::string::iterator it = mapping.begin(); it != mapping.end(); ++it) {
      // 只有大写 D 标记数据片，其余字符在这里都作为校验位置。
      if (*it == 'D')
	chunk_mapping.push_back(shard_id_t(position));
      else
	coding_chunk_mapping.push_back(position);
      position++;
    }
    // 例如 DCD 得到原始序号依次对应的实际片号零、二、一。
    chunk_mapping.insert(chunk_mapping.end(),
			 coding_chunk_mapping.begin(),
			 coding_chunk_mapping.end());
  }
  return 0;
}

// 将字符串配置转换为整数，并区分缺省值和显式给出的非法值。
int ErasureCode::to_int(const std::string &name,
			ErasureCodeProfile &profile,
			int *value,
			const std::string &default_value,
			ostream *ss)
{
  // 缺键或空串都会在调用方配置中补入默认文本。
  if (profile.find(name) == profile.end() ||
      profile.find(name)->second.size() == 0)
    profile[name] = default_value;
  std::string p = profile.find(name)->second;
  std::string err;
  // 按十进制严格解析，通过错误串区分合法零值与转换失败。
  int r = strict_strtol(p.c_str(), 10, &err);
  // 非法文本仍留在配置中，错误说明写入调用方提供的流。
  if (!err.empty()) {
    *ss << "could not convert " << name << "=" << p
	<< " to int because " << err
	<< ", set to default " << default_value << std::endl;
    // 输出字段回退到默认值，但仍返回参数错误阻止初始化成功。
    *value = strict_strtol(default_value.c_str(), 10, &err);
    return -EINVAL;
  }
  // 只有转换成功才使用请求中的整数。
  *value = r;
  return 0;
}

// 将配置中的布尔文本转换为插件选项，不对未知拼写报错。
int ErasureCode::to_bool(const std::string &name,
			 ErasureCodeProfile &profile,
			 bool *value,
			 const std::string &default_value,
			 ostream *ss)
{
  // 缺失和空值共用默认文本并回写配置。
  if (profile.find(name) == profile.end() ||
      profile.find(name)->second.size() == 0)
    profile[name] = default_value;
  const std::string p = profile.find(name)->second;
  // 区分大小写，数字一和其他未匹配的文本也会得到假值。
  *value = (p == "yes") || (p == "true");
  return 0;
}

// 补全字符串选项，让实例字段和调用方配置使用同一份取值。
int ErasureCode::to_string(const std::string &name,
			   ErasureCodeProfile &profile,
			   std::string *value,
			   const std::string &default_value,
			   ostream *ss)
{
  // 已提供的非空文本原样保留，否则写入默认字符串。
  if (profile.find(name) == profile.end() ||
      profile.find(name)->second.size() == 0)
    profile[name] = default_value;
  // 从补全后的配置取值，供后续规则或算法初始化使用。
  *value = profile[name];
  return 0;
}

// 兼容路径将选中数据片按逻辑次序拼回字节流，忽略额外恢复的冗余片。
IGNORE_DEPRECATED
[[deprecated]]
int ErasureCode::decode_concat(const set<int>& want_to_read,
			       const map<int, bufferlist> &chunks,
			       bufferlist *decoded)
{
  map<int, bufferlist> decoded_map;
  // 先解码到本地分片表，失败时不向调用方缓冲链追加内容。
  int r = _decode(want_to_read, chunks, &decoded_map);
  // 仅成功后才消费分片表，末尾填充由调用方按逻辑长度处理。
  if (r == 0) {
    // 按原始数据序号遍历，不能按重排后的实际片号排序拼接。
    for (unsigned int i = 0; i < get_data_chunk_count(); i++) {
      // XXX: the ErasureCodeInterface allows `decode()` to return
      // *at least* `want_to_read chunks`; that is, they may more.
      // Some implementations are consistently exact but jerasure
      // is quirky: it outputs more only when deailing with degraded.
      // The check below uniforms the behavior.
      // 映射后的片号既要属于请求也要存在于结果表，避免拼入额外片。
      if (want_to_read.contains(chunk_index(i)) &&
	  decoded_map.contains(chunk_index(i))) {
        // 从局部结果移交缓冲链，保留调用方原有的输出前缀。
        decoded->claim_append(decoded_map[chunk_index(i)]);
      }
    }
  }
  return r;
}

// 未指定读取范围时恢复并拼接所有数据片。
[[deprecated]]
int ErasureCode::decode_concat(const map<int, bufferlist> &chunks,
			       bufferlist *decoded)
{
  set<int> want_to_read;
  // 枚举原始数据位置并转换为实际分片号，跳过所有校验位置。
  for (unsigned int i = 0; i < get_data_chunk_count(); i++) {
    want_to_read.insert(chunk_index(i));
  }
  // 复用带请求集合的版本，以相同逻辑顺序追加结果并传回错误。
  return decode_concat(want_to_read, chunks, decoded);
}
END_IGNORE_DEPRECATED
}
