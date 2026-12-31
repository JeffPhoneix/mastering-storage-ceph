#include "scrub_types.h"

using std::map;

using namespace librados;

// 将对象身份追加到外层不一致记录，保留区分同名对象所需的各个维度。
void object_id_wrapper::encode(bufferlist& bl) const
{
  // 用版本一封装，结束时回填本段长度。
  ENCODE_START(1, 1, bl);
  // 名称和命名空间一起标识池内的对象名。
  encode(name, bl);
  encode(nspace, bl);
  // 定位键参与放置，不能用名称替代。
  encode(locator, bl);
  // 快照号区分同一对象的不同版本和头对象。
  encode(snap, bl);
  ENCODE_FINISH(bl);
}

// 从外层共享的读游标恢复对象身份，读完后继续解析后续字段。
void object_id_wrapper::decode(bufferlist::const_iterator& bp)
{
  // 先检查兼容版本和声明的长度，损坏时向外抛出缓冲区异常。
  DECODE_START(1, bp);
  // 按写入顺序取回两个名称字段。
  decode(name, bp);
  decode(nspace, bp);
  // 完整记录包含定位键，分页请求的起点则省略它。
  decode(locator, bp);
  decode(snap, bp);
  // 跳过兼容版本可能追加的尾部字段。
  DECODE_FINISH(bp);
}

namespace librados {
// 为公共对象类型提供编码入口，直接借用原对象调用包装方法。
static void encode(const object_id_t& obj, bufferlist& bl)
{
  reinterpret_cast<const object_id_wrapper&>(obj).encode(bl);
}
}

// 将分片映射的键单独封装，供客户端还原每份报告的来源。
void osd_shard_wrapper::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  // 先写负责存储的 OSD 编号，再写该分片在布局中的编号。
  encode(osd, bl);
  encode(shard, bl);
  ENCODE_FINISH(bl);
}

// 依照键的编码顺序恢复 OSD 与分片号。
void osd_shard_wrapper::decode(bufferlist::const_iterator& bp)
{
  DECODE_START(1, bp);
  decode(osd, bp);
  decode(shard, bp);
  // 将游标移到紧随键之后的分片记录。
  DECODE_FINISH(bp);
}

namespace librados {
// 让映射编码器能直接处理公共类型的键。
static void encode(const osd_shard_t& shard, bufferlist& bl) {
  reinterpret_cast<const osd_shard_wrapper&>(shard).encode(bl);
}
}

// 从本轮扫描结果补齐分片证据，保留选择权威副本时已记下的错误。
void shard_info_wrapper::set_object(const ScrubMap::object& object)
{
  // logically no-op, changes the comparator from std::less<void>
  // while avoiding `reinterpret_cast<const std::map<std::string,
  // ceph::bufferlist>&>(object.attrs)`
  // 替换旧属性集合，避免本轮没有的键残留。
  attrs.clear();
  // 逐项插入目标映射，复制缓冲列表时可共享底层数据段。
  for (const auto& kv : object.attrs) {
    attrs.insert(kv);
  }
  // 保存扫描得到的分片字节数，供后续与对象信息对照。
  size = object.size;
  // 只在本次提供了摘要时置位，复用实例时缺省分支不会清除旧值。
  if (object.omap_digest_present) {
    omap_digest_present = true;
    omap_digest = object.omap_digest;
  }
  // 数据与 OMAP 的摘要独立可用，不能由其中一个推断另一个。
  if (object.digest_present) {
    data_digest_present = true;
    data_digest = object.digest;
  }
}

// 以版本三记录单个分片，缺失标志同时决定记录长度。
void shard_info_wrapper::encode(bufferlist& bl) const
{
  ENCODE_START(3, 3, bl);
  // 错误位和是否为主分片在对象缺失时仍有意义。
  encode(errors, bl);
  encode(primary, bl);
  // 缺失时完全省略后续字段，不能写成一组空属性和零值。
  if (!has_shard_missing()) {
    // 保留实际属性及字节数，便于定位元数据差异。
    encode(attrs, bl);
    encode(size, bl);
    // 即使摘要无效也写出其数值槽，读者依据前面的标志判断能否使用。
    encode(omap_digest_present, bl);
    encode(omap_digest, bl);
    // 数据摘要使用自己的有效位，零值本身不表示缺失。
    encode(data_digest_present, bl);
    encode(data_digest, bl);
    // 单独标明是否选用了这份对象信息，权威来源未必是主分片。
    encode(selected_oi, bl);
  }
  ENCODE_FINISH(bl);
}

// 按发送端的缺失判定消费分片记录，保持下一条映射项对齐。
void shard_info_wrapper::decode(bufferlist::const_iterator& bp)
{
  DECODE_START(3, bp);
  // 必须先恢复错误位，才能判定后面是否有扫描结果。
  decode(errors, bp);
  decode(primary, bp);
  // 缺失分支不改写已有属性和摘要，消费者应先检查缺失位。
  if (!has_shard_missing()) {
    // 取回属性与实测大小，缺失分片的新实例则保留默认的全一位大小标记。
    decode(attrs, bp);
    decode(size, bp);
    // 有效位决定摘要的含义，不改变游标要读的字节数。
    decode(omap_digest_present, bp);
    decode(omap_digest, bp);
    decode(data_digest_present, bp);
    decode(data_digest, bp);
    // 恢复权威对象信息的选择结果。
    decode(selected_oi, bp);
  }
  DECODE_FINISH(bp);
}

// 从内部对象标识提取公共报告字段，池号由存储查询上下文提供。
inconsistent_obj_wrapper::inconsistent_obj_wrapper(const hobject_t& hoid)
  : inconsistent_obj_t{librados::object_id_t{hoid.oid.name,
                                 hoid.nspace,
                                 hoid.get_key(), hoid.snap}}
{}

// 将一次分片比较的结果并入对象报告。
void inconsistent_obj_wrapper::add_shard(const pg_shard_t& pgs,
                                         const shard_info_wrapper& shard)
{
  // 用按位或保留其他分片已报告的错误类别。
  union_shards.errors |= shard.errors;
  // 同一键再次插入不会覆盖明细，调用方应按分片各提交一次。
  shards.emplace(osd_shard_t{pgs.osd, int8_t(pgs.shard)}, shard);
}

// 未选出权威对象信息时，仍按收到的扫描表补齐证据并累计错误。
void
inconsistent_obj_wrapper::set_auth_missing(const hobject_t& hoid,
                                           const map<pg_shard_t, ScrubMap>& maps,
					   map<pg_shard_t, shard_info_wrapper> &shard_map,
					   int &shallow_errors, int &deep_errors,
					   const pg_shard_t &primary)
{
  // 逐个检查已上报的分片，未收到的扫描表不在本循环内。
  for (auto pg_map : maps) {
    // 在当前分片的对象表中查找同一快照版本。
    auto oid_object = pg_map.second.objects.find(hoid);
    // 无论对象是否存在，都按 PG 身份记录主分片。
    shard_map[pg_map.first].primary = (pg_map.first == primary);
    // 只有收到扫描表却找不到对象时才在这里标记缺失。
    if (oid_object == pg_map.second.objects.end())
      shard_map[pg_map.first].set_missing();
    else
      // 找到对象就补充实测信息，即使该分片不能作为权威来源。
      shard_map[pg_map.first].set_object(oid_object->second);
    // 每个分片至多增加一类计数，同时有两类错误时优先计深度错误。
    if (shard_map[pg_map.first].has_deep_errors())
      ++deep_errors;
    else if (shard_map[pg_map.first].has_shallow_errors())
      ++shallow_errors;
    // 汇总位仍保留两类错误，不能用它反推错误分片数。
    union_shards.errors |= shard_map[pg_map.first].errors;
    // 用公共分片标识保存当前明细副本，供后续编码。
    shards.emplace(osd_shard_t{pg_map.first.osd,
      static_cast<int8_t>(pg_map.first.shard)}, shard_map[pg_map.first]);
  }
}

namespace librados {
  // 让映射的值与单独的分片报告共用版本三格式。
  static void encode(const shard_info_t& shard, bufferlist& bl)
  {
    reinterpret_cast<const shard_info_wrapper&>(shard).encode(bl);
  }
}

// 将对象级差异、分片明细及汇总位写成一条版本二记录。
void inconsistent_obj_wrapper::encode(bufferlist& bl) const
{
  ENCODE_START(2, 2, bl);
  // 先写跨分片比较结果，再标明被比较的对象及用户版本。
  encode(errors, bl);
  encode(object, bl);
  encode(version, bl);
  // 分片映射中每个键和值都有独立的版本封装。
  encode(shards, bl);
  // 单独保存汇总位，浅层存储可在编码前对它做掩码过滤。
  encode(union_shards.errors, bl);
  ENCODE_FINISH(bl);
}

// 为结果库生成独立的缓冲列表，此处尚未提交存储事务。
bufferlist inconsistent_obj_wrapper::encode() const
{
  bufferlist bl;
  // 复用向已有列表追加记录的编码入口。
  encode(bl);
  return bl;
}

// 读取对象报告，保留存储端已筛选的错误汇总。
void inconsistent_obj_wrapper::decode(bufferlist::const_iterator& bp)
{
  DECODE_START(2, bp);
  // 显式拒绝早于版本二的对象报告。
  DECODE_OLDEST(2);
  // 先取对象级错误和身份，以便关联随后读出的分片。
  decode(errors, bp);
  decode(object, bp);
  decode(version, bp);
  // 逐项恢复分片，再读独立汇总值，避免重新合并引入被过滤的位。
  decode(shards, bp);
  decode(union_shards.errors, bp);
  DECODE_FINISH(bp);
}

// 以检查时的对象和快照号标识这条快照集异常。
inconsistent_snapset_wrapper::inconsistent_snapset_wrapper(const hobject_t& hoid)
  : inconsistent_snapset_t{object_id_t{hoid.oid.name,
                                       hoid.nspace,
                                       hoid.get_key(),
                                       hoid.snap}}
{}

// 以下置位操作共享公共快照集错误枚举。
using inc_snapset_t = inconsistent_snapset_t;

// 记录发现克隆却找不到对应头对象的情况。
void inconsistent_snapset_wrapper::set_headless()
{
  errors |= inc_snapset_t::HEADLESS_CLONE;
}

// 预期有快照集属性的对象没有提供该属性。
void inconsistent_snapset_wrapper::set_snapset_missing()
{
  errors |= inc_snapset_t::SNAPSET_MISSING;
}

// 标记对象信息不可用，可与解码损坏同时出现。
void inconsistent_snapset_wrapper::set_info_missing()
{
  errors |= inc_snapset_t::INFO_MISSING;
}

// 区分已取得但无法解析的快照集与缺少属性。
void inconsistent_snapset_wrapper::set_snapset_corrupted()
{
  errors |= inc_snapset_t::SNAPSET_CORRUPTED;
}

// 对象信息解析失败时保留损坏证据。
void inconsistent_snapset_wrapper::set_info_corrupted()
{
  errors |= inc_snapset_t::INFO_CORRUPTED;
}

// 将快照集列出但扫描未找到的克隆加入缺失清单。
void inconsistent_snapset_wrapper::set_clone_missing(snapid_t snap)
{
  errors |= inc_snapset_t::CLONE_MISSING;
  // 错误位只能表示存在缺失，另存快照号以定位每个克隆。
  missing.push_back(snap);
}

// 记录扫描实际遇到的额外克隆。
void inconsistent_snapset_wrapper::set_clone(snapid_t snap)
{
  errors |= inc_snapset_t::EXTRA_CLONES;
  // 保留额外克隆的快照号，与缺失清单分开返回。
  clones.push_back(snap);
}

// 标记快照集内部约束不成立，例如存在快照却未设置序号。
void inconsistent_snapset_wrapper::set_snapset_error()
{
  errors |= inc_snapset_t::SNAP_ERROR;
}

// 大小或重叠区间无法与克隆信息对应时共用此标志。
void inconsistent_snapset_wrapper::set_size_mismatch()
{
  errors |= inc_snapset_t::SIZE_MISMATCH;
}

// 版本二在版本一清单后增加原始快照集，旧读者可以跳过尾部。
void inconsistent_snapset_wrapper::encode(bufferlist& bl) const
{
  ENCODE_START(2, 1, bl);
  // 错误掩码和对象身份确定清单归属。
  encode(errors, bl);
  encode(object, bl);
  // 先写额外克隆，再写缺失克隆，两者类型相同但方向相反。
  encode(clones, bl);
  encode(missing, bl);
  // 追加快照集属性的缓冲内容。
  encode(ss_bl, bl);
  ENCODE_FINISH(bl);
}

// 生成可直接交给结果库的单条快照集记录。
bufferlist inconsistent_snapset_wrapper::encode() const
{
  bufferlist bl;
  // 与嵌入其他列表时使用相同的版本封装。
  encode(bl);
  return bl;
}

// 按版本恢复快照集报告，兼容只含两份克隆清单的旧记录。
void inconsistent_snapset_wrapper::decode(bufferlist::const_iterator& bp)
{
  DECODE_START(2, bp);
  // 先恢复错误类别及对象，再按固定次序分开两份清单。
  decode(errors, bp);
  decode(object, bp);
  decode(clones, bp);
  decode(missing, bp);
  // 版本一没有原始快照集字段，不能继续读取下一段作为属性。
  if (struct_v >= 2) {
    decode(ss_bl, bp);
  }
  DECODE_FINISH(bp);
}

// 将一次分页请求写入操作输入，起点只传协议规定的三个字段。
void scrub_ls_arg_t::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  // 区间用于检测翻页期间的 PG 变化，随后指定查询哪类记录。
  encode(interval, bl);
  encode(get_snapsets, bl);
  // 这里没有定位键，也没有完整对象标识的内层版本头。
  encode(start_after.name, bl);
  encode(start_after.nspace, bl);
  encode(start_after.snap, bl);
  // 限额按返回记录条数计算。
  encode(max_return, bl);
  ENCODE_FINISH(bl);
}

// 从操作输入恢复查询条件，格式错误交由主 PG 转成参数错误。
void scrub_ls_arg_t::decode(bufferlist::const_iterator& bp)
{
  DECODE_START(1, bp);
  // 先取得区间和记录类别，实际区间校验由主 PG 执行。
  decode(interval, bp);
  decode(get_snapsets, bp);
  // 只覆盖协议携带的起点字段。
  decode(start_after.name, bp);
  decode(start_after.nspace, bp);
  decode(start_after.snap, bp);
  // 将本页条数上限交给结果库限制遍历。
  decode(max_return, bp);
  DECODE_FINISH(bp);
}

// 打包本次查询的区间和已编码记录，外层无需了解每条的具体类型。
void scrub_ls_result_t::encode(bufferlist& bl) const
{
  ENCODE_START(1, 1, bl);
  // 即便本页为空也携带当前区间。
  encode(interval, bl);
  encode(vals, bl);
  ENCODE_FINISH(bl);
}

// 客户端先解开分页外层，再按请求类型逐条追加，后续记录损坏不会回滚已追加项。
void scrub_ls_result_t::decode(bufferlist::const_iterator& bp)
{
  DECODE_START(1, bp);
  // 提取供下一页回传的区间和本页缓冲列表序列。
  decode(interval, bp);
  decode(vals, bp);
  DECODE_FINISH(bp);
}
