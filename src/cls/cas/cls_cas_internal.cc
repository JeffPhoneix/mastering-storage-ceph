// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls_cas_internal.h"


// 复制时沿用赋值的编解码路径，使新表独立持有具体实现。
chunk_refs_t::chunk_refs_t(const chunk_refs_t& other)
{
  // 从来源表恢复相同的表示粒度及记录。
  *this = other;
}

// 通过带类型标记的编码复制多态引用表。
chunk_refs_t& chunk_refs_t::operator=(const chunk_refs_t& other)
{
  // this is inefficient, but easy.
  bufferlist bl;
  // 在替换当前实现前先完整保存来源，自赋值也先读完旧表。
  other.encode(bl);
  auto p = bl.cbegin();
  // 按编码中的类型构造新实现，无需共享来源的指针。
  decode(p);
  return *this;
}

// 清空记录时同时恢复到可以区分完整对象的粒度。
void chunk_refs_t::clear()
{
  // default to most precise impl
  // 替换独占指针并释放旧表，后续新增引用从空集合开始。
  r.reset(new chunk_refs_by_object_t);
}


// 按现有粒度编码，常规属性写回不会因为长度自动降级。
void chunk_refs_t::encode(ceph::buffer::list& bl) const
{
  bufferlist t;
  // 先在临时缓冲区形成具体表示的载荷。
  _encode_r(t);
  // 给载荷补上外层版本和类型，追加到调用者的缓冲区。
  _encode_final(bl, t);
}

// 根据当前实现报告的类型选择匹配的编码器。
void chunk_refs_t::_encode_r(ceph::bufferlist& bl) const
{
  using ceph::encode;
  // 类型标记必须与实际对象一致，下面的指针转换依赖这一点。
  switch (r->get_type()) {
  case TYPE_BY_OBJECT:
    // 完整表逐条保留重复的来源对象。
    encode(*(chunk_refs_by_object_t*)r.get(), bl);
    break;
  case TYPE_BY_HASH:
    // 哈希表需要同时保存掩码位数，供后续匹配使用。
    encode(*(chunk_refs_by_hash_t*)r.get(), bl);
    break;
  case TYPE_BY_POOL:
    // 池级表仅携带总数和各池计数。
    encode(*(chunk_refs_by_pool_t*)r.get(), bl);
    break;
  case TYPE_COUNT:
    // 最粗粒度只编码总数。
    encode(*(chunk_refs_count_t*)r.get(), bl);
    break;
  default:
    // 进程内出现未支持的实现类型时终止，不能写出无法识别的属性。
    ceph_abort("unrecognized ref type");
  }
}

// 尝试在给定字节预算内编码，降级会直接改变当前表并丢失来源细节。
void chunk_refs_t::dynamic_encode(ceph::buffer::list& bl, size_t max)
{
  bufferlist t;
  // 每轮重新编码当前表示，预算必须容得下最小表示及预留开销。
  while (true) {
    // 以本轮实际载荷长度判断是否还需降低精度。
    _encode_r(t);
    // account for the additional overhead in _encode_final
    // 比较时额外预留八字节，未计入目标缓冲区已有的数据。
    if (t.length() + 8 <= max) {
      // 预算足够就复用本轮载荷，避免再次编码。
      break;
    }
    // downgrade resolution
    std::unique_ptr<refs_t> n;
    // 仅剩总数时没有进一步降级分支，预算仍不足会反复重试。
    switch (r->get_type()) {
    case TYPE_BY_OBJECT:
      // 先按池和完整哈希聚合，同键来源从此无法区分。
      r.reset(new chunk_refs_by_hash_t(
		static_cast<chunk_refs_by_object_t*>(r.get())));
      break;
    case TYPE_BY_HASH:
      // 每轮只减少一位，无法继续缩位时才丢弃哈希信息。
      if (!static_cast<chunk_refs_by_hash_t*>(r.get())->shrink()) {
	// 把剩余哈希桶按池汇总，保留原有总数。
	r.reset(new chunk_refs_by_pool_t(
		  static_cast<chunk_refs_by_hash_t*>(r.get())));
      }
      break;
    case TYPE_BY_POOL:
      // 连池级表也放不下时仅保留总引用次数。
      r.reset(new chunk_refs_count_t(r.get()));
      break;
    }
    // 丢弃超出预算的旧载荷，避免下轮长度包含前一次结果。
    t.clear();
  }
  // 将最终选定的类型与对应载荷一起写出。
  _encode_final(bl, t);
}

// 为不同粒度共用同一个版本化外层格式。
void chunk_refs_t::_encode_final(bufferlist& bl, bufferlist& t) const
{
  ENCODE_START(1, 1, bl);
  // 类型字节决定读端如何解释紧随其后的载荷。
  encode(r->get_type(), bl);
  // 将临时缓冲区的内容移入输出，避免逐条重写引用。
  bl.claim_append(t);
  // 回填包含类型和载荷的外层长度。
  ENCODE_FINISH(bl);
}

// 从属性的外层版本和类型恢复具体引用表。
void chunk_refs_t::decode(ceph::buffer::list::const_iterator& p)
{
  DECODE_START(1, p);
  uint8_t t;
  // 先取单字节类型，再按对应的内部格式读取。
  decode(t, p);
  switch (t) {
  case TYPE_BY_OBJECT:
    {
      // 为完整来源集合分配独立实例。
      auto n = new chunk_refs_by_object_t();
      // 先解码重复来源记录，成功后才交给独占指针。
      decode(*n, p);
      // 替换旧表，后续按完整对象匹配。
      r.reset(n);
    }
    break;
  case TYPE_BY_HASH:
    {
      // 用空哈希表接收总数、位宽和各桶记录。
      auto n = new chunk_refs_by_hash_t();
      // 恢复写入时的哈希精度，不能用默认位宽查找旧桶。
      decode(*n, p);
      // 接管已解码的哈希表并释放旧实现。
      r.reset(n);
    }
    break;
  case TYPE_BY_POOL:
    {
      // 池级载荷已无法还原对象身份。
      auto n = new chunk_refs_by_pool_t();
      // 读回独立保存的总数和各池计数。
      decode(*n, p);
      // 后续增减只按池号定位记录。
      r.reset(n);
    }
    break;
  case TYPE_COUNT:
    {
      // 纯计数载荷不需要来源索引。
      auto n = new chunk_refs_count_t();
      // 读取唯一的总引用数。
      decode(*n, p);
      // 切换到只按总数扣减的实现。
      r.reset(n);
    }
    break;
  default:
    // 未支持的类型包括仅声明的 TYPE_BY_PARTIAL，读属性时该异常会转为输入输出错误。
    throw ceph::buffer::malformed_input(
      std::string("unrecognized chunk ref encoding type ") +
      stringify((int)t));
  }
  // 按外层记录边界结束解码，跳过兼容版本的尾部字段。
  DECODE_FINISH(p);
}
