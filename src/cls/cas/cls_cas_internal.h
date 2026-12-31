// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <string>

#include "boost/variant.hpp"

#include "include/stringify.h"
#include "common/Formatter.h"
#include "common/hobject.h"

// 目标分块用这一扩展属性保存来源引用表，清单本身属于来源对象。
#define CHUNK_REFCOUNT_ATTR "chunk_refs"


// public type

// 统一封装分块的引用记录，匹配来源的能力取决于当前表示。
struct chunk_refs_t {
  // 这些数值写入属性，读端据此选择具体解码器。
  enum {
    // 保留每一次引用的完整来源对象。
    TYPE_BY_OBJECT = 1,
    // 将同池且保留的哈希位相同的来源归为一桶。
    TYPE_BY_HASH = 2,
    // 此编号只有声明，当前编解码分派没有对应实现。
    TYPE_BY_PARTIAL = 3,
    // 仅按来源池区分引用。
    TYPE_BY_POOL = 4,
    // 只保留总数，无法再检查引用者身份。
    TYPE_COUNT = 5,
  };
  static const char *type_name(int t) {
    switch (t) {
    case TYPE_BY_OBJECT: return "by_object";
    case TYPE_BY_HASH: return "by_hash";
    case TYPE_BY_POOL: return "by_pool";
    case TYPE_COUNT: return "count";
    default: return "???";
    }
  }

  // 各种引用表示共用的接口，扣减能否命中由具体表示决定。
  struct refs_t {
    // 允许独占指针在更换粒度时通过基类释放具体表。
    virtual ~refs_t() {}
    // 返回外层编码需要的单字节类型。
    virtual uint8_t get_type() const = 0;
    // 最后一次释放后由服务端据此判断是否删除分块。
    virtual bool empty() const = 0;
    // 返回引用次数，多个来源可能归入同一条记录。
    virtual uint64_t count() const = 0;
    // 每次调用为指定来源增加一次引用。
    virtual void get(const hobject_t& o) = 0;
    // 当前粒度下没有可扣记录时返回假且不扣减。
    virtual bool put(const hobject_t& o) = 0;
    virtual void dump(Formatter *f) const = 0;
    virtual std::string describe_encoding() const {
      return type_name(get_type());
    }
  };

  // 每张表独占一个实现，切换表示时旧索引随之释放。
  std::unique_ptr<refs_t> r;

  // 新表从可以精确核对来源的表示开始。
  chunk_refs_t() {
    // 初始化为空的对象多重集合。
    clear();
  }
  // 复制得到独立的记录和相同的粒度。
  chunk_refs_t(const chunk_refs_t& other);

  // 赋值会用来源表的表示替换当前实现。
  chunk_refs_t& operator=(const chunk_refs_t&);

  // 丢弃全部记录及已降低的精度。
  void clear();

  // 查询当前表示，以便选择对应的编解码路径。
  int get_type() const {
    return r->get_type();
  }
  std::string describe_encoding() const {
    return r->describe_encoding();
  }

  // 将判空交给具体实现，池表和哈希表检查的是索引是否为空。
  bool empty() const {
    return r->empty();
  }
  // 取得总引用次数，不能用桶数代替。
  uint64_t count() const {
    return r->count();
  }

  // 新增时沿用当前粒度，已丢弃的身份信息不会恢复。
  void get(const hobject_t& o) {
    r->get(o);
  }
  // 尝试释放一次引用，并在粗粒度总数归零后恢复精确表示。
  bool put(const hobject_t& o) {
    // 保存实际匹配结果，切换表示不能改变本次扣减的返回值。
    bool ret = r->put(o);
    // 只在粗粒度表已无剩余计数时重建索引，非空时无法反推来源。
    if (r->get_type() != TYPE_BY_OBJECT &&
	r->count() == 0) {
      clear();      // reset to full resolution, yay
    }
    // 返回底层扣减结果，调用者据此区分无链接与成功释放。
    return ret;
  }

  // 仅编码当前实现的内部载荷，供长度判断和正常写回共用。
  void _encode_r(bufferlist& bl) const;
  // 将类型标记和临时载荷封装为一条属性记录。
  void _encode_final(bufferlist& bl, bufferlist& t) const;
  // 按字节预算就地降低粒度，调用者需为纯计数表示留出足够空间。
  void dynamic_encode(ceph::buffer::list& bl, size_t max);
  // 保持粒度不变地追加一条完整记录。
  void encode(ceph::buffer::list& bl) const;
  // 从迭代器当前位置读取记录并替换当前表示。
  void decode(ceph::buffer::list::const_iterator& p);

  void dump(Formatter *f) const {
    r->dump(f);
  }
  static std::list<chunk_refs_t> generate_test_instances() {
    std::list<chunk_refs_t> ls;
    ls.emplace_back();
    return ls;
  }
};
// 将引用表接入扩展属性使用的通用编解码接口。
WRITE_CLASS_ENCODER(chunk_refs_t)


// encoding specific types
// these are internal and should generally not be used directly

// 精确表示按完整对象标识匹配，允许同一来源多次引用。
struct chunk_refs_by_object_t : public chunk_refs_t::refs_t {
  // 每个元素代表一次引用，重复键也占独立位置。
  std::multiset<hobject_t> by_object;

  // 外层用此类型标记识别完整对象集合。
  uint8_t get_type() const {
    return chunk_refs_t::TYPE_BY_OBJECT;
  }
  // 最后一个元素移除后才允许删块。
  bool empty() const override {
    return by_object.empty();
  }
  // 集合大小包含重复来源的每一次引用。
  uint64_t count() const override {
    return by_object.size();
  }
  // 每次插入都新增一条记录，不对相同对象去重。
  void get(const hobject_t& o) override {
    by_object.insert(o);
  }
  // 仅释放指定对象的一次引用。
  bool put(const hobject_t& o) override {
    // 找到一个匹配位置即可，不需要枚举同名记录。
    auto p = by_object.find(o);
    // 来源不存在时保持其他对象的引用不变。
    if (p == by_object.end()) {
      return false;
    }
    // 按迭代器删除单条，按键删除会同时清掉重复引用。
    by_object.erase(p);
    return true;
  }
  // 用独立的版本头封装精确来源表。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    // 整体编码多重集合以保留相同来源的出现次数。
    encode(by_object, bl);
    ENCODE_FINISH(bl);
  }
  // 按记录版本恢复精确表示。
  void decode(bufferlist::const_iterator& p) {
    DECODE_START(1, p);
    // 解码后每条记录仍可单独扣减。
    decode(by_object, p);
    DECODE_FINISH(p);
  }
  void dump(Formatter *f) const override {
    f->dump_string("type", "by_object");
    f->dump_unsigned("count", by_object.size());
    f->open_array_section("refs");
    for (auto& i : by_object) {
      f->dump_object("ref", i);
    }
    f->close_section();
  }
  static std::list<chunk_refs_by_object_t> generate_test_instances() {
    std::list<chunk_refs_by_object_t> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().by_object.insert(hobject_t(sobject_t("foo", CEPH_NOSNAP)));
    ls.back().by_object.insert(hobject_t(sobject_t("bar", CEPH_NOSNAP)));
    return ls;
  }
};
// 对象级载荷使用常规的版本化编解码接口。
WRITE_CLASS_ENCODER(chunk_refs_by_object_t)

// 哈希表示保留来源池及部分或全部哈希位，不能区分同桶对象。
struct chunk_refs_by_hash_t : public chunk_refs_t::refs_t {
  // 总次数单独维护，缩位时不按桶重新统计。
  uint64_t total = 0;
  // 初始保留全部三十二位，每轮缩位减少一位。
  uint32_t hash_bits = 32;          ///< how many bits of mask to encode
  // 键为池号和掩码截取的低位，值为此桶的引用次数。
  std::map<std::pair<int64_t,uint32_t>,uint64_t> by_hash;

  // 解码前以空索引和默认位宽开始。
  chunk_refs_by_hash_t() {}
  // 从精确表降级时按完整哈希进行首次归组。
  chunk_refs_by_hash_t(const chunk_refs_by_object_t *o) {
    // 继承含重复来源的总引用数。
    total = o->count();
    // 逐条遍历来源集合，相同对象的多次出现也参与计数。
    for (auto& i : o->by_object) {
      // 同池同哈希的记录累加到一个桶。
      by_hash[std::make_pair(i.pool, i.get_hash())]++;
    }
  }

  std::string describe_encoding() const {
    using namespace std::literals;
    return "by_hash("s + stringify(hash_bits) + " bits)";
  }

  // 生成保留低位的掩码，与对象按位反转后的排序方向一致。
  uint32_t mask() {
    // with the hobject_t reverse-bitwise sort, the least significant
    // hash values are actually the most significant, so preserve them
    // as we lose resolution.
    // 正常缩位路径将有效位数保持在一到三十二之间。
    return 0xffffffff >> (32 - hash_bits);
  }

  // 尝试少保留一个哈希位，返回值仅说明是否完成缩位。
  bool shrink() {
    // 至少留一位，再缩减就由外层改用池级表示。
    if (hash_bits <= 1) {
      return false;
    }
    // 先调整位宽，再用新的掩码重建索引。
    hash_bits--;
    std::map<std::pair<int64_t,uint32_t>,uint64_t> old;
    // 将原桶移到临时表，避免遍历时混入新键。
    old.swap(by_hash);
    // 本轮所有旧键都使用相同的低位掩码。
    auto m = mask();
    // 按原键顺序把每个桶映射到缩位后的键。
    for (auto& i : old) {
      // 此处直接赋值，同池旧桶映射到同一新键时后者覆盖前者，独立总数保持不变。
      by_hash[std::make_pair(i.first.first, i.first.second & m)] = i.second;
    }
    return true;
  }

  // 哈希位数由载荷保存，外层只标识哈希类型。
  uint8_t get_type() const {
    return chunk_refs_t::TYPE_BY_HASH;
  }
  // 判空只看桶表，缩位发生覆盖时可能与总数是否归零不同。
  bool empty() const override {
    return by_hash.empty();
  }
  // 直接返回单独维护的总数，无需遍历所有桶。
  uint64_t count() const override {
    return total;
  }
  // 按当前位宽为来源增加一次引用。
  void get(const hobject_t& o) override {
    // 取来源哈希低位并按池隔离，首次命中时创建桶。
    by_hash[std::make_pair(o.pool, o.get_hash() & mask())]++;
    // 桶内次数与全表次数各增加一次。
    ++total;
  }
  // 释放只验证桶是否存在，无法确认桶内是哪一个对象。
  bool put(const hobject_t& o) override {
    // 使用与增加引用时相同的掩码定位桶。
    auto p = by_hash.find(std::make_pair(o.pool, o.get_hash() & mask()));
    // 找不到桶就返回失败，不改变总数。
    if (p == by_hash.end()) {
      return false;
    }
    // 扣除一次后移除空桶，避免下次继续扣减。
    if (--p->second == 0) {
      by_hash.erase(p);
    }
    // 只有命中桶时才同步减少总数。
    --total;
    return true;
  }
  DENC_HELPERS
  // 按固定开销和桶数估算编码所需的缓冲区字节数。
  void bound_encode(size_t& p) const {
    p += 6 + sizeof(uint64_t) + by_hash.size() * (10 + 10);
  }
  // 将总数、位宽和变长桶记录连续写出。
  void encode(::ceph::buffer::list::contiguous_appender& p) const {
    DENC_START(1, 1, p);
    // 独立保存总数，读端不从桶记录推算。
    denc_varint(total, p);
    // 记录有效位数，读端据此确定每条哈希占用的字节数。
    denc_varint(hash_bits, p);
    // 记录桶数以确定解码循环次数。
    denc_varint(by_hash.size(), p);
    // 位数向上取整到整字节，例如九位占两字节。
    int hash_bytes = (hash_bits + 7) / 8;
    // 每个桶顺序写入池号、截短的哈希和次数。
    for (auto& i : by_hash) {
      // 池号使用有符号变长编码。
      denc_signed_varint(i.first.first, p);
      // this may write some bytes past where we move cursor too; harmless!
      // 按小端写入，游标只越过需要保留的低位字节。
      *(ceph_le32*)p.get_pos_add(hash_bytes) = i.first.second;
      // 从截短哈希的末尾继续写入该桶的变长计数。
      denc_varint(i.second, p);
    }
    DENC_FINISH(p);
  }
  // 按写入时的位宽还原每个池内的哈希桶。
  void decode(::ceph::buffer::ptr::const_iterator& p) {
    DENC_START(1, 1, p);
    // 先恢复全表次数及决定记录宽度的有效位数。
    denc_varint(total, p);
    denc_varint(hash_bits, p);
    uint64_t n;
    // 读取桶数，不能用总引用次数控制循环。
    denc_varint(n, p);
    // 与编码端相同地向上取整，确定每轮读取的字节数。
    int hash_bytes = (hash_bits + 7) / 8;
    // 每轮恢复一条桶记录，直到声明的桶数耗尽。
    while (n--) {
      int64_t poolid;
      // 先清零未存储的高位，短哈希才能扩展为三十二位键。
      ceph_le32 hash{0};
      uint64_t count;
      // 先读取有符号池号，确定哈希所属的池。
      denc_signed_varint(poolid, p);
      // 只复制有效字节并同步推进输入游标。
      memcpy(&hash, p.get_pos_add(hash_bytes), hash_bytes);
      // 哈希后紧接该桶计数。
      denc_varint(count, p);
      // 按池号和还原后的哈希建立索引，不再累加总数。
      by_hash[std::make_pair(poolid, (uint32_t)hash)] = count;
    }
    DENC_FINISH(p);
  }
  void dump(Formatter *f) const override {
    f->dump_string("type", "by_hash");
    f->dump_unsigned("count", total);
    f->dump_unsigned("hash_bits", hash_bits);
    f->open_array_section("refs");
    for (auto& i : by_hash) {
      f->open_object_section("hash");
      f->dump_int("pool", i.first.first);
      f->dump_unsigned("hash", i.first.second);
      f->dump_unsigned("count", i.second);
      f->close_section();
    }
    f->close_section();
  }
};
// 为哈希表示接入连续缓冲区编解码。
WRITE_CLASS_DENC(chunk_refs_by_hash_t)

// 池级表示合并同一池内的所有来源，放弃哈希位置。
struct chunk_refs_by_pool_t : public chunk_refs_t::refs_t {
  // 独立保留转换前的总引用次数。
  uint64_t total = 0;
  // 每个来源池号对应一项引用计数。
  std::map<int64_t,uint64_t> by_pool;

  // 解码时从空的池索引开始。
  chunk_refs_by_pool_t() {}
  // 哈希精度无法再降低时按来源池汇总。
  chunk_refs_by_pool_t(const chunk_refs_by_hash_t *o) {
    // 直接继承旧总数，即使它与桶内计数之和不同。
    total = o->count();
    // 遍历保留下来的哈希桶，同一池可能出现多次。
    for (auto& i : o->by_hash) {
      // 按键的池号部分累加，丢弃哈希部分。
      by_pool[i.first.first] += i.second;
    }
  }

  // 类型标记指示载荷只含池级明细。
  uint8_t get_type() const {
    return chunk_refs_t::TYPE_BY_POOL;
  }
  // 池索引没有记录时判空。
  bool empty() const override {
    return by_pool.empty();
  }
  // 读取总次数，无需对各池求和。
  uint64_t count() const override {
    return total;
  }
  // 为来源池及全表各增加一次引用。
  void get(const hobject_t& o) override {
    // 新池从零开始计数，同池的不同对象共用此项。
    ++by_pool[o.pool];
    ++total;
  }
  // 只要来源池仍有记录即可扣减一次。
  bool put(const hobject_t& o) override {
    // 查找时只使用池号，无法核对对象名。
    auto p = by_pool.find(o.pool);
    // 池不存在时拒绝释放，不创建零值记录。
    if (p == by_pool.end()) {
      return false;
    }
    // 先扣减池内次数，再检查是否应移除该池。
    --p->second;
    // 清理已耗尽的池，便于通过索引判空。
    if (p->second == 0) {
      by_pool.erase(p);
    }
    // 成功扣减后再更新全表总数。
    --total;
    return true;
  }
  // 根据池的数量估算变长记录所需的字节数。
  void bound_encode(size_t& p) const {
    p += 6 + sizeof(uint64_t) + by_pool.size() * (9 + 9);
  }
  DENC_HELPERS
  // 写出全表总数以及每个来源池的计数。
  void encode(::ceph::buffer::list::contiguous_appender& p) const {
    DENC_START(1, 1, p);
    // 总引用次数与池条目数分开编码。
    denc_varint(total, p);
    denc_varint(by_pool.size(), p);
    // 每轮写入一对有符号池号和无符号引用次数。
    for (auto& i : by_pool) {
      denc_signed_varint(i.first, p);
      denc_varint(i.second, p);
    }
    DENC_FINISH(p);
  }
  // 从连续缓冲区恢复池级表示。
  void decode(::ceph::buffer::ptr::const_iterator& p) {
    DENC_START(1, 1, p);
    // 总数直接来自载荷，后续只填充池索引。
    denc_varint(total, p);
    uint64_t n;
    // 以池条目数限制读取范围。
    denc_varint(n, p);
    // 每轮读取一个池号及其对应的次数。
    while (n--) {
      int64_t poolid;
      uint64_t count;
      // 按写入时的符号约定依次解出键和值。
      denc_signed_varint(poolid, p);
      denc_varint(count, p);
      // 将该池的计数放回索引。
      by_pool[poolid] = count;
    }
    DENC_FINISH(p);
  }
  void dump(Formatter *f) const override {
    f->dump_string("type", "by_pool");
    f->dump_unsigned("count", total);
    f->open_array_section("pools");
    for (auto& i : by_pool) {
      f->open_object_section("pool");
      f->dump_unsigned("pool_id", i.first);
      f->dump_unsigned("count", i.second);
      f->close_section();
    }
    f->close_section();
  }
};
// 为池级表示接入连续缓冲区编解码。
WRITE_CLASS_DENC(chunk_refs_by_pool_t)


// 最粗粒度只保留总次数，无法判断具体来源是否曾经引用。
struct chunk_refs_count_t : public chunk_refs_t::refs_t {
  // 零表示没有剩余引用。
  uint64_t total = 0;

  // 默认构造得到空计数，供解码使用。
  chunk_refs_count_t() {}
  // 从旧表示转换时仅提取总数。
  chunk_refs_count_t(const refs_t *old) {
    // 放弃所有来源索引，后续释放不再按池匹配。
    total = old->count();
  }

  // 类型标记指示读端仅解码一个计数。
  uint8_t get_type() const {
    return chunk_refs_t::TYPE_COUNT;
  }
  // 此表示没有索引，判空直接检查总数。
  bool empty() const override {
    return total == 0;
  }
  // 返回全部来源共享的剩余次数。
  uint64_t count() const override {
    return total;
  }
  // 增加一次计数，来源参数不参与记账。
  void get(const hobject_t& o) override {
    ++total;
  }
  // 任意来源都能释放一次尚存的引用。
  bool put(const hobject_t& o) override {
    // 零值时拒绝扣减，防止无符号计数下溢。
    if (!total) {
      return false;
    }
    // 成功时只减一次，最后一次扣减会触发外层恢复精确表示。
    --total;
    return true;
  }
  // 用版本头封装唯一的计数字段。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    // 直接编码六十四位总数，不附加来源明细。
    encode(total, bl);
    ENCODE_FINISH(bl);
  }
  // 从版本化记录读取纯计数表示。
  void decode(bufferlist::const_iterator& p) {
    DECODE_START(1, p);
    // 恢复剩余次数，无需重建任何索引。
    decode(total, p);
    DECODE_FINISH(p);
  }
  void dump(Formatter *f) const override {
    f->dump_string("type", "count");
    f->dump_unsigned("count", total);
  }
  static std::list<chunk_refs_count_t> generate_test_instances() {
    std::list<chunk_refs_count_t> o;
    o.emplace_back();
    o.emplace_back();
    o.back().total = 123;
    return o;
  }
};
// 纯计数载荷使用常规编解码接口。
WRITE_CLASS_ENCODER(chunk_refs_count_t)

