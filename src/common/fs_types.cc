// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/fs_types.h"
#include "common/Formatter.h"
#include "include/ceph_features.h"
#include "include/ceph_fs_encoder.h"
#include "common/ceph_json.h"
#include "include/denc.h"

#include <iostream>

void inodeno_t::dump(ceph::Formatter *f) const {
  f->dump_unsigned("val", val);
}

std::ostream& operator<<(std::ostream& out, const inodeno_t& ino) {
  return out << std::hex << "0x" << ino.val << std::dec;
}

void dump(const ceph_file_layout& l, ceph::Formatter *f)
{
  f->dump_unsigned("stripe_unit", l.fl_stripe_unit);
  f->dump_unsigned("stripe_count", l.fl_stripe_count);
  f->dump_unsigned("object_size", l.fl_object_size);
  if (l.fl_cas_hash)
    f->dump_unsigned("cas_hash", l.fl_cas_hash);
  if (l.fl_object_stripe_unit)
    f->dump_unsigned("object_stripe_unit", l.fl_object_stripe_unit);
  if (l.fl_pg_pool)
    f->dump_unsigned("pg_pool", l.fl_pg_pool);
}

void dump(const ceph_dir_layout& l, ceph::Formatter *f)
{
  f->dump_unsigned("dir_hash", l.dl_dir_hash);
  f->dump_unsigned("unused1", l.dl_unused1);
  f->dump_unsigned("unused2", l.dl_unused2);
  f->dump_unsigned("unused3", l.dl_unused3);
}


// file_layout_t

// 检查文件到对象的条带映射是否可用，存储池是否已指定由调用方另查。
bool file_layout_t::is_valid() const
{
  /* stripe unit, object size must be non-zero, 64k increment */
  // 条带单元以字节计，零值或未按 64 KiB 对齐都无法通过。
  if (!stripe_unit || (stripe_unit & (CEPH_MIN_STRIPE_UNIT-1)))
    return false;
  // 单个对象的字节容量也必须非零且满足相同的对齐要求。
  if (!object_size || (object_size & (CEPH_MIN_STRIPE_UNIT-1)))
    return false;
  /* object size must be a multiple of stripe unit */
  // 每个对象至少容纳一个完整条带单元，不能留下不足一个单元的尾部。
  if (object_size < stripe_unit || object_size % stripe_unit)
    return false;
  /* stripe count must be non-zero */
  // 跨对象轮转至少要有一个对象参与。
  if (!stripe_count)
    return false;
  return true;
}

// 将旧版固定布局转换为内存表示，并恢复旧格式省略的默认语义。
void file_layout_t::from_legacy(const ceph_file_layout& fl)
{
  // 依次取出单元字节数、轮转对象数和单对象容量。
  stripe_unit = fl.fl_stripe_unit;
  stripe_count = fl.fl_stripe_count;
  object_size = fl.fl_object_size;
  // 先按有符号三十二位解释旧池号，再赋给较宽的内存字段。
  pool_id = (int32_t)fl.fl_pg_pool;
  // in the legacy encoding, a zeroed structure was the default and
  // would have pool 0 instead of -1.
  // 只有池号和三个布局参数全零时才还原为未指定池，不能只判断池号。
  if (pool_id == 0 && stripe_unit == 0 && stripe_count == 0 && object_size == 0)
    pool_id = -1;
  // 旧结构没有命名空间，复用布局对象时必须清除上次读入的值。
  pool_ns.clear();
}

// 向旧格式写入可表达的布局字段，命名空间无法随此结构传递。
void file_layout_t::to_legacy(ceph_file_layout *fl) const
{
  // 保留条带映射的三个参数，单位与内存布局一致。
  fl->fl_stripe_unit = stripe_unit;
  fl->fl_stripe_count = stripe_count;
  fl->fl_object_size = object_size;
  // 将当前布局不用的旧字段和保留字段清零，避免带出未初始化内容。
  fl->fl_cas_hash = 0;
  fl->fl_object_stripe_unit = 0;
  fl->fl_unused = 0;
  // in the legacy encoding, pool 0 was undefined.
  // 非负池号写入旧字段，负值统一使用旧格式的零值。
  if (pool_id >= 0)
    fl->fl_pg_pool = pool_id;
  else
    fl->fl_pg_pool = 0;
}

// 根据调用方提供的特性位选择旧版固定结构或带版本头的布局。
void file_layout_t::encode(ceph::buffer::list& bl, uint64_t features) const
{
  using ceph::encode;
  // 对端不支持第二版时只能写出旧结构。
  if ((features & CEPH_FEATURE_FS_FILE_LAYOUT_V2) == 0) {
    ceph_file_layout fl;
    // 旧格式以小端条带单元开头，低字节必须为零才能与版本头区分。
    ceph_assert((stripe_unit & 0xff) == 0);  // first byte must be 0
    // 先转换再编码整个旧结构，写完直接返回以免混入新版字段。
    to_legacy(&fl);
    encode(fl, bl);
    return;
  }

  // 新版将结构版本和最低兼容版本都设为二，并为内容长度留位。
  ENCODE_START(2, 2, bl);
  // 数值字段按固定次序连续写出，解码端按相同顺序逐项读取。
  encode(std::tuple{
    stripe_unit,
    stripe_count,
    object_size,
    pool_id,
  }, bl, 0);
  // 命名空间跟在池号之后，作为布局的一部分单独编码。
  encode(pool_ns, bl);
  // 所有字段写完后回填结构长度。
  ENCODE_FINISH(bl);
}

// 通过首字节自行识别输入格式，无需调用方重传编码时的特性位。
void file_layout_t::decode(ceph::buffer::list::const_iterator& p)
{
  using ceph::decode;
  // 只窥看首字节，旧结构解码仍需从条带单元的第一个字节开始。
  if (*p == 0) {
    ceph_file_layout fl;
    // 先读完整旧结构再转换，避免把后续字段当成新版命名空间。
    decode(fl, p);
    from_legacy(fl);
    return;
  }
  // 非零开头按版本头检查兼容性并确定本结构结束位置。
  DECODE_START(2, p);
  // 读取条带参数、池号和命名空间，格式解码本身不调用布局有效性检查。
  decode(stripe_unit, p);
  decode(stripe_count, p);
  decode(object_size, p);
  decode(pool_id, p);
  decode(pool_ns, p);
  // 按版本头标明的边界结束，外层可继续读取下一个字段。
  DECODE_FINISH(p);
}

void file_layout_t::dump(ceph::Formatter *f) const
{
  f->dump_unsigned("stripe_unit", stripe_unit);
  f->dump_unsigned("stripe_count", stripe_count);
  f->dump_unsigned("object_size", object_size);
  f->dump_int("pool_id", pool_id);
  f->dump_string("pool_ns", pool_ns);
}

// 从 JSON 恢复完整布局，五个字段均按必填项读取。
void file_layout_t::decode_json(JSONObj *obj){

    // 按字段名逐项写入成员，后续字段解码失败时先前赋值不会自动撤销。
    JSONDecoder::decode_json("stripe_unit", stripe_unit, obj, true);
    JSONDecoder::decode_json("stripe_count", stripe_count, obj, true);
    JSONDecoder::decode_json("object_size", object_size, obj, true);
    // 池号与命名空间分别读取，即使命名空间为空也要求提供该字段。
    JSONDecoder::decode_json("pool_id", pool_id, obj, true);
    JSONDecoder::decode_json("pool_ns", pool_ns, obj, true);
}

std::list<file_layout_t> file_layout_t::generate_test_instances()
{
  std::list<file_layout_t> o;
  o.emplace_back();
  o.emplace_back();
  o.back().stripe_unit = 4096;
  o.back().stripe_count = 16;
  o.back().object_size = 1048576;
  o.back().pool_id = 3;
  o.back().pool_ns = "myns";
  return o;
}

std::ostream& operator<<(std::ostream& out, const file_layout_t &layout)
{
  ceph::JSONFormatter f;
  layout.dump(&f);
  f.flush(out);
  return out;
}
