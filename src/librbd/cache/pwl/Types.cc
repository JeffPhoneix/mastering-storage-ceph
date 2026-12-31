// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <iostream>
#include "Types.h"
#include "common/ceph_context.h"
#include "common/Formatter.h"
#include "include/Context.h"
#include "include/stringify.h"

#define dout_subsys ceph_subsys_rbd_pwl
#undef dout_prefix
#define dout_prefix *_dout << "librbd::cache::pwl::Types: " << this << " " \
                           <<  __func__ << ": "
using ceph::Formatter;

namespace librbd {
namespace cache {
namespace pwl {

// 在创建者安排的作用域末尾统一触发回调，避免在持锁阶段重入。
DeferredContexts::~DeferredContexts() {
  // 以零完成所有登记项，具体工作由各自的回调启动。
  finish_contexts(nullptr, contexts, 0);
}

// 按登记顺序暂存上下文，不在调用点触发完成。
void DeferredContexts::add(Context* ctx) {
  contexts.push_back(ctx);
}

/*
 * A BlockExtent identifies a range by first and last.
 *
 * An Extent ("image extent") identifies a range by start and length.
 *
 * The ImageDispatch interface is defined in terms of image extents, and
 * requires no alignment of the beginning or end of the extent. We
 * convert between image and block extents here using a "block size"
 * of 1.
 */
// 映射以单字节为单位，无需对镜像请求做设备块对齐。
BlockExtent convert_to_block_extent(uint64_t offset_bytes, uint64_t length_bytes)
{
  // 结束偏移指向范围之后的第一个字节。
  return BlockExtent(offset_bytes,
                     offset_bytes + length_bytes);
}

// 用整段镜像长度建键，重复模式只占少量载荷也要覆盖整个范围。
BlockExtent WriteLogCacheEntry::block_extent() {
  return convert_to_block_extent(image_offset_bytes, write_bytes);
}

// 取回记录所属的镜像字节起点。
uint64_t WriteLogCacheEntry::get_offset_bytes() {
  return image_offset_bytes;
}

// 返回逻辑修改量，丢弃也可能有非零长度。
uint64_t WriteLogCacheEntry::get_write_bytes() {
  return write_bytes;
}

#ifdef WITH_RBD_SSD_CACHE
void WriteLogCacheEntry::dump(Formatter *f) const {
  f->dump_unsigned("sync_gen_number", sync_gen_number);
  f->dump_unsigned("write_sequence_number", write_sequence_number);
  f->dump_unsigned("image_offset_bytes", image_offset_bytes);
  f->dump_unsigned("write_bytes", write_bytes);
  f->dump_unsigned("write_data_pos", write_data_pos);
  f->dump_bool("entry_valid", is_entry_valid());
  f->dump_bool("sync_point", is_sync_point());
  f->dump_bool("sequenced", is_sequenced());
  f->dump_bool("has_data", has_data());
  f->dump_bool("discard", is_discard());
  f->dump_bool("writesame", is_writesame());
  f->dump_unsigned("ws_datalen", ws_datalen);
  f->dump_unsigned("entry_index", entry_index);
}

std::list<WriteLogCacheEntry> WriteLogCacheEntry::generate_test_instances() {
  std::list<WriteLogCacheEntry> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().sync_gen_number = 1;
  ls.back().write_sequence_number = 1;
  ls.back().image_offset_bytes = 1;
  ls.back().write_bytes = 1;
  ls.back().write_data_pos = 1;
  ls.back().set_entry_valid(true);
  ls.back().set_sync_point(true);
  ls.back().set_sequenced(true);
  ls.back().set_has_data(true);
  ls.back().set_discard(true);
  ls.back().set_writesame(true);
  ls.back().ws_datalen = 1;
  ls.back().entry_index = 1;
  return ls;
}

void WriteLogPoolRoot::dump(Formatter *f) const {
  f->dump_unsigned("layout_version", layout_version);
  f->dump_unsigned("cur_sync_gen", cur_sync_gen);
  f->dump_unsigned("pool_size", pool_size);
  f->dump_unsigned("flushed_sync_gen", flushed_sync_gen);
  f->dump_unsigned("block_size", block_size);
  f->dump_unsigned("num_log_entries", num_log_entries);
  f->dump_unsigned("first_free_entry", first_free_entry);
  f->dump_unsigned("first_valid_entry", first_valid_entry);
}

std::list<WriteLogPoolRoot> WriteLogPoolRoot::generate_test_instances() {
  std::list<WriteLogPoolRoot> ls;
  ls.emplace_back();
  ls.emplace_back();
  ls.back().layout_version = 2;
  ls.back().cur_sync_gen = 1;
  ls.back().pool_size = 1024;
  ls.back().flushed_sync_gen = 1;
  ls.back().block_size = 4096;
  ls.back().num_log_entries = 10000000;
  ls.back().first_free_entry = 1;
  ls.back().first_valid_entry = 0;
  return ls;
}
#endif

std::ostream& operator<<(std::ostream& os,
                         const WriteLogCacheEntry &entry) {
  os << "entry_valid=" << entry.is_entry_valid()
     << ", sync_point=" << entry.is_sync_point()
     << ", sequenced=" << entry.is_sequenced()
     << ", has_data=" << entry.has_data()
     << ", discard=" << entry.is_discard()
     << ", writesame=" << entry.is_writesame()
     << ", sync_gen_number=" << entry.sync_gen_number
     << ", write_sequence_number=" << entry.write_sequence_number
     << ", image_offset_bytes=" << entry.image_offset_bytes
     << ", write_bytes=" << entry.write_bytes
     << ", ws_datalen=" << entry.ws_datalen
     << ", entry_index=" << entry.entry_index;
  return os;
}

// 单次扫描同时得到请求字节总量与连续保护范围。
template <typename ExtentsType>
ExtentsSummary<ExtentsType>::ExtentsSummary(const ExtentsType &extents)
  : total_bytes(0), first_image_byte(0), last_image_byte(0)
{
  // 没有分段时沿用三个零值，避免访问不存在的首段。
  if (extents.empty()) return;
  /* These extents refer to image offsets between first_image_byte
   * and last_image_byte, inclusive, but we don't guarantee here
   * that they address all of those bytes. There may be gaps. */
  // 首段即使长度为零也先参与边界初始化，循环只跳过后续的零长度更新。
  first_image_byte = extents.front().first;
  // 实际保存的是排他右端，与后续相减求长度的约定一致。
  last_image_byte = first_image_byte + extents.front().second;
  // 扫描包含首段，以便把它的长度也算入总量。
  for (auto &extent : extents) {
    /* Ignore zero length extents */
    // 零长度段不增加总量，也不在循环内扩展范围。
    if (extent.second) {
      // 按每段实际传输量累加，不把空洞纳入请求字节。
      total_bytes += extent.second;
      // 输入可能乱序，较晚出现的段也能把左端向前移。
      if (extent.first < first_image_byte) {
        first_image_byte = extent.first;
      }
      // 比较每段的结束位置，起点靠前的长段也可能伸得更远。
      if ((extent.first + extent.second) > last_image_byte) {
        last_image_byte = extent.first + extent.second;
      }
    }
  }
}

// 屏障用从零开始的最大长度与普通镜像请求互斥。
io::Extent whole_volume_extent() {
  return io::Extent({0, std::numeric_limits<uint64_t>::max()});
}

// 镜像接口第二项为长度，转换后才可与映射区间比较。
BlockExtent block_extent(const io::Extent& image_extent) {
  return convert_to_block_extent(image_extent.first, image_extent.second);
}

// 延后通知原回调，同时保留已有的失败状态。
Context * override_ctx(int r, Context *ctx) {
  // 仅负值需要覆盖后续结果，成功路径无需额外分配。
  if (r < 0) {
    /* Override next_ctx status with this error */
    return new LambdaContext(
      [r, ctx](int _r) {
        // 等包装回调被触发再转交原错误，忽略本次传入的状态。
        ctx->complete(r);
      });
  } else {
    // 没有旧错误时直接保留下游传来的结果。
    return ctx;
  }
}

// 将实例地址加入锁名以区分并存的缓存对象。
std::string unique_lock_name(const std::string &name, void *address) {
  return name + " (" + stringify(address) + ")";
}

} // namespace pwl
} // namespace cache
} // namespace librbd

template class librbd::cache::pwl::ExtentsSummary<librbd::io::Extents>;
