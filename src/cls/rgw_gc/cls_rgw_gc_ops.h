// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "cls/rgw/cls_rgw_types.h"
#include "cls_rgw_gc_const.h"
#include "include/rados/cls_traits.hpp"

// 初始化请求把队列空间和延期配额作为两个独立限制传给对象类。
struct cls_rgw_gc_queue_init_op {
  // 通用队列另计头部空间，这里只给数据区字节数。
  uint64_t size;
  // 零配额不允许新增延期标签，正常入队不占这项配额。
  uint64_t num_deferred_entries{0};

  // 默认构造未给容量赋值，发送前须由调用者填写。
  cls_rgw_gc_queue_init_op() {}

  // 按第一版格式封装初始化参数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写容量再写配额，两项均按无符号六十四位传输。
    encode(size, bl);
    encode(num_deferred_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按发送顺序读取两个限制。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 先还原数据区大小，后一项才用于初始化延期元数据。
    decode(size, bl);
    decode(num_deferred_entries, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("size", size);
    f->dump_unsigned("num_deferred_entries", num_deferred_entries);
  }

  static std::list<cls_rgw_gc_queue_init_op> generate_test_instances() {
    std::list<cls_rgw_gc_queue_init_op> o;
    o.emplace_back();
    o.back().size = 1024;
    o.back().num_deferred_entries = 512;
    return o;
  }
};
// 让通用编解码入口能直接处理初始化请求。
WRITE_CLASS_ENCODER(cls_rgw_gc_queue_init_op)

// 移除请求只传有效条数，实际字节边界由服务端扫描决定。
struct cls_rgw_gc_queue_remove_entries_op {
  // 线上字段为六十四位，客户端接口传入三十二位计数。
  uint64_t num_entries;

  // 默认构造不设删除数量，编码前必须显式赋值。
  cls_rgw_gc_queue_remove_entries_op() {}

  // 第一版移除消息只携带计数。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 保留零值，由服务端选择默认批量。
    encode(num_entries, bl);
    ENCODE_FINISH(bl);
  }

  // 从请求中取回队首要移除的有效条数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 这里不读取分页游标，移除始终从当前队首计算。
    decode(num_entries, bl);
    DECODE_FINISH(bl);
  }
};
// 将移除消息接入对象类调用所用的编解码接口。
WRITE_CLASS_ENCODER(cls_rgw_gc_queue_remove_entries_op)

// 延期请求沿用完整对象链信息，服务端按标签定位延期记录。
struct cls_rgw_gc_queue_defer_entry_op {
  // 以秒为单位传递相对时长，绝对时间由服务端计算。
  uint32_t expiration_secs;
  // 服务端取其中的标签，原有时间会被重新计算。
  cls_rgw_gc_obj_info info;
  // 默认不增加等待时长，仍会按服务端当前时间更新。
  cls_rgw_gc_queue_defer_entry_op() : expiration_secs(0) {}

  // 将相对时长和对象链封装在同一版消息中。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写固定宽度的秒数，再写带自身版本的对象链信息。
    encode(expiration_secs, bl);
    encode(info, bl);
    ENCODE_FINISH(bl);
  }

  // 服务端按延期请求的字段顺序解包。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    // 取回等待时长后再从对象信息中取得标签。
    decode(expiration_secs, bl);
    decode(info, bl);
    DECODE_FINISH(bl);
  }
};
// 让延期客户端和更新方法共用同一套消息格式。
WRITE_CLASS_ENCODER(cls_rgw_gc_queue_defer_entry_op)

namespace cls::rgw_gc {
// 用同一类型约束客户端调用和服务端注册所属的对象类。
struct ClassId {
  // 类名与加载时注册的名称一致，供方法描述符引用。
  static constexpr auto name = RGW_GC_CLASS;
};
namespace method {
// 初始化先检查已有头部，再写入空队列。
constexpr auto init = ClsMethod<RdWrTag, ClassId>(RGW_GC_QUEUE_INIT);
// 入队读取可用空间并更新数据和尾游标。
constexpr auto enqueue = ClsMethod<RdWrTag, ClassId>(RGW_GC_QUEUE_ENQUEUE);
// 列举只读队列和延期记录，不推进队首。
constexpr auto list_entries = ClsMethod<RdTag, ClassId>(RGW_GC_QUEUE_LIST_ENTRIES);
// 移除要扫描条目并清零队首区间。
constexpr auto remove_entries = ClsMethod<RdWrTag, ClassId>(RGW_GC_QUEUE_REMOVE_ENTRIES);
// 延期需要读写队列头或对象扩展属性。
constexpr auto update_entry = ClsMethod<RdWrTag, ClassId>(RGW_GC_QUEUE_UPDATE_ENTRY);
}
}