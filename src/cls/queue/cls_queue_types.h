// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_QUEUE_TYPES_H
#define CEPH_CLS_QUEUE_TYPES_H

#include <errno.h>

#include "common/Formatter.h"
#include "include/encoding.h"
#include "include/types.h"

//Size of head leaving out urgent data
// 队头的基础预留量为 1024 字节，初始化时还可追加应用预留量。
#define QUEUE_HEAD_SIZE_1K 1024

// 没有额外预留时，第一条记录紧接基础队头区。
#define QUEUE_START_OFFSET_1K QUEUE_HEAD_SIZE_1K

// 对象偏移零处用此魔数识别队头，写入宽度为两字节。
constexpr unsigned int QUEUE_HEAD_START = 0xDEAD;
// 每条记录以另一种两字节魔数开始，供列举时检查对齐。
constexpr unsigned int QUEUE_ENTRY_START = 0xBEEF;
// 每条记录额外占用十字节，分别保存魔数和负载字节数。
constexpr unsigned int QUEUE_ENTRY_OVERHEAD = sizeof(uint16_t) + sizeof(uint64_t);

// 列举回包中的记录携带可定位的标记，环形区只保存前缀和负载。
struct cls_queue_entry
{
  // 交给上层解码的原始负载，不含队列记录前缀。
  ceph::buffer::list data;
  // 记录魔数所在位置的代次和偏移，可作为包含本条的查询起点。
  std::string marker;

  // 在回包中先写负载再写当前位置，保留二者的对应关系。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(data, bl);
    encode(marker, bl);
    ENCODE_FINISH(bl);
  }

  // 按回包字段顺序恢复单条记录和它的起点。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(data, bl);
    decode(marker, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_string("marker", marker);
    f->dump_unsigned("data_len", data.length());
  }
  static std::list<cls_queue_entry> generate_test_instances() {
    std::list<cls_queue_entry> o;
    o.emplace_back();
    o.emplace_back();
    o.back().data.append(std::string_view("data"));
    o.back().marker = "marker";
    return o;
  }
};
// 让列举结果中的记录向量使用上述编解码方法。
WRITE_CLASS_ENCODER(cls_queue_entry)

// 环形游标用代次区分回绕前后复用的同一字节位置。
struct cls_queue_marker
{
  // 相对对象起点的字节偏移，列举时零值表示使用当前队首。
  uint64_t offset{0};
  // 游标越过数据区末端时递增，初始为零。
  uint64_t gen{0};

  // 持久化顺序为代次在前、偏移在后，与成员声明顺序相反。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(gen, bl);
    encode(offset, bl);
    ENCODE_FINISH(bl);
  }

  // 从队头按编码顺序还原游标的两个分量。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(gen, bl);
    decode(offset, bl);
    DECODE_FINISH(bl);
  }

  // 对外标记以斜杠分隔十进制代次和字节偏移。
  std::string to_str() {
    return std::to_string(gen) + '/' + std::to_string(offset);
  }

  // 解析文本时逐项改写成员，失败不会恢复原值。
  int from_str(const char* str) {
    // 清除先前的转换错误，便于识别本次溢出。
    errno = 0;
    char* end = nullptr;
    // 记录数字转换停止的位置，随后校验分隔符。
    gen = ::strtoull(str, &end, 10);
    // 转换库错误直接返回正的 errno，调用者需检查非零值。
    if (errno) {
      return errno;
    }
    // 没有读到代次或缺少斜杠时返回负的格式错误。
    if (str == end || *end != '/') { // expects delimiter
      return -EINVAL;
    }
    // 跳过斜杠后再按十进制读取偏移。
    str = end + 1;
    offset = ::strtoull(str, &end, 10);
    // 偏移转换溢出也按原始 errno 返回。
    if (errno) {
      return errno;
    }
    // 偏移必须有数字且后面直接到字符串结尾。
    if (str == end || *end != 0) { // expects null terminator
      return -EINVAL;
    }
    // 解析成功只说明文本通过检查，位置是否可用由具体操作判断。
    return 0;
  }
  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("offset", offset);
    f->dump_unsigned("gen", gen);
  }
  static std::list<cls_queue_marker> generate_test_instances() {
    std::list<cls_queue_marker> o;
    o.emplace_back();
    o.emplace_back();
    o.back().offset = 1024;
    o.back().gen = 0;
    return o;
  }
};
// 队头中的两个游标共用这一二进制格式。
WRITE_CLASS_ENCODER(cls_queue_marker)

// 持久化队头描述环形区边界、可读范围以及上层应用的附加状态。
struct cls_queue_head
{
  // 队头保留区总字节数，也是回绕后的第一个可写偏移。
  uint64_t max_head_size = QUEUE_HEAD_SIZE_1K;
  // 最早未移除记录的起点，删除成功后向前推进。
  cls_queue_marker front{QUEUE_START_OFFSET_1K, 0};
  // 下次追加的位置，与队首同代同偏移表示空队列。
  cls_queue_marker tail{QUEUE_START_OFFSET_1K, 0};
  // 包含队头的逻辑末端偏移，写入到此处就需回绕。
  uint64_t queue_size{0}; // size of queue requested by user, with head size added to it
  // 初始化时为应用附加数据额外预留的字节数。
  uint64_t max_urgent_data_size{0};
  // 由上层对象类解释，例如两阶段队列在此保存预留信息。
  ceph::buffer::list bl_urgent_data;  // special data known to application using queue

  // 生成队头正文，外层魔数和正文长度由 queue_write_head 另行添加。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(max_head_size, bl);
    // 两个游标连同各自的代次保存，避免重新读取时混淆空和满。
    encode(front, bl);
    encode(tail, bl);
    encode(queue_size, bl);
    // 分别保存预留量和实际附加内容，两者长度可以不同。
    encode(max_urgent_data_size, bl);
    encode(bl_urgent_data, bl);
    ENCODE_FINISH(bl);
  }

  // 读完外层前缀后按队头版本恢复布局及应用状态。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(max_head_size, bl);
    decode(front, bl);
    decode(tail, bl);
    // 读出包含头区的末端，查询容量时再扣除头区。
    decode(queue_size, bl);
    decode(max_urgent_data_size, bl);
    decode(bl_urgent_data, bl);
    DECODE_FINISH(bl);
  }

  void dump(ceph::Formatter *f) const {
    f->dump_unsigned("max_head_size", max_head_size);
    f->dump_unsigned("queue_size", queue_size);
    f->dump_unsigned("max_urgent_data_size", max_urgent_data_size);
    f->dump_unsigned("front_offset", front.offset);
    f->dump_unsigned("front_gen", front.gen);
    f->dump_unsigned("tail_offset", tail.offset);
    f->dump_unsigned("tail_gen", tail.gen);
  }
  static std::list<cls_queue_head> generate_test_instances() {
    std::list<cls_queue_head> o;
    o.emplace_back();
    o.emplace_back();
    o.back().max_head_size = 1024;
    o.back().front.offset = 1024;
    o.back().front.gen = 0;
    o.back().tail.offset = 1024;
    o.back().tail.gen = 0;
    o.back().queue_size = 1024;
    o.back().max_urgent_data_size = 0;
    return o;
  }
};
// 为读写头函数提供统一的队头编码入口。
WRITE_CLASS_ENCODER(cls_queue_head)

#endif
