// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <algorithm>
#include <array>
#include <cstring>
#include <string_view>
#include <tuple>
#include <utility>

#include <boost/optional.hpp>
#include <boost/range/adaptor/reversed.hpp>

namespace rgw {
namespace tar {

// 批量上传按 512 字节读取头块，正文也按此粒度补齐。
static constexpr size_t TAR_BLOCK_SIZE = 512;


// 调用者每次传入上一块的状态和一个完整头块，取回新状态与可选视图。
static inline std::pair<class StatusIndicator,
                        boost::optional<class HeaderView>>
interpret_block(const StatusIndicator& status, ceph::bufferlist& bl);


// 只保留判定连续零块需要的状态，不持有归档数据。
class StatusIndicator {
  // 由块解析器统一推进状态，避免头视图与空块标志矛盾。
  friend std::pair<class StatusIndicator,
                   boost::optional<class HeaderView>>
  interpret_block(const StatusIndicator& status, ceph::bufferlist& bl);

  // 标记刚读完的整个块是否全零。
  bool is_empty;
  // 仅当前块与前一块都全零时标记归档结束。
  bool is_eof;

  // 首次读取前没有前导零块。
  StatusIndicator()
    : is_empty(false),
      is_eof(false) {
  }

  // 每读一块都重新计算结束标志，非零头会打断连续计数。
  StatusIndicator(const StatusIndicator& prev_status,
                  const bool is_empty)
  : is_empty(is_empty),
    is_eof(is_empty && prev_status.empty()) {
  }

public:
  // 单个空块只让上传循环跳过本次分派。
  bool empty() const {
    return is_empty;
  }

  // 上传循环据此决定是否停止读取下一个头。
  bool eof() const {
    return is_eof;
  }

  // 每个新归档从独立的初始状态开始。
  static StatusIndicator create() {
    return StatusIndicator();
  }
} /* class StatusIndicator */;


// 批量上传只为以下两种可识别的类型调用子操作。
enum class FileType : char {
  // 未识别的类型进入上传循环的跳过分支。
  UNKNOWN = '\0',

  /* The tar format uses ASCII encoding. */
  // 字符零对应要读取正文的普通文件。
  NORMAL_FILE = '0',
  // 目录交给建桶路径处理。
  DIRECTORY = '5'
}; /* enum class FileType */

// 直接借用输入块，调用者复用缓冲前须取完字段。
class HeaderView {
protected:
  /* Everything is char here (ASCII encoding), so we don't need to worry about
   * the struct padding. */
  // 按归档字节偏移解释头部，指针不延长块的寿命。
  const struct header_t {
    // 名称占前一百字节，供上传路径拼接。
    char filename[100];
    // 保留模式字段的位置，不用它设置对象权限。
    char __filemode[8];
    // 归档属主编号不参与请求身份判断。
    char __owner_id[8];
    // 跳过组编号以定位后面的长度字段。
    char __group_id[8];
    // 十二字节八进制文本给出未补齐的正文长度。
    char filesize[12];
    // 保留修改时间的槽位。
    char lastmod[12];
    // 此视图未核验头校验和。
    char checksum[8];
    // 单字节类型决定子操作分派。
    char filetype;
    // 余下字节只计入块宽，未拼接扩展路径。
    char __padding[355];
  } *header;

  // 布局变化导致宽度不符时拒绝该结构定义。
  static_assert(sizeof(*header) == TAR_BLOCK_SIZE,
                "The TAR header must be exactly TAR_BLOCK_SIZE length");

  /* The label is far more important from what the code really does. */
  // 截取前缀时需包含最后一个有效位置。
  static size_t pos2len(const size_t pos) {
    return pos + 1;
  }

public:
  // 数组引用限定块宽，内部仅保存重解释后的地址。
  explicit HeaderView(const char (&header)[TAR_BLOCK_SIZE])
    : header(reinterpret_cast<const header_t*>(header)) {
  }

  // 按类型字符精确区分文件与目录。
  FileType get_filetype() const {
    switch (header->filetype) {
      case static_cast<char>(FileType::NORMAL_FILE):
        return FileType::NORMAL_FILE;
      case static_cast<char>(FileType::DIRECTORY):
        return FileType::DIRECTORY;
      // 包括空字符在内的其他值均不按普通文件处理。
      default:
        return FileType::UNKNOWN;
    }
  }

  // 返回名称切片，长度上限只约束结果，查找终止符仍依赖输入。
  std::string_view get_filename() const {
    return std::string_view(header->filename,
                             std::min(sizeof(header->filename),
                                      strlen(header->filename)));
  }

  // 从头字段还原字节数，正文对齐由上层流处理。
  size_t get_filesize() const {
    /* The string_ref is pretty suitable here because tar encodes its
     * metadata in ASCII. */
    // 先限定字段宽度，避免把时间字段算入大小。
    const std::string_view raw(header->filesize, sizeof(header->filesize));

    /* We need to find where the padding ends. */
    // 分别查找非零和非空格的末位，取较早的位置。
    const auto pad_ends_at = std::min(raw.find_last_not_of('\0'),
                                      raw.find_last_not_of(' '));
    // 找不到边界时保留整个字段。
    const auto trimmed = raw.substr(0,
      pad_ends_at == std::string_view::npos ? std::string_view::npos
                                             : pos2len(pad_ends_at));

    size_t sum = 0, mul = 1;
    // 从最低位开始累加，假定字符均为合法八进制数字。
    for (const char c : boost::adaptors::reverse(trimmed)) {
      sum += (c - '0') * mul;
      // 下一位的权重扩大八倍。
      mul *= 8;
    }

    return sum;
  }
}; /* class Header */


// 在头块边界区分归档结束标记与待解析条目。
static inline std::pair<StatusIndicator,
                        boost::optional<HeaderView>>
interpret_block(const StatusIndicator& status, ceph::bufferlist& bl) {
  static constexpr std::array<char, TAR_BLOCK_SIZE> zero_block = {0, };
  // 调用方须已读足一块，这里直接按固定宽度借用连续内存。
  const char (&block)[TAR_BLOCK_SIZE] = \
    reinterpret_cast<const char (&)[TAR_BLOCK_SIZE]>(*bl.c_str());

  // 只有整块全零才推进空块状态且不返回头。
  if (std::memcmp(zero_block.data(), block, TAR_BLOCK_SIZE) == 0) {
    return std::make_pair(StatusIndicator(status, true), boost::none);
  } else {
    // 非零块重置空块状态，类型与大小留给上传循环按需读取。
    return std::make_pair(StatusIndicator(status, false), HeaderView(block));
  }
}

} /* namespace tar */
} /* namespace rgw */
