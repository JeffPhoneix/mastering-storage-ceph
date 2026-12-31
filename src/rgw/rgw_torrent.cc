// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_torrent.h"
#include <ctime>
#include <fmt/format.h>
#include "common/split.h"
#include "rgw_sal.h"

#define ANNOUNCE           "announce"
#define ANNOUNCE_LIST      "announce-list"
#define COMMENT            "comment"
#define CREATED_BY         "created by"
#define CREATION_DATE      "creation date"
#define ENCODING           "encoding"
#define LENGTH             "length"
#define NAME               "name"
#define PIECE_LENGTH       "piece length"
#define PIECES             "pieces"
#define INFO_PIECES        "info"

//control characters
// 字典起始符之后依次写键值对。
void bencode_dict(bufferlist& bl) { bl.append('d'); }
// 列表起始符可嵌套，用于组织跟踪器。
void bencode_list(bufferlist& bl) { bl.append('l'); }
// 同一结束符用于整数、列表和字典。
void bencode_end(bufferlist& bl) { bl.append('e'); }

//key len
// 以字节数界定后续原文，内容本身无需转义。
void bencode_key(std::string_view key, bufferlist& bl)
{
  // 长度与正文之间写一个冒号。
  bl.append(fmt::format("{}:", key.size()));
  bl.append(key);
}

//single values
// 在整数标记内写入十进制表示。
void bencode(int value, bufferlist& bl)
{
  bl.append(fmt::format("i{}", value));
  // 整数没有长度前缀，必须显式结束。
  bencode_end(bl);
}

//single values
// 字符串值与键共享相同的长度编码。
void bencode(std::string_view str, bufferlist& bl)
{
  bencode_key(str, bl);
}

//dictionary elements
// 先写字段名，再以整数格式写值。
void bencode(std::string_view key, int value, bufferlist& bl)
{
  bencode_key(key, bl);
  bencode(value, bl);
}

//dictionary elements
// 文本字段的键和值分别编码，不能共享长度。
void bencode(std::string_view key, std::string_view value, bufferlist& bl)
{
  bencode_key(key, bl);
  bencode(value, bl);
}


// 下载时组合当前网关配置与上传时保留的对象信息。
int rgw_read_torrent_file(const DoutPrefixProvider* dpp,
                          rgw::sal::Object* object,
                          ceph::bufferlist &bl,
                          optional_yield y)
{
  bufferlist infobl;
  // 先通过存储抽象读取种子片段，避免失败时已写出响应前缀。
  int r = object->get_torrent_info(dpp, y, infobl);
  // 将读取错误原样交给对象读取操作的错误出口。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: read_torrent_info failed: " << r << dendl;
    return r;
  }

  // add other fields from config
  // 跟踪器等可变字段取自本次请求的配置。
  auto& conf = dpp->get_cct()->_conf;

  // 从输出尾部开始写最外层字典。
  bencode_dict(bl);

  // 按逗号分隔跟踪器地址，保留配置顺序。
  auto trackers = ceph::split(conf->rgw_torrent_tracker, ",");
  // 至少有一个地址时才写单地址和列表两种表示。
  if (auto i = trackers.begin(); i != trackers.end()) {
    bencode_key(ANNOUNCE, bl);
    // 第一个地址同时作为单地址客户端的入口。
    bencode_key(*i, bl);

    bencode_key(ANNOUNCE_LIST, bl);
    // 外层列表容纳各个跟踪器分组。
    bencode_list(bl);
    // 从首地址开始，每个地址独占一层子列表。
    for (; i != trackers.end(); ++i) {
      bencode_list(bl);
      bencode_key(*i, bl);
      // 关闭当前地址所在的子列表。
      bencode_end(bl);
    }
    // 分组全部写完后关闭外层列表。
    bencode_end(bl);
  }

  std::string_view comment = conf->rgw_torrent_comment;
  // 未配置注释时省去整个键值对。
  if (!comment.empty()) {
    bencode(COMMENT, comment, bl);
  }
  std::string_view create_by = conf->rgw_torrent_createby;
  // 创建者字段仅在配置非空时追加。
  if (!create_by.empty()) {
    bencode(CREATED_BY, create_by, bl);
  }
  std::string_view encoding = conf->rgw_torrent_encoding;
  // 编码名称直接取自配置，不在这里转码对象名。
  if (!encoding.empty()) {
    bencode(ENCODING, encoding, bl);
  }

  // append the info stored in the object
  // 已编码片段直接接在配置后，不再作为字符串加长度前缀。
  bl.append(std::move(infobl));
  return 0;
}


// 保存下游及两个字节限制，调用方在建管线时排除零值。
RGWPutObj_Torrent::RGWPutObj_Torrent(rgw::sal::DataProcessor* next,
                                     size_t max_len, size_t piece_len)
  : Pipe(next), max_len(max_len), piece_len(piece_len)
{
}

// 按输入顺序跨缓冲计算摘要，逻辑偏移原样传给下游。
int RGWPutObj_Torrent::process(bufferlist&& data, uint64_t logical_offset)
{
  // 空缓冲标志上传结束，不再累加对象长度。
  if (!data.length()) { // done
    // 仅有未满片时才补一次摘要，整片边界不产生空片。
    if (piece_offset) { // hash the remainder
      char out[ceph::crypto::SHA1::digest_size];
      // 取出末片的固定宽度二进制结果。
      digest.Final(reinterpret_cast<unsigned char*>(out));
      // 末片同样占一个计数，按顺序接在完整片之后。
      piece_hashes.append(out, sizeof(out));
      piece_count++;
    }
    // 把结束信号传到底层并透传收尾错误。
    return Pipe::process(std::move(data), logical_offset);
  }

  // 先计入整批输入，再决定是否继续维护种子。
  len += data.length();
  // 等于上限也放弃此前所有片的结果。
  if (len >= max_len) {
    // enforce the maximum object size; stop calculating and buffering hashes
    piece_hashes.clear();
    // 清零片内进度，避免结束时再追加残片。
    piece_offset = 0;
    piece_count = 0;
    // 超限只停算种子，当前数据仍须写入对象。
    return Pipe::process(std::move(data), logical_offset);
  }

  auto p = data.begin();
  // 每次消费一个连续段或当前片的剩余部分。
  while (!p.end()) {
    // feed each buffer segment through sha1
    // 本轮最多取到分片边界，避免一次更新跨越两片。
    uint32_t want = piece_len - piece_offset;
    const char* buf = nullptr;
    // 实取字节数可能因底层分段而小于所需长度。
    size_t bytes = p.get_ptr_and_advance(want, &buf);
    // 仅对实取范围更新摘要并推进片内位置。
    digest.Update(reinterpret_cast<const unsigned char*>(buf), bytes);
    piece_offset += bytes;

    // record the hash digest at each piece boundary
    // 恰好补齐一片才结算，短段留待下一轮接续。
    if (bytes == want) {
      char out[ceph::crypto::SHA1::digest_size];
      // 在重置前取出刚完成的摘要。
      digest.Final(reinterpret_cast<unsigned char*>(out));
      // 下一片从独立的初始状态开始。
      digest.Restart();
      // 保存原始摘要并增加片数，片内偏移重新归零。
      piece_hashes.append(out, sizeof(out));
      piece_count++;
      piece_offset = 0;
    }
  }

  // 摘要遍历不消费原数据的所有权，最后整体移交下游。
  return Pipe::process(std::move(data), logical_offset);
}

// 构造上传操作将存入对象属性的种子片段。
bufferlist RGWPutObj_Torrent::bencode_torrent(std::string_view filename) const
{
  bufferlist bl;
  // 空结果让上传方跳过种子属性写入。
  if (len >= max_len) {
    return bl;
  }

  // 创建时间经整数重载写入，外层字典由下载路径开启。
  // Only encode create_date and sha1 info. Other fields will be added during
  // GetObjectTorrent by rgw_read_torrent_file()
  // issue tracked here: https://tracker.ceph.com/issues/61160
  // coverity[store_truncates_time_t:SUPPRESS]
  bencode(CREATION_DATE, std::time(nullptr), bl);

  // 文件信息单独成字典，与创建时间同级。
  bencode_key(INFO_PIECES, bl);
  bencode_dict(bl);
  // 对象长度和分片长度以字节表示，均经整数重载编码。
  bencode(LENGTH, len, bl);
  bencode(NAME, filename, bl);
  bencode(PIECE_LENGTH, piece_len, bl);

  // 摘要串直接写入二进制内容。
  bencode_key(PIECES, bl);
  // 此处前缀实际取分片个数，与摘要串的字节数不同。
  bl.append(std::to_string(piece_count));
  bl.append(':');
  bl.append(piece_hashes);
  // 此处只追加一个结束符来关闭信息字典。
  bencode_end(bl);

  return bl;
}
