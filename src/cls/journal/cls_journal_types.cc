// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/journal/cls_journal_types.h"
#include "include/stringify.h"
#include "common/Formatter.h"

using ceph::bufferlist;
using ceph::Formatter;

namespace cls {
namespace journal {

// 用版本一的记录封装一个对象上的提交位置。
void ObjectPosition::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 对象编号在前，随后用标签号和条目号共同定位日志条目。
  encode(object_number, bl);
  encode(tag_tid, bl);
  encode(entry_tid, bl);
  // 回填本条记录长度，便于在列表中逐项读取。
  ENCODE_FINISH(bl);
}

// 从列表当前元素恢复对象号与逻辑提交位置。
void ObjectPosition::decode(bufferlist::const_iterator& iter) {
  // 先检查版本兼容性并取得当前记录的边界。
  DECODE_START(1, iter);
  // 严格按写入次序读取三个同宽字段，交换次序无法靠宽度识别。
  decode(object_number, iter);
  decode(tag_tid, iter);
  decode(entry_tid, iter);
  // 按记录长度结束本项，避免后续元素从错误位置开始解码。
  DECODE_FINISH(iter);
}

void ObjectPosition::dump(Formatter *f) const {
  f->dump_unsigned("object_number", object_number);
  f->dump_unsigned("tag_tid", tag_tid);
  f->dump_unsigned("entry_tid", entry_tid);
}

std::list<ObjectPosition> ObjectPosition::generate_test_instances() {
  std::list<ObjectPosition> o;
  o.emplace_back();
  o.push_back(ObjectPosition(1, 2, 3));
  return o;
}

// 把客户端的全部对象位置封装成独立的版本化记录。
void ObjectSetPosition::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 依链表顺序编码，保留首项代表最近提交的约定。
  encode(object_positions, bl);
  ENCODE_FINISH(bl);
}

// 从客户端记录或提交请求中还原整组位置。
void ObjectSetPosition::decode(bufferlist::const_iterator& iter) {
  DECODE_START(1, iter);
  // 按编码顺序恢复各项，空列表仍表示没有提交历史。
  decode(object_positions, iter);
  // 越过本组记录后，外层可继续读取客户端状态。
  DECODE_FINISH(iter);
}

void ObjectSetPosition::dump(Formatter *f) const {
  f->open_array_section("object_positions");
  for (auto &pos : object_positions) {
    f->open_object_section("object_position");
    pos.dump(f);
    f->close_section();
  }
  f->close_section();
}

std::list<ObjectSetPosition> ObjectSetPosition::generate_test_instances() {
  std::list<ObjectSetPosition> o;
  o.emplace_back();
  o.push_back(ObjectSetPosition({{0, 1, 120}, {121, 2, 121}}));
  return o;
}

// 将注册信息编码成头对象中的单个 OMAP 值。
void Client::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 值中保留标识，使分页应答无需再附带原始键名。
  encode(id, bl);
  // 私有数据按字节串保存，对象类不解释其内部格式。
  encode(data, bl);
  // 在状态之前嵌入完整的对象组位置记录。
  encode(commit_position, bl);
  // 状态固定占一个字节，避免枚举底层宽度影响编码。
  encode(static_cast<uint8_t>(state), bl);
  ENCODE_FINISH(bl);
}

// 同一解码入口既供服务端读取注册值，也供客户端解析返回记录。
void Client::decode(bufferlist::const_iterator& iter) {
  DECODE_START(1, iter);
  // 先恢复标识和私有数据，供局部更新时保留未修改字段。
  decode(id, iter);
  decode(data, iter);
  // 位置列表自带记录边界，读取结束后才是状态字节。
  decode(commit_position, iter);

  uint8_t state_raw;
  // 按固定宽度读取后再转回枚举，此处没有额外的取值检查。
  decode(state_raw, iter);
  state = static_cast<ClientState>(state_raw);
  // 完成本条记录的边界校验，失败交给调用位置转换为错误码。
  DECODE_FINISH(iter);
}

void Client::dump(Formatter *f) const {
  f->dump_string("id", id);

  std::stringstream data_ss;
  data.hexdump(data_ss);
  f->dump_string("data", data_ss.str());

  f->open_object_section("commit_position");
  commit_position.dump(f);
  f->close_section();

  f->dump_string("state", stringify(state));
}

std::list<Client> Client::generate_test_instances() {
  std::list<Client> o;
  bufferlist data;
  data.append(std::string(128, '1'));

  o.push_back(Client());
  o.push_back(Client("id", data));
  o.push_back(Client("id", data, {{{1, 2, 120}, {2, 3, 121}}}));
  return o;
}

// 标签值同时保存全局序号和所属类别，供扫描时按类别分组。
void Tag::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 序号写入值内，回收路径会与键后缀交叉核对。
  encode(tid, bl);
  // 记录实际分配的类别，以便创建方按序号读回。
  encode(tag_class, bl);
  // 最后写入调用方定义的标签字节。
  encode(data, bl);
  ENCODE_FINISH(bl);
}

// 从持久化值或查询应答中解出一条完整标签。
void Tag::decode(bufferlist::const_iterator& iter) {
  DECODE_START(1, iter);
  // 先恢复寻址和筛选所需的两个编号。
  decode(tid, iter);
  decode(tag_class, iter);
  // 保留载荷的二进制内容，由上层解释。
  decode(data, iter);
  // 按版本化记录的长度定位下一条标签。
  DECODE_FINISH(iter);
}

void Tag::dump(Formatter *f) const {
  f->dump_unsigned("tid", tid);
  f->dump_unsigned("tag_class", tag_class);

  std::stringstream data_ss;
  data.hexdump(data_ss);
  f->dump_string("data", data_ss.str());
}

std::list<Tag> Tag::generate_test_instances() {
  std::list<Tag> o;
  o.emplace_back();

  bufferlist data;
  data.append(std::string(128, '1'));
  o.push_back(Tag(123, 234, data));
  return o;
}

std::ostream &operator<<(std::ostream &os, const ClientState &state) {
  switch (state) {
  case CLIENT_STATE_CONNECTED:
    os << "connected";
    break;
  case CLIENT_STATE_DISCONNECTED:
    os << "disconnected";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const ObjectPosition &object_position) {
  os << "["
     << "object_number=" << object_position.object_number << ", "
     << "tag_tid=" << object_position.tag_tid << ", "
     << "entry_tid=" << object_position.entry_tid << "]";
  return os;
}

std::ostream &operator<<(std::ostream &os,
                         const ObjectSetPosition &object_set_position) {
  os << "[positions=[";
  std::string delim;
  for (auto &object_position : object_set_position.object_positions) {
    os << delim << object_position;
    delim = ", ";
  }
  os << "]]";
  return os;
}

std::ostream &operator<<(std::ostream &os, const Client &client) {
  os << "[id=" << client.id << ", "
     << "commit_position=" << client.commit_position << ", "
     << "state=" << client.state << "]";
  return os;
}

std::ostream &operator<<(std::ostream &os, const Tag &tag) {
  os << "[tid=" << tag.tid << ", "
     << "tag_class=" << tag.tag_class << ", "
     << "data=";
  tag.data.hexdump(os);
  os << "]";
  return os;
}

} // namespace journal
} // namespace cls
