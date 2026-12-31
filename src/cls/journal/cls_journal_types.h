// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_JOURNAL_TYPES_H
#define CEPH_CLS_JOURNAL_TYPES_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/encoding.h"
#include <iosfwd>
#include <list>
#include <string>

namespace ceph {
class Formatter;
}

namespace cls {
namespace journal {

// 客户端分页和注册时的进度扫描每页请求 256 条，短页作为结束信号。
static const uint64_t JOURNAL_MAX_RETURN = 256;

// 一条提交位置同时标识数据对象和已提交的日志条目。
struct ObjectPosition {
  // 日志数据对象的编号，除以组宽可定位所属对象组。
  uint64_t object_number;
  // 标签序号用于关联条目和计算回放所需的最早标签。
  uint64_t tag_tid;
  // 同一标签内的条目序号，用于比较该标签下的提交先后。
  uint64_t entry_tid;

  // 默认各编号为零，尚无提交由外层空列表表达。
  ObjectPosition() : object_number(0), tag_tid(0), entry_tid(0) {}
  // 组合物理对象号与逻辑条目标识，供进度列表保存。
  ObjectPosition(uint64_t _object_number, uint64_t _tag_tid,
                 uint64_t _entry_tid)
    : object_number(_object_number), tag_tid(_tag_tid), entry_tid(_entry_tid) {}

  // 判等要求对象号、标签号和条目号全部一致。
  inline bool operator==(const ObjectPosition& rhs) const {
    return (object_number == rhs.object_number &&
            tag_tid == rhs.tag_tid &&
            entry_tid == rhs.entry_tid);
  }
  // 任一位置分量变化均视为不同。
  inline bool operator!=(const ObjectPosition& rhs) const {
    return !(*this == rhs);
  }

  // 将三个编号按固定字段顺序写入带版本的记录。
  void encode(ceph::buffer::list& bl) const;
  // 从当前位置消费一个对象位置，失败由外层捕获缓冲异常。
  void decode(ceph::buffer::list::const_iterator& iter);
  void dump(ceph::Formatter *f) const;

  // 排序优先看对象号，注册时选择最慢进度另有比较规则。
  inline bool operator<(const ObjectPosition &rhs) const {
    // 不同对象先按物理编号排列。
    if (object_number != rhs.object_number) {
      return object_number < rhs.object_number;
    // 同一对象内先区分标签，再比较各自的条目号。
    } else if (tag_tid != rhs.tag_tid) {
      return tag_tid < rhs.tag_tid;
    }
    return entry_tid < rhs.entry_tid;
  }

  static std::list<ObjectPosition> generate_test_instances();
};

// 链表保留提交顺序，不自动按对象编号重排。
typedef std::list<ObjectPosition> ObjectPositions;

// 汇集一个客户端跨并行对象的回放位置。
struct ObjectSetPosition {
  // stored in most-recent -> least recent committed entry order
  // 首项是最近提交的位置，空列表表示没有记录可供回放定位。
  ObjectPositions object_positions;

  // 连接中的客户端若保留默认空列表，本轮标签回收就会提前结束。
  ObjectSetPosition() {}
  // 按传入顺序复制全部位置，调用方负责维护新旧次序。
  ObjectSetPosition(const ObjectPositions &_object_positions)
    : object_positions(_object_positions) {}

  // 将整个位置列表作为一个可嵌套的版本化字段编码。
  void encode(ceph::buffer::list& bl) const;
  // 还原列表时保留提交顺序，供首项比较与逐项扫描使用。
  void decode(ceph::buffer::list::const_iterator& iter);
  void dump(ceph::Formatter *f) const;

  // 列表内容和顺序皆相同才可省略重复提交写入。
  inline bool operator==(const ObjectSetPosition &rhs) const {
    return (object_positions == rhs.object_positions);
  }

  static std::list<ObjectSetPosition> generate_test_instances();
};

// 持久化的参与状态决定进度是否约束注册起点与标签回收。
enum ClientState {
  // 新注册者默认参与进度计算。
  CLIENT_STATE_CONNECTED = 0,
  // 保留注册记录，但在计算回收边界时跳过。
  CLIENT_STATE_DISCONNECTED = 1
};

// 注册键的完整值也用于单条查询和列表返回。
struct Client {
  // 字符串标识决定注册键后缀和分页顺序。
  std::string id;
  // 上层自定义字节由对象类原样保存。
  ceph::buffer::list data;
  // 最近一次保存的整组位置，可由注册时继承的历史初始化。
  ObjectSetPosition commit_position;
  // 状态与提交位置独立保存，断开时不会丢弃历史。
  ClientState state;

  // 默认构造后处于连接状态，读取记录时以解码值为准。
  Client() : state(CLIENT_STATE_CONNECTED) {}
  // 可指定继承进度和状态，省略时使用空历史与连接状态。
  Client(const std::string& _id, const ceph::buffer::list &_data,
         const ObjectSetPosition &_commit_position = ObjectSetPosition(),
         ClientState _state = CLIENT_STATE_CONNECTED)
    : id(_id), data(_data), commit_position(_commit_position), state(_state) {}

  // 比较记录内容时还要比较私有字节、提交位置及状态。
  inline bool operator==(const Client &rhs) const {
    return (id == rhs.id &&
            data.contents_equal(rhs.data) &&
            commit_position == rhs.commit_position &&
            state == rhs.state);
  }
  // 有序集合只按标识区分客户端，同标识的不同进度不会并存。
  inline bool operator<(const Client &rhs) const {
    return (id < rhs.id);
  }

  // 编码完整注册值，私有数据与进度一并持久化。
  void encode(ceph::buffer::list& bl) const;
  // 读取一条注册记录并将游标移至其后。
  void decode(ceph::buffer::list::const_iterator& iter);
  void dump(ceph::Formatter *f) const;

  static std::list<Client> generate_test_instances();
};

// 标签用全局序号定位，类别决定回收和列举时的保留起点。
struct Tag {
  // 无符号全一值在创建请求中表示分配新类别。
  static const uint64_t TAG_CLASS_NEW = static_cast<uint64_t>(-1);

  // 日志内各类别共享序号空间，从零开始。
  uint64_t tid;
  // 已分配的类别编号，零本身是有效类别。
  uint64_t tag_class;
  // 由日志使用者解释的标签内容。
  ceph::buffer::list data;

  // 零号和零类别均可实际存在，不能据此判断读取成功。
  Tag() : tid(0), tag_class(0) {}
  // 保存实际序号、类别和上层提供的原始内容。
  Tag(uint64_t tid, uint64_t tag_class, const ceph::buffer::list &data)
    : tid(tid), tag_class(tag_class), data(data) {}

  // 完整判等还要核对类别和载荷字节。
  inline bool operator==(const Tag &rhs) const {
    return (tid == rhs.tid &&
            tag_class == rhs.tag_class &&
            data.contents_equal(rhs.data));
  }
  // 列表依全局序号排序，同一序号在集合中只保留一项。
  inline bool operator<(const Tag &rhs) const {
    return (tid < rhs.tid);
  }

  // 对持久化值和查询应答使用一致的标签格式。
  void encode(ceph::buffer::list& bl) const;
  // 消费一条标签记录，恢复其实际类别和私有内容。
  void decode(ceph::buffer::list::const_iterator& iter);
  void dump(ceph::Formatter *f) const;

  static std::list<Tag> generate_test_instances();
};

// 为四种嵌套记录提供通用编解码入口，供容器和对象类调用。
WRITE_CLASS_ENCODER(ObjectPosition);
WRITE_CLASS_ENCODER(ObjectSetPosition);
WRITE_CLASS_ENCODER(Client);
WRITE_CLASS_ENCODER(Tag);

std::ostream &operator<<(std::ostream &os, const ClientState &state);
std::ostream &operator<<(std::ostream &os,
                         const ObjectPosition &object_position);
std::ostream &operator<<(std::ostream &os,
                         const ObjectSetPosition &object_set_position);
std::ostream &operator<<(std::ostream &os,
			 const Client &client);
std::ostream &operator<<(std::ostream &os, const Tag &tag);

} // namespace journal
} // namespace cls

#endif // CEPH_CLS_JOURNAL_TYPES_H
