#ifndef __CEPH_SNAP_TYPES_H
#define __CEPH_SNAP_TYPES_H

#include <iosfwd>
#include <list>
#include <vector>

#include "include/ceph_fs.h" // for struct ceph_mds_snap_realm
#include "include/encoding.h" // for WRITE_CLASS_ENCODER
#include "include/object.h" // for struct snapid_t
#include "include/utime.h"
#include "include/fs_types.h" // for struct inodeno_t

namespace ceph {
class Formatter;
}

// MDS 用一段固定头和两组快照号描述快照域，客户端按域逐段读取。
struct SnapRealmInfo {
  // 编码时会回填两组计数，即使通过常量引用编码也会写此头部。
  mutable ceph_mds_snap_realm h;
  // 本域直接携带的快照号由发送端按降序排列。
  std::vector<snapid_t> my_snaps;
  // 记录当前父域生效前从旧父域继承的快照。
  std::vector<snapid_t> prior_parent_snaps;  // before parent_since

  // 先清空协议头，供逐字段填充或解码。
  SnapRealmInfo() {
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(&h, 0, sizeof(h));
  }
  // 按域根索引节点及快照序号初始化，父域编号由构造方另填。
  SnapRealmInfo(inodeno_t ino_, snapid_t created_, snapid_t seq_, snapid_t current_parent_since_) {
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(&h, 0, sizeof(h));
    // 记录域根和创建时的快照号。
    h.ino = ino_;
    h.created = created_;
    // 区分本域更新序号与当前父域开始生效的序号。
    h.seq = seq_;
    h.parent_since = current_parent_since_;
  }

  // 客户端以域根编号查找缓存中的快照域。
  inodeno_t ino() const { return inodeno_t(h.ino); }
  // 取得父域根编号以重建继承关系。
  inodeno_t parent() const { return inodeno_t(h.parent); }
  // 用域序号判断缓存是否需要更新。
  snapid_t seq() const { return snapid_t(h.seq); }
  // 当前父域的快照从此边界起参与继承。
  snapid_t parent_since() const { return snapid_t(h.parent_since); }
  // 创建标记采用快照号，不能按墙钟时间解释。
  snapid_t created() const { return snapid_t(h.created); }

  // 数组长度写入固定头，数组本身不重复携带计数。
  void encode(ceph::buffer::list& bl) const;
  // 解码恰好一个域，后面可能紧跟父域。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<SnapRealmInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(SnapRealmInfo)

// "new* snap realm info - carries additional metadata (last modified,
// change_attr) and is version encoded.
// 协商扩展格式后，在基础快照域外封装变更元数据。
struct SnapRealmInfoNew {
  // 复用旧格式的域关系和两组快照号。
  SnapRealmInfo info;
  // 记录域元数据最后修改时间。
  utime_t last_modified;
  // 即使快照序号未增加，客户端也可据此发现属性更新。
  uint64_t change_attr = 0;
  // 版本一不携带标志，新建实例默认各位关闭。
  uint32_t flags = 0;
  enum {
    // 客户端用这一位判断快照目录是否可见。
    SNAPDIR_VISIBILITY = 4,
  };

  // 读取旧记录时保留扩展字段的初始值。
  SnapRealmInfoNew() = default;

  // 将基础域及同次取得的时间、变更号和标志复制到发送记录。
  SnapRealmInfoNew(const SnapRealmInfo &info_, utime_t last_modified_, uint64_t change_attr_, __u32 flags_) {
    // FIPS zeroization audit 20191115: this memset is not security related.
    info = info_;
    last_modified = last_modified_;
    change_attr = change_attr_;
    flags = flags_;
  }

  // 直接从内层头部取得域根编号。
  inodeno_t ino() const { return inodeno_t(info.h.ino); }
  // 父域关系仍取自基础格式。
  inodeno_t parent() const { return inodeno_t(info.h.parent); }
  // 域序号与扩展属性变更号分别维护。
  snapid_t seq() const { return snapid_t(info.h.seq); }
  // 取得新旧父域继承的分界快照号。
  snapid_t parent_since() const { return snapid_t(info.h.parent_since); }
  // 返回基础记录中的域创建序号。
  snapid_t created() const { return snapid_t(info.h.created); }

  // 以版本二写出扩展记录，兼容版本一读者。
  void encode(ceph::buffer::list& bl) const;
  // 根据封装版本判断是否读取标志位。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<SnapRealmInfoNew> generate_test_instances();
};
WRITE_CLASS_ENCODER(SnapRealmInfoNew)

// 写请求携带快照上下文，说明当前序号和仍需保留的快照。
struct SnapContext {
  // 序号可高于最大存活快照号，例如最近的快照已删除。
  snapid_t seq;            // 'time' stamp
  // 存活快照从新到旧排列，不能重复。
  std::vector<snapid_t> snaps;  // existent snaps, in descending order

  // 默认快照号为零，列表为空。
  SnapContext() {}
  // 复制调用方序列，构造本身不排序也不校验。
  SnapContext(snapid_t s, const std::vector<snapid_t>& v) : seq(s), snaps(v) {}    

  // 检查序号上限、首项边界及严格降序。
  bool is_valid() const;

  // 同时清除写入序号与快照列表。
  void clear() {
    seq = 0;
    snaps.clear();
  }
  // 判空只看序号，非零序号配空列表仍有意义。
  bool empty() const { return seq == 0; }

  // 先写序号再写带计数的快照列表。
  void encode(ceph::buffer::list& bl) const;
  // 恢复原始顺序，需要验证时另调有效性检查。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<SnapContext> generate_test_instances();
};
WRITE_CLASS_ENCODER(SnapContext)

std::ostream& operator<<(std::ostream& out, const SnapContext& snapc);

#endif
