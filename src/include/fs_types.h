// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_INCLUDE_FS_TYPES_H
#define CEPH_INCLUDE_FS_TYPES_H

#include <cstdint>
#include <list>
#include <iosfwd>
#include <string>

#include "include/buffer.h"
#include "include/ceph_fs.h" // for struct ceph_file_layout
#include "include/encoding.h"
#include "include/hash.h" // for rjhash

namespace ceph {
  class Formatter;
}

class JSONObj;

// 相对路径使用此特殊目录描述符时，从当前工作目录开始解析。
// taken from linux kernel: include/uapi/linux/fcntl.h
#define CEPHFS_AT_FDCWD        -100    /* Special value used to indicate
                                          openat should use the current
                                          working directory. */

// --------------------------------------
// ino

// 文件系统的 inode 编号固定占 64 位，独立于本机指针宽度。
typedef uint64_t _inodeno_t;

// 将编号封装为可直接参与 Ceph 编解码和哈希查找的键。
struct inodeno_t {
  // 传统编码和连续缓冲编码都只取这个数值。
  _inodeno_t val;
  // 默认构造置零，尚未从外部读入编号。
  inodeno_t() : val(0) {}
  // 允许已有的整数编号直接进入使用封装类型的接口。
  // cppcheck-suppress noExplicitConstructor
  inodeno_t(_inodeno_t v) : val(v) {}
  // 累加会改写当前编号，返回值是更新后的副本。
  inodeno_t operator+=(inodeno_t o) { val += o.val; return *this; }
  // 取回整数值供按编号运算的调用方使用。
  operator _inodeno_t() const { return val; }

  // 只追加小端编号，外层结构负责版本和字段边界。
  void encode(ceph::buffer::list& bl) const {
    using ceph::encode;
    encode(val, bl);
  }
  // 从当前游标读取固定宽度编号，读完后游标指向下一字段。
  void decode(ceph::buffer::list::const_iterator& p) {
    using ceph::decode;
    decode(val, p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<inodeno_t> generate_test_instances() {
    std::list<inodeno_t> ls;
    ls.push_back(inodeno_t(1));
    ls.push_back(inodeno_t(123456789));
    return ls;
  }
} __attribute__ ((__may_alias__));
// 为普通缓冲链提供转调成员函数的自由函数重载。
WRITE_CLASS_ENCODER(inodeno_t)

// 连续编码路径沿用同一整数表示，切换编码接口不改变字段宽度。
template<>
struct denc_traits<inodeno_t> {
  // 允许通用分派选择此特化。
  static constexpr bool supported = true;
  // 编号格式与对端协商的特性无关。
  static constexpr bool featured = false;
  // 固定宽度使编码器可预先确定所需空间。
  static constexpr bool bounded = true;
  // 此特化解码时需要连续的缓冲区视图。
  static constexpr bool need_contiguous = true;
  // 估算阶段只累计底层整数所占的字节数。
  static void bound_encode(const inodeno_t &o, size_t& p) {
    denc(o.val, p);
  }
  // 在预留的连续空间内写入编号并推进追加位置。
  static void encode(const inodeno_t &o, ceph::buffer::list::contiguous_appender& p) {
    denc(o.val, p);
  }
  // 从单段迭代器取出编号并更新目标对象。
  static void decode(inodeno_t& o, ceph::buffer::ptr::const_iterator &p) {
    denc(o.val, p);
  }
};

std::ostream& operator<<(std::ostream& out, const inodeno_t& ino);

namespace std {
// 哈希表以编号数值作为键，相同编号的不同包装对象应落入相同桶。
template<>
struct hash<inodeno_t> {
  // 复用 64 位整数散列器，忽略包装对象的地址。
  size_t operator()( const inodeno_t& x ) const {
    static rjhash<uint64_t> H;
    return H(x.val);
  }
};
} // namespace std


// file modes

// 只检查是否缺少写位，MDS 打开文件时还会结合其他条件决定是否需要权威节点。
inline bool file_mode_is_readonly(int mode) {
  return (mode & CEPH_FILE_MODE_WR) == 0;
}


// dentries
// 单个目录项名称的长度上限按字节计，不包括父路径。
#define MAX_DENTRY_LEN 255

// --
void dump(const ceph_file_layout& l, ceph::Formatter *f);
void dump(const ceph_dir_layout& l, ceph::Formatter *f);



// file_layout_t

// 文件布局同时决定逻辑偏移映射到哪个对象及对象所在的存储池。
struct file_layout_t {
  // file -> object mapping
  // 每次轮换对象前连续映射的字节数。
  uint32_t stripe_unit;   ///< stripe unit, in bytes,
  // 同组轮转的对象数，条带块序号对此取余得到组内位置。
  uint32_t stripe_count;  ///< over this many objects
  // 单个对象的容量以字节计，有效布局必须能容纳整数个条带单元。
  uint32_t object_size;   ///< until objects are this big

  // 负值表示未指定存储池，旧格式写出时会映射为零。
  int64_t pool_id;        ///< rados pool id
  // 同一池内再按命名空间区分对象，旧布局没有此字段。
  std::string pool_ns;         ///< rados pool namespace

  // 省略参数得到全零条带参数和未指定的池，需要使用有效布局时另行填充。
  file_layout_t(uint32_t su=0, uint32_t sc=0, uint32_t os=0)
    : stripe_unit(su),
      stripe_count(sc),
      object_size(os),
      pool_id(-1) {
  }

  // 相等比较也包含池编号和命名空间，条带参数相同仍可能指向不同对象。
  bool operator==(const file_layout_t&) const = default;

  // 默认按单对象顺序映射，每个条带单元和对象均为 4 MiB。
  static file_layout_t get_default() {
    return file_layout_t(1<<22, 1, 1<<22);
  }

  // 一组对象全部写满对应的文件字节数，乘法前先扩宽以保留高位。
  uint64_t get_period() const {
    return static_cast<uint64_t>(stripe_count) * object_size;
  }

  // 导入旧布局时清空命名空间，旧池号和三个条带参数全零才还原为未指定池。
  void from_legacy(const ceph_file_layout& fl);
  // 导出旧布局会舍弃命名空间，并将池号写入旧的 32 位字段。
  void to_legacy(ceph_file_layout *fl) const;

  // 检查条带数非零、单元和对象大小非零且满足最小对齐及整倍数要求，不查池是否存在。
  bool is_valid() const;

  // 对端支持布局第二版时才写入版本头和命名空间，否则写旧结构。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 首字节为零时按旧布局读取，否则从版本头取得结构边界。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  // 从 JSON 导入时要求三个条带参数、池编号和命名空间都存在。
  void decode_json(JSONObj *obj);
  static std::list<file_layout_t> generate_test_instances();
};
// 编码入口要求显式提供特性位，避免无意间省略命名空间。
WRITE_CLASS_ENCODER_FEATURES(file_layout_t)

std::ostream& operator<<(std::ostream& out, const file_layout_t &layout);

#endif
