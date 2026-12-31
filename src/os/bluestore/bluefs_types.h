// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_BLUEFS_TYPES_H
#define CEPH_OS_BLUESTORE_BLUEFS_TYPES_H

#include <optional>
#include <ostream>

#include "bluestore_types.h"
#include "include/utime.h"
#include "include/encoding.h"
#include "include/denc.h"

// 描述单台设备上连续的物理区间，文件中的逻辑位置由段序决定。
class bluefs_extent_t {
public:
  // 从设备起点算起的字节偏移，读写时还要加段内偏移。
  uint64_t offset = 0;
  // 本段覆盖的字节数，合并相邻段时受此字段宽度限制。
  uint32_t length = 0;
  // 用作 BlueFS 设备数组和分配器数组的下标。
  uint8_t bdev;

  // 分配路径按设备号、物理起点和长度构造一段，默认构造得到空段。
  bluefs_extent_t(uint8_t b = 0, uint64_t o = 0, uint32_t l = 0)
    : offset(o), length(l), bdev(b) {}

  // 返回不含在本段内的终点，恰好从这里开始的下一段与它相邻。
  uint64_t end() const { return  offset + length; }
  // 盘上段记录依次压缩物理地址和长度，最后保存设备号。
  DENC(bluefs_extent_t, v, p) {
    DENC_START(1, 1, p);
    // 地址采用块地址编码，长度利用对齐产生的低位零缩短表示。
    denc_lba(v.offset, p);
    denc_varint_lowz(v.length, p);
    denc(v.bdev, p);
    DENC_FINISH(p);
  }

  void dump(ceph::Formatter *f) const;
  static std::list<bluefs_extent_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluefs_extent_t)

// 文件节点的模式决定重开时能否直接信任已记录的文件末端。
enum bluefs_node_encoding {
  // 普通文件按节点记录的字节长度读写。
  PLAIN = 0,        ///< Normal; legacy mode.
  // 开放的封装文件可能在已记录末端之后还有完整载荷，重建索引时需继续检查。
  ENVELOPE = 1,     ///< Data flushed to file is wrapped in envelope - no size update needed.
                    ///  Without shutdown, range [fnode.size ... fnode.allocated) may contain envelopes.
  // 正常关闭后已记下封装文件的实际末端。
  ENVELOPE_FIN = 2, ///< Same as envelope but file orderly closed. Fnode.size reflects actual end.
  // 标记模式编号的上界，不代表一种文件格式。
  ENCODING_MAX = 3
};

std::ostream& operator<<(std::ostream& out, const bluefs_extent_t& e);

// 每台设备各自保存可能要从空闲表扣除的区间，长度为零表示无需预留。
struct bluefs_locked_extents_t {
  // 头部已保留字节之后的第一个设备偏移。
  uint64_t head_offset = 0;
  // 补齐到分配边界所需的字节数。
  uint32_t head_length = 0;

  // 若从保留前缀末端直接分配，最后一个完整单元之后的位置。
  uint64_t gray_tail_offset = 0;
  // 备用方案中不足一个分配单元的尾部字节数。
  uint32_t gray_tail_length = 0;

  // 从设备零点对齐时最后一个完整分配单元的终点。
  uint64_t tail_offset = 0;
  // 普通方案下设备末尾无法凑成整单元的字节数。
  uint32_t tail_length = 0;

  // 默认所有候选均为空，供按设备逐项初始化。
  bluefs_locked_extents_t() {}
  // 按保留前缀、设备总容量和分配粒度推算候选，三个参数均以字节计。
  bluefs_locked_extents_t(uint64_t head_reserved, uint64_t full_size, uint64_t alloc_size);

  // 重新初始化分配器前丢弃上次计算或重放留下的候选。
  void reset() {
    *this = bluefs_locked_extents_t();
  }
  // 头段的右开边界用于判断旧分配是否占用了对齐空隙。
  uint64_t head_end() const { return head_offset + head_length; }
  // 备用尾段的右开边界用于独立排除冲突。
  uint64_t gray_tail_end() const { return gray_tail_offset + gray_tail_length; }
  // 普通尾段的右开边界也用于计算两种尾段的并集。
  uint64_t tail_end() const { return tail_offset + tail_length; }

  // 只传入同一设备上的已分配段，任何相交的候选都整体撤销。
  void reset_intersected(const bluefs_extent_t& e);

  // returns extents in a form where tails are merged
  // 格式化时临时排除两种尾段的并集，保留原候选供后续选择。
  bluefs_locked_extents_t get_merged() const;

  // returns final locked extents where head/tail are present only
  // 挂载时根据头段是否仍非空选择尾段，结果可直接用于扣除空闲空间。
  bluefs_locked_extents_t finalize() const;
};

std::ostream& operator<<(std::ostream& out, const bluefs_locked_extents_t& e);

// 日志增量以完整属性替换旧值，仅对物理映射采用尾部追加。
struct bluefs_fnode_delta_t {
  // 重放按此编号找到待更新的文件节点。
  uint64_t ino;
  // 更新后的文件字节长度，包含封装开销，不是本次增长量。
  uint64_t size;
  // 记录本次更新后的修改时间。
  utime_t mtime;
  // 新映射应接入的文件字节位置，取自上次记录的分配边界。
  uint64_t offset; // Contains offset in file of extents.
                   // Equal to 'allocated' when created.
                   // Used for consistency checking.

  // 版本一没有模式字段，新建对象默认按普通文件解释。
  uint8_t encoding = PLAIN;
  // For envelope mode only.
  // 版本二另存封装内的有效字节数，供上层查询内容大小。
  uint64_t content_size; // The size of payload in the file; size = wal_size + n * envelope_size

  // 只保存新增的物理范围，单独更新属性时可以为空。
  mempool::bluefs::vector<bluefs_extent_t> extents;

  DENC_HELPERS

  // 估算增量所需的编码空间，版本选择必须和实际写入一致。
  void bound_encode(size_t& p) const {
    uint8_t version = 1, compat = 1;
    // 两种封装状态都要为模式和载荷长度预留空间。
    if (encoding == ENVELOPE  || encoding == ENVELOPE_FIN) {
      version = 2;
      compat = 2;
    }
    // 连同版本头和正文一起累计，正文共用下方的字段顺序。
    DENC_START_UNSAFE(version, compat, p);
    _denc_friend(*this, p, version);
    DENC_FINISH(p);
  }
  // 将增量写入连续缓冲区，普通文件沿用版本一。
  void encode(ceph::buffer::list::contiguous_appender& p) const {
    DENC_DUMP_PRE(bluefs_fnode_delta_t);
    uint8_t version = 1, compat = 1;
    // 封装增量要求至少版本二的读者理解新增字段。
    if (encoding == ENVELOPE  || encoding == ENVELOPE_FIN) {
      version = 2;
      compat = 2;
    }
    // 写出版本与兼容要求后，按所选版本追加正文。
    DENC_START_UNSAFE(version, compat, p);
    _denc_friend(*this, p, version);
    DENC_FINISH(p);
  }
  // 从记录头读取实际版本，按该版本恢复增量。
  void decode(ceph::buffer::ptr::const_iterator& p) {
    DENC_START_UNSAFE(2, !"value unused in decode", p);
    // 版本一只读取公共字段，未编码的模式沿用对象原值。
    _denc_friend(*this, p, struct_v);
    DENC_FINISH(p);
  }

  // 让估算、写入和读取共用同一份增量字段布局。
  template<typename T, typename P>
  friend std::enable_if_t<std::is_same_v<bluefs_fnode_delta_t, std::remove_const_t<T>>>
  _denc_friend(T& v, P& p, __u8& struct_v) {
    // 文件编号和最新长度使用变长整数，随后是修改时间。
    denc_varint(v.ino, p);
    denc_varint(v.size, p);
    denc(v.mtime, p);
    // 先保存追加起点，再保存从这里开始的新段，重放时可核对连续性。
    denc(v.offset, p);
    denc(v.extents, p);
    // 版本二起在段表后补充封装状态和有效载荷长度。
    if (struct_v >= 2) {
      denc_varint(v.encoding, p);
      denc_varint(v.content_size, p);
    }
  }
};
WRITE_CLASS_DENC(bluefs_fnode_delta_t)

std::ostream& operator<<(std::ostream& out, const bluefs_fnode_delta_t& delta);

// 文件节点把文件属性和有序设备段放在一起，读写双方用同一套逻辑偏移定位。
struct bluefs_fnode_t {
  // 文件表以此编号为键，编号一专用于 BlueFS 元数据日志。
  uint64_t ino;
  // 记录文件末端的字节位置，预分配可以让段表覆盖更大的范围。
  uint64_t size;
  // 文件修改时间随完整节点或增量一起写入日志。
  utime_t mtime;
  // 保留旧版设备偏好字段的一个字节，避免改变后续段表的位置。
  uint8_t __unused__ = 0; // was prefer_bdev
  // 按文件逻辑顺序排列，各段可以位于不同设备。
  mempool::bluefs::vector<bluefs_extent_t> extents;

  // precalculated logical offsets for extents vector entries
  // allows fast lookup for extent index by the offset value via upper_bound()
  // 下标与段表一一对应，值为前面各段长度的字节总和。
  mempool::bluefs::vector<uint64_t> extents_index;

  // 当前分配容量以字节计，正常追加时即下一段的逻辑起点。
  uint64_t allocated;
  // 下次提取增量时跳过的前缀字节数，推进它并不表示日志已刷盘。
  uint64_t allocated_commited;
  // 决定节点的编码版本以及重开文件时是否需要解析封装。
  uint8_t encoding = PLAIN;
  // envelope mode only
  // 封装内的有效字节数，重建索引时可按扫描结果修正。
  uint64_t content_size; ///< Payload bytes inside envelopes.
                         ///  When encoding == ENVELOPE indexing might update the value.
  // 空节点没有文件映射，分配边界和增量起点均从零开始。
  bluefs_fnode_t() : ino(0), size(0), allocated(0), allocated_commited(0), content_size(0) {}
  // 可先指定文件属性，物理映射仍需另外追加。
  bluefs_fnode_t(uint64_t _ino, uint64_t _size, utime_t _mtime) :
    ino(_ino), size(_size), mtime(_mtime), allocated(0), allocated_commited(0), content_size(0) {}
  // 复制时先带入源节点的容量和增量起点，随后逐段追加映射。
  bluefs_fnode_t(const bluefs_fnode_t& other) :
    ino(other.ino), size(other.size), mtime(other.mtime),
    allocated(other.allocated),
    allocated_commited(other.allocated_commited),
    encoding(other.encoding),
    content_size(other.content_size) {
    // 注意追加还会累加段长，源容量非零时首个索引也从该容量起算。
    clone_extents(other);
  }

  // 返回已分配字节数，写入方据此判断是否还要向设备申请空间。
  uint64_t get_allocated() const {
    return allocated;
  }

  // 段表被整体读入或截短后，从头重建逻辑起点并重设增量边界。
  void recalc_allocated() {
    allocated = 0;
    // 为每段预留一个索引项，清掉与旧段表对应的起点。
    extents_index.reserve(extents.size());
    extents_index.clear();
    // 按文件顺序遍历，每轮进入时累计值恰为当前段的逻辑起点。
    for (auto& p : extents) {
      // 先记录起点再计入本段长度，下一轮才会移到本段末端。
      extents_index.emplace_back(allocated);
      allocated += p.length;
    }
    // 重建后的全部映射作为基线，下一次增量只收集后续追加。
    allocated_commited = allocated;
  }

  DENC_HELPERS
  // 根据文件模式估算完整节点的编码上界，内存索引无需写出。
  void bound_encode(size_t& p) const {
    uint8_t version = 1, compat = 1;
    // 开放和已关闭的封装文件都使用扩展布局。
    if (encoding == ENVELOPE || encoding == ENVELOPE_FIN) {
      version = 2;
      compat = 2;
    }
    // 计入结构头并按实际编码顺序累计字段大小。
    DENC_START_UNSAFE(version, compat, p);
    _denc_friend(*this, p, version);
    DENC_FINISH(p);
  }
  // 写出完整节点，普通文件保留旧格式以便旧读者读取。
  void encode(ceph::buffer::list::contiguous_appender& p) const {
    DENC_DUMP_PRE(bluefs_fnode_t);
    uint8_t version = 1, compat = 1;
    // 一旦带有封装信息，最低兼容版本也提升到二。
    if (encoding == ENVELOPE || encoding == ENVELOPE_FIN) {
      version = 2;
      compat = 2;
    }
    // 用所选版本封装节点正文，结构结束处确定正文长度。
    DENC_START_UNSAFE(version, compat, p);
    _denc_friend(*this, p, version);
    DENC_FINISH(p);
  }

  // 解码完成后恢复按文件偏移查段所需的内存状态。
  void decode(ceph::buffer::ptr::const_iterator& p) {
    DENC_START_UNSAFE(2, !"value unused in decode", p);
    // 取记录头中的版本决定是否读取封装字段。
    _denc_friend(*this, p, struct_v);
    DENC_FINISH(p);
    // 盘上只有段表，容量与索引都要按解码出的段长重新计算。
    recalc_allocated();
  }

  // 完整节点与增量共享属性含义，但此处写入旧字段占位和全部映射。
  template<typename T, typename P>
  friend std::enable_if_t<std::is_same_v<bluefs_fnode_t, std::remove_const_t<T>>>
  _denc_friend(T& v, P& p, __u8& struct_v) {
    // 先按变长格式存取文件编号和长度，再存取修改时间。
    denc_varint(v.ino, p);
    denc_varint(v.size, p);
    denc(v.mtime, p);
    // 即使已不按文件指定首选设备，也要保留旧格式中的这个位置。
    denc(v.__unused__, p);
    // 段表按文件顺序编码，解码时据此恢复逻辑偏移。
    denc(v.extents, p);
    // 旧记录到段表即结束，版本二起才有模式和载荷字节数。
    if (struct_v >= 2) {
      denc_varint(v.encoding, p);
      denc_varint(v.content_size, p);
    }
  }
  // 将当前全部分配纳入基线，后续生成增量时不会重复描述这些段。
  void reset_delta() {
    allocated_commited = allocated;
  }
  // 将源映射追加到本节点末尾，源节点继续持有自己的段表。
  void clone_extents(const bluefs_fnode_t& fnode) {
    for (const auto& p : fnode.extents) {
      // 逐段经过追加路径，使跨越两张表边界的连续范围也能合并。
      append_extent(p);
    }
  }
  // 接收重放增量等来源的段表，调用结束后来源容器为空。
  void claim_extents(mempool::bluefs::vector<bluefs_extent_t>& extents) {
    for (const auto& p : extents) {
      // 使用目标当前容量定位新增映射，维持原有文件顺序。
      append_extent(p);
    }
    // 清除的是来源描述符，设备空间仍由目标映射引用。
    extents.clear();
  }
  // 追加一段分配结果，尽可能在不增加索引项的情况下扩展末段。
  void append_extent(const bluefs_extent_t& ext) {
    // 仅当同设备物理相邻且合计长度严格小于 0xffffffff 时合并，计算前先扩宽。
    if (!extents.empty() &&
	extents.back().end() == ext.offset &&
	extents.back().bdev == ext.bdev &&
	(uint64_t)extents.back().length + (uint64_t)ext.length < 0xffffffff) {
      // 延长末段不会改变它在文件中的起点。
      extents.back().length += ext.length;
    } else {
      // 新段以追加前的总容量为逻辑起点，与段表同步增加一项。
      extents_index.emplace_back(allocated);
      extents.push_back(ext);
    }
    // 两种路径都增加分配容量，文件长度和增量起点保持原值。
    allocated += ext.length;
  }

  // 调用前段表须非空，移去首段后剩余映射从文件偏移零重新开始。
  void pop_front_extent() {
    auto it = extents.begin();
    // 先扣除首段容量并移去对应索引，仍保留首段供下方读取长度。
    allocated -= it->length;
    extents_index.erase(extents_index.begin());
    // 每个剩余段的逻辑起点都前移同样的字节数，设备地址不变。
    for (auto& i: extents_index) {
      i -= it->length;
    }
    // 删除描述符本身不会把物理范围交还分配器。
    extents.erase(it);
  }
  
  // 交换文件身份、长度、时间与映射，封装模式和载荷长度仍留在各自对象中。
  void swap(bluefs_fnode_t& other) {
    std::swap(ino, other.ino);
    std::swap(size, other.size);
    std::swap(mtime, other.mtime);
    // 段表相关状态必须一起交换，避免按另一张表的偏移寻址。
    swap_extents(other);
  }
  // 仅交换分配映射，供替换文件存储位置时保留原有文件属性。
  void swap_extents(bluefs_fnode_t& other) {
    // 物理段与逻辑起点按相同下标配对迁移。
    other.extents.swap(extents);
    other.extents_index.swap(extents_index);
    // 容量和已记录的前缀也随映射迁移，后续增量才能从对应位置开始。
    std::swap(allocated, other.allocated);
    std::swap(allocated_commited, other.allocated_commited);
  }
  // 清空映射及两条分配边界，文件长度和实际空间回收由调用方处理。
  void clear_extents() {
    extents_index.clear();
    extents.clear();
    allocated = 0;
    allocated_commited = 0;
  }

  // 按文件字节位置查段，未命中返回尾迭代器，调用方须提供段内偏移的输出地址。
  mempool::bluefs::vector<bluefs_extent_t>::iterator seek(
    uint64_t off, uint64_t *x_off);
  // 填充并返回调用方的增量对象，编码完成后另用 reset_delta 推进边界。
  bluefs_fnode_delta_t* make_delta(bluefs_fnode_delta_t* delta);

  void dump(ceph::Formatter *f) const;
  static std::list<bluefs_fnode_t> generate_test_instances();
};
WRITE_CLASS_DENC(bluefs_fnode_t)

std::ostream& operator<<(std::ostream& out, const bluefs_fnode_t& file);

// 超级块保存的设备角色组合，用于比对当前打开的设备布局。
struct bluefs_layout_t {
  // 与 BlueStore 共用空间的设备在 BlueFS 中的编号。
  unsigned shared_bdev = 0;         ///< which bluefs bdev we are sharing
  // 为真表示数据库使用独立的 block.db。
  bool dedicated_db = false;        ///< whether block.db is present
  // 为真表示预写日志使用独立的 block.wal。
  bool dedicated_wal = false;       ///< whether block.wal is present

  // 两类专用设备都缺席时，数据库和预写日志均使用共享设备。
  bool single_shared_device() const {
    return !dedicated_db && !dedicated_wal;
  }

  // 共享设备号及两个独立设备标志须逐一相同，布局校验才通过。
  bool operator==(const bluefs_layout_t& other) const {
    return shared_bdev == other.shared_bdev &&
           dedicated_db == other.dedicated_db &&
           dedicated_wal == other.dedicated_wal;
  }

  // 将三项角色信息作为一个带版本的布局记录写入。
  void encode(ceph::buffer::list& bl) const;
  // 从超级块的可选布局字段恢复设备角色。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<bluefs_layout_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(bluefs_layout_t)

// 超级块提供重放元数据日志的起点，读取它时尚未恢复文件表。
struct bluefs_super_t {
  // 基线版本支持记住设备布局。
  static constexpr uint8_t BASELINE = 2;
  // 封装模式要求超级块读者理解版本三。
  static constexpr uint8_t ENVELOPE_MODE_ENABLED = 3;

  // 写超级块前根据日志是否使用封装决定写出版本。
  uint8_t _version = BASELINE; ///< usually we hide encoding version,
                               ///  but we need to tie features to it
  // 本实例的标识用于排除设备上残留的其他文件系统事务。
  uuid_d uuid;      ///< unique to this bluefs instance
  // 记录拥有该文件系统的 OSD 身份，与日志事务使用的标识分开。
  uuid_d osd_uuid;  ///< matches the osd that owns us
  // 每次写超级块前递增，独立于日志事务序号。
  uint64_t seq;     ///< sequence counter
  // 读写和日志填充使用的块大小，单位为字节。
  uint32_t block_size;

  // 保存日志文件的起始映射，重放可从日志中的更新继续扩展它。
  bluefs_fnode_t log_fnode;

  // 旧超级块可以没有设备布局，存在时才核对当前配置。
  std::optional<bluefs_layout_t> memorized_layout;

  // 新超级块从序号零开始，块大小可由格式化路径覆盖。
  bluefs_super_t();

  // 块大小为二的幂时，与此掩码按位与可向下对齐到块首。
  uint64_t block_mask() const {
    return ~((uint64_t)block_size - 1);
  }

  // 写入超级块正文，外层负责校验码、块填充和设备写入。
  void encode(ceph::buffer::list& bl) const;
  // 解出日志节点及可选布局，供挂载继续重放。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<bluefs_super_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(bluefs_super_t)

std::ostream& operator<<(std::ostream&, const bluefs_super_t& s);


// 一笔 BlueFS 元数据事务按追加顺序保存操作，设备写回由外层日志路径完成。
struct bluefs_transaction_t {
  // 操作码以单字节写入日志，重放靠它决定后续参数的数量与类型。
  typedef enum {
    // 零值占位，文件系统初始化使用另一个操作码。
    OP_NONE = 0,
    // 标识初始空文件系统。
    OP_INIT,        ///< initial (empty) file system marker
    // 旧日志中增加可用空间的记录，重放仍需读过参数。
    OP_ALLOC_ADD,   ///< OBSOLETE: add extent to available block storage (extent)
    // 旧日志中移除可用空间的记录，保留编号以兼容历史日志。
    OP_ALLOC_RM,    ///< OBSOLETE: remove extent from available block storage (extent)
    // 建立目录中文件名到节点编号的映射。
    OP_DIR_LINK,    ///< (re)set a dir entry (dirname, filename, ino)
    // 解除一个名称与节点的关联。
    OP_DIR_UNLINK,  ///< remove a dir entry (dirname, filename)
    // 在目录表中建立指定名称。
    OP_DIR_CREATE,  ///< create a dir (dirname)
    // 从目录表移除指定目录。
    OP_DIR_REMOVE,  ///< remove a dir (dirname)
    // 用完整节点描述文件，包括全部物理映射。
    OP_FILE_UPDATE, ///< set/update file metadata (file)
    // 按编号移除文件节点。
    OP_FILE_REMOVE, ///< remove file (ino)
    // 重放同时切换下一笔事务的序号和读取位置。
    OP_JUMP,        ///< jump the seq # and offset
    // 仅调整下一笔期望的序号，继续顺序读取。
    OP_JUMP_SEQ,    ///< jump the seq #
    // 更新节点属性并追加新增映射。
    OP_FILE_UPDATE_INC, ///< incremental update file metadata (file)
  } op_t;

  // 重放先比对超级块中的实例标识，避免接入其他实例的日志。
  uuid_d uuid;          ///< fs uuid
  // 标识本笔事务，普通重放要求它紧接上一笔。
  uint64_t seq;         ///< sequence number
  // 这里只累计操作码和参数，事务头与校验码在整体编码时加入。
  ceph::buffer::list op_bl;     ///< encoded transaction ops
  // 默认序号为零，正常日志写入前才确定本笔序号。
  bluefs_transaction_t() : seq(0) {}
  // 可为单独构造的日志记录指定所属实例与事务序号。
  bluefs_transaction_t(const uuid_d& _uuid, uint64_t s) : uuid(_uuid), seq(s) {}

  // 日志写入方取走编码结果后，用同一实例标识开始积累新操作。
  void reset(const uuid_d& uuid) {
    *this = bluefs_transaction_t(uuid, 0);
  }
  // 只按操作串判断是否有工作，设置身份和序号不会产生操作。
  bool empty() const {
    return op_bl.length() == 0;
  }

  // 格式化时追加无参数的初始化标记。
  void op_init() {
    using ceph::encode;
    encode((__u8)OP_INIT, op_bl);
  }
  // 记录待创建的目录名，字符串在调用时就编码进操作串。
  void op_dir_create(std::string_view dir) {
    using ceph::encode;
    encode((__u8)OP_DIR_CREATE, op_bl);
    encode(dir, op_bl);
  }
  // 记录要从目录表删除的名称。
  void op_dir_remove(std::string_view dir) {
    using ceph::encode;
    encode((__u8)OP_DIR_REMOVE, op_bl);
    encode(dir, op_bl);
  }
  // 按目录名、文件名、节点编号的顺序记录一次链接。
  void op_dir_link(std::string_view dir, std::string_view file, uint64_t ino) {
    using ceph::encode;
    encode((__u8)OP_DIR_LINK, op_bl);
    encode(dir, op_bl);
    encode(file, op_bl);
    // 最后的编号将目录项指向文件表中对应的节点。
    encode(ino, op_bl);
  }
  // 解除链接只需目录和文件名，节点删除另有操作。
  void op_dir_unlink(std::string_view dir, std::string_view file) {
    using ceph::encode;
    encode((__u8)OP_DIR_UNLINK, op_bl);
    encode(dir, op_bl);
    encode(file, op_bl);
  }
  // 写入完整节点，截断改变旧映射时可用它替换重放方的段表。
  void op_file_update(bluefs_fnode_t& file) {
    using ceph::encode;
    encode((__u8)OP_FILE_UPDATE, op_bl);
    // 先把当前完整映射写入操作串，再重设增量边界。
    encode(file, op_bl);
    // 后续更新以这份快照为起点，此时事务仍可能只在内存中。
    file.reset_delta();
  }
  /* streams update to bufferlist and clears update state */
  // 追加属性和新增映射，脏文件路径由调用方持有日志锁和脏文件集合锁。
  void op_file_update_inc(bluefs_fnode_t& file) {
    using ceph::encode;
    bluefs_fnode_delta_t delta;
    // 从旧边界提取新增范围，不能先重置文件的增量状态。
    file.make_delta(&delta);
    encode((__u8)OP_FILE_UPDATE_INC, op_bl);
    // 即使段表为空也写入增量，以保留大小或时间变化。
    encode(delta, op_bl);
    // 操作已进入缓冲区即可推进边界，稳定序号要等日志设备刷写后才推进。
    file.reset_delta();
  }

  // 仅记录要移除的节点编号，待释放的设备区间由 BlueFS 另行管理。
  void op_file_remove(uint64_t ino) {
    using ceph::encode;
    encode((__u8)OP_FILE_REMOVE, op_bl);
    encode(ino, op_bl);
  }
  // 日志压缩时指定后续事务的序号和日志文件内的字节位置。
  void op_jump(uint64_t next_seq, uint64_t offset) {
    using ceph::encode;
    encode((__u8)OP_JUMP, op_bl);
    // 重放按此顺序先调整期望序号，再跳过到目标位置之间的字节。
    encode(next_seq, op_bl);
    encode(offset, op_bl);
  }
  // 压缩后若下一条记录紧邻当前记录，只需衔接序号。
  void op_jump_seq(uint64_t next_seq) {
    using ceph::encode;
    encode((__u8)OP_JUMP_SEQ, op_bl);
    encode(next_seq, op_bl);
  }
  // 将来源操作移到本事务末尾，沿用目标事务的实例标识和序号。
  void claim_ops(bluefs_transaction_t& from) {
    op_bl.claim_append(from.op_bl);
  }

  // 向已有估算值累加本笔事务编码上界，块对齐另算。
  void bound_encode(size_t &s) const;
  // 将事务头、操作串及操作串校验码追加到目标缓冲区。
  void encode(ceph::buffer::list& bl) const;
  // 读取并校验完整操作串，校验失败以异常通知重放方。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<bluefs_transaction_t> generate_test_instances();
};
WRITE_CLASS_ENCODER(bluefs_transaction_t)

std::ostream& operator<<(std::ostream& out, const bluefs_transaction_t& t);

#endif
