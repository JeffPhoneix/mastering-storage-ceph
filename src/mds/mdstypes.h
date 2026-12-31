// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDSTYPES_H
#define CEPH_MDSTYPES_H

#include "include/int_types.h"

#include <iosfwd>
#include <set>
#include <map>
#include <string>
#include <string_view>
#include <shared_mutex>

#include "common/DecayCounter.h"
#include "common/entity_name.h"

#include "include/frag.h"
#include "include/interval_set.h"
#include "include/fs_types.h"
#include "include/types.h" // for ceph_tid_t, version_t
#include "include/utime.h"

#include "include/ceph_assert.h"
#include "include/client_t.h"
#include "include/cephfs/dump.h"
#include "include/cephfs/types.h"

// 这些编号区分 MDS 内部消息类别，缓存消息由对应分发入口接收。
#define MDS_PORT_CACHE   0x200
// 为锁管理消息保留独立类别编号。
#define MDS_PORT_LOCKER  0x300
// 迁移消息单独交给子树迁移器。
#define MDS_PORT_MIGRATOR 0x400

// 每个 rank 在内部编号空间中占用十个暂存目录位置。
#define NUM_STRAY                 10

// Inode numbers 1,2 and 4 please see CEPH_INO_* in include/ceph_fs.h

// 各 rank 的私有元数据目录从此处按编号顺排。
#define MDS_INO_MDSDIR_OFFSET     (1*MAX_MDS)
// 暂存目录放在清理队列号段之后，用于容纳失去原主链接的 inode。
#define MDS_INO_STRAY_OFFSET      (6*MAX_MDS)

// Locations for journal data
// 主日志对象编号由本段起点加 rank 得到。
#define MDS_INO_LOG_OFFSET        (2*MAX_MDS)
// 日志重写时备用日志使用另一段编号。
#define MDS_INO_LOG_BACKUP_OFFSET (3*MAX_MDS)
// 日志指针对象单独编号，用来定位当前日志。
#define MDS_INO_LOG_POINTER_OFFSET    (4*MAX_MDS)
// 每个 rank 的清理队列有独立的持久化对象。
#define MDS_INO_PURGE_QUEUE       (5*MAX_MDS)

// 跳过所有暂存目录后到达私有编号区间的右开边界。
#define MDS_INO_SYSTEM_BASE       ((6*MAX_MDS) + (MAX_MDS * NUM_STRAY))

// 先按所属 rank 分组，再按组内下标定位暂存目录。
#define MDS_INO_STRAY(x,i)  (MDS_INO_STRAY_OFFSET+((((unsigned)(x))*NUM_STRAY)+((unsigned)(i))))
// 每个 rank 只对应一个私有元数据目录。
#define MDS_INO_MDSDIR(x) (MDS_INO_MDSDIR_OFFSET+((unsigned)x))

// 判断编号是否落在所有 rank 的暂存目录区间内。
#define MDS_INO_IS_STRAY(i)  ((i) >= MDS_INO_STRAY_OFFSET  && (i) < (MDS_INO_STRAY_OFFSET+(MAX_MDS*NUM_STRAY)))
// 私有元数据目录单独占一个长度为最大 rank 数的区间。
#define MDS_INO_IS_MDSDIR(i) ((i) >= MDS_INO_MDSDIR_OFFSET && (i) < (MDS_INO_MDSDIR_OFFSET+MAX_MDS))
// 已知是私有目录后，减去段起点即可恢复所属 rank。
#define MDS_INO_MDSDIR_OWNER(i) (signed ((unsigned (i)) - MDS_INO_MDSDIR_OFFSET))
// 根、全局快照域和各私有元数据目录都可作为基础 inode。
#define MDS_INO_IS_BASE(i)   ((i) == CEPH_INO_ROOT || (i) == CEPH_INO_GLOBAL_SNAPREALM || MDS_INO_IS_MDSDIR(i))
// 暂存目录的相对编号除以每组大小得到所属 rank。
#define MDS_INO_STRAY_OWNER(i) (signed (((unsigned (i)) - MDS_INO_STRAY_OFFSET) / NUM_STRAY))
// 同一相对编号的余数用于索引该 rank 的暂存目录数组。
#define MDS_INO_STRAY_INDEX(i) (((unsigned (i)) - MDS_INO_STRAY_OFFSET) % NUM_STRAY)

// 只覆盖 MDS 私有号段，根等更小的保留编号不在其中。
#define MDS_IS_PRIVATE_INO(i) ((i) < MDS_INO_SYSTEM_BASE && (i) >= MDS_INO_MDSDIR_OFFSET)

class JSONObj;

// 用文件系统编号和其内部的 rank 标识角色，守护进程更替不改变角色。
class mds_role_t {
public:
  // 指定文件系统和 rank 后即可定位该文件系统内的服务位置。
  mds_role_t(fs_cluster_id_t fscid_, mds_rank_t rank_)
    : fscid(fscid_), rank(rank_)
  {}
  // 默认角色没有分配到任何 rank。
  mds_role_t() {}

  // 先按文件系统分组，同组内再比较 rank。
  bool operator<(mds_role_t const &rhs) const {
    if (fscid < rhs.fscid) {
      return true;
    // 仅当两个文件系统相同时，rank 大小才决定次序。
    } else if (fscid == rhs.fscid) {
      return rank < rhs.rank;
    } else {
      return false;
    }
  }

  // 是否为空角色只取决于 rank 是否为未分配值。
  bool is_none() const {
    return (rank == MDS_RANK_NONE);
  }

  void print(std::ostream& out) const;

  // 文件系统编号限定 rank 所属的编号空间。
  fs_cluster_id_t fscid = FS_CLUSTER_ID_NONE;
  // 文件系统内的逻辑位置，未分配时使用专门的哨兵。
  mds_rank_t rank = MDS_RANK_NONE;
};

// CAPS
inline std::string gcap_string(int cap)
{
  std::string s;
  if (cap & CEPH_CAP_GSHARED) s += "s";  
  if (cap & CEPH_CAP_GEXCL) s += "x";
  if (cap & CEPH_CAP_GCACHE) s += "c";
  if (cap & CEPH_CAP_GRD) s += "r";
  if (cap & CEPH_CAP_GWR) s += "w";
  if (cap & CEPH_CAP_GBUFFER) s += "b";
  if (cap & CEPH_CAP_GWREXTEND) s += "a";
  if (cap & CEPH_CAP_GLAZYIO) s += "l";
  return s;
}
inline std::string ccap_string(int cap)
{
  std::string s;
  if (cap & CEPH_CAP_PIN) s += "p";

  int a = (cap >> CEPH_CAP_SAUTH) & 3;
  if (a) s += 'A' + gcap_string(a);

  a = (cap >> CEPH_CAP_SLINK) & 3;
  if (a) s += 'L' + gcap_string(a);

  a = (cap >> CEPH_CAP_SXATTR) & 3;
  if (a) s += 'X' + gcap_string(a);

  a = cap >> CEPH_CAP_SFILE;
  if (a) s += 'F' + gcap_string(a);

  if (s.length() == 0)
    s = "-";
  return s;
}

namespace std {
  // 快照版本与当前版本可共存于同一 inode 散列表。
  template<> struct hash<vinodeno_t> {
    // 同时混合 inode 号和快照号，避免同一文件各版本固定落入同一桶。
    size_t operator()(const vinodeno_t &vino) const { 
      hash<inodeno_t> H;
      hash<uint64_t> I;
      return H(vino.ino) ^ I(vino.snapid);
    }
  };
}

std::ostream& operator<<(std::ostream &out, const vinodeno_t &vino);

// 损坏标记按位组合，零表示未设置任何标志。
typedef uint32_t damage_flags_t;

// 均衡器用 rank 作位下标筛选可接收子树的 MDS。
typedef std::bitset<MAX_MDS> max_mds_bitset_t;

// 让属性名称使用所属元数据容器指定的字符分配器。
template<template<typename> class Allocator>
using alloc_string = std::basic_string<char,std::char_traits<char>,Allocator<char>>;

// 扩展属性以名称为键、二进制缓冲区为值，分配器覆盖键和映射节点。
template<template<typename> class Allocator>
using xattr_map = std::map<alloc_string<Allocator>,
			   ceph::bufferptr,
			   std::less<alloc_string<Allocator>>,
			   Allocator<std::pair<const alloc_string<Allocator>,
					       ceph::bufferptr>>>; // FIXME bufferptr not in mempool

// 解码时让属性值独立持有内存，避免随输入缓冲区保留无关数据。
template<template<typename> class Allocator>
inline void decode_noshare(xattr_map<Allocator>& xattrs, ceph::buffer::list::const_iterator &p)
{
  __u32 n;
  // 前缀给出键值对个数，不能当成属性总字节数。
  decode(n, p);
  // 每轮消费一个名称和一段带长度的二进制值。
  while (n-- > 0) {
    alloc_string<Allocator> key;
    // 属性名按字符串编码读取，值可以包含零字节。
    decode(key, p);
    __u32 len;
    // 该长度只覆盖当前属性的值。
    decode(len, p);
    // 深拷贝指定字节并推进迭代器，遇到同名属性会覆盖原值。
    p.copy_deep(len, xattrs[key]);
  }
}

/*
 * like an inode, but for a dir frag 
 */
// 目录分片头保存版本、统计基线和清理进度，供缓存恢复分片状态。
struct fnode_t {
  // 把分片统计和巡检进度封装到同一版本记录。
  void encode(ceph::buffer::list &bl) const;
  // 从兼容的旧分片头恢复实际存在的字段。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  void decode_json(JSONObj *obj);
  static std::list<fnode_t> generate_test_instances();

  // 分片内容版本供提交时区分不同轮次的更新。
  version_t version = 0;
  // 快照清理已经推进到的销毁边界，用于识别尚需清理的历史目录项。
  snapid_t snap_purged_thru;   // the max_last_destroy snapid we've been purged thru
  // 直接子项的现值与已汇总值之差是待计入目录的增量。
  frag_info_t fragstat, accounted_fragstat;
  // 子树递归统计另有入账基线，供向祖先逐级传播差额。
  nest_info_t rstat, accounted_rstat;
  // 分片自身的损坏位与所属目录 inode 的标记分别保存。
  damage_flags_t damage_flags = 0;

  // we know we and all our descendants have been scrubbed since this version
  // 递归巡检已覆盖到的版本包含本分片及后代。
  version_t recursive_scrub_version = 0;
  // 记录这轮递归巡检对应的时间。
  utime_t recursive_scrub_stamp;
  // version at which we last scrubbed our personal data structures
  // 本地版本只说明本分片结构的巡检进度。
  version_t localized_scrub_version = 0;
  // 本地巡检时间独立于递归巡检时间。
  utime_t localized_scrub_stamp;
};
WRITE_CLASS_ENCODER(fnode_t)


// 为尚有递归统计差额的历史快照区间保留一条记录。
struct old_rstat_t {
  // 写出区间下界及用于计算差额的两份统计。
  void encode(ceph::buffer::list& bl) const;
  // 还原历史统计时保留原来的入账基线。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<old_rstat_t> generate_test_instances();

  void print(std::ostream& out) const;

  // 可见区间从此快照开始，到外层稀疏映射的键为止。
  snapid_t first;
  // 前者是区间的递归统计，后者是已向上汇总的部分。
  nest_info_t rstat, accounted_rstat;
};
WRITE_CLASS_ENCODER(old_rstat_t)

// 可扩展位集同时用于会话特性和指标种类，两者分别编号。
class feature_bitset_t {
public:
  // 每块保存六十四个连续位号。
  typedef uint64_t block_type;
  // 块宽以位计，编码长度则以字节计。
  static const size_t bits_per_block = sizeof(block_type) * 8;

  // 复制完整块序列，使计算缺失位时能保留原始要求。
  feature_bitset_t(const feature_bitset_t& other) : _vec(other._vec) {}
  // 转移块存储，接收方取得原集合的内容。
  feature_bitset_t(feature_bitset_t&& other) : _vec(std::move(other._vec)) {}
  // 整数输入是位掩码，默认零构造空集合。
  feature_bitset_t(unsigned long value = 0);
  // 字符串输入是逗号分隔的数字位号，内部会先排序。
  feature_bitset_t(std::string_view);
  // 数组输入须按位号非递减排列，允许重复别名。
  feature_bitset_t(const std::vector<size_t>& array);
  // 用独立副本替换所有块，保留源位集供其他会话检查。
  feature_bitset_t& operator=(const feature_bitset_t& other) {
    _vec = other._vec;
    return *this;
  }
  // 移动赋值接管整组存储，替换之前的支持位。
  feature_bitset_t& operator=(feature_bitset_t&& other) {
    _vec = std::move(other._vec);
    return *this;
  }
  // 原地移除另一集合已有的特性，剩余位表示差集。
  feature_bitset_t& operator-=(const feature_bitset_t& other);
  // 即使存储块仍在，只要所有位都清零就视为空集。
  bool empty() const {
    //block_type is a uint64_t. If the vector is only composed of 0s, then it's still "empty"
    // 逐块检查，遇到任意已置位的块即可停止。
    for (auto& v : _vec) {
      if (v)
	return false;
    }
    return true;
  }
  // 查询单个位号时不会扩充存储。
  bool test(size_t bit) const {
    // 对端没有发送的高位按不支持处理。
    if (bit >= bits_per_block * _vec.size())
      return false;
    // 块号和块内偏移共同定位待检查的单个位。
    return _vec[bit / bits_per_block] & ((block_type)1 << (bit % bits_per_block));
  }
  // 按位号添加特性，重复添加保持原值。
  void insert(size_t bit) {
    size_t n = bit / bits_per_block;
    // 仅在目标块缺失时扩容，中间新增块默认全零。
    if (n >= _vec.size())
      _vec.resize(n + 1);
    // 保留同块内已经声明的其他特性。
    _vec[n] |= ((block_type)1 << (bit % bits_per_block));
  }
  // 删除特性时保持其余位号不变。
  void erase(size_t bit) {
    size_t n = bit / bits_per_block;
    // 尚未分配的块中没有可删除的位。
    if (n >= _vec.size())
      return;
    // 只清除指定掩码覆盖的位。
    _vec[n] &= ~((block_type)1 << (bit % bits_per_block));
    // 只有操作最后一块时才尝试收缩存储。
    if (n + 1 == _vec.size()) {
      // 连续移除全零尾块，不能移除中间空块而改变后续编号。
      while (!_vec.empty() && _vec.back() == 0)
	_vec.pop_back();
    }
  }
  // 清空全部声明，后续位查询均返回假。
  void clear() {
    _vec.clear();
  }
  // 相等比较要求块序列一致，空向量和单个零块即使都判空也不相等。
  bool operator==(const feature_bitset_t& other) const {
    return _vec == other._vec;
  }
  // 尾部多出的零块也会使两组存储判为不同。
  bool operator!=(const feature_bitset_t& other) const {
    return _vec != other._vec;
  }
  // 写入字节数和不带元素个数的连续块。
  void encode(ceph::buffer::list& bl) const;
  // 接受末块不足八字节的输入，缺失高位补零。
  void decode(ceph::buffer::list::const_iterator &p);
  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;
  static std::list<feature_bitset_t> generate_test_instances();
private:
  // 根据有序位号的末项预先确定块数。
  void init_array(const std::vector<size_t>& v);

  // 从低位块到高位块排列，块下标决定整组位号的起点。
  std::vector<block_type> _vec;
};
WRITE_CLASS_ENCODER(feature_bitset_t)

// 客户端指标规格只描述可上报的种类，独立于会话协议特性。
struct metric_spec_t {
  // 默认没有声明可上报的指标。
  metric_spec_t() {}
  // 复制规格后两份指标集合可独立修改。
  metric_spec_t(const metric_spec_t& other) :
    metric_flags(other.metric_flags) {}
  // 接管已有规格的指标位集。
  metric_spec_t(metric_spec_t&& other) :
    metric_flags(std::move(other.metric_flags)) {}
  // 从仍需保留的位集复制一份指标声明。
  metric_spec_t(const feature_bitset_t& mf) :
    metric_flags(mf) {}
  // 对临时位集直接接管其存储。
  metric_spec_t(feature_bitset_t&& mf) :
    metric_flags(std::move(mf)) {}

  // 以对端的整份指标声明替换当前规格。
  metric_spec_t& operator=(const metric_spec_t& other) {
    metric_flags = other.metric_flags;
    return *this;
  }
  // 移动更新时不保留原先的指标位。
  metric_spec_t& operator=(metric_spec_t&& other) {
    metric_flags = std::move(other.metric_flags);
    return *this;
  }

  // 没有任何有效指标位时视为未声明指标。
  bool empty() const {
    return metric_flags.empty();
  }

  // 重置规格时清除所有可上报种类。
  void clear() {
    metric_flags.clear();
  }

  // 将指标位集封装为可独立演进的记录。
  void encode(ceph::buffer::list& bl) const;
  // 从客户端元数据中的指标记录恢复支持种类。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<metric_spec_t> generate_test_instances();
  void print(std::ostream& out) const;

  // set of metrics that a client is capable of forwarding
  // 位下标对应客户端指标类型，不存放采样结果。
  feature_bitset_t metric_flags;
};
WRITE_CLASS_ENCODER(metric_spec_t)

/*
 * client_metadata_t
 */
// 会话元数据将文本描述、协议支持位和指标规格一起传递。
struct client_metadata_t {
  // 客户端描述项按字符串键唯一保存。
  using kv_map_t = std::map<std::string,std::string>;
  // 遍历接口只允许读出键值对。
  using iterator = kv_map_t::const_iterator;

  // 默认元数据不包含描述或能力声明。
  client_metadata_t() {}
  // 创建会话描述时复制三组输入，后续变更互不影响。
  client_metadata_t(const kv_map_t& kv, const feature_bitset_t &f, const metric_spec_t &mst) :
    kv_map(kv),
    features(f),
    metric_spec(mst) {}
  // 整体赋值会替换原有键值表和两组能力声明。
  client_metadata_t& operator=(const client_metadata_t& other) {
    kv_map = other.kv_map;
    features = other.features;
    metric_spec = other.metric_spec;
    return *this;
  }

  // 只有三部分全空时才能将这份元数据视为空。
  bool empty() const { return kv_map.empty() && features.empty() && metric_spec.empty(); }
  // 查询描述键不会插入不存在的条目。
  iterator find(const std::string& key) const { return kv_map.find(key); }
  // 从有序描述表的首项开始遍历。
  iterator begin() const { return kv_map.begin(); }
  // 以尾后位置表示遍历结束或查询未命中。
  iterator end() const { return kv_map.end(); }
  // 删除指定描述项不改变协议能力。
  void erase(iterator it) { kv_map.erase(it); }
  // 写入入口会为新键创建空字符串。
  std::string& operator[](const std::string& key) { return kv_map[key]; }
  // 恢复会话时补齐缺失的描述键，并采用传入的两组能力。
  void merge(const client_metadata_t& other) {
    // 范围插入保留本地已有同名键的值。
    kv_map.insert(other.kv_map.begin(), other.kv_map.end());
    // 支持位和指标规格整体替换，不能把已撤销的能力并回来。
    features = other.features;
    metric_spec = other.metric_spec;
  }
  // 清空会话附带的信息时同时撤销两组声明。
  void clear() {
    kv_map.clear();
    features.clear();
    metric_spec.clear();
  }

  // 将描述表和能力集合写入带版本的元数据记录。
  void encode(ceph::buffer::list& bl) const;
  // 按版本区分仅有文本描述和附带能力的记录。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<client_metadata_t> generate_test_instances();

  // 客户端提供的文本属性按名称检索。
  kv_map_t kv_map;
  // 文件系统协议位供服务端检查挂载要求并选择兼容行为。
  feature_bitset_t features;
  // 客户端可上报的指标另用一套位号。
  metric_spec_t metric_spec;
};
WRITE_CLASS_ENCODER(client_metadata_t)

/*
 * session_info_t - durable part of a Session
 */
// 会话持久状态保留重放去重和编号分配所需的信息。
struct session_info_t {
  // 从来源实体的数字部分取得客户端编号。
  client_t get_client() const { return client_t(inst.name.num()); }
  // 以本会话记录的支持位判断能否使用协议扩展。
  bool has_feature(size_t bit) const { return client_metadata.features.test(bit); }
  // 返回实例中的实体名引用，生命周期受当前会话约束。
  const entity_name_t& get_source() const { return inst.name; }

  // 回收会话业务状态时保留来源实例和认证主体。
  void clear_meta() {
    // 放弃可用编号并清除请求与能力刷新两类去重记录。
    prealloc_inos.clear();
    completed_requests.clear();
    completed_flushes.clear();
    // 同时清除客户端描述，防止复用旧的协商结果。
    client_metadata.clear();
  }

  // 按外层消息特性编码实例地址，并保存本会话的完成记录。
  void encode(ceph::buffer::list& bl, uint64_t features) const;
  // 兼容旧版事务号集合和分开保存的编号区间。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<session_info_t> generate_test_instances();

  // 连接实例提供来源实体与地址，认证身份另存。
  entity_inst_t inst;
  // 以会话内事务号查找创建出的 inode 号，零值也表示该请求已完成。
  std::map<ceph_tid_t,inodeno_t> completed_requests;
  // 尚可分配给本客户端的 inode 号以区间压缩存放。
  interval_set<inodeno_t> prealloc_inos;   // preallocated, ready to use.
  // 重连时可据此重新检查客户端是否满足必需特性。
  client_metadata_t client_metadata;
  // 已完成的能力刷新按事务号去重，与普通请求分表维护。
  std::set<ceph_tid_t> completed_flushes;
  // 认证主体用于区分客户端凭据和运行时实体编号。
  EntityName auth_name;
};
WRITE_CLASS_ENCODER_FEATURES(session_info_t)

// dentries
// 目录分片内的有序键把同名目录项的不同快照版本排在一起。
struct dentry_key_t {
  // 默认空名称和零快照号可作为尚未设置的键。
  dentry_key_t() {}
  // 借用名称并接受调用方算出的哈希，查缓存时须与建索引时的算法一致。
  dentry_key_t(snapid_t s, std::string_view n, __u32 h=0) :
    snapid(s), name(n), hash(h) {}

  void print(std::ostream& out) const;

  // 名称非空或快照号非零即可通过此检查，哈希不参与有效性判断。
  bool is_valid() { return name.length() || snapid; }

  // encode into something that can be decoded as a string.
  // name_ (head) or name_%x (!head)
  // 以带长度的字符串保存目录对象键。
  void encode(ceph::buffer::list& bl) const;
  // 直接生成目录对象使用的名称和版本后缀。
  void encode(std::string& key) const;
  // 先从字节流取出完整键，再分别返回名称和快照上界。
  static void decode_helper(ceph::buffer::list::const_iterator& bl, std::string& nm,
			    snapid_t& sn);
  // 已有目录对象键时直接从最后一个下划线拆分。
  static void decode_helper(std::string_view key, std::string& nm, snapid_t& sn);

  // 存储键取目录项的最后可见快照，查找键可填请求的快照号。
  snapid_t snapid = 0;
  // 名称视图不持有字符存储，底层名称必须在用键期间保持有效。
  std::string_view name;
  // 缓存排序使用的名称哈希不会写入存储键。
  __u32 hash = 0;
};

// 排序规则使目录查找可以从目标快照开始寻找首个可能覆盖它的版本。
inline bool operator<(const dentry_key_t& k1, const dentry_key_t& k2)
{
  /*
   * order by hash, name, snap
   */
  // 先比较分片使用的哈希值部分，使同一范围的键相邻。
  int c = ceph_frag_value(k1.hash) - ceph_frag_value(k2.hash);
  // 哈希值已分出次序时无需访问名称。
  if (c)
    return c < 0;
  // 哈希相同仍需比较完整名称，避免碰撞导致误命中。
  c = k1.name.compare(k2.name);
  // 不同名称不能再由快照号改变先后关系。
  if (c)
    return c < 0;
  // 同名时按上界升序，查找方还要核对候选版本的可见下界。
  return k1.snapid < k2.snapid;
}

/*
 * string_snap_t is a simple (string, snapid_t) pair
 */
// 目录项等待队列用自有名称和快照号作键，可跨异步读取保存。
struct string_snap_t {
  // 空对象可供目录键解析逐项填入结果。
  string_snap_t() {}
  // 复制传入视图的内容，原请求释放后等待键仍然有效。
  string_snap_t(std::string_view n, snapid_t s) : name(n), snapid(s) {}

  void print(std::ostream& out) const;

  // 按名称再按数值快照号作三路比较。
  int compare(const string_snap_t& r) const {
    int ret = name.compare(r.name);
    // 名称不同就沿用字符串比较结果。
    if (ret)
      return ret;
    // 同名同快照的等待者归入同一个键。
    if (snapid == r.snapid)
      return 0;
    // 同名版本按数字排列，不能照搬十六进制文本键的字典序。
    return snapid > r.snapid ? 1 : -1;
  }

  // 将等待键的两个分量独立编码。
  void encode(ceph::buffer::list& bl) const;
  // 解码后名称归当前对象持有。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<string_snap_t> generate_test_instances();

  // 目录项名称的副本不依赖读入时的临时缓冲区。
  std::string name;
  // 快照号区分同名目录项上等待不同版本的请求。
  snapid_t snapid;
};
WRITE_CLASS_ENCODER(string_snap_t)

// 只有名称和快照都相同才是同一个等待键。
inline bool operator==(const string_snap_t& l, const string_snap_t& r) {
  return l.name == r.name && l.snapid == r.snapid;
}

// 名称优先的排序允许按快照区间集中取走同名等待者。
inline bool operator<(const string_snap_t& l, const string_snap_t& r) {
  int c = l.name.compare(r.name);
  return c < 0 || (c == 0 && l.snapid < r.snapid);
}

/*
 * mds_table_pending_t
 *
 * For mds's requesting any pending ops, child needs to encode the corresponding
 * pending mutation state in the table.
 */
// 表服务用该记录关联发起方的准备请求和服务端分配的待决事务。
struct mds_table_pending_t {
  // 持久化重发准备应答所需的三个标识。
  void encode(ceph::buffer::list& bl) const;
  // 恢复后可据此将同一个事务号发回原请求方。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<mds_table_pending_t> generate_test_instances();

  // 发起方生成的请求号用于匹配准备应答。
  uint64_t reqid = 0;
  // 发起请求的 MDS rank 决定应答发往何处。
  __s32 mds = 0;
  // 表服务以准备时的表版本为事务号，提交或回滚时据此移除记录。
  version_t tid = 0;
};
WRITE_CLASS_ENCODER(mds_table_pending_t)

// cap info for client reconnect
// 客户端重连时按 inode 报告能力、路径和文件锁，供 MDS 重建状态。
struct cap_reconnect_t {
  // 先构造空记录，便于按 inode 号插入映射后解码。
  cap_reconnect_t() {}
  // 从客户端保存的能力快照构造一条记录，并接管已编码的锁数据。
  cap_reconnect_t(uint64_t cap_id, inodeno_t pino, std::string_view p, int w, int i,
		  inodeno_t sr, snapid_t sf, ceph::buffer::list& lb) :
    // 复制路径，避免消息发送前原路径失效。
    path(p) {
    // 原能力编号让接收方能关联重连前的授权。
    capinfo.cap_id = cap_id;
    // 客户端仍希望取得的权限和上次获授的权限分开报告。
    capinfo.wanted = w;
    capinfo.issued = i;
    // 快照域和相对路径起点各自使用 inode 号。
    capinfo.snaprealm = sr;
    capinfo.pathbase = pino;
    // 真正的锁数据长度在编码时依据缓冲区重新计算。
    capinfo.flock_len = 0;
    // 客户端取最早待刷快照记录的键，供恢复时检查是否漏刷。
    snap_follows = sf;
    // 转移锁数据的所有权，后续由重连记录负责发送。
    flockbl = std::move(lb);
  }
  // 新格式给公共能力记录追加快照进度。
  void encode(ceph::buffer::list& bl) const;
  // 先读公共部分，再按版本判断是否存在快照进度。
  void decode(ceph::buffer::list::const_iterator& bl);
  // 兼容支持文件锁的旧消息，省去独立版本头和快照进度。
  void encode_old(ceph::buffer::list& bl) const;
  // 按能力头给出的字节数消费锁数据。
  void decode_old(ceph::buffer::list::const_iterator& bl);

  void dump(ceph::Formatter *f) const;
  static std::list<cap_reconnect_t> generate_test_instances();

  // 从能力头指定的起始 inode 到目标的相对路径。
  std::string path;
  // 定长头包含能力位和路径基点，编码时允许更新锁数据长度。
  mutable ceph_mds_cap_reconnect capinfo = {};
  // 零表示未提供可用于重建快照刷新的进度。
  snapid_t snap_follows = 0;
  // 文件锁的序列化内容需与客户端身份一起交给服务端恢复。
  ceph::buffer::list flockbl;
};
WRITE_CLASS_ENCODER(cap_reconnect_t)

// 客户端重连时报告快照域拓扑及已知更新序列。
struct snaprealm_reconnect_t {
  // 预留一条供消息解码填充的域记录。
  snaprealm_reconnect_t() {}
  // 将域的根 inode、序列号和父域组成同一条拓扑记录。
  snaprealm_reconnect_t(inodeno_t ino, snapid_t seq, inodeno_t parent) {
    // 域编号用于找到客户端所引用的快照域。
    realm.ino = ino;
    // 序列号反映客户端已经看到的域更新进度。
    realm.seq = seq;
    // 父域编号用于核对重连前后的层级关系。
    realm.parent = parent;
  }
  // 在新版消息中为单个域附加版本边界。
  void encode(ceph::buffer::list& bl) const;
  // 从带版本头的记录中取出域信息。
  void decode(ceph::buffer::list::const_iterator& bl);
  // 旧消息将域结构直接串接在能力集合后面。
  void encode_old(ceph::buffer::list& bl) const;
  // 读取一个旧域结构并将迭代器留给下一条。
  void decode_old(ceph::buffer::list::const_iterator& bl);

  void dump(ceph::Formatter *f) const;
  static std::list<snaprealm_reconnect_t> generate_test_instances();

  // 固定布局同时承载域标识、更新序列和父域标识。
  mutable ceph_mds_snaprealm_reconnect realm = {};
};
WRITE_CLASS_ENCODER(snaprealm_reconnect_t)

// compat for pre-FLOCK feature
// 未支持文件锁重连的协议以紧凑小端结构直接传输能力。
struct old_ceph_mds_cap_reconnect {
	// 原能力编号在新旧格式转换时保持不变。
	ceph_le64 cap_id;
	// 客户端仍需要的能力掩码。
	ceph_le32 wanted;
	// 已向客户端发出的能力掩码。
	ceph_le32 issued;
  // 保留历史文件大小字段的位置，转换到新记录时不采用其值。
  ceph_le64 old_size;
  // 两个旧时间字段仍占用线上空间，新格式转换不转交它们。
  struct ceph_timespec old_mtime, old_atime;
	// 该能力关联的快照域 inode 号。
	ceph_le64 snaprealm;
	// 解析相对路径时使用的起始 inode 号。
	ceph_le64 pathbase;        /* base ino for our path to this ino */
} __attribute__ ((packed));
WRITE_RAW_ENCODER(old_ceph_mds_cap_reconnect)

// 最早的重连记录只包含路径和旧能力头，无法携带文件锁正文。
struct old_cap_reconnect_t {
  // 降级到旧消息时只复制两代协议共有的字段。
  const old_cap_reconnect_t& operator=(const cap_reconnect_t& n) {
    // 保留路径和原能力身份，使旧端仍能定位授权。
    path = n.path;
    capinfo.cap_id = n.capinfo.cap_id;
    // 期望权限和已授权限分别复制，不能合并为单个掩码。
    capinfo.wanted = n.capinfo.wanted;
    capinfo.issued = n.capinfo.issued;
    // 复制快照域及路径基点，不从新记录合成旧大小和时间。
    capinfo.snaprealm = n.capinfo.snaprealm;
    capinfo.pathbase = n.capinfo.pathbase;
    return *this;
  }
  // 升级旧记录时让新增的锁数据和快照进度保持默认值。
  operator cap_reconnect_t() {
    cap_reconnect_t n;
    // 用旧路径和能力编号恢复原授权的定位信息。
    n.path = path;
    n.capinfo.cap_id = capinfo.cap_id;
    // 保留两组权限之间的差异，供接收端重新评估。
    n.capinfo.wanted = capinfo.wanted;
    n.capinfo.issued = capinfo.issued;
    // 只恢复域和基点，跳过已废弃的文件大小和时间。
    n.capinfo.snaprealm = capinfo.snaprealm;
    n.capinfo.pathbase = capinfo.pathbase;
    return n;
  }

  // 写出首版重连消息要求的路径和紧凑结构。
  void encode(ceph::buffer::list& bl) const;
  // 读取不含文件锁数据的首版记录。
  void decode(ceph::buffer::list::const_iterator& bl);

  // 旧消息也单独保存相对路径字符串。
  std::string path;
  // 路径之后的固定字段按旧协议原始布局传输。
  old_ceph_mds_cap_reconnect capinfo;
};
WRITE_CLASS_ENCODER(old_cap_reconnect_t)

// dir frag
// 目录编号和哈希分片共同标识缓存中的一个目录分片。
struct dirfrag_t {
  // 默认零号表示尚未指定所属目录。
  dirfrag_t() {}
  // 将目录 inode 与该目录分片树中的位置组合成地址。
  dirfrag_t(inodeno_t i, frag_t f) : ino(i), frag(f) { }

  void print(std::ostream& out) const;

  // 分片标识随目录编号一起编码。
  void encode(ceph::buffer::list& bl) const;
  // 恢复分片地址，不在解码时查找目录对象。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<dirfrag_t> generate_test_instances();

  // 所属目录的 inode 号在不同分片间共享。
  inodeno_t ino = 0;
  // 分片标识限定本片覆盖的名称哈希范围。
  frag_t frag;
};
WRITE_CLASS_ENCODER(dirfrag_t)

// 按所属目录聚集分片，再用分片自身的次序排序。
inline bool operator<(dirfrag_t l, dirfrag_t r) {
  if (l.ino < r.ino) return true;
  // 仅在目录相同时比较两个哈希范围。
  if (l.ino == r.ino && l.frag < r.frag) return true;
  return false;
}
// 不同目录即使使用相同分片值也对应不同对象。
inline bool operator==(dirfrag_t l, dirfrag_t r) {
  return l.ino == r.ino && l.frag == r.frag;
}

namespace std {
  // 目录分片散列索引同时使用目录和分片两个分量。
  template<> struct hash<dirfrag_t> {
    // 分别混合六十四位目录编号和三十二位分片值。
    size_t operator()(const dirfrag_t &df) const { 
      static rjhash<uint64_t> H;
      static rjhash<uint32_t> I;
      return H(df.ino) ^ I(df.frag);
    }
  };
} // namespace std

// ================================================================
// 读写占用前两个槽位，供 inode 与目录分片共用同一套下标。
#define META_POP_IRD     0
#define META_POP_IWR     1
// 读取目录、取回分片和存储分片是目录负载独有的三类操作。
#define META_POP_READDIR 2
#define META_POP_FETCH   3
#define META_POP_STORE   4
// 分类总数限定目录向量有效下标，末项本身不是操作类型。
#define META_NPOP        5

// 每个 inode 仅维护读写两类随时间衰减的访问热度。
class inode_load_vec_t {
public:
  // 时间点和时钟沿用衰减计数器的定义。
  using time = DecayCounter::time;
  using clock = DecayCounter::clock;
  // 只有前两个操作下标适用于 inode。
  static const size_t NUM = 2;

  // 两个槽位都从默认衰减率开始。
  inode_load_vec_t() : vec{DecayCounter(DecayRate()), DecayCounter(DecayRate())} {}
  // 指定衰减率时让读写使用相同的时间尺度。
  inode_load_vec_t(const DecayRate &rate) : vec{DecayCounter(rate), DecayCounter(rate)} {}

  // 返回对应计数器供均衡器登记访问，调用方须保证读写下标有效。
  DecayCounter &get(int t) {
    return vec[t];
  }
  // 清零时同步重设每个计数器的衰减起点。
  void zero() {
    // 读写各自重置，避免迁移后带入上一轮热度。
    for (auto &d : vec) {
      d.reset();
    }
  }
  // 固定按读写顺序写出两个计数器。
  void encode(ceph::buffer::list &bl) const;
  // 按本地槽位数恢复读写负载。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<inode_load_vec_t> generate_test_instances();

private:
  // 各槽独立衰减，读取一类负载不会合并另一类。
  std::array<DecayCounter, NUM> vec;
};
// 让通用编码入口使用 inode 负载的固定布局。
inline void encode(const inode_load_vec_t &c, ceph::buffer::list &bl) {
  c.encode(bl);
}
// 从外层消息当前位置恢复 inode 热度。
inline void decode(inode_load_vec_t & c, ceph::buffer::list::const_iterator &p) {
  c.decode(p);
}

// 目录分片热度把 inode 访问和目录自身的存取开销分开计量。
class dirfrag_load_vec_t {
public:
  // 负载采样与衰减计数器使用同一时钟体系。
  using time = DecayCounter::time;
  using clock = DecayCounter::clock;
  // 五个槽位分别对应读、写、列目录、取回和存储。
  static const size_t NUM = 5;

  // 默认构造为每个操作类别建立独立的衰减计数器。
  dirfrag_load_vec_t() :
      vec{DecayCounter(DecayRate()),
          DecayCounter(DecayRate()),
          DecayCounter(DecayRate()),
          DecayCounter(DecayRate()),
          DecayCounter(DecayRate())
         }
  {}
  // 指定统一衰减率，便于跨类别加权汇总。
  dirfrag_load_vec_t(const DecayRate &rate) : 
      vec{DecayCounter(rate), DecayCounter(rate), DecayCounter(rate), DecayCounter(rate), DecayCounter(rate)}
  {}

  // 按固定类别顺序保存各项热度。
  void encode(ceph::buffer::list &bl) const;
  // 将同一组槽位恢复到当前分片负载对象。
  void decode(ceph::buffer::list::const_iterator &p);
  void dump(ceph::Formatter *f) const;
  void dump(ceph::Formatter *f, const DecayRate& rate) const;
  void print(std::ostream& out) const;
  static std::list<dirfrag_load_vec_t> generate_test_instances();

  // 只读入口按操作编号取得计数器以查询热度。
  const DecayCounter &get(int t) const {
    return vec[t];
  }
  // 可写入口让均衡器直接登记对应类别的访问。
  DecayCounter &get(int t) {
    return vec[t];
  }
  // 对每类热度加相同增量，参数是差值而非比例。
  void adjust(double d) {
    // 各槽先按自身时间衰减再计入增量。
    for (auto &i : vec) {
      i.adjust(d);
    }
  }
  // 清除分片的全部历史热度。
  void zero() {
    // 逐类重设数值和上次衰减时间。
    for (auto &i : vec) {
      i.reset();
    }
  }
  // 用衰减后的分类计数估算元数据负载，结果是加权值而非请求总数。
  double meta_load() const {
    // 读和列目录权重为一，写和取回为二，存储为四。
    return 
      1*vec[META_POP_IRD].get() + 
      2*vec[META_POP_IWR].get() +
      1*vec[META_POP_READDIR].get() +
      2*vec[META_POP_FETCH].get() +
      4*vec[META_POP_STORE].get();
  }

  // 把另一分片的当前热度按类别累加到本向量。
  void add(dirfrag_load_vec_t& r) {
    // 每轮读取来源槽位的衰减值，只调整目标的同类槽位。
    for (size_t i=0; i<dirfrag_load_vec_t::NUM; i++)
      vec[i].adjust(r.vec[i].get());
  }
  // 从汇总负载扣除移出的分片贡献。
  void sub(dirfrag_load_vec_t& r) {
    // 逐类取来源的当前值作为负增量，保留其他分片的贡献。
    for (size_t i=0; i<dirfrag_load_vec_t::NUM; i++)
      vec[i].adjust(-r.vec[i].get());
  }
  // 按比例重新分摊热度，保持类别间的相对权重。
  void scale(double f) {
    // 直接缩放各槽已存数值，不额外登记访问。
    for (size_t i=0; i<dirfrag_load_vec_t::NUM; i++)
      vec[i].scale(f);
  }

private:
  // 数组次序同时决定操作下标和序列化次序。
  std::array<DecayCounter, NUM> vec;
};

// 将分片向量交给固定五槽的成员编码器。
inline void encode(const dirfrag_load_vec_t &c, ceph::buffer::list &bl) {
  c.encode(bl);
}
// 为外层负载样本读回一组分片计数。
inline void decode(dirfrag_load_vec_t& c, ceph::buffer::list::const_iterator &p) {
  c.decode(p);
}

// 均衡心跳携带一个 rank 的分类热度及同时采集的运行指标。
struct mds_load_t {
  // 采样时间类型与分片热度计数器一致。
  using clock = dirfrag_load_vec_t::clock;
  using time = dirfrag_load_vec_t::time;

  // 汇总本 rank 负责的权威子树热度。
  dirfrag_load_vec_t auth;
  // 汇总本地观察到的总体热度，可能包含非权威部分。
  dirfrag_load_vec_t all;

  // 默认样本对两组热度采用相同的默认衰减率。
  mds_load_t() : auth(DecayRate()), all(DecayRate()) {}
  // 自定义采样时两组热度共用调用方指定的衰减率。
  mds_load_t(const DecayRate &rate) : auth(rate), all(rate) {}

  void print(std::ostream& out) const;

  // 采样间隔内新增请求数除以经过的秒数。
  double req_rate = 0.0;
  // 路径遍历命中次数占同一采样间隔内遍历次数的比例。
  double cache_hit_rate = 0.0;
  // 采样时消息分发队列中等待处理的消息数。
  double queue_len = 0.0;

  // 采样间隔内消耗的处理器时间与实际经过时间之比。
  double cpu_load_avg = 0.0;

  // 模式零综合热度、请求和队列，模式一只看请求与队列，模式二使用处理器负载。
  double mds_load(int64_t bal_mode) const;  // defiend in MDBalancer.cc
  // 心跳传递原始样本，接收端可自行选择评分模式。
  void encode(ceph::buffer::list& bl) const;
  // 按发送端的两组热度和四个标量还原样本。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<mds_load_t> generate_test_instances();
};
// 通用编码入口供均衡消息嵌入一个 rank 的样本。
inline void encode(const mds_load_t &c, ceph::buffer::list &bl) {
  c.encode(bl);
}
// 从均衡消息中取回下一份完整样本。
inline void decode(mds_load_t &c, ceph::buffer::list::const_iterator &p) {
  c.decode(p);
}

// ================================================================
// 第一项给出主要权威方，第二项可在迁移期间记录另一候选方。
typedef std::pair<mds_rank_t, mds_rank_t> mds_authority_t;

// -- authority delegation --
// directory authority types
//  >= 0 is the auth mds
// 未显式委派的目录分片沿父级查找权威方。
#define CDIR_AUTH_PARENT   mds_rank_t(-1)   // default
// 未知值也用作没有第二权威方的标记。
#define CDIR_AUTH_UNKNOWN  mds_rank_t(-2)
// 默认目录继承父级权威且不指定第二方。
#define CDIR_AUTH_DEFAULT  mds_authority_t(CDIR_AUTH_PARENT, CDIR_AUTH_UNKNOWN)
// 两项均未知时没有可直接使用的权威地址。
#define CDIR_AUTH_UNDEF    mds_authority_t(CDIR_AUTH_UNKNOWN, CDIR_AUTH_UNKNOWN)
//#define CDIR_AUTH_ROOTINODE pair<int,int>( 0, -2)

// 跨 MDS 消息用这组字段定位缓存对象，具体锁类型由消息另行提供。
class MDSCacheObjectInfo {
public:
  // 同时保存两类地址字段，接收端根据对象种类选用。
  void encode(ceph::buffer::list& bl) const;
  // 只恢复定位信息，缓存缺失仍由调用方处理。
  void decode(ceph::buffer::list::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  void print(std::ostream& out) const;
  static std::list<MDSCacheObjectInfo> generate_test_instances();

  // 非零时按 inode 号和快照号查找，零时转用目录分片地址。
  inodeno_t ino = 0;
  // 目录项锁查找可按父目录编号和名称重算当前分片，避免沿用拆分前的位置。
  dirfrag_t dirfrag;
  // 分片地址下名称为空表示目录分片本身，非空则定位其中的目录项。
  std::string dname;
  // 查找 inode 和目录项时都要选择指定快照可见的版本。
  snapid_t snapid;
};

// 地址判等与实际查找条件有区别，目录项分支不比较快照号。
inline bool operator==(const MDSCacheObjectInfo& l, const MDSCacheObjectInfo& r) {
  // 任一方给出 inode 号时，必须同时匹配编号和快照。
  if (l.ino || r.ino)
    return l.ino == r.ino && l.snapid == r.snapid;
  else
    // 两边都走分片地址时只核对分片及名称。
    return l.dirfrag == r.dirfrag && l.dname == r.dname;
}
WRITE_CLASS_ENCODER(MDSCacheObjectInfo)

struct EstimatedReplayTime {
  double percent_complete;
  std::chrono::seconds estimated_time;
  std::chrono::seconds elapsed_time;

  void print(std::ostream& out);
};

// 一批快照文件差异的额外应答，外层请求失败时不附带这段结果。
struct BlockDiff {
  // 外层请求成功后，客户端按此值判断是否续扫，一表示继续，零表示结束。
  int rval;
  // 下轮从此对象下标继续扫描，单位是对象而非文件字节。
  uint64_t scan_idx;
  // 差异按文件字节偏移和长度合并成区间。
  interval_set<uint64_t> blocks;

  // 将扫描进度和差异区间同时附到成功应答。
  void encode(ceph::buffer::list& bl) const;
  // 客户端读出区间后用返回的下标更新续扫状态。
  void decode(ceph::buffer::list::const_iterator& p);
  void dump(ceph::Formatter *f) const;
  static std::list<BlockDiff> generate_test_instances();
  void print(std::ostream& out) const;
};
WRITE_CLASS_ENCODER(BlockDiff);

/**
 *
 * @brief Represents aggregated metric per subvolume
 * This aggregation is a result of aggregating multiple
 * AggregatedIOMetric instances from various clients
 * (AggregatedIOMetric is created on the client by aggregating multiple SimpleIOMetric instances)
 */
// MDS 按子卷路径汇总多个客户端的采样，供跨节点传输。
struct SubvolumeMetric {
    // 由子卷编号解析出的路径作为聚合键。
    std::string subvolume_path;
    // 参与读延迟加权的读操作总数。
    uint64_t read_ops = 0;
    // 写操作独立计数，避免读写比例改变写延迟均值。
    uint64_t write_ops = 0;
    // 本批客户端读出的累计字节数。
    uint64_t read_size = 0;
    // 本批客户端写入的累计字节数。
    uint64_t write_size = 0;
    // 按读次数加权的平均微秒数，没有读操作时为零。
    uint64_t avg_read_latency = 0;
    // 按写次数加权的平均微秒数，没有写操作时为零。
    uint64_t avg_write_latency = 0;
    // 取本组最新的接收时间，单位为单调时钟毫秒。
    uint64_t time_stamp = 0;
    // 子卷配额上限以字节计，旧记录无法提供时也为零。
    uint64_t quota_bytes = 0;
    // 子卷已用字节数取自用量信息，不能由本批写入量推算。
    uint64_t used_bytes = 0;

    // 第二版在首版指标之后追加配额和用量，最低兼容版本仍为一。
    DENC(SubvolumeMetric, v, p) {
      DENC_START(2, 1, p);
      // 路径和操作数先于流量、平均延迟及时间戳传输。
      denc(v.subvolume_path, p);
      denc(v.read_ops, p);
      denc(v.write_ops, p);
      denc(v.read_size, p);
      denc(v.write_size, p);
      denc(v.avg_read_latency, p);
      denc(v.avg_write_latency, p);
      denc(v.time_stamp, p);
      // 只有第二版及以后才包含两项空间统计。
      if (struct_v >= 2) {
        denc(v.quota_bytes, p);
        denc(v.used_bytes, p);
      } else {
        // 读取首版记录时显式清零，避免复用对象残留上次的空间统计。
        auto &mutable_v = const_cast<SubvolumeMetric&>(v);
        mutable_v.quota_bytes = 0;
        mutable_v.used_bytes = 0;
      }
      DENC_FINISH(p);
    }

    void dump(Formatter *f) const;
    friend std::ostream& operator<<(std::ostream& os, const SubvolumeMetric &m);
};
#endif
