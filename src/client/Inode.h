// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_INODE_H
#define CEPH_CLIENT_INODE_H

#include <numeric>

#include "include/compat.h"
#include "include/ceph_assert.h"
#include "include/types.h"
#include "include/xlist.h"

#include "mds/flock.h"
#include "mds/mdstypes.h" // hrm
#include "include/cephfs/types.h"

#include "messages/MClientReply.h"

#include "osdc/ObjectCacher.h"

#include "InodeRef.h"
#include "MetaSession.h"
#include "UserPerm.h"
#include "Delegation.h"

#include "FSCrypt.h"

#ifndef S_ENCRYPTED
#define S_ENCRYPTED (1 << 14)
#endif

class Client;
class Dentry;
class Dir;
struct SnapRealm;
struct Inode;
class MetaRequest;
class filepath;
class Fh;
class FSCrypt;

// 一个 MDS 会话对某个 inode 的授权记录，同时挂入会话的淘汰链。
class Cap {
public:
  // 能力必须绑定具体 inode 和会话才能判断有效性。
  Cap() = delete;
  // 以当前会话代数初始化，后续会话换代可识别旧授权。
  Cap(Inode &i, MetaSession *s) : inode(i),
                                  session(s),
                                  gen(s->cap_gen),
                                  cap_item(this)
  {
    // 新能力登记在会话链尾，供按最近使用顺序回收。
    s->caps.push_back(&cap_item);
  }
  // 销毁前解除会话对内嵌链节点的引用。
  ~Cap() {
    // 从 inode 的映射移除能力时同步摘链。
    cap_item.remove_myself();
  }

  // 命中此授权后刷新它在会话回收链中的位置。
  void touch(void) {
    // move to back of LRU
    // 复用原链节点移到末尾，不增加授权份数。
    session->caps.push_back(&cap_item);
  }

  void dump(Formatter *f) const;

  // 指向持有本记录的 inode，供会话反查。
  Inode &inode;
  // 授予能力的会话，提供有效期、代数及回收链。
  MetaSession *session;
  // MDS 分配的能力标识，用于匹配授权与释放消息。
  uint64_t cap_id = 0;
  // 当前授予的位集合，申请新引用时检查这些位。
  unsigned issued = 0;
  // 客户端仍在实现的能力，包含已撤销但尚未交还的位。
  unsigned implemented = 0;
  // 此 MDS 已知的需求，可能落后于本地打开和使用状态。
  unsigned wanted = 0;   // as known to mds.
  // 跟踪此能力的消息序号。
  uint64_t seq = 0;
  // 单独保存颁发序号，释放时一并报告给 MDS。
  uint64_t issue_seq = 0;
  // 跨 MDS 迁移时区分新旧授权。
  __u32 mseq = 0;  // migration seq
  // 与会话当前代数比较，落后时不能再命中。
  __u32 gen;
  // 最近关联此能力的用户凭据，续取能力时可选用。
  UserPerm latest_perms;

private:
  /* Note that this Cap will not move (see Inode::caps):
   *
   * Section 23.1.2#8
   * The insert members shall not affect the validity of iterators and
   * references to the container, and the erase members shall invalidate only
   * iterators and references to the erased elements.
   */
  // 内嵌会话链节点依赖映射中 Cap 地址稳定。
  xlist<Cap *>::item cap_item;
};

// 快照边界上的待刷元数据，由旧上下文序号索引，写入结束后再补齐文件状态。
struct CapSnap {
  //snapid_t follows;  // map key
  // 保持目标存活，直到对应记录被移除。
  InodeRef in;
  // 保存域更新前的上下文，避免后续失效改变本次边界。
  SnapContext context;
  // 分别记录当时已授予的位和需要上报的脏位。
  int issued = 0, dirty = 0;

  // 写操作收尾时采集的文件长度，单位为字节。
  uint64_t size = 0;
  // 创建时间在排队时保存，其余时间在完成快照记录时采集。
  utime_t ctime, btime, mtime, atime;
  // 保留显式调整时间的序号，随时间字段一同上报。
  version_t time_warp_seq = 0;
  // 记录该边界上的属性变更计数。
  uint64_t change_attr = 0;
  // 保存文件类型和权限位，隔离后续改权。
  uint32_t   mode = 0;
  // 保存快照排队时的属主。
  uid_t      uid = 0;
  // 保存快照排队时的属组。
  gid_t      gid = 0;
  // 按名称保留排队时的扩展属性值。
  std::map<std::string,bufferptr> xattrs;
  // 标识所保存扩展属性的版本。
  version_t xattr_version = 0;
  // 写操作收尾时复制的加密上下文信息。
  std::vector<uint8_t> fscrypt_auth;
  // 同时保存加密文件的长度等附加信息。
  std::vector<uint8_t> fscrypt_file;

  // 文件写能力有脏位时保留内联内容。
  bufferlist inline_data;
  // 与内联内容同时记录的版本。
  version_t inline_version = 0;

  // 前者等待在途写结束，后者等待缓冲数据提交，两者都清除才能发送。
  bool writing = false, dirty_data = false;
  // 零表示尚未分配刷写事务号，收到确认时须与该值匹配。
  uint64_t flush_tid = 0;

  // 创建记录时就取得强引用，允许后续跨回调补齐状态。
  explicit CapSnap(Inode *i)
    : in(i)
  {}

  void dump(Formatter *f) const;
};

// inode flags
// 目录内容已完整缓存，按缺名推断不存在还需核对共享能力和快照视图。
#define I_COMPLETE		(1 << 0)
// 缓存顺序仍有效，顺序遍历还要求内容完整。
#define I_DIR_ORDERED		(1 << 1)
// 对应的虚拟快照目录尚在，销毁它时清除此位。
#define I_SNAPDIR_OPEN		(1 << 2)
// 重连后需要重新推动在途的能力刷写。
#define I_KICK_FLUSH		(1 << 3)
// 曾丢失能力，下一次申请时需核对是否要重新请求。
#define I_CAP_DROPPED		(1 << 4)
// 文件锁状态丢失，仍有锁的句柄取能力时会报错。
#define I_ERROR_FILELOCK	(1 << 5)

// 按 inode 号和快照号区分客户端缓存项，汇集元数据、授权及对象缓存。
struct Inode : RefCountedObject {
  // 用单调时钟记录延迟归还能力的截止时刻。
  ceph::coarse_mono_time hold_caps_until;
  // 所属客户端负责同步、请求发送和最终缓存清理。
  Client *client;

  // -- the actual inode --
  // 文件系统中的真实编号，必须先于对象集合初始化。
  inodeno_t ino; // ORDER DEPENDENCY: oset
  // 区分当前版本、虚拟快照目录与具体快照。
  snapid_t  snapid;
  // 启用编号映射时对外提供的替代编号，初始尚未分配。
  ino_t faked_ino = 0;

  // 特殊文件对应的设备号。
  uint32_t   rdev = 0;    // if special file

  // affected by any inode change...
  // 最近一次 inode 属性变化的时间。
  utime_t    ctime;   // inode change time
  // 文件创建时间，独立于后续修改。
  utime_t    btime;   // birth time

  // perm (namespace permissions)
  // 高位区分文件类型，权限位供本地访问检查。
  uint32_t   mode = 0;
  // 属主身份决定是否选用所有者权限位。
  uid_t      uid = 0;
  // 属组与主组或附加组匹配时选用组权限位。
  gid_t      gid = 0;
  // 独立携带加密等标志，避免与文件类型位冲突。
  uint32_t   i_flags = 0;

  // nlink
  // 文件系统中的链接数，与本地缓存的父项数可不同。
  int32_t    nlink = 0;

  // file (data access)
  // 目录名称到分片的哈希策略。
  ceph_dir_layout dir_layout{};
  // 文件条带单元、条带数、对象大小及存储池，交给 Striper 映射字节范围。
  file_layout_t layout;
  // 普通文件按字节记录，启用加密时对外长度还需查 effective_size。
  uint64_t   size = 0;        // on directory, # dentries
  // 截断代数随对象请求传递，用于区分截断前后的写。
  uint32_t   truncate_seq = 1;
  // 截断边界以字节计，初始为无符号全一值。
  uint64_t   truncate_size = -1;
  // 文件数据最近的修改时间。
  utime_t    mtime;   // file data modify time.
  // 文件数据最近的访问时间。
  utime_t    atime;   // file data access time.
  // 显式设置时间可能令时间倒退，按此序号区分先后。
  uint32_t   time_warp_seq = 0;  // count of (potential) mtime/atime timewarps (i.e., utimes())
  // 属性变化计数，供调用者比较两次观察的版本。
  uint64_t   change_attr = 0;

  // MDS 当前允许写到的字节上限，超过时需申请扩大。
  uint64_t max_size = 0;  // max size we can write to

  // dirfrag, recursive accountin
  // 本层目录的文件和子目录等统计。
  frag_info_t dirstat;
  // 包括后代在内的递归统计，配额检查可据此估算用量。
  nest_info_t rstat;

  // special stuff
  // 来自权威端的 inode 版本，合并回复时判断新旧。
  version_t version = 0;           // auth only
  // 扩展属性独立更新，按此版本判断缓存是否需要替换。
  version_t xattr_version = 0;
  // 快照自身的创建时间，与文件创建时间分开。
  utime_t   snap_btime;        // snapshot creation (birth) time
  // 按键保存快照附带的元数据。
  std::map<std::string, std::string> snap_metadata;

  // inline data
  // 零表示内联状态尚待查询，CEPH_INLINE_NONE 表示无内联数据。
  version_t  inline_version = 0;
  // 随 inode 保存的内容，转为对象写入时用作数据源。
  bufferlist inline_data;

  // 非空表示存在文件系统加密认证信息。
  std::vector<uint8_t> fscrypt_auth;
  // 加密文件的附加字节，开头可编码明文长度。
  std::vector<uint8_t> fscrypt_file;

  // 与 MDS 回复采用同一种可选元数据表示，容纳字符映射和隔离标记。
  decltype(InodeStat::optmetadata) optmetadata;
  // 按种类访问可选元数据，避免混用不同载荷。
  using optkind_t = decltype(InodeStat::optmetadata)::optkind_t;
// Linux 下保留加密上下文和密钥验证器，供后续文件操作复用。
#if defined(__linux__)
  FSCryptContextRef fscrypt_ctx;
  FSCryptKeyValidatorRef fscrypt_key_validator;
#endif
  // 按客户端加密设置选择可见字节长度。
  uint64_t effective_size() const;
  // 将逻辑长度写入加密文件附加信息的前八字节。
  void set_effective_size(uint64_t size);

  // this method returns true if inode is de facto ecrypted.
  // semantics of "enabled" is a bit confusing since it may mean
  // "enabled but not encrypted de facto".

  // 缓存 MDS 返回的隔离相关错误，零表示未记录此错误。
  int qtine_errno = 0;

  // 以认证信息是否存在判断此 inode 是否启用了文件系统加密。
  bool is_fscrypt_enabled() {
    // 这里只检查字节数组，不能据此推断密钥已可用。
    return !!fscrypt_auth.size();
  }
// Linux 接口从认证信息初始化上下文，子项继承时另生成随机数再编码。
#if defined(__linux__)

  FSCryptContextRef init_fscrypt_ctx(FSCrypt *fscrypt);

  void gen_inherited_fscrypt_auth(std::vector<uint8_t> *ctx);
#endif
  // 按文件系统保留编号识别根，子目录挂载点可能另有编号。
  bool is_root()    const { return ino == CEPH_INO_ROOT; }
  // 类型位为符号链接时才按链接内容解释。
  bool is_symlink() const { return (mode & S_IFMT) == S_IFLNK; }
  // 类型位决定是否可按目录处理，与目录缓存是否打开无关。
  bool is_dir()     const { return (mode & S_IFMT) == S_IFDIR; }
  // 仅普通文件匹配，特殊设备不在其中。
  bool is_file()    const { return (mode & S_IFMT) == S_IFREG; }

  // use i_flags as 1 << 14 will overlap with other mode bits.
  // 从独立标志字读取加密位。
  bool is_encrypted() const { return (i_flags & S_ENCRYPTED) == S_ENCRYPTED; }

  // 检查是否设置了区别于默认空值的文件布局。
  bool has_dir_layout() const {
    // 比较文件布局本身，不依据目录的哈希算法判断。
    return layout != file_layout_t();
  }

  // 将名称字节映射为查找目录分片所需的哈希值。
  __u32 hash_dentry_name(std::string_view dn) {
    // 先采用目录布局指定的算法。
    int which = dir_layout.dl_dir_hash;
    // 未指定时沿用 Linux 名称哈希。
    if (!which)
      which = CEPH_STR_HASH_LINUX;
    // 在分派计算前拒绝未知算法编号。
    ceph_assert(ceph_str_hash_valid(which));
    // 显式传入字节数，无需名称以空字符结尾。
    return ceph_str_hash(which, dn.data(), dn.length());
  }

  // 客户端本地维护的目录、能力和文件锁状态位。
  unsigned flags = 0;

  // 当前 inode 上设置的配额限制。
  quota_info_t quota;

  // 顺序复用读目录缓存需要两个条件同时成立。
  bool is_complete_and_ordered() {
    // 将内容完整和顺序有效合并为必需掩码。
    static const unsigned wants = I_COMPLETE | I_DIR_ORDERED;
    // 单独命中其中一位仍需重新获取遍历结果。
    return (flags & wants) == wants;
  }

  // about the dir (if this is one!)
  // 按需建立的目录缓存，空指针也可能对应目录类型。
  Dir       *dir = 0;     // if i'm a dir.
  // 根据名称哈希定位当前叶分片。
  fragtree_t dirfragtree;
  // 记录完整性失效次数，遍历结束时与起始值比对。
  uint64_t dir_release_count = 1;
  // 单独跟踪顺序变化，允许内容仍完整但遍历次序失效。
  uint64_t dir_ordered_count = 1;
  // 保存目录哈希状态标记，具体算法从 dir_layout 读取。
  bool dir_hashed = false;
  // 指示目录是否有副本分布信息。
  bool dir_replicated = false;

  // per-mds caps
  // 以 MDS 排名索引各会话的能力记录。
  std::map<mds_rank_t, Cap> caps;            // mds -> Cap
  // 指向映射中的权威能力，缺失时没有可登记脏位的权威会话。
  Cap *auth_cap = 0;
  // 记录本地改脏属性时的用户编号，负值表示未记录。
  int64_t cap_dirtier_uid = -1;
  // 与改脏用户对应的组编号。
  int64_t cap_dirtier_gid = -1;
  // 尚待交给权威 MDS 的元数据脏位。
  unsigned dirty_caps = 0;
  // 已转入刷写、仍等确认的位，可与新脏位重叠。
  unsigned flushing_caps = 0;
  // 按事务号跟踪刷写掩码，零掩码专用于快照记录。
  std::map<ceph_tid_t, int> flushing_cap_tids;
  // 新获得共享能力时推进，旧代目录项需重新验证。
  int shared_gen = 0;
  // 重新获得文件缓存能力时推进的代数。
  int cache_gen = 0;
  // 快照视图可直接使用的授权位。
  int snap_caps = 0;
  // 单独统计快照文件的打开引用，关闭时配对扣减。
  int snap_cap_refs = 0;
  // 三个节点分别挂入延迟释放、待刷和等待确认的链表。
  xlist<Inode*>::item delay_cap_item, dirty_cap_item, flushing_cap_item;

  // 持有能力期间关联的快照域，为对象写提供上下文。
  SnapRealm *snaprealm = 0;
  // 供域更新时反查需要保存旧状态的 inode。
  xlist<Inode*>::item snaprealm_item;
  // 虚拟快照目录持有真实目录，用于构造请求路径并在销毁时清标志。
  InodeRef snapdir_parent;  // only if we are a snapdir inode
  // 按变更前的上下文序号保存尚未确认的快照元数据。
  std::map<snapid_t,CapSnap> cap_snaps;   // pending flush to mds

  //int open_by_mode[CEPH_FILE_MODE_NUM];
  // 按 Ceph 打开模式计数，零值项仍可能留在映射中。
  std::map<int,int> open_by_mode;
  // 每个键只代表一个能力位，值是当前使用次数。
  std::map<int,int> cap_refs;

  // 同一 inode 的缓存对象集合，刷写回调可通过它定位所属 inode。
  ObjectCacher::ObjectSet oset; // ORDER DEPENDENCY: ino

  // 上次向 MDS 报告的字节长度，用于判断是否需要再上报。
  uint64_t reported_size = 0;
  // 本地希望获准写到的字节位置。
  uint64_t wanted_max_size = 0;
  // 已向 MDS 申请的上限，和本地期望比较可避免重复申请。
  uint64_t requested_max_size = 0;

  // 低层接口独立维护的查找引用，目录首次被固定时还会固定父项。
  uint64_t  ll_ref = 0;   // separate ref count for ll client
  // 所有已缓存的父目录项，链首用于构造路径。
  xlist<Dentry *> dentries; // if i'm linked to a dentry.
  // 符号链接保存的目标路径。
  std::string    symlink;  // symlink content, if it's a symlink
  // 按名称缓存二进制扩展属性。
  std::map<std::string,bufferptr> xattrs;
  // 目录分片到权威 MDS 的路由提示。
  std::map<frag_t,int> fragmap;  // known frag -> mds mappings
  // 各分片可供选择的非权威副本列表。
  std::map<frag_t, std::vector<mds_rank_t>> frag_repmap; // non-auth mds mappings

  // 能力状态变化时要继续执行的回调。
  std::vector<Context*> waitfor_caps;
  // 本轮唤醒中再次等待的回调，交换到下一轮处理。
  std::vector<Context*> waitfor_caps_pending;
  // 等待缓冲写完成的回调，最后一个相关引用归还时唤醒。
  std::vector<Context*> waitfor_commit;
  // 等待冲突委托归还的线程各自登记条件变量。
  std::list<ceph::condition_variable*> waitfor_deleg;

  // 取首选父项，调用者应先排除无链接的根或已脱链对象。
  Dentry *get_first_parent() {
    // 没有反向链接时不能解引用链首。
    ceph_assert(!dentries.empty());
    return *dentries.begin();
  }

  // 只读路径沿用同一首选父项。
  const Dentry *get_first_parent() const {
    // 即使只读也要求至少存在一个缓存链接。
    ceph_assert(!dentries.empty());
    return *dentries.begin();
  }

  // 沿可用父链尽量拼出长路径。
  void make_long_path(filepath& p);
  // 优先以直接父编号和本项名称表示路径。
  void make_short_path(filepath& p);
  // 向字符串追加挂载点下的路径，返回能否追溯到挂载根。
  bool make_path_string(std::string& s);
  // 为 MDS 请求找到非快照基点并追加快照内分量。
  void make_nosnap_relative_path(filepath& p);

  // The ref count. 1 for each dentry, fh, inode_map,
  // cwd that links to me.
  // 显式固定对象，供目录缓存和脏能力等跨调用持有。
  void iget() { get(); }
  // 按指定次数释放底层引用，调用者必须已有足够份额。
  void iput(int n=1) { ceph_assert(n >= 0); while (n--) put(); }

  // 仅增加低层查找计数，配套的对象固定由 Client 管理。
  void ll_get() {
    ll_ref++;
  }
  // 允许一次归还多个低层引用。
  void ll_put(uint64_t n=1) {
    // 扣减前检查剩余份额，避免无符号下溢。
    ceph_assert(ll_ref >= n);
    ll_ref -= n;
  }

  // file locks
  // 汇总此 inode 的记录锁，供会话恢复等路径使用。
  std::unique_ptr<ceph_lock_state_t> fcntl_locks;
  // 单独汇总整文件锁。
  std::unique_ptr<ceph_lock_state_t> flock_locks;

  // 任一已分配锁表非空就仍有锁需要维护。
  bool has_any_filelocks() {
    return
      (fcntl_locks && !fcntl_locks->empty()) ||
      (flock_locks && !flock_locks->empty());
  }

  // 每个委托绑定一个句柄并长期持有所需能力。
  std::list<Delegation> delegations;

  // 已收到非安全回复、仍需等待安全确认的元数据操作。
  xlist<MetaRequest*> unsafe_ops;

  // 非拥有的存活句柄集合，供回写失败时逐个登记错误。
  std::set<Fh*> fhs;

  // 目录固定到的 MDS 排名，初始没有指定。
  mds_rank_t dir_pin = MDS_RANK_NONE;

  // 创建时必须提供客户端、版本标识和布局来源。
  Inode() = delete;
  // 按版本标识初始化身份，并为不同队列各建一个独立节点。
  Inode(Client *c, vinodeno_t vino, file_layout_t *newlayout)
    : client(c), ino(vino.ino), snapid(vino.snapid), delay_cap_item(this),
      dirty_cap_item(this), flushing_cap_item(this), snaprealm_item(this),
      // 用传入布局的池号和已初始化的真实编号建立对象集合。
      oset((void *)this, newlayout->pool_id, this->ino) {}
  // 销毁前要求缓存对象和委托都已清空。
  ~Inode();

  // 组合真实编号与快照编号，避免不同版本共用一个缓存键。
  vinodeno_t vino() const { return vinodeno_t(ino, snapid); }

  // 此比较器要求两个编号同时严格变小。
  struct Compare {
    // 只比较对象标识，不按指针地址排序。
    bool operator() (Inode* const & left, Inode* const & right) {
      // 左侧 inode 号较小时仍需比较快照号，不能按字典序理解。
      if (left->ino.val < right->ino.val) {
	return (left->snapid.val < right->snapid.val);
      }
      return false;
    }
  };

  // 仅检查传统权限位，特权用户和访问控制列表由上层处理。
  bool check_mode(const UserPerm& perms, unsigned want);

  // CAPS --------
  // 登记一次打开并等待冲突委托归还。
  void get_open_ref(int mode);
  // 返回该模式是否已无打开者，供关闭路径决定是否发起刷写。
  bool put_open_ref(int mode);

  // 将组合能力拆成单个位分别持有。
  void get_cap_ref(int cap);
  // 归还后返回已达到最后使用边界的位集合。
  int put_cap_ref(int cap);
  // 判断指定能力是否已无普通使用者，缓冲位需考虑写委托。
  bool is_last_cap_ref(int c);
  // 检查是否存在授权记录或快照能力，不检查会话时效。
  bool is_any_caps();
  // 按会话代数及截止时间验证一条授权。
  bool cap_is_valid(const Cap &cap) const;
  // 返回可用授权并可另行输出各有效会话仍实现的能力。
  int caps_issued(int *implemented = 0) const;
  // 已知租约来源时刷新相应 MDS 能力的回收顺序。
  void try_touch_cap(mds_rank_t mds);
  // 检查所需位是否齐全，允许使用撤销中能力时不得据此新增引用。
  bool caps_issued_mask(unsigned mask, bool allow_impl=false);
  // 汇总仍有本地引用的能力位。
  int caps_used();
  // 从当前打开模式推导文件所需授权。
  int caps_file_wanted();
  // 合并打开需求、实际引用和缓冲写的独占要求。
  int caps_wanted();
  // 汇总各 MDS 已知的需求，用于与当前本地需求比较。
  int caps_mds_wanted();
  // 包括待发送和已发送待确认的两部分脏位。
  int caps_dirty();
  // 为续取能力挑选历史凭据，可能没有候选。
  const UserPerm *get_best_perms();

  // 判断当前授权是否足以信任本地文件长度。
  bool have_valid_size();
  // 复用或建立目录缓存，首次建立时固定相关对象。
  Dir *open_dir();

  // 登记存活句柄，使其能收到之后的回写错误。
  void add_fh(Fh *f) {fhs.insert(f);}
  // 析构句柄时撤销登记。
  void rm_fh(Fh *f) {fhs.erase(f);}
  // 将同一错误分别记到所有当前句柄。
  void set_async_err(int r);
  void dump(Formatter *f) const;
  void print(std::ostream&) const;

  // 检查是否存在名称字符映射元数据。
  bool has_charmap() const {
    // 只查询种类，缺少时不创建默认值。
    return optmetadata.has_opt(optkind_t::CHARMAP);
  }
  // 由已存在的字符映射选项取得具体配置。
  auto& get_charmap() const {
    // 先按类型定位选项，再读取对应载荷。
    auto& opt = optmetadata.get_opt(optkind_t::CHARMAP);
    return opt.template get_meta< charmap_md_t >();
  }
  // 在本地可选元数据中设置隔离标记。
  void set_quarantine() {
    // 已有标记时复用，避免重复创建。
    optmetadata.get_or_create_opt(optkind_t::QUARANTINE);
  }
  // 移除本项的隔离标记，祖先仍可能处于隔离状态。
  void del_quarantine() {
    // 这里只删除选项，不重置单独保存的错误码。
    optmetadata.del_opt(optkind_t::QUARANTINE);
  }
  // 沿可见父链检查隔离错误和隔离标记。
  bool is_under_quarantine() const;
  // 召回并等待全部委托，包括读委托。
  void break_all_delegs() { break_deleg(false); };

  // 仅发起召回，参数为真时保留读委托。
  void recall_deleg(bool skip_read);
  // 判断是否仍有已召回而未归还的委托。
  bool has_recalled_deleg();
  // 只统计尚未召回的写委托。
  bool is_write_delegated();
  // 在现有能力满足要求时为句柄建立或更新委托及回调。
  int set_deleg(Fh *fh, unsigned type, ceph_deleg_cb_t cb, void *priv);
  // 归还指定句柄的委托并通知等待者。
  void unset_deleg(Fh *fh);

  // 合并元数据脏位，首次变脏时固定 inode。
  void mark_caps_dirty(int caps);
  // 清除待刷状态，已在途的刷写仍由事务号跟踪。
  void mark_caps_clean();
private:
  // how many opens for write on this Inode?
  // 读委托需要排除只写和读写两类打开者。
  long open_count_for_write()
  {
    // 分别取两种模式的计数，未出现的模式按零计。
    return (long)(open_by_mode[CEPH_FILE_MODE_RDWR] +
		  open_by_mode[CEPH_FILE_MODE_WR]);
  };

  // how many opens of any sort on this inode?
  // 写委托使用全部打开次数判断是否还有其他打开者。
  long open_count()
  {
    // 累加各模式的引用数，映射项数不能代表打开次数。
    return (long) std::accumulate(open_by_mode.begin(), open_by_mode.end(), 0,
				  [] (int value, const std::map<int, int>::value_type& p)
                   { return value + p.second; });
  };

  // 发起召回后循环等待冲突消失。
  void break_deleg(bool skip_read);
  // 判断当前委托集合是否已允许等待操作继续。
  bool delegations_broken(bool skip_read);

};

#endif
