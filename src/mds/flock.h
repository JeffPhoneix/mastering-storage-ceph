// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_MDS_FLOCK_H
#define CEPH_MDS_FLOCK_H

#include "include/ceph_fs.h" // for ceph_filelock
#include "include/client_t.h"

#include <cstdint>
#include <iosfwd>
#include <list>
#include <map>

std::ostream& operator<<(std::ostream& out, const ceph_filelock& l);

// 判断两段锁能否按同一持有者合并或替换，不比较范围和读写模式。
inline bool ceph_filelock_owner_equal(const ceph_filelock& l, const ceph_filelock& r)
{
  // 不同客户端即使复用相同的 owner 数值也各自持锁。
  if (l.client != r.client || l.owner != r.owner)
    return false;
  // The file lock is from old client if the most significant bit of
  // 'owner' is not set. Old clients use both 'owner' and 'pid' to
  // identify the owner of lock.
  // 高位置位表示客户端已用 owner 完整标识持有者。
  if (l.owner & (1ULL << 63))
    return true;
  // 旧格式还要区分同一客户端上不同进程的锁。
  return l.pid == r.pid;
}

// 让同一持有者的所有等待项在全局索引中连续排列。
inline int ceph_filelock_owner_compare(const ceph_filelock& l, const ceph_filelock& r)
{
  // 先按客户端划分 owner 的命名空间。
  if (l.client != r.client)
    return l.client > r.client ? 1 : -1;
  // 同一客户端内再按持有者标识排序。
  if (l.owner != r.owner)
    return l.owner > r.owner ? 1 : -1;
  // 新格式忽略进程号，使排序等价关系与身份判断一致。
  if (l.owner & (1ULL << 63))
    return 0;
  // 旧格式以进程号作为身份的最后一个排序字段。
  if (l.pid != r.pid)
    return l.pid > r.pid ? 1 : -1;
  return 0;
}

// 完整锁键在身份之后还区分范围和模式，供全局等待表精确查找。
inline int ceph_filelock_compare(const ceph_filelock& l, const ceph_filelock& r)
{
  int ret = ceph_filelock_owner_compare(l, r);
  // 持有者不同就无需比较字节范围。
  if (ret)
    return ret;
  // 同一持有者的等待项按起始字节排序。
  if (l.start != r.start)
    return l.start > r.start ? 1 : -1;
  // 同起点时按原始长度排序，零长度仍保留其特殊编码。
  if (l.length != r.length)
    return l.length > r.length ? 1 : -1;
  // 同一范围的共享和独占请求在全局表中占用不同的键。
  if (l.type != r.type)
    return l.type > r.type ? 1 : -1;
  return 0;
}

// 有序容器用完整锁键分组，文件身份由表值另行区分。
inline bool operator<(const ceph_filelock& l, const ceph_filelock& r)
{
  return ceph_filelock_compare(l, r) < 0;
}

// 全键相等要求持有者、范围和锁模式都相同。
inline bool operator==(const ceph_filelock& l, const ceph_filelock& r) {
  return ceph_filelock_compare(l, r) == 0;
}

// 清理全局等待项时据此识别同键区间的末尾。
inline bool operator!=(const ceph_filelock& l, const ceph_filelock& r) {
  return ceph_filelock_compare(l, r) != 0;
}

// 每个实例管理一个文件的一种建议锁规则，MDS 用 inode 的 flocklock 协调查询和修改。
class ceph_lock_state_t {
public:
  // 创建时固定规则，只有 FCNTL 等待项参与跨文件死锁检查。
  explicit ceph_lock_state_t(CephContext *cct_, int type_) : cct(cct_), type(type_) {}
  // 默认实例不带上下文和规则，解码持锁数据也不会补写这两项。
  ceph_lock_state_t() : cct(NULL), type(0) {}
  // 销毁前撤销全局表中指回本实例的等待记录。
  ~ceph_lock_state_t();
  /**
   * Check if a lock is on the waiting_locks list.
   *
   * @param fl The filelock to check for
   * @returns True if the lock is waiting, false otherwise
   */
  // 重试用原范围和持有者确认等待尚未取消，允许解锁请求用不同模式查找。
  bool is_waiting(const ceph_filelock &fl) const;
  /**
   * Remove a lock from the waiting_locks list
   *
   * @param fl The filelock to remove
   */
  // 只摘除一条匹配的等待记录，唤醒请求由外层负责。
  void remove_waiting(const ceph_filelock& fl);
  /*
   * Try to set a new lock. If it's blocked and wait_on_fail is true,
   * add the lock to waiting_locks.
   * The lock needs to be of type CEPH_LOCK_EXCL or CEPH_LOCK_SHARED.
   * This may merge previous locks, or convert the type of already-owned
   * locks.
   *
   * @param new_lock The lock to set
   * @param wait_on_fail whether to wait until the lock can be set.
   * Otherwise it fails immediately when blocked.
   *
   * @returns true if set, false if not set.
   */
  // 首次阻塞可登记等待并通过指针报告死锁，重试只复查，成功可能扩大传入范围。
  bool add_lock(ceph_filelock& new_lock, bool wait_on_fail, bool replay,
		bool *deadlock);
  /**
   * See if a lock is blocked by existing locks. If the lock is blocked,
   * it will be set to the value of the first blocking lock. Otherwise,
   * it will be returned unchanged, except for setting the type field
   * to CEPH_LOCK_UNLOCK.
   *
   * @param testing_lock The lock to check for conflicts on.
   */
  // 就地返回冲突锁或解锁标志，查询不会给调用者预留范围。
  void look_for_lock(ceph_filelock& testing_lock);

  /*
   * Remove lock(s) described in old_lock. This may involve splitting a
   * previous lock or making a previous lock smaller.
   *
   * @param removal_lock The lock to remove
   */
  // 仅从同一持有者的已授予区间扣除指定字节，未命中也可返回。
  void remove_lock(const ceph_filelock removal_lock);

  // 清除该客户端的持锁和等待项，返回值仅表示是否清掉持锁。
  bool remove_all_from(client_t client);

  // 传输已授予区间及客户端计数，等待请求留在本地。
  void encode(ceph::bufferlist& bl) const;
  // 按编码顺序恢复持锁数据，调用方负责选好锁规则。
  void decode(ceph::bufferlist::const_iterator& bl);
  void dump(ceph::Formatter *f) const;
  static std::list<ceph_lock_state_t> generate_test_instances();
  // 供 inode 编码判断是否存在状态，只有等待项时也算非空。
  bool empty() const {
    return held_locks.empty() && waiting_locks.empty() &&
	   client_held_lock_counts.empty() &&
	   client_waiting_lock_counts.empty();
  }

  // 按起始字节索引已授予区间，多个共享持有者可从同一位置开始。
  std::multimap<uint64_t, ceph_filelock> held_locks;    // current locks
  // 保存受阻请求的原始范围，MDS 重试回调另挂在 inode 上。
  std::multimap<uint64_t, ceph_filelock> waiting_locks; // locks waiting for other locks
  // both of the above are keyed by starting offset
  // 每个客户端当前持有的区间数，拆分会增加，合并会减少。
  std::map<client_t, int> client_held_lock_counts;
  // 每个客户端的等待记录数，归零后移除以便快速跳过清理。
  std::map<client_t, int> client_waiting_lock_counts;

private:
  // 到达深度上限仍检查本层是否成环，但不再追踪下一层持有者。
  static const unsigned MAX_DEADLK_DEPTH = 5;

  /**
   * Check if adding the lock causes deadlock
   *
   * @param fl The blocking filelock 
   * @param overlapping_locks list of all overlapping locks 
   * @param first_fl 
   * @depth recursion call depth
   */
  // 沿冲突持有者的等待项回查最初申请者，只报告搜索范围内发现的环。
  bool is_deadlock(const ceph_filelock& fl,
		   std::list<std::multimap<uint64_t, ceph_filelock>::iterator>&
		   overlapping_locks,
		   const ceph_filelock *first_fl=NULL, unsigned depth=0) const;

  /**
   * Add a lock to the waiting_locks list
   *
   * @param fl The filelock to add
   */
  // 登记等待范围和计数，必要时同时建立跨文件索引。
  void add_waiting(const ceph_filelock& fl);

  /**
   * Adjust old locks owned by a single process so that process can set
   * a new lock of different type. Handle any changes needed to the old locks
   * (and the new lock) so that once the new lock is inserted into the 
   * held_locks list the process has a coherent, non-fragmented set of lock
   * ranges. Make sure any overlapping locks are combined, trimmed, and removed
   * as needed.
   * This function should only be called once you know the lock will be
   * inserted, as it DOES adjust new_lock. You can call this function
   * on an empty list, in which case it does nothing.
   * This function does not remove elements from old_locks, so regard the list
   * as bad information following function invocation.
   *
   * @param new_lock The new lock the process has requested.
   * @param old_locks list of all locks currently held by same
   *    client/process that overlap new_lock.
   * @param neighbor_locks locks owned by same process that neighbor new_lock on
   *    left or right side.
   */
  // 确认可以授锁后改写旧区间并扩展新锁，调用方随后插入新锁。
  void adjust_locks(std::list<std::multimap<uint64_t, ceph_filelock>::iterator> old_locks,
                    ceph_filelock& new_lock,
                    std::list<std::multimap<uint64_t, ceph_filelock>::iterator>
                      neighbor_locks);

  //get last lock prior to start position
  // 尝试定位起点或其前驱，读取键前要求下界迭代器可解引用。
  std::multimap<uint64_t, ceph_filelock>::iterator
  get_lower_bound(uint64_t start,
                  std::multimap<uint64_t, ceph_filelock>& lock_map);
  //get latest-starting lock that goes over the byte "end"
  // 从末端附近开始反向扫描，返回的候选仍需检查是否相交。
  std::multimap<uint64_t, ceph_filelock>::iterator
  get_last_before(uint64_t end,
                  std::multimap<uint64_t, ceph_filelock>& lock_map);

  /*
   * See if an iterator's lock covers any of the same bounds as a given range
   * Rules: locks cover "length" bytes from "start", so the last covered
   * byte is at start + length - 1.
   * If the length is 0, the lock covers from "start" to the end of the file.
   */
  // 用包含首尾字节的闭区间判断交集，紧邻的两段不算重叠。
  bool share_space(std::multimap<uint64_t, ceph_filelock>::iterator& iter,
		   uint64_t start, uint64_t end);
  
  // 把锁的起点和长度转换为闭区间，再与表中候选比较。
  bool share_space(std::multimap<uint64_t, ceph_filelock>::iterator& iter,
                   const ceph_filelock &lock) {
    uint64_t end = lock.start;
    // 有限长度包含起点，因此末字节比起点加长度小一。
    if (lock.length) {
      end += lock.length - 1;
    } else { // zero length means end of file
      // 零长度覆盖到文件末尾，用最大偏移表示无固定上界。
      end = uint64_t(-1);
    }
    // 两种长度编码共用同一套相交判断。
    return share_space(iter, lock.start, end);
  }
  /*
   *get a list of all locks overlapping with the given lock's range
   * lock: the lock to compare with.
   * overlaps: an empty list, to be filled.
   * Returns: true if at least one lock overlaps.
   */
  // 收集已持有的重叠段，可额外收集同一持有者的相邻段供合并。
  bool get_overlapping_locks(const ceph_filelock& lock,
                             std::list<std::multimap<uint64_t,
                                 ceph_filelock>::iterator> & overlaps,
                             std::list<std::multimap<uint64_t,
                                 ceph_filelock>::iterator> *self_neighbors);

  
  // 查询、解锁和死锁检查只需要交集，无需收集邻段。
  bool get_overlapping_locks(const ceph_filelock& lock,
			     std::list<std::multimap<uint64_t, ceph_filelock>::iterator>& overlaps) {
    return get_overlapping_locks(lock, overlaps, NULL);
  }

  /**
   * Get a list of all waiting locks that overlap with the given lock's range.
   * lock: specifies the range to compare with
   * overlaps: an empty list, to be filled
   * Returns: true if at least one waiting_lock overlaps
   */
  // 在等待表上查找相交区间，授锁冲突判断使用的是持锁表。
  bool get_waiting_overlaps(const ceph_filelock& lock,
                            std::list<std::multimap<uint64_t,
                                ceph_filelock>::iterator>& overlaps);
  /*
   * split a list of locks up by whether they're owned by same
   * process as given lock
   * owner: the owning lock
   * locks: the list of locks (obtained from get_overlapping_locks, probably)
   *        Will have all locks owned by owner removed
   * owned_locks: an empty list, to be filled with the locks owned by owner
   */
  // 从候选列表移走自身区间，保留他人的区间供冲突判断。
  void split_by_owner(const ceph_filelock& owner,
		      std::list<std::multimap<uint64_t,
		          ceph_filelock>::iterator> & locks,
		      std::list<std::multimap<uint64_t,
		          ceph_filelock>::iterator> & owned_locks);

  // 返回首个独占段的借用指针，未命中返回空指针。
  ceph_filelock *contains_exclusive_lock(std::list<std::multimap<uint64_t,
                                         ceph_filelock>::iterator>& locks);

  // 借用调用方的上下文供锁操作记录日志。
  CephContext *cct;
  // 区分 FCNTL 与 FLOCK 规则，单段的共享或独占模式另存于锁记录。
  int type;
};
WRITE_CLASS_ENCODER(ceph_lock_state_t)

std::ostream& operator<<(std::ostream &out, const ceph_lock_state_t &l);

#endif
