#ifndef CEPH_CLIENT_DENTRY_H
#define CEPH_CLIENT_DENTRY_H

#include "include/lru.h"
#include "include/xlist.h"

#include "mds/mdstypes.h"
#include "Inode.h"
#include "InodeRef.h"
#include "Dir.h"

// 把父目录中的一个名字映射到可空的目标 inode，并参与客户端 LRU 淘汰。
class Dentry : public LRUObject {
public:
  // 创建时先登记为空项，实际目标可在收到 MDS 回复后再关联。
  explicit Dentry(Dir *_dir, const std::string &_name) :
    dir(_dir), name(_name), client(_dir->parent_inode->client),
    inode_xlist_link(this)
  {
    // 同一目录按名字唯一索引，插入时尚未持有目标引用。
    auto r = dir->dentries.insert(make_pair(name, this));
    // 重名应复用原项，否则空项计数和索引会失配。
    ceph_assert(r.second);
    // 新项先计入空项，后续 link 再扣除。
    dir->num_null_dentries++;
  }
  // 销毁前既要归还全部引用，也要从父目录索引摘除。
  ~Dentry() {
    // 残余引用意味着仍有调用者可能访问此项。
    ceph_assert(ref == 0);
    // 即使目标已解除关联，目录索引也不能再指向即将释放的对象。
    ceph_assert(dir == nullptr);
  }

  /*
   * ref==1 -> cached, unused
   * ref >1 -> pinned in lru
   */
  // 增加一次持有，只有越过缓存基准引用时才固定 LRU 项。
  void get() {
    // 确认调用者已持有客户端锁，避免计数和固定状态的更新与淘汰交错。
    assert_client_locked();
    // 已归零的目录项不能重新取得。
    ceph_assert(ref > 0);
    // 从一到二表示首次出现额外持有者。
    if (++ref == 2)
      lru_pin();
    //cout << "dentry.get on " << this << " " << name << " now " << ref << std::endl;
  }
  // 归还一次引用，分别处理允许淘汰和最终销毁两个边界。
  void put() {
    // 即使已经脱离父目录，也通过独立保存的客户端指针检查锁。
    assert_client_locked();
    // 拒绝重复归还已耗尽的引用。
    ceph_assert(ref > 0);
    // 回落到一时解除固定，仍可由缓存持有。
    if (--ref == 1)
      lru_unpin();
    //cout << "dentry.put on " << this << " " << name << " now " << ref << std::endl;
    // 最后一个持有者负责删除对象。
    if (ref == 0)
      delete this;
  }
  // 将原先的空项转为有效链接，同时建立从目标返回此名称的路径。
  void link(InodeRef in) {
    // 先持有目标，随后才能安全操作其反向链表。
    inode = in;
    // 每个硬链接各有一个链表节点。
    inode->dentries.push_back(&inode_xlist_link);
    // 目录的打开状态和低层引用都可能早于本次关联。
    if (inode->is_dir()) {
      // 已有子目录缓存时补上打开目录本应取得的固定引用。
      if (inode->dir)
        get(); // dir -> dn pin
      // 低层只要仍有引用就再固定一次，与具体引用数无关。
      if (inode->ll_ref)
        get(); // ll_ref -> dn pin
    }
    // 名称仍在索引中，但已经有目标。
    dir->num_null_dentries--;
  }
  // 解除目标关联并保留名称，是否移除名称由 Client::unlink 决定。
  void unlink(void) {
    // 对目录逐一归还仍生效的两种固定引用。
    if (inode->is_dir()) {
      // 子目录缓存仍开着，解除它对当前父项的固定。
      if (inode->dir)
        put(); // dir -> dn pin
      // 低层引用仍存在时也要释放对应的固定。
      if (inode->ll_ref)
        put(); // ll_ref -> dn pin
    }
    // 确认摘除的是当前目标的反向链接。
    ceph_assert(inode_xlist_link.get_list() == &inode->dentries);
    // 在放弃强引用前摘链，避免访问已释放的 inode。
    inode_xlist_link.remove_myself();
    // 释放目标引用，名称从此可作为空项留在缓存中。
    inode.reset();
    // 仍在目录索引内，先恢复空项计数。
    dir->num_null_dentries++;
  }
  // 按 MDS 的主链接标记调整路径回溯时优先选用的名字。
  void mark_primary() {
    // 空项没有反向链，已经位于链首时也无需移动。
    if (inode && inode->dentries.front() != this)
      inode->dentries.push_front(&inode_xlist_link);
  }
  // 将空项从父目录彻底摘除，LRU 和剩余引用由调用者清理。
  void detach(void) {
    // 必须先解除目标关联，才能按空项扣账。
    ceph_assert(!inode);
    // 用构造时保存的固定名称定位原索引项。
    auto p = dir->dentries.find(name);
    // 重复摘除会导致空项计数下溢。
    ceph_assert(p != dir->dentries.end());
    // 先移除名称，阻止后续查找再取到此项。
    dir->dentries.erase(p);
    // 索引中少了一个空项。
    dir->num_null_dentries--;
    // 剩余引用仍可存活，但不能再沿此项访问父目录。
    dir = nullptr;
  }

  // 追加路径分量，返回值表示父链是否一直连到挂载根。
  bool make_path_string(std::string& s)
  {
    bool ret = false;

    // 只有仍在目录中的项才能继续向上回溯。
    if (dir) {
      // 递归先拼父路径，保留其完整性判断。
      ret = dir->parent_inode->make_path_string(s);
    } else {
      // Couldn't link all the way to our mount point
      // 已摘除的项无法提供父路径。
      return false;
    }
    // 即使上游断链也会追加已知后缀，调用者要检查返回值。
    s += "/";
    // 按名字的实际字节数追加当前分量。
    s.append(name.data(), name.length());

    // 字符串非空并不代表已抵达挂载根。
    return ret;
  }

  void dump(Formatter *f) const;
  void print(std::ostream&) const;

  // 所在目录缓存，摘除后置空。
  Dir	   *dir;
  // 名称也是哈希索引键，存活期间不原地改名。
  const std::string name;
  // 有目标时持有强引用，空值能否表示不存在还取决于缓存有效性。
  InodeRef inode;
  // 初始一份由缓存持有，额外引用会阻止淘汰。
  int	   ref = 1; // 1 if there's a dir beneath me.
  // 读目录位置编码，可包含分片或哈希值及对应序位。
  int64_t offset = 0;
  // 租约来源的 MDS 编号，负值表示无可用租约。
  mds_rank_t lease_mds = -1;
  // 租约的绝对过期时间，还需核验会话有效期。
  utime_t lease_ttl;
  // 获得租约时的会话能力代数，换代后旧租约失效。
  uint64_t lease_gen = 0;
  // 撤销或释放租约时用于对应具体授权的序号。
  ceph_seq_t lease_seq = 0;
  // 记录父目录共享能力的代数，重新授权后旧项不能直接命中。
  int cap_shared_gen = -1;
  // 从租约信息取得的备用名称，可随查找结果返回。
  std::string alternate_name;
  // 标记重命名目标，未命中的普通查找可等待操作结束再查。
  bool is_renaming = false;

private:
  // ref and the LRU pin are protected by client_lock. Kept here
  // rather than reached through dir, which detach() clears before
  // the final put().
  // 保留客户端地址，脱离目录后仍可验证最终释放所需的锁。
  [[maybe_unused]] Client *client;
  // 嵌入目标 inode 的父项链，摘链无需按名字搜索。
  xlist<Dentry *>::item inode_xlist_link;

  // 只验证调用者持锁，不在此处获取锁。
  void assert_client_locked() const;
};

#endif
