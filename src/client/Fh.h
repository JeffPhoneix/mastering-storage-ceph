#ifndef CEPH_CLIENT_FH_H
#define CEPH_CLIENT_FH_H

#include "common/Readahead.h"
#include "include/types.h"
#include "InodeRef.h"
#include "UserPerm.h"
#include "mds/flock.h"

class Inode;

// file handle for any open file state

// 保存一次打开独有的偏移、锁和错误状态，多次打开可共享底层 inode。
struct Fh {
  // 持有目标直到句柄析构，异步操作可通过持有句柄延长其寿命。
  InodeRef  inode;
  // 系统打开标志，供后续检查追加、同步等读写语义。
  int       flags;
  // 创建时的描述符代数，写句柄跨代申请能力会收到 EBADF。
  uint64_t  gen;
  // 保存打开者凭据，后续请求可沿用该身份。
  UserPerm  actor_perms; // perms I opened the file with

  // the members above once ininitalized in the constructor
  // they won't change, and putting them under the client_lock
  // makes no sense.

  // 初始引用归创建方，异步使用者另行增减。
  int       _ref = 1;
  // 隐式读写使用的当前字节偏移，从文件开头起算。
  loff_t    pos = 0;
  // Ceph 打开模式，用于核对所需能力和关闭时归还计数。
  int       mode;       // the mode i opened the file with

  // 在可能暂时释放客户端锁的操作间保留对当前位置的独占权。
  bool pos_locked = false;           // pos is currently in use
  // 等待者按入队顺序竞争位置，只有队首且位置空闲时才能接手。
  std::list<ceph::condition_variable*> pos_waiters;   // waiters for pos

  // 按句柄跟踪访问模式，避免其他打开者的读位置影响预读窗口。
  Readahead readahead;

  // file lock
  // 记录本句柄需在关闭时解除的记录锁。
  std::unique_ptr<ceph_lock_state_t> fcntl_locks;
  // 单独保存整文件锁，未分配表示没有此类锁状态。
  std::unique_ptr<ceph_lock_state_t> flock_locks;

  // 任一类锁仍有记录时，锁状态丢失会影响该句柄继续使用。
  bool has_any_filelocks() {
    return
      (fcntl_locks && !fcntl_locks->empty()) ||
      (flock_locks && !flock_locks->empty());
  }

  // IO error encountered by any writeback on this Inode while
  // this Fh existed (i.e. an fsync on another Fh will still show
  // up as an async_err here because it could have been the same
  // bytes we wrote via this Fh).
  // 零表示无待报告错误，同一槽位会被后来的错误覆盖。
  int async_err = {0};

  // 取走本句柄的一次错误，其他句柄各自保留副本。
  int take_async_err()
  {
      // 先保存旧值，供同步或关闭路径返回。
      int e = async_err;
      // 清空后下一次调用不会重复报告同一个错误。
      async_err = 0;
      return e;
  }

  // 句柄必须在构造时绑定目标和打开身份。
  Fh() = delete;
  // 创建时将句柄登记到目标 inode。
  Fh(InodeRef in, int flags, int cmode, uint64_t gen, const UserPerm &perms);
  // 析构时撤销登记，避免后续异步错误写入悬空地址。
  ~Fh();

  // 延长句柄寿命，不改变 inode 按打开模式维护的计数。
  void get() { ++_ref; }
  // 返回剩余引用数，归零后由 Client::_put_fh 删除。
  int put() { return --_ref; }
};


#endif
