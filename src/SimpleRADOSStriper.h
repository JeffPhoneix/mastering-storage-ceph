// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2021 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or modify it under the
 * terms of the GNU Lesser General Public License version 2.1, as published by
 * the Free Software Foundation.  See file COPYING.
 *
 */

#ifndef _SIMPLERADOSSTRIPER_H
#define _SIMPLERADOSSTRIPER_H

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iosfwd>
#include <memory>
#include <mutex>
#include <queue>
#include <string>
#include <string_view>
#include <thread>
#include <utility>

#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "include/uuid.h"
#include "include/types.h"

#include <chrono>
#include "common/perf_counters.h"

// 将一个 SQLite 文件映射到同一池和命名空间下的一组对象，首对象兼存元数据和锁。
class [[gnu::visibility("hidden")]] SimpleRADOSStriper
{
public:
  // 数值与 SQLite 锁常量一致，递增顺序也用于比较写者的优先级。
  enum class LockLevel : int {
    // 本句柄未持有主锁，首对象的状态仍可为 Shared。
    None = 0,
    // 持有共享租约，允许其他读者进入。
    Shared = 1,
    // 占用唯一写者名额，仍允许新读者。
    Reserved = 2,
    // 等待已有读者退出，同时阻止新读者。
    Pending = 3,
    // 主锁已独占，降级前须检查积压写入的结果。
    Exclusive = 4
  };

  // 每个分片独占一个完成句柄，移动到队列后由收割方释放。
  using aiocompletionptr = std::unique_ptr<librados::AioCompletion>;
  // 用单调时钟计算续租间隔，避免系统日期调整影响差值。
  using clock = std::chrono::steady_clock;
  // 记录本地确认租约的时刻。
  using time = std::chrono::time_point<std::chrono::steady_clock>;

  // 这里存对象大小的二进制指数，低 22 位给出 4 MiB 对象内的字节偏移。
  static inline const uint64_t object_size = 22; /* power of 2 */
  // 每次扩展在对象边界之外再预留 128 MiB 的逻辑范围。
  static inline const uint64_t min_growth = (1<<27); /* 128 MB */
  static int config_logger(CephContext* cct, std::string_view name, std::shared_ptr<PerfCounters>* l);

  // 默认构造尚未绑定池，析构前需辨别无效的上下文。
  SimpleRADOSStriper() = default;
  // 接收已选定命名空间的上下文和不带分片后缀的文件名。
  SimpleRADOSStriper(librados::IoCtx _ioctx, std::string _oid)
    : ioctx(std::move(_ioctx))
    , oid(std::move(_oid))
  {
    // 同一客户端打开同一文件多次，也要用不同的凭据区分主锁。
    cookie.generate_random();
    cookie_dstr = cookie.to_string().substr(0, 8);
    // 从该上下文所属连接取地址，写者登记和失效恢复都按地址匹配。
    auto r = librados::Rados(ioctx);
    myaddrs = r.get_addrs();
  }
  // 禁止复制或移动，以免重复管理租约或改变续租线程引用的实例地址。
  SimpleRADOSStriper(const SimpleRADOSStriper&) = delete;
  SimpleRADOSStriper& operator=(const SimpleRADOSStriper&) = delete;
  SimpleRADOSStriper& operator=(SimpleRADOSStriper&&) = delete;
  SimpleRADOSStriper(SimpleRADOSStriper&&) = delete;
  // 等待队列、停止续租并尝试释放残留锁，析构无法回传错误。
  ~SimpleRADOSStriper();

  void print(std::ostream&) const;

  // 排他创建首对象，遇到已有对象则按打开流程读取。
  int create();
  // 检查格式并补齐旧文件缺少的属性，再装入缓存。
  int open();
  // 从同一次首对象读取中刷新长度、布局和锁信息。
  int get_metadata();
  // 在调用方取得独占锁后清理尾对象，最后删除首对象。
  int remove();
  // 输出本句柄缓存的逻辑字节数，可能包含尚未同步的增长。
  int stat(uint64_t* size);
  // 成功值是已提交的字节数，延迟错误需由后续同步检查。
  ssize_t write(const void* data, size_t len, uint64_t off);
  // 按文件偏移发起分片读，返回实际复制的字节数或负错误码。
  ssize_t read(void* data, size_t len, uint64_t off);
  // 改变逻辑字节数并按阈值回收尾对象，不填充扩展区间。
  int truncate(uint64_t size);
  // 提交待更新的长度并等待队列，返回收集到的首个写错误。
  int flush();
  // 按目标等级升级，争用超过等待预算时返回忙。
  int lock(LockLevel ilock);
  // 降至指定等级，None 表示放弃主锁。
  int unlock(LockLevel ilock);
  // 只判断本地记录，不向集群验证租约。
  bool is_locked() const {
    return locked > LockLevel::None;
  }
  // 返回实际升级到的等级，超时后仍可能处于 Pending。
  LockLevel get_lock_state() const {
    return locked;
  }
  // 查询首对象上是否存在至少为 Reserved 的写者状态。
  int check_reservation(bool* is_reserved);
  int print_lockers(std::ostream& out);
  void set_logger(std::shared_ptr<PerfCounters> l) {
    logger = std::move(l);
  }
  // 设置后台线程两次检查之间的毫秒间隔。
  void set_lock_interval(std::chrono::milliseconds t) {
    lock_keeper_interval = t;
  }
  // 设置争锁重试预算，零表示遇到需等待的争用即返回。
  void set_acquire_timeout(std::chrono::milliseconds t) {
    acquire_timeout = t;
  }
  // 供 SQLite 更新等待预算前读出旧值。
  std::chrono::milliseconds get_acquire_timeout() const {
    return acquire_timeout;
  }
  // 指定每次申请或续租时交给对象锁的有效期。
  void set_lock_timeout(std::chrono::milliseconds t) {
    lock_keeper_timeout = t;
  }
  // 控制恢复遗留写者时是否先请求集群隔离原地址。
  void set_blocklist_the_dead(bool b) {
    blocklist_the_dead = b;
  }

protected:
  // 一段连续文件区间在单个对象内的映射。
  struct extent {
    // 文件名前缀和十六进制对象序号组成的完整对象名。
    std::string soid;
    // 本段字节数，最多到当前对象末尾。
    size_t len;
    // 相对对象起点的字节偏移。
    size_t off;
  };

  // 按原始字节保存地址，供属性等值比较。
  ceph::bufferlist str2bl(std::string_view sv);
  // 将长度和版本编码成至少十六位的十进制文本。
  ceph::bufferlist uint2bl(uint64_t v);
  // 用等宽数字串让锁等级的字节序比较与数值顺序一致。
  ceph::bufferlist state2bl(LockLevel l);
  // 可只扩展分配范围，也可同时发布新文件长度。
  int set_metadata(uint64_t new_size, bool update_size);
  // 删除目标分配边界以后的对象，保留承载属性的首对象。
  int shrink_alloc(uint64_t a);
  // 按最新长度和预留量判断是否值得回收。
  int maybe_shrink_alloc();
  // 阻塞时排空队列，轮询时遇到未完成的队首就停止。
  int wait_for_aios(bool block);
  // 核对旧写者与现存租约，尝试清除残留登记并取得共享锁。
  int recover_lock();
  // 调用方已持有续租互斥量，供正常降级和失败回退复用。
  int _unlock(LockLevel ilock);
  // 从文件字节偏移出发，只返回剩余请求的第一段。
  extent get_next_extent(uint64_t off, size_t len) const;
  // 零长度仍能定位第零号对象，供元数据操作使用。
  extent get_first_extent() const {
    return get_next_extent(0, 0);
  }

private:
  // 登记写者的地址向量文本，空值表示没有写者占位。
  static inline const char XATTR_EXCL[] = "striper.excl";
  // SQLite 可见的文件长度，单位为字节。
  static inline const char XATTR_SIZE[] = "striper.size";
  // 回收扫描的逻辑上界，范围内允许对象尚未创建。
  static inline const char XATTR_ALLOCATED[] = "striper.allocated";
  // 条带层维护的版本属性，与 RADOS 对象版本分开。
  static inline const char XATTR_VERSION[] = "striper.version";
  // 布局中的条带单元字段，新文件写入数值一。
  static inline const char XATTR_LAYOUT_STRIPE_UNIT[] = "striper.layout.stripe_unit";
  // 布局中的条带数，新文件只设一条。
  static inline const char XATTR_LAYOUT_STRIPE_COUNT[] = "striper.layout.stripe_count";
  // 布局中记录的单对象字节数。
  static inline const char XATTR_LAYOUT_OBJECT_SIZE[] = "striper.layout.object_size";
  // 供多个句柄比较的写者状态，不能据此统计读者。
  static inline const char XATTR_STATE[] = "striper.state";
  // 成功取得独占锁时递增，用于识别过期的升级请求。
  static inline const char XATTR_WRITE_EPOCH[] = "striper.write_epoch";
  // 同一文件的所有锁等级都操作首对象上的这个命名锁。
  static inline const std::string primary = "striper.lock";
  // 向对象锁服务登记的持锁描述。
  static inline const std::string lockdesc = "SimpleRADOSStriper";

  // 在线程中按当前主锁类型续租，失败后停用本实例。
  void lock_keeper_main();

  // 文件所有分片共用的池和命名空间。
  librados::IoCtx ioctx;
  std::shared_ptr<PerfCounters> logger;
  // 构造各对象名时使用的文件名前缀。
  std::string oid;
  // 首次成功加锁后启动，直到析构或续租出错才退出。
  std::thread lock_keeper;
  // 使析构方能提前唤醒等待下次续租的线程。
  std::condition_variable lock_keeper_cvar;
  // 串行化续租与前台升降锁，不保护数据写队列。
  std::mutex lock_keeper_mutex;
  // 成功拿锁或续租后更新，初值表示尚无续租记录。
  time last_renewal = time::min();
  // 默认每两秒唤醒一次检查租约。
  std::chrono::milliseconds lock_keeper_interval{2000};
  // 默认向集群申请三十秒租期。
  std::chrono::milliseconds lock_keeper_timeout{30000};
  // 前台争锁等待的毫秒预算，独立于租期。
  std::chrono::milliseconds acquire_timeout{0};
  // 续租失败也会置位，本地拒绝服务不证明集群已隔离地址。
  std::atomic<bool> blocklisted = false;
  // 析构方通知续租循环退出的跨线程标记。
  std::atomic<bool> shutdown = false;
  // 缓存的条带版本，普通属性写提交成功后即可递增。
  version_t version = 0;
  // 最近读出的写者地址，清理前须重新比较以防误删。
  std::string exclusive_holder;
  // 本地观察到的独占代次，用作下次升级的比较条件。
  uint64_t write_epoch = 0;
  // 本地逻辑文件长度，以字节计。
  uint64_t size = 0;
  // 已登记的分配上界，以字节计，不代表实际占用。
  uint64_t allocated = 0;
  // 主锁操作使用完整的实例标识。
  uuid_d cookie{};
  std::string cookie_dstr;
  // 最近读取的状态属性，可能落后于后续锁操作。
  LockLevel disk_state = LockLevel::None;

  // 从首对象读回的条带单元，实际切分使用固定指数。
  uint64_t layout_stripe_unit = 0;
  // 缓存文件声明的条带数。
  uint64_t layout_stripe_count = 0;
  // 缓存文件声明的对象字节数。
  uint64_t layout_object_size = 0;

  /*
   * Tracks the current lock state as a logical escalation level:
   * None: No locks held.
   * Shared: A shared lock is held on the primary lock object. XATTR_STATE is "1".
   * Reserved: A shared lock is held on the primary lock object. XATTR_STATE is "2". XATTR_EXCL is set.
   * Pending: A shared lock is held on the primary lock object. XATTR_STATE is "3" (blocks new readers).
   * Exclusive: An exclusive lock is held on the primary lock object. XATTR_STATE is "4".
   * Ownership metadata is additionally written for dead-client recovery.
   */
  // 本实例持有的逻辑等级，续租线程据此选择共享或独占。
  LockLevel locked = LockLevel::None;

  // 写入使文件增长后置位，提交长度更新后清除。
  bool size_dirty = false;
  // 默认在接管前隔离已失去租约的写者。
  bool blocklist_the_dead = true;
  // 按提交顺序保留数据写和未就地等待的元数据写。
  std::queue<aiocompletionptr> aios;
  // 零表示尚未记录失败，非零值可在完成句柄出队后继续保留。
  int aios_failure = 0;
  // 当前连接的地址串，用于声明和核对写者身份。
  std::string myaddrs;
};

#endif /* _SIMPLERADOSSTRIPER_H */
