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

#include <boost/smart_ptr/intrusive_ptr.hpp>
#include <fmt/format.h>

#include <fcntl.h>
#include <stdio.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <regex>
#include <sstream>
#include <string_view>

#include <limits.h>
#include <string.h>
#include <utility>

#include <sqlite3ext.h>
SQLITE_EXTENSION_INIT1

#include "include/ceph_assert.h"
#include "include/rados/librados.hpp"

#include "common/Clock.h"
#include "common/JSONFormatter.h"
#include "common/ceph_argparse.h"
#include "common/ceph_mutex.h"
#include "common/common_init.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/perf_counters.h"
#include "common/strtol.h" // for strict_strtoll()
#include "common/version.h"

#include "include/libcephsqlite.h"
#include "SimpleRADOSStriper.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_subsys ceph_subsys_cephsqlite
#undef dout_prefix
#define dout_prefix *_dout << "cephsqlite: " << __func__ << ": "
#define d(cct,cluster,lvl) ldout((cct), (lvl)) << "(client." << cluster->get_instance_id() << ") "
#define dv(lvl) d(cct,cluster,(lvl))
#define df(lvl) d(f->io.cct,f->io.cluster,(lvl)) << f->loc << " "

enum {
  P_FIRST = 0xf0000,
  P_OP_OPEN,
  P_OP_DELETE,
  P_OP_ACCESS,
  P_OP_FULLPATHNAME,
  P_OP_CURRENTTIME,
  P_OP_SLEEP,
  P_OPF_CLOSE,
  P_OPF_READ,
  P_OPF_WRITE,
  P_OPF_TRUNCATE,
  P_OPF_SYNC,
  P_OPF_FILESIZE,
  P_OPF_LOCK,
  P_OPF_UNLOCK,
  P_OPF_CHECKRESERVEDLOCK,
  P_OPF_FILECONTROL,
  P_OPF_SECTORSIZE,
  P_OPF_DEVICECHARACTERISTICS,
  P_LAST,
};

// 用侵入式引用延长 Ceph 配置上下文的寿命。
using cctptr = boost::intrusive_ptr<CephContext>;
// 打开文件各自保留连接引用，切换全局连接不会替换旧文件的上下文。
using rsptr = std::shared_ptr<librados::Rados>;

// 成功连接后注册的进程退出清理入口。
static void cephsqlite_atexit();

// 同一 VFS 的所有文件共享这里发布的上下文和当前集群连接。
struct cephsqlite_appdata {
  // 销毁应用数据时先撤掉共享连接，再解除计数器注册。
  ~cephsqlite_appdata() {
    {
      // 与获取和重建连接串行，避免清理期间同时替换共享指针。
      std::scoped_lock lock(cluster_mutex);
      // 只释放全局持有的引用，旧文件仍可能持有同一连接。
      _disconnect();
    }
    if (logger) {
      cct->get_perfcounters_collection()->remove(logger.get());
    }
    if (striper_logger) {
      cct->get_perfcounters_collection()->remove(striper_logger.get());
    }
  }
  int setup_perf() {
    ceph_assert(cct);
    PerfCountersBuilder plb(cct.get(), "libcephsqlite_vfs", P_FIRST, P_LAST);
    plb.add_time_avg(P_OP_OPEN, "op_open", "Time average of Open operations");
    plb.add_time_avg(P_OP_DELETE, "op_delete", "Time average of Delete operations");
    plb.add_time_avg(P_OP_ACCESS, "op_access", "Time average of Access operations");
    plb.add_time_avg(P_OP_FULLPATHNAME, "op_fullpathname", "Time average of FullPathname operations");
    plb.add_time_avg(P_OP_CURRENTTIME, "op_currenttime", "Time average of Currenttime operations");
    plb.add_time_avg(P_OP_SLEEP, "op_sleep", "Time average of Sleep operations");
    plb.add_time_avg(P_OPF_CLOSE, "opf_close", "Time average of Close file operations");
    plb.add_time_avg(P_OPF_READ, "opf_read", "Time average of Read file operations");
    plb.add_time_avg(P_OPF_WRITE, "opf_write", "Time average of Write file operations");
    plb.add_time_avg(P_OPF_TRUNCATE, "opf_truncate", "Time average of Truncate file operations");
    plb.add_time_avg(P_OPF_SYNC, "opf_sync", "Time average of Sync file operations");
    plb.add_time_avg(P_OPF_FILESIZE, "opf_filesize", "Time average of FileSize file operations");
    plb.add_time_avg(P_OPF_LOCK, "opf_lock", "Time average of Lock file operations");
    plb.add_time_avg(P_OPF_UNLOCK, "opf_unlock", "Time average of Unlock file operations");
    plb.add_time_avg(P_OPF_CHECKRESERVEDLOCK, "opf_checkreservedlock", "Time average of CheckReservedLock file operations");
    plb.add_time_avg(P_OPF_FILECONTROL, "opf_filecontrol", "Time average of FileControl file operations");
    plb.add_time_avg(P_OPF_SECTORSIZE, "opf_sectorsize", "Time average of SectorSize file operations");
    plb.add_time_avg(P_OPF_DEVICECHARACTERISTICS, "opf_devicecharacteristics", "Time average of DeviceCharacteristics file operations");
    logger.reset(plb.create_perf_counters());
    if (int rc = SimpleRADOSStriper::config_logger(cct.get(), "libcephsqlite_striper", &striper_logger); rc < 0) {
      return rc;
    }
    cct->get_perfcounters_collection()->add(logger.get());
    cct->get_perfcounters_collection()->add(striper_logger.get());
    return 0;
  }

  // 在同一临界区内取得相互对应的上下文与连接引用。
  std::pair<cctptr, rsptr> get_cluster() {
    // 将首次初始化与并发获取、重连互斥。
    std::scoped_lock lock(cluster_mutex);
    // 未由宿主提供上下文时才按默认配置延迟初始化。
    if (!cct) {
      // 此入口没有错误返回通道，首次打开失败会终止进程。
      if (int rc = _open(nullptr); rc < 0) {
        ceph_abort("could not open connection to ceph");
      }
    }
    // 返回引用副本，使调用方离开互斥区后仍能使用这代连接。
    return {cct, cluster};
  }
  // 在已有上下文上建立并发布连接。
  int connect() {
    std::scoped_lock lock(cluster_mutex);
    return _connect();
  }
  // 无条件撤掉当前连接再重建，两步之间不让其他线程获取句柄。
  int reconnect() {
    std::scoped_lock lock(cluster_mutex);
    _disconnect();
    return _connect();
  }
  // 根据报错文件持有的连接判断是否还需要重连。
  int maybe_reconnect(rsptr _cluster) {
    // 把身份比较和替换放进同一临界区，避免多个旧句柄依次重建。
    std::scoped_lock lock(cluster_mutex);
    // 当前连接为空或仍是出错的那一代才执行重连。
    if (!cluster || cluster == _cluster) {
      ldout(cct, 10) << "reconnecting to RADOS" << dendl;
      // 先放弃全局引用，若新建失败则全局连接保持为空。
      _disconnect();
      return _connect();
    } else {
      ldout(cct, 10) << "already reconnected" << dendl;
      // 其他线程已换好连接，无需再次断开。
      return 0;
    }
  }
  // 供宿主在首次使用前传入 Ceph 上下文并初始化连接。
  int open(CephContext* _cct) {
    // 在初始化完成前阻止其他线程取走半初始化的连接。
    std::scoped_lock lock(cluster_mutex);
    return _open(_cct);
  }

  std::unique_ptr<PerfCounters> logger;
  std::shared_ptr<PerfCounters> striper_logger;

private:
  // 调用方持有连接互斥量，选择自行初始化或沿用宿主配置。
  int _open(CephContext* _cct) {
    // 没有外部上下文时从客户端环境构建一份。
    if (!_cct) {
      std::vector<const char*> env_args;
      // 收集环境中的启动参数以确定客户端身份。
      env_to_vec(env_args, "CEPH_ARGS");
      std::string cluster, conf_file_list; // unused
      // 先解析初始化阶段需要的参数，再创建库模式上下文。
      CephInitParameters iparams = ceph_argparse_early_args(env_args, CEPH_ENTITY_TYPE_CLIENT, &cluster, &conf_file_list);
      // 接管预初始化返回的已有引用，不额外增加计数。
      cct = cctptr(common_preinit(iparams, CODE_ENVIRONMENT_LIBRARY, 0), false);
      // 先读配置文件，再用环境设置覆盖。
      cct->_conf.parse_config_files(nullptr, &std::cerr, 0);
      cct->_conf.parse_env(cct->get_module_type()); // environment variables override
      // 应用配置变更后完成公共组件初始化。
      cct->_conf.apply_changes(nullptr);
      common_init_finish(cct.get());
    } else {
      // 持有宿主上下文的新引用，避免重复初始化其公共组件。
      cct = cctptr(_cct);
    }

    // 在建立连接前准备好后续文件操作共享的统计对象。
    if (int rc = setup_perf(); rc < 0) {
      return rc;
    }

    // 连接错误交给显式打开方或首次获取路径处理。
    if (int rc = _connect(); rc < 0) {
      return rc;
    }

    return 0;
  }
  // 放下应用数据的连接引用，实际释放取决于最后一个持有者。
  void _disconnect() {
    if (cluster) {
      cluster.reset();
    }
  }
  // 在局部句柄上完成初始化和连接，成功后再发布。
  int _connect() {
    // 重连复用先前保留的上下文。
    ceph_assert(cct);
    auto _cluster = rsptr(new librados::Rados());
    ldout(cct, 5) << "initializing RADOS handle as " << cct->_conf->name << dendl;
    // 将当前配置和客户端身份交给新建的 RADOS 句柄。
    if (int rc = _cluster->init_with_context(cct.get()); rc < 0) {
      lderr(cct) << "cannot initialize RADOS: " << cpp_strerror(rc) << dendl;
      return rc;
    }
    // 连接失败时返回底层错误，局部句柄随作用域退出释放。
    if (int rc = _cluster->connect(); rc < 0) {
      lderr(cct) << "cannot connect: " << cpp_strerror(rc) << dendl;
      return rc;
    }
    /* This **must** occur after OpenSSL registers any atexit handlers (**sigh**). */
    // 首次成功连接后只登记一次退出清理，重连不会重复登记。
    std::call_once(atexit_registered, []() {
      std::atexit(cephsqlite_atexit);
    });
    auto s = _cluster->get_addrs();
    ldout(cct, 5) << "completed connection to RADOS with address " << s << dendl;
    // 在连接互斥量保护下发布新句柄，供后续文件使用。
    cluster = std::move(_cluster);

    return 0;
  }

  // 限制本应用数据实例的退出钩子只注册一次。
  std::once_flag atexit_registered;
  // 保护上下文初始化及共享连接的读取和替换，不串行化各文件读写。
  ceph::mutex cluster_mutex = ceph::make_mutex("libcephsqlite");;
  // 当前配置上下文，断开连接时保留以供重建。
  cctptr cct;
  // 新打开文件将取得的连接，重连失败后可能为空。
  rsptr cluster;
};

// 把规范化路径拆成确定 RADOS 对象位置的三个分量。
struct cephsqlite_fileloc {
  // 池名或带星号前缀的十进制池编号。
  std::string pool;
  // 空串使用默认命名空间。
  std::string radosns;
  // 文件名作为所有分片对象的公共前缀。
  std::string name;
};

// 按声明逆序析构，使条带层清理时连接和池上下文仍有效。
struct cephsqlite_fileio {
  // 文件打开时取得的配置引用。
  cctptr cct;
  // 固定创建本文件时使用的连接，也用于识别过期重连请求。
  rsptr cluster; // anchor for ioctx
  // 已选定存储池和命名空间的操作上下文。
  librados::IoCtx ioctx;
  // 每个文件独有的锁凭据、长度缓存和完成队列。
  std::unique_ptr<SimpleRADOSStriper> rs;
};

std::ostream& operator<<(std::ostream &out, const cephsqlite_fileloc& fileloc) {
  return out
    << "["
    << fileloc.pool
    << ":"
    << fileloc.radosns
    << "/"
    << fileloc.name
    << "]"
    ;
}

// 在 SQLite 提供的文件内存中构造，关闭时只显式析构。
struct cephsqlite_file {
  // 首成员使 SQLite 的文件指针可以转回外层文件结构。
  sqlite3_file base;
  // 回到所属 VFS 的共享连接管理入口。
  struct sqlite3_vfs* vfs = nullptr;
  // 保存 SQLite 打开时传入的标志组合。
  int flags = 0;
  // There are 5 lock states: https://sqlite.org/c3ref/c_lock_exclusive.html
  // 记录最近一次成功返回给 SQLite 的等级，底层争用时可另有过渡等级。
  SimpleRADOSStriper::LockLevel lock = SimpleRADOSStriper::LockLevel::None;
  // 解析后的目标位置，用于创建或重建条带实例。
  struct cephsqlite_fileloc loc{};
  // 由本文件持有的连接、池上下文和条带状态。
  struct cephsqlite_fileio io{};
};


// 从注册时的应用数据指针取回共享连接管理对象。
#define getdata(vfs) (*((cephsqlite_appdata*)((vfs)->pAppData)))

/*
 * SQLite VFS lock states map directly to the SimpleRADOSStriper lock levels:
 * SQLITE_LOCK_NONE (0)      -> Striper Level 0 (No locks)
 * SQLITE_LOCK_SHARED (1)    -> Striper Level 1 (Primary shared)
 * SQLITE_LOCK_RESERVED (2)  -> Striper Level 2 (Primary shared + XATTR_EXCL populated)
 * SQLITE_LOCK_PENDING (3)   -> Striper Level 3 (Primary shared + XATTR_EXCL populated)
 * SQLITE_LOCK_EXCLUSIVE (4) -> Striper Level 4 (Primary exclusive + XATTR_EXCL populated)
 *
 * The XATTR_EXCL attribute acts as a gatekeeper for writers to prevent upgrade deadlocks.
 */
// 将 SQLite 升锁请求交给条带层，成功后才更新文件记录。
static int Lock(sqlite3_file *file, int ilock)
{
  auto f = (cephsqlite_file*)file;
  // 两套等级数值相同，可直接转换目标。
  auto target_lock = static_cast<SimpleRADOSStriper::LockLevel>(ilock);
  auto start = ceph::coarse_mono_clock::now();
  df(5) << std::hex << std::to_underlying(target_lock) << dendl;

  auto& lock = f->lock;
  // 底层持锁时文件记录也必须非空，此处不要求两者等级完全相等。
  ceph_assert(!f->io.rs->is_locked() || lock > SimpleRADOSStriper::LockLevel::None);
  // 降级只能进入 Unlock。
  ceph_assert(lock <= target_lock);

  // 相同等级直接成功，避免向条带层重复申请。
  if (lock < target_lock) {
    // 底层可能经过 Pending，未达目标时不覆盖文件记录。
    if (int rc = f->io.rs->lock(target_lock); rc < 0) {
      df(5) << "failed: " << rc << dendl;
      // 将锁竞争单独映射为 SQLite 可重试的忙状态。
      if (rc == -EBUSY) {
        return SQLITE_BUSY;
      }
      // 租约失效时按文件原连接尝试重连，本次加锁仍报错。
      if (rc == -EBLOCKLISTED) {
        getdata(f->vfs).maybe_reconnect(f->io.cluster);
      }
      // 其余错误统一按锁操作失败交付。
      return SQLITE_IOERR_LOCK;
    }
  }

  // 只缓存已经对 SQLite 确认的目标等级。
  lock = target_lock;
  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_LOCK, end-start);
  return SQLITE_OK;
}

// 降低或释放文件锁，保留失败前的 VFS 等级供调用方判断。
static int Unlock(sqlite3_file *file, int ilock)
{
  auto f = (cephsqlite_file*)file;
  auto target_lock = static_cast<SimpleRADOSStriper::LockLevel>(ilock);
  auto start = ceph::coarse_mono_clock::now();
  df(5) << std::hex << std::to_underlying(target_lock) << dendl;

  auto& lock = f->lock;
  // 文件记录非空时条带层也必须仍有锁。
  ceph_assert(lock == SimpleRADOSStriper::LockLevel::None || (lock > SimpleRADOSStriper::LockLevel::None && f->io.rs->is_locked()));
  // 禁止用释放接口提升等级。
  ceph_assert(lock >= target_lock);

  // 同级请求不触发远端操作。
  if (lock > target_lock) {
    // 离开独占级别会先同步写入，失败也从此处返回。
    if (int rc = f->io.rs->unlock(target_lock); rc < 0) {
      df(5) << "failed: " << rc << dendl;
      // 失效连接交给共享管理器处理，不重放这次解锁。
      if (rc == -EBLOCKLISTED) {
        getdata(f->vfs).maybe_reconnect(f->io.cluster);
      }
      return SQLITE_IOERR;
    }
  }

  // 仅在底层成功或无需操作时更新文件记录。
  lock = target_lock;
  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_UNLOCK, end-start);
  return SQLITE_OK;
}

// 向 SQLite 报告是否有本句柄或其他句柄占用写者名额。
static int CheckReservedLock(sqlite3_file *file, int *result)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << dendl;
  // 先清空输出，查询失败还需以返回码区分。
  *result = 0;

  auto& lock = f->lock;
  // 本地已超过共享级别就能肯定存在写者。
  if (lock > SimpleRADOSStriper::LockLevel::Shared) {
    *result = 1;
  } else {
    bool is_reserved = false;
    // 否则查询首对象属性，避免仅依赖本地锁缓存。
    if (int rc = f->io.rs->check_reservation(&is_reserved); rc < 0) {
      // 连接失效时尝试更新共享连接，查询本身仍失败。
      if (rc == -EBLOCKLISTED) {
        getdata(f->vfs).maybe_reconnect(f->io.cluster);
      }
      return SQLITE_IOERR;
    }
    // 把布尔结果转换为 SQLite 要求的整数标志。
    *result = is_reserved ? 1 : 0;
  }

  df(10);
  f->io.rs->print_lockers(*_dout);
  *_dout << dendl;

  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_CHECKRESERVEDLOCK, end-start);
  return SQLITE_OK;
}

// 结束原地构造的文件对象，让 SQLite 继续管理底层内存。
static int Close(sqlite3_file *file)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << dendl;
  // 成员析构会等待排队操作并尝试解锁，无法将异步错误传给 Close。
  f->~cephsqlite_file();
  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_CLOSE, end-start);
  return SQLITE_OK;
}

// 按文件字节偏移读入缓冲区，并履行 SQLite 的短读补零约定。
static int Read(sqlite3_file *file, void *buf, int len, sqlite_int64 off)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << buf << " " << off << "~" << len << dendl;

  // 条带层在返回前拼接读取结果，负值表示读取失败。
  if (int rc = f->io.rs->read(buf, len, off); rc < 0) {
    df(5) << "read failed: " << cpp_strerror(rc) << dendl;
    // 失效时只尝试更换共享连接，本次读取仍返回读错误。
    if (rc == -EBLOCKLISTED) {
      getdata(f->vfs).maybe_reconnect(f->io.cluster);
    }
    return SQLITE_IOERR_READ;
  } else {
    df(5) << "= " << rc << dendl;
    auto end = ceph::coarse_mono_clock::now();
    getdata(f->vfs).logger->tinc(P_OPF_READ, end-start);
    // 实读字节不足时必须清零尾部，不能把旧缓冲区内容交给 SQLite。
    if (rc < len) {
      memset((unsigned char*)buf+rc, 0, len-rc);
      // 已补零也要显式报告短读。
      return SQLITE_IOERR_SHORT_READ;
    } else {
      return SQLITE_OK;
    }
  }
}

// 将一次 SQLite 写切到各对象，成功只表示条带层接受了整段请求。
static int Write(sqlite3_file *file, const void *buf, int len, sqlite_int64 off)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << off << "~" << len << dendl;

  // 负值可来自预留失败或分片提交失败，此前受理的片段不回滚。
  if (int rc = f->io.rs->write(buf, len, off); rc < 0) {
    df(5) << "write failed: " << cpp_strerror(rc) << dendl;
    // 旧连接失效时为后续打开尝试重连，不重发部分成功的写。
    if (rc == -EBLOCKLISTED) {
      getdata(f->vfs).maybe_reconnect(f->io.cluster);
    }
    return SQLITE_IOERR_WRITE;
  } else {
    df(5) << "= " << rc << dendl;
    auto end = ceph::coarse_mono_clock::now();
    getdata(f->vfs).logger->tinc(P_OPF_WRITE, end-start);
    // 数据写的延迟错误仍可能在 Sync 或独占降级时出现。
    return SQLITE_OK;
  }

}

// 按 SQLite 提供的新字节长度更新条带文件。
static int Truncate(sqlite3_file *file, sqlite_int64 size)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << size << dendl;

  // 条带层可能同步回收尾对象，长度写本身也可能仍在队列中。
  if (int rc = f->io.rs->truncate(size); rc < 0) {
    df(5) << "truncate failed: " << cpp_strerror(rc) << dendl;
    // 连接已失效时尝试重连，截断错误仍交还调用者。
    if (rc == -EBLOCKLISTED) {
      getdata(f->vfs).maybe_reconnect(f->io.cluster);
    }
    return SQLITE_IOERR;
  }

  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_TRUNCATE, end-start);
  return SQLITE_OK;
}

// 无论 SQLite 传入何种同步标志，都执行同一文件级等待流程。
static int Sync(sqlite3_file *file, int flags)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << flags << dendl;

  // 发布脏长度并检查在途写，之前 Write 已成功也可能在这里失败。
  if (int rc = f->io.rs->flush(); rc < 0) {
    df(5) << "failed: " << cpp_strerror(rc) << dendl;
    // 因隔离失败时尝试换连接，不能据此认定旧写已完成。
    if (rc == -EBLOCKLISTED) {
      getdata(f->vfs).maybe_reconnect(f->io.cluster);
    }
    // 将元数据或异步完成错误统一转为 SQLite 输入输出错误。
    return SQLITE_IOERR;
  }

  df(5) << " = 0" << dendl;

  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_SYNC, end-start);
  return SQLITE_OK;
}


static bool should_inject_stat_error(CephContext* cct)
{
  auto p = cct->_conf.get_val<double>("cephsqlite_inject_stat_error_probability");
  return p && rand() % 10000 < p * 10000.0;
}

// 将本文件缓存的逻辑字节数交给 SQLite。
static int FileSize(sqlite3_file *file, sqlite_int64 *osize)
{
  auto f = (cephsqlite_file*)file;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << dendl;

  uint64_t size = 0;
  int rc = should_inject_stat_error(f->io.cct.get()) ? -EIO : f->io.rs->stat(&size);
  // 失败时不写输出长度，由错误码区分锁失效和普通查询错误。
  if (rc < 0) {
    df(5) << "stat failed: " << cpp_strerror(rc) << dendl;
    // 租约失效需要尝试重连并单独报告锁错误。
    if (rc == -EBLOCKLISTED) {
      getdata(f->vfs).maybe_reconnect(f->io.cluster);
      return SQLITE_IOERR_LOCK;
    }
    return SQLITE_IOERR_FSTAT;
  }

  // 查询成功后转换为 SQLite 使用的有符号长度。
  *osize = (sqlite_int64)size;

  df(5) << "= " << size << dendl;

  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_FILESIZE, end-start);
  return SQLITE_OK;
}


// 校验完整路径并提取池、命名空间和文件名前缀。
static bool parsepath(std::string_view path, struct cephsqlite_fileloc* fileloc)
{
  // 星号后跟十进制编号表示直接按池编号寻址。
  static const std::regex re1{"^/*(\\*[[:digit:]]+):([[:alnum:]\\-_.]*)/([[:alnum:]\\-._]+)$"};
  // 普通池名也允许前导斜杠和空命名空间，文件名必须非空。
  static const std::regex re2{"^/*([[:alnum:]\\-_.]+):([[:alnum:]\\-_.]*)/([[:alnum:]\\-._]+)$"};

  std::cmatch cm;
  // 先尝试编号形式，失败再按池名匹配。
  if (!std::regex_match(path.data(), cm, re1)) {
    // 两种格式都不接受时不修改输出位置。
    if (!std::regex_match(path.data(), cm, re2)) {
      return false;
    }
  }
  // 两个表达式的捕获组顺序相同，池编号保留星号供后续分派。
  fileloc->pool = cm[1];
  fileloc->radosns = cm[2];
  fileloc->name = cm[3];

  return true;
}

// 为打开、删除或探测文件绑定池上下文和独立条带实例。
static int makestriper(sqlite3_vfs* vfs, cctptr cct, rsptr cluster, const cephsqlite_fileloc& loc, cephsqlite_fileio* io)
{
  // 限制本次创建池上下文时最多因池缺失刷新一次映射。
  bool gotmap = false;

  d(cct,cluster,10) << loc << dendl;

enoent_retry:
  // 路径已校验池字段非空，星号决定按编号查池。
  if (loc.pool[0] == '*') {
    std::string err;
    // 跳过星号后按十进制解析，无法转换时触发断言。
    int64_t id = strict_strtoll(loc.pool.c_str()+1, 10, &err);
    ceph_assert(err.empty());
    // 用编号直接创建池上下文。
    if (int rc = cluster->ioctx_create2(id, io->ioctx); rc < 0) {
      // 首次未找到池可能因为映射滞后，等待更新后重试一次。
      if (rc == -ENOENT && !gotmap) {
        cluster->wait_for_latest_osdmap();
        gotmap = true;
        goto enoent_retry;
      }
      d(cct,cluster,1) << "cannot create ioctx: " << cpp_strerror(rc) << dendl;
      // 重试仍查不到池或其他错误都交回调用方。
      return rc;
    }
  } else {
    // 普通池名通过名称解析得到上下文。
    if (int rc = cluster->ioctx_create(loc.pool.c_str(), io->ioctx); rc < 0) {
      // 名称查找也仅在首次缺池时刷新映射。
      if (rc == -ENOENT && !gotmap) {
        cluster->wait_for_latest_osdmap();
        gotmap = true;
        goto enoent_retry;
      }
      d(cct,cluster,1) << "cannot create ioctx: " << cpp_strerror(rc) << dendl;
      // 不把名称解析错误误当成目标文件不存在。
      return rc;
    }
  }

  // 空命名空间沿用上下文默认值。
  if (!loc.radosns.empty())
    io->ioctx.set_namespace(loc.radosns);

  // 在选好命名空间后绑定对象前缀，构造时还会记录连接地址。
  io->rs = std::make_unique<SimpleRADOSStriper>(io->ioctx, loc.name);
  io->rs->set_logger(getdata(vfs).striper_logger);
  // 从配置读取每次主锁申请使用的租期，单位为毫秒。
  io->rs->set_lock_timeout(cct->_conf.get_val<std::chrono::milliseconds>("cephsqlite_lock_renewal_timeout"));
  // 后台检查间隔单独配置，区别于前台争锁超时。
  io->rs->set_lock_interval(cct->_conf.get_val<std::chrono::milliseconds>("cephsqlite_lock_renewal_interval"));
  // 决定失活写者恢复是否要求先隔离原地址。
  io->rs->set_blocklist_the_dead(cct->_conf.get_val<bool>("cephsqlite_blocklist_dead_locker"));
  // 保留创建上下文的连接和配置，供文件操作及重连判断使用。
  io->cluster = std::move(cluster);
  io->cct = cct;

  return 0;
}

// 向 SQLite 报告固定的 65536 字节扇区大小，与对象切分大小分开。
static int SectorSize(sqlite3_file* sf)
{
  static const int size = 65536;
  auto start = ceph::coarse_mono_clock::now();
  auto f = (cephsqlite_file*)sf;
  df(5) << " = " << size << dendl;
  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_SECTORSIZE, end-start);
  return size;
}

// 处理 SQLite 的文件控制请求，按操作码解释输入输出指针。
static int FileControl(sqlite3_file* sf, int op, void *arg)
{
  auto f = (cephsqlite_file*)sf;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << op << ", " << arg << dendl;

  // 未支持的操作保留未找到返回值。
  int rc = SQLITE_NOTFOUND;
  // 查询上次成功告知 SQLite 的等级，不重新读取远端锁状态。
  if (op == SQLITE_FCNTL_LOCKSTATE) {
    auto* state = static_cast<int32_t*>(arg);
    *state = std::to_underlying(f->lock);
    df(5) << "SQLITE_FCNTL_LOCKSTATE: " << *state << dendl;
    rc = SQLITE_OK;
  // 接受大小提示但不据此预留对象空间。
  } else if (op == SQLITE_FCNTL_SIZE_HINT) {
    auto* hint = static_cast<int64_t*>(arg);
    df(5) << "SQLITE_FCNTL_SIZE_HINT: " << *hint << dendl;
    rc = SQLITE_OK;
  // 等待预算参数同时用作输入和输出。
  } else if (op == SQLITE_FCNTL_LOCK_TIMEOUT) {
    auto* timeout_ptr = static_cast<int32_t*>(arg);
    // 写入新值前先保存旧的毫秒数。
    int prev_timeout = f->io.rs->get_acquire_timeout().count();
    auto value = std::chrono::milliseconds(*timeout_ptr);
    df(2) << "Updating SQLITE_FCNTL_LOCK_TIMEOUT to " << value << dendl;
    // 调整前台争锁预算，不改变主锁租期或续租周期。
    f->io.rs->set_acquire_timeout(std::chrono::milliseconds(*timeout_ptr));
    // 把原等待预算写回同一地址。
    *timeout_ptr = prev_timeout;
    rc = SQLITE_OK;
  }

  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_FILECONTROL, end-start);
  return rc;
}

// 向 SQLite 声明设备能力，具体写路径仍会按对象边界拆分。
static int DeviceCharacteristics(sqlite3_file* sf)
{
  auto f = (cephsqlite_file*)sf;
  auto start = ceph::coarse_mono_clock::now();
  df(5) << dendl;
  // 以下位用于 SQLite 选择写入策略，此处不执行跨对象事务。
  static const int c = 0
      |SQLITE_IOCAP_ATOMIC
      |SQLITE_IOCAP_POWERSAFE_OVERWRITE
      |SQLITE_IOCAP_UNDELETABLE_WHEN_OPEN
      |SQLITE_IOCAP_SAFE_APPEND
      ;
  auto end = ceph::coarse_mono_clock::now();
  getdata(f->vfs).logger->tinc(P_OPF_DEVICECHARACTERISTICS, end-start);
  return c;
}

// 在 SQLite 分配的文件空间内绑定条带文件，成功后发布方法表。
static int Open(sqlite3_vfs *vfs, const char *name, sqlite3_file *file,
                int flags,  int *oflags)
{
  // 文件接口使用版本一，读写、同步和锁操作均由本表分派。
  static const sqlite3_io_methods io = {
    1,                        /* iVersion */
    Close,                    /* xClose */
    Read,                     /* xRead */
    Write,                    /* xWrite */
    Truncate,                 /* xTruncate */
    Sync,                     /* xSync */
    FileSize,                 /* xFileSize */
    Lock,                     /* xLock */
    Unlock,                   /* xUnlock */
    CheckReservedLock,        /* xCheckReservedLock */
    FileControl,              /* xFileControl */
    SectorSize,               /* xSectorSize */
    DeviceCharacteristics     /* xDeviceCharacteristics */
  };

  auto start = ceph::coarse_mono_clock::now();
  // 创建和打开首对象共用一次刷新映射的重试机会。
  bool gotmap = false;
  // 固定本次打开所用的连接，重试仍使用这份引用。
  auto [cct, cluster] = getdata(vfs).get_cluster();

  /* we are not going to create temporary files */
  // 无名临时文件没有可映射的对象前缀。
  if (name == NULL) {
    dv(-1) << " cannot open temporary database" << dendl;
    return SQLITE_CANTOPEN;
  }
  auto path = std::string_view(name);
  // 内存数据库路径不能交给这个对象存储后端。
  if (path == ":memory:") {
    dv(-1) << " cannot open temporary database" << dendl;
    return SQLITE_IOERR;
  }

  dv(5) << path << " flags=" << std::hex << flags << dendl;

  // 在 SQLite 提供的内存上原地初始化 C++ 成员。
  auto f = new (file)cephsqlite_file();
  // 保存所属 VFS，后续文件回调通过它找到共享连接。
  f->vfs = vfs;
  // 此处依赖 FullPathname 已校验输入，失败会触发断言。
  if (!parsepath(path, &f->loc)) {
    ceph_assert(0); /* xFullPathname validates! */
  }
  // 保留打开标志，创建分支按其中的创建位决定。
  f->flags = flags;

enoent_retry:
  // 首次打开和刷新映射后的重试都重新绑定条带实例。
  if (int rc = makestriper(vfs, cct, cluster, f->loc, &f->io); rc < 0) {
    // 绑定失败时显式销毁已构造的文件成员。
    f->~cephsqlite_file();
    dv(-1) << "cannot open striper" << dendl;
    return SQLITE_IOERR;
  }

  // 只有允许创建时才尝试初始化首对象。
  if (flags & SQLITE_OPEN_CREATE) {
    dv(10) << "OPEN_CREATE" << dendl;
    // 已存在的文件可继续进入打开阶段，其他错误再判断是否重试。
    if (int rc = f->io.rs->create(); rc < 0 && rc != -EEXIST) {
      // 仅首次对象缺失允许等待较新的映射。
      if (rc == -ENOENT && !gotmap) {
        /* we may have an out of date OSDMap which cancels the op in the
         * Objecter. Try to get a new one and retry. This is mostly noticable
         * in testing when pools are getting created/deleted left and right.
         */
        dv(5) << "retrying create after getting latest OSDMap" << dendl;
        // 等待后重新创建池上下文，不直接复用原条带实例。
        cluster->wait_for_latest_osdmap();
        gotmap = true;
        goto enoent_retry;
      }
      dv(5) << "file cannot be created: " << cpp_strerror(rc) << dendl;
      // 创建错误在此转换为 SQLite 错误，未走上面的显式析构分支。
      return SQLITE_IOERR;
    }
  }

  // 新建和已有文件都需要装入元数据，旧文件还可能补写属性。
  if (int rc = f->io.rs->open(); rc < 0) {
    // 创建时若已刷新过映射，打开失败就不再重复等待。
    if (rc == -ENOENT && !gotmap) {
      /* See comment above for create case. */
      dv(5) << "retrying open after getting latest OSDMap" << dendl;
      // 获取更新后的映射再从绑定步骤开始。
      cluster->wait_for_latest_osdmap();
      gotmap = true;
      goto enoent_retry;
    }
    dv(10) << "cannot open striper: " << cpp_strerror(rc) << dendl;
    // 此分支直接返回底层错误码，未安装方法表。
    return rc;
  }

  // 仅在调用方提供输出位置时回填原始打开标志。
  if (oflags) {
    *oflags = flags;
  }
  // 方法表最后才发布，至此 SQLite 可通过文件指针发起读写。
  f->base.pMethods = &io;
  auto end = ceph::coarse_mono_clock::now();
  getdata(vfs).logger->tinc(P_OP_OPEN, end-start);
  return SQLITE_OK;
}

/*
** Delete the file identified by argument path. If the dsync parameter
** is non-zero, then ensure the file-system modification to delete the
** file has been synced to disk before returning.
*/
// 为删除单独取得独占锁，流程不按 dsync 区分同步方式。
static int Delete(sqlite3_vfs* vfs, const char* path, int dsync)
{
  auto start = ceph::coarse_mono_clock::now();
  // 保持本次删除使用的连接引用直到临时文件状态销毁。
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(5) << "'" << path << "', " << dsync << dendl;

  cephsqlite_fileloc fileloc;
  // 无法解析路径时不访问存储池。
  if (!parsepath(path, &fileloc)) {
    dv(5) << "path does not parse!" << dendl;
    return SQLITE_NOTFOUND;
  }

  cephsqlite_fileio io;
  // 用独立条带实例参与同一文件的锁竞争。
  if (int rc = makestriper(vfs, cct, cluster, fileloc, &io); rc < 0) {
    dv(-1) << "cannot open striper" << dendl;
    return SQLITE_IOERR;
  }

  // 先从共享锁起步并读取文件元数据，失败按输入输出错误返回。
  if (int rc = io.rs->lock(SimpleRADOSStriper::LockLevel::Shared); rc < 0) {
    return SQLITE_IOERR;
  }
  // 删除前先占用唯一写者名额。
  if (int rc = io.rs->lock(SimpleRADOSStriper::LockLevel::Reserved); rc < 0) {
    // 预留失败也要释放已经持有的共享锁。
    if (int rc = io.rs->unlock(SimpleRADOSStriper::LockLevel::None); rc < 0) {
      dv(5) << "failed to unwind lock: " << rc << dendl;
      // 回退发现连接失效时尝试替换共享连接。
      if (rc == -EBLOCKLISTED) {
        getdata(vfs).maybe_reconnect(io.cluster);
      }
      return SQLITE_IOERR;
    }
    return SQLITE_IOERR;
  }
  // 等其他读者退出后才能删除承载主锁的首对象。
  if (int rc = io.rs->lock(SimpleRADOSStriper::LockLevel::Exclusive); rc < 0) {
    // 独占失败时连同可能保留的 Pending 一并释放。
    if (int rc = io.rs->unlock(SimpleRADOSStriper::LockLevel::None); rc < 0) {
      dv(5) << "failed to unwind lock: " << rc << dendl;
      // 清理失去租约的句柄时只尝试更新后续使用的连接。
      if (rc == -EBLOCKLISTED) {
        getdata(vfs).maybe_reconnect(io.cluster);
      }
      return SQLITE_IOERR;
    }
    return SQLITE_IOERR;
  }

  // 独占成功后清理尾部并删除首对象，失败返回删除专用错误。
  if (int rc = io.rs->remove(); rc < 0) {
    dv(5) << "= " << rc << dendl;
    return SQLITE_IOERR_DELETE;
  }

  /* No need to unlock */
  dv(5) << "= 0" << dendl;
  auto end = ceph::coarse_mono_clock::now();
  getdata(vfs).logger->tinc(P_OP_DELETE, end-start);

  // 成功时主锁随首对象一同消失。
  return SQLITE_OK;
}

/*
** Query the file-system to see if the named file exists, is readable or
** is both readable and writable.
*/
// 通过打开和查询元数据探测文件，各种访问标志共用同一路径。
static int Access(sqlite3_vfs* vfs, const char* path, int flags, int* result)
{
  auto start = ceph::coarse_mono_clock::now();
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(5) << path << " " << std::hex << flags << dendl;

  cephsqlite_fileloc fileloc;
  // 路径格式错误与合法路径下文件不存在使用不同返回码。
  if (!parsepath(path, &fileloc)) {
    dv(5) << "path does not parse!" << dendl;
    return SQLITE_NOTFOUND;
  }

  cephsqlite_fileio io;
  // 建立池上下文失败属于访问错误，不能断言文件缺失。
  if (int rc = makestriper(vfs, cct, cluster, fileloc, &io); rc < 0) {
    dv(-1) << "cannot open striper" << dendl;
    return SQLITE_IOERR;
  }

  // 打开时会检查并可能补齐旧文件属性。
  if (int rc = io.rs->open(); rc < 0) {
    // 首对象不存在是有效探测结果，返回成功并将存在标志置零。
    if (rc == -ENOENT) {
      *result = 0;
      return SQLITE_OK;
    } else {
      dv(10) << "cannot open striper: " << cpp_strerror(rc) << dendl;
      // 其他打开失败也清零结果，但同时向 SQLite 报错。
      *result = 0;
      return SQLITE_IOERR;
    }
  }

  uint64_t size = 0;
  // 将探测是否成功和文件是否存在分开交付。
  int access_rc = SQLITE_OK;
  if (int rc = should_inject_stat_error(cct.get()) ? -EIO : io.rs->stat(&size); rc < 0) {
    dv(5) << "= " << rc << " (" << cpp_strerror(rc) << ")" << dendl;
    // 失效句柄触发重连尝试，返回锁类错误。
    if (rc == -EBLOCKLISTED) {
      getdata(vfs).maybe_reconnect(cluster);
      access_rc = SQLITE_IOERR_LOCK;
    } else {
      // 普通长度查询失败按文件状态错误报告。
      access_rc = SQLITE_IOERR_FSTAT;
    }
  } else {
    dv(5) << "= 0" << dendl;
    // 查询成功就视为存在，即使文件长度为零。
    *result = 1;
  }

  auto end = ceph::coarse_mono_clock::now();
  getdata(vfs).logger->tinc(P_OP_ACCESS, end-start);
  return access_rc;
}

/* This method is only called once for each database. It provides a chance to
 * reformat the path into a canonical format.
 */
// 规范化 SQLite 文件名，去除前导斜杠并保留池的寻址方式。
static int FullPathname(sqlite3_vfs* vfs, const char* ipath, int opathlen, char* opath)
{
  auto start = ceph::coarse_mono_clock::now();
  auto path = std::string_view(ipath);
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(5) << "1: " <<  path << dendl;

  cephsqlite_fileloc fileloc;
  // 拒绝无法拆成三个位置分量的路径。
  if (!parsepath(path, &fileloc)) {
    dv(5) << "path does not parse!" << dendl;
    return SQLITE_NOTFOUND;
  }
  dv(5) << " parsed " << fileloc << dendl;

  // 即使命名空间为空也保留冒号和斜杠。
  auto p = fmt::format("{}:{}/{}", fileloc.pool, fileloc.radosns, fileloc.name);
  // 输出空间还必须容纳结尾的空字符。
  if (p.size() >= (size_t)opathlen) {
    dv(5) << "path too long!" << dendl;
    return SQLITE_CANTOPEN;
  }
  // 长度检查通过后才复制完整路径。
  strcpy(opath, p.c_str());
  dv(5) << " output " << p << dendl;

  auto end = ceph::coarse_mono_clock::now();
  getdata(vfs).logger->tinc(P_OP_FULLPATHNAME, end-start);
  return SQLITE_OK;
}

// 向 SQLite 的整数时间接口返回以儒略日为基准的毫秒数。
static int CurrentTime(sqlite3_vfs* vfs, sqlite3_int64* time)
{
  auto start = ceph::coarse_mono_clock::now();
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(5) << time << dendl;

  // 取当前墙钟时间，区别于统计耗时所用的单调时钟。
  auto t = ceph_clock_now();
  // 将纪元差从天换成毫秒后加到 Unix 时间上。
  *time = t.to_msec() + 2440587.5*86400000; /* julian days since 1970 converted to ms */

  auto end = ceph::coarse_mono_clock::now();
  getdata(vfs).logger->tinc(P_OP_CURRENTTIME, end-start);
  return SQLITE_OK;
}

// 按 SQLite 请求的微秒数暂停当前线程。
static int Sleep(sqlite3_vfs* vfs, int microseconds)
{
  auto start = ceph::coarse_mono_clock::now();
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(5) << microseconds << dendl;

  // 直接使用微秒时长，不套用锁等待的毫秒单位。
  std::this_thread::sleep_for(std::chrono::microseconds(microseconds));

  auto end = ceph::coarse_mono_clock::now();
  getdata(vfs).logger->tinc(P_OP_SLEEP, end-start);
  // 返回请求时长，未将调度带来的额外等待计入返回值。
  return microseconds;
}

// 由宿主在扩展初始化后提供 Ceph 上下文，可选取回客户端地址。
LIBCEPHSQLITE_API int cephsqlite_setcct(CephContext* _cct, char** ident)
{
  ldout(_cct, 1) << "cct: " << _cct << dendl;

  // 必须先由 SQLite 注入扩展接口表，才能调用其注册表函数。
  if (sqlite3_api == nullptr) {
    lderr(_cct) << "API violation: must have sqlite3 init libcephsqlite" << dendl;
    return -EINVAL;
  }

  // 查找已注册的同名 VFS 以复用其应用数据。
  auto vfs = sqlite3_vfs_find("ceph");
  // 扩展尚未登记时拒绝设置上下文。
  if (!vfs) {
    lderr(_cct) << "API violation: must have sqlite3 init libcephsqlite" << dendl;
    return -EINVAL;
  }

  auto& appd = getdata(vfs);
  // 在共享连接互斥量内绑定宿主配置并建立连接。
  if (int rc = appd.open(_cct); rc < 0) {
    return rc;
  }

  // 取得已发布连接的引用后再提取地址。
  auto [cct, cluster] = appd.get_cluster();

  auto s = cluster->get_addrs();
  // 只有请求身份信息时才复制字符串，副本由调用方释放。
  if (ident) {
    *ident = strdup(s.c_str());
  }

  ldout(cct, 1) << "complete" << dendl;

  return 0;
}

static void f_perf(sqlite3_context* ctx, int argc, sqlite3_value** argv)
{
  auto vfs = (sqlite3_vfs*)sqlite3_user_data(ctx);
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(10) << dendl;
  auto&& appd = getdata(vfs);
  JSONFormatter f(false);
  f.open_object_section("ceph_perf");
  appd.logger->dump_formatted(&f, false, select_labeled_t::unlabeled);
  appd.striper_logger->dump_formatted(&f, false, select_labeled_t::unlabeled);
  f.close_section();
  {
    CachedStackStringStream css;
    f.flush(*css);
    auto sv = css->strv();
    dv(20) << " = " << sv << dendl;
    sqlite3_result_text(ctx, sv.data(), sv.size(), SQLITE_TRANSIENT);
  }
}

static void f_status(sqlite3_context* ctx, int argc, sqlite3_value** argv)
{
  auto vfs = (sqlite3_vfs*)sqlite3_user_data(ctx);
  auto [cct, cluster] = getdata(vfs).get_cluster();
  dv(10) << dendl;
  JSONFormatter f(false);
  f.open_object_section("ceph_status");
  f.dump_int("id", cluster->get_instance_id());
  f.dump_string("addr", cluster->get_addrs());
  f.close_section();
  {
    CachedStackStringStream css;
    f.flush(*css);
    auto sv = css->strv();
    dv(20) << " = " << sv << dendl;
    sqlite3_result_text(ctx, sv.data(), sv.size(), SQLITE_TRANSIENT);
  }
}

static int autoreg(sqlite3* db, char** err, const struct sqlite3_api_routines* thunk)
{
  auto vfs = sqlite3_vfs_find("ceph");
  if (!vfs) {
    ceph_abort("ceph vfs not found");
  }

  if (int rc = sqlite3_create_function(db, "ceph_perf", 0, SQLITE_UTF8, vfs, f_perf, nullptr, nullptr); rc) {
    return rc;
  }

  if (int rc = sqlite3_create_function(db, "ceph_status", 0, SQLITE_UTF8, vfs, f_status, nullptr, nullptr); rc) {
    return rc;
  }

  return SQLITE_OK;
}

/* You may wonder why we have an atexit handler? After all, atexit/exit creates
 * a mess for multithreaded programs. Well, sqlite3 does not have an API for
 * orderly removal of extensions. And, in fact, any API we might make
 * unofficially (such as "sqlite3_cephsqlite_fini") would potentially race with
 * other threads interacting with sqlite3 + the "ceph" VFS. There is a method
 * for removing a VFS but it's not called by sqlite3 in any error scenario and
 * there is no mechanism within sqlite3 to tell a VFS to unregister itself.
 *
 * This all would be mostly okay if /bin/sqlite3 did not call exit(3), but it
 * does. (This occurs only for the sqlite3 binary, not when used as a library.)
 * exit(3) calls destructors on all static-duration structures for the program.
 * This breaks any outstanding threads created by the librados handle in all
 * sorts of fantastic ways from C++ exceptions to memory faults.  In general,
 * Ceph libraries are not tolerant of exit(3) (_exit(3) is okay!). Applications
 * must clean up after themselves or _exit(3).
 *
 * So, we have an atexit handler for libcephsqlite. This simply shuts down the
 * RADOS handle. We can be assured that this occurs before any ceph library
 * static-duration structures are destructed due to ordering guarantees by
 * exit(3). Generally, we only see this called when the VFS is used by
 * /bin/sqlite3 and only during sqlite3 error scenarios (like I/O errors
 * arrising from blocklisting).
 */

// 在进程退出清理阶段释放 VFS 持有的应用数据。
static void cephsqlite_atexit()
{
  // 仅在还能找到已注册的后端时访问共享数据。
  if (auto vfs = sqlite3_vfs_find("ceph"); vfs) {
    // 应用数据已清除时跳过，避免重复销毁。
    if (vfs->pAppData) {
      auto&& appd = getdata(vfs);
      // 触发应用数据析构以放下共享连接引用。
      delete &appd;
      // 清除注册结构中的旧指针。
      vfs->pAppData = nullptr;
    }
  }
}

// 安装 SQLite 扩展接口并注册名为 ceph 的文件系统。
LIBCEPHSQLITE_API int sqlite3_cephsqlite_init(sqlite3* db, char** err, const sqlite3_api_routines* api)
{
  // 先保存 SQLite 传来的接口表，后续调用通过它分派。
  SQLITE_EXTENSION_INIT2(api);

  // 重复初始化时复用现有 VFS 和连接管理对象。
  auto vfs = sqlite3_vfs_find("ceph");
  if (!vfs) {
    // 清零未实现的回调槽位，再填入支持的接口。
    vfs = (sqlite3_vfs*) calloc(1, sizeof(sqlite3_vfs));
    // 应用数据先创建，集群连接可等宿主设置或首次获取时建立。
    auto appd = new cephsqlite_appdata;
    // 版本二提供整数毫秒时间回调。
    vfs->iVersion = 2;
    // SQLite 据此为每个文件预留原地构造所需的完整空间。
    vfs->szOsFile = sizeof(struct cephsqlite_file);
    // 声明路径上限，实际复制还要检查调用方缓冲区。
    vfs->mxPathname = 4096;
    vfs->zName = "ceph";
    // 后续各文件回调经所属 VFS 共享这份应用数据。
    vfs->pAppData = appd;
    // 路径级操作在此注册，文件级方法表由 Open 成功后安装。
    vfs->xOpen = Open;
    vfs->xDelete = Delete;
    vfs->xAccess = Access;
    vfs->xSleep = Sleep;
    vfs->xFullPathname = FullPathname;
    vfs->xCurrentTimeInt64 = CurrentTime;
    // 第二个参数为零，保留 SQLite 原来的默认文件系统。
    if (int rc = sqlite3_vfs_register(vfs, 0); rc) {
      // 注册失败时按各自的分配方式释放两份尚未发布的对象。
      delete appd;
      free(vfs);
      return rc;
    }
  }

  if (int rc = sqlite3_auto_extension((void(*)(void))autoreg); rc) {
    return rc;
  }
  if (int rc = autoreg(db, err, api); rc) {
    return rc;
  }

  // 请求 SQLite 保持扩展加载，使已登记的函数指针持续有效。
  return SQLITE_OK_LOAD_PERMANENTLY;
}
