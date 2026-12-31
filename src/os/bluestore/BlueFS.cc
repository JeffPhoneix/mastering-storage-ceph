// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <asm-generic/errno-base.h>
#include <chrono>
#include <fmt/compile.h>
#include "boost/algorithm/string.hpp" 
#include "bluestore_common.h"
#include "BlueFS.h"

#include "common/Clock.h" // for ceph_clock_now()
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "common/perf_counters.h"
#include "Allocator.h"
#include "include/buffer_fwd.h"
#include "include/ceph_assert.h"
#include "include/intarith.h"
#include "include/stringify.h"
#include "common/admin_socket.h"
#include "os/bluestore/bluefs_types.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#include <shared_mutex> // for std::shared_lock

#define dout_context cct
#define dout_subsys ceph_subsys_bluefs
#undef dout_prefix
#define dout_prefix *_dout << "bluefs "
using TOPNSPC::common::cmd_getval;

using std::byte;
using std::list;
using std::map;
using std::ostream;
using std::set;
using std::string;
using std::to_string;
using std::vector;
using std::chrono::seconds;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;


MEMPOOL_DEFINE_OBJECT_FACTORY(BlueFS::File, bluefs_file, bluefs);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueFS::Dir, bluefs_dir, bluefs);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueFS::FileWriter, bluefs_file_writer, bluefs_file_writer);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueFS::FileReaderBuffer,
			      bluefs_file_reader_buffer, bluefs_file_reader);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueFS::FileReader, bluefs_file_reader, bluefs_file_reader);
MEMPOOL_DEFINE_OBJECT_FACTORY(BlueFS::FileLock, bluefs_file_lock, bluefs);

// 日志盘丢弃完成后，按注册时传入的实例找回对应分配器。
static void wal_discard_cb(void *priv, void* priv2) {
  BlueFS *bluefs = static_cast<BlueFS*>(priv);
  // 第二个参数是本批处理完的物理区间集合，只在回调中借用。
  interval_set<uint64_t> *tmp = static_cast<interval_set<uint64_t>*>(priv2);
  bluefs->handle_discard(BlueFS::BDEV_WAL, *tmp);
}

// 将数据库盘完成的区间交给统一回收路径，保留设备身份。
static void db_discard_cb(void *priv, void* priv2) {
  BlueFS *bluefs = static_cast<BlueFS*>(priv);
  interval_set<uint64_t> *tmp = static_cast<interval_set<uint64_t>*>(priv2);
  bluefs->handle_discard(BlueFS::BDEV_DB, *tmp);
}

// 慢盘回调带回原槽位，只有该槽位使用共享分配器时才冲减共享用量。
static void slow_discard_cb(void *priv, void* priv2) {
  BlueFS *bluefs = static_cast<BlueFS*>(priv);
  interval_set<uint64_t> *tmp = static_cast<interval_set<uint64_t>*>(priv2);
  bluefs->handle_discard(BlueFS::BDEV_SLOW, *tmp);
}

class BlueFS::SocketHook : public AdminSocketHook {
  BlueFS* bluefs;
public:
  static BlueFS::SocketHook* create(BlueFS* bluefs)
  {
    BlueFS::SocketHook* hook = nullptr;
    AdminSocket* admin_socket = bluefs->cct->get_admin_socket();
    if (admin_socket) {
      hook = new BlueFS::SocketHook(bluefs);
      int r = admin_socket->register_command("bluestore bluefs device info "
                                             "name=alloc_size,type=CephInt,req=false",
                                             hook,
                                             "Shows space report for bluefs devices. "
                                             "This also includes an estimation for space "
                                             "available to bluefs at main device. "
                                             "alloc_size, if set, specifies the custom bluefs "
                                             "allocation unit size for the estimation above.");
      if (r != 0) {
        ldout(bluefs->cct, 1) << __func__ << " cannot register SocketHook" << dendl;
        delete hook;
        hook = nullptr;
      } else {
        r = admin_socket->register_command("bluefs stats",
                                           hook,
                                           "Dump internal statistics for bluefs."
                                           "");
        ceph_assert(r == 0);
        r = admin_socket->register_command("bluefs stats reset",
                                           hook,
                                           "Reset maximum historical value for bluefs statistics."
                                           "");
        ceph_assert(r == 0);
	r = admin_socket->register_command("bluefs files list", hook,
					   "print files in bluefs");
	ceph_assert(r == 0);
	r = admin_socket->register_command("bluefs debug_inject_read_zeros", hook,
					   "Injects 8K zeros into next BlueFS read. Debug only.");
	ceph_assert(r == 0);
        r = admin_socket->register_command("bluefs spillover cleaner stats", hook,
              "Show spillover cleaner thread stats");
        ceph_assert(r == 0);
      }
    }
    return hook;
  }

  ~SocketHook() {
    AdminSocket* admin_socket = bluefs->cct->get_admin_socket();
    admin_socket->unregister_commands(this);
  }
private:
  SocketHook(BlueFS* bluefs) :
    bluefs(bluefs) {}
  int call(std::string_view command, const cmdmap_t& cmdmap,
	   const bufferlist&,
	   Formatter *f,
	   std::ostream& errss,
	   bufferlist& out) override {
    if (command == "bluestore bluefs device info") {
      int64_t alloc_size = 0;
      cmd_getval(cmdmap, "alloc_size", alloc_size);
      if ((alloc_size & (alloc_size - 1)) != 0) {
	errss << "Invalid allocation size:'" << alloc_size << std::endl;
	return -EINVAL;
      }
      if (alloc_size == 0)
	alloc_size = bluefs->cct->_conf->bluefs_shared_alloc_size;
      f->open_object_section("bluefs_device_info");
      for (unsigned dev = BDEV_WAL; dev <= BDEV_SLOW; dev++) {
	if (bluefs->bdev[dev]) {
	  f->open_object_section("dev");
	  f->dump_string("device", bluefs->get_device_name(dev));
	  ceph_assert(bluefs->alloc[dev]);
          auto total = bluefs->get_block_device_size(dev);
          auto free = bluefs->get_free(dev);
          auto used = bluefs->get_used(dev);

          f->dump_int("total", total);
          f->dump_int("free", free);
          f->dump_int("bluefs_used", used);
          if (bluefs->is_shared_alloc(dev)) {
            uint64_t avail = bluefs->probe_alloc_avail(dev, alloc_size);
            f->dump_int("bluefs max available", avail);
          }
          f->close_section();
        }
      }

      f->close_section();
    } else if (command == "bluefs stats") {
      std::stringstream ss;
      bluefs->dump_block_extents(ss);
      bluefs->dump_volume_selector(ss);
      out.append(ss);
    } else if (command == "bluefs stats reset") {
      std::stringstream ss;
      bluefs->reset_volume_selector(ss);
      out.append(ss);
    } else if (command == "bluefs files list") {
      const char* devnames[3] = {"wal","db","slow"};
      std::lock_guard l(bluefs->nodes.lock);
      f->open_array_section("files");
      for (auto &d : bluefs->nodes.dir_map) {
        std::string dir = d.first;
        for (auto &r : d.second->file_map) {
          f->open_object_section("file");
          f->dump_int("ino", r.second->fnode.ino);
          f->dump_string("name", (dir + "/" + r.first).c_str());
          std::vector<size_t> sizes;
          sizes.resize(bluefs->bdev.size());
          for(auto& i : r.second->fnode.extents) {
            sizes[i.bdev] += i.length;
          }
          for (size_t i = 0; i < sizes.size(); i++) {
            if (sizes[i]>0) {
	      if (i < sizeof(devnames) / sizeof(*devnames))
		f->dump_int(devnames[i], sizes[i]);
	      else
		f->dump_int(("dev-"+to_string(i)).c_str(), sizes[i]);
	    }
          }
          f->dump_int("size", r.second->fnode.size);
          std::stringstream ss;
          ss << r.second->fnode.mtime;
          f->dump_string("mtime", ss.str());
          f->close_section();
        }
      }
      f->close_section();
      f->flush(out);
    } else if (command == "bluefs debug_inject_read_zeros") {
      bluefs->inject_read_zeros++;
    } else if (command == "bluefs spillover cleaner stats") {
      bluefs->dump_spillover_cleaner_stats(f);
    } else {
      errss << "Invalid command" << std::endl;
      return -ENOSYS;
    }
    return 0;
  }
};

// 按设备槽位配套保存块设备、读上下文、分配器和分配粒度。
BlueFS::BlueFS(CephContext* cct)
  : cct(cct),
    bdev(MAX_BDEV),
    ioc(MAX_BDEV),
    alloc(MAX_BDEV),
    alloc_size(MAX_BDEV, 0),
    locked_alloc(MAX_BDEV),
    spillover_cleaner_thread(this)
{
  // 每台设备单独积累待释放区间，同一偏移在不同设备上代表不同空间。
  dirty.pending_release.resize(MAX_BDEV);
  // 回调按设备身份把完成丢弃的区间交还对应分配器。
  discard_cb[BDEV_WAL] = wal_discard_cb;
  discard_cb[BDEV_DB] = db_discard_cb;
  discard_cb[BDEV_SLOW] = slow_discard_cb;
  asok_hook = SocketHook::create(this);
}

// 销毁实例前先等待读上下文中的在途请求，再关闭设备并释放上下文。
BlueFS::~BlueFS()
{
  delete asok_hook;
  // 遍历全部槽位，未接入的设备没有上下文可等。
  for (auto p : ioc) {
    if (p)
      p->aio_wait();
  }
  // 设备关闭后才销毁对象，保留上下文直到所有设备退出。
  for (auto p : bdev) {
    if (p) {
      p->close();
      delete p;
    }
  }
  for (auto p : ioc) {
    delete p;
  }
}

void BlueFS::_init_logger()
{
  PerfCountersBuilder b(cct, "bluefs",
                        l_bluefs_first, l_bluefs_last);
  b.add_u64(l_bluefs_db_total_bytes, "db_total_bytes",
	    "Total bytes (main db device)",
	    "b", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluefs_db_used_bytes, "db_used_bytes",
	    "Used bytes (main db device)",
	    "u", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluefs_wal_total_bytes, "wal_total_bytes",
	    "Total bytes (wal device)",
	    "walb", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluefs_wal_used_bytes, "wal_used_bytes",
	    "Used bytes (wal device)",
	    "walu", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluefs_slow_total_bytes, "slow_total_bytes",
	    "Total bytes (slow device)",
	    "slob", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluefs_slow_used_bytes, "slow_used_bytes",
	    "Used bytes (slow device)",
	    "slou", PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64(l_bluefs_meta_ratio, "meta_ratio_micros",
	    "Actual metadata/userdata ratio * 1e3",
	    "mera", PerfCountersBuilder::PRIO_INTERESTING);
  b.add_u64(l_bluefs_num_files, "num_files", "File count",
	    "f", PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64(l_bluefs_log_bytes, "log_bytes", "Size of the metadata log",
	    "jlen", PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_log_compactions, "log_compactions",
		    "Compactions of the metadata log");
  b.add_u64_counter(l_bluefs_log_write_count, "log_write_count",
		    "Write op count to the metadata log");
  b.add_u64_counter(l_bluefs_logged_bytes, "logged_bytes",
		    "Bytes written to the metadata log",
		    "j",
		    PerfCountersBuilder::PRIO_CRITICAL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_files_written_wal, "files_written_wal",
		    "Files written to WAL");
  b.add_u64_counter(l_bluefs_files_written_sst, "files_written_sst",
		    "Files written to SSTs");
  b.add_u64_counter(l_bluefs_write_count_wal, "write_count_wal",
		    "Write op count to WAL");
  b.add_u64_counter(l_bluefs_write_count_sst, "write_count_sst",
		    "Write op count to SSTs");
  b.add_u64_counter(l_bluefs_bytes_written_wal, "bytes_written_wal",
		    "Bytes written to WAL",
		    "walb",
		    PerfCountersBuilder::PRIO_CRITICAL);
  b.add_u64_counter(l_bluefs_bytes_written_sst, "bytes_written_sst",
		    "Bytes written to SSTs",
		    "sstb",
		    PerfCountersBuilder::PRIO_CRITICAL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_bytes_written_slow, "bytes_written_slow",
		    "Bytes written to WAL/SSTs at slow device",
		    "slwb",
		    PerfCountersBuilder::PRIO_CRITICAL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_max_bytes_wal, "max_bytes_wal",
		    "Maximum bytes allocated from WAL",
		    "mxwb",
		    PerfCountersBuilder::PRIO_INTERESTING,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_max_bytes_db, "max_bytes_db",
		    "Maximum bytes allocated from DB",
		    "mxdb",
		    PerfCountersBuilder::PRIO_INTERESTING,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_max_bytes_slow, "max_bytes_slow",
		    "Maximum bytes allocated from SLOW",
		    "mxwb",
		    PerfCountersBuilder::PRIO_INTERESTING,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_slow_alloc_unit, "alloc_unit_slow",
		    "Allocation unit size (in bytes) for primary/shared device",
		    "ausb",
		    PerfCountersBuilder::PRIO_CRITICAL,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_db_alloc_unit, "alloc_unit_db",
		    "Allocation unit size (in bytes) for standalone DB device",
		    "audb",
		    PerfCountersBuilder::PRIO_CRITICAL,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_wal_alloc_unit, "alloc_unit_wal",
		    "Allocation unit size (in bytes) for standalone WAL device",
		    "auwb",
		    PerfCountersBuilder::PRIO_CRITICAL,
		    unit_t(UNIT_BYTES));
  b.add_time_avg   (l_bluefs_read_random_lat, "read_random_lat",
                    "Average bluefs read_random latency",
                    "rdrt",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_u64_counter(l_bluefs_read_random_count, "read_random_count",
		    "random read requests processed",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_read_random_bytes, "read_random_bytes",
		    "Bytes requested in random read mode",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_random_disk_count, "read_random_disk_count",
		    "random reads requests going to disk",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_read_random_disk_bytes, "read_random_disk_bytes",
		    "Bytes read from disk in random read mode",
		    "rrb",
		    PerfCountersBuilder::PRIO_INTERESTING,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_random_disk_bytes_wal, "read_random_disk_bytes_wal",
		    "random reads requests going to WAL disk",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_random_disk_bytes_db, "read_random_disk_bytes_db",
		    "random reads requests going to DB disk",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_random_disk_bytes_slow, "read_random_disk_bytes_slow",
		    "random reads requests going to main disk",
		    "rrsb",
		    PerfCountersBuilder::PRIO_INTERESTING,
		    unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_random_buffer_count, "read_random_buffer_count",
		    "random read requests processed using prefetch buffer",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_read_random_buffer_bytes, "read_random_buffer_bytes",
		    "Bytes read from prefetch buffer in random read mode",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_time_avg   (l_bluefs_read_lat, "read_lat",
                    "Average bluefs read latency",
                    "rd_t",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_u64_counter(l_bluefs_read_count, "read_count",
		    "buffered read requests processed",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_read_bytes, "read_bytes",
		    "Bytes requested in buffered read mode",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_disk_count, "read_disk_count",
		    "buffered reads requests going to disk",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_read_disk_bytes, "read_disk_bytes",
		    "Bytes read in buffered mode from disk",
		    "rb",
		    PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_disk_bytes_wal, "read_disk_bytes_wal",
		    "reads requests going to WAL disk",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_disk_bytes_db, "read_disk_bytes_db",
		    "reads requests going to DB disk",
		    NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_disk_bytes_slow, "read_disk_bytes_slow",
		    "reads requests going to main disk",
		    "rsb",
		    PerfCountersBuilder::PRIO_INTERESTING, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_read_prefetch_count, "read_prefetch_count",
		    "prefetch read requests processed",
		     NULL,
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_read_prefetch_bytes, "read_prefetch_bytes",
		    "Bytes requested in prefetch read mode",
		     NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_u64_counter(l_bluefs_write_count, "write_count",
		    "Write requests processed");
  b.add_u64_counter(l_bluefs_write_disk_count, "write_disk_count",
		    "Write requests sent to disk");
  b.add_u64_counter(l_bluefs_write_bytes, "write_bytes",
		    "Bytes written", NULL,
		    PerfCountersBuilder::PRIO_USEFUL, unit_t(UNIT_BYTES));
  b.add_time_avg   (l_bluefs_compaction_lat, "compact_lat",
                    "Average bluefs log compaction latency",
                    "c__t",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg   (l_bluefs_compaction_lock_lat, "compact_lock_lat",
                    "Average lock duration while compacting bluefs log",
                    "c_lt",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg   (l_bluefs_fsync_lat, "fsync_lat",
                    "Average bluefs fsync latency",
                    "fs_t",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg   (l_bluefs_flush_lat, "flush_lat",
                    "Average bluefs flush latency",
                    "fl_t",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg   (l_bluefs_unlink_lat, "unlink_lat",
                    "Average bluefs unlink latency",
                    "unlt",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_time_avg   (l_bluefs_truncate_lat, "truncate_lat",
                    "Average bluefs truncate latency",
                    "trnt",
                    PerfCountersBuilder::PRIO_INTERESTING);
  b.add_u64_counter(l_bluefs_alloc_shared_dev_fallbacks, "alloc_slow_fallback",
		    "Amount of allocations that required fallback to "
                    " slow/shared device",
		     "asdf",
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64_counter(l_bluefs_alloc_shared_size_fallbacks, "alloc_slow_size_fallback",
		    "Amount of allocations that required fallback to shared device's "
                    "regular unit size",
		     "assf",
		    PerfCountersBuilder::PRIO_USEFUL);
  b.add_u64(l_bluefs_read_zeros_candidate, "read_zeros_candidate",
	    "How many times bluefs read found page with all 0s");
  b.add_u64(l_bluefs_read_zeros_errors, "read_zeros_errors",
	    "How many times bluefs read found transient page with all 0s");
  b.add_time_avg(l_bluefs_wal_alloc_lat, "wal_alloc_lat",
                "Average bluefs wal allocate latency",
                "bwal",
                PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluefs_db_alloc_lat, "db_alloc_lat",
                "Average bluefs db allocate latency",
                "bdal",
                PerfCountersBuilder::PRIO_USEFUL);
  b.add_time_avg(l_bluefs_slow_alloc_lat, "slow_alloc_lat",
                "Average allocation latency for primary/shared device",
                "bsal",
                PerfCountersBuilder::PRIO_USEFUL);

  logger = b.create_perf_counters();
  cct->get_perfcounters_collection()->add(logger);
}

void BlueFS::_shutdown_logger()
{
  cct->get_perfcounters_collection()->remove(logger);
  delete logger;
  logger = nullptr;
}

void BlueFS::_update_logger_stats()
{
  if (alloc[BDEV_WAL]) {
    logger->set(l_bluefs_wal_total_bytes, _get_block_device_size(BDEV_WAL));
    logger->set(l_bluefs_wal_used_bytes, _get_used(BDEV_WAL));
  }
  if (alloc[BDEV_DB]) {
    logger->set(l_bluefs_db_total_bytes, _get_block_device_size(BDEV_DB));
    logger->set(l_bluefs_db_used_bytes, _get_used(BDEV_DB));
  }
  if (alloc[BDEV_SLOW]) {
    logger->set(l_bluefs_slow_total_bytes, _get_block_device_size(BDEV_SLOW));
    logger->set(l_bluefs_slow_used_bytes, _get_used(BDEV_SLOW));
  }
  double r = 0.0;
  int64_t in_data = 0;
  int64_t in_meta = 0;
  in_data = get_used_non_bluefs();
  in_meta = _get_used(BDEV_SLOW) + _get_used(BDEV_DB) + _get_used(BDEV_WAL);
  if (in_data > 0) {
    dout(10) << __func__ << " got meta ratio parameters, "
            << "data: " << in_data << ", meta: " << in_meta
            << dendl;
    r = double(in_meta) / double(in_data);
  } else {
    dout(5) << __func__ << " got weird meta ratio parameters, "
            << "data: " << in_data << ", meta: " << in_meta
            << dendl;
  }
  logger->set(l_bluefs_meta_ratio, r * 1000);
}

// 打开指定角色的块设备，可借用 BlueStore 提供的共享分配器。
int BlueFS::add_block_device(unsigned id, const string& path, bool trim,
                             bluefs_shared_alloc_context_t* _shared_alloc)
{
  string dev_name;
  // 迁移期间的新设备沿用其最终角色的设备名。
  switch(id) {
    case BDEV_WAL:
    case BDEV_NEWWAL:
      dev_name = "wal";
      break;
    case BDEV_DB:
    case BDEV_NEWDB:
      dev_name = "db";
      break;
    case BDEV_SLOW:
      dev_name = "slow";
      break;
    default:
      ceph_assert(false);
  }
  dout(10) << __func__ << " bdev " << id << " path " << path << " "
           << dendl;
  ceph_assert(id < bdev.size());
  // 同一槽位只能接入一次，避免覆盖仍有请求的设备。
  ceph_assert(bdev[id] == NULL);
  // 把当前实例作为丢弃完成回调的参数传给设备。
  BlockDevice *b = BlockDevice::create(cct, path, NULL, NULL,
				       discard_cb[id], static_cast<void*>(this), dev_name.c_str());
  if (_shared_alloc) {
    // 共享设备还由 BlueStore 打开，这次打开不再要求独占。
    b->set_no_exclusive_lock();
  }
  int r = b->open(path);
  // 打开失败时尚未发布设备指针，销毁临时对象并传回错误码。
  if (r < 0) {
    delete b;
    return r;
  }
  // 仅在调用方要求清空时尝试丢弃整盘，范围以字节计。
  if (trim) {
    interval_set<uint64_t> whole_device;
    whole_device.insert(0, b->get_size());
    dout(5) << __func__ << " trimming device:" << path << dendl;
    // 以同步方式强制尝试丢弃，不能把整盘范围交给常规异步释放回调。
    b->try_discard(whole_device, false, true);
    dout(5) << __func__ << " trimmed device:" << path << dendl;
  }

  dout(1) << __func__ << " bdev " << id << " path " << path
	  << " size " << byte_u_t(b->get_size()) << dendl;
  // 打开成功后才建立按设备复用的读上下文。
  bdev[id] = b;
  ioc[id] = new IOContext(cct, NULL);
  if (_shared_alloc) {
    // 一个实例只记录一个共享槽位，分配器仍归外部所有。
    ceph_assert(!shared_alloc);
    shared_alloc = _shared_alloc;
    alloc[id] = shared_alloc->a;
    shared_alloc_id = id;
  }
  return 0;
}

// 只对已接入的设备查询标签支持能力。
bool BlueFS::bdev_support_label(unsigned id)
{
  ceph_assert(id < bdev.size());
  ceph_assert(bdev[id]);
  return bdev[id]->supported_bdev_label();
}

// 返回借用的设备指针，越界和空槽位都返回空指针。
BlockDevice* BlueFS::get_block_device(unsigned id) const
{
  if (id < bdev.size() && bdev[id])
    return bdev[id];
  return nullptr;
}

// 设备通知丢弃完成后，才允许分配器复用这些物理区间。
void BlueFS::handle_discard(unsigned id, interval_set<uint64_t>& to_release)
{
  dout(10) << __func__ << " bdev " << id << dendl;
  ceph_assert(alloc[id]);
  alloc[id]->release(to_release);
  // 共享盘还要按归还的总字节数冲减 BlueFS 占用。
  if (is_shared_alloc(id)) {
    shared_alloc->bluefs_used -= to_release.size();
  }
}

// 汇总各槽位中归属于 BlueFS 的占用字节数。
uint64_t BlueFS::get_used()
{
  uint64_t used = 0;
  for (unsigned id = 0; id < MAX_BDEV; ++id) {
    used += _get_used(id);
  }
  return used;
}

// 从共享盘总占用中扣除 BlueFS 的份额，得到其他用途的占用。
int64_t BlueFS::get_used_non_bluefs()
{
  uint64_t ret = 0;
  // 没有可用的共享分配器时保留零值。
  if (shared_alloc_id > 0 && shared_alloc && shared_alloc->a) {
    ret = (int64_t)_get_block_device_size(shared_alloc_id) -
          shared_alloc->a->get_free() -
          shared_alloc->bluefs_used;
  }
  return ret;
}

// 区分共享盘的单独记账与专用盘的容量差额。
uint64_t BlueFS::_get_used(unsigned id) const
{
  uint64_t used = 0;
  // 未初始化的槽位不贡献占用。
  if (!alloc[id])
     return 0;

  // 共享分配器的空闲量同时受 BlueStore 对象数据影响。
  if (is_shared_alloc(id)) {
    used = shared_alloc->bluefs_used;
  } else {
    used = _get_block_device_size(id) - alloc[id]->get_free();
  }
  return used;
}

// 检查设备下标后查询该槽位的 BlueFS 用量。
uint64_t BlueFS::get_used(unsigned id)
{
  ceph_assert(id < alloc.size());
  return _get_used(id);
}

// 以零容量表示未接入的设备，供选盘策略计算各层容量。
uint64_t BlueFS::_get_block_device_size(unsigned id) const
{
  ceph_assert(id < bdev.size());
  return bdev[id] ? bdev[id]->get_size() : 0;
}

// 返回设备报告的总字节数，包含保留区。
uint64_t BlueFS::get_block_device_size(unsigned id)
{
  return _get_block_device_size(id);
}

// 读取整个分配器的空闲量，调用方须确保该槽位已初始化。
uint64_t BlueFS::get_free(unsigned id)
{
  ceph_assert(id < alloc.size());
  return alloc[id]->get_free();
}

// 计算按设备角色必须跳过的盘头字节数。
uint64_t BlueFS::_get_minimal_reserved(unsigned id) const
{
  uint64_t reserved = 0;
  switch(id) {
    case BDEV_WAL:
    case BDEV_NEWWAL:
      // 日志盘为设备标签留位。
      reserved = BDEV_LABEL_BLOCK_SIZE;
      break;
    case BDEV_DB:
    case BDEV_NEWDB:
      // 数据库盘还要容纳 BlueFS 超级块。
      reserved = SUPER_RESERVED;
      break;
    case BDEV_SLOW:
      reserved = 0;
      break;
    default:
      ceph_assert(false);
  }
  return reserved;
}

// 专用盘把对齐损耗也算入保留量，共享盘由外部管理保留区。
uint64_t BlueFS::get_full_reserved(unsigned id)
{
  if (!is_shared_alloc(id)) {
    return locked_alloc[id].head_length + locked_alloc[id].tail_length +
      _get_minimal_reserved(id);
  }
  return 0;
}

void BlueFS::dump_perf_counters(Formatter *f)
{
  f->open_object_section("bluefs_perf_counters");
  logger->dump_formatted(f, false, select_labeled_t::unlabeled);
  f->close_section();
}

void BlueFS::dump_block_extents(ostream& out)
{
  for (unsigned i = 0; i < MAX_BDEV; ++i) {
    if (!bdev[i] || !alloc[i]) {
      continue;
    }
    auto total = get_block_device_size(i);
    auto free = get_free(i);
    if (i != shared_alloc_id) {
      out << i << " : device size 0x" << std::hex << total
            << "(" << byte_u_t(total) << ")"
          << " : using 0x" << total - free
            << "(" << byte_u_t(total - free) << ")"
          << std::dec << std::endl;
    } else {
      auto bluefs_used = get_used(i);
      auto non_bluefs_used = get_used_non_bluefs();
      out << i << " : device size 0x" << std::hex << total
            << "(" << byte_u_t(total) << ")"
          << " : using 0x" << total - free
            << "(" << byte_u_t(total - free) << ")"
          << " : bluefs used 0x" << bluefs_used
            << "(" << byte_u_t(bluefs_used) << ")"
          << " : non-bluefs used 0x" << non_bluefs_used
            << "(" << byte_u_t(non_bluefs_used) << ")"
          << std::dec << std::endl;
    }
  }
}

// 按设备枚举文件映射中的物理起点和字节长度。
void BlueFS::foreach_block_extents(
  unsigned id,
  std::function<void(uint64_t, uint32_t)> fn)
{
  // 持有节点锁稳定文件表，回调也在这把锁内运行。
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " bdev " << id << dendl;
  ceph_assert(id < alloc.size());
  for (auto& p : nodes.file_map) {
    for (auto& q : p.second->fnode.extents) {
      // 文件的各段可能跨盘，只交付指定设备上的区间。
      if (q.bdev == id) {
        fn(q.offset, q.length);
      }
    }
  }
}

// 建立首条文件系统日志，再把定位它所需的映射写入超级块。
int BlueFS::mkfs(uuid_d osd_uuid, const bluefs_layout_t& layout)
{
  dout(1) << __func__
	  << " osd_uuid " << osd_uuid
	  << dendl;

  // set volume selector if not provided before/outside
  // 未注入选盘策略时，用各设备容量的九成五初始化默认策略。
  if (vselector == nullptr) {
    vselector.reset(
      new OriginalVolumeSelector(
        _get_block_device_size(BlueFS::BDEV_WAL) * 95 / 100,
        _get_block_device_size(BlueFS::BDEV_DB) * 95 / 100,
        _get_block_device_size(BlueFS::BDEV_SLOW) * 95 / 100));
    vselector->update_from_config(cct);
  }

  _init_logger();

  super.seq = 0;
  // 以数据库盘块大小作为文件系统块大小，另生成独立于 OSD 的文件系统标识。
  super.block_size = bdev[BDEV_DB]->get_block_size();
  super.osd_uuid = osd_uuid;
  super.uuid.generate_random();

  // 先建立空闲空间视图，再扣除不能按分配粒度使用的边界。
  _init_alloc();

  // temporary lock candidate regions to forbid their use during mkfs
  for (uint8_t i = 0; i < MAX_BDEV; i++) {
    // 跳过没有分配器的槽位，合并本盘需要锁定的区间。
    if (!alloc[i]) continue;
    bluefs_locked_extents_t res_la = locked_alloc[i].get_merged();
    if (res_la.head_length) {
      // 从空闲集合移除头部对齐空隙。
      alloc[i]->init_rm_free(res_la.head_offset, res_la.head_length);
    }
    if (res_la.tail_length) {
      // 尾部不足一个分配单元的字节也不能发给文件。
      alloc[i]->init_rm_free(res_la.tail_offset, res_la.tail_length);
    }
  }

  // init log
  FileRef log_file = ceph::make_ref<File>();
  // 一号文件承载 BlueFS 元数据日志，按日志策略预留后续追加空间。
  log_file->fnode.ino = 1;
  log_file->vselector_hint = vselector->get_hint_for_log();
  // 初始日志按最大预留量申请，零粒度让目标设备选用默认单位。
  int r = _allocate(
    vselector->select_prefer_bdev(log_file->vselector_hint),
    cct->_conf->bluefs_max_log_runway,
    0,
    &log_file->fnode);
  // 选盘统计使用实际分配的映射，首段分配失败会触发断言。
  vselector->add_usage(log_file->vselector_hint, log_file->fnode);
  ceph_assert(r == 0);
  log.writer = _create_writer(log_file);

  // initial txn
  ceph_assert(log.seq_live == 1);
  // 首条初始化事务绑定本次格式化生成的标识，防止接受旧日志。
  log.t.reset(super.uuid);
  log.t.op_init();
  // 先同步初始化记录，随后才发布指向它的超级块。
  _flush_and_sync_log_LD();

  // write supers
  // 超级块记录初始日志区间和当前设备角色，作为首次挂载的入口。
  super.log_fnode = log_file->fnode;
  super.memorized_layout = layout;
  _write_super(BDEV_DB);
  dout(1) << __func__ << " super " << super << dendl;
  // 刷新设备后解除格式化阶段持有的内存状态。
  _flush_bdev();

  // clean up
  super = bluefs_super_t();
  // 关闭临时日志写句柄，正式挂载会从盘上重建它。
  _close_writer(log.writer);
  log.writer = NULL;
  vselector.reset(nullptr);
  _stop_alloc();
  _shutdown_logger();
  if (shared_alloc) {
    // 共享分配器已反映此次分配，紧接着挂载时不能重复扣减。
    ceph_assert(shared_alloc->need_init);
    shared_alloc->need_init = false;
  }

  dout(10) << __func__ << " success" << dendl;
  return 0;
}

// 为各角色确定分配单位，并只为专用设备创建分配器。
void BlueFS::_init_alloc()
{
  dout(20) << __func__ << dendl;

  size_t wal_alloc_size = 0;
  // 独立日志盘使用 BlueFS 自己的分配粒度。
  if (bdev[BDEV_WAL]) {
    wal_alloc_size = cct->_conf->bluefs_alloc_size;
    alloc_size[BDEV_WAL] = wal_alloc_size;
  }
  logger->set(l_bluefs_wal_alloc_unit, wal_alloc_size);


  uint64_t shared_alloc_size = cct->_conf->bluefs_shared_alloc_size;
  if (shared_alloc && shared_alloc->a) {
    // 共享分配不能小于底层块，且必须是整块的倍数。
    uint64_t unit = shared_alloc->a->get_block_size();
    shared_alloc_size = std::max(
      unit,
      shared_alloc_size);
    ceph_assert(0 == p2phase(shared_alloc_size, unit));
  }
  // 有慢盘时把共享粒度用于慢盘，否则用于数据库盘，分配器归属由接入时登记的槽位决定。
  if (bdev[BDEV_SLOW]) {
    alloc_size[BDEV_DB] = cct->_conf->bluefs_alloc_size;
    alloc_size[BDEV_SLOW] = shared_alloc_size;
  } else {
    alloc_size[BDEV_DB] = shared_alloc_size;
    alloc_size[BDEV_SLOW] = 0;
  }
  logger->set(l_bluefs_db_alloc_unit, alloc_size[BDEV_DB]);
  logger->set(l_bluefs_slow_alloc_unit, alloc_size[BDEV_SLOW]);
  // new wal and db devices are never shared
  // 迁移目标尚在临时槽位，仍需为复制和日志重写分配空间。
  if (bdev[BDEV_NEWWAL]) {
    alloc_size[BDEV_NEWWAL] = cct->_conf->bluefs_alloc_size;
  }
  if (bdev[BDEV_NEWDB]) {
    alloc_size[BDEV_NEWDB] = cct->_conf->bluefs_alloc_size;
  }

  for (unsigned id = 0; id < bdev.size(); ++id) {
    // 空槽位没有容量，也不创建分配器。
    if (!bdev[id]) {
      continue;
    }
    ceph_assert(bdev[id]->get_size());
    // 清除上次计算的对齐边界，按当前容量重新计算。
    locked_alloc[id].reset();

    // 共享盘沿用接入时登记的分配器，不能把整盘重新标为空闲。
    if (is_shared_alloc(id)) {
      dout(1) << __func__ << " shared, id " << id << std::hex
              << ", capacity 0x" << bdev[id]->get_size()
              << ", block size 0x" << alloc_size[id]
              << std::dec << dendl;
    } else {
      ceph_assert(alloc_size[id]);
      std::string name = "bluefs-";
      const char* devnames[] = { "wal","db","slow" };
      if (id <= BDEV_SLOW)
        name += devnames[id];
      else
        name += to_string(uintptr_t(this));

      auto reserved = _get_minimal_reserved(id);
      uint64_t full_size = _get_block_device_size(id);
      // 向下取整得到最后一个完整分配单元的末端。
      uint64_t free_end = p2align(full_size, alloc_size[id]);

      // Trying to lock the following extents:
      // [reserved, alloc_size] and [p2align(dev_size, alloc_size), dev_size]
      // to make all the allocations alligned to alloc_size if possible.
      // Final decision whether locked head/tail to be maintained is made after
      // BlueFS replay depending on existing allocations.
      auto &locked = locked_alloc[id];
      // 从固定保留区之后算起，记录到下一对齐点之间的空隙。
      locked.head_offset = reserved;
      locked.head_length = p2nphase(reserved, alloc_size[id]);
      if (free_end < full_size) {
        // 记录盘尾余数，挂载时还需检查它是否与已有文件相交。
        locked.tail_offset = free_end;
        locked.tail_length = full_size - free_end;
      }
      string alloc_type = cct->_conf->bluefs_allocator;
      dout(1) << __func__ << " new, id " << id << std::hex
              << ", allocator name " << name
              << ", allocator type " << alloc_type
              << ", capacity 0x" << full_size
              << ", reserved 0x" << reserved
              << ", maybe locked " << locked
              << ", block size 0x" << bdev[id]->get_block_size()
              << ", alloc unit 0x" << alloc_size[id]
              << std::dec << dendl;
      // 分配器以设备块为底层单位，文件申请时另传分配粒度。
      alloc[id] = Allocator::create(cct,
                                    alloc_type,
				    full_size,
				    bdev[id]->get_block_size(),
				    name);
      // 先纳入固定保留区以外的空间，已有文件占用在重放后扣除。
      alloc[id]->init_add_free(reserved, full_size - reserved);
    }
  }
}

// 停用分配器前排空可能回调归还空间的丢弃请求。
void BlueFS::_stop_alloc()
{
  dout(20) << __func__ << dendl;
  for (auto p : bdev) {
    // 排空丢弃队列时分配器仍然有效，回调可以安全归还区间。
    if (p)
      p->discard_drain();
  }

  for (size_t i = 0; i < alloc.size(); ++i) {
    // 只关闭并销毁本实例创建的分配器，共享对象继续由 BlueStore 管理。
    if (alloc[i] && !is_shared_alloc(i)) {
      alloc[i]->shutdown();
      delete alloc[i];
      alloc[i] = nullptr;
    }
  }
}

// 扩容时只把新增范围内完整对齐的分配单元加入空闲集合。
void BlueFS::expand_device(unsigned devid, uint64_t new_size, uint64_t old_size)
{
  dout(10) << __func__ << " dev " << devid
           << " from 0x" << std::hex << old_size
           << " to 0x" << new_size << std::dec << dendl;

  ceph_assert(devid < alloc.size());
  ceph_assert(alloc[devid]);
  ceph_assert(new_size > old_size);

  // 先扩大分配器的地址范围，再登记新增空闲区间。
  alloc[devid]->expand(new_size);
  auto aligned_size = p2align(new_size, alloc_size[devid]);
  auto aligned_old_size = p2roundup(old_size, alloc_size[devid]);
  // 长度按无符号数相减，要求新容量向下对齐后不小于旧容量向上对齐的结果。
  alloc[devid]->init_add_free(aligned_old_size, aligned_size - aligned_old_size);

  // 同步更新选盘容量和配置派生的限制。
  if (vselector) {
    vselector->expand_device(devid, aligned_size);
    vselector->update_from_config(cct);
  }

  uint64_t total = get_block_device_size(devid);
  uint64_t free = get_free(devid);
  ceph_assert(total > total - free);

  dout(10) << __func__ << " dev " << devid
           << " added free space: 0x" << std::hex << aligned_old_size
           << "~0x" << (aligned_size - aligned_old_size) << std::dec << dendl;
}

// 按设备块检查读出的数据，遇到完整零块时重读整个请求。
int BlueFS::_read_and_check(uint8_t ndev, uint64_t off, uint64_t len,
			    ceph::buffer::list *pbl, IOContext *ioc, bool buffered)
{
  dout(10) << __func__ << " dev " << int(ndev)
           << ": 0x" << std::hex << off << "~" << len << std::dec
	   << (buffered ? " buffered" : "")
	   << dendl;
  int r;
  bufferlist bl;
  r = _bdev_read(ndev, off, len, &bl, ioc, buffered);
  // 首读失败直接上报，不对无效数据做零块判断。
  if (r != 0) {
    return r;
  }
  uint64_t block_size = bdev[ndev]->get_block_size();
  if (inject_read_zeros) {
    if (len >= block_size * 2) {
      derr << __func__ << " injecting error, zeros at "
	   << int(ndev) << ": 0x" << std::hex << (off + len / 2)
	   << "~" << (block_size * 2) << std::dec << dendl;
      //use beginning, replace 8K in the middle with zeros, use tail
      bufferlist temp;
      bl.splice(0, len / 2 - block_size, &temp);
      temp.append(buffer::create(block_size * 2, 0));
      bl.splice(block_size * 2, len / 2 - block_size, &temp);
      bl = temp;
      inject_read_zeros--;
    }
  }
  //make a check if there is a block with all 0
  uint64_t to_check_len = len;
  // 略过开头不完整的设备块，尾部残片也不参加检查。
  uint64_t skip = p2nphase(off, block_size);
  // 请求未到达首个对齐点时直接返回首读状态，此分支尚未追加结果链。
  if (skip >= to_check_len) {
    return r;
  }
  auto it = bl.begin(skip);
  to_check_len -= skip;
  bool all_zeros = false;
  // 逐块检查，首个全零块就足以触发复读。
  while (all_zeros == false && to_check_len >= block_size) {
    // checking 0s step
    unsigned block_left = block_size;
    unsigned avail;
    const char* data;
    all_zeros = true;
    // 一个设备块可能跨多个缓冲片段，需要逐片确认全零。
    while (all_zeros && block_left > 0) {
      avail = it.get_ptr_and_advance(block_left, &data);
      block_left -= avail;
      all_zeros = mem_is_zero(data, avail);
    }
    // skipping step
    // 提前发现非零字节后仍要把迭代器推进到下一块。
    while (block_left > 0) {
      avail = it.get_ptr_and_advance(block_left, &data);
      block_left -= avail;
    }
    to_check_len -= block_size;
  }
  if (all_zeros) {
    logger->inc(l_bluefs_read_zeros_candidate, 1);
    bufferlist bl_reread;
    // 用相同的设备范围和缓存模式再次读取。
    r = _bdev_read(ndev, off, len, &bl_reread, ioc, buffered);
    if (r != 0) {
      return r;
    }
    // check if both read gave the same
    // 两次结果不一致才记为读零异常。
    if (!bl.contents_equal(bl_reread)) {
      // report problems to log, but continue, maybe it will be good now...
      derr << __func__ << " initial read of " << int(ndev)
	   << ": 0x" << std::hex << off << "~" << len
	   << std::dec << ": different then re-read " << dendl;
      logger->inc(l_bluefs_read_zeros_errors, 1);
    }
    // use second read will be better if is different
    // 发现候选零块后始终向调用方交付第二次读取的内容。
    pbl->append(bl_reread);
  } else {
    pbl->append(bl);
  }
  return r;
}

// 对直接读入调用方数组的随机读执行整块零值复核。
int BlueFS::_read_random_and_check(
  uint8_t ndev, uint64_t off, uint64_t len, char *buf, bool buffered)
{
  dout(10) << __func__ << " dev " << int(ndev)
           << ": 0x" << std::hex << off << "~" << len << std::dec
	   << (buffered ? " buffered" : "")
	   << dendl;
  int r;
  r = _bdev_read_random(ndev, off, len, buf, buffered);
  // 设备错误优先返回，避免检查未填充的数组。
  if (r != 0) {
    return r;
  }
  uint64_t block_size = bdev[ndev]->get_block_size();
  if (inject_read_zeros) {
    if (len >= block_size * 2) {
      derr << __func__ << " injecting error, zeros at "
	   << int(ndev) << ": 0x" << std::hex << (off + len / 2)
	   << "~" << (block_size * 2) << std::dec << dendl;
      //zero middle 8K
      memset(buf + len / 2 - block_size, 0, block_size * 2);
      inject_read_zeros--;
    }
  }
  //make a check if there is a block with all 0
  uint64_t to_check_len = len;
  const char* data = buf;
  // 只在物理块边界开始比较，跳过首段残片。
  uint64_t skip = p2nphase(off, block_size);
  // 未触及下一个块边界时保留已写入调用方数组的首读结果。
  if (skip >= to_check_len) {
    return r;
  }
  to_check_len -= skip;
  data += skip;

  bool all_zeros = false;
  while (all_zeros == false && to_check_len >= block_size) {
    // 命中一个完整零块就停止扫描并复读。
    if (mem_is_zero(data, block_size)) {
      // at least one block is all zeros
      all_zeros = true;
      break;
    }
    data += block_size;
    to_check_len -= block_size;
  }
  if (all_zeros) {
    logger->inc(l_bluefs_read_zeros_candidate, 1);
    // 用独立数组保留第二份结果，复读失败时传回设备错误。
    std::unique_ptr<char[]> data_reread(new char[len]);
    r = _bdev_read_random(ndev, off, len, &data_reread[0], buffered);
    if (r != 0) {
      return r;
    }
    // check if both read gave the same
    // 两次随机读有差异时才计入异常并以复读内容为准。
    if (memcmp(buf, &data_reread[0], len) != 0) {
      derr << __func__ << " initial read of " << int(ndev)
	   << ": 0x" << std::hex << off << "~" << len
	   << std::dec << ": different then re-read " << dendl;
      logger->inc(l_bluefs_read_zeros_errors, 1);
      // second read is probably better
      // 确认数据有差异后才覆盖调用方的原始缓冲。
      memcpy(buf, &data_reread[0], len);
    }
  }
  return r;
}

// 按实际设备统计请求字节，把物理读交给对应块设备。
int BlueFS::_bdev_read(uint8_t ndev, uint64_t off, uint64_t len,
  ceph::buffer::list* pbl, IOContext* ioc, bool buffered)
{
  int cnt = 0;
  switch (ndev) {
    case BDEV_WAL: cnt = l_bluefs_read_disk_bytes_wal; break;
    case BDEV_DB: cnt = l_bluefs_read_disk_bytes_db; break;
    case BDEV_SLOW: cnt = l_bluefs_read_disk_bytes_slow; break;

  }
  if (cnt) {
    logger->inc(cnt, len);
  }
  // 将缓冲模式和读上下文原样传给设备层。
  return bdev[ndev]->read(off, len, pbl, ioc, buffered);
}

// 随机读单独计量，设备直接填充调用方提供的连续内存。
int BlueFS::_bdev_read_random(uint8_t ndev, uint64_t off, uint64_t len,
  char* buf, bool buffered)
{
  int cnt = 0;
  switch (ndev) {
    case BDEV_WAL: cnt = l_bluefs_read_random_disk_bytes_wal; break;
    case BDEV_DB: cnt = l_bluefs_read_random_disk_bytes_db; break;
    case BDEV_SLOW: cnt = l_bluefs_read_random_disk_bytes_slow; break;
  }
  if (cnt) {
    logger->inc(cnt, len);
  }
  return bdev[ndev]->read_random(off, len, buf, buffered);
}

// 从超级块定位日志，重放文件映射并恢复可分配空间。
int BlueFS::mount()
{
  dout(1) << __func__ << dendl;

  _init_logger();
  int r = _open_super();
  // 超级块不可用时尚未建立分配器，直接走公共清理路径。
  if (r < 0) {
    derr << __func__ << " failed to open super: " << cpp_strerror(r) << dendl;
    goto out;
  }
  dout(5) << __func__ << " super: " << super << dendl;

  // set volume selector if not provided before/outside
  // 沿用外部指定的选盘策略，缺省时按已接入的设备容量建立策略。
  if (vselector == nullptr) {
    vselector.reset(
      new OriginalVolumeSelector(
        _get_block_device_size(BlueFS::BDEV_WAL) * 95 / 100,
        _get_block_device_size(BlueFS::BDEV_DB) * 95 / 100,
        _get_block_device_size(BlueFS::BDEV_SLOW) * 95 / 100));
    vselector->update_from_config(cct);
  }

  // 先准备各盘分配器，重放完成后再依据最终映射扣减空闲量。
  _init_alloc();

  // 两个假值要求实际应用事务且不输出日志内容。
  r = _replay(false, false);
  if (r < 0) {
    derr << __func__ << " failed to replay log: " << cpp_strerror(r) << dendl;
    // 重放失败先停用本轮建立的分配器，再清空超级块。
    _stop_alloc();
    goto out;
  }
  if (cct->_conf->bluefs_check_volume_selector_on_mount) {
    _check_vselector_LNF();
  }

  // 新文件使用当前配置，已有封装文件也会影响后续超级块版本。
  conf_wal_envelope_mode = cct->_conf.get_val<bool>("bluefs_wal_envelope_mode");
  log.uses_envelope_mode = conf_wal_envelope_mode;
  // init freelist
  for (auto& p : nodes.file_map) {
    // 即使配置已关闭，仍有旧封装文件时也要保留格式支持。
    if (p.second->envelope_mode()) {
      log.uses_envelope_mode = true;
    }
    dout(20) << __func__ << " noting alloc for " << p.second->fnode << dendl;
    // 按每段的实际设备恢复占用，不能只按文件首选盘记账。
    for (auto& q : p.second->fnode.extents) {
      bool is_shared = is_shared_alloc(q.bdev);
      ceph_assert(!is_shared || (is_shared && shared_alloc));
      // 仅在外部要求重建且分配器可用时扣除共享盘上的文件区间。
      if (is_shared && shared_alloc->need_init && shared_alloc->a) {
        shared_alloc->bluefs_used += q.length;
        // 从共享分配器移去已用的物理范围，避免对象分配再次领取这些块。
        alloc[q.bdev]->init_rm_free(q.offset, q.length);
      } else if (!is_shared) {
        // 专用盘先剔除与旧映射重合的锁定范围，避免重复扣减。
        locked_alloc[q.bdev].reset_intersected(q);
        alloc[q.bdev]->init_rm_free(q.offset, q.length);
      }
    }
  }
  // finalize and apply locked allocation regions
  for (uint8_t i = 0; i < MAX_BDEV; i++) {
    // 文件占用确定后再移除剩余的首尾对齐空隙。
    bluefs_locked_extents_t res_la = locked_alloc[i].finalize();
    dout(1) << __func__ << std::hex
            << " final locked allocations " << (int)i
            << " " << locked_alloc[i] << " => " << res_la
            << dendl;
    if (res_la.head_length) {
      // 盘头的固定保留区已在初始化时排除，此处只扣剩余对齐范围。
      alloc[i]->init_rm_free(res_la.head_offset, res_la.head_length);
    }
    if (res_la.tail_length) {
      // 末尾锁定区间非空才需要更新该盘空闲集合。
      alloc[i]->init_rm_free(res_la.tail_offset, res_la.tail_length);
    }
  }

  if (shared_alloc) {
    // 标记共享空间已核算，后续挂载可据此跳过重复初始化。
    shared_alloc->need_init = false;
    dout(1) << __func__ << " shared_bdev_used = "
            << shared_alloc->bluefs_used << dendl;
  } else {
    dout(1) << __func__ << " shared bdev not used"
            << dendl;
  }

  // set up the log for future writes
  // 取回重放建立的一号文件，从最后有效事务末端继续写。
  log.writer = _create_writer(_get_file(1));
  ceph_assert(log.writer->file->fnode.ino == 1);
  log.writer->set_pos(log.writer->file->fnode.size);
  // 将恢复出的映射作为下次增量日志的基线。
  log.writer->file->fnode.reset_delta();
  dout(10) << __func__ << " log write pos set to 0x"
           << std::hex << log.writer->get_pos() << std::dec
           << dendl;
  // update log size
  logger->set(l_bluefs_log_bytes, log.writer->file->fnode.size);
  return 0;

 out:
  // 放弃本次挂载读出的超级块，保留原错误码。
  super = bluefs_super_t();
  return r;
}

// 只在盘上记有布局时校验设备角色，兼容未保存布局的旧格式。
int BlueFS::maybe_verify_layout(const bluefs_layout_t& layout) const
{
  if (super.memorized_layout) {
    if (layout == *super.memorized_layout) {
      dout(10) << __func__ << " bluefs layout verified positively" << dendl;
    } else {
      derr << __func__ << " memorized layout doesn't fit current one" << dendl;
      // 已记录的布局与本次接入方式冲突时拒绝继续。
      return -EIO;
    }
  } else {
    dout(10) << __func__ << " no memorized_layout in bluefs superblock"
             << dendl;
  }

  return 0;
}

// 卸载时先同步元数据，再拆除日志写入和空间管理状态。
void BlueFS::umount(bool avoid_compact)
{
  dout(1) << __func__ << dendl;

  // 调用方可跳过压缩，仍需处理尚未同步的元数据。
  sync_metadata(avoid_compact);
  if (cct->_conf->bluefs_check_volume_selector_on_mount) {
    _check_vselector_LNF();
  }
  // 关闭日志写句柄并清空内存事务，避免沿用旧的追加位置。
  _close_writer(log.writer);
  log.writer = NULL;
  log.t.reset(super.uuid);
  // if we umount with pending release, we can possibly mount again
  // with pending release, and will release something that is not allocated
  // 丢掉本次挂载遗留的待释放记录，避免重挂后误归还已重新分配的区间。
  for (auto& d: dirty.pending_release) {
    d.clear();
  }
  vselector.reset(nullptr);
  // 停用分配器并清空文件和目录索引，下次挂载从日志重建。
  _stop_alloc();
  nodes.file_map.clear();
  nodes.dir_map.clear();
  super = bluefs_super_t();
  _shutdown_logger();
}

// 为新设备重写日志和布局，区分当前可写槽位和下次挂载的设备号。
int BlueFS::prepare_new_device(int id, const bluefs_layout_t& layout)
{
  dout(1) << __func__ << dendl;

  if(id == BDEV_NEWDB) {
    int new_log_dev_cur = BDEV_WAL;
    int new_log_dev_next = BDEV_WAL;
    // 没有独立日志盘时，日志写到新数据库盘并以正式数据库盘号保存。
    if (!bdev[BDEV_WAL]) {
      new_log_dev_cur = BDEV_NEWDB;
      new_log_dev_next = BDEV_DB;
    }
    // 原数据库盘将作为慢盘，重写时一并转换已有映射。
    _rewrite_log_and_layout_sync_LNF_LD(false,
      BDEV_NEWDB,
      new_log_dev_cur,
      new_log_dev_next,
      RENAME_DB2SLOW,
      layout);
  } else if(id == BDEV_NEWWAL) {
    // 新日志盘用临时槽位接收数据，超级块仍写在数据库盘。
    _rewrite_log_and_layout_sync_LNF_LD(false,
      BDEV_DB,
      BDEV_NEWWAL,
      BDEV_WAL,
      REMOVE_WAL,
      layout);
  } else {
    ceph_assert(false);
  }
  return 0;
}

void BlueFS::collect_metadata(map<string,string> *pm, unsigned skip_bdev_id)
{
  if (skip_bdev_id != BDEV_DB && bdev[BDEV_DB]) {
    bdev[BDEV_DB]->collect_metadata("bluefs_db_", pm);
    (*pm)["bluefs_db_allocator"]= alloc[BDEV_DB] ? alloc[BDEV_DB]->get_type(): "null";
  }
  if (bdev[BDEV_WAL]) {
    bdev[BDEV_WAL]->collect_metadata("bluefs_wal_", pm);
    (*pm)["bluefs_wal_allocator"]= alloc[BDEV_WAL] ? alloc[BDEV_WAL]->get_type(): "null";
  }
}

void BlueFS::get_devices(set<string> *ls)
{
  for (unsigned i = 0; i < MAX_BDEV; ++i) {
    if (bdev[i]) {
      bdev[i]->get_devices(ls);
    }
  }
}

int BlueFS::fsck()
{
  dout(1) << __func__ << dendl;
  // hrm, i think we check everything on mount...
  return 0;
}

// 编码带版本和校验值的超级块，设备刷新由外层安排。
int BlueFS::_write_super(int dev)
{
  ++super.seq;
  // 只要仍需支持封装文件就写入对应格式版本。
  super._version = log.uses_envelope_mode ?
    bluefs_super_t::ENVELOPE_MODE_ENABLED : bluefs_super_t::BASELINE;
  // build superblock
  bufferlist bl;
  encode(super, bl);
  // 校验范围仅含编码后的超级块，不含校验值自身和尾部填充。
  uint32_t crc = bl.crc32c(-1);
  encode(crc, bl);
  dout(10) << __func__ << " super block length(encoded): " << bl.length() << dendl;
  dout(10) << __func__ << " superblock " << super.seq << dendl;
  dout(10) << __func__ << " log_fnode " << super.log_fnode << dendl;
  // 固定槽位不能容纳超长编码，较短时补零到完整长度。
  ceph_assert_always(bl.length() <= get_super_length());
  bl.append_zero(get_super_length() - bl.length());

  // 此处发起非缓冲写，函数没有把设备写返回值传给上层。
  bdev[dev]->write(get_super_offset(), bl, false, WRITE_LIFE_SHORT);
  dout(20) << __func__ << " seq " << super.seq
           << " crc 0x" << std::hex << crc
           << " offset 0x" << get_super_offset() << std::dec
           << dendl;
  return 0;
}

// 从数据库盘固定位置读取并校验日志入口。
int BlueFS::_open_super()
{
  dout(10) << __func__ << dendl;

  bufferlist bl;
  uint32_t expected_crc, crc;
  int r;

  // always the second block
  r = _bdev_read(BDEV_DB, get_super_offset(), get_super_length(),
		 &bl, ioc[BDEV_DB], false);
  // 设备读取失败时不尝试解码。
  if (r < 0)
    return r;

  auto p = bl.cbegin();
  decode(super, p);
  {
    bufferlist t;
    // 用解码器消耗的实际字节数重算校验值。
    t.substr_of(bl, 0, p.get_off());
    crc = t.crc32c(-1);
  }
  decode(expected_crc, p);
  // 校验不符时不能信任日志映射，按输入输出错误返回。
  if (crc != expected_crc) {
    derr << __func__ << " bad crc on superblock, expected 0x"
         << std::hex << expected_crc << " != actual 0x" << crc << std::dec
         << dendl;
    return -EIO;
  }
  // 后续事务使用通过校验的文件系统标识。
  log.t.reset(super.uuid);
  dout(10) << __func__ << " superblock " << super.seq << dendl;
  dout(10) << __func__ << " log_fnode " << super.log_fnode << dendl;
  return 0;
}

// 用每台设备的块位图核对重放过程中映射的占用变化。
int BlueFS::_check_allocations(const bluefs_fnode_t& fnode,
  boost::dynamic_bitset<uint64_t>* used_blocks,
  bool is_alloc, //true when allocating, false when deallocating
  const char* op_name)
{
  auto& fnode_extents = fnode.extents;
  for (auto e : fnode_extents) {
    auto id = e.bdev;
    bool fail = false;
    ceph_assert(id < MAX_BDEV);
    ceph_assert(bdev[id]);
    // let's use minimal allocation unit we can have
    // 位图按设备块编号，旧文件不必符合当前文件分配粒度。
    auto alloc_unit = bdev[id]->get_block_size();

    // 偏移或长度未对齐时先报错，避免将残块误计为整块。
    if (int r = _verify_alloc_granularity(id, e.offset, e.length,
                                          alloc_unit,
					  op_name); r < 0) {
      return r;
    }

    // 将每段字节范围转换成该设备上的块下标。
    apply_for_bitset_range(e.offset, e.length, alloc_unit, used_blocks[id],
      [&](uint64_t pos, boost::dynamic_bitset<uint64_t> &bs) {
	// 申请已占用块或归还空闲块都表示映射冲突。
	if (is_alloc == bs.test(pos)) {
	  fail = true;
	} else {
	  // 通过检查的块翻转占用位，供同一事务内后续操作核对。
	  bs.flip(pos);
	}
      }
    );
    // 当前段发现重复引用或重复释放就中止校验。
    if (fail) {
      derr << __func__ << " " << op_name << " invalid extent " << int(e.bdev)
        << ": 0x" << std::hex << e.offset << "~" << e.length << std::dec
	<< (is_alloc == true ?
	    ": duplicate reference, ino " : ": double free, ino ")
	<< fnode.ino << dendl;
      return -EFAULT;
    }
  }
  return 0;
}

// 检查映射首尾能否按给定的二次幂粒度表达。
int BlueFS::_verify_alloc_granularity(
  __u8 id, uint64_t offset, uint64_t length, uint64_t alloc_unit, const char *op)
{
  if ((offset & (alloc_unit - 1)) ||
      (length & (alloc_unit - 1))) {
    derr << __func__ << " " << op << " of " << (int)id
	 << ":0x" << std::hex << offset << "~" << length << std::dec
	 << " does not align to alloc_size 0x"
	 << std::hex << alloc_unit << std::dec << dendl;
    return -EFAULT;
  }
  return 0;
}

// 从超级块提供的一号文件映射开始，顺序恢复事务和可追加位置。
int BlueFS::_replay(bool noop, bool to_stdout)
{
  dout(10) << __func__ << (noop ? " NO-OP" : "") << dendl;
  // 一号留给日志，普通文件号上界随重放推进。
  ino_last = 1;  // by the log
  uint64_t log_seq = 0;

  FileRef log_file;
  log_file = _get_file(1);

  // 日志后续增长的映射还需从日志自身的更新记录取得。
  log_file->fnode = super.log_fnode;
  if (!noop) {
    log_file->vselector_hint =
      vselector->get_hint_for_log();
  }
  dout(10) << __func__ << " log_fnode " << super.log_fnode << dendl;
  if (unlikely(to_stdout)) {
    std::cout << " log_fnode " << super.log_fnode << std::endl;
  } 

  // 允许读过已记录的文件长度，在分配范围内寻找有效日志尾。
  FileReader *log_reader = new FileReader(
    log_file, cct->_conf->bluefs_max_prefetch,
    {.ignore_eof = true, .buffered = false});

  bool seen_recs = false;

  boost::dynamic_bitset<uint64_t> used_blocks[MAX_BDEV];
  bool check_allocations = cct->_conf->bluefs_log_replay_check_allocations;

  if (!noop) {
    // 启用分配检查时为每个已打开的设备单独建立位图。
    if (check_allocations) {
      for (size_t i = 0; i < MAX_BDEV; ++i) {
	if (bdev[i] != nullptr) {
          // let's use minimal allocation unit we can have
          auto au = bdev[i]->get_block_size();
          //hmm... on 32TB/4K drive this would take 1GB RAM!!!
	  // 向上取整让末尾不足一块的范围也有对应位。
	  used_blocks[i].resize(round_up_to(bdev[i]->get_size(), au) / au);
	}
      }
      // check initial log layout
      // 先标记超级块已引用的日志空间，再校验事务引入的变动。
      int r = _check_allocations(log_file->fnode,
				 used_blocks, true, "Log from super");
      // 初始日志映射冲突时直接返回校验错误，尚未进入逐条重放。
      if (r < 0) {
	return r;
      }
    }
  }
  
  while (true) {
    // 每轮从块边界读取一个事务头，保留起点供短读恢复使用。
    ceph_assert((log_reader->buf.pos & ~super.block_mask()) == 0);
    uint64_t pos = log_reader->buf.pos;
    uint64_t read_pos = pos;
    bufferlist bl;
    {
      int r = _read(log_reader, read_pos, super.block_size,
		    &bl, NULL);
      // 首块短读且开启恢复时，尝试从现有映射以外找回缺失字节。
      if (r != (int)super.block_size && cct->_conf->bluefs_replay_recovery) {
	r += _do_replay_recovery_read(log_reader, pos, read_pos + r, super.block_size - r, &bl);
      }
      // 首块补读后仍不足会触发断言，只有后续块恢复不足时才允许按残尾退出。
      ceph_assert(r == (int)super.block_size);
      read_pos += r;
    }
    uint64_t more = 0;
    uint64_t seq;
    uuid_d uuid;
    {
      auto p = bl.cbegin();
      __u8 a, b;
      uint32_t len;
      decode(a, p);
      decode(b, p);
      decode(len, p);
      decode(uuid, p);
      decode(seq, p);
      // 编码长度不含前六字节，跨块部分向上取整后补读。
      if (len + 6 > bl.length()) {
	more = round_up_to(len + 6 - bl.length(), super.block_size);
      }
    }
    // 文件系统标识不符就停止扫描，不能接入其他格式化周期的记录。
    if (uuid != super.uuid) {
      if (seen_recs) {
	dout(10) << __func__ << " 0x" << std::hex << pos << std::dec
		 << ": stop: uuid " << uuid << " != super.uuid " << super.uuid
		 << dendl;
      } else {
	derr << __func__ << " 0x" << std::hex << pos << std::dec
		 << ": stop: uuid " << uuid << " != super.uuid " << super.uuid
		 << ", block dump: \n";
	bufferlist t;
	t.substr_of(bl, 0, super.block_size);
	t.hexdump(*_dout);
	*_dout << dendl;
      }
      break;
    }
    // 只接受预期的下一序号，预留空间中的旧内容可能仍可解码。
    if (seq != log_seq + 1) {
      if (seen_recs) {
	dout(10) << __func__ << " 0x" << std::hex << pos << std::dec
		 << ": stop: seq " << seq << " != expected " << log_seq + 1
		 << dendl;;
      } else {
	derr << __func__ << " 0x" << std::hex << pos << std::dec
	     << ": stop: seq " << seq << " != expected " << log_seq + 1
	     << dendl;;
      }
      break;
    }
    // 跨块事务须拼齐余下的块后才能整体解码。
    if (more) {
      dout(20) << __func__ << " need 0x" << std::hex << more << std::dec
               << " more bytes" << dendl;
      bufferlist t;
      int r = _read(log_reader, read_pos, more, &t, NULL);
      if (r < (int)more) {
	dout(10) << __func__ << " 0x" << std::hex << pos
                 << ": stop: len is 0x" << bl.length() + more << std::dec
                 << ", which is past eof" << dendl;
	// 开启恢复后从本次短读终点续找，仍不足则结束扫描。
	if (cct->_conf->bluefs_replay_recovery) {
	  //try to search for more data
	  r += _do_replay_recovery_read(log_reader, pos, read_pos + r, more - r, &t);
	  // 恢复仍未补齐跨块事务时退出外层扫描，不应用半条记录。
	  if (r < (int)more) {
	    //in normal mode we must read r==more, for recovery it is too strict
	    break;
	  }
	}
      }
      // 未走恢复退出分支时，要求所有后续块已读齐。
      ceph_assert(r == (int)more);
      bl.claim_append(t);
      read_pos += r;
    }
    bluefs_transaction_t t;
    try {
      auto p = bl.cbegin();
      decode(t, p);
      // 只有完整解码过事务才能把后面的跨块损坏视作残尾。
      seen_recs = true;
    }
    catch (ceph::buffer::error& e) {
      // Multi-block transactions might be incomplete due to unexpected
      // power off. Hence let's treat that as a regular stop condition.
      // 已有有效前缀且本条跨块时，保留前缀并舍弃这条记录。
      if (seen_recs && more) {
        dout(10) << __func__ << " 0x" << std::hex << pos << std::dec
                 << ": stop: failed to decode: " << e.what()
                 << dendl;
      } else {
        derr << __func__ << " 0x" << std::hex << pos << std::dec
             << ": stop: failed to decode: " << e.what()
             << dendl;
        // 其他解码失败释放读取器并向挂载方报告错误。
        delete log_reader;
        return -EIO;
      }
      break;
    }
    ceph_assert(seq == t.seq);
    dout(10) << __func__ << " 0x" << std::hex << pos << std::dec
             << ": " << t << dendl;
    if (unlikely(to_stdout)) {
      std::cout << " 0x" << std::hex << pos << std::dec
                << ": " << t << std::endl;
    }

    auto p = t.op_bl.cbegin();
    auto pos0 = pos;
    // 按编码次序执行事务内操作，目录和文件更新可相互依赖。
    while (!p.end()) {
      pos = pos0 + p.get_off();
      __u8 op;
      decode(op, p);
      switch (op) {

      case bluefs_transaction_t::OP_INIT:
	dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                 << ":  op_init" << dendl;
        if (unlikely(to_stdout)) {
          std::cout << " 0x" << std::hex << pos << std::dec
                    << ":  op_init" << std::endl;
        }

	// 初始化操作只能出现在首个事务。
	ceph_assert(t.seq == 1);
	break;

      case bluefs_transaction_t::OP_JUMP:
        {
	  uint64_t next_seq;
	  uint64_t offset;
	  decode(next_seq, p);
	  decode(offset, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
		   << ":  op_jump seq " << next_seq
		   << " offset 0x" << std::hex << offset << std::dec << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_jump seq " << next_seq
                      << " offset 0x" << std::hex << offset << std::dec
                      << std::endl;
          }

	  // 跳转同时改变序号和读位置，预扣本轮末尾的统一递增。
	  ceph_assert(next_seq > log_seq);
	  log_seq = next_seq - 1; // we will increment it below
	  uint64_t skip = offset - read_pos;
	  // 读取并丢弃间隔字节，使读缓冲游标落到指定位置。
	  if (skip) {
	    bufferlist junk;
	    // 通过正常读路径消耗跳过区间，使预读缓冲的进度同步更新。
	    int r = _read(log_reader, read_pos, skip, &junk,
			  NULL);
	    // 无法跨过完整间隔时不能继续解释后续事务。
	    if (r != (int)skip) {
	      dout(10) << __func__ << " 0x" << std::hex << read_pos
		       << ": stop: failed to skip to " << offset
		       << std::dec << dendl;
	      ceph_abort_msg("problem with op_jump");
	    }
	  }
	}
	break;

      case bluefs_transaction_t::OP_JUMP_SEQ:
        {
	  uint64_t next_seq;
	  decode(next_seq, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_jump_seq " << next_seq << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_jump_seq " << next_seq << std::endl;
          }

	  // 仅跳序号时保持物理读取位置，适用于紧接快照的后续事务。
	  ceph_assert(next_seq > log_seq);
	  log_seq = next_seq - 1; // we will increment it below
	}
	break;

      // 兼容旧版空间添加记录，仅消费参数以保持解码位置。
      case bluefs_transaction_t::OP_ALLOC_ADD:
	// LEGACY, do nothing but read params
        {
          __u8 id;
          uint64_t offset, length;
          decode(id, p);
          decode(offset, p);
          decode(length, p);
        }
	break;

      // 旧版空间移除记录也不直接改变当前分配器。
      case bluefs_transaction_t::OP_ALLOC_RM:
	// LEGACY, do nothing but read params
        {
          __u8 id;
          uint64_t offset, length;
          decode(id, p);
          decode(offset, p);
          decode(length, p);
        }
        break;

      case bluefs_transaction_t::OP_DIR_LINK:
        {
	  string dirname, filename;
	  uint64_t ino;
	  decode(dirname, p);
	  decode(filename, p);
	  decode(ino, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_dir_link " << " " << dirname << "/" << filename
                   << " to " << ino
		   << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_dir_link " << " " << dirname << "/" << filename
                      << " to " << ino
                      << std::endl;
          }

	  if (!noop) {
	    // 按文件号复用节点，目录必须已创建且目的名称尚未占用。
	    FileRef file = _get_file(ino);
	    ceph_assert(file->fnode.ino);
	    map<string,DirRef>::iterator q = nodes.dir_map.find(dirname);
	    ceph_assert(q != nodes.dir_map.end());
	    map<string,FileRef>::iterator r = q->second->file_map.find(filename);
	    ceph_assert(r == q->second->file_map.end());

            // 链接确定所属目录后，把已有用量转到该目录对应的选盘提示下。
            vselector->sub_usage(file->vselector_hint, file->fnode);
            file->vselector_hint =
              vselector->get_hint_by_dir(dirname);
            vselector->add_usage(file->vselector_hint, file->fnode);


	    // 目录项和链接计数一起恢复，区别于对象自身的引用计数。
	    q->second->file_map[filename] = file;
	    // 新增的是目录链接计数，删除名字时与之配对递减。
	    ++file->refs;
	  }
	}
	break;

      case bluefs_transaction_t::OP_DIR_UNLINK:
        {
	  string dirname, filename;
	  decode(dirname, p);
	  decode(filename, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_dir_unlink " << " " << dirname << "/" << filename
                   << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_dir_unlink " << " " << dirname << "/" << filename
                      << std::endl;
          }
 
	  if (!noop) {
	    // 解除链接要求目录和文件名都已由前面的操作建立。
	    map<string,DirRef>::iterator q = nodes.dir_map.find(dirname);
	    ceph_assert(q != nodes.dir_map.end());
	    map<string,FileRef>::iterator r = q->second->file_map.find(filename);
	    ceph_assert(r != q->second->file_map.end());

            FileRef file = r->second;
            ceph_assert(file->refs > 0);
            // 此处只移除名字，文件号由文件删除记录撤销。
            --file->refs;
	    q->second->file_map.erase(r);
	  }
	}
	break;

      case bluefs_transaction_t::OP_DIR_CREATE:
        {
	  string dirname;
	  decode(dirname, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_dir_create " << dirname << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_dir_create " << dirname << std::endl;
          }

	  if (!noop) {
	    // 创建目录要求名称尚未出现，防止覆盖已恢复的目录项。
	    map<string,DirRef>::iterator q = nodes.dir_map.find(dirname);
	    ceph_assert(q == nodes.dir_map.end());
	    nodes.dir_map[dirname] = ceph::make_ref<Dir>();
	  }
	}
	break;

      case bluefs_transaction_t::OP_DIR_REMOVE:
        {
	  string dirname;
	  decode(dirname, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_dir_remove " << dirname << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_dir_remove " << dirname << std::endl;
          }

	  if (!noop) {
	    map<string,DirRef>::iterator q = nodes.dir_map.find(dirname);
	    ceph_assert(q != nodes.dir_map.end());
	    // 必须先重放完目录内的解除链接操作才能移除目录。
	    ceph_assert(q->second->file_map.empty());
	    nodes.dir_map.erase(q);
	  }
	}
	break;

      case bluefs_transaction_t::OP_FILE_UPDATE:
        {
	  bluefs_fnode_t fnode;
	  decode(fnode, p);
          // 完整文件记录只接受普通、封装及已结束封装三种编码。
          ceph_assert(fnode.encoding == bluefs_node_encoding::PLAIN ||
            fnode.encoding == bluefs_node_encoding::ENVELOPE ||
            fnode.encoding == bluefs_node_encoding::ENVELOPE_FIN);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_file_update " << " " << fnode << " " << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_file_update " << " " << fnode << std::endl;
          }
          if (!noop) {
	    FileRef f = _get_file(fnode.ino);
	    // 替换整份映射前先从检查位图撤下旧区间。
	    if (check_allocations) {
              int r = _check_allocations(f->fnode,
		used_blocks, false, "OP_FILE_UPDATE");
              if (r < 0) {
                return r;
              }
            }
            // 普通文件按新旧映射调整用量，日志文件留到重放结束统一计入。
            if (fnode.ino != 1) {
              vselector->sub_usage(f->vselector_hint, f->fnode);
	      vselector->add_usage(f->vselector_hint, fnode);
	    }
            f->fnode = fnode;

	    // 下一次创建文件不能复用已重放过的文件号。
	    if (fnode.ino > ino_last) {
	      ino_last = fnode.ino;
	    }
            if (check_allocations) {
              // 把替换后的完整映射重新标为占用，冲突直接返回错误。
              int r = _check_allocations(f->fnode,
		used_blocks, true, "OP_FILE_UPDATE");
              if (r < 0) {
                return r;
              }
            }
	  } else if (noop && fnode.ino == 1) {
	    FileRef f = _get_file(fnode.ino);
	    f->fnode = fnode;
	  }
        }
	break;
      case bluefs_transaction_t::OP_FILE_UPDATE_INC:
	{
	  bluefs_fnode_delta_t delta;
	  decode(delta, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
	    << ":  op_file_update_inc " << " " << delta << " " << dendl;
	  if (unlikely(to_stdout)) {
	    std::cout << " 0x" << std::hex << pos << std::dec
	      << ":  op_file_update_inc " << " " << delta << std::endl;
	  }
	  if (!noop) {
	    FileRef f = _get_file(delta.ino);
	    bluefs_fnode_t& fnode = f->fnode;
	    // 带新区间的增量必须接在已分配末端，仅改属性时可没有区间。
	    if (delta.offset != fnode.allocated) {
	      derr << __func__ << " invalid op_file_update_inc, new extents miss end of file"
		   << " fnode=" << fnode
		   << " delta=" << delta
		   << dendl;
	      // be leanient, if there is no extents just produce error message
	      // 允许无新增区间的属性更新，否则拼接起点必须准确匹配。
	      ceph_assert(delta.offset == fnode.allocated || delta.extents.empty());
	    }
	    if (check_allocations) {
              // 校验以完整文件为单位，合并增量前先移除原占用。
              int r = _check_allocations(fnode,
		used_blocks, false, "OP_FILE_UPDATE_INC");
              if (r < 0) {
                return r;
              }
            }

	    fnode.ino = delta.ino;
	    fnode.mtime = delta.mtime;
	    if (fnode.ino != 1) {
	      vselector->sub_usage(f->vselector_hint, fnode);
	    }
	    // 接管新增区间并分别恢复存储长度、编码和内容长度。
	    fnode.claim_extents(delta.extents);
            fnode.size = delta.size;
            fnode.encoding = delta.encoding;
            fnode.content_size = delta.content_size;
	    dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
		     << ":  op_file_update_inc produced " << " " << fnode << " " << dendl;

	    // 用合并后的实际映射重新记入普通文件用量。
	    if (fnode.ino != 1) {
	      vselector->add_usage(f->vselector_hint, fnode);
	    }

	    if (fnode.ino > ino_last) {
	      ino_last = fnode.ino;
	    }
	    // 检查合并后的所有块是否与其他文件重叠。
	    if (check_allocations) {
              int r = _check_allocations(f->fnode,
		used_blocks, true, "OP_FILE_UPDATE_INC");
              if (r < 0) {
                return r;
              }
	    }
	  } else if (noop && delta.ino == 1) {
	    // we need to track bluefs log, even in noop mode
	    FileRef f = _get_file(1);
	    bluefs_fnode_t& fnode = f->fnode;
	    fnode.ino = delta.ino;
	    fnode.mtime = delta.mtime;
	    fnode.size = delta.size;
	    fnode.claim_extents(delta.extents);
	  }
	}
      break;

      case bluefs_transaction_t::OP_FILE_REMOVE:
        {
	  uint64_t ino;
	  decode(ino, p);
	  dout(20) << __func__ << " 0x" << std::hex << pos << std::dec
                   << ":  op_file_remove " << ino << dendl;
          if (unlikely(to_stdout)) {
            std::cout << " 0x" << std::hex << pos << std::dec
                      << ":  op_file_remove " << ino << std::endl;
          }

          if (!noop) {
            // 删除记录按文件号定位节点，先冲销用量再撤出文件表。
            auto p = nodes.file_map.find(ino);
            ceph_assert(p != nodes.file_map.end());
            vselector->sub_usage(p->second->vselector_hint, p->second->fnode);
            if (check_allocations) {
	      // 校验模式下释放对应位，后续事务才可重新引用这些块。
	      int r = _check_allocations(p->second->fnode,
		used_blocks, false, "OP_FILE_REMOVE");
              if (r < 0) {
		return r;
              }
            }
            // 校验通过后才移除文件号，挂载时不会再为它扣减空闲量。
            nodes.file_map.erase(p);
          }
        }
	break;

      default:
	derr << __func__ << " 0x" << std::hex << pos << std::dec
             << ": stop: unrecognized op " << (int)op << dendl;
	// 未知操作没有可用的解码规则，终止重放并报告错误。
	delete log_reader;
        return -EIO;
      }
    }
    ceph_assert(p.end());

    // we successfully replayed the transaction; bump the seq and log size
    // 整条事务应用完毕才推进序号和有效日志长度。
    ++log_seq;
    log_file->fnode.size = log_reader->buf.pos;
  }
  if (!noop) {
    // 日志的最终映射已确定，此时只计入一次。
    vselector->add_usage(log_file->vselector_hint, log_file->fnode);
    // 日志和脏文件从同一新序号开始，已恢复前缀标为稳定。
    log.seq_live = log_seq + 1;
    dirty.seq_live = log_seq + 1;
    dirty.seq_stable = log_seq;

    for (const auto &[filename, file] : nodes.file_map) {
      // 已有封装文件需要重建内容偏移到物理记录的索引。
      if (file->envelope_mode()) {
        _envmode_index_file(file);
      }
    }
  }


  dout(10) << __func__ << " log file size was 0x"
           << std::hex << log_file->fnode.size << std::dec << dendl;
  if (unlikely(to_stdout)) {
    std::cout << " log file size was 0x"
              << std::hex << log_file->fnode.size << std::dec << std::endl;
  }

  // 正常扫描结束后释放日志读句柄。
  delete log_reader;

  if (!noop) {
    // verify file link counts are all >0
    for (auto& p : nodes.file_map) {
      // 除一号日志外，残留的无链接节点意味着命名空间不完整。
      if (p.second->refs == 0 &&
	  p.second->fnode.ino > 1) {
	derr << __func__ << " file with link count 0: " << p.second->fnode
	     << dendl;
	return -EIO;
      }
    }
  }
  // reflect file count in logger
  logger->set(l_bluefs_num_files, nodes.file_map.size());

  dout(10) << __func__ << " done" << dendl;
  return 0;
}

int BlueFS::super_dump()
{
  // only dump superblock's content
  _init_logger();
  int r = _open_super();
  if (r < 0) {
    derr << __func__ << " failed to open super: " << cpp_strerror(r) << dendl;
    return r;
  }
  ceph::JSONFormatter f(true);
  f.open_object_section("superblock");
  super.dump(&f);
  f.close_section();
  f.flush(std::cout);

  _shutdown_logger();
  super = bluefs_super_t();
  return r;
}

int BlueFS::log_dump()
{
  // only dump log file's content
  ceph_assert(log.writer == nullptr && "cannot log_dump on mounted BlueFS");
  _init_logger();
  int r = _open_super();
  if (r < 0) {
    derr << __func__ << " failed to open super: " << cpp_strerror(r) << dendl;
    return r;
  }
  r = _replay(true, true);
  if (r < 0) {
    derr << __func__ << " failed to replay log: " << cpp_strerror(r) << dendl;
  }
  _shutdown_logger();
  super = bluefs_super_t();
  return r;
}

// 把尚有区间位于目标盘之外的文件分批整体迁回目标盘。
int BlueFS::migrate_file(
  CephContext* cct,
  FileRef file_ref,
  int from_bdev,
  int to_bdev)
{
  vector<byte> buf;
  bool buffered = cct->_conf->bluefs_buffered_io;
  // 每批以 128 MiB 为目标上限，单个大区间不会被拆开。
  constexpr uint64_t MIGRATION_CHUNK = 128ull << 20;
  mempool::bluefs::vector<bluefs_extent_t> old_fnode_extents;
  bluefs_fnode_t new_fnode;

  // 持有文件锁直到新映射替换完成，避免复制期间映射变化。
  std::unique_lock l(file_ref->lock);

  // 排队后已删除的文件无需迁移。
  if (file_ref->deleted)
    return 0;

  // 判断覆盖全部区间，来源参数不限制实际复制范围。
  bool rewrite = std::any_of(
    file_ref->fnode.extents.begin(),
    file_ref->fnode.extents.end(),
    [=](auto& ext) {
      return ext.bdev != to_bdev;
    });

  // 已全部位于目标盘时无需分配第二份空间。
  if (!rewrite)
    return 0;

  // 保留原映射以便新映射同步后按原设备归还。
  old_fnode_extents = file_ref->fnode.extents;

  dout(10) << __func__
          << " start ino " << file_ref->fnode.ino
          << " size 0x" << std::hex << file_ref->fnode.size
          << std::dec
          << " from_bdev " << from_bdev
          << " to_bdev " << to_bdev
          << dendl;

  auto it = old_fnode_extents.begin();

  while (it != old_fnode_extents.end()) {
    bufferlist bl;
    uint64_t batch = 0;
    // 每批至少取一个区间，其后只追加不会超限的整段。
    while (it != old_fnode_extents.end() &&
      (batch == 0 || batch + it->length <= MIGRATION_CHUNK)) {

      buf.resize(it->length);
      // 按文件顺序从每段自己的设备读取，包括已在目标盘的段。
      int r = _bdev_read_random(it->bdev,
        it->offset,
        it->length,
        (char*)&buf.at(0),
        buffered);
      // 读失败直接返回，此前批次的目标分配在这里没有回滚。
      if (r != 0) {
        derr << __func__ << " failed to read 0x" << std::hex
            << it->offset << "~" << it->length << std::dec
            << " from " << (int)it->bdev << dendl;
        return -EIO;
      }
      bl.append((char*)&buf[0], it->length);
      batch += it->length;
      ++it;
    }
    bluefs_fnode_t chunk_fnode;
    // 禁止回退到其他盘，否则迁移后仍可能有数据留在原盘。
    auto r = _allocate(to_bdev, bl.length(), 0,
      &chunk_fnode, nullptr, 0, false);
    // _allocate 已退回本批的短分配，原映射仍有效，但此前成功的批次未回滚。
    if (r < 0) {
      dout(10) << __func__ << " unable to allocate len 0x" << std::hex
          << bl.length() << std::dec << " from " << (int)to_bdev
          << ": " << cpp_strerror(r) << dendl;
      return -ENOSPC;
    }

    uint64_t off = 0;
    // 目标分配可拆成多段，按已写字节数切分本批数据。
    for (auto& i : chunk_fnode.extents) {
      bufferlist cur;
      // 最后一段可能有对齐余量，只写实际读出的字节。
      uint64_t cur_len = std::min<uint64_t>(i.length, bl.length() - off);
      ceph_assert(cur_len > 0);
      cur.substr_of(bl, off, cur_len);
      // 每段用目标物理起点写入，实际写入量可能小于本段分配量。
      int w = bdev[to_bdev]->write(i.offset, cur, buffered);
      // 写入失败按断言处理，成功后计入目标盘用量。
      ceph_assert(w == 0);
      off += cur_len;
      vselector->add_usage(file_ref->vselector_hint, i);
    }

    // 保持批次顺序把各段接入新文件映射。
    for (auto& ext : chunk_fnode.extents) {
      new_fnode.append_extent(ext);
    }
  }
  // 汇总分配长度后只交换区间，保留原文件身份和属性。
  new_fnode.recalc_allocated();

  file_ref->fnode.swap_extents(new_fnode);
  // 先释放文件锁，再按日志锁到文件锁的顺序记录完整映射。
  l.unlock();

  {
    // 重新取得两把锁后读取当前节点，避免将旧快照作为最新映射写入日志。
    std::lock_guard ll(log.lock);
    std::lock_guard l(file_ref->lock);
    log.t.op_file_update(file_ref->fnode);
  }

  // 同步新映射后才安排回收旧区间。
  sync_metadata(false);

  std::vector<interval_set<uint64_t>> to_release(MAX_BDEV);

  // 按原设备合并待归还范围，并扣除原来的选盘用量。
  for (const auto& old_ext : old_fnode_extents) {
    vselector->sub_usage(file_ref->vselector_hint, old_ext);
    to_release[old_ext.bdev].insert(
      old_ext.offset,
      old_ext.length);
  }

  // 交给统一释放路径决定直接归还还是等待丢弃回调。
  _release_pending_allocations(to_release);

  dout(10) << __func__
          << " done ino " << file_ref->fnode.ino
          << " migrated 0x" << std::hex << file_ref->fnode.allocated
          << std::dec
          << " from_bdev " << from_bdev
          << " to_bdev " << to_bdev
          << dendl;

  return 0;
}

// 将指定来源设备上的文件迁到已有设备，并重写设备角色。
int BlueFS::device_migrate_to_existing(
  CephContext *cct,
  const set<int>& devs_source,
  int dev_target,
  const bluefs_layout_t& layout)
{
  vector<byte> buf;
  bool buffered = cct->_conf->bluefs_buffered_io;

  dout(10) << __func__ << " devs_source " << devs_source
	   << " dev_target " << dev_target << dendl;
  ceph_assert(dev_target < (int)MAX_BDEV);

  int flags = 0;
  // 移除数据库盘时需要把慢盘提升为数据库盘。
  flags |= devs_source.count(BDEV_DB) ?
    (REMOVE_DB | RENAME_SLOW2DB) : 0;
  flags |= devs_source.count(BDEV_WAL) ? REMOVE_WAL : 0;
  int dev_target_new = dev_target;

  // Slow device without separate DB one is addressed via BDEV_DB
  // Hence need renaming.
  // 写入仍使用当前慢盘槽位，持久映射使用迁移后的盘号。
  if ((flags & REMOVE_DB) && dev_target == BDEV_SLOW) {
    dev_target_new = BDEV_DB;
    dout(0) << __func__ << " super to be written to " << dev_target << dendl;
  }

  for (auto& [ino, file_ref] : nodes.file_map) {
    //do not copy log
    // 一号文件由最后的日志重写单独迁移。
    if (ino == 1) {
      continue;
    }
    dout(10) << __func__ << " " << ino << " " << file_ref->fnode << dendl;

    // 先撤销旧映射用量，循环末按最终设备编号重新计入。
    vselector->sub_usage(file_ref->vselector_hint, file_ref->fnode);

    // 任一非目标段落在来源集合就触发整文件复制。
    bool rewrite = std::any_of(
      file_ref->fnode.extents.begin(),
      file_ref->fnode.extents.end(),
      [=](auto& ext) {
	return ext.bdev != dev_target && devs_source.count(ext.bdev);
      });
    if (rewrite) {
      dout(10) << __func__ << "  migrating" << dendl;
      bluefs_fnode_t old_fnode;
      // 取出旧区间，腾出原节点接收新的目标映射。
      old_fnode.swap_extents(file_ref->fnode);
      auto& old_fnode_extents = old_fnode.extents;
      // read entire file
      bufferlist bl;
      // 将所有旧段依次拼接，保持文件逻辑顺序。
      for (const auto &old_ext : old_fnode_extents) {
	buf.resize(old_ext.length);
	int r = _bdev_read_random(old_ext.bdev,
	  old_ext.offset,
	  old_ext.length,
	  (char*)&buf.at(0),
	  buffered);
	// 读取失败直接中止，本分支没有把已交换的区间换回。
	if (r != 0) {
	  derr << __func__ << " failed to read 0x" << std::hex
	       << old_ext.offset << "~" << old_ext.length << std::dec
	       << " from " << (int)dev_target << dendl;
	  return -EIO;
	}
	bl.append((char*)&buf[0], old_ext.length);
      }

      // write entire file
      // 强制在指定目标分配整个文件，空间不足不向其他设备回退。
      auto l = _allocate(dev_target, bl.length(), 0,
        &file_ref->fnode, nullptr, 0, false);
      // 目标分配未满足时提前退出，布局和超级块尚未切换。
      if (l < 0) {
	derr << __func__ << " unable to allocate len 0x" << std::hex
	     << bl.length() << std::dec << " from " << (int)dev_target
	     << ": " << cpp_strerror(l) << dendl;
	return -ENOSPC;
      }

      uint64_t off = 0;
      for (auto& i : file_ref->fnode.extents) {
	bufferlist cur;
	// 按实际剩余长度限制写入，跳过分配末端的对齐余量。
	uint64_t cur_len = std::min<uint64_t>(i.length, bl.length() - off);
	ceph_assert(cur_len > 0);
	cur.substr_of(bl, off, cur_len);
	// 通过当前设备号写入，写错误触发断言。
	int r = bdev[dev_target]->write(i.offset, cur, buffered);
	ceph_assert(r == 0);
	off += cur_len;
      }

      // release old extents
      // 本迁移路径在复制后直接归还旧段，布局在循环结束后统一重写。
      for (const auto &old_ext : old_fnode_extents) {
	PExtentVector to_release;
	to_release.emplace_back(old_ext.offset, old_ext.length);
	alloc[old_ext.bdev]->release(to_release);
        // 共享盘还需扣减独立统计的 BlueFS 用量。
        if (is_shared_alloc(old_ext.bdev)) {
          shared_alloc->bluefs_used -= old_ext.length;
        }
      }

      // update fnode
      // 新映射记录下次挂载时使用的设备号。
      for (auto& i : file_ref->fnode.extents) {
	i.bdev = dev_target_new;
      }
    } else {
      for (auto& ext : file_ref->fnode.extents) {
	// 无需复制的文件也可能引用更名后的目标设备。
	if (dev_target != dev_target_new && ext.bdev == dev_target) {
	  dout(20) << __func__ << "  " << " ... adjusting extent 0x"
		   << std::hex << ext.offset << std::dec
		   << " bdev " << dev_target << " -> " << dev_target_new
		   << dendl;
	  ext.bdev = dev_target_new;
	}
      }
    }
    // 按最终设备角色把文件重新计入选盘器。
    vselector->add_usage(file_ref->vselector_hint, file_ref->fnode);
  }
  // new logging device in the current naming scheme
  // 先确定当前日志位置，再判断该设备是否也在移除集合。
  int new_log_dev_cur = bdev[BDEV_WAL] ?
    BDEV_WAL :
    bdev[BDEV_DB] ? BDEV_DB : BDEV_SLOW;

  // new logging device in new naming scheme
  int new_log_dev_next = new_log_dev_cur;

  if (devs_source.count(new_log_dev_cur)) {
    // SLOW device is addressed via BDEV_DB too hence either WAL or DB
    // 如果日志盘被移除，下一布局要改由数据库盘承载日志。
    new_log_dev_next = (flags & REMOVE_WAL) || !bdev[BDEV_WAL] ?
      BDEV_DB :
      BDEV_WAL;

    dout(0) << __func__ << " log moved from " << new_log_dev_cur
      << " to " << new_log_dev_next << dendl;

    // 当前慢盘可能才是新布局中数据库盘对应的物理设备。
    new_log_dev_cur =
      (flags & REMOVE_DB) && new_log_dev_next == BDEV_DB ?
        BDEV_SLOW :
        new_log_dev_next;
  }

  // 按新角色重写日志和超级块，禁止分配回退到待移除设备。
  _rewrite_log_and_layout_sync_LNF_LD(
    false,
    (flags & REMOVE_DB) ? BDEV_SLOW : BDEV_DB,
    new_log_dev_cur,
    new_log_dev_next,
    flags,
    layout);
  return 0;
}

// 将命中来源集合的文件复制到新接入的临时设备槽位。
int BlueFS::device_migrate_to_new(
  CephContext *cct,
  const set<int>& devs_source,
  int dev_target,
  const bluefs_layout_t& layout)
{
  vector<byte> buf;
  bool buffered = cct->_conf->bluefs_buffered_io;

  dout(10) << __func__ << " devs_source " << devs_source
	   << " dev_target " << dev_target << dendl;
  ceph_assert(dev_target == (int)BDEV_NEWDB || dev_target == (int)BDEV_NEWWAL);

  int flags = 0;

  // 原数据库盘兼作共享盘时保留为慢盘，否则可移除。
  flags |= devs_source.count(BDEV_DB) ?
    (!bdev[BDEV_SLOW] ? RENAME_DB2SLOW: REMOVE_DB) :
    0;
  flags |= devs_source.count(BDEV_WAL) ? REMOVE_WAL : 0;
  int dev_target_new = dev_target; //FIXME: remove, makes no sense

  for (auto& [ino, file_ref] : nodes.file_map) {
    //do not copy log
    // 跳过由超级块定位的一号日志，最后统一重建。
    if (ino == 1) {
      continue;
    }
    dout(10) << __func__ << " " << ino << " " << file_ref->fnode << dendl;

    // 撤下旧用量后检查是否有需要搬走的物理段。
    vselector->sub_usage(file_ref->vselector_hint, file_ref->fnode);

    bool rewrite = std::any_of(
      file_ref->fnode.extents.begin(),
      file_ref->fnode.extents.end(),
      [=](auto& ext) {
	return ext.bdev != dev_target && devs_source.count(ext.bdev);
      });
    if (rewrite) {
      dout(10) << __func__ << "  migrating" << dendl;
      bluefs_fnode_t old_fnode;
      // 暂存全部旧区间，新分配直接写入原文件节点。
      old_fnode.swap_extents(file_ref->fnode);
      auto& old_fnode_extents = old_fnode.extents;
      // read entire file
      bufferlist bl;
      // 按旧映射读出整个文件，跨盘段也要保持原顺序。
      for (const auto &old_ext : old_fnode_extents) {
	buf.resize(old_ext.length);
	int r = _bdev_read_random(old_ext.bdev,
	  old_ext.offset,
	  old_ext.length,
	  (char*)&buf.at(0),
	  buffered);
	// 读错误立即上报，后续布局重写不会执行。
	if (r != 0) {
	  derr << __func__ << " failed to read 0x" << std::hex
	       << old_ext.offset << "~" << old_ext.length << std::dec
	       << " from " << (int)dev_target << dendl;
	  return -EIO;
	}
	bl.append((char*)&buf[0], old_ext.length);
      }

      // write entire file
      // 仅允许新盘承接数据，申请失败向上返回空间不足。
      auto l = _allocate(dev_target, bl.length(), 0,
        &file_ref->fnode, nullptr, 0, false);
      // 新盘无法承接整个文件时返回空间不足，停止后续复制。
      if (l < 0) {
	derr << __func__ << " unable to allocate len 0x" << std::hex
	     << bl.length() << std::dec << " from " << (int)dev_target
	     << ": " << cpp_strerror(l) << dendl;
	return -ENOSPC;
      }

      uint64_t off = 0;
      for (auto& i : file_ref->fnode.extents) {
	bufferlist cur;
	// 目标段可能大于剩余内容，按有效数据切片写入。
	uint64_t cur_len = std::min<uint64_t>(i.length, bl.length() - off);
	ceph_assert(cur_len > 0);
	cur.substr_of(bl, off, cur_len);
	// 用临时设备号定位当前写入目标，写失败触发断言。
	int r = bdev[dev_target]->write(i.offset, cur, buffered);
	ceph_assert(r == 0);
	off += cur_len;
      }

      // release old extents
      // 复制完成后逐段归还原分配器的空间。
      for (const auto &old_ext : old_fnode_extents) {
	PExtentVector to_release;
	to_release.emplace_back(old_ext.offset, old_ext.length);
	alloc[old_ext.bdev]->release(to_release);
        // 归还共享空间时同步扣减 BlueFS 占用字节数。
        if (is_shared_alloc(old_ext.bdev)) {
          shared_alloc->bluefs_used -= old_ext.length;
        }
      }

      // update fnode
      // 此时仍保留临时盘号，日志快照编码时再映射到正式角色。
      for (auto& i : file_ref->fnode.extents) {
	i.bdev = dev_target_new;
      }
    }
  }
  // new logging device in the current naming scheme
  // 优先使用新日志盘或保留下来的日志盘，其次选择可用数据库盘。
  int new_log_dev_cur =
    bdev[BDEV_NEWWAL] ?
      BDEV_NEWWAL :
      bdev[BDEV_WAL] && !(flags & REMOVE_WAL) ?
        BDEV_WAL :
	bdev[BDEV_NEWDB] ?
	  BDEV_NEWDB :
	  bdev[BDEV_DB] && !(flags & REMOVE_DB)?
	    BDEV_DB :
	    BDEV_SLOW;

  // new logging device in new naming scheme
  // 将新盘的临时槽位转换为下次挂载所用的日志设备号。
  int new_log_dev_next =
    new_log_dev_cur == BDEV_NEWWAL ?
      BDEV_WAL :
      new_log_dev_cur == BDEV_NEWDB ?
	BDEV_DB :
        new_log_dev_cur;

  // 更换数据库盘时超级块必须随之移到新盘。
  int super_dev =
    dev_target == BDEV_NEWDB ?
      BDEV_NEWDB :
      bdev[BDEV_DB] ?
        BDEV_DB :
	BDEV_SLOW;

  // 按转换后的设备号重写日志，并把新布局写到选定的超级块设备。
  _rewrite_log_and_layout_sync_LNF_LD(
    false,
    super_dev,
    new_log_dev_cur,
    new_log_dev_next,
    flags,
    layout);
  return 0;
}

// 通过普通编码的临时文件替换一份封装的预写日志。
int BlueFS::revert_wal_to_plain(
    const std::string& dir,
    const std::string& name)
{
  int r;
  string tmp_name("__tmp_name__.log");
  FileWriter* writer = nullptr;
  FileReader* reader = nullptr;
  // we use dir for wals and name like wal; should get proper hint
  r = open_for_write(dir, tmp_name, &writer, false);
  // use normal legacy write path by marking node type to plain
  // 强制临时文件采用普通格式，避免再次封装读出的内容。
  writer->file->fnode.encoding = bluefs_node_encoding::PLAIN;
  ceph_assert(r == 0);
  // 通过正常读接口取得原文件内容，让封装读路径剥离记录头尾。
  r = open_for_read(dir, name, &reader);
  ceph_assert(r == 0);
  uint64_t offset = 0;
  uint64_t len = 1024 * 1024;
  bufferlist bl;
  // 每次按内容偏移读取至多 1 MiB，按实际读取量推进。
  while (true) {
    r = read(reader, offset, len, &bl, nullptr);
    if (r <= 0) break;
    append_try_flush(writer, bl.c_str(), bl.length());
    offset += r;
  }
  // 读到文件末尾才同步临时文件，负值也会退出循环但跳过同步。
  if (r == 0) {
    r = fsync(writer);
    ceph_assert(r == 0);
  }
  // 释放两端句柄后用临时名称替换原名。
  delete reader;
  close_writer(writer);
  // 替换的是目录项，调用方随后还需同步元数据。
  r = rename(dir, tmp_name, dir, name);
  ceph_assert(r == 0);
  return 0;
}

// 遍历预写日志目录，转换已有封装文件并更新格式版本。
int BlueFS::revert_wal_to_plain()
{
  string wal_dir("db.wal");
  auto dir_it = nodes.dir_map.find(wal_dir);
  // 缺少预写日志目录时直接结束。
  if (dir_it == nodes.dir_map.end()) {
    dout(5) << fmt::format("{} No files needed to move", __func__) << dendl;
    return 0;
  }

  // copy, so it does not change
  // 复制目录项后再遍历，重命名会改变原目录映射。
  auto dir_copy = dir_it->second->file_map;
  for (const auto& [file_name, file] : dir_copy) {
    if(file->envelope_mode()) {
      revert_wal_to_plain(wal_dir, file_name);
      // 每个替换操作单独同步，暂缓压缩到全部转换结束。
      sync_metadata(true);
      dout(10) << __func__ << fmt::format(" {} envelope mode=>plain mode", file_name) << dendl;
    } else {
      dout(10) << __func__ << fmt::format(" {} in plain mode", file_name) << dendl;
    }
  }

  // 禁用后续封装并用完整快照重新判断是否仍需封装格式。
  conf_wal_envelope_mode = false;
  // Ensure no dangling wal v2 files are inside transactions.
  _compact_log_sync_LNF_LD();
  ceph_assert(!log.uses_envelope_mode);
  // 确认没有封装依赖后重写数据库盘上的超级块。
  _write_super(BDEV_DB);

  dout(5) << fmt::format("{} success moving data", __func__) << dendl;

  return 0;
}

// 按文件号取得共享节点，首次出现时建立供后续更新填充的空节点。
BlueFS::FileRef BlueFS::_get_file(uint64_t ino)
{
  auto p = nodes.file_map.find(ino);
  if (p == nodes.file_map.end()) {
    FileRef f = ceph::make_ref<File>();
    // 文件号是索引键，节点自身的映射由调用方填入。
    nodes.file_map[ino] = f;
    // track files count in logger
    logger->set(l_bluefs_num_files, nodes.file_map.size());
    dout(30) << __func__ << " ino " << ino << " = " << f
	     << " (new)" << dendl;
    return f;
  } else {
    dout(30) << __func__ << " ino " << ino << " = " << p->second << dendl;
    return p->second;
  }
}


/**
To modify fnode both FileWriter::lock and File::lock must be obtained.
The special case is when we modify bluefs log (ino 1) or
we are compacting log (ino 0).

In any case it is enough to hold File::lock to be sure fnode will not be modified.
*/
struct lock_fnode_print {
  BlueFS::FileRef file;
  lock_fnode_print(BlueFS::FileRef file) : file(file) {};
};
std::ostream& operator<<(std::ostream& out, const lock_fnode_print& to_lock) {
  std::lock_guard l(to_lock.file->lock);
  out << to_lock.file->fnode;
  return out;
}

// 在日志锁和节点锁下撤销一个名字，最后一个链接消失才删除文件。
void BlueFS::_drop_link_DF(FileRef file)
{
  dout(20) << __func__ << " had refs " << file->refs
	   << " on " << lock_fnode_print(file) << dendl;
  ceph_assert(file->refs > 0);
  // 调用方必须同时控制事务和节点索引，才能撤销最后一条链接。
  ceph_assert(ceph_mutex_is_locked(log.lock));
  ceph_assert(ceph_mutex_is_locked(nodes.lock));

  --file->refs;
  // 仍有其他目录项时保留文件和全部分配。
  if (file->refs == 0) {
    dout(20) << __func__ << " destroying " << file->fnode << dendl;
    // 最后解除链接要求没有正在读数据的请求。
    ceph_assert(file->num_reading.load() == 0);
    // 先撤销选盘记账并记录文件删除，物理空间暂时不能复用。
    vselector->sub_usage(file->vselector_hint, file->fnode);
    log.t.op_file_remove(file->fnode.ino);
    nodes.file_map.erase(file->fnode.ino);
    logger->set(l_bluefs_num_files, nodes.file_map.size());
    // 依次锁住脏集合和文件，避免写回又把已删除节点挂回脏队列。
    std::lock_guard dl(dirty.lock);
    std::lock_guard fl(file->lock);
    // setting `deleted` is under log+nodes+dirty+file locks
    // so it is enough to held one of those locks to make sure it does not change
    // 删除标记让仍持有文件引用的写回和预分配路径跳过该节点。
    file->deleted = true;
    // 按设备暂存旧区间，等删除事务稳定后再交给释放路径。
    for (auto& r : file->fnode.extents) {
      dirty.pending_release[r.bdev].insert(r.offset, r.length);
    }
    // 尚未稳定的文件还挂在对应序号的脏链上，必须摘除。
    if (file->dirty_seq > dirty.seq_stable) {
      // retract request to serialize changes
      ceph_assert(dirty.files.count(file->dirty_seq));
      auto it = dirty.files[file->dirty_seq].iterator_to(*file);
      dirty.files[file->dirty_seq].erase(it);
      // 回到稳定序号，后续同步无需再等待这个节点的旧更新。
      file->dirty_seq = dirty.seq_stable;
    }
  }
}

// 随机读优先复用已有读缓冲，未命中时直接读入目标数组。
int64_t BlueFS::_read_random(
  FileReader *h,         ///< [in] read from here
  uint64_t off,          ///< [in] offset
  uint64_t len,          ///< [in] this many bytes
  char *out)             ///< [out] copy it here
{
  auto t0 = mono_clock::now();
  auto* buf = &h->buf;

  int64_t ret = 0;
  dout(10) << __func__ << " h " << h
           << " 0x" << std::hex << off << "~" << len << std::dec
	   << " from " << lock_fnode_print(h->file) << dendl;

  // 在途读计数覆盖缓存访问和设备读取，最后解除链接时会检查它。
  ++h->file->num_reading;

  // 普通读裁到文件末端，允许越过末端的句柄保留原请求长度。
  if (!h->ignore_eof &&
      off + len > h->file->fnode.size) {
    if (off > h->file->fnode.size)
      len = 0;
    else
      len = h->file->fnode.size - off;
    dout(20) << __func__ << " reaching (or past) eof, len clipped to 0x"
	     << std::hex << len << std::dec << dendl;
  }
  logger->inc(l_bluefs_read_random_count, 1);
  logger->inc(l_bluefs_read_random_bytes, len);

  // 共享锁保护命中区间的检查和拷贝，防止并发换入其他缓冲。
  std::shared_lock s_lock(h->lock);
  buf->bl.reassign_to_mempool(mempool::mempool_bluefs_file_reader);
  while (len > 0) {
    if (off < buf->bl_off || off >= buf->get_buf_end()) {
      // 未命中时释放缓冲锁，直接读盘不替换预读内容。
      s_lock.unlock();
      uint64_t x_off = 0;
      // 将逻辑偏移解析为物理段及段内偏移。
      auto p = h->file->fnode.seek(off, &x_off);
      ceph_assert(p != h->file->fnode.extents.end());
      // 单次读取不能跨过当前段，且最多读取 1 GiB。
      uint64_t l = std::min(p->length - x_off, len);
      //hard cap to 1GB
      l = std::min(l, uint64_t(1) << 30);
      dout(20) << __func__ << " read random 0x"
	       << std::hex << x_off << "~" << l << std::dec
	       << " of " << *p << dendl;
      int r;
      // 按配置选择直接读或对完整零块做二次确认。
      if (!cct->_conf->bluefs_check_for_zeros) {
	r = _bdev_read_random(p->bdev, p->offset + x_off, l, out,
			      h->buffered);
      } else {
	// 复读校验使用同一物理位置，结果仍直接写入目标数组。
	r = _read_random_and_check(p->bdev, p->offset + x_off, l, out,
			           h->buffered);
      }
      // 此处把底层读错误视为断言失败，成功后同步推进输入和输出位置。
      ceph_assert(r == 0);
      off += l;
      len -= l;
      ret += l;
      out += l;

      logger->inc(l_bluefs_read_random_disk_count, 1);
      logger->inc(l_bluefs_read_random_disk_bytes, l);
      // 还需读取下一段时重新加锁检查缓存覆盖范围。
      if (len > 0) {
	s_lock.lock();
      }
    } else {
      // 命中时只复制请求和缓冲剩余范围的交集。
      auto left = buf->get_buf_remaining(off);
      int64_t r = std::min(len, left);
      logger->inc(l_bluefs_read_random_buffer_count, 1);
      logger->inc(l_bluefs_read_random_buffer_bytes, r);
      dout(20) << __func__ << " left 0x" << std::hex << left
	      << " 0x" << off << "~" << len << std::dec
	      << dendl;

      auto p = buf->bl.begin();
      // 缓冲迭代器使用相对缓冲起点的偏移。
      p.seek(off - buf->bl_off);
      p.copy(r, out);
      out += r;

      dout(30) << __func__ << " result chunk (0x"
	       << std::hex << r << std::dec << " bytes):\n";
      bufferlist t;
      t.substr_of(buf->bl, off - buf->bl_off, r);
      t.hexdump(*_dout);
      *_dout << dendl;

      off += r;
      len -= r;
      ret += r;
      buf->pos += r;
    }
  }
  dout(20) << __func__ << std::hex
           << " got 0x" << ret
           << std::dec  << dendl;
  // 结束在途读计数并返回实际交付字节数。
  --h->file->num_reading;
  logger->tinc_with_max(l_bluefs_read_random_lat, mono_clock::now() - t0);
  return ret;
}

std::ostream& operator<<(
  std::ostream& out,
  const BlueFS::File::envelope_t& w) {
  out << fmt::format("[wal:{:#x}~{:x} -> file:{:#x}~{:x}/{:x}/{:x}]",
      w.content_offset, w.content_length,
      w.file_offset, w.head_len, w.content_length, w.tail_len);
  return out;
}

std::ostream& operator<<(
  std::ostream& out,
  const BlueFS::File::envelope_t::stamp_t& m) {
  out << fmt::format("0x{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}{:02x}",
      m.v[0], m.v[1], m.v[2], m.v[3], m.v[4], m.v[5], m.v[6], m.v[7]);
  return out;
}

// 扫描封装记录，重建内容偏移和含首尾标记的文件偏移之间的映射。
void BlueFS::_envmode_index_file(
  FileRef file)
{
  // 用文件系统标识和文件号重建该文件预期的尾标记。
  file->stamp = File::envelope_t::generate_stamp(super.uuid, file->fnode.ino);
  dout(10) << file << " required stamp=#" << std::hex << file->stamp << std::dec << dendl;
  uint64_t scan_ofs = 0;
  uint64_t env_ofs = 0;
  File::envelope_t flush;
  bool envelope_good;
  uint64_t file_size = file->fnode.size;
  // 忽略记录的文件末端，允许从预分配空间恢复额外的完整记录。
  FileReader *h = new FileReader(file, 4096, {.ignore_eof = true, .buffered = false});
  ceph_assert(h);
  // 扫描上限为实际分配量，每轮验证一条记录的首尾。
  while(scan_ofs < file->fnode.allocated) {
    // 用已确认的存储字节数定位下一条头部，用内容字节数建立逻辑索引。
    envelope_good = _read_envelope(h, scan_ofs, env_ofs, &flush);
    dout(20) << "envelope " << (envelope_good ? "good " : "bad ") << flush << dendl;
    if (envelope_good) {
      h->file->envelopes.push_back(flush);
      // 内容游标只累加负载，文件游标还需跨过头和尾。
      env_ofs += flush.content_length;
      scan_ofs += flush.content_length + flush.head_len + flush.tail_len;
      // 只有已封口的文件按记录长度停扫，未封口的文件继续寻找可恢复的完整记录。
      if (file->fnode.encoding == ENVELOPE_FIN) {
        if (scan_ofs > file_size) {
          dout(5) << "valid envelope but exceeds file size." << dendl;
        }
        // 当前记录已加入索引，即使越过原文件末端也保留整条，只停止读取下一条。
        if (scan_ofs >= file_size) {
          // that's it, done
          break;
        }
        // more envelopes expected
        continue;
      } else {
        // ENVELOPE, not finalized, might continue
        continue;
      }
    } else {
      // 无效记录落在已声明长度内时保留回退描述，扫描到此为止。
      if (scan_ofs < file_size) {
        // we want to accept failed envelope if we are below confirmed wal size
        h->file->envelopes.push_back(flush);
      }
      break;
    }
  }
  // 标记索引可用，内容长度只累计验证通过的记录。
  file->envelopes_indexed = true;
  file->fnode.content_size = env_ofs;
  // we need to update volume selector as file gets updated size at this point
  // 按扫描所得文件末端修正选盘用量，随后释放临时读取器。
  vselector->sub_usage(file->vselector_hint, file->fnode);
  file->fnode.size = scan_ofs;
  vselector->add_usage(file->vselector_hint, file->fnode);
  delete h;
}

// If off is above wal file size, return -1.
// On success set wal_flush_t data, return amount of bytes readable from the envelope.
// In case that some flush envelopes are corrupted, construct replacement;
// make it up so the total content in flushes matches file size.
// Replacement flush are considered valid in context of this function.
// 按内容偏移查找封装记录，返回从该处到本条内容末尾的字节数。
int BlueFS::_envmode_seek_to(
  FileReader *h,
  uint64_t lookup_ofs,
  File::envelope_t* fl_out)
{
  //1st, lets check if we already have such offset
  uint64_t env_ofs = 0;
  uint64_t file_ofs = 0;
  for (const auto& fl: h->file->envelopes) {
    // 两个地址空间都必须连续，头尾字节仅计入文件地址。
    ceph_assert(fl.content_offset == env_ofs);
    ceph_assert(fl.file_offset == file_ofs);
    // 正好命中右边界时继续找下一条记录。
    if (fl.content_offset + fl.content_length <= lookup_ofs) {
      env_ofs += fl.content_length;
      file_ofs += fl.head_len + fl.content_length + fl.tail_len;
      continue;
    }
    ceph_assert(fl.content_offset <= lookup_ofs);
    *fl_out = fl;
    return fl.content_offset + fl.content_length - lookup_ofs;
  }
  // 恰好位于内容末尾返回零，越过末尾返回负值。
  if (env_ofs == lookup_ofs) {
    // asking exactly for EOF
    return 0;
  }
  return -1;
}

// 从小端长度定位尾标记，验证记录是否属于正在扫描的文件。
bool BlueFS::_read_envelope(
  FileReader *h,
  uint64_t file_ofs,
  uint64_t env_ofs,
  File::envelope_t* fl)
{
  ceph_le64 flush_length_le;
  File::envelope_t::stamp_t stamp;
  static_assert(File::envelope_t::head_size() == sizeof(flush_length_le));
  int64_t r = _read(h, file_ofs, File::envelope_t::head_size(), nullptr, (char*)&flush_length_le);
  // 读不全长度字段时无法定位尾部，转入回退路径。
  if (r != File::envelope_t::head_size()) goto fail;
  // 跳过头部和声明的负载长度，只读取末尾的文件标记。
  r = _read(h, file_ofs + File::envelope_t::head_size() + flush_length_le,
    File::envelope_t::tail_size(), nullptr, (char*)&stamp);
  // 尾部短读或标记不符都不能确认为完整封装。
  if (r != File::envelope_t::tail_size()) goto fail;
  if (0 != memcmp(&stamp.v, &h->file->stamp.v, sizeof(stamp.v))) goto fail;
  dout(20) << __func__ << " read.len=0x" << std::hex << flush_length_le << " read.stamp=#"
    << stamp << std::dec << dendl;
  // 保存两种起点，读取内容时需要跳过固定长度的头。
  fl->content_offset = env_ofs;
  fl->file_offset = file_ofs;
  fl->head_len = File::envelope_t::head_size();
  fl->tail_len = File::envelope_t::tail_size();
  fl->content_length = flush_length_le;
  dout(20) << __func__ << " envelope: " << *fl << dendl;
  return true;
  fail:
  dout(20) << __func__ << "read.len=0x" << std::hex << flush_length_le << " read.stamp=#" << stamp
    << " required stamp=#" << h->file->stamp << std::dec << dendl;
  // technically, we could scan for missing flushes....
  fl->content_offset = env_ofs;
  fl->file_offset = file_ofs;
  // 失败描述不扣除首尾，按已知文件长度或分配末端描述剩余范围。
  fl->head_len = 0;
  fl->tail_len = 0;
  fl->content_length = file_ofs < h->file->fnode.size
    ? h->file->fnode.size - file_ofs
    : h->file->fnode.allocated - file_ofs;
  dout(10) << __func__ << " failed to find envelope, created artificial: " << *fl << dendl;
  return false;
}

// 按调用方可见的内容位置跨封装读取，隐藏每条记录的头尾。
int64_t BlueFS::_read_envmode(
  FileReader *h,         ///< [in] read from here
  uint64_t off_req,      ///< [in] offset
  size_t len_req,        ///< [in] this many bytes
  bufferlist *outbl,     ///< [out] optional: reference the result here
  char *out)             ///< [out] optional: or copy it here
{
  // 必须先完成挂载扫描，才能按内容位置定位。
  ceph_assert(h->file->envelopes_indexed);
  dout(10) << __func__ << " h " << h << " offset: 0x"
    << off_req << std::hex << "~" << len_req << std::hex << dendl;
  if (outbl) {
    outbl->clear();
  }
  uint64_t off = off_req;
  int64_t r = 0;
  while (off < off_req + len_req) {
    File::envelope_t fl;
    // 每跨过一条封装都需重新查询可连续读取的范围。
    int64_t readable = _envmode_seek_to(h, off, &fl);
    // 到达末尾或越界都停止，保留前面已经读到的字节。
    if (readable == 0) {
      // we apparently read everything
      break;
    }
    // 查找越界时结束遍历，不把查找函数的负值当作设备错误。
    if (readable < 0) {
      dout(10) << fmt::format("{} invalid wal flush", __func__) << dendl;
      break;
    }
    // 本轮读取不能跨入尾标记，也不能超过原请求。
    readable = std::min(uint64_t(readable), off_req + len_req - off);
    dout(20) << fmt::format("{} wal:{:#x}~{:#x} -> file:{:#x}~{:#x}/{:#x}/{:#x}",
      __func__, fl.content_offset, fl.content_length, fl.file_offset, fl.head_len, fl.content_length, fl.tail_len) << dendl;
    ceph_assert(fl.content_offset <= off && off < fl.content_offset + fl.content_length);
    // 加上头长和内容内偏移，得到普通文件读取所需的偏移。
    uint64_t file_off = fl.file_offset + fl.head_len + (off - fl.content_offset);
    bufferlist res;
    // 临时链表接收单次结果，连续数组则直接写到已交付内容之后。
    r = _read(h, file_off, readable, outbl ? &res : nullptr,
              out ? out + (off - off_req) : nullptr);
    // 底层读取失败时退出循环，由已交付字节数决定是否返回错误。
    if (r < 0) {
      dout(10) << fmt::format("{} read failed with {:#d}", __func__, r) << dendl;
      break;
    }
    // 将本条结果接到先前记录之后，避免下一次读取清空累计输出。
    if (outbl) {
      outbl->append(res);//claim_append(res);
    }
    off += r;
  }
  // even if we had read error, prefer returning read size of successful reads,
  // let next iteration get error
  // 已交付部分内容时优先返回短读长度，首轮失败才保留负值。
  if ((r >= 0) || (off - off_req > 0)) {
    r = off - off_req;
    dout(20) << __func__ << std::hex << " got 0x" << r << std::dec  << dendl;
  }
  return r;
}

// 通过读句柄的对齐缓冲提供顺序读、切片引用和预读。
int64_t BlueFS::_read(
  FileReader *h,         ///< [in] read from here
  uint64_t off,          ///< [in] offset
  size_t len,            ///< [in] this many bytes
  bufferlist *outbl,     ///< [out] optional: reference the result here
  char *out)             ///< [out] optional: or copy it here
{
  auto t0 = mono_clock::now();
  FileReaderBuffer *buf = &(h->buf);

  // 两个输出都为空表示只填入缓存。
  bool prefetch = !outbl && !out;
  dout(10) << __func__ << " h " << h
           << " 0x" << std::hex << off << "~" << len << std::dec
	   << " from " << lock_fnode_print(h->file)
	   << (prefetch ? " prefetch" : "")
	   << dendl;

  // 读取期间保留在途标记，直到所有缓冲片段都处理完。
  ++h->file->num_reading;

  // 普通请求只交付文件长度内的数据，日志扫描可忽略该限制。
  if (!h->ignore_eof &&
      off + len > h->file->fnode.size) {
    if (off > h->file->fnode.size)
      len = 0;
    else
      len = h->file->fnode.size - off;
    dout(20) << __func__ << " reaching (or past) eof, len clipped to 0x"
	     << std::hex << len << std::dec << dendl;
  }
  logger->inc(l_bluefs_read_count, 1);
  logger->inc(l_bluefs_read_bytes, len);
  if (prefetch) {
    logger->inc(l_bluefs_read_prefetch_count, 1);
    logger->inc(l_bluefs_read_prefetch_bytes, len);
  }

  // 本次读取从空结果开始，循环内再逐段追加。
  if (outbl)
    outbl->clear();

  int64_t ret = 0;
  // 共享锁允许多个读取者复用同一段缓存。
  std::shared_lock s_lock(h->lock);
  while (len > 0) {
    size_t left;
    if (off < buf->bl_off || off >= buf->get_buf_end()) {
      // 缓冲未命中要换成独占锁，先释放共享锁以免互相等待。
      s_lock.unlock();
      std::unique_lock u_lock(h->lock);
      buf->bl.reassign_to_mempool(mempool::mempool_bluefs_file_reader);
      // 换锁间隙其他读者可能已填好所需区间，必须复查。
      if (off < buf->bl_off || off >= buf->get_buf_end()) {
        // if precondition hasn't changed during locking upgrade.
        buf->bl.clear();
        // 缓冲起点向下对齐，保留请求所在首块的前缀。
        buf->bl_off = off & super.block_mask();
        uint64_t x_off = 0;
        auto p = h->file->fnode.seek(buf->bl_off, &x_off);
	// 找不到后续分配时返回已读长度，重放可据此识别短读。
	if (p == h->file->fnode.extents.end()) {
	  dout(5) << __func__ << " reading less then required "
		  << ret << "<" << ret + len << dendl;
	  break;
	}

        // 把块内前缀计入需求再向上取整，至少尝试覆盖预读窗口。
        uint64_t want = round_up_to(len + (off & ~super.block_mask()),
				    super.block_size);
        want = std::max(want, buf->max_prefetch);
        // 实际读量还受当前物理段余量和单次读取上限约束。
        uint64_t l = std::min(p->length - x_off, want);
        //hard cap to 1GB
	l = std::min(l, uint64_t(1) << 30);
        uint64_t eof_offset = round_up_to(h->file->fnode.size, super.block_size);
        // 普通读最多预取到包含文件末尾的那个块。
        if (!h->ignore_eof &&
	    buf->bl_off + l > eof_offset) {
	  // 将预读范围裁到对齐后的文件末端，实际交付仍受原始长度限制。
	  l = eof_offset - buf->bl_off;
        }
        dout(20) << __func__ << " fetching 0x"
                 << std::hex << x_off << "~" << l << std::dec
                 << " of " << *p << dendl;
	int r;
	// when reading BlueFS log (only happens on startup) use non-buffered io
	// it makes it in sync with logic in _flush_range()
	// 按配置选择是否对可疑零块复读，设备上下文按实际盘号选择。
	if (!cct->_conf->bluefs_check_for_zeros) {
	  r = _bdev_read(p->bdev, p->offset + x_off, l, &buf->bl, ioc[p->bdev],
			 h->buffered);
	} else {
	  r = _read_and_check(
	    p->bdev, p->offset + x_off, l, &buf->bl, ioc[p->bdev],
	    h->buffered);
	}
	logger->inc(l_bluefs_read_disk_count, 1);
	logger->inc(l_bluefs_read_disk_bytes, l);

        // 设备读取必须成功，短读另由映射耗尽分支处理。
        ceph_assert(r == 0);
      }
      // 恢复共享锁后回到循环顶部，重新核对缓冲是否仍覆盖请求。
      u_lock.unlock();
      // 换回共享锁的间隙其他读取者可能再次替换缓存。
      s_lock.lock();
      // we should recheck if buffer is valid after lock downgrade
      continue; 
    }
    left = buf->get_buf_remaining(off);
    dout(20) << __func__ << " left 0x" << std::hex << left
             << " len 0x" << len << std::dec << dendl;

    // 本轮只消费缓存和请求共同覆盖的字节。
    int64_t r = std::min(len, left);
    if (outbl) {
      bufferlist t;
      // 链表输出引用已有片段，避免复制底层数据。
      t.substr_of(buf->bl, off - buf->bl_off, r);
      outbl->claim_append(t);
    }
    // 连续数组输出需要拷贝，并为下一段推进目标指针。
    if (out) {
      auto p = buf->bl.begin();
      p.seek(off - buf->bl_off);
      p.copy(r, out);
      out += r;
    }

    dout(30) << __func__ << " result chunk (0x"
             << std::hex << r << std::dec << " bytes):\n";
    bufferlist t;
    t.substr_of(buf->bl, off - buf->bl_off, r);
    t.hexdump(*_dout);
    *_dout << dendl;

    // 即使只预读也推进已处理长度和句柄游标。
    off += r;
    len -= r;
    ret += r;
    buf->pos += r;
  }

  dout(20) << __func__ << std::hex
           << " got 0x" << ret
           << std::dec  << dendl;
  // 若请求链表输出，其字节数必须与返回值一致。
  ceph_assert(!outbl || (int)outbl->length() == ret);
  --h->file->num_reading;
  logger->tinc_with_max(l_bluefs_read_lat, mono_clock::now() - t0);
  return ret;
}

// 将文件缓存失效请求转换为设备上的物理区间。
void BlueFS::invalidate_cache(FileRef f, uint64_t offset, uint64_t length)
{
  // 失效操作期间用文件锁固定映射，避免截断改变段边界。
  std::lock_guard l(f->lock);
  dout(10) << __func__ << " file " << f->fnode
	   << " 0x" << std::hex << offset << "~" << length << std::dec
           << dendl;
  // 起点不对齐时下移到块首，并单独向上取整长度。
  if (offset & ~super.block_mask()) {
    offset &= super.block_mask();
    length = round_up_to(length, super.block_size);
  }
  uint64_t x_off = 0;
  // 这里只定位一次，循环虽递减剩余长度，但没有推进段迭代器或重置段内偏移。
  auto p = f->fnode.seek(offset, &x_off);
  while (length > 0 && p != f->fnode.extents.end()) {
    uint64_t x_len = std::min(p->length - x_off, length);
    // 设备接口接收物理偏移，长度不能超过定位段中的剩余字节。
    bdev[p->bdev]->invalidate_cache(p->offset + x_off, x_len);
    dout(20) << __func__  << " 0x" << std::hex << x_off << "~" << x_len
             << std:: dec << " of " << *p << dendl;
    offset += x_len;
    length -= x_len;
  }
}


// 按最大分配单位估算事务空间，为编码和块对齐留出余量。
uint64_t BlueFS::_estimate_transaction_size(bluefs_transaction_t* t)
{
  uint64_t max_alloc_size = std::max(alloc_size[BDEV_WAL],
				     std::max(alloc_size[BDEV_DB],
					      alloc_size[BDEV_SLOW]));

  // conservative estimate for final encoded size
  return round_up_to(t->op_bl.length() + super.block_size * 2, max_alloc_size);
}

// 构造新日志的引导事务，先描述后续区间再跳到快照起点。
uint64_t BlueFS::_make_initial_transaction(uint64_t start_seq,
                                           bluefs_fnode_t& fnode,
                                           uint64_t expected_final_size,
                                           bufferlist* out)
{
  bluefs_transaction_t t0(super.uuid, start_seq);
  t0.op_init();
  // 增量只需补入超级块尚未描述的日志映射。
  t0.op_file_update_inc(fnode);
  // 跳转操作编码长度固定，估算阶段可以先用占位的目标偏移。
  t0.op_jump(start_seq, expected_final_size); // this is a fixed size op,
                                              // hence it's valid with fake
                                              // params for overall txc size
                                              // estimation
  // 未提供输出缓冲时只估算大小，供调用方先分配引导区。
  if (!out) {
    return _estimate_transaction_size(&t0);
  }

  ceph_assert(expected_final_size > 0);
  out->reserve(expected_final_size);
  encode(t0, *out);
  // make sure we're not wrong aboth the size
  // 编码必须放得进预留区，补零后快照才能落在约定位置。
  ceph_assert(out->length() <= expected_final_size);
  _pad_bl(*out, expected_final_size);
  return expected_final_size;
}

// 用节点数量和平均名称长度估算压缩后的日志规模。
uint64_t BlueFS::_estimate_log_size_N()
{
  // 在节点锁内取得文件和目录数量，避免与增删目录项并发。
  std::lock_guard nl(nodes.lock);
  int avg_dir_size = 40;  // fixme
  int avg_file_size = 12;
  uint64_t size = 4096 * 2;
  size += nodes.file_map.size() * (1 + sizeof(bluefs_fnode_t));
  size += nodes.dir_map.size() * (1 + avg_dir_size);
  // 除节点本身还要估算把文件名链接到目录的记录。
  size += nodes.file_map.size() * (1 + avg_dir_size + avg_file_size);
  return round_up_to(size, super.block_size);
}

// 显式压缩也遵守恢复期间的禁用开关。
void BlueFS::compact_log()/*_LNF_LD_NF_D*/
{
  if (!cct->_conf->bluefs_replay_recovery_disable_compact) {
    // 按配置选择全程持锁重写或允许并行追加的压缩方式。
    if (cct->_conf->bluefs_compact_log_sync) {
      _compact_log_sync_LNF_LD();
    } else {
      _compact_log_async_LD_LNF_D();
    }
  }
}

// 同时检查日志绝对大小和相对快照的膨胀比例。
bool BlueFS::_should_start_compact_log_L_N()
{
  // 有压缩正在执行时跳过本次触发。
  if (log_is_compacting.load() == true) {
    // compaction is already running
    return false;
  }
  uint64_t current;
  {
    // 在日志锁内读取当前长度，释放后再取节点锁估算快照。
    std::lock_guard ll(log.lock);
    current = log.writer->file->fnode.size;
  }
  uint64_t expected = _estimate_log_size_N();
  float ratio = (float)current / (float)expected;
  dout(10) << __func__ << " current 0x" << std::hex << current
	   << " expected " << expected << std::dec
	   << " ratio " << ratio
	   << dendl;
  // 任一阈值未达到都保留现有日志。
  if (current < cct->_conf->bluefs_log_compact_min_size ||
      ratio < cct->_conf->bluefs_log_compact_min_ratio) {
    return false;
  }
  return true;
}

// 把文件、目录和链接编码成完整快照，迁移时同时转换设备编号。
void BlueFS::_compact_log_dump_metadata_NF(bluefs_transaction_t *t,
					int bdev_update_flags,
                                        uint64_t capture_before_seq)
{
  dout(20) << __func__ << dendl;

  // 节点锁固定遍历期间的目录关系和文件集合。
  std::lock_guard nl(nodes.lock);
  bool all_files_plain = true;
  for (auto& [ino, file_ref] : nodes.file_map) {
    // 一号文件由引导事务描述，不能重复写入普通文件快照。
    if (ino == 1)
      continue;
    ceph_assert(ino > 1);
    // 逐文件锁定映射，避免写回或截断改变正在编码的区间。
    std::lock_guard fl(file_ref->lock);
    if (bdev_update_flags) {
      for(auto& e : file_ref->fnode.extents) {
        auto bdev = e.bdev;
        auto bdev_new = bdev;
        // 移除日志盘之前，普通文件必须已迁出该盘。
        ceph_assert(!((bdev_update_flags & REMOVE_WAL) && bdev == BDEV_WAL));
        // 按旧盘号判断角色变化，避免对转换后的编号再次转换。
        if ((bdev_update_flags & RENAME_SLOW2DB) && bdev == BDEV_SLOW) {
	  bdev_new = BDEV_DB;
        }
        if ((bdev_update_flags & RENAME_DB2SLOW) && bdev == BDEV_DB) {
	  bdev_new = BDEV_SLOW;
        }
        // 临时数据库盘要替代旧盘，旧盘只能移除或降为慢盘之一。
        if (bdev == BDEV_NEWDB) {
	  // REMOVE_DB xor RENAME_DB
	  ceph_assert(!(bdev_update_flags & REMOVE_DB) != !(bdev_update_flags & RENAME_DB2SLOW));
	  ceph_assert(!(bdev_update_flags & RENAME_SLOW2DB));
	  bdev_new = BDEV_DB;
        }
        // 新日志盘接替原有日志盘的正式编号。
        if (bdev == BDEV_NEWWAL) {
	  ceph_assert(bdev_update_flags & REMOVE_WAL);
	  bdev_new = BDEV_WAL;
        }
        e.bdev = bdev_new;
      }
    }
    if (capture_before_seq == 0 || file_ref->dirty_seq < capture_before_seq) {
      dout(20) << __func__ << " op_file_update " << file_ref->fnode << dendl;
    } else {
      dout(20) << __func__ << " op_file_update just modified, dirty_seq="
               << file_ref->dirty_seq << " " << file_ref->fnode << dendl;
    }
    // 序号比较仅影响上面的日志输出，所有普通节点都会写入快照。
    t->op_file_update(file_ref->fnode);
    // 保留封装依赖，防止还有旧文件时把超级块版本降到普通格式。
    if (file_ref->envelope_mode()) {
      all_files_plain = false;
    }
  }
  // 已无封装文件时，格式版本只需考虑当前写入配置。
  if (all_files_plain) {
    // we are free to select now
    log.uses_envelope_mode = conf_wal_envelope_mode;
  }
  for (auto& [path, dir_ref] : nodes.dir_map) {
    dout(20) << __func__ << " op_dir_create " << path << dendl;
    // 先建立目录，再把其中各名称链接到已编码的文件号。
    t->op_dir_create(path);
    for (auto& [fname, file_ref] : dir_ref->file_map) {
      dout(20) << __func__ << " op_dir_link " << path << "/" << fname
	       << " to " << file_ref->fnode.ino << dendl;
      // 文件内容已按文件号记录，目录项只需保存名称与文件号的关系。
      t->op_dir_link(path, fname, file_ref->fnode.ino);
    }
  }
}

// 同步压缩沿用当前布局，允许日志空间不足时换盘。
void BlueFS::_compact_log_sync_LNF_LD()
{
  dout(10) << __func__ << dendl;
  uint8_t prefer_bdev;
  {
    // 在日志锁下取得当前日志的首选设备。
    std::lock_guard ll(log.lock);
    prefer_bdev =
      vselector->select_prefer_bdev(log.writer->file->vselector_hint);
  }
  // 当前和持久设备号相同，无需转换普通文件的设备编号。
  _rewrite_log_and_layout_sync_LNF_LD(true,
    BDEV_DB,
    prefer_bdev,
    prefer_bdev,
    0,
    super.memorized_layout);
  logger->inc(l_bluefs_log_compactions);
}

/*
 * SYNC LOG COMPACTION
 *
 * 0. Lock the log completely through the whole procedure
 *
 * 1. Build new log. It will include log's starter and compacted metadata
 *    body. Jump op appended to the starter will link the pieces together.
 *
 * 2. Write out new log's content
 *
 * 3. Write out new superblock. This includes relevant device layout update.
 *
 * 4. Finalization. Old space release.
 */

// 同步重写日志与布局，先持久化新日志再切换超级块入口。
void BlueFS::_rewrite_log_and_layout_sync_LNF_LD(bool permit_dev_fallback,
					 int super_dev,
					 int log_dev,
					 int log_dev_new,
					 int flags,
					 std::optional<bluefs_layout_t> layout)
{
  // we substitute log_dev with log_dev_new for new allocations below
  // and permitting fallback allocations prevents such a substitution
  // 允许跨盘回退时不能再假定所有区间都转换到同一设备号。
  ceph_assert((permit_dev_fallback && log_dev == log_dev_new) ||
              !permit_dev_fallback);

  dout(10) << __func__ << " super_dev:" << super_dev
                       << " log_dev:" << log_dev
                       << " log_dev_new:" << log_dev_new
		       << " flags:" << flags
		       << " seq:" << log.seq_live
		       << dendl;
  utime_t mtime = ceph_clock_now();
  uint64_t starter_seq = 1;

  // Part 0.
  // Lock the log totally till the end of the procedure
  // 日志锁覆盖快照、写盘和入口切换，期间不能追加其他事务。
  std::lock_guard ll(log.lock);
  auto t0 = mono_clock::now();

  File *log_file = log.writer->file.get();
  // Capturing entire state. Dump anything that has been stored there.
  // 完整快照将包含内存状态，丢弃待编码的旧操作串。
  log.t.reset(super.uuid);
  // From now on, no changes to log.t are permitted until we finish rewriting log.
  // Can allow dirty to remain dirty - log.seq_live will not change.

  //
  // Part 1.
  // Build new log starter and compacted metadata body
  // 1.1. Build full compacted meta transaction.
  //      Encode a bluefs transaction that dumps all of the in-memory fnodes
  //      and names.
  //      This might be pretty large and its allocation map can exceed
  //      superblock size. Hence instead we'll need log starter part which
  //      goes to superblock and refers that new meta through op_update_inc.
  // 1.2.  Allocate space for the above transaction
  //       using its size estimation.
  // 1.3.  Allocate the space required for the starter part of the new log.
  //       It should be small enough to fit into superblock.
  // 1.4   Building new log persistent fnode representation which will
  //       finally land to disk.
  //       Depending on input parameters we might need to perform device ids
  //       rename - runtime and persistent replicas should be different when we
  //       are in the device migration process.
  // 1.5   Store starter fnode to run-time superblock, to be written out later.
  //       It doesn't contain compacted meta to fit relevant alocation map into
  //       superblock.
  // 1.6   Proceed building new log persistent fnode representation.
  //       Will add log tail with compacted meta extents from 1.1.
  //       Device rename applied as well
  //
  // 1.7.  Encode new log fnode starter,
  //       It will include op_init, new log's op_update_inc
  //       and jump to the compacted meta transaction beginning.
  //       Superblock will reference this starter part
  //
  // 1.8.  Encode compacted meta transaction,
  //       extend the transaction with a jump to proper sequence no
  //


  // 1.1 Build full compacted meta transaction
  bluefs_transaction_t compacted_meta_t(super.uuid, starter_seq + 1);
  // 用迁移标志生成普通节点和目录的完整快照。
  _compact_log_dump_metadata_NF(&compacted_meta_t, flags, 0);

  // 1.2 Allocate the space required for the compacted meta transaction
  // 除快照本身还要预留后续追加所需的日志空间。
  uint64_t compacted_meta_need =
    _estimate_transaction_size(&compacted_meta_t) +
      cct->_conf->bluefs_max_log_runway;

  dout(20) << __func__ << " compacted_meta_need " << compacted_meta_need << dendl;

  bluefs_fnode_t fnode_tail;
  // 先分配主体，才能根据实际区间数估算引导事务大小。
  int r = _allocate(log_dev, compacted_meta_need, 0, &fnode_tail, nullptr, 0,
    permit_dev_fallback);
  // 同步重写要求新旧日志暂时同时占有空间，分配失败会触发断言。
  ceph_assert(r == 0);


  // 1.3 Allocate the space required for the starter part of the new log.
  // estimate new log fnode size to be referenced from superblock
  // hence use dummy fnode and jump parameters
  // 空输出表示只计算引导区所需字节数。
  uint64_t starter_need = _make_initial_transaction(starter_seq, fnode_tail, 0, nullptr);

  bluefs_fnode_t fnode_starter(log_file->fnode.ino, 0, mtime);
  // 单独分配较小的引导区，限制超级块内需要保存的映射规模。
  r = _allocate(log_dev, starter_need, 0, &fnode_starter, nullptr, 0,
    permit_dev_fallback);
  ceph_assert(r == 0);

  // 1.4 Building starter fnode
  bluefs_fnode_t fnode_persistent(fnode_starter.ino, 0, mtime);
  // 复制引导映射，迁移时只在持久化副本上替换设备号。
  for (auto p : fnode_starter.extents) {
    // rename device if needed - this is possible when fallback allocations
    // are prohibited only. Which means every extent is targeted to the same
    // device and we can unconditionally update them.
    if (log_dev != log_dev_new) {
      dout(10) << __func__ << " renaming log extents to "
               << log_dev_new << dendl;
      p.bdev = log_dev_new;
    }
    fnode_persistent.append_extent(p);
  }

  // 1.5 Store starter fnode to run-time superblock, to be written out later
  // 超级块仅保存引导区，剩余区间由首条事务补齐。
  super.log_fnode = fnode_persistent;

  // 1.6 Proceed building new log persistent fnode representation
  // we'll build incremental update starting from this point
  // 固定增量起点，之后加入的主体区间才进入引导事务。
  fnode_persistent.reset_delta();
  // 主体区间也要使用下次挂载对应的盘号，避免重放时查找临时槽位。
  for (auto p : fnode_tail.extents) {
    // rename device if needed - this is possible when fallback allocations
    // are prohibited only. Which means every extent is targeted to the same
    // device and we can unconditionally update them.
    if (log_dev != log_dev_new) {
      dout(10) << __func__ << " renaming log extents to "
               << log_dev_new << dendl;
      p.bdev = log_dev_new;
    }
    fnode_persistent.append_extent(p);
  }

  // 1.7 Encode new log fnode
  // This will flush incremental part of fnode_persistent only.
  bufferlist starter_bl;
  // 用最终设备号编码引导记录，跳转位置为预留的引导区长度。
  _make_initial_transaction(starter_seq, fnode_persistent, starter_need, &starter_bl);

  // 1.8 Encode compacted meta transaction
  dout(20) << __func__ << " op_jump_seq " << log.seq_live << dendl;
  // hopefully "compact_meta_need" estimation provides enough extra space
  // for this op, assert below if not
  // 让重放在快照之后接回压缩前的日志序号进度。
  compacted_meta_t.op_jump_seq(log.seq_live);

  bufferlist compacted_meta_bl;
  encode(compacted_meta_t, compacted_meta_bl);
  // 快照按块补齐，编码结果不能超出已分配范围。
  _pad_bl(compacted_meta_bl);
  ceph_assert(compacted_meta_bl.length() <= compacted_meta_need);

  //
  // Part 2
  // Write out new log's content
  // 2.1. Build the full runtime new log's fnode
  //
  // 2.2. Write out new log's
  //
  // 2.3. Do flush and wait for completion through flush_bdev()
  //
  // 2.4. Finalize log update
  //      Update all sequence numbers
  //

  // 2.1 Build the full runtime new log's fnode
  bluefs_fnode_t old_log_fnode;
  // 运行时拼接仍使用当前设备号，保证这次写入能找到实际设备。
  old_log_fnode.swap(fnode_starter);
  old_log_fnode.clone_extents(fnode_tail);
  old_log_fnode.reset_delta();
  // 交换后局部变量保留旧日志区间，供切换成功后回收。
  log_file->fnode.swap(old_log_fnode);

  // 2.2 Write out new log's content
  // Get rid off old writer
  // 排空旧写句柄，再从新映射的起点依次追加引导和快照。
  _close_writer(log.writer);
  // Make new log writer and stage new log's content writing
  log.writer = _create_writer(log_file);
  // 先追加引导记录再追加快照，使实际顺序与跳转偏移一致。
  log.writer->append(starter_bl);
  log.writer->append(compacted_meta_bl);

  // 2.3 Do flush and wait for completion through flush_bdev()
  // 无参刷新不检查句柄，启用 HAVE_LIBAIO 且使用异步写时须在此先等新日志写完。
  _flush_special(log.writer);
#ifdef HAVE_LIBAIO
  if (!cct->_conf->bluefs_sync_write) {
    list<aio_t> completed_ios;
    _claim_completed_aios(log.writer, &completed_ios);
    _wait_for_aio(log.writer);
    completed_ios.clear();
  }
#endif
  // 刷新新日志所在设备后才允许超级块指向它。
  _flush_bdev();

  // 2.4 Finalize log update
  // 对齐后续日志和脏文件序号，再按新旧映射调整用量。
  ++log.seq_live;
  dirty.seq_live = log.seq_live;
  vselector->sub_usage(log_file->vselector_hint, old_log_fnode);
  vselector->add_usage(log_file->vselector_hint, log_file->fnode);

  // Part 3.
  // Write out new superblock to reflect all the changes.
  //

  // 把新布局和引导映射一起写入指定设备并刷新。
  super.memorized_layout = layout;
  _write_super(super_dev);
  _flush_bdev();

  // we're mostly done
  dout(10) << __func__ << " log extents " << log_file->fnode.extents << dendl;

  // Part 4
  // Finalization. Release old space.
  //
  {
    dout(10) << __func__
             << " release old log extents " << old_log_fnode.extents
             << dendl;
    // 在脏集合锁下登记旧日志区间，交给后续同步批次释放。
    std::lock_guard dl(dirty.lock);
    for (auto& r : old_log_fnode.extents) {
      dirty.pending_release[r.bdev].insert(r.offset, r.length);
    }
  }
  logger->tinc_with_max(l_bluefs_compaction_lock_lat, mono_clock::now() - t0);
}

/*
 * ASYNC LOG COMPACTION
 *
 * 0. Lock the log and forbid its extension. The former covers just
 *    a part of the below procedure while the latter spans over it
 *    completely.
 * 1. Allocate a new extent to continue the log, and then log an event
 *    that jumps the log write position to the new extent.  At this point, the
 *    old extent(s) won't be written to, and reflect everything to compact.
 *    New events will be written to the new region that we'll keep.
 *    The latter will finally become new log tail on compaction completion.
 *
 * 2. Build new log. It will include log's starter, compacted metadata
 *    body and the above tail. Jump ops appended to the starter and meta body
 *    will link the pieces togather. Log's lock is releases in the mid of the
 *    process to permit parallel access to it.
 *
 * 3. Write out new log's content.
 *
 * 4. Write out new superblock to reflect all the changes.
 *
 * 5. Apply new log fnode, log is locked for a while.
 *
 * 6. Finalization. Clean up, old space release and total unlocking.
 */

// 异步压缩让新旧日志共用追加尾部，重写前缀时仍可接收新事务。
void BlueFS::_compact_log_async_LD_LNF_D() //also locks FW for new_writer
{
  dout(10) << __func__ << dendl;
  utime_t mtime = ceph_clock_now();
  uint64_t starter_seq = 1;
  uint64_t old_log_jump_to = 0;

  // Part 0.
  // Lock the log and forbid its expansion and other compactions

  // lock log's run-time structures for a while
  // 先独占日志，确定旧前缀的结束位置。
  log.lock.lock();

  // Extension only happens on the flush path; if the runway is short for
  // the pending transaction, flush it - that extends the log as a side
  // effect (see _flush_and_sync_log_LD).
  // 若剩余空间紧张，先放锁走常规同步扩展路径再重新取锁。
  if (_need_extend_log() > 0) {
    // 常规同步会自行获取日志锁，调用前先解除当前持锁状态。
    log.lock.unlock();
    _flush_and_sync_log_LD();
    log.lock.lock();
  }

  // only one compaction allowed at one time
  // 原子抢占压缩资格，失败者释放日志锁退出。
  bool old_is_comp = std::atomic_exchange(&log_is_compacting, true);
  if (old_is_comp) {
    dout(10) << __func__ << " ongoing" <<dendl;
    // 已有压缩者负责切换入口，本次退出前显式释放日志锁。
    log.lock.unlock();
    return;
  }
  auto t0 = mono_clock::now();

  // Part 1.
  // Prepare current log for jumping into it.
  // 1. Allocate extent
  // 2. Update op to log
  // 3. Jump op to log
  // During that, no one else can write to log, otherwise we risk jumping backwards.
  // We need to sync log, because we are injecting discontinuity, and writer is not prepared for that.

  //signal _extend_log that expansion of log is temporary inacceptable
  // 禁止其他同步者扩展日志，保持两份映射共用的尾部不变。
  bool old_forbidden = atomic_exchange(&log_forbidden_to_expand, true);
  ceph_assert(old_forbidden == false);

  //
  // Part 1.
  // Prepare current log for jumping into it.
  // 1.1. Allocate extent
  // 1.2. Save log's fnode extents and add new extents
  // 1.3. Update op to log
  // 1.4. Jump op to log
  // During that, no one else can write to log, otherwise we risk jumping backwards.
  // We need to sync log, because we are injecting discontinuity, and writer is not prepared for that.

  // 1.1 allocate new log extents and store them at fnode_tail
  File *log_file = log.writer->file.get();

  // 旧日志已分配末端就是新追加区在旧地址空间的起点。
  old_log_jump_to = log_file->fnode.get_allocated();
  bluefs_fnode_t fnode_tail;
  dout(10) << __func__ << " old_log_jump_to 0x" << std::hex << old_log_jump_to
           << " need 0x" << cct->_conf->bluefs_max_log_runway << std::dec << dendl;
  // 为压缩期间到来的事务单独预留一段空间。
  int r = _allocate(vselector->select_prefer_bdev(log_file->vselector_hint),
		    cct->_conf->bluefs_max_log_runway,
                    0,
                    &fnode_tail);
  ceph_assert(r == 0);

  // 1.2 save log's fnode extents and add new extents
  // 保存不含共享尾部的旧映射，只能回收这一部分。
  bluefs_fnode_t old_log_fnode(log_file->fnode);
  // 当前日志先接入新尾部，更新选盘器看到的分配量。
  log_file->fnode.clone_extents(fnode_tail);
  //adjust usage as flush below will need it
  vselector->sub_usage(log_file->vselector_hint, old_log_fnode);
  vselector->add_usage(log_file->vselector_hint, log_file->fnode);
  dout(10) << __func__ << " log extents " << log_file->fnode.extents << dendl;

  // 1.3 update the log file change and log a jump to the offset where we want to
  // write the new entries
  // 把新增映射和跳转一起记入旧日志，切换前仍能从旧入口恢复。
  log.t.op_file_update_inc(log_file->fnode);

  // 1.4 jump to new position should mean next seq
  // 即使旧日志末端还有空隙，下一笔记录也要从共用尾部起写。
  log.t.op_jump(log.seq_live + 1, old_log_jump_to);
  // 记下分界事务序号，供新快照接回并发写入的记录。
  uint64_t seq_now = log.seq_live;
  // we need to flush all bdev because we will be streaming all dirty files to log
  // TODO - think - if _flush_and_sync_log_jump will not add dirty files nor release pending allocations
  // then flush_bdev() will not be necessary
  tracepoint_async_compact(1);
  // 先刷新设备，再同步跳转事务并移动当前写指针。
  _flush_bdev();
  tracepoint_async_compact(2);
  // 同步并推进旧日志写位置后，释放日志锁才不会让新事务写入旧前缀。
  _flush_and_sync_log_jump_D(old_log_jump_to);

  //
  // Part 2.
  // Build new log starter and compacted metadata body
  // 2.1.  Build full compacted meta transaction.
  //       While still holding the lock, encode a bluefs transaction
  //       that dumps all of the in-memory fnodes and names.
  //       This might be pretty large and its allocation map can exceed
  //       superblock size. Hence instead we'll need log starter part which
  //       goes to superblock and refers that new meta through op_update_inc.
  // 2.2.  After releasing the lock allocate space for the above transaction
  //       using its size estimation.
  //       Then build tailing list of extents which consists of these
  //       newly allocated extents followed by ones from Part 1.
  // 2.3.  Allocate the space required for the starter part of the new log.
  //       It should be small enough to fit into superblock.
  //       Effectively we start building new log fnode here.
  // 2.4.  Store starter fnode to run-time superblock, to be written out later
  // 2.5.  Finalize new log's fnode building
  //       This will include log's starter and tailing extents built at 2.2
  // 2.6.  Encode new log fnode starter,
  //       It will include op_init, new log's op_update_inc
  //       and jump to the compacted meta transaction beginning.
  //       Superblock will reference this starter part
  // 2.7.  Encode compacted meta transaction,
  //       extend the transaction with a jump to the log tail from 1.1 before
  //       encoding.
  //

  // 2.1 Build full compacted meta transaction
  bluefs_transaction_t compacted_meta_t(super.uuid, starter_seq + 1);
  // 仍持有日志锁时捕获目录和节点快照。
  _compact_log_dump_metadata_NF(&compacted_meta_t, 0, seq_now);

  // now state is captured to compacted_meta_t,
  // current log can be used to write to,
  //ops in log will be continuation of captured state
  logger->tinc_with_max(l_bluefs_compaction_lock_lat, mono_clock::now() - t0);
  // 释放日志锁，其他线程此后可以向共享尾部追加。
  log.lock.unlock();

  // 2.2 Allocate the space required for the compacted meta transaction
  uint64_t compacted_meta_need = _estimate_transaction_size(&compacted_meta_t);
  dout(20) << __func__ << " compacted_meta_need " << compacted_meta_need
           << dendl;
  {
    bluefs_fnode_t fnode_pre_tail;
    // do allocate
    // 为快照另配空间，共享尾部中的并发记录不参与复制。
    r = _allocate(vselector->select_prefer_bdev(log_file->vselector_hint),
                  compacted_meta_need,
                  0,
                  &fnode_pre_tail);
    ceph_assert(r == 0);
    // build trailing list of extents in fnode_tail,
    // this will include newly allocated extents for compacted meta
    // and aux extents allocated at step 1.1
    // 依次拼接快照区和共享尾部，形成引导记录要描述的映射。
    fnode_pre_tail.claim_extents(fnode_tail.extents);
    fnode_tail.swap_extents(fnode_pre_tail);
  }

  // 2.3 Allocate the space required for the starter part of the new log.
  // Start building New log fnode
  FileRef new_log = nullptr;
  // 用临时文件对象构造新前缀，不改变正在追加的写句柄。
  new_log = ceph::make_ref<File>();
  new_log->fnode.ino = log_file->fnode.ino;
  new_log->fnode.mtime = mtime;
  // Estimate the required space
  // 先估算引导事务，再为其分配可由超级块直接描述的区间。
  uint64_t starter_need =
    _make_initial_transaction(starter_seq, fnode_tail, 0, nullptr);
  // and now allocate and store at new_log_fnode
  // 按引导事务估算长度单独申请首段，分配失败会触发断言。
  r = _allocate(vselector->select_prefer_bdev(log_file->vselector_hint),
                starter_need,
                0,
                &new_log->fnode);
  ceph_assert(r == 0);

  // 2.4 Store starter fnode to run-time superblock, to be written out later
  // 此时只修改内存超级块，盘上入口仍指向旧日志。
  super.log_fnode = new_log->fnode;

  // 2.5 Finalize new log's fnode building
  // start collecting new log fnode updates (to make op_update_inc later)
  // since this point. This will include compacted meta from 2.2 and aux
  // extents from 1.1.
  // 以引导区为基线，把快照区和共享尾部作为增量记录。
  new_log->fnode.reset_delta();
  new_log->fnode.claim_extents(fnode_tail.extents);

  // 2.6 Encode new log fnode
  bufferlist starter_bl;
  _make_initial_transaction(starter_seq, new_log->fnode, starter_need,
    &starter_bl);

  // 2.7 Encode compacted meta transaction,
  dout(20) << __func__
           << " new_log jump seq " << seq_now
           << std::hex << " offset 0x" << starter_need + compacted_meta_need
	   << std::dec << dendl;
  // Extent compacted_meta transaction with a just to new log tail.
  // Hopefully "compact_meta_need" estimation provides enough extra space
  // for this new jump, assert below if not
  // 从新地址空间跳过整个快照预留区，接到共用尾部。
  compacted_meta_t.op_jump(seq_now, starter_need + compacted_meta_need);
  // Now do encodeing and padding
  bufferlist compacted_meta_bl;
  compacted_meta_bl.reserve(compacted_meta_need);
  encode(compacted_meta_t, compacted_meta_bl);
  ceph_assert(compacted_meta_bl.length() <= compacted_meta_need);
  // 填满预留长度，保持跳转目标与实际尾部位置一致。
  _pad_bl(compacted_meta_bl, compacted_meta_need);

  //
  // Part 3.
  // Write out new log's content
  // 3.1 Stage new log's content writing
  // 3.2 Do flush and wait for completion through flush_bdev()
  //

  // 3.1 Stage new log's content writing
  // Make new log writer and append bufferlists to write out.
  // 独立写句柄只写新前缀，不覆盖并行追加的尾部。
  FileWriter *new_log_writer = _create_writer(new_log);
  // And append all new log's bufferlists to write out.
  new_log_writer->append(starter_bl);
  new_log_writer->append(compacted_meta_bl);

  // 3.2. flush and wait
  // 新前缀的空间已经准备好，专用写回不会再扩展映射。
  _flush_special(new_log_writer);
  tracepoint_async_compact(3);
  // 临时句柄独占使用，无需持有活动日志锁即可等待并刷新。
  _flush_bdev(new_log_writer, false); // do not check log.lock is locked

  // Part 4.
  // Write out new superblock to reflect all the changes.
  //

  tracepoint_async_compact(4);
  // 新前缀刷新完毕才切换盘上入口，再刷新超级块所在设备。
  _write_super(BDEV_DB);
  tracepoint_async_compact(5);
  _flush_bdev();
  tracepoint_async_compact(6);

  // Part 5.
  // Apply new log fnode
  //

  // we need to acquire log's lock back at this point
  // 重新锁定日志，读取并发追加后的最新写位置。
  log.lock.lock();
  // Reconstruct actual log object from the new one.
  vselector->sub_usage(log_file->vselector_hint, log_file->fnode);
  // 从旧写位置扣除旧前缀，再加新前缀得到等价的逻辑末端。
  log_file->fnode.size =
    log.writer->get_pos() - old_log_jump_to + starter_need + compacted_meta_need;
  log_file->fnode.mtime = std::max(mtime, log_file->fnode.mtime);
  // 保留活动写句柄，替换其文件映射并校正写位置。
  log_file->fnode.swap_extents(new_log->fnode);
  // update log's writer
  // 令写句柄从换算后的末端继续，保留压缩期间追加的全部内容。
  log.writer->set_pos(log.writer->file->fnode.size);
  vselector->add_usage(log_file->vselector_hint, log_file->fnode);
  // and unlock
  // 释放日志锁时映射和写入游标已指向同一版本。
  log.lock.unlock();

  // we're mostly done
  dout(10) << __func__ << " log extents " << log_file->fnode.extents << dendl;
  logger->inc(l_bluefs_log_compactions);

  //Part 6.
  // Finalization
  // 6.1 Permit log's extension, forbidden at step 0.
  //
  // 6.2 Release the new log writer
  //
  // 6.3 Release old space
  //
  // 6.4. Enable other compactions
  //

  // 6.1 Permit log's extension, forbidden at step 0.
  // 撤销扩展禁令后唤醒因尾部不足而等待的同步者。
  old_forbidden = atomic_exchange(&log_forbidden_to_expand, false);
  ceph_assert(old_forbidden == true);
  //to wake up if someone was in need of expanding log
  // 唤醒所有等待扩展的同步者，各自重新判断目标是否已经稳定。
  log_cond.notify_all();

  // 6.2 Release the new log writer
  // 排空临时写句柄并释放临时文件引用。
  _close_writer(new_log_writer);
  new_log_writer = nullptr;
  new_log = nullptr;

  // 6.3 Release old space
  {
    dout(10) << __func__
             << " release old log extents " << old_log_fnode.extents
             << dendl;
    // 在脏集合锁下只登记旧前缀，仍在使用的共享尾部不能归还。
    std::lock_guard dl(dirty.lock);
    for (auto& r : old_log_fnode.extents) {
      dirty.pending_release[r.bdev].insert(r.offset, r.length);
    }
  }

  // 6.4. Enable other compactions
  // 清理结束后才允许下一次异步压缩取得资格。
  old_is_comp = atomic_exchange(&log_is_compacting, false);
  ceph_assert(old_is_comp);
}

// 将编码缓冲补到指定边界的整数倍，最小边界为文件系统块。
void BlueFS::_pad_bl(bufferlist& bl, uint64_t pad_size)
{
  pad_size = std::max(pad_size, uint64_t(super.block_size));
  uint64_t partial = bl.length() % pad_size;
  // 已经对齐时不额外写入整块填充。
  if (partial) {
    dout(10) << __func__ << " padding with 0x" << std::hex
	     << pad_size - partial << " zeros" << std::dec << dendl;
    bl.append_zero(pad_size - partial);
  }
}


// Returns log seq that was live before advance.
// 同时持有日志锁和脏集合锁，把两个当前序号一起推进。
void BlueFS::_log_advance_seq_live()
{
  ceph_assert(ceph_mutex_is_locked(dirty.lock));
  ceph_assert(ceph_mutex_is_locked(log.lock));
  //acquire new seq
  // this will became seq_stable once we write
  // 稳定序号必须落后于当前批次，日志和脏文件按同一序号分组。
  ceph_assert(dirty.seq_stable < dirty.seq_live);
  ceph_assert(dirty.seq_live == log.seq_live);

  ++dirty.seq_live;
  ++log.seq_live;
}


// Adds to log.t file modifications mentioned in `dirty.files`.
// Note: some bluefs ops may have already been stored in log.t transaction.
// 把指定批次的脏节点增量追加到事务，暂不摘除链表成员。
void BlueFS::_consume_dirty(uint64_t seq)
{
  ceph_assert(ceph_mutex_is_locked(dirty.lock));
  ceph_assert(ceph_mutex_is_locked(log.lock));

  // log dirty files
  // we just incremented log_seq. It is now illegal to add to dirty.files[log_seq]
  // 没有对应批次时仍可只写目录操作等已有事务内容。
  auto lsi = dirty.files.find(seq);
  if (lsi != dirty.files.end()) {
    dout(20) << __func__ << " " << lsi->second.size() << " dirty.files" << dendl;
    // 文件同步者持有写句柄锁直至日志同步结束，期间可读取待编码节点。
    for (auto &f : lsi->second) {
      // fnode here is protected indirectly
      // the only path that adds to dirty.files goes from _fsync()
      // _fsync() is executed under writer lock,
      // and does not exit until syncing log is done
      dout(20) << __func__ << "   op_file_update_inc " << f.fnode << dendl;
      // 编码会重置增量基线，等待后再次收集时不会重复追加原有物理区间。
      log.t.op_file_update_inc(f.fnode);
    }
  }
}

// Returns the amount to extend the log by, or 0 if the runway suffices.
// Requires log.lock; call after log.t is fully composed for an exact estimate.
// 计算当前事务写完后能否保留最小追加余量，返回需扩展的字节数。
uint64_t BlueFS::_need_extend_log() {
  // 从分配总量扣除包含缓冲数据的有效写位置。
  uint64_t runway = log.writer->file->fnode.get_allocated() - log.writer->get_effective_write_pos();
  // increasing the size of the log involves adding a OP_FILE_UPDATE_INC which its size will
  // increase with respect the number of extents. bluefs_min_log_runway should cover the max size
  // a log can get.
  // inject new allocation in case log is too big
  size_t expected_log_size = 0;
  // 按已组装的事务估算编码上界，避免漏算本批脏文件。
  log.t.bound_encode(expected_log_size);
  if (expected_log_size + cct->_conf->bluefs_min_log_runway > runway) {
    // 扩展时一并申请事务所需字节和最大预留量。
    return expected_log_size + cct->_conf->bluefs_max_log_runway;
  }
  if (runway < cct->_conf->bluefs_min_log_runway) {
    return cct->_conf->bluefs_max_log_runway;
  }
  // 当前余量足以容纳事务并保留最低余量，无需额外的扩展记录。
  return 0;
}

// 用单独事务记录日志增长，使重放能从已知区间找到后续空间。
void BlueFS::_extend_log(uint64_t seq, uint64_t amount) {
  ceph_assert(ceph_mutex_is_locked(log.lock));
  // The caller waited out log_forbidden_to_expand BEFORE reserving seqs
  // (see _flush_and_sync_log_LD) and has held log.lock ever since; the
  // flag cannot be set anew without log.lock, so expanding is safe.
  // Waiting here instead - after the reservation, releasing log.lock -
  // would let another flusher append later seqs first and our reserved
  // seqs would land out of order in the journal.
  // 异步压缩共享尾部期间禁止改变日志映射。
  ceph_assert(log_forbidden_to_expand.load() == false);
  uint64_t allocated_before_extension = log.writer->file->fnode.get_allocated();
  // 把扩展量对齐到文件系统块，按日志文件提示选盘。
  amount = round_up_to(amount, super.block_size);
  int r = _allocate(
      vselector->select_prefer_bdev(log.writer->file->vselector_hint),
      amount,
      0,
      &log.writer->file->fnode,
      [&](const bluefs_extent_t& e) {
        // 逐段计入实际落盘设备的分配量。
        vselector->add_usage(log.writer->file->vselector_hint, e);
      });
  // 内部日志不能在缺少扩展空间时继续追加，分配失败触发断言。
  ceph_assert(r == 0);

  // 扩展记录占用本批第一个序号，普通事务紧随其后。
  bluefs_transaction_t log_extend_transaction(super.uuid, seq);
  log_extend_transaction.op_file_update_inc(log.writer->file->fnode);

  dout(10) << __func__ << std::hex
           << " by 0x" << amount << " bytes, " << std::dec
           << log_extend_transaction
           << dendl;

  bufferlist bl;
  bl.reserve(super.block_size);
  encode(log_extend_transaction, bl);
  // 补到块边界再追加，保持后续事务起点对齐。
  _pad_bl(bl, super.block_size);
  log.writer->append(bl);
  // 描述新增空间的事务自身必须完整落在扩展前已知的空间内。
  ceph_assert(allocated_before_extension >= log.writer->get_effective_write_pos());
}

// 编码并提交当前日志事务，由外层等待设备刷新和推进稳定序号。
void BlueFS::_flush_and_sync_log_core(uint64_t seq)
{
  ceph_assert(ceph_mutex_is_locked(log.lock));

  // 使用外层预留的序号，可能已经跳过一条扩展事务。
  log.t.seq = seq;
  dout(10) << __func__ << " " << log.t << dendl;

  bufferlist bl;
  bl.reserve(super.block_size);
  encode(log.t, bl);
  // pad to block boundary
  size_t realign = super.block_size - (bl.length() % super.block_size);
  // 仅在末块不满时补零，重放按整块读取记录。
  if (realign && realign != super.block_size)
    bl.append_zero(realign);

  logger->inc(l_bluefs_log_write_count, 1);
  logger->inc(l_bluefs_logged_bytes, bl.length());

  uint64_t runway = log.writer->file->fnode.get_allocated() - log.writer->get_effective_write_pos();
  // ensure runway is big enough, this should be taken care of by the
  // _need_extend_log()/_extend_log() pair, but let's keep this here just in case.
  // 此处不再尝试分配，要求预留量已经覆盖整个编码。
  ceph_assert(bl.length() <= runway); 


  // 先把编码结果移交写句柄，再重置事务接收后续操作。
  log.writer->append(bl);

  // prepare log for new transactions
  // 操作串已编码到独立缓冲中，清空它不会撤回已追加的数据。
  log.t.reset(super.uuid);

  // 日志走专用写入路径，不会递归把自身长度变化登记为脏文件。
  uint64_t new_data = _flush_special(log.writer);
  vselector->add_usage(log.writer->file->vselector_hint, new_data);
}

// Clears dirty.files up to (including) seq_stable.
// 根据已刷新到设备的事务序号清理脏文件批次。
void BlueFS::_clear_dirty_set_stable_D(uint64_t seq)
{
  // 与文件登记和删除共用脏集合锁，防止并发挪动链表成员。
  std::lock_guard dl(dirty.lock);

  // clean dirty files
  // 多个同步者可能先后取得清理锁，较旧的完成不能回退稳定进度。
  if (seq > dirty.seq_stable) {
    dirty.seq_stable = seq;
    dout(20) << __func__ << " seq_stable " << dirty.seq_stable << dendl;

    // undirty all files that were already streamed to log
    auto p = dirty.files.begin();
    while (p != dirty.files.end()) {
      // 批次按序排列，遇到首个尚未稳定的批次就停止。
      if (p->first > dirty.seq_stable) {
        dout(20) << __func__ << " done cleaning up dirty files" << dendl;
        break;
      }

      auto l = p->second.begin();
      while (l != p->second.end()) {
        File *file = &*l;
        // 重新变脏并移到后续批次的文件不会出现在这条链上。
        ceph_assert(file->dirty_seq <= dirty.seq_stable);
        dout(20) << __func__ << " cleaned file " << file->fnode.ino << dendl;
        // 先更新文件已稳定的序号，再从本批链表摘除。
        file->dirty_seq = dirty.seq_stable;
        p->second.erase(l++);
      }

      ceph_assert(p->second.empty());
      // 清空所有成员后才移除序号对应的链表。
      dirty.files.erase(p++);
    }
  } else {
    dout(20) << __func__ << " seq_stable " << dirty.seq_stable
             << " already >= out seq " << seq
             << ", we lost a race against another log flush, done" << dendl;
  }
}

// 按设备归还已可回收的区间，异步丢弃会推迟真正的复用时点。
void BlueFS::_release_pending_allocations(vector<interval_set<uint64_t>>& to_release)
{
  for (unsigned i = 0; i < to_release.size(); ++i) {
    // 空集合也可能对应未配置的槽位，不能访问其设备或分配器。
    if (to_release[i].empty()) {
        continue;
    }
    /* OK, now we have the guarantee alloc[i] won't be null. */

    // 返回真才把归还责任交给设备，内核后端可合并区间后分批回调 handle_discard。
    bool discard_queued = bdev[i]->try_discard(to_release[i]);
    if (!discard_queued) {
      // 禁用丢弃、同步丢弃或队列已满都可能返回假，当前线程直接归还，不重试排队。
      alloc[i]->release(to_release[i]);
      if (is_shared_alloc(i)) {
        // 共享盘按区间总字节数冲销，而非按区间个数。
        shared_alloc->bluefs_used -= to_release[i].size();
      }
    }
  }
}

// 同步到指定脏序号，零表示不按目标序号提前返回。
int BlueFS::_flush_and_sync_log_LD(uint64_t want_seq)
{
  // 先锁日志再锁脏集合，串行组装事务并固定本批成员。
  std::unique_lock<ceph::mutex> ll(log.lock);
  // 持有脏集合锁直到决定批次边界或需要等待扩展许可。
  dirty.lock.lock();
  uint64_t extend_amount;
  while (true) {
    // 其他同步者可能已覆盖目标，释放脏集合锁后直接返回。
    if (want_seq && want_seq <= dirty.seq_stable) {
      dout(10) << __func__ << " want_seq " << want_seq << " <= seq_stable "
        << dirty.seq_stable << ", done" << dendl;
      dirty.lock.unlock();
      return 0;
    }

    // 请求的目标只能是已经产生的序号。
    ceph_assert(want_seq == 0 || want_seq <= dirty.seq_live); // illegal to request seq that was not created yet
    // Compose log.t before advancing the seq so the extension decision
    // below is exact; dirty.lock is held across both, so nothing can
    // register under the current seq in between.
    // 先收集本批增量，再检查包含这些增量的事务能否写下。
    _consume_dirty(log.seq_live);
    extend_amount = _need_extend_log();
    // 无需扩展时即使正在异步压缩也可继续向共享尾部写入。
    if (extend_amount == 0 || !log_forbidden_to_expand.load()) {
      break;
    }
    // An async compaction is switching to a new log and forbids its
    // expansion. Wait that out *before* reserving any seq: parking with
    // reserved seqs (as _extend_log()'s wait releases log.lock) would
    // let another flusher flush the shared log.t under later seqs, and
    // the parked seqs would then be appended out of order, which replay
    // treats as end-of-log. Nothing is reserved yet, so waiting here is
    // safe; on wakeup we re-evaluate from scratch - re-consuming is
    // fine because files already encoded into log.t re-encode as empty
    // deltas, while files dirtied during the wait get picked up.
    // Flushers that fit the runway never enter this wait.
    // 等待前释放脏集合锁，此时尚未预占序号，其他同步者仍可推进。
    dirty.lock.unlock();
    // 条件等待会暂时释放日志锁，唤醒后再按原顺序取得脏集合锁。
    log_cond.wait(ll, [&] { return !log_forbidden_to_expand.load(); });
    // 回到循环复查稳定进度并收集等待期间新增的脏文件。
    dirty.lock.lock();
  }
  uint64_t seq = log.seq_live;
  // Reserve a dedicated seq for the log-extension transaction (if any)
  // while dirty.lock is still held; otherwise a concurrent
  // _signal_dirty_to_log_D() could register a file under a seq that no
  // _consume_dirty() will ever visit (https://tracker.ceph.com/issues/79068).
  // 持有脏集合锁一次预留扩展和正常事务的序号，避免新登记的文件落入已收集完的批次。
  if (extend_amount) {
    _log_advance_seq_live();
  }
  // Reserve a seq for normal transaction too
  // 切换到下一批，让后续登记的文件不会混入本次同步。
  _log_advance_seq_live();

  vector<interval_set<uint64_t>> to_release(dirty.pending_release.size());
  // 交换出与本批操作对应的回收集合，后来的释放请求留给下批。
  to_release.swap(dirty.pending_release);
  // 设备写入期间保留日志锁，允许其他写句柄登记新批次。
  dirty.lock.unlock();

  if (extend_amount) {
    // 扩展记录使用较小序号，紧接着为原事务使用下一序号。
    _extend_log(seq, extend_amount);
    seq++;
  }
  // 扩展记录与本批事务共用日志写句柄，一并提交。
  _flush_and_sync_log_core(seq);
  // 按句柄的脏设备位图刷新，日志跨盘时也覆盖本批写过的每台设备。
  _flush_bdev(log.writer);
  logger->set(l_bluefs_log_bytes, log.writer->file->fnode.size);
  //now log.lock is no longer needed
  // 刷新调用返回后先释放日志锁，下一批可能抢先更新稳定序号。
  ll.unlock();

  // 先公布稳定序号，再把本批可回收区间交给设备或分配器。
  _clear_dirty_set_stable_D(seq);
  // 回收只处理先前交换出来的集合，不能带走新批次刚删除的空间。
  _release_pending_allocations(to_release);

  _update_logger_stats();
  return 0;
}

// Flushes log and immediately adjusts log_writer pos.
// 在压缩者已持有日志锁时同步跳转记录，把写入位置移到新尾部。
int BlueFS::_flush_and_sync_log_jump_D(uint64_t jump_to)
{
  ceph_assert(ceph_mutex_is_locked(log.lock));

  ceph_assert(jump_to);
  // we synchronize writing to log, by lock to log.lock

  // 固定当前脏批次，合入文件增量后为后续写入切换序号。
  dirty.lock.lock();
  uint64_t seq = log.seq_live;
  _consume_dirty(seq);
  _log_advance_seq_live();

  vector<interval_set<uint64_t>> to_release(dirty.pending_release.size());
  // 单独接管跳转事务以前积累的待释放空间。
  to_release.swap(dirty.pending_release);
  dirty.lock.unlock();
  // 先在旧区间写下跳转指令，不能直接从新位置开始写。
  _flush_and_sync_log_core(seq);

  dout(10) << __func__ << " jumping log offset from 0x" << std::hex
           << log.writer->get_pos() << " -> 0x" << jump_to << std::dec << dendl;
  // 跳转不能覆盖已写记录，跨过的空隙也计入文件长度。
  ceph_assert(log.writer->get_pos() <= jump_to);
  log.writer->set_pos(jump_to);
  // 按跳转前后的文件长度修正逻辑用量。
  vselector->sub_usage(log.writer->file->vselector_hint, log.writer->file->fnode.size);
  log.writer->file->fnode.size = jump_to;
  vselector->add_usage(log.writer->file->vselector_hint, log.writer->file->fnode.size);

  // 等跳转事务刷新后再确认本批稳定并回收旧区间。
  _flush_bdev(log.writer);

  // 跳转同步沿用普通事务的稳定序号和延迟释放规则。
  _clear_dirty_set_stable_D(seq);
  _release_pending_allocations(to_release);

  logger->set(l_bluefs_log_bytes, log.writer->file->fnode.size);
  _update_logger_stats();
  return 0;
}

// 从写缓冲取出整块设备数据，保留不满末块的有效前缀供下次重写。
ceph::bufferlist BlueFS::FileWriter::get_flush_buffer(
  CephContext* cct,
  uint64_t want_end)
{
  // 普通文件要求独占写句柄，内部日志另由日志路径串行化。
  ceph_assert(ceph_mutex_is_locked(this->lock) || file->fnode.ino <= 1);
  ceph_assert(get_pos() < want_end);
  ceph::bufferlist bl_to_disk;
  // 逻辑末端只计尚未写出的字节，设备末端则向上对齐。
  uint64_t data_end = get_pos() + get_buffer_length();
  uint64_t io_end = p2roundup<uint64_t>(
    std::min(want_end, data_end), super_block_size);
  // 设备写从缓冲起点计算，可能早于本次新增数据的位置。
  uint64_t io_size = io_end - buffer_pos;
  // 已有足够字节凑满整块时，直接移走对齐后的前缀。
  if (io_end <= data_end) {
    // only partial flush
    buffer.splice(0, io_size, &bl_to_disk);
    // 逻辑位置按请求推进，缓冲起点按实际移走的字节数推进。
    pos = want_end;
    buffer_pos += io_size;
  } else {
    // need to pad with zeros
    ceph_assert(io_end - data_end < super_block_size);
    // 计算末块真实字节数，补零部分不能计入文件内容。
    uint64_t tail = p2phase<uint64_t>(data_end, super_block_size);
    // We need to go through the `buffer_appender` to get a chance to
    // preserve in-memory contiguity and not mess with the alignment.
    // Otherwise a costly rebuild could happen in e.g. `KernelDevice`.
    // 通过原追加器补齐，尽量保持设备写入需要的内存对齐。
    buffer_appender.append_zero(super_block_size - tail);
    // now aligned
    buffer.splice(0, io_size, &bl_to_disk);
    // 封装模式还须保证保留尾部之后能连续容纳下一条记录头。
    if (file->envelope_mode() &&
      buffer.get_append_buffer_unused_tail_length() < tail + File::envelope_t::head_size()) {
      // Envelope mode header must completely fit in single buffer::ptr,
      // otherwise append_hole() will allocate new unaligned buffer.
      // |4K  ......... ~6k ........  8K-1 | 8K .............................. 12K|
      // <-----tail----><00000000000000000> <-----buffer_unused_tail_length------->
      // <------to-be-flushed-to-disk-----> <----------tail-----------><env::head_size>
      // Clearing the buffer is a way to force buffer_appender to allocate fresh
      // pages. The size is min 2 * super.block_size so header will fit.
      // 丢弃容量不足的剩余缓冲，让追加器重新取得连续空间。
      buffer.clear();
    }
    // append (duplicate) tail for next flush
    // 只留真实尾部，后续追加会覆盖本次写入的补零字节。
    buffer_appender.substr_of(bl_to_disk, (data_end - tail) - buffer_pos, tail);

    // 逻辑末端不包含补零字节，保留的尾部仍位于它之前。
    pos = want_end;
    // 缓冲起点退回末块块首，下次从这里重新提交整块。
    buffer_pos += io_size - super_block_size;
    ceph_assert(buffer.length() < super_block_size);
  }
  return bl_to_disk;
}

// 将已刷新数据对应的文件元数据登记到当前日志批次。
int BlueFS::_signal_dirty_to_log_D(FileWriter *h)
{
  ceph_assert(ceph_mutex_is_locked(h->lock));
  // 写句柄锁稳定当前写入，脏集合锁串行化登记、删除和同步清理。
  std::lock_guard dl(dirty.lock);
  // 已撤销最后链接的文件不能再通过增量更新恢复出来。
  if (h->file->deleted) {
    dout(10) << __func__ << "  deleted, no-op" << dendl;
    return 0;
  }

  // 刷新数据后登记修改时间，让日志增量带上本次文件属性。
  h->file->fnode.mtime = ceph_clock_now();
  ceph_assert(h->file->fnode.ino >= 1);
  // 旧序号已稳定时文件不在任何待同步链表，直接加入当前批次。
  if (h->file->dirty_seq <= dirty.seq_stable) {
    h->file->dirty_seq = dirty.seq_live;
    // 把节点挂入序号对应的链，日志同步按批次收集它。
    dirty.files[h->file->dirty_seq].push_back(*h->file);
    dout(20) << __func__ << " dirty_seq = " << dirty.seq_live
	     << " (was clean)" << dendl;
  } else {
    // 已登记但属于旧批次时需移动节点，避免旧批次完成时误清新更新。
    if (h->file->dirty_seq != dirty.seq_live) {
      // need re-dirty, erase from list first
      ceph_assert(dirty.files.count(h->file->dirty_seq));
      auto it = dirty.files[h->file->dirty_seq].iterator_to(*h->file);
      // 先摘旧链再挂新链，同一文件不能同时属于两个批次。
      dirty.files[h->file->dirty_seq].erase(it);
      h->file->dirty_seq = dirty.seq_live;
      dirty.files[h->file->dirty_seq].push_back(*h->file);
      dout(20) << __func__ << " dirty_seq = " << dirty.seq_live
	       << " (was " << h->file->dirty_seq << ")" << dendl;
    // 同一批次再次变脏只保留一个链表成员。
    } else {
      dout(20) << __func__ << " dirty_seq = " << dirty.seq_live
	       << " (unchanged, do nothing) " << dendl;
    }
  }
  return 0;
}

// 按请求右端推进写回，封装文件必须按完整记录写出。
void BlueFS::flush_range(FileWriter *h, uint64_t offset, uint64_t length)/*_WF*/
{
  _maybe_check_vselector_LNF();
  // 与追加和文件同步互斥，避免计算范围后缓冲被另一线程取走。
  std::unique_lock hl(h->lock);
  if (h->file->envelope_mode()) {
    // For envelope files disregard offset and length and just flush current envelope.
    _flush_envelope_F(h);
  } else {
    // 普通文件从当前缓冲起点写到指定末端，不能跳过前面的待写数据。
    _flush_range_F(h, offset + length);
  }
}

// 封口当前预写日志记录，补入尾标记并回填头部长度。
int BlueFS::_flush_envelope_F(FileWriter *h)
{
  ceph_assert(ceph_mutex_is_locked(h->lock));
  ceph_assert(h->file->envelope_mode());
  // 头部已在首次追加时占位，计算内容长度时须扣除。
  uint64_t content_length = h->get_buffer_length() - File::envelope_t::head_size();
  // 写入文件专属尾标记，供恢复扫描判断记录是否完整。
  h->append((char*)&h->file->stamp.v[0], File::envelope_t::tail_size());
  uint64_t offset = h->get_pos();

  // 内容长度不计首尾开销，头部按小端保存本条负载长度。
  h->file->fnode.content_size += content_length;
  ceph_le64 flush_length_le(content_length);
  // 用首次追加保留的连续空间回填长度，无需移动已缓冲的负载。
  h->envelope_head_filler.copy_in(File::envelope_t::head_size(), (char*)&flush_length_le);
  uint64_t length = File::envelope_t::head_size() + content_length + File::envelope_t::tail_size();
  // 传给物理写回路径的末端必须包含头尾。
  return _flush_range_F(h, offset + length);
}

// 为普通文件补齐所需映射并提交数据，按变化类型标记元数据。
int BlueFS::_flush_range_F(FileWriter *h, uint64_t end)
{
  auto t0 = mono_clock::now();
  ceph_assert(ceph_mutex_is_locked(h->lock));
  // 这一写回路径要求普通文件没有打开的读句柄。
  ceph_assert(h->file->num_readers.load() == 0);
  ceph_assert(h->file->fnode.ino > 1);

  dout(10) << __func__ << " " << h << std::hex
           << " 0x" << h->get_pos() << ".." << end << std::dec
           << " to " << h->file->fnode
           << " hint " << h->file->vselector_hint << dendl;

  // 封装写入关闭缓冲模式，其他文件沿用配置。
  bool buffered = h->file->envelope_mode() ? false : cct->_conf->bluefs_buffered_io;

  // 请求末端已经写过时无需重复提交。
  if (end <= h->get_pos())
    return 0;
  // 文件锁固定删除状态和物理映射，已删除文件不再扩展。
  std::lock_guard file_lock(h->file->lock);
  if (h->file->deleted) {
    dout(10) << __func__ << " deleted, no-op" << dendl;
    return 0;
  }

  uint64_t allocated = h->file->fnode.get_allocated();
  // do not bother to dirty the file if we are overwriting
  // previously allocated extents.
  // 预分配空间不足才按差额申请，已有空间可以直接复用。
  if (allocated < end) {
    // we should never run out of log space here; see the min runway check
    // in _flush_and_sync_log.
    // 首选设备由文件提示决定，回调按实际分配段更新选盘统计。
    int r = _allocate(vselector->select_prefer_bdev(h->file->vselector_hint),
		      end - allocated,
                      0,
		      &h->file->fnode,
		      [&](const bluefs_extent_t& e) {
		        // 按实际返回的物理区间记账，不能假定首选盘一定分配成功。
		        vselector->add_usage(h->file->vselector_hint, e);
	              });
    // 写回时无法满足分配会中止进程，调用者不能依赖这里返回空间错误。
    if (r < 0) {
      derr << __func__ << " allocated: 0x" << std::hex << allocated
           << " for " << h->file->fnode << " end: 0x" << end << std::dec << dendl;
      ceph_abort_msg("bluefs enospc");
      return r;
    }
    // 新区间需要写入日志，封装文件也不例外。
    h->file->is_dirty = true;
  }
  dout(20) << __func__ << " file now, unflushed " << h->file->fnode << dendl;
  // 写回路径返回新增文件长度，覆盖原内容不会增加该值。
  auto new_data = _flush_data(h, end, buffered);
  if (new_data > 0) {
    vselector->add_usage(h->file->vselector_hint, new_data);
    // Don't mark regular appends as dirty on envelope files.
    // Note that allocations are marked as dirty.
    // 封装文件在已有空间内追加可由扫描恢复，普通文件增长要登记新长度。
    if (!h->file->envelope_mode()) {
      h->file->is_dirty = true;
    }
  }
  logger->tinc_with_max(l_bluefs_flush_lat, mono_clock::now() - t0);
  return 0;
}

// 按文件映射拆分一次写回，区分逻辑增长量与实际提交的对齐字节数。
uint64_t BlueFS::_flush_data(FileWriter *h, uint64_t end, bool buffered)
{
  uint64_t new_data = 0;

  // 普通文件同时要求写句柄锁和文件锁，分别保护缓冲及映射。
  if (h->file->fnode.ino > 1) {
    ceph_assert(ceph_mutex_is_locked(h->lock));
    ceph_assert(ceph_mutex_is_locked(h->file->lock));
  }

  // 缓冲含上次写过的尾块时，先等旧写完成以免覆盖顺序颠倒。
  if (h->has_flushed_data()) {
    dout(20) << __func__ << " waiting for previous aio to complete" << dendl;
    for (auto p : h->iocv) {
      if (p) {
	// 等待该句柄在各盘的在途请求，尚未执行设备刷新。
	p->aio_wait();
      }
    }
  }
  // 文件长度只按请求末端增长，设备对齐填充不计入。
  if (h->file->fnode.size < end) {
    new_data = end - h->file->fnode.size;
    h->file->fnode.size = end;
  }

  // 取缓冲会推进起点，必须事先保存本次写入偏移。
  uint64_t write_offset = h->get_flush_offset();
  bufferlist bl = h->get_flush_buffer(cct, end);
  uint64_t length = bl.length();

  uint64_t x_off = 0;
  // 定位首个物理段及段内起点，所需区间已由外层准备。
  auto p = h->file->fnode.seek(write_offset, &x_off);
  ceph_assert(p != h->file->fnode.extents.end());
  dout(20) << __func__ << " in " << *p << " x_off 0x"
           << std::hex << x_off << std::dec << dendl;


  logger->inc(l_bluefs_write_count, 1);
  logger->inc(l_bluefs_write_bytes, length);

  switch (h->writer_type) {
  case WRITER_WAL:
    logger->inc(l_bluefs_write_count_wal, 1);
    logger->inc(l_bluefs_bytes_written_wal, length);
    break;
  case WRITER_SST:
    logger->inc(l_bluefs_write_count_sst, 1);
    logger->inc(l_bluefs_bytes_written_sst, length);
    break;
  }

  dout(30) << "dump:\n";
  bl.hexdump(*_dout);
  *_dout << dendl;

  uint64_t bloff = 0;
  uint64_t bytes_written_slow = 0;
  // 每轮最多写完当前物理段，剩余数据交给下一段。
  while (length > 0) {
    logger->inc(l_bluefs_write_disk_count, 1);

    uint64_t x_len = std::min(p->length - x_off, length);
    bufferlist t;
    // 从对齐缓冲中截取本段数据，保持文件内的字节顺序。
    t.substr_of(bl, bloff, x_len);
    // 配置决定调用哪个写接口，两条路径都没有把设备返回码传给上层。
    if (cct->_conf->bluefs_sync_write) {
      bdev[p->bdev]->write(p->offset + x_off, t, buffered, h->write_hint);
    } else {
      // KernelDevice 仅在启用 AIO、直接 I/O 且不走缓冲时才排队，排队的请求持有数据片段。
      bdev[p->bdev]->aio_write(p->offset + x_off, t, h->iocv[p->bdev], buffered, h->write_hint);
    }
    // 在提交队列前就标记设备，走同步写的段也需要后续刷新。
    h->dirty_devs[p->bdev] = true;
    if (p->bdev == BDEV_SLOW) {
      bytes_written_slow += x_len;
    }

    bloff += x_len;
    length -= x_len;
    // 只有首段可能从中间开始，下一段从段首写入。
    ++p;
    x_off = 0;
  }
  if (bytes_written_slow) {
    logger->inc(l_bluefs_bytes_written_slow, bytes_written_slow);
  }
  // 拆分完毕后逐盘提交，未积累待提交请求的上下文无需操作。
  for (unsigned i = 0; i < MAX_BDEV; ++i) {
    if (bdev[i]) {
      if (h->iocv[i] && h->iocv[i]->has_pending_aios()) {
        // KernelDevice 提交后仍可有在途请求，SPDK 的 NVMEDevice 则在提交函数内轮询至完成。
        bdev[i]->aio_submit(h->iocv[i]);
      }
    }
  }

  dout(20) << __func__ << " h " << h << " pos now 0x"
           << std::hex << h->get_pos() << std::dec << dendl;
  // 返回文件增长量，不能用它判断设备写入是否已完成。
  return new_data;
}

#ifdef HAVE_LIBAIO
// we need to retire old completed aios so they don't stick around in
// memory indefinitely (along with their bufferlist refs).
void BlueFS::_claim_completed_aios(FileWriter *h, list<aio_t> *ls)
{
  for (auto p : h->iocv) {
    if (p) {
      ls->splice(ls->end(), p->running_aios);
    }
  }
  dout(10) << __func__ << " got " << ls->size() << " aios" << dendl;
}

void BlueFS::_wait_for_aio(FileWriter *h)
{
  // NOTE: this is safe to call without a lock, as long as our reference is
  // stable.
  utime_t start;
  lgeneric_subdout(cct, bluefs, 10) << __func__;
  start = ceph_clock_now();
  *_dout << " " << h << dendl;
  for (auto p : h->iocv) {
    if (p) {
      p->aio_wait();
    }
  }
  dout(10) << __func__ << " " << h << " done in " << (ceph_clock_now() - start) << dendl;
}
#endif

// 接收 RocksDB 追加内容，在写句柄锁内分段缓冲并按阈值发起写回。
void BlueFS::append_try_flush(FileWriter *h, const char* buf, size_t len)/*_WF_LNF_NF_LD_D*/
{
  bool flushed_sum = false;
  {
    // 串行修改缓冲和头部占位，防止与同一句柄的同步交错。
    std::unique_lock hl(h->lock);
    // 封装模式首次积累新内容时先保留连续的长度字段。
    if (h->file->envelope_mode() && h->get_buffer_length() == 0) {
      // 头部在写回前才知道最终长度，这里保存可回填的位置。
      h->envelope_head_filler = h->append_hole(File::envelope_t::head_size());
      uint32_t pos1 = h->get_effective_write_pos() - File::envelope_t::head_size();
      uint32_t pos2 = reinterpret_cast<uintptr_t>(h->envelope_head_filler.c_str());
      // Buffer memory must mirror the on-disk position, but only up to
      // the smaller of the page size (alignment of fresh appender
      // chunks) and the block size (padding granularity of envelope
      // flushes) - the two can differ in either direction.
      // 检查头部内存地址和文件位置在对齐边界内的偏移是否一致。
      ceph_assert(p2aligned(pos1 ^ pos2,
                            std::min<uint32_t>(CEPH_PAGE_SIZE, super.block_size)));
    }
    size_t max_size = 1ull << 30; // cap to 1GB
    // 循环消费输入，每次只填到单个缓冲允许的上限。
    while (len > 0) {
      bool need_flush = true;
      auto l0 = h->get_buffer_length();
      if (l0 < max_size) {
	// 剩余容量可能小于本次追加长度，按实际拷贝量推进输入。
	size_t l = std::min(len, max_size - l0);
	h->append(buf, l);
	buf += l;
	len -= l;
	// 达到最小写回量就提交，缓冲已满时也会进入写回分支。
	need_flush = h->get_buffer_length() >= cct->_conf->bluefs_min_flush_size;
      }
      if (need_flush) {
	bool flushed = false;
	// 强制尝试写回，flushed 只用于决定稍后是否检查日志压缩。
	int r = _flush_F(h, true, &flushed);
	ceph_assert(r == 0);
	// 多轮追加只要有一次写回，退出循环后就要检查日志压缩条件。
	flushed_sum |= flushed;
	// make sure we've made any progress with flush hence the
	// loop doesn't iterate forever
	ceph_assert(h->get_buffer_length() < max_size);
      }
    }
  }
  // 退出写句柄临界区后再判断是否需要压缩元数据日志。
  if (flushed_sum) {
    _maybe_compact_log_LNF_NF_LD_D();
  }
}

// 尝试写出缓冲内容，是否跳过小批次由强制标志决定。
void BlueFS::flush(FileWriter *h, bool force)/*_WF_LNF_NF_LD_D*/
{
  bool flushed = false;
  int r;
  {
    // 取写句柄锁防止追加改变本次选取的数据范围。
    std::unique_lock hl(h->lock);
    r = _flush_F(h, force, &flushed);
    ceph_assert(r == 0);
  }
  // 只有执行了写回才在锁外检查压缩条件。
  if (r == 0 && flushed) {
    _maybe_compact_log_LNF_NF_LD_D();
  }
}

// 在写句柄已锁定时判断写回条件并选择普通或封装格式。
int BlueFS::_flush_F(FileWriter *h, bool force, bool *flushed)
{
  ceph_assert(ceph_mutex_is_locked(h->lock));
  uint64_t length = h->get_buffer_length();
  uint64_t offset = h->get_pos();
  // 可选输出初始为假，提前返回时调用方能识别本次跳过。
  if (flushed) {
    *flushed = false;
  }
  // 非强制调用允许暂存不足阈值的数据以合并小写入。
  if (!force &&
      length < cct->_conf->bluefs_min_flush_size) {
    dout(10) << __func__ << " " << h << " ignoring, length " << length
	     << " < min_flush_size " << cct->_conf->bluefs_min_flush_size
	     << dendl;
    return 0;
  }
  // 即使强制写回也不为空缓冲生成记录。
  if (length == 0) {
    dout(10) << __func__ << " " << h << " no dirty data on "
	     << h->file->fnode << dendl;
    return 0;
  }
  uint64_t end = offset + length;
  dout(10) << __func__ << " " << h << " 0x"
           << std::hex << offset << ".." << end << std::dec
	   << " to " << h->file->fnode << dendl;
  ceph_assert(h->get_pos() <= h->file->fnode.size);
  int r;
  // 封装路径追加尾标记后重新计算末端，普通路径直接使用缓冲末端。
  if (h->file->envelope_mode()) {
    r = _flush_envelope_F(h);
  } else {
    // 普通写回按本次计算出的逻辑末端申请所需空间。
    r = _flush_range_F(h, end);
  }
  // 已删除文件可在范围写回中直接返回，因此置位也不能证明提交过设备请求。
  if (flushed) {
    *flushed = true;
  }
  return r;
}

// Flush for bluefs special files.
// Does not add extents to h.
// Does not mark h as dirty.
// we do not need to dirty the log file (or it's compacting
// replacement) when the file size changes because replay is
// smart enough to discover it on its own.
// 内部日志使用预留映射直接写出，避免因自身增长再次记录日志。
uint64_t BlueFS::_flush_special(FileWriter *h)
{
  ceph_assert(h->file->fnode.ino <= 1);
  uint64_t length = h->get_buffer_length();
  uint64_t offset = h->get_pos();
  // 调用者必须先扩展日志，专用写回路径不会临时申请空间。
  ceph_assert(length + offset <= h->file->fnode.get_allocated());
  uint64_t new_data = _flush_data(h, offset + length, false);
  return new_data;
}

// 截短普通文件，先处理待写数据再将请求换算为存储偏移。
int BlueFS::truncate(FileWriter *h, uint64_t offset) /*_WF_WLDF*/
{
  // 锁住写句柄，保证检查截断位置后不会插入新的追加。
  std::lock_guard hl(h->lock);
  auto& fnode = h->file->fnode;

  // we never truncate internal log files
  ceph_assert(fnode.ino > 1);

  dout(10) << __func__ << " 0x" << std::hex << offset << std::dec
           << " file " << fnode << dendl;

  // truncate off unflushed data?
  // 不支持从尚未写出的缓冲中间切断，命中该范围会中止。
  if (h->get_pos() < offset &&
      h->get_pos() + h->get_buffer_length() > offset) {
    dout(20) << __func__ << " tossing out last " << offset - h->get_pos()
	     << " unflushed bytes" << dendl;
    ceph_abort_msg("actually this shouldn't happen");
  }
  // 有待写数据时先强制提交，失败则保留错误并停止截断。
  if (h->get_buffer_length()) {
    int r = _flush_F(h, true);
    if (r < 0)
      return r;
  }
  // 封装文件只接受清空或保留完整内容两种请求。
  if (h->file->envelope_mode()) {
    // We cannot do random truncation.
    // But it is observed that RocksDB truncates WALs right at the end of written data.
    ceph_assert(offset == h->file->fnode.content_size || offset == 0);
    if (offset == h->file->fnode.content_size) {
      // 保留完整内容时换成包含封装开销的存储长度。
      offset = h->file->fnode.size;
    }
  }
  return _truncate_LDF(h, offset);
}

// 关闭前回收超过实际文件末端的预分配空间。
int BlueFS::truncate_unused(FileWriter *h) /*_WF_WLDF*/
{
  // 独占写句柄直到确认最终文件长度并完成截断登记。
  std::lock_guard hl(h->lock);

  // we never truncate internal log files
  ceph_assert(h->file->fnode.ino > 1);

  // 先提交残留缓冲，不能把这些字节所需的区间当作未用空间。
  if (h->get_buffer_length()) {
    int r = _flush_F(h, true);
    if (r < 0)
      return r;
  }
  // Everything this file will ever hold has been flushed by now, so truncating
  // it to its current size gives back exactly the tail that preallocate() has
  // reserved and that was never written to. This works for envelope mode files
  // too, as fnode.size is the on-disk size there as well.
  dout(10) << __func__ << " file " << h->file->fnode << dendl;
  // 以实际存储长度为界，保留包含文件尾的分配单元。
  return _truncate_LDF(h, h->file->fnode.size);
}

// 截短文件映射，把可释放区间和对应元数据更新放入同一同步周期。
int BlueFS::_truncate_LDF(FileWriter *h, uint64_t offset) /*_WF_WLDF*/
{
  auto t0 = mono_clock::now();
  ceph_assert(ceph_mutex_is_locked(h->lock));
  auto& fnode = h->file->fnode;
  // 这里只允许缩短或维持长度，扩展请求会中止。
  if (offset > fnode.size) {
    ceph_abort_msg("truncate up not supported");
  }
  unittest_inject_delay();
  // 等旧写完成并刷新设备，防止回收后仍有旧请求写入。
  _flush_bdev(h);
  {
    // 依次锁住日志、脏集合和文件，统一修改事务、回收范围及映射。
    std::lock_guard ll(log.lock);
    std::lock_guard dl(dirty.lock);
    std::lock_guard fl(h->file->lock);
    // 已删除文件的区间已由删除路径接管，不能重复登记。
    if (h->file->deleted) {
      dout(10) << __func__ << " deleted, no-op" << dendl;
      return 0;
    }
    bool changed_extents = false;
    // 先撤销旧映射用量，结束时按保留部分重新记账。
    vselector->sub_usage(h->file->vselector_hint, fnode);
    uint64_t x_off = 0;
    // 把截断点转换为所在段及段内字节偏移。
    auto p = fnode.seek(offset, &x_off);
    if (p != fnode.extents.end()) {
      // 按该段实际设备的分配粒度向上取整，保留尾部所在单元。
      uint64_t cut_off = p2roundup(x_off, alloc_size[p->bdev]);
      // 刚好位于段首时从当前段开始整段移除。
      if (0 == cut_off) {
        // whole pextent to remove
        fnode.allocated = offset;
        changed_extents = true;
      } else if (cut_off < p->length) {
        // 截在段内且有完整单元可退时，只把对齐点以后的后缀列入待释放集合。
        dirty.pending_release[p->bdev].insert(p->offset + cut_off,
                                              p->length - cut_off);
        fnode.allocated = (offset - x_off) + cut_off;
        // 保留前缀后推进迭代器，避免后续整段删除再次处理该段。
        p->length = cut_off;
        changed_extents = true;
        ++p;
      } else {
        // Usually cut_off == p->length.
        // Case cut_off > p->length means that we misaligned the extent
        // or alloc size changed in the meantime.
        // In both cases just leave extent untouched.
        // 向上取整覆盖整段时保留该段，继续检查后面的段。
        fnode.allocated = (offset - x_off) + p->length;
        ++p;
      }
      // 后续各段全部从映射移除，物理归还仍要等待日志稳定。
      while (p != fnode.extents.end()) {
        dirty.pending_release[p->bdev].insert(p->offset, p->length);
        p = fnode.extents.erase(p);
        changed_extents = true;
      }
    }
    // 发生删段或缩段时，追加式增量无法表达丢掉的旧区间。
    if (changed_extents) {
      fnode.size = offset;
      // 重置增量基线并重算分配量，用完整节点替换旧映射。
      fnode.reset_delta();
      fnode.recalc_allocated();
      // 完整更新在日志锁内入队，回收集合仍由同一同步批次接管。
      log.t.op_file_update(fnode);
      // sad, but is_dirty must be set to signal flushing of the log
      h->file->is_dirty = true;
    // 仅逻辑长度变化也需标脏，让后续同步记录新末端。
    } else if (offset != fnode.size) {
      fnode.size = offset;
      // skipping log.t.op_file_update_inc, it will be done by flush()
      h->file->is_dirty = true;
    }
    // 用最终保留的区间和长度恢复选盘统计。
    vselector->add_usage(h->file->vselector_hint, fnode);
  }
  logger->tinc_with_max(l_bluefs_truncate_lat, mono_clock::now() - t0);
  return 0;
}

// 串行化同一句柄的追加与同步，正常同步只登记实际变脏的元数据。
int BlueFS::fsync(FileWriter *h)/*_WF_WD_WLD_WLNF_WNF*/
{
  // 写句柄锁覆盖设备等待和日志同步，防止待记录的文件状态再次变化。
  std::unique_lock hl(h->lock);
  return _fsync(h, false);
}

// 先同步文件数据，再按需等待描述该文件的元数据事务稳定。
int BlueFS::_fsync(FileWriter *h, bool force_dirty)/*_F_D_LD_LNF_NF*/
{
  auto t0 = mono_clock::now();
  _maybe_check_vselector_LNF();
  uint64_t old_dirty_seq = 0;
  {
    dout(10) << __func__ << " " << h << " " << h->file->fnode
             << " dirty " << h->file->is_dirty << dendl;
    // 强制写出低于阈值的尾部，失败则不继续确认元数据。
    int r = _flush_F(h, true);
    if (r < 0)
      return r;
    // 按写句柄刷新涉及的设备，是否在这里显式等待在途请求取决于编译选项和写入模式。
    _flush_bdev(h);
    // 封装文件关闭时即使没有新分配，也要强制记录结束状态。
    if (h->file->is_dirty || force_dirty) {
      // 数据刷新调用返回后再登记元数据，已解除最后链接的节点会跳过登记。
      _signal_dirty_to_log_D(h);
      // 清除本地标志只结束本次登记，日志是否稳定仍看文件序号。
      h->file->is_dirty = false;
    }
    {
      // 即使本次没有登记新变更，也要在脏集合锁下核对以前的同步目标。
      std::lock_guard dl(dirty.lock);
      if (dirty.seq_stable < h->file->dirty_seq) {
	// 记住本次必须等到的序号，释放脏集合锁后再走日志锁路径。
	old_dirty_seq = h->file->dirty_seq;
	dout(20) << __func__ << " file metadata was dirty (" << old_dirty_seq
		 << ") on " << h->file->fnode << ", flushing log" << dendl;
      }
    }
  }
  // 文件仍有未稳定的元数据时才需要同步日志。
  if (old_dirty_seq) {
    // 其他同步者可能已代为完成，日志路径会再次核对目标序号。
    _flush_and_sync_log_LD(old_dirty_seq);
  }
  // 同步要求满足后再判断是否触发日志压缩。
  _maybe_compact_log_LNF_NF_LD_D();
  logger->tinc_with_max(l_bluefs_fsync_lat, mono_clock::now() - t0);
  return 0;
}

// be careful - either h->file->lock or log.lock must be taken
// 按写句柄收集刷新范围，区分请求对象的生存期和设备缓存的刷新。
void BlueFS::_flush_bdev(FileWriter *h, bool check_mutext_locked)
{
  // 普通句柄靠自身锁保护，活动日志靠日志锁保护，临时独占句柄可跳过检查。
  if (check_mutext_locked) {
    if (h->file->fnode.ino > 1) {
      ceph_assert(ceph_mutex_is_locked(h->lock));
    } else if (h->file->fnode.ino == 1) {
      ceph_assert(ceph_mutex_is_locked(log.lock));
    }
  }
  // 保存自上次刷新以来写过的设备，后续清空句柄标记不影响本轮范围。
  std::array<bool, MAX_BDEV> flush_devs = h->dirty_devs;
  h->dirty_devs.fill(false);
  // 仅编入 HAVE_LIBAIO 且关闭同步写时，才把 running_aios 移到局部链表。
  // 移走链表不表示请求完成，等各上下文的 num_running 归零后才能释放请求及其缓冲。
#ifdef HAVE_LIBAIO
  if (!cct->_conf->bluefs_sync_write) {
    list<aio_t> completed_ios;
    _claim_completed_aios(h, &completed_ios);
    _wait_for_aio(h);
    completed_ios.clear();
  }
#endif
  // 不论是否进入等待分支，都按保存的设备位图调用刷新接口。
  _flush_bdev(flush_devs);
}

// 按设备位图执行刷新，避免一个文件的同步波及未写入的盘。
void BlueFS::_flush_bdev(std::array<bool, MAX_BDEV>& dirty_bdevs)
{
  // NOTE: this is safe to call without a lock.
  dout(20) << __func__ << dendl;
  for (unsigned i = 0; i < MAX_BDEV; i++) {
    // 此处不检查返回码，KernelDevice 按需执行 fdatasync，SPDK 的 NVMEDevice 直接返回零。
    if (dirty_bdevs[i])
      bdev[i]->flush();
  }
}

// 没有单个写句柄可供筛选时，按设备是否接入及慢盘占用决定刷新范围。
void BlueFS::_flush_bdev()
{
  // NOTE: this is safe to call without a lock.
  dout(20) << __func__ << dendl;
  for (unsigned i = 0; i < MAX_BDEV; i++) {
    // alloc space from BDEV_SLOW is unexpected.
    // So most cases we don't alloc from BDEV_SLOW and so avoiding flush not-used device.
    // 慢盘没有 BlueFS 占用时跳过，其他已接入设备都执行刷新。
    if (bdev[i] && (i != BDEV_SLOW || _get_used(i))) {
      bdev[i]->flush();
    }
  }
}

const char* BlueFS::get_device_name(unsigned id)
{
  if (id >= MAX_BDEV) return "BDEV_INV";
  const char* names[] = {"BDEV_WAL", "BDEV_DB", "BDEV_SLOW", "BDEV_NEWWAL", "BDEV_NEWDB"};
  return names[id];
}

void BlueFS::_update_allocate_stats(uint8_t id, const ceph::timespan& d)
{
  switch(id) {
    case BDEV_SLOW:
      logger->tinc_with_max(l_bluefs_slow_alloc_lat, d);
      break;
    case BDEV_DB:
      logger->tinc_with_max(l_bluefs_db_alloc_lat, d);
      break;
    case BDEV_WAL:
      logger->tinc_with_max(l_bluefs_wal_alloc_lat, d);
      break;
  }
}

// 为文件追加物理区间，单次申请必须凑足需求才会修改文件映射。
int BlueFS::_allocate(uint8_t id, uint64_t len,
		      uint64_t alloc_unit,
		      bluefs_fnode_t* node,
                      update_fn_t cb,
                      size_t alloc_attempts,
                      bool permit_dev_fallback)
{
  dout(10) << __func__ << " len 0x" << std::hex << len
           << " au 0x" << alloc_unit
           << std::dec << " from " << (int)id
           << " cooldown " << cooldown_deadline
           << dendl;
  ceph_assert(id < alloc.size());
  int64_t alloc_len = 0;
  PExtentVector extents;
  // 默认不指定物理起点，只有同盘续写才提供邻接提示。
  int64_t hint = -1;
  int64_t need = len;
  bool shared = is_shared_alloc(id);
  // 共享分配器的原生粒度可与 BlueFS 首选粒度不同。
  auto shared_unit = shared_alloc ? shared_alloc->alloc_unit : 0;
  bool was_cooldown = false;
  // 没有接入首选设备时跳过本盘申请，后面仍可判断是否换盘。
  if (alloc[id]) {
    // 零粒度表示使用当前设备的默认单位，换盘后会重新选择。
    if (!alloc_unit) {
      alloc_unit = alloc_size[id];
    }
    // do not attempt shared_allocator with bluefs alloc unit
    // when cooling down, fallback to slow dev alloc unit.
    // 共享盘近期申请失败时，冷却期内直接改用底层分配单位。
    if (shared && alloc_unit != shared_unit) {
       // 截止时间按实时时钟的整秒数比较。
       if (duration_cast<seconds>(real_clock::now().time_since_epoch()).count() <
           cooldown_deadline) {
         logger->inc(l_bluefs_alloc_shared_size_fallbacks);
         alloc_unit = shared_unit;
         was_cooldown = true;
       // 冷却已过时原子清零截止时间，恢复常规粒度尝试。
       } else if (cooldown_deadline.fetch_and(0)) {
         // we might get false cooldown_deadline reset at this point
         // but that's mostly harmless.
         dout(1) << __func__ << " shared allocation cooldown period elapsed"
                 << dendl;
       }
    }
    // 按本轮实际粒度取整，短分配也要与取整后的需求比较。
    need = round_up_to(len, alloc_unit);
    // 上一段在同一设备上时，优先尝试从它的物理末端继续分配。
    if (!node->extents.empty() && node->extents.back().bdev == id) {
      hint = node->extents.back().end();
    }
    // 只统计真正调用分配器的尝试，跳过空设备不计次数。
    ++alloc_attempts;
    extents.reserve(4);  // 4 should be (more than) enough for most allocations
    auto t0 = mono_clock::now();
    // 分配器可返回多个区间，返回值表示本次取得的总字节数。
    alloc_len = alloc[id]->allocate(need, alloc_unit, hint, &extents);
    _update_allocate_stats(id, mono_clock::now() - t0);
  }
  // 错误和只拿到部分空间都不能作为成功映射交给文件。
  if (alloc_len < 0 || alloc_len < need) {
    if (alloc[id]) {
      // 先退回本轮零散成果，重试仍需满足完整的原始请求。
      if (extents.size()) {
        // 短分配区间尚未接入文件，直接退还原分配器即可。
        alloc[id]->release(extents);
	extents.clear();
      }
      // 共享盘失败时按配置设置冷却截止时间，已在冷却中的尝试不再延长它。
      if (!was_cooldown && shared) {
        auto delay_s = cct->_conf->bluefs_failed_shared_alloc_cooldown;
        cooldown_deadline = delay_s +
          duration_cast<seconds>(real_clock::now().time_since_epoch()).count();
        dout(1) << __func__ << " shared allocation cooldown set for "
                << delay_s << "s"
                << dendl;
      }
      dout(1) << __func__ << " unable to allocate 0x" << std::hex << need
	      << " on bdev " << (int)id
              << ", allocator name " << alloc[id]->get_name()
              << ", allocator type " << alloc[id]->get_type()
              << ", capacity 0x" << alloc[id]->get_capacity()
              << ", block size 0x" << alloc[id]->get_block_size()
              << ", alloc unit 0x" << alloc_unit
              << ", free 0x" << alloc[id]->get_free()
              << ", fragmentation " << alloc[id]->get_fragmentation()
              << ", allocated 0x" << (alloc_len > 0 ? alloc_len : 0)
	      << std::dec << dendl;
    } else {
      dout(20) << __func__ << " alloc-id not set on index="<< (int)id
               << " unable to allocate 0x" << std::hex << need
	       << " on bdev " << (int)id << std::dec << dendl;
    }
    // 共享盘尚未尝试原生粒度时先在同盘重试，不受跨盘开关限制。
    if (alloc[id] && shared && alloc_unit != shared_unit) {
      alloc_unit = shared_unit;
      dout(20) << __func__ << " fallback to bdev "
	       << (int)id
               << " with alloc unit 0x" << std::hex << alloc_unit
               << std::dec << dendl;
      logger->inc(l_bluefs_alloc_shared_size_fallbacks);
      // 按原始字节数重新取整，保留回调和已尝试次数。
      return _allocate(id,
                       len,
                       alloc_unit,
                       node,
		       cb,
                       alloc_attempts,
                       permit_dev_fallback);
    // 只有允许换盘且下一槽位有分配器时才回退，慢盘是常规回退终点。
    } else if (permit_dev_fallback && id != BDEV_SLOW && alloc[id + 1]) {
      dout(20) << __func__ << " fallback to bdev "
	       << (int)id + 1
	       << dendl;
      // 先前确实尝试过分配才算回退到共享设备。
      if (alloc_attempts > 0 && is_shared_alloc(id + 1)) {
        logger->inc(l_bluefs_alloc_shared_dev_fallbacks);
      }
      // 下一设备从自身默认粒度重试，避免沿用上一盘的对齐要求。
      return _allocate(id + 1,
                       len,
                       0, // back to default alloc unit
                       node,
		       cb,
                       alloc_attempts,
                       permit_dev_fallback);
    } else {
      derr << __func__ << " allocation failed, needed 0x" << std::hex << need
           << dendl;
    }
    // 本盘和允许的回退路径都无法满足需求时返回空间不足。
    return -ENOSPC;
  } else {
    uint64_t used = _get_used(id);
    if (max_bytes[id] < used) {
      logger->set(max_bytes_pcounters[id], used);
      max_bytes[id] = used;
    }
    // 共享盘只在足额成功后按实际分配量入账，包含对齐余量。
    if (shared) {
      shared_alloc->bluefs_used += alloc_len;
    }
  }

  // 将分配器返回的区间补上实际设备号再依次接入文件。
  for (auto& p : extents) {
    bluefs_extent_t e(id, p.offset, p.length);
    // 文件映射保存实际设备号，后续读写和归还都以它为准。
    node->append_extent(e);
    // 可选回调按每个实际区间更新选盘用量，失败尝试不会触发它。
    if (cb) {
      cb(e);
    }
  }
  return 0;
}

// 把已分配范围扩展到指定末端，文件可读长度保持不变。
int BlueFS::preallocate(FileRef f, uint64_t off, uint64_t len)/*_LF*/
{
  // 先锁日志后锁文件，使新增映射和对应增量记录成对出现。
  std::lock_guard ll(log.lock);
  std::lock_guard fl(f->lock);
  dout(10) << __func__ << " file " << f->fnode << " 0x"
	   << std::hex << off << "~" << len << std::dec << dendl;
  // 已删除文件无需补充分配，避免把新空间挂到失效节点。
  if (f->deleted) {
    dout(10) << __func__ << "  deleted, no-op" << dendl;
    return 0;
  }
  ceph_assert(f->fnode.ino > 1);
  uint64_t allocated = f->fnode.get_allocated();
  // 只补已分配末端以外的差额，已覆盖的请求直接成功。
  if (off + len > allocated) {
    uint64_t want = off + len - allocated;

    // 按文件所属层选择首选盘，实际用量由逐段回调计入。
    int r = _allocate(vselector->select_prefer_bdev(f->vselector_hint),
      want,
      0,
      &f->fnode,
      [&](const bluefs_extent_t& e) {
	// 预分配先计物理区间用量，文件长度在真正写回时增长。
	vselector->add_usage(f->vselector_hint, e);
      });
    // 预分配失败向调用方传回错误，跳过增量登记。
    if (r < 0)
      return r;
    // 记录新增区间并保留脏标志，后续文件同步仍需确认日志进度。
    log.t.op_file_update_inc(f->fnode);
    f->is_dirty = true;
  }
  return 0;
}

// 同步目录操作和待写文件元数据，可单独禁止本轮压缩。
void BlueFS::sync_metadata(bool avoid_compact)/*_LNF_NF_LD_D*/
{
  bool can_skip_flush;
  {
    // 按日志锁到脏集合锁的顺序检查两种待同步来源。
    std::lock_guard ll(log.lock);
    std::lock_guard dl(dirty.lock);
    // 事务与脏文件集合都空才跳过刷新，待释放集合不单独触发写日志。
    can_skip_flush = log.t.empty() && dirty.files.empty();
  }
  if (can_skip_flush) {
    dout(10) << __func__ << " - no pending log events" << dendl;
  } else {
    utime_t start;
    lgeneric_subdout(cct, bluefs, 10) << __func__;
    start = ceph_clock_now();
    *_dout <<  dendl;
    // 先刷新设备上的数据，再提交可能引用它们的元数据事务。
    _flush_bdev(); // FIXME?
    // 常规同步会重新取得日志锁并合并当前脏文件增量。
    _flush_and_sync_log_LD();
    dout(10) << __func__ << " done in " << (ceph_clock_now() - start) << dendl;
  }

  // 即使本轮没有新事务，也可根据现有日志大小决定压缩。
  if (!avoid_compact) {
    _maybe_compact_log_LNF_NF_LD_D();
  }
}

// 自动压缩先检查恢复开关和规模阈值，再按配置选择实现。
void BlueFS::_maybe_compact_log_LNF_NF_LD_D()
{
  if (!cct->_conf->bluefs_replay_recovery_disable_compact &&
      _should_start_compact_log_L_N()) {
    auto t0 = mono_clock::now();
    // 同步方式全程阻止日志追加，异步方式允许在共用尾部继续写入。
    if (cct->_conf->bluefs_compact_log_sync) {
      _compact_log_sync_LNF_LD();
    } else {
      _compact_log_async_LD_LNF_D();
    }
    logger->tinc_with_max(l_bluefs_compaction_lat, mono_clock::now() - t0);
  }
}

// 打开写句柄，区分保留原映射的文件复用与从空文件开始写入。
int BlueFS::open_for_write(
  std::string_view dirname,
  std::string_view filename,
  FileWriter **h,
  bool overwrite)/*_LND*/
{
  _maybe_check_vselector_LNF();
  FileRef file;
  bool create = false;
  // 暂存截去的旧映射，等替换操作进入事务后再登记延迟释放。
  mempool::bluefs::vector<bluefs_extent_t> pending_release_extents;
  {
  // 依次锁住日志和节点表，使名称变更与事务记录保持同序。
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << "/" << filename << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  DirRef dir;
  // 父目录必须由调用方预先创建，缺失时不分配文件号。
  if (p == nodes.dir_map.end()) {
    // implicitly create the dir
    dout(20) << __func__ << "  dir " << dirname
	     << " does not exist" << dendl;
    return -ENOENT;
  } else {
    dir = p->second;
  }

  // 下界查找同时提供新名称在有序目录中的插入位置。
  map<string,FileRef>::iterator q = dir->file_map.lower_bound(filename);
  if (q == dir->file_map.end() || q->first != filename) {
    // 原地复用要求目标已经存在，缺少文件时返回找不到。
    if (overwrite) {
      dout(20) << __func__ << " dir " << dirname << " (" << dir
	       << ") file " << filename
	       << " does not exist" << dendl;
      return -ENOENT;
    }
    file = ceph::make_ref<File>();
    // 分配递增文件号，按目录取得选盘提示。
    file->fnode.ino = ++ino_last;
    file->vselector_hint = vselector->get_hint_by_dir(dirname);
    // 文件号索引和目录项引用同一节点，首次链接计数为一。
    nodes.file_map[ino_last] = file;
    dir->file_map.emplace_hint(q, string{filename}, file);
    ++file->refs;
    create = true;
    // 新空文件先计入文件数，后续分配才增加设备占用。
    vselector->add_usage(file->vselector_hint, file->fnode.size, true); // update file count
    logger->set(l_bluefs_num_files, nodes.file_map.size());
  } else {
    // overwrite existing file?
    file = q->second;
    // 复用已有文件时保留原长度和区间，供新写句柄原地覆盖。
    if (overwrite) {
      dout(20) << __func__ << " dir " << dirname << " (" << dir
	       << ") file " << filename
	       << " already exists, overwrite in place" << dendl;
    } else {
      dout(20) << __func__ << " dir " << dirname << " (" << dir
	       << ") file " << filename
	       << " already exists, truncate + overwrite" << dendl;
      // 普通新建遇到同名文件时保留节点身份，把旧内容和用量清空。
      vselector->sub_usage(file->vselector_hint, file->fnode);
      file->fnode.size = 0;
      vselector->add_usage(file->vselector_hint, file->fnode.size, true); // restore file count
      // 先移走旧区间再清理映射的派生状态，不能立即归还物理空间。
      pending_release_extents.swap(file->fnode.extents);

      // 清除旧分配长度和索引，后续写入将重新申请区间。
      file->fnode.clear_extents();
    }
  }
  ceph_assert(file->fnode.ino > 1);

  file->fnode.mtime = ceph_clock_now();
  dout(20) << __func__ << " mapping " << dirname << "/" << filename
    << " vsel_hint " << file->vselector_hint << dendl;
  // 写句柄为每个已接入设备准备独立请求上下文。
  *h = _create_writer(file);
  // 文件名后缀决定写入类型，目录提示另行决定首选设备。
  if (boost::algorithm::ends_with(filename, ".log")) {
    if (conf_wal_envelope_mode) {
      // 启用封装时使旧索引失效，按当前文件身份生成尾标记。
      file->fnode.encoding = ENVELOPE;
      file->envelopes_indexed = false;
      file->stamp = File::envelope_t::generate_stamp(super.uuid, file->fnode.ino);
      dout(20) << " stamp=#" << std::hex << file->stamp << std::dec << dendl;
    }
    (*h)->writer_type = BlueFS::WRITER_WAL;
    if (logger && !overwrite) {
      logger->inc(l_bluefs_files_written_wal);
    }
  // 表文件使用单独的写入统计类别。
  } else if (boost::algorithm::ends_with(filename, ".sst")) {
    (*h)->writer_type = BlueFS::WRITER_SST;
    if (logger) {
      logger->inc(l_bluefs_files_written_sst);
    }
  }

  // 先记录文件节点，只有新建名称才需要追加目录链接。
  log.t.op_file_update(file->fnode);
  if (create) {
    // 新节点先于目录链接进入日志，重放可按文件号找到它。
    log.t.op_dir_link(dirname, filename, file->fnode.ino);
  }

  // 在脏集合锁下把旧区间转入待释放集合，等替换记录稳定。
  std::lock_guard dl(dirty.lock);
  for (auto& p : pending_release_extents) {
    dirty.pending_release[p.bdev].insert(p.offset, p.length);
  }
  }

  dout(10) << __func__ << " h " << *h << " on " << file->fnode << dendl;
  return 0;
}

// 为写句柄绑定文件系统块大小和每台可用设备的请求上下文。
BlueFS::FileWriter *BlueFS::_create_writer(FileRef f)
{
  FileWriter *w = new FileWriter(f, super.block_size);
  for (unsigned i = 0; i < MAX_BDEV; ++i) {
    // 一个文件可能回退到其他设备，不能只为首选盘建立上下文。
    if (bdev[i]) {
      w->iocv[i] = new IOContext(cct, NULL);
    }
  }
  return w;
}

// 逐盘等待该写句柄已提交的异步请求，避免销毁仍在使用的上下文。
void BlueFS::_drain_writer(FileWriter *h)
{
  dout(10) << __func__ << " " << h << " type " << h->writer_type << dendl;
  //h->buffer.reassign_to_mempool(mempool::mempool_bluefs_file_writer);
  for (unsigned i=0; i<MAX_BDEV; ++i) {
    if (bdev[i]) {
      // 只有实际建立过的请求上下文才需要等待。
      if (h->iocv[i]) {
	h->iocv[i]->aio_wait();
      }
    }
  }
  // sanity
  if (h->file->fnode.size >= (1ull << 30)) {
    dout(10) << __func__ << " file is unexpectedly large:" << h->file->fnode << dendl;
  }
}

// 内部关闭只排空请求并销毁句柄，日志同步由调用方安排。
void BlueFS::_close_writer(FileWriter *h)
{
  _drain_writer(h);
  delete h;
}
// 关闭普通写句柄前同步剩余数据和必要的结束标记。
void BlueFS::close_writer(FileWriter *h)
{
  dout(10) << __func__ << " h=" << h << " file=" << h->file << dendl;
  {
    // 在写句柄锁内完成最终同步，退出锁作用域后才能销毁锁本身。
    std::unique_lock hl(h->lock);
    bool force_dirty = false;
    // 仅封装文件需要在关闭时从可继续扫描的状态切换到已结束状态。
    if (h->file->envelope_mode()) {
      ceph_assert(h->file->fnode.encoding == ENVELOPE);
      // 封装文件标记为已结束，恢复扫描据此受记录的文件长度约束。
      h->file->fnode.encoding = ENVELOPE_FIN;
      // we force fsync by forcing dirty flag
      // 即使上次同步后没有新增数据，也要记录编码状态变化。
      force_dirty = true;
    }
    // don't lose data added since last fsync()
    // 执行最终同步并排空句柄请求，此接口不向调用者返回同步结果。
    _fsync(h, force_dirty);
    _drain_writer(h);
  }
  delete h;
}

uint64_t BlueFS::debug_get_dirty_seq(FileWriter *h)
{
  std::lock_guard l(h->lock);
  return h->file->dirty_seq;
}

bool BlueFS::debug_get_is_dev_dirty(FileWriter *h, uint8_t dev)
{
  std::lock_guard l(h->lock);
  return h->dirty_devs[dev];
}

void BlueFS::collect_alerts(osd_alert_list_t& alerts) {
  if (bdev[BDEV_DB] &&
    (!is_shared_alloc(BDEV_DB) /*BlueStore is collecting alerts for its bdev*/) ) {
    bdev[BDEV_DB]->collect_alerts(alerts, "DB");
  }
  if (bdev[BDEV_WAL] /*WAL is never shared*/) {
    bdev[BDEV_WAL]->collect_alerts(alerts, "WAL");
  }
  _update_logger_stats(); // just to have it updated more frequently
}

// 按目录和文件名建立读句柄，封装文件按需重建内容索引。
int BlueFS::open_for_read(
  std::string_view dirname,
  std::string_view filename,
  FileReader **h,
  bool random)/*_N*/
{
  _maybe_check_vselector_LNF();
  // 在节点锁内完成两级查找并取得文件引用，防止名称被并发移除。
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << "/" << filename
	   << (random ? " (random)":" (sequential)") << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  // 父目录缺失时直接返回找不到。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " not found" << dendl;
    return -ENOENT;
  }
  DirRef dir = p->second;

  map<string,FileRef>::iterator q = dir->file_map.find(filename);
  // 目录存在也需验证文件名，失败时不创建读句柄。
  if (q == dir->file_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " (" << dir
	     << ") file " << filename
	     << " not found" << dendl;
    return -ENOENT;
  }
  File *file = q->second.get();
  bool envelope = file->envelope_mode();
  // 新写过的封装文件可能尚未建立索引，首次打开时补建。
  if (envelope && !file->envelopes_indexed) {
    _envmode_index_file(file);
  }
  // 随机读使用四千零九十六字节窗口，顺序读使用配置的预读量。
  *h = new FileReader(file, random ? 4096 : cct->_conf->bluefs_max_prefetch,
    // 封装读取按索引控制内容边界，底层忽略文件末端并关闭缓冲模式。
    {.ignore_eof = envelope,
     .buffered = envelope ? false : cct->_conf->bluefs_buffered_io});
  dout(10) << __func__ << " h " << *h << " on " << file->fnode << dendl;
  return 0;
}

// 在同一日志事务中处理目标替换、建立新名称和撤销旧名称。
int BlueFS::rename(
  std::string_view old_dirname, std::string_view old_filename,
  std::string_view new_dirname, std::string_view new_filename)/*_LND*/
{
  // 日志锁保证操作次序，节点锁阻止其他查找看到部分重命名。
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << old_dirname << "/" << old_filename
	   << " -> " << new_dirname << "/" << new_filename << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(old_dirname);
  // 源目录缺失时不改变目标目录。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << old_dirname << " not found" << dendl;
    return -ENOENT;
  }
  DirRef old_dir = p->second;
  map<string,FileRef>::iterator q = old_dir->file_map.find(old_filename);
  // 必须先取得源节点引用，源名称不存在就直接退出。
  if (q == old_dir->file_map.end()) {
    dout(20) << __func__ << " dir " << old_dirname << " (" << old_dir
	     << ") file " << old_filename
	     << " not found" << dendl;
    return -ENOENT;
  }
  FileRef file = q->second;

  p = nodes.dir_map.find(new_dirname);
  // 目标目录也必须存在，重命名不会代为建目录。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << new_dirname << " not found" << dendl;
    return -ENOENT;
  }
  DirRef new_dir = p->second;
  q = new_dir->file_map.find(new_filename);
  // 已有目标需要先解除它与原目标节点的链接。
  if (q != new_dir->file_map.end()) {
    dout(20) << __func__ << " dir " << new_dirname << " (" << old_dir
	     << ") file " << new_filename
	     << " already exists, unlinking" << dendl;
    // 此分支要求源和目标指向不同节点，同名自替换会触发断言。
    ceph_assert(q->second != file);
    // 先记录撤销目标名称，重放时为后面的同名链接腾出位置。
    log.t.op_dir_unlink(new_dirname, new_filename);
    // 若目标只剩这一条链接，旧目标的空间进入延迟释放流程。
    _drop_link_DF(q->second);
  }

  dout(10) << __func__ << " " << new_dirname << "/" << new_filename << " "
	   << " " << file->fnode << dendl;

  // 新旧名称一增一减，源文件的链接总数保持不变。
  new_dir->file_map[string{new_filename}] = file;
  old_dir->file_map.erase(string{old_filename});

  // 重放先建立新名称再撤销旧名称，源节点始终有链接。
  log.t.op_dir_link(new_dirname, new_filename, file->fnode.ino);
  log.t.op_dir_unlink(old_dirname, old_filename);
  return 0;
}

// 在节点表中建立空目录并将创建操作加入当前事务。
int BlueFS::mkdir(std::string_view dirname)/*_LN*/
{
  // 先锁日志和节点表，把查重与插入放在同一临界区。
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  // 已存在的目录不能被空目录覆盖。
  if (p != nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " exists" << dendl;
    return -EEXIST;
  }
  nodes.dir_map[string{dirname}] = ceph::make_ref<Dir>();
  // 此处只登记事务，持久化由后续元数据同步完成。
  log.t.op_dir_create(dirname);
  return 0;
}

// 删除已存在的空目录，并按相同顺序记录日志。
int BlueFS::rmdir(std::string_view dirname)/*_LN*/
{
  // 持有日志和节点锁，避免判空后又出现新目录项。
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << dendl;
  auto p = nodes.dir_map.find(dirname);
  // 目录不存在与目录非空分别返回不同错误。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " does not exist" << dendl;
    return -ENOENT;
  }
  DirRef dir = p->second;
  // 非空目录不能直接删除，否则会遗漏文件链接和空间回收。
  if (!dir->file_map.empty()) {
    dout(20) << __func__ << " dir " << dirname << " not empty" << dendl;
    return -ENOTEMPTY;
  }
  // 撤去内存目录并登记移除记录，等待后续同步。
  nodes.dir_map.erase(p);
  log.t.op_dir_remove(dirname);
  return 0;
}

// 在节点锁下查询当前内存目录表是否包含指定名称。
bool BlueFS::dir_exists(std::string_view dirname)/*_N*/
{
  std::lock_guard nl(nodes.lock);
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  bool exists = p != nodes.dir_map.end();
  dout(10) << __func__ << " " << dirname << " = " << (int)exists << dendl;
  return exists;
}

// 查询当前目录项的文件属性，长度和修改时间可分别省略。
int BlueFS::stat(std::string_view dirname, std::string_view filename,
		 uint64_t *size, utime_t *mtime)/*_N*/
{
  // 节点锁保证两级名称查找期间目录项不会被移除。
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << "/" << filename << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  // 缺失目录时不填写任何输出参数。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " not found" << dendl;
    return -ENOENT;
  }
  DirRef dir = p->second;
  map<string,FileRef>::iterator q = dir->file_map.find(filename);
  // 文件名缺失与目录缺失都向上返回找不到。
  if (q == dir->file_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " (" << dir
	     << ") file " << filename
	     << " not found" << dendl;
    return -ENOENT;
  }
  File *file = q->second.get();
  dout(10) << __func__ << " " << dirname << "/" << filename
	   << " " << file->fnode << dendl;

  if (size) {
    // 封装文件对外只报告内容长度，排除长度头和尾标记。
    if (file->envelope_mode()) {
      *size = file->fnode.content_size;
    } else {
      *size = file->fnode.size;
    }
  }

  // 调用方要求时间时才写回节点的修改时间。
  if (mtime)
    *mtime = file->fnode.mtime;
  return 0;
}

// 在当前实例的文件节点上取得排他标记，缺少锁文件时创建它。
int BlueFS::lock_file(std::string_view dirname, std::string_view filename,
		      FileLock **plock)/*_LN*/
{
  // 日志锁覆盖可能的创建事务，节点锁串行化检查和设置锁标记。
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << "/" << filename << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  // 允许新建锁文件，但要求所属目录已存在。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " not found" << dendl;
    return -ENOENT;
  }
  DirRef dir = p->second;
  auto q = dir->file_map.lower_bound(filename);
  FileRef file;
  // 首次加锁要同时建立文件号索引和目录链接。
  if (q == dir->file_map.end() || q->first != filename) {
    dout(20) << __func__ << " dir " << dirname << " (" << dir
	     << ") file " << filename
	     << " not found, creating" << dendl;
    file = ceph::make_ref<File>();
    file->fnode.ino = ++ino_last;
    file->fnode.mtime = ceph_clock_now();
    nodes.file_map[ino_last] = file;
    dir->file_map.emplace_hint(q, string{filename}, file);
    logger->set(l_bluefs_num_files, nodes.file_map.size());
    ++file->refs;
    // 记录的是文件和名称，运行时锁标记不会写入这些操作。
    log.t.op_file_update(file->fnode);
    // 新建锁文件的名称与文件号同批记录，重放后仍能按路径找到它。
    log.t.op_dir_link(dirname, filename, file->fnode.ino);
  } else {
    file = q->second;
    // 同一节点已被锁定时立即返回，调用方不会在这里排队等待。
    if (file->locked) {
      dout(10) << __func__ << " already locked" << dendl;
      return -ENOLCK;
    }
  }
  // 持锁标记和返回的句柄引用同一个节点。
  file->locked = true;
  *plock = new FileLock(file);
  dout(10) << __func__ << " locked " << file->fnode
	   << " with " << *plock << dendl;
  return 0;
}

// 在节点锁下清除排他标记并销毁锁句柄，保留锁文件。
int BlueFS::unlock_file(FileLock *fl)/*_N*/
{
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << fl << " on " << fl->file->fnode << dendl;
  // 解锁要求句柄仍然持有对应节点上的锁。
  ceph_assert(fl->file->locked);
  // 清除节点上的占用标记后释放句柄持有的引用。
  fl->file->locked = false;
  delete fl;
  return 0;
}

// 列出根下目录或指定目录内的文件，并补上两个相对路径项。
int BlueFS::readdir(std::string_view dirname, vector<string> *ls)/*_N*/
{
  // dirname may contain a trailing /
  // 去掉一个末尾分隔符，使根路径也能按空名称识别。
  if (!dirname.empty() && dirname.back() == '/') {
    dirname.remove_suffix(1);
  }
  // 节点锁覆盖整个枚举过程，防止并发增删使迭代器失效。
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << dendl;
  // 空名称枚举目录表，其他名称枚举对应目录的文件表。
  if (dirname.empty()) {
    // list dirs
    ls->reserve(nodes.dir_map.size() + 2);
    for (auto& q : nodes.dir_map) {
      ls->push_back(q.first);
    }
  } else {
    // list files in dir
    map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
    // 指定目录不存在时直接返回，不附加相对路径项。
    if (p == nodes.dir_map.end()) {
      dout(20) << __func__ << " dir " << dirname << " not found" << dendl;
      return -ENOENT;
    }
    DirRef dir = p->second;
    ls->reserve(dir->file_map.size() + 2);
    for (auto& q : dir->file_map) {
      ls->push_back(q.first);
    }
  }
  // 两种成功路径都补入当前目录和上级目录。
  ls->push_back(".");
  ls->push_back("..");
  return 0;
}

// 撤销指定目录项，最后一个链接消失时安排文件空间回收。
int BlueFS::unlink(std::string_view dirname, std::string_view filename)/*_LND*/
{
  auto t0 = mono_clock::now();
  // 先锁日志再锁节点表，保证名称检查、解除链接和删除记录连续。
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  dout(10) << __func__ << " " << dirname << "/" << filename << dendl;
  map<string,DirRef>::iterator p = nodes.dir_map.find(dirname);
  // 父目录缺失时没有可删除的名称。
  if (p == nodes.dir_map.end()) {
    dout(20) << __func__ << " dir " << dirname << " not found" << dendl;
    return -ENOENT;
  }
  DirRef dir = p->second;
  map<string,FileRef>::iterator q = dir->file_map.find(filename);
  // 文件名不存在时不写解除链接记录。
  if (q == dir->file_map.end()) {
    dout(20) << __func__ << " file " << dirname << "/" << filename
	     << " not found" << dendl;
    return -ENOENT;
  }
  FileRef file = q->second;
  // 持有文件锁标记时拒绝删除，保留目录项供解锁使用。
  if (file->locked) {
    dout(20) << __func__ << " file " << dirname << "/" << filename
             << " is locked" << dendl;
    return -EBUSY;
  }
  // 先从内存目录撤下名称，局部引用让节点存活到链接处理结束。
  dir->file_map.erase(q);
  // 解除名称的操作先入事务，最后一个链接还会追加文件删除记录。
  log.t.op_dir_unlink(dirname, filename);
  // 递减链接计数并按需记录文件删除，物理空间此时仍可能被旧日志引用。
  _drop_link_DF(file);
  logger->tinc_with_max(l_bluefs_unlink_lat, mono_clock::now() - t0);

  return 0;
}

// 按日志盘、数据库盘、慢盘的顺序查询首个已配置角色的介质类型。
bool BlueFS::wal_is_rotational()
{
  if (bdev[BDEV_WAL]) {
    return bdev[BDEV_WAL]->is_rotational();
  } else if (bdev[BDEV_DB]) {
    return bdev[BDEV_DB]->is_rotational();
  }
  return bdev[BDEV_SLOW]->is_rotational();
}

// 没有数据库盘时用慢盘的旋转介质属性作为结果。
bool BlueFS::db_is_rotational()
{
  if (bdev[BDEV_DB]) {
    return bdev[BDEV_DB]->is_rotational();
  }
  return bdev[BDEV_SLOW]->is_rotational();
}

/*
  Algorithm.
  do_replay_recovery_read is used when bluefs log abruptly ends, but it seems that more data should be there.
  Idea is to search disk for definiton of extents that will be accompanied with bluefs log in future,
  and try if using it will produce healthy bluefs transaction.
  We encode already known bluefs log extents and search disk for these bytes.
  When we find it, we decode following bytes as extent.
  We read that whole extent and then check if merged with existing log part gives a proper bluefs transaction.
 */
// 重放短读时搜索可能缺失的日志区间，并用完整事务解码筛选候选。
int BlueFS::_do_replay_recovery_read(FileReader *log_reader,
				    size_t replay_pos,
				    size_t read_offset,
				    size_t read_len,
				    bufferlist* bl) {
  dout(1) << __func__ << " replay_pos=0x" << std::hex << replay_pos <<
    " needs 0x" << read_offset << "~" << read_len << std::dec << dendl;

  bluefs_fnode_t& log_fnode = log_reader->file->fnode;
  bufferlist bin_extents;
  // 编码当前已知的日志区间表，作为寻找后续映射的依据。
  ::encode(log_fnode.extents, bin_extents);
  dout(2) << __func__ << " log file encoded extents length = " << bin_extents.length() << dendl;

  // cannot process if too small to effectively search
  // 匹配使用编码末尾三十二字节，要求已有映射足够长。
  ceph_assert(bin_extents.length() >= 32);
  bufferlist last_32;
  last_32.substr_of(bin_extents, bin_extents.length() - 32, 32);

  //read fixed part from replay_pos to end of bluefs_log extents
  bufferlist fixed;
  uint64_t e_off = 0;
  // 从本条事务起点定位首段，重读已知部分作为固定前缀。
  auto e = log_fnode.seek(replay_pos, &e_off);
  ceph_assert(e != log_fnode.extents.end());
  int r = _bdev_read(e->bdev, e->offset + e_off, e->length - e_off, &fixed, ioc[e->bdev],
		     cct->_conf->bluefs_buffered_io);
  ceph_assert(r == 0);
  //capture dev of last good extent
  uint8_t last_e_dev = e->bdev;
  uint64_t last_e_off = e->offset;
  ++e;
  // 把剩余已知区间按文件顺序拼接到前缀。
  while (e != log_fnode.extents.end()) {
    r = _bdev_read(e->bdev, e->offset, e->length, &fixed, ioc[e->bdev],
		   cct->_conf->bluefs_buffered_io);
    ceph_assert(r == 0);
    last_e_dev = e->bdev;
    ++e;
  }
  // 前缀末端必须正好接上缺失数据的起点。
  ceph_assert(replay_pos + fixed.length() == read_offset);

  dout(2) << __func__ << " valid data in log = " << fixed.length() << dendl;

  // 为已尝试的候选集合提供比较规则。
  struct compare {
    // 设备号比较未命中时仍会比较偏移和长度，即使两者设备号不同。
    bool operator()(const bluefs_extent_t& a, const bluefs_extent_t& b) const {
      if (a.bdev < b.bdev) return true;
      if (a.offset < b.offset) return true;
      return a.length < b.length;
    }
  };
  // 在同一次恢复搜索中记录已经尝试的候选区间。
  std::set<bluefs_extent_t, compare> extents_rejected;
  // 从已读末段所在槽位起尝试三个槽位，跳过未接入设备。
  for (int dcnt = 0; dcnt < 3; dcnt++) {
    uint8_t dev = (last_e_dev + dcnt) % MAX_BDEV;
    if (bdev[dev] == nullptr) continue;
    dout(2) << __func__ << " processing " << get_device_name(dev) << dendl;
    interval_set<uint64_t> disk_regions;
    // 先把整盘纳入搜索范围，再剔除重放已知的文件占用。
    disk_regions.insert(0, bdev[dev]->get_size());
    for (auto f : nodes.file_map) {
      auto& e = f.second->fnode.extents;
      for (auto& p : e) {
	// 只扣除当前设备上的区间，其他盘的相同偏移不影响搜索。
	if (p.bdev == dev) {
	  disk_regions.erase(p.offset, p.length);
	}
      }
    }
    size_t disk_regions_count = disk_regions.num_intervals();
    dout(5) << __func__ << " " << disk_regions_count << " regions to scan on " << get_device_name(dev) << dendl;

    // 首盘从记录的物理偏移附近开始，后续设备从零开始。
    auto reg = disk_regions.lower_bound(last_e_off);
    //for all except first, start from beginning
    last_e_off = 0;
    // 起始位置之后没有候选范围时回绕到第一个范围。
    if (reg == disk_regions.end()) {
      reg = disk_regions.begin();
    }
    const uint64_t chunk_size = 4 * 1024 * 1024;
    const uint64_t page_size = 4096;
    const uint64_t max_extent_size = 16;
    // 重叠窗口同时容纳匹配串和紧随其后的候选区间编码。
    uint64_t overlay_size = last_32.length() + max_extent_size;
    // 每个剩余区间只扫描一轮，到末端时回绕。
    for (size_t i = 0; i < disk_regions_count; reg++, i++) {
      if (reg == disk_regions.end()) {
	reg = disk_regions.begin();
      }
      uint64_t pos = reg.get_start();
      uint64_t len = reg.get_len();

      // 分块缓冲在数据前多留一页，用于保存上一块末尾。
      std::unique_ptr<char[]> raw_data_p{new char[page_size + chunk_size]};
      char* raw_data = raw_data_p.get();
      memset(raw_data, 0, page_size);

      while (len > last_32.length()) {
	// 每次最多读取 4 MiB，最后一次以区域余量为准。
	uint64_t chunk_len = len > chunk_size ? chunk_size : len;
	dout(5) << __func__ << " read "
		<< get_device_name(dev) << ":0x" << std::hex << pos << "+" << chunk_len
		<< std::dec << dendl;
	// 从预留页之后填入数据，保留跨块搜索需要的前缀。
	r = _bdev_read_random(dev, pos, chunk_len,
	  raw_data + page_size, cct->_conf->bluefs_buffered_io);
	ceph_assert(r == 0);

	//search for fixed_last_32
	char* chunk_b = raw_data + page_size;
	char* chunk_e = chunk_b + chunk_len;

	// 匹配起点向前覆盖重叠区，避免漏掉落在块边界的编码。
	char* search_b = chunk_b - overlay_size;
	char* search_e = chunk_e;

	for (char* sp = search_b; ; sp += last_32.length()) {
	  // 查找已知映射的尾串，未命中时转入下一块。
	  sp = (char*)memmem(sp, search_e - sp, last_32.c_str(), last_32.length());
	  if (sp == nullptr) {
	    break;
	  }

	  char* n = sp + last_32.length();
	  dout(5) << __func__ << " checking location 0x" << std::hex << pos + (n - chunk_b) << std::dec << dendl;
	  bufferlist test;
	  // 只取匹配串之后可用的有限字节尝试解码新区间。
	  test.append(n, std::min<size_t>(max_extent_size, chunk_e - n));
	  bluefs_extent_t ne;
	  try {
	    bufferlist::const_iterator p = test.begin();
	    ::decode(ne, p);
	  // 候选描述不完整时继续寻找下一个匹配位置。
	  } catch (buffer::error& e) {
	    continue;
	  }
	  // 已尝试的区间不重复读盘验证。
	  if (extents_rejected.count(ne) != 0) {
	    dout(5) << __func__ << " extent " << ne << " already refected" <<dendl;
	    continue;
	  }
	  //insert as rejected already. if we succeed, it wouldn't make difference.
	  // 先记下本次候选，后续再次命中相同描述时可跳过。
	  extents_rejected.insert(ne);

	  // 排除无效设备、超长、越界或未按四千零九十六字节对齐的区间。
	  if (ne.bdev >= MAX_BDEV ||
	      bdev[ne.bdev] == nullptr ||
	      ne.length > 16 * 1024 * 1024 ||
	      (ne.length & 4095) != 0 ||
	      ne.offset + ne.length > bdev[ne.bdev]->get_size() ||
	      (ne.offset & 4095) != 0) {
	    dout(5) << __func__ << " refusing extent " << ne << dendl;
	    continue;
	  }
	  dout(5) << __func__ << " checking extent " << ne << dendl;

	  //read candidate extent - whole
	  bufferlist candidate;
	  // 将候选段接到固定前缀后，验证两部分能否共同构成事务。
	  candidate.append(fixed);
	  r = _bdev_read(ne.bdev, ne.offset, ne.length, &candidate, ioc[ne.bdev],
			 cct->_conf->bluefs_buffered_io);
	  ceph_assert(r == 0);

	  //check if transaction & crc is ok
	  bluefs_transaction_t t;
	  try {
	    bufferlist::const_iterator p = candidate.begin();
	    // 只有能与固定前缀一起解码的候选才有资格补入当前映射。
	    ::decode(t, p);
	  }
	  // 整体解码失败只否决当前候选，继续搜索。
	  catch (buffer::error& e) {
	    dout(5) << __func__ << " failed match" << dendl;
	    continue;
	  }

	  //success, it seems a probable candidate
	  // 对调用方只补交所缺字节，不能把候选段的其他内容一并返回。
	  uint64_t l = std::min<uint64_t>(ne.length, read_len);
	  //trim to required size
	  bufferlist requested_read;
	  requested_read.substr_of(candidate, fixed.length(), l);
	  bl->append(requested_read);
	  dout(5) << __func__ << " successful extension of log " << l << "/" << read_len << dendl;
	  // 映射接入整个候选段，读游标则只推进实际交付的长度。
	  log_fnode.append_extent(ne);
	  log_fnode.recalc_allocated();
	  // 只按本次短读补齐的字节数推进，剩余区间留给后续正常读取。
	  log_reader->buf.pos += l;
	  return l;
	}
	//save overlay for next search
	// 保存块尾用于下一轮跨界匹配，再推进盘上搜索位置。
	memcpy(search_b, chunk_e - overlay_size, overlay_size);
	pos += chunk_len;
	len -= chunk_len;
      }
    }
  }
  // 没有找到可解码的候选时返回零，调用方仍需判断短读。
  return 0;
}

void BlueFS::_check_vselector_LNF() {
  BlueFSVolumeSelector* vs = vselector->clone_empty();
  if (!vs) {
    return;
  }
  std::lock_guard ll(log.lock);
  std::lock_guard nl(nodes.lock);
  // Checking vselector is under log, nodes and file(s) locks,
  // so any modification of vselector must be under at least one of those locks.
  for (auto& f : nodes.file_map) {
    f.second->lock.lock();
    vs->add_usage(f.second->vselector_hint, f.second->fnode);
  }
  bool res = vselector->compare(vs);
  if (!res) {
    dout(0) << "Current:";
    vselector->dump(*_dout);
    *_dout << dendl;
    dout(0) << "Expected:";
    vs->dump(*_dout);
    *_dout << dendl;
  }
  ceph_assert(res);
  for (auto& f : nodes.file_map) {
    f.second->lock.unlock();
  }
  delete vs;
}

uint64_t BlueFS::probe_alloc_avail(int dev, uint64_t alloc_size)
{
  uint64_t total = 0;
  auto iterated_allocation = [&](uint64_t off, uint64_t len) {
    //only count in size that is alloc_size aligned
    uint64_t dist_to_alignment;
    uint64_t offset_in_block = off & (alloc_size - 1);
    if (offset_in_block == 0)
      dist_to_alignment = 0;
    else
      dist_to_alignment = alloc_size - offset_in_block;
    if (dist_to_alignment >= len)
      return;
    len -= dist_to_alignment;
    total += p2align(len, alloc_size);
  };
  if (alloc[dev]) {
    alloc[dev]->foreach(iterated_allocation);
  }
  return total;
}

void BlueFS::trim_free_space(const string& type, std::ostream& outss)
{
  unsigned bdev_id;
  if(type == "bdev-wal") {
    bdev_id = BDEV_WAL;
  } else if (type == "bdev-db") {
    bdev_id = BDEV_DB;
  } else {
    derr << __func__ << " unknown bdev type " << type << dendl;
    return;
  }
  auto iterated_allocation = [&](size_t off, size_t len) {
    ceph_assert(len > 0);
    interval_set<uint64_t> to_discard;
    to_discard.union_insert(off, len);
    bdev[bdev_id]->try_discard(to_discard, false, true);
  };
  if (!bdev[bdev_id]) {
    outss << "device " << type << " is not configured";
    return;
  }
  if (alloc[bdev_id]) {
    if (!bdev[bdev_id]->is_discard_supported()) {
      outss << "device " << type << " does not support trim";
      return;
    }
    if (is_shared_alloc(bdev_id)) {
      outss << "device " << type
            << " shares allocations with main device, trimming skipped.";
      return;
    }
    alloc[bdev_id]->foreach(iterated_allocation);
    outss << "device " << type << " trim done";
  }
}

// 后台线程每轮推进一次溢出清理，并按返回动作决定退出或等待。
void *BlueFS::SpilloverCleanerThread::entry() {
  auto cct = bluefs->cct;
  dout(10) << __func__ << " starting" << dendl;
  {
    // 在状态锁内发布已启动标记，唤醒等待启动的线程。
    std::lock_guard l(lock);
    start = true;
    cond.notify_all();
  }

  while (true) {
    {
      // 每轮开始时在同一把锁下读取停止请求。
      std::lock_guard l(lock);
      if (stop) {
        dout(10) << __func__ << " stopping" << dendl;
        break;
      }
    }

    auto start = ceph::mono_clock::now();
    // 释放线程状态锁后执行扫描或迁移，单独计量本轮工作耗时。
    SpillOverCleanerAction action = logic->advance(bluefs);
    auto end = ceph::mono_clock::now();

    auto run_time =
      std::chrono::duration_cast<std::chrono::milliseconds>(end - start);

    dout(20) << __func__
         << " logic=" << logic->name
         << " action=" << static_cast<int>(action)
         << " runtime=" << run_time.count() << "ms"
         << dendl;

    // 策略报告完成时结束线程，空闲时按配置秒数等待。
    if (action == SpillOverCleanerAction::DONE) {
      break;
    } else if (action == SpillOverCleanerAction::SLEEP) {
      auto dur = std::chrono::seconds(
        bluefs->cct->_conf->bluefs_spillover_idle_time);
      dout(20) << __func__
              << " entering sleep"
              << " interval s=" << dur.count()
              << dendl;
      // 条件等待暂时释放状态锁，通知或超时后回到循环检查停止请求。
      std::unique_lock l(lock);
      cond.wait_for(l, dur);
    } else if (action == SpillOverCleanerAction::CONTINUE) {
      // 继续工作时按本轮耗时和目标工作占比计算休息时间。
      double work_ratio =
        std::max(bluefs->cct->_conf->bluefs_spillover_cleaner_work_ratio, 0.01);
      auto dur = std::chrono::duration_cast<std::chrono::milliseconds>(
        run_time * (1.0 - work_ratio) / work_ratio);
      dout(20) << __func__
              << " entering wait"
              << " work_ratio=" << work_ratio
              << " runtime ms=" << run_time.count()
              << " sleep ms=" << dur.count()
              << dendl;
      // 毫秒级节流等待也可被通知提前唤醒。
      std::unique_lock l(lock);
      cond.wait_for(l, dur);
    }
  }

  {
    // 退出前在状态锁内清除启动和创建标记。
    std::lock_guard l(lock);
    start = false;
    created = false;
  }

  dout(10) << __func__ << " exiting" << dendl;

  return nullptr;
}

// 每次推进一个慢盘候选，旧列表耗尽后重新扫描目录。
BlueFS::SpillOverCleanerAction BlueFS::RebalanceToDB::advance(BlueFS *fs)
{
  // 新一轮扫描重置游标和跳过列表，之前繁忙的文件可再次入选。
  if (idx >= pending.size()) {
    last_scan_time = ceph_clock_now();
    pending.clear();
    skipped.clear();
    idx = 0;
    // 节点锁固定目录项，逐文件取锁检查实际分配位置。
    std::unique_lock nl(fs->nodes.lock);
    for (auto& [dir, dir_ref] : fs->nodes.dir_map) {
      for (auto& [fname, file_ref] : dir_ref->file_map) {
        // 内部日志由压缩路径管理，不能按普通文件迁移。
        if (file_ref->fnode.ino == 1) continue;

        // 持有文件锁再遍历区间，避免与截断或分配同时修改映射。
        std::lock_guard fl(file_ref->lock);

        // 只要有一段位于慢盘就把整个文件列为迁移候选。
        bool has_slow = std::any_of(
          file_ref->fnode.extents.begin(),
          file_ref->fnode.extents.end(),
          [](const auto& e) {
            return e.bdev == BlueFS::BDEV_SLOW;
          });

        if (has_slow)
          // 保存文件引用，使释放目录锁后仍能检查该节点。
          pending.push_back({dir + "/" + fname, file_ref});
      }
    }
    // 本轮找不到候选时让后台线程进入空闲等待。
    if (pending.empty()) {
      return SpillOverCleanerAction::SLEEP;
    }
  }
  // 先推进游标，本轮跳过或失败都不会立即重试同一项。
  auto& [path, file] = pending[idx++];
  int writers = file->num_writers.load(std::memory_order_relaxed);
  // MANIFEST is excluded from this check because
  // RocksDB keeps a writer open to it permanently.
  // 通常跳过仍有写句柄的文件，长期打开的清单路径按后缀例外处理。
  if (writers > 0 && !path.ends_with("/MANIFEST")) {
    // 保留本轮跳过的路径和写者数量，下一轮重新扫描时再判断。
    skipped.push_back({path, writers});
    return SpillOverCleanerAction::CONTINUE;
  }
  // 在目录锁外把整个文件迁往数据库盘，迁移内部会复查删除状态。
  int r = fs->migrate_file(
    fs->cct,
    file,
    BlueFS::BDEV_SLOW,
    BlueFS::BDEV_DB);

  // 只有成功返回才采集信息，已删除或已在目标盘也可能返回成功。
  if (r == 0) {
    uint64_t migrated;
    uint64_t size;
    {
      // 按文件锁下的当前分配量和长度记账，不能据此推断本轮实际复制量。
      std::lock_guard fl(file->lock);
      migrated = file->fnode.allocated;
      size = file->fnode.size;
    }
    append_entry(path,
      size,
      migrated,
      BlueFS::BDEV_SLOW,
      BlueFS::BDEV_DB);
  }
  // 单个文件失败也继续推进列表，后续重新扫描时仍可能再次选中。
  return SpillOverCleanerAction::CONTINUE;
}

void BlueFS::RebalanceToDB::append_entry(
    const std::string& path,
    uint64_t size,
    uint64_t migrated,
    int from_bdev,
    int to_bdev)
{
  std::ostringstream ss;
  ss << path
    << " size=0x" << std::hex << size
    << " migrated=0x" << migrated
    << std::dec
    << " from dev=" << from_bdev
    << "->" << to_bdev
    << " ts="
    << ceph_clock_now();

  history.push_back(ss.str());

  while (history.size() > max_history) {
    history.pop_front();
  }
}

void BlueFS::RebalanceToDB::dump_history(Formatter* f)
{
  f->open_array_section("Files Migrated");
  for (const auto& entry : history) {
    f->dump_string("File", entry);
  }
  f->close_section();
}

void BlueFS::RebalanceToDB::dump_plan(Formatter* f)
{
  f->open_array_section("pending_files");
  for (size_t i = idx; i < pending.size(); i++) {
    auto& [path, fileref] = pending[i];
    f->dump_string("file", path);
  }
  f->close_section();
  f->open_array_section("active_files");
  for (const auto& [path, writers] : skipped) {
    f->dump_string(
      "file",
      path + " num_writers=" + std::to_string(writers));
  }
  f->close_section();
  f->dump_stream("last_scan_time")
    << last_scan_time;
}

// ===============================================
// OriginalVolumeSelector

// 默认策略把日志盘的设备号直接编码为内部日志提示。
void* OriginalVolumeSelector::get_hint_for_log() const {
  return reinterpret_cast<void*>(BlueFS::BDEV_WAL);
}
// 从目录后缀选择设备提示，缺省使用数据库盘。
void* OriginalVolumeSelector::get_hint_by_dir(std::string_view dirname) const {
  uint8_t res = BlueFS::BDEV_DB;
  if (dirname.length() > 5) {
    // the "db.slow" and "db.wal" directory names are hard-coded at
    // match up with bluestore.  the slow device is always the second
    // one (when a dedicated block.db device is present and used at
    // bdev 0).  the wal device is always last.
    // 只有对应层具有容量时才把慢盘或预写日志目录映射到该层。
    if (boost::algorithm::ends_with(dirname, ".slow") && slow_total) {
      res = BlueFS::BDEV_SLOW;
    } else if (boost::algorithm::ends_with(dirname, ".wal") && wal_total) {
      res = BlueFS::BDEV_WAL;
    }
  }
  return reinterpret_cast<void*>(res);
}

// 还原提示中编码的首选设备编号，实际分配仍可能回退。
uint8_t OriginalVolumeSelector::select_prefer_bdev(void* hint)
{
  return (uint8_t)(reinterpret_cast<uint64_t>(hint));
}

// 向 RocksDB 提供数据库和慢层路径以及各自的容量提示。
void OriginalVolumeSelector::get_paths(const std::string& base, paths& res) const
{
  res.emplace_back(base, db_total);
  // 没有慢盘容量时复用数据库容量，避免向 RocksDB 传入零值。
  res.emplace_back(base + ".slow",
    slow_total ? slow_total : db_total); // use fake non-zero value if needed to
                                         // avoid RocksDB complains
}

#undef dout_prefix
#define dout_prefix *_dout << "OriginalVolumeSelector: "

void OriginalVolumeSelector::dump(ostream& sout) {
  sout << "*** no stats ***" << std::endl;
}

// ===============================================
// FitToFastVolumeSelector

// 优先快盘的策略只提供一个数据库路径，末项容量不参与分层。
void FitToFastVolumeSelector::get_paths(const std::string& base, paths& res) const {
  res.emplace_back(base, 1);  // size of the last db_path has no effect
}

// 用历史峰值估算数据库盘还能借给慢层的字节预算。
uint64_t RocksDBBlueFSVolumeSelector::get_effective_extra() const {
  // considering statically available db space vs.
  // - observed maximums on DB dev for DB/WAL/UNSORTED data
  // - observed maximum spillovers

  // max db usage we potentially observed
  uint64_t max_db_use = 0;
  // 预留内部日志、预写日志和数据库文件在数据库盘上的各自峰值。
  max_db_use += per_level_per_dev_max.at(BlueFS::BDEV_DB, LEVEL_LOG - LEVEL_FIRST);
  max_db_use += per_level_per_dev_max.at(BlueFS::BDEV_DB, LEVEL_WAL - LEVEL_FIRST);
  max_db_use += per_level_per_dev_max.at(BlueFS::BDEV_DB, LEVEL_DB - LEVEL_FIRST);
  // this could go to db hence using it in the estimation
  // 已溢出到慢盘的数据库层数据也可能回迁，要纳入预留。
  max_db_use += per_level_per_dev_max.at(BlueFS::BDEV_SLOW, LEVEL_DB - LEVEL_FIRST);

  auto db_total = l_totals[LEVEL_DB - LEVEL_FIRST];
  // 可借额度受配置上限和剩余容量共同限制，峰值超限时按零计算。
  uint64_t avail = std::min(
    db_avail4slow,
    max_db_use < db_total ? db_total - max_db_use : 0);

  return avail;
}

// 将逻辑层提示转换为本次分配的首选设备。
uint8_t RocksDBBlueFSVolumeSelector::select_prefer_bdev(void* h) {
  ceph_assert(h != nullptr);
  uint64_t hint = reinterpret_cast<uint64_t>(h);
  if (g_ceph_context->_conf->bluefs_debug_force_slow) {
    if (hint != LEVEL_LOG) {
      return BlueFS::BDEV_SLOW;
    }
  }
  uint8_t res;
  switch (hint) {
  case LEVEL_SLOW:
    // 慢层默认使用慢盘，只有存在可借额度时才考虑快盘。
    res = BlueFS::BDEV_SLOW;
    if (db_avail4slow > 0) {

      auto avail = get_effective_extra();
      // considering current DB dev usage for SLOW data
      // 比较的是慢层当前在数据库盘的占用，尚未扣除本次申请量。
      if (avail > per_level_per_dev_usage.at(BlueFS::BDEV_DB, LEVEL_SLOW - LEVEL_FIRST)) {
	res = BlueFS::BDEV_DB;
      }
    }
    break;
  // 内部日志和 RocksDB 预写日志属于不同逻辑层，但都优先使用日志盘。
  case LEVEL_LOG:
  case LEVEL_WAL:
    res = BlueFS::BDEV_WAL;
    break;
  // 数据库层及其他未单列的提示优先使用数据库盘。
  case LEVEL_DB:
  default:
    res = BlueFS::BDEV_DB;
    break;
  }
  return res;
}

// 按逻辑层容量生成 RocksDB 可见的两条数据路径。
void RocksDBBlueFSVolumeSelector::get_paths(const std::string& base, paths& res) const
{
  auto db_size = l_totals[LEVEL_DB - LEVEL_FIRST];
  res.emplace_back(base, db_size);
  auto slow_size = l_totals[LEVEL_SLOW - LEVEL_FIRST];
  // 慢层容量为零时提供数据库层容量作为路径提示。
  if (slow_size == 0) {
    slow_size = db_size;
  }
  res.emplace_back(base + ".slow", slow_size);
}

// 按目录后缀标识逻辑层，具体设备留到分配时再决定。
void* RocksDBBlueFSVolumeSelector::get_hint_by_dir(std::string_view dirname) const {
  uint8_t res = LEVEL_DB;
  if (dirname.length() > 5) {
    // the "db.slow" and "db.wal" directory names are hard-coded at
    // match up with bluestore.  the slow device is always the second
    // one (when a dedicated block.db device is present and used at
    // bdev 0).  the wal device is always last.
    // 即使没有专用慢盘也保留慢层身份，便于独立统计跨盘占用。
    if (boost::algorithm::ends_with(dirname, ".slow")) {
      res = LEVEL_SLOW;
    }
    else if (boost::algorithm::ends_with(dirname, ".wal")) {
      res = LEVEL_WAL;
    }
  }
  return reinterpret_cast<void*>(res);
}

void RocksDBBlueFSVolumeSelector::reset_history(ostream& sout) {
  per_level_per_dev_max.clear();
  sout << "Reset done." << std::endl;
}

void RocksDBBlueFSVolumeSelector::dump(ostream& sout) {
  auto max_x = per_level_per_dev_usage.get_max_x();
  auto max_y = per_level_per_dev_usage.get_max_y();

  sout << "RocksDBBlueFSVolumeSelector " << std::endl;
  sout << ">>Parameters<<"
    << " effective extra=" << byte_u_t(get_effective_extra())
    << " max extra=" << byte_u_t(db_avail4slow)
    << ", extra level=" << extra_level
    << ", l0_size=" << byte_u_t(level0_size)
    << ", l_base=" << byte_u_t(level_base)
    << ", l_multi=" << byte_u_t(level_multiplier)
    << std::endl;
  constexpr std::array<const char*, 8> names{ {
    "LEV/DEV",
    "WAL",
    "DB",
    "SLOW",
    "*",
    "*",
    "REAL",
    "FILES",
  } };
  const size_t width = 12;
  for (size_t i = 0; i < names.size(); ++i) {
    sout.setf(std::ios::left, std::ios::adjustfield);
    sout.width(width);
    sout << names[i];
  }
  sout << std::endl;
  for (size_t l = 0; l < max_y; l++) {
    sout.setf(std::ios::left, std::ios::adjustfield);
    sout.width(width);
    switch (l + LEVEL_FIRST) {
    case LEVEL_LOG:
      sout << "log"; break;
    case LEVEL_WAL:
      sout << "db.wal"; break;
    case LEVEL_DB:
      sout << "db"; break;
    case LEVEL_SLOW:
      sout << "db.slow"; break;
    case LEVEL_MAX:
      sout << "TOTAL"; break;
    }
    for (size_t d = 0; d < max_x; d++) {
      sout.setf(std::ios::left, std::ios::adjustfield);
      sout.width(width);
      sout << stringify(byte_u_t(per_level_per_dev_usage.at(d, l)));
    }
    sout.setf(std::ios::left, std::ios::adjustfield);
    sout.width(width);
    sout << stringify(per_level_files[l]) << std::endl;
  }
  ceph_assert(max_x == per_level_per_dev_max.get_max_x());
  ceph_assert(max_y == per_level_per_dev_max.get_max_y());
  sout << "MAXIMUMS:" << std::endl;
  for (size_t l = 0; l < max_y; l++) {
    sout.setf(std::ios::left, std::ios::adjustfield);
    sout.width(width);
    switch (l + LEVEL_FIRST) {
    case LEVEL_LOG:
      sout << "log"; break;
    case LEVEL_WAL:
      sout << "db.wal"; break;
    case LEVEL_DB:
      sout << "db"; break;
    case LEVEL_SLOW:
      sout << "db.slow"; break;
    case LEVEL_MAX:
      sout << "TOTAL"; break;
    }
    for (size_t d = 0; d < max_x - 1; d++) {
      sout.setf(std::ios::left, std::ios::adjustfield);
      sout.width(width);
      sout << stringify(byte_u_t(per_level_per_dev_max.at(d, l)));
    }
    sout.setf(std::ios::left, std::ios::adjustfield);
    sout.width(width);
    sout << stringify(byte_u_t(per_level_per_dev_max.at(max_x - 1, l)));
    sout << std::endl;
  }
  string sizes[] = {
    ">> SIZE <<",
    stringify(byte_u_t(l_totals[LEVEL_WAL - LEVEL_FIRST])),
    stringify(byte_u_t(l_totals[LEVEL_DB - LEVEL_FIRST])),
    stringify(byte_u_t(l_totals[LEVEL_SLOW - LEVEL_FIRST])),
  };
  for (size_t i = 0; i < (sizeof(sizes) / sizeof(sizes[0])); i++) {
    sout.setf(std::ios::left, std::ios::adjustfield);
    sout.width(width);
    sout << sizes[i];
  }
  sout << std::endl;
}

BlueFSVolumeSelector* RocksDBBlueFSVolumeSelector::clone_empty() const {
  RocksDBBlueFSVolumeSelector* ns =
    new RocksDBBlueFSVolumeSelector(0, 0, 0, 0, 0, 0, false);
  return ns;
}

bool RocksDBBlueFSVolumeSelector::compare(BlueFSVolumeSelector* other) {
  RocksDBBlueFSVolumeSelector* o = dynamic_cast<RocksDBBlueFSVolumeSelector*>(other);
  ceph_assert(o);
  bool equal = true;
  for (size_t x = 0; x < BlueFS::MAX_BDEV + 1; x++) {
    for (size_t y = 0; y < LEVEL_MAX - LEVEL_FIRST + 1; y++) {
      equal &= (per_level_per_dev_usage.at(x, y) == o->per_level_per_dev_usage.at(x, y));
    }
  }
  for (size_t t = 0; t < LEVEL_MAX - LEVEL_FIRST + 1; t++) {
    equal &= (per_level_files[t] == o->per_level_files[t]);
  }
  return equal;
}

// =======================================================
