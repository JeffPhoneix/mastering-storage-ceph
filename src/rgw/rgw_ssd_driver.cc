// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/asio/system_executor.hpp>

#include <boost/container/small_vector.hpp>

#include "common/async/completion.h"
#include "common/errno.h"
#include "common/async/blocked_completion.h"
#include "rgw_ssd_driver.h"

#if defined(HAVE_LIBURING)
#include <liburing.h>
#include <sys/eventfd.h>
#include <thread>
#endif

#if defined(__linux__)
#include <features.h>
#include <sys/xattr.h>
#endif

#include <filesystem>
#include <fstream>
#include <errno.h>
namespace efs = std::filesystem;

namespace rgw { namespace cache {

// 并发写用进程内原子序号区分同一键的临时文件。
static std::atomic<uint64_t> index{0};
// 建目录另用一组序号，避免多个创建者共用临时路径。
static std::atomic<uint64_t> dir_index{0};

// 环提交项携带处理函数和完成对象地址，回收线程据此区分读写并交还所有权。
// ThreadIoUringState 为每个提交线程保留一个环，初始化标志用于复用，另有事件描述符、回收线程和原子退出标志。
// init 按队列条目数建环，支持时声明单提交者，仅提交队列轮询使用毫秒空闲时长。
// 首次建环只有参数无效才保留两种轮询位重试，其他错误直接交回调用方。
// 建环后创建并注册事件描述符，创建失败撤销环，注册失败还须关闭描述符并复位。
// 注册成功才清除退出标志、启动回收线程并标记初始化完成。
// reap_loop 阻塞读取事件计数，被信号中断则重读，其他读取错误使线程退出。
// 一次唤醒可能对应多项完成，逐项取出回调参数，调用处理器后释放包装并确认消费。
// 即便没有回调数据也要推进完成队列，取尽当前可见项后再检查退出标志。
// 析构函数只处理初始化成功的环，先置退出标志再写事件计数唤醒可能阻塞的回收线程。
// 等回收线程退出后才销毁环并关闭描述符，这里没有逐笔等待所有在途请求的计数。
#if defined(HAVE_LIBURING)
namespace {  // anonymous namespace

// Type-erased CQE dispatch entry.  Stored as io_uring SQE user_data.
// The reaper thread recovers this pointer from each CQE and calls handler().
struct IoUringSqeData {
  using Handler = void(*)(struct io_uring_cqe* cqe, void* arg);
  Handler handler;   // type-specific CQE handler (e.g. IoUringAsyncReadOp::handle_cqe)
  void*   arg;       // raw Completion* pointer (ownership transferred)
};

struct ThreadIoUringState {
  io_uring ring{};
  bool initialized = false;
  int event_fd = -1;
  std::thread reaper_thread;
  std::atomic<bool> shutdown{false};

  int init(const DoutPrefixProvider* dpp, unsigned queue_depth, unsigned flags,
           unsigned sq_thread_idle_ms) {
    if (initialized) {
      return 0;
    }
    ldpp_dout(dpp, 30) << "URING: ThreadIoUringState::init():" << dendl;
    // SINGLE_ISSUER: only the owning thread submits to this ring.
    // CQ access (reaping) from the reaper thread is still allowed.
#ifdef IORING_SETUP_SINGLE_ISSUER
    flags |= IORING_SETUP_SINGLE_ISSUER;
#endif
    // Note: COOP_TASKRUN and DEFER_TASKRUN are intentionally NOT used.
    // They require the submitting thread to call io_uring_enter to flush
    // completions, which conflicts with the eventfd-based reaper model
    // where CQEs must be posted by the kernel autonomously.

    auto queue_init = [&](unsigned f) {
      struct io_uring_params params{};
      params.flags = f;
      if (f & IORING_SETUP_SQPOLL) {
        params.sq_thread_idle = sq_thread_idle_ms;
      }
      return io_uring_queue_init_params(queue_depth, &ring, &params);
    };

    int ret = queue_init(flags);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: URING: ThreadIoUringState::init(): io_uring_queue_init_params() failed"
                        << " flags=0x" << std::hex << flags
                        << std::dec << ": " << cpp_strerror(-ret) << dendl;
      // If init failed due to unsupported flags, retry with only basic flags
      if (ret != -EINVAL) {
        return ret;
      }
      // disable all flags except IORING_SETUP_IOPOLL and IORING_SETUP_SQPOLL and retry  (disables IORING_SETUP_SINGLE_ISSUER and IORING_SETUP_*POLL)
      unsigned basic_flags = flags & (IORING_SETUP_IOPOLL | IORING_SETUP_SQPOLL);
      ret = queue_init(basic_flags);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: URING: ThreadIoUringState::init(): io_uring_queue_init_params() retry failed"
                          << " flags=0x" << std::hex << basic_flags
                          << std::dec << ": " << cpp_strerror(-ret) << dendl;
        return ret;
      }
      flags = basic_flags;
    }

    // Create eventfd for CQE notifications to the reaper thread
    event_fd = ::eventfd(0, EFD_CLOEXEC);
    if (event_fd < 0) {
      int err = errno;
      ldpp_dout(dpp, 0) << "ERROR: URING: eventfd() failed: " << cpp_strerror(err) << dendl;
      io_uring_queue_exit(&ring);
      return -err;
    }

    ret = io_uring_register_eventfd(&ring, event_fd);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: URING: io_uring_register_eventfd() failed: " << cpp_strerror(-ret) << dendl;
      ::close(event_fd);
      event_fd = -1;
      io_uring_queue_exit(&ring);
      return ret;
    }

    // Start the reaper thread that processes CQEs asynchronously
    shutdown.store(false, std::memory_order_relaxed);
    reaper_thread = std::thread([this]() { reap_loop(); });

    initialized = true;
    ldpp_dout(dpp, 10) << "URING: ThreadIoUringState::init(): flags=0x" << std::hex << flags << std::dec << " ready" << dendl;
    return 0;
  }

  void reap_loop() {
    while (true) {
      uint64_t val = 0;
      ssize_t n = ::read(event_fd, &val, sizeof(val));
      if (n < 0) {
        if (errno == EINTR) continue;
        break;  // eventfd closed or error
      }
      // Reap all available CQEs
      struct io_uring_cqe* cqe;
      while (io_uring_peek_cqe(&ring, &cqe) == 0) {
        auto* sqe_data = static_cast<IoUringSqeData*>(io_uring_cqe_get_data(cqe));
        if (sqe_data) {
          sqe_data->handler(cqe, sqe_data->arg);
          delete sqe_data;
        }
        io_uring_cqe_seen(&ring, cqe);
      }
      if (shutdown.load(std::memory_order_relaxed)) break;
    }
  }

  ~ThreadIoUringState() {
    if (initialized) {
      shutdown.store(true, std::memory_order_relaxed);
      if (event_fd >= 0) {
        // Wake the reaper so it can exit
        uint64_t val = 1;
        [[maybe_unused]] auto _ = ::write(event_fd, &val, sizeof(val));
      }
      if (reaper_thread.joinable()) {
        reaper_thread.join();
      }
      io_uring_queue_exit(&ring);
      if (event_fd >= 0) {
        ::close(event_fd);
      }
    }
  }
};

thread_local ThreadIoUringState thread_uring_state;
}  // anonymous namespace
#endif // HAVE_LIBURING

// 按缓存分隔符拆出桶、版本、对象以及可选的块范围。
static std::vector<std::string> tokenize_key(std::string_view key)
{
    std::vector<std::string> tokens;
    size_t start = 0, end = 0;
    // 每轮截取到下一个分隔符，相邻分隔符之间保留空字段。
    while ((end = key.find(CACHE_DELIM, start)) != std::string_view::npos) {
        tokens.emplace_back(key.substr(start, end - start));
        // 越过单字节分隔符，从下一段继续查找。
        start = end + 1;
    }
    // Add the last token
    // 末尾有实际内容才追加最后一段。
    if (start < key.length()) {
        tokens.emplace_back(key.substr(start));
    }
    return tokens;
}

/*
* Parses key to return directory path and file name
*/
// 将逻辑键转换成桶和对象两级目录以及版本文件名。
static void parse_key(const DoutPrefixProvider* dpp, const std::string& location, const std::string& key, std::string& dir_path, std::string& file_name, bool temp = false) {
    ldpp_dout(dpp, 10) << __func__ << "() key is: " << key << dendl;
    std::string bucket_id, object, version;
    // 先按缓存键的字段顺序拆分，再重排成本地路径。
    std::vector<std::string> parts = tokenize_key(key);

    ldpp_dout(dpp, 10) << __func__ << "() parts.size() is " << parts.size() << dendl;

    // 仅三段头键或五段数据键会写输出，其他形状保持原值。
    if (parts.size() == 3 || parts.size() == 5) {
        bucket_id = parts[0];
        ldpp_dout(dpp, 10) <<  __func__ << "() bucket_id is " << bucket_id << dendl;
        // 对象名来自第三段，与第二段版本号的目录层次不同。
        object = parts[2];
        ldpp_dout(dpp, 10) <<  __func__ << "() object is " << object << dendl;
        version = parts[1];
        // 数据块把偏移和长度附到版本后，区分同版本的不同范围。
        if (parts.size() == 5) { //has offset and length
            version += CACHE_DELIM + parts[3] + CACHE_DELIM + parts[4];
        }
        // 只有待发布的临时文件才增加序号。
        if (temp) {
            version += "_" + std::to_string(index++);
        }
        ldpp_dout(dpp, 10) <<  __func__ << "() version is " << version << dendl;
        // 同一对象的多个版本和数据块共享目录。
        dir_path = location + "/" + bucket_id + "/" + object;
        file_name = version;
        ldpp_dout(dpp, 10) <<  __func__ << "() dir_path is " << dir_path << dendl;
    }
    return;
}

// 先建独立目录再改名，目录操作失败只记录而不向上返回错误。
static void create_directories(const DoutPrefixProvider* dpp, const std::string& dir_path)
{
    std::error_code ec;
    // 每次尝试生成自己的暂存目录名。
    std::string temp_dir_path = dir_path + "_" + std::to_string(dir_index++);
    // 目标已存在时不重设其权限。
    if (!efs::exists(dir_path, ec)) {
        // 递归创建暂存目录及缺少的父目录。
        if (!efs::create_directories(temp_dir_path, ec)) {
            ldpp_dout(dpp, 0) << "create_directories::: ERROR creating directory: '" << temp_dir_path <<
                            "' : " << ec.value() << dendl;
        } else {
            // 创建成功后再把目录切换到对象对应的名字。
            efs::rename(temp_dir_path, dir_path, ec);
            // 其他操作可能已改变目标路径，改名失败时尝试移除暂存目录。
            if (ec) {
                ldpp_dout(dpp, 0) << "create_directories::: ERROR renaming directory: '" << temp_dir_path <<
                            "' : " << ec.value() << dendl;
                efs::remove(temp_dir_path, ec);
            } else {
                // 用网关配置的用户和组调整新目录。
                uid_t uid = dpp->get_cct()->get_set_uid();
                gid_t gid = dpp->get_cct()->get_set_gid();

                ldpp_dout(dpp, 5) << "create_directories:: uid is " << uid << " and gid is " << gid << dendl;
                ldpp_dout(dpp, 5) << "create_directories:: changing permissions for directory: " << dendl;

                // 仅用户编号非零时修改属主和权限。
                if (uid) {
                    if (chown(dir_path.c_str(), uid, gid) == -1) {
                        ldpp_dout(dpp, 5) << "create_directories: chown return error: " << strerror(errno) << dendl;
                    }

                    // 即使修改属主失败也继续尝试为各类用户开放读写执行位。
                    if (chmod(dir_path.c_str(), S_IRWXU|S_IRWXG|S_IRWXO) == -1) {
                        ldpp_dout(dpp, 5) << "create_directories: chmod return error: " << strerror(errno) << dendl;
                    }
                }
            }
        }
    }
}

// 将目录与版本文件名拼为文件系统路径。
static inline std::string get_file_path(const DoutPrefixProvider* dpp, const std::string& dir_path, const std::string& file_name)
{
    return dir_path + "/" + file_name;
}

// 统一解析缓存路径，读取路径也会尝试补建目录。
static std::string create_dirs_get_filepath_from_key(const DoutPrefixProvider* dpp, const std::string& location, const std::string& key, bool temp=false)
{
    std::string dir_path, file_name;
    // 临时标志仅改变文件名，不改变所属对象目录。
    parse_key(dpp, location, key, dir_path, file_name, temp);
    // 创建失败仍会返回路径，后续打开操作可能报错。
    create_directories(dpp, dir_path);
    return get_file_path(dpp, dir_path, file_name);

}

// 当前线程已有环时直接复用，输出为空表示只探测初始化结果。
// 首次初始化分别读取完成轮询与提交轮询开关，后者另取空闲毫秒数。
// 完成轮询要求直接读写，真正的打开标志在准备各次读写时设置。
// 按驱动保存的队列深度创建线程状态，失败原样返回，成功才填写可选环地址。
#if defined(HAVE_LIBURING)
int SSDDriver::init_per_thread_uring(const DoutPrefixProvider* dpp, struct io_uring** ring_out) const
{
    // Fast path: ring already initialized for this thread
    ldpp_dout(dpp, 30) << "URING: SSDDriver::init_per_thread_uring: ring_out=0x" << std::hex << ring_out << std::dec << dendl;
    if (thread_uring_state.initialized) {
        if (ring_out) {
            *ring_out = &thread_uring_state.ring;
        }
        return 0;
    }

    unsigned flags = 0;
    std::string enabled_features;

    if (dpp->get_cct()->_conf->rgw_d4n_io_uring_iopoll) {
        flags |= IORING_SETUP_IOPOLL;
        enabled_features += "IOPOLL ";
    }
    unsigned sq_thread_idle_ms = 0;
    if (dpp->get_cct()->_conf->rgw_d4n_io_uring_sqpoll) {
        flags |= IORING_SETUP_SQPOLL;
        sq_thread_idle_ms = dpp->get_cct()->_conf.get_val<int64_t>("rgw_d4n_io_uring_sq_thread_idle_ms");
        enabled_features += "SQPOLL ";
    }
    // IOPOLL requires O_DIRECT file descriptors
    if (dpp->get_cct()->_conf->rgw_d4n_io_uring_direct_io ||
        dpp->get_cct()->_conf->rgw_d4n_io_uring_iopoll) {
        enabled_features += "O_DIRECT ";
    }

    int ret = thread_uring_state.init(dpp, IoUringQueueDepth, flags, sq_thread_idle_ms);
    if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: URING: Failed to initialize io_uring with flags=0x" << std::hex << flags << std::dec
                          << ", queue_depth=" << IoUringQueueDepth << ": " << cpp_strerror(-ret) << dendl;
        return ret;
    }

    if (flags & IORING_SETUP_SQPOLL) {
        ldpp_dout(dpp, 10) << "URING: SSDDriver: io_uring initialized: " << enabled_features
                           << ", queue_depth=" << IoUringQueueDepth
                           << ", sq_thread_idle_ms=" << sq_thread_idle_ms << dendl;
    } else {
        ldpp_dout(dpp, 10) << "URING: SSDDriver: io_uring initialized: " << enabled_features
                           << ", queue_depth=" << IoUringQueueDepth << dendl;
    }

    if (ring_out) {
        *ring_out = &thread_uring_state.ring;
    }

    return 0;
}
#endif // HAVE_LIBURING

// 初始化分区目录和异步后端，并尝试取得启动时可用容量。
int SSDDriver::initialize(const DoutPrefixProvider* dpp)
{
    // 假定分区路径非空，统一补上末尾分隔符。
    if(partition_info.location.back() != '/') {
      partition_info.location += "/";
    }

    // 管理调用跳过目录改动，但仍继续选择后端和查询容量。
    if (!admin) { // Only initialize or evict cache if radosgw-admin is not responsible for call 
      try {
	  // 已有目录只在显式启用启动淘汰时清理。
	  if (efs::exists(partition_info.location)) {
	      // 保留持久缓存时不遍历删除旧块。
	      if (dpp->get_cct()->_conf->rgw_d4n_l1_evict_cache_on_start) {
		  ldpp_dout(dpp, 5) << "initialize: evicting the persistent storage directory on start" << dendl;

		  // 先取运行用户和组，供清理前调整根目录权限。
		  uid_t uid = dpp->get_cct()->get_set_uid();
		  gid_t gid = dpp->get_cct()->get_set_gid();

		  ldpp_dout(dpp, 5) << "initialize:: uid is " << uid << " and gid is " << gid << dendl;
		  ldpp_dout(dpp, 5) << "initialize:: changing permissions for datacache directory." << dendl;

		  // 用户编号为零时跳过属主和模式变更。
		  if (uid) { 
		    if (chown(partition_info.location.c_str(), uid, gid) == -1) {
		      ldpp_dout(dpp, 5) << "initialize: chown return error: " << strerror(errno) << dendl;
		    }

		    // 修改权限失败只记录，仍会尝试清理目录内容。
		    if (chmod(partition_info.location.c_str(), S_IRWXU|S_IRWXG|S_IRWXO) == -1) {
		      ldpp_dout(dpp, 5) << "initialize: chmod return error: " << strerror(errno) << dendl;
		    }
		  }

		  // 递归删除每个子项，保留缓存根目录本身。
		  for (auto& p : efs::directory_iterator(partition_info.location)) {
		      efs::remove_all(p.path());
		  }
	      }
	  } else {
	      ldpp_dout(dpp, 5) << "initialize:: creating the persistent storage directory on start: " << partition_info.location << dendl;
	      std::error_code ec;
	      // 根目录缺失时递归创建，未创建成功也继续后端选择。
	      if (!efs::create_directories(partition_info.location, ec)) {
		  ldpp_dout(dpp, 0) << "initialize::: ERROR initializing the cache storage directory: '" << partition_info.location <<
				  "' : " << ec.value() << dendl;
	      } else {
		  // 创建成功后读取运行身份，准备调整新目录。
		  uid_t uid = dpp->get_cct()->get_set_uid();
		  gid_t gid = dpp->get_cct()->get_set_gid();

		  ldpp_dout(dpp, 5) << "initialize:: uid is " << uid << " and gid is " << gid << dendl;
		  ldpp_dout(dpp, 5) << "initialize:: changing permissions for datacache directory." << dendl;
		  
		  // 非零用户才尝试更改属主、组和访问权限。
		  if (uid) { 
		    if (chown(partition_info.location.c_str(), uid, gid) == -1) {
		      ldpp_dout(dpp, 5) << "initialize: chown return error: " << strerror(errno) << dendl;
		    }

		    // 权限设置与属主变更分别检查错误。
		    if (chmod(partition_info.location.c_str(), S_IRWXU|S_IRWXG|S_IRWXO) == -1) {
		      ldpp_dout(dpp, 5) << "initialize: chmod return error: " << strerror(errno) << dendl;
		    }
		  }
	      }
	  }
      // 文件系统异常只中止本轮目录维护，不作为初始化返回值。
      } catch (const efs::filesystem_error& e) {
	  ldpp_dout(dpp, 0) << "initialize::: ERROR initializing the cache storage directory '" << partition_info.location <<
				  "' : " << e.what() << dendl;
	  //return -EINVAL; Should return error from here?
      }
    }

    // Determine which I/O backend to use based on config
    // 读取用户请求的后端，实际选择还受编译支持和运行时探测限制。
    std::string backend_type = dpp->get_cct()->_conf.get_val<std::string>("rgw_d4n_io_backend_type");
    ldpp_dout(dpp, 5) << "SSDDriver: requested I/O backend type: " << backend_type << dendl;

// 请求使用环时检查内核开关，已打开却读值失败或值为正时直接回退，文件打不开仍尝试建环。
// 记录队列深度后在当前线程试建环，失败或未编入环支持时选择传统后端。
#if defined(HAVE_LIBURING)
    if (backend_type == "liburing") {
        // Check if io_uring is disabled in sysctl
        std::ifstream sysctl_file("/proc/sys/kernel/io_uring_disabled");
        if (sysctl_file.is_open()) {
            int io_uring_disabled_val = -1;
            if (sysctl_file >> io_uring_disabled_val) {
                ldpp_dout(dpp, 20) << "SSDDriver: URING: sysctl kernel.io_uring_disabled="
                                   << io_uring_disabled_val << dendl;
                if (io_uring_disabled_val > 0) {
                    ldpp_dout(dpp, 0) << "WARNING: URING: sysctl kernel.io_uring_disabled="
                                      << io_uring_disabled_val
                                      << ", falling back to libaio" << dendl;
                    use_io_uring = false;
                    goto skip_uring_init;
                }
            } else {
                ldpp_dout(dpp, 0) << "WARNING: URING: failed to read value from /proc/sys/kernel/io_uring_disabled"
                                  << ", falling back to libaio" << dendl;
                use_io_uring = false;
                goto skip_uring_init;
            }
        }

        // Try to initialize io_uring
        IoUringQueueDepth = dpp->get_cct()->_conf.get_val<int64_t>("rgw_d4n_io_uring_queue_depth");

        // IOPOLL requires O_DIRECT; force it when the admin left direct_io disabled
        if (dpp->get_cct()->_conf->rgw_d4n_io_uring_iopoll &&
            !dpp->get_cct()->_conf->rgw_d4n_io_uring_direct_io) {
            ldpp_dout(dpp, 0) << "WARNING: URING: IOPOLL requires O_DIRECT; forcing O_DIRECT for liburing I/O"
                              << dendl;
        }

        // Warm up the thread-local io_uring instance / detect any initialization issues early
        int uring_ret = init_per_thread_uring(dpp, nullptr);
        if (uring_ret < 0) {
            ldpp_dout(dpp, 0) << "WARNING: URING: io_uring initialization failed: " << cpp_strerror(-uring_ret)
                              << ", falling back to libaio" << dendl;
            use_io_uring = false;
        } else {
            ldpp_dout(dpp, 5) << "SSDDriver: URING: configured to use 'liburing' backend" << dendl;
            use_io_uring = true;
        }
    } else {
        ldpp_dout(dpp, 5) << "SSDDriver: URING: configured to use 'libaio' backend" << dendl;
        use_io_uring = false;
    }
#else
    if (backend_type == "liburing") {
        ldpp_dout(dpp, 0) << "ERROR: URING: io_uring backend requested but liburing not compiled in, falling back to using libaio" << dendl;
    }
    use_io_uring = false;
#endif

    // 后端探测被跳过时也从这里进入统一的回退判断。
    skip_uring_init:

    // Initialize libaio if that's what we're using
    // 传统后端按配置设置线程数与请求数，空闲时间为 120 秒，缺少对应平台支持则返回功能不可用。
    if (!use_io_uring) {
#if defined(HAVE_LIBAIO) && defined(__GLIBC__)
      // libaio setup
      struct aioinit ainit{0};
      ainit.aio_threads = dpp->get_cct()->_conf.get_val<int64_t>("rgw_d4n_libaio_aio_threads");
      ainit.aio_num = dpp->get_cct()->_conf.get_val<int64_t>("rgw_d4n_libaio_aio_num");
      ainit.aio_idle_time = 120;
      aio_init(&ainit);
      ldpp_dout(dpp, 5) << "SSDDriver: libaio backend initialized" << dendl;
#else
      ldpp_dout(dpp, 0) << "SSDDriver: ERROR: libaio backend is not available on this platform" << dendl;
      return -ENOSYS;
#endif
    }

    ldpp_dout(dpp, 5) << "SSDDriver: using " << (use_io_uring ? "io_uring" : "libaio") << " I/O backend" << dendl;

    //currently partition_info.size is unused
	// 获取文件系统可用容量，配置的分区总量不参与此次计算。
	try {
	  efs::space_info space = efs::space(partition_info.location);
	  this->free_space = space.available;
	// 查询失败仍返回成功，本次没有得到可用空间快照。
	} catch (const efs::filesystem_error& e) {
	  ldpp_dout(dpp, 0) << "initialize::: ERROR initializing the cache storage space info: " << e.what() << dendl;
	  //return -EINVAL; Should return error from here?
	}

    return 0;
}

// 从持久目录逐个恢复缓存项，由策略层提供对象和块回调。
int SSDDriver::restore_blocks_objects(const DoutPrefixProvider* dpp, ObjectDataCallback obj_func, BlockDataCallback block_func)
{
    // 开启启动淘汰时不再扫描，即使先前清理只完成了一部分。
    if (dpp->get_cct()->_conf->rgw_d4n_l1_evict_cache_on_start) {
        return 0; //don't do anything as the cache directory must have been evicted during start-up
    }
    std::string cache_location = partition_info.location;
    // 去尾斜线只影响局部副本，下面枚举仍使用分区路径。
    if (cache_location.back() == '/') {
        ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): cache_location: " << cache_location << dendl;
        cache_location.pop_back();
    }
    // 根目录下只将目录项作为桶编号来源。
    for (auto const& dir_entry : efs::directory_iterator{partition_info.location}) {
        std::string bucket_id, object_name;
        if (dir_entry.is_directory()) {
            ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): Is directory, path: " << dir_entry.path() << dendl;
            ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): File Name: " << dir_entry.path().filename() << dendl;
            bucket_id = dir_entry.path().filename();
            // 每个桶内再枚举对象目录，非目录项不参与恢复。
            for (auto const& sub_dir_entry : efs::directory_iterator{dir_entry.path()}) {
                if (sub_dir_entry.is_directory()) {
                    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): Is directory, path: " << sub_dir_entry.path() << dendl;
                    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): File Name: " << sub_dir_entry.path().filename() << dendl;
                    // 对象名直接取路径末段，供重建缓存键与对象标识。
                    object_name = sub_dir_entry.path().filename();
                    // 同一对象下逐个检查版本头和范围文件。
                    for (auto const& file_entry : efs::directory_iterator{sub_dir_entry.path()}) {
                        try {
                            // 只有普通文件才尝试提取扩展属性。
                            if (file_entry.is_regular_file()) {
                                ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): filename: " << file_entry.path().filename() << dendl;
                                std::string file_name = file_entry.path().filename();
                                // 每个文件单独记录是否进入了可识别的恢复分支。
                                bool parsed = false;
                                std::vector<std::string> parts;
                                std::string part;
                                std::stringstream ss(file_name);
                                // 按分隔符拆出版本及可能存在的偏移和长度。
                                while (std::getline(ss, part, CACHE_DELIM)) {
                                    parts.push_back(part);
                                }
                                ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): parts.size(): " << parts.size() << dendl;
  
				std::string dirtyStr;
				bool dirty;
				// 用扫描得到的完整路径读取脏标记，不再按缓存键解析。
				auto ret = get_attr(dpp, file_entry.path(), RGW_CACHE_ATTR_DIRTY, dirtyStr, null_yield);
				// 只有属性读取成功且文本恰为一时才判为脏块。
				if (ret == 0 && dirtyStr == "1") {
				    ldpp_dout(dpp, 10) << "SSDCache: " << __func__ << "(): Dirty xattr retrieved" << dendl;
                                    dirty = true;
                                // 单属性读取失败通常返回正错误号，负值检查不能覆盖该情况。
                                } else if (ret < 0) {
				    ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): Failed to get attr: " << RGW_CACHE_ATTR_DIRTY << ", ret=" << ret << dendl;
                                    dirty = false;
				} else {
                                    // 其他值按非脏块记录，头文件还要检查原始文本。
                                    dirty = false;
                                }

                                // 一段表示头，三段表示带字节范围的数据块。
                                if (parts.size() == 1 || parts.size() == 3) {
				    // 先解码文件名中的版本，回调需要使用这个版本值。
				    std::string version = url_decode(parts[0]);
				    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): version: " << version << dendl;

				    // 按桶、版本、对象顺序重新编码，组成策略层使用的逻辑键。
				    std::string key = url_encode(bucket_id, true) + CACHE_DELIM + url_encode(version, true) + CACHE_DELIM + url_encode(object_name, true);
				    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): key: " << key << dendl;

				    // 头块用零偏移和零长度，数据块随后从文件名恢复范围。
				    uint64_t len = 0, offset = 0;
				    if (parts.size() == 1) {
					// 干净头必须显式标为零，属性缺失不会进入此分支。
					if (dirtyStr == "0") {
					    //non-dirty or clean blocks - version in head block and offset, len in data blocks
					    std::string localWeightStr;
					    // 读取本地权重，读取失败不阻止块回调。
					    ret = get_attr(dpp, file_entry.path(), RGW_CACHE_ATTR_LOCAL_WEIGHT, localWeightStr, null_yield);
					    if (ret < 0) {
						ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): Failed to get attr: " << RGW_CACHE_ATTR_LOCAL_WEIGHT << dendl;
					    } else {
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): localWeightStr: " << localWeightStr << dendl;
					    }
					    // 干净头仅恢复块记录，不重建待回写对象。
					    block_func(dpp, key, offset, len, version, false, null_yield, localWeightStr);
					    parsed = true;
				        // 脏头额外包含恢复对象所需的元数据。
				        } else if (dirtyStr == "1") {
                                            //dirty blocks - version in head block and offset, len in data blocks
					    std::string localWeightStr;
					    std::string invalidStr;
					    rgw::sal::Attrs attrs;
					    // 批量取回头文件属性，后续按字段存在性覆盖默认值。
					    get_attrs(dpp, file_entry.path(), attrs, null_yield);
					    std::string etag, bucket_name;
					    // 对象大小以字节表示，缺少时间属性时初值为零。
					    uint64_t size = 0;
					    time_t creationTime = time_t(nullptr);
					    rgw_user user;
					    rgw_obj_key obj_key;
					    bool deleteMarker = false;
					    // 保留对象标签，供恢复回调识别对象内容。
					    if (attrs.find(RGW_ATTR_ETAG) != attrs.end()) {
						etag = attrs[RGW_ATTR_ETAG].to_str();
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): etag: " << etag << dendl;
					    }
					    // 从十进制属性还原对象总字节数。
					    if (attrs.find(RGW_CACHE_ATTR_OBJECT_SIZE) != attrs.end()) {
						size = std::stoull(attrs[RGW_CACHE_ATTR_OBJECT_SIZE].to_str());
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): size: " << size << dendl;
					    }
					    // 将浮点秒转换为回调所需的时间类型。
					    if (attrs.find(RGW_CACHE_ATTR_MTIME) != attrs.end()) {
						creationTime = ceph::real_clock::to_time_t(ceph::real_clock::from_double(std::stod(attrs[RGW_CACHE_ATTR_MTIME].to_str())));
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): creationTime: " << creationTime << dendl;
					    }
					    // 有访问策略时从中提取对象所有者。
					    if (attrs.find(RGW_ATTR_ACL) != attrs.end()) {
						bufferlist bl_acl = attrs[RGW_ATTR_ACL];
						RGWAccessControlPolicy policy;
						auto iter = bl_acl.cbegin();
						try {
						    // 按二进制策略格式解码，不能把属性当作用户名文本。
						    policy.decode(iter);
						} catch (buffer::error& err) {
						    ldpp_dout(dpp, 0) << "ERROR: could not decode policy, caught buffer::error" << dendl;
						    // 策略损坏时跳过整个文件，不发出后续恢复回调。
						    continue;
						}
						// 此处按用户类型取所有者，类型不符会进入外层异常处理。
						user = std::get<rgw_user>(policy.get_owner().id);
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): rgw_user: " << user.to_str() << dendl;
					    }
					    // 用目录名构造对象键，再按属性补版本实例和命名空间。
					    obj_key.name = object_name;
					    // 对象实例取自版本标识属性，与文件名中的缓存版本分开传递。
					    if (attrs.find(RGW_CACHE_ATTR_VERSION_ID) != attrs.end()) {
						std::string instance = attrs[RGW_CACHE_ATTR_VERSION_ID].to_str();
                            obj_key.instance = instance;
					    }
					    // 存在命名空间时一并恢复，避免丢失对象键的限定信息。
					    if (attrs.find(RGW_CACHE_ATTR_OBJECT_NS) != attrs.end()) {
						obj_key.ns = attrs[RGW_CACHE_ATTR_OBJECT_NS].to_str();
					    }
					    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): rgw_obj_key: " << obj_key.get_oid() << dendl;
					    // 桶名称由属性给出，目录中保存的是桶编号。
					    if (attrs.find(RGW_CACHE_ATTR_BUCKET_NAME) != attrs.end()) {
						bucket_name = attrs[RGW_CACHE_ATTR_BUCKET_NAME].to_str();
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): bucket_name: " << bucket_name << dendl;
					    }

					    // 取出策略层用于恢复块的本地权重文本。
					    if (attrs.find(RGW_CACHE_ATTR_LOCAL_WEIGHT) != attrs.end()) {
						localWeightStr = attrs[RGW_CACHE_ATTR_LOCAL_WEIGHT].to_str();
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): localWeightStr: " << localWeightStr << dendl;
					    }

					    // 删除标记仅在属性文本为一时生效。
					    if (attrs.find(RGW_CACHE_ATTR_DELETE_MARKER) != attrs.end()) {
                                                std::string deleteMarkerStr = attrs[RGW_CACHE_ATTR_DELETE_MARKER].to_str();
						deleteMarker = (deleteMarkerStr == "1") ? true : false;
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): deleteMarker: " << deleteMarker << dendl;
					    }

					    // 失效标志原样交给对象回调解释。
					    if (attrs.find(RGW_CACHE_ATTR_INVALID) != attrs.end()) {
						invalidStr = attrs[RGW_CACHE_ATTR_INVALID].to_str();
						ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): invalidStr: " << invalidStr << dendl;
					    }

					    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): calling func for: " << key << dendl;
					    // 先恢复待回写对象，再登记其头块，两次调用之间没有回滚。
					    obj_func(dpp, key, version, deleteMarker, size, creationTime, user, etag, bucket_name, bucket_id, obj_key, null_yield, invalidStr);
					    // 头块复用刚恢复的版本和脏状态。
					    block_func(dpp, key, offset, len, version, dirty, null_yield, localWeightStr);
					    parsed = true;
                                        } // end-if dirtyStr == "1"
				    // 三段文件名只恢复数据块，不重复创建对象记录。
				    } else if (parts.size() == 3) { //end-if parts.size() == 1
					// 从第二段读取块在对象内的字节偏移。
					offset = std::stoull(parts[1]);
					ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): offset: " << offset << dendl;

					// 从第三段读取范围长度，转换异常由单文件出口捕获。
					len = std::stoull(parts[2]);
					ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): len: " << len << dendl;

					// 将范围重新拼回键尾，以区分同版本下的不同块。
					key = key + CACHE_DELIM + std::to_string(offset) + CACHE_DELIM + std::to_string(len);
					ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): key: " << key << dendl;

					std::string localWeightStr;
					// 每个数据块独立取权重，不继承头块值。
					auto ret = get_attr(dpp, file_entry.path(), RGW_CACHE_ATTR_LOCAL_WEIGHT, localWeightStr, null_yield);
					if (ret < 0) {
					    ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): Failed to get attr: " << RGW_CACHE_ATTR_LOCAL_WEIGHT << dendl;
					} else {
					    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): localWeightStr: " << localWeightStr << dendl;
					}
					// 以实际范围及脏标记通知块恢复逻辑。
					block_func(dpp, key, offset, len, version, dirty, null_yield, localWeightStr);
					parsed = true;
				    } 
				    // 未识别的头标志不会产生恢复记录。
				    if (!parsed) {
					ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): Unable to parse file_name: " << file_name << dendl;
					continue;
				    }
			        }
                            }
                        }//end - try
                        // 当前文件解析或回调抛出异常时继续扫描，已产生的副作用保留。
                        catch(...) {
                            ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): Exception while parsing entry: " << file_entry.path() << dendl;
                            continue;
                        }
                    }
                }
            }
        }
    }

    // 扫描结束返回零，不汇总被跳过文件的错误。
    return 0;
}

// 实时向分区所在文件系统查询容量，不使用先前缓存的快照。
uint64_t SSDDriver::get_free_space(const DoutPrefixProvider* dpp, optional_yield y)
{
    efs::space_info space = efs::space(partition_info.location);
    // 先比较再减预留字节，避免无符号减法下溢。
    return (space.available < partition_info.reserve_size) ? 0 : (space.available - partition_info.reserve_size);
}

// 供异步写完成路径记录未扣除预留量的可用字节。
void SSDDriver::set_free_space(const DoutPrefixProvider* dpp, uint64_t free_space)
{
    // 与追加后的刷新共用锁，仅串行化这些路径对快照的写入。
    std::lock_guard l(cache_lock);
    this->free_space = free_space;
}

// 在同步接口内等待所选异步后端结束写入。
int SSDDriver::put(const DoutPrefixProvider* dpp, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, optional_yield y)
{
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): key=" << key << dendl;
    boost::system::error_code ec;
    // 有协程上下文时挂起当前协程等待完成通知。
    if (y) {
        using namespace boost::asio;
        yield_context yield = y.get_yield_context();
        // 取当前执行器，让异步完成能恢复原协程。
        auto ex = yield.get_executor();
        // 通过错误槽接收完成状态，避免由令牌抛出系统异常。
        this->put_async(dpp, ex, key, bl, len, attrs, yield[ec]);
    } else {
      // 无协程时使用系统执行器并阻塞调用线程。
      auto ex = boost::asio::system_executor{};
      this->put_async(dpp, ex, key, bl, len, attrs, ceph::async::use_blocked[ec]);
    }
    // 错误值直接返回，不像限流回调那样再取反。
    if (ec) {
        return ec.value();
    }
    return 0;
}

// 同步读取要求范围完整，随后把文件属性合入调用方的映射。
int SSDDriver::get(const DoutPrefixProvider* dpp, const std::string& key, off_t offset, uint64_t len, bufferlist& bl, rgw::sal::Attrs& attrs, optional_yield y)
{
    // 按请求字节数准备暂存区，短读不会追加部分内容。
    boost::container::small_vector<char, 1024> buffer(len);
    // 解析到正式文件路径，临时写文件不参与此次读取。
    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << __func__ << "(): location=" << location << dendl;
    FILE *cache_file = nullptr;
    int r = 0;
    size_t nbytes = 0;

    // 以可读写模式打开已有文件，缺失时不会创建。
    cache_file = fopen(location.c_str(), "r+");
    // 打开失败直接返回负系统错误号。
    if (cache_file == nullptr) {
        ldpp_dout(dpp, 0) << "ERROR: get::fopen file has return error, errno=" << errno << dendl;
        return -errno;
    }

    // 从文件起点按字节定位，此处没有单独检查定位结果。
    fseek(cache_file, offset, SEEK_SET);

    // 每个元素一字节，返回值可直接与请求长度比较。
    nbytes = fread(buffer.data(), 1, len, cache_file);
    // 短读包括提前遇到文件尾，关闭后统一返回输入输出错误。
    if (nbytes != len) {
        fclose(cache_file);
        ldpp_dout(dpp, 0) << "ERROR: get::io_read: fread has returned error: nbytes!=len, nbytes=" << nbytes << ", len=" << len << dendl;
        return -EIO;
    }

    r = fclose(cache_file);
    // 关闭失败也会阻止本轮数据写入输出。
    if (r != 0) {
        ldpp_dout(dpp, 0) << "ERROR: get::fclose file has return error, errno=" << errno << dendl;
        return -errno;
    }

    // 读足并关闭成功后才追加到已有缓冲末尾。
    bl.append(buffer.data(), len);

    // 属性另行按键读取，与先前文件读取不构成同一原子操作。
    r = get_attrs(dpp, key, attrs, y);
    // 属性失败时已追加的数据不会撤销。
    if (r < 0) {
        ldpp_dout(dpp, 0) << "ERROR: get::get_attrs: failed to get attrs, r = " << r << dendl;
        return r;
    }

    return 0;
}

// 直接向正式文件末尾追加，可能在失败前已写入部分数据。
int SSDDriver::append_data(const DoutPrefixProvider* dpp, const::std::string& key, const bufferlist& bl_data, optional_yield y)
{
    // 复制缓冲列表以取得连续数据指针。
    bufferlist src = bl_data;
    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);

    ldpp_dout(dpp, 20) << __func__ << "(): location=" << location << dendl;
    FILE *cache_file = nullptr;
    int r = 0;
    size_t nbytes = 0;

    // 追加模式允许文件不存在时创建。
    cache_file = fopen(location.c_str(), "a+");
    // 无法打开时尚未写入任何内容。
    if (cache_file == nullptr) {
        ldpp_dout(dpp, 0) << "ERROR: put::fopen file has return error, errno=" << errno << dendl;
        return -errno;
    }

    // 以源缓冲实际字节数为准写入。
    nbytes = fwrite(src.c_str(), 1, src.length(), cache_file);
    // 短写直接返回错误，此出口没有执行下方的关闭操作。
    if (nbytes != src.length()) {
        ldpp_dout(dpp, 0) << "ERROR: append_data: fwrite has returned error: nbytes!=len, nbytes=" << nbytes << ", len=" << bl_data.length() << dendl;
        return -EIO;
    }

    // 关闭时还可能因刷新缓冲失败而报错。
    r = fclose(cache_file);
    if (r != 0) {
        ldpp_dout(dpp, 0) << "ERROR: append_data::fclose file has return error, errno=" << errno << dendl;
        return -errno;
    }
    // 关闭成功后持锁查询并更新空间，锁不覆盖此前的文件追加。
    std::lock_guard l(cache_lock);
    efs::space_info space = efs::space(partition_info.location);
    // 保存的是未扣除预留量的可用字节。
    this->free_space = space.available;

    return 0;
}

// Template create functions for async operations
// 将读处理器与执行器一起交给完成对象，读缓冲放在其用户状态中。
template <typename Executor1, typename CompletionHandler>
auto SSDDriver::LibaioAsyncReadOp::create(const Executor1& ex1, CompletionHandler&& handler)
{
    auto p = Completion::create(ex1, std::move(handler));
    return p;
}

// 写完成对象在通知到达前保存临时文件状态与处理器。
template <typename Executor1, typename CompletionHandler>
auto SSDDriver::LibaioAsyncWriteRequest::create(const Executor1& ex1, CompletionHandler&& handler)
{
    auto p = Completion::create(ex1, std::move(handler));
    return p;
}

// 环读写分别以各自的完成签名创建对象，移入处理器后供回收线程接管。
#if defined(HAVE_LIBURING)
template <typename Executor1, typename CompletionHandler>
auto SSDDriver::IoUringAsyncReadOp::create(const Executor1& ex1, CompletionHandler&& handler)
{
    auto p = Completion::create(ex1, std::move(handler));
    return p;
}

template <typename Executor1, typename CompletionHandler>
auto SSDDriver::IoUringAsyncWriteRequest::create(const Executor1& ex1, CompletionHandler&& handler)
{
    auto p = Completion::create(ex1, std::move(handler));
    return p;
}
#endif

// libaio implementation (always available)

// 把传统异步读接入令牌机制，完成时交付状态和缓冲。
template <typename Executor, typename CompletionToken>
auto SSDDriver::get_async_libaio(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                off_t read_ofs, off_t read_len, CompletionToken&& token)
{
  using Op = LibaioAsyncReadOp;
  using Signature = typename Op::Signature;
  // 由令牌决定调用方如何接收回调结果。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, const DoutPrefixProvider *dpp,
              const Executor& ex, const std::string& key,
              off_t read_ofs, off_t read_len) {
    // 创建唯一持有的完成对象，提交成功前由本作用域负责。
    auto p = Op::create(ex, handler);
    auto& op = p->user_data;

    // 将逻辑缓存键转换成待读取的正式路径。
    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    // 准备读范围，并把完成对象地址作为系统通知参数。
    int ret = op.prepare_libaio_read_op(dpp, location, read_ofs, read_len, p.get());
    // 准备成功才允许系统访问控制块。
    if(0 == ret) {
        // 此调用只提交请求，实际状态由线程通知检查。
        ret = ::aio_read(op.aio_cb.get());
    }
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): ::aio_read(), ret=" << ret << dendl;
    // 准备失败或提交失败时没有后续通知，主动投递空结果。
    if(ret < 0) {
        // 直接取反返回值，提交若返回负一不会在这里另取系统错误号。
        auto ec = boost::system::error_code{-ret, boost::system::system_category()};
        ceph::async::post(std::move(p), ec, bufferlist{});
    } else {
        // 成功提交后由线程通知重新接管完成对象。
        // coverity[leaked_storage:SUPPRESS]
        (void)p.release();
    }
  }, token, dpp, ex, key, read_ofs, read_len);
}

// 为传统异步写建立临时文件、完成通知与提交失败出口。
template <typename Executor, typename CompletionToken>
void SSDDriver::put_async_libaio(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, CompletionToken&& token)
{
  using Op = LibaioAsyncWriteRequest;
  using Signature = typename Op::Signature;
  // 写令牌只接收错误状态，不返回写入字节数。
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, const DoutPrefixProvider *dpp,
              const Executor& ex, const std::string& key, const bufferlist& bl,
              uint64_t len, const rgw::sal::Attrs& attrs) {
    // 把请求状态绑定到本次完成对象，保持到异步通知。
    auto p = Op::create(ex, handler);
    auto& op = p->user_data;

    // 正式路径仅用于最后发布。
    op.file_path = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): op.file_path=" << op.file_path << dendl;

    // 同一对象目录下另取带序号的写入路径。
    op.temp_file_path = create_dirs_get_filepath_from_key(dpp, partition_info.location, key, true);
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): op.temp_file_path=" << op.temp_file_path << dendl;

    int r = 0;
    // 从输入副本取得连续数据，供准备阶段另行复制。
    bufferlist src = bl;
    // 先创建控制块并打开临时文件，稍后才检查准备结果。
    r = op.prepare_libaio_write_op(dpp, src, len, op.temp_file_path);
    // 使用线程通知执行写后属性设置和改名。
    op.cb->aio_sigevent.sigev_notify = SIGEV_THREAD;
    op.cb->aio_sigevent.sigev_notify_function = SSDDriver::LibaioAsyncWriteRequest::libaio_write_cb;
    op.cb->aio_sigevent.sigev_notify_attributes = nullptr;
    // 通知参数借用完成对象地址，成功提交后才释放本地所有权。
    op.cb->aio_sigevent.sigev_value.sival_ptr = (void*)p.get();
    // 写回调仍要访问提供者和驱动，两者需覆盖异步操作寿命。
    op.dpp = dpp;
    op.priv_data = this;
    // 输入属性是常量引用，请求保存独立副本。
    op.attrs = std::move(attrs);
    // 以非负值判断准备成功，准备函数通常返回打开所得描述符。
    bool prepare_succeeded = (r >= 0);
    if (prepare_succeeded) {
        // 提交后由系统异步使用控制块中的数据副本。
        r = ::aio_write(op.cb.get());
    } else {
        ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): ::prepare_libaio_write_op(), r=" << r << dendl;
    }

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): ::aio_write(), r=" << r << dendl;
    // 失败时仍由发起方负责通知，不能再等待写回调。
    if(r < 0) {
        // If prepare succeeded but aio_write failed, we need to free the data buffer
        // (libaio_aiocb_deleter will close the fd, but doesn't free the data)
        // 准备已成功但提交失败时单独释放控制块借用的数据。
        if (prepare_succeeded && op.data) {
            ::free(op.data);
            op.data = nullptr;
        }
        // 错误码来自返回值的相反数，未另取提交失败时的系统错误号。
        auto ec = boost::system::error_code{-r, boost::system::system_category()};
        // 分派完成处理器，由完成对象回收控制块。
        ceph::async::dispatch(std::move(p), ec);
    } else {
        // 提交被接受后把清理责任留给写通知。
        (void)p.release();
    }
  }, token, dpp, ex, key, bl, len, attrs);
}

// Dispatcher functions that select the appropriate backend based on use_io_uring flag

// 将读取令牌原样转发给初始化时选定的一个后端。
template <typename Executor, typename CompletionToken>
auto SSDDriver::get_async(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 off_t read_ofs, off_t read_len, CompletionToken&& token)
{
// 已启用环时直接返回其发起结果，不再尝试传统读。
#if defined(HAVE_LIBURING)
    if (use_io_uring) {
        return get_async_uring(dpp, ex, key, read_ofs, read_len, std::forward<CompletionToken>(token));
    }
#endif
    // 未启用环或未编入支持时走传统异步读。
    return get_async_libaio(dpp, ex, key, read_ofs, read_len, std::forward<CompletionToken>(token));
}

// 选择写后端，完成令牌只能交给其中一个实现。
template <typename Executor, typename CompletionToken>
void SSDDriver::put_async(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                 const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, CompletionToken&& token)
{
// 环写发起后立即退出，单次失败不会在另一后端重写。
#if defined(HAVE_LIBURING)
    if (use_io_uring) {
        put_async_uring(dpp, ex, key, bl, len, attrs, std::forward<CompletionToken>(token));
        return;
    }
#endif
    // 传统写也接收完整属性，供发布临时文件前设置。
    put_async_libaio(dpp, ex, key, bl, len, attrs, std::forward<CompletionToken>(token));
}

// get_async_uring 先解析正式路径并取得当前线程的环，线程建环失败就投递错误和空缓冲。
// 读提交项以包装对象关联读回调和完成指针，准备失败时删除包装并投递空结果。
// 读提交返回负值时关闭描述符、释放对齐缓冲和包装，再由发起方报告错误。
// put_async_uring 分别生成正式路径与临时路径，取环失败时直接分派写错误。
// 写准备前保留驱动、上下文和属性副本，准备失败则删除包装并分派错误。
// 写提交失败还要关闭临时文件和释放写入副本，此分支没有删除临时路径。
// 两条路径都只检查提交返回值是否为负，非负即放弃本地所有权，等待完成项接管。
#if defined(HAVE_LIBURING)
// io_uring implementation

template <typename Executor, typename CompletionToken>
auto SSDDriver::get_async_uring(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                off_t read_ofs, off_t read_len, CompletionToken&& token)
{
  using Op = IoUringAsyncReadOp;
  using Signature = typename Op::Signature;
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, const DoutPrefixProvider *dpp,
              const Executor& ex, const std::string& key,
              off_t read_ofs, off_t read_len) {
    auto p = Op::create(ex, handler);
    auto& op = p->user_data;

    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: URING: " << __func__ << "(): location=" << location << dendl;

    io_uring* ring = nullptr;
    int ring_ret = init_per_thread_uring(dpp, &ring);
    if (ring_ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: URING: get_async_uring: init_per_thread_uring failed: " << ring_ret << dendl;
        auto ec = boost::system::error_code{-ring_ret, boost::system::system_category()};
        ceph::async::post(std::move(p), ec, bufferlist{});
        return;
    }

    // Allocate the type-erased CQE handler; the reaper thread will own it
    auto* sqe_data = new IoUringSqeData{&Op::handle_cqe, p.get()};

    int ret = op.prepare_io_uring_read_op(dpp, location, read_ofs, read_len, sqe_data, ring);
    if (ret < 0) {
        delete sqe_data;
        ldpp_dout(dpp, 0) << "ERROR: URING: get_async_uring: prepare failed: " << cpp_strerror(-ret) << dendl;
        auto ec = boost::system::error_code{-ret, boost::system::system_category()};
        ceph::async::post(std::move(p), ec, bufferlist{});
        return;
    }

    // Non-blocking submit — the SQE is now in the ring
    int submitted = io_uring_submit(ring);
    if (submitted < 0) {
        // SQE was prepared but submit failed; clean up resources
        delete sqe_data;
        if (op.fd >= 0) { ::close(op.fd); op.fd = -1; }
        if (op.buffer) { ::free(op.buffer); op.buffer = nullptr; }
        ldpp_dout(dpp, 0) << "ERROR: URING: get_async_uring: io_uring_submit failed: " << cpp_strerror(-submitted) << dendl;
        auto ec = boost::system::error_code{-submitted, boost::system::system_category()};
        ceph::async::post(std::move(p), ec, bufferlist{});
        return;
    }

    // Release ownership — the reaper thread will reconstruct the
    // unique_ptr<Completion> from sqe_data->arg when the CQE arrives.
    // The coroutine suspends here (async_initiate returns).
    (void)p.release();
  }, token, dpp, ex, key, read_ofs, read_len);
}

template <typename Executor, typename CompletionToken>
void SSDDriver::put_async_uring(const DoutPrefixProvider *dpp, const Executor& ex, const std::string& key,
                const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, CompletionToken&& token)
{
  using Op = IoUringAsyncWriteRequest;
  using Signature = typename Op::Signature;
  return boost::asio::async_initiate<CompletionToken, Signature>(
      [this] (auto handler, const DoutPrefixProvider *dpp,
              const Executor& ex, const std::string& key, const bufferlist& bl,
              uint64_t len, const rgw::sal::Attrs& attrs) {
    auto p = Op::create(ex, handler);
    auto& op = p->user_data;

    op.file_path = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: URING: " << __func__ << "(): op.file_path=" << op.file_path << dendl;

    op.temp_file_path = create_dirs_get_filepath_from_key(dpp, partition_info.location, key, true);
    ldpp_dout(dpp, 20) << "SSDCache: URING: " << __func__ << "(): op.temp_file_path=" << op.temp_file_path << dendl;

    io_uring* ring = nullptr;
    int ring_ret = init_per_thread_uring(dpp, &ring);
    if (ring_ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: URING: put_async_uring: init_per_thread_uring failed: " << ring_ret << dendl;
        auto ec = boost::system::error_code{-ring_ret, boost::system::system_category()};
        ceph::async::dispatch(std::move(p), ec);
        return;
    }

    // Set up op fields needed by the write completion handler
    op.dpp = dpp;
    op.priv_data = this;
    op.attrs = std::move(attrs);

    // Allocate the type-erased CQE handler; the reaper thread will own it
    auto* sqe_data = new IoUringSqeData{&Op::handle_cqe, p.get()};

    bufferlist src = bl;
    int r = op.prepare_io_uring_write_op(dpp, src, len, op.temp_file_path, sqe_data, ring);
    if (r < 0) {
        delete sqe_data;
        ldpp_dout(dpp, 0) << "ERROR: URING: put_async_uring: prepare failed: " << cpp_strerror(-r) << dendl;
        auto ec = boost::system::error_code{-r, boost::system::system_category()};
        ceph::async::dispatch(std::move(p), ec);
        return;
    }

    // Non-blocking submit
    int submitted = io_uring_submit(ring);
    if (submitted < 0) {
        delete sqe_data;
        if (op.fd >= 0) { ::close(op.fd); op.fd = -1; }
        if (op.data) { ::free(op.data); op.data = nullptr; }
        ldpp_dout(dpp, 0) << "ERROR: URING: put_async_uring: io_uring_submit failed: " << cpp_strerror(-submitted) << dendl;
        auto ec = boost::system::error_code{-submitted, boost::system::system_category()};
        ceph::async::dispatch(std::move(p), ec);
        return;
    }

    // Release ownership — the reaper thread will reconstruct the
    // unique_ptr<Completion> from sqe_data->arg when the CQE arrives.
    // The coroutine suspends here (async_initiate returns).
    (void)p.release();
  }, token, dpp, ex, key, bl, len, attrs);
}
#endif // HAVE_LIBURING

// 为限流器构造可延后发起的读操作。
rgw::Aio::OpFunc SSDDriver::ssd_cache_read_op(const DoutPrefixProvider *dpp, optional_yield y, rgw::cache::CacheDriver* cache_driver,
                                off_t read_ofs, off_t read_len, const std::string& key) {
  // 按值保存键和字节范围，结果槽由限流器调用时提供。
  return [this, dpp, y, read_ofs, read_len, key] (Aio* aio, AioResult& r) mutable {
    // 此入口必须携带协程上下文，没有同步回退。
    ceph_assert(y);
    ldpp_dout(dpp, 20) << "SSDCache: cache_read_op(): Read From Cache, oid=" << r.obj.oid << dendl;

    using namespace boost::asio;
    // 使用原协程的执行器承接后台读完成通知。
    yield_context yield = y.get_yield_context();
    auto ex = yield.get_executor();

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): key=" << key << dendl;
    // 绑定限流器和结果槽，读完成时通过回调归还额度。
    this->get_async(dpp, ex, key, read_ofs, read_len, bind_executor(ex, SSDDriver::libaio_read_handler{aio, r}));
  };
}

// 把写入数据与属性封装为限流器可调用的操作。
rgw::Aio::OpFunc SSDDriver::ssd_cache_write_op(const DoutPrefixProvider *dpp, optional_yield y, rgw::cache::CacheDriver* cache_driver,
                                const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, const std::string& key) {
  // 捕获缓冲列表及属性副本，避免依赖发起方局部容器。
  return [this, dpp, y, bl, len, attrs, key] (Aio* aio, AioResult& r) mutable {
    // 受限流的写操作要求有效的协程上下文。
    ceph_assert(y);
    ldpp_dout(dpp, 20) << "SSDCache: cache_write_op(): Write to Cache, oid=" << r.obj.oid << dendl;

    using namespace boost::asio;
    // 从协程取得回调应使用的执行器。
    yield_context yield = y.get_yield_context();
    auto ex = yield.get_executor();

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): key=" << key << dendl;
    // 完成处理器把状态写回本次分配的结果槽。
    this->put_async(dpp, ex, key, bl, len, attrs, bind_executor(ex, SSDDriver::libaio_write_handler{aio, r}));
  };
}

// 向限流器申请缓存读，返回列表可能包含更早提交的请求。
rgw::AioResultList SSDDriver::get_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, off_t ofs, uint64_t len, uint64_t cost, uint64_t id)
{
    rgw_raw_obj r_obj;
    // 以缓存键作为结果关联的原始对象名。
    r_obj.oid = key;
    // 费用用于限流，编号供上层把乱序结果对应回读取范围。
    return aio->get(r_obj, ssd_cache_read_op(dpp, y, this, ofs, len, key), cost, id);
}

// 通过同一限流接口提交写请求，调用返回不代表文件已发布。
rgw::AioResultList SSDDriver::put_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, uint64_t cost, uint64_t id)
{
    rgw_raw_obj r_obj;
    // 写结果沿用目标缓存键标识对象。
    r_obj.oid = key;
    // 把写操作和计费值、请求编号一起交给限流器。
    return aio->get(r_obj, ssd_cache_write_op(dpp, y, this, bl, len, attrs, key), cost, id);
}

// 删除一个缓存文件后按对象、桶的顺序尝试回收目录。
int SSDDriver::delete_data(const DoutPrefixProvider* dpp, const::std::string& key, optional_yield y)
{
    std::string dir_path, file_name;
    // 仅解析已有路径，删除时无需补建缺失目录。
    parse_key(dpp, partition_info.location, key, dir_path, file_name);
    std::string location = get_file_path(dpp, dir_path, file_name);
    ldpp_dout(dpp, 20) << "INFO: delete_data::file to remove: " << location << dendl;
    std::error_code ec;

    //Remove file
    // 移除未发生时直接返回错误值的相反数，文件本就缺失时可能为零。
    if (!efs::remove(location, ec)) {
        ldpp_dout(dpp, 0) << "ERROR: delete_data::remove has failed to remove the file: " << location << dendl;
        return -ec.value();
    }

    //Remove directory if empty, removes object directory
    // 仍有其他版本或块时保留对象目录。
    if (efs::is_empty(dir_path, ec)) {
        ldpp_dout(dpp, 20) << "INFO: delete_data::object directory to remove: " << dir_path << " :" << ec.value() << dendl;
        // 判空和删除之间可能出现新文件，目录删除失败只记录。
        if (!efs::remove(dir_path, ec)) {
            //another version could have been written between the check and removal, hence not returning error from here
            ldpp_dout(dpp, 0) << "ERROR: delete_data::remove has failed to remove the directory: " << dir_path  << " :" << ec.value() << dendl;
        }
    }
    // 去掉对象路径末段以定位桶目录。
    auto pos = dir_path.find_last_of('/');
    // 找不到分隔符时不继续向上清理。
    if (pos != std::string::npos) {
        dir_path.erase(pos, (dir_path.length() - pos));

        //Remove bucket directory
        // 仅空桶目录可移除，清理失败不改变文件删除结果。
        if (efs::is_empty(dir_path, ec)) {
            ldpp_dout(dpp, 20) << "INFO: delete_data::bucket directory to remove: " << dir_path << " :" << ec.value() << dendl;
            if (!efs::remove(dir_path, ec)) {
                //another object could have been written between the check and removal, hence not returning error from here
                ldpp_dout(dpp, 0) << "ERROR: delete_data::remove has failed to remove the directory: " << dir_path << " :" << ec.value() << dendl;
            }
        }
    }

    // 删除文件后重新读取可用容量，此处直接写快照。
    efs::space_info space = efs::space(partition_info.location);
    this->free_space = space.available;

    return 0;
}

// 按两个逻辑键解析路径后在文件系统中改名。
int SSDDriver::rename(const DoutPrefixProvider* dpp, const::std::string& oldKey, const::std::string& newKey, optional_yield y)
{ 
    // 新旧路径转换都会尝试创建各自的父目录。
    std::string old_file_path = create_dirs_get_filepath_from_key(dpp, partition_info.location, oldKey);
    std::string new_file_path = create_dirs_get_filepath_from_key(dpp, partition_info.location, newKey);
    // 直接移动文件，扩展属性随文件保留。
    int ret = std::rename(old_file_path.c_str(), new_file_path.c_str());
    // 失败返回改名调用的原值，不转换为负系统错误号。
    if (ret < 0) {
        ldpp_dout(dpp, 0) << "SSDDriver: ERROR: failed to rename the file: " << old_file_path << dendl;
        return ret;
    }

    return 0;
}


// 准备传统写控制块及其独立数据副本，实际提交由上层完成。
int SSDDriver::LibaioAsyncWriteRequest::prepare_libaio_write_op(const DoutPrefixProvider *dpp, bufferlist& bl, unsigned int len, std::string file_path)
{
    int r = 0;
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): Write To Cache, location=" << file_path << dendl;
    // 先分配并清零控制块，后续失败时仍由请求持有。
    cb.reset(new struct aiocb);
    memset(cb.get(), 0, sizeof(struct aiocb));
    // 新文件允许属主读写、同组及其他用户读取，实际权限受掩码影响。
    mode_t mode = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;
    // 按配置附加打开标志，创建或截断的是临时文件。
    r = fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | dpp->get_cct()->_conf->rgw_d4n_l1_write_open_flags, mode));
    if (fd < 0) {
        //directories might have been deleted by a parallel delete of the last version of an object
        // 目录可能在路径准备后被回收，路径不存在时尝试重建一次。
        if (errno == ENOENT) {
            //retry after creating directories
            std::string dir_path = file_path;
            auto pos = dir_path.find_last_of('/');
            // 截去文件名，留下待恢复的对象目录。
            if (pos != std::string::npos) {
                dir_path.erase(pos, (dir_path.length() - pos));
            }
            ldpp_dout(dpp, 20) << "INFO: LibaioAsyncWriteRequest::prepare_libaio_write_op: dir_path for creating directories=" << dir_path << dendl;
            // 补建后使用原打开模式再试一次。
            create_directories(dpp, dir_path);
            r = fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), O_WRONLY | O_CREAT | O_TRUNC | dpp->get_cct()->_conf->rgw_d4n_l1_write_open_flags, mode));
            // 再次失败时返回打开调用的负值。
            if (fd < 0) {
                ldpp_dout(dpp, 0) << "ERROR: LibaioAsyncWriteRequest::prepare_libaio_write_op: open file failed, errno=" << errno << ", location='" << file_path.c_str() << "'" << dendl;
                return r;
            }
        } else {
            ldpp_dout(dpp, 0) << "ERROR: LibaioAsyncWriteRequest::prepare_libaio_write_op: open file failed, errno=" << errno << ", location='" << file_path.c_str() << "'" << dendl;
            // 其他打开错误不走重建路径。
            return r;
        }
    }
    // 非默认访问提示作用于整个文件，返回值不影响提交。
    if (dpp->get_cct()->_conf->rgw_d4n_l1_fadvise != POSIX_FADV_NORMAL)
        posix_fadvise(fd, 0, 0, dpp->get_cct()->_conf->rgw_d4n_l1_fadvise);
    // 从此控制块删除器也会使用这个描述符。
    cb->aio_fildes = fd;

    // 为异步写保留独立的连续字节区。
    data = malloc(len);
    // 分配失败只关闭描述符，返回值仍是先前打开结果，未改成负错误码。
    if (!data) {
        ldpp_dout(dpp, 0) << "ERROR: LibaioAsyncWriteRequest::prepare_libaio_write_op: memory allocation failed" << dendl;
        ::close(fd);
        return r;
    }
    // 控制块引用副本，释放数据由提交失败路径或回调负责。
    cb->aio_buf = data;
    // 按指定长度复制，调用方需确保源数据足够。
    memcpy((void*)data, bl.c_str(), len);
    cb->aio_nbytes = len;
    return r;
}


// 系统线程通知接管写请求，并决定是否发布临时文件。
void SSDDriver::LibaioAsyncWriteRequest::libaio_write_cb(sigval sigval) {
    // 将通知中的裸指针恢复为唯一所有权。
    auto p = std::unique_ptr<Completion>{static_cast<Completion*>(sigval.sival_ptr)};
    // 把控制块移到局部状态，使它在完成分派期间仍然存活。
    auto op = std::move(p->user_data);
    ldpp_dout(op.dpp, 20) << "INFO: LibaioAsyncWriteRequest::libaio_write_cb: key: " << op.file_path << dendl;
    // 这里只查询异步错误状态，没有取回实际写入字节数来判定短写。
    int ret = -aio_error(op.cb.get());
    boost::system::error_code ec;
    // 异步失败时跳过属性和改名阶段。
    if (ret < 0) {
        ec.assign(-ret, boost::system::system_category());
        // Free the data buffer before returning
        // 释放独立数据副本，控制块由局部状态销毁时回收。
        if (op.data) {
            ::free(op.data);
            op.data = nullptr;
        }
        // 把错误交回原处理器后立即退出。
        ceph::async::dispatch(std::move(p), ec);
        return;
    }
    int attr_ret = 0;
    // 非空属性要在正式路径可见前写到临时文件上。
    if (op.attrs.size() > 0) {
        //TODO - fix yield_context
        // 回调线程没有请求协程，直接同步设置属性。
        optional_yield y{null_yield};
        attr_ret = op.priv_data->set_attrs(op.dpp, op.temp_file_path, op.attrs, y);
        // 写属性失败时不再尝试发布。
        if (attr_ret < 0) {
            ldpp_dout(op.dpp, 0) << "ERROR: LibaioAsyncWriteRequest::libaio_write_cb::set_attrs: failed to set attrs, ret = " << attr_ret << dendl;
            // 此处使用先前的异步状态而非属性返回值，可能以零通知调用方。
            ec.assign(-ret, boost::system::system_category());
            // Free the data buffer before returning
            // 退出前回收仍由请求持有的数据副本。
            if (op.data) {
                ::free(op.data);
                op.data = nullptr;
            }
            // 分派后直接返回，临时文件名仍可能保留。
            ceph::async::dispatch(std::move(p), ec);
            return;
        }
    }

    // 从驱动取分区路径，查询写入后的文件系统可用字节。
    Partition partition_info = op.priv_data->get_current_partition_info(op.dpp);
    efs::space_info space = efs::space(partition_info.location);
    // 通过带锁接口更新快照，改名还未发生。
    op.priv_data->set_free_space(op.dpp, space.available);

    ldpp_dout(op.dpp, 20) << "INFO: LibaioAsyncWriteRequest::libaio_write_cb: new_path: " << op.file_path << dendl;
    ldpp_dout(op.dpp, 20) << "INFO: LibaioAsyncWriteRequest::libaio_write_cb: old_path: " << op.temp_file_path << dendl;

    // 改名成功才使新文件出现在正式键下。
    ret = std::rename(op.temp_file_path.c_str(), op.file_path.c_str());
    // 发布失败时保留系统错误号供完成通知使用。
    if (ret < 0) {
        ret = errno;
        ldpp_dout(op.dpp, 0) << "ERROR: put::rename: failed to rename file: " << ret << dendl;
        // 这里将负的系统错误号放入错误对象，外层适配器还会取反。
        ec.assign(-ret, boost::system::system_category());
    }
    // Free the data buffer before returning
    // 改名成功或失败均不再需要输入副本。
    if (op.data) {
        ::free(op.data);
        op.data = nullptr;
    }
    // 分派最终状态，控制块在局部请求销毁时释放。
    ceph::async::dispatch(std::move(p), ec);
}

// 将读范围、目标内存和线程通知装入传统异步控制块。
int SSDDriver::LibaioAsyncReadOp::prepare_libaio_read_op(const DoutPrefixProvider *dpp, const std::string& file_path, off_t read_ofs, off_t read_len, void* arg)
{
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): file_path=" << file_path << dendl;
    // 用独占指针保存清零后的控制块。
    aio_cb.reset(new struct aiocb);
    memset(aio_cb.get(), 0, sizeof(struct aiocb));
    // 只读打开并设置执行时关闭标志，被信号中断则重试。
    aio_cb->aio_fildes = TEMP_FAILURE_RETRY(::open(file_path.c_str(), O_RDONLY|O_CLOEXEC|O_BINARY));
    // 打开失败时保存系统错误号并按负值返回。
    if(aio_cb->aio_fildes < 0) {
        int err = errno;
        ldpp_dout(dpp, 1) << "ERROR: SSDCache: " << __func__ << "(): can't open " << file_path << " : " << " error: " << err << dendl;
        return -err;
    }
    // 仅在配置非默认时为整个文件设置访问提示。
    if (dpp->get_cct()->_conf->rgw_d4n_l1_fadvise != POSIX_FADV_NORMAL) {
        posix_fadvise(aio_cb->aio_fildes, 0, 0, g_conf()->rgw_d4n_l1_fadvise);
    }

    // 分配请求长度的内存，控制块直接指向这片区域。
    bufferptr bp(read_len);
    aio_cb->aio_buf = bp.c_str();
    // 移入结果列表以维持内存寿命，避免完成后再次拷贝。
    result.append(std::move(bp));

    // 指定读取的字节数和文件内起点。
    aio_cb->aio_nbytes = read_len;
    aio_cb->aio_offset = read_ofs;
    // 系统完成后通过独立线程调用读分派函数。
    aio_cb->aio_sigevent.sigev_notify = SIGEV_THREAD;
    aio_cb->aio_sigevent.sigev_notify_function = libaio_cb_aio_dispatch;
    aio_cb->aio_sigevent.sigev_notify_attributes = nullptr;
    // 传回发起方保存的完成对象地址。
    aio_cb->aio_sigevent.sigev_value.sival_ptr = arg;

    return 0;
}

// 把系统读通知转换为带缓冲的异步完成。
void SSDDriver::LibaioAsyncReadOp::libaio_cb_aio_dispatch(sigval sigval)
{
    // 从通知参数恢复唯一所有权，移出读状态以保留控制块。
    auto p = std::unique_ptr<Completion>{static_cast<Completion*>(sigval.sival_ptr)};
    auto op = std::move(p->user_data);
    // 只查错误状态，未按实际读取字节数缩短预分配缓冲。
    const int ret = -aio_error(op.aio_cb.get());
    boost::system::error_code ec;
    // 将负状态转回系统错误对象使用的值。
    if (ret < 0) {
        ec.assign(-ret, boost::system::system_category());
    }

    // 连同错误状态一起移交结果，消费者须先检查状态。
    ceph::async::dispatch(std::move(p), ec, std::move(op.result));
}

// 对已有缓存文件逐项更新扩展属性，缺失的属性允许补建。
int SSDDriver::update_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y)
{
    // 先把逻辑键定位到正式文件。
    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    // 每轮独立提交一个二进制属性，不提供批量回滚。
    for (auto& it : attrs) {
        std::string attr_name = it.first;
        std::string attr_val = it.second.to_str();
        // 先要求属性已存在，按实际字节长度写入。
        auto ret = setxattr(location.c_str(), attr_name.c_str(), attr_val.c_str(), attr_val.size(), XATTR_REPLACE);
        // 仅属性缺失时尝试创建，两次调用之间若已有其他写入者则创建可能失败。
        if (ret < 0 && errno == ENODATA) {
            ret = setxattr(location.c_str(), attr_name.c_str(), attr_val.c_str(), attr_val.size(), XATTR_CREATE);
        }
        // 首次失败立即返回原值，先前更新继续生效。
        if (ret < 0) {
            ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): could not modify attr value for attr name: " << attr_name << " key: " << key << " ERROR: " << cpp_strerror(errno) <<dendl;
            return ret;
        }
    }

    // 全部完成才刷新此处的空间快照。
    efs::space_info space = efs::space(partition_info.location);
    this->free_space = space.available;
    return 0;
}

// 逐项删除指定名称，忽略输入映射中的属性值。
int SSDDriver::delete_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& del_attrs, optional_yield y)
{
    // 路径准备可能创建目录，单项删除仍会重新解析键。
    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    // 每个名称分别交给单属性删除接口。
    for (auto& it : del_attrs) {
        auto ret = delete_attr(dpp, key, it.first);
        // 失败时中止剩余删除，已移除项不会恢复。
        if (ret < 0) {
            ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): could not remove attr value for attr name: " << it.first << " key: " << key << cpp_strerror(errno) << dendl;
            return ret;
        }
    }

    // 批次完成后再取一次可用字节数。
    efs::space_info space = efs::space(partition_info.location);
    this->free_space = space.available;

    return 0;
}

// 枚举文件上的网关属性并合入调用者已有映射。
int SSDDriver::get_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& attrs, optional_yield y)
{
    std::string location;
    // a hack to avoid calling create_dirs_get_filepath_from_key in case the path is already formed
    // 恢复扫描传入分区路径时直接使用，普通缓存键则另行解析。
    if(key.find(partition_info.location, 0) == 0) {
        location = key;
    } else {
        location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    }

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    // 名称列表最多接收六十四千字节，超出时没有扩容重试。
    char namebuf[64 * 1024];
    int ret;
    // 返回值为包含各个终止符的总字节数。
    ssize_t buflen = listxattr(location.c_str(), namebuf, sizeof(namebuf));
    // 枚举失败按负系统错误号返回，此时尚未插入属性。
    if (buflen < 0) {
        ret = errno;
        ldpp_dout(dpp, 0) << "ERROR: could not get attributes for key: " << key << ": " << ret << dendl;
        return -ret;
    }
    char *keyptr = namebuf;
    // 按剩余字节数遍历紧邻的零结尾名称。
    while (buflen > 0) {
        ssize_t keylen;

        // 每轮将末尾零字节也计入已消费长度。
        keylen = strlen(keyptr) + 1;
        std::string attr_name(keyptr);
        // 只要求名称包含该片段，不限定出现位置为开头。
        std::string::size_type prefixloc = attr_name.find(RGW_ATTR_PREFIX);
        // 先推进指针与剩余长度，跳过无关名称时也能继续前进。
        buflen -= keylen;
        keyptr += keylen;
        if (prefixloc == std::string::npos) {
            continue;
        }
        std::string attr_value;
        // 未检查单项读取状态，失败清空的值也可能进入结果。
        get_attr(dpp, location, attr_name, attr_value, y);
        bufferlist bl_value;
        // 保留二进制值中的内嵌零字节。
        bl_value.append(attr_value);
        // 插入不会覆盖调用者已有的同名属性。
        attrs.emplace(std::move(attr_name), std::move(bl_value));
    }
    return 0;
}

// 批量设置非空属性，异步发布前可直接操作临时文件。
int SSDDriver::set_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y)
{
    std::string location;
    // a hack to avoid calling create_dirs_get_filepath_from_key in case the path is already formed
    // 分区路径前缀用于区分现成路径与待展开的缓存键。
    if(key.find(partition_info.location, 0) == 0) {
        location = key;
    } else {
        location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    }

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    // 每一项仍将原始键交给单属性接口处理。
    for (auto& [attr_name, attr_val_bl] : attrs) {
        ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): attr_name = " << attr_name << " attr_val_bl length: " << attr_val_bl.length() << dendl;
        // 空值被跳过，不能借此清空或删除已有属性。
        if (attr_val_bl.length() != 0) {
            // 按二进制内容转换成字符串后写入文件。
            auto ret = set_attr(dpp, key, attr_name, attr_val_bl.to_str(), y);
            // 中途失败直接返回，之前设置的属性仍在。
            if (ret < 0) {
                ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): could not set attr value for attr name: " << attr_name << " key: " << key << cpp_strerror(errno) << dendl;
                return ret;
            }
        }
    }

    // 完成批量设置后再刷新空间快照。
    efs::space_info space = efs::space(partition_info.location);
    this->free_space = space.available;

    return 0;
}

// 读取一个扩展属性，成功时输出精确字节串，失败时返回正错误号。
int SSDDriver::get_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, std::string& attr_val, optional_yield y)
{
    std::string location;
    // a hack to avoid calling create_dirs_get_filepath_from_key in case the path is already formed
    // 扫描恢复和批量枚举可直接传完整文件路径。
    if(key.find(partition_info.location, 0) == 0) {
        location = key;
    } else {
        location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    }

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): get_attr: key: " << attr_name << dendl;

    // 先用二百五十六字节尝试读取，常见小值无需预查大小。
    size_t buffer_size = 256;
    while (true) {
        // 每轮将输出字符串扩到本次可写容量。
        attr_val.resize(buffer_size);
        // 按容量读取二进制属性，不依赖末尾零字符。
        ssize_t attr_size = getxattr(location.c_str(), attr_name.c_str(), attr_val.data(), attr_val.size());
        if (attr_size < 0) {
            // 只有缓冲不足时才探测当前所需长度。
            if (errno == ERANGE) {
                // Buffer too small, get actual size needed
                // 传空地址和零长度，只查询属性大小。
                attr_size = getxattr(location.c_str(), attr_name.c_str(), nullptr, 0);
                // 查询期间属性也可能消失，失败时清空输出。
                if (attr_size < 0) {
                    ldpp_dout(dpp, 0) << "ERROR: could not get attribute " << attr_name << ": " << cpp_strerror(errno) << dendl;
                    attr_val = "";
                    return errno;
                }
                // 属性已经变为空值时无需再读。
                if (attr_size == 0) {
                    ldpp_dout(dpp, 0) << "ERROR: no attribute value found for attr_name: " << attr_name << dendl;
                    attr_val = "";
                    return 0;
                }
                // Resize and try again
                // 按最新大小重试，期间继续增长仍会回到扩容分支。
                buffer_size = static_cast<size_t>(attr_size);
                continue;
            }
            ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): could not get attribute " << attr_name << ": " << cpp_strerror(errno) << dendl;
            // 其他读取错误也将输出清空，调用方需从返回值区分空属性。
            attr_val = "";
            return errno;
        } //end-if result < 0
        // 成功读取零字节时清除预先扩出的空间。
        if (attr_size == 0) {
            ldpp_dout(dpp, 0) << "ERROR: no attribute value found for attr_name: " << attr_name << dendl;
            attr_val = "";
            return 0;
        } //end-if result == 0
        // Success - resize buffer to actual data size and return
        ldpp_dout(dpp, 20) << "INFO: attr_size is: " << attr_size << dendl;
        // 缩到实际长度，避免把备用空间作为属性内容。
        attr_val.resize(static_cast<size_t>(attr_size));
        return 0;
    }
}

// 创建或覆盖一个属性，二进制内容按给定长度原样写入。
int SSDDriver::set_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, const std::string& attr_val, optional_yield y)
{
    std::string location;
    // a hack to avoid calling create_dirs_get_filepath_from_key in case the path is already formed
    // 允许直接定位已经打开写入的临时路径。
    if(key.find(partition_info.location, 0) == 0) {
        location = key;
    } else {
        location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    }

    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    if (attr_name == RGW_ATTR_ACL) {
      if (dpp->get_cct()->_conf->subsys.should_gather(ceph_subsys_rgw, 20)) {
        std::string policy_json;
        RGWAccessControlPolicy policy;
        bufferlist bl;
        bl.append(attr_val);
        auto bliter = bl.cbegin();
        try {
          policy.decode(bliter);
          Formatter *f = Formatter::create("json");
          policy.dump(f);
          std::stringstream ss;
          f->flush(ss);
          policy_json = ss.str();
          delete f;
        } catch (buffer::error& err) {
          ldpp_dout(dpp, 0) << "ERROR: decode policy failed" << err.what() << dendl;
          policy_json = "ERROR: decode policy failed";
        }
        ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): set_attr: key: " << attr_name << " val: " << policy_json << dendl;
      }
    } else {
      if (attr_val.find('\0') != std::string::npos) {
        bufferlist bl;
        bl.append(attr_val);
        ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): set_attr: key: " << attr_name << " val(hex, " << attr_val.size() << "B): ";
        bl.hexdump(*_dout);
        *_dout << dendl;
      } else {
        ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): set_attr: key: " << attr_name << " val: " << attr_val << dendl;
      }
    }

    // 标志为零时既允许新建也允许覆盖，不用终止符计算长度。
    auto ret = setxattr(location.c_str(), attr_name.c_str(), attr_val.c_str(), attr_val.size(), 0);
    // 写入失败直接返回系统调用值，不再更新空间。
    if (ret < 0) {
        ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): could not set attr value for attr name: " << attr_name << " key: " << key << cpp_strerror(errno) << dendl;
        return ret;
    }

    // 成功后重新记录分区可用容量，此处未通过带锁接口。
    efs::space_info space = efs::space(partition_info.location);
    this->free_space = space.available;

    return 0;
}

// 删除逻辑键对应文件上的单个扩展属性。
int SSDDriver::delete_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name)
{
    // 先解析正式文件路径，属性名不参与目录拼接。
    std::string location = create_dirs_get_filepath_from_key(dpp, partition_info.location, key);
    ldpp_dout(dpp, 20) << "SSDCache: " << __func__ << "(): location=" << location << dendl;

    // 只移除指定属性，保留文件数据和其他属性。
    auto ret = removexattr(location.c_str(), attr_name.c_str());
    // 属性不存在等错误也直接传回调用方。
    if (ret < 0) {
        ldpp_dout(dpp, 0) << "SSDCache: " << __func__ << "(): could not remove attr value for attr name: " << attr_name << " key: " << key << cpp_strerror(errno) << dendl;
        return ret;
    }

    // 删除成功后刷新可用字节快照。
    efs::space_info space = efs::space(partition_info.location);
    this->free_space = space.available;

    return 0;
}

// io_uring_read_completion 仅复制正的实读字节，直接读取先跳过对齐前缀，再取剩余可用量与请求长度的较小值。
// 普通读取按实读量追加，零字节或负结果都不复制，随后关闭描述符并释放对齐缓冲。
// 读回调接回完成对象，负的完成值转换为系统错误，短读仍以实际结果投递给执行器。
// prepare_io_uring_read_op 在轮询时强制直接访问，只有非轮询直接打开遇到参数无效才回退普通读取。
// 保存原始字节范围供完成时裁剪，直接读起点向下对齐，长度加上前缀后再向上对齐。
// 读缓冲分配失败关闭文件并报内存不足，取不到提交项还要释放缓冲并返回暂时不可用。
// 读提交项记录实际范围和回调包装地址，准备成功后仍需外层提交。
// io_uring_write_completion 先保留负错误，非负字节数也必须等于含填充的提交长度，短写按输入输出错误处理。
// 完整直接写仍须截回原始长度，截断成功后才可向临时文件同步写入非空属性集合。
// 前序步骤成功才刷新空间并改名到正式路径，改名失败返回负系统错误号。
// 写收尾关闭描述符并释放副本，失败没有在这里移除临时文件，回调再把最终状态投递给执行器。
// prepare_io_uring_write_op 创建或截断临时文件，非轮询模式可因参数无效去掉直接访问标志后重试。
// 若路径缺失则补建父目录再打开，其他打开失败返回负系统错误号，普通读写才应用访问提示。
// 写缓冲按对齐长度分配，复制原始字节后把尾部补零，原长与提交长度分别用于截尾和验收。
// 分配失败关闭文件，队列没有空位时还要释放副本，成功则从偏移零写入并绑定回调包装。
#if defined(HAVE_LIBURING)
// io_uring read completion handler
void SSDDriver::IoUringAsyncReadOp::io_uring_read_completion(struct io_uring_cqe* cqe, IoUringAsyncReadOp* op)
{
    ldpp_dout(op->dpp, 20) << "SSDCache: URING: " << __func__ << "():" << dendl;

    int ret = cqe->res;
    if (ret < 0) {
        ldpp_dout(op->dpp, 0) << "ERROR: URING: IoUringAsyncReadOp::io_uring_read_completion: read failed with ret=" << -ret << dendl;
    }
    if (ret > 0 && op->buffer) {
        if (op->direct_io) {
            // With O_DIRECT, we read from an aligned offset/length.
            // Trim the result to the originally requested range.
            size_t ofs_adjustment = op->offset & (IO_BUFFER_ALIGNMENT - 1);
            size_t available = (static_cast<size_t>(ret) > ofs_adjustment)
                               ? static_cast<size_t>(ret) - ofs_adjustment : 0;
            size_t copy_len = std::min(op->length, available);
            if (copy_len > 0) {
                op->result.append(static_cast<const char*>(op->buffer) + ofs_adjustment, copy_len);
            }
        } else {
            op->result.append(static_cast<const char*>(op->buffer), ret);
        }
    }
    if (op->fd >= 0) {
        ::close(op->fd);
        op->fd = -1;
    }
    if (op->buffer) {
        ::free(op->buffer);
        op->buffer = nullptr;
    }
}

// Called by the reaper thread to dispatch a read CQE back to the coroutine
void SSDDriver::IoUringAsyncReadOp::handle_cqe(struct io_uring_cqe* cqe, void* arg)
{
    auto p = std::unique_ptr<Completion>{static_cast<Completion*>(arg)};
    auto& op = p->user_data;

    int cqe_res = cqe->res;
    io_uring_read_completion(cqe, &op);

    boost::system::error_code ec;
    if (cqe_res < 0) {
        ec.assign(-cqe_res, boost::system::system_category());
        ldpp_dout(op.dpp, 0) << "ERROR: URING: read CQE failed: " << cpp_strerror(-cqe_res) << dendl;
    }
    // Post to the handler's executor — this resumes the coroutine
    ceph::async::post(std::move(p), ec, std::move(op.result));
}

// Prepare an io_uring read operation
int SSDDriver::IoUringAsyncReadOp::prepare_io_uring_read_op(
    const DoutPrefixProvider *dpp,
    const std::string& file_path,
    off_t read_ofs,
    size_t read_len,
    void* sqe_user_data,
    struct io_uring* ring)
{
    ldpp_dout(dpp, 20) << "SSDCache: URING: IoUringAsyncReadOp::prepare_io_uring_read_op(): file_path=" << file_path << dendl;

    // IOPOLL rings only accept O_DIRECT fds; force direct I/O when IOPOLL is enabled
    bool iopoll = dpp->get_cct()->_conf->rgw_d4n_io_uring_iopoll;
    bool want_direct = dpp->get_cct()->_conf->rgw_d4n_io_uring_direct_io || iopoll;
    int open_flags = O_RDONLY;
    if (want_direct) {
        open_flags |= O_DIRECT;
    }

    fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), open_flags));
    if (fd < 0) {
        if ((open_flags & O_DIRECT) && errno == EINVAL && !iopoll) {
            // O_DIRECT not supported on this filesystem, fall back (not with IOPOLL)
            want_direct = false;
            fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), O_RDONLY));
        }
        if (fd < 0) {
            ldpp_dout(dpp, 0) << "ERROR: URING: IoUringAsyncReadOp::prepare_io_uring_read_op: open file failed, errno=" << errno << ", location='" << file_path << "'" << dendl;
            return -errno;
        }
    }
    // posix_fadvise is meaningless with O_DIRECT (page cache is bypassed)
    if (!want_direct && dpp->get_cct()->_conf->rgw_d4n_l1_fadvise != POSIX_FADV_NORMAL)
        posix_fadvise(fd, 0, 0, dpp->get_cct()->_conf->rgw_d4n_l1_fadvise);

    this->dpp = dpp;
    this->direct_io = want_direct;
    offset = read_ofs;
    length = read_len;

    // For O_DIRECT, offset and length must be aligned to IO_BUFFER_ALIGNMENT
    off_t aligned_ofs = want_direct ? (read_ofs & ~(off_t)(IO_BUFFER_ALIGNMENT - 1)) : read_ofs;
    size_t ofs_adjustment = read_ofs - aligned_ofs;
    size_t aligned_len = want_direct ? iouring_align_size(read_len + ofs_adjustment) : read_len;

    if (posix_memalign(&buffer, IO_BUFFER_ALIGNMENT, aligned_len) != 0) {
        ldpp_dout(dpp, 0) << "ERROR: URING: IoUringAsyncReadOp::prepare_io_uring_read_op: memory allocation failed" << dendl;
        ::close(fd);
        return -ENOMEM;
    }

    struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        ldpp_dout(dpp, 0) << "ERROR: URING: IoUringAsyncReadOp::prepare_io_uring_read_op: failed to get sqe" << dendl;
        ::close(fd);
        free(buffer);
        return -EAGAIN;
    }
    io_uring_prep_read(sqe, fd, buffer, aligned_len, aligned_ofs);
    io_uring_sqe_set_data(sqe, sqe_user_data);
    return 0;
}

// io_uring write completion handler.
// Returns 0 on success, negative errno on failure. Does not publish on short write.
int SSDDriver::IoUringAsyncWriteRequest::io_uring_write_completion(struct io_uring_cqe* cqe, IoUringAsyncWriteRequest* op)
{
    ldpp_dout(op->dpp, 20) << "SSDCache: URING: " << __func__ << "():" << dendl;

    int result = 0;
    int ret = cqe->res;
    if (ret < 0) {
        ldpp_dout(op->dpp, 0) << "ERROR: URING: io_uring_write_completion: I/O write failed, ret=" << -ret << dendl;
        result = ret;
    } else if (static_cast<size_t>(ret) != op->submitted_len) {
        // Short write: do not ftruncate/rename — that would publish a partial cache object.
        ldpp_dout(op->dpp, 0) << "ERROR: URING: io_uring_write_completion: short write, wrote=" << ret
                              << " expected=" << op->submitted_len << dendl;
        result = -EIO;
    } else {
        // With O_DIRECT, we wrote an aligned (padded) length.
        // Truncate the file to the real data size.
        if (op->direct_io && op->fd >= 0) {
            int tr = ::ftruncate(op->fd, op->length);
            if (tr < 0) {
                result = -errno;
                ldpp_dout(op->dpp, 0) << "ERROR: URING: io_uring_write_completion: ftruncate failed, errno="
                                      << errno << dendl;
            }
        }
        if (result == 0 && op->attrs.size() > 0) {
            optional_yield y{null_yield};
            int attr_ret = op->priv_data->set_attrs(op->dpp, op->temp_file_path, op->attrs, y);
            if (attr_ret < 0) {
                result = attr_ret;
                ldpp_dout(op->dpp, 0) << "ERROR: URING: io_uring_write_completion::set_attrs: failed to set attrs, ret = "
                                      << attr_ret << dendl;
            }
        }
        if (result == 0) {
            Partition partition_info = op->priv_data->get_current_partition_info(op->dpp);
            efs::space_info space = efs::space(partition_info.location);
            op->priv_data->set_free_space(op->dpp, space.available);
            ldpp_dout(op->dpp, 20) << "SSDCache: URING: io_uring_write_completion: new_path: " << op->file_path << dendl;
            ldpp_dout(op->dpp, 20) << "SSDCache: URING: io_uring_write_completion: old_path: " << op->temp_file_path << dendl;
            ret = std::rename(op->temp_file_path.c_str(), op->file_path.c_str());
            if (ret < 0) {
                result = -errno;
                ldpp_dout(op->dpp, 0) << "ERROR: URING: put::rename: failed to rename file: ret=" << result << dendl;
            }
        }
    }

    if (op->fd >= 0) {
        ::close(op->fd);
        op->fd = -1;
    }
    if (op->data) {
        ::free(op->data);
        op->data = nullptr;
    }
    return result;
}

// Called by the reaper thread to dispatch a write CQE back to the coroutine
void SSDDriver::IoUringAsyncWriteRequest::handle_cqe(struct io_uring_cqe* cqe, void* arg)
{
    auto p = std::unique_ptr<Completion>{static_cast<Completion*>(arg)};
    auto& op = p->user_data;

    int result = io_uring_write_completion(cqe, &op);

    boost::system::error_code ec;
    if (result < 0) {
        ec.assign(-result, boost::system::system_category());
        ldpp_dout(op.dpp, 0) << "ERROR: URING: write CQE failed: " << cpp_strerror(-result) << dendl;
    }
    // Post to the handler's executor — this resumes the coroutine
    ceph::async::post(std::move(p), ec);
}

// Prepare an io_uring write operation
int SSDDriver::IoUringAsyncWriteRequest::prepare_io_uring_write_op(const DoutPrefixProvider *dpp, bufferlist& bl, unsigned int len, std::string file_path, void* sqe_user_data, struct io_uring* ring)
{
    ldpp_dout(dpp, 20) << "SSDCache: URING: IoUringAsyncWriteRequest::prepare_io_uring_write_op(): Write To Cache, file_path=" << file_path << dendl;
    mode_t mode = S_IRUSR | S_IWUSR | S_IRGRP | S_IROTH;

    // IOPOLL rings only accept O_DIRECT fds; force direct I/O when IOPOLL is enabled
    bool iopoll = dpp->get_cct()->_conf->rgw_d4n_io_uring_iopoll;
    bool want_direct = dpp->get_cct()->_conf->rgw_d4n_io_uring_direct_io || iopoll;
    int open_flags = O_WRONLY | O_CREAT | O_TRUNC | dpp->get_cct()->_conf->rgw_d4n_l1_write_open_flags;
    if (want_direct) {
        open_flags |= O_DIRECT;
    }

    fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), open_flags, mode));
    if (fd < 0) {
        int saved_errno = errno;
        if ((open_flags & O_DIRECT) && saved_errno == EINVAL && !iopoll) {
            // O_DIRECT not supported on this filesystem, fall back (not with IOPOLL)
            open_flags &= ~O_DIRECT;
            want_direct = false;
            fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), open_flags, mode));
        }
        // directories might have been deleted by a parallel delete of the last version of an object
        if (fd < 0 && errno == ENOENT) {
            // retry after creating directories
            std::string dir_path = file_path;
            auto pos = dir_path.find_last_of('/');
            if (pos != std::string::npos) {
                dir_path.erase(pos, (dir_path.length() - pos));
            }
            ldpp_dout(dpp, 20) << "SSDCache: URING: IoUringAsyncWriteRequest::prepare_io_uring_write_op: dir_path for creating directories=" << dir_path << dendl;
            create_directories(dpp, dir_path);
            fd = TEMP_FAILURE_RETRY(::open(file_path.c_str(), open_flags, mode));
            if (fd < 0) {
                ldpp_dout(dpp, 0) << "ERROR: URING: IoUringAsyncWriteRequest::prepare_io_uring_write_op: open file failed, errno=" << errno << ", location='" << file_path.c_str() << "'" << dendl;
                return -errno;
            }
        } else if (fd < 0) {
            ldpp_dout(dpp, 0) << "ERROR: URING: IoUringAsyncWriteRequest::prepare_io_uring_write_op: open file failed, errno=" << errno << ", location='" << file_path.c_str() << "'" << dendl;
            return -errno;
        }
    }
    // posix_fadvise is meaningless with O_DIRECT (page cache is bypassed)
    if (!want_direct && dpp->get_cct()->_conf->rgw_d4n_l1_fadvise != POSIX_FADV_NORMAL)
        posix_fadvise(fd, 0, 0, dpp->get_cct()->_conf->rgw_d4n_l1_fadvise);

    // For O_DIRECT, length must be aligned; allocate aligned buffer and zero-pad
    size_t aligned_len = want_direct ? iouring_align_size(len) : len;
    if (posix_memalign(&data, IO_BUFFER_ALIGNMENT, aligned_len) != 0) {
        ldpp_dout(dpp, 0) << "ERROR: URING: IoUringAsyncWriteRequest::prepare_io_uring_write_op: memory allocation failed" << dendl;
        if (fd >= 0) {
            ::close(fd);
        }
        return -ENOMEM;
    }
    memcpy(data, bl.c_str(), len);
    // Zero-pad beyond actual data for O_DIRECT alignment
    if (aligned_len > len) {
        memset(static_cast<char*>(data) + len, 0, aligned_len - len);
    }
    length = len;
    submitted_len = aligned_len;
    direct_io = want_direct;

    struct io_uring_sqe* sqe = io_uring_get_sqe(ring);
    if (!sqe) {
        ldpp_dout(dpp, 0) << "ERROR: prepare_io_uring_write_op: failed to get sqe" << dendl;
        ::close(fd);
        free(data);
        return -EAGAIN;
    }
    io_uring_prep_write(sqe, fd, data, submitted_len, 0);
    io_uring_sqe_set_data(sqe, sqe_user_data);
    return 0;
}
#endif // HAVE_LIBURING

} } // namespace rgw::cache
