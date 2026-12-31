/*
 * rbd-wnbd - RBD in userspace
 *
 * Copyright (C) 2020 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#include <objidl.h>
// LOCK_WRITE is also defined by objidl.h, we have to avoid
// a collision.
#undef LOCK_WRITE

#include "include/int_types.h"

#include <atomic>
#include <iomanip>  // for std::quoted
#include <stdio.h>
#include <stdlib.h>
#include <stddef.h>
#include <errno.h>
#include <sys/types.h>
#include <sys/socket.h>
#include <unistd.h>

#include "wnbd_handler.h"
#include "wnbd_wmi.h"
#include "rbd_wnbd.h"
#include "rados_client_cache.h"

#include <fstream>
#include <memory>
#include <regex>

#include "common/JSONFormatter.h"
#include "common/XMLFormatter.h"
#include "common/TextTable.h"
#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/version.h"
#include "common/win32/service.h"
#include "common/win32/wstring.h"
#include "common/admin_socket_client.h"

#include "global/global_init.h"

#include "include/uuid.h"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"

#include <shellapi.h>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-wnbd: "

using namespace std;

// Wait 2s before recreating the wmi subscription in case of errors
#define WMI_SUBSCRIPTION_RETRY_INTERVAL 2
// SCSI adapter modification events aren't received until the entire polling
// interval has elapsed (unlike other WMI classes, such as Msvm_ComputerSystem).
// With longer intervals, it even seems to miss events. For this reason,
// we're using a relatively short interval but have adapter state monitoring
// as an optional feature, mainly used for dev / driver certification purposes.
#define WNBD_ADAPTER_WMI_POLL_INTERVAL 2
// Wait for wmi events up to two seconds
#define WMI_EVENT_TIMEOUT 2

// 控制台信号处理路径用此锁串行发起前台映射关闭。
static ceph::mutex shutdown_lock = ceph::make_mutex("RbdWnbd::ShutdownLock");

// 进程内的映射按实体和集群共享客户端弱引用表。
static RadosClientCache client_cache;
// 服务创建的映射统一由此调度器登记和清理。
static RbdMappingDispatcher mapping_dispatcher(client_cache);
// 前台启动成功后指向 do_map 的栈对象，不持有所有权。
static RbdMapping* daemon_mapping = nullptr;

// 通过进程句柄的即时等待结果判断驱动记录的进程是否仍在运行。
bool is_process_running(DWORD pid)
{
  // 按驱动给出的进程号打开句柄，只申请后续等待所需的权限。
  HANDLE process = OpenProcess(SYNCHRONIZE, FALSE, pid);
  // 零毫秒等待只采样当前状态，随后释放进程句柄。
  DWORD ret = WaitForSingleObject(process, 0);
  CloseHandle(process);
  // 只有等待超时才算仍在运行，等待失败也会得到假。
  return ret == WAIT_TIMEOUT;
}

// 获取驱动连接列表，按驱动回填的字节数扩容重试。
DWORD WNBDActiveDiskIterator::fetch_list(
  PWNBD_CONNECTION_LIST* conn_list)
{
  DWORD curr_buff_sz = 0;
  DWORD buff_sz = 0;
  DWORD err = 0;
  PWNBD_CONNECTION_LIST tmp_list = NULL;

  // We're using a loop because other connections may show up by the time
  // we retry.
  // 首轮用空缓冲探测大小，后续轮次适应并发新增连接。
  do {
    // 重试前释放上轮已不足的缓冲区。
    if (tmp_list)
      free(tmp_list);

    // 已知所需大小后才实际分配列表。
    if (buff_sz) {
      tmp_list = (PWNBD_CONNECTION_LIST) calloc(1, buff_sz);
      // 分配失败转为 Windows 内存错误并退出循环。
      if (!tmp_list) {
        derr << "Could not allocate " << buff_sz << " bytes." << dendl;
        err = ERROR_NOT_ENOUGH_MEMORY;
        break;
      }
    }

    // 保存本轮容量，调用后与驱动改写的需求量比较。
    curr_buff_sz = buff_sz;
    // If the buffer is too small, the return value is 0 and "BufferSize"
    // will contain the required size. This is counterintuitive, but
    // Windows drivers can't return a buffer as well as a non-zero status.
    // 向驱动查询连接，返回成功时仍需检查缓冲区容量。
    err = WnbdList(tmp_list, &buff_sz);
    // 非零错误停止重试，只有容量不足才继续扩容。
    if (err)
      break;
  } while (curr_buff_sz < buff_sz);

  // 失败时释放临时列表，避免向迭代器交出不完整数据。
  if (err) {
    if (tmp_list)
      free(tmp_list);
  } else {
    // 成功后列表所有权交给调用方。
    *conn_list = tmp_list;
  }
  return err;
}

// 构造时获取一次驱动列表，后续遍历使用同一份数据。
WNBDActiveDiskIterator::WNBDActiveDiskIterator()
{
  // 将查询结果保存到成员，错误通过迭代器状态传递。
  DWORD status = WNBDActiveDiskIterator::fetch_list(&conn_list);
  switch (status) {
  case 0:
    // no error
    break;
  // 驱动打开失败单独映射为 ENOENT。
  case ERROR_OPEN_FAILED:
    error = -ENOENT;
    break;
  // 其他驱动错误统一归入 EINVAL。
  default:
    error = -EINVAL;
    break;
  }
}

// 结束遍历时回收驱动列表所用的堆内存。
WNBDActiveDiskIterator::~WNBDActiveDiskIterator()
{
  // 未成功取得列表时无需释放。
  if (conn_list) {
    free(conn_list);
    conn_list = NULL;
  }
}

// 从驱动列表取下一台归属本工具的设备，并补齐登记信息。
bool WNBDActiveDiskIterator::get(Config *cfg)
{
  // 初始下标为负一，每次先前进再清空上台设备的状态。
  index += 1;
  *cfg = Config();

  // 没有列表或已越过最后一项时结束驱动遍历。
  if (!conn_list || index >= (int)conn_list->Count) {
    return false;
  }

  // 从同一条连接记录取得系统盘号和应用属性。
  auto conn_info = conn_list->Connections[index];
  auto conn_props = conn_info.Properties;

  // 按创建时写入的所有者标记排除其他应用的磁盘。
  if (strncmp(conn_props.Owner, RBD_WNBD_OWNER_NAME, WNBD_MAX_OWNER_LENGTH)) {
    dout(10) << "Ignoring disk: " << conn_props.InstanceName
             << ". Owner: " << conn_props.Owner << dendl;
    // 递归取下一项，本次跳过的设备不会出现在恢复集合中。
    return this->get(cfg);
  }

  // 按实例名读取创建时保存的镜像规格和命令行。
  error = load_mapping_config_from_registry(conn_props.InstanceName, cfg);
  // 注册表回查失败中断遍历，外层会读取错误状态。
  if (error) {
    derr << "Could not load registry disk info for: "
         << conn_props.InstanceName << ". Error: " << error << dendl;
    return false;
  }

  // 用驱动当前的盘号、序列号和进程号补充注册表数据。
  cfg->disk_number = conn_info.DiskNumber;
  cfg->serial_number = std::string(conn_props.SerialNumber);
  cfg->pid = conn_props.Pid;
  // 活动判定要求正盘号且进程仍存活。
  cfg->active = cfg->disk_number > 0 && is_process_running(conn_props.Pid);
  // 驱动已经列出就置位，恢复路径据此避免重复创建。
  cfg->wnbd_mapped = true;

  return true;
}

// 打开服务登记根键并探测是否存在可枚举的子键。
RegistryDiskIterator::RegistryDiskIterator()
{
  // 查询已有登记时不创建根键。
  reg_key = new RegistryKey(g_ceph_context, HKEY_LOCAL_MACHINE,
                            SERVICE_REG_KEY, false);
  // 根键缺失视为没有记录，其他打开失败保存为错误。
  if (!reg_key->hKey) {
    if (!reg_key->missingKey)
      error = -EINVAL;
    return;
  }

  // 读取子键数供空表判断，枚举结束仍以系统返回值为准。
  if (RegQueryInfoKey(reg_key->hKey, NULL, NULL, NULL, &subkey_count,
                     NULL, NULL, NULL, NULL, NULL, NULL, NULL)) {
    derr << "Could not query registry key: " << SERVICE_REG_KEY << dendl;
    error = -EINVAL;
    return;
  }
}

// 每次按递增索引读取一个注册表子键并还原配置。
bool RegistryDiskIterator::get(Config *cfg)
{
  // 重置输出，避免沿用上次驱动枚举留下的映射标志。
  index += 1;
  *cfg = Config();

  // 没有根键或初次查询为零时直接结束。
  if (!reg_key->hKey || !subkey_count) {
    return false;
  }

  // 每次枚举重新提供名称缓冲区容量。
  char subkey_name[MAX_PATH] = {0};
  DWORD subkey_name_sz = MAX_PATH;
  // 按当前位置取得作为设备标识的子键名。
  int err = RegEnumKeyEx(
    reg_key->hKey, index, subkey_name, &subkey_name_sz,
    NULL, NULL, NULL, NULL);
  // 没有更多条目属于正常结束。
  if (err == ERROR_NO_MORE_ITEMS) {
    return false;
  // 其他枚举失败记录错误，调用方可与正常结束区分。
  } else if (err) {
    derr << "Could not enumerate registry. Error: " << err << dendl;
    error = -EINVAL;
    return false;
  }

  // 子键读取失败中止本轮枚举，不交出不完整的设备记录。
  if (load_mapping_config_from_registry(subkey_name, cfg)) {
    error = -EINVAL;
    return false;
  };

  return true;
}

// Iterate over all RBD mappings, getting info from the registry and the driver.
// 先遍历驱动连接，再补上仅存在于注册表中的映射。
bool WNBDDiskIterator::get(Config *cfg)
{
  // 每次返回一份新的配置，未连接设备保持默认状态。
  *cfg = Config();

  // 优先使用驱动提供的实时连接信息。
  bool found_active = active_iterator.get(cfg);
  // 将已返回设备名存入集合，供注册表阶段去重。
  if (found_active) {
    active_devices.insert(cfg->devpath);
    return true;
  }

  // 驱动迭代停止后先区分错误与正常耗尽。
  error = active_iterator.get_error();
  // 上游失败时停止，避免把未遍历到的连接当成待恢复设备。
  if (error) {
    dout(5) << ": WNBD iterator error: " << error << dendl;
    return false;
  }

  // 继续读取登记，直到找到尚未返回的设备或遍历结束。
  while(registry_iterator.get(cfg)) {
    // 已从驱动返回的设备即使进程不活跃也要跳过。
    if (active_devices.find(cfg->devpath) != active_devices.end()) {
      // Skip active devices that were already yielded.
      continue;
    }
    return true;
  }

  // 把登记枚举的最终状态传给批量恢复入口。
  error = registry_iterator.get_error();
  if (error) {
    dout(5) << ": Registry iterator error: " << error << dendl;
  }
  return false;
}

int get_exe_path(std::string& path) {
  char buffer[MAX_PATH];
  DWORD err = 0;

  int ret = GetModuleFileNameA(NULL, buffer, MAX_PATH);
  if (!ret || ret == MAX_PATH) {
    err = GetLastError();
    derr << "Could not retrieve executable path. "
        << "Error: " << win32_strerror(err) << dendl;
    return -EINVAL;
  }

  path = buffer;
  return 0;
}

// 保留可供管道转发及注册表重放的命令参数。
std::string get_cli_args() {
  std::ostringstream cmdline;
  // 跳过可执行文件名，逐项引用含空格等字符的参数。
  for (int i=1; i<__argc; i++) {
    if (i > 1)
      cmdline << " ";
    cmdline << std::quoted(__argv[i]);
  }
  return cmdline.str();
}

// 将后台映射交给常驻服务，返回管道错误或服务执行状态。
int send_map_request(std::string arguments) {
  dout(15) << __func__ << ": command arguments: " << arguments << dendl;

  // 固定长度请求清零后写入命令头和参数区。
  BYTE request_buff[SERVICE_PIPE_BUFFSZ] = { 0 };
  ServiceRequest* request = (ServiceRequest*) request_buff;
  request->command = Connect;
  // 扣除命令头后只复制剩余容量，过长参数会被截断。
  arguments.copy(
    (char*)request->arguments,
    SERVICE_PIPE_BUFFSZ - FIELD_OFFSET(ServiceRequest, arguments));
  ServiceReply reply = { 0 };

  DWORD bytes_read = 0;
  // 同步发送整块请求并读取状态，等待管道实例使用默认映射秒数换算的毫秒值。
  BOOL success = CallNamedPipe(
    SERVICE_PIPE_NAME,
    request_buff,
    SERVICE_PIPE_BUFFSZ,
    &reply,
    sizeof(reply),
    &bytes_read,
    DEFAULT_IMAGE_MAP_TIMEOUT * 1000);
  // 管道调用失败时没有可用的服务结果，统一返回参数错误。
  if (!success) {
    DWORD err = GetLastError();
    derr << "Could not send device map request. "
         << "Make sure that the ceph service is running. "
         << "Error: " << win32_strerror(err) << dendl;
    return -EINVAL;
  }
  // 管道通信成功后仍需检查服务是否成功创建映射。
  if (reply.status) {
    derr << "The ceph service failed to map the image. "
         << "Check the log file or pass '-f' (foreground mode) "
         << "for additional information. "
         << "Error: " << cpp_strerror(reply.status)
         << dendl;
  }

  // 把服务返回码传回命令入口，成功后客户端还会轮询磁盘。
  return reply.status;
}

// 管道新建和注册表恢复都在服务进程内重新解析映射命令。
int map_device_using_same_process(std::string command_line)
{
  dout(5) << "Creating mapping using the same process. Command line: "
          << command_line << dendl;

  int argc;
  // CommandLineToArgvW only has an UTF-16 variant.
  // 将保存的命令行转成宽字符串，交给 Windows 按参数拆分。
  LPWSTR* argv_w = CommandLineToArgvW(
    to_wstring(command_line).c_str(), &argc);
  // 无法拆分时不进入映射创建。
  if (!argv_w) {
    DWORD err = GetLastError();
    derr << "Couldn't parse args, error: "
         << win32_strerror(err) << dendl;
    return -EINVAL;
  }

  std::vector<const char*> args;
  std::vector<std::string> argv_sv;
  // We're reserving the vector size in order to avoid resizes,
  // which would invalidate our char* pointers.
  // 预留两个数组的空间，使后续保存的字符串指针在解析期间有效。
  argv_sv.reserve(argc);
  args.reserve(argc);
  // 逐个复制宽字符参数，再把副本地址放入解析参数表。
  for (int i = 0; i < argc; i++) {
    argv_sv.push_back(to_string(argv_w[i]));
    args.push_back(argv_sv[i].c_str());
  }
  // 窄字符副本已独立持有内容，可以释放系统返回的数组。
  LocalFree(argv_w);

  Config cfg;
  // 保留原命令供映射成功后再次登记。
  cfg.command_line = command_line;
  Command parsed_cmd = None;
  std::ostringstream err_msg;
  // 重新解析出本映射的客户端身份、镜像规格与选项。
  int r = parse_args(args, &err_msg, &parsed_cmd, &cfg);
  // 非零解析结果都不能继续创建，包括仅请求帮助的命令。
  if (r) {
    derr << "Couldn't parse args, error: " << r
         << ". Error message: " << err_msg.str() << dendl;
    return -EINVAL;
  }
  // 重放入口只接受映射命令，拒绝其他操作。
  if (parsed_cmd != Connect) {
    derr << "Unexpected map command: " << parsed_cmd
         << ", expecting: " << Connect << dendl;
    return -EINVAL;
  }

  // 未给设备名时从镜像规格补齐与客户端一致的标识。
  if (construct_devpath_if_missing(&cfg)) {
    return -EINVAL;
  }

  // 将配置交给服务调度器，成功后由映射表持有对象。
  return mapping_dispatcher.create(cfg);
}

// 控制台退出信号只通过前台映射指针发起关闭。
BOOL WINAPI console_handler_routine(DWORD dwCtrlType)
{
  dout(0) << "Received control signal: " << dwCtrlType
          << ". Exiting." << dendl;

  // 串行化多个控制事件，此锁没有覆盖 do_map 对指针的赋值。
  std::unique_lock l{shutdown_lock};
  // 仅在已发布前台映射指针时请求停止。
  if (daemon_mapping) {
    // 驱动停止后，前台等待路径可以返回。
    daemon_mapping->shutdown();
  }

  return true;
}

// 服务启动或适配器重建时并发恢复登记中尚未连接的持久映射。
int restart_registered_mappings(
  int worker_count,
  int total_timeout,
  int image_map_timeout)
{
  Config cfg;
  // 合并驱动与注册表信息，区分已映射、待重建和待清理的设备。
  WNBDDiskIterator iterator;
  int r;
  // 多个任务共享错误值，后写的失败可以覆盖先前错误。
  std::atomic<int> err = 0;

  dout(0) << "remounting persistent disks" << dendl;

  // 将正的整批和单盘超时从秒换成毫秒。
  int total_timeout_ms = max(total_timeout, total_timeout * 1000);
  int image_map_timeout_ms = max(image_map_timeout, image_map_timeout * 1000);

  LARGE_INTEGER start_t, counter_freq;
  // 记录共同起点，后排任务的预算包含前面的排队时间。
  QueryPerformanceFrequency(&counter_freq);
  QueryPerformanceCounter(&start_t);

  // 使用服务线程数限制并行重建的设备数。
  boost::asio::thread_pool pool(worker_count);
  // 每轮取得一个设备，个别记录失败不取消其他任务。
  while (iterator.get(&cfg)) {
    // 先检查能否重放命令，缺失时即使设备已连接也记为错误。
    if (cfg.command_line.empty()) {
      derr << "Could not recreate mapping, missing command line: "
           << cfg.devpath << dendl;
      err = -EINVAL;
      continue;
    }
    // 驱动已列出的设备无需重建，此处不依赖进程活动标志。
    if (cfg.wnbd_mapped) {
      dout(1) << __func__ << ": device already mapped: "
              << cfg.devpath << dendl;
      continue;
    }
    // 未连接的临时映射只清理残留登记。
    if (!cfg.persistent) {
      dout(1) << __func__ << ": cleaning up non-persistent mapping: "
              << cfg.devpath << dendl;
      // 删除失败仅记录日志，该设备仍不会进入重建队列。
      r = remove_config_from_registry(&cfg);
      if (r) {
        derr << __func__ << ": could not clean up non-persistent mapping: "
             << cfg.devpath << dendl;
      }
      continue;
    }

    // 按值捕获本轮配置，避免迭代器覆盖下一任务所需的命令行。
    boost::asio::post(pool,
      [cfg, start_t, counter_freq, total_timeout_ms,
       image_map_timeout_ms, &err]()
      {
        LARGE_INTEGER curr_t, elapsed_ms;
        // 任务开始执行时才计算整批已经消耗的毫秒数。
        QueryPerformanceCounter(&curr_t);
        elapsed_ms.QuadPart = curr_t.QuadPart - start_t.QuadPart;
        elapsed_ms.QuadPart *= 1000;
        elapsed_ms.QuadPart /= counter_freq.QuadPart;

        // 先从总预算扣除经过时间，再受单盘预算限制。
        int time_left_ms = max(
          0,
          total_timeout_ms - (int)elapsed_ms.QuadPart);
        time_left_ms = min(image_map_timeout_ms, time_left_ms);
        // 没有剩余时间就跳过这台设备并记录超时。
        if (!time_left_ms) {
          err = -ETIMEDOUT;
          return;
        }

        dout(1) << "Remapping: " << cfg.devpath
                << ". Timeout: " << time_left_ms << " ms." << dendl;

        // We'll try to map all devices and return a non-zero value
        // if any of them fails.
        // 实际重放只传命令行，刚计算的剩余时间没有传给磁盘轮询。
        int r = map_device_using_same_process(cfg.command_line);
        // 任务失败更新共享结果，不回滚已恢复的映射。
        if (r) {
          err = r;
          derr << "Could not create mapping: "
               << cfg.devpath << ". Error: " << r << dendl;
        } else {
          dout(1) << "Successfully remapped: " << cfg.devpath << dendl;
        }
      });
  }
  // 等待所有已投递任务返回后再读取最终错误。
  pool.join();

  // 检查遍历是否因读取驱动或注册表失败而提前结束。
  r = iterator.get_error();
  // 枚举错误会覆盖先前任务记录的失败。
  if (r) {
    derr << "Could not fetch all mappings. Error: " << r << dendl;
    err = r;
  }

  return err;
}

// 常驻服务协调启动恢复、管道创建请求、适配器监视和停止清理。
class RBDService : public ServiceBase {
  private:
    // 决定批量停止是否直接强制移除。
    bool hard_disconnect;
    // 所有设备共享的软移除秒数。
    int soft_disconnect_timeout;
    // 分别用于恢复和移除线程池的并发数。
    int thread_count;
    // 每轮恢复检查的总时间预算，单位为秒。
    int service_start_timeout;
    // 单盘恢复预算以秒配置，任务出队时按毫秒与整批剩余时间取较小值。
    int image_map_timeout;
    // 控制首次恢复失败时是否终止服务启动。
    bool remap_failure_fatal;
    // 控制是否另启线程订阅适配器变化。
    bool adapter_monitoring_enabled;

    // 持有监视线程，停止时等待它退出。
    std::thread adapter_monitor_thread;

    // 串行化启动钩子，保护一次性启动标志。
    ceph::mutex start_hook_lock = ceph::make_mutex("RBDService::StartLocker");
    // 只串行化多个停止入口，与启动钩子使用不同的锁。
    ceph::mutex stop_hook_lock = ceph::make_mutex("RBDService::ShutdownLocker");
    // 开始恢复前即置位，后续启动失败也不会清零。
    bool started = false;
    // 停止钩子写入，供监视线程在轮询边界检查。
    std::atomic<bool> stop_requested = false;

  public:
    // 保存服务级策略，新建映射的镜像参数由各自命令行提供。
    RBDService(bool _hard_disconnect,
               int _soft_disconnect_timeout,
               int _thread_count,
               int _service_start_timeout,
               int _image_map_timeout,
               bool _remap_failure_fatal,
               bool _adapter_monitoring_enabled)
      : ServiceBase(g_ceph_context)
      , hard_disconnect(_hard_disconnect)
      , soft_disconnect_timeout(_soft_disconnect_timeout)
      , thread_count(_thread_count)
      , service_start_timeout(_service_start_timeout)
      , image_map_timeout(_image_map_timeout)
      , remap_failure_fatal(_remap_failure_fatal)
      , adapter_monitoring_enabled(_adapter_monitoring_enabled)
    {
    }

    // 解析管道命令头，仅将连接请求转入服务内映射路径。
    static int execute_command(ServiceRequest* request)
    {
      switch(request->command) {
        // 连接请求的尾部字节按命令行字符串解释。
        case Connect:
          dout(1) << "Received device connect request. Command line: "
                  << (char*)request->arguments << dendl;
          // TODO: use the configured service map timeout.
          // TODO: add ceph.conf options.
          // 同步等待映射创建结果，作为管道回复的业务状态。
          return map_device_using_same_process(
            std::string((char*) request->arguments));
        // 未支持的命令返回 ENOSYS，不执行映射操作。
        default:
          dout(1) << "Received unsupported command: "
                  << request->command << dendl;
          return -ENOSYS;
      }
    }

    // 每个连接线程只接收一条命令并负责最终关闭管道。
    static DWORD handle_connection(HANDLE pipe_handle)
    {
      PBYTE message[SERVICE_PIPE_BUFFSZ] = { 0 };
      DWORD bytes_read = 0, bytes_written = 0;
      DWORD err = 0;
      DWORD reply_sz = 0;
      ServiceReply reply = { 0 };

      dout(20) << __func__ << ": Receiving message." << dendl;
      // 按固定字节上限读取一条消息。
      BOOL success = ReadFile(
        pipe_handle, message, SERVICE_PIPE_BUFFSZ,
        &bytes_read, NULL);
      // 读取失败或空消息直接进入连接清理，不发送执行结果。
      if (!success || !bytes_read) {
        err = GetLastError();
        derr << "Could not read service command: "
             << win32_strerror(err) << dendl;
        goto exit;
      }

      dout(20) << __func__ << ": Executing command." << dendl;
      // 将业务返回码写入回复，函数自身返回的是管道操作错误。
      reply.status = execute_command((ServiceRequest*) message);
      reply_sz = sizeof(reply);

      dout(20) << __func__ << ": Sending reply. Status: "
               << reply.status << dendl;
      // 向请求方回写固定大小的状态结构。
      success = WriteFile(
        pipe_handle, &reply, reply_sz, &bytes_written, NULL);
      // 写失败或字节数不符时记录错误，不撤销已执行的映射。
      if (!success || reply_sz != bytes_written) {
        err = GetLastError();
        derr << "Could not send service command result: "
             << win32_strerror(err) << dendl;
      }

exit:
      dout(20) << __func__ << ": Cleaning up connection." << dendl;
      // 先刷新管道中的回复，再断开并释放本实例句柄。
      FlushFileBuffers(pipe_handle);
      DisconnectNamedPipe(pipe_handle);
      CloseHandle(pipe_handle);

      return err;
    }

    // We have to support Windows server 2016. Unix sockets only work on
    // WS 2019, so we can't use the Ceph admin socket abstraction.
    // Getting the Ceph admin sockets to work with Windows named pipes
    // would require quite a few changes.
    // 接受一个命名管道连接并把句柄移交给独立线程。
    static DWORD accept_pipe_connection() {
      DWORD err = 0;
      // We're currently using default ACLs, which grant full control to the
      // LocalSystem account and administrator as well as the owner.
      dout(20) << __func__ << ": opening new pipe instance" << dendl;
      // 创建双向阻塞消息管道，多个实例可同时服务不同客户端。
      HANDLE pipe_handle = CreateNamedPipe(
        SERVICE_PIPE_NAME,
        PIPE_ACCESS_DUPLEX,
        PIPE_TYPE_MESSAGE | PIPE_READMODE_MESSAGE | PIPE_WAIT,
        PIPE_UNLIMITED_INSTANCES,
        SERVICE_PIPE_BUFFSZ,
        SERVICE_PIPE_BUFFSZ,
        SERVICE_PIPE_TIMEOUT_MS,
        NULL);
      // 创建失败时还没有有效句柄可清理。
      if (pipe_handle == INVALID_HANDLE_VALUE) {
        err = GetLastError();
        derr << "CreatePipe failed: " << win32_strerror(err) << dendl;
        return -EINVAL;
      }

      dout(20) << __func__ << ": waiting for connections." << dendl;
      // 阻塞等待客户端连接，客户端也可能已抢先连入。
      BOOL connected = ConnectNamedPipe(pipe_handle, NULL);
      if (!connected) {
        err = GetLastError();
        // 已连接状态仍可继续服务，其他连接错误关闭实例并返回。
        if (err != ERROR_PIPE_CONNECTED) {
          derr << "Pipe connection failed: " << win32_strerror(err) << dendl;

          CloseHandle(pipe_handle);
          return err;
        }
      }

      dout(20) << __func__ << ": Connection received." << dendl;
      // We'll handle the connection in a separate thread and at the same time
      // accept a new connection.
      // 将管道所有权交给处理线程，接收循环可继续创建实例。
      HANDLE handler_thread = CreateThread(
        NULL, 0, (LPTHREAD_START_ROUTINE) handle_connection, pipe_handle, 0, 0);
      // 线程未创建成功时由当前线程负责关闭管道。
      if (!handler_thread) {
        err = GetLastError();
        derr << "Could not start pipe connection handler thread: "
             << win32_strerror(err) << dendl;
        CloseHandle(pipe_handle);
      } else {
        // 仅释放线程句柄，处理线程继续运行并管理管道。
        CloseHandle(handler_thread);
      }

      return err;
    }

    // 在专门线程中连续接受映射请求。
    static int pipe_server_loop(LPVOID arg)
    {
      dout(5) << "Accepting admin pipe connections." << dendl;
      // 循环没有检查服务停止标志，接收失败也会再次尝试。
      while (1) {
        // This call will block until a connection is received, which will
        // then be handled in a separate thread. The function returns, allowing
        // us to accept another simultaneous connection.
        // 每次调用只负责接入一个客户端。
        accept_pipe_connection();
      }
      return 0;
    }

    // 启动管道接收线程，返回的是线程创建结果。
    int create_pipe_server() {
      // 接收循环独立运行，启动钩子无需等待首个请求。
      HANDLE handler_thread = CreateThread(
        NULL, 0, (LPTHREAD_START_ROUTINE) pipe_server_loop, NULL, 0, 0);
      DWORD err = 0;

      // 线程创建失败时把系统错误交回启动钩子。
      if (!handler_thread) {
        err = GetLastError();
        derr << "Could not start pipe server: " << win32_strerror(err) << dendl;
      } else {
        // 创建成功后释放线程句柄，此处不等待接收循环结束。
        CloseHandle(handler_thread);
      }

      return err;
    }

    // 监视适配器事件，只在适配器创建时触发登记恢复。
    void monitor_wnbd_adapter()
    {
      dout(5) << __func__ << ": initializing COM" << dendl;
      // Initialize the Windows COM library for this thread.
      // 先构造线程级 COM 管理对象，使订阅在它之前析构。
      COMBootstrapper com_bootstrapper;
      // 为当前监视线程准备 COM 环境。
      HRESULT hres = com_bootstrapper.initialize();
      // 初始化失败直接结束监视线程，不进入订阅重试。
      if (FAILED(hres)) {
        return;
      }

      // 按秒级轮询间隔构造只匹配 WNBD 适配器的查询。
      WmiSubscription subscription = subscribe_wnbd_adapter_events(
        WNBD_ADAPTER_WMI_POLL_INTERVAL);
      dout(5) << __func__ << ": initializing wmi subscription" << dendl;
      // 建立事件流，首次失败也交给循环中的重试分支。
      hres = subscription.initialize();

      dout(0) << "monitoring wnbd adapter state changes" << dendl;
      // The event watcher will wait at most WMI_EVENT_TIMEOUT (2s)
      // and exit the loop if the service is being stopped.
      // 每轮取事件或重建前检查服务停止请求。
      while (!stop_requested) {
        IWbemClassObject* object;
        ULONG returned = 0;

        // 上一次建连、查询或取事件失败时重新创建订阅。
        if (FAILED(hres)) {
          derr << "couldn't retrieve wnbd adapter events, wmi hresult: "
               << hres << ". Reestablishing wmi listener in "
               << WMI_SUBSCRIPTION_RETRY_INTERVAL << " seconds." << dendl;
          // 先释放旧枚举器，再按秒转毫秒等待重试。
          subscription.close();
          Sleep(WMI_SUBSCRIPTION_RETRY_INTERVAL * 1000);

          dout(20) << "recreating wnbd adapter wmi subscription" << dendl;
          // 重新构造查询并连接，下一轮再检查新结果。
          subscription = subscribe_wnbd_adapter_events(
            WNBD_ADAPTER_WMI_POLL_INTERVAL);
          hres = subscription.initialize();
          continue;
        }

        dout(20) << "fetching wnbd adapter events" << dendl;
        // 每次最多等待两秒并接收一个事件，便于定期检查停止标志。
        hres = subscription.next(
          WMI_EVENT_TIMEOUT * 1000,
          1, // we'll process one event at a time
          &object,
          &returned);

        // 既要调用未失败也要确实返回对象，空轮询不能解引用事件。
        if (!FAILED(hres) && returned) {
          // 只有创建事件才尝试恢复，已有驱动连接会在枚举时跳过。
          if (WBEM_S_NO_ERROR == object->InheritsFrom(L"__InstanceCreationEvent")) {
            dout(0) << "wnbd adapter (re)created, remounting disks" << dendl;
            // 同步等待这轮恢复结束，返回值不触发启动时的致命失败策略。
            restart_registered_mappings(
              thread_count, service_start_timeout, image_map_timeout);
          // 删除事件只记录状态，不从注册表注销映射。
          } else if (WBEM_S_NO_ERROR == object->InheritsFrom(L"__InstanceDeletionEvent")) {
            dout(0) << "wnbd adapter removed" << dendl;
            // nothing to do here
          // 修改事件也不触发重新映射。
          } else if (WBEM_S_NO_ERROR == object->InheritsFrom(L"__InstanceModificationEvent")) {
            dout(0) << "wnbd adapter changed" << dendl;
            // TODO: look for state changes and log the availability/status
          }

          // 无论具体事件类型如何，处理完都释放本次对象引用。
          object->Release();
        }
      }

      dout(10) << "service stop requested, wnbd event monitor exited" << dendl;
    }

    // 服务启动先重建历史设备，完成后才接收新映射。
    int run_hook() override {
      // 整个启动阶段持有启动锁，防止并发重复执行。
      std::unique_lock l{start_hook_lock};
      // 已尝试启动时拒绝再次创建线程和恢复设备。
      if (started) {
        // The run hook is only supposed to be called once per process,
        // however we're staying cautious.
        derr << "Service already running." << dendl;
        return -EALREADY;
      }

      // 标志在恢复之前设置，表示启动流程已经进入。
      started = true;
      // Restart registered mappings before accepting new ones.
      // 用服务并发数和超时设置恢复现有登记。
      int r = restart_registered_mappings(
        thread_count, service_start_timeout, image_map_timeout);
      // 部分恢复失败时按服务策略决定是否继续。
      if (r) {
        // 致命模式直接返回错误，跳过监视线程和管道创建。
        if (remap_failure_fatal) {
          derr << "Couldn't remap all images. Cleaning up." << dendl;
          return r;
        } else {
          dout(0) << "Ignoring image remap failure." << dendl;
        }
      } else {
        dout(0) << "successfully restarted mappings" << dendl;
      }

      // 仅显式启用监视时才启动适配器事件线程。
      if (adapter_monitoring_enabled) {
        // 线程借用服务对象，停止钩子负责等待其退出。
        adapter_monitor_thread = std::thread(
          &RBDService::monitor_wnbd_adapter, this);
      } else {
        dout(0) << "WNBD adapter monitoring disabled." << dendl;
      }

      // 接收线程创建结果作为本次启动结果。
      return create_pipe_server();
    }

    // Invoked when the service is requested to stop.
    // 服务停止时先通知监视线程，再请求批量移除设备。
    int stop_hook() override {
      // 服务停止和系统关闭共用此锁，避免并发等待同一监视线程。
      std::unique_lock l{stop_hook_lock};

      // 让事件循环在下一次检查时退出。
      stop_requested = true;

      // 调度器另设停止标志，发起移除并等待断开清理。
      int r = mapping_dispatcher.stop(
        hard_disconnect, soft_disconnect_timeout, thread_count);

      // 未启用监视时没有需要等待的线程。
      if (adapter_monitor_thread.joinable()) {
        dout(10) << "waiting for wnbd event monitor thread" << dendl;
        // 即使批量移除出错也先等待监视线程退出。
        adapter_monitor_thread.join();
        dout(10) << "wnbd event monitor stopped" << dendl;
      }

      // 保留批量停止的返回码。
      return r;
    }

    // Invoked when the system is shutting down.
    // 系统关机复用服务停止时的磁盘移除策略。
    int shutdown_hook() override {
      return stop_hook();
    }
};

static void usage()
{
  const char* usage_str =R"(
Usage: rbd-wnbd [options] map <image-or-snap-spec>           Map an image to wnbd device
                [options] unmap <device|image-or-snap-spec>  Unmap wnbd device
                [options] list                               List mapped wnbd devices
                [options] show <image-or-snap-spec>          Show mapped wnbd device
                stats <image-or-snap-spec>                   Show IO counters
                [options] service                            Windows service entrypoint,
                                                             handling device lifecycle

Map options:
  --device <device path>  Optional mapping unique identifier
  --exclusive             Forbid writes by other clients
  --read-only             Map read-only
  --non-persistent        Do not recreate the mapping when the Ceph service
                          restarts. By default, mappings are persistent
  --io-req-workers        The number of workers that dispatch IO requests.
                          Default: 4
  --io-reply-workers      The number of workers that dispatch IO replies.
                          Default: 4

Unmap options:
  --hard-disconnect              Skip attempting a soft disconnect
  --no-hard-disconnect-fallback  Immediately return an error if the soft
                                 disconnect fails instead of attempting a hard
                                 disconnect as fallback
  --soft-disconnect-timeout   Soft disconnect timeout in seconds. The soft
                              disconnect operation uses PnP to notify the
                              Windows storage stack that the device is going to
                              be disconnected. Storage drivers can block this
                              operation if there are pending operations,
                              unflushed caches or open handles. Default: 15

Service options:
  --hard-disconnect             Skip attempting a soft disconnect
  --soft-disconnect-timeout     Cumulative soft disconnect timeout in seconds,
                                used when disconnecting existing mappings. A hard
                                disconnect will be issued when hitting the timeout
  --service-thread-count        The number of workers used when mapping or
                                unmapping images. Default: 8
  --start-timeout               The service start timeout in seconds. Default: 120
  --map-timeout                 Individual image map timeout in seconds. Default: 20
  --remap-failure-fatal         If set, the service will stop when failing to remap
                                an image at start time, unmapping images that have
                                been mapped so far.
  --adapter-monitoring-enabled  If set, the service will monitor WNBD adapter WMI
                                events and remount the images when the adapter gets
                                recreated. Mainly used for development and driver
                                certification purposes.

Show|List options:
  --format plain|json|xml Output format (default: plain)
  --pretty-format         Pretty formatting (json and xml)

Common options:
  --wnbd-log-level        libwnbd.dll log level

)";

  std::cout << usage_str;
  generic_server_usage();
}


// 进程入口解析出的命令决定全局初始化模式，服务重放另用局部变量。
static Command cmd = None;

// 根据命令选择 Ceph 客户端的进程环境和初始化标志。
boost::intrusive_ptr<CephContext> do_global_init(
  int argc, const char *argv[], Config *cfg)
{
  // 重新从原始参数构造列表，前面的解析已消费部分选项。
  auto args = argv_to_vec(argc, argv);

  code_environment_t code_env;
  int flags;

  switch(cmd) {
    // 映射按非特权守护进程默认值初始化，以便判断是否转交服务。
    case Connect:
      code_env = CODE_ENVIRONMENT_DAEMON;
      flags = CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS;
      break;
    // 服务进程自身跳过监视器配置和守护进程动作，映射另行建立连接。
    case Service:
      code_env = CODE_ENVIRONMENT_DAEMON;
      flags = CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS |
              CINIT_FLAG_NO_MON_CONFIG |
              CINIT_FLAG_NO_DAEMON_ACTIONS;
      break;
    // 其他命令使用工具模式并跳过监视器配置。
    default:
      code_env = CODE_ENVIRONMENT_UTILITY;
      flags = CINIT_FLAG_NO_MON_CONFIG;
      break;
  }

  // 先预解析全局参数以取得后台运行配置。
  global_pre_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT, code_env, flags);
  // Avoid cluttering the console when spawning a mapping that will run
  // in the background.
  // 后台请求由 Windows 服务处理，禁止本进程执行守护进程动作。
  if (g_conf()->daemonize) {
    flags |= CINIT_FLAG_NO_DAEMON_ACTIONS;
  }
  // 沿用预初始化结果建立全局客户端上下文。
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         code_env, flags, FALSE);

  // There's no fork on Windows, we should be safe calling this anytime.
  // 完成公共初始化并应用配置中的工作目录。
  common_init_finish(g_ceph_context);
  global_init_chdir(g_ceph_context);

  return cct;
}

// 前台模式在当前调用栈中持有映射直到驱动断开。
static int do_map(Config *cfg)
{
  dout(0) << "Mapping RBD image: " << cfg->devpath << dendl;

  // 不传断开回调，等待由本线程负责。
  RbdMapping rbd_mapping(*cfg, client_cache);
  // 先完成设备启动和登记，再发布前台指针。
  int r = rbd_mapping.start();
  // 启动失败返回时由栈对象析构清理。
  if (r) {
    return r;
  }

  // 发布给控制台处理函数，指针本身不延长栈对象生命周期。
  daemon_mapping = &rbd_mapping;

  dout(0) << "Successfully mapped RBD image: " << cfg->devpath << dendl;
  // 阻塞至调度器返回，离开作用域时关闭映射。
  return rbd_mapping.wait();
}

// 显式卸载先请求驱动移除，再按调用参数删除持久登记。
static int do_unmap(Config *cfg, bool unregister)
{
  WNBD_REMOVE_OPTIONS remove_options = {0};
  // 将直接强制和软移除失败后强制回退作为两个独立选项传递。
  remove_options.Flags.HardRemove = cfg->hard_disconnect;
  remove_options.Flags.HardRemoveFallback = cfg->hard_disconnect_fallback;
  // 软移除总时限和重试间隔都从秒换算为毫秒。
  remove_options.SoftRemoveTimeoutMs = cfg->soft_disconnect_timeout * 1000;
  remove_options.SoftRemoveRetryIntervalMs = SOFT_REMOVE_RETRY_INTERVAL * 1000;

  // 按实例名直接请求驱动移除，无需向服务管道发送命令。
  int err = WnbdRemoveEx(cfg->devpath.c_str(), &remove_options);
  // 设备已不存在仍可注销登记，其他错误提前返回。
  if (err && err != ERROR_FILE_NOT_FOUND) {
    return -EINVAL;
  }

  // 要求注销时，即使设备原本是持久映射也要删除记录。
  if (unregister) {
    // 删除失败时驱动移除已经发起，不会自动撤销。
    err = remove_config_from_registry(cfg);
    if (err) {
      derr << "rbd-wnbd: failed to unregister device: "
           << cfg->devpath << ". Error: " << err << dendl;
      return -EINVAL;
    }
  }
  return 0;
}

// 解析池、命名空间、镜像和快照，未写池名时沿用默认池。
static int parse_imgpath(const std::string &imgpath, Config *cfg,
                         std::ostream *err_msg)
{
  // 捕获组依次对应可选池、可选命名空间、镜像名和可选快照。
  std::regex pattern("^(?:([^/]+)/(?:([^/@]+)/)?)?([^@]+)(?:@([^/@]+))?$");
  std::smatch match;
  // 整个规格无法匹配时拒绝创建或移除。
  if (!std::regex_match(imgpath, match, pattern)) {
    derr << "rbd-wnbd: invalid spec '" << imgpath << "'" << dendl;
    return -EINVAL;
  }

  // 显式池名覆盖配置中的默认值。
  if (match[1].matched) {
    cfg->poolname = match[1];
  }

  // 仅在规格提供命名空间时更新该字段。
  if (match[2].matched) {
    cfg->nsname = match[2];
  }

  // 镜像名来自必选捕获组，供按名打开镜像。
  cfg->imgname = match[3];

  // 快照后缀同时影响视图选择和磁盘只读属性。
  if (match[4].matched)
    cfg->snapname = match[4];

  return 0;
}

static int do_list_mapped_devices(const std::string &format, bool pretty_format)
{
  std::unique_ptr<ceph::Formatter> f;
  TextTable tbl;

  if (format == "json") {
    f.reset(new JSONFormatter(pretty_format));
  } else if (format == "xml") {
    f.reset(new XMLFormatter(pretty_format));
  } else if (!format.empty() && format != "plain") {
    derr << "rbd-wnbd: invalid output format: " << format << dendl;
    return -EINVAL;
  }

  if (f) {
    f->open_array_section("devices");
  } else {
    tbl.define_column("id", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("pool", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("namespace", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("image", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("snap", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("device", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("disk_number", TextTable::LEFT, TextTable::LEFT);
    tbl.define_column("status", TextTable::LEFT, TextTable::LEFT);
  }

  Config cfg;
  WNBDDiskIterator wnbd_disk_iterator;

  while (wnbd_disk_iterator.get(&cfg)) {
    const char* status = cfg.active ?
      WNBD_STATUS_ACTIVE : WNBD_STATUS_INACTIVE;

    if (f) {
      f->open_object_section("device");
      f->dump_int("id", cfg.pid ? cfg.pid : -1);
      f->dump_string("device", cfg.devpath);
      f->dump_string("pool", cfg.poolname);
      f->dump_string("namespace", cfg.nsname);
      f->dump_string("image", cfg.imgname);
      f->dump_string("snap", cfg.snapname);
      f->dump_int("disk_number", cfg.disk_number ? cfg.disk_number : -1);
      f->dump_string("status", status);
      f->close_section();
    } else {
      if (cfg.snapname.empty()) {
          cfg.snapname = "-";
      }
      tbl << (cfg.pid ? cfg.pid : -1) << cfg.poolname << cfg.nsname
          << cfg.imgname << cfg.snapname << cfg.devpath
          << cfg.disk_number << status << TextTable::endrow;
    }
  }
  int error = wnbd_disk_iterator.get_error();
  if (error) {
    derr << "Could not get disk list: " << error << dendl;
    return error;
  }

  if (f) {
    f->close_section();
    f->flush(std::cout);
  } else {
    std::cout << tbl;
  }

  return 0;
}

static int do_show_mapped_device(std::string format, bool pretty_format,
                                 std::string devpath)
{
  std::unique_ptr<ceph::Formatter> f;
  TextTable tbl;

  if (format.empty() || format == "plain") {
    format = "json";
    pretty_format = true;
  }
  if (format == "json") {
    f.reset(new JSONFormatter(pretty_format));
  } else if (format == "xml") {
    f.reset(new XMLFormatter(pretty_format));
  } else {
    derr << "rbd-wnbd: invalid output format: " << format << dendl;
    return -EINVAL;
  }

  Config cfg;
  int error = load_mapping_config_from_registry(devpath, &cfg);
  if (error) {
    derr << "Could not load registry disk info for: "
         << devpath << ". Error: " << error << dendl;
    return error;
  }

  WNBD_CONNECTION_INFO conn_info = { 0 };
  // If the device is currently disconnected but there is a persistent
  // mapping record, we'll show that.
  DWORD ret = WnbdShow(devpath.c_str(), &conn_info);
  if (ret && ret != ERROR_FILE_NOT_FOUND) {
    return -EINVAL;
  }

  auto conn_props = conn_info.Properties;
  cfg.active = conn_info.DiskNumber > 0 && is_process_running(conn_props.Pid);
  f->open_object_section("device");
  f->dump_int("id", conn_props.Pid ? conn_props.Pid : -1);
  f->dump_string("device", cfg.devpath);
  f->dump_string("pool", cfg.poolname);
  f->dump_string("namespace", cfg.nsname);
  f->dump_string("image", cfg.imgname);
  f->dump_string("snap", cfg.snapname);
  f->dump_int("persistent", cfg.persistent);
  f->dump_int("disk_number", conn_info.DiskNumber ? conn_info.DiskNumber : -1);
  f->dump_string("status", cfg.active ? WNBD_STATUS_ACTIVE : WNBD_STATUS_INACTIVE);
  f->dump_string("pnp_device_id", to_string(conn_info.PNPDeviceID));
  f->dump_int("readonly", conn_props.Flags.ReadOnly);
  f->dump_int("block_size", conn_props.BlockSize);
  f->dump_int("block_count", conn_props.BlockCount);
  f->dump_int("flush_enabled", conn_props.Flags.FlushSupported);
  f->close_section();
  f->flush(std::cout);

  return 0;
}

static int do_stats(std::string search_devpath)
{
  Config cfg;
  WNBDDiskIterator wnbd_disk_iterator;

  while (wnbd_disk_iterator.get(&cfg)) {
    if (cfg.devpath != search_devpath)
      continue;

    AdminSocketClient client = AdminSocketClient(cfg.admin_sock_path);
    std::string output;
    std::string cmd = "{\"prefix\":\"wnbd stats " + cfg.devpath + "\"}";
    std::string result = client.do_request(cmd, &output);
    if (!result.empty()) {
      std::cerr << "Admin socket error: " << result << std::endl;
      return -EINVAL;
    }

    std::cout << output << std::endl;
    return 0;
  }
  int error = wnbd_disk_iterator.get_error();
  if (!error) {
    error = -ENOENT;
  }

  derr << "Could not find the specified disk." << dendl;
  return error;
}

// 命令入口和服务重放共用参数解析，按每次请求独立生成映射配置。
static int parse_args(std::vector<const char*>& args,
                      std::ostream *err_msg,
                      Command *command, Config *cfg)
{
  std::string conf_file_list;
  std::string cluster;
  // 先解析 Ceph 身份、集群和配置文件列表。
  CephInitParameters iparams = ceph_argparse_early_args(
          args, CEPH_ENTITY_TYPE_CLIENT, &cluster, &conf_file_list);

  // 用局部配置对象解析本次命令，避免直接改写服务全局配置。
  ConfigProxy config{false};
  config->name = iparams.name;
  config->cluster = cluster;

  // 显式提供文件列表时按列表读取，否则使用默认查找路径。
  if (!conf_file_list.empty()) {
    config.parse_config_files(conf_file_list.c_str(), nullptr, 0);
  } else {
    config.parse_config_files(nullptr, nullptr, 0);
  }
  // 继续解析环境和命令行中的 Ceph 选项。
  config.parse_env(CEPH_ENTITY_TYPE_CLIENT);
  config.parse_argv(args);

  // 提取建连所用的集群和实体，另取可被镜像规格覆盖的默认池。
  cfg->cluster_name = string(config->cluster);
  cfg->entity_name = config->name.to_str();
  cfg->poolname = config.get_val<std::string>("rbd_default_pool");

  std::vector<const char*>::iterator i;
  std::ostringstream err;
  // The parent pipe parameter has been deprecated since we're no longer
  // using separate processes per mapping (unless "-f" is passed).
  // TODO: remove this parameter eventually.
  std::string parent_pipe;

  // TODO: consider using boost::program_options like Device.cc does.
  // This should simplify argument parsing. Also, some arguments must be tied
  // to specific commands, for example the disconnect timeout. Luckily,
  // this is enforced by the "rbd device" wrapper.
  // 逐项消费工具选项，保留位置参数供后续命令和镜像解析。
  for (i = args.begin(); i != args.end(); ) {
    if (ceph_argparse_flag(args, i, "-h", "--help", (char*)NULL)) {
      return HELP_INFO;
    } else if (ceph_argparse_flag(args, i, "-v", "--version", (char*)NULL)) {
      return VERSION_INFO;
    // 显式设备标识会阻止后续按镜像规格自动拼接。
    } else if (ceph_argparse_witharg(args, i, &cfg->devpath, "--device", (char *)NULL)) {
    } else if (ceph_argparse_witharg(args, i, &cfg->format, err, "--format",
                                     (char *)NULL)) {
    } else if (ceph_argparse_flag(args, i, "--read-only", (char *)NULL)) {
      // 将只读要求传给驱动属性设置。
      cfg->readonly = true;
    } else if (ceph_argparse_flag(args, i, "--exclusive", (char *)NULL)) {
      // 要求打开镜像后主动获取独占锁。
      cfg->exclusive = true;
    } else if (ceph_argparse_flag(args, i, "--non-persistent", (char *)NULL)) {
      // 关闭自动重建，设备在线期间仍登记配置。
      cfg->persistent = false;
    } else if (ceph_argparse_flag(args, i, "--pretty-format", (char *)NULL)) {
      cfg->pretty_format = true;
    } else if (ceph_argparse_flag(args, i, "--remap-failure-fatal", (char *)NULL)) {
      // 让批量恢复失败成为服务启动错误。
      cfg->remap_failure_fatal = true;
    } else if (ceph_argparse_flag(args, i, "--adapter-monitoring-enabled", (char *)NULL)) {
      // 允许服务在适配器重建时再次恢复映射。
      cfg->adapter_monitoring_enabled = true;
    } else if (ceph_argparse_witharg(args, i, &parent_pipe, err,
                                     "--pipe-name", (char *)NULL)) {
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      std::cerr << "WARNING: '--pipe-name' has been deprecated and is currently ignored."
                << std::endl;
    } else if (ceph_argparse_witharg(args, i, (int*)&cfg->wnbd_log_level,
                                     err, "--wnbd-log-level", (char *)NULL)) {
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
    // 解析每盘接收驱动请求的线程数。
    } else if (ceph_argparse_witharg(args, i, (int*)&cfg->io_req_workers,
                                     err, "--io-req-workers", (char *)NULL)) {
      // 参数转换失败时把解析错误交给调用者。
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      // 调度器至少要有一个请求线程。
      if (cfg->io_req_workers <= 0) {
        *err_msg << "rbd-wnbd: Invalid argument for io-req-workers";
        return -EINVAL;
      }
    // 单独解析每盘发送应答的线程数。
    } else if (ceph_argparse_witharg(args, i, (int*)&cfg->io_reply_workers,
                                     err, "--io-reply-workers", (char *)NULL)) {
      // 转换失败时拒绝使用不完整的线程配置。
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      // 应答池至少要有一个线程消费回调投递的任务。
      if (cfg->io_reply_workers <= 0) {
        *err_msg << "rbd-wnbd: Invalid argument for io-reply-workers";
        return -EINVAL;
      }
    // 读取批量恢复和停止共用的并发数。
    } else if (ceph_argparse_witharg(args, i, (int*)&cfg->service_thread_count,
                                     err, "--service-thread-count", (char *)NULL)) {
      // 服务线程数解析出错时中止命令。
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      // 禁止创建无人执行任务的服务线程池。
      if (cfg->service_thread_count <= 0) {
        *err_msg << "rbd-wnbd: Invalid argument for service-thread-count";
        return -EINVAL;
      }
    } else if (ceph_argparse_flag(args, i, "--hard-disconnect", (char *)NULL)) {
      // 请求直接强制移除，跳过软移除尝试。
      cfg->hard_disconnect = true;
    } else if (ceph_argparse_flag(args, i,
                                  "--no-hard-disconnect-fallback", (char *)NULL)) {
      // 仅显式卸载使用此回退开关，服务停止固定允许回退。
      cfg->hard_disconnect_fallback = false;
    } else if (ceph_argparse_witharg(args, i,
                                     (int*)&cfg->soft_disconnect_timeout,
                                     err, "--soft-disconnect-timeout",
                                     (char *)NULL)) {
      // 软移除秒数解析失败直接返回参数错误。
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      // 拒绝负数，零值在批量停止时会触发强制移除。
      if (cfg->soft_disconnect_timeout < 0) {
        *err_msg << "rbd-wnbd: Invalid argument for soft-disconnect-timeout";
        return -EINVAL;
      }
    } else if (ceph_argparse_witharg(args, i,
                                     (int*)&cfg->service_start_timeout,
                                     err, "--start-timeout",
                                     (char *)NULL)) {
      // 恢复总时限无法解析时不启动服务。
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      // 启动恢复要求正的秒数预算。
      if (cfg->service_start_timeout <= 0) {
        *err_msg << "rbd-wnbd: Invalid argument for start-timeout";
        return -EINVAL;
      }
    } else if (ceph_argparse_witharg(args, i,
                                     (int*)&cfg->image_map_timeout,
                                     err, "--map-timeout",
                                     (char *)NULL)) {
      // 磁盘等待秒数无法解析时拒绝继续。
      if (!err.str().empty()) {
        *err_msg << "rbd-wnbd: " << err.str();
        return -EINVAL;
      }
      // 单盘映射超时必须为正，轮询前会换算成毫秒。
      if (cfg->image_map_timeout <= 0) {
        *err_msg << "rbd-wnbd: Invalid argument for map-timeout";
        return -EINVAL;
      }
    } else {
      // 跳过未消费的参数，稍后统一按位置参数检查。
      ++i;
    }
  }

  Command cmd = None;
  // 第一个剩余参数决定本次命令。
  if (args.begin() != args.end()) {
    // 映射命令也用于服务重放时的命令类型校验。
    if (strcmp(*args.begin(), "map") == 0) {
      cmd = Connect;
    // 卸载命令走驱动移除和注销路径。
    } else if (strcmp(*args.begin(), "unmap") == 0) {
      cmd = Disconnect;
    } else if (strcmp(*args.begin(), "list") == 0) {
      cmd = List;
    } else if (strcmp(*args.begin(), "show") == 0) {
      cmd = Show;
    // 服务命令进入常驻服务生命周期。
    } else if (strcmp(*args.begin(), "service") == 0) {
      cmd = Service;
    } else if (strcmp(*args.begin(), "stats") == 0) {
      cmd = Stats;
    } else if (strcmp(*args.begin(), "help") == 0) {
      return HELP_INFO;
    } else {
      *err_msg << "rbd-wnbd: unknown command: " <<  *args.begin();
      return -EINVAL;
    }
    // 移除命令词，接下来只允许对应的目标参数。
    args.erase(args.begin());
  }

  // 没有命令时不能决定操作或初始化模式。
  if (cmd == None) {
    *err_msg << "rbd-wnbd: must specify command";
    return -EINVAL;
  }

  switch (cmd) {
    case Connect:
    case Disconnect:
    case Show:
    case Stats:
      // 映射和移除都要求位置参数，即使已提供设备标识。
      if (args.begin() == args.end()) {
        *err_msg << "rbd-wnbd: must specify wnbd device or image-or-snap-spec";
        return -EINVAL;
      }
      // 解析目标规格，失败时不发布命令。
      if (parse_imgpath(*args.begin(), cfg, err_msg) < 0) {
        return -EINVAL;
      }
      // 消费唯一目标参数，额外参数留给末尾检查。
      args.erase(args.begin());
      break;
    default:
      //shut up gcc;
      break;
  }

  // 拒绝多余参数，避免把未识别的选项带入服务重放。
  if (args.begin() != args.end()) {
    *err_msg << "rbd-wnbd: unknown args: " << *args.begin();
    return -EINVAL;
  }

  // 只有全部校验完成才向调用方写出命令类型。
  *command = cmd;
  return 0;
}

// 根据解析结果选择服务代建、前台映射、显式移除或服务运行路径。
static int rbd_wnbd(int argc, const char *argv[])
{
  Config cfg;
  // 在解析消费参数前保存可转发和重放的命令行。
  cfg.command_line = get_cli_args();
  auto args = argv_to_vec(argc, argv);

  // Avoid using dout before calling "do_global_init"
  if (args.empty()) {
    std::cout << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }

  std::ostringstream err_msg;
  // 同时取得命令类型与本次映射配置。
  int r = parse_args(args, &err_msg, &cmd, &cfg);
  if (r == HELP_INFO) {
    usage();
    return 0;
  } else if (r == VERSION_INFO) {
    std::cout << pretty_version_to_str() << std::endl;
    return 0;
  // 参数错误时不初始化集群访问环境。
  } else if (r < 0) {
    std::cout << err_msg.str() << std::endl;
    return r;
  }

  // 初始化后才根据全局后台运行选项分流。
  auto cct = do_global_init(argc, argv, &cfg);

  WnbdSetLogger(WnbdHandler::LogMessage);
  WnbdSetLogLevel(cfg.wnbd_log_level);

  switch (cmd) {
    case Connect:
      // 创建前补齐实例名，客户端轮询与服务创建必须使用同一标识。
      if (construct_devpath_if_missing(&cfg)) {
        return -EINVAL;
      }
      // 后台模式由常驻服务持有镜像，命令进程只负责请求和确认。
      if (g_conf()->daemonize) {
        // 转发保存的完整参数，由服务重新解析并创建映射。
        r = send_map_request(cfg.command_line);
        // 服务返回负值时不再尝试等待设备。
        if (r < 0) {
          return r;
        }
        // 服务只回传状态，客户端再次轮询取得本地磁盘号。
        return wait_mapped_disk(cfg);
      }

      // 前台模式在本进程启动并等待映射断开。
      r = do_map(&cfg);
      // 这里仅向外传播负值，正的驱动等待错误不会进入此分支。
      if (r < 0)
        return r;
      break;
    case Disconnect:
      // 按与创建相同的规则解析待移除实例名。
      if (construct_devpath_if_missing(&cfg)) {
        return -EINVAL;
      }
      // 显式卸载同时要求注销登记，避免服务重启后再次恢复。
      r = do_unmap(&cfg, true);
      // 移除或注销失败向调用方返回负值。
      if (r < 0)
        return r;
      break;
    case List:
      r = do_list_mapped_devices(cfg.format, cfg.pretty_format);
      if (r < 0)
        return r;
      break;
    case Show:
      if (construct_devpath_if_missing(&cfg)) {
        return r;
      }
      r = do_show_mapped_device(cfg.format, cfg.pretty_format, cfg.devpath);
      if (r < 0)
        return r;
      break;
    case Service:
    {
      // 用服务级超时、并发数和恢复策略构造服务对象。
      RBDService service(cfg.hard_disconnect, cfg.soft_disconnect_timeout,
                         cfg.service_thread_count,
                         cfg.service_start_timeout,
                         cfg.image_map_timeout,
                         cfg.remap_failure_fatal,
                         cfg.adapter_monitoring_enabled);
      // This call will block until the service stops.
      // 交给 Windows 服务框架，启动和停止分别调用对应钩子。
      r = RBDService::initialize(&service);
      // 服务初始化返回负值时向进程入口传播。
      if (r < 0)
        return r;
      break;
    }
    case Stats:
      if (construct_devpath_if_missing(&cfg)) {
        return -EINVAL;
      }
      return do_stats(cfg.devpath);
    default:
      usage();
      break;
  }

  return 0;
}

// 进程入口注册前台退出处理后执行所选命令。
int main(int argc, const char *argv[])
{
  // 让控制台事件能够请求关闭当前前台磁盘。
  SetConsoleCtrlHandler(console_handler_routine, true);
  // Avoid the Windows Error Reporting dialog.
  SetErrorMode(GetErrorMode() | SEM_NOGPFAULTERRORBOX);
  SetConsoleOutputCP(CP_UTF8);

  // 进入命令分派，负值作为进程失败结果传出。
  int r = rbd_wnbd(argc, argv);
  // 非负返回统一折算为成功。
  if (r < 0) {
    return r;
  }
  return 0;
}
