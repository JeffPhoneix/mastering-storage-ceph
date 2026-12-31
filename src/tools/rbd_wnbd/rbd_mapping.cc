/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 Cloudbase Solutions
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include "rbd_mapping.h"

#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"

#include "global/global_init.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "rbd-wnbd: "

// 磁盘可用性每隔 500 毫秒轮询一次。
#define DISK_STATUS_POLLING_INTERVAL_MS 500


// 先确定镜像视图和容量，再据此准备 WNBD 处理器。
int RbdMapping::init()
{
  librbd::image_info_t info;

  // 以实体和集群取得强引用，同一连接可以访问多个池。
  rados = client_cache.get_client(cfg.entity_name, cfg.cluster_name);
  // 缓存接口只用空指针表示失败，这里统一返回参数错误。
  if (!rados) {
    return -EINVAL;
  }

  // 为当前池新建独立上下文，避免不同映射共用命名空间设置。
  int r = rados->ioctx_create(cfg.poolname.c_str(), io_ctx);
  // 建池上下文失败时保留 librados 的负错误码。
  if (r < 0) {
    derr << "rbd-wnbd: couldn't create IO context: " << cpp_strerror(r)
         << ". Pool name: " << cfg.poolname
         << dendl;
    return r;
  }

  // 在打开镜像之前选定命名空间，空串使用默认空间。
  io_ctx.set_namespace(cfg.nsname);

  // 先按名称打开镜像，快照视图在后面切换。
  r = rbd.open(io_ctx, image, cfg.imgname.c_str());
  // 打开失败就不能申请锁或查询容量。
  if (r < 0) {
    derr << "rbd-wnbd: couldn't open rbd image: " << cpp_strerror(r)
         << dendl;
    return r;
  }

  // 只有显式要求独占时才在此处主动取镜像锁。
  if (cfg.exclusive) {
    // 这是镜像级独占锁，作用域超出本进程的映射表。
    r = image.lock_acquire(RBD_LOCK_MODE_EXCLUSIVE);
    // 取锁失败直接中止，不降级为普通映射。
    if (r < 0) {
      derr << "rbd-wnbd: failed to acquire exclusive lock: " << cpp_strerror(r)
           << dendl;
      return r;
    }
  }

  // 未指定快照时保留打开时的视图。
  if (!cfg.snapname.empty()) {
    // 在统计容量之前切换视图，快照与当前镜像可能大小不同。
    r = image.snap_set(cfg.snapname.c_str());
    // 指定快照不可用时禁止继续映射当前镜像。
    if (r < 0) {
      derr << "rbd-wnbd: couldn't use snapshot: " << cpp_strerror(r)
         << dendl;
      return r;
    }
  }

  // 读取所选视图的字节容量供磁盘和监听共同使用。
  r = image.stat(info, sizeof(info));
  // 统计失败时不能推导块数。
  if (r < 0)
    return r;

  // 保存原始字节数，后续通知按字节比较。
  initial_image_size = info.size;

  // 从池上下文取得所属客户端的管理接口上下文。
  CephContext* cct = reinterpret_cast<CephContext*>(io_ctx.cct());
  ceph_assert(cct != nullptr);

  // 按完整逻辑块暴露容量，快照和显式只读映射均设置只读位。
  handler = new WnbdHandler(image, cfg.devpath,
                            info.size / RBD_WNBD_BLKSIZE,
                            RBD_WNBD_BLKSIZE,
                            !cfg.snapname.empty() || cfg.readonly,
                            // 全局缓存选项影响驱动通告的 FUA 和刷新能力，请求和应答分别配置线程数。
                            g_conf().get_val<bool>("rbd_cache"),
                            cfg.io_req_workers,
                            cfg.io_reply_workers,
                            cct->get_admin_socket());
  return 0;
}

// 兼顾正常断开和启动中途失败，按依赖顺序释放映射资源。
void RbdMapping::shutdown()
{
  // 持有单盘关闭锁直到镜像和池上下文关闭，避免多个关闭入口重复删除指针。
  std::unique_lock l{shutdown_lock};

  dout(5) << __func__ << ": removing RBD mapping: " << cfg.devpath << dendl;

  int r = 0;
  // 只清理由本次成功登记的临时映射，持久记录保留给下次恢复。
  if (!cfg.persistent && saved_cfg_to_registry) {
    dout(5) << __func__ << ": cleaning up non-persistent mapping: "
            << cfg.devpath << dendl;
    // 删除设备对应的子键，失败也要继续释放磁盘资源。
    r = remove_config_from_registry(&cfg);
    if (r) {
      derr << __func__ << ": could not clean up non-persistent mapping: "
           << cfg.devpath << ". Error: " << cpp_strerror(r) << dendl;
    }
  }

  // 此处按回调对象是否已分配判断，注册失败时也可能进入。
  if (watch_ctx) {
    // 先尝试撤销监听，回调仍会使用下面即将销毁的处理器。
    r = image.update_unwatch(watch_handle);
    // 撤销失败只记日志，本路径仍继续删除回调对象。
    if (r < 0) {
      derr << __func__ << ": update_unwatch failed with error: "
           << cpp_strerror(r) << dendl;
    }
    // 清空指针以便析构再次进入时跳过这一段。
    delete watch_ctx;
    watch_ctx = nullptr;
  }

  // 初始化未完成时可能还没有处理器。
  if (handler) {
    // 先请求停止驱动调度，再由处理器析构收回应答线程等资源。
    handler->shutdown();
    delete handler;
    handler = nullptr;
  }

  // 停止磁盘处理后按镜像、池上下文的顺序关闭。
  image.close();
  io_ctx.close();
}

// 依次完成镜像初始化、驱动启动、容量监听和登记。
int RbdMapping::start()
{
  dout(10) << "initializing mapping" << dendl;
  // 准备好镜像与处理器才可创建磁盘。
  int r = init();
  // 初始化失败原样上交，映射析构会走关闭路径。
  if (r < 0) {
    return r;
  }

  dout(10) << "starting wnbd handler" << dendl;
  // 将磁盘属性和读写回调交给驱动并启动请求线程。
  r = handler->start();
  // 驱动的重名错误单独映射为 EEXIST，其余非零结果统一转为 EINVAL。
  if (r) {
    return r == ERROR_ALREADY_EXISTS ? -EEXIST : -EINVAL;
  }

  dout(10) << "setting up watcher" << dendl;
  // 以创建磁盘时的字节数作为容量通知的比较基准。
  watch_ctx = new WNBDWatchCtx(io_ctx, handler, image, initial_image_size);
  // 向镜像注册更新回调，由接口写回撤销所需句柄。
  r = image.update_watch(watch_ctx, &watch_handle);
  // 注册失败时磁盘已启动，返回后需由关闭路径收尾。
  if (r < 0) {
    derr << __func__ << ": update_watch failed with error: "
         << cpp_strerror(r) << dendl;
    return r;
  }

  // Wait for the mapped disk to become available.
  // 启动调度不代表 Windows 已能打开设备，先等待磁盘号可用。
  r = wait_mapped_disk(cfg);
  // 轮询失败时不登记本次映射。
  if (r < 0) {
    return r;
  }

  // We're storing mapping details in the registry even for non-persistent
  // mappings. This allows us to easily retrieve mapping details such
  // as the rbd pool or admin socket path.
  // We're cleaning up the registry entry when the non-persistent mapping
  // gets disconnected or when the ceph service restarts.
  // 将可用设备信息和重建命令写入注册表。
  r = save_config_to_registry(&cfg);
  // 登记失败不启动断开监视线程。
  if (r < 0) {
    return r;
  } else {
    // 完整写入后才允许关闭路径清理临时记录。
    saved_cfg_to_registry = true;
  }

  // 前台由调用者等待，服务模式才会传入断开回调。
  if (disconnect_cbk) {
    // 线程捕获裸指针，等待期间依赖外部持有映射。
    monitor_thread = std::thread([this]{
      // 调度器退出或等待出错都会继续通知服务清理。
      int ret = this->wait();
      // Allow "this" to be destroyed by the disconnect callback.
      // 分离后允许回调在本线程内释放映射的最后一个引用。
      this->monitor_thread.detach();
      dout(5) << "finished waiting for: " << this->cfg.devpath
              << ", ret: " << ret << dendl;
      // 交出设备名和等待结果后不再访问映射成员。
      disconnect_cbk(this->cfg.devpath, ret);
    });
  }

  return 0;
}

// Wait until the image gets disconnected.
// 把等待驱动断开的结果交给前台调用者或监视线程。
int RbdMapping::wait()
{
  // 尚无处理器时没有调度器可等，直接返回成功。
  if (handler) {
    return handler->wait();
  }
  return 0;
}

// 前台对象离开作用域或服务最后一个引用释放时兜底清理。
RbdMapping::~RbdMapping()
{
  dout(10) << __func__ << ": cleaning up rbd mapping: "
           << cfg.devpath << dendl;
  // 已显式关闭的映射也会再次进入关闭路径。
  shutdown();
}

// Wait for the mapped disk to become available.
// 以设备标识等待 Windows 分配磁盘号并允许打开。
int wait_mapped_disk(Config& cfg)
{
  // 同时要求映射存在且能打开，轮询上限由配置秒数换成毫秒。
  DWORD status = WnbdPollDiskNumber(
    cfg.devpath.c_str(),
    TRUE, // ExpectMapped
    TRUE, // TryOpen
    cfg.image_map_timeout * 1000,
    DISK_STATUS_POLLING_INTERVAL_MS,
    (PDWORD) &cfg.disk_number);
  // 驱动错误统一转为负的 EINVAL，原始原因保留在日志。
  if (status) {
    derr << "WNBD disk unavailable, error: "
         << win32_strerror(status) << dendl;
    return -EINVAL;
  }
  dout(0) << "Successfully mapped image: " << cfg.devpath
          << ". Windows disk path: "
          << "\\\\.\\PhysicalDrive" + std::to_string(cfg.disk_number)
          << dendl;
  return 0;
}

// 为服务创建单盘映射，成功启动后再发布到映射表。
int RbdMappingDispatcher::create(Config& cfg)
{
  // 空标识不能用于表查找和后续断开回调。
  if (cfg.devpath.empty()) {
    derr << "missing device identifier" << dendl;
    return -EINVAL;
  }

  // 先拒绝已登记的设备，此次查找不为后续启动预留键。
  if (get_mapping(cfg.devpath)) {
    derr << "already mapped: " << cfg.devpath << dendl;
    return -EEXIST;
  }

  // 停止标志只在启动前检查，不取消已通过检查的创建。
  if (stop_requested) {
    derr << "service stop requested, refusing to create new mapping."
         << dendl;
    return -ESHUTDOWN;
  }

  // 局部强引用覆盖启动阶段，绑定当前调度器接收断开通知。
  auto rbd_mapping = std::make_shared<RbdMapping>(
    cfg, client_cache,
    std::bind(
      &RbdMappingDispatcher::disconnect_cbk,
      this,
      std::placeholders::_1,
      std::placeholders::_2));

  // 耗时的连接与磁盘轮询在映射表锁外进行。
  int r = rbd_mapping.get()->start();
  // 失败时不入表，局部引用释放后由析构清理。
  if (!r) {
    // 只在插入期间排斥并发查找和删除，先前查重与此处并非原子操作。
    std::unique_lock l{map_mutex};
    mappings.insert(std::make_pair(cfg.devpath, rbd_mapping));
  }
  return r;
}

// 在锁内复制强引用，让调用者离开锁后仍能安全持有映射。
std::shared_ptr<RbdMapping> RbdMappingDispatcher::get_mapping(
  std::string& devpath)
{
  // 与成功登记和断开删除共用表锁。
  std::unique_lock l{map_mutex};

  auto mapping_it = mappings.find(devpath);
  // 没有记录时返回空引用，不隐式创建表项。
  if (mapping_it == mappings.end()) {
    // not found
    return std::shared_ptr<RbdMapping>();
  } else {
    return mapping_it->second;
  }
}

// 监视线程结束等待后按设备标识回收服务映射。
void RbdMappingDispatcher::disconnect_cbk(std::string devpath, int ret)
{
  dout(10) << "RbdMappingDispatcher: cleaning up stopped mapping" << dendl;
  // 等待错误只供记录，不能阻止释放现有资源。
  if (ret) {
    derr << "rbd mapping wait error: " << ret
         << ", allowing cleanup to proceed"
         << dendl;
  }

  // 重新查表并持有局部引用，未找到时本次通知不做清理。
  auto mapping = get_mapping(devpath);
  if (mapping) {
    // This step can be fairly time consuming, especially when
    // cumulated. For this reason, we'll ensure that multiple mappings
    // can be cleaned up simultaneously.
    // 查表锁已释放，其他磁盘可以同时执行耗时的关闭。
    mapping->shutdown();

    // 关闭完成后才持锁删键，停止路径据此观察剩余数量。
    std::unique_lock l{map_mutex};
    mappings.erase(devpath);
  }
}

// 并行请求驱动移除磁盘，再等待断开回调把映射表清空。
int RbdMappingDispatcher::stop(
  bool hard_disconnect,
  int soft_disconnect_timeout,
  int worker_count)
{
  // 先通知创建路径拒绝新请求，再收集本轮要移除的设备。
  stop_requested = true;

  // Although not generally recommended, soft_disconnect_timeout can be 0,
  // which means infinite timeout.
  // 允许零秒预算，但下面剩余时间为零时会选择强制移除。
  ceph_assert(soft_disconnect_timeout >= 0);
  // 至少需要一个线程执行投递的移除任务。
  ceph_assert(worker_count > 0);

  // 多个任务只写同一个失败码，主线程在汇合后检查。
  std::atomic<int> err = 0;

  // 用指定线程数限制并发发给驱动的移除请求。
  boost::asio::thread_pool pool(worker_count);
  LARGE_INTEGER start_t, counter_freq;
  // 为整批设备记录共同的计时频率和起点。
  QueryPerformanceFrequency(&counter_freq);
  QueryPerformanceCounter(&start_t);

  // We're initiating the disk removal through libwnbd, which uses PNP
  // to notify the storage stack that the disk is going to be removed
  // and waits for pending operations to complete.
  //
  // Once ready, the WNBD driver notifies rbd-wnbd that the disk has been
  // disconnected.
  // 锁内复制设备名，避免任务运行期间表被断开回调修改。
  auto mapped_devpaths = get_mapped_devpaths();
  // 每个设备单独排队，按值捕获名称和计时参数。
  for (const auto& devpath: mapped_devpaths) {
    boost::asio::post(pool,
      [devpath, start_t, counter_freq, soft_disconnect_timeout,
       hard_disconnect, &err]()
      {
        LARGE_INTEGER curr_t, elapsed_ms;
        // 任务实际开始时把等待和排队消耗的计数换算为毫秒。
        QueryPerformanceCounter(&curr_t);
        elapsed_ms.QuadPart = curr_t.QuadPart - start_t.QuadPart;
        elapsed_ms.QuadPart *= 1000;
        elapsed_ms.QuadPart /= counter_freq.QuadPart;

        // 从总秒数换算出的预算中扣掉已用时间，下限为零。
        int64_t time_left_ms = std::max(
          (int64_t)0,
          soft_disconnect_timeout * 1000 - elapsed_ms.QuadPart);

        dout(1) << "Removing mapping: " << devpath
                << ". Timeout: " << time_left_ms
                << "ms. Hard disconnect: " << hard_disconnect
                << dendl;

        WNBD_REMOVE_OPTIONS remove_options = {0};
        // 指定强制模式或已无剩余预算时直接强制移除。
        remove_options.Flags.HardRemove = hard_disconnect || !time_left_ms;
        // 服务停止总允许软移除失败后回退到强制移除。
        remove_options.Flags.HardRemoveFallback = true;
        // 将剩余预算和固定重试间隔都按毫秒交给驱动。
        remove_options.SoftRemoveTimeoutMs = time_left_ms;
        remove_options.SoftRemoveRetryIntervalMs = SOFT_REMOVE_RETRY_INTERVAL * 1000;

        // This is asynchronous, it may take a few seconds for the disk to be
        // removed. We'll perform the wait outside the loop to speed up the
        // process.
        // 按实例名发起移除，服务侧资源由断开回调另行清理。
        int r = WnbdRemoveEx(devpath.c_str(), &remove_options);
        // 设备已消失视为达到目标，其他失败记账但不取消同批任务。
        if (r && r != ERROR_FILE_NOT_FOUND) {
          err = -EINVAL;
          derr << "Could not initiate mapping removal: " << devpath
               << ". Error: " << win32_strerror(r) << dendl;
        } else {
          dout(1) << "Successfully initiated mapping removal: " << devpath << dendl;
        }
      });
  }
  // 等待所有移除调用返回，确保任务不再引用局部错误变量。
  pool.join();

  // 发起阶段有错误就提前返回，不再等待表清空。
  if (err) {
    derr << "Could not initiate removal of all mappings. Error: " << err << dendl;
    return err;
  }

  // Wait for the cleanup to complete on the rbd-wnbd service side.
  // 另给断开回调十秒清理时间，与软移除预算分开计算。
  return wait_for_mappings_removal(10000);
}

// 生成当前映射键的副本，供批量移除在锁外使用。
std::vector<std::string> RbdMappingDispatcher::get_mapped_devpaths() {
  std::vector<std::string> out;
  // 复制期间禁止并发插入和擦除使遍历结果变化。
  std::unique_lock l{map_mutex};

  // 仅带走设备名，不因快照延长映射对象寿命。
  for (auto it = mappings.begin(); it != mappings.end(); it++) {
    out.push_back(it->first);
  }

  return out;
}

// 返回当前仍登记的映射数，包括正在关闭但尚未删键的设备。
int RbdMappingDispatcher::get_mappings_count() {
  // 与回调删键共用锁，返回后数量仍可变化。
  std::unique_lock l{map_mutex};
  return mappings.size();
}

// 以映射表清空为服务侧完成条件，超时不强制删表。
int RbdMappingDispatcher::wait_for_mappings_removal(int timeout_ms) {
  LARGE_INTEGER start_t, counter_freq;
  // 用高精度计数器记录本次清理等待的独立起点。
  QueryPerformanceFrequency(&counter_freq);
  QueryPerformanceCounter(&start_t);

  int time_left_ms = timeout_ms;
  // 先读取一次数量，已清空时无需休眠。
  int mappings_count = get_mappings_count();

  // 还有记录且预算未耗尽才进入下一轮。
  while (mappings_count && time_left_ms > 0) {
    dout(1) << "Waiting for " << mappings_count << " mapping(s) to be removed. "
            << "Time left: " << time_left_ms << "ms." << dendl;
    // 休眠时不持表锁，固定两秒间隔可能超过剩余预算。
    Sleep(2000);

    LARGE_INTEGER curr_t, elapsed_ms;
    // 每轮按实际经过的计数换算毫秒，包含调度延迟。
    QueryPerformanceCounter(&curr_t);
    elapsed_ms.QuadPart = curr_t.QuadPart - start_t.QuadPart;
    elapsed_ms.QuadPart *= 1000;
    elapsed_ms.QuadPart /= counter_freq.QuadPart;

    // 从原始预算重算剩余时间，再取锁检查回调清理进度。
    time_left_ms = timeout_ms - elapsed_ms.QuadPart;
    mappings_count = get_mappings_count();
  }

  // 最后一次检查仍有记录才报告超时。
  if (mappings_count) {
    derr << "Timed out waiting for disk mappings to be removed. "
         << "Remaining mapping(s): " << mappings_count << dendl;
    return -ETIMEDOUT;
  } else {
    dout(1) << "Successfully removed all mappings." << dendl;
  }

  return 0;
}
