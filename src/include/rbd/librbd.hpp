// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2011 New Dream Network
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.	See file COPYING.
 *
 */

#ifndef __LIBRBD_HPP
#define __LIBRBD_HPP

#include <string>
#include <list>
#include <map>
#include <vector>
#include "../rados/buffer.h"
#include "../rados/librados.hpp"
#include "librbd.h"

#if __GNUC__ >= 4
  #pragma GCC diagnostic push
  #pragma GCC diagnostic ignored "-Wdeprecated-declarations"
#endif

namespace librbd {

  // 打开镜像时由池上下文选定元数据池和命名空间。
  using librados::IoCtx;

  // 打开后的读写上下文归 Image 管理。
  class Image;
  // 创建与克隆通过此选项集传递布局参数。
  class ImageOptions;
  class PoolStats;
  // 内部指针关联当前视图、数据池及两级调度器。
  typedef void *image_ctx_t;
  // 回调拿到的是公开的完成对象指针，可据此查询本次操作。
  typedef void *completion_t;
  // 第二个参数原样传回注册回调时保存的用户上下文。
  typedef void (*callback_t)(completion_t cb, void *arg);

  // 目录查询同时返回镜像编号和当前名称。
  typedef struct {
    // 可传给按编号打开的重载，改名不改变该标识。
    std::string id;
    // 名称在当前池和命名空间内解析。
    std::string name;
  } image_spec_t;

  // 关联镜像描述包含跨池定位父镜像所需的完整信息。
  typedef struct {
    // 元数据池编号用于区分不同池中的同名镜像。
    int64_t pool_id;
    // 按名称创建父镜像访问上下文时使用此池名。
    std::string pool_name;
    // 关联镜像目录还受池内命名空间限定。
    std::string pool_namespace;
    // 用编号识别改名前后的同一镜像。
    std::string image_id;
    // 查询时解析出的名称可能随后被修改。
    std::string image_name;
    // 目标已移入回收站时，按普通目录名打开可能失败。
    bool trash;
  } linked_image_spec_t;

  // 与 C 接口共用快照命名空间编号。
  typedef rbd_snap_namespace_type_t snap_namespace_type_t;

  // 父镜像和此快照描述共同确定克隆继承的版本。
  typedef struct {
    // 快照编号可用于绕过名称查询直接选取视图。
    uint64_t id;
    // 区分同名但用途不同的快照。
    snap_namespace_type_t namespace_type;
    // 在所属命名空间内解释快照名称。
    std::string name;
  } snap_spec_t;

  // 每项记录一个快照视图及其当时的容量。
  typedef struct {
    // 供按编号选取快照或查询差异起点使用。
    uint64_t id;
    // 历史容量以字节计，调整镜像头部大小不会同步改变此值。
    uint64_t size;
    // 名称由结果字符串持有，无需调用 C 接口的列表清理函数。
    std::string name;
  } snap_info_t;

  typedef struct {
    int64_t group_pool;
    std::string group_name;
    std::string group_snap_name;
  } snap_group_namespace_t;

  typedef struct {
    snap_namespace_type_t original_namespace_type;
    std::string original_name;
  } snap_trash_namespace_t;

  typedef rbd_snap_mirror_state_t snap_mirror_state_t;

  typedef struct {
    snap_mirror_state_t state;
    std::set<std::string> mirror_peer_uuids;
    bool complete;
    std::string primary_mirror_uuid;
    uint64_t primary_snap_id;
    uint64_t last_copied_object_number;
  } snap_mirror_namespace_t;

  typedef struct {
    std::string client;
    std::string cookie;
    std::string address;
  } locker_t;

  typedef rbd_mirror_peer_direction_t mirror_peer_direction_t;

  typedef struct {
    std::string uuid;
    std::string cluster_name;
    std::string client_name;
  } mirror_peer_t CEPH_RBD_DEPRECATED;

  typedef struct {
    std::string uuid;
    mirror_peer_direction_t direction;
    std::string site_name;
    std::string mirror_uuid;
    std::string client_name;
    time_t last_seen;
  } mirror_peer_site_t;

  typedef rbd_mirror_image_mode_t mirror_image_mode_t;
  typedef rbd_mirror_image_state_t mirror_image_state_t;

  typedef struct {
    std::string global_id;
    mirror_image_state_t state;
    bool primary;
  } mirror_image_info_t;

  typedef rbd_mirror_image_status_state_t mirror_image_status_state_t;

  typedef struct {
    std::string name;
    mirror_image_info_t info;
    mirror_image_status_state_t state;
    std::string description;
    time_t last_update;
    bool up;
  } mirror_image_status_t CEPH_RBD_DEPRECATED;

  typedef struct {
    std::string mirror_uuid;
    mirror_image_status_state_t state;
    std::string description;
    time_t last_update;
    bool up;
  } mirror_image_site_status_t;

  typedef struct {
    std::string name;
    mirror_image_info_t info;
    std::vector<mirror_image_site_status_t> site_statuses;
  } mirror_image_global_status_t;

  typedef rbd_group_image_state_t group_image_state_t;

  typedef struct {
    std::string name;
    int64_t pool;
    group_image_state_t state;
  } group_image_info_t;

  typedef struct {
    std::string name;
    int64_t pool;
  } group_info_t;

  typedef rbd_group_snap_state_t group_snap_state_t;
  typedef rbd_group_snap_namespace_type_t group_snap_namespace_type_t;

  typedef struct {
    std::string image_name;
    int64_t pool_id;
    uint64_t snap_id;
  } group_image_snap_info_t;

  typedef struct {
    std::string name;
    group_snap_state_t state;
  } group_snap_info_t;

  typedef struct {
    std::string id;
    std::string name;
    std::string image_snap_name;
    group_snap_state_t state;
    group_snap_namespace_type_t namespace_type;
    std::vector<group_image_snap_info_t> image_snaps;
  } group_snap_info2_t;

  // 复用 C 结构中的数据区字节数、对象容量和对象数量。
  typedef rbd_image_info_t image_info_t;

  // 调整镜像大小或重建映射时通过此接口上报进度。
  class CEPH_RBD_API ProgressContext
  {
  public:
    // 允许通过基类指针销毁具体的进度接收者。
    virtual ~ProgressContext();
    // 每次上报传递当前进度和总量，具体单位取决于发起操作。
    virtual int update_progress(uint64_t offset, uint64_t total) = 0;
  };

  typedef struct {
    std::string id;
    std::string name;
    rbd_trash_image_source_t source;
    time_t deletion_time;
    time_t deferment_end_time;
  } trash_image_info_t;

  typedef struct {
    std::string pool_name;
    std::string image_name;
    std::string image_id;
    bool trash;
  } child_info_t;

  typedef struct {
    std::string addr;
    int64_t id;
    uint64_t cookie;
  } image_watcher_t;

  typedef rbd_image_migration_state_t image_migration_state_t;

  typedef struct {
    int64_t source_pool_id;
    std::string source_pool_namespace;
    std::string source_image_name;
    std::string source_image_id;
    int64_t dest_pool_id;
    std::string dest_pool_namespace;
    std::string dest_image_name;
    std::string dest_image_id;
    image_migration_state_t state;
    std::string state_description;
  } image_migration_status_t;

  typedef rbd_config_source_t config_source_t;

  typedef struct {
    std::string name;
    std::string value;
    config_source_t source;
  } config_option_t;

  typedef rbd_encryption_format_t encryption_format_t;
  typedef rbd_encryption_algorithm_t encryption_algorithm_t;
  typedef rbd_encryption_options_t encryption_options_t;
  typedef rbd_encryption_spec_t encryption_spec_t;

  typedef struct {
    encryption_algorithm_t alg;
    std::string passphrase;
  } encryption_luks1_format_options_t;

  typedef struct {
    encryption_algorithm_t alg;
    std::string passphrase;
  } encryption_luks2_format_options_t;

  typedef struct {
    std::string passphrase;
  } encryption_luks_format_options_t;

// 提供创建和打开入口，成功打开后由 Image 接受数据请求。
class CEPH_RBD_API RBD
{
public:
  // 构造时无需绑定存储池，调用打开接口时再传入池上下文。
  RBD();
  // 销毁入口对象不会代替 Image 关闭已打开的镜像。
  ~RBD();

  // 每个异步操作使用一个独立完成对象，用户回调可在完成标志置位前读取结果。
  // This must be dynamically allocated with new, and
  // must be released with release().
  // Do not use delete.
  struct AioCompletion {
    // 指向内部引用计数对象，镜像请求和对象子请求在其中汇总结果。
    void *pc;
    // 保存回调和用户参数，传入空回调时仍可主动等待。
    AioCompletion(void *cb_arg, callback_t complete_cb);
    // 查询回调是否已返回且完成标志已发布。
    bool is_complete();
    // 等待完成标志后返回零，不能在本次回调内等待自身。
    int wait_for_complete();
    // 读取实际操作结果，读成功返回字节数，失败时记录的错误覆盖已累计长度。
    ssize_t get_return_value();
    // 返回构造时保存的指针，由调用方管理其指向的数据。
    void *get_arg();
    // 放下内部引用并销毁当前外层对象，此后不能再次访问或释放。
    void release();
  };

  void version(int *major, int *minor, int *extra);

  // 按名称打开头部，复用已打开的 Image 时先关闭原上下文。
  int open(IoCtx& io_ctx, Image& image, const char *name);
  // 指定快照后读请求使用该历史视图，写请求会被拒绝。
  int open(IoCtx& io_ctx, Image& image, const char *name, const char *snapname);
  // 用镜像编号打开头部，不依赖当前目录名。
  int open_by_id(IoCtx& io_ctx, Image& image, const char *id);
  // 按编号定位镜像再选择快照，打开失败后原上下文也已关闭。
  int open_by_id(IoCtx& io_ctx, Image& image, const char *id, const char *snapname);
  // 保持输出对象存活到完成，已有上下文时由关闭回调继续打开。
  int aio_open(IoCtx& io_ctx, Image& image, const char *name,
	       const char *snapname, RBD::AioCompletion *c);
  // 按编号异步打开，完成结果成功后才能经由 image 发起读写。
  int aio_open_by_id(IoCtx& io_ctx, Image& image, const char *id,
	             const char *snapname, RBD::AioCompletion *c);
  // see librbd.h
  // 只读方式跳过头对象监听，选择头部也不会取得写权限。
  int open_read_only(IoCtx& io_ctx, Image& image, const char *name,
		     const char *snapname);
  // 按编号定位只读镜像，快照名决定读取版本。
  int open_by_id_read_only(IoCtx& io_ctx, Image& image, const char *id,
                           const char *snapname);
  // 只读打开虽跳过头对象监听，仍须等元数据读取完成后再使用镜像。
  int aio_open_read_only(IoCtx& io_ctx, Image& image, const char *name,
			 const char *snapname, RBD::AioCompletion *c);
  // 使用编号发起只读打开，失败由完成对象报告。
  int aio_open_by_id_read_only(IoCtx& io_ctx, Image& image, const char *id,
                               const char *snapname, RBD::AioCompletion *c);
  // 把已知特性位展开为逗号分隔的名称，剩余未知位会导致 -EINVAL。
  int features_to_string(uint64_t features, std::string *str_features);
  // 解析数字或名称列表，空白字符串采用默认特性，出错时输出可能已被部分填充。
  int features_from_string(const std::string str_features, uint64_t *features);

  int list(IoCtx& io_ctx, std::vector<std::string>& names)
    CEPH_RBD_DEPRECATED;
  // 取得目录项后可按稳定编号打开，避免将改名前的名称当作当前身份。
  int list2(IoCtx& io_ctx, std::vector<image_spec_t>* images);

  // 容量以字节计，传入零指数时采用默认对象大小并回填指数。
  int create(IoCtx& io_ctx, const char *name, uint64_t size, int *order);
  // 使用第二版格式创建，显式特性还需满足锁和对象映射等依赖。
  int create2(IoCtx& io_ctx, const char *name, uint64_t size,
	      uint64_t features, int *order);
  // 通过条带单元字节数和轮转对象数指定连续数据如何分布。
  int create3(IoCtx& io_ctx, const char *name, uint64_t size,
	      uint64_t features, int *order,
	      uint64_t stripe_unit, uint64_t stripe_count);
  // 用选项集一并传递对象指数、条带布局、数据池和特性。
  int create4(IoCtx& io_ctx, const char *name, uint64_t size,
	      ImageOptions& opts);
  // 从父快照建立子镜像，尚未覆盖的重叠数据可由父端提供。
  int clone(IoCtx& p_ioctx, const char *p_name, const char *p_snapname,
	       IoCtx& c_ioctx, const char *c_name, uint64_t features,
	       int *c_order);
  // 显式设置子镜像布局，父端回读需要按镜像偏移重新映射。
  int clone2(IoCtx& p_ioctx, const char *p_name, const char *p_snapname,
	     IoCtx& c_ioctx, const char *c_name, uint64_t features,
	     int *c_order, uint64_t stripe_unit, int stripe_count);
  // 按名称指定父快照，用选项集配置子镜像。
  int clone3(IoCtx& p_ioctx, const char *p_name, const char *p_snapname,
	     IoCtx& c_ioctx, const char *c_name, ImageOptions& opts);
  // 通过快照编号固定克隆源版本，子镜像可放入不同池。
  int clone4(IoCtx& p_ioctx, const char *p_name, uint64_t p_snap_id,
	     IoCtx& c_ioctx, const char *c_name, ImageOptions& opts);
  int remove(IoCtx& io_ctx, const char *name);
  int remove_with_progress(IoCtx& io_ctx, const char *name, ProgressContext& pctx);
  int rename(IoCtx& src_io_ctx, const char *srcname, const char *destname);

  int trash_move(IoCtx &io_ctx, const char *name, uint64_t delay);
  int trash_get(IoCtx &io_ctx, const char *id, trash_image_info_t *info);
  int trash_list(IoCtx &io_ctx, std::vector<trash_image_info_t> &entries);
  int trash_purge(IoCtx &io_ctx, time_t expire_ts, float threshold);
  int trash_purge_with_progress(IoCtx &io_ctx, time_t expire_ts, float threshold,
                                ProgressContext &pctx);
  int trash_remove(IoCtx &io_ctx, const char *image_id, bool force);
  int trash_remove_with_progress(IoCtx &io_ctx, const char *image_id,
                                 bool force, ProgressContext &pctx);
  int trash_restore(IoCtx &io_ctx, const char *id, const char *name);

  // Migration
  int migration_prepare(IoCtx& io_ctx, const char *image_name,
                        IoCtx& dest_io_ctx, const char *dest_image_name,
                        ImageOptions& opts);
  int migration_prepare_import(const char *source_spec, IoCtx& dest_io_ctx,
                               const char *dest_image_name, ImageOptions& opts);
  int migration_execute(IoCtx& io_ctx, const char *image_name);
  int migration_execute_with_progress(IoCtx& io_ctx, const char *image_name,
                                      ProgressContext &prog_ctx);
  int migration_abort(IoCtx& io_ctx, const char *image_name);
  int migration_abort_with_progress(IoCtx& io_ctx, const char *image_name,
                                    ProgressContext &prog_ctx);
  int migration_commit(IoCtx& io_ctx, const char *image_name);
  int migration_commit_with_progress(IoCtx& io_ctx, const char *image_name,
                                     ProgressContext &prog_ctx);
  int migration_status(IoCtx& io_ctx, const char *image_name,
                       image_migration_status_t *status, size_t status_size);

  // RBD pool mirroring support functions
  int mirror_site_name_get(librados::Rados& rados, std::string* site_name);
  int mirror_site_name_set(librados::Rados& rados,
                           const std::string& site_name);

  int mirror_mode_get(IoCtx& io_ctx, rbd_mirror_mode_t *mirror_mode);
  int mirror_mode_set(IoCtx& io_ctx, rbd_mirror_mode_t mirror_mode);

  int mirror_remote_namespace_get(IoCtx& io_ctx,
                                  std::string* remote_namespace);

  /**
   * The value can be set only if mirroring on io_ctx is disabled. The
   * previously set value will be automatically reset to io_ctx's namespace when
   * mirroring on io_ctx is disabled.
   */
  int mirror_remote_namespace_set(IoCtx& io_ctx,
                                  const std::string& remote_namespace);
  int mirror_uuid_get(IoCtx& io_ctx, std::string* mirror_uuid);

  int mirror_peer_bootstrap_create(IoCtx& io_ctx, std::string* token);
  int mirror_peer_bootstrap_import(IoCtx& io_ctx,
                                   mirror_peer_direction_t direction,
                                   const std::string &token);

  int mirror_peer_site_add(IoCtx& io_ctx, std::string *uuid,
                           mirror_peer_direction_t direction,
                           const std::string &site_name,
                           const std::string &client_name);
  int mirror_peer_site_set_name(IoCtx& io_ctx, const std::string& uuid,
                                const std::string &site_name);
  int mirror_peer_site_set_client_name(IoCtx& io_ctx, const std::string& uuid,
                                       const std::string &client_name);
  int mirror_peer_site_set_direction(IoCtx& io_ctx, const std::string& uuid,
                                     mirror_peer_direction_t direction);
  int mirror_peer_site_remove(IoCtx& io_ctx, const std::string& uuid);
  int mirror_peer_site_list(IoCtx& io_ctx,
                            std::vector<mirror_peer_site_t> *peers);
  int mirror_peer_site_get_attributes(
      IoCtx& io_ctx, const std::string &uuid,
      std::map<std::string, std::string> *key_vals);
  int mirror_peer_site_set_attributes(
      IoCtx& io_ctx, const std::string &uuid,
      const std::map<std::string, std::string>& key_vals);

  int mirror_image_global_status_list(
      IoCtx& io_ctx, const std::string &start_id, size_t max,
      std::map<std::string, mirror_image_global_status_t> *images);
  int mirror_image_status_summary(IoCtx& io_ctx,
      std::map<mirror_image_status_state_t, int> *states);
  int mirror_image_instance_id_list(IoCtx& io_ctx, const std::string &start_id,
      size_t max, std::map<std::string, std::string> *sevice_ids);
  int mirror_image_info_list(IoCtx& io_ctx, mirror_image_mode_t *mode_filter,
      const std::string &start_id, size_t max,
      std::map<std::string, std::pair<mirror_image_mode_t,
                                      mirror_image_info_t>> *entries);

  /// mirror_peer_ commands are deprecated to mirror_peer_site_ equivalents
  int mirror_peer_add(IoCtx& io_ctx, std::string *uuid,
                      const std::string &cluster_name,
                      const std::string &client_name)
    CEPH_RBD_DEPRECATED;
  int mirror_peer_remove(IoCtx& io_ctx, const std::string &uuid)
    CEPH_RBD_DEPRECATED;
  int mirror_peer_list(IoCtx& io_ctx, std::vector<mirror_peer_t> *peers)
    CEPH_RBD_DEPRECATED;
  int mirror_peer_set_client(IoCtx& io_ctx, const std::string &uuid,
                             const std::string &client_name)
    CEPH_RBD_DEPRECATED;
  int mirror_peer_set_cluster(IoCtx& io_ctx, const std::string &uuid,
                              const std::string &cluster_name)
    CEPH_RBD_DEPRECATED;
  int mirror_peer_get_attributes(
      IoCtx& io_ctx, const std::string &uuid,
      std::map<std::string, std::string> *key_vals)
    CEPH_RBD_DEPRECATED;
  int mirror_peer_set_attributes(
      IoCtx& io_ctx, const std::string &uuid,
      const std::map<std::string, std::string>& key_vals)
    CEPH_RBD_DEPRECATED;

  /// mirror_image_status_list command is deprecated to
  /// mirror_image_global_status_list

  int mirror_image_status_list(
      IoCtx& io_ctx, const std::string &start_id, size_t max,
      std::map<std::string, mirror_image_status_t> *images)
    CEPH_RBD_DEPRECATED;

  // RBD groups support functions
  int group_create(IoCtx& io_ctx, const char *group_name);
  int group_remove(IoCtx& io_ctx, const char *group_name);
  int group_list(IoCtx& io_ctx, std::vector<std::string> *names);
  int group_get_id(IoCtx& io_ctx, const char *group_name,
                   std::string *group_id);
  int group_rename(IoCtx& io_ctx, const char *src_group_name,
                   const char *dest_group_name);

  int group_image_add(IoCtx& io_ctx, const char *group_name,
		      IoCtx& image_io_ctx, const char *image_name);
  int group_image_remove(IoCtx& io_ctx, const char *group_name,
			 IoCtx& image_io_ctx, const char *image_name);
  int group_image_remove_by_id(IoCtx& io_ctx, const char *group_name,
                               IoCtx& image_io_ctx, const char *image_id);
  int group_image_list(IoCtx& io_ctx, const char *group_name,
                       std::vector<group_image_info_t> *images,
                       size_t group_image_info_size);

  int group_snap_create(IoCtx& io_ctx, const char *group_name,
			const char *snap_name);
  int group_snap_create2(IoCtx& io_ctx, const char *group_name,
                         const char *snap_name, uint32_t flags);
  int group_snap_remove(IoCtx& io_ctx, const char *group_name,
			const char *snap_name);
  int group_snap_rename(IoCtx& group_ioctx, const char *group_name,
                        const char *old_snap_name, const char *new_snap_name);
  int group_snap_list(IoCtx& group_ioctx, const char *group_name,
                      std::vector<group_snap_info_t> *snaps,
                      size_t group_snap_info_size);
  int group_snap_list2(IoCtx& group_ioctx, const char *group_name,
                       std::vector<group_snap_info2_t> *snaps);
  int group_snap_get_info(IoCtx& group_ioctx, const char *group_name,
                          const char *snap_name,
                          group_snap_info2_t *group_snap);
  int group_snap_rollback(IoCtx& io_ctx, const char *group_name,
                          const char *snap_name);
  int group_snap_rollback_with_progress(IoCtx& io_ctx, const char *group_name,
                                        const char *snap_name,
                                        ProgressContext& pctx);

  int namespace_create(IoCtx& ioctx, const char *namespace_name);
  int namespace_remove(IoCtx& ioctx, const char *namespace_name);
  int namespace_list(IoCtx& io_ctx, std::vector<std::string>* namespace_names);
  int namespace_exists(IoCtx& io_ctx, const char *namespace_name, bool *exists);

  int pool_init(IoCtx& io_ctx, bool force);
  int pool_stats_get(IoCtx& io_ctx, PoolStats *pool_stats);

  int pool_metadata_get(IoCtx &io_ctx, const std::string &key,
                        std::string *value);
  int pool_metadata_set(IoCtx &io_ctx, const std::string &key,
                        const std::string &value);
  int pool_metadata_remove(IoCtx &io_ctx, const std::string &key);
  int pool_metadata_list(IoCtx &io_ctx, const std::string &start, uint64_t max,
                         std::map<std::string, ceph::bufferlist> *pairs);

  int config_list(IoCtx& io_ctx, std::vector<config_option_t> *options);

private:
  /* We don't allow assignment or copying */
  RBD(const RBD& rhs);
  const RBD& operator=(const RBD& rhs);
};

// 封装创建参数，区分未设置和显式为零的选项。
class CEPH_RBD_API ImageOptions {
public:
  // 构造空选项表，创建路径按需补入默认值。
  ImageOptions();
  // 从 C 句柄构造时共享底层选项表，修改对原句柄可见。
  ImageOptions(rbd_image_options_t opts);
  // 从另一 C++ 对象复制时逐项取值，新表可以独立修改。
  ImageOptions(const ImageOptions &imgopts);
  // 释放本实例持有的引用，共享表仍可由其他句柄使用。
  ~ImageOptions();

  // 为数据池等字符串键赋值，整数键会触发 -EINVAL。
  int set(int optname, const std::string& optval);
  // 用整数保存特性掩码或布局参数，重复设置覆盖旧值。
  int set(int optname, uint64_t optval);
  // 读取字符串选项，已知键未设置时返回 -ENOENT。
  int get(int optname, std::string* optval) const;
  // 读取整数选项，类型错误与未设置分别返回 -EINVAL 和 -ENOENT。
  int get(int optname, uint64_t* optval) const;
  // 通过输出参数判断键是否存在，未知选项号会返回错误。
  int is_set(int optname, bool* is_set);
  // 删除单个已设置的键，使后续创建可以重新采用默认值。
  int unset(int optname);
  // 清空底层表，共享同一表的句柄也会观察到变化。
  void clear();
  // 判断是否连一个显式选项都没有。
  bool empty() const;

private:
  friend class RBD;
  friend class Image;

  // 保存指向选项表的引用句柄，供创建和克隆接口读取。
  rbd_image_options_t opts;
};

class CEPH_RBD_API PoolStats {
public:
  PoolStats();
  ~PoolStats();

  PoolStats(const PoolStats&) = delete;
  PoolStats& operator=(const PoolStats&) = delete;

  int add(rbd_pool_stat_option_t option, uint64_t* opt_val);

private:
  friend class RBD;

  rbd_pool_stats_t pool_stats;
};

class CEPH_RBD_API UpdateWatchCtx {
public:
  virtual ~UpdateWatchCtx() {}
  /**
   * Callback activated when we receive a notify event.
   */
  virtual void handle_notify() = 0;
};

class CEPH_RBD_API QuiesceWatchCtx {
public:
  virtual ~QuiesceWatchCtx() {}
  /**
   * Callback activated when we want to quiesce.
   */
  virtual void handle_quiesce() = 0;

  /**
   * Callback activated when we want to unquiesce.
   */
  virtual void handle_unquiesce() = 0;
};

// 每个实例管理一个打开的镜像上下文，读写都使用该上下文当前选定的视图。
class CEPH_RBD_API Image
{
public:
  // 初始上下文为空，须先由 RBD 打开再提交数据请求。
  Image();
  // 析构时自动关闭，若需检查关闭错误应事先显式调用 close。
  ~Image();

  // 禁止复制以免两个实例各自关闭同一上下文。
  // non-copyable
  Image(const Image& rhs) = delete;
  Image& operator=(const Image& rhs) = delete;

  // moveable
  // 接管源上下文并将源实例置空。
  Image(Image&& rhs) noexcept;
  // 通过临时对象接管旧上下文，交换后由临时对象负责关闭。
  Image& operator=(Image&& rhs) noexcept;

  // 先清空成员再等待关闭，已为空时直接返回零。
  int close();
  // 递交关闭前即解除上下文绑定，空实例直接返回 -EINVAL 且不会触发回调。
  int aio_close(RBD::AioCompletion *c);

  // 按字节设置新容量，此重载允许缩小。
  int resize(uint64_t size);
  // 将 allow_shrink 置为假可防止缩容，同时由进度对象接收更新。
  int resize2(uint64_t size, bool allow_shrink, ProgressContext& pctx);
  // 带进度的旧重载同样允许缩小镜像。
  int resize_with_progress(uint64_t size, ProgressContext& pctx);
  // 返回当前逻辑大小和布局所需对象数，稀疏区也计入逻辑范围。
  int stat(image_info_t &info, size_t infosize);
  // 查询当前目录名，名称可能因重命名而变化。
  int get_name(std::string *name);
  // 取得可用于按编号重新打开的镜像标识。
  int get_id(std::string *id);
  // 对象名还要在此前缀基础上编码对象编号。
  std::string get_block_name_prefix();
  // 查询实际数据池，启用独立数据池时可能与打开所用的池不同。
  int64_t get_data_pool_id();
  int parent_info(std::string *parent_poolname, std::string *parent_name,
		  std::string *parent_snapname)
      CEPH_RBD_DEPRECATED;
  int parent_info2(std::string *parent_poolname, std::string *parent_name,
                   std::string *parent_id, std::string *parent_snapname)
      CEPH_RBD_DEPRECATED;
  // 同时取得父端所在位置和子镜像继承的快照版本。
  int get_parent(linked_image_spec_t *parent_image, snap_spec_t *parent_snap);

  int get_migration_source_spec(std::string* source_spec);

  // 判断是否为不支持动态特性更新的旧格式。
  int old_format(uint8_t *old);
  // 刷新后在共享锁下读取当前视图的数据区字节数。
  int size(uint64_t *size);
  int get_group(group_info_t *group_info, size_t group_info_size);
  // 获取持久化特性，内存缓存策略另由打开时的配置选择。
  int features(uint64_t *features);
  // 为真时开启指定特性，为假时关闭，内部维护的角色和缓存状态禁止手动切换。
  int update_features(uint64_t features, bool enabled);
  // 取得克隆、组等管理操作使用的独立特性掩码。
  int get_op_features(uint64_t *op_features);
  // 返回与父快照重叠的字节数，限制父端补读范围。
  int overlap(uint64_t *overlap);
  // 查看当前视图的对象映射和快速差异记录是否已失效。
  int get_flags(uint64_t *flags);
  // 在提交异步操作前登记通知描述符，重复登记有效描述符返回 -EINVAL。
  int set_image_notification(int fd, int type);

  /* exclusive lock feature */
  // 通过存储端检查头对象锁，返回零时仍须看输出布尔值。
  int is_exclusive_lock_owner(bool *is_owner);
  // 选择标准或短期独占策略，等待期间释放所有权锁，返回前重新核实持有状态。
  int lock_acquire(rbd_lock_mode_t lock_mode);
  // 本端未持有独占锁时返回 -EINVAL，成功须等释放流程结束。
  int lock_release();
  // 返回独占锁持有者的地址，查无持有者时返回 -ENOENT。
  int lock_get_owners(rbd_lock_mode_t *lock_mode,
                      std::list<std::string> *lock_owners);
  // 再次核对持有者地址，已换人时返回 -EBUSY 以免误破新锁。
  int lock_break(rbd_lock_mode_t lock_mode, const std::string &lock_owner);

  /* object map feature */
  // 重建对象状态索引，并经进度对象报告处理进度。
  int rebuild_object_map(ProgressContext &prog_ctx);

  int check_object_map(ProgressContext &prog_ctx);

  int copy(IoCtx& dest_io_ctx, const char *destname);
  int copy2(Image& dest);
  int copy3(IoCtx& dest_io_ctx, const char *destname, ImageOptions& opts);
  int copy4(IoCtx& dest_io_ctx, const char *destname, ImageOptions& opts,
	    size_t sparse_size);
  int copy_with_progress(IoCtx& dest_io_ctx, const char *destname,
			 ProgressContext &prog_ctx);
  int copy_with_progress2(Image& dest, ProgressContext &prog_ctx);
  int copy_with_progress3(IoCtx& dest_io_ctx, const char *destname,
			  ImageOptions& opts, ProgressContext &prog_ctx);
  int copy_with_progress4(IoCtx& dest_io_ctx, const char *destname,
			  ImageOptions& opts, ProgressContext &prog_ctx,
			  size_t sparse_size);

  /* deep copy */
  int deep_copy(IoCtx& dest_io_ctx, const char *destname, ImageOptions& opts);
  int deep_copy_with_progress(IoCtx& dest_io_ctx, const char *destname,
                              ImageOptions& opts, ProgressContext &prog_ctx);

  /* encryption */
  int encryption_format(encryption_format_t format, encryption_options_t opts,
                        size_t opts_size);
  int encryption_load(encryption_format_t format, encryption_options_t opts,
                      size_t opts_size);
  int encryption_load2(const encryption_spec_t *specs, size_t spec_count);

  /* striping */
  // 多对象轮转时每写满一个条带单元就切换对象，轮转数为一时按整个对象映射。
  uint64_t get_stripe_unit() const;
  // 一个周期覆盖的对象数乘以单对象容量，得到迭代读使用的周期长度。
  uint64_t get_stripe_count() const;

  int get_create_timestamp(struct timespec *timestamp);
  int get_access_timestamp(struct timespec *timestamp);
  int get_modify_timestamp(struct timespec *timestamp);

  int flatten();
  int flatten_with_progress(ProgressContext &prog_ctx);

  int sparsify(size_t sparse_size);
  int sparsify_with_progress(size_t sparse_size, ProgressContext &prog_ctx);
  /**
   * Returns a pair of poolname, imagename for each clone
   * of this image at the currently set snapshot.
   */
  int list_children(std::set<std::pair<std::string, std::string> > *children)
      CEPH_RBD_DEPRECATED;
  /**
  * Returns a structure of poolname, imagename, imageid and trash flag
  * for each clone of this image at the currently set snapshot.
  */
  int list_children2(std::vector<librbd::child_info_t> *children)
      CEPH_RBD_DEPRECATED;
  int list_children3(std::vector<linked_image_spec_t> *images);
  int list_descendants(std::vector<linked_image_spec_t> *images);

  /* advisory locking (see librbd.h for details) */
  int list_lockers(std::list<locker_t> *lockers,
		   bool *exclusive, std::string *tag);
  int lock_exclusive(const std::string& cookie);
  int lock_shared(const std::string& cookie, const std::string& tag);
  int unlock(const std::string& cookie);
  int break_lock(const std::string& client, const std::string& cookie);

  /* snapshots */
  // 列出可供选择的快照及各自的历史容量。
  int snap_list(std::vector<snap_info_t>& snaps);
  /* DEPRECATED; use snap_exists2 */
  bool snap_exists(const char *snapname) CEPH_RBD_DEPRECATED;
  int snap_exists2(const char *snapname, bool *exists);
  int snap_create(const char *snapname);
  int snap_create2(const char *snapname, uint32_t flags, ProgressContext& pctx);
  int snap_remove(const char *snapname);
  int snap_remove2(const char *snapname, uint32_t flags, ProgressContext& pctx);
  int snap_remove_by_id(uint64_t snap_id);
  int snap_rollback(const char *snap_name);
  int snap_rollback_with_progress(const char *snap_name, ProgressContext& pctx);
  int snap_protect(const char *snap_name);
  int snap_unprotect(const char *snap_name);
  int snap_is_protected(const char *snap_name, bool *is_protected);
  // 按用户快照名切换视图，传空指针或空串可从已删除的快照切回头部。
  int snap_set(const char *snap_name);
  // 按编号交给镜像状态机切换，等待完成后再向新视图读取。
  int snap_set_by_id(uint64_t snap_id);
  // 将快照编号解析为名称，供需要按名称访问的接口使用。
  int snap_get_name(uint64_t snap_id, std::string *snap_name);
  // 将用户快照名解析为编号，便于固定后续查询的起始版本。
  int snap_get_id(const std::string snap_name, uint64_t *snap_id);
  int snap_rename(const char *srcname, const char *dstname);
  int snap_get_limit(uint64_t *limit);
  int snap_set_limit(uint64_t limit);
  int snap_get_timestamp(uint64_t snap_id, struct timespec *timestamp);
  int snap_get_namespace_type(uint64_t snap_id,
                              snap_namespace_type_t *namespace_type);
  int snap_get_group_namespace(uint64_t snap_id,
                               snap_group_namespace_t *group_namespace,
                               size_t snap_group_namespace_size);
  int snap_get_trash_namespace(uint64_t snap_id, std::string* original_name);
  int snap_get_trash_namespace2(uint64_t snap_id,
                                snap_trash_namespace_t *trash_namespace,
                                size_t snap_trash_namespace_size);
  int snap_get_mirror_namespace(
      uint64_t snap_id, snap_mirror_namespace_t *mirror_namespace,
      size_t snap_mirror_namespace_size);

  /* I/O */
  // 从镜像字节偏移开始同步读，按原缓冲区位置拼回对象片段并返回实际字节数。
  // 成功组装时先清空目标列表，旧内容不会保留在新数据之前。
  ssize_t read(uint64_t ofs, size_t len, ceph::bufferlist& bl);
  /* @param op_flags see librados.h constants beginning with LIBRADOS_OP_FLAG */
  // 随机访问提示会跳过预读，非空请求起点超出视图或恰在末尾时返回 -EINVAL。
  ssize_t read2(uint64_t ofs, size_t len, ceph::bufferlist& bl, int op_flags);
  // 旧接口累计每段成功读取的字节数，回调收到相对请求起点的偏移。
  int64_t read_iterate(uint64_t ofs, size_t len,
		       int (*cb)(uint64_t, size_t, const char *, void *), void *arg);
  // 按对象组周期分段，回调返回负值即终止，所有分段成功则返回零。
  int read_iterate2(uint64_t ofs, uint64_t len,
		    int (*cb)(uint64_t, size_t, const char *, void *), void *arg);
  // 此重载固定包含父数据并按变化范围回调，结束版本取当前视图。
  /**
   * get difference between two versions of an image
   *
   * This will return the differences between two versions of an image
   * via a callback, which gets the offset and length and a flag
   * indicating whether the extent exists (1), or is known/defined to
   * be zeros (a hole, 0).  If the source snapshot name is NULL, we
   * interpret that as the beginning of time and return all allocated
   * regions of the image.  The end version is whatever is currently
   * selected for the image handle (either a snapshot or the writeable
   * head).
   *
   * @param fromsnapname start snapshot name, or NULL
   * @param ofs start offset
   * @param len len in bytes of region to report on
   * @param include_parent true if full history diff should include parent
   * @param whole_object 1 if diff extents should cover whole object
   * @param cb callback to call for each allocated region
   * @param arg argument to pass to the callback
   * @returns 0 on success, or negative error code on error
   */
  int diff_iterate(const char *fromsnapname,
		   uint64_t ofs, uint64_t len,
		   int (*cb)(uint64_t, size_t, int, void *), void *arg);
  // 分别选择全历史比较是否包含父端和差异是否扩展至整对象。
  int diff_iterate2(const char *fromsnapname,
		    uint64_t ofs, uint64_t len,
                    bool include_parent, bool whole_object,
		    int (*cb)(uint64_t, size_t, int, void *), void *arg);
  // 起点编号为零表示完整历史，传入未定义的标志位直接返回 -EINVAL。
  int diff_iterate3(uint64_t from_snap_id,
                    uint64_t ofs, uint64_t len, uint32_t flags,
                    int (*cb)(uint64_t, size_t, int, void *), void *arg);

  // 输入短于 len 时直接拒绝，否则先在共享锁下裁剪再放锁等待写入结果，成功返回裁剪长度。
  ssize_t write(uint64_t ofs, size_t len, ceph::bufferlist& bl);
  /* @param op_flags see librados.h constants beginning with LIBRADOS_OP_FLAG */
  // 对象写沿用操作标志，写回模式下成功返回后仍可能需要刷新脏数据。
  ssize_t write2(uint64_t ofs, size_t len, ceph::bufferlist& bl, int op_flags);

  // 同步丢弃长度不能超过有符号 32 位上限，成功长度不代表实际回收的字节数。
  int discard(uint64_t ofs, uint64_t len);
  // 使用非空模式整次重复填满区间，全零模式可按配置转为写零。
  ssize_t writesame(uint64_t ofs, size_t len, ceph::bufferlist &bl, int op_flags);
  // 默认允许局部丢弃以精确置零，厚置备则用实际写入覆盖目标。
  ssize_t write_zeroes(uint64_t ofs, size_t len, int zero_flags, int op_flags);

  // 两份输入均须覆盖 len，比较范围跨对象或跨条带单元时返回 -EINVAL。
  // 对象层将失配位置换算回镜像范围，返回 -EILSEQ 时才使用该输出。
  /**
   * compare and write from/to image
   *
   * Compare data in compare bufferlist to data at offset in image.
   * len bytes of the compare bufferlist are compared, i.e. the compare
   * bufferlist has to be at least len bytes long.
   * If the compare is successful len bytes from the write bufferlist
   * are written to the image, i.e. the write bufferlist also has to be
   * at least len bytes long.
   * If the compare is unsuccessful no data is written and the
   * offset in the bufferlist where the compare first differed
   * is returned through mismatch_off.
   *
   * @param off offset in image
   * @param len length of compare, length of write
   * @param cmp_bl bufferlist to compare from
   * @param bl bufferlist to write to image if compare succeeds
   * @param c aio completion to notify when compare and write is complete
   * @param mismatch_off (out) offset in bufferlist where compare first differed
   * @param op_flags see librados.h constants beginning with LIBRADOS_OP_FLAG
   */
  ssize_t compare_and_write(uint64_t ofs, size_t len, ceph::bufferlist &cmp_bl,
                            ceph::bufferlist& bl, uint64_t *mismatch_off, int op_flags);

  // 输入不足时同步返回 -EINVAL，提交成功则由完成对象报告最终状态。
  // 镜像层先登记对象片段总数，再逐个提交，避免先完成的片段提前触发用户回调。
  int aio_write(uint64_t off, size_t len, ceph::bufferlist& bl, RBD::AioCompletion *c);
  /* @param op_flags see librados.h constants beginning with LIBRADOS_OP_FLAG */
  // 带标志写会引用输入数据，完成前应避免改动底层字节。
  int aio_write2(uint64_t off, size_t len, ceph::bufferlist& bl,
		  RBD::AioCompletion *c, int op_flags);

  // 镜像层在提交对象请求前按粒度略过过小的区间，没有剩余片段时也会排队通知完成。
  int aio_discard(uint64_t off, uint64_t len, RBD::AioCompletion *c);
  // 空模式或不能整除目标长度时不提交，合法请求由同一完成对象汇总。
  int aio_writesame(uint64_t off, size_t len, ceph::bufferlist& bl,
                    RBD::AioCompletion *c, int op_flags);
  // 厚置备可能拆成首尾普通写和中间重复写，所有子请求结束后才报告结果。
  int aio_write_zeroes(uint64_t ofs, size_t len, RBD::AioCompletion *c,
                       int zero_flags, int op_flags);

  // 失配输出需保持到完成，此入口关闭事件描述符通知，应通过回调或等待取结果。
  int aio_compare_and_write(uint64_t off, size_t len, ceph::bufferlist& cmp_bl,
                            ceph::bufferlist& bl, RBD::AioCompletion *c,
                            uint64_t *mismatch_off, int op_flags);

  // 目标列表须存活到完成，结果可能与缓存共享存储，原地修改前应复制数据。
  // 对象缓存按打开时的策略接入，未命中时从缓存层之后继续读，避免再次进入同一缓存。
  /**
   * read async from image
   *
   * The target bufferlist is populated with references to buffers
   * that contain the data for the given extent of the image.
   *
   * NOTE: If caching is enabled, the bufferlist will directly
   * reference buffers in the cache to avoid an unnecessary data copy.
   * As a result, if the user intends to modify the buffer contents
   * directly, they should make a copy first (unconditionally, or when
   * the reference count on ther underlying buffer is more than 1).
   *
   * @param off offset in image
   * @param len length of read
   * @param bl bufferlist to read into
   * @param c aio completion to notify when read is complete
   */
  int aio_read(uint64_t off, size_t len, ceph::bufferlist& bl, RBD::AioCompletion *c);
  // 读提示随对象请求下传，乱序返回的片段按缓冲区映射归位后才通知成功。
  /* @param op_flags see librados.h constants beginning with LIBRADOS_OP_FLAG */
  int aio_read2(uint64_t off, size_t len, ceph::bufferlist& bl,
		  RBD::AioCompletion *c, int op_flags);

  // 等待先前的在途操作和对象层刷新结束，调用方应检查返回的错误码。
  int flush();
  // 首次用户刷新可解除先直写后写回的限制，提交返回零时刷新仍可能在途。
  /**
   * Start a flush if caching is enabled. Get a callback when
   * the currently pending writes are on disk.
   *
   * @param image the image to flush writes to
   * @param c what to call when flushing is complete
   * @returns 0 on success, negative error code on failure
   */
  int aio_flush(RBD::AioCompletion *c);

  // 对象缓存先释放可回收条目再刷新，若仍有未清理数据且无其他错误则返回 -EBUSY。
  // 非锁持有者遇到持久缓存标志时还会等待插件丢弃缓存。
  /**
   * Drop any cached data for this image
   *
   * @returns 0 on success, negative error code on failure
   */
  int invalidate_cache();

  // 按正数容量从通知队列取出完成对象，返回取到的个数，使用结束后再逐个释放。
  int poll_io_events(RBD::AioCompletion **comps, int numcomp);

  int metadata_get(const std::string &key, std::string *value);
  int metadata_set(const std::string &key, const std::string &value);
  int metadata_remove(const std::string &key);
  /**
   * Returns a pair of key/value for this image
   */
  int metadata_list(const std::string &start, uint64_t max, std::map<std::string, ceph::bufferlist> *pairs);

  // RBD image mirroring support functions
  int mirror_image_enable() CEPH_RBD_DEPRECATED;
  int mirror_image_enable2(mirror_image_mode_t mode);
  int mirror_image_disable(bool force);
  int mirror_image_promote(bool force);
  int mirror_image_demote();
  int mirror_image_resync();
  int mirror_image_create_snapshot(uint64_t *snap_id);
  int mirror_image_create_snapshot2(uint32_t flags, uint64_t *snap_id);
  int mirror_image_get_info(mirror_image_info_t *mirror_image_info,
                            size_t info_size);
  int mirror_image_get_mode(mirror_image_mode_t *mode);
  int mirror_image_get_global_status(
      mirror_image_global_status_t *mirror_image_global_status,
      size_t status_size);
  int mirror_image_get_status(
      mirror_image_status_t *mirror_image_status, size_t status_size)
    CEPH_RBD_DEPRECATED;
  int mirror_image_get_instance_id(std::string *instance_id);
  int aio_mirror_image_promote(bool force, RBD::AioCompletion *c);
  int aio_mirror_image_demote(RBD::AioCompletion *c);
  int aio_mirror_image_get_info(mirror_image_info_t *mirror_image_info,
                                size_t info_size, RBD::AioCompletion *c);
  int aio_mirror_image_get_mode(mirror_image_mode_t *mode,
                                RBD::AioCompletion *c);
  int aio_mirror_image_get_global_status(
      mirror_image_global_status_t *mirror_image_global_status,
      size_t status_size, RBD::AioCompletion *c);
  int aio_mirror_image_get_status(
      mirror_image_status_t *mirror_image_status, size_t status_size,
      RBD::AioCompletion *c)
    CEPH_RBD_DEPRECATED;
  int aio_mirror_image_create_snapshot(uint32_t flags, uint64_t *snap_id,
      RBD::AioCompletion *c);

  int update_watch(UpdateWatchCtx *ctx, uint64_t *handle);
  int update_unwatch(uint64_t handle);

  int list_watchers(std::list<image_watcher_t> &watchers);

  int config_list(std::vector<config_option_t> *options);

  int quiesce_watch(QuiesceWatchCtx *ctx, uint64_t *handle);
  int quiesce_unwatch(uint64_t handle);
  void quiesce_complete(uint64_t handle, int r);

private:
  friend class RBD;

  // 打开成功后指向内部镜像上下文，移出或发起关闭时置空。
  image_ctx_t ctx;
};

} // namespace librbd

#if __GNUC__ >= 4
  #pragma GCC diagnostic pop
#endif

#endif // __LIBRBD_HPP
