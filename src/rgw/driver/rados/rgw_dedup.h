// -*- mode:C++; tab-width:8; c-basic-offset:2;
// vim: ts=8 sw=2 sts=2 expandtab
/*
 * Ceph - scalable distributed file system
 *
 * Author: Gabriel BenHanokh <gbenhano@redhat.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#pragma once
#include "common/dout.h"
#include "rgw_common.h"
#include "rgw_dedup_utils.h"
#include "rgw_dedup_table.h"
#include "rgw_dedup_cluster.h"
#include "rgw_dedup_filter.h"
#include "rgw_realm_reloader.h"
#include <string>
#include <unordered_map>
#include <variant>
#include <iostream>
#include <ostream>

namespace rgw::dedup {
  // 本轮扫描由集群记录统一指定执行模式及两类分片数。
  struct dedup_epoch_t;
  // 后台线程和通知回调用不同标志区分已发出的请求与已到达的停顿点。
  struct control_t {
    // 新建控制状态时一并关闭两类限流。
    control_t() {
      reset();
    }
    // 线程退出并回收后可清除本次运行留下的请求和应答。
    void reset();
    // 本地关闭或尚未确认的重载暂停请求可打断远端等待。
    inline bool local_urgent_req() const {
      return (shutdown_req || local_pause_req);
    }
    // 关闭结束线程，远端中止只结束当前轮次。
    inline bool should_stop() const {
      return (shutdown_req || remote_abort_req);
    }
    // 任一来源请求暂停都要让工作线程进入暂停检查。
    inline bool should_pause() const {
      return (local_pause_req || remote_pause_req);
    }

    // allow to start/pasue/resume/stop execution
    // 以集群轮次中的模式决定只估算还是继续改写对象。
    dedup_req_type_t dedup_type = dedup_req_type_t::DEDUP_TYPE_NONE;
    // 阻止重复启动同一个后台线程。
    bool started            = false;
    // 表示已获准运行一轮，暂停期间也可能保持为真。
    bool dedup_exec         = false;
    // 本地关闭请求同时唤醒空闲线程和暂停中的线程。
    bool shutdown_req       = false;
    // 主循环正常退出后置位，供关闭方等待后回收线程。
    bool shutdown_done      = false;
    // 重载方要求工作线程停用旧驱动。
    bool local_pause_req    = false;
    // 工作线程已确认本地暂停，等待重新绑定驱动。
    bool local_paused       = false;
    // 通知方要求取消本轮，分片循环在检查点读取。
    bool remote_abort_req   = false;
    // 工作线程回到轮次末尾才确认中止。
    bool remote_aborted     = false;
    // 远端暂停请求可在工作线程确认前被恢复通知撤销。
    bool remote_pause_req   = false;
    // 远端暂停已生效，恢复本地驱动不会清除此标志。
    bool remote_paused      = false;
    // 多次待处理的重启共用一个标志，获准扫描时才清除。
    bool remote_restart_req = false;
    // 按桶索引列举请求次数限速，每页申请一次。
    Throttle bucket_index_throttle;
    // 对对象属性访问及尾对象引用操作单独限速。
    Throttle metadata_access_throttle;
  };
  std::ostream& operator<<(std::ostream &out, const control_t &ctl);
  // 将控制状态连同两类限流参数编码到通知应答中。
  void encode(const control_t& ctl, ceph::bufferlist& bl);
  // 按发送顺序读取状态，供通知发起方查看成员进度。
  void decode(control_t& ctl, ceph::bufferlist::const_iterator& bl);
  // 在同一摘要分片内把存储类别字符串映射为短编号。
  class remapper_t;
  // 同一工作分片发往一个摘要分片的记录按块顺序存放。
  class disk_block_seq_t;
  // 索引阶段先保存候选记录，复核阶段再补入对象属性。
  struct disk_record_t;
  // 候选键结合摘要、分配块数、分段数和存储类别编号。
  struct key_t;
  //Interval between each execution of the script is set to 5 seconds
  // 此处单位为秒，后台主循环实际等待控制通知唤醒。
  static inline constexpr int INIT_EXECUTE_INTERVAL = 5;
  // 网关允许去重线程且驱动名为 rados 时创建扫描器，通过暂停接口配合域重载。
  class Background : public RGWRealmReloader::Pauser {
    // 将控制对象的监听事件转交给持有当前订阅的扫描器。
    class DedupWatcher : public librados::WatchCtx2 {
      // 非拥有指针，回调依赖外层对象仍然存活。
      Background* const parent;
    public:
      // 绑定外层实例，注册时再由集群接口填入监听句柄。
      DedupWatcher(Background* _parent) : parent(_parent) {}
      // 注销由外层显式执行，析构函数没有重订阅逻辑。
      ~DedupWatcher() override = default;
      // 只转交与当前句柄匹配的通知。
      void handle_notify(uint64_t notify_id, uint64_t cookie,
                         uint64_t notifier_id, bufferlist& bl) override;
      // 当前订阅出错时尝试注销并重新监听。
      void handle_error(uint64_t cookie, int err) override;
    };

  public:
    // 构造时检查驱动类型，去重池留待执行扫描时打开。
    Background(rgw::sal::Driver* _driver, CephContext* _cct);
    // 订阅控制对象并保存用于甄别回调的句柄，watch2 失败时句柄归零。
    int  watch_reload(const DoutPrefixProvider* dpp);
    // 没有有效句柄时可直接返回成功。
    int  unwatch_reload(const DoutPrefixProvider* dpp);
    // 解码远端请求并按通知编号和订阅句柄应答。
    void handle_notify(uint64_t notify_id, uint64_t cookie, bufferlist &bl);
    // 启动等待指令的线程，首次扫描仍需收到启动请求。
    void start();
    // 请求退出，等工作线程确认后再回收线程，监听由调用方另行注销。
    void shutdown();
    // 重载前等待本地暂停确认，注销监听并关闭去重池上下文。
    void pause() override;
    // 在本地暂停状态下接入新驱动并重新监听。
    void resume(rgw::sal::Driver* _driver) override;

  private:
    // 分片处理按输入记录的完整程度选择阶段。
    enum dedup_step_t {
      // 尚未指定扫描阶段。
      STEP_NONE,
      // 从桶索引提取候选，按摘要分发。
      STEP_BUCKET_INDEX_INGRESS,
      // 汇合各工作分片的记录并统计重复键。
      STEP_BUILD_TABLE,
      // 回读对象属性，淘汰过期候选并选取共享源。
      STEP_READ_ATTRIBUTES,
      // 根据复核记录尝试让目标清单引用源尾对象。
      STEP_REMOVE_DUPLICATES
    };

    // 估算可共享字节数时考虑头部保留量和分段布局。
    inline uint64_t __calc_deduped_bytes(uint16_t num_parts, uint64_t size_bytes);
    // 结合池的截断能力与清单规则判断是否允许拆头。
    inline bool should_split_head(const RGWObjManifest &manifest, md5_stats_t *p_stats);
    // 拆头后尚未切换源清单就失败时，尝试删除新建的尾对象。
    void remove_created_tail_object(const disk_record_t *p_rec,
                                    const RGWObjManifest &manifest,
                                    md5_stats_t *p_stats /*IN-OUT*/);
    // 串行调度收集索引和按摘要去重两轮分片工作。
    void run();
    // 汇总对象规模并从集群取得本轮实际使用的参数。
    int  setup(struct dedup_epoch_t*);
    // 等待索引收集阶段结束，对异常令牌另计宽限时间。
    void work_shards_barrier(work_shard_t num_work_shards);
    // 等待摘要分片检查通过或收到停止请求。
    void md5_shards_barrier(md5_shard_t num_md5_shards);
    // 在工作线程检查点确认暂停，并等待相应来源解除暂停。
    void handle_pause_req(const char* caller);
    const char* dedup_step_name(dedup_step_t step);
    // 当前扫描入口由工作分片自行分页枚举桶实例，此声明未见调用。
    int  read_buckets();
    // 到达心跳间隔时向对应类型的分片令牌写入两个进度计数。
    void check_and_update_heartbeat(unsigned shard_id, uint64_t count_a, uint64_t count_b,
                                    const char *prefix);

    // 收集阶段只上报已扫描的对象数。
    inline void check_and_update_worker_heartbeat(work_shard_t worker_id, int64_t obj_count);
    // 摘要阶段分别上报入表数和处理数。
    inline void check_and_update_md5_heartbeat(md5_shard_t md5_id,
                                               uint64_t load_count,
                                               uint64_t dedup_count);
    // 筛选一个索引版本并将候选写入对应摘要分片的缓冲区。
    int  ingress_bucket_idx_single_object(disk_block_array_t         &disk_arr,
                                          const rgw::sal::Bucket     *bucket,
                                          const rgw_bucket_dir_entry &entry,
                                          worker_stats_t             *p_worker_stats /*IN-OUT*/);
    // 从工作编号开始，按工作分片总数跨步读取桶索引。
    int  process_bucket_shards(disk_block_array_t &disk_arr,
                               const rgw::sal::Bucket *bucket,
                               std::map<int,std::string> &oids,
                               librados::IoCtx &ioctx,
                               work_shard_t shard_id,
                               work_shard_t num_work_shards,
                               worker_stats_t *p_worker_stats /*IN-OUT*/);
    // 为一个桶实例打开当前布局的索引对象集合。
    int  ingress_bucket_objects_single_shard(disk_block_array_t &disk_arr,
                                             const rgw_bucket   &bucket_rec,
                                             work_shard_t        worker_id,
                                             work_shard_t        num_work_shards,
                                             worker_stats_t     *p_worker_stats /*IN-OUT*/);
    // 枚举桶实例并在退出时冲刷本工作分片的输出缓冲区。
    int  objects_ingress_single_work_shard(work_shard_t worker_id,
                                           work_shard_t num_work_shards,
                                           md5_shard_t num_md5_shards,
                                           worker_stats_t *p_worker_stats,
                                           uint8_t *raw_mem,
                                           uint64_t raw_mem_size);
    // 索引收集返回成功才尝试标记令牌完成，返回值不含标记写入结果。
    int  f_ingress_work_shard(unsigned shard_id,
                              uint8_t *raw_mem,
                              uint64_t raw_mem_size,
                              work_shard_t num_work_shards,
                              md5_shard_t num_md5_shards);
    // 用共享工作区构造本分片的表并在成功时报告完成。
    int  f_dedup_md5_shard(unsigned shard_id,
                           uint8_t *raw_mem,
                           uint64_t raw_mem_size,
                           work_shard_t num_work_shards,
                           md5_shard_t num_md5_shards);
    // 按阶段领取令牌，同步调用传入的成员函数后再复用内存。
    int  process_all_shards(bool ingress_work_shards,
                            int (Background::* func)(unsigned, uint8_t*, uint64_t, work_shard_t, md5_shard_t),
                            uint8_t *raw_mem,
                            uint64_t raw_mem_size,
                            work_shard_t num_work_shards,
                            md5_shard_t num_md5_shards);
    // 将当前桶各对象类别的数量与字节数累加到调用方计数器。
    int  read_bucket_stats(const rgw_bucket &bucket_rec,
                           uint64_t     *p_num_obj,
                           uint64_t     *p_size);
    // 统计过滤范围内的桶，失败时丢弃不完整的总量。
    int  collect_all_buckets_stats();
    // 汇合一个摘要分片的所有输入，估算模式在建表统计后结束。
    int objects_dedup_single_md5_shard(dedup_table_t *p_table,
                                       md5_shard_t md5_shard,
                                       md5_stats_t *p_stats,
                                       work_shard_t num_work_shards);
    // 保存桶、对象名和版本实例，供后续按原身份回读。
    int add_disk_rec_from_bucket_idx(disk_block_array_t     &disk_arr,
                                     const rgw::sal::Bucket *p_bucket,
                                     const parsed_etag_t    *p_parsed_etag,
                                     const std::string      &obj_name,
                                     const std::string      &instance,
                                     uint64_t                obj_size,
                                     const std::string      &storage_class,
                                     worker_stats_t         *p_worker_stats);

    // 用块号和块内序号记录候选位置，避免把整条记录放入表中。
    int add_record_to_dedup_table(dedup_table_t *p_table,
                                  const struct disk_record_t *p_rec,
                                  disk_block_id_t block_id,
                                  record_id_t rec_id,
                                  md5_stats_t *p_stats,
                                  remapper_t *remapper);

    // 逐块校验记录并按阶段分派，累计成功读取的临时对象数。
    int  process_all_slabs(dedup_table_t *p_table,
                           dedup_step_t step,
                           md5_shard_t md5_shard,
                           work_shard_t work_shard,
                           uint32_t *p_seq_count,
                           md5_stats_t *p_stats /* IN-OUT */,
                           disk_block_seq_t *p_disk_block_arr,
                           remapper_t *remapper);

    // 完整去重接口先核验头属性和正文摘要，再按清单管理尾对象引用。
    // 拆头路径先写出头内数据，源头切换和目标头切换各自执行条件写。
    // 目标切换失败时尝试撤销新增引用，成功后才尝试释放旧尾引用，两者都不改变目标写结果。
#ifdef FULL_DEDUP_SUPPORT
    int calc_object_blake3(const RGWObjManifest &manifest,
                           disk_record_t *p_rec,
                           uint8_t *p_hash,
                           const bufferlist *p_head_bl = nullptr);
    int split_head_object(disk_record_t *p_src_rec,     // IN/OUT PARAM
                          RGWObjManifest &src_manifest, // IN/OUT PARAM
                          const disk_record_t *p_tgt_rec,
                          md5_stats_t *p_stats /* IN-OUT */);

    int add_obj_attrs_to_record(disk_record_t         *p_rec,
                                const rgw::sal::Attrs &attrs,
                                rgw_placement_rule    *p_tail_rule,
                                md5_stats_t           *p_stats, /* IN-OUT */
                                const ceph::real_time& mtime); /* IN-OUT */

    int read_object_attribute(dedup_table_t    *p_table,
                              disk_record_t    *p_rec,
                              disk_block_id_t   block_id,
                              record_id_t       rec_id,
                              md5_shard_t       md5_shard,
                              md5_stats_t      *p_stats /* IN-OUT */,
                              disk_block_seq_t *p_disk,
                              remapper_t       *remapper);
    bool check_and_set_strong_hash(disk_record_t *p_src_rec, // IN/OUT PARAM
                                   disk_record_t *p_tgt_rec, // IN/OUT PARAM
                                   RGWObjManifest &src_manifest,
                                   const RGWObjManifest &tgt_manifest,
                                   const dedup_table_t::value_t *p_src_val,
                                   md5_stats_t *p_stats /* IN-OUT */);
    int try_deduping_record(dedup_table_t   *p_table,
                            disk_record_t   *p_rec,
                            disk_block_id_t  block_id,
                            record_id_t      rec_id,
                            md5_shard_t      md5_shard,
                            md5_stats_t     *p_stats, /* IN-OUT */
                            remapper_t      *remapper);
    int inc_ref_count_by_manifest(const std::string    &ref_tag,
                                  const std::string    &oid,
                                  const RGWObjManifest &manifest,
                                  const std::string    &src_tag);
    int rollback_ref_by_manifest(const std::string    &ref_tag,
                                 const std::string    &oid,
                                 const RGWObjManifest &tgt_manifest);
    int free_tail_objs_by_manifest(const std::string    &ref_tag,
                                   const std::string    &oid,
                                   const RGWObjManifest &tgt_manifest);
    int dedup_object(disk_record_t                *p_src_rec,
                     disk_record_t                *p_tgt_rec,
                     const RGWObjManifest         &src_manifest,
                     const RGWObjManifest         &tgt_manifest,
                     md5_stats_t                  *p_stats,
                     const dedup_table_t::value_t *p_src_val);
#endif
    // 按工作编号和摘要编号删除临时对象，返回失败次数。
    int  remove_slabs(unsigned worker_id, unsigned md5_shard, uint32_t slab_count);
    // 每次刷新驱动句柄，仅在要求初始化池时打开去重上下文。
    int  init_rados_access_handles(bool init_pool);
    // 返回缓存中的放置规则压缩类型，清空缓存后需重新查询。
    const std::string& get_placement_compression_type(const rgw_placement_rule &rule);

    // private data members
    // 从网关借用的存储驱动，本地恢复时替换。
    rgw::sal::Driver* driver = nullptr;
    // 通过类型检查取得的 RADOS 后端，用于访问区域与桶索引服务。
    rgw::sal::RadosStore* store = nullptr;
    // 由当前后端提供桶实例信息和对象定位能力。
    RGWRados* rados = nullptr;
    // 借用底层连接，供查池及打开原始对象使用。
    librados::Rados* rados_handle = nullptr;
    // 后台线程没有前台请求上下文，单独保存日志前缀。
    const DoutPrefix dp;
    // 向下层传递的前缀指针指向同一实例的 dp。
    const DoutPrefixProvider* const dpp;
    // 读取网关配置所用的进程上下文。
    CephContext* const cct;
    // 协调扫描轮次、分片令牌和心跳。
    cluster d_cluster;
    // 临时记录读写使用去重池，本地暂停时关闭。
    librados::IoCtx d_dedup_cluster_ioctx;
    // 每次领片前重置的心跳计时起点。
    utime_t  d_heart_beat_last_update;
    // 两次心跳检查触发更新的最小整秒间隔。
    unsigned d_heart_beat_max_elapsed_sec;
    // 本轮桶统计中的对象总数，用来估算分片数。
    uint64_t d_all_buckets_obj_count   = 0;
    // 同一批桶按类别累加的统计字节数。
    uint64_t d_all_buckets_obj_size    = 0;

    // 按分配单位向上取整后比较的普通对象大小下限，单位为字节。
    uint32_t d_min_obj_size_for_dedup = (64ULL * 1024);
    // 配置是否允许拆头，实际执行还受池能力和清单限制。
    bool     d_split_head             = true;
    // 为真时在属性复核阶段排除带压缩信息的对象。
    bool     d_skip_compressed        = false;
    // 默认标准池探测成功后，不要求对齐才允许截断，实际拆头还需配置和清单都支持。
    bool     d_pool_supports_truncate = false;
    // 从最大块配置取得的头部字节上限，用于筛选与估算。
    uint32_t d_head_object_size       = (4ULL * 1024 * 1024);

    // per-cycle cache: placement rule (to_str()) -> compression type string
    // 同轮复用压缩策略，换驱动或开始新轮时清空。
    std::unordered_map<std::string, std::string> d_placement_compression_type;
    // 线程与监听回调共享的请求、确认和限流状态。
    control_t d_ctl;
    // 重启通知携带的桶及存储类别筛选条件。
    dedup_filter_t d_filter;
    // 零表示没有记录有效订阅，旧回调按此值过滤。
    uint64_t d_watch_handle = 0;
    // 监听上下文随扫描器存活，注册时传递其地址。
    DedupWatcher d_watcher_ctx;

    // 唯一执行分片任务的本地线程，由关闭方回收。
    std::thread d_runner;
    // 串行化通知与本地控制的状态切换，扫描循环也有锁外检查。
    std::mutex  d_cond_mutex;
    // 供请求方等待确认，也供工作线程等待重启或恢复。
    std::condition_variable d_cond;
  };

} //namespace rgw::dedup
