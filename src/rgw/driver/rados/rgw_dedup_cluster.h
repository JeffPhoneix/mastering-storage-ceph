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
#include "common/async/yield_context.h"
#include "common/dout.h"
#include "rgw_dedup_utils.h"
#include "rgw_dedup_store.h"
#include "rgw_dedup_filter.h"
#include <string>

namespace rgw::dedup {
  // 工作令牌分配桶索引扫描任务，同一编号只在该前缀下有意义。
  static constexpr const char* WORKER_SHARD_PREFIX = "WRK.SHRD.TK.";
  // 摘要令牌分配候选记录的聚合任务，与工作令牌分开竞争。
  static constexpr const char* MD5_SHARD_PREFIX    = "MD5.SHRD.TK.";
  // 通知应答附带接收网关的控制状态。
  struct control_t;
  // 轮次记录为参与网关提供共同的扫描参数。
  struct dedup_epoch_t;

  // 协调后台扫描的轮次、分片归属和完成状态，不参与前台对象写入。
  class cluster{
  public:
    //==================================================================================
    // 用固定缓冲区生成控制池中的令牌名，遍历时只改编号后缀。
    class shard_token_oid {
    public:
      //---------------------------------------------------------------------------
      // 批量操作先存前缀，循环内再补具体分片号。
      shard_token_oid(const char *prefix) {
        this->prefix_len = snprintf(this->buff, BUFF_SIZE, "%s", prefix);
        // 未设置分片号前有效长度仅包含前缀。
        this->total_len = this->prefix_len;
      }

      //---------------------------------------------------------------------------
      // 单分片操作在构造时就生成可直接使用的对象名。
      shard_token_oid(const char *prefix, uint16_t shard) {
        this->prefix_len = snprintf(this->buff, BUFF_SIZE, "%s", prefix);
        // 复用批量路径的后缀格式，保证读写同名对象。
        set_shard(shard);
      }

      //---------------------------------------------------------------------------
      // 从前缀末端覆盖旧编号，调用者须传入预算内的分片号。
      void set_shard(uint16_t shard) {
        // 按三位小写十六进制补零，现有分片上限能放进缓冲区。
        int n = snprintf(this->buff + this->prefix_len, BUFF_SIZE - this->prefix_len, "%03x", shard);
        // 构造字符串时不把结尾空字符计入对象名。
        this->total_len = this->prefix_len + n;
      }

      //---------------------------------------------------------------------------
      // 清理仅按长度与前缀筛选，未验证后缀是否为合法编号。
      static bool legal_oid_name(const std::string& oid) {
        return ((oid.length() <= BUFF_SIZE) &&
                (oid.starts_with(WORKER_SHARD_PREFIX)||oid.starts_with(MD5_SHARD_PREFIX)));
      }
      // 返回内部缓冲区，下一次设置编号会改写其内容。
      inline const char* get_buff() { return this->buff; }
      // 与缓冲区配对使用，取当前对象名长度。
      inline unsigned get_buff_size() { return this->total_len; }
    private:
      // 为最长前缀、三位编号及末尾空字符预留空间。
      static const unsigned BUFF_SIZE = 16;
      // 当前名称的有效字节数。
      unsigned total_len  = 0;
      // 后缀起始偏移在切换分片时保持不变。
      unsigned prefix_len = 0;
      // 名称随生成器存活，向存储层传递前复制为字符串。
      char buff[BUFF_SIZE];
    };

    //==================================================================================
    // 为该后台实例生成锁凭据及进度记录中的成员标识。
    cluster(const DoutPrefixProvider *_dpp,
            CephContext* cct,
            rgw::sal::Driver* driver);
    // 读回集群采纳的轮次并准备两组令牌，失败时调用方停止本次初始化。
    int          reset(rgw::sal::RadosStore *store,
                       struct dedup_epoch_t*,
                       work_shard_t num_work_shards,
                       md5_shard_t num_md5_shards);

    // 返回本地接受的轮次时间，不重新访问控制池。
    utime_t      get_epoch_time() { return d_epoch_time; }
    // 领取下一个索引扫描任务，找不到时返回工作分片哨兵。
    work_shard_t get_next_work_shard_token(rgw::sal::RadosStore *store,
                                           work_shard_t num_work_shards);
    // 领取下一个摘要聚合任务，失败和耗尽都返回无效编号。
    md5_shard_t  get_next_md5_shard_token(rgw::sal::RadosStore *store,
                                          md5_shard_t num_md5_shards);
    // 后台收到重启请求后据此判断是否可加入新轮次。
    bool         can_start_new_scan(rgw::sal::RadosStore *store);
    static int   collect_all_shard_stats(rgw::sal::RadosStore *store,
                                         Formatter *p_formatter,
                                         const DoutPrefixProvider *dpp);
    // 登记调用方持有的观察回调，输出用于撤销订阅的句柄。
    static int   watch_reload(rgw::sal::RadosStore *store,
                              const DoutPrefixProvider* dpp,
                              uint64_t *p_watch_handle,
                              librados::WatchCtx2 *ctx);
    // 按原句柄撤销观察，返回底层注销结果。
    static int   unwatch_reload(rgw::sal::RadosStore *store,
                                const DoutPrefixProvider* dpp,
                                uint64_t watch_handle);
    // 将本次通知的处理状态和控制快照发回通知方。
    static int   ack_notify(rgw::sal::RadosStore *store,
                            const DoutPrefixProvider *dpp,
                            const struct control_t *p_ctl,
                            uint64_t notify_id,
                            uint64_t cookie,
                            int status);
    // 发送已编码消息并检查应答，查询限流状态时需要输出对象。
    static int   dedup_control_bl(rgw::sal::RadosStore *store,
                                  const DoutPrefixProvider *dpp,
                                  urgent_msg_t urgent_msg,
                                  bufferlist urgent_msg_bl,
                                  Formatter *fmt = nullptr,
                                  optional_yield y = null_yield);
    // 只编码命令字，带过滤标记的扫描重启另有入口。
    static int   dedup_control(rgw::sal::RadosStore *store,
                               const DoutPrefixProvider *dpp,
                               urgent_msg_t urgent_msg,
                               optional_yield y = null_yield);
    // 先中止旧任务，再条件更新轮次并广播可选过滤器。
    static int   dedup_restart_scan(rgw::sal::RadosStore *store,
                                    dedup_req_type_t dedup_type,
                                    const DoutPrefixProvider *dpp,
                                    const dedup_filter_t *p_filter = nullptr,
                                    optional_yield y = null_yield);

    //---------------------------------------------------------------------------
    // 工作分片处理成功后把扫描统计随完成标志一起发布。
    int mark_work_shard_token_completed(rgw::sal::RadosStore *store,
                                        work_shard_t work_shard,
                                        const worker_stats_t *p_stats)
    {
      ceph::bufferlist bl;
      // 先将工作统计编码为进度属性的内层载荷。
      encode(*p_stats, bl);
      // 本地先计完成，后续属性写失败也不会撤销这个标记。
      d_num_completed_workers++;
      d_completed_workers[work_shard] = TOKEN_STATE_COMPLETED;

      // 用已扫描的对象数作为末次进度，返回共享属性的写入结果。
      return mark_shard_token_completed(store, work_shard, p_stats->ingress_obj,
                                        WORKER_SHARD_PREFIX, bl);
    }

    //---------------------------------------------------------------------------
    // 摘要分片结束时提交建表及去重统计。
    int mark_md5_shard_token_completed(rgw::sal::RadosStore *store,
                                       md5_shard_t md5_shard,
                                       const md5_stats_t *p_stats)
    {
      ceph::bufferlist bl;
      // 与工作统计格式不同，接收方按令牌前缀选择解码类型。
      encode(*p_stats, bl);
      // 本地轮询会跳过已标记项，不再核对本次远端写入。
      d_num_completed_md5++;
      d_completed_md5[md5_shard] = TOKEN_STATE_COMPLETED;
      // 摘要阶段以装入表的对象数作为最终第一计数。
      return mark_shard_token_completed(store, md5_shard, p_stats->loaded_objects,
                                        MD5_SHARD_PREFIX, bl);
    }

    // 按阶段前缀更新当前令牌的两个计数，不携带最终统计。
    int update_shard_token_heartbeat(rgw::sal::RadosStore *store,
                                     unsigned shard,
                                     uint64_t count_a,
                                     uint64_t count_b,
                                     const char *prefix);

    //---------------------------------------------------------------------------
    // 检查索引扫描阶段，后台对可重试状态和异常状态采用不同等待策略。
    int all_work_shard_tokens_completed(rgw::sal::RadosStore *store,
                                        work_shard_t num_work_shards)
    {
      // 仅使用工作分片的完成缓存，避免同号摘要任务误判。
      return all_shard_tokens_completed(store, num_work_shards, WORKER_SHARD_PREFIX,
                                        &d_num_completed_workers, d_completed_workers);
    }

    //---------------------------------------------------------------------------
    // 摘要阶段的等待方只有看到零返回值才视作全部完成。
    int all_md5_shard_tokens_completed(rgw::sal::RadosStore *store,
                                       md5_shard_t num_md5_shards)
    {
      // 复用检查逻辑，独立累计本阶段已完成数量。
      return all_shard_tokens_completed(store, num_md5_shards, MD5_SHARD_PREFIX,
                                        &d_num_completed_md5, d_completed_md5);
    }

  private:
    // 清空本地缓存后尚未确认该分片状态。
    static constexpr unsigned TOKEN_STATE_PENDING   = 0x00;
    // 读取不到有效进度或解码失败，下轮仍会重读。
    static constexpr unsigned TOKEN_STATE_CORRUPTED = 0xCC;
    // 发现心跳超时，仅标记状态，不在此处接管分片。
    static constexpr unsigned TOKEN_STATE_TIMED_OUT = 0xDD;
    // 本地已提交完成标记或观察到其他成员完成，后续轮询跳过。
    static constexpr unsigned TOKEN_STATE_COMPLETED = 0xFF;

    // 重置两阶段的领取游标与完成缓存，保留本实例身份。
    void clear();
    // 汇总同一前缀下的令牌，仍有正常任务时返回可重试错误。
    int  all_shard_tokens_completed(rgw::sal::RadosStore *store,
                                    unsigned shards_count,
                                    const char *prefix,
                                    uint16_t *p_num_completed,
                                    uint8_t completed_arr[]);
    // 按轮次时间清理控制池内过期的分片令牌。
    int cleanup_prev_run(rgw::sal::RadosStore *store);
    // 从给定下标向后尝试独占领取，不回绕查找。
    int32_t get_next_shard_token(rgw::sal::RadosStore *store,
                                 uint16_t start_shard,
                                 uint16_t max_count,
                                 const char *prefix);
    // 尝试排他创建这一阶段的全部令牌，单项失败留给后续检查。
    int create_shard_tokens(rgw::sal::RadosStore *store,
                            unsigned shards_count,
                            const char *prefix);
    // 逐个检查令牌对象能否访问，不要求已有进度属性。
    int verify_all_shard_tokens(rgw::sal::RadosStore *store,
                                unsigned shards_count,
                                const char *prefix);
    // 把完成哨兵、对象数和编码好的统计写入同一属性。
    int mark_shard_token_completed(rgw::sal::RadosStore *store,
                                   unsigned shard,
                                   uint64_t obj_count,
                                   const char *prefix,
                                   const bufferlist &bl);

    // 借用后台提供的日志上下文。
    const DoutPrefixProvider *dpp;
    // 同一实例用该随机凭据申请各令牌的独占锁。
    std::string               d_lock_cookie;
    // 写入进度的随机成员名，用于区分本轮参与者。
    std::string               d_cluster_id;
    // 摘要阶段下一次开始竞争的编号。
    md5_shard_t               d_curr_md5_shard = 0;
    // 工作阶段下一次开始竞争的编号。
    work_shard_t              d_curr_worker_shard = 0;
    // 最近采纳的轮次时间，也是清理令牌的比较基准。
    utime_t                   d_epoch_time;
    // 最近领取令牌的起始时间，依赖本实例顺序处理分片。
    utime_t                   d_token_creation_time;
    // 按工作分片号缓存状态，只有完成项免于重读。
    uint8_t                   d_completed_workers[MAX_WORK_SHARD];
    // 按摘要分片号缓存状态，两阶段的编号空间独立。
    uint8_t                   d_completed_md5[MAX_MD5_SHARD];
    // 本地标记和轮询新发现的已完成工作分片总数。
    uint16_t                  d_num_completed_workers = 0;
    // 本轮累计确认的摘要分片数，重置时归零。
    uint16_t                  d_num_completed_md5 = 0;
  };

} //namespace rgw::dedup
