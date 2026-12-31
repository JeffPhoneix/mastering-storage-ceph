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

#include "rgw_dedup_cluster.h"
#include "rgw_dedup.h"
#include "rgw_dedup_epoch.h"
#include "rgw_common.h"
#include "rgw_dedup_store.h"
#include "include/rados/rados_types.hpp"
#include "include/rados/buffer.h"
#include "include/rados/librados.hpp"
#include "svc_zone.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/config.h"
#include "common/Cond.h"
#include "common/debug.h"
#include "common/errno.h"
#include "rgw_common.h"
#include "include/denc.h"
#include "rgw_sal.h"
#include "driver/rados/rgw_sal_rados.h"
#include <cstdlib>
#include <ctime>
#include <string>

namespace rgw::dedup {
  // 多个网关通过同一个控制对象的属性协商扫描轮次。
  const char* DEDUP_EPOCH_TOKEN = "EPOCH_TOKEN";
  // 控制消息另用观察对象广播，轮次属性更新不会自动触发通知。
  const char* DEDUP_WATCH_OBJ = "DEDUP_WATCH_OBJ";

  // 心跳超过三十秒才计超时，此值不控制分片锁的有效期。
  static constexpr unsigned EPOCH_MAX_LOCK_DURATION_SEC = 30;
  struct shard_progress_t;
  static int collect_shard_stats(rgw::sal::RadosStore *store,
                                 const DoutPrefixProvider *dpp,
                                 utime_t epoch_time,
                                 unsigned shards_count,
                                 const char *prefix,
                                 bufferlist bl_arr[],
                                 struct shard_progress_t *sp_arr);

  // 第二计数的全一值保留给完成状态，不能作为普通心跳进度。
  const uint64_t SP_ALL_OBJECTS = ULLONG_MAX;
  // 领取时两个计数都从零开始。
  const uint64_t SP_NO_OBJECTS  = 0ULL;
  // 每个令牌以同一扩展属性承载最近一次进度快照。
  const char* SHARD_PROGRESS_ATTR = "shard_progress";

  //---------------------------------------------------------------------------
  // 取得当前区域的控制池上下文，供轮次、令牌和通知共用。
  static int get_control_ioctx(rgw::sal::RadosStore     *store,
                               const DoutPrefixProvider *dpp,
                               librados::IoCtx &ctl_ioctx /* OUT-PARAM */)
  {
    // 从存储驱动的区域服务读取控制池，避免把协调记录写到对象数据池。
    const auto& control_pool = store->svc()->zone->get_zone_params().control_pool;
    // 复用驱动持有的集群连接。
    auto rados_handle = store->getRados()->get_rados_handle();
    // 将调用方提供的上下文绑定到该池，失败时保留底层错误。
    int ret = rgw_init_ioctx(dpp, rados_handle, control_pool, ctl_ioctx);
    if (unlikely(ret < 0)) {
      ldpp_dout(dpp, 1) << __func__ << "::ERR: failed rgw_init_ioctx() for control_pool ret="
                        << ret << "::" << cpp_strerror(-ret) << dendl;
    }
    return ret;
  }

  //---------------------------------------------------------------------------
  // 从共享属性读取完整轮次，只有解码成功才能使用输出参数。
  static int get_epoch(rgw::sal::RadosStore     *store,
                       const DoutPrefixProvider *dpp,
                       dedup_epoch_t *p_epoch, /* OUT */
                       const char *caller)
  {
    librados::IoCtx ctl_ioctx;
    // 无法打开控制池时直接退出，保留与属性缺失不同的错误。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    std::string oid(DEDUP_EPOCH_TOKEN);
    bufferlist bl;
    // 从固定令牌读取属性，返回值为实际取到的字节数或负错误码。
    ret = ctl_ioctx.getxattr(oid, RGW_DEDUP_ATTR_EPOCH, bl);
    // 只有非空载荷才包含可尝试解码的轮次。
    if (ret > 0) {
      try {
        auto p = bl.cbegin();
        // 解码失败可能已改写部分字段，调用方须丢弃本次结果。
        decode(*p_epoch, p);
      }catch (const buffer::error&) {
        ldpp_dout(dpp, 0) << __func__ << "::failed epoch decode!" << dendl;
        // 将格式错误与可初始化的空属性区分开。
        return -EINVAL;
      }
      if (caller) {
        ldpp_dout(dpp, 10) << __func__ << "::"<< caller<< "::" << *p_epoch << dendl;
      }
      return 0;
    }
    else {
      // zero length read means no data
      // 空属性统一视为无数据，其他读取错误原样上交。
      if (ret == 0) {
        ret = -ENODATA;
      }
      ldpp_dout(dpp, 5) << __func__ << "::" << (caller ? caller : "")
                        << "::failed ctl_ioctx.getxattr(RGW_DEDUP_ATTR_EPOCH) with: "
                        << cpp_strerror(-ret) << ", ret=" << ret << dendl;
      return ret;
    }
  }

  //---------------------------------------------------------------------------
  // 为尚无轮次的控制对象初始化估算记录，已有有效记录时接受现值。
  static int set_epoch(rgw::sal::RadosStore *store,
                       const std::string &cluster_id,
                       const DoutPrefixProvider *dpp,
                       work_shard_t num_work_shards,
                       md5_shard_t num_md5_shards)
  {
    librados::IoCtx ctl_ioctx;
    // 控制池不可用时不尝试创建轮次对象。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    std::string oid(DEDUP_EPOCH_TOKEN);
    ldpp_dout(dpp, 10) << __func__ << "::oid=" << oid << dendl;
    // 排他创建只保护对象的建立，属性仍可能由另一网关抢先初始化。
    bool exclusive = true; // block overwrite of old objects
    ret = ctl_ioctx.create(oid, exclusive);
    if (ret == 0) {
      ldpp_dout(dpp, 10) << __func__ << "::successfully created Epoch object!" << dendl;
      // now try and take ownership
    }
    // 对象已经存在也继续比较属性，兼容对象已建但尚未写值的情况。
    else if (ret == -EEXIST) {
      ldpp_dout(dpp, 10) << __func__ << "::Epoch object exists -> trying to take over" << dendl;
      // try and take ownership
    }
    else{
      ldpp_dout(dpp, 1) << __func__ << "::ERROR: failed to create " << oid
                        <<" with: "<< cpp_strerror(-ret) << ", ret=" << ret <<dendl;
      // 其他创建错误直接返回，不再发属性操作。
      return ret;
    }

    // 初始序号为零，成员身份不进入轮次记录。
    uint32_t serial = 0;
    dedup_req_type_t dedup_type = dedup_req_type_t::DEDUP_TYPE_ESTIMATE;
    // 以当前墙钟时间和传入的两组规模构造首次快照。
    dedup_epoch_t new_epoch = { serial, dedup_type, ceph_clock_now(),
                                num_work_shards, num_md5_shards };
    bufferlist new_epoch_bl, empty_bl;
    // 按后续条件比较使用的同一格式序列化。
    encode(new_epoch, new_epoch_bl);
    librados::ObjectWriteOperation op;
    // 把空值比较和设置放入同一对象操作，避免覆盖并发写入的轮次。
    op.cmpxattr(RGW_DEDUP_ATTR_EPOCH, CEPH_OSD_CMPXATTR_OP_EQ, empty_bl);
    op.setxattr(RGW_DEDUP_ATTR_EPOCH, new_epoch_bl);

    ldpp_dout(dpp, 10) << __func__ << "::send EPOCH CLS" << dendl;
    // 同步提交条件写，只有返回零才确认这次写入成功。
    ret = ctl_ioctx.operate(oid, &op);
    if (ret == 0) {
      ldpp_dout(dpp, 10) << __func__ << "::Epoch object was written" << dendl;
    }
    // TBD: must check for failure caused by an existing EPOCH xattr!
    // probably best to read attribute from epoch!
    // 条件失配时不能假定已有值可用，必须重新读取并解码。
    else if (ret == -ECANCELED) {
      dedup_epoch_t epoch;
      // 以重读结果为准，成功时无需把已有参数改成本地提议。
      ret = get_epoch(store, dpp, &epoch, __func__);
      if (ret == 0) {
        ldpp_dout(dpp, 10) << __func__ << "::Accept existing Epoch object" << dendl;
      }
      return ret;
    }
    else {
      ldpp_dout(dpp, 5) << __func__ << "::ERR: failed ctl_ioctx.operate("
                        << oid << "), err is " << cpp_strerror(-ret) << dendl;
    }
    // 其他存储错误不在初始化函数内重试。
    return ret;
  }

  //---------------------------------------------------------------------------
  // 用先前读到的完整快照为条件发布新轮次，防止迟到的提议覆盖新值。
  static int swap_epoch(rgw::sal::RadosStore     *store,
                        const DoutPrefixProvider *dpp,
                        const dedup_epoch_t *p_old_epoch,
                        dedup_req_type_t dedup_type,
                        work_shard_t num_work_shards,
                        md5_shard_t num_md5_shards)
  {
    librados::IoCtx ctl_ioctx;
    // 未能取得控制池上下文时保留原轮次。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 重新取时间并递增序号，重启和补充分片规模都会执行这一步。
    dedup_epoch_t new_epoch = { p_old_epoch->serial + 1, dedup_type,
                                ceph_clock_now(), num_work_shards, num_md5_shards};
    bufferlist old_epoch_bl, new_epoch_bl, err_bl;
    // 旧编码用于比较，新编码在比较通过后替换整个属性。
    encode(*p_old_epoch, old_epoch_bl);
    encode(new_epoch, new_epoch_bl);
    librados::ObjectWriteOperation op;
    // 将比较和替换合并为单对象原子操作，不依赖分片锁。
    op.cmpxattr(RGW_DEDUP_ATTR_EPOCH, CEPH_OSD_CMPXATTR_OP_EQ, old_epoch_bl);
    op.setxattr(RGW_DEDUP_ATTR_EPOCH, new_epoch_bl);

    ldpp_dout(dpp, 10) << __func__ << "::send EPOCH CLS" << dendl;
    std::string oid(DEDUP_EPOCH_TOKEN);
    // 条件冲突和其他写错误都交给调用路径决定是否重读。
    ret = ctl_ioctx.operate(oid, &op);
    if (ret != 0) {
      ldpp_dout(dpp, 5) << __func__ << "::ERR: failed ctl_ioctx.operate("
                        << oid << "), err is " << cpp_strerror(-ret) << dendl;
    }

    return ret;
  }

  //---------------------------------------------------------------------------
  // 一个令牌的进度快照同时表示初次领取、周期心跳或最终完成。
  struct shard_progress_t {
    // 默认快照尚无所有者或统计，供解码前占位。
    shard_progress_t() {
      // init an empty object
      // 两个计数均为零，尚未出现完成哨兵。
      this->progress_a = SP_NO_OBJECTS;
      this->progress_b = SP_NO_OBJECTS;
      this->completed  = false;

      // set all timers to now
      // 默认构造的时间为零，实际领取时才会记录当前时刻。
      this->creation_time   = utime_t();
      this->completion_time = utime_t();
      this->update_time     = utime_t();

      // owner and stats_bl are empty until set
    }

    // 以成员标识和本次计数生成快照，完成时才附带最终统计。
    shard_progress_t(uint64_t _progress_a,
                     uint64_t _progress_b,
                     bool _completed,
                     const std::string &_owner,
                     const bufferlist  &_stats_bl) : owner(_owner), stats_bl(_stats_bl) {
      this->progress_a  = _progress_a;
      this->progress_b  = _progress_b;
      this->completed   = _completed;

      // 同一次快照中的各个时间字段共用一次时钟采样。
      utime_t now = ceph_clock_now();
      this->update_time = now;

      // 双零进度给出初始创建时间，心跳写入方还会恢复真实领取时间。
      if (_progress_a == SP_NO_OBJECTS && _progress_b == SP_NO_OBJECTS) {
        this->creation_time = now;
      }
      // 完成时间与最后更新时间相同，普通心跳不会填写它。
      if (_completed) {
        this->completion_time = now;
      }
    }

    // 以第二计数的保留值判断完成，同时断言布尔标志与之相符。
    bool is_completed() const {
      if (this->progress_b == SP_ALL_OBJECTS) {
        // 若只有完成哨兵而缺少完成标志，视为内部状态不一致。
        ceph_assert(this->completed);
        return true;
      }
      else {
        // 普通进度不能同时声明完成。
        ceph_assert(!this->completed);
        return false;
      }
    }

    // 两个时间相等表示尚未观察到后续更新，即使成员已经持锁。
    bool was_not_started() const {
      return (this->creation_time == this->update_time);
    }

    // 工作阶段记录已扫对象数，摘要阶段记录已装入对象数。
    uint64_t    progress_a;
    // 工作心跳填零，摘要心跳填已处理数，两者完成时均改写为哨兵。
    uint64_t    progress_b;
    // 与第二计数配对编码的完成标志。
    bool        completed;
    // 最后一次生成快照的墙钟时间，用于检测心跳停滞。
    utime_t     update_time;
    // 首次领取分片的时间，后续快照沿用该值。
    utime_t     creation_time;
    // 仅完成快照具有有效的结束时间。
    utime_t     completion_time;
    // 领取网关生成的成员标识，与独占锁凭据分开保存。
    std::string owner;
    // 内嵌工作或摘要统计，初始记录和心跳使用空载荷。
    bufferlist  stats_bl;
  };

  //---------------------------------------------------------------------------
  std::ostream& operator<<(std::ostream &out, shard_progress_t& sp)
  {
    out << (sp.completed ? " + ::" : " - ::");
    out << sp.owner << "::[" << sp.progress_a << ", " << sp.progress_b << "]";
    out << "::creation: " << sp.creation_time;
    out << "::update: " << sp.update_time;
    out << "::completion: " << sp.completion_time;
    return out;
  }

  //---------------------------------------------------------------------------
  // 以同一版本格式写入三种进度，读取方无需分开取时间和状态。
  void encode(const shard_progress_t& sp, ceph::bufferlist& bl)
  {
    ENCODE_START(1, 1, bl);
    // 先保存两个计数和完成标志，供阶段等待方判断。
    encode(sp.progress_a, bl);
    encode(sp.progress_b, bl);
    encode(sp.completed, bl);
    // 时间按创建、完成、更新排列，与结构体声明顺序不同。
    encode(sp.creation_time, bl);
    encode(sp.completion_time, bl);
    encode(sp.update_time, bl);
    // 末尾附成员标识和阶段专用统计载荷。
    encode(sp.owner, bl);
    encode(sp.stats_bl, bl);
    ENCODE_FINISH(bl);
  }

  //---------------------------------------------------------------------------
  // 按属性编码顺序恢复快照，解码异常由轮询方处理。
  void decode(shard_progress_t & sp, ceph::bufferlist::const_iterator& bl)
  {
    DECODE_START(1, bl);
    // 读回计数和标志后仍需由完成检查验证两者一致。
    decode(sp.progress_a, bl);
    decode(sp.progress_b, bl);
    decode(sp.completed, bl);
    // 恢复领取和最后更新时间，供区分初始状态与心跳超时。
    decode(sp.creation_time, bl);
    decode(sp.completion_time, bl);
    decode(sp.update_time, bl);
    // 保留内层统计的原始编码，等待阶段无需展开统计。
    decode(sp.owner, bl);
    decode(sp.stats_bl, bl);
    DECODE_FINISH(bl);
  }

  //==========================================================================

  //---------------------------------------------------------------------------
  // 开始新一轮协商前清除本地进度，不改写控制池。
  void cluster::clear()
  {
    // 两类令牌都从编号零开始寻找。
    d_curr_md5_shard = 0;
    d_curr_worker_shard = 0;

    // 重置累计完成数，避免把上一轮结果计入新任务。
    d_num_completed_workers = 0;
    d_num_completed_md5 = 0;

    // 将两张按分片编号索引的状态表恢复为待确认。
    memset(d_completed_workers, TOKEN_STATE_PENDING, sizeof(d_completed_workers));
    memset(d_completed_md5, TOKEN_STATE_PENDING, sizeof(d_completed_md5));
  }


  // 独占锁凭据使用十五个随机字符。
  static constexpr auto COOKIE_LEN = 15;
  // 成员标识单独生成，长度同为十五个字符。
  static constexpr auto CLUSTER_ID_LEN = 15;
  //---------------------------------------------------------------------------
  // 构造后台协调器时生成本实例身份，实际访问存储时再传入驱动。
  cluster::cluster(const DoutPrefixProvider *_dpp,
                   CephContext *cct,
                   rgw::sal::Driver* driver):
    dpp(_dpp),
    // 锁凭据随实例复用，各分片依靠不同锁对象隔离。
    d_lock_cookie(gen_rand_alphanumeric(cct, COOKIE_LEN)),
    // 进度中只记录独立生成的成员名。
    d_cluster_id (gen_rand_alphanumeric(cct, CLUSTER_ID_LEN))
  {
    // 初始化游标和状态数组，尚未领取任何分片。
    clear();
  }

  //---------------------------------------------------------------------------
  // 协商本轮统一的分片数，清理旧令牌并核实两阶段都已备齐。
  int cluster::reset(rgw::sal::RadosStore *store,
                     dedup_epoch_t *p_epoch,
                     work_shard_t num_work_shards,
                     md5_shard_t num_md5_shards)
  {
    ldpp_dout(dpp, 10) << __func__ << "::REQ num_work_shards=" << num_work_shards
                       << "::num_md5_shards=" << num_md5_shards << dendl;
    // 即使轮次读取失败，上一轮的本地完成记录也已清空。
    clear();

    // 每次提议后都重新读取，只有共享属性中的规模才能用于分工。
    while (true) {
      // 读取失败直接交回后台初始化流程，不能沿用旧参数。
      int ret = get_epoch(store, dpp, p_epoch, __func__);
      if (ret != 0) {
        return ret;
      }
      // 两个数量都非零即采用已有方案，即使它与本地建议不同。
      if (p_epoch->num_work_shards && p_epoch->num_md5_shards) {
        ldpp_dout(dpp, 10) << __func__ << "::ACC num_work_shards=" << p_epoch->num_work_shards
                           << "::num_md5_shards=" << p_epoch->num_md5_shards << dendl;
        break;
      }
      // 本地也未提供任何数量时允许初始化流程结束等待。
      else if (!num_work_shards && !num_md5_shards) {
        ldpp_dout(dpp, 10) << __func__ << "::Init flow, no need to wait" << dendl;
        break;
      }
      else {
        // 保留请求模式并提议两组数量，无论写入成败都回到循环重读。
        ret = swap_epoch(store, dpp, p_epoch,
                         static_cast<dedup_req_type_t> (p_epoch->dedup_type),
                         num_work_shards, num_md5_shards);
      }
    }

    // 保存最终读到的时间，作为清理和后续加入判断的基准。
    d_epoch_time = p_epoch->time;
    // retry cleanup 3 times before declaring failure
    const unsigned RETRY_LIMIT = 3;
    int ret = 1;
    // 清理失败从头再扫，含首次在内最多尝试三次。
    for (unsigned i = 0; i < RETRY_LIMIT && ret != 0; i++) {
      ret = cleanup_prev_run(store);
    }
    // 最后一次仍失败就停止，避免直接复用未清理的令牌。
    if (ret != 0) {
      return ret;
    }

    // 分别尝试建立工作和摘要令牌，返回值不作为最终就绪依据。
    create_shard_tokens(store, p_epoch->num_work_shards, WORKER_SHARD_PREFIX);
    create_shard_tokens(store, p_epoch->num_md5_shards, MD5_SHARD_PREFIX);

    // 先检查全部工作令牌，缺任一项即向调用者返回错误。
    ret = verify_all_shard_tokens(store, p_epoch->num_work_shards,
                                  WORKER_SHARD_PREFIX);
    if (ret != 0) {
      return ret;
    }
    // 工作令牌可访问后，再以摘要令牌的检查结果结束初始化。
    return verify_all_shard_tokens(store, p_epoch->num_md5_shards,
                                   MD5_SHARD_PREFIX);
  }

  //---------------------------------------------------------------------------
  // 分页枚举控制池，只清理名称匹配且修改时间不晚于本轮的对象。
  int cluster::cleanup_prev_run(rgw::sal::RadosStore *store)
  {
    librados::IoCtx ctl_ioctx;
    // 打不开控制池时由上层的有限次清理循环决定是否再试。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 保存最近一次单对象错误，以便继续清理其余令牌。
    int error_code = 0;
    // 每页最多请求一百个名称，下一页沿用上次更新的游标。
    constexpr uint32_t max = 100;
    std::string marker;
    bool truncated = false;
    rgw::AccessListFilter filter{};
    unsigned deleted_count = 0, skipped_count  = 0;
    unsigned failed_count  = 0, no_entry_count = 0;
    // 只要上一页被截断就继续列举，单页名称向量每轮重建。
    do {
      std::vector<std::string> oids;
      // 从共享控制池取一页名称，后续还需排除非令牌对象。
      int ret = rgw_list_pool(dpp, ctl_ioctx, max, filter, marker, &oids, &truncated);
      // 列举返回不存在时结束遍历，仍保留此前单项错误。
      if (ret == -ENOENT) {
        ldpp_dout(dpp, 10) << __func__ << "::rgw_list_pool() ret == -ENOENT"<< dendl;
        break;
      }
      // 其他列举错误使游标进度不可用，立即中止本次清理。
      else if (ret < 0) {
        ldpp_dout(dpp, 1) << "failed rgw_list_pool()! ret=" << ret
                          << "::" << cpp_strerror(-ret) << dendl;
        return ret;
      }

      // 同页每个对象独立判断，允许其他网关同时参与清理。
      for (const std::string& oid : oids) {
        // 先按长度和两类前缀过滤，避免删除轮次及观察对象。
        if (shard_token_oid::legal_oid_name(oid) == false) {
          ldpp_dout(dpp, 10) << __func__ << "::skipping " << oid << dendl;
          skipped_count++;
          continue;
        }

        uint64_t size;
        struct timespec tspec;
        // 读取修改时间，以区分旧令牌与其他成员刚为本轮建立的令牌。
        ret = ctl_ioctx.stat2(oid, &size, &tspec);
        // 列举后对象已消失也达到清理目的，继续下一项。
        if (ret == -ENOENT) {
          ldpp_dout(dpp, 20) << __func__ << "::" << oid
                             << " was removed by others" << dendl;
          no_entry_count++;
          continue;
        }
        // 取不到可信时间时保留对象并记录错误。
        else if (ret != 0) {
          ldpp_dout(dpp, 10) << __func__ << "::failed ctl_ioctx.stat( "
                             << oid << " )" << dendl;
          error_code = ret;
          failed_count++;
          continue;
        }
        utime_t mtime(tspec);
        // 仅严格晚于轮次时间才跳过，相等也会进入删除路径。
        if (d_epoch_time < mtime) {
          ldpp_dout(dpp, 10) << __func__ << "::skipping new obj! "
                             << "::EPOCH={" << d_epoch_time.tv.tv_sec << ":" << d_epoch_time.tv.tv_nsec << "} "
                             << "::mtime={" << mtime.tv.tv_sec << ":" << mtime.tv.tv_nsec << "}" << dendl;
          skipped_count++;
          continue;
        }
        ldpp_dout(dpp, 10) << __func__ << "::removing object: " << oid << dendl;
        // 删除与先前查询分开提交，此处未附带对象版本比较。
        ret = ctl_ioctx.remove(oid);
        if (ret == 0) {
          deleted_count++;
        }
        // 查询后被其他成员先删掉视为已清理。
        else if (ret == -ENOENT) {
          ldpp_dout(dpp, 20) << __func__ << "::" << oid
                             << " was removed by others" << dendl;
          no_entry_count++;
          continue;
        }
        else {
          // 删除失败不阻断同页其余对象，最终让上层重试。
          error_code = ret;
          failed_count++;
          ldpp_dout(dpp, 10) << __func__ << "::failed ctl_ioctx.remove( " << oid
                             << " ), ret=" << ret << "::" << cpp_strerror(-ret) << dendl;
        }
      }
      ldpp_dout(dpp, 10) << __func__ << "::oids.size()=" << oids.size()
                         << "::deleted="  << deleted_count
                         << "::failed="   << failed_count
                         << "::no entry=" << no_entry_count
                         << "::skipped="  << skipped_count << dendl;
    } while (truncated);

    // 即使后续删除成功也保留先前记录的失败。
    return error_code;
  }

  //---------------------------------------------------------------------------
  // 为一个阶段逐号创建令牌，不覆盖其他成员已经取得的进度。
  int cluster::create_shard_tokens(rgw::sal::RadosStore *store,
                                   unsigned shards_count,
                                   const char *prefix)
  {
    librados::IoCtx ctl_ioctx;
    // 无法打开控制池时连创建循环也不能开始。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    shard_token_oid sto(prefix);
    // 按轮次中的分片总数生成从零开始的连续编号。
    for (unsigned shard = 0; shard < shards_count; shard++) {
      // 复用阶段前缀，仅替换当前编号。
      sto.set_shard(shard);
      std::string oid(sto.get_buff(), sto.get_buff_size());
      ldpp_dout(dpp, 15) << __func__ << "::creating object: " << oid << dendl;
      bool exclusive = true;
      // 排他创建空对象，此时还没有持有者和心跳。
      ret = ctl_ioctx.create(oid, exclusive);
      if (ret == 0) {
        ldpp_dout(dpp, 15) << __func__ << "::oid=" << oid << " was created!" << dendl;
      }
      // 同名令牌已经存在时保留它，后续由锁竞争决定归属。
      else if (ret == -EEXIST) {
        ldpp_dout(dpp, 15) << __func__ << "::failed ctl_ioctx.create("
                           << oid << ") -EEXIST!" << dendl;
      }
      else {
        // 单项创建错误只记日志，继续尝试余下编号。
        // TBD: can it happen legally ?
        ldpp_dout(dpp, 1) << __func__ << "::failed ctl_ioctx.create(" << oid
                          << ") with: " << ret  << "::" << cpp_strerror(-ret) << dendl;
      }
    }

    // 遍历结束不代表每项都已就绪，调用者另行逐项验证。
    return 0;
  }

  //---------------------------------------------------------------------------
  // 验证该阶段每个预期令牌都可查询，尚不检查锁及进度。
  int cluster::verify_all_shard_tokens(rgw::sal::RadosStore *store,
                                       unsigned shards_count,
                                       const char *prefix)
  {
    librados::IoCtx ctl_ioctx;
    // 控制池访问失败直接使本阶段验证失败。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    shard_token_oid sto(prefix);
    // 按与创建阶段相同的编号范围重建各令牌名。
    for (unsigned shard = 0; shard < shards_count; shard++) {
      sto.set_shard(shard);
      std::string oid(sto.get_buff(), sto.get_buff_size());
      ldpp_dout(dpp, 10) << __func__ << "::checking object: " << oid << dendl;

      uint64_t size;
      struct timespec tspec;
      // 这里只要求查询成功，不比较对象大小或修改时间。
      ret = ctl_ioctx.stat2(oid, &size, &tspec);
      // 首个失败立即返回，阻止后台在令牌不齐时开始分工。
      if (ret != 0) {
        ldpp_dout(dpp, 5) << __func__ << "::failed ctl_ioctx.stat( " << oid << " )"
                          << "::shards_count=" << shards_count << dendl;
        return ret;
      }
    }

    return 0;
  }

  //---------------------------------------------------------------------------
  // 后台达到心跳间隔时覆盖当前分片的未完成快照。
  int cluster::update_shard_token_heartbeat(rgw::sal::RadosStore *store,
                                            unsigned shard,
                                            uint64_t count_a,
                                            uint64_t count_b,
                                            const char *prefix)
  {
    librados::IoCtx ctl_ioctx;
    // 控制池不可用时返回错误，本次不会刷新共享时间。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 由调用方传入的阶段前缀和编号定位已领取的令牌。
    shard_token_oid sto(prefix, shard);
    std::string oid(sto.get_buff(), sto.get_buff_size());
    bufferlist empty_bl;
    // 普通心跳附带本实例标识及阶段计数，不携带统计结果。
    shard_progress_t sp(count_a, count_b, false, d_cluster_id, empty_bl);
    // 沿用领取时刻，使轮询方能区分首次记录和后续更新。
    sp.creation_time = d_token_creation_time;
    bufferlist sp_bl;
    // 编码整个快照，以一次属性写替换上一份进度。
    encode(sp, sp_bl);
    // 返回属性写结果，后台心跳调用点没有据此立即重试。
    return ctl_ioctx.setxattr(oid, SHARD_PROGRESS_ATTR, sp_bl);
  }

  //---------------------------------------------------------------------------
  // 以一次属性写同时发布完成状态和本阶段最终统计。
  int cluster::mark_shard_token_completed(rgw::sal::RadosStore *store,
                                          unsigned shard,
                                          uint64_t obj_count,
                                          const char *prefix,
                                          const bufferlist &bl)
  {
    librados::IoCtx ctl_ioctx;
    // 打开失败时外层已更新本地缓存，此处不会回退。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 选中刚处理完的分片，工作与摘要阶段使用各自前缀。
    shard_token_oid sto(prefix, shard);
    std::string oid(sto.get_buff(), sto.get_buff_size());
    ldpp_dout(dpp, 10) << __func__ << "::" << prefix << "::" << oid << dendl;

    // 即使处理对象数为零，第二计数的哨兵仍明确表示已完成。
    shard_progress_t sp(obj_count, SP_ALL_OBJECTS, true, d_cluster_id, bl);
    // 保留领取时间，使完成快照涵盖整个分片处理时段。
    sp.creation_time = d_token_creation_time;
    bufferlist sp_bl;
    // 将已编码的统计嵌入进度记录，供其他成员读取。
    encode(sp, sp_bl);
    // 写入成功后其他成员才可从属性观察到这次完成。
    ret = ctl_ioctx.setxattr(oid, SHARD_PROGRESS_ATTR, sp_bl);
    if (ret == 0) {
      ldpp_dout(dpp, 10) << __func__ << "::Done ctl_ioctx.setxattr(" << oid << ")"
                         << dendl;
    }
    else {
      ldpp_dout(dpp, 0) << __func__ << "::Failed ctl_ioctx.setxattr(" << oid
                        << ") ret=" << ret << "::" << cpp_strerror(-ret) << dendl;
    }

    // 原样返回发布结果，后台分片函数未用它覆盖处理结果。
    return ret;
  }

  //---------------------------------------------------------------------------
  // 顺序竞争一个分片，只有独占锁与初始进度写入均成功才交给后台。
  int32_t cluster::get_next_shard_token(rgw::sal::RadosStore *store,
                                        uint16_t start_shard,
                                        uint16_t max_shard,
                                        const char *prefix)
  {
    librados::IoCtx ctl_ioctx;
    // 控制池访问错误先以负值返回，外层再转换为无效编号。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // lock paramters:
    // 零时长的独占锁不会因心跳超时而自动释放。
    const utime_t     lock_duration;  // zero duration means lock doesn't expire
    const uint8_t     lock_flags = 0; // no flags
    const std::string lock_tag;       // no tag

    shard_token_oid sto(prefix);
    // 从上次成功编号的下一项开始，到该阶段数量上界为止。
    for (auto shard = start_shard; shard < max_shard; shard++) {
      // 各编号对应独立控制对象，不同成员可同时处理不同分片。
      sto.set_shard(shard);
      std::string oid(sto.get_buff(), sto.get_buff_size());
      ldpp_dout(dpp, 10) << __func__ << "::try garbbing " << oid << dendl;
      librados::ObjectWriteOperation op;
      // 要求令牌仍存在，避免加锁时重新创建已经清理的对象。
      op.assert_exists();
      // 以令牌名作锁名并携带实例凭据，同一分片只允许一个持有者。
      rados::cls::lock::lock(&op, oid, ClsLockType::EXCLUSIVE, d_lock_cookie,
                             lock_tag, "dedup_shard_token", lock_duration, lock_flags);
      // 将存在性检查与加锁一并同步提交，得到结果后才写进度。
      ret = rgw_rados_operate(dpp, ctl_ioctx, oid, std::move(op), null_yield);
      // 其他成员已占用时不等待，直接竞争后续编号。
      if (ret == -EBUSY) {
        // someone else took this token -> move to the next one
        ldpp_dout(dpp, 10) << __func__ << "::Failed lock. " << oid <<
          " is owned by other rgw" << dendl;
        continue;
      }
      // 令牌已被删除时跳过，不在领取路径重建它。
      else if (ret == -ENOENT) {
        // token is deleted - processing will stop the next time we try to read from the queue
        ldpp_dout(dpp, 5) << __func__ << "::" << oid
                          << " token doesn't exist, fail lock!" << dendl;
        continue;
      }
      // 其他锁错误也会跳过该项，遍历结束时不单独返回这些错误。
      else if (ret < 0) {
        // failed to lock for another reason, continue to process other queues
        ldpp_dout(dpp, 1) << __func__ << "::ERROR: failed to lock token: " << oid
                          << ":: ret=" << ret << "::" << cpp_strerror(-ret) << dendl;
        //has_error = true;
        continue;
      }
      ldpp_dout(dpp, 10) << __func__ << "::successfully locked " << oid << dendl;
      bufferlist empty_bl;
      // 取得锁后建立双零快照，供其他成员识别尚无后续心跳的状态。
      shard_progress_t sp(SP_NO_OBJECTS, SP_NO_OBJECTS, false, d_cluster_id, empty_bl);
      // 实例只缓存最近一次领取时间，后台须先处理完当前分片再领下一项。
      d_token_creation_time = sp.creation_time;
      bufferlist sp_bl;
      // 编码初始快照，加锁与写属性是两次独立操作。
      encode(sp, sp_bl);
      ret = ctl_ioctx.setxattr(oid, SHARD_PROGRESS_ATTR, sp_bl);
      // 写成功才返回编号，失败会继续循环且这里没有显式解锁。
      if (ret == 0) {
        ldpp_dout(dpp, 10) << __func__ << "::SUCCESS!::" << oid << dendl;
        return shard;
      }
    }

    // 没有可交付的令牌时返回哨兵，不能据此断定所有任务已完成。
    return NULL_SHARD;
  }

  //---------------------------------------------------------------------------
  // 为扫描桶索引的后台循环领取工作分片。
  work_shard_t cluster::get_next_work_shard_token(rgw::sal::RadosStore *store,
                                                  work_shard_t num_work_shards)
  {
    // 仅扫描工作令牌前缀下尚未越过的编号。
    int32_t shard = get_next_shard_token(store, d_curr_worker_shard,
                                         num_work_shards, WORKER_SHARD_PREFIX);
    // 先排除负错误及越界哨兵，再把编号交给无符号接口。
    if (shard >= 0 && shard < num_work_shards) {
      // 领取成功后游标越过此分片，本轮不再回头竞争。
      d_curr_worker_shard = shard + 1;
      return shard;
    }
    else {
      // 将访问失败与无可领取项统一报告给工作循环。
      return NULL_WORK_SHARD;
    }
  }

  //---------------------------------------------------------------------------
  // 为聚合候选记录的后台循环领取摘要分片。
  md5_shard_t cluster::get_next_md5_shard_token(rgw::sal::RadosStore *store,
                                                md5_shard_t num_md5_shards)
  {
    // 从独立的摘要游标开始，避免继承工作阶段的终点。
    int32_t shard = get_next_shard_token(store, d_curr_md5_shard, num_md5_shards,
                                         MD5_SHARD_PREFIX);
    // 只有有效编号才能推进下次领取位置。
    if (shard >= 0 && shard < num_md5_shards) {
      d_curr_md5_shard = shard + 1;
      return shard;
    }
    else {
      // 未能领取时结束本成员的摘要任务分配。
      return NULL_MD5_SHARD;
    }
  }

  //---------------------------------------------------------------------------
  // 轮询同一阶段尚未确认的令牌，为后台阶段等待提供状态码。
  int cluster::all_shard_tokens_completed(rgw::sal::RadosStore *store,
                                          unsigned shards_count,
                                          const char *prefix,
                                          uint16_t *p_num_completed,
                                          uint8_t completed_arr[])
  {
    librados::IoCtx ctl_ioctx;
    // 控制池不可访问时返回原始错误，尚未进入单令牌错误归类。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 记录最近的异常状态，遇到正常进行中的任务则优先返回稍后再试。
    int err_code = 0;
    unsigned count = 0;
    shard_token_oid sto(prefix);
    // 逐号复查未完成项，之前损坏或超时的记录仍可能恢复。
    for (unsigned shard = 0; shard < shards_count; shard++) {
      // 完成项直接计入本轮总数，包括本地已标记但发布失败的项。
      if (completed_arr[shard] == TOKEN_STATE_COMPLETED) {
        count++;
        continue;
      }

      // 对未缓存完成的编号重建控制对象名。
      sto.set_shard(shard);
      std::string oid(sto.get_buff(), sto.get_buff_size());
      ldpp_dout(dpp, 10) << __func__ << "::checking object: " << oid << dendl;
      bufferlist bl;
      // 从共享属性读取其他网关最后发布的进度。
      ret = ctl_ioctx.getxattr(oid, SHARD_PROGRESS_ATTR, bl);
      // 空载荷和读取失败都不能证明分片完成。
      if (unlikely(ret <= 0)) {
        if (ret != -ENODATA) {
          ldpp_dout(dpp, 10) << __func__ << "::failed ctl_ioctx.getxattr() ret="
                             << ret << "::" << cpp_strerror(-ret) << dendl;
        }
        // 尚未写入初始属性也归入异常状态，下一轮仍会重读。
        completed_arr[shard] = TOKEN_STATE_CORRUPTED;
        // all failures to get valid token state return ENODATA
        // 统一记为无数据，继续检查是否还有正常运行的分片。
        err_code = -ENODATA;
        continue;
      }

      shard_progress_t sp;
      try {
        auto p = bl.cbegin();
        // 解码完整快照后才判断完成或心跳状态。
        decode(sp, p);
      }
      // 损坏的编码与缺失属性一样留待后续轮询。
      catch (const buffer::error&) {
        ldpp_dout(dpp, 1) << __func__ << "::failed shard_progress_t decode!" << dendl;
        completed_arr[shard] = TOKEN_STATE_CORRUPTED;
        // all failures to get valid token state return ENODATA
        err_code = -ENODATA;
        continue;
      }

      // 完成哨兵与布尔标志一致时才将该项加入完成缓存。
      if (sp.is_completed()) {
        utime_t duration = sp.completion_time - sp.creation_time;
        // mark token completed;
        // 只累计首次观察到的完成项，下一轮从缓存直接跳过。
        (*p_num_completed)++;
        completed_arr[shard] = TOKEN_STATE_COMPLETED;
        ldpp_dout(dpp, 20) << __func__ << "::" << oid
                           << "::completed! duration=" << duration << dendl;
        count++;
      }
      // 领取后还没有新时间戳时直接等待，不进入三十秒超时判断。
      else if (sp.was_not_started()) {
        // token was not started yet
        // TBD:
        // If it is not locked we can process it (by why we skipped it)??
        // If locked, check when it was done and if timed-out
        ldpp_dout(dpp, 10) << __func__ << "::" << oid
                           << "::was not started, skipping" << dendl;
        // 即使之前已有异常项，当前仍有待推进的任务也优先返回可重试。
        return -EAGAIN;
      }
      else {
        // 已有后续心跳时才按最后更新时间计算停滞时长。
        static const utime_t heartbeat_timeout(EPOCH_MAX_LOCK_DURATION_SEC, 0);
        utime_t time_elapsed = ceph_clock_now() - sp.update_time;
        // 严格超过三十秒才标记超时，恰好三十秒仍继续等待。
        if (time_elapsed > heartbeat_timeout) {
          // lock expired -> try and break lock
          ldpp_dout(dpp, 5) << __func__ << "::" << oid
                            << "::expired lock, skipping:" << time_elapsed
                            << "::" << sp << dendl;
          // 这里只写本地超时状态，既未破锁也未重新领取。
          completed_arr[shard] = TOKEN_STATE_TIMED_OUT;
          err_code = -ETIME;
          continue;
        }
        else {
          // 心跳仍在时限内，通知后台稍后重查。
          return -EAGAIN;
        }
      }
    } // loop

    if (count < shards_count) {
      unsigned n = shards_count - count;
      ldpp_dout(dpp, 10) << __func__ << "::waiting for " << n << " tokens" << dendl;
    }
    // 无异常且未提前返回才为零，异常项之间保留最后写入的错误。
    return err_code;
  }

  //---------------------------------------------------------------------------
  static int collect_shard_stats(rgw::sal::RadosStore *store,
                                 const DoutPrefixProvider *dpp,
                                 utime_t epoch_time,
                                 unsigned shards_count,
                                 const char *prefix,
                                 bufferlist bl_arr[],
                                 shard_progress_t *sp_arr)
  {
    librados::IoCtx ctl_ioctx;
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    unsigned count = 0;
    cluster::shard_token_oid sto(prefix);
    for (unsigned shard = 0; shard < shards_count; shard++) {
      sto.set_shard(shard);
      std::string oid(sto.get_buff(), sto.get_buff_size());
      ldpp_dout(dpp, 20) << __func__ << "::checking object: " << oid << dendl;

      uint64_t size;
      struct timespec tspec;
      if (ctl_ioctx.stat2(oid, &size, &tspec) != 0) {
        ldpp_dout(dpp, 10) << __func__ << "::failed ctl_ioctx.stat( " << oid << " )"
                           << "::shards_count=" << shards_count << dendl;
        continue;
      }
      utime_t mtime(tspec);
      if (epoch_time > mtime) {
        ldpp_dout(dpp, 10) << __func__ << "::skipping old obj! "
                           << "::EPOCH={" << epoch_time.tv.tv_sec << ":" << epoch_time.tv.tv_nsec << "} "
                           << "::mtime={" << mtime.tv.tv_sec << ":" << mtime.tv.tv_nsec << "}" << dendl;
        continue;
      }

      shard_progress_t sp;
      bufferlist bl;
      ret = ctl_ioctx.getxattr(oid, SHARD_PROGRESS_ATTR, bl);
      if (ret > 0) {
        try {
          auto p = bl.cbegin();
          decode(sp, p);
          sp_arr[shard] = sp;
          count++;
        }
        catch (const buffer::error&) {
          ldpp_dout(dpp, 10) << __func__ << "::(1)failed shard_progress_t decode!" << dendl;
          return -EINVAL;
        }
      }
      else if (ret != -ENODATA) {
        ldpp_dout(dpp, 10) << __func__ << "::" << oid << "::failed getxattr() ret="
                           << ret << "::" << cpp_strerror(-ret) << dendl;
        continue;
      }
      bl_arr[shard] = sp.stats_bl;
    }

    if (count != shards_count) {
      ldpp_dout(dpp, 10) << __func__ << "::missing shards stats! we got "
                         << count << " / " << shards_count << dendl;
    }

    return count;
  }

  struct member_time_t {
    utime_t start_time;
    utime_t end_time;
    utime_t aggregated_time;
  };

  //---------------------------------------------------------------------------
  static void collect_single_shard_stats(const DoutPrefixProvider *dpp,
                                         std::map<std::string, member_time_t> &owner_map,
                                         const shard_progress_t sp_arr[],
                                         unsigned shard,
                                         bool *p_show_time,
                                         const char *name)
  {
    const utime_t null_time;
    const shard_progress_t &sp = sp_arr[shard];
    if (sp.creation_time == null_time || sp.completion_time == null_time) {
      *p_show_time = false;
      return;
    }

    const std::string &owner = sp.owner;
    utime_t duration = sp.completion_time - sp.creation_time;
    if (owner_map.find(owner) != owner_map.end()) {
      owner_map[owner].aggregated_time += duration;
      owner_map[owner].end_time = sp.completion_time;
    }
    else {
      owner_map[owner].start_time = sp.creation_time;
      owner_map[owner].aggregated_time = duration;
      owner_map[owner].end_time = sp.completion_time;
    }
    ldpp_dout(dpp, 10) << __func__ << "::Got " << name
                       << " stats for shard #" << shard << dendl;
  }

  //---------------------------------------------------------------------------
  static void show_incomplete_shards_fmt(bool has_incomplete_shards,
                                         unsigned num_shards,
                                         const shard_progress_t sp_arr[],
                                         Formatter *fmt)

  {
    if (!has_incomplete_shards) {
      return;
    }
    //utime_t now = ceph_clock_now();
    Formatter::ArraySection array_section{*fmt, "incomplete_shards"};
    for (unsigned shard = 0; shard < num_shards; shard++) {
      if (sp_arr[shard].is_completed()) {
        continue;
      }
      if (sp_arr[shard].was_not_started() ) {
        Formatter::ObjectSection object_section{*fmt, "pending shard:"};
        fmt->dump_unsigned("shard_id", shard);
        continue;
      }
      Formatter::ObjectSection object_section{*fmt, "shard_progress"};
      fmt->dump_unsigned("shard_id", shard);
      fmt->dump_string("owner", sp_arr[shard].owner);
      fmt->dump_unsigned("progress_a", sp_arr[shard].progress_a);
      fmt->dump_unsigned("progress_b", sp_arr[shard].progress_b);
      fmt->dump_stream("last updated") << sp_arr[shard].update_time;
      utime_t elapsed = sp_arr[shard].update_time - sp_arr[shard].creation_time;
      fmt->dump_unsigned("time elapsed (sec)", elapsed.tv.tv_sec);
    }
  }

  //---------------------------------------------------------------------------
  static utime_t show_time_func_fmt(const utime_t &start_time,
                                    bool show_time,
                                    const std::map<std::string, member_time_t> &owner_map,
                                    Formatter *fmt)
  {
    member_time_t all_members_time;
    all_members_time.start_time = start_time;
    all_members_time.end_time   = start_time;
    all_members_time.aggregated_time = utime_t();

    Formatter::ObjectSection section{*fmt, "time"};
    {
      Formatter::ArraySection array_section{*fmt, "per-shard time"};
      for (const auto& [owner, value] : owner_map) {
        uint32_t sec = value.end_time.tv.tv_sec - value.start_time.tv.tv_sec;
        fmt->dump_stream("member time")
          << owner << "::start time = [" << value.start_time.tv.tv_sec % 1000
          << ":" << value.start_time.tv.tv_nsec / (1000*1000) << "] "
          << "::aggregated time = " << value.aggregated_time.tv.tv_sec
          << "(" << sec << ") seconds";
        all_members_time.aggregated_time += value.aggregated_time;
        if (all_members_time.end_time < value.end_time) {
          all_members_time.end_time = value.end_time;
        }
      }
    }

    if (show_time) {
      uint32_t sec = all_members_time.end_time.tv.tv_sec - all_members_time.start_time.tv.tv_sec;

      Formatter::ObjectSection section{*fmt, "All shards time"};
      fmt->dump_stream("start time") << all_members_time.start_time;
      fmt->dump_stream("end time")
        << all_members_time.end_time << " (" << sec << " seconds total)";
      fmt->dump_unsigned("aggregated time (sec)", all_members_time.aggregated_time.tv.tv_sec);
    }

    return all_members_time.end_time;
  }

  //---------------------------------------------------------------------------
  static void show_dedup_ratio_estimate_fmt(const worker_stats_t &wrk_stats_sum,
                                            const md5_stats_t &md5_stats_sum,
                                            Formatter *fmt)
  {
    uint64_t s3_bytes_before = wrk_stats_sum.ingress_obj_bytes;
    uint64_t s3_dedup_bytes  = md5_stats_sum.big_objs_stat.dedup_bytes_estimate;
    uint64_t s3_bytes_after  = s3_bytes_before - s3_dedup_bytes;
    Formatter::ObjectSection section{*fmt, "dedup_ratio_estimate"};
    fmt->dump_unsigned("s3_bytes_before", s3_bytes_before);
    fmt->dump_unsigned("s3_bytes_after", s3_bytes_after);

    if (s3_bytes_before > s3_bytes_after && s3_bytes_after) {
      double dedup_ratio = (double)s3_bytes_before/s3_bytes_after;
      fmt->dump_float("dedup_ratio", dedup_ratio);
    }
    else {
      fmt->dump_float("dedup_ratio", 0);
    }
  }

  //---------------------------------------------------------------------------
  static void show_dedup_ratio_actual_fmt(const worker_stats_t &wrk_stats_sum,
                                          const md5_stats_t    &md5_stats_sum,
                                          Formatter *fmt)
  {
    uint64_t s3_bytes_before = wrk_stats_sum.ingress_obj_bytes;
    uint64_t s3_dedup_bytes  = (md5_stats_sum.deduped_objects_bytes +
                                md5_stats_sum.shared_manifest_dedup_bytes);
    uint64_t s3_bytes_after  = s3_bytes_before - s3_dedup_bytes;

    Formatter::ObjectSection section{*fmt, "dedup_ratio_actual"};
    fmt->dump_unsigned("s3_bytes_before", s3_bytes_before);
    fmt->dump_unsigned("s3_bytes_after", s3_bytes_after);
    if (s3_bytes_before > s3_bytes_after && s3_bytes_after) {
      double dedup_ratio = (double)s3_bytes_before/s3_bytes_after;
      fmt->dump_float("dedup_ratio", dedup_ratio);
    }
    else {
      fmt->dump_float("dedup_ratio", 0);
    }
  }

  //---------------------------------------------------------------------------
  // command-line called from radosgw-admin.cc
  int cluster::collect_all_shard_stats(rgw::sal::RadosStore *store,
                                       Formatter *fmt,
                                       const DoutPrefixProvider *dpp)
  {
    dedup_epoch_t epoch;
    int ret = get_epoch(store, dpp, &epoch, "radosgw-admin dedup stats");
    if (ret != 0) {
      ldpp_dout(dpp, 10) << __func__ << "::failed get_epoch(), ret=" << ret << dendl;
      return ret;
    }

    Formatter::ObjectSection section{*fmt, "DEDUP STAT COUNTERS"};
    work_shard_t num_work_shards = epoch.num_work_shards;
    md5_shard_t  num_md5_shards  = epoch.num_md5_shards;

    unsigned completed_work_shards_count = 0;
    unsigned completed_md5_shards_count  = 0;
    utime_t md5_start_time;
    worker_stats_t wrk_stats_sum;
    {
      std::map<std::string, member_time_t> owner_map;
      bool show_time = true;
      std::vector<bufferlist> bl_arr(num_work_shards);
      std::vector<shard_progress_t> sp_arr(num_work_shards);
      int cnt = collect_shard_stats(store, dpp, epoch.time, num_work_shards,
                                    WORKER_SHARD_PREFIX, bl_arr.data(), sp_arr.data());
      if (cnt != num_work_shards && 0) {
        std::cerr << ">>>Partial work shard stats recived " << cnt << " / "
                  << num_work_shards << "\n" << std::endl;
      }
      bool has_incomplete_shards = false;
      for (unsigned shard = 0; shard < num_work_shards; shard++) {
        if (bl_arr[shard].length() == 0) {
          has_incomplete_shards = true;
          continue;
        }
        completed_work_shards_count++;
        worker_stats_t stats;
        try {
          auto p = bl_arr[shard].cbegin();
          decode(stats, p);
          wrk_stats_sum += stats;
        }catch (const buffer::error&) {
          // TBD: can we use std::cerr or should we use formatter ??
          std::cerr << __func__ << "::(2)failed worker_stats_t decode #" << shard << std::endl;
          continue;
        }
        collect_single_shard_stats(dpp, owner_map, sp_arr.data(), shard, &show_time, "WORKER");
      }
      Formatter::ObjectSection worker_stats(*fmt, "worker_stats");
      wrk_stats_sum.dump(fmt, num_work_shards);
      show_incomplete_shards_fmt(has_incomplete_shards, num_work_shards, sp_arr.data(), fmt);
      md5_start_time = show_time_func_fmt(epoch.time, show_time, owner_map, fmt);
    }

    if (completed_work_shards_count == num_work_shards) {
      std::map<std::string, member_time_t> owner_map;
      bool show_time = true;
      md5_stats_t md5_stats_sum;
      std::vector<bufferlist> bl_arr(num_md5_shards);
      std::vector<shard_progress_t> sp_arr(num_md5_shards);
      int cnt = collect_shard_stats(store, dpp, epoch.time, num_md5_shards,
                                    MD5_SHARD_PREFIX, bl_arr.data(), sp_arr.data());
      if (cnt != num_md5_shards && 0) {
        std::cerr << ">>>Partial MD5_SHARD stats recived " << cnt << " / "
                  << num_md5_shards << "\n" << std::endl;
      }
      bool has_incomplete_shards = false;
      for (unsigned shard = 0; shard < num_md5_shards; shard++) {
        if (bl_arr[shard].length() == 0) {
          has_incomplete_shards = true;
          continue;
        }
        completed_md5_shards_count++;
        md5_stats_t stats;
        try {
          auto p = bl_arr[shard].cbegin();
          decode(stats, p);
          md5_stats_sum += stats;
        }catch (const buffer::error&) {
          // TBD: can we use std::cerr or should we use formatter ??
          std::cerr << __func__ << "::failed md5_stats_t decode #" << shard << std::endl;
          continue;
        }
        collect_single_shard_stats(dpp, owner_map, sp_arr.data(), shard, &show_time, "MD5");
      }
      {
        Formatter::ObjectSection outer(*fmt, "md5_stats");
        md5_stats_sum.dump(fmt);
        show_incomplete_shards_fmt(has_incomplete_shards, num_md5_shards, sp_arr.data(), fmt);
        show_time_func_fmt(md5_start_time, show_time, owner_map, fmt);
      }
      show_dedup_ratio_estimate_fmt(wrk_stats_sum, md5_stats_sum, fmt);
      show_dedup_ratio_actual_fmt(wrk_stats_sum, md5_stats_sum, fmt);
    }

    fmt->dump_bool("completed", (completed_md5_shards_count == num_md5_shards));
    return 0;
  }

  //---------------------------------------------------------------------------
  // 在共享观察对象上订阅控制消息，后台实例持有回调和句柄。
  int cluster::watch_reload(rgw::sal::RadosStore *store,
                            const DoutPrefixProvider* dpp,
                            uint64_t *p_watch_handle,
                            librados::WatchCtx2 *ctx)
  {
    librados::IoCtx ctl_ioctx;
    // 订阅必须使用与通知发送方相同的控制池。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    const std::string & oid = DEDUP_WATCH_OBJ;
    // create the object to watch (object may already exist)
    bool exclusive = true;
    // 首个成员创建观察对象，后来的成员可以复用它。
    ret = ctl_ioctx.create(oid, exclusive);
    if (ret == 0) {
      ldpp_dout(dpp, 10) << "dedup_bg::watch_reload():" << oid
                         << " was created!" << dendl;
    }
    // 对象已存在不妨碍另一个网关注册自己的回调。
    else if (ret == -EEXIST) {
      ldpp_dout(dpp, 5) << __func__ << "::"<< oid << " exists" << dendl;
    }
    else {
      ldpp_dout(dpp, 1) << "dedup_bg::watch_reload(): failed ctl_ioctx.create("
                        << oid << ") ret=" << ret << "::" << cpp_strerror(-ret) << dendl;
      // 其他创建失败直接结束，不对不可用对象注册观察。
      return ret;
    }

    // 将后续通知交给调用方持有的回调，并写出本次订阅句柄。
    ret = ctl_ioctx.watch2(oid, p_watch_handle, ctx);
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "dedup_bg::watch_reload(): failed watch2() " << oid
                        << ". error: " << cpp_strerror(-ret) << dendl;
      // 注册失败清空句柄，后台注销路径据此跳过无效订阅。
      *p_watch_handle = 0;
      return ret;
    }
    ldpp_dout(dpp, 5) << "dedup_bg::watch_reload(): Started watching "
                      << oid << "::watch_handle=" << *p_watch_handle << dendl;
    return 0;
  }

  //---------------------------------------------------------------------------
  // 退出或重建观察时按句柄移除本成员的订阅。
  int cluster::unwatch_reload(rgw::sal::RadosStore *store,
                              const DoutPrefixProvider* dpp,
                              uint64_t watch_handle)
  {
    librados::IoCtx ctl_ioctx;
    // 无法获取控制池时未执行注销，向调用者返回原因。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // 仅撤销该句柄，不删除其他成员仍在观察的对象。
    ret = ctl_ioctx.unwatch2(watch_handle);
    // 注销错误直接上交，此处不等待在途回调排空。
    if (ret < 0) {
      ldpp_dout(dpp, 1) << "dedup_bg::unwatch_reload() failed unwatch2() "
                        << DEDUP_WATCH_OBJ << "::" << cpp_strerror(-ret) << dendl;
      return ret;
    }
    return 0;
  }

  //---------------------------------------------------------------------------
  // 观察回调用通知编号和订阅凭据应答这一次控制请求。
  int cluster::ack_notify(rgw::sal::RadosStore *store,
                          const DoutPrefixProvider *dpp,
                          const control_t *p_ctl,
                          uint64_t notify_id,
                          uint64_t cookie,
                          int status)
  {
    librados::IoCtx ctl_ioctx;
    // 取不到控制池时无法回送状态，直接返回错误。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    ldpp_dout(dpp, 5) << __func__ << "::status=" << status << dendl;
    bufferlist reply_bl;
    // 先写命令处理结果，发送方按同一顺序读取。
    ceph::encode(status, reply_bl);
    // 再附上本成员的控制状态，供限流查询使用。
    encode(*p_ctl, reply_bl);
    // 向指定通知回送载荷，这里不验证发起端是否收到。
    ctl_ioctx.notify_ack(DEDUP_WATCH_OBJ, notify_id, cookie, reply_bl);

    return 0;
  }

  //---------------------------------------------------------------------------
  static void report_throttle_state(const struct rgw::dedup::control_t &ctl,
                                    Formatter *fmt)
  {
    Formatter::ObjectSection section{*fmt, "throttle"};
    fmt->dump_bool("bucket_index_throttle_enabled",
                   !ctl.bucket_index_throttle.is_disabled());
    if (!ctl.bucket_index_throttle.is_disabled()) {
      fmt->dump_unsigned("bucket_index_throttle",
                         ctl.bucket_index_throttle.get_max_calls_per_second());
    }
    fmt->dump_bool("metadata_throttle_enabled",
                   !ctl.metadata_access_throttle.is_disabled());
    if (!ctl.metadata_access_throttle.is_disabled()) {
      fmt->dump_unsigned("metadata_throttle",
                         ctl.metadata_access_throttle.get_max_calls_per_second());
    }
  }

  //---------------------------------------------------------------------------
  // command-line called from radosgw-admin.cc
  // 广播已经组装的控制消息，并逐一检查返回的成员应答。
  int cluster::dedup_control_bl(rgw::sal::RadosStore *store,
                                const DoutPrefixProvider *dpp,
                                urgent_msg_t urgent_msg,
                                bufferlist urgent_msg_bl,
                                Formatter *fmt,
                                optional_yield y)
  {
    librados::IoCtx ctl_ioctx;
    // 打不开控制池时不发送消息，调用方直接收到错误。
    int ret = get_control_ioctx(store, dpp, ctl_ioctx);
    if (unlikely(ret != 0)) {
      return ret;
    }

    // unlimited timeout
    // 超时参数以毫秒计，这里传零给通知接口。
    const uint64_t timeout_ms = 0;
    bufferlist reply_bl;
    // 传递调用方的让出上下文，通知返回后再解析汇总应答。
    ret = rgw_rados_notify(dpp, ctl_ioctx, DEDUP_WATCH_OBJ, urgent_msg_bl,
                           timeout_ms, &reply_bl, y);
    // 通知操作失败时不继续解析可能不完整的回复。
    if (ret < 0) {
      ldpp_dout(dpp, 1) << __func__ << "::failed rgw_rados_notify("
                        << DEDUP_WATCH_OBJ << ")::err="<<cpp_strerror(-ret) << dendl;
      return ret;
    }
    std::vector<librados::notify_ack_t> acks;
    std::vector<librados::notify_timeout_t> timeouts;
    // 将正常应答与未及时应答的观察者分开。
    ctl_ioctx.decode_notify_response(reply_bl, &acks, &timeouts);
    // 任一成员超时即返回可重试错误，已执行的命令不会回滚。
    if (timeouts.size() > 0) {
      ldpp_dout(dpp, 1) << __func__ << "::failed rgw_rados_notify("
                        << DEDUP_WATCH_OBJ << ")::timeout error" << dendl;
      return -EAGAIN;
    }

    bool throttle_reported = false;
    // 逐份核对状态，空应答列表会直接走到成功返回。
    for (auto& ack : acks) {
      try {
        ldpp_dout(dpp, 20) << __func__ << "::ACK: notifier_id=" << ack.notifier_id
                           << "::cookie=" << ack.cookie << dendl;
        auto iter = ack.payload_bl.cbegin();
        // 按应答协议先取成员的处理结果，再取控制快照。
        ceph::decode(ret, iter);
        struct rgw::dedup::control_t ctl;
        decode(ctl, iter);
        ldpp_dout(dpp, 10) << __func__ << "::++ACK::ctl=" << ctl << "::ret=" << ret << dendl;
        // 限流命令只展示首份快照，其余成员仍需检查返回码。
        if (urgent_msg == URGENT_MSG_THROTTLE && !throttle_reported) {
          // 只有限流报告分支要求提供格式化输出对象。
          ceph_assert(fmt);
          // report only once
          report_throttle_state(ctl, fmt);
          throttle_reported = true;
        }
      // 任一载荷无法解码即拒绝这批应答。
      } catch (buffer::error& err) {
        ldpp_dout(dpp, 1) << __func__ << "::failed decoding notify acks" << dendl;
        return -EINVAL;
      }
      // 首个非零成员状态直接返回，不再检查余下应答。
      if (ret != 0) {
        ldpp_dout(dpp, 1) << __func__ << "::Bad notify ack, ret=" << ret
                          << "::err=" << cpp_strerror(-ret) << dendl;
        return ret;
      }
    }
    ldpp_dout(dpp, 10) << __func__ << "::finished successfully!" << dendl;
    // 重启通知成功只反映应答结果，后台分片仍需另行执行。
    return 0;
  }

  //---------------------------------------------------------------------------
  // command-line called from radosgw-admin.cc
  // 为简单控制请求生成只含命令字的通知载荷。
  int cluster::dedup_control(rgw::sal::RadosStore *store,
                             const DoutPrefixProvider *dpp,
                             urgent_msg_t urgent_msg,
                             optional_yield y)
  {
    ldpp_dout(dpp, 10) << __func__ << "::dedup_control req = "
                       << get_urgent_msg_names(urgent_msg) << dendl;
    // 仅接受列出的四种命令，限流参数必须经带载荷的接口发送。
    if (urgent_msg != URGENT_MSG_RESUME  &&
        urgent_msg != URGENT_MSG_PASUE   &&
        urgent_msg != URGENT_MSG_RESTART &&
        urgent_msg != URGENT_MSG_ABORT) {
      ldpp_dout(dpp, 1) << __func__ << "::illegal urgent_msg="<< urgent_msg << dendl;
      return -EINVAL;
    }

    bufferlist urgent_msg_bl;
    // 此处即使传入重启也不附过滤标记，扫描重启入口会另行组包。
    ceph::encode(urgent_msg, urgent_msg_bl);
    // 复用广播及应答检查，无需限流输出对象。
    return dedup_control_bl(store, dpp, urgent_msg, urgent_msg_bl, nullptr, y);
  }

  //---------------------------------------------------------------------------
  // command-line called from radosgw-admin.cc
  // 管理请求先停止旧任务，再发布新轮次并通知后台重新扫描。
  int cluster::dedup_restart_scan(rgw::sal::RadosStore *store,
                                  dedup_req_type_t dedup_type,
                                  const DoutPrefixProvider *dpp,
                                  const dedup_filter_t *p_filter,
                                  optional_yield y)
  {
    ldpp_dout(dpp, 1) << __func__ << "::dedup_type = " << dedup_type << dendl;

    dedup_epoch_t old_epoch;
    // store the previous epoch for cmp-swap
    // 在广播中止前保存旧值，防止等待期间其他请求推进轮次后被覆盖。
    int ret = get_epoch(store, dpp, &old_epoch, __func__);
    // 任意读取错误都会尝试初始化，随后必须重读成功才能继续。
    if (ret != 0) {
      // generate an empty epoch with zero counters
      std::string cluster_id("NULL_CLUSTER_ID");
      ldpp_dout(dpp, 1) << __func__ << "::set empty EPOCH using cluster_id: "
                        << cluster_id << dendl;
      // 尝试建立两个分片数均为零的占位记录，不直接采用写入返回码。
      set_epoch(store, cluster_id, dpp, 0, 0);
      // 重读也能取得并发初始化者写入的有效轮次。
      ret = get_epoch(store, dpp, &old_epoch, __func__);
      // 仍读不到旧值便无法安全替换，不再发送中止通知。
      if (ret) {
        return ret;
      }
    }

    // first abort all dedup work!
    // 先广播中止，活动成员的回调会等待后台确认或报告冲突。
    ret = dedup_control(store, dpp, URGENT_MSG_ABORT, y);
    // 中止失败不推进轮次，已停止的成员不会在这里自动恢复。
    if (ret != 0) {
      return ret;
    }
#if 0
    // then delete dedup-pool to ensure a clean start
    const rgw_pool& dedup_pool = store->svc()->zone->get_zone_params().dedup_pool;
    auto rados_handle = store->getRados()->get_rados_handle();
    ldpp_dout(dpp, 5) <<__func__ << "::delete pool: " << dedup_pool.name << dendl;
    rados_handle->pool_delete(dedup_pool.name.c_str());
#endif

    // 请求模式受完整去重编译开关约束，估算模式无需改写对象。
    ldpp_dout(dpp, 10) << __func__ << dedup_type << dendl;
#ifdef FULL_DEDUP_SUPPORT
    ceph_assert(dedup_type == dedup_req_type_t::DEDUP_TYPE_ESTIMATE ||
                dedup_type == dedup_req_type_t::DEDUP_TYPE_EXEC);
#else
    ceph_assert(dedup_type == dedup_req_type_t::DEDUP_TYPE_ESTIMATE);
#endif
    // 比较最初快照并将两组规模清零，留给后台成员重新协商。
    ret = swap_epoch(store, dpp, &old_epoch, dedup_type, 0, 0);
    // 只有本次条件替换成功才广播新一轮重启。
    if (ret == 0) {
      ldpp_dout(dpp, 10) << __func__ << "::Epoch object was reset" << dendl;

      // Build the RESTART bufferlist, optionally including the filter
      bufferlist urgent_msg_bl;
      // 接收回调先读取命令字，再读取是否附有过滤器。
      ceph::encode(URGENT_MSG_RESTART, urgent_msg_bl);
      // 存在标记只取决于指针，空指针通知后台清除旧规则。
      bool has_filter = (p_filter != nullptr);
      ceph::encode(has_filter, urgent_msg_bl);
      // 只有标记为真时消息尾部才有两组过滤规则。
      if (has_filter) {
        const auto& bucket_set = p_filter->get_bucket_filter();
        ldpp_dout(dpp, 20) << __func__ << "::bucket_set.size()="
                           << bucket_set.size() << dendl;
        for (const auto& name : bucket_set) {
          ldpp_dout(dpp, 20) << __func__ << "::bucket_set::" << name << dendl;
        }

        const auto& sc_vec = p_filter->get_storage_class_filter();
        ldpp_dout(dpp, 20) << __func__ << "::sc_vec.size()="
                           << sc_vec.size() << dendl;
        for (const auto& name : sc_vec) {
          ldpp_dout(dpp, 20) << __func__ << "::sc_vec::" << name << dendl;
        }

        // 把解析后的规则放进通知载荷，轮次属性本身不保存名单。
        encode(*p_filter, urgent_msg_bl);
      }
      // 返回重启广播结果，通知失败也不会撤销已发布的新轮次。
      return dedup_control_bl(store, dpp, URGENT_MSG_RESTART, urgent_msg_bl,
                              nullptr, y);
    }
    else {
      // 条件替换失败时不发送重启，之前的中止已发生。
      return ret;
    }
  }

  //---------------------------------------------------------------------------
  // 后台被重启请求唤醒后，检查本成员是否还能加入这轮扫描。
  bool cluster::can_start_new_scan(rgw::sal::RadosStore *store)
  {
    ldpp_dout(dpp, 10) << __func__ << "::epoch=" << d_epoch_time << dendl;
    dedup_epoch_t new_epoch;
    // 所有轮次读取错误都会放行这一关，后续初始化仍须读到有效记录。
    if (get_epoch(store, dpp, &new_epoch, nullptr) != 0) {
      ldpp_dout(dpp, 1) << __func__ << "::No Epoch Object::"
                        << "::scan can be restarted!\n\n\n" << dendl;
      // no epoch object exists -> we should start a new scan
      return true;
    }

    // 只按时间判断是否更新，序号变化本身不足以允许重启。
    if (new_epoch.time <= d_epoch_time) {
      if (new_epoch.time == d_epoch_time) {
        ldpp_dout(dpp, 10) << __func__ << "::Epoch hasn't change - > Do not restart scan!!" << dendl;
      }
      else {
        ldpp_dout(dpp, 1) << __func__ << " ::Do not restart scan!\n    epoch="
                          << d_epoch_time << "\nnew_epoch="<< new_epoch.time <<dendl;
      }
      // 与本地相同或更早的时间都拒绝再次加入。
      return false;
    }
    // allow members to join within a 30 sec limit
    // 以本机墙钟计算三十秒加入窗口，与分片心跳检查相互独立。
    utime_t limit = {30, 0};
    utime_t now = ceph_clock_now();
    ldpp_dout(dpp, 1) << __func__ << "\n::new_epoch=" << new_epoch.time
                      << "\n::now      =" << now << dendl;
    // 轮次年龄必须大于零且小于三十秒，两个边界都不放行。
    if ((now > new_epoch.time) && ((now - new_epoch.time) < limit)) {
      ldpp_dout(dpp, 1) << __func__ << "::Epoch is less than 30 seconds old!"
                        << " Restart scan\n\n\n" << dendl;
      return true;
    }
    ldpp_dout(dpp, 1) << "\n::new_epoch - now = " << (new_epoch.time - now)
                      << "\n::limit           = " << limit << dendl;

    if (new_epoch.time > now) {
      ldpp_dout(dpp, 1) << ":new_epoch > now = TRUE " << dendl;
    }
    // 未来时间、恰好当前时刻或过期的轮次均不启动扫描。
    return false;
  }
} // namespace rgw::dedup
