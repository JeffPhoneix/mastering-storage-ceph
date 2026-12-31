// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <optional>
#include <string>
#include <vector>
#include "common/ceph_time.h"
#include "include/utime.h"
#include "include/common_fwd.h"
#include "rgw_notify_event_type.h"
#include "common/async/yield_context.h"
#include "cls/2pc_queue/cls_2pc_queue_types.h"
#include "rgw_pubsub.h"

// forward declarations
namespace rgw { class SiteConfig; }
namespace rgw::sal {
    class RadosStore;
    class RGWObject;
}

class RGWRados;
struct rgw_obj_key;

namespace rgw::notify {

// initialize the notification manager
// notification manager is dequeuing the 2-phase-commit queues
// and send the notifications to the endpoints
// 初始化端点并启动后台队列管理器，重复初始化返回假。
bool init(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store,
          const rgw::SiteConfig& site);

// shutdown the notification manager
// 关闭端点并停止后台工作线程，尚未初始化时直接返回。
void shutdown();

// create persistent delivery queue for a topic (endpoint)
// this operation also add a topic queue to the common (to all RGWs) list of all topics
// 创建单个持久分片并登记到共享目录，两次写入分别返回结果。
int add_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx, const std::string& topic_queue, optional_yield y);

// remove persistent delivery queue for a topic (endpoint)
// this operation also remove the topic queue from the common (to all RGWs) list of all topics
// 先删除分片对象再移除目录键，分片已不存在时直接成功。
int remove_persistent_topic(const DoutPrefixProvider* dpp, librados::IoCtx& rados_ioctx, const std::string& topic_queue, optional_yield y);

// struct holding reservation information
// populated in the publish_reserve call
// then used to commit or abort the reservation
// 一次操作跨预留、提交和析构共享的通知上下文，借用的对象须保持有效。
struct reservation_t {
  // 每个匹配的通知规则与事件类型组合各保存一项。
  struct topic_t {
    // 固定预留时的配置和分片，提交或撤销时不再重新计算路由。
    topic_t(const std::string& _configurationId, const rgw_pubsub_topic& _cfg,
            cls_2pc_reservation::id_t _res_id,
            rgw::notify::EventType _event_type, uint64_t shard_id)
        : configurationId(_configurationId),
          cfg(_cfg),
          res_id(_res_id),
          event_type(_event_type),
          shard_id(shard_id){}

    // 写入事件的桶通知配置标识，区分同主题下的规则。
    const std::string configurationId;
    // 预留时的主题快照，决定异步入队或直接推送。
    const rgw_pubsub_topic cfg;
    // res_id is reset after topic is committed/aborted
    // 仅在对应分片内有效，置为无标识后析构不再撤销。
    cls_2pc_reservation::id_t res_id;
    // 同一对象操作可能命中多种事件，逐项记录实际类型。
    rgw::notify::EventType event_type;
    // 从零开始的目标分片号，零号沿用队列原名。
    uint64_t shard_id; 
  };

  // 请求路径借用请求状态，后台路径借用任务日志上下文。
  const DoutPrefixProvider* const dpp;
  // 按匹配顺序保留各目标，部分失败时仍可撤销剩余预留。
  std::vector<topic_t> topics;
  // 提供主题查询、通知池和网关标识，生命周期须覆盖析构清理。
  rgw::sal::RadosStore* const store;
  // 生命周期任务没有请求状态，不能从这里读取请求头。
  const req_state* const s;
  // 单条通知默认预留的字节数，和事件中的对象大小无关。
  size_t size;
  // 通知所描述的对象，未覆盖名称时提供对象键。
  rgw::sal::Object* const object;
  // 复制等操作可另指定读取属性的源对象。
  rgw::sal::Object* const src_object; // may differ from object
  // 用于查找通知规则、选择分片和填写桶身份。
  rgw::sal::Bucket* bucket;
  // 可选外部名称，匹配、分片和生成事件时优先使用。
  const std::string* const object_name;
  // 借用请求标签，缺失或为空时可回查对象属性。
  boost::optional<const RGWObjTags&> tagset;
  // 按值缓存用户元数据，供多个规则和事件共用。
  meta_map_t x_meta_map; // metadata cached by value
  // 标记是否成功取得属性，避免生成事件时再次读取。
  bool metadata_fetched_from_attributes;
  // 写入事件的发起者身份，后台任务由调用方显式提供。
  const std::string user_id;
  // 查询桶通知配置时使用的租户。
  const std::string user_tenant;
  // 关联触发变更的请求或后台任务。
  const std::string req_id;
  // 请求环境没有来源地址时保留空串。
  std::string source_ip;
  // 预留、同步发送和析构撤销共用调用方的等待上下文。
  optional_yield yield;

  /* ctor for rgw_op callers */
  // 请求入口从请求状态提取桶、身份、标签和用户元数据。
  reservation_t(const DoutPrefixProvider* _dpp,
		rgw::sal::RadosStore* _store,
		const req_state* _s,
		rgw::sal::Object* _object,
		rgw::sal::Object* _src_object,
		const std::string* _object_name,
		optional_yield y);

  /* ctor for non-request caller (e.g., lifecycle) */
  // 后台入口显式提供桶和身份，属性从对象补取。
  reservation_t(const DoutPrefixProvider* _dpp,
		rgw::sal::RadosStore* _store,
		rgw::sal::Object* _object,
		rgw::sal::Object* _src_object,
		rgw::sal::Bucket* _bucket,
		const std::string& _user_id,
		const std::string& _user_tenant,
		const std::string& _req_id,
		optional_yield y);

  // dtor doing resource leak guarding
  // aborting the reservation if not already committed or aborted
  // 仅尝试撤销仍持有标识的持久预留，析构不向外报告失败。
  ~reservation_t();
};



// the gateway holding a queue shard's lock
struct rgw_topic_shard_lock {
  std::string owner;      // the daemon name kept in the lock. empty if the
                          // lock is held by a gateway old enough not to store
                          // it, which can happen while an upgrade is ongoing
  std::string owner_addr;
  utime_t expiration;
};

// ownership of a single queue shard, taken from the shard's lock
struct rgw_topic_shard_owner {
  std::string shard_name;
  std::optional<rgw_topic_shard_lock> lock; // unset if no gateway owns it
};

struct rgw_topic_stats {
  std::size_t queue_reservations; // number of reservations
  uint64_t queue_size;            // in bytes
  uint32_t queue_entries;         // number of entries
  std::vector<rgw_topic_shard_owner> shard_owners;

  void dump(Formatter *f) const;
};

// create a reservation on the 2-phase-commit queue
// 逐规则和事件匹配，仅持久目标占用队列空间，失败前可能已有部分预留。
int publish_reserve(const DoutPrefixProvider *dpp,
                    const SiteConfig& site,
                    const EventTypeList& event_types,
                    reservation_t& reservation,
                    const RGWObjTags* req_tags);

// commit the reservation to the queue
// 持久目标返回异步提交结果，直接推送目标返回发送结果。
int publish_commit(rgw::sal::Object* obj,
        uint64_t size,
        const ceph::real_time& mtime, 
        const std::string& etag, 
        const std::string& version,
        reservation_t& reservation,
        const DoutPrefixProvider *dpp);

// cancel the reservation
// 按预留时的分片逐一释放尚未提交的空间，首个错误会中止遍历。
int publish_abort(reservation_t& reservation);

int get_persistent_queue_stats(const DoutPrefixProvider *dpp, librados::IoCtx &rados_ioctx,
                               ShardNamesView shards, rgw_topic_stats &stats, optional_yield y);

}

