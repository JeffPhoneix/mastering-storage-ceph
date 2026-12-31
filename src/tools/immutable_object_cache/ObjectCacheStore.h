// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_OBJECT_CACHE_STORE_H
#define CEPH_CACHE_OBJECT_CACHE_STORE_H

#include "common/ceph_context.h"
#include "common/ceph_mutex.h"
#include "common/Timer.h"
#include "common/Throttle.h"
#include "common/Cond.h"
#include "include/rados/librados.hpp"

#include "SimplePolicy.h"


using librados::Rados;
using librados::IoCtx;
class Context;

namespace ceph {
namespace immutable_obj_cache {

// 由存储对象持有的集群客户端共享引用。
typedef std::shared_ptr<librados::Rados> RadosRef;
// 池操作上下文的共享指针别名，当前池表直接保存句柄。
typedef std::shared_ptr<librados::IoCtx> IoCtxRef;

// 连接控制器查询、策略状态、后台整对象读取和本地文件。
class ObjectCacheStore {
 public:
  // 读取目录、容量与两种限流配置。
  ObjectCacheStore(CephContext *cct);
  // 释放策略与启用的令牌桶。
  ~ObjectCacheStore();
  // 建立集群连接，指定重置时清理或创建缓存目录。
  int init(bool reset);
  // 关闭用于后台填充的集群连接。
  int shutdown();
  // 缓存初始化入口，当前没有恢复磁盘条目。
  int init_cache();
  // 返回策略状态，仅在命中或兼容旧客户端的缺失结果中写出路径。
  int lookup_object(std::string pool_nspace,
                    uint64_t pool_id, uint64_t snap_id,
                    uint64_t object_size,
                    std::string object_name,
                    bool return_dne_path,
                    std::string& target_cache_file_path);
 private:
  // 按资源种类列出的枚举，实际限流掩码使用实现文件中的独立常量。
  enum ThrottleTypeCode {
    // 表示按对象字节量计费的维度。
    THROTTLE_CODE_BYTE,
    // 表示按对象个数计费的维度。
    THROTTLE_CODE_OBJECT
  };

  // 将命名空间、池、快照和对象名拼为策略键。
  std::string get_cache_file_name(std::string pool_nspace, uint64_t pool_id,
                                  uint64_t snap_id, std::string oid);
  // 将键映射到分桶目录，只有写入时请求建目录。
  std::string get_cache_file_path(std::string cache_file_name,
                                  bool mkdir = false);
  // 拉取一批淘汰候选并逐项尝试删除。
  int evict_objects();
  // 按池取得操作上下文并设置本次读取的命名空间和快照。
  int do_promote(std::string pool_nspace, uint64_t pool_id,
                 uint64_t snap_id, std::string object_name);
  // 提交整对象异步读，返回值仅报告提交结果。
  int promote_object(librados::IoCtx*, std::string object_name,
                     librados::bufferlist* read_buf,
                     Context* on_finish);
  // 消费读缓冲区，按完成结果发布缓存或撤销占位。
  int handle_promote_callback(int, bufferlist*, std::string);
  // 删除本地文件成功后再清理策略记录。
  int do_evict(std::string cache_file);

  // 按布局字节数和对象数申请额度，返回假时本次不填充。
  bool take_token_from_throttle(uint64_t object_size, uint64_t object_num);
  // 把异步获得的令牌记入相应余额，供后续查询使用。
  void handle_throttle_ready(uint64_t tokens, uint64_t type);
  // 用毫秒调度间隔、持续速率和按秒计的突发时长创建令牌桶。
  void apply_qos_tick_and_limit(const uint64_t flag,
                                std::chrono::milliseconds min_tick,
                                uint64_t limit, uint64_t burst,
                                std::chrono::seconds burst_seconds);

  // 借用守护进程上下文取得配置和共享定时器。
  CephContext *m_cct;
  // 所有池共用的集群连接。
  RadosRef m_rados;
  // 按池编号保存可复用的操作句柄，不按快照分表。
  std::map<uint64_t, librados::IoCtx> m_ioctx_map;
  // 保护池表查找与首次创建，设置读取参数时已经解锁。
  ceph::mutex m_ioctx_map_lock =
    ceph::make_mutex("ceph::cache::ObjectCacheStore::m_ioctx_map_lock");
  // 存储层拥有的缓存状态和淘汰策略。
  Policy* m_policy;
  // 规范为以斜杠结尾的目录前缀。
  std::string m_cache_root_dir;
  // throttle mechanism
  // 按位记录已配置的操作数和字节数限流器，零表示都未启用。
  uint64_t m_qos_enabled_flag{0};
  // 从启用位查找对应的令牌桶，析构时逐个释放。
  std::map<uint64_t, TokenBucketThrottle*> m_throttles;
  // 任一维度排队时暂缓新填充，此标志在余额锁外读写。
  bool m_io_throttled{false};
  // 串行化回调补充余额与查询扣减、返还余额。
  ceph::mutex m_throttle_lock =
    ceph::make_mutex("ceph::cache::ObjectCacheStore::m_throttle_lock");;
  // 回调已取得但尚未消耗的对象操作次数。
  uint64_t m_iops_tokens{0};
  // 回调已取得但尚未消耗的字节额度。
  uint64_t m_bps_tokens{0};
};

}  // namespace immutable_obj_cache
}  // ceph
#endif  // CEPH_CACHE_OBJECT_CACHE_STORE_H
