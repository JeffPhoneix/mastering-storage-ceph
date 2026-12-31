// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2019 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */


#pragma once

#include "driver/rados/rgw_datalog.h"
#include "driver/rados/rgw_service.h"
#include "driver/rados/rgw_tools.h"
#include "rgw_bucket.h"

#include "svc_bi.h"
#include "svc_tier_rados.h"

struct rgw_bucket_dir_header;
struct rgw_cls_list_ret;

class RGWSI_BILog_RADOS;

// 单分片寻址用负值表示未分片，批量接口则用它请求全部分片。
#define RGW_NO_SHARD -1

// 分片取模使用两档素数，较大的一档也限定可用分片数。
#define RGW_SHARDS_PRIME_0 7877
#define RGW_SHARDS_PRIME_1 65521

// 将桶布局映射到 RADOS 索引对象，并在这些对象上执行目录操作。
class RGWSI_BucketIndex_RADOS : public RGWSI_BucketIndex
{
  // 桶日志服务需要复用索引池和分片的内部寻址逻辑。
  friend class RGWSI_BILog_RADOS;

  // 创建池上下文，允许按 OMAP 工作负载设置新池参数。
  int open_pool(const DoutPrefixProvider *dpp,
                const rgw_pool& pool,
                librados::IoCtx* index_pool,
                bool mostly_omap);

  // 优先采用桶显式指定的索引池，否则解析区域放置规则。
  int open_bucket_index_pool(const DoutPrefixProvider *dpp,
			     const RGWBucketInfo& bucket_info,
			     librados::IoCtx* index_pool);
  // 校验桶实例标识并返回所有分片共用的对象名前缀。
  int open_bucket_index_base(const DoutPrefixProvider *dpp,
                             const RGWBucketInfo& bucket_info,
                             librados::IoCtx* index_pool,
                             std::string *bucket_oid_base);

  // 调用者已选定分片时只按布局拼名，不再散列。
  // return the index oid for the given shard id
  void get_bucket_index_object(const std::string& bucket_oid_base,
                               const rgw::bucket_index_normal_layout& normal,
                               uint64_t gen_id, int shard_id,
                               std::string* bucket_obj);
  // 按对象键选择分片，允许调用者省略分片号输出。
  // return the index oid and shard id for the given object name
  int get_bucket_index_object(const std::string& bucket_oid_base,
                              const rgw::bucket_index_normal_layout& normal,
                              uint64_t gen_id, const std::string& obj_key,
                              std::string* bucket_obj, int* shard_id);

public:

  // 读取指定代的目录头，按分片号顺序追加到输出向量。
  int cls_bucket_head(const DoutPrefixProvider *dpp,
		      const RGWBucketInfo& bucket_info,
                      const rgw::bucket_index_layout_generation& idx_layout,
                      int shard_id,
                      std::vector<rgw_bucket_dir_header> *headers,
                      std::map<int, std::string> *bucket_instance_ids,
                      optional_yield y);

  // 借用驱动的集群连接来打开索引池。
  librados::Rados* rados{nullptr};

  // 汇集放置规则查询和同步开关变更所需的服务引用。
  struct Svc {
    // 从本区配置取得规则对应的实际池名。
    RGWSI_Zone *zone{nullptr};
    // 负责在同步开关变化时启停桶日志。
    RGWSI_BILog_RADOS *bilog{nullptr};
    // 将变更涉及的桶分片登记到数据变更日志。
    RGWDataChangesLog *datalog_rados{nullptr};
  } svc;

  // 先构造索引服务，其他服务就绪后再注入依赖。
  RGWSI_BucketIndex_RADOS(CephContext *cct);

  // 绑定外部管理的连接和服务，后续操作共用这些指针。
  void init(RGWSI_Zone *zone_svc,
            librados::Rados* rados_,
            RGWSI_BILog_RADOS *bilog_svc,
            RGWDataChangesLog *datalog_rados_svc);

  // 返回分片算法支持的数量上限。
  static int shards_max() {
    return RGW_SHARDS_PRIME_1;
  }

  // 通用键沿用 RGW 的分片算法。
  static int shard_id(const std::string& key, int max_shards) {
    return rgw_shard_id(key, max_shards);
  }

  // 桶目录按键的字节串计算分片，读写两端必须使用相同的分片数。
  static int32_t bucket_shard_index(const std::string& key,
				    int num_shards) {
    // 按实际字节长度计算 Linux 字符串散列。
    uint32_t sid = ceph_str_hash_linux(key.c_str(), key.size());
    // 将低八位混入高八位以匹配既有桶索引布局。
    uint32_t sid2 = sid ^ ((sid & 0xFF) << 24);
    // 先按分片规模选择素数取模，再对分片数取模，数量非正时返回负一。
    return rgw_shards_mod(sid2, num_shards);
  }

  // 从带命名空间的对象键中提取参与分片的名字。
  static int32_t bucket_shard_index(const rgw_obj_key& obj_key,
				    int num_shards)
  {
    std::string sharding_key;
    // 分段上传的元数据名还包含上传标识，需先还原目标对象名。
    if (obj_key.ns == RGW_OBJ_NS_MULTIPART) {
      RGWMPObj mp;
      // 按上传元数据的命名规则拆出原始键。
      mp.from_meta(obj_key.name);
      sharding_key = mp.get_key();
    } else {
      // 普通对象各版本共用对象名选片。
      sharding_key = obj_key.name;
    }

    // 两种来源的名字最终使用同一套桶散列规则。
    return bucket_shard_index(sharding_key, num_shards);
  }

  // 初始化指定代，可要求 OSD 支持重分片日志。
  int init_index(const DoutPrefixProvider *dpp, optional_yield y,
                 const RGWBucketInfo& bucket_info,
                 const rgw::bucket_index_layout_generation& idx_layout,
                 bool judge_support_logrecord = false) override;
  // 删除给定布局对应的目录对象，允许分片已不存在。
  int clean_index(const DoutPrefixProvider *dpp, optional_yield y,
                  const RGWBucketInfo& bucket_info,
                  const rgw::bucket_index_layout_generation& idx_layout) override;

  /* RADOS specific */

  // 汇总当前代主对象的条目数和字节统计。
  int read_stats(const DoutPrefixProvider *dpp,
                 const RGWBucketInfo& bucket_info,
                 RGWBucketEnt *stats,
                 optional_yield y) override;

  // 按分片返回当前索引记录的重分片状态。
  int get_reshard_status(const DoutPrefixProvider *dpp, optional_yield y,
                         const RGWBucketInfo& bucket_info,
                         std::list<cls_rgw_bucket_instance_entry> *status);
  // 向当前代各分片写入同一重分片状态。
  int set_reshard_status(const DoutPrefixProvider *dpp, optional_yield y,
                         const RGWBucketInfo& bucket_info,
                         cls_rgw_reshard_status status);
  // 逐批清除当前索引上的重分片日志。
  int trim_reshard_log(const DoutPrefixProvider* dpp, optional_yield,
                       const RGWBucketInfo& bucket_info);

  // 指定待决操作标签的超时秒数，零表示沿用下级默认设置。
  int set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y,
                      const RGWBucketInfo& bucket_info, uint64_t timeout);

  int check_index(const DoutPrefixProvider *dpp, optional_yield y,
                  const RGWBucketInfo& bucket_info,
                  std::map<int, bufferlist>& buffers);

  // 让各分片根据索引条目重建目录头统计。
  int rebuild_index(const DoutPrefixProvider *dpp, optional_yield y,
                    const RGWBucketInfo& bucket_info);

  // 每片独立应用条数上限，调用者负责合并和截断。
  /// Read the requested number of entries from each index shard object.
  int list_objects(const DoutPrefixProvider* dpp, optional_yield y,
                   librados::IoCtx& index_pool,
                   const std::map<int, std::string>& bucket_objs,
                   const cls_rgw_obj_key& start_obj,
                   const std::string& prefix,
                   const std::string& delimiter,
                   uint32_t num_entries, bool list_versions,
                   std::map<int, rgw_cls_list_ret>& results);

  // 比较桶元数据覆盖前后的同步开关，按需更新日志。
  int handle_overwrite(const DoutPrefixProvider *dpp, const RGWBucketInfo& info,
                       const RGWBucketInfo& orig_info,
		       optional_yield y) override;

  // 按当前布局定位对象键，返回可供索引操作使用的池和对象名。
  int open_bucket_index_shard(const DoutPrefixProvider *dpp,
                              const RGWBucketInfo& bucket_info,
                              const std::string& obj_key,
                              rgw_rados_ref* bucket_obj,
                              int *shard_id);

  // 按给定代和分片号定位，允许访问当前代之外的索引。
  int open_bucket_index_shard(const DoutPrefixProvider *dpp,
                              const RGWBucketInfo& bucket_info,
                              const rgw::bucket_index_layout_generation& index,
                              int shard_id, rgw_rados_ref* bucket_obj);

  // 只返回索引池与基础对象名，分片后缀由调用者另行处理。
  int open_bucket_index(const DoutPrefixProvider *dpp,
                        const RGWBucketInfo& bucket_info,
                        librados::IoCtx* index_pool,
                        std::string *bucket_oid);

  // 展开指定代的一片或全部分片，可同时返回对应的桶实例标识。
  int open_bucket_index(const DoutPrefixProvider *dpp,
                        const RGWBucketInfo& bucket_info,
                        std::optional<int> shard_id,
                        const rgw::bucket_index_layout_generation& idx_layout,
                        librados::IoCtx* index_pool,
                        std::map<int, std::string> *bucket_objs,
                        std::map<int, std::string> *bucket_instance_ids);
};
