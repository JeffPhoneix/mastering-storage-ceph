// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2018 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include <optional>

#include "rgw_putobj.h"
#include "services/svc_tier_rados.h"
#include "rgw_sal.h"
#include "rgw_obj_manifest.h"

namespace rgw {

namespace sal {
  class RadosStore;
}

class Aio;

namespace putobj {

// an object processor with special handling for the first chunk of the head.
// the virtual process_first_chunk() function returns a processor to handle the
// rest of the object
// 首块由具体写入方式处置，余下字节沿同一条处理链顺序下传。
class HeadObjectProcessor : public rgw::sal::ObjectProcessor {
  // 首块容量以字节计，零表示正文全部走后续条带。
  uint64_t head_chunk_size;
  // buffer to capture the first chunk of the head object
  // 跨多次输入暂存首块，流结束时允许不足一块。
  bufferlist head_data;
  // initialized after process_first_chunk() to process everything else
  // 首块处理成功后借用派生类给出的下游，初始还不能转发。
  rgw::sal::DataProcessor *processor = nullptr;
  // 按收到的实际字节累计，可能小于压缩前的逻辑长度。
  uint64_t data_offset = 0; // maximum offset of data written (ie compressed)
 protected:
  // 完成阶段用此值封口清单，不代表异步写已成功。
  uint64_t get_actual_size() const { return data_offset; }

  // process the first chunk of data and return a processor for the rest
  // 接管首块并指定后续处理器，失败时调用方应停止送数。
  virtual int process_first_chunk(bufferlist&& data,
                                  rgw::sal::DataProcessor **processor) = 0;
 public:
  // 构造时可暂用零占位，准备布局后再确定容量。
  HeadObjectProcessor(uint64_t head_chunk_size)
    : head_chunk_size(head_chunk_size)
  {}

  // 在接收正文前按本次布局调整首块上限。
  void set_head_chunk_size(uint64_t size) { head_chunk_size = size; }

  // cache first chunk for process_first_chunk(), then forward everything else
  // to the returned processor
  // 空输入表示结束，非空输入按内部累计偏移接续。
  int process(bufferlist&& data, uint64_t logical_offset) final override;
};

// 同一物理对象可能分多次写，回收时按对象去重。
using RawObjSet = std::set<rgw_raw_obj>;

// a data sink that writes to rados objects and deletes them on cancelation
// 负责当前条带的异步写入，并跟踪失败时应删除的对象。
class RadosWriter : public rgw::sal::DataProcessor {
  // 析构时仍要借用队列，SAL 原子写入器先销毁处理器，再释放队列。
  Aio *const aio;
  // 通过驱动定位物理对象并执行回收。
  RGWRados *const store;
  // 桶的放置规则用于还原头对象的物理地址。
  const RGWBucketInfo& bucket_info;
  // 从请求上下文读取压缩状态，删除头时也要沿用此上下文。
  RGWObjectCtx& obj_ctx;
  // 记录需要经桶索引删除的逻辑头，分段上传会改指分段头。
  rgw_obj head_obj;
  // 保存当前写入目标及其池上下文，跨条带时切换。
  rgw_rados_ref stripe_obj; // current stripe object
  // 仅登记已报告成功且尚未解除清理责任的物理对象。
  RawObjSet written; // set of written objects for deletion
  // 借用请求日志前缀，清理失败时仍需标识请求。
  const DoutPrefixProvider *dpp;
  // 异步提交与回收沿用调用者的可选协程上下文。
  optional_yield y;
  // 正文与元数据写入共享追踪上下文。
  jspan_context& trace;

 public:
  // 保存请求依赖并复制头对象，具体条带由准备阶段指定。
  RadosWriter(Aio *aio, RGWRados *store,
              const RGWBucketInfo& bucket_info,
              RGWObjectCtx& obj_ctx, const rgw_obj& _head_obj,
              const DoutPrefixProvider *dpp, optional_yield y, jspan_context& _trace)
    : aio(aio), store(store), bucket_info(bucket_info),
      obj_ctx(obj_ctx), head_obj(_head_obj), dpp(dpp), y(y), trace(_trace)
  {}
  // 等待未完成的写，再按尾先头后的顺序清理。
  ~RadosWriter();

  // add alloc hint to osd
  // 对已压缩正文提示底层跳过重复压缩。
  void add_write_hint(librados::ObjectWriteOperation& op);

  // change the head object
  // 替换清理时识别的头对象，不改变当前写入地址。
  void set_head_obj(const rgw_obj& head);

  // change the current stripe object
  // 解析物理池和对象引用，失败时不能继续写该条带。
  int set_stripe_obj(const rgw_raw_obj& obj);

  // write the data at the given offset of the current stripe object
  // 偏移以当前条带起点为零，返回成功仍可能有在途写。
  int process(bufferlist&& data, uint64_t stripe_offset) override;

  // write the data as an exclusive create and wait for it to complete
  // 独占创建连同首块一起提交，返回前确认是否重名。
  int write_exclusive(const bufferlist& data);

  // 收齐在途结果，保留成功对象并返回本批首个错误。
  int drain();

  // when the operation completes successfully, clear the set of written objects
  // so they aren't deleted on destruction
  // 解除析构删除责任，不向存储端发送删除请求。
  void clear_written() { written.clear(); }

  // 供提交头元数据时复用正文的追踪上下文。
  jspan_context& get_trace() { return trace; }
};


// a rados object processor that stripes according to RGWObjManifest
// 让清单、条带切分和实际写入目标使用同一套布局。
class ManifestObjectProcessor : public HeadObjectProcessor,
                                public StripeGenerator {
 protected:
  // 向存储驱动查询池限制与区域服务。
  RGWRados* const store;
  // 借用目标桶信息，提交时读取版本策略和桶所有者。
  RGWBucketInfo& bucket_info;
  // 尾部可按独立存储类别落到另一数据池。
  rgw_placement_rule tail_placement_rule;
  // 保存本次写入的对象所有者，和桶所有者分别传递。
  ACLOwner owner;
  // 头状态与原子写标记在请求内共享。
  RGWObjectCtx& obj_ctx;
  // 清单所关联的逻辑头可在准备分段时重新定位。
  rgw_obj head_obj;

  // 最下游接收按块切好的条带数据。
  RadosWriter writer;
  // 记录对象各段到物理条带的映射。
  RGWObjManifest manifest;
  // 按实际字节位置推进清单并选出下个写入对象。
  RGWObjManifest::generator manifest_gen;
  // 按当前池允许的单次写入大小拆块。
  ChunkProcessor chunk;
  // 先按条带边界切流，跨界时回调本类的 next。
  StripeProcessor stripe;
  // 为布局查询和错误日志提供请求上下文。
  const DoutPrefixProvider *dpp;

  // implements StripeGenerator
  // 切换到指定字节位置对应的对象并回传条带容量。
  int next(uint64_t offset, uint64_t *stripe_size) override;

 public:
  // 先连接条带、分块与写入器，容量留给具体准备阶段设置。
  ManifestObjectProcessor(Aio *aio, RGWRados* store,
                          RGWBucketInfo& bucket_info,
                          const rgw_placement_rule *ptail_placement_rule,
                          const ACLOwner& owner, RGWObjectCtx& _obj_ctx,
                          const rgw_obj& _head_obj,
                          const DoutPrefixProvider* dpp,
                          optional_yield y,
                          jspan_context& trace)
    : HeadObjectProcessor(0),
      store(store), bucket_info(bucket_info),
      owner(owner),
      obj_ctx(_obj_ctx), head_obj(_head_obj),
      writer(aio, store, bucket_info, obj_ctx, head_obj, dpp, y, trace),
      chunk(&writer, 0), stripe(&chunk, this, 0), dpp(dpp) {
        // 仅在调用方提供尾部规则时复制，避免持有外部指针。
        if (ptail_placement_rule) {
          tail_placement_rule = *ptail_placement_rule;
        }
      }

  // 允许在提交前更新记录到元数据的所有者。
  void set_owner(const ACLOwner& _owner) {
    owner = _owner;
  }

  // 为后续清单生成指定尾部放置规则。
  void set_tail_placement(const rgw_placement_rule& tpr) {
    tail_placement_rule = tpr;
  }
  // 接收临时规则时同样保存一份副本。
  void set_tail_placement(const rgw_placement_rule&& tpr) {
    tail_placement_rule = tpr;
  }

};


// a processor that completes with an atomic write to the head object as part of
// a bucket index transaction
// 普通写先完成尾条带，再由头写提交首块和清单。
class AtomicObjectProcessor : public ManifestObjectProcessor {
  // 可选逻辑头版本序号，恢复属性可覆盖提交时的值。
  const std::optional<uint64_t> olh_epoch;
  // 请求标签用于关联头写与索引更新。
  const std::string unique_tag;
  // 首块保留到完成阶段，允许为空。
  bufferlist first_chunk; // written with the head in complete()
  // see RGWRados::Object::Write::MetaParams::apply_default_retention
  // 控制创建时是否应用桶的默认保留策略。
  const bool apply_default_retention;

  // 只暂存首块，后续字节交给条带处理器。
  int process_first_chunk(bufferlist&& data, rgw::sal::DataProcessor **processor) override;
 public:
  // 固定本次写的版本、操作标签和保留策略。
  AtomicObjectProcessor(Aio *aio, RGWRados* store,
                        RGWBucketInfo& bucket_info,
                        const rgw_placement_rule *ptail_placement_rule,
                        const ACLOwner& owner,
                        RGWObjectCtx& obj_ctx, const rgw_obj& _head_obj,
                        std::optional<uint64_t> olh_epoch,
                        const std::string& unique_tag,
                        bool apply_default_retention,
                        const DoutPrefixProvider *dpp, optional_yield y, jspan_context& trace)
    : ManifestObjectProcessor(aio, store, bucket_info, ptail_placement_rule,
                              owner, obj_ctx, _head_obj, dpp, y, trace),
      olh_epoch(olh_epoch), unique_tag(unique_tag),
      apply_default_retention(apply_default_retention)
  {}

  // prepare a trivial manifest
  // 根据头尾数据池及内联配置确定首块容量。
  int prepare(optional_yield y) override;
  // write the head object atomically in a bucket index transaction
  // 等待尾写和头写结果，返回零时可另查取消标志，不能据此断定索引回调已执行。
  int complete(size_t accounted_size, const std::string& etag,
               ceph::real_time *mtime, ceph::real_time set_mtime,
               std::map<std::string, bufferlist>& attrs,
	       const std::optional<rgw::cksum::Cksum>& cksum,
               ceph::real_time delete_at,
               const char *if_match, const char *if_nomatch,
               const std::string *user_data,
               rgw_zone_set *zones_trace, bool *canceled,
               const req_context& rctx,
               uint32_t flags) override;

};


// a processor for multipart parts, which don't require atomic completion. the
// part's head is written with an exclusive create to detect racing uploads of
// the same part/upload id, which are restarted with a random oid prefix
// 每次只登记一个上传分段，最终对象由合并流程生成。
class MultipartObjectProcessor : public ManifestObjectProcessor {
  // 保留最终对象名，重选分段头时仍用它计算索引分片。
  const rgw_obj target_obj; // target multipart object
  // 上传标识用于定位共享元对象并判断键格式。
  const std::string upload_id;
  // 数值段号参与条带命名和有序键编码。
  const int part_num;
  // 旧版上传保留调用方传入的段号文本。
  const std::string part_num_str;
  // 封装上传元对象与分段对象的命名规则。
  RGWMPObj mp;

  // write the first chunk and wait on aio->drain() for its completion.
  // on EEXIST, retry with random prefix
  // 独占创建冲突时换随机前缀再试一次。
  int process_first_chunk(bufferlist&& data, rgw::sal::DataProcessor **processor) override;
  // prepare the head stripe and manifest
  // 初次准备与冲突重试都要重建分段头和写入链。
  int prepare_head();
 public:
  // 在头对象改为分段头前保存最终目标及上传参数。
  MultipartObjectProcessor(Aio *aio, RGWRados* store,
                           RGWBucketInfo& bucket_info,
                           const rgw_placement_rule *ptail_placement_rule,
                           const ACLOwner& owner, RGWObjectCtx& obj_ctx,
                           const rgw_obj& _head_obj,
                           const std::string& upload_id, uint64_t part_num,
                           const std::string& part_num_str,
                           const DoutPrefixProvider *dpp, optional_yield y, jspan_context& trace)
    : ManifestObjectProcessor(aio, store, bucket_info, ptail_placement_rule,
                              owner, obj_ctx, _head_obj, dpp, y, trace),
      target_obj(head_obj), upload_id(upload_id),
      part_num(part_num), part_num_str(part_num_str),
      mp(head_obj.key.name, upload_id)
  {}

  // prepare a multipart manifest
  // 用对象名和上传标识生成初始前缀。
  int prepare(optional_yield y) override;
  // write the head object attributes in a bucket index transaction, then
  // register the completed part with the multipart meta object
  // 先写分段头属性，再把分段清单登记到上传元对象。
  int complete(size_t accounted_size, const std::string& etag,
               ceph::real_time *mtime, ceph::real_time set_mtime,
               std::map<std::string, bufferlist>& attrs,
	       const std::optional<rgw::cksum::Cksum>& cksum,
               ceph::real_time delete_at,
               const char *if_match, const char *if_nomatch,
               const std::string *user_data,
               rgw_zone_set *zones_trace, bool *canceled,
               const req_context& rctx,
               uint32_t flags) override;

};

  // 将新数据写成独立段，完成时拼入可追加对象的清单。
  class AppendObjectProcessor : public ManifestObjectProcessor {
    // 从一开始编号，已有对象从属性解出上次段号再递增。
    uint64_t cur_part_num;
    // 请求指定的追加位置，以逻辑字节计。
    uint64_t position;
    // 旧清单对应的实际数据字节数。
    uint64_t cur_size;
    // 准备时向调用方写回旧计费长度，写头返回非负时再累加本次字节数。
    uint64_t *cur_accounted_size;
    // 旧标签去掉引号与段数后缀后用于合成新标签。
    std::string cur_etag;
    // 提交合并后的头时采用本次请求标签。
    const std::string unique_tag;
    // 复用旧清单时禁止覆盖流程回收仍在引用的尾部。
    bool keep_tail;

    // 借用旧对象状态中的清单，新建时允许为空。
    RGWObjManifest *cur_manifest;

    // 新段首块要求独占创建，冲突直接传给调用方。
    int process_first_chunk(bufferlist&& data, rgw::sal::DataProcessor **processor) override;

  public:
    // 先假定没有旧尾部，准备时再依据对象状态修正。
    AppendObjectProcessor(Aio *aio, RGWRados* store,
                          RGWBucketInfo& bucket_info,
                          const rgw_placement_rule *ptail_placement_rule,
                          const ACLOwner& owner, RGWObjectCtx& obj_ctx,
                          const rgw_obj& _head_obj,
                          const std::string& unique_tag, uint64_t position,
                          uint64_t *cur_accounted_size,
                          const DoutPrefixProvider *dpp, optional_yield y, jspan_context& trace)
            : ManifestObjectProcessor(aio, store, bucket_info, ptail_placement_rule,
                                      owner, obj_ctx, _head_obj, dpp, y, trace),
              position(position), cur_size(0), cur_accounted_size(cur_accounted_size),
              unique_tag(unique_tag), keep_tail(false), cur_manifest(nullptr)
    {}
    // 校验追加标记、清单结构与位置，再确定新段布局。
    int prepare(optional_yield y) override;
    // 合并新旧长度和清单，更新段号与对象标签。
    int complete(size_t accounted_size, const std::string& etag,
                 ceph::real_time *mtime, ceph::real_time set_mtime,
                 std::map<std::string, bufferlist>& attrs,
		 const std::optional<rgw::cksum::Cksum>& cksum,
		 ceph::real_time delete_at,
                 const char *if_match, const char *if_nomatch, const std::string *user_data,
                 rgw_zone_set *zones_trace, bool *canceled,
                 const req_context& rctx,
                 uint32_t flags) override;
  };

} // namespace putobj
} // namespace rgw

