// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2026 IBM
 *
 * See file COPYING for licensing information.
 *
 * This file implements C wrapper functions for RGW SAL.
 *
 * These are minimal implementations to enable external applications like
 * LanceDB to work with RGW's Storage Abstraction Layer (SAL) via FFI.
 * They provide basic object storage operations (put, get, delete, list, etc.)
 * without the full complexity of the S3 REST API handlers.
 */

#include <array>
#include <fmt/compile.h>

#include "rgw_sal_wrapper.h"
#include "rgw/rgw_sal.h"
#include "rgw/rgw_bucket.h"
#include "rgw/rgw_req_context.h"
#include "rgw/rgw_obj_types.h"
#include "rgw/rgw_compression_types.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/ceph_crypto.h"
#include "global/global_context.h"
#include "common/async/yield_context.h"
#include "json_spirit/json_spirit.h"

#include <cstdio>
#include <cstring>
#include <fmt/format.h>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#define dout_subsys ceph_subsys_rgw

// 写标签时容量包含结尾零字节，查询标签时同一常量限制复制的字符数。
static constexpr size_t MAX_ETAG_LEN = 128;
// 上传标识由调用方按此容量预留，复制时还需容纳结尾零字节。
static constexpr size_t MAX_UPLOAD_ID_LEN = 256;

// Collect data into a bufferlist
// 此回调可收集分片，本文件的范围读取实际使用 read_full_range 循环。
class BufferlistDataCB : public RGWGetDataCB {
  // 借用外部累积缓冲区，其生命周期须覆盖所有回调。
  bufferlist& bl_;
public:
  // 构造时绑定接收区，后续各段追加到同一位置。
  explicit BufferlistDataCB(bufferlist& bl) : bl_(bl) {}

  // 每次只取本次回调指定的缓冲区片段。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    // 没有有效字节时直接向上游报告成功。
    if (bl_len > 0 && bl.length() > 0) {
      // 起点相对本次传入的缓冲区，长度以字节计。
      bl.begin(bl_ofs).copy(bl_len, bl_);
    }
    return 0;
  }
};

// 从不透明句柄恢复借用的日志前缀提供者。
static inline const DoutPrefixProvider* get_dpp(const CRgwDoutPrefix* dpp) {
  return reinterpret_cast<const DoutPrefixProvider*>(dpp);
}

// 还原调用方持有的驱动地址，转换本身不验证其有效性。
static inline rgw::sal::Driver* get_driver(CRgwDriver* driver) {
  return reinterpret_cast<rgw::sal::Driver*>(driver);
}

// 将可空的跨语言上下文转换为 SAL 接受的让出方式。
static inline optional_yield get_yield(CRgwYieldContext* yield_ctx) {
  // 有上下文时复制其值，供本次请求的各次存储调用共用。
  if (yield_ctx) {
    return *reinterpret_cast<optional_yield*>(yield_ctx);
  }
  // Rust 端传空指针时，存储调用走阻塞路径。
  return null_yield;
}

// 按租户和桶类型加载桶，并补齐后续写入取所有者所需的内存 ACL。
static int load_bucket( rgw::sal::Driver* driver, const DoutPrefixProvider* dpp,
        const CRgwBucket* bucket, std::unique_ptr<rgw::sal::Bucket>& bucket_out,
        optional_yield y) {
  // 缺驱动、桶描述或桶名时无法构造有效查找请求。
  if (!driver || !bucket || !bucket->name) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: load_bucket: invalid args" << dendl;
    return -EINVAL;
  }

  rgw_bucket bucket_id;
  // 复制桶名，避免桶标识继续依赖外部字符串。
  bucket_id.name = bucket->name;
  // 未提供租户时保留默认构造的空租户。
  if (bucket->tenant) {
    bucket_id.tenant = bucket->tenant;
  }

  // Select the entrypoint namespace before using the shared object operations.
  // 两类桶只查各自的入口，命中后共用同一套对象接口。
  int ret = bucket->is_vector_bucket
      ? driver->load_vector_bucket(dpp, bucket_id, &bucket_out, y)
      : driver->load_bucket(dpp, bucket_id, &bucket_out, y);
  // 查桶失败原样返回，不再读取输出句柄的属性。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: load_bucket failed for '"
                      << bucket->name << "' (vector=" << bucket->is_vector_bucket
                      << ") ret=" << ret << dendl;
    return ret;
  }

  // Writers take their owner from the bucket ACL. Loading metadata through SAL
  // does not populate the in-memory ACL as the S3 frontend normally does.
  // 直接填充桶内的策略对象，后续获取所有者时能看到本次解码结果。
  auto& acl = bucket_out->get_acl();
  // 从已加载的桶属性中查找持久化的访问策略。
  const auto& attrs = bucket_out->get_attrs();
  // 有策略时必须按原值恢复，不能用默认所有者掩盖损坏。
  if (auto it = attrs.find(RGW_ATTR_ACL); it != attrs.end()) {
    try {
      auto p = it->second.cbegin();
      // 从属性起始位置解码策略及其所有者。
      acl.decode(p);
    } catch (const buffer::error&) {
      // 策略字节无法解码时以存储错误终止本次操作。
      return -EIO;
    }
  } else {
    // 仅在缺少策略属性时，用桶信息中的所有者创建默认策略。
    acl.create_default(bucket_out->get_info().owner, "");
  }

  return 0;
}

// Convert CRgwObject to rgw_obj_key, using version_id as instance if provided
// 把调用方已检查的对象标识转成驱动使用的键。
static inline rgw_obj_key make_obj_key(const CRgwObject* obj) {
  std::string name(obj->key);
  // 显式版本写入实例字段，不拼接到对象名。
  if (obj->version_id) {
    return rgw_obj_key(name, std::string(obj->version_id));
  }
  // 未指定实例时由驱动按键名解析对象。
  return rgw_obj_key(name);
}


// Helper function to convert CRgwObjectMeta to rgw::sal::Attrs
// 将可写的内容属性合入现有属性表，保留写入器计算出的标签。
static void c_meta_to_attrs(const DoutPrefixProvider* dpp,
                            const CRgwObjectMeta* user_attrs,
                            rgw::sal::Attrs& attrs) {
  // 没有附加属性时保持已有内容不变。
  if (!user_attrs) {
    return;
  }

  // 仅在提供类型字符串时构造对应属性值。
  if (user_attrs->content_type) {
    bufferlist ct_bl;
    ct_bl.append(user_attrs->content_type);
    // 将缓冲区移入属性表，后续提交不依赖输入字符串的寿命。
    attrs[RGW_ATTR_CONTENT_TYPE] = std::move(ct_bl);
  }
  // 内容编码按原值保存，不触发压缩。
  if (user_attrs->content_encoding) {
    bufferlist ce_bl;
    ce_bl.append(user_attrs->content_encoding);
    attrs[RGW_ATTR_CONTENT_ENC] = std::move(ce_bl);
  }
  // 单独保存内容处置方式，供查询还原下载属性。
  if (user_attrs->content_disposition) {
    bufferlist cd_bl;
    cd_bl.append(user_attrs->content_disposition);
    attrs[RGW_ATTR_CONTENT_DISP] = std::move(cd_bl);
  }
  // 提供语言时才占用内容语言属性。
  if (user_attrs->content_language) {
    bufferlist cl_bl;
    cl_bl.append(user_attrs->content_language);
    attrs[RGW_ATTR_CONTENT_LANG] = std::move(cl_bl);
  }
  // 缓存控制值随对象提交，缺省时不写该键。
  if (user_attrs->cache_control) {
    bufferlist cc_bl;
    cc_bl.append(user_attrs->cache_control);
    attrs[RGW_ATTR_CACHE_CONTROL] = std::move(cc_bl);
  }
  // Parse custom metadata from JSON
  // 自定义属性由调用方编码成一个 JSON 字符串传入。
  if (user_attrs->metadata) {
    std::string metadata_json(user_attrs->metadata);
    try {
      json_spirit::mValue json_obj;
      // 解析失败或顶层不是对象时跳过整组自定义属性。
      if (json_spirit::read(metadata_json, json_obj) && json_obj.type() == json_spirit::obj_type) {
        const json_spirit::mObject& obj_map = json_obj.get_obj();
        // 逐键转换，已加入的属性在后续条目失败时仍会保留。
        for (const auto& [key, value] : obj_map) {
          // 跳过数字、数组等非字符串值，避免隐式改变其表示。
          if (value.type() == json_spirit::str_type) {
            // 加上内部属性和用户元数据前缀，与查询时剥离的前缀对应。
            std::string attr_name = fmt::format("{}{}", RGW_ATTR_PREFIX RGW_AMZ_META_PREFIX, key);
            bufferlist meta_bl;
            // 将字符串内容复制进独立缓冲区后交给属性表。
            meta_bl.append(value.get_str());
            attrs[attr_name] = std::move(meta_bl);
          }
        }
      }
    // 此处异常只记警告，调用方仍继续提交已收集的属性。
    } catch (...) {
      ldpp_dout(dpp, 5) << "WARNING: sal_wrapper: c_meta_to_attrs: failed to parse metadata JSON" << dendl;
    }
  }
}


namespace {

// "<major>.<minor>" formatted at compile time: fmt's FMT_COMPILE formatting of
// integral arguments is usable in constant expressions, so the string the Rust
// side reads is a constant and needs no runtime initialization.
// 在编译期生成可直接借给外部调用方的版本串。
constexpr auto make_sal_wrapper_version_string() {
  // 数组先清零，格式化后剩余的零字节用作字符串终止符。
  std::array<char, 32> out{};
  fmt::format_to(out.data(), FMT_COMPILE("{}.{}"),
                 RGW_SAL_WRAPPER_VERSION_MAJOR, RGW_SAL_WRAPPER_VERSION_MINOR);
  return out;
}

// 静态数组在接口返回后继续持有版本文本。
constexpr auto sal_wrapper_version_string = make_sal_wrapper_version_string();
// 编译时检查首字节非空且尾部仍有终止符。
static_assert(sal_wrapper_version_string.front() != '\0' &&
              sal_wrapper_version_string.back() == '\0');

} // anonymous namespace

extern "C" {

// LanceDB 的覆盖写从这里直接进入 SAL，和 S3 前端共用驱动写入器。
int rgw_put_object( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      const CRgwBuffer* buffer, const CRgwObjectMeta* user_attrs, char* etag_out, size_t etag_len) {
  // 恢复本次写入借用的驱动、日志上下文和等待方式。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 先清空可写的输出，避免失败时残留上一次标签。
  if (etag_out && etag_len > 0) etag_out[0] = '\0';

  // 未传缓冲区按零字节正文处理。
  const uint8_t* data = buffer ? buffer->data : nullptr;
  size_t len = buffer ? buffer->len : 0;

  // 非零长度必须有数据地址，对象键和桶描述也必须可用。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || (!data && len > 0)) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_put_object: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_put_object: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 解析桶并恢复策略，失败时尚未创建写入器。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 构造目标句柄用于新建或覆盖，此时无需对象已存在。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  // 驱动未能提供句柄时按内存不足返回。
  if (!obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_put_object: failed to allocate object" << dendl;
    return -ENOMEM;
  }

  // 写入所有者取自已恢复的桶策略。
  ACLOwner owner = bucket->get_acl().get_owner();
  // 使用该桶的放置规则选择数据位置。
  const rgw_placement_rule& placement_rule = bucket->get_placement_rule();
  // 将新请求号扩展为区域内唯一的写操作标记。
  std::string unique_tag = driver->zone_unique_id(driver->get_new_req_id());

  // 请求原子写入器，将 olh_epoch 设为零并交给驱动本次操作标记。
  std::unique_ptr<rgw::sal::Writer> writer = driver->get_atomic_writer(
    dpp, y, obj.get(), owner, &placement_rule, 0, unique_tag);

  // 没有写入器时无法开始正文传输。
  if (!writer) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_put_object: failed to create writer" << dendl;
    return -ENOMEM;
  }

  // 让驱动准备布局和数据处理链，失败则不送入任何数据。
  ret = writer->prepare(y);
  if (ret < 0) {
    return ret;
  }

  bufferlist bl;
  // 将外部正文复制到可移交的缓冲区，原始字节仍用于计算标签。
  bl.append(reinterpret_cast<const char*>(data), len);

  // 从对象偏移零送入正文，驱动可暂存首块并异步写出尾部。
  ret = writer->process(std::move(bl), 0);
  // 正文处理失败时直接返回，跳过后续提交。
  if (ret < 0) {
    return ret;
  }

  // 在正文末尾送入空块以冲刷处理链，此时还不能据此判断桶列表可见。
  ret = writer->process(bufferlist(), len);
  // 冲刷失败时不提交对象头。
  if (ret < 0) {
    return ret;
  }

  // 对原始正文计算 MD5 作为对象标签。
  unsigned char md5_digest[CEPH_CRYPTO_MD5_DIGESTSIZE];
  ceph::crypto::MD5 md5_hash;
  // 这里允许将 MD5 用于内容标签，不用于身份认证。
  md5_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  md5_hash.Update(data, len);
  md5_hash.Final(md5_digest);

  std::string etag;
  // 每个摘要字节展开为两个十六进制字符。
  etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(md5_digest, std::back_inserter(etag));

  rgw::sal::Attrs attrs;
  bufferlist etag_bl;
  etag_bl.append(etag);
  // 将同一标签存入对象属性，便于后续按键查询。
  attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

  // Set user-provided attributes if present
  // 合入外部内容属性和字符串形式的自定义元数据。
  c_meta_to_attrs(dpp, user_attrs, attrs);

  // 以当前时间请求设置修改时间，同时接收驱动回填的时间。
  ceph::real_time mtime = ceph::real_clock::now();
  // 将日志和等待方式传到提交阶段，不附加请求跟踪对象。
  req_context rctx{dpp, y, nullptr};

  // RADOS 路径在此等待尾部写入，再准备桶索引、写对象头并发起索引完成操作。
  ret = writer->complete(
                          len,              /* accounted_size */
                          etag,             /* etag */
                          &mtime,           /* mtime (output) */
                          mtime,            /* set_mtime */
                          attrs,            /* attrs (includes RGW_ATTR_ETAG) */
                          std::nullopt,     /* cksum */
                          ceph::real_time(),/* delete_at (epoch = no expiry) */
                          nullptr,          /* if_match */
                          nullptr,          /* if_nomatch */
                          nullptr,          /* user_data */
                          nullptr,          /* zones_trace */
                          nullptr,          /* canceled */
                          rctx, 0);

  // RADOS 桶索引的完成操作经异步接口提交，返回零不代表索引回调已经执行。
  // 若回调报告桶正在重新分片，索引完成管理器会将该操作重新排队。
  // 仅在提交返回零时复制标签，容量不足会截断且不改变返回码。
  if (ret == 0 && etag_out && etag_len > 0) {
    std::snprintf(etag_out, etag_len, "%s", etag.c_str());
  }

  // 把提交结果交给调用方，本层不重试超时的写入。
  return ret;
}

// 创建和按旧标签更新共用此入口，条件随正文一起交给驱动提交。
int rgw_put_object_conditional( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      const CRgwBuffer* buffer,
      const char* if_match, const char* if_nomatch, int* canceled, const CRgwObjectMeta* user_attrs,
      char* etag_out, size_t etag_len) {
  // 还原跨语言句柄，后续准备与提交沿用同一等待方式。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 取消或失败时让有容量的标签输出保持空串。
  if (etag_out && etag_len > 0) etag_out[0] = '\0';

  // 缺少缓冲区表示本次尝试写入空正文。
  const uint8_t* data = buffer ? buffer->data : nullptr;
  size_t len = buffer ? buffer->len : 0;

  // 先清零可选的取消标志，调用方仍须优先检查返回码。
  if (canceled) *canceled = 0;

  // 这里只验证写入地址和对象标识，条件组合由调用方选择。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || (!data && len > 0)) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_put_object_conditional: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_put_object_conditional: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载桶失败直接返回，即使指定匹配条件也不转换此处的缺桶错误。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 只取得目标句柄，避免把写前独立查询当作原子条件判断。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  // 无法构造目标时按分配失败返回。
  if (!obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_put_object_conditional: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 从桶策略取写入所有者，放置规则也沿用该桶设置。
  ACLOwner owner = bucket->get_acl().get_owner();
  const rgw_placement_rule& placement_rule = bucket->get_placement_rule();
  // 为本次尝试生成独立操作标记。
  std::string unique_tag = driver->zone_unique_id(driver->get_new_req_id());

  // 用原子写入器承接正文，匹配条件留到完成阶段传入。
  std::unique_ptr<rgw::sal::Writer> writer = driver->get_atomic_writer(
    dpp, y, obj.get(), owner, &placement_rule, 0, unique_tag);

  // 缺少写入器时返回内存不足，取消标志仍为零。
  if (!writer) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_put_object_conditional: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 准备写入布局，失败时尚未检查提交条件。
  ret = writer->prepare(y);
  if (ret < 0) {
    return ret;
  }

  bufferlist bl;
  // 复制借用的字节，移交缓冲区后仍可读取原文计算新标签。
  bl.append(reinterpret_cast<const char*>(data), len);
  // 从偏移零写入候选正文，此时旧标签条件仍可能失败。
  ret = writer->process(std::move(bl), 0);
  // 数据处理错误直接返回，不归为条件取消。
  if (ret < 0) {
    return ret;
  }

  // 用末尾偏移和空块结束数据流，失败时不进入条件提交。
  ret = writer->process(bufferlist(), len);
  if (ret < 0) {
    return ret;
  }

  // 新标签取自本次正文，与用于比较的旧标签分开。
  unsigned char md5_digest[CEPH_CRYPTO_MD5_DIGESTSIZE];
  ceph::crypto::MD5 md5_hash;
  // 允许用 MD5 生成兼容的内容标签。
  md5_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  md5_hash.Update(data, len);
  md5_hash.Final(md5_digest);

  std::string etag;
  // 按摘要字节数的两倍预留十六进制文本空间。
  etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(md5_digest, std::back_inserter(etag));

  rgw::sal::Attrs attrs;
  bufferlist etag_bl;
  etag_bl.append(etag);
  // 将新标签作为候选对象的属性提交。
  attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

  // Set user-provided attributes if present
  // 追加用户属性，输入元数据中的标签不会覆盖计算值。
  c_meta_to_attrs(dpp, user_attrs, attrs);

  // 提交使用当前修改时间及本次调用的等待上下文。
  ceph::real_time mtime = ceph::real_clock::now();
  req_context rctx{dpp, y, nullptr};
  // 单独接收后端取消状态，返回码为零也可能取消。
  bool was_canceled = false;

  // 创建传入星号不匹配条件，更新传入旧标签匹配条件，均由驱动在提交时判断。
  ret = writer->complete(
                            len,              /* accounted_size */
                            etag,             /* etag */
                            &mtime,           /* mtime (output) */
                            mtime,            /* set_mtime */
                            attrs,            /* attrs (includes RGW_ATTR_ETAG and user attrs) */
                            std::nullopt,     /* cksum */
                            ceph::real_time(),/* delete_at (epoch = no expiry) */
                            if_match,         /* if_match */
                            if_nomatch,       /* if_nomatch */
                            nullptr,          /* user_data */
                            nullptr,          /* zones_trace */
                            &was_canceled,    /* canceled */
                            rctx, 0);

  // Backend returns ERR_PRECONDITION_FAILED when if_match/if_nomatch fails;
  // set canceled=1.
  //
  // when if_match etag is used the backend reports a missing object as
  // ENOENT rather than ERR_PRECONDITION_FAILED
  // 仅将前提失败或带匹配条件的提交缺失转换为取消，其他错误仍向上传播。
  if (ret == -ERR_PRECONDITION_FAILED || (ret == -ENOENT && if_match)) {
    // 返回零配合取消标志，Rust 据写入模式分别报告已存在或前提失败。
    if (canceled) *canceled = 1;
    return 0;
  }

  // 其余路径把驱动的布尔取消状态转换为跨语言整数。
  if (canceled) *canceled = was_canceled ? 1 : 0;

  // 只有成功且未取消时才交付新标签。
  if (ret == 0 && !was_canceled && etag_out && etag_len > 0) {
    std::snprintf(etag_out, etag_len, "%s", etag.c_str());
  }

  return ret;
}

// Read exactly [offset, offset + len) into bl.
// A single ReadOp::read() call returns at most one RADOS stripe
// (RGWRados::Object::Read::read clamps the length to the current stripe and
// to rgw_max_chunk_size), so a range that crosses a stripe or multipart part
// boundary needs several calls. Callers (the lancedb object store) rely on
// getting the full range: lance slices the returned buffer by the requested
// length and panics on a short read.
// 在同一个读操作上补齐非空字节范围，供普通读和条件读共用。
static int read_full_range(rgw::sal::Object::ReadOp* read_op, uint64_t offset,
                           uint64_t len, bufferlist& bl, optional_yield y,
                           const DoutPrefixProvider* dpp) {
  // the whole range is held in memory, so it cannot exceed what bufferlist::length() can represent
  // 整段数据要先装入一个缓冲链，超过其长度类型上限就返回文件过大。
  if (len > std::numeric_limits<decltype(bl.length())>::max()) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: range of " << len << " bytes at offset "
                      << offset << " is too big to read into memory" << dendl;
    return -EFBIG;
  }
  // 调用方已排除零长度，这里将半开区间换成 SAL 包含末字节的终点。
  const int64_t end_ofs = offset + len - 1;
  uint64_t cur_ofs = offset;
  // 每轮从尚未读取的首字节继续，跨条带时保持终点不变。
  while (cur_ofs <= static_cast<uint64_t>(end_ofs)) {
    bufferlist chunk;
    // 用独立缓冲区接收本轮实际返回的数据。
    const int ret = read_op->read(cur_ofs, end_ofs, chunk, y, dpp);
    // 任一段出错都让整次读取失败，不交付此前的局部结果。
    if (ret < 0) {
      return ret;
    }
    // 未到终点却没有新字节时无法推进，按短读报错以免空转。
    if (chunk.length() == 0) {
      // the object shrank underneath us (e.g. overwritten with a shorter one)
      ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: short read at offset " << cur_ofs
                        << " of range [" << offset << ", " << end_ofs
                        << "], got " << bl.length() << " of " << len << " bytes" << dendl;
      return -EIO;
    }
    // 按实际收到的字节数推进，不能假定一次读满。
    cur_ofs += chunk.length();
    // 把本轮缓冲链转入结果，按对象偏移保持顺序。
    bl.claim_append(chunk);
  }
  // 防御性裁去超出请求末尾的字节。
  if (bl.length() > len) {
    // should not happen: read() never returns past end_ofs
    bl.splice(len, bl.length() - len);
  }
  return 0;
}

// Callers issue ranged reads (offset/length) for large objects.
// Read length is clamped to min(requested, obj_size - offset).
// TODO: explore streaming reads via callback-based Rust FFI.
// 将限制在对象边界内的范围读成一块由调用方释放的连续内存。
int rgw_get_object( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      uint64_t offset, uint64_t length, CRgwBuffer* buffer) {
  // 借用驱动和日志句柄，沿用调用方指定的等待方式。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 对象定位参数和接收结构都必须有效。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !buffer) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_get_object: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_get_object: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << " offset=" << offset
                     << " length=" << length << dendl;

  // 先标记为无数据，后续只有完整读取才设置有效长度。
  buffer->data = nullptr;
  buffer->len = 0;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 按桶类型查找对象所在的桶，失败时保留空输出。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 按键和可选版本取得句柄，分配失败返回内存不足。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  if (!obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_get_object: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 先加载对象状态以取得本次裁剪范围所需的大小。
  ret = obj->load_obj_state(dpp, y);
  // 状态加载出错时不能用默认大小继续读取。
  if (ret < 0) {
    return ret;
  }

  // 成功加载也可能得到不存在的状态，单独返回对象缺失。
  if (!obj->exists()) {
    return -ENOENT;
  }

  // 后续偏移和长度均以对象字节数为界。
  uint64_t obj_size = obj->get_size();

  // 先拒绝到达或越过末尾的起点，空对象从零读也会走此分支。
  if (offset >= obj_size) {
    ldpp_dout(dpp, 5) << "sal_wrapper: rgw_get_object: offset "
        << offset << " >= object size " << obj_size << dendl;
    return -ERANGE;
  }

  uint64_t read_len = length;
  // 全读哨兵或超长请求都截到剩余字节数，避免直接相加溢出。
  if (length == UINT64_MAX || length > obj_size - offset) {
    read_len = obj_size - offset;
  }

  // 起点合法且请求零字节时无需分配内存。
  if (read_len == 0) {
    return 0;
  }

  // 为跨语言返回值一次分配裁剪后的连续空间。
  buffer->data = static_cast<uint8_t*>(malloc(read_len));
  // 分配失败时尚未启动正文读取。
  if (!buffer->data) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_get_object: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 取得同一次范围读取要复用的操作对象。
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = obj->get_read_op();

  // 准备底层读取状态，失败时释放刚分配的输出区并清空指针。
  ret = read_op->prepare(y, dpp);
  if (ret < 0) {
    free(buffer->data);
    buffer->data = nullptr;
    return ret;
  }

  bufferlist bl;
  // 跨条带补读直到覆盖整个裁剪范围。
  ret = read_full_range(read_op.get(), offset, read_len, bl, y, dpp);
  // 读失败时回收输出区，已累积的分片随局部缓冲链销毁。
  if (ret < 0) {
    free(buffer->data);
    buffer->data = nullptr;
    return ret;
  }

  // 完整复制到调用方可访问的内存后才公布长度。
  bl.begin().copy(read_len, reinterpret_cast<char*>(buffer->data));
  buffer->len = read_len;

  return 0;
}

// 为非空范围配置读条件，驱动通过准备阶段的返回码报告条件结果。
int rgw_get_object_conditional( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      uint64_t offset, uint64_t length,
      const char* if_match, const char* if_nomatch,
      const int64_t* if_modified_since, const int64_t* if_unmodified_since,
      CRgwBuffer* buffer) {
  // 将跨语言上下文还原为本次读操作需要的驱动和等待方式。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 缺少对象键或接收结构等必需参数时拒绝请求。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !buffer) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_get_object_conditional: invalid args" << dendl;
    return -EINVAL;
  }

  // 先把输出置空，条件失败时不交付正文。
  buffer->data = nullptr;
  buffer->len = 0;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载指定命名空间中的桶，失败时不求值对象条件。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 创建对应版本的对象句柄，空句柄按内存不足返回。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  if (!obj) {
    return -ENOMEM;
  }

  // 先读取对象状态，加载错误直接传出。
  ret = obj->load_obj_state(dpp, y);
  if (ret < 0) {
    return ret;
  }

  // 对象缺失优先于后面的范围和标签判断。
  if (!obj->exists()) {
    return -ENOENT;
  }

  // 取本次状态中的对象字节数作为范围上限。
  uint64_t obj_size = obj->get_size();

  // 起点必须小于对象大小，等于末尾也会返回范围错误。
  if (offset >= obj_size) {
    ldpp_dout(dpp, 5) << "sal_wrapper: rgw_get_object_conditional: offset "
        << offset << " >= object size " << obj_size << dendl;
    return -ERANGE;
  }

  uint64_t read_len = length;
  // 最大无符号长度和越过末尾的长度都按剩余字节数处理。
  if (length == UINT64_MAX || length > obj_size - offset) {
    read_len = obj_size - offset;
  }

  // 合法起点的零长度请求在设置条件前就返回成功。
  if (read_len == 0) {
    return 0;
  }

  // 预留连续输出空间，内存不足时不再准备条件读。
  buffer->data = static_cast<uint8_t*>(malloc(read_len));
  if (!buffer->data) {
    return -ENOMEM;
  }

  // 将所有条件绑定到随后读取正文的同一个操作。
  std::unique_ptr<rgw::sal::Object::ReadOp> read_op = obj->get_read_op();

  // Set conditional parameters
  // 两个时间值保留到读操作结束，参数中只保存它们的地址。
  ceph::real_time mod_time, unmod_time;
  // 提供匹配条件时交由驱动核对当前标签。
  if (if_match) {
    read_op->params.if_match = if_match;
  }
  // 不匹配条件独立传入，不在封装层比较标签。
  if (if_nomatch) {
    read_op->params.if_nomatch = if_nomatch;
  }
  // 将调用方给出的纪元秒转换为检查是否已修改的时间点。
  if (if_modified_since) {
    mod_time = ceph::real_clock::from_time_t(static_cast<time_t>(*if_modified_since));
    read_op->params.mod_ptr = &mod_time;
  }
  // 未修改条件使用另一个时间点，避免覆盖前一条件引用的值。
  if (if_unmodified_since) {
    unmod_time = ceph::real_clock::from_time_t(static_cast<time_t>(*if_unmodified_since));
    read_op->params.unmod_ptr = &unmod_time;
  }

  // 由驱动检查读前提，保留未修改和前提失败等不同错误码。
  ret = read_op->prepare(y, dpp);
  // 条件未通过或准备出错时回收预分配的输出区。
  if (ret < 0) {
    free(buffer->data);
    buffer->data = nullptr;
    return ret;
  }

  bufferlist bl;
  // 条件通过后复用已准备的操作，跨条带补齐正文。
  ret = read_full_range(read_op.get(), offset, read_len, bl, y, dpp);
  // 后续任一段失败都撤销输出缓冲区，不返回半段数据。
  if (ret < 0) {
    free(buffer->data);
    buffer->data = nullptr;
    return ret;
  }

  // 将完整范围复制到连续内存并交付实际字节数。
  bl.begin().copy(read_len, reinterpret_cast<char*>(buffer->data));
  buffer->len = read_len;

  return 0;
}

// 删除一个对象或指定实例，把删除时已经不存在视为达到目标。
int rgw_delete_object( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
    CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id) {
  // 取回本次删除使用的驱动和调用上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 缺少定位对象所需的句柄或键名时拒绝删除。
  if (!driver || !bucket_id || !obj_id || !obj_id->key) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_delete_object: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_delete_object: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 桶加载错误原样传出，缺桶不走后面的幂等分支。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 从对象标识构造删除目标，无法分配句柄时停止。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  if (!obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_delete_object: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 由目标对象创建驱动专用的删除操作。
  std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
  // 直接执行删除，不在删除前另查一次存在性。
  ret = del_op->delete_obj(dpp, y, 0);

  // 只有删除步骤的缺失错误转为成功，方便调用方重复删除。
  if (ret == -ENOENT) {
    return 0;
  }

  return ret;
}

// 查询对象状态并复制属性，使返回值在 SAL 句柄销毁后仍然有效。
int rgw_head_object( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      CRgwObjectMeta* meta) {
  // 恢复读取元数据所需的驱动和请求上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 除对象定位参数外，调用方还须提供可写的元数据结构。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !meta) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_head_object: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_head_object: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  // 先清空所有输出字段，缺少的属性将保留空指针。
  meta->size = 0;
  meta->etag = nullptr;
  meta->content_type = nullptr;
  meta->last_modified = 0;
  meta->last_modified_ns = 0;
  meta->content_encoding = nullptr;
  meta->content_disposition = nullptr;
  meta->content_language = nullptr;
  meta->cache_control = nullptr;
  meta->metadata = nullptr;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 先确定对象所属桶，查桶失败不再分配结果字符串。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 为指定键或实例取得对象句柄，空句柄按分配失败处理。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  if (!obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_head_object: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 由驱动加载大小、修改时间和属性，无需读取正文范围。
  ret = obj->load_obj_state(dpp, y);
  // 状态加载失败时直接保留驱动错误。
  if (ret < 0) {
    return ret;
  }

  // 明确区分对象缺失和实际存在的零字节对象。
  if (!obj->exists()) {
    return -ENOENT;
  }

  // 从同一次状态读取大小，将修改时间拆为整秒和秒内纳秒。
  meta->size = obj->get_size();
  const auto mtime = ceph::real_clock::to_timespec(obj->get_mtime());
  meta->last_modified = mtime.tv_sec;
  meta->last_modified_ns = mtime.tv_nsec;

  // 属性表由对象持有，跨语言返回的字符串需另行复制。
  const rgw::sal::Attrs& attrs = obj->get_attrs();

  // 从已存属性取标签，无需重新计算正文摘要。
  auto etag_iter = attrs.find(RGW_ATTR_ETAG);
  // 有标签时限制复制长度，缺失时保留空指针。
  if (etag_iter != attrs.end()) {
    meta->etag = strndup(etag_iter->second.to_str().c_str(), MAX_ETAG_LEN);
    // 首个字符串分配失败时尚无其他字符串需要回收。
    if (!meta->etag) {
      ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_head_object: allocation failed" << dendl;
      return -ENOMEM;
    }
  }

  // 内容类型独立于标签，可能只存在其中一项。
  auto ct_iter = attrs.find(RGW_ATTR_CONTENT_TYPE);
  // 复制已有类型值，避免把临时字符串地址交给调用方。
  if (ct_iter != attrs.end()) {
    meta->content_type = strdup(ct_iter->second.to_str().c_str());
    // 第二次分配失败时释放此前可能已复制的标签。
    if (!meta->content_type) {
      free(meta->etag);
      meta->etag = nullptr;
      ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_head_object: allocation failed" << dendl;
      return -ENOMEM;
    }
  }

  // Extract additional attributes
  // 以下可选属性复制失败时也会留下空指针，本路径不另报内存错误。
  auto ce_iter = attrs.find(RGW_ATTR_CONTENT_ENC);
  // 仅在属性存在时返回内容编码。
  if (ce_iter != attrs.end()) {
    meta->content_encoding = strdup(ce_iter->second.to_str().c_str());
  }

  auto cd_iter = attrs.find(RGW_ATTR_CONTENT_DISP);
  // 复制内容处置方式，保留原有下载参数。
  if (cd_iter != attrs.end()) {
    meta->content_disposition = strdup(cd_iter->second.to_str().c_str());
  }

  auto cl_iter = attrs.find(RGW_ATTR_CONTENT_LANG);
  // 有语言属性时交付独立的语言字符串。
  if (cl_iter != attrs.end()) {
    meta->content_language = strdup(cl_iter->second.to_str().c_str());
  }

  auto cc_iter = attrs.find(RGW_ATTR_CACHE_CONTROL);
  // 缓存控制缺失时保持初始化的空值。
  if (cc_iter != attrs.end()) {
    meta->cache_control = strdup(cc_iter->second.to_str().c_str());
  }

  // Extract custom metadata (x-amz-meta-*) as JSON
  json_spirit::mObject metadata_obj;
  // 使用与写入时相同的用户元数据前缀筛选内部属性。
  std::string meta_prefix = std::string(RGW_ATTR_PREFIX RGW_AMZ_META_PREFIX);
  // 逐条检查属性名，排除标签、策略等非用户字段。
  for (const auto& [attr_name, attr_value] : attrs) {
    // 仅匹配从首字符开始的完整前缀。
    if (attr_name.compare(0, meta_prefix.length(), meta_prefix) == 0) {
      // 剥离内部前缀，以调用方原来的键名保存字符串值。
      std::string key = attr_name.substr(meta_prefix.length());
      metadata_obj[key] = attr_value.to_str();
    }
  }

  // 没有用户属性时保持空指针，不返回空对象文本。
  if (!metadata_obj.empty()) {
    // 将筛选结果序列化后复制出局部字符串的存储区。
    std::string metadata_json = json_spirit::write(metadata_obj);
    meta->metadata = strdup(metadata_json.c_str());
  }

  return 0;
}

// 通过桶列表取得一页名字和索引摘要，不逐个打开对象读取正文。
int rgw_list_objects( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const char* prefix,
      const char* delimiter, const char* marker, uint32_t max_keys,
      CRgwListResult* result) {
  // 恢复列表操作所用的驱动、日志前缀和等待方式。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 必须提供桶和结果结构，过滤条件则允许省略。
  if (!driver || !bucket_id || !result) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_list_objects: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_list_objects: bucket=" << bucket_id->name
                     << " prefix='" << (prefix ? prefix : "") << "'"
                     << " delimiter='" << (delimiter ? delimiter : "") << "'"
                     << " marker='" << (marker ? marker : "") << "'"
                     << " max_keys=" << max_keys << dendl;

  // 先构造可安全释放的空页，后续逐步交付数组和标记。
  result->entries = nullptr;
  result->count = 0;
  result->is_truncated = 0;
  result->next_marker = nullptr;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 按桶的命名空间选择列表来源，查桶失败直接返回。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  rgw::sal::Bucket::ListParams params;
  // 空前缀不限制键名，空分隔符不要求归并子层级。
  params.prefix = prefix ? prefix : "";
  params.delim = delimiter ? delimiter : "";
  // 续查标记只携带名字，未提供时从空标记开始。
  params.marker = rgw_obj_key(marker ? marker : "");
  // 只列当前对象，并要求驱动按顺序遍历。
  params.list_versions = false;
  params.allow_unordered = false;

  rgw::sal::Bucket::ListResults results;

  // 将本页上限交给桶列表实现，失败时不转换局部结果。
  ret = bucket->list(dpp, params, max_keys, results, y);
  if (ret < 0) {
    return ret;
  }

  // 分别统计对象和公共前缀，二者共用一个返回数组。
  size_t obj_count = results.objs.size();
  size_t prefix_count = results.common_prefixes.size();
  size_t total_count = obj_count + prefix_count;

  ldpp_dout(dpp, 10) << "rgw_list_objects: found " << obj_count << " objects, "
           << prefix_count << " common_prefixes, "
           << "is_truncated=" << results.is_truncated << dendl;

  // 空页无需分配数组，但仍要处理截断状态。
  if (total_count > 0) {
    // 清零每个槽位，未填入的字符串指针可安全跳过。
    result->entries = static_cast<CRgwListEntry*>(
      calloc(total_count, sizeof(CRgwListEntry)));
    // 数组分配失败时尚无条目需要释放。
    if (!result->entries) {
      ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_list_objects: allocation failed" << dendl;
      return -ENOMEM;
    }

    // 下标始终指向下一个待填写的槽位。
    size_t i = 0;
    // 先逐个复制对象条目，保留其在对象组内的顺序。
    for (const auto& obj : results.objs) {
      // 键名必须独立于驱动返回页的生命周期。
      result->entries[i].key = strdup(obj.key.name.c_str());
      // 键复制失败时只释放前面已填完的条目。
      if (!result->entries[i].key) {
        result->count = i;
        rgw_free_list_result(result);
        ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_list_objects: allocation failed" << dendl;
        return -ENOMEM;
      }
      // 空实例号不分配字符串，非空实例复制失败也会表现为空指针。
      result->entries[i].version_id = obj.key.instance.empty() ?
        nullptr : strdup(obj.key.instance.c_str());
      // 标签按上限复制，空标签不生成空字符串。
      result->entries[i].etag = obj.meta.etag.empty() ?
        nullptr : strndup(obj.meta.etag.c_str(), MAX_ETAG_LEN);
      // 大小和修改时间取自列表条目，无需额外查询对象状态。
      result->entries[i].size = obj.meta.size;
      const auto mtime = ceph::real_clock::to_timespec(obj.meta.mtime);
      result->entries[i].last_modified = mtime.tv_sec;
      result->entries[i].last_modified_ns = mtime.tv_nsec;
      i++;
    }

    // 沿用对象组结束时的下标，在数组尾部追加公共前缀。
    for (const auto& [prefix_name, _] : results.common_prefixes) {
      // 前缀作为名字返回，没有单独的条目类型字段。
      result->entries[i].key = strdup(prefix_name.c_str());
      // 失败时连同对象组和此前已填入的前缀一起回收。
      if (!result->entries[i].key) {
        result->count = i;
        rgw_free_list_result(result);
        ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_list_objects: allocation failed" << dendl;
        return -ENOMEM;
      }
      // 前缀不携带实例和标签，大小用零占位。
      result->entries[i].version_id = nullptr;
      result->entries[i].etag = nullptr;
      result->entries[i].size = 0;
      // 用当前整秒填充前缀时间，不能当作某个对象的修改时间。
      result->entries[i].last_modified = time(nullptr);
      result->entries[i].last_modified_ns = 0;
      i++;
    }
  }

  // 数组全部构造成功后才发布总条数和驱动给出的截断标志。
  result->count = total_count;
  result->is_truncated = results.is_truncated ? 1 : 0;

  // 仅在还有下一页且驱动提供名字时复制标记，不能从数组末项推算。
  if (results.is_truncated && !results.next_marker.name.empty()) {
    result->next_marker = strdup(results.next_marker.name.c_str());
    // 续查标记复制失败时释放整页，避免留下缺少标记的部分结果。
    if (!result->next_marker) {
      rgw_free_list_result(result);
      ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_list_objects: allocation failed" << dendl;
      return -ENOMEM;
    }
  }

  return 0;
}

// 由源对象请求驱动执行本地复制，允许覆盖目标。
int rgw_copy_object( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* src_bucket_id, const CRgwObject* src_obj_id,
      const CRgwBucket* dst_bucket_id, const CRgwObject* dst_obj_id) {
  // 两端共用调用方提供的驱动和等待上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 源和目标都须提供桶描述、对象描述及有效键名。
  if (!driver || !src_bucket_id || !src_obj_id || !src_obj_id->key ||
    !dst_bucket_id || !dst_obj_id || !dst_obj_id->key) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_copy_object: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_copy_object: src_bucket=" << src_bucket_id->name
                     << " src_obj=" << src_obj_id->key
                     << " dst_bucket=" << dst_bucket_id->name
                     << " dst_obj=" << dst_obj_id->key << dendl;

  std::unique_ptr<rgw::sal::Bucket> src_bucket;
  // 先解析源桶，失败时无需访问目标。
  int ret = load_bucket(driver, dpp, src_bucket_id, src_bucket, y);
  if (ret < 0) {
    return ret;
  }

  std::unique_ptr<rgw::sal::Bucket> dst_bucket;
  // 单独解析目标桶，允许两端使用不同租户和桶类型。
  ret = load_bucket(driver, dpp, dst_bucket_id, dst_bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 按指定实例构造源句柄，句柄分配失败与源缺失分别报错。
  std::unique_ptr<rgw::sal::Object> src_obj =
    src_bucket->get_object(make_obj_key(src_obj_id));
  if (!src_obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_copy_object: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 加载源状态，存储错误优先传出。
  ret = src_obj->load_obj_state(dpp, y);
  if (ret < 0) return ret;
  // 仅当源对象确实存在时才准备目标。
  if (!src_obj->exists()) return -ENOENT;

  // 目标只需取得写入句柄，无需预先存在。
  std::unique_ptr<rgw::sal::Object> dst_obj =
    dst_bucket->get_object(make_obj_key(dst_obj_id));
  // 目标分配失败时尚未发起复制。
  if (!dst_obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_copy_object: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 使用目标桶策略的所有者，远端用户和源区域保留空值。
  ACLOwner owner = dst_bucket->get_acl().get_owner();
  rgw_user remote_user;
  rgw_zone_id source_zone;
  // 目标布局由目标桶决定，调用方不另行提供替换属性。
  const rgw_placement_rule& dest_placement = dst_bucket->get_placement_rule();
  rgw::sal::Attrs attrs;

  // 交给驱动执行对象复制，封装层不把正文读回再写入。
  ret = src_obj->copy_object(
                            owner,
                            remote_user,      /* empty = local copy, not cross-cluster */
                            nullptr,          /* info */
                            source_zone,      /* empty = local zone */
                            dst_obj.get(),
                            dst_bucket.get(),
                            src_bucket.get(),
                            dest_placement,
                            nullptr,          /* src_mtime */
                            nullptr,          /* mtime */
                            nullptr,          /* mod_ptr */
                            nullptr,          /* unmod_ptr */
                            false,            /* high_precision_time */
                            // 源和目标的标签条件均留空，允许覆盖已有目标。
                            nullptr,          /* if_match */
                            nullptr,          /* if_nomatch */
                            nullptr,          /* dest_if_match */
                            nullptr,          /* dest_if_nomatch */
                            // 选择沿用源属性的模式，不要求源比目标更新。
                            rgw::sal::ATTRSMOD_NONE,
                            false,            /* copy_if_newer */
                            attrs,
                            RGWObjCategory::Main,
                            0,                /* olh_epoch */
                            boost::none,      /* delete_at */
                            nullptr,          /* version_id */
                            nullptr,          /* tag */
                            nullptr,          /* etag */
                            nullptr,          /* progress_cb */
                            nullptr,          /* progress_data */
                            nullptr,          /* dp_factory */
                            dpp, y);

  // 将驱动复制结果直接返回给调用方。
  return ret;
}

// 条件复制先确认源存在，星号不匹配条件在这里单独预查目标。
int rgw_copy_object_conditional( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* src_bucket_id, const CRgwObject* src_obj_id,
      const CRgwBucket* dst_bucket_id, const CRgwObject* dst_obj_id, const char* if_match,
      const char* if_nomatch) {
  // 从调用方借用本次源端检查和复制共用的上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 缺少任一端的桶或键名都无法完成复制。
  if (!driver || !src_bucket_id || !src_obj_id || !src_obj_id->key ||
    !dst_bucket_id || !dst_obj_id || !dst_obj_id->key) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_copy_object_conditional: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_copy_object_conditional: src_bucket=" << src_bucket_id->name
                     << " src_obj=" << src_obj_id->key
                     << " dst_bucket=" << dst_bucket_id->name
                     << " dst_obj=" << dst_obj_id->key << dendl;

  // Check source exists before checking destination conditions
  std::unique_ptr<rgw::sal::Bucket> src_bucket;
  // 先加载源桶，使源端错误先于目标存在性判断返回。
  int ret = load_bucket(driver, dpp, src_bucket_id, src_bucket, y);
  if (ret < 0) return ret;

  // 按源版本取对象句柄，分配失败时不再查目标。
  std::unique_ptr<rgw::sal::Object> src_obj =
    src_bucket->get_object(make_obj_key(src_obj_id));
  if (!src_obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_copy_object_conditional: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 读取源状态并保留读取错误。
  ret = src_obj->load_obj_state(dpp, y);
  if (ret < 0) return ret;
  // 源不存在时直接返回缺失，即使目标也已存在。
  if (!src_obj->exists()) return -ENOENT;

  // XXX: this check-then-copy is not atomic. Another writer could
  // create the destination between our existence check and the copy_object
  // call below. RGW's copy_object API only supports source-side preconditions
  // (if_match/if_nomatch check the source etag), not destination-side
  // preconditions, so we cannot make this atomic without changes to the
  // SAL copy_object interface.
  // Rust 的仅创建复制传入星号，目标存在性检查与实际写入之间没有锁。
  if (if_nomatch && std::string(if_nomatch) == "*") {
    std::unique_ptr<rgw::sal::Bucket> check_bucket;
    // 预查目标桶失败直接退出，不会进入正式复制。
    ret = load_bucket(driver, dpp, dst_bucket_id, check_bucket, y);
    if (ret < 0) return ret;

    // 预查使用临时对象句柄，稍后复制会重新构造目标。
    std::unique_ptr<rgw::sal::Object> check_obj =
      check_bucket->get_object(make_obj_key(dst_obj_id));
    // 如果未取得预查句柄，此处仍会继续尝试复制。
    if (check_obj) {
      // 读取这一时刻的目标状态，读取错误不会在此传出。
      ret = check_obj->load_obj_state(dpp, y);
      // 仅在成功查到目标存在时报告冲突，Rust 将其映射为已存在。
      if (ret == 0 && check_obj->exists()) {
        return -EEXIST;
      }
    }
  }

  std::unique_ptr<rgw::sal::Bucket> dst_bucket;
  // 重新解析实际复制使用的目标桶，此时并发写入可能已经创建目标。
  ret = load_bucket(driver, dpp, dst_bucket_id, dst_bucket, y);
  if (ret < 0) return ret;

  // 为正式写入取得目标句柄，这次分配失败会中止复制。
  std::unique_ptr<rgw::sal::Object> dst_obj =
    dst_bucket->get_object(make_obj_key(dst_obj_id));
  if (!dst_obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_copy_object_conditional: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 复制所有者取自目标桶，按本地区域操作传参。
  ACLOwner owner = dst_bucket->get_acl().get_owner();
  rgw_user remote_user;
  rgw_zone_id source_zone;
  // 使用目标桶放置规则，不额外指定属性替换值。
  const rgw_placement_rule& dest_placement = dst_bucket->get_placement_rule();
  rgw::sal::Attrs attrs;

  // 默认不向源端传递不匹配条件。
  const char* copy_if_nomatch = nullptr;
  // 只有非星号值会继续参与源标签比较。
  if (if_nomatch && std::string(if_nomatch) != "*") {
    copy_if_nomatch = if_nomatch;
  }

  // 由源对象发起复制，目标端两个条件参数在本调用中均为空。
  ret = src_obj->copy_object(
                            owner,
                            remote_user,      /* empty = local copy */
                            nullptr,          /* info */
                            source_zone,      /* empty = local zone */
                            dst_obj.get(),
                            dst_bucket.get(),
                            src_bucket.get(),
                            dest_placement,
                            nullptr,          /* src_mtime */
                            nullptr,          /* mtime */
                            nullptr,          /* mod_ptr */
                            nullptr,          /* unmod_ptr */
                            false,            /* high_precision_time */
                            // 这里的匹配和不匹配参数约束源对象，不能保护预查后的目标。
                            if_match,         /* if_match */
                            copy_if_nomatch,  /* if_nomatch */
                            nullptr,          /* dest_if_match */
                            nullptr,          /* dest_if_nomatch */
                            // 属性沿用源端，不按修改时间决定是否复制。
                            rgw::sal::ATTRSMOD_NONE,
                            false,            /* copy_if_newer */
                            attrs,
                            RGWObjCategory::Main,
                            0,                /* olh_epoch */
                            boost::none,      /* delete_at */
                            nullptr,          /* version_id */
                            nullptr,          /* tag */
                            nullptr,          /* etag */
                            nullptr,          /* progress_cb */
                            nullptr,          /* progress_data */
                            nullptr,          /* dp_factory */
                            dpp, y);

  // 复制阶段的错误原样交还，不转成条件写的取消标志。
  return ret;
}

// 共用一次桶加载逐键删除，最终只返回批次是否有失败。
int rgw_delete_objects( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const char* const* keys,
      size_t count) {
  // 从调用方取回整批操作共用的驱动和等待上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 仅当键数非零时才要求提供键数组。
  if (!driver || !bucket_id || (!keys && count > 0)) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_delete_objects: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_delete_objects: bucket=" << bucket_id->name
                     << " count=" << count << dendl;

  // 空批次直接成功，跳过桶查找。
  if (count == 0) {
    return 0;
  }

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 整批共用的桶加载失败时直接返回该错误。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 逐键错误只计数，不保存每个键的错误码。
  int failed = 0;
  // 按数组下标顺序尝试全部键，前一项失败不阻止下一项。
  for (size_t i = 0; i < count; i++) {
    // 空键指针计一次失败，跳过本项的对象构造。
    if (!keys[i]) {
      ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_delete_objects: null key at index " << i << dendl;
      failed++;
      continue;
    }

    // 数组只传名字，因此本接口不能逐项选择版本。
    std::unique_ptr<rgw::sal::Object> obj =
      bucket->get_object(rgw_obj_key(keys[i]));
    // 句柄分配失败只影响当前键。
    if (!obj) {
      ldpp_dout(dpp, 1) << "rgw_delete_objects: failed to create object for key '"
               << keys[i] << "'" << dendl;
      failed++;
      continue;
    }

    // 为当前对象单独创建删除操作。
    std::unique_ptr<rgw::sal::Object::DeleteOp> del_op = obj->get_delete_op();
    // 直接删除并在本轮检查结果，已删对象不参与回滚。
    int del_ret = del_op->delete_obj(dpp, y, 0);
    // 缺失视为已删除，其余负值累加到批次失败数。
    if (del_ret < 0 && del_ret != -ENOENT) {
      ldpp_dout(dpp, 1) << "rgw_delete_objects: failed to delete '"
               << keys[i] << "': " << del_ret << dendl;
      failed++;
    } else {
      ldpp_dout(dpp, 10) << "rgw_delete_objects: deleted '"
                << keys[i] << "'" << dendl;
    }
  }

  // 有任一失败就汇总成输入输出错误，不能据此推断整批未生效。
  if (failed > 0) {
    ldpp_dout(dpp, 1) << "rgw_delete_objects: " << failed << " of "
             << count << " deletes failed" << dendl;
    return -EIO;
  }

  return 0;
}

// 创建分段上传会话，将最终对象需要的用户属性交给驱动保存。
int rgw_multipart_init( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      const CRgwObjectMeta* meta, char* upload_id_out, size_t upload_id_len) {
  // 还原创建上传会话所需的驱动与调用上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 除目标键外还须提供非空且有容量的上传标识输出区。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !upload_id_out || upload_id_len == 0) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_init: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_multipart_init: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  // 通过参数检查后先清空旧标识，避免误用失败结果。
  upload_id_out[0] = '\0';

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载目标桶以取得上传的所有者和放置规则。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 用空上传标识请求新会话，此处只用对象名定位。
  std::string initial_upload_id;
  std::unique_ptr<rgw::sal::MultipartUpload> upload =
    bucket->get_multipart_upload(obj_id->key, initial_upload_id);
  // 无法分配上传句柄时尚未初始化后端会话。
  if (!upload) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_init: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 取桶策略所有者并复制放置规则供初始化使用。
  ACLOwner owner = bucket->get_acl().get_owner();
  rgw_placement_rule placement = bucket->get_placement_rule();
  rgw::sal::Attrs attrs;

  // Convert CRgwObjectMeta to rgw::sal::Attrs if provided
  // 先把可选内容属性和自定义元数据转成 SAL 属性。
  c_meta_to_attrs(dpp, meta, attrs);

  // 让驱动建立上传元数据，初始化失败不返回标识。
  ret = upload->init(dpp, y, owner, placement, attrs);
  if (ret < 0) {
    return ret;
  }

  // 初始化成功后才从会话取出驱动生成的标识。
  std::string id = upload->get_upload_id();
  // 按调用方容量复制，过小会截断且不会自动撤销已建会话。
  std::snprintf(upload_id_out, upload_id_len, "%s", id.c_str());

  return 0;
}

// 写入一个编号分段，返回供最终合并核对的分段标签。
int rgw_multipart_put_part( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      const char* upload_id, uint32_t part_num, const uint8_t* data,
      size_t len, char* etag_out, size_t etag_len) {
  // 从跨语言句柄恢复分段写入上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 必须指定会话和标签输出区，非空正文还须有数据地址。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !upload_id ||
    !etag_out || etag_len == 0 || (!data && len > 0)) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_put_part: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_multipart_put_part: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;
  // 在启动分段写入前清空上次标签。
  etag_out[0] = '\0';

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载会话所属的桶，失败时不尝试分配写入器。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 用键名和已有上传标识重建会话句柄，未在此创建新上传。
  std::unique_ptr<rgw::sal::MultipartUpload> upload =
    bucket->get_multipart_upload(obj_id->key, upload_id);
  // 获取不到会话句柄时返回内存不足。
  if (!upload) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_put_part: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 另外取得目标对象句柄，供分段写入器确定对象身份。
  std::unique_ptr<rgw::sal::Object> obj = bucket->get_object(make_obj_key(obj_id));
  // 目标句柄分配失败时不能继续准备分段。
  if (!obj) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_put_part: failed to allocate object" << dendl;
    return -ENOMEM;
  }

  // 使用桶策略的所有者和桶放置规则写入本段。
  ACLOwner owner = bucket->get_acl().get_owner();
  const rgw_placement_rule& placement_rule = bucket->get_placement_rule();
  // 分段号同时以数值和十进制文本传入，此处不校验编号范围。
  std::unique_ptr<rgw::sal::Writer> writer = upload->get_writer(
    dpp, y, obj.get(), owner, &placement_rule, part_num,
    std::to_string(part_num));

  // 无法创建本段写入器时保留空标签并退出。
  if (!writer) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_put_part: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 准备该会话下的分段布局，失败时不提交正文。
  ret = writer->prepare(y);
  if (ret < 0) {
    return ret;
  }

  bufferlist bl;
  // 复制本段原始字节，后续仍用调用方的数据计算摘要。
  bl.append(reinterpret_cast<const char*>(data), len);

  // 偏移零以本段开头为基准，无需累加前面各段长度。
  ret = writer->process(std::move(bl), 0);
  // 本段处理失败直接返回，其他分段仍归上传会话管理。
  if (ret < 0) {
    return ret;
  }

  // 在本段长度处冲刷数据流，失败时不登记完成标签。
  ret = writer->process(bufferlist(), len);
  if (ret < 0) {
    return ret;
  }

  // compute etag before complete() so the backend stores the correct value
  // 摘要只覆盖当前分段，不代表最终对象的标签。
  unsigned char md5_digest[CEPH_CRYPTO_MD5_DIGESTSIZE];
  ceph::crypto::MD5 md5_hash;
  // 允许使用 MD5 生成与合并校验一致的分段标签。
  md5_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  md5_hash.Update(data, len);
  md5_hash.Final(md5_digest);

  std::string md5_hex;
  // 为每个摘要字节预留两个字符并转成十六进制。
  md5_hex.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  buf_to_hex(md5_digest, std::back_inserter(md5_hex));

  rgw::sal::Attrs attrs;
  bufferlist etag_bl;
  etag_bl.append(md5_hex);
  // 把标签写入本段属性，提交参数与返回给调用方的值一致。
  attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

  // 记录本段修改时间并携带当前调用上下文。
  ceph::real_time mtime = ceph::real_clock::now();
  req_context rctx{dpp, y, nullptr};

  // 完成本段写入并登记分段信息，最终对象头仍需单独合并提交。
  ret = writer->complete(
                            len,              /* accounted_size */
                            md5_hex,          /* etag */
                            &mtime,           /* mtime (output) */
                            mtime,            /* set_mtime */
                            attrs,            /* attrs */
                            std::nullopt,     /* cksum */
                            ceph::real_time(),/* delete_at (epoch = no expiry) */
                            nullptr,          /* if_match */
                            nullptr,          /* if_nomatch */
                            nullptr,          /* user_data */
                            nullptr,          /* zones_trace */
                            nullptr,          /* canceled */
                            rctx, 0);

  // 分段提交失败时不交付标签，本函数不会调用上传中止接口。
  if (ret < 0) {
    return ret;
  }

  // 回填标签供调用方按分段号保存，容量不足会截断。
  std::snprintf(etag_out, etag_len, "%s", md5_hex.c_str());

  return 0;
}

// 按分段标签合并目标对象，提交成功后再尝试删除上传元数据。
int rgw_multipart_complete( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      const char* upload_id, const char* const* etags, size_t count) {
  // 恢复驱动与请求上下文，锁操作和合并沿用同一等待方式。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 必须定位到上传会话，分段数非零时还须提供标签数组。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !upload_id ||
    (!etags && count > 0)) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_complete: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_multipart_complete: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载目标桶，失败时尚未竞争上传锁。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 用对象名和上传标识定位待合并的会话。
  std::unique_ptr<rgw::sal::MultipartUpload> upload =
    bucket->get_multipart_upload(obj_id->key, upload_id);
  // 空句柄按分配失败处理，会话是否仍存在还要在取锁时确认。
  if (!upload) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_complete: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 用按分段号排序的映射保存期望标签，供驱动逐段核对。
  std::map<int, std::string> part_etags;
  // 按调用方数组位置确定分段号，不按上传结束顺序编号。
  for (size_t i = 0; i < count; i++) {
    // 跳过空指针但不压缩编号，非空指针指向的空串仍会传入。
    if (etags[i]) {
      // 数组下标从零开始，上传分段号从一开始。
      part_etags[static_cast<int>(i + 1)] = etags[i];
    }
  }

  // 收集合并时需要从桶索引移除的分段条目，正文仍可被最终清单引用。
  std::list<rgw_obj_index_key> remove_objs; /* objects to be removed from index listing */
  // 由驱动累加计量字节数，和实际布局偏移分别记录。
  uint64_t accounted_size = 0;
  // 初始未标记压缩，合并时由分段信息确定。
  bool compressed = false;
  // 保存各段汇总后的压缩布局，供驱动写入最终属性。
  RGWCompressionInfo cs_info;
  // 从零字节开始累计合并后的对象偏移。
  off_t ofs = 0;
  // 为驱动提交对象头提供操作标记存储。
  std::string tag;
  // 合并后对象的所有者来自桶访问策略。
  ACLOwner owner = bucket->get_acl().get_owner();
  // 按分段号保留已处理的清单前缀，清理并发上传时用来排除已使用的数据。
  rgw::sal::MultipartUpload::prefix_map_t processed_prefixes;

  // 目标句柄承接最终对象头，与下面用于互斥的上传元数据对象分开。
  std::unique_ptr<rgw::sal::Object> target_obj = bucket->get_object(make_obj_key(obj_id));
  
  // 取本次上传专属的元数据对象，后续锁和版本检查都针对它。
  std::unique_ptr<rgw::sal::Object> meta_obj = upload->get_meta_obj();
  // 指定上传元数据使用额外数据位置。
  meta_obj->set_in_extra_data(true);
  // 用目标对象名作为散列来源，使上传元数据按目标名定位。
  meta_obj->set_hash_source(target_obj->get_name());
  
  /* Take a cls lock on meta_obj to prevent racing completions (or retries)
   * from deleting the parts. This matches the behavior in frontend
   * RGWCompleteMultipart::execute().
   */
  // 从全局配置读取上传锁租期，单位为秒。
  int max_lock_secs_mp = g_ceph_context->_conf.get_val<int64_t>("rgw_mp_lock_max_time");
  // 将秒数转换为序列化器要求的时长。
  const ceph::timespan dur = std::chrono::seconds(max_lock_secs_mp);
  
  // 同一上传的合并者共用元数据对象上的同名锁，不锁整个桶。
  std::unique_ptr<rgw::sal::MPSerializer> serializer = 
    meta_obj->get_serializer(dpp, y, "rgw_multipart_complete");
  // RADOS 先检查元数据存在并独占加锁，成功后启动后台续租。
  ret = serializer->try_lock(dpp, dur, y);
  // 元数据缺失可能是先前请求已经完成，本层不能凭缺失确认成功。
  if (ret == -ENOENT) {
    // Multipart upload was already completed or doesn't exist
    ldpp_dout(dpp, 4) << "NOTICE: Multipart upload already completed or doesn't exist" << dendl;
    return -ERR_NO_SUCH_UPLOAD;
  }
  // 取锁失败时没有权利继续提交目标头。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to acquire lock on meta_obj, ret=" << ret << dendl;
    // 将锁忙或冲突映射为忙错误，其他错误原样返回，本层不循环抢锁。
    if (ret == -EBUSY || ret == -EEXIST) {
      return -ERR_BUSY_RESHARDING;
    }
    return ret;
  }
   
  // Get attributes from meta object before completing
  // This preserves attributes set during init_multipart
  // 持锁读取初始化时保存的上传属性，读取错误在这里不会直接终止合并。
  ret = meta_obj->get_obj_attrs(y, dpp);
  // 只有读取成功才把这些属性装入待提交的目标句柄。
  if (ret == 0) {
    target_obj->set_attrs(meta_obj->get_attrs());
  }

  // RADOS 续租失败会清除持锁标志，提交前复查以阻止已知失锁的合并者。
  if (!serializer->is_locked()) {
    // lock renewal failed, it's not safe to commit the head object
    // 检测到失锁就返回内部错误，不进入对象头写入。
    ret = -ERR_INTERNAL_ERROR;
    ldpp_dout(dpp, 0) << "This multipart completion is already in progress" << ret << dendl;
    return ret;
  }

  // 由驱动核对分段并合成清单，提交目标头时一并传入待移除的分段索引键。
  ret = upload->complete(
    dpp, y, g_ceph_context, part_etags, remove_objs,
    accounted_size, compressed, cs_info, ofs, tag, owner,
    0, target_obj.get(), processed_prefixes, nullptr, nullptr);

  // 合并失败不进入元数据删除循环，RADOS 序列化器析构会停止续租。
  if (ret < 0) {
    return ret;
  }
  // 此次赋值只更新内存中的目标属性，不再提交一次对象头。
  target_obj->set_attrs(meta_obj->get_attrs());

  // 保存上传元数据的版本跟踪器，以便删除时检测并发完成的分段。
  RGWObjVersionTracker objv_tracker = meta_obj->get_version_tracker();
  // 合并阶段使用过的索引键不再带入首次元数据删除。
  remove_objs.clear();
  
  // use cls_version_check() when deleting the meta object to detect part uploads that raced
  // with upload->complete(). any parts that finish after that won't be part of the final
  // upload, so they need to be gc'd and removed from the bucket index before retrying
  // deletion of the multipart meta object
  // 上限包含第一次删除，最多尝试十五次。
  static constexpr auto MAX_DELETE_RETRIES = 15u;
  // 每轮只重试上传元数据清理，不重复合并已提交的目标。
  for (auto i = 0u; i < MAX_DELETE_RETRIES; i++) {
    // remove the upload meta object ; the meta object is not versioned
    // when the bucket is, as that would add an unneeded delete marker
    // 禁止为上传元数据创建删除标记，随删除传入索引键列表和版本跟踪器。
    int del_ret = meta_obj->delete_object(dpp, y, rgw::sal::FLAG_PREVENT_VERSIONING, 
                                          &remove_objs, &objv_tracker);
    // 只有版本冲突且仍有次数时才继续清理，其余结果都结束循环。
    if (del_ret != -ECANCELED || i == MAX_DELETE_RETRIES - 1) {
      // 此处检查的是先前合并的返回码，删除失败也会进入这个非负分支。
      if (ret >= 0) {
        /* serializer's exclusive lock is released */
        // 清除本地持锁标志本身不执行远端解锁，也不能证明元数据已删除。
        serializer->clear_locked();
      } else {
        ldpp_dout(dpp, 1) << "WARNING: failed to remove multipart metadata object " << meta_obj << " ret: " << del_ret << dendl;
        // Don't fail the complete operation if metadata deletion fails
        // The metadata will be cleaned up during bucket deletion
      }
      break;
    }
    
    ldpp_dout(dpp, 20) << "deleting meta_obj is cancelled due to mismatch cls_version: " 
                       << objv_tracker << dendl;
    // 发生版本冲突后重读元数据，确认能否继续查找迟到的分段。
    del_ret = meta_obj->get_obj_attrs(y, dpp);
    // 重读失败就停止清理，最终仍返回此前的合并结果。
    if (del_ret < 0) {
      ldpp_dout(dpp, 1) << "ERROR: failed to get obj attrs, obj=" << meta_obj
			 << " del_ret=" << del_ret << dendl;

      // 元数据已不存在时跳过额外的删除失败日志。
      if (del_ret != -ENOENT) {
	ldpp_dout(dpp, 0) << "ERROR: failed to remove object " << meta_obj << dendl;
      }
      break;
    }

    // 对照已处理前缀清理未纳入最终清单的分段，另收集待删除的索引键。
    del_ret = upload->cleanup_orphaned_parts(dpp, driver->ctx(), y, meta_obj->get_obj(), remove_objs, processed_prefixes);
    // 孤立分段清理失败只记日志，仍进入下一次删除尝试。
    if (del_ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: failed to cleanup orphaned parts. del_ret=" << del_ret << dendl;
    }

    // 清空本地版本跟踪器，此处没有重新复制刚读取的版本。
    objv_tracker.clear();
    // 本轮清理收集的索引键也在下一次删除前被清空。
    remove_objs.clear();
  }

  // 返回合并结果，后续删除和孤立分段清理的错误不会覆盖它。
  return ret;
}

// 按上传标识中止会话，由存储驱动处理剩余分段。
int rgw_multipart_abort( CRgwDriver* driver_ptr, const CRgwDoutPrefix* dpp_ptr,
      CRgwYieldContext* yield_ctx, const CRgwBucket* bucket_id, const CRgwObject* obj_id,
      const char* upload_id) {
  // 取回中止上传所需的驱动及等待上下文。
  auto* driver = get_driver(driver_ptr);
  auto* dpp = get_dpp(dpp_ptr);
  auto y = get_yield(yield_ctx);

  // 缺少目标键或上传标识时不能确定要清理的会话。
  if (!driver || !bucket_id || !obj_id || !obj_id->key || !upload_id) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_abort: invalid args" << dendl;
    return -EINVAL;
  }

  ldpp_dout(dpp, 10) << "rgw_multipart_abort: bucket=" << bucket_id->name
                     << " obj=" << obj_id->key << dendl;

  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 在指定桶的命名空间内查找会话，查桶失败直接返回。
  int ret = load_bucket(driver, dpp, bucket_id, bucket, y);
  if (ret < 0) {
    return ret;
  }

  // 用原键名和上传标识重建待中止的上传句柄。
  std::unique_ptr<rgw::sal::MultipartUpload> upload =
    bucket->get_multipart_upload(obj_id->key, upload_id);
  // 无法分配句柄时尚未请求后端清理。
  if (!upload) {
    ldpp_dout(dpp, 1) << "ERROR: sal_wrapper: rgw_multipart_abort: allocation failed" << dendl;
    return -ENOMEM;
  }

  // 将中止操作交给驱动，保留上传已不存在等后端错误。
  ret = upload->abort(dpp, nullptr, y);

  return ret;
}

// 归还范围读取分配的连续内存，外层结构仍由调用方持有。
void rgw_free_buffer(CRgwBuffer* buffer) {
  // 允许传入空结构指针。
  if (buffer) {
    // 仅释放尚未归还的数据区，随后清空指针以便重复清理。
    if (buffer->data) {
      free(buffer->data);
      buffer->data = nullptr;
    }
    // 即使原来没有数据区也将有效长度归零。
    buffer->len = 0;
  }
}

// 逐项归还查询结果中独立分配的字符串，保留外层结构。
void rgw_free_object_meta(CRgwObjectMeta* meta) {
  // 没有元数据结构时无需清理。
  if (meta) {
    // 标签与类型可能分别缺失，每项释放后都清除原指针。
    if (meta->etag) {
      free(meta->etag);
      meta->etag = nullptr;
    }
    // 只释放查询时复制出的内容类型。
    if (meta->content_type) {
      free(meta->content_type);
      meta->content_type = nullptr;
    }
    // 回收可选的内容编码字符串。
    if (meta->content_encoding) {
      free(meta->content_encoding);
      meta->content_encoding = nullptr;
    }
    // 内容处置方式拥有单独的字符串存储。
    if (meta->content_disposition) {
      free(meta->content_disposition);
      meta->content_disposition = nullptr;
    }
    // 语言属性存在时归还它的副本。
    if (meta->content_language) {
      free(meta->content_language);
      meta->content_language = nullptr;
    }
    // 缓存控制字符串独立于其他内容属性。
    if (meta->cache_control) {
      free(meta->cache_control);
      meta->cache_control = nullptr;
    }
    // 自定义元数据只需释放序列化后的整段文本。
    if (meta->metadata) {
      free(meta->metadata);
      meta->metadata = nullptr;
    }
    // 清除大小及时间两部分，避免复用旧对象状态。
    meta->size = 0;
    meta->last_modified = 0;
    meta->last_modified_ns = 0;
  }
}

// 回收整页或构造失败时已完成的那部分列表结果。
void rgw_free_list_result(CRgwListResult* result) {
  // 空结果指针无需处理。
  if (result) {
    // 空页可能没有数组，仍需检查独立分配的续查标记。
    if (result->entries) {
      // 只遍历已填妥的条目数，允许键名分配失败时部分回收。
      for (size_t i = 0; i < result->count; i++) {
        // 普通对象名和公共前缀都由同一字段持有。
        if (result->entries[i].key) {
          free(result->entries[i].key);
        }
        // 有实例号的条目还需单独归还版本字符串。
        if (result->entries[i].version_id) {
          free(result->entries[i].version_id);
        }
        // 标签副本独立分配，公共前缀通常跳过此项。
        if (result->entries[i].etag) {
          free(result->entries[i].etag);
        }
      }
      // 内部字符串释放完毕后才释放承载指针的数组。
      free(result->entries);
      result->entries = nullptr;
    }
    // 续查标记独立于条目数组，释放后不能再用于下一页。
    if (result->next_marker) {
      free(result->next_marker);
      result->next_marker = nullptr;
    }
    // 清零条目数和截断标志，使结构恢复空页状态。
    result->count = 0;
    result->is_truncated = 0;
  }
}

// 告知调用方接收写入标签所需的缓冲区字节数。
size_t rgw_get_max_etag_len(void) {
  // Buffer size (incl. NUL) a caller must allocate for an ETag out-param.
  return MAX_ETAG_LEN;
}

// 供调用方在创建分段上传前预留完整标识的空间。
size_t rgw_get_max_upload_id_len(void) {
  // Buffer size (incl. NUL) a caller must allocate for an upload-id out-param.
  return MAX_UPLOAD_ID_LEN;
}

// 向外部存储适配器提供分块读取使用的字节数。
uint64_t rgw_get_max_chunk_size(CRgwDriver* driver_ptr) {
  auto* driver = get_driver(driver_ptr);
  // 没有驱动上下文时回退到 4 MiB。
  if (!driver) {
    return 4 * 1024 * 1024; // 4 MB fallback
  }
  // 有驱动时以该驱动上下文的分块配置为准。
  return driver->ctx()->_conf->rgw_max_chunk_size;
}

// 返回静态数组首地址，跨语言调用方只借用版本文本。
const char* rgw_sal_wrapper_version(void) {
  return sal_wrapper_version_string.data();
}

} // extern "C"
