// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "rgw_sync_error_repo.h"
#include "rgw_coroutine.h"
#include "rgw_sal.h"
#include "cls/cmpomap/client.h"

namespace rgw::error_repo {

// prefix for the binary encoding of keys. this particular value is not
// valid as the first byte of a utf8 code point, so we use this to
// differentiate the binary encoding from existing string keys for
// backward-compatibility
// 旧桶名的首字节不能是这个 UTF-8 续字节，扫描时据此选择解码器。
constexpr uint8_t binary_key_prefix = 0x80;

// 将失败定位到源桶分片及可选的索引代，同一分片的不同代可以分别重试。
struct key_type {
  // 包含桶实例和分片号，避免同名桶重建后共用记录。
  rgw_bucket_shard bs;
  // 缺少代号时扫描器先枚举全量任务，不能把缺省代替换成零。
  std::optional<uint64_t> gen;
};

// 给键体加版本边界，外层格式标记由调用者单独写入。
void encode(const key_type& k, bufferlist& bl, uint64_t f=0)
{
  ENCODE_START(1, 1, bl);
  // 先写分片再写可选代号，保留未指定代与第零代的区别。
  encode(k.bs, bl);
  encode(k.gen, bl);
  ENCODE_FINISH(bl);
}

// 按写入顺序恢复键体并消费版本框架。
void decode(key_type& k, bufferlist::const_iterator& bl)
{
  DECODE_START(1, bl);
  // 先恢复桶实例及分片，再读取该分片的代号。
  decode(k.bs, bl);
  decode(k.gen, bl);
  DECODE_FINISH(bl);
}

// 生成可直接用作 OMAP 键的二进制字符串。
std::string encode_key(const rgw_bucket_shard& bs,
                       std::optional<uint64_t> gen)
{
  using ceph::encode;
  const auto key = key_type{bs, gen};
  bufferlist bl;
  // 先写格式字节，读取方无需尝试解析整个桶名就能分流。
  encode(binary_key_prefix, bl);
  // 编码完整键体，返回字符串时保留其中的零字节。
  encode(key, bl);
  return bl.to_str();
}

// 完整校验成功后才覆盖调用方的分片和代号。
int decode_key(std::string encoded,
               rgw_bucket_shard& bs,
               std::optional<uint64_t>& gen)
{
  using ceph::decode;
  key_type key;
  // 缓冲区借用按值传入的字符串，迭代器只在本次调用内使用。
  const auto bl = bufferlist::static_from_string(encoded);
  auto p = bl.cbegin();
  try {
    uint8_t prefix;
    // 空键连标记也读不出，会进入异常分支。
    decode(prefix, p);
    // 其他前缀提示扫描器改解旧文本键，返回时不会清空调用方原有的代号。
    if (prefix != binary_key_prefix) {
      return -EINVAL;
    }
    // 已识别新格式，后续损坏不能再按文本解释。
    decode(key, p);
  } catch (const buffer::error&) {
    // 截断或版本解码失败统一交给扫描器按坏键处理。
    return -EIO;
  }
  // 拒绝版本框架之外的多余字节，避免多个原始键解成同一任务。
  if (!p.end()) {
    return -EIO; // buffer contained unexpected bytes
  }
  // 校验完成后一次交出两个结果。
  bs = std::move(key.bs);
  gen = key.gen;
  return 0;
}

// 从重试记录读取与对象类比较操作同单位的时间。
ceph::real_time decode_value(const bufferlist& bl)
{
  uint64_t value;
  try {
    using ceph::decode;
    // 按无符号整数读取自纪元以来的纳秒数。
    decode(value, bl);
  } catch (const buffer::error&) {
    // 本地都按零读取，但服务端只把空值当零，非空值解码失败时比较不成立。
    value = 0; // empty buffer = 0
  }
  return ceph::real_clock::zero() + ceph::timespan(value);
}

// 将比较和更新封装进同一次对象操作，避免先读后写覆盖新失败。
int write(librados::ObjectWriteOperation& op,
          const std::string& key,
          ceph::real_time timestamp)
{
  // overwrite the existing timestamp if value is greater
  // 按调用方给出的时间排序，补记旧代分片时可用纪元后 1 纳秒占位。
  const uint64_t value = timestamp.time_since_epoch().count();
  using namespace ::cls::cmpomap;
  // 缺键按零比较，因此时间为零也不会新建记录。
  const bufferlist zero = u64_buffer(0); // compare against 0 for missing keys
  // 只有传入值严格较大才写入，相等的重复上报不改变记录。
  return cmp_set_vals(op, Mode::U64, Op::GT, {{key, u64_buffer(value)}}, zero);
}

// 用扫描时读到的时间限制清除范围。
int remove(librados::ObjectWriteOperation& op,
           const std::string& key,
           ceph::real_time timestamp)
{
  // remove the omap key if value >= existing
  // 保持与写入相同的无符号纳秒表示。
  const uint64_t value = timestamp.time_since_epoch().count();
  using namespace ::cls::cmpomap;
  // 相等即可清掉本轮任务，晚到的旧重试不能删掉新失败。
  return cmp_rm_keys(op, Mode::U64, Op::GTE, {{key, u64_buffer(value)}});
}

// 把单条失败的条件写入接到简单协程的提交和完成两个阶段。
class RGWErrorRepoWriteCR : public RGWSimpleCoroutine {
  // 借用同步驱动持有的集群句柄。
  librados::Rados* rados;
  // 复制本数据日志分片对应的仓库对象地址。
  rgw_raw_obj raw_obj;
  // 保存编码后的键，调用者可直接传临时字符串。
  std::string key;
  // 保存本次任务的比较时间，异步提交时不重新取时。
  ceph::real_time timestamp;

  // 持有栈的完成通知器，恢复执行后还需从中取结果。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  // 从连接取得协程上下文并保存排队后仍需使用的参数。
  RGWErrorRepoWriteCR(librados::Rados* rados, const rgw_raw_obj& raw_obj,
                      const std::string& key, ceph::real_time timestamp)
    : RGWSimpleCoroutine(static_cast<CephContext*>(rados->cct())),
      rados(rados), raw_obj(raw_obj),
      key(key), timestamp(timestamp)
  {}

  // 构造条件写并把异步请求交给仓库对象所在的池。
  int send_request(const DoutPrefixProvider *dpp) override {
    librados::ObjectWriteOperation op;
    // 先追加比较写，构造失败就没有待等的完成事件。
    int r = write(op, key, timestamp);
    if (r < 0) {
      return r;
    }
    rgw_rados_ref ref;
    // 解析原始对象的池和对象名，失败时直接返回定位错误。
    r = rgw_get_rados_ref(dpp, rados, raw_obj, &ref);
    if (r < 0) {
      return r;
    }

    // 在提交前关联当前协程栈，允许完成通知唤醒等待者。
    cn = stack->create_completion_notifier();
    // 提交失败直接结束，提交成功才等待通知，本协程默认只尝试一次。
    return ref.aio_operate(cn->completion(), &op);
  }

  // 唤醒后把对象操作的返回码传给记录失败的上层协程。
  int request_complete() override {
    // 返回零也可能只是比较未命中，不能据此推断本次覆盖了旧值。
    return cn->completion()->get_return_value();
  }
};

// 为每次失败创建独立请求，调度由调用方负责。
RGWCoroutine* write_cr(librados::Rados* rados,
                       const rgw_raw_obj& obj,
                       const std::string& key,
                       ceph::real_time timestamp)
{
  return new RGWErrorRepoWriteCR(rados, obj, key, timestamp);
}


// 重放成功或扫描到坏键时，按观察到的时间异步清理记录。
class RGWErrorRepoRemoveCR : public RGWSimpleCoroutine {
  // 清理期间沿用驱动的连接，不接管其生命周期。
  librados::Rados* rados;
  // 固定要清理的仓库，避免扫描换页影响在途操作。
  rgw_raw_obj raw_obj;
  // 保存原始键也能支持清理无法解码的旧条目。
  std::string key;
  // 以本轮读取的时间为可删除记录的上界。
  ceph::real_time timestamp;

  // 跨挂起保留删除请求的完成句柄。
  boost::intrusive_ptr<RGWAioCompletionNotifier> cn;
 public:
  // 复制清理参数，扫描迭代器可继续前进。
  RGWErrorRepoRemoveCR(librados::Rados* rados, const rgw_raw_obj& raw_obj,
                       const std::string& key, ceph::real_time timestamp)
    : RGWSimpleCoroutine(static_cast<CephContext*>(rados->cct())),
      rados(rados), raw_obj(raw_obj),
      key(key), timestamp(timestamp)
  {}

  // 对指定仓库对象提交带时间条件的删除。
  int send_request(const DoutPrefixProvider *dpp) override {
    librados::ObjectWriteOperation op;
    // 构造失败时直接返回，避免提交不完整的操作。
    int r = remove(op, key, timestamp);
    if (r < 0) {
      return r;
    }
    rgw_rados_ref ref;
    // 先取得目标池的对象引用，失败时无需等待回调。
    r = rgw_get_rados_ref(dpp, rados, raw_obj, &ref);
    if (r < 0) {
      return r;
    }

    // 为当前栈登记异步删除的完成通知。
    cn = stack->create_completion_notifier();
    // 提交成功后由简单协程等待通知再取最终返回码。
    return ref.aio_operate(cn->completion(), &op);
  }

  // 回传服务端执行结果，比较未命中也可能成功返回。
  int request_complete() override {
    return cn->completion()->get_return_value();
  }
};

// 将清理封装为可由扫描器派生或由重试路径等待的子协程。
RGWCoroutine* remove_cr(librados::Rados* rados,
                        const rgw_raw_obj& obj,
                        const std::string& key,
                        ceph::real_time timestamp)
{
  return new RGWErrorRepoRemoveCR(rados, obj, key, timestamp);
}

} // namespace rgw::error_repo
