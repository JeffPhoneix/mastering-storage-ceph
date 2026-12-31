// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 eNovance SAS <licensing@enovance.com>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "common/ceph_json.h"
#include "common/strtol.h"
#include "rgw/async_utils.h"
#include "rgw_rest.h"
#include "rgw_op.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_log.h"
#include "rgw_client_io.h"
#include "rgw_sync.h"
#include "rgw_data_sync.h"
#include "rgw_common.h"
#include "rgw_zone.h"
#include "rgw_mdlog.h"
#include "rgw_datalog_notify.h"
#include "rgw_trim_bilog.h"

#include "services/svc_zone.h"
#include "services/svc_mdlog.h"
#include "services/svc_bilog_rados.h"

#include "common/errno.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
// 元数据和数据日志每页最多一千条，桶索引列表只在解析失败时使用此默认值。
#define LOG_CLASS_LIST_MAX_ENTRIES (1000)
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 读取一个时期内一个元数据日志分片的一页记录，结果留给响应阶段。
void RGWOp_MDLog_List::execute(optional_yield y) {
  // 时期和分片共同确定日志对象，游标只在对应的日志中续读。
  string   period = s->info.args.get("period");
  string   shard = s->info.args.get("id");
  string   max_entries_str = s->info.args.get("max-entries");
  // 保留调用方传来的起点，另用成员保存本次读取返回的位置。
  string   marker = s->info.args.get("marker"),
           err;
  // 列举上下文只在本次执行期间使用，响应阶段无需持有它。
  void    *handle;
  unsigned shard_id, max_entries = LOG_CLASS_LIST_MAX_ENTRIES;

  // 只要出现旧时间参数就拒绝请求，避免把时间范围误当作整段日志。
  if (s->info.args.exists("start-time") ||
      s->info.args.exists("end-time")) {
    ldpp_dout(this, 5) << "start-time and end-time are no longer accepted" << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 先按十进制解析再转无符号数，此处没有按配置检查分片范围。
  shard_id = (unsigned)strict_strtol(shard.c_str(), 10, &err);
  // 缺失或无法解析的分片号不能用于构造日志对象名。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id " << shard << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 省略或留空沿用默认页长，显式传零则交给日志层返回空页。
  if (!max_entries_str.empty()) {
    max_entries = (unsigned)strict_strtol(max_entries_str.c_str(), 10, &err);
    // 显式给出的非数字页长按参数错误返回。
    if (!err.empty()) {
      ldpp_dout(this, 5) << "Error parsing max-entries " << max_entries_str << dendl;
      op_ret = -EINVAL;
      return;
    }
    // 上限作用于转换后的无符号条数，过大的请求只读取一页上限。
    if (max_entries > LOG_CLASS_LIST_MAX_ENTRIES) {
      max_entries = LOG_CLASS_LIST_MAX_ENTRIES;
    }
  }

  // 显式时期允许同步端继续拉取旧日志，只有空值才回退。
  if (period.empty()) {
    ldpp_dout(this, 5) << "Missing period id trying to use current" << dendl;
    // 从当前区域取得默认时期，调用方续读旧时期时需自行指定原时期。
    period = driver->get_zone()->get_current_period_id();
    // 区域也没有当前时期时无法定位日志，直接结束请求。
    if (period.empty()) {
      ldpp_dout(this, 5) << "Missing period id" << dendl;
      op_ret = -EINVAL;
      return;
    }
  }

  // 借用区域与对象类服务构造本次请求专用的时期日志视图。
  RGWMetadataLog meta_log{s->cct, static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone, static_cast<rgw::sal::RadosStore*>(driver)->svc()->cls, period};

  // 分配列举上下文并记下分片对象名与起点，两个空时间值表示不按时间筛选。
  meta_log.init_list_entries(shard_id, {}, {}, marker, &handle);

  // 等待读取结果，日志层将对象不存在视为空页，其他读取错误经返回码上报。
  op_ret = meta_log.list_entries(this, handle, max_entries, entries,
				 &last_marker, &truncated, y);

  // 即使读取失败也释放上下文，已复制出的记录和游标仍归操作对象持有。
  meta_log.complete_list_entries(handle);
}

// 将一页元数据变更连同续读信息写入同一个响应。
void RGWOp_MDLog_List::send_response() {
  // 先将读取结果映射到请求状态，再发送响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 失败时不输出列表，避免同步端把读取失败当作已经追平。
  if (op_ret < 0)
    return;

  s->formatter->open_object_section("log_entries");
  // 输出日志层返回的位置，空页不保证原样回显请求游标。
  s->formatter->dump_string("marker", last_marker);
  // 截断标志描述这次列举是否还有后续记录。
  s->formatter->dump_bool("truncated", truncated);
  {
    s->formatter->open_array_section("entries");
    // 保持分片返回顺序，克隆端会使用最后一条记录的标识续读。
    for (auto iter = entries.begin();
	 iter != entries.end(); ++iter) {
      auto& entry = *iter;
      // 管理器先输出标识、分区、名称和时间，载荷解码失败时仅省略数据字段。
      static_cast<rgw::sal::RadosStore*>(driver)->ctl()->meta.mgr->dump_log_entry(entry, s->formatter);
      // 每条编码后刷新输出，克隆端另用末条标识续读并异步写入本地日志。
      flusher.flush();
    }
    s->formatter->close_section();
  }
  s->formatter->close_section();
  // 发出数组与外层对象的结束部分，空页也能完整收尾。
  flusher.flush();
}

// 返回元数据日志的分片规模和仍可读取的最早时期。
void RGWOp_MDLog_Info::execute(optional_yield y) {
  // 配置给出逻辑分片总数，无需枚举已创建的日志对象。
  num_objects = s->cct->_conf->rgw_md_log_max_shards;
  // 日志服务读取历史记录，再按最早的域纪元查找时期游标。
  period = static_cast<rgw::sal::RadosStore*>(driver)->svc()->mdlog->read_oldest_log_period(y, s);
  // 游标同时携带查询错误，供响应阶段确定请求状态。
  op_ret = period.get_error();
}

// 将日志历史起点与分片数量一起提供给同步端。
void RGWOp_MDLog_Info::send_response() {
  // 先报告游标查询结果，下面即使出错也会继续编码分片数。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  s->formatter->open_object_section("mdlog");
  s->formatter->dump_unsigned("num_objects", num_objects);
  // 只有有效游标才能同时取出时期标识与对应的域纪元。
  if (period) {
    s->formatter->dump_string("period", period.get_period().get_id());
    s->formatter->dump_unsigned("realm_epoch", period.get_epoch());
  }
  s->formatter->close_section();
  // 提交已编码的概况，缺失时期字段时调用方还需检查响应状态。
  flusher.flush();
}

// 查询指定时期的单个分片头，供同步端确定该分片的日志位置。
void RGWOp_MDLog_ShardInfo::execute(optional_yield y) {
  // 相同分片号可在多个时期出现，需同时解析时期。
  string period = s->info.args.get("period");
  string shard = s->info.args.get("id");
  string err;

  // 这里仅校验分片号能否按十进制解析。
  unsigned shard_id = (unsigned)strict_strtol(shard.c_str(), 10, &err);
  // 解析失败时保留参数错误，不发起分片头读取。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id " << shard << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 未指定时期时使用当前区域的时期。
  if (period.empty()) {
    ldpp_dout(this, 5) << "Missing period id trying to use current" << dendl;
    period = driver->get_zone()->get_current_period_id();

    // 没有可用时期就无法构造分片对象名。
    if (period.empty()) {
      ldpp_dout(this, 5) << "Missing period id" << dendl;
      op_ret = -EINVAL;
      return;
    }
  }
  // 将分片头查询限定到选定时期的日志。
  RGWMetadataLog meta_log{s->cct, static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone, static_cast<rgw::sal::RadosStore*>(driver)->svc()->cls, period};

  // 日志层取头部最大游标和最大时间，对象不存在时仍按默认头返回成功。
  op_ret = meta_log.get_info(this, shard_id, &info, y);
}

// 输出分片头信息，调用方应先检查请求状态。
void RGWOp_MDLog_ShardInfo::send_response() {
  // 将分片定位或读头错误写入响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 此处没有按错误码跳过编码，不能仅凭存在字段判断读头成功。
  encode_json("info", info, s->formatter);
  flusher.flush();
}

// 按调用方给定的终点裁剪一个时期的元数据日志分片。
void RGWOp_MDLog_Delete::execute(optional_yield y) {
  // 主参数给出裁剪终点，时期和分片决定要修改的对象。
  string   marker = s->info.args.get("marker"),
           period = s->info.args.get("period"),
           shard = s->info.args.get("id"),
           err;
  unsigned shard_id;


  // 旧时间参数只设置错误码，此分支没有提前返回。
  if (s->info.args.exists("start-time") ||
      s->info.args.exists("end-time")) {
    ldpp_dout(this, 5) << "start-time and end-time are no longer accepted" << dendl;
    op_ret = -EINVAL;
  }

  // 起始游标同样只记错，后面的裁剪调用不会使用它。
  if (s->info.args.exists("start-marker")) {
    ldpp_dout(this, 5) << "start-marker is no longer accepted" << dendl;
    op_ret = -EINVAL;
  }

  // 兼容旧终点名称，按参数是否出现决定是否采用。
  if (s->info.args.exists("end-marker")) {
    // 仅在未提供主参数时才复制旧终点。
    if (!s->info.args.exists("marker")) {
      marker = s->info.args.get("end-marker");
    } else {
      // 两个名称同时出现时保留原有主参数值。
      ldpp_dout(this, 5) << "end-marker and marker cannot both be provided" << dendl;
      op_ret = -EINVAL;
    }
  }

  // 清零会覆盖上述参数错误，后续校验通过仍可能执行裁剪。
  op_ret = 0;

  // 将分片号转为对象定位所需的数值。
  shard_id = (unsigned)strict_strtol(shard.c_str(), 10, &err);
  // 分片号解析失败会真正终止请求。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id " << shard << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 必须给出非空终点，防止没有上界的裁剪。
  if (marker.empty()) { /* bounding end */
    op_ret = -EINVAL;
    return;
  }

  // 未提供时期时按当前区域定位待裁剪日志。
  if (period.empty()) {
    ldpp_dout(this, 5) << "Missing period id trying to use current" << dendl;
    period = driver->get_zone()->get_current_period_id();

    // 回退后仍无时期则停止，避免使用空时期构造对象名。
    if (period.empty()) {
      ldpp_dout(this, 5) << "Missing period id" << dendl;
      op_ret = -EINVAL;
      return;
    }
  }
  // 裁剪只面向该时期的日志对象。
  RGWMetadataLog meta_log{s->cct, static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone, static_cast<rgw::sal::RadosStore*>(driver)->svc()->cls, period};

  // 时间和起始游标均留空，直接采用给定终点，不在这里核对各站点进度。
  op_ret = meta_log.trim(this, shard_id, {}, {}, {}, marker, y);
}

// 为指定时期的元数据日志分片申请有期限的独占锁。
void RGWOp_MDLog_Lock::execute(optional_yield y) {
  string period, shard_id_str, duration_str, locker_id, zone_id;
  unsigned shard_id;

  op_ret = 0;

  // 时期与分片定位对象，租期、持有者标识和区域标识供锁服务使用。
  period       = s->info.args.get("period");
  shard_id_str = s->info.args.get("id");
  duration_str = s->info.args.get("length");
  locker_id    = s->info.args.get("locker-id");
  zone_id      = s->info.args.get("zone-id");

  // 省略时期时锁定当前时期中对应的分片。
  if (period.empty()) {
    ldpp_dout(this, 5) << "Missing period id trying to use current" << dendl;
    period = driver->get_zone()->get_current_period_id();
  }

  // 目标、租期或锁身份有缺失时拒绝申请。
  if (period.empty() ||
      shard_id_str.empty() ||
      (duration_str.empty()) ||
      locker_id.empty() ||
      zone_id.empty()) {
    ldpp_dout(this, 5) << "Error invalid parameter list" << dendl;
    op_ret = -EINVAL;
    return;
  }

  string err;
  // 将分片文本转成构造日志对象名所需的编号。
  shard_id = (unsigned)strict_strtol(shard_id_str.c_str(), 10, &err);
  // 分片解析失败时不会向存储层申请锁。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id param " << shard_id_str << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 在选定时期的日志池对象上操作，锁的生存期可超过本次请求。
  RGWMetadataLog meta_log{s->cct, static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone, static_cast<rgw::sal::RadosStore*>(driver)->svc()->cls, period};
  unsigned dur;
  // 请求租期以秒计，先解析为有符号整数再转为无符号数。
  dur = (unsigned)strict_strtol(duration_str.c_str(), 10, &err);
  // 此处能拒绝解析错误和零值，负数转成无符号数后可能通过。
  if (!err.empty() || dur <= 0) {
    ldpp_dout(this, 5) << "invalid length param " << duration_str << dendl;
    op_ret = -EINVAL;
    return;
  }
  // 下层以持有者标识作锁凭据、区域标识作标签，并允许续租。
  op_ret = meta_log.lock_exclusive(s, shard_id, make_timespan(dur), zone_id,
				     locker_id);
  // 将独占锁竞争映射为网关的已锁定错误，其他错误保持原值。
  if (op_ret == -EBUSY)
    op_ret = -ERR_LOCKED;
}

// 使用请求携带的锁身份释放一个元数据日志分片的独占锁。
void RGWOp_MDLog_Unlock::execute(optional_yield y) {
  string period, shard_id_str, locker_id, zone_id;
  unsigned shard_id;

  op_ret = 0;

  // 解锁要重新定位原对象并传回持有者和区域标识，无需提供租期。
  period       = s->info.args.get("period");
  shard_id_str = s->info.args.get("id");
  locker_id    = s->info.args.get("locker-id");
  zone_id      = s->info.args.get("zone-id");

  // 省略时期会重新取当前值，跨时期解锁应显式指明原时期。
  if (period.empty()) {
    ldpp_dout(this, 5) << "Missing period id trying to use current" << dendl;
    period = driver->get_zone()->get_current_period_id();
  }

  // 缺少对象定位信息或锁身份时不尝试解锁。
  if (period.empty() ||
      shard_id_str.empty() ||
      locker_id.empty() ||
      zone_id.empty()) {
    ldpp_dout(this, 5) << "Error invalid parameter list" << dendl;
    op_ret = -EINVAL;
    return;
  }

  string err;
  // 分片编号参与生成锁所在的对象名。
  shard_id = (unsigned)strict_strtol(shard_id_str.c_str(), 10, &err);
  // 编号无法解析时直接返回参数错误。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id param " << shard_id_str << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 按解锁请求选定的时期创建日志视图。
  RGWMetadataLog meta_log{s->cct, static_cast<rgw::sal::RadosStore*>(driver)->svc()->zone, static_cast<rgw::sal::RadosStore*>(driver)->svc()->cls, period};
  // 下层设置同名锁的标签与凭据后请求解锁，结果直接交给响应阶段。
  op_ret = meta_log.unlock(s, shard_id, zone_id, locker_id);
}

// 从通知体提取有更新的元数据分片，提示本地同步线程检查日志。
void RGWOp_MDLog_Notify::execute(optional_yield y) {
#define LARGE_ENOUGH_BUF (128 * 1024)

  int r = 0;
  bufferlist data;
  // 将本次通知体的读取上限设为 128 KiB。
  std::tie(r, data) = read_all_input(s, LARGE_ENOUGH_BUF);
  // 读取失败时沿用输入层错误，不再尝试解码。
  if (r < 0) {
    op_ret = r;
    return;
  }

  char* buf = data.c_str();
  ldpp_dout(this, 20) << __func__ << "(): read data: " << buf << dendl;

  JSONParser p;
  // 按实际字节长度解析请求体，避免依赖字符串结束符。
  r = p.parse(buf, data.length());
  // 解析接口返回布尔值，转成整数后失败为零，负值判断捕获不到它。
  if (r < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to parse JSON" << dendl;
    op_ret = r;
    return;
  }

  // 用集合归并同一通知内反复出现的分片编号。
  set<int> updated_shards;
  try {
    // 将通知根节点解为分片集合，无需携带实际元数据。
    decode_json_obj(updated_shards, &p);
  // 解码抛错时按无效输入返回，不传递部分结果。
  } catch (JSONDecoder::err& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode JSON" << dendl;
    op_ret = -EINVAL;
    return;
  }

  if (driver->ctx()->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    for (set<int>::iterator iter = updated_shards.begin(); iter != updated_shards.end(); ++iter) {
      ldpp_dout(this, 20) << __func__ << "(): updated shard=" << *iter << dendl;
    }
  }

  // 驱动在锁内检查元数据同步线程是否存在，存在时才转发唤醒。
  driver->wakeup_meta_sync_shards(updated_shards);

  // 成功只表示通知分支执行完毕，未等待分片重放。
  op_ret = 0;
}

// 在一个选定的桶日志代内分批读取并流式返回索引变更。
void RGWOp_BILog_List::execute(optional_yield y) {
  // 区分未指定代号和显式请求第零代，两者选择的布局可能不同。
  bool gen_specified = false;
  // 租户和桶名构成初始桶键，实例参数还可附带分片编号。
  string tenant_name = s->info.args.get("tenant"),
         bucket_name = s->info.args.get("bucket"),
         marker = s->info.args.get("marker"),
         max_entries_str = s->info.args.get("max-entries"),
         bucket_instance = s->info.args.get("bucket-instance"),
         gen_str = s->info.args.get("generation", &gen_specified),
         format_version_str = s->info.args.get("format-ver");
  // 请求独占加载出的桶对象，后面引用的布局由它持有。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  rgw_bucket b(rgw_bucket_key(tenant_name, bucket_name));

  unsigned max_entries;

  // 两种桶标识都为空时立即失败，单独给桶名仍须经过实例解析。
  if (bucket_name.empty() && bucket_instance.empty()) {
    ldpp_dout(this, 5) << "ERROR: neither bucket nor bucket instance specified" << dendl;
    op_ret = -EINVAL;
    return;
  }

  string err;
  // 可选值为空时稍后选最新布局。
  std::optional<uint64_t> gen;
  // 只要参数出现就解析，包括显式传入的空串。
  if (gen_specified) {
    gen = strict_strtoll(gen_str.c_str(), 10, &err);
    // 代号无法解析时不回退到最新代。
    if (!err.empty()) {
      ldpp_dout(s, 5) << "Error parsing generation param " << gen_str << dendl;
      op_ret = -EINVAL;
      return;
    }
  }

  // 版本只决定响应结构，不参与日志代的选择。
  if (!format_version_str.empty()) {
    format_ver = strict_strtoll(format_version_str.c_str(), 10, &err);
    // 非空版本无法解析时在发头前报错。
    if (!err.empty()) {
      ldpp_dout(s, 5) << "Failed to parse format-ver param: " << format_ver << dendl;
      op_ret = -EINVAL;
      return;
    }
  }

  int shard_id;
  string bn;
  // 实例解析要求冒号分隔桶名和实例标识，省略末尾分片时得到负一。
  op_ret = rgw_bucket_parse_bucket_instance(bucket_instance, &bn, &bucket_instance, &shard_id);
  // 空实例串也会在此失败，即使前面已经提供桶名。
  if (op_ret < 0) {
    return;
  }

  // 解析出非空实例标识时用实例中的桶名覆盖初始桶名。
  if (!bucket_instance.empty()) {
    b.name = bn;
    b.bucket_id = bucket_instance;
  }
  // 加载对应实例的元数据，取得可供同步读取的日志布局序列。
  op_ret = driver->load_bucket(s, b, &bucket, y);
  // 加载失败时保留驱动错误，由通用完成路径发送响应。
  if (op_ret < 0) {
    ldpp_dout(this, 5) << "could not get bucket info for bucket=" << bucket_name << dendl;
    return;
  }

  // 按桶元数据中保留的顺序定位日志代。
  const auto& logs = bucket->get_info().layout.logs;
  // 没有布局就没有可列举的日志，不能取序列尾部。
  if (logs.empty()) {
    ldpp_dout(s, 5) << "ERROR: bucket=" << bucket_name << " has no log layouts" << dendl;
    op_ret = -ENOENT;
    return;
  }

  // 未指定代号时从最新一代读取。
  auto log = std::prev(logs.end());
  // 指定代号后必须精确匹配，避免在另一代复用旧游标。
  if (gen) {
    log = std::find_if(logs.begin(), logs.end(), rgw::matches_gen(*gen));
    // 所请求的代已不存在时返回找不到日志。
    if (log == logs.end()) {
      ldpp_dout(s, 5) << "ERROR: no log layout with gen=" << *gen << dendl;
      op_ret = -ENOENT;
      return;
    }
  }
  // 若还有后一代就复制其布局，响应尾部可提示调用方切换分片集合。
  if (auto next = std::next(log); next != logs.end()) {
    next_log_layout = *next;   // get the next log after the current latest
  }
  // 本次所有批次固定使用同一代，即使还有后继布局。
  auto& log_layout = *log; // current log layout for log listing

  // 累计本次响应已经包含的记录数，限制跨批次读取总量。
  unsigned count = 0;


  // 页长转成无符号数后使用，解析成功时这里没有再限制为一千条。
  max_entries = (unsigned)strict_strtol(max_entries_str.c_str(), 10, &err);
  // 未提供或无法解析时均使用默认条数。
  if (!err.empty())
    max_entries = LOG_CLASS_LIST_MAX_ENTRIES;

  // 首次读取前就发出响应头并打开数组，后续无法更改已发状态。
  send_response();
  // 每轮创建独立的记录列表，跨轮保留游标、累计条数和截断标志。
  do {
    list<rgw_bi_log_entry> entries;
    // 按布局选择日志后端，只请求本次响应剩余的条数。
    int ret = static_cast<rgw::sal::RadosStore*>(driver)->svc()->bilog_rados->log_list(s, y, bucket->get_info(), log_layout, shard_id,
                                               marker, max_entries - count,
                                               entries, &truncated);
    // 此处直接退出，局部错误未写回操作结果，也会跳过响应尾部。
    if (ret < 0) {
      ldpp_dout(this, 5) << "ERROR: list_bi_log_entries()" << dendl;
      return;
    }

    // 以实际返回条数扣减后续批次的额度。
    count += entries.size();

    // 逐条发送并用最后一条的标识更新下轮起点。
    send_response(entries, marker);
  // 只有后端还有记录且总额度未耗尽时才继续读本代日志。
  } while (truncated && count < max_entries);

  // 正常退出循环后补齐数组结尾和新版协议的附加字段。
  send_response_end();
}

// 初始化流式响应，兼顾执行前失败和框架重复调用的情况。
void RGWOp_BILog_List::send_response() {
  // 执行阶段已发过头时直接返回，避免重复打开数组。
  if (sent_header)
    return;

  // 发头时只能反映当前已经发生的错误。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 即使发送错误响应也记下已发头状态。
  sent_header = true;

  // 前置校验失败时无需建立记录数组。
  if (op_ret < 0)
    return;

  // 第二版起用外层对象容纳分页标志和下一代布局。
  if (format_ver >= 2) {
    s->formatter->open_object_section("result");
  }

  // 旧版直接以该数组作为整个响应。
  s->formatter->open_array_section("entries");
}

// 将当前批次写入已打开的数组，同时回填后续读取位置。
void RGWOp_BILog_List::send_response(list<rgw_bi_log_entry>& entries, string& marker)
{
  // 按后端给出的顺序输出，空批次不会在此改写游标。
  for (list<rgw_bi_log_entry>::iterator iter = entries.begin(); iter != entries.end(); ++iter) {
    rgw_bi_log_entry& entry = *iter;
    encode_json("entry", entry, s->formatter);

    // 每次以当前条目标识覆盖传入游标，离开循环时保留末条位置。
    marker = entry.id;
    // 推送已编码的记录，此时尚未关闭整个响应。
    flusher.flush();
  }
}

// 结束本次列表并按协议版本提供跨代续读信息。
void RGWOp_BILog_List::send_response_end() {
  // 先关闭各批次共用的条目数组。
  s->formatter->close_section();

  // 新版将本代是否截断和是否存在下一代分别表示。
  if (format_ver >= 2) {
    encode_json("truncated", truncated, s->formatter);

    // 存在后继即可输出其信息，无需等当前页读到本代末尾。
    if (next_log_layout) {
      s->formatter->open_object_section("next_log");
      // 返回实际后继代号，调用方无需自行递增。
      encode_json("generation", next_log_layout->gen, s->formatter);
      // 队列日志按自身布局取分片数，索引内日志按关联索引取值。
      uint32_t next_num = (next_log_layout->layout.type == rgw::BucketLogType::FIFO)
          ? rgw::num_shards(next_log_layout->layout.fifo)
          : rgw::num_shards(next_log_layout->layout.in_index.layout);
      encode_json("num_shards", next_num, s->formatter);
      s->formatter->close_section(); // next_log
    }

    s->formatter->close_section(); // result
  }

  // 最后刷新附加字段和已关闭的外层结构。
  flusher.flush();
}

// 汇总桶日志保留的各代布局，并读取最新一代的版本和末端位置。
void RGWOp_BILog_Info::execute(optional_yield y) {
  // 初始桶键保留租户信息，实例参数另外提供桶标识和可选分片。
  string tenant_name = s->info.args.get("tenant"),
         bucket_name = s->info.args.get("bucket"),
         bucket_instance = s->info.args.get("bucket-instance");
  std::unique_ptr<rgw::sal::Bucket> bucket;
  rgw_bucket b(rgw_bucket_key(tenant_name, bucket_name));

  // 两种标识都缺失时没有可查询的桶。
  if (bucket_name.empty() && bucket_instance.empty()) {
    ldpp_dout(this, 5) << "ERROR: neither bucket nor bucket instance specified" << dendl;
    op_ret = -EINVAL;
    return;
  }

  int shard_id;
  string bn;
  // 拆分实例名、实例标识与分片号，负一表示未指定单个分片。
  op_ret = rgw_bucket_parse_bucket_instance(bucket_instance, &bn, &bucket_instance, &shard_id);
  // 缺少实例分隔符或分片无法解析时停止查询。
  if (op_ret < 0) {
    return;
  }

  // 用解析出的实例限定查询，避免仅按桶名选择实例。
  if (!bucket_instance.empty()) {
    b.name = bn;
    b.bucket_id = bucket_instance;
  }
  // 桶对象持有后续读取状态所依赖的布局和同步标志。
  op_ret = driver->load_bucket(s, b, &bucket, y);
  // 找不到桶或读取失败时不再请求日志状态。
  if (op_ret < 0) {
    ldpp_dout(this, 5) << "could not get bucket info for bucket=" << bucket_name << dendl;
    return;
  }

  // 版本和末端游标以最后一个日志布局为准。
  const auto& logs = bucket->get_info().layout.logs;
  // 空布局无法提供最新代，按日志不存在返回。
  if (logs.empty()) {
    ldpp_dout(s, 5) << "ERROR: bucket=" << bucket_name << " has no log layouts" << dendl;
    op_ret = -ENOENT;
    return;
  }

  // 统计接口还会填充分类统计，本响应只使用版本、游标和同步状态。
  map<RGWObjCategory, RGWStorageStats> stats;
  const auto& last_log = logs.back();

  // 队列日志与桶索引分开存放，需要分别读取版本和日志尾部。
  if (last_log.layout.type == rgw::BucketLogType::FIFO) {
    // 桶版本从当前索引读取，即使日志分片布局与索引不同。
    const auto& current_index = bucket->get_info().layout.current_index;
    ldpp_dout(s, 20) << __func__ << ": FIFO bucket, reading stats from"
                     << " current_index gen=" << current_index.gen
                     << " num_shards=" << current_index.layout.normal.num_shards
                     << dendl;
    // 先读取索引统计，后面会用队列自己的游标和桶同步标志覆盖相应输出。
    int ret = bucket->read_stats(s, y, current_index, shard_id,
                                 &bucket_ver, &master_ver, stats,
                                 &max_marker, &syncstopped);
    // 容忍索引对象不存在，其他错误阻止后续队列查询。
    if (ret < 0 && ret != -ENOENT) {
      op_ret = ret;
      return;
    }

    auto rados_store = static_cast<rgw::sal::RadosStore*>(driver);
    // 按分片号接收队列末端位置，缺少记录的分片稍后补空串。
    std::map<int, std::string> fifo_markers;
    // 查询最新日志代的队列状态，避免把索引位置当作队列游标。
    ret = rados_store->svc()->bilog_rados->get_log_status(
        s, bucket->get_info(), last_log, shard_id, &fifo_markers, y);
    // 队列不存在时仍可构造空位置，其他失败直接上报。
    if (ret < 0 && ret != -ENOENT) {
      op_ret = ret;
      return;
    }
    // 单分片查询只需返回该分片的原始位置。
    if (shard_id >= 0) {
      auto it = fifo_markers.find(shard_id);
      // 未找到该编号时清空之前统计接口留下的位置。
      max_marker = (it != fifo_markers.end()) ? it->second : "";
    } else {
      // 查询全桶时把各分片位置组合为一个带编号的游标。
      BucketIndexShardsManager mgr;
      // 使用队列的分片总数，不能从非空游标的数量推断。
      const int n = rgw::num_shards(last_log.layout.fifo);
      // 按编号遍历全部分片，空分片也要保留对应位置。
      for (int sid = 0; sid < n; ++sid) {
        auto it = fifo_markers.find(sid);
        mgr.add(sid, it != fifo_markers.end() ? it->second : "");
      }
      // 将完整分片集合序列化到响应共用的游标字段。
      mgr.to_string(&max_marker);
    }
    // syncstopped reflects whether bucket sync disable is active.
    // 桶元数据关闭数据同步时向对端报告已停止。
    syncstopped = !bucket->get_info().datasync_flag_enabled();
  } else {
    // 索引内日志直接使用日志代所关联的索引布局。
    const auto& index = log_to_index_layout(last_log);
    ldpp_dout(s, 20) << __func__ << ": InIndex bucket, reading stats from"
                     << " index gen=" << index.gen
                     << " num_shards=" << index.layout.normal.num_shards
                     << dendl;
    // 同一次索引统计即可取得版本、日志末端和停止标志。
    int ret = bucket->read_stats(s, y, index, shard_id,
                                 &bucket_ver, &master_ver, stats,
                                 &max_marker, &syncstopped);
    // 允许索引对象尚不存在，其他错误不能作为有效状态输出。
    if (ret < 0 && ret != -ENOENT) {
      op_ret = ret;
      return;
    }
  }

  // 首尾代号界定当前保留范围，具体有哪些代仍由列表给出。
  oldest_gen = logs.front().gen;
  latest_gen = logs.back().gen;

  // 按保留顺序逐代计算分片数，重分片后各代可能不同。
  for (auto& log : logs) {
    // 根据日志存储类型选择对应的分片布局。
    uint32_t num_shards = (log.layout.type == rgw::BucketLogType::FIFO)
        ? rgw::num_shards(log.layout.fifo)
        : rgw::num_shards(log.layout.in_index.layout);
    // 将代号与该代的分片数配对，供对端按代安排读取。
    generations.push_back({log.gen, num_shards});
  }
}

// 发送桶索引版本、最新日志位置和完整的代布局摘要。
void RGWOp_BILog_Info::send_response() {
  // 将加载桶或读取后端状态的结果写入响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 失败时不暴露只填了一部分的状态。
  if (op_ret < 0)
    return;

  s->formatter->open_object_section("info");
  // 桶版本和主版本来自索引统计，与日志代号分别编码。
  encode_json("bucket_ver", bucket_ver, s->formatter);
  encode_json("master_ver", master_ver, s->formatter);
  // 日志末端和同步开关共同描述当前可读取状态。
  encode_json("max_marker", max_marker, s->formatter);
  encode_json("syncstopped", syncstopped, s->formatter);
  // 同时提供代号边界及各代分片数。
  encode_json("oldest_gen", oldest_gen, s->formatter);
  encode_json("latest_gen", latest_gen, s->formatter);
  encode_json("generations", generations, s->formatter);
  s->formatter->close_section();

  // 完成整份状态对象后刷新输出。
  flusher.flush();
}

// 将指定桶日志代的游标范围交给裁剪服务。
void RGWOp_BILog_Delete::execute(optional_yield y) {
  // 记录代号参数是否出现，以区分缺省和解析失败。
  bool gen_specified = false;
  string tenant_name = s->info.args.get("tenant"),
         bucket_name = s->info.args.get("bucket"),
         // 起点可以留空，终点必须由调用方指定。
         start_marker = s->info.args.get("start-marker"),
         end_marker = s->info.args.get("end-marker"),
         bucket_instance = s->info.args.get("bucket-instance"),
	 gen_str = s->info.args.get("generation", &gen_specified);

  std::unique_ptr<rgw::sal::Bucket> bucket;
  rgw_bucket b(rgw_bucket_key(tenant_name, bucket_name));

  op_ret = 0;
  // 缺少桶定位信息或非空上界时禁止裁剪。
  if ((bucket_name.empty() && bucket_instance.empty()) ||
      end_marker.empty()) {
    ldpp_dout(this, 5) << "ERROR: one of bucket or bucket instance, and also end-marker is mandatory" << dendl;
    op_ret = -EINVAL;
    return;
  }

  string err;
  // 裁剪省略代号时使用第零代，与列举默认选最新代不同。
  uint64_t gen = 0;
  // 显式代号按十进制解析。
  if (gen_specified) {
    gen = strict_strtoll(gen_str.c_str(), 10, &err);
    // 无法解析时不允许误用默认的第零代。
    if (!err.empty()) {
      ldpp_dout(s, 5) << "Error parsing generation param " << gen_str << dendl;
      op_ret = -EINVAL;
      return;
    }
  }

  int shard_id;
  string bn;
  // 从实例参数取得实际要裁剪的桶和可选分片号。
  op_ret = rgw_bucket_parse_bucket_instance(bucket_instance, &bn, &bucket_instance, &shard_id);
  // 实例格式不合法时保留解析错误并停止。
  if (op_ret < 0) {
    return;
  }

  // 有实例标识时以实例内的桶名和标识更新目标键。
  if (!bucket_instance.empty()) {
    b.name = bn;
    b.bucket_id = bucket_instance;
  }
  // 加载桶以便裁剪服务在已保留的日志布局中查找目标代。
  op_ret = driver->load_bucket(s, b, &bucket, y);
  // 读取桶失败时尚未发起任何裁剪。
  if (op_ret < 0) {
    ldpp_dout(this, 5) << "could not get bucket info for bucket=" << bucket_name << dendl;
    return;
  }

  // 下层精确匹配代号后按布局调用日志后端，找不到该代返回不存在。
  op_ret = bilog_trim(this, y, static_cast<rgw::sal::RadosStore*>(driver),
		      bucket->get_info(), gen, shard_id,
		      start_marker, end_marker);
  // 裁剪失败只记录错误，原返回码留给通用响应路径。
  if (op_ret < 0) {
    ldpp_dout(s, 5) << "bilog_trim failed with op_ret=" << op_ret << dendl;
  }

  return;
}

// 先读取数据变更日志的一页，再单独查询分片最近更新时间。
void RGWOp_DATALog_List::execute(optional_yield y) {
  // 请求中的编号选择数据日志分片，游标在该分片内使用。
  string   shard = s->info.args.get("id");

  string   max_entries_str = s->info.args.get("max-entries"),
           marker = s->info.args.get("marker"),
           err;
  // 省略页长时按一千条分配本次读取额度。
  unsigned shard_id, max_entries = LOG_CLASS_LIST_MAX_ENTRIES;

  // 旧时间参数只设置错误而未返回，后续协程结果会覆盖它。
  if (s->info.args.exists("start-time") ||
      s->info.args.exists("end-time")) {
    ldpp_dout(this, 5) << "start-time and end-time are no longer accepted" << dendl;
    op_ret = -EINVAL;
  }

  // 默认只输出变更内容，要求附加信息时才保留日志外层字段。
  s->info.args.get_bool("extra-info", &extra_info, false);

  // 将分片号解析为十进制整数，范围检查另由后端执行。
  shard_id = (unsigned)strict_strtol(shard.c_str(), 10, &err);
  // 解析错误直接结束，不启动列举协程。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id " << shard << dendl;
    op_ret = -EINVAL;
    return;
  }

  // 非空页长才覆盖默认值，零条请求在后端返回空页。
  if (!max_entries_str.empty()) {
    max_entries = (unsigned)strict_strtol(max_entries_str.c_str(), 10, &err);
    // 页长解析失败会终止请求。
    if (!err.empty()) {
      ldpp_dout(this, 5) << "Error parsing max-entries " << max_entries_str << dendl;
      op_ret = -EINVAL;
      return;
    }
    // 按无符号转换后的结果限制单页条数。
    if (max_entries > LOG_CLASS_LIST_MAX_ENTRIES) {
      max_entries = LOG_CLASS_LIST_MAX_ENTRIES;
    }
  }

  // Note that last_marker is updated to be the marker of the last
  // entry listed
  // 使用存储驱动提供的执行环境访问数据日志服务。
  auto store = static_cast<rgw::sal::RadosStore*>(driver);
  // 有让出上下文时挂起等待，否则阻塞到协程完成，异常转换成返回码。
  op_ret = rgw::run_coro(
    this,
    store->get_io_context(),
    // 后端从给定位置取一页，以返回游标是否非空判定截断。
    store->svc()->datalog_rados->list_entries(this, shard_id,
					      max_entries, marker),
    // 以引用接收条目、续读游标和截断标志，供响应阶段一起使用。
    std::tie(entries, last_marker, truncated),
    "RGWDataChangesLog::list_entries", y);


  RGWDataChangesLogInfo info;
  // 即使列举失败仍会查分片头，第二次赋值会覆盖第一次的错误码。
  op_ret = rgw::run_coro(
    this,
    store->get_io_context(),
    // 当前后端的分片头与先前读到的页面并非同一快照。
    store->svc()->datalog_rados->get_info(this, shard_id),
    info, "RGWDataChangesLog::get_info", y);

  // 只取分片更新时间，保留列举返回的续读位置。
  last_update = info.last_update;
}

// 按请求选择数据变更的简略格式或带日志标识的完整格式。
void RGWOp_DATALog_List::send_response() {
  // 响应头使用执行阶段最后一次写入的结果。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 最终状态为失败时不发送分页内容。
  if (op_ret < 0)
    return;

  s->formatter->open_object_section("log_entries");
  // 此处输出后端续读游标，不能假定它总是末条记录的编号。
  s->formatter->dump_string("marker", last_marker);
  // 将分片头的实时时间转换为协议使用的时间类型。
  utime_t lu(last_update);
  encode_json("last_update", lu, s->formatter);
  // 告知调用方是否还应使用返回游标继续列举。
  s->formatter->dump_bool("truncated", truncated);
  {
    s->formatter->open_array_section("entries");
    // 保持条目顺序，每次只刷新一条编码结果。
    for (const auto& entry : entries) {
      // 默认只编码内层变更，省略日志编号和日志时间。
      if (!extra_info) {
        encode_json("entry", entry.entry, s->formatter);
      } else {
        // 完整格式同时保留日志记录自身的编号和时间。
        encode_json("entry", entry, s->formatter);
      }
      flusher.flush();
    }
    s->formatter->close_section();
  }
  s->formatter->close_section();
  // 刷新外层对象的结尾，空列表也有完整的分页信息。
  flusher.flush();
}


// 从当前网关配置获取数据变更日志的逻辑分片总数。
void RGWOp_DATALog_Info::execute(optional_yield y) {
  // 这里不扫描实际存在的分片对象。
  num_objects = s->cct->_conf->rgw_data_log_num_shards;
  // 读取配置即可完成，无需等待存储请求。
  op_ret = 0;
}

// 将数据日志分片规模提供给远端同步管理器。
void RGWOp_DATALog_Info::send_response() {
  // 先发送操作状态，再写入分片数。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  s->formatter->open_object_section("num_objects");
  // 协议中的对象数表示分片数量，与变更记录条数无关。
  s->formatter->dump_unsigned("num_objects", num_objects);
  s->formatter->close_section();
  flusher.flush();
}

// 查询一个数据变更日志分片当前的末端位置与更新时间。
void RGWOp_DATALog_ShardInfo::execute(optional_yield y) {
  string shard = s->info.args.get("id");
  string err;

  // 将请求中的分片标识转为数值。
  unsigned shard_id = (unsigned)strict_strtol(shard.c_str(), 10, &err);
  // 分片文本无法解析时不访问后端。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id " << shard << dendl;
    op_ret = -EINVAL;
    return;
  }

  auto store = static_cast<rgw::sal::RadosStore*>(driver);
  // 等待查询协程填充成员，异常经返回码交给响应阶段。
  op_ret = rgw::run_coro(this, store->get_io_context(),
			 // 后端读取当前代分片头，并为非空位置补上代号。
			 store->svc()->datalog_rados->get_info(this, shard_id),
			 info, "RGWDataChangesLog::get_info", y);
}

// 将数据日志分片头编码为同步端可读取的状态对象。
void RGWOp_DATALog_ShardInfo::send_response() {
  // 解析和查询结果由响应头表示。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 不论返回码如何都会执行编码，调用方需以响应状态判断有效性。
  encode_json("info", info, s->formatter);
  flusher.flush();
}

// 接收旧版数据通知，将字符串键集合转换成统一的分片变更集合。
void RGWOp_DATALog_Notify::execute(optional_yield y) {
  // 来源区域决定由哪条本地数据同步线程接收通知。
  string  source_zone = s->info.args.get("source-zone");
#define LARGE_ENOUGH_BUF (128 * 1024)

  int r = 0;
  bufferlist data;
  // 将请求体读取上限设为 128 KiB，避免无限制缓存通知。
  std::tie(r, data) = read_all_input(s, LARGE_ENOUGH_BUF);
  // 输入层报错时直接传播，不再解析请求体。
  if (r < 0) {
    op_ret = r;
    return;
  }

  char* buf = data.c_str();
  ldpp_dout(this, 20) << __func__ << "(): read data: " << buf << dendl;

  JSONParser p;
  // 按缓冲区实际长度解析通知内容。
  r = p.parse(buf, data.length());
  // 布尔解析结果转换为零或一，负值分支无法识别解析失败。
  if (r < 0) {
    ldpp_dout(this, 0) << "ERROR: failed to parse JSON" << dendl;
    op_ret = r;
    return;
  }

  // 每个分片维护一组去重后的变更项。
  bc::flat_map<int, bc::flat_set<rgw_data_notify_entry>> updated_shards;
  try {
    // 旧版只传字符串键，适配器为每个键补上第零代。
    auto decoder = rgw_data_notify_v1_decoder{updated_shards};
    // 解码器直接填充上面的分片映射，供驱动统一消费。
    decode_json_obj(decoder, &p);
  // 字段解码异常按参数错误返回，不发送部分通知。
  } catch (JSONDecoder::err& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode JSON" << dendl;
    op_ret = -EINVAL;
    return;
  }

  if (driver->ctx()->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    for (bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >::iterator iter = updated_shards.begin(); iter != updated_shards.end(); ++iter) {
      ldpp_dout(this, 20) << __func__ << "(): updated shard=" << iter->first << dendl;
      bc::flat_set<rgw_data_notify_entry>& entries = iter->second;
      for (const auto& [key, gen] : entries) {
        ldpp_dout(this, 20) << __func__ << "(): modified key=" << key
        << " of gen=" << gen << dendl;
      }
    }
  }

  // 驱动在锁内按来源查找线程，找不到时跳过本次唤醒。
  driver->wakeup_data_sync_shards(this, source_zone, updated_shards);

  // 返回成功不保证存在接收线程，也不确认变更已经同步。
  op_ret = 0;
}

// 接收带日志代号的数据通知，按来源区域转交分片更新。
void RGWOp_DATALog_Notify2::execute(optional_yield y) {
  // 来源区域取自请求参数，通知体只提供分片和变更项。
  string  source_zone = s->info.args.get("source-zone");
#define LARGE_ENOUGH_BUF (128 * 1024)

  int r = 0;
  bufferlist data;
  // 通过 REST 输入接口读取最多 128 KiB 的通知体。
  std::tie(r, data) = rgw_rest_read_all_input(s, LARGE_ENOUGH_BUF);
  // 读取失败沿用输入错误，尚未触发线程唤醒。
  if (r < 0) {
    op_ret = r;
    return;
  }

  char* buf = data.c_str();
  ldout(s->cct, 20) << __func__ << "(): read data: " << buf << dendl;

  JSONParser p;
  // 用实际字节数限定解析范围。
  r = p.parse(buf, data.length());
  // 解析失败返回布尔假，赋给整数后不会命中负值判断。
  if (r < 0) {
    ldout(s->cct, 0) << "ERROR: failed to parse JSON" << dendl;
    op_ret = r;
    return;
  }

  // 每个分片按完整变更项去重，保留键所对应的代号。
  bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> > updated_shards;
  try {
    // 新版直接解码键和代号，无需旧版的补零适配。
    decode_json_obj(updated_shards, &p);
  // 若字段解码抛错则丢弃本次集合并返回参数错误。
  } catch (JSONDecoder::err& err) {
    ldpp_dout(this, 0) << "ERROR: failed to decode JSON" << dendl;
    op_ret = -EINVAL;
    return;
  }

  if (driver->ctx()->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
    for (bc::flat_map<int, bc::flat_set<rgw_data_notify_entry> >::iterator iter =
        updated_shards.begin(); iter != updated_shards.end(); ++iter) {
      ldpp_dout(this, 20) << __func__ << "(): updated shard=" << iter->first << dendl;
      bc::flat_set<rgw_data_notify_entry>& entries = iter->second;
      for (const auto& [key, gen] : entries) {
        ldpp_dout(this, 20) << __func__ << "(): modified key=" << key <<
        " of generation=" << gen << dendl;
      }
    }
  }

  // 驱动按来源选择同步线程，交付分片提示后无需等待重放结束。
  driver->wakeup_data_sync_shards(this, source_zone, updated_shards);

  // 此处没有接收线程的处理结果，成功仅对应通知请求。
  op_ret = 0;
}

// 按分片和带代号的终点裁剪数据变更日志。
void RGWOp_DATALog_Delete::execute(optional_yield y) {
  // 调用方提供裁剪位置，本操作不计算其他站点的同步进度。
  string   marker = s->info.args.get("marker"),
           shard = s->info.args.get("id"),
           err;
  unsigned shard_id;

  op_ret = 0;

  // 时间参数只记错，后面仍会继续检查游标。
  if (s->info.args.exists("start-time") ||
      s->info.args.exists("end-time")) {
    ldpp_dout(this, 5) << "start-time and end-time are no longer accepted" << dendl;
    op_ret = -EINVAL;
  }

  // 起点参数不会传给后端，此分支也没有提前退出。
  if (s->info.args.exists("start-marker")) {
    ldpp_dout(this, 5) << "start-marker is no longer accepted" << dendl;
    op_ret = -EINVAL;
  }

  // 兼容使用旧名称指定终点的请求。
  if (s->info.args.exists("end-marker")) {
    // 主参数完全缺失时才采用旧参数，空字符串也算已提供。
    if (!s->info.args.exists("marker")) {
      marker = s->info.args.get("end-marker");
    } else {
      // 两种终点同时提供时记错，但主参数的值仍被保留。
      ldpp_dout(this, 5) << "end-marker and marker cannot both be provided" << dendl;
      op_ret = -EINVAL;
    }
  }

  // 将分片号转换为后端调用所需的数值。
  shard_id = (unsigned)strict_strtol(shard.c_str(), 10, &err);
  // 分片号解析失败时不会进入裁剪协程。
  if (!err.empty()) {
    ldpp_dout(this, 5) << "Error parsing shard_id " << shard << dendl;
    op_ret = -EINVAL;
    return;
  }
  // 空终点无法限定裁剪范围，直接返回参数错误。
  if (marker.empty()) { /* bounding end */
    op_ret = -EINVAL;
    return;
  }

  auto store = static_cast<rgw::sal::RadosStore*>(driver);
  // 等待裁剪协程结束，结果会覆盖此前未提前返回的参数错误。
  op_ret = rgw::run_coro(
    this, store->get_io_context(),
    // 后端逐代裁剪，早于目标的代取各自末端，目标代使用游标内的位置。
    store->svc()->datalog_rados->trim_entries(this, shard_id, marker),
    "RGWDataChangesLog::trim_entries", y);
}

// not in header to avoid pulling in rgw_sync.h
// 提供本区域的元数据同步进度，供对端查询已消费位置。
class RGWOp_MDLog_Status : public RGWRESTOp {
  // 请求持有同步管理器读出的整体状态及分片进度。
  rgw_meta_sync_status status;
public:
  // 读取同步进度要求元数据日志读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_READ);
  }
  // 使用本次请求已认证用户的能力集合。
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_caps());
  }
  // 通过本地同步管理器读取状态。
  void execute(optional_yield y) override;
  // 只在读取成功时返回状态对象。
  void send_response() override;
  // 为操作记录标识元数据同步状态查询。
  const char* name() const override { return "get_metadata_log_status"; }
};

// 从存储驱动取得元数据同步管理器并读取其进度。
void RGWOp_MDLog_Status::execute(optional_yield y)
{
  // 管理器由存储层提供，本操作只在查询期间使用。
  auto sync = static_cast<rgw::sal::RadosStore*>(driver)->getRados()->get_meta_sync_manager();
  // 没有管理器时返回不存在，不能把它解释为同步进度为零。
  if (sync == nullptr) {
    ldpp_dout(this, 1) << "no sync manager" << dendl;
    op_ret = -ENOENT;
    return;
  }
  // 读取结果和返回码分别留给正文与响应头。
  op_ret = sync->read_sync_status(this, &status);
}

// 将本地元数据同步进度返回给请求方。
void RGWOp_MDLog_Status::send_response()
{
  // 先将管理器查找或状态读取的结果映射为响应状态。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 只有成功时才编码进度，防止默认值被用于判断裁剪位置。
  if (op_ret >= 0) {
    encode_json("status", status, s->formatter);
  }
  // 错误路径也会完成本次输出刷新。
  flusher.flush();
}

// not in header to avoid pulling in rgw_data_sync.h
// 查询桶同步路径的进度，可按本区域的多个目标桶合并增量位置。
class RGWOp_BILog_Status : public RGWRESTOp {
  // 桶级同步状态与逐分片增量状态分别保存。
  bilog_status_v2 status;
  // 默认按第一版协议只返回分片数组。
  int version = 1;
public:
  // 查询桶同步进度要求桶索引日志读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("bilog", RGW_CAP_READ);
  }
  // 直接核对当前用户具备的日志能力。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 依据来源和策略读取单条或多条同步路径。
  void execute(optional_yield y) override;
  // 按请求版本选择返回分片数组或完整对象。
  void send_response() override;
  // 为操作记录区分桶同步进度查询与桶日志概况。
  const char* name() const override { return "get_bucket_index_log_status"; }
};

// 读取源桶到本区域的同步进度，合并模式逐分片保留最靠前的位置。
void RGWOp_BILog_Status::execute(optional_yield y)
{
  // 只有明确要求合并时才遍历本区域所有策略目标。
  const auto options = s->info.args.get("options");
  bool merge = (options == "merge");
  // 来源区域和源桶共同标识同步数据从何处进入。
  const auto source_zone = s->info.args.get("source-zone");
  const auto source_key = s->info.args.get("source-bucket");
  // 桶参数首先用于加载本地桶实例。
  auto key = s->info.args.get("bucket");
  // 版本解析结果未单独检查，后面的桶键解析会改写返回码。
  op_ret = s->info.args.get_int("version", &version, 1);

  // 未给本地桶键时先借用源桶键查找同名实例。
  if (key.empty()) {
    key = source_key;
  }
  // 两个桶键均为空时无法确定查询对象。
  if (key.empty()) {
    ldpp_dout(this, 4) << "no 'bucket' provided" << dendl;
    op_ret = -EINVAL;
    return;
  }

  rgw_bucket b;
  // 此处只需桶键，解析出的分片号不用于缩小状态查询范围。
  int shard_id{-1}; // unused
  // 将桶键拆成租户、名称及可选实例等信息。
  op_ret = rgw_bucket_parse_bucket_key(s->cct, key, &b, &shard_id);
  // 无法解析本地桶键时统一返回参数错误。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "invalid 'bucket' provided" << dendl;
    op_ret = -EINVAL;
    return;
  }

  // read the bucket instance info for num_shards
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载本地桶以取得完整实例键，后续构造同步路径时使用。
  op_ret = driver->load_bucket(s, b, &bucket, y);
  // 桶加载失败时保留存储层返回值。
  if (op_ret < 0) {
    ldpp_dout(this, 4) << "failed to read bucket info: " << cpp_strerror(op_ret) << dendl;
    return;
  }

  rgw_bucket source_bucket;

  // 源键省略或与本地键相同时复用已经解析出的实际实例。
  if (source_key.empty() ||
      source_key == key) {
    source_bucket = bucket->get_key();
  } else {
    // 异名同步需要单独解析源桶，忽略源键中的分片输出。
    op_ret = rgw_bucket_parse_bucket_key(s->cct, source_key, &source_bucket, nullptr);
    // 源桶解析失败时停止，避免拼出错误的同步路径。
    if (op_ret < 0) {
      ldpp_dout(this, 4) << "invalid 'source-bucket' provided (key=" << source_key << ")" << dendl;
      return;
    }
  }

  // 目标区域固定为当前处理请求的区域。
  const auto& local_zone_id = driver->get_zone()->get_id();

  // 单路径查询直接使用请求指定的来源和已加载的目标。
  if (!merge) {
    rgw_sync_bucket_pipe pipe;
    // 填入远端区域和源桶，区分同一目标的不同来源。
    pipe.source.zone = source_zone;
    pipe.source.bucket = source_bucket;
    // 用本地区域与具体桶实例组成目标端。
    pipe.dest.zone = local_zone_id;
    pipe.dest.bucket = bucket->get_key();

    ldpp_dout(this, 20) << "RGWOp_BILog_Status::execute(optional_yield y): getting sync status for pipe=" << pipe << dendl;

    // 先读桶级同步状态，取得当前增量代号和该代分片规模。
    op_ret = rgw_read_bucket_full_sync_status(
      this,
      static_cast<rgw::sal::RadosStore*>(driver),
      pipe,
      &status.sync_status,
      s->yield);
    // 桶级读取失败时没有可靠的代号可供下一步查询。
    if (op_ret < 0) {
      ldpp_dout(this, -1) << "ERROR: rgw_read_bucket_full_sync_status() on pipe=" << pipe << " returned ret=" << op_ret << dendl;
      return;
    }
    // 按该代完成标志数组的长度为各分片准备输出槽位。
    status.inc_status.resize(status.sync_status.shards_done_with_gen.size());

    // 在同一路径和增量代下读取各分片进度。
    op_ret = rgw_read_bucket_inc_sync_status(
      this,
      static_cast<rgw::sal::RadosStore*>(driver),
      pipe,
      status.sync_status.incremental_gen,
      &status.inc_status);
    // 增量读取失败时保留错误码，响应阶段不输出部分状态。
    if (op_ret < 0) {
      ldpp_dout(this, -1) << "ERROR: rgw_read_bucket_inc_sync_status() on pipe=" << pipe << " returned ret=" << op_ret << dendl;
    }
    // 单路径查询到此结束，无需枚举策略目标。
    return;
  }

  // 合并模式从源区域与源桶的同步策略出发查找目标。
  rgw_zone_id source_zone_id(source_zone);

  RGWBucketSyncPolicyHandlerRef source_handler;
  // 获取源桶的策略处理器，以便展开实际的同步路径。
  op_ret = driver->get_sync_policy_handler(s, source_zone_id, source_bucket, &source_handler, y);
  // 策略读取失败时不能推断哪些目标应参与合并。
  if (op_ret < 0) {
    ldpp_dout(this, -1) << "could not get bucket sync policy handler (r=" << op_ret << ")" << dendl;
    return;
  }

  // 仅收集当前区域内的目标，其他区域由调用方另行查询。
  auto local_dests = source_handler->get_all_dests_in_zone(local_zone_id);

  // 临时向量存放当前路径的分片状态，跨轮复用容量。
  std::vector<rgw_bucket_shard_sync_info> current_status;
  // 逐个目标读取进度，任一路径读取失败都会中断整个合并。
  for (auto& entry : local_dests) {
    // 复制路径以便补全目标实例，不修改策略中的原始对象。
    auto pipe = entry.second;

    ldpp_dout(this, 20) << "RGWOp_BILog_Status::execute(optional_yield y): getting sync status for pipe=" << pipe << dendl;

    // 先借用已加载桶的信息，异名目标再使用本轮独立副本。
    RGWBucketInfo *pinfo = &bucket->get_info();
    std::optional<RGWBucketInfo> opt_dest_info;

    // 策略路径没有目标桶属于内部状态异常，按输入输出错误退出。
    if (!pipe.dest.bucket) {
      /* Uh oh, something went wrong */
      ldpp_dout(this, 0) << "ERROR: RGWOp_BILog_Status::execute(optional_yield y): BUG: pipe.dest.bucket was not initialized" << pipe << dendl;
      op_ret = -EIO;
      return;
    }

    // 目标不是当前桶时需重新加载以取得准确的实例标识。
    if (*pipe.dest.bucket != pinfo->bucket) {
      opt_dest_info.emplace();
      std::unique_ptr<rgw::sal::Bucket> dest_bucket;
      // 本轮临时桶对象只在此分支内存活。
      op_ret = driver->load_bucket(s, *pipe.dest.bucket, &dest_bucket, y);
      // 目标加载失败时不能忽略该路径继续计算最小值。
      if (op_ret < 0) {
        ldpp_dout(this, 4) << "failed to read target bucket info (bucket=: " << cpp_strerror(op_ret) << dendl;
        return;
      }

      // 将桶信息复制到分支外的可选值，避免临时桶销毁后引用失效。
      *opt_dest_info = dest_bucket->get_info();
      pinfo = &(*opt_dest_info);
      // 用实际实例键替换路径中的目标，确保后续读取对应的状态对象。
      pipe.dest.bucket = pinfo->bucket;
    }

    // 每轮覆盖桶级状态，最终只有增量数组按分片合并。
    op_ret = rgw_read_bucket_full_sync_status(
      this,
      static_cast<rgw::sal::RadosStore*>(driver),
      pipe,
      &status.sync_status,
      s->yield);
    // 读取桶级状态失败时放弃此次合并。
    if (op_ret < 0) {
      ldpp_dout(this, -1) << "ERROR: rgw_read_bucket_full_sync_status() on pipe=" << pipe << " returned ret=" << op_ret << dendl;
      return;
    }

    // 用当前路径的分片规模调整临时数组。
    current_status.resize(status.sync_status.shards_done_with_gen.size());
    // 按当前路径自己的增量代读取进度，随后才与已有结果比较。
    int r = rgw_read_bucket_inc_sync_status(this, static_cast<rgw::sal::RadosStore*>(driver),
					    pipe, status.sync_status.incremental_gen, &current_status);
    // 任一分片查询失败时将局部错误传给请求结果。
    if (r < 0) {
      ldpp_dout(this, -1) << "ERROR: rgw_read_bucket_inc_sync_status() on pipe=" << pipe << " returned ret=" << r << dendl;
      op_ret = r;
      return;
    }

    // 累计数组为空时直接接管本轮结果，作为后续比较基准。
    if (status.inc_status.empty()) {
      std::swap(status.inc_status, current_status);
    } else {
      // 分片数量不同就无法按下标一一对应，终止并返回参数错误。
      if (current_status.size() != status.inc_status.size()) {
        op_ret = -EINVAL;
        ldpp_dout(this, -1) << "ERROR: different number of shards for sync status of buckets "
	  "syncing from the same source: status.size()= "
			    << status.inc_status.size()
			    << " current_status.size()="
			    << current_status.size() << dendl;
	return;
      }
      // 两个数组按相同分片下标同步前进。
      auto m = status.inc_status.begin();
      // 每轮只比较同一分片的位置，不跨分片排序。
      for (auto& cur_shard_status : current_status) {
        auto& result_shard_status = *m++;
        // always take the first marker, or any later marker that's smaller
        // 这里只比较位置字段，不比较代号，位置相等时保留已有结果。
        if (cur_shard_status.inc_marker.position < result_shard_status.inc_marker.position) {
          // 整条替换以保留较小位置所对应的其他分片状态。
          result_shard_status = std::move(cur_shard_status);
        }
      }
    }
  }
}

// 根据协议版本返回桶同步进度。
void RGWOp_BILog_Status::send_response()
{
  // 将单路径查询或多目标合并的最终结果写入响应头。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 失败时省略状态，避免将部分合并结果当作裁剪依据。
  if (op_ret >= 0) {
    // 旧版调用方只接收增量分片数组。
    if (version < 2) {
      encode_json("status", status.inc_status, s->formatter);
    } else {
      // 第二版及以上同时接收桶级同步状态和增量数组。
      encode_json("status", status, s->formatter);
    }
  }
  // 刷新本次响应，错误路径也在此结束。
  flusher.flush();
}

// not in header to avoid pulling in rgw_data_sync.h
// 以来源区域为单位查询本地数据同步进度。
class RGWOp_DATALog_Status : public RGWRESTOp {
  // 保存本次查询取得的数据同步阶段和分片位置。
  rgw_data_sync_status status;
public:
  // 数据同步状态与数据日志列举共用读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_READ);
  }
  // 用当前已认证用户的能力进行校验。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 查找对应来源的数据同步管理器并读取进度。
  void execute(optional_yield y) override ;
  // 成功时返回完整状态，失败时只报告错误。
  void send_response() override;
  // 为操作记录区分数据同步进度和日志分片头。
  const char* name() const override { return "get_data_changes_log_status"; }
};

// 读取本区域针对指定来源维护的数据同步状态。
void RGWOp_DATALog_Status::execute(optional_yield y)
{
  // 同一目标可以有多个来源，请求参数选择其中一个。
  const auto source_zone = s->info.args.get("source-zone");
  // 按来源取得对应的管理器，避免混用不同区域的游标。
  auto sync = driver->get_data_sync_manager(source_zone);
  // 该来源没有管理器时返回不存在，不构造空进度。
  if (sync == nullptr) {
    ldpp_dout(this, 1) << "no sync manager for source-zone " << source_zone << dendl;
    op_ret = -ENOENT;
    return;
  }
  // 将实际读取结果保存在操作对象中，查询错误直接传给应答阶段。
  op_ret = sync->read_sync_status(this, &status);
}

// 输出指定来源的数据同步状态。
void RGWOp_DATALog_Status::send_response()
{
  // 先发送管理器查询和状态读取的最终结果。
  set_req_state_err(s, op_ret);
  dump_errno(s);
  end_header(s);

  // 仅在成功时输出整体进度与分片游标。
  if (op_ret >= 0) {
    encode_json("status", status, s->formatter);
  }
  // 无论是否有状态正文都刷新响应。
  flusher.flush();
}


// 根据日志类型和查询参数选择列举、概况或同步进度操作。
RGWOp *RGWHandler_Log::op_get() {
  bool exists;
  // 单独记录类型参数是否存在，缺失时没有默认日志。
  string type = s->info.args.get("type", &exists);

  // 缺失类型时向上层返回空操作。
  if (!exists) {
    return NULL;
  }

  // 元数据日志按是否指定分片优先分流。
  if (type.compare("metadata") == 0) {
    // 只检查参数存在性，空编号也会进入分片操作并在执行时校验。
    if (s->info.args.exists("id")) {
      // 带概况标志读取分片头，否则列举该分片记录。
      if (s->info.args.exists("info")) {
        return new RGWOp_MDLog_ShardInfo;
      } else {
        return new RGWOp_MDLog_List;
      }
    // 没有分片号时才允许选择元数据同步进度。
    } else if (s->info.args.exists("status")) {
      return new RGWOp_MDLog_Status;
    } else {
      // 默认查询分片总数与最早保留时期。
      return new RGWOp_MDLog_Info;
    }
  // 桶索引查询的分片可编码在桶实例参数中。
  } else if (type.compare("bucket-index") == 0) {
    // 桶日志概况优先于同步状态，两个标志都没有时列举日志。
    if (s->info.args.exists("info")) {
      return new RGWOp_BILog_Info;
    } else if (s->info.args.exists("status")) {
      return new RGWOp_BILog_Status;
    } else {
      return new RGWOp_BILog_List;
    }
  // 数据日志沿用先选分片、再选操作的顺序。
  } else if (type.compare("data") == 0) {
    // 带分片号时即使同时请求同步状态也走分片分支。
    if (s->info.args.exists("id")) {
      // 概况标志区分读分片头与读变更列表。
      if (s->info.args.exists("info")) {
        return new RGWOp_DATALog_ShardInfo;
      } else {
        return new RGWOp_DATALog_List;
      }
    // 不带分片号才按来源区域查询同步状态。
    } else if (s->info.args.exists("status")) {
      return new RGWOp_DATALog_Status;
    } else {
      // 其余数据日志查询返回配置的分片数。
      return new RGWOp_DATALog_Info;
    }
  }
  // 未知类型没有对应的读取操作。
  return NULL;
}

// 将删除请求分派给各类日志的裁剪实现。
RGWOp *RGWHandler_Log::op_delete() {
  bool exists;
  string type = s->info.args.get("type", &exists);

  // 未指定类型时不创建任何裁剪操作。
  if (!exists) {
    return NULL;
  }

  // 元数据裁剪按时期和分片定位。
  if (type.compare("metadata") == 0)
    return new RGWOp_MDLog_Delete;
  // 桶日志裁剪按桶实例、日志代和游标区间定位。
  else if (type.compare("bucket-index") == 0) 
    return new RGWOp_BILog_Delete;
  // 数据日志由后端解析游标中的代号。
  else if (type.compare("data") == 0)
    return new RGWOp_DATALog_Delete;
  // 未知类型不回退到其他日志的删除操作。
  return NULL;
}

// 为日志写请求选择分片锁操作或同步通知接收器。
RGWOp *RGWHandler_Log::op_post() {
  bool exists;
  string type = s->info.args.get("type", &exists);

  // 类型缺失时无法确定通知格式或锁目标。
  if (!exists) {
    return NULL;
  }

  // 元数据操作按申请锁、解锁、通知的顺序匹配。
  if (type.compare("metadata") == 0) {
    // 多个标志同时出现时只创建最先匹配的操作。
    if (s->info.args.exists("lock"))
      return new RGWOp_MDLog_Lock;
    else if (s->info.args.exists("unlock"))
      return new RGWOp_MDLog_Unlock;
    else if (s->info.args.exists("notify"))
      return new RGWOp_MDLog_Notify;
  // 数据日志只接收两种版本的通知。
  } else if (type.compare("data") == 0) {
    // 两个版本同时出现时优先按旧版字符串键解码。
    if (s->info.args.exists("notify")) {
      return new RGWOp_DATALog_Notify;
    // 新版通知可直接携带键对应的日志代号。
    } else if (s->info.args.exists("notify2")) {
      return new RGWOp_DATALog_Notify2;
    }
  }
  // 不支持的类型或动作组合交回框架处理。
  return NULL;
}

