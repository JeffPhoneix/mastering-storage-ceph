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

#include "include/page.h"

#include "rgw_rest.h"
#include "rgw_op.h"
#include "rgw_rest_s3.h"
#include "rgw_rest_metadata.h"
#include "rgw_client_io.h"
#include "rgw_mdlog_types.h"
#ifdef WITH_RADOSGW_RADOS
#include "driver/rados/rgw_sal_rados.h"
#endif
#include "common/errno.h"
#include "common/strtol.h"
#include "rgw/rgw_b64.h"
#include "include/ceph_assert.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 将路径分区和查询参数拼成元数据管理器识别的键。
static inline void frame_metadata_key(req_state *s, string& out) {
  bool exists;
  // 取参数内容参与拼接，参数是否存在另由 GET 分发判断。
  string key = s->info.args.get("key", &exists);

  string section;
  // 路径中的桶名槽在此接口承载元数据分区名。
  if (!s->init_state.url_bucket.empty()) {
    section = s->init_state.url_bucket;
  } else {
    // 缺少路径分区时直接使用参数作为完整键。
    section = key;
    // 清空已用过的后缀，避免把同一键追加两次。
    key.clear();
  }

  out = section;

  // 只有非空条目名才需要在分区后补分隔符。
  if (!key.empty()) {
    out += string(":") + key;
  }
}

// 通过 RADOS 元数据管理器读取单条记录，未编入该后端时返回不支持。
void RGWOp_Metadata_Get::execute(optional_yield y) {
  string metadata_key;

  // 先确定查找处理器所用的分区和条目，再由管理器把结果写到格式化器。
  frame_metadata_key(s, metadata_key);

#ifdef WITH_RADOSGW_RADOS
  auto meta_mgr = static_cast<rgw::sal::RadosStore*>(driver)->ctl()->meta.mgr;

  /* Get keys */
  op_ret = meta_mgr->get(metadata_key, s->formatter, s->yield, s);
  if (op_ret < 0) {
    ldpp_dout(s, 5) << "ERROR: can't get key: " << cpp_strerror(op_ret) << dendl;
    return;
  }

  op_ret = 0;
#else
  // the metadata manager is a RADOS-only facility
  op_ret = -ENOTSUP;
#endif
}

// 将自身查询转换为按请求所有者标识读取元数据。
void RGWOp_Metadata_Get_Myself::execute(optional_yield y) {
  // 把请求状态中的所有者标识写入普通查询使用的参数。
  s->info.args.append("key", to_string(s->owner.id));

  // 复用相同的键拼接、驱动访问和错误传播路径。
  return RGWOp_Metadata_Get::execute(y);
}

// 将驱动的连续列举转换为兼容两种响应格式的键列表。
void RGWOp_Metadata_List::execute(optional_yield y) {
  string marker;
  ldpp_dout(this, 16) << __func__
		    << " raw marker " << s->info.args.get("marker")
		    << dendl;

  try {
    // 客户端传回的是上一次响应编码后的游标。
    marker = s->info.args.get("marker");
    // 空游标表示从头开始，无需解码。
    if (!marker.empty()) {
      marker = rgw::from_base64(marker);
    }
    ldpp_dout(this, 16) << __func__
	     << " marker " << marker << dendl;
  // 解码异常会退回起点，客户端可能再次看到先前的键。
  } catch (...) {
    marker = std::string("");
  }

  bool max_entries_specified;
  // 单独记录参数是否存在，显式零与省略上限走不同路径。
  string max_entries_str =
    s->info.args.get("max-entries", &max_entries_specified);

  // 显式给出上限时用外层对象容纳计数和续读信息。
  bool extended_response = (max_entries_specified); /* for backward compatibility, if max-entries is not specified
                                                    we will send the old response format */
  uint64_t max_entries = 0;

  // 只有提供上限时才需要解析条数。
  if (max_entries_specified) {
    string err;
    // 十进制解析结果先转为无符号数，此处未单独拒绝负值。
    max_entries = (unsigned)strict_strtol(max_entries_str.c_str(), 10, &err);
    // 解析器报告错误时不分配列举句柄。
    if (!err.empty()) {
      ldpp_dout(this, 5) << "Error parsing max-entries " << max_entries_str << dendl;
      op_ret = -EINVAL;
      return;
    }
  }

  string metadata_key;

  // 根据路径确定要枚举的元数据分区。
  frame_metadata_key(s, metadata_key);
  /* List keys */
  // 驱动返回的不透明句柄在批次之间保存遍历位置。
  void *handle;
  // 未指定总上限时每批请求一千个键。
  int max = 1000;

  /* example markers:
     marker = "3:b55a9110:root::bu_9:head";
     marker = "3:b9a8b2a6:root::sorry_janefonda_890:head";
     marker = "3:bf885d8f:root::sorry_janefonda_665:head";
  */

  // 将解码后的游标交给驱动，成功后须使用同一句柄继续读取。
  op_ret = driver->meta_list_keys_init(this, metadata_key, marker, &handle);
  // 初始化失败时没有可交还的有效句柄。
  if (op_ret < 0) {
    ldpp_dout(this, 5) << "ERROR: can't get key: " << cpp_strerror(op_ret) << dendl;
    return;
  }

  // 由最近一批的后端结果指示是否仍有后续键。
  bool truncated;
  // 统计本次响应已输出的键数，用于扣减剩余额度。
  uint64_t count = 0;

  // 旧格式直接输出数组，只有扩展格式才打开外层对象。
  if (extended_response) {
    s->formatter->open_object_section("result");
  }

  s->formatter->open_array_section("keys");

  uint64_t left;
  // 至少调用一次驱动，即使显式上限为零。
  do {
    list<string> keys;
    // 指定上限时按已输出总数计算本轮额度，否则沿用固定批量。
    left = (max_entries_specified ? max_entries - count : max);
    // 读取本批键并推进句柄，接口的数量参数为有符号整数。
    op_ret = driver->meta_list_keys_next(this, handle, left, keys, &truncated);
    // 此处直接返回会跳过末尾的句柄释放。
    if (op_ret < 0) {
      ldpp_dout(this, 5) << "ERROR: lists_keys_next(): " << cpp_strerror(op_ret)
	      << dendl;
      return;
    }

    // 保持驱动返回的顺序，逐个输出本批键。
    for (list<string>::iterator iter = keys.begin(); iter != keys.end();
	 ++iter) {
      s->formatter->dump_string("key", *iter);
      // 以实际输出数扣减额度，不假定驱动每批都填满。
      ++count;
    }

  // 判断使用本轮读取前的额度，刚好填满且仍截断时会再请求零个键。
  } while (truncated && left > 0);

  s->formatter->close_section();

  // 仅扩展格式携带最后一批的截断标志和累计条数。
  if (extended_response) {
    encode_json("truncated", truncated, s->formatter);
    encode_json("count", count, s->formatter);
    // 后端仍有数据时才提供下一次请求的起点。
    if (truncated) {
      // 在释放句柄前取出原始游标，编码成查询参数可传回的字符串。
      string esc_marker =
	rgw::to_base64(driver->meta_get_marker(handle));
      encode_json("marker", esc_marker, s->formatter);
    }
    s->formatter->close_section();
  }
  // 正常结束时释放分区遍历状态及管理器包装的句柄。
  driver->meta_list_keys_complete(handle);

  // 列举成功时不把批次返回值当作协议状态。
  op_ret = 0;
}

// 收集元数据正文，两种读取方式都把实际收到的字节复制进缓冲链。
int RGWOp_Metadata_Put::get_data(bufferlist& bl) {
  size_t cl = 0;
  char *data;
  int read_len;

  // 未提供长度时保留零值，转入传输编码检查。
  if (s->length)
    cl = atoll(s->length);
  // 非零声明长度走一次定长读取。
  if (cl) {
    // 按声明字节数额外预留一字节，追加时仍以实读长度为准。
    data = (char *)malloc(cl + 1);
    // 分配失败时尚未读取正文，直接返回内存错误。
    if (!data) {
       return -ENOMEM;
    }
    // 从客户端读取最多声明长度的内容。
    read_len = recv_body(s, data, cl);
    // 长度不符只记录日志，非负短读仍会交给后续解析。
    if (cl != (size_t)read_len) {
      ldpp_dout(this, 10) << "recv_body incomplete" << dendl;
    }
    // 读取失败先释放临时内存，再传播负错误码。
    if (read_len < 0) {
      free(data);
      return read_len;
    }
    // 只复制实际读到的部分，避免把未填充字节交给管理器。
    bl.append(data, read_len);
  // 长度缺失或为零时要求请求使用分块传输。
  } else {
    // 使用一页大小的临时缓冲反复接收正文。
    int chunk_size = CEPH_PAGE_SIZE;
    // 从请求环境取得传输编码，检查是否能按块读取。
    const char *enc = s->info.env->get("HTTP_TRANSFER_ENCODING");
    // 缺少编码或编码不匹配时返回需要长度的协议错误。
    if (!enc || strcmp(enc, "chunked")) {
      return -ERR_LENGTH_REQUIRED;
    }
    // 只分配一次，每轮把这一页复用于下一段输入。
    data = (char *)malloc(chunk_size);
    // 申请不到分块缓冲时退出，不进入接收循环。
    if (!data) {
      return -ENOMEM;
    }
    // 每轮读取一页以内的数据，最后一次可能返回零字节。
    do {
      read_len = recv_body(s, data, chunk_size);
      // 任一轮失败都释放临时页，调用方不会提交已收集的片段。
      if (read_len < 0) {
	free(data);
	return read_len;
      }
      // 追加本轮有效字节后才能复用临时页。
      bl.append(data, read_len);
    // 仅满页时继续接收，短读即结束循环。
    } while (read_len == chunk_size);
  }

  // 两条成功路径都已复制数据，可以释放接收缓冲。
  free(data);
  return 0;
}

// 将客户端更新策略转换为元数据处理器使用的同步模式。
static bool string_to_sync_type(const string& sync_string,
                                RGWMDLogSyncType& type) {
  // 选择按版本判断更新的模式。
  if (sync_string.compare("update-by-version") == 0)
    type = APPLY_UPDATES;
  // 选择按修改时间判断新旧的模式。
  else if (sync_string.compare("update-by-timestamp") == 0)
    type = APPLY_NEWER;
  // 显式要求始终应用时与默认模式一致。
  else if (sync_string.compare("always") == 0)
    type = APPLY_ALWAYS;
  // 未知名称不能回退到无条件更新。
  else
    return false;
  return true;
}

// 在提交管理元数据之前完成正文读取、认证和更新模式选择。
void RGWOp_Metadata_Put::execute(optional_yield y) {
  bufferlist bl;
  string metadata_key;

  // 收集后端解析 JSON 所需的请求体。
  op_ret = get_data(bl);
  // 读取失败时不再认证或提交残缺数据。
  if (op_ret < 0) {
    return;
  }

  // 正文消费完毕后完成依赖载荷的 AWS4 认证。
  op_ret = do_aws4_auth_completion();
  // 认证失败时不得触发元数据处理器写入。
  if (op_ret < 0) {
    return;
  }

  // 由路径和参数确定要交给管理器的目标键。
  frame_metadata_key(s, metadata_key);

  // 缺少更新策略时默认始终应用。
  RGWMDLogSyncType sync_type = RGWMDLogSyncType::APPLY_ALWAYS;

  bool mode_exists = false;
  // 区分未指定策略与显式传入空字符串。
  string mode_string = s->info.args.get("update-type", &mode_exists);
  // 显式提供的模式必须能映射到已知同步策略。
  if (mode_exists) {
    bool parsed = string_to_sync_type(mode_string,
                                      sync_type);
    // 拒绝未知模式，保留原有条目。
    if (!parsed) {
      // 解析失败按请求参数错误返回。
      op_ret = -EINVAL;
      return;
    }
  }

  // RADOS 管理器按本地请求提交并回填读取版本，未启用该后端时返回不支持。
#ifdef WITH_RADOSGW_RADOS
  op_ret = static_cast<rgw::sal::RadosStore*>(driver)->ctl()->meta.mgr->put(metadata_key, bl, s->yield, s, sync_type,
				       false, &ondisk_version);
#else
  // the metadata manager is a RADOS-only facility
  op_ret = -ENOTSUP;
#endif
  // 后端负错误码保留给响应阶段，不再生成应用状态。
  if (op_ret < 0) {
    ldpp_dout(s, 5) << "ERROR: can't put key: " << cpp_strerror(op_ret) << dendl;
    return;
  }
  // translate internal codes into return header
  // 处理器决定跳过时仍是正常应答，客户端可从响应头辨认。
  if (op_ret == STATUS_NO_APPLY)
    update_status = "skipped";
  // 只有明确报告已应用时才填入相应状态。
  else if (op_ret == STATUS_APPLIED)
    update_status = "applied";
}

// 将内部更新判定映射到 HTTP 状态和扩展响应头。
void RGWOp_Metadata_Put::send_response() {
  // 使用局部副本转换协议状态，保留原始操作结果。
  int op_return_code = op_ret;
  // 已应用和已跳过都映射为无正文成功响应。
  if ((op_ret == STATUS_NO_APPLY) || (op_ret == STATUS_APPLIED))
    op_return_code = STATUS_NO_CONTENT;
  // 其余结果沿用原返回码进行协议映射。
  set_req_state_err(s, op_return_code);
  dump_errno(s);
  stringstream ver_stream;
  // 组合版本号和标签，错误路径也会执行该格式化。
  ver_stream << "ver:" << ondisk_version.ver
	     <<",tag:" << ondisk_version.tag;
  // 没有更新判定时不发送状态头。
  dump_header_if_nonempty(s, "RGWX_UPDATE_STATUS", update_status);
  // 版本字符串包含固定前缀，存在该头不能证明写入成功。
  dump_header_if_nonempty(s, "RGWX_UPDATE_VERSION", ver_stream.str());
  // 结束响应头，本操作不另发更新正文。
  end_header(s);
}

// 由 RADOS 元数据管理器按分区移除条目，未编入时返回不支持。
void RGWOp_Metadata_Delete::execute(optional_yield y) {
  string metadata_key;

  // 构造管理键，后端据此查找处理器并读取待删除条目。
  frame_metadata_key(s, metadata_key);
#ifdef WITH_RADOSGW_RADOS
  op_ret = static_cast<rgw::sal::RadosStore*>(driver)->ctl()->meta.mgr->remove(metadata_key, s->yield, s);
#else
  // the metadata manager is a RADOS-only facility
  op_ret = -ENOTSUP;
#endif
  // 删除失败时保留后端错误供响应层使用。
  if (op_ret < 0) {
    ldpp_dout(s, 5) << "ERROR: can't remove key: " << cpp_strerror(op_ret) << dendl;
    return;
  }
  // 成功时将管理器的非负返回值归一为零。
  op_ret = 0;
}

// 先匹配自身查询，再区分单键读取和列举。
RGWOp *RGWHandler_Metadata::op_get() {
  // 同时传入两个标志时自身查询优先。
  if (s->info.args.exists("myself"))
    return new RGWOp_Metadata_Get_Myself;
  // 只判断参数是否存在，显式空键也选择单条查询。
  if (s->info.args.exists("key"))
    return new RGWOp_Metadata_Get;
  // 两种查询标志均缺失时才列出键。
  else
    return new RGWOp_Metadata_List;
}

// 为每次 PUT 创建独立的更新状态和版本存储。
RGWOp *RGWHandler_Metadata::op_put() {
  return new RGWOp_Metadata_Put;
}

// 将 DELETE 分派给管理元数据删除操作。
RGWOp *RGWHandler_Metadata::op_delete() {
  return new RGWOp_Metadata_Delete;
}

