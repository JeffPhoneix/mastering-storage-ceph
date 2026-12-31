// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_s3select_private.h"

#define dout_subsys ceph_subsys_rgw

namespace rgw::s3select {
// 对象 POST 命中查询参数后创建专用读取操作，后续由请求框架管理。
RGWOp* create_s3select_op()
{
  return new RGWSelectObj_ObjStore_S3();
}
};

using namespace s3selectEngine;

// 返回可写结果引用，让查询引擎直接向预留好帧头的缓冲区追加数据。
std::string& aws_response_handler::get_sql_result()
{
  return sql_result;
}

// 取当前处理字节计数，用于进度报告和结束条件。
uint64_t aws_response_handler::get_processed_size()
{
  return processed_size;
}

// 按增量累计输入字节并同步到请求用量记录。
void aws_response_handler::update_processed_size(uint64_t value)
{
  processed_size += value;
  // 让请求级统计与事件流使用相同的处理计数。
  s->s3select_usage.bytes_processed = processed_size;
}

// 返回最近一次登记的结果字节数。
uint64_t aws_response_handler::get_total_bytes_returned()
{
  return total_bytes_returned;
}

// 用传入值覆盖返回字节数，累计与否取决于各引擎传入的值。
void aws_response_handler::update_total_bytes_returned(uint64_t value)
{
  total_bytes_returned = value;
  // 将同一读数写入请求统计。
  s->s3select_usage.bytes_returned = total_bytes_returned;
}

// 按事件流的字符串头格式向当前选中的缓冲区追加一个字段。
void aws_response_handler::push_header(const char* header_name, const char* header_value)
{
  char x;
  short s;
  // 名称前用单字节表示名称长度，正文不包含终止符。
  x = char(strlen(header_name));
  get_buffer()->append(&x, sizeof(x));
  get_buffer()->append(header_name);
  // 类型码七表示后续值按字符串编码。
  x = char(7);
  get_buffer()->append(&x, sizeof(x));
  // 字符串值长度占两个字节，按网络字节序写入。
  s = htons(uint16_t(strlen(header_value)));
  get_buffer()->append(reinterpret_cast<char*>(&s), sizeof(s));
  // 长度之后紧跟值本身。
  get_buffer()->append(header_value);
}

#define IDX( x ) static_cast<int>( x )

// 为查询记录声明二进制内容和普通事件类型。
int aws_response_handler::create_header_records()
{
  //headers description(AWS)
  //[header-name-byte-length:1][header-name:variable-length][header-value-type:1][header-value:variable-length]
  //1
  // 事件名表明负载是查询返回的记录。
  push_header(header_name_str[IDX(header_name_En::EVENT_TYPE)], header_value_str[IDX(header_value_En::RECORDS)]);
  //2
  // 客户端按字节流接收记录内容。
  push_header(header_name_str[IDX(header_name_En::CONTENT_TYPE)], header_value_str[IDX(header_value_En::OCTET_STREAM)]);
  //3
  // 将该帧与错误消息区分开。
  push_header(header_name_str[IDX(header_name_En::MESSAGE_TYPE)], header_value_str[IDX(header_value_En::EVENT)]);
  // 返回已编码头部的字节数，供后续填入前导区。
  return get_buffer()->size();
}

// 构造无负载的继续事件，长时间查询可在记录之间发送。
int aws_response_handler::create_header_continuation()
{
  //headers description(AWS)
  //1
  // 继续事件只需要事件名和消息类型。
  push_header(header_name_str[IDX(header_name_En::EVENT_TYPE)], header_value_str[IDX(header_value_En::CONT)]);
  //2
  push_header(header_name_str[IDX(header_name_En::MESSAGE_TYPE)], header_value_str[IDX(header_value_En::EVENT)]);
  return get_buffer()->size();
}

// 用进度事件头标识当前统计快照。
int aws_response_handler::create_header_progress()
{
  //headers description(AWS)
  //1
  // 进度事件表明查询仍在进行。
  push_header(header_name_str[IDX(header_name_En::EVENT_TYPE)], header_value_str[IDX(header_value_En::PROGRESS)]);
  //2
  // 指定后续进度负载使用 XML。
  push_header(header_name_str[IDX(header_name_En::CONTENT_TYPE)], header_value_str[IDX(header_value_En::XML)]);
  //3
  push_header(header_name_str[IDX(header_name_En::MESSAGE_TYPE)], header_value_str[IDX(header_value_En::EVENT)]);
  return get_buffer()->size();
}

// 构造最终统计事件头，客户端据此区分中间进度。
int aws_response_handler::create_header_stats()
{
  //headers description(AWS)
  //1
  // 统计事件在正常结束事件之前发送。
  push_header(header_name_str[IDX(header_name_En::EVENT_TYPE)], header_value_str[IDX(header_value_En::STATS)]);
  //2
  // 统计数字以 XML 正文承载。
  push_header(header_name_str[IDX(header_name_En::CONTENT_TYPE)], header_value_str[IDX(header_value_En::XML)]);
  //3
  push_header(header_name_str[IDX(header_name_En::MESSAGE_TYPE)], header_value_str[IDX(header_value_En::EVENT)]);
  return get_buffer()->size();
}

// 构造无正文的结束事件以标记查询正常完成。
int aws_response_handler::create_header_end()
{
  //headers description(AWS)
  //1
  // 结束信号由事件类型表示，无需结果负载。
  push_header(header_name_str[IDX(header_name_En::EVENT_TYPE)], header_value_str[IDX(header_value_En::END)]);
  //2
  push_header(header_name_str[IDX(header_name_En::MESSAGE_TYPE)], header_value_str[IDX(header_value_En::EVENT)]);
  return get_buffer()->size();
}

// 把引擎错误放入事件头，供已开始的响应流报告失败。
int aws_response_handler::create_error_header_records(const char* error_message)
{
  //headers description(AWS)
  //[header-name-byte-length:1][header-name:variable-length][header-value-type:1][header-value:variable-length]
  //1
  // 错误码使用固定引擎类别。
  push_header(header_name_str[IDX(header_name_En::ERROR_CODE)], header_value_str[IDX(header_value_En::ENGINE_ERROR)]);
  //2
  // 具体原因和请求标识由调用者合并到错误消息。
  push_header(header_name_str[IDX(header_name_En::ERROR_MESSAGE)], error_message);
  //3
  // 将整帧标为错误，以区别正常数据事件。
  push_header(header_name_str[IDX(header_name_En::MESSAGE_TYPE)], header_value_str[IDX(header_value_En::ERROR_TYPE)]);
  return get_buffer()->size();
}

// 在已有头与负载外补齐长度、前导校验和整帧校验。
int aws_response_handler::create_message(u_int32_t header_len,std::string *msg_string = nullptr)
{
  //message description(AWS):
  //[total-byte-length:4][header-byte-length:4][crc:4][headers:variable-length][payload:variable-length][crc:4]
  //s3select result is produced into sql_result, the sql_result is also the response-message, thus the attach headers and CRC
  //are created later to the produced SQL result, and actually wrapping the payload.
  // 按指定字节偏移原位回填四字节网络序整数。
  auto push_encode_int = [&](u_int32_t s, int pos) {
    u_int32_t x = htonl(s);
    msg_string->replace(pos, sizeof(x), reinterpret_cast<char*>(&x), sizeof(x));
  };
  
  // 默认封装查询结果，继续和错误事件可指定独立缓冲区。
  msg_string = (msg_string == nullptr) ? &sql_result : msg_string;

  u_int32_t total_byte_len = 0;
  u_int32_t preload_crc = 0;
  u_int32_t message_crc = 0;
  // 总长还要计入即将追加的四字节帧尾校验。
  total_byte_len = msg_string->size() + 4; //the total is greater in 4 bytes than current size
  // 前八字节依次写总长度与事件头长度。
  push_encode_int(total_byte_len, 0);
  push_encode_int(header_len, 4);
  // 前导校验只覆盖两个长度字段。
  crc32.reset();
  crc32 = std::for_each(msg_string->data(), msg_string->data() + 8, crc32); //crc for starting 8 bytes
  preload_crc = crc32();
  // 将前导校验写在第八字节偏移处。
  push_encode_int(preload_crc, 8);
  // 重新计算包含前导校验、事件头和负载的整帧校验。
  crc32.reset();
  crc32 = std::for_each(msg_string->begin(), msg_string->end(), crc32); //crc for payload + checksum
  message_crc = crc32();
  // 按网络序把校验追加到末尾，校验本身不参与计算。
  u_int32_t x = htonl(message_crc);
  msg_string->append(reinterpret_cast<char*>(&x), sizeof(x));
  // 调用者按这个完整字节数输出二进制消息。
  return msg_string->size();
}

// 将结果缓冲区调整到十二字节前导区长度，等待封帧时回填。
void aws_response_handler::init_response()
{
  //12 positions for header-crc
  sql_result.resize(header_crc_size, '\0');
}

// 在前导区之后预置记录头，随后引擎可直接追加结果。
void aws_response_handler::init_success_response()
{
  // 清除上一个事件的头字段。
  get_buffer()->clear();
  // 单独保存记录头长度，避免继续事件改写通用长度。
  m_success_header_size = create_header_records();
  // 按显式长度追加含二进制字段的头。
  sql_result.append(get_buffer()->c_str(), m_success_header_size);
}

// 用独立缓冲区发送继续事件，保留正在组装的记录。
void aws_response_handler::send_continuation_response()
{
  // 首次输出时通过回调开启 HTTP 分块响应。
  m_fp_chunk_encoding();
  // 临时切换事件头缓冲区，避免覆盖主消息。
  set_continue_buffer();
  // 为继续事件预留独立前导区。
  continue_result.resize(header_crc_size, '\0');
  get_buffer()->clear();
  // 构建继续事件头并附在预留空间之后。
  header_size = create_header_continuation();
  continue_result.append(get_buffer()->c_str(), header_size);
  // 使用独立消息串计算长度和校验。
  int buff_len = create_message(header_size,&continue_result);
  // 写入完整二进制帧并刷新到客户端。
  s->formatter->write_bin_data(continue_result.data(), buff_len);
  rgw_flush_formatter_and_reset(s, s->formatter);
  // 清理临时头后恢复主事件缓冲区。
  get_buffer()->clear();
  set_main_buffer();
}

// 重用结果串准备中间进度帧。
void aws_response_handler::init_progress_response()
{
  // 截去旧负载和校验，只保留前导位置。
  sql_result.resize(header_crc_size, '\0');
  get_buffer()->clear();
  // 编码进度头，后续发送函数再追加实时统计。
  header_size = create_header_progress();
  sql_result.append(get_buffer()->c_str(), header_size);
}

// 重新准备最终统计帧的前导区与头。
void aws_response_handler::init_stats_response()
{
  sql_result.resize(header_crc_size, '\0');
  get_buffer()->clear();
  // 记录统计头长度，供追加 XML 后封帧。
  header_size = create_header_stats();
  sql_result.append(get_buffer()->c_str(), header_size);
}

// 直接构造并发送结束事件，调用后无需另行提交。
void aws_response_handler::init_end_response()
{
  // 即使没有结果记录也能在这里启动传输。
  m_fp_chunk_encoding();
  // 丢弃前一事件正文并重建结束头。
  sql_result.resize(header_crc_size, '\0');
  get_buffer()->clear();
  header_size = create_header_end();
  sql_result.append(get_buffer()->c_str(), header_size);
  // 没有负载，头部就绪后即可封帧。
  int buff_len = create_message(header_size);
  // 输出结束帧并清空格式化器。
  s->formatter->write_bin_data(sql_result.data(), buff_len);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 用独立错误帧报告语法或查询执行失败。
void aws_response_handler::send_error_response(const char* error_code, const char* error_message)
{
  // 确保错误事件输出前已发送 HTTP 头。
  m_fp_chunk_encoding();
  // 将错误类别、具体说明和事务标识一起交给客户端。
  std::string out_error_msg = std::string(error_code) + " :" + std::string(error_message) + " :" + s->trans_id;
  // 单独存放错误消息，避免把未完成的查询结果当作负载。
  error_result.resize(header_crc_size, '\0');
  get_buffer()->clear();
  // 错误详情写入事件头。
  header_size = create_error_header_records(out_error_msg.data());
  error_result.append(get_buffer()->c_str(), header_size);

  // 对错误串单独计算校验并发送整个帧。
  int buff_len = create_message(header_size,&error_result);
  s->formatter->write_bin_data(error_result.data(), buff_len);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 将查询引擎产生的本批结果作为记录事件发送。
void aws_response_handler::send_success_response()
{
#ifdef PAYLOAD_TAG
  sql_result.append(END_PAYLOAD_LINE);
#endif
  // 在首次事件输出时开启分块传输。
  m_fp_chunk_encoding();
  // 用预存的记录头长度封装当前查询结果。
  int buff_len = create_message(m_success_header_size);
  // 按二进制长度发送，避免零字节截断。
  s->formatter->write_bin_data(sql_result.data(), buff_len);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 调用者未提供错误字段时使用该占位文本。
static constexpr const char* empty_error="--";

// 在普通 HTTP 错误路径直接生成 XML 错误文档。
void aws_response_handler::send_error_response_rgw_formatter(const char* error_code = empty_error,
    const char* error_message = empty_error)
{
  // 先以零返回码更新请求状态，再显式输出 HTTP 400。
  set_req_state_err(s, 0);
  dump_errno(s, 400);
  // 使用分块传输发送 XML，无需预先计算文档长度。
  end_header(s, m_rgwop, "application/xml", CHUNKED_TRANSFER_ENCODING);
  dump_start(s);
  // 错误对象包含调用方提供的代码与说明。
  s->formatter->open_object_section("Error");
  s->formatter->dump_string("Code", error_code);
  s->formatter->dump_string("Message", error_message);
  // 请求标识存在时才写入，主机标识单独输出。
  if (!s->trans_id.empty())
    s->formatter->dump_string("RequestId", s->trans_id);
  s->formatter->dump_string("HostId", s->host_id);
  s->formatter->close_section();
  // 刷出错误文档并复位格式化器。
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 将当前处理量与返回量封装成进度事件。
void aws_response_handler::send_progress_response()
{
  // 确保进度作为首个事件时也能开启响应。
  m_fp_chunk_encoding();
  // 扫描和处理共用同一计数，返回字节数独立读取。
  std::string progress_payload = fmt::format("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Progress><BytesScanned>{}</BytesScanned><BytesProcessed>{}</BytesProcessed><BytesReturned>{}</BytesReturned></Progress>"
                                 , get_processed_size(), get_processed_size(), get_total_bytes_returned());
  // 在准备好的进度头后追加 XML 再计算校验。
  sql_result.append(progress_payload);
  int buff_len = create_message(header_size);
  // 将完整进度帧写入并刷新。
  s->formatter->write_bin_data(sql_result.data(), buff_len);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 在结束事件前发送查询的最终用量。
void aws_response_handler::send_stats_response()
{
  // 先保证 HTTP 响应头已建立。
  m_fp_chunk_encoding();
  // 扫描与处理字段都使用当前累计输入字节数。
  std::string stats_payload = fmt::format("<?xml version=\"1.0\" encoding=\"UTF-8\"?><Stats><BytesScanned>{}</BytesScanned><BytesProcessed>{}</BytesProcessed><BytesReturned>{}</BytesReturned></Stats>"
                                          , get_processed_size(), get_processed_size(), get_total_bytes_returned());
  // 将统计负载拼入事件并按实际长度封帧。
  sql_result.append(stats_payload);
  int buff_len = create_message(header_size);
  // 刷出统计帧，为接下来的结束事件腾出输出缓冲区。
  s->formatter->write_bin_data(sql_result.data(), buff_len);
  rgw_flush_formatter_and_reset(s, s->formatter);
}

// 为单次查询建立读取、结果封装与流式发送回调。
RGWSelectObj_ObjStore_S3::RGWSelectObj_ObjStore_S3():
  // 缺省不限制扫描范围，起止位置以对象字节偏移表示。
  m_scan_range_ind(false),
  m_start_scan_sz(0),
  m_end_scan_sz(0),
  // 待处理长度在收到对象数据后确定。
  m_object_size_for_processing(0),
  // 默认关闭进度并选择非列式、非 JSON 的输入路径。
  enable_progress(false),
  m_parquet_type(false),
  m_json_type(false),
  // 尚未输出事件，第一次回调负责发送 HTTP 头。
  chunk_number(0),
  // 记录请求跨度，另为 Trino 预留一千零二十四字节寻找行尾。
  m_requested_range(0),
  m_scan_offset(1024),
  // 默认继续接收数据，客户端类型在读取请求头后确定。
  m_skip_next_chunk(false),
  m_is_trino_request(false)
{
  // 查询需要对象正文，不能只读取元数据。
  set_get_data(true);
  // 将请求中的对象大小暴露给列式读取器。
  fp_get_obj_size = [&]() {
    return get_obj_size();
  };
  // 读取器按起点和字节数回调范围读取，沿用当前请求的让出上下文。
  fp_range_req = [&](int64_t start, int64_t len, void* buff, optional_yield* y) {
    ldout(s->cct, 10) << "S3select: range-request start: " << start << " length: " << len << dendl;
    // 返回范围函数给出的长度，目标缓冲区由读取器提供。
    auto status = range_request(start, len, buff, *y);
    return status;
  };
#ifdef _ARROW_EXIST
  m_rgw_api.set_get_size_api(fp_get_obj_size);
  m_rgw_api.set_range_req_api(fp_range_req);
#endif
  // 查询引擎开始新记录时先预留前导区再附加记录头。
  fp_result_header_format = [this](std::string& result) {
    m_aws_response_handler.init_response();
    m_aws_response_handler.init_success_response();
    return 0;
  };
  // 结果就绪回调直接发送响应处理器持有的记录串。
  fp_s3select_result_format = [this](std::string& result) {
    m_aws_response_handler.send_success_response();
    return 0;
  };
  // 继续事件使用独立缓冲区，不占用尚未完成的结果。
  fp_s3select_continue = [this](std::string& result) {
    m_aws_response_handler.send_continuation_response();
    return 0;
  };

  fp_debug_mesg = [&](const char* mesg){
    ldpp_dout(this, 10) << mesg << dendl;
  };

  // 多种事件共用一个回调，控制 HTTP 响应头只发送一次。
  fp_chunked_transfer_encoding = [&](void){
    // 仅首个输出机会可以决定 HTTP 状态。
    if (chunk_number == 0) { 
      // 此时已有操作错误就先映射到请求状态。
      if (op_ret < 0) { 
        set_req_state_err(s, op_ret); 
      } 
      // 先写状态行再开启未知总长的分块传输。
      dump_errno(s); 
      // Explicitly use chunked transfer encoding so that we can stream the result
      // to the user without having to wait for the full length of it.
      end_header(s, this, "application/xml", CHUNKED_TRANSFER_ENCODING); 
    } 
    // 后续事件只推进计数，不再重复发送头。
    chunk_number++; 
  };

}

// 回调和查询缓冲区由操作成员随对象一起释放。
RGWSelectObj_ObjStore_S3::~RGWSelectObj_ObjStore_S3()
{}

// 首次读取查询正文并设置输入格式、范围和客户端选项。
int RGWSelectObj_ObjStore_S3::get_params(optional_yield y)
{
  // 普通对象读取也会调用此函数，已有非空正文时不再消费请求流。
  if (m_s3select_query.empty() == false) {
    return 0;
  }
#ifndef _ARROW_EXIST
    m_parquet_type = false;
    ldpp_dout(this, 10) << "arrow library is not installed" << dendl;
#endif
  
  //retrieve s3-select query from payload
  bufferlist data;
  int ret;
  // 查询参数正文上限为四千零九十六字节。
  int max_size = 4096;
  // 通过操作封装读取正文并执行签名收尾。
  std::tie(ret, data) = read_all_input(s, max_size, false);
  // 输入读取失败时将原错误码返回调用者。
  if (ret != 0) {
    ldpp_dout(this, 10) << "s3-select query: failed to retrieve query; ret = " << ret << dendl;
    return ret;
  }
  // 缓存原始查询，后续范围读取共享这一份参数。
  m_s3select_query = data.to_str();
  // 空正文没有可解析的表达式，进入失败分支。
  if (m_s3select_query.length() > 0) {
    ldpp_dout(this, 10) << "s3-select query: " << m_s3select_query << dendl;
  } else {
    ldpp_dout(this, 10) << "s3-select query: failed to retrieve query;" << dendl;
    return -1;
  }
  // 从请求环境识别需要额外处理分片边界的客户端。
  const auto& m = s->info.env->get_map();
  auto user_agent = m.find("HTTP_USER_AGENT"); {
  // 缺少客户端标识时保持默认行为。
  if (user_agent != m.end()){
    // 以区分大小写的子串判断是否启用 Trino 分支。
    if (user_agent->second.find("Trino") != std::string::npos){
	m_is_trino_request = true;
	ldpp_dout(this, 10) << "s3-select query: request sent by Trino." << dendl;
      }
    }
  }

  // 从正文提取 SQL 和输入输出序列化参数。
  int status = handle_aws_cli_parameters(m_sql_query);
  // 参数解析失败时不再进入普通对象参数解析。
  if (status<0) {
    return status;
  }
  // 继续解析基类支持的范围与条件读取参数。
  return RGWGetObj_ObjStore_S3::get_params(y);
}

// 按本次输入输出选项驱动 CSV 流式查询。
int RGWSelectObj_ObjStore_S3::run_s3select_on_csv(const char* query, const char* input, size_t input_length)
{
  int status = 0;
  uint32_t length_before_processing = 0, length_post_processing = 0;
  csv_object::csv_defintions csv;

  // 先解析表达式，再将分隔符等配置交给查询对象。
  s3select_syntax.parse_query(query);
  // 非空输入记录分隔符只使用首字节。
  if (m_row_delimiter.size()) {
    csv.row_delimiter = *m_row_delimiter.c_str();
  }
  // 指定字段分隔符时覆盖引擎缺省值。
  if (m_column_delimiter.size()) {
    csv.column_delimiter = *m_column_delimiter.c_str();
  }
  // 输入引号字符用于识别被引用字段。
  if (m_quot.size()) {
    csv.quot_char = *m_quot.c_str();
  }
  // 输入转义字符决定如何处理字段内的特殊字符。
  if (m_escape_char.size()) {
    csv.escape_char = *m_escape_char.c_str();
  }
  // 输出行分隔符独立于输入设置。
  if (output_row_delimiter.size()) {
    csv.output_row_delimiter = *output_row_delimiter.c_str();
  }
  // 输出列边界采用客户端指定的首字节。
  if (output_column_delimiter.size()) {
    csv.output_column_delimiter = *output_column_delimiter.c_str();
  }
  // 输出引号按结果格式单独设置。
  if (output_quot.size()) {
    csv.output_quot_char = *output_quot.c_str();
  }
  // 对结果字段使用指定的转义字符。
  if (output_escape_char.size()) {
    csv.output_escape_char = *output_escape_char.c_str();
  }
  // 要求始终加引号时启用全字段引用。
  if (output_quote_fields.compare("ALWAYS") == 0) {
    csv.quote_fields_always = true;
  // 按需模式只为需要引用的字段添加引号。
  } else if (output_quote_fields.compare("ASNEEDED") == 0) {
    csv.quote_fields_asneeded = true;
  }
  // 忽略表头时跳过标题行。
  if (m_header_info.compare("IGNORE")==0) {
    csv.ignore_header_info=true;
  // 使用表头时允许查询引用标题列。
  } else if (m_header_info.compare("USE")==0) {
    csv.use_header_info=true;
  }

  // 将语法对象和本轮格式选项绑定给 CSV 引擎。
  m_s3_csv_object.set_csv_query(&s3select_syntax, csv);

  // 注册继续事件、结果发送和下一帧准备回调。
  m_s3_csv_object.set_external_system_functions(fp_s3select_continue,
						fp_s3select_result_format,
						fp_result_header_format,
						fp_debug_mesg);

  // 有语法错误时发送错误事件，不再处理输入。
  if (s3select_syntax.get_error_description().empty() == false) {
    //error-flow (syntax-error)
    m_aws_response_handler.send_error_response(s3select_syntax_error,s3select_syntax.get_error_description().c_str());
    ldpp_dout(this, 10) << "s3-select query: failed to prase the following query {" << query << "}" << dendl;
    ldpp_dout(this, 10) << "s3-select query: syntax-error {" << s3select_syntax.get_error_description() << "}" << dendl;
    return -1;
  } else {
    // 空对象也以有效的空字符串指针调用引擎。
    if (input == nullptr) {
      input = "";
    }
    // 在引擎写结果之前准备记录帧。
    fp_result_header_format(m_aws_response_handler.get_sql_result());
    length_before_processing = m_s3_csv_object.get_return_result_size();
    //query is correct(syntax), processing is starting.
    // 传入当前块和预期处理总字节数，供引擎识别流末尾。
    status = m_s3_csv_object.run_s3select_on_stream(m_aws_response_handler.get_sql_result(), input, input_length, m_object_size_for_processing);
    length_post_processing = m_s3_csv_object.get_return_result_size();
    // CSV 路径以引擎报告的结果大小更新请求统计。
    m_aws_response_handler.update_total_bytes_returned( m_s3_csv_object.get_return_result_size() );

    // 执行失败时发送运行期错误事件并返回负值。
    if (status < 0) {
      //error flow(processing-time)
      m_aws_response_handler.send_error_response(s3select_processTime_error,m_s3_csv_object.get_error_description().data());
      
      ldpp_dout(this, 10) << "s3-select query: failed to process query; {" << m_s3_csv_object.get_error_description() << "}" << dendl;
      return -1;
    }

  }
  if ((length_post_processing-length_before_processing) != 0) {
    ldpp_dout(this, 10) << "s3-select: sql-result-size = " << m_aws_response_handler.get_sql_result().size() << dendl;
  }
  ldpp_dout(this, 10) << "s3-select: complete chunk processing : chunk length = " << input_length << dendl;
  // 客户端启用进度时，在成功处理当前块后发送快照。
  if (enable_progress == true) {
    m_aws_response_handler.init_progress_response();
    m_aws_response_handler.send_progress_response();
  }
  return status;
}

// 启用列式读取支持时按需创建读取器，通过范围回调获取元数据和查询所需数据。
int RGWSelectObj_ObjStore_S3::run_s3select_on_parquet(const char* query)
{
  // 初始状态为成功，启用列式支持后构造异常走记录回调，语法与执行错误走错误事件。
  int status = 0;
#ifdef _ARROW_EXIST
  if (!m_s3_parquet_object.is_set()) {
    //parsing the SQL statement.
    s3select_syntax.parse_query(m_sql_query.c_str());
    parquet_object::csv_definitions parquet;

  m_s3_parquet_object.set_external_system_functions(fp_s3select_continue,
						fp_s3select_result_format,
						fp_result_header_format,
						fp_debug_mesg);

    try {
      //setting the Parquet-reader properties. i.e. the buffer-size for the Parquet-reader
      parquet::ceph::S3select_Config::getInstance().set_s3select_reader_properties(s->cct->_conf->rgw_parquet_buffer_size);
      //at this stage the Parquet-processing requires for the meta-data that reside on Parquet object 
      m_s3_parquet_object.set_parquet_object(std::string("s3object"), &s3select_syntax, &m_rgw_api, parquet);
    } catch(base_s3select_exception& e) {
      ldpp_dout(this, 10) << "S3select: failed upon parquet-reader construction: " << e.what() << dendl;
      fp_result_header_format(m_aws_response_handler.get_sql_result());
      m_aws_response_handler.get_sql_result().append(e.what());
      fp_s3select_result_format(m_aws_response_handler.get_sql_result());
      return -1;
    }
  }
  if (s3select_syntax.get_error_description().empty() == false) {
    //the SQL statement failed the syntax parser
    m_aws_response_handler.send_error_response(s3select_syntax_error, m_s3_parquet_object.get_error_description().c_str());

    ldpp_dout(this, 10) << "s3-select query: failed to prase query; {" << s3select_syntax.get_error_description() << "}" << dendl;
    status = -1;
  } else {
    fp_result_header_format(m_aws_response_handler.get_sql_result());
    //at this stage the Parquet-processing "takes control", it keep calling to s3-range-request according to the SQL statement.
    status = m_s3_parquet_object.run_s3select_on_object(m_aws_response_handler.get_sql_result());
    if (status < 0) {

      m_aws_response_handler.send_error_response(s3select_processTime_error, m_s3_parquet_object.get_error_description().c_str());

      return -1;
    }
  }
#endif
  // 未编入列式读取逻辑时沿用初始零状态。
  return status;
}

// 将当前 JSON 片段送入文档查询引擎并按结果增量决定是否发帧。
int RGWSelectObj_ObjStore_S3::run_s3select_on_json(const char* query, const char* input, size_t input_length)
{
  int status = 0;
  
  // 为 JSON 查询绑定保持连接、发送记录和准备新帧的回调。
  m_s3_json_object.set_external_system_functions(fp_s3select_continue,
						fp_s3select_result_format,
						fp_result_header_format,
						fp_debug_mesg);
  json_object::csv_definitions json;

  // 重置结果串到前导区长度。
  m_aws_response_handler.init_response();

  //the JSON data-type should be(currently) only DOCUMENT
  // 只有文档模式受支持，其他类型直接返回 XML 参数错误。
  if (m_json_datatype.compare("DOCUMENT") != 0) {
    const char* s3select_json_error_msg = "s3-select query: wrong json dataType should use DOCUMENT; ";
    m_aws_response_handler.send_error_response_rgw_formatter(s3select_json_error,
      s3select_json_error_msg);
    ldpp_dout(this, 10) << s3select_json_error_msg << dendl;
    return -EINVAL;
  } 

  //parsing the SQL statement
  // 解析操作中保存的 SQL 表达式。
  s3select_syntax.parse_query(m_sql_query.c_str());
  // 语法错误通过事件流发送并终止本次处理。
  if (s3select_syntax.get_error_description().empty() == false) {
  //SQL statement is wrong(syntax).
    m_aws_response_handler.send_error_response(s3select_syntax_error,
      s3select_syntax.get_error_description().c_str());
    ldpp_dout(this, 10) << "s3-select query: failed to prase query; {" << s3select_syntax.get_error_description() << "}" << dendl;
    return -EINVAL;
  }
    
  //initializing json processor
  // 用已解析语法初始化文档处理器。
  m_s3_json_object.set_json_query(&s3select_syntax, json);

  // 零长度输入也传入有效指针，供结束时刷新内部缓冲区。
  if (input == nullptr) {
    input = "";
  }
  // 附加记录头并记下引擎写入前的长度。
  m_aws_response_handler.init_success_response();
  uint32_t length_before_processing = m_aws_response_handler.get_sql_result().size();
  //query is correct(syntax), processing is starting.
  try {
    // 把当前片段和预计总长度交给流式处理器。
    status = m_s3_json_object.run_s3select_on_stream(m_aws_response_handler.get_sql_result(), input, input_length, m_object_size_for_processing);
  // 引擎抛出的异常转为运行期错误事件。
  } catch(base_s3select_exception& e) {
    ldpp_dout(this, 10) << "S3select: failed to process JSON object: " << e.what() << dendl;
    m_aws_response_handler.get_sql_result().append(e.what());
    m_aws_response_handler.send_error_response(s3select_processTime_error,
	e.what());
    return -EINVAL;
  }
  // 比较执行前后的缓冲区大小，排除先前预置的头。
  uint32_t length_post_processing = m_aws_response_handler.get_sql_result().size();
  // 这里以本轮长度差覆盖返回字节统计，不累加前几轮。
  m_aws_response_handler.update_total_bytes_returned(length_post_processing - length_before_processing);
  // 引擎通过负状态报告的失败同样发送运行期错误。
  if (status < 0) {
    //error flow(processing-time)
    m_aws_response_handler.send_error_response(s3select_processTime_error,
	m_s3_json_object.get_error_description().c_str());
    ldpp_dout(this, 10) << "s3-select query: failed to process query; {" << m_s3_json_object.get_error_description() << "}" << dendl;
    return -EINVAL;
  }

  // 仅结果长度发生变化时才发送记录事件。
  if (length_post_processing-length_before_processing != 0) {
    m_aws_response_handler.send_success_response();
  }
  // 即使本轮没有记录，也可按请求发送进度。
  if (enable_progress == true) {
    m_aws_response_handler.init_progress_response();
    m_aws_response_handler.send_progress_response();
  }

  return status;
}

// 按标签文本提取客户端查询选项，分别保存输入和输出格式。
int RGWSelectObj_ObjStore_S3::handle_aws_cli_parameters(std::string& sql_query)
{
  std::string input_tag{"InputSerialization"};
  std::string output_tag{"OutputSerialization"};
  // 已开始输出事件时不再改动查询参数。
  if (chunk_number !=0) {
    return 0;
  }
#define GT "&gt;"
#define LT "&lt;"
#define APOS "&apos;"

  // 将转义的大于号恢复为表达式比较符。
  if (m_s3select_query.find(GT) != std::string::npos) {
    boost::replace_all(m_s3select_query, GT, ">");
  }
  // 同样还原小于号以供 SQL 解析。
  if (m_s3select_query.find(LT) != std::string::npos) {
    boost::replace_all(m_s3select_query, LT, "<");
  }
  // 还原单引号，保留表达式中的字符串字面量。
  if (m_s3select_query.find(APOS) != std::string::npos) {
    boost::replace_all(m_s3select_query, APOS, "'");
  }
  //AWS cli s3select parameters
  // 按相邻标签文本识别输入类型，CSV 沿用默认路径。
  if (m_s3select_query.find(input_tag+"><CSV") != std::string::npos) {
    ldpp_dout(this, 10) << "s3select: engine is set to process CSV objects" << dendl;
  }
  // 命中 JSON 标记后由文档引擎消费对象块。
  else if (m_s3select_query.find(input_tag+"><JSON") != std::string::npos) {
    m_json_type=true;
    ldpp_dout(this, 10) << "s3select: engine is set to process JSON objects" << dendl;
  // 列式输入走按需范围读取路径。
  } else if (m_s3select_query.find(input_tag+"><Parquet") != std::string::npos) {
    m_parquet_type=true;
    ldpp_dout(this, 10) << "s3select: engine is set to process Parquet objects" << dendl;
  }

  // 从完整请求中提取表达式和进度开关文本。
  extract_by_tag(m_s3select_query, "Expression", sql_query);
  extract_by_tag(m_s3select_query, "Enabled", m_enable_progress);
  // 先截取输入序列化区间，隔离与输出同名的选项。
  size_t _qi = m_s3select_query.find("<" + input_tag + ">", 0);
  size_t _qe = m_s3select_query.find("</" + input_tag + ">", _qi);
  m_s3select_input = m_s3select_query.substr(_qi + input_tag.size() + 2, _qe - (_qi + input_tag.size() + 2));
  // 分别取输入字段边界、引号和记录边界。
  extract_by_tag(m_s3select_input, "FieldDelimiter", m_column_delimiter);
  extract_by_tag(m_s3select_input, "QuoteCharacter", m_quot);
  extract_by_tag(m_s3select_input, "RecordDelimiter", m_row_delimiter);
  // 表头模式供 CSV 使用，类型字段供 JSON 检查。
  extract_by_tag(m_s3select_input, "FileHeaderInfo", m_header_info);
  extract_by_tag(m_s3select_input, "Type", m_json_datatype);
  // 未指定记录分隔符时默认按换行切分。
  if (m_row_delimiter.size()==0) {
    m_row_delimiter='\n';
  // 将客户端传来的换行字符引用还原为实际换行。
  } else if (m_row_delimiter.compare("&#10;") == 0) {
    //presto change
    m_row_delimiter='\n';
  }
  // 取输入引号转义规则与压缩类型。
  extract_by_tag(m_s3select_input, "QuoteEscapeCharacter", m_escape_char);
  extract_by_tag(m_s3select_input, "CompressionType", m_compression_type);
  // 从输出序列化区间独立提取结果格式。
  size_t _qo = m_s3select_query.find("<" + output_tag + ">", 0);
  size_t _qs = m_s3select_query.find("</" + output_tag + ">", _qi);
  m_s3select_output = m_s3select_query.substr(_qo + output_tag.size() + 2, _qs - (_qo + output_tag.size() + 2));
  // 输出分隔符、引号和转义设置只影响结果编码。
  extract_by_tag(m_s3select_output, "FieldDelimiter", output_column_delimiter);
  extract_by_tag(m_s3select_output, "QuoteCharacter", output_quot);
  extract_by_tag(m_s3select_output, "QuoteEscapeCharacter", output_escape_char);
  // 单独读取输出引用策略和记录分隔符。
  extract_by_tag(m_s3select_output, "QuoteFields", output_quote_fields);
  extract_by_tag(m_s3select_output, "RecordDelimiter", output_row_delimiter);
  // 缺省输出也以换行结束每条记录。
  if (output_row_delimiter.size()==0) {
    output_row_delimiter='\n';
  // 输出侧同样识别换行字符引用。
  } else if (output_row_delimiter.compare("&#10;") == 0) {
    //presto change
    output_row_delimiter='\n';
  }
  // 仅接受未指定压缩或显式指定无压缩的请求。
  if (m_compression_type.length()>0 && m_compression_type.compare("NONE") != 0) {
    ldpp_dout(this, 10) << "RGW supports currently only NONE option for compression type" << dendl;
    return -1;
  }
  // 读取扫描的起止字节位置，允许只给出其中一端。
  extract_by_tag(m_s3select_query, "Start", m_start_scan);
  extract_by_tag(m_s3select_query, "End", m_end_scan);
  // 任一端存在就启用范围读取。
  if (m_start_scan.size() || m_end_scan.size()) {
    m_scan_range_ind = true;
    // 未提供起点时保留构造时的零偏移。
    if (m_start_scan.size()) {
      m_start_scan_sz = std::stol(m_start_scan);
    }
    // 终点以十进制整数解析。
    if (m_end_scan.size()) {
      m_end_scan_sz = std::stol(m_end_scan);
    } else {
      // 仅指定起点时以有符号六十四位最大值代替开放终点。
      m_end_scan_sz = std::numeric_limits<std::int64_t>::max();
    } 
  }
  // 仅小写真值启用进度，其他文本均关闭。
  if (m_enable_progress.compare("true")==0) {
    enable_progress = true;
  } else {
    enable_progress = false;
  }
  return 0;
}

// 按字面起止标签提取首段内容，缺少任一标签时返回失败。
int RGWSelectObj_ObjStore_S3::extract_by_tag(std::string input, std::string tag_name, std::string& result)
{
  // 先清空目的字符串，使缺失选项不会沿用旧值。
  result = "";
  // 由开始标签位置计算正文首字节。
  size_t _qs = input.find("<" + tag_name + ">", 0);
  size_t qs_input = _qs + tag_name.size() + 2;
  // 缺少开始标签时不再查找结束位置。
  if (_qs == std::string::npos) {
    return -1;
  }
  // 只从正文之后查找对应结束标签。
  size_t _qe = input.find("</" + tag_name + ">", qs_input);
  // 结束标签缺失时保持空结果。
  if (_qe == std::string::npos) {
    return -1;
  }
  // 复制两标签之间的原始文本，不包含标签本身。
  result = input.substr(qs_input, _qe - qs_input);
  return 0;
}

// 为读取器返回请求状态记录的对象字节数。
size_t RGWSelectObj_ObjStore_S3::get_obj_size()
{
  return s->obj_size;
}

// 将按偏移和长度读取转换为对象范围请求，并复用数据回调收集结果。
int RGWSelectObj_ObjStore_S3::range_request(int64_t ofs, int64_t len, void* buff, optional_yield y)
{
  //purpose: implementation for arrow::ReadAt, this may take several async calls.
  //send_response_date(call_back) accumulate buffer, upon completion control is back to ReadAt.
  // 将起点与字节数转换成两端都包含的 HTTP 范围。
  range_req_str = "bytes=" + std::to_string(ofs) + "-" + std::to_string(ofs+len-1);
  // 用成员字符串维持范围指针的有效期。
  range_str = range_req_str.c_str();
  // 清除上一次解析标志，要求基类重新计算范围。
  range_parsed = false;
  RGWGetObj::parse_range();
  // 每次读取都清空上次拼接的数据并记录本次目标字节数。
  requested_buffer.clear();
  m_request_range = len;
  // 调用对象读取前就按请求长度记账，未等待实际返回量。
  m_aws_response_handler.update_processed_size(len);
  ldout(s->cct, 10) << "S3select: calling execute(async):" << " request-offset :" << ofs << " request-length :" << len << " buffer size : " << requested_buffer.size() << dendl;
  // 复用对象读取流程，数据经虚函数回到本操作。
  RGWGetObj::execute(y);
  // 仅调用者提供目的缓冲区时复制，文本扫描直接由回调消费。
  if (buff) {
    // 按请求长度复制，此处没有重新检查已拼接的实际大小。
    memcpy(buff, requested_buffer.data(), len);
  }
  ldout(s->cct, 10) << "S3select: done waiting, buffer is complete buffer-size:" << requested_buffer.size() << dendl;
  // 返回请求长度，不能单凭该值确认底层读取结果。
  return len;
}

// 依据输入格式选择列式按需读取或文本顺序扫描。
void RGWSelectObj_ObjStore_S3::execute(optional_yield y)
{
  int status = 0;
  // 预留四字节用于检查两种受认可的文件标识。
  char parquet_magic[4];
  static constexpr uint8_t parquet_magic1[4] = {'P', 'A', 'R', '1'};
  static constexpr uint8_t parquet_magicE[4] = {'P', 'A', 'R', 'E'};
  // 先尝试读取参数，此处未用返回值决定是否继续。
  get_params(y);
#ifdef _ARROW_EXIST
  m_rgw_api.m_y = &y;
#endif

  // 首次执行时绑定请求、当前操作和分块响应回调。
  if (!m_aws_response_handler.is_set()) {
    m_aws_response_handler.set(s, this, fp_chunked_transfer_encoding);
  }

  // 配置禁用查询时不再读取目标对象。
  if (s->cct->_conf->rgw_disable_s3select == true)
  {
      std::string error_msg="s3select : is disabled by rgw_disable_s3select configuration parameter";
      ldpp_dout(this, 10) << error_msg << dendl;
      // 直接发送 XML 错误并将操作结果记为无效请求。
      m_aws_response_handler.send_error_response_rgw_formatter(error_msg.data());
      
      op_ret = -ERR_INVALID_REQUEST;
      return;
  }

  // 列式输入先验证文件头，再由查询引擎发起后续范围读取。
  if (m_parquet_type) {
    //parquet processing
    // 从对象起点读取四字节文件标识。
    range_request(0, 4, parquet_magic, y);
    // 两种标识均不匹配时停止，避免将其他格式交给列式读取器。
    if (memcmp(parquet_magic, parquet_magic1, 4) && memcmp(parquet_magic, parquet_magicE, 4)) {
      ldout(s->cct, 10) << s->object->get_name() << " does not contain parquet magic" << dendl;
      op_ret = -ERR_INVALID_REQUEST;
      return;
    }
    // 在交出读取控制前解析 SQL。
    s3select_syntax.parse_query(m_sql_query.c_str());
    //the run_s3select_on_parquet() calling the s3select-query-engine, that read and process the parquet object with RGW::range_request, 
    //upon query-engine finish the processing, the control is back to execute()
    //the parquet-reader indicates the end of the parquet object.
    // 返回时引擎已经结束本次按需范围读取。
    status = run_s3select_on_parquet(m_sql_query.c_str());
    // 非零状态标记请求失败，跳过成功结束事件。
    if (status) {
      ldout(s->cct, 10) << "S3select: failed to process query <" << m_sql_query << "> on object " << s->object->get_name() << dendl;
      op_ret = -ERR_INVALID_REQUEST;
    } else {
      //status per amount of processed data
#ifdef _ARROW_EXIST
      m_aws_response_handler.update_total_bytes_returned(m_s3_parquet_object.get_return_result_size());
#endif
      // 正常完成先发送最终统计，再发结束事件。
      m_aws_response_handler.init_stats_response();
      m_aws_response_handler.send_stats_response();
      m_aws_response_handler.init_end_response();
      ldpp_dout(this, 10) << "s3select : reached the end of parquet query request : aws_response_handler.get_processed_size() " 
      << m_aws_response_handler.get_processed_size()
      << "m_object_size_for_processing : " << m_object_size_for_processing << dendl;
       
      ldout(s->cct, 10) << "S3select: complete parquet query with success " << dendl;
    }
    } else { 
	//CSV or JSON processing
	// 文本扫描根据是否指定范围选择局部或完整对象读取。
	if (m_scan_range_ind) {

	  // 请求跨度按终点减起点计算，未额外加一。
	  m_requested_range = (m_end_scan_sz - m_start_scan_sz);
	    
	  // Trino 分片可能结束在行中，需要向后多读一段。
	  if (m_is_trino_request){
	  // fetch more than requested(m_scan_offset), that additional bytes are scanned for end of row, 
	  // thus the additional length will be processed, and no broken row for Trino.
	  // assumption: row is smaller than m_scan_offset. (a different approach is to request for additional range)
	    // 多取预留字节用于寻找行尾，空目的指针表示由回调处理。
	    range_request(m_start_scan_sz, m_requested_range + m_scan_offset, nullptr, y);
	  } else {
	    // 其他客户端只请求计算出的跨度。
	    range_request(m_start_scan_sz, m_requested_range, nullptr, y);
	  }

	} else {
	  // 未指定范围时沿用基类的完整对象读取流程。
	  RGWGetObj::execute(y);
	}
  }//if (m_parquet_type)
}

// 将多个读取回调中的字节拼接到列式读取器等待的缓冲区。
int RGWSelectObj_ObjStore_S3::parquet_processing(bufferlist& bl, off_t ofs, off_t len)
{//purpose: to process the returned buffer from range-request, and to send it to the Parquet-reader.
 //range_request() is called by arrow::ReadAt, and upon request completion the control is back to RGWSelectObj_ObjStore_S3::execute()
    // 首次数据回调可能已经启动分块响应。
    fp_chunked_transfer_encoding();
    size_t append_in_callback = 0;
    int part_no = 1;
    //concat the requested buffer
    // 遍历本次返回的底层片段，将数据追加到跨回调缓冲区。
    for (auto& it : bl.buffers()) {
      // 零长度片段在此仅记录，不会跳过后面的追加。
      if (it.length() == 0) {
        ldout(s->cct, 10) << "S3select: get zero-buffer while appending request-buffer " << dendl;
      }
      append_in_callback += it.length();
      ldout(s->cct, 10) << "S3select: part " << part_no++ << " it.length() = " << it.length() << dendl;
      // 每段都沿用调用方给出的偏移和长度。
      requested_buffer.append(&(it)[0]+ofs, len);
    }
    ldout(s->cct, 10) << "S3select:append_in_callback = " << append_in_callback << dendl;
    // 未达到请求字节数时保留已有数据，返回零允许后续回调。
    if (requested_buffer.size() < m_request_range) {
      ldout(s->cct, 10) << "S3select: need another round buffer-size: " << requested_buffer.size() << " request range length:" << m_request_range << dendl;
      return 0;
    } else {//buffer is complete
      ldout(s->cct, 10) << "S3select: buffer is complete " << requested_buffer.size() << " request range length:" << m_request_range << dendl;
      // 达到目标后清除等待长度，拼接结果仍留给范围读取函数。
      m_request_range = 0;
    }
    return 0;
}

// 根据扫描边界调整 Trino 当前片段的起点和长度。
void RGWSelectObj_ObjStore_S3::shape_chunk_per_trino_requests(const char* it_cp, off_t& ofs, off_t& len)
{
//in case it is a scan range request and sent by Trino client.
//this routine chops the start/end of chunks.
//the purpose is to return "perfect" results, with no broken or missing lines.

  off_t new_offset = 0;
  // 只有范围扫描需要处理跨分片的半行。
  if (m_scan_range_ind){//only upon range-scan
  int64_t sc=0;
  int64_t start =0;
  // 边界查找只比较行分隔符的首字节。
  const char* row_delimiter = m_row_delimiter.c_str();
   
    ldpp_dout(this, 10) << "s3select query: per Trino request the first and last chunk should modified." << dendl;

    //chop the head of the first chunk and only upon the slice does not include the head of the object.
    // 起点非零且已处理计数为零时才尝试跳过首行残片。
    if (m_start_scan_sz && (m_aws_response_handler.get_processed_size()==0)){
      char* p = const_cast<char*>(it_cp+ofs);
      // 从当前偏移向后寻找第一个记录分隔符。
      while(strncmp(row_delimiter,p,1) && (p - (it_cp+ofs)) < len)p++;
      // 找到后将分隔符自身也算入应跳过的字节数。
      if (!strncmp(row_delimiter,p,1)){
	new_offset += (p - (it_cp+ofs))+1;
      } 
    }

    //RR : end of the range-request. the original request sent by Trino client
    //RD : row-delimiter
    //[ ... ] : chunk boundaries 

    //chop the end of the last chunk for this request
    //if it's the last chunk, search for first row-delimiter for the following different use-cases
    // 已处理量加当前长度达到请求跨度时才定位尾行。
    if ((m_aws_response_handler.get_processed_size()+len) >= m_requested_range){ 
    //had pass the requested range, start to search for first delimiter
      // 先前计数已超过跨度时从当前片段开头寻找行尾。
      if (m_aws_response_handler.get_processed_size()>m_requested_range){
	//the previous chunk contain the complete request(all data) and an extra bytes.
	//thus, search for the first row-delimiter
	//[:previous (RR) ... ][:current (RD) ]
	start = 0;
      // 已有处理量但尚未越过终点时换算为片段内位置。
      } else if (m_aws_response_handler.get_processed_size()){
	//the *current* chunk contain the complete request in the middle of the chunk. 
	//thus, search for the first row-delimiter after the complete request position
	//[:current (RR) .... (RD) ]
	start = m_requested_range -  m_aws_response_handler.get_processed_size();
      } else {
	//the current chunk is the first chunk and it contains complete request
	//[:current:first-chunk (RR) .... (RD) ]
	// 首片就覆盖整个请求时直接以请求跨度作为搜索起点。
	start = m_requested_range;
      }

      // 从选定位置逐字节找第一个行分隔符。
      for(sc=start;sc<len;sc++)//assumption : row-delimiter must exist or its end ebject
      {
	char* p = const_cast<char*>(it_cp) + ofs + sc;
	// 命中行尾即截断本片段并保留分隔符。
	if (!strncmp(row_delimiter,p,1)){
	      ldout(s->cct, 10) << "S3select: found row-delimiter on " << sc << " get_processed_size = " << m_aws_response_handler.get_processed_size() <<  dendl;
	      len = sc + 1;//+1 is for delimiter.  TODO what about m_object_size_for_processing (to update according to len)
	      //the end of row exist in current chunk.
	      //thus, the next chunk should be skipped
	      // 标记后续 CSV 回调直接返回，避免重复处理边界之后的数据。
	      m_skip_next_chunk = true; 
	      break;
	}
      }
    }
    // 将首行裁剪量加到原始字节偏移。
    ofs += new_offset;
  }

  ldout(s->cct, 10) << "S3select: shape_chunk_per_trino_requests:update progress len = " << len << dendl;
  // 从有效长度中扣除已跳过的首行字节。
  len -= new_offset;
}

// 逐段驱动 CSV 查询，达到对象终点或行数上限后发出结束事件。
int RGWSelectObj_ObjStore_S3::csv_processing(bufferlist& bl, off_t ofs, off_t len)
{
  int status = 0;
  // 已在 Trino 边界找到行尾时跳过本次回调。
  if (m_skip_next_chunk == true){
    return status;
  } 

  // 对象或预期长度为空时仍执行一次空输入查询。
  if (s->obj_size == 0 || m_object_size_for_processing == 0) {
    status = run_s3select_on_csv(m_sql_query.c_str(), nullptr, 0);
    // 空输入执行失败也按无效参数返回。
    if (status<0){
      return -EINVAL;
    }
  } else {
    auto bl_len = bl.get_num_buffers();
    int buff_no=0;
    // 逐个处理底层缓冲片段，遇到查询上限可提前退出。
    for(auto& it : bl.buffers()) {
      ldpp_dout(this, 10) << "s3select :processing segment " << buff_no << " out of " << bl_len << " off " << ofs
                          << " len " << len << " obj-size " << m_object_size_for_processing << dendl;
      // 空片段或零长度回调不送入引擎。
      if (it.length() == 0 || len == 0) {
        ldpp_dout(this, 10) << "s3select :it->_len is zero. segment " << buff_no << " out of " << bl_len
                            <<  " obj-size " << m_object_size_for_processing << dendl;
        continue;
      }


      // 偏移超过当前片段长度时重置到片段开头。
      if (ofs > it.length()){
      //safety check
	ldpp_dout(this, 10) << "offset and length may cause invalid read: ofs = " << ofs << " len = " << len << " it.length() = " << it.length() << dendl;
	ofs = 0;
      }

    // 只有识别为 Trino 的请求才调用边界调整。
    if (m_is_trino_request){
      //TODO replace len with it.length() ? ; test Trino flow with compressed objects.
      //is it possible to send get-by-ranges? in parallel?
      shape_chunk_per_trino_requests(&(it)[0], ofs, len); 
    }

    ldpp_dout(this, 10) << "s3select: chunk:  ofs = " << ofs << " len = " << len << " it.length() = " << it.length() << " m_object_size_for_processing = " << m_object_size_for_processing << dendl;
    
    // 这里按整段长度累计输入量，未采用调整后的长度。
    m_aws_response_handler.update_processed_size(it.length());//NOTE : to run analysis to validate len is aligned with m_processed_bytes
    // 起点加上偏移，但传给引擎的字节数仍是整段长度。
    status = run_s3select_on_csv(m_sql_query.c_str(), &(it)[0] + ofs, it.length());
    // 查询失败立即向对象读取回调返回参数错误。
    if (status<0) {
	  return -EINVAL;
    }
    // 达到 SQL 行数上限后不再处理本批剩余片段。
    if (m_s3_csv_object.is_sql_limit_reached()) {
	  break;
    }
    buff_no++;
  }//for
  }//else

  ldpp_dout(this, 10) << "s3select : m_aws_response_handler.get_processed_size() " << m_aws_response_handler.get_processed_size() 
  << " m_object_size_for_processing " << uint64_t(m_object_size_for_processing) << dendl;

  // 累计字节达到或超过预计长度，或已满足行数限制时收尾。
  if (m_aws_response_handler.get_processed_size() >= uint64_t(m_object_size_for_processing) || m_s3_csv_object.is_sql_limit_reached()) {
    // 成功时先输出统计再发送流结束事件。
    if (status >=0) {
      m_aws_response_handler.init_stats_response();
      m_aws_response_handler.send_stats_response();
      m_aws_response_handler.init_end_response();
      ldpp_dout(this, 10) << "s3select : reached the end of query request : aws_response_handler.get_processed_size() " << m_aws_response_handler.get_processed_size()
      << "m_object_size_for_processing : " << m_object_size_for_processing << dendl;
    }
    // 行数已足够时还需通知上游停止继续读取。
    if (m_s3_csv_object.is_sql_limit_reached()) {
    //stop fetching chunks
    ldpp_dout(this, 10) << "s3select : reached the limit :" << m_aws_response_handler.get_processed_size()  << dendl;
    // 此负值用于中断取数，此前已发送成功结束事件。
    status = -ENOENT;
    }
  }

  return status;
}

// 按 JSON 文档流处理片段，在完成时额外刷新引擎缓存。
int RGWSelectObj_ObjStore_S3::json_processing(bufferlist& bl, off_t ofs, off_t len)
{
  int status = 0;
  
  // 空对象也要执行查询，使聚合表达式有机会生成结果。
  if (s->obj_size == 0 || m_object_size_for_processing == 0) {
    //in case of empty object the s3select-function returns a correct "empty" result(for aggregation and non-aggregation queries).
    status = run_s3select_on_json(m_sql_query.c_str(), nullptr, 0);
    // 空输入失败时不再发送正常结束帧。
    if (status<0)
      return -EINVAL;
  } else {
    //loop on buffer-list(chunks)
    auto bl_len = bl.get_num_buffers();
    int i=0;
    // 依次向同一文档处理器提交本批各片段。
    for(auto& it : bl.buffers()) {
      ldpp_dout(this, 10) << "processing segment " << i << " out of " << bl_len << " off " << ofs
                          << " len " << len << " obj-size " << m_object_size_for_processing << dendl;
      //skipping the empty chunks
      // 当前回调长度为零时跳过该段。
      if (len == 0) {
        ldpp_dout(this, 10) << "s3select:it->_len is zero. segment " << i << " out of " << bl_len
                            <<  " obj-size " << m_object_size_for_processing << dendl;
        continue;
      }

      // 偏移加长度超出片段时改为从头处理整段。
      if ((ofs + len) > it.length()){
	ldpp_dout(this, 10) << "s3select: offset and length may cause invalid read: ofs = " << ofs << " len = " << len << " it.length() = " << it.length() << dendl;
	ofs = 0;
	len = it.length();
      }

      // 按调整后的长度更新处理计数，再将同一范围交给引擎。
      m_aws_response_handler.update_processed_size(len);
      status = run_s3select_on_json(m_sql_query.c_str(), &(it)[0] + ofs, len);
      // 执行失败时保留参数错误并停止遍历。
      if (status<0) {
	status = -EINVAL;
        break;
      }
      // 已达查询行数上限时提前退出本批。
      if (m_s3_json_object.is_sql_limit_reached()) {
	break;
      }
      i++;
    }//for
  }//else

  // 仅处理成功时检查收尾条件，累计字节恰好等于目标长度或达到行数限制即可收尾。
  if (status>=0 && (m_aws_response_handler.get_processed_size() == uint64_t(m_object_size_for_processing) || m_s3_json_object.is_sql_limit_reached())) {
    //flush the internal JSON buffer(upon last chunk)
    // 再送一次空输入，促使引擎输出尚留在缓存中的结果。
    status = run_s3select_on_json(m_sql_query.c_str(), nullptr, 0);
    // 最后一次刷新失败时不发送正常结束标志。
    if (status<0) {
      return -EINVAL;
    }
    // 刷新成功后依次发送统计和结束事件。
    if (status >=0) {
      m_aws_response_handler.init_stats_response();
      m_aws_response_handler.send_stats_response();
      m_aws_response_handler.init_end_response();
    }
    // 若是行数限制触发结束，以负值阻止对象继续取数。
    if (m_s3_json_object.is_sql_limit_reached()){
      //stop fetching chunks
      status = -ENOENT;
      ldpp_dout(this, 10) << "s3select : reached the limit :" << m_aws_response_handler.get_processed_size()  << dendl;
    }
  }
  return status;
}

// 接收普通对象读取回调，将数据送往对应格式的查询路径。
int RGWSelectObj_ObjStore_S3::send_response_data(bufferlist& bl, off_t ofs, off_t len)
{

  // 完整扫描以请求状态中的对象字节数作为完成阈值。
  if (m_scan_range_ind == false){
    m_object_size_for_processing = s->obj_size;
  }
  // 范围扫描单独计算本次预期处理量。
  if (m_scan_range_ind == true){
      // 终点显式为负一时替换成对象长度。
      if (m_end_scan_sz == -1){
       	m_end_scan_sz = s->obj_size;
      }
      // 比较的是请求跨度与对象全长，跨度过大时取对象全长。
      if (static_cast<uint64_t>((m_end_scan_sz - m_start_scan_sz))>s->obj_size){ //in the case user provides range bigger than object-size
	m_object_size_for_processing = s->obj_size;
      } else {
	// 否则直接用终点减起点作为处理阈值。
	m_object_size_for_processing = m_end_scan_sz - m_start_scan_sz;
      }
  }
  // 尚未绑定响应处理器时补上请求和分块回调。
  if (!m_aws_response_handler.is_set()) {
    m_aws_response_handler.set(s, this, fp_chunked_transfer_encoding);
  }
  // 忽略非空对象的零长度回调，包括基类出错时转入的空回调，空对象仍需查询。
  if (len == 0 && s->obj_size != 0) {
    return 0;
  }
  // 列式读取只拼接范围数据，查询控制权留给读取器。
  if (m_parquet_type) {//bufferlist sendback upon range-request
    return parquet_processing(bl,ofs,len);
  }
  // 文档输入由 JSON 处理器决定刷新和结束时机。
  if (m_json_type) {
    return json_processing(bl,ofs,len);
  }
  // 未选中其他格式时按 CSV 输入处理。
  return csv_processing(bl,ofs,len);
}

