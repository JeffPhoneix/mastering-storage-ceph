// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

//
#pragma once

#include <errno.h>
#include <array>
#include <string.h>
#include <string_view>

#include "common/ceph_crypto.h"
#include "common/split.h"
#include "common/Formatter.h"
#include "common/utf8.h"
#include "common/ceph_json.h"
#include "common/safe_io.h"
#include "common/errno.h"
#include "auth/Crypto.h"
#include <boost/algorithm/string.hpp>
#include <boost/algorithm/string/replace.hpp>
#include <boost/tokenizer.hpp>
#define BOOST_BIND_GLOBAL_PLACEHOLDERS
#ifdef HAVE_WARN_IMPLICIT_CONST_INT_FLOAT_CONVERSION
#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wimplicit-const-int-float-conversion"
#endif
#ifdef HAVE_WARN_IMPLICIT_CONST_INT_FLOAT_CONVERSION
#pragma clang diagnostic pop
#endif
#undef BOOST_BIND_GLOBAL_PLACEHOLDERS

#include <liboath/oath.h>


#pragma GCC diagnostic push
#pragma clang diagnostic push
#pragma GCC diagnostic ignored "-Wdeprecated"
#if defined(__GNUC__) && !defined(__clang__)
// Clang generates a warning due to this (-Wunknown-warning-option)
#pragma GCC diagnostic ignored "-Wstringop-truncation"
#endif
#pragma clang diagnostic ignored "-Wdeprecated"
#include <s3select/include/s3select.h>
#pragma GCC diagnostic pop
#pragma clang diagnostic pop

#include "rgw_rest_s3.h"
#include "rgw_s3select.h"

// 将同一请求的查询结果、进度和错误封装为 AWS 事件帧，通过请求的格式化器逐帧写出。
class aws_response_handler
{

private:
  // 引擎直接在预留的前导区和 Records 头后追加结果，进度和统计帧也复用这块空间。
  std::string sql_result;//SQL result buffer
  // 插发 Cont 时单独组帧，保留引擎尚未发出的记录。
  std::string continue_result;//CONT-MESG buffer
  // 错误详情放在帧头中，这里暂存带前导区和校验码的完整错误帧。
  std::string error_result;//SQL error buffer
  // 借用当前请求的格式化器、事务标识和用量统计，生命周期由请求侧管理。
  req_state* s;
  // 保存最近构造的非 Records 帧头字节数，不含固定前导区。
  uint32_t header_size;
  // the parameters are according to CRC-32 algorithm and its aligned with AWS-cli checksum
  // 每帧分别重置并计算前八字节的校验码和追加尾码前的整帧校验码。
  boost::crc_optimal<32, 0x04C11DB7, 0xFFFFFFFF, 0xFFFFFFFF, true, true> crc32;
  // 借用当前操作，发送 HTTP 400 时传给 end_header 完成响应头。
  RGWOp* m_rgwop;
  // 主缓冲只拼接可变长事件头，随后复制到相应帧中。
  std::string m_buff_header_;//response buffer
  // 插发 Cont 时在此拼头，避免清空主缓冲。
  std::string m_buff_continue;//response buffer
  //m_buff_ptr : a switch between m_buff_header_ and m_buff_continue
  // 指向当前选中的成员字符串，首次取用时默认选主缓冲。
  std::string* m_buff_ptr=nullptr;
  // 记录最近一次上报的结果字节数，更新时直接覆盖旧值。
  uint64_t total_bytes_returned;
  // 累加上报的输入字节数，范围读在发起读取前就计入请求长度。
  uint64_t processed_size;
  // 单独保存 Records 头的字节数，插发 Cont 改写 header_size 后仍可封装原记录。
  uint32_t m_success_header_size;


  // 枚举序号直接索引 header_name_str，调整顺序时须同步名称表。
  enum class header_name_En {
    // 指明正常事件属于记录、进度、统计还是其他事件。
    EVENT_TYPE,
    // 标明负载是二进制记录还是 XML。
    CONTENT_TYPE,
    // 区分普通事件帧和错误帧。
    MESSAGE_TYPE,
    // 给出事件流协议中的错误码。
    ERROR_CODE,
    // 携带具体错误类别、引擎说明和请求事务标识。
    ERROR_MESSAGE
  };

  // 枚举序号与 header_value_str 一一对应，组帧时取表中的字符串写入协议头。
  enum class header_value_En {
    // 标识一批查询结果，后面还可继续返回记录。
    RECORDS,
    // Records 负载按字节流传输。
    OCTET_STREAM,
    // 正常事件共用这个消息类型。
    EVENT,
    // 表示查询仍在进行，帧中不携带查询结果。
    CONT,
    // 按请求选项报告中间用量。
    PROGRESS,
    // 通知客户端正常事件流已经结束。
    END,
    // Progress 和 Stats 的负载使用 XML。
    XML,
    // 在 End 前报告本次查询的统计值。
    STATS,
    // 各类引擎错误共用固定的协议错误码。
    ENGINE_ERROR,
    // 让接收方按错误消息解析后续信息。
    ERROR_TYPE
  };

  // 保留记录包装的起始标签，当前初始化 Records 时未追加它。
  const char* PAYLOAD_LINE= "\n<Payload>\n<Records>\n<Payload>\n";
  // 启用 PAYLOAD_TAG 时在计算记录帧长度前追加结束标签。
  const char* END_PAYLOAD_LINE= "\n</Payload></Records></Payload>";
  // 按名称枚举取带冒号的协议字段名。
  const char* header_name_str[5] =  {":event-type", ":content-type", ":message-type", ":error-code", ":error-message"};
  // 按值枚举取区分大小写的事件名、内容类型和错误标识。
  const char* header_value_str[10] = {"Records", "application/octet-stream", "event", "Cont", "Progress", "End", "text/xml", "Stats", "s3select-engine-error", "error"};
  // 帧首预留两个四字节长度和一个四字节前导校验码，尾部校验码另计。
  static constexpr size_t header_crc_size = 12;

  // 按名称长度、名称、字符串类型、网络序值长度和值的顺序追加一个头字段。
  void push_header(const char* header_name, const char* header_value);

  // 在指定字符串中回填总长、头长和前导校验码，再追加整帧校验码并返回总字节数。
  int create_message(u_int32_t header_len,std::string*);
  // 发帧前调用操作提供的回调，由它决定是否首次写出分块传输响应头。
  std::function<void(void)> m_fp_chunk_encoding;

public:
  // 直接绑定请求和操作并清零用量，此构造函数尚未安装发帧回调。
  aws_response_handler(req_state* ps, RGWOp* rgwop) : s(ps), m_rgwop(rgwop), total_bytes_returned{0}, processed_size{0}
  {}

  // 随查询操作默认构造，等请求上下文可用后再调用 set。
  aws_response_handler() : s(nullptr), m_rgwop(nullptr), total_bytes_returned{0}, processed_size{0}
  {}

  // 只检查两个借用指针，不能据此判断分块回调是否已安装。
  bool is_set()
  {
    // 请求或操作任一缺失时，调用方还需绑定上下文。
    if(s==nullptr || m_rgwop == nullptr){
      return false;
    } 
    return true;
  }

  // 查询执行和数据回调入口都可补齐绑定，已有用量计数保持不变。
  void set(req_state* ps, RGWOp* rgwop, std::function<void(void)>& fp_chunk_encoding)
  {
    // 后续用量和回包都归入这次请求。
    s = ps;
    // 保存发出错误响应头所需的操作指针。
    m_rgwop = rgwop;
    // 复制回调对象，回调捕获的查询操作须在发帧期间有效。
    m_fp_chunk_encoding = fp_chunk_encoding;
  }

  // 返回帧缓冲的可写引用，供查询引擎直接追加结果。
  std::string& get_sql_result();

  // 读取累计处理字节数，供范围裁剪、结束判断及用量报告使用。
  uint64_t get_processed_size();

  // 按增量累加处理字节数，并同步到请求的 s3select_usage。
  void update_processed_size(uint64_t value);

  // 读取最近记录的输出字节数，填入 BytesReturned。
  uint64_t get_total_bytes_returned();

  // 用传入值覆盖输出计数并同步到请求，CSV 传引擎计数，JSON 传本轮长度差。
  void update_total_bytes_returned(uint64_t value);

  // 追加 Records 事件名、二进制内容类型和消息类型，返回当前头缓冲字节数。
  int create_header_records();

  // 追加无负载的 Cont 事件头，返回拼接后的头长。
  int create_header_continuation();

  // 追加 Progress 事件头并声明 XML 负载，返回头长。
  int create_header_progress();

  // 追加 Stats 事件头并声明 XML 负载，返回头长。
  int create_header_stats();

  // 追加无负载的 End 事件头，返回头长。
  int create_header_end();

  // 把传入说明与固定引擎错误码写入错误头，返回头长。
  int create_error_header_records(const char* error_message);

  // 将主结果串调整到前导区长度，丢弃上一帧的头、负载和尾码。
  void init_response();

  // 在预留区后追加 Records 头并记住头长，接下来由引擎写负载。
  void init_success_response();

  // 切到独立缓冲组装并刷出 Cont 帧，清理后切回主缓冲。
  void send_continuation_response();

  // 重置主结果串并写入 Progress 头，等待填入用量快照。
  void init_progress_response();

  // 直接封装并刷出 End 帧，调用方无需再调用发送函数。
  void init_end_response();

  // 重置主结果串并写入 Stats 头，供最终统计使用。
  void init_stats_response();

  // 将错误类别、说明和事务标识拼入错误消息头，按事件流格式刷出。
  void send_error_response(const char* error_code,
                           const char* error_message);

  // 使用单独保存的 Records 头长封帧，刷出后重置请求格式化器。
  void send_success_response();

  // 追加进度 XML 并刷出，扫描量和处理量都取当前处理字节数。
  void send_progress_response();

  // 追加统计 XML 并刷出，成功路径随后还要发送 End。
  void send_stats_response();

  // 功能禁用或 JSON 类型不符时直接写 HTTP 400 和 XML 错误体。
  void send_error_response_rgw_formatter(const char* error_code,
                           const char* error_message);

  // 返回当前头缓冲的借用指针，切换缓冲不会转移字符串所有权。
  std::string* get_buffer()
  {
    // 首次组头前尚未显式选择缓冲，默认在主缓冲中追加。
    if(!m_buff_ptr) set_main_buffer();
    return m_buff_ptr;
  }

  // 让接下来的头字段写入 Cont 专用缓冲。
  void set_continue_buffer()
  {
    m_buff_ptr = &m_buff_continue;
  }

  // 插发结束后恢复主缓冲，供下一次组头使用。
  void set_main_buffer()
  {
    m_buff_ptr = &m_buff_header_;
  }

}; //end class aws_response_handler

// 对象 POST 在命中 select-type 时创建此操作，沿用对象读取权限检查并接管读回的数据。
class RGWSelectObj_ObjStore_S3 : public RGWGetObj_ObjStore_S3
{

private:
  // 解析 Expression 中的 SQL，供各格式的查询引擎引用并检查语法错误。
  s3selectEngine::s3select s3select_syntax;
  // 缓存请求体并原地还原部分 XML 实体，非空时后续 get_params 直接返回。
  std::string m_s3select_query;
  // 单独截取输入序列化段，避免与输出段的同名分隔符混用。
  std::string m_s3select_input;
  // 从输出序列化段提取结果记录的格式选项。
  std::string m_s3select_output;
  // 跨数据回调保留 CSV 查询状态，供检查返回大小和 SQL 行数上限。
  s3selectEngine::csv_object m_s3_csv_object;
  // 启用 Arrow 时由 Parquet 引擎按需发起范围读，读取元数据和查询所需的数据。
#ifdef _ARROW_EXIST
  s3selectEngine::parquet_object m_s3_parquet_object;
#endif
  // 保留 JSON 流解析状态，结束时还需用空输入刷新内部缓冲。
  s3selectEngine::json_object m_s3_json_object;
  // 非空时用首字节覆盖 CSV 输入字段分隔符。
  std::string m_column_delimiter;
  // 非空时取首字节作为输入字段的引号。
  std::string m_quot;
  // 缺省或值为换行字符实体时改用换行符，Trino 裁剪也按首字节找行尾。
  std::string m_row_delimiter;
  // 非空时仅接受 NONE，其他压缩类型使参数解析返回负值。
  std::string m_compression_type;
  // 输入引号转义符非空时只向 CSV 引擎传首字节。
  std::string m_escape_char;
  // IGNORE 跳过表头，USE 使用表头，其余值保留引擎默认设置。
  std::string m_header_info;
  // 从 Expression 标签取出的 SQL 文本，与完整请求体分开保存。
  std::string m_sql_query;
  // 保留 Enabled 标签原文，仅小写 true 开启进度事件。
  std::string m_enable_progress;
  // 指定结果列间的分隔符，非空时使用首字节。
  std::string output_column_delimiter;
  // 指定输出字段的引号，非空时使用首字节。
  std::string output_quot;
  // 指定结果中引号的转义字符，非空时使用首字节。
  std::string output_escape_char;
  // ALWAYS 和 ASNEEDED 分别对应始终加引号和按需加引号。
  std::string output_quote_fields;
  // 结果行分隔符缺省或写成换行字符实体时均转成换行符。
  std::string output_row_delimiter;
  // 保留 Start 文本以区分未提供和显式指定零。
  std::string m_start_scan;
  // 保留 End 文本，缺失时由范围解析分支补上界。
  std::string m_end_scan;
  // Start 或 End 任一非空就为 CSV 或 JSON 走范围读取。
  bool m_scan_range_ind;
  // 扫描起点的字节偏移，未提供 Start 时沿用初值零。
  int64_t m_start_scan_sz;
  // 实现用终点减起点求长度，仅指定 Start 时终点取有符号六十四位整数最大值。
  int64_t m_end_scan_sz;
  // 数据回调按对象大小或受对象大小限制的范围长度设置处理目标，单位为字节。
  int64_t m_object_size_for_processing;
  // 同一操作的各次读取共享事件帧缓冲、请求绑定和用量计数。
  aws_response_handler m_aws_response_handler;
  // 控制 CSV 和 JSON 成功处理后是否追加 Progress 事件。
  bool enable_progress;

  //parquet request
  // 识别到 Parquet 输入后先读四字节文件标识，数据回调改为拼接范围结果。
  bool m_parquet_type;
  //json request
  // 保存输入 Type 标签，JSON 引擎入口只接受 DOCUMENT。
  std::string m_json_datatype;
  // 识别到 JSON 输入时选择文档解析路径，否则非 Parquet 数据按 CSV 处理。
  bool m_json_type;
  // 启用 Arrow 时通过适配器提供对象大小、范围读回调和本次执行的让出上下文。
#ifdef _ARROW_EXIST
  s3selectEngine::rgw_s3select_api m_rgw_api;
#endif
  //a request for range may satisfy by several calls to send_response_date;
  // 本次范围读请求的字节数，Parquet 回调拼够后清零。
  size_t m_request_range;
  // 按回调顺序拼接 Parquet 数据，每次发起新范围读前清空。
  std::string requested_buffer;
  // 持有字节范围字符串，供基类 range_str 借用其字符地址。
  std::string range_req_str;
  // 引擎开始一批结果前调用，预留前导区并写入 Records 头。
  std::function<int(std::string&)> fp_result_header_format;
  // 引擎要求输出时封装并刷出响应处理器中的记录。
  std::function<int(std::string&)> fp_s3select_result_format;
  // 引擎通过此回调插发 Cont，保留正在构造的记录帧。
  std::function<int(std::string&)> fp_s3select_continue;
  std::function<void(const char*)> fp_debug_mesg;
  // 首次调用时按 op_ret 确定 HTTP 状态并启用分块传输，之后只递增计数。
  std::function<void(void)> fp_chunked_transfer_encoding;
  // 当前实现未使用此成员，Records 头长由响应处理器单独保存。
  int m_header_size;

  // 查询执行失败时写入事件流错误说明的类别。
  const char* s3select_processTime_error = "ProcessingTimeError";
  // SQL 语法解析失败时写入事件流错误说明的类别。
  const char* s3select_syntax_error = "UnsupportedSyntax";
  // JSON 类型不受支持时写入 HTTP 400 错误体的 Code。
  const char* s3select_json_error = "InvalidJsonType";

public:
  // 从零开始记录分块回调调用次数，Parquet 数据回调也会递增它。
  unsigned int chunk_number;
  // 扫描终点减起点所得的原始请求字节数，不含为 Trino 多读的部分。
  size_t m_requested_range;
  // Trino 范围读额外请求的字节数，默认多读 1024 字节以寻找行尾。
  size_t m_scan_offset;
  // 找到越过请求边界的行尾后置位，后续 CSV 回调直接返回。
  bool m_skip_next_chunk;
  // User-Agent 含 Trino 时标记请求，范围扫描才会多读并尝试调整 CSV 行边界。
  bool m_is_trino_request;

  // 启用对象数据读取，初始化扫描状态并绑定读取、组帧和分块回调。
  RGWSelectObj_ObjStore_S3();
  // 析构时由成员自行释放引擎和缓冲，借用的请求上下文由外部管理。
  virtual ~RGWSelectObj_ObjStore_S3();

  // 接收对象读取回调的偏移和长度，非空对象的零长度回调直接返回，其余按输入格式分派。
  virtual int send_response_data(bufferlist& bl, off_t ofs, off_t len) override;

  // 首次最多读取 4096 字节请求体，提取查询选项后再解析通用 S3 读参数。
  virtual int get_params(optional_yield y) override;

  // 此处调用 get_params 后未检查返回值，参数解析失败未必会中止执行。
  // 绑定回包上下文并检查禁用配置，再按格式选择 Parquet 按需读取、范围读或整对象读。
  virtual void execute(optional_yield) override;

private:

  // 处理量达到或超过目标或命中 LIMIT 时发送统计和结束帧，命中 LIMIT 后返回 -ENOENT 停止取数。
  int csv_processing(bufferlist& bl, off_t ofs, off_t len);

  // 将分次读回的数据追加到范围缓冲，未凑够请求长度时返回零等待后续回调。
  int parquet_processing(bufferlist& bl, off_t ofs, off_t len);

  // 处理量恰好等于目标或命中 LIMIT 时用空输入刷新 JSON，成功后发送 Stats 和 End，命中 LIMIT 时再返回 -ENOENT。
  int json_processing(bufferlist& bl, off_t ofs, off_t len);

  // 将输入字节交给 CSV 引擎，语法或执行错误发送错误帧并返回负值。
  int run_s3select_on_csv(const char* query, const char* input, size_t input_length);

  // 启用 Arrow 时由引擎驱动范围读，初始化异常文本经记录回调发出并返回负值。
  int run_s3select_on_parquet(const char* query);

  // 校验 DOCUMENT 类型后执行流式查询，有新增结果时发记录帧，失败返回 -EINVAL。
  int run_s3select_on_json(const char* query, const char* input, size_t input_length);

  // 提取首对匹配标签间的文本，缺少任一标签时清空输出并返回负一。
  int extract_by_tag(std::string input, std::string tag_name, std::string& result);

  // 当前实现未调用此接口，换行实体由参数解析函数直接转换。
  void convert_escape_seq(std::string& esc);

  // 在首次分块前提取 SQL、序列化选项和扫描边界，拒绝非 NONE 的非空压缩设置。
  int handle_aws_cli_parameters(std::string& sql_query);

  // 将起点和字节数转换为含末字节的范围，调用基类读取后按需复制到目标地址并返回请求长度。
  int range_request(int64_t start, int64_t len, void*, optional_yield);

  // 从当前请求状态读取对象大小，单位为字节。
  size_t get_obj_size();
  // 将引擎的范围读请求转给当前操作，解引用调用方提供的让出上下文。
  std::function<int(int64_t, int64_t, void*, optional_yield*)> fp_range_req;
  // 让 Parquet 读取器按需查询当前对象的总字节数。
  std::function<size_t(void)> fp_get_obj_size;

  // 按行分隔符调整 Trino 扫描块的偏移和长度，CSV 调用引擎时仍传入整个缓冲段的长度。
  void shape_chunk_per_trino_requests(const char*, off_t& ofs, off_t& len);
};

