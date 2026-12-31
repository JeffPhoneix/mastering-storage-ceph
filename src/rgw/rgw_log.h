// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/container/flat_map.hpp>
#include "rgw_common.h"
#include "common/OutputDataSocket.h"
#include "common/versioned_variant.h"
#include <vector>
#include <fstream>
#include "rgw_sal_fwd.h"
#include "rgw_keystone_scope.h"

class RGWOp;

// 批量删除中单个对象版本的执行结果。
struct delete_multi_obj_entry {
  // 本次删除针对的对象名。
  std::string key;
  // 区分同名对象的目标版本。
  std::string version_id;
  // 逐项失败时供日志输出的原因。
  std::string error_message;
  // 成功结果携带的删除标记版本。
  std::string marker_version_id;
  // 单项 HTTP 状态，初始零表示尚未填写。
  uint32_t http_status = 0;
  // 决定 JSON 展开错误信息还是删除标记信息。
  bool error = false;
  // 表示该项结果涉及删除标记。
  bool delete_marker = false;

  // 二进制记录固定写入两组结果字段，读取后再按错误位解释。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    encode(key, bl);
    encode(version_id, bl);
    encode(error_message, bl);
    encode(marker_version_id, bl);
    encode(http_status, bl);
    encode(error, bl);
    encode(delete_marker, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本一的字段顺序恢复单项结果并推进读取位置。
  void decode(bufferlist::const_iterator &p) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, p);
    decode(key, p);
    decode(version_id, p);
    decode(error_message, p);
    decode(marker_version_id, p);
    decode(http_status, p);
    decode(error, p);
    decode(delete_marker, p);
    DECODE_FINISH(p);
  }
};
WRITE_CLASS_ENCODER(delete_multi_obj_entry)

// 汇总一次批量删除，允许部分对象成功。
struct delete_multi_obj_op_meta {
  // 此次操作成功的对象数。
  uint32_t num_ok = 0;
  // 此次操作失败的对象数。
  uint32_t num_err = 0;
  // 操作收尾时移入的逐对象结果。
  std::vector<delete_multi_obj_entry> objects;

  // 先保存两个计数，再编码变长结果列表。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    encode(num_ok, bl);
    encode(num_err, bl);
    encode(objects, bl);
    ENCODE_FINISH(bl);
  }

  // 独立读取汇总和明细，不从列表重新推算计数。
  void decode(bufferlist::const_iterator &p) {
    DECODE_START_LEGACY_COMPAT_LEN(1, 1, 1, p);
    decode(num_ok, p);
    decode(num_err, p);
    decode(objects, p);
    DECODE_FINISH(p);
  }
};
WRITE_CLASS_ENCODER(delete_multi_obj_op_meta)

// 一次请求的操作日志快照，供二进制和 JSON 输出端共用。
struct rgw_log_entry {

  // 按环境字段名保存被选中的请求头，每个键只保留一项。
  using headers_map = boost::container::flat_map<std::string, std::string>;
  // 起始时间和耗时沿用请求状态的时钟类型。
  using Clock = req_state::Clock;

  // 从对象 ACL 取得的所有者身份。
  rgw_owner object_owner;
  // 桶所有者单独保存，可能与对象所有者不同。
  rgw_owner bucket_owner;
  // 包含租户信息的桶名，无桶请求可为空。
  std::string bucket;
  // 请求起点，也用于确定 RADOS 日志对象名。
  Clock::time_point time;
  // 从配置指定的环境项或默认地址项取得的来源地址。
  std::string remote_addr;
  // 执行请求的用户标识，不随用量付款人切换。
  std::string user;
  // 完整对象键可携带版本，仅有桶时用占位键。
  rgw_obj_key obj;
  // 操作实现提供的名称，缺少实现时为 unknown。
  std::string op;
  // 由方法、原始 URI 和协议版本拼出的请求行。
  std::string uri;
  // 对外 HTTP 状态的文本形式。
  std::string http_status;
  // 协议层服务错误码，独立于 HTTP 状态。
  std::string error_code;
  // 网关发送字节数，读对象可包含 RDMA 数据。
  uint64_t bytes_sent = 0;
  // 网关接收字节数，写对象可包含 RDMA 数据。
  uint64_t bytes_received = 0;
  // 对象字节大小，范围读取时可不同于传输量。
  uint64_t obj_size = 0;
  // 请求经过的时长，JSON 输出时转换为毫秒。
  Clock::duration total_time{};
  // 发起请求的客户端标识。
  std::string user_agent;
  // 兼容两种请求头拼写的来源信息。
  std::string referrer;
  // 桶实例标识，允许记录的缺失桶没有此值。
  std::string bucket_id;
  // 仅收录 REST 配置选中的头字段。
  headers_map x_headers;
  // 用于关联同一次请求的事务标识。
  std::string trans_id;
  // 从请求移入的令牌声明，首项可标识 STS。
  std::vector<std::string> token_claims;
  // 身份来源决定 JSON 的认证类型，默认无身份。
  uint32_t identity_type = TYPE_NONE;
  // 认证所用访问密钥的标识。
  std::string access_key_id;
  // 身份实现提供的子用户名称。
  std::string subuser;
  // 标明是否使用临时 URL 认证。
  bool temp_url {false};
  // 仅批量删除操作填入的统计与明细。
  delete_multi_obj_op_meta delete_multi_obj_meta;
  // 认证身份关联的账户标识。
  rgw_account_id account_id;
  // 角色身份携带的角色标识。
  std::string role_id;

  // Keystone scope (optional) - uses unified structure from rgw_keystone_scope.h
  // 可选的 Keystone 认证范围，缺失时无需展开。
  std::optional<rgw::keystone::ScopeInfo> keystone_scope;

  // 以版本十六写入操作日志，保留旧布局的字段位置。
  void encode(bufferlist &bl) const {
    ENCODE_START(16, 5, bl);
    // old object/bucket owner ids, encoded in full in v8
    // 两个空字符串占据早期所有者字段，完整身份稍后写入。
    std::string empty_owner_id;
    encode(empty_owner_id, bl);
    encode(empty_owner_id, bl);

    encode(bucket, bl);
    encode(time, bl);
    encode(remote_addr, bl);
    encode(user, bl);
    // 先写旧读者识别的对象名，再在扩展区保存完整键。
    encode(obj.name, bl);
    encode(op, bl);
    encode(uri, bl);
    encode(http_status, bl);
    encode(error_code, bl);
    encode(bytes_sent, bl);
    encode(obj_size, bl);
    encode(total_time, bl);
    encode(user_agent, bl);
    encode(referrer, bl);
    // 接收量和桶实例沿用历史追加顺序，不能按成员声明顺序读取。
    encode(bytes_received, bl);
    encode(bucket_id, bl);
    encode(obj, bl);
    // transparently converted from rgw_user to rgw_owner
    // 用兼容旧用户编码的变体表示对象和桶的所有者。
    ceph::converted_variant::encode(object_owner, bl);
    ceph::converted_variant::encode(bucket_owner, bl);
    // 后续扩展字段按引入版本依次追加。
    encode(x_headers, bl);
    encode(trans_id, bl);
    encode(token_claims, bl);
    encode(identity_type,bl);
    encode(access_key_id, bl);
    encode(subuser, bl);
    encode(temp_url, bl);
    encode(delete_multi_obj_meta, bl);
    encode(account_id, bl);
    encode(role_id, bl);
    encode(keystone_scope, bl);
    ENCODE_FINISH(bl);
  }
  // 按记录自身版本读取，避免旧日志缺字段时读入下一条记录。
  void decode(bufferlist::const_iterator &p) {
    DECODE_START_LEGACY_COMPAT_LEN(16, 5, 5, p);
    std::string object_owner_id;
    std::string bucket_owner_id;
    decode(object_owner_id, p);
    // 版本四才在旧对象所有者之后增加桶所有者。
    if (struct_v > 3)
      decode(bucket_owner_id, p);
    decode(bucket, p);
    decode(time, p);
    decode(remote_addr, p);
    decode(user, p);
    decode(obj.name, p);
    decode(op, p);
    decode(uri, p);
    decode(http_status, p);
    decode(error_code, p);
    decode(bytes_sent, p);
    decode(obj_size, p);
    decode(total_time, p);
    decode(user_agent, p);
    decode(referrer, p);
    // 最早版本没有接收量，将其显式补零。
    if (struct_v >= 2)
      decode(bytes_received, p);
    else
      bytes_received = 0;

    // 版本三以前没有桶实例字段，按空字符串处理。
    if (struct_v >= 3) {
      // 版本三至五的数字标识需转换为当前使用的十进制字符串。
      if (struct_v <= 5) {
        uint64_t id;
        decode(id, p);
        char buf[32];
        snprintf(buf, sizeof(buf), "%" PRIu64, id);
        bucket_id = buf;
      } else {
        // 从版本六开始直接读取字符串标识。
        decode(bucket_id, p);
      }
    } else {
      bucket_id = "";
    }
    // 版本七起用完整对象键补足前面只有名称的表示。
    if (struct_v >= 7) {
      decode(obj, p);
    }
    // 版本八起读取完整所有者，兼容原用户类型的编码。
    if (struct_v >= 8) {
      // transparently converted from rgw_user to rgw_owner
      ceph::converted_variant::decode(object_owner, p);
      ceph::converted_variant::decode(bucket_owner, p);
    } else {
      // 更早的记录只能从头部字符串解析所有者。
      object_owner = parse_owner(object_owner_id);
      bucket_owner = parse_owner(bucket_owner_id);
    }
    // 版本九增加选中的请求头。
    if (struct_v >= 9) {
      decode(x_headers, p);
    }
    // 版本十开始可按事务标识关联请求。
    if (struct_v >= 10) {
      decode(trans_id, p);
    }
    // 版本十一追加令牌声明列表。
    if (struct_v >= 11) {
      decode(token_claims, p);
    }
    // 版本十二才单独保存身份来源。
    if (struct_v >= 12) {
      decode(identity_type, p);
    }
    // 版本十三将访问密钥标识、子用户和临时 URL 标志一起引入。
    if (struct_v >= 13) {
      decode(access_key_id, p);
      decode(subuser, p);
      decode(temp_url, p);
    }
    // 版本十四追加批量删除结果。
    if (struct_v >= 14) {
      decode(delete_multi_obj_meta, p);
    }
    // 版本十五补充账户与角色身份。
    if (struct_v >= 15) {
      decode(account_id, p);
      decode(role_id, p);
    }
    // 版本十六才包含可选的 Keystone 作用域。
    if (struct_v >= 16) {
      decode(keystone_scope, p);
    }
    DECODE_FINISH(p);
  }
  void dump(ceph::Formatter *f) const;
  static std::list<rgw_log_entry> generate_test_instances();
};
WRITE_CLASS_ENCODER(rgw_log_entry)

// 操作日志输出接口，各实现自行决定是否异步交付。
class OpsLogSink {
public:
  // 负值报告本次输出失败，零值也可能表示跳过。
  virtual int log(req_state* s, struct rgw_log_entry& entry) = 0;
  // 允许分发器通过基类指针释放具体输出端。
  virtual ~OpsLogSink() = default;
};

// 将同一条记录顺序分发给多个输出端。
class OpsLogManifold: public OpsLogSink {
  // 保存已接管的输出端，顺序与注册顺序一致。
  std::vector<OpsLogSink*> sinks;
public:
  // 逐个销毁所持输出端。
  ~OpsLogManifold() override;
  // 注册后由分发器负责释放传入的对象。
  void add_sink(OpsLogSink* sink);
  // 任一端失败返回负值，其余端仍有机会接收。
  int log(req_state* s, struct rgw_log_entry& entry) override;
};

// 统一将日志快照转换成 JSON，再由派生类接收字节。
class JsonOpsLogSink : public OpsLogSink {
  // 本输出端拥有的可复用格式化器。
  ceph::Formatter *formatter;
  // 保护共享格式化器从填充到导出的完整过程。
  ceph::mutex lock = ceph::make_mutex("JsonOpsLogSink");

  // 将格式化结果复制到本次调用独有的缓冲链。
  void formatter_to_bl(bufferlist& bl);
protected:
  // 派生类若要异步使用数据，需在返回前保存缓冲内容。
  virtual int log_json(req_state* s, bufferlist& bl) = 0;
public:
  // 为此输出端分配 JSON 格式化器。
  JsonOpsLogSink();
  // 释放格式化器，调用方需已停止投递。
  ~JsonOpsLogSink() override;
  // 生成独立的 JSON 记录后在格式化锁外交付。
  int log(req_state* s, struct rgw_log_entry& entry) override;
};

// 请求线程入队，专用线程批量追加到本地日志文件。
class OpsLogFile : public JsonOpsLogSink, public Thread, public DoutPrefixProvider {
  // 借用网关上下文提供日志环境。
  CephContext* cct;
  // 协调入队、换批、待写字节统计和等待唤醒。
  ceph::mutex mutex = ceph::make_mutex("OpsLogFile");
  // 请求线程追加的新记录，受队列锁保护。
  std::vector<bufferlist> log_buffer;
  // 写线程交换取得的当前批次，在队列锁外消费。
  std::vector<bufferlist> flush_buffer;
  // 队列有数据或停机时唤醒写线程。
  ceph::condition_variable cond;
  // 由写线程按需打开并追加的输出流。
  std::ofstream file;
  // 启动时置假，停机时用于退出等待循环和中止失败重试。
  bool stopped;
  // 只计算待取队列内的字节数，换批即清零。
  uint64_t data_size;
  // 待取字节上限，达到或超过时拒收新记录。
  uint64_t max_data_size;
  // 每次重开仍使用构造时复制的路径。
  std::string path;
  // 跨线程传递重开请求，实际切换由写线程完成。
  std::atomic_bool need_reopen;

  // 取出一批记录并按顺序尝试写出。
  void flush();
protected:
  // 入队成功不等待文件刷新，容量不足返回负值。
  int log_json(req_state* s, bufferlist& bl) override;
  // 循环等待数据，停机后再尝试写出尾批。
  void *entry() override;
public:
  // 设置文件路径和队列字节限制，线程另行启动。
  OpsLogFile(CephContext* cct, std::string& path, uint64_t max_data_size);
  // 等待仍在运行的写线程结束后关流。
  ~OpsLogFile() override;
  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override;
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "rgw OpsLogFile: "; }
  // 请求在处理下一条记录时重新打开路径。
  void reopen();
  // 启动专属写线程。
  void start();
  // 唤醒并等待写线程退出。
  void stop();
};

// 将连续 JSON 记录作为数组片段送入输出套接字。
class OpsLogSocket : public OutputDataSocket, public JsonOpsLogSink {
protected:
  // 提交给有容量限制的输出队列，不确认对端接收。
  int log_json(req_state* s, bufferlist& bl) override;
  // 新连接先发送数组起始符。
  void init_connection(bufferlist& bl) override;

public:
  // 用给定积压字节限制建立套接字输出端。
  OpsLogSocket(CephContext *cct, uint64_t _backlog);
};

// 通过存储驱动追加带版本的二进制日志。
class OpsLogRados : public OpsLogSink {
  // main()'s driver pointer as a reference, possibly modified by RGWRealmReloader
  // 引用外层指针变量，驱动重载后可见新指向。
  rgw::sal::Driver* const& driver;

public:
  // 外层指针变量的生命周期须覆盖此输出端。
  OpsLogRados(rgw::sal::Driver* const& driver);
  // 按配置生成目标对象名并报告驱动提交结果。
  int log(req_state* s, struct rgw_log_entry& entry) override;
};

class RGWREST;

// 请求结束时按独立开关统计用量和分发操作日志，允许缺少 REST 或操作对象。
int rgw_log_op(RGWREST* const rest, struct req_state* s,
	             const RGWOp* op, OpsLogSink* olog);
// 以当前驱动建立进程用量记录器。
void rgw_log_usage_init(CephContext* cct, rgw::sal::Driver* driver);
// 释放记录器前尝试写出尚未提交的用量。
void rgw_log_usage_finalize();
// 按操作日志对外字段约定填充调用方提供的格式化器。
void rgw_format_ops_log_entry(struct rgw_log_entry& entry,
			      ceph::Formatter *formatter);
