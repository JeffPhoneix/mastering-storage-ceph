// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/Clock.h"
#include "common/Timer.h"
#include "common/utf8.h"
#include "common/OutputDataSocket.h"
#include "common/Formatter.h"

#include "rgw_bucket.h"
#include "rgw_log.h"
#include "rgw_acl.h"
#include "rgw_client_io.h"
#include "rgw_rest.h"
#include "rgw_zone.h"
#include "driver/rados/rgw_rados.h"

#include "services/svc_zone.h"

#include <chrono>
#include <math.h>

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 从请求环境复制可选字段，缺失时保留日志项原值。
static void set_param_str(req_state *s, const char *name, string& str)
{
  const char *p = s->info.env->get(name);
  if (p)
    str = p;
}

// 按配置展开操作日志对象名，同一名称的记录会追加到同一对象。
string render_log_object_name(const string& format,
			      struct tm *dt, const string& bucket_id,
			      const string& bucket_name)
{
  string o;
  // 每轮消费一个普通字符或一对转义字符，末尾孤立的百分号按原文保留。
  for (unsigned i=0; i<format.size(); i++) {
    if (format[i] == '%' && i+1 < format.size()) {
      // 跳到占位符代码，循环末尾再前进到下一段。
      i++;
      char buf[32];
      switch (format[i]) {
      // 双百分号只输出一个字面百分号。
      case '%':
	strcpy(buf, "%");
	break;
      // tm 的年份从 1900 起算，完整年份需补回基数。
      case 'Y':
	sprintf(buf, "%.4d", dt->tm_year + 1900);
	break;
      // 两位年份只保留相对年份的末两位。
      case 'y':
	sprintf(buf, "%.2d", dt->tm_year % 100);
	break;
      // 月份下标从零开始，日志名使用一到十二月。
      case 'm':
	sprintf(buf, "%.2d", dt->tm_mon + 1);
	break;
      // 日期使用当月日序，分钟也按两位补零。
      case 'd':
	sprintf(buf, "%.2d", dt->tm_mday);
	break;
      // 大写 H 保留两位的二十四小时值。
      case 'H':
	sprintf(buf, "%.2d", dt->tm_hour);
	break;
      // 这里取模后直接加一，零点和正午都会写成 01。
      case 'I':
	sprintf(buf, "%.2d", (dt->tm_hour % 12) + 1);
	break;
      // 小写 k 和 l 分别输出不补零的两种小时值。
      case 'k':
	sprintf(buf, "%d", dt->tm_hour);
	break;
      case 'l':
	sprintf(buf, "%d", (dt->tm_hour % 12) + 1);
	break;
      case 'M':
	sprintf(buf, "%.2d", dt->tm_min);
	break;

      // 桶实例标识直接拼入结果，跳过固定长度的数字缓冲区。
      case 'i':
	o += bucket_id;
	continue;
      // 桶名取调用方组装的名称，可能带租户前缀。
      case 'n':
	o += bucket_name;
	continue;
      // 未识别的代码连同百分号一并保留。
      default:
	// unknown code
	sprintf(buf, "%%%c", format[i]);
	break;
      }
      // 只有通过缓冲区展开的占位符才走此处。
      o += buf;
      continue;
    }
    o += format[i];
  }
  return o;
}

/* usage logger */
// 将请求用量按计费用户、桶和整点聚合，由定时器或容量阈值触发写出。
class UsageLogger : public DoutPrefixProvider {
  // 借用网关上下文读取刷新间隔和阈值。
  CephContext *cct;
  // 保存初始化时的驱动指针，重载驱动时由外层销毁并重建记录器。
  rgw::sal::Driver* driver;
  // 外层键区分用户和桶，每个批次内部再按时间聚合。
  map<rgw_user_bucket, RGWUsageBatch> usage_map;
  // 请求插入和刷新换表共用此锁，同时保护整点缓存与条目数。
  ceph::mutex lock = ceph::make_mutex("UsageLogger");
  // 统计当前表中不同用户、桶、整点组合的数量。
  int32_t num_entries;
  // 定时回调、阈值刷新及析构借此串行执行，刷新时再取聚合表锁。
  ceph::mutex timer_lock = ceph::make_mutex("UsageLogger::timer_lock");
  // 定时器接管每次新建的单次回调。
  SafeTimer timer;
  // 所有用户共用的整点时间，初始化后仅在越过窗口时重算。
  utime_t round_timestamp;

  // 一次超时先提交积累的用量，再安排下一次唤醒。
  class C_UsageLogTimeout : public Context {
    // 回调借用记录器，析构时必须撤销尚未触发的事件。
    UsageLogger *logger;
  public:
    // 保存回调目标，事件本身由定时器管理。
    explicit C_UsageLogTimeout(UsageLogger *_l) : logger(_l) {}
    // SafeTimer 在持有定时器锁时执行此回调。
    void finish(int r) override {
      // 切走本轮批次，期间新请求可写入新表。
      logger->flush();
      // 从本轮刷新返回后再计时，写出用时也会影响两轮间距。
      logger->set_timer();
    }
  };

  // 调用方持有定时器锁，按配置的秒数注册一次事件。
  void set_timer() {
    timer.add_event_after(cct->_conf->rgw_usage_log_tick_interval, new C_UsageLogTimeout(this));
  }
public:

  // 在对请求开放记录器前启动计时并建立首个时间窗口。
  UsageLogger(CephContext *_cct, rgw::sal::Driver* _driver) : cct(_cct), driver(_driver), num_entries(0), timer(cct, timer_lock) {
    timer.init();
    // 持锁直到整点初始化结束，避免首次回调提前进入刷新。
    std::lock_guard l{timer_lock};
    set_timer();
    utime_t ts = ceph_clock_now();
    // 用当前时间确定初始归档小时。
    recalc_round_timestamp(ts);
  }

  // 外层停止使用记录器后，提交尾批并终止定时线程。
  ~UsageLogger() {
    // 等待正在执行的定时刷新退出，避免回调在取消后重新排队。
    std::lock_guard l{timer_lock};
    // 在驱动仍可用时提交最后一批，随后才撤销定时事件。
    flush();
    // 撤销下一次超时，使其不再访问即将销毁的记录器。
    timer.cancel_all_events();
    // 完成定时器关闭后才能释放成员。
    timer.shutdown();
  }

  // 按本地时间把分钟和秒清零，所得整点与操作日志的 UTC 命名开关无关。
  void recalc_round_timestamp(utime_t& ts) {
    round_timestamp = ts.round_to_hour();
  }

  // 将单次请求累加到计费主体对应的小时批次。
  void insert_user(utime_t& timestamp, const rgw_user& user, rgw_usage_log_entry& entry) {
    // 把窗口选择、聚合和阈值判断放在同一临界区，防止刷新中途换表。
    lock.lock();
    // 仅严格超过整点加 3600 秒才推进，恰好到界或时间回退均沿用旧值。
    if (timestamp.sec() > round_timestamp + 3600)
      recalc_round_timestamp(timestamp);
    // 条目内的纪元秒与下方批次使用同一个整点。
    entry.epoch = round_timestamp.sec();
    bool account;
    string u = user.to_str();
    // 用计费身份的字符串和桶名定位外层批次。
    rgw_user_bucket ub(u, entry.bucket);
    real_time rt = round_timestamp.to_real_time();
    // insert 会累加已有时间键，只有首次创建该键才置位 account。
    usage_map[ub].insert(rt, entry, &account);
    // 同一小时重复请求只增加用量，不重复计算批次数。
    if (account)
      num_entries++;
    // 等于阈值时仍保留在内存，超过才请求刷新。
    bool need_flush = (num_entries > cct->_conf->rgw_usage_log_flush_threshold);
    // 先释放表锁再等待定时器锁，避免与回调先取定时器锁再换表的顺序冲突。
    lock.unlock();
    // 只在超限时竞争刷新权，正常记账路径无需等待驱动写出。
    if (need_flush) {
      // 等锁期间其他刷新可能已切走原表，此处刷新的是届时的当前表。
      std::lock_guard l{timer_lock};
      flush();
    }
  }

  // 显式付款人优先，未指定时按所有者汇总。
  void insert(utime_t& timestamp, rgw_usage_log_entry& entry) {
    // 没有指定付款人时，直接使用条目中的所有者作为外层键。
    if (entry.payer.empty()) {
      insert_user(timestamp, entry.owner, entry);
    } else {
      // 请求者付费时只切换聚合键，不改写条目的所有者。
      insert_user(timestamp, entry.payer, entry);
    }
  }

  // 切换活动表后调用驱动写出旧批次，不在表锁内等待存储。
  void flush() {
    map<rgw_user_bucket, RGWUsageBatch> old_map;
    // 等待正在插入的请求完成，防止取得只更新了一半的批次。
    lock.lock();
    // 交换后旧数据只归本次刷新，新请求从空表开始。
    old_map.swap(usage_map);
    // 条目计数随活动表一起重置。
    num_entries = 0;
    // 驱动写出之前释放表锁，让其他请求开始下一批聚合。
    lock.unlock();

    // 驱动可能只写完部分分片就报错，这里忽略返回值且不把旧表放回队列。
    driver->log_usage(this, old_map, null_yield);
  }

  CephContext *get_cct() const override { return cct; }
  unsigned get_subsys() const override { return dout_subsys; }
  std::ostream& gen_prefix(std::ostream& out) const override { return out << "rgw UsageLogger: "; }
};

// 进程共享记录器，空指针表示尚未初始化或已经关闭。
static UsageLogger *usage_logger = NULL;

// 绑定当前驱动，启动用量聚合。
void rgw_log_usage_init(CephContext *cct, rgw::sal::Driver* driver)
{
  // 定时器随记录器构造启动，全局指针在构造完成后才赋值。
  usage_logger = new UsageLogger(cct, driver);
}

// 先由析构函数刷新并停表，再清除全局入口。
void rgw_log_usage_finalize()
{
  // 删除会同步执行尾批刷新和定时器关闭。
  delete usage_logger;
  usage_logger = NULL;
}

// 从请求结果提取计费主体、操作次数和双向字节数。
static void log_usage(req_state *s, const string& op_name)
{
  // 系统请求不参与用量统计。
  if (s->system_request) /* don't log system user operations */
    return;

  // 未建立记录器时直接略过，不缓存待补记请求。
  if (!usage_logger)
    return;

  // 无桶请求默认使用请求上下文中的所有者。
  std::string user = to_string(s->owner.id);
  std::string payer;
  string bucket_name = s->bucket_name;

  // 有桶名时改用桶所有者，付款人仍可单独指定。
  if (!bucket_name.empty()) {
    // 桶级请求将默认归属切换到桶所有者。
    user = to_string(s->bucket_owner.id);

    // As per https://docs.aws.amazon.com/AmazonS3/latest/userguide/RequesterPaysBuckets.html#ChargeDetails
    // If the bucket has requester pays enabled,
    // and the requerster includes x-amz-request-payer in the header (this is checked by verify_requester_payer_permission and results in 403 if not present),
    // and the status code isn't 403,
    // then the requester is the payer.
    // 必须能读取桶配置且启用了请求者付费，403 响应也排除在外。
    if (!rgw::sal::Bucket::empty(s->bucket.get()) &&
        s->bucket->get_info().requester_pays &&
        s->err.http_ret != 403) {
      // 单独保留请求者身份，条目仍携带桶所有者。
      payer = s->user->get_id().to_str();
    }
  }

  bool error = s->err.is_err();
  // 此处按 HTTP 404 统一归入占位桶，未进一步区分缺桶和缺对象。
  if (error && s->err.http_ret == 404) {
    bucket_name = "-"; /* bucket not found, use the invalid '-' as bucket name */
  }

  // 将归属和实际付款人一起传给批次，供后续选择聚合键。
  rgw_usage_log_entry entry(user, payer, bucket_name);

  // 取网关视角的发送与接收字节，此处没有操作日志里的 RDMA 补加步骤。
  uint64_t bytes_sent = ACCOUNTING_IO(s)->get_bytes_sent();
  uint64_t bytes_received = ACCOUNTING_IO(s)->get_bytes_received();

  rgw_usage_data data(bytes_sent, bytes_received);

  // 失败也计一次操作，只有无错误的请求增加成功次数。
  data.ops = 1;
  // 成功次数与总次数分开累计，失败记录也保留传输字节。
  if (!s->is_err())
    data.successful_ops = 1;

  ldpp_dout(s, 30) << "log_usage: bucket_name=" << bucket_name
	<< " tenant=" << s->bucket_tenant
	<< ", bytes_sent=" << bytes_sent << ", bytes_received="
	<< bytes_received << ", success=" << data.successful_ops
	<< ", bytes_processed=" << s->s3select_usage.bytes_processed
	<< ", bytes_returned=" << s->s3select_usage.bytes_returned << dendl;

  // 操作名区分用量类别，另存查询处理量和返回量。
  entry.add_usage(op_name, data);
  // 查询处理和返回字节另有统计，不能从网络收发量直接推算。
  entry.s3select_usage = s->s3select_usage;

  // 按记账时刻选择小时窗口，即使请求在上个小时开始。
  utime_t ts = ceph_clock_now();

  // 交给进程内聚合器，通常到定时或超阈值时才调用驱动。
  usage_logger->insert(ts, entry);
}

// 将操作记录投影为文件和套接字共用的 JSON 字段。
void rgw_format_ops_log_entry(struct rgw_log_entry& entry, Formatter *formatter)
{
  formatter->open_object_section("log_entry");
  formatter->dump_string("bucket", entry.bucket);
  formatter->dump_string("object", entry.obj.name);
  {
    // 同一请求时间分别输出 UTC 和本地表示。
    auto t = utime_t{entry.time};
    t.gmtime(formatter->dump_stream("time"));      // UTC
    t.localtime(formatter->dump_stream("time_local"));
  }
  formatter->dump_string("remote_addr", entry.remote_addr);
  string obj_owner = to_string(entry.object_owner);
  // 缺少对象所有者时省略该字段。
  if (obj_owner.length())
    formatter->dump_string("object_owner", obj_owner);
  formatter->dump_string("user", entry.user);
  formatter->dump_string("operation", entry.op);
  formatter->dump_string("uri", entry.uri);
  formatter->dump_string("http_status", entry.http_status);
  formatter->dump_string("error_code", entry.error_code);
  formatter->dump_int("bytes_sent", entry.bytes_sent);
  formatter->dump_int("bytes_received", entry.bytes_received);
  formatter->dump_int("object_size", entry.obj_size);
  {
    using namespace std::chrono;
    // 对外耗时采用整毫秒，舍去不足一毫秒的部分。
    uint64_t total_time = duration_cast<milliseconds>(entry.total_time).count();
    formatter->dump_int("total_time", total_time);
  }
  formatter->dump_string("user_agent",  entry.user_agent);
  formatter->dump_string("referrer",  entry.referrer);
  // 仅在收集到自定义头时展开数组，每个元素保留原头名。
  if (entry.x_headers.size() > 0) {
    formatter->open_array_section("http_x_headers");
    // 遍历已筛选的头字段，每个键值单独构成数组元素。
    for (const auto& iter: entry.x_headers) {
      formatter->open_object_section(iter.first.c_str());
      formatter->dump_string(iter.first.c_str(), iter.second);
      formatter->close_section();
    }
    formatter->close_section();
  }
  formatter->dump_string("trans_id", entry.trans_id);
  // 按身份来源选择认证名称，未知类型省略该字段。
  switch(entry.identity_type) {
    case TYPE_RGW:
      formatter->dump_string("authentication_type","Local");
      break;
    case TYPE_LDAP:
      formatter->dump_string("authentication_type","LDAP");
      break;
    case TYPE_KEYSTONE:
      formatter->dump_string("authentication_type","Keystone");
      break;
    case TYPE_WEB:
      formatter->dump_string("authentication_type","OIDC Provider");
      break;
    case TYPE_ROLE:
      formatter->dump_string("authentication_type","STS");
      break;
    case TYPE_ROOT:
      formatter->dump_string("authentication_type", "Local Account Root");
      break;
    default:
      break;
  }
  // 先确认有首项，再用首项识别 STS 声明集合。
  if (entry.token_claims.size() > 0) {
    // 仅当首项是 sts 时才把后面的声明解释为 STS 信息。
    if (entry.token_claims[0] == "sts") {
      formatter->open_object_section("sts_info");
      for (const auto& iter: entry.token_claims) {
        // 只按第一个冒号拆分键值，跳过无分隔符的标识项。
        auto pos = iter.find(":");
        // 没有冒号的项不会形成 JSON 属性。
        if (pos != string::npos) {
          formatter->dump_string(iter.substr(0, pos), iter.substr(pos + 1));
        }
      }
      formatter->close_section();
    }
  }
  // 有访问密钥标识时只输出标识字段。
  if (!entry.access_key_id.empty()) {
    formatter->dump_string("access_key_id", entry.access_key_id);
  }
  // 子用户信息只在身份提供时附加。
  if (!entry.subuser.empty()) {
    formatter->dump_string("subuser", entry.subuser);
  }
  formatter->dump_bool("temp_url", entry.temp_url);

  // Keystone scope information (if present)
  // 已携带 Keystone 作用域时交由其自身展开。
  if (entry.keystone_scope.has_value()) {
    entry.keystone_scope->dump(formatter);
  }

  // 批量删除的请求级状态无法概括每个对象，另列成功数、失败数和明细。
  if (entry.op == "multi_object_delete") {
    formatter->open_object_section("op_data");
    formatter->dump_int("num_ok", entry.delete_multi_obj_meta.num_ok);
    formatter->dump_int("num_err", entry.delete_multi_obj_meta.num_err);
    formatter->open_array_section("objects");
    // 每个版本单独记录结果，允许同一请求内有成有败。
    for (const auto& iter: entry.delete_multi_obj_meta.objects) {
      formatter->open_object_section("");
      formatter->dump_string("key", iter.key);
      formatter->dump_string("version_id", iter.version_id);
      formatter->dump_int("http_status", iter.http_status);
      formatter->dump_bool("error", iter.error);
      // 失败项给出错误信息，成功项才输出删除标记及其版本。
      if (iter.error) {
        formatter->dump_string("error_message", iter.error_message);
      } else {
        formatter->dump_bool("delete_marker", iter.delete_marker);
        formatter->dump_string("marker_version_id", iter.marker_version_id);
      }
      formatter->close_section();
    }
    formatter->close_section();
    formatter->close_section();
  }
  formatter->close_section();
}

// 分发器销毁时逐个释放接管的输出端。
OpsLogManifold::~OpsLogManifold()
{
    // 逐个删除注册的输出端，文件端析构时还会等待写线程。
    for (const auto &sink : sinks) {
        delete sink;
    }
}

// 登记输出端并接管其生命周期，后续按加入顺序调用。
void OpsLogManifold::add_sink(OpsLogSink* sink)
{
    sinks.push_back(sink);
}

// 将同一条请求记录依次交给所有输出端。
int OpsLogManifold::log(req_state* s, struct rgw_log_entry& entry)
{
  int ret = 0;
  // 按注册顺序同步调用各端入口，异步输出端可在入队后立即返回。
  for (const auto &sink : sinks) {
    // 任一输出失败就记下汇总错误，仍继续尝试后面的输出端。
    if (sink->log(s, entry) < 0) {
      ret = -1;
    }
  }
  return ret;
}

// 保存日志路径与待写字节上限，文件延迟到首条记录写出时打开。
OpsLogFile::OpsLogFile(CephContext* cct, std::string& path, uint64_t max_data_size) :
  cct(cct), data_size(0), max_data_size(max_data_size), path(path), need_reopen(false)
{
}

// 只设置重开标志，由写线程在处理记录前切换文件。
void OpsLogFile::reopen() {
  need_reopen = true;
}

// 写线程取出一批待写记录，逐条追加到文件。
void OpsLogFile::flush()
{
  {
    // 与入队线程互斥，确保换表和待写字节数清零同时生效。
    std::scoped_lock log_lock(mutex);
    // 上一批必须已处理完，否则交换会把旧记录送回生产队列。
    assert(flush_buffer.empty());
    // 夺取当前队列后释放其容量额度，写文件期间允许继续入队。
    flush_buffer.swap(log_buffer);
    // 清零只针对生产队列，当前写出批次仍占用内存。
    data_size = 0;
  }
  // 在队列锁外按批内顺序写出，前一条重试会推迟后续记录。
  for (auto bl : flush_buffer) {
    // 每条记录独立计算退避次数。
    int try_num = 0;
    while (true) {
      // 首次写入、打开失败后重试或收到重开请求时重新按追加方式打开。
      if (!file.is_open() || need_reopen) {
        // 先消费标志，再关闭旧流并按原路径打开。
        need_reopen = false;
        file.close();
        // 以追加方式打开原路径，已有内容不会因重开被截断。
        file.open(path, std::ofstream::app);
      }
      // 写入当前整条记录，没有记录部分写入的偏移。
      bl.write_stream(file);
      // 流失败时保留当前记录，清除错误状态以便重试。
      if (!file) {
        ldpp_dout(this, 0) << "ERROR: failed to log RGW ops log file entry" << dendl;
        // 清除流状态后才能再次尝试写入，已经写出的部分不会撤销。
        file.clear();
        // 停机时放弃本条的后续重试，外层仍会遍历剩余记录。
        if (stopped) {
          break;
        }
        // 退避从一秒开始翻倍，按秒计算并取与六十的较小值。
        int sleep_time_secs = std::min((int) pow(2, try_num), 60);
        // 休眠期间不占队列锁，停机通知不会提前结束这次休眠。
        std::this_thread::sleep_for(std::chrono::seconds(sleep_time_secs));
        try_num++;
      } else {
        // 正文写入成功后补换行，换行的结果没有在此另行检查。
        file << '\n';
        break;
      }
    }
  }
  // 释放本批记录后刷新文件流，未将刷新结果反馈给请求。
  flush_buffer.clear();
  // 请求已在入队时返回，流刷新没有逐条完成回调。
  file.flush();
}

// 后台线程在有数据时连续取批，空闲时等待入队或关闭通知。
void* OpsLogFile::entry() {
  std::unique_lock lock(mutex);
  // 每次重新取得锁后先检查是否收到停机请求。
  while (!stopped) {
    // 持锁检查队列，避免在检查与等待之间漏掉入队通知。
    if (!log_buffer.empty()) {
      // flush 内部还要获取同一把锁，调用前先解锁。
      lock.unlock();
      // 写出时新记录进入另一批，返回后重新检查队列。
      flush();
      // 重新持锁检查停机标志和写出期间到达的新记录。
      lock.lock();
      continue;
    }
    // 等待时释放队列锁，醒来后回到循环复查。
    cond.wait(lock);
  }
  // 退出主循环后再取最后一批，停机标志会限制出错重试。
  lock.unlock();
  // 即使已经收到停止通知也尝试消费剩余记录。
  flush();
  return NULL;
}

// 先标为运行中再创建文件写线程。
void OpsLogFile::start() {
  stopped = false;
  // 在线程可见运行标志后才启动消费循环。
  create("ops_log_file");
}

// 唤醒等待中的线程并等它处理完尾批。
void OpsLogFile::stop() {
  {
    // 通知和设置停止标志都在锁内，等待者重新取锁后才能检查标志。
    std::unique_lock lock(mutex);
    cond.notify_one();
    // 正常等待循环重新取得锁后会转入尾批处理。
    stopped = true;
  }
  // 在锁外等待线程退出，让它能再次取锁换出尾批。
  join();
}

// 仍在运行时先停写线程，再关闭文件流。
OpsLogFile::~OpsLogFile()
{
  // 已经停机的实例不再重复等待线程。
  if (!stopped) {
    stop();
  }
  file.close();
}

// 文件输出按待写字节数限流，返回成功只表示进入队列。
int OpsLogFile::log_json(req_state* s, bufferlist& bl)
{
  // 在同一把锁内检查容量并登记新记录，避免并发请求同时占用剩余额度。
  std::unique_lock lock(mutex);
  // 加入后恰好达到上限也会丢弃本条，正在写出的批次不计入此值。
  if (data_size + bl.length() >= max_data_size) {
    ldout(s->cct, 0) << "ERROR: RGW ops log file buffer too full, dropping log for txn: " << s->trans_id << dendl;
    return -1;
  }
  // 队列保存缓冲链副本，请求返回后写线程仍能访问内容。
  log_buffer.push_back(bl);
  // 累计 JSON 正文长度，不含写出时另补的换行。
  data_size += bl.length();
  // 记录和字节计数都更新后再通知消费者。
  cond.notify_all();
  return 0;
}

unsigned OpsLogFile::get_subsys() const {
  return dout_subsys;
}

// 每个 JSON 输出端各自持有一个可复用的格式化器。
JsonOpsLogSink::JsonOpsLogSink() {
  formatter = new JSONFormatter;
}

// 释放本输出端创建的格式化器。
JsonOpsLogSink::~JsonOpsLogSink() {
  delete formatter;
}

// 将本次格式化结果导出到独立缓冲链。
void JsonOpsLogSink::formatter_to_bl(bufferlist& bl)
{
  stringstream ss;
  formatter->flush(ss);
  const string& s = ss.str();
  bl.append(s);
}

// 串行使用共享格式化器，再交给具体输出端。
int JsonOpsLogSink::log(req_state* s, struct rgw_log_entry& entry)
{
  bufferlist bl;

  // 从构造字段到导出字节全程持锁，避免并发请求的 JSON 混写。
  lock.lock();
  // 先按统一字段约定生成本条 JSON。
  rgw_format_ops_log_entry(entry, formatter);
  // 在释放共享格式化器之前取出本次完整内容。
  formatter_to_bl(bl);
  // 导出后即可释放格式化锁，后续入队由各输出端自行同步。
  lock.unlock();

  // 返回具体输出端的接收结果。
  return log_json(s, bl);
}

// 为新连接写入数组起始符。
void OpsLogSocket::init_connection(bufferlist& bl)
{
  bl.append("[");
}

// 将积压上限交给套接字队列，并指定相邻记录之间的分隔符。
OpsLogSocket::OpsLogSocket(CephContext *cct, uint64_t _backlog) : OutputDataSocket(cct, _backlog)
{
  delim.append(",\n");
}

// 向套接字输出队列提交 JSON，不等待对端读取。
int OpsLogSocket::log_json(req_state* s, bufferlist& bl)
{
  // 底层超过积压上限时可直接丢弃，接口没有返回该结果。
  append_output(bl);
  return 0;
}

// 引用外层驱动指针，使后续请求能使用重载后的驱动。
OpsLogRados::OpsLogRados(rgw::sal::Driver* const& driver): driver(driver)
{
}

// 将二进制操作记录追加到按请求时间和桶信息命名的日志对象。
int OpsLogRados::log(req_state* s, struct rgw_log_entry& entry)
{
  // 运行时禁用 RADOS 输出时按跳过成功返回。
  if (!s->cct->_conf->rgw_ops_log_rados) {
    return 0;
  }
  bufferlist bl;
  // 使用带版本的二进制布局，保留完整对象键等字段。
  encode(entry, bl);

  struct tm bdt;
  // 取请求开始时间作为对象名的时间来源。
  time_t t = req_state::Clock::to_time_t(entry.time);
  // 配置决定日历字段按 UTC 还是本地时区展开。
  if (s->cct->_conf->rgw_log_object_name_utc)
    // 按 UTC 拆分请求时间，避免对象名受网关本地时区影响。
    gmtime_r(&t, &bdt);
  else
    // 未启用 UTC 时使用当前主机的本地时间。
    localtime_r(&t, &bdt);
  // 将桶实例和显示名称分别提供给两种占位符。
  string oid = render_log_object_name(s->cct->_conf->rgw_log_object_name, &bdt,
                                      entry.bucket_id, entry.bucket);
  // RADOS 驱动异步追加，提交报错才在此返回失败，成功不代表已经持久化。
  if (driver->log_op(s, oid, bl) < 0) {
    ldpp_dout(s, 0) << "ERROR: failed to log RADOS RGW ops log entry for txn: " << s->trans_id << dendl;
    return -1;
  }
  return 0;
}

// 请求收尾时分别处理用量聚合和逐请求操作日志。
int rgw_log_op(RGWREST* const rest, req_state *s, const RGWOp* op, OpsLogSink *olog)
{
  struct rgw_log_entry entry;
  string bucket_id;
  // 提前失败可能尚未选出操作，此时仍用占位名记账。
  string op_name = (op ? op->name() : "unknown");

  // 用量开关独立生效，后续操作日志过滤不会撤销本次计数。
  if (s->enable_usage_log)
    log_usage(s, op_name);

  // 禁用操作日志时无需继续收集请求字段。
  if (!s->enable_ops_log)
    return 0;

  // 列桶等无桶请求保留空的桶和对象字段。
  if (s->bucket_name.empty()) {
    /* this case is needed for, e.g., list_buckets */
  } else {
    // 明确报桶不存在或未得到有效桶句柄时都不能取实例标识。
    if (s->err.ret == -ERR_NO_SUCH_BUCKET ||
	rgw::sal::Bucket::empty(s->bucket.get())) {
      // 配置不记录缺失桶时直接结束，允许记录时留空实例标识。
      if (!s->cct->_conf->rgw_log_nonexistent_bucket) {
	ldout(s->cct, 5) << "bucket " << s->bucket_name << " doesn't exist, not logging" << dendl;
	return 0;
      }
      // 缺失桶也可按配置记录，但对象名模板的实例占位符会展开为空串。
      bucket_id = "";
    } else {
      // 正常桶取实例标识，区分同名桶的不同实例。
      bucket_id = s->bucket->get_bucket_id();
    }
    // 把租户纳入操作日志的桶名。
    entry.bucket = rgw_make_bucket_entry_name(s->bucket_tenant, s->bucket_name);

    // 非法 UTF-8 桶名使整个操作日志分支提前结束。
    if (check_utf8(entry.bucket.c_str(), entry.bucket.size()) != 0) {
      ldpp_dout(s, 5) << "not logging op on bucket with non-utf8 name" << dendl;
      return 0;
    }

    // 有对象时保留完整键，只有桶上下文时用短横线占位。
    if (!rgw::sal::Object::empty(s->object.get())) {
      entry.obj = s->object->get_key();
    } else {
      // 桶级操作没有对象键，使用占位符与实际键分开。
      entry.obj = rgw_obj_key("-");
    }

    // 记录请求状态中的对象大小，和实际传输量分别保存。
    entry.obj_size = s->obj_size;
  } /* !bucket empty */

  // 配置了来源字段就只查该字段，未配置时才用默认地址。
  if (s->cct->_conf->rgw_remote_addr_param.length())
    set_param_str(s, s->cct->_conf->rgw_remote_addr_param.c_str(),
		  entry.remote_addr);
  else
    set_param_str(s, "REMOTE_ADDR", entry.remote_addr);
  // 从请求环境补充客户端信息。
  set_param_str(s, "HTTP_USER_AGENT", entry.user_agent);
  // legacy apps are still using misspelling referer, such as curl -e option
  // 优先使用双写 r 的来源头，缺失时兼容传统拼法。
  if (s->info.env->exists("HTTP_REFERRER"))
    set_param_str(s, "HTTP_REFERRER", entry.referrer);
  else
    set_param_str(s, "HTTP_REFERER", entry.referrer);

  std::string uri;
  // 方法、原始 URI 和协议版本各自可缺，按存在情况拼接请求行。
  if (s->info.env->exists("REQUEST_METHOD")) {
    uri.append(s->info.env->get("REQUEST_METHOD"));
    uri.append(" ");
  }

  // 原始 URI 已包含查询部分，直接保留即可。
  if (s->info.env->exists("REQUEST_URI")) {
    uri.append(s->info.env->get("REQUEST_URI"));
  }

  /* Formerly, we appended QUERY_STRING to uri, but in RGW, QUERY_STRING is a
   * substring of REQUEST_URI--appending qs to uri here duplicates qs to the
   * ops log */

  // 只有提供协议版本时才附加 HTTP 后缀。
  if (s->info.env->exists("HTTP_VERSION")) {
    uri.append(" ");
    uri.append("HTTP/");
    uri.append(s->info.env->get("HTTP_VERSION"));
  }

  entry.uri = std::move(uri);

  entry.op = op_name;
  // 操作对象存在时允许它补入专属数据，例如批量删除的逐项结果。
  if (op) {
    // 批量删除实现会将已收集的逐项结果移入此记录。
    op->write_ops_log_entry(entry);
  }

  // 认证成功建立身份对象后，由身份实现填入认证细节。
  if (s->auth.identity) {
    entry.identity_type = s->auth.identity->get_identity_type();
    // 身份实现可补充密钥标识、角色或作用域等特有字段。
    s->auth.identity->write_ops_log_entry(entry);
  } else {
    // 没有身份对象时显式标为未知来源。
    entry.identity_type = TYPE_NONE;
  }

  // 将声明移交给本条记录，后续不应再依赖请求中的原列表内容。
  if (! s->token_claims.empty()) {
    entry.token_claims = std::move(s->token_claims);
  }

  /* custom header logging */
  // 非 REST 调用可传空指针，此时跳过自定义头收集。
  if (rest) {
    // 配置启用头记录后才扫描环境表。
    if (rest->log_x_headers()) {
      for (const auto& iter : s->info.env->get_map()) {
	// 只复制命中配置的键值，未选中的环境项不进入日志。
	if (rest->log_x_header(iter.first)) {
	  entry.x_headers.insert(
	    rgw_log_entry::headers_map::value_type(iter.first, iter.second));
	}
      }
    }
  }

  // 请求者、对象 ACL 所有者和桶所有者可能不同，分别记录。
  entry.user = s->user->get_id().to_str();
  entry.object_owner = s->object_acl.get_owner().id;
  entry.bucket_owner = s->bucket_owner.id;

  // 先取普通连接的双向计数，再按操作方向补入 RDMA 字节数。
  uint64_t bytes_sent = ACCOUNTING_IO(s)->get_bytes_sent();
  uint64_t bytes_received = ACCOUNTING_IO(s)->get_bytes_received();
  // 读对象时网关是发送方，写对象时网关是接收方。
  if (s->op_type == RGW_OP_GET_OBJ) {
    bytes_sent += s->rdma_bytes_transferred;
  // 写对象的 RDMA 数据补在接收方向，其他操作不额外累加。
  } else if (s->op_type == RGW_OP_PUT_OBJ) {
    bytes_received += s->rdma_bytes_transferred;
  }

  // 同时保留请求起点和截至记日志时的耗时。
  entry.time = s->time;
  entry.total_time = s->time_elapsed();
  entry.bytes_sent = bytes_sent;
  entry.bytes_received = bytes_received;
  // 已有 HTTP 状态按十进制保存，缺省时日志使用 200。
  if (s->err.http_ret) {
    char buf[16];
    snprintf(buf, sizeof(buf), "%d", s->err.http_ret);
    entry.http_status = buf;
  } else {
    // 未设置状态时只给日志填入默认成功码，不修改请求返回值。
    entry.http_status = "200"; // default
  }
  // 服务错误码、桶实例和事务标识分别用于解释结果和关联请求。
  entry.error_code = s->err.err_code;
  entry.bucket_id = bucket_id;
  entry.trans_id = s->trans_id;
  // 配置了输出端才转交记录，返回值只反映本次日志调用。
  if (olog) {
    // 直接返回输出端结果，普通请求收尾路径不会据此重做对象操作。
    return olog->log(s, entry);
  }
  return 0;
}

list<rgw_log_entry> rgw_log_entry::generate_test_instances()
{
  list<rgw_log_entry> o;
  rgw_log_entry e;
  e.object_owner = parse_owner("object_owner");
  e.bucket_owner = parse_owner("bucket_owner");
  e.bucket = "bucket";
  e.remote_addr = "1.2.3.4";
  e.user = "user";
  e.obj = rgw_obj_key("obj");
  e.uri = "http://uri/bucket/obj";
  e.http_status = "200";
  e.error_code = "error_code";
  e.bytes_sent = 1024;
  e.bytes_received = 512;
  e.obj_size = 2048;
  e.user_agent = "user_agent";
  e.referrer = "referrer";
  e.bucket_id = "10";
  e.trans_id = "trans_id";
  e.identity_type = TYPE_RGW;
  e.account_id = "account_id";
  e.role_id = "role_id";
  o.push_back(std::move(e));
  o.emplace_back();
  return o;
}

void rgw_log_entry::dump(Formatter *f) const
{
  f->dump_string("object_owner", to_string(object_owner));
  f->dump_string("bucket_owner", to_string(bucket_owner));
  f->dump_string("bucket", bucket);
  f->dump_stream("time") << time;
  f->dump_string("remote_addr", remote_addr);
  f->dump_string("user", user);
  f->dump_stream("obj") << obj;
  f->dump_string("op", op);
  f->dump_string("uri", uri);
  f->dump_string("http_status", http_status);
  f->dump_string("error_code", error_code);
  f->dump_unsigned("bytes_sent", bytes_sent);
  f->dump_unsigned("bytes_received", bytes_received);
  f->dump_unsigned("obj_size", obj_size);
  f->dump_stream("total_time") << total_time;
  f->dump_string("user_agent", user_agent);
  f->dump_string("referrer", referrer);
  f->dump_string("bucket_id", bucket_id);
  f->dump_string("trans_id", trans_id);
  f->dump_unsigned("identity_type", identity_type);
  if (!account_id.empty()) {
    f->dump_string("account_id", account_id);
  }
  if (!role_id.empty()) {
    f->dump_string("role_id", role_id);
  }
  if (keystone_scope.has_value()) {
    keystone_scope->dump(f);
  }
}
