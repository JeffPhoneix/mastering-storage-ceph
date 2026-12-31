// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/**
 * All operations via the rados gateway are carried out by
 * small classes known as RGWOps. This class contains a req_state
 * and each possible command is a subclass of this with a defined
 * execute() method that does whatever the subclass name implies.
 * These subclasses must be further subclassed (by interface type)
 * to provide additional virtual methods such as send_response or get_params.
 */

#pragma once

#include <cstdint>
#include <limits.h>

#include <array>
#include <memory>
#include <span>
#include <string>
#include <set>
#include <map>
#include <vector>

#include <boost/optional.hpp>
#include <boost/utility/in_place_factory.hpp>
#include <boost/function.hpp>
#include <boost/container/flat_map.hpp>
#include <boost/asio/deadline_timer.hpp>

#include "common/armor.h"
#include "common/mime.h"
#include "common/utf8.h"
#include "common/ceph_json.h"
#include "common/ceph_time.h"

#include "rgw_cksum.h"
#include "rgw_common.h"
#include "rgw_dmclock.h"

struct rgw_crypt_src_identity;
#include "rgw_sal.h"
#include "driver/rados/rgw_user.h"
#include "rgw_bucket.h"
#include "rgw_acl.h"
#include "rgw_cors.h"
#include "rgw_quota.h"
#include "rgw_putobj.h"
#include "rgw_sal.h"
#include "rgw_compression_types.h"
#include "rgw_log.h"

#include "rgw_lc.h"
#include "rgw_tag.h"
#include "rgw_object_lock.h"
#include "cls/rgw/cls_rgw_client.h"
#include "rgw_public_access.h"
#include "rgw_bucket_encryption.h"
#include "rgw_tracer.h"

#include "include/ceph_assert.h"

struct req_state;
class RGWOp;
class RGWRados;
class RGWMultiCompleteUpload;
class RGWPutObj_Torrent;
class RGWMultiDelObject;

namespace rgw::auth::registry { class StrategyRegistry; }

// 将需要主站裁决的请求连同有效所有者和可选正文转发，保留远端错误供协议层应答。
int rgw_forward_request_to_master(const DoutPrefixProvider* dpp,
                                  const rgw::SiteConfig& site,
                                  const rgw_owner& effective_owner,
                                  bufferlist* indata, JSONParser* jp,
                                  const req_info& req, rgw_err& err,
                                  optional_yield y);

// 从桶属性还原 ACL，复制源可传入自己的桶所有者和属性。
int rgw_op_get_bucket_policy_from_attr(const DoutPrefixProvider *dpp,
                                       CephContext *cct,
                                       rgw::sal::Driver* driver,
                                       const rgw_user& bucket_owner,
                                       std::map<std::string, bufferlist>& bucket_attrs,
                                       RGWAccessControlPolicy& policy,
                                       optional_yield y);

// 依次返回策略是否引用已有对象标签、资源标签，调用者据此决定是否额外读标签。
std::tuple<bool, bool> rgw_check_policy_condition(const DoutPrefixProvider *dpp, req_state* s, bool check_obj_exist_tag=true);

// 把桶标签加入本次 IAM 求值环境，供资源标签条件匹配。
int rgw_iam_add_buckettags(const DoutPrefixProvider *dpp, req_state* s);

// 结合区域组和用户默认值补全建桶的放置规则。
int select_bucket_placement(const DoutPrefixProvider* dpp,
                            const RGWZoneGroup& zonegroup,
                            const RGWUserInfo& user,
                            rgw_placement_rule& rule);

// 按所有者身份加载配额，跨用户写桶时以桶所有者为准。
int get_owner_quota_info(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                rgw::sal::Driver* driver,
                                const rgw_owner& owner,
                                RGWQuota& quotas);

// 协议处理器在请求期间共享驱动与请求状态，具体操作通过它完成身份认证和错误映射。
class RGWHandler {
protected:
  // 借用网关选定的存储驱动，具体桶和对象由请求状态持有。
  rgw::sal::Driver* driver{nullptr};
  // 认证、路由和操作共同读写这一请求的身份、目标与响应状态。
  req_state *s{nullptr};

  // 先构建桶策略再填充 IAM 环境，缺少策略数据时按拒绝访问处理。
  int do_init_permissions(const DoutPrefixProvider *dpp, optional_yield y);
  // 只需桶权限时复用已读结果，否则按操作的预取提示加载对象策略。
  int do_read_permissions(RGWOp* op, bool only_bucket, optional_yield y);

public:
  RGWHandler() {}
  virtual ~RGWHandler();

  // 将处理器绑定到当前请求，协议实现还可使用客户端输入输出接口。
  virtual int init(rgw::sal::Driver* driver,
                   req_state* _s,
                   rgw::io::BasicClient* cio);

  // 允许协议在重定目标前预装桶权限，默认无需额外读取。
  virtual int init_permissions(RGWOp*, optional_yield y) {
    return 0;
  }

  // 默认把原操作交回调用者，覆盖实现可根据桶配置改选操作。
  virtual int retarget(RGWOp* op, RGWOp** new_op, optional_yield) {
    *new_op = op;
    return 0;
  }

  // 确定最终操作后再加载其需要的权限数据。
  virtual int read_permissions(RGWOp* op, optional_yield y) = 0;
  // 识别请求者身份，资源访问权由操作随后检查。
  virtual int authorize(const DoutPrefixProvider* dpp, optional_yield y) = 0;
  // 身份确定后再解析依赖当前用户的租户和资源信息。
  virtual int postauth_init(optional_yield y) = 0;
  // 允许协议改写错误码并提供错误正文。
  virtual int error_handler(int err_no, std::string* error_content, optional_yield y);
  virtual void dump(const std::string& code, const std::string& message) const {}

  // 默认参与配额初始化，特殊协议可明确跳过。
  virtual bool supports_quota() {
    return true;
  }
};



// 若客户端等待继续上传的许可，先发送继续响应，再输出桶信息。
void rgw_bucket_object_pre_exec(req_state *s);

namespace dmc = rgw::dmclock;

// 按字节上限读取整个请求体，同时返回状态码和数据，默认接受分块传输。
std::tuple<int, bufferlist > rgw_rest_read_all_input(req_state *s,
                                        const uint64_t max_len,
                                        const bool allow_chunked=true);

// 将有大小上限的 JSON 正文解码到调用者的对象，可另行区分空正文。
template <class T>
int rgw_rest_get_json_input(CephContext *cct, req_state *s, T& out,
			    uint64_t max_len, bool *empty)
{
  // 先清除空正文标记，读取失败或非空坏数据都不应被当作缺省输入。
  if (empty)
    *empty = false;

  int rv = 0;
  bufferlist data;
  // 先收齐正文，避免把传输错误误报成 JSON 语法错误。
  std::tie(rv, data) = rgw_rest_read_all_input(s, max_len);
  // 读取失败保留原错误码，不再尝试解码。
  if (rv < 0) {
    return rv;
  }

  // 零字节也返回参数错误，只有这一分支会把可选标记置真。
  if (!data.length()) {
    if (empty) {
      *empty = true;
    }

    return -EINVAL;
  }

  JSONParser parser;

  // 非空正文必须先通过语法解析，之后才按目标类型解释字段。
  if (!parser.parse(data)) {
    return -EINVAL;
  }

  try {
      // 交给目标类型的解码逻辑填充输出，失败时这里没有回滚已填字段。
      decode_json_obj(out, &parser);
  } catch (JSONDecoder::err& e) {
      // 将字段解码异常统一映射为无效参数。
      return -EINVAL;
  }

  return 0;
}

// So! Now and then when we try to update bucket information, the
// bucket has changed during the course of the operation. (Or we have
// a cache consistency problem that Watch/Notify isn't ruling out
// completely.)
//
// When this happens, we need to update the bucket info and try
// again. We have, however, to try the right *part* again.  We can't
// simply re-send, since that will obliterate the previous update.
//
// Thus, callers of this function should include everything that
// merges information to be changed into the bucket information as
// well as the call to set it.
//
// The called function must return an integer, negative on error. In
// general, they should just return op_ret.
// 仅重试桶信息的合并和写回，回调每次都要基于当前桶状态重新计算修改。
template<typename F, typename B=rgw::sal::Bucket>
int retry_raced_bucket_write(const DoutPrefixProvider *dpp,
                             B* b,
                             const F &f,
                             optional_yield y) {
  // 先用现有桶信息写一次，成功或普通错误都省去刷新。
  auto r = f();
  // 仅当上次结果为版本冲突时再进入一轮，首次尝试之外最多刷新十五次。
  for (auto i = 0u; i < 15u && r == -ECANCELED; ++i) {
    // 刷新结果覆盖旧错误，刷新本身若也返回冲突会消耗一轮重试。
    r = b->try_refresh_info(dpp, nullptr, y);
    // 刷新成功才重新合并，避免拿过时的完整属性集覆盖并发改动。
    if (r >= 0) {
      r = f();
    }
  }
  // 返回最后一次刷新或写入的结果，耗尽轮次仍可能是冲突。
  return r;
}

/**
 * Provide the base class for all ops.
 */
// 每个操作封装从请求准备到协议应答的状态，执行结果保存在操作实例中。
class RGWOp : public DoutPrefixProvider {
protected:
  // 借用当前请求，派生操作通过它访问认证身份、桶和目标对象。
  req_state *s;
  // 保留分派本操作的协议处理器，供默认认证和错误处理使用。
  RGWHandler *dialect_handler;
  // 通过存储抽象层创建读写对象，具体后端由请求入口传入。
  rgw::sal::Driver* driver;
  // 没有可用的全局跨域规则时保持空值。
  std::optional<RGWCORSRule> optional_global_cors;
  // 保存当前桶解码后的跨域规则集。
  RGWCORSConfiguration bucket_cors;
  // 区分是否存在跨域配置与某条规则是否匹配请求。
  bool cors_exist;
  // 汇合驱动默认值、桶所有者及桶级覆盖值，供写入前后检查。
  RGWQuota quota;
  // 执行函数没有返回值，协议应答从这里取得操作结果。
  int op_ret;
  // 取走请求中的签名完成器并校验正文，再次调用时不会重复消费。
  int do_aws4_auth_completion();
  // 防止同一操作被重复绑定到其他请求状态。
  bool init_called = false;

  // 系统请求等可跳过配额加载，显式桶配额优先于所有者的默认桶配额。
  virtual int init_quota();

  // 整体读取正文并触发签名收尾，返回的状态仅来自读取操作。
  std::tuple<int, bufferlist> read_all_input(req_state *s,
                                             const uint64_t max_len,
                                             const bool allow_chunked=true) {

    int rv = 0;
    bufferlist data;
    // 此处没有转发分块开关，底层使用默认允许分块的参数。
    std::tie(rv, data) = rgw_rest_read_all_input(s, max_len);
    // 成功读完才调用完成器，这里的返回值未覆盖读取结果。
    if (rv >= 0) {
      do_aws4_auth_completion();
    }

    // 移交正文缓冲区，调用者仍需先判断读取状态。
    return std::make_tuple(rv, std::move(data));
  }

  // JSON 包装层在解析成功后才尝试结束签名校验。
  template <class T>
  int get_json_input(CephContext *cct, req_state *s, T& out,
                     uint64_t max_len, bool *empty) {
    // 保留空正文标志和解码错误，方便协议按输入缺失或非法分别处理。
    int r = rgw_rest_get_json_input(cct, s, out, max_len, empty);
    // 此处不传播完成器的错误，流式 PUT 在执行阶段另行检查其返回值。
    if (r >= 0) {
      do_aws4_auth_completion();
    }
    return r;
  }

public:
  // 构造时尚未绑定请求，初始零值不能说明存储操作已成功。
  RGWOp()
    : s(nullptr),
      dialect_handler(nullptr),
      driver(nullptr),
      cors_exist(false),
      op_ret(0) {
  }

  virtual ~RGWOp() override;

  // 让请求框架在执行和应答后读取操作结果。
  int get_ret() const { return op_ret; }
  // 返回借用的请求状态，初始化之前可能为空。
  req_state* get_req_state() const { return s; }
  // 请求尚未绑定时直接返回空指针，用户对象仍由请求持有。
  rgw::sal::User* get_user() const { return s ? s->user.get() : nullptr; }

  // 操作鉴权前准备公共状态，派生类可先解析影响权限判断的参数。
  virtual int init_processing(optional_yield y) {
    // 仅对支持配额的协议加载限制。
    if (dialect_handler->supports_quota()) {
      // 保存配额读取结果，失败时把原错误交回请求框架。
      op_ret = init_quota();
      if (op_ret < 0)
        return op_ret;
    }

    return 0;
  }

  // 首次初始化建立操作、驱动和协议处理器之间的借用关系。
  virtual void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *dialect_handler) {
    // 后续初始化不替换已经绑定的指针。
    if (init_called) return;
    this->driver = driver;
    init_called = true;
    this->s = s;
    this->dialect_handler = dialect_handler;
  }
  // 从桶属性加载跨域规则并记录是否配置。
  int read_bucket_cors();
  // 为协议请求准备全局跨域规则。
  int read_global_cors();
  // 匹配来源和方法后填充允许头、暴露头及缓存秒数。
  bool generate_cors_headers(std::string& origin, std::string& method, std::string& headers, std::string& exp_headers, unsigned *max_age);

  /* Enforce CORS policy for cross-origin non-preflight requests.
   *
   * The check is skipped when:
   *  - no Origin header is present
   *  - getting a preflight request (handled entirely by RGWOptionsCORS)
   *  - no bucket/global CORS configuration exists
   */
  // 对普通跨域请求执行规则检查，预检交给独立的 OPTIONS 操作。
  int verify_cors_match();

  // 协议可在进入执行阶段前拒绝不合法的参数组合。
  virtual int verify_params() { return 0; }
  // 默认读取权限时不预取正文，需要返回内容的操作可覆盖。
  virtual bool prefetch_data() { return false; }

  /* Authenticate requester -- verify its identity.
   *
   * NOTE: typically the procedure is common across all operations of the same
   * dialect (S3, Swift API). However, there are significant exceptions in
   * both APIs: browser uploads, /info and OPTIONS handlers. All of them use
   * different, specific authentication schema driving the need for per-op
   * authentication. The alternative is to duplicate parts of the method-
   * dispatch logic in RGWHandler::authorize() and pollute it with a lot
   * of special cases. */
  // 常规操作复用协议认证，表单上传等可改用专门的认证流程。
  virtual int verify_requester(const rgw::auth::StrategyRegistry& auth_registry, optional_yield y) {
    /* TODO(rzarzynski): rename RGWHandler::authorize to generic_authenticate. */
    return dialect_handler->authorize(this, y);
  }
  // 按具体资源和动作判断已认证身份是否有权执行。
  virtual int verify_permission(optional_yield y) = 0;
  // 检查用户操作掩码能否覆盖本操作要求的类别。
  virtual int verify_op_mask();
  // 参数和权限通过后才进入执行前钩子。
  virtual void pre_exec() {}
  // 执行具体业务，提前退出时也要为应答保留结果。
  virtual void execute(optional_yield y) = 0;
  // 由协议实现把操作结果转换为客户端响应。
  virtual void send_response() {}
  // 请求框架的收尾入口默认只发响应，存储写入由执行阶段完成。
  virtual void complete() {
    send_response();
  }
  // 返回供请求框架识别的操作短名。
  virtual const char* name() const = 0;
  // 未声明具体类型的操作使用未知枚举值。
  virtual RGWOpType get_type() { return RGW_OP_UNKNOWN; }
  // 用请求方法和短名构造规范操作名，缺少方法时仍可生成名称。
  virtual std::string canonical_name() const {
    return fmt::format("REST.{}.{}",
        s->info.method != nullptr ? s->info.method : "UNKNOWN",
        name());
  }
  // by default we log all bucket operations
  // 默认仅在请求已经关联桶时记录桶操作。
  virtual bool always_do_bucket_logging() const {
    return s->bucket != nullptr;
  }

  // 默认不额外要求操作类别，写入等子类会指定所需权限位。
  virtual uint32_t op_mask() { return 0; }

  // 将操作错误交给当前协议决定响应内容。
  virtual int error_handler(int err_no, std::string *error_content, optional_yield y);

  // implements DoutPrefixProvider
  std::ostream& gen_prefix(std::ostream& out) const override;
  CephContext* get_cct() const override { return s->cct; }
  unsigned get_subsys() const override { return ceph_subsys_rgw; }

  // 未专门分类的操作进入元数据调度队列。
  virtual dmc::client_id dmclock_client() { return dmc::client_id::metadata; }
  // 默认每次请求计一个调度成本单位。
  virtual dmc::Cost dmclock_cost() { return 1; }
  virtual void write_ops_log_entry(rgw_log_entry& entry) const {};
};

// 复用统一应答实现，派生操作只需提供业务结果。
class RGWDefaultResponseOp : public RGWOp {
public:
  void send_response() override;
};

// 读取过滤器依次转发数据、尾部刷新和范围调整，供读取及复制源共用。
class RGWGetObj_Filter : public RGWGetDataCB
{
protected:
  // 下游由组装过滤链的调用者管理，空指针表示链尾。
  RGWGetObj_Filter *next{nullptr};
public:
  RGWGetObj_Filter() {}
  explicit RGWGetObj_Filter(RGWGetObj_Filter *next): next(next) {}
  ~RGWGetObj_Filter() override {}
  /**
   * Passes data through filter.
   * Filter can modify content of bl.
   * When bl_len == 0 , it means 'flush
   */
  // 把当前缓冲区内的片段交给下游，直接向上返回其处理结果。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    if (next) {
      return next->handle_data(bl, bl_ofs, bl_len);
    }
    // 没有下游时无需继续传送。
    return 0;
  }
  /**
   * Flushes any cached data. Used by RGWGetObjFilter.
   * Return logic same as handle_data.
   */
  // 输入结束后沿链刷新缓存，下游失败由调用者处理。
  virtual int flush() {
    if (next) {
      return next->flush();
    }
    return 0;
  }
  /**
   * Allows filter to extend range required for successful filtering
   */
  // 允许下游按解密或解压所需的完整块扩展读取范围。
  virtual int fixup_range(off_t& ofs, off_t& end) {
    if (next) {
      return next->fixup_range(ofs, end);
    }
    return 0;
  }
};

// 把可复用缓冲区的读取回调适配成接管缓冲区的写入处理器。
class DataProcessorFilter : public RGWGetObj_Filter
{
  // 借用写入端，默认构造后须在首次回调前设置。
  rgw::sal::DataProcessor* processor;
  // 按已成功交付的字节累计输出偏移，起点为零。
  off_t ofs = 0;

public:
  DataProcessorFilter() {}
  explicit DataProcessorFilter(rgw::sal::DataProcessor* proc) : processor(proc) {}
  ~DataProcessorFilter() override {}

  // 替换下游不会重置已经累计的偏移。
  void set_processor(rgw::sal::DataProcessor* proc) {
    processor = proc;
  }

  // 每次只交付回调指定的字节区间，原缓冲区仍可由读取端复用。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    // DataProcessor requires ownership of the entire bufferlist.
    // RGWGetObj_Filter, however, may reuse the original bufferlist after this call.
    // To avoid unintended side effects, we create a copy of the relevant portion.
    // Note: bl_ofs is the offset into this bufferlist, not an object offset.
    bufferlist copy_bl;
    // 从缓冲区内部偏移截取本次片段，不能用累计输出位置切片。
    bl.begin(bl_ofs).copy(bl_len, copy_bl);

    // 移交独立的缓冲列表，处理器看到的是连续输出流中的位置。
    int ret = processor->process(std::move(copy_bl), ofs);
    // 失败立即上报，避免把未接受的片段计入进度。
    if (ret < 0) return ret;
    // 成功后推进字节位置，并向读取方返回本次消费量。
    ofs += bl_len;
    return bl_len;
  }

  // 用空缓冲和当前末尾位置冲刷处理链，后续仍需由写入方提交对象。
  int flush() override {
    return processor->process({}, ofs);
  }
};

// GET 与 HEAD 共用对象读取状态，是否取正文由协议分派时指定。
class RGWGetObj : public RGWOp {
protected:
  // 原始范围头供预取决策和后续字节区间解析共用。
  const char *range_str;
  // 仅在指定时间之后发生修改时返回内容。
  const char *if_mod;
  // 限制读取期间允许的最后修改时间。
  const char *if_unmod;
  // 要求当前对象的实体标签匹配所给条件。
  const char *if_match{nullptr};
  // 实体标签命中排除条件时不返回通常的对象正文。
  const char *if_nomatch{nullptr};
  // 跨区域比较修改顺序时附带来源区域标识。
  uint32_t mod_zone_id;
  // 配合修改时间与区域标识传给底层的放置组版本。
  uint64_t mod_pg_ver;
  // 从对象中开始读取的逻辑字节位置。
  off_t ofs;
  // 当前响应需要传送的总字节数，范围读可能小于对象长度。
  uint64_t total_len;
  // 客户端要求的范围起点，后缀范围还需结合对象大小换算。
  off_t start;
  // 范围终点包含在内，初值负一表示尚未限定末字节。
  off_t end;
  // 保存解析后的修改时间条件，供非空条件指针引用。
  ceph::real_time mod_time;
  // 由对象读取返回的最后修改时间。
  ceph::real_time lastmod;
  // 保存未修改条件的时间值，与实际修改时间分开。
  ceph::real_time unmod_time;
  // 未设置相应时间条件时传空指针，避免把零时刻当作条件。
  ceph::real_time *mod_ptr;
  ceph::real_time *unmod_ptr;
  // 保存读取到的对象属性，解密、解压及清单展开依赖这些信息。
  rgw::sal::Attrs attrs;
  // 请求种子时返回派生的种子信息。
  bool get_torrent = false;
  // 仅需要对象头时关闭正文传输和常规预取。
  bool get_data;
  // 标记是否按部分内容构造响应。
  bool partial_content;
  // 由协议决定能否忽略不合法的范围头。
  bool ignore_invalid_range;
  // 预取判断可能提前解析范围，记录解析状态供后续复用。
  bool range_parsed;
  // 请求清单本身时跳过分段展开。
  bool skip_manifest;
  // 特定读取路径可跳过解密，保留存储形式的数据。
  bool skip_decrypt{false};
  // 标识同步请求对已转入云层对象的处理要求。
  bool sync_cloudtiered{false};
  // 执行开始时按最小回收等待时间的一半计算时刻，当前数据回调已停用延迟回收。
  utime_t gc_invalidate_time;
  // 区分静态清单与普通对象的响应处理。
  bool is_slo;
  // 保存拼接大对象使用的实体标签。
  std::string lo_etag;
  // 标记网关间使用的扩展状态查询。
  bool rgwx_stat; /* extended rgw stat operation */
  // 读取准备完成后保存实际对象实例，供协议返回版本信息。
  std::string version_id;
  // 同步读取携带的目标区域信息用于判断复制路径。
  rgw_zone_set_entry dst_zone_trace;

  // compression attrs
  // 压缩块映射用来把逻辑读范围换算为后端范围。
  RGWCompressionInfo cs_info;
  // 块编号在构造时都置零，实际读取范围还会由过滤链调整。
  off_t first_block, last_block;
  // 缓冲区间的偏移和长度均从零开始。
  off_t q_ofs, q_len;
  // 构造时还未收到首段数据，累计位置从零开始。
  bool first_data;
  uint64_t cur_ofs;
  // 操作实例持有的缓冲列表，独立于每次回调传入的片段。
  bufferlist waiting;
  // 保存本次资源鉴权使用的 IAM 动作。
  rgw::IAM::action_t action{};

  // 分别记录能否向请求者暴露保留规则和法律保留状态。
  bool get_retention;
  bool get_legal_hold;

  // optional partNumber param for s3
  // 按分片号读取时只返回目标片段，缺省读取整个对象或指定范围。
  std::optional<int> multipart_part_num;
  // PartsCount response when partNumber is specified
  // 协议响应可同时告知整个上传包含的分片数。
  std::optional<int> multipart_parts_count;
  // Content-Range for a partNumber read: the part's plaintext offset + object size.
  // 用分片在明文中的偏移和完整对象长度构造范围响应。
  std::optional<uint64_t> multipart_part_ofs;
  std::optional<uint64_t> multipart_full_obj_size;

  // For AEAD encryption ciphers: preserve original encrypted size before plaintext conversion.
  // Used by decrypt filter for range clamping. For non-AEAD modes, equals s->obj_size.
  // 转换成明文长度前保留密文边界，供解密过滤器限制实际读取范围。
  off_t encrypted_obj_size{0};

  // 解析公共读取参数及时间条件，供执行阶段复用。
  int init_common();
public:
  // 初始按无条件、无指定终点且不取正文准备，协议再按请求开启相应选项。
  RGWGetObj() {
    range_str = NULL;
    if_mod = NULL;
    if_unmod = NULL;
    if_match = NULL;
    if_nomatch = NULL;
    mod_zone_id = 0;
    mod_pg_ver = 0;
    start = 0;
    ofs = 0;
    total_len = 0;
    end = -1;
    mod_ptr = NULL;
    unmod_ptr = NULL;
    get_data = false;
    partial_content = false;
    range_parsed = false;
    skip_manifest = false;
    is_slo = false;
    first_block = 0;
    last_block = 0;
    q_ofs = 0;
    q_len = 0;
    first_data = true;
    cur_ofs = 0;
    get_retention = false;
    get_legal_hold = false;
 }

  // 只对需要正文的普通读取考虑预取，带范围头时先解析并关闭预取。
  bool prefetch_data() override;

  // 分派 GET 和 HEAD 时显式选择是否发送数据。
  void set_get_data(bool get_data) {
    this->get_data = get_data;
  }

  // 按对象版本及所请求的属性确定读取权限。
  // 预取提示只影响加载方式，不能替代资源授权。
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 准备对象读取并按清单、压缩及加密状态组装回调链。
  void execute(optional_yield y) override;
  // 解析请求范围，最终边界仍需结合实际对象长度确定。
  int parse_range();
  // 用分段所在桶的权限和目录项读取与请求范围重叠的部分。
  int read_user_manifest_part(
    rgw::sal::Bucket* bucket,
    const rgw_bucket_dir_entry& ent,
    const RGWAccessControlPolicy& bucket_acl,
    const boost::optional<rgw::IAM::Policy>& bucket_policy,
    const off_t start_ofs,
    const off_t end_ofs,
    bool swift_slo);
  // 动态清单按前缀列举对象并拼接相应片段。
  int handle_user_manifest(const char *prefix, optional_yield y);
  // 静态清单按持久化条目顺序读取分段。
  int handle_slo_manifest(bufferlist& bl, optional_yield y);

  // 接收过滤后的缓冲区片段并交给协议响应端。
  int get_data_cb(bufferlist& bl, off_t ofs, off_t len);

  // 由具体协议读取条件头及对象选择参数。
  virtual int get_params(optional_yield y) = 0;
  // 正文发送发生错误时由协议决定如何结束响应。
  virtual int send_response_data_error(optional_yield y) = 0;
  // 只发送回调指定的缓冲区区间，错误沿读取链返回。
  virtual int send_response_data(bufferlist& bl, off_t ofs, off_t len) = 0;

  const char* name() const override { return "get_obj"; }
  std::string canonical_name() const override {
    // 种子下载使用独立的操作名，普通对象和范围读共用对象名称。
    if (get_torrent) {
      return fmt::format("REST.{}.TORRENT", s->info.method);
    }
    return fmt::format("REST.{}.OBJECT", s->info.method);
  }
  RGWOpType get_type() override { return RGW_OP_GET_OBJ; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  // 默认不额外检查协议特有的对象过期语义。
  virtual bool need_object_expiration() { return false; }
  /**
   * calculates filter used to decrypt RGW objects data
   */
  // 默认不增加解密层，派生实现可根据对象清单包装回调。
  virtual int get_decrypt_filter(std::unique_ptr<RGWGetObj_Filter>* filter, RGWGetObj_Filter* cb, bufferlist* manifest_bl) {
    *filter = nullptr;
    return 0;
  }

  // get lua script to run as a "get object" filter
  // 装载可选的读取脚本，输出继续传给下游回调。
  int get_lua_filter(std::unique_ptr<RGWGetObj_Filter>* filter,
      RGWGetObj_Filter* cb);

  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
};

// 读取链末端借用当前操作，将过滤结果转回协议发送路径。
class RGWGetObj_CB : public RGWGetObj_Filter
{
  RGWGetObj *op;
public:
  explicit RGWGetObj_CB(RGWGetObj *_op) : op(_op) {}
  ~RGWGetObj_CB() override {}

  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override {
    // 保留片段在当前缓冲区中的起点与长度，并向上返回消费结果。
    return op->get_data_cb(bl, bl_ofs, bl_len);
  }
};

// 读取指定对象版本的标签，保存编码结果及属性是否存在的标记。
class RGWGetObjTags : public RGWOp {
 protected:
  bufferlist tags_bl;
  bool has_tags{false};
 public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void pre_exec() override;

  // 协议把标签缓冲区转换为客户端要求的表示。
  virtual void send_response_data(bufferlist& bl) = 0;
  const char* name() const override { return "get_obj_tags"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT_TAGGING", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  RGWOpType get_type() override { return RGW_OP_GET_OBJ_TAGGING; }

};

// 只更新对象的标签属性，正文仍由原对象提供。
class RGWPutObjTags : public RGWOp {
 protected:
  // 暂存协议解析并编码后的标签集。
  bufferlist tags_bl;
 public:
  // 写当前对象与写指定版本需要检查相应的标签权限。
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  virtual void send_response() override = 0;
  // 由协议解析并验证标签正文。
  virtual int get_params(optional_yield y) = 0;
  const char* name() const override { return "put_obj_tags"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT_TAGGING", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  RGWOpType get_type() override { return RGW_OP_PUT_OBJ_TAGGING; }

};

// 删除指定对象的标签属性，保留对象本身。
class RGWDeleteObjTags: public RGWOp {
 public:
  void pre_exec() override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  const char* name() const override { return "delete_obj_tags"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT_TAGGING", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  RGWOpType get_type() override { return RGW_OP_DELETE_OBJ_TAGGING;}
};

// 从桶属性读取标签，用存在标志区分缺失与已编码的集合。
class RGWGetBucketTags : public RGWOp {
protected:
  bufferlist tags_bl;
  bool has_tags{false};
public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void pre_exec() override;

  virtual void send_response_data(bufferlist& bl) = 0;
  const char* name() const override { return "get_bucket_tags"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.TAGGING", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_TAGGING; }
};

// 修改桶标签时同时保留本地编码和转发给主站的输入。
class RGWPutBucketTags : public RGWOp {
protected:
  // 作为桶标签属性保存的二进制内容。
  bufferlist tags_bl;
  // 主站转发需要客户端原始请求体。
  bufferlist in_data;
public:
  int verify_permission(optional_yield y) override;
  // 桶写入冲突时重新合并标签，避免覆盖其他桶属性的并发修改。
  void execute(optional_yield y) override;

  virtual void send_response() override = 0;
  virtual int get_params(const DoutPrefixProvider *dpp, optional_yield y) = 0;
  const char* name() const override { return "put_bucket_tags"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.TAGGING", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_TAGGING; }
};

// 从桶属性中移除标签，冲突后按刷新结果重新执行删除。
class RGWDeleteBucketTags : public RGWOp {
public:
  void pre_exec() override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  const char* name() const override { return "delete_bucket_tags"; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  RGWOpType get_type() override { return RGW_OP_DELETE_BUCKET_TAGGING;}
};

struct rgw_sync_policy_group;

// 查询桶的复制策略，由协议转换为复制规则响应。
class RGWGetBucketReplication : public RGWOp {
public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  void pre_exec() override;

  virtual void send_response_data() = 0;
  const char* name() const override { return "get_bucket_replication"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.REPLICATION", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_REPLICATION; }
};

// 将请求中的复制规则转换为同步策略组，再合并到桶信息。
class RGWPutBucketReplication : public RGWOp {
protected:
  // 为主站转发保留完整规则正文。
  bufferlist in_data;
  // 解码得到的策略组用于每次重新合并桶配置。
  std::vector<rgw_sync_policy_group> sync_policy_groups;
public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  virtual void send_response() override = 0;
  virtual int get_params(optional_yield y) = 0;
  const char* name() const override { return "put_bucket_replication"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.REPLICATION", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_REPLICATION; }
};

// 删除复制配置时由协议选择应从同步策略中移除的规则。
class RGWDeleteBucketReplication : public RGWOp {
protected:
  // 每轮写回前都在当前策略上应用删除操作。
  virtual void update_sync_policy(rgw_sync_policy_info *policy) = 0;
public:
  void pre_exec() override;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  const char* name() const override { return "delete_bucket_replication"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.REPLICATION", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  RGWOpType get_type() override { return RGW_OP_DELETE_BUCKET_REPLICATION;}
};

// Swift 批量删除按路径分批取数，跨批累计成功、缺失和错误。
class RGWBulkDelete : public RGWOp {
public:
  // 用桶名和可带版本的键表示账户内的删除目标。
  struct acct_path_t {
    std::string bucket_name;
    rgw_obj_key obj_key;
  };

  // 失败记录绑定原路径和错误码，供逐项应答。
  struct fail_desc_t {
    int err;
    acct_path_t path;
  };

  // 删除器复用请求身份与驱动，既可消费批量路径也可清理静态清单分段。
  class Deleter {
  protected:
    const DoutPrefixProvider * dpp;
    // 分开统计实际删除与查无目标，缺失不会增加成功删除数。
    unsigned int num_deleted;
    unsigned int num_unfound;
    // 其余失败保留明细，不能只看整批操作的返回值。
    std::list<fail_desc_t> failures;

    // 借用请求的驱动和状态，逐个装载路径所指向的桶。
    rgw::sal::Driver*  const driver;
    req_state * const s;

  public:
    // 每个删除器从空统计开始，分批调用不会重置计数。
    Deleter(const DoutPrefixProvider* dpp, rgw::sal::Driver*  const str, req_state * const s)
      : dpp(dpp),
        num_deleted(0),
        num_unfound(0),
        driver(str),
        s(s) {
    }

    // 返回到目前为止已删除的目标数。
    unsigned int get_num_deleted() const {
      return num_deleted;
    }

    // 返回查找时已经不存在的目标数。
    unsigned int get_num_unfound() const {
      return num_unfound;
    }

    // 返回失败列表的副本，调用者不依赖删除器内部容器的生命周期。
    const std::list<fail_desc_t> get_failures() const {
      return failures;
    }

    // 按当前路径的桶策略和对象资源验证删除权。
    bool verify_permission(RGWBucketInfo& binfo,
                           std::map<std::string, bufferlist>& battrs,
                           ACLOwner& bucket_owner /* out */,
			   optional_yield y);
    // 对单条路径执行删除并把结果计入本删除器。
    bool delete_single(const acct_path_t& path, optional_yield y);
    // 遍历本批路径，单项结果通过累计字段查询。
    bool delete_chunk(const std::list<acct_path_t>& paths, optional_yield y);
  };
  /* End of Deleter subclass */

  // 限制每批读取的路径条数，避免一次载入整个删除清单。
  static const size_t MAX_CHUNK_ENTRIES = 1024;

protected:
  // 请求持有删除器直到各批次处理及结果输出结束。
  std::unique_ptr<Deleter> deleter;

public:
  RGWBulkDelete()
    : deleter(nullptr) {
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 读取失败时停止取下一批，否则按是否还有路径决定继续。
  void execute(optional_yield y) override;

  // 协议返回本批路径，并通过输出标志告知是否还有后续批次。
  virtual int get_data(std::list<acct_path_t>& items,
                       bool * is_truncated) = 0;
  void send_response() override = 0;

  const char* name() const override { return "bulk_delete"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BULK_DELETE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_BULK_DELETE; }
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
};

inline std::ostream& operator<<(std::ostream& out, const RGWBulkDelete::acct_path_t &o) {
  return out << o.bucket_name << "/" << o.obj_key;
}


// 将归档中的普通文件逐项写为对象，目录项走建桶路径。
class RGWBulkUploadOp : public RGWOp {
protected:
  // 保存失败项的错误和路径副本，归档缓冲区复用后仍能报告。
  class fail_desc_t {
  public:
    fail_desc_t(const int err, std::string path)
      : err(err),
        path(std::move(path)) {
    }

    const int err;
    const std::string path;
  };

  // 遇到拒绝访问或权限不足时终止整批上传。
  static constexpr std::array<int, 2> terminal_errors = {
    { -EACCES, -EPERM }
  };

  /* FIXME:  boost::container::small_vector<fail_desc_t, 4> failures; */
  // 记录未能写入的文件和未能建立的目录。
  std::vector<fail_desc_t> failures;
  // 仅成功写入的普通文件计入创建数量。
  size_t num_created;

  class StreamGetter;
  class DecoratedStreamGetter;
  class AlignedStreamGetter;

  // 由协议提供可连续消费归档字节的输入流。
  virtual std::unique_ptr<StreamGetter> create_stream() = 0;
  virtual void send_response() override = 0;

  // 将归档路径拆成桶名和对象键，无法解析时返回空值。
  boost::optional<std::pair<std::string, rgw_obj_key>>
  parse_path(const std::string_view& path);

  // 从上传请求中提取目标桶与路径，供归档项定位使用。
  std::pair<std::string, std::string>
  handle_upload_path(req_state *s);

  // 逐个验证目标对象的写权限，归档入口的授权不能代替这一步。
  bool handle_file_verify_permission(RGWBucketInfo& binfo,
				     const rgw_obj& obj,
				     std::map<std::string, ceph::bufferlist>& battrs,
                                     ACLOwner& bucket_owner /* out */,
				     optional_yield y);
  // 按归档头声明的长度读取单个文件并提交写入。
  int handle_file(std::string_view path,
                  size_t size,
                  AlignedStreamGetter& body,
		  optional_yield y);

  // 创建目录对应的桶之前检查建桶权限。
  int handle_dir_verify_permission(optional_yield y);
  // 已有桶可继续接收后续文件。
  int handle_dir(std::string_view path, optional_yield y);

public:
  RGWBulkUploadOp()
    : num_created(0) {
  }

  void init(rgw::sal::Driver* const driver,
            req_state* const s,
            RGWHandler* const h) override;

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 逐块解释归档头，按文件类型分派并累计各项结果。
  void execute(optional_yield y) override;

  const char* name() const override { return "bulk_upload"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BULK_UPLOAD", s->info.method); }

  RGWOpType get_type() override {
    return RGW_OP_BULK_UPLOAD;
  }

  uint32_t op_mask() override {
    return RGW_OP_TYPE_WRITE;
  }
  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
}; /* RGWBulkUploadOp */


// 归档读取区分允许短读与要求读足的场景，长度均按字节计。
class RGWBulkUploadOp::StreamGetter {
public:
  StreamGetter() = default;
  virtual ~StreamGetter() = default;

  // 读取至多指定字节，可用于分块消费文件内容。
  virtual ssize_t get_at_most(size_t want, ceph::bufferlist& dst) = 0;
  // 按指定长度读取，供固定大小的归档记录使用。
  virtual ssize_t get_exactly(size_t want, ceph::bufferlist& dst) = 0;
}; /* End of nested subclass StreamGetter */


// 装饰器借用同一底层流，各层共享顺序读取位置。
class RGWBulkUploadOp::DecoratedStreamGetter : public StreamGetter {
  StreamGetter& decoratee;

protected:
  // 将底层引用提供给转发函数，不移交流的所有权。
  StreamGetter& get_decoratee() {
    return decoratee;
  }

public:
  explicit DecoratedStreamGetter(StreamGetter& decoratee)
    : decoratee(decoratee) {
  }
  virtual ~DecoratedStreamGetter() = default;

  ssize_t get_at_most(const size_t want, ceph::bufferlist& dst) override {
    // 默认保留底层短读及错误语义。
    return get_decoratee().get_at_most(want, dst);
  }

  ssize_t get_exactly(const size_t want, ceph::bufferlist& dst) override {
    // 要求完整读取时直接转发给底层对应接口。
    return get_decoratee().get_exactly(want, dst);
  }
}; /* RGWBulkUploadOp::DecoratedStreamGetter */


// 为归档内单个文件限定读取范围，离开作用域时尝试跳到下一条记录。
class RGWBulkUploadOp::AlignedStreamGetter
  : public RGWBulkUploadOp::DecoratedStreamGetter {
  // 当前文件已经消费的字节数，仅在读取返回正值时推进。
  size_t position;
  // 归档头声明的文件字节数，不含末尾对齐填充。
  size_t length;
  // 归档块的字节大小，用来计算下一条记录的位置。
  size_t alignment;

public:
  // 绑定当前文件的初始进度与长度，底层流必须存活到析构结束。
  template <typename U>
  AlignedStreamGetter(const size_t position,
                      const size_t length,
                      const size_t alignment,
                      U&& decoratee)
    : DecoratedStreamGetter(std::forward<U>(decoratee)),
      position(position),
      length(length),
      alignment(alignment) {
  }
  // 尝试读掉剩余文件内容和填充，析构时不会向调用者返回读取错误。
  virtual ~AlignedStreamGetter();
  // 将本次最多可读的字节数限制在文件剩余长度内。
  ssize_t get_at_most(size_t want, ceph::bufferlist& dst) override;
  // 精确读取直接使用调用者要求的长度，调用方须自行控制边界。
  ssize_t get_exactly(size_t want, ceph::bufferlist& dst) override;
}; /* RGWBulkUploadOp::AlignedStreamGetter */


// 按账户或放置策略汇总桶用量，区分逻辑字节和取整后的计量字节。
struct RGWUsageStats {
  // 保存未取整的总用量，单位为字节。
  uint64_t bytes_used = 0;
  // 保存按计量粒度取整后汇总的字节数。
  uint64_t bytes_used_rounded = 0;
  // 统计参与聚合的桶数。
  uint64_t buckets_count = 0;
  // 累加各桶报告的对象数量。
  uint64_t objects_count = 0;
};

#define RGW_LIST_BUCKETS_LIMIT_MAX 10000

// 账户级列表按批次输出桶信息，与读取桶内对象目录使用不同的游标。
class RGWListBuckets : public RGWOp {
protected:
  // 记录响应数据是否已开始输出。
  bool sent_data;
  // 从上一次返回的桶名后继续枚举。
  std::string marker;
  // 为本次枚举指定结束边界。
  std::string end_marker;
  // 请求的桶数限制，零表示不取条目。
  int64_t limit;
  // 约束协议接受的最大条目数。
  uint64_t limit_max;
  // 指示已返回的桶是否只覆盖结果的一部分。
  bool is_truncated;

  // 保存全部放置策略的累计用量。
  RGWUsageStats global_stats;
  // 按放置策略分别累计，供需要分项统计的协议使用。
  std::map<std::string, RGWUsageStats> policies_stats;

  // 协议可覆盖默认页长，默认返回一千条。
  virtual uint64_t get_default_max() const {
    return 1000;
  }

public:
  RGWListBuckets()
    : sent_data(false),
      limit(RGW_LIST_BUCKETS_LIMIT_MAX),
      limit_max(RGW_LIST_BUCKETS_LIMIT_MAX),
      is_truncated(false) {
  }

  int verify_permission(optional_yield y) override;
  // 按剩余限额分批读取桶，空结果也要完成响应的开始和结束。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  // 每批到达时交给协议，反向列举等场景可以暂存后重新排序。
  virtual void handle_listing_chunk(std::span<RGWBucketEnt> buckets) {
    /* The default implementation, used by e.g. S3, just generates a new
     * part of listing and sends it client immediately. Swift can behave
     * differently: when the reverse option is requested, all incoming
     * instances of RGWBucketList are buffered and finally reversed. */
    return send_response_data(buckets);
  }
  // 即使没有桶也能启动空列表响应。
  virtual void send_response_begin(bool has_buckets) = 0;
  // 只借用当前批次的桶条目，跨批保存时需自行保留内容。
  virtual void send_response_data(std::span<const RGWBucketEnt> buckets) = 0;
  // 所有批次完成后结束列表响应。
  virtual void send_response_end() = 0;
  // 数据已分批发送，公共收尾不再重复发送。
  void send_response() override {}

  // 默认不额外请求各桶统计。
  virtual bool should_get_stats() { return false; }
  // 需要账户元数据的协议可开启额外加载。
  virtual bool supports_account_metadata() { return false; }

  const char* name() const override { return "list_buckets"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKETS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_LIST_BUCKETS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
}; // class RGWListBuckets

class RGWGetUsage : public RGWOp {
protected:
  bool sent_data;
  std::string start_date;
  std::string end_date;
  int show_log_entries;
  int show_log_sum;
  std::map<std::string, bool> categories;
  std::map<rgw_user_bucket, rgw_usage_log_entry> usage;
  std::map<std::string, rgw_usage_log_entry> summary_map;
  std::map<std::string, bucket_meta_entry> buckets_usage;
  cls_user_header header;
  RGWStorageStats stats;
public:
  RGWGetUsage() : sent_data(false), show_log_entries(true), show_log_sum(true){
  }

  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override {}

  virtual bool should_get_stats() { return false; }

  const char* name() const override { return "get_self_usage"; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 仅查询账户用量时分别保留全局汇总及各放置策略的统计。
class RGWStatAccount : public RGWOp {
protected:
  RGWUsageStats global_stats;
  std::map<std::string, RGWUsageStats> policies_stats;

public:
  RGWStatAccount() = default;

  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "stat_account"; }
  RGWOpType get_type() override { return RGW_OP_STAT_ACCOUNT; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 桶内列表通过存储层枚举目录项，无索引桶会在执行阶段拒绝列举。
class RGWListBucket : public RGWOp {
protected:
  // 限定对象键的开头，可与分隔符共同模拟目录层级。
  std::string prefix;
  // 当前页起点可携带实例信息，便于在同名版本间续列。
  rgw_obj_key marker;
  // 保存存储层给出的下一页游标，不能简单从最后一个展示名称推导。
  rgw_obj_key next_marker;
  // 传给存储层的结束边界，与页大小分开限制范围。
  rgw_obj_key end_marker;
  // 保留原始页长文本，以便区分缺省、零和非法输入。
  std::string max_keys;
  // 把共享路径段的键折叠为公共前缀，无序列表不允许指定分隔符。
  std::string delimiter;
  // 指定协议输出对象名时采用的编码。
  std::string encoding_type;
  // 决定是否枚举对象版本，默认按普通对象列表处理。
  bool list_versions{false};
  // 经过边界约束后实际传给桶列表接口的条数。
  int max{0};
  // 成功时接收存储层返回的目录项，正文无须随列表传输。
  std::vector<rgw_bucket_dir_entry> objs;
  // 保存被折叠的共同前缀，与实际对象条目分开返回。
  std::map<std::string, bool> common_prefixes;
  // 按协议需要加载桶统计，统计读取失败仍可继续列举。
  std::optional<RGWStorageStats> stats; // initialized if need_container_stats()

  // 未提供页长文本时采用协议的默认条数。
  int default_max{0};
  // 由列表结果表明是否还有下一页。
  bool is_truncated{false};
  // 为允许乱序的请求放宽排序要求。
  bool allow_unordered{false};

  // 默认不限定单一索引分片，指定时只在对应分片查询。
  int shard_id{-1};

  // 将显式条数约束在零和配置上限之间，零也属于有效请求。
  int parse_max_keys();

public:
  // 根据普通列举或版本列举选择相应的桶权限。
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 桶存在且支持列举时才调用存储层，成功后接收游标、条目与公共前缀。
  void execute(optional_yield y) override;

  void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *h) override {
    RGWOp::init(driver, s, h);
  }
  // 由协议解析范围、分页及版本选择参数。
  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "list_bucket"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKET", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_LIST_BUCKET; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  // 默认省略额外的桶统计查询。
  virtual bool need_container_stats() { return false; }
};

// 查询桶所在区域，供客户端确定请求应发往的区域。
class RGWGetBucketLocation : public RGWOp {
public:
  RGWGetBucketLocation() {}
  ~RGWGetBucketLocation() override {}
  int verify_permission(optional_yield y) override;
  void execute(optional_yield) override { }

  void send_response() override = 0;
  const char* name() const override { return "get_bucket_location"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.LOCATION", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_LOCATION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 查询桶版本状态，需区分从未启用与启用后暂停。
class RGWGetBucketVersioning : public RGWOp {
protected:
  // 桶是否已有版本控制状态，暂停时仍可为真。
  bool versioned{false};
  // 当前是否为新写入生成版本实例。
  bool versioning_enabled{false};
  // 标记删除版本是否启用了多因素认证要求。
  bool mfa_enabled{false};
public:
  RGWGetBucketVersioning() = default;

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "get_bucket_versioning"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.VERSIONING", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_VERSIONING; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 修改版本配置时分开表示非法输入、未要求改变、启用及暂停。
enum BucketVersionStatus {
  VersioningStatusInvalid = -1,
  VersioningNotChanged = 0,
  VersioningEnabled = 1,
  VersioningSuspended =2,
};

// 把版本开关和多因素认证变更合并到当前桶信息。
class RGWSetBucketVersioning : public RGWOp {
protected:
  // 不提供版本变更时沿用原状态。
  int versioning_status;
  // 仅显式指定时才应用下面的多因素认证开关。
  bool mfa_set_status{false};
  // 记录希望写入的目标开关值。
  bool mfa_status{false};
  // 保留原请求体以便转发给元数据主站。
  bufferlist in_data;
public:
  RGWSetBucketVersioning() : versioning_status(VersioningNotChanged) {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 桶版本冲突时重新读取并应用本次指定的变更。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) { return 0; }

  void send_response() override = 0;
  const char* name() const override { return "set_bucket_versioning"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.VERSIONING", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_SET_BUCKET_VERSIONING; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 读取桶托管站点的配置，供协议返回入口页和重定向规则。
class RGWGetBucketWebsite : public RGWOp {
public:
  RGWGetBucketWebsite() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "get_bucket_website"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.WEBSITE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_WEBSITE; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 保存请求正文和解析后的桶网站配置，分别用于转发和本地写回。
class RGWSetBucketWebsite : public RGWOp {
protected:
  bufferlist in_data;
  RGWBucketWebsiteConf website_conf;
public:
  RGWSetBucketWebsite() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) { return 0; }

  void send_response() override = 0;
  const char* name() const override { return "set_bucket_website"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.WEBSITE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_SET_BUCKET_WEBSITE; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 清除桶网站配置，其他桶属性仍需保留。
class RGWDeleteBucketWebsite : public RGWOp {
public:
  RGWDeleteBucketWebsite() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "delete_bucket_website"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.WEBSITE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_SET_BUCKET_WEBSITE; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 查询桶状态时由协议决定是否附带存储统计。
class RGWStatBucket : public RGWOp {
protected:
  // 保存成功加载的桶级存储用量。
  RGWStorageStats stats;
  // 默认返回用量，协议可关闭该部分。
  bool report_stats{true};

public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "stat_bucket"; }
  RGWOpType get_type() override { return RGW_OP_STAT_BUCKET; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 建桶请求将区域、放置和访问规则汇集为存储层创建参数。
class RGWCreateBucket : public RGWOp {
 protected:
  // 持有建桶所需的参数及随桶写入的初始属性。
  rgw::sal::Bucket::CreateParams createparams;
  // 保存目标桶的访问控制列表。
  RGWAccessControlPolicy policy;
  // 客户端选择的区域约束参与目标区域校验。
  std::string location_constraint;
  // 区分未提供跨域配置和提交新规则。
  bool has_cors = false;
  // 标记是否需要应用请求中的访问策略。
  bool has_policy = false;
  // 标识要更新的读写授权方向，避免无条件替换两类权限。
  uint32_t policy_rw_mask = 0;
  // 根据请求环境中的配置决定是否放宽区域限制。
  bool relaxed_region_enforcement = false;
  // 保存客户端提交的跨域规则。
  RGWCORSConfiguration cors_config;
  // 更新已有桶元数据时记录需要移除的键。
  std::set<std::string> rmattr_names;
  // 需要转发时保留未经转换的建桶请求体。
  bufferlist in_data;
  // 可选的对象归属规则影响此桶后续上传的所有者处理。
  std::optional<rgw::s3::ObjectOwnership> object_ownership;

  // 协议可声明是否还需上传桶元数据。
  virtual bool need_metadata_upload() const { return false; }

 public:
  // 将初始属性直接移入创建参数，同名键保留原值。
  void emplace_attr(std::string&& key, buffer::list&& bl) {
    createparams.attrs.emplace(std::move(key), std::move(bl)); /* key and bl are r-value refs */
  }
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 校验创建条件后交给存储驱动创建桶。
  void execute(optional_yield y) override;
  // 先绑定请求，再读取本次建桶采用的区域校验配置。
  void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *h) override {
    RGWOp::init(driver, s, h);
    relaxed_region_enforcement =
	s->cct->_conf.get_val<bool>("rgw_relaxed_region_enforcement");
  }
  virtual int get_params(optional_yield y) { return 0; }
  void send_response() override = 0;
  const char* name() const override { return "create_bucket"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKET", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_CREATE_BUCKET; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 删除桶时保留版本跟踪信息，以便在元数据变化时识别冲突。
class RGWDeleteBucket : public RGWOp {
private:
  // 控制本次删除是否要求记录操作。
  bool log_op{true};
protected:
  // 跟踪桶元数据版本，与桶内对象的版本标识分开。
  RGWObjVersionTracker objv_tracker;
public:
  RGWDeleteBucket() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "delete_bucket"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKET", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_DELETE_BUCKET; }
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  // 删除桶后是否继续记录桶日志由本操作保留的开关决定。
  bool always_do_bucket_logging() const override { return log_op; }
};

// Swift 静态大对象的每个清单项描述一段已有对象，按清单顺序组成逻辑正文。
struct rgw_slo_entry {
  // 分段所在的桶与对象路径，读取和级联删除时据此定位。
  std::string path;
  // 清单记录的分段实体标签，读取时用来核对所引用的内容。
  std::string etag;
  // 分段逻辑字节数，参与整体长度和跨段范围计算。
  uint64_t size_bytes;

  // 新条目在解析出分段大小前按零字节初始化。
  rgw_slo_entry() : size_bytes(0) {}

  // 按版本一的固定顺序保存路径、实体标签和长度。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(path, bl);
    encode(etag, bl);
    encode(size_bytes, bl);
    ENCODE_FINISH(bl);
  }

  // 按写入时的字段顺序还原单段，迭代器随后指向下一段数据。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(path, bl);
     decode(etag, bl);
     decode(size_bytes, bl);
     DECODE_FINISH(bl);
  }

  // 把客户端 JSON 清单中的单项转为内部描述。
  void decode_json(JSONObj *obj);
};
WRITE_CLASS_ENCODER(rgw_slo_entry)

// 将可持久化的分段描述与本次请求持有的原始清单分开。
struct RGWSLOInfo {
  // 同一路径可在清单中占据不同位置，保留用户指定的先后顺序。
  std::vector<rgw_slo_entry> entries;
  // 记录逻辑对象的总字节数，清单文本自身另有长度。
  uint64_t total_size;

  /* in memory only */
  // 暂存原始请求体供上传使用，下面的二进制编码不包含它。
  bufferlist raw_data;

  RGWSLOInfo() : total_size(0) {}
  ~RGWSLOInfo() {}

  // 将分段序列和总长度编码到静态清单属性。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(entries, bl);
    encode(total_size, bl);
    ENCODE_FINISH(bl);
  }

  // 读取清单属性只能恢复条目及总长度，无法还原原始 JSON 字节。
  void decode(bufferlist::const_iterator& bl) {
     DECODE_START(1, bl);
     decode(entries, bl);
     decode(total_size, bl);
     DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(RGWSLOInfo)

// 普通上传、分片写入和追加共用这个操作，具体写入器在执行时选择。
class RGWPutObj : public RGWOp {
protected:
  // 当前请求已送入处理链的逻辑字节数，按输入长度推进，压缩后落盘长度可能不同。
  off_t ofs;
  // 客户端给出的 Base64 摘要，解码失败和内容不符分别返回不同错误。
  const char *supplied_md5_b64;
  // 协议提供的预期实体标签，写入完成前还会与计算结果比较。
  const char *supplied_etag;
  // 目标对象必须满足的匹配条件，交给写入器在提交时检查。
  const char *if_match{nullptr};
  // 目标对象的排除条件，空指针表示未提供该条件。
  const char *if_nomatch{nullptr};
  // 解码后的复制源路径，非空时从源对象取数，否则可从请求体或远程直接内存访问缓冲区取数。
  std::string copy_source;
  // 保留原范围头以区分未指定范围和显式只取第零字节。
  const char *copy_source_range;
  // 源桶加载成功后保存其信息，供源端鉴权和读取重建桶句柄。
  RGWBucketInfo copy_source_bucket_info;
  // 源端 ACL 和策略用源桶属性解析，不能套用目的桶的授权。
  rgw::sal::Attrs copy_source_bucket_attrs;
  // 解析租户后再加载源桶，避免仅按桶名跨租户查找。
  std::string copy_source_tenant_name;
  // 复制源路径中的桶名，目标桶仍从请求状态取得。
  std::string copy_source_bucket_name;
  // 源对象键名与版本分开保存，供后续分块读取。
  std::string copy_source_object_name;
  // 指定源版本时按读取版本的动作鉴权。
  std::string copy_source_version_id;
  // 复制范围的首字节位置，从零开始。
  off_t copy_source_range_fst;
  // 末字节也包含在范围内，缺省时执行阶段取源逻辑长度减一。
  off_t copy_source_range_lst;
  // 保存本次内容的实体标签，作为对象属性和完成参数传递。
  std::string etag;
  // 分块传输时不能按声明长度预检配额，收完仍须按实际字节数复查。
  bool chunked_upload;
  // 新对象的 ACL 在初始化时参与公开访问限制检查，随后编码为对象属性。
  RGWAccessControlPolicy policy;
  // 请求标签既用于目标写权限判断，也参与通知筛选和复制策略匹配。
  RGWObjTags obj_tags;
  // Swift 动态大对象用桶名和前缀定位分段，不在这里展开正文。
  const char *dlo_manifest;
  // 静态清单由本操作持有，存在时另存编码后的分段描述。
  RGWSLOInfo *slo_info;
  // 汇集压缩、加密、校验和及用户元数据，最后与对象一起交给写入器。
  rgw::sal::Attrs attrs;
  // 写入器回填的修改时间，提交事件通知时使用。
  ceph::real_time mtime;
  // 系统请求可指定逻辑对象头的更新世代，初值零表示未指定非零世代。
  uint64_t olh_epoch;
  // 启用版本控制时采用指定实例或生成新实例，独立于复制源版本。
  std::string version_id;
  // 聚合源读取回调产生的片段，每轮读取结束后转入调用方的缓冲区。
  bufferlist bl_aux;
  // 保留协议应答要返回的加密头，与持久化属性分开。
  std::map<std::string, std::string> crypt_http_responses;
  // 传给写入器的附加索引数据，空串按无附加数据传递。
  std::string user_data;

  // 非空时优先走上传会话的分片写入器，成功只代表本片写入完成。
  std::string multipart_upload_id;
  // 保留协议提供的分片号文本，创建分片写入器时与数值一起传入。
  std::string multipart_part_str;
  // 分片编号用于定位会话内的片段，零是解析前的初值。
  int multipart_part_num = 0;
  // 从上传会话取得校验算法，各片沿用初始化时的选择。
  rgw::cksum::Type multipart_cksum_type{rgw::cksum::Type::none};
  // 会话校验标志与算法一同决定如何创建流式校验过滤器。
  uint16_t multipart_cksum_flags{rgw::cksum::Cksum::FLAG_CKSUM_NONE};
  // 将当前分片的跟踪跨度关联到原上传会话。
  jspan_ptr multipart_trace;

  // 可选的绝对过期时刻，同时传入对象属性和写入完成接口。
  boost::optional<ceph::real_time> delete_at;
  //append obj
  // 未指定上传会话时才选择追加分支，已有版本控制状态的桶拒绝追加。
  bool append;
  // 客户端期望的追加起点，以目标已有的逻辑字节数为基准。
  uint64_t position;
  // 追加写入器回填计费长度，协议据此告知下次追加位置。
  uint64_t cur_accounted_size;

  //object lock
  // 保留模式和截止时间随对象写入，指针由本操作释放。
  RGWObjectRetention *obj_retention;
  // 法律保留状态独立于保留期限，可同时编码两项属性。
  RGWObjectLegalHold *obj_legal_hold;

  // 存放流式校验结果，提供了预期值却不匹配时不进入写入完成阶段。
  std::optional<rgw::cksum::Cksum> cksum;

public:
  // 从零偏移的普通上传开始，缺省不带复制范围、追加要求或对象锁配置。
  RGWPutObj() : ofs(0),
                supplied_md5_b64(NULL),
                supplied_etag(NULL),
                if_match(NULL),
                if_nomatch(NULL),
                copy_source_range(NULL),
                copy_source_range_fst(0),
                copy_source_range_lst(0),
                chunked_upload(0),
                dlo_manifest(NULL),
                slo_info(NULL),
                olh_epoch(0),
                append(false),
                position(0),
                cur_accounted_size(0),
                obj_retention(nullptr),
                obj_legal_hold(nullptr) {}

  // 初始化或执行提前失败也由操作析构释放已解析的清单和保留对象。
  ~RGWPutObj() override {
    delete slo_info;
    delete obj_retention;
    delete obj_legal_hold;
  }

  // 清除目标实例，解析复制源和协议参数，拒绝受限的公开 ACL 后再加载配额。
  virtual int init_processing(optional_yield y) override;

  // 移入新属性，键已存在时保留先前的值。
  void emplace_attr(std::string&& key, buffer::list&& bl) {
    attrs.emplace(std::move(key), std::move(bl)); /* key and bl are r-value refs */
  }

  // 复制时先检查源对象读取权并移除源标签条件，再按目标资源检查写入权。
  int verify_permission(optional_yield y) override;
  // 在读取请求体前处理客户端等待的继续响应。
  void pre_exec() override;
  // 按分片、追加、普通写的顺序选择写入器，准备成功才开始传送正文。
  // 空块只刷新过滤链，签名、实际配额及摘要检查通过后才调用写入器的完成接口。
  // 有索引的 RADOS 桶在普通写中先等尾部写入返回，再准备索引、写对象头并异步提交索引更新。
  // 对象头写入超时会保留待定索引项和尾部数据，列表可核对实际对象状态。
  // 写入器返回负值就停止，成功后若通知提交失败则保留原写入结果。
  void execute(optional_yield y) override;

  /* this is for cases when copying data from other object */
  // 复制读取可按源属性和清单构造解密链，输出交给调用方提供的回调。
  virtual int get_decrypt_filter(std::unique_ptr<RGWGetObj_Filter>* filter,
                                 RGWGetObj_Filter* cb,
                                 std::map<std::string, bufferlist>& attrs,
                                 bufferlist* manifest_bl) {
    // 默认清空过滤器，调用方继续使用原读取链。
    *filter = nullptr;
    return 0;
  }
  // 目标加密由协议选择，默认成功且不安装过滤器，追加路径跳过该步骤。
  virtual int get_encrypt_filter(std::unique_ptr<rgw::sal::DataProcessor> *filter,
                                 rgw::sal::DataProcessor *cb) {
    return 0;
  }
  // if configured, construct a filter to generate torrent metadata
  // 配置有效且不依赖客户提供的加密密钥时，可在压缩和加密前采集内容生成种子属性。
  auto get_torrent_filter(rgw::sal::DataProcessor *cb)
      -> std::optional<RGWPutObj_Torrent>;

  // get lua script to run as a "put object" filter
  // 把可选上传脚本接到现有写入链前端，加载失败会中止上传。
  int get_lua_filter(std::unique_ptr<rgw::sal::DataProcessor>* filter,
      rgw::sal::DataProcessor* cb);

  // 将复制读取回调指定的缓冲区片段追加到中转区，返回接收的字节数。
  int get_data_cb(bufferlist& bl, off_t bl_ofs, off_t bl_len);
  // 按包含首尾的源范围读取，成功迭代后刷新过滤器，返回值表示状态而非长度。
  int get_data(const off_t fst, const off_t lst, bufferlist& bl);

  // 协议在初始化时解析写入条件、上传会话和目标属性。
  // S3 携带上传标识却缺少分片号会在参数解析阶段被拒绝。
  virtual int get_params(optional_yield y) = 0;
  // 从请求体取下一块，正值为字节数，零表示结束，负值使上传提前返回。
  // S3 在读到末尾时就可完成签名校验，校验失败会把原本的零转换为负值。
  virtual int get_data(bufferlist& bl) = 0;
  // 根据操作结果生成协议响应，调用时写入器的完成阶段已经返回或提前失败。
  void send_response() override = 0;
  const char* name() const override { return "put_obj"; }
  std::string canonical_name() const override {
    // 按上传标识区分分片和普通对象，传输是否分块不影响这里的分类。
    const bool multipart = !multipart_upload_id.empty();
    return fmt::format("REST.{}.{}", s->info.method, multipart ? "PART" : "OBJECT");
  }
  // 两种日志名称共用同一个 PUT 操作类型。
  RGWOpType get_type() override { return RGW_OP_PUT_OBJ; }
  // 进入具体资源鉴权前要求用户具备写操作权限位。
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  // 将正文上传归入数据请求调度队列。
  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
};

// 表单上传按文件组织写入，一份 Swift 表单可以依次产生多个对象。
class RGWPostObj : public RGWOp {
protected:
  // 表单策略限制单个文件的最小字节数。
  off_t min_len;
  // 未限定最大长度时从有符号长整型上限开始。
  off_t max_len;
  // 成员初值为零，执行循环另用同名局部变量接收取数结果。
  int len;
  // 向过滤链交付数据时累计的字节位置，收尾时也用它检查长度下限。
  off_t ofs;
  // 可选的正文摘要输入，和表单文件名分开处理。
  const char *supplied_md5_b64;
  // 协议提供的实体标签约束。
  const char *supplied_etag;
  // 当前文件计算得到的实体标签，随写入结果返回。
  std::string etag;
  // 表单解析出的 ACL 直接用于检查公开访问限制。
  RGWAccessControlPolicy policy;
  // 保存提交当前对象所需的编码属性。
  std::map<std::string, bufferlist> attrs;
  // 表单可为上传对象指定过期时刻。
  boost::optional<ceph::real_time> delete_at;
  // 可选校验值随文件写入传递。
  std::optional<rgw::cksum::Cksum> cksum;

  /* Must be called after get_data() or the result is undefined. */
  // 取数确定当前表单项后才可查询文件名。
  virtual std::string get_current_filename() const = 0;
  // 返回当前文件的媒体类型，供构造对象属性。
  virtual std::string get_current_content_type() const = 0;
  // 默认一份表单只写一个文件，多文件协议覆盖此判断。
  virtual bool is_next_file_to_upload() {
     return false;
  }
public:
  RGWPostObj() : min_len(0),
                 max_len(LLONG_MAX),
                 len(0),
                 ofs(0),
                 supplied_md5_b64(nullptr),
                 supplied_etag(nullptr) {
  }

  // 将协议属性加入待写集合，同名键保留已有内容。
  void emplace_attr(std::string&& key, buffer::list&& bl) {
    attrs.emplace(std::move(key), std::move(bl)); /* key and bl are r-value refs */
  }

  // 解析并验证表单参数，检查公开 ACL 限制后加载配额。
  int init_processing(optional_yield y) override;
  // 将加密条件加入权限环境并检查目标对象写权限。
  int verify_permission(optional_yield y) override;
  // 在消费文件流前处理继续上传的响应。
  void pre_exec() override;
  // 逐个读取文件并完成各自的写入，后续文件失败不会形成整份表单的原子回滚。
  void execute(optional_yield y) override;

  // 由协议按表单加密选项包装写入链，默认不增加处理器。
  virtual int get_encrypt_filter(std::unique_ptr<rgw::sal::DataProcessor> *filter,
                                 rgw::sal::DataProcessor *cb) {
    return 0;
  }
  // 解析表单字段以及影响目标对象的策略。
  virtual int get_params(optional_yield y) = 0;
  // 返回本轮数据长度，并通过额外标志指示是否继续读取当前文件。
  virtual int get_data(ceph::bufferlist& bl, bool& again) = 0;
  // 在文件处理结束后统一生成表单请求的响应。
  void send_response() override = 0;
  const char* name() const override { return "post_obj"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_POST_OBJ; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
};

// 账户元数据修改将普通属性、临时访问密钥与配额分别处理。
class RGWPutMetadataAccount : public RGWOp {
protected:
  // 明确要求移除的属性名参与新旧集合合并。
  std::set<std::string> rmattr_names;
  // 分开保存待写集合和原始账户属性。
  std::map<std::string, bufferlist> attrs, orig_attrs;
  // 两个临时访问密钥按零和一编号，删除请求对应空值。
  std::map<int, std::string> temp_url_keys;
  // 只有成功提取配额时才用新值覆盖账户配额。
  RGWQuotaInfo new_quota;
  bool new_quota_extracted;

  // 可选的账户 ACL 由是否提供策略的标记控制。
  RGWAccessControlPolicy policy;
  bool has_policy;

public:
  RGWPutMetadataAccount()
    : new_quota_extracted(false),
      has_policy(false) {
  }

  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void pre_exec() override { }
  // 将授权阶段解析出的配额和本次属性一起保存到用户记录。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  // 从普通属性中移出临时访问密钥，并将删除操作转换为对应槽位的空值。
  virtual void filter_out_temp_url(std::map<std::string, bufferlist>& add_attrs,
                                   const std::set<std::string>& rmattr_names,
                                   std::map<int, std::string>& temp_url_keys);
  const char* name() const override { return "put_account_metadata"; }
  RGWOpType get_type() override { return RGW_OP_PUT_METADATA_ACCOUNT; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 更新桶元数据时按请求指定的字段合并，保留未涉及的配置。
class RGWPutMetadataBucket : public RGWOp {
protected:
  // 保存待合并的属性，以内部属性名为键。
  rgw::sal::Attrs attrs;
  // 记录需要从原有集合移除的名称。
  std::set<std::string> rmattr_names;
  // 分别记录是否提供 ACL 和跨域配置。
  bool has_policy, has_cors;
  // 标识本次改写哪些读写授权项。
  uint32_t policy_rw_mask;
  // 保存本次要求应用的桶访问策略。
  RGWAccessControlPolicy policy;
  // 保存待合并的跨域规则集。
  RGWCORSConfiguration cors_config;
  // 显式指定的放置规则必须与现有桶一致。
  rgw_placement_rule placement_rule;
  // 可选的 Swift 版本归档位置，缺省时不要求修改。
  std::optional<std::string> swift_ver_location;

public:
  RGWPutMetadataBucket()
    : has_policy(false), has_cors(false), policy_rw_mask(0)
  {}

  // 将解析后的属性移入集合，重复键不会覆盖已有缓冲。
  void emplace_attr(std::string&& key, buffer::list&& bl) {
    attrs.emplace(std::move(key), std::move(bl)); /* key and bl are r-value refs */
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 检查放置规则后才合并策略、跨域规则与删除项。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "put_bucket_metadata"; }
  RGWOpType get_type() override { return RGW_OP_PUT_METADATA_BUCKET; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 修改对象元数据时先读取已有属性，再分别提交新增和移除集合。
class RGWPutMetadataObject : public RGWOp {
protected:
  // 保存协议提供的对象访问策略。
  RGWAccessControlPolicy policy;
  // 指定时将过期时刻写成对象属性。
  boost::optional<ceph::real_time> delete_at;
  // 可为对象补充动态清单前缀，格式错误时停止更新。
  const char *dlo_manifest;

public:
  RGWPutMetadataObject()
    : dlo_manifest(NULL)
  {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 检查对象存在性和保留限制后提交属性变更，不重新上传正文。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "put_obj_metadata"; }
  RGWOpType get_type() override { return RGW_OP_PUT_METADATA_OBJECT; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  virtual bool need_object_expiration() { return false; }
};

// 对已转入云层的对象发起恢复，恢复结果由协议映射到应答。
class RGWRestoreObj : public RGWOp {
protected:
  // 临时恢复副本的保留天数，未指定时保留空值。
  std::optional<uint64_t> expiry_days;
  // 单独保存恢复请求的处理结果。
  int restore_ret;
public:
  RGWRestoreObj() {}

  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual int get_params(optional_yield y) {return 0;}

  void send_response() override = 0;
  const char* name() const override { return "restore_obj"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.RESTORE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_RESTORE_OBJ; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 对象删除可指定版本、附带前置条件或要求清理静态大对象的分段。
class RGWDeleteObj : public RGWOp {
protected:
  // 记录删除结果是否涉及删除标记，供响应区分普通删除。
  bool delete_marker;
  // Swift 清单删除开关，决定是否继续删除引用的各段。
  bool multipart_delete;
  // 保存删除涉及的版本标识，可能对应新建的删除标记。
  std::string version_id;
  // 要求对象在指定时刻之后没有再被修改。
  ceph::real_time unmod_since; /* if unmodified since */
  // 对最后修改时间作匹配判断，区别于时间上限。
  ceph::real_time last_mod_time_match; /* if modified time match */
  // 可选的目标字节数条件，显式零表示要求空对象。
  std::optional<uint64_t> size_match; /* if size match */
  // 限制删除只能作用于实体标签匹配的目标。
  const char *if_match{nullptr}; /* if etag match */
  // 特定请求可将前置条件失败转为非错误结果。
  bool no_precondition_error;
  // 级联删除时复用批量删除器记录各分段结果。
  std::unique_ptr<RGWBulkDelete::Deleter> deleter;
  // 保存绕过治理保留所需权限的检查结果。
  bool bypass_perm;
  // 记录本次请求是否明确要求绕过治理保留。
  bool bypass_governance_mode;

public:
  RGWDeleteObj()
    : delete_marker(false),
      multipart_delete(false),
      no_precondition_error(false),
      deleter(nullptr),
      bypass_perm(true),
      bypass_governance_mode(false) {
  }

  int init_processing(optional_yield y) override;
  // 删除指定版本时还需结合对象锁状态检查相关权限。
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 将条件传给删除操作，并在返回后提取版本和删除标记。
  void execute(optional_yield y) override;
  // 解码静态清单后按路径清理引用对象，部分失败由删除器记录。
  int handle_slo_manifest(bufferlist& bl, optional_yield y);

  virtual int get_params(optional_yield y) { return 0; }
  void send_response() override = 0;
  const char* name() const override { return "delete_obj"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_DELETE_OBJ; }
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
  virtual bool need_object_expiration() { return false; }
  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
};

// 整对象复制分别处理源读取与目标写入，跨区域时还需移交复制进度。
class RGWCopyObj : public RGWOp {
protected:
  // 目标 ACL 单独构造，源对象可读不代表可向目标写入。
  RGWAccessControlPolicy dest_policy;
  // 对源对象设置修改时间下界。
  const char *if_mod;
  // 对源对象设置未修改时间条件。
  const char *if_unmod;
  // 以下两个标签条件作用于源对象的读取。
  const char *if_match{nullptr};
  const char *if_nomatch{nullptr};
  // 目标覆盖条件单独传给写入端。
  const char *dest_if_match{nullptr};
  const char *dest_if_nomatch{nullptr};
  // Required or it is not a copy operation
  // 借用请求中的源路径文本，解析后得到源桶、键及可选版本。
  std::string_view copy_source;
  // Not actually required
  // 元数据指令决定沿用源属性还是采用请求提供的属性。
  std::optional<std::string_view> md_directive;
  // 可选的目标标签集，未指定时还需结合复制标签开关。
  std::optional<RGWObjTags> obj_tags;
  // 指明是否从源对象继承标签。
  bool copy_source_tags = false;
  // 聚合需要返回给客户端的加密响应头。
  std::map<std::string, std::string> crypt_http_responses;

  // 复制请求的区间成员从零偏移、零长度和未限定终点开始。
  off_t ofs;
  off_t len;
  off_t end;
  // 将时间头解析到成员中，供下面的可空指针在复制期间引用。
  ceph::real_time mod_time;
  ceph::real_time unmod_time;
  // 缺少相应条件时保持空指针，避免意外施加时间限制。
  ceph::real_time *mod_ptr;
  ceph::real_time *unmod_ptr;
  // 保存要交给复制接口的目标属性。
  rgw::sal::Attrs attrs;
  // 请求持有源桶句柄以便在鉴权后继续读取。
  std::unique_ptr<rgw::sal::Bucket> src_bucket;
  // 保存源对象的修改时间。
  ceph::real_time src_mtime;
  // 保存目标写入后返回的修改时间。
  ceph::real_time mtime;
  // 控制存储层合并或替换源属性的方式。
  rgw::sal::AttrsMod attrs_mod;
  // 指定来源区域时 RADOS 可走远端拉取路径。
  std::string source_zone;
  // 完成后返回目标对象的实体标签。
  std::string etag;

  // 上次报告的字节位置，用于按配置间隔过滤过密的进度回调。
  off_t last_ofs;

  // 目标实例标识与源键中的版本分开传递。
  std::string version_id;
  // 系统复制请求可携带目标逻辑头的更新世代。
  uint64_t olh_epoch;

  // 目标对象的可选过期时间。
  boost::optional<ceph::real_time> delete_at;
  // 仅在源较新时才要求执行覆盖。
  bool copy_if_newer;

  // 协议可要求检查源存储类别是否允许当前复制。
  bool need_to_check_storage_class = false;

  //object lock
  // 为目标对象单独持有保留规则和法律保留状态。
  RGWObjectRetention *obj_retention;
  RGWObjectLegalHold *obj_legal_hold;

  // remote copy progress helper
  // 远端拉取协程生产进度，处理请求的一侧按队列顺序发送部分响应。
  struct ProgressTracker {
    // 生产者入队和消费者取出偏移都持有此锁，发送响应前释放，返回后重获。
    std::mutex mtx;
    // 等待时释放互斥锁，唤醒后复查队列非空或拉取已结束。
    std::condition_variable cv;
    // 保存待发送的累计字节位置，出队后可在锁外使用其副本。
    std::queue<off_t> ofs_queue;
    // 远端拉取返回后置位并唤醒等待者，消费者还须排空已有进度才能退出。
    std::atomic<bool> done{false};

    ProgressTracker() {}
  };
  // 仅在需要报告远端拉取进度时构造，生命周期跟随复制操作。
  std::optional<ProgressTracker> progress_tracker;

  // 解析源时间条件并检查目标 ACL 和元数据。
  int init_common();

public:
  RGWCopyObj() {
    if_mod = NULL;
    if_unmod = NULL;
    if_match = NULL;
    if_nomatch = NULL;
    ofs = 0;
    len = 0;
    end = -1;
    mod_ptr = NULL;
    unmod_ptr = NULL;
    attrs_mod = rgw::sal::ATTRSMOD_NONE;
    last_ofs = 0;
    olh_epoch = 0;
    copy_if_newer = false;
    obj_retention = nullptr;
    obj_legal_hold = nullptr;
  }

  // 复制提前失败也由操作统一释放两项可选保留配置。
  ~RGWCopyObj() override {
    delete obj_retention;
    delete obj_legal_hold;
  }

  // 将复制位置拆成源桶和对象键，保留指定的源版本。
  static bool parse_copy_location(const std::string_view& src,
                                  std::string& bucket_name,
                                  rgw_obj_key& object,
                                  req_state *s);

  // 移入目标属性集合，已存在的键不会被替换。
  void emplace_attr(std::string&& key, buffer::list&& bl) {
    attrs.emplace(std::move(key), std::move(bl));
  }

  // 清理目标实例并准备源、目标资源信息。
  int init_processing(optional_yield y) override;
  // 分开校验源读取权限和目标写入权限。
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 按源位置和属性指令调用存储层复制，接收目标版本与标签。
  void execute(optional_yield y) override;
  // 仅在开启进度且累计增量达到字节阈值时入队并通知消费者。
  void progress_cb(off_t ofs);
  // 即使拉取已结束也继续发送剩余队列项，避免丢掉最后一批进度。
  void progress_cb_handler();
  // 驱动在启动拉取协程之前取得共享状态，首次构造本身没有加锁。
  ProgressTracker& get_progress_tracker() {
    // 复用已有队列，避免在回调期间重建同步对象。
    if (!progress_tracker) {
      progress_tracker.emplace();
    }
    return *progress_tracker;
  }

  // 默认不额外限制源存储类别，具体协议可拒绝不支持的组合。
  virtual int check_storage_class(const rgw_placement_rule& src_placement) {
    return 0;
  }

  // 由协议按目标所有者和请求头构造写入策略。
  virtual int init_dest_policy() { return 0; }
  // 解析复制位置、前置条件和元数据指令。
  virtual int get_params(optional_yield y) = 0;
  // 由请求处理侧在队列锁外发送进度，默认不输出。
  virtual void send_partial_response(off_t ofs) {}
  void send_response() override = 0;
  const char* name() const override { return "copy_obj"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_COPY_OBJ; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  dmc::client_id dmclock_client() override { return dmc::client_id::data; }
};

// 根据请求目标读取桶或对象的 ACL，协议负责输出访问授权。
class RGWGetACLs : public RGWOp {
protected:
  // 暂存准备返回给客户端的策略文本。
  std::string acls;

public:
  RGWGetACLs() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "get_acls"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.ACL", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_ACLS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 更新桶或对象的访问授权，区别于更新 IAM 桶策略。
class RGWPutACLs : public RGWOp {
protected:
  // 保存请求中的授权文档，也可由协议从请求头构建策略。
  bufferlist data;

public:
  RGWPutACLs() {}
  ~RGWPutACLs() override {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  // 协议可结合现有所有者从请求状态构造新 ACL。
  virtual int get_policy_from_state(const ACLOwner& owner,
                                    RGWAccessControlPolicy& p) { return 0; }
  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "put_acls"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.ACL", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_PUT_ACLS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 复用对象读取流程获取选定属性，无需传输对象正文。
class RGWGetObjAttrs : public RGWGetObj {
protected:
  // 指定查询的对象版本。
  std::string version_id;
  // 调用方可提供预期桶所有者以检查目标是否符合预期。
  std::string expected_bucket_owner;
  // 请求分片明细时用分片号标记续查位置。
  std::optional<int> marker;
  // 限制本次返回的分片记录数。
  std::optional<int> max_parts;
  // 按位记录请求的属性组合，初始不选中任何项。
  uint16_t requested_attributes{0};
#if 0
  /* used to decrypt attributes for objects stored with SSE-C */
  x-amz-server-side-encryption-customer-algorithm
  x-amz-server-side-encryption-customer-key
  x-amz-server-side-encryption-customer-key-MD5
#endif
public:

  // 有效属性从一开始编号，枚举序号需要先转换成位掩码。
  enum class ReqAttributes : uint16_t {
    None = 0,
    Etag,
    Checksum,
    ObjectParts,
    StorageClass,
    ObjectSize
  };

  // 将第一个有效属性映射到最低位，空枚举也会得到一，不能用它生成空掩码。
  static uint16_t as_flag(ReqAttributes attr) {
    // 非零编号减一后作为移位数，多个属性可按位合并。
    return 1 << (uint16_t(attr) ? uint16_t(attr) - 1 : 0);
  }

  // 按逗号拆分属性头，把识别出的标记合并到调用方的初始掩码。
  static uint16_t recognize_attrs(const std::string& hdr, uint16_t deflt = 0);

  RGWGetObjAttrs() : RGWGetObj()
  {
    // 强制关闭正文读取，只收集响应要用的对象信息。
    RGWGetObj::get_data = false; // it's extra false
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 使用通用对象读取流程取得元数据，响应端按掩码筛选。
  void execute(optional_yield y) override;
  void send_response() override = 0;
  const char* name() const override { return "get_obj_attrs"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT_ATTRIBUTES", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_OBJ_ATTRS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
}; /* RGWGetObjAttrs */

// 桶生命周期规则的查询共用授权入口，具体读取由协议实现。
class RGWGetLC : public RGWOp {
protected:

public:
  RGWGetLC() { }
  ~RGWGetLC() override { }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield) override = 0;

  void send_response() override = 0;
  const char* name() const override { return "get_lifecycle"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.LIFECYCLE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_LC; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 更新桶生命周期规则前检查索引能力及请求完整性。
class RGWPutLC : public RGWOp {
protected:
  // 暂存生命周期配置正文，供摘要校验和规则解析共用。
  bufferlist data;
  // 客户端未提供摘要时保持空指针。
  const char *content_md5;
  // 保存本次初始化生成的随机标识。
  std::string cookie;

public:
  RGWPutLC() {
    content_md5 = nullptr;
  }
  ~RGWPutLC() override {}

  // 每次初始化都准备随机字符串，缓冲区额外留出结束符位置。
  void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *dialect_handler) override {
    static constexpr std::size_t COOKIE_LEN = 16;
    char buf[COOKIE_LEN + 1];

    // 先绑定请求上下文，再利用该上下文生成随机字符。
    RGWOp::init(driver, s, dialect_handler);
    gen_rand_alphanumeric(s->cct, buf, sizeof(buf) - 1);
    // 将局部缓冲区复制到成员中，离开初始化函数后仍可访问。
    cookie = buf;
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 无索引桶拒绝配置，摘要不匹配时也不会写回规则。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "put_lifecycle"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.LIFECYCLE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_PUT_LC; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 删除桶生命周期规则及相应的生命周期管理记录。
class RGWDeleteLC : public RGWOp {
public:
  RGWDeleteLC() = default;
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "delete_lifecycle"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.LIFECYCLE", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_DELETE_LC; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 读取桶级跨域规则，供配置查询请求返回。
class RGWGetCORS : public RGWOp {
protected:

public:
  RGWGetCORS() {}

  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "get_cors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.CORS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_CORS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 写入跨域配置时分开保存属性编码和原始输入。
class RGWPutCORS : public RGWOp {
protected:
  // 供本地桶属性写入的规则编码。
  bufferlist cors_bl;
  // 转发给主站时保留协议原文。
  bufferlist in_data;

public:
  RGWPutCORS() {}
  ~RGWPutCORS() override {}

  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "put_cors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.CORS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_PUT_CORS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 移除桶级跨域配置，独立于全局规则。
class RGWDeleteCORS : public RGWOp {
protected:

public:
  RGWDeleteCORS() {}

  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "delete_cors"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.CORS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_DELETE_CORS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 预检请求根据来源、拟用方法和请求头判断是否允许跨域操作。
class RGWOptionsCORS : public RGWOp {
protected:
  // 借用匹配到的规则以便生成响应参数。
  RGWCORSRule *rule;
  // 保存预检头中的来源、待发送的头名以及实际请求方法。
  const char *origin, *req_hdrs, *req_meth;

public:
  RGWOptionsCORS() : rule(NULL), origin(NULL),
                     req_hdrs(NULL), req_meth(NULL) {
  }

  // 此处不检查目标操作的权限，预检通过后实际请求仍需鉴权。
  int verify_permission(optional_yield y) override {return 0;}
  // 从桶规则集合中查找适用于当前预检的规则。
  int validate_cors_request(RGWCORSConfiguration *cc);
  // 按全局规则检查相同的预检条件。
  int validate_global_cors_request(RGWCORSRule *cc);
  void execute(optional_yield y) override;
  // 提取允许及暴露的头名和客户端可缓存结果的秒数。
  void get_response_params(std::string& allowed_hdrs, std::string& exp_hdrs, unsigned *max_age);
  void send_response() override = 0;
  const char* name() const override { return "options_cors"; }
  RGWOpType get_type() override { return RGW_OP_OPTIONS_CORS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 设置桶默认加密策略，后续写入可据此选择加密方式。
class RGWPutBucketEncryption : public RGWOp {
protected:
  // 保存解析后的目标配置，与原始请求体分开。
  RGWBucketEncryptionConfig bucket_encryption_conf;
  // 保留客户端提供的配置正文。
  bufferlist data;
public:
  RGWPutBucketEncryption() = default;
  ~RGWPutBucketEncryption() {}

  int get_params(optional_yield y);
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  const char* name() const override { return "put_bucket_encryption"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.ENCRYPTION", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_ENCRYPTION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 读取并解码桶默认加密配置供协议输出。
class RGWGetBucketEncryption : public RGWOp {
protected:
  RGWBucketEncryptionConfig bucket_encryption_conf;
public:
  RGWGetBucketEncryption() {}

  int get_params(optional_yield y);
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  const char* name() const override { return "get_bucket_encryption"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.ENCRYPTION", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_ENCRYPTION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 删除桶的默认加密配置，此操作不会重写存量对象的正文。
class RGWDeleteBucketEncryption : public RGWOp {
protected:
  RGWBucketEncryptionConfig bucket_encryption_conf;
public:
  RGWDeleteBucketEncryption() {}

  int get_params(optional_yield y);
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  const char* name() const override { return "delete_bucket_encryption"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.ENCRYPTION", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_DELETE_BUCKET_ENCRYPTION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 设置桶的对象归属模式，影响后续上传的所有者和 ACL 处理。
class RGWPutBucketOwnershipControls : public RGWOp {
 protected:
  // 保存从下面的请求正文解析出的归属控制规则。
  rgw::s3::OwnershipControls ownership;
  bufferlist data;
 public:
  virtual int get_params(optional_yield y) = 0;
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  const char* name() const override { return "put_bucket_ownership_controls"; }
  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_OWNERSHIP_CONTROLS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 查询现有归属控制设置供协议返回。
class RGWGetBucketOwnershipControls : public RGWOp {
 protected:
  rgw::s3::OwnershipControls ownership;
 public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  const char* name() const override { return "get_bucket_ownership_controls"; }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_OWNERSHIP_CONTROLS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 从桶配置中移除对象归属控制项。
class RGWDeleteBucketOwnershipControls : public RGWOp {
 public:
  int verify_permission(optional_yield y) override;
  void execute(optional_yield y) override;
  const char* name() const override { return "delete_bucket_ownership_controls"; }
  RGWOpType get_type() override { return RGW_OP_DELETE_BUCKET_OWNERSHIP_CONTROLS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 查询当前桶是否由请求者承担访问费用。
class RGWGetRequestPayment : public RGWOp {
protected:
  bool requester_pays;

public:
  RGWGetRequestPayment() : requester_pays(0) {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "get_request_payment"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.REQUEST_PAYMENT", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_REQUEST_PAYMENT; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 把请求中的付款方选择写入桶信息。
class RGWSetRequestPayment : public RGWOp {
protected:
  // 真值表示请求方付费，缺省为假。
  bool requester_pays;
  // 保留原始付款设置正文供主站转发。
  bufferlist in_data;
public:
 RGWSetRequestPayment() : requester_pays(false) {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) { return 0; }

  void send_response() override = 0;
  const char* name() const override { return "set_request_payment"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.REQUEST_PAYMENT", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_SET_REQUEST_PAYMENT; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 创建分片上传会话，把各片共享的策略和属性写入上传元数据。
class RGWInitMultipart : public RGWOp {
protected:
  // 发起时指定的标签用于最终对象，后续上传单片无需重传。
  RGWObjTags obj_tags;
  // 会话创建成功后返回标识，后续传片、合并和中止都据此定位。
  std::string upload_id;
  // 记录发起方为最终对象指定的访问控制列表。
  RGWAccessControlPolicy policy;
  // 初始化接口未传入这个时间字段，合并通知从上传会话另取修改时间。
  ceph::real_time mtime;
  // 关联同一上传的初始化、分片和完成请求。
  jspan_ptr multipart_trace;
  //object lock
  // 可选的对象保留规则随会话属性传递。
  std::optional<RGWObjectRetention> obj_retention = std::nullopt;
  // 法律保留可独立于到期保留规则设置。
  std::optional<RGWObjectLegalHold> obj_legal_hold = std::nullopt;
  // 聚合协议元数据与加密参数，供后续分片操作读取。
  rgw::sal::Attrs attrs;
  // 指定各片校验算法，缺省不强制选择算法。
  rgw::cksum::Type cksum_algo{rgw::cksum::Type::none};
  // 校验标志与算法共同保存，上传分片时从会话恢复。
  uint16_t cksum_flags{rgw::cksum::Cksum::FLAG_CKSUM_NONE};

public:
  RGWInitMultipart() {}

  // 检查是否可以向目标键写入对象。
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 通过桶取得上传句柄并初始化会话，此时还没有合并后的对象。
  void execute(optional_yield y) override;

  // 由协议解析标签、校验和及保留选项。
  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "init_multipart"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOADS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_INIT_MULTIPART; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  // 将加密上下文写入会话属性，默认不增加加密要求。
  virtual int prepare_encryption(std::map<std::string, bufferlist>& attrs) { return 0; }
};

// 按客户端提交的分片清单生成最终对象，并清理上传会话。
class RGWCompleteMultipart : public RGWOp {
protected:
  // 目标键和上传标识共同定位本次合并的会话。
  std::string upload_id;
  // 保存合并结果的实体标签，重试命中已有对象时也要回填。
  std::string etag;
  // 保存最终对象的版本标识，与上传标识用途不同。
  std::string version_id;
  // 缓存待解析的完成请求正文，其中列出分片编号和实体标签。
  bufferlist data;
  // 合并与中止争用上传元对象的限时锁，提交前复查续锁结果，单片写入仍可能并发。
  std::unique_ptr<rgw::sal::MPSerializer> serializer;
  // 将合并请求接入初始化阶段建立的跟踪链。
  jspan_ptr multipart_trace;
  // 通知提交实际使用执行函数从会话读取的同名局部时间。
  ceph::real_time upload_time;
  // 持有本次创建事件的通知句柄，写入失败时不提交成功通知。
  std::unique_ptr<rgw::sal::Notification> res;
  // 执行函数另建同名局部句柄操作上传元对象，跨阶段解锁依赖上面的序列化器。
  std::unique_ptr<rgw::sal::Object> meta_obj;
  // 保存合并过程中核对的校验值。
  std::optional<rgw::cksum::Cksum> cksum;
  // 保存可放入协议响应的文本形式校验值。
  std::optional<std::string> armored_cksum;
  // 由存储层在合并时累计字节数，成功后赋给请求的对象大小。
  off_t ofs = 0;
  // 合并时才检查目标匹配条件，不能用某片上传时的状态代替。
  const char *if_match{nullptr};
  // 排除与指定标签匹配的目标，未指定时传空指针。
  const char *if_nomatch{nullptr};

public:
  RGWCompleteMultipart() {}
  ~RGWCompleteMultipart() = default;

  // 初始化时先清除请求带入的目标版本实例。
  int init_processing(optional_yield y) override;
  // 以最终对象为资源检查写入权限。
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 提交对象头后按版本删除上传元对象，遇并发传片要清理迟到的分片再尝试删除。
  void execute(optional_yield y) override;
  // 元对象已消失时重算分片组合标签与当前对象比较，后续覆盖或删除会使判断失效。
  bool check_previously_completed(const RGWMultiCompleteUpload* parts);
  // 删除元对象成功会清除持锁标记，其他退出路径仍持锁时先尝试解锁再发响应。
  void complete() override;

  // 解析上传标识、分片清单正文及目标写入条件。
  virtual int get_params(optional_yield y) = 0;
  // 允许协议按会话加密属性和校验类型检查合并请求。
  virtual int verify_encryption(std::map<std::string, bufferlist>& attrs,
                                rgw::cksum::Type cksum_type) { return 0; }
  void send_response() override = 0;
  const char* name() const override { return "complete_multipart"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOAD", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_COMPLETE_MULTIPART; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 中止方与合并方使用同一上传元对象的互斥机制，避免同时清理分片。
class RGWAbortMultipart : public RGWOp {
protected:
  // 中止操作沿用上传会话的跟踪上下文。
  jspan_ptr multipart_trace;
public:
  RGWAbortMultipart() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 获得会话锁后调用存储层中止上传，再释放所持的锁。
  void execute(optional_yield y) override;

  void send_response() override = 0;
  const char* name() const override { return "abort_multipart"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOAD", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_ABORT_MULTIPART; }
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }
};

// 按上传标识列出已登记的片段，结果只属于该会话。
class RGWListMultipart : public RGWOp {
protected:
  // 用请求中的上传标识配合当前目标键选择会话。
  std::string upload_id;
  // 持有上传句柄以便生成响应时仍能访问分片结果。
  std::unique_ptr<rgw::sal::MultipartUpload> upload;
  // 每页最多返回的分片数，默认一千。
  int max_parts;
  // 从给定分片号之后继续，初值零从首片开始。
  int marker;
  // 上传会话的访问控制信息用于确定所有者。
  RGWAccessControlPolicy policy;
  // 标记当前页之后是否还有分片。
  bool truncated;
  // 借用上传信息中的放置规则。
  rgw_placement_rule* placement;
  // 可选校验信息供协议返回分片属性。
  std::optional<rgw::cksum::Cksum> cksum;

public:
  RGWListMultipart() {
    max_parts = 1000;
    marker = 0;
    truncated = false;
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 按分片号游标和页长查询指定上传，保留截断标志供下页使用。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "list_multipart"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOAD", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_LIST_MULTIPART; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 桶级列表枚举尚在上传的会话，同一个对象名可以对应多个上传标识。
class RGWListBucketMultiparts : public RGWOp {
protected:
  // 按目标键前缀缩小上传会话的枚举范围。
  std::string prefix;
  // 传给存储层的上传元对象游标。
  std::string marker_meta;
  // 请求的起始键，需与上传标识一起定位同名会话。
  std::string marker_key;
  // 在同一键名下选取续列起点。
  std::string marker_upload_id;
  // 非空页用末项的对象键作为下页标记。
  std::string next_marker_key;
  // 与末项键配套返回上传标识，避免跳过同名上传。
  std::string next_marker_upload_id;
  // 本次最多列出的会话数，由默认值或协议参数决定。
  int max_uploads;
  // 按分隔符折叠共同前缀，Swift 路径参数可隐式指定斜杠。
  std::string delimiter;
  // 本页持有会话句柄直到协议完成输出。
  std::vector<std::unique_ptr<rgw::sal::MultipartUpload>> uploads;
  // 保存被分隔符归并的前缀，单独输出。
  std::map<std::string, bool> common_prefixes;
  // 由存储层报告后续是否还有记录。
  bool is_truncated;
  // 协议配置的缺省分页大小。
  int default_max;
  // 控制响应中的键名是否使用 URL 编码。
  bool encode_url {false};

public:
  RGWListBucketMultiparts() {
    max_uploads = 0;
    is_truncated = false;
    default_max = 0;
  }

  // 绑定公共请求状态后再把缺省页长交给参数解析层覆盖。
  void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *h) override {
    RGWOp::init(driver, s, h);
    max_uploads = default_max;
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 调用桶的会话列表接口，查询失败时不从末项生成续列标记。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "list_bucket_multiparts"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.UPLOADS", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_LIST_BUCKET_MULTIPARTS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};


class RGWGetCrossDomainPolicy : public RGWOp {
public:
  RGWGetCrossDomainPolicy() = default;
  ~RGWGetCrossDomainPolicy() override = default;

  int verify_permission(optional_yield) override {
    return 0;
  }

  void execute(optional_yield) override {
    op_ret = 0;
  }

  const char* name() const override { return "get_crossdomain_policy"; }

  RGWOpType get_type() override {
    return RGW_OP_GET_CROSS_DOMAIN_POLICY;
  }

  uint32_t op_mask() override {
    return RGW_OP_TYPE_READ;
  }
};


class RGWGetHealthCheck : public RGWOp {
public:
  RGWGetHealthCheck() = default;
  ~RGWGetHealthCheck() override = default;

  int verify_permission(optional_yield) override {
    return 0;
  }

  void execute(optional_yield y) override;

  const char* name() const override { return "get_health_check"; }

  RGWOpType get_type() override {
    return RGW_OP_GET_HEALTH_CHECK;
  }

  uint32_t op_mask() override {
    return RGW_OP_TYPE_READ;
  }
};

// 一次请求可删除多个键或版本，各项保留独立的授权与删除结果。
class RGWDeleteMultiObj : public RGWOp {
  /**
   * Handles the deletion of an individual object and uses
   * set_partial_response to record the outcome.
   */
  // 按调度器提示延后逻辑头更新，单项仍需报告删除标记和错误。
  void handle_individual_object(const RGWMultiDelObject& object,
                                optional_yield y,
                                const bool skip_olh_obj_update = false);

  // 以在途数量上限分派删除，按原下标找回请求项，并为合并更新提供回调。
  void handle_objects(const std::vector<RGWMultiDelObject>& objects,
                      uint32_t max_aio, boost::asio::yield_context yield);

  // 对当前删除目标运行指定阶段的脚本。
  int run_lua_script(rgw::lua::context ctx,
                     const rgw::sal::Object* multi_delete_obj,
                     optional_yield y);

protected:
  // 保留各项的执行信息供请求结束时汇总。
  std::vector<delete_multi_obj_entry> ops_log_entries;
  // 暂存批量删除清单，解析失败时不开始分派。
  bufferlist data;
  // 借用本次批量操作共用的目标桶。
  rgw::sal::Bucket* bucket;
  // 静默模式省略成功项，失败项仍须报告。
  bool quiet;
  // 记录是否已经输出响应状态，避免分批应答时重复发送。
  bool status_dumped;
  // 记录调用者是否有权绕过治理保留。
  bool bypass_perm;
  // 区分请求是否显式要求绕过与身份是否获准绕过。
  bool bypass_governance_mode;

public:
  RGWDeleteMultiObj() {
    quiet = false;
    status_dumped = false;
    bypass_perm = true;
    bypass_governance_mode = false;
  }

  int init_processing(optional_yield y) override;
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 解析清单并调度单项操作，不能仅凭请求状态推断所有键都已删除。
  void execute(optional_yield y) override;
  void send_response() override;

  virtual int get_params(optional_yield y) = 0;
  virtual void send_status() = 0;
  virtual void begin_response() = 0;
  // 逐项返回键、删除标记版本和结果，供协议区分部分失败。
  virtual void send_partial_response(const rgw_obj_key& key, bool delete_marker,
                                     const std::string& marker_version_id,
                                     int ret) = 0;
  virtual void end_response() = 0;
  const char* name() const override { return "multi_object_delete"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.DELETE_MULTI_OBJECT", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_DELETE_MULTI_OBJ; }
  uint32_t op_mask() override { return RGW_OP_TYPE_DELETE; }

  void write_ops_log_entry(rgw_log_entry& entry) const override;
};

class RGWInfo: public RGWOp {
public:
  RGWInfo() = default;
  ~RGWInfo() override = default;

  int verify_permission(optional_yield) override { return 0; }
  const char* name() const override { return "get info"; }
  RGWOpType get_type() override { return RGW_OP_GET_INFO; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 在请求状态中建立桶级授权依据，供后续目标选择和鉴权复用。
extern int rgw_build_bucket_policies(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
				     req_state* s, optional_yield y);
// 在需要对象权限时加载目标策略，同时接受是否预取正文的提示。
extern int rgw_build_object_policies(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver,
				     req_state *s, bool prefetch_data, optional_yield y);
// 把当前身份和请求信息转为 IAM 条件求值所需的环境。
extern void rgw_build_iam_environment(req_state* s);

// 仅允许系统请求从内部参数恢复逻辑头世代与对象实例标识。
inline int get_system_versioning_params(req_state *s,
					uint64_t *olh_epoch,
					std::string *version_id)
{
  // 普通请求直接成功，两个输出均保留调用者原值。
  if (!s->system_request) {
    return 0;
  }

  // 仅在调用方需要世代时读取和校验对应参数。
  if (olh_epoch) {
    std::string epoch_str = s->info.args.get(RGW_SYS_PARAM_PREFIX "versioned-epoch");
    // 缺失或空串不改变原世代值。
    if (!epoch_str.empty()) {
      std::string err;
      // 按十进制解析，错误时输出已被赋值，调用者必须先检查返回码。
      *olh_epoch = strict_strtol(epoch_str.c_str(), 10, &err);
      // 世代非法就提前退出，后面的版本标识不会被读取。
      if (!err.empty()) {
        ldpp_subdout(s, rgw, 0) << "failed to parse versioned-epoch param"
				 << dendl;
        return -EINVAL;
      }
    }
  }

  // 版本标识独立可选，提供输出指针时即使参数为空也会赋值。
  if (version_id) {
    *version_id = s->info.args.get(RGW_SYS_PARAM_PREFIX "version-id");
  }

  return 0;
} /* get_system_versioning_params */

// 将不适合直接作为响应头的属性值原地转换为可传输文本。
static inline void format_xattr(std::string &xattr)
{
  /* If the extended attribute is not valid UTF-8, we encode it using
   * quoted-printable encoding.
   */
  // 遇到非法 UTF-8 或控制字符才编码，普通文本保留原字节。
  if ((check_utf8(xattr.c_str(), xattr.length()) != 0) ||
      (check_for_control_characters(xattr.c_str(), xattr.length()) != 0)) {
    static const char MIME_PREFIX_STR[] = "=?UTF-8?Q?";
    static const int MIME_PREFIX_LEN = sizeof(MIME_PREFIX_STR) - 1;
    static const char MIME_SUFFIX_STR[] = "?=";
    static const int MIME_SUFFIX_LEN = sizeof(MIME_SUFFIX_STR) - 1;
    // 先取得包含结束符的编码长度，再为包装前后缀分配空间。
    int mlen = mime_encode_as_qp(xattr.c_str(), NULL, 0);
    char *mime = new char[MIME_PREFIX_LEN + mlen + MIME_SUFFIX_LEN + 1];
    strcpy(mime, MIME_PREFIX_STR);
    // 把编码正文接在前缀后，随后的后缀从正文结束符处开始覆盖。
    mime_encode_as_qp(xattr.c_str(), mime + MIME_PREFIX_LEN, mlen);
    strcpy(mime + MIME_PREFIX_LEN + (mlen - 1), MIME_SUFFIX_STR);
    // 复制完整字符串后再释放临时数组。
    xattr.assign(mime);
    delete [] mime;
  }
} /* format_xattr */

/**
 * Get the HTTP request metadata out of the req_state as a
 * map(<attr_name, attr_contents>, where attr_name is RGW_ATTR_PREFIX.HTTP_NAME)
 * s: The request state
 * attrs: will be filled up with attrs mapped as <attr_name, attr_contents>
 * On success returns 0.
 * On failure returns a negative error code.
 *
 */
// 逐项把请求元数据追加到待写属性，失败不会撤销先前已加入的项。
inline int rgw_get_request_metadata(const DoutPrefixProvider *dpp,
                                    CephContext* const cct,
				    struct req_info& info,
				    std::map<std::string, ceph::bufferlist>& attrs,
				    const bool allow_empty_attrs = true)
{
  // 排除客户密钥、复制源密钥及有专门处理路径的协议头，避免当成用户元数据保存。
  static const std::set<std::string> blocklisted_headers = {
      "x-amz-server-side-encryption-customer-algorithm",
      "x-amz-server-side-encryption-customer-key",
      "x-amz-server-side-encryption-customer-key-md5",
      "x-amz-copy-source-server-side-encryption-customer-algorithm",
      "x-amz-copy-source-server-side-encryption-customer-key",
      "x-amz-copy-source-server-side-encryption-customer-key-md5",
      /* XXX agreed w/cbodley that probably a cleanup is needed here--we probably
       * don't want to store these, esp. under user.rgw */
      "x-amz-storage-class",
      "x-amz-content-sha256",
      "x-amz-checksum-algorithm",
      "x-amz-date",
      "x-amz-tagging"
  };

  // 统计本次请求通过筛选的属性，已有的内部属性不占此计数。
  size_t valid_meta_count = 0;
  // 逐项引用原始映射，格式转换也会改变请求中保存的值。
  for (auto& kv : info.x_meta_map) {
    const std::string& name = kv.first;
    std::string& xattr = kv.second;

    // 命中排除列表直接跳过，禁用空值时也略过空字符串。
    if (blocklisted_headers.count(name) == 1) {
      ldpp_subdout(dpp, rgw, 10) << "skipping x>> " << name << dendl;
      continue;
    } else if (allow_empty_attrs || !xattr.empty()) {
      // 允许空值时仍会为它保存一个字符串结束符。
      ldpp_subdout(dpp, rgw, 10) << "x>> " << name << ":" << xattr << dendl;
      // 先转为可传输文本，再按转换后的字节长度检查上限。
      format_xattr(xattr);

      // 加入内部属性前缀，长度检查覆盖最终存储键名。
      std::string attr_name(RGW_ATTR_PREFIX);
      attr_name.append(name);

      /* Check roughly whether we aren't going behind the limit on attribute
       * name. Passing here doesn't guarantee that an OSD will accept that
       * as ObjectStore::get_max_attr_name_length() can set the limit even
       * lower than the "osd_max_attr_name_len" configurable.  */
      const auto max_attr_name_len = cct->_conf->rgw_max_attr_name_len;
      // 非零上限才生效，名称超长立即返回，后端仍可能施加更严限制。
      if (max_attr_name_len && attr_name.length() > max_attr_name_len) {
        return -ENAMETOOLONG;
      }

      /* Similar remarks apply to the check for value size. We're verifying
       * it early at the RGW's side as it's being claimed in /info. */
      const auto max_attr_size = cct->_conf->rgw_max_attr_size;
      // 值的字节上限不计后面附加的结束符，等于上限仍可通过。
      if (max_attr_size && xattr.length() > max_attr_size) {
        return -EFBIG;
      }

      /* Swift allows administrators to limit the number of metadats items
       * send _in a single request_. */
      const auto max_attrs_num_in_req = cct->_conf->rgw_max_attrs_num_in_req;
      // 配置数量限制时才递增计数，超过上限的这一项尚未写入。
      if (max_attrs_num_in_req &&
          ++valid_meta_count > max_attrs_num_in_req) {
        return -E2BIG;
      }

      // 尝试创建空缓冲，键已存在时返回原条目。
      auto rval = attrs.emplace(std::move(attr_name), ceph::bufferlist());
      /* At the moment the value of the freshly created attribute key-value
       * pair is an empty bufferlist. */

      // 复用插入结果追加包含结束符的值，已有内容不会被清空。
      ceph::bufferlist& bl = rval.first->second;
      bl.append(xattr.c_str(), xattr.size() + 1);
    }
  }

  return 0;
} /* rgw_get_request_metadata */

// 将对象的绝对过期时间编码为存储属性。
inline void encode_delete_at_attr(boost::optional<ceph::real_time> delete_at,
				  std::map<std::string, bufferlist>& attrs)
{
  // 缺省时保留属性集合原状，不会主动删除旧值。
  if (delete_at == boost::none) {
    return;
  }

  bufferlist delatbl;
  // 使用二进制时间编码，指定时替换同名属性。
  encode(*delete_at, delatbl);
  attrs[RGW_ATTR_DELETE_AT] = delatbl;
} /* encode_delete_at_attr */

// 把非空标签集编码到对象属性，供读取和策略判断使用。
inline void encode_obj_tags_attr(const RGWObjTags& obj_tags, std::map<std::string, bufferlist>& attrs)
{
  // 空集合直接跳过，删除已有标签需走单独的删除路径。
  if (obj_tags.empty()) {
    return;
  }
  bufferlist tagsbl;
  // 编码后移交缓冲区，替换已有标签属性。
  obj_tags.encode(tagsbl);
  attrs[RGW_ATTR_TAGS] = std::move(tagsbl);
}

// 保存 Swift 动态清单的桶与对象前缀，读取时再按前缀展开。
inline int encode_dlo_manifest_attr(const char * const dlo_manifest,
				    std::map<std::string, bufferlist>& attrs)
{
  std::string dm = dlo_manifest;

  // 这里只要求包含斜杠，不验证引用的各段是否存在。
  if (dm.find('/') == std::string::npos) {
    return -EINVAL;
  }

  bufferlist manifest_bl;
  // 连同末尾空字符保存原始清单字符串。
  manifest_bl.append(dlo_manifest, strlen(dlo_manifest) + 1);
  attrs[RGW_ATTR_USER_MANIFEST] = manifest_bl;

  return 0;
} /* encode_dlo_manifest_attr */

// 将累计的摘要结束为十六进制实体标签。
inline void complete_etag(MD5& hash, std::string* etag)
{
  // 没有输出目标时不调用摘要终结操作。
  if (!etag) {
    return;
  }
  char etag_buf[CEPH_CRYPTO_MD5_DIGESTSIZE];

  // 取出二进制摘要并清空旧标签，每个字节随后写成两个十六进制字符。
  hash.Final((unsigned char *)etag_buf);
  etag->clear();
  etag->reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
  // 追加转换后的文本，输出长度是二进制摘要长度的两倍。
  buf_to_hex(etag_buf, std::back_inserter(*etag));
} /* complete_etag */

using boost::container::flat_map;

// 读取对象扩展属性，调用方不指定键时返回全部属性。
class RGWGetAttrs : public RGWOp {
public:
    // 可选缓冲区区分尚未找到的键和实际存在的空值。
    using get_attrs_t = flat_map<std::string, std::optional<buffer::list>>;
protected:
  // 读前作为选择集合，读后保存查到的值。
  get_attrs_t attrs;

public:
  RGWGetAttrs()
  {}

  virtual ~RGWGetAttrs() {}

  // 先登记请求键并将其置为未命中，重复键不会生成多个结果。
  void emplace_key(std::string&& key) {
    attrs.emplace(std::move(key), std::nullopt);
  }

  int verify_permission(optional_yield y);
  void pre_exec();
  // 存储层先读取属性全集，再在操作层筛出所请求的键。
  void execute(optional_yield y);

  virtual int get_params() = 0;
  virtual void send_response() = 0;
  virtual const char* name() const { return "get_attrs"; }
  virtual RGWOpType get_type() { return RGW_OP_GET_ATTRS; }
  virtual uint32_t op_mask() { return RGW_OP_TYPE_READ; }
}; /* RGWGetAttrs */

// 按目标是对象还是桶选择属性更新接口。
class RGWSetAttrs : public RGWOp {
protected:
  // 待写属性使用内部键名，值保留二进制表示。
  std::map<std::string, buffer::list> attrs;

public:
  RGWSetAttrs() {}
  ~RGWSetAttrs() override {}

  // 将键和值移入本次修改集合，相同键只接受首次插入。
  void emplace_attr(std::string&& key, buffer::list&& bl) {
    attrs.emplace(std::move(key), std::move(bl));
  }

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 对象更新传入新增集合，桶更新则调用合并保存接口。
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  void send_response() override = 0;
  const char* name() const override { return "set_attrs"; }
  RGWOpType get_type() override { return RGW_OP_SET_ATTRS; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 批量移除对象扩展属性，删除集合只依赖键名。
class RGWRMAttrs : public RGWOp {
protected:
  // 该集合将传入属性接口的删除参数。
  rgw::sal::Attrs attrs;

public:
  RGWRMAttrs()
  {}

  virtual ~RGWRMAttrs() {}

  // 用空缓冲占位，执行时按键删除，不会写入空字符串。
  void emplace_key(std::string&& key) {
    attrs.emplace(std::move(key), buffer::list());
  }

  int verify_permission(optional_yield y);
  void pre_exec();
  // 新增集合传空指针，避免将删除请求解释为覆盖写。
  void execute(optional_yield y);

  virtual int get_params() = 0;
  virtual void send_response() = 0;
  virtual const char* name() const { return "rm_attrs"; }
  virtual RGWOpType get_type() { return RGW_OP_DELETE_ATTRS; }
  virtual uint32_t op_mask() { return RGW_OP_TYPE_DELETE; }
}; /* RGWRMAttrs */

class RGWGetObjLayout : public RGWOp {
public:
  RGWGetObjLayout() {
  }

  int check_caps(RGWUserCaps& caps) {
    return caps.check_cap("admin", RGW_CAP_READ);
  }
  int verify_permission(optional_yield) override {
    return check_caps(s->user->get_info().caps);
  }
  void pre_exec() override;
  void execute(optional_yield y) override;

  const char* name() const override { return "get_obj_layout"; }
  virtual RGWOpType get_type() override { return RGW_OP_GET_OBJ_LAYOUT; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 保存并校验桶 IAM 策略文档，后续请求将用它判断资源访问权。
class RGWPutBucketPolicy : public RGWOp {
  // 暂存客户端提交的策略正文。
  bufferlist data;
public:
  RGWPutBucketPolicy() = default;
  ~RGWPutBucketPolicy() {
  }
  void send_response() override;
  int verify_permission(optional_yield y) override;
  // 更新策略属于写操作，还需单独检查策略管理权限。
  uint32_t op_mask() override {
    return RGW_OP_TYPE_WRITE;
  }
  void execute(optional_yield y) override;
  int get_params(optional_yield y);
  const char* name() const override { return "put_bucket_policy"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKETPOLICY", s->info.method); }
  RGWOpType get_type() override {
    return RGW_OP_PUT_BUCKET_POLICY;
  }
};

// 读取桶策略时保留原有策略文档，供协议直接响应。
class RGWGetBucketPolicy : public RGWOp {
  buffer::list policy;
public:
  RGWGetBucketPolicy() = default;
  void send_response() override;
  int verify_permission(optional_yield y) override;
  uint32_t op_mask() override {
    return RGW_OP_TYPE_READ;
  }
  void execute(optional_yield y) override;
  const char* name() const override { return "get_bucket_policy"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKETPOLICY", s->info.method); }
  RGWOpType get_type() override {
    return RGW_OP_GET_BUCKET_POLICY;
  }
};

// 删除桶策略走桶配置写入路径，不删除策略所指的对象。
class RGWDeleteBucketPolicy : public RGWOp {
public:
  RGWDeleteBucketPolicy() = default;
  void send_response() override;
  int verify_permission(optional_yield y) override;
  uint32_t op_mask() override {
    return RGW_OP_TYPE_WRITE;
  }
  void execute(optional_yield y) override;
  int get_params(optional_yield y);
  const char* name() const override { return "delete_bucket_policy"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.BUCKETPOLICY", s->info.method); }
  RGWOpType get_type() override {
    return RGW_OP_DELETE_BUCKET_POLICY;
  }
};

// 设置桶级对象锁默认规则，具体对象仍可有自己的保留期。
class RGWPutBucketObjectLock : public RGWOp {
protected:
  // 保存客户端原始锁配置，供解析与转发。
  bufferlist data;
  // 保存可写入桶属性的二进制配置。
  bufferlist obj_lock_bl;
  // 解析后的规则用于检查保留模式和期限。
  RGWObjectLock obj_lock;
public:
  RGWPutBucketObjectLock() = default;
  ~RGWPutBucketObjectLock() {}
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual void send_response() override = 0;
  virtual int get_params(optional_yield y) = 0;
  const char* name() const override { return "put_bucket_object_lock"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT_LOCK", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_OBJ_LOCK; }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 查询桶是否启用对象锁及其默认保留配置。
class RGWGetBucketObjectLock : public RGWOp {
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual void send_response() override = 0;
  const char* name() const override {return "get_bucket_object_lock"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.OBJECT_LOCK", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_BUCKET_OBJ_LOCK; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 修改指定对象版本的保留模式和截止时间。
class RGWPutObjRetention : public RGWOp {
protected:
  // 保留客户端提交的保留策略正文。
  bufferlist data;
  // 新保留规则需结合对象当前规则判断是否允许修改。
  RGWObjectRetention obj_retention;
  // 保存身份是否有绕过治理模式的权限。
  bool bypass_perm;
  // 客户端还须显式要求绕过，拥有权限本身不会开启该选项。
  bool bypass_governance_mode;
public:
  RGWPutObjRetention():bypass_perm(true), bypass_governance_mode(false) {}
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual void send_response() override = 0;
  virtual int get_params(optional_yield y) = 0;
  const char* name() const override { return "put_obj_retention"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.RETENTION", s->info.method); }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  RGWOpType get_type() override { return RGW_OP_PUT_OBJ_RETENTION; }
};

// 获取指定版本保存的保留规则，供响应返回模式和截止时刻。
class RGWGetObjRetention : public RGWOp {
protected:
  RGWObjectRetention obj_retention;
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual void send_response() override = 0;
  const char* name() const override {return "get_obj_retention"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.RETENTION", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_OBJ_RETENTION; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 按请求正文设置对象版本的法律保留状态，独立于到期时间。
class RGWPutObjLegalHold : public RGWOp {
protected:
  bufferlist data;
  // 保存解析后的开关，随后编码到对象属性。
  RGWObjectLegalHold obj_legal_hold;
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual void send_response() override = 0;
  virtual int get_params(optional_yield y) = 0;
  const char* name() const override { return "put_obj_legal_hold"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.LEGAL_HOLD", s->info.method); }
  uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  RGWOpType get_type() override { return RGW_OP_PUT_OBJ_LEGAL_HOLD; }
};

// 从对象属性恢复法律保留状态供查询响应使用。
class RGWGetObjLegalHold : public RGWOp {
protected:
  RGWObjectLegalHold obj_legal_hold;
public:
  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;
  virtual void send_response() override = 0;
  const char* name() const override {return "get_obj_legal_hold"; }
  std::string canonical_name() const override { return fmt::format("REST.{}.LEGAL_HOLD", s->info.method); }
  RGWOpType get_type() override { return RGW_OP_GET_OBJ_LEGAL_HOLD; }
  uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};


// 按桶配置需要参与元数据检索的字段。
class RGWConfigBucketMetaSearch : public RGWOp {
protected:
  // 按元数据字段名记录其检索类型，供保存桶配置时使用。
  std::map<std::string, uint32_t> mdsearch_config;
public:
  RGWConfigBucketMetaSearch() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  virtual int get_params(optional_yield y) = 0;
  const char* name() const override { return "config_bucket_meta_search"; }
  virtual RGWOpType get_type() override { return RGW_OP_CONFIG_BUCKET_META_SEARCH; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

// 直接从已加载的桶信息返回元数据检索配置。
class RGWGetBucketMetaSearch : public RGWOp {
public:
  RGWGetBucketMetaSearch() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  // 请求初始化已提供桶信息，无需在执行阶段另读对象。
  void execute(optional_yield) override {}

  const char* name() const override { return "get_bucket_meta_search"; }
  virtual RGWOpType get_type() override { return RGW_OP_GET_BUCKET_META_SEARCH; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
};

// 清空桶信息中的检索配置并写回，保留对象自身元数据。
class RGWDelBucketMetaSearch : public RGWOp {
public:
  RGWDelBucketMetaSearch() {}

  int verify_permission(optional_yield y) override;
  void pre_exec() override;
  void execute(optional_yield y) override;

  const char* name() const override { return "delete_bucket_meta_search"; }
  virtual RGWOpType delete_type() { return RGW_OP_DEL_BUCKET_META_SEARCH; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
};

class RGWGetClusterStat : public RGWOp {
protected:
  RGWClusterStat stats_op;
public:
  RGWGetClusterStat() {}

  void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *h) override {
    RGWOp::init(driver, s, h);
  }
  int verify_permission(optional_yield) override {return 0;}
  virtual void send_response() override = 0;
  virtual int get_params(optional_yield y) = 0;
  void execute(optional_yield y) override;
  const char* name() const override { return "get_cluster_stat"; }
  dmc::client_id dmclock_client() override { return dmc::client_id::admin; }
};

// 判断桶策略是否授予公共访问，结果单独保存在布尔字段中。
class RGWGetBucketPolicyStatus : public RGWOp {
protected:
  bool isPublic {false};
public:
  int verify_permission(optional_yield y) override;
  const char* name() const override { return "get_bucket_policy_status"; }
  virtual RGWOpType get_type() override { return RGW_OP_GET_BUCKET_POLICY_STATUS; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  void execute(optional_yield y) override;
  dmc::client_id dmclock_client() override { return dmc::client_id::metadata; }
};

// 写入阻止公共访问的桶级规则，上传初始化会据此检查公开 ACL。
class RGWPutBucketPublicAccessBlock : public RGWOp {
protected:
  // 保留原请求正文，解析后的限制开关另存。
  bufferlist data;
  // 保存准备应用到桶的公共访问限制组合。
  PublicAccessBlockConfiguration access_conf;
public:
  int verify_permission(optional_yield y) override;
  const char* name() const override { return "put_bucket_public_access_block";}
  virtual RGWOpType get_type() override { return RGW_OP_PUT_BUCKET_PUBLIC_ACCESS_BLOCK; }
  std::string canonical_name() const override { return fmt::format("REST.{}.PUBLIC_ACCESS_BLOCK", s->info.method); }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  int get_params(optional_yield y);
  void execute(optional_yield y) override;
  dmc::client_id dmclock_client() override { return dmc::client_id::metadata; }
};

// 查询桶上已配置的公共访问限制，供协议逐项返回开关。
class RGWGetBucketPublicAccessBlock : public RGWOp {
protected:
  PublicAccessBlockConfiguration access_conf;
public:
  int verify_permission(optional_yield y) override;
  const char* name() const override { return "get_bucket_public_access_block";}
  std::string canonical_name() const override { return fmt::format("REST.{}.PUBLIC_ACCESS_BLOCK", s->info.method); }
  virtual RGWOpType get_type() override { return RGW_OP_GET_BUCKET_PUBLIC_ACCESS_BLOCK; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_READ; }
  int get_params(optional_yield y);
  void execute(optional_yield y) override;
  dmc::client_id dmclock_client() override { return dmc::client_id::metadata; }
};

// 删除桶级公共访问限制配置，后续请求仍需正常鉴权。
class RGWDeleteBucketPublicAccessBlock : public RGWOp {
protected:
  PublicAccessBlockConfiguration access_conf;
public:
  int verify_permission(optional_yield y) override;
  const char* name() const override { return "delete_bucket_public_access_block";}
  std::string canonical_name() const override { return fmt::format("REST.{}.PUBLIC_ACCESS_BLOCK", s->info.method); }
  virtual RGWOpType get_type() override { return RGW_OP_DELETE_BUCKET_PUBLIC_ACCESS_BLOCK; }
  virtual uint32_t op_mask() override { return RGW_OP_TYPE_WRITE; }
  int get_params(optional_yield y);
  void execute(optional_yield y) override;
  void send_response() override;
  dmc::client_id dmclock_client() override { return dmc::client_id::metadata; }
};

// 将列表条数等十进制参数限定在闭区间，空输入使用调用者提供的默认值。
inline int parse_value_and_bound(
    const std::string &input,
    int &output,
    const long lower_bound,
    const long upper_bound,
    const long default_val)
{
  // 只有非空文本才进入数值解析和上下界裁剪。
  if (!input.empty()) {
    char *endptr;
    // 结果先写入整型输出，再检查解析终点，失败时调用者不能使用该值。
    output = strtol(input.c_str(), &endptr, 10);
    if (endptr) {
      // 没有转换出任何数字时拒绝输入，纯空白也属于此类。
      if (endptr == input.c_str()) return -EINVAL;
      // 数字之后只允许空白，逐个跳过直至字符串结束或遇到其他字符。
      while (*endptr && isspace(*endptr)) // ignore white space
        endptr++;
      // 仍有非空白后缀时拒绝整个参数，避免接受部分数字。
      if (*endptr) {
        return -EINVAL;
      }
    }
    // 对已转换的输出值应用上限，超出时取上限而非返回参数错误。
    if(output > upper_bound) {
      output = upper_bound;
    }
    // 低于下限时向上调整，列举请求可据此把负值限制为零。
    if(output < lower_bound) {
      output = lower_bound;
    }
  } else {
    // 空输入直接采用默认值，这条路径不会再次裁剪。
    output = default_val;
  }

  return 0;
}

// 从对象属性解码 ACL，缺少对应键或解码失败均返回输入输出错误。
int rgw_policy_from_attrset(const DoutPrefixProvider *dpp,
                            CephContext *cct,
                            std::map<std::string, bufferlist>& attrset,
                            RGWAccessControlPolicy *policy);

// 根据对象加密属性和清单为读取回调构造解密层，复制源可另外提供源身份。
int get_decrypt_filter(
  std::unique_ptr<RGWGetObj_Filter>* filter,
  RGWGetObj_Filter* cb,
  req_state* s,
  std::map<std::string, bufferlist>& attrs,
  bufferlist* manifest_bl,
  std::map<std::string, std::string>* crypt_http_responses,
  // 复制源与普通读取使用不同的请求头语境。
  bool copy_source,
  uint32_t part_num = 0,
  // 保留加密数据总字节数以便限制解密范围，不能用明文响应长度替代。
  off_t encrypted_total_size = 0,
  const rgw_crypt_src_identity* src_identity = nullptr);
