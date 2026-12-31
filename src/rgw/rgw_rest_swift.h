// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once
#define TIME_BUF_SIZE 128

#include <string_view>

#include <boost/optional.hpp>
#include <boost/utility/typed_in_place_factory.hpp>

#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_swift_auth.h"
#include "rgw_http_errors.h"


// Swift 对象读取操作同时服务 GET、HEAD 和站点错误文档。
class RGWGetObj_ObjStore_SWIFT : public RGWGetObj_ObjStore {
  // 零表示按操作结果映射状态，非零用于在读取错误文档时保留原状态。
  int custom_http_ret = 0;
public:
  RGWGetObj_ObjStore_SWIFT() {}
  ~RGWGetObj_ObjStore_SWIFT() override {}

  // 通用读权限拒绝后区分匿名请求与已认证请求。
  int verify_permission(optional_yield y) override;
  // 读取清单查询标志，再解析通用对象读取参数。
  int get_params(optional_yield y) override;
  // 错误处理器已接管响应时不再发送第二份正文。
  int send_response_data_error(optional_yield y) override;
  // 按缓冲区内的字节偏移和长度发送一块，响应头只在开始时生成。
  int send_response_data(bufferlist& bl, off_t ofs, off_t len) override;

  // 站点错误页读取前指定要发给客户端的状态码。
  void set_custom_http_response(const int http_ret) {
    custom_http_ret = http_ret;
  }

  // 读取路径需要检查 Swift 对象的到期属性。
  bool need_object_expiration() override {
    return true;
  }
};

// 账户列举在通用分批扫描上增加前缀过滤和跨批逆序输出。
class RGWListBuckets_ObjStore_SWIFT : public RGWListBuckets_ObjStore {
  // 默认请求每个容器的统计，配置或查询参数可以关闭。
  bool need_stats{true};
  // 是否缓存到最后逆序输出，由查询参数是否存在决定。
  bool wants_reversed{false};
  // 只筛选返回条目，通用循环在筛选之前已累计本批统计。
  std::string prefix;
  // 逆序时持有从各批移入的记录，后到的记录排在前面。
  std::deque<RGWBucketEnt> reverse_buffer;

  // 此默认值钩子返回零，实际账户列举上限由基类构造和请求参数决定。
  uint64_t get_default_max() const override {
    return 0;
  }

public:
  // 解析游标范围、条数与统计开关。
  int get_params(optional_yield y) override;
  // 接收可移动的批次，逆序时将匹配项移入操作自有缓存。
  void handle_listing_chunk(std::span<RGWBucketEnt> buckets) override;
  // 根据首批是否为空和输出格式决定是否开始列表正文。
  void send_response_begin(bool has_buckets) override;
  // 正序输出只借用当前批次，不保留其视图。
  void send_response_data(std::span<const RGWBucketEnt> buckets) override;
  // 输出单个容器，按统计开关决定是否附加用量。
  void dump_bucket_entry(const RGWBucketEnt& ent);
  // 扫描退出时排空逆序队列，并补发需要准确长度的响应头。
  void send_response_end() override;

  // 告知存储列举接口是否需要加载每个桶的统计。
  bool should_get_stats() override { return need_stats; }
  // 要求通用执行循环提前读取账户属性供响应使用。
  bool supports_account_metadata() override { return true; }
};

// 容器列举需要把对象和公共前缀归并到同一结果中。
class RGWListBucket_ObjStore_SWIFT : public RGWListBucket_ObjStore {
  // 保存规范化后的目录路径，用于排除目录标记自身。
  std::string path;
public:
  // 以一万条作为默认对象列表大小及 Swift 侧的上限检查值。
  RGWListBucket_ObjStore_SWIFT() {
    default_max = 10000;
  }
  ~RGWListBucket_ObjStore_SWIFT() override {}

  // 把路径查询转换为前缀和分隔符，校验条数限制。
  int get_params(optional_yield y) override;
  // 合并两个结果序列后按编码长度生成响应。
  void send_response() override;
  // 列表响应头还需整个容器的用量统计。
  bool need_container_stats() override { return true; }
};

// 账户 HEAD 复用账户统计并补齐用户属性。
class RGWStatAccount_ObjStore_SWIFT : public RGWStatAccount_ObjStore {
  // 持有执行阶段取得的用户属性副本，供回包阶段读取。
  std::map<std::string, bufferlist> attrs;
public:
  RGWStatAccount_ObjStore_SWIFT() {
  }
  ~RGWStatAccount_ObjStore_SWIFT() override {}

  // 先统计用量，再读取用户属性并记录读取结果。
  void execute(optional_yield y) override;
  // 成功只发账户头，不返回容器条目。
  void send_response() override;
};

// 容器 HEAD 只查询统计和容器元数据。
class RGWStatBucket_ObjStore_SWIFT : public RGWStatBucket_ObjStore {
public:
  RGWStatBucket_ObjStore_SWIFT() {}
  ~RGWStatBucket_ObjStore_SWIFT() override {}

  // 统计操作无需解析列表的分页参数。
  int get_params(optional_yield y) override { return 0; }
  // 用与容器 GET 相同的元数据头结束空正文响应。
  void send_response() override;
};

// 容器 PUT 负责新建容器并接收 Swift 配置。
class RGWCreateBucket_ObjStore_SWIFT : public RGWCreateBucket_ObjStore {
protected:
  // 创建路径同时接受请求携带的容器元数据。
  bool need_metadata_upload() const override { return true; }
public:
  RGWCreateBucket_ObjStore_SWIFT() {}
  ~RGWCreateBucket_ObjStore_SWIFT() override {}

  // 解析读写策略、跨域规则、放置策略及版本位置。
  int get_params(optional_yield y) override;
  // 将新建与容器已存在映射为不同的成功状态。
  void send_response() override;
};

// 容器删除沿用通用执行流程，单独适配 Swift 回包。
class RGWDeleteBucket_ObjStore_SWIFT : public RGWDeleteBucket_ObjStore {
public:
  RGWDeleteBucket_ObjStore_SWIFT() {}
  ~RGWDeleteBucket_ObjStore_SWIFT() override {}

  // 删除成功返回无内容，失败保留原错误。
  void send_response() override;
};

// 对象 PUT 支持普通对象、动态清单和静态大对象清单。
class RGWPutObj_ObjStore_SWIFT : public RGWPutObj_ObjStore {
  // 组合内容的实体标签，区别于存储的清单自身标签。
  std::string lo_etag;
public:
  RGWPutObj_ObjStore_SWIFT() {}
  ~RGWPutObj_ObjStore_SWIFT() override {}

  // 由分段属性补齐逻辑字节数，拒绝非零声明与实际大小不符的项。
  int update_slo_segment_size(rgw_slo_entry& entry);

  // 将匿名写权限拒绝转换为需要认证的响应。
  int verify_permission(optional_yield y) override;
  // 解析传输方式、写入条件、过期设置及大对象信息。
  int get_params(optional_yield y) override;
  // 写清单时优先返回组合标签。
  void send_response() override;
};

// 账户 POST 将账户 ACL 和用户属性更新合并在一次操作中。
class RGWPutMetadataAccount_ObjStore_SWIFT : public RGWPutMetadataAccount_ObjStore {
public:
  RGWPutMetadataAccount_ObjStore_SWIFT() {}
  ~RGWPutMetadataAccount_ObjStore_SWIFT() override {}

  // 解析账户访问控制头并收集删除键。
  int get_params(optional_yield y) override;
  // 成功返回无内容，属性超限附带配置限制。
  void send_response() override;
};

// 容器 POST 仅提交本次请求涉及的属性和配置更新。
class RGWPutMetadataBucket_ObjStore_SWIFT : public RGWPutMetadataBucket_ObjStore {
public:
  RGWPutMetadataBucket_ObjStore_SWIFT() {}
  ~RGWPutMetadataBucket_ObjStore_SWIFT() override {}

  // 同时解析读写掩码、跨域规则、放置和版本设置。
  int get_params(optional_yield y) override;
  // 转换元数据错误并在成功时返回无内容。
  void send_response() override;
};

// 对象 POST 可改变到期时间和动态清单头。
class RGWPutMetadataObject_ObjStore_SWIFT : public RGWPutMetadataObject_ObjStore {
public:
  RGWPutMetadataObject_ObjStore_SWIFT() {}
  ~RGWPutMetadataObject_ObjStore_SWIFT() override {}

  // 读取到期更新和动态大对象的清单位置。
  int get_params(optional_yield y) override;
  // 以已接受状态确认成功的元数据更新。
  void send_response() override;
  // 元数据更新也需遵守已有对象的过期语义。
  bool need_object_expiration() override { return true; }
};

// 删除操作根据清单参数选择单对象或批量结果。
class RGWDeleteObj_ObjStore_SWIFT : public RGWDeleteObj_ObjStore {
public:
  RGWDeleteObj_ObjStore_SWIFT() {}
  ~RGWDeleteObj_ObjStore_SWIFT() override {}

  // 校验删除权限并转换匿名访问的拒绝码。
  int verify_permission(optional_yield y) override;
  // 记录是否请求一并删除清单分段。
  int get_params(optional_yield y) override;
  // 删除路径启用 Swift 对象过期检查。
  bool need_object_expiration() override { return true; }
  // 清单删除在正文中分别报告已删、未找到和失败项。
  void send_response() override;
};

// 两种复制请求共用源端检查条件与目标回包逻辑。
class RGWCopyObj_ObjStore_SWIFT : public RGWCopyObj_ObjStore {
  // 首次进度回调发头后置位，最终回包据此跳过重复发头。
  bool sent_header;
protected:
  // 输出复制来源和源端修改时间。
  void dump_copy_info();
public:
  // 初始尚未报告进度，允许完成阶段发送完整响应头。
  RGWCopyObj_ObjStore_SWIFT() : sent_header(false) {}
  ~RGWCopyObj_ObjStore_SWIFT() override {}

  // 目标策略默认归当前请求所有者。
  int init_dest_policy() override;
  // 收集复制条件并选择替换或合并元数据。
  int get_params(optional_yield y) override;
  // 按是否已发送进度决定发完整响应还是只收尾。
  void send_response() override;
  // 进度队列只传递字节偏移，复制的最终结果由 copy_object 返回。
  void send_partial_response(off_t ofs) override;
};

// 独立读 ACL 的预留操作，默认 Swift 路由不会选择它。
class RGWGetACLs_ObjStore_SWIFT : public RGWGetACLs_ObjStore {
public:
  RGWGetACLs_ObjStore_SWIFT() {}
  ~RGWGetACLs_ObjStore_SWIFT() override {}

  // 此入口未实现单独的 ACL 回包。
  void send_response() override {}
};

// 独立写 ACL 的预留操作，普通容器策略随元数据解析。
class RGWPutACLs_ObjStore_SWIFT : public RGWPutACLs_ObjStore {
public:
  RGWPutACLs_ObjStore_SWIFT() : RGWPutACLs_ObjStore() {}
  ~RGWPutACLs_ObjStore_SWIFT() override {}

  // 此入口不额外生成写策略响应。
  void send_response() override {}
};

// 对象和容器的 OPTIONS 共用预检响应。
class RGWOptionsCORS_ObjStore_SWIFT : public RGWOptionsCORS_ObjStore {
public:
  RGWOptionsCORS_ObjStore_SWIFT() {}
  ~RGWOptionsCORS_ObjStore_SWIFT() override {}

  // 无匹配规则按拒绝返回，成功时输出跨域许可头。
  void send_response() override;
};

// 从账户请求体读取多条待删路径并汇总各批结果。
class RGWBulkDelete_ObjStore_SWIFT : public RGWBulkDelete_ObjStore {
public:
  RGWBulkDelete_ObjStore_SWIFT() {}
  ~RGWBulkDelete_ObjStore_SWIFT() override {}

  // 每次填充一批路径，达到条目上限时通过输出标志要求续读。
  int get_data(std::list<RGWBulkDelete::acct_path_t>& items,
               bool * is_truncated) override;
  // 复用清单删除的批量结果格式。
  void send_response() override;
};

// 归档上传把请求体适配为通用解包操作的顺序输入。
class RGWBulkUploadOp_ObjStore_SWIFT : public RGWBulkUploadOp_ObjStore {
  // 外层保留的长度字段，实际字节上限由局部流实例持有。
  size_t conlen;
  // 外层位置从零初始化，实际读取进度在流内部累计。
  size_t curpos;

public:
  RGWBulkUploadOp_ObjStore_SWIFT()
    : conlen(0),
      curpos(0) {
  }
  ~RGWBulkUploadOp_ObjStore_SWIFT() = default;

  // 将流的所有权交给解包循环，缺少长度则返回空指针。
  std::unique_ptr<StreamGetter> create_stream() override;
  // 逐项失败明细与外层请求状态分别编码。
  void send_response() override;
};

// 独立能力查询入口按注册表生成协议限制与功能信息。
class RGWInfo_ObjStore_SWIFT : public RGWInfo_ObjStore {
protected:
  // 每项描述可见性以及如何填充对应的能力对象。
  struct info
  {
    // 为真时只在开启管理信息后展示该项。
    bool is_admin_info;
    // 空回调只声明能力存在，非空回调负责生成具体字段。
    std::function<void (Formatter&, const ConfigProxy&, rgw::sal::Driver*)> list_data;
  };

  // 按固定顺序关联能力名称与输出规则。
  static const std::vector<std::pair<std::string, struct info>> swift_info;
public:
  RGWInfo_ObjStore_SWIFT() {}
  ~RGWInfo_ObjStore_SWIFT() override {}

  // 检查查询参数并遍历能力注册表。
  void execute(optional_yield y) override;
  // 发送已生成的信息对象，负结果按无内容处理。
  void send_response() override;
  // 公布单请求删除数量限制。
  static void list_bulk_delete(Formatter& formatter, const ConfigProxy& config, rgw::sal::Driver* driver);
  // 公布名称、大小、元数据上限及区域组存储策略。
  static void list_swift_data(Formatter& formatter, const ConfigProxy& config, rgw::sal::Driver* driver);
  // 声明临时认证的账户访问控制能力。
  static void list_tempauth_data(Formatter& formatter, const ConfigProxy& config, rgw::sal::Driver* driver);
  // 列出临时链接对外声明支持的方法。
  static void list_tempurl_data(Formatter& formatter, const ConfigProxy& config, rgw::sal::Driver* driver);
  // 公布单份静态清单允许的分段数。
  static void list_slo_data(Formatter& formatter, const ConfigProxy& config, rgw::sal::Driver* driver);
  // 期限解析失败或已到期均返回真。
  static bool is_expired(const std::string& expires, const DoutPrefixProvider* dpp);
};


// 以桶所有者的临时密钥验证表单，复用通用上传循环逐文件写入。
class RGWFormPost : public RGWPostObj_ObjStore {
  // 组合保存的路径前缀与当前分段文件名。
  std::string get_current_filename() const override;
  // 仅返回当前文件段自己的媒体类型。
  std::string get_current_content_type() const override;
  // 解析表单声明的字节上限，缺失或解析失败时返回零，非空文件会超限。
  std::size_t get_max_file_size() /*const*/;
  // 上一文件提交后探测下一段，读头失败和正常结束都返回假。
  bool is_next_file_to_upload() override;
  // 使用桶所有者的非空临时密钥逐一验证表单。
  bool is_integral();
  // 要求解析出的截止秒严格晚于当前秒。
  bool is_non_expired();
  // 按路径账户定位租户，返回已加载的桶所有者用户。
  std::unique_ptr<rgw::sal::User> get_owner_info(const req_state* s) const;

  // 按不区分大小写的字段名保存首个文件之前的控制段。
  parts_collection_t ctrl_parts;
  // 留住当前文件头，正文由通用写入循环分块消费。
  boost::optional<post_form_part> current_data_part;
  // 对象级表单暂存原对象名，后续直接拼接每个文件名。
  std::string prefix;
  // 标记整个分段流已经结束，与当前文件读完分别判断。
  bool stream_done = false;

  // 按收到的签名形式在运行时选择计算器。
  class SignatureHelper;
  // 未知格式复用始终拒绝匹配的基类实现。
  using BadSignatureHelper = SignatureHelper;
  // 具体实例同时固定摘要算法与输出编码。
  template<typename HASHFLAVOR, rgw::auth::swift::SignatureFlavor SIGNATUREFLAVOR> class SignatureHelper_x;
public:
  RGWFormPost() = default;
  ~RGWFormPost() = default;

  // 绑定操作前把对象路径转存为文件名前缀。
  void init(rgw::sal::Driver* driver,
            req_state* s,
            RGWHandler* dialect_handler) override;

  // 读至首个文件头并校验期限和签名，成功后仍须检查请求长度和写权限。
  int get_params(optional_yield y) override;
  // 返回本块字节数或负错误，续读标志仅针对当前文件。
  int get_data(ceph::bufferlist& bl, bool& again) override;
  // 提前中止时提供表单专用错误正文并保留错误码。
  int error_handler(int err_no, std::string *error_content, optional_yield y) override;
  // 进入完成阶段后，非空重定向地址会覆盖操作结果，提前中止则走 error_handler。
  void send_response() override;

  // 仅供 POST 分派判断表单类型和边界参数是否存在。
  static bool is_formpost_req(req_state* const s);
};


// 桶和对象处理器共用的站点改派与错误文档入口。
class RGWSwiftWebsiteHandler {
  // 借用请求所用驱动创建替代操作的对象句柄。
  rgw::sal::Driver* const driver;
  // 改派直接修改同一请求中的对象键和响应状态。
  req_state* const s;
  // 借用原处理器释放旧操作并初始化替代操作。
  RGWHandler_REST* const handler;

  // 检查客户端是否显式强制使用站点模式。
  bool is_web_mode() const;
  // 结合方法、身份和请求头判定是否允许改派。
  bool can_be_website_req() const;
  // 根据对象类型和字节数辨认目录标记。
  bool is_web_dir() const;
  // 在当前桶中探测传入的索引对象名。
  bool is_index_present(const std::string& index) const;

  // 使用原错误状态读取错误文档，子请求跳过再次改派。
  int serve_errordoc(int http_ret, std::string error_doc, optional_yield y);

  // 为目录路径生成补斜杠的永久重定向操作。
  RGWOp* get_ws_redirect_op();
  // 把目标改为目录索引并沿用 GET 或 HEAD 的正文选择。
  RGWOp* get_ws_index_op();
  // 用原对象名限定列表前缀，后续按容器操作取权限。
  RGWOp* get_ws_listing_op();
public:
  // 三个借用指针由外层处理器初始化时一起提供。
  RGWSwiftWebsiteHandler(rgw::sal::Driver* const driver,
                         req_state* const s,
                         RGWHandler_REST* const handler)
    : driver(driver),
      s(s),
      handler(handler) {
  }

  // 返回零会抑制外层默认错误响应，不能据此断定错误文档已成功读出。
  int error_handler(const int err_no,
                    std::string* const error_content,
		    optional_yield y);
  // 通过输出指针交还原操作或已初始化的替代操作。
  int retarget_bucket(RGWOp* op, RGWOp** new_op);
  // 仅站点目录标记进入对象改派，普通对象保持原目标。
  int retarget_object(RGWOp* op, RGWOp** new_op);
};


// 账户、容器和对象入口共享路径解析、认证及租户初始化。
class RGWHandler_REST_SWIFT : public RGWHandler_REST {
  friend class RGWRESTMgr_SWIFT;
  friend class RGWRESTMgr_SWIFT_Info;
protected:
  // 借用注册表提供的策略，处理器本身不拥有认证引擎。
  const rgw::auth::Strategy& auth_strategy;

  // 默认不分派独立 ACL 操作，读写权限通过 Swift 头表达。
  virtual bool is_acl_op() const {
    return false;
  }

  // 认证前暂存路径中的账户、容器和对象，供管理器选择层级。
  static int init_from_header(rgw::sal::Driver* driver, req_state* s,
                              const std::string& frontend_prefix);
public:
  // 各层处理器构造时只绑定策略，连接和请求稍后初始化。
  explicit RGWHandler_REST_SWIFT(const rgw::auth::Strategy& auth_strategy)
    : auth_strategy(auth_strategy) {
  }
  ~RGWHandler_REST_SWIFT() override = default;

  // 空名允许账户请求通过，非空名检查长度、编码和禁用字节。
  int validate_bucket_name(const std::string& bucket);

  // 统一复制方向并记录存储类别，再绑定通用请求上下文。
  int init(rgw::sal::Driver* driver, req_state *s, rgw::io::BasicClient *cio) override;
  // 将 Swift 策略的认证结果应用到当前请求。
  int authorize(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 用户确定后补齐租户并验证源端和目标端名称。
  int postauth_init(optional_yield y) override;

  // 该分配接口不构造独立的 Swift 策略对象。
  RGWAccessControlPolicy *alloc_policy() { return nullptr; /* return new RGWAccessControlPolicy_SWIFT; */ }
  // 若调用方交回策略指针则按单对象释放。
  void free_policy(RGWAccessControlPolicy *policy) { delete policy; }
};

// 未指定容器的请求进入账户级方法分派。
class RGWHandler_REST_Service_SWIFT : public RGWHandler_REST_SWIFT {
protected:
  // GET 列举账户下的容器。
  RGWOp *op_get() override;
  // HEAD 仅读取账户统计和属性。
  RGWOp *op_head() override;
  // PUT 只有展开归档时才提供操作。
  RGWOp *op_put() override;
  // POST 支持批量删除或账户元数据更新。
  RGWOp *op_post() override;
  // DELETE 缺少批量标志时不创建操作。
  RGWOp *op_delete() override;
public:
  using RGWHandler_REST_SWIFT::RGWHandler_REST_SWIFT;
  ~RGWHandler_REST_Service_SWIFT() override = default;
};

// 路径含容器但没有对象键时使用此处理器。
class RGWHandler_REST_Bucket_SWIFT : public RGWHandler_REST_SWIFT {
  /* We need the boost::optional here only because of handler's late
   * initialization (see the init() method). */
  // 在取得请求和驱动后原地构造，随容器处理器销毁。
  boost::optional<RGWSwiftWebsiteHandler> website_handler;
protected:
  // 权限读取阶段将 POST 识别为更新请求，允许进一步读取对象权限。
  bool is_obj_update_op() const override {
    return s->op == OP_POST;
  }

  // 按正文开关选择列对象或只取容器统计。
  RGWOp *get_obj_op(bool get_data);
  // GET 请求列表正文。
  RGWOp *op_get() override;
  // HEAD 请求统计头。
  RGWOp *op_head() override;
  // PUT 可创建容器或展开归档。
  RGWOp *op_put() override;
  // DELETE 删除指定容器。
  RGWOp *op_delete() override;
  // POST 依表单类型选择上传或更新容器配置。
  RGWOp *op_post() override;
  // OPTIONS 查询容器跨域规则。
  RGWOp *op_options() override;
public:
  using RGWHandler_REST_SWIFT::RGWHandler_REST_SWIFT;
  ~RGWHandler_REST_Bucket_SWIFT() override = default;

  // 将容器错误交给站点规则判断是否接管。
  int error_handler(int err_no, std::string *error_content, optional_yield y) override;

  // 桶权限初始化后允许改派，后续按新目标读取对象权限。
  int retarget(RGWOp* op, RGWOp** new_op, optional_yield) override {
    return website_handler->retarget_bucket(op, new_op);
  }

  // 初始化时为站点处理器提供本次请求所需的三个引用。
  int init(rgw::sal::Driver* const driver,
           req_state* const s,
           rgw::io::BasicClient* const cio) override {
    // 先构造站点处理器，再进入共享的 Swift 初始化。
    website_handler = boost::in_place<RGWSwiftWebsiteHandler>(driver, s, this);
    return RGWHandler_REST_SWIFT::init(driver, s, cio);
  }
};

// 路径带对象键时提供读写、复制和预检分派。
class RGWHandler_REST_Obj_SWIFT : public RGWHandler_REST_SWIFT {
  /* We need the boost::optional here only because of handler's late
   * initialization (see the init() method). */
  // 与对象处理器同寿命，初始化前尚未绑定请求。
  boost::optional<RGWSwiftWebsiteHandler> website_handler;
protected:
  // POST 被视为更新，通用权限读取可继续检查已有对象。
  bool is_obj_update_op() const override {
    return s->op == OP_POST;
  }

  // GET 和 HEAD 创建同种操作，仅数据开关不同。
  RGWOp *get_obj_op(bool get_data);
  // GET 允许返回对象数据。
  RGWOp *op_get() override;
  // HEAD 只返回对象头。
  RGWOp *op_head() override;
  // PUT 按归档标志及复制源决定实际写入操作。
  RGWOp *op_put() override;
  // DELETE 由对象删除操作继续解析清单参数。
  RGWOp *op_delete() override;
  // POST 可更新对象属性或以当前键为前缀上传文件。
  RGWOp *op_post() override;
  // 为仍以复制方法进入分派的请求提供复制操作。
  RGWOp *op_copy() override;
  // OPTIONS 使用共享的跨域预检操作。
  RGWOp *op_options() override;

public:
  using RGWHandler_REST_SWIFT::RGWHandler_REST_SWIFT;
  ~RGWHandler_REST_Obj_SWIFT() override = default;

  // 对象读取失败时允许站点错误文档替代默认正文。
  int error_handler(int err_no, std::string *error_content, optional_yield y) override;

  // 检查目录标记后再决定是否更换当前操作。
  int retarget(RGWOp* op, RGWOp** new_op, optional_yield) override {
    return website_handler->retarget_object(op, new_op);
  }

  // 在对象级请求初始化时绑定站点处理所需上下文。
  int init(rgw::sal::Driver* const driver,
           req_state* const s,
           rgw::io::BasicClient* const cio) override {
    // 站点处理器与后续 Swift 初始化共享同一请求状态。
    website_handler = boost::in_place<RGWSwiftWebsiteHandler>(driver, s, this);
    return RGWHandler_REST_SWIFT::init(driver, s, cio);
  }
};

// Swift 资源管理器按 URL 选择账户、容器或对象处理器。
class RGWRESTMgr_SWIFT : public RGWRESTMgr {
protected:
  // 作为根路径默认管理器时，仍先查找已注册的专用子资源。
  RGWRESTMgr* get_resource_mgr_as_default(req_state* const s,
                                          const std::string& uri,
                                          std::string* const out_uri) override {
    return this->get_resource_mgr(s, uri, out_uri);
  }

public:
  RGWRESTMgr_SWIFT() = default;
  ~RGWRESTMgr_SWIFT() override = default;

  // 解析失败返回空指针，成功时将新处理器交给 REST 框架。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state *s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;
};


// 独立跨域策略资源返回配置中的 XML 策略。
class  RGWGetCrossDomainPolicy_ObjStore_SWIFT
  : public RGWGetCrossDomainPolicy_ObjStore {
public:
  RGWGetCrossDomainPolicy_ObjStore_SWIFT() = default;
  ~RGWGetCrossDomainPolicy_ObjStore_SWIFT() override = default;

  // 写出 XML 头和完整策略正文。
  void send_response() override;
};

class  RGWGetHealthCheck_ObjStore_SWIFT
  : public RGWGetHealthCheck_ObjStore {
public:
  RGWGetHealthCheck_ObjStore_SWIFT() = default;
  ~RGWGetHealthCheck_ObjStore_SWIFT() override = default;

  void send_response() override;
};

// 此专用资源不从 URI 提取桶和对象。
class RGWHandler_SWIFT_CrossDomain : public RGWHandler_REST {
public:
  RGWHandler_SWIFT_CrossDomain() = default;
  ~RGWHandler_SWIFT_CrossDomain() override = default;

  // 仅为 GET 创建策略读取操作。
  RGWOp *op_get() override {
    return new RGWGetCrossDomainPolicy_ObjStore_SWIFT();
  }

  // 设置 Swift 方言和默认格式，再绑定通用请求上下文。
  int init(rgw::sal::Driver* const driver,
           req_state* const state,
           rgw::io::BasicClient* const cio) override {
    // 默认格式供框架使用，正常策略正文由操作按 XML 写出。
    state->dialect = "swift";
    state->formatter = new JSONFormatter;
    state->format = RGWFormat::JSON;

    return RGWHandler::init(driver, state, cio);
  }

  // 公开策略读取直接通过认证钩子。
  int authorize(const DoutPrefixProvider *dpp, optional_yield) override {
    return 0;
  }

  // 无需认证后的租户及对象初始化。
  int postauth_init(optional_yield) override {
    return 0;
  }

  // 策略来自网关配置，无需读取桶权限。
  int read_permissions(RGWOp *, optional_yield y) override {
    return 0;
  }

  // 此资源不分配对象访问策略。
  virtual RGWAccessControlPolicy *alloc_policy() { return nullptr; }
  // 与空分配接口配对，无策略资源需要释放。
  virtual void free_policy(RGWAccessControlPolicy *policy) {}
};

// 跨域策略使用独立资源管理器，注册时已确定路径。
class RGWRESTMgr_SWIFT_CrossDomain : public RGWRESTMgr {
protected:
  // 匹配此资源后不再向下寻找容器处理器。
  RGWRESTMgr *get_resource_mgr(req_state* const s,
                               const std::string& uri,
                               std::string* const out_uri) override {
    return this;
  }

public:
  RGWRESTMgr_SWIFT_CrossDomain() = default;
  ~RGWRESTMgr_SWIFT_CrossDomain() override = default;

  // 标记 Swift 协议后创建不依赖认证注册表的专用处理器。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state* const s,
                               const rgw::auth::StrategyRegistry&,
                               const std::string&) override {
    s->prot_flags |= RGW_REST_SWIFT;
    return new RGWHandler_SWIFT_CrossDomain;
  }
};


class RGWHandler_SWIFT_HealthCheck : public RGWHandler_REST {
public:
  RGWHandler_SWIFT_HealthCheck() = default;
  ~RGWHandler_SWIFT_HealthCheck() override = default;

  RGWOp *op_get() override {
    return new RGWGetHealthCheck_ObjStore_SWIFT();
  }

  int init(rgw::sal::Driver* const driver,
           req_state* const state,
           rgw::io::BasicClient* const cio) override {
    state->dialect = "swift";
    state->formatter = new JSONFormatter;
    state->format = RGWFormat::JSON;

    return RGWHandler::init(driver, state, cio);
  }

  int authorize(const DoutPrefixProvider *dpp, optional_yield y) override {
    return 0;
  }

  int postauth_init(optional_yield) override {
    return 0;
  }

  int read_permissions(RGWOp *, optional_yield y) override {
    return 0;
  }

  virtual RGWAccessControlPolicy *alloc_policy() { return nullptr; }
  virtual void free_policy(RGWAccessControlPolicy *policy) {}
};

class RGWRESTMgr_SWIFT_HealthCheck : public RGWRESTMgr {
protected:
  RGWRESTMgr *get_resource_mgr(req_state* const s,
                               const std::string& uri,
                               std::string* const out_uri) override {
    return this;
  }

public:
  RGWRESTMgr_SWIFT_HealthCheck() = default;
  ~RGWRESTMgr_SWIFT_HealthCheck() override = default;

  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state* const s,
                               const rgw::auth::StrategyRegistry&,
                               const std::string&) override {
    s->prot_flags |= RGW_REST_SWIFT;
    return new RGWHandler_SWIFT_HealthCheck;
  }
};


// 能力查询使用 Swift 方言及固定的 JSON 响应格式。
class RGWHandler_REST_SWIFT_Info : public RGWHandler_REST_SWIFT {
public:
  using RGWHandler_REST_SWIFT::RGWHandler_REST_SWIFT;
  ~RGWHandler_REST_SWIFT_Info() override = default;

  // GET 只创建能力查询操作。
  RGWOp *op_get() override {
    return new RGWInfo_ObjStore_SWIFT();
  }

  // 跳过普通版本路径解析，直接初始化请求格式和连接。
  int init(rgw::sal::Driver* const driver,
           req_state* const state,
           rgw::io::BasicClient* const cio) override {
    // 请求方言仍为 Swift，能力表统一写入 JSON 格式化器。
    state->dialect = "swift";
    state->formatter = new JSONFormatter;
    state->format = RGWFormat::JSON;

    return RGWHandler::init(driver, state, cio);
  }

  // 专用入口直接通过认证，管理信息筛选由操作自行判断。
  int authorize(const DoutPrefixProvider *dpp, optional_yield) override {
    return 0;
  }

  // 能力表不依赖用户租户或对象键。
  int postauth_init(optional_yield) override {
    return 0;
  }

  // 此资源不读取桶或对象的访问策略。
  int read_permissions(RGWOp *, optional_yield y) override {
    return 0;
  }
};

// 将已匹配的信息查询路径交给专用处理器。
class RGWRESTMgr_SWIFT_Info : public RGWRESTMgr {
public:
  RGWRESTMgr_SWIFT_Info() = default;
  ~RGWRESTMgr_SWIFT_Info() override = default;

  // 接受公共注册表接口，返回能力查询的处理器实例。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;
};
