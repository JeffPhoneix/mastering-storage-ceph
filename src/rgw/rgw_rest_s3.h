// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

// HTTP 时间头格式化缓冲区的容量按字节计，包含字符串结束符。
#define TIME_BUF_SIZE 128

#include <mutex>
#include <string_view>

#include <boost/container/static_vector.hpp>
#include <boost/crc.hpp>

#include "common/sstring.hh"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_http_errors.h"
#include "rgw_acl_s3.h"
#include "rgw_policy_s3.h"
#include "rgw_lc_s3.h"
#include "rgw_keystone.h"
#include "rgw_rest_conn.h"
#include "rgw_ldap.h"

#include "rgw_token.h"
#include "include/ceph_assert.h"

#include "rgw_auth.h"
#include "rgw_auth_filters.h"
#include "rgw_sts.h"

// 批量删除逐项转换错误，外层请求的状态行可在各项完成前发出。
struct rgw_http_error {
  // 记录该项对应的 HTTP 状态，供操作日志使用。
  int http_ret;
  // 指向错误表或兜底字面量，供响应中的 Code 和 Message 共用。
  const char *s3_code;
};

// 用取正后的错误号查 S3 映射，未命中时填入 500 和 UnknownError。
void rgw_get_errno_s3(struct rgw_http_error *e, int err_no);

// 普通对象 GET 和 HEAD 共用读取路径，由分派时设置的 get_data 决定是否发送正文。
class RGWGetObj_ObjStore_S3 : public RGWGetObj_ObjStore
{
protected:
  // Serving a custom error page from an object is really a 200 response with
  // just the status line altered.
  // 零表示沿用正常状态，网站错误页可保留对象内容并改写状态码。
  int custom_http_ret = 0;
  // 仅在校验和模式头指定 ENABLED 时请求回传校验信息。
  bool checksum_mode{false};
  // 保存准备解密时生成的响应头，等到首次输出时一并发送。
  std::map<std::string, std::string> crypt_http_responses;
  // 按缓存头重建请求头并再次认证，复验成功且原有 Range 时恢复原值，否则移除 Range。
  int override_range_hdr(const rgw::auth::StrategyRegistry& auth_registry, optional_yield y);
  // 客户端提供令牌且服务可用时启用带外传输，服务不可用则报错。
  bool rdma_active = false;
  // 读链结束后才置位，通知发送函数核对累计长度并发起写入。
  bool rdma_complete = false;
  // 保留客户端令牌，供最终 RDMA 写入定位远端缓冲区。
  std::string rdma_descriptor;
  // 按需借用服务端缓冲区，正常归还后清空指针，提前退出由析构兜底。
  void* rdma_buf = nullptr;
  // 已复制的字节数也是下一块的写入位置，完成时必须等于请求总长度。
  size_t rdma_buf_offset = 0;
public:
  RGWGetObj_ObjStore_S3() {}
  // 回收因读失败等原因仍由本次请求持有的 RDMA 缓冲区。
  ~RGWGetObj_ObjStore_S3() override;

  // 首次认证通过且具备缓存读取能力时，才接受缓存头触发的二次认证。
  int verify_requester(const rgw::auth::StrategyRegistry& auth_registry, optional_yield y) override;
  // 解析分段号、校验和模式及传输令牌，系统同步请求还可指定跳过解密。
  int get_params(optional_yield y) override;
  // 读链结束后同步写入客户端缓冲区，确认写足才返回 HTTP 成功，失败则转入错误回包。
  void send_response() override;
  // 用空数据段重入输出路径，让已有的操作错误决定响应状态。
  int send_response_data_error(optional_yield y) override;
  // 按字节偏移和长度输出当前片段，带外模式先累积数据，短写也算失败。
  int send_response_data(bufferlist& bl, off_t ofs, off_t len) override;
  // 网站处理器可在发送响应头前指定错误页的 HTTP 状态。
  void set_custom_http_response(int http_ret) { custom_http_ret = http_ret; }
  // 依据对象属性和清单把解密过滤器接到下游回调前，跳过解密时直接成功。
  int get_decrypt_filter(std::unique_ptr<RGWGetObj_Filter>* filter,
                         RGWGetObj_Filter* cb,
                         bufferlist* manifest_bl) override;
};

// 对象标签查询只读取标签属性，无需发送对象数据。
class RGWGetObjTags_ObjStore_S3 : public RGWGetObjTags_ObjStore
{
public:
  RGWGetObjTags_ObjStore_S3() {}
  ~RGWGetObjTags_ObjStore_S3() {}

  // 成功时输出 TagSet，有标签才解码属性，解码失败将操作结果记为输入输出错误。
  void send_response_data(bufferlist &bl) override;
};

// 对象标签写入先按是否指定版本检查权限，再由执行阶段解析请求体。
class RGWPutObjTags_ObjStore_S3 : public RGWPutObjTags_ObjStore
{
public:
  RGWPutObjTags_ObjStore_S3() {}
  ~RGWPutObjTags_ObjStore_S3() {}

  // 限量读入 Tagging XML 并重建标签集，编码后的 tags_bl 供原子更新使用。
  int get_params(optional_yield y) override;
  // 把解析或属性更新的结果写入响应，标签冲突映射为 409。
  void send_response() override;
};

// 删除对象的标签属性，保留对象本身。
class RGWDeleteObjTags_ObjStore_S3 : public RGWDeleteObjTags
{
public:
  ~RGWDeleteObjTags_ObjStore_S3() override {}
  // 删除成功返回 204，失败沿用操作错误。
  void send_response() override;
};

// 桶标签查询从桶属性取得标签集。
class RGWGetBucketTags_ObjStore_S3 : public RGWGetBucketTags_ObjStore
{
  // 此处声明的缓冲区与回包参数分开，解码使用实际传入的 bl。
  bufferlist tags_bl;
public:
  // 仅在存在标签时解码属性，成功时即使为空也输出 TagSet。
  void send_response_data(bufferlist &bl) override;
};

// 桶级标签更新使用独立于对象标签的数量限制。
class RGWPutBucketTags_ObjStore_S3 : public RGWPutBucketTags_ObjStore
{
public:
  // 将 XML 重建为最多含 50 项的桶标签集，读取或校验失败时停止。
  int get_params(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 返回桶标签写入状态，无需再列出标签内容。
  void send_response() override;
};

// 删除桶标签配置，不遍历桶内对象。
class RGWDeleteBucketTags_ObjStore_S3 : public RGWDeleteBucketTags
{
public:
  // 将桶属性删除结果映射为请求状态。
  void send_response() override;
};

// 读取桶同步策略中映射到 S3 复制规则的部分。
class RGWGetBucketReplication_ObjStore_S3 : public RGWGetBucketReplication_ObjStore
{
public:
  // 汇合启用组和禁用组，成功时按复制配置格式输出。
  void send_response_data() override;
};

// 把 S3 复制配置转换为桶同步策略。
class RGWPutBucketReplication_ObjStore_S3 : public RGWPutBucketReplication_ObjStore
{
public:
  // 解析复制规则并转换为同步策略组，非元数据主区保留原始正文以便转发。
  int get_params(optional_yield y) override;
  // 回传复制配置更新结果，不等待对象逐个复制。
  void send_response() override;
};

// 删除 S3 管理的复制规则，保留其他同步组。
class RGWDeleteBucketReplication_ObjStore_S3 : public RGWDeleteBucketReplication_ObjStore
{
protected:
  // 从传入策略中同时移除启用组和禁用组。
  void update_sync_policy(rgw_sync_policy_info *policy) override;
public:
  // 回包反映策略删除结果。
  void send_response() override;
};

// 服务根路径列出用户的桶，按批输出以免先缓存完整列表。
class RGWListBuckets_ObjStore_S3 : public RGWListBuckets_ObjStore {
public:
  RGWListBuckets_ObjStore_S3() {}
  ~RGWListBuckets_ObjStore_S3() override {}

  // 有续传令牌或页大小时才分页，显式页大小限 1 至 10000，两者皆无时上限为负一。
  int get_params(optional_yield y) override;
  // 成功即写所有者并打开桶列表，空列表也保留外层结构。
  void send_response_begin(bool has_buckets) override;
  // 仅在列表已打开时遍历本批借用的桶条目，随即刷新输出。
  void send_response_data(std::span<const RGWBucketEnt> buckets) override;
  // 闭合已打开的列表，游标非空时附带下一页令牌并重置格式化器。
  void send_response_end() override;
};

// 服务级 usage 请求查询指定时间段的用量。
class RGWGetUsage_ObjStore_S3 : public RGWGetUsage_ObjStore {
public:
  RGWGetUsage_ObjStore_S3() {}
  ~RGWGetUsage_ObjStore_S3() override {}

  // 从查询串取起止日期，留给用量查询阶段解释。
  int get_params(optional_yield y) override ;
  // 将用量统计按类别组织后返回。
  void send_response() override;
};

// 桶内列举以对象键为游标，版本列表还需要版本号定位。
class RGWListBucket_ObjStore_S3 : public RGWListBucket_ObjStore {
protected:
  // 系统请求可要求在版本列表中额外包裹对象条目。
  bool objs_container;
  // 客户端指定 URL 编码时转换输出的键名，避免改变实际查询游标。
  bool encode_key {false};
  // 可选对象属性中包含 RestoreStatus 时才请求附加恢复状态。
  bool fetch_restore_status {false};
  // 两版共用前缀、分隔符和页大小解析，系统请求还能指定索引分片。
  int get_common_params();
  // 输出普通列表的公共字段、截断标志和折叠后的公共前缀。
  void send_common_response();
  // 版本列表共用桶名和分页信息，具体版本条目由各版补齐。
  void send_common_versioned_response();
  public:
  // 默认不增加系统请求专用的对象容器。
  RGWListBucket_ObjStore_S3() : objs_container(false) {
    // 未指定 max-keys 时每页默认上限为 1000 项。
    default_max = 1000;
  }
  ~RGWListBucket_ObjStore_S3() override {}

  // 普通列举取 marker，版本列举分别取键和版本两个标记。
  int get_params(optional_yield y) override;
  // 先处理操作失败，再按是否列版本选择响应结构。
  void send_response() override;
  // 输出版本和删除标记，让调用者能区分历史对象与删除记录。
  void send_versioned_response();
};

// 第二版列举沿用桶查询逻辑，改用续传令牌和可选起始键。
class RGWListBucket_ObjStore_S3v2 : public RGWListBucket_ObjStore_S3 {
  // 由 fetch-owner 控制是否在条目中附带所有者。
  bool fetchOwner;
  // 记录参数是否出现，回显时区分未提供和显式空值。
  bool start_after_exist;
  // 用参数存在性决定游标优先级，即使令牌为空也优先于起始键。
  bool continuation_token_exist;
  // 保存客户端给出的起始键，便于在响应中原样引用。
  std::string startAfter;
  // 保存本页输入令牌，与后端产生的下一页游标分开。
  std::string continuation_token;
public:
  // 默认省略条目所有者，客户端可显式要求返回。
  RGWListBucket_ObjStore_S3v2() :  fetchOwner(false) {
  }
  ~RGWListBucket_ObjStore_S3v2() override {}

  // 先解析公共条件，再以续传令牌或缺省的起始键设置 marker。
  int get_params(optional_yield y) override;
  // 输出本页计数和分页令牌，版本查询另走版本响应。
  void send_response() override;
  // 按第二版的游标和所有者选项输出版本列表。
  void send_versioned_response();
};

// location 子资源查询桶所在区域。
class RGWGetBucketLocation_ObjStore_S3 : public RGWGetBucketLocation {
public:
  RGWGetBucketLocation_ObjStore_S3() {}
  ~RGWGetBucketLocation_ObjStore_S3() override {}

  // 将桶的区域信息写入 LocationConstraint。
  void send_response() override;
};

// 读取桶的版本控制状态及多因素删除设置。
class RGWGetBucketVersioning_ObjStore_S3 : public RGWGetBucketVersioning {
public:
  RGWGetBucketVersioning_ObjStore_S3() {}
  ~RGWGetBucketVersioning_ObjStore_S3() override {}

  // 用版本配置响应区分已启用和已暂停状态。
  void send_response() override;
};

// 更新桶的版本控制配置。
class RGWSetBucketVersioning_ObjStore_S3 : public RGWSetBucketVersioning {
public:
  RGWSetBucketVersioning_ObjStore_S3() {}
  ~RGWSetBucketVersioning_ObjStore_S3() override {}

  // 从 XML 提取版本状态和可选的多因素删除设置，拒绝无法识别的状态。
  int get_params(optional_yield y) override;
  // 将版本配置变更结果写回客户端。
  void send_response() override;
};

// 读取静态网站配置时返回规则本身。
class RGWGetBucketWebsite_ObjStore_S3 : public RGWGetBucketWebsite {
public:
  RGWGetBucketWebsite_ObjStore_S3() {}
  ~RGWGetBucketWebsite_ObjStore_S3() override {}

  // 输出索引页、错误页等配置，缺失时返回相应错误。
  void send_response() override;
};

// 为桶设置静态网站访问规则。
class RGWSetBucketWebsite_ObjStore_S3 : public RGWSetBucketWebsite {
public:
  RGWSetBucketWebsite_ObjStore_S3() {}
  ~RGWSetBucketWebsite_ObjStore_S3() override {}

  // 读取并校验网站配置文档，供后续桶信息更新。
  int get_params(optional_yield y) override;
  // 报告配置写入结果，不在此处执行重定向。
  void send_response() override;
};

// 清除桶的网站配置，保留网站引用的对象。
class RGWDeleteBucketWebsite_ObjStore_S3 : public RGWDeleteBucketWebsite {
public:
  RGWDeleteBucketWebsite_ObjStore_S3() {}
  ~RGWDeleteBucketWebsite_ObjStore_S3() override {}

  // 将网站配置删除结果转换为 HTTP 状态。
  void send_response() override;
};

// 普通桶 HEAD 查询以响应头报告桶信息。
class RGWStatBucket_ObjStore_S3 : public RGWStatBucket_ObjStore {
public:
  RGWStatBucket_ObjStore_S3() {}
  ~RGWStatBucket_ObjStore_S3() override {}

  // 按需附加统计头，只有桶所有者能看到相应配额设置。
  void send_response() override;
  // 以 read-stats 参数是否存在决定是否请求统计。
  int get_params(optional_yield y) override;
};

// 无其他子资源匹配的桶 PUT 进入建桶流程。
class RGWCreateBucket_ObjStore_S3 : public RGWCreateBucket_ObjStore {
public:
  RGWCreateBucket_ObjStore_S3() {}
  ~RGWCreateBucket_ObjStore_S3() override {}

  // 非系统请求先校验桶名，再构造初始 ACL 并读取建桶参数。
  int get_params(optional_yield y) override;
  // 按配置决定是否把桶已存在视作成功，系统请求成功时另以 JSON 返回桶信息和版本。
  void send_response() override;
};

// 桶 DELETE 未选中配置子资源时请求删除桶本身。
class RGWDeleteBucket_ObjStore_S3 : public RGWDeleteBucket_ObjStore {
public:
  RGWDeleteBucket_ObjStore_S3() {}
  ~RGWDeleteBucket_ObjStore_S3() override {}

  // 删桶成功返回 204，失败时保留桶非空等具体错误。
  void send_response() override;
};

// 对象 PUT 同时承接普通上传和分段写入，复制分段还需读取源对象。
class RGWPutObj_ObjStore_S3 : public RGWPutObj_ObjStore {
private:
  // 收集目标对象加密方式对应的 HTTP 响应头。
  std::map<std::string, std::string> crypt_http_responses;
  // 令牌存在且服务可用时标记带外上传，普通写入成功后回报传输字节数。
  bool rdma_active = false;

public:
  RGWPutObj_ObjStore_S3() {}
  ~RGWPutObj_ObjStore_S3() override {}

  // 校验带外传输能力、正文长度或分块编码，再解析上传参数。
  int get_params(optional_yield y) override;
  // 基类返回零表示输入结束，此时完成签名载荷校验，失败直接返回负值。
  int get_data(bufferlist& bl) override;
  // 普通上传返回实体标签等响应头，复制分段另输出复制结果。
  void send_response() override;

  // 将加密处理器接在写入端之前，分段上传从既有上传元数据恢复加密配置。
  int get_encrypt_filter(std::unique_ptr<rgw::sal::DataProcessor> *filter,
                         rgw::sal::DataProcessor *cb) override;
  // 复制分段时按源对象属性和清单构造读端解密链。
  int get_decrypt_filter(std::unique_ptr<RGWGetObj_Filter>* filter,
                         RGWGetObj_Filter* cb,
                         std::map<std::string, bufferlist>& attrs,
                         bufferlist* manifest_bl) override;
};

// 浏览器表单上传要先取得文件前的表单字段，才能核验上传策略。
class RGWPostObj_ObjStore_S3 : public RGWPostObj_ObjStore {
  // 按字段名保存已解析的表单部分，供策略校验和成功响应取值。
  parts_collection_t parts;
  // 文件部分提供的名称可替换对象键中的文件名占位符。
  std::string filename;
  // 保存表单指定的内容类型，供基类构造对象元数据。
  std::string content_type;
  // 汇集策略条件要匹配的实际表单值。
  RGWPolicyEnv env;
  // 解码后的策略还给出允许上传的最小和最大字节数。
  RGWPolicy post_policy;
  // 保存表单上传启用加密后需回传的头字段。
  std::map<std::string, std::string> crypt_http_responses;

  // 借用请求所用的策略注册表，读取表单策略时仍须有效。
  const rgw::auth::StrategyRegistry* auth_registry_ptr = nullptr;

  // 表单含策略时先校验其编码文本的签名，再解码并核对上传条件。
  int get_policy(optional_yield y);
  // 从表单标签字段重建待写入的对象标签。
  int get_tags();
  // 用本次文件名替换对象键中首个文件名占位符。
  void rebuild_key(rgw::sal::Object* obj);

  // 向上传基类返回替换后的对象键，可能包含客户端指定的路径前缀。
  std::string get_current_filename() const override;
  // 提供本次文件对应的内容类型。
  std::string get_current_content_type() const override;

  // 将表单中的校验和等属性补入请求环境，供通用请求头解析代码读取。
  inline void put_prop(const std::string_view k, const std::string_view v) {
    /* assume the caller will mangle the key name, if required */
    // 取得当前请求持有的环境映射，调用方已按环境键格式转换名称。
    auto& map = const_cast<env_map_t&>(s->info.env->get_map());
    // 插入映射时保留已有同名值，表单字段不会覆盖它。
    map.insert(env_map_t::value_type(k, v));
  }

public:
  RGWPostObj_ObjStore_S3() {}
  ~RGWPostObj_ObjStore_S3() override {}

  // 在常规身份校验入口保留后续表单认证所需的策略来源。
  int verify_requester(const rgw::auth::StrategyRegistry& auth_registry, optional_yield y) override {
    // 只保存引用地址，策略注册表的生命周期由外层管理。
    auth_registry_ptr = &auth_registry;
    // 继续执行基类请求者校验，原样传回失败码。
    return RGWPostObj_ObjStore::verify_requester(auth_registry, y);
  }

  // 读取文件前的各个字段，检查策略和标签后设置上传长度范围。
  int get_params(optional_yield y) override;
  // 文件部分结束后读完剩余表单参数，避免遗留未消费的请求体。
  int complete_get_params();

  // 上传成功后按表单指定的重定向或成功状态回包，失败走错误响应。
  void send_response() override;
  // 每次最多读一个配置块，未碰到表单边界时以 again 请求继续读取。
  int get_data(ceph::bufferlist& bl, bool& again) override;
  // 将表单选择的加密方式应用到文件数据流，再交给下游写入。
  int get_encrypt_filter(std::unique_ptr<rgw::sal::DataProcessor> *filter,
                         rgw::sal::DataProcessor *cb) override;
};

// 对象 restore 请求可发起恢复，也可遇到已有的恢复任务。
class RGWRestoreObj_ObjStore_S3 : public RGWRestoreObj_ObjStore {

public:
  RGWRestoreObj_ObjStore_S3() {}
  ~RGWRestoreObj_ObjStore_S3() override {}

  // 限量读入恢复请求并解析 XML 中的恢复选项。
  int get_params(optional_yield y) override;
  // 新请求受理返回 202，已经恢复和正在恢复分别按后端状态回包。
  void send_response() override;
};

// 对象删除允许客户端附加条件，避免误删已发生变化的对象。
class RGWDeleteObj_ObjStore_S3 : public RGWDeleteObj_ObjStore {
public:
  RGWDeleteObj_ObjStore_S3() {}
  ~RGWDeleteObj_ObjStore_S3() override {}

  // 解析实体标签、修改时间和大小条件，拒绝无效时间格式。
  int get_params(optional_yield y) override;
  // 回传删除结果及适用的版本号和删除标记。
  void send_response() override;
};

// 对象复制在目标端写入，源条件和目标策略分别解析。
class RGWCopyObj_ObjStore_S3 : public RGWCopyObj_ObjStore {
  // 首次进度回调或最终回包发出响应头后置位，后续只写正文。
  bool sent_header;
public:
  // 即使复制没有进度回调，也要由最终回包补发响应头。
  RGWCopyObj_ObjStore_S3() : sent_header(false) {}
  ~RGWCopyObj_ObjStore_S3() override {}

  // 用目标所有者和请求授权头构造目标对象 ACL。
  int init_dest_policy() override;
  // 解析源条件、元数据和标签指令，识别需要额外检查放置规则的自复制。
  int get_params(optional_yield y) override;
  // 对需要检查的自复制，源与目标放置规则相同则拒绝。
  int check_storage_class(const rgw_placement_rule& src_placement) override;
  // 首次调用开启分块响应，后续以字节偏移报告进度并保持连接。
  void send_partial_response(off_t ofs) override;
  // 若此前没有进度则先启动响应，成功时补写修改时间和实体标签。
  void send_response() override;
};

// 桶和对象的 ACL 查询共用同一响应实现。
class RGWGetACLs_ObjStore_S3 : public RGWGetACLs_ObjStore {
public:
  RGWGetACLs_ObjStore_S3() {}
  ~RGWGetACLs_ObjStore_S3() override {}

  // 发送操作层已经序列化的访问控制列表。
  void send_response() override;
};

// ACL 写入既可从请求头取得授权规则，也可携带策略正文。
class RGWPutACLs_ObjStore_S3 : public RGWPutACLs_ObjStore {
public:
  RGWPutACLs_ObjStore_S3() {}
  ~RGWPutACLs_ObjStore_S3() override {}

  // 桶目标先排除不适用的预设 ACL，再按所有者构造策略。
  int get_policy_from_state(const ACLOwner& owner,
                            RGWAccessControlPolicy& p) override;
  // 报告访问控制策略是否成功写入。
  void send_response() override;
  // 读取后完成载荷校验，已解析长度且基类报缺少长度时允许仅用请求头。
  int get_params(optional_yield y) override;
};

// attributes 查询只返回点选的对象属性。
class RGWGetObjAttrs_ObjStore_S3 : public RGWGetObjAttrs_ObjStore {
public:
  RGWGetObjAttrs_ObjStore_S3() {}
  ~RGWGetObjAttrs_ObjStore_S3() override {}

  // 将请求的属性名转换成输出掩码，并解析分段列表参数。
  int get_params(optional_yield y) override;
  // 即使不读取正文也要验证客户提供的加密密钥，此处不安装数据过滤器。
  int get_decrypt_filter(std::unique_ptr<RGWGetObj_Filter>* filter,
                         RGWGetObj_Filter* cb,
                         bufferlist* manifest_bl) override;
  // 依据掩码输出校验和、分段信息或对象大小等字段。
  void send_response() override;
};

// 从桶属性恢复生命周期规则，供 S3 查询使用。
class RGWGetLC_ObjStore_S3 : public RGWGetLC_ObjStore {
protected:
  // 保存本次解码的配置，成功后由响应阶段序列化。
  RGWLifecycleConfiguration_S3 config;
public:
  RGWGetLC_ObjStore_S3() {}
  ~RGWGetLC_ObjStore_S3() override {}
  // 查找生命周期属性，缺失返回未找到，格式损坏返回输入输出错误。
  void execute(optional_yield y) override;

 // 将属性缺失映射为专用的生命周期配置错误。
 void send_response() override;
};

// 设置桶的生命周期规则，具体写入由基类负责。
class RGWPutLC_ObjStore_S3 : public RGWPutLC_ObjStore {
public:
  RGWPutLC_ObjStore_S3() {}
  ~RGWPutLC_ObjStore_S3() override {}

 // 回包表示配置操作结果，规则执行由生命周期任务负责。
 void send_response() override;
};

// 删除桶的生命周期配置。
class RGWDeleteLC_ObjStore_S3 : public RGWDeleteLC_ObjStore {
public:
  RGWDeleteLC_ObjStore_S3() {}
  ~RGWDeleteLC_ObjStore_S3() override {}

 // 告知客户端规则删除结果，不列举受规则影响的对象。
 void send_response() override;
};

// 查询桶为跨域请求配置的规则集。
class RGWGetCORS_ObjStore_S3 : public RGWGetCORS_ObjStore {
public:
  RGWGetCORS_ObjStore_S3() {}
  ~RGWGetCORS_ObjStore_S3() override {}

  // 成功时输出跨域配置文档。
  void send_response() override;
};

// 更新桶所允许的跨域来源、方法和请求头。
class RGWPutCORS_ObjStore_S3 : public RGWPutCORS_ObjStore {
public:
  RGWPutCORS_ObjStore_S3() {}
  ~RGWPutCORS_ObjStore_S3() override {}

  // 校验跨域配置 XML 及规则数量，配置上限为负时采用 100 条。
  int get_params(optional_yield y) override;
  // 将规则校验或保存失败反馈给调用方。
  void send_response() override;
};

// 清除桶上的跨域访问规则。
class RGWDeleteCORS_ObjStore_S3 : public RGWDeleteCORS_ObjStore {
public:
  RGWDeleteCORS_ObjStore_S3() {}
  ~RGWDeleteCORS_ObjStore_S3() override {}

  // 返回删除配置的状态，无需生成规则列表。
  void send_response() override;
};

// OPTIONS 预检使用跨域匹配结果决定响应头。
class RGWOptionsCORS_ObjStore_S3 : public RGWOptionsCORS_ObjStore {
public:
  RGWOptionsCORS_ObjStore_S3() {}
  ~RGWOptionsCORS_ObjStore_S3() override {}

  // 来源未匹配时按拒绝访问回包，成功时发送允许的来源、方法和缓存时间等头字段。
  void send_response() override;
};

// 查询桶的默认服务端加密设置。
class RGWGetBucketEncryption_ObjStore_S3 : public RGWGetBucketEncryption_ObjStore {
public:
  RGWGetBucketEncryption_ObjStore_S3() {}
  ~RGWGetBucketEncryption_ObjStore_S3() override {}

  // 将默认加密规则编码为 S3 配置响应。
  void send_response() override;
};

// 设置后续对象写入可采用的桶级加密默认值。
class RGWPutBucketEncryption_ObjStore_S3 : public RGWPutBucketEncryption_ObjStore {
public:
  RGWPutBucketEncryption_ObjStore_S3() {}
  ~RGWPutBucketEncryption_ObjStore_S3() override {}

  // 返回默认加密配置的更新结果。
  void send_response() override;
};

// 删除桶级默认加密配置，操作目标不包括现有对象数据。
class RGWDeleteBucketEncryption_ObjStore_S3 : public RGWDeleteBucketEncryption_ObjStore {
public:
  RGWDeleteBucketEncryption_ObjStore_S3() {}
  ~RGWDeleteBucketEncryption_ObjStore_S3() override {}

  // 将配置删除结果写入响应状态。
  void send_response() override;
};

// 读取桶的对象所有权控制规则。
class RGWGetBucketOwnershipControls_ObjStore_S3 : public RGWGetBucketOwnershipControls_ObjStore {
 public:
  // 按所有权配置的 XML 结构返回规则。
  void send_response() override;
};

// 更新新对象的所有权控制方式。
class RGWPutBucketOwnershipControls_ObjStore_S3 : public RGWPutBucketOwnershipControls_ObjStore {
  // 限量读取并要求存在 OwnershipControls 根元素，解码失败按 XML 错误返回。
  int get_params(optional_yield y) override;
 public:
  // 反馈所有权规则是否成功更新。
  void send_response() override;
};

// 清除显式设置的对象所有权规则。
class RGWDeleteBucketOwnershipControls_ObjStore_S3 : public RGWDeleteBucketOwnershipControls_ObjStore {
 public:
  // 返回删除所有权配置的结果。
  void send_response() override;
};

// 读取桶的请求费用承担方式。
class RGWGetRequestPayment_ObjStore_S3 : public RGWGetRequestPayment {
public:
  RGWGetRequestPayment_ObjStore_S3() {}
  ~RGWGetRequestPayment_ObjStore_S3() override {}

  // 将付款方表示为请求者或桶所有者。
  void send_response() override;
};

// 修改桶的请求者付费开关。
class RGWSetRequestPayment_ObjStore_S3 : public RGWSetRequestPayment {
public:
  RGWSetRequestPayment_ObjStore_S3() {}
  ~RGWSetRequestPayment_ObjStore_S3() override {}

  // 从支付配置中提取付款方，供基类更新桶设置。
  int get_params(optional_yield y) override;
  // 回包反映付费配置变更结果。
  void send_response() override;
};

// 发起分段上传时确定各段共享的对象属性。
class RGWInitMultipart_ObjStore_S3 : public RGWInitMultipart_ObjStore {
private:
  // 记录初始化加密上下文时生成的响应头。
  std::map<std::string, std::string> crypt_http_responses;
public:
  RGWInitMultipart_ObjStore_S3() {}
  ~RGWInitMultipart_ObjStore_S3() override {}

  // 检查 ACL、标签、保留条件以及校验和算法与类型的组合。
  int get_params(optional_yield y) override;
  // 成功时返回上传标识，后续上传、合并和中止均以此定位。
  void send_response() override;
  // 将加密参数写入上传属性，供各分段沿用。
  int prepare_encryption(std::map<std::string, bufferlist>& attrs) override;
};

// 完成分段上传时将指定分段清单合并成目标对象。
class RGWCompleteMultipart_ObjStore_S3 : public RGWCompleteMultipart_ObjStore {
private:
  // 保留核对上传加密属性后需要回传的头字段。
  std::map<std::string, std::string> crypt_http_responses;
public:
  RGWCompleteMultipart_ObjStore_S3() {}
  ~RGWCompleteMultipart_ObjStore_S3() override {}

  // 读取分段清单并提取条件头，最终返回载荷校验结果。
  int get_params(optional_yield y) override;
  // 先检查桶是否已禁用客户密钥，未启用校验和且未传密钥头时可跳过相应密钥验证。
  int verify_encryption(std::map<std::string, bufferlist>& attrs,
                        rgw::cksum::Type cksum_type) override;
  // 返回合并结果，按需附带版本和加密信息。
  void send_response() override;
};

// 对象 DELETE 带非空上传标识时中止对应上传。
class RGWAbortMultipart_ObjStore_S3 : public RGWAbortMultipart_ObjStore {
public:
  RGWAbortMultipart_ObjStore_S3() {}
  ~RGWAbortMultipart_ObjStore_S3() override {}

  // 返回中止结果，客户端可据此判断本次清理请求是否成功。
  void send_response() override;
};

// 对指定上传标识列举已经写入的分段。
class RGWListMultipart_ObjStore_S3 : public RGWListMultipart_ObjStore {
public:
  RGWListMultipart_ObjStore_S3() {}
  ~RGWListMultipart_ObjStore_S3() override {}

  // 返回分段编号、实体标签和用于翻页的标记。
  void send_response() override;
};

// 桶级 uploads 查询列出尚未完成的上传。
class RGWListBucketMultiparts_ObjStore_S3 : public RGWListBucketMultiparts_ObjStore {
public:
  RGWListBucketMultiparts_ObjStore_S3() {
    // 未指定 max-uploads 时默认每页最多列出 1000 项。
    default_max = 1000;
  }
  ~RGWListBucketMultiparts_ObjStore_S3() override {}

  // 输出上传记录以及下一页所需的键和上传标识。
  void send_response() override;
};

// 批量删除先发请求级状态，再逐个输出对象结果。
class RGWDeleteMultiObj_ObjStore_S3 : public RGWDeleteMultiObj_ObjStore {
public:
  RGWDeleteMultiObj_ObjStore_S3() {}
  ~RGWDeleteMultiObj_ObjStore_S3() override {}

  // 读取删除清单和治理模式绕过请求，随后完成载荷校验。
  int get_params(optional_yield y) override;
  // 只发送一次整体状态，单项失败另写入正文。
  void send_status() override;
  // 打开分块传输的 DeleteResult 并刷新起始内容。
  void begin_response() override;
  // 按键和版本输出单项结果，静默模式省略成功项，失败仍给出 S3 错误码。
  void send_partial_response(const rgw_obj_key& key, bool delete_marker,
                             const std::string& marker_version_id,
                             int ret) override;
  // 刷新剩余的批量删除结果并重置格式化器。
  void end_response() override;
};

// 设置桶级对象锁及默认保留规则。
class RGWPutBucketObjectLock_ObjStore_S3 : public RGWPutBucketObjectLock_ObjStore {
public:
  RGWPutBucketObjectLock_ObjStore_S3() {}
  ~RGWPutBucketObjectLock_ObjStore_S3() override {}
  // 反馈桶级锁配置保存结果。
  void send_response() override;
};

// 查询桶是否启用对象锁及默认保留配置。
class RGWGetBucketObjectLock_ObjStore_S3 : public RGWGetBucketObjectLock_ObjStore {
public:
  RGWGetBucketObjectLock_ObjStore_S3() {}
  ~RGWGetBucketObjectLock_ObjStore_S3() {}
  // 成功时以对象锁配置文档返回规则。
  void send_response() override;
};

// 对指定对象版本设置保留模式和期限。
class RGWPutObjRetention_ObjStore_S3 : public RGWPutObjRetention_ObjStore {
public:
  RGWPutObjRetention_ObjStore_S3() {}
  ~RGWPutObjRetention_ObjStore_S3() {}
  // 读取保留配置正文并记录是否请求绕过治理模式，权限另行检查。
  int get_params(optional_yield y) override;
  // 将保留期限修改结果写入响应。
  void send_response() override;
};

// 查询对象版本当前的保留限制。
class RGWGetObjRetention_ObjStore_S3 : public RGWGetObjRetention_ObjStore {
public:
  RGWGetObjRetention_ObjStore_S3() {}
  ~RGWGetObjRetention_ObjStore_S3() {}
  // 返回保留模式和截止日期。
  void send_response() override;
};

// 修改对象版本的法律保留开关。
class RGWPutObjLegalHold_ObjStore_S3 : public RGWPutObjLegalHold_ObjStore {
public:
  RGWPutObjLegalHold_ObjStore_S3() {}
  ~RGWPutObjLegalHold_ObjStore_S3() {}
  // 反馈法律保留状态更新结果。
  void send_response() override;
};

// 查询对象版本是否处于法律保留状态。
class RGWGetObjLegalHold_ObjStore_S3 : public RGWGetObjLegalHold_ObjStore {
public:
  RGWGetObjLegalHold_ObjStore_S3() {}
  ~RGWGetObjLegalHold_ObjStore_S3() {}
  // 输出法律保留的开关状态。
  void send_response() override;
};

class RGWGetObjLayout_ObjStore_S3 : public RGWGetObjLayout {
public:
  RGWGetObjLayout_ObjStore_S3() {}
  ~RGWGetObjLayout_ObjStore_S3() {}

  void send_response() override;
};

// 为桶配置可按元数据检索的字段。
class RGWConfigBucketMetaSearch_ObjStore_S3 : public RGWConfigBucketMetaSearch {
public:
  RGWConfigBucketMetaSearch_ObjStore_S3() {}
  ~RGWConfigBucketMetaSearch_ObjStore_S3() {}

  // 按逗号分隔各字段表达式，再按分号拆出名称和可选类型。
  int get_params(optional_yield y) override;
  // 返回检索字段配置结果。
  void send_response() override;
};

// 查询桶已声明的元数据检索字段。
class RGWGetBucketMetaSearch_ObjStore_S3 : public RGWGetBucketMetaSearch {
public:
  RGWGetBucketMetaSearch_ObjStore_S3() {}
  ~RGWGetBucketMetaSearch_ObjStore_S3() {}

  // 输出各检索字段及其类型。
  void send_response() override;
};

// 删除桶上的元数据检索配置。
class RGWDelBucketMetaSearch_ObjStore_S3 : public RGWDelBucketMetaSearch {
public:
  RGWDelBucketMetaSearch_ObjStore_S3() {}
  ~RGWDelBucketMetaSearch_ObjStore_S3() {}

  // 反馈配置清除结果，不删除对象元数据。
  void send_response() override;
};

// 查询桶策略是否允许公开访问。
class RGWGetBucketPolicyStatus_ObjStore_S3 : public RGWGetBucketPolicyStatus {
public:
  // 以策略状态返回公开性判断，无需返回完整策略。
  void send_response() override;
};

// 设置桶级阻止公开访问的规则。
class RGWPutBucketPublicAccessBlock_ObjStore_S3 : public RGWPutBucketPublicAccessBlock {
public:
  // 返回公开访问限制的写入结果。
  void send_response() override;
};

// 读取桶级公开访问限制配置。
class RGWGetBucketPublicAccessBlock_ObjStore_S3 : public RGWGetBucketPublicAccessBlock {
public:
  // 输出各项限制开关，供客户端区分不同的阻止方式。
  void send_response() override;
};

// 供多种 REST 处理器复用的 S3 身份认证入口。
class RGW_Auth_S3 {
public:
  // 本地、Keystone 和 LDAP 后端均关闭时返回权限错误，否则由主策略写入身份和可选的载荷校验器。
  static int authorize(const DoutPrefixProvider *dpp,
                       rgw::sal::Driver* driver,
                       const rgw::auth::StrategyRegistry& auth_registry,
                       req_state *s, optional_yield y);
};

// 账户等接口可复用 S3 认证，同时保留自己的资源分派规则。
class RGWHandler_Auth_S3 : public RGWHandler_REST {
  friend class RGWRESTMgr_S3;

  // 借用外层注册表，各请求共享策略，身份结果写入各自的请求状态。
  const rgw::auth::StrategyRegistry& auth_registry;

public:
  // 构造时只绑定策略来源，请求和客户端在初始化时接入。
  explicit RGWHandler_Auth_S3(const rgw::auth::StrategyRegistry& auth_registry)
    : RGWHandler_REST(),
      auth_registry(auth_registry) {
  }
  ~RGWHandler_Auth_S3() override = default;

  // 此处仅声明桶名校验接口，建桶操作另用下方的独立校验函数。
  static int validate_bucket_name(const std::string& bucket);
  // 此处仅声明对象名校验接口，普通 S3 处理器使用 REST 基类的校验。
  static int validate_object_name(const std::string& bucket);

  // 以 JSON 为默认格式解析请求，再把驱动、请求状态和客户端交给 REST 基类。
  int init(rgw::sal::Driver* driver,
           req_state *s,
           rgw::io::BasicClient *cio) override;
  // 将当前处理器已绑定的请求上下文交给公共认证入口。
  int authorize(const DoutPrefixProvider *dpp, optional_yield y) override {
    // 直接传回策略结果，负值由外层请求流程提前回包。
    return RGW_Auth_S3::authorize(dpp, driver, auth_registry, s, y);
  }
  // 此类接口认证后无需按 S3 桶路径再解析租户。
  int postauth_init(optional_yield) override { return 0; }
};

// 普通 S3 请求分两阶段初始化，先识别目标，再用认证身份确定租户。
class RGWHandler_REST_S3 : public RGWHandler_REST {
  friend class RGWRESTMgr_S3;
protected:
  // 服务、桶和对象处理器共用注册表引用，按请求选择认证策略。
  const rgw::auth::StrategyRegistry& auth_registry;
public:
  // 先解析查询参数再选择格式化器，将 URL 桶名、对象键和版本暂存到请求状态。
  static int init_from_header(rgw::sal::Driver* driver, req_state *s, RGWFormat default_formatter,
			      bool configurable_format);

  // 创建处理器时绑定策略，尚未执行请求者认证。
  explicit RGWHandler_REST_S3(const rgw::auth::StrategyRegistry& auth_registry)
    : RGWHandler_REST(),
      auth_registry(auth_registry) {
    }
  ~RGWHandler_REST_S3() override = default;

  // 记录预设 ACL 和存储类别，普通整对象复制还需预解析源桶与源键。
  int init(rgw::sal::Driver* driver,
           req_state *s,
           rgw::io::BasicClient *cio) override;
  // Web 身份换取角色的动作交给 STS，其余走 S3 主策略。
  int authorize(const DoutPrefixProvider *dpp, optional_yield y) override;
  // 用已认证身份补全目标桶及复制源租户，校验名称并记录多因素验证结果。
  int postauth_init(optional_yield y) override;
};

// 没有桶名的非 POST 请求在服务级选择操作。
class RGWHandler_REST_Service_S3 : public RGWHandler_REST_S3 {
protected:
  // 查询串只要出现 usage 就选择用量查询，无需参数值。
  bool is_usage_op() const {
    return s->info.args.exists("usage");
  }
  // 依据 usage 在用量查询和列举用户桶之间选择。
  RGWOp *op_get() override;
  // 服务根路径的 OPTIONS 创建跨域预检操作。
  RGWOp *op_options() override;
  // 服务级 HEAD 复用列桶操作，不经过 GET 的用量分支。
  RGWOp *op_head() override;
public:
   // 由管理器把本次请求可用的策略传给公共处理器。
   RGWHandler_REST_Service_S3(const rgw::auth::StrategyRegistry& auth_registry) :
      RGWHandler_REST_S3(auth_registry) {}
  ~RGWHandler_REST_Service_S3() override = default;
};

// 有桶而无对象键时按方法和子资源选择桶操作。
class RGWHandler_REST_Bucket_S3 : public RGWHandler_REST_S3 {
  // 保存创建处理器时的发布订阅开关，决定是否识别通知子资源。
  const bool enable_pubsub;
protected:
  // acl 指向桶访问控制列表。
  bool is_acl_op() const {
    return s->info.args.exists("acl");
  }
  // 此谓词只检查 attributes 是否出现，实际分派仍取决于对应方法。
  bool is_attributes_op() const {
    return s->info.args.exists("attributes");
  }
  // cors 指定读写跨域规则，区别于 OPTIONS 预检。
  bool is_cors_op() const {
      return s->info.args.exists("cors");
  }
  // lifecycle 选择生命周期规则。
  bool is_lc_op() const {
      return s->info.args.exists("lifecycle");
  }
  // 读取权限时仅将 ACL 或跨域配置归入此更新分支，不能据此判断请求是否会写桶。
  bool is_obj_update_op() const override {
    return is_acl_op() || is_cors_op();
  }
  // tagging 在桶路径上指向桶自身的标签。
  bool is_tagging_op() const {
    return s->info.args.exists("tagging");
  }
  // requestPayment 选择请求费用承担配置。
  bool is_request_payment_op() const {
    return s->info.args.exists("requestPayment");
  }
  // policy 指向策略正文，与公开性查询分开。
  bool is_policy_op() const {
    return s->info.args.exists("policy");
  }
  // object-lock 指向桶级对象锁配置。
  bool is_object_lock_op() const {
    return s->info.args.exists("object-lock");
  }
  // 通知子资源同时受功能开关和请求参数约束。
  bool is_notification_op() const {
    // 仅启用发布订阅时才检查 notification。
    if (enable_pubsub) {
        return s->info.args.exists("notification");
    }
    // 关闭功能时即使有该参数也继续匹配其他分支。
    return false;
  }
  // replication 选择桶复制配置，写入时还要检查同步策略是否可用。
  bool is_replication_op() const {
    return s->info.args.exists("replication");
  }
  // policyStatus 只查询策略的公开性。
  bool is_policy_status_op() {
    return s->info.args.exists("policyStatus");
  }
  // publicAccessBlock 指向限制公开访问的开关集合。
  bool is_block_public_access_op() {
    return s->info.args.exists("publicAccessBlock");
  }
  // 此处只查参数表，方法入口还会先检查同名子资源。
  bool is_bucket_encryption_op() {
    return s->info.args.exists("encryption");
  }
  // ownershipControls 选择对象所有权规则。
  bool is_bucket_ownership_op() const {
    return s->info.args.exists("ownershipControls");
  }

  // 需要正文时按 list-type 选择列举版本，未知值回退第一版，无需正文时查询桶状态。
  RGWOp *get_obj_op(bool get_data) const;
  // 优先匹配配置查询和分段上传列表，未命中才列出桶内对象。
  RGWOp *op_get() override;
  // ACL 和上传列表有单独分支，其余 HEAD 查询桶状态。
  RGWOp *op_head() override;
  // 先匹配配置写入，未命中时创建桶，复制配置还要求非旧版同步策略。
  RGWOp *op_put() override;
  // 命中子资源时删除配置，普通请求才删除整个桶。
  RGWOp *op_delete() override;
  // 优先分派批量删除、日志和元数据检索配置，其余交给表单上传。
  RGWOp *op_post() override;
  // 使用桶的跨域规则响应预检。
  RGWOp *op_options() override;
public:
  // 固定本请求的通知功能开关，认证策略由父类保存。
  RGWHandler_REST_Bucket_S3(const rgw::auth::StrategyRegistry& auth_registry, bool _enable_pubsub) :
      RGWHandler_REST_S3(auth_registry), enable_pubsub(_enable_pubsub) {}
  ~RGWHandler_REST_Bucket_S3() override = default;
};

// 对象键已解析时按请求方法选择对象操作，此时还未完成权限检查。
class RGWHandler_REST_Obj_S3 : public RGWHandler_REST_S3 {
protected:
  // acl 在对象路径上指向对象访问控制列表。
  bool is_acl_op() const {
    return s->info.args.exists("acl");
  }
  // attributes 用于选择对象属性查询。
  bool is_attributes_op() const {
    return s->info.args.exists("attributes");
  }
  // tagging 使对象 PUT 更新标签而非替换对象数据。
  bool is_tagging_op() const {
    return s->info.args.exists("tagging");
  }
  // retention 指定对象版本的保留模式和期限。
  bool is_obj_retention_op() const {
    return s->info.args.exists("retention");
  }
  // legal-hold 单独控制法律保留状态。
  bool is_obj_legal_hold_op() const {
    return s->info.args.exists("legal-hold");
  }

  // 对象 POST 以 select-type 识别内容查询。
  bool is_select_op() const {
    return s->info.args.exists("select-type");
  }

  // 权限预读对这些请求保留对象级检查，内容查询也包含在内。
  bool is_obj_update_op() const override {
    return is_acl_op() || is_tagging_op() || is_obj_retention_op() || is_obj_legal_hold_op() || is_select_op();
  }
  // 创建共享的对象读取操作，以 get_data 区分是否读取正文。
  RGWOp *get_obj_op(bool get_data);

  // 优先识别 ACL、分段列表和标签等子资源，普通 GET 才读取数据。
  RGWOp *op_get() override;
  // 除 ACL 和上传标识分支外，HEAD 关闭对象正文输出。
  RGWOp *op_head() override;
  // 先分派属性更新，再按初始化时是否得到源桶区分上传和整对象复制。
  RGWOp *op_put() override;
  // 优先删除标签，非空上传标识表示中止上传，否则删除对象。
  RGWOp *op_delete() override;
  // 依次识别完成上传、发起上传、恢复和内容查询，最后回退表单上传。
  RGWOp *op_post() override;
  // 对象路径的预检同样由跨域操作响应。
  RGWOp *op_options() override;
public:
  // 直接沿用父类接收认证策略注册表的构造方式。
  using RGWHandler_REST_S3::RGWHandler_REST_S3;
  ~RGWHandler_REST_Obj_S3() override = default;
};

// 控制面请求由单独的资源管理器接管。
class RGWRESTMgr_S3Control;
// 网站域名匹配后交给网站资源管理器。
class RGWRESTMgr_S3Website;

// 默认 S3 管理器先确定协议分支，再按路径层级创建请求处理器。
class RGWRESTMgr_S3 : public RGWRESTMgr {
private:
  // 启用控制面时持有其管理器，同时检查账户头和版本路径以避免桶名歧义。
  std::unique_ptr<RGWRESTMgr_S3Control> s3control;
  // 仅在启用网站功能且请求匹配网站域时转交给它。
  std::unique_ptr<RGWRESTMgr_S3Website> s3website;
  // 允许根路径 POST 按动作名进入临时凭证服务。
  const bool enable_sts;
  // 允许根路径 POST 进入身份与访问管理服务。
  const bool enable_iam;
  // 同时控制根路径主题动作和桶级通知分派。
  const bool enable_pubsub;
// 编译进向量支持时还要由运行期开关决定是否识别向量请求。
#ifdef WITH_RADOSGW_LANCEDB
  const bool enable_s3vector;
#endif
public:
  // 按启用项创建子管理器并保存各服务的分派开关。
  RGWRESTMgr_S3(bool enable_s3control, bool _enable_s3website, bool _enable_sts, bool _enable_iam, bool _enable_pubsub, bool _enable_s3vector);
  // 销毁时连同独占的控制面和网站管理器一起释放。
  ~RGWRESTMgr_S3() override;

  // 按路径选择服务、桶或对象处理器，无桶 POST 需识别动作，返回空指针时外层按方法不允许处理。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
			       req_state* s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix) override;

  // 先识别控制面路径，再改写虚拟主机桶名并按网站域选择资源管理器。
  RGWRESTMgr* get_resource_mgr_as_default(req_state* const s,
                                          const std::string& uri,
                                          std::string* our_uri) override;
};

// 网站对象处理器可复用普通对象读取的自定义状态码机制。
class RGWHandler_REST_Obj_S3Website;

// 判断桶名是否形似地址，点分数字只检查结构，不限制每段数值。
static inline bool looks_like_ip_address(const char *bucket)
{
  // 提供接收 IPv6 二进制地址的临时空间。
  struct in6_addr a;
  // 只有完整解析为 IPv6 地址才直接命中。
  if (inet_pton(AF_INET6, bucket, static_cast<void*>(&a)) == 1) {
    return true;
  }
  // 统计已接受的点号，最终要求正好三个。
  int num_periods = 0;
  // 初始位置及每个点号之后都必须先读到数字才能再接受点号。
  bool expect_period = false;
  // 从左到右检查每个字符，遇到不符合点分形式的内容即可排除。
  for (const char *b = bucket; *b; ++b) {
    if (*b == '.') {
      // 排除开头的点号以及连续的点号。
      if (!expect_period)
	return false;
      // 已有数字作为前缀，才把当前点号计入分隔符。
      ++num_periods;
      // 第四个点号已超出四段形式。
      if (num_periods > 3)
	return false;
      // 下一段重新等待数字。
      expect_period = false;
    }
    else if (isdigit(*b)) {
      // 数字令当前段具备接收分隔符的条件。
      expect_period = true;
    }
    else {
      // 出现其他字符即不再像点分数字地址。
      return false;
    }
  }
  // 末尾只核对点数，因此以第三个点结尾也会命中。
  return (num_periods == 3);
}

// 文件接口可用此函数按 S3 限制检查对象键。
inline int valid_s3_object_name(const std::string& name) {
  // 长度上限按 UTF-8 编码后的字节数计算，恰好 1024 字节仍可继续。
  if (name.size() > 1024) {
    return -ERR_INVALID_OBJECT_NAME;
  }
  // 编码检查返回非零也统一报告对象名无效。
  if (check_utf8(name.c_str(), name.size())) {
    return -ERR_INVALID_OBJECT_NAME;
  }
  // 这里只检查长度和编码，空名称的业务含义由调用方决定。
  return 0;
}

// 普通建桶请求按配置选择严格或宽松规则，两者都排除地址形式。
inline int valid_s3_bucket_name(const std::string& name, bool relaxed=false)
{
  // This function enforces Amazon's spec for bucket names.
  // (The requirements, not the recommendations.)
  // 先检查字节长度，后面才能安全读取首尾字符。
  int len = name.size();
  // 宽松模式将最大长度从 63 字节扩展到 255 字节。
  int max = (relaxed ? 255 : 63);

  // 两种模式均要求至少三个字节。
  if (len < 3) {
    // Name too short
    return -ERR_INVALID_BUCKET_NAME;
  // 超过所选模式的上限即拒绝。
  } else if (len > max) {
    // Name too long
    return -ERR_INVALID_BUCKET_NAME;
  }

  // bucket names must start with a number or letter
  // 首字符不是字母或数字时，仅宽松模式允许有限的例外。
  if (!(isalpha(name[0]) || isdigit(name[0]))) {
    if (!relaxed)
      return -ERR_INVALID_BUCKET_NAME;
    // 宽松模式额外接受下划线、点号或连字符开头。
    else if (!(name[0] == '_' || name[0] == '.' || name[0] == '-'))
      return -ERR_INVALID_BUCKET_NAME;
  }

  // bucket names must end with a number or letter
  // 严格模式排除标点结尾，宽松模式仍须通过后面的逐字符检查。
  if (!(isalpha(name[len-1]) || isdigit(name[len-1])))
    if (!relaxed)
      return -ERR_INVALID_BUCKET_NAME;

  // 遍历名称的各个位置，只有匹配允许规则的字符才能继续。
  for (const char *s = name.c_str(); *s; ++s) {
    char c = *s;
    // 数字在两种模式下都允许。
    if (isdigit(c))
      continue;

    if (isalpha(c)) {
      // name cannot contain uppercase letters
      // 严格模式只接受小写字母，宽松模式也接受大写。
      if (relaxed || islower(c))
	continue;
    }

    // 下划线仅在宽松模式下放行。
    if (c == '_')
      // name cannot contain underscore
      if (relaxed)
	continue;

    // 连字符本身可通过，严格模式另在点号处检查相邻关系。
    if (c == '-')
      continue;

    if (c == '.') {
      // 严格模式已排除首尾点号，可以同时检查左右邻居。
      if (!relaxed) {
	// name cannot have consecutive periods or dashes
	// adjacent to periods
	// ensure s is neither the first nor the last character
	char p = *(s-1);
	char n = *(s+1);
	// 排除连字符紧邻点号和连续点号，连续点号由前一个点发现。
	if ((p != '-') && (n != '.') && (n != '-'))
	  continue;
      } else {
	// 宽松模式跳过点号邻接限制。
	continue;
      }
    }

    // Invalid character
    // 未被上述规则放行的字符使整个桶名无效。
    return -ERR_INVALID_BUCKET_NAME;
  }

  // 字符检查通过后还要排除形似地址的名称。
  if (looks_like_ip_address(name.c_str()))
    return -ERR_INVALID_BUCKET_NAME;

  // 所有位置及整体形式均满足所选命名规则。
  return 0;
}

namespace rgw::auth::s3 {

// 各凭证后端共用版本解析入口，解析后再交给具体引擎识别身份。
class AWSEngine : public rgw::auth::Engine {
public:
  // 隔离请求签名版本与凭证来源，使同一后端可接收普通请求和浏览器表单。
  class VersionAbstractor {
    // 第二版签名使用的摘要原始字节数。
    static constexpr size_t DIGEST_SIZE_V2 = CEPH_CRYPTO_HMACSHA1_DIGESTSIZE;
    // 第四版摘要的字节数也参与确定签名文本容量。
    static constexpr size_t DIGEST_SIZE_V4 = CEPH_CRYPTO_HMACSHA256_DIGESTSIZE;

  public:

    /* Knowing the signature max size allows us to employ the sstring, and thus
     * avoid dynamic allocations. The multiplier comes from representing digest
     * in the base64-encoded form. */
    // 按较长摘要每字节两个字符并预留结束符，容纳第四版十六进制签名。
    static constexpr size_t SIGNATURE_MAX_SIZE = \
      std::max(DIGEST_SIZE_V2, DIGEST_SIZE_V4) * 2 + sizeof('\0');

    // 允许通过解析接口释放具体版本实现。
    virtual ~VersionAbstractor() {};

    // 访问密钥标识借用原始凭证文本，供后端查找用户。
    using access_key_id_t = std::string_view;
    // 客户端签名视图用于与服务端计算结果比较。
    using client_signature_t = std::string_view;
    // 临时凭证携带的会话令牌也只借用请求存储。
    using session_token_t = std::string_view;
    // 服务端生成的签名自行保存字符，避免引用计算过程的临时缓冲区。
    using server_signature_t = basic_sstring<char, uint16_t, SIGNATURE_MAX_SIZE>;
    // 待签名文本由解析结果持有，可包含规范化请求的摘要。
    using string_to_sign_t = std::string;

    /* Transformation for crafting the AWS signature at server side which is
     * used later to compare with the user-provided one. The methodology for
     * doing that depends on AWS auth version. */
    // 解析器选定签名算法，后端取得密钥后才调用它生成比对值。
    using signature_factory_t = \
      std::function<server_signature_t(CephContext* cct,
                                       const std::string& secret_key,
                                       const string_to_sign_t& string_to_sign)>;

    /* Return an instance of Completer for verifying the payload's fingerprint
     * if necessary. Otherwise caller gets nullptr. Caller may provide secret
     * key */
    // 根据载荷模式和可选密钥生成后续校验器，无需校验时可返回空指针。
    using completer_factory_t = \
      std::function<rgw::auth::Completer::cmplptr_t(
        const boost::optional<std::string>& secret_key)>;

    // 一次解析同时交出身份线索、比对材料和延后执行的校验方法。
    struct auth_data_t {
      // 后端用此标识查找凭证，空值在公共入口被拒绝。
      access_key_id_t access_key_id;
      // 保存请求携带的签名，缺失时不进入具体后端。
      client_signature_t client_signature;
      // 供临时凭证引擎还原会话，长期凭证可不携带。
      session_token_t session_token;
      // 保存本请求实际参与签名的文本，表单上传时为编码后的策略。
      string_to_sign_t string_to_sign;
      // 按当前请求版本生成服务端签名。
      signature_factory_t signature_factory;
      // 身份通过后按需创建随请求继续工作的载荷校验器。
      completer_factory_t completer_factory;
    };

    // 从只读请求中提取认证材料，格式或时效不符时实现可抛出错误码。
    virtual auth_data_t get_auth_data(const req_state* s) const = 0;
  };

protected:
  // 借用网关上下文，供后端读取配置和执行签名计算。
  CephContext* cct;
  // 引用由策略侧提供的解析器，其生命周期须覆盖引擎使用期。
  const VersionAbstractor& ver_abstractor;

  // 初始化时绑定解析方式，不保存单次请求的凭证。
  AWSEngine(CephContext* const cct, const VersionAbstractor& ver_abstractor)
    : cct(cct),
      ver_abstractor(ver_abstractor) {
  }

  // 统一向策略返回授予、未通过或明确拒绝及其原因。
  using result_t = rgw::auth::Engine::result_t;
  // 各后端接收由解析器构造的同一份待签名文本。
  using string_to_sign_t = VersionAbstractor::string_to_sign_t;
  // 后端通过此回调使用请求所需的签名版本。
  using signature_factory_t = VersionAbstractor::signature_factory_t;
  // 后端可把后续校验工作随身份一起交回策略。
  using completer_factory_t = VersionAbstractor::completer_factory_t;

  /* TODO(rzarzynski): clean up. We've too many input parameter hee. Also
   * the signature get_auth_data() of VersionAbstractor is too complicated.
   * Replace these thing with a simple, dedicated structure. */
  // 具体后端接收已拆分的凭证和回调，根据凭证来源产生认证结果。
  virtual result_t authenticate(const DoutPrefixProvider* dpp,
                                const std::string_view& access_key_id,
                                const std::string_view& signature,
                                const std::string_view& session_token,
                                const string_to_sign_t& string_to_sign,
                                const signature_factory_t& signature_factory,
                                const completer_factory_t& completer_factory,
                                const req_state* s,
				optional_yield y) const = 0;

public:
  // 策略调用此入口先解析请求，标识或签名为空时以参数错误拒绝。
  result_t authenticate(const DoutPrefixProvider* dpp, const req_state* const s,
			optional_yield y) const final;
};


// 普通请求从授权头或查询串取得签名，预签名地址还受配置限制。
class AWSGeneralAbstractor : public AWSEngine::VersionAbstractor {
protected:
  // 保存解析规范头时所需的网关配置上下文。
  CephContext* const cct;

private:
  // 按已签头列表重建规范头，查询串认证和请求头认证的取值规则可不同。
  virtual boost::optional<std::string>
  get_v4_canonical_headers(const req_info& info,
                           const std::string_view& signedheaders,
                           const bool using_qs) const;

  // 第二版从授权头或查询串取凭证，查询串还必须给出到期时间。
  auth_data_t get_auth_data_v2(const req_state* s) const;
  // 第四版结合凭证范围、规范请求和载荷模式准备签名与校验器。
  auth_data_t get_auth_data_v4(const req_state* s, const bool using_qs) const;

public:
  // 同一解析器可跨请求使用，单次解析的输入由调用方传入。
  explicit AWSGeneralAbstractor(CephContext* const cct)
    : cct(cct) {
  }

  // 先识别签名版本和来源，禁用预签名地址时拒绝相应请求。
  auth_data_t get_auth_data(const req_state* s) const override;
};

// 主策略把旧版 Boto 兼容解析作为后备，仅调整第四版规范头生成。
class AWSGeneralBoto2Abstractor : public AWSGeneralAbstractor {
  // 向共用规范化函数传入兼容模式，保留原请求的签名头列表。
  boost::optional<std::string>
  get_v4_canonical_headers(const req_info& info,
                           const std::string_view& signedheaders,
                           const bool using_qs) const override;

public:
  // 复用普通解析器的上下文初始化。
  using AWSGeneralAbstractor::AWSGeneralAbstractor;
};

// 浏览器上传签名覆盖表单中的编码策略，凭证由表单读取阶段填入请求。
class AWSBrowserUploadAbstractor : public AWSEngine::VersionAbstractor {
  // 按缓冲区实际字节数构造字符串，不依赖结尾的空字符。
  static std::string to_string(ceph::bufferlist bl) {
    return std::string(bl.c_str(),
                       static_cast<std::string::size_type>(bl.length()));
  }

  // 第二版直接取表单中的访问密钥标识、签名和编码策略。
  auth_data_t get_auth_data_v2(const req_state* s) const;
  // 第四版从凭证字段拆出标识和范围，策略签名无需额外的载荷校验器。
  auth_data_t get_auth_data_v4(const req_state* s) const;

public:
  // 保持与通用解析器相同的构造入口，此实现无需保存上下文。
  explicit AWSBrowserUploadAbstractor(CephContext*) {
  }

  // 仅指定第四版算法时走第四版，其余按第二版读取表单凭证。
  auth_data_t get_auth_data(const req_state* s) const override;
};

// 网关作为 REST 客户端发出请求时，在这里准备第四版签名头。
class AWSSignerV4 {
  // 借用调用方提供的上下文来源。
  const DoutPrefixProvider *dpp;
  // 从同一来源取得网关上下文，生命周期由调用方管理。
  CephContext *cct;

public:
  // 构造时立即读取上下文，调用方须传入有效指针。
  AWSSignerV4(const DoutPrefixProvider *_dpp) : dpp(_dpp),
                                                cct(_dpp->get_cct()) {}

  // 准备结果引用调用方的访问密钥标识，生成请求头前须保持有效。
  using access_key_id_t = std::string_view;
  // 发出请求时复用验签侧的待签名文本类型。
  using string_to_sign_t = AWSEngine::VersionAbstractor::string_to_sign_t;
  // 按头名返回需要写入出站请求的各个字段。
  using signature_headers_t = std::map<std::string, std::string>;

  // 签名回调以完整的准备结果为输入。
  struct prepare_result_t;

  // 将密钥使用推迟到生成最终请求头时，准备阶段无需传入密钥。
  using signature_factory_t = \
      std::function<signature_headers_t(const DoutPrefixProvider* dpp,
                                        const std::string& secret_key,
                                        const prepare_result_t&)>;

  // 将规范化时选定的日期、范围和头列表保留至最终签名。
  struct prepare_result_t {
    // 借用的标识将写入授权头的凭证部分。
    access_key_id_t access_key_id;
    // 固定本次签名使用的时间，避免分阶段生成时重新取时。
    std::string date;
    // 凭证范围绑定日期、区域和服务。
    std::string scope;
    // 授权头须列出实际参与规范化的头名。
    std::string signed_headers;
    // 保存与上述范围及规范请求匹配的待签名文本。
    string_to_sign_t string_to_sign;
    // 日期和载荷摘要等附加头须随授权头一起发送。
    std::map<std::string, std::string> extra_headers;
    // 由 REST 客户端传入密钥调用，产出完整的签名头集合。
    signature_factory_t signature_factory;
  };

  // 按目标服务和可选正文准备规范请求，区分 S3 与其他服务的处理规则。
  static prepare_result_t prepare(const DoutPrefixProvider *dpp,
                                  const std::string& access_key_id,
                                  const string& region,
                                  const string& service,
                                  const req_info& info,
                                  const bufferlist *opt_content,
                                  bool s3_op);
};


// 根据准备结果生成授权头，缺少载荷摘要时补上未签名载荷标记。
extern AWSSignerV4::signature_headers_t
gen_v4_signature(const DoutPrefixProvider *dpp,
                 const std::string_view& secret_key,
                 const AWSSignerV4::prepare_result_t& sig_info);

// LDAP 后端从访问密钥标识解出目录凭证，再创建远端身份。
class LDAPEngine : public AWSEngine {
  // 所有实例共用目录助手，未配置或关闭后指针为空。
  static rgw::LDAPHelper* ldh;
  // 初始化慢路径持锁复查以免重复创建，状态查询也加锁，认证和关闭不持此锁。
  static std::mutex mtx;

  // 仅启用 LDAP 且配置了目录地址才进入初始化，锁内创建并绑定助手。
  static void init(CephContext* const cct);

  // 远端身份可选择附加的 ACL 映射方式。
  using acl_strategy_t = rgw::auth::RemoteApplier::acl_strategy_t;
  // 目录用户信息按远端身份应用器的输入格式组织。
  using auth_info_t = rgw::auth::RemoteApplier::AuthInfo;
  // 将目录认证结果交还给统一策略。
  using result_t = rgw::auth::Engine::result_t;

protected:
  // 保留构造时传入的存储驱动，目录凭证本身由共享助手检查。
  rgw::sal::Driver* driver;
  // 借用工厂，在目录认证通过后构造可应用到请求的远端身份。
  const rgw::auth::RemoteApplier::Factory* const apl_factory;

  // 返回空策略，沿用默认 ACL 匹配逻辑。
  acl_strategy_t get_acl_strategy() const;
  // 从已解析令牌提取用户标识等远端身份信息。
  auth_info_t get_creds_info(const rgw::RGWToken& token) const noexcept;

  // 令牌无效或目录验证失败时不授予身份，成功时不向校验器提供本地密钥。
  result_t authenticate(const DoutPrefixProvider* dpp,
                        const std::string_view& access_key_id,
                        const std::string_view& signature,
                        const std::string_view& session_token,
                        const string_to_sign_t& string_to_sign,
                        const signature_factory_t&,
                        const completer_factory_t& completer_factory,
                        const req_state* s,
			optional_yield y) const override;
public:
  // 各实例各自绑定解析器与身份工厂，共用目录连接助手。
  LDAPEngine(CephContext* const cct,
             rgw::sal::Driver* driver,
             const VersionAbstractor& ver_abstractor,
             const rgw::auth::RemoteApplier::Factory* const apl_factory)
    : AWSEngine(cct, ver_abstractor),
      driver(driver),
      apl_factory(apl_factory) {
    // 依据当前配置尝试初始化，已有助手时跳过创建。
    init(cct);
  }

  // 保留供策略传入完整请求的公共重载。
  using AWSEngine::authenticate;

  // 返回策略中用于区分目录认证后端的名称。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::LDAPEngine";
  }

  // 持锁检查助手指针是否存在，不探测目录连接状态。
  static bool valid();
  // 释放共享助手并清空指针，调用方须避免与仍使用它的认证请求并发。
  static void shutdown();
};

// 本地后端按访问密钥标识加载用户及策略，再建立请求身份。
class LocalEngine : public AWSEngine {
  // 持有选定的身份应用器，成功后随认证结果移交。
  typedef rgw::auth::IdentityApplier::aplptr_t aplptr_t;
  // 通过存储驱动查找密钥所属用户及可能的代查用户。
  rgw::sal::Driver* driver;
  // 由工厂把用户、子用户和权限信息组合成本地身份。
  const rgw::auth::LocalApplier::Factory* const apl_factory;

  // 普通请求比对服务端签名，跨域预检查到密钥后可提前授予身份。
  result_t authenticate(const DoutPrefixProvider* dpp,
                        const std::string_view& access_key_id,
                        const std::string_view& signature,
                        const std::string_view& session_token,
                        const string_to_sign_t& string_to_sign,
                        const signature_factory_t& signature_factory,
                        const completer_factory_t& completer_factory,
                        const req_state* s,
			optional_yield y) const override;
public:
  // 将同一版本解析器与本地用户查询和身份构造能力组合。
  LocalEngine(CephContext* const cct,
              rgw::sal::Driver* driver,
              const VersionAbstractor& ver_abstractor,
              const rgw::auth::LocalApplier::Factory* const apl_factory)
    : AWSEngine(cct, ver_abstractor),
      driver(driver),
      apl_factory(apl_factory) {
  }

  // 对外保留先解析请求再进入本地认证的重载。
  using AWSEngine::authenticate;

  // 为认证策略标识本地用户后端。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::LocalEngine";
  }
};

// 临时凭证后端验证会话令牌并按账户类型恢复身份。
class STSEngine : public AWSEngine {
  // 通过驱动加载令牌所指的角色、账户或本地用户。
  rgw::sal::Driver* driver;
  // 本地会话使用令牌中的权限掩码构造用户身份。
  const rgw::auth::LocalApplier::Factory* const local_apl_factory;
  // 目录或 Keystone 会话借此还原远端身份。
  const rgw::auth::RemoteApplier::Factory* const remote_apl_factory;
  // 角色会话将角色权限、会话策略和主体标签交给角色应用器。
  const rgw::auth::RoleApplier::Factory* const role_apl_factory;

  // 远端会话沿用远端身份的 ACL 策略类型。
  using acl_strategy_t = rgw::auth::RemoteApplier::acl_strategy_t;
  // 用统一的远端身份结构传递令牌中的账户信息。
  using auth_info_t = rgw::auth::RemoteApplier::AuthInfo;

  // 不额外附加 ACL 映射，保留默认权限匹配方式。
  acl_strategy_t get_acl_strategy() const { return nullptr; };
  // 将会话中的用户、权限掩码和管理员标志转换为远端身份信息。
  auth_info_t get_creds_info(const STS::SessionToken& token) const noexcept;

  // 解码并解密令牌后填入会话结构，失败时向认证入口返回负值。
  int get_session_token(const DoutPrefixProvider* dpp, const std::string_view& session_token,
                        STS::SessionToken& token) const;

  // 缺少令牌时返回未通过，令牌解析失败、已过期或签名不符时明确拒绝。
  result_t authenticate(const DoutPrefixProvider* dpp,
                        const std::string_view& access_key_id,
                        const std::string_view& signature,
                        const std::string_view& session_token,
                        const string_to_sign_t& string_to_sign,
                        const signature_factory_t& signature_factory,
                        const completer_factory_t& completer_factory,
                        const req_state* s,
			optional_yield y) const override;
public:
  // 构造时绑定三类身份工厂，实际选择取决于已验证会话的账户类型。
  STSEngine(CephContext* const cct,
              rgw::sal::Driver* driver,
              const VersionAbstractor& ver_abstractor,
              const rgw::auth::LocalApplier::Factory* const local_apl_factory,
              const rgw::auth::RemoteApplier::Factory* const remote_apl_factory,
              const rgw::auth::RoleApplier::Factory* const role_apl_factory)
    : AWSEngine(cct, ver_abstractor),
      driver(driver),
      local_apl_factory(local_apl_factory),
      remote_apl_factory(remote_apl_factory),
      role_apl_factory(role_apl_factory) {
  }

  // 让策略仍能通过公共入口传入尚未解析的请求。
  using AWSEngine::authenticate;

  // 为策略标识临时凭证后端。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::STSEngine";
  }
};

// 匿名引擎只决定是否可建立匿名身份，资源访问仍受操作权限约束。
class S3AnonymousEngine : public rgw::auth::AnonymousEngine {
  // 未识别出签名版本且属于 OPTIONS 或查询串路径时才适用。
  bool is_applicable(const req_state* s) const noexcept override;

public:
  /* Let's reuse the parent class' constructor. */
  // 复用基类创建匿名身份所需的依赖。
  using rgw::auth::AnonymousEngine::AnonymousEngine;

  // 为策略标识匿名认证分支。
  const char* get_name() const noexcept override {
    return "rgw::auth::s3::S3AnonymousEngine";
  }
};


} // namespace rgw::auth::s3
