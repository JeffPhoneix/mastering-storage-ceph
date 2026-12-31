// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

// 日期格式化使用的栈缓冲区容量，单位为字节。
#define TIME_BUF_SIZE 128

#include <string_view>
#include <boost/container/flat_set.hpp>
#include "common/sstring.hh"
#include "common/strtol.h"
#include "common/ceph_json.h"
#include "include/ceph_assert.h" /* needed because of common/ceph_json.h */
#include "rgw_op.h"
#include "rgw_formats.h"
#include "rgw_client_io.h"
#include "rgw_lua_background.h"

// 对象响应按存储属性名查找应输出的 HTTP 头名。
extern std::map<std::string, std::string> rgw_to_http_attrs;

// 启动与区域组重载时登记头映射、状态短语和托管域名。
extern void rgw_rest_init(CephContext *cct, const rgw::sal::ZoneGroup& zone_group);

// 封尾并输出当前文档，随后重置请求持有的格式器。
extern void rgw_flush_formatter_and_reset(req_state *s,
					 ceph::Formatter *formatter);

// 中间片段只刷新已有内容，保留后续输出状态。
extern void rgw_flush_formatter(req_state *s,
				ceph::Formatter *formatter);

// 返回借用原缓冲区的头值视图，调用者须维持底层数据有效。
inline std::string_view rgw_sanitized_hdrval(ceph::buffer::list& raw)
{
  /* std::string and thus std::string_view ARE OBLIGED to carry multiple
   * 0x00 and count them to the length of a string. We need to take that
   * into consideration and sanitize the size of a ceph::buffer::list used
   * to store metadata values (x-amz-meta-*, X-Container-Meta-*, etags).
   * Otherwise we might send 0x00 to clients. */
  // 取连续数据时同时保留字节长度，不能依赖首个零字节判断长度。
  const char* const data = raw.c_str();
  size_t len = raw.length();

  // 只剔除最后一个终止零，内部零字节不受影响。
  if (len && data[len - 1] == '\0') {
    /* That's the case - the null byte has been included at the last position
     * of the bufferlist. We need to restore the proper string length we'll
     * pass to string_ref. */
    len--;
  }

  // 视图不复制数据，也不改变存储属性本身。
  return std::string_view(data, len);
}

// Swift 静态大对象清单既要解析条目又要保留原文，因此把输入缓冲链随状态交还。
template <class T>
std::tuple<int, bufferlist > rgw_rest_get_json_input_keep_data(CephContext *cct, req_state *s, T& out, uint64_t max_len)
{
  int rv = 0;
  bufferlist data;
  // 使用 REST 读取接口取得正文和独立的读取状态。
  std::tie(rv, data) = rgw_rest_read_all_input(s, max_len);
  // 读取失败时保留已有数据，跳过解析。
  if (rv < 0) {
    return std::make_tuple(rv, std::move(data));
  }

  // 此接口要求非空文档，零字节输入按参数错误返回。
  if (!data.length()) {
    return std::make_tuple(-EINVAL, std::move(data));
  }

  JSONParser parser;
  // 先验证 JSON 语法，失败时原文仍可供调用方检查。
  if (!parser.parse(data)) {
    return std::make_tuple(-EINVAL, std::move(data));
  }

  try {
    // 再按目标类型解释字段，结构不匹配也会导致失败。
    decode_json_obj(out, &parser);
  // 将解码异常归一为参数错误，不丢弃输入。
  } catch (JSONDecoder::err& e) {
    return std::make_tuple(-EINVAL, std::move(data));
  }

  // 成功时转移原文缓冲链，避免再次接收请求体。
  return std::make_tuple(0, std::move(data));
}

// 从已解析的查询串读取类型化参数，可选存在标志独立于转换结果。
class RESTArgs {
public:
  // 字符串保留显式空值，缺键才回退到默认值。
  static int get_string(req_state *s, const std::string& name,
			const std::string& def_val, std::string *val,
			bool *existed = NULL);
  // 无符号 64 位参数在转换失败时返回负错误码。
  static int get_uint64(req_state *s, const std::string& name,
			uint64_t def_val, uint64_t *val, bool *existed = NULL);
  // 有符号 64 位值通过输出指针返回，负值与调用状态分开。
  static int get_int64(req_state *s, const std::string& name,
		       int64_t def_val, int64_t *val, bool *existed = NULL);
  // 按无符号 32 位目标解析，默认值只用于缺参。
  static int get_uint32(req_state *s, const std::string& name,
			uint32_t def_val, uint32_t *val, bool *existed = NULL);
  // 读取有符号 32 位参数，可另取原始键是否存在。
  static int get_int32(req_state *s, const std::string& name,
		       int32_t def_val, int32_t *val, bool *existed = NULL);
  // 解析日期并保留秒和纳秒两个分量。
  static int get_time(req_state *s, const std::string& name,
		      const utime_t& def_val, utime_t *val,
		      bool *existed = NULL);
  // 将日期转换为纪元秒，不返回纳秒。
  static int get_epoch(req_state *s, const std::string& name,
		       uint64_t def_val, uint64_t *epoch,
		       bool *existed = NULL);
  // 空值表示开启，非法布尔文本会写回默认值并报告错误。
  static int get_bool(req_state *s, const std::string& name, bool def_val,
		      bool *val, bool *existed = NULL);
};

// 将通用格式器的首次启动与后续刷新接到当前 HTTP 响应。
class RGWRESTFlusher : public RGWFormatterFlusher {
  // 借用请求状态以访问连接、错误和格式器。
  req_state *s;
  // 借用发起输出的操作，用于生成公共响应头。
  RGWOp *op;
protected:
  // 中途刷新不再发送状态行。
  void do_flush() override;
  // 首次启动以传入的操作结果确定响应状态。
  void do_start(int ret) override;
public:
  // 已具备请求和操作时直接绑定请求格式器。
  RGWRESTFlusher(req_state *_s, RGWOp *_op) :
    RGWFormatterFlusher(_s->formatter), s(_s), op(_op) {}
  // 作为操作内嵌成员构造时延后到操作初始化再绑定。
  RGWRESTFlusher() : RGWFormatterFlusher(NULL), s(NULL), op(NULL) {}

  // 将响应输出关联到本次请求及其具体操作。
  void init(req_state *_s, RGWOp *_op) {
    s = _s;
    op = _op;
    // 同步基类的格式器指针，供流式内容生产者取用。
    set_formatter(s->formatter);
  }
};

// 对象读取在协议层收集条件头，并跟踪分段响应是否已发头。
class RGWGetObj_ObjStore : public RGWGetObj
{
protected:
  // 多次数据回调共用此标志，避免重复发送响应头。
  bool sent_header;
public:
  // 新操作尚未输出任何头部。
  RGWGetObj_ObjStore() : sent_header(false) {}

  // 绑定新的请求时一并重置响应进度。
  void init(rgw::sal::Driver* driver, req_state *s, RGWHandler *h) override {
    // 先让读取基类初始化驱动和对象请求上下文。
    RGWGetObj::init(driver, s, h);
    sent_header = false;
  }

  // 提取范围、条件及仅系统请求可用的内部参数。
  int get_params(optional_yield y) override;
};

// 对象标签读取沿用对象操作的权限和执行入口。
class RGWGetObjTags_ObjStore : public RGWGetObjTags {
public:
  RGWGetObjTags_ObjStore() {};
  ~RGWGetObjTags_ObjStore() {};
};

// 对象标签写入与对象正文上传分开分派。
class RGWPutObjTags_ObjStore: public RGWPutObjTags {
public:
  RGWPutObjTags_ObjStore() {};
  ~RGWPutObjTags_ObjStore() {};
};

// 桶标签查询以桶为目标，无需键名定位对象。
class RGWGetBucketTags_ObjStore : public RGWGetBucketTags {
public:
  RGWGetBucketTags_ObjStore() = default;
  virtual ~RGWGetBucketTags_ObjStore() = default;
};

// 桶标签写入由具体协议提供请求和响应表示。
class RGWPutBucketTags_ObjStore: public RGWPutBucketTags {
public:
  RGWPutBucketTags_ObjStore() = default;
  virtual ~RGWPutBucketTags_ObjStore() = default;
};

// 桶复制配置读取复用复制操作基类。
class RGWGetBucketReplication_ObjStore : public RGWGetBucketReplication {
public:
  RGWGetBucketReplication_ObjStore() {};
  ~RGWGetBucketReplication_ObjStore() {};
};

// 桶复制规则更新由协议层衔接存储操作。
class RGWPutBucketReplication_ObjStore: public RGWPutBucketReplication {
public:
  RGWPutBucketReplication_ObjStore() = default;
  virtual ~RGWPutBucketReplication_ObjStore() = default;
};

// 删除桶复制配置与删除桶本身使用不同操作。
class RGWDeleteBucketReplication_ObjStore: public RGWDeleteBucketReplication {
public:
  RGWDeleteBucketReplication_ObjStore() = default;
  virtual ~RGWDeleteBucketReplication_ObjStore() = default;
};

// 服务级列表枚举桶，与桶内的对象列表分开。
class RGWListBuckets_ObjStore : public RGWListBuckets {
public:
  RGWListBuckets_ObjStore() {}
  ~RGWListBuckets_ObjStore() override {}
};

// 此处承接对象存储的用量查询，管理路径另有能力检查操作。
class RGWGetUsage_ObjStore : public RGWGetUsage {
public:
  RGWGetUsage_ObjStore() {}
  ~RGWGetUsage_ObjStore() override {}
};

// 单桶列表围绕该桶内的键组织结果。
class RGWListBucket_ObjStore : public RGWListBucket {
public:
  RGWListBucket_ObjStore() {}
  ~RGWListBucket_ObjStore() override {}
};

// 账户统计面向整个账户的汇总信息。
class RGWStatAccount_ObjStore : public RGWStatAccount {
public:
  RGWStatAccount_ObjStore() {}
  ~RGWStatAccount_ObjStore() override {}
};

// 桶统计针对已定位的单个桶。
class RGWStatBucket_ObjStore : public RGWStatBucket {
public:
  RGWStatBucket_ObjStore() {}
  ~RGWStatBucket_ObjStore() override {}
};

// 创建桶的目标可能尚不存在，权限初始化有专门分支。
class RGWCreateBucket_ObjStore : public RGWCreateBucket {
public:
  RGWCreateBucket_ObjStore() {}
  ~RGWCreateBucket_ObjStore() override {}
};

// 删除桶沿用桶级操作的执行流程。
class RGWDeleteBucket_ObjStore : public RGWDeleteBucket {
public:
  RGWDeleteBucket_ObjStore() {}
  ~RGWDeleteBucket_ObjStore() override {}
};

// 对象上传分开处理声明长度预检与逐块接收。
class RGWPutObj_ObjStore : public RGWPutObj
{
public:
  RGWPutObj_ObjStore() {}
  ~RGWPutObj_ObjStore() override {}

  // 有长度头时预先比较最大上传字节数。
  int verify_params() override;
  // 收集客户端提供的内容摘要。
  int get_params(optional_yield y) override;
  // 追加一次读取的数据，返回有效字节数或负错误码。
  int get_data(bufferlist& bl) override;
};

// 表单上传跨多次读取保留预读字节，逐段分离字段与文件正文。
class RGWPostObj_ObjStore : public RGWPostObj
{
  // 正文中的实际分隔符包含头部参数值之前的两个连字符。
  std::string boundary;

public:
  // 一个分段头拆成主值和分号分隔的附加参数。
  struct post_part_field {
    // 保存第一个分号之前去除空白的文本。
    std::string val;
    // 按参数名索引去掉外围引号的值。
    std::map<std::string, std::string> params;
  };

  // 单个表单项把名称、分段头和内容放在一起。
  struct post_form_part {
    // 名称取自 Content-Disposition 的 name 参数。
    std::string name;
    // 分段头按忽略大小写的字段名查找。
    std::map<std::string, post_part_field, ltstr_nocase> fields;
    // 保存分段内容字节，不包含已识别的边界。
    ceph::bufferlist data;
  };

protected:
  // 以表单项名称为键，大小写不同的名称视为同一项。
  using parts_collection_t = \
    std::map<std::string, post_form_part, const ltstr_nocase>;

  // 保留媒体类型或边界参数无效的具体原因。
  std::string err_msg;
  // 缓存已接收但尚未交付的尾部，供下一次读取继续消费。
  ceph::bufferlist in_data;

  // 返回当前内容并分别报告碰到分隔符和到达最终分隔符。
  int read_with_boundary(ceph::bufferlist& bl,
                         uint64_t max,
                         bool check_eol,
                         bool& reached_boundary,
                         bool& done);

  // 按行读头字段，遇到回车换行也结束当前输出。
  int read_line(ceph::bufferlist& bl,
                uint64_t max,
                bool& reached_boundary,
                bool& done);

  // 按二进制读取正文，嵌入换行不会截断数据。
  int read_data(ceph::bufferlist& bl,
                uint64_t max,
                bool& reached_boundary,
                bool& done);

  // 读到空行后把后续字节留给正文，最终边界通过 done 传回。
  int read_form_part_header(struct post_form_part *part, bool& done);

  // 在读取表单之前处理继续信号并确定分隔符。
  int get_params(optional_yield y) override;

  // 从一行头中拆出名称、主值及其参数。
  static int parse_part_field(const std::string& line,
                              std::string& field_name, /* out */
                              post_part_field& field); /* out */

  // 拆分分号参数，供请求媒体类型和分段头共用。
  static void parse_boundary_params(const std::string& params_str,
                                    std::string& first,
                                    std::map<std::string, std::string>& params);

  // 仅在找到表单项时写入去掉外围空白的文本。
  static bool part_str(parts_collection_t& parts,
                       const std::string& name,
                       std::string *val);

  // 缺项时返回同样经过空白裁剪的默认文本。
  static std::string get_part_str(parts_collection_t& parts,
                                  const std::string& name,
                                  const std::string& def_val = std::string());

  // 需要原始字节时跳过文本裁剪并返回是否命中。
  static bool part_bl(parts_collection_t& parts,
                      const std::string& name,
                      ceph::bufferlist *pbl);

public:
  RGWPostObj_ObjStore() {}
  ~RGWPostObj_ObjStore() override {}

  // 表单请求必须提供长度，整个请求受上传大小限制。
  int verify_params() override;
};


// 账户元数据更新使用账户级目标。
class RGWPutMetadataAccount_ObjStore : public RGWPutMetadataAccount
{
public:
  RGWPutMetadataAccount_ObjStore() {}
  ~RGWPutMetadataAccount_ObjStore() override {}
};

// 桶元数据更新独立于对象属性修改。
class RGWPutMetadataBucket_ObjStore : public RGWPutMetadataBucket
{
public:
  RGWPutMetadataBucket_ObjStore() {}
  ~RGWPutMetadataBucket_ObjStore() override {}
};

// 对象元数据更新针对请求所选的对象。
class RGWPutMetadataObject_ObjStore : public RGWPutMetadataObject
{
public:
  RGWPutMetadataObject_ObjStore() {}
  ~RGWPutMetadataObject_ObjStore() override {}
};

// 恢复对象使用独立操作，区别于直接读取内容。
class RGWRestoreObj_ObjStore : public RGWRestoreObj {
public:
  RGWRestoreObj_ObjStore() {}
  ~RGWRestoreObj_ObjStore() override {}
};

// 删除对象的具体版本语义交给操作基类。
class RGWDeleteObj_ObjStore : public RGWDeleteObj {
public:
  RGWDeleteObj_ObjStore() {}
  ~RGWDeleteObj_ObjStore() override {}
};

// 跨域策略文件读取有独立的协议操作入口。
class  RGWGetCrossDomainPolicy_ObjStore : public RGWGetCrossDomainPolicy {
public:
  RGWGetCrossDomainPolicy_ObjStore() = default;
  ~RGWGetCrossDomainPolicy_ObjStore() override = default;
};

class  RGWGetHealthCheck_ObjStore : public RGWGetHealthCheck {
public:
  RGWGetHealthCheck_ObjStore() = default;
  ~RGWGetHealthCheck_ObjStore() override = default;
};

// 复制操作同时涉及源对象和目标位置。
class RGWCopyObj_ObjStore : public RGWCopyObj {
public:
  RGWCopyObj_ObjStore() {}
  ~RGWCopyObj_ObjStore() override {}
};

// 读取访问控制列表时由具体操作解释桶或对象目标。
class RGWGetACLs_ObjStore : public RGWGetACLs {
public:
  RGWGetACLs_ObjStore() {}
  ~RGWGetACLs_ObjStore() override {}
};

// 更新访问控制列表需要先收集策略正文。
class RGWPutACLs_ObjStore : public RGWPutACLs {
public:
  RGWPutACLs_ObjStore() {}
  ~RGWPutACLs_ObjStore() override {}
  // 按配置的参数正文上限读取 ACL 数据。
  int get_params(optional_yield y) override;
};

// 获取对象属性走专用结果输出，不使用对象数据回调。
class RGWGetObjAttrs_ObjStore : public RGWGetObjAttrs {
public:
  RGWGetObjAttrs_ObjStore() {}
  ~RGWGetObjAttrs_ObjStore() override {}

  // 具体协议负责解析要返回的属性集合。
  int get_params(optional_yield y) = 0;
  /* not actually used */
  // 属性查询无需通过对象数据错误回调输出正文。
  int send_response_data_error(optional_yield y) override { return 0; };
  // 数据回调为空实现，不消费给定范围。
  int send_response_data(bufferlist& bl, off_t ofs, off_t len) override { return 0; };
};

// 查询桶的生命周期规则。
class RGWGetLC_ObjStore : public RGWGetLC {
public:
  RGWGetLC_ObjStore() {}
  ~RGWGetLC_ObjStore() override {}
};

// 生命周期更新使用参数正文传递完整配置。
class RGWPutLC_ObjStore : public RGWPutLC {
public:
  RGWPutLC_ObjStore() {}
  ~RGWPutLC_ObjStore() override {}

  // 将生命周期文档读入操作持有的缓冲链。
  int get_params(optional_yield y) override;
};

// 移除桶的生命周期配置，保留桶本身。
class RGWDeleteLC_ObjStore : public RGWDeleteLC {
public:
  RGWDeleteLC_ObjStore() {}
  ~RGWDeleteLC_ObjStore() override {}
};

// 读取桶的跨域规则供协议响应使用。
class RGWGetCORS_ObjStore : public RGWGetCORS {
public:
  RGWGetCORS_ObjStore() {}
  ~RGWGetCORS_ObjStore() override {}
};

// 写入桶级跨域配置，后续请求可据此生成允许头。
class RGWPutCORS_ObjStore : public RGWPutCORS {
public:
  RGWPutCORS_ObjStore() {}
  ~RGWPutCORS_ObjStore() override {}
};

// 删除跨域配置与处理预检请求分开。
class RGWDeleteCORS_ObjStore : public RGWDeleteCORS {
public:
  RGWDeleteCORS_ObjStore() {}
  ~RGWDeleteCORS_ObjStore() override {}
};

// OPTIONS 预检只需已有的桶级权限上下文。
class RGWOptionsCORS_ObjStore : public RGWOptionsCORS {
public:
  RGWOptionsCORS_ObjStore() {}
  ~RGWOptionsCORS_ObjStore() override {}
};

// 查询桶的默认加密配置。
class RGWGetBucketEncryption_ObjStore : public RGWGetBucketEncryption {
public:
  RGWGetBucketEncryption_ObjStore() {}
  ~RGWGetBucketEncryption_ObjStore() override {}
};

// 更新桶的默认加密规则。
class RGWPutBucketEncryption_ObjStore : public RGWPutBucketEncryption {
public:
  RGWPutBucketEncryption_ObjStore() {}
  ~RGWPutBucketEncryption_ObjStore() override {}
};

// 清除桶级默认加密设置。
class RGWDeleteBucketEncryption_ObjStore : public RGWDeleteBucketEncryption {
public:
  RGWDeleteBucketEncryption_ObjStore() {}
  ~RGWDeleteBucketEncryption_ObjStore() override {}
};

// 查询桶上配置的对象所有权规则。
class RGWGetBucketOwnershipControls_ObjStore : public RGWGetBucketOwnershipControls {};

// 设置桶内对象的所有权控制方式。
class RGWPutBucketOwnershipControls_ObjStore : public RGWPutBucketOwnershipControls {};

// 移除桶级所有权控制配置。
class RGWDeleteBucketOwnershipControls_ObjStore : public RGWDeleteBucketOwnershipControls {};

// 初始化分段上传，为后续分段操作建立上传上下文。
class RGWInitMultipart_ObjStore : public RGWInitMultipart {
public:
  RGWInitMultipart_ObjStore() {}
  ~RGWInitMultipart_ObjStore() override {}
};

// 完成上传需要同时指定上传实例和分段清单。
class RGWCompleteMultipart_ObjStore : public RGWCompleteMultipart {
public:
  RGWCompleteMultipart_ObjStore() {}
  ~RGWCompleteMultipart_ObjStore() override {}
  // 上传标识为空时立即拒绝，避免继续读取清单。
  int get_params(optional_yield y) override;
};

// 终止指定的分段上传，与完成合并分开分派。
class RGWAbortMultipart_ObjStore : public RGWAbortMultipart {
public:
  RGWAbortMultipart_ObjStore() {}
  ~RGWAbortMultipart_ObjStore() override {}
};

// 列出单次上传中的分段，游标按分段编号解释。
class RGWListMultipart_ObjStore : public RGWListMultipart {
public:
  RGWListMultipart_ObjStore() {}
  ~RGWListMultipart_ObjStore() override {}
  // 解析上传标识、起始分段编号和单页条数。
  int get_params(optional_yield y) override;
};

// 枚举桶内的上传实例，续查位置由键和上传标识共同确定。
class RGWListBucketMultiparts_ObjStore : public RGWListBucketMultiparts {
public:
  RGWListBucketMultiparts_ObjStore() {}
  ~RGWListBucketMultiparts_ObjStore() override {}
  // 解析前缀、分隔符、编码偏好与上传分页参数。
  int get_params(optional_yield y) override;
};

// 批量删除接口与按桶提交对象清单的操作分开。
class RGWBulkDelete_ObjStore : public RGWBulkDelete {
public:
  RGWBulkDelete_ObjStore() {}
  ~RGWBulkDelete_ObjStore() override {}
};

// 批量上传在 Swift 解包模式下使用专门的结果格式。
class RGWBulkUploadOp_ObjStore : public RGWBulkUploadOp {
public:
  RGWBulkUploadOp_ObjStore() = default;
  ~RGWBulkUploadOp_ObjStore() = default;
};

// 针对单个桶读取多对象删除清单。
class RGWDeleteMultiObj_ObjStore : public RGWDeleteMultiObj {
public:
  RGWDeleteMultiObj_ObjStore() {}
  ~RGWDeleteMultiObj_ObjStore() override {}

  // 借用请求中的桶并保存待解析的清单正文。
  int get_params(optional_yield y) override;
};

// 网关信息请求沿用信息查询操作。
class RGWInfo_ObjStore : public RGWInfo {
public:
    RGWInfo_ObjStore() = default;
    ~RGWInfo_ObjStore() override = default;
};

// 桶级对象锁设置通过请求正文传递。
class RGWPutBucketObjectLock_ObjStore : public RGWPutBucketObjectLock {
public:
  RGWPutBucketObjectLock_ObjStore() = default;
  ~RGWPutBucketObjectLock_ObjStore() = default;
  // 限制配置文档字节数并保留读取状态。
  int get_params(optional_yield y) override;
};

// 读取桶级对象锁配置，与单个版本保留期分开。
class RGWGetBucketObjectLock_ObjStore : public RGWGetBucketObjectLock {
public:
  RGWGetBucketObjectLock_ObjStore() = default;
  ~RGWGetBucketObjectLock_ObjStore() override = default;
};

// 为目标对象版本设置保留期。
class RGWPutObjRetention_ObjStore : public RGWPutObjRetention {
public:
  RGWPutObjRetention_ObjStore() = default;
  ~RGWPutObjRetention_ObjStore() override = default;
};

// 查询目标对象版本的保留期限。
class RGWGetObjRetention_ObjStore : public RGWGetObjRetention {
public:
  RGWGetObjRetention_ObjStore() = default;
  ~RGWGetObjRetention_ObjStore() = default;
};

// 法律保留开关与按时间到期的保留策略分开更新。
class RGWPutObjLegalHold_ObjStore : public RGWPutObjLegalHold {
public:
  RGWPutObjLegalHold_ObjStore() = default;
  ~RGWPutObjLegalHold_ObjStore() override = default;
  // 读取法律保留文档供后续操作解释。
  int get_params(optional_yield y) override;
};

// 获取目标对象的法律保留状态。
class RGWGetObjLegalHold_ObjStore : public RGWGetObjLegalHold {
public:
  RGWGetObjLegalHold_ObjStore() = default;
  ~RGWGetObjLegalHold_ObjStore() = default;
};

// 管理操作共用能力检查入口及支持流式输出的响应收尾。
class RGWRESTOp : public RGWOp {
protected:
  // 嵌入的刷新器记录是否已启动响应，避免完成时再次发头。
  RGWRESTFlusher flusher;

public:
  // 操作工厂选中实例后才绑定请求和处理器。
  void init(rgw::sal::Driver* driver, req_state *s,
            RGWHandler *dialect_handler) override {
    // 先初始化通用操作依赖，再把当前操作交给刷新器。
    RGWOp::init(driver, s, dialect_handler);
    // 流式结果与最终回包使用同一个请求格式器。
    flusher.init(s, this);
  }
  // 尚未启动时补齐状态行和响应头，然后刷新剩余正文。
  void send_response() override;
  // 具体管理操作须声明所需能力，基类检查默认返回权限不足。
  virtual int check_caps(const RGWUserCaps& caps)
    { return -EPERM; } /* should to be implemented! */
  // 把请求用户的能力集合交给具体规则。
  int verify_permission(optional_yield y) override;
  // 调度时归入管理客户端类别，此分类不授予权限。
  dmc::client_id dmclock_client() override { return dmc::client_id::admin; }
};

// 已选资源的协议处理器负责按方法创建操作，并准备授权所需的策略。
class RGWHandler_REST : public RGWHandler {
protected:

  // 子类可标记需要加载已有对象策略的更新操作。
  virtual bool is_obj_update_op() const { return false; }
  // 具体资源覆盖读取工厂才支持 GET。
  virtual RGWOp *op_get() { return NULL; }
  // PUT 可映射到创建或更新操作，未实现则拒绝。
  virtual RGWOp *op_put() { return NULL; }
  // DELETE 由资源选择要删除的目标。
  virtual RGWOp *op_delete() { return NULL; }
  // HEAD 单独选择只需响应头的操作。
  virtual RGWOp *op_head() { return NULL; }
  // POST 的实际含义由资源及子参数决定。
  virtual RGWOp *op_post() { return NULL; }
  // 原生 COPY 方法使用独立的复制入口。
  virtual RGWOp *op_copy() { return NULL; }
  // OPTIONS 需由支持预检等请求的资源实现。
  virtual RGWOp *op_options() { return NULL; }

public:
  // 允许协商时优先读取格式参数，其次检查 Accept。
  static int allocate_formatter(req_state *s, RGWFormat default_formatter,
				bool configurable);

  // 通用桶名长度按字节计，空桶名另有无桶语义。
  static constexpr int MAX_BUCKET_NAME_LEN = 255;
  // 对象键限制的是 UTF-8 编码字节数。
  static constexpr int MAX_OBJ_NAME_LEN = 1024;

  RGWHandler_REST() {}
  ~RGWHandler_REST() override {}

  // 检查桶名长度与保留字节，协议可进一步限制。
  static int validate_bucket_name(const std::string& bucket);
  // 校验对象键的编码长度及 UTF-8 合法性。
  static int validate_object_name(const std::string& object);
  // 相同格式复用并清空实例，变更格式则替换请求持有的实例。
  static int reallocate_formatter(req_state *s, RGWFormat type);

  // 重定向目标前准备桶策略和 IAM 环境。
  int init_permissions(RGWOp* op, optional_yield y) override;
  // 目标确定后按操作补读对象策略，返回值交给认证后的处理流程。
  int read_permissions(RGWOp* op, optional_yield y) override;

  // 返回已绑定请求的操作，空指针表示当前方法没有实现。
  virtual RGWOp* get_op(void);
  // 主流程完成或提前退出后在处理器销毁前归还操作。
  virtual void put_op(RGWOp* op);
};

class RGWHandler_REST_SWIFT;
class RGWHandler_SWIFT_Auth;
class RGWHandler_REST_S3;

namespace rgw::auth {

// 协议处理器借用注册表来选择请求者认证策略。
class StrategyRegistry;

}

// 资源管理器持有子路径和默认协议节点，按剩余路径递归选择处理器工厂。
class RGWRESTMgr {
  // 请求主流程从最终选中的管理器取得日志开关。
  bool should_log;

protected:
  // 以带起始斜杠的路径为键，拥有对应子管理器。
  std::map<std::string, RGWRESTMgr*> resource_mgrs;
  // 路径长度允许重复，反向遍历可先试最长前缀。
  std::multimap<size_t, std::string> resources_by_size;
  // 显式前缀均不匹配时才用此节点，空指针表示由当前节点接手。
  RGWRESTMgr* default_mgr;

  // 消费匹配的完整路径段，把未匹配部分写入输出参数。
  virtual RGWRESTMgr* get_resource_mgr(req_state* s,
                                       const std::string& uri,
                                       std::string* out_uri);

  // 默认实现直接选中自身，S3 可覆盖此入口进行主机名路由。
  virtual RGWRESTMgr* get_resource_mgr_as_default(req_state* const s,
                                                  const std::string& uri,
                                                  std::string* our_uri) {
    return this;
  }

public:
  // 新节点默认关闭请求日志，也没有后备协议。
  RGWRESTMgr()
    : should_log(false),
      default_mgr(nullptr) {
  }
  // 递归释放登记的子管理器和独立的默认节点。
  virtual ~RGWRESTMgr();

  // 接管子管理器，重复注册同一路径时替换旧实例。
  void register_resource(std::string resource, RGWRESTMgr* mgr);
  // 设定显式路径之外的后备协议并接管其生命周期。
  void register_default_mgr(RGWRESTMgr* mgr);

  // 查找从前端挂载前缀和解码路径的拼接结果开始。
  virtual RGWRESTMgr* get_manager(req_state* const s,
                                  /* Prefix to be concatenated with @uri
                                   * during the lookup. */
                                  const std::string& frontend_prefix,
                                  const std::string& uri,
                                  std::string* out_uri) final {
    // 前端前缀只在入口拼一次，递归时传递剩余路径。
    return get_resource_mgr(s, frontend_prefix + uri, out_uri);
  }

  // 具体资源按请求创建处理器，纯路由节点默认无法处理请求。
  virtual RGWHandler_REST* get_handler(
    rgw::sal::Driver* driver,
    req_state* const s,
    const rgw::auth::StrategyRegistry& auth_registry,
    const std::string& frontend_prefix
  ) {
    // 仅命中目录而无具体接口时由上层转为方法不允许。
    return nullptr;
  }

  // 处理器初始化失败或请求结束后释放本次实例。
  virtual void put_handler(RGWHandler_REST* const handler) {
    delete handler;
  }

  // 注册阶段决定经过此节点的请求是否启用操作日志。
  void set_logging(bool _should_log) {
    should_log = _should_log;
  }

  // 选出处理器后由请求主流程读取日志策略。
  bool get_logging() const {
    return should_log;
  }
};

class RGWLibIO;
class RGWRestfulIO;

// 网关共享的 REST 入口持有路由树，每次调用使用独立请求状态。
class RGWREST {
  // 以短字符串保存配置中选定的扩展头名称。
  using x_header = basic_sstring<char, uint16_t, 32>;
  // 登记时转为大写并去重，查询时按传入拼写匹配。
  boost::container::flat_set<x_header> x_headers;
  // 根管理器拥有各协议入口及其下属资源。
  RGWRESTMgr mgr;

  // 先保存签名路径并解析通用字段，再交给具体协议。
  static int preprocess(req_state *s, rgw::io::BasicClient* rio);
public:
  RGWREST() {}
  // 成功时返回已初始化的处理器，可选回传管理器，失败原因写入 init_error。
  RGWHandler_REST *get_handler(rgw::sal::Driver* driver,
                               req_state *s,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefix,
                               RGWRestfulIO *rio,
                               RGWRESTMgr **pmgr,
                               int *init_error);
#if 0
  RGWHandler *get_handler(RGWRados *driver, req_state *s,
			  RGWLibIO *io, RGWRESTMgr **pmgr,
			  int *init_error);
#endif

  // 正常交付的处理器由主流程经根管理器释放。
  void put_handler(RGWHandler_REST *handler) {
    mgr.put_handler(handler);
  }

  // 注册时可显式允许空资源名，否则空配置不创建入口。
  void register_resource(std::string resource, RGWRESTMgr *m,
			 bool register_empty = false) {
    // 跳过空名时不会把传入指针交给根管理器。
    if (!register_empty && resource.empty())
      return;

    // 实际登记后由路由树接管资源节点。
    mgr.register_resource(resource, m);
  }

  // 将未匹配的请求交给指定默认协议。
  void register_default_mgr(RGWRESTMgr *m) {
    mgr.register_default_mgr(m);
  }

  // 从配置读取需记录的扩展头名称。
  void register_x_headers(const std::string& headers);

  // 集合为空时调用方可以跳过额外头部筛选。
  bool log_x_headers(void) {
    return (x_headers.size() > 0);
  }

  // 精确查询已登记的规范头名。
  bool log_x_header(const std::string& header) {
    return (x_headers.find(header) != x_headers.end());
  }
};

// 省略长度声明与显式声明零字节不同。
static constexpr int64_t NO_CONTENT_LENGTH = -1;
// 请求前端采用分块传输，HEAD 会跳过该设置。
static constexpr int64_t CHUNKED_TRANSFER_ENCODING = -2;

// 将 HTTP 数字状态及原因短语写入字符串。
extern void dump_errno(int http_ret, std::string& out);
// 从已完成映射的错误对象取得状态文本。
extern void dump_errno(const struct rgw_err &err, std::string& out);
// 按请求当前状态发送状态行。
extern void dump_errno(req_state *s);
// 用指定 HTTP 码发送状态行，不修改请求错误。
extern void dump_errno(req_state *s, int http_ret);
// 提交公共头并刷新已生成正文，可强制选类型或跳过标准错误体。
extern void end_header(req_state *s,
                       RGWOp* op = nullptr,
                       const char *content_type = nullptr,
                       const int64_t proposed_content_length =
		       NO_CONTENT_LENGTH,
		       bool force_content_type = false,
		       bool force_no_error = false);
// 按请求标志避免重复生成文档开头。
extern void dump_start(req_state *s);
// 桶列表响应的起始接口与结束接口配对。
extern void list_all_buckets_start(req_state *s);
// 用给定标识和可选显示名输出所有者节。
extern void dump_owner(req_state *s, const std::string& id,
                       const std::string& name, const char *section = NULL);
// 接受所有者类型并转换成协议标识。
extern void dump_owner(req_state *s, const rgw_owner& id,
                       const std::string& name, const char *section = NULL);
// 只有请求编码时才转换字段值，斜杠是否转义由调用方选择。
inline void dump_urlsafe(req_state *s, bool encode_key, const char* key, const std::string& val, bool encode_slash = true) {
  if (encode_key) {
    std::string _val;
    // 保留字段名，只对实际内容做 URL 编码。
    url_encode(val, _val, encode_slash);
    s->formatter->dump_string(key, _val);
  }
  else {
    // 未请求编码时直接交给格式器表示原值。
    s->formatter->dump_string(key, val);
  }
}
// 以非拥有视图提交响应头名称和值。
extern void dump_header(req_state* s,
                        const std::string_view& name,
                        const std::string_view& val);
// 缓冲链头值会排除末尾的一个终止零。
extern void dump_header(req_state* s,
                        const std::string_view& name,
                        ceph::buffer::list& bl);
// 整数头值按十进制输出。
extern void dump_header(req_state* s,
                        const std::string_view& name,
                        long long val);
// 时间头值保留五位小数秒。
extern void dump_header(req_state* s,
                        const std::string_view& name,
                        const utime_t& val);

// 把协议前缀与属性名拼成头名，值沿用对应类型的输出规则。
template <class... Args>
inline void dump_header_prefixed(req_state* s,
				 const std::string_view& name_prefix,
				 const std::string_view& name,
				 Args&&... args) {
  const auto full_name = fmt::format("{}{}", name_prefix, name);
  return dump_header(s, std::move(full_name), std::forward<Args>(args)...);
}

// 三段头名允许在固定前后缀间插入动态字段。
template <class... Args>
inline void dump_header_infixed(req_state* s,
				const std::string_view& prefix,
				const std::string_view& infix,
				const std::string_view& sufix,
				Args&&... args) {
  auto full_name = fmt::format("{}{}{}", prefix, infix, sufix);
  return dump_header(s, std::move(full_name), std::forward<Args>(args)...);
}

// 为要求引号的头值包上一对双引号。
template <class... Args>
inline void dump_header_quoted(req_state* s,
			       const std::string_view& name,
			       const std::string_view& val) {
  /* We need two extra bytes for quotes. */
  auto qval = fmt::format("\"{}\"", val);
  return dump_header(s, name, std::move(qval));
}

// 仅在头名和值均非空时才向前端提交。
template <class ValueT>
inline void dump_header_if_nonempty(req_state* s,
				    const std::string_view& name,
				    const ValueT& value) {
  if (name.length() > 0 && value.length() > 0) {
    return dump_header(s, name, value);
  }
}

// 为两个候选长度字段的兼容选择解析十进制字节数。
static inline int64_t parse_content_length(const char *content_length)
{
  int64_t len = -1;

  // 存在但为空的长度字段按零字节比较。
  if (*content_length == '\0') {
    len = 0;
  } else {
    std::string err;
    // 严格转换以区分非法文本与合法的零。
    len = strict_strtoll(content_length, 10, &err);
    // 转换出错时以负值标记不可用候选。
    if (!err.empty()) {
      len = -1;
    }
  }

  return len;
} /* parse_content_length */

// 已知域名时直接使用原值，仅缺少域名时从前端环境构造地址。
inline std::string compute_domain_uri(const req_state *s) {
  std::string uri = (!s->info.domain.empty()) ? s->info.domain :
    [&s]() -> std::string {
    RGWEnv const &env(*(s->info.env));
    // 根据传输安全状态选择协议前缀。
    std::string uri = rgw_transport_is_secure(s->cct, env) ? "https://" : "http://";
    // 优先使用服务器名称，缺失时才取客户端主机头。
    if (env.exists("SERVER_NAME")) {
      uri.append(env.get("SERVER_NAME", "<SERVER_NAME>"));
    } else {
      uri.append(env.get("HTTP_HOST", "<HTTP_HOST>"));
    }
    return uri;
  }();
  return uri;
}

// 默认 S3 路由在此把子域桶名纳入路径，签名路径副本保持不变。
// Transform S3 virtual-host style requests to a path-style request.
// When the Host header includes the bucket name as a subdomain, prepend
// that bucket name to s->info.request_uri then re-url-decode that
// into s->decoded_uri.
int rgw_rest_transform_s3_vhost_style(req_state* s);

// 声明响应正文字节数并公布可按字节请求范围。
extern void dump_content_length(req_state *s, uint64_t len);
// Swift 可直接发送未加引号的标签，其他路径添加引号。
extern void dump_etag(req_state *s,
                      const std::string_view& etag,
                      bool quoted = false);
// 输出纪元秒及九位纳秒小数。
extern void dump_epoch_header(req_state *s, const char *name, real_time t);
// 将时间作为 UTC 整秒日期头输出。
extern void dump_time_header(req_state *s, const char *name, real_time t);
// 用 HTTP 日期表示最后修改时间。
extern void dump_last_modified(req_state *s, real_time t);
// 提前终止时允许操作或处理器接管回包，两者都可为空。
extern void abort_early(req_state* s, RGWOp* op, int err,
			RGWHandler* handler, optional_yield y);
// 以包含结束字节的区间和对象总字节数构造范围头。
extern void dump_range(req_state* s, uint64_t ofs, uint64_t end,
		       uint64_t total_size);
// 发送临时继续状态，让客户端开始传输请求体。
extern void dump_continue(req_state *s);
// 与桶列表起始接口对应的结束声明。
extern void list_all_buckets_end(req_state *s);
// 在格式化正文中写入 ISO 8601 时间。
extern void dump_time(req_state *s, const char *name, real_time t);
// 截去亚秒部分后再写入正文时间。
extern void dump_time_exact_seconds(req_state *s, const char *name, real_time t);
// 以字符串形式取得 HTTP 日期。
extern std::string dump_time_to_str(const real_time& t);
// 按配置决定是否公开带租户信息的桶名。
extern void dump_bucket_from_state(req_state *s);
// 仅非空地址会生成跳转目标头。
extern void dump_redirect(req_state *s, const std::string& redirect);
// 供调用方判断候选地址是否符合 URL 要求。
extern bool is_valid_url(const char *url);
// 从已匹配的跨域结果生成响应头，缓存期限按秒传入。
extern void dump_access_control(req_state *s, const char *origin,
				const char *meth,
				const char *hdr, const char *exp_hdr,
				uint32_t max_age);
// 由当前操作先匹配规则再输出跨域头。
extern void dump_access_control(req_state *s, RGWOp *op);

// 按显式字节数发送数据，前端异常转换为负错误码。
extern int dump_body(req_state* s, const char* buf, size_t len);
// 发送整个缓冲链并沿用通用发送计量。
extern int dump_body(req_state* s, /* const */ ceph::buffer::list& bl);
// 按字符串实际长度提交正文，包括内嵌零字节。
extern int dump_body(req_state* s, const std::string& str);
// 读取至多指定字节，返回实际长度或负错误码。
extern int recv_body(req_state* s, char* buf, size_t max);
