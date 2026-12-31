// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <errno.h>
#include <stdlib.h>
#include <string>
#include <stdio.h>
#include <iostream>
#include <mutex>
#include <filesystem>
#include <condition_variable>
#include "fmt/format.h"
#include <map>
#include "rgw_sal_store.h"
#include "rgw_common.h"
#include "driver/rados/rgw_bucket.h"
#include "global/global_context.h"
#include "global/global_init.h"
#include "common/ceph_context.h"
#include "rgw_multi.h"

#include "driver/rados/rgw_obj_manifest.h" // FIXME: subclass dependency

namespace rgw { namespace store {

// 声明后端连接类型，供操作和回调借用。
class DB;

// 账户读写共用的资料、版本与扩展属性。
struct DBOpAccountInfo {
  // 查询前携带检索字段，命中后接收账户资料。
  RGWAccountInfo info = {};
  // 预读取得的版本供覆盖和删除前比较。
  obj_version account_version;
  // 可选返回的账户扩展属性。
  rgw::sal::Attrs account_attrs;
};

// 用户点查、写入和分页的输入输出。
struct DBOpUserInfo {
  // 检索时只需填对应键，写入时提交完整资料。
  RGWUserInfo uinfo = {};
  // 数字版本参与并发检查，标签随记录保存。
  obj_version user_version;
  // 随用户行编码的扩展属性集合。
  rgw::sal::Attrs user_attrs;
  // 后端逐行追加的本页用户资料。
  std::list<RGWUserInfo> list_entries;
};

// 同时容纳桶配置和按属主列举时的页结果。
struct DBOpBucketInfo {
  // 单条桶统计记录，创建和点查使用下方配置。
  RGWBucketEnt ent; // maybe not needed. not used in create/get_bucket
  // 内嵌桶名还用于选择单桶对象操作集。
  RGWBucketInfo info;
  // 属主的文本表示，用于绑定属主列。
  std::string owner;
  // 保存桶上独立于基本配置的属性。
  rgw::sal::Attrs bucket_attrs;
  // 更新前检查的桶记录版本，区别于对象版本。
  obj_version bucket_version;
  // 桶配置修改时间，与创建时间分列。
  ceph::real_time mtime;
  // used for list query
  // 桶名查询排除该下界。
  std::string min_marker;
  // 保存请求上界，外层列举另行判断停止位置。
  std::string max_marker;
  // 本页桶记录按查询顺序交给列举方。
  std::list<RGWBucketEnt> list_entries;
};

// 对象行既提供名称和版本列表，也提供读取头部所需的状态。
struct DBOpObjectInfo {
  // 独立策略列与属性表内的访问控制编码分开传递。
  RGWAccessControlPolicy acls;
  // 承载逻辑键、存在位、长度、时间和属性。
  RGWObjState state = {};

  /* Below are taken from rgw_bucket_dir_entry */
  // 删除时据此区分主对象和其他记录。
  RGWObjCategory category;
  // 列表返回的实体标签，在元数据写入时从属性中提取。
  std::string etag;
  // 普通写入路径填入桶属主的文本值。
  std::string owner;
  // 目录条目可直接返回的属主显示名。
  std::string owner_display_name;
  // 单列保存媒体类型，列举时无需解析属性表。
  std::string content_type;
  // 目录展示的存储类别，转换时随规则更新。
  std::string storage_class;
  // 目录元数据中标识对象是否可追加。
  bool appendable;
  // 目录条目的索引版本，与同名排序号分开。
  uint64_t index_ver;
  // 随目录条目返回的标签。
  std::string tag;
  // 删除标记影响名字可见性，列表还会调整当前版本位。
  uint16_t flags;
  // 目录条目的版本代次，转换时由调用者提供。
  uint64_t versioned_epoch;

  /* from state.manifest (RGWObjManifest) */
  // 显式布局按字节偏移索引各个对象段。
  std::map<uint64_t, RGWObjManifestPart> objs;
  // 清单记录的实际头部字节数。
  uint64_t head_size{0};
  // 描述头部所在的放置规则。
  rgw_placement_rule head_placement_rule;
  // 布局允许内联的最大字节数。
  uint64_t max_head_size{0};
  // 关联尾块的内部标识，同名空版本覆盖也可换用新值。
  std::string obj_id;
  // 尾部可有独立于头部的桶和放置策略。
  rgw_bucket_placement tail_placement; /* might be different than the original bucket,
                                          as object might have been copied across pools */
  // 以布局起始偏移索引分段规则。
  std::map<uint64_t, RGWObjManifestRule> rules;
  // 单独保存尾部所引用的实例名。
  std::string tail_instance; /* tail object's instance */


  /* Obj's omap <key,value> store */
  // 键值映射作为整列读写，修改单键也需合并原值。
  std::map<std::string, bufferlist> omap;

  /* Extra fields */
  // 原始块请求中由上传段标识是否为 0.0 决定。
  bool is_multipart;
  // 上传元对象记录已提交的分段描述。
  std::list<RGWUploadPartInfo> mp_parts;

  // 内联正文随对象行一起写入，读取时复制到状态中。
  bufferlist head_data;
  // 列举的对象名下界，SQL 包含该名字。
  std::string min_marker;
  // 结束名字由列表处理阶段排除。
  std::string max_marker;
  // 已拼入通配符的名称匹配模式。
  std::string prefix;
  // 版本过滤前的目录候选，按名字和版本排列。
  std::list<rgw_bucket_dir_entry> list_entries;
  /* XXX: Maybe use std::vector instead of std::list */

  /* for versioned objects */
  // 普通写入以非空且非 null 的实例名判定。
  bool is_versioned;
  // 同名记录按此数值降序排列，插入触发器负责赋序。
  uint64_t version_num = 0;
};

// 尾块有效载荷，定位还要结合对象组中的键和内部标识。
struct DBOpObjectDataInfo {
  // 预留块状态，原始写入的时间实际取自对象组。
  RGWObjState state;
  // 通过对象偏移除以块上限得到的块号。
  uint64_t part_num;
  // 普通对象使用 0.0，分段上传另带上传及段信息。
  std::string multipart_part_str;
  // 对象内的起始字节偏移，SQLite 写入时用 32 位 sqlite3_bind_int 绑定。
  uint64_t offset;
  // 该行实际写入字节数，读路径以零表示未命中。
  uint64_t size;
  // 单次数据操作传递的正文缓冲区。
  bufferlist data{};
};

// 生命周期扫描进度按分片单独保存。
struct DBOpLCHeadInfo {
  // 调度方传来的分片对象标识。
  std::string index;
  // 本轮扫描的起始日期和续扫标记。
  rgw::sal::LCHead head;
};

// 生命周期分片中按桶组织的任务数据。
struct DBOpLCEntryInfo {
  // 与进度头使用相同的分片键。
  std::string index;
  // 点查时桶字段也是请求键，命中后承载任务状态。
  rgw::sal::LCEntry entry;
  // used for list query
  // 列表只返回严格排在该桶键之后的任务。
  std::string min_marker;
  // 保存同一分片内按桶键升序取得的一页任务。
  std::list<rgw::sal::LCEntry> list_entries;
};

// 一次数据库操作的业务输入与回填结果。
struct DBOpInfo {
  // 操作名槽位，公共分派实际接收独立的名称参数。
  std::string name; // Op name
  /* Support only single access_key for now. So store
   * it separately as primary access_key_id & secret to
   * be able to query easily.
   *
   * XXX: Swift keys and subuser not supported for now */
  // 账户查询和持久化资料。
  DBOpAccountInfo account;
  // 用户身份与访问键查询参数。
  DBOpUserInfo user;
  // 同一操作内选择查询条件或更新列集。
  std::string query_str;
  // 对象操作也依赖这里的桶名查找执行器。
  DBOpBucketInfo bucket;
  // 对象表记录与目录查询结果。
  DBOpObjectInfo obj;
  // 数据表专用的块定位和内容。
  DBOpObjectDataInfo obj_data;
  // 分片级扫描进度。
  DBOpLCHeadInfo lc_head;
  // 桶级任务与分页结果。
  DBOpLCEntryInfo lc_entry;
  // 各类列表绑定的行数上限，可能包含探测行。
  uint64_t list_max_count;
};

// 调用者持有请求包，具体执行器在返回前直接填入结果。
struct DBOpParams {
  // 借用当前数据库所属的 Ceph 上下文。
  CephContext *cct;

  /* Tables */
  // 账户资料表的实际名称。
  std::string account_table;
  // 用户身份及权限表名。
  std::string user_table;
  // 所有桶共享的配置表名。
  std::string bucket_table;
  // 按桶派生的对象目录和头部表名。
  std::string object_table;

  /* Ops*/
  // 运行时值与下方预处理占位符分开存放。
  DBOpInfo op;

  // 相同桶的尾块表名。
  std::string objectdata_table;
  // 为该桶对象行生成版本序号的触发器名。
  std::string object_trigger;
  // 预留给对象和数据行关联视图的名称。
  std::string object_view;
  // 独立配额表名，桶配置仍带自身配额。
  std::string quota_table;
  // 供分片进度读写定位头表。
  std::string lc_head_table;
  // 供桶任务读写定位条目表。
  std::string lc_entry_table;
  // 额外对象字符串槽位，常规点查使用业务参数中的对象键。
  std::string obj;
};

/* Used for prepared schemas.
 * Difference with above structure is that all 
 * the fields are strings here to accommodate any
 * style identifiers used by backend db. By default
 * initialized with sqlitedb style, can be overridden
 * using InitPrepareParams()
 *
 * These identifiers are used in prepare and bind statements
 * to get the right index of each param.
 */
// 账户语句中的命名参数，值由具体后端另行绑定。
struct DBOpAccountPrepareInfo {
  // 账户行主键及点查条件。
  static constexpr const char* account_id = ":account_id";
  // 账户所属租户，未列入主键。
  static constexpr const char* tenant = ":tenant";
  // 按名称查询时绑定的账户名。
  static constexpr const char* account_name = ":account_name";
  // 邮箱检索与写入共用的参数名。
  static constexpr const char* email = ":email";
  // 账户整体配额的编码值。
  static constexpr const char* quota = ":quota";
  // 桶级配额与账户总配额分别保存。
  static constexpr const char* bucket_quota = ":bucket_quota";
  // 账户下允许的用户数量上限。
  static constexpr const char* max_users = ":max_users";
  // 账户角色数量限制。
  static constexpr const char* max_roles = ":max_roles";
  // 账户用户组数量限制。
  static constexpr const char* max_groups = ":max_groups";
  // 账户可拥有的桶数上限。
  static constexpr const char* max_buckets = ":max_buckets";
  // 访问键数量限制的绑定位置。
  static constexpr const char* max_access_keys = ":max_access_keys";
};

// 用户表字段对应的预处理参数名。
struct DBOpUserPrepareInfo {
  // 用户主键，同时用作分页下界。
  static constexpr const char* user_id = ":user_id";
  // 用户标识中的租户部分。
  static constexpr const char* tenant = ":tenant";
  // 用户命名空间与租户分列。
  static constexpr const char* ns = ":ns";
  // 用于保存用户的显示名称。
  static constexpr const char* display_name = ":display_name";
  // 按邮箱点查时使用的条件。
  static constexpr const char* user_email = ":user_email";
  /* Support only single access_key for now. So store
   * it separately as primary access_key_id & secret to
   * be able to query easily.
   *
   * In future, when need to support & query from multiple
   * access keys, better to maintain them in a separate table.
   */
  // 可直接按标识检索的主访问键。
  static constexpr const char* access_keys_id = ":access_keys_id";
  // 与独立标识列配套的访问密钥值。
  static constexpr const char* access_keys_secret = ":access_keys_secret";
  // 保存访问键集合的编码内容。
  static constexpr const char* access_keys = ":access_keys";
  // Swift 身份对应的键集合。
  static constexpr const char* swift_keys = ":swift_keys";
  // 用户下的子用户配置。
  static constexpr const char* subusers = ":subusers";
  // 标明该用户是否被暂停使用。
  static constexpr const char* suspended = ":suspended";
  // 用户可创建的桶数上限。
  static constexpr const char* max_buckets = ":max_buckets";
  // 限定可执行操作的位掩码。
  static constexpr const char* op_mask = ":op_mask";
  // 用户管理能力集合的编码值。
  static constexpr const char* user_caps = ":user_caps";
  // 管理员身份标志。
  static constexpr const char* admin = ":admin";
  // 系统用户身份标志。
  static constexpr const char* system = ":system";
  // 用户默认放置策略名。
  static constexpr const char* placement_name = ":placement_name";
  // 默认放置策略中的存储类别。
  static constexpr const char* placement_storage_class = ":placement_storage_class";
  // 选择放置目标所用的标签集合。
  static constexpr const char* placement_tags = ":placement_tags";
  // 用户下各桶的配额配置。
  static constexpr const char* bucket_quota = ":bucket_quota";
  // 临时访问链接所用的键集合。
  static constexpr const char* temp_url_keys = ":temp_url_keys";
  // 对用户整体生效的配额。
  static constexpr const char* user_quota = ":user_quota";
  // 区分用户身份类型的列值。
  static constexpr const char* type = ":type";
  // 多因素认证设备标识集合。
  static constexpr const char* mfa_ids = ":mfa_ids";
  // 随用户记录保存的扩展属性。
  static constexpr const char* user_attrs = ":user_attrs";
  // 读改写检查所用的数字版本。
  static constexpr const char* user_ver = ":user_vers";
  // 与数字版本一起保存的版本标签。
  static constexpr const char* user_ver_tag = ":user_ver_tag";
};

// 桶配置和列举条件共享的参数名。
struct DBOpBucketPrepareInfo {
  // 桶记录主键，也是对象表关联桶的条件。
  static constexpr const char* bucket_name = ":bucket_name";
  // 租户字段不参与当前桶表主键。
  static constexpr const char* tenant = ":tenant";
  // 桶自身的标记，区别于按名字分页的游标。
  static constexpr const char* marker = ":marker";
  // 桶实例标识，创建时可与标记同值。
  static constexpr const char* bucket_id = ":bucket_id";
  // 桶统计中的原始字节数。
  static constexpr const char* size = ":size";
  // 按统计粒度取整后的字节数。
  static constexpr const char* size_rounded = ":size_rounded";
  // 桶创建时间，属主变更语句也会更新它。
  static constexpr const char* creation_time = ":creation_time";
  // 桶内对象计数。
  static constexpr const char* count = ":count";
  // 桶默认放置策略的名称。
  static constexpr const char* placement_name = ":placement_name";
  // 桶放置规则指定的存储类别。
  static constexpr const char* placement_storage_class = ":placement_storage_class";
  /* ownerid - maps to DBOpUserPrepareInfo */
  // 保存桶状态位，包括版本控制状态。
  static constexpr const char* flags = ":flags";
  // 桶所属区域组标识。
  static constexpr const char* zonegroup = ":zonegroup";
  // 记录桶是否具有实例对象。
  static constexpr const char* has_instance_obj = ":has_instance_obj";
  // 桶级配额的序列化值。
  static constexpr const char* quota = ":quota";
  // 是否由请求者承担费用。
  static constexpr const char* requester_pays = ":requester_pays";
  // 桶是否启用网站配置。
  static constexpr const char* has_website = ":has_website";
  // 网站配置的编码内容。
  static constexpr const char* website_conf = ":website_conf";
  // Swift 版本控制开关。
  static constexpr const char* swift_versioning = ":swift_versioning";
  // Swift 旧版本保存位置。
  static constexpr const char* swift_ver_location = ":swift_ver_location";
  // 元数据搜索配置。
  static constexpr const char* mdsearch_config = ":mdsearch_config";
  // 桶实例变更时的新实例标识。
  static constexpr const char* new_bucket_instance_id = ":new_bucket_instance_id";
  // 对象锁规则，写对象时可据此计算默认保留期。
  static constexpr const char* obj_lock = ":obj_lock";
  // 桶同步策略中的规则组。
  static constexpr const char* sync_policy_info_groups = ":sync_policy_info_groups";
  // 桶扩展属性整列绑定。
  static constexpr const char* bucket_attrs = ":bucket_attrs";
  // 桶更新时递增的版本号。
  static constexpr const char* bucket_ver = ":bucket_vers";
  // 插入时与数字版本一起保存的标签。
  static constexpr const char* bucket_ver_tag = ":bucket_ver_tag";
  // 桶配置的修改时刻。
  static constexpr const char* mtime = ":mtime";
  // 按桶名续查的排他下界。
  static constexpr const char* min_marker = ":min_marker";
  // 预留的上界参数，当前列表语句没有绑定它。
  static constexpr const char* max_marker = ":max_marker";
};

// 对象行、目录列举和布局字段共用的占位符。
struct DBOpObjectPrepareInfo {
  // 按名查版本和按主键点查都使用此列。
  static constexpr const char* obj_name = ":obj_name";
  // 区分同名实例，SQLite 写入时将空值规范为 null 字符串。
  static constexpr const char* obj_instance = ":obj_instance";
  // 对象命名空间单独保存，未列入对象表主键。
  static constexpr const char* obj_ns  = ":obj_ns";
  // 独立访问策略列的编码值。
  static constexpr const char* acls = ":acls";
  // 随目录项保存的索引版本。
  static constexpr const char* index_ver = ":index_ver";
  // 目录项标签的绑定位置。
  static constexpr const char* tag = ":tag";
  // 版本与删除标记共用的位字段。
  static constexpr const char* flags = ":flags";
  // 对象版本代次，区别于列表排序号。
  static constexpr const char* versioned_epoch = ":versioned_epoch";
  // 删除逻辑据此识别主对象。
  static constexpr const char* obj_category = ":obj_category";
  // 列表可直接读取的实体标签。
  static constexpr const char* etag = ":etag";
  // 对象记录中的属主标识。
  static constexpr const char* owner = ":owner";
  // 与属主标识配套的展示名称。
  static constexpr const char* owner_display_name = ":owner_display_name";
  // 绑定目录中的存储类别。
  static constexpr const char* storage_class = ":storage_class";
  // 标记是否允许追加写入。
  static constexpr const char* appendable = ":appendable";
  // 目录中的内容类型列。
  static constexpr const char* content_type = ":content_type";
  // 对象索引哈希来源字段。
  static constexpr const char* index_hash_source = ":index_hash_source";
  // 对象正文总字节数。
  static constexpr const char* obj_size = ":obj_size";
  // 用于统计的计费字节数。
  static constexpr const char* accounted_size = ":accounted_size";
  // 对象与尾块时间列以及回收截止时间共用的参数名。
  static constexpr const char* mtime = ":mtime";
  // 对象状态中的代次字段。
  static constexpr const char* epoch = ":epoch";
  // 记录对象头的标签。
  static constexpr const char* obj_tag = ":obj_tag";
  // 标识尾部数据的标签。
  static constexpr const char* tail_tag = ":tail_tag";
  // 写操作携带的标签。
  static constexpr const char* write_tag = ":write_tag";
  // 标明标签是否为合成值。
  static constexpr const char* fake_tag = ":fake_tag";
  // 影子对象字段与独立的内部标识列分开绑定。
  static constexpr const char* shadow_obj = ":shadow_obj";
  // 指示对象状态是否携带数据。
  static constexpr const char* has_data = ":has_data";
  // 是否具有独立版本的标志。
  static constexpr const char* is_versioned = ":is_versioned";
  // 同名版本查询据此排序。
  static constexpr const char* version_num = ":version_num";
  // 对象状态中的放置组版本。
  static constexpr const char* pg_ver = ":pg_ver";
  // 来源区域的短标识。
  static constexpr const char* zone_short_id = ":zone_short_id";
  // 对象版本跟踪器的数字部分。
  static constexpr const char* obj_version = ":obj_version";
  // 与对象数字版本配套的标签。
  static constexpr const char* obj_version_tag = ":obj_version_tag";
  // 对象扩展属性整表编码值。
  static constexpr const char* obj_attrs = ":obj_attrs";
  // 清单头部长度，以字节计。
  static constexpr const char* head_size = ":head_size";
  // 清单头部容量上限，以字节计。
  static constexpr const char* max_head_size = ":max_head_size";
  // 对象行和尾块表共用的数据标识。
  static constexpr const char* obj_id = ":obj_id";
  // 布局引用的尾部实例名。
  static constexpr const char* tail_instance = ":tail_instance";
  // 头部放置策略名称。
  static constexpr const char* head_placement_rule_name = ":head_placement_rule_name";
  // 头部所用的存储类别。
  static constexpr const char* head_placement_storage_class  = ":head_placement_storage_class";
  // 尾块可选用独立放置策略。
  static constexpr const char* tail_placement_rule_name = ":tail_placement_rule_name";
  // 尾块放置策略的存储类别。
  static constexpr const char* tail_placement_storage_class  = ":tail_placement_storage_class";
  // 显式清单中按偏移组织的对象段。
  static constexpr const char* manifest_part_objs = ":manifest_part_objs";
  // 清单中的分段布局规则。
  static constexpr const char* manifest_part_rules = ":manifest_part_rules";
  // 单键改动也会重新绑定完整映射。
  static constexpr const char* omap = ":omap";
  // 标明是否属于分段上传。
  static constexpr const char* is_multipart = ":is_multipart";
  // 上传段描述清单的编码值。
  static constexpr const char* mp_parts = ":mp_parts";
  // 随元数据写入的头部正文。
  static constexpr const char* head_data = ":head_data";
  // 对象名分页的包含式下界。
  static constexpr const char* min_marker = ":min_marker";
  // 结束名字由外层过滤，当前查询不使用此占位符。
  static constexpr const char* max_marker = ":max_marker";
  // 绑定带通配符的对象名模式。
  static constexpr const char* prefix = ":prefix";
  /* Below used to update mp_parts obj name
   * from meta object to src object on completion */
  // 预留给上传完成后的目标对象名。
  static constexpr const char* new_obj_name = ":new_obj_name";
  // 目标对象的版本实例。
  static constexpr const char* new_obj_instance = ":new_obj_instance";
  // 目标键中的命名空间。
  static constexpr const char* new_obj_ns  = ":new_obj_ns";
};

// 数据表特有的占位符，对象身份复用对象组。
struct DBOpObjectDataPrepareInfo {
  // 段内数据块编号，参与数据表主键。
  static constexpr const char* part_num = ":part_num";
  // 数据块对应的对象字节偏移。
  static constexpr const char* offset = ":offset";
  // 尾块二进制内容。
  static constexpr const char* data = ":data";
  // 当前块有效字节数。
  static constexpr const char* size = ":size";
  // 区分同一对象内不同上传段的键。
  static constexpr const char* multipart_part_str = ":multipart_part_str";
};

// 生命周期任务表的检索与写入参数。
struct DBOpLCEntryPrepareInfo {
  // 任务所在的生命周期分片。
  static constexpr const char* index = ":index";
  // 分片内定位单个任务的桶键。
  static constexpr const char* bucket_name = ":bucket_name";
  // 开始时间为零时公共点查不交回任务。
  static constexpr const char* start_time = ":start_time";
  // 桶任务当前的执行状态。
  static constexpr const char* status = ":status";
  // 批量列举排除该起始桶键。
  static constexpr const char* min_marker = ":min_marker";
};

// 生命周期头表只保存每个分片的推进位置。
struct DBOpLCHeadPrepareInfo {
  // 分片头的唯一键。
  static constexpr const char* index = ":index";
  // 当前轮次的起始日期。
  static constexpr const char* start_date = ":start_date";
  // 下一轮续扫所需的位置标记。
  static constexpr const char* marker = ":marker";
};

// 汇集各组绑定名和选择语句模板的条件。
struct DBOpPrepareInfo {
  // 账户表条件和写入列名。
  DBOpAccountPrepareInfo account;
  // 用户参数也提供桶属主所用的占位符。
  DBOpUserPrepareInfo user;
  // 借用请求中的查询类型，生成语句时原字符串须仍有效。
  std::string_view query_str; // view into DBOpInfo::query_str
  // 提供桶名和桶配置参数。
  DBOpBucketPrepareInfo bucket;
  // 对象表与尾块表共享逻辑键参数。
  DBOpObjectPrepareInfo obj;
  // 仅尾块读写需要的数据列参数。
  DBOpObjectDataPrepareInfo obj_data;
  // 分片头进度绑定名。
  DBOpLCHeadPrepareInfo lc_head;
  // 分片内任务绑定名。
  DBOpLCEntryPrepareInfo lc_entry;
  // 各分页模板共用的行数限制。
  static constexpr const char* list_max_count = ":list_max_count";
};

// 预处理时把实际表名写入语句，行值仍保留为命名参数。
struct DBOpPrepareParams {
  /* Tables */
  // 账户模板使用的库级表。
  std::string account_table;
  // 用户模板使用的身份表。
  std::string user_table;
  // 桶模板与外键引用的目标表。
  std::string bucket_table;
  // 当前桶的对象行目标表。
  std::string object_table;

  /* Ops */
  // 按查询类型选模板并取各列的绑定名。
  DBOpPrepareInfo op;


  // 与当前对象表配对的正文表。
  std::string objectdata_table;
  // 当前桶版本序号触发器名称。
  std::string object_trigger;
  // 对象引用视图的预留名称。
  std::string object_view;
  // 配额模板使用的独立表。
  std::string quota_table;
  // 扫描进度所在的头表。
  std::string lc_head_table;
  // 分片任务所在的条目表。
  std::string lc_entry_table;
};

// 每个连接保存一组可复用的库级操作，具体执行器由后端构造。
struct DBOps {
  // SQLite 会构造账户写入操作，但公共分派没有对应分支。
  std::shared_ptr<class InsertAccountOp> InsertAccount;
  // 账户移除槽位同样未接入 getDBOp。
  std::shared_ptr<class RemoveAccountOp> RemoveAccount;
  // 账户点查执行器的存在不代表公共入口能找到它。
  std::shared_ptr<class GetAccountOp> GetAccount;
  // 用户创建与覆盖共用插入操作。
  std::shared_ptr<class InsertUserOp> InsertUser;
  // 以用户标识为删除条件。
  std::shared_ptr<class RemoveUserOp> RemoveUser;
  // 同一入口按检索字段选择用户查询。
  std::shared_ptr<class GetUserOp> GetUser;
  // 升序返回一页用户记录。
  std::shared_ptr<class ListUsersOp> ListUsers;
  // 创建桶时由后端一并准备单桶操作。
  std::shared_ptr<class InsertBucketOp> InsertBucket;
  // 按更新类型改写桶配置的不同列。
  std::shared_ptr<class UpdateBucketOp> UpdateBucket;
  // 按名字移除桶记录。
  std::shared_ptr<class RemoveBucketOp> RemoveBucket;
  // 点查桶时可重新登记其对象操作集。
  std::shared_ptr<class GetBucketOp> GetBucket;
  // 属主列表与后台全库扫描共用此入口。
  std::shared_ptr<class ListUserBucketsOp> ListUserBuckets;
  // 写入或替换桶级生命周期任务。
  std::shared_ptr<class InsertLCEntryOp> InsertLCEntry;
  // 移除分片中的指定桶任务。
  std::shared_ptr<class RemoveLCEntryOp> RemoveLCEntry;
  // 精确查询与续查共用同一执行器。
  std::shared_ptr<class GetLCEntryOp> GetLCEntry;
  // 分页扫描分片中的桶任务。
  std::shared_ptr<class ListLCEntriesOp> ListLCEntries;
  // 保存生命周期分片扫描位置。
  std::shared_ptr<class  InsertLCHeadOp> InsertLCHead;
  // 按分片键删除进度记录。
  std::shared_ptr<class RemoveLCHeadOp> RemoveLCHead;
  // 取回扫描游标和开始日期。
  std::shared_ptr<class GetLCHeadOp> GetLCHead;
};

// 一个桶的执行器集合，分别操作对象行与尾部数据行。
class ObjectOp {
  public:
    // 初始共享指针为空，由后端在注册时填充。
    ObjectOp() {};

    // 通过基类指针释放集合，单项操作仍可被执行方持有。
    virtual ~ObjectOp() {}

    // 写入可列举的对象行或删除标记。
    std::shared_ptr<class PutObjectOp> PutObject;
    // 移除具体实例的对象行，尾部另行回收。
    std::shared_ptr<class DeleteObjectOp> DeleteObject;
    // 按完整主键取对象状态和头部正文。
    std::shared_ptr<class GetObjectOp> GetObject;
    // 在既有对象行上更新指定列。
    std::shared_ptr<class UpdateObjectOp> UpdateObject;
    // 提供按名分组的目录候选。
    std::shared_ptr<class ListBucketObjectsOp> ListBucketObjects;
    // 提供单个名字的最新版本候选。
    std::shared_ptr<class ListVersionedObjectsOp> ListVersionedObjects;
    // 按数据标识和块键写入尾部。
    std::shared_ptr<class PutObjectDataOp> PutObjectData;
    // 删除对象行后刷新同批尾块的时间。
    std::shared_ptr<class UpdateObjectDataOp> UpdateObjectData;
    // 获取对象关联的一组有序数据行。
    std::shared_ptr<class GetObjectDataOp> GetObjectData;
    // 按内部标识直接删除对应数据。
    std::shared_ptr<class DeleteObjectDataOp> DeleteObjectData;
    // 后台按编码时间和对象行引用筛选待删尾块。
    std::shared_ptr<class DeleteStaleObjectDataOp> DeleteStaleObjectData;

    // 派生类负责构造上述操作，基类默认不填充。
    virtual int InitializeObjectOps(std::string db_name, const DoutPrefixProvider *dpp) { return 0; }
};

// 统一定义建表模板与后端执行步骤，具体语句由派生操作选择。
class DBOp {
  private:
    // 账户标识单独作为主键，同一库内租户字段不参与判重。
    static constexpr std::string_view CreateAccountTableQ =
      /* Corresponds to RGWAccountInfo
       *
       * AccountID is made Primary key.
       * If multiple tenants are stored in single .db handle, should
       * make both (AccountID, Tenant) as Primary Key.
       *
       * XXX:
       * - Quota stored as blob .. should be linked to quota table.
       */
      "CREATE TABLE IF NOT EXISTS '{}' (	\
      AccountID TEXT NOT NULL UNIQUE,		\
      Tenant TEXT ,		\
      AccountName TEXT , \
      Email TEXT ,	\
      Quota BLOB ,	\
      BucketQuota BLOB ,	\
      MaxUsers INTEGER ,	\
      MaxRoles INTEGER ,	\
      MaxGroups INTEGER ,	\
      MaxBuckets INTEGER ,	\
      MaxAccessKeys INTEGER ,	\
      PRIMARY KEY (AccountID) \n);";

    // 用户表按用户标识唯一，另存访问键检索列与完整属性。
    static constexpr std::string_view CreateUserTableQ =
      /* Corresponds to rgw::sal::User
       *
       * For now only UserID is made Primary key.
       * If multiple tenants are stored in single .db handle, should
       * make both (UserID, Tenant) as Primary Key.
       *
       * XXX:
       * - AccessKeys, SwiftKeys, Subusers (map<>) are stored as blob.
       *   To enable easy query, first accesskey is stored in separate fields
       *   AccessKeysID, AccessKeysSecret.
       *   In future, may be have separate table to store these keys and
       *   query on that table.
       * - Quota stored as blob .. should be linked to quota table.
       */
      "CREATE TABLE IF NOT EXISTS '{}' (	\
      UserID TEXT NOT NULL UNIQUE,		\
      Tenant TEXT ,		\
      NS TEXT ,		\
      DisplayName TEXT , \
      UserEmail TEXT ,	\
      AccessKeysID TEXT ,	\
      AccessKeysSecret TEXT ,	\
      AccessKeys BLOB ,	\
      SwiftKeys BLOB ,	\
      SubUsers BLOB ,		\
      Suspended INTEGER ,	\
      MaxBuckets INTEGER ,	\
      OpMask	INTEGER ,	\
      UserCaps BLOB ,		\
      Admin	INTEGER ,	\
      System INTEGER , 	\
      PlacementName TEXT , 	\
      PlacementStorageClass TEXT , 	\
      PlacementTags BLOB ,	\
      BucketQuota BLOB ,	\
      TempURLKeys BLOB ,	\
      UserQuota BLOB ,	\
      TYPE INTEGER ,		\
      MfaIDs BLOB ,	\
      AssumedRoleARN TEXT , \
      UserAttrs   BLOB,   \
      UserVersion   INTEGER,    \
      UserVersionTag TEXT,      \
      PRIMARY KEY (UserID) \n);";

    // 桶名在库内唯一，属主列要求非空，此模板未声明属主外键。
    static constexpr std::string_view CreateBucketTableQ =
      /* Corresponds to rgw::sal::Bucket
       *  
       *  For now only BucketName is made Primary key. Since buckets should
       *  be unique across users in rgw, OwnerID is not made part of primary key.
       *  However it is still referenced as foreign key
       *
       *  If multiple tenants are stored in single .db handle, should
       *  make both (BucketName, Tenant) as Primary Key. Also should
       *  reference (UserID, Tenant) as Foreign key.
       *
       * leaving below RADOS specific fields
       *   - rgw_data_placement_target explicit_placement (struct rgw_bucket)
       *   - rgw::BucketLayout layout (struct RGWBucketInfo)
       *   - const static uint32_t NUM_SHARDS_BLIND_BUCKET (struct RGWBucketInfo),
       *     should be '0' indicating no sharding.
       *   - cls_rgw_reshard_status reshard_status (struct RGWBucketInfo)
       *
       * XXX:
       *   - Quota stored as blob .. should be linked to quota table.
       *   - WebsiteConf stored as BLOB..if required, should be split
       *   - Storing bucket_version (struct RGWBucket), objv_tracker
       *     (struct RGWBucketInfo) separately. Are they same?
       *
       */
      "CREATE TABLE IF NOT EXISTS '{}' ( \
      BucketName TEXT NOT NULL UNIQUE , \
      Tenant TEXT,        \
      Marker TEXT,        \
      BucketID TEXT,      \
      Size   INTEGER,     \
      SizeRounded INTEGER,\
      CreationTime BLOB,  \
      Count  INTEGER,     \
      PlacementName TEXT , 	\
      PlacementStorageClass TEXT , 	\
      OwnerID TEXT NOT NULL, \
      Flags   INTEGER,       \
      Zonegroup TEXT,         \
      HasInstanceObj BOOLEAN, \
      Quota   BLOB,       \
      RequesterPays BOOLEAN,  \
      HasWebsite  BOOLEAN,    \
      WebsiteConf BLOB,   \
      SwiftVersioning BOOLEAN, \
      SwiftVerLocation TEXT,  \
      MdsearchConfig  BLOB,   \
      NewBucketInstanceID TEXT,\
      ObjectLock BLOB, \
      SyncPolicyInfoGroups BLOB, \
      BucketAttrs   BLOB,   \
      BucketVersion   INTEGER,    \
      BucketVersionTag TEXT,      \
      Mtime   BLOB,   \
      PRIMARY KEY (BucketName) \n);";

    // 插入后把该实例的排序号设为同名记录当前最大值加一。
    static constexpr std::string_view CreateObjectTableTriggerQ =
      "CREATE TRIGGER IF NOT EXISTS '{}' \
          AFTER INSERT ON '{}' \
       BEGIN \
          UPDATE '{}' \
          SET VersionNum = (SELECT COALESCE(max(VersionNum), 0) from '{}' where ObjName = new.ObjName) + 1 \
          where ObjName = new.ObjName and ObjInstance = new.ObjInstance; \
       END;";

    // 实际主键包含对象名、实例和桶名，头部正文与目录信息同处一行。
    static constexpr std::string_view CreateObjectTableQ =
      /* Corresponds to rgw::sal::Object
       *
       *  For now only BucketName, ObjName is made Primary key.
       *  If multiple tenants are stored in single .db handle, should
       *  include Tenant too in the Primary Key. Also should
       *  reference (BucketID, Tenant) as Foreign key.
       * 
       * referring to 
       * - rgw_bucket_dir_entry - following are added for now
       *   flags,
       *   versioned_epoch
       *   tag
       *   index_ver
       *   meta.category
       *   meta.etag
       *   meta.storageclass
       *   meta.appendable
       *   meta.content_type
       *   meta.owner
       *   meta.owner_display_name
       *
       * - RGWObjState. Below are omitted from that struct
       *    as they seem in-memory variables
       *    * is_atomic, has_atts, exists, prefetch_data, 
       * - RGWObjManifest
       *
       * Extra field added "IsMultipart" to flag multipart uploads,
       * HeadData to store first chunk data.
       */
      "CREATE TABLE IF NOT EXISTS '{}' ( \
      ObjName TEXT NOT NULL , \
      ObjInstance TEXT, \
      ObjNS TEXT, \
      BucketName TEXT NOT NULL , \
      ACLs    BLOB,   \
      IndexVer    INTEGER,    \
      Tag TEXT,   \
      Flags INTEGER, \
      VersionedEpoch INTEGER, \
      ObjCategory INTEGER,    \
      Etag   TEXT,    \
      Owner TEXT, \
      OwnerDisplayName TEXT,  \
      StorageClass    TEXT,   \
      Appendable  BOOL,   \
      ContentType TEXT,   \
      IndexHashSource TEXT, \
      ObjSize  INTEGER,   \
      AccountedSize INTEGER,  \
      Mtime   BLOB,   \
      Epoch  INTEGER, \
      ObjTag  BLOB,   \
      TailTag BLOB,   \
      WriteTag    TEXT,   \
      FakeTag BOOL,   \
      ShadowObj   TEXT,   \
      HasData  BOOL,  \
      IsVersioned BOOL,  \
      VersionNum  INTEGER, \
      PGVer   INTEGER, \
      ZoneShortID  INTEGER,  \
      ObjVersion   INTEGER,    \
      ObjVersionTag TEXT,      \
      ObjAttrs    BLOB,   \
      HeadSize    INTEGER,    \
      MaxHeadSize    INTEGER,    \
      ObjID      TEXT NOT NULL, \
      TailInstance  TEXT, \
      HeadPlacementRuleName   TEXT, \
      HeadPlacementRuleStorageClass TEXT, \
      TailPlacementRuleName   TEXT, \
      TailPlacementStorageClass TEXT, \
      ManifestPartObjs    BLOB,   \
      ManifestPartRules   BLOB,   \
      Omap    BLOB,   \
      IsMultipart     BOOL,   \
      MPPartsList    BLOB,   \
      HeadData  BLOB,   \
      PRIMARY KEY (ObjName, ObjInstance, BucketName), \
      FOREIGN KEY (BucketName) \
      REFERENCES '{}' (BucketName) ON DELETE CASCADE ON UPDATE CASCADE \n);";

    // 数据主键再加内部标识、上传段和块号，仅对桶声明外键，允许先写尾块。
    static constexpr std::string_view CreateObjectDataTableQ =
      /* Extra field 'MultipartPartStr' added which signifies multipart
       * <uploadid + partnum>. For regular object, it is '0.0'
       *
       *  - part: a collection of stripes that make a contiguous part of an
       object. A regular object will only have one part (although might have
       many stripes), a multipart object might have many parts. Each part
       has a fixed stripe size (ObjChunkSize), although the last stripe of a
       part might be smaller than that.
       */
      "CREATE TABLE IF NOT EXISTS '{}' ( \
      ObjName TEXT NOT NULL , \
      ObjInstance TEXT, \
      ObjNS TEXT, \
      BucketName TEXT NOT NULL , \
      ObjID      TEXT NOT NULL , \
      MultipartPartStr TEXT, \
      PartNum  INTEGER NOT NULL, \
      Offset   INTEGER, \
      Size 	 INTEGER, \
      Mtime  BLOB,       \
      Data     BLOB,             \
      PRIMARY KEY (ObjName, BucketName, ObjInstance, ObjID, MultipartPartStr, PartNum), \
      FOREIGN KEY (BucketName) \
      REFERENCES '{}' (BucketName) ON DELETE CASCADE ON UPDATE CASCADE \n);";

    // 关联视图描述仍被对象引用的数据，回收语句自行执行连接查询。
    static constexpr std::string_view CreateObjectViewQ =
      /* This query creates temporary view with entries from ObjectData table which have
       * corresponding head object (i.e, with same ObjName, ObjInstance, ObjNS, ObjID)
       * in the Object table.
       *
       * GC thread can use this view to delete stale entries from the ObjectData table which
       * do not exist in this view.
       *
       * XXX: This view is throwing ForeignKey mismatch error, mostly may be because all the keys
       * of objectdata table are not referenced here. So this view is not used atm.
       */
      "CREATE TEMP VIEW IF NOT EXISTS '{}' AS \
      SELECT s.ObjName, s.ObjInstance, s.ObjID from '{}' as s INNER JOIN '{}' USING \
      (ObjName, BucketName, ObjInstance, ObjID);";


    // 独立配额模板保存容量、对象数和阈值设置。
    static constexpr std::string_view CreateQuotaTableQ =
      "CREATE TABLE IF NOT EXISTS '{}' ( \
      QuotaID INTEGER PRIMARY KEY AUTOINCREMENT UNIQUE , \
      MaxSizeSoftThreshold INTEGER ,	\
      MaxObjsSoftThreshold INTEGER ,	\
      MaxSize	INTEGER ,		\
      MaxObjects INTEGER ,		\
      Enabled Boolean ,		\
      CheckOnRaw Boolean \n);";

    // 分片与桶名组成任务主键，允许同一分片包含多个任务。
    static constexpr std::string_view CreateLCEntryTableQ =
      "CREATE TABLE IF NOT EXISTS '{}' ( \
      LCIndex  TEXT NOT NULL , \
      BucketName TEXT NOT NULL , \
      StartTime  INTEGER , \
      Status     INTEGER , \
      PRIMARY KEY (LCIndex, BucketName) \n);";

    // 分片键唯一确定一条扫描进度。
    static constexpr std::string_view CreateLCHeadTableQ =
      "CREATE TABLE IF NOT EXISTS '{}' ( \
      LCIndex  TEXT NOT NULL , \
      Marker TEXT , \
      StartDate  INTEGER , \
      PRIMARY KEY (LCIndex) \n);";

    // 删除整张表时容许目标不存在。
    static constexpr std::string_view DropQ = "DROP TABLE IF EXISTS '{}'";
    static constexpr std::string_view ListAllQ = "SELECT  * from '{}'";

  public:
    // 基类构造不准备语句，具体后端可延迟到执行时。
    DBOp() {}
    // 经共享基类引用释放具体操作。
    virtual ~DBOp() {}
    // SQLite 复用同一执行器时串行准备、绑定、执行与重置，不跨操作加锁。
    std::mutex mtx; // to protect prepared stmt

    // 按类型生成建表或触发器语句，调用者另行交给后端执行。
    static std::string CreateTableSchema(std::string_view type,
                                         const DBOpParams *params) {
      // 账户资料使用当前库的账户表。
      if (!type.compare("Account"))
        return fmt::format(CreateAccountTableQ,
            params->account_table);
      // 用户身份存入库级用户表。
      if (!type.compare("User"))
        return fmt::format(CreateUserTableQ,
            params->user_table);
      // 桶表接收桶名与属主等字段，主键只有桶名。
      if (!type.compare("Bucket"))
        return fmt::format(CreateBucketTableQ,
            params->bucket_table,
            params->user_table);
      // 对象表以库级桶表为外键目标。
      if (!type.compare("Object"))
        return fmt::format(CreateObjectTableQ,
            params->object_table,
            params->bucket_table);
      // 触发器在同一张对象表上监听插入、读取同名最大序号并更新新行。
      if (!type.compare("ObjectTrigger"))
        return fmt::format(CreateObjectTableTriggerQ,
            params->object_trigger,
            params->object_table,
            params->object_table,
            params->object_table);
      // 尾块表直接引用桶，允许对象行稍后再写。
      if (!type.compare("ObjectData"))
        return fmt::format(CreateObjectDataTableQ,
            params->objectdata_table,
            params->bucket_table);
      // 此分支实际套用对象建表模板，没有使用上面的视图模板。
      if (!type.compare("ObjectView"))
        return fmt::format(CreateObjectTableQ,
            params->object_view,
            params->objectdata_table,
            params->object_table);
      // 独立配额表按库命名。
      if (!type.compare("Quota"))
        return fmt::format(CreateQuotaTableQ,
            params->quota_table);
      // 生命周期头按分片记录续扫进度。
      if (!type.compare("LCHead"))
        return fmt::format(CreateLCHeadTableQ,
            params->lc_head_table);
      // 生命周期任务以分片和桶名联合定位。
      if (!type.compare("LCEntry"))
        return fmt::format(CreateLCEntryTableQ,
            params->lc_entry_table,
            params->bucket_table);

      // 未识别的类型触发中止，不能将任意业务字符串直接传入。
      ceph_abort_msgf("incorrect table type %.*s", type.size(), type.data());
    }

    // 生成整表移除语句，区别于按键删除记录。
    static std::string DeleteTableSchema(std::string_view table) {
      return fmt::format(DropQ, table);
    }
    static std::string ListTableSchema(std::string_view table) {
      return fmt::format(ListAllQ, table);
    }

    // 由后端为当前操作准备可复用语句。
    virtual int Prepare(const DoutPrefixProvider *dpp, DBOpParams *params) { return 0; }
    // 将本次请求的具体值绑定到命名参数。
    virtual int Bind(const DoutPrefixProvider *dpp, DBOpParams *params) { return 0; }
    // 分派入口调用此方法，基类默认返回成功且不访问数据库。
    virtual int Execute(const DoutPrefixProvider *dpp, DBOpParams *params) { return 0; }
};

// 定义按账户主键替换完整资料的语句。
class InsertAccountOp : virtual public DBOp {
  private:
    static constexpr std::string_view Query = "INSERT OR REPLACE INTO '{}'	\
                          (AccountID, Tenant, AccountName, Email, \
                           Quota, BucketQuota, MaxUsers, MaxRoles, MaxGroups, \
                           MaxBuckets, MaxAccessKeys) \
                          VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {});";

  public:
    virtual ~InsertAccountOp() {}

    // 将账户标识、配额与各类数量限制按列序配对。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.account_table,
          params.op.account.account_id, params.op.account.tenant,
          params.op.account.account_name, params.op.account.email,
          params.op.account.quota, params.op.account.bucket_quota,
          params.op.account.max_users, params.op.account.max_roles,
          params.op.account.max_groups, params.op.account.max_buckets,
          params.op.account.max_access_keys);
    }
};

// 账户删除只按标识过滤。
class RemoveAccountOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where AccountID = {}";

  public:
    virtual ~RemoveAccountOp() {}

    // 使用当前库的账户表和账户主键占位符。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.account_table,
          params.op.account.account_id);
    }
};

// 多种检索方式返回相同列序，便于共用行解码逻辑。
class GetAccountOp: virtual public DBOp {
  private:
    // 默认条件为账户主键。
    static constexpr std::string_view Query = "SELECT \
                          AccountID, Tenant, AccountName, Email, \
                          Quota, BucketQuota, MaxUsers, MaxRoles, MaxGroups, \
                          MaxBuckets, MaxAccessKeys from '{}' where AccountID = {}";

    // 名称匹配没有附带租户条件。
    static constexpr std::string_view QueryByName = "SELECT \
                          AccountID, Tenant, AccountName, Email, \
                          Quota, BucketQuota, MaxUsers, MaxRoles, MaxGroups, \
                          MaxBuckets, MaxAccessKeys from '{}' where AccountName = {}";

    // 邮箱模式改用邮箱等值条件。
    static constexpr std::string_view QueryByEmail = "SELECT \
                          AccountID, Tenant, AccountName, Email, \
                          Quota, BucketQuota, MaxUsers, MaxRoles, MaxGroups, \
                          MaxBuckets, MaxAccessKeys from '{}' where Email = {}";

  public:
    virtual ~GetAccountOp() {}

    // 根据请求的查询类型决定绑定哪一个账户字段。
    static std::string Schema(DBOpPrepareParams &params) {
      // 名称查询直接匹配账户名。
      if (params.op.query_str == "name") {
        return fmt::format(QueryByName, params.account_table,
            params.op.account.account_name);
      } else if (params.op.query_str == "email") {
        // 邮箱查询绑定邮箱列。
        return fmt::format(QueryByEmail, params.account_table,
            params.op.account.email);
      } else {
        // 其他模式落到按标识查询。
        return fmt::format(Query, params.account_table,
            params.op.account.account_id);
      }
    }
};

// 用户写入以主键冲突时替换整行为语义。
class InsertUserOp : virtual public DBOp {
  private:
    /* For existing entires, -
     * (1) INSERT or REPLACE - it will delete previous entry and then
     * inserts new one. Since it deletes previous entries, it will
     * trigger all foreign key cascade deletes or other triggers.
     * (2) INSERT or UPDATE - this will set NULL values to unassigned
     * fields.
     * more info: https://code-examples.net/en/q/377728
     *
     * For now using INSERT or REPLACE. If required of updating existing
     * record, will use another query.
     */
    // 写入列同时包含可检索的单个访问键和编码后的键集合。
    static constexpr std::string_view Query = "INSERT OR REPLACE INTO '{}'	\
                          (UserID, Tenant, NS, DisplayName, UserEmail, \
                           AccessKeysID, AccessKeysSecret, AccessKeys, SwiftKeys,\
                           SubUsers, Suspended, MaxBuckets, OpMask, UserCaps, Admin, \
                           System, PlacementName, PlacementStorageClass, PlacementTags, \
                           BucketQuota, TempURLKeys, UserQuota, Type, MfaIDs, \
                           UserAttrs, UserVersion, UserVersionTag) \
                          VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, \
                              {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {});";

  public:
    virtual ~InsertUserOp() {}

    // 依次配对身份、权限、配额、属性和版本参数。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.user_table,
          params.op.user.user_id, params.op.user.tenant, params.op.user.ns,
          params.op.user.display_name, params.op.user.user_email,
          params.op.user.access_keys_id, params.op.user.access_keys_secret,
          params.op.user.access_keys, params.op.user.swift_keys,
          params.op.user.subusers, params.op.user.suspended,
          params.op.user.max_buckets, params.op.user.op_mask,
          params.op.user.user_caps, params.op.user.admin, params.op.user.system,
          params.op.user.placement_name, params.op.user.placement_storage_class,
          params.op.user.placement_tags, params.op.user.bucket_quota,
          params.op.user.temp_url_keys, params.op.user.user_quota,
          params.op.user.type, params.op.user.mfa_ids,
          params.op.user.user_attrs, params.op.user.user_ver,
          params.op.user.user_ver_tag);
    }

};

// 删除条件中没有旧版本号，预读比较在公共层完成。
class RemoveUserOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where UserID = {}";

  public:
    virtual ~RemoveUserOp() {}

    // 仅将用户主键作为删除条件。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.user_table,
          params.op.user.user_id);
    }
};

// 用户检索通过不同条件返回同一布局的完整记录。
class GetUserOp: virtual public DBOp {
  private:
    /* If below query columns are updated, make sure to update the indexes
     * in list_user() cbk in sqliteDB.cc */
    // 缺省模板比较用户标识，未使用显示名。
    static constexpr std::string_view Query = "SELECT \
                          UserID, Tenant, NS, DisplayName, UserEmail, \
                          AccessKeysID, AccessKeysSecret, AccessKeys, SwiftKeys,\
                          SubUsers, Suspended, MaxBuckets, OpMask, UserCaps, Admin, \
                          System, PlacementName, PlacementStorageClass, PlacementTags, \
                          BucketQuota, TempURLKeys, UserQuota, Type, MfaIDs, AssumedRoleARN, \
                          UserAttrs, UserVersion, UserVersionTag from '{}' where UserID = {}";

    // 邮箱查询直接比较单独保存的邮箱列。
    static constexpr std::string_view QueryByEmail = "SELECT \
                                 UserID, Tenant, NS, DisplayName, UserEmail, \
                                 AccessKeysID, AccessKeysSecret, AccessKeys, SwiftKeys,\
                                 SubUsers, Suspended, MaxBuckets, OpMask, UserCaps, Admin, \
                                 System, PlacementName, PlacementStorageClass, PlacementTags, \
                                 BucketQuota, TempURLKeys, UserQuota, Type, MfaIDs, AssumedRoleARN, \
                                 UserAttrs, UserVersion, UserVersionTag from '{}' where UserEmail = {}";

    // 访问键查询只匹配独立的标识列。
    static constexpr std::string_view QueryByAccessKeys = "SELECT \
                                      UserID, Tenant, NS, DisplayName, UserEmail, \
                                      AccessKeysID, AccessKeysSecret, AccessKeys, SwiftKeys,\
                                      SubUsers, Suspended, MaxBuckets, OpMask, UserCaps, Admin, \
                                      System, PlacementName, PlacementStorageClass, PlacementTags, \
                                      BucketQuota, TempURLKeys, UserQuota, Type, MfaIDs, AssumedRoleARN, \
                                      UserAttrs, UserVersion, UserVersionTag from '{}' where AccessKeysID = {}";

    // 显式指定用户标识时也按主键查找。
    static constexpr std::string_view QueryByUserID = "SELECT \
                                  UserID, Tenant, NS, DisplayName, UserEmail, \
                                  AccessKeysID, AccessKeysSecret, AccessKeys, SwiftKeys,\
                                  SubUsers, Suspended, MaxBuckets, OpMask, UserCaps, Admin, \
                                  System, PlacementName, PlacementStorageClass, PlacementTags, \
                                  BucketQuota, TempURLKeys, UserQuota, Type, MfaIDs, AssumedRoleARN, \
                                  UserAttrs, UserVersion, UserVersionTag \
                                  from '{}' where UserID = {}";

  public:
    virtual ~GetUserOp() {}

    // 选择与检索类型相应的条件和绑定名。
    static std::string Schema(DBOpPrepareParams &params) {
      // 邮箱模式使用输入资料中的邮箱字段。
      if (params.op.query_str == "email") {
        return fmt::format(QueryByEmail, params.user_table,
            params.op.user.user_email);
      } else if (params.op.query_str == "access_key") {
        // 访问键模式无需匹配整个编码集合。
        return fmt::format(QueryByAccessKeys,
            params.user_table,
            params.op.user.access_keys_id);
      } else if (params.op.query_str == "user_id") {
        // 标识模式使用用户主键占位符。
        return fmt::format(QueryByUserID,
            params.user_table,
            params.op.user.user_id);
      } else {
        // 包括 username 在内的其余模式走默认标识查询。
        return fmt::format(Query, params.user_table,
            params.op.user.user_id);
      }
    }
};


// 用户列表按标识升序，包含与起始标记相同的行。
class ListUsersOp: virtual public DBOp {
    static constexpr std::string_view Query = "SELECT \
                          UserID, Tenant, NS, DisplayName, UserEmail, \
                          AccessKeysID, AccessKeysSecret, AccessKeys, SwiftKeys,\
                          SubUsers, Suspended, MaxBuckets, OpMask, UserCaps, Admin, \
                          System, PlacementName, PlacementStorageClass, PlacementTags, \
                          BucketQuota, TempURLKeys, UserQuota, Type, MfaIDs, AssumedRoleARN, \
                          UserAttrs, UserVersion, UserVersionTag from '{}' where \
                          UserID >= {} ORDER BY UserID ASC LIMIT {} ";

  public:
    virtual ~ListUsersOp() {}

    // 用用户标识绑定下界，用请求条数限制结果。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
        params.user_table,
        params.op.user.user_id,
        params.op.list_max_count);
    }
};

// 按桶名插入或替换配置、统计值和扩展属性。
class InsertBucketOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "INSERT OR REPLACE INTO '{}' \
      (BucketName, Tenant, Marker, BucketID, Size, SizeRounded, CreationTime, \
       Count, PlacementName, PlacementStorageClass, OwnerID, Flags, Zonegroup, \
       HasInstanceObj, Quota, RequesterPays, HasWebsite, WebsiteConf, \
       SwiftVersioning, SwiftVerLocation, \
       MdsearchConfig, NewBucketInstanceID, ObjectLock, \
       SyncPolicyInfoGroups, BucketAttrs, BucketVersion, BucketVersionTag, Mtime) \
      VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, \
          {}, {}, {}, {}, {}, {}, {}, {}, {}, \
          {}, {}, {}, {}, {}, {}, {}, {}, {}, {})";

  public:
    virtual ~InsertBucketOp() {}

    // 为新桶同时提供版本号、标签和修改时间。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.bucket_table,
          params.op.bucket.bucket_name, params.op.bucket.tenant,
          params.op.bucket.marker, params.op.bucket.bucket_id,
          params.op.bucket.size, params.op.bucket.size_rounded,
          params.op.bucket.creation_time, params.op.bucket.count,
          params.op.bucket.placement_name, params.op.bucket.placement_storage_class,
          // 属主列复用用户标识的参数名。
          params.op.user.user_id,
          params.op.bucket.flags, params.op.bucket.zonegroup, params.op.bucket.has_instance_obj,
          params.op.bucket.quota, params.op.bucket.requester_pays, params.op.bucket.has_website,
          params.op.bucket.website_conf, params.op.bucket.swift_versioning,
          params.op.bucket.swift_ver_location, params.op.bucket.mdsearch_config,
          params.op.bucket.new_bucket_instance_id, params.op.bucket.obj_lock,
          params.op.bucket.sync_policy_info_groups, params.op.bucket.bucket_attrs,
          params.op.bucket.bucket_ver, params.op.bucket.bucket_ver_tag,
          params.op.bucket.mtime);
    }
};

// 桶更新按模式限定修改列，三种语句都只按桶名定位。
class UpdateBucketOp: virtual public DBOp {
  private:
    // Updates Info, Mtime, Version
    // 完整配置更新还写入计数、属性及版本号。
    static constexpr std::string_view InfoQuery =
      "UPDATE '{}' SET Tenant = {}, Marker = {}, BucketID = {}, CreationTime = {}, \
      Count = {}, PlacementName = {}, PlacementStorageClass = {}, OwnerID = {}, Flags = {}, \
      Zonegroup = {}, HasInstanceObj = {}, Quota = {}, RequesterPays = {}, HasWebsite = {}, \
      WebsiteConf = {}, SwiftVersioning = {}, SwiftVerLocation = {}, MdsearchConfig = {}, \
      NewBucketInstanceID = {}, ObjectLock = {}, SyncPolicyInfoGroups = {}, \
      BucketAttrs = {}, BucketVersion = {}, Mtime = {} WHERE BucketName = {}";
    // Updates Attrs, OwnerID, Mtime, Version
    // 属性更新也会重写属主列，调用者需补齐原属主。
    static constexpr std::string_view AttrsQuery =
      "UPDATE '{}' SET OwnerID = {}, BucketAttrs = {}, Mtime = {}, BucketVersion = {} \
      WHERE BucketName = {}";
    // Updates OwnerID, CreationTime, Mtime, Version
    // 转移属主还会改变创建时间。
    static constexpr std::string_view OwnerQuery =
      "UPDATE '{}' SET OwnerID = {}, CreationTime = {}, BucketAttrs = {}, Mtime = {}, BucketVersion = {} WHERE BucketName = {}";

  public:
    virtual ~UpdateBucketOp() {}

    // 同一更新入口按请求范围生成不同的预处理语句。
    static std::string Schema(DBOpPrepareParams &params) {
      // 配置模式从请求提取完整桶配置。
      if (params.op.query_str == "info") {
        return fmt::format(InfoQuery, params.bucket_table,
            params.op.bucket.tenant, params.op.bucket.marker, params.op.bucket.bucket_id,
            params.op.bucket.creation_time, params.op.bucket.count,
            params.op.bucket.placement_name, params.op.bucket.placement_storage_class,
            params.op.user.user_id,
            params.op.bucket.flags, params.op.bucket.zonegroup, params.op.bucket.has_instance_obj,
            params.op.bucket.quota, params.op.bucket.requester_pays, params.op.bucket.has_website,
            params.op.bucket.website_conf, params.op.bucket.swift_versioning,
            params.op.bucket.swift_ver_location, params.op.bucket.mdsearch_config,
            params.op.bucket.new_bucket_instance_id, params.op.bucket.obj_lock,
            params.op.bucket.sync_policy_info_groups,
            params.op.bucket.bucket_attrs,
            params.op.bucket.bucket_ver, params.op.bucket.mtime,
            params.op.bucket.bucket_name);
      }
      // 属性模式保留未列出的放置和配额等配置。
      if (params.op.query_str == "attrs") {
        return fmt::format(AttrsQuery, params.bucket_table,
            params.op.user.user_id, params.op.bucket.bucket_attrs,
            params.op.bucket.mtime,
            params.op.bucket.bucket_ver, params.op.bucket.bucket_name);
      }
      // 属主模式额外绑定创建时间。
      if (params.op.query_str == "owner") {
        return fmt::format(OwnerQuery, params.bucket_table,
            params.op.user.user_id, params.op.bucket.creation_time,
            params.op.bucket.bucket_attrs,
            params.op.bucket.mtime,
            params.op.bucket.bucket_ver, params.op.bucket.bucket_name);
      }
      // 不支持的模式不给出可执行语句。
      return "";
    }
};

// 删除桶行时只匹配桶名，模板没有检查是否为空桶。
class RemoveBucketOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where BucketName = {}";

  public:
    virtual ~RemoveBucketOp() {}

    // 将桶名绑定到库级桶表的删除条件。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.bucket_table,
          params.op.bucket.bucket_name);
    }
};

// 单桶查询同时取回配置、统计和读改写所需版本。
class GetBucketOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query = "SELECT  \
                          BucketName, Tenant, Marker, BucketID, Size, SizeRounded, CreationTime, \
                          Count, PlacementName, PlacementStorageClass, OwnerID, Flags, Zonegroup, \
                          HasInstanceObj, Quota, RequesterPays, HasWebsite, WebsiteConf, \
                          SwiftVersioning, SwiftVerLocation, \
                          MdsearchConfig, NewBucketInstanceID, ObjectLock, \
                          SyncPolicyInfoGroups, BucketAttrs, BucketVersion, BucketVersionTag, Mtime \
                          from '{}' where BucketName = {}";

  public:
    virtual ~GetBucketOp() {}

    // 按桶名定位，不依赖调用者预先知道实例标识。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.bucket_table,
          params.op.bucket.bucket_name);
    }
};

// 桶列表按名字升序，续查从上次桶名之后开始。
class ListUserBucketsOp: virtual public DBOp {
  private:
    // once we have stats also stored, may have to update this query to join
    // these two tables.
    // 按属主过滤时同时限制桶名下界和条数。
    static constexpr std::string_view Query = "SELECT  \
                          BucketName, Tenant, Marker, BucketID, Size, SizeRounded, CreationTime, \
                          Count, PlacementName, PlacementStorageClass, OwnerID, Flags, Zonegroup, \
                          HasInstanceObj, Quota, RequesterPays, HasWebsite, WebsiteConf, \
                          SwiftVersioning, SwiftVerLocation, \
                          MdsearchConfig, NewBucketInstanceID, ObjectLock, \
                          SyncPolicyInfoGroups, BucketAttrs, BucketVersion, BucketVersionTag, Mtime \
                          FROM '{}' WHERE OwnerID = {} AND BucketName > {} ORDER BY BucketName ASC LIMIT {}";

    /* BucketNames are unique across users. Hence userid/OwnerID is not used as
     * marker or for ordering here in the below query 
     */
    // 全库扫描去掉属主条件，仍使用排他桶名下界。
    static constexpr std::string_view AllQuery = "SELECT  \
                          BucketName, Tenant, Marker, BucketID, Size, SizeRounded, CreationTime, \
                          Count, PlacementName, PlacementStorageClass, OwnerID, Flags, Zonegroup, \
                          HasInstanceObj, Quota, RequesterPays, HasWebsite, WebsiteConf, \
                          SwiftVersioning, SwiftVerLocation, \
                          MdsearchConfig, NewBucketInstanceID, ObjectLock, \
                          SyncPolicyInfoGroups, BucketAttrs, BucketVersion, BucketVersionTag, Mtime \
                          FROM '{}' WHERE BucketName > {} ORDER BY BucketName ASC LIMIT {}";

  public:
    virtual ~ListUserBucketsOp() {}

    // 根据扫描范围决定是否需要绑定属主。
    static std::string Schema(DBOpPrepareParams &params) {
      // 后台回收选择全库模式，只传起点和上限。
      if (params.op.query_str == "all") {
        return fmt::format(AllQuery, params.bucket_table,
          params.op.bucket.min_marker,
          params.op.list_max_count);
      } else {
        // 普通用户列表还需传入属主标识。
        return fmt::format(Query, params.bucket_table,
          params.op.user.user_id, params.op.bucket.min_marker,
          params.op.list_max_count);
      }
    }
};

// 普通写完成和创建删除标记共用对象行插入入口。
class PutObjectOp: virtual public DBOp {
  private:
    // 同桶同名同实例时整行替换，头部与 ObjID 一并写入，未比较旧 ETag。
    static constexpr std::string_view Query =
      "INSERT OR REPLACE INTO '{}' \
      (ObjName, ObjInstance, ObjNS, BucketName, ACLs, IndexVer, Tag, \
       Flags, VersionedEpoch, ObjCategory, Etag, Owner, OwnerDisplayName, \
       StorageClass, Appendable, ContentType, IndexHashSource, ObjSize, \
       AccountedSize, Mtime, Epoch, ObjTag, TailTag, WriteTag, FakeTag, \
       ShadowObj, HasData, IsVersioned, VersionNum, PGVer, ZoneShortID, \
       ObjVersion, ObjVersionTag, ObjAttrs, HeadSize, MaxHeadSize, \
       ObjID, TailInstance, HeadPlacementRuleName, HeadPlacementRuleStorageClass, \
       TailPlacementRuleName, TailPlacementStorageClass, \
       ManifestPartObjs, ManifestPartRules, Omap, IsMultipart, MPPartsList, \
       HeadData)     \
      VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, \
          {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, \
          {}, {}, {}, \
          {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})";

  public:
    virtual ~PutObjectOp() {}

    // 按列序生成对象表写入语句，正文尾块不在这条语句中。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.object_table, params.op.obj.obj_name,
          params.op.obj.obj_instance, params.op.obj.obj_ns,
          params.op.bucket.bucket_name, params.op.obj.acls, params.op.obj.index_ver,
          params.op.obj.tag, params.op.obj.flags, params.op.obj.versioned_epoch,
          params.op.obj.obj_category, params.op.obj.etag, params.op.obj.owner,
          params.op.obj.owner_display_name, params.op.obj.storage_class,
          params.op.obj.appendable, params.op.obj.content_type,
          params.op.obj.index_hash_source, params.op.obj.obj_size,
          params.op.obj.accounted_size, params.op.obj.mtime,
          params.op.obj.epoch, params.op.obj.obj_tag, params.op.obj.tail_tag,
          params.op.obj.write_tag, params.op.obj.fake_tag, params.op.obj.shadow_obj,
          params.op.obj.has_data, params.op.obj.is_versioned,
          params.op.obj.version_num,
          params.op.obj.pg_ver, params.op.obj.zone_short_id,
          params.op.obj.obj_version, params.op.obj.obj_version_tag,
          params.op.obj.obj_attrs, params.op.obj.head_size,
          // 内部标识把本行与此前写好的那批尾块联系起来。
          params.op.obj.max_head_size, params.op.obj.obj_id,
          params.op.obj.tail_instance,
          params.op.obj.head_placement_rule_name,
          params.op.obj.head_placement_storage_class,
          params.op.obj.tail_placement_rule_name,
          params.op.obj.tail_placement_storage_class,
          params.op.obj.manifest_part_objs,
          params.op.obj.manifest_part_rules, params.op.obj.omap,
          params.op.obj.is_multipart, params.op.obj.mp_parts,
          // 内联头部放在最后一列，与读取时的列序一致。
          params.op.obj.head_data);
    }
};

// 精确删除一个对象实例，语句不触及独立数据表。
class DeleteObjectOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where BucketName = {} and ObjName = {} and ObjInstance = {}";

  public:
    virtual ~DeleteObjectOp() {}

    // 桶、名字和实例必须同时匹配。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.object_table,
          params.op.bucket.bucket_name,
          params.op.obj.obj_name,
          params.op.obj.obj_instance);
    }
};

// 点查返回完整对象行，包含内联正文和尾块关联标识。
class GetObjectOp: virtual public DBOp {
  private:
    // 条件不按版本号排序，调用前需要确定实例。
    static constexpr std::string_view Query =
      "SELECT  \
      ObjName, ObjInstance, ObjNS, BucketName, ACLs, IndexVer, Tag, \
      Flags, VersionedEpoch, ObjCategory, Etag, Owner, OwnerDisplayName, \
      StorageClass, Appendable, ContentType, IndexHashSource, ObjSize, \
      AccountedSize, Mtime, Epoch, ObjTag, TailTag, WriteTag, FakeTag, \
      ShadowObj, HasData, IsVersioned, VersionNum, PGVer, ZoneShortID, \
      ObjVersion, ObjVersionTag, ObjAttrs, HeadSize, MaxHeadSize, \
      ObjID, TailInstance, HeadPlacementRuleName, HeadPlacementRuleStorageClass, \
      TailPlacementRuleName, TailPlacementStorageClass, \
      ManifestPartObjs, ManifestPartRules, Omap, IsMultipart, MPPartsList, \
      HeadData from '{}' \
      where BucketName = {} and ObjName = {} and ObjInstance = {}";

  public:
    virtual ~GetObjectOp() {}

    // 将选定实例连同桶名和对象名绑定到查询。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.object_table,
          params.op.bucket.bucket_name,
          params.op.obj.obj_name,
          params.op.obj.obj_instance);
    }
};

// 名字列举直接读取对象表，先返回版本候选再由上层过滤。
class ListBucketObjectsOp: virtual public DBOp {
  private:
    // once we have stats also stored, may have to update this query to join
    // these two tables.
    // 下界含起始名，同名按版本号降序，行数限制先于删除标记过滤。
    static constexpr std::string_view Query =
      "SELECT  \
      ObjName, ObjInstance, ObjNS, BucketName, ACLs, IndexVer, Tag, \
      Flags, VersionedEpoch, ObjCategory, Etag, Owner, OwnerDisplayName, \
      StorageClass, Appendable, ContentType, IndexHashSource, ObjSize, \
      AccountedSize, Mtime, Epoch, ObjTag, TailTag, WriteTag, FakeTag, \
      ShadowObj, HasData, IsVersioned, VersionNum, PGVer, ZoneShortID, \
      ObjVersion, ObjVersionTag, ObjAttrs, HeadSize, MaxHeadSize, \
      ObjID, TailInstance, HeadPlacementRuleName, HeadPlacementRuleStorageClass, \
      TailPlacementRuleName, TailPlacementStorageClass, \
      ManifestPartObjs, ManifestPartRules, Omap, IsMultipart, MPPartsList, HeadData from '{}' \
      where BucketName = {} and ObjName >= {} and ObjName LIKE {} ORDER BY ObjName ASC, VersionNum DESC LIMIT {}";
  public:
    virtual ~ListBucketObjectsOp() {}

    // 只绑定名字下界、前缀模式和行数，分隔符与结束名在外层处理。
    static std::string Schema(DBOpPrepareParams &params) {
      /* XXX: Include obj_id, delim */
      return fmt::format(Query,
          params.object_table,
          params.op.bucket.bucket_name,
          params.op.obj.min_marker,
          params.op.obj.prefix,
          params.op.list_max_count);
    }
};

// 单名查版本一次最多请求二十行。
#define MAX_VERSIONED_OBJECTS 20
// 为未指定实例的读取和删除提供同名版本序列。
class ListVersionedObjectsOp: virtual public DBOp {
  private:
    // once we have stats also stored, may have to update this query to join
    // these two tables.
    // 排序后首行可能是删除标记，查询本身不将其剔除。
    static constexpr std::string_view Query =
      "SELECT  \
      ObjName, ObjInstance, ObjNS, BucketName, ACLs, IndexVer, Tag, \
      Flags, VersionedEpoch, ObjCategory, Etag, Owner, OwnerDisplayName, \
      StorageClass, Appendable, ContentType, IndexHashSource, ObjSize, \
      AccountedSize, Mtime, Epoch, ObjTag, TailTag, WriteTag, FakeTag, \
      ShadowObj, HasData, IsVersioned, VersionNum, PGVer, ZoneShortID, \
      ObjVersion, ObjVersionTag, ObjAttrs, HeadSize, MaxHeadSize, \
      ObjID, TailInstance, HeadPlacementRuleName, HeadPlacementRuleStorageClass, \
      TailPlacementRuleName, TailPlacementStorageClass, \
      ManifestPartObjs, ManifestPartRules, Omap, IsMultipart, MPPartsList, \
      HeadData from '{}' \
      where BucketName = {} and ObjName = {} ORDER BY VersionNum DESC LIMIT {}";
  public:
    virtual ~ListVersionedObjectsOp() {}

    // 限定桶名和对象名，不用实例过滤历史版本。
    static std::string Schema(DBOpPrepareParams &params) {
      /* XXX: Include obj_id, delim */
      return fmt::format(Query,
          params.object_table,
          params.op.bucket.bucket_name,
          params.op.obj.obj_name,
          params.op.list_max_count);
    }
};

// 对已有对象行执行局部更新或整组元数据更新。
class UpdateObjectOp: virtual public DBOp {
  private:
    // Updates Omap
    // 单键修改实际覆盖整列键值映射。
    static constexpr std::string_view OmapQuery =
      "UPDATE '{}' SET Omap = {}, Mtime = {} \
      where BucketName = {} and ObjName = {} and ObjInstance = {}";
    // 属性更新会重写时间列，调用者可传回原时间。
    static constexpr std::string_view AttrsQuery =
      "UPDATE '{}' SET ObjAttrs = {}, Mtime = {}  \
      where BucketName = {} and ObjName = {} and ObjInstance = {}";
    // 分段上传追加后写回完整段清单。
    static constexpr std::string_view MPQuery =
      "UPDATE '{}' SET MPPartsList = {}, Mtime = {}  \
      where BucketName = {} and ObjName = {} and ObjInstance = {}";
    // 完整模式会重写头部与布局字段，转换前需读出原行。
    static constexpr std::string_view MetaQuery =
      "UPDATE '{}' SET \
       ObjNS = {}, ACLs = {}, IndexVer = {}, Tag = {}, Flags = {}, VersionedEpoch = {}, \
       ObjCategory = {}, Etag = {}, Owner = {}, OwnerDisplayName = {}, \
       StorageClass = {}, Appendable = {}, ContentType = {}, \
       IndexHashSource = {}, ObjSize = {}, AccountedSize = {}, Mtime = {}, \
       Epoch = {}, ObjTag = {}, TailTag = {}, WriteTag = {}, FakeTag = {}, \
       ShadowObj = {}, HasData = {}, IsVersioned = {}, VersionNum = {}, PGVer = {}, \
       ZoneShortID = {}, ObjVersion = {}, ObjVersionTag = {}, ObjAttrs = {}, \
       HeadSize = {}, MaxHeadSize = {}, ObjID = {}, TailInstance = {}, \
       HeadPlacementRuleName = {}, HeadPlacementRuleStorageClass = {}, \
       TailPlacementRuleName = {}, TailPlacementStorageClass = {}, \
       ManifestPartObjs = {}, ManifestPartRules = {}, Omap = {}, \
       IsMultipart = {}, MPPartsList = {}, HeadData = {} \
       WHERE ObjName = {} and ObjInstance = {} and BucketName = {}";

  public:
    virtual ~UpdateObjectOp() {}

    // 各模式使用相同对象主键，更新范围由请求类型决定。
    static std::string Schema(DBOpPrepareParams &params) {
      // 键值模式只重写映射和时间。
      if (params.op.query_str == "omap") {
        return fmt::format(OmapQuery,
            params.object_table, params.op.obj.omap,
            params.op.obj.mtime,
            params.op.bucket.bucket_name,
            params.op.obj.obj_name,
            params.op.obj.obj_instance);
      }
      // 属性模式不会替换内联正文。
      if (params.op.query_str == "attrs") {
        return fmt::format(AttrsQuery,
            params.object_table, params.op.obj.obj_attrs,
            params.op.obj.mtime,
            params.op.bucket.bucket_name,
            params.op.obj.obj_name,
            params.op.obj.obj_instance);
      }
      // 上传段模式提交清单和时间，不直接写段正文。
      if (params.op.query_str == "mp") {
        return fmt::format(MPQuery,
            params.object_table, params.op.obj.mp_parts,
            params.op.obj.mtime,
            params.op.bucket.bucket_name,
            params.op.obj.obj_name,
            params.op.obj.obj_instance);
      }
      // 元数据模式保留主键作筛选条件，将其余列逐一配对。
      if (params.op.query_str == "meta") {
        return fmt::format(MetaQuery,
          params.object_table,
          params.op.obj.obj_ns, params.op.obj.acls, params.op.obj.index_ver,
          params.op.obj.tag, params.op.obj.flags, params.op.obj.versioned_epoch,
          params.op.obj.obj_category, params.op.obj.etag, params.op.obj.owner,
          params.op.obj.owner_display_name, params.op.obj.storage_class,
          params.op.obj.appendable, params.op.obj.content_type,
          params.op.obj.index_hash_source, params.op.obj.obj_size,
          params.op.obj.accounted_size, params.op.obj.mtime,
          params.op.obj.epoch, params.op.obj.obj_tag, params.op.obj.tail_tag,
          params.op.obj.write_tag, params.op.obj.fake_tag, params.op.obj.shadow_obj,
          params.op.obj.has_data, params.op.obj.is_versioned, params.op.obj.version_num,
          params.op.obj.pg_ver, params.op.obj.zone_short_id,
          params.op.obj.obj_version, params.op.obj.obj_version_tag,
          params.op.obj.obj_attrs, params.op.obj.head_size,
          params.op.obj.max_head_size, params.op.obj.obj_id,
          params.op.obj.tail_instance,
          params.op.obj.head_placement_rule_name,
          params.op.obj.head_placement_storage_class,
          params.op.obj.tail_placement_rule_name,
          params.op.obj.tail_placement_storage_class,
          params.op.obj.manifest_part_objs,
          params.op.obj.manifest_part_rules, params.op.obj.omap,
          params.op.obj.is_multipart, params.op.obj.mp_parts,
          params.op.obj.head_data, 
          params.op.obj.obj_name, params.op.obj.obj_instance,
          params.op.bucket.bucket_name);
      }
      // 未知模式返回空语句，不默认扩大修改范围。
      return "";
    }
};

// 单独保存尾块，同键重写时替换该数据行。
class PutObjectDataOp: virtual public DBOp {
  private:
    // 同一批数据按上传段和块号判重，偏移不在主键中，改偏移重写同一块会替换原行。
    static constexpr std::string_view Query =
      "INSERT OR REPLACE INTO '{}' \
      (ObjName, ObjInstance, ObjNS, BucketName, ObjID, MultipartPartStr, PartNum, Offset, Size, Mtime, Data) \
      VALUES ({}, {}, {}, {}, {}, {}, {}, {}, {}, {}, {})";

  public:
    virtual ~PutObjectDataOp() {}

    // 组合逻辑对象键、内部标识和块坐标，再附上长度、时间与正文。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.objectdata_table,
          params.op.obj.obj_name, params.op.obj.obj_instance,
          params.op.obj.obj_ns,
          params.op.bucket.bucket_name,
          params.op.obj.obj_id,
          params.op.obj_data.multipart_part_str,
          params.op.obj_data.part_num,
          params.op.obj_data.offset,
          params.op.obj_data.size,
          params.op.obj.mtime,
          params.op.obj_data.data);
    }
};

/* XXX: Recheck if this is really needed */
// 按对象内部标识批量刷新尾块时间，供延迟回收使用。
class UpdateObjectDataOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "UPDATE '{}' \
      SET Mtime = {} WHERE ObjName = {} and ObjInstance = {} and \
      BucketName = {} and ObjID = {}";

  public:
    virtual ~UpdateObjectDataOp() {}

    // 条件不含块号，因此同一批数据一起更新时间。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.objectdata_table,
          params.op.obj.mtime,
          params.op.obj.obj_name, params.op.obj.obj_instance,
          params.op.bucket.bucket_name,
          params.op.obj.obj_id);
    }
};

// 按对象版本和内部标识读取数据行。
class GetObjectDataOp: virtual public DBOp {
  private:
    // 分段标识和块号只用于排序，没有作为等值过滤条件。
    static constexpr std::string_view Query =
      "SELECT  \
      ObjName, ObjInstance, ObjNS, BucketName, ObjID, MultipartPartStr, PartNum, Offset, Size, Mtime, Data \
      from '{}' where BucketName = {} and ObjName = {} and ObjInstance = {} and ObjID = {} ORDER BY MultipartPartStr, PartNum";

  public:
    virtual ~GetObjectDataOp() {}

    // 绑定与对象行对应的四项定位值。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.objectdata_table,
          params.op.bucket.bucket_name,
          params.op.obj.obj_name,
          params.op.obj.obj_instance,
          params.op.obj.obj_id);
    }
};

// 直接移除一个内部标识对应的所有数据行。
class DeleteObjectDataOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where BucketName = {} and ObjName = {} and ObjInstance = {} and ObjID = {}";

  public:
    virtual ~DeleteObjectDataOp() {}

    // 用完整对象身份限定删除范围，不按单块筛选。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.objectdata_table,
          params.op.bucket.bucket_name,
          params.op.obj.obj_name,
          params.op.obj.obj_instance,
          params.op.obj.obj_id);
    }
};

// 后台回收要求对象行不再引用该数据，且编码后的修改时间小于截止值。
class DeleteStaleObjectDataOp: virtual public DBOp {
  private:
    // 内连接匹配桶、名字、实例和内部标识，同名新写不会保住旧标识的尾块。
    static constexpr std::string_view Query =
      "DELETE from '{}' WHERE (ObjName, ObjInstance, ObjID) NOT IN (SELECT s.ObjName, s.ObjInstance, s.ObjID from '{}' as s INNER JOIN '{}' USING (ObjName, BucketName, ObjInstance, ObjID)) and Mtime < {}";

  public:
    virtual ~DeleteStaleObjectDataOp() {}

    // 外层删除和内层引用检查使用同一桶的数据表，另传对象表及截止时间。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query,
          params.objectdata_table,
          params.objectdata_table,
          params.object_table,
          params.op.obj.mtime);
    }
};

// 按分片和桶键插入或替换生命周期任务。
class InsertLCEntryOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "INSERT OR REPLACE INTO '{}' \
      (LCIndex, BucketName, StartTime, Status) \
      VALUES ({}, {}, {}, {})";

  public:
    virtual ~InsertLCEntryOp() {}

    // 将任务开始时间和状态与联合主键一起绑定。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.lc_entry_table,
          params.op.lc_entry.index, params.op.lc_entry.bucket_name,
          params.op.lc_entry.start_time, params.op.lc_entry.status);
    }
};

// 只删除指定分片中的一条桶任务。
class RemoveLCEntryOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where LCIndex = {} and BucketName = {}";

  public:
    virtual ~RemoveLCEntryOp() {}

    // 删除条件不依赖任务状态或开始时间。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.lc_entry_table,
          params.op.lc_entry.index, params.op.lc_entry.bucket_name);
    }
};

// 单任务点查和向后查找共用执行器。
class GetLCEntryOp: virtual public DBOp {
  private:
    // 精确查找要求分片和桶键都相等。
    static constexpr std::string_view Query = "SELECT  \
                          LCIndex, BucketName, StartTime, Status \
                          from '{}' where LCIndex = {} and BucketName = {}";
    // 续查按桶名升序排除给定键，语句没有单行上限。
    static constexpr std::string_view NextQuery = "SELECT  \
                          LCIndex, BucketName, StartTime, Status \
                          from '{}' where LCIndex = {} and BucketName > {} ORDER BY BucketName ASC";

  public:
    virtual ~GetLCEntryOp() {}

    // 两种查询复用分片键与桶名占位符。
    static std::string Schema(DBOpPrepareParams &params) {
      // 续查模式使用严格大于条件。
      if (params.op.query_str == "get_next_entry") {
        return fmt::format(NextQuery, params.lc_entry_table,
            params.op.lc_entry.index, params.op.lc_entry.bucket_name);
      }
      // default 
      // 缺省模式按联合主键点查。
      return fmt::format(Query, params.lc_entry_table,
          params.op.lc_entry.index, params.op.lc_entry.bucket_name);
    }
};

// 分页读取一个分片的任务，排除上一页最后的桶键。
class ListLCEntriesOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query = "SELECT  \
                          LCIndex, BucketName, StartTime, Status \
                          FROM '{}' WHERE LCIndex = {} AND BucketName > {} ORDER BY BucketName ASC LIMIT {}";

  public:
    virtual ~ListLCEntriesOp() {}

    // 为升序查询绑定分片、起点和页容量。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.lc_entry_table,
          params.op.lc_entry.index, params.op.lc_entry.min_marker,
          params.op.list_max_count);
    }
};

// 同一分片仅保存一份最新扫描进度。
class InsertLCHeadOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "INSERT OR REPLACE INTO '{}' \
      (LCIndex, Marker, StartDate) \
      VALUES ({}, {}, {})";

  public:
    virtual ~InsertLCHeadOp() {}

    // 同时绑定续扫标记和本轮开始日期。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.lc_head_table,
          params.op.lc_head.index, params.op.lc_head.marker,
          params.op.lc_head.start_date);
    }
};

// 删除分片头不会在这条语句中删除桶任务。
class RemoveLCHeadOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query =
      "DELETE from '{}' where LCIndex = {}";

  public:
    virtual ~RemoveLCHeadOp() {}

    // 以分片标识作为唯一删除条件。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.lc_head_table,
          params.op.lc_head.index);
    }
};

// 查找指定生命周期分片的扫描进度。
class GetLCHeadOp: virtual public DBOp {
  private:
    static constexpr std::string_view Query = "SELECT  \
                          LCIndex, Marker, StartDate \
                          from '{}' where LCIndex = {}";

  public:
    virtual ~GetLCHeadOp() {}

    // 从头表取回游标和日期，无需关联桶任务。
    static std::string Schema(DBOpPrepareParams &params) {
      return fmt::format(Query, params.lc_head_table,
          params.op.lc_head.index);
    }
};

/* taken from rgw_rados.h::RGWOLHInfo */
// 逻辑头的可编码描述，当前读路径实际通过版本列表选择目标。
struct DBOLHInfo {
  // 逻辑头所指向的对象版本。
  rgw_obj target;
  // 标识目标是否已被移除。
  bool removed;
  // 新描述默认未删除。
  DBOLHInfo() : removed(false) {}
  // 按版本一格式先编码目标，再写移除标志。
  void encode(bufferlist& bl) const {
    ENCODE_START(1, 1, bl);
    encode(target, bl);
    encode(removed, bl);
    ENCODE_FINISH(bl);
  }

  // 按相同顺序恢复字段并检查编码边界。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(target, bl);
    decode(removed, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(DBOLHInfo)

// 面向 SAL 组织库级操作、桶级对象访问和后台回收。
class DB {
  private:
    // 保存完整库名，打开文件时可包含目录路径。
    const std::string db_name;
    // 只用文件名部分构造表名，避免把目录写进标识符。
    const std::string table_name_prefix;
    // 外部注入的驱动指针，连接不接管其寿命。
    rgw::sal::Driver* driver;
    // 同一连接的账户资料表。
    const std::string account_table;
    // 用户资料和权限所在的库级表。
    const std::string user_table;
    // 对象表外键引用的桶配置表。
    const std::string bucket_table;
    // 供独立配额模板选择目标表。
    const std::string quota_table;
    // 生命周期分片头所在表。
    const std::string lc_head_table;
    // 生命周期桶任务所在表。
    const std::string lc_entry_table;
    // 静态映射仅按桶名区分操作集，销毁连接时会清空全表。
    static std::map<std::string, class ObjectOp*> objectmap;

  protected:
    // 具体后端打开的连接句柄，操作集会关联该句柄。
    void *db;
    // 借用的上下文用于请求初始化和生成标识。
    CephContext *cct;
    // 没有请求前缀时使用随连接构造的默认前缀。
    const DoutPrefix dp;
    // 本实例用于生成桶标记的计数起点。
    uint64_t max_bucket_id = 0;
    // XXX: default ObjStripeSize or ObjChunk size - 4M, make them configurable?
    // 默认把开头一千零二十四字节留在对象行。
    uint64_t ObjHeadSize = 1024; /* 1K - default head data size */
    // 基类构造时 get_blob_limit() 返回零，减法回绕使普通尾块通常要等空输入才刷新。
    uint64_t ObjChunkSize = (get_blob_limit() - 1000); /* 1000 to accommodate other fields */
    // Below mutex is to protect objectmap and other shared
    // objects if any.
    // 仅串行本实例对映射的部分访问，不是跨连接共享的锁。
    std::mutex mtx;

  public:
    // 保存完整库路径，按路径末段派生库级表名。
    DB(std::string db_name, CephContext *_cct) : db_name(db_name),
    table_name_prefix(std::filesystem::path(db_name).filename()),
    account_table(table_name_prefix + "_account_table"),
    user_table(table_name_prefix + "_user_table"),
    bucket_table(table_name_prefix + "_bucket_table"),
    quota_table(table_name_prefix + "_quota_table"),
    lc_head_table(table_name_prefix + "_lc_head_table"),
    lc_entry_table(table_name_prefix + "_lc_entry_table"),
    cct(_cct),
    dp(_cct, ceph_subsys_rgw, "rgw DBStore backend: ")
  {}
    /*	DB() {}*/

    // 未指定库名时让文件和各表使用默认库名前缀。
    DB(CephContext *_cct) : db_name("default_db"),

    table_name_prefix(db_name),
    account_table(db_name+"_account_table"),
    user_table(db_name+"_user_table"),
    bucket_table(db_name+"_bucket_table"),
    quota_table(db_name+"_quota_table"),
    lc_head_table(db_name+"_lc_head_table"),
    lc_entry_table(db_name+"_lc_entry_table"),
    cct(_cct),
    dp(_cct, ceph_subsys_rgw, "rgw DBStore backend: ")
  {}
    // 析构函数本身没有调用 Destroy，管理方需显式停线程并关闭连接。
    virtual	~DB() {}

    // 返回用于连接和生成桶标记的原始库名。
    const std::string getDBname() { return db_name; }
    // 打开数据库时在库名之后附加文件扩展名。
    const std::string getDBfile() { return db_name + ".db"; }
    // 取得账户语句的目标表名。
    const std::string getAccountTable() { return account_table; }
    // 为用户资料语句提供表名。
    const std::string getUserTable() { return user_table; }
    // 返回跨桶查询使用的配置表名。
    const std::string getBucketTable() { return bucket_table; }
    // 返回独立配额表的名称。
    const std::string getQuotaTable() { return quota_table; }
    // 定位分片扫描进度表。
    const std::string getLCHeadTable() { return lc_head_table; }
    // 定位分片内桶任务表。
    const std::string getLCEntryTable() { return lc_entry_table; }
    // 用桶名隔离对象目录及头部数据。
    const std::string getObjectTable(std::string bucket) {
      return table_name_prefix+"_"+bucket+"_object_table"; }
    // 为同一个桶派生独立的尾块表。
    const std::string getObjectDataTable(std::string bucket) {
      return table_name_prefix+"_"+bucket+"_objectdata_table"; }
    // 返回该桶预留的对象关联视图名。
    const std::string getObjectView(std::string bucket) {
      return table_name_prefix+"_"+bucket+"_object_view"; }
    // 为桶内版本排序触发器生成名称。
    const std::string getObjectTrigger(std::string bucket) {
      return table_name_prefix+"_"+bucket+"_object_trigger"; }

    // 返回映射副本，调用者不拥有其中的操作集指针。
    std::map<std::string, class ObjectOp*> getObjectMap();

    // 连接级执行器与按桶缓存的对象执行器分开持有。
    struct DBOps dbops; // DB operations, make it private?

    // 记录外部 SAL 驱动，未转移所有权。
    void set_driver(rgw::sal::Driver* _driver) {
      driver = _driver;
    }

    // 更换请求使用的上下文，不重建已有前缀对象。
    void set_context(CephContext *_cct) {
      cct = _cct;
    }

    // 返回当前借用的运行上下文。
    CephContext *ctx() { return cct; }
    // 默认前缀指针只在所属实例有效时可用。
    const DoutPrefixProvider *get_def_dpp() { return &dp; }

    // 打开连接并初始化执行器，后台回收另行启动。
    int Initialize(std::string logfile, int loglevel);
    // 等待回收线程结束、关闭连接并释放桶操作集。
    int Destroy(const DoutPrefixProvider *dpp);
    // 预留显式锁初始化接口，当前映射操作直接使用互斥量。
    int LockInit(const DoutPrefixProvider *dpp);
    // 显式销毁锁的声明，未接入当前关闭流程。
    int LockDestroy(const DoutPrefixProvider *dpp);
    // 预留加锁入口，不能据此假定请求间持有全局锁。
    int Lock(const DoutPrefixProvider *dpp);
    // 与显式加锁配对的释放接口声明。
    int Unlock(const DoutPrefixProvider *dpp);

    // 填入上下文和公共表名，不清空业务条件。
    int InitializeParams(const DoutPrefixProvider *dpp, DBOpParams *params);
    // 同步分派并返回执行状态，查询结果写回参数包。
    int ProcessOp(const DoutPrefixProvider *dpp, std::string_view Op, DBOpParams *params);
    // 返回可延长单项执行器寿命的共享引用，未匹配则为空。
    std::shared_ptr<class DBOp> getDBOp(const DoutPrefixProvider *dpp, std::string_view Op, const DBOpParams *params);
    // 接收新分配的桶操作集，重复注册时释放新指针。
    int objectmapInsert(const DoutPrefixProvider *dpp, std::string bucket, class ObjectOp* ptr);
    // 移除缓存入口，缺失时也视为成功。
    int objectmapDelete(const DoutPrefixProvider *dpp, std::string bucket);

    // 基类未提供有效的二进制列容量，默认返回零。
    virtual uint64_t get_blob_limit() { return 0; };
    // 后端须提供有效连接，否则初始化失败。
    virtual void *openDB(const DoutPrefixProvider *dpp) { return NULL; }
    // 由具体驱动关闭持有的数据库句柄。
    virtual int closeDB(const DoutPrefixProvider *dpp) { return 0; }
    // 为当前连接准备公共表结构。
    virtual int createTables(const DoutPrefixProvider *dpp) { return 0; }
    // 后端在此为库级操作分配具体执行器。
    virtual int InitializeDBOps(const DoutPrefixProvider *dpp) { return 0; }
    // 将运行时请求转换成建句和绑定所需的表名与参数名。
    virtual int InitPrepareParams(const DoutPrefixProvider *dpp,
                                  DBOpPrepareParams &p_params,
                                  DBOpParams* params) = 0;
    // 生命周期处理器启动时可单独创建进度和任务表。
    virtual int createLCTables(const DoutPrefixProvider *dpp) = 0;

    virtual int ListAllBuckets(const DoutPrefixProvider *dpp, DBOpParams *params) = 0;
    virtual int ListAllUsers(const DoutPrefixProvider *dpp, DBOpParams *params) = 0;
    virtual int ListAllObjects(const DoutPrefixProvider *dpp, DBOpParams *params) = 0;

    // 查询用户，可选取回属性和读版本，标识查询还依赖输入资料。
    int get_user(const DoutPrefixProvider *dpp,
        const std::string& query_str, const std::string& query_str_val,
        RGWUserInfo& uinfo, std::map<std::string, bufferlist> *pattrs,
        RGWObjVersionTracker *pobjv_tracker);
    // 排他模式可返回既有用户，覆盖前可比较读版本并输出旧资料。
    int store_user(const DoutPrefixProvider *dpp,
        RGWUserInfo& uinfo, bool exclusive, std::map<std::string, bufferlist> *pattrs,
        RGWObjVersionTracker *pobjv_tracker, RGWUserInfo* pold_info);
    // 以用户标识移除记录，提供跟踪器时先检查版本。
    int remove_user(const DoutPrefixProvider *dpp,
        RGWUserInfo& uinfo, RGWObjVersionTracker *pobjv_tracker);
    // 追加用户标识到输出列表，当前实现不设置截断标志。
    int list_users(const DoutPrefixProvider *dpp,
        const std::string& marker,
        uint64_t max,
        std::list<std::string>& keys,
        bool *is_truncated);
    // 按名称、邮箱或标识构造账户查询，依赖公共分派支持。
    int get_account(const DoutPrefixProvider *dpp,
        const std::string& query_str, const std::string& query_str_val,
        RGWAccountInfo& ainfo, std::map<std::string, bufferlist> *pattrs,
        RGWObjVersionTracker *pobjv_tracker);
    // 组装账户新版本和属性，成功时更新可选跟踪器。
    int store_account(const DoutPrefixProvider *dpp,
        const RGWAccountInfo& ainfo, bool exclusive, const std::map<std::string, bufferlist> *pattrs,
        RGWObjVersionTracker *pobjv_tracker);
    // 预读账户后按标识申请移除。
    int remove_account(const DoutPrefixProvider *dpp,
        const RGWAccountInfo &ainfo, RGWObjVersionTracker *pobjv_tracker);
    // 按输入资料中的桶名读取配置，属性、时间和版本均可省略。
    int get_bucket_info(const DoutPrefixProvider *dpp, const std::string& query_str,
        const std::string& query_str_val,
        RGWBucketInfo& info, rgw::sal::Attrs* pattrs, ceph::real_time* pmtime,
        obj_version* pbucket_version);
    // 同名桶存在时返回已有资料，否则按请求配置创建。
    int create_bucket(const DoutPrefixProvider *dpp,
        const rgw_owner& owner, const rgw_bucket& bucket,
        const std::string& zonegroup_id,
        const rgw_placement_rule& placement_rule,
        const std::map<std::string, bufferlist>& attrs,
        const std::optional<std::string>& swift_ver_location,
        const std::optional<RGWQuotaInfo>& quota,
        std::optional<ceph::real_time> creation_time,
        obj_version *pep_objv,
        RGWBucketInfo& info,
        optional_yield y);

    // 前置递增为新桶编号，此处没有取锁或持久化计数。
    int next_bucket_id() { return ++max_bucket_id; };

    // 删除由输入资料中桶名指定的记录。
    int remove_bucket(const DoutPrefixProvider *dpp, const RGWBucketInfo info);
    // 按桶名分页，跨属主模式还会回填属主字符串。
    int list_buckets(const DoutPrefixProvider *dpp, const std::string& query_str,
        std::string& owner,
        const std::string& marker,
        const std::string& end_marker,
        uint64_t max,
        bool need_stats,
        RGWUserBuckets *buckets,
        bool *is_truncated);
    // 依据查询类型改属性、属主或配置，显式读版本不符时取消。
    int update_bucket(const DoutPrefixProvider *dpp, const std::string& query_str,
        RGWBucketInfo& info, bool exclusive,
        const rgw_owner* powner, std::map<std::string, bufferlist>* pattrs,
        ceph::real_time* pmtime, RGWObjVersionTracker* pobjv);

    // 写入方按此字节数分出内联头部。
    uint64_t get_max_head_size() { return ObjHeadSize; }
    // 读写双方用此字节上限计算块号与单次长度。
    uint64_t get_max_chunk_size() { return ObjChunkSize; }
    // 仅替换目标键的实例名，用于产生独立版本。
    void gen_rand_obj_instance_name(rgw_obj_key *target_key);

    // db raw obj string is of format -
    // "<bucketname>_<objname>_<objinstance>_<multipart-part-str>_<partnum>"
    // 模板只引用前五项，没有为块号保留占位符。
    static constexpr std::string_view raw_obj_oid = "{0}_{1}_{2}_{3}_{4}";

    // 拼接原始对象标识，当前结果不满足下方六段解析约定。
    std::string to_oid(std::string_view bucket, std::string_view obj_name,
                       std::string_view obj_instance, std::string_view obj_id,
                       std::string_view mp_str, uint64_t partnum) {
      return fmt::format(raw_obj_oid, bucket, obj_name, obj_instance, obj_id, mp_str, partnum);
    }
    // 按六段格式拆分，输出形参中内部标识排在实例之前。
    int from_oid(const std::string& oid, std::string& bucket, std::string& obj_name, std::string& obj_id,
        std::string& obj_instance,
        std::string& mp_str, uint64_t& partnum) {
      // TODO: use ceph::split() from common/split.h
      // XXX: doesn't this break if obj_name has underscores in it?
      std::vector<std::string> result;
      // 拆分前没有转义名称中的下划线，也未检查拆分后的段数。
      boost::split(result, oid, boost::is_any_of("_"));
      bucket = result[0];
      obj_name = result[1];
      // 输入第三段是实例，第四段才是内部标识。
      obj_instance = result[2];
      obj_id = result[3];
      mp_str = result[4];
      // 第六段必须存在且能转换为整数，转换异常未在这里处理。
      partnum = stoi(result[5]);

      return 0;
    }

    // 尾块访问所需的对象身份、上传段和块坐标。
    struct raw_obj {
      // 借用执行读写的连接。
      DB* db;

      // 按桶名查找数据表执行器。
      std::string bucket_name;
      // 逻辑对象名，同一名字可有多个实例。
      std::string obj_name;
      // 所属对象版本，普通空实例由后端规范化。
      std::string obj_instance;
      // 键中的命名空间，单独传给后端。
      std::string obj_ns;
      // 同一实例的不同批正文可由内部标识区分。
      std::string obj_id;
      // 上传标识与段号的组合，普通对象为 0.0。
      std::string multipart_part_str;
      // 块序号，和上传段号分别参与主键。
      uint64_t part_num;

      // 保存构造时派生的对象表字符串。
      std::string obj_table;
      // 保存构造时派生的尾块表字符串。
      std::string obj_data_table;

      // 只绑定连接的构造方式尚未填入块坐标。
      raw_obj(DB* _db) {
        db = _db;
      }

      // 复制本轮读写所需的全部键字段，不借用调用者的字符串。
      raw_obj(DB* _db, std::string& _bname, std::string& _obj_name, std::string& _obj_instance,
          std::string& _obj_ns, std::string& _obj_id, std::string _mp_part_str, int _part_num) {
        db = _db;
        bucket_name = _bname;
        obj_name = _obj_name;
        obj_instance = _obj_instance;
        obj_ns = _obj_ns;
        obj_id = _obj_id;
        // 同时保存段标识与块号，避免把两者当成同一序号。
        multipart_part_str = _mp_part_str;
        part_num = _part_num;

        // 这里使用点分表名，实际请求按桶名交给后端派生表名。
        obj_table = bucket_name+".object.table";
        obj_data_table = bucket_name+".objectdata.table";
      }

      // 从已有原始标识恢复数据定位信息。
      raw_obj(DB* _db, std::string& oid) {
        int r;

        db = _db;
        // 这里传入的实例和内部标识顺序与 from_oid 形参相反。
        r = db->from_oid(oid, bucket_name, obj_name, obj_instance, obj_id, multipart_part_str,
            part_num);
        // 仅负返回值触发默认块坐标，当前解析函数正常路径总返回零。
        if (r < 0) {
          multipart_part_str = "0.0";
          part_num = 0;
        }

        // 按数据库命名规则恢复对象表和数据表名称。
        obj_table = db->getObjectTable(bucket_name);
        obj_data_table = db->getObjectDataTable(bucket_name);
      }

      // 将原始块坐标复制到运行时请求。
      int InitializeParamsfromRawObj (const DoutPrefixProvider *dpp, DBOpParams* params);

      // 第二个数值在实现中按读取长度使用，偏移相对返回缓冲区。
      int read(const DoutPrefixProvider *dpp, int64_t ofs, uint64_t end, bufferlist& bl);
      // 区分对象内偏移和输入内偏移，返回实际写入的字节数。
      int write(const DoutPrefixProvider *dpp, int64_t ofs, int64_t write_ofs, uint64_t len, bufferlist& bl);
    };

    // 连接持有的后台线程，逐桶扫描已失去引用的尾部数据。
    class GC : public Thread {
      // 借用创建线程时提供的前缀对象。
      const DoutPrefixProvider *dpp;
      // 扫描期间连接必须有效，关闭前由 stopGC 等待退出。
      DB *db;
      /* Default time interval for GC 
       * XXX: Make below options configurable
       *
       * gc_interval: The time between successive gc thread runs
       * gc_obj_min_wait: Min. time to wait before deleting any data post its creation.
       *                    
       */
      // 扫描与停止通知使用同一把线程锁，条件等待期间释放。
      std::mutex mtx;
      // 桶间和轮间等待共用该条件变量，停止方可提前唤醒。
      std::condition_variable cv;
      // 初始允许继续扫描，停止方持锁置真。
      bool stop_signalled = false;
      // 轮间等待按该值的十倍计毫秒，默认值对应八百六十四秒。
      uint32_t gc_interval = 24*60*60; //sec ; default: 24*60*60
      // 计算回收截止时间时减去的秒数，默认一小时，SQL 实际比较编码后的时间。
      uint32_t gc_obj_min_wait = 60*60; //60*60sec default
      // 已处理的桶名作为下一页的排他起点。
      std::string bucket_marker;
      // 保留列表返回的属主，全库查询不按此值筛选。
      std::string user_marker;

    public:
      // 保存借用的上下文，真正启动由 createGC 完成。
      GC(const DoutPrefixProvider *_dpp, DB* _db) :
            dpp(_dpp), db(_db) {}

      // 执行分页扫描直到检查到停止请求。
      void *entry() override;

      // 请求停止并唤醒等待者，退出仍需调用方等待。
      void signal_stop() {
        // 与扫描线程互斥，正在执行的单桶清理不会被通知中断。
	std::lock_guard<std::mutex> lk_guard(mtx);
        // 先记录停止状态，唤醒后工作线程才有退出依据。
	stop_signalled = true;
        // 只需唤醒这一条回收线程。
	cv.notify_one();
      }

      friend class DB;
    };
    // 数据库独占线程对象，线程反向借用数据库。
    std::unique_ptr<DB::GC> gc_worker;

    // 保存单桶操作依赖的连接与桶配置快照。
    class Bucket {
      friend class DB;
      // 列举时借用目标数据库。
      DB* store;

      // 复制桶资料，使列表请求能独立取得桶名。
      RGWBucketInfo bucket_info;

      public:
        // 构造时保留连接指针并复制调用者的桶资料。
        Bucket(DB *_store, const RGWBucketInfo& _binfo) : store(_store), bucket_info(_binfo) {}
        // 返回发起目录查询的连接。
        DB *get_store() { return store; }
        // 提供快照内桶键的可写引用。
        rgw_bucket& get_bucket() { return bucket_info.bucket; }
        // 提供当前桶配置给列表参数初始化。
        RGWBucketInfo& get_bucket_info() { return bucket_info; }

      // 维护单次目录查询条件及下一页标记。
      class List {
      protected:
        // absolute maximum number of objects that
        // list_objects_(un)ordered can return
        // 预留的绝对上限，当前实现直接按传入条数多取一行。
        static constexpr int64_t bucket_list_objects_absolute_max = 25000;

        // 借用目录所属的桶对象。
        DB::Bucket *target;
        // 截断时保存首个未返回候选，合并前缀时也可能更新。
        rgw_obj_key next_marker;

      public:

        // 列表请求条件，当前后端只消费其中部分筛选项。
        struct Params {
          // 名称前缀，查询时追加百分号。
          std::string prefix;
          // 用于将下层名字折叠成公共前缀的分隔符。
          std::string delim;
          // 起始键仅名字参与查询，边界包含在内。
          rgw_obj_key marker;
          // 普通对象遇到该结束名字就停止。
          rgw_obj_key end_marker;
          // 预留的命名空间过滤值。
          std::string ns;
          // 默认要求检查命名空间，当前列表实现未应用该开关。
          bool enforce_ns;
          // 访问过滤回调，当前遍历没有调用。
	  rgw::AccessListFilter access_list_filter;
          // 预留的桶内名字检查函数。
          RGWBucketListNameFilter force_check_filter;
          // 开启时保留历史版本及删除标记。
          bool list_versions;
          // 允许无序的请求仍走有序语句。
	  bool allow_unordered;

          // 默认按普通列表语义隐藏旧版本。
          Params() :
	        enforce_ns(true),
	        list_versions(false),
	        allow_unordered(false)
	        {}
        } params;

        // 仅绑定目标桶，实际查询由列表方法触发。
        explicit List(DB::Bucket *_target) : target(_target) {}

        /* XXX: Handle ordered and unordered separately.
         * For now returning only ordered entries */
        // 对象与公共前缀共用页容量，遍历自然结束时不清零截断标志，调用方须先初始化。
        int list_objects(const DoutPrefixProvider *dpp, int64_t max,
			   std::vector<rgw_bucket_dir_entry> *result,
			   std::map<std::string, bool> *common_prefixes, bool *is_truncated);
        // 返回本次遍历维护的续查键引用。
        rgw_obj_key& get_next_marker() {
          return next_marker;
        }
      };
    };

    // 逻辑对象把同一桶键上的读、写、删除与版本解析组织在一起。
    class Object {
      friend class DB;
      // 借用数据库以分派对象行和数据行操作。
      DB* store;

      // 保存桶配置，写入时读取属主和对象锁规则。
      RGWBucketInfo bucket_info;
      // 请求中的逻辑键，实例为空时可再解析当前版本。
      rgw_obj obj;

      // 持有查询结果，使返回的状态指针在函数结束后仍有效。
      RGWObjState obj_state;
      // 读时取自对象行，写时由准备阶段确定，用于关联尾块。
      std::string obj_id;

      // 预留版本禁用状态，删除判断实际使用请求中的桶版本位。
      bool versioning_disabled;

      // 预留初始化标志，当前点查不以它判断缓存有效性。
      bool bs_initialized;

      public:
      // 常规构造先保存目标键，内部数据标识留待后续确定。
      Object(DB *_store, const RGWBucketInfo& _bucket_info, const rgw_obj& _obj) : store(_store), bucket_info(_bucket_info),
      obj(_obj),
      versioning_disabled(false),
      bs_initialized(false) {}

      // 已知内部标识时直接带入，写准备阶段会保留该值。
      Object(DB *_store, const RGWBucketInfo& _bucket_info, const rgw_obj& _obj, const std::string& _obj_id) : store(_store), bucket_info(_bucket_info), obj(_obj), obj_id(_obj_id) {}

      // 一次读取的目标、条件和可选输出。
      struct Read {
        // 借用源对象，准备时还会更新它的内部标识。
        DB::Object *source;

        // 保存准备阶段选定的实际读取目标。
        struct GetObjState {
          // 可能含有从同名版本列表解析出的实例。
          rgw_obj obj;
        } state;

        // 读取条件中当前准备路径实际校验实体标签。
        struct ConditionParams {
          // 预留修改时间下界。
          const ceph::real_time *mod_ptr;
          // 预留未修改时间条件。
          const ceph::real_time *unmod_ptr;
          // 时间比较精度选项，当前实现未据此比较时间。
          bool high_precision_time;
          // 预留修改来源区域标识。
          uint32_t mod_zone_id;
          // 预留修改时的放置组版本。
          uint64_t mod_pg_ver;
          // 要求匹配的实体标签，空指针表示不检查。
          const char *if_match{nullptr};
          // 排除的实体标签，匹配时返回未修改。
          const char *if_nomatch{nullptr};

          // 默认没有标签或时间约束。
          ConditionParams() :
            mod_ptr(NULL), unmod_ptr(NULL), high_precision_time(false), mod_zone_id(0), mod_pg_ver(0),
            if_match(NULL), if_nomatch(NULL) {}
        } conds;

        // 调用者可逐项提供输出位置，均不转移所有权。
        struct Params {
          // 条件通过后输出最后修改时间。
          ceph::real_time *lastmod;
          // 条件通过后输出对象总字节数。
          uint64_t *obj_size;
          // 接收属性副本，可能早于条件检查写入。
	  std::map<std::string, bufferlist> *attrs;
          // 接收解析出的目标键，未必等于输入键。
          rgw_obj *target_obj;

          // 默认不向外复制任何可选结果。
          Params() : lastmod(nullptr), obj_size(nullptr), attrs(nullptr),
          target_obj(nullptr) {}
        } params;

        // 读取操作借用源对象直至调用结束。
        explicit Read(DB::Object *_source) : source(_source) {}

        // 解析版本并检查实体标签，后续读取依赖取得的数据标识。
        int prepare(const DoutPrefixProvider *dpp);
        // 将后缀和开放区间归一化为包含终点的字节范围。
        static int range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end);
        // 单次读取返回缓冲区长度，跨头尾范围可能需要继续读。
        int read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider *dpp);
        // 同步分段交付正文，回调报错时停止。
        int iterate(const DoutPrefixProvider *dpp, int64_t ofs, int64_t end, RGWGetDataCB *cb);
        // 对象缺失和属性缺失分别返回不同错误。
        int get_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& dest);
      };

      // 同一写操作先确定内部标识，再写尾块，最后提交对象行。
      struct Write {
        // 借用写目标，准备阶段可在其上生成内部标识。
        DB::Object *target;
        // 持有分块时的目标键和组装元数据时的工作状态。
        RGWObjState obj_state;
        // 默认值表示普通写，上传段写入方会改为上传标识与段号。
        std::string mp_part_str = "0.0"; // multipart num

        // 保存写完成阶段的输入和输出，指针所指资源由调用方持有。
        struct MetaParams {
          // 接收选定的修改时间，即使后续写库失败也可能已赋值。
          ceph::real_time *mtime;
          // 指定先从工作属性集合去掉的名字。
	  std::map<std::string, bufferlist>* rmattrs;
          // 指向写入方积累的内联头部字节。
          const bufferlist *data;
          // 有显式清单时重新编码并取其尾部存储类别。
          RGWObjManifest *manifest;
          // 可选写标签，当前元数据组装未读取。
          const std::string *ptag;
          // 预留待移除的目录键集合，此处没有批量删除步骤。
          std::list<rgw_obj_index_key> *remove_objs;
          // 指定写入时间，零值表示由写入路径取当前时间。
          ceph::real_time set_mtime;
          // 预留对象属主，普通写入实际取目标桶属主。
          rgw_user owner;
          // 主对象与上传元对象使用不同类别。
          RGWObjCategory category;
          // 写入选项，与目录记录的版本标志分开。
          int flags;
          // SAL 可传入匹配条件，当前元数据写入未校验。
          const char *if_match{nullptr};
          // 排除条件同样未参与对象行写入判断。
          const char *if_nomatch{nullptr};
          // 预留逻辑头版本代次。
          std::optional<uint64_t> olh_epoch;
          // SAL 传入的过期时刻，当前函数没有据此安排删除。
          ceph::real_time delete_at;
          // 初值为假，写完对象行即使成功也置真，须以 write_meta 返回码判断成败。
          bool canceled;
          // 可选用户数据由调用者持有。
          const std::string *user_data;
          // 预留跨区域同步轨迹。
          rgw_zone_set *zones_trace;
          // 传入内部写函数，但当前实现未据此切换尾写方式。
          bool modify_tail;
          // 标记分段上传完成场景，当前公共写函数未检查此位。
          bool completeMultipart;
          // 请求是否可追加，当前组装未将其复制到目录列。
          bool appendable;

          // 默认按普通主对象写入，不借用头部或清单。
          MetaParams() : mtime(NULL), rmattrs(NULL), data(NULL), manifest(NULL), ptag(NULL),
          remove_objs(NULL), category(RGWObjCategory::Main), flags(0),
          if_match(NULL), if_nomatch(NULL), canceled(false), user_data(nullptr), zones_trace(nullptr),
          modify_tail(false),  completeMultipart(false), appendable(false) {}
        } meta;

        // 写操作复用目标对象，多个阶段需保持目标存活。
        explicit Write(DB::Object *_target) : target(_target) {}

        // 为本次上传段设置区别于普通写的段键。
        void set_mp_part_str(std::string _mp_part_str) { mp_part_str = _mp_part_str;}
        // 固定本次写入使用的数据标识，不访问对象表。
        int prepare(const DoutPrefixProvider* dpp);
        // 从给定对象偏移写入尾部缓冲区，成功返回零。
        int write_data(const DoutPrefixProvider* dpp,
                               bufferlist& data, uint64_t ofs);
        // 合并对象锁、清单与属性，再写入可供列举的对象行。
        int _do_write_meta(const DoutPrefixProvider *dpp,
            uint64_t size, uint64_t accounted_size,
	    std::map<std::string, bufferlist>& attrs,
            bool assume_noent, bool modify_tail);
        // 接收正文与计费字节数，将元数据执行状态交回 SAL。
        int write_meta(const DoutPrefixProvider *dpp, uint64_t size,
	    uint64_t accounted_size, std::map<std::string, bufferlist>& attrs);
      };

      // 删除操作按版本控制状态区分删行和新增删除标记。
      struct Delete {
        // 借用待删对象，其实例决定是否精确删除。
        DB::Object *target;

        // 删除请求携带的条件，当前分支主要消费版本控制位。
        struct DeleteParams {
          // 使用桶版本控制及暂停位决定删除策略。
          int versioning_status;
          // 预留删除标记的属主信息。
          ACLOwner obj_owner; /* needed for creation of deletion marker */
          // 预留逻辑头代次，当前删除按实例和版本列表决策。
          uint64_t olh_epoch;
          // 指定标记版本的槽位，实际创建时使用 null 或随机实例。
          std::string marker_version_id;
          // 桶索引日志选项，当前路径没有单独写索引日志。
          uint32_t bilog_flags;
          // 预留额外待移除的目录项。
          std::list<rgw_obj_index_key> *remove_objs;
          // 过期删除的时间参数，当前删除没有比较此值。
          ceph::real_time expiration_time;
          // 预留未修改时间约束。
          ceph::real_time unmod_since;
          // 预留最后修改时间匹配条件。
          ceph::real_time last_mod_time_match;
          // 标记修改时间输入，创建路径未单独采用此值。
          ceph::real_time mtime; /* for setting delete marker mtime */
          // 可选的对象长度匹配条件，当前未校验。
          std::optional<uint64_t> size_match;
          // 要求匹配的标签，当前删行语句不含标签条件。
          const char *if_match{nullptr};
          // 要求排除的标签，当前删除分支未检查。
          const char *if_nomatch{nullptr};
          // 时间条件是否使用高精度。
          bool high_precision_time;
          // 同步来源轨迹由请求方管理。
          rgw_zone_set *zones_trace;
          // 表示中止分段上传，当前分支仍根据对象类别决策。
          bool abortmp;
          // 分段计费字节数，未用于此处删行。
          uint64_t parts_accounted_size;

          // 默认不启用版本控制，也不附加待删列表。
          DeleteParams() : versioning_status(0), olh_epoch(0), bilog_flags(0), remove_objs(NULL), high_precision_time(false), zones_trace(nullptr), abortmp(false), parts_accounted_size(0) {}
        } params;

        // 删除标记成功写入后才填充的结果。
        struct DeleteResult {
          // 标明本次是否创建了删除标记。
          bool delete_marker;
          // 返回本次写入的标记实例名。
          std::string version_id;

          // 默认不报告新增标记。
          DeleteResult() : delete_marker(false) {}
        } result;

        // 绑定目标后由调用者填写删除参数。
        explicit Delete(DB::Object *_target) : target(_target) {}

        // 解析删除策略，显式版本只删除指定实例。
        int delete_obj(const DoutPrefixProvider *dpp);
        // 先删除对象行再刷新尾块时间，两步分别可能失败。
        int delete_obj_impl(const DoutPrefixProvider *dpp, DBOpParams& del_params);
        // 写入特殊对象行以遮住同名旧版本。
        int create_dm(const DoutPrefixProvider *dpp, DBOpParams& del_params);
      };

      /* XXX: the parameters may be subject to change. All we need is bucket name
       * & obj name,instance - keys */
      // 点查指定实例，语句成功但未命中时返回未找到。
      int get_object_impl(const DoutPrefixProvider *dpp, DBOpParams& params);
      // 空实例按同名版本首行解析，失败不保证设置状态指针。
      int get_obj_state(const DoutPrefixProvider *dpp, const RGWBucketInfo& bucket_info,
                        const rgw_obj& obj,
                        bool follow_olh, RGWObjState **state);
      // 返回对象成员中的状态，下一次读取可覆盖该内容。
      int get_state(const DoutPrefixProvider *dpp, RGWObjState **pstate, bool follow_olh);
      // 返回按排序号降序排列的有限版本候选。
      int list_versioned_objects(const DoutPrefixProvider *dpp,
                                 std::list<rgw_bucket_dir_entry>& list_entries);

      // 取得对象操作使用的数据库连接。
      DB *get_store() { return store; }
      // 提供请求对象键的可写引用。
      rgw_obj& get_obj() { return obj; }
      // 访问目标保存的桶配置快照。
      RGWBucketInfo& get_bucket_info() { return bucket_info; }

      // 把目标桶名、对象键和内部标识放入请求包。
      int InitializeParamsfromObject(const DoutPrefixProvider *dpp, DBOpParams* params);
      // 在预读属性上先删除后设置，保留对象修改时间。
      int set_attrs(const DoutPrefixProvider *dpp, std::map<std::string, bufferlist>& setattrs,
          std::map<std::string, bufferlist>* rmattrs);
      // 更新放置元数据，不在此复制正文。
      int transition(const DoutPrefixProvider *dpp,
                     const rgw_placement_rule& rule, const real_time& mtime,
                     uint64_t olh_epoch);
      // 原对象须能读出，当前实现未依据 must_exist 改变行为。
      int obj_omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& val, bool must_exist);
      // 从当前对象按键取值，缺失键也会输出空值。
      int obj_omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
          const std::set<std::string>& keys,
          std::map<std::string, bufferlist>* vals);
      // 用完整键值表替换输出映射。
      int obj_omap_get_all(const DoutPrefixProvider *dpp, std::map<std::string, bufferlist> *m);
      // 包含起始键，探测到额外一项时才写真。
      int obj_omap_get_vals(const DoutPrefixProvider *dpp, const std::string& marker, uint64_t count,
          std::map<std::string, bufferlist> *m, bool* pmore);
      // 回调以实际交付字节数推进读取，零或负值终止遍历。
      using iterate_obj_cb = int (*)(const DoutPrefixProvider*, const raw_obj&, off_t, off_t,
          bool, RGWObjState*, void*);
      // 将一个上传段描述追加到已有清单后整体写回。
      int add_mp_part(const DoutPrefixProvider *dpp, RGWUploadPartInfo info);
      // 返回当前对象保存的分段描述副本。
      int get_mp_parts_list(const DoutPrefixProvider *dpp, std::list<RGWUploadPartInfo>& info);

      // 按对象范围同步调用读取回调，上下文由发起方持有。
      int iterate_obj(const DoutPrefixProvider *dpp,
          const RGWBucketInfo& bucket_info, const rgw_obj& obj,
          off_t ofs, off_t end, uint64_t max_chunk_size,
          iterate_obj_cb cb, void *arg);
    };
    // 将内联头部或查询得到的尾部数据交给客户端。
    int get_obj_iterate_cb(const DoutPrefixProvider *dpp,
        const raw_obj& read_obj, off_t obj_ofs,
        off_t len, bool is_head_obj,
        RGWObjState *astate, void *arg);

    // 按分片及桶键取任务，开始时间为零时保留原输出。
    int get_entry(const std::string& oid, const std::string& marker,
		  rgw::sal::LCEntry& entry);
    // 请求游标之后的任务，后端查询可返回多行。
    int get_next_entry(const std::string& oid, const std::string& marker,
		  rgw::sal::LCEntry& entry);
    // 保存单桶任务的进度与状态。
    int set_entry(const std::string& oid, const rgw::sal::LCEntry& entry);
    // 清空输出后按排他起点读取一页任务。
    int list_entries(const std::string& oid, const std::string& marker,
			   uint32_t max_entries, std::vector<rgw::sal::LCEntry>& entries);
    // 移除任务而不删除分片进度。
    int rm_entry(const std::string& oid, const rgw::sal::LCEntry& entry);
    // 取回生命周期分片的扫描位置。
    int get_head(const std::string& oid, rgw::sal::LCHead& head);
    // 以当前进度替换该分片原头记录。
    int put_head(const std::string& oid, const rgw::sal::LCHead& head);
    // 按等待秒数计算截止点，清理时只检查对象行引用和时间，不查询在途写入。
    int delete_stale_objs(const DoutPrefixProvider *dpp, const std::string& bucket,
                          uint32_t min_wait);
    // 创建后台扫描线程，连接须保持有效。
    int createGC(const DoutPrefixProvider *_dpp);
    // 通知并等待工作线程退出，未启动时直接成功。
    int stopGC();
};

// 同步遍历期间由发起方栈帧持有的回调上下文。
struct db_get_obj_data {
  // 供静态回调转回数据库实例方法。
  DB* store;
  // 借用客户端接收器，遍历期间必须有效。
  RGWGetDataCB* client_cb = nullptr;
  // 从请求起点开始按成功交付的字节数累计。
  uint64_t offset; // next offset to write to client

  // 同时保存两个借用指针并初始化交付游标。
  db_get_obj_data(DB* db, RGWGetDataCB* cb, uint64_t offset) :
    store(db), client_cb(cb), offset(offset) {}
  // 遍历结束后不负责释放数据库或客户端。
  ~db_get_obj_data() {}
};

} } // namespace rgw::store
