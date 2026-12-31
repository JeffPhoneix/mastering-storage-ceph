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

#pragma once

#include "rgw_datalog.h"
#include "rgw_rest.h"
#include "rgw_rest_s3.h"
#include "rgw_metadata.h"
#include "rgw_mdlog.h"
#include "rgw_data_sync.h"

// 分批输出指定桶日志代的索引变更，允许同步端继续读取后继代。
class RGWOp_BILog_List : public RGWRESTOp {
  // 执行阶段可能先发送响应头，完成阶段据此避免重复发送。
  bool sent_header;
  // 协议版本缺省为零，第二版起返回带分页信息的外层对象。
  uint32_t format_ver{0};
  // 最后一批的截断结果表示当前代是否还有记录。
  bool truncated{false};
  // 保存所选布局的直接后继副本，无后继时不输出换代信息。
  std::optional<rgw::bucket_log_layout_generation> next_log_layout;

public:
  // 新请求尚未开始流式响应。
  RGWOp_BILog_List() : sent_header(false) {}
  // 日志布局副本随请求销毁，桶对象由执行阶段单独管理。
  ~RGWOp_BILog_List() override {}

  // 列举桶索引变更要求桶日志读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("bilog", RGW_CAP_READ);
  }
  // 从请求用户取得能力集合进行校验。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 初始化响应头和条目数组，重复调用不会重新发头。
  void send_response() override;
  // 输出一批记录，并将传入游标推进至末条标识。
  virtual void send_response(std::list<rgw_bi_log_entry>& entries, std::string& marker);
  // 结束数组并按版本附加截断状态和后继布局。
  virtual void send_response_end();
  // 选择日志代并在请求条数限额内持续拉取批次。
  void execute(optional_yield y) override;
  // 操作名区分桶日志列举与概况查询。
  const char* name() const override {
    return "list_bucket_index_log";
  }
};

// 提供桶索引版本、当前日志末端及各日志代的分片规模。
class RGWOp_BILog_Info : public RGWRESTOp {
  // 桶索引统计返回的版本字符串，可包含多个分片的信息。
  std::string bucket_ver;
  // 与桶版本一并读取的主版本，独立于日志代号。
  std::string master_ver;
  // 最新代的单分片末端位置或全桶组合游标。
  std::string max_marker;
  // 为真时向对端报告桶数据同步已停止。
  bool syncstopped;
  // 布局序列首项的代号，零也是有效代号。
  uint64_t oldest_gen = 0;
  // 布局序列末项的代号，决定本次查询的日志后端。
  uint64_t latest_gen = 0;
  // 按保留顺序保存每代的代号和分片数。
  std::vector<store_gen_shards> generations;

public:
  // 初始版本为空，停止标志待执行阶段读取。
  RGWOp_BILog_Info() : bucket_ver(), master_ver(), syncstopped(false) {}
  // 请求结束后释放所持版本字符串与各代摘要。
  ~RGWOp_BILog_Info() override {}

  // 读取日志布局和尾部位置需要桶日志读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("bilog", RGW_CAP_READ);
  }
  // 按已认证用户的能力决定是否允许查询。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 读取成功才输出版本、停止状态和各代信息。
  void send_response() override;
  // 根据最新布局分别查询队列或索引内日志的状态。
  void execute(optional_yield y) override;
  // 用独立操作名标识桶日志概况查询。
  const char* name() const override {
    return "bucket_index_log_info";
  }
};

// 裁剪桶实例指定日志代中的一段记录。
class RGWOp_BILog_Delete : public RGWRESTOp {
public:
  // 裁剪参数在执行时从当前请求取得。
  RGWOp_BILog_Delete() {}
  // 桶实例只在执行期间持有，无需跨响应阶段释放。
  ~RGWOp_BILog_Delete() override {}

  // 桶日志裁剪要求写权限，由基类调用此检查。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("bilog", RGW_CAP_WRITE);
  }
  // 校验终点并把代号、分片和范围交给裁剪服务。
  void execute(optional_yield y) override;
  // 操作名表明删除的是桶日志记录。
  const char* name() const override {
    return "trim_bucket_index_log";
  }
};

// 为元数据同步提供指定时期和分片的单页日志。
class RGWOp_MDLog_List : public RGWRESTOp {
  // 由请求持有本页条目，在列举上下文释放后仍可编码。
  std::vector<cls::log::entry> entries;
  // 日志层返回的续读位置，与消费端持久化的同步进度分开。
  std::string last_marker;
  // 为真表示本次列举被截断，调用方可继续请求。
  bool truncated;
public:
  // 默认没有后续页，实际结果由日志层回填。
  RGWOp_MDLog_List() : truncated(false) {}
  // 响应结束后随操作对象释放本页记录。
  ~RGWOp_MDLog_List() override {}

  // 读取元数据日志要求对应的读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_READ);
  }
  // 从当前请求的已认证用户取得能力。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 完成一次分片列举，并在返回前释放临时上下文。
  void execute(optional_yield y) override;
  // 成功时按序输出游标、截断标志与条目。
  void send_response() override;
  // 操作名用于区分读取条目和读取分片头。
  const char* name() const override {
    return "list_metadata_log";
  }
};

// 返回元数据日志规模及历史中仍保留的起始时期。
class RGWOp_MDLog_Info : public RGWRESTOp {
  // 配置中的分片总数，无须逐个确认对象存在。
  unsigned num_objects;
  // 历史游标可指向最早时期，也可携带查询错误。
  RGWPeriodHistory::Cursor period;
public:
  // 分片数在执行时由网关配置填入。
  RGWOp_MDLog_Info() : num_objects(0) {}
  // 时期游标随请求销毁，无需手工释放列举句柄。
  ~RGWOp_MDLog_Info() override {}

  // 查询元数据日志历史起点需要读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_READ);
  }
  // 按请求用户的日志能力授权。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 从历史服务获取游标，并向响应阶段传递查询结果。
  void execute(optional_yield y) override;
  // 输出分片数，有效游标才附带时期标识和域纪元。
  void send_response() override;
  // 用操作名标识元数据日志总体信息查询。
  const char* name() const override {
    return "get_metadata_log_info";
  }
};

// 提供某一时期内单个元数据日志分片的头部信息。
class RGWOp_MDLog_ShardInfo : public RGWRESTOp {
  // 保存头部最大位置和最后更新时间，供应答阶段读取。
  RGWMetadataLogInfo info;
public:
  // 分片及所属时期由请求参数确定。
  RGWOp_MDLog_ShardInfo() {}
  // 分片头按值保存，随请求释放。
  ~RGWOp_MDLog_ShardInfo() override {}

  // 读取分片头与列举元数据日志使用同一读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_READ);
  }
  // 使用认证用户的能力验证分片查询权限。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 定位时期和分片后读取日志头。
  void execute(optional_yield y) override;
  // 通过响应状态指示所编码的头部信息是否可信。
  void send_response() override;
  // 操作名明确区分分片头和整个日志的概况。
  const char* name() const override {
    return "get_metadata_log_shard_info";
  }
};

// 请求在元数据日志分片对象上取得有期限的独占锁。
class RGWOp_MDLog_Lock : public RGWRESTOp {
public:
  // 锁身份取自请求，操作对象不保存长期持有者状态。
  RGWOp_MDLog_Lock() {}
  // 请求销毁不会主动解锁，锁由存储层维护。
  ~RGWOp_MDLog_Lock() override {}

  // 获取或续租日志锁要求元数据日志写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_WRITE);
  }
  // 校验以秒计的租期和锁身份，竞争失败返回已锁定。
  void execute(optional_yield y) override;
  // 用独立操作名区分申请锁与释放锁。
  const char* name() const override {
    return "lock_mdlog_object";
  }
};

// 使用原分片和持有者信息发起显式解锁。
class RGWOp_MDLog_Unlock : public RGWRESTOp {
public:
  // 解锁可以由独立于加锁请求的操作对象执行。
  RGWOp_MDLog_Unlock() {}
  // 对象销毁不会重试失败的解锁。
  ~RGWOp_MDLog_Unlock() override {}

  // 修改分片锁状态需要元数据日志写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_WRITE);
  }
  // 使用时期、分片、区域及持有者标识调用存储层解锁。
  void execute(optional_yield y) override;
  // 操作名标识元数据分片解锁请求。
  const char* name() const override {
    return "unlock_mdlog_object";
  }
};

// 接收已更新的元数据分片集合并提示本地同步线程。
class RGWOp_MDLog_Notify : public RGWRESTOp {
public:
  // 通知体在执行阶段按请求读取。
  RGWOp_MDLog_Notify() {}
  // 分片集合只供本次唤醒调用使用。
  ~RGWOp_MDLog_Notify() override {}

  // 触发元数据同步唤醒需要日志写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_WRITE);
  }
  // 解码并转发分片集合，不等待对应的重放任务。
  void execute(optional_yield y) override;
  // 操作名标识元数据变更通知。
  const char* name() const override {
    return "mdlog_notify";
  }
  // 向请求框架报告专用的元数据同步通知类型。
  RGWOpType get_type() override { return RGW_OP_SYNC_MDLOG_NOTIFY; }
};

// 按调用方提供的非空上界裁剪一个元数据日志分片。
class RGWOp_MDLog_Delete : public RGWRESTOp {
public:
  // 请求中指定目标时期、分片和终点。
  RGWOp_MDLog_Delete() {}
  // 裁剪结果由基类响应路径报告，无需保留日志对象。
  ~RGWOp_MDLog_Delete() override {}

  // 删除日志记录要求元数据日志写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("mdlog", RGW_CAP_WRITE);
  }
  // 解析终点的兼容名称并调用时期日志的裁剪接口。
  void execute(optional_yield y) override;
  // 操作名区分日志裁剪与元数据实体删除。
  const char* name() const override {
    return "trim_metadata_log";
  }
};

// 为数据同步端提供一页变更以及独立查询的分片时间。
class RGWOp_DATALog_List : public RGWRESTOp {
  // 本页保留完整日志记录，输出时可仅选择内层变更。
  std::vector<rgw_data_change_log_entry> entries;
  // 后端给出的续读位置，末页可能为空。
  std::string last_marker;
  // 后端以是否返回非空续读位置表示本页截断。
  bool truncated;
  // 为真时额外输出每条日志自身的编号和时间。
  bool extra_info;
  // 来自另一次分片头查询的实时时间，可能晚于本页末条。
  ceph::real_time last_update;
public:
  // 默认采用简略条目格式，等待读取结果确定是否截断。
  RGWOp_DATALog_List() : truncated(false), extra_info(false) {}
  // 响应完成后本页记录及位置字符串随操作释放。
  ~RGWOp_DATALog_List() override {}

  // 列举数据变更要求数据日志读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_READ);
  }
  // 通过当前请求用户的能力验证读取权限。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 等待列举和读头两个协程依次完成。
  void execute(optional_yield y) override;
  // 按请求格式返回条目、续读位置、分片时间与截断标志。
  void send_response() override;
  // 使用专门的操作名标识数据变更列举。
  const char* name() const override {
    return "list_data_changes_log";
  }
};

// 提供数据变更日志的逻辑分片规模。
class RGWOp_DATALog_Info : public RGWRESTOp {
  // 配置的分片总数，供对端确定需要查询的编号范围。
  unsigned num_objects;
public:
  // 执行前尚未读取分片配置。
  RGWOp_DATALog_Info() : num_objects(0) {}
  // 仅保留数值结果，无分片句柄需要关闭。
  ~RGWOp_DATALog_Info() override {}

  // 查询数据日志分片规模需要读能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_READ);
  }
  // 校验请求用户能否读取数据日志。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 读取网关配置，无需查询各分片头。
  void execute(optional_yield y) override;
  // 将逻辑分片总数写入对象数字段。
  void send_response() override;
  // 操作名标识数据日志整体概况。
  const char* name() const override {
    return "get_data_changes_log_info";
  }
};

// 查询数据日志当前后端的单个分片头。
class RGWOp_DATALog_ShardInfo : public RGWRESTOp {
  // 保存分片末端游标与更新时间，非空位置包含后端代号信息。
  RGWDataChangesLogInfo info;
public:
  // 具体分片由本次请求选择。
  RGWOp_DATALog_ShardInfo() {}
  // 读头结果由操作对象持有到应答结束。
  ~RGWOp_DATALog_ShardInfo() override {}

  // 分片头与数据变更列表共用读权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_READ);
  }
  // 使用当前请求用户的能力执行检查。
  int verify_permission(optional_yield y) override {
    return check_caps(s->user->get_caps());
  }
  // 等待读头协程结束并保留其返回状态。
  void execute(optional_yield y) override;
  // 将状态码和分片信息分别编码到响应头与正文。
  void send_response() override;
  // 用独立操作名标识分片查询。
  const char* name() const override {
    return "get_data_changes_log_shard_info";
  }
};

// 接收以字符串键表示变更的旧版数据通知。
class RGWOp_DATALog_Notify : public RGWRESTOp {
public:
  // 来源区域和分片集合均由本次请求提供。
  RGWOp_DATALog_Notify() {}
  // 通知集合在执行阶段转交，不在请求销毁时等待同步线程。
  ~RGWOp_DATALog_Notify() override {}

  // 唤醒数据同步线程需要数据日志写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_WRITE);
  }
  // 为旧版键补上第零代，再按来源区域请求唤醒。
  void execute(optional_yield y) override;
  // 操作名区分旧版与带代号的通知。
  const char* name() const override {
    return "datalog_notify";
  }
  // 向框架报告旧版数据同步通知类型。
  RGWOpType get_type() override { return RGW_OP_SYNC_DATALOG_NOTIFY; }
};

// 接收携带键与日志代号的新版数据通知。
class RGWOp_DATALog_Notify2 : public RGWRESTOp {
  // 当前执行路径使用局部分片集合，没有用此单项成员接收通知。
  rgw_data_notify_entry data_notify;
public:
  // 新版请求在执行时解析完整通知体。
  RGWOp_DATALog_Notify2() {}
  // 请求结束时无需等待各分片重放。
  ~RGWOp_DATALog_Notify2() override {}

  // 新版与旧版通知要求相同的数据日志写能力。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_WRITE);
  }
  // 直接解码分片到变更项集合的映射，保留发送方提供的代号。
  void execute(optional_yield y) override;
  // 用专用操作名识别新版数据通知。
  const char* name() const override {
    return "datalog_notify2";
  }
  // 向框架报告带代号的数据同步通知类型。
  RGWOpType get_type() override { return RGW_OP_SYNC_DATALOG_NOTIFY2; }
};

// 将指定数据日志分片裁剪到请求给出的游标。
class RGWOp_DATALog_Delete : public RGWRESTOp {
public:
  // 目标分片和终点在执行时解析。
  RGWOp_DATALog_Delete() {}
  // 裁剪协程在执行阶段等待完成，无需析构时接管。
  ~RGWOp_DATALog_Delete() override {}

  // 裁剪数据变更日志需要写权限。
  int check_caps(const RGWUserCaps& caps) override {
    return caps.check_cap("datalog", RGW_CAP_WRITE);
  }
  // 校验分片及非空终点，等待后端按代裁剪。
  void execute(optional_yield y) override;
  // 操作名区分数据日志裁剪和数据对象删除。
  const char* name() const override {
    return "trim_data_changes_log";
  }
};

// 复用对象网关的认证流程，按请求方法分派日志操作。
class RGWHandler_Log : public RGWHandler_Auth_S3 {
protected:
  // 按类型、分片号及查询标志选择列表、概况或同步状态。
  RGWOp *op_get() override;
  // 为三种日志分别创建对应的裁剪操作。
  RGWOp *op_delete() override;
  // 接受元数据分片锁请求及元数据或数据变更通知。
  RGWOp *op_post() override;

  // 此阶段跳过桶权限读取，各具体操作仍校验日志能力。
  int read_permissions(RGWOp*, optional_yield) override {
    return 0;
  }
public:
  // 沿用认证处理器的构造方式接收认证策略注册表。
  using RGWHandler_Auth_S3::RGWHandler_Auth_S3;
  // 请求处理结束后由框架释放处理器。
  ~RGWHandler_Log() override = default;
};

// 为管理接口下的日志资源创建请求处理器。
class RGWRESTMgr_Log : public RGWRESTMgr {
public:
  // 注册资源时无需绑定某个具体日志分片。
  RGWRESTMgr_Log() = default;
  // 管理器自身不持有单次请求的日志状态。
  ~RGWRESTMgr_Log() override = default;

  // 为每次请求传入认证策略，实际操作留到方法分派时选择。
  RGWHandler_REST* get_handler(rgw::sal::Driver* driver,
			       req_state* const,
                               const rgw::auth::StrategyRegistry& auth_registry,
                               const std::string& frontend_prefixes) override {
    // 将新处理器交给请求框架管理。
    return new RGWHandler_Log(auth_registry);
  }
};
