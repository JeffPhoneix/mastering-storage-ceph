// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "rgw_sync_module.h"

// 描述索引字段类型，生成映射时再按服务端版本选择字符串表示。
enum class ESType {
  /* string datatypes */
  // 旧版字符串在新版映射中按分词设置转换。
  String, /* Deprecated Since 5.X+ */
  // 需要分词检索的文本使用此类型。
  Text,
  // 对象名等按原值匹配的字段默认使用关键字。
  Keyword,

  /* Numeric Types */
  // 对象字节数、版本代次和整数元数据使用长整数。
  Long, Integer, Short, Byte, Double, Float, Half_Float, Scaled_Float,

  /* Date Type */
  // 修改时间和自定义日期另带可接受的时间格式。
  Date,

  /* Boolean */
  Boolean,

  /* Binary; Must Be Base64 Encoded */
  Binary,

  /* Range Types */
  Integer_Range, Float_Range, Long_Range, Double_Range, Date_Range,

  /* A Few Specialized Types */
  Geo_Point,
  Ip
};


// 供站点以 elasticsearch 类型创建元数据索引实例。
class RGWElasticSyncModule : public RGWSyncModule {
public:
  RGWElasticSyncModule() {}
  // 此站点只接收索引更新，不作为数据复制源。
  bool supports_data_export() override {
    return false;
  }
  // 创建实例时读取配置，远端版本探测留给同步协程。
  int create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) override;
};

class RGWElasticDataSyncModule;
class RGWRESTConn;

// 同步写入和元数据搜索通过同一实例定位索引。
class RGWElasticSyncModuleInstance : public RGWSyncModuleInstance {
  // 实例独占数据处理器，访问接口只向外借出指针。
  std::unique_ptr<RGWElasticDataSyncModule> data_handler;
public:
  // 以站点配置构造处理器和搜索连接。
  RGWElasticSyncModuleInstance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config);
  // 返回供数据日志驱动调用的对象事件处理器。
  RGWDataSyncModule *get_data_handler() override;
  // 仅替换 S3 管理器，替换时会释放原管理器。
  RGWRESTMgr *get_rest_filter(int dialect, RGWRESTMgr *orig) override;
  // 查询路径可借用同步端的连接。
  RGWRESTConn *get_rest_conn();
  // 返回索引根路径，搜索调用方自行拼接查询后缀。
  std::string get_index_path();
  // 返回共享请求头的引用，其中可能含认证信息。
  std::map<std::string, std::string>& get_request_headers();
  // 这里允许用户写入，与模块的数据导出能力分别判断。
  bool supports_user_writes() override {
    return true;
  }
};
