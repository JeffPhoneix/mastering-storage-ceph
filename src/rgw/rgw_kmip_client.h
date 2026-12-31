// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

class DoutPrefixProvider;
class RGWKMIPManager;

// 一次请求共用一个收发对象，调用方须保持它和借入参数存活到工作线程处理结束。
class RGWKMIPTransceiver {
public:
  // 操作决定载荷类型，当前工作线程只构造前三种请求。
  enum kmip_operation {
    // 请求服务端创建对称密钥。
    CREATE,
    // 用名称查找候选唯一标识。
    LOCATE,
    // 按唯一标识取得原始密钥。
    GET,
    // 属性读取仅保留枚举，提交时会被拒绝。
    GET_ATTRIBUTES,
    // 属性列表同样没有请求编码分支。
    GET_ATTRIBUTE_LIST,
    // 删除操作目前也会返回参数错误。
    DESTROY
  };
  // 借用本次网关请求关联的运行上下文。
  CephContext *cct;
  // 工作线程据此选择请求载荷和预期响应。
  kmip_operation operation;
  // 创建或查找使用的名称，内存由调用者保留。
  char *name = 0;
  // 获取密钥时借用上一步选定的唯一标识。
  char *unique_id = 0;
  // output - must free
  // 收发对象拥有服务端返回的单个标识副本。
  char *out = 0;    // unique_id, several
  // 查找结果可能为空或包含多个同名对象。
  struct {    // unique_ids, locate
    // 每个标识单独分配，指针数组以空指针结束。
    char **strings;
    // 实际命中数不包含末尾哨兵。
    int string_count;
  } outlist[1] = {{0, 0}};
  // 获取结果按二进制处理，允许密钥含零字节。
  struct {    // key, get
    // 析构时先擦除再释放这份密钥副本。
    unsigned char *data;
    // 密钥字节数同时限定复制和擦除范围。
    int keylen;
  } outkey[1] = {0, 0};
  // end must free
  // 工作线程写入操作结果，初值为尚未得到结果的占位错误。
  int ret;
  // 正常收尾在通知等待者前置位。
  bool done;
  // 正常收发期间保护单次请求的结果写入和等待前复查。
  ceph::mutex lock = ceph::make_mutex("rgw_kmip_req::lock");
  // 只唤醒等待本次操作的调用者，区别于管理器的队列通知。
  ceph::condition_variable cond;

  // 即使传入协程上下文，当前实现也会阻塞线程。
  int wait(const DoutPrefixProvider* dpp, optional_yield y);
  // 初始没有输出，等待状态与返回码分开记录。
  RGWKMIPTransceiver(CephContext * const cct,
    kmip_operation operation)
  : cct(cct),
    operation(operation),
    ret(-EDOM),
    done(false)
  {}
  // 释放各类输出副本，不接管输入名称或标识。
  ~RGWKMIPTransceiver();

  // 仅将自身交给管理器排队，返回零不代表远端成功。
  int send();
  // 入队失败直接返回，否则等待工作线程写回结果。
  int process(const DoutPrefixProvider* dpp, optional_yield y);
};

// 将调用方的收发对象交给具体的后台执行器。
class RGWKMIPManager {
protected:
  // 工作线程和连接池共用的网关配置来源。
  CephContext *cct;
  // 基类保留启动标志，当前实现以工作线程指针判断重复启动。
  bool is_started = false;
  // 仅借用上下文，工作线程由具体实现创建。
  RGWKMIPManager(CephContext *cct) : cct(cct) {};
public:
  // 清理入口通过基类指针销毁已停止的管理器。
  virtual ~RGWKMIPManager() { };
  // 开始接收并消费排队的操作。
  virtual int start() = 0;
  // 请求退出并等待工作线程完成收尾。
  virtual void stop() = 0;
  // 接收请求指针，调用者仍持有收发对象。
  virtual int add_request(RGWKMIPTransceiver*) = 0;
};

// 安装并启动管理器，清理时会删除传入实例。
void rgw_kmip_client_init(RGWKMIPManager &);
// 在网关停止使用客户端后调用一次。
void rgw_kmip_client_cleanup();
