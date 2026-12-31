// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2023 IBM
 *
 * See file COPYING for licensing information.
 */

#pragma once

#include "include/common_fwd.h"
#include "common/Thread.h"
#include "rgw_frontend.h"
#include "rgw_op.h"

#include "arrow/status.h"


namespace rgw::flight {

// 内存目录用无符号编号标识已登记的 Flight 数据集。
using FlightKey = uint32_t;
// 保留零值表示空的目录键。
extern const FlightKey null_flight_key;

// 前端创建并管理的 Arrow 服务实现。
class FlightServer;

// 将独立的 Arrow Flight 服务接入网关前端生命周期。
class FlightFrontend : public RGWFrontend {

  // 创建服务线程时使用的名称。
  static constexpr std::string_view server_thread_name =
    "Arrow Flight Server thread";

  // 借用共享环境，向对象读取路径公开服务和目录指针。
  RGWProcessEnv& env;
  // 承载阻塞式服务循环，由 join 等待退出。
  std::thread flight_thread;
  // 保留前端配置指针，实际监听端口由构造参数给出。
  RGWFrontendConfig* config;
  // 非正值在初始化时替换为服务默认端口。
  int port;

  // 用驱动上下文为服务和目录提供统一日志前缀。
  const DoutPrefix dp;

public:

  // 构造时创建目录和服务，初始化时才解析本地监听地址。
  // port <= 0 means let server decide; typically 8077
  FlightFrontend(RGWProcessEnv& env,
		 RGWFrontendConfig* config,
		 int port = -1);
  // 服务线程退出后释放服务和目录，并清空环境中的指针。
  ~FlightFrontend() override;
  // 准备本地传输地址，地址或服务初始化失败时返回无效参数。
  int init() override;
  // 启动服务线程，线程创建成功后即可返回。
  int run() override;
  // 请求关闭服务并在关闭请求成功后等待服务停止。
  void stop() override;
  // 回收已启动的服务线程。
  void join() override;

  // 域配置更新时保持 Flight 服务运行。
  void pause_for_new_config() override;
  // 恢复通知不会重新创建服务实例。
  void unpause_with_new_config() override;
}; // class FlightFrontend

// 在对象读取链中收集文件元数据，成功时登记可供 Flight 查询的数据集。
class FlightGetObj_Filter : public RGWGetObj_Filter {

  // 从原请求的共享环境取得内存目录。
  const RGWProcessEnv& penv;
  // 记录当前过滤器读取和清理过程的日志上下文。
  const DoutPrefix dp;
  // 当前登记路径使用同名局部变量接收键，未写入此成员。
  FlightKey key;
  // 累计各次回调声明的字节数，从零开始。
  uint64_t current_offset;
  // 取自请求的对象字节数，用于触发文件解析。
  uint64_t expected_size;
  // 登记时保留请求解码后的资源路径。
  std::string uri;
  // 保存源桶所属租户，供后续定位桶。
  std::string tenant_name;
  // 保存请求对应的桶名。
  std::string bucket_name;
  // 保存源对象键，供后续通过目录记录重新访问对象。
  rgw_obj_key object_key;
  // 读回文件元数据和析构删除时使用同一路径。
  std::string temp_file_name;
  // 顺序接收各批对象数据，解析前关闭输出流。
  std::ofstream temp_file;
  // 初始表示尚未完成，解析后保存 Arrow 返回的状态。
  arrow::Status schema_status;
  // 保留原请求用户供后续取数使用，不能据此认定另一次调用已通过认证。
  rgw_user user_id; // TODO: this should be removed when we do
  // proper flight authentication

public:

  // 从请求快照保存登记信息，并把原过滤器接为下一跳。
  FlightGetObj_Filter(const req_state* request, RGWGetObj_Filter* next);
  // 即使未收到完整对象也尝试关闭并删除临时文件。
  ~FlightGetObj_Filter();

  // 旁路提取模式后继续传递原缓冲、偏移和长度，返回下一层结果。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override;
#if 0
  // this would allow the range to be modified if necessary;
  int fixup_range(off_t& ofs, off_t& end) override;
#endif
};

} // namespace rgw::flight
