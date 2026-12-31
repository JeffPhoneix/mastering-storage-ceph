// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_op.h"
#include "rgw_rest_info.h"
#include "rgw_sal.h"

#define dout_subsys ceph_subsys_rgw

// 该管理操作只公开当前驱动能提供的后端标识。
class RGWOp_Info_Get : public RGWRESTOp {

public:
  // 请求关联由公共操作初始化流程建立。
  RGWOp_Info_Get() {}

  // 公共权限检查将认证用户的能力集传到这里。
  int check_caps(const RGWUserCaps& caps) override {
    // info 的读能力控制后端名称和集群标识的查询。
    return caps.check_cap("info", RGW_CAP_READ);
  }
  // 直接向本次请求的输出流写入后端信息。
  void execute(optional_yield y) override;

  // 记录查询时使用此操作名。
  const char* name() const override { return "get_info"; }
};

// 在执行阶段构造并发送后端列表。
void RGWOp_Info_Get::execute(optional_yield y) {
  // 使用与当前请求响应格式一致的格式化器。
  Formatter *formatter = flusher.get_formatter();
  // 先提交成功状态，后续完成阶段不会再补发状态头。
  flusher.start(0);

  /* extensible array of general info sections, currently only
   * storage backend is defined:
   * {"info":{"storage_backends":[{"name":"rados","cluster_id":"75d1938b-2949-4933-8386-fb2d1449ff03"}]}}
   */
  // 最外层对象承载具名的 info 节点。
  formatter->open_object_section("dummy");
  formatter->open_object_section("info");
  // 即使只有一个可访问后端，协议仍用数组表示。
  formatter->open_array_section("storage_backends");
  // for now, just return the backend that is accessible
  formatter->open_object_section("dummy");
  // 驱动名标识存储实现，集群标识区分具体实例。
  formatter->dump_string("name", driver->get_name());
  // 将本操作的日志上下文和可让出执行权的参数传给驱动。
  formatter->dump_string("cluster_id", driver->get_cluster_id(this, y));
  // 依次结束后端项、数组、信息节点和外层对象。
  formatter->close_section();
  formatter->close_section();
  formatter->close_section();
  formatter->close_section();

  // 把已闭合的响应体交给客户端输出。
  flusher.flush();
} /* RGWOp_Info_Get::execute */

// 资源匹配后无需进一步按查询参数分派。
RGWOp *RGWHandler_Info::op_get()
{
  // 返回新操作供框架绑定请求并执行鉴权。
  return new RGWOp_Info_Get;
}
