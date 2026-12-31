// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_GET_METADATA_REQUEST_H
#define CEPH_LIBRBD_IMAGE_GET_METADATA_REQUEST_H

#include "include/common_fwd.h"
#include "include/rados/librados.hpp"
#include "include/rbd/librbd.hpp"
#include <string>
#include <map>

class Context;

namespace librbd {

struct ImageCtx;

namespace image {

// 从指定对象分页收集元数据，允许多次请求向同一结果表补充键值。
template <typename ImageCtxT = ImageCtx>
class GetMetadataRequest {
public:
  // 按键排序并保留二进制值，重复键沿用已有内容。
  typedef std::map<std::string, bufferlist> KeyValues;

  // 调用方提供起始游标和过滤条件，并保持结果表有效至回调。
  static GetMetadataRequest* create(
      IoCtx &io_ctx, const std::string &oid, bool filter_internal,
      const std::string& filter_key_prefix, const std::string& last_key,
      uint32_t max_results, KeyValues* key_values, Context *on_finish) {
    return new GetMetadataRequest(io_ctx, oid, filter_internal,
                                  filter_key_prefix, last_key, max_results,
                                  key_values, on_finish);
  }

  // 复制分页参数，借用外层结果表以便跨页累积。
  GetMetadataRequest(
      IoCtx &io_ctx, const std::string &oid, bool filter_internal,
      const std::string& filter_key_prefix, const std::string& last_key,
      uint32_t max_results, KeyValues* key_values, Context *on_finish);

  // 从起始键之后开始列举，结束时自行销毁。
  void send();

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |     /-------\
   *    |     |       |
   *    v     v       |
   * METADATA_LIST ---/
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */
  // 持有目标元数据池及命名空间的访问上下文。
  librados::IoCtx m_io_ctx;
  // 可以指向镜像头，也可以指向池级信息对象。
  std::string m_oid;
  // 为真时排除内部保留前缀的键。
  bool m_filter_internal;
  // 非空时只接收以此字符串开头的键。
  std::string m_filter_key_prefix;
  // 上次原始页的末键，下一页不重复包含它。
  std::string m_last_key;
  // 结果表条目数上限，零表示不限总量。
  uint32_t m_max_results;
  // 由调用方持有，已有条目也计入限额。
  KeyValues* m_key_values;
  // 所有页结束或遇到不可忽略错误后通知一次。
  Context* m_on_finish;

  // 从目标池上下文取得的运行环境。
  CephContext* m_cct;
  // 当前页尚未解码的对象应答。
  bufferlist m_out_bl;
  // 本轮向服务端请求的条目数，用来识别短页。
  uint32_t m_expected_results = 0;

  // 依据剩余额度提交下一页读取。
  void metadata_list();
  // 解码并过滤当前页，再判断是否需要续读。
  void handle_metadata_list(int r);

  // 返回最终状态，保留已经写入结果表的条目。
  void finish(int r);

};

} //namespace image
} //namespace librbd

extern template class librbd::image::GetMetadataRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_GET_METADATA_REQUEST_H
