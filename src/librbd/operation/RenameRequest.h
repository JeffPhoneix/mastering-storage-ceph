// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_RENAME_REQUEST_H
#define CEPH_LIBRBD_RENAME_REQUEST_H

#include "librbd/operation/Request.h"
#include <string>

class Context;

namespace librbd {

class ImageCtx;

namespace operation {

// 先准备新名称对应的对象，再切换目录并清理旧名称。
template <typename ImageCtxT = ImageCtx>
class RenameRequest : public Request<ImageCtxT>
{
public:
  /**
   * Rename goes through the following state machine:
   *
   * @verbatim
   *
   * <start>
   *    |
   *    v
   * STATE_READ_DIRECTORY
   *    |
   *    v
   * STATE_READ_SOURCE_HEADER
   *    |
   *    v
   * STATE_WRITE_DEST_HEADER
   *    |
   *    v
   * STATE_UPDATE_DIRECTORY
   *    |
   *    v
   * STATE_REMOVE_SOURCE_HEADER
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   *
   */
  // 阶段同时决定下一步操作和错误码的解释。
  enum State {
    // 新格式按稳定的镜像标识反查源名称。
    STATE_READ_DIRECTORY,
    // 读取旧格式镜像头或新格式名称对应的标识对象。
    STATE_READ_SOURCE_HEADER,
    // 排他创建目标对象并复制源内容。
    STATE_WRITE_DEST_HEADER,
    // 在目录对象中将源名称切换到目标名称。
    STATE_UPDATE_DIRECTORY,
    // 目录已切换，剩余工作是删除旧名称对象。
    STATE_REMOVE_SOURCE_HEADER
  };

  // 固定目标名称，并按镜像格式推导两端对象名。
  RenameRequest(ImageCtxT &image_ctx, Context *on_finish,
                const std::string &dest_name);

protected:
  // 旧格式跳过目录反查，新格式先校准源名称。
  void send_op() override;
  // 处理当前阶段的完成事件并派发下一次操作。
  bool should_complete(int r) override;
  // 区分重放冲突与目录切换后的非致命清理错误。
  int filter_return_code(int r) const override;

  // 通过操作编号和目标名称记录重命名意图。
  journal::Event create_event(uint64_t op_tid) const override {
    return journal::RenameEvent(op_tid, m_dest_name);
  }

private:
  // 目标镜像名，用于目录更新和本地名称切换。
  std::string m_dest_name;

  // 旧名称对应的对象标识，新格式反查后可能修正。
  std::string m_source_oid;
  // 新名称对应的对象标识，排他创建以防覆盖。
  std::string m_dest_oid;

  // 每次提交前写入阶段供完成回调判别。
  State m_state = STATE_READ_DIRECTORY;

  // 保存目录按镜像标识反查名称的编码响应。
  bufferlist m_source_name_bl;
  // 保存源对象内容，直接用于目标对象全量写入。
  bufferlist m_header_bl;

  // 读取新格式目录中的当前名称。
  void send_read_directory();
  // 取回后续复制所需的完整对象内容。
  void send_read_source_header();
  // 独占创建目标并写入源内容。
  void send_write_destination_header();
  // 按格式选择旧式目录命令或对象类重命名。
  void send_update_directory();
  // 删除先前记录的源对象，不再从当前名称推导。
  void send_remove_source_header();

  // 将已成功切换的目录名称同步到镜像上下文。
  void apply();
};

} // namespace operation
} // namespace librbd

extern template class librbd::operation::RenameRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_RENAME_REQUEST_H
