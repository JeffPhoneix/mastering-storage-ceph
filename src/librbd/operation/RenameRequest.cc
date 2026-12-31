// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/operation/RenameRequest.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/rados/librados.hpp"
#include "librbd/ImageCtx.h"
#include "librbd/internal.h"
#include "librbd/Utils.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::operation::RenameRequest: "

namespace librbd {
namespace operation {

namespace {

template <typename I>
std::ostream& operator<<(std::ostream& os,
                         const typename RenameRequest<I>::State& state) {
  switch(state) {
  case RenameRequest<I>::STATE_READ_DIRECTORY:
    os << "READ_DIRECTORY";
    break;
  case RenameRequest<I>::STATE_READ_SOURCE_HEADER:
    os << "READ_SOURCE_HEADER";
    break;
  case RenameRequest<I>::STATE_WRITE_DEST_HEADER:
    os << "WRITE_DEST_HEADER";
    break;
  case RenameRequest<I>::STATE_UPDATE_DIRECTORY:
    os << "UPDATE_DIRECTORY";
    break;
  case RenameRequest<I>::STATE_REMOVE_SOURCE_HEADER:
    os << "REMOVE_SOURCE_HEADER";
    break;
  default:
    os << "UNKNOWN (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

} // anonymous namespace

// 按格式确定随名称变化的对象，保留源对象名供最后清理。
template <typename I>
RenameRequest<I>::RenameRequest(I &image_ctx, Context *on_finish,
				const std::string &dest_name)
  : Request<I>(image_ctx, on_finish), m_dest_name(dest_name),
    // 旧格式移动镜像头，新格式只移动名称到镜像标识的映射对象。
    m_source_oid(image_ctx.old_format ? util::old_header_name(image_ctx.name) :
                                        util::id_obj_name(image_ctx.name)),
    // 目标使用同一命名规则，新格式按标识命名的镜像头保持不变。
    m_dest_oid(image_ctx.old_format ? util::old_header_name(dest_name) :
                                      util::id_obj_name(dest_name)) {
}

// 按镜像格式选择首次读取的位置。
template <typename I>
void RenameRequest<I>::send_op() {
  I &image_ctx = this->m_image_ctx;
  // 旧格式头对象由名称直接确定，外层已安排暂停观察。
  if (image_ctx.old_format) {
    send_read_source_header();
    return;
  }
  // 新格式先用稳定标识查目录，避免使用过时的缓存名称。
  send_read_directory();
}

// 解释异步结果，并在各次对象操作之间推进重命名。
template <typename I>
bool RenameRequest<I>::should_complete(int r) {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << ": state=" << m_state << ", "
                << "r=" << r << dendl;
  // 先应用阶段特有的错误规则，再判断是否终止。
  r = filter_return_code(r);
  // 未过滤的错误停止后续操作，目录更新失败时这里不删除新对象。
  if (r < 0) {
    // 名称冲突单独记录，仍作为错误结束。
    if (r == -EEXIST) {
      ldout(cct, 1) << "image already exists" << dendl;
    } else {
      lderr(cct) << "encountered error: " << cpp_strerror(r) << dendl;
    }
    return true;
  }

  // 只有目录反查阶段需要解码源名称。
  if (m_state == STATE_READ_DIRECTORY) {
    std::string name;
    auto it = m_source_name_bl.cbegin();
    // 从上次读取缓冲区还原目录中当前的镜像名。
    r = cls_client::dir_get_name_finish(&it, &name);
    // 解码失败会终止推进，但基类仍按原始异步返回值过滤结果。
    if (r < 0) {
      lderr(cct) << "could not read directory: " << cpp_strerror(r) << dendl;
      return true;
    }
    bool update = false;
    {
      // 在镜像读锁下比较缓存名称，调用更新接口前释放读锁。
      std::shared_lock image_locker{image_ctx.image_lock};
      update = image_ctx.name != name;
    }
    // 如果其他操作已改名，后续读取和清理都应使用目录中的名称。
    if (update) {
      // 更新接口内部会重新获取所有权读锁和镜像写锁。
      image_ctx.set_image_name(name);
      // 重新计算源标识对象名，避免误删旧缓存指向的对象。
      m_source_oid = util::id_obj_name(name);
    }
  // 目录写成功后才能让本地上下文改用新名称。
  } else if (m_state == STATE_UPDATE_DIRECTORY) {
    // update in-memory name before removing source header
    apply();
  // 旧对象清理已经返回，无需再派发请求。
  } else if (m_state == STATE_REMOVE_SOURCE_HEADER) {
    return true;
  }

  // 为下一阶段重新取得本地所有权读锁，不跨异步等待持有。
  std::shared_lock owner_lock{image_ctx.owner_lock};
  switch (m_state) {
  case STATE_READ_DIRECTORY:
    // 名称校准后读取实际源对象。
    send_read_source_header();
    break;
  case STATE_READ_SOURCE_HEADER:
    // 以读取到的完整内容创建目标对象。
    send_write_destination_header();
    break;
  case STATE_WRITE_DEST_HEADER:
    // 目标已就绪才允许切换目录。
    send_update_directory();
    break;
  case STATE_UPDATE_DIRECTORY:
    // 本地名称已切换，使用保留的旧对象名清理。
    send_remove_source_header();
    break;
  default:
    // 终态应在上方返回，其他未识别状态无法继续。
    ceph_abort();
    break;
  }
  // 返回假让基类等待刚刚发出的异步操作。
  return false;
}

// 结合操作阶段解释对象缺失和删除错误。
template <typename I>
int RenameRequest<I>::filter_return_code(int r) const {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;

  // 源读取缺失时需要区分重放竞争与实际缺失。
  if (m_state == STATE_READ_SOURCE_HEADER && r == -ENOENT) {
    // 共享锁下核对当前名称是否已是目标名称。
    std::shared_lock image_locker{image_ctx.image_lock};
    // 已切换到目标名时以名称存在提示重复重放。
    if (image_ctx.name == m_dest_name) {
      // signal that replay raced with itself
      return -EEXIST;
    }
  // 删除失败发生在目录切换之后，不再改变重命名结果。
  } else if (m_state == STATE_REMOVE_SOURCE_HEADER && r < 0) {
    // 源对象已不存在无需警告，其他错误可能留下旧对象。
    if (r != -ENOENT) {
      lderr(cct) << "warning: couldn't remove old source object ("
                 << m_source_oid << ")" << dendl;
    }
    // 将清理阶段的负值统一归为成功。
    return 0;
  }
  // 未满足特殊条件时保留原始错误。
  return r;
}

// 通过镜像标识读取新格式目录中的权威名称。
template <typename I>
void RenameRequest<I>::send_read_directory() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 先记录回调阶段，确保返回数据按目录名称解码。
  m_state = STATE_READ_DIRECTORY;

  librados::ObjectReadOperation op;
  // 以稳定标识反查，避免依赖可能过期的名称。
  cls_client::dir_get_name_start(&op, image_ctx.id);

  auto comp = this->create_callback_completion();
  // 将目录响应保留在请求内，供完成阶段解码。
  int r = image_ctx.md_ctx.aio_operate(RBD_DIRECTORY, comp, &op,
                                       &m_source_name_bl);
  // 只断言提交成功，回调仍持有完成所需的引用。
  ceph_assert(r == 0);
  comp->release();
}

// 读取后续需要原样复制的名称关联对象。
template <typename I>
void RenameRequest<I>::send_read_source_header() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 标记源读取阶段，使缺失错误能按重放规则判断。
  m_state = STATE_READ_SOURCE_HEADER;

  librados::ObjectReadOperation op;
  // 从偏移零读到对象结尾，长度零在此表示读取余下全部内容。
  op.read(0, 0, NULL, NULL);

  // TODO: old code read omap values but there are no omap values on the
  //       old format header nor the new format id object
  librados::AioCompletion *rados_completion = this->create_callback_completion();
  // 保存完整源内容，等待回调确认成功后再创建目标。
  int r = image_ctx.md_ctx.aio_operate(m_source_oid, rados_completion, &op,
                                       &m_header_bl);
  ceph_assert(r == 0);
  // 放掉源读取句柄的本地引用。
  rados_completion->release();
}

// 将排他创建与全量写入合并到同一个目标对象操作。
template <typename I>
void RenameRequest<I>::send_write_destination_header() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 目标写入回调成功后才会修改目录。
  m_state = STATE_WRITE_DEST_HEADER;

  librados::ObjectWriteOperation op;
  // 排他创建防止覆盖在上层查重后抢先出现的同名对象。
  op.create(true);
  // 用源对象内容完整初始化新名称对应的对象。
  op.write_full(m_header_bl);

  librados::AioCompletion *rados_completion = this->create_callback_completion();
  // 向目标对象提交组合操作，冲突由异步结果报告。
  int r = image_ctx.md_ctx.aio_operate(m_dest_oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 提交方释放引用，目录仍需等待目标写成功。
  rados_completion->release();
}

// 目标对象准备好后，在目录内执行名称切换。
template <typename I>
void RenameRequest<I>::send_update_directory() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 此阶段完成才会应用本地名称变更。
  m_state = STATE_UPDATE_DIRECTORY;

  librados::ObjectWriteOperation op;
  // 旧格式用同一条目录更新命令流增加新键并移除旧键。
  if (image_ctx.old_format) {
    bufferlist cmd_bl;
    bufferlist empty_bl;
    // 编码新增目标名的命令，旧格式目录值为空。
    encode(static_cast<__u8>(CEPH_OSD_TMAP_SET), cmd_bl);
    encode(m_dest_name, cmd_bl);
    encode(empty_bl, cmd_bl);
    // 继续编码删除源名称的命令。
    encode(static_cast<__u8>(CEPH_OSD_TMAP_RM), cmd_bl);
    encode(image_ctx.name, cmd_bl);
    // 将两步修改放进一次目录对象更新。
    op.tmap_update(cmd_bl);
  } else {
    // 新格式带上镜像标识，供服务端校验源名称归属。
    cls_client::dir_rename_image(&op, image_ctx.name, m_dest_name,
                                 image_ctx.id);
  }

  librados::AioCompletion *rados_completion = this->create_callback_completion();
  // 只修改共享目录对象，先前创建的目标对象不在这次操作内。
  int r = image_ctx.md_ctx.aio_operate(RBD_DIRECTORY, rados_completion, &op);
  ceph_assert(r == 0);
  // 释放句柄引用，实际目录切换结果由回调判断。
  rados_completion->release();
}

// 目录和本地名称都已切换，最后清理旧对象。
template <typename I>
void RenameRequest<I>::send_remove_source_header() {
  I &image_ctx = this->m_image_ctx;
  CephContext *cct = image_ctx.cct;
  ldout(cct, 5) << this << " " << __func__ << dendl;
  // 标明后续错误属于可容忍的清理阶段。
  m_state = STATE_REMOVE_SOURCE_HEADER;

  librados::ObjectWriteOperation op;
  // 删除整个旧名称对象，镜像数据对象不受影响。
  op.remove();

  librados::AioCompletion *rados_completion = this->create_callback_completion();
  // 使用请求保留的源对象名，避免按更新后的名称删除目标。
  int r = image_ctx.md_ctx.aio_operate(m_source_oid, rados_completion, &op);
  ceph_assert(r == 0);
  // 异步删除结果仍需经过清理阶段的错误过滤。
  rados_completion->release();
}

// 在目录更新成功后同步内存中的镜像名称。
template <typename I>
void RenameRequest<I>::apply() {
  I &image_ctx = this->m_image_ctx;
  // 由镜像上下文按锁顺序更新名称，旧格式还会改写头对象标识。
  image_ctx.set_image_name(m_dest_name);
}

} // namespace operation
} // namespace librbd

template class librbd::operation::RenameRequest<librbd::ImageCtx>;
