// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_OBJECT_REQUEST_H
#define CEPH_LIBRBD_IO_OBJECT_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/neorados/RADOS.hpp"
#include "include/rados/librados.hpp"
#include "common/zipkin_trace.h"
#include "librbd/ObjectMap.h"
#include "librbd/Types.h"
#include "librbd/io/Types.h"
#include <map>

class Context;
class ObjectExtent;

namespace neorados { struct WriteOp; }

namespace librbd {

struct ImageCtx;

namespace io {

struct AioCompletion;
template <typename> class CopyupRequest;

/**
 * This class represents an I/O operation to a single RBD data object.
 * Its subclasses encapsulate logic for dealing with special cases
 * for I/O due to layering.
 */
// 单个数据对象上的请求负责处理克隆关系，结束时通知上层并自行释放。
template <typename ImageCtxT = ImageCtx>
class ObjectRequest {
public:
  // 构造普通写，保留独占创建标志和可选的对象版本条件。
  static ObjectRequest* create_write(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      ceph::bufferlist&& data, IOContext io_context, int op_flags,
      int write_flags, std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, Context *completion);
  // 构造丢弃请求，由对象范围与克隆约束决定实际动作。
  static ObjectRequest* create_discard(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      uint64_t object_len, IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, Context *completion);
  // 构造重复写，覆盖字节数与模式长度分别传入。
  static ObjectRequest* create_write_same(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      uint64_t object_len, ceph::bufferlist&& data, IOContext io_context,
      int op_flags, const ZTracer::Trace &parent_trace, Context *completion);
  // 构造比较写，允许调用方接收首次失配的镜像位置。
  static ObjectRequest* create_compare_and_write(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      ceph::bufferlist&& cmp_data, ceph::bufferlist&& write_data,
      IOContext io_context, uint64_t *mismatch_offset, int op_flags,
      const ZTracer::Trace &parent_trace, Context *completion);

  // 绑定对象编号、快照上下文和本次请求的完成回调。
  ObjectRequest(ImageCtxT *ictx, uint64_t objectno, IOContext io_context,
                const char *trace_name, const ZTracer::Trace &parent_trace,
                Context *completion);
  // 请求释放时结束对象级跟踪区间。
  virtual ~ObjectRequest() {
    m_trace.event("finish");
  }

  // 将镜像的对象大小和分配策略附加到写操作。
  static void add_write_hint(ImageCtxT& image_ctx,
                             neorados::WriteOp *wr);

  // 由具体类型启动异步流程，结束后请求指针失效。
  virtual void send() = 0;

  // 返回最近一次范围计算是否发现该对象与父数据重叠。
  bool has_parent() const {
    return m_has_parent;
  }

  // 返回实际操作名称，丢弃可细分为不同动作。
  virtual const char *get_op_type() const = 0;

protected:
  // 在镜像锁内反向映射整对象，并按读写路径裁剪父范围。
  bool compute_parent_extents(Extents *parent_extents, ImageArea *area,
                              bool read_request);

  // 借用镜像的布局、对象映射及异步执行器。
  ImageCtxT *m_ictx;
  // 镜像内的数据对象编号，区别于对象内字节偏移。
  uint64_t m_object_no;
  // 持有本请求使用的读快照及写快照上下文。
  IOContext m_io_context;
  // 终态只通知一次，交由上层继续收尾。
  Context *m_completion;
  // 从上层继承的对象操作跟踪上下文。
  ZTracer::Trace m_trace;

  // 将可立即确定的结果投递到镜像执行器。
  void async_finish(int r);
  // 传递状态后销毁自身，调用处必须停止访问成员。
  void finish(int r);

private:
  // 初始未确认重叠，每次重算父范围时重新设置。
  bool m_has_parent = false;
};

// 先读子对象，缺失时按读标志决定是否回退到父镜像。
template <typename ImageCtxT = ImageCtx>
class ObjectReadRequest : public ObjectRequest<ImageCtxT> {
public:
  // 创建尚未发出的读请求，输出容器由上层持有。
  static ObjectReadRequest* create(
      ImageCtxT *ictx, uint64_t objectno, ReadExtents* extents,
      IOContext io_context, int op_flags, int read_flags,
      const ZTracer::Trace &parent_trace, uint64_t* version,
      Context *completion) {
    return new ObjectReadRequest(ictx, objectno, extents, io_context, op_flags,
                                 read_flags, parent_trace, version, completion);
  }

  // 分开保存底层操作提示、内部读策略和可选版本输出。
  ObjectReadRequest(
      ImageCtxT *ictx, uint64_t objectno, ReadExtents* extents,
      IOContext io_context, int op_flags, int read_flags,
      const ZTracer::Trace &parent_trace, uint64_t* version,
      Context *completion);

  // 从对象映射判断开始读流程。
  void send() override;

  // 标识当前对象操作为读取。
  const char *get_op_type() const override {
    return "read";
  }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    |
   *    v
   * READ_OBJECT
   *    |
   *    v (skip if not needed)
   * READ_PARENT
   *    |
   *    v (skip if not needed)
   * COPYUP
   *    |
   *    v
   * <finish>
   *
   * @endverbatim
   */

  // 各段包含对象偏移、长度和目标缓冲区位置，原地接收数据。
  ReadExtents* m_extents;
  // 随底层读操作提交的访问提示。
  int m_op_flags;
  // 内部策略位控制是否允许回退父镜像。
  int m_read_flags;
  // 可空的对象版本输出地址，由底层对象读填写。
  uint64_t* m_version;

  // 按区间长度选择普通或稀疏读，合并为一次对象操作。
  void read_object();
  // 仅子对象缺失会触发父读，其他读错误直接上报。
  void handle_read_object(int r);

  // 将请求的区间裁剪到父子重叠范围后读取。
  void read_parent();
  // 父读成功后才考虑读时复制。
  void handle_read_parent(int r);

  // 按需启动后台复制，当前读不等待复制结果。
  void copyup();
};

// 修改类请求共用对象映射更新、条件写及父数据复制流程。
template <typename ImageCtxT = ImageCtx>
class AbstractObjectWriteRequest : public ObjectRequest<ImageCtxT> {
public:
  // 在提交前确定写入覆盖范围和迁移保护状态。
  AbstractObjectWriteRequest(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off, uint64_t len,
      IOContext io_context, const char *trace_name,
      const ZTracer::Trace &parent_trace, Context *completion);

  // 默认视为有实际修改，普通写可按数据长度进一步判断。
  virtual bool is_empty_write_op() const {
    return false;
  }

  // 常规写在提交前先将对象标为可能存在。
  virtual uint8_t get_pre_write_object_map_state() const {
    return OBJECT_EXISTS;
  }

  // 默认把实际修改并入复制操作，比较写单独执行。
  virtual void add_copyup_ops(neorados::WriteOp *wr) {
    add_write_ops(wr);
  }

  // 接收共享复制请求的完成或重新提交信号。
  void handle_copyup(int r);

  // 从对象存在性判断开始，必要时先维护对象映射。
  void send() override;

protected:
  // 此次修改在对象内的起始字节。
  uint64_t m_object_off;
  // 逻辑覆盖字节数，重复写可大于模式长度。
  uint64_t m_object_len;
  // 仅从零开始且覆盖整个对象时置位。
  bool m_full_object = false;
  // 允许在条件写失败时借助父数据补齐对象。
  bool m_copyup_enabled = true;

  // 默认不能因目标对象缺失而省略修改。
  virtual bool is_no_op_for_nonexistent_object() const {
    return false;
  }
  // 通常维护对象映射，丢弃可通过标志跳过。
  virtual bool is_object_map_update_enabled() const {
    return true;
  }
  // 默认复制阶段已经包含实际写入。
  virtual bool is_post_copyup_write_required() const {
    return false;
  }
  // 默认写完无需把对象改标为不存在。
  virtual bool is_non_existent_post_write_object_map_state() const {
    return false;
  }

  // 按对象存在性和配置决定是否附加分配提示。
  virtual void add_write_hint(neorados::WriteOp *wr);
  // 由子类追加实际修改操作，供直接写或合并复制使用。
  virtual void add_write_ops(neorados::WriteOp *wr) = 0;

  // 默认保留下层状态，比较写会转换失配结果。
  virtual int filter_write_result(int r) const {
    return r;
  }

  // 默认告知复制请求本次会覆盖的对象区间。
  virtual Extents get_copyup_overwrite_extents() const {
    return {{m_object_off, m_object_len}};
  }

private:
  /**
   * @verbatim
   *
   * <start>
   *    |
   *    v           (no-op write request)
   * DETECT_NO_OP . . . . . . . . . . . . . . . . . . .
   *    |                                             .
   *    v (skip if not required/disabled)             .
   * PRE_UPDATE_OBJECT_MAP                            .
   *    |          .                                  .
   *    |          . (child dne)                      .
   *    |          . . . . . . . . .                  .
   *    |                          .                  .
   *    |   (post-copyup write)    .                  .
   *    | . . . . . . . . . . . .  .                  .
   *    | .                     .  .                  .
   *    v v                     .  v                  .
   *   WRITE . . . . . . . . > COPYUP (if required)   .
   *    |                       |                     .
   *    |/----------------------/                     .
   *    |                                             .
   *    v (skip if not required/disabled)             .
   * POST_UPDATE_OBJECT_MAP                           .
   *    |                                             .
   *    v                                             .
   * <finish> < . . . . . . . . . . . . . . . . . . . .
   *
   * @endverbatim
   */

  // 整对象映射到父镜像并裁剪后的字节范围。
  Extents m_parent_extents;
  // 父范围所属区域，反向映射时可改为加密头区域。
  ImageArea m_image_area = ImageArea::DATA;
  // 真仅表示无法排除对象存在，仍可能收到缺失错误。
  bool m_object_may_exist = false;
  // 当前写已挂到复制请求上，回调前不得重复挂接。
  bool m_copyup_in_progress = false;
  // 迁移期间需要按快照序号保护写，范围错误时重新检查。
  bool m_guarding_migration_write = false;

  // 重新计算父范围并检查是否可省去复制。
  void compute_parent_info();

  // 先更新当前版本的对象映射或直接转入复制。
  void pre_write_object_map_update();
  // 映射预更新失败时不继续写数据。
  void handle_pre_write_object_map_update(int r);

  // 在同一底层操作中组合前置条件、提示和修改。
  void write_object();
  // 根据条件失败、迁移变化或写结果决定下一阶段。
  void handle_write_object(int r);

  // 加入同一对象已有的复制请求，必要时创建并启动。
  void copyup();

  // 真正删除对象后尝试将待删除状态改为不存在。
  void post_write_object_map_update();
  // 以写后映射更新结果结束对象请求。
  void handle_post_write_object_map_update(int r);

};

// 普通写保留原始数据，以便条件失败后重组操作。
template <typename ImageCtxT = ImageCtx>
class ObjectWriteRequest : public AbstractObjectWriteRequest<ImageCtxT> {
public:
  // 先取得数据长度，再把缓冲链移交给请求。
  ObjectWriteRequest(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      ceph::bufferlist&& data, IOContext io_context, int op_flags,
      int write_flags, std::optional<uint64_t> assert_version,
      const ZTracer::Trace &parent_trace, Context *completion)
    : AbstractObjectWriteRequest<ImageCtxT>(ictx, object_no, object_off,
                                            data.length(), io_context, "write",
                                            parent_trace, completion),
      m_write_data(std::move(data)), m_op_flags(op_flags),
      m_write_flags(write_flags), m_assert_version(assert_version) {
  }

  // 供复制流程判断零字节写是否含有数据。
  bool is_empty_write_op() const override {
    return (m_write_data.length() == 0);
  }

  // 普通写在整对象覆盖时仍使用同一操作名称。
  const char *get_op_type() const override {
    return "write";
  }

protected:
  // 按覆盖范围追加整对象替换或局部写。
  void add_write_ops(neorados::WriteOp *wr) override;
  // 在分配提示前追加独占创建或版本断言。
  void add_write_hint(neorados::WriteOp *wr) override;

private:
  // 持有待写字节，跨异步复制和重试保留。
  ceph::bufferlist m_write_data;
  // 传给底层写操作的访问提示。
  int m_op_flags;
  // 对象写策略位，可要求独占创建。
  int m_write_flags;
  // 指定时限制目标版本，独占创建分支优先。
  std::optional<uint64_t> m_assert_version;
};

// 丢弃需区分删除子对象和保留空对象遮蔽父数据。
template <typename ImageCtxT = ImageCtx>
class ObjectDiscardRequest : public AbstractObjectWriteRequest<ImageCtxT> {
public:
  // 构造时根据范围和已计算的父重叠固定丢弃动作。
  ObjectDiscardRequest(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      uint64_t object_len, IOContext io_context, int discard_flags,
      const ZTracer::Trace &parent_trace, Context *completion)
    : AbstractObjectWriteRequest<ImageCtxT>(ictx, object_no, object_off,
                                            object_len, io_context, "discard",
                                            parent_trace, completion),
      m_discard_flags(discard_flags) {
    // 整对象丢弃才可能直接删除对象。
    if (this->m_full_object) {
      // 禁止移除克隆且有父重叠时，删除会让父数据重新可见。
      if ((m_discard_flags & OBJECT_DISCARD_FLAG_DISABLE_CLONE_REMOVE) != 0 &&
          this->has_parent()) {
        // 不走复制时需先确保子对象存在，再截成零长。
        if (!this->m_copyup_enabled) {
          // need to hide the parent object instead of child object
          m_discard_action = DISCARD_ACTION_REMOVE_TRUNCATE;
        } else {
          // 允许复制时由受保护的写或复制路径执行截断。
          m_discard_action = DISCARD_ACTION_TRUNCATE;
        }
      } else {
        // 无需遮蔽父数据或允许移除时选择删除。
        m_discard_action = DISCARD_ACTION_REMOVE;
      }
    // 尾部丢弃可以直接把对象缩到丢弃起点。
    } else if (object_off + object_len == ictx->layout.object_size) {
      m_discard_action = DISCARD_ACTION_TRUNCATE;
    } else {
      // 中间范围之后仍可能有数据，只能清零指定区间。
      m_discard_action = DISCARD_ACTION_ZERO;
    }
  }

  // 按构造时选定的动作报告实际操作名。
  const char* get_op_type() const override {
    switch (m_discard_action) {
    case DISCARD_ACTION_REMOVE:
      return "remove";
    case DISCARD_ACTION_REMOVE_TRUNCATE:
      return "remove (create+truncate)";
    case DISCARD_ACTION_TRUNCATE:
      return "truncate";
    case DISCARD_ACTION_ZERO:
      return "zero";
    }
    // 未知动作违反构造阶段的枚举约束。
    ceph_abort();
    return nullptr;
  }

  // 删除先标记为待定，成功后才可确认不存在。
  uint8_t get_pre_write_object_map_state() const override {
    // 只有真正移除对象才使用两阶段映射更新。
    if (m_discard_action == DISCARD_ACTION_REMOVE) {
      return OBJECT_PENDING;
    }
    // 截断和清零仍按对象存在处理。
    return OBJECT_EXISTS;
  }

protected:
  // 没有父重叠时，对已确认缺失的对象丢弃没有效果。
  bool is_no_op_for_nonexistent_object() const override {
    return (!this->has_parent());
  }
  // 调用方可显式禁用本次丢弃的对象映射维护。
  bool is_object_map_update_enabled() const override {
    return (
      (m_discard_flags & OBJECT_DISCARD_FLAG_DISABLE_OBJECT_MAP_UPDATE) == 0);
  }
  // 只有删除动作需要写后确认对象不存在。
  bool is_non_existent_post_write_object_map_state() const override {
    return (m_discard_action == DISCARD_ACTION_REMOVE);
  }

  // 丢弃不会附加普通写的空间分配提示。
  void add_write_hint(neorados::WriteOp *wr) override {
    // no hint for discard
  }

  // 把选定的动作编码为底层对象操作。
  void add_write_ops(neorados::WriteOp *wr) override;

private:
  // 记录丢弃后子对象应保持的形态。
  enum DiscardAction {
    // 移除整个对象。
    DISCARD_ACTION_REMOVE,
    // 非独占创建后截为零长，遮蔽父对象。
    DISCARD_ACTION_REMOVE_TRUNCATE,
    // 保留起点之前的对象前缀。
    DISCARD_ACTION_TRUNCATE,
    // 仅将请求的字节范围置零。
    DISCARD_ACTION_ZERO
  };

  // 写前映射、实际操作和写后映射共用同一个决定。
  DiscardAction m_discard_action;
  // 控制克隆移除限制和对象映射更新。
  int m_discard_flags;

};

// 由底层按给定模式重复填充对象区间。
template <typename ImageCtxT = ImageCtx>
class ObjectWriteSameRequest : public AbstractObjectWriteRequest<ImageCtxT> {
public:
  // 将总覆盖长度传入基类，单独保留模式数据。
  ObjectWriteSameRequest(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      uint64_t object_len, ceph::bufferlist&& data, IOContext io_context,
      int op_flags, const ZTracer::Trace &parent_trace, Context *completion)
    : AbstractObjectWriteRequest<ImageCtxT>(ictx, object_no, object_off,
                                            object_len, io_context, "writesame",
                                            parent_trace, completion),
      m_write_data(std::move(data)), m_op_flags(op_flags) {
  }

  // 让日志区分模式写和已展开的普通写。
  const char *get_op_type() const override {
    return "writesame";
  }

protected:
  // 追加带逻辑长度的模式写操作。
  void add_write_ops(neorados::WriteOp *wr) override;

private:
  // 只保存待重复的模式，无需在这里展开。
  ceph::bufferlist m_write_data;
  // 模式写使用的底层操作提示。
  int m_op_flags;
};

// 在单个对象操作内先比较旧内容，匹配后才写新内容。
template <typename ImageCtxT = ImageCtx>
class ObjectCompareAndWriteRequest : public AbstractObjectWriteRequest<ImageCtxT> {
public:
  // 按比较链长度确定作用区间，同时接管两条缓冲链。
  ObjectCompareAndWriteRequest(
      ImageCtxT *ictx, uint64_t object_no, uint64_t object_off,
      ceph::bufferlist&& cmp_bl, ceph::bufferlist&& write_bl,
      IOContext io_context, uint64_t *mismatch_offset, int op_flags,
      const ZTracer::Trace &parent_trace, Context *completion)
   : AbstractObjectWriteRequest<ImageCtxT>(ictx, object_no, object_off,
                                           cmp_bl.length(), io_context,
                                           "compare_and_write", parent_trace,
                                           completion),
    m_cmp_bl(std::move(cmp_bl)), m_write_bl(std::move(write_bl)),
    m_mismatch_offset(mismatch_offset), m_op_flags(op_flags) {
  }

  // 标明该操作的结果可能包含比较失配。
  const char *get_op_type() const override {
    return "compare_and_write";
  }

  // 复制时不附加条件修改，待原数据就位后再比较。
  void add_copyup_ops(neorados::WriteOp *wr) override {
    // no-op on copyup
  }

protected:
  // 要求复制回调再次进入对象写阶段。
  virtual bool is_post_copyup_write_required() const {
    return true;
  }

  // 将比较和实际写按顺序加入同一操作。
  void add_write_ops(neorados::WriteOp *wr) override;

  // 将底层失配状态转为镜像接口使用的错误和位置。
  int filter_write_result(int r) const override;

  // 比较结果未定，复制时不能把比较区间视为必然覆盖。
  Extents get_copyup_overwrite_extents() const override {
    return {};
  }

private:
  // 期望在对象中读到的原内容。
  ceph::bufferlist m_cmp_bl;
  // 仅在比较成功后写入的新内容。
  ceph::bufferlist m_write_bl;
  // 可选的调用方输出地址，接收换算后的镜像字节偏移。
  uint64_t *m_mismatch_offset;
  // 底层比较返回的位置，供失配时反向映射。
  uint64_t m_mismatch_object_offset;
  // 应用于比较写的底层操作标志。
  int m_op_flags;
};

// 将对象克隆记录转换成指定快照之间的稀疏差异。
template <typename ImageCtxT = ImageCtx>
class ObjectListSnapsRequest : public ObjectRequest<ImageCtxT> {
public:
  // 接管对象范围和快照编号集合，结果写入调用方容器。
  static ObjectListSnapsRequest* create(
      ImageCtxT *ictx, uint64_t objectno, Extents&& object_extents,
      SnapIds&& snap_ids, int list_snaps_flags,
      const ZTracer::Trace &parent_trace, SnapshotDelta* snapshot_delta,
      Context *completion) {
    return new ObjectListSnapsRequest(ictx, objectno,
                                      std::move(object_extents),
                                      std::move(snap_ids), list_snaps_flags,
                                      parent_trace, snapshot_delta, completion);
  }

  // 使用独立的数据上下文读取对象快照目录。
  ObjectListSnapsRequest(
      ImageCtxT *ictx, uint64_t objectno, Extents&& object_extents,
      SnapIds&& snap_ids, int list_snaps_flags,
      const ZTracer::Trace &parent_trace, SnapshotDelta* snapshot_delta,
      Context *completion);

  // 校验差异端点后发起快照查询。
  void send() override;

  // 标识查询的是对象的快照列表。
  const char *get_op_type() const override {
    return "snap_list";
  }

private:
  // 限定差异计算的对象内字节区间。
  Extents m_object_extents;
  // 有序快照集合，首尾分别限定基线和复制终点。
  SnapIds m_snap_ids;
  // 控制整对象扩展、零区间过滤和父查询。
  int m_list_snaps_flags;
  // 外部结果按写入快照和读取快照的编号对分组。
  SnapshotDelta* m_snapshot_delta;

  // 异步接收对象的克隆序列及各版本重叠信息。
  neorados::SnapSet m_snap_set;
  // 保存列举子操作的错误，外层请求成功时仍需检查。
  boost::system::error_code m_ec;

  // 父查询往返映射共用同一镜像区域。
  ImageArea m_image_area = ImageArea::DATA;
  // 暂存父镜像坐标下的差异，回调时再映回子对象。
  SnapshotDelta m_parent_snapshot_delta;

  // 在快照目录上提交列举操作。
  void list_snaps();
  // 对相邻快照求差并区分有效数据、截断和缺失。
  void handle_list_snaps(int r);

  // 从零开始且允许继承时尝试查询父镜像。
  void list_from_parent();
  // 将父结果重新归入初始快照键。
  void handle_list_from_parent(int r);

  // 按参数将请求范围标为不存在或已清零。
  void zero_extent(uint64_t snap_id, bool dne);
};

} // namespace io
} // namespace librbd

extern template class librbd::io::ObjectRequest<librbd::ImageCtx>;
extern template class librbd::io::ObjectReadRequest<librbd::ImageCtx>;
extern template class librbd::io::AbstractObjectWriteRequest<librbd::ImageCtx>;
extern template class librbd::io::ObjectWriteRequest<librbd::ImageCtx>;
extern template class librbd::io::ObjectDiscardRequest<librbd::ImageCtx>;
extern template class librbd::io::ObjectWriteSameRequest<librbd::ImageCtx>;
extern template class librbd::io::ObjectCompareAndWriteRequest<librbd::ImageCtx>;
extern template class librbd::io::ObjectListSnapsRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IO_OBJECT_REQUEST_H
