// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OPERATIONS_H
#define CEPH_LIBRBD_OPERATIONS_H

#include "cls/rbd/cls_rbd_types.h"
#include "include/int_types.h"
#include "librbd/exclusive_lock/Policy.h"
#include "librbd/operation/ObjectMapIterate.h"
#include <atomic>
#include <string>
#include <list>
#include <map>
#include <set>
#include <boost/function.hpp>

class Context;

namespace librbd {

class ImageCtx;
class ProgressContext;

// 本地队列按操作种类串行调度，同一镜像上的不同种类可分别取得执行资格。
enum Operation {
  // 检查对象映射与实际对象状态的偏差。
  OPERATION_CHECK_OBJECT_MAP,
  // 将克隆依赖的数据复制到本镜像并解除父子关系。
  OPERATION_FLATTEN,
  // 设置和删除元数据共用一个排队键，不按元数据键拆分。
  OPERATION_METADATA_UPDATE,
  // 将迁移源的数据复制到目标镜像。
  OPERATION_MIGRATE,
  // 重建映射与只检查映射分属不同队列。
  OPERATION_REBUILD_OBJECT_MAP,
  // 更改镜像名，与快照改名分开调度。
  OPERATION_RENAME,
  // 扩容和缩容共用同一在途标志。
  OPERATION_RESIZE,
  // 不同命名空间的快照创建共用队列。
  OPERATION_SNAP_CREATE,
  // 将快照置为受保护状态。
  OPERATION_SNAP_PROTECT,
  // 普通快照与回收站快照共用删除队列。
  OPERATION_SNAP_REMOVE,
  // 按源快照编号更改用户快照名。
  OPERATION_SNAP_RENAME,
  // 将当前镜像内容回退到指定快照。
  OPERATION_SNAP_ROLLBACK,
  // 解除保护与设置保护使用不同的排队键。
  OPERATION_SNAP_UNPROTECT,
  // 按指定粒度回收全零区域的空间。
  OPERATION_SPARSIFY,
  // 启用和禁用特性通过同一种操作转发。
  OPERATION_UPDATE_FEATURES,
};

// 每个实例绑定一个打开的镜像，协调本地执行、转交独占锁持有者和完成通知。
template <typename ImageCtxT = ImageCtx>
class Operations {
public:
  // 借用镜像上下文，异步请求结束前需保持其有效。
  Operations(ImageCtxT &image_ctx);

  // 持有 owner_lock 时登记操作，轮到执行后由回调报告能否启动。
  void start_op(enum Operation op, Context *ctx);
  // 交还同类操作的执行资格，只有重启信号会传给队首。
  void finish_op(enum Operation op, int r);

  // 同步等待克隆解除父依赖，复制进度经调用方提供的对象回报。
  int flatten(ProgressContext &prog_ctx);
  // 在本地按父子重叠范围启动扁平化，完成后通知观察者。
  void execute_flatten(ProgressContext &prog_ctx, Context *on_finish);

  // 允许在快照视图请求重建对象映射并等待结果。
  int rebuild_object_map(ProgressContext &prog_ctx);
  // 已取得执行资格后检查映射特性并异步重建。
  void execute_rebuild_object_map(ProgressContext &prog_ctx,
                                  Context *on_finish);

  // 同步检查对象映射，远端不提供检查时请求本地持锁。
  int check_object_map(ProgressContext &prog_ctx);
  // 异步检查时用默认规则判断偏差是否需要使映射失效。
  void check_object_map(ProgressContext &prog_ctx, Context *on_finish);

  // 遍历中仅对状态不符的对象调用判定函数，非零结果要求使映射失效。
  void object_map_iterate(ProgressContext &prog_ctx,
			  operation::ObjectIterateWork<ImageCtxT> handle_mismatch,
			  Context* on_finish);

  // 检查目标镜像名是否空闲，再等待改名请求结束。
  int rename(const char *dstname);
  // 本地改名负责在旧格式头对象更名时重新注册监听。
  void execute_rename(const std::string &dest_name, Context *on_finish);

  // 按数据区字节数调整容量，只有允许缩小时才可裁掉尾部。
  int resize(uint64_t size, bool allow_shrink, ProgressContext& prog_ctx);
  // 在执行端换算原始容量，日志重放可传入已有事务号。
  void execute_resize(uint64_t size, bool allow_shrink, ProgressContext &prog_ctx,
                      Context *on_finish, uint64_t journal_op_tid);

  // 同步创建指定命名空间的快照，标志和进度对象随请求传递。
  int snap_create(const cls::rbd::SnapshotNamespace &snap_namespace,
		  const std::string& snap_name, uint64_t flags,
                  ProgressContext& prog_ctx);
  // 异步入口可能在预检时直接完成，调用方应保持进度对象有效直至回调。
  void snap_create(const cls::rbd::SnapshotNamespace &snap_namespace,
		   const std::string& snap_name, uint64_t flags,
                   ProgressContext& prog_ctx, Context *on_finish);
  // 在执行端复查重名并将日志事务号传给创建请求。
  void execute_snap_create(const cls::rbd::SnapshotNamespace &snap_namespace,
			   const std::string &snap_name, Context *on_finish,
                           uint64_t journal_op_tid, uint64_t flags,
                           ProgressContext &prog_ctx);

  // 在本地排队回滚可写的当前镜像，等待对象恢复与缓存失效结果。
  int snap_rollback(const cls::rbd::SnapshotNamespace& snap_namespace,
		    const std::string& snap_name,
		    ProgressContext& prog_ctx);
  // 按名称重新定位快照及容量，供本地回滚和日志重放调用。
  void execute_snap_rollback(const cls::rbd::SnapshotNamespace& snap_namespace,
			     const std::string &snap_name,
                             ProgressContext& prog_ctx, Context *on_finish);

  // 等待删除完成，受保护快照会在执行端被拒绝。
  int snap_remove(const cls::rbd::SnapshotNamespace& snap_namespace,
		  const std::string& snap_name);
  // 异步删除根据快速差异或日志特性决定是否协调独占锁。
  void snap_remove(const cls::rbd::SnapshotNamespace& snap_namespace,
		   const std::string& snap_name,
		   Context *on_finish);
  // 在本地核对快照编号和保护状态后发起删除。
  void execute_snap_remove(const cls::rbd::SnapshotNamespace& snap_namespace,
			   const std::string &snap_name,
			   Context *on_finish);

  // 仅在用户快照命名空间内解析源名和目标名。
  int snap_rename(const char *srcname, const char *dstname);
  // 使用已解析的源编号发起改名，执行前复查目标名。
  void execute_snap_rename(const uint64_t src_snap_id,
                           const std::string &dest_snap_name,
                           Context *on_finish);

  // 请求保护支持分层的镜像快照，重复保护返回忙。
  int snap_protect(const cls::rbd::SnapshotNamespace& snap_namespace,
		   const std::string& snap_name);
  // 按执行时的保护状态判定能否提交保护请求。
  void execute_snap_protect(const cls::rbd::SnapshotNamespace& snap_namespace,
			    const std::string &snap_name,
			    Context *on_finish);

  // 等待解除保护，已完全解除时返回参数错误。
  int snap_unprotect(const cls::rbd::SnapshotNamespace& snap_namespace,
		     const std::string& snap_name);
  // 在本地复核状态后交给解除保护请求检查克隆依赖。
  void execute_snap_unprotect(const cls::rbd::SnapshotNamespace& snap_namespace,
			      const std::string &snap_name,
			      Context *on_finish);

  // 按快照个数设置上限，需要时主动请求独占锁。
  int snap_set_limit(uint64_t limit);
  // 在调用方准备好写权限后异步更新快照配额。
  void execute_snap_set_limit(uint64_t limit, Context *on_finish);

  // 按启用方向检查特性位及其依赖，等待整组变更完成。
  int update_features(uint64_t features, bool enabled);
  // 按方向选择启用或禁用请求，沿用传入的日志事务号。
  void execute_update_features(uint64_t features, bool enabled,
                               Context *on_finish, uint64_t journal_op_tid);

  // 写入键值前验证镜像级配置覆盖项，成功后按需刷新配置。
  int metadata_set(const std::string &key, const std::string &value);
  // 在非快照视图提交元数据写入并衔接更新通知。
  void execute_metadata_set(const std::string &key, const std::string &value,
                            Context *on_finish);

  // 先确认头对象上存在目标键，再同步等待删除。
  int metadata_remove(const std::string &key);
  // 在执行端检查视图后按键删除元数据。
  void execute_metadata_remove(const std::string &key, Context *on_finish);

  // 同步等待迁移源数据复制完成，期间通过进度回调报告进展。
  int migrate(ProgressContext &prog_ctx);
  // 确认迁移关系仍在后启动本地复制。
  void execute_migrate(ProgressContext &prog_ctx, Context *on_finish);

  // 全零区间的处理粒度须为 2 的幂，范围从 4096 字节到单个对象大小。
  int sparsify(size_t sparse_size, ProgressContext &prog_ctx);
  // 使用调用方已校验的粒度异步执行稀疏化。
  void execute_sparsify(size_t sparse_size, ProgressContext &prog_ctx,
                        Context *on_finish);

  // 调用前后均持有共享 owner_lock，期间可放锁等待，参数决定主动请求还是尝试取锁。
  int prepare_image_update(exclusive_lock::OperationRequestType request_type,
                           bool request_lock);

private:
  // 引用由打开镜像维护的状态、观察者及操作工作队列。
  ImageCtxT &m_image_ctx;

  // 同时保护在途集合和等待队列，避免交接时漏掉新到的请求。
  mutable ceph::mutex m_queue_lock;
  // 每个已占用的种类只记一次，交接给队首时继续保留。
  std::set<Operation> m_in_flight_ops;
  // 每类按到达顺序保存尚未启动的回调，由前一个操作逐个唤醒。
  std::map<Operation, std::list<Context *>> m_queued_ops;

  // 将本地和远端两个异步入口封装成同步调用，等待重试后的最终结果。
  int invoke_async_request(Operation op,
                           exclusive_lock::OperationRequestType request_type,
                           bool permit_snapshot,
                           const boost::function<void(Context*)>& local,
                           const boost::function<void(Context*)>& remote);
};

} // namespace librbd

// 默认镜像类型的模板实例由实现文件统一提供。
extern template class librbd::Operations<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OPERATIONS_H
