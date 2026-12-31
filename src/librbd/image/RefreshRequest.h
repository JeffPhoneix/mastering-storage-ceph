// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IMAGE_REFRESH_REQUEST_H
#define CEPH_LIBRBD_IMAGE_REFRESH_REQUEST_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/utime.h"
#include "common/snap_types.h"
#include "cls/lock/cls_lock_types.h"
#include "librbd/ImageCtx.h"
#include "librbd/Types.h"
#include <string>
#include <vector>

class Context;

namespace librbd {

class ImageCtx;

namespace image {

template<typename> class RefreshParentRequest;

// 汇集镜像头和快照状态，协调本地资源切换与必要的在途 I/O 刷新。
template<typename ImageCtxT = ImageCtx>
class RefreshRequest {
public:
  // 快照详情和父镜像返回不存在时共享的重读次数上限。
  static constexpr int MAX_ENOENT_RETRIES = 10;

  // 为打开镜像、常规刷新或取锁后的刷新创建一次性请求。
  static RefreshRequest *create(ImageCtxT &image_ctx, bool acquiring_lock,
                                bool skip_open_parent, Context *on_finish) {
    return new RefreshRequest(image_ctx, acquiring_lock, skip_open_parent,
                              on_finish);
  }

  // 记录取锁阶段与是否跳过父镜像打开，并包装异步完成通知。
  RefreshRequest(ImageCtxT &image_ctx, bool acquiring_lock,
                 bool skip_open_parent, Context *on_finish);
  // 结束前必须移交或关闭所有候选资源并解除写阻塞。
  ~RefreshRequest();

  // 按磁盘格式启动读取，迁移状态变化时也可从此重新进入。
  void send();

private:
  /**
   * @verbatim
   *
   * <start> < * * * * * * * * * * * * * * * * * * * * * * * * * * (ENOENT)
   *  ^ |                                                        *
   *  * | (v1)                                                   *
   *  * |-----> V1_READ_HEADER -------------> GET_MIGRATION_HEADER (skip if not
   *  * |                                                     |     migrating)
   *  * | (v2)                                                v
   *  * \-----> V2_GET_MUTABLE_METADATA                   V1_GET_SNAPSHOTS
   *  *    *        |                                         |
   *  *    *        |     -EOPNOTSUPP                         v
   *  *    *        |  * * *                              V1_GET_LOCKS
   *  *    *        |  *   *                                  |
   *  *    *        v  v   *                                  v
   *  *    *    V2_GET_PARENT                              <apply>
   *  *    *        |                                         |
   *  *             v                                         |
   *  * * * * * GET_MIGRATION_HEADER (skip if not             |
   *  (ENOENT)      |                 migrating)              |
   *                v                                         |
   *       *    V2_GET_METADATA                               |
   *       *        |                                         |
   *       *        v                                         |
   *       *    V2_GET_POOL_METADATA                          |
   *       *        |                                         |
   *       *        v (skip if not enabled)                   |
   *       *    V2_GET_OP_FEATURES                            |
   *       *        |                                         |
   *       *        v                                         |
   *       *    V2_GET_GROUP                                  |
   *       *        |                                         |
   *       *        |        -EOPNOTSUPP                      |
   *       *        |     * * *                               |
   *       *        |     *   *                               |
   *       *        v     v   *                               |
   *        * * V2_GET_SNAPSHOTS (skip if no snaps)           |
   *     (ENOENT)   |                                         |
   *       *        v                                         |
   *        * * V2_REFRESH_PARENT (skip if no parent or       |
   *     (ENOENT)   |              refresh not needed)        |
   *                v                                         |
   *            V2_INIT_EXCLUSIVE_LOCK (skip if lock          |
   *                |                   active or disabled)   |
   *                v                                         |
   *            V2_OPEN_OBJECT_MAP (skip if map               |
   *                |               active or disabled)       |
   *                v                                         |
   *            V2_OPEN_JOURNAL (skip if journal              |
   *                |            active or disabled)          |
   *                v                                         |
   *            V2_BLOCK_WRITES (skip if journal not          |
   *                |            disabled)                    |
   *                v                                         |
   *             <apply>                                      |
   *                |                                         |
   *                v                                         |
   *            V2_FINALIZE_REFRESH_PARENT (skip if refresh   |
   *                |                       not needed)       |
   *  (error)       v                                         |
   *  * * * * > V2_SHUT_DOWN_EXCLUSIVE_LOCK (skip if lock     |
   *                |                      active or enabled) |
   *                v                                         |
   *            V2_CLOSE_JOURNAL (skip if journal inactive    |
   *                |             or enabled)                 |
   *                v                                         |
   *            V2_CLOSE_OBJECT_MAP (skip if map inactive     |
   *                |                or enabled)              |
   *                |                                         |
   *                \-------------------\/--------------------/
   *                                    |
   *                                    v
   *                                  FLUSH (skip if no new
   *                                    |    snapshots)
   *                                    v
   *                                 <finish>
   *
   * @endverbatim
   */

  // 指示本轮快照批量读取采用的对象类接口组合。
  enum LegacySnapshot {
    // 优先一次取得完整快照记录。
    LEGACY_SNAPSHOT_DISABLED,
    // 旧接口分别读取名称、大小和时间戳。
    LEGACY_SNAPSHOT_ENABLED,
    // 更老的接口省去时间戳，解码也必须同步跳过。
    LEGACY_SNAPSHOT_ENABLED_NO_TIMESTAMP
  };

  // 借用刷新目标，跨回调暂存的字段最终写回这里。
  ImageCtxT &m_image_ctx;
  // 取锁后的刷新不能在本轮拆除正在获取的独占锁。
  bool m_acquiring_lock;
  // 打开流程可要求仅刷新元数据而不启动父镜像子请求。
  bool m_skip_open_parent_image;
  // 包装后的最终通知，返回给状态回调适配器时结束请求。
  Context *m_on_finish;

  // 迁移头中的方向、阶段、源位置和快照对应关系。
  cls::rbd::MigrationSpec m_migration_spec;
  // 记住需延后返回的首个错误，零表示尚未记录。
  int m_error_result;
  // 新快照编号首次出现时置位，收尾需等待内部刷新。
  bool m_flush_aio;
  // 暂存新建管理器或等待关闭并释放引用的旧管理器。
  decltype(m_image_ctx.exclusive_lock) m_exclusive_lock;
  // 应用前候选映射，交换后可能持有待关闭的旧映射。
  decltype(m_image_ctx.object_map) m_object_map;
  // 新打开或因特性关闭而从镜像换出的日志。
  decltype(m_image_ctx.journal) m_journal;
  // 跨越父镜像准备、指针交换和旧父清理的可选子请求。
  RefreshParentRequest<ImageCtxT> *m_refresh_parent;

  // 串行复用的头对象响应缓冲，每次提交读取前清空。
  bufferlist m_out_bl;

  // 新父接口不受支持后改用按版本读取完整父信息的旧接口。
  bool m_legacy_parent = false;
  // 本轮快照响应的解码方式必须和发送时的选择一致。
  LegacySnapshot m_legacy_snapshot = LEGACY_SNAPSHOT_DISABLED;

  // 仅快照详情和父刷新两处的缺失错误增加此计数。
  int m_enoent_retries = 0;

  // 旧格式对象字节大小的以二为底的对数。
  uint8_t m_order = 0;
  // HEAD 的逻辑字节数，快照大小另存于各自记录。
  uint64_t m_size = 0;
  // 本轮拟安装的特性位，取锁时可能暂时保留独占锁位。
  uint64_t m_features = 0;
  // 按本次访问模式返回的兼容性要求，用于拒绝未知必需特性。
  uint64_t m_incompatible_features = 0;
  // HEAD 标志位，与各快照的标志分开保存。
  uint64_t m_flags = 0;
  // 管理操作所需的能力位，包含未知位时限制操作。
  uint64_t m_op_features = 0;
  // 各种只读原因的位集，刷新可单独增删非主镜像原因。
  uint32_t m_read_only_flags = 0U;
  // 汇总的只读状态，决定是否允许准备写侧资源。
  bool m_read_only = false;

  // 元数据池默认命名空间的独立句柄，用于读取池级配置。
  librados::IoCtx m_pool_metadata_io_ctx;
  // 按配置键合并的值，先插入的镜像配置优先于同名池配置。
  std::map<std::string, bufferlist> m_metadata;

  // 旧格式头中的数据对象名前缀，应用时移交给镜像。
  std::string m_object_prefix;
  // 暂存父标识和 HEAD 重叠字节数，标识还可供快照复用。
  ParentImageInfo m_parent_md;
  // 区分 HEAD 没有重叠字段和字段存在但值为零。
  bool m_head_parent_overlap = false;
  // 镜像所属组的池与组标识，旧服务端不支持时置空。
  cls::rbd::GroupSpec m_group_spec;

  // 包含序列号和降序快照编号，应用后成为数据写上下文。
  ::SnapContext m_snapc;
  // 按快照编号数组下标对齐的名称、命名空间、大小和时间等信息。
  std::vector<cls::rbd::SnapshotInfo> m_snap_infos;
  // 同一位置快照的父标识与重叠字节数。
  std::vector<ParentImageInfo> m_snap_parents;
  // 按相同下标保存保护状态枚举，旧格式按未保护处理。
  std::vector<uint8_t> m_snap_protection;
  // 各快照独立的状态位，旧格式应用时取零。
  std::vector<uint64_t> m_snap_flags;

  // 头对象锁的持有者标识到持锁详情的映射。
  std::map<rados::cls::lock::locker_id_t,
           rados::cls::lock::locker_info_t> m_lockers;
  // 与持有者列表一同读取的锁标签。
  std::string m_lock_tag;
  // 表示头对象锁类型为独占，不能据此认定本客户端持锁。
  bool m_exclusive_locked = false;

  // 已向镜像调度器登记写阻塞，待关闭日志后配平。
  bool m_blocked_writes = false;
  // 取锁期间推迟了特性变更，需要通知上层稍后再刷新。
  bool m_incomplete_update = false;

  // 两种格式发现迁移标记后共用此入口。
  void send_get_migration_header();
  // 根据迁移方向和状态选择重读、拒绝访问或继续。
  Context *handle_get_migration_header(int *result);

  // 从旧格式头对象取回原始字节。
  void send_v1_read_header();
  // 校验长度与签名，提取布局并识别迁移标记。
  Context *handle_v1_read_header(int *result);

  // 请求旧格式的快照名称、大小和编号列表。
  void send_v1_get_snapshots();
  // 验证快照上下文并构造统一的快照记录。
  Context *handle_v1_get_snapshots(int *result);

  // 单独查询旧格式头上的锁信息。
  void send_v1_get_locks();
  // 解析持有者、锁类型与标签后调度应用。
  Context *handle_v1_get_locks(int *result);

  // 将旧格式更新移交镜像工作队列。
  void send_v1_apply();
  // 发布旧格式状态并进入两种格式共用的刷新出口。
  Context *handle_v1_apply(int *result);

  // 合并读取 HEAD 属性、快照上下文及头对象锁。
  void send_v2_get_mutable_metadata();
  // 检查兼容性、只读原因和取锁期间的特性变化。
  Context *handle_v2_get_mutable_metadata(int *result);

  // 根据服务端能力读取父标识与 HEAD 重叠范围。
  void send_v2_get_parent();
  // 必要时降级父接口，再判断是否读取迁移头。
  Context *handle_v2_get_parent(int *result);

  // 从镜像头筛选配置前缀下的键值。
  void send_v2_get_metadata();
  // 镜像级配置就绪后再取池默认值。
  Context *handle_v2_get_metadata(int *result);

  // 从默认命名空间的池信息对象补充配置。
  void send_v2_get_pool_metadata();
  // 合并配置成功后立即应用，再继续查询操作特性。
  Context *handle_v2_get_pool_metadata(int *result);

  // 仅在声明操作特性时访问对应对象类方法。
  void send_v2_get_op_features();
  // 提取操作能力位，失败时停止刷新。
  Context *handle_v2_get_op_features(int *result);

  // 查询镜像的组归属。
  void send_v2_get_group();
  // 兼容无组接口的服务端并开始快照批量查询。
  Context *handle_v2_get_group(int *result);

  // 以快照上下文的顺序编码每个版本的查询。
  void send_v2_get_snapshots();
  // 同序解码，遇到版本消失或方法不支持时选择不同重试入口。
  Context *handle_v2_get_snapshots(int *result);

  // 此旧接口仅有声明，实际兼容读取由上面的批量发送函数分支完成。
  void send_v2_get_snapshots_legacy();
  // 对应旧回调也仅有声明，兼容解码在统一回调内完成。
  Context *handle_v2_get_snapshots_legacy(int *result);

  // 检查当前视图是否需要更换父镜像或迁移源。
  void send_v2_refresh_parent();
  // 父镜像消失可重读头，其他失败保存后进入应用阶段。
  Context *handle_v2_refresh_parent(int *result);

  // 可写 HEAD 缺少已启用的锁管理器时准备新实例。
  void send_v2_init_exclusive_lock();
  // 初始化结束后直接调度应用，映射和日志留到取锁时打开。
  Context *handle_v2_init_exclusive_lock(int *result);

  // 按当前持锁状态和策略决定是否打开日志或调整读写取锁要求。
  void send_v2_open_journal();
  // 记住日志打开错误并继续检查写阻塞条件。
  Context *handle_v2_open_journal(int *result);

  // 单独关闭在用日志时先阻塞写入。
  void send_v2_block_writes();
  // 排空结果保留到收尾，随后安排状态发布。
  Context *handle_v2_block_writes(int *result);

  // 为符合条件的 HEAD 或当前快照准备对象映射。
  void send_v2_open_object_map();
  // 放弃不可用映射，并区分容量超限与其他打开错误。
  Context *handle_v2_open_object_map(int *result);

  // 从底层回调转交镜像工作队列执行更新。
  void send_v2_apply();
  // 发布本地状态后开始清理被替换的资源。
  Context *handle_v2_apply(int *result);

  // 有父请求时等待它清理旧父镜像。
  Context *send_v2_finalize_refresh_parent();
  // 释放父请求后检查是否还需关闭独占锁。
  Context *handle_v2_finalize_refresh_parent(int *result);

  // 按应用阶段留下的旧管理器指针决定是否关锁。
  Context *send_v2_shut_down_exclusive_lock();
  // 验证旧锁已摘下，释放引用并继续清理。
  Context *handle_v2_shut_down_exclusive_lock(int *result);

  // 关闭独立换出的日志，期间仍阻塞写入。
  Context *send_v2_close_journal();
  // 无论关闭结果如何都释放日志并解除本次阻塞。
  Context *handle_v2_close_journal(int *result);

  // 关闭换出的对象映射，若无则直接检查刷新条件。
  Context *send_v2_close_object_map();
  // 释放映射引用并转入公共收尾。
  Context *handle_v2_close_object_map(int *result);

  // 根据新增快照、部分更新及已存错误选择完成路径。
  Context *send_flush_aio();
  // 合并内部刷新结果与早期错误。
  Context *handle_flush_aio(int *result);

  // 选定最终错误并交还完成通知。
  Context *handle_error(int *result);

  // 仅登记需要跨越后续清理步骤返回的失败。
  void save_result(int *result) {
    // 已有负值时不允许后续清理错误覆盖它。
    if (m_error_result == 0 && *result < 0) {
      m_error_result = *result;
    }
  }

  // 在所有权锁和镜像锁下发布视图并交接资源。
  void apply();
  // 按指定快照编号解析父关系，迁移源优先于普通父镜像。
  int get_parent_info(uint64_t snap_id, ParentImageInfo *parent_md,
                      MigrationInfo *migration_info);
  // 有效标志区分需要使用迁移源和正常无迁移，负值表示描述异常。
  int get_migration_info(ParentImageInfo *parent_md,
                         MigrationInfo *migration_info,
                         bool* migration_info_valid);
};

} // namespace image
} // namespace librbd

extern template class librbd::image::RefreshRequest<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_IMAGE_REFRESH_REQUEST_H
