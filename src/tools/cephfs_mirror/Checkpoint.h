// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPHFS_MIRROR_CHECKPOINT_H
#define CEPHFS_MIRROR_CHECKPOINT_H

#include <map>
#include <set>
#include <string>

#include "include/utime.h"
#include "Types.h"

namespace cephfs {
namespace mirror {

// Checkpoint status enumeration
// 检查点状态以数值写进本地快照，重放器据此判断能否补记完成。
enum class CheckpointStatus : uint8_t {
  // 新建状态尚未记录同步结果。
  CREATED = 0,   // Checkpoint created but not yet synced
  // 初始化扫描会把已完成项列入保留数量的计算。
  COMPLETE = 1,  // Checkpoint successfully synced to remote
  // 失败项仍可在远端进度覆盖它时转为完成。
  FAILED = 2     // Checkpoint sync failed
};

// Convert checkpoint status to string
// 把状态转换为日志用的可读名称。
inline std::string checkpoint_status_to_string(CheckpointStatus status) {
  switch (status) {
    case CheckpointStatus::CREATED:
      return "created";
    case CheckpointStatus::COMPLETE:
      return "complete";
    case CheckpointStatus::FAILED:
      return "failed";
    // 未定义的枚举值统一显示为未知。
    default:
      return "unknown";
  }
}

// Checkpoint metadata keys stored in snapshot metadata
// 扫描和清理都以此键是否存在识别检查点。
inline static const std::string CHECKPOINT_STATUS_KEY = "cephfs.mirror.checkpoint.status";
// 创建时间由创建方写入，镜像端更新结果时保留原值。
inline static const std::string CHECKPOINT_CREATED_AT_KEY = "cephfs.mirror.checkpoint.created_at";
// 最近一次状态变更的时间由重放器提供。
inline static const std::string CHECKPOINT_UPDATED_AT_KEY = "cephfs.mirror.checkpoint.updated_at";
// 可选的失败说明在重放成功后清除。
inline static const std::string CHECKPOINT_ERROR_MSG_KEY = "cephfs.mirror.checkpoint.error_msg";

// Snapshot metadata stores created_at/updated_at as UNIX epoch strings with
// 9 decimal places (Python get_checkpoint_epoch() or utime_to_epoch_string()).
// 按管理模块约定输出带九位小数的纪元秒。
std::string utime_to_epoch_string(const utime_t &t);
// 转换失败返回假并保留调用者原有的时间值。
bool utime_from_epoch_string(const std::string &s, utime_t *t);

// Checkpoint information structure
// 将枚举快照得到的身份与该快照上的检查点字段合并。
struct CheckpointInfo {
  // 以源快照编号同远端记录的源编号比较进度。
  uint64_t snap_id;              // Snapshot ID (unique identifier)
  // 用目录下的快照名拼出元数据操作路径。
  std::string snap_name;         // Snapshot name
  // 缺少状态字段时构造值仍为新建。
  CheckpointStatus status;       // Current status of the checkpoint
  // 保存创建时刻，解码失败时沿用默认时间。
  utime_t created_at;            // When the checkpoint was created (epoch in metadata)
  // 保存上一次写入结果的时刻。
  utime_t updated_at;            // Last status update time (epoch in metadata)
  // 缺少错误键时保持空串。
  std::string error_msg;         // Error message if status is FAILED

  // 默认构造尚未绑定快照，编号取零。
  CheckpointInfo();
  // 已知快照身份时先按新建状态准备接收元数据。
  CheckpointInfo(uint64_t snap_id_, const std::string &snap_name_);

  // Convert to/from snapshot metadata map
  // 只生成检查点字段，不复制快照上的其他键。
  std::map<std::string, std::string> to_metadata() const;
  // 身份由调用者提供，状态字符串的数值转换可能抛出异常。
  static CheckpointInfo from_metadata(uint64_t snap_id, const std::string &snap_name,
                                       const std::map<std::string, std::string> &metadata);
};


// Helper functions for checkpoint metadata operations

// Read snapshot metadata
// 成功时替换整个输出表，查询失败时保留旧表。
int read_snap_metadata(MountRef mnt, const std::string &snap_path,
                       std::map<std::string, std::string> *metadata);

// Read checkpoint metadata from a snapshot
// 从已读出的键值表解析，无需再次访问挂载点。
CheckpointInfo read_checkpoint_metadata(uint64_t snap_id,
                                        const std::string &snap_name,
                                        const std::map<std::string, std::string> &snap_metadata);

// Write checkpoint metadata to a snapshot
// 用先前读到的值跳过冗余操作，各键单独提交。
int write_checkpoint_metadata(CephContext *cct, MountRef mnt,
                              const std::string &dir_root,
                              const std::string &snap_name,
                              const std::map<std::string, std::string> &snap_metadata,
                              const CheckpointInfo &info);

// Checkpoint metadata keys from snap_metadata that are currently set.
// 为清理候选项保留本次扫描实际看到的检查点键。
std::set<std::string> present_checkpoint_metadata_keys(
    const std::map<std::string, std::string> &snap_metadata);

// Remove the given checkpoint metadata keys from a snapshot.
// CHECKPOINT_STATUS_KEY is removed last.
// 按指定集合逐键清理，出错即停，已删除的键不会回滚。
int remove_checkpoint_metadata(MountRef mnt, const std::string &snap_path,
                               const std::set<std::string> &metadata_keys);

// Check if checkpoint key exists in snapshot metadata
// 只检查状态键是否存在，不验证其内容或时间字段。
inline bool has_checkpoint(const std::map<std::string, std::string> &snap_metadata) {
  return snap_metadata.find(CHECKPOINT_STATUS_KEY) != snap_metadata.end();
}

} // namespace mirror
} // namespace cephfs

#endif // CEPHFS_MIRROR_CHECKPOINT_H
