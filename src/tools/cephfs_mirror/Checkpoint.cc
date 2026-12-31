// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Checkpoint.h"
#include "Utils.h"

#include "common/debug.h"
#include "common/errno.h"
#include "common/strtol.h"

#include <cstdio>
#include <vector>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_cephfs_mirror
#undef dout_prefix
#define dout_prefix *_dout << "cephfs::mirror::Checkpoint " << __func__

namespace cephfs {
namespace mirror {

namespace {

// 枚举和删除共用这份清单，避免清理快照上的其他元数据。
const std::vector<std::string> CHECKPOINT_METADATA_KEY_LIST = {
  CHECKPOINT_STATUS_KEY,
  CHECKPOINT_CREATED_AT_KEY,
  CHECKPOINT_UPDATED_AT_KEY,
  CHECKPOINT_ERROR_MSG_KEY,
};

// 把库返回的数组复制到独立持有字符串的表中。
std::map<std::string, std::string> decode_snap_metadata(snap_metadata *md,
                                                        size_t nr_snap_metadata) {
  std::map<std::string, std::string> metadata;
  // 按条目数遍历，重复键由首次插入的值占位。
  for (size_t i = 0; i < nr_snap_metadata; ++i) {
    metadata.emplace(md[i].key, md[i].value);
  }
  return metadata;
}

// 在指定挂载点上删除快照的单个键。
int remove_snap_metadata_key(MountRef mnt, const std::string &snap_path,
                             const std::string &key) {
  // 删除操作由标志指定，空串仅占用值参数的位置。
  int r = ceph_do_snap_md_op(mnt, snap_path.c_str(), key.c_str(), "",
                             CEPH_SNAP_MD_OP_REMOVE);
  // 将缺键等负错误码原样交给上层决定是否继续清理。
  if (r < 0) {
    derr << ": failed to remove checkpoint metadata key=" << key
         << " snap_path=" << snap_path << ": " << cpp_strerror(r) << dendl;
  }
  return r;
}

} // anonymous namespace

// 将秒和纳秒合成与管理模块兼容的纪元秒文本。
std::string utime_to_epoch_string(const utime_t &t) {
  // 纳秒除以十亿再相加，双精度中间值可能损失低位。
  double epoch = (double)t.sec() + (double)t.nsec() / 1000000000.0;
  char buf[32];
  // 固定九位小数只约束输出格式。
  snprintf(buf, sizeof(buf), "%.9f", epoch);
  return std::string(buf);
}

// 解析纪元秒，成功后才修改输出时间。
bool utime_from_epoch_string(const std::string &s, utime_t *t) {
  std::string err;
  // 借助错误字符串区分转换失败与合法的零秒。
  double epoch = strict_strtod(s, &err);
  // 解析器报告错误时保留原值。
  if (!err.empty()) {
    return false;
  }
  // 按秒拆回内部的秒和纳秒表示。
  t->set_from_double(epoch);
  return true;
}

// 无快照信息时从零编号和新建状态起步。
CheckpointInfo::CheckpointInfo()
  : snap_id(0),
    status(CheckpointStatus::CREATED) {
}

// 用扫描得到的编号和名称建立记录，随后再覆盖状态。
CheckpointInfo::CheckpointInfo(uint64_t snap_id_, const std::string &snap_name_)
  : snap_id(snap_id_),
    snap_name(snap_name_),
    status(CheckpointStatus::CREATED) {
}

// 生成可供逐键写回的字符串表。
std::map<std::string, std::string> CheckpointInfo::to_metadata() const {
  std::map<std::string, std::string> metadata;
  // 协议使用枚举的十进制数值，日志名称不能直接写入。
  metadata[CHECKPOINT_STATUS_KEY] = std::to_string(static_cast<uint8_t>(status));
  // 两个时刻均按纪元秒编码，创建时间不会在结果更新中重写。
  metadata[CHECKPOINT_CREATED_AT_KEY] = utime_to_epoch_string(created_at);
  metadata[CHECKPOINT_UPDATED_AT_KEY] = utime_to_epoch_string(updated_at);
  // 空消息省略该键，写回方会单独处理旧错误。
  if (!error_msg.empty()) {
    metadata[CHECKPOINT_ERROR_MSG_KEY] = error_msg;
  }
  return metadata;
}

// 在构造默认值上逐项叠加快照中已有的字段。
CheckpointInfo CheckpointInfo::from_metadata(uint64_t snap_id, const std::string &snap_name,
                                              const std::map<std::string, std::string> &metadata) {
  // 编号与名称来自快照枚举，元数据不能替换它们。
  CheckpointInfo info(snap_id, snap_name);

  auto it = metadata.find(CHECKPOINT_STATUS_KEY);
  // 缺键保留新建状态，判断检查点是否存在需另查状态键。
  if (it != metadata.end()) {
    // 此处未校验枚举范围，也未捕获数值转换异常。
    info.status = static_cast<CheckpointStatus>(std::stoul(it->second));
  }

  it = metadata.find(CHECKPOINT_CREATED_AT_KEY);
  // 创建时间缺失或转换失败都不阻断其余字段的解析。
  if (it != metadata.end()) {
    utime_from_epoch_string(it->second, &info.created_at);
  }

  it = metadata.find(CHECKPOINT_UPDATED_AT_KEY);
  // 更新时间独立解析，不用创建时间填补缺值。
  if (it != metadata.end()) {
    utime_from_epoch_string(it->second, &info.updated_at);
  }

  it = metadata.find(CHECKPOINT_ERROR_MSG_KEY);
  // 只要存在就读回错误文本，即使状态已经变更。
  if (it != metadata.end()) {
    info.error_msg = it->second;
  }

  return info;
}

// 从完整快照路径读取包括非检查点键在内的元数据。
int read_snap_metadata(MountRef mnt, const std::string &snap_path,
                       std::map<std::string, std::string> *metadata) {
  snap_info info;
  // 通过挂载句柄取回快照信息和库分配的条目数组。
  int r = ceph_get_snap_info(mnt, snap_path.c_str(), &info);
  // 查询失败直接返回，调用者不能把旧表当成本次结果。
  if (r < 0) {
    return r;
  }

  // 成功后先清空旧值，使零条目也能正确覆盖输出。
  metadata->clear();
  // 有条目时先复制内容再归还底层缓冲区。
  if (info.nr_snap_metadata) {
    *metadata = decode_snap_metadata(info.snap_metadata, info.nr_snap_metadata);
    // 后续解析只使用副本。
    ceph_free_snap_info_buffer(&info);
  }
  return 0;
}

// 复用调用者已有的快照元数据，避免重复查询。
CheckpointInfo read_checkpoint_metadata(uint64_t snap_id,
                                        const std::string &snap_name,
                                        const std::map<std::string, std::string> &snap_metadata) {
  return CheckpointInfo::from_metadata(snap_id, snap_name, snap_metadata);
}

// 将一次同步的结果按状态、更新时间和错误说明的顺序写回。
int write_checkpoint_metadata(CephContext *cct, MountRef mnt,
                               const std::string &dir_root,
                               const std::string &snap_name,
                               const std::map<std::string, std::string> &snap_metadata,
                               const CheckpointInfo &info) {
  // 用配置的快照目录名定位本地快照。
  auto snap_path = snapshot_path(cct, dir_root, snap_name);
  // 先统一编码，再选取允许镜像端变更的键。
  auto checkpoint_metadata = info.to_metadata();

  // Mirror daemon only updates existing checkpoints; mgr creates them via
  // CREATE|EXCL.  UPDATE fails if a key was removed while sync was in progress.
  // 每次调用只操作一个键，前一步成功的修改可能单独可见。
  auto do_op = [&](const std::string &key, const std::string &val,
                   unsigned int op_flag) -> int {
    // 比较的是调用者上次读取的内容，未对当前值做原子比较。
    auto it = snap_metadata.find(key);
    if (op_flag == CEPH_SNAP_MD_OP_UPDATE ||
        op_flag == CEPH_SNAP_MD_OP_CREATE) {
      // 已有相同值时跳过请求，也不会重新确认该键仍在。
      if (it != snap_metadata.end() && it->second == val) {
        return 0;
      }
    } else if (op_flag == CEPH_SNAP_MD_OP_REMOVE) {
      // 原表没有旧错误时无需提交删除。
      if (it == snap_metadata.end()) {
        return 0;
      }
    }
    // 对未跳过的键向文件系统提交指定操作并返回其结果。
    return ceph_do_snap_md_op(mnt, snap_path.c_str(), key.c_str(), val.c_str(),
                              op_flag);
  };

  // 先尝试更新识别检查点的状态键，避免主动重建已撤销的状态。
  int r = do_op(CHECKPOINT_STATUS_KEY,
                checkpoint_metadata.at(CHECKPOINT_STATUS_KEY),
                CEPH_SNAP_MD_OP_UPDATE);
  // UPDATE fails with -EINVAL when the key is absent on the MDS. Treat that
  // as success: the checkpoint was removed (e.g. while sync was in progress)
  // and must not be recreated.
  // 按检查点已撤销收尾，此时不会再写时间和错误信息。
  if (r == -EINVAL) {
    return 0;
  }
  // 其他错误中止本轮写回。
  if (r < 0) {
    return r;
  }

  // 保留创建时间，只更新本次结果对应的时间。
  r = do_op(CHECKPOINT_UPDATED_AT_KEY,
            checkpoint_metadata.at(CHECKPOINT_UPDATED_AT_KEY),
            CEPH_SNAP_MD_OP_UPDATE);
  // Same as status: -EINVAL means the checkpoint key is gone on the MDS.
  // 时间键消失也按成功结束，不撤销先前的状态更新。
  if (r == -EINVAL) {
    return 0;
  }
  // 时间更新失败时调用者可能已能看到新状态。
  if (r < 0) {
    return r;
  }

  // 失败原因非空时允许创建此前没有的错误键。
  if (!info.error_msg.empty()) {
    r = do_op(CHECKPOINT_ERROR_MSG_KEY, info.error_msg,
              CEPH_SNAP_MD_OP_CREATE);
    // 错误说明写入失败仍需报告，即使状态已写入。
    if (r < 0) {
      return r;
    }
  } else {
    // 没有新错误时清除旧失败说明。
    r = do_op(CHECKPOINT_ERROR_MSG_KEY, "", CEPH_SNAP_MD_OP_REMOVE);
    // 删除旧说明容忍键已不存在，其余错误仍向上传递。
    if (r < 0 && r != -EINVAL) {
      return r;
    }
  }

  return 0;
}

// 取已知检查点键与快照现有键的交集。
std::set<std::string> present_checkpoint_metadata_keys(
    const std::map<std::string, std::string> &snap_metadata) {
  std::set<std::string> keys;
  // 仅遍历固定清单，不把无关快照属性纳入清理范围。
  for (const auto &key : CHECKPOINT_METADATA_KEY_LIST) {
    // 可选错误键未出现时无需尝试删除。
    if (snap_metadata.count(key)) {
      keys.insert(key);
    }
  }
  return keys;
}

// 清理旧检查点的元数据，保留快照本身。
int remove_checkpoint_metadata(MountRef mnt, const std::string &snap_path,
                               const std::set<std::string> &metadata_keys) {
  // Delete the status key last. has_checkpoint() looks it up, so a failed
  // removal of an earlier key leaves the checkpoint visible and a later prune
  // can retry instead of leaving the remaining keys in place with no status.
  // 先记住调用者是否要求删除状态，留到最后执行。
  bool remove_status = metadata_keys.count(CHECKPOINT_STATUS_KEY) != 0;
  // 按固定次序清除时间和错误信息。
  for (const auto &key : CHECKPOINT_METADATA_KEY_LIST) {
    // 跳过状态和本次扫描未选中的键。
    if (key == CHECKPOINT_STATUS_KEY || !metadata_keys.count(key)) {
      continue;
    }
    // 每个键单独删除，已成功的操作无需等到整组结束。
    int r = remove_snap_metadata_key(mnt, snap_path, key);
    // 首次失败即返回，让后续扫描仍能凭状态键找到该项。
    if (r < 0) {
      return r;
    }
  }

  // 只有请求中包含状态键才结束该检查点的可见性。
  if (remove_status) {
    // 最后移除扫描入口。
    int r = remove_snap_metadata_key(mnt, snap_path, CHECKPOINT_STATUS_KEY);
    // 最后一步失败也交给清理调用方记录。
    if (r < 0) {
      return r;
    }
  }
  return 0;
}

} // namespace mirror
} // namespace cephfs
