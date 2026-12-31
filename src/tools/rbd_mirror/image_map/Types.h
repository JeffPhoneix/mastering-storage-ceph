// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_RBD_MIRROR_IMAGE_MAP_TYPES_H
#define CEPH_RBD_MIRROR_IMAGE_MAP_TYPES_H

#include <iosfwd>
#include <map>
#include <set>
#include <string>
#include <variant>

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/utime.h"
#include "tools/rbd_mirror/Types.h"

struct Context;

namespace ceph {
class Formatter;
}

namespace rbd {
namespace mirror {
namespace image_map {

// 全局镜像当前没有实例归属时使用的空字符串标记。
extern const std::string UNMAPPED_INSTANCE_ID;

// ImageMap 通过监听器把实例通知交给命名空间重放器转发。
struct Listener {
  // 支持通过监听器接口销毁具体实现。
  virtual ~Listener() {
  }

  // 请指定实例接管全局镜像，回调报告通知结果，不代表数据已追平。
  virtual void acquire_image(const std::string &global_image_id,
                             const std::string &instance_id,
                             Context* on_finish) = 0;
  // 要求旧实例释放镜像，调用方根据回调决定能否继续变更归属。
  virtual void release_image(const std::string &global_image_id,
                             const std::string &instance_id,
                             Context* on_finish) = 0;
  // 传递指定对端的镜像移除事件，区别于删除领导者上的归属键。
  virtual void remove_image(const std::string &mirror_uuid,
                            const std::string &global_image_id,
                            const std::string &instance_id,
                            Context* on_finish) = 0;
};

// 查找返回内存归属快照，供组装映射写入或选择通知目标。
struct LookupInfo {
  // 未找到状态和暂时解绑时都返回空实例标记。
  std::string instance_id = UNMAPPED_INSTANCE_ID;
  // 建立当前归属的时间，随映射写入并用于限制迁移频率。
  utime_t mapped_time;
};

// 每一步由 ImageMap 执行的外部动作，结果交回策略推进。
enum ActionType {
  // 尚未启动或已经耗尽外部动作。
  ACTION_TYPE_NONE,
  // 在领导者对象写入或覆盖该镜像的实例归属。
  ACTION_TYPE_MAP_UPDATE,
  // 从领导者对象删除全局 ID 对应的映射。
  ACTION_TYPE_MAP_REMOVE,
  // 通知目标实例接管镜像的重放工作。
  ACTION_TYPE_ACQUIRE,
  // 通知原实例释放该镜像。
  ACTION_TYPE_RELEASE
};

// 一次成员变更中传给策略的实例 ID 列表。
typedef std::vector<std::string> InstanceIds;
// 按全局 ID 去重，同一轮只需为每个镜像调度一次。
typedef std::set<std::string> GlobalImageIds;
// 按全局镜像 ID 索引对应的外部动作类型。
typedef std::map<std::string, ActionType> ImageActionTypes;

// 策略元数据的持久化类型标签，编码占 32 位。
enum PolicyMetaType : uint32_t {
  // 零值明确表示没有附加策略字段。
  POLICY_META_TYPE_NONE = 0,
};

// 当前写入映射时使用的空元数据，只有类型标签。
struct PolicyMetaNone {
  // 编码访问器通过该常量写出空类型。
  static const PolicyMetaType TYPE = POLICY_META_TYPE_NONE;

  // 空类型无需初始化额外字段。
  PolicyMetaNone() {
  }

  // 类型标签已由外层写入，此处不追加载荷。
  void encode(bufferlist& bl) const {
  }

  // 读取空类型无需继续移动迭代器。
  void decode(__u8 version, bufferlist::const_iterator& it) {
  }

  void dump(Formatter *f) const {
  }
};

// 未识别的类型统一落到这个占位分支，不保留原始载荷。
struct PolicyMetaUnknown {
  // 用无符号类型的全一位值表示本地未知标记。
  static const PolicyMetaType TYPE = static_cast<PolicyMetaType>(-1);

  // 默认构造占位对象，等待外层解码选择具体类型。
  PolicyMetaUnknown() {
  }

  // 未知内容无法还原，尝试重新编码会直接中止。
  void encode(bufferlist& bl) const {
    ceph_abort();
  }

  // 不解释未知字段，外层按结构长度跳过剩余内容。
  void decode(__u8 version, bufferlist::const_iterator& it) {
  }

  void dump(Formatter *f) const {
  }
};

// 用不同分支区分明确为空和当前版本无法识别的元数据。
typedef std::variant<PolicyMetaNone,
		     PolicyMetaUnknown> PolicyMeta;

// 封装映射记录中的策略附加数据，实例和时间由外层记录保存。
struct PolicyData {
  // 解码前默认为未知，写入前须选择可编码的具体分支。
  PolicyData()
    : policy_meta(PolicyMetaUnknown()) {
  }
  // 从已选定的策略元数据构造可供访问器分派的对象。
  PolicyData(const PolicyMeta &policy_meta)
    : policy_meta(policy_meta) {
  }

  // 当前分支决定类型标签与载荷的编解码方式。
  PolicyMeta policy_meta;

  // 返回当前分支的类型常量，未知分支不还原原始标签。
  PolicyMetaType get_policy_meta_type() const;

  // 依次写入版本化结构头、类型标签和对应载荷。
  void encode(bufferlist& bl) const;
  // 先解析类型再读取载荷，返回时迭代器越过该结构。
  void decode(bufferlist::const_iterator& it);
  void dump(Formatter *f) const;

  static std::list<PolicyData> generate_test_instances();
};

// 接入通用编解码接口，供调用方写入映射的策略缓冲区。
WRITE_CLASS_ENCODER(PolicyData);

std::ostream &operator<<(std::ostream &os, const ActionType &action_type);

} // namespace image_map
} // namespace mirror
} // namespace rbd

#endif // CEPH_RBD_MIRROR_IMAGE_MAP_TYPES_H
