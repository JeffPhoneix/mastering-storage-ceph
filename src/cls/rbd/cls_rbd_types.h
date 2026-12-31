// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_RBD_TYPES_H
#define CEPH_CLS_RBD_TYPES_H

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/object.h" // for snapid_t
#include "include/stringify.h"
#include "include/utime.h"
#include "msg/msg_types.h"
#include "include/rados/cls_traits.hpp"
#include <iosfwd>
#include <map>
#include <string>
#include <set>
#include <variant>

#include "cls_rbd_ops.h"

#define RBD_GROUP_REF "rbd_group_ref"

namespace ceph { class Formatter; }

namespace cls {
namespace rbd {

// 位图扩缩容按对象数检查此上限，超过即返回 -EINVAL，避免分配过大位图。
static const uint32_t MAX_OBJECT_MAP_OBJECT_COUNT = 256000000;
// 组成员键以此前缀隔离，按前缀扫描后才可交给 from_key。
static const std::string RBD_GROUP_IMAGE_KEY_PREFIX = "image_";

// 创建镜像时可把目录状态断言与新增操作组合，防止在停用的命名空间中登记镜像。
enum DirectoryState {
  // 目录处于允许添加条目的常规阶段。
  DIRECTORY_STATE_READY         = 0,
  // 暂停添加新条目，现有条目仍可被查询。
  DIRECTORY_STATE_ADD_DISABLED  = 1
};

// 目录状态以单字节传递，格式不随协商特性变化。
inline void encode(DirectoryState state, ceph::buffer::list& bl,
		   uint64_t features=0)
{
  ceph::encode(static_cast<uint8_t>(state), bl);
}

// 消费一个状态字节，具体允许哪些取值由目录方法判断。
inline void decode(DirectoryState &state, ceph::buffer::list::const_iterator& it)
{
  uint8_t int_state;
  ceph::decode(int_state, it);
  state = static_cast<DirectoryState>(int_state);
}

// 池命名空间级复制策略与单个镜像采用的复制方式分别管理。
enum MirrorMode {
  // 关闭该范围内的镜像复制。
  MIRROR_MODE_DISABLED  = 0,
  // 由调用方逐个选择要复制的镜像。
  MIRROR_MODE_IMAGE     = 1,
  // 按池策略管理符合条件的镜像。
  MIRROR_MODE_POOL      = 2,
  // 只初始化复制环境，尚未选择按池或按镜像启用。
  MIRROR_MODE_INIT_ONLY = 3
};

// 组对象上的成员记录区分已完成和仍需收尾的双向关联。
enum GroupImageLinkState {
  // 组侧已经确认成员关联。
  GROUP_IMAGE_LINK_STATE_ATTACHED,
  // 关联尚未完成，可在更新镜像侧引用前先登记。
  GROUP_IMAGE_LINK_STATE_INCOMPLETE
};

// 组成员键的值只需用一个字节表示关联阶段。
inline void encode(const GroupImageLinkState &state, ceph::buffer::list& bl,
		   uint64_t features=0)
{
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 从成员值取回关联阶段，镜像身份另从键解析。
inline void decode(GroupImageLinkState &state, ceph::buffer::list::const_iterator& it)
{
  uint8_t int_state;
  using ceph::decode;
  decode(int_state, it);
  state = static_cast<GroupImageLinkState>(int_state);
}

// 方向以本地站点为参照，三个取值是互斥枚举。
enum MirrorPeerDirection {
  // 本地只接收远端数据。
  MIRROR_PEER_DIRECTION_RX    = 0,
  // 本地只向远端发送，允许由探测路径登记。
  MIRROR_PEER_DIRECTION_TX    = 1,
  // 本地同时接收和发送。
  MIRROR_PEER_DIRECTION_RX_TX = 2
};

std::ostream& operator<<(std::ostream& os,
                         MirrorPeerDirection mirror_peer_direction);

// 对端配置写入复制对象时与新增请求、列表响应共用同一记录格式。
struct MirrorPeer {
  // 默认构造供解码使用，旧版记录缺少方向时保留双向设置。
  MirrorPeer() {
  }
  // 建立对端配置时不要求已有最近联系时间。
  MirrorPeer(const std::string &uuid,
             MirrorPeerDirection mirror_peer_direction,
             const std::string& site_name,
             const std::string& client_name,
             const std::string& mirror_uuid)
    : uuid(uuid), mirror_peer_direction(mirror_peer_direction),
      site_name(site_name), client_name(client_name),
      mirror_uuid(mirror_uuid) {
  }

  // 本地分配的对端编号，用来构造对端键，碰撞时新增调用方可重新生成。
  std::string uuid;

  // 新记录默认双向，接收能力决定是否必须提供访问账户。
  MirrorPeerDirection mirror_peer_direction = MIRROR_PEER_DIRECTION_RX_TX;
  // 站点名称在同一对端列表中需要唯一。
  std::string site_name;
  // 本地从远端拉取数据时使用的客户端身份。
  std::string client_name;  // RX property
  // 远端复制域标识可暂为空，探测后可补全。
  std::string mirror_uuid;
  // 对端最近一次探测时由服务端记录的时间。
  utime_t last_seen;

  // 检查记录自身的字段约束，手工新增还会另行拒绝仅发送方向。
  inline bool is_valid() const {
    switch (mirror_peer_direction) {
    // 只发送时本地无需提供拉取数据的账户。
    case MIRROR_PEER_DIRECTION_TX:
      break;
    // 只要包含接收方向就要能以指定账户访问远端。
    case MIRROR_PEER_DIRECTION_RX:
    case MIRROR_PEER_DIRECTION_RX_TX:
      // 缺少访问账户时不能作为接收端配置使用。
      if (client_name.empty()) {
        return false;
      }
      break;
    // 未知方向无法确定账户要求，直接判为无效。
    default:
      return false;
    }
    // 所有方向都必须有本地对端编号和站点名。
    return (!uuid.empty() && !site_name.empty());
  }

  // 写入兼容旧版的前缀及方向、远端标识和时间扩展。
  void encode(ceph::buffer::list &bl) const;
  // 从游标读一条记录，旧版缺少的成员沿用原值。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<MirrorPeer> generate_test_instances();

  // 比较完整对端记录，最近联系时间也参与判等。
  bool operator==(const MirrorPeer &rhs) const;
  // 任一身份、配置或时间字段变化都视为不同。
  bool operator!=(const MirrorPeer &rhs) const {
    return (!(*this == rhs));
  }
};

std::ostream& operator<<(std::ostream& os, const MirrorMode& mirror_mode);
std::ostream& operator<<(std::ostream& os, const MirrorPeer& peer);

WRITE_CLASS_ENCODER(MirrorPeer);

// 单个镜像的复制方式决定重放使用的增量来源。
enum MirrorImageMode {
  // 按镜像日志重放写入。
  MIRROR_IMAGE_MODE_JOURNAL  = 0,
  // 在镜像快照之间复制变更。
  MIRROR_IMAGE_MODE_SNAPSHOT = 1,
};

// 镜像复制配置的生命周期与守护进程实时上报的状态相互独立。
enum MirrorImageState {
  // 正在撤销该镜像的复制配置。
  MIRROR_IMAGE_STATE_DISABLING = 0,
  // 该镜像已启用复制。
  MIRROR_IMAGE_STATE_ENABLED   = 1,
  // 该记录标识复制已停用。
  MIRROR_IMAGE_STATE_DISABLED  = 2,
  // 创建期间也可接收镜像状态上报。
  MIRROR_IMAGE_STATE_CREATING  = 3,
};

// 本地镜像编号在键中，值中保存跨站点身份和复制配置。
struct MirrorImage {
  // 预留供解码的记录，默认阶段尚不能表示已启用。
  MirrorImage() {
  }
  // 用明确的复制模式、全局编号和阶段构造登记值。
  MirrorImage(MirrorImageMode mode, const std::string &global_image_id,
              MirrorImageState state)
    : mode(mode), global_image_id(global_image_id), state(state) {
  }

  // 第 1 版记录没有模式字段，新实例按日志复制解释。
  MirrorImageMode mode = MIRROR_IMAGE_MODE_JOURNAL;
  // 各站点以此编号关联同一镜像，本地镜像编号可不同。
  std::string global_image_id;
  // 阶段单独持久化，不能仅凭记录存在判断是否已启用。
  MirrorImageState state = MIRROR_IMAGE_STATE_DISABLING;

  // 先写全局编号与阶段，再追加复制模式。
  void encode(ceph::buffer::list &bl) const;
  // 兼容只携带全局编号和阶段的旧记录。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<MirrorImage> generate_test_instances();

  // 同一全局编号在不同模式或阶段下仍是不同记录。
  bool operator==(const MirrorImage &rhs) const;
  // 按模式、全局编号、阶段依次比较。
  bool operator<(const MirrorImage &rhs) const;
};

std::ostream& operator<<(std::ostream& os, const MirrorImageMode& mirror_mode);
std::ostream& operator<<(std::ostream& os, const MirrorImageState& mirror_state);
std::ostream& operator<<(std::ostream& os, const MirrorImage& mirror_image);

WRITE_CLASS_ENCODER(MirrorImage);

// 站点上报的重放阶段也用作状态汇总的分类键。
enum MirrorImageStatusState {
  // 尚无可确定的重放阶段。
  MIRROR_IMAGE_STATUS_STATE_UNKNOWN         = 0,
  // 重放遇到错误，具体原因见站点说明。
  MIRROR_IMAGE_STATUS_STATE_ERROR           = 1,
  // 正在同步镜像内容。
  MIRROR_IMAGE_STATUS_STATE_SYNCING         = 2,
  // 正在启动重放流程。
  MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY = 3,
  // 已进入持续重放阶段。
  MIRROR_IMAGE_STATUS_STATE_REPLAYING       = 4,
  // 正在停止重放，尚未完成收尾。
  MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY = 5,
  // 重放已经停止，进程本身仍可能在线。
  MIRROR_IMAGE_STATUS_STATE_STOPPED         = 6,
};

// 状态码统一占一个字节，便于状态记录与汇总键共用。
inline void encode(const MirrorImageStatusState &state, ceph::buffer::list& bl,
		   uint64_t features=0)
{
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 从单字节恢复重放阶段，不据此判断实例是否在线。
inline void decode(MirrorImageStatusState &state,
                   ceph::buffer::list::const_iterator& it)
{
  uint8_t int_state;
  using ceph::decode;
  decode(int_state, it);
  state = static_cast<MirrorImageStatusState>(int_state);
}

std::ostream& operator<<(std::ostream& os, const MirrorImageStatusState& state);

// 每条记录描述一个站点对指定镜像的重放情况。
struct MirrorImageSiteStatus {
  // 空复制标识专用于本地项，聚合编码靠它分离远端列表。
  static const std::string LOCAL_MIRROR_UUID;

  // 默认对象可作为缺少本地状态时的兼容占位值。
  MirrorImageSiteStatus() {}
  // 上报时提供站点、阶段和说明，服务端另行记录时间与来源。
  MirrorImageSiteStatus(const std::string& mirror_uuid,
                        MirrorImageStatusState state,
                        const std::string &description)
    : mirror_uuid(mirror_uuid), state(state), description(description) {
  }

  // 聚合结果靠此字段区分站点，磁盘记录的站点由键提供。
  std::string mirror_uuid = LOCAL_MIRROR_UUID;
  // 无有效上报时保留未知阶段。
  MirrorImageStatusState state = MIRROR_IMAGE_STATUS_STATE_UNKNOWN;
  // 携带重放进度或失败原因等补充信息。
  std::string description;
  // 服务端写入状态时记录的最后更新时间。
  utime_t last_update;
  // 读状态时由来源是否仍在观察者集合中确定，磁盘值固定写为假。
  bool up = false;

  // 只写站点字段，由调用方指定是否包含站点标识。
  void encode_meta(uint8_t version, ceph::buffer::list &bl) const;
  // 使用外层提供的版本解析没有独立结构头的字段。
  void decode_meta(uint8_t version, ceph::buffer::list::const_iterator &it);

  // 单独传输时本地项使用旧版，远端项要求读者理解新版。
  void encode(ceph::buffer::list &bl) const;
  // 从独立结构头确定字段布局。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  std::string state_to_string() const;

  // 比较阶段、说明和在线标记，忽略更新时间及站点编号。
  bool operator==(const MirrorImageSiteStatus &rhs) const;

  static std::list<MirrorImageSiteStatus> generate_test_instances();
};
WRITE_CLASS_ENCODER(MirrorImageSiteStatus);

std::ostream& operator<<(std::ostream& os, const MirrorImageSiteStatus& status);

// 持久化时在普通状态前增加上报者身份，便于清理失联实例。
struct MirrorImageSiteStatusOnDisk : cls::rbd::MirrorImageSiteStatus {
  // 原始请求的来源实例，统一地址类型后用于匹配观察者。
  entity_inst_t origin;

  // 读取磁盘值时依次填充来源和继承的状态字段。
  MirrorImageSiteStatusOnDisk() {
  }
  // 从上报内容复制状态，来源仍需由服务端补入。
  MirrorImageSiteStatusOnDisk(const cls::rbd::MirrorImageSiteStatus &status) :
    cls::rbd::MirrorImageSiteStatus(status) {
  }

  // 按协议特性单独编码来源实例。
  void encode_meta(ceph::buffer::list &bl, uint64_t features) const;
  // 只消费来源段即可判断记录属于哪个实例。
  void decode_meta(ceph::buffer::list::const_iterator &it);

  // 连续写入来源和站点状态两个独立结构。
  void encode(ceph::buffer::list &bl, uint64_t features) const;
  // 读取完整磁盘值并统一来源地址的类型。
  void decode(ceph::buffer::list::const_iterator &it);

  static std::list<MirrorImageSiteStatusOnDisk> generate_test_instances();
};
WRITE_CLASS_ENCODER_FEATURES(MirrorImageSiteStatusOnDisk)

// 聚合同一全局镜像在本地与远端的状态，兼容旧版单站点响应。
struct MirrorImageStatus {
  // 保留各站点的排列次序以便逐项编解码。
  typedef std::list<MirrorImageSiteStatus> MirrorImageSiteStatuses;

  // 空集合可以表示尚未收集到任何站点状态。
  MirrorImageStatus() {}
  // 从已有状态列表复制构造，不自动按站点去重。
  MirrorImageStatus(const MirrorImageSiteStatuses& statuses)
    : mirror_image_site_statuses(statuses) {
  }

  // 编码远端数量时假设至多有一个本地项。
  MirrorImageSiteStatuses mirror_image_site_statuses;

  // 成功时向输出指针复制首个本地项，缺失时返回 -ENOENT。
  int get_local_mirror_image_site_status(MirrorImageSiteStatus* status) const;

  // 将本地项或占位值放在前缀，随后写有效位和远端状态。
  void encode(ceph::buffer::list &bl) const;
  // 旧格式追加本地项，新格式按有效位和远端数量调整列表。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  // 按顺序沿用单站点状态的比较规则。
  bool operator==(const MirrorImageStatus& rhs) const;

  static std::list<MirrorImageStatus> generate_test_instances();
};
WRITE_CLASS_ENCODER(MirrorImageStatus);

std::ostream& operator<<(std::ostream& os, const MirrorImageStatus& status);

// 父定位信息指向具体快照，重叠范围由另一个接口提供。
struct ParentImageSpec {
  // 父镜像所在池的编号，负值不能组成有效父引用。
  int64_t pool_id = -1;
  // 父镜像所属的池命名空间，空串允许指向默认空间。
  std::string pool_namespace;
  // 父镜像在该池命名空间内的稳定编号。
  std::string image_id;
  // 继承数据所基于的父快照，未设置时使用无快照哨兵。
  snapid_t snap_id = CEPH_NOSNAP;

  // 默认构造的空引用无法通过 exists 检查。
  ParentImageSpec() {
  }
  // 以父镜像位置和具体快照编号建立引用。
  ParentImageSpec(int64_t pool_id, const std::string& pool_namespace,
                  const std::string& image_id, snapid_t snap_id)
    : pool_id(pool_id), pool_namespace(pool_namespace), image_id(image_id),
      snap_id(snap_id) {
  }

  // 只检查定位字段齐全，不向存储池查询父快照是否仍在。
  bool exists() const {
    return (pool_id >= 0 && !image_id.empty() && snap_id != CEPH_NOSNAP);
  }

  // 同一父镜像的不同快照或不同命名空间都要分开比较。
  bool operator==(const ParentImageSpec& rhs) const {
    return ((pool_id == rhs.pool_id) &&
            (pool_namespace == rhs.pool_namespace) &&
            (image_id == rhs.image_id) &&
            (snap_id == rhs.snap_id));
  }

  // 任一定位分量不同即视为不同父引用。
  bool operator!=(const ParentImageSpec& rhs) const {
    return !(*this == rhs);
  }

  // 按池、命名空间、镜像和快照的次序传输。
  void encode(ceph::buffer::list &bl) const;
  // 还原定位字段后调用方可用 exists 判断引用是否完整。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<ParentImageSpec> generate_test_instances();
};

WRITE_CLASS_ENCODER(ParentImageSpec);

std::ostream& operator<<(std::ostream& os, const ParentImageSpec& rhs);

// 父快照下的子引用定位到镜像，快照编号由父侧键提供。
struct ChildImageSpec {
  // 子镜像所在池，默认值表示尚未指定。
  int64_t pool_id = -1;
  // 子镜像所在的池命名空间，第 1 版没有此字段。
  std::string pool_namespace;
  // 子镜像在其命名空间内的编号。
  std::string image_id;

  // 从旧格式解码到新对象时，命名空间默认为空。
  ChildImageSpec() {}
  // 构造可加入父快照子引用集合的完整键。
  ChildImageSpec(int64_t pool_id, const std::string& pool_namespace,
                 const std::string& image_id)
    : pool_id(pool_id), pool_namespace(pool_namespace), image_id(image_id) {
  }

  // 在旧版池和镜像编号之后追加命名空间。
  void encode(ceph::buffer::list &bl) const;
  // 根据版本决定是否读取尾部的命名空间。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<ChildImageSpec> generate_test_instances();

  // 池、命名空间和镜像编号全部一致才是同一个子引用。
  inline bool operator==(const ChildImageSpec& rhs) const {
    return (pool_id == rhs.pool_id &&
            pool_namespace == rhs.pool_namespace &&
            image_id == rhs.image_id);
  }
  // 有序集合按完整位置排序，避免跨池或跨命名空间错误去重。
  inline bool operator<(const ChildImageSpec& rhs) const {
    // 池不同就无需比较各池内部的标识。
    if (pool_id != rhs.pool_id) {
      return pool_id < rhs.pool_id;
    }
    // 同池下先区分命名空间。
    if (pool_namespace != rhs.pool_namespace) {
      return pool_namespace < rhs.pool_namespace;
    }
    // 仅在同一命名空间内按镜像编号排序。
    return image_id < rhs.image_id;
  }
};
WRITE_CLASS_ENCODER(ChildImageSpec);

std::ostream& operator<<(std::ostream& os, const ChildImageSpec& rhs);

// 父快照用有序集合排除重复的子镜像身份。
typedef std::set<ChildImageSpec> ChildImageSpecs;

// 组成员身份既可二进制传输，也能转换成组对象的成员键。
struct GroupImageSpec {
  // 默认池编号使首次分页请求生成空游标。
  GroupImageSpec() {}

  // 用镜像编号和所在池构造组成员定位信息。
  GroupImageSpec(const std::string &image_id, int64_t pool_id)
    : image_id(image_id), pool_id(pool_id) {}

  // 调用者需先按成员前缀筛选键，空输出返回 -EINVAL，缺少分隔符返回 -EIO。
  static int from_key(const std::string &image_key, GroupImageSpec *spec);

  // 成员键中分隔符之后的镜像编号。
  std::string image_id;
  // 成员所在池，值为 -1 时不生成具体成员键。
  int64_t pool_id = -1;

  // 消息内成员身份按镜像编号、池编号排列。
  void encode(ceph::buffer::list &bl) const;
  // 解包传输格式时无需解析成员键的文本前缀。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<GroupImageSpec> generate_test_instances();

  // 生成按池编号排序的成员键，可直接作为下一页的起点。
  std::string image_key();

  // 两个成员必须同时匹配镜像编号和池编号。
  bool operator==(const GroupImageSpec&) const = default;
};
WRITE_CLASS_ENCODER(GroupImageSpec);

// 组成员列表将成员键中的身份和键值中的关联状态合成一条结果。
struct GroupImageStatus {
  // 空成员以关联未完成为初态。
  GroupImageStatus() {}
  // 从分开的镜像、池和阶段字段构造成员结果。
  GroupImageStatus(const std::string &image_id,
		   int64_t pool_id,
		   GroupImageLinkState state)
    : spec(image_id, pool_id), state(state) {}

  // 列表扫描已有解析好的成员身份时直接与状态配对。
  GroupImageStatus(GroupImageSpec spec,
		   GroupImageLinkState state)
    : spec(spec), state(state) {}

  // 定位成员镜像，也用于生成分页游标。
  GroupImageSpec spec;
  // 默认未完成，避免把尚未确认的双向关联当成已建立。
  GroupImageLinkState state = GROUP_IMAGE_LINK_STATE_INCOMPLETE;

  // 将成员身份与阶段一起写进消息。
  void encode(ceph::buffer::list &bl) const;
  // 从列表项依次还原成员及其关联阶段。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<GroupImageStatus> generate_test_instances();

  std::string state_to_string() const;
};

WRITE_CLASS_ENCODER(GroupImageStatus);

// 镜像头通过 RBD_GROUP_REF 保存指向组对象的反向引用。
struct GroupSpec {
  // 默认引用未指定组，不能通过有效性检查。
  GroupSpec() {}
  // 使用组编号和组所在池构造反向引用。
  GroupSpec(const std::string &group_id, int64_t pool_id)
    : group_id(group_id), pool_id(pool_id) {}

  // 所属组的稳定编号，组改名无需替换此值。
  std::string group_id;
  // 组所在池可能与成员镜像所在池不同。
  int64_t pool_id = -1;

  // 反向引用值先写池编号再写组编号。
  void encode(ceph::buffer::list &bl) const;
  // 从镜像头恢复所属组的位置。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;
  // 组编号非空且池编号不等于 -1 即通过本地检查。
  bool is_valid() const;

  static std::list<GroupSpec> generate_test_instances();
};

WRITE_CLASS_ENCODER(GroupSpec);

// 外层命名空间以固定的四字节类型码选择后续载荷。
enum SnapshotNamespaceType : uint32_t {
  // 用户快照只需类型码。
  SNAPSHOT_NAMESPACE_TYPE_USER   = 0,
  // 组快照携带组和组快照身份。
  SNAPSHOT_NAMESPACE_TYPE_GROUP  = 1,
  // 回收站快照保留原名称及原类型。
  SNAPSHOT_NAMESPACE_TYPE_TRASH  = 2,
  // 镜像复制快照携带角色及复制进度。
  SNAPSHOT_NAMESPACE_TYPE_MIRROR = 3,
};

// 普通用户快照共用一个无附加字段的命名空间。
struct UserSnapshotNamespace {
  // 访问器用此常量写入用户类型标签。
  static const SnapshotNamespaceType SNAPSHOT_NAMESPACE_TYPE =
    SNAPSHOT_NAMESPACE_TYPE_USER;

  // 默认构造即可表示用户空间。
  UserSnapshotNamespace() {}

  // 标签已经完整表达用户空间，无需追加正文。
  void encode(ceph::buffer::list& bl) const {}
  // 不消费字节，后续字段由外层继续读取。
  void decode(ceph::buffer::list::const_iterator& it) {}

  void dump(ceph::Formatter *f) const {}

  // 任意两个用户空间相同，具体快照由外层名称或编号区分。
  inline bool operator==(const UserSnapshotNamespace& usn) const {
    return true;
  }

  // 没有可使两个用户空间不同的内部字段。
  inline bool operator!=(const UserSnapshotNamespace& usn) const {
    return false;
  }

  // 用户空间内部不区分先后次序。
  inline bool operator<(const UserSnapshotNamespace& usn) const {
    return false;
  }
};

// 成员镜像的快照通过此载荷关联到创建它的组快照。
struct GroupSnapshotNamespace {
  // 组类型码使解码器选择含三个定位字段的布局。
  static const SnapshotNamespaceType SNAPSHOT_NAMESPACE_TYPE =
    SNAPSHOT_NAMESPACE_TYPE_GROUP;

  // 解码前先构造空的组快照载荷。
  GroupSnapshotNamespace() {}

  // 将组所在池、组编号及组快照批次绑定在一起。
  GroupSnapshotNamespace(int64_t _group_pool,
			 const std::string &_group_id,
			 const std::string &_group_snapshot_id)
    : group_id(_group_id), group_pool(_group_pool),
      group_snapshot_id(_group_snapshot_id) {}

  // 标识发起快照的组，独立于可修改的组名。
  std::string group_id;
  // 定位组对象所在的池，成员镜像可位于其他池。
  int64_t group_pool = 0;
  // 标识该组的一次快照，与成员自己的快照编号分开。
  std::string group_snapshot_id;

  // 在外层标签后写出组位置和快照批次。
  void encode(ceph::buffer::list& bl) const;
  // 从载荷恢复该成员所对应的组快照。
  void decode(ceph::buffer::list::const_iterator& it);

  void dump(ceph::Formatter *f) const;

  // 只有组位置和批次都一致才属于同一组快照空间。
  inline bool operator==(const GroupSnapshotNamespace& gsn) const {
    return group_pool == gsn.group_pool &&
	   group_id == gsn.group_id &&
	   group_snapshot_id == gsn.group_snapshot_id;
  }

  // 任一定位字段改变都会切换组快照空间。
  inline bool operator!=(const GroupSnapshotNamespace& gsn) const {
    return !operator==(gsn);
  }

  // 按组位置排序，同一组内再按快照批次排序。
  inline bool operator<(const GroupSnapshotNamespace& gsn) const {
    // 首先区分存放组对象的池。
    if (group_pool != gsn.group_pool) {
      return group_pool < gsn.group_pool;
    }
    // 同一池内再区分不同组。
    if (group_id != gsn.group_id) {
      return group_id < gsn.group_id;
    }
    // 同组的多次快照最终按组快照编号区分。
    return group_snapshot_id < gsn.group_snapshot_id;
  }
};

// 快照移入回收站后由此载荷保留改名前的信息。
struct TrashSnapshotNamespace {
  // 外层类型切换为回收站，原类型保存在正文中。
  static const SnapshotNamespaceType SNAPSHOT_NAMESPACE_TYPE =
    SNAPSHOT_NAMESPACE_TYPE_TRASH;

  // 原名在快照当前名称被替换成随机编号之前取得。
  std::string original_name;
  // 只保存原空间的类型，默认来自用户空间。
  SnapshotNamespaceType original_snapshot_namespace_type =
    SNAPSHOT_NAMESPACE_TYPE_USER;

  // 解码前以空名称和用户来源初始化。
  TrashSnapshotNamespace() {}
  // 移入时同时捕获原空间类别与名称。
  TrashSnapshotNamespace(SnapshotNamespaceType original_snapshot_namespace_type,
                         const std::string& original_name)
    : original_name(original_name),
      original_snapshot_namespace_type(original_snapshot_namespace_type) {}

  // 写出原名称及四字节原类型码。
  void encode(ceph::buffer::list& bl) const;
  // 读取移入前的信息，不重建原空间的其他载荷。
  void decode(ceph::buffer::list::const_iterator& it);
  void dump(ceph::Formatter *f) const;

  // 回收站空间判等忽略原名和原类型，不能用它识别具体快照。
  inline bool operator==(const TrashSnapshotNamespace& usn) const {
    return true;
  }
  // 原始信息不同也不会使两个回收站空间判为不同。
  inline bool operator!=(const TrashSnapshotNamespace& usn) const {
    return false;
  }
  // 排序时所有回收站空间处于同一等价类。
  inline bool operator<(const TrashSnapshotNamespace& usn) const {
    return false;
  }
};

// 快照角色和是否记录降级共同决定状态码，复制完成度另存。
enum MirrorSnapshotState {
  // 在主端生成的常规镜像快照。
  MIRROR_SNAPSHOT_STATE_PRIMARY             = 0,
  // 主端生成并标记降级的快照。
  MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED     = 1,
  // 非主端接收复制时使用的快照角色。
  MIRROR_SNAPSHOT_STATE_NON_PRIMARY         = 2,
  // 非主端记录的降级快照，仍按非主端维护复制进度。
  MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED = 3,
};

// 将角色与降级组合编码为单字节状态码。
inline void encode(const MirrorSnapshotState &state, ceph::buffer::list& bl,
                   uint64_t features=0) {
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 从命名空间正文开头读取角色码，后面的完成位单独解析。
inline void decode(MirrorSnapshotState &state, ceph::buffer::list::const_iterator& it) {
  using ceph::decode;
  uint8_t int_state;
  decode(int_state, it);
  state = static_cast<MirrorSnapshotState>(int_state);
}

std::ostream& operator<<(std::ostream& os, MirrorSnapshotState type);

// 重放时以远端快照编号为键，查找本地对应的快照编号。
typedef std::map<uint64_t, uint64_t> SnapSeqs;

// 镜像快照保存跨站点关联及可用于继续复制的进度。
struct MirrorSnapshotNamespace {
  // 此标签决定按镜像复制布局解析快照正文。
  static const SnapshotNamespaceType SNAPSHOT_NAMESPACE_TYPE =
    SNAPSHOT_NAMESPACE_TYPE_MIRROR;

  // 未明确指定角色时按非主端初始化。
  MirrorSnapshotState state = MIRROR_SNAPSHOT_STATE_NON_PRIMARY;
  // 标记这次快照复制是否完成，独立于主端或降级身份。
  bool complete = false;
  // 尚与本快照关联的对端编号集合，解除关联时逐项移除。
  std::set<std::string> mirror_peer_uuids;

  // 非主端记录数据来自哪个主复制域。
  std::string primary_mirror_uuid;
  // 两种角色共享同一个编号槽，线上只编码一次。
  union {
    // 非主端用它定位主端快照，哨兵表示没有指定快照。
    snapid_t primary_snap_id = CEPH_NOSNAP;
    // 主端记录从哪个快照起数据未变，匹配同步起点时可跳过数据复制。
    snapid_t clean_since_snap_id;
  };
  // 非主端按对象记录复制进度，零表示没有可用的正进度。
  uint64_t last_copied_object_number = 0;
  // 保存跨站点快照编号对应关系，用于继续重放。
  SnapSeqs snap_seqs;

  // 默认实例尚未关联任何主端快照。
  MirrorSnapshotNamespace() {
  }
  // 创建时只指定角色及站点关联，复制进度保持初值。
  MirrorSnapshotNamespace(MirrorSnapshotState state,
                          const std::set<std::string> &mirror_peer_uuids,
                          const std::string& primary_mirror_uuid,
                          snapid_t primary_snap_id)
    : state(state), mirror_peer_uuids(mirror_peer_uuids),
      primary_mirror_uuid(primary_mirror_uuid),
      primary_snap_id(primary_snap_id) {
  }
  // 恢复已有快照时一并接收完成位、对象进度和快照映射。
  MirrorSnapshotNamespace(MirrorSnapshotState state,
                          const std::set<std::string> &mirror_peer_uuids,
                          const std::string& primary_mirror_uuid,
                          snapid_t primary_snap_id,
                          bool complete,
                          uint64_t last_copied_object_number,
                          const SnapSeqs& snap_seqs)
    : state(state), complete(complete), mirror_peer_uuids(mirror_peer_uuids),
      primary_mirror_uuid(primary_mirror_uuid),
      primary_snap_id(primary_snap_id),
      last_copied_object_number(last_copied_object_number),
      snap_seqs(snap_seqs) {
  }

  // 主端产生的降级快照仍属于主端类别。
  inline bool is_primary() const {
    return (state == MIRROR_SNAPSHOT_STATE_PRIMARY ||
            state == MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED);
  }

  // 判断是否按非主端解释来源与进度，包含已降级情形。
  inline bool is_non_primary() const {
    return (state == MIRROR_SNAPSHOT_STATE_NON_PRIMARY ||
            state == MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED);
  }

  // 主端与非主端都能携带降级标记。
  inline bool is_demoted() const {
    return (state == MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED ||
            state == MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED);
  }

  // 只有非主端同时缺少主复制域和主快照编号才视为孤立。
  inline bool is_orphan() const {
    return (is_non_primary() &&
            primary_mirror_uuid.empty() &&
            primary_snap_id == CEPH_NOSNAP);
  }

  // 写入角色、站点关联和复制检查点，共享编号槽只写一次。
  void encode(ceph::buffer::list& bl) const;
  // 还原快照正文后需结合角色解释共享编号。
  void decode(ceph::buffer::list::const_iterator& it);

  void dump(ceph::Formatter *f) const;

  // 完整比较角色、对端与进度，单独推进对象进度也会改变结果。
  inline bool operator==(const MirrorSnapshotNamespace& rhs) const {
    return state == rhs.state &&
           complete == rhs.complete &&
           mirror_peer_uuids == rhs.mirror_peer_uuids &&
           primary_mirror_uuid == rhs.primary_mirror_uuid &&
           primary_snap_id == rhs.primary_snap_id &&
           last_copied_object_number == rhs.last_copied_object_number &&
           snap_seqs == rhs.snap_seqs;
  }

  // 通过完整判等判断镜像快照记录是否发生变化。
  inline bool operator!=(const MirrorSnapshotNamespace& rhs) const {
    return !operator==(rhs);
  }

  // 按与判等相同的字段逐层确定顺序。
  inline bool operator<(const MirrorSnapshotNamespace& rhs) const {
    // 先按状态区分角色和降级情形。
    if (state != rhs.state) {
      return state < rhs.state;
    // 同一角色下未完成记录排在已完成记录之前。
    } else if (complete != rhs.complete) {
      return complete < rhs.complete;
    // 再以关联的对端集合区分复制范围。
    } else if (mirror_peer_uuids != rhs.mirror_peer_uuids) {
      return mirror_peer_uuids < rhs.mirror_peer_uuids;
    // 对端集合相同时比较来源复制域。
    } else if (primary_mirror_uuid != rhs.primary_mirror_uuid) {
      return primary_mirror_uuid < rhs.primary_mirror_uuid;
    // 比较共享编号槽，主端也通过该槽参与排序。
    } else if (primary_snap_id != rhs.primary_snap_id) {
      return primary_snap_id < rhs.primary_snap_id;
    // 进度不同则按已复制对象号排序。
    } else if (last_copied_object_number != rhs.last_copied_object_number) {
      return last_copied_object_number < rhs.last_copied_object_number;
    // 其余字段完全相同才比较快照编号映射。
    } else {
      return snap_seqs < rhs.snap_seqs;
    }
  }
};

// 未知类型使用无载荷占位对象，允许继续读取外层快照记录。
struct UnknownSnapshotNamespace {
  // 用固定哨兵标识未知类型，无法由它找回原始类型码。
  static const SnapshotNamespaceType SNAPSHOT_NAMESPACE_TYPE =
    static_cast<SnapshotNamespaceType>(-1);

  // 遇到未识别标签时构造这个空占位对象。
  UnknownSnapshotNamespace() {}

  // 重新编码不会带回未知类型原有的载荷。
  void encode(ceph::buffer::list& bl) const {}
  // 不猜测字段长度，由外层按结构边界跳过剩余字节。
  void decode(ceph::buffer::list::const_iterator& it) {}
  void dump(ceph::Formatter *f) const {}

  // 不同未知标签解码后都成为相同的占位类型。
  inline bool operator==(const UnknownSnapshotNamespace& gsn) const {
    return true;
  }

  // 占位对象没有可用于区分原始记录的字段。
  inline bool operator!=(const UnknownSnapshotNamespace& gsn) const {
    return false;
  }

  // 未知类型之间不再细分排序。
  inline bool operator<(const UnknownSnapshotNamespace& gsn) const {
    return false;
  }
};

std::ostream& operator<<(std::ostream& os, const SnapshotNamespaceType& type);
std::ostream& operator<<(std::ostream& os, const UserSnapshotNamespace& ns);
std::ostream& operator<<(std::ostream& os, const GroupSnapshotNamespace& ns);
std::ostream& operator<<(std::ostream& os, const TrashSnapshotNamespace& ns);
std::ostream& operator<<(std::ostream& os, const MirrorSnapshotNamespace& ns);
std::ostream& operator<<(std::ostream& os, const UnknownSnapshotNamespace& ns);

// 每条快照只持有一种命名空间载荷，协议标签由各类型自行定义。
typedef std::variant<UserSnapshotNamespace,
		     GroupSnapshotNamespace,
		     TrashSnapshotNamespace,
		     MirrorSnapshotNamespace,
		     UnknownSnapshotNamespace> SnapshotNamespaceVariant;

// 包装变体以统一管理版本、记录边界和访问方式。
struct SnapshotNamespace : public SnapshotNamespaceVariant {
  // 允许从具体命名空间直接构造包装对象。
  using SnapshotNamespaceVariant::SnapshotNamespaceVariant;

  // 将稳定的协议类型码和对应载荷放入同一个长度范围内。
  void encode(ceph::buffer::list& bl) const;
  // 未知标签转换为占位类型，跳过该记录中未识别的剩余部分。
  void decode(ceph::buffer::list::const_iterator& it);
  void dump(ceph::Formatter *f) const;

  // 只读访问把当前载荷以常量引用交给编码或类型查询函数。
  template <typename F>
  decltype(auto) visit(F&& f) const & {
    return std::visit(std::forward<F>(f), static_cast<const SnapshotNamespaceVariant&>(*this));
  }
  // 可写访问使解码器直接填充已选中的载荷。
  template <typename F>
  decltype(auto) visit(F&& f) & {
    return std::visit(std::forward<F>(f), static_cast<SnapshotNamespaceVariant&>(*this));
  }
  static std::list<SnapshotNamespace> generate_test_instances();
};
WRITE_CLASS_ENCODER(SnapshotNamespace);

std::ostream& operator<<(std::ostream& os, const SnapshotNamespace& ns);

// 取当前类型的协议编号，未知类型返回占位哨兵。
SnapshotNamespaceType get_snap_namespace_type(
    const SnapshotNamespace& snapshot_namespace);

// 快照查询响应只携带客户端需要的身份、大小、时间及子引用数。
struct SnapshotInfo {
  // 快照的数值编号，默认尚未指向具体快照。
  snapid_t id = CEPH_NOSNAP;
  // 名称需要结合所属空间解释，默认使用用户空间。
  cls::rbd::SnapshotNamespace snapshot_namespace = {UserSnapshotNamespace{}};
  // 当前名称，移入回收站后可能已经替换。
  std::string name;
  // 创建该快照时镜像的逻辑字节数。
  uint64_t image_size = 0;
  // 服务端记录的快照创建时间。
  utime_t timestamp;
  // 父快照上登记的子镜像引用数，非零时妨碍删除。
  uint32_t child_count = 0;

  // 为查询响应解码预留尚未指定快照的结果对象。
  SnapshotInfo() {
  }
  // 从服务端快照元数据中选取对外返回的字段。
  SnapshotInfo(snapid_t id,
               const cls::rbd::SnapshotNamespace& snapshot_namespace,
               const std::string& name, uint64_t image_size,
               const utime_t& timestamp, uint32_t child_count)
    : id(id), snapshot_namespace(snapshot_namespace),
      name(name), image_size(image_size), timestamp(timestamp),
      child_count(child_count) {
  }

  // 将查询结果连同嵌套命名空间一起编码。
  void encode(ceph::buffer::list& bl) const;
  // 从响应游标恢复单个快照的可见属性。
  void decode(ceph::buffer::list::const_iterator& it);
  void dump(ceph::Formatter *f) const;

  static std::list<SnapshotInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(SnapshotInfo);

// 组快照的整体阶段与每个成员是否已经分配快照编号分别记录。
enum GroupSnapshotState {
  // 创建流程尚未完成，不能按完整的一组快照使用。
  GROUP_SNAPSHOT_STATE_INCOMPLETE = 0,
  // 组快照已完成成员快照的建立。
  GROUP_SNAPSHOT_STATE_COMPLETE = 1,
};

// 组快照记录用一个字节保存整体阶段。
inline void encode(const GroupSnapshotState &state, ceph::buffer::list& bl, uint64_t features=0)
{
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 读回组快照阶段，不根据成员清单自行推断。
inline void decode(GroupSnapshotState &state, ceph::buffer::list::const_iterator& it)
{
  using ceph::decode;
  uint8_t int_state;
  decode(int_state, it);
  state = static_cast<GroupSnapshotState>(int_state);
}

// 在组快照清单中定位单个成员镜像的具体快照。
struct ImageSnapshotSpec {
  // 成员镜像所在的池编号。
  int64_t pool;
  // 成员在该池中的镜像编号。
  std::string image_id;
  // 属于该成员镜像的快照编号。
  snapid_t snap_id;

  // 供解码器填充，默认构造并未给池编号赋值。
  ImageSnapshotSpec() {}
  // 按成员位置和成员快照编号构造一项清单。
  ImageSnapshotSpec(int64_t _pool,
		    std::string _image_id,
		    snapid_t _snap_id) : pool(_pool),
					 image_id(_image_id),
					 snap_id(_snap_id) {}

  // 将成员快照定位信息封装为独立记录。
  void encode(ceph::buffer::list& bl) const;
  // 按池、镜像和快照的次序读回成员。
  void decode(ceph::buffer::list::const_iterator& it);

  void dump(ceph::Formatter *f) const;

  static std::list<ImageSnapshotSpec> generate_test_instances();
};
WRITE_CLASS_ENCODER(ImageSnapshotSpec);

// 一次组快照将组内身份、整体阶段及各成员版本关联起来。
struct GroupSnapshot {
  // 组内快照编号，用于构造记录键和顺序键。
  std::string id;
  // 可供用户查找的组快照名称。
  std::string name;
  // 默认未完成，创建流程结束后才可标记为完整。
  GroupSnapshotState state = GROUP_SNAPSHOT_STATE_INCOMPLETE;

  // 从空清单开始收集各成员快照。
  GroupSnapshot() {}
  // 先指定组快照身份和阶段，成员清单可随后填入。
  GroupSnapshot(std::string _id,
		std::string _name,
		GroupSnapshotState _state) : id(_id),
					     name(_name),
					     state(_state) {}

  // 每项定位一个成员镜像及其对应的快照。
  std::vector<ImageSnapshotSpec> snaps;

  // 保存组快照阶段及完整的成员向量。
  void encode(ceph::buffer::list& bl) const;
  // 一次读取组快照的基本信息和成员清单。
  void decode(ceph::buffer::list::const_iterator& it);
  void dump(ceph::Formatter *f) const;

  static std::list<GroupSnapshot> generate_test_instances();
};
WRITE_CLASS_ENCODER(GroupSnapshot);
// 记录镜像为何移入回收站，独立于当前正在执行的操作。
enum TrashImageSource {
  // 用户移入或按删除策略保留的镜像。
  TRASH_IMAGE_SOURCE_USER = 0,
  // 由镜像复制流程移入。
  TRASH_IMAGE_SOURCE_MIRRORING = 1,
  // 迁移过程中暂存的镜像。
  TRASH_IMAGE_SOURCE_MIGRATION = 2,
  // 删除流程先移入回收站再清除的镜像。
  TRASH_IMAGE_SOURCE_REMOVING = 3,
  // 仍有子镜像依赖的父镜像，保留到依赖解除。
  TRASH_IMAGE_SOURCE_USER_PARENT= 4,
};

inline std::ostream& operator<<(std::ostream& os,
                                const TrashImageSource& source) {
  switch (source) {
  case TRASH_IMAGE_SOURCE_USER:
    os << "user";
    break;
  case TRASH_IMAGE_SOURCE_MIRRORING:
    os << "mirroring";
    break;
  case TRASH_IMAGE_SOURCE_MIGRATION:
    os << "migration";
    break;
  case TRASH_IMAGE_SOURCE_REMOVING:
    os << "removing";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(source) << ")";
    break;
  }
  return os;
}

// 来源码占一个字节，供回收站记录保留移入原因。
inline void encode(const TrashImageSource &source, ceph::buffer::list& bl,
		   uint64_t features=0)
{
  using ceph::encode;
  encode(static_cast<uint8_t>(source), bl);
}

// 读取来源码时不改变当前操作阶段。
inline void decode(TrashImageSource &source, ceph::buffer::list::const_iterator& it)
{
  uint8_t int_source;
  using ceph::decode;
  decode(int_source, it);
  source = static_cast<TrashImageSource>(int_source);
}

// 回收站方法根据当前阶段和请求的预期阶段判断能否继续。
enum TrashImageState {
  // 稳定的回收站条目，旧版新解码对象也沿用此值。
  TRASH_IMAGE_STATE_NORMAL    = 0,
  // 正在将镜像移入回收站。
  TRASH_IMAGE_STATE_MOVING    = 1,
  // 正在从回收站删除镜像。
  TRASH_IMAGE_STATE_REMOVING  = 2,
  // 正在将镜像恢复到可访问目录。
  TRASH_IMAGE_STATE_RESTORING = 3
};

// 操作阶段独立编码为一个字节，供状态比较和更新使用。
inline void encode(const TrashImageState &state, ceph::buffer::list &bl)
{
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 只解析阶段码，预期值和目标值由服务端方法进一步比较。
inline void decode(TrashImageState &state, ceph::buffer::list::const_iterator &it)
{
  uint8_t int_state;
  using ceph::decode;
  decode(int_state, it);
  state = static_cast<TrashImageState>(int_state);
}

// 回收站以镜像编号为键，值保留来源、原名、时间和操作阶段。
struct TrashImageSpec {
  // 未指定移入原因时按用户来源记录。
  TrashImageSource source = TRASH_IMAGE_SOURCE_USER;
  // 移入时的镜像名称，可作为恢复名称的依据。
  std::string name;
  // 镜像移入回收站的绝对时间。
  utime_t deletion_time; // time of deletion
  // 延迟删除期结束的绝对时间，不能直接当作等待秒数。
  utime_t deferment_end_time;
  // 状态更新若已达到目标可重复成功，既非预期也非目标则返回 -ESTALE。
  TrashImageState state = TRASH_IMAGE_STATE_NORMAL;

  // 为旧记录提供正常阶段的默认值。
  TrashImageSpec() {}
  // 构造时接收两个时间点，操作阶段沿用成员初值。
  TrashImageSpec(TrashImageSource source, const std::string &name,
                 const utime_t& deletion_time,
                 const utime_t& deferment_end_time)
    : source(source), name(name), deletion_time(deletion_time),
      deferment_end_time(deferment_end_time) {
  }

  // 以兼容旧版的前缀保存原始属性，尾部追加阶段。
  void encode(ceph::buffer::list &bl) const;
  // 读取第 1 版时不覆盖已有阶段。
  void decode(ceph::buffer::list::const_iterator& it);
  void dump(ceph::Formatter *f) const;

  // 比较移入时的属性，操作阶段不同的两条记录仍可能相等。
  inline bool operator==(const TrashImageSpec& rhs) const {
    return (source == rhs.source &&
            name == rhs.name &&
            deletion_time == rhs.deletion_time &&
            deferment_end_time == rhs.deferment_end_time);
  }
};

WRITE_CLASS_ENCODER(TrashImageSpec);

// 全局镜像编号对应的任务分配值，记录由哪个复制实例负责。
struct MirrorImageMap {
  // 空记录还未指定负责实例。
  MirrorImageMap() {
  }

  // 一并保存负责实例、分配时间及上层提供的附加数据。
  MirrorImageMap(const std::string &instance_id, utime_t mapped_time,
                 const ceph::buffer::list &data)
    : instance_id(instance_id),
      mapped_time(mapped_time),
      data(data) {
  }

  // 承担该镜像任务的守护进程实例编号。
  std::string instance_id;
  // 本次分配发生的时间点。
  utime_t mapped_time;
  // 随分配值传递的二进制数据，内容由上层解释。
  ceph::buffer::list data;

  // 编码映射值，镜像全局编号保留在外层键中。
  void encode(ceph::buffer::list &bl) const;
  // 从映射值还原实例及分配信息。
  void decode(ceph::buffer::list::const_iterator &it);
  void dump(ceph::Formatter *f) const;

  static std::list<MirrorImageMap> generate_test_instances();

  // 判等需要实例、时间和附加字节内容全部相同。
  bool operator==(const MirrorImageMap &rhs) const;
  // 排序只按实例和时间，附加数据不参与。
  bool operator<(const MirrorImageMap &rhs) const;
};

std::ostream& operator<<(std::ostream& os, const MirrorImageMap &image_map);

WRITE_CLASS_ENCODER(MirrorImageMap);

// 头部角色指出记录保存在哪一端，位置字段描述配对端。
enum MigrationHeaderType {
  // 源镜像头中的记录指向目标镜像。
  MIGRATION_HEADER_TYPE_SRC = 1,
  // 目标镜像头中的记录描述迁移来源。
  MIGRATION_HEADER_TYPE_DST = 2,
};

// 将记录所在端编码为单字节角色码。
inline void encode(const MigrationHeaderType &type, ceph::buffer::list& bl) {
  using ceph::encode;
  encode(static_cast<uint8_t>(type), bl);
}

// 读取角色后才能解释配对镜像的位置。
inline void decode(MigrationHeaderType &type, ceph::buffer::list::const_iterator& it) {
  uint8_t int_type;
  using ceph::decode;
  decode(int_type, it);
  type = static_cast<MigrationHeaderType>(int_type);
}

// 迁移阶段供后续执行、中止和状态查询判断进度。
enum MigrationState {
  // 表示出错，也是尚未指定阶段时的初值。
  MIGRATION_STATE_ERROR = 0,
  // 正在建立迁移关系并准备目标端。
  MIGRATION_STATE_PREPARING = 1,
  // 准备已完成，可进入数据迁移阶段。
  MIGRATION_STATE_PREPARED = 2,
  // 正在向目标端迁移数据。
  MIGRATION_STATE_EXECUTING = 3,
  // 数据执行阶段已结束，仍可有提交收尾工作。
  MIGRATION_STATE_EXECUTED = 4,
  // 正在撤销迁移关系。
  MIGRATION_STATE_ABORTING = 5,
};

// 用一个字节保存迁移阶段，说明文本另行传递。
inline void encode(const MigrationState &state, ceph::buffer::list& bl) {
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 从记录中取回阶段，不在解码时执行阶段转换。
inline void decode(MigrationState &state, ceph::buffer::list::const_iterator& it) {
  uint8_t int_state;
  using ceph::decode;
  decode(int_state, it);
  state = static_cast<MigrationState>(int_state);
}

std::ostream& operator<<(std::ostream& os,
                         const MigrationState& migration_state);

// 迁移两端共用的记录，包含定位、数据继承、复制策略与进度。
struct MigrationSpec {
  // 本条记录所在的镜像端，默认按源端解释。
  MigrationHeaderType header_type = MIGRATION_HEADER_TYPE_SRC;
  // 配对端所在池，导入外部源时可为 -1。
  int64_t pool_id = -1;
  // 配对端的池命名空间，空串表示默认空间。
  std::string pool_namespace;
  // 配对镜像的名称，导入外部源时可留空。
  std::string image_name;
  // 配对镜像的编号，需结合池及命名空间定位。
  std::string image_id;
  // 导入时保存的源描述，非空会把最低可读版本提高到第 3 版。
  std::string source_spec;
  // 以源快照编号查目标快照编号，供迁移复制定位对应版本。
  std::map<uint64_t, uint64_t> snap_seqs;
  // 目标端与源端的重叠范围，按字节计。
  uint64_t overlap = 0;
  // 是否在迁移中展平父子关系。
  bool flatten = false;
  // 保存迁移前的复制启用信息，供提交或中止时恢复。
  bool mirroring = false;
  // 恢复镜像复制时应使用的模式，旧记录默认采用日志。
  MirrorImageMode mirror_image_mode = MIRROR_IMAGE_MODE_JOURNAL;
  // 迁移流程当前所处的阶段。
  MigrationState state = MIGRATION_STATE_ERROR;
  // 与阶段一起更新的进度或错误说明。
  std::string state_description;

  // 创建供解码使用的空记录，未指定的扩展字段保留成员初值。
  MigrationSpec() {
  }
  // 一次指定配对端、快照映射、复制策略和阶段，布尔参数顺序与编码不同。
  MigrationSpec(MigrationHeaderType header_type, int64_t pool_id,
                const std::string& pool_namespace,
                const std::string& image_name, const std::string &image_id,
                const std::string& source_spec,
                const std::map<uint64_t, uint64_t> &snap_seqs, uint64_t overlap,
                bool mirroring, MirrorImageMode mirror_image_mode, bool flatten,
                MigrationState state, const std::string &state_description)
    : header_type(header_type), pool_id(pool_id),
      pool_namespace(pool_namespace), image_name(image_name),
      image_id(image_id), source_spec(source_spec), snap_seqs(snap_seqs),
      overlap(overlap), flatten(flatten), mirroring(mirroring),
      mirror_image_mode(mirror_image_mode), state(state),
      state_description(state_description) {
  }

  // 以第 3 版写出记录，只有非空源描述才要求读者支持该版本。
  void encode(ceph::buffer::list &bl) const;
  // 按版本依次恢复公共字段、复制模式及源描述。
  void decode(ceph::buffer::list::const_iterator& it);
  void dump(ceph::Formatter *f) const;

  static std::list<MigrationSpec> generate_test_instances();

  // 配对位置、复制选项及进度说明都参与完整记录的比较。
  inline bool operator==(const MigrationSpec& ms) const {
    return header_type == ms.header_type && pool_id == ms.pool_id &&
      pool_namespace == ms.pool_namespace && image_name == ms.image_name &&
      image_id == ms.image_id && source_spec == ms.source_spec &&
      snap_seqs == ms.snap_seqs && overlap == ms.overlap &&
      flatten == ms.flatten && mirroring == ms.mirroring &&
      mirror_image_mode == ms.mirror_image_mode && state == ms.state &&
      state_description == ms.state_description;
  }
};

std::ostream& operator<<(std::ostream& os, const MigrationSpec& migration_spec);

WRITE_CLASS_ENCODER(MigrationSpec);

// 选择请求快照上下文序列相对于对象快照集序列必须满足的条件。
enum AssertSnapcSeqState {
  // 请求序列必须更大，取快照集返回 -ENOENT 时也通过。
  ASSERT_SNAPC_SEQ_GT_SNAPSET_SEQ = 0,
  // 请求序列必须小于或等于已有序列，缺少对象时返回 -ERANGE。
  ASSERT_SNAPC_SEQ_LE_SNAPSET_SEQ = 1,
};

// 把比较条件编码成紧跟请求序列号的单字节参数。
inline void encode(const AssertSnapcSeqState &state, ceph::buffer::list& bl) {
  using ceph::encode;
  encode(static_cast<uint8_t>(state), bl);
}

// 读取比较条件，未支持的条件由断言方法返回 -EOPNOTSUPP。
inline void decode(AssertSnapcSeqState &state, ceph::buffer::list::const_iterator& it) {
  uint8_t int_state;
  using ceph::decode;
  decode(int_state, it);
  state = static_cast<AssertSnapcSeqState>(int_state);
}

std::ostream& operator<<(std::ostream& os, const AssertSnapcSeqState& state);

// 就地把实例地址类型统一为任意类型，使磁盘来源可与观察者匹配。
void sanitize_entity_inst(entity_inst_t* entity_inst);


} // namespace rbd
} // namespace cls

#endif // CEPH_CLS_RBD_TYPES_H
