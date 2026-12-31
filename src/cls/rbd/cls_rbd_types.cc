// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <boost/variant.hpp>
#include "cls/rbd/cls_rbd_types.h"
#include "common/Formatter.h"
#include "include/container_ios.h"

#include <iomanip>

namespace cls {
namespace rbd {

using std::istringstream;
using std::ostringstream;
using std::string;

using ceph::bufferlist;
using ceph::Formatter;

std::ostream& operator<<(std::ostream& os,
                         MirrorPeerDirection mirror_peer_direction) {
  switch (mirror_peer_direction) {
  case MIRROR_PEER_DIRECTION_RX:
    os << "RX";
    break;
  case MIRROR_PEER_DIRECTION_TX:
    os << "TX";
    break;
  case MIRROR_PEER_DIRECTION_RX_TX:
    os << "RX/TX";
    break;
  default:
    os << "unknown";
    break;
  }
  return os;
}

// 新增请求和对端键值共用这份编码，读取列表时也按同一布局逐项解包。
void MirrorPeer::encode(bufferlist &bl) const {
  // 写出第 2 版并允许第 1 版读者只消费公共前缀。
  ENCODE_START(2, 1, bl);
  // 先写本地分配的对端编号，再写站点名与访问账户。
  encode(uuid, bl);
  encode(site_name, bl);
  encode(client_name, bl);
  // 旧布局在这里保存池编号，即使不再使用也要占满原来的八字节。
  int64_t pool_id = -1;
  encode(pool_id, bl);

  // v2
  // 追加单字节方向码，避免改变前面字段的位置。
  encode(static_cast<uint8_t>(mirror_peer_direction), bl);
  // 远端复制标识和最近联系时间可由后续探测补全。
  encode(mirror_uuid, bl);
  encode(last_seen, bl);
  // 回填本条记录的长度，供旧读者跳到下一项。
  ENCODE_FINISH(bl);
}

// 从当前位置读一条对端记录，格式异常由调用方按请求或存储来源转换为错误码。
void MirrorPeer::decode(bufferlist::const_iterator &it) {
  // 先检查最低兼容版本和声明长度，拒绝超出当前读取能力的记录。
  DECODE_START(2, it);
  // 旧版和新版的三个身份字段顺序相同。
  decode(uuid, it);
  decode(site_name, it);
  decode(client_name, it);
  // 消费废弃池编号以对齐后续字段，不用它选择目标池。
  int64_t pool_id;
  decode(pool_id, it);

  // 旧版不会覆盖以下成员，新建对象因此保留双向复制等默认值。
  if (struct_v >= 2) {
    uint8_t mpd;
    decode(mpd, it);
    // 此处只还原方向码，新增对端时另由 is_valid 和 peer_add 校验。
    mirror_peer_direction = static_cast<MirrorPeerDirection>(mpd);
    // 接着读取远端复制域及其最近一次联系本站的时间。
    decode(mirror_uuid, it);
    decode(last_seen, it);
  }

  // 按记录边界跳过兼容扩展，不能把尾部字节当成下一个对端。
  DECODE_FINISH(it);
}

void MirrorPeer::dump(Formatter *f) const {
  f->dump_string("uuid", uuid);
  f->dump_stream("direction") << mirror_peer_direction;
  f->dump_string("site_name", site_name);
  f->dump_string("mirror_uuid", mirror_uuid);
  f->dump_string("client_name", client_name);
  f->dump_stream("last_seen") << last_seen;
}

std::list<MirrorPeer> MirrorPeer::generate_test_instances() {
  std::list<MirrorPeer> o;
  o.push_back(MirrorPeer());
  o.push_back(MirrorPeer("uuid-123", MIRROR_PEER_DIRECTION_RX, "site A",
                         "client name", ""));
  o.push_back(MirrorPeer("uuid-234", MIRROR_PEER_DIRECTION_TX, "site B",
                         "", "mirror_uuid"));
  o.push_back(MirrorPeer("uuid-345", MIRROR_PEER_DIRECTION_RX_TX, "site C",
                         "client name", "mirror_uuid"));
  return o;
}

// 对端比较包含最近联系时间，同一对端刷新探测时间后也可能不相等。
bool MirrorPeer::operator==(const MirrorPeer &rhs) const {
  return (uuid == rhs.uuid &&
          mirror_peer_direction == rhs.mirror_peer_direction &&
          site_name == rhs.site_name &&
          client_name == rhs.client_name &&
          mirror_uuid == rhs.mirror_uuid &&
          last_seen == rhs.last_seen);
}

std::ostream& operator<<(std::ostream& os, const MirrorMode& mirror_mode) {
  switch (mirror_mode) {
  case MIRROR_MODE_DISABLED:
    os << "disabled";
    break;
  case MIRROR_MODE_IMAGE:
    os << "image";
    break;
  case MIRROR_MODE_POOL:
    os << "pool";
    break;
  case MIRROR_MODE_INIT_ONLY:
    os << "init-only";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(mirror_mode) << ")";
    break;
  }
  return os;
}

std::ostream& operator<<(std::ostream& os, const MirrorPeer& peer) {
  os << "["
     << "uuid=" << peer.uuid << ", "
     << "direction=" << peer.mirror_peer_direction << ", "
     << "site_name=" << peer.site_name << ", "
     << "client_name=" << peer.client_name << ", "
     << "mirror_uuid=" << peer.mirror_uuid << ", "
     << "last_seen=" << peer.last_seen
     << "]";
  return os;
}

// 将全局编号和启用阶段放在旧版可读的前缀中。
void MirrorImage::encode(bufferlist &bl) const {
  ENCODE_START(2, 1, bl);
  encode(global_image_id, bl);
  // 阶段和复制模式各占一个字节，模式从第 2 版才追加。
  encode(static_cast<uint8_t>(state), bl);
  encode(static_cast<uint8_t>(mode), bl);
  ENCODE_FINISH(bl);
}

// 从镜像复制登记值还原跨站点身份及当前阶段。
void MirrorImage::decode(bufferlist::const_iterator &it) {
  uint8_t int_state;
  DECODE_START(2, it);
  decode(global_image_id, it);
  decode(int_state, it);
  // 阶段码与复制模式分开解析，不能从启用状态推断复制方式。
  state = static_cast<MirrorImageState>(int_state);
  // 第 1 版没有模式字段，新建实例沿用日志复制。
  if (struct_v >= 2) {
    uint8_t int_mode;
    decode(int_mode, it);
    mode = static_cast<MirrorImageMode>(int_mode);
  }
  DECODE_FINISH(it);
}

void MirrorImage::dump(Formatter *f) const {
  f->dump_stream("mode") << mode;
  f->dump_string("global_image_id", global_image_id);
  f->dump_stream("state") << state;
}

std::list<MirrorImage> MirrorImage::generate_test_instances() {
  std::list<MirrorImage> o;
  o.push_back(MirrorImage());
  o.push_back(MirrorImage(MIRROR_IMAGE_MODE_JOURNAL, "uuid-123",
                          MIRROR_IMAGE_STATE_ENABLED));
  o.push_back(MirrorImage(MIRROR_IMAGE_MODE_SNAPSHOT, "uuid-abc",
                          MIRROR_IMAGE_STATE_DISABLING));
  return o;
}

// 只有复制模式、跨站点编号和启用阶段都一致才相等。
bool MirrorImage::operator==(const MirrorImage &rhs) const {
  return mode == rhs.mode && global_image_id == rhs.global_image_id &&
         state == rhs.state;
}

// 镜像记录采用分层排序，先把不同复制模式分开。
bool MirrorImage::operator<(const MirrorImage &rhs) const {
  if (mode != rhs.mode) {
    return mode < rhs.mode;
  }
  // 模式相同时按跨站点编号区分镜像。
  if (global_image_id != rhs.global_image_id) {
    return global_image_id < rhs.global_image_id;
  }
  // 同一镜像的不同阶段由状态码决定次序。
  return state < rhs.state;
}

std::ostream& operator<<(std::ostream& os, const MirrorImageMode& mirror_mode) {
  switch (mirror_mode) {
  case MIRROR_IMAGE_MODE_JOURNAL:
    os << "journal";
    break;
  case MIRROR_IMAGE_MODE_SNAPSHOT:
    os << "snapshot";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(mirror_mode) << ")";
    break;
  }
  return os;
}

std::ostream& operator<<(std::ostream& os, const MirrorImageState& mirror_state) {
  switch (mirror_state) {
  case MIRROR_IMAGE_STATE_DISABLING:
    os << "disabling";
    break;
  case MIRROR_IMAGE_STATE_ENABLED:
    os << "enabled";
    break;
  case MIRROR_IMAGE_STATE_DISABLED:
    os << "disabled";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(mirror_state) << ")";
    break;
  }
  return os;
}

std::ostream& operator<<(std::ostream& os, const MirrorImage& mirror_image) {
  os << "["
     << "mode=" << mirror_image.mode << ", "
     << "global_image_id=" << mirror_image.global_image_id << ", "
     << "state=" << mirror_image.state << "]";
  return os;
}

std::ostream& operator<<(std::ostream& os,
                         const MirrorImageStatusState& state) {
  switch (state) {
  case MIRROR_IMAGE_STATUS_STATE_UNKNOWN:
    os << "unknown";
    break;
  case MIRROR_IMAGE_STATUS_STATE_ERROR:
    os << "error";
    break;
  case MIRROR_IMAGE_STATUS_STATE_SYNCING:
    os << "syncing";
    break;
  case MIRROR_IMAGE_STATUS_STATE_STARTING_REPLAY:
    os << "starting_replay";
    break;
  case MIRROR_IMAGE_STATUS_STATE_REPLAYING:
    os << "replaying";
    break;
  case MIRROR_IMAGE_STATUS_STATE_STOPPING_REPLAY:
    os << "stopping_replay";
    break;
  case MIRROR_IMAGE_STATUS_STATE_STOPPED:
    os << "stopped";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

// 本地站点用空串标识，聚合编码据此分离本地项。
const std::string MirrorImageSiteStatus::LOCAL_MIRROR_UUID(""); // empty mirror uuid

// 写入不带独立版本头的站点字段，布局由外层调用者指定。
void MirrorImageSiteStatus::encode_meta(uint8_t version, bufferlist &bl) const {
  // 第 1 版只表示本站，第 2 版起需要先给出站点身份。
  if (version >= 2) {
    ceph::encode(mirror_uuid, bl);
  }
  // 复制阶段和说明描述重放进度，在线标志在时间之后单独保存。
  cls::rbd::encode(state, bl);
  ceph::encode(description, bl);
  ceph::encode(last_update, bl);
  ceph::encode(up, bl);
}

// 按外层给出的版本读取一项，不能在此再消费一个结构头。
void MirrorImageSiteStatus::decode_meta(uint8_t version,
                                        bufferlist::const_iterator &it) {
  // 旧布局没有站点字段，显式覆盖复用对象中可能残留的远端标识。
  if (version < 2) {
    mirror_uuid = LOCAL_MIRROR_UUID;
  } else {
    // 新布局从记录本身取得所属站点。
    ceph::decode(mirror_uuid, it);
  }

  // 剩余字段顺序相同，在线情况与复制阶段可以独立变化。
  cls::rbd::decode(state, it);
  ceph::decode(description, it);
  ::decode(last_update, it);
  ceph::decode(up, it);
}

// 单独传输站点状态时，按是否携带远端标识决定兼容版本。
void MirrorImageSiteStatus::encode(bufferlist &bl) const {
  // break compatibility when site-name is provided
  uint8_t version = (mirror_uuid == LOCAL_MIRROR_UUID ? 1 : 2);
  // 远端标识插在状态码之前，旧读者必须拒绝这种布局。
  ENCODE_START(version, version, bl);
  // 将同一版本传给字段编码器，确保结构头与正文一致。
  encode_meta(version, bl);
  ENCODE_FINISH(bl);
}

// 读取独立状态时由结构头决定是否先消费站点标识。
void MirrorImageSiteStatus::decode(bufferlist::const_iterator &it) {
  DECODE_START(2, it);
  // 只把正文交给共享的字段解码器。
  decode_meta(struct_v, it);
  DECODE_FINISH(it);
}

void MirrorImageSiteStatus::dump(Formatter *f) const {
  f->dump_string("state", state_to_string());
  f->dump_string("description", description);
  f->dump_stream("last_update") << last_update;
}

std::string MirrorImageSiteStatus::state_to_string() const {
  std::stringstream ss;
  ss << (up ? "up+" : "down+") << state;
  return ss.str();
}

std::list<MirrorImageSiteStatus> MirrorImageSiteStatus::generate_test_instances() {
  std::list<MirrorImageSiteStatus> o;
  o.push_back(MirrorImageSiteStatus());
  o.push_back(MirrorImageSiteStatus("", MIRROR_IMAGE_STATUS_STATE_REPLAYING,
                                    ""));
  o.push_back(MirrorImageSiteStatus("", MIRROR_IMAGE_STATUS_STATE_ERROR,
                                    "error"));
  o.push_back(MirrorImageSiteStatus("2fb68ca9-1ba0-43b3-8cdf-8c5a9db71e65",
                                    MIRROR_IMAGE_STATUS_STATE_STOPPED, ""));
  return o;
}

// 比较状态内容时忽略站点身份和更新时间，单纯刷新时间仍算相等。
bool MirrorImageSiteStatus::operator==(const MirrorImageSiteStatus &rhs) const {
  return state == rhs.state && description == rhs.description && up == rhs.up;
}

std::ostream& operator<<(std::ostream& os,
                         const MirrorImageSiteStatus& status) {
  os << "{"
     << "state=" << status.state_to_string() << ", "
     << "description=" << status.description << ", "
     << "last_update=" << status.last_update << "]}";
  return os;
}

// 将上报者身份单独封装，清理离线状态时可只读这一段。
void MirrorImageSiteStatusOnDisk::encode_meta(bufferlist &bl,
                                              uint64_t features) const {
  ENCODE_START(1, 1, bl);
  // 在副本上统一地址类型，保留调用者持有的原地址。
  auto sanitized_origin = origin;
  sanitize_entity_inst(&sanitized_origin);
  // 按传入的协议特性编码来源实例。
  encode(sanitized_origin, bl, features);
  ENCODE_FINISH(bl);
}

// 磁盘值由独立的来源记录和站点状态记录依次拼接。
void MirrorImageSiteStatusOnDisk::encode(bufferlist &bl,
                                         uint64_t features) const {
  // 先写来源以支持只检查观察者身份的读取路径。
  encode_meta(bl, features);
  // 紧接着写带自身版本头的站点状态。
  cls::rbd::MirrorImageSiteStatus::encode(bl);
}

// 只读来源段，返回时迭代器已对准状态段。
void MirrorImageSiteStatusOnDisk::decode_meta(bufferlist::const_iterator &it) {
  DECODE_START(1, it);
  decode(origin, it);
  // 让旧数据中的地址与当前观察者按相同规则比较。
  sanitize_entity_inst(&origin);
  DECODE_FINISH(it);
}

// 完整读取磁盘值时，必须先越过来源记录再读取基类状态。
void MirrorImageSiteStatusOnDisk::decode(bufferlist::const_iterator &it) {
  decode_meta(it);
  // 站点状态使用自己的版本，不能复用来源段的版本。
  cls::rbd::MirrorImageSiteStatus::decode(it);
}

std::list<MirrorImageSiteStatusOnDisk> MirrorImageSiteStatusOnDisk::generate_test_instances() {
  std::list<MirrorImageSiteStatusOnDisk> o;
  o.push_back(MirrorImageSiteStatusOnDisk());
  o.push_back(MirrorImageSiteStatusOnDisk(
    {"", MIRROR_IMAGE_STATUS_STATE_ERROR, "error"}));
  o.push_back(MirrorImageSiteStatusOnDisk(
    {"siteA", MIRROR_IMAGE_STATUS_STATE_STOPPED, ""}));
  return o;
}

// 从聚合结果中取第一条本地状态，找不到时不修改输出对象。
int MirrorImageStatus::get_local_mirror_image_site_status(
    MirrorImageSiteStatus* status) const {
  // 站点列表可能只有远端项，不能假定首项就是本地项。
  auto it = std::find_if(
    mirror_image_site_statuses.begin(),
    mirror_image_site_statuses.end(),
    [](const MirrorImageSiteStatus& status) {
      // 空复制标识才是本地站点的约定值。
      return status.mirror_uuid == MirrorImageSiteStatus::LOCAL_MIRROR_UUID;
    });
  // 缺失本地项与本地上报者离线是两种情况。
  if (it == mirror_image_site_statuses.end()) {
    return -ENOENT;
  }

  // 找到后复制给调用方，结果不依赖列表的生命周期。
  *status = *it;
  return 0;
}

// 保留第 1 版单站点前缀，把有效位和远端列表放在扩展区。
void MirrorImageStatus::encode(bufferlist &bl) const {
  // don't break compatibility for extra site statuses
  ENCODE_START(2, 1, bl);

  // local site status
  // 即便只有远端状态也要为旧读者写入一份默认的本地状态。
  MirrorImageSiteStatus local_status;
  int r = get_local_mirror_image_site_status(&local_status);
  // 固定采用无站点标识的旧布局，不嵌套独立版本头。
  local_status.encode_meta(1, bl);

  // 新读者靠有效位区分真实本地状态和占位值。
  bool local_status_valid = (r >= 0);
  encode(local_status_valid, bl);

  // remote site statuses
  // 远端数量的计算要求列表中至多有一条本地记录。
  __u32 n = mirror_image_site_statuses.size();
  // 本地项已写入前缀，不计入随后要读取的远端条数。
  if (local_status_valid) {
    --n;
  }
  encode(n, bl);

  // 保持各远端项的相对次序，逐条写出带站点标识的正文。
  for (auto& status : mirror_image_site_statuses) {
    // 跳过已单独编码的本地项，避免重复计入结果。
    if (status.mirror_uuid == MirrorImageSiteStatus::LOCAL_MIRROR_UUID) {
      continue;
    }
    status.encode_meta(2, bl);
  }
  ENCODE_FINISH(bl);
}

// 从旧版单站点或新版多站点记录恢复有序状态列表。
void MirrorImageStatus::decode(bufferlist::const_iterator &it) {
  DECODE_START(2, it);

  // local site status
  MirrorImageSiteStatus local_status;
  // 两种版本都先消费固定的本地前缀，包括无效占位项。
  local_status.decode_meta(1, it);

  // 旧版没有有效位，直接将读出的本地项追加到列表。
  if (struct_v < 2) {
    mirror_image_site_statuses.push_back(local_status);
  } else {
    bool local_status_valid;
    // 新版只有在有效位为真时才保留前缀中的本地状态。
    decode(local_status_valid, it);

    __u32 n;
    // 线上的数量只覆盖远端，分配空间前要加上有效的本地项。
    decode(n, it);
    if (local_status_valid) {
      ++n;
    }

    // 一次调整到结果条数，随后逐个填充槽位。
    mirror_image_site_statuses.resize(n);
    for (auto status_it = mirror_image_site_statuses.begin();
         status_it != mirror_image_site_statuses.end(); ++status_it) {
      // 首槽留给有效的本地项，此轮不能消耗远端数据。
      if (local_status_valid &&
          status_it == mirror_image_site_statuses.begin()) {
        *status_it = local_status;
        continue;
      }

      // remote site status
      // 没有本地项时从首槽开始解码远端状态。
      status_it->decode_meta(struct_v, it);
    }
  }
  DECODE_FINISH(it);
}

void MirrorImageStatus::dump(Formatter *f) const {
  MirrorImageSiteStatus local_status;
  int r = get_local_mirror_image_site_status(&local_status);
  if (r >= 0) {
    local_status.dump(f);
  }

  f->open_array_section("remotes");
  for (auto& status : mirror_image_site_statuses) {
    if (status.mirror_uuid == MirrorImageSiteStatus::LOCAL_MIRROR_UUID) {
      continue;
    }

    f->open_object_section("remote");
    status.dump(f);
    f->close_section();
  }
  f->close_section();
}

// 按列表顺序逐项比较，沿用站点状态忽略时间和站点标识的规则。
bool MirrorImageStatus::operator==(const MirrorImageStatus &rhs) const {
  return (mirror_image_site_statuses == rhs.mirror_image_site_statuses);
}

std::list<MirrorImageStatus> MirrorImageStatus::generate_test_instances() {
  std::list<MirrorImageStatus> o;
  o.push_back(MirrorImageStatus());
  o.push_back(MirrorImageStatus({{"", MIRROR_IMAGE_STATUS_STATE_ERROR, ""}}));
  o.push_back(MirrorImageStatus({{"", MIRROR_IMAGE_STATUS_STATE_STOPPED, ""},
                                 {"siteA", MIRROR_IMAGE_STATUS_STATE_REPLAYING, ""}}));
  return o;
}

std::ostream& operator<<(std::ostream& os,
                         const MirrorImageStatus& status) {
  os << "{";
  MirrorImageSiteStatus local_status;
  int r = status.get_local_mirror_image_site_status(&local_status);
  if (r >= 0) {
    os << "state=" << local_status.state_to_string() << ", "
       << "description=" << local_status.description << ", "
       << "last_update=" << local_status.last_update << ", ";
  }

  os << "remotes=[";
  for (auto& remote_status : status.mirror_image_site_statuses) {
    if (remote_status.mirror_uuid == MirrorImageSiteStatus::LOCAL_MIRROR_UUID) {
      continue;
    }

    os << "{"
       << "mirror_uuid=" << remote_status.mirror_uuid<< ", "
       << "state=" << remote_status.state_to_string() << ", "
       << "description=" << remote_status.description << ", "
       << "last_update=" << remote_status.last_update
       << "}";
  }
  os << "]}";
  return os;
}

// 父引用先写池和命名空间，最后以镜像编号及快照编号定位继承版本。
void ParentImageSpec::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  encode(pool_id, bl);
  encode(pool_namespace, bl);
  encode(image_id, bl);
  // 重叠长度由独立接口管理，此处只保存快照身份。
  encode(snap_id, bl);
  ENCODE_FINISH(bl);
}

// 按父引用格式恢复完整定位信息，是否存在由 exists 另判。
void ParentImageSpec::decode(bufferlist::const_iterator& bl) {
  DECODE_START(1, bl);
  decode(pool_id, bl);
  // 父引用的命名空间排在镜像编号之前，与子引用布局不同。
  decode(pool_namespace, bl);
  decode(image_id, bl);
  decode(snap_id, bl);
  DECODE_FINISH(bl);
}

void ParentImageSpec::dump(Formatter *f) const {
  f->dump_int("pool_id", pool_id);
  f->dump_string("pool_namespace", pool_namespace);
  f->dump_string("image_id", image_id);
  f->dump_unsigned("snap_id", snap_id);
}

std::list<ParentImageSpec> ParentImageSpec::generate_test_instances() {
  std::list<ParentImageSpec> o;
  o.emplace_back();
  o.push_back(ParentImageSpec{1, "", "foo", 3});
  o.push_back(ParentImageSpec{1, "ns", "foo", 3});
  return o;
}

std::ostream& operator<<(std::ostream& os, const ParentImageSpec& rhs) {
  os << "["
     << "pool_id=" << rhs.pool_id << ", "
     << "pool_namespace=" << rhs.pool_namespace << ", "
     << "image_id=" << rhs.image_id << ", "
     << "snap_id=" << rhs.snap_id
     << "]";
  return os;
}

// 子引用沿用第 1 版的池编号和镜像编号前缀。
void ChildImageSpec::encode(bufferlist &bl) const {
  ENCODE_START(2, 1, bl);
  encode(pool_id, bl);
  encode(image_id, bl);
  // 将池命名空间追加在尾部，旧读者仍能读完前两个字段。
  encode(pool_namespace, bl);
  ENCODE_FINISH(bl);
}

// 读取父快照所记录的一个子镜像身份。
void ChildImageSpec::decode(bufferlist::const_iterator &it) {
  DECODE_START(2, it);
  decode(pool_id, it);
  decode(image_id, it);
  // 只有新版携带命名空间，读取旧记录时新对象沿用空串。
  if (struct_v >= 2) {
    decode(pool_namespace, it);
  }
  DECODE_FINISH(it);
}

void ChildImageSpec::dump(Formatter *f) const {
  f->dump_int("pool_id", pool_id);
  f->dump_string("pool_namespace", pool_namespace);
  f->dump_string("image_id", image_id);
}

std::list<ChildImageSpec> ChildImageSpec::generate_test_instances() {
  std::list<ChildImageSpec> o;
  o.push_back(ChildImageSpec());
  o.push_back(ChildImageSpec(123, "", "abc"));
  o.push_back(ChildImageSpec(123, "ns", "abc"));
  return o;
}

std::ostream& operator<<(std::ostream& os, const ChildImageSpec& rhs) {
  os << "["
     << "pool_id=" << rhs.pool_id << ", "
     << "pool_namespace=" << rhs.pool_namespace << ", "
     << "image_id=" << rhs.image_id
     << "]";
  return os;
}

// 成员身份在消息中先写镜像编号，再写池编号。
void GroupImageSpec::encode(bufferlist &bl) const {
  ENCODE_START(1, 1, bl);
  encode(image_id, bl);
  encode(pool_id, bl);
  ENCODE_FINISH(bl);
}

// 按二进制字段顺序解包成员身份，组对象中的文本键另由 from_key 解析。
void GroupImageSpec::decode(bufferlist::const_iterator &it) {
  DECODE_START(1, it);
  decode(image_id, it);
  decode(pool_id, it);
  DECODE_FINISH(it);
}

void GroupImageSpec::dump(Formatter *f) const {
  f->dump_string("image_id", image_id);
  f->dump_int("pool_id", pool_id);
}

// 从组成员列表扫描到的键中还原池编号和镜像编号。
int GroupImageSpec::from_key(const std::string &image_key,
				    GroupImageSpec *spec) {
  // 缺少结果容器属于调用参数错误。
  if (nullptr == spec) return -EINVAL;
  // 调用方已按成员前缀筛选键，这里只按前缀长度截取后缀。
  int prefix_len = cls::rbd::RBD_GROUP_IMAGE_KEY_PREFIX.size();
  std::string data_string = image_key.substr(prefix_len,
					     image_key.size() - prefix_len);
  // 只切开第一个分隔符，镜像编号中后续的下划线仍属于编号。
  size_t p = data_string.find("_");
  // 成员键缺少分隔符时按存储格式错误返回。
  if (std::string::npos == p) {
    return -EIO;
  }
  // 把分隔符变为空格，使流能依次提取数字和字符串。
  data_string[p] = ' ';

  istringstream iss(data_string);
  uint64_t pool_id;
  string image_id;
  // 池编号按十六进制解析，此处没有检查流提取是否成功。
  iss >> std::hex >> pool_id >> image_id;

  // 将解析结果交给列表调用方，与键值中的关联状态配对。
  spec->image_id = image_id;
  spec->pool_id = pool_id;
  return 0;
}

// 组成员查找和分页续读都用相同的文本键格式。
std::string GroupImageSpec::image_key() {
  // 未指定池时返回空游标，让首次扫描从前缀范围起点开始。
  if (-1 == pool_id)
    return "";
  else {
    ostringstream oss;
    // 池编号左补零到十六位，使非负池编号的字典序与数值序一致。
    oss << RBD_GROUP_IMAGE_KEY_PREFIX << std::setw(16)
	<< std::setfill('0') << std::hex << pool_id << "_" << image_id;
    return oss.str();
  }
}

std::list<GroupImageSpec> GroupImageSpec::generate_test_instances() {
  std::list<GroupImageSpec> o;
  o.push_back(GroupImageSpec("10152ae8944a", 0));
  o.push_back(GroupImageSpec("1018643c9869", 3));
  return o;
}

// 列表响应将从键取得的成员身份与值中的关联阶段打包。
void GroupImageStatus::encode(bufferlist &bl) const {
  ENCODE_START(1, 1, bl);
  encode(spec, bl);
  encode(state, bl);
  ENCODE_FINISH(bl);
}

// 先恢复成员定位信息，再读取该成员的单字节关联阶段。
void GroupImageStatus::decode(bufferlist::const_iterator &it) {
  DECODE_START(1, it);
  decode(spec, it);
  decode(state, it);
  DECODE_FINISH(it);
}

std::string GroupImageStatus::state_to_string() const {
  std::stringstream ss;
  if (state == GROUP_IMAGE_LINK_STATE_INCOMPLETE) {
    ss << "incomplete";
  }
  if (state == GROUP_IMAGE_LINK_STATE_ATTACHED) {
    ss << "attached";
  }
  return ss.str();
}

void GroupImageStatus::dump(Formatter *f) const {
  spec.dump(f);
  f->dump_string("state", state_to_string());
}

std::list<GroupImageStatus> GroupImageStatus::generate_test_instances() {
  std::list<GroupImageStatus> o;
  o.push_back(GroupImageStatus(GroupImageSpec("10152ae8944a", 0), GROUP_IMAGE_LINK_STATE_ATTACHED));
  o.push_back(GroupImageStatus(GroupImageSpec("1018643c9869", 3), GROUP_IMAGE_LINK_STATE_ATTACHED));
  o.push_back(GroupImageStatus(GroupImageSpec("10152ae8944a", 0), GROUP_IMAGE_LINK_STATE_INCOMPLETE));
  o.push_back(GroupImageStatus(GroupImageSpec("1018643c9869", 3), GROUP_IMAGE_LINK_STATE_INCOMPLETE));
  return o;
}


// 镜像侧反向引用按组所在池、组编号的顺序写入。
void GroupSpec::encode(bufferlist &bl) const {
  ENCODE_START(1, 1, bl);
  encode(pool_id, bl);
  encode(group_id, bl);
  ENCODE_FINISH(bl);
}

// 从镜像头的组引用值中恢复组所在位置。
void GroupSpec::decode(bufferlist::const_iterator &it) {
  DECODE_START(1, it);
  decode(pool_id, it);
  decode(group_id, it);
  DECODE_FINISH(it);
}

void GroupSpec::dump(Formatter *f) const {
  f->dump_string("group_id", group_id);
  f->dump_int("pool_id", pool_id);
}

// 这里只排除空组编号和未设置的池编号，不查询组对象是否存在。
bool GroupSpec::is_valid() const {
  return (!group_id.empty()) && (pool_id != -1);
}

std::list<GroupSpec> GroupSpec::generate_test_instances() {
  std::list<GroupSpec> o;
  o.push_back(GroupSpec("10152ae8944a", 0));
  o.push_back(GroupSpec("1018643c9869", 3));
  return o;
}

// 组快照命名空间把成员快照指回具体的组快照。
void GroupSnapshotNamespace::encode(bufferlist& bl) const {
  using ceph::encode;
  encode(group_pool, bl);
  encode(group_id, bl);
  // 同一组可有多次快照，最后一个编号用来区分这些批次。
  encode(group_snapshot_id, bl);
}

// 由外层命名空间选择此布局，依次读回组位置和组快照编号。
void GroupSnapshotNamespace::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  decode(group_pool, it);
  decode(group_id, it);
  decode(group_snapshot_id, it);
}

void GroupSnapshotNamespace::dump(Formatter *f) const {
  f->dump_int("group_pool", group_pool);
  f->dump_string("group_id", group_id);
  f->dump_string("group_snapshot_id", group_snapshot_id);
}

// 快照移入回收站后名称会被替换，在这里保留原名和原类型。
void TrashSnapshotNamespace::encode(bufferlist& bl) const {
  using ceph::encode;
  encode(original_name, bl);
  // 原命名空间仅保留四字节类型码，未嵌套完整的原始载荷。
  encode(static_cast<uint32_t>(original_snapshot_namespace_type), bl);
}

// 还原移入前的名称和类型，当前命名空间仍为回收站。
void TrashSnapshotNamespace::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  decode(original_name, it);
  uint32_t snap_type;
  decode(snap_type, it);
  // 将原类型码保存为枚举，不据此切换外层变体。
  original_snapshot_namespace_type = static_cast<SnapshotNamespaceType>(
    snap_type);
}

void TrashSnapshotNamespace::dump(Formatter *f) const {
  f->dump_string("original_name", original_name);
  f->dump_stream("original_snapshot_namespace")
    << original_snapshot_namespace_type;
}

// 将镜像快照角色、关联对端及复制进度写进同一命名空间载荷。
void MirrorSnapshotNamespace::encode(bufferlist& bl) const {
  using ceph::encode;
  // 角色与完成位分别编码，降级状态本身不能说明复制是否完成。
  encode(state, bl);
  encode(complete, bl);
  // 先写关联对端集合，再写主端定位信息。
  encode(mirror_peer_uuids, bl);
  encode(primary_mirror_uuid, bl);
  // 联合体只占一个快照编号的位置，具体含义由快照角色决定。
  encode(primary_snap_id, bl);
  // 对象进度和两端快照编号映射用于后续继续复制。
  encode(last_copied_object_number, bl);
  encode(snap_seqs, bl);
}

// 按固定顺序恢复镜像快照字段，不在解码时推断主从切换。
void MirrorSnapshotNamespace::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  // 先恢复角色和完成位，再还原复制涉及的站点。
  decode(state, it);
  decode(complete, it);
  decode(mirror_peer_uuids, it);
  decode(primary_mirror_uuid, it);
  // 读入共享的编号槽，主端可通过 clean_since_snap_id 解释该值。
  decode(primary_snap_id, it);
  // 分别恢复对象级进度与快照级对应关系。
  decode(last_copied_object_number, it);
  decode(snap_seqs, it);
}

void MirrorSnapshotNamespace::dump(Formatter *f) const {
  f->dump_stream("state") << state;
  f->dump_bool("complete", complete);
  f->open_array_section("mirror_peer_uuids");
  for (auto &peer : mirror_peer_uuids) {
    f->dump_string("mirror_peer_uuid", peer);
  }
  f->close_section();
  if (is_primary()) {
    f->dump_unsigned("clean_since_snap_id", clean_since_snap_id);
  } else {
    f->dump_string("primary_mirror_uuid", primary_mirror_uuid);
    f->dump_unsigned("primary_snap_id", primary_snap_id);
    f->dump_unsigned("last_copied_object_number", last_copied_object_number);
    f->dump_stream("snap_seqs") << snap_seqs;
  }
}

// 用活动变体自身的类型常量生成协议标签，避免依赖变体排列顺序。
class EncodeSnapshotNamespaceVisitor {
public:
  // 借用外层缓冲区，标签和载荷连续写入同一记录。
  explicit EncodeSnapshotNamespaceVisitor(bufferlist &bl) : m_bl(bl) {
  }

  // 对每种已选中的命名空间采用统一的标签宽度。
  template <typename T>
  inline void operator()(const T& t) const {
    using ceph::encode;
    encode(static_cast<uint32_t>(T::SNAPSHOT_NAMESPACE_TYPE), m_bl);
    // 具体类型只负责自己的正文，用户类型没有额外字段。
    t.encode(m_bl);
  }

private:
  // 引用只在本次同步访问期间使用。
  bufferlist &m_bl;
};

// 由外层先确定目标变体，再把剩余载荷交给具体类型。
class DecodeSnapshotNamespaceVisitor {
public:
  // 共享调用者的迭代器，使读取位置随字段消费前移。
  DecodeSnapshotNamespaceVisitor(bufferlist::const_iterator &iter)
    : m_iter(iter) {
  }

  // 按已构造的变体类型选择正文解码函数。
  template <typename T>
  inline void operator()(T& t) const {
    t.decode(m_iter);
  }
private:
  // 保存的是读取游标本身的引用，外层还要用它校验记录边界。
  bufferlist::const_iterator &m_iter;
};

class DumpSnapshotNamespaceVisitor {
public:
  explicit DumpSnapshotNamespaceVisitor(Formatter *formatter, const std::string &key)
    : m_formatter(formatter), m_key(key) {}

  template <typename T>
  inline void operator()(const T& t) const {
    auto type = T::SNAPSHOT_NAMESPACE_TYPE;
    m_formatter->dump_string(m_key.c_str(), stringify(type));
    t.dump(m_formatter);
  }
private:
  ceph::Formatter *m_formatter;
  std::string m_key;
};

// 从当前活动类型提取对外使用的命名空间编号。
class GetTypeVisitor {
public:
  // 只读取类型常量，无需解析快照名称或其他成员。
  template <typename T>
  inline SnapshotNamespaceType operator()(const T&) const {
    return static_cast<SnapshotNamespaceType>(T::SNAPSHOT_NAMESPACE_TYPE);
  }
};

// 为快照移入回收站等操作提供原命名空间类型。
SnapshotNamespaceType get_snap_namespace_type(
    const SnapshotNamespace& snapshot_namespace) {
  return static_cast<SnapshotNamespaceType>(snapshot_namespace.visit(
    GetTypeVisitor()));
}

// 将快照查询结果编码为独立记录，供客户端按序解包。
void SnapshotInfo::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 编号之后嵌入带边界的命名空间，再写该空间内的名称。
  encode(id, bl);
  encode(snapshot_namespace, bl);
  encode(name, bl);
  // 返回快照时的镜像字节数、时间和子引用计数。
  encode(image_size, bl);
  encode(timestamp, bl);
  encode(child_count, bl);
  ENCODE_FINISH(bl);
}

// 恢复快照查询结果，不需要读取服务端镜像头的其他内部字段。
void SnapshotInfo::decode(bufferlist::const_iterator& it) {
  DECODE_START(1, it);
  decode(id, it);
  // 嵌套命名空间读完后，游标应落在名称字段开头。
  decode(snapshot_namespace, it);
  decode(name, it);
  // 大小和时间之后读出子引用数量，不能据此取得各子镜像身份。
  decode(image_size, it);
  decode(timestamp, it);
  decode(child_count, it);
  DECODE_FINISH(it);
}

void SnapshotInfo::dump(Formatter *f) const {
  f->dump_unsigned("id", id);
  f->open_object_section("namespace");
  snapshot_namespace.visit(DumpSnapshotNamespaceVisitor(f, "type"));
  f->close_section();
  f->dump_string("name", name);
  f->dump_unsigned("image_size", image_size);
  f->dump_stream("timestamp") << timestamp;
}

std::list<SnapshotInfo> SnapshotInfo::generate_test_instances() {
  std::list<SnapshotInfo> o;
  o.push_back(SnapshotInfo(1ULL, UserSnapshotNamespace{}, "snap1", 123,
                           {123456, 0}, 12));
  o.push_back(SnapshotInfo(2ULL,
                           GroupSnapshotNamespace{567, "group1", "snap1"},
                           "snap1", 123, {123456, 0}, 987));
  o.push_back(SnapshotInfo(3ULL,
                           TrashSnapshotNamespace{
                             SNAPSHOT_NAMESPACE_TYPE_USER, "snap1"},
                           "12345", 123, {123456, 0}, 429));
  o.push_back(SnapshotInfo(1ULL,
                           MirrorSnapshotNamespace{MIRROR_SNAPSHOT_STATE_PRIMARY,
                                                   {"1", "2"}, "", CEPH_NOSNAP},
                           "snap1", 123, {123456, 0}, 12));
  o.push_back(SnapshotInfo(1ULL,
                           MirrorSnapshotNamespace{MIRROR_SNAPSHOT_STATE_NON_PRIMARY,
                                                   {"1", "2"}, "uuid", 123},
                           "snap1", 123, {123456, 0}, 12));
  return o;
}

// 用统一的版本与长度头包围类型码和变长载荷。
void SnapshotNamespace::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  // 访问当前变体，让类型码和正文来自同一个实例。
  visit(EncodeSnapshotNamespaceVisitor(bl));
  ENCODE_FINISH(bl);
}

// 先按协议类型码选择变体，再解码该类型特有的字段。
void SnapshotNamespace::decode(bufferlist::const_iterator &p)
{
  DECODE_START(1, p);
  uint32_t snap_type;
  // 读取四字节标签，不能直接当作变体下标。
  decode(snap_type, p);
  switch (snap_type) {
    // 普通用户快照没有扩展载荷。
    case cls::rbd::SNAPSHOT_NAMESPACE_TYPE_USER:
      *this = UserSnapshotNamespace();
      break;
    // 组快照需要从正文恢复所属组和批次。
    case cls::rbd::SNAPSHOT_NAMESPACE_TYPE_GROUP:
      *this = GroupSnapshotNamespace();
      break;
    // 回收站记录携带移入前的名称和类型。
    case cls::rbd::SNAPSHOT_NAMESPACE_TYPE_TRASH:
      *this = TrashSnapshotNamespace();
      break;
    // 镜像快照还要恢复角色、对端及复制进度。
    case cls::rbd::SNAPSHOT_NAMESPACE_TYPE_MIRROR:
      *this = MirrorSnapshotNamespace();
      break;
    // 未识别的标签归入统一占位类型，原标签和载荷不会被保留。
    default:
      *this = UnknownSnapshotNamespace();
      break;
  }
  // 选定变体后才可消费不同长度的正文。
  visit(DecodeSnapshotNamespaceVisitor(p));
  // 依据外层长度跳过未解析的尾部，确保后续字段仍可读取。
  DECODE_FINISH(p);
}

void SnapshotNamespace::dump(Formatter *f) const {
  visit(DumpSnapshotNamespaceVisitor(f, "snapshot_namespace_type"));
}

std::list<SnapshotNamespace> SnapshotNamespace::generate_test_instances() {
  std::list<SnapshotNamespace> o;
  o.push_back(SnapshotNamespace(UserSnapshotNamespace()));
  o.push_back(SnapshotNamespace(GroupSnapshotNamespace(0, "10152ae8944a",
                                                       "2118643c9732")));
  o.push_back(SnapshotNamespace(GroupSnapshotNamespace(5, "1018643c9869",
                                                       "33352be8933c")));
  o.push_back(SnapshotNamespace(TrashSnapshotNamespace()));
  o.push_back(SnapshotNamespace(MirrorSnapshotNamespace(MIRROR_SNAPSHOT_STATE_PRIMARY,
                                                        {"peer uuid"},
                                                        "", CEPH_NOSNAP)));
  o.push_back(SnapshotNamespace(MirrorSnapshotNamespace(MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED,
                                                        {"peer uuid"},
                                                        "", CEPH_NOSNAP)));
  o.push_back(SnapshotNamespace(MirrorSnapshotNamespace(MIRROR_SNAPSHOT_STATE_NON_PRIMARY,
                                                        {"peer uuid"},
                                                        "uuid", 123)));
  o.push_back(SnapshotNamespace(MirrorSnapshotNamespace(MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED,
                                                        {"peer uuid"},
                                                        "uuid", 123)));
  return o;
}

std::ostream& operator<<(std::ostream& os, const SnapshotNamespace& ns) {
  return ns.visit([&os](const auto& val) -> std::ostream& {
    return os << val;
  });
}

std::ostream& operator<<(std::ostream& os, const SnapshotNamespaceType& type) {
  switch (type) {
  case SNAPSHOT_NAMESPACE_TYPE_USER:
    os << "user";
    break;
  case SNAPSHOT_NAMESPACE_TYPE_GROUP:
    os << "group";
    break;
  case SNAPSHOT_NAMESPACE_TYPE_TRASH:
    os << "trash";
    break;
  case SNAPSHOT_NAMESPACE_TYPE_MIRROR:
    os << "mirror";
    break;
  default:
    os << "unknown";
    break;
  }
  return os;
}

std::ostream& operator<<(std::ostream& os, const UserSnapshotNamespace& ns) {
  os << "[" << SNAPSHOT_NAMESPACE_TYPE_USER << "]";
  return os;
}

std::ostream& operator<<(std::ostream& os, const GroupSnapshotNamespace& ns) {
  os << "[" << SNAPSHOT_NAMESPACE_TYPE_GROUP << " "
     << "group_pool=" << ns.group_pool << ", "
     << "group_id=" << ns.group_id << ", "
     << "group_snapshot_id=" << ns.group_snapshot_id << "]";
  return os;
}

std::ostream& operator<<(std::ostream& os, const TrashSnapshotNamespace& ns) {
  os << "[" << SNAPSHOT_NAMESPACE_TYPE_TRASH << " "
     << "original_name=" << ns.original_name << ", "
     << "original_snapshot_namespace=" << ns.original_snapshot_namespace_type
     << "]";
  return os;
}

std::ostream& operator<<(std::ostream& os, const MirrorSnapshotNamespace& ns) {
  os << "[" << SNAPSHOT_NAMESPACE_TYPE_MIRROR << " "
     << "state=" << ns.state << ", "
     << "complete=" << ns.complete << ", "
     << "mirror_peer_uuids=" << ns.mirror_peer_uuids << ", ";
  if (ns.is_primary()) {
     os << "clean_since_snap_id=" << ns.clean_since_snap_id;
  } else {
     os << "primary_mirror_uuid=" << ns.primary_mirror_uuid << ", "
        << "primary_snap_id=" << ns.primary_snap_id << ", "
        << "last_copied_object_number=" << ns.last_copied_object_number << ", "
        << "snap_seqs=" << ns.snap_seqs;
  }
  os << "]";
  return os;
}

std::ostream& operator<<(std::ostream& os, const UnknownSnapshotNamespace& ns) {
  os << "[unknown]";
  return os;
}

std::ostream& operator<<(std::ostream& os, MirrorSnapshotState type) {
  switch (type) {
  case MIRROR_SNAPSHOT_STATE_PRIMARY:
    os << "primary";
    break;
  case MIRROR_SNAPSHOT_STATE_PRIMARY_DEMOTED:
    os << "primary (demoted)";
    break;
  case MIRROR_SNAPSHOT_STATE_NON_PRIMARY:
    os << "non-primary";
    break;
  case MIRROR_SNAPSHOT_STATE_NON_PRIMARY_DEMOTED:
    os << "non-primary (demoted)";
    break;
  default:
    os << "unknown";
    break;
  }
  return os;
}

// 将组快照中的单个成员编码为池、镜像、快照三级定位信息。
void ImageSnapshotSpec::encode(bufferlist& bl) const {
  using ceph::encode;
  ENCODE_START(1, 1, bl);
  encode(pool, bl);
  encode(image_id, bl);
  // 保存成员自己的快照编号，组快照编号由外层持有。
  encode(snap_id, bl);
  ENCODE_FINISH(bl);
}

// 逐项恢复组快照清单中的成员定位信息。
void ImageSnapshotSpec::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  DECODE_START(1, it);
  decode(pool, it);
  decode(image_id, it);
  // 同一镜像可参加多次组快照，最后的编号确定本次版本。
  decode(snap_id, it);
  DECODE_FINISH(it);
}

void ImageSnapshotSpec::dump(Formatter *f) const {
  f->dump_int("pool", pool);
  f->dump_string("image_id", image_id);
  f->dump_int("snap_id", snap_id);
}

std::list<ImageSnapshotSpec> ImageSnapshotSpec::generate_test_instances() {
  std::list<ImageSnapshotSpec> o;
  o.push_back(ImageSnapshotSpec(0, "myimage", 2));
  o.push_back(ImageSnapshotSpec(1, "testimage", 7));
  return o;
}

// 把组快照标识、名称、完成阶段和成员清单共同封装。
void GroupSnapshot::encode(bufferlist& bl) const {
  using ceph::encode;
  ENCODE_START(1, 1, bl);
  encode(id, bl);
  encode(name, bl);
  // 阶段与成员数量分别保存，不能凭清单非空判定完成。
  encode(state, bl);
  encode(snaps, bl);
  ENCODE_FINISH(bl);
}

// 按组快照格式读取整批成员及其完成阶段。
void GroupSnapshot::decode(bufferlist::const_iterator& it) {
  using ceph::decode;
  DECODE_START(1, it);
  decode(id, it);
  decode(name, it);
  decode(state, it);
  // 逐项解码成员向量，保留写入时的排列顺序。
  decode(snaps, it);
  DECODE_FINISH(it);
}

void GroupSnapshot::dump(Formatter *f) const {
  f->dump_string("id", id);
  f->dump_string("name", name);
  f->dump_int("state", state);
}

std::list<GroupSnapshot> GroupSnapshot::generate_test_instances() {
  std::list<GroupSnapshot> o;
  o.push_back(GroupSnapshot("10152ae8944a", "groupsnapshot1", GROUP_SNAPSHOT_STATE_INCOMPLETE));
  o.push_back(GroupSnapshot("1018643c9869", "groupsnapshot2", GROUP_SNAPSHOT_STATE_COMPLETE));
  return o;
}
// 回收站值沿用旧版来源、原名和两个时间字段的布局。
void TrashImageSpec::encode(bufferlist& bl) const {
  ENCODE_START(2, 1, bl);
  encode(source, bl);
  encode(name, bl);
  // 移入时间和延迟删除截止时间都是绝对时间点。
  encode(deletion_time, bl);
  encode(deferment_end_time, bl);
  // 第 2 版把操作阶段附在末尾，允许旧读者略过。
  encode(state, bl);
  ENCODE_FINISH(bl);
}

// 解包回收站值，镜像编号由外层键提供。
void TrashImageSpec::decode(bufferlist::const_iterator &it) {
  DECODE_START(2, it);
  decode(source, it);
  decode(name, it);
  decode(deletion_time, it);
  decode(deferment_end_time, it);
  // 旧版缺少阶段字段，新建实例按正常状态解释。
  if (struct_v >= 2) {
    decode(state, it);
  }
  DECODE_FINISH(it);
}

void TrashImageSpec::dump(Formatter *f) const {
  f->dump_stream("source") << source;
  f->dump_string("name", name);
  f->dump_unsigned("deletion_time", deletion_time);
  f->dump_unsigned("deferment_end_time", deferment_end_time);
}

// 将分配给哪个实例、何时分配以及附加数据一起写入映射值。
void MirrorImageMap::encode(bufferlist &bl) const {
  ENCODE_START(1, 1, bl);
  encode(instance_id, bl);
  encode(mapped_time, bl);
  // 附加数据作为字节串传递，对象类不解释其内部格式。
  encode(data, bl);
  ENCODE_FINISH(bl);
}

// 读回分配记录，所属镜像的全局编号由映射键确定。
void MirrorImageMap::decode(bufferlist::const_iterator &it) {
  DECODE_START(1, it);
  decode(instance_id, it);
  decode(mapped_time, it);
  // 保留整段附加数据供上层解读。
  decode(data, it);
  DECODE_FINISH(it);
}

void MirrorImageMap::dump(Formatter *f) const {
  f->dump_string("instance_id", instance_id);
  f->dump_stream("mapped_time") << mapped_time;

  std::stringstream data_ss;
  data.hexdump(data_ss);
  f->dump_string("data", data_ss.str());
}

std::list<MirrorImageMap> MirrorImageMap::generate_test_instances() {
  std::list<MirrorImageMap> o;
  bufferlist data;
  data.append(std::string(128, '1'));

  o.push_back(MirrorImageMap("uuid-123", utime_t(), data));
  o.push_back(MirrorImageMap("uuid-abc", utime_t(), data));
  return o;
}

// 判等时逐字节比较附加数据，不要求两边缓冲区分段一致。
bool MirrorImageMap::operator==(const MirrorImageMap &rhs) const {
  return instance_id == rhs.instance_id && mapped_time == rhs.mapped_time &&
    data.contents_equal(rhs.data);
}

// 排序只看实例和分配时间，排序等价的记录仍可能有不同的附加数据。
bool MirrorImageMap::operator<(const MirrorImageMap &rhs) const {
  return instance_id < rhs.instance_id ||
        (instance_id == rhs.instance_id && mapped_time < rhs.mapped_time);
}

std::ostream& operator<<(std::ostream& os,
                         const MirrorImageMap &image_map) {
  return os << "[" << "instance_id=" << image_map.instance_id << ", mapped_time="
            << image_map.mapped_time << "]";
}

std::ostream& operator<<(std::ostream& os,
                         const MigrationHeaderType& type) {
  switch (type) {
  case MIGRATION_HEADER_TYPE_SRC:
    os << "source";
    break;
  case MIGRATION_HEADER_TYPE_DST:
    os << "destination";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(type) << ")";
    break;
  }
  return os;
}

std::ostream& operator<<(std::ostream& os,
                         const MigrationState& migration_state) {
  switch (migration_state) {
  case MIGRATION_STATE_ERROR:
    os << "error";
    break;
  case MIGRATION_STATE_PREPARING:
    os << "preparing";
    break;
  case MIGRATION_STATE_PREPARED:
    os << "prepared";
    break;
  case MIGRATION_STATE_EXECUTING:
    os << "executing";
    break;
  case MIGRATION_STATE_EXECUTED:
    os << "executed";
    break;
  case MIGRATION_STATE_ABORTING:
    os << "aborting";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(migration_state) << ")";
    break;
  }
  return os;
}

// 迁移记录始终写第 3 版，最低可读版本取决于是否依赖额外的源描述。
void MigrationSpec::encode(bufferlist& bl) const {
  uint8_t min_version = 1;
  // 非空源描述不能由旧布局表达，禁止旧读者跳过后误判源位置。
  if (!source_spec.empty()) {
    min_version = 3;
  }

  // 将实际写入版本和允许读取的最低版本分别记入结构头。
  ENCODE_START(3, min_version, bl);
  // 先写本端角色，再写另一端的池、命名空间及镜像身份。
  encode(header_type, bl);
  encode(pool_id, bl);
  encode(pool_namespace, bl);
  encode(image_name, bl);
  encode(image_id, bl);
  // 记录源到目标的快照对应关系和继承范围字节数。
  encode(snap_seqs, bl);
  encode(overlap, bl);
  // 先写扁平化选项再写复制开关，这与构造函数参数顺序不同。
  encode(flatten, bl);
  encode(mirroring, bl);
  // 迁移阶段和说明构成第 1 版可读前缀的末尾。
  encode(state, bl);
  encode(state_description, bl);
  // 第 2 版增加复制模式，第 3 版再追加源描述，即使为空也占位。
  encode(static_cast<uint8_t>(mirror_image_mode), bl);
  encode(source_spec, bl);
  ENCODE_FINISH(bl);
}

// 按写入版本读取迁移记录，缺少的扩展字段不会被主动重置。
void MigrationSpec::decode(bufferlist::const_iterator& bl) {
  DECODE_START(3, bl);
  // 先确认记录属于哪一端，再读取配对镜像的位置。
  decode(header_type, bl);
  decode(pool_id, bl);
  decode(pool_namespace, bl);
  decode(image_name, bl);
  decode(image_id, bl);
  // 恢复快照映射和重叠字节数，供目标端定位源数据。
  decode(snap_seqs, bl);
  decode(overlap, bl);
  // 按原编码顺序恢复两个独立开关及迁移阶段和说明。
  decode(flatten, bl);
  decode(mirroring, bl);
  decode(state, bl);
  decode(state_description, bl);
  // 第 1 版未记录复制模式，新建对象保留日志复制默认值。
  if (struct_v >= 2) {
    uint8_t int_mode;
    decode(int_mode, bl);
    mirror_image_mode = static_cast<MirrorImageMode>(int_mode);
  }
  // 只有第 3 版及以后才从尾部读取源描述。
  if (struct_v >= 3) {
    decode(source_spec, bl);
  }
  // 在记录边界收尾，兼容版本中未识别的追加字段会被跳过。
  DECODE_FINISH(bl);
}

std::ostream& operator<<(std::ostream& os,
                         const std::map<uint64_t, uint64_t>& snap_seqs) {
  os << "{";
  size_t count = 0;
  for (auto &it : snap_seqs) {
    os << (count++ > 0 ? ", " : "") << "(" << it.first << ", " << it.second
       << ")";
  }
  os << "}";
  return os;
}

void MigrationSpec::dump(Formatter *f) const {
  f->dump_stream("header_type") << header_type;
  if (header_type == MIGRATION_HEADER_TYPE_SRC ||
      source_spec.empty()) {
    f->dump_int("pool_id", pool_id);
    f->dump_string("pool_namespace", pool_namespace);
    f->dump_string("image_name", image_name);
    f->dump_string("image_id", image_id);
  } else {
    f->dump_string("source_spec", source_spec);
  }
  f->dump_stream("snap_seqs") << snap_seqs;
  f->dump_unsigned("overlap", overlap);
  f->dump_bool("mirroring", mirroring);
  f->dump_stream("mirror_image_mode") << mirror_image_mode;
}

std::list<MigrationSpec> MigrationSpec::generate_test_instances() {
  std::list<MigrationSpec> o;
  o.push_back(MigrationSpec());
  o.push_back(MigrationSpec(MIGRATION_HEADER_TYPE_SRC, 1, "ns",
                            "image_name", "image_id", "", {{1, 2}}, 123,
                            true, MIRROR_IMAGE_MODE_SNAPSHOT, true,
                            MIGRATION_STATE_PREPARED, "description"));
  o.push_back(MigrationSpec(MIGRATION_HEADER_TYPE_DST, -1, "", "", "",
                            "{\"format\": \"raw\"}", {{1, 2}}, 123,
                            true, MIRROR_IMAGE_MODE_SNAPSHOT, true,
                            MIGRATION_STATE_PREPARED, "description"));
  return o;
}

std::ostream& operator<<(std::ostream& os,
                         const MigrationSpec& migration_spec) {
  os << "["
     << "header_type=" << migration_spec.header_type << ", ";
  if (migration_spec.header_type == MIGRATION_HEADER_TYPE_SRC ||
      migration_spec.source_spec.empty()) {
    os << "pool_id=" << migration_spec.pool_id << ", "
       << "pool_namespace=" << migration_spec.pool_namespace << ", "
       << "image_name=" << migration_spec.image_name << ", "
       << "image_id=" << migration_spec.image_id << ", ";
  } else {
     os << "source_spec=" << migration_spec.source_spec << ", ";
  }
  os << "snap_seqs=" << migration_spec.snap_seqs << ", "
     << "overlap=" << migration_spec.overlap << ", "
     << "flatten=" << migration_spec.flatten << ", "
     << "mirroring=" << migration_spec.mirroring << ", "
     << "mirror_image_mode=" << migration_spec.mirror_image_mode << ", "
     << "state=" << migration_spec.state << ", "
     << "state_description=" << migration_spec.state_description << "]";
  return os;
}

std::ostream& operator<<(std::ostream& os, const AssertSnapcSeqState& state) {
  switch (state) {
  case ASSERT_SNAPC_SEQ_GT_SNAPSET_SEQ:
    os << "gt";
    break;
  case ASSERT_SNAPC_SEQ_LE_SNAPSET_SEQ:
    os << "le";
    break;
  default:
    os << "unknown (" << static_cast<uint32_t>(state) << ")";
    break;
  }
  return os;
}

// 对上报来源和观察者就地统一地址类型，避免同一实例因协议编码差异而匹配失败。
void sanitize_entity_inst(entity_inst_t* entity_inst) {
  // make all addrs of type ANY because the type isn't what uniquely
  // identifies them and clients and on-disk formats can be encoded
  // with different backwards compatibility settings.
  entity_inst->addr.set_type(entity_addr_t::TYPE_ANY);
}

} // namespace rbd
} // namespace cls
