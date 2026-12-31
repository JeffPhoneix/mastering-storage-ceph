// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ReplayStatusFormatter.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "journal/Journaler.h"
#include "json_spirit/json_spirit.h"
#include "librbd/ImageCtx.h"
#include "librbd/Journal.h"
#include "librbd/Utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rbd_mirror
#undef dout_prefix
#define dout_prefix *_dout << "rbd::mirror::image_replayer::journal::" \
                           << "ReplayStatusFormatter: " << this << " " \
                           << __func__ << ": "

namespace rbd {
namespace mirror {
namespace image_replayer {
namespace journal {

using librbd::util::unique_lock_name;

namespace {

// 速率和时间估算先四舍五入至两位小数并取绝对值。
double round_to_two_places(double value) {
  return abs(round(value * 100) / 100);
}

// 将一个提交位置转换为状态字段，默认位置保持为空对象。
json_spirit::mObject to_json_object(
    const cls::journal::ObjectPosition& position) {
  json_spirit::mObject object;
  // 未取得位置时不把默认编号作为有效进度发布。
  if (position != cls::journal::ObjectPosition{}) {
    object["object_number"] = position.object_number;
    object["tag_tid"] = position.tag_tid;
    object["entry_tid"] = position.entry_tid;
  }
  return object;
}

} // anonymous namespace

// 为同一远端日志上的两个客户端建立状态查询上下文。
template <typename I>
ReplayStatusFormatter<I>::ReplayStatusFormatter(Journaler *journaler,
						const std::string &mirror_uuid)
  : m_journaler(journaler),
    m_mirror_uuid(mirror_uuid),
    m_lock(ceph::make_mutex(unique_lock_name("ReplayStatusFormatter::m_lock", this))) {
}

// 在可继续处理下一条时采样，这个速率不代表远端提交速度。
template <typename I>
void ReplayStatusFormatter<I>::handle_entry_processed(uint32_t bytes) {
  dout(20) << dendl;

  // 按本条编码长度累计字节，按一次回调累计一条事件。
  m_bytes_per_second(bytes);
  m_entries_per_second(1);
}

// 尝试同步生成描述，缺标签时只保留通知回调供上层重新查询。
template <typename I>
bool ReplayStatusFormatter<I>::get_or_send_update(std::string *description,
						  Context *on_finish) {
  dout(20) << dendl;

  bool in_progress = false;
  {
    // 在同一临界区内判断并占用回调槽，防止两轮补查互相覆盖。
    std::lock_guard locker{m_lock};
    // 已有请求持有暂存位置，本次不能重置它们。
    if (m_on_finish) {
      in_progress = true;
    } else {
      // 保存本次完成通知，直到同步返回或标签补查结束。
      m_on_finish = on_finish;
    }
  }

  // 离锁后拒绝重叠请求，原请求仍可继续。
  if (in_progress) {
    dout(10) << "previous request is still in progress, ignoring" << dendl;
    // 上层据此结束本次状态操作，不等待另一份描述。
    on_finish->complete(-EAGAIN);
    return false;
  }

  // 清空上次位置，避免缓存查询失败时复用旧值。
  m_master_position = cls::journal::ObjectPosition();
  m_mirror_position = cls::journal::ObjectPosition();

  cls::journal::Client master_client, mirror_client;
  int r;

  // 从映像客户端读取主端已提交的位置。
  r = m_journaler->get_cached_client(librbd::Journal<>::IMAGE_CLIENT_ID,
                                     &master_client);
  // 取不到主端时保留默认位置，不发起镜像端查询。
  if (r < 0) {
    derr << "error retrieving registered master client: "
	 << cpp_strerror(r) << dendl;
  } else {
    // 以本站点标识读取同一日志中镜像客户端的进度。
    r = m_journaler->get_cached_client(m_mirror_uuid, &mirror_client);
    // 查询失败仍可用默认镜像位置继续估算。
    if (r < 0) {
      derr << "error retrieving registered mirror client: "
	   << cpp_strerror(r) << dendl;
    }
  }

  // 仅使用位置列表首项作为主端回溯起点。
  if (!master_client.commit_position.object_positions.empty()) {
    m_master_position =
      *(master_client.commit_position.object_positions.begin());
  }

  // 镜像列表为空时保留默认位置作为比较基准。
  if (!mirror_client.commit_position.object_positions.empty()) {
    m_mirror_position =
      *(mirror_client.commit_position.object_positions.begin());
  }

  // 缺少跨代信息时返回，异步回调不会再写调用方的字符串。
  if (!calculate_behind_master_or_send_update()) {
    dout(20) << "need to update tag cache" << dendl;
    return false;
  }

  // 本轮数据齐备才在当前调用中填写描述。
  format(description);

  {
    // 同步结果就绪后归还查询槽，允许后续请求进入。
    std::lock_guard locker{m_lock};
    ceph_assert(m_on_finish == on_finish);
    m_on_finish = nullptr;
  }

  // 用此返回码告知上层无需重新查询，布尔真表示已有结果。
  on_finish->complete(-EEXIST);
  return true;
}

// 沿主端标签前驱回溯，将不同代内的条目差额相加。
template <typename I>
bool ReplayStatusFormatter<I>::calculate_behind_master_or_send_update() {
  dout(20) << "m_master_position=" << m_master_position
	   << ", m_mirror_position=" << m_mirror_position << dendl;

  // 每次补查后的重试都从最新位置重新计算。
  m_entries_behind_master = 0;

  // 主端未知或标签落在镜像之后时保留零估值，不推算负进度。
  if (m_master_position == cls::journal::ObjectPosition() ||
      m_master_position.tag_tid < m_mirror_position.tag_tid) {
    return true;
  }

  // 在位置副本上回溯，保留原始位置供状态输出。
  cls::journal::ObjectPosition master = m_master_position;
  uint64_t mirror_tag_tid = m_mirror_position.tag_tid;

  // 每跨过一代都要知道该代连接到前驱的哪个条目。
  while (master.tag_tid > mirror_tag_tid) {
    auto tag_it = m_tag_cache.find(master.tag_tid);
    // 缓存缺失时暂停计算，交由异步查询补齐前驱链。
    if (tag_it == m_tag_cache.end()) {
      send_update_tag_cache(master.tag_tid, mirror_tag_tid);
      return false;
    }
    librbd::journal::TagData &tag_data = tag_it->second;
    // 先累计当前代的条目编号，再切换到前驱提交位置。
    m_entries_behind_master += master.entry_tid;
    master = {0, tag_data.predecessor.tag_tid, tag_data.predecessor.entry_tid};
  }
  // 仅同代且主端领先时才累加剩余差值。
  if (master.tag_tid == mirror_tag_tid &&
      master.entry_tid > m_mirror_position.entry_tid) {
    m_entries_behind_master += master.entry_tid - m_mirror_position.entry_tid;
  }

  dout(20) << "clearing tags not needed any more (below mirror position)"
	   << dendl;

  // 从镜像所在代开始回收已不再需要的前驱缓存。
  uint64_t tag_tid = mirror_tag_tid;
  size_t old_size = m_tag_cache.size();
  // 零编号终止回溯，缓存缺口也会结束清理。
  while (tag_tid != 0) {
    auto tag_it = m_tag_cache.find(tag_tid);
    // 缺少当前标签时无法再定位更早前驱。
    if (tag_it == m_tag_cache.end()) {
      break;
    }
    librbd::journal::TagData &tag_data = tag_it->second;

    dout(20) << "erasing tag " <<  tag_data << "for tag_tid " << tag_tid
	     << dendl;

    // 删除前先保存下一个编号，避免引用已失效的缓存数据。
    tag_tid = tag_data.predecessor.tag_tid;
    m_tag_cache.erase(tag_it);
  }

  dout(20) << old_size - m_tag_cache.size() << " entries cleared" << dendl;

  return true;
}

// 每轮异步补取一个标签，直到覆盖缺失区间。
template <typename I>
void ReplayStatusFormatter<I>::send_update_tag_cache(uint64_t master_tag_tid,
						     uint64_t mirror_tag_tid) {
  // 到达镜像边界或已有缓存时停止，本轮只通知重新计算。
  if (master_tag_tid <= mirror_tag_tid ||
      m_tag_cache.find(master_tag_tid) != m_tag_cache.end()) {
    Context *on_finish = nullptr;
    {
      // 在锁内取走唯一回调，再离锁通知上层。
      std::lock_guard locker{m_lock};
      std::swap(m_on_finish, on_finish);
    }

    ceph_assert(on_finish);
    // 成功表示补查流程结束，调用方需再次获取描述。
    on_finish->complete(0);
    return;
  }

  dout(20) << "master_tag_tid=" << master_tag_tid << ", mirror_tag_tid="
	   << mirror_tag_tid << dendl;

  // 捕获本次查询编号及终点，避免依赖后续变化的位置。
  auto ctx = new LambdaContext(
    [this, master_tag_tid, mirror_tag_tid](int r) {
      handle_update_tag_cache(master_tag_tid, mirror_tag_tid, r);
    });
  // 将返回的原始标签暂存在成员中供回调解码。
  m_journaler->get_tag(master_tag_tid, &m_tag, ctx);
}

// 尽力解析前驱，估算失败不会中断数据回放。
template <typename I>
void ReplayStatusFormatter<I>::handle_update_tag_cache(uint64_t master_tag_tid,
						       uint64_t mirror_tag_tid,
						       int r) {
  librbd::journal::TagData tag_data;

  // 读取出错时仍以默认构造的数据进入后续缓存逻辑。
  if (r < 0) {
    derr << "error retrieving tag " << master_tag_tid << ": " << cpp_strerror(r)
	 << dendl;
  } else {
    dout(20) << "retrieved tag " << master_tag_tid << ": " << m_tag << dendl;

    // 从标签载荷解出前驱所属站点和提交位置。
    auto it = m_tag.data.cbegin();
    try {
      decode(tag_data, it);
    // 解码错误只记录，后续仍会缓存本轮数据。
    } catch (const buffer::error &err) {
      derr << "error decoding tag " << master_tag_tid << ": " << err.what()
	   << dendl;
    }
  }

  // 其他站点任主的历史不能在当前主端编号空间继续累计。
  if (tag_data.predecessor.mirror_uuid !=
        librbd::Journal<>::LOCAL_MIRROR_UUID &&
      tag_data.predecessor.mirror_uuid !=
        librbd::Journal<>::ORPHAN_MIRROR_UUID) {
    dout(20) << "hit remote image non-primary epoch" << dendl;
    // 清空前驱，让后续查询在零编号处停止。
    tag_data.predecessor = {};
  }

  dout(20) << "decoded tag " << master_tag_tid << ": " << tag_data << dendl;

  // 按请求编号缓存结果，再沿前驱决定是否继续补查。
  m_tag_cache[master_tag_tid] = tag_data;
  send_update_tag_cache(tag_data.predecessor.tag_tid, mirror_tag_tid);
}

// 汇总两端位置、条目差额和近期吞吐量，供映像状态更新使用。
template <typename I>
void ReplayStatusFormatter<I>::format(std::string *description) {
  dout(20) << "m_master_position=" << m_master_position
	   << ", m_mirror_position=" << m_mirror_position
	   << ", m_entries_behind_master=" << m_entries_behind_master << dendl;

  json_spirit::mObject root_obj;
  root_obj["primary_position"] = to_json_object(m_master_position);
  root_obj["non_primary_position"] = to_json_object(m_mirror_position);
  // 对外报告的落后条目数下限为零。
  root_obj["entries_behind_primary"] = (
    m_entries_behind_master > 0 ? m_entries_behind_master : 0);

  // 补入零字节推动滚动窗口跨过空闲秒。
  m_bytes_per_second(0);
  root_obj["bytes_per_second"] = round_to_two_places(
    m_bytes_per_second.get_average());

  // 事件速率同样计入空闲时间，估时使用未舍入的均值。
  m_entries_per_second(0);
  auto entries_per_second = m_entries_per_second.get_average();
  root_obj["entries_per_second"] = round_to_two_places(entries_per_second);

  // 同时存在积压和正速率时才估算追平所需的整秒数。
  if (m_entries_behind_master > 0 && entries_per_second > 0) {
    std::uint64_t seconds_until_synced = round_to_two_places(
      m_entries_behind_master / entries_per_second);
    // 此比较发生在转换为无符号整数之后。
    if (seconds_until_synced >= std::numeric_limits<uint64_t>::max()) {
      seconds_until_synced = std::numeric_limits<uint64_t>::max();
    }

    root_obj["seconds_until_synced"] = seconds_until_synced;
  }

  *description = json_spirit::write(
    root_obj, json_spirit::remove_trailing_zeros);
}

} // namespace journal
} // namespace image_replayer
} // namespace mirror
} // namespace rbd

template class rbd::mirror::image_replayer::journal::ReplayStatusFormatter<librbd::ImageCtx>;
