// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/Utils.h"
#include "common/dout.h"
#include "common/errno.h"
#include <boost/lexical_cast.hpp>
#include <regex>

namespace librbd {
namespace migration {
namespace util {

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::util::" << __func__ << ": "

// 为 HttpClient 提取连接地址和请求路径，成功后由调用方异步创建会话。
int parse_url(CephContext* cct, const std::string& url, UrlSpec* url_spec) {
  ldout(cct, 10) << "url=" << url << dendl;
  // 每次从 HTTP、端口 80 和根路径开始，避免复用输出时沿用上次的端口或路径。
  *url_spec = UrlSpec{};

  // parse the provided URL (scheme, user, password, host, port, path,
  // parameters, query, and fragment)
  // 主机不能为空，凭据、路径参数、查询串和片段虽可参与匹配，却不写入 UrlSpec。
  std::regex url_regex(
    R"(^(?:([^:/]*)://)?(?:(\w+)(?::(\w+))?@)?([^/;\?:#]+)(?::([^/;\?#]+))?)"
    R"((?:/([^;\?#]*))?(?:;([^\?#]+))?(?:\?([^#]+))?(?:#(\w+))?$)");
  std::smatch match;
  // 整串匹配失败时直接报错，HttpClient::open 会完成失败回调并跳过会话创建。
  if(!std::regex_match(url, match, url_regex)) {
    lderr(cct) << "invalid url: '" << url << "'" << dendl;
    return -EINVAL;
  }

  // 协议名按原文区分大小写，空协议沿用明文连接的默认端口。
  auto& scheme = match[1];
  if (scheme == "http" || scheme == "") {
    url_spec->scheme = URL_SCHEME_HTTP;
  } else if (scheme == "https") {
    // 选择加密会话并先设为 443，后面仍允许显式端口覆盖。
    url_spec->scheme = URL_SCHEME_HTTPS;
    url_spec->port = "443";
  } else {
    // 结构匹配并不代表客户端支持该协议。
    lderr(cct) << "invalid url scheme: '" << url << "'" << dendl;
    return -EINVAL;
  }

  // 地址解析器分别接收主机和端口，请求的 Host 字段也取这里的主机名。
  url_spec->host = match[4];
  auto& port = match[5];
  // 省略端口时保留协议对应的默认值。
  if (port.matched) {
    try {
      // 只检查能否转换为无符号 16 位整数，不用转换后的数值改写端口文本。
      boost::lexical_cast<uint16_t>(port);
    } catch (boost::bad_lexical_cast&) {
      // 此时主机和协议已写入，调用方须丢弃这份不完整的结果。
      lderr(cct) << "invalid url port: '" << url << "'" << dendl;
      return -EINVAL;
    }
    url_spec->port = port;
  }

  // 第六组不含首个斜杠，追加到默认的根路径即可得到请求目标。
  auto& path = match[6];
  if (path.matched) {
    url_spec->path += path;
  }
  return 0;
}

// 在快照差异中补记缩容截掉的区间，避免复制时保留上一版的尾部数据。
void zero_shrunk_snapshot(CephContext* cct, const io::Extents& image_extents,
                          uint64_t snap_id, uint64_t new_size,
                          std::optional<uint64_t> *previous_size,
                          io::SparseExtents* sparse_extents) {
  // 首版没有比较基准，只有已知旧大小且严格缩小时才计算截断长度。
  if (*previous_size && **previous_size > new_size) {
    ldout(cct, 20) << "snapshot resize " << **previous_size << " -> "
                   << new_size << dendl;
    interval_set<uint64_t> zero_interval;
    // 以字节为单位表示左闭右开区间 [新大小, 旧大小)。
    zero_interval.insert(new_size, **previous_size - new_size);

    // 使用尚未按新大小裁剪的请求范围，否则被截掉的字节已经不可见。
    for (auto& image_extent : image_extents) {
      interval_set<uint64_t> image_interval;
      // 每个请求段的两项分别是镜像内的起始字节偏移和字节长度。
      image_interval.insert(image_extent.first, image_extent.second);

      // 每轮只裁剪当前请求段，保留完整截断区间供后续请求段求交。
      image_interval.intersection_of(zero_interval);
      // 无交集时不产生记录，快照号只用于标识日志，输出容器已由调用方按版本选好。
      for (auto [image_offset, image_length] : image_interval) {
        ldout(cct, 20) << "zeroing extent " << image_offset << "~"
                       << image_length << " at snapshot " << snap_id << dendl;
        // 这里只登记零区间，后续复制据此跳过源数据读取并决定目标对象操作。
        sparse_extents->insert(image_offset, image_length,
                               {io::SPARSE_EXTENT_STATE_ZEROED, image_length});
      }
    }
  }
  // 即使本次扩容或没有命中请求段，下一版也必须与本版大小比较。
  *previous_size = new_size;
}

// 将中间版本的变更归入请求快照，重叠字节只保留同一组中较新的状态。
void merge_snapshot_delta(const io::SnapIds& snap_ids,
                          io::SnapshotDelta* snapshot_delta) {
  // 格式层汇合子请求后才重排结果，原表留作遍历，调用方的表用来接收新键。
  io::SnapshotDelta orig_snapshot_delta = std::move(*snapshot_delta);
  // 显式清空移出后的容器，确保输出不残留旧键。
  snapshot_delta->clear();

  // 请求列表必须至少包含一个边界，深拷贝会先放入起始快照号。
  auto snap_id_it = snap_ids.begin();
  ceph_assert(snap_id_it != snap_ids.end());

  // merge any snapshot intervals that were not requested
  // 仅借用输出映射中尚可被覆盖的区间表，插入其他键不会使这些指针失效。
  std::list<io::SparseExtents*> pending_sparse_extents;
  // 输入按写入号再按读取号排序，Raw 和 QCOW 最初都用同一版本号组成键对。
  for (auto& [snap_key, sparse_extents] : orig_snapshot_delta) {
    // advance to next valid requested snap id
    // 游标只前进，停在首个不早于当前写入版本的请求点。
    while (snap_id_it != snap_ids.end() && *snap_id_it < snap_key.first) {
      ++snap_id_it;
    }
    // 当前及后续版本都晚于最后一个请求点，剩余条目随原表析构释放。
    if (snap_id_it == snap_ids.end()) {
      break;
    }

    // loop through older write/read snapshot sparse extents to remove any
    // overlaps with the current sparse extent
    // 同一请求点下可能保留多个读取来源，每个旧来源都要让出被本版覆盖的部分。
    for (auto prev_sparse_extents : pending_sparse_extents) {
      // 数据和清零记录都能覆盖旧状态，按字节范围删除后仍保留两侧未覆盖部分。
      for (auto& sparse_extent : sparse_extents) {
        prev_sparse_extents->erase(sparse_extent.get_off(),
                                   sparse_extent.get_len());
      }
    }

    // 第一项供深拷贝查找目标快照映射，第二项保留实际读取数据的源快照号。
    auto write_read_snap_ids = std::make_pair(*snap_id_it, snap_key.second);
    // 移入输出后，后续版本直接在输出表中裁剪这份区间。
    (*snapshot_delta)[write_read_snap_ids] = std::move(sparse_extents);

    // 写入号被推迟说明本版未被单独请求，后续版本仍可能覆盖它的部分字节。
    if (write_read_snap_ids.first > snap_key.first) {
      // the current snapshot wasn't requested so it might need to get
      // merged with a later snapshot
      pending_sparse_extents.push_back(&(*snapshot_delta)[write_read_snap_ids]);
    } else {
      // we don't merge results passed a valid requested snapshot
      // 命中请求边界后只清除借用指针，已归入该快照的差异留在输出中。
      pending_sparse_extents.clear();
    }
  }
}

} // namespace util
} // namespace migration
} // namespace librbd
