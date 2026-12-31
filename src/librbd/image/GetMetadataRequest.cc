// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/image/GetMetadataRequest.h"
#include "cls/rbd/cls_rbd_client.h"
#include "common/dout.h"
#include "common/errno.h"
#include "include/ceph_assert.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include <boost/algorithm/string/predicate.hpp>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::image::GetMetadataRequest: " \
                           << this << " " << __func__ << ": "

#define MAX_KEYS 64U

namespace librbd {
namespace image {
namespace {

// 内部键以此字符串开头，过滤时不要求整个键完全相等。
static const std::string INTERNAL_KEY_PREFIX{".rbd"};

} // anonymous namespace

using util::create_rados_callback;

// 固定目标对象和过滤条件，跨页共享调用方的结果表。
template <typename I>
GetMetadataRequest<I>::GetMetadataRequest(
    IoCtx &io_ctx, const std::string &oid, bool filter_internal,
    const std::string& filter_key_prefix, const std::string& last_key,
    uint32_t max_results, KeyValues* key_values, Context *on_finish)
  : m_io_ctx(io_ctx), m_oid(oid), m_filter_internal(filter_internal),
    m_filter_key_prefix(filter_key_prefix), m_last_key(last_key),
    m_max_results(max_results), m_key_values(key_values),
    m_on_finish(on_finish),
    m_cct(reinterpret_cast<CephContext*>(m_io_ctx.cct())) {
}

// 从调用方指定的排他起点发起首轮读取。
template <typename I>
void GetMetadataRequest<I>::send() {
  metadata_list();
}

// 为本轮读取计算条目数，限制单次应答规模。
template <typename I>
void GetMetadataRequest<I>::metadata_list() {
  ldout(m_cct, 15) << "start_key=" << m_last_key << dendl;

  // 即使总量不限，每页也最多请求六十四项。
  m_expected_results = MAX_KEYS;
  // 有总上限时扣除结果表中已有的键，过滤掉的项不占额度。
  if (m_max_results > 0) {
    m_expected_results = std::min<uint32_t>(
      m_expected_results, m_max_results - m_key_values->size());
  }

  librados::ObjectReadOperation op;
  // 将上次原始页末键作为起点，服务端从其后继续列举。
  cls_client::metadata_list_start(&op, m_last_key, m_expected_results);

  // 绑定本页完成回调，下一页要等解码后才能确定起点。
  auto aio_comp = create_rados_callback<
    GetMetadataRequest<I>, &GetMetadataRequest<I>::handle_metadata_list>(this);
  // 清掉上页原始字节，已接受的值保存在外部结果表中。
  m_out_bl.clear();
  // 异步读取指定对象，响应数据写入请求持有的缓冲区。
  m_io_ctx.aio_operate(m_oid, aio_comp, &op, &m_out_bl);
  // 放掉本地句柄引用，页内容由完成回调消费。
  aio_comp->release();
}

// 将原始页与过滤后的累计结果分开计数。
template <typename I>
void GetMetadataRequest<I>::handle_metadata_list(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  KeyValues metadata;
  // 读取成功才解码，解码错误也进入下面的错误分支。
  if (r == 0) {
    auto it = m_out_bl.cbegin();
    r = cls_client::metadata_list_finish(&it, &metadata);
  }

  // 目标缺失或接口不受支持时按没有更多元数据结束。
  if (r == -ENOENT || r == -EOPNOTSUPP) {
    finish(0);
    return;
  // 其他错误中止续读，先前插入的键值不会回滚。
  } else if (r < 0) {
    lderr(m_cct) << "failed to retrieve image metadata: " << cpp_strerror(r)
                 << dendl;
    finish(r);
    return;
  }

  // 依次检查本页的有序键，过滤只影响结果表。
  for (auto it = metadata.begin(); it != metadata.end(); ++it) {
    // 启用内部键过滤时跳过保留前缀，即使它也满足所选前缀。
    if (m_filter_internal &&
        boost::starts_with(it->first, INTERNAL_KEY_PREFIX)) {
      continue;
    // 空筛选前缀接受其余全部键，非空时跳过不匹配项。
    } else if (!m_filter_key_prefix.empty() &&
               !boost::starts_with(it->first, m_filter_key_prefix)) {
      continue;
    }
    // 插入不覆盖同名键，刷新时先读的镜像配置因此优先于池配置。
    m_key_values->insert({it->first, std::move(it->second)});
  }
  // 只有非空页才有末键，即使整页被过滤也必须推进游标。
  if (!metadata.empty()) {
    m_last_key = metadata.rbegin()->first;
  }

  // 原始页读满且结果尚有额度时继续，短页说明已读到末尾。
  if (metadata.size() == m_expected_results &&
      (m_max_results == 0 || m_key_values->size() < m_max_results)) {
    // 把最终通知留给后续页，避免当前回调提前结束请求。
    metadata_list();
    return;
  }

  finish(0);
}

// 回调可直接消费累积结果，随后只释放请求自身。
template <typename I>
void GetMetadataRequest<I>::finish(int r) {
  ldout(m_cct, 15) << "r=" << r << dendl;

  m_on_finish->complete(r);
  delete this;
}

} // namespace image
} // namespace librbd

template class librbd::image::GetMetadataRequest<librbd::ImageCtx>;
