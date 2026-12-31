// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd/ECCommon.h"

#include "common/dout.h"
#include "include/ceph_assert.h"
#include "osd/ECMsgTypes.h"

#define dout_subsys ceph_subsys_osd

// 将一个来源的回包并入在途读，调用方随后撤销该来源的在途记录并判断能否解码。
void ECCommon::merge_sub_read_reply(
  const ECUtil::stripe_info_t &sinfo,
  const bool supports_omap,
  ECSubReadReply &reply,
  std::map<hobject_t, read_request_t> &to_read,
  std::map<hobject_t, read_result_t> &complete_map,
  std::list<ECUtil::log_entry_t> &debug_log,
  const DoutPrefixProvider *dpp)
{
  // 恢复时多个 OSD 可能持有同一分片，记录错误时要能区分具体来源。
  const pg_shard_t from = reply.from;
  // Read structures are indexed by relative shard; errors keep pg_shard_t.
  // See: https://tracker.ceph.com/issues/84448
  // 将超出首组的分片号按 k+m 取模，使回包与请求使用同一个分片下标。
  const shard_id_t from_rel_shard = sinfo.get_rel_shard(from.shard);
  // 同一对象的各个分片和后续补读共用一份结果，首次创建时用条带布局初始化区间容器。
  const auto result_of = [&complete_map, &sinfo](const hobject_t &hoid)
    -> read_result_t & {
    return complete_map.try_emplace(hoid, &sinfo).first->second;
  };
  // 1. data
  // 一次分片回包可携带多个对象，每个对象又可返回多个不连续的区间。
  for (auto &&[hoid, offset_buffer_map]: reply.buffers_read) {
    // if attribute error we better not have sent a buffer
    // 同一回包内该对象只要有一项读取失败，就不应再携带部分成功的数据。
    ceph_assert(!reply.errors.contains(hoid));
    // 恢复源下线时可能只取消部分对象，迟到的数据不能重新创建已删除的结果。
    if (!to_read.contains(hoid)) {
      debug_log.emplace_back(ECUtil::CANCELLED, from);
      // We canceled this read! @see filter_read_op
      ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                         << " to_read skipping" << dendl;
      continue;
    }
    // 保留其他来源已返回的区间，本轮只往应答分片中插入数据。
    auto &complete = result_of(hoid);
    auto &buffers_read = complete.buffers_read;
    for (auto &&[offset, buffer_list]: offset_buffer_map) {
      // 偏移量以分片内的字节为单位，插入长度取实际返回的字节数，空缓冲会被跳过。
      buffers_read.insert_in_shard(from_rel_shard, offset, buffer_list);
    }
    debug_log.emplace_back(ECUtil::READ_DONE, from, buffers_read);
    // zero length reads may need to be zero padded during recovery
    // (RecoveryBackend::update_object_size_after_read())
    // 合并后该分片仍无数据才记为空读，恢复端得知对象大小后再计算可补零的范围。
    if (!buffers_read.contains_shard(from_rel_shard)) {
      complete.zero_length_reads.insert(from_rel_shard);
    }
  }
  // Only the replying shard's reads are done: a fast read may decode after
  // any reply. See: https://tracker.ceph.com/issues/84450
  // 按仍有效的请求记账，即使没有返回数据，也要让每个对象在完成回调中有对应结果。
  for (auto &&[hoid, req]: to_read) {
    auto &complete = result_of(hoid);
    // 同批对象选取的分片可能不同，不能因别的对象收到了应答就算本对象也读过该片。
    if (!req.shard_reads.contains(from_rel_shard)) {
      continue;
    }
    // 从发送计划取请求范围，短读或空读的实际数据长度无法反映已尝试的全部范围。
    const shard_read_t &read = req.shard_reads.at(from_rel_shard);
    // 这里只能看到此前记录的来源错误，本次回包中的错误会在末尾撤销对应记录。
    if (!complete.errors.contains(from)) {
      ldpp_dout(dpp, 20) << __func__ << " read:" << read << dendl;
      // 累加各轮已处理区间，供调用方判断可用分片，并在补读时扣除已读范围。
      complete.processed_read_requests[from_rel_shard].union_of(read.extents);
    }
  }
  // 2. attrs
  // 属性按对象返回，即使没有数据区间也要单独接收。
  for (auto &&[hoid, attr]: reply.attrs_read) {
    // if read error better not have sent an attribute
    // 先检查回包内属性与错误互斥，再过滤已取消对象。
    ceph_assert(!reply.errors.contains(hoid));
    if (!to_read.contains(hoid)) {
      // We canceled this read! @see filter_read_op
      ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                         << " to_read skipping" << dendl;
      continue;
    }
    auto &complete = result_of(hoid);
    // 调用方以可选值是否存在判断属性是否已返回，空属性表也能表示收到了应答。
    complete.attrs.emplace();
    // 直接接管本次属性表，替换旧值而不逐键合并。
    complete.attrs->swap(attr);
  }
  // 3. omap
  // 由池的 OMAP 能力决定是否接收这三类结果，分片数据和普通属性不受此开关影响。
  if (supports_omap) {
    // 恢复首轮若还需读取 OMAP，会同时请求头部和键值，这里先按对象接收头部。
    for (auto &&[hoid, header]: reply.omap_headers_read) {
      // if read error better not have sent an omap header
      // 头部与该对象的错误互斥，已取消对象的头部也不能写回结果。
      ceph_assert(!reply.errors.contains(hoid));
      if (!to_read.contains(hoid)) {
        // We canceled this read! @see filter_read_op
        ldpp_dout(dpp, 20) << __func__ << " to_read skipping" << dendl;
        continue;
      }
      auto &complete = result_of(hoid);
      // 保留已收到空头部的状态，补读时可据此区分从未收到头部的情况。
      complete.omap_header.emplace();
      complete.omap_header->swap(header);
    }
    // 键值按批传输，后续批次可以不再携带头部。
    for (auto &&[hoid, entries]: reply.omap_entries_read) {
      // if read error better not have sent any entries
      // 即使批次为空，只要回包列出了该对象，就要求它没有同时上报错误。
      ceph_assert(!reply.errors.contains(hoid));
      // 取消后丢弃整批键值，避免恢复结果重新出现该对象。
      if (!to_read.contains(hoid)) {
        // We canceled this read! @see filter_read_op
        ldpp_dout(dpp, 20) << __func__ << " to_read skipping" << dendl;
        continue;
      }
      auto &complete = result_of(hoid);
      // 将本批键值交给恢复端，跨批进度由恢复端维护。
      complete.omap_entries.emplace();
      complete.omap_entries->swap(entries);
    }
    // 属性可能已表明对象没有 OMAP，此时即使没有键值批次也能收到完成标记。
    for (auto &&[hoid, omap_complete]: reply.omaps_complete) {
      // if read error better not have sent any entries
      // 完成标记也必须与错误互斥，且只对仍在恢复的对象生效。
      ceph_assert(!reply.errors.contains(hoid));
      if (!to_read.contains(hoid)) {
        // We canceled this read! @see filter_read_op
        ldpp_dout(dpp, 20) << __func__ << " to_read skipping" << dendl;
        continue;
      }
      // 原样保留是否读到末尾的判断，不能凭本批键值数量推断遍历结束。
      result_of(hoid).omap_complete = omap_complete;
    }
  }
  // 4. errors
  // 逐对象记录失败来源，是否能用其他分片重建或需要补读由调用方决定。
  for (auto &&[hoid, err]: reply.errors) {
    auto &complete = result_of(hoid);
    // 同一来源保留首次错误，其他 OSD 上同号分片的错误可独立记录。
    complete.errors.emplace(from, err);
    debug_log.emplace_back(ECUtil::ERROR, from, complete.buffers_read);
    // 整片撤回此前累积的数据和已处理范围，避免解码使用残片或补读跳过失败区间。
    complete.buffers_read.erase_shard(from_rel_shard);
    complete.processed_read_requests.erase(from_rel_shard);
    // If there was an error for non-zero data on this shard, then we must also
    // ignore all zeros, or minimum_to_decode may conclude that it has enough
    // shards available.
    // 错误路径直接索引在读对象，要求该对象仍在请求表中，同时撤回该片的预定补零范围。
    to_read.at(hoid).zeros_for_decode.erase(from_rel_shard);
    ldpp_dout(dpp, 20) << __func__ << " tid=" << reply.tid << " " << hoid
                       << " shard=" << from << " error=" << err << dendl;
  }
}
