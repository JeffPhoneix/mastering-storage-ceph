// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/migration/RawFormat.h"
#include "common/dout.h"
#include "common/errno.h"
#include "librbd/ImageCtx.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ReadResult.h"
#include "librbd/io/Utils.h"
#include "librbd/migration/SnapshotInterface.h"
#include "librbd/migration/SourceSpecBuilder.h"
#include "librbd/migration/Utils.h"

namespace librbd {
namespace migration {

namespace {

// 历史流按此数组的先后顺序编号。
static const std::string SNAPSHOTS_KEY {"snapshots"};


} // anonymous namespace

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::migration::RawFormat: " << this \
                           << " " << __func__ << ": "

// 复制描述并借用打开流程提供的镜像和构造器。
template <typename I>
RawFormat<I>::RawFormat(
    I* image_ctx, const json_spirit::mObject& json_object,
    const SourceSpecBuilder<I>* source_spec_builder)
  : m_image_ctx(image_ctx), m_json_object(json_object),
    m_source_spec_builder(source_spec_builder) {
}

// 先建立完整版本表，再批量发起各流的打开。
template <typename I>
void RawFormat<I>::open(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 让同步构造错误和异步打开错误都经过同一个收尾入口。
  on_finish = new LambdaContext([this, on_finish](int r) {
    handle_open(r, on_finish); });

  // treat the base image as a HEAD-revision snapshot
  Snapshots snapshots;
  // 先放入 HEAD，后续可用当前条目数生成从一开始的历史编号。
  int r = m_source_spec_builder->build_snapshot(m_json_object, CEPH_NOSNAP,
                                                &snapshots[CEPH_NOSNAP]);
  // HEAD 构造失败时尚未把局部表交给成员，也没有流需要关闭。
  if (r < 0) {
    lderr(cct) << "failed to build HEAD revision handler: " << cpp_strerror(r)
               << dendl;
    on_finish->complete(r);
    return;
  }

  // 缺省字段取空值，允许只有 HEAD 的描述。
  auto& snapshots_val = m_json_object[SNAPSHOTS_KEY];
  // 只有数组才逐项建立历史版本。
  if (snapshots_val.type() == json_spirit::array_type) {
    auto& snapshots_arr = snapshots_val.get_array();
    // 以输入顺序作为版本顺序，不按名称排序。
    for (auto& snapshot_val : snapshots_arr) {
      // 表内已有 HEAD 和此前成功创建的所有条目。
      uint64_t index = snapshots.size();
      // 非对象条目无法提供自己的类型和流，整次打开返回参数错误。
      if (snapshot_val.type() != json_spirit::obj_type) {
        lderr(cct) << "invalid snapshot " << index << " JSON: "
                   << cpp_strerror(r) << dendl;
        on_finish->complete(-EINVAL);
        return;
      }

      auto& snapshot_obj = snapshot_val.get_obj();
      // 版本号既用作表键，也交给具体实现判断是否为 HEAD。
      r = m_source_spec_builder->build_snapshot(snapshot_obj, index,
                                                &snapshots[index]);
      // 失败时局部表随返回释放，前面创建的版本尚未打开。
      if (r < 0) {
        lderr(cct) << "failed to build snapshot " << index << " handler: "
                   << cpp_strerror(r) << dendl;
        on_finish->complete(r);
        return;
      }
    }
  } else if (snapshots_val.type() != json_spirit::null_type) {
    lderr(cct) << "invalid snapshots array" << dendl;
    // 排除缺省值后，其余非数组形式一律拒绝。
    on_finish->complete(-EINVAL);
    return;
  }

  // 将版本所有权移到格式对象，供异步打开和失败清理共同使用。
  m_snapshots = std::move(snapshots);

  // 汇合器为每个版本计一次完成，首个版本没有前驱。
  auto gather_ctx = new C_Gather(cct, on_finish);
  SnapshotInterface* previous_snapshot = nullptr;
  // 有序表先遍历历史版本，最后打开 HEAD。
  for (auto& [_, snapshot] : m_snapshots) {
    // 传递前驱只表示版本关系，无需等待前驱打开完成。
    snapshot->open(previous_snapshot, gather_ctx->new_sub());
    // 下一轮借用当前条目，所有权仍在表内。
    previous_snapshot = snapshot.get();
  }
  // 全部子回调登记完才允许完成，兼容同步返回的后端。
  gather_ctx->activate();
}

// 根据整组打开结果决定交付镜像还是回收各版本的流。
template <typename I>
void RawFormat<I>::handle_open(int r, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << "r=" << r << dendl;

  // 只要有错误，就不能向上层提供部分打开的版本集。
  if (r < 0) {
    lderr(cct) << "failed to open raw image: " << cpp_strerror(r)
               << dendl;

    // 用新的汇合器把关闭时间纳入原打开请求的完成条件。
    auto gather_ctx = new C_Gather(cct, on_finish);
    // 遍历已移入成员的整张表，包括可能尚未建立流的条目。
    for (auto& [_, snapshot] : m_snapshots) {
      // 每个版本自行判断是否需要实际关闭后端。
      snapshot->close(gather_ctx->new_sub());
    }

    // 额外登记打开错误，即使关闭全部成功也不能把打开报告为成功。
    auto ctx = gather_ctx->new_sub();
    ctx->complete(r);

    // 清理和错误通知都已登记，等待最后一个子回调。
    gather_ctx->activate();
    return;
  }

  // 全部版本的容量此时都可供查询。
  on_finish->complete(0);
}

// 单独关闭各版本的底层流，版本表仍由格式对象持有。
template <typename I>
void RawFormat<I>::close(Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 通过同一个完成点向调用者返回各次关闭的汇合结果。
  auto gather_ctx = new C_Gather(cct, on_finish);
  // HEAD 与普通快照一样需要关闭。
  for (auto& [snap_id, snapshot] : m_snapshots) {
    snapshot->close(gather_ctx->new_sub());
  }

  // 所有关闭均已发起后才放行最终回调。
  gather_ctx->activate();
}

// 为源镜像上下文重建历史快照目录。
template <typename I>
void RawFormat<I>::get_snapshots(SnapInfos* snap_infos, Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // 清掉调用者上次查询留下的版本。
  snap_infos->clear();
  for (auto& [snap_id, snapshot] : m_snapshots) {
    // HEAD 可读但不能作为历史快照发布。
    if (snap_id == CEPH_NOSNAP) {
      continue;
    }
    // 复制名字和容量等信息，避免向外暴露内部版本引用。
    snap_infos->emplace(snap_id, snapshot->get_snap_info());
  }
  // 目录填充完毕后同步通知调用者。
  on_finish->complete(0);
}

// 从打开时缓存的元数据查询指定版本的容量。
template <typename I>
void RawFormat<I>::get_image_size(uint64_t snap_id, uint64_t* size,
                                  Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 10) << dendl;

  // HEAD 也在表内，查找规则与普通版本相同。
  auto snapshot_it = m_snapshots.find(snap_id);
  // 找不到时不写输出，也不回退到当前版本。
  if (snapshot_it == m_snapshots.end()) {
    on_finish->complete(-ENOENT);
    return;
  }

  // RAW 的逻辑容量就是该版本流的字节数。
  *size = snapshot_it->second->get_snap_info().size;
  on_finish->complete(0);
}

// 按读取上下文指定的快照号选择完整数据源。
template <typename I>
void RawFormat<I>::read(
    io::AioCompletion* aio_comp, uint64_t snap_id, io::Extents&& image_extents,
    io::ReadResult&& read_result, int op_flags, int read_flags,
    const ZTracer::Trace &parent_trace) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "snap_id=" << snap_id << ", "
                 << "image_extents=" << image_extents << dendl;

  auto snapshot_it = m_snapshots.find(snap_id);
  // 版本缺失由整笔读报告，不当作流中的空洞。
  if (snapshot_it == m_snapshots.end()) {
    aio_comp->fail(-ENOENT);
    return;
  }

  // 将区间、结果及完成责任一并交给选中的快照。
  snapshot_it->second->read(aio_comp, std::move(image_extents),
                            std::move(read_result), op_flags, read_flags,
                            parent_trace);
}

// 收集完整版本的稀疏区间，补上缩容造成的清零范围。
template <typename I>
void RawFormat<I>::list_snaps(io::Extents&& image_extents,
                              io::SnapIds&& snap_ids, int list_snaps_flags,
                              io::SnapshotDelta* snapshot_delta,
                              const ZTracer::Trace &parent_trace,
                              Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "image_extents=" << image_extents << dendl;

  // 保存请求的目标版本列表，等待全部流完成后再折叠中间版本。
  on_finish = new LambdaContext([this, snap_ids=std::move(snap_ids),
                                 snapshot_delta, on_finish](int r) mutable {
    handle_list_snaps(r, std::move(snap_ids), snapshot_delta, on_finish);
  });

  // 每份稀疏结果都有一个对应的子回调。
  auto gather_ctx = new C_Gather(cct, on_finish);

  // 空值表示首轮还没有旧容量，区别于前一版容量为零。
  std::optional<uint64_t> previous_size = std::nullopt;
  // 逐个比较相邻版本，不能提前跳过未请求的快照。
  for (auto& [snap_id, snapshot] : m_snapshots) {
    // 初始写入版本和读取版本相同，合并时才可能分离。
    auto& sparse_extents = (*snapshot_delta)[{snap_id, snap_id}];

    // zero out any space between the previous snapshot end and this
    // snapshot's end
    auto& snap_info = snapshot->get_snap_info();
    // 仅将请求与截断尾部的交集标为清零，并更新前一版容量。
    util::zero_shrunk_snapshot(cct, image_extents, snap_id, snap_info.size,
                               &previous_size, &sparse_extents);

    // build set of data/zeroed extents for the current snapshot
    // 保留原请求供下一版使用，各流只查自身容量以内的区间。
    auto snapshot_extents = image_extents;
    // 裁掉越界部分，避免把刚标出的截断区再次当成数据。
    io::util::prune_extents(snapshot_extents, snap_info.size);
    // 让各流向各自的版本结果追加分配信息。
    snapshot->list_snap(std::move(snapshot_extents), list_snaps_flags,
                        &sparse_extents, parent_trace, gather_ctx->new_sub());
  }

  // 所有版本结束后才允许合并，防止覆盖还在写入的区间。
  gather_ctx->activate();
}

// 将中间版本的有效范围转交给下一个请求的写入版本。
template <typename I>
void RawFormat<I>::handle_list_snaps(int r, io::SnapIds&& snap_ids,
                                     io::SnapshotDelta* snapshot_delta,
                                     Context* on_finish) {
  auto cct = m_image_ctx->cct;
  ldout(cct, 20) << "r=" << r << ", "
                 << "snapshot_delta=" << snapshot_delta << dendl;

  // 后续版本覆盖的部分从旧范围删除，读取版本号仍指向数据来源。
  // 合并时要求请求编号非空，按递增顺序将变化分配给对应的目标版本。
  util::merge_snapshot_delta(snap_ids, snapshot_delta);
  // 即使做过合并仍传回原错误，失败时结果可能不完整。
  on_finish->complete(r);
}

} // namespace migration
} // namespace librbd

template class librbd::migration::RawFormat<librbd::ImageCtx>;
