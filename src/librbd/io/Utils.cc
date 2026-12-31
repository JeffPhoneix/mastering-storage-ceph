// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/Utils.h"
#include "common/dout.h"
#include "include/buffer.h"
#include "include/rados/librados.hpp"
#include "include/neorados/RADOS.hpp"
#include "librbd/internal.h"
#include "librbd/Utils.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ObjectRequest.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "osd/osd_types.h"
#include "osdc/Striper.h"

#include <shared_mutex> // for std::shared_lock

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::util: " << __func__ << ": "

namespace librbd {
namespace io {
namespace util {

// 分别解析操作提示和请求级读标志，各位独立生效。
void apply_op_flags(uint32_t op_flags, uint32_t flags, neorados::Op* op) {
  // 随机访问提示供底层选择读取策略。
  if (op_flags & LIBRADOS_OP_FLAG_FADVISE_RANDOM)
    op->set_fadvise_random();
  // 顺序访问提示描述后续访问模式。
  if (op_flags & LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL)
    op->set_fadvise_sequential();
  // 提示这部分数据预计还会使用。
  if (op_flags & LIBRADOS_OP_FLAG_FADVISE_WILLNEED)
    op->set_fadvise_willneed();
  // 提示这部分数据后续不再需要。
  if (op_flags & LIBRADOS_OP_FLAG_FADVISE_DONTNEED)
    op->set_fadvise_dontneed();
  // 向底层传递不缓存本次数据的建议。
  if (op_flags & LIBRADOS_OP_FLAG_FADVISE_NOCACHE)
    op->set_fadvise_nocache();

  // 允许在副本间分担读请求。
  if (flags & librados::OPERATION_BALANCE_READS)
    op->balance_reads();
  // 允许读请求优先选择位置较近的副本。
  if (flags & librados::OPERATION_LOCALIZE_READS)
    op->localize_reads();
}

// 根据每段在原请求中的位置判断能否复用重复写模式，否则拼出普通写数据。
bool assemble_write_same_extent(
    const LightweightObjectExtent &object_extent, const ceph::bufferlist& data,
    ceph::bufferlist *ws_data, bool force_write) {
  // 调用方需提供非空模式，其字节数是计算循环位置的周期。
  size_t data_len = data.length();

  // 缓存或加密路径强制展开时跳过模式复用判断。
  if (!force_write) {
    bool may_writesame = true;
    // 对象内连续字节可能来自原缓冲区的不连续片段，逐片核对。
    for (auto& q : object_extent.buffer_extents) {
      // 起点必须位于模式边界，长度也必须覆盖完整周期。
      if (!(q.first % data_len == 0 && q.second % data_len == 0)) {
        // 任一片段不满足就对整个对象段展开，无须再检查其他片段。
        may_writesame = false;
        break;
      }
    }

    // 全部对齐时只追加一份模式，目标范围长度另由对象请求携带。
    if (may_writesame) {
      ws_data->append(data);
      // 告知调用方可走底层重复写接口。
      return true;
    }
  }

  // 按对象数据顺序遍历映射，每个片段重新计算模式内起点。
  for (auto& q : object_extent.buffer_extents) {
    bufferlist sub_bl;
    // 原缓冲区偏移取模得到首字节在模式中的位置。
    uint64_t sub_off = q.first % data_len;
    // 首轮只能使用从该位置到模式末尾的字节。
    uint64_t sub_len = data_len - sub_off;
    // 剩余量按当前映射片段的长度计算。
    uint64_t extent_left = q.second;
    // 只要剩余空间容得下当前模式后缀，就将这一整段拼入输出。
    while (extent_left >= sub_len) {
      // 取出模式子串后将其缓冲区转入目标，保持拼接顺序。
      sub_bl.substr_of(data, sub_off, sub_len);
      ws_data->claim_append(sub_bl);
      // 已追加的字节从片段剩余量中扣除。
      extent_left -= sub_len;
      // 非对齐的首轮用完后，后续从模式开头按整周期重复。
      if (sub_off) {
	sub_off = 0;
	sub_len = data_len;
      }
    }
    // 剩余量不足一轮时仅追加所需字节，短首段仍使用原起点。
    if (extent_left) {
      sub_bl.substr_of(data, sub_off, extent_left);
      ws_data->claim_append(sub_bl);
    }
  }
  // 返回假表示已生成普通写载荷，调用方无需再次重复模式。
  return false;
}

// 子对象读缺失时按读快照查找可继承范围，把结果写回原读段。
template <typename I>
void read_parent(I *image_ctx, uint64_t object_no, ReadExtents* read_extents,
                 librados::snap_t snap_id, const ZTracer::Trace &trace,
                 Context* on_finish) {

  auto cct = image_ctx->cct;

  // 共享持锁稳定父镜像指针和快照信息，直到提交父读或确定无重叠。
  std::shared_lock image_locker{image_ctx->image_lock};

  // 父读使用镜像区域坐标，原读段仍保留对象内坐标供结果回填。
  Extents parent_extents;
  ImageArea area = ImageArea::DATA;
  // 原始重叠边界与本对象实际可读的字节总数分开计算。
  uint64_t raw_overlap = 0;
  uint64_t object_overlap = 0;
  // 未找到该快照的父信息时输出保留初值零，统一走无重叠分支。
  image_ctx->get_parent_overlap(snap_id, &raw_overlap);
  // 仅存在继承范围时才需要逆向展开条带。
  if (raw_overlap > 0) {
    // calculate reverse mapping onto the parent image
    Extents extents;
    // 收集各段的对象内起点和长度，不移动调用方的结果缓冲区。
    for (const auto& extent : *read_extents) {
      extents.emplace_back(extent.offset, extent.length);
    }
    // 同一对象段可能对应多个镜像区间，连同所属区域一起恢复。
    std::tie(parent_extents, area) = object_to_area_extents(image_ctx,
                                                            object_no, extents);
    // 按普通读路径裁至父重叠和父区域大小，末参数关闭迁移写特例。
    object_overlap = image_ctx->prune_parent_extents(parent_extents, area,
                                                     raw_overlap, false);
  }
  // 镜像有父重叠也不保证本次对象范围在其中。
  if (object_overlap == 0) {
    // 先释放镜像锁再同步通知，允许回调继续访问镜像状态。
    image_locker.unlock();

    // 以对象缺失返回，外层对象读汇总可将缺失范围作为空洞处理。
    on_finish->complete(-ENOENT);
    return;
  }

  ldout(cct, 20) << dendl;

  // 用父镜像启动独立的读完成对象，汇总后再通知子对象读路径。
  auto comp = AioCompletion::create_and_start(on_finish, image_ctx->parent,
                                              AIO_TYPE_READ);
  ldout(cct, 20) << "completion=" << comp
                 << " parent_extents=" << parent_extents
                 << " area=" << area << dendl;
  // 从父镜像内部起点续发，绕过刷新及其之前的层，结果指向原读段。
  auto req = io::ImageDispatchSpec::create_read(
    *image_ctx->parent, io::IMAGE_DISPATCH_LAYER_INTERNAL_START, comp,
    std::move(parent_extents), area, ReadResult{read_extents},
    image_ctx->parent->get_data_io_context(), 0, 0, trace);
  // 提交后由父读完成链负责通知，不在这里同步等待。
  req->send();
}

// 镜像分派预处理逐段校验快照和区域边界，只修改每段长度。
template <typename I>
int clip_request(I* image_ctx, Extents* image_extents, ImageArea area) {
  // 整个循环共享持锁，使各段按同一份快照和区域大小裁剪。
  std::shared_lock image_locker{image_ctx->image_lock};
  // 依次处理输入区间，保留每段原始起点。
  for (auto &image_extent : *image_extents) {
    // 先用局部长度接收裁剪值，失败段本身保持原样。
    auto clip_len = image_extent.second;
    // 快照有效时零长度直接通过，非空段起点必须在区域内，超出尾部的部分截短。
    int r = clip_io(librbd::util::get_image_ctx(image_ctx),
                    image_extent.first, &clip_len, area);
    // 快照不存在或起点越界时立即返回错误，先前各段的裁剪不回滚。
    if (r < 0) {
      return r;
    }

    // 校验成功才写回有效字节数。
    image_extent.second = clip_len;
  }
  // 空列表或全部区间合法均返回成功。
  return 0;
}

// 利用区间有序且不重叠的前提，从尾部裁掉边界以外的范围。
void prune_extents(Extents& extents, uint64_t size) {
  // drop extents completely beyond size
  // 起点等于右开边界也没有可保留字节，逐个弹出直至找到有效起点。
  while (!extents.empty() && extents.back().first >= size) {
    extents.pop_back();
  }

  // 列表可能已被清空，非空时至多最后一段需要缩短。
  if (!extents.empty()) {
    // trim final overlapping extent
    auto& last_extent = extents.back();
    // 仅当末端超过边界时才把长度缩至剩余字节数。
    if (last_extent.first + last_extent.second > size) {
      last_extent.second = size - last_extent.first;
    }
  }
}

// 把稀疏读结果展开为连续字节，供加密层比较或拼接非对齐数据。
void unsparsify(CephContext* cct, ceph::bufferlist* bl,
                const Extents& extent_map, uint64_t bl_off,
                uint64_t out_bl_len) {
  // 借用条带读组装器统一处理有效数据、内部空洞和尾部缺口。
  Striper::StripedReadResult destriper;
  bufferlist out_bl;

  // 以 bl_off 解释源区间，将目标映射为从零开始的单段，空映射按普通读处理。
  destriper.add_partial_sparse_result(cct, std::move(*bl), extent_map, bl_off,
                                      {{0, out_bl_len}});
  // 开启尾部补零，使最后一个有效区间之后的缺口也占据输出空间。
  destriper.assemble_result(cct, out_bl, true);
  // 用展开的连续结果替换调用方交出的稀疏载荷。
  *bl = out_bl;
}

// 使用零长度对象写进入写时复制路径，供扁平化或非对齐写触发父数据复制。
template <typename I>
bool trigger_copyup(I* image_ctx, uint64_t object_no, IOContext io_context,
                    Context* on_finish) {
  // 不携带用户数据，只借助写请求检查对象是否有父重叠。
  bufferlist bl;
  // 直接构造对象写请求，起点为零且不附加版本断言。
  auto req = new ObjectWriteRequest<I>(
          image_ctx, object_no, 0, std::move(bl), io_context, 0, 0,
          std::nullopt, {}, on_finish);
  // 没有可继承范围时不提交请求，调用方可以自行继续或提前结束。
  if (!req->has_parent()) {
    // 释放未发送的请求，不调用传入的完成通知。
    delete req;
    return false;
  }

  // 提交后由对象写路径负责完成回调。
  req->send();
  // 真只表示已启动，是否成功仍取决于异步结果。
  return true;
}

// 将镜像区域范围映射成对象段，并保留其在原请求缓冲区中的位置。
template <typename I>
void area_to_object_extents(I* image_ctx, uint64_t offset, uint64_t length,
                            ImageArea area, uint64_t buffer_offset,
                            striper::LightweightObjectExtents* object_extents) {
  // 先还原包含加密头的原始位置，条带布局以此为基准。
  offset = area_to_raw_offset(*image_ctx, offset, area);
  // 按布局拆分对象号和对象内范围，截断参数传零，缓冲区位置从指定偏移开始。
  Striper::file_to_extents(image_ctx->cct, &image_ctx->layout, offset, length,
                           0, buffer_offset, object_extents);
}

// 按布局逆向展开指定对象的区间，再把原始偏移还原成区域内坐标。
template <typename I>
std::pair<Extents, ImageArea> object_to_area_extents(
    I* image_ctx, uint64_t object_no, const Extents& object_extents) {
  Extents extents;
  // 逐段追加逆映射结果，一个对象的多条条带可落在不连续的镜像位置。
  for (auto [off, len] : object_extents) {
    // 对象号和对象内字节范围共同决定各条带在镜像中的位置。
    Striper::extent_to_file(image_ctx->cct, &image_ctx->layout, object_no, off,
                            len, extents);
  }

  // 没有输入段时默认返回数据区和空列表。
  auto area = ImageArea::DATA;
  // 数据区起点也是加密头的右开边界。
  uint64_t data_offset = image_ctx->get_data_offset();
  // 分别记录是否见过两类起点，便于检查单一区域前提。
  bool saw_data = false;
  bool saw_crypto_header = false;
  // 逐个改写起点，逆映射出的字节长度保持不变。
  for (auto& [off, _] : extents) {
    // 恰在边界的字节属于数据区，减去头部占用后从零计数。
    if (off >= data_offset) {
      off -= data_offset;
      saw_data = true;
    } else {
      // 加密头本身从原始偏移零开始，无须平移。
      saw_crypto_header = true;
    }
  }
  // 出现头部起点时必须能用一个区域标签描述全部结果。
  if (saw_crypto_header) {
    // 这里只校验各段起点未混属两区，不负责切分跨界的单段。
    ceph_assert(!saw_data);
    area = ImageArea::CRYPTO_HEADER;
  }

  // 转交转换后的列表，调用方须配合返回的区域解释偏移。
  return {std::move(extents), area};
}

// 根据区域选择偏移换算规则，供条带拆分前统一坐标。
template <typename I>
uint64_t area_to_raw_offset(const I& image_ctx, uint64_t offset,
                            ImageArea area) {
  switch (area) {
  // 数据区相对偏移加上头部占用，未加密时加数为零。
  case ImageArea::DATA:
    return offset + image_ctx.get_data_offset();
  // 加密头直接使用原始坐标，要求镜像确实预留了头部。
  case ImageArea::CRYPTO_HEADER:
    // direct mapping
    ceph_assert(image_ctx.get_data_offset() != 0);
    return offset;
  // 未知区域无法解释偏移，按内部不变量被破坏处理。
  default:
    ceph_abort();
  }
}

// 从原始位置恢复区域及其相对偏移，父重叠边界也沿用此换算。
template <typename I>
std::pair<uint64_t, ImageArea> raw_to_area_offset(const I& image_ctx,
                                                  uint64_t offset) {
  // 读取数据区起始字节，零表示没有前置头部。
  uint64_t data_offset = image_ctx.get_data_offset();
  // 边界本身对应数据区零偏移。
  if (offset >= data_offset) {
    return {offset - data_offset, ImageArea::DATA};
  }
  // 更小的位置属于加密头，保留原偏移。
  return {offset, ImageArea::CRYPTO_HEADER};
}

} // namespace util
} // namespace io
} // namespace librbd

// 为生产镜像上下文生成父读、裁剪、复制和坐标转换的模板实现。
template void librbd::io::util::read_parent(
    librbd::ImageCtx *image_ctx, uint64_t object_no, ReadExtents* extents,
    librados::snap_t snap_id, const ZTracer::Trace &trace, Context* on_finish);
template int librbd::io::util::clip_request(
    librbd::ImageCtx* image_ctx, Extents* image_extents, ImageArea area);
template bool librbd::io::util::trigger_copyup(
        librbd::ImageCtx *image_ctx, uint64_t object_no, IOContext io_context,
        Context* on_finish);
template void librbd::io::util::area_to_object_extents(
    librbd::ImageCtx* image_ctx, uint64_t offset, uint64_t length,
    ImageArea area, uint64_t buffer_offset,
    striper::LightweightObjectExtents* object_extents);
template auto librbd::io::util::object_to_area_extents(
    librbd::ImageCtx* image_ctx, uint64_t object_no, const Extents& extents)
    -> std::pair<Extents, ImageArea>;
template uint64_t librbd::io::util::area_to_raw_offset(
    const librbd::ImageCtx& image_ctx, uint64_t offset, ImageArea area);
template auto librbd::io::util::raw_to_area_offset(
    const librbd::ImageCtx& image_ctx, uint64_t offset)
    -> std::pair<uint64_t, ImageArea>;
