// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "librbd/io/ReadResult.h"
#include "include/buffer.h"
#include "common/dout.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/Utils.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::io::ReadResult: " << this \
                           << " " << __func__ << ": "

namespace librbd {
namespace io {

// 根据目标类型保存拆分前的镜像范围信息。
struct ReadResult::SetImageExtentsVisitor {
  // 各段按请求顺序排列，起点不必在镜像上连续。
  Extents image_extents;

  // 复制范围供本轮访问使用。
  explicit SetImageExtentsVisitor(const Extents& image_extents)
    : image_extents(image_extents) {
  }

  // 连续缓冲区只保留实际要输出的长度。
  void operator()(Linear &linear) const {
    // 将每段字节数相加，忽略段间距离。
    uint64_t length = util::get_extents_length(image_extents);

    // 请求长度不得超出调用者提供的容量。
    ceph_assert(length <= linear.buf_len);
    // 末端经过裁剪时避免覆盖剩余空间。
    linear.buf_len = length;
  }

  // 稀疏输出需要逐段还原镜像偏移。
  void operator()(SparseBufferlist &sbl) const {
    // 保留每段起点，单有总长度无法还原不连续的请求。
    sbl.image_extents = image_extents;
  }

  // 子对象只从父镜像读取重叠部分。
  void operator()(ChildObject &child_object) const {
    // 记录含空洞的逻辑重叠量，供回填时校验。
    child_object.overlap_bytes = util::get_extents_length(image_extents);
  }

  // 其余目标可直接消费条带结果，无需保留范围。
  template <typename T>
  void operator()(T &t) const {
  }
};

// 所有子读成功收齐后，按输出类型消费条带结果。
struct ReadResult::AssembleResultVisitor {
  // 将镜像日志上下文传给条带组装器。
  CephContext *cct;
  // 引用当前请求已收集的片段，组装会消耗它们。
  Striper::StripedReadResult &destriper;

  // 访问期间共用原组装器，避免复制片段集合。
  AssembleResultVisitor(CephContext *cct, Striper::StripedReadResult &destriper)
    : cct(cct), destriper(destriper) {
  }

  // 没有输出目标时无需复制数据。
  void operator()(std::monostate &empty) const {
    ldout(cct, 20) << "dropping read result" << dendl;
  }

  // 线性输出直接按逻辑位置写入目标地址。
  void operator()(Linear &linear) const {
    ldout(cct, 20) << "copying resulting bytes to "
                   << reinterpret_cast<void*>(linear.buf) << dendl;
    // 组装器按实际请求长度复制，并将片段缺少的字节补零。
    destriper.assemble_result(cct, linear.buf, linear.buf_len);
  }

  // 分散输出先还原完整字节流再按描述符切分。
  void operator()(Vector &vector) const {
    bufferlist bl;
    // 启用尾部补零，使末尾空洞也占据输出位置。
    destriper.assemble_result(cct, bl, true);

    ldout(cct, 20) << "copying resulting " << bl.length() << " bytes to iovec "
                   << reinterpret_cast<const void*>(vector.iov) << dendl;

    // 一个迭代器跨段推进，避免每段从头读取。
    bufferlist::iterator it = bl.begin();
    size_t length = bl.length();
    size_t offset = 0;
    int idx = 0;
    // 遇到结果耗尽或数组末尾即停止。
    for (; offset < length && idx < vector.iov_count; idx++) {
      // 最后一段只复制尚未输出的字节。
      size_t len = std::min(vector.iov[idx].iov_len, length - offset);
      // 复制操作同步推进源迭代器。
      it.copy(len, static_cast<char *>(vector.iov[idx].iov_base));
      // 累加实际复制量，零长段也会前进到下一描述符。
      offset += len;
    }
    // 描述符耗尽时必须已经容纳整个结果。
    ceph_assert(offset == bl.length());
  }

  // 普通字节链按完整逻辑长度输出。
  void operator()(Bufferlist &bufferlist) const {
    // 清掉目标原有内容，避免新结果追加到旧数据之后。
    bufferlist.bl->clear();
    // 取出已排序的片段并补齐中间和末端空洞。
    destriper.assemble_result(cct, *bufferlist.bl, true);

    ldout(cct, 20) << "moved resulting " << bufferlist.bl->length() << " "
                   << "bytes to bl " << reinterpret_cast<void*>(bufferlist.bl)
                   << dendl;
  }

  // 稀疏输出仅为有数据的片段生成镜像映射。
  void operator()(SparseBufferlist &sparse_bufferlist) const {
    // 先清空旧载荷，再接收紧密排列的数据。
    sparse_bufferlist.bl->clear();

    ExtentMap buffer_extent_map;
    // 返回值包括空洞，映射只包含实际返回数据的位置和长度。
    auto buffer_extents_length = destriper.assemble_result(
      cct, &buffer_extent_map, sparse_bufferlist.bl);

    ldout(cct, 20) << "buffer_extent_map=" << buffer_extent_map << dendl;

    // 重建外部映射，避免残留上次读取的区间。
    sparse_bufferlist.extent_map->clear();
    // 以有效片段数预留空间。
    sparse_bufferlist.extent_map->reserve(buffer_extent_map.size());

    // buffer_extent_map is logically addressed by buffer extents not
    // image or object extents. Translate buffer offsets (always 0-based)
    // into image offsets since the buffer is tied to an image read.
    // 从零起累计已遍历的逻辑长度，不能用紧密排列的数据长度替代。
    uint64_t buffer_offset = 0;
    auto bem_it = buffer_extent_map.begin();
    // 依次确定每个镜像区间在逻辑缓冲区占据的窗口。
    for (auto [image_offset, image_length] : sparse_bufferlist.image_extents) {
      bool found_buffer_extent = false;
      // 同一游标跨窗口推进，每个有效片段只消费一次。
      while (bem_it != buffer_extent_map.end()) {
        auto [buffer_extent_offset, buffer_extent_length] = *bem_it;

        // 片段起点达到窗口末端时留给后续区间。
        if (buffer_offset + image_length <= buffer_extent_offset) {
          // no more buffer extents for the current image extent,
          // current buffer extent belongs to the next image extent
          break;
        }

        // current buffer extent should be within the current image extent
        // 当前片段必须完整落在窗口内，不能跨两个镜像范围换算。
        ceph_assert(buffer_offset <= buffer_extent_offset &&
                    buffer_offset + image_length >=
                      buffer_extent_offset + buffer_extent_length);
        found_buffer_extent = true;

        // 先求片段相对窗口的位移，再加上当前镜像起点。
        auto image_extent_offset =
          image_offset + (buffer_extent_offset - buffer_offset);
        ldout(cct, 20) << "mapping buffer extent " << buffer_extent_offset
                       << "~" << buffer_extent_length << " to image extent "
                       << image_extent_offset << "~" << buffer_extent_length
                       << " for " << image_offset << "~" << image_length
                       << dendl;
        // 只输出有效片段，长度沿用条带组装器的记录。
        sparse_bufferlist.extent_map->emplace_back(
          image_extent_offset, buffer_extent_length);
        // 已完成换算，移向下一段有效数据。
        ++bem_it;
      }

      // skip any image extent that is not included in the results
      // 全为空洞的窗口不产生映射项。
      if (!found_buffer_extent) {
        ldout(cct, 20) << "no buffer extents for image extent "
                       << image_offset << "~" << image_length << dendl;
      }

      // 即使没有数据也按整个请求区间推进逻辑位置。
      buffer_offset += image_length;
    }
    // 所有窗口应恰好覆盖组装器记录的逻辑长度。
    ceph_assert(buffer_offset == buffer_extents_length);
    // 不允许剩下无法定位到镜像的片段。
    ceph_assert(bem_it == buffer_extent_map.end());

    ldout(cct, 20) << "moved resulting " << *sparse_bufferlist.extent_map
                   << " extents of total " << sparse_bufferlist.bl->length()
                   << " bytes to bl "
                   << reinterpret_cast<void*>(sparse_bufferlist.bl) << dendl;
  }

  // 将父镜像返回的稀疏数据分配给原来的子对象区间。
  void operator()(ChildObject &child_object) const {
    bufferlist bl;
    ExtentMap buffer_extent_map;
    // 同时取得紧密数据、逻辑位置和父读覆盖长度。
    uint64_t buffer_extents_length = destriper.assemble_result(
      cct, &buffer_extent_map, &bl);

    ldout(cct, 20) << "buffer_extent_map=" << buffer_extent_map << dendl;

    // buffer_extent_map is logically addressed by buffer extents not
    // image or object extents. Translate buffer offsets (always 0-based)
    // into object offsets since the buffer is tied to an object read
    // (in child image, see read_parent()).
    // 用子对象请求各段的累计长度定位父读数据。
    uint64_t child_buffer_offset = 0;
    auto bem_it = buffer_extent_map.begin();
    // 按原对象范围顺序逐段接收结果。
    for (auto& read_extent : *child_object.read_extents) {
      // 清除子对象原有的数据和映射，避免与父读混合。
      read_extent.bl.clear();
      read_extent.extent_map.clear();

      bool found_buffer_extent = false;
      // 持续取出属于当前子对象窗口的有效片段。
      while (bem_it != buffer_extent_map.end()) {
        auto [buffer_extent_offset, buffer_extent_length] = *bem_it;

        // 下一片段从窗口之外开始时保留游标。
        if (child_buffer_offset + read_extent.length <= buffer_extent_offset) {
          // no more buffer extents for the current object extent,
          // current buffer extent belongs to the next object extent
          break;
        }

        // current buffer extent should be within the current object extent
        // 换算前检查整个片段没有越过当前对象区间。
        ceph_assert(child_buffer_offset <= buffer_extent_offset &&
                    child_buffer_offset + read_extent.length >=
                      buffer_extent_offset + buffer_extent_length);
        found_buffer_extent = true;

        // 以子对象区间起点为基准恢复对象内字节偏移。
        uint64_t object_extent_offset =
          read_extent.offset + (buffer_extent_offset - child_buffer_offset);
        ldout(cct, 20) << "mapping buffer extent " << buffer_extent_offset
                       << "~" << buffer_extent_length << " to object extent "
                       << object_extent_offset << "~" << buffer_extent_length
                       << " for " << read_extent.offset << "~"
                       << read_extent.length << dendl;
        // 数据链没有空洞，每次从链首取走当前片段。
        bl.splice(0, buffer_extent_length, &read_extent.bl);
        // 将映射与刚取出的字节保持相同顺序。
        read_extent.extent_map.emplace_back(object_extent_offset,
                                            buffer_extent_length);
        // 同步推进有效片段游标。
        ++bem_it;
      }

      // skip any object extent that is not included in the results
      // 没有父数据的子对象区间保持为空。
      if (!found_buffer_extent) {
        ldout(cct, 20) << "no buffer extents for object extent "
                       << read_extent.offset << "~" << read_extent.length
                       << dendl;
      }

      // 按子对象原请求长度推进，包含超出父重叠区的部分。
      child_buffer_offset += read_extent.length;
    }
    // 所有实际数据都应已移入子对象。
    ceph_assert(bl.length() == 0);
    // 父读可短于子对象请求，但不能超过其总范围。
    ceph_assert(child_buffer_offset >= buffer_extents_length);
    // 父读逻辑长度应等于裁剪时记下的重叠字节数。
    ceph_assert(child_object.overlap_bytes == buffer_extents_length);
    // 每个有效片段都必须有对应的子对象区间。
    ceph_assert(bem_it == buffer_extent_map.end());

    ldout(cct, 20) << "planted result in " << *child_object.read_extents
                   << dendl;
  }
};

// 为镜像级子读保存缓冲区起点与区间副本。
ReadResult::C_ImageReadRequest::C_ImageReadRequest(
    AioCompletion *aio_completion, uint64_t buffer_offset,
    const Extents& image_extents)
  : aio_completion(aio_completion), buffer_offset(buffer_offset),
    image_extents(image_extents) {
  // 总请求数已预设，此处只为异步回调持有完成对象引用。
  aio_completion->add_request();
}

// 将镜像级结果按本次子读的起点并入整笔读。
void ReadResult::C_ImageReadRequest::finish(int r) {
  CephContext *cct = aio_completion->ictx->cct;
  ldout(cct, 10) << "C_ImageReadRequest: r=" << r
                 << dendl;
  // 仅显式允许忽略缺失时才把镜像级缺失当作空洞。
  if (r >= 0 || (ignore_enoent && r == -ENOENT)) {
    striper::LightweightBufferExtents buffer_extents;
    size_t length = 0;
    // 将各镜像区间依次投影到连续的输出缓冲区。
    for (auto &image_extent : image_extents) {
      // 当前段从子读基址加已处理字节数处开始。
      buffer_extents.emplace_back(buffer_offset + length, image_extent.second);
      // 跨段累计逻辑长度，供下一段和最终计数使用。
      length += image_extent.second;
    }
    // 除允许的缺失外，返回数据必须覆盖全部请求。
    ceph_assert(r == -ENOENT || length == bl.length());

    // 与其他子读回调互斥，保护同一个条带片段集合。
    aio_completion->lock.lock();
    // 将数据所有权及目标位置交给组装器。
    aio_completion->read_result.m_destriper.add_partial_result(
      cct, std::move(bl), buffer_extents);
    // 完成计数可能触发最终组装，先释放片段锁。
    aio_completion->lock.unlock();
    // 以逻辑长度结算，包括允许忽略的缺失部分。
    r = length;
  }

  // 失败时跳过插入，仍提交错误并归还完成引用。
  aio_completion->complete_request(r);
}

// 接管对象区间，使对象层可在异步期间直接填入结果。
ReadResult::C_ObjectReadRequest::C_ObjectReadRequest(
    AioCompletion *aio_completion, ReadExtents&& extents)
  : aio_completion(aio_completion), extents(std::move(extents)) {
  // 为这个已计数的对象子请求持有一次引用。
  aio_completion->add_request();
}

// 将各段的对象坐标和稀疏映射还原到镜像读缓冲区。
void ReadResult::C_ObjectReadRequest::finish(int r) {
  CephContext *cct = aio_completion->ictx->cct;
  ldout(cct, 10) << "C_ObjectReadRequest: r=" << r
                 << dendl;

  // 对象最终仍缺失时按空洞接收，无需上层重试。
  if (r == -ENOENT) {
    r = 0;
  }
  // 其他负值不加入任何片段，留给总完成对象记录。
  if (r >= 0) {
    uint64_t object_len = 0;
    // 持锁覆盖该对象的全部插入，避免与并发对象回调交错修改集合。
    aio_completion->lock.lock();
    // 每段携带自己的对象起点和目标缓冲区位置。
    for (auto& extent: extents) {
      ldout(cct, 10) << " got " << extent.extent_map
                     << " for " << extent.buffer_extents
                     << " bl " << extent.bl.length() << dendl;

      // 结合对象内稀疏映射和条带位置插入数据及空洞。
      aio_completion->read_result.m_destriper.add_partial_sparse_result(
              cct, std::move(extent.bl), extent.extent_map, extent.offset,
              extent.buffer_extents);

      // 按请求长度累加，实际载荷可能因空洞而更短。
      object_len += extent.length;
    }
    // 先解锁，再允许最后一个子请求触发收尾。
    aio_completion->lock.unlock();
    // 用本对象的逻辑字节数替换底层状态。
    r = object_len;
  }

  // 最后一个子请求会触发汇总，已有错误时跳过成功组装。
  aio_completion->complete_request(r);
}

// 保存缓存合并读所用的原始区间和下游回调。
ReadResult::C_ObjectReadMergedExtents::C_ObjectReadMergedExtents(
        CephContext* cct, ReadExtents* extents, Context* on_finish)
        : cct(cct), extents(extents), on_finish(on_finish) {
}

// 校验缓存返回的总量并将字节流拆回原区间。
void ReadResult::C_ObjectReadMergedExtents::finish(int r) {
  // 下层失败时不再拆分，直接传递错误。
  if (r >= 0) {
    // 按缓存构造合并读时使用的顺序消费数据。
    for (auto& extent: *extents) {
      // 剩余数据不足一段时停止，之前拆出的段不会回滚。
      if (bl.length() < extent.length) {
        lderr(cct) << "Merged extents length is less than expected" << dendl;
        // 将长度不匹配报告为输入输出错误。
        r = -EIO;
        break;
      }
      // 从链首移走该段字节，下一段继续从新的链首取。
      bl.splice(0, extent.length, &extent.bl);
    }
    // 处理完所有区间后多出字节同样属于长度错误。
    if (bl.length() != 0) {
      lderr(cct) << "Merged extents length is greater than expected" << dendl;
      r = -EIO;
    }
  }
  // 成功和失败都只完成一次原回调。
  on_finish->complete(r);
}

// 连续读绑定可写地址和容量。
ReadResult::ReadResult(char *buf, size_t buf_len)
  : m_buffer(Linear(buf, buf_len)) {
}

// 向量读保留描述符数组及其元素数。
ReadResult::ReadResult(const struct iovec *iov, int iov_count)
  : m_buffer(Vector(iov, iov_count)) {
}

// 普通链式结果要求组装时填满逻辑空洞。
ReadResult::ReadResult(ceph::bufferlist *bl)
  : m_buffer(Bufferlist(bl)) {
}

// 稀疏读绑定成对返回的位置表和数据链。
ReadResult::ReadResult(Extents* extent_map, ceph::bufferlist* bl)
  : m_buffer(SparseBufferlist(extent_map, bl)) {
}

// 父读借用子对象的区间容器作为输出。
ReadResult::ReadResult(ReadExtents* read_extents)
  : m_buffer(ChildObject(read_extents)) {
}

// 在对象请求发出前按目标形式记录实际范围。
void ReadResult::set_image_extents(const Extents& image_extents) {
  std::visit(SetImageExtentsVisitor(image_extents), m_buffer);
}

// 在总读成功收尾时选择对应的组装规则。
void ReadResult::assemble_result(CephContext *cct) {
  std::visit(AssembleResultVisitor(cct, m_destriper), m_buffer);
}

} // namespace io
} // namespace librbd

