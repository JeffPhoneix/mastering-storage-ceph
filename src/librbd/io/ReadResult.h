// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_READ_RESULT_H
#define CEPH_LIBRBD_IO_READ_RESULT_H

#include "include/common_fwd.h"
#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/Context.h"
#include "librbd/io/Types.h"
#include "osdc/Striper.h"
#include <sys/uio.h>
#include <variant>


namespace librbd {

struct ImageCtx;

namespace io {

struct AioCompletion;
template <typename> struct ObjectReadRequest;

// 汇集乱序到达的读片段，按调用方选定的缓冲区形式交付。
class ReadResult {
public:
  // 接收按镜像范围返回的一段连续数据。
  struct C_ImageReadRequest : public Context {
    // 持有整笔异步读的完成引用，结束时归还。
    AioCompletion *aio_completion;
    // 首段在整个输出缓冲区中的字节起点。
    uint64_t buffer_offset = 0;
    // 保存本次子读的镜像区间及其排列顺序。
    Extents image_extents;
    // 下层将各区间的数据依次放入此链。
    bufferlist bl;
    // 默认传播缺失错误，显式开启后才按空洞接收。
    bool ignore_enoent = false;

    // 记录子读在总结果中的落点并取得完成引用。
    C_ImageReadRequest(AioCompletion *aio_completion,
                       uint64_t buffer_offset,
                       const Extents& image_extents);

    // 将镜像片段插入公共结果后结算一个子请求。
    void finish(int r) override;
  };

  // 接收一个对象上的读区间及其稀疏数据。
  struct C_ObjectReadRequest : public Context {
    // 多个对象回调共享同一完成对象和组装锁。
    AioCompletion *aio_completion;
    // 回调持有范围容器，供对象分派层回填数据和映射。
    ReadExtents extents;

    // 接管对象范围，保留拆条带时确定的输出位置。
    C_ObjectReadRequest(AioCompletion *aio_completion, ReadExtents&& extents);

    // 把对象缺失视为空洞，按逻辑长度报告成功字节数。
    void finish(int r) override;
  };

  // 将对象缓存一次返回的连续数据拆还给多个读区间。
  struct C_ObjectReadMergedExtents : public Context {
      // 借用日志上下文报告合并长度异常。
      CephContext* cct;
      // 指向原请求的区间表，按原顺序回填。
      ReadExtents* extents;
      // 拆分结束后向原对象调度回调传递状态。
      Context *on_finish;
      // 暂存缓存按区间顺序拼接的字节流。
      bufferlist bl;

      // 保存外部区间表及其完成链，等待缓存返回。
      C_ObjectReadMergedExtents(CephContext* cct, ReadExtents* extents,
                                Context* on_finish);

      // 短读或多出数据均以输入输出错误结束。
      void finish(int r) override;
  };

  // 默认目标丢弃读出的数据。
  ReadResult() = default;
  // 调用者提供连续可写空间及字节容量。
  ReadResult(char *buf, size_t buf_len);
  // 按数组顺序填充指定数量的分散缓冲区。
  ReadResult(const struct iovec *iov, int iov_count);
  // 返回含空洞补零的完整字节链。
  ReadResult(ceph::bufferlist *bl);
  // 仅返回实际数据并另列镜像中的有效区间。
  ReadResult(Extents* extent_map, ceph::bufferlist* bl);
  // 父镜像读可直接将结果写回子对象的读区间表。
  ReadResult(ReadExtents* read_extents);

  // 按实际读取的镜像范围确定长度和坐标转换依据。
  void set_image_extents(const Extents& image_extents);

  // 成功汇总后按目标类型输出一次。
  void assemble_result(CephContext *cct);

private:
  // 连续输出需要同时知道起始地址和可写长度。
  struct Linear {
    // 借用的目标地址需保持有效到异步组装结束。
    char *buf;
    // 初值为容量，设置镜像范围后缩为实际逻辑字节数。
    size_t buf_len;

    // 保存地址和容量，暂不写入数据。
    Linear(char *buf, size_t buf_len) : buf(buf), buf_len(buf_len) {
    }
  };

  // 分散输出由调用者提供一组顺序排列的缓冲区。
  struct Vector {
    // 描述符只读，各段指向的内容可写。
    const struct iovec *iov;
    // 数组元素个数限定可访问的描述符范围。
    int iov_count;

    // 记录数组视图，组装时再逐段计算复制量。
    Vector(const struct iovec *iov, int iov_count)
      : iov(iov), iov_count(iov_count) {
    }
  };

  // 普通字节链保留请求的完整逻辑长度。
  struct Bufferlist {
    // 指向组装前需要清空的外部结果链。
    ceph::bufferlist *bl;

    // 绑定调用者提供的结果对象。
    Bufferlist(ceph::bufferlist *bl) : bl(bl) {
    }
  };

  // 稀疏输出将数据和镜像位置分开返回。
  struct SparseBufferlist {
    // 输出每个有数据区间的镜像字节偏移和长度。
    Extents *extent_map;
    // 按映射次序紧密存放有效数据，省略空洞。
    ceph::bufferlist *bl;

    // 原始请求顺序用于把缓冲区位置换回镜像位置。
    Extents image_extents;

    // 同时绑定映射和数据两个输出目标。
    SparseBufferlist(Extents* extent_map, ceph::bufferlist* bl)
      : extent_map(extent_map), bl(bl) {
    }
  };

  // 子对象读回退到父镜像时仍需保留子对象坐标。
  struct ChildObject {
    // 指向等待接收父数据的子对象区间。
    ReadExtents* read_extents;
    // 裁剪后向父镜像请求的逻辑字节总数，含空洞。
    uint64_t overlap_bytes = 0;

    // 记住原读区间，稍后依据父子重叠量拆回。
    ChildObject(ReadExtents* read_extents)
      : read_extents(read_extents) {
    }
  };

  // 每次读只使用一种输出形式，空状态也可接收完成通知。
  typedef std::variant<std::monostate,
		       Linear,
		       Vector,
		       Bufferlist,
		       SparseBufferlist,
		       ChildObject> Buffer;
  // 按输出类型准备范围和长度。
  struct SetImageExtentsVisitor;
  // 将共享的条带结果转成选定的输出格式。
  struct AssembleResultVisitor;

  // 保存目标描述，外部缓冲区由调用方维持有效。
  Buffer m_buffer;
  // 按缓冲区偏移收集片段，消除对象回调到达顺序的影响。
  Striper::StripedReadResult m_destriper;

};

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_READ_RESULT_H

