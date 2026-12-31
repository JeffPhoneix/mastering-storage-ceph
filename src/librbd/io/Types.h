// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_TYPES_H
#define CEPH_LIBRBD_IO_TYPES_H

#include "include/int_types.h"
#include "include/rados/rados_types.hpp"
#include "common/interval_map.h"
#include "osdc/StriperTypes.h"
#include <iosfwd>
#include <map>
#include <vector>

struct Context;

namespace librbd {
namespace io {

// 异步完成对象记录操作种类，供启动、结果组装和统计路径区分请求。
typedef enum {
  // 尚未指定操作类型的初始状态。
  AIO_TYPE_NONE = 0,
  // 无需专用读写结果处理的通用异步操作。
  AIO_TYPE_GENERIC,
  // 跟踪镜像打开流程的最终结果。
  AIO_TYPE_OPEN,
  // 跟踪镜像关闭流程的最终结果。
  AIO_TYPE_CLOSE,
  // 读完成时需要按缓冲区映射组装各对象结果。
  AIO_TYPE_READ,
  // 普通写以各对象子请求的完成为汇总依据。
  AIO_TYPE_WRITE,
  // 丢弃指定范围，区别于提交数据的普通写。
  AIO_TYPE_DISCARD,
  // 等待冲刷请求完成，不承载读结果。
  AIO_TYPE_FLUSH,
  // 重复写入给定模式，即使部分对象需展开成普通写也保留镜像操作类型。
  AIO_TYPE_WRITESAME,
  // 把比较条件和替换数据作为同一次镜像操作跟踪。
  AIO_TYPE_COMPARE_AND_WRITE,
} aio_type_t;

// 标明冲刷的发起路径，供刷新、写回等层避免递归等待。
enum FlushSource {
  // 用户接口显式要求冲刷。
  FLUSH_SOURCE_USER,
  // 镜像内部操作发起的常规冲刷。
  FLUSH_SOURCE_INTERNAL,
  // 关闭期间发起，刷新层直接放行。
  FLUSH_SOURCE_SHUTDOWN,
  // 独占锁流程为协调在途操作发起的冲刷。
  FLUSH_SOURCE_EXCLUSIVE_LOCK,
  // 独占锁流程显式要求跳过镜像刷新。
  FLUSH_SOURCE_EXCLUSIVE_LOCK_SKIP_REFRESH,
  // 刷新流程自身发起，不能再触发同一刷新。
  FLUSH_SOURCE_REFRESH,
  // 写回缓存向下冲刷时使用，镜像请求对其单独安排等待。
  FLUSH_SOURCE_WRITEBACK,
  // 阻塞新写后为排空已有写操作发起。
  FLUSH_SOURCE_WRITE_BLOCK,
};

// 按读写方向指定分派限制的适用范围。
enum Direction {
  // 仅针对读路径。
  DIRECTION_READ,
  // 仅针对写路径。
  DIRECTION_WRITE,
  // 读写两个方向同时适用。
  DIRECTION_BOTH
};

// 分派层接管请求后用此状态告诉回调下一步，和操作返回码分开传递。
enum DispatchResult {
  // 进入一层前的占位值，不能直接作为正常完成状态。
  DISPATCH_RESULT_INVALID,
  // 镜像请求回退一层后重进当前层，对象分派回调不接受此值。
  DISPATCH_RESULT_RESTART,
  // 成功回调从当前层之后续发，负结果走失败收尾。
  DISPATCH_RESULT_CONTINUE,
  // 回调到达时结束本次分派，设置此值本身不代表操作已完成。
  DISPATCH_RESULT_COMPLETE
};

// 镜像分派按枚举递增查找已注册的下一层，起点本身不执行。
enum ImageDispatchLayer {
  // 尚未经过任何镜像层的游标。
  IMAGE_DISPATCH_LAYER_NONE = 0,
  // 外部请求从链首开始，包含排队和限速。
  IMAGE_DISPATCH_LAYER_API_START = IMAGE_DISPATCH_LAYER_NONE,
  // 在进入其他镜像处理层前安排请求执行。
  IMAGE_DISPATCH_LAYER_QUEUE,
  // 按操作数和字节数限制镜像请求速率。
  IMAGE_DISPATCH_LAYER_QOS,
  // 检查当前请求所需的独占锁状态。
  IMAGE_DISPATCH_LAYER_EXCLUSIVE_LOCK,
  // 检查是否要刷新镜像元数据。
  IMAGE_DISPATCH_LAYER_REFRESH,
  // 内部请求以刷新层为游标，跳过该层及之前的步骤。
  IMAGE_DISPATCH_LAYER_INTERNAL_START = IMAGE_DISPATCH_LAYER_REFRESH,
  // 处理迁移期间的镜像访问。
  IMAGE_DISPATCH_LAYER_MIGRATION,
  // 镜像级日志处理位于阻写层之前。
  IMAGE_DISPATCH_LAYER_JOURNAL,
  // 需要暂停写入时在此拦住新写。
  IMAGE_DISPATCH_LAYER_WRITE_BLOCK,
  // 镜像级写回缓存可以在拆分到对象前接管请求。
  IMAGE_DISPATCH_LAYER_WRITEBACK_CACHE,
  // 核心层将请求交给 ImageRequest 按条带映射到对象。
  IMAGE_DISPATCH_LAYER_CORE,
  // 标记镜像分派层编号的上界。
  IMAGE_DISPATCH_LAYER_LAST
};

// 镜像请求共享这些状态位，限速回调分别标记已满足或无需等待的配额。
enum {
  // 读写共用的每秒操作数配额。
  IMAGE_DISPATCH_FLAG_QOS_IOPS_THROTTLE       = 1 << 0,
  // 读写共用的每秒字节数配额。
  IMAGE_DISPATCH_FLAG_QOS_BPS_THROTTLE        = 1 << 1,
  // 只对读请求计操作次数。
  IMAGE_DISPATCH_FLAG_QOS_READ_IOPS_THROTTLE  = 1 << 2,
  // 只对写方向计操作次数。
  IMAGE_DISPATCH_FLAG_QOS_WRITE_IOPS_THROTTLE = 1 << 3,
  // 只对读请求按字节计量。
  IMAGE_DISPATCH_FLAG_QOS_READ_BPS_THROTTLE   = 1 << 4,
  // 只对写方向按字节计量。
  IMAGE_DISPATCH_FLAG_QOS_WRITE_BPS_THROTTLE  = 1 << 5,
  // 命中此掩码的限速项按区间总字节数申请令牌。
  IMAGE_DISPATCH_FLAG_QOS_BPS_MASK            = (
    IMAGE_DISPATCH_FLAG_QOS_BPS_THROTTLE |
    IMAGE_DISPATCH_FLAG_QOS_READ_BPS_THROTTLE |
    IMAGE_DISPATCH_FLAG_QOS_WRITE_BPS_THROTTLE),
  // 操作数类限速按每次请求一个令牌计算。
  IMAGE_DISPATCH_FLAG_QOS_IOPS_MASK           = (
    IMAGE_DISPATCH_FLAG_QOS_IOPS_THROTTLE |
    IMAGE_DISPATCH_FLAG_QOS_READ_IOPS_THROTTLE |
    IMAGE_DISPATCH_FLAG_QOS_WRITE_IOPS_THROTTLE),
  // 写方向不消耗这两项读配额。
  IMAGE_DISPATCH_FLAG_QOS_READ_MASK           = (
    IMAGE_DISPATCH_FLAG_QOS_READ_IOPS_THROTTLE |
    IMAGE_DISPATCH_FLAG_QOS_READ_BPS_THROTTLE),
  // 读方向不消耗这两项写配额。
  IMAGE_DISPATCH_FLAG_QOS_WRITE_MASK          = (
    IMAGE_DISPATCH_FLAG_QOS_WRITE_IOPS_THROTTLE |
    IMAGE_DISPATCH_FLAG_QOS_WRITE_BPS_THROTTLE),
  // 六项均就绪才可解除限速等待，比较时排除非限速位。
  IMAGE_DISPATCH_FLAG_QOS_MASK                = (
    IMAGE_DISPATCH_FLAG_QOS_BPS_MASK |
    IMAGE_DISPATCH_FLAG_QOS_IOPS_MASK),

  // TODO: pass area through ImageDispatchInterface and remove
  // this flag
  // 在分派接口中标识偏移相对于加密头区域。
  IMAGE_DISPATCH_FLAG_CRYPTO_HEADER           = 1 << 6
};

// 操作位可组合为限速排除集合，与请求的配额就绪位分开使用。
enum {
  // 空集合表示未指定要排除的操作。
  RBD_IO_OPERATIONS_DEFAULT             = 0,
  // 选中镜像读。
  RBD_IO_OPERATION_READ                 = 1 << 0,
  // 选中普通镜像写。
  RBD_IO_OPERATION_WRITE                = 1 << 1,
  // 单独选择丢弃，虽按写方向计量也有自己的排除位。
  RBD_IO_OPERATION_DISCARD              = 1 << 2,
  // 单独选择重复模式写。
  RBD_IO_OPERATION_WRITE_SAME           = 1 << 3,
  // 单独选择比较写。
  RBD_IO_OPERATION_COMPARE_AND_WRITE    = 1 << 4,
  // 覆盖上述五种数据操作，冲刷不在该集合内。
  RBD_IO_OPERATIONS_ALL                 = (
    RBD_IO_OPERATION_READ |
    RBD_IO_OPERATION_WRITE |
    RBD_IO_OPERATION_DISCARD |
    RBD_IO_OPERATION_WRITE_SAME |
    RBD_IO_OPERATION_COMPARE_AND_WRITE)
};

// 对象分派按此顺序查找已注册层，缓存回写和合并续发可指定不同起点。
enum ObjectDispatchLayer {
  // 从镜像拆出的新对象请求通常从链首开始。
  OBJECT_DISPATCH_LAYER_NONE = 0,
  // 对象缓存可接管访问，回写以此为游标绕开自身。
  OBJECT_DISPATCH_LAYER_CACHE,
  // 在对象数据进入更低层之前执行加解密相关处理。
  OBJECT_DISPATCH_LAYER_CRYPTO,
  // 按日志事件和分派位决定等待或主动冲刷日志。
  OBJECT_DISPATCH_LAYER_JOURNAL,
  // 在调度之前为父镜像数据提供缓存路径。
  OBJECT_DISPATCH_LAYER_PARENT_CACHE,
  // 简单调度器在此合并写，新合并段从此层之后续发。
  OBJECT_DISPATCH_LAYER_SCHEDULER,
  // 核心对象层创建具体的对象读写请求。
  OBJECT_DISPATCH_LAYER_CORE,
  // 标记对象分派层编号的上界。
  OBJECT_DISPATCH_LAYER_LAST
};

// 读标志分别限制对象缺失时的回退和镜像边界裁剪。
enum {
  // 对象缺失时直接返回缺失结果，不继续向父镜像读取。
  READ_FLAG_DISABLE_READ_FROM_PARENT            = 1UL << 0,
  // 让镜像分派预处理跳过读区间裁剪。
  READ_FLAG_DISABLE_CLIPPING                    = 1UL << 1,
};

// 对象写条件由底层逐笔检查。
enum {
  // 要求独占创建，简单调度器不能把它并入普通写。
  OBJECT_WRITE_FLAG_CREATE_EXCLUSIVE            = 1UL << 0
};

// 丢弃时分别控制克隆对象的删除和对象映射维护。
enum {
  // 禁止通过删除克隆对象来实现本次丢弃。
  OBJECT_DISCARD_FLAG_DISABLE_CLONE_REMOVE      = 1UL << 0,
  // 本次丢弃不更新对象映射。
  OBJECT_DISCARD_FLAG_DISABLE_OBJECT_MAP_UPDATE = 1UL << 1
};

// 随对象请求跨层传递的标志，缓存回写可同时设置两位。
enum {
  // 通知日志层主动冲刷相关事件。
  OBJECT_DISPATCH_FLAG_FLUSH                    = 1UL << 0,
  // 上层将对失败执行重试，日志层据此决定是否提交失败结果。
  OBJECT_DISPATCH_FLAG_WILL_RETRY_ON_ERROR      = 1UL << 1
};

// 快照差异查询可限制父链回退、差异粒度和清零区间输出。
enum {
  // 仅查询当前镜像，不递归列出父镜像差异。
  LIST_SNAPS_FLAG_DISABLE_LIST_FROM_PARENT      = 1UL << 0,
  // 将非空差异扩展到整个对象后，仍要与请求指定的对象范围取交集。
  LIST_SNAPS_FLAG_WHOLE_OBJECT                  = 1UL << 1,
  // 省略清零区间，父镜像差异查询会使用此选项。
  LIST_SNAPS_FLAG_IGNORE_ZEROED_EXTENTS         = 1UL << 2,
};

// 稀疏区间区分不存在、显式清零和有数据三种状态。
enum SparseExtentState {
  // 该范围不存在，需与主动清零区分。
  SPARSE_EXTENT_STATE_DNE,    /* does not exist */
  // 逻辑内容为零，无需保存等长的零缓冲区。
  SPARSE_EXTENT_STATE_ZEROED,
  // 该范围有实际数据，带缓冲区时字节数必须匹配。
  SPARSE_EXTENT_STATE_DATA
};

std::ostream& operator<<(std::ostream& os, SparseExtentState state);

// 仅描述一段稀疏范围的属性，起点由外层区间映射保存。
struct SparseExtent {
  // 状态决定相邻区间能否合并。
  SparseExtentState state;
  // 区间逻辑长度，单位为字节。
  uint64_t length;

  // 创建描述时同时固定状态和范围大小。
  SparseExtent(SparseExtentState state, uint64_t length)
    : state(state), length(length) {
  }

  // 只需判断内容类别时可直接取状态。
  operator SparseExtentState() const {
    return state;
  }

  // 比较描述时还要求逻辑长度一致。
  bool operator==(const SparseExtent& rhs) const {
    return state == rhs.state && length == rhs.length;
  }
};

std::ostream& operator<<(std::ostream& os, const SparseExtent& state);

// 给区间映射提供无载荷稀疏段的拆分、合并和长度规则。
struct SparseExtentSplitMerge {
  // 切片沿用原状态，只需改为子段长度，无须按偏移截取数据。
  SparseExtent split(uint64_t offset, uint64_t length,
                     const SparseExtent& se) const {
    return SparseExtent(se.state, length);
  }

  // 仅允许相同状态的相邻段消去边界。
  bool can_merge(const SparseExtent& left, const SparseExtent& right) const {
    return left.state == right.state;
  }

  // 已确认状态相同，以左段为基础累计右段长度。
  SparseExtent merge(SparseExtent&& left, SparseExtent&& right) const {
    SparseExtent se(left);
    se.length += right.length;
    return se;
  }

  // 提供映射计算区间末端所需的字节数。
  uint64_t length(const SparseExtent& se) const {
    return se.length;
  }
};

// 以起始字节为键保存稀疏差异，按状态合并相邻段。
typedef interval_map<uint64_t,
                     SparseExtent,
                     SparseExtentSplitMerge> SparseExtents;

// 列举快照差异时传递的快照编号序列。
typedef std::vector<uint64_t> SnapIds;

// 首项标识写入所属快照，次项指明应从哪个快照读取数据。
typedef std::pair<librados::snap_t, librados::snap_t> WriteReadSnapIds;
// 父镜像映射回来的初始差异使用独立的保留键。
extern const WriteReadSnapIds INITIAL_WRITE_READ_SNAP_IDS;

// 每对写入和读取快照编号对应一组稀疏区间。
typedef std::map<WriteReadSnapIds, SparseExtents> SnapshotDelta;

// 需要实际复制字节时，在稀疏描述上附带数据缓冲区。
struct SparseBufferlistExtent : public SparseExtent {
  // 保存数据段内容，空洞和清零段可无载荷。
  ceph::bufferlist bl;

  // 无缓冲区构造只允许表示无需实际数据的区间。
  SparseBufferlistExtent(SparseExtentState state, uint64_t length)
    : SparseExtent(state, length) {
    // 拒绝缺少载荷的数据段。
    ceph_assert(state != SPARSE_EXTENT_STATE_DATA);
  }
  // 接管调用方传入的缓冲区，同时保留逻辑长度。
  SparseBufferlistExtent(SparseExtentState state, uint64_t length,
                         ceph::bufferlist&& bl_)
    : SparseExtent(state, length), bl(std::move(bl_)) {
    // 数据段要求载荷长度精确匹配，其他状态允许只记逻辑范围。
    ceph_assert(state != SPARSE_EXTENT_STATE_DATA || length == bl.length());
  }

  // 除状态和长度外还要比较实际内容，缓冲区分块方式可不同。
  bool operator==(const SparseBufferlistExtent& rhs) const {
    return (state == rhs.state &&
            length == rhs.length &&
            bl.contents_equal(rhs.bl));
  }
};

// 区间映射改变边界时同步裁剪或拼接数据载荷。
struct SparseBufferlistExtentSplitMerge {
  // 切片偏移相对于原段起点，输出长度取所选子段的字节数。
  SparseBufferlistExtent split(uint64_t offset, uint64_t length,
                               const SparseBufferlistExtent& sbe) const {
    ceph::bufferlist bl;
    // 只有数据段需取出对应子串，其他状态保留空缓冲区。
    if (sbe.state == SPARSE_EXTENT_STATE_DATA) {
      bl.substr_of(sbe.bl, offset, length);
    }
    // 新段继承状态，并用构造检查核对载荷长度。
    return SparseBufferlistExtent(sbe.state, length, std::move(bl));
  }

  // 数据段不能跨过清零或缺失边界进行拼接。
  bool can_merge(const SparseBufferlistExtent& left,
                 const SparseBufferlistExtent& right) const {
    return left.state == right.state;
  }

  // 相邻段状态相同时按地址顺序合并，逻辑长度始终相加。
  SparseBufferlistExtent merge(SparseBufferlistExtent&& left,
                               SparseBufferlistExtent&& right) const {
    ceph::bufferlist bl;
    // 只有实际数据需要把两边的缓冲区依次转入结果。
    if (left.state == SPARSE_EXTENT_STATE_DATA) {
      bl.claim_append(left.bl);
      bl.claim_append(right.bl);
    }
    // 即便载荷为空也要保留两个区间覆盖的总字节数。
    return SparseBufferlistExtent(left.state, left.length + right.length,
                                  std::move(bl));
  }

  // 按逻辑长度计算范围，不能用空洞的缓冲区长度代替。
  uint64_t length(const SparseBufferlistExtent& sbe) const {
    return sbe.length;
  }
};

// 按字节起点存放可拆分和拼接的带数据稀疏段。
typedef interval_map<uint64_t,
                     SparseBufferlistExtent,
                     SparseBufferlistExtentSplitMerge> SparseBufferlist;
// 按快照编号分别保存复制到子对象时使用的稀疏内容。
typedef std::map<uint64_t, SparseBufferlist> SnapshotSparseBufferlist;

// 记录对象数据对应的请求缓冲区偏移和字节数。
using striper::LightweightBufferExtents;
// 单个对象段同时携带对象号、对象内范围和缓冲区映射。
using striper::LightweightObjectExtent;
// 一次镜像范围映射可产生多个对象段。
using striper::LightweightObjectExtents;

// 首项为字节偏移，次项为字节长度，坐标系由调用接口决定。
typedef std::pair<uint64_t,uint64_t> Extent;
// 保留区间排列顺序，允许表达不连续的请求。
typedef std::vector<Extent> Extents;

// 镜像逻辑偏移必须结合区域才能换算成布局中的原始偏移。
enum class ImageArea {
  // 用户数据从加密头之后的首字节开始计数。
  DATA,
  // 加密头偏移直接相对于原始镜像起点。
  CRYPTO_HEADER
};

std::ostream& operator<<(std::ostream& os, ImageArea area);

// 对象读共享的输入描述和结果槽，供完成路径按缓冲区位置重组。
struct ReadExtent {
    // 请求在对象内的起始字节，也用于解释稀疏返回位置。
    const uint64_t offset;
    // 请求的逻辑字节数，可能大于实际返回的数据量。
    const uint64_t length;
    // 各片段在上层目标缓冲区中的位置，读完成时据此还原顺序。
    const LightweightBufferExtents buffer_extents;
    // 下层填入的读数据，稀疏读取时可仅包含有效字节。
    ceph::bufferlist bl;
    // 记录有效数据对应的对象区间，供组装时识别空洞。
    Extents extent_map;

    // 仅指定对象范围，适用于无需提供目标映射的内部读。
    ReadExtent(uint64_t offset,
               uint64_t length) : offset(offset), length(length) {};
    // 附带目标位置，结果缓冲区和稀疏区间留给读路径填写。
    ReadExtent(uint64_t offset,
               uint64_t length,
               const LightweightBufferExtents&& buffer_extents)
               : offset(offset),
                 length(length),
                 buffer_extents(buffer_extents) {}
    // 同时提供请求描述和已有结果，供后续组装或转交。
    ReadExtent(uint64_t offset,
               uint64_t length,
               const LightweightBufferExtents&& buffer_extents,
               ceph::bufferlist&& bl,
               Extents&& extent_map) : offset(offset),
                                       length(length),
                                       buffer_extents(buffer_extents),
                                       bl(bl),
                                       extent_map(extent_map) {};

    friend inline std::ostream& operator<<(
            std::ostream& os,
            const ReadExtent &extent) {
      os << "offset=" << extent.offset << ", "
         << "length=" << extent.length << ", "
         << "buffer_extents=" << extent.buffer_extents << ", "
         << "bl.length=" << extent.bl.length() << ", "
         << "extent_map=" << extent.extent_map;
      return os;
    }
};

// 一次对象读可包含多段，每段独立保存映射和返回数据。
typedef std::vector<ReadExtent> ReadExtents;

// 按起点排序的偏移到字节长度映射。
typedef std::map<uint64_t, uint64_t> ExtentMap;

} // namespace io
} // namespace librbd

#endif // CEPH_LIBRBD_IO_TYPES_H
