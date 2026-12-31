// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_OBJECT_MAP_H
#define CEPH_LIBRBD_OBJECT_MAP_H

#include "include/int_types.h"
#include "include/fs_types.h"
#include "include/rados/librados_fwd.hpp"
#include "include/rbd/object_map_types.h"
#include "common/AsyncOpTracker.h"
#include "common/bit_vector.hpp"
#include "common/RefCountedObj.h"
#include "librbd/Utils.h"
#include <boost/optional.hpp>

#include <shared_mutex> // for std::shared_lock

class Context;
namespace ZTracer { struct Trace; }

namespace librbd {

template <typename Op> class BlockGuard;
struct BlockGuardCell;
class ImageCtx;

// 每个实例维护一个镜像版本的对象状态位图，以引用计数跨越异步操作。
template <typename ImageCtxT = ImageCtx>
class ObjectMap : public RefCountedObject {
public:
  // 创建指定版本的空实例，加载内容还需调用 open。
  static ObjectMap *create(ImageCtxT &image_ctx, uint64_t snap_id) {
    return new ObjectMap(image_ctx, snap_id);
  }

  // 绑定镜像和版本，为头版本更新准备区间保护。
  ObjectMap(ImageCtxT &image_ctx, uint64_t snap_id);
  // 释放本实例持有的区间保护器。
  ~ObjectMap();

  // 提交头版本映射删除，实际结果通过所给完成对象返回。
  static int aio_remove(librados::IoCtx &io_ctx, const std::string &image_id, librados::AioCompletion *c);
  // 快照映射在头版本对象名后附加固定宽度的版本号。
  static std::string object_map_name(const std::string &image_id,
				     uint64_t snap_id);

  // 按条带布局检查对象数是否超过映射格式上限。
  static bool is_compatible(const file_layout_t& layout, uint64_t size);

  // 读取范围内一个对象的两位状态，越界会触发断言。
  uint8_t operator[](uint64_t object_no) const;
  // 返回可索引的对象个数，单位是对象。
  inline uint64_t size() const {
    // 共享锁阻止读取长度时另一线程替换位图。
    std::shared_lock locker{m_lock};
    return m_object_map.size();
  }

  // 在同一读锁范围内执行调用方的整图查询。
  template <typename F, typename... Args>
  auto with_object_map(F&& f, Args&&... args) const {
    // 让遍历期间的迭代器免受并发扩缩容影响。
    std::shared_lock locker(m_lock);
    // 将位图和附加参数直接传给访问者，返回后锁即释放。
    return std::forward<F>(f)(m_object_map, std::forward<Args>(args)...);
  }

  // 按可选的旧值条件只修改内存表项。
  inline void set_state(uint64_t object_no, uint8_t new_state,
                        const boost::optional<uint8_t> &current_state) {
    // 写锁覆盖比较和赋值，避免覆盖并发写入的新状态。
    std::unique_lock locker{m_lock};
    // 单项修改要求调用者提供已分配的下标。
    ceph_assert(object_no < m_object_map.size());
    // 指定旧值时必须精确匹配，否则保留现值。
    if (current_state && m_object_map[object_no] != *current_state) {
      return;
    }
    // 未提供旧值或匹配成功才写入新状态。
    m_object_map[object_no] = new_state;
  }

  // 异步加载所选版本，完成后由回调接收结果。
  void open(Context *on_finish);
  // 头版本等待区间更新退出后才发起解锁。
  void close(Context *on_finish);
  // 整体替换内存位图，持久化需另行发起。
  bool set_object_map(ceph::BitVector<2> &target_object_map);
  // 仅返回假时可排除本层对象，仍可能需要读取父层。
  bool object_may_exist(uint64_t object_no) const;

  // 将当前位图编码为一次元数据写入。
  void aio_save(Context *on_finish);
  // 按新镜像字节数调整对象条目数，新增条目使用给定状态。
  void aio_resize(uint64_t new_size, uint8_t default_object_state,
		  Context *on_finish);

  // 将单对象更新转换成长度为一的半开区间。
  template <typename T, void(T::*MF)(int) = &T::complete>
  bool aio_update(uint64_t snap_id, uint64_t start_object_no, uint8_t new_state,
                  const boost::optional<uint8_t> &current_state,
                  const ZTracer::Trace &parent_trace, bool ignore_enoent,
                  T *callback_object) {
    return aio_update<T, MF>(snap_id, start_object_no, start_object_no + 1,
                             new_state, current_state, parent_trace,
                             ignore_enoent, callback_object);
  }

  // 返回真表示已接管完成通知，返回假时调用者应自行推进。
  template <typename T, void(T::*MF)(int) = &T::complete>
  bool aio_update(uint64_t snap_id, uint64_t start_object_no,
                  uint64_t end_object_no, uint8_t new_state,
                  const boost::optional<uint8_t> &current_state,
                  const ZTracer::Trace &parent_trace, bool ignore_enoent,
                  T *callback_object) {
    // 调用方给出的对象号区间必须非空。
    ceph_assert(start_object_no < end_object_no);
    // 在写锁内检查位图和登记区间，防止检查时映射被替换。
    std::unique_lock locker{m_lock};

    // 只有头版本可利用当前位图提前跳过更新。
    if (snap_id == CEPH_NOSNAP) {
      // 收缩后的映射可能只覆盖请求前缀。
      end_object_no = std::min(end_object_no, m_object_map.size());
      // 完全越界时没有接管回调。
      if (start_object_no >= end_object_no) {
        return false;
      }

      auto it = m_object_map.begin() + start_object_no;
      auto end_it = m_object_map.begin() + end_object_no;
      // 发现任一需要转换的条目就提交整个裁剪后的区间。
      for (; it != end_it; ++it) {
        if (update_required(it, new_state)) {
          break;
        }
      }

      // 全部无需更新时不建立异步跟踪项。
      if (it == end_it) {
        return false;
      }

      // 排队等待冲突解除的时间也算在关闭前必须等待的操作内。
      m_async_op_tracker.start_op();
      // 将旧值条件和调用者回调一起保存，延后发送时仍能恢复请求。
      UpdateOperation update_operation(start_object_no, end_object_no,
                                       new_state, current_state, parent_trace,
                                       ignore_enoent,
                                       util::create_context_callback<T, MF>(
                                         callback_object));
      // 尝试占用区间，冲突时由先行操作的完成路径唤醒。
      detained_aio_update(std::move(update_operation));
    } else {
      // 快照有独立映射对象，直接交给指定版本的更新路径。
      aio_update(snap_id, start_object_no, end_object_no, new_state,
                 current_state, parent_trace, ignore_enoent,
                 util::create_context_callback<T, MF>(callback_object));
    }
    // 已接管回调也可能仍在等待区间或异步返回空操作结果。
    return true;
  }

  // 以指定快照的映射恢复头版本映射。
  void rollback(uint64_t snap_id, Context *on_finish);
  // 为新快照保存对应版本的对象状态。
  void snapshot_add(uint64_t snap_id, Context *on_finish);
  // 删除快照映射并交由删除请求维护快照间的差异状态。
  void snapshot_remove(uint64_t snap_id, Context *on_finish);

private:
  // 保存一次可能被重叠区间阻塞的头版本更新。
  struct UpdateOperation {
    // 含起点的对象编号。
    uint64_t start_object_no;
    // 不含终点的对象编号。
    uint64_t end_object_no;
    // 更新请求希望写入的两位状态。
    uint8_t new_state;
    // 可选的原状态约束，交由更新请求在实际修改时检查。
    boost::optional<uint8_t> current_state;
    // 保留发起请求的跟踪上下文。
    ZTracer::Trace parent_trace;
    // 为真时更新请求可将映射对象缺失视为成功。
    bool ignore_enoent;
    // 占用解除后接收这次更新的结果。
    Context *on_finish;

    // 将重试所需参数按值保存在排队项中。
    UpdateOperation(uint64_t start_object_no, uint64_t end_object_no,
                    uint8_t new_state,
                    const boost::optional<uint8_t> &current_state,
                    const ZTracer::Trace &parent_trace,
                    bool ignore_enoent, Context *on_finish)
      : start_object_no(start_object_no), end_object_no(end_object_no),
        new_state(new_state), current_state(current_state),
        parent_trace(parent_trace), ignore_enoent(ignore_enoent),
        on_finish(on_finish) {
    }
  };

  // 以对象号区间为粒度阻塞相互重叠的更新。
  typedef BlockGuard<UpdateOperation> UpdateGuard;

  // 借用所属镜像的元数据池和所有权信息。
  ImageCtxT &m_image_ctx;
  // 绑定映射版本，头版本使用 CEPH_NOSNAP。
  uint64_t m_snap_id;

  // 保护位图的长度和内容，不替代存储端的独占锁。
  mutable ceph::shared_mutex m_lock;
  // 每个对象占两位，按数据对象号直接索引。
  ceph::BitVector<2> m_object_map;

  // 统计已接受且未退出的头版本更新，供关闭路径等待。
  AsyncOpTracker m_async_op_tracker;
  // 保存已占用的区间以及等待这些区间的请求。
  UpdateGuard *m_update_guard = nullptr;

  // 首次提交和冲突解除后均通过此入口竞争区间。
  void detained_aio_update(UpdateOperation &&update_operation);
  // 释放占用并重试等待项，再通知原请求。
  void handle_detained_aio_update(BlockGuardCell *cell, int r,
                                  Context *on_finish);

  // 已承诺回调的内部路径，即使无需写入也要异步完成。
  void aio_update(uint64_t snap_id, uint64_t start_object_no,
                  uint64_t end_object_no, uint8_t new_state,
                  const boost::optional<uint8_t> &current_state,
                  const ZTracer::Trace &parent_trace, bool ignore_enoent,
                  Context *on_finish);
  // 判定当前表项是否允许且需要目标转换。
  bool update_required(const ceph::BitVector<2>::Iterator &it,
                       uint8_t new_state);

};

} // namespace librbd

extern template class librbd::ObjectMap<librbd::ImageCtx>;

#endif // CEPH_LIBRBD_OBJECT_MAP_H
