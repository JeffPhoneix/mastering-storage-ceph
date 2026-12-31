// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_IO_BLOCK_GUARD_H
#define CEPH_LIBRBD_IO_BLOCK_GUARD_H

#include "include/int_types.h"
#include "common/dout.h"
#include "common/ceph_mutex.h"
#include <boost/intrusive/list.hpp>
#include <boost/intrusive/set.hpp>
#include <deque>
#include <list>
#include "include/ceph_assert.h"

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd::BlockGuard: " << this << " " \
                           <<  __func__ << ": "

namespace librbd {

// 同一实例内的区间须使用相同单位，ObjectMap 用对象号，持久写日志用镜像字节偏移。
struct BlockExtent {
  // [block_start, block_end)
  // 起点包含在范围内，零可以表示第一个对象或字节。
  uint64_t block_start = 0;
  // 终点指向范围之后的第一个位置，相邻区间可以共用这个边界。
  uint64_t block_end = 0;

  // 默认的空区间供调用方先声明、再按请求类型填写。
  BlockExtent() {
  }
  // 直接保存两个端点，调用方需自行把长度换算成排他终点。
  BlockExtent(uint64_t block_start, uint64_t block_end)
    : block_start(block_start), block_end(block_end) {
  }

  friend std::ostream& operator<< (std::ostream& os, const BlockExtent& block_extent) {
    os << "[block_start=" << block_extent.block_start
       << ", block_end=" << block_extent.block_end << "]";
    return os;
  }
};

// 调用方只保留占用凭据，完成时交回原实例释放，不能自行删除或重复释放。
struct BlockGuardCell {
};

/**
 * Helper class to restrict and order concurrent IO to the same block. The
 * definition of a block is dependent upon the user of this class. It might
 * represent a backing object, 512 byte sectors, etc.
 */
// 每个实例只协调本地重叠请求，镜像独占锁的持有条件由上层另行检查。
template <typename BlockOperation>
class BlockGuard {
private:
  // 每个在途区间对应一个内部节点，外部只见到它的 BlockGuardCell 指针。
  struct DetainedBlockExtent;

public:
  // 同一节点上的等待操作按入队顺序交还，调用方再逐个申请区间。
  typedef std::list<BlockOperation> BlockOperations;

  // 借用调用方的上下文，首次占用区间时才创建对应节点。
  BlockGuard(CephContext *cct)
    : m_cct(cct) {
  }

  // 已交出的凭据指向本实例的节点，禁止复制出另一套占用记录。
  BlockGuard(const BlockGuard&) = delete;
  // 禁止用另一实例的状态覆盖仍可能被完成回调引用的节点。
  BlockGuard &operator=(const BlockGuard&) = delete;

  /**
   * Detain future IO for a range of blocks. the guard will keep
   * ownership of the provided operation if the operation is blocked.
   * @return 0 upon success and IO can be issued
   *         >0 if the IO is blocked,
   *         <0 upon error
   */
  // 尝试占用非空区间，只有取得非空凭据的调用方才负责发起操作并在结束后释放。
  int detain(const BlockExtent &block_extent, BlockOperation *block_operation,
             BlockGuardCell **cell) {
    // 查找和登记共用一把锁，防止并发申请同时判为空闲，或释放方提前取走等待队列。
    std::lock_guard locker{m_lock};
    ldout(m_cct, 20) << block_extent
                     << ", free_slots="
                     << m_free_detained_block_extents.size()
                     << dendl;

    DetainedBlockExtent *detained_block_extent;
    // 按区间重叠查找，即使两个请求的起点不同也可能命中。
    auto it = m_detained_block_extents.find(block_extent);
    // 跨越多个在途区间时只挂到一个命中节点，取回操作后仍需重新检查整个范围。
    if (it != m_detained_block_extents.end()) {
      // request against an already detained block
      detained_block_extent = &(*it);
      // 空指针只跳过冲突时的入队，区间空闲时仍会申请到节点。
      if (block_operation != nullptr) {
        // 将操作移入队尾，调用方等待释放方接手，不能再自行发起这次操作。
        detained_block_extent->block_operations.emplace_back(
          std::move(*block_operation));
      }

      // alert the caller that the IO was detained
      // 冲突方没有释放权，不能把在途操作的凭据交给它。
      *cell = nullptr;
      // 返回当前等待数，不含占用者；若未传操作且队列为空，冲突也会返回零。
      return detained_block_extent->block_operations.size();
    } else {
      // 优先复用已释放的节点，避免每次申请都扩充节点池。
      if (!m_free_detained_block_extents.empty()) {
        detained_block_extent = &m_free_detained_block_extents.front();
        // 上次释放已移走队列，显式清空移动后的容器再用于新区间。
        detained_block_extent->block_operations.clear();
        // 脱离空闲链表后，后续申请就不会再选到这个节点。
        m_free_detained_block_extents.pop_front();
      } else {
        ldout(m_cct, 20) << "no free detained block cells" << dendl;
        // 从双端队列尾部追加节点，已交给在途请求的节点地址保持有效。
        m_detained_block_extent_pool.emplace_back();
        detained_block_extent = &m_detained_block_extent_pool.back();
      }

      // 先写入排序键，节点留在占用集合期间不能再改动端点。
      detained_block_extent->block_extent = block_extent;
      // 将新区间纳入冲突检查，后续申请才能查到这次占用。
      m_detained_block_extents.insert(*detained_block_extent);
      // 只交出节点地址，本次获准执行的操作仍由调用方持有。
      *cell = reinterpret_cast<BlockGuardCell*>(detained_block_extent);
      // 此处的零只表示可以发起操作，实际结果由上层完成回调接收。
      return 0;
    }
  }

  /**
   * Release any detained IO operations from the provided cell.
   */
  // 无论原操作成败都要撤销占用，等待操作由调用方取回后重新申请。
  void release(BlockGuardCell *cell, BlockOperations *block_operations) {
    // 在同一临界区移交队列并回收节点，避免新请求排入已经移交的队列。
    std::lock_guard locker{m_lock};

    // 排队者拿到的是空指针，只有占用者能走到这里。
    ceph_assert(cell != nullptr);
    // 还原申请时交出的节点地址，非空断言无法识别已经回收的旧凭据。
    auto &detained_block_extent = reinterpret_cast<DetainedBlockExtent &>(
      *cell);
    ldout(m_cct, 20) << detained_block_extent.block_extent
                     << ", pending_ops="
                     << detained_block_extent.block_operations.size()
                     << dendl;

    // 整批替换输出列表，调用方在本函数解锁返回后再逐项调用 detain。
    *block_operations = std::move(detained_block_extent.block_operations);
    // 先从查找集合移除旧区间，后续查找才不会命中已释放的占用。
    m_detained_block_extents.erase(detained_block_extent.block_extent);
    // 仅归还节点，不释放池内存，下一次申请可能立即复用同一地址。
    m_free_detained_block_extents.push_back(detained_block_extent);
  }

private:
  // 节点自带空闲链表和占用集合的挂钩，切换状态时无需搬动节点本身。
  struct DetainedBlockExtent : public boost::intrusive::list_base_hook<>,
                               public boost::intrusive::set_base_hook<> {
    // 只记录当前占用者的范围，等待者的范围不会扩大这把区间锁。
    BlockExtent block_extent;
    // 只保存因重叠而延后的操作，占用者自行保管其完成回调。
    BlockOperations block_operations;
  };

  // 允许占用集合直接用请求区间查找和删除节点。
  struct DetainedBlockExtentKey {
    // 索引键只包含端点，等待队列变化不影响查找。
    typedef BlockExtent type;
    // 返回节点内的区间引用，供集合比较时读取。
    const BlockExtent &operator()(const DetainedBlockExtent &value) {
      return value.block_extent;
    }
  };

  // 集合中的在途区间互不重叠，查询区间与某项双向比较均为假时即命中。
  struct DetainedBlockExtentCompare {
    // 判断左区间是否完全排在右区间之前。
    bool operator()(const BlockExtent &lhs,
                    const BlockExtent &rhs) const {
      // check for range overlap (lhs < rhs)
      // 终点不包含在内，因而 [0, 4) 与 [4, 8) 可以同时在途。
      if (lhs.block_end <= rhs.block_start) {
        return true;
      }
      // 左区间也可能完全在右侧，单向返回假还不能判定重叠。
      return false;
    }
  };

  // 池拥有节点实体，两个侵入式容器只通过挂钩组织这些节点。
  typedef std::deque<DetainedBlockExtent> DetainedBlockExtentsPool;
  // 空闲链表支持从头取用、向尾部归还。
  typedef boost::intrusive::list<DetainedBlockExtent> DetainedBlockExtents;
  // 用区间取键器和比较器索引占用节点，省去对整个池的扫描。
  typedef boost::intrusive::set<
    DetainedBlockExtent,
    boost::intrusive::compare<DetainedBlockExtentCompare>,
    boost::intrusive::key_of_value<DetainedBlockExtentKey> >
      BlockExtentToDetainedBlockExtents;

  // 借用的日志上下文须在申请和释放期间保持有效。
  CephContext *m_cct;

  // 仅保护本实例的节点池、两个索引和等待队列，异步操作执行期间不持有此锁。
  ceph::mutex m_lock = ceph::make_mutex("librbd::BlockGuard::m_lock");
  // 节点随并发占用峰值增长，声明在两个容器之前使其最后析构。
  DetainedBlockExtentsPool m_detained_block_extent_pool;
  // 已撤销占用、可重新填写区间的节点都挂在这里。
  DetainedBlockExtents m_free_detained_block_extents;
  // 只索引尚未释放的区间，等待请求不单独占用集合项。
  BlockExtentToDetainedBlockExtents m_detained_block_extents;

};

} // namespace librbd

#undef dout_subsys
#undef dout_prefix
#define dout_prefix *_dout

#endif // CEPH_LIBRBD_IO_BLOCK_GUARD_H
