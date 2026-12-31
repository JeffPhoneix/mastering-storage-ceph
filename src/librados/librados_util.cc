#include "librados_util.h"

// 在组装校验请求时选择协议算法号，实际校验交给 OSD。
uint8_t get_checksum_op_type(rados_checksum_type_t type) {
  switch (type) {
  // 选择每块产生 32 位结果的 XXHash。
  case LIBRADOS_CHECKSUM_TYPE_XXHASH32:
    return CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH32;
  // 64 位 XXHash 有独立的协议编号，不能复用 32 位算法号。
  case LIBRADOS_CHECKSUM_TYPE_XXHASH64:
    return CEPH_OSD_CHECKSUM_OP_TYPE_XXHASH64;
  // CRC32C 和 XXHash32 的结果等宽，仍需按算法区分。
  case LIBRADOS_CHECKSUM_TYPE_CRC32C:
    return CEPH_OSD_CHECKSUM_OP_TYPE_CRC32C;
  default:
    // 返回类型为 uint8_t，调用方收到的是 255，不能用负值判断失败。
    return -1;
  }
}

// 为 set_last_op_flags 逐位组合子操作选项，同一子操作可以带多个提示。
int get_op_flags(int flags)
{
  // 只累加下列显式映射的位，传入的 FADVISE_FUA 在此不会被带出。
  int rados_flags = 0;
  // 排他创建要求对象已存在时返回失败。
  if (flags & LIBRADOS_OP_FLAG_EXCL)
    rados_flags |= CEPH_OSD_OP_FLAG_EXCL;
  // 允许该子操作失败后整个事务仍能成功，调用方仍需检查分项结果。
  if (flags & LIBRADOS_OP_FLAG_FAILOK)
    rados_flags |= CEPH_OSD_OP_FLAG_FAILOK;
  // 提示数据按随机位置访问，供后端选择预读策略。
  if (flags & LIBRADOS_OP_FLAG_FADVISE_RANDOM)
    rados_flags |= CEPH_OSD_OP_FLAG_FADVISE_RANDOM;
  // 提示数据按顺序访问，这里不排除同时传入的随机访问位。
  if (flags & LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL)
    rados_flags |= CEPH_OSD_OP_FLAG_FADVISE_SEQUENTIAL;
  // 提示近期还有访问者需要这段数据。
  if (flags & LIBRADOS_OP_FLAG_FADVISE_WILLNEED)
    rados_flags |= CEPH_OSD_OP_FLAG_FADVISE_WILLNEED;
  // 提示近期预计没有访问者需要这段数据。
  if (flags & LIBRADOS_OP_FLAG_FADVISE_DONTNEED)
    rados_flags |= CEPH_OSD_OP_FLAG_FADVISE_DONTNEED;
  // 仅表示本客户端不再复用数据，其他客户端仍可能访问。
  if (flags & LIBRADOS_OP_FLAG_FADVISE_NOCACHE)
    rados_flags |= CEPH_OSD_OP_FLAG_FADVISE_NOCACHE;
  return rados_flags;
}

// 在提交复合操作前转换请求级选项，供 Objecter 路由和 OSD 执行时使用。
int translate_flags(int flags)
{
  // 从无附加选项开始，独立检查各位以保留调用方指定的组合。
  int op_flags = 0;
  // 允许将读请求分散到副本上。
  if (flags & librados::OPERATION_BALANCE_READS)
    op_flags |= CEPH_OSD_FLAG_BALANCE_READS;
  // 有邻近副本时优先就近读取。
  if (flags & librados::OPERATION_LOCALIZE_READS)
    op_flags |= CEPH_OSD_FLAG_LOCALIZE_READS;
  // 要求本次操作与并发读写保持顺序。
  if (flags & librados::OPERATION_ORDER_READS_WRITES)
    op_flags |= CEPH_OSD_FLAG_RWORDERED;
  // 要求 OSD 跳过缓存层逻辑，与客户端选择目标池的覆盖层选项分开。
  if (flags & librados::OPERATION_IGNORE_CACHE)
    op_flags |= CEPH_OSD_FLAG_IGNORE_CACHE;
  // 请求跳过 OSD 对象读写锁，客户端的完成通知仍有自己的锁。
  if (flags & librados::OPERATION_SKIPRWLOCKS)
    op_flags |= CEPH_OSD_FLAG_SKIPRWLOCKS;
  // 定位目标时忽略池的覆盖层映射，直接使用原池。
  if (flags & librados::OPERATION_IGNORE_OVERLAY)
    op_flags |= CEPH_OSD_FLAG_IGNORE_OVERLAY;
  // 即使集群或池已满也尝试发送，让服务端返回空间或配额错误。
  if (flags & librados::OPERATION_FULL_TRY)
    op_flags |= CEPH_OSD_FLAG_FULL_TRY;
  // 要求越过满标志限制执行，主要用于删除等释放空间的操作。
  if (flags & librados::OPERATION_FULL_FORCE)
    op_flags |= CEPH_OSD_FLAG_FULL_FORCE;
  // 要求忽略对象重定向，保留对原目标的访问。
  if (flags & librados::OPERATION_IGNORE_REDIRECT)
    op_flags |= CEPH_OSD_FLAG_IGNORE_REDIRECT;
  // 要求检查写入的快照上下文顺序，过旧时可返回 -EOLDSNAPC。
  if (flags & librados::OPERATION_ORDERSNAP)
    op_flags |= CEPH_OSD_FLAG_ORDERSNAP;
  // 允许写操作返回正值和各子操作的结果数据。
  if (flags & librados::OPERATION_RETURNVEC)
    op_flags |= CEPH_OSD_FLAG_RETURNVEC;

  return op_flags;
}
