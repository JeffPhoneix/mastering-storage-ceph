// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "osd/osd_op_util.h"

#include "osd/ClassHandler.h"
#include "messages/MOSDOp.h"

using std::ostream;
using std::string;
using std::vector;

using ceph::bufferlist;

// 分类完成后才能据标志位做权限和调度决策。
bool OpInfo::check_rmw(int flag) const {
  ceph_assert(rmw_flags != 0);
  // 掩码命中任意一位就返回真。
  return rmw_flags & flag;
}
// Returns true if op performs a read (including of the object_info).
// 把类方法声明的读也纳入可能读取对象的范围。
bool OpInfo::may_read() const {
  return need_read_cap() || check_rmw(CEPH_OSD_RMW_FLAG_CLASS_READ);
}
// 类写即使没有普通写权限位，也要参加写排序和请求去重。
bool OpInfo::may_write() const {
  return need_write_cap() || check_rmw(CEPH_OSD_RMW_FLAG_CLASS_WRITE);
}
// 缓存操作有独立分类，主 PG 也会为它检查重复请求。
bool OpInfo::may_cache() const { return check_rmw(CEPH_OSD_RMW_FLAG_CACHE); }
// 单独保留强制排序来源，便于识别没有写入的有序请求。
bool OpInfo::rwordered_forced() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_RWORDERED);
}
// 写、缓存操作以及显式要求排序的读都必须考虑先前的写。
bool OpInfo::rwordered() const {
  return may_write() || may_cache() || rwordered_forced();
}

// 任一 PG 级子操作都会影响整个请求的分派。
bool OpInfo::includes_pg_op() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_PGOP);
}
// 只检查普通读位，类调用授权由 OSDCap 逐项核验。
bool OpInfo::need_read_cap() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_READ);
}
// 只检查普通写位，不能由类写位推导出普通写权限需求。
bool OpInfo::need_write_cap() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_WRITE);
}
// 缓存策略据此识别必须提升的操作。
bool OpInfo::need_promote() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_FORCE_PROMOTE);
}
// 表示可绕过常规缓存处理的特殊操作组合。
bool OpInfo::need_skip_handle_cache() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_SKIP_HANDLE_CACHE);
}
// 代理处理时可据此避免为本次访问额外提升对象。
bool OpInfo::need_skip_promote() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_SKIP_PROMOTE);
}
// 主 PG 据此决定是否保留逐项返回值供应答和重复请求使用。
bool OpInfo::allows_returnvec() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_RETURNVEC);
}
// 本地直读在纠删码读路径中先于同步读判断。
bool OpInfo::ec_direct_read() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_EC_DIRECT_READ);
}
// 同步标志使后端直接返回读结果，省去通常的异步读排队。
bool OpInfo::ec_sync_read() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_EC_SYNC_READ);
}
/**
 * may_read_data()
 * 
 * Returns true if op reads information other than the object_info. Requires that the
 * osd flush any prior writes prior to servicing this op. Includes any information not
 * cached by the osd in the object_info or snapset.
 */
// 有序请求带此位时需要独占对象，避免数据读越过在途写。
bool OpInfo::may_read_data() const {
  return check_rmw(CEPH_OSD_RMW_FLAG_READ_DATA);
}

// 纠删码池另查类读标志，避免遗漏方法内部的数据读取。
bool OpInfo::may_read_data_for_ec() const
{
  return check_rmw(CEPH_OSD_RMW_FLAG_CLASS_READ_DATA);
}

// 合并本次需求，后续子操作不能清掉先前设置的位。
void OpInfo::set_rmw_flags(int flags) {
  rmw_flags |= flags;
}

// 普通读位同时影响鉴权和锁选择。
void OpInfo::set_read() { set_rmw_flags(CEPH_OSD_RMW_FLAG_READ); }
// 普通写位将请求纳入可能修改对象的范围。
void OpInfo::set_write() { set_rmw_flags(CEPH_OSD_RMW_FLAG_WRITE); }
// 类读使用独立权限位，并为纠删码池补充锁判断依据。
void OpInfo::set_class_read(const bool is_erasure) {
  int flags = CEPH_OSD_RMW_FLAG_CLASS_READ;
  // 只有目标池本身使用纠删码时才追加类数据读标记。
  if (is_erasure) {
    flags |= CEPH_OSD_RMW_FLAG_CLASS_READ_DATA;
  }
  // 一次合入方法的读需求和池类型带来的附加需求。
  set_rmw_flags(flags); 
}
// 类方法可写时让主 PG 按写请求调度。
void OpInfo::set_class_write() { set_rmw_flags(CEPH_OSD_RMW_FLAG_CLASS_WRITE); }
// 记录请求中存在作用于整个 PG 的操作。
void OpInfo::set_pg_op() { set_rmw_flags(CEPH_OSD_RMW_FLAG_PGOP); }
// 缓存指令独立于普通读写位参与分类。
void OpInfo::set_cache() { set_rmw_flags(CEPH_OSD_RMW_FLAG_CACHE); }
// 保留任一子操作提出的强制提升要求。
void OpInfo::set_promote() { set_rmw_flags(CEPH_OSD_RMW_FLAG_FORCE_PROMOTE); }
// 标记允许省略缓存处理的请求组合。
void OpInfo::set_skip_handle_cache() { set_rmw_flags(CEPH_OSD_RMW_FLAG_SKIP_HANDLE_CACHE); }
// 只标记可省略提升，其他缓存策略仍由 PG 判断。
void OpInfo::set_skip_promote() { set_rmw_flags(CEPH_OSD_RMW_FLAG_SKIP_PROMOTE); }
// 追加排序约束而不赋予写权限。
void OpInfo::set_force_rwordered() { set_rmw_flags(CEPH_OSD_RMW_FLAG_RWORDERED); }
// 保留客户端要求返回子操作结果的标志。
void OpInfo::set_returnvec() { set_rmw_flags(CEPH_OSD_RMW_FLAG_RETURNVEC); }
// 记录潜在数据读取，供有序操作选择独占锁。
void OpInfo::set_read_data() { set_rmw_flags(CEPH_OSD_RMW_FLAG_READ_DATA); }
// PG 确认后端支持纠删码优化且本分片属于当前服务集合后启用直读。
void OpInfo::set_ec_direct_read() { set_rmw_flags(CEPH_OSD_RMW_FLAG_EC_DIRECT_READ); }
// 纠删码同步读通过此位传递到共用读实现。
void OpInfo::set_ec_sync_read() { set_rmw_flags(CEPH_OSD_RMW_FLAG_EC_SYNC_READ); }
// 依赖主分片的子操作会约束整个请求。
void OpInfo::set_primary_only() { set_rmw_flags(CEPH_OSD_RMW_FLAG_PRIMARY_ONLY); }
// 副本分派时据此识别只能在主分片执行的请求。
bool OpInfo::is_primary_only() const { return check_rmw(CEPH_OSD_RMW_FLAG_PRIMARY_ONLY); }


// 先提取消息级选项，再从操作码和方法声明推导访问需求。
int OpInfo::set_from_op(
  const MOSDOp *m,
  const OSDMap &osdmap)
{
  // client flags have no bearing on whether an op is a read, write, etc.
  // 从零开始累计本条消息的标志位。
  clear();

  // 客户端可以额外要求读写排序。
  if (m->has_flag(CEPH_OSD_FLAG_RWORDERED)) {
    set_force_rwordered();
  }
  // 逐项结果选项与具体读写类型无关。
  if (m->has_flag(CEPH_OSD_FLAG_RETURNVEC)) {
    set_returnvec();
  }
  // 将池属性判断和分类错误一并交给操作列表重载。
  return set_from_op(m->ops, m->get_pg(), osdmap);
}

// 逐项累加访问限制，解析类方法失败时立即返回错误。
int OpInfo::set_from_op(
  const std::vector<OSDOp>& ops,
  const pg_t& pg,
  const OSDMap &osdmap)
{
  vector<OSDOp>::const_iterator iter;

  // set bits based on op codes, called methods.
  // 复合请求共用一组标志，任何一项都可能提高锁要求。
  for (iter = ops.begin(); iter != ops.end(); ++iter) {
    // 心跳沿用 WATCH 操作码，必须先排除其普通修改语义。
    if ((iter->op.op == CEPH_OSD_OP_WATCH &&
	 iter->op.watch.op == CEPH_OSD_WATCH_OP_PING)) {
      /* This a bit odd.  PING isn't actually a write.  It can't
       * result in an update to the object_info.  PINGs also aren't
       * resent, so there's no reason to write out a log entry.
       *
       * However, we pipeline them behind writes, so let's force
       * the write_ordered flag.
       */
      // 单独的心跳只强制排序，不触发写请求去重或写日志。
      set_force_rwordered();
    } else {
      // 其他修改类操作按普通写登记。
      if (ceph_osd_op_mode_modify(iter->op.op))
	set_write();
    }
    // 读和修改可以同时成立，因此独立检查读模式。
    if (ceph_osd_op_mode_read(iter->op.op)) {
      set_read();
      // STAT 可由缓存元数据回答，其他读模式保守地标记为可能读数据。
      if (iter->op.op != CEPH_OSD_OP_STAT) {
        set_read_data();
      }
    }

    // set PGOP flag if there are PG ops
    // PG 级操作既要走专用分派，也限制在主分片。
    if (ceph_osd_op_type_pg(iter->op.op)) {
      set_pg_op();
      set_primary_only();
    }

    // 缓存模式单独参与后续排序判断。
    if (ceph_osd_op_mode_cache(iter->op.op))
      set_cache();

    // check for ec base pool
    int64_t poolid = pg.pool();
    // 根据本次请求的 PG 查目标池，映射中可能已经找不到它。
    const pg_pool_t *pool = osdmap.get_pg_pool(poolid);
    // 仅缓存层需要追查它所覆盖的基础池。
    if (pool && pool->is_tier()) {
      const pg_pool_t *base_pool = osdmap.get_pg_pool(pool->tier_of);
      // 基础池要求回滚支持时，检查操作能否免于强制提升。
      if (base_pool && base_pool->require_rollback()) {
        // 逐项排除可直接处理的操作码，列表之外的操作才触发下方提升。
        if ((iter->op.op != CEPH_OSD_OP_READ) &&
            (iter->op.op != CEPH_OSD_OP_CHECKSUM) &&
            (iter->op.op != CEPH_OSD_OP_CMPEXT) &&
            (iter->op.op != CEPH_OSD_OP_STAT) &&
            (iter->op.op != CEPH_OSD_OP_ISDIRTY) &&
            (iter->op.op != CEPH_OSD_OP_UNDIRTY) &&
            (iter->op.op != CEPH_OSD_OP_GETXATTR) &&
            (iter->op.op != CEPH_OSD_OP_GETXATTRS) &&
            (iter->op.op != CEPH_OSD_OP_CMPXATTR) &&
            (iter->op.op != CEPH_OSD_OP_ASSERT_VER) &&
            (iter->op.op != CEPH_OSD_OP_LIST_WATCHERS) &&
            (iter->op.op != CEPH_OSD_OP_LIST_SNAPS) &&
            (iter->op.op != CEPH_OSD_OP_SETALLOCHINT) &&
            (iter->op.op != CEPH_OSD_OP_WRITEFULL) &&
            (iter->op.op != CEPH_OSD_OP_ROLLBACK) &&
            (iter->op.op != CEPH_OSD_OP_CREATE) &&
            (iter->op.op != CEPH_OSD_OP_DELETE) &&
            (iter->op.op != CEPH_OSD_OP_SETXATTR) &&
            (iter->op.op != CEPH_OSD_OP_RMXATTR) &&
            (iter->op.op != CEPH_OSD_OP_STARTSYNC) &&
            (iter->op.op != CEPH_OSD_OP_COPY_GET) &&
            (iter->op.op != CEPH_OSD_OP_COPY_FROM) &&
            (iter->op.op != CEPH_OSD_OP_COPY_FROM2)) {
          // 任意一项超出清单，整个请求都保留提升要求。
          set_promote();
        }
      }
    }

    // 再补充通用模式位无法表达的方法权限、路由和缓存策略。
    switch (iter->op.op) {
    // CALL 的实际访问类型取决于服务端注册的方法。
    case CEPH_OSD_OP_CALL:
      {
	// 按输入缓冲区中的先后顺序读取类名和方法名。
	bufferlist::iterator bp = const_cast<bufferlist&>(iter->indata).begin();
	int is_write, is_read;
	string cname, mname;
	// 两段名称各用协议提供的字节长度，后续参数留给执行阶段。
	bp.copy(iter->op.cls.class_len, cname);
	bp.copy(iter->op.cls.method_len, mname);

	ClassHandler::ClassData *cls;
	// 先取得类定义，才能按真实方法声明分类。
	int r = ClassHandler::get_instance().open_class(cname, &cls);
	// 类加载失败时终止整个请求的分类。
	if (r) {
	  // 类不存在时向客户端报告不支持此操作。
	  if (r == -ENOENT)
	    r = -EOPNOTSUPP;
	  // 权限错误原样保留，其余加载失败统一映射为 I/O 错误。
	  else if (r != -EPERM) // propagate permission errors
	    r = -EIO;
	  return r;
	}
	// 从注册表获取方法标志，此处尚未执行方法。
	int flags = cls->get_method_flags(mname);
	// 方法查找失败也不能沿用已累计的部分分类。
	if (flags < 0) {
	  // 未注册的方法与缺少类一样报告不支持，其他错误原样返回。
	  if (flags == -ENOENT)
	    r = -EOPNOTSUPP;
	  else
	    r = flags;
	  return r;
	}
	// 分别提取可同时成立的读、写和提升要求。
	is_read = flags & CLS_METHOD_RD;
	is_write = flags & CLS_METHOD_WR;
        bool is_promote = flags & CLS_METHOD_PROMOTE;

	// 读方法还需区分目标池本身是否使用纠删码。
	if (is_read) {
	  const bool is_erasure = pool && pool->is_erasure();
	  // 将池类型传给类读分类，供后续独占锁判断使用。
	  set_class_read(is_erasure);
	}
	// 写方法会使整个复合请求参与写排序。
	if (is_write)
	  set_class_write();
        // 方法声明要求提升时，保留该缓存约束。
        if (is_promote)
          set_promote();
        // 保存方法名和类许可状态，供后续逐项权限检查。
        add_class(std::move(cname), std::move(mname), is_read, is_write,
                      cls->allowed);
	break;
      }

    // WATCH 依赖既有订阅状态，心跳也会进入此分支。
    case CEPH_OSD_OP_WATCH:
      // force the read bit for watch since it is depends on previous
      // watch state (and may return early if the watch exists) or, in
      // the case of ping, is simply a read op.
      // 补上普通读权限要求。
      set_read();
      // 配合写排序使 WATCH 在常规取锁路径中申请独占锁。
      set_read_data();
      // fall through
    // 通知和回执与 WATCH 共用主分片上的订阅状态。
    case CEPH_OSD_OP_NOTIFY:
    case CEPH_OSD_OP_NOTIFY_ACK:
      {
        // 将这些操作限定在维护订阅表的主 PG。
        set_primary_only();
        // 同时要求缓存层提升对象以处理订阅相关操作。
        set_promote();
        break;
      }

    case CEPH_OSD_OP_DELETE:
      // if we get a delete with FAILOK we can skip handle cache. without
      // FAILOK we still need to promote (or do something smarter) to
      // determine whether to return ENOENT or 0.
      // 只有首项为删除且标志恰好等于 FAILOK 才允许跳过缓存处理。
      if (iter == ops.begin() &&
	  iter->op.flags == CEPH_OSD_OP_FLAG_FAILOK) {
	set_skip_handle_cache();
      }
      // skip promotion when proxying a delete op
      // 单独删除在代理路径可省略提升，与是否容忍失败分开判断。
      if (ops.size() == 1) {
	set_skip_promote();
      }
      break;

    // 以下缓存维护操作单独出现时无需再走常规缓存处理。
    case CEPH_OSD_OP_CACHE_TRY_FLUSH:
    case CEPH_OSD_OP_CACHE_FLUSH:
    case CEPH_OSD_OP_CACHE_EVICT:
      // If try_flush/flush/evict is the only op, can skip handle cache.
      // 复合请求的其他子操作仍可能需要访问缓存对象。
      if (ops.size() == 1) {
	set_skip_handle_cache();
      }
      break;

    // 仅下列读、校验或全量覆盖操作采用缓存使用提示。
    case CEPH_OSD_OP_READ:
    case CEPH_OSD_OP_SYNC_READ:
    case CEPH_OSD_OP_SPARSE_READ:
    case CEPH_OSD_OP_CHECKSUM:
    case CEPH_OSD_OP_WRITEFULL:
      // 单项请求带不缓存或不再需要的提示时可以省略提升。
      if (ops.size() == 1 &&
          (iter->op.flags & CEPH_OSD_OP_FLAG_FADVISE_NOCACHE ||
           iter->op.flags & CEPH_OSD_OP_FLAG_FADVISE_DONTNEED)) {
        set_skip_promote();
      }
      break;

    // force promotion when pin an object in cache tier
    // 固定对象前需要让它进入缓存层。
    case CEPH_OSD_OP_CACHE_PIN:
      set_promote();
      break;

    // 其余操作沿用前面累计的分类。
    default:
      break;
    }
  }

  // 连消息选项在内仍无任何标志时，后续无法安全查询分类。
  if (rmw_flags == 0)
    return -EINVAL;

  // 分类成功仅表示可继续分派，权限检查和操作执行仍在后面。
  return 0;

}

ostream& operator<<(ostream& out, const OpInfo::ClassInfo& i)
{
  out << "class " << i.class_name << " method " << i.method_name
      << " rd " << i.read << " wr " << i.write << " allowed " << i.allowed;
  return out;
}
