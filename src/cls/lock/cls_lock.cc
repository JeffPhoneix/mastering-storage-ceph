// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/** \file
 *
 * This is an OSD class that implements methods for object
 * advisory locking.
 *
 */

#include <errno.h>
#include <map>
#include <sstream>

#include "include/container_ios.h"
#include "include/types.h"
#include "include/utime.h"
#include "objclass/objclass.h"

#include "common/errno.h"
#include "common/Clock.h"

#include "cls/lock/cls_lock_types.h"
#include "cls/lock/cls_lock_ops.h"

#include "global/global_context.h"

#include "include/compat.h"

using std::map;
using std::string;

using ceph::bufferlist;
using namespace rados::cls::lock;

// 对象类以 lock 为加载名，方法表在 CLS_INIT 中建立。
CLS_VER(1,0)
CLS_NAME(lock)

// 同一对象上的不同锁名各占一个扩展属性。
#define LOCK_PREFIX    "lock."

// 临时独占锁要求对象专用，清理会删除整个对象及其余属性。
static int clean_lock(cls_method_context_t hctx)
{
  // 通过当前方法上下文把删除交给同一对象操作。
  int r = cls_cxx_remove(hctx);
  // 显式解锁需要获知删除失败，过期清理则由读路径决定是否继续。
  if (r < 0)
    return r;

  return 0;
}

// 读取指定锁并过滤过期持有者，只有可写方法才允许顺带清理临时对象。
static int read_lock(cls_method_context_t hctx,
		     const string& name,
		     lock_info_t *lock,
		     bool may_write)
{
  bufferlist bl;
  // 拼出与写回路径相同的属性名，锁名只在当前对象内区分记录。
  string key = LOCK_PREFIX;
  key.append(name);
 
  // 从本次对象操作的上下文读取整份持有者表。
  int r = cls_cxx_getxattr(hctx, key.c_str(), &bl);
  if (r < 0) {
    // 对象存在但没有此属性时，按从未获取过该锁返回空状态。
    if (r ==  -ENODATA) {
      *lock = lock_info_t();
      return 0;
    }
    // 对象本身不存在时保留 ENOENT，由申请路径决定能否新建。
    if (r != -ENOENT) {
      CLS_ERR("error reading xattr %s: %d", key.c_str(), r);
    }
    // 其他读取失败也要上报，避免拿空表覆盖未知的持有者。
    return r;
  }

  try {
    auto it = bl.cbegin();
    // 按持久化格式恢复持有者、锁类型和共同标签。
    decode(*lock, it);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("error decoding %s", key.c_str());
    // 属性损坏属于存储状态错误，不能当作请求参数错误或空锁。
    return -EIO;
  }

  /* now trim expired locks */

  // 整张表共用一次服务端时钟采样，避免遍历顺序改变过期判断。
  utime_t now = ceph_clock_now();

  auto iter = lock->lockers.begin();

  // 逐个过滤本次读出的记录，普通锁要等后续写回才会持久化删减。
  while (iter != lock->lockers.end()) {
    struct locker_info_t& info = iter->second;
    // 零期限永久有效，截止时刻恰好等于采样时刻也保留。
    if (!info.expiration.is_zero() && info.expiration < now) {
      CLS_LOG(20, "expiring locker");
      // 删除后直接接着检查返回的后继，避免跳过连续过期项。
      iter = lock->lockers.erase(iter);
    } else {
      // 只有保留当前项时才显式前进。
      ++iter;
    }
  }

  // 仅临时独占锁在持有者耗尽后允许删除承载对象。
  if (lock->lockers.empty() && cls_lock_is_ephemeral(lock->lock_type)) {
    /* The empty ephemeral lock object can only be removed by a method
     * registered with CLS_METHOD_WR: the OSD fails a write issued from a
     * read-only method with EIO. Read-only callers (get_info, assert_locked)
     * therefore skip the removal and report the drained lock; the next
     * write-capable call cleans the object up. */
    // 只读查询和断言不能向当前操作追加删除。
    if (may_write) {
      // 可写路径尝试回收空对象，后续申请仍可重新写入属性。
      r = clean_lock(hctx);
      // 清理失败只记日志，调用者仍收到过滤后的空表。
      if (r < 0) {
        CLS_ERR("error, on read, cleaning lock object %s", cpp_strerror(r).c_str());
      }
    }
  }

  return 0;
}

// 将同名锁的全部状态一次编码并写入当前对象事务。
static int write_lock(cls_method_context_t hctx, const string& name, const lock_info_t& lock)
{
  using ceph::encode;
  // 键中不含持有者身份，共享者增减都替换同一个属性值。
  string key = LOCK_PREFIX;
  key.append(name);

  bufferlist lock_bl;
  // 将客户端特性传给嵌套的持有者地址编码。
  encode(lock, lock_bl, cls_get_client_features(hctx));

  // SETXATTR 可按需创建对象，返回成功只说明本次子操作成功。
  int r = cls_cxx_setxattr(hctx, key.c_str(), &lock_bl);
  // 属性写入失败必须返回上层，不能仅凭内存表已更新就报告获锁。
  if (r < 0)
    return r;

  return 0;
}

/**
 * helper function to add a lock and update disk state.
 *
 * Input:
 * @param name Lock name
 * @param lock_type Type of lock (exclusive / shared)
 * @param duration Duration of lock (in seconds). Zero means it doesn't expire.
 * @param flags lock flags
 * @param cookie The cookie to set in the lock
 * @param tag The tag to match with the lock (can only lock with matching tags)
 * @param lock_description The lock description to set (if not empty)
 * @param locker_description The locker description
 *
 * @return 0 on success, or -errno on failure
 */
// 在一次对象类调用内校验申请并替换锁记录，锁的约束由调用方主动检查。
static int lock_obj(cls_method_context_t hctx,
                    const string& name,
                    ClsLockType lock_type,
                    utime_t duration,
                    const string& description,
                    uint8_t flags,
                    const string& cookie,
                    const string& tag)
{
  // 两种独占模式都不能与其他有效持有者并存。
  bool exclusive = cls_lock_is_exclusive(lock_type);
  // OSD 在外层协调同一对象的读写，本地表只保存本次检查结果，不能阻止未检查锁的普通写入。
  lock_info_t linfo;
  // 未置 MAY 时默认拒绝重复申请，下面还会区分强制续约。
  bool fail_if_exists = (flags & LOCK_FLAG_MAY_RENEW) == 0;
  // MUST 要求本次读取仍能找到同一实体和凭据。
  bool fail_if_does_not_exist = flags & LOCK_FLAG_MUST_RENEW;

  CLS_LOG(20,
	  "requested lock_type=%s fail_if_exists=%d fail_if_does_not_exist=%d",
	  cls_lock_type_str(lock_type), fail_if_exists, fail_if_does_not_exist);
  // 拒绝空状态占位值和未知类型，避免写入无法按规则检查的锁。
  if (!cls_lock_is_valid(lock_type)) {
    return -EINVAL;
  }

  // 禁止以裸属性前缀申请锁。
  if (name.empty())
    return -EINVAL;

  // 两种续约位同时出现会让缺失记录的处理规则冲突。
  if (!fail_if_exists && fail_if_does_not_exist) {
    // at most one of LOCK_FLAG_MAY_RENEW and LOCK_FLAG_MUST_RENEW may
    // be set since they have different implications if the lock does
    // not already exist
    return -EINVAL;
  }

  // see if there's already a locker
  // 允许清理过期临时对象，后面的冲突判断只看有效持有者。
  int r = read_lock(hctx, name, &linfo, true);
  // 对象不存在时沿用默认空表，其他读错误阻止申请。
  if (r < 0 && r != -ENOENT) {
    CLS_ERR("Could not read lock info: %s", cpp_strerror(r).c_str());
    return r;
  }

  auto& lockers = linfo.lockers;

  locker_id_t id;
  // 同一客户端可用不同凭据区分多份共享锁。
  id.cookie = cookie;
  entity_inst_t inst;
  // 从请求来源取得实体和地址，申请参数不能指定其他持有者。
  r = cls_get_request_origin(hctx, &inst);
  id.locker = inst.name;
  // 此处依赖对象类框架能提供请求来源。
  ceph_assert(r == 0);

  /* check this early, before we check fail_if_exists, otherwise we might
   * remove the locker entry and not check it later */
  // 先核对共同标签，唯一持有者续约时也不能借删除旧项更换标签。
  if (lockers.size() && tag != linfo.tag) {
    CLS_LOG(20, "cannot take lock on object, conflicting tag");
    return -EBUSY;
  }

  // 暂存原模式，稍后仅在还有其他持有者时检查兼容性。
  ClsLockType existing_lock_type = linfo.lock_type;
  CLS_LOG(20, "existing_lock_type=%s", cls_lock_type_str(existing_lock_type));
  // 按实体与凭据的组合查找旧租约，地址不参与匹配。
  auto iter = lockers.find(id);
  if (iter != lockers.end()) {
    // 未指定任何续约模式时，同一身份再次申请返回 EEXIST。
    if (fail_if_exists && !fail_if_does_not_exist) {
      return -EEXIST;
    } else {
      // 续约先移除内存中的旧项，后续若冲突不会写回这次删减。
      lockers.erase(iter); // remove old entry
    }
  // 强制续约找不到有效旧项时返回 ENOENT，不能转成新申请。
  } else if (fail_if_does_not_exist) {
    return -ENOENT;
  }

  // 排除自身后仍有人持锁才需要检查模式冲突。
  if (!lockers.empty()) {
    // 任何其他持有者都足以阻止独占申请。
    if (exclusive) {
      auto locker_lister =
	[&lockers]() -> std::string {
	  std::stringstream locker_list;
	  locker_list << lockers;
	  return locker_list.str();
	};
      CLS_LOG(20, "could not exclusive-lock object, already locked by %s",
	      locker_lister().c_str());
      return -EBUSY;
    }

    // 共享申请也不能加入已有的独占锁。
    if (existing_lock_type != lock_type) {
      CLS_LOG(20, "cannot take lock on object, conflicting lock type");
      return -EBUSY;
    }
  }

  // 没有其他持有者时可以重定模式，唯一持有者续约也走这里。
  linfo.lock_type = lock_type;
  // 空表接受新标签，有持有者时已在前面验证相等。
  linfo.tag = tag;
  utime_t expiration;
  // 零时长保留默认零截止时间，表示不自动过期。
  if (!duration.is_zero()) {
    // 非零租期从本次服务端取时起算，续约也不累加旧截止时间。
    expiration = ceph_clock_now();
    expiration += duration;

  }
  // make all addrs of type legacy, because v2 clients speak v2 or v1,
  // even depending on which OSD they are talking to, and the type
  // isn't what uniquely identifies them.  also, storing a v1 addr
  // here means that old clients who get this locker_info won't see an
  // old "msgr2:" prefix.
  // 统一记录为旧式地址类型，避免同一来源因连接协议不同出现两种表示。
  inst.addr.set_type(entity_addr_t::TYPE_LEGACY);

  // 用本次申请的截止时间、来源地址和说明重建持有者信息。
  struct locker_info_t info(expiration, inst.addr, description);

  // 新增或补回续约项，保留表中其他有效共享者。
  linfo.lockers[id] = info;

  // 所有冲突检查通过后才将整表写回，交由外层对象操作提交。
  r = write_lock(hctx, name, linfo);
  // 将写入错误原样传给类方法调用方。
  if (r < 0)
    return r;

  return 0;
}

/**
 * Set an exclusive lock on an object for the activating client, if possible.
 *
 * Input:
 * @param cls_lock_lock_op request input
 *
 * @returns 0 on success, -EINVAL if it can't decode the lock_cookie,
 * -EBUSY if the object is already locked, or -errno on (unexpected) failure.
 */
// 接收共享和两种独占申请，结果通过方法返回码传递。
static int lock_op(cls_method_context_t hctx,
                   bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "lock_op");
  cls_lock_lock_op op;
  try {
    auto iter = in->cbegin();
    // 按客户端锁请求的字段顺序解码输入。
    decode(op, iter);
  } catch (const ceph::buffer::error &err) {
    // 请求报文不完整时直接拒绝，尚未读取对象状态。
    return -EINVAL;
  }

  // 将租期和续约标志一起交给同一套持有者检查。
  return lock_obj(hctx,
                  op.name, op.type, op.duration, op.description,
                  op.flags, op.cookie, op.tag);
}

/**
 *  helper function to remove a lock from on disk and clean up state.
 *
 *  @param name The lock name
 *  @param locker The locker entity name
 *  @param cookie The user-defined cookie associated with the lock.
 *
 *  @return 0 on success, -ENOENT if there is no such lock (either
 *  entity or cookie is wrong), or -errno on other error.
 */
// 普通解锁与强制解锁共用删除路径，区别在于目标实体的来源。
static int remove_lock(cls_method_context_t hctx,
		       const string& name,
		       entity_name_t& locker,
		       const string& cookie)
{
  // get current lockers
  lock_info_t linfo;
  // 先滤掉过期项，以免把已失效的租约当作成功释放。
  int r = read_lock(hctx, name, &linfo, true);
  // 删除路径无须创建缺失对象，直接返回读取错误。
  if (r < 0) {
    CLS_ERR("Could not read list of current lockers off disk: %s", cpp_strerror(r).c_str());
    return r;
  }

  auto& lockers = linfo.lockers;
  // 用目标实体和凭据精确定位一份持有记录。
  struct locker_id_t id(locker, cookie);

  // remove named locker from set
  auto iter = lockers.find(id);
  // 目标已过期、已释放或凭据不符都返回 ENOENT。
  if (iter == lockers.end()) { // no such key
    CLS_LOG(10, "locker %s [name: %s.%ld, cookie: %s] does not exist", name.c_str(), 
            locker.type_str(), locker.num(), cookie.c_str());
    return -ENOENT;
  }
  // 只移除目标项，其他共享者继续持锁。
  lockers.erase(iter);

  // 临时模式的生命周期覆盖整个专用对象。
  if (cls_lock_is_ephemeral(linfo.lock_type)) {
    // 临时锁是独占锁，移除唯一持有者后表应为空。
    ceph_assert(lockers.empty());
    // 显式释放时删除失败会成为方法结果。
    r = clean_lock(hctx);
  } else {
    // 普通锁即使清空也写回空表，保留属性名、类型和标签。
    r = write_lock(hctx, name, linfo);
  }

  return r;
}

/**
 * Unlock an object which the activating client currently has locked.
 *
 * Input:
 * @param cls_lock_unlock_op request input
 *
 * @return 0 on success, -EINVAL if it can't decode the cookie, -ENOENT
 * if there is no such lock (either entity or cookie is wrong), or
 * -errno on other (unexpected) error.
 */
// 只允许请求来源释放自己名下匹配凭据的记录。
static int unlock_op(cls_method_context_t hctx,
                     bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "unlock_op");
  cls_lock_unlock_op op;
  try {
    auto iter = in->cbegin();
    // 解出锁名与凭据，普通解锁报文不携带目标实体。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    // 无法还原目标时拒绝删除。
    return -EINVAL;
  }

  entity_inst_t inst;
  // 由对象类框架提供本次请求的实体名。
  int r = cls_get_request_origin(hctx, &inst);
  ceph_assert(r == 0);
  // 释放结果直接取自删除或属性写回操作。
  return remove_lock(hctx, op.name, inst.name, op.cookie);
}

/**
 * Break the lock on an object held by any client.
 *
 * Input:
 * @param cls_lock_break_op request input
 *
 * @return 0 on success, -EINVAL if it can't decode the locker and
 * cookie, -ENOENT if there is no such lock (either entity or cookie
 * is wrong), or -errno on other (unexpected) error.
 */
// 强制解锁允许显式指定其他客户端的持有记录。
static int break_lock(cls_method_context_t hctx,
		      bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "break_lock");
  cls_lock_break_op op;
  try {
    auto iter = in->cbegin();
    // 读取目标实体以及与它配对的凭据。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    // 缺少完整目标信息时返回参数错误。
    return -EINVAL;
  }

  // 使用报文指定的实体，不检查其是否仍在线。
  return remove_lock(hctx, op.name, op.locker, op.cookie);
}


/**
 * Retrieve lock info: lockers, tag, exclusive
 *
 * Input:
 * @param cls_lock_list_lockers_op request input
 *
 * Output:
 * @param cls_lock_list_lockers_reply result
 *
 * @return 0 on success, -errno on failure.
 */
// 查询一个锁名下尚未过期的持有者以及锁级元数据。
static int get_info(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "get_info");
  cls_lock_get_info_op op;
  try {
    auto iter = in->cbegin();
    // 只需解出锁名即可定位属性。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    // 无法解析请求时不生成查询回复。
    return -EINVAL;
  }

  // get current lockers
  lock_info_t linfo;
  // 只读模式仅过滤过期记录，即便临时锁已空也不删除对象。
  int r = read_lock(hctx, op.name, &linfo, false);
  // 对象缺失或属性损坏直接返回错误，区别于成功读到空表。
  if (r < 0) {
    CLS_ERR("Could not read lock info: %s", cpp_strerror(r).c_str());
    return r;
  }

  struct cls_lock_get_info_reply ret;

  // 逐项复制有效持有者，保留实体与凭据的对应关系。
  for (auto iter = linfo.lockers.begin(); iter != linfo.lockers.end(); ++iter) {
    ret.lockers[iter->first] = iter->second;
  }
  // 空表也可能保留旧模式和标签，是否有人持锁要看表内容。
  ret.lock_type = linfo.lock_type;
  ret.tag = linfo.tag;

  // 按请求方特性编码地址，查询数据通过方法输出缓冲区返回。
  encode(ret, *out, cls_get_client_features(hctx));

  return 0;
}


/**
 * Retrieve a list of locks for this object
 *
 * Input:
 * @param in is ignored.
 *
 * Output:
 * @param out contains encoded cls_list_locks_reply
 *
 * @return 0 on success, -errno on failure.
 */
// 枚举对象上的锁属性名，无须读取请求参数或判断租约有效性。
static int list_locks(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "list_locks");

  map<string, bufferlist> attrs;

  // 一次取回对象扩展属性，后面只查看键名。
  int r = cls_cxx_getxattrs(hctx, &attrs);
  // 枚举失败时不返回伪造的空列表。
  if (r < 0)
    return r;

  cls_lock_list_locks_reply ret;

  // 前缀长度扣除字符串末尾的空字符。
  size_t pos = sizeof(LOCK_PREFIX) - 1;
  // 检查每个属性名，不解码属性值也不清理过期项。
  for (auto iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& attr = iter->first;
    // 忽略同一对象上其他用途的属性。
    if (attr.substr(0, pos).compare(LOCK_PREFIX) == 0) {
      // 去掉内部前缀，空表对应的锁名也会列出。
      ret.locks.push_back(attr.substr(pos));
    }
  }

  // 回复只包含名称列表，持有情况须另查 get_info。
  encode(ret, *out);

  return 0;
}

/**
 * Assert that the object is currently locked
 *
 * Input:
 * @param cls_lock_assert_op request input
 *
 * Output:
 * @param none
 *
 * @return 0 on success, -errno on failure.
 */
// 作为复合操作的前置检查，断言请求者此刻仍持有指定模式的锁。
int assert_locked(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "assert_locked");

  cls_lock_assert_op op;
  try {
    auto iter = in->cbegin();
    // 解析调用者预期的锁名、模式、凭据和标签。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    // 报文错误与后续持有条件不成立使用不同错误码。
    return -EINVAL;
  }

  // 无效模式不能用于匹配空锁状态。
  if (!cls_lock_is_valid(op.type)) {
    return -EINVAL;
  }

  // 空名在读取扩展属性前即被拒绝。
  if (op.name.empty()) {
    return -EINVAL;
  }

  // see if there's already a locker
  lock_info_t linfo;
  // 断言只有读权限，过滤到期记录但不执行删除。
  int r = read_lock(hctx, op.name, &linfo, false);
  // 读取失败保留底层错误，不归为持有冲突。
  if (r < 0) {
    CLS_ERR("Could not read lock info: %s", cpp_strerror(r).c_str());
    return r;
  }

  // 即使残留类型和标签都相符，空表也必须让断言失败。
  if (linfo.lockers.empty()) {
    CLS_LOG(20, "object not locked");
    return -EBUSY;
  }

  // 精确比较模式，普通独占与临时独占不能互代。
  if (linfo.lock_type != op.type) {
    CLS_LOG(20, "lock type mismatch: current=%s, assert=%s",
            cls_lock_type_str(linfo.lock_type), cls_lock_type_str(op.type));
    return -EBUSY;
  }

  // 标签不一致表示当前锁不满足调用者的约定。
  if (linfo.tag != op.tag) {
    CLS_LOG(20, "lock tag mismatch: current=%s, assert=%s", linfo.tag.c_str(),
            op.tag.c_str());
    return -EBUSY;
  }

  entity_inst_t inst;
  // 以实际请求实体为准，不能凭其他客户端的凭据通过断言。
  r = cls_get_request_origin(hctx, &inst);
  ceph_assert(r == 0);

  locker_id_t id;
  // 将请求中的凭据与来源实体配成查找键。
  id.cookie = op.cookie;
  id.locker = inst.name;

  // 在有效持有者表中验证本次请求的身份。
  auto iter = linfo.lockers.find(id);
  // 缺少该组合与其他条件不符一样返回 EBUSY。
  if (iter == linfo.lockers.end()) {
    CLS_LOG(20, "not locked by assert client");
    return -EBUSY;
  }
  // 成功仅证明检查时持锁，不延长租期。
  return 0;
}

/**
 * Update the cookie associated with an object lock
 *
 * Input:
 * @param cls_lock_set_cookie_op request input
 *
 * Output:
 * @param none
 *
 * @return 0 on success, -errno on failure.
 */
// 在同一次对象操作中替换持有者凭据，沿用原租约信息。
int set_cookie(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "set_cookie");

  cls_lock_set_cookie_op op;
  try {
    auto iter = in->cbegin();
    // 同时解出旧身份条件和待替换的新凭据。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    // 解码失败时不尝试修改持有者表。
    return -EINVAL;
  }

  // 必须提供明确且受支持的原锁模式。
  if (!cls_lock_is_valid(op.type)) {
    return -EINVAL;
  }

  // 拒绝无锁名的凭据变更。
  if (op.name.empty()) {
    return -EINVAL;
  }

  // see if there's already a locker
  lock_info_t linfo;
  // 以可写方式读取并过滤过期项，禁止借换凭据恢复失效租约。
  int r = read_lock(hctx, op.name, &linfo, true);
  // 对象或属性读取出错时不重建锁。
  if (r < 0) {
    CLS_ERR("Could not read lock info: %s", cpp_strerror(r).c_str());
    return r;
  }

  // 当前无有效持有者时没有可替换的凭据。
  if (linfo.lockers.empty()) {
    CLS_LOG(20, "object not locked");
    return -EBUSY;
  }

  // 模式改变后旧请求不能继续更新。
  if (linfo.lock_type != op.type) {
    CLS_LOG(20, "lock type mismatch: current=%s, assert=%s",
            cls_lock_type_str(linfo.lock_type), cls_lock_type_str(op.type));
    return -EBUSY;
  }

  // 要求锁级标签与请求的预期一致。
  if (linfo.tag != op.tag) {
    CLS_LOG(20, "lock tag mismatch: current=%s, assert=%s", linfo.tag.c_str(),
            op.tag.c_str());
    return -EBUSY;
  }

  entity_inst_t inst;
  // 只允许替换实际请求实体名下的记录。
  r = cls_get_request_origin(hctx, &inst);
  ceph_assert(r == 0);

  locker_id_t id;
  // 用旧凭据构造查找键，先确认当前持有关系。
  id.cookie = op.cookie;
  id.locker = inst.name;

  // 保留旧项迭代器，后面修改的是局部键副本。
  map<locker_id_t, locker_info_t>::iterator iter = linfo.lockers.find(id);
  // 找不到原持有者时返回 EBUSY，不能凭空插入新项。
  if (iter == linfo.lockers.end()) {
    CLS_LOG(20, "not locked by client");
    return -EBUSY;
  }

  // 仅替换键中的凭据部分，实体保持不变。
  id.cookie = op.new_cookie;
  // 旧项尚在表内，因此新旧凭据相同也会返回 EBUSY。
  if (linfo.lockers.count(id) != 0) {
    CLS_LOG(20, "lock cookie in-use");
    return -EBUSY;
  }

  // 删除前复制原值，保留绝对截止时间、地址和说明。
  locker_info_t locker_info(iter->second);
  // 清除旧键，避免同一租约同时接受两份凭据。
  linfo.lockers.erase(iter);

  // 将保存的原值挂到新键下。
  linfo.lockers[id] = locker_info;
  // 只写回一次完整属性，中间的无键状态不会单独提交。
  r = write_lock(hctx, op.name, linfo);
  // 写回失败时将错误交给请求方。
  if (r < 0) {
    CLS_ERR("Could not update lock info: %s", cpp_strerror(r).c_str());
    return r;
  }
  return 0;
}

// 加载对象类时建立客户端方法名到服务端 C++ 入口的映射。
CLS_INIT(lock)
{
  CLS_LOG(0, "Loaded lock class!");

  cls_handle_t h_class;
  cls_method_handle_t h_lock_op;
  cls_method_handle_t h_unlock_op;
  cls_method_handle_t h_break_lock;
  cls_method_handle_t h_get_info;
  cls_method_handle_t h_list_locks;
  cls_method_handle_t h_assert_locked;
  cls_method_handle_t h_set_cookie;

  // 以双方共用的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述取读写标志，供 OSD 核对实际访问。
  ClassRegistrar<ClassId> cls(h_class);

  // 申请需要读取旧表并写回新表。
  cls.register_cxx_method(method::lock, lock_op, &h_lock_op);
  // 普通解锁从请求来源确定目标实体。
  cls.register_cxx_method(method::unlock, unlock_op, &h_unlock_op);
  // 强制解锁从报文取得目标实体。
  cls.register_cxx_method(method::break_lock, break_lock, &h_break_lock);
  // 查询只读，不能在过期过滤后提交删除。
  cls.register_cxx_method(method::get_info, get_info, &h_get_info);
  // 名称枚举只需读取对象属性。
  cls.register_cxx_method(method::list_locks, list_locks, &h_list_locks);
  // 断言虽带提升标志，仍无写权限。
  cls.register_cxx_method(method::assert_locked, assert_locked, &h_assert_locked);
  // 凭据替换需要在一次调用中读写同一属性。
  cls.register_cxx_method(method::set_cookie, set_cookie, &h_set_cookie);

  return;
}
