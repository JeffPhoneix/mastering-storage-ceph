// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mds/flock.h"
#include "common/debug.h"
#include "common/Formatter.h"
#include "include/ceph_fs_encoder.h"
#include "include/container_ios.h"
#include "mdstypes.h"

#include <iostream>

#define dout_subsys ceph_subsys_mds

using std::list;
using std::pair;
using std::multimap;

// 进程内按完整锁键查找 FCNTL 等待项，表值借用目标文件的锁状态以便跨文件追踪依赖。
static multimap<ceph_filelock, ceph_lock_state_t*> global_waiting_locks;

std::ostream& operator<<(std::ostream& out, const ceph_filelock& l) {
  out << "start: " << l.start << ", length: " << l.length
      << ", client: " << l.client << ", owner: " << l.owner
      << ", pid: " << l.pid << ", type: " << (int)l.type
      << std::endl;
  return out;
}

// 从同键记录中只撤销属于指定锁状态的一条等待依赖。
static void remove_global_waiting(ceph_filelock &fl, ceph_lock_state_t *lock_state)
{
  // 从完整键的首个匹配项开始，同一持有者可能在多个文件上申请相同范围。
  for (auto p = global_waiting_locks.find(fl);
       p != global_waiting_locks.end(); ) {
    // 键已改变，后续记录不可能再匹配本次撤销。
    if (p->first != fl)
      break;
    // 锁键不含文件号，必须用状态对象地址区分目标文件。
    if (p->second == lock_state) {
      // 一次撤销只对应一次登记，保留其余同键等待项。
      global_waiting_locks.erase(p);
      break;
    }
    // 同键但文件不同，继续在这组记录内查找。
    ++p;
  }
}

// 在本地等待表随对象销毁前清除全局表中的借用指针。
ceph_lock_state_t::~ceph_lock_state_t()
{
  // FLOCK 只在文件内登记等待，无需清理全局索引。
  if (type == CEPH_LOCK_FCNTL) {
    // 按每条尚未结束的等待逐一撤销，包含重复键。
    for (auto p = waiting_locks.begin(); p != waiting_locks.end(); ++p) {
      // 此时本地记录仍有效，可用原模式和范围精确定位。
      remove_global_waiting(p->second, this);
    }
  }
}

// 只编码已授予的锁和计数，等待请求与重试回调不随锁状态传输。
void ceph_lock_state_t::encode(ceph::bufferlist& bl) const {
  using ceph::encode;
  // 先写按起始偏移组织的锁区间。
  encode(held_locks, bl);
  // 再写各客户端持有的段数，供接收方按客户端清理。
  encode(client_held_lock_counts, bl);
}

// 在调用方选定的规则下恢复持锁数据，不重建等待关系。
void ceph_lock_state_t::decode(ceph::bufferlist::const_iterator& bl) {
  using ceph::decode;
  // 先读区间表以匹配发送端的字段顺序。
  decode(held_locks, bl);
  // 继续从同一缓冲区读取配套的客户端计数。
  decode(client_held_lock_counts, bl);
}

void ceph_lock_state_t::dump(ceph::Formatter *f) const {
  // do not dump fields which are not persisted:
  // - type: set in constructor
  // - waiting_locks: runtime-only field
  // - client_waiting_lock_counts: runtime-only field
  f->dump_int("held_locks", held_locks.size());
  for (auto &p : held_locks) {
    f->open_object_section("lock");
    f->dump_int("start", p.second.start);
    f->dump_int("length", p.second.length);
    f->dump_int("client", p.second.client);
    f->dump_int("owner", p.second.owner);
    f->dump_int("pid", p.second.pid);
    f->dump_int("type", p.second.type);
    f->close_section();
  }
  f->dump_int("client_held_lock_counts", client_held_lock_counts.size());
  for (auto &p : client_held_lock_counts) {
    f->open_object_section("client");
    f->dump_int("client_id", p.first.v);
    f->dump_int("count", p.second);
    f->close_section();
  }
}


std::list<ceph_lock_state_t> ceph_lock_state_t::generate_test_instances() {
  std::list<ceph_lock_state_t> ls;
  ls.push_back(ceph_lock_state_t(NULL, 0));
  ls.push_back(ceph_lock_state_t(NULL, 1));
  ls.back().held_locks.insert(std::make_pair(1, ceph_filelock()));
  ls.back().waiting_locks.insert(std::make_pair(1, ceph_filelock()));
  ls.back().client_held_lock_counts.insert(std::make_pair(1, 1));
  ls.back().client_waiting_lock_counts.insert(std::make_pair(1, 1));
  return ls;
}

// 检查原申请是否仍在等待，供服务端区分正常重试和已被中断的请求。
bool ceph_lock_state_t::is_waiting(const ceph_filelock &fl) const
{
  // 跳过起点更早的等待项，即使范围相交也不能代替原申请。
  auto p = waiting_locks.lower_bound(fl.start);
  // 同一起始偏移可以有多条等待，逐条核对。
  while (p != waiting_locks.end()) {
    // 越过目标起点即可确定原申请不在表中。
    if (p->second.start > fl.start)
      return false;
    // 不比较锁模式，使解锁操作也能按相同范围和身份找到待取消项。
    if (p->second.length == fl.length &&
	ceph_filelock_owner_equal(p->second, fl))
      return true;
    // 当前记录属于其他范围或持有者，继续查同起点的下一条。
    ++p;
  }
  // 扫描到表尾仍未命中，调用者不能据此认定已授锁。
  return false;
}

// 取消或授锁时同步撤销原等待项及其客户端计数。
void ceph_lock_state_t::remove_waiting(const ceph_filelock& fl)
{
  // 从目标起始字节开始查找，避免删除只与申请部分重叠的等待。
  for (auto p = waiting_locks.lower_bound(fl.start);
       p != waiting_locks.end(); ) {
    // 同起点记录已经查完，未命中时保持两张索引不变。
    if (p->second.start > fl.start)
      break;
    // 沿用等待检查的匹配条件，解锁请求本身无需带原锁模式。
    if (p->second.length == fl.length &&
	ceph_filelock_owner_equal(p->second, fl)) {
      // 只有 POSIX 规则在进程内另有一份等待索引。
      if (type == CEPH_LOCK_FCNTL) {
	// 用表内原锁而非传入的解锁标志查全局键，必须先于本地删除。
	remove_global_waiting(p->second, this);
      }
      // 删除本地记录后迭代器失效，本次不再继续扫描。
      waiting_locks.erase(p);
      // 只扣除此次命中的一条等待。
      --client_waiting_lock_counts[(client_t)fl.client];
      // 最后一条等待消失后移除客户端键，后续清理可跳过等待表。
      if (!client_waiting_lock_counts[(client_t)fl.client]) {
        client_waiting_lock_counts.erase((client_t)fl.client);
      }
      break;
    }
    // 同起点的其他申请保持原样。
    ++p;
  }
}

// 从本次受阻申请出发，沿持有者的其他等待检查能否回到起始持有者。
bool ceph_lock_state_t::is_deadlock(const ceph_filelock& fl,
				    list<multimap<uint64_t, ceph_filelock>::iterator>&
				      overlapping_locks,
				    const ceph_filelock *first_fl, unsigned depth) const
{
  ldout(cct,15) << "is_deadlock " << fl << dendl;

  // only for posix lock
  // FLOCK 不参与这套 POSIX 等待环检测。
  if (type != CEPH_LOCK_FCNTL)
    return false;

  // find conflict locks' owners
  // 用有序集合将同一持有者造成的多处阻塞归为一个追踪目标。
  std::set<ceph_filelock> lock_owners;
  // 输入已剔除本次申请者自己的区间，逐段判断是否真的阻塞。
  for (auto p = overlapping_locks.begin();
       p != overlapping_locks.end();
       ++p) {

    // 两把共享锁可以共存，不能由范围相交推导出等待依赖。
    if (fl.type == CEPH_LOCK_SHARED &&
	(*p)->second.type == CEPH_LOCK_SHARED)
      continue;

    // circle detected
    // 递归中遇到最初申请者持有的冲突锁，新增等待就会闭环。
    if (first_fl && ceph_filelock_owner_equal(*first_fl, (*p)->second)) {
      ldout(cct,15) << " detect deadlock" << dendl;
      return true;
    }

    // 在副本上构造持有者的最小查找键，保留原持锁区间。
    ceph_filelock tmp = (*p)->second;
    // 清零身份以外的排序字段，使下界能覆盖此人所有等待范围和模式。
    tmp.start = 0;
    tmp.length = 0;
    tmp.type = 0;
    // 同一人即使持有多个冲突段，也只展开一次等待表。
    lock_owners.insert(tmp);
  }

  // 本层未见闭环且已达深度上限就停止，不能据此排除更长的环。
  if (depth >= MAX_DEADLK_DEPTH)
    return false;

  // 首次调用固定原申请，后续递归始终对照这一持有者。
  first_fl = first_fl ? first_fl : &fl;
  // 逐个追踪阻塞当前申请的持有者。
  for (auto p = lock_owners.begin();
       p != lock_owners.end();
       ++p) {
    ldout(cct,15) << " conflict lock owner " << *p << dendl;
    // if conflict lock' owner is waiting for other lock?
    // 从该身份的最小键开始，查找它在本进程管理的文件上等待的锁。
    for (auto q = global_waiting_locks.lower_bound(*p);
	 q != global_waiting_locks.end();
	 ++q) {
      // 全局表按持有者优先排序，身份改变即可结束本组查找。
      if (!ceph_filelock_owner_equal(q->first, *p))
	break;

      list<multimap<uint64_t, ceph_filelock>::iterator>
	_overlapping_locks, _self_overlapping_locks;
      // 等待项可能属于另一文件，必须在该文件的持锁表中找阻塞者。
      ceph_lock_state_t& state = *(q->second);
      // 重新检查当前交集，等待登记后原有冲突可能已解除。
      if (state.get_overlapping_locks(q->first, _overlapping_locks)) {
	// 同一持有者可替换自身锁，不能把自身重叠段当作下一条依赖。
	state.split_by_owner(q->first, _overlapping_locks, _self_overlapping_locks);
      }
      // 仍有其他持有者时才继续追踪，并在下一层排除共享之间的兼容情况。
      if (!_overlapping_locks.empty()) {
	// 任一分支回到起始持有者就向上报告死锁。
	if (is_deadlock(q->first, _overlapping_locks, first_fl, depth + 1))
	  return true;
      }
    }
  }
  // 所有已展开的分支均未发现回到起点的依赖。
  return false;
}

// 在首次允许阻塞且未检出死锁时保存申请，回调由服务端另行登记。
void ceph_lock_state_t::add_waiting(const ceph_filelock& fl)
{
  // 保留原始起点和长度，重试或取消时按此范围定位。
  waiting_locks.insert(pair<uint64_t, ceph_filelock>(fl.start, fl));
  // 一个客户端可能同时等待多个区间，按记录累计。
  ++client_waiting_lock_counts[(client_t)fl.client];
  // 仅 FCNTL 需要让其他文件上的申请看到这条依赖。
  if (type == CEPH_LOCK_FCNTL) {
    // 全局键按持有者排序，值指回本表以便查询实际冲突。
    global_waiting_locks.insert(pair<ceph_filelock,ceph_lock_state_t*>(fl, this));
  }
}

// 先排除他人的冲突，再改写自身区间，返回值表示本次是否已经授锁。
// 服务端用 replay 标记曾经等待的请求，唤醒后重新取得 inode 的 flocklock 排他锁再试。
bool ceph_lock_state_t::add_lock(ceph_filelock& new_lock,
                                 bool wait_on_fail, bool replay,
				 bool *deadlock)
{
  ldout(cct,15) << "add_lock " << new_lock << dendl;
  // 默认未授予，排队或检出死锁都不会将结果改为成功。
  bool ret = false;
  // 分别保存重叠段、自身重叠段和可合并邻段的迭代器。
  list<multimap<uint64_t, ceph_filelock>::iterator>
    overlapping_locks, self_overlapping_locks, neighbor_locks;

  // first, get any overlapping locks and split them into owned-by-us and not
  // 一次扫描同时收集交集与邻段，只有邻段时返回值仍为假。
  if (get_overlapping_locks(new_lock, overlapping_locks, &neighbor_locks)) {
    ldout(cct,15) << "got overlapping lock, splitting by owner" << dendl;
    // 自身的旧锁可以转换模式，先移出冲突候选，暂不修改持锁表。
    split_by_owner(new_lock, overlapping_locks, self_overlapping_locks);
  }
  // 剩下的每个重叠段都属于其他持有者。
  if (!overlapping_locks.empty()) { //overlapping locks owned by others :(
    // 独占申请与他人的任何持锁模式都冲突。
    if (CEPH_LOCK_EXCL == new_lock.type) {
      //can't set, we want an exclusive
      ldout(cct,15) << "overlapping lock, and this lock is exclusive, can't set"
              << dendl;
      // 非阻塞申请直接失败，重试沿用已有等待记录，只有首次阻塞才登记。
      if (wait_on_fail && !replay) {
	// 登记前检查新增依赖是否成环，避免将死锁请求留在等待表。
	if (is_deadlock(new_lock, overlapping_locks))
	  // 调用方在允许等待时提供结果指针，服务端据此返回死锁错误。
	  *deadlock = true;
	else
	  // 未发现环时保留原申请，等待外层释放请求锁并挂起。
	  add_waiting(new_lock);
      }
    } else { //shared lock, check for any exclusive locks blocking us
      // 共享申请只需排除他人的独占段。
      if (contains_exclusive_lock(overlapping_locks)) { //blocked :(
        ldout(cct,15) << " blocked by exclusive lock in overlapping_locks" << dendl;
	// 已在等待的请求即使再次受阻也不重复增加计数。
	if (wait_on_fail && !replay) {
	  // 追踪时会跳过兼容的共享段，以免误报死锁。
	  if (is_deadlock(new_lock, overlapping_locks))
	    // 标记死锁后不再为这次申请建立等待依赖。
	    *deadlock = true;
	  else
	    // 首次受阻且可以等待，记录共享申请供后续重试。
	    add_waiting(new_lock);
	}
      } else {
        //yay, we can insert a shared lock
        ldout(cct,15) << "inserting shared lock" << dendl;
        // 趁范围尚未被合并改写，先按原申请撤销等待。
        remove_waiting(new_lock);
        // 只调整自己的区间，其他持有者的共享段继续有效。
        adjust_locks(self_overlapping_locks, new_lock, neighbor_locks);
        // 用调整后的起点建键，避免向左合并后仍按旧偏移查找。
        held_locks.insert(pair<uint64_t, ceph_filelock>(new_lock.start, new_lock));
        // 持锁表已有新段，允许外层按成功应答。
        ret = true;
      }
    }
  } else { //no overlapping locks except our own
    // 没有他人重叠时也可能是重试成功，先清掉原等待。
    remove_waiting(new_lock);
    // 即使无交集也要合并同一持有者相邻的同模式锁。
    adjust_locks(self_overlapping_locks, new_lock, neighbor_locks);
    ldout(cct,15) << "no conflicts, inserting " << new_lock << dendl;
    // 将转换或合并后的最终区间写入持锁表。
    held_locks.insert(pair<uint64_t, ceph_filelock>
                      (new_lock.start, new_lock));
    ret = true;
  }
  // 两条成功路径均只插入一个最终段，旧段增减已在调整时记账。
  if (ret) {
    ++client_held_lock_counts[(client_t)new_lock.client];
  }
  // 返回假时服务端结合死锁标志和等待选项决定应答或挂起。
  return ret;
}

// 为查询请求填入首个阻塞段或解锁标志，持锁表和等待表都不变。
void ceph_lock_state_t::look_for_lock(ceph_filelock& testing_lock)
{
  list<multimap<uint64_t, ceph_filelock>::iterator> overlapping_locks,
    self_overlapping_locks;
  // 只看已授予区间，排队中的申请不参与查询。
  if (get_overlapping_locks(testing_lock, overlapping_locks)) {
    // 查询者可替换自己的锁，因此只保留其他持有者作为阻塞候选。
    split_by_owner(testing_lock, overlapping_locks, self_overlapping_locks);
  }
  // 即使存在他人重叠，也要结合申请模式决定结果。
  if (!overlapping_locks.empty()) { //somebody else owns overlapping lock
    // 独占申请被任意重叠段阻塞，返回按起点排列的首条记录。
    if (CEPH_LOCK_EXCL == testing_lock.type) { //any lock blocks it
      testing_lock = (*overlapping_locks.begin())->second;
    } else {
      ceph_filelock *blocking_lock;
      // 共享申请需要在候选中继续寻找独占持有者。
      if ((blocking_lock = contains_exclusive_lock(overlapping_locks))) {
        // 复制完整阻塞记录，供服务端编码范围、身份和模式。
        testing_lock = *blocking_lock;
      } else { //nothing blocking!
        // 他人只有共享锁，保留查询范围并标记没有冲突。
        testing_lock.type = CEPH_LOCK_UNLOCK;
      }
    }
    // 已确定查询结果，避免下方默认值覆盖阻塞信息。
    return;
  }
  //if we get here, only our own locks block
  // 没有交集或只有自己的锁，均可报告无冲突。
  testing_lock.type = CEPH_LOCK_UNLOCK;
}

// 从自身持锁范围中扣除解锁区间，外层负责调度等待者重新判断冲突。
void ceph_lock_state_t::remove_lock(ceph_filelock removal_lock)
{
  list<multimap<uint64_t, ceph_filelock>::iterator> overlapping_locks,
    self_overlapping_locks;
  // 找出相交的已授予区间，没有交集时后面的循环自然为空。
  if (get_overlapping_locks(removal_lock, overlapping_locks)) {
    ldout(cct,15) << "splitting by owner" << dendl;
    // 只允许修改同一持有者的锁，即使他人的共享段与解锁范围完全相同。
    split_by_owner(removal_lock, overlapping_locks, self_overlapping_locks);
  } else ldout(cct,15) << "attempt to remove lock at " << removal_lock.start
                 << " but no locks there!" << dendl;
  // 零长度表示从起点一直解锁到文件末尾，不能使用普通末字节公式判断右界。
  bool remove_to_end = (0 == removal_lock.length);
  uint64_t removal_start = removal_lock.start;
  // 有限区间的终点包含在解锁范围内，右侧残段从下一字节开始。
  uint64_t removal_end = removal_start + removal_lock.length - 1;
  __s64 old_lock_client = 0;
  ceph_filelock *old_lock;

  ldout(cct,15) << "examining " << self_overlapping_locks.size()
          << " self-overlapping locks for removal" << dendl;
  // 逐段处理自身交集，新插入的残段不在本轮候选中。
  for (list<multimap<uint64_t, ceph_filelock>::iterator>::iterator
         iter = self_overlapping_locks.begin();
       iter != self_overlapping_locks.end();
       ++iter) {
    ldout(cct,15) << "self overlapping lock " << (*iter)->second << dendl;
    old_lock = &(*iter)->second;
    // 旧锁也可能没有固定终点，需要单独保留它的尾部语义。
    bool old_lock_to_end = (0 == old_lock->length);
    uint64_t old_lock_end = old_lock->start + old_lock->length - 1;
    // 先保存客户端号，删除表项后不能再通过旧锁指针记账。
    old_lock_client = old_lock->client;
    // 解锁延伸到文件末尾时不会留下右段。
    if (remove_to_end) {
      // 旧段开始得更早，只缩短长度即可保留左段和原索引键。
      if (old_lock->start < removal_start) {
        old_lock->length = removal_start - old_lock->start;
      } else {
        ldout(cct,15) << "erasing " << (*iter)->second << dendl;
        // 旧段被完全覆盖，删除记录并扣掉一个持锁段。
        held_locks.erase(*iter);
        --client_held_lock_counts[old_lock_client];
      }
    // 有限解锁截断无固定终点的旧锁，右侧仍要延伸到文件末尾。
    } else if (old_lock_to_end) {
      // 复制旧锁保留持有者、模式和零长度编码。
      ceph_filelock append_lock = *old_lock;
      // 跳过最后一个被解锁的字节，为右段设置新起点。
      append_lock.start = removal_end+1;
      // 起点改变需要新建索引项，不能仅改旧记录的值。
      held_locks.insert(pair<uint64_t, ceph_filelock>
                        (append_lock.start, append_lock));
      // 右段单独计数，原段是否保留取决于左侧是否还有字节。
      ++client_held_lock_counts[(client_t)old_lock->client];
      // 左侧没有残留时删掉旧项，否则原地缩短为左段。
      if (old_lock->start >= removal_start) {
        ldout(cct,15) << "erasing " << (*iter)->second << dendl;
        held_locks.erase(*iter);
        --client_held_lock_counts[old_lock_client];
      } else old_lock->length = removal_start - old_lock->start;
    } else {
      // 两段都有界时，先判断是否有超过解锁终点的字节。
      if (old_lock_end  > removal_end) {
        ceph_filelock append_lock = *old_lock;
        // 右段从解锁终点之后开始，末字节仍是原锁末字节。
        append_lock.start = removal_end + 1;
        append_lock.length = old_lock_end - append_lock.start + 1;
        // 以新起点插入右段，保留原锁的身份和模式。
        held_locks.insert(pair<uint64_t, ceph_filelock>
                          (append_lock.start, append_lock));
        // 中间挖去一段可能使一条持锁记录变成两条。
        ++client_held_lock_counts[(client_t)old_lock->client];
      }
      // 旧起点在解锁范围之前时复用原项保存左段。
      if (old_lock->start < removal_start) {
        old_lock->length = removal_start - old_lock->start;
      } else {
        ldout(cct,15) << "erasing " << (*iter)->second << dendl;
        // 没有左段时移除原项，右段若存在已单独入表。
        held_locks.erase(*iter);
        --client_held_lock_counts[old_lock_client];
      }
    }
    // 客户端最后一段被删后去掉计数键，使空表判断与持锁表一致。
    if (!client_held_lock_counts[old_lock_client]) {
      client_held_lock_counts.erase(old_lock_client);
    }
  }
}

// 客户端能力清理时撤销该客户端所有持锁和等待，向 inode 报告是否释放了持锁。
bool ceph_lock_state_t::remove_all_from (client_t client)
{
  bool cleared_any = false;
  // 计数表无此客户端时跳过按偏移组织的整张持锁表。
  if (client_held_lock_counts.count(client)) {
    multimap<uint64_t, ceph_filelock>::iterator iter = held_locks.begin();
    // 同一客户端的多个持有者和区间可能分散在不同起点。
    while (iter != held_locks.end()) {
      // 以客户端为清理单位，无需逐个匹配进程或 owner。
      if ((client_t)iter->second.client == client) {
	// 先推进迭代器再删旧项，避免继续访问失效迭代器。
	held_locks.erase(iter++);
      } else
	++iter;
    }
    // 全部持锁段已删，可直接移除该客户端的汇总计数。
    client_held_lock_counts.erase(client);
    // 释放持锁可能解除他人的阻塞，通知调用方取出等待回调。
    cleared_any = true;
  }

  // 客户端即使从未拿到锁也可能有等待项，需独立清理。
  if (client_waiting_lock_counts.count(client)) {
    multimap<uint64_t, ceph_filelock>::iterator iter = waiting_locks.begin();
    // 遍历所有起点，撤销此客户端尚未成功的申请。
    while (iter != waiting_locks.end()) {
      // 跳过其他客户端，保留它们的阻塞关系。
      if ((client_t)iter->second.client != client) {
	++iter;
	continue;
      }
      // POSIX 等待项还被其他文件的死锁检测引用。
      if (type == CEPH_LOCK_FCNTL) {
	// 先用仍有效的原记录摘除跨文件依赖。
	remove_global_waiting(iter->second, this);
      }
      // 删除等待项并保留下轮位置，不改变持锁释放标志。
      waiting_locks.erase(iter++);
    }
    // 所有等待均已撤销，清除对应的汇总键。
    client_waiting_lock_counts.erase(client);
  }
  // 只删除等待项时返回假，调用方不会仅因此唤醒其他请求。
  return cleared_any;
}

// 授锁前把自身重叠段和邻段整理到新范围中，旧表项的增减在此记账。
void ceph_lock_state_t::adjust_locks(list<multimap<uint64_t, ceph_filelock>::iterator> old_locks,
                  ceph_filelock& new_lock,
                  list<multimap<uint64_t, ceph_filelock>::iterator>
                  neighbor_locks)
{
  ldout(cct,15) << "adjust_locks" << dendl;
  // 记录传入时是否一直锁到文件末尾，零长度不能按空区间处理。
  bool new_lock_to_end = (0 == new_lock.length);
  __s64 old_lock_client = 0;
  ceph_filelock *old_lock;
  // 逐个处理自身重叠段，前一轮合并后的新范围会传给下一轮。
  for (list<multimap<uint64_t, ceph_filelock>::iterator>::iterator
         iter = old_locks.begin();
       iter != old_locks.end();
       ++iter) {
    old_lock = &(*iter)->second;
    ldout(cct,15) << "adjusting lock: " << *old_lock << dendl;
    // 区分无固定上界的旧锁，避免直接使用其算术终点。
    bool old_lock_to_end = (0 == old_lock->length);
    uint64_t old_lock_start = old_lock->start;
    uint64_t old_lock_end = old_lock->start + old_lock->length - 1;
    // 每轮重新读取可能已向左右扩展的新范围。
    uint64_t new_lock_start = new_lock.start;
    uint64_t new_lock_end = new_lock.start + new_lock.length - 1;
    // 删除旧项前保存计数键，后续不依赖已释放的表节点。
    old_lock_client = old_lock->client;
    // 只要一方延伸到文件末尾，就单独处理合并或截断。
    if (new_lock_to_end || old_lock_to_end) {
      //special code path to deal with a length set at 0
      ldout(cct,15) << "one lock extends forever" << dendl;
      // 模式相同可用一个无固定上界的区间覆盖两段。
      if (old_lock->type == new_lock.type) {
        //just unify them in new lock, remove old lock
        ldout(cct,15) << "same lock type, unifying" << dendl;
        // 取较早起点，确保原先锁住的左侧字节仍在范围内。
        new_lock.start = (new_lock_start < old_lock_start) ? new_lock_start :
          old_lock_start;
        // 以零长度保留延伸到文件末尾的语义。
        new_lock.length = 0;
        // 被合并的旧段立即扣账，新段由调用者统一插入。
        held_locks.erase(*iter);
        --client_held_lock_counts[old_lock_client];
      } else { //not same type, have to keep any remains of old lock around
        ldout(cct,15) << "shrinking old lock" << dendl;
        // 模式不同时，新锁只替换覆盖到的字节。
        if (new_lock_to_end) {
          // 新锁延伸到末尾，旧锁最多能保留起点之前的一段。
          if (old_lock_start < new_lock_start) {
            old_lock->length = new_lock_start - old_lock_start;
          } else {
            // 没有左侧残段就删除完全被替换的旧锁。
            held_locks.erase(*iter);
            --client_held_lock_counts[old_lock_client];
          }
        } else { //old lock extends past end of new lock
          // 旧锁无固定终点而新锁有限，复制原模式和零长度作为右段。
          ceph_filelock appended_lock = *old_lock;
          // 新锁末字节仍属新模式，右段从下一字节恢复旧模式。
          appended_lock.start = new_lock_end + 1;
          // 右段起点改变，需要单独插入并计数。
          held_locks.insert(pair<uint64_t, ceph_filelock>
                            (appended_lock.start, appended_lock));
          ++client_held_lock_counts[(client_t)old_lock->client];
          // 左段存在时复用原键，否则旧节点已被右段替代。
          if (old_lock_start < new_lock_start) {
            old_lock->length = new_lock_start - old_lock_start;
          } else {
            // 删除不再覆盖任何左侧字节的原项并抵消其计数。
            held_locks.erase(*iter);
            --client_held_lock_counts[old_lock_client];
          }
        }
      }
    } else {
      // 两段都有界且同模式时取并集，异模式则保留两侧未覆盖部分。
      if (old_lock->type == new_lock.type) { //just merge them!
        ldout(cct,15) << "merging locks, they're the same type" << dendl;
        // 并集从两段中较早的起点开始。
        new_lock.start = (old_lock_start < new_lock_start ) ? old_lock_start :
          new_lock_start;
        // 选取较晚的末字节，注意此处用 int 接收宽偏移。
        int new_end = (new_lock_end > old_lock_end) ? new_lock_end :
          old_lock_end;
        // 闭区间长度包含末字节，故偏移差还要加一。
        new_lock.length = new_end - new_lock.start + 1;
        ldout(cct,15) << "erasing lock " << (*iter)->second << dendl;
        // 并集稍后才插入，先移除已被吸收的旧段。
        held_locks.erase(*iter);
        --client_held_lock_counts[old_lock_client];
      } else { //we'll have to update sizes and maybe make new locks
        ldout(cct,15) << "locks aren't same type, changing sizes" << dendl;
        // 旧模式延伸到新范围右侧时，先复制右段再改写原项。
        if (old_lock_end > new_lock_end) { //add extra lock after new_lock
          ceph_filelock appended_lock = *old_lock;
          // 从新范围后的首字节到旧末字节计算剩余长度。
          appended_lock.start = new_lock_end + 1;
          appended_lock.length = old_lock_end - appended_lock.start + 1;
          // 为右段建立独立的偏移键并增加持锁段数。
          held_locks.insert(pair<uint64_t, ceph_filelock>
                            (appended_lock.start, appended_lock));
          ++client_held_lock_counts[(client_t)old_lock->client];
        }
        // 左侧有剩余时只需缩短原项，起点不变。
        if (old_lock_start < new_lock_start) {
          old_lock->length = new_lock_start - old_lock_start;
        } else { //old_lock starts inside new_lock, so remove it
          //if it extended past new_lock_end it's been replaced
          // 左侧没有剩余，删除原项不会影响已另存的右段。
          held_locks.erase(*iter);
          --client_held_lock_counts[old_lock_client];
        }
      }
    }
    // 本轮删除了最后一段时先清掉计数键，调用者插入最终段时再计数。
    if (!client_held_lock_counts[old_lock_client]) {
      client_held_lock_counts.erase(old_lock_client);
    }
  }

  //make sure to coalesce neighboring locks
  // 再检查只相邻而不重叠的自身锁，消除连续同模式区间之间的分界。
  for (list<multimap<uint64_t, ceph_filelock>::iterator>::iterator
         iter = neighbor_locks.begin();
       iter != neighbor_locks.end();
       ++iter) {
    old_lock = &(*iter)->second;
    // 邻段合并后会删除旧节点，提前保存它的客户端号。
    old_lock_client = old_lock->client;
    ldout(cct,15) << "lock to coalesce: " << *old_lock << dendl;
    /* because if it's a neighboring lock there can't be any self-overlapping
       locks that covered it */
    // 相邻但模式不同的区间要分别保留。
    if (old_lock->type == new_lock.type) { //merge them
      // 新锁无固定终点时，同模式邻段只能在左侧。
      if (0 == new_lock.length) {
        // 左邻段的下一字节必须是新起点，否则触发下方的不变量检查。
        if (old_lock->start + old_lock->length == new_lock.start) {
          // 向左扩展只改起点，保持新锁长度为零。
          new_lock.start = old_lock->start;
        } else ceph_abort(); /* if there's no end to new_lock, the neighbor
                             HAS TO be to left side */
      // 旧锁无固定终点时只能作为右邻段。
      } else if (0 == old_lock->length) {
        // 确认首尾相接后将新锁也扩展到文件末尾，否则中止。
        if (new_lock.start + new_lock.length == old_lock->start) {
          new_lock.length = 0;
        } else ceph_abort(); //same as before, but reversed
      } else {
        // 有限左邻段并入时同时前移起点并累加长度。
        if (old_lock->start + old_lock->length == new_lock.start) {
          new_lock.start = old_lock->start;
          new_lock.length = old_lock->length + new_lock.length;
        // 有限右邻段并入时起点不变，只增加长度。
        } else if (new_lock.start + new_lock.length == old_lock->start) {
          new_lock.length = old_lock->length + new_lock.length;
        }
      }
      // 同模式邻段已归入新范围，移除它原有的记录和计数。
      held_locks.erase(*iter);
      --client_held_lock_counts[old_lock_client];
    }
    // 合并掉最后一条旧记录时清除空计数。
    if (!client_held_lock_counts[old_lock_client]) {
      client_held_lock_counts.erase(old_lock_client);
    }
  }
}

// 尝试取起点下界或其前驱，此辅助函数未用于下方的反向交集扫描。
multimap<uint64_t, ceph_filelock>::iterator
ceph_lock_state_t::get_lower_bound(uint64_t start,
                                   multimap<uint64_t, ceph_filelock>& lock_map)
{
   // 先定位第一个起点不小于目标偏移的节点。
   multimap<uint64_t, ceph_filelock>::iterator lower_bound =
     lock_map.lower_bound(start);
   // 此处先读取键，若下界为尾迭代器则后面的检查无法保护这次访问。
   if ((lower_bound->first != start)
       && (start != 0)
       && (lower_bound != lock_map.begin())) --lower_bound;
   if (lock_map.end() == lower_bound)
     ldout(cct,15) << "get_lower_dout(15)eturning end()" << dendl;
   else ldout(cct,15) << "get_lower_bound returning iterator pointing to "
                << lower_bound->second << dendl;
   // 返回候选位置本身，不检查它是否覆盖目标字节。
   return lower_bound;
 }

// 为逆序扫描选取起点不超过指定末端的最后一项，仍须由调用方筛选。
multimap<uint64_t, ceph_filelock>::iterator
ceph_lock_state_t::get_last_before(uint64_t end,
                                   multimap<uint64_t, ceph_filelock>& lock_map)
{
  // 上界跳过所有与末端同起点的项，回退后可从其中最后一项开始。
  multimap<uint64_t, ceph_filelock>::iterator last =
    lock_map.upper_bound(end);
  // 无前驱时保留首迭代器，非空表的首项也可能在查询范围右侧。
  if (last != lock_map.begin()) --last;
  if (lock_map.end() == last)
    ldout(cct,15) << "get_last_before returning end()" << dendl;
  else ldout(cct,15) << "get_last_before returning iterator pointing to "
               << last->second << dendl;
  return last;
}

// 判断候选锁与给定字节闭区间是否至少共享一个字节。
bool ceph_lock_state_t::share_space(
    multimap<uint64_t, ceph_filelock>::iterator& iter,
    uint64_t start, uint64_t end)
{
  // 候选起点落在范围内即可命中，更早开始的锁则须覆盖查询起点或延伸到末尾。
  bool ret = ((iter->first >= start && iter->first <= end) ||
              ((iter->first < start) &&
               (((iter->first + iter->second.length - 1) >= start) ||
                (0 == iter->second.length))));
  ldout(cct,15) << "share_space got start: " << start << ", end: " << end
          << ", lock: " << iter->second << ", returning " << ret << dendl;
  return ret;
}

// 反向扫描持锁表，分别输出真正相交的锁与可供合并的自身邻段。
bool ceph_lock_state_t::get_overlapping_locks(const ceph_filelock& lock,
                           list<multimap<uint64_t,
                               ceph_filelock>::iterator> & overlaps,
                           list<multimap<uint64_t,
                               ceph_filelock>::iterator> *self_neighbors)
{
  ldout(cct,15) << "get_overlapping_locks" << dendl;
  // create a lock starting one earlier and ending one later
  // to check for neighbors
  // 另造扩展范围识别邻段，不扩大实际冲突范围。
  ceph_filelock neighbor_check_lock = lock;
  // 起点非零时可以向左多查一个字节。
  if (neighbor_check_lock.start != 0) {
    neighbor_check_lock.start = neighbor_check_lock.start - 1;
    // 有限段左移后增加两字节以同时覆盖右邻，零长度仍延伸到末尾。
    if (neighbor_check_lock.length)
      neighbor_check_lock.length = neighbor_check_lock.length + 2;
  } else {
    // 起点已在文件开头时只需扩展有限段的右界。
    if (neighbor_check_lock.length)
      neighbor_check_lock.length = neighbor_check_lock.length + 1;
  }
  //find the last held lock starting at the point after lock
  uint64_t endpoint = lock.start;
  // 有限段从末字节之后开始反查，才能包含恰好相接的右邻。
  if (lock.length) {
    endpoint += lock.length;
  } else {
    // 无固定上界时从最大偏移开始，不能漏掉更晚起始的持锁段。
    endpoint = uint64_t(-1); // max offset
  }
  // 定位最右候选，实际是否重叠仍由原始范围决定。
  multimap<uint64_t, ceph_filelock>::iterator iter =
    get_last_before(endpoint, held_locks);
  // 空表直接结束，非空表从候选位置向较小偏移扫描。
  bool cont = iter != held_locks.end();
  while(cont) {
    // 先用未扩展范围判断真实交集，避免把邻接当作阻塞。
    if (share_space(iter, lock)) {
      // 逆序扫描配合头插，查询结果按起点从小到大排列。
      overlaps.push_front(iter);
    // 只有调用方需要邻段且持有者相同时才检查扩展范围。
    } else if (self_neighbors &&
	       ceph_filelock_owner_equal(neighbor_check_lock, iter->second) &&
               share_space(iter, neighbor_check_lock)) {
      // 邻段不参与冲突判断，留给成功授锁后的合并步骤。
      self_neighbors->push_front(iter);
    }
    // 更早的锁若跨过这段独占锁就会与它冲突，因此扫描可在这里停止。
    if ((iter->first < lock.start) && (CEPH_LOCK_EXCL == iter->second.type)) {
      //can't be any more overlapping locks or they'd interfere with this one
      cont = false;
    // 到达首项后停止，避免把迭代器减到表头之前。
    } else if (held_locks.begin() == iter) cont = false;
    else --iter;
  }
  // 仅邻段命中仍返回假，调用者可独立使用邻段列表。
  return !overlaps.empty();
}

// 在等待表中反查相交申请，服务端唤醒走的是 inode 等待队列。
bool ceph_lock_state_t::get_waiting_overlaps(const ceph_filelock& lock,
                                             list<multimap<uint64_t,
                                               ceph_filelock>::iterator>&
                                               overlaps)
{
  ldout(cct,15) << "get_waiting_overlaps" << dendl;
  // 此处直接按长度计算扫描末端，非零起点的零长度请求会算到起点之前。
  multimap<uint64_t, ceph_filelock>::iterator iter =
    get_last_before(lock.start + lock.length - 1, waiting_locks);
  // 等待项之间允许相互冲突，不能套用持锁表的独占段提前终止条件。
  bool cont = iter != waiting_locks.end();
  while(cont) {
    // 只将真实相交项按起点顺序放入结果。
    if (share_space(iter, lock)) overlaps.push_front(iter);
    // 首项会设置停止标志，但本轮仍执行下方的迭代器递减。
    if (waiting_locks.begin() == iter) cont = false;
    --iter;
  }
  // 返回结果列表是否包含等待项，不代表这些申请已可授予。
  return !overlaps.empty();
}

// 按持有者分流候选迭代器，保持持锁表本身不变。
void ceph_lock_state_t::split_by_owner(const ceph_filelock& owner,
                                       list<multimap<uint64_t,
                                           ceph_filelock>::iterator>& locks,
                                       list<multimap<uint64_t,
                                           ceph_filelock>::iterator>&
                                           owned_locks)
{
  // 在候选列表上移动，表内节点仍由原容器持有。
  list<multimap<uint64_t, ceph_filelock>::iterator>::iterator
    iter = locks.begin();
  ldout(cct,15) << "owner lock: " << owner << dendl;
  // 逐一检查交集中的身份，两个输出列表都保持原有次序。
  while (iter != locks.end()) {
    ldout(cct,15) << "comparing to " << (*iter)->second << dendl;
    // 新旧客户端采用与等待表一致的持有者判定规则。
    if (ceph_filelock_owner_equal((*iter)->second, owner)) {
      ldout(cct,15) << "success, pushing to owned_locks" << dendl;
      // 先保留表迭代器供后续裁剪或合并，再移除候选列表节点。
      owned_locks.push_back(*iter);
      // 使用删除后返回的位置继续检查，避免漏掉连续的自身段。
      iter = locks.erase(iter);
    } else {
      ldout(cct,15) << "failure, something not equal in this group "
              << (*iter)->second.client << ":" << owner.client << ","
	      << (*iter)->second.owner << ":" << owner.owner << ","
	      << (*iter)->second.pid << ":" << owner.pid << dendl;
      // 他人的锁留在原列表中，继续检查下一项。
      ++iter;
    }
  }
}

// 为共享申请寻找首个真正阻塞它的独占段。
ceph_filelock *
ceph_lock_state_t::contains_exclusive_lock(list<multimap<uint64_t,
                                               ceph_filelock>::iterator>& locks)
{
  // 按候选列表顺序查找，兼容的共享段直接略过。
  for (list<multimap<uint64_t, ceph_filelock>::iterator>::iterator
         iter = locks.begin();
       iter != locks.end();
       ++iter) {
    // 返回持锁表节点内的地址，调用方须在节点删除前使用。
    if (CEPH_LOCK_EXCL == (*iter)->second.type) return &(*iter)->second;
  }
  // 没有独占段时共享申请可与这些候选共存。
  return NULL;
}

std::ostream& operator<<(std::ostream &out, const ceph_lock_state_t &l) {
  out << "ceph_lock_state_t. held_locks.size()=" << l.held_locks.size()
      << ", waiting_locks.size()=" << l.waiting_locks.size()
      << ", client_held_lock_counts -- " << l.client_held_lock_counts
      << "\n client_waiting_lock_counts -- " << l.client_waiting_lock_counts
      << "\n held_locks -- ";
    for (auto iter = l.held_locks.begin();
         iter != l.held_locks.end();
         ++iter)
      out << iter->second;
    out << "\n waiting_locks -- ";
    for (auto iter =l.waiting_locks.begin();
         iter != l.waiting_locks.end();
         ++iter)
      out << iter->second << "\n";
  return out;
}
