// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Client.h"
#include "Inode.h"
#include "Dentry.h"
#include "Dir.h"
#include "Fh.h"
#include "MetaSession.h"
#include "ClientSnapRealm.h"
#include "Delegation.h"

#include "mds/flock.h"

using std::dec;
using std::list;
using std::oct;
using std::ostream;
using std::string;

// 回收 inode 时撤销队列和快照目录关联，并检查不能遗留的外部状态。
Inode::~Inode()
{
  // 从延迟归还队列摘除，防止定时扫描再访问本对象。
  delay_cap_item.remove_myself();
  // 移除会话脏链上的内嵌节点。
  dirty_cap_item.remove_myself(); 
  // 解除快照域到本对象的反向链接。
  snaprealm_item.remove_myself();

  // 仅虚拟快照目录持有真实目录引用。
  if (snapdir_parent) {
    // 先允许真实目录再次创建快照目录，再放弃引用。
    snapdir_parent->flags &= ~I_SNAPDIR_OPEN;
    // 通过 InodeRef 把真实目录引用交还客户端。
    snapdir_parent.reset();
  }

  // 只剩 inode_map 引用时 Client::_put_inode 应已释放对象集合，析构阶段无法再完成回写。
  if (!oset.objects.empty()) {
    lsubdout(client->cct, client, 0) << __func__ << ": leftover objects on inode 0x"
      << std::hex << ino << std::dec << dendl;
    // 仍有缓存对象说明回收顺序违反约束。
    ceph_assert(oset.objects.empty());
  }

  // 委托持有能力并可触发回调，必须在销毁前全部归还。
  if (!delegations.empty()) {
    lsubdout(client->cct, client, 0) << __func__ << ": leftover delegations on inode 0x"
      << std::hex << ino << std::dec << dendl;
    // 残留委托属于生命周期错误，不能静默丢弃。
    ceph_assert(delegations.empty());
  }
}

void Inode::print(std::ostream& out) const
{
  out << vino() << "("
      << "faked_ino=" << faked_ino
      << " nref=" << get_nref()
      << " ll_ref=" << ll_ref
      << " cap_refs=" << cap_refs
      << " open=" << open_by_mode
      << " mode=" << oct << mode << dec
      << " size=" << size << "/" << max_size
      << " nlink=" << nlink
      << " btime=" << btime
      << " mtime=" << mtime
      << " ctime=" << ctime
      << " change_attr=" << change_attr
      << " caps=" << ccap_string(caps_issued());
  if (!caps.empty()) {
    out << "(";
    bool first = true;
    for (const auto &pair : caps) {
      if (!first)
        out << ',';
      out << pair.first << '=' << ccap_string(pair.second.issued);
      first = false;
    }
    out << ")";
  }
  if (dirty_caps)
    out << " dirty_caps=" << ccap_string(dirty_caps);
  if (flushing_caps)
    out << " flushing_caps=" << ccap_string(flushing_caps);

  if (flags & I_COMPLETE)
    out << " COMPLETE";

  if (is_file())
    out << " " << oset;

  if (!dentries.empty())
    out << " parents=" << dentries;

  if (is_dir() && has_dir_layout())
    out << " has_dir_layout";

  if (quota.is_enabled())
    out << " " << quota;

  if (optmetadata.size() > 0) {
    out << " " << optmetadata;
  }

  out << ' ' << this << ")";
}


// 沿缓存父链向上回溯，以最远可达的编号为基点拼接路径。
void Inode::make_long_path(filepath& p)
{
  // 缓存里有名字才能继续向上走。
  if (!dentries.empty()) {
    // 多个硬链接只选链首作为本次路径。
    Dentry *dn = get_first_parent();
    // 反向链上的目录项必须仍连着有效父目录。
    ceph_assert(dn->dir && dn->dir->parent_inode);
    // 先构造父路径，再按从根向下的顺序追加本项。
    dn->dir->parent_inode->make_long_path(p);
    // 用目录项名称保留本层链接。
    p.push_dentry(dn->name);
  // 虚拟快照目录没有普通父项，改走快照分量编码。
  } else if (snapdir_parent) {
    // 以真实目录为基点补上快照目录标记。
    make_nosnap_relative_path(p);
  } else
    // 无法继续回溯时直接从当前编号起算。
    p = filepath(ino);
}

// 用直接父目录编号和一个名字构造短路径，供重连等请求使用。
void Inode::make_short_path(filepath& p)
{
  // 有父项时无需递归构造整个祖先路径。
  if (!dentries.empty()) {
    // 与长路径使用同一个首选链接。
    Dentry *dn = get_first_parent();
    // 已脱离父目录的项不能提供短路径基点。
    ceph_assert(dn->dir && dn->dir->parent_inode);
    // 将父编号作为起点，名字作为唯一相对分量。
    p = filepath(dn->name, dn->dir->parent_inode->ino);
  // 虚拟快照目录需要显式表达快照边界。
  } else if (snapdir_parent) {
    // 复用请求路径对虚拟目录的编码规则。
    make_nosnap_relative_path(p);
  } else
    // 没有父项可用时退回自身编号。
    p = filepath(ino);
}

/*
 * make a filepath suitable for mds auth access check:
 */
// 构造供访问检查使用的字符串，并单独报告路径是否完整。
bool Inode::make_path_string(std::string& s)
{
  // 到达客户端挂载根即结束，挂载点自身不追加名字。
  if (client->_get_root_ino(false) == ino) {
    return true;
  // 尚未到根时必须有父链接才能继续。
  } else if (!dentries.empty()) {
    // 选取首选链接，其他硬链接不参与这次检查。
    Dentry *dn = get_first_parent();
    // 校验反向链接仍能到达父目录。
    ceph_assert(dn->dir && dn->dir->parent_inode);
    // 由目录项递归拼接父路径和名称，并传回是否到根。
    return dn->make_path_string(s);
  }

  // 父链中断，调用者不能把已拼出的后缀当作完整路径。
  return false;
}

/*
 * make a filepath suitable for an mds request:
 *  - if we are non-snapped/live, the ino is sufficient, e.g. #1234
 *  - if we are snapped, make filepath relative to first non-snapped parent.
 */
// 为元数据请求保留快照视图，尽可能从当前版本的祖先开始寻址。
void Inode::make_nosnap_relative_path(filepath& p)
{
  // 当前版本可直接由真实编号定位，停止递归。
  if (snapid == CEPH_NOSNAP) {
    p = filepath(ino);
  // 虚拟快照目录需从对应真实目录跨入快照命名空间。
  } else if (snapdir_parent) {
    // 先取得真实目录对应的请求路径。
    snapdir_parent->make_nosnap_relative_path(p);
    string empty;
    // 空分量在请求中标识快照目录边界。
    p.push_dentry(empty);
  // 快照内的普通项通过父链保留快照名称和后续路径。
  } else if (!dentries.empty()) {
    // 每层只跟随首选链接。
    Dentry *dn = get_first_parent();
    // 递归前确保当前链接没有脱离目录。
    ceph_assert(dn->dir && dn->dir->parent_inode);
    // 向上寻找可作为起点的非快照祖先。
    dn->dir->parent_inode->make_nosnap_relative_path(p);
    // 递归返回时依次追加快照名和内部名称。
    p.push_dentry(dn->name);
  } else {
    // 缺失父链时只能退回自身编号，这里没有另行报告断链。
    p = filepath(ino);
  }
}

// 登记打开需求后再处理冲突委托，使等待期间其他申请者能看到本次打开。
void Inode::get_open_ref(int mode)
{
  // 每次打开都增加客户端打开文件计数。
  client->inc_opened_files();
  // 仅在此模式从零变为非零时增加另一项计数。
  if (open_by_mode[mode] == 0) {
    // 同一 inode 首次以不同模式打开也会走到这里。
    client->inc_opened_inodes();
  }
  // 先记入模式计数，召回等待期间可能释放客户端锁。
  open_by_mode[mode]++;
  // 不带写位时允许读委托共存，带写位时等待所有委托归还。
  break_deleg(!(mode & CEPH_FILE_MODE_WR));
}

// 归还指定模式的一次打开，报告该模式是否刚好清零。
bool Inode::put_open_ref(int mode)
{
  //cout << "open_by_mode[" << mode << "] " << open_by_mode[mode] << " -> " << (open_by_mode[mode]-1) << std::endl;
  // 必须与已登记的打开模式匹配，不能创建新计数来抵消关闭。
  auto& ref = open_by_mode.at(mode);
  // 已归零的模式不能再关闭。
  ceph_assert(ref > 0);
  // 每次归还都扣减一次客户端打开文件数。
  client->dec_opened_files();
  // 仅此模式最后一次关闭触发下一步，其他模式可能仍打开。
  if (--ref == 0) {
    // 抵消该模式首次打开时的计数。
    client->dec_opened_inodes();
    // 通知关闭路径可为该模式的最后一次释放发起刷写。
    return true;
  }
  // 同模式仍有持有者。
  return false;
}

// 逐位登记一次操作使用的能力，便于各位独立归还。
void Inode::get_cap_ref(int cap)
{
  int n = 0;
  // 从低位向高位扫描，剩余掩码为空即结束。
  while (cap) {
    // 只给置位的能力增加计数。
    if (cap & 1) {
      // 将移动后的低位还原为原始单比特键。
      int c = 1 << n;
      // 重叠请求分别计数，直到各自归还。
      cap_refs[c]++;
      //cout << "inode " << *this << " get " << cap_string(c) << " " << (cap_refs[c]-1) << " -> " << cap_refs[c] << std::endl;
    }
    // 同步推进剩余掩码和原始位号。
    cap >>= 1;
    n++;
  }
}

// 判断普通使用者是否已释放完指定能力，供同步等待及归还路径共用。
bool Inode::is_last_cap_ref(int c)
{
  // 除缓冲写以外的位必须实际归零。
  if (c != CEPH_CAP_FILE_BUFFER) {
    return cap_refs[c] == 0;
  }

  int nref = 0;
  // 尚未召回的写委托本身保留一份缓冲能力。
  if (is_write_delegated()) {
    // 这份长期持有的引用不代表仍有数据待提交。
    ++nref;
  }

  // 只剩委托占用或完全归零时，普通缓冲写已无剩余引用。
  return cap_refs[c] == nref;
}

// 逐位扣减并返回本次达到最后使用边界的掩码。
int Inode::put_cap_ref(int cap)
{
  // 仅收集本次归还后可以触发收尾的位。
  int last = 0;
  int n = 0;
  // 按与取得引用相同的位序遍历组合掩码。
  while (cap) {
    // 跳过未请求释放的位。
    if (cap & 1) {
      // 用原始位值找回对应计数。
      int c = 1 << n;
      // 无匹配引用时报告错误并中止，避免负计数被当成仍在使用。
      if (cap_refs[c] <= 0) {
	lderr(client->cct) << "put_cap_ref " << ccap_string(c) << " went negative on " << *this << dendl;
	ceph_assert(cap_refs[c] > 0);
      }
      // 先归还本次使用，再判断其他操作是否仍持有。
      --cap_refs[c];
      // 缓冲位还需排除有效写委托保留的那一份。
      if (is_last_cap_ref(c))
        // 合并所有到达边界的位，交给 Client 分别唤醒等待者或推进快照。
        last |= c;
      //cout << "inode " << *this << " put " << cap_string(c) << " " << (cap_refs[c]+1) << " -> " << cap_refs[c] << std::endl;
    }
    // 移至下一位并保持位号对应。
    cap >>= 1;
    n++;
  }
  // 返回位掩码，零表示没有触发任何最后释放动作。
  return last;
}

// 判断是否已有能力来源，供首次关联快照域时使用。
bool Inode::is_any_caps()
{
  // 映射非空即算有记录，此处不检验租期。
  return !caps.empty() || snap_caps;
}

// 以会话代数和有效期共同判定授权能否用于缓存命中。
bool Inode::cap_is_valid(const Cap &cap) const
{
  /*cout << "cap_gen     " << cap->session-> cap_gen << std::endl
    << "session gen " << cap->gen << std::endl
    << "cap expire  " << cap->session->cap_ttl << std::endl
    << "cur time    " << ceph_clock_now(cct) << std::endl;*/
  // 旧代授权和已到截止时刻的会话都不能继续使用。
  if ((cap.session->cap_gen <= cap.gen)
      && (ceph_clock_now() < cap.session->cap_ttl)) {
    return true;
  }
  // 验证失败只拒绝使用，不在查询中删除记录。
  return false;
}

// 汇总有效授权，并从可用集合中排除权威端正在收回的位。
int Inode::caps_issued(int *implemented) const
{
  // 快照能力独立于各 MDS 会话，作为初始集合。
  int c = snap_caps;
  int i = 0;
  // 逐个合并同一 inode 在不同会话中的授权。
  for (const auto &[mds, cap] : caps) {
    // 失效会话的两类位都不纳入并集。
    if (cap_is_valid(cap)) {
      // 当前授权可供新的使用者申请。
      c |= cap.issued;
      // 另行累计仍在实现的位，保留尚未交还的撤销状态。
      i |= cap.implemented;
    }
  }
  // exclude caps issued by non-auth MDS, but are been revoking by
  // the auth MDS. The non-auth MDS should be revoking/exporting
  // these caps, but the message is delayed.
  // 存在权威记录时，以它的撤销状态修正其他副本滞后的授权。
  if (auth_cap)
    // 只剔除权威端仍实现却不再授予的位。
    c &= ~auth_cap->implemented | auth_cap->issued;

  // 只有请求了额外输出的调用者才取得实现位并集。
  if (implemented)
    *implemented = i;
  // 返回修正后的授权集合。
  return c;
}

// 按租约来源刷新对应会话中目录能力的使用顺序。
void Inode::try_touch_cap(mds_rank_t mds)
{
  // 只查已有记录，避免为不存在的 MDS 创建能力。
  auto it = caps.find(mds);
  // 租约命中时对应能力可能已经移除。
  if (it != caps.end()) {
    // 移到会话链尾，降低近期使用的目录能力被回收的机会。
    it->second.touch();
  }
}

/**
 * caps_issued_mask - check whether we have all of the caps in the mask
 * @mask: mask to check against
 * @allow_impl: whether the caller can also use caps that are implemented but not issued
 *
 * This is the bog standard "check whether we have the required caps" operation.
 * Typically, we only check against the capset that is currently "issued".
 * In other words, we ignore caps that have been revoked but not yet released.
 * Also account capability hit/miss stats.
 *
 * Some callers (particularly those doing attribute retrieval) can also make
 * use of the full set of "implemented" caps to satisfy requests from the
 * cache.
 *
 * Those callers should refrain from taking new references to implemented
 * caps!
 */
// 检查整个掩码能否命中，优先使用单个来源，再尝试合并来源。
bool Inode::caps_issued_mask(unsigned mask, bool allow_impl)
{
  // 合并时从快照能力起步，另存有效会话的实现位。
  int c = snap_caps;
  int i = 0;

  // 仅靠快照位已足够时直接返回，无需触碰会话链。
  if ((c & mask) == mask)
    return true;
  // prefer auth cap
  // 权威会话仍有效且独自授予全部所需位时优先命中。
  if (auth_cap &&
      cap_is_valid(*auth_cap) &&
      (auth_cap->issued & mask) == mask) {
    // 只刷新实际满足需求的权威记录。
    auth_cap->touch();
    // 记录本次能力查询命中。
    client->cap_hit();
    return true;
  }
  // try any cap
  // 依次检查各会话，既寻找单独命中的授权也积累部分结果。
  for (auto &pair : caps) {
    Cap &cap = pair.second;
    // 忽略旧代或已过期记录。
    if (cap_is_valid(cap)) {
      // 任一会话覆盖全部位即可提前结束。
      if ((cap.issued & mask) == mask) {
        // 刷新这条独立满足需求的能力。
        cap.touch();
	// 单个会话命中只记一次。
	client->cap_hit();
	return true;
      }
      // 不足以独立命中时保留部分授权供跨会话组合。
      c |= cap.issued;
      // 实现位单独累计，等待调用者明确允许后再使用。
      i |= cap.implemented;
    }
  }

  // 允许读取撤销中缓存的调用者才可扩大候选集合。
  if (allow_impl)
    // 这些额外位只供本次检查，不能据此再取得新引用。
    c |= i;

  // 合并后也必须覆盖每个请求位。
  if ((c & mask) == mask) {
    // bah.. touch them all
    // 组合命中没有记录各位的贡献者，因此刷新全部记录。
    for (auto &pair : caps) {
      // 将对应节点移到各自的会话链尾。
      pair.second.touch();
    }
    // 多个来源合计为一次命中。
    client->cap_hit();
    return true;
  }

  // 所有候选仍不足时记一次未命中。
  client->cap_miss();
  // 返回给调用者决定是否向 MDS 请求补充授权。
  return false;
}

// 从本地引用计数还原当前正在使用的能力集合。
int Inode::caps_used()
{
  int w = 0;
  // 每个键对应一种可独立归还的能力。
  for (const auto &[cap, cnt] : cap_refs)
    // 零计数项仍可留在映射中，不能算在使用中。
    if (cnt)
      w |= cap;
  return w;
}

// 由仍打开的模式推导文件能力需求。
int Inode::caps_file_wanted()
{
  int want = 0;
  // 多个模式的需求取并集，同模式的次数不改变所需位。
  for (const auto &[mode, cnt] : open_by_mode)
    // 跳过最后一个句柄已经关闭的模式。
    if (cnt) {
      // 按模式取得基础需求，Linux 加密只写还需读能力以便读改写。
      want |= ceph_caps_for_mode(mode);

#if defined(__linux__)
      //want Fr cap during fscrypt rmw
      if ((mode == CEPH_FILE_MODE_WR) && fscrypt_ctx) {
        want |= CEPH_CAP_FILE_RD;
      }
#endif
    }
  return want;
}

// 合并打开者的长期需求和进行中操作的临时需求。
int Inode::caps_wanted()
{
  // 即使句柄已关闭，有引用的能力仍要保留。
  int want = caps_file_wanted() | caps_used();
  // 缓冲写还需要文件独占能力来维护本地文件状态。
  if (want & CEPH_CAP_FILE_BUFFER)
    // 补齐独占位后再向上层报告需求。
    want |= CEPH_CAP_FILE_EXCL;
  return want;
}

// 汇总已经告知各 MDS 的需求，供客户端判断是否需要更新。
int Inode::caps_mds_wanted()
{
  int want = 0;
  // 遍历所有记录，读取每个会话所知的掩码。
  for (const auto &pair : caps) {
    // 按位合并，区别于按当前打开模式重新计算。
    want |= pair.second.wanted;
  }
  return want;
}

// 判断是否仍有未交接或未获确认的元数据修改。
int Inode::caps_dirty()
{
  // 同一位可能在刷写期间再次变脏，任一集合包含它都算未完成。
  return dirty_caps | flushing_caps;
}

// 从已有能力记录中挑选续取授权使用的凭据，返回借用指针。
const UserPerm* Inode::get_best_perms()
{
  const UserPerm *perms = NULL;
  // 遍历各会话最后保存的用户身份。
  for (const auto &pair : caps) {
    const UserPerm& iperm = pair.second.latest_perms;
    // 首条记录先作候选，即使用户和组都不匹配。
    if (!perms) { // we don't have any, take what's present
      perms = &iperm;
    // 后续候选优先比较是否为文件属主。
    } else if (iperm.uid() == uid) {
      // 属主和属组都匹配时无需再查。
      if (iperm.gid() == gid) { // we have the best possible, return
	return &iperm;
      }
      // 已匹配属主的候选不会被仅匹配属主的另一条替换。
      if (perms->uid() != uid) { // take uid > gid every time
	perms = &iperm;
      }
    // 只有当前候选不匹配属主时，匹配属组才有机会替换它。
    } else if (perms->uid() != uid && iperm.gid() == gid) {
      perms = &iperm; // a matching gid is better than nothing
    }
  }
  // 没有能力记录则返回空，调用者在发请求前复制所选凭据。
  return perms;
}

// 根据有效的文件属性授权判断能否采用缓存长度。
bool Inode::have_valid_size()
{
  // RD+RDCACHE or WR+WRBUFFER => valid size
  // 实际检查共享位或独占位，具备任一位即可。
  if (caps_issued() & (CEPH_CAP_FILE_SHARED | CEPH_CAP_FILE_EXCL))
    return true;
  // 缺少这两种授权时不能仅凭本地长度判断文件末尾。
  return false;
}

// open Dir for an inode.  if it's not open, allocated it (and pin dentry in memory).
// 首次建立目录缓存时同时固定 inode 和已有父项。
Dir *Inode::open_dir()
{
  // 重复打开直接复用缓存，不重复取得固定引用。
  if (!dir) {
    // 目录缓存反向指向本 inode。
    dir = new Dir(this);
    lsubdout(client->cct, client, 15) << "open_dir " << dir << " on " << this << dendl;
    // 目录不能有多个硬链接，最多只需固定一个父项。
    ceph_assert(dentries.size() < 2); // dirs can't be hard-linked
    // 根或暂未关联父项的目录没有可固定的链接。
    if (!dentries.empty())
      // 使父项在目录缓存存续期间免于淘汰。
      get_first_parent()->get();      // pin dentry
    // 另行固定目录自身，交由 Client::close_dir 配对释放。
    iget();                  // pin inode
  }
  return dir;
}

// 按属主、所属组、其他人的优先顺序选择唯一一组权限位。
bool Inode::check_mode(const UserPerm& perms, unsigned want)
{
  // 属主命中后不再尝试更宽松的组权限。
  if (uid == perms.uid()) {
    // if uid is owner, owner entry determines access
    // 将低三位请求移动到属主权限位置。
    want = want << 6;
  // 非属主的主组或附加组匹配时使用组权限。
  } else if (perms.gid_in_groups(gid)) {
    // if a gid or sgid matches the owning group, group entry determines access
    // 将请求移到中间三位，其余用户保留原始低三位。
    want = want << 3;
  }

  // 所请求的每一位都必须具备，失败由 inode_permission 转为 EACCES。
  return (mode & want) == want;
}

void Inode::dump(Formatter *f) const
{
  f->dump_stream("ino") << ino;
  f->dump_stream("snapid") << snapid;
  if (rdev)
    f->dump_unsigned("rdev", rdev);
  f->dump_stream("ctime") << ctime;
  f->dump_stream("btime") << btime;
  f->dump_stream("mode") << '0' << std::oct << mode << std::dec;
  f->dump_unsigned("uid", uid);
  f->dump_unsigned("gid", gid);
  f->dump_int("nlink", nlink);

  f->dump_unsigned("size", size);
  f->dump_unsigned("max_size", max_size);
  f->dump_unsigned("truncate_seq", truncate_seq);
  f->dump_unsigned("truncate_size", truncate_size);
  f->dump_stream("mtime") << mtime;
  f->dump_stream("atime") << atime;
  f->dump_unsigned("time_warp_seq", time_warp_seq);
  f->dump_unsigned("change_attr", change_attr);

  f->dump_object("layout", layout);
  if (is_dir()) {
    f->open_object_section("dir_layout");
    ::dump(dir_layout, f);
    f->close_section();

    f->dump_bool("complete", flags & I_COMPLETE);
    f->dump_bool("ordered", flags & I_DIR_ORDERED);

    /* FIXME when wip-mds-encoding is merged ***
    f->open_object_section("dir_stat");
    dirstat.dump(f);
    f->close_section();

    f->open_object_section("rstat");
    rstat.dump(f);
    f->close_section();
    */
  }

  f->dump_unsigned("version", version);
  f->dump_unsigned("xattr_version", xattr_version);
  f->dump_unsigned("flags", flags);

  if (is_dir()) {
    f->dump_int("dir_hashed", (int)dir_hashed);
    f->dump_int("dir_replicated", (int)dir_replicated);
    if (dir_replicated) {
      f->open_array_section("dirfrags");
      for (const auto &frag : frag_repmap) {
        f->open_object_section("frags");
        CachedStackStringStream css;
        *css << std::hex << frag.first.value() << "/" << std::dec << frag.first.bits();
        f->dump_string("frag", css->strv());

        f->open_array_section("repmap");
        for (const auto &mds : frag.second) {
          f->dump_int("mds", mds);
        }
        f->close_section();

        f->close_section();
      }
      f->close_section();
    }
  }

  f->open_array_section("caps");
  for (const auto &pair : caps) {
    f->open_object_section("cap");
    if (&pair.second == auth_cap)
      f->dump_int("auth", 1);
    pair.second.dump(f);
    f->close_section();
  }
  f->close_section();
  if (auth_cap)
    f->dump_int("auth_cap", auth_cap->session->mds_num);

  f->dump_stream("dirty_caps") << ccap_string(dirty_caps);
  if (flushing_caps) {
    f->dump_stream("flushings_caps") << ccap_string(flushing_caps);
    f->open_object_section("flushing_cap_tid");
    for (map<ceph_tid_t, int>::const_iterator p = flushing_cap_tids.begin();
	 p != flushing_cap_tids.end();
	 ++p) {
      string n(ccap_string(p->second));
      f->dump_unsigned(n.c_str(), p->first);
    }
    f->close_section();
  }
  f->dump_int("shared_gen", shared_gen);
  f->dump_int("cache_gen", cache_gen);
  if (snap_caps) {
    f->dump_int("snap_caps", snap_caps);
    f->dump_int("snap_cap_refs", snap_cap_refs);
  }

  f->dump_stream("hold_caps_until") << hold_caps_until;

  if (snaprealm) {
    f->open_object_section("snaprealm");
    snaprealm->dump(f);
    f->close_section();
  }
  if (!cap_snaps.empty()) {
    for (const auto &p : cap_snaps) {
      f->open_object_section("cap_snap");
      f->dump_stream("follows") << p.first;
      p.second.dump(f);
      f->close_section();
    }
  }

  // open
  if (!open_by_mode.empty()) {
    f->open_array_section("open_by_mode");
    for (map<int,int>::const_iterator p = open_by_mode.begin(); p != open_by_mode.end(); ++p) {
      f->open_object_section("ref");
      f->dump_int("mode", p->first);
      f->dump_int("refs", p->second);
      f->close_section();
    }
    f->close_section();
  }
  if (!cap_refs.empty()) {
    f->open_array_section("cap_refs");
    for (map<int,int>::const_iterator p = cap_refs.begin(); p != cap_refs.end(); ++p) {
      f->open_object_section("cap_ref");
      f->dump_stream("cap") << ccap_string(p->first);
      f->dump_int("refs", p->second);
      f->close_section();
    }
    f->close_section();
  }

  f->dump_unsigned("reported_size", reported_size);
  if (wanted_max_size != max_size)
    f->dump_unsigned("wanted_max_size", wanted_max_size);
  if (requested_max_size != max_size)
    f->dump_unsigned("requested_max_size", requested_max_size);

  f->dump_int("nref", get_nref());
  f->dump_int("ll_ref", ll_ref);

  if (!dentries.empty()) {
    f->open_array_section("parents");
    for (const auto &&dn : dentries) {
      f->open_object_section("dentry");
      f->dump_stream("dir_ino") << dn->dir->parent_inode->ino;
      f->dump_string("name", dn->name);
      f->close_section();
    }
    f->close_section();
  }
}

void Cap::dump(Formatter *f) const
{
  f->dump_int("mds", session->mds_num);
  f->dump_stream("ino") << inode.ino;
  f->dump_unsigned("cap_id", cap_id);
  f->dump_stream("issued") << ccap_string(issued);
  if (implemented != issued)
    f->dump_stream("implemented") << ccap_string(implemented);
  f->dump_stream("wanted") << ccap_string(wanted);
  f->dump_unsigned("seq", seq);
  f->dump_unsigned("issue_seq", issue_seq);
  f->dump_unsigned("mseq", mseq);
  f->dump_unsigned("gen", gen);
}

void CapSnap::dump(Formatter *f) const
{
  f->dump_stream("ino") << in->ino;
  f->dump_stream("issued") << ccap_string(issued);
  f->dump_stream("dirty") << ccap_string(dirty);
  f->dump_unsigned("size", size);
  f->dump_stream("ctime") << ctime;
  f->dump_stream("mtime") << mtime;
  f->dump_stream("atime") << atime;
  f->dump_int("time_warp_seq", time_warp_seq);
  f->dump_stream("mode") << '0' << std::oct << mode << std::dec;
  f->dump_unsigned("uid", uid);
  f->dump_unsigned("gid", gid);
  if (!xattrs.empty()) {
    f->open_object_section("xattr_lens");
    for (map<string,bufferptr>::const_iterator p = xattrs.begin(); p != xattrs.end(); ++p)
      f->dump_int(p->first.c_str(), p->second.length());
    f->close_section();
  }
  f->dump_unsigned("xattr_version", xattr_version);
  f->dump_int("writing", (int)writing);
  f->dump_int("dirty_data", (int)dirty_data);
  f->dump_unsigned("flush_tid", flush_tid);
}

// 将异步错误广播到当前仍登记在此 inode 上的句柄。
void Inode::set_async_err(int r)
{
  // 不区分由哪个句柄触发回写，各句柄独立消费结果。
  for (const auto &fh : fhs) {
    // 只有一个错误槽，后一次写入覆盖尚未取走的值。
    fh->async_err = r;
  }
}

// 判断是否已有召回尚待归还，阻止在此期间新增委托。
bool Inode::has_recalled_deleg()
{
  // 无委托时没有需要等待的召回。
  if (delegations.empty())
    return false;

  // Either all delegations are recalled or none are. Just check the first.
  // 依赖同批委托的召回状态一致，只检查链首。
  Delegation& deleg = delegations.front();
  // 已发召回仍可能留在链上，直到持有者归还。
  return deleg.is_recalled();
}

// 查找仍有效的写委托，供缓冲引用计数判定使用。
bool Inode::is_write_delegated()
{
  // 空集合没有额外的委托引用需要扣除。
  if (delegations.empty()) {
    return false;
  }

  // 逐个检查类型及是否已发出召回。
  for (auto& deleg : delegations) {
    // 召回中的写委托不再享受缓冲计数豁免。
    if (deleg.is_write_delegated() && !deleg.is_recalled()) {
      return true;
    }
  }

  // 只有读委托或已召回项时返回假。
  return false;
}

// 通知冲突委托的持有者归还，实际等待由调用者决定。
void Inode::recall_deleg(bool skip_read)
{
  // 没有登记项时无需发出通知。
  if (delegations.empty())
    return;

  // Issue any recalls
  // 逐个传递是否保留读委托的策略。
  for (list<Delegation>::iterator d = delegations.begin();
       d != delegations.end(); ++d) {

    Delegation& deleg = *d;
    // 由委托过滤兼容或已召回的项，首次通知后启动超时计时。
    deleg.recall(skip_read);
  }
}

// 判断阻塞当前操作的委托是否已经全部移除。
bool Inode::delegations_broken(bool skip_read)
{
  // 所有委托均已归还，可以继续。
  if (delegations.empty()) {
    lsubdout(client->cct, client, 10) <<
	  __func__ << ": delegations empty on " << *this << dendl;
    return true;
  }

  // 允许读委托共存时不必等待整个链表清空。
  if (skip_read) {
    // 利用写委托要求排他的约束，只需查看首项类型。
    Delegation& deleg = delegations.front();
    lsubdout(client->cct, client, 10) <<
	__func__ << ": read delegs only on " << *this << dendl;
    // 剩余为读委托时放行兼容的打开操作。
    if (deleg.get_type() == CEPH_FILE_MODE_RD) {
	return true;
    }
  }
  lsubdout(client->cct, client, 10) <<
	__func__ << ": not broken" << *this << dendl;
  // 仍有冲突，即使已发召回也必须等待归还。
  return false;
}

// 在客户端锁保护下发起召回并等待冲突解除。
void Inode::break_deleg(bool skip_read)
{
  lsubdout(client->cct, client, 10) <<
	  __func__ << ": breaking delegs on " << *this << dendl;

  // 先通知持有者，让其有机会通过 unset_deleg 归还。
  recall_deleg(skip_read);

  // 唤醒后重新检查，其他委托可能还未归还。
  while (!delegations_broken(skip_read))
    // 登记条件变量后释放客户端锁等待，重新持锁后才返回检查。
    client->wait_on_list(waitfor_deleg);
}

/**
 * set_deleg: request a delegation on an open Fh
 * @fh: filehandle on which to acquire it
 * @type: delegation request type
 * @cb: delegation recall callback function
 * @priv: private pointer to be passed to callback
 *
 * Attempt to acquire a delegation on an open file handle. If there are no
 * conflicts and we have the right caps, allocate a new delegation, fill it
 * out and return 0. Return an error if we can't get one for any reason.
 */
// 尝试用现有授权为已打开句柄建立委托，失败时不排队申请能力。
int Inode::set_deleg(Fh *fh, unsigned type, ceph_deleg_cb_t cb, void *priv)
{
  lsubdout(client->cct, client, 10) <<
	  __func__ << ": inode " << *this << dendl;

  /*
   * 0 deleg timeout means that they haven't been explicitly enabled. Don't
   * allow it, with an unusual error to make it clear.
   */
  // 超时为零表示尚未启用委托，此处的 ETIME 并非一次等待已超时。
  if (!client->get_deleg_timeout())
    return -ETIME;

  // Just say no if we have any recalled delegs still outstanding
  // 已通知但未归还的委托会使本次申请暂时失败。
  if (has_recalled_deleg()) {
    lsubdout(client->cct, client, 10) << __func__ <<
	  ": has_recalled_deleg" << dendl;
    // 待旧委托归还后可重新申请。
    return -EAGAIN;
  }

  // check vs. currently open files on this inode
  // 先检查打开模式冲突，再检查当前能力。
  switch (type) {
  case CEPH_DELEGATION_RD:
    // 读委托不能与任何写打开共存，包括读写模式。
    if (open_count_for_write()) {
      lsubdout(client->cct, client, 10) << __func__ <<
	    ": open for write" << dendl;
      // 写打开尚在时返回可重试错误。
      return -EAGAIN;
    }
    break;
  case CEPH_DELEGATION_WR:
    // 写委托要求当前句柄是唯一打开者。
    if (open_count() > 1) {
      lsubdout(client->cct, client, 10) << __func__ << ": open" << dendl;
      // 其他打开者释放后才有机会成功。
      return -EAGAIN;
    }
    break;
  default:
    // 未知类型属于参数错误，无需继续查能力。
    return -EINVAL;
  }

  /*
   * A delegation is essentially a long-held container for cap references that
   * we delegate to the client until recalled. The caps required depend on the
   * type of delegation (read vs. rw). This is entirely an opportunistic thing.
   * If we don't have the necessary caps for the delegation, then we just don't
   * grant one.
   *
   * In principle we could request the caps from the MDS, but a delegation is
   * usually requested just after an open. If we don't have the necessary caps
   * already, then it's likely that there is some sort of conflicting access.
   *
   * In the future, we may need to add a way to have this request caps more
   * aggressively -- for instance, to handle WANT_DELEGATION for NFSv4.1+.
   */
  // 写委托除读所需位外还需要独占、写和缓冲能力。
  int need = ceph_deleg_caps_for_type(type);
  // 仅使用已授予的能力，不能靠正在撤销的实现位建立长期引用。
  if (!caps_issued_mask(need)) {
    lsubdout(client->cct, client, 10) << __func__ << ": cap mismatch, have="
      << ccap_string(caps_issued()) << " need=" << ccap_string(need) << dendl;
    // 能力不足时立即返回，等待条件改善后由调用者重试。
    return -EAGAIN;
  }

  // 按句柄查找已有委托，防止同一次打开重复持有。
  for (list<Delegation>::iterator d = delegations.begin();
       d != delegations.end(); ++d) {
    Delegation& deleg = *d;
    // 同一 inode 上其他句柄的委托不在此更新。
    if (deleg.get_fh() == fh) {
      // 更换类型时先取新能力再还旧能力，并更新回调及私有参数。
      deleg.reinit(type, cb, priv);
      return 0;
    }
  }

  // 首次登记时由委托构造函数取得所需能力引用。
  delegations.emplace_back(fh, type, cb, priv);
  return 0;
}

/**
 * unset_deleg - remove a delegation that was previously set
 * @fh: file handle to clear delegation of
 *
 * Unlink delegation from the Inode (if there is one), put caps and free it.
 */
// 归还一个句柄的委托，已不存在时直接结束。
void Inode::unset_deleg(Fh *fh)
{
  // 沿委托列表查找与本次归还对应的句柄。
  for (list<Delegation>::iterator d = delegations.begin();
       d != delegations.end(); ++d) {
    Delegation& deleg = *d;
    // 只移除匹配项，保留其他读委托。
    if (deleg.get_fh() == fh) {
      // 擦除触发析构，撤销超时事件并交还能力。
      delegations.erase(d);
      // 先完成摘除再唤醒等待线程，使其能看到更新后的集合。
      client->signal_cond_list(waitfor_deleg);
      // 每个句柄至多一项，删除后不再使用失效的迭代器。
      break;
    }
  }
}

/**
* mark_caps_dirty - mark some caps dirty
* @caps: the dirty caps
*
* note that if there is no dirty and flushing caps before, we need to pin this inode.
* it will be unpined by handle_cap_flush_ack when there are no dirty and flushing caps.
*/
// 将本地元数据修改登记到权威会话，并安排后续能力检查。
void Inode::mark_caps_dirty(int caps)
{
  /*
   * If auth_cap is nullptr means the reonnecting is not finished or
   * already rejected.
   */
  // 缺少权威授权时无法选取脏链，本次不登记新的修改。
  if (!auth_cap) {
    // 此时也不应留有尚待发送的脏位。
    ceph_assert(!dirty_caps);

    lsubdout(client->cct, client, 1) << __func__ << " " << *this << " dirty caps '" << ccap_string(caps)
	     << "', but no auth cap." << dendl;
    // 直接返回，不取得固定引用也不安排延迟检查。
    return;
  }

  lsubdout(client->cct, client, 10) << __func__ << " " << *this << " " << ccap_string(dirty_caps) << " -> "
           << ccap_string(dirty_caps | caps) << dendl;

  // 仅首次出现非空脏位且没有在途刷写时才需额外固定。
  if (caps && !caps_dirty())
    // 由确认处理在所有脏位和在途位清空后归还此引用。
    iget();

  // 合并新修改，保留同一轮已登记的其他属性。
  dirty_caps |= caps;
  // 将内嵌节点挂到当前权威会话的脏链上。
  auth_cap->session->get_dirty_list().push_back(&dirty_cap_item);
  // 重新安排延迟检查，此时尚未收到任何刷写确认。
  client->cap_delay_requeue(this);
}

/**
* mark_caps_clean - only clean the dirty_caps and caller should start flushing the dirty caps.
*/
// 清除待刷集合和链表成员关系，不在这里判定刷写成功。
void Inode::mark_caps_clean()
{
  lsubdout(client->cct, client, 10) << __func__ << " " << *this << dendl;
  // 正常刷写路径先把这些位转入 flushing_caps，再清待刷位。
  dirty_caps = 0;
  // 退出会话待刷队列，在途事务仍由独立记录跟踪。
  dirty_cap_item.remove_myself();
}

// Linux 加密上下文由认证信息初始化，继承时复制父上下文并生成新随机数，无上下文则直接返回。
#if defined(__linux__)
FSCryptContextRef Inode::init_fscrypt_ctx(FSCrypt *fscrypt)
{
  return fscrypt->init_ctx(fscrypt_auth);
}

void Inode::gen_inherited_fscrypt_auth(std::vector<uint8_t> *fsa)
{
  if (!fscrypt_ctx) {
    //TODO:Revisit to make sure that we do not skip entire subtree somehow
    return;
  }

  FSCryptContext new_ctx = *fscrypt_ctx;

  new_ctx.generate_new_nonce();

  bufferlist bl;
  new_ctx.encode(bl);

  fsa->resize(bl.length());
  memcpy(fsa->data(), bl.c_str(), bl.length());
}
#endif
// 按当前客户端设置取得对外可见的文件字节长度。
uint64_t Inode::effective_size() const
{
  // 附加信息不足八字节或未启用相应加密视图时使用普通长度。
  if (fscrypt_file.size() < sizeof(uint64_t) || !client->get_fscrypt_as()) {
    return size;
  }

  // 从附加信息起始处按小端格式读取逻辑长度。
  return *(ceph_le64 *)fscrypt_file.data();
}

// 只更新加密附加信息里的逻辑长度，普通 size 由调用者维护。
void Inode::set_effective_size(uint64_t size)
{
  // 首次记录时确保至少能容纳一个六十四位整数。
  if (fscrypt_file.size() < sizeof(uint64_t)) {
    // 仅在空间不足时扩展，保留可能已有的后续字段。
    fscrypt_file.resize(sizeof(uint64_t));
  }

  // 用小端格式覆盖前八字节。
  *(ceph_le64 *)fscrypt_file.data() = size;
}

// 从当前项沿缓存中的首选父链查找隔离依据。
bool Inode::is_under_quarantine() const
{
  const Inode *in = this;
  // 每轮检查一个 inode，缺少父链接时停止。
  while (in) {
    // MDS 返回过隔离错误或元数据带有隔离标记，任一都足以命中。
    if (in->qtine_errno == -EQUARANTINED ||
        in->optmetadata.has_opt(optkind_t::QUARANTINE)) {
      return true;
    }
    // 多个硬链接只沿链首回溯，不遍历其他路径。
    in = (!in->dentries.empty() ? in->get_first_parent()->dir->parent_inode : nullptr);
  }
  // 仅说明已检查的缓存链上没有发现隔离依据。
  return false;
}

