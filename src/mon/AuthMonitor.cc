// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2006 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <sstream>

#include "mon/AuthMonitor.h"
#include "mon/MonmapMonitor.h"
#include "mon/Monitor.h"
#include "mon/MonitorDBStore.h"
#include "mon/MonMap.h"
#include "mon/OSDMonitor.h"
#include "mon/MDSMonitor.h"
#include "mon/ConfigMonitor.h"
#include "mon/Paxos.h"

#include "messages/MMonCommand.h"
#include "messages/MAuth.h"
#include "messages/MAuthReply.h"
#include "messages/MMonGlobalID.h"
#include "messages/MMonUsedPendingKeys.h"
#include "msg/Messenger.h"

#include "auth/AuthServiceHandler.h"
#include "auth/KeyRing.h"
#include "common/debug.h"
#include "auth/Crypto.h"
#include "include/stringify.h"
#include "include/ceph_assert.h"

#include "mds/MDSAuthCaps.h"
#include "mgr/MgrCap.h"
#include "osd/OSDCap.h"

#include <string>
#include <string_view>
using namespace std::literals::string_view_literals;
using namespace std::literals::string_literals;

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, get_last_committed())
using namespace TOPNSPC::common;

using namespace std::string_view_literals;

using std::list;
using std::map;
using std::make_pair;
using std::ostream;
using std::ostringstream;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::Formatter;

static ostream& _prefix(ostream *_dout, Monitor &mon, version_t v) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name()
		<< ").auth v" << v << " ";
}

ostream& operator<<(ostream &out, const AuthMonitor &pm)
{
  return out << "auth";
}

// 检查服务票据用的轮换密钥是否需要补充，返回值只说明是否追加了增量。
bool AuthMonitor::check_rotate()
{
  KeyServerData::Incremental rot_inc;
  // 回放时按整组轮换数据更新，和单个实体的长期密钥分开编码。
  rot_inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
  // 传入 false 让密钥服务器从现有轮换集复制候选状态，未新增密钥时不编码。
  if (mon.prepare_rotating_update(rot_inc.rotating_bl, false)) {
    dout(10) << __func__ << " updating rotating" << dendl;
    // 新集合先进入本轮待提交队列，提交后才由各监视器回放。
    push_cephx_inc(rot_inc);
    return true;
  }
  return false;
}

// 主监视器按认证端报告的实际用钥情况，逐个决定是否把候选密钥转正。
void AuthMonitor::process_used_pending_keys(
  const map<EntityName,CryptoKey>& used_pending_keys)
{
  // 每个实体只带本批记录的一把候选密钥，挑战核对通过时就会记录，后续会话仍可能失败。
  for (auto& [name, used_key] : used_pending_keys) {
    dout(10) << __func__ << " used pending_key for " << name << dendl;
    KeyServerData::Incremental inc;
    // 转正通过写回整条实体记录实现，需保留该实体的权限等其他字段。
    inc.op = KeyServerData::AUTH_INC_ADD;
    inc.name = name;

    // 先取本地密钥库中的记录，这里没有按查询结果提前返回。
    mon.get_auth(name, inc.auth);
    // 按入队顺序寻找同名更新，后面的匹配项会覆盖前面的基准。
    for (auto& p : pending_auth) {
      // 编号上限没有内层密钥数据，不能按认证增量解码。
      if (p.inc_type == AUTH_DATA) {
	KeyServerData::Incremental auth_inc;
	auto q = p.auth_data.cbegin();
	// 从载荷恢复操作码和实体名，才能判断是否与本次报告有关。
	decode(auth_inc, q);
	// 只采用同名写入，删除和服务轮换操作不会替换这里的基准。
	if (auth_inc.op == KeyServerData::AUTH_INC_ADD &&
	    auth_inc.name == name) {
	  dout(10) << __func__ << "  starting with pending uncommitted" << dendl;
	  // 沿用待提交记录中的权限和候选密钥，避免拿旧权限覆盖本轮修改。
	  inc.auth = auth_inc.auth;
	}
      }
    }
    // 仅当候选密钥与报告值的字符串表示一致时才转正，过滤已换用其他值的报告。
    if (stringify(inc.auth.pending_key) == stringify(used_key)) {
      dout(10) << __func__ << " committing pending_key -> key for "
	       << name << dendl;
      // 用候选值替换主密钥，同一条记录中清空候选槽。
      inc.auth.key = inc.auth.pending_key;
      inc.auth.pending_key.clear();
      // 追加整条更新，交给外层统一决定何时提案。
      push_cephx_inc(inc);
    }
  }
}

/*
 Tick function to update the map based on performance every N seconds
*/

// 活跃监视器定期检查本地编号余量并汇报候选密钥使用情况，主节点合并变更。
void AuthMonitor::tick()
{
  // 服务尚未活跃时跳过本轮，避免在状态切换中准备增量。
  if (!is_active()) return;

  dout(10) << __func__ << dendl;

  // increase global_id?
  // 多个检查共享提案标志，后续没有变化也不会撤销前面的请求。
  bool propose = false;
  bool increase;
  {
    // 与连接认证共用这把锁，读取游标时分配线程不能推进它。
    std::lock_guard l(mon.auth_lock);
    // 锁内只判断是否需要补号，离开作用域后再排队或发消息。
    increase = _should_increase_max_global_id();
  }
  // 余量进入预留区时即可扩容，无须等到某次认证取号失败。
  if (increase) {
    // 主节点能直接往当前批次追加上限增量。
    if (mon.is_leader()) {
      // 按已知上限申请下一批编号，本轮不会立即扩大可分配范围。
      increase_max_global_id();
      propose = true;
    } else {
      dout(10) << __func__ << "requesting more ids from leader" << dendl;
      // 其他节点只向主节点发送请求，带上本地看到的上限。
      MMonGlobalID *req = new MMonGlobalID();
      req->old_max_id = max_global_id;
      // 发送后继续本轮维护，扩容结果要等本地回放。
      mon.send_mon_message(req, mon.get_leader());
    }
  }

  // 最低监视器版本达到 Quincy 后才消费候选密钥使用记录。
  if (mon.monmap->min_mon_release >= ceph_release_t::quincy) {
    // 密钥服务器在自己的锁内交换出累计记录，后续认证写入下一批。
    auto used_pending_keys = mon.get_used_pending_keys();
    // 空批次无需向主节点发消息。
    if (!used_pending_keys.empty()) {
      dout(10) << __func__ << " " << used_pending_keys.size() << " used pending_keys"
	       << dendl;
      // 主节点在本地核对候选值，其他节点把整批报告转交主节点。
      if (mon.is_leader()) {
	// 同名待提交更新也参与核对，避免直接按报告覆盖实体。
	process_used_pending_keys(used_pending_keys);
	// 即使所有报告都已过时，非空本地批次仍会置位提案标志。
	propose = true;
      } else {
	MMonUsedPendingKeys *req = new MMonUsedPendingKeys();
	// 消息带上实体与实际使用的密钥，供接收端重新比对。
	req->used_pending_keys = used_pending_keys;
	// 这里没有等待逐条确认，也没有在发送后把记录放回本地。
	mon.send_mon_message(req, mon.get_leader());
      }
    }
  }

  // 从节点到此结束，集群服务密钥由主节点统一轮换。
  if (!mon.is_leader()) {
    return;
  }

  // 服务密钥有新增时可与编号和实体变更共用一次提案。
  if (check_rotate()) {
    propose = true;
    dout(20) << "proposing for rotate" << dendl;
  }

  // 健康检查结果发生变化也需要发布，即使没有新增密钥。
  if (check_health()) {
    propose = true;
    dout(20) << "proposing for health" << dendl;
  }

  // 本轮任一检查要求发布时才把待提交状态交给共识服务。
  if (propose) {
    propose_pending();
  }
}

// 服务进入活跃态时，主节点立即检查轮换集和编号余量。
void AuthMonitor::on_active()
{
  dout(10) << "AuthMonitor::on_active()" << dendl;

  // 从节点依靠回放取得这些更新，不主动生成新的服务密钥。
  if (!mon.is_leader())
    return;

  // 当前密钥服务器的启动钩子只在锁内查看轮换状态。
  mon.start_server();

  // 活跃回调可能重复到达，只有服务可写时才能准备本轮变更。
  if (is_writeable()) {
    bool propose = false;
    // 先检查是否需要补齐服务密钥，避免等到下一次定时检查。
    if (check_rotate()) {
      propose = true;
    }
    bool increase;
    {
      // 与新连接取号互斥，按同一时刻的分配游标判断余量。
      std::lock_guard l(mon.auth_lock);
      increase = _should_increase_max_global_id();
    }
    // 初次回放把游标置于旧上限，此时需要申请新的可用区间。
    if (increase) {
      // 仅追加上限记录，离开分配锁后再操作提案队列。
      increase_max_global_id();
      propose = true;
    }
    // 将激活时发现的两类更新一次交给 Paxos。
    if (propose) {
      propose_pending();
    }
  }
}

// 把一条服务权限文本转成实体记录使用的带长度编码。
bufferlist _encode_cap(const string& cap)
{
  bufferlist bl;
  encode(cap, bl);
  return bl;
}

// 从本地建库时保存的密钥环恢复初始实体，缺项允许后续生成。
void AuthMonitor::get_initial_keyring(KeyRing *keyring)
{
  dout(10) << __func__ << dendl;
  // 输出对象由初始建库流程提供，必须可写。
  ceph_assert(keyring != nullptr);

  bufferlist bl;
  // 读取一次性引导数据，首版增量回放后会清除此项。
  int ret = mon.store->get("mkfs", "keyring", bl);
  // 没有预置密钥环时保留调用方传入的内容。
  if (ret == -ENOENT) {
    return;
  }
  // fail hard only if there's an error we're not expecting to see
  // 其他存储错误不能当作空密钥环继续初始化。
  ceph_assert(ret == 0);

  auto p = bl.cbegin();
  // 按密钥环格式恢复实体、密钥和权限。
  decode(*keyring, p);
}

// 生成管理员和各类引导客户端的默认记录，是否沿用旧值由调用方决定。
void _generate_bootstrap_keys(
    list<pair<EntityName,EntityAuth> >* auth_lst)
{
  ceph_assert(auth_lst != nullptr);

  // 外层按客户端短名索引，内层按目标服务分别保存权限。
  map<string,map<string,bufferlist> > bootstrap = {
    // 管理员在四种服务上都有完整权限。
    { "admin", {
      { "mon", _encode_cap("allow *") },
      { "osd", _encode_cap("allow *") },
      { "mds", _encode_cap("allow *") },
      { "mgr", _encode_cap("allow *") }
    } },
    // 引导客户端只配置对应的监视器权限模板。
    { "bootstrap-osd", {
      { "mon", _encode_cap("allow profile bootstrap-osd") }
    } },
    { "bootstrap-rgw", {
      { "mon", _encode_cap("allow profile bootstrap-rgw") }
    } },
    { "bootstrap-mds", {
      { "mon", _encode_cap("allow profile bootstrap-mds") }
    } },
    { "bootstrap-mgr", {
      { "mon", _encode_cap("allow profile bootstrap-mgr") }
    } },
    { "bootstrap-rbd", {
      { "mon", _encode_cap("allow profile bootstrap-rbd") }
    } },
    { "bootstrap-rbd-mirror", {
      { "mon", _encode_cap("allow profile bootstrap-rbd-mirror") }
    } }
  };

  // 每个模板生成独立记录，避免多个角色共用一把密钥。
  for (auto &p : bootstrap) {
    EntityName name;
    // 加上客户端类型前缀，形成密钥库使用的完整实体名。
    name.from_str("client." + p.first);
    EntityAuth auth;
    // 初始密钥类型在此固定，不走命令参数选择流程。
    auth.key.create(g_ceph_context, CEPH_CRYPTO_AES256KRB5);
    // 将本角色的服务权限与新密钥绑定。
    auth.caps = p.second;

    // 追加到调用方列表，尚未写入待提交队列。
    auth_lst->push_back(make_pair(name, auth));
  }
}

// 在预置密钥环上补齐缺失的默认实体。
void AuthMonitor::create_initial_keys(KeyRing *keyring)
{
  dout(10) << __func__ << " with keyring" << dendl;
  ceph_assert(keyring != nullptr);

  list<pair<EntityName,EntityAuth> > auth_lst;
  // 先生成全套候选项，再逐名判断是否需要采用。
  _generate_bootstrap_keys(&auth_lst);

  for (auto &p : auth_lst) {
    // 同名预置项连同其原有权限一起保留。
    if (keyring->exists(p.first)) {
      continue;
    }
    // 只有缺失项使用刚生成的密钥和默认权限。
    keyring->add(p.first, p.second);
  }
}

// 主节点为尚无提交版本的认证服务组装首批增量。
void AuthMonitor::create_initial()
{
  dout(10) << "create_initial -- creating initial map" << dendl;

  // initialize rotating keys
  // 清除引导期临时实体，避免它们成为新库的隐式内容。
  mon.clear_secrets();
  // 为首版生成服务轮换集，此时还没有导入实体。
  check_rotate();
  // 首批队列此刻应当恰好只有一条轮换增量。
  ceph_assert(pending_auth.size() == 1);

  // 是否导入实体取决于认证配置是否需要密钥环。
  if (mon.is_keyring_required()) {
    KeyRing keyring;
    // attempt to obtain an existing mkfs-time keyring
    // 优先读取建库时提供的实体。
    get_initial_keyring(&keyring);
    // create missing keys in the keyring
    // 只为预置环中没有的默认身份补发密钥。
    create_initial_keys(&keyring);
    // import the resulting keyring
    // 逐个追加实体增量，此处没有检查导入返回值。
    import_keyring(keyring);
  }

  // 先设定初始编号边界，回放后再按预分配量扩展。
  max_global_id = MIN_GLOBAL_ID;

  Incremental inc;
  inc.inc_type = GLOBAL_ID;
  // 将起始边界与首批密钥写在同一版本中。
  inc.max_global_id = max_global_id;
  pending_auth.push_back(inc);

  // 新建库直接使用对应 Mimic 的格式编号。
  format_version = 3;
}

// 将已提交的认证版本恢复到本地密钥服务器，先取可用快照再补增量。
void AuthMonitor::update_from_paxos(bool *need_bootstrap)
{
  dout(10) << __func__ << dendl;

  // 目标是认证服务的提交版本，密钥服务器版本表示本地已应用进度。
  version_t version = get_last_committed();
  version_t keys_ver = mon.get_ver();
  // 进度相等时无需再次应用同一批实体操作。
  if (version == keys_ver)
    return;
  // 本路径只允许向前追赶，不能把内存状态倒退到旧提交。
  ceph_assert(version > keys_ver);

  // 查找最近一次完整保存的认证版本。
  version_t latest_full = get_version_latest_full();

  dout(10) << __func__ << " version " << version << " keys ver " << keys_ver
           << " latest " << latest_full << dendl;

  // 只有比本地更新的非零快照才能缩短回放区间。
  if ((latest_full > 0) && (latest_full > keys_ver)) {
    bufferlist latest_bl;
    // 根据快照索引取正文，索引指向缺失或空记录时触发断言。
    int err = get_version_full(latest_full, latest_bl);
    ceph_assert(err == 0);
    ceph_assert(latest_bl.length() != 0);
    dout(7) << __func__ << " loading summary e " << latest_full << dendl;
    dout(7) << __func__ << " latest length " << latest_bl.length() << dendl;
    auto p = latest_bl.cbegin();
    __u8 struct_v;
    // 按完整快照的写入顺序读出格式字节、编号上限和密钥服务器数据。
    decode(struct_v, p);
    decode(max_global_id, p);
    decode(mon, p);
    // 内存和本轮循环都从快照版本继续，避免重复应用已包含的增量。
    mon.set_ver(latest_full);
    keys_ver = latest_full;
  }

  dout(10) << __func__ << " key server version " << mon.get_ver() << dendl;

  // walk through incrementals
  // 逐版追到本次读出的提交点，不能跳过中间的删除或覆盖。
  while (version > keys_ver) {
    bufferlist bl;
    // 只读紧邻的下一版，缺失或空载荷均不符合日志约定。
    int ret = get_version(keys_ver+1, bl);
    ceph_assert(ret == 0);
    ceph_assert(bl.length());

    // reset if we are moving to initial state.  we will normally have
    // keys in here temporarily for bootstrapping that we need to
    // clear out.
    // 从零开始应用首版时先丢弃引导阶段暂存的密钥。
    if (keys_ver == 0)
      mon.clear_secrets();

    dout(20) << __func__ << " walking through version " << (keys_ver+1)
             << " len " << bl.length() << dendl;

    auto p = bl.cbegin();
    __u8 v;
    // 先消费批次格式字节，再按每条增量自身的边界解码。
    decode(v, p);
    // 同一版本内按入队顺序回放到缓冲区末尾。
    while (!p.end()) {
      Incremental inc;
      decode(inc, p);
      switch (inc.inc_type) {
      // 上限记录直接替换本地边界，不改变已发出的编号。
      case GLOBAL_ID:
	max_global_id = inc.max_global_id;
	break;

      // 认证记录还有一层密钥服务器操作编码。
      case AUTH_DATA:
        {
          KeyServerData::Incremental auth_inc;
          auto iter = inc.auth_data.cbegin();
          // 解出实体写入、删除或整组轮换操作。
          decode(auth_inc, iter);
          // 密钥服务器在自身锁内应用这条操作，版本号在整批结束后推进。
          mon.apply_data_incremental(auth_inc);
          break;
        }
      }
    }

    // 本版所有记录应用完才更新进度，即使其中只有编号变更。
    keys_ver++;
    mon.set_ver(keys_ver);

    // 逐版回放经过首版且配置需要密钥环时才清理引导副本。
    if (keys_ver == 1 && mon.is_keyring_required()) {
      auto t(std::make_shared<MonitorDBStore::Transaction>());
      // 删除本地建库项，保留已进入共识日志的实体。
      t->erase("mkfs", "keyring");
      // 用单独的本地事务完成清理，此处未检查返回值。
      mon.store->apply_transaction(t);
    }
  }

  {
    // 与并发取号共用认证锁，避免初始化覆盖已推进的游标。
    std::lock_guard l(mon.auth_lock);
    // 零表示本进程尚未建立分配起点，后续回放只扩展上限。
    if (last_allocated_id == 0) {
      // 跳过重启前可能已发出的整个区间，等待新上限后再取号。
      last_allocated_id = max_global_id;
      dout(10) << __func__ << " last_allocated_id initialized to "
	       << max_global_id << dendl;
    }
  }

  dout(10) << __func__ << " max_global_id=" << max_global_id
	   << " format_version " << format_version
	   << dendl;

  mon.dump();
}

// 在认证锁内按剩余编号数量判断是否要预先扩展区间。
bool AuthMonitor::_should_increase_max_global_id()
{
  // 调用者必须持锁，避免比较时另一条认证路径改变分配游标。
  ceph_assert(ceph_mutex_is_locked(mon.auth_lock));
  // 配置值是一批编号的数量，阈值按半批做整数除法。
  auto num_prealloc = g_conf()->mon_globalid_prealloc;
  // 上限不足一批时直接申请，否则在下一号进入末尾半批时申请。
  if (max_global_id < num_prealloc ||
      (last_allocated_id + 1) >= max_global_id - num_prealloc / 2) {
    return true;
  }
  return false;
}

// 主节点把扩大后的绝对上限排入当前批次。
void AuthMonitor::increase_max_global_id()
{
  // 从节点必须发消息请求扩容，不能自行决定新的共享边界。
  ceph_assert(mon.is_leader());

  Incremental inc;
  inc.inc_type = GLOBAL_ID;
  // 从本地已知上限计算，重复调用不会在待提交值上继续累加。
  inc.max_global_id = max_global_id + g_conf()->mon_globalid_prealloc;
  dout(10) << "increasing max_global_id to " << inc.max_global_id << dendl;
  // 只有回放这条记录才会更新实际取号使用的上限。
  pending_auth.push_back(inc);
}

// 普通写请求只要留下增量就需要提案，沿用分派器传入的零延迟。
bool AuthMonitor::should_propose(double& delay)
{
  return (!pending_auth.empty());
}

// 创建新批次时丢弃上一轮的增量列表，保留已应用的密钥库。
void AuthMonitor::create_pending()
{
  pending_auth.clear();
  dout(10) << "create_pending v " << (get_last_committed() + 1) << dendl;
}

// 将本批认证增量和新版本标记写入调用方提供的事务。
void AuthMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << __func__ << " v " << (get_last_committed() + 1) << dendl;

  bufferlist bl;

  // 批次格式字节独立于单条增量版本和认证库格式版本。
  __u8 v = 1;
  encode(v, bl);
  vector<Incremental>::iterator p;
  // 按排队顺序逐条编码，回放方依靠缓冲区末尾判断批次结束。
  for (p = pending_auth.begin(); p != pending_auth.end(); ++p)
    // 传入法定人数成员共有的连接特性，供增量编码接口使用。
    p->encode(bl, mon.get_quorum_con_features());

  // 下一版从最后提交版本递增，与命令回调预期的版本对应。
  version_t version = get_last_committed() + 1;
  // 将日志正文和提交指针放入同一事务，此时尚未完成共识。
  put_version(t, version, bl);
  put_last_committed(t, version);

  // 将本批待写入和删除的实体也纳入健康状态计算。
  check_health();
}

bool AuthMonitor::check_health()
{
  auto& next = get_health_checks_pending_writeable();
  next.clear(); /* may be called from ::tick and then ::encode_pending */

  auto const& secure_key_types = CryptoManager::get_secure_key_types();

  {
    auto allowed_ciphers = mon.monmap->auth_allowed_ciphers;
    std::vector<std::string> details;
    for (auto& c : allowed_ciphers) {
      if (!secure_key_types.contains(c)) {
        ostringstream ss;
        auto name = CryptoManager::get_key_type_name(c);
        ss << "insecure cipher " << name << " allowed for auth";
        details.push_back(ss.str());
      }
    }
    if (!details.empty()) {
      auto& check = next.add("AUTH_INSECURE_KEYS_ALLOWED", HEALTH_WARN, "Monitors are configured to allow auth using insecure key types", details.size());
      for (auto& detail : details) {
        check.detail.push_back(detail);
      }
      /* So that existing clusters continue to allow issuing older key types. */
      cct->_conf.set_val_default("mon_auth_allow_insecure_key", "true");
    } else {
      cct->_conf.set_val_default("mon_auth_allow_insecure_key", "false");
    }
  }

  if (cct->_conf.get_val<bool>("mon_auth_allow_insecure_key")) {
    next.add("AUTH_INSECURE_KEYS_CREATABLE", HEALTH_WARN, "Monitors are configured to allow creation of insecure key types", 1);
  }

  if (auto c = cct->_conf.get_val<std::string>("mon_auth_emergency_allowed_ciphers"); !c.empty()) {
    next.add("AUTH_EMERGENCY_CIPHERS_SET", HEALTH_WARN, "Monitors are configured to use emergency allowed ciphers", 1);
  }

  {
    auto service_key_type = mon.monmap->auth_service_cipher;
    if (!secure_key_types.contains(service_key_type)) {
      next.add("AUTH_INSECURE_SERVICE_TICKETS", HEALTH_ERR, "Monitors are configured to issue insecure service tickets", 1);
    }
  }

  std::map<std::string,std::list<std::string>> bad_caps_detail;  // entity -> details
  std::map<EntityName, std::string> bad_key_client_detail;
  std::map<EntityName, std::string> bad_key_service_detail;
  std::map<EntityName, std::string> stale_pending_key_detail;
  const auto pending_key_ttl =
    cct->_conf.get_val<std::chrono::seconds>("mon_auth_pending_key_ttl");
  const auto now = ceph_clock_now();
  // a ttl of 0 disables the check
  auto check_pending_key = [&](const EntityName& entity, const EntityAuth& auth) {
    stale_pending_key_detail.erase(entity);
    if (pending_key_ttl.count() == 0 || auth.pending_key.empty()) {
      return;
    }
    const auto created = auth.pending_key.get_created();
    if (now < created || (now - created).sec() <= pending_key_ttl.count()) {
      return;
    }
    std::ostringstream ss;
    ss << "entity " << entity << " has an uncommitted pending key created at "
       << created;
    stale_pending_key_detail[entity] = ss.str();
  };
  for (auto const& [entity, auth] : mon.get_secrets()) {
    check_pending_key(entity, auth);
    for (auto& p : auth.caps) {
      ostringstream ss;
      if (!valid_caps(p.first, p.second, &ss)) {
	ostringstream ss2;
	ss2 << entity << " " << ss.str();
	bad_caps_detail[entity.to_str()].push_back(ss2.str());
      }
    }
    if (!secure_key_types.contains(auth.key.get_type())) {
      auto name = CryptoManager::get_key_type_name(auth.key.get_type());
      std::ostringstream ss;
      ss << "entity " << entity << " using insecure key type: " << name;
      if (entity.is_client()) {
        bad_key_client_detail[entity] = ss.str();
      } else {
        bad_key_service_detail[entity] = ss.str();
      }
    }
  }

  for (auto& inc : pending_auth) {
    if (inc.inc_type == AUTH_DATA) {
      KeyServerData::Incremental auth_inc;
      auto iter = inc.auth_data.cbegin();
      decode(auth_inc, iter);
      auto& auth = auth_inc.auth;
      auto& entity = auth_inc.name;
      if (auth_inc.op == KeyServerData::AUTH_INC_DEL) {
	bad_caps_detail.erase(entity.to_str());
        bad_key_client_detail.erase(entity);
        bad_key_service_detail.erase(entity);
        stale_pending_key_detail.erase(entity);
      } else if (auth_inc.op == KeyServerData::AUTH_INC_ADD) {
        check_pending_key(entity, auth);
	for (auto& p : auth.caps) {
	  ostringstream ss;
	  if (!valid_caps(p.first, p.second, &ss)) {
	    ostringstream ss2;
	    ss2 << entity << " " << ss.str();
	    bad_caps_detail[entity.to_str()].push_back(ss2.str());
	  }
	}
        if (!secure_key_types.contains(auth.key.get_type())) {
          auto name = CryptoManager::get_key_type_name(auth.key.get_type());
          std::ostringstream ss;
          ss << "entity " << entity << " using insecure key type: " << name;
          if (entity.is_client()) {
            bad_key_client_detail[entity] = ss.str();
          } else {
            bad_key_service_detail[entity] = ss.str();
          }
        }
      }
    }
  }
  if (bad_caps_detail.size()) {
    ostringstream ss;
    ss << bad_caps_detail.size() << " auth entities have invalid capabilities";
    health_check_t *check = &next.add("AUTH_BAD_CAPS", HEALTH_ERR, ss.str(),
				      bad_caps_detail.size());
    for (auto& i : bad_caps_detail) {
      for (auto& j : i.second) {
	check->detail.push_back(j);
      }
    }
  }
  if (!bad_key_client_detail.empty()) {
    std::ostringstream summary;
    summary << bad_key_client_detail.size() << " auth client entities with insecure key types";
    auto& check = next.add("AUTH_INSECURE_CLIENT_KEY_TYPE", HEALTH_WARN, summary.str(), bad_key_client_detail.size());
    for (auto& [name, detail] : bad_key_client_detail) {
      check.detail.push_back(detail);
    }
  }
  if (!bad_key_service_detail.empty()) {
    std::ostringstream summary;
    summary << bad_key_service_detail.size() << " auth service entities with insecure key types";
    auto& check = next.add("AUTH_INSECURE_SERVICE_KEY_TYPE", HEALTH_ERR, summary.str(), bad_key_service_detail.size());
    for (auto& [name, detail] : bad_key_service_detail) {
      check.detail.push_back(detail);
    }
  }

  std::vector<std::string> bad_rotating_service_keys;
  for (auto const& [entity_type, secrets] : mon.get_rotating_secrets()) {
    auto entity_name = EntityName::ceph_entity_type_to_str(entity_type);
    dout(20) << __func__ << ": examining " << entity_name  << " for insecure rotating keys" << dendl;
    if (entity_type == CEPH_ENTITY_TYPE_AUTH) {
      /* Do not report insecure key types for auth because:
       * - We do not wipe that key type via `ceph auth
       *   wipe-rotating-service-keys` as it would prevent global id reclaim when
       *   obtaining new tickets.
       * - The auth keys have limited value: a malicious actor can only create
       *   a ticket but not the service tickets (which require the rotating
       *   service keys). That ticket's only value would be the global id for
       *   reclaim.
       * - Eventually these insecure key types will rotate out as long as the
       *   operator has addressed the others.
       */
      continue;
    }
    for (auto const& [id, secret] : secrets) {
      if (!secure_key_types.contains(secret.key.get_type())) {
        auto name = CryptoManager::get_key_type_name(secret.key.get_type());
        std::ostringstream ss;
        ss << "rotating service keys for " << entity_name << " using insecure key type: " << name;
        bad_rotating_service_keys.push_back(ss.str());
        break;
      }
    }
  }

  if (!bad_rotating_service_keys.empty()) {
    std::ostringstream summary;
    summary << bad_rotating_service_keys.size() << " rotating auth service keys using insecure key types";
    auto& check = next.add("AUTH_INSECURE_ROTATING_SERVICE_KEY_TYPE", HEALTH_WARN, summary.str(), bad_rotating_service_keys.size());
    for (auto& detail : bad_rotating_service_keys) {
      check.detail.push_back(detail);
    }
  }

  if (!stale_pending_key_detail.empty()) {
    std::ostringstream summary;
    summary << stale_pending_key_detail.size() << " auth entities have an uncommitted pending key";
    auto& check = next.add("AUTH_PENDING_KEY_NOT_COMMITTED", HEALTH_WARN, summary.str(), stale_pending_key_detail.size());
    for (auto& [name, detail] : stale_pending_key_detail) {
      check.detail.push_back(detail);
    }
  }

  return next != get_health_checks(); /* should propose */
}

// 将已经应用的密钥库与编号上限保存成可独立恢复的完整版本。
void AuthMonitor::encode_full(MonitorDBStore::TransactionRef t)
{
  version_t version = mon.get_ver();
  // do not stash full version 0 as it will never be removed nor read
  // 零表示尚无可恢复的提交，跳过空快照。
  if (version == 0)
    return;

  dout(10) << __func__ << " auth v " << version << dendl;
  // 确认密钥服务器已经追到提交点，避免给旧内容标上新版本。
  ceph_assert(get_last_committed() == version);

  bufferlist full_bl;
  // 持有密钥服务器锁直到函数结束，编码期间不能穿插单条密钥更新。
  std::scoped_lock l{mon.get_lock()};
  dout(20) << __func__ << " key server has "
           << (mon.has_secrets() ? "" : "no ")
           << "secrets!" << dendl;
  __u8 v = 1;
  // 快照先写格式和共享上限，进程私有的分配游标不会持久化。
  encode(v, full_bl);
  encode(max_global_id, full_bl);
  // 写入密钥服务器全量状态，恢复时按相同顺序解码。
  encode(mon, full_bl);

  // 快照内容和最新快照指针随同一事务发布。
  put_version_full(t, version, full_bl);
  put_version_latest_full(t, version);
}

// 给主节点计算保留近期认证版本后可裁剪到的位置。
version_t AuthMonitor::get_trim_to() const
{
  // 按版本数保留两倍允许的加入偏差。
  unsigned max = g_conf()->paxos_max_join_drift * 2;
  version_t version = get_last_committed();
  // 从节点或历史不足时返回零，不请求清理。
  if (mon.is_leader() && (version > max))
    return version - max;
  return 0;
}

// 先在本机尝试满足请求，返回假时由服务框架转入主节点写路径。
bool AuthMonitor::preprocess_query(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  dout(10) << "preprocess_query " << *m << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 查询可直接应答，可能写入的命令交给后续阶段。
      return preprocess_command(op);
    // 命令字段类型错误时直接回复参数错误，避免转发同一无效请求。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }

  case CEPH_MSG_AUTH:
    // 先在不允许扩大编号区间的条件下推进旧版消息认证。
    return prep_auth(op, false);

  // 其他监视器请求扩号，必须由主节点准备上限增量。
  case MSG_MON_GLOBAL_ID:
    return false;

  // 候选密钥报告也要由主节点对照待提交记录处理。
  case MSG_MON_USED_PENDING_KEYS:
    return false;

  default:
    // 未注册的消息类型违反认证服务的分派约定。
    ceph_abort();
    return true;
  }
}

// 主节点可写时准备变更，返回真后框架仍会检查是否有增量可提案。
bool AuthMonitor::prepare_update(MonOpRequestRef op)
{
  auto m = op->get_req<PaxosServiceMessage>();
  dout(10) << "prepare_update " << *m << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 在主节点重新解析命令，并按操作决定立即回复或登记提交回调。
      return prepare_command(op);
    // 字段提取失败时用当前提交版本回复，不登记成功回调。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  case MSG_MON_GLOBAL_ID:
    // 根据主节点自己的上限准备扩号。
    return prepare_global_id(op);
  case MSG_MON_USED_PENDING_KEYS:
    // 把从节点的用钥报告交给与本地报告相同的核对路径。
    return prepare_used_pending_keys(op);
  case CEPH_MSG_AUTH:
    // 重新处理预处理阶段未能分配编号的认证，此时允许发起扩容。
    return prep_auth(op, true);
  default:
    ceph_abort();
    return false;
  }
}

// 在认证锁内成对更新成员数和本机序号，取号时不能混用两轮成员信息。
void AuthMonitor::_set_mon_num_rank(int num, int rank)
{
  dout(10) << __func__ << " num " << num << " rank " << rank << dendl;
  ceph_assert(ceph_mutex_is_locked(mon.auth_lock));
  // 成员数是分配步长，本机序号决定该步长内的偏移。
  mon_num = num;
  mon_rank = rank;
}

// 旧版认证与消息层认证共用取号游标，返回零时前者可等待扩号，后者返回忙。
uint64_t AuthMonitor::_assign_global_id()
{
  // 调用方须串行化读取成员信息、计算编号和推进游标的全过程。
  ceph_assert(ceph_mutex_is_locked(mon.auth_lock));
  // 成员数为零或尚无有效序号时无法确定本机所属的余数。
  if (mon_num < 1 || mon_rank < 0) {
    dout(10) << __func__ << " inactive (num_mon " << mon_num
	     << " rank " << mon_rank << ")" << dendl;
    return 0;
  }
  // 初次回放尚未给游标设置起点时不能发号。
  if (!last_allocated_id) {
    dout(10) << __func__ << " last_allocated_id == 0" << dendl;
    return 0;
  }

  // 从上次发号的后一位起算，先找不小于它的成员数整倍数。
  uint64_t id = last_allocated_id + 1;
  int remainder = id % mon_num;
  // 已整除时无需跨到下一组，否则补足到下一组开头。
  if (remainder) {
    remainder = mon_num - remainder;
  }
  // 加入本机序号，使同一成员布局下各监视器分配不同余数的编号。
  id += remainder + mon_rank;

  // 上限本身不可分配，越界时保留原游标供扩容后重试。
  if (id >= max_global_id) {
    dout(10) << __func__ << " failed (max " << max_global_id << ")" << dendl;
    return 0;
  }

  // 只在成功时占用编号，下一次取号从它之后开始。
  last_allocated_id = id;
  dout(10) << __func__ << " " << id << " (max " << max_global_id << ")"
	   << dendl;
  return id;
}

// 旧版消息认证取号后，可按当前写阶段的许可顺带申请扩容。
uint64_t AuthMonitor::assign_global_id(bool should_increase_max)
{
  uint64_t id;
  {
    // 一次加锁覆盖取号和余量检查，避免两次观察之间有其他连接领号。
    std::lock_guard l(mon.auth_lock);
    id =_assign_global_id();
    // 预处理阶段传入假，不能在只读阶段改动提案。
    if (should_increase_max) {
      // 按取号后的游标判断，即使本次成功也可能需要补充编号。
      should_increase_max = _should_increase_max_global_id();
    }
  }
  // 释放认证锁后只有主节点能追加上限更新。
  if (mon.is_leader() &&
      should_increase_max) {
    increase_max_global_id();
  }
  // 本次结果只取决于原有区间，排队扩容不会把失败变成成功。
  return id;
}

// 推进一轮 MAuth 协商或后续请求，分开处理协议回复和会话权限安装。
bool AuthMonitor::prep_auth(MonOpRequestRef op, bool paxos_writable)
{
  auto m = op->get_req<MAuth>();
  dout(10) << "prep_auth() blob_size=" << m->get_auth_payload().length() << dendl;

  // 会话由请求关联的连接提供，跨轮认证状态保存在会话上。
  MonSession *s = op->get_session();
  // 会话已消失时直接消费消息，没有可继续协商的连接状态。
  if (!s) {
    dout(10) << "no session, dropping" << dendl;
    return true;
  }

  int ret = 0;
  MAuthReply *reply;
  bufferlist response_bl;
  // 首包由这里读取协商字段，后续包交给已选协议自行解析。
  auto indata = m->auth_payload.cbegin();
  __u32 proto = m->protocol;
  // 首次建立处理器与首次成功安装权限可能发生在不同消息中。
  bool start = false;
  bool finished = false;
  EntityName entity_name;
  // 默认沿用客户端提供的编号，只有本次取号成功才标为新分配。
  bool is_new_global_id = false;

  // set up handler?
  // 仅协议号为零且会话还没有处理器时，按协商首包解释载荷。
  if (m->protocol == 0 && !s->auth_handler) {
    set<__u32> supported;

    try {
      __u8 struct_v = 1;
      // 按客户端发包顺序读取结构版本、可用方法、实体名和待沿用编号。
      decode(struct_v, indata);
      decode(supported, indata);
      decode(entity_name, indata);
      // 客户端报零表示需要新编号，非零值交由协议处理器判断重用状态。
      decode(s->con->peer_global_id, indata);
    // 首包截断或编码错误时以参数错误进入统一回复和关闭路径。
    } catch (const ceph::buffer::error &e) {
      dout(10) << "failed to decode initial auth message" << dendl;
      ret = -EINVAL;
      goto reply;
    }

    // do we require cephx signatures?

    // 连接没有消息签名特性时，按实体类别检查是否仍允许选择 CephX。
    if (!m->get_connection()->has_feature(CEPH_FEATURE_MSG_AUTH)) {
      // 监视器、对象存储、元数据和管理守护进程使用集群侧要求。
      if (entity_name.get_type() == CEPH_ENTITY_TYPE_MON ||
	  entity_name.get_type() == CEPH_ENTITY_TYPE_OSD ||
	  entity_name.get_type() == CEPH_ENTITY_TYPE_MDS ||
	  entity_name.get_type() == CEPH_ENTITY_TYPE_MGR) {
	// 集群或全局要求签名时，从客户端提供的方法中排除 CephX。
	if (g_conf()->cephx_cluster_require_signatures ||
	    g_conf()->cephx_require_signatures) {
	  dout(1) << m->get_source_inst()
                  << " supports cephx but not signatures and"
                  << " 'cephx [cluster] require signatures = true';"
                  << " disallowing cephx" << dendl;
	  supported.erase(CEPH_AUTH_CEPHX);
	}
      } else {
	// 其余实体按服务侧和全局签名配置筛选。
	if (g_conf()->cephx_service_require_signatures ||
	    g_conf()->cephx_require_signatures) {
	  dout(1) << m->get_source_inst()
                  << " supports cephx but not signatures and"
                  << " 'cephx [service] require signatures = true';"
                  << " disallowing cephx" << dendl;
	  supported.erase(CEPH_AUTH_CEPHX);
	}
      }
    // 只有具备签名特性但缺少 CephX 第二版特性时才走这个分支。
    } else if (!m->get_connection()->has_feature(CEPH_FEATURE_CEPHX_V2)) {
      if (entity_name.get_type() == CEPH_ENTITY_TYPE_MON ||
	  entity_name.get_type() == CEPH_ENTITY_TYPE_OSD ||
	  entity_name.get_type() == CEPH_ENTITY_TYPE_MDS ||
	  entity_name.get_type() == CEPH_ENTITY_TYPE_MGR) {
	// 集群侧或全局最低版本达到二时，旧版 CephX 不再是候选。
	if (g_conf()->cephx_cluster_require_version >= 2 ||
	    g_conf()->cephx_require_version >= 2) {
	  dout(1) << m->get_source_inst()
                  << " supports cephx but not v2 and"
                  << " 'cephx [cluster] require version >= 2';"
                  << " disallowing cephx" << dendl;
	  supported.erase(CEPH_AUTH_CEPHX);
	}
      } else {
	// 普通客户端按服务侧或全局最低版本决定是否保留 CephX。
	if (g_conf()->cephx_service_require_version >= 2 ||
	    g_conf()->cephx_require_version >= 2) {
	  dout(1) << m->get_source_inst()
                  << " supports cephx but not v2 and"
                  << " 'cephx [service] require version >= 2';"
                  << " disallowing cephx" << dendl;
	  supported.erase(CEPH_AUTH_CEPHX);
	}
      }
    }

    int type;
    // 在筛选后的候选集中按本地配置选方法，实体类别仍决定使用哪套策略。
    if (entity_name.get_type() == CEPH_ENTITY_TYPE_MON ||
	entity_name.get_type() == CEPH_ENTITY_TYPE_OSD ||
	entity_name.get_type() == CEPH_ENTITY_TYPE_MDS ||
	entity_name.get_type() == CEPH_ENTITY_TYPE_MGR)
      // 集群守护进程匹配集群认证方法列表。
      type = mon.auth_cluster_required.pick(supported);
    else
      // 其他实体匹配服务认证方法列表。
      type = mon.auth_service_required.pick(supported);

    // 协议处理器由会话持有并在析构时释放，后续轮次沿用其挑战和编号状态。
    s->auth_handler = get_auth_service_handler(type, g_ceph_context, &mon);
    // 没有可用处理器时返回不支持该认证方法，随后关闭连接。
    if (!s->auth_handler) {
      dout(1) << "client did not provide supported auth type" << dendl;
      ret = -ENOTSUP;
      goto reply;
    }
    // 本轮需要启动协议，回包改用实际选中的方法号。
    start = true;
    proto = type;
  // 携带具体协议的后续包若找不到会话处理器，不能直接开始认证。
  } else if (!s->auth_handler) {
      dout(10) << "protocol specified but no s->auth_handler" << dendl;
      ret = -EINVAL;
      goto reply;
  }

  /* assign a new global_id? we assume this should only happen on the first
     request. If a client tries to send it later, it'll screw up its auth
     session */
  // 仅连接尚无编号时调用本地分配器。
  if (!s->con->peer_global_id) {
    // 可写参数只控制是否顺带准备扩号，预处理也可使用现有余量。
    s->con->peer_global_id = assign_global_id(paxos_writable);
    // 零表示本轮未取到编号，不能把它传给协议启动函数。
    if (!s->con->peer_global_id) {

      // 删除并清空刚选的处理器，重派原始首包时才能重新进入协商分支。
      delete s->auth_handler;
      s->auth_handler = NULL;

      // 主节点写阶段已检查扩号需求，此时挂起原请求而不发送失败回复。
      if (mon.is_leader() && paxos_writable) {
        dout(10) << "increasing global id, waitlisting message" << dendl;
        // 服务恢复活跃后重新分派，重试回调收到取消时直接结束。
        wait_for_active(op, new C_RetryMessage(this, op));
        goto done;
      }

      // 从节点不在本地扩大区间，通知主节点后保留原认证请求。
      if (!mon.is_leader()) {
	dout(10) << "not the leader, requesting more ids from leader" << dendl;
	int leader = mon.get_leader();
	MMonGlobalID *req = new MMonGlobalID();
	// 随请求带上当前上限，主节点实际按自己的进度计算新值。
	req->old_max_id = max_global_id;
	mon.send_mon_message(req, leader);
	// 等待提案结束后重派原消息，届时仍须重新检查编号余量。
	wait_for_finished_proposal(op, new C_RetryMessage(this, op));
	return true;
      }

      // 剩下的是主节点预处理缺号，返回假让框架进入可写阶段。
      ceph_assert(!paxos_writable);
      return false;
    }
    // 只有本地新领的编号才走新会话语义，旧编号走协议的重用流程。
    is_new_global_id = true;
  }

  try {
    // 首轮把实体和编号绑定到处理器，CephX 此时只产生服务端挑战。
    if (start) {
      // new session
      // 处理器分别写入本轮响应和连接上的权限信息。
      ret = s->auth_handler->start_session(entity_name,
					   s->con->peer_global_id,
					   is_new_global_id,
					   &response_bl,
					   &s->con->peer_caps_info);
    } else {
      // request
      // 后续消息复用协议状态，此路径不请求额外连接密钥。
      ret = s->auth_handler->handle_request(
	indata,
	0, // no connection_secret needed
	&response_bl,
	&s->con->peer_caps_info,
	nullptr, nullptr);
    }
    // 取不到认证服务密钥等情况可返回输入输出错误，此时保留处理器且暂不回包。
    if (ret == -EIO) {
      // 由服务等待队列接管原请求，唤醒后重新分派。
      wait_for_active(op, new C_RetryMessage(this,op));
      goto done;
    }
    // 正值才触发会话完成检查，零也可能只是发出挑战等待下一轮。
    if (ret > 0) {
      // 普通客户端首次完成时，监视器需确认全权标记或成功解析监视器权限才会标记会话已认证。
      if (!s->authenticated &&
	  mon.ms_handle_fast_authentication(s->con.get()) > 0) {
	finished = true;
      }
      // 无论权限安装结果如何，协议正返回值在回复中都折算成零。
      ret = 0;
    }
  // 后续载荷解码异常沿用参数错误的收尾路径。
  } catch (const ceph::buffer::error &err) {
    ret = -EINVAL;
    dout(0) << "caught error when trying to handle auth request, probably malformed request" << dendl;
  }

reply:
  // 回复包含本轮协议数据和连接编号，客户端据此决定是否继续交换。
  reply = new MAuthReply(proto, &response_bl, ret, s->con->peer_global_id);
  // 先将回复交给发送路径，再按结果决定是否关闭连接。
  mon.send_reply(op, reply);
  // 走到这里的负值是终止性错误，等待重试的分支已绕过回复。
  if (ret < 0) {
    /* auth has failed (key change?), close the session */
    dout(1) << "stopping due to failed auth (" << cpp_strerror(ret) << "): " << *s << dendl;
    // 请求关闭连接，避免在失败的会话上继续认证。
    s->con->shutdown();
  }
  // 只有首次成功完成会话认证才执行后续同步。
  if (finished) {
    // always send the latest monmap.
    // 对端携带的监视器映射版本落后时才补发最新映射。
    if (m->monmap_epoch < mon.monmap->get_epoch())
      mon.send_latest_monmap(m->get_connection().get());

    // 检查该会话的配置订阅，按需要补发配置。
    mon.configmon()->check_sub(s);
  }
done:
  // 已回复、丢弃或已登记重试都算本次分派已接管。
  return true;
}

// 监视器在命令入口检查会话权限，这里再区分本地读取和主节点更新。
bool AuthMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  int r = -1;
  bufferlist rdata;
  stringstream ss, ds;

  cmdmap_t cmdmap;
  // 命令参数无法解成映射时直接带解析原因回复。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    // ss has reason for failure
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string prefix;
  // 提取命令前缀决定由哪个阶段接管。
  cmd_getval(cmdmap, "prefix", prefix);
  // 这些命令即使最终没有写入也交给主节点判断，避免只按本地状态决定。
  if (prefix == "auth add" ||
      prefix == "auth rotate" ||
      prefix == "auth rotate-pending" ||
      prefix == "auth dump-keys" ||
      prefix == "auth wipe-rotating-service-keys" ||
      prefix == "auth del" ||
      prefix == "auth rm" ||
      prefix == "auth get-or-create" ||
      prefix == "auth get-or-create-key" ||
      prefix == "auth get-or-create-pending" ||
      prefix == "auth clear-pending" ||
      prefix == "auth commit-pending" ||
      prefix == "fs authorize" ||
      prefix == "auth import" ||
      prefix == "auth caps") {
    return false;
  }

  MonSession *session = op->get_session();
  // 读取密钥需要关联会话，缺失时拒绝请求。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return true;
  }

  // entity might not be supplied, but if it is, it should be valid
  string entity_name;
  // 导出可以省略实体名，有名字时必须能解析实体类型与标识。
  cmd_getval(cmdmap, "entity", entity_name);
  EntityName entity;
  // 无效名字直接报错，避免被当成导出全部实体。
  if (!entity_name.empty() && !entity.from_str(entity_name)) {
    ss << "invalid entity_auth " << entity_name;
    mon.reply_command(op, -EINVAL, ss.str(), get_last_committed());
    return true;
  }

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  // 先取得密钥环，再按是否指定实体选择导出范围。
  if (prefix == "auth export") {
    KeyRing keyring;
    // 导出的是密钥服务器当前内容，不包含本轮排队的增量。
    export_keyring(keyring);
    if (!entity_name.empty()) {
      EntityAuth eauth;
      // 指定实体时只编码命中的完整记录，找不到则报告不存在。
      if (keyring.get_auth(entity, eauth)) {
	_encode_auth(entity, eauth, rdata, f.get());
	r = 0;
      } else {
	ss << "no key for " << eauth;
	r = -ENOENT;
      }
    } else {
      // 未指定实体时按请求格式输出整个密钥环。
      if (f)
	keyring.encode_formatted("auth", f.get(), rdata);
      else
	keyring.encode_plaintext(rdata);
      r = 0;
    }
  } else if (prefix == "auth get" && !entity_name.empty()) {
    EntityAuth entity_auth;
    // 单实体读取直接查询密钥服务器，缺项返回不存在。
    if (!mon.get_auth(entity, entity_auth)) {
      ss << "failed to find " << entity_name << " in keyring";
      r = -ENOENT;
    } else {
      // 保留实体记录中的权限等信息，区别于只取主密钥的命令。
      _encode_auth(entity, entity_auth, rdata, f.get());
      r = 0;
    }
  } else if (prefix == "auth print-key" ||
	     prefix == "auth print_key" ||
	     prefix == "auth get-key") {
    EntityAuth auth;
    // 几种取密钥命令共用查询，失败时跳过后面的成功赋值。
    if (!mon.get_auth(entity, auth)) {
      ss << "don't have " << entity;
      r = -ENOENT;
      goto done;
    }
    // 两种输出格式都只取当前主密钥。
    if (f) {
      auth.key.encode_formatted("auth", f.get(), rdata);
    } else {
      auth.key.encode_plaintext(rdata);
    }
    r = 0;
  } else if (prefix == "auth list" ||
	     prefix == "auth ls") {
    if (f) {
      mon.encode_formatted("auth", f.get(), rdata);
    } else {
      mon.encode_plaintext(rdata);
    }
    r = 0;
    goto done;
  } else {
    // 未匹配到读命令或缺少必要实体名时按参数错误收尾。
    ss << "invalid command";
    r = -EINVAL;
  }

 done:
  rdata.append(ds);
  string rs;
  getline(ss, rs, '\0');
  // 读请求以当前已提交版本立即回复，无须等待下一次提案。
  mon.reply_command(op, r, rs, rdata, get_last_committed());
  return true;
}

// 将密钥服务器的实体集合导出到调用方提供的密钥环。
void AuthMonitor::export_keyring(KeyRing& keyring)
{
  mon.export_keyring(keyring);
}

// 按密钥环的实体顺序追加写入，遇到缺少权限的记录就停止。
int AuthMonitor::import_keyring(KeyRing& keyring)
{
  dout(10) << __func__ << " " << keyring.size() << " keys" << dendl;

  // 每轮处理一条完整实体记录，不在此处执行命令行权限的语法校验。
  for (map<EntityName, EntityAuth>::iterator p = keyring.get_keys().begin();
       p != keyring.get_keys().end();
       ++p) {
    // 缺少权限时返回参数错误，此前已经追加的增量不会在此撤销。
    if (p->second.caps.empty()) {
      dout(0) << "import: no caps supplied" << dendl;
      return -EINVAL;
    }
    // 同名实体也按整条记录写入，回放时会覆盖旧值。
    int err = add_entity(p->first, p->second);
    ceph_assert(err == 0);
  }
  return 0;
}

// 为当前密钥库中存在的实体登记删除操作。
int AuthMonitor::remove_entity(const EntityName &entity)
{
  dout(10) << __func__ << " " << entity << dendl;
  // 未找到时返回负错误码，由上层决定是否当作幂等成功。
  if (!mon.contains(entity))
    return -ENOENT;

  KeyServerData::Incremental auth_inc;
  auth_inc.name = entity;
  // 删除增量只需定位实体，无须复制原密钥或权限。
  auth_inc.op = KeyServerData::AUTH_INC_DEL;
  // 回放前实体仍在已应用的密钥库中。
  push_cephx_inc(auth_inc);

  return 0;
}

// 判断当前批次是否已有同名写入，不能据此推断提交后的最终状态。
bool AuthMonitor::entity_is_pending(EntityName& entity)
{
  // are we about to have it?
  // 顺序扫描待提交列表，找到首条匹配的写入即可结束。
  for (auto& p : pending_auth) {
    // 跳过只有编号上限的记录。
    if (p.inc_type == AUTH_DATA) {
      KeyServerData::Incremental inc;
      auto q = p.auth_data.cbegin();
      // 解码内层操作才能区分新增、覆盖、删除和轮换。
      decode(inc, q);
      // 同名删除不算待创建，只有写入操作会命中。
      if (inc.op == KeyServerData::AUTH_INC_ADD &&
          inc.name == entity) {
        return true;
      }
    }
  }
  return false;
}

// OSD 校验使用候选实体自带的整套权限进行比对。
int AuthMonitor::exists_and_matches_entity(
    const auth_entity_t& entity,
    bool has_secret,
    stringstream& ss)
{
  return exists_and_matches_entity(entity.name, entity.auth,
                                   entity.auth.caps, has_secret, ss);
}

// 区分实体缺失、内容冲突和完全匹配，供调用方决定是否需要创建。
int AuthMonitor::exists_and_matches_entity(
    const EntityName& name,
    const EntityAuth& auth,
    const map<string,bufferlist>& caps,
    bool has_secret,
    stringstream& ss)
{

  dout(20) << __func__ << " entity " << name << " auth " << auth
           << " caps " << caps << " has_secret " << has_secret << dendl;

  EntityAuth existing_auth;
  // does entry already exist?
  // 这里只查密钥服务器可见的记录，待提交冲突由调用方另行检查。
  if (mon.get_auth(name, existing_auth)) {
    // key match?
    // 调用方没有提供密钥时只核对权限，避免与空密钥比较。
    if (has_secret) {
      // 指定的主密钥不同属于同名冲突，返回负的已存在错误。
      if (!(existing_auth.key == auth.key)) {
        ss << "entity " << name << " exists but key does not match";
        return -EEXIST;
      }
    }

    // caps match?
    // 服务项数量也必须相同，已有额外权限同样视为不匹配。
    if (caps.size() != existing_auth.caps.size()) {
      ss << "entity " << name << " exists but caps do not match";
      return -EINVAL;
    }
    // 对每个服务核对名称及编码后的权限内容。
    for (auto& it : caps) {
      // 缺少服务或字节不一致均视为参数冲突，不尝试合并。
      if (existing_auth.caps.count(it.first) == 0 ||
          !existing_auth.caps[it.first].contents_equal(it.second)) {
        ss << "entity " << name << " exists but cap "
          << it.first << " does not match";
        return -EINVAL;
      }
    }

    // they match, no-op
    // 已有记录符合请求，无须重复写入。
    return 0;
  }
  // 只有未找到记录时才允许调用方走创建路径。
  return -ENOENT;
}

// 将实体名和完整认证记录封装成可新增也可覆盖的增量。
int AuthMonitor::add_entity(
    const EntityName& name,
    const EntityAuth& auth)
{

  // okay, add it.
  KeyServerData::Incremental auth_inc;
  auth_inc.op = KeyServerData::AUTH_INC_ADD;
  auth_inc.name = name;
  // 复制整条记录，调用方需事先保留希望沿用的密钥和权限。
  auth_inc.auth = auth;

  dout(10) << " add auth entity " << auth_inc.name << dendl;
  dout(30) << "    " << auth_inc.auth << dendl;
  // 成功只表示写入已排队，提案由外层控制。
  push_cephx_inc(auth_inc);
  return 0;
}

// 在销毁 OSD 前解析两个认证身份，判断是否还需要清理。
int AuthMonitor::validate_osd_destroy(
    int32_t id,
    const uuid_d& uuid,
    EntityName& cephx_entity,
    EntityName& lockbox_entity,
    stringstream& ss)
{
  // 调用方已暂缓 Paxos 发起提案，以便多个服务共同准备变更。
  ceph_assert(paxos.is_plugged());

  dout(10) << __func__ << " id " << id << " uuid " << uuid << dendl;

  // 守护进程按数字编号命名，解锁客户端按 OSD 的 UUID 命名。
  string cephx_str = "osd." + stringify(id);
  string lockbox_str = "client.osd-lockbox." + stringify(uuid);

  // 无法构造守护进程身份时终止校验，不进入删除阶段。
  if (!cephx_entity.from_str(cephx_str)) {
    dout(10) << __func__ << " invalid cephx entity '"
             << cephx_str << "'" << dendl;
    ss << "invalid cephx key entity '" << cephx_str << "'";
    return -EINVAL;
  }

  // 解锁客户端名称也要合法，即使最终没有对应记录。
  if (!lockbox_entity.from_str(lockbox_str)) {
    dout(10) << __func__ << " invalid lockbox entity '"
             << lockbox_str << "'" << dendl;
    ss << "invalid lockbox key entity '" << lockbox_str << "'";
    return -EINVAL;
  }

  // 两者都不存在才报告无需删除，剩余任一项仍须清理。
  if (!mon.contains(cephx_entity) &&
      !mon.contains(lockbox_entity)) {
    return -ENOENT;
  }

  return 0;
}

// 在 OSD 销毁的联合事务中登记实际存在的认证记录删除。
void AuthMonitor::do_osd_destroy(
     const EntityName& cephx_entity,
     const EntityName& lockbox_entity)
{
  // 同时要求外层暂缓提案且认证服务可写，才能并入这一批。
  ceph_assert(paxos.is_plugged());
  ceph_assert(is_writeable());

  dout(10) << __func__ << " cephx " << cephx_entity
                       << " lockbox " << lockbox_entity << dendl;

  bool removed = false;

  // 先删除守护进程身份，缺项不妨碍清理解锁客户端。
  int err = remove_entity(cephx_entity);
  if (err == -ENOENT) {
    dout(10) << __func__ << " " << cephx_entity << " does not exist" << dendl;
  } else {
    removed = true;
  }

  // 单独检查解锁客户端，允许只有这一项还在库中。
  err = remove_entity(lockbox_entity);
  if (err == -ENOENT) {
    dout(10) << __func__ << " " << lockbox_entity << " does not exist" << dendl;
  } else {
    removed = true;
  }

  // 两次都未产生增量时无需写入新的认证版本。
  if (!removed) {
    dout(10) << __func__ << " entities do not exist -- no-op." << dendl;
    return;
  }

  // given we have paxos plugged, this will not result in a proposal
  // being triggered, but it will still be needed so that we get our
  // pending state encoded into the paxos' pending transaction.
  // 将删除编码到共享待提交事务，发起共识的时机仍由外层控制。
  propose_pending();
}

// 用请求中的密钥文本和预先编码的权限构造一条 OSD 认证记录。
int _create_auth(
    EntityAuth& auth,
    const string& key,
    const map<string,bufferlist>& caps)
{
  // 空文本不能当作要求自动生成密钥。
  if (key.empty())
    return -EINVAL;
  try {
    // 解码失败统一返回参数错误，避免把不完整的记录交给调用方。
    auth.key.decode_base64(key);
  } catch (ceph::buffer::error& e) {
    return -EINVAL;
  }
  // 只有密钥解析成功才附上该身份的权限。
  auth.caps = caps;
  return 0;
}

// 为新 OSD 准备认证身份并检查幂等性，校验阶段不追加写入。
int AuthMonitor::validate_osd_new(
    int32_t id,
    const uuid_d& uuid,
    const string& cephx_secret,
    const string& lockbox_secret,
    auth_entity_t& cephx_entity,
    auth_entity_t& lockbox_entity,
    stringstream& ss)
{

  dout(10) << __func__ << " osd." << id << " uuid " << uuid << dendl;

  // 守护进程在对象存储侧有完整权限，在监视器和管理服务侧使用 OSD 模板。
  map<string,bufferlist> cephx_caps = {
    { "osd", _encode_cap("allow *") },
    { "mon", _encode_cap("allow profile osd") },
    { "mgr", _encode_cap("allow profile osd") }
  };
  // 解锁客户端只能通过指定命令读取此 UUID 对应的磁盘密钥项。
  map<string,bufferlist> lockbox_caps = {
    { "mon", _encode_cap("allow command \"config-key get\" "
        "with key=\"dm-crypt/osd/" +
        stringify(uuid) +
        "/luks\"") }
  };

  // 未提供解锁密钥时，后续校验和幂等判断只涉及守护进程。
  bool has_lockbox = !lockbox_secret.empty();

  // 两类身份分别绑定 OSD 编号和 UUID，与销毁路径使用同一命名规则。
  string cephx_name = "osd." + stringify(id);
  string lockbox_name = "client.osd-lockbox." + stringify(uuid);

  // 先把守护进程身份写入输出对象，解析失败时附带错误原因。
  if (!cephx_entity.name.from_str(cephx_name)) {
    dout(10) << __func__ << " invalid cephx entity '"
             << cephx_name << "'" << dendl;
    ss << "invalid cephx key entity '" << cephx_name << "'";
    return -EINVAL;
  }

  // 仅在请求提供了解锁密钥时填充第二个输出对象。
  if (has_lockbox) {
    if (!lockbox_entity.name.from_str(lockbox_name)) {
      dout(10) << __func__ << " invalid cephx lockbox entity '"
               << lockbox_name << "'" << dendl;
      ss << "invalid cephx lockbox entity '" << lockbox_name << "'";
      return -EINVAL;
    }
  }

  // 任一所需实体已有待提交写入时返回可重试错误，等结果可见再判断。
  if (entity_is_pending(cephx_entity.name) ||
      (has_lockbox && entity_is_pending(lockbox_entity.name))) {
    // If we have pending entities for either the cephx secret or the
    // lockbox secret, then our safest bet is to retry the command at
    // a later time. These entities may be pending because an `osd new`
    // command has been run (which is unlikely, due to the nature of
    // the operation, which will force a paxos proposal), or (more likely)
    // because a competing client created those entities before we handled
    // the `osd new` command. Regardless, let's wait and see.
    return -EAGAIN;
  }

  // 守护进程密钥必须非空且能解码，失败时不创建任何实体。
  if (!is_valid_cephx_key(cephx_secret)) {
    ss << "invalid cephx secret.";
    return -EINVAL;
  }

  // 可选解锁密钥一旦提供，也必须通过相同格式检查。
  if (has_lockbox && !is_valid_cephx_key(lockbox_secret)) {
    ss << "invalid cephx lockbox secret.";
    return -EINVAL;
  }

  // 将已检查的密钥与固定权限组合，供存在性比对和执行阶段共用。
  int err = _create_auth(cephx_entity.auth, cephx_secret, cephx_caps);
  ceph_assert(0 == err);

  bool cephx_is_idempotent = false, lockbox_is_idempotent = false;
  // 传入真要求同时核对已有主密钥和整套权限。
  err = exists_and_matches_entity(cephx_entity, true, ss);

  // 缺项留待创建，其他负值表示冲突，不能覆盖。
  if (err != -ENOENT) {
    if (err < 0) {
      return err;
    }
    ceph_assert(0 == err);
    // 已有且匹配的守护进程身份可在执行阶段跳过。
    cephx_is_idempotent = true;
  }

  if (has_lockbox) {
    // 为解锁身份使用限制到该 UUID 的权限，而非守护进程权限。
    err = _create_auth(lockbox_entity.auth, lockbox_secret, lockbox_caps);
    ceph_assert(err == 0);
    // 解锁记录同样需要密钥和权限都匹配。
    err = exists_and_matches_entity(lockbox_entity, true, ss);
    if (err != -ENOENT) {
      // 任一冲突都会阻止整个创建步骤，前面只填充了输出对象。
      if (err < 0) {
        return err;
      }
      ceph_assert(0 == err);
      lockbox_is_idempotent = true;
    }
  }

  // 所有所需身份均匹配时返回正的 EEXIST，供 OSDMonitor 识别幂等请求。
  if (cephx_is_idempotent && (!has_lockbox || lockbox_is_idempotent)) {
    return EEXIST;
  }

  // 返回零表示至少还有一项需要补写。
  return 0;
}

// 使用前一步已校验的记录，在 OSD 创建事务中补写缺失身份。
int AuthMonitor::do_osd_new(
    const auth_entity_t& cephx_entity,
    const auth_entity_t& lockbox_entity,
    bool has_lockbox)
{
  // 确保各服务准备完成前不会先发出单独的认证提案。
  ceph_assert(paxos.is_plugged());

  dout(10) << __func__ << " cephx " << cephx_entity.name
           << " lockbox ";
  if (has_lockbox) {
    *_dout << lockbox_entity.name;
  } else {
    *_dout << "n/a";
  }
  *_dout << dendl;

  // we must have validated before reaching this point.
  // if keys exist, then this means they also match; otherwise we would
  // have failed before calling this function.
  // 已存在记录的内容由校验阶段确认，执行阶段只检查是否缺失。
  bool cephx_exists = mon.contains(cephx_entity.name);

  if (!cephx_exists) {
    // 缺少守护进程身份时追加预先准备的完整记录。
    int err = add_entity(cephx_entity.name, cephx_entity.auth);
    ceph_assert(0 == err);
  }

  // 未请求解锁身份时不读取其输出对象。
  if (has_lockbox &&
      !mon.contains(lockbox_entity.name)) {
    // 只为缺失的解锁身份排队，保留已有的匹配记录。
    int err = add_entity(lockbox_entity.name, lockbox_entity.auth);
    ceph_assert(0 == err);
  }

  // given we have paxos plugged, this will not result in a proposal
  // being triggered, but it will still be needed so that we get our
  // pending state encoded into the paxos' pending transaction.
  // 把本服务增量并入暂缓发送的事务，返回零时尚未等到提交。
  propose_pending();
  return 0;
}

// 用目标服务自己的语法解析权限文本，错误说明由解析器写给调用方。
template<typename CAP_ENTITY_CLASS>
bool AuthMonitor::_was_parsing_fine(const string& entity, const string& caps,
  ostream* out)
{
  CAP_ENTITY_CLASS cap;

  // 这里只判断权限能否解析，不检查某个会话能否执行具体命令。
  if (!cap.parse(caps, out)) {
    dout(20) << "Parsing " << entity << " caps failed. " << entity <<
		" cap: " << caps << dendl;
    return false;
  }

  return true;
}

// 根据服务类型和监视器配置决定需要执行哪些权限语法检查。
bool AuthMonitor::valid_caps(const string& entity, const string& caps,
			     ostream *out)
{
  // 监视器自身的权限始终由 MonCap 解析。
  if (entity == "mon") {
    return _was_parsing_fine<MonCap>(entity, caps, out);
  }

  // 未启用全面校验时其他类型直接通过，包括未识别的服务名。
  if (!g_conf().get_val<bool>("mon_auth_validate_all_caps")) {
    return true;
  }

  // 全面校验分别采用管理服务、对象存储和元数据服务的解析器。
  if (entity == "mgr") {
    return _was_parsing_fine<MgrCap>(entity, caps, out);
  } else if (entity == "osd") {
    return _was_parsing_fine<OSDCap>(entity, caps, out);
  } else if (entity == "mds") {
    return _was_parsing_fine<MDSAuthCaps>(entity, caps, out);
  } else {
    // 未知服务无法选择解析器，即使没有错误输出流也返回失败。
    if (out) {
      *out << "unknown cap type '" << entity << "'";
    }
    return false;
  }

  return true;
}

// 逐项检查命令提供的服务权限，空集合不会触发解析失败。
bool AuthMonitor::valid_caps(const map<string, string>& caps, ostream *out)
{
  for (const auto& kv : caps) {
    // 首个无效项即结束检查，保留对应服务给出的原因。
    if (!valid_caps(kv.first, kv.second, out)) {
      return false;
    }
  }
  return true;
}

// 解析命令所选密钥类型，并依次检查集群兼容性和创建策略。
int AuthMonitor::get_cipher_type(const cmdmap_t& cmdmap, std::ostream& ss) const
{
  static const std::string PREFERRED = "preferred";
  std::string key_string_type;
  std::string cmd_key_string_type;
  // 省略类型与显式请求首选类型走相同路径。
  cmd_getval_or<std::string>(cmdmap, "key_type"sv, cmd_key_string_type, PREFERRED);
  int key_type;
  if (cmd_key_string_type == PREFERRED) {
    // 首选值来自当前监视器映射，错误信息同时展示实际类型。
    key_type = mon.monmap->auth_preferred_cipher;
    key_string_type = fmt::format("`preferred' AKA {}", CryptoManager::get_key_type_name(key_type));
  } else {
    // 显式名称先转换为类型编号，无法识别时返回参数错误。
    key_type = CryptoManager::get_key_type(cmd_key_string_type);
    if (key_type < 0) {
      ss << "invalid key type: " << cmd_key_string_type;
      return -EINVAL;
    }
    key_string_type = CryptoManager::get_key_type_name(key_type);
  }
  // 使用此类型要求当前法定人数共同支持相应特性，否则返回不支持。
  if (key_type == CEPH_CRYPTO_AES256KRB5 &&
      !mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K)) {
    ss << "all monitors must support FEATURE_CEPHX_AUTH_AES256K to use AES256KRB5 keys";
    return -ENOTSUP;
  }
  // 依据密钥管理器给出的集合区分安全类型和需要额外许可的类型。
  auto&& secure_key_types = CryptoManager::get_secure_key_types();
  if (!secure_key_types.contains(key_type)) {
    // 未开启例外配置时拒绝创建集合外的密钥。
    if (!cct->_conf.get_val<bool>("mon_auth_allow_insecure_key")) {
      ss << "creating key with insecure key type (\"" << key_string_type << "\") not allowed";
      return -EPERM;
    }
  }
  // 即使允许创建旧类型，仍须满足监视器映射中的认证允许列表。
  auto& allowed_ciphers = mon.monmap->auth_allowed_ciphers;
  // 不能用于集群认证的类型在生成密钥前即被拒绝。
  if (auto it = std::find(allowed_ciphers.begin(), allowed_ciphers.end(), key_type); it == allowed_ciphers.end()) {
    ss << "refusing to create key with type ("
       << key_string_type
       << ") that cannot be used for auth (auth_allowed_ciphers)";
    return -EPERM;
  }
  return key_type;
}


// 主节点处理可能修改认证库的命令，区分立即应答与等待提交的路径。
bool AuthMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  stringstream ss, ds;
  bufferlist rdata; // holds data that'll be printed on client's stdout
  string rs;
  // 未匹配合法命令时保留参数错误，具体分支可覆盖它。
  int err = -EINVAL;

  cmdmap_t cmdmap;
  // 重新解析原消息，失败时直接带上解析原因回复。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    // ss has reason for failure
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, rdata, get_last_committed());
    return true;
  }

  string prefix;
  vector<string> caps_vec;
  map<string, string> ceph_caps;
  string entity_name;
  EntityName entity;

  // 前缀决定参数解释方式以及是否需要创建密钥。
  cmd_getval(cmdmap, "prefix", prefix);

  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  MonSession *session = op->get_session();
  // 写入阶段仍需有关联会话，缺失时立即拒绝。
  if (!session) {
    mon.reply_command(op, -EACCES, "access denied", rdata, get_last_committed());
    return true;
  }

  // 先取原始权限参数，文件系统授权另有路径和可选标记语法。
  cmd_getval(cmdmap, "caps", caps_vec);
  // fs authorize command's can have odd number of caps arguments
  if (prefix != "fs authorize") {
    // 普通权限必须按服务名和权限文本成对出现。
    if ((caps_vec.size() % 2) != 0) {
      ss << "bad capabilities request; odd number of arguments";
      err = -EINVAL;
      goto done;
    } else {
      // 每次消费一对参数，同名服务重复出现时插入操作保留首次值。
      for (size_t i = 0; i < caps_vec.size(); i += 2) {
	ceph_caps.insert({caps_vec[i], caps_vec[i + 1]});
      }
    }
  }

  cmd_getval(cmdmap, "entity", entity_name);
  // 非空实体名必须能拆成类型和标识，失败时不进入具体命令。
  if (!entity_name.empty() && !entity.from_str(entity_name)) {
    ss << "bad entity name";
    err = -EINVAL;
    goto done;
  }

  if (prefix == "auth import") {
    // 导入命令从消息数据段取得密钥环，不能用空数据代替。
    bufferlist bl = m->get_data();
    if (bl.length() == 0) {
      ss << "auth import: no data supplied";
      getline(ss, rs);
      mon.reply_command(op, -EINVAL, rs, get_last_committed());
      return true;
    }
    auto iter = bl.cbegin();
    KeyRing keyring;
    try {
      // 先解码整个密钥环，编码错误时尚未向本批追加记录。
      decode(keyring, iter);
    } catch (const ceph::buffer::error &ex) {
      ss << "error decoding keyring" << " " << ex.what();
      err = -EINVAL;
      goto done;
    }
    // 逐条检查是否带权限并排队，导入函数可能在中途返回错误。
    err = import_keyring(keyring);
    // 缺少权限时立即报错，此处没有清空先前已经排队的记录。
    if (err < 0) {
      ss << "auth import: no caps supplied";
      getline(ss, rs);
      mon.reply_command(op, -EINVAL, rs, get_last_committed());
      return true;
    }
    err = 0;
    // 将成功回复交给提交队列，等本轮各服务应用完成再发送。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
					      get_last_committed() + 1));
    return true;
  } else if (prefix == "auth add" && !entity_name.empty()) {
    /* expected behavior:
     *  - if command reproduces current state, return 0.
     *  - if command adds brand new entity, handle it.
     *  - if command adds new state to existing entity, return error.
     */
    KeyServerData::Incremental auth_inc;
    auth_inc.name = entity;
    bufferlist bl = m->get_data();
    // 是否提供密钥环决定后面是否要核对给定密钥或生成新密钥。
    bool has_keyring = (bl.length() > 0);

    // 即使提供了密钥环，也会先检查命令指定或默认的密钥类型。
    int key_type = get_cipher_type(cmdmap, ss);
    if (key_type < 0) {
      err = key_type;
      goto done;
    }

    KeyRing new_keyring;
    // 只有附带数据时才尝试恢复外部密钥环。
    if (has_keyring) {
      auto iter = bl.cbegin();
      try {
        // 无法解码时返回参数错误，不回退到随机生成。
        decode(new_keyring, iter);
      } catch (const ceph::buffer::error &ex) {
        ss << "error decoding keyring";
        err = -EINVAL;
        goto done;
      }
    }

    map<string, bufferlist> encoded_caps;
    // 先校验命令行权限并编码，密钥环自带的权限在后面单独取出。
    if (err = _check_and_encode_caps(ceph_caps, encoded_caps, ss); err < 0) {
      goto done;
    }

    // are we about to have it?
    // 同名写入已经排队时直接等待该批提交，不再比较此次提供的内容。
    if (entity_is_pending(entity)) {
      // 正常提交后直接回复成功，不再执行匹配检查，收到重试信号则重新分派。
      wait_for_commit(op,
          new Monitor::C_Command(mon, op, 0, rs, get_last_committed() + 1));
      return true;
    }

    // pull info out of provided keyring
    EntityAuth new_inc;
    if (has_keyring) {
      // 附件必须包含命令指定的实体，不能借用其他身份的密钥。
      if (!new_keyring.get_auth(auth_inc.name, new_inc)) {
	ss << "key for " << auth_inc.name
	   << " not found in provided keyring";
	err = -EINVAL;
	goto done;
      }
      // 两处同时指定权限时拒绝请求，避免隐式合并或覆盖。
      if (!encoded_caps.empty() && !new_inc.caps.empty()) {
	ss << "caps cannot be specified both in keyring and in command";
	err = -EINVAL;
	goto done;
      }
      // 命令没有给出权限时沿用密钥环中已编码的权限。
      if (encoded_caps.empty()) {
	encoded_caps = new_inc.caps;
      }
    }

    // 按全量权限检查已有记录，仅在附带密钥环时同时比较主密钥。
    err = exists_and_matches_entity(auth_inc.name, new_inc,
                                    encoded_caps, has_keyring, ss);
    // if entity/key/caps do not exist in the keyring, just fall through
    // and add the entity; otherwise, make sure everything matches (in
    // which case it's a no-op), because if not we must fail.
    // 只有实体缺失才继续创建，冲突和完全匹配都立即回复。
    if (err != -ENOENT) {
      if (err < 0) {
        goto done;
      }
      // no-op.
      ceph_assert(err == 0);
      goto done;
    }
    err = 0;

    // okay, add it.
    // 没有外部密钥时才使用选定类型生成新密钥。
    if (!has_keyring) {
      dout(10) << "AuthMonitor::prepare_command generating random key for "
        << auth_inc.name << dendl;
      new_inc.key.create(g_ceph_context, key_type);
    }
    // 将选定来源的权限写入即将提交的完整记录。
    new_inc.caps = encoded_caps;

    // 把新实体排入本批，尚不能向客户端确认已可使用。
    err = add_entity(auth_inc.name, new_inc);
    ceph_assert(err == 0);

    ss << "added key for " << auth_inc.name;
    getline(ss, rs);
    // 提交并应用后回复新增结果，回调收到重试信号时重新分派命令。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
						   get_last_committed() + 1));
    return true;
  } else if ((prefix == "auth get-or-create-pending" ||
	      prefix == "auth rotate-pending" ||
	      prefix == "auth clear-pending" ||
	      prefix == "auth commit-pending")) {
    // 候选密钥的创建、清除和转正都要求最低监视器版本达到 Quincy。
    if (mon.monmap->min_mon_release < ceph_release_t::quincy) {
      err = -EPERM;
      ss << "pending_keys are not available until after upgrading to quincy";
      goto done;
    }

    EntityAuth entity_auth;
    // 只能给已有身份操作候选密钥，不能借此创建新实体。
    if (!mon.get_auth(entity, entity_auth)) {
      ss << "entity " << entity << " does not exist";
      err = -ENOENT;
      goto done;
    }

    // 这些子命令共享类型检查，清除和转正也会经过这里。
    int key_type = get_cipher_type(cmdmap, ss);
    if (key_type < 0) {
      err = key_type;
      goto done;
    }

    // is there an uncommitted change (add or delete) for this entity?
    // retry once it commits, so a resent command returns the pending key
    // 扫描当前批次中可能改变该实体的操作，防止沿用即将失效的记录。
    for (auto& p : pending_auth) {
      if (p.inc_type == AUTH_DATA) {
	KeyServerData::Incremental auth_inc;
	auto q = p.auth_data.cbegin();
	// 从认证载荷中取出操作码和实体名。
	decode(auth_inc, q);
	// 同名写入或删除都要求稍后重新读取，编号和轮换更新不阻塞。
	if ((auth_inc.op == KeyServerData::AUTH_INC_ADD ||
	     auth_inc.op == KeyServerData::AUTH_INC_DEL) &&
	    auth_inc.name == entity) {
	  // 等提案结束后重新分派原请求，避免重发时生成第二把候选密钥。
	  wait_for_finished_proposal(op, new C_RetryMessage(this, op));
	  return true;
	}
      }
    }

    // 获取和轮换候选密钥共用逻辑，已有候选值时优先复用。
    if (prefix == "auth get-or-create-pending" ||
        prefix == "auth rotate-pending") {
      KeyRing kr;
      bool exists = false;
      // 候选槽非空时先按当前策略检查能否继续使用。
      if (!entity_auth.pending_key.empty()) {
	// 已有候选类型不再允许时要求先清除，不自动替换。
	if (!mon.is_cipher_allowed(entity_auth.pending_key.get_type())) {
	  ss << "entity " << entity << " has a pending key of type "
	     << CryptoManager::get_key_type_name(entity_auth.pending_key.get_type())
	     << " that auth_allowed_ciphers no longer allows; run `auth clear-pending` first";
	  err = -EPERM;
	  goto done;
	}
	// 只有显式指定类型才要求与现有候选类型相同。
	if (cmdmap.count("key_type") &&
	    (int)entity_auth.pending_key.get_type() != key_type) {
	  ss << "entity " << entity << " already has a pending key of type "
	     << CryptoManager::get_key_type_name(entity_auth.pending_key.get_type())
	     << "; run `auth clear-pending` first";
	  err = -EEXIST;
	  goto done;
	}
	// 返回当前主密钥和已有候选密钥，不追加写入。
	kr.add(entity, entity_auth.key, entity_auth.pending_key);
	err = 0;
	exists = true;
      } else {
	KeyServerData::Incremental auth_inc;
	auth_inc.op = KeyServerData::AUTH_INC_ADD;
	auth_inc.name = entity;
	// 从原记录复制主密钥与权限，只为候选槽生成新值。
	auth_inc.auth = entity_auth;
	auth_inc.auth.pending_key.create(g_ceph_context, key_type);
	// 新候选值排入共识更新，主密钥此时仍然保留。
	push_cephx_inc(auth_inc);
	// 回包使用同一份候选值，避免与实际提交的记录不一致。
	kr.add(entity, auth_inc.auth.key, auth_inc.auth.pending_key);
      }
      // 两种编码都在等待提交前准备好，发送时机取决于是否新建。
      if (f) {
	kr.encode_formatted("auth", f.get(), rdata);
      } else {
	kr.encode_plaintext(rdata);
      }
      // 复用已提交值时直接回复，无需等待新的认证版本。
      if (exists) {
	goto done;
      }
    } else if (prefix == "auth clear-pending") {
      // 候选槽已空时重复清除直接成功。
      if (entity_auth.pending_key.empty()) {
	err = 0;
	goto done;
      }
      KeyServerData::Incremental auth_inc;
      auth_inc.op = KeyServerData::AUTH_INC_ADD;
      auth_inc.name = entity;
      auth_inc.auth = entity_auth;
      // 只清空候选槽，保留原主密钥和权限。
      auth_inc.auth.pending_key.clear();
      // 用整条覆盖增量持久化清除结果。
      push_cephx_inc(auth_inc);
    } else if (prefix == "auth commit-pending") {
      // 没有候选值时返回成功并说明没有可转正的密钥。
      if (entity_auth.pending_key.empty()) {
	err = 0;
	ss << "no pending key";
	goto done;
      }
      KeyServerData::Incremental auth_inc;
      auth_inc.op = KeyServerData::AUTH_INC_ADD;
      auth_inc.name = entity;
      auth_inc.auth = entity_auth;
      // 显式转正无需等待认证端报告，在同一记录内换主密钥并清空候选槽。
      auth_inc.auth.key = auth_inc.auth.pending_key;
      auth_inc.auth.pending_key.clear();
      // 将转正后的完整状态排队，避免拆成两个版本。
      push_cephx_inc(auth_inc);
    }
    // 发生变更的子命令统一等待提交，回调保存已编码的回复数据。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs, rdata,
					      get_last_committed() + 1));
    return true;
  } else if ((prefix == "auth get-or-create-key" ||
	      prefix == "auth get-or-create") &&
	     !entity_name.empty()) {
    // auth get-or-create <name> [mon osdcapa osd osdcapb ...]

    map<string, bufferlist> wanted_caps;
    // 将请求权限编码为可与现有服务项逐字节比较的形式。
    if (err = _check_and_encode_caps(ceph_caps, wanted_caps, ss); err < 0) {
      goto done;
    }

    // 查询已有实体前也会检查所选密钥类型，失败时原样返回错误码。
    int key_type = get_cipher_type(cmdmap, ss);
    if (key_type < 0) {
      err = key_type;
      goto done;
    }

    // do we have it?
    EntityAuth entity_auth;
    // 先查已应用记录，只有不存在时才查本轮待提交列表。
    if (mon.get_auth(entity, entity_auth)) {
      // 这里只核对请求列出的服务，已有其他服务权限不会导致冲突。
      for (const auto &sys_cap : wanted_caps) {
	// 缺项或同名权限内容不同都报错，不借获取命令修改授权。
	if (entity_auth.caps.count(sys_cap.first) == 0 ||
	    !entity_auth.caps[sys_cap.first].contents_equal(sys_cap.second)) {
	  ss << "key for " << entity << " exists but cap " << sys_cap.first
            << " does not match";
	  err = -EINVAL;
	  goto done;
	}
      }

      // 只取密钥的形式仅返回主密钥，普通文本先写入数据流。
      if (prefix == "auth get-or-create-key") {
        if (f) {
          entity_auth.key.encode_formatted("auth", f.get(), rdata);
        } else {
          ds << entity_auth.key;
        }
      } else {
	// 完整形式带上主密钥和候选值，结构化输出还可补入现有权限。
	_encode_key(entity, entity_auth, rdata, f.get(), true,
		    &entity_auth.caps);
      }
      err = 0;
      // 读取已有匹配记录无需发起提案。
      goto done;
    }

    // ...or are we about to?
    // 已应用库中没有实体时再查本轮是否已有同名创建。
    for (vector<Incremental>::iterator p = pending_auth.begin();
	 p != pending_auth.end();
	 ++p) {
      // 只有认证载荷可能包含实体写入。
      if (p->inc_type == AUTH_DATA) {
	KeyServerData::Incremental auth_inc;
	auto q = p->auth_data.cbegin();
	decode(auth_inc, q);
	// 同名写入已在队列中时不重复生成密钥。
	if (auth_inc.op == KeyServerData::AUTH_INC_ADD &&
	    auth_inc.name == entity) {
	  // 此处登记的是不带结果数据的成功回调，并未重新排队读取密钥。
	  wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
						get_last_committed() + 1));
	  return true;
	}
      }
    }

    // create it
    KeyServerData::Incremental auth_inc;
    auth_inc.op = KeyServerData::AUTH_INC_ADD;
    auth_inc.name = entity;
    // 两处都没有同名记录时生成主密钥并绑定请求中的权限。
    auth_inc.auth.key.create(g_ceph_context, key_type);
    auth_inc.auth.caps = wanted_caps;

    // 先追加完整记录，再用这份记录构造提交成功后的回复。
    push_cephx_inc(auth_inc);

    // 仅取密钥时按所选格式返回新生成的主密钥。
    if (prefix == "auth get-or-create-key") {
      if (f) {
        auth_inc.auth.key.encode_formatted("auth", f.get(), rdata);
      } else {
        ds << auth_inc.auth.key;
      }
    } else {
      // 新实体没有候选密钥，结构化输出可附带请求权限。
      _encode_key(entity, auth_inc.auth, rdata, f.get(), false,
		  &wanted_caps);
    }

    // 合并文本输出后交由回调持有，避免依赖栈上的临时流。
    rdata.append(ds);
    getline(ss, rs);
    // 各服务应用完成后才能回复，让客户端收到密钥时本地已能查到它。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs, rdata,
					      get_last_committed() + 1));
    return true;
  } else if (prefix == "fs authorize") {
    string filesystem;
    // 文件系统授权将一组路径权限展开为监视器、元数据和对象存储三类授权。
    cmd_getval(cmdmap, "filesystem", filesystem);
    // 监视器从只读权限开始，指定文件系统时再加名称限制。
    string mon_cap_string = "allow r";
    string mds_cap_string, osd_cap_string;
    string osd_cap_wanted = "r";
    // 所有路径共享数据池写入需求，任一路径要求写即可置位。
    bool osd_cap_needs_w = false;

    // 先核对可能用于创建新身份的密钥类型，已有身份也经过此检查。
    int key_type = get_cipher_type(cmdmap, ss);
    if (key_type < 0) {
      err = key_type;
      goto done;
    }

    const Filesystem* fs = nullptr;
    // 通配名称跳过单个文件系统查找，其余名称必须能在当前映射中解析。
    if (filesystem != "*" && filesystem != "all") {
      // 从元数据监视器取得文件系统映射，供名称校验及生成权限使用。
      const auto& fsmap = mon.mdsmon()->get_fsmap();
      fs = fsmap.get_filesystem(filesystem);
      // 找不到目标时返回参数错误，不生成无范围限制的授权。
      if (fs == nullptr) {
	ss << "filesystem " << filesystem << " does not exist.";
	err = -EINVAL;
	goto done;
      } else {
	// 用映射中的文件系统名限定监视器读取范围。
	mon_cap_string += " fsname=" + string(fs->get_mds_map().get_fs_name());
      }
    }

    // 每轮至少需要路径和权限两个参数，末尾孤立参数不会进入循环。
    for (auto it = caps_vec.begin();
	 it != caps_vec.end() && (it + 1) != caps_vec.end();
	 it += 2) {
      const string &path = *it;
      const string &cap = *(it + 1);
      bool root_squash = false;
      // 可选的根用户限制只属于当前路径，多消耗一个参数后再处理下一组。
      if ((it + 2) != caps_vec.end() && *(it + 2) == "root_squash") {
	root_squash = true;
	++it;
      }

      char last = '\0';
      // 逐字符检查本路径的权限顺序，同时累计数据池写入需求。
      for (char c : cap) {
        dout(25) << "permission flag: " << c << dendl;
	// 当前字符必须大于前一个比较值，重复或逆序都会报错。
	if (last >= c) {
	  ss << "Permission flags (except 'rw') must be specified in alphabetical order.";
	  err = -EINVAL;
	  goto done;
	}
        // 连续读写标志按一个整体处理，后续标志从头比较顺序。
        if (last == 'r' && c == 'w') {
          /* treat 'rw' as a unit permitted at beginning: */
          last = '\0';
        } else {
          last = c;
        }
	switch (c) {
        case 'r':
          break;
        case '*':
          // 全权限通配符必须单独出现，不允许与其他标志拼接。
          if (cap != "*"sv) {
	    ss << "Permission '*' implies all, remove other caps.";
	    err = -EINVAL;
	    goto done;
          }
          // 全权限包含数据写入，后面生成对象存储权限时要加写标志。
          osd_cap_needs_w = true;
          break;
        case 'w':
          // 显式写权限同样作用于这一文件系统的数据池。
          osd_cap_needs_w = true;
          break;
	// 这些附加标志保留给元数据服务，不单独扩大数据池写权限。
	case 'p':
	  break;
	case 's':
	  break;
	case 'q':
	  break;
	case 'Q':
	  break;
	default:
	  // 遇到未识别的标志即中止整条授权命令。
	  ss << "Unknown permission flag '" << c << "'.";
	  err = -EINVAL;
	  goto done;
	}
      }

      // 每个路径生成独立的元数据授权子句，多个子句用逗号分隔。
      mds_cap_string += mds_cap_string.empty() ? "" : ", ";
      mds_cap_string += "allow " + cap;

      // 仅针对具体文件系统时给每个子句加名称限定。
      if (filesystem != "*" && filesystem != "all" && fs != nullptr) {
	mds_cap_string += " fsname=" + string(fs->get_mds_map().get_fs_name());
      }

      // 根目录覆盖整个目录树，其他路径才附加路径限制。
      if (path != "/") {
	mds_cap_string += " path=" + path;
      }

      // 将根用户限制写入当前子句，下一轮重新判断。
      if (root_squash) {
	mds_cap_string += " root_squash";
      }
    }

    // 根据所有路径累计的结果决定数据池是只读还是读写。
    if (osd_cap_needs_w) {
      osd_cap_wanted += 'w';
    }
    osd_cap_string += osd_cap_string.empty() ? "" : ", ";
    // 对象存储权限用 CephFS 应用标签和数据归属限定范围，不携带目录路径。
    osd_cap_string += "allow " + osd_cap_wanted
      + " tag " + pg_pool_t::APPLICATION_NAME_CEPHFS
      + " data=" + filesystem;

    map<string, bufferlist> encoded_caps;
    // 汇总三种服务的权限，后续按服务分别解析和合并。
    map<string, string> newcaps = {
      {"mon", mon_cap_string},
      {"osd", osd_cap_string},
      {"mds", mds_cap_string}
    };
    // 先校验新生成的文本，有错误时不读取或改写现有授权。
    if (err = _check_and_encode_caps(newcaps, encoded_caps, ss); err < 0) {
      goto done;
    }

    EntityAuth entity_auth;
    // 已有实体走权限合并路径，缺失实体在下方生成新密钥。
    if (mon.get_auth(entity, entity_auth)) {
      // 将合并结果写回新权限表，返回值区分解析错误、无变化和需要更新。
      int rv = _gen_wanted_caps(entity_auth, newcaps, ss);
      ceph_assert(rv == CAPS_UPDATE_REQD or rv == CAPS_UPDATE_NOT_REQD or
	          rv == CAPS_PARSING_ERR);
      // 合并解析失败时直接跳到回复，错误码仍沿用前面校验成功时的零值。
      if (rv == CAPS_PARSING_ERR) {
	goto done;
      // 已满足请求时只回复无需修改，不产生新版本。
      } else if (rv == CAPS_UPDATE_NOT_REQD) {
	ss << "no update for caps of " << entity;
	err = 0;
	goto done;
      }

      dout(20) << "caps that will be enforced -" << dendl;
      for (const auto& it : newcaps) {
	dout(20) << it.first << " cap = \"" << it.second << "\"" << dendl;
      }

      // 用合并后的权限表更新原实体，成功时内部已经登记提交回调。
      err = _update_caps(entity, key_type, newcaps, op, ss, ds, &rdata, f.get());
      // 成功直接返回以免重复应答，错误则由公共出口回复。
      if (err == 0) {
	return true;
      } else {
	goto done;
      }
    }

    // 目标尚不存在时用三类权限创建实体并登记提交后的密钥回复。
    err = _create_entity(entity, key_type, newcaps, op, ss, ds, &rdata, f.get());
    if (err == 0) {
      return true;
    } else {
      goto done;
    }
  } else if (prefix == "auth caps" && !entity_name.empty()) {
    // 直接设置权限会替换整张权限表，更新模式不会按传入类型重新生成密钥。
    err = _update_caps(entity, CEPH_CRYPTO_AES256KRB5, ceph_caps, op, ss, ds, &rdata, f.get());
    if (err == 0) {
      return true;
    } else {
      goto done;
    }
  } else if ((prefix == "auth del" || prefix == "auth rm") &&
             !entity_name.empty()) {
    KeyServerData::Incremental auth_inc;
    auth_inc.name = entity;
    // 删除不存在的身份按幂等成功回复。
    if (!mon.contains(auth_inc.name)) {
      err = 0;
      goto done;
    }
    // 以实体名登记删除，实际移除发生在回放阶段。
    auth_inc.op = KeyServerData::AUTH_INC_DEL;
    push_cephx_inc(auth_inc);

    // 等删除应用后再向命令发送方确认。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
					      get_last_committed() + 1));
    return true;
  } else if (prefix == "auth rotate") {
    // 完整轮换必须明确目标身份，不能省略实体名。
    if (entity_name.empty()) {
      ss << "bad entity name";
      err = -EINVAL;
      goto done;
    }

    // 按本次命令和集群策略确定新主密钥类型。
    int key_type = get_cipher_type(cmdmap, ss);
    if (key_type < 0) {
      err = key_type;
      goto done;
    }

    EntityAuth entity_auth;
    // 先读完整记录以保留权限，缺失时不自动创建。
    if (!mon.get_auth(entity, entity_auth)) {
      ss << "entity does not exist";
      err = -ENOENT;
      goto done;
    }

    // 在副本中生成新主密钥，随后废弃原候选值。
    entity_auth.key.create(g_ceph_context, key_type);
    // a full rotation supersedes any pending key
    entity_auth.pending_key.clear();

    KeyServerData::Incremental auth_inc;
    auth_inc.op = KeyServerData::AUTH_INC_ADD;
    auth_inc.name = entity;
    auth_inc.auth = entity_auth;
    // 将两处密钥变化作为同一条覆盖操作排队。
    push_cephx_inc(auth_inc);

    // 编码更新后的身份记录，回复中的密钥与待提交值一致。
    _encode_auth(entity, entity_auth, rdata, f.get());
    // 等提交应用后再返回新记录。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs, rdata,
                                              get_last_committed() + 1));
    return true;
  } else if (prefix == "auth dump-keys") {
    if (f) {
      f->open_object_section("keys");
      mon.dump(f.get());
      f->close_section();
      f->flush(ds);
      err = 0;
    } else {
      ss << "format type \"" << format << "\" not supported by this command; try json";
      err = -EINVAL;
    }
    goto done;
  } else if (prefix == "auth wipe-rotating-service-keys") {
    /* N.B.: doing this requires all service daemons to restart to get new service keys. */
    /* is this true?? */

    // 重置服务轮换集还需同步更新监视器映射中的认证版本。
    auto&& monmon = mon.monmon();
    // 映射服务暂不可写时不能只更新认证库。
    if (!monmon->is_writeable()) {
      // 由映射服务唤醒后重新分派认证命令，本轮不请求提案。
      monmon->wait_for_writeable(op, new PaxosService::C_RetryMessage(this, op));
      return false;
    }

    // 法定人数缺少相应密钥类型特性时，在暂缓提案前结束请求。
    if (!mon.get_quorum_mon_features().contains_all(ceph::features::mon::FEATURE_CEPHX_AUTH_AES256K)) {
      ss << "all monitors must support FEATURE_CEPHX_AUTH_AES256K to use AES256KRB5";
      err = -ENOTSUP;
      goto done;
    }

    // 暂缓 Paxos 发出提案，让映射服务先准备关联的版本更新。
    paxos.plug();

    KeyServerData::Incremental rot_inc;
    rot_inc.op = KeyServerData::AUTH_INC_SET_ROTATING;
    // 传入真时保留认证服务的轮换密钥，再为其他服务重建轮换集。
    bool modified = mon.prepare_rotating_update(rot_inc.rotating_bl, true);
    // 重建应当产生新数据，否则不符合此命令的前提。
    ceph_assert(modified);
    rs = "wiped rotating service keys!";
    dout(5) << __func__ << " wiped rotating service keys!" << dendl;
    // 将完整的新轮换集放入认证服务的待提交队列。
    push_cephx_inc(rot_inc);

    // 映射记录引用的是认证服务下一提交版本。
    auto const next_epoch = get_last_committed() + 1;
    // 把目标认证版本写入待发布的监视器映射。
    monmon->bump_auth_epoch(next_epoch);
    // 请求映射服务编码自己的变更，认证增量由外层分派流程提案。
    request_proposal(monmon);

    // 恢复 Paxos 提案调度，此刻还不能确认认证版本已应用。
    paxos.unplug();

    // 按目标认证版本登记回复，提交回调负责后续应答或重派。
    wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs, rdata, next_epoch));
    return true;
  }
done:
  // 立即回复路径汇合文本数据和状态说明。
  rdata.append(ds);
  getline(ss, rs, '\0');
  // 返回当前已提交版本，区别于等待下一版的成功回调。
  mon.reply_command(op, err, rs, rdata, get_last_committed());
  // 返回假让写分派器停止本次提案判断，不代表命令一定失败。
  return false;
}

// 按具体服务的合并规则更新目标权限表，并区分解析失败和无需写入。
template<typename CAP_ENTITY_CLASS>
AuthMonitor::caps_update AuthMonitor::_merge_caps(const string& cap_entity,
  const string& new_cap_str, const string& cur_cap_str,
  map<string, string>& newcaps, ostream& out)
{
  CAP_ENTITY_CLASS cur_cap, new_cap;

  // 原有授权无法解析时停止该服务的合并，避免直接覆盖旧值。
  if (not cur_cap.parse(cur_cap_str, &out)) {
    out << "error parsing " << cap_entity << "caps client already holds";
    return CAPS_PARSING_ERR;
  }
  // 新授权也必须能被同一解析器接受。
  if (not new_cap.parse(new_cap_str, &out)) {
    out << "error parsing new " << cap_entity << "caps";
    return CAPS_PARSING_ERR;
  }

  // 由服务自己的合并方法判断新授权是否改变已有规则。
  if (cur_cap.merge(new_cap)) {
    // 有变化时把合并后的完整规则重新序列化，供后续统一编码。
    newcaps[cap_entity] = cur_cap.to_string();
    return CAPS_UPDATE_REQD;
  } else {
    // 没有变化时保留旧文本，避免只因重新排版而改写。
    newcaps[cap_entity] = cur_cap_str;
    return CAPS_UPDATE_NOT_REQD;
  }
}

/* Generate the caps that should be present in the entity's auth keyring
 * after running the "fs authorize" command. This is done by merging the
 * caps already present in the client's auth keyring with the new caps
 * provided by the user at "fs authorize" command.
 */
// 汇总文件系统授权涉及的三种服务的合并结果。
AuthMonitor::caps_update AuthMonitor::_gen_wanted_caps(EntityAuth& e_auth,
  map<string, string>& newcaps, ostream& out)
{
  // 总状态记录缺失的服务项，三个独立状态记录各解析器的结果。
  caps_update is_caps_update_reqd = CAPS_UPDATE_NOT_REQD;
  caps_update is_caps_update_reqd_mon = CAPS_UPDATE_NOT_REQD;
  caps_update is_caps_update_reqd_osd = CAPS_UPDATE_NOT_REQD;
  caps_update is_caps_update_reqd_mds = CAPS_UPDATE_NOT_REQD;

  // 原有权限为空时整套新权限都要写入，无需逐项合并。
  if (e_auth.caps.empty()) {
    return CAPS_UPDATE_REQD;
  }

  // new_cap_str is the new cap to be added to the current cap
  // 只遍历新表中的服务，旧表独有的服务不会自动复制进来。
  for (const auto& [cap_entity, new_cap_str] : newcaps) {
    string cur_cap_str; // current cap held by entity's auth keyring

    // 旧表缺少的服务沿用新值，并记下必须更新。
    if (e_auth.caps.count(cap_entity) == 0) {
      is_caps_update_reqd = CAPS_UPDATE_REQD;
      continue;
    }

    auto iter = e_auth.caps[cap_entity].cbegin();
    // 将已存权限还原成文本，便于先检查完全相等的常见情况。
    decode(cur_cap_str, iter);
    // 文本相同时直接保留该项，不再解析或重新编码。
    if (cur_cap_str == new_cap_str) {
      continue;
    }

    if (cap_entity == "mon") {
      // 监视器规则交给 MonCap 合并。
      is_caps_update_reqd_mon = _merge_caps<MonCap>(cap_entity, new_cap_str,
	cur_cap_str, newcaps, out);
    } else if (cap_entity == "osd") {
      // 数据池授权按对象存储的规则合并。
      is_caps_update_reqd_osd = _merge_caps<OSDCap>(cap_entity, new_cap_str,
	cur_cap_str, newcaps, out);
    } else if (cap_entity == "mds") {
      // 路径和根用户限制由元数据授权解析器合并。
      is_caps_update_reqd_mds = _merge_caps<MDSAuthCaps>(cap_entity,
	new_cap_str, cur_cap_str, newcaps, out);
    }
  }

  // if any one of MON, OSD or MDS caps failed to parse, it is pointless
  // to run the update procedure.
  // 任一服务解析失败都优先于其他服务的更新需求。
  if (is_caps_update_reqd_mon == CAPS_PARSING_ERR ||
      is_caps_update_reqd_osd == CAPS_PARSING_ERR ||
      is_caps_update_reqd_mds == CAPS_PARSING_ERR) {
    is_caps_update_reqd = CAPS_PARSING_ERR;
  // even if any one of MON, OSD or MDS caps needs an update, the update
  // procedure needs to be executed.
  } else if (is_caps_update_reqd_mon == CAPS_UPDATE_REQD ||
      is_caps_update_reqd_osd == CAPS_UPDATE_REQD ||
      is_caps_update_reqd_mds == CAPS_UPDATE_REQD) {
    // 有服务发生变化就要求写入，否则保留此前因缺项设置的结果。
    is_caps_update_reqd = CAPS_UPDATE_REQD;
  }

  return is_caps_update_reqd;
}

// 将临时密钥环编码到命令响应，额外权限参数只影响结构化输出。
void AuthMonitor::_encode_keyring(KeyRing& kr, const EntityName& entity,
  bufferlist& rdata, Formatter* fmtr, map<string, bufferlist>* caps)
{
  // 无格式器时直接输出环中已有内容，不在此分支补权限。
  if (not fmtr) {
    kr.encode_plaintext(rdata);
  } else {
    // 提供权限表时先设置目标实体的权限，再序列化结构化结果。
    if (caps != nullptr) {
      kr.set_caps(entity, *caps);
    }
    kr.encode_formatted("auth", fmtr, rdata);
  }
}

// 为单个身份构建回复，默认保留完整认证记录。
void AuthMonitor::_encode_auth(const EntityName& entity,
  const EntityAuth& eauth, bufferlist& rdata, Formatter* fmtr,
  bool pending_key, map<string, bufferlist>* caps)
{
  KeyRing kr;

  // 默认分支复制整条记录，包括其中已有的权限。
  if (not pending_key) {
    kr.add(entity, eauth);
  } else {
    // 指定候选密钥模式时只用两把密钥构造临时条目。
    kr.add(entity, eauth.key, eauth.pending_key);
  }

  // 将临时条目交给统一的明文或结构化编码路径。
  _encode_keyring(kr, entity, rdata, fmtr, caps);
}

// 只从实体记录中选取密钥字段组装返回用的密钥环。
void AuthMonitor::_encode_key(const EntityName& entity,
  const EntityAuth& eauth, bufferlist& rdata, Formatter* fmtr,
  bool pending_key, map<string, bufferlist>* caps)
{
  KeyRing kr;

  // 新建身份可只放主密钥，已有身份按调用参数决定是否附带候选值。
  if (not pending_key) {
    kr.add(entity, eauth.key);
  } else {
    kr.add(entity, eauth.key, eauth.pending_key);
  }

  // 额外权限表由结构化输出分支按需使用。
  _encode_keyring(kr, entity, rdata, fmtr, caps);
}

// 先检查整组权限，再为各服务生成独立的二进制权限值。
int AuthMonitor::_check_and_encode_caps(const map<string, string>& caps,
  map<string, bufferlist>& encoded_caps, stringstream& ss)
{
  // 校验失败返回参数错误，输出表不会被本次循环部分填充。
  if (!valid_caps(caps, &ss)) {
    return -EINVAL;
  }

  // 每个服务单独编码，便于后续按服务名精确比较。
  for (const auto& kv : caps) {
    bufferlist cap;
    encode(kv.second, cap);
    // 使用服务名作为索引，保留其他服务的编码边界。
    encoded_caps[kv.first] = cap;
  }

  return 0;
}

// Update or create an entity, depending on the value of parameter
// create_entity.
//
// Pass both, rdata as well as fmtr, to enable printing of the key after
// update
// 在创建和更新两种互斥模式下组装实体写入，并接管成功回复。
int AuthMonitor::_update_or_create_entity(const EntityName& entity,
  int key_type,
  const map<string, string>& caps, MonOpRequestRef op, stringstream& ss,
  stringstream& ds, bufferlist* rdata, Formatter* fmtr, bool create_entity)
{
  KeyServerData::Incremental auth_inc;
  auth_inc.name = entity;

  // if entity to be created is already present.
  // 创建模式拒绝覆盖同名记录，避免替换已有密钥。
  if (create_entity &&
      mon.get_auth(auth_inc.name, auth_inc.auth)) {
    ss << "entity already exists" << auth_inc.name;
    return -EEXIST;
  }

  // if entity to be updated is absent.
  // 更新模式必须先取到旧记录，从中继承主密钥与候选值。
  if (!create_entity &&
      !mon.get_auth(auth_inc.name, auth_inc.auth)) {
    ss << "couldn't find entry " << auth_inc.name;
    return -ENOENT;
  }

  map<string, bufferlist> encoded_caps;
  // 对最终要写入的权限再做校验，失败时还没有追加增量。
  if (auto err = _check_and_encode_caps(caps, encoded_caps, ss); err < 0) {
    return err;
  }

  auth_inc.op = KeyServerData::AUTH_INC_ADD;
  // 整张权限表一次替换，调用方必须传入所有应保留的服务项。
  auth_inc.auth.caps = encoded_caps;
  // 只有新建才使用传入的密钥类型，单独改权限不会触发轮换。
  if (create_entity) {
    auth_inc.auth.key.create(g_ceph_context, key_type);
  }

  // 以完整实体覆盖的方式把新权限排入当前批次。
  push_cephx_inc(auth_inc);

  // 更新已有身份时附带权限已变更的状态说明。
  if (!create_entity) {
    ss << "updated caps for " << auth_inc.name;
  }

  // 有输出缓冲区时先准备回复内容，暂不发给客户端。
  if (rdata != nullptr) {
    // 使用待提交的完整实体生成结果，保留原密钥和更新后的授权。
    _encode_auth(entity, auth_inc.auth, *rdata, fmtr, false, &encoded_caps);
    rdata->append(ds);
  }

  string rs;
  getline(ss, rs);
  // 此处总会解引用结果缓冲区，实际调用方须提供它供回调复制。
  wait_for_commit(op, new Monitor::C_Command(mon, op, 0, rs,
			     *rdata, get_last_committed() + 1));
  // 零表示已排队并安排回复，调用方不能再立即应答。
  return 0;
}

// 为已有实体替换权限，缺失时向命令处理方返回错误。
int AuthMonitor::_update_caps(const EntityName& entity, int key_type,
  const map<string, string>& caps, MonOpRequestRef op, stringstream& ss,
  stringstream& ds, bufferlist* rdata, Formatter* fmtr)
{
  // 传入假保留原密钥，只替换授权表。
  return _update_or_create_entity(entity, key_type, caps, op, ss,
                                  ds, rdata, fmtr, false);
}

// 为文件系统授权创建尚不存在的身份。
int AuthMonitor::_create_entity(const EntityName& entity, int key_type,
  const map<string, string>& caps, MonOpRequestRef op, stringstream& ss,
  stringstream& ds, bufferlist* rdata, Formatter* fmtr)
{
  // 传入真要求新建并生成密钥，成功回复由内部提交回调负责。
  return _update_or_create_entity(entity, key_type, caps, op, ss,
                                  ds, rdata, fmtr, true);
}

// 主节点接到扩号消息后按自己的当前上限追加预分配量。
bool AuthMonitor::prepare_global_id(MonOpRequestRef op)
{
  dout(10) << "AuthMonitor::prepare_global_id" << dendl;
  // 这里未用消息中的旧上限做比较，也不直接向请求者返回编号。
  increase_max_global_id();
  return true;
}

// 主节点接收其他监视器换出的候选密钥使用记录。
bool AuthMonitor::prepare_used_pending_keys(MonOpRequestRef op)
{
  dout(10) << __func__ << " " << op << dendl;
  auto m = op->get_req<MMonUsedPendingKeys>();
  // 与本地定时路径共用比对逻辑，过期报告可能不产生任何增量。
  process_used_pending_keys(m->used_pending_keys);
  // 返回真只让框架继续判断是否提案，空队列仍可跳过。
  return true;
}

// 从初始格式迁移旧的监视器授权文本，保留不符合替换条件的记录。
bool AuthMonitor::_upgrade_format_to_dumpling()
{
  dout(1) << __func__ << " upgrading from format 0 to 1" << dendl;
  // 该转换只接受格式零作为起点。
  ceph_assert(format_version == 0);

  bool changed = false;
  map<EntityName, EntityAuth>::iterator p;
  // 按实体遍历已应用记录，所有改动另放入待提交队列。
  for (p = mon.secrets_begin();
       p != mon.secrets_end();
       ++p) {
    // grab mon caps, if any
    string mon_caps;
    // 缺少监视器授权的实体不参与这一步迁移。
    if (p->second.caps.count("mon") == 0)
      continue;
    try {
      auto it = p->second.caps["mon"].cbegin();
      // 先还原旧文本，才能精确判断是否匹配历史默认值。
      decode(mon_caps, it);
    }
    // 编码损坏时跳过当前实体，继续检查下一条。
    catch (const ceph::buffer::error&) {
      dout(10) << __func__ << " unable to parse mon cap for "
	       << p->first << dendl;
      continue;
    }

    string n = p->first.to_str();
    string new_caps;

    // set daemon profiles
    // 仅将使用旧默认读写执行权限的 OSD 和 MDS 转成角色模板。
    if ((p->first.is_osd() || p->first.is_mds()) &&
        mon_caps == "allow rwx") {
      new_caps = string("allow profile ") + string(p->first.get_type_name());
    }

    // update bootstrap keys
    // 引导客户端按完整名称匹配，不要求旧文本等于守护进程默认值。
    if (n == "client.bootstrap-osd") {
      new_caps = "allow profile bootstrap-osd";
    }
    // 元数据引导身份使用独立模板。
    if (n == "client.bootstrap-mds") {
      new_caps = "allow profile bootstrap-mds";
    }

    // 只有匹配到替换规则才生成新记录。
    if (new_caps.length() > 0) {
      dout(5) << __func__ << " updating " << p->first << " mon cap from "
	      << mon_caps << " to " << new_caps << dendl;

      bufferlist bl;
      // 将新模板重新编码成权限表中使用的二进制值。
      encode(new_caps, bl);

      KeyServerData::Incremental auth_inc;
      auth_inc.name = p->first;
      // 复制整条认证记录，只替换监视器权限一项。
      auth_inc.auth = p->second;
      auth_inc.auth.caps["mon"] = bl;
      auth_inc.op = KeyServerData::AUTH_INC_ADD;
      // 追加覆盖增量并标记本轮需要提案。
      push_cephx_inc(auth_inc);
      changed = true;
    }
  }
  return changed;
}

// 为旧实体补充管理服务权限，并检查管理服务引导身份。
bool AuthMonitor::_upgrade_format_to_luminous()
{
  dout(1) << __func__ << " upgrading from format 1 to 2" << dendl;
  // 这一步以格式一的数据为输入。
  ceph_assert(format_version == 1);

  bool changed = false;
  map<EntityName, EntityAuth>::iterator p;
  // 按实体名称和原有监视器权限选择管理服务权限。
  for (p = mon.secrets_begin();
       p != mon.secrets_end();
       ++p) {
    string n = p->first.to_str();

    string newcap;
    // 管理员获得完整管理服务权限。
    if (n == "client.admin") {
      // admin gets it all
      newcap = "allow *";
    } else if (n.find("osd.") == 0 ||
	       n.find("mds.") == 0 ||
	       n.find("mon.") == 0) {
      // daemons follow their profile
      // 三种守护进程的名称前缀直接对应管理服务中的角色模板。
      string type = n.substr(0, 3);
      newcap = "allow profile " + type;
    } else if (p->second.caps.count("mon")) {
      // if there are any mon caps, give them 'r' mgr caps
      // 其他持有监视器权限的身份获得管理服务读取权限。
      newcap = "allow r";
    }

    // 没有选中规则时不追加管理服务权限更新。
    if (newcap.length() > 0) {
      dout(5) << " giving " << n << " mgr '" << newcap << "'" << dendl;
      bufferlist bl;
      encode(newcap, bl);

      EntityAuth auth = p->second;
      // 在原记录副本上设置管理服务权限，其他字段保持原值。
      auth.caps["mgr"] = bl;

      // 将修改后的副本写入本轮队列。
      add_entity(p->first, auth);
      changed = true;
    }

    // 额外检查管理守护进程是否仍使用旧的全权监视器授权。
    if (n.find("mgr.") == 0 &&
	p->second.caps.count("mon")) {
      // the kraken ceph-mgr@.service set the mon cap to 'allow *'.
      auto blp = p->second.caps["mon"].cbegin();
      string oldcaps;
      decode(oldcaps, blp);
      // 只有旧文本完全匹配才构造替代模板。
      if (oldcaps == "allow *") {
	dout(5) << " fixing " << n << " mon cap to 'allow profile mgr'"
		<< dendl;
	bufferlist bl;
	encode("allow profile mgr", bl);

	EntityAuth auth = p->second;
	// 这一步只修改局部副本中的监视器权限。
	auth.caps["mon"] = bl;
	// 实际排队的是原记录，上一行对副本的修改没有传入此调用。
	add_entity(p->first, p->second);
	changed = true;
      }
    }
  }

  // add bootstrap key if it does not already exist
  // (might have already been get-or-create'd by
  //  ceph-create-keys)
  EntityName bootstrap_mgr_name;
  // 构造固定的管理服务引导身份，供存在性检查和新增共用。
  int r = bootstrap_mgr_name.from_str("client.bootstrap-mgr");
  ceph_assert(r);
  // 保留已有引导密钥，仅在缺项时生成新记录。
  if (!mon.contains(bootstrap_mgr_name)) {

    EntityName name = bootstrap_mgr_name;
    EntityAuth auth;
    // 新身份仅带管理服务引导所需的监视器模板。
    encode("allow profile bootstrap-mgr", auth.caps["mon"]);
    // 使用固定密钥类型生成引导密钥。
    auth.key.create(g_ceph_context, CEPH_CRYPTO_AES256KRB5);
    // 新增引导身份也足以触发本次格式更新。
    add_entity(name, auth);
    changed = true;
  }
  return changed;
}

// 从格式二补齐当前默认身份集合，沿用已存在的密钥和权限。
bool AuthMonitor::_upgrade_format_to_mimic()
{
  dout(1) << __func__ << " upgrading from format 2 to 3" << dendl;
  ceph_assert(format_version == 2);

  list<pair<EntityName,EntityAuth> > auth_lst;
  // 复用新建认证库时的默认记录生成逻辑。
  _generate_bootstrap_keys(&auth_lst);

  bool changed = false;
  // 逐名核对已应用的密钥库，不以新生成值替换已有记录。
  for (auto &p : auth_lst) {
    if (mon.contains(p.first)) {
      continue;
    }
    // 仅缺失的身份追加写入，任一新增都会置位变更标志。
    int err = add_entity(p.first, p.second);
    ceph_assert(err == 0);
    changed = true;
  }

  return changed;
}

// 依据法定人数的共同特性选择目标格式，再按现有格式执行一次转换。
void AuthMonitor::upgrade_format()
{
  // 格式编号描述认证库的迁移阶段，与每次提交递增的版本号分开。
  constexpr unsigned int FORMAT_NONE = 0;
  constexpr unsigned int FORMAT_DUMPLING = 1;
  constexpr unsigned int FORMAT_LUMINOUS = 2;
  constexpr unsigned int FORMAT_MIMIC = 3;

  // when upgrading from the current format to a new format, ensure that
  // the new format doesn't break the older format. I.e., if a given format N
  // changes or adds something, ensure that when upgrading from N-1 to N+1, we
  // still observe the changes for format N if those have not been superseded
  // by N+1.

  // 默认目标为格式三，较旧的成员特性会降低本轮目标。
  unsigned int current = FORMAT_MIMIC;
  // 不满足 Luminous 特性时最多使用格式一。
  if (!mon.get_quorum_mon_features().contains_all(
	ceph::features::mon::FEATURE_LUMINOUS)) {
    // pre-luminous quorum
    current = FORMAT_DUMPLING;
  } else if (!mon.get_quorum_mon_features().contains_all(
	ceph::features::mon::FEATURE_MIMIC)) {
    // pre-mimic quorum
    // 已支持 Luminous 但未共同支持 Mimic 时最多使用格式二。
    current = FORMAT_LUMINOUS;
  }
  // 已达到或超过目标就退出，不随成员变化回退格式。
  if (format_version >= current) {
    dout(20) << __func__ << " format " << format_version
	     << " is current" << dendl;
    return;
  }

  // perform a rolling upgrade of the new format, if necessary.
  // i.e., if we are moving from format NONE to MIMIC, we will first upgrade
  // to DUMPLING, then to LUMINOUS, and finally to MIMIC, in several different
  // proposals.

  bool changed = false;
  // 互斥分支只按入口格式选一次转换，不会在这里循环执行后续步骤。
  if (format_version == FORMAT_NONE) {
    changed = _upgrade_format_to_dumpling();

  } else if (format_version == FORMAT_DUMPLING) {
    // 格式一从管理服务授权迁移开始。
    changed = _upgrade_format_to_luminous();
  } else if (format_version == FORMAT_LUMINOUS) {
    // 格式二检查默认引导身份是否齐全。
    changed = _upgrade_format_to_mimic();
  }

  // 转换没有追加记录时，这里也不会单独推进格式字段。
  if (changed) {
    // note new format
    dout(10) << __func__ << " proposing update from format " << format_version
	     << " -> " << current << dendl;
    // 写入的是特性允许的目标编号，跨级时可能大于入口编号加一。
    format_version = current;
    // 让格式字段随已准备的认证变更一起进入提案。
    propose_pending();
  }
}

void AuthMonitor::dump_info(Formatter *f)
{
  /*** WARNING: do not include any privileged information here! ***/
  f->open_object_section("auth");
  f->dump_unsigned("first_committed", get_first_committed());
  f->dump_unsigned("last_committed", get_last_committed());
  f->dump_unsigned("num_secrets", mon.get_num_secrets());
  f->close_section();
}
