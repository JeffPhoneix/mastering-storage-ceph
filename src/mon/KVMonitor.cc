// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "mon/Monitor.h"
#include "mon/KVMonitor.h"
#include "mon/Paxos.h"
#include "common/debug.h"
#include "include/stringify.h"
#include "messages/MKVData.h"
#include "messages/MMonCommand.h"

#define dout_subsys ceph_subsys_mon
#undef dout_prefix
#define dout_prefix _prefix(_dout, mon, this)

using std::ostream;
using std::ostringstream;
using std::set;
using std::string;
using std::stringstream;

static ostream& _prefix(std::ostream *_dout, const Monitor &mon,
                        const KVMonitor *hmon) {
  return *_dout << "mon." << mon.name << "@" << mon.rank
		<< "(" << mon.get_state_name() << ").kv ";
}

// 同步、直接查询和全量订阅都从这个命名空间读取当前值。
const string KV_PREFIX = "mon_config_key";

// 裁剪依据是服务版本差，单个版本可以包含多个键。
const int MAX_HISTORY = 50;


// 为批量导出判断能否直接展示文本，单键读取仍返回原始字节。
static bool is_binary_string(const string& s)
{
  // 按字节检查，因此多字节中文也会触发二进制占位。
  for (auto c : s) {
    // \n and \t are escaped in JSON; other control characters are not.
    // 放行换行和制表符，遇到其他控制字节或超出可打印范围的字节就停止。
    if ((c < 0x20 && c != '\n' && c != '\t') || c >= 0x7f) {
      return true;
    }
  }
  // 空串也能直接作为文本输出。
  return false;
}


// 复用监视器的共识实例，由基类在服务名下管理历史。
KVMonitor::KVMonitor(Monitor &m, Paxos &p, const string& service_name)
  : PaxosService(m, p, service_name) {
}

// 初始化阶段无需把当前键值复制到内存。
void KVMonitor::init()
{
  dout(10) << __func__ << dendl;
}

// 创建首个提案前清除暂存状态。
void KVMonitor::create_initial()
{
  dout(10) << __func__ << dendl;
  // 从零起步，编码时再取下一版。
  version = 0;
  pending.clear();
}

// 基类刷新提交边界后，在此发布本机可读的配置键版本。
void KVMonitor::update_from_paxos(bool *need_bootstrap)
{
  // 没有新的服务版本时无需再次扫描所有订阅。
  if (version == get_last_committed()) {
    return;
  }
  // 先更新发送上界，让订阅检查能读到本轮最后一版。
  version = get_last_committed();
  dout(10) << __func__ << " " << version << dendl;
  // 各订阅按自己的游标补齐，允许本机一次追上多个版本。
  check_all_subs();
}

// 新提案只应包含本轮操作，之前的增量已由事务保存。
void KVMonitor::create_pending()
{
  dout(10) << " " << version << dendl;
  pending.clear();
}

// 把一次提案的历史和当前值写到同一事务，此时还不能推进本机发布版本。
void KVMonitor::encode_pending(MonitorDBStore::TransactionRef t)
{
  dout(10) << " " << (version+1) << dendl;
  // 事务内的提交标记与下面的增量共用下一版本号。
  put_last_committed(t, version+1);

  // record the delta for this commit point
  bufferlist bl;
  // 保留每个键的可选值，重放时才能区分删除和写入空串。
  encode(pending, bl);
  // 按版本存整批操作，增量订阅无需遍历全部现存键。
  put_version(t, version+1, bl);
  
  // make actual changes
  // 将每个键在本批的最终操作同步应用到当前值所在的命名空间。
  for (auto& p : pending) {
    string key = p.first;
    // 判断的是可选值是否存在，缓冲区长度不影响选择。
    if (p.second) {
      dout(20) << __func__ << " set " << key << dendl;
      // 新增和覆盖都直接写入同一个键。
      t->put(KV_PREFIX, key, *p.second);
    } else {
      dout(20) << __func__ << " rm " << key << dendl;
      // 删除现值后仍可通过上面的版本记录向订阅者传递删除标记。
      t->erase(KV_PREFIX, key);
    }
  }
}

// 只计算增量历史的裁剪边界，当前键值不随旧版本删除。
version_t KVMonitor::get_trim_to() const
{
  // we don't need that many old states, but keep a few
  // 先比较再相减，历史不足时避免无符号版本回绕。
  if (version > MAX_HISTORY) {
    return version - MAX_HISTORY;
  }
  return 0;
}

// 列出监视器同步此服务时需要复制的两组数据。
void KVMonitor::get_store_prefixes(set<string>& s) const
{
  // 服务名下的元数据和增量决定可追溯的版本范围。
  s.insert(service_name);
  // 超出历史范围的订阅依赖这份当前键值。
  s.insert(KV_PREFIX);
}

// 周期入口只在活跃领导者上继续，版本通知由刷新路径触发。
void KVMonitor::tick()
{
  if (!is_active() || !mon.is_leader()) {
    return;
  }
  dout(10) << __func__ << dendl;
}

// 激活后没有额外的键值装载步骤。
void KVMonitor::on_active()
{
}


// 先尝试本地答复，返回假才进入基类的写请求分派。
bool KVMonitor::preprocess_query(MonOpRequestRef op)
{
  // 只有监视器命令使用下面的参数解析路径。
  switch (op->get_req()->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 查询命中或已回复错误时终止分派。
      return preprocess_command(op);
    // 参数类型错误在预处理阶段直接答复，避免再转送领导者。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  }
  // 未识别的消息留给后续更新入口判断。
  return false;
}

// 从已提交的键值空间处理读命令，不合并尚待提案的写入。
bool KVMonitor::preprocess_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  int err = 0;

  cmdmap_t cmdmap;
  // 命令结构解析失败时携带解析原因和当前版本结束请求。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, get_last_committed());
    return true;
  }
  string format = cmd_getval_or<string>(cmdmap, "format", "plain");
  boost::scoped_ptr<Formatter> f(Formatter::create(format));

  string prefix;
  // 命令前缀决定操作，下面的键参数按操作充当完整键名或筛选前缀。
  cmd_getval(cmdmap, "prefix", prefix);
  string key;
  cmd_getval(cmdmap, "key", key);

  bufferlist odata;

  // 单键查询把底层返回码和原始数据一起交给统一应答路径。
  if (prefix == "config-key get") {
    err = mon.store->get(KV_PREFIX, key, odata);
  }
  // 存在性检查无需读取值，因此空值也算存在。
  else if (prefix == "config-key exists") {
    bool exists = mon.store->exists(KV_PREFIX, key);
    ss << "key '" << key << "'";
    if (exists) {
      ss << " exists";
      err = 0;
    } else {
      ss << " doesn't exist";
      // 用错误码让调用方无需解析提示文本即可识别缺失。
      err = -ENOENT;
    }
  }
  // 两个列举别名都只返回键名。
  else if (prefix == "config-key list" ||
	   prefix == "config-key ls") {
    if (!f) {
      f.reset(Formatter::create("json-pretty"));
    }
    // 将遍历范围限定在配置键空间，排除共识历史记录。
    KeyValueDB::Iterator iter = mon.store->get_iterator(KV_PREFIX);
    f->open_array_section("keys");
    // 逐键推进到该命名空间末尾，不取值内容。
    while (iter->valid()) {
      string key(iter->key());
      f->dump_string("key", key);
      iter->next();
    }
    f->close_section();

    stringstream tmp_ss;
    f->flush(tmp_ss);
    odata.append(tmp_ss);
    err = 0;
  }
  // 批量导出允许用键名前缀限制读取范围。
  else if (prefix == "config-key dump") {
    if (!f) {
      f.reset(Formatter::create("json-pretty"));
    }

    KeyValueDB::Iterator iter = mon.store->get_iterator(KV_PREFIX);
    // 非空前缀直接定位到第一个不小于它的键。
    if (key.size()) {
      iter->lower_bound(key);
    }
    f->open_object_section("config-key store");
    while (iter->valid()) {
      // 有序遍历一旦离开前缀范围，后面就不会再有匹配键。
      if (key.size() &&
	  iter->key().find(key) != 0) {
	break;
      }
      string s = iter->value().to_str();
      // 对不能直接展示的内容只报告字节数，不修改数据库中的值。
      if (is_binary_string(s)) {
	ostringstream ss;
	ss << "<<< binary blob of length " << s.size() << " >>>";
	f->dump_string(iter->key().c_str(), ss.str());
      } else {
	f->dump_string(iter->key().c_str(), s);
      }
      iter->next();
    }
    f->close_section();
    
    stringstream tmp_ss;
    f->flush(tmp_ss);
    odata.append(tmp_ss);
    err = 0;
  }
  else {
    // 未在读路径处理的命令交给领导者准备更新。
    return false;
  }

  // 数据和错误码都对应当前已提交版本。
  mon.reply_command(op, err, ss.str(), odata, get_last_committed());
  return true;
}

// 领导者可写后才进入此处，返回真会让基类继续检查提案条件。
bool KVMonitor::prepare_update(MonOpRequestRef op)
{
  Message *m = op->get_req();
  dout(7) << "prepare_update " << *m
	  << " from " << m->get_orig_source_inst() << dendl;
  switch (m->get_type()) {
  case MSG_MON_COMMAND:
    try {
      // 合法写命令在准备阶段登记提交回调。
      return prepare_command(op);
    // 参数异常已在这里应答，返回真仍会经过基类的提案判断。
    } catch (const bad_cmd_get& e) {
      bufferlist bl;
      mon.reply_command(op, -EINVAL, e.what(), bl, get_last_committed());
      return true;
    }
  }
  // 其他消息类型没有配置键更新可提交。
  return false;
}


// 先校验命令并暂存最终操作，再将成功响应绑定到下一版。
bool KVMonitor::prepare_command(MonOpRequestRef op)
{
  auto m = op->get_req<MMonCommand>();
  std::stringstream ss;
  int err = 0;
  bufferlist odata;

  cmdmap_t cmdmap;
  // 解析失败直接发送错误，不登记等待提交的回调。
  if (!cmdmap_from_json(m->cmd, &cmdmap, ss)) {
    string rs = ss.str();
    mon.reply_command(op, -EINVAL, rs, get_last_committed());
    return true;
  }

  string prefix;
  cmd_getval(cmdmap, "prefix", prefix);
  string key;
  // 这里检查参数是否提供，不能据此断定键名非空。
  if (!cmd_getval(cmdmap, "key", key)) {
    err = -EINVAL;
    ss << "must specify a key";
    goto reply;
  }


  // 两个写入别名共用取值优先级和大小限制。
  if (prefix == "config-key set" ||
      prefix == "config-key put") {
    bufferlist data;
    string val;
    // 显式提供的值优先，即使是空串也不会再读取消息载荷。
    if (cmd_getval(cmdmap, "val", val)) {
      // they specified a value in the command instead of a file
      data.append(val);
    // 未给命令值时接受非空文件载荷，两者都没有则写入零字节。
    } else if (m->get_data_len() > 0) {
      // they specified '-i <file>'
      data = m->get_data();
    }
    // 按字节限制单个值，恰好等于上限仍可写入。
    if (data.length() > (size_t) g_conf()->mon_config_key_max_entry_size) {
      err = -EFBIG; // File too large
      ss << "error: entry size limited to "
         << g_conf()->mon_config_key_max_entry_size << " bytes. "
         << "Use 'mon config key max entry size' to manually adjust";
      // 过大时跳过暂存，直接返回 EFBIG。
      goto reply;
    }

    ss << "set " << key;
    // 同批再次写入这个键会覆盖此前暂存的值或删除标记。
    pending[key] = data;
    goto update;
  }
  else if (prefix == "config-key del" ||
	   prefix == "config-key rm") {
    ss << "key deleted";
    // 即使键尚不存在也会留下删除操作，不预读存储。
    pending[key].reset();
    goto update;
  }
  else {
    // 未知写命令走同步错误应答。
    ss << "unknown command " << prefix;
    err = -EINVAL;
  }

reply:
  // 此路径没有等待新版本，回复使用当前提交号。
  mon.reply_command(op, err, ss.str(), odata, get_last_committed());
  return false;

update:
  // see if there is an actual change
  // 这里只判断是否有待写的键，不与已提交内容逐值比较。
  if (pending.empty()) {
    err = 0;
    goto reply;
  }
  // 要求基类在准备返回后立即发起提案，省去合批等待。
  force_immediate_propose();  // faster response
  // 所有服务刷新后才完成成功回调，遇到 EAGAIN 时由命令回调重新分派。
  wait_for_commit(
    op,
    new Monitor::C_Command(
      mon, op, 0, ss.str(), odata,
      // 成功应答使用预计的下一服务版本，此刻尚未提交。
      get_last_committed() + 1));
  return true;
}




// 按设备实例的唯一标识构造密钥路径，空后缀用于匹配整个目录。
static string _get_dmcrypt_prefix(const uuid_d& uuid, const string k)
{
  return "dm-crypt/osd/" + stringify(uuid) + "/" + k;
}

// 扫描已提交键来判断某类设备数据是否仍然存在。
bool KVMonitor::_have_prefix(const string &prefix)
{
  KeyValueDB::Iterator iter = mon.store->get_iterator(KV_PREFIX);

  // 从配置键空间起点逐项检查，找到首个匹配项就可结束。
  while (iter->valid()) {
    string key(iter->key());
    size_t p = key.find(prefix);
    // 只有从首字节开始的匹配才属于目标前缀。
    if (p != string::npos && p == 0) {
      return true;
    }
    iter->next();
  }
  return false;
}

// 让 OSDMonitor 在准备销毁前区分需要清理与已经清理的情形。
int KVMonitor::validate_osd_destroy(
  const int32_t id,
  const uuid_d& uuid)
{
  // 加密数据按设备唯一标识归属，守护进程私有数据则按数字编号归属。
  string dmcrypt_prefix = _get_dmcrypt_prefix(uuid, "");
  string daemon_prefix =
    "daemon-private/osd." + stringify(id) + "/";

  // 任一类存在就需要进入清理，两者都缺失才由调用方按幂等完成处理。
  if (!_have_prefix(dmcrypt_prefix) &&
      !_have_prefix(daemon_prefix)) {
    return -ENOENT;
  }
  return 0;
}

// 把销毁涉及的配置键删除并入当前共识提案。
void KVMonitor::do_osd_destroy(int32_t id, uuid_d& uuid)
{
  // 调用方应在服务不可写时排队重试，进入这里必须已经可写。
  ceph_assert(is_writeable());

  string dmcrypt_prefix = _get_dmcrypt_prefix(uuid, "");
  string daemon_prefix =
    "daemon-private/osd." + stringify(id) + "/";

  // 依次检查加密和私有数据前缀，每个前缀只定位一次。
  for (auto& prefix : { dmcrypt_prefix, daemon_prefix }) {
    KeyValueDB::Iterator iter = mon.store->get_iterator(KV_PREFIX);
    // 定位到首个候选键，下面直接取键而未先检查迭代器有效性。
    iter->lower_bound(prefix);
    // 首次不匹配就退出整个循环，后续前缀也不会再检查。
    if (iter->key().find(prefix) != 0) {
      break;
    }
    // 只标记当前这一键，没有继续扫描同前缀的其他键。
    pending[iter->key()].reset();
  }

  // 即使循环提前退出也会请求提交当前批次。
  propose_pending();
}

// 创建前比较已提交的密钥，让调用方区分首次写入、重复请求和冲突。
int KVMonitor::validate_osd_new(
  const uuid_d& uuid,
  const string& dmcrypt_key,
  stringstream& ss)
{
  // 使用与实际写入相同的设备路径和原始字节表示。
  string dmcrypt_prefix = _get_dmcrypt_prefix(uuid, "luks");
  bufferlist value;
  value.append(dmcrypt_key);
  
  // 尚无此键时无需比较，允许继续准备创建。
  if (mon.store->exists(KV_PREFIX, dmcrypt_prefix)) {
    bufferlist existing_value;
    // 存在性检查不能代替读取，必须取得原值才能判断是否相同。
    int err = mon.store->get(KV_PREFIX, dmcrypt_prefix, existing_value);
    // 读取失败原样返回错误，不能按新键覆盖。
    if (err < 0) {
      dout(10) << __func__ << " unable to get dm-crypt key from store (r = "
               << err << ")" << dendl;
      return err;
    }
    // 内容完全一致才返回正值，供调用方识别幂等请求。
    if (existing_value.contents_equal(value)) {
      // both values match; this will be an idempotent op.
      return EEXIST;
    }
    // 同一路径已有不同内容时用负错误码阻止创建。
    ss << "dm-crypt key already exists and does not match";
    return -EEXIST;
  }
  return 0;
}

// 为带加密密钥的新设备暂存配置键。
void KVMonitor::do_osd_new(
  const uuid_d& uuid,
  const string& dmcrypt_key)
{
  // 调用方先暂停发起共识提案，以便其他服务也能把变更加入同一事务。
  ceph_assert(paxos.is_plugged());
  // 暂停发起提案不能代替本服务的可写性检查。
  ceph_assert(is_writeable());

  string dmcrypt_key_prefix = _get_dmcrypt_prefix(uuid, "luks");
  bufferlist dmcrypt_key_value;
  dmcrypt_key_value.append(dmcrypt_key);

  // 将原始密钥写入校验时使用的同一路径。
  pending[dmcrypt_key_prefix] = dmcrypt_key_value;

  // 把批次编码进待提事务，实际提交提案还受上层暂停状态约束。
  propose_pending();
}


// 按会话检查配置键订阅，单条订阅入口另由监视器直接调用。
void KVMonitor::check_sub(MonSession *s)
{
  // 未通过认证的会话不能从此入口读取配置内容。
  if (!s->authenticated) {
    dout(20) << __func__ << " not authenticated " << s->entity_name << dendl;
    return;
  }
  // 一个会话可同时订阅多个键前缀，只挑选带协议标记的项目。
  for (auto& p : s->sub_map) {
    if (p.first.find("kv:") == 0) {
      check_sub(p.second);
    }
  }
}

// 注册订阅后立即检查是否已有满足起始版本的数据。
void KVMonitor::check_sub(Subscription *sub)
{
  dout(10) << __func__
	   << " next " << sub->next
	   << " have " << version << dendl;
  // 将来版本暂时保留，等后续服务刷新再检查。
  if (sub->next <= version) {
    // 先把消息交给连接再处理一次性订阅的生命周期。
    maybe_send_update(sub);
    // 只在此单条检查路径显式移除一次性订阅。
    if (sub->onetime) {
      // 与注册路径共用会话表锁，在回调内解除索引，返回后释放锁。
      mon.with_session_map([sub](MonSessionMap& session_map) {
	  session_map.remove_sub(sub);
	});
    }
  }
}

// 提交版本推进时按订阅名扫描所有会话。
void KVMonitor::check_all_subs()
{
  dout(10) << __func__ << dendl;
  int updated = 0, total = 0;
  for (auto& i : mon.session_map.subs) {
    // 跳过映射和日志等其他服务的订阅组。
    if (i.first.find("kv:") == 0) {
      auto p = i.second->begin();
      // 同一前缀的每个会话都有独立的下一版本号。
      while (!p.end()) {
	auto sub = *p;
	++p;
	++total;
	// 此处直接尝试发送并统计，未走单条检查中的一次性移除分支。
	if (maybe_send_update(sub)) {
	  ++updated;
	}
      }
    }
  }
  dout(10) << __func__ << " updated " << updated << " / " << total << dendl;
}

// 依据历史可用范围为单个前缀生成一条全量或合并增量消息。
bool KVMonitor::maybe_send_update(Subscription *sub)
{
  // 游标已超过发布上界时既不分配消息也不推进游标。
  if (sub->next > version) {
    return false;
  }

  auto m = new MKVData;
  // 去掉订阅名中的协议标记，消息中的键仍保留完整路径。
  m->prefix = sub->type.substr(3);
  // 即使没有键命中，也要向对端报告本次覆盖到的版本。
  m->version = version;

  // 起点必须非零且严格晚于最早保留版本，相等时也走全量。
  if (sub->next && sub->next > get_first_committed()) {
    // incremental
    m->incremental = true;

    // 从请求版本起按提交顺序读取，包含当前发布版本。
    for (version_t cur = sub->next; cur <= version; ++cur) {
      bufferlist bl;
      // 已选定增量路径后要求每一版都能读到，缺版会触发断言。
      int err = get_version(cur, bl);
      ceph_assert(err == 0);

      std::map<std::string,std::optional<ceph::buffer::list>> pending;
      auto p = bl.cbegin();
      // 解码的是历史批次中的可选值，与当前待提交批次相互独立。
      ceph::decode(pending, p);

      // 只合并目标前缀内的键，其他前缀的变化仍会推进版本。
      for (auto& i : pending) {
	if (i.first.find(m->prefix) == 0) {
	  // 后一版覆盖前一版，因此先写后删只留下删除标记。
	  m->data[i.first] = i.second;
	}
      }
    }

    dout(10) << __func__ << " incremental keys for " << m->prefix
	     << ", v " << sub->next << ".." << version
	     << ", " << m->data.size() << " keys"
	     << dendl;
  } else {
    // 首次订阅或历史不足时用当前值重建该前缀的内容。
    m->incremental = false;

    KeyValueDB::Iterator iter = mon.store->get_iterator(KV_PREFIX);
    // 从前缀下界开始，遇到首个不匹配的键或末尾即停止。
    iter->lower_bound(m->prefix);
    while (iter->valid() &&
	   iter->key().find(m->prefix) == 0) {
      // 全量消息只列出现存键，不携带历史删除标记。
      m->data[iter->key()] = iter->value();
      iter->next();
    }

    dout(10) << __func__ << " sending full dump of " << m->prefix
	     << ", " << m->data.size() << " keys"
	     << dendl;
  }
  // 空结果也交给连接，接收方可据消息版本更新订阅进度。
  sub->session->con->send_message(m);
  // 发送后立即跳过已覆盖版本，不等待对端确认。
  sub->next = version + 1;
  return true;
}
