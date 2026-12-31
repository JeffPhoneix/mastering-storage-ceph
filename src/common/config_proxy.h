// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-

#pragma once

#include <iosfwd>
#include <type_traits>
#include "common/config.h"
#include "common/config_obs.h"
#include "common/config_obs_mgr.h"
#include "common/ceph_mutex.h"

// @c ConfigProxy is a facade of multiple config related classes. it exposes
// the legacy settings with arrow operator, and the new-style config with its
// member methods.
namespace ceph::common {
// 将分层值、选项定义和订阅表放在同一个配置上下文中协调访问。
class ConfigProxy {
  /**
   * The current values of all settings described by the schema
   */
  // 旧字段和分层记录共用这份存储，整份复制也包含待通知键。
  ConfigValues values;
  // 回调拿到当前代理的只读引用，可通过它重新查询值。
  using md_config_obs_t = ceph::md_config_obs_impl<ConfigProxy>;
  // 选用与本代理回调类型匹配的订阅索引。
  using ObsMgr = ObserverMgr<md_config_obs_t>;
  // 必须先构造订阅表，配置构造时会把它作为跟踪接口传入。
  ObsMgr obs_mgr;
  // 保存选项定义索引、解析状态和用于上报的编码缓存。
  md_config_t config;
  /** A lock that protects the md_config_t internals. It is
   * recursive, for simplicity.
   * It is best if this lock comes first in the lock hierarchy. We will
   * hold this lock when calling configuration observers.  */
  // 实际路径用这把锁串行化取值、写入和收集，调用观察者前已解锁。
  mutable ceph::mutex lock = ceph::make_mutex("ConfigProxy::lock");
  // 注销线程在此等待，直到在途批次放弃对注册记录的引用。
  ceph::condition_variable cond;

  // 每批以注册记录为键，同一记录的各个变更名合并为一个集合。
  using rev_obs_map_t = ObsMgr::rev_obs_map;

  // 同步交付已收集的批次，允许回调通过代理重新取锁读值。
  void _call_observers(rev_obs_map_t& rev_obs) {
    // 遍历的是本批保留的引用，期间订阅表可以发生变化。
    for (auto& [obs, keys] : rev_obs) {
      // 回调只拿到键名，重读值时可能已包含下一批修改。
      (*obs)->handle_conf_change(*this, keys);
    }
    // 全批回调结束才释放引用，注销方可能还在等待其他批次。
    rev_obs.clear(); // drop shared_ptrs
    {
      // 与注销方的条件检查使用同一把锁，避免检查和入睡之间漏掉唤醒。
      std::lock_guard l{lock};
      // 不同观察者的注销线程共用条件变量，各自醒来后再检查。
      cond.notify_all();
    }
  }
  // 在同一临界区内匹配订阅并移交待通知键，避免清掉并发写入的新变化。
  void _gather_changes(std::set<std::string> &changes,
                       rev_obs_map_t *rev_obs, std::ostream* oss) {
    // 读取当前值和清空集合都要求调用方持有代理锁。
    ceph_assert(ceph_mutex_is_locked_by_me(lock));
    // 布尔值仅表示该键此刻可读，通知批次不保存值副本。
    std::map<std::string,bool> changes_present;
    // 对每个去重后的变更键查询一次，供管理器决定是否输出提示。
    for (auto& change : changes) {
      std::string dummy;
      // 即使取值失败也保留键，仍可按名称匹配订阅。
      changes_present[change] = (0 == config.get_val(values, change, &dummy));
    }
    // 只对匹配的注册记录建立反向索引。
    obs_mgr.for_each_change(
      changes_present,
      [this, rev_obs](auto obs, const std::string &key) {
        // 复制键名并保留注册记录，解锁后仍可交付。
        _map_observer_changes(obs, key, rev_obs);
      }, oss);
    // 后续写入可重新加入相同键，不必等本批回调结束。
    changes.clear();
  }

  // 按注册记录归并键名，避免同一批中为每个键分别调用观察者。
  void _map_observer_changes(ObsMgr::config_obs_ptr obs, const std::string& key,
                            rev_obs_map_t *rev_obs) {
    // 全量通知和增量通知都在代理锁内建立批次。
    ceph_assert(ceph_mutex_is_locked_by_me(lock));

    // 首次遇到该记录时建立集合，否则复用已收集的键。
    auto [it, new_entry] = rev_obs->emplace(obs, std::set<std::string>{});
    // 集合拥有字符串副本，原变更表清空后仍然有效。
    it->second.emplace(key);
  }

public:
  // 根据进程角色选择默认值，并在构造期间填充旧字段。
  explicit ConfigProxy(bool is_daemon)
    : config{values, obs_mgr, is_daemon}
  {}
  // 只从源代理复制值快照和角色，新代理有独立的锁与订阅表。
  ConfigProxy(const ConfigProxy &config_proxy)
    : values(config_proxy.get_config_values()),
      config{values, obs_mgr, config_proxy.config.is_daemon}
  {}
  // 返回内部只读地址，箭头访问本身不会持锁或复制快照。
  const ConfigValues* operator->() const noexcept {
    return &values;
  }
  // 直接访问旧字段绕过代理的锁和通知机制，调用方需协调并发。
  ConfigValues* operator->() noexcept {
    return &values;
  }
  // 在锁内复制整份值，使各来源和待通知集合来自同一时刻。
  ConfigValues get_config_values() const {
    std::lock_guard l{lock};
    return values;
  }
  // 整体替换值对象，本入口不主动刷新编码缓存或交付通知。
  void set_config_values(const ConfigValues& val) {
#ifndef WITH_CRIMSON
    std::lock_guard l{lock};
#endif
    // 赋值连同源对象的待通知集合一起覆盖本地状态。
    values = val;
  }
  // 锁覆盖变量展开和结果复制，长度为负一时由底层分配输出区。
  int get_val(const std::string_view key, char** buf, int len) const {
    std::lock_guard l{lock};
    return config.get_val(values, key, buf, len);
  }
  // 在同一次加锁期间取出有效值并转成调用者持有的字符串。
  int get_val(const std::string_view key, std::string *val) const {
    std::lock_guard l{lock};
    return config.get_val(values, key, val);
  }
  // 按选项实际类型返回副本，离开锁后无需持有内部值的引用。
  template<typename T>
  const T get_val(const std::string_view key) const {
    std::lock_guard l{lock};
    return config.template get_val<T>(values, key);
  }
  // 回调在锁内同步执行，回调期间再次经同一代理取锁可能阻塞。
  template<typename T, typename Callback, typename...Args>
  auto with_val(const std::string_view key, Callback&& cb, Args&&... args) const {
    std::lock_guard l{lock};
    // 转发额外参数，配置值只在本次调用期间供回调使用。
    return config.template with_val<T>(values, key,
				       std::forward<Callback>(cb),
				       std::forward<Args>(args)...);
  }
  void config_options(ceph::Formatter *f) const {
    std::lock_guard l{lock};
    config.config_options(f);
  }
  // 返回定义表的借用引用，锁不会延续到调用者的遍历阶段。
  const decltype(md_config_t::schema)& get_schema() const {
    std::lock_guard l{lock};
    return config.schema;
  }
  // 按原始键名精确查定义，返回的指针依赖定义对象的寿命。
  const Option* get_schema(const std::string_view key) const {
    std::lock_guard l{lock};
    auto found = config.schema.find(key);
    // 缺项时返回空指针，不在定义表中新增记录。
    if (found == config.schema.end()) {
      return nullptr;
    } else {
      return &found->second;
    }
  }
  // 与直接索引相同，查找只读定义时不会展开配置值。
  const Option *find_option(const std::string& name) const {
    std::lock_guard l{lock};
    return config.find_option(name);
  }
  void diff(ceph::Formatter *f, const std::string& name = {}) const {
    std::lock_guard l{lock};
    return config.diff(values, f, name);
  }
  // 在锁内按当前实体生成从专用节到全局节的搜索顺序。
  std::vector<std::string> get_my_sections() const {
    std::lock_guard l{lock};
    return config.get_my_sections(values);
  }
  // 锁住已解析的文件内容，将节名追加到调用者的容器。
  int get_all_sections(std::vector<std::string>& sections) const {
    std::lock_guard l{lock};
    return config.get_all_sections(sections);
  }
  // 仅读文件中的指定节，是否使用当前上下文展开变量由 emeta 决定。
  int get_val_from_conf_file(const std::vector<std::string>& sections,
			     const std::string_view key, std::string& out,
			     bool emeta) const {
    std::lock_guard l{lock};
    return config.get_val_from_conf_file(values,
					 sections, key, out, emeta);
  }
  // 在读取默认最小副本数时一并按传入的池大小限制结果。
  unsigned get_osd_pool_default_min_size(uint8_t size) const {
    std::lock_guard l{lock};
    return config.get_osd_pool_default_min_size(values, size);
  }
  // 同一把锁覆盖区域数和副本数两次读取，避免混合不同更新。
  uint64_t get_osd_pool_default_total_size() const {
    std::lock_guard l{lock};
    return config.get_osd_pool_default_total_size(values);
  }
  // 使用当前实体和集群信息原地展开启动路径。
  void early_expand_meta(std::string &val,
			 std::ostream *oss) const {
    std::lock_guard l{lock};
    return config.early_expand_meta(values, val, oss);
  }
  // for those want to reexpand special meta, e.g, $pid
  // 进程身份确定后重算依赖进程号的配置，并按重算结果决定是否收集。
  void finalize_reexpand_meta() {
    rev_obs_map_t rev_obs;
    {
      // 重算会改写旧字段和待通知集合，两步须与普通写入互斥。
      std::lock_guard locker(lock);
      // 返回真表示重算时又登记了待展开项，不能只看原列表是否非空。
      if (config.finalize_reexpand_meta(values, obs_mgr)) {
        // 一旦触发收集，先前积累的普通变更也会一并交付。
        _gather_changes(values.changed, &rev_obs, nullptr);
      }
    }

    // 离开临界区再通知，回调可安全调用加锁的取值接口。
    _call_observers(rev_obs);
  }
  // 在代理锁内登记全部订阅键，与变更收集划分先后顺序。
  void add_observer(md_config_obs_t* obs) {
    std::lock_guard l(lock);
    // 索引只借用观察者对象，注册本身不会主动推送当前值。
    obs_mgr.add_observer(obs);
    // 唤醒等待者后仍由各自的弱引用决定能否结束等待。
    cond.notify_all();
  }
  // 先阻断未来的收集，再等待已取得本次注册引用的批次退出。
  void remove_observer(md_config_obs_t* obs) {
    // 使用可解锁的锁对象，等待期间允许通知线程进入收尾临界区。
    std::unique_lock l(lock);
    // 删除索引后只保留弱引用，避免注销方自己维持强引用。
    auto wptr = obs_mgr.remove_observer(obs);
    // 唤醒可能来自其他批次，必须反复确认本次注册是否已无人持有。
    while (!wptr.expired()) {
      // 等待时释放代理锁，返回前重新取锁再检查引用状态。
      cond.wait(l);
    }
  }
  // 无需待通知键即可为所有订阅者构造一次全量通知。
  void call_all_observers() {
    rev_obs_map_t rev_obs;
    {
      std::lock_guard locker(lock);
      // 锁内遍历稳定的订阅表，避免注销使迭代器失效。
      obs_mgr.for_each_observer(
        [this, &rev_obs](auto obs, const std::string& key) {
          // 将同一注册的所有订阅键装进一次回调。
          _map_observer_changes(obs, key, &rev_obs);
        });
    }

    // 全量通知也在解锁后执行，并释放批次引用唤醒注销方。
    _call_observers(rev_obs);
  }
  // 在代理锁内切换到运行期写入规则，后续启动解析入口受限。
  void set_safe_to_start_threads() {
    std::lock_guard l(lock);
    config.set_safe_to_start_threads();
  }
  void _clear_safe_to_start_threads() {
    std::lock_guard l(lock);
    config._clear_safe_to_start_threads();
  }
  void show_config(std::ostream& out) {
    std::lock_guard l{lock};
    config.show_config(values, out);
  }
  void show_config(ceph::Formatter *f) {
    std::lock_guard l{lock};
    config.show_config(values, f);
  }
  void config_options(ceph::Formatter *f) {
    std::lock_guard l{lock};
    config.config_options(f);
  }
  // 仅撤销覆盖层，若需通知则由后续调用收集变更。
  int rm_val(const std::string_view key) {
    std::lock_guard l{lock};
    return config.rm_val(values, key);
  }
  // Expand all metavariables. Make any pending observer callbacks.
  // 把累积变更交付给观察者，调用返回时本批同步回调已执行完。
  void apply_changes(std::ostream* oss) {
    rev_obs_map_t rev_obs;

    {
      // 与写入共享代理锁，保证收集和清空待通知集合之间没有新写入。
      std::lock_guard locker(lock);
      // apply changes until the cluster name is assigned
      // 集群名尚未确定时跳过收集，原有键留待下次调用。
      if (!values.cluster.empty()) {
        // meta expands could have modified anything.  Copy it all out again.
        // 把当前变更转入局部批次，此后同名更新可进入下一批。
        _gather_changes(values.changed, &rev_obs, oss);
      }
    }

    // 退出锁作用域后交付，空批次也执行释放和唤醒步骤。
    _call_observers(rev_obs);
  }
  // 在锁内校验并写入覆盖层，成功返回时观察者可能还未收到通知。
  int set_val(const std::string_view key, const std::string& s,
              std::stringstream* err_ss=nullptr) {
    std::lock_guard l{lock};
    return config.set_val(values, obs_mgr, key, s, err_ss);
  }
  // 将程序提供的默认值写到最低层，不会覆盖更高来源。
  void set_val_default(const std::string_view key, const std::string& val) {
    std::lock_guard l{lock};
    config.set_val_default(values, obs_mgr, key, val);
  }
  // 对必须成功的配置写入使用断言路径，调用者无法靠返回码恢复。
  void set_val_or_die(const std::string_view key, const std::string& val) {
    std::lock_guard l{lock};
    config.set_val_or_die(values, obs_mgr, key, val);
  }
  // 将监视器下发的整张表与本地来源对齐，并同步通知已登记的观察者。
  int set_mon_vals(CephContext *cct,
		   const std::map<std::string,std::string,std::less<>>& kv,
		   md_config_t::config_callback config_cb) {
    int ret;
    rev_obs_map_t rev_obs;

    {
      // 在同一临界区内更新来源和收集键，逐项过滤回调也在锁内运行。
      std::lock_guard locker(lock);
      // 过滤回调返回真时该项由回调消费，普通写入路径跳过它。
      ret = config.set_mon_vals(cct, values, obs_mgr, kv, config_cb);
      // 收集更新和撤销产生的变更，不依赖另一次 apply_changes。
      _gather_changes(values.changed, &rev_obs, nullptr);
    }

    // 锁外完成观察者调用后，MonClient 才会继续执行其完成通知。
    _call_observers(rev_obs);
    return ret;
  }
  // 批量注入允许部分成功，返回错误也可能已交付某些键。
  int injectargs(const std::string &s, std::ostream *oss) {
    int ret;
    rev_obs_map_t rev_obs;
    {
      // 解析和收集共用一个临界区，其他代理写入不能插入其间。
      std::lock_guard locker(lock);
      ret = config.injectargs(values, obs_mgr, s, oss);
      // 即使有无法解析的参数，也保留本批成功写入的通知。
      _gather_changes(values.changed, &rev_obs, oss);
    }
    // 观察者执行完毕后再把解析结果返回给调用者。
    _call_observers(rev_obs);
    return ret;
  }
  // 按实体类型读取启动环境，缺省从 CEPH_ARGS 取得额外参数。
  void parse_env(unsigned entity_type,
		 const char *env_var = "CEPH_ARGS") {
    std::lock_guard l{lock};
    config.parse_env(entity_type, values, obs_mgr, env_var);
  }
  // 在锁内消费可识别参数，未识别的参数留给调用者继续解析。
  int parse_argv(std::vector<const char*>& args, int level=CONF_CMDLINE) {
    std::lock_guard l{lock};
    return config.parse_argv(values, obs_mgr, args, level);
  }
  // 锁覆盖路径选择、文件读取和分层写入，调用者得到整次解析的状态。
  int parse_config_files(const char *conf_files,
			 std::ostream *warnings, int flags) {
    std::lock_guard l{lock};
    return config.parse_config_files(values, obs_mgr,
				     conf_files, warnings, flags);
  }
  // 在锁内检查文件查找或解析留下的错误文本。
  bool has_parse_error() const {
    std::lock_guard l(lock);
    return !config.parse_error.empty();
  }
  // 返回错误副本，后续解析清空内部字符串也不会改变它。
  std::string get_parse_error() {
    std::lock_guard l(lock);
    return config.parse_error;
  }
  void complain_about_parse_error(CephContext *cct) {
    std::lock_guard l(lock);
    return config.complain_about_parse_error(cct);
  }
  void do_argv_commands() const {
    std::lock_guard l{lock};
    config.do_argv_commands(values);
  }
  // 在同一把锁内检查缓存版本并按需复制上报数据和版本号。
  void get_config_bl(uint64_t have_version,
		     ceph::buffer::list *bl,
		     uint64_t *got_version) {
    std::lock_guard l{lock};
    config.get_config_bl(values, have_version, bl, got_version);
  }
  // 锁内首次组装默认值编码，后续调用直接复用。
  void get_defaults_bl(ceph::buffer::list *bl) {
    std::lock_guard l{lock};
    config.get_defaults_bl(values, bl);
  }
  // 返回内部路径引用，解锁后若要跨解析保存内容需自行复制。
  const std::string& get_conf_path() const {
    std::lock_guard l(lock);
    return config.get_conf_path();
  }
  // 查询选项定义中的角色默认值，不读取当前覆盖层。
  std::optional<std::string> get_val_default(std::string_view key) {
    std::lock_guard l(lock);
    return config.get_val_default(key);
  }
};

}
