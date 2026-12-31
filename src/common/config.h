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

#ifndef CEPH_CONFIG_H
#define CEPH_CONFIG_H

#include <iosfwd>
#include <map>
#include <variant>
#include <boost/container/small_vector.hpp>
#include "common/ConfUtils.h"
#include "common/code_environment.h"
#include "log/SubsystemMap.h"
#include "common/options.h"
#include "common/subsys_types.h"
#include "common/config_tracker.h"
#include "common/config_values.h"
#include "include/common_fwd.h"

// 各来源按编号递增取得优先权，分层表用最大编号选择当前值。
enum {
  // 程序显式指定的默认值优先于选项定义中的后备值。
  CONF_DEFAULT,
  // 监视器下发的配置允许本地文件覆盖。
  CONF_MON,
  // 同一文件内先按实体选节，结果只占一个来源层。
  CONF_FILE,
  // 环境选项可覆盖文件层，普通命令行仍有更高优先级。
  CONF_ENV,
  // 普通命令行参数使用此层，特殊参数可直接走覆盖接口。
  CONF_CMDLINE,
  // 显式设置和普通运行期注入写入此层，撤销时恢复较低层。
  CONF_OVERRIDE,
  // 用于标识合并后的最终值，常规写入不使用这一层。
  CONF_FINAL
};

// 将来源编号映射为稳定的文本标签，未知编号也返回非空字符串。
extern const char *ceph_conf_level_name(int level);

// 默认候选串含尚未展开的目录和集群变量。
extern const char *CEPH_CONF_FILE_DEFAULT;

/** This class represents the current Ceph configuration.
 *
 * For Ceph daemons, this is the daemon configuration.  Log levels, caching
 * settings, btrfs settings, and so forth can all be found here.  For libcephfs
 * and librados users, this is the configuration associated with their context.
 *
 * For information about how this class is loaded from a configuration file,
 * see common/ConfUtils.
 *
 * ACCESS
 *
 * There are 3 ways to read the ceph context-- the old way and two new ways.
 * In the old way, code would simply read the public variables of the
 * configuration, without taking a lock. In the new way #1, code registers a
 * configuration observer which receives callbacks when a value changes. These
 * callbacks take place under the md_config_t lock. Alternatively one can use
 * get_val(const char *name) method to safely get a copy of the value.
 *
 * To prevent serious problems resulting from thread-safety issues, we disallow
 * changing std::string configuration values after
 * md_config_t::safe_to_start_threads becomes true. You can still
 * change integer or floating point values, and the option declared with
 * SAFE_OPTION macro. Notice the latter options can not be read directly
 * (conf->foo), one should use either observers or get_val() method
 * (conf->get_val("foo")).
 *
 * FIXME: really we shouldn't allow changing integer or floating point values
 * while another thread is reading them, either.
 */
// 配置实现依赖外部值表和跟踪接口，普通代理负责加锁及锁外通知。
struct md_config_t {
public:
  // 以成员指针的实际类型决定如何把选项值写回旧字段。
  typedef std::variant<int64_t ConfigValues::*,
                       uint64_t ConfigValues::*,
                       std::string ConfigValues::*,
                       double ConfigValues::*,
                       bool ConfigValues::*,
                       entity_addr_t ConfigValues::*,
                       entity_addrvec_t ConfigValues::*,
                       uuid_d ConfigValues::*> member_ptr_t;

  // For use when intercepting configuration updates
  // 监视器逐项调用此函数，返回真表示该键已被接管。
  typedef std::function<bool(
      const std::string &k, const std::string &v)> config_callback;

  /// true if we are a daemon (as per CephContext::code_env)
  // 构造时固定进程角色，决定可否使用守护进程专用默认值。
  const bool is_daemon;

  /*
   * Mapping from legacy config option names to class members
   */
  // 全部实例共享名称到成员指针的映射，具体写入对象由调用方传入。
  static const std::map<std::string_view, member_ptr_t> legacy_values;

  /**
   * The configuration schema, in the form of Option objects describing
   * possible settings.
   */
  // 键和定义均为借用，来源包括全局选项以及本实例的子系统选项。
  std::map<std::string_view, const Option&> schema;

  /// values from mon that we failed to set
  // 保存本轮被禁止或校验失败的监视器原值，随配置快照单独上报。
  std::map<std::string,std::string> ignored_mon_values;

  /// original raw values saved that may need to re-expand at certain time
  // 读取含进程号的选项也会追加名称，因此只读取值仍可能修改此表。
  mutable std::vector<std::string> may_reexpand_meta;

  /// encoded, cached copy of of values + ignored_mon_values
  // 缓存分层记录和被忽略的监视器项，清空表示下次读取要重建。
  ceph::bufferlist values_bl;

  /// version for values_bl; increments each time there is a change
  // 初值为零，每次重建编码递增一次，多次写入可以只对应一次递增。
  uint64_t values_bl_version = 0;

  /// encoded copy of defaults (map<string,string>)
  // 首次编码后复用默认值快照，与当前值缓存分开维护。
  ceph::bufferlist defaults_bl;

  // Create a new md_config_t structure.
  // 构建定义索引并将角色默认值同步到传入的旧字段。
  explicit md_config_t(ConfigValues& values,
		       const ConfigTracker& tracker,
		       bool is_daemon=false);
  // 销毁本实例的定义和缓存，外部传入的值表由其所有者管理。
  ~md_config_t();

  // Parse a config file
  // 启动时按顺序尝试候选文件，选定一个后停止查找。
  int parse_config_files(ConfigValues& values, const ConfigTracker& tracker,
			 const char *conf_files,
			 std::ostream *warnings, int flags);
  // 按显式字节数解析文件内容，单项校验失败可通过警告流报告。
  int parse_buffer(ConfigValues& values, const ConfigTracker& tracker,
		   const char* buf, size_t len,
		   std::ostream *warnings);
  // 重新展开所有兼容字段，补上其他选项变化导致的间接影响。
  void update_legacy_vals(ConfigValues& values);
  // Absorb config settings from the environment
  // 读取专用环境变量及额外参数，线程启动标志置位后直接跳过。
  void parse_env(unsigned entity_type,
		 ConfigValues& values, const ConfigTracker& tracker,
		 const char *env_var = "CEPH_ARGS");

  // Absorb config settings from argv
  // 从参数列表移除已消费参数，错误返回前已写入的值仍保留。
  int parse_argv(ConfigValues& values, const ConfigTracker& tracker,
		 std::vector<const char*>& args, int level=CONF_CMDLINE);

  // do any commands we got from argv (--show-config, --show-config-val)
  void do_argv_commands(const ConfigValues& values) const;

  bool _internal_field(const std::string& k);

  // 切换启动解析与运行期写入的边界，本调用本身不创建线程。
  void set_safe_to_start_threads();
  void _clear_safe_to_start_threads();  // this is only used by the unit test

  /// Look up an option in the schema
  // 按规范名查定义，未知键返回空指针。
  const Option *find_option(const std::string_view name) const;

  /// Set a default value
  // 设置最低来源层，调用者必须提供已定义且能通过校验的值。
  void set_val_default(ConfigValues& values,
		       const ConfigTracker& tracker,
		       const std::string_view key, const std::string &val);

  /// Set a values from mon
  // 用一份完整监视器配置替换该来源，缺席的旧键会被撤销。
  int set_mon_vals(CephContext *cct,
		   ConfigValues& values,
		   const ConfigTracker& tracker,
		   const std::map<std::string,std::string, std::less<>>& kv,
		   config_callback config_cb);

  // Called by the Ceph daemons to make configuration changes at runtime
  // 按空格拆分运行期参数，允许有效项与失败项同时出现。
  int injectargs(ConfigValues& values,
		 const ConfigTracker& tracker,
		 const std::string &s,
		 std::ostream *oss);

  // Set a configuration value, or crash
  // Metavariables will be expanded.
  // 用于写入失败就不能继续执行的配置，失败时触发断言。
  void set_val_or_die(ConfigValues& values, const ConfigTracker& tracker,
		      const std::string_view key, const std::string &val);

  // Set a configuration value.
  // Metavariables will be expanded.
  // 按规范化后的名称写覆盖层，错误流可省略，成功统一返回零。
  int set_val(ConfigValues& values, const ConfigTracker& tracker,
	      const std::string_view key, const char *val,
              std::stringstream *err_ss=nullptr);
  // 字符串入口借用其终止符结尾的内容，同步交给同一写入路径。
  int set_val(ConfigValues& values, const ConfigTracker& tracker,
	      const std::string_view key, const std::string& s,
              std::stringstream *err_ss=nullptr) {
    return set_val(values, tracker, key, s.c_str(), err_ss);
  }

  /// clear override value
  // 仅删除该键的覆盖来源，缺少对应层时返回错误。
  int rm_val(ConfigValues& values, const std::string_view key);

  /// get encoded map<string,map<int32_t,string>> of entire config
  // 仅在版本不同的情况下填写输出缓冲和取得的版本。
  void get_config_bl(const ConfigValues& values,
		     uint64_t have_version,
		     ceph::buffer::list *bl,
		     uint64_t *got_version);

  /// get encoded map<string,string> of compiled-in defaults
  // 编码所有定义的默认字符串，显式默认层优先于内置值。
  void get_defaults_bl(const ConfigValues& values, ceph::buffer::list *bl);

  /// Get the default value of a configuration option
  // 只查定义中的默认值，未知键或无有效值时返回空可选项。
  std::optional<std::string> get_val_default(std::string_view key);

  // Get a configuration value.
  // No metavariables will be returned (they will have already been expanded)
  // 长度包含终止符，传负一请求分配，成功后调用者负责释放。
  int get_val(const ConfigValues& values, const std::string_view key, char **buf, int len) const;
  // 以字符串接收展开后的结果，未命中返回负的 ENOENT。
  int get_val(const ConfigValues& values, const std::string_view key, std::string *val) const;
  // 模板实参须与值的实际类型匹配，结果按值返回。
  template<typename T> const T get_val(const ConfigValues& values, const std::string_view key) const;
  // 在临时选项值仍存活时调用回调，回调不得保留其内部引用。
  template<typename T, typename Callback, typename...Args>
  auto with_val(const ConfigValues& values, const std::string_view key,
		Callback&& cb, Args&&... args) const ->
    std::invoke_result_t<Callback, const T&, Args...> {
    // 先从变体取出目标类型，再把其余参数原样转交给回调。
    return std::forward<Callback>(cb)(
      std::get<T>(this->get_val_generic(values, key)),
      std::forward<Args>(args)...);
  }

  // 重建候选键列表，布尔项还提供带否定前缀的名称。
  void get_all_keys(std::vector<std::string> *keys) const;

  // Return a list of all the sections that the current entity is a member of.
  // 返回完整实体名、实体类型、全局节的依次查找顺序。
  std::vector<std::string> get_my_sections(const ConfigValues& values) const;

  // Return a list of all sections
  // 将已解析的节名追加到输出容器，原有元素保留。
  int get_all_sections(std::vector <std::string> &sections) const;

  // Get a value from the configuration file that we read earlier.
  // Metavariables will be expanded if emeta is true.
  // 仅读指定节中的首个命中值，按开关决定是否展开变量。
  int get_val_from_conf_file(const ConfigValues& values,
		   const std::vector <std::string> &sections,
		   const std::string_view key, std::string &out, bool emeta) const;

  /// dump all config values to a stream
  void show_config(const ConfigValues& values, std::ostream& out) const;
  /// dump all config values to a formatter
  void show_config(const ConfigValues& values, ceph::Formatter *f) const;

  /// dump all config settings to a formatter
  void config_options(ceph::Formatter *f) const;

  /// dump config diff from default, conf, mon, etc.
  void diff(const ConfigValues& values,
	    ceph::Formatter *f,
	    std::string name = {}) const;

  /// print/log warnings/errors from parsing the config
  void complain_about_parse_error(CephContext *cct);

private:
  // we use this to avoid variable expansion loops
  // 递归路径保存定义和输入值的借用指针，前四项可在容器内存放。
  typedef boost::container::small_vector<std::pair<const Option*,
						   const Option::value_t*>,
					 4> expand_stack_t;

  // 检查选项间引用和旧字段映射，缺失定义直接终止初始化。
  void validate_schema();
  void validate_default_settings();

  // 统一返回类型化结果，未知键由空变体表示。
  Option::value_t get_val_generic(const ConfigValues& values,
				  const std::string_view key) const;
  // 负责 C 缓冲区分配、终止符和截断错误约定。
  int _get_val_cstr(const ConfigValues& values,
		    const std::string& key, char **buf, int len) const;
  // 从键名定位定义，递归查询时复用调用者的展开栈。
  Option::value_t _get_val(const ConfigValues& values,
			   const std::string_view key,
			   expand_stack_t *stack=0,
			   std::ostream *err=0) const;
  // 已有定义时直接选择来源并在当前递归路径展开。
  Option::value_t _get_val(const ConfigValues& values,
			   const Option& o,
			   expand_stack_t *stack=0,
			   std::ostream *err=0) const;
  // 返回定义内部的角色默认值引用，不查分层记录。
  const Option::value_t& _get_val_default(const Option& o) const;
  // 选择最高可用层或内置默认值，保留字符串中的变量。
  Option::value_t _get_val_nometa(const ConfigValues& values,
				  const Option& o) const;

  // 按来源撤销记录，删除最高层才需要刷新消费者。
  int _rm_val(ConfigValues& values, const std::string_view key, int level);

  // 同步兼容字段，再更新日志阈值或登记普通变更键。
  void _refresh(ConfigValues& values, const Option& opt);

  void _show_config(const ConfigValues& values,
		    std::ostream *out, ceph::Formatter *f) const;

  // 顺序读取文件节，只在未命中时继续查找下一节。
  int _get_val_from_conf_file(const std::vector<std::string> &sections,
			      const std::string_view key, std::string &out) const;

  // 尝试消费当前位置的一个选项，未匹配时保留参数并前移迭代器。
  int parse_option(ConfigValues& values,
		   const ConfigTracker& tracker,
		   std::vector<const char*>& args,
		   std::vector<const char*>::iterator& i,
		   std::ostream *oss,
		   int level);
  // 遍历全部注入参数并保留最后一次解析失败的错误码。
  int parse_injectargs(ConfigValues& values,
		       const ConfigTracker& tracker,
		       std::vector<const char*>& args,
		       std::ostream *oss);

  // @returns negative number for an error, otherwise a
  //          @c ConfigValues::set_value_result_t is returned.
  // 把文本解析、运行期限制、分层写入和缓存失效串在一起。
  int _set_val(
    ConfigValues& values,
    const ConfigTracker& tracker,
    const std::string &val,
    const Option &opt,
    int level,  // CONF_*
    std::string *error_message);

  template <typename T>
  void assign_member(member_ptr_t ptr, const Option::value_t &val);


  // 按成员指针选择写入类型，兼容容量包装值与旧整数字段。
  void update_legacy_val(ConfigValues& values,
			 const Option &opt,
			 member_ptr_t member);

  // 展开字符串中的内置变量和选项引用，递归路径用于识别循环。
  Option::value_t _expand_meta(
    const ConfigValues& values,
    const Option::value_t& in,
    const Option *o,
    expand_stack_t *stack,
    std::ostream *err) const;

public:  // for global_init
  // 为没有所属选项的启动路径提供原地展开入口。
  void early_expand_meta(const ConfigValues& values,
			 std::string &val,
			 std::ostream *oss) const;

  // for those want to reexpand special meta, e.g, $pid
  // 刷新记录过进程号的选项，返回是否又产生待展开记录。
  bool finalize_reexpand_meta(ConfigValues& values,
			      const ConfigTracker& tracker);

  // 按显式列表、环境、内置路径的优先顺序选取一组候选。
  std::list<std::string> get_conffile_paths(const ConfigValues& values,
					    const char *conf_files,
					    std::ostream *warnings,
					    int flags) const;

  // 借用成功解析的文件路径，调用者不得让引用超过配置对象寿命。
  const std::string& get_conf_path() const {
    return conf_path;
  }
private:
  // 仅从扩展名为 .conf 的文件推导集群名，其他情况回退到 ceph。
  static std::string get_cluster_name(const char* conffile_path);
  // The configuration file we read, or NULL if we haven't read one.
  // 保存文件节和原始文本值，供绕过来源合并的查询使用。
  ConfFile cf;
  // 选定文件后记录路径，初始空串表示尚未选定。
  std::string conf_path;
public:
  // 保存候选读取或解析的错误文本，成功选定文件时清空。
  std::string parse_error;
private:

  // This will be set to true when it is safe to start threads.
  // Once it is true, it will never change.
  // 置位后拒绝启动解析，并对运行期写入执行额外检查。
  bool safe_to_start_threads = false;

  bool do_show_config = false;
  std::string do_show_config_value;

  // 拥有动态生成的调试选项，定义表借用其中的名称和对象。
  std::vector<Option> subsys_options;

public:
  // 将通用目录变量映射到当前守护进程的实际目录选项。
  std::string data_dir_option;  ///< data_dir config option, if any

public:
  // 为指定池大小计算默认的最小副本数。
  unsigned get_osd_pool_default_min_size(const ConfigValues& values,
                                         uint8_t size) const {
    // 用无符号配置值初始化八位副本计数，再参与上限比较。
    uint8_t min_size = get_val<uint64_t>(values, "osd_pool_default_min_size");
    // 显式值不能超过池大小，零表示取大小的一半向上取整。
    return min_size ? std::min(min_size, size) : (size - size / 2);
  }
  // 以默认区域数乘每个区域的默认大小得到总量。
  uint64_t get_osd_pool_default_total_size(const ConfigValues& values) const {
    return get_val<int64_t>(values, "osd_pool_default_num_zones") *
      get_val<uint64_t>(values, "osd_pool_default_size");
  }

  friend class test_md_config_t;
};

// 类型化读取要求调用者已知选项类型，空值或类型不符会使提取失败。
template<typename T>
const T md_config_t::get_val(const ConfigValues& values,
			     const std::string_view key) const {
  return std::get<T>(this->get_val_generic(values, key));
}

inline std::ostream& operator<<(std::ostream& o, const std::monostate&) {
      return o << "INVALID_CONFIG_VALUE";
}

// 按序探测可打开的路径，成功只交回文件名，调用方需自行打开。
int ceph_resolve_file_search(const std::string& filename_list,
			     std::string& result);

#endif
