// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdarg>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <map>
#include <memory>
#include <set>
#include <string>
#include <string_view>
#include <tuple>
#include <unordered_map>
#include <errno.h>
#include <unistd.h>
#include <sys/time.h>
#include <sys/types.h>
#include <sys/stat.h>

#include "rocksdb/db.h"
#include "rocksdb/table.h"
#include "rocksdb/env.h"
#include "rocksdb/slice.h"
#include "rocksdb/cache.h"
#include "rocksdb/filter_policy.h"
#include "rocksdb/utilities/backup_engine.h"
#include "rocksdb/utilities/convenience.h"
#include "rocksdb/utilities/table_properties_collectors.h"
#include "rocksdb/merge_operator.h"

#include "common/version.h"

#include "common/Clock.h" // for ceph_clock_now()
#include "common/perf_counters.h"
#include "common/PriorityCache.h"
#include "common/strtol.h"
#include "include/common_fwd.h"
#include "include/container_ios.h"
#include "include/scope_guard.h"
#include "include/str_list.h"
#include "include/stringify.h"
#include "include/str_map.h"
#include "include/utime.h"
#include "KeyValueDB.h"
#include "RocksDBStore.h"

#include "common/debug.h"

#ifdef WITH_CRIMSON
#include "crimson/common/perf_counters_collection.h"
#else
#include "common/perf_counters_collection.h"
#endif

#define dout_context cct
#define dout_subsys ceph_subsys_rocksdb
#undef dout_prefix
#define dout_prefix *_dout << "rocksdb: "

namespace fs = std::filesystem;

using std::function;
using std::list;
using std::map;
using std::ostream;
using std::pair;
using std::set;
using std::string;
using std::string_view;
using std::unique_ptr;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;
using ceph::Formatter;

// 新版配置接口显式关闭输入转义，沿用旧版对列族选项字符串的解释。
#if ROCKSDB_MAJOR >= 8
/*
 * ConfigOptions defaults input_strings_escaped to true, where the pre-v8
 * overloads taking the flag directly defaulted it to false, hence spelling
 * it out.
 */
static rocksdb::ConfigOptions make_config_options()
{
  rocksdb::ConfigOptions config_options;
  config_options.input_strings_escaped = false;
  return config_options;
}
#endif

// 分片元数据也走数据库的 Env，路径在该环境中解析。
static const char* sharding_def_dir = "sharding";
// 重开时以这个文件中的定义恢复键到列族的映射。
static const char* sharding_def_file = "sharding/def";
// 文件内容为单个字符 1 时允许补建缺失列族。
static const char* sharding_recreate = "sharding/recreate_columns";
// 迁移期间把这个名字写进定义但不创建对应列族，让普通读写打开识别中断。
static const char* resharding_column_lock = "reshardingXcommencingXlocked";


// 把迭代器借出的值复制进独立缓冲区，移动游标后仍能读取。
static bufferlist to_bufferlist(rocksdb::Slice in) {
  bufferlist bl;
  bl.append(bufferptr(in.data(), in.size()));
  return bl;
}

// 用调用方预留的切片数组描述分散的值，避免先拼成连续字符串。
static rocksdb::SliceParts prepare_sliceparts(const bufferlist &bl,
					      vector<rocksdb::Slice> *slices)
{
  unsigned n = 0;
  // 按原顺序给每段填一个槽位，数组长度须等于缓冲段数。
  for (auto& buf : bl.buffers()) {
    // 只借用段首地址，长度按字节计，段内零字节也属于值。
    (*slices)[n].data_ = buf.c_str();
    (*slices)[n].size_ = buf.length();
    n++;
  }
  // 切片数组和值只需保留到 Put 或 Merge 把字节复制进写批，提交时使用批内副本。
  return rocksdb::SliceParts(slices->data(), slices->size());
}


//
// One of these for the default rocksdb column family, routing each prefix
// to the appropriate MergeOperator.
//
// 默认列族混存多个逻辑前缀，由物理键选择合并算法。
class RocksDBStore::MergeOperatorRouter
  : public rocksdb::AssociativeMergeOperator
{
  // 借用所属存储的注册表和名称缓冲区，数据库须先于存储销毁。
  RocksDBStore& store;
public:
  // 各前缀只注册一次时，组合名称与注册顺序无关。
  const char *Name() const override {
    // Construct a name that rocksDB will validate against. We want to
    // do this in a way that doesn't constrain the ordering of calls
    // to set_merge_operator, so sort the merge operators and then
    // construct a name from all of those parts.
    // 每次重新生成，避免把上次结果当成名称的一部分。
    store.assoc_name.clear();
    map<std::string,std::string> names;

    // 以逻辑前缀排序，同名前缀在名称表中只保留最后一次赋值。
    for (auto& p : store.merge_ops) {
      names[p.first] = p.second->name();
    }
    // 依次编码前缀和算子名，使绑定关系也体现在名称中。
    for (auto& p : names) {
      store.assoc_name += '.';
      store.assoc_name += p.first;
      store.assoc_name += ':';
      store.assoc_name += p.second;
    }
    // 指针指向存储成员，下次重建名称时可能失效。
    return store.assoc_name.c_str();
  }

  // 保留对原注册表的引用，打开数据库前须完成注册。
  explicit MergeOperatorRouter(RocksDBStore &_store) : store(_store) {}

  // 按默认列族的前缀和零分隔符查找第一个匹配算子。
  bool Merge(const rocksdb::Slice& key,
	     const rocksdb::Slice* existing_value,
	     const rocksdb::Slice& value,
	     std::string* new_value,
	     rocksdb::Logger* logger) const override {
    // for default column family
    // extract prefix from key and compare against each registered merge op;
    // even though merge operator for explicit CF is included in merge_ops,
    // it won't be picked up, since it won't match.
    // 依注册顺序查找，比较时依赖键中有足够的可读字节。
    for (auto& p : store.merge_ops) {
      // 还要检查前缀后的零字节，避免把较长前缀误配给较短前缀。
      if (p.first.compare(0, p.first.length(),
			  key.data(), p.first.length()) == 0 &&
	  key.data()[p.first.length()] == 0) {
	// 旧值指针非空即表示键存在，即使旧值长度为零也走普通合并。
	if (existing_value) {
	  p.second->merge(existing_value->data(), existing_value->size(),
			  value.data(), value.size(),
			  new_value);
	} else {
	  // 缺少基值时由算子决定如何从首个操作数构造结果。
	  p.second->merge_nonexistent(value.data(), value.size(), new_value);
	}
	// 一次回调只执行一个算子。
	break;
      }
    }
    // 未匹配也返回成功且未填结果，调用方须为使用合并的前缀注册算子。
    return true; // OK :)
  }
};

//
// One of these per non-default column family, linked directly to the
// merge operator for that CF/prefix (if any).
//
// 独立列族的键不含逻辑前缀，创建列族时就绑定合并算法。
class RocksDBStore::MergeOperatorLinker
  : public rocksdb::AssociativeMergeOperator
{
private:
  // 共享持有业务算子，供 RocksDB 后续回调使用。
  std::shared_ptr<KeyValueDB::MergeOperator> mop;
public:
  // 同一前缀的分片可引用同一个业务算子。
  explicit MergeOperatorLinker(const std::shared_ptr<KeyValueDB::MergeOperator> &o) : mop(o) {}

  // 单一绑定直接使用业务算子的名称。
  const char *Name() const override {
    return mop->name();
  }

  // 忽略裸键内容，仅按旧值是否存在选择合并入口。
  bool Merge(const rocksdb::Slice& key,
	     const rocksdb::Slice* existing_value,
	     const rocksdb::Slice& value,
	     std::string* new_value,
	     rocksdb::Logger* logger) const override {
    // 有基值时同时传递旧值和增量的实际字节数。
    if (existing_value) {
      mop->merge(existing_value->data(), existing_value->size(),
		 value.data(), value.size(),
		 new_value);
    } else {
      // 首次合并由业务算子生成初值。
      mop->merge_nonexistent(value.data(), value.size(), new_value);
    }
    return true;
  }
};

// 为前缀登记合并规则，供打开时构造默认路由和专用列族绑定。
int RocksDBStore::set_merge_operator(
  const string& prefix,
  std::shared_ptr<KeyValueDB::MergeOperator> mop)
{
  // If you fail here, it's because you can't do this on an open database
  // 打开后 RocksDB 已持有算子，禁止再改变注册表。
  ceph_assert(db == nullptr);
  // 重复注册时默认路由取首项，组合名称和专用列族绑定却取末项。
  merge_ops.push_back(std::make_pair(prefix,mop));
  return 0;
}

class CephRocksdbLogger : public rocksdb::Logger {
  CephContext *cct;
public:
  explicit CephRocksdbLogger(CephContext *c) : cct(c) {
    cct->get();
  }
  ~CephRocksdbLogger() override {
    cct->put();
  }

  // Write an entry to the log file with the specified format.
  void Logv(const char* format, va_list ap) override {
    Logv(rocksdb::INFO_LEVEL, format, ap);
  }

  // Write an entry to the log file with the specified log level
  // and format.  Any log with level under the internal log level
  // of *this (see @SetInfoLogLevel and @GetInfoLogLevel) will not be
  // printed.
  void Logv(const rocksdb::InfoLogLevel log_level, const char* format,
	    va_list ap) override {
    int v = rocksdb::NUM_INFO_LOG_LEVELS - log_level - 1;
    dout(ceph::dout::need_dynamic(v));
    char buf[65536];
    vsnprintf(buf, sizeof(buf), format, ap);
    *_dout << buf << dendl;
  }
};

rocksdb::Logger *create_rocksdb_ceph_logger()
{
  return new CephRocksdbLogger(g_ceph_context);
}

// 布尔选项接受不区分大小写的真假字符串和十进制整数。
static int string2bool(const string &val, bool &b_val)
{
  if (strcasecmp(val.c_str(), "false") == 0) {
    b_val = false;
    return 0;
  } else if (strcasecmp(val.c_str(), "true") == 0) {
    b_val = true;
    return 0;
  } else {
    std::string err;
    // 不能完整解析为整数时返回参数错误，不改写输出。
    int b = strict_strtol(val.c_str(), 10, &err);
    if (!err.empty())
      return -EINVAL;
    // 数值零为假，其余整数为真。
    b_val = !!b;
    return 0;
  }
}

namespace rocksdb {
extern std::string trim(const std::string& str);
}

// this function is a modification of rocksdb's StringToMap:
// 1) accepts ' \n ; as separators
// 2) leaves compound options with enclosing { and }
// 拆分数据库级选项，保留复合值的外层花括号供后续解析。
rocksdb::Status StringToMap(const std::string& opts_str,
			    std::unordered_map<std::string, std::string>* opts_map)
{
  using rocksdb::Status;
  using rocksdb::trim;
  assert(opts_map);
  // Example:
  //   opts_str = "write_buffer_size=1024;max_write_buffer_number=2;"
  //              "nested_opt={opt1=1;opt2=2};max_bytes_for_level_base=100"
  size_t pos = 0;
  std::string opts = trim(opts_str);
  // 每轮从上次分隔符后寻找赋值符，缺少等号或键名都无法继续。
  while (pos < opts.size()) {
    size_t eq_pos = opts.find('=', pos);
    if (eq_pos == std::string::npos) {
      return Status::InvalidArgument("Mismatched key value pair, '=' expected");
    }
    std::string key = trim(opts.substr(pos, eq_pos - pos));
    // 去掉两端空白后键名仍须非空。
    if (key.empty()) {
      return Status::InvalidArgument("Empty key found");
    }

    // skip space after '=' and look for '{' for possible nested options
    pos = eq_pos + 1;
    while (pos < opts.size() && isspace(opts[pos])) {
      ++pos;
    }
    // Empty value at the end
    // 末尾的等号表示显式空值。
    if (pos >= opts.size()) {
      (*opts_map)[key] = "";
      break;
    }
    // 复合值内部也能含分隔符，须先找配对的右括号。
    if (opts[pos] == '{') {
      int count = 1;
      size_t brace_pos = pos + 1;
      // 逐字节维护嵌套深度，仅最外层闭合才结束当前值。
      while (brace_pos < opts.size()) {
        if (opts[brace_pos] == '{') {
          ++count;
        } else if (opts[brace_pos] == '}') {
          --count;
          if (count == 0) {
            break;
          }
        }
        ++brace_pos;
      }
      // found the matching closing brace
      // 保留完整复合表达式，同名选项以后出现的值为准。
      if (count == 0) {
	//include both '{' and '}'
        (*opts_map)[key] = trim(opts.substr(pos, brace_pos - pos + 1));
        // skip all whitespace and move to the next ';,'
        // brace_pos points to the matching '}'
        pos = brace_pos + 1;
        while (pos < opts.size() && isspace(opts[pos])) {
          ++pos;
        }
        // 括号后的空白不能替代逗号或分号。
        if (pos < opts.size() && opts[pos] != ';' && opts[pos] != ',') {
          return Status::InvalidArgument(
              "Unexpected chars after nested options");
        }
        ++pos;
      } else {
        // 扫到末尾仍未闭合就拒绝整串配置。
        return Status::InvalidArgument(
            "Mismatched curly braces for nested options");
      }
    } else {
      // 普通值取到下一个逗号或分号，找不到时消费剩余文本。
      size_t sc_pos = opts.find_first_of(",;", pos);
      if (sc_pos == std::string::npos) {
        (*opts_map)[key] = trim(opts.substr(pos));
        // It either ends with a trailing , ; or the last key-value pair
        break;
      } else {
        (*opts_map)[key] = trim(opts.substr(pos, sc_pos - pos));
      }
      // 跳过已消费的分隔符再读下一项。
      pos = sc_pos + 1;
    }
  }
  return Status::OK();
}

// 解释 RocksDB 原生解析器未接受的 Ceph 扩展选项。
int RocksDBStore::tryInterpret(const string &key, const string &val, rocksdb::Options &opt)
{
  // 压实线程数须先通过整数解析，再调整当前环境的低优先级线程池。
  if (key == "compaction_threads") {
    std::string err;
    int f = strict_iecstrtoll(val, &err);
    if (!err.empty())
      return -EINVAL;
    //Low priority threadpool is used for compaction
    opt.env->SetBackgroundThreads(f, rocksdb::Env::Priority::LOW);
  } else if (key == "flusher_threads") {
    // 刷写线程使用独立的高优先级池，解析失败不修改线程数。
    std::string err;
    int f = strict_iecstrtoll(val, &err);
    if (!err.empty())
      return -EINVAL;
    //High priority threadpool is used for flusher
    opt.env->SetBackgroundThreads(f, rocksdb::Env::Priority::HIGH);
  } else if (key == "compact_on_mount") {
    // 保存打开后是否立即执行全库压实的开关。
    int ret = string2bool(val, compact_on_mount);
    if (ret != 0)
      return ret;
  } else if (key == "disableWAL") {
    // 此开关同时约束普通提交和同步提交的日志策略。
    int ret = string2bool(val, disableWAL);
    if (ret != 0)
      return ret;
  } else {
    //unrecognize config options.
    // 未识别的扩展项不能静默生效。
    return -EINVAL;
  }
  return 0;
}

// 绑定当前实例，使扩展选项能改变提交策略和线程池。
int RocksDBStore::ParseOptionsFromString(const string &opt_str, rocksdb::Options &opt)
{
  return ParseOptionsFromStringStatic(cct, opt_str, opt,
    [&](const string& k, const string& v, rocksdb::Options& o) {
      return tryInterpret(k, v, o);
    }
  );
}

// 逐项叠加原生选项，可选回调负责解释剩余键。
int RocksDBStore::ParseOptionsFromStringStatic(
  CephContext *cct,
  const string& opt_str,
  rocksdb::Options& opt,
  function<int(const string&, const string&, rocksdb::Options&)> interp)
{
  // keep aligned with func tryInterpret
  const set<string> need_interp_keys = {"compaction_threads", "flusher_threads", "compact_on_mount", "disableWAL"};
  rocksdb::Status status;
  std::unordered_map<std::string, std::string> str_map;
  // 先检查整串结构，避免在括号不配对时开始应用选项。
  status = StringToMap(opt_str, &str_map);
  if (!status.ok()) {
     dout(5) << __func__ << " error '" << status.getState() <<
      "' while parsing options '" << opt_str << "'" << dendl;
    return -EINVAL;
  }

  // 遍历拆出的键值表，应用顺序不依赖原字符串位置。
  for (auto it = str_map.begin(); it != str_map.end(); ++it) {
    string this_opt = it->first + "=" + it->second;
    // 用已累计的配置作为下一项的基准。
    rocksdb::Status status =
      rocksdb::GetOptionsFromString(opt, this_opt, &opt);
    int r = 0;
    // 只有原生解析失败才尝试扩展解释。
    if (!status.ok()) {
      if (interp != nullptr) {
	// 实例回调同时负责校验扩展值和保存设置。
	r = interp(it->first, it->second, opt);
      } else if (!need_interp_keys.count(it->first)) {
	// 无回调时允许跳过已知扩展项，其余未知项报错。
	r = -1;
      }
      // 出错即停止，先前已应用的设置不会在此回滚。
      if (r < 0) {
        derr << status.ToString() << dendl;
        return -EINVAL;
      }
    }
    lgeneric_dout(cct, 1) << " set rocksdb option " << it->first
      << " = " << it->second << dendl;
  }
  return 0;
}

// 保存原始配置并试解析，正式打开时还会重新构造选项。
int RocksDBStore::init(string _options_str)
{
  options_str = _options_str;
  rocksdb::Options opt;
  //try parse options
  // 空串沿用默认值，非空串在打开前暴露格式错误。
  if (options_str.length()) {
    int r = ParseOptionsFromString(options_str, opt);
    if (r != 0) {
      return -EINVAL;
    }
  }
  return 0;
}

// 按是否提供自定义文件环境选择目录操作。
int RocksDBStore::create_db_dir()
{
  if (env) {
    unique_ptr<rocksdb::Directory> dir;
    // BlueRocksEnv 只查找已有目录，建库时由 BlueStore 预先创建，这里忽略查找状态。
    env->NewDirectory(path, &dir);
  } else {
    // 本地目录已存在时保留其原有权限。
    if (!fs::exists(path)) {
      std::error_code ec;
      // 创建失败把系统错误码转为负值返回。
      if (!fs::create_directory(path, ec)) {
	derr << __func__ << " failed to create " << path
	     << ": " << ec.message() << dendl;
	return -ec.value();
      }
      // 新目录仅允许所有者写入，其他用户可读和进入。
      fs::permissions(path,
		      fs::perms::owner_all |
		      fs::perms::group_read | fs::perms::group_exec |
		      fs::perms::others_read | fs::perms::others_exec);
    }
  }
  return 0;
}

// 为专用列族替换从默认配置继承的合并路由。
int RocksDBStore::install_cf_mergeop(
  const string &key_prefix,
  rocksdb::ColumnFamilyOptions *cf_opt)
{
  ceph_assert(cf_opt != nullptr);
  // 先清除默认路由，未注册的前缀保持无算子。
  cf_opt->merge_operator.reset();
  // 遍历全部注册项，重复匹配会覆盖先前绑定。
  for (auto& i : merge_ops) {
    if (i.first == key_prefix) {
      // 用逻辑前缀选择算子，分片编号不参与匹配。
      cf_opt->merge_operator.reset(new MergeOperatorLinker(i.second));
    }
  }
  return 0;
}

// 准备目录后以允许创建的读写模式打开数据库。
int RocksDBStore::create_and_open(ostream &out,
				  const std::string& cfs)
{
  int r = create_db_dir();
  // 目录准备失败时不再尝试打开。
  if (r < 0)
    return r;
  return do_open(out, true, false, cfs);
}

// 按字节预算和缓存类型构造块缓存，失败返回空指针。
std::shared_ptr<rocksdb::Cache> RocksDBStore::create_block_cache(
    const std::string& name,
    const std::string& cache_type, size_t cache_size, double cache_prio_high) {
  std::shared_ptr<rocksdb::Cache> cache;
  // 缓存分片位数与键所在的列族分片数相互独立。
  auto shard_bits = cct->_conf->rocksdb_cache_shard_bits;
  // 分桶缓存还接收名称和高优先级容量比例。
  if (cache_type == "binned_lru") {
    cache = rocksdb_cache::NewBinnedLRUCache(cct, name, cache_size, shard_bits, false, cache_prio_high);
  } else if (cache_type == "lru") {
    // 普通 LRU 使用相同的容量和分片位数。
    cache = rocksdb::NewLRUCache(cache_size, shard_bits);
  } else if (cache_type == "clock") {
    cache = rocksdb::NewClockCache(cache_size, shard_bits);
    // 当前构建若不支持时钟缓存，交给上层按创建失败处理。
    if (!cache) {
      derr << "rocksdb_cache_type '" << cache
           << "' chosen, but RocksDB not compiled with LibTBB. "
           << dendl;
    }
  } else {
    derr << "unrecognized rocksdb_cache_type '" << cache_type << "'" << dendl;
  }
  return cache;
}

// 汇总打开参数、文件环境和缓存策略，建立默认列族配置。
int RocksDBStore::load_rocksdb_options(bool create_if_missing, rocksdb::Options& opt)
{
  rocksdb::Status status;

  // 将初始化时保存的文本重新应用到本次打开使用的选项。
  if (options_str.length()) {
    int r = ParseOptionsFromString(options_str, opt);
    if (r != 0) {
      return -EINVAL;
    }
  }

  if (cct->_conf->rocksdb_perf)  {
    dbstats = rocksdb::CreateDBStatistics();
    opt.statistics = dbstats;
  }

  // 只有创建入口允许在路径缺库时新建。
  opt.create_if_missing = create_if_missing;
  // 按选项是否存在选择独立 WAL 目录，实际设备由文件环境决定。
  if (kv_options.count("separate_wal_dir")) {
    opt.wal_dir = path + ".wal";
  }

  // Since ceph::for_each_substr doesn't return a value and
  // std::stoull does throw, we may as well just catch everything here.
  try {
    // 多路径配置给出各目录的目标容量，不在这里分配设备区间。
    if (kv_options.count("db_paths")) {
      list<string> paths;
      get_str_list(kv_options["db_paths"], "; \t", paths);
      // 每项按第一个逗号拆成目录和字节数。
      for (auto& p : paths) {
	size_t pos = p.find(',');
	// 缺少容量分隔符时拒绝整组路径。
	if (pos == std::string::npos) {
	  derr << __func__ << " invalid db path item " << p << " in "
	       << kv_options["db_paths"] << dendl;
	  return -EINVAL;
	}
	string path = p.substr(0, pos);
	string size_str = p.substr(pos + 1);
	uint64_t size = atoll(size_str.c_str());
	// 转换结果为零就报错，这里没有严格校验所有尾随字符。
	if (!size) {
	  derr << __func__ << " invalid db path item " << p << " in "
	       << kv_options["db_paths"] << dendl;
	  return -EINVAL;
	}
	// 按输入顺序保留路径及目标容量，供 RocksDB 安排文件。
	opt.db_paths.push_back(rocksdb::DbPath(path, size));
	dout(10) << __func__ << " db_path " << path << " size " << size << dendl;
      }
    }
  } catch (const std::system_error& e) {
    // 将捕获到的系统错误转换为负错误码。
    return -e.code().value();
  }

  if (cct->_conf->rocksdb_log_to_ceph_log) {
    opt.info_log.reset(new CephRocksdbLogger(cct));
  }

  // BlueStore 可传入 BlueRocksEnv，使后续文件操作经 BlueFS 执行。
  if (priv) {
    dout(10) << __func__ << " using custom Env " << priv << dendl;
    // BlueStore 可传入镜像环境，直接传入 BlueRocksEnv 时追加和同步分别走 BlueFS 的 append_try_flush 和 fsync。
    opt.env = static_cast<rocksdb::Env*>(priv);
  } else {
    // 未传自定义环境时借用选项中的环境，析构时不负责删除。
    env = opt.env;
  }

  // 禁用该环境对非所有者访问的放行选项。
  opt.env->SetAllowNonOwnerAccess(false);

  // caches
  // 显式设置过容量时保留调用方预算，包括显式零值。
  if (!set_cache_flag) {
    cache_size = cct->_conf->rocksdb_cache_size;
  }
  // 先按比例划出行缓存字节数，余量全部用于块缓存。
  uint64_t row_cache_size = cache_size * cct->_conf->rocksdb_cache_row_ratio;
  uint64_t block_cache_size = cache_size - row_cache_size;

  // 为默认表建立块缓存，选择不支持的类型会中止打开。
  bbt_opts.block_cache = create_block_cache(rocksdb::kDefaultColumnFamilyName, cct->_conf->rocksdb_cache_type, block_cache_size);
  if (!bbt_opts.block_cache) {
    return -EINVAL;
  }
  // 表块大小与缓存总容量分别配置。
  bbt_opts.block_size = cct->_conf->rocksdb_block_size;

  // 只有分到正数预算才额外创建行缓存。
  if (row_cache_size > 0)
    opt.row_cache = rocksdb::NewLRUCache(row_cache_size,
				     cct->_conf->rocksdb_cache_shard_bits);
  uint64_t bloom_bits = cct->_conf.get_val<uint64_t>("rocksdb_bloom_bits_per_key");
  // 每键位数大于零才安装布隆过滤器。
  if (bloom_bits > 0) {
    dout(10) << __func__ << " set bloom filter bits per key to "
	     << bloom_bits << dendl;
    bbt_opts.filter_policy.reset(rocksdb::NewBloomFilterPolicy(bloom_bits));
  }
  using std::placeholders::_1;
  // 按配置选择块索引，未命中这些名称时保留原设置。
  if (cct->_conf.with_val<std::string>("rocksdb_index_type",
				    std::bind(std::equal_to<std::string>(), _1,
					      "binary_search")))
    bbt_opts.index_type = rocksdb::BlockBasedTableOptions::IndexType::kBinarySearch;
  // 哈希查找和二分查找对应不同的表索引类型。
  if (cct->_conf.with_val<std::string>("rocksdb_index_type",
				    std::bind(std::equal_to<std::string>(), _1,
					      "hash_search")))
    bbt_opts.index_type = rocksdb::BlockBasedTableOptions::IndexType::kHashSearch;
  // 两级索引允许把索引拆成分区。
  if (cct->_conf.with_val<std::string>("rocksdb_index_type",
				    std::bind(std::equal_to<std::string>(), _1,
					      "two_level")))
    bbt_opts.index_type = rocksdb::BlockBasedTableOptions::IndexType::kTwoLevelIndexSearch;
  // 仅在启用块缓存时设置索引和过滤器的缓存策略。
  if (!bbt_opts.no_block_cache) {
    bbt_opts.cache_index_and_filter_blocks =
        cct->_conf.get_val<bool>("rocksdb_cache_index_and_filter_blocks");
    // 单独决定元数据块能否使用高优先级缓存。
    bbt_opts.cache_index_and_filter_blocks_with_high_priority =
        cct->_conf.get_val<bool>("rocksdb_cache_index_and_filter_blocks_with_high_priority");
    // 固定第零层索引和过滤器会占用相应缓存容量。
    bbt_opts.pin_l0_filter_and_index_blocks_in_cache =
      cct->_conf.get_val<bool>("rocksdb_pin_l0_filter_and_index_blocks_in_cache");
  }
  // 过滤器分区和元数据块目标字节数分别控制。
  bbt_opts.partition_filters = cct->_conf.get_val<bool>("rocksdb_partition_filters");
  // 零值保留表选项原有的元数据块大小。
  if (cct->_conf.get_val<Option::size_t>("rocksdb_metadata_block_size") > 0)
    bbt_opts.metadata_block_size = cct->_conf.get_val<Option::size_t>("rocksdb_metadata_block_size");

  // Set Compact on Deletion Factory
  // 启用后由属性收集器在滑动窗口内统计删除记录。
  if (cct->_conf->rocksdb_cf_compact_on_deletion) {
    size_t sliding_window = cct->_conf->rocksdb_cf_compact_on_deletion_sliding_window;
    size_t trigger = cct->_conf->rocksdb_cf_compact_on_deletion_trigger;
    // 达到触发条件可标记文件供压实，删除时并不立即释放文件空间。
    opt.table_properties_collector_factories.emplace_back(
        rocksdb::NewCompactOnDeletionCollectorFactory(sliding_window, trigger));
  }

  // 将缓存、过滤器和索引配置交给实际创建表的工厂。
  opt.table_factory.reset(rocksdb::NewBlockBasedTableFactory(bbt_opts));
  dout(10) << __func__ << " block size " << cct->_conf->rocksdb_block_size
           << ", block_cache size " << byte_u_t(block_cache_size)
	   << ", row_cache size " << byte_u_t(row_cache_size)
	   << "; shards "
	   << (1 << cct->_conf->rocksdb_cache_shard_bits)
	   << ", type " << cct->_conf->rocksdb_cache_type
	   << dendl;

  // 默认列族需要从复合键识别业务算子。
  opt.merge_operator.reset(new MergeOperatorRouter(*this));
  // 保存数据库比较器，范围删除和归并须沿用相同键序。
  comparator = opt.comparator;
  return 0;
}

// 按逻辑前缀和分片序号登记物理句柄，建立读写共用的路由表。
void RocksDBStore::add_column_family(const std::string& cf_name, uint32_t hash_l, uint32_t hash_h,
				     size_t shard_idx, rocksdb::ColumnFamilyHandle *handle) {
  dout(10) << __func__ << " column_name=" << cf_name << " shard_idx=" << shard_idx <<
    " hash_l=" << hash_l << " hash_h=" << hash_h << " handle=" << (void*) handle << dendl;
  // 在下标访问可能插入空记录前判断是否已有同前缀分片。
  bool exists = cf_handles.count(cf_name) > 0;
  auto& column = cf_handles[cf_name];
  // 同一前缀的各分片必须使用完全相同的哈希区间。
  if (exists) {
    ceph_assert(hash_l == column.hash_l);
    ceph_assert(hash_h == column.hash_h);
  } else {
    // 首次登记要求起点严格小于排他终点。
    ceph_assert(hash_l < hash_h);
    column.hash_l = hash_l;
    column.hash_h = hash_h;
  }
  // 按分片编号扩容，允许句柄以不同于编号的顺序到达。
  if (column.handles.size() <= shard_idx)
    column.handles.resize(shard_idx + 1);
  // 将句柄放在哈希取模对应的位置。
  column.handles[shard_idx] = handle;
  // 记录物理列族编号到逻辑前缀的反向映射。
  cf_ids_to_prefix.emplace(handle->GetID(), cf_name);
}

// 只查询显式列族，未登记的前缀由默认列族承载。
bool RocksDBStore::is_column_family(const std::string& prefix) {
  return cf_handles.count(prefix);
}

// 截取裸键的半开字节区间，两端都不能越过实际键尾。
std::string_view RocksDBStore::get_key_hash_view(const prefix_shards& shards, const char* key, const size_t keylen) {
  uint32_t hash_l = std::min<uint32_t>(shards.hash_l, keylen);
  uint32_t hash_h = std::min<uint32_t>(shards.hash_h, keylen);
  // 短键可能得到空视图，视图仍借用原键内存。
  return { key + hash_l, hash_h - hash_l };
}

// 用配置选出的键片段确定唯一目标分片。
rocksdb::ColumnFamilyHandle *RocksDBStore::get_key_cf(const prefix_shards& shards, const char* key, const size_t keylen) {
  auto sv = get_key_hash_view(shards, key, keylen);
  // 对原始字节计算哈希，键内的零字节不会截断输入。
  uint32_t hash = ceph_str_hash_rjenkins(sv.data(), sv.size());
  // 按当前句柄数取模，改变分片数后旧键可能需要迁移。
  return shards.handles[hash % shards.handles.size()];
}

// 字符串键先按前缀查表，再按需计算分片。
rocksdb::ColumnFamilyHandle *RocksDBStore::get_cf_handle(const std::string& prefix, const std::string& key) {
  auto iter = cf_handles.find(prefix);
  // 空指针提示调用方构造带前缀的默认列族键。
  if (iter == cf_handles.end()) {
    return nullptr;
  } else {
    // 单分片无须读取键内容即可选定句柄。
    if (iter->second.handles.size() == 1) {
      return iter->second.handles[0];
    } else {
      return get_key_cf(iter->second, key.data(), key.size());
    }
  }
}

// 显式长度入口让二进制键无须先构造字符串即可路由。
rocksdb::ColumnFamilyHandle *RocksDBStore::get_cf_handle(const std::string& prefix, const char* key, size_t keylen) {
  auto iter = cf_handles.find(prefix);
  // 未配置独立列族时由调用方补上前缀和分隔符。
  if (iter == cf_handles.end()) {
    return nullptr;
  } else {
    // 只有多分片才需要用给定长度截取哈希输入。
    if (iter->second.handles.size() == 1) {
      return iter->second.handles[0];
    } else {
      return get_key_cf(iter->second, key, keylen);
    }
  }
}

/**
 * If the specified IteratorBounds arg has both an upper and a lower bound defined, and they have equal placement hash
 * strings, we can be sure that the entire iteration range exists in a single CF. In that case, we return the relevant
 * CF handle. In all other cases, we return a nullptr to indicate that the specified bounds cannot necessarily be mapped
 * to a single CF.
 */
// 判断有界扫描能否只打开一个分片，无法证明时返回空指针。
rocksdb::ColumnFamilyHandle *RocksDBStore::check_cf_handle_bounds(const cf_handles_iterator& iter, const IteratorBounds& bounds) {
  // 单边界不能限制整个扫描区间的哈希输入。
  if (!bounds.lower_bound || !bounds.upper_bound) {
    return nullptr;
  }
  ceph_assert(iter != cf_handles.end());
  ceph_assert(iter->second.handles.size() != 1);
  // 哈希从非零偏移开始时，端点片段相等也不能约束中间键。
  if (iter->second.hash_l != 0) {
    return nullptr;
  }
  // 分别截取两端实际参与哈希的字节。
  auto lower_bound_hash_str = get_key_hash_view(iter->second, bounds.lower_bound->data(), bounds.lower_bound->size());
  auto upper_bound_hash_str = get_key_hash_view(iter->second, bounds.upper_bound->data(), bounds.upper_bound->size());
  // 比较原始片段而非哈希结果，避免碰撞使扫描漏掉其他分片。
  if (lower_bound_hash_str == upper_bound_hash_str) {
    auto key = *bounds.lower_bound;
    // 两端共享同一段键首字节，按下界即可选出目标分片。
    return get_key_cf(iter->second, key.data(), key.size());
  } else {
    return nullptr;
  }
}

/**
 * Definition of sharding:
 * space-separated list of: column_def [ '=' options ]
 * column_def := column_name '(' shard_count ')'
 * column_def := column_name '(' shard_count ',' hash_begin '-' ')'
 * column_def := column_name '(' shard_count ',' hash_begin '-' hash_end ')'
 * I=write_buffer_size=1048576 O(6) m(7,10-) prefix(4,0-10)=disable_auto_compactions=true,max_bytes_for_level_base=1048576
 */
// 将分片文本拆成逻辑列族定义，错误位置指回原输入。
bool RocksDBStore::parse_sharding_def(const std::string_view text_def_in,
				     std::vector<ColumnFamily>& sharding_def,
				     char const* *error_position,
				     std::string *error_msg)
{
  std::string_view text_def = text_def_in;
  char const* error_position_local = nullptr;
  std::string error_msg_local;
  // 调用方省略错误输出时用局部变量接收，仍可据此判定成功。
  if (error_position == nullptr) {
    error_position = &error_position_local;
  }
  // 先清除错误位置，首个语法错误会设置它并终止循环。
  *error_position = nullptr;
  if (error_msg == nullptr) {
    error_msg = &error_msg_local;
    error_msg->clear();
  }

  // 清空旧结果，失败时向量可能已有解析成功的前几项。
  sharding_def.clear();
  // 每轮消费一个空格分隔的定义，并重置该前缀的默认值。
  while (!text_def.empty()) {
    std::string_view options;
    std::string_view name;
    // 未写分片参数时建一个列族，哈希区间默认覆盖整个裸键。
    size_t shard_cnt = 1;
    uint32_t l_bound = 0;
    uint32_t h_bound = std::numeric_limits<uint32_t>::max();

    std::string_view column_def;
    size_t spos = text_def.find(' ');
    // 最后一项没有尾随空格，取完后把剩余视图置空。
    if (spos == std::string_view::npos) {
      column_def = text_def;
      text_def = std::string_view(text_def.end(), 0);
    } else {
      column_def = text_def.substr(0, spos);
      text_def = text_def.substr(spos + 1);
    }
    // 只拆第一个等号，后续赋值属于列族选项。
    size_t eqpos = column_def.find('=');
    if (eqpos != std::string_view::npos) {
      options = column_def.substr(eqpos + 1);
      column_def = column_def.substr(0, eqpos);
    }

    // 有左括号时先取名称，再从括号内读取十进制分片数。
    size_t bpos = column_def.find('(');
    if (bpos != std::string_view::npos) {
      name = column_def.substr(0, bpos);
      const char* nptr = &column_def[bpos + 1];
      char* endptr;
      shard_cnt = strtol(nptr, &endptr, 10);
      // 没有消费任何数字就把错误定位到计数起点。
      if (nptr == endptr) {
	*error_position = nptr;
	*error_msg = "expecting integer";
	break;
      }
      nptr = endptr;
      // 逗号后可指定参与哈希的字节区间。
      if (*nptr == ',') {
	nptr++;
	l_bound = strtol(nptr, &endptr, 10);
	// 起始偏移不可省略。
	if (nptr == endptr) {
	  *error_position = nptr;
	  *error_msg = "expecting integer";
	  break;
	}
	nptr = endptr;
	// 即使省略终点也必须保留区间连字符。
	if (*nptr != '-') {
	  *error_position = nptr;
	  *error_msg = "expecting '-'";
	  break;
	}
	nptr++;
	h_bound = strtol(nptr, &endptr, 10);
	// 省略终点时用最大值代替，路由时再截到键尾。
	if (nptr == endptr) {
	  h_bound = std::numeric_limits<uint32_t>::max();
	}
	nptr = endptr;
      }
      // 数字解析结束处须为右括号，否则该项不加入结果。
      if (*nptr != ')') {
	*error_position = nptr;
	*error_msg = "expecting ')'";
	break;
      }
    } else {
      name = column_def;
    }
    // 复制名称和选项，解析结果不再依赖输入视图。
    sharding_def.emplace_back(std::string(name), shard_cnt, std::string(options), l_bound, h_bound);
  }
  // 返回值只反映上述语法检查，未验证分片数一定为正。
  return *error_position == nullptr;
}

// 把逻辑定义展开为 RocksDB 可见的物理列族名。
void RocksDBStore::sharding_def_to_columns(const std::vector<ColumnFamily>& sharding_def,
					  std::vector<std::string>& columns)
{
  columns.clear();
  // 按定义顺序展开，单分片直接沿用前缀。
  for (size_t i = 0; i < sharding_def.size(); i++) {
    if (sharding_def[i].shard_cnt == 1) {
	columns.push_back(sharding_def[i].name);
    } else {
      // 多分片逐个追加从零开始的编号。
      for (size_t j = 0; j < sharding_def[i].shard_cnt; j++) {
	columns.push_back(sharding_def[i].name + "-" + std::to_string(j));
      }
    }
  }
}

// 按前缀生成选项，再逐个创建并登记物理列族。
int RocksDBStore::create_shards(const rocksdb::Options& opt,
				const std::vector<ColumnFamily>& sharding_def)
{
  // 每个前缀独立继承默认配置，避免选项串到下一组。
  for (auto& p : sharding_def) {
    // copy default CF settings, block cache, merge operators as
    // the base for new CF
    rocksdb::ColumnFamilyOptions cf_opt(opt);
    rocksdb::Status status;
    // apply options to column family
    // 同组分片共享一次解析得到的表工厂和合并算子。
    int r = update_column_family_options(p.name, p.options, &cf_opt);
    if (r != 0) {
      return r;
    }
    // 按与重开校验一致的命名规则生成物理名称。
    for (size_t idx = 0; idx < p.shard_cnt; idx++) {
      std::string cf_name;
      if (p.shard_cnt == 1)
	cf_name = p.name;
      else
	cf_name = p.name + "-" + std::to_string(idx);
      rocksdb::ColumnFamilyHandle *cf;
      // 创建成功后才能拿到可写入的句柄。
      status = db->CreateColumnFamily(cf_opt, cf_name, &cf);
      // 中途失败直接返回，先前已建列族不会在此撤销。
      if (!status.ok()) {
	derr << __func__ << " Failed to create rocksdb column family: "
	     << cf_name << dendl;
	return -EINVAL;
      }
      // store the new CF handle
      // 路由表用逻辑名称索引，物理编号只决定槽位。
      add_column_family(p.name, p.hash_l, p.hash_h, idx, cf);
    }
  }
  return 0;
}

// 创建库时先落实列族，再写入供后续重开使用的定义。
int RocksDBStore::apply_sharding(const rocksdb::Options& opt,
				 const std::string& sharding_text)
{
  // create and open column families
  // 空定义无需创建专用列族。
  if (!sharding_text.empty()) {
    bool b;
    int r;
    rocksdb::Status status;
    std::vector<ColumnFamily> sharding_def;
    char const* error_position;
    std::string error_msg;
    // 保留错误位置，以便拒绝有语法错误的建库请求。
    b = parse_sharding_def(sharding_text, sharding_def, &error_position, &error_msg);
    if (!b) {
      dout(1) << __func__ << " bad sharding: " << dendl;
      dout(1) << __func__ << sharding_text << dendl;
      dout(1) << __func__ << std::string(error_position - &sharding_text[0], ' ') << "^" << error_msg << dendl;
      return -EINVAL;
    }
    // 全部分片创建成功后才能发布定义。
    r = create_shards(opt, sharding_def);
    if (r != 0 ) {
      derr << __func__ << " create_shards failed error=" << r << dendl;
      return r;
    }
    // 目录创建状态未单独判断，以后续文件写入结果为准。
    opt.env->CreateDir(sharding_def_dir);
    // 请求同步写入分片定义，避免只在内存中保留路由规则。
    status = rocksdb::WriteStringToFile(opt.env, sharding_text,
					sharding_def_file, true);
    // 定义写入失败返回输入输出错误，已创建列族仍可能存在。
    if (!status.ok()) {
      derr << __func__ << " cannot write to " << sharding_def_file << dendl;
      return -EIO;
    }
  } else {
    // 无分片时尝试移除旧定义，此处不检查删除结果。
    opt.env->DeleteFile(sharding_def_file);
  }
  return 0;
}

// linking to rocksdb function defined in options_helper.cc
// it can parse nested params like "nested_opt={opt1=1;opt2=2}"
extern rocksdb::Status rocksdb::StringToMap(const std::string& opts_str,
				   std::unordered_map<std::string, std::string>* opts_map);

// Splits column family options from single string into name->value column_opts_map.
// The split is done using RocksDB parser that understands "{" and "}", so it
// properly extracts compound options.
// If non-RocksDB option "block_cache" is defined it is extracted to block_cache_opt.
// 用 RocksDB 的嵌套语法解析列族选项并分离缓存扩展。
int RocksDBStore::split_column_family_options(const std::string& options,
					      std::unordered_map<std::string, std::string>* opt_map,
					      std::string* block_cache_opt)
{
  dout(20) << __func__ << " options=" << options << dendl;
  rocksdb::Status status = rocksdb::StringToMap(options, opt_map);
  // 解析失败时不能把部分结果传给列族配置接口。
  if (!status.ok()) {
    dout(5) << __func__ << " error '" << status.getState()
	    << "' while parsing options '" << options << "'" << dendl;
    return -EINVAL;
  }
  // if "block_cache" option exists, then move it to separate string
  // 单独取出缓存配置，避免原生列族解析器遇到 Ceph 扩展键。
  if (auto it = opt_map->find("block_cache"); it != opt_map->end()) {
    *block_cache_opt = it->second;
    opt_map->erase(it);
  } else {
    // 本次未指定时清空输出，防止复用上次的缓存配置。
    block_cache_opt->clear();
  }
  return 0;
}

// Updates column family options.
// Take options from more_options and apply them to cf_opt.
// Allowed options are exactly the same as allowed for column families in RocksDB.
// Ceph addition is "block_cache" option that is translated to block_cache and
// allows to specialize separate block cache for O column family.
//
// base_name - name of column without shard suffix: "-"+number
// options - additional options to apply
// cf_opt - column family options to update
// 在继承的列族配置上应用原生选项、合并规则和缓存覆盖。
int RocksDBStore::update_column_family_options(const std::string& base_name,
					       const std::string& more_options,
					       rocksdb::ColumnFamilyOptions* cf_opt)
{
  std::unordered_map<std::string, std::string> options_map;
  std::string block_cache_opt;
  rocksdb::Status status;
  // 先剥离缓存子串，其余选项由对应版本的原生接口校验。
  int r = split_column_family_options(more_options, &options_map, &block_cache_opt);
  if (r != 0) {
    dout(5) << __func__ << " failed to parse options; column family=" << base_name
	    << " options=" << more_options << dendl;
    return r;
  }
  // 新版显式沿用旧版的非转义输入约定。
#if ROCKSDB_MAJOR >= 8
  status = rocksdb::GetColumnFamilyOptionsFromMap(
    make_config_options(), *cf_opt, options_map, cf_opt);
#else
  status = rocksdb::GetColumnFamilyOptionsFromMap(*cf_opt, options_map, cf_opt);
#endif
  // 原生选项无效就停止，后面的算子和缓存尚未安装。
  if (!status.ok()) {
    dout(5) << __func__ << " invalid column family optionsp; column family="
	    << base_name << " options=" << more_options << dendl;
    dout(5) << __func__ << " RocksDB error='" << status.getState() << "'" << dendl;
    return -EINVAL;
  }
  // 默认列族保留路由器，其他列族按无编号的前缀绑定。
  if (base_name != rocksdb::kDefaultColumnFamilyName) {
    // default cf has its merge operator defined in load_rocksdb_options, should not override it
    install_cf_mergeop(base_name, cf_opt);
  }
  // 未指定缓存扩展时沿用已有的表工厂。
  if (!block_cache_opt.empty()) {
    // 缓存创建失败也会使整组列族配置失败。
    r = apply_block_cache_options(base_name, block_cache_opt, cf_opt);
    if (r != 0) {
      // apply_block_cache_options already does all necessary douts
      return r;
    }
  }
  return 0;
}

// 解析列族级块缓存配置，决定禁用、共享或单独分配缓存。
int RocksDBStore::apply_block_cache_options(const std::string& column_name,
					    const std::string& block_cache_opt,
					    rocksdb::ColumnFamilyOptions* cf_opt)
{
  rocksdb::Status status;
  std::unordered_map<std::string, std::string> cache_options_map;
  // 先解析嵌套参数，格式错误时不替换原表工厂。
  status = rocksdb::StringToMap(block_cache_opt, &cache_options_map);
  if (!status.ok()) {
    dout(5) << __func__ << " invalid block cache options; column=" << column_name
	    << " options=" << block_cache_opt << dendl;
    dout(5) << __func__ << " RocksDB error='" << status.getState() << "'" << dendl;
    return -EINVAL;
  }
  bool require_new_block_cache = false;
  std::string cache_type = cct->_conf->rocksdb_cache_type;
  // 显式指定类型即要求独立缓存，取出后不再交给表选项解析器。
  if (const auto it = cache_options_map.find("type"); it != cache_options_map.end()) {
    cache_type = it->second;
    cache_options_map.erase(it);
    require_new_block_cache = true;
  }
  // 独立缓存的默认容量取自配置，未扣除默认行缓存份额。
  size_t cache_size = cct->_conf->rocksdb_cache_size;
  if (auto it = cache_options_map.find("size"); it != cache_options_map.end()) {
    std::string error;
    // 按支持二进制单位的整数解析字节预算，转换错误直接返回。
    cache_size = strict_iecstrtoll(it->second.c_str(), &error);
    if (!error.empty()) {
      dout(10) << __func__ << " invalid size: '" << it->second << "'" << dendl;
      return -EINVAL;
    }
    cache_options_map.erase(it);
    require_new_block_cache = true;
  }
  double high_pri_pool_ratio = 0.0;
  // 仅覆盖高优先级比例也会要求新建缓存。
  if (auto it = cache_options_map.find("high_ratio"); it != cache_options_map.end()) {
    std::string error;
    // 比例须能解析为浮点数，此处未额外限定取值范围。
    high_pri_pool_ratio = strict_strtod(it->second.c_str(), &error);
    if (!error.empty()) {
      dout(10) << __func__ << " invalid high_pri (float): '" << it->second << "'" << dendl;
      return -EINVAL;
    }
    cache_options_map.erase(it);
    require_new_block_cache = true;
  }

  // 剩余参数以默认表选项为基础解析，保留未覆盖的设置。
  rocksdb::BlockBasedTableOptions column_bbt_opts;
#if ROCKSDB_MAJOR >= 8
  status = GetBlockBasedTableOptionsFromMap(
    make_config_options(), bbt_opts, cache_options_map, &column_bbt_opts);
#else
  status = GetBlockBasedTableOptionsFromMap(bbt_opts, cache_options_map, &column_bbt_opts);
#endif
  // 表选项未通过校验时不发布该列族的缓存配置。
  if (!status.ok()) {
    dout(5) << __func__ << " invalid block cache options; column=" << column_name
	    << " options=" << block_cache_opt << dendl;
    dout(5) << __func__ << " RocksDB error='" << status.getState() << "'" << dendl;
    return -EINVAL;
  }
  std::shared_ptr<rocksdb::Cache> block_cache;
  // 禁用缓存优先于新建请求，清除冲突配置并保留禁用标志。
  if (column_bbt_opts.no_block_cache) {
    // clear all settings except no_block_cache
    // rocksdb does not like then
    column_bbt_opts = rocksdb::BlockBasedTableOptions();
    column_bbt_opts.no_block_cache = true;
  } else {
    // 自定义类型、容量或高优先级比例时为当前前缀建立缓存。
    if (require_new_block_cache) {
      block_cache = create_block_cache(column_name, cache_type, cache_size, high_pri_pool_ratio);
      // 无法创建指定缓存时不回退到共享缓存。
      if (!block_cache) {
	dout(5) << __func__ << " failed to create block cache for params: " << block_cache_opt << dendl;
	return -EINVAL;
      }
    } else {
      // 只调整表参数时继续共用默认块缓存。
      block_cache = bbt_opts.block_cache;
    }
  }
  column_bbt_opts.block_cache = block_cache;
  // 按逻辑列名保存配置，供后续查询缓存用量和优先级接口。
  cf_bbt_opts[column_name] = column_bbt_opts;
  // 替换工厂使新表使用本次确定的列族配置。
  cf_opt->table_factory.reset(NewBlockBasedTableFactory(cf_bbt_opts[column_name]));
  return 0;
}

// 对照持久化定义和数据库实际列族，分别列出可打开项与缺失项。
int RocksDBStore::verify_sharding(const rocksdb::Options& opt,
				  std::vector<rocksdb::ColumnFamilyDescriptor>& existing_cfs,
				  std::vector<std::pair<size_t, RocksDBStore::ColumnFamily> >& existing_cfs_shard,
				  std::vector<rocksdb::ColumnFamilyDescriptor>& missing_cfs,
				  std::vector<std::pair<size_t, RocksDBStore::ColumnFamily> >& missing_cfs_shard)
{
  rocksdb::Status status;
  std::string stored_sharding_text;
  // 仅在环境确认文件存在时读取，其他状态沿用空定义。
  status = opt.env->FileExists(sharding_def_file);
  if (status.ok()) {
    status = rocksdb::ReadFileToString(opt.env,
				       sharding_def_file,
				       &stored_sharding_text);
    // 已确认存在但读取失败时不能据空定义继续打开。
    if(!status.ok()) {
      derr << __func__ << " cannot read from " << sharding_def_file << dendl;
      return -EIO;
    }
    dout(20) << __func__ << " sharding=" << stored_sharding_text << dendl;
  } else {
    dout(30) << __func__ << " no sharding" << dendl;
    //no "sharding_def" present
  }
  //check if sharding_def matches stored_sharding_def
  std::vector<ColumnFamily> stored_sharding_def;
  // 这里未检查解析返回值，后续使用解析器已经填入的条目。
  parse_sharding_def(stored_sharding_text, stored_sharding_def);

  // 先按逻辑名排序，按同一顺序构造描述符和分片索引。
  std::sort(stored_sharding_def.begin(), stored_sharding_def.end(),
	    [](ColumnFamily& a, ColumnFamily& b) { return a.name < b.name; } );

  std::vector<string> rocksdb_cfs;
  // 从实际数据库读取物理名称，失败时无法判定缺失或多余列族。
  status = rocksdb::DB::ListColumnFamilies(rocksdb::DBOptions(opt),
					   path, &rocksdb_cfs);
  if (!status.ok()) {
    derr << __func__ << " unable to list column families: " << status.ToString() << dendl;
    return -EIO;
  }
  dout(5) << __func__ << " column families from rocksdb: " << rocksdb_cfs << dendl;

  // 分类时同步追加描述符和对应的逻辑定义，保持两个向量下标一致。
  auto emplace_cf = [&] (const RocksDBStore::ColumnFamily& column,
			 int32_t shard_id,
			 const std::string& shard_name,
			 const rocksdb::ColumnFamilyOptions& opt) {
    // 以完整物理名称判定当前分片能否直接打开。
    if (std::find(rocksdb_cfs.begin(), rocksdb_cfs.end(), shard_name) != rocksdb_cfs.end()) {
      existing_cfs.emplace_back(shard_name, opt);
      existing_cfs_shard.emplace_back(shard_id, column);
    } else {
      // 缺失项也保存选项，以便允许重建时逐个补建。
      missing_cfs.emplace_back(shard_name, opt);
      missing_cfs_shard.emplace_back(shard_id, column);
    }
  };

  // 逐前缀恢复表配置，任一配置错误都阻止打开。
  for (auto& column : stored_sharding_def) {
    rocksdb::ColumnFamilyOptions cf_opt(opt);
    int r = update_column_family_options(column.name, column.options, &cf_opt);
    if (r != 0) {
      return r;
    }
    // 单分片没有数字后缀，仍登记为第零个槽位。
    if (column.shard_cnt == 1) {
      emplace_cf(column, 0, column.name, cf_opt);
    } else {
      // 多分片逐个检查，避免只凭总数判断布局相符。
      for (size_t i = 0; i < column.shard_cnt; i++) {
	std::string cf_name = column.name + "-" + std::to_string(i);
	emplace_cf(column, i, cf_name, cf_opt);
      }
    }
  }
  // 默认列族固定排在末尾，不占用分片索引向量。
  existing_cfs.emplace_back("default", opt);

 // 已匹配数与实际数不符时拒绝打开，防止遗漏未登记列族。
 if (existing_cfs.size() != rocksdb_cfs.size()) {
   std::vector<std::string> columns_from_stored;
   sharding_def_to_columns(stored_sharding_def, columns_from_stored);
   derr << __func__ << " extra columns in rocksdb. rocksdb columns = " << rocksdb_cfs
	<< " target columns = " << columns_from_stored << dendl;
   return -EIO;
 }
  return 0;
}

std::ostream& operator<<(std::ostream& out, const RocksDBStore::ColumnFamily& cf)
{
  out << "(";
  out << cf.name;
  out << ",";
  out << cf.shard_cnt;
  out << ",";
  out << cf.hash_l;
  out << "-";
  if (cf.hash_h != std::numeric_limits<uint32_t>::max()) {
    out << cf.hash_h;
  }
  out << ",";
  out << cf.options;
  out << ")";
  return out;
}

// 区分建库与重开，前者采用传入定义，后者从文件恢复布局。
int RocksDBStore::do_open(ostream &out,
			  bool create_if_missing,
			  bool open_readonly,
			  const std::string& sharding_text)
{
  // 创建可能写入元数据，不能与只读模式并用。
  ceph_assert(!(create_if_missing && open_readonly));
  rocksdb::Options opt;
  // 先建立文件环境和表选项，失败时还未打开数据库。
  int r = load_rocksdb_options(create_if_missing, opt);
  if (r) {
    dout(1) << __func__ << " load rocksdb options failed" << dendl;
    return r;
  }
  rocksdb::Status status;
  // 创建路径先取得数据库对象，随后才能调用列族创建接口。
  if (create_if_missing) {
    status = rocksdb::DB::Open(opt, path, &db);
    // 保存 RocksDB 错误文本并向上返回参数错误。
    if (!status.ok()) {
      out << status.ToString();
      derr << status.ToString() << dendl;
      return -EINVAL;
    }
    // 应用分片失败时数据库可能已打开，后续仍需关闭对象。
    r = apply_sharding(opt, sharding_text);
    if (r < 0) {
      return r;
    }
    // 从数据库借用默认句柄，无须单独销毁。
    default_cf = db->DefaultColumnFamily();
  } else {
    std::vector<rocksdb::ColumnFamilyDescriptor> existing_cfs;
    std::vector<std::pair<size_t, RocksDBStore::ColumnFamily> > existing_cfs_shard;
    std::vector<rocksdb::ColumnFamilyDescriptor> missing_cfs;
    std::vector<std::pair<size_t, RocksDBStore::ColumnFamily> > missing_cfs_shard;

    // 重开时先核对磁盘布局，传入的新定义不会触发在线迁移。
    r = verify_sharding(opt,
			existing_cfs, existing_cfs_shard,
			missing_cfs, missing_cfs_shard);
    if (r < 0) {
      return r;
    }
    std::string sharding_recreate_text;
    // 读取补建标记，读失败也不会自动开启补建。
    status = rocksdb::ReadFileToString(opt.env,
				       sharding_recreate,
				       &sharding_recreate_text);
    // 只有精确匹配单字符 1 才允许创建缺列。
    bool recreate_mode = status.ok() && sharding_recreate_text == "1";

    // 补建要求可写环境。
    ceph_assert(!recreate_mode || !open_readonly);
    // 未授权补建时先检查缺失项中是否含迁移占位列。
    if (recreate_mode == false && missing_cfs.size() != 0) {
      // We do not accept when there are missing column families, except case that we are during resharding.
      // We can get into this case if resharding was interrupted. It gives a chance to continue.
      // Opening DB is only allowed in read-only mode.
      // 此处拒绝的是缺少迁移占位列的读写打开，其他缺列还会经过后面的断言。
      if (open_readonly == false &&
	  std::find_if(missing_cfs.begin(), missing_cfs.end(),
		       [](const rocksdb::ColumnFamilyDescriptor& c) { return c.name == resharding_column_lock; }
		       ) != missing_cfs.end()) {
	derr << __func__ << " missing column families: " << missing_cfs_shard << dendl;
	return -EIO;
      }
    }

    // 无描述符时走简化接口，正常校验会在列表末尾追加默认列族。
    if (existing_cfs.empty()) {
      // no column families
      // 只读打开不允许通过该句柄修改数据库。
      if (open_readonly) {
        status = rocksdb::DB::OpenForReadOnly(opt, path, &db);
      } else {
        status = rocksdb::DB::Open(opt, path, &db);
      }
      if (!status.ok()) {
	out << status.ToString();
	derr << status.ToString() << dendl;
	return -EINVAL;
      }
      // 简化接口返回的默认句柄由数据库持有。
      default_cf = db->DefaultColumnFamily();
    } else {
      std::vector<rocksdb::ColumnFamilyHandle*> handles;
      // 有描述符时两种模式都按同一顺序接收列族句柄。
      if (open_readonly) {
        status = rocksdb::DB::OpenForReadOnly(rocksdb::DBOptions(opt),
				              path, existing_cfs,
					      &handles, &db);
      } else {
        status = rocksdb::DB::Open(rocksdb::DBOptions(opt),
				   path, existing_cfs, &handles, &db);
      }
      // 打开失败时不再使用输出句柄重建路由。
      if (!status.ok()) {
	out << status.ToString();
	derr << status.ToString() << dendl;
	return -EINVAL;
      }
      // 校验描述符比分片索引恰好多一项，且每项都有句柄。
      ceph_assert(existing_cfs.size() == existing_cfs_shard.size() + 1);
      ceph_assert(handles.size() == existing_cfs.size());
      dout(10) << __func__ << " existing_cfs=" << existing_cfs.size() << dendl;
      // 逐个还原逻辑前缀、哈希区间和分片编号的对应关系。
      for (size_t i = 0; i < existing_cfs_shard.size(); i++) {
	add_column_family(existing_cfs_shard[i].second.name,
			  existing_cfs_shard[i].second.hash_l,
			  existing_cfs_shard[i].second.hash_h,
			  existing_cfs_shard[i].first,
			  handles[i]);
      }
      // 末尾默认句柄来自多列族打开接口，关闭时须显式释放。
      default_cf = handles[handles.size() - 1];
      must_close_default_cf = true;

      // 只有缺列且其中没有迁移占位列时才进入补建路径。
      if (missing_cfs.size() > 0 &&
	  std::find_if(missing_cfs.begin(), missing_cfs.end(),
		       [](const rocksdb::ColumnFamilyDescriptor& c) { return c.name == resharding_column_lock; }
		       ) == missing_cfs.end())
	{
	dout(10) << __func__ << " missing_cfs=" << missing_cfs.size() << dendl;
	// 普通缺列必须已有补建标记，否则触发断言。
	ceph_assert(recreate_mode);
	ceph_assert(missing_cfs.size() == missing_cfs_shard.size());
	// 逐项使用校验时保留的物理名称和选项重建。
	for (size_t i = 0; i < missing_cfs.size(); i++) {
	  rocksdb::ColumnFamilyHandle *cf;
	  status = db->CreateColumnFamily(missing_cfs[i].options, missing_cfs[i].name, &cf);
	  // 失败提前返回，尚未执行删除补建标记的步骤。
	  if (!status.ok()) {
	    derr << __func__ << " Failed to create rocksdb column family: "
		 << missing_cfs[i].name << dendl;
	    return -EINVAL;
	  }
	  // 将新句柄放回原分片槽位，恢复按键路由。
	  add_column_family(missing_cfs_shard[i].second.name,
			    missing_cfs_shard[i].second.hash_l,
			    missing_cfs_shard[i].second.hash_h,
			    missing_cfs_shard[i].first,
			    cf);
	}
	// 全部补建后才尝试删除标记，删除状态未向上传递。
	opt.env->DeleteFile(sharding_recreate);
      }
    }
  }
  // 所有成功路径都须提供处理未分片前缀的默认句柄。
  ceph_assert(default_cf != nullptr);
  
  PerfCountersBuilder plb(cct, "rocksdb", l_rocksdb_first, l_rocksdb_last);
  plb.add_time_avg(l_rocksdb_get_latency, "get_latency", "Get latency", nullptr, PerfCountersBuilder::PRIO_USEFUL);
  plb.add_time_avg(l_rocksdb_submit_latency, "submit_latency", "Submit Latency");
  plb.add_time_avg(l_rocksdb_submit_sync_latency, "submit_sync_latency", "Submit Sync Latency");
  plb.add_u64_counter(l_rocksdb_compact, "compact", "Compactions");
  plb.add_u64_counter(l_rocksdb_compact_running, "compact_running", "Running compactions", nullptr, PerfCountersBuilder::PRIO_USEFUL);
  plb.add_u64_counter(l_rocksdb_compact_completed, "compact_completed", "Completed compactions");
  plb.add_time(l_rocksdb_compact_lasted, "compact_lasted", "Last completed compaction duration");
  plb.add_u64_counter(l_rocksdb_compact_queue_merge, "compact_queue_merge", "Mergings of ranges in compaction queue");
  plb.add_u64(l_rocksdb_compact_queue_len, "compact_queue_len", "Length of compaction queue");
  plb.add_time_avg(l_rocksdb_write_wal_time, "rocksdb_write_wal_time", "Rocksdb write wal time");
  plb.add_time_avg(l_rocksdb_write_memtable_time, "rocksdb_write_memtable_time", "Rocksdb write memtable time");
  plb.add_time_avg(l_rocksdb_write_delay_time, "rocksdb_write_delay_time", "Rocksdb write delay time");
  plb.add_time_avg(l_rocksdb_write_pre_and_post_process_time, 
      "rocksdb_write_pre_and_post_time", "total time spent on writing a record, excluding write process");
  logger = plb.create_perf_counters();
  cct->get_perfcounters_collection()->add(logger);

  // 启用挂载压实时，打开调用会等待压实函数返回。
  if (compact_on_mount) {
    derr << "Compacting rocksdb store..." << dendl;
    compact();
    derr << "Finished compacting rocksdb store" << dendl;
  }
  return 0;
}

int RocksDBStore::_test_init(const string& dir)
{
  rocksdb::Options options;
  options.create_if_missing = true;
  rocksdb::DB *db;
  rocksdb::Status status = rocksdb::DB::Open(options, dir, &db);
  delete db;
  db = nullptr;
  return status.ok() ? 0 : -EIO;
}

// 先结束数据库对文件环境的使用，再释放传入的自定义环境。
RocksDBStore::~RocksDBStore()
{
  close();
  // 仅接管外部传入的环境，默认环境由 RocksDB 管理。
  if (priv) {
    delete static_cast<rocksdb::Env*>(priv);
  }
}

// 先停止后台压实，再按句柄、数据库的顺序释放资源。
void RocksDBStore::close()
{
  // stop compaction thread
  // 锁只保护线程状态和队列，释放锁等待退出前须由上层停止发起新的压实。
  compact_queue_lock.lock();
  // 未启动过后台线程时无需等待退出。
  if (compact_thread.is_started()) {
    dout(1) << __func__ << " waiting for compaction thread to stop" << dendl;
    // 设置停止标志并唤醒空队列上的等待者，退出不要求排空队列。
    compact_queue_stop = true;
    compact_queue_cond.notify_all();
    // 等待线程前释放队列锁，让执行完压实的线程能重新取锁退出。
    compact_queue_lock.unlock();
    // 等到工作线程不再使用数据库和计数器才能继续销毁。
    compact_thread.join();
    dout(1) << __func__ << " compaction thread to stopped" << dendl;
  } else {
    // 无线程可等待时也必须释放队列锁。
    compact_queue_lock.unlock();
  }

  if (logger) {
    cct->get_perfcounters_collection()->remove(logger);
    delete logger;
    logger = nullptr;
  }

  // Ensure db is destroyed before dependent db_cache and filterpolicy
  // 逐前缀释放各分片句柄，销毁期间数据库仍需有效。
  for (auto& p : cf_handles) {
    for (size_t i = 0; i < p.second.handles.size(); i++) {
      db->DestroyColumnFamilyHandle(p.second.handles[i]);
    }
  }
  // 清除路由表，避免后续关闭重复释放同一批句柄。
  cf_handles.clear();
  // 只销毁显式打开的默认句柄，借来的句柄随数据库释放。
  if (must_close_default_cf) {
    db->DestroyColumnFamilyHandle(default_cf);
    must_close_default_cf = false;
  }
  default_cf = nullptr;
  // 最后释放数据库对象，缓存和环境此时仍存活。
  delete db;
  db = nullptr;
}

// 修复数据库前暂存分片定义，修复后尝试恢复路由并补建缺列。
int RocksDBStore::repair(std::ostream &out)
{
  rocksdb::Status status;
  rocksdb::Options opt;
  // 按既有库加载环境和选项，失败时不启动修复。
  int r = load_rocksdb_options(false, opt);
  if (r) {
    dout(1) << __func__ << " load rocksdb options failed" << dendl;
    out << "load rocksdb options failed" << std::endl;
    return r;
  }
  //need to save sharding definition, repairDB will delete files it does not know
  std::string stored_sharding_text;
  // 只有定义文件存在才尝试保留其内容。
  status = opt.env->FileExists(sharding_def_file);
  if (status.ok()) {
    status = rocksdb::ReadFileToString(opt.env,
				       sharding_def_file,
				       &stored_sharding_text);
    // 读取失败按空定义继续，后续将跳过分片恢复。
    if (!status.ok()) {
      stored_sharding_text.clear();
    }
  }
  dout(10) << __func__ << " stored_sharding: " << stored_sharding_text << dendl;
  // 由 RocksDB 修复数据库，单独保存结果以免后续写文件覆盖状态。
  status = rocksdb::RepairDB(path, opt);
  bool repaired = status.ok();
  // 只要留有非空定义，即使修复失败也尝试还原标记。
  if (!stored_sharding_text.empty()) {
    //recreate markers even if repair failed
    opt.env->CreateDir(sharding_def_dir);
    // 先同步恢复布局，失败就不能继续授权补建。
    status = rocksdb::WriteStringToFile(opt.env, stored_sharding_text,
					sharding_def_file, true);
    if (!status.ok()) {
      derr << __func__ << " cannot write to " << sharding_def_file << dendl;
      return -1;
    }
    // 再写入补建标志，供读写重开时识别缺失列族。
    status = rocksdb::WriteStringToFile(opt.env, "1",
					  sharding_recreate, true);
    if (!status.ok()) {
      derr << __func__ << " cannot write to " << sharding_recreate << dendl;
      return -1;
    }
    // fiinalize sharding recreate
    // 通过正常打开流程重建缺列，此步骤不能恢复缺列中的原始值。
    if (do_open(out, false, false)) {
      derr << __func__ << " cannot finalize repair" << dendl;
      return -1;
    }
    // 结束临时打开，释放修复阶段取得的句柄。
    close();
  }

  // 原修复和后续状态均成功才报告成功。
  if (repaired && status.ok()) {
    return 0;
  } else {
    out << "repair rocksdb failed : " << status.ToString() << std::endl;
    return -1;
  }
}

void RocksDBStore::split_stats(const std::string &s, char delim, std::vector<std::string> &elems) {
    std::stringstream ss;
    ss.str(s);
    std::string item;
    while (std::getline(ss, item, delim)) {
        elems.push_back(item);
    }
}

bool RocksDBStore::get_property(
  const std::string &property,
  uint64_t *out)
{
  return db->GetIntProperty(property, out);
}

// 按键前缀估算文件和内存表的合计字节数。
int64_t RocksDBStore::estimate_prefix_size(const string& prefix,
					   const string& key_prefix)
{
  // The default mode is to derive estimates based on
  // sst files alone (INCLUDE_FILES).
  // This gives an irritating result when a batch of keys is
  // just commited but estimate keeps showing 0.
  rocksdb::DB::SizeApproximationFlags flags(
    rocksdb::DB::SizeApproximationFlags::INCLUDE_FILES |
    rocksdb::DB::SizeApproximationFlags::INCLUDE_MEMTABLES);
  uint64_t size = 0;
  auto p_iter = cf_handles.find(prefix);
  // 逻辑前缀有专用列族时，需累加所有分片的估算值。
  if (p_iter != cf_handles.end()) {
    for (auto cf : p_iter->second.handles) {
      uint64_t s = 0;
      // 裸键下界追加零字节，恰好等于键前缀的键不在此范围内。
      string start = key_prefix + string(1, '\x00');
      string limit = key_prefix + string("\xff\xff\xff\xff");
      rocksdb::Range r(start, limit);
      // 用四个高值字节构造近似上界，结果不能作为精确占用。
      db->GetApproximateSizes(cf, &r, 1, &s, flags);
      size += s;
    }
  } else {
    // 默认列族两端都要编码逻辑前缀，下界直接使用键前缀。
    string start = combine_strings(prefix , key_prefix);
    string limit = combine_strings(prefix , key_prefix + "\xff\xff\xff\xff");
    rocksdb::Range r(start, limit);
    db->GetApproximateSizes(default_cf, &r, 1, &size, flags);
  }
  return size;
}

// 按给定键区间估算字节数，供划分扫描区间使用。
int64_t RocksDBStore::estimate_range_size(
  const string& prefix,
  const string& key_from,
  const string& key_to)
{
  // The default mode is to derive estimates based on
  // sst files alone (INCLUDE_FILES).
  // This gives an irritating result when a batch of keys is
  // just commited but estimate keeps showing 0.
  rocksdb::DB::SizeApproximationFlags flags(
    rocksdb::DB::SizeApproximationFlags::INCLUDE_FILES |
    rocksdb::DB::SizeApproximationFlags::INCLUDE_MEMTABLES);
  uint64_t size = 0;
  auto p_iter = cf_handles.find(prefix);
  if (p_iter != cf_handles.end()) {
    // 键序区间可能跨越哈希分片，逐片查询后求和。
    for (const auto cf : p_iter->second.handles) {
      uint64_t s = 0;
      rocksdb::Range r(key_from, key_to);
      // 同时计入尚未刷成表文件的内存数据。
      db->GetApproximateSizes(cf, &r, 1, &s, flags);
      size += s;
    }
  } else {
    // 共享列族以复合键限定范围，防止计入其他逻辑前缀。
    string start = combine_strings(prefix , key_from);
    string limit = combine_strings(prefix , key_to);
    rocksdb::Range r(start, limit);
    db->GetApproximateSizes(default_cf, &r, 1, &size, flags);
  }
  return size;
}

void RocksDBStore::get_statistics(Formatter *f)
{
  if (!cct->_conf->rocksdb_perf)  {
    f->write_raw_data("error: RocksDB perf is disabled, can't probe for stats.\n");
    return;
  }
  if (!cct->_conf->rocksdb_collect_compaction_stats &&
      !cct->_conf->rocksdb_collect_extended_stats &&
      !cct->_conf->rocksdb_collect_memory_stats)  {
    f->write_raw_data("error: None of rocksdb_collect_* setting is enabled, hence no output.\n");
    return;
  }
  
  if (cct->_conf->rocksdb_collect_compaction_stats) {
    vector<rocksdb::ColumnFamilyHandle*> handles;
    handles.push_back(default_cf);
    for (auto cf : cf_handles) {
      for (auto shard_cf : cf.second.handles) {
        handles.push_back(shard_cf);
      }
    }
    f->open_object_section("rocksdb_statistics");
    for (auto handle : handles) {
      std::string stat_str;
      bool status = db->GetProperty(handle, "rocksdb.stats", &stat_str);
      if (!status) {
        derr << __func__ << " failed to get rocksdb.stats for the cf: " 
             << handle->GetName() << dendl;
        continue;
      } 
      f->dump_string("rocksdb_compaction_statistics", "");
      vector<string> stats;
      split_stats(stat_str, '\n', stats);
      for (auto st :stats) {
        f->dump_string("", st);
      }  
    }
    f->close_section();
  }

  if (cct->_conf->rocksdb_collect_extended_stats) {
    if (dbstats) {
      f->open_object_section("rocksdb_extended_statistics");
      string stat_str = dbstats->ToString();
      vector<string> stats;
      split_stats(stat_str, '\n', stats);
      f->dump_string("rocksdb_extended_statistics", "");
      for (auto st :stats) {
        f->dump_string(".", st);
      }
      f->close_section();
    }
    f->open_object_section("rocksdbstore_perf_counters");
    logger->dump_formatted(f, false, select_labeled_t::unlabeled);
    f->close_section();
  }
  if (cct->_conf->rocksdb_collect_memory_stats) {
    f->open_object_section("rocksdb_memtable_statistics");
    std::string str;
    if (!bbt_opts.no_block_cache) {
      str.append(stringify(bbt_opts.block_cache->GetUsage()));
      f->dump_string("block_cache_usage", str.data());
      str.clear();
      str.append(stringify(bbt_opts.block_cache->GetPinnedUsage()));
      f->dump_string("block_cache_pinned_blocks_usage", str);
      str.clear();
    }
    // every column family: GetProperty() without a handle answers for the default
    // family only, which on a sharded store (O, L, P, M...) holds almost nothing
    uint64_t v = 0;
    db->GetAggregatedIntProperty("rocksdb.cur-size-all-mem-tables", &v);
    f->dump_string("rocksdb_memtable_usage", stringify(v));
    v = 0;
    db->GetAggregatedIntProperty("rocksdb.estimate-table-readers-mem", &v);
    f->dump_string("rocksdb_index_filter_blocks_usage", stringify(v));
    f->close_section();
  }
}

// 两种提交共用一次批写，调用方通过写选项决定是否请求同步。
int RocksDBStore::submit_common(rocksdb::WriteOptions& woptions, KeyValueDB::Transaction t) 
{
  // enable rocksdb breakdown
  // considering performance overhead, default is disabled
  if (cct->_conf->rocksdb_perf) {
    rocksdb::SetPerfLevel(rocksdb::PerfLevel::kEnableTimeExceptForMutex);
    rocksdb::get_perf_context()->Reset();
  }

  // 事务必须来自本实现，共享指针在写入期间维持批对象存活。
  RocksDBTransactionImpl * _t =
    static_cast<RocksDBTransactionImpl *>(t.get());
  // 最终写选项统一采用实例的预写日志开关。
  woptions.disableWAL = disableWAL;
  lgeneric_subdout(cct, rocksdb, 30) << __func__;
  RocksWBHandler bat_txc(*this, true);
  _t->bat.Iterate(&bat_txc);
  *_dout << " Rocksdb transaction: " << bat_txc.get_seen() << dendl;
  
  // 把整批操作交给 RocksDB，返回状态不代表内存表已刷成表文件。
  rocksdb::Status s = db->Write(woptions, &_t->bat);
  // 写失败时保留原批供记录错误，本层不自动重放。
  if (!s.ok()) {
    RocksWBHandler rocks_txc(*this, true);
    _t->bat.Iterate(&rocks_txc);
    derr << __func__ << " error: " << s.ToString() << " code = " << s.code()
         << " Rocksdb transaction: " << rocks_txc.get_seen() << dendl;
  }

  if (cct->_conf->rocksdb_perf) {
    utime_t write_memtable_time;
    utime_t write_delay_time;
    utime_t write_wal_time;
    utime_t write_pre_and_post_process_time;
    write_wal_time.set_from_double(
	static_cast<double>(rocksdb::get_perf_context()->write_wal_time)/1000000000);
    write_memtable_time.set_from_double(
	static_cast<double>(rocksdb::get_perf_context()->write_memtable_time)/1000000000);
    write_delay_time.set_from_double(
	static_cast<double>(rocksdb::get_perf_context()->write_delay_time)/1000000000);
    write_pre_and_post_process_time.set_from_double(
	static_cast<double>(rocksdb::get_perf_context()->write_pre_and_post_process_time)/1000000000);
    logger->tinc_with_max(l_rocksdb_write_memtable_time, write_memtable_time);
    logger->tinc_with_max(l_rocksdb_write_delay_time, write_delay_time);
    logger->tinc_with_max(l_rocksdb_write_wal_time, write_wal_time);
    logger->tinc_with_max(l_rocksdb_write_pre_and_post_process_time, write_pre_and_post_process_time);
  }

  // 所有写错误统一返回负一，调用方不能据此区分具体原因。
  return s.ok() ? 0 : -1;
}

// 普通提交等到写调用返回，但不为该批请求日志同步。
int RocksDBStore::submit_transaction(KeyValueDB::Transaction t) 
{
  utime_t start = ceph_clock_now();
  rocksdb::WriteOptions woptions;
  // BlueStore 可将多次普通提交留到后续同步批一并确认。
  woptions.sync = false;

  // BlueStore 在这次写成功后标记 KV_SUBMITTED，后续由同步线程另交一批。
  int result = submit_common(woptions, t);

  utime_t lat = ceph_clock_now() - start;
  logger->tinc_with_max(l_rocksdb_submit_latency, lat);
  
  return result;
}

// 同步入口按日志开关决定本次写是否请求同步。
int RocksDBStore::submit_transaction_sync(KeyValueDB::Transaction t)
{
  utime_t start = ceph_clock_now();
  rocksdb::WriteOptions woptions;
  // if disableWAL, sync can't set
  // 禁用 WAL 时同步位也为假，不能据函数名推断已持久化。
  woptions.sync = !disableWAL;
  
  // BlueStore 同步线程检查返回值后才移交待收尾事务，写失败触发断言，不在此重试。
  int result = submit_common(woptions, t);
  
  utime_t lat = ceph_clock_now() - start;
  logger->tinc_with_max(l_rocksdb_submit_sync_latency, lat);

  return result;
}

// 事务借用存储对象，在组批期间通过它解析列族句柄。
RocksDBStore::RocksDBTransactionImpl::RocksDBTransactionImpl(RocksDBStore *_db)
{
  db = _db;
}

// 按值的内存布局选择单切片或多切片接口，把覆盖写记入批次。
void RocksDBStore::RocksDBTransactionImpl::put_bat(
  rocksdb::WriteBatch& bat,
  rocksdb::ColumnFamilyHandle *cf,
  const string &key,
  const bufferlist &to_set_bl)
{
  // bufferlist::c_str() is non-constant, so we can't call c_str()
  // 非空且连续才可安全取首段地址，避免空列表访问首元素。
  if (to_set_bl.is_contiguous() && to_set_bl.length() > 0) {
    bat.Put(cf,
	    rocksdb::Slice(key),
	    rocksdb::Slice(to_set_bl.buffers().front().c_str(),
			   to_set_bl.length()));
  } else {
    // 分散值和空值走分段接口，键始终只需一个切片。
    rocksdb::Slice key_slice(key);
    // 为每段预留一个描述符，生命周期覆盖本次追加。
    vector<rocksdb::Slice> value_slices(to_set_bl.get_num_buffers());
    bat.Put(cf,
	    rocksdb::SliceParts(&key_slice, 1),
            prepare_sliceparts(to_set_bl, &value_slices));
  }
}

string RocksDBStore::RocksDBTransactionImpl::get_summary_string(
  bool verbose) const
{
  ceph_assert(db);
  RocksWBHandler bat_txc(*db, verbose);
  bat.Iterate(&bat_txc);
  return bat_txc.get_seen();
}

// 按逻辑前缀和裸键确定写入位置，暂不提交。
void RocksDBStore::RocksDBTransactionImpl::set(
  const string &prefix,
  const string &k,
  const bufferlist &to_set_bl)
{
  auto cf = db->get_cf_handle(prefix, k);
  // 独立列族已表达前缀，批中只保存裸键。
  if (cf) {
    put_bat(bat, cf, k, to_set_bl);
  } else {
    // 共享列族必须把前缀编码到键中以隔离命名空间。
    string key = combine_strings(prefix, k);
    put_bat(bat, db->default_cf, key, to_set_bl);
  }
}

// 用指定长度路由并写入可能包含零字节的键。
void RocksDBStore::RocksDBTransactionImpl::set(
  const string &prefix,
  const char *k, size_t keylen,
  const bufferlist &to_set_bl)
{
  auto cf = db->get_cf_handle(prefix, k, keylen);
  if (cf) {
    // 专用列族分支按字节数复制键，避免依赖字符串终止符。
    string key(k, keylen);  // fixme?
    put_bat(bat, cf, key, to_set_bl);
  } else {
    string key;
    // 共享列族分支先合成物理键。
    combine_strings(prefix, k, keylen, &key);
    // 这里沿用查找返回的空句柄，与字符串重载显式传默认句柄的写法不同。
    put_bat(bat, cf, key, to_set_bl);
  }
}

// 将删除记录写到与同键覆盖写相同的列族。
void RocksDBStore::RocksDBTransactionImpl::rmkey(const string &prefix,
					         const string &k)
{
  auto cf = db->get_cf_handle(prefix, k);
  // 专用列族直接删除裸键。
  if (cf) {
    bat.Delete(cf, rocksdb::Slice(k));
  } else {
    // 默认列族只删除当前前缀下的同名键。
    bat.Delete(db->default_cf, combine_strings(prefix, k));
  }
}

// 按显式字节长度删除二进制键。
void RocksDBStore::RocksDBTransactionImpl::rmkey(const string &prefix,
					         const char *k,
						 size_t keylen)
{
  auto cf = db->get_cf_handle(prefix, k, keylen);
  // 命中专用分片时可直接借用输入构造切片。
  if (cf) {
    bat.Delete(cf, rocksdb::Slice(k, keylen));
  } else {
    string key;
    // 共享列族先恢复完整物理键再追加删除记录。
    combine_strings(prefix, k, keylen, &key);
    bat.Delete(db->default_cf, rocksdb::Slice(key));
  }
}

// 单次删除依赖调用方满足单写配对约束，这里不检查历史版本。
void RocksDBStore::RocksDBTransactionImpl::rm_single_key(const string &prefix,
					                 const string &k)
{
  auto cf = db->get_cf_handle(prefix, k);
  // 对选中的专用列族按裸键追加单次删除。
  if (cf) {
    bat.SingleDelete(cf, k);
  } else {
    // 默认列族沿用写入时的复合键。
    bat.SingleDelete(db->default_cf, combine_strings(prefix, k));
  }
}

// 试用点删清空前缀，达到阈值时撤销本轮点删并改记范围删除。
void RocksDBStore::RocksDBTransactionImpl::rmkeys_by_prefix(const string &prefix)
{
  auto p_iter = db->cf_handles.find(prefix);
  // 共享列族只能扫描目标前缀，不能清空整张表。
  if (p_iter == db->cf_handles.end()) {
    uint64_t cnt = db->get_delete_range_threshold();
    // 保存本轮起点，回退时保留事务中更早的修改。
    bat.SetSavePoint();
    // 迭代器读取数据库当前视图，不包含本批尚未提交的写入。
    auto it = db->get_iterator(prefix);
    // 先递减再判断，正阈值为一时首个有效键就触发范围删除，零值会无符号回绕。
    for (it->seek_to_first(); it->valid() && (--cnt) != 0; it->next()) {
      // 迭代器交付裸键，点删前须补回默认列族前缀。
      bat.Delete(db->default_cf, combine_strings(prefix, it->key()));
    }
    // 计数耗尽说明本轮改用一条范围墓碑。
    if (cnt == 0) {
	// 只撤销保存点之后的操作，不影响前面已经组好的批内容。
	bat.RollbackToSavePoint();
	string endprefix = prefix;
        // 在前缀后追加数值一，越过零分隔符覆盖的键区间。
        endprefix.push_back('\x01');
	bat.DeleteRange(db->default_cf,
                        combine_strings(prefix, string()),
                        combine_strings(endprefix, string()));
    } else {
      // 未耗尽计数时只移除保存点，保留点删操作。
      bat.PopSavePoint();
    }
  } else {
    ceph_assert(p_iter->second.handles.size() >= 1);
    // 专用前缀可能跨多个分片，每片独立计数和回退。
    for (auto cf : p_iter->second.handles) {
      uint64_t cnt = db->get_delete_range_threshold();
      bat.SetSavePoint();
      // 只遍历此次要删除的物理分片。
      auto it = db->new_shard_iterator(cf);
      // 同样先递减计数，未达阈值时逐个取键。
      for (it->seek_to_first(); it->valid() && (--cnt) != 0; it->next()) {
	// 此游标按零分隔符拆键，专用列族裸键没有分隔符时取出的键为空。
	bat.Delete(cf, it->key());
      }
      if (cnt == 0) {
	// 回退当前片的试删，不撤销其他片的操作。
	bat.RollbackToSavePoint();
	// 四个高值字节是有限的排他上界，不能覆盖任意二进制键。
	string endprefix = "\xff\xff\xff\xff";  // FIXME: this is cheating...
	bat.DeleteRange(cf, string(), endprefix);
      } else {
	// 该片键数较少时保留已积累的点删。
	bat.PopSavePoint();
      }
    }
  }
}

// 删除左闭右开的键区间，按列族布局选择扫描或直接记范围墓碑。
void RocksDBStore::RocksDBTransactionImpl::rm_range_keys(const string &prefix,
                                                         const string &start,
                                                         const string &end)
{
  ldout(db->cct, 10) << __func__
                     << " enter prefix=" << prefix
                     << " start=" << pretty_binary_string(start)
		     << " end=" << pretty_binary_string(end) << dendl;
  auto p_iter = db->cf_handles.find(prefix);
  uint64_t cnt = db->get_delete_range_threshold();
  // 共享列族先枚举前缀内的键，即使初始阈值为零也走这里。
  if (p_iter == db->cf_handles.end()) {
    uint64_t cnt0 = cnt;
    // 隔离试删操作，以便超出预算后替换为一次范围删除。
    bat.SetSavePoint();
    auto it = db->get_iterator(prefix);
    // 从首个不小于起点的键开始，先检查排他终点再递减无符号计数。
    for (it->lower_bound(start);
	 it->valid() && db->comparator->Compare(it->key(), end) < 0 && (--cnt) != 0;
	 it->next()) {
      // 点删使用带前缀的物理键，比较终点时则使用裸键。
      bat.Delete(db->default_cf, combine_strings(prefix, it->key()));
    }
    ldout(db->cct, 15) << __func__
                       << " count = " << cnt0 - cnt
                       << dendl;
    // 命中阈值时改删完整区间，包含尚未枚举的后半段。
    if (cnt == 0) {
      ldout(db->cct, 10) << __func__ << " p_iter == end(), resorting to DeleteRange"
			 << dendl;
      // 撤回本轮点删后为两个端点补上同一逻辑前缀。
      bat.RollbackToSavePoint();
      bat.DeleteRange(db->default_cf,
		      rocksdb::Slice(combine_strings(prefix, start)),
		      rocksdb::Slice(combine_strings(prefix, end)));
    } else {
      // 区间提前结束则接受本次点删结果。
      bat.PopSavePoint();
    }
  } else if (cnt == 0) {
    // 专用列族显式处理零阈值，跳过所有逐键扫描。
    ceph_assert(p_iter->second.handles.size() >= 1);
    // 哈希分布不保证区间连续落在一片，须向每片追加同一范围。
    for (auto cf : p_iter->second.handles) {
      ldout(db->cct, 10) << __func__ << " p_iter != end(), resorting to DeleteRange"
			   << dendl;
	bat.DeleteRange(cf, rocksdb::Slice(start), rocksdb::Slice(end));
    }
  } else {
    // 对非零阈值用迭代器上下界限制每片扫描。
    auto bounds = KeyValueDB::IteratorBounds();
    bounds.lower_bound = start;
    bounds.upper_bound = end;
    ceph_assert(p_iter->second.handles.size() >= 1);
    // 每片重置预算，允许同一批内不同分片使用不同删除方式。
    for (auto cf : p_iter->second.handles) {
      cnt = db->get_delete_range_threshold();
      uint64_t cnt0 = cnt;
      // 保存点只覆盖当前片，范围回退不影响已处理的分片。
      bat.SetSavePoint();
      auto it = db->new_shard_iterator(cf, prefix, bounds);
      // 循环依赖底层游标执行上界限制，关闭迭代边界配置时这里没有另行比较终点。
      for (it->lower_bound(start);
	   it->valid() && (--cnt) != 0;
	   it->next()) {
	bat.Delete(cf, it->key());
      }
      ldout(db->cct, 10) << __func__
                         << " count = " << cnt0 - cnt
                         << dendl;
      // 此片达到阈值才把已追加的点删替换为范围墓碑。
      if (cnt == 0) {
        ldout(db->cct, 10) << __func__ << " p_iter != end(), resorting to DeleteRange"
			   << dendl;
	bat.RollbackToSavePoint();
	bat.DeleteRange(cf, rocksdb::Slice(start), rocksdb::Slice(end));
      } else {
	// 未达阈值的片保留点删并结束本轮保存点。
	bat.PopSavePoint();
      }
    }
  }
  ldout(db->cct, 10) << __func__ << " end" << dendl;
}

// 将增量作为合并操作数写入批次，旧值由 RocksDB 回调算子时提供。
void RocksDBStore::RocksDBTransactionImpl::merge(
  const string &prefix,
  const string &k,
  const bufferlist &to_set_bl)
{
  auto cf = db->get_cf_handle(prefix, k);
  // 专用列族只写裸键，调用方须在打开前为该前缀注册算子。
  if (cf) {
    // bufferlist::c_str() is non-constant, so we can't call c_str()
    // 连续非空值可直接以首段地址描述操作数。
    if (to_set_bl.is_contiguous() && to_set_bl.length() > 0) {
      bat.Merge(
	cf,
	rocksdb::Slice(k),
	rocksdb::Slice(to_set_bl.buffers().front().c_str(), to_set_bl.length()));
    } else {
      // make a copy
      rocksdb::Slice key_slice(k);
      // 其他布局按段准备切片，避免先把增量拼成一块。
      vector<rocksdb::Slice> value_slices(to_set_bl.get_num_buffers());
      bat.Merge(cf, rocksdb::SliceParts(&key_slice, 1),
		prepare_sliceparts(to_set_bl, &value_slices));
    }
  } else {
    // 默认列族须保留前缀，路由器据此选择合并规则。
    string key = combine_strings(prefix, k);
    // bufferlist::c_str() is non-constant, so we can't call c_str()
    // 非空连续增量与完整复合键一起写入默认列族。
    if (to_set_bl.is_contiguous() && to_set_bl.length() > 0) {
      bat.Merge(
	db->default_cf,
	rocksdb::Slice(key),
	rocksdb::Slice(to_set_bl.buffers().front().c_str(), to_set_bl.length()));
    } else {
      // make a copy
      rocksdb::Slice key_slice(key);
      // 分散操作数按原顺序传入一次合并操作。
      vector<rocksdb::Slice> value_slices(to_set_bl.get_num_buffers());
      bat.Merge(
	db->default_cf,
	rocksdb::SliceParts(&key_slice, 1),
	prepare_sliceparts(to_set_bl, &value_slices));
    }
  }
}

// 按键集合逐项读取，输出只追加命中的值。
int RocksDBStore::get(
    const string &prefix,
    const std::set<string> &keys,
    std::map<string, bufferlist> *out)
{
  rocksdb::PinnableSlice value;
  utime_t start = ceph_clock_now();
  // 专用列族下即使前缀相同，各键也可能落在不同分片。
  if (cf_handles.count(prefix) > 0) {
    for (auto& key : keys) {
      // 每轮重新选片，再用裸键读取。
      auto cf_handle = get_cf_handle(prefix, key);
      auto status = db->Get(rocksdb::ReadOptions(),
			    cf_handle,
			    rocksdb::Slice(key),
			    &value);
      // 在解除固定前把值复制到对应逻辑键的输出缓冲区。
      if (status.ok()) {
	(*out)[key].append(value.data(), value.size());
      } else if (status.IsIOError()) {
	// 输入输出错误直接中止，其他非成功状态跳过该键。
	ceph_abort_msg(status.getState());
      }
      // 释放本轮固定的数据块，复用同一个值容器。
      value.Reset();
    }
  } else {
    // 共享列族逐键拼入前缀，结果表仍以裸键索引。
    for (auto& key : keys) {
      string k = combine_strings(prefix, key);
      auto status = db->Get(rocksdb::ReadOptions(),
			    default_cf,
			    rocksdb::Slice(k),
			    &value);
      // 命中才追加，缺键不会自动清除输出表中的旧条目。
      if (status.ok()) {
	(*out)[key].append(value.data(), value.size());
      } else if (status.IsIOError()) {
	// 此分支同样只对输入输出错误执行中止。
	ceph_abort_msg(status.getState());
      }
      // 下次查询前解除对当前值的固定。
      value.Reset();
    }
  }
  utime_t lat = ceph_clock_now() - start;
  logger->tinc_with_max(l_rocksdb_get_latency, lat);
  // 正常遍历完即返回零，不能据此判断所有键都存在。
  return 0;
}

// 单键读取通过返回码区分键缺失和存在但值为空。
int RocksDBStore::get(
    const string &prefix,
    const string &key,
    bufferlist *out)
{
  // 输出须为空，命中后直接追加值字节。
  ceph_assert(out && (out->length() == 0));
  utime_t start = ceph_clock_now();
  int r = 0;
  rocksdb::PinnableSlice value;
  rocksdb::Status s;
  auto cf = get_cf_handle(prefix, key);
  // 有专用句柄时按裸键读取对应分片。
  if (cf) {
    s = db->Get(rocksdb::ReadOptions(),
		cf,
		rocksdb::Slice(key),
		&value);
  } else {
    // 未分片前缀在默认列族内按复合键定位。
    string k = combine_strings(prefix, key);
    s = db->Get(rocksdb::ReadOptions(),
		default_cf,
		rocksdb::Slice(k),
		&value);
  }
  // 把暂时固定的值复制出来，返回后不依赖 RocksDB 的缓冲区。
  if (s.ok()) {
    out->append(value.data(), value.size());
  } else if (s.IsNotFound()) {
    // 只有明确缺键才返回可由上层处理的不存在错误。
    r = -ENOENT;
  } else {
    // 其余读取失败直接中止，不能当作空值继续。
    ceph_abort_msg(s.getState());
  }
  utime_t lat = ceph_clock_now() - start;
  logger->tinc_with_max(l_rocksdb_get_latency, lat);
  return r;
}

// 用显式长度查询二进制键，多分片只对配置区间求哈希，读取仍使用完整键。
int RocksDBStore::get(
  const string& prefix,
  const char *key,
  size_t keylen,
  bufferlist *out)
{
  // 先检查输出为空，避免把旧结果拼入本次值。
  ceph_assert(out && (out->length() == 0));
  utime_t start = ceph_clock_now();
  int r = 0;
  rocksdb::PinnableSlice value;
  rocksdb::Status s;
  auto cf = get_cf_handle(prefix, key, keylen);
  // 专用列族直接借用键内存进行查询。
  if (cf) {
    s = db->Get(rocksdb::ReadOptions(),
		cf,
		rocksdb::Slice(key, keylen),
		&value);
  } else {
    string k;
    // 默认列族按指定长度复制裸键，保留内部零字节。
    combine_strings(prefix, key, keylen, &k);
    s = db->Get(rocksdb::ReadOptions(),
		default_cf,
		rocksdb::Slice(k),
		&value);
  }
  // 查询成功才写输出，空值也可成功。
  if (s.ok()) {
    out->append(value.data(), value.size());
  } else if (s.IsNotFound()) {
    // 缺键返回负错误码并保持输出为空。
    r = -ENOENT;
  } else {
    // 其他错误走致命路径，不尝试切换列族重读。
    ceph_abort_msg(s.getState());
  }
  utime_t lat = ceph_clock_now() - start;
  logger->tinc_with_max(l_rocksdb_get_latency, lat);
  return r;
}

// 将默认列族物理键按首个零字节拆成可独立保存的字符串。
int RocksDBStore::split_key(rocksdb::Slice in, string *prefix, string *key)
{
  size_t prefix_len = 0;

  // Find separator inside Slice
  // 限定在切片长度内查找分隔符，找不到就拒绝解码。
  char* separator = (char*) memchr(in.data(), 0, in.size());
  if (separator == nullptr)
     return -EINVAL;
  prefix_len = size_t(separator - in.data());
  // 分隔符须在输入范围内，其后允许是空键。
  if (prefix_len >= in.size())
    return -EINVAL;

  // Fetch prefix and/or key directly from Slice
  // 两个输出指针可分别省略，只复制调用方需要的部分。
  if (prefix)
    *prefix = string(in.data(), prefix_len);
  if (key)
    // 余下全部字节都属于裸键，包括后续的零字节。
    *key = string(separator+1, in.size()-prefix_len-1);
  return 0;
}

// TODO: deduplicate the code, preferrably by removing the string variant
// 返回借用原切片的前缀和键视图，底层游标移动前须用完。
int RocksDBStore::split_key(rocksdb::Slice in, string_view *prefix, string_view *key)
{
  size_t prefix_len = 0;

  // Find separator inside Slice
  char* separator = (char*) memchr(in.data(), 0, in.size());
  // 无分隔符时返回参数错误，不生成任何视图。
  if (separator == nullptr)
     return -EINVAL;
  prefix_len = size_t(separator - in.data());
  if (prefix_len >= in.size())
    return -EINVAL;

  // Fetch prefix and/or key directly from Slice
  // 按需返回分隔符之前的前缀。
  if (prefix)
    *prefix = string_view(in.data(), prefix_len);
  if (key)
    // 跳过一个分隔字节，余下长度按原切片计算。
    *key = string_view(separator + 1, in.size() - prefix_len - 1);
  return 0;
}

// 为已打开的数据库创建带版本信息的备份，返回本次尝试结果。
KeyValueDB::BackupStats RocksDBStore::backup(const std::string &path)
{
  ldout(cct, 20) << __func__ << " start backup action" << dendl;
  // 与同实例的备份清理互斥，避免创建过程中共享文件被并发清理。
  std::lock_guard backup_locker{backup_lock};
  // stamp timestamp up front so every return path (including early Open
  // failures) carries a real time the scheduler can gate retries on.
  KeyValueDB::BackupStats rv;
  // 打开备份引擎前就记录时间，使早退也能参与调度限流。
  rv.timestamp = ceph_clock_now();

  rocksdb::BackupEngine* engine_ptr = nullptr;
  rocksdb::BackupEngineOptions engine_options = rocksdb::BackupEngineOptions(path);
  // BackupEngineOptions must be stable across opens to the same directory,
  // and share_files_with_checksum=false is deprecated by rocksdb.
  // 用校验信息识别可共享的表文件，减少重复复制。
  engine_options.share_table_files = true;
  engine_options.share_files_with_checksum = true;
  // 请求同步备份文件，独立于普通事务的 WAL 开关。
  engine_options.sync = true;

  // 备份引擎使用默认文件环境，目标由调用方指定。
  rocksdb::Status s = rocksdb::BackupEngine::Open(
    engine_options,
    rocksdb::Env::Default(),
    &engine_ptr);
  // 接管引擎指针，后续任一返回路径都释放它。
  std::unique_ptr<rocksdb::BackupEngine> backup_engine{engine_ptr};

  // 状态失败或没有引擎时返回带错误信息的结果。
  if (!backup_engine || !s.ok()) {
    ldout(cct, 0) << __func__ << " can't create backup_engine: " << s.ToString() << dendl;
    rv.msg = s.ToString();
    rv.error = true;
    return rv;
  }

  // we remove corrupted backups first to not link to broken ones
  // 建立共享引用前先尝试删除损坏备份，此次不收集清理统计。
  remove_corrupted_backups(backup_engine.get(), nullptr);

  rocksdb::BackupID new_backup;
  rocksdb::BackupInfo new_backup_info;
  rocksdb::CreateBackupOptions new_backup_options = rocksdb::CreateBackupOptions();
  // 请求备份前先刷写数据库，纳入尚在内存表中的数据。
  new_backup_options.flush_before_backup = true;

  std::string app_metadata = std::string("ceph_version=") + ceph_version_to_str();
  // 写入 Ceph 版本并取回新编号，供后续精确查询。
  s = backup_engine->CreateNewBackupWithMetadata(new_backup_options, db, app_metadata, &new_backup);

  // 用创建操作结束时间更新调度依据。
  rv.timestamp = ceph_clock_now();
  rv.msg = s.ToString();

  // 创建失败时再清理一次可能遗留的损坏备份。
  if (!s.ok()) {
    ldout(cct, 0) << __func__ << " can't create backup: " << s.ToString() << dendl;
    rv.error = true;
    remove_corrupted_backups(backup_engine.get(), nullptr);
    return rv;
  } else {
    ldout(cct, 10) << __func__ << " created backup successfully: " << s.ToString() << dendl;
    rv.msg = s.ToString();
  }
  // 按新编号读取实际备份大小和文件数。
  s = backup_engine->GetBackupInfo(new_backup, &new_backup_info);
  // 信息读取失败也报告错误，此时备份可能已经创建。
  if (!s.ok()) {
    ldout(cct, 0) << __func__ << " can't get backup info: " << s.ToString() << dendl;
    rv.error = true;
    rv.msg = s.ToString();
    return rv;
  }
  // 仅在元数据读取成功后填入编号、字节数和文件数。
  rv.id = new_backup_info.backup_id;
  rv.size = new_backup_info.size;
  rv.number_files = new_backup_info.number_files;

  return rv;
}

namespace {
// stderr logger for the backup engine's info_log
class StderrLogger : public rocksdb::Logger {
public:
  explicit StderrLogger(
    rocksdb::InfoLogLevel log_level = rocksdb::InfoLogLevel::INFO_LEVEL)
    : rocksdb::Logger(log_level) {}
  // keep the Logv(InfoLogLevel, ...) overload visible
  using rocksdb::Logger::Logv;
  void Logv(const char* format, va_list ap) override {
    // rocksdb::Logger requires that nothing propagate out of here, as RocksDB
    // is not exception-safe, so format into a fixed buffer instead of
    // allocating, at the price of truncating a very long message. Prefix each
    // line with the time and thread id, and emit it with a single fprintf(),
    // so that lines from different threads do not interleave.
    timeval now;
    gettimeofday(&now, nullptr);
    struct tm t;
    localtime_r(&now.tv_sec, &t);

    char buf[1024];
    int prefix_len = snprintf(
      buf, sizeof(buf), "%04d/%02d/%02d-%02d:%02d:%02d.%06d %llx ",
      t.tm_year + 1900, t.tm_mon + 1, t.tm_mday,
      t.tm_hour, t.tm_min, t.tm_sec, static_cast<int>(now.tv_usec),
      static_cast<unsigned long long>(
        rocksdb::Env::Default()->GetThreadID()));
    if (prefix_len < 0) {
      prefix_len = 0;
      buf[0] = '\0';
    }
    if (static_cast<size_t>(prefix_len) < sizeof(buf)) {
      vsnprintf(buf + prefix_len, sizeof(buf) - prefix_len, format, ap);
    }
    fprintf(stderr, "%s\n", buf);
  }
};
}

// 在目标库关闭时从指定备份目录恢复数据和日志。
bool RocksDBStore::restore_backup(CephContext *cct, const std::string &path,
                                  const std::string &backup_location,
                                  const std::optional<uint32_t> &version)
{
  rocksdb::BackupEngineReadOnly* engine_ptr = nullptr;
  StderrLogger logger;
  rocksdb::BackupEngineOptions engine_options = rocksdb::BackupEngineOptions(backup_location);
  engine_options.info_log = &logger;

  // 只读打开备份源，恢复仍会写入目标目录。
  rocksdb::Status s = rocksdb::BackupEngineReadOnly::Open(
    rocksdb::Env::Default(),
    engine_options,
    &engine_ptr);
  std::unique_ptr<rocksdb::BackupEngineReadOnly> backup_engine{engine_ptr};
  const rocksdb::RestoreOptions options = rocksdb::RestoreOptions();
  // 无法打开备份源时不发起恢复。
  if (!s.ok()) {
    derr << __func__ << " can't open backup folder: " << s.ToString() << dendl;
    return false;
  }
  // 未给编号时选择最近的有效备份，数据库与日志使用同一路径。
  if (!version) {
    derr << __func__ << " restore last valid backup" << dendl;
    s = backup_engine->RestoreDBFromLatestBackup(options, path, path);
  } else {
    // 指定编号时精确恢复该版本，不自动改选最新备份。
    s = backup_engine->RestoreDBFromBackup(
        options, static_cast<rocksdb::BackupID>(*version), path, path);
  }
  if (!s.ok()) {
    derr << "Error when restoring backup: " << s.ToString() << dendl;
  }
  // 直接返回恢复状态，由调用方决定能否重新打开目标库。
  return s.ok();
}

namespace {

// 以时间倒序选保留项，同秒创建时让较大编号优先。
bool compare_backupinfo_by_timestamp(const rocksdb::BackupInfo& a, const rocksdb::BackupInfo& b)
{
  // newest first; tie-break on backup_id so cleanup never keeps an older entry
  // in preference to a newer one with the same second-resolution timestamp.
  return std::tie(a.timestamp, a.backup_id) > std::tie(b.timestamp, b.backup_id);
}

// 每个保留时间段至多选中一个备份。
struct TimeBucket {
  // 起始时刻包含在本段中。
  utime_t start;
  // 结束时刻属于下一段。
  utime_t end;
  // 零表示尚未选中备份。
  rocksdb::BackupID backup_id;

  // 新时间段从空候选开始，首个匹配项即为最新项。
  TimeBucket(utime_t start, utime_t end) :
              start(start), end(end), backup_id(0) {}
};

} // namespace

// 逐个移除引擎报告的损坏备份，允许调用方省略统计输出。
void RocksDBStore::remove_corrupted_backups(rocksdb::BackupEngine *backup_engine, KeyValueDB::BackupCleanupStats *rv) {
  std::vector<rocksdb::BackupID> corrupt_backup_ids;
  // 只枚举引擎已识别为损坏的编号。
  backup_engine->GetCorruptedBackups(&corrupt_backup_ids);
  // 各编号独立删除，一项失败仍继续处理其余项。
  for (rocksdb::BackupID backup_id : corrupt_backup_ids) {
    ldout(cct, 1) << __func__ << " delete corrupted backup: " << backup_id << dendl;
    rocksdb::Status s = backup_engine->DeleteBackup(backup_id);
    if (!s.ok()) {
      lderr(cct) << __func__ << " failed to delete corrupted backup "
                 << backup_id << ": " << s.ToString() << dendl;
      // 清理任务接收部分失败标志，备份前的调用只记录日志。
      if (rv) {
        rv->error = true;
      }
      continue;
    }
    // 仅成功删除才累计损坏备份数。
    if (rv) {
      rv->corrupted++;
    }
  }
}

// 合并最近若干份、每小时和每天的保留集合，再清理其余备份。
KeyValueDB::BackupCleanupStats RocksDBStore::backup_cleanup(const std::string &path,
                                                            uint64_t keep_last,
                                                            uint64_t keep_hourly,
                                                            uint64_t keep_daily)
{
  ldout(cct, 20) << __func__ << " start backup cleanup" << dendl;
  // 持锁覆盖选取和删除全过程，避免同一实例同时建立新备份。
  std::lock_guard backup_locker{backup_lock};
  // stamp timestamp up front so every return path (including early Open
  // failures and empty result) carries a real time for the retry gate.
  BackupCleanupStats rv;
  // 即使目录不可用也保留本轮清理时间。
  rv.timestamp = ceph_clock_now();

  rocksdb::BackupEngine* engine_ptr = nullptr;
  // 打开可写备份引擎，后续删除由引擎管理共享文件。
  rocksdb::Status s = rocksdb::BackupEngine::Open(
    rocksdb::BackupEngineOptions(path),
    rocksdb::Env::Default(),
    &engine_ptr);
  std::unique_ptr<rocksdb::BackupEngine> backup_engine{engine_ptr};
  // 引擎不可用时带错误返回，不尝试直接删除目录内容。
  if (!backup_engine || !s.ok()) {
    // cleaning backups when folder is not available is minor problem
    ldout(cct, 10) << __func__ << " can't clean backups: " << s.ToString() << dendl;
    rv.error = true;
    return rv;
  }
  // remove corrupted backups first
  std::set<rocksdb::BackupID> keep_backups;

  // 先剔除损坏项，同时记录删除失败和成功数量。
  remove_corrupted_backups(backup_engine.get(), &rv);
  ldout(cct, 20) << __func__ << " collect garbage" << dendl;

  std::vector<rocksdb::BackupInfo> backup_infos;
  // 获取剩余备份信息作为本轮保留策略的输入。
  backup_engine->GetBackupInfo(&backup_infos);

  // 空列表无需排序，也没有可强制保留的最新项。
  if (backup_infos.empty()) {
    ldout(cct, 15) << __func__ << " no backup infos" << dendl;
    return rv;
  }
  // sort all backups with newest backup first
  // 最新项排在前面，时间段内只需取首次匹配。
  std::stable_sort(backup_infos.begin(), backup_infos.end(), compare_backupinfo_by_timestamp);
  // always retain the newest backup, regardless of retention settings, so
  // cleanup can never leave zero backups for a subsequent failed backup.
  // 即使所有保留参数为零也保留最新一份。
  keep_backups.insert(backup_infos.front().backup_id);
  utime_t now = ceph_clock_now();

  std::vector<TimeBucket> buckets;
  // half-open intervals [start, end) so adjacent buckets meet without gaps
  utime_t start = now.round_to_hour();
  // 从当前整点开始向前建立每段三千六百秒的窗口。
  for (uint64_t i = 0; i < keep_hourly; i++) {
    buckets.push_back(TimeBucket(start, start + utime_t(3600, 0)));
    start -= 3600.0;
  }
  start = now.round_to_day();
  // 日窗口从当天起点回推，可与小时窗口重叠。
  for (uint64_t i = 0; i < keep_daily; i++) {
    buckets.push_back(TimeBucket(start, start + utime_t(86400, 0)));
    start -= 86400.0;
  }

  size_t i = 0;
  // 按新到旧依次判断每份备份可满足哪些保留规则。
  for (const rocksdb::BackupInfo& bi : backup_infos) {
    // 前若干份直接保留，仍可同时占据时间窗口。
    if (i++ < keep_last) {
      keep_backups.insert(bi.backup_id);
    }
    utime_t ts = utime_t(bi.timestamp, 0);
    // 逐个检查所有窗口，同一份备份可同时满足小时和日策略。
    for (TimeBucket& bucket : buckets) {
      if (ts >= bucket.start && ts < bucket.end) {
        // 首次命中后不再用较旧备份替换。
        if (bucket.backup_id == 0) {
          bucket.backup_id = bi.backup_id;
        }
      }
    }
  }
  // push the winners into the list
  // 只汇入非空窗口，用编号集合消除重叠规则的重复计数。
  for (const TimeBucket& bucket : buckets) {
    if (bucket.backup_id) {
      keep_backups.insert(bucket.backup_id);
    }
  }

  rv.kept = keep_backups.size();

  // 再遍历一次，只有不属于任何保留规则的项才执行删除。
  for (const rocksdb::BackupInfo& bi : backup_infos) {
    if (keep_backups.count(bi.backup_id)) {
      // payload-sum across kept backups (does not account for file sharing,
      // so it overstates the on-disk footprint).
      // 按备份逻辑字节数累加，跨备份共享的表文件可能重复计算。
      rv.size += bi.size;
      continue;
    }
    ldout(cct, 10) << __func__ << " delete old backup: " << bi.backup_id << dendl;
    rocksdb::Status s = backup_engine->DeleteBackup(bi.backup_id);
    // 删除失败标记部分错误，继续尝试后续过期项。
    if (!s.ok()) {
      lderr(cct) << __func__ << " failed to delete backup " << bi.backup_id
                 << ": " << s.ToString() << dendl;
      rv.error = true;
      continue;
    }
    // 只累计成功删除的逻辑大小，实际释放空间还取决于共享引用。
    rv.freed += bi.size;
    rv.deleted++;
  }
  rv.timestamp = ceph_clock_now();
  return rv;
}

// 从只读备份引擎获取可供恢复选择的版本列表。
std::optional<std::vector<KeyValueDB::BackupStats>>
RocksDBStore::list_backups(CephContext *cct, const std::string &backup_location) {
  rocksdb::BackupEngineReadOnly* engine_ptr = nullptr;
  // 使用默认环境读取指定目录，无须打开在线数据库。
  rocksdb::Status s = rocksdb::BackupEngineReadOnly::Open(
    rocksdb::BackupEngineOptions(backup_location),
    rocksdb::Env::Default(),
    &engine_ptr);
  std::unique_ptr<rocksdb::BackupEngineReadOnly> backup_engine{engine_ptr};

  // 无法访问目录时返回空可选值，以区别于成功读取到空列表。
  if (!backup_engine || !s.ok()) {
    lderr(cct) << __func__ << " can't open backup location " << backup_location
               << ": " << s.ToString() << dendl;
    return std::nullopt;
  }

  std::vector<rocksdb::BackupInfo> backup_infos;
  backup_engine->GetBackupInfo(&backup_infos);
  // 沿用保留策略的时间和编号倒序，最新候选排在首位。
  std::stable_sort(backup_infos.begin(), backup_infos.end(), compare_backupinfo_by_timestamp);
  std::vector<KeyValueDB::BackupStats> rv;
  // 逐个转换备份编号、秒级时间戳、逻辑字节数和文件数。
  for (const rocksdb::BackupInfo& bi : backup_infos) {
    KeyValueDB::BackupStats br;
    br.id = bi.backup_id;
    br.timestamp = utime_t(bi.timestamp, 0);
    br.size = bi.size;
    br.number_files = bi.number_files;
    rv.push_back(br);
  }
  return rv;
}


// 对默认列族和每个物理分片分别请求全范围压实。
void RocksDBStore::compact()
{
  dout(2) << __func__ << " starting" << dendl;
  logger->inc(l_rocksdb_compact);
  rocksdb::CompactRangeOptions options;
  // 两个空指针表示不限键范围，此处不向调用方传递压实状态。
  db->CompactRange(options, default_cf, nullptr, nullptr);
  // 每个逻辑前缀可能有多个独立的表文件集合。
  for (auto cf : cf_handles) {
    for (auto shard_cf : cf.second.handles) {
      // BlueFS 在最后一个文件链接删除后等日志同步，再直接归还区间或交给异步 discard 回调。
      db->CompactRange(
	options,
	shard_cf,
	nullptr, nullptr);
    }
  }
  dout(2) << __func__ << " completed" << dendl;
}

// 后台线程串行消费压实请求，停止标志优先于剩余任务。
void RocksDBStore::compact_thread_entry()
{
  // 与入队和关闭共用队列锁，等待返回后也在锁内复查状态。
  std::unique_lock l{compact_queue_lock};
  dout(10) << __func__ << " enter" << dendl;
  // 关闭时允许尚未取出的请求留在队列中。
  while (!compact_queue_stop) {
    // 队列非空时先在锁内复制并移除队首，后续合并只作用于待处理范围。
    if (!compact_queue.empty()) {
      auto range = compact_queue.front();
      compact_queue.pop_front();
      logger->set(l_rocksdb_compact_queue_len, compact_queue.size());
      // 压实可能耗时，解锁后允许新请求入队或关闭线程发出停止信号。
      l.unlock();
      logger->inc(l_rocksdb_compact_running);
      auto start = ceph_clock_now();
      // 双空字符串是全库压实的队列标记。
      if (range.first.empty() && range.second.empty()) {
        compact();
      } else {
        // 普通请求按保存的物理键边界压实。
        compact_range(range.first, range.second);
      }
      auto lat = ceph_clock_now() - start;
      logger->dec(l_rocksdb_compact_running);
      // 两条压实路径都忽略底层状态，这里只统计调用已返回，失败也不会重新入队。
      logger->inc(l_rocksdb_compact_completed);
      logger->tset(l_rocksdb_compact_lasted, lat);
      // 完成本轮后重新加锁，先检查停止标志再取下一项。
      l.lock();
      continue;
    }
    dout(10) << __func__ << " waiting" << dendl;
    // 等待时释放锁，唤醒后由外层循环重新判断队列是否有任务。
    compact_queue_cond.wait(l);
  }
  dout(10) << __func__ << " exit" << dendl;
}

// 在待处理队列中查重并尝试合并范围，返回时不保证压实已执行。
void RocksDBStore::compact_range_async(const string& start, const string& end)
{
  // 同一把锁覆盖查重、改队列和按需启动线程，防止重复启动。
  std::lock_guard l(compact_queue_lock);

  // try to merge adjacent ranges.  this is O(n), but the queue should
  // be short.  note that we do not cover all overlap cases and merge
  // opportunities here, but we capture the ones we currently need.
  list< pair<string,string> >::iterator p = compact_queue.begin();
  // 逐项检查，合并首个符合条件的范围后停止查找。
  while (p != compact_queue.end()) {
    // 完全相同的请求已在等待，直接返回。
    if (p->first == start && p->second == end) {
      // dup; no-op
      return;
    }
    // 新区间覆盖旧起点时，取新区间起点和较大的终点。
    if (start <= p->first && p->first <= end) {
      // new region crosses start of existing range
      // select right bound that is bigger
      compact_queue.push_back(make_pair(start, end > p->second ? end : p->second));
      // 并集已追加到队尾，删除旧项后原迭代器失效。
      compact_queue.erase(p);
      logger->inc(l_rocksdb_compact_queue_merge);
      break;
    }
    // 仅覆盖旧终点时，保留旧起点并延长右边界。
    if (start <= p->second && p->second <= end) {
      // new region crosses end of existing range
      //p->first < p->second and p->second <= end, so p->first <= end.
      //But we break if previous condition, so start > p->first.
      compact_queue.push_back(make_pair(p->first, end));
      // 本轮只替换这一项，其他重叠项不再检查。
      compact_queue.erase(p);
      logger->inc(l_rocksdb_compact_queue_merge);
      break;
    }
    ++p;
  }
  // 未合并时遍历至尾才需追加，两条合并路径都已擦除 p，继续比较失效迭代器有风险。
  if (p == compact_queue.end()) {
    // no merge, new entry.
    compact_queue.push_back(make_pair(start, end));
    logger->set(l_rocksdb_compact_queue_len, compact_queue.size());
  }
  // 唤醒可能正在空队列上等待的后台线程。
  compact_queue_cond.notify_all();
  // 首次入队按需创建工作线程，已有线程会自行取队。
  if (!compact_thread.is_started()) {
    compact_thread.create("rstore_compact");
  }
}
bool RocksDBStore::check_omap_dir(string &omap_dir)
{
  rocksdb::Options options;
  options.create_if_missing = true;
  rocksdb::DB *db;
  rocksdb::Status status = rocksdb::DB::Open(options, omap_dir, &db);
  delete db;
  db = nullptr;
  return status.ok();
}

// 先按原始边界压实默认列族，再尝试映射到专用列族的裸键范围。
void RocksDBStore::compact_range(const string& start, const string& end)
{
  rocksdb::CompactRangeOptions options;
  rocksdb::Slice cstart(start);
  rocksdb::Slice cend(end);
  string prefix_start, key_start;
  string prefix_end, key_end;
  // 四个高值字节用作近似上界，不能代表任意长度键的最大值。
  string key_highest = "\xff\xff\xff\xff"; //cheating
  string key_lowest = "";

  // 同一逻辑前缀的各分片分别接收相同裸键边界。
  auto compact_range = [&] (const decltype(cf_handles)::iterator column_it,
			    const std::string& start,
			    const std::string& end) {
    rocksdb::Slice cstart(start);
    rocksdb::Slice cend(end);
    // 哈希分片不按键序分区，因此逐片请求压实。
    for (const auto& shard_it : column_it->second.handles) {
      db->CompactRange(options, shard_it, &cstart, &cend);
    }
  };
  // 默认列族直接使用调用方传入的完整边界。
  db->CompactRange(options, default_cf, &cstart, &cend);
  // 拆分依赖零分隔符，失败时这里未检查返回值，输出仍可能为空。
  split_key(cstart, &prefix_start, &key_start);
  split_key(cend, &prefix_end, &key_end);
  // 两端同前缀时只查询该前缀对应的分片组。
  if (prefix_start == prefix_end) {
    const auto& column = cf_handles.find(prefix_start);
    // 未配置专用列族时默认列族调用已覆盖此路径。
    if (column != cf_handles.end()) {
      compact_range(column, key_start, key_end);
    }
  } else {
    auto column = cf_handles.find(prefix_start);
    // 跨前缀时先尝试压实起始组从起点到近似上界的部分。
    if (column != cf_handles.end()) {
      compact_range(column, key_start, key_highest);
      ++column;
    }
    const auto& column_end = cf_handles.find(prefix_end);
    // 此处沿无序映射的迭代顺序前进，不能由前缀字典序保证终点可达。
    while (column != column_end) {
      compact_range(column, key_lowest, key_highest);
      column++;
    }
    // 若停在实际列族上，再压实终止组的前半段。
    if (column != cf_handles.end()) {
      compact_range(column, key_lowest, key_end);
    }
  }
}

// 释放构造时取得的底层游标及其固定的读取资源。
RocksDBStore::RocksDBWholeSpaceIteratorImpl::~RocksDBWholeSpaceIteratorImpl()
{
  delete dbiter;
}
// 定位物理列族首键，空列族可返回成功但游标无效。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::seek_to_first()
{
  dbiter->SeekToFirst();
  // 输入输出错误触发断言，其余异常状态折为负一。
  ceph_assert(!dbiter->status().IsIOError());
  return dbiter->status().ok() ? 0 : -1;
}
// 按前缀字节寻找首个不小于它的物理键。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::seek_to_first(const string &prefix)
{
  rocksdb::Slice slice_prefix(prefix);
  // 可能落在后续前缀，使用前还需检查归属。
  dbiter->Seek(slice_prefix);
  ceph_assert(!dbiter->status().IsIOError());
  return dbiter->status().ok() ? 0 : -1;
}
// 直接定位当前物理列族末尾并检查读取状态。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::seek_to_last()
{
  dbiter->SeekToLast();
  ceph_assert(!dbiter->status().IsIOError());
  return dbiter->status().ok() ? 0 : -1;
}
// 从前缀上界回退一步寻找该前缀最后一个候选键。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::seek_to_last(const string &prefix)
{
  string limit = past_prefix(prefix);
  rocksdb::Slice slice_limit(limit);
  // 先定位到零分隔符键区间之后。
  dbiter->Seek(slice_limit);

  // 若已越过表尾则从全表末键开始。
  if (!dbiter->Valid()) {
    dbiter->SeekToLast();
  } else {
    // 上界有后继时向前退一个位置，结果仍需验证前缀。
    dbiter->Prev();
  }
  return dbiter->status().ok() ? 0 : -1;
}
// 严格上界通过包含式定位后跳过完全相等的键实现。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::upper_bound(const string &prefix, const string &after)
{
  lower_bound(prefix, after);
  // 只有有效游标才允许拆分当前键。
  if (valid()) {
  pair<string,string> key = raw_key();
    // 前缀和裸键都相等才前进，避免跳过后续前缀的同名键。
    if (key.first == prefix && key.second == after)
      next();
  }
  return dbiter->status().ok() ? 0 : -1;
}
// 构造完整物理下界并寻找首个不小于它的条目。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::lower_bound(const string &prefix, const string &to)
{
  string bound = combine_strings(prefix, to);
  rocksdb::Slice slice_bound(bound);
  dbiter->Seek(slice_bound);
  return dbiter->status().ok() ? 0 : -1;
}
// 有效性表示当前可取值，正常越界也会返回假。
bool RocksDBStore::RocksDBWholeSpaceIteratorImpl::valid()
{
  return dbiter->Valid();
}
// 只对有效位置向后移动，输入输出异常触发断言。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::next()
{
  if (valid()) {
    dbiter->Next();
  }
  ceph_assert(!dbiter->status().IsIOError());
  return dbiter->status().ok() ? 0 : -1;
}
// 只对有效位置向前移动，越过首键由有效性反映。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::prev()
{
  if (valid()) {
    dbiter->Prev();
  }
  ceph_assert(!dbiter->status().IsIOError());
  return dbiter->status().ok() ? 0 : -1;
}
// 拆掉默认列族前缀并复制裸键，未检查拆分失败状态。
string RocksDBStore::RocksDBWholeSpaceIteratorImpl::key()
{
  string out_key;
  split_key(dbiter->key(), nullptr, &out_key);
  return out_key;
}
// 借用物理键中分隔符之后的内容，游标移动后须重新获取。
string_view RocksDBStore::RocksDBWholeSpaceIteratorImpl::key_as_sv()
{
  string_view out_key;
  split_key(dbiter->key(), nullptr, &out_key);
  return out_key;
}
// 复制逻辑前缀和裸键，供跨列族归并比较。
pair<string,string> RocksDBStore::RocksDBWholeSpaceIteratorImpl::raw_key()
{
  string prefix, key;
  split_key(dbiter->key(), &prefix, &key);
  return make_pair(prefix, key);
}
// 返回指向同一物理键的两个视图，避免复制。
pair<string_view,string_view> RocksDBStore::RocksDBWholeSpaceIteratorImpl::raw_key_as_sv()
{
  string_view prefix, key;
  split_key(dbiter->key(), &prefix, &key);
  return make_pair(prefix, key);
}

// 直接在物理键上检验完整逻辑前缀。
bool RocksDBStore::RocksDBWholeSpaceIteratorImpl::raw_key_is_prefixed(const string &prefix) {
  // Look for "prefix\0" right in rocksb::Slice
  rocksdb::Slice key = dbiter->key();
  // 先验证有空间存放零分隔符，再比较前缀字节。
  if ((key.size() > prefix.length()) && (key[prefix.length()] == '\0')) {
    return memcmp(key.data(), prefix.c_str(), prefix.length()) == 0;
  } else {
    return false;
  }
}

// 复制当前值，使结果能跨游标移动保存。
bufferlist RocksDBStore::RocksDBWholeSpaceIteratorImpl::value()
{
  return to_bufferlist(dbiter->value());
}

// 这里计入物理键中的前缀和分隔符。
size_t RocksDBStore::RocksDBWholeSpaceIteratorImpl::key_size()
{
  return dbiter->key().size();
}

// 直接读取值的字节长度，避免为计量复制内容。
size_t RocksDBStore::RocksDBWholeSpaceIteratorImpl::value_size()
{
  return dbiter->value().size();
}

// 将值复制到单个独立缓冲区。
bufferptr RocksDBStore::RocksDBWholeSpaceIteratorImpl::value_as_ptr()
{
  rocksdb::Slice val = dbiter->value();
  return bufferptr(val.data(), val.size());
}

// 只借用当前值，不能把视图留到下一次定位之后。
std::string_view RocksDBStore::RocksDBWholeSpaceIteratorImpl::value_as_sv()
{
  rocksdb::Slice val = dbiter->value();
  return std::string_view{val.data(), val.size()};
}

// 正常耗尽也可返回零，读取错误才返回负一。
int RocksDBStore::RocksDBWholeSpaceIteratorImpl::status()
{
  return dbiter->status().ok() ? 0 : -1;
}

// 在前缀后追加数值一，使边界大于同前缀加零分隔符的所有键。
string RocksDBStore::past_prefix(const string &prefix)
{
  string limit = prefix;
  limit.push_back(1);
  return limit;
}

// 单个专用列族直接迭代裸键，另存逻辑前缀供上层还原键对。
class CFIteratorImpl : public KeyValueDB::IteratorImpl {
protected:
  // 前缀来自创建游标的调用方，不从物理键解析。
  string prefix;
  // 独占底层游标，析构时负责删除。
  rocksdb::Iterator *dbiter;
  // 持有边界字符串，使传给读取选项的切片始终有存储支撑。
  const KeyValueDB::IteratorBounds bounds;
  // 下界切片指向成员中的起点，包含该键。
  const rocksdb::Slice iterate_lower_bound;
  // 上界切片指向成员中的终点，排除该键。
  const rocksdb::Slice iterate_upper_bound;
public:
  // 先接管边界再生成切片，避免引用即将销毁的参数。
  explicit CFIteratorImpl(const RocksDBStore* db,
                          const std::string& p,
                          rocksdb::ColumnFamilyHandle* cf,
                          KeyValueDB::IteratorBounds bounds_)
    : prefix(p), bounds(std::move(bounds_)),
      iterate_lower_bound(make_slice(bounds.lower_bound)),
      iterate_upper_bound(make_slice(bounds.upper_bound))
      {
      auto options = rocksdb::ReadOptions();
      // 只有开启边界配置时才把范围传给 RocksDB。
      if (db->cct->_conf->osd_rocksdb_iterator_bounds_enabled) {
        // 缺少下界时不设置指针，区别于显式空键。
        if (bounds.lower_bound) {
          options.iterate_lower_bound = &iterate_lower_bound;
        }
        // 缺少上界表示允许一直遍历到表尾。
        if (bounds.upper_bound) {
          options.iterate_upper_bound = &iterate_upper_bound;
        }
      }
      // 读取选项是局部对象，其引用的边界保存在游标成员中。
      dbiter = db->db->NewIterator(options, cf);
  }
  // 在边界成员销毁前释放依赖它们的游标。
  ~CFIteratorImpl() {
    delete dbiter;
  }

  // 定位当前列族可见范围的首键，是否有数据另查有效性。
  int seek_to_first() override {
    dbiter->SeekToFirst();
    return dbiter->status().ok() ? 0 : -1;
  }
  // 定位可见范围末键，空范围也可能正常返回。
  int seek_to_last() override {
    dbiter->SeekToLast();
    return dbiter->status().ok() ? 0 : -1;
  }
  // 从包含式下界出发，仅在精确命中时越过该键。
  int upper_bound(const string &after) override {
    lower_bound(after);
    if (valid() && (key() == after)) {
      next();
    }
    return dbiter->status().ok() ? 0 : -1;
  }
  // 在裸键空间寻找第一个不小于目标的键。
  int lower_bound(const string &to) override {
    rocksdb::Slice slice_bound(to);
    dbiter->Seek(slice_bound);
    return dbiter->status().ok() ? 0 : -1;
  }
  // 有效时前进一步，正常到尾和读取失败通过状态区分。
  int next() override {
    if (valid()) {
      dbiter->Next();
    }
    return dbiter->status().ok() ? 0 : -1;
  }
  // 仅在当前位置可读时后退，避免对无效游标调用底层接口。
  int prev() override {
    if (valid()) {
      dbiter->Prev();
    }
    return dbiter->status().ok() ? 0 : -1;
  }
  // 直接使用物理游标有效性，无额外前缀过滤。
  bool valid() override {
    return dbiter->Valid();
  }
  // 返回裸键副本，供调用方长期保存。
  string key() override {
    return dbiter->key().ToString();
  }
  // 借用当前位置的键字节，移动后可能失效。
  string_view key_as_sv() override {
    return dbiter->key().ToStringView();
  }
  // 将保存的逻辑前缀与裸键副本组成完整键对。
  std::pair<std::string, std::string> raw_key() override {
    return make_pair(prefix, key());
  }
  // 裸键视图借用游标，前缀视图却指向 make_pair 复制的临时字符串，返回后悬空。
  std::pair<std::string_view, std::string_view> raw_key_as_sv() override {
    return make_pair(prefix, dbiter->key().ToStringView());
  }
  // 把当前值复制为可独立传递的缓冲链。
  bufferlist value() override {
    return to_bufferlist(dbiter->value());
  }
  // 需要单段存储时复制整个值切片。
  bufferptr value_as_ptr() override {
    rocksdb::Slice val = dbiter->value();
    return bufferptr(val.data(), val.size());
  }
  // 只借用当前值的地址和长度。
  std::string_view value_as_sv() override {
    rocksdb::Slice val = dbiter->value();
    return std::string_view{val.data(), val.size()};
  }
  // 正常到达边界时游标无效但状态仍可成功。
  int status() override {
    return dbiter->status().ok() ? 0 : -1;
  }
};


//merge column iterators and rest iterator
// 将默认列族的复合键流与按前缀排序的专用列族流归并。
class WholeMergeIteratorImpl : public KeyValueDB::WholeSpaceIteratorImpl {
private:
  // 借用存储对象来构造各路游标。
  RocksDBStore* db;
  // 默认流覆盖没有专用列族的逻辑前缀。
  KeyValueDB::WholeSpaceIterator main;
  // 按逻辑前缀有序保存游标，每个游标内部可能还需归并多个分片。
  std::map<std::string, KeyValueDB::Iterator> shards;
  // 指向专用流当前前缀，尾迭代器表示没有候选。
  std::map<std::string, KeyValueDB::Iterator>::iterator current_shard;
  // 记录下一次读键和值应访问哪一路，首次定位时赋值。
  enum {on_main, on_shard} smaller;

public:
  // 创建两路视图，具体位置由后续定位操作决定。
  WholeMergeIteratorImpl(RocksDBStore* db)
    : db(db)
    , main(db->get_default_cf_iterator())
  {
    // 每个专用前缀只创建一个逻辑游标，隐藏物理分片数。
    for (auto& e : db->cf_handles) {
      shards.emplace(e.first, db->get_iterator(e.first));
    }
  }

  // returns true if value in main is smaller then in shards
  // invalid is larger then actual value
  // 比较两路当前候选，正向扫描优先输出较小的逻辑键。
  bool is_main_smaller() {
    if (main->valid()) {
      // 两路都有值时先比较前缀，再比较同前缀下的裸键。
      if (current_shard != shards.end() && current_shard->second->valid()) {
	auto main_rk = main->raw_key();
	auto shards_rk = current_shard->second->raw_key();
	if (main_rk.first < shards_rk.first)
	  return true;
	if (main_rk.first > shards_rk.first)
	  return false;
	// 裸键相等时严格小于为假，选择专用流。
	return main_rk.second < shards_rk.second;
      } else {
	// 专用流无候选时保留有效的默认流。
	return true;
      }
    } else {
      // 默认流耗尽后只要还有专用前缀就转向该流。
      if (current_shard != shards.end()) {
	return false;
      } else {
	//this means that neither is valid
	//we select main to be smaller, so valid() will signal properly
	// 两路都到尾时选默认流，让有效性查询安全返回假。
	return true;
      }
    }
  }

  // 分别寻找默认流和首个非空专用前缀的首键。
  int seek_to_first() override {
    int r0 = main->seek_to_first();
    int r1 = 0;
    // find first shard that has some data
    current_shard = shards.begin();
    // 跳过空前缀，遇到定位错误立即停止。
    while (current_shard != shards.end()) {
      r1 = current_shard->second->seek_to_first();
      if (r1 != 0 || current_shard->second->valid()) {
	//this is the first shard that will yield some keys
	break;
      }
      ++current_shard;
    }
    // 保存较小候选，任一路定位失败均返回负一。
    smaller = is_main_smaller() ? on_main : on_shard;
    return r0 == 0 && r1 == 0 ? 0 : -1;
  }

  // 从指定前缀起寻找全局首个候选，允许落到后续前缀。
  int seek_to_first(const std::string &prefix) override {
    int r0 = main->seek_to_first(prefix);
    int r1 = 0;
    // find first shard that has some data
    // 有序表跳过所有早于目标的专用前缀。
    current_shard = shards.lower_bound(prefix);
    // 从首个可能命中的前缀起逐个寻找非空游标。
    while (current_shard != shards.end()) {
      r1 = current_shard->second->seek_to_first();
      if (r1 != 0 || current_shard->second->valid()) {
	//this is the first shard that will yield some keys
	break;
      }
      ++current_shard;
    }
    // 比较两路候选后再公布当前位置。
    smaller = is_main_smaller() ? on_main : on_shard;
    return r0 == 0 && r1 == 0 ? 0 : -1;
  };

  // 找到全局末键，并把另一条流移到该键之后。
  int seek_to_last() override {
    int r0 = main->seek_to_last();
    int r1 = 0;
    // 从最大的专用前缀向前找末键。
    r1 = shards_seek_to_last();
    //if we have 2 candidates, we need to select
    // 默认流有值时还要判断是否存在更大的专用键。
    if (main->valid()) {
      if (shards_valid()) {
	// 保留较大者，把较小者推进到末尾之外。
	if (is_main_smaller()) {
	  smaller = on_shard;
	  main->next();
	} else {
	  smaller = on_main;
	  shards_next();
	}
      } else {
	// 专用流为空时直接使用默认末键。
	smaller = on_main;
      }
    } else {
      // 默认流无值时优先选有效的专用流，两路皆空则选默认流。
      if (shards_valid()) {
	smaller = on_shard;
      } else {
	smaller = on_main;
      }
    }
    return r0 == 0 && r1 == 0 ? 0 : -1;
  }

  // 按前缀寻找末键候选，再调整两路的相对位置。
  int seek_to_last(const std::string &prefix) override {
    int r0 = main->seek_to_last(prefix);
    int r1 = 0;
    // find last shard that has some data
    bool found = false;
    // 此定位可能得到尾迭代器，后续循环只与起点比较，未先排除尾位置。
    current_shard = shards.lower_bound(prefix);
    // 循环体未移动前缀位置，当前列族为空时会再次尝试同一列族。
    while (current_shard != shards.begin()) {
      r1 = current_shard->second->seek_to_last();
      // 定位失败时退出，保留错误码交给调用方。
      if (r1 != 0)
	break;
      // 只有游标有效才记为已找到专用候选。
      if (current_shard->second->valid()) {
	found = true;
	break;
      }
    }
    //if we have 2 candidates, we need to select
    // 两路同时有效时先推进较小的一路。
    if (main->valid() && found) {
      if (is_main_smaller()) {
	main->next();
      } else {
	shards_next();
      }
    }
    // 未找到专用候选就将其标为耗尽。
    if (!found) {
      //set shards state that properly represents eof
      current_shard = shards.end();
    }
    // 重新比较调整后的两路，记录读值来源。
    smaller = is_main_smaller() ? on_main : on_shard;
    return r0 == 0 && r1 == 0 ? 0 : -1;
  }

  // 分别定位严格大于目标键的候选，再合并两路结果。
  int upper_bound(const std::string &prefix, const std::string &after) override {
    int r0 = main->upper_bound(prefix, after);
    int r1 = 0;
    // 默认流出错时不再定位专用流。
    if (r0 != 0)
      return r0;
    // 先跳过前缀严格小于目标的专用列族。
    current_shard = shards.lower_bound(prefix);
    if (current_shard != shards.end()) {
      bool located = false;
      // 仅在前缀相同时按裸键做严格上界查找。
      if (current_shard->first == prefix) {
	r1 = current_shard->second->upper_bound(after);
	// 专用列族定位失败直接返回该错误。
	if (r1 != 0)
	  return r1;
        if (current_shard->second->valid()) {
	  located = true;
	}
      }
      // 未命中时从当前前缀重新找首键，可能重新访问刚耗尽的同名前缀。
      if (!located) {
	while (current_shard != shards.end()) {
	  r1 = current_shard->second->seek_to_first();
	  // 逐个跳过空列族，定位出错则停止归并。
	  if (r1 != 0)
	    return r1;
	  if (current_shard->second->valid())
	    break;
	  ++current_shard;
	}
      }
    }
    // 用调整后的两个候选决定当前读取来源。
    smaller = is_main_smaller() ? on_main : on_shard;
    return 0;
  }

  // 在两路分别寻找包含目标键的下界候选。
  int lower_bound(const std::string &prefix, const std::string &to) override {
    int r0 = main->lower_bound(prefix, to);
    int r1 = 0;
    // 默认流失败时无法可靠比较候选。
    if (r0 != 0)
      return r0;
    // 按逻辑前缀选出首个可能包含下界的专用列族。
    current_shard = shards.lower_bound(prefix);
    if (current_shard != shards.end()) {
      bool located = false;
      // 前缀相同才应用裸键下界，后续前缀应从首键开始。
      if (current_shard->first == prefix) {
	r1 = current_shard->second->lower_bound(to);
	// 裸键定位出错时不继续向其他前缀查找。
	if (r1 != 0)
	  return r1;
	if (current_shard->second->valid()) {
	  located = true;
	}
      }
      // 此处也从当前前缀首键重试，未先跳过刚刚越界的同名列族。
      if (!located) {
	while (current_shard != shards.end()) {
	  r1 = current_shard->second->seek_to_first();
	  // 任何一次定位失败都直接向上传递。
	  if (r1 != 0)
	    return r1;
	  if (current_shard->second->valid())
	    break;
	  ++current_shard;
	}
      }
    }
    // 选择两个候选中逻辑键较小的一项。
    smaller = is_main_smaller() ? on_main : on_shard;
    return 0;
  }

  // 只判断当前选中的流，专用流到尾时不能解引用。
  bool valid() override {
    if (smaller == on_main) {
      return main->valid();
    } else {
      if (current_shard == shards.end())
	return false;
      return current_shard->second->valid();
    }
  };

  // 正向移动仅消耗上次输出的候选。
  int next() override {
    int r;
    // 默认流直接前进，专用流还可能需要切换前缀。
    if (smaller == on_main) {
      r = main->next();
    } else {
      r = shards_next();
    }
    // 推进失败直接返回，不重新选择当前流。
    if (r != 0)
      return r;
    // 未消耗的一路仍可能排在新候选之前。
    smaller = is_main_smaller() ? on_main : on_shard;
    return 0;
  }

  // 反向移动需同时探查两路前驱，保留较大者并恢复另一路。
  int prev() override {
    int r;
    bool main_was_valid = false;
    // 有效的默认流退一步，已耗尽的流从末键重新参与。
    if (main->valid()) {
      main_was_valid = true;
      r = main->prev();
    } else {
      r = main->seek_to_last();
    }
    // 默认流回退失败则停止，避免在不完整候选间选择。
    if (r != 0)
      return r;

    bool shards_was_valid = false;
    // 同样记录专用流原先是否有效，以便恢复其位置。
    if (shards_valid()) {
      shards_was_valid = true;
      r = shards_prev();
    } else {
      r = shards_seek_to_last();
    }
    // 专用流跨前缀回退也可能失败。
    if (r != 0)
      return r;

    // 两路都无前驱时正常返回，用无效默认流表示已越过开头。
    if (!main->valid() && !shards_valid()) {
      //end, no previous. set marker so valid() can work
      smaller = on_main;
      return 0;
    }

    //if 1 is valid, select it
    //if 2 are valid select larger and advance the other
    // 默认流有前驱时还要与专用流的候选比较。
    if (main->valid()) {
      if (shards_valid()) {
	// 专用前驱较大时选中它，默认流须恢复到下一候选位置。
	if (is_main_smaller()) {
	  smaller = on_shard;
	  // 原先有效的流按试退结果前进或重新定位首键。
	  if (main_was_valid) {
	    if (main->valid()) {
	      r = main->next();
	    } else {
	      r = main->seek_to_first();
	    }
	  } else {
	    //if we have resurrected main, kill it
	    // 从表尾临时恢复出的默认候选未被选中，再次越过末键。
	    if (main->valid()) {
	      main->next();
	    }
	  }
	} else {
	  smaller = on_main;
	  // 选中默认前驱时对专用流执行对应的位置恢复。
	  if (shards_was_valid) {
	    if (shards_valid()) {
	      r = shards_next();
	    } else {
	      r = shards_seek_to_first();
	    }
	  } else {
	    //if we have resurected shards, kill it
	    // 专用流原先已耗尽，放弃临时候选后将其推进到尾。
	    if (shards_valid()) {
	      shards_next();
	    }
	  }
	}
      } else {
	smaller = on_main;
	// 仅默认流有前驱时把专用流重置到首键供正向遍历。
	r = shards_seek_to_first();
      }
    } else {
      smaller = on_shard;
      // 仅专用流有前驱时恢复默认流的首个候选。
      r = main->seek_to_first();
    }
    return r;
  }

  // 从当前选中的流复制裸键，隐藏物理列族差异。
  std::string key() override
  {
    if (smaller == on_main) {
      return main->key();
    } else {
      return current_shard->second->key();
    }
  }

  // 借用选中游标的裸键，切换位置后不再保留该视图。
  std::string_view key_as_sv() override
  {
    if (smaller == on_main) {
      return main->key_as_sv();
    } else {
      return current_shard->second->key_as_sv();
    }
  }

  // 还原逻辑键对，专用流的前缀取自有序表。
  std::pair<std::string,std::string> raw_key() override
  {
    if (smaller == on_main) {
      return main->raw_key();
    } else {
      return { current_shard->first, current_shard->second->key() };
    }
  }

  // 直接借用有序表的前缀和底层游标的键。
  std::pair<std::string_view,std::string_view> raw_key_as_sv() override
  {
    if (smaller == on_main) {
      return main->raw_key_as_sv();
    } else {
      return { current_shard->first, current_shard->second->key_as_sv() };
    }
  }

  // 默认流检查物理分隔符，专用流直接比较列名。
  bool raw_key_is_prefixed(const std::string &prefix) override
  {
    if (smaller == on_main) {
      return main->raw_key_is_prefixed(prefix);
    } else {
      return current_shard->first == prefix;
    }
  }

  // 从输出当前键的同一路复制值，避免键值错配。
  ceph::buffer::list value() override
  {
    if (smaller == on_main) {
      return main->value();
    } else {
      return current_shard->second->value();
    }
  }

  // 借用当前候选的值，任一路重新定位后都应重新取值。
  std::string_view value_as_sv() override
  {
    if (smaller == on_main) {
      return main->value_as_sv();
    } else {
      return current_shard->second->value_as_sv();
    }
  }

  // 汇总默认流和所有专用前缀的状态，包括当前未选中的流。
  int status() override
  {
    if (main->status() != 0) {
      return -1;
    }
    // 任一前缀报告失败就不能把全库扫描视为正常完成。
    for (auto& [prefix, it] : shards) {
      if (it->status() != 0) {
        return -1;
      }
    }
    return 0;
  }

  // 默认流按复合键计字节，专用流按裸键计字节。
  size_t key_size() override
  {
    if (smaller == on_main) {
      return main->key_size();
    } else {
      return current_shard->second->key().size();
    }
  }
  // 默认流直接取长度，专用流通过返回的缓冲链取长度。
  size_t value_size() override
  {
    if (smaller == on_main) {
      return main->value_size();
    } else {
      return current_shard->second->value().length();
    }
  }

  // 先排除专用流尾标记，再检查当前前缀游标。
  int shards_valid() {
    if (current_shard == shards.end())
      return false;
    return current_shard->second->valid();
  }

  // 推进专用流，当前前缀用尽后转到下一非空前缀。
  int shards_next() {
    // 尾标记没有可前进的子游标。
    if (current_shard == shards.end()) {
      //illegal to next() on !valid()
      return -1;
    }
    int r = 0;
    // 先尝试在当前前缀内移动，错误直接上交。
    r = current_shard->second->next();
    if (r != 0)
      return r;
    // 仍有键时无需切换列族。
    if (current_shard->second->valid())
      return 0;
    //current shard exhaused, search for key
    ++current_shard;
    // 依次定位后续前缀首键，空列族继续跳过。
    while (current_shard != shards.end()) {
      r = current_shard->second->seek_to_first();
      if (r != 0)
	return r;
      if (current_shard->second->valid())
	break;
      ++current_shard;
    }
    //either we found key or not, but it is success
    return 0;
  }

  // 在专用流内后退，必要时跨到前一非空前缀的末键。
  int shards_prev() {
    // 处于尾标记时须由上层改用末键定位。
    if (current_shard == shards.end()) {
      //illegal to prev() on !valid()
      return -1;
    }
    int r = current_shard->second->prev();
    // 仅在操作成功但游标无效时继续跨前缀寻找。
    while (r == 0) {
      if (current_shard->second->valid()) {
	break;
      }
      // 到达最小前缀后不能再递减有序表迭代器。
      if (current_shard == shards.begin()) {
	//we have reached pre-first element
	//this makes it !valid(), but guarantees next() moves to first element
	break;
      }
      --current_shard;
      // 反向进入上一前缀时从最大键开始。
      r = current_shard->second->seek_to_last();
    }
    return r;
  }

  // 从专用前缀表尾开始逆向寻找首个非空列族。
  int shards_seek_to_last() {
    int r = 0;
    current_shard = shards.end();
    // 空表没有可递减的位置，正常返回。
    if (current_shard == shards.begin()) {
      //no shards at all
      return 0;
    }
    // 先递减再取末键，确保也检查最小前缀。
    while (current_shard != shards.begin()) {
      --current_shard;
      r = current_shard->second->seek_to_last();
      // 定位错误立即传回，避免当成空表跳过。
      if (r != 0)
	return r;
      if (current_shard->second->valid()) {
	return 0;
      }
    }
    //no keys at all
    // 全部为空时恢复统一的尾标记。
    current_shard = shards.end();
    return r;
  }

  // 从最小专用前缀开始恢复正向候选。
  int shards_seek_to_first() {
    int r = 0;
    current_shard = shards.begin();
    // 逐个尝试首键，遇错或找到有效键即停。
    while (current_shard != shards.end()) {
      r = current_shard->second->seek_to_first();
      if (r != 0)
	break;
      if (current_shard->second->valid()) {
	//this is the first shard that will yield some keys
	break;
      }
      ++current_shard;
    }
    return r;
  }
};

// 将同一逻辑前缀下按哈希分布的多个有序游标归并为一条键流。
class ShardMergeIteratorImpl : public KeyValueDB::IteratorImpl {
private:
  // 排序时有效键在前，无效游标统一放在尾部。
  struct KeyLess {
  private:
    // 借用打开数据库时保存的比较器，保持各分片键序一致。
    const rocksdb::Comparator* comparator;
  public:
    // 构造时固定归并使用的比较规则。
    KeyLess(const rocksdb::Comparator* comparator) : comparator(comparator) { };

    // 按游标当前位置比较，不能读取无效游标的键。
    bool operator()(rocksdb::Iterator* a, rocksdb::Iterator* b) const
    {
      if (a->Valid()) {
	// 两者有效才按实际键排序，只有左边有效时左边优先。
	if (b->Valid()) {
	  return comparator->Compare(a->key(), b->key()) < 0;
	} else {
	  return true;
	}
      } else {
	// 左边无效时不小于任何候选，包括另一个无效游标。
	if (b->Valid()) {
	  return false;
	} else {
	  return false;
	}
      }
    }
  };

  // 借用存储实例以创建各分片的底层迭代器。
  const RocksDBStore* db;
  // 全量排序和单步调整共用这一比较规则。
  KeyLess keyless;
  // 每个裸键都属于这个逻辑前缀。
  string prefix;
  // 持有所有分片共同引用的上下界字符串。
  const KeyValueDB::IteratorBounds bounds;
  // 包含式起点切片的地址须在整个遍历期间稳定。
  const rocksdb::Slice iterate_lower_bound;
  // 排他终点同样由成员保存，不能引用构造参数的临时副本。
  const rocksdb::Slice iterate_upper_bound;
  // 拥有所有底层游标，零号位置始终用于输出当前候选。
  std::vector<rocksdb::Iterator*> iters;
public:
  // 为每个物理分片创建游标，各片共享同一组逻辑边界。
  explicit ShardMergeIteratorImpl(const RocksDBStore* db,
				  const std::string& prefix,
				  const std::vector<rocksdb::ColumnFamilyHandle*>& shards,
                  KeyValueDB::IteratorBounds bounds_)
    : db(db), keyless(db->comparator), prefix(prefix), bounds(std::move(bounds_)),
      iterate_lower_bound(make_slice(bounds.lower_bound)),
      iterate_upper_bound(make_slice(bounds.upper_bound))
  {
    // 预留分片数量对应的指针槽位。
    iters.reserve(shards.size());
    auto options = rocksdb::ReadOptions();
    // 仅在边界开关启用时向各片传递已给定的端点。
    if (db->cct->_conf->osd_rocksdb_iterator_bounds_enabled) {
      // 未给下界时允许从各自首键开始。
      if (bounds.lower_bound) {
        options.iterate_lower_bound = &iterate_lower_bound;
      }
      // 未给上界时各片可以扫描到自身末尾。
      if (bounds.upper_bound) {
        options.iterate_upper_bound = &iterate_upper_bound;
      }
    }
    // 各片分别创建游标，这里没有显式设置共同快照。
    for (auto& s : shards) {
      iters.push_back(db->db->NewIterator(options, s));
    }
  }
  // 在边界存储被释放前逐个销毁所有物理游标。
  ~ShardMergeIteratorImpl() {
    for (auto& it : iters) {
      delete it;
    }
  }
  // 定位每片首键后排序，得到全局最小候选。
  int seek_to_first() override {
    for (auto& it : iters) {
      it->SeekToFirst();
      // 任一分片定位失败都不能继续按不完整结果排序。
      if (!it->status().ok()) {
	return -1;
      }
    }
    //all iterators seeked, sort
    // 空分片排在有效候选之后。
    std::sort(iters.begin(), iters.end(), keyless);
    return 0;
  }
  // 定位全局末键，只有持有最大键的游标保持有效。
  int seek_to_last() override {
    // 先取得每个分片的末键并检查状态。
    for (auto& it : iters) {
      it->SeekToLast();
      if (!it->status().ok()) {
	return -1;
      }
    }
    // 从第二片起逐个比较末键，把已见的最大键留在首位。
    for (size_t i = 1; i < iters.size(); i++) {
      if (iters[0]->Valid()) {
	if (iters[i]->Valid()) {
	  // 后一片更大时交换，使零号始终保留已见最大键。
	  if (keyless(iters[0], iters[i])) {
	    std::swap(iters[0], iters[i]);
	  }
	} else {
	  //iters[i] empty
	}
      } else {
	// 当前最大候选为空时直接接纳首个有效末键。
	if (iters[i]->Valid()) {
	  std::swap(iters[0], iters[i]);
	}
      }
      //it might happen that cf was empty
      // 未胜出的有效游标都前进到尾外，便于下一次反向查找。
      if (iters[i]->Valid()) {
	iters[i]->Next();
      }
    }
    //no need to sort, as at most 1 iterator is valid now
    return 0;
  }
  // 各片独立跳过目标键，再从剩余候选中选最小者。
  int upper_bound(const string &after) override {
    rocksdb::Slice slice_bound(after);
    for (auto& it : iters) {
      it->Seek(slice_bound);
      // 只有精确命中才多走一步，避免跳过原本已大于目标的键。
      if (it->Valid() && it->key() == after) {
	it->Next();
      }
      // 同时检查定位和可能的前进操作留下的状态。
      if (!it->status().ok()) {
	return -1;
      }
    }
    // 将各片严格上界候选恢复为升序。
    std::sort(iters.begin(), iters.end(), keyless);
    return 0;
  }
  // 在所有分片定位包含式下界，不能仅查目标键所在片。
  int lower_bound(const string &to) override {
    rocksdb::Slice slice_bound(to);
    for (auto& it : iters) {
      it->Seek(slice_bound);
      // 任一片读取异常时返回失败。
      if (!it->status().ok()) {
	return -1;
      }
    }
    // 排序后首位是所有不小于目标的键中最小者。
    std::sort(iters.begin(), iters.end(), keyless);
    return 0;
  }
  // 正向移动只改变首位游标，其他游标仍保持有序。
  int next() override {
    int r = -1;
    // 无效位置不能继续前进，保留初始失败返回值。
    if (iters[0]->Valid()) {
      iters[0]->Next();
      // 正常到尾也可成功，随后把耗尽的分片移到末端。
      if (iters[0]->status().ok()) {
	r = 0;
	//bubble up
	// 逐个与后继比较，直到新键就位或到达末尾。
	for (size_t i = 0; i < iters.size() - 1; i++) {
	  if (keyless(iters[i], iters[i + 1])) {
	    //matches, fixed
	    break;
	  }
	  // 交换游标指针，无须复制底层键值。
	  std::swap(iters[i], iters[i + 1]);
	}
      }
    }
    return r;
  }
  // iters are sorted, so
  // a[0] < b[0] < c[0] < d[0]
  // a[0] > a[-1], a[0] > b[-1], a[0] > c[-1], a[0] > d[-1]
  // so, prev() will be one of:
  // a[-1], b[-1], c[-1], d[-1]
  // prev() will be the one that is *largest* of them
  //
  // alg:
  // 1. go prev() on each iterator we can
  // 2. select largest key from those iterators
  // 3. go next() on all iterators except (2)
  // 4. sort
  // 逐片试退，选出小于当前位置的最大键作为全局前驱。
  int prev() override {
    // 只保存成功取得前驱的游标，后续须恢复其中未选中的位置。
    std::vector<rocksdb::Iterator*> prev_done;
    //1
    for (auto it: iters) {
      // 有效游标先退一步，越过开头则恢复到首键。
      if (it->Valid()) {
	it->Prev();
	if (it->Valid()) {
	  prev_done.push_back(it);
	} else {
	  it->SeekToFirst();
	}
      } else {
	// 原先已耗尽的分片从末键重新参加比较。
	it->SeekToLast();
	if (it->Valid()) {
	  prev_done.push_back(it);
	}
      }
    }
    // 所有分片都没有前驱时，让首位游标失效表示越过开头。
    if (prev_done.size() == 0) {
      /* there is no previous element */
      if (iters[0]->Valid()) {
	// 已恢复到首键的首位再退一步，确保有效性查询返回假。
	iters[0]->Prev();
	ceph_assert(!iters[0]->Valid());
      }
      return 0;
    }
    //2,3
    // 从第一个有效前驱开始维护最大候选。
    rocksdb::Iterator* highest = prev_done[0];
    for (size_t i = 1; i < prev_done.size(); i++) {
      // 遇到更大前驱时原候选前进一步，恢复试退前的位置。
      if (keyless(highest, prev_done[i])) {
	highest->Next();
	highest = prev_done[i];
      } else {
	// 未胜出的新候选也立即恢复。
	prev_done[i]->Next();
      }
    }
    //4
    //insert highest in the beginning, and shift values until we pick highest
    //untouched rest is sorted - we just prev()/next() them
    // 其余游标仍有序，只需把选中的前驱移到首位。
    rocksdb::Iterator* hold = highest;
    for (size_t i = 0; i < iters.size(); i++) {
      std::swap(hold, iters[i]);
      // 遇到原位置即结束轮换，后续游标不必移动。
      if (hold == highest) break;
    }
    // 确认胜出游标确实来自原数组，未意外丢失指针。
    ceph_assert(hold == highest);
    return 0;
  }
  // 首位是否有效决定归并结果是否还有键。
  bool valid() override {
    return iters[0]->Valid();
  }
  // 复制当前胜出分片的裸键。
  string key() override {
    return iters[0]->key().ToString();
  }
  // 无复制地借用首位游标的键，重新排序前用完。
  string_view key_as_sv() override {
    return iters[0]->key().ToStringView();
  }
  // 用固定前缀和首位裸键构造独立键对。
  std::pair<std::string, std::string> raw_key() override {
    return make_pair(prefix, key());
  }
  // 首位游标仍持有裸键，make_pair 中的前缀副本却会随临时键对销毁，留下悬空视图。
  std::pair<std::string_view, std::string_view> raw_key_as_sv() override {
    return make_pair(prefix, iters[0]->key().ToStringView());
  }
  // 复制与当前最小候选对应的值。
  bufferlist value() override {
    return to_bufferlist(iters[0]->value());
  }
  // 将选中值复制为连续缓冲区。
  bufferptr value_as_ptr() override {
    rocksdb::Slice val = iters[0]->value();
    return bufferptr(val.data(), val.size());
  }
  // 借用首位游标的值，移动前需要持久保存时应复制。
  std::string_view value_as_sv() override {
    rocksdb::Slice val = iters[0]->value();
    return std::string_view{val.data(), val.size()};
  }
  // 此处只报告首位游标状态，不重新汇总其他分片。
  int status() override {
    return iters[0]->status().ok() ? 0 : -1;
  }
};

// 按前缀布局和可证明的扫描范围选择单片、归并或默认列族游标。
KeyValueDB::Iterator RocksDBStore::get_iterator(const std::string& prefix, IteratorOpts opts, IteratorBounds bounds)
{
  auto cf_it = cf_handles.find(prefix);
  // 只有显式登记的前缀才可直接迭代裸键。
  if (cf_it != cf_handles.end()) {
    rocksdb::ColumnFamilyHandle* cf = nullptr;
    // 唯一分片天然覆盖该前缀的全部键。
    if (cf_it->second.handles.size() == 1) {
      cf = cf_it->second.handles[0];
    } else if (cct->_conf->osd_rocksdb_iterator_bounds_enabled) {
      // 多片且启用边界时才尝试证明区间只落在一片。
      cf = check_cf_handle_bounds(cf_it, bounds);
    }
    // 已确定目标片时直接移交边界，省去其他游标。
    if (cf) {
      return std::make_shared<CFIteratorImpl>(
              this,
              prefix,
              cf,
              std::move(bounds));
    } else {
      // 无法排除其他片时按键序归并所有分片。
      return std::make_shared<ShardMergeIteratorImpl>(
        this,
        prefix,
        cf_it->second.handles,
        std::move(bounds));
    }
  } else {
    // use wholespace engine if no cfs are configured
    // or use default cf otherwise as there is no
    // matching cf for the specified prefix.
    // 未配置分片或请求空前缀时使用全空间入口，其余只读默认列族。
    auto w_it = cf_handles.size() == 0 || prefix.empty() ?
      get_wholespace_iterator(opts) :
      get_default_cf_iterator();
    // 外层包装只对非空前缀做归属检查，这条路径没有传递上下界对象。
    return KeyValueDB::make_iterator(prefix, w_it);
  }
}

// 仅包装指定物理列族，键访问仍沿用全空间游标的复合键解码。
RocksDBStore::WholeSpaceIterator RocksDBStore::new_shard_iterator(rocksdb::ColumnFamilyHandle* cf)
{
  return std::make_shared<RocksDBWholeSpaceIteratorImpl>(
    this,
    cf,
    0);
}

// 已知分片和逻辑前缀时直接创建带边界的裸键游标。
KeyValueDB::Iterator RocksDBStore::new_shard_iterator(rocksdb::ColumnFamilyHandle* cf,
						      const std::string& prefix,
						      IteratorBounds bounds)
{
  return std::make_shared<CFIteratorImpl>(
    this,
    prefix,
    cf,
    std::move(bounds));
}

// 全库扫描在存在专用列族时需要额外归并各个前缀。
RocksDBStore::WholeSpaceIterator RocksDBStore::get_wholespace_iterator(IteratorOpts opts)
{
  // 无专用列族时直接透传迭代选项，含不填充缓存的请求。
  if (cf_handles.size() == 0) {
    return std::make_shared<RocksDBWholeSpaceIteratorImpl>(
      this, default_cf, opts);
  } else {
    // 多列族归并构造函数未接收本次迭代选项。
    return std::make_shared<WholeMergeIteratorImpl>(this);
  }
}

// 只扫描默认列族，避免构造全库归并游标时递归进入自身。
RocksDBStore::WholeSpaceIterator RocksDBStore::get_default_cf_iterator()
{
  return std::make_shared<RocksDBWholeSpaceIteratorImpl>(this, default_cf, 0);
}

// 为重新分片准备全部源列族和目标路由，迁移期间阻止普通读写打开。
int RocksDBStore::prepare_for_reshard(const std::string& new_sharding,
				      RocksDBStore::columns_t& to_process_columns)
{
  //0. lock db from opening
  //1. list existing columns
  //2. apply merge operator to (main + columns) opts
  //3. prepare std::vector<rocksdb::ColumnFamilyDescriptor> existing_cfs
  //4. open db, acquire existing column handles
  //5. calculate missing columns
  //6. create missing columns
  //7. construct cf_handles according to new sharding
  //8. check is all cf_handles are filled

  bool b;
  std::vector<ColumnFamily> new_sharding_def;
  char const* error_position;
  std::string error_msg;
  // 先验证目标布局语法，避免无效请求先改写磁盘定义。
  b = parse_sharding_def(new_sharding, new_sharding_def, &error_position, &error_msg);
  // 解析失败返回参数错误，尚未安装迁移标记。
  if (!b) {
    dout(1) << __func__ << " bad sharding: " << dendl;
    dout(1) << __func__ << new_sharding << dendl;
    dout(1) << __func__ << std::string(error_position - &new_sharding[0], ' ') << "^" << error_msg << dendl;
    return -EINVAL;
  }

  //0. lock db from opening
  std::string stored_sharding_text;
  // 此时尚未加载打开选项，须已有可用的 env，读取失败也会继续检查占位名称。
  rocksdb::ReadFileToString(env,
			    sharding_def_file,
			    &stored_sharding_text);
  // 中断后重入时若已有占位名称就不重复追加。
  if (stored_sharding_text.find(resharding_column_lock) == string::npos) {
    rocksdb::Status status;
    // 原定义非空时用空格隔开新增项。
    if (stored_sharding_text.size() != 0)
      stored_sharding_text += " ";
    // 只在定义中加入占位列，普通打开会发现对应物理列缺失。
    stored_sharding_text += resharding_column_lock;
    env->CreateDir(sharding_def_dir);
    // 请求同步写入迁移标记，失败则不开始移动键。
    status = rocksdb::WriteStringToFile(env, stored_sharding_text,
					sharding_def_file, true);
    if (!status.ok()) {
      derr << __func__ << " cannot write to " << sharding_def_file << dendl;
      return -EIO;
    }
  }

  //1. list existing columns

  rocksdb::Status status;
  std::vector<std::string> existing_columns;
  rocksdb::Options opt;
  // 按已有库加载选项，此后出错不会主动清除迁移标记。
  int r = load_rocksdb_options(false, opt);
  if (r) {
    dout(1) << __func__ << " load rocksdb options failed" << dendl;
    return r;
  }
  // 列出实际存在的列族，以兼容前一次迁移只完成部分创建的情况。
  status = rocksdb::DB::ListColumnFamilies(rocksdb::DBOptions(opt), path, &existing_columns);
  if (!status.ok()) {
    derr << "Unable to list column families: " << status.ToString() << dendl;
    return -EINVAL;
  }
  dout(5) << "existing columns = " << existing_columns << dendl;

  //2. apply merge operator to (main + columns) opts
  //3. prepare std::vector<rocksdb::ColumnFamilyDescriptor> cfs_to_open

  std::vector<rocksdb::ColumnFamilyDescriptor> cfs_to_open;
  // 为每个现有物理列族准备描述符，包括目标不再需要的源列族。
  for (const auto& full_name : existing_columns) {
    //split col_name to <prefix>-<number>
    std::string base_name;
    // 取首个连字符之前的逻辑名，无后缀时沿用全名。
    size_t pos = full_name.find('-');
    if (std::string::npos == pos)
      base_name = full_name;
    else
      base_name = full_name.substr(0,pos);

    rocksdb::ColumnFamilyOptions cf_opt(opt);
    // search if we have options for this column
    std::string options;
    // 查找目标前缀的选项，已废弃前缀保留空覆盖串。
    for (const auto& nsd : new_sharding_def) {
      if (nsd.name == base_name) {
	options = nsd.options;
	break;
      }
    }
    // 重新安装合并算子和表配置，确保迁移读取能解释旧值。
    int r = update_column_family_options(base_name, options, &cf_opt);
    if (r != 0) {
      return r;
    }
    // 打开描述符仍须使用含分片编号的完整名称。
    cfs_to_open.emplace_back(full_name, cf_opt);
  }

  //4. open db, acquire existing column handles
  std::vector<rocksdb::ColumnFamilyHandle*> handles;
  // 一次打开所有源列族，返回句柄按描述符顺序对应。
  status = rocksdb::DB::Open(rocksdb::DBOptions(opt),
			     path, cfs_to_open, &handles, &db);
  // 打开失败时还不能进行跨列族迁移。
  if (!status.ok()) {
    derr << status.ToString() << dendl;
    return -EINVAL;
  }
  for (size_t i = 0; i < cfs_to_open.size(); i++) {
    dout(10) << "column " << cfs_to_open[i].name << " handle " << (void*)handles[i] << dendl;
  }

  //5. calculate missing columns
  std::vector<std::string> new_sharding_columns;
  std::vector<std::string> missing_columns;
  // 展开目标布局，按实际物理名称计算需要补建的列族。
  sharding_def_to_columns(new_sharding_def,
			  new_sharding_columns);
  dout(5) << "target columns = " << new_sharding_columns << dendl;
  // 逐个目标名检查现有清单，已存在的分片可直接复用。
  for (const auto& n : new_sharding_columns) {
    bool found = false;
    for (const auto& e : existing_columns) {
      if (n == e) {
	found = true;
	break;
      }
    }
    // 只收集尚未找到的物理列，避免重试时重复创建。
    if (!found) {
      missing_columns.push_back(n);
    }
  }
  dout(5) << "missing columns = " << missing_columns << dendl;

  //6. create missing columns
  // 新增分片也要按逻辑前缀查找配置。
  for (const auto& full_name : missing_columns) {
    std::string base_name;
    // 剥去物理编号后才能匹配目标定义。
    size_t pos = full_name.find('-');
    if (std::string::npos == pos)
      base_name = full_name;
    else
      base_name = full_name.substr(0,pos);

    rocksdb::ColumnFamilyOptions cf_opt(opt);
    // search if we have options for this column
    std::string options;
    // 找到对应逻辑定义后停止查找。
    for (const auto& nsd : new_sharding_def) {
      if (nsd.name == base_name) {
	options = nsd.options;
	break;
      }
    }
    // 先应用目标配置，配置失败不创建这一片。
    int r = update_column_family_options(base_name, options, &cf_opt);
    if (r != 0) {
      return r;
    }
    rocksdb::ColumnFamilyHandle *cf;
    // 按完整目标名称创建缺失列族，失败时已建项留待重入识别。
    status = db->CreateColumnFamily(cf_opt, full_name, &cf);
    if (!status.ok()) {
      derr << __func__ << " Failed to create rocksdb column family: "
	   << full_name << dendl;
      return -EINVAL;
    }
    dout(10) << "created column " << full_name << " handle = " << (void*)cf << dendl;
    // 同步追加名称和句柄，保持后续按下标配对。
    existing_columns.push_back(full_name);
    handles.push_back(cf);
  }

  //7. construct cf_handles according to new sharding
  // 遍历新旧列族的并集，区分扫描来源和新写入目标。
  for (size_t i = 0; i < existing_columns.size(); i++) {
    std::string full_name = existing_columns[i];
    rocksdb::ColumnFamilyHandle *cf = handles[i];
    std::string base_name;
    size_t shard_idx = 0;
    size_t pos = full_name.find('-');
    dout(10) << "processing column " << full_name << dendl;
    // 无编号的列族使用默认槽位零，有后缀则解析其编号。
    if (std::string::npos == pos) {
      base_name = full_name;
    } else {
      base_name = full_name.substr(0,pos);
      shard_idx = atoi(full_name.substr(pos+1).c_str());
    }
    // 默认列族始终保留，最终由关闭路径释放其句柄。
    if (rocksdb::kDefaultColumnFamilyName == base_name) {
      default_cf = handles[i];
      must_close_default_cf = true;
      // 扫描表对默认句柄使用空删除器，防止与关闭路径重复销毁。
      std::unique_ptr<rocksdb::ColumnFamilyHandle, cf_deleter_t> ptr{
        cf, [](rocksdb::ColumnFamilyHandle*) {}};
      to_process_columns.emplace(full_name, std::move(ptr));
    } else {
      // 只有目标布局仍使用的前缀和编号才加入新路由。
      for (const auto& nsd : new_sharding_def) {
	if (nsd.name == base_name) {
	  // 缩减分片数时，越界的旧分片仍需扫描但不能接收迁入键。
	  if (shard_idx < nsd.shard_cnt) {
	    // 按新哈希区间登记句柄，后续逐键计算目的地。
	    add_column_family(base_name, nsd.hash_l, nsd.hash_h, shard_idx, cf);
	  } else {
	    //ignore columns with index larger then shard count
	  }
	  break;
	}
      }
      // 所有非默认列族都进入待扫描集合，由集合负责释放句柄。
      std::unique_ptr<rocksdb::ColumnFamilyHandle, cf_deleter_t> ptr{
        cf, [this](rocksdb::ColumnFamilyHandle* handle) {
	  // 销毁句柄要求数据库仍处于打开状态。
	  db->DestroyColumnFamilyHandle(handle);
	}};
      to_process_columns.emplace(full_name, std::move(ptr));
    }
  }

  //8. check if all cf_handles are filled
  // 检查每组已登记的路由槽位，不能让哈希结果落到空指针。
  for (const auto& col : cf_handles) {
    for (size_t i = 0; i < col.second.handles.size(); i++) {
      // 发现空洞时停止迁移并返回输入输出错误。
      if (col.second.handles[i] == nullptr) {
	derr << "missing handle for column " << col.first << " shard " << i << dendl;
	return -EIO;
      }
    }
  }
  return 0;
}

// 迁移结束后删除目标布局不再使用的空列族。
int RocksDBStore::reshard_cleanup(const RocksDBStore::columns_t& current_columns)
{
  std::vector<std::string> new_sharding_columns;
  // 从新路由恢复需要保留的物理名称。
  for (const auto& [name, handle] : cf_handles) {
    // 单片省略编号，多片依次追加数字后缀。
    if (handle.handles.size() == 1) {
      new_sharding_columns.push_back(name);
    } else {
      for (size_t i = 0; i < handle.handles.size(); i++) {
	new_sharding_columns.push_back(name + "-" + std::to_string(i));
      }
    }
  }

  // 在全部源列族中筛出已经退出目标布局的项。
  for (auto& [name, handle] : current_columns) {
    auto found = std::find(new_sharding_columns.begin(),
			   new_sharding_columns.end(),
			   name) != new_sharding_columns.end();
    // 默认列族即使不在专用分片清单中也必须保留。
    if (found || name == rocksdb::kDefaultColumnFamilyName) {
      dout(5) << "Column " << name << " is part of new sharding." << dendl;
      continue;
    }
    dout(5) << "Column " << name << " not part of new sharding. Deleting." << dendl;

    // verify that column is empty
    // 重新创建游标检查迁移后的视图，避免使用迁移前的旧位置。
    std::unique_ptr<rocksdb::Iterator> it{
      db->NewIterator(rocksdb::ReadOptions(), handle.get())};
    ceph_assert(it);
    it->SeekToFirst();
    // 仍有可见键时触发断言，此处没有单独校验游标状态。
    ceph_assert(!it->Valid());

    // 删除列族失败时不发布最终分片定义。
    if (rocksdb::Status status = db->DropColumnFamily(handle.get()); !status.ok()) {
      derr << __func__ << " Failed to drop column: "  << name << dendl;
      return -EINVAL;
    }
  }
  return 0;
}

// 按目标路由逐列重排键，分批同步写入后才替换布局文件。
int RocksDBStore::reshard(const std::string& new_sharding, const RocksDBStore::resharding_ctrl* ctrl_in)
{

  // 调用方未指定限制时采用默认批次和迭代器刷新预算。
  resharding_ctrl ctrl = ctrl_in ? *ctrl_in : resharding_ctrl();
  // 批次预算统计实际搬移的键及估算写入字节数。
  size_t bytes_in_batch = 0;
  size_t keys_in_batch = 0;
  // 游标刷新另行计数，不随每次提交清零。
  size_t bytes_per_iterator = 0;
  size_t keys_per_iterator = 0;
  size_t keys_processed = 0;
  size_t keys_moved = 0;

  // 同步提交当前列的迁移批，成功后复用批对象。
  auto flush_batch = [&](rocksdb::WriteBatch* batch) {
    dout(10) << "flushing batch, " << keys_in_batch << " keys, for "
             << bytes_in_batch << " bytes" << dendl;
    rocksdb::WriteOptions woptions;
    // 迁移直接设置同步写，不走普通事务的禁用日志分支。
    woptions.sync = true;
    rocksdb::Status s = db->Write(woptions, batch);
    // 写失败触发断言，不能把这批当作已完成后继续清空。
    ceph_assert(s.ok());
    bytes_in_batch = 0;
    keys_in_batch = 0;
    // 清除已经提交的删除和写入记录，避免下轮重复提交。
    batch->Clear();
  };

  // 扫描单个源列族，空固定前缀表示从默认列族的键中解码。
  auto process_column = [&](rocksdb::ColumnFamilyHandle* handle,
			    const std::string& fixed_prefix)
  {
    dout(5) << " column=" << (void*)handle << " prefix=" << fixed_prefix << dendl;
    // 独占当前列的扫描游标，必要时在循环中替换。
    std::unique_ptr<rocksdb::Iterator> it{
      db->NewIterator(rocksdb::ReadOptions(), handle)};
    ceph_assert(it);

    rocksdb::WriteBatch bat;
    // 逐个读取物理键，每轮都按新布局重新判断归属。
    for (it->SeekToFirst(); it->Valid(); it->Next()) {
      rocksdb::Slice raw_key = it->key();
      dout(30) << "key=" << pretty_binary_string(raw_key.ToString()) << dendl;
      //check if need to refresh iterator
      // 已移动字节数或键数达到任一预算就刷新游标。
      if (bytes_per_iterator >= ctrl.bytes_per_iterator ||
	  keys_per_iterator >= ctrl.keys_per_iterator) {
	dout(8) << "refreshing iterator" << dendl;
	bytes_per_iterator = 0;
	keys_per_iterator = 0;
	// 替换游标前复制当前键，否则旧切片会失效。
	std::string raw_key_str = raw_key.ToString();
	it.reset(db->NewIterator(rocksdb::ReadOptions(), handle));
	ceph_assert(it);
	// 在新视图中从尚未处理的当前键继续。
	it->Seek(raw_key_str);
	ceph_assert(it->Valid());
	// 重新借用新游标的键，再从相同位置取值。
	raw_key = it->key();
      }
      rocksdb::Slice value = it->value();
      std::string prefix, key;
      // 默认列族解析复合键，专用列族直接使用列名和裸键。
      if (fixed_prefix.size() == 0) {
	split_key(raw_key, &prefix, &key);
      } else {
	prefix = fixed_prefix;
	key = raw_key.ToString();
      }
      keys_processed++;
      if ((keys_processed % 10000) == 0) {
	dout(10) << "processed " << keys_processed << " keys, moved " << keys_moved << dendl;
      }
      // 用目标路由计算新位置，未配置专用列族则回到默认列族。
      rocksdb::ColumnFamilyHandle* new_handle = get_cf_handle(prefix, key);
      if (new_handle == nullptr) {
	new_handle = default_cf;
      }
      // 已经位于目标的记录直接跳过，重入扫描时不会再次搬移。
      if (handle == new_handle) {
	continue;
      }
      std::string new_raw_key;
      // 迁入默认列族须补回复合前缀，迁入专用列族只保存裸键。
      if (new_handle == default_cf) {
	new_raw_key = combine_strings(prefix, key);
      } else {
	new_raw_key = key;
      }
      // 在同一写批中删除源键并写入目标，避免分两次提交留下搬移空档。
      bat.Delete(handle, raw_key);
      bat.Put(new_handle, new_raw_key, value);
      dout(25) << "moving " << (void*)handle << "/" << pretty_binary_string(raw_key.ToString()) <<
	" to " << (void*)new_handle << "/" << pretty_binary_string(new_raw_key) <<
	" size " << value.size() << dendl;
      keys_moved++;
      // 用两倍目标键长加值长估算搬移成本，并非实际设备写入量。
      bytes_in_batch += new_raw_key.size() * 2 + value.size();
      keys_in_batch++;
      // 刷新预算也仅累计发生迁移的记录。
      bytes_per_iterator += new_raw_key.size() * 2 + value.size();
      keys_per_iterator++;

      //check if need to write batch
      // 达到字节或键数上限之一就同步提交当前批。
      if (bytes_in_batch >= ctrl.bytes_per_batch ||
	  keys_in_batch >= ctrl.keys_per_batch) {
	flush_batch(&bat);
	if (ctrl.unittest_fail_after_first_batch) {
	  return -1000;
	}
      }
    }
    // 列扫描结束后补交尾批，此处未另查迭代器终止状态。
    if (bat.Count() > 0) {
      flush_batch(&bat);
    }
    return 0;
  };

  // 作用域退出时先由后声明的扫描集合释放非默认句柄，再执行关闭。
  auto close_column_handles = make_scope_guard([this] {
    // 清空借用的路由指针，避免关闭时二次销毁非默认句柄。
    cf_handles.clear();
    close();
  });
  columns_t to_process_columns;
  // 失败返回也会执行清理，但登记进扫描集合前的裸句柄不受集合的删除器保护。
  int r = prepare_for_reshard(new_sharding, to_process_columns);
  if (r != 0) {
    dout(1) << "failed to prepare db for reshard" << dendl;
    return r;
  }

  // 遍历新旧列族并集，包括可能已有部分迁入记录的目标列族。
  for (auto& [name, handle] : to_process_columns) {
    dout(5) << "Processing column=" << name
	    << " handle=" << handle.get() << dendl;
    // 默认列族以空固定前缀通知扫描函数拆分键。
    if (name == rocksdb::kDefaultColumnFamilyName) {
      ceph_assert(handle.get() == default_cf);
      r = process_column(default_cf, std::string());
    } else {
      // 专用列族的逻辑前缀从物理名称去掉编号取得。
      std::string fixed_prefix = name.substr(0, name.find('-'));
      dout(10) << "Prefix: " << fixed_prefix << dendl;
      r = process_column(handle.get(), fixed_prefix);
    }
    // 任一列失败就停止，不执行最终布局发布。
    if (r != 0) {
      derr << "Error processing column " << name << dendl;
      return r;
    }
    if (ctrl.unittest_fail_after_processing_column) {
      return -1001;
    }
  }

  // 全部扫描后再移除废弃列族，失败时保留迁移中的定义。
  r = reshard_cleanup(to_process_columns);
  if (r != 0) {
    dout(5) << "failed to cleanup after reshard" << dendl;
    return r;
  }

  if (ctrl.unittest_fail_after_successful_processing) {
    return -1002;
  }
  // 最后通过原文件环境准备布局目录。
  env->CreateDir(sharding_def_dir);
  // 同步写入不含占位列的新定义，普通重开才可按目标布局恢复。
  if (auto status = rocksdb::WriteStringToFile(env, new_sharding,
					       sharding_def_file, true);
      !status.ok()) {
    derr << __func__ << " cannot write to " << sharding_def_file << dendl;
    // 发布失败返回输入输出错误，之前同步提交的迁移批不会回滚。
    return -EIO;
  }

  return r;
}

// 读取当前环境中的原始分片文本，缺失和读取失败均返回假。
bool RocksDBStore::get_sharding(std::string& sharding) {
  rocksdb::Status status;
  std::string stored_sharding_text;
  bool result = false;
  // 先清空输出，防止读取失败时沿用调用方旧值。
  sharding.clear();

  status = env->FileExists(sharding_def_file);
  // 只有文件存在且内容读取成功才公布结果。
  if (status.ok()) {
    status = rocksdb::ReadFileToString(env,
				       sharding_def_file,
				       &stored_sharding_text);
    if(status.ok()) {
      result = true;
      sharding = stored_sharding_text;
    }
  }
  return result;
}

// Find a key that is lexicographically between low and high.
// Try to select "midpoint".
// If high is a direct successor to low, return "".
// 在两个有序二进制键之间试选分割点，空串表示没有可用中间键。
static string key_between(const string& low, const string& high)
{
  // 调用方须给出严格递增的端点。
  ceph_assert(low.compare(high) < 0);

  // 找出公共前缀，后续只对不同的后缀做运算。
  const auto [divergent_low_it, divergent_high_it] =
    std::mismatch(low.begin(), low.end(), high.begin(), high.end());
  // 下界恰为上界前缀时须特别判断剩余字节是否全零。
  if (divergent_low_it == low.end()) {
    const auto non_zero_it = std::find_if(divergent_high_it, high.end(), [](char c) {
      return c != '\0';
    });
    // 全零后缀不能靠数值平均区分，只能按长度划分。
    if (non_zero_it == high.end()) {
      // special case that "high"="len00..000"; halfway formula does not work
      size_t zero_count = std::distance(divergent_high_it, non_zero_it);
      // 仅多一个零字节就是紧邻后继，无法再插入键。
      if (zero_count == 1) {
        // just "high" = "len0", no key in-between
        return string();
      }
      // Add roughly half the trailing zeros.
      // 取约一半尾零，使候选长度严格处于两个端点之间。
      return low + string((zero_count + 1) / 2, '\0');
    }
  }

  // 记录公共前缀长度，不让后缀运算改动前缀。
  size_t same = std::distance(low.begin(), divergent_low_it);
  const bool low_is_shorter = low.length() < high.length();
  const std::string& shorter = low_is_shorter ? low : high;
  const std::string& longer = low_is_shorter ? high : low;

  string result = shorter;
  // 多留一个字节存放后缀求和时的进位。
  result.resize(longer.length() + 1);
  uint16_t carry = 0;
  // "+"
  // 从低位向高位按字节相加，较短后缀缺失的位置补零。
  for (size_t i = longer.length() - 1; i + 1 > same; i--) {
    uint8_t a = i < shorter.length() ? shorter[i] : 0;
    uint8_t b = longer[i];
    uint16_t v = ((uint16_t)a + (uint16_t)b + carry);
    // 高八位传给下一轮，低八位写入结果。
    carry = v >> 8;
    result[i + 1] = v;
  }
  result[same] = carry;
  // ">>1"
  // 逐对组合相邻字节并右移，保留跨字节传递的位。
  for (size_t i = same; i < longer.length(); i++) {
    uint16_t v = ((uint16_t)(uint8_t)result[i] << 8) |
                 (uint16_t)(uint8_t)result[i + 1];
    result[i] = v >> 1;
  }
  // 单独处理末尾额外字节，返回用于探测的候选键。
  result[longer.length()] = (uint8_t)result[longer.length()] >> 7;
  return result;
}

// 用累计字节估算自适应划分扫描范围，输出相邻的半开键区间。
void RocksDBStore::util_divide_key_range(
  const string& prefix,
  const string& starting_key,   //included if exists
  const string& guardrail_key,  //excluded if exists
  uint64_t chunk_count,
  uint64_t min_chunk_size,
  float accepted_variance,
  vector<keyrange_t>& chunks)
{
  // 份数和最小字节数都作除数，允许的相对偏差不能为负。
  ceph_assert(chunk_count > 0);
  ceph_assert(min_chunk_size > 0);
  ceph_assert(accepted_variance >= 0.0f);
  dout(10) << __func__ << " chunks=" << chunk_count
    << " start=" << pretty_binary_string(starting_key)
    << " end=" << pretty_binary_string(guardrail_key) << dendl;
  // 每次重新生成区间，空范围不保留此前结果。
  chunks.clear();
  string key_from, key_to;
  // 用同一个逻辑前缀游标把输入边界映射到真实键。
  auto db_it = get_iterator(prefix);
  db_it->lower_bound(starting_key);
  // 起点之后没有键时无需生成任何分段。
  if (!db_it->valid()) return; //empty range
  key_from = db_it->key();
  // 查找首个达到排他边界的实际键。
  db_it->lower_bound(guardrail_key);
  // 未指定上界或边界已越过表尾时改用最后一个真实键。
  if (!db_it->valid() || guardrail_key.empty()) {
    db_it->seek_to_last();
    ceph_assert(db_it->valid());
    key_to = db_it->key();
    // 在末键后追加零字节构造紧邻后继，使末键也被包含。
    key_to.push_back('\0');
  } else {
    key_to = db_it->key();
    // 实际终点不晚于起点时区间为空。
    if (key_to <= key_from) return;
  }
  // Using set as map; allows for named "first"="key" and "second"="size".
  // 每个采样点保存边界键以及从固定起点到此处的累计估算。
  struct probe_t {
    // 采样键同时作为有序集合中的唯一索引。
    string key;
    // 累计值按字节记录，相邻样本之差用于估算段大小。
    int64_t size;
    // 样本按键排列，避免估算值非单调时破坏顺序。
    struct compare {
      bool operator()(const probe_t& l, const probe_t& r) const {
        return l.key < r.key;
      }
    };
  };
  // 后续二分插入的新样本可以在下一段继续复用。
  set<probe_t, probe_t::compare> db_samples;
  // 首尾样本分别对应零和整个区间的估算值。
  int64_t full_size = estimate_range_size(prefix, key_from, key_to);
  db_samples.emplace(key_from, 0);
  db_samples.emplace(key_to, full_size);

  // 平均份额过小时按最小字节数重新估计份数，仍可能留下较小尾段。
  if (full_size / chunk_count < min_chunk_size) {
    chunk_count = full_size / min_chunk_size + 1;
  }
  dout(10) << __func__ << " chunks=" << chunk_count
    << " key_from=" << pretty_binary_string(key_from)
    << " key_to=" << pretty_binary_string(key_to) << dendl;

  // Algorithm idea:
  // Have a scan over database with keys mapping to value of
  //   estimate_range_size between key_from and respective key.
  // The initial range will be successively scanned by bisecting key ranges.
  // When scanned point is smaller than desired chunk incorporate it;
  //   when it is larger attempt to bisect and reevaluate.
  // Once chunk is large enough, emit it and start with next one.
  // Extra care is taken to protect against RocksDB providing non-monotonic size estimate.
  // 当前段起点也是计算相对大小的基准样本。
  auto base = db_samples.begin();
  uint32_t bisect_actions = 0;
  // 预留最后一段，剩余估算不为正时停止细分。
  while(chunks.size() < chunk_count - 1 && // Loop until we get enough chunks, except last.
        base != db_samples.end() &&        // Extra stop if we just incorporated end() into last range.
        full_size > base->size)            // And protection against non-monotonic RocksDB size estimation.
  {
    // Calculate targets
    // 按剩余字节数和剩余份数重算目标，吸收前几段的偏差。
    int64_t target_chunk_size = (full_size - base->size) / (chunk_count - chunks.size());
    // 由相对容差换算本段可接受的字节上下限。
    int64_t chunk_min = target_chunk_size * (1 - accepted_variance);
    int64_t chunk_max = target_chunk_size * (1 + accepted_variance);
    dout(20) << "target_chunk_size=" << target_chunk_size
      << " chunk_min=" << chunk_min << " chunk_max=" << chunk_max << dendl;
    auto curr = base;
    // 尚未达到下限时尝试纳入下一个采样点。
    while(curr->size - base->size < chunk_min) {
      auto next = curr; next++;
      // 没有更多样本就结束探测，把剩余范围并入尾段。
      if (next == db_samples.end()) {
        // This should not happen: end()->size == full_size and base->size were
        // used to calculate chunk_target, chunk_min and chunk_max.
        // But if it happens, just abruptly finish.
        goto emit_and_exit;
      }
      dout(20) << "trying   " << next->size << " " << pretty_binary_string(next->key) << dendl;
      // 下一点仍低于上限时直接推进，无须额外访问数据库。
      if (next->size - base->size < chunk_max) {
        curr++; //just take it
      } else {
        // split
        // 单段至多尝试一百次二分，超限时直接输出剩余区间。
        if (bisect_actions == 100) {
          goto emit_and_exit;
        }
        bisect_actions++;
        // it is too far, need to roll back and divide
        auto key_b = curr->key;
        auto key_e = next->key;
        // 在相邻样本间计算字典序候选，不要求该键实际存在。
        auto imagined_key = key_between(key_b, key_e);
        dout(20) << pretty_binary_string(key_b) << "..." << pretty_binary_string(key_e)
          << "-> midpoint=" << pretty_binary_string(imagined_key) << dendl;
        // 没有中间键时只能接受整个间隔。
        if (imagined_key.empty()) {
          // Very very unlikely: key_e is direct successor of key_b.
          curr++;
          continue;
        }
        ceph_assert(key_b < imagined_key && imagined_key < key_e);
        // 将虚拟候选映射到严格大于它的第一个真实键。
        db_it->upper_bound(imagined_key);
        ceph_assert(db_it->valid());
        auto real_key = db_it->key();
        // 若直接落在右端点，退一步尝试使用候选之前的真实键。
        if (real_key == key_e) {
          // It means there is nothing between imagined_key and key_e.
          // Go back one key so next bisect can be better.
          db_it->prev();
          real_key = db_it->key();
          // 前驱就是左端点时已无真实键可细分。
          if (key_b == real_key) {
            // It means we cannot hope to narrow the gap between key_b and key_e.
            // Take the range.
            curr++;
            continue;
          }
        }
        // 新样本必须严格位于区间内部，才能缩小后续探测范围。
        ceph_assert(key_b < real_key && real_key < key_e);
        // 始终从全局起点估算，确保各样本具有相同基准。
        uint64_t cs_size = estimate_range_size(prefix, key_from, real_key);
        dout(20) << "newpoint " << cs_size << " " << pretty_binary_string(real_key) << dendl;
        // 插入新样本后重新比较相邻点，暂不推进段起点。
        db_samples.emplace(real_key, cs_size);
      }
    }
    //emit chunk
    // 每生成一段就重置二分次数预算。
    bisect_actions = 0;
    // 使用当前样本键作为本段排他终点。
    chunks.emplace_back(base->key, curr->key);
    dout(10) << "produced chunk size=" << curr->size - base->size << " "
      << pretty_binary_string(base->key) << " " << pretty_binary_string(curr->key) << dendl;
    // 下一段从同一个边界开始，避免重复或遗漏边界键。
    base = curr;
  }
  emit_and_exit:
  // 无论正常结束还是提前停止，都把余下范围作为最后一段。
  chunks.emplace_back(base->key, key_to);
  dout(10) << "produced chunk size=" << full_size - base->size << " "
    << pretty_binary_string(base->key) << " " << pretty_binary_string(key_to) << dendl;
}

void RocksWBHandler::_finalize_seen(bool sorted)
{
  if (verbose) {
    if (num_skipped) {
      seen << std::endl << "<...>*" << num_skipped;
    }
  } else {
    seen.clear();
    bool first = true;
    auto _add = [&](const std::string& k, size_t c) {
      if (!first) {
	seen << ",";
      } else {
	first = false;
      }
      seen << k;
      if (c > 1) {
	seen << "*" << c;
      }
    };
    if (sorted) {
      std::map<std::string, size_t> sorted_seen_counts;
      for (auto& [k, c] : seen_counts) {
	sorted_seen_counts.emplace(k, c);
      }
      for (auto& [k, c] : sorted_seen_counts) {
	_add(k, c);
      }
    } else {
      for(auto& [k, c] : seen_counts) {
        _add(k,c);
      }
    }
    if (num_skipped) {
      if (!first) {
	seen << ",";
      }
      seen << "...*" << num_skipped;
    }
  }
}

void RocksWBHandler::_dump(const char* op_name, const char* op_short,
	    uint32_t column_family_id,
	    const rocksdb::Slice& key_in,
	    const rocksdb::Slice* value)
{
  if (num_seen >= max) {
    num_skipped++;
    return;
  }
  string prefix;
  string key;
  if (column_family_id == 0) {
    db.split_key(key_in, &prefix, &key);
  } else {
    auto it = db.cf_ids_to_prefix.find(column_family_id);
    ceph_assert(it != db.cf_ids_to_prefix.end());
    prefix = it->second;
    key = key_in.ToString();
  }
  if (verbose) {
    ssize_t size = value ? value->size() : -1;
    seen << std::endl << op_name << "(";

    seen << "prefix = " << prefix;
    seen << ", key = " << pretty_binary_string(key);
    if (size != -1)
      seen << ", val len = " << std::to_string(size);
    seen << ")";
  } else {
    string k = op_short;
    k += ":";
    k += prefix;
    auto [it, found] = seen_counts.emplace(k, 0);
    it->second++;
  }
  num_seen++;
}
