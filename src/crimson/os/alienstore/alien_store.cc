// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "alien_collection.h"
#include "alien_store.h"
#include "alien_log.h"

#include <algorithm>
#include <csignal>
#include <iterator>
#include <limits>
#include <map>
#include <string_view>
#include <boost/algorithm/string/trim.hpp>
#include <boost/iterator/counting_iterator.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>

#include <seastar/core/alien.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/reactor.hh>
#include <seastar/core/resource.hh>

#include "common/ceph_context.h"
#include "global/global_context.h"
#include "include/Context.h"
#include "os/ObjectStore.h"
#include "os/Transaction.h"

#include "crimson/common/config_proxy.h"
#include "crimson/common/log.h"
#include "crimson/os/futurized_store.h"

using std::map;
using std::set;
using std::string;

namespace {

seastar::logger& logger()
{
  return crimson::get_logger(ceph_subsys_alienstore);
}

// 把传统后端的提交回调转成发起反应器上可等待的完成通知。
class OnCommit final: public Context
{
  // 记录创建 promise 的反应器分片号，与线程池队列下标无关。
  const int cpuid;
  // 借用反应器提供的跨线程投递入口，回调线程本身无需运行反应器。
  seastar::alien::instance &alien;
  // 引用由事务外层 do_with 持有的完成对象，回调不拥有它。
  seastar::promise<> &alien_done;
public:
  // 构造时只保存回送通知所需的信息，不额外持有事务。
  OnCommit(
    int id,
    seastar::promise<> &done,
    seastar::alien::instance &alien,
    ceph::os::Transaction& txn)
    : cpuid(id),
      alien(alien),
      alien_done(done) {
  }

  // 这里忽略 Context 的整数结果，只把回调触发转换为无值成功通知。
  void finish(int) final {
    // 异步投回原分片，不等待投递结果，也没有在投递失败时补发通知。
    std::ignore = seastar::alien::submit_to(alien, cpuid,
        // 只捕获 promise 引用，避免闭包运行时再访问已完成的回调对象。
        [&_alien_done=this->alien_done] {
      // 先到的通知会保存在 promise 中，入队返回后上层才能继续执行原回调。
      _alien_done.set_value();
      return seastar::make_ready_future<>();
    });
  }
};

// Seastar's SIGHUP/SIGINT/SIGTERM handlers deref seastar::engine(), which is
// null off a reactor thread, so a signal on an alien thread crashes the OSD.
// Block them while the alien threads are created, so they never receive them.
// 利用新线程继承信号掩码的规则，只在创建线程的同步阶段改变调用线程的设置。
class SeastarSignalsBlocker {
  // 保存进入作用域前的完整掩码，以免恢复时误开原先屏蔽的信号。
  sigset_t old_mask;
public:
  // 先从空集构造本次要额外屏蔽的信号集合。
  SeastarSignalsBlocker() {
    sigset_t mask;
    sigemptyset(&mask);
    // 逐个加入需要由反应器接收的重载和退出信号。
    for (int signum : {SIGHUP, SIGINT, SIGTERM}) {
      sigaddset(&mask, signum);
    }
    // 在已有掩码上追加屏蔽位并保存旧值，设置失败时不能继续创建线程。
    [[maybe_unused]] auto r = pthread_sigmask(SIG_BLOCK, &mask, &old_mask);
    ceph_assert(r == 0);
  }
  // 离开启动函数时恢复调用线程的掩码，新线程仍保留继承的设置。
  ~SeastarSignalsBlocker() {
    [[maybe_unused]] auto r = pthread_sigmask(SIG_SETMASK, &old_mask, nullptr);
    // 恢复失败会影响反应器后续接收信号，按致命错误处理。
    ceph_assert(r == 0);
  }
};
}

namespace crimson::os {

using crimson::common::get_conf;

// 工厂已分流原生后端，适配器先保存传统后端的创建参数。
AlienStore::AlienStore(const std::string& type,
                       const std::string& path,
                       const ConfigValues& values)
  : type(type),
    path{path},
    values(values),
    op_gates()
{
}

// 资源的异步收尾由 umount 和 stop 完成，析构体不再发起操作。
AlienStore::~AlienStore()
{
}

// 在当前反应器上建立传统存储环境，再开放各分片的提交入口。
seastar::future<uint32_t> AlienStore::start()
{
  // 日志线程和工作线程都要继承屏蔽设置，故在创建上下文前进入作用域。
  SeastarSignalsBlocker signals_blocker;  // covers the log thread + thread pool
  // 为传统后端建立 OSD 上下文，日志工厂接入 Crimson 的日志系统。
  cct = std::make_unique<CephContext>(
    CEPH_ENTITY_TYPE_OSD,
    CephContext::create_options { CODE_ENVIRONMENT_UTILITY, 0,
      [](const ceph::logging::SubsystemMap* subsys_map) {
	// 记住当前分片，以便传统日志线程把整批消息送回这里。
	return new ceph::logging::CnLog(subsys_map, seastar::engine().alien(), seastar::this_shard_id());
      }
    }
  );
  // 向依赖全局上下文的传统代码公开借用指针，所有权仍在适配器。
  g_ceph_context = cct.get();
  // 先装入启动配置，再启动日志线程和创建存储后端。
  cct->_conf.set_config_values(values);
  cct->_log->start();

  // 把类型和目录交给 ObjectStore 工厂，例如 bluestore 在这里创建 BlueStore。
  store = ObjectStore::create(cct.get(), type, path);
  // 工厂返回空指针说明类型不受支持，直接终止启动。
  if (!store) {
    ceph_abort_msgf("unsupported objectstore type: %s", type.c_str());
  }
  /*
   * crimson_bluestore_cpu_set must be set for optimal performance.
   * Otherwise, no CPU pinning will take place.
  */
  // 默认不指定 CPU 集合，工作线程沿用已有亲和性。
  std::optional<seastar::resource::cpuset> alien_thread_cpu_cores;

  // 只有配置串非空才解析核列表，空串不会被当作空的可用核集合。
  if (std::string conf_cpu_cores =
        get_conf<std::string>("crimson_bluestore_cpu_set");
      !conf_cpu_cores.empty()) {
    logger().debug("{} using crimson_bluestore_cpu_set", __func__);
    alien_thread_cpu_cores =
      seastar::resource::parse_cpuset(conf_cpu_cores);
  }

  // 线程数决定集合哈希的目标队列数，提交路径要求其非零。
  const auto num_threads =
    get_conf<uint64_t>("crimson_bluestore_num_threads");
  // 创建工作线程并给出总提交额度基数，池内还会按反应器数向上取整。
  tp = std::make_unique<crimson::os::ThreadPool>(num_threads, 128, alien_thread_cpu_cores);
  // 等待各分片提交门和额度就绪，再把反应器数量返回给上层。
  return tp->start().then([]() {
    return seastar::make_ready_future<uint32_t>(seastar::this_smp_shard_count());
  });
}

// 正常关闭时先由上层完成卸载，这里负责销毁后端并停池。
seastar::future<> AlienStore::stop()
{
  // 线程池尚未建立时无法投递清理任务，直接返回已完成状态。
  if (!tp) {
    // not really started yet
    return seastar::now();
  }
  // 在仍能接收任务时安排销毁，不让后端析构阻塞反应器。
  return tp->submit([this] {
    // 先释放仍可能使用配置和日志的后端，再销毁上下文。
    store.reset();
    cct.reset();
    // 上下文已销毁，清掉全局借用指针。
    g_ceph_context = nullptr;

  }).then([this] {
    // 销毁任务回到提交分片后再关池，避免任务等待自身退出。
    return tp->stop();
  });
}

// 存在性检查也计入卸载前需要排空的操作。
AlienStore::base_errorator::future<bool>
AlienStore::exists(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
    // 闭包按值保留对象标识和集合引用，直到工作线程完成查询。
    return op_gates.simple_dispatch("exists", [=, this] {
        // 按集合标识选工作线程，同一集合的这类请求进入同一队列。
        return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this] {
            auto c = static_cast<AlienCollection*>(ch.get());
            // 底层只接收句柄和对象标识，直接把布尔结果交给调用者。
            return store->exists(c->collection, oid);
        });
    });
}

// 在线程池执行阻塞挂载，把传统返回码转换成挂载接口的结果。
AlienStore::mount_ertr::future<> AlienStore::mount()
{
  logger().debug("{}", __func__);
  // 只有 start 建立线程池后才能投递挂载任务。
  assert(tp);
  return tp->submit([this] {
    return store->mount();
  }).then([] (const int r) -> mount_ertr::future<> {
    // 非零返回按负错误码处理，取反后保留通用错误类别。
    if (r != 0) {
      return crimson::stateful_ec{
        std::error_code(-r, std::generic_category()) };
    } else {
      // 只有底层挂载返回零才报告成功。
      return mount_ertr::now();
    }
  });
}

// 分片请求排空后，在普通线程断开缓存的集合句柄并卸载存储。
seastar::future<> AlienStore::umount()
{
  logger().info("{}", __func__);
  // 未创建线程池时跳过卸载，允许启动早期走关闭路径。
  if (!tp) {
    // not really started yet
    return seastar::now();
  }
  // 逐分片关闭操作门，已进入门的事务还要等提交回调完成。
  return op_gates.close_all().then([this] {
    // 将句柄释放和阻塞卸载安排在同一个工作任务中。
    return tp->submit([this] {
      {
	// 与创建和打开时的缓存更新互斥，遍历期间不能插入或替换表项。
	std::lock_guard l(coll_map_lock);
	// 逐个修改共享包装对象，即使上层还持有引用也能在这里释放底层句柄。
	for (auto [cid, ch]: coll_map) {
	  static_cast<AlienCollection*>(ch.get())->collection.reset();
	}
	// 先断开所有底层引用，再清除缓存自身持有的包装对象。
	coll_map.clear();
      }
      // 离开缓存锁的作用域后才进入可能阻塞的后端卸载。
      return store->umount();
    }).then([] (int r) {
      // 此处以断言检查卸载结果，没有把非零返回转换为可重试错误。
      assert(r == 0);
      return seastar::now();
    });
  });
}

// 用调用方指定的标识初始化后端，并把格式化失败交还调用者。
AlienStore::mkfs_ertr::future<> AlienStore::mkfs(uuid_d osd_fsid)
{
  logger().debug("{}", __func__);
  // 必须在工作线程执行 mkfs 前设置标识，供后端创建存储时使用。
  store->set_fsid(osd_fsid);
  assert(tp);
  // 格式化可能阻塞，在线程池执行后才回到反应器解释结果。
  return tp->submit([this] {
    return store->mkfs();
  }).then([] (int r) -> mkfs_ertr::future<> {
    // 把后端负错误码转成带类别的错误，调用方可据此区分失败原因。
    if (r != 0) {
      return crimson::stateful_ec{
        std::error_code(-r, std::generic_category()) };
    } else {
      // 零返回表示本次初始化已完成。
      return mkfs_ertr::now();
    }
  });
}

// 按对象排序范围读取一批标识，同时保留下批的起点。
seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>>
AlienStore::list_objects(CollectionRef ch,
                        const ghobject_t& start,
                        const ghobject_t& end,
                        uint64_t limit,
			uint32_t op_flags) const
{
  logger().debug("{}", __func__);
  assert(tp);
  // 让结果向量和续读位置活过工作线程写入及反应器取回两个阶段。
  return do_with_op_gate(std::vector<ghobject_t>(), ghobject_t(),
                         [=, this] (auto &objects, auto &next) {
    // 将枚举排到集合对应的工作队列，两个输出参数按引用共享。
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()),
      [=, this, &objects, &next] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // honour the caller's limit: a caller that asks for a whole range
      // (i.e. passes "no limit") does not continue from 'next'.
      // 数量上限以对象个数计，先截到 int 的最大值再收窄，避免大值变成负数。
      const int max = static_cast<int>(std::min<uint64_t>(
        limit, std::numeric_limits<int>::max()));
      // 由后端枚举包含 start 但不含 end 的范围，并填写下一次的起点。
      return store->collection_list(c->collection, start, end,
                                    max, &objects, &next);
    }).then([&objects, &next] (int r) {
      // 断言枚举成功后把对象列表和续读位置一起移交，不在这里自动翻页。
      assert(r == 0);
      return seastar::make_ready_future<
	std::tuple<std::vector<ghobject_t>, ghobject_t>>(
	  std::move(objects), std::move(next));
    });
  });
}

// 为将要创建的集合预取句柄，真正创建仍需提交含创建操作的事务。
seastar::future<CollectionRef> AlienStore::create_new_collection(const coll_t& cid)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 创建前尚无集合包装对象，直接选一个工作线程取得底层句柄。
  return tp->submit([this, cid] {
    ObjectStore::CollectionHandle c = store->create_new_collection(cid);
    // 在工作线程纳入缓存，后续事务使用同一包装对象。
    return get_alien_coll_ref(std::move(c));
  });
}

// 打开已有集合时保留底层返回空句柄的语义。
seastar::future<CollectionRef> AlienStore::open_collection(const coll_t& cid)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 按值保存集合标识，避免工作线程使用已失效的调用参数。
  return tp->submit([this, cid] {
    ObjectStore::CollectionHandle c = store->open_collection(cid);
    // 空句柄不能读取集合标识，直接返回空引用且不写缓存。
    if (!c) {
      return CollectionRef{};
    } else {
      // 成功打开后复用已有包装对象，必要时刷新底层句柄。
      return get_alien_coll_ref(std::move(c));
    }
  });
}

// 将传统后端列出的集合转换为统一的集合定位信息。
seastar::future<std::vector<coll_core_t>> AlienStore::list_collections()
{
  logger().debug("{}", __func__);
  assert(tp);

  // 由操作门跟踪枚举过程，临时向量保留到结果转换完成。
  return do_with_op_gate(std::vector<coll_t>{}, [this] (auto &ls) {
    return tp->submit([this, &ls] {
      // 在工作线程填入所有集合标识，不逐个打开集合。
      return store->list_collections(ls);
    }).then([&ls] (int r) -> seastar::future<std::vector<coll_core_t>> {
      // 断言底层枚举成功后才按实际数量准备输出。
      assert(r == 0);
      std::vector<coll_core_t> ret;
      ret.resize(ls.size());
      // 逐项保留集合标识，用两个空标记表示没有指定核心和存储索引。
      std::transform(
        ls.begin(), ls.end(), ret.begin(),
        [](auto p) { return std::make_pair(p, std::make_pair(NULL_CORE, NULL_STORE_INDEX)); });
      // 把转换后的列表移交给调用分片，原始标识列表随作用域释放。
      return seastar::make_ready_future<std::vector<coll_core_t>>(std::move(ret));
    });
  });
}

// 把池选项应用到已取得的集合句柄上。
seastar::future<> AlienStore::set_collection_opts(CollectionRef ch,
                                      const pool_opts_t& opts)
{
  logger().debug("{}", __func__);
  assert(tp);

  // 按值捕获选项和集合引用，将设置操作投给集合对应的工作线程。
  return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this] {
    auto c = static_cast<AlienCollection*>(ch.get());
    return store->set_collection_opts(c->collection, opts);
  }).then([] (int r) {
    // 这里只用断言检查后端状态，返回链不携带整数结果。
    assert(r==0);
    return seastar::now();
  });
}

// 把同步对象读取转换为携带缓冲链或指定读错误的异步结果。
AlienStore::read_errorator::future<ceph::bufferlist>
AlienStore::read(CollectionRef ch,
                 const ghobject_t& oid,
                 uint64_t offset,
                 size_t len,
                 uint32_t op_flags)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 让输出缓冲链随操作一起存活，避免工作线程写入已退出的栈帧。
  return do_with_op_gate(ceph::bufferlist{}, [=, this] (auto &bl) {
    // 集合和对象标识随任务复制，工作线程只借用受保护的输出缓冲链。
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this, &bl] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 原样传入字节偏移、长度和读标志，BlueStore 将偏移和长度都为零解释为整对象读取。
      return store->read(c->collection, oid, offset, len, bl, op_flags);
    }).then([&bl] (int r) -> read_errorator::future<ceph::bufferlist> {
      // 集合或对象不存在时返回缺失错误，区别于成功读到零字节。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else if (r == -EIO) {
        // 输入输出错误单独通知调用方，不把已有缓冲内容当作成功结果。
        return crimson::ct_error::input_output_error::make();
      } else {
        // 其余返回值不再检查，交付实际缓冲链而非整数读长。
        return read_errorator::make_ready_future<ceph::bufferlist>(
          std::move(bl));
      }
    });
  });
}

// 把同一对象的多个字节区间一次交给后端读取。
AlienStore::read_errorator::future<ceph::bufferlist>
AlienStore::readv(CollectionRef ch,
		  const ghobject_t& oid,
		  interval_set<uint64_t>& m,
		  uint32_t op_flags)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 操作作用域只托管输出缓冲链，输入区间集合仍由调用方持有。
  return do_with_op_gate(ceph::bufferlist{},
    [this, ch, oid, &m, op_flags](auto& bl) {
    // 两层闭包都借用区间集合，请求结束前调用方不能销毁或改写它。
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()),
      [this, ch, oid, &m, op_flags, &bl] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 由后端按区间读取并填充同一缓冲链，保留调用方的读标志。
      return store->readv(c->collection, oid, m, bl, op_flags);
    }).then([&bl](int r) -> read_errorator::future<ceph::bufferlist> {
      // 集合或对象缺失时不交付区间数据。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else if (r == -EIO) {
        // 区间读取遇到输入输出错误时返回独立错误类型。
        return crimson::ct_error::input_output_error::make();
      } else {
        // 其余情况直接移交缓冲链，空区间也可以得到空结果。
        return read_errorator::make_ready_future<ceph::bufferlist>(
	  std::move(bl));
      }
    });
  });
}

// 读取单个扩展属性时分别保留对象缺失和属性缺失的含义。
AlienStore::get_attr_errorator::future<ceph::bufferlist>
AlienStore::get_attr(CollectionRef ch,
                     const ghobject_t& oid,
                     std::string_view name,
		     uint32_t op_flags) const
{
  logger().debug("{}", __func__);
  assert(tp);
  // 在异步排队前复制属性名内容，让字符串和输出值都活到查询完成。
  return do_with_op_gate(ceph::bufferlist{}, std::string{name},
                         [=, this] (auto &value, const auto& name) {
    // 工作线程借用上述两个对象，集合引用则随闭包持有。
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this, &value, &name] {
      // XXX: `name` isn't a `std::string_view` anymore! it had to be converted
      // to `std::string` for the sake of extending life-time not only of
      // a _ptr-to-data_ but _data_ as well. Otherwise we would run into a use-
      // after-free issue.
      auto c = static_cast<AlienCollection*>(ch.get());
      // 给传统接口传入以零结尾的名称，查询结果写入独立的属性值缓冲链。
      return store->getattr(c->collection, oid, name.c_str(), value);
    }).then([oid, &value](int r) -> get_attr_errorator::future<ceph::bufferlist> {
      // 对象不存在时没有可供查找的属性集合。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else if (r == -ENODATA) {
        // 对象存在但未设置指定属性时返回无数据错误。
        return crimson::ct_error::enodata::make();
      } else {
        // 除上述两种错误外直接交付属性值，空值本身不代表属性缺失。
        return get_attr_errorator::make_ready_future<ceph::bufferlist>(
          std::move(value));
      }
    });
  });
}

// 一次查询对象的全部扩展属性，无需逐个名称往返线程池。
AlienStore::get_attrs_ertr::future<AlienStore::attrs_t>
AlienStore::get_attrs(CollectionRef ch,
                      const ghobject_t& oid,
		      uint32_t op_flags)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 在操作作用域内保留属性表供工作线程按引用填充。
  return do_with_op_gate(attrs_t{}, [=, this] (auto &aset) {
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this, &aset] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 底层调用填表后把状态码送回反应器，未传递操作标志。
      const auto r = store->getattrs(c->collection, oid, aset);
      return r;
    }).then([&aset] (int r) -> get_attrs_ertr::future<attrs_t> {
      // 只把对象缺失转换成错误，已有对象的空属性表可以正常返回。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else {
        // 其余返回码走同一分支，将整张表移出临时作用域。
        return get_attrs_ertr::make_ready_future<attrs_t>(std::move(aset));
      }
    });
  });
}

// 按给定键集合查询对象映射，返回命中键及其对应值。
auto AlienStore::omap_get_values(CollectionRef ch,
                                 const ghobject_t& oid,
                                 const set<string>& keys,
				 uint32_t op_flags)
  -> read_errorator::future<omap_values_t>
{
  logger().debug("{}", __func__);
  assert(tp);
  // 输出表由异步作用域托管，待查键集合按值随任务传递。
  return do_with_op_gate(omap_values_t{}, [=, this] (auto &values) {
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this, &values] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 按传统接口要求转换输出表指针，由后端直接写入命中结果。
      return store->omap_get_values(c->collection, oid, keys,
		                    reinterpret_cast<map<string, bufferlist>*>(&values));
    }).then([&values] (int r) -> read_errorator::future<omap_values_t> {
      // 对象不存在时返回缺失错误，和查询没有命中任何键分开。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else {
        // 其他返回值要求为零，通过断言后才移交键值表。
        assert(r == 0);
        return read_errorator::make_ready_future<omap_values_t>(
	  std::move(values));
      }
    });
  });
}

// 将传统后端的迭代返回码转换成上层可用的停止标志。
AlienStore::read_errorator::future<ObjectStore::omap_iter_ret_t>
AlienStore::omap_iterate(CollectionRef ch,
                         const ghobject_t &oid,
                         ObjectStore::omap_iter_seek_t start_from,
                         omap_iterate_cb_t callback,
                         uint32_t op_flags,
			 omap_iterate_conf_t on_conflict)
{
  logger().debug("{} with_start", __func__);
  assert(tp);
  // 保留起点和访问回调，这条路径没有转发冲突回调或操作标志。
  return do_with_op_gate(oid, [ch, start_from, callback, this] (auto& oid) {
    // 访问回调在集合对应的工作线程运行，BlueStore 持锁期间不能重入同集合操作。
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [ch, oid, start_from, callback, this] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 起点的下界模式包含相等键，上界模式则跳过相等键。
      return store->omap_iterate(
        c->collection, oid, start_from, callback);
    }).then([] (int r)
      -> read_errorator::future<ObjectStore::omap_iter_ret_t> {
      // 对象缺失时返回错误，不能当成遍历到末尾。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else {
        // 这里约定整数一表示访问回调要求提前停止。
        if (r == 1) {
          return read_errorator::make_ready_future<ObjectStore::omap_iter_ret_t>(ObjectStore::omap_iter_ret_t::STOP);
        } else {
          // 其余返回值一律映射为 NEXT，没有再区分其他负错误码。
          return read_errorator::make_ready_future<ObjectStore::omap_iter_ret_t>(ObjectStore::omap_iter_ret_t::NEXT);
        }
      }
    });
  });
}

// 上层已抽走原事务回调，本层用独立的提交回调衔接传统后端与反应器。
seastar::future<> AlienStore::do_transaction_no_callbacks(
  CollectionRef ch,
  ceph::os::Transaction&& txn)
{
  logger().debug("{}", __func__);
  // 先记下发起请求的反应器分片，后端回调可能来自普通线程。
  auto id = seastar::this_shard_id();
  // 为这笔事务单独创建完成信号，线程池任务结束时它可能仍未就绪。
  auto done = seastar::promise<>();
  // 事务和完成信号一起移入操作作用域，卸载必须等到返回链结束。
  return do_with_op_gate(
    std::move(txn),
    std::move(done),
    [this, ch, id] (auto &txn, auto &done) {
	// 从共享包装对象取得集合级提交锁，避免同一集合并行进入入队过程。
	AlienCollection* alien_coll = static_cast<AlienCollection*>(ch.get());
        // moving the `ch` is crucial for buildability on newer S* versions.
	// 锁内只等待线程池的入队调用返回，后续等待提交不会占住这把锁。
	return alien_coll->with_lock([this, ch=std::move(ch), id, &txn, &done] {
	  assert(tp);
	  // 按集合哈希选择工作队列，在反应器上先取得跨线程回送入口。
	  return tp->submit(ch->get_cid().hash_to_shard(tp->size()),
	    [this, ch, id, &txn, &done, &alien=seastar::engine().alien()] {
	    // 移交事务前注册回调，确保即使后端很快提交也能唤醒原分片。
	    txn.register_on_commit(new OnCommit(id, done, alien, txn));
	    auto c = static_cast<AlienCollection*>(ch.get());
	    // 把事务所有权交给底层，返回码只反映这次入队调用的结果。
	    return store->queue_transaction(c->collection, std::move(txn));
	  });
	}).then([&done] (int r) {
	  // 入队非零只由断言检查，这里没有重试或替代的提交通知。
	  assert(r == 0);
	  // 锁已释放，等 OnCommit 在原分片兑现信号，若通知先到则可直接完成。
	  return done.get_future();
	});
    });
}

seastar::future<> AlienStore::inject_data_error(const ghobject_t& o)
{
  logger().debug("{}", __func__);
  assert(tp);
  return op_gates.simple_dispatch("inject_data_error", [=, this] {
    return tp->submit([o, this] {
      return store->inject_data_error(o);
    });
  });
}

seastar::future<> AlienStore::inject_mdata_error(const ghobject_t& o)
{
  logger().debug("{}", __func__);
  assert(tp);
  return op_gates.simple_dispatch("inject_mdata_error", [=, this] {
    return tp->submit([o, this] {
      return store->inject_mdata_error(o);
    });
  });
}

// 把存储级元数据写入交给普通线程，操作完成前阻止卸载越过此请求。
seastar::future<> AlienStore::write_meta(const std::string& key,
                                         const std::string& value)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 将键和值按值带入操作门，避免排队后再访问调用方的字符串。
  return op_gates.simple_dispatch("write_meta", [=, this] {
    return tp->submit([=, this] {
      // 元数据不依附集合，任一工作线程都可调用后端写接口。
      return store->write_meta(key, value);
    }).then([] (int r) {
      // 只以断言检查写入结果，调用方收到的完成信号不携带错误码。
      assert(r == 0);
      return seastar::make_ready_future<>();
    });
  });
}

// 读取存储元数据时保留后端返回码，便于区分失败和空字符串。
seastar::future<std::tuple<int, std::string>>
AlienStore::read_meta(const std::string& key)
{
  logger().debug("{}", __func__);
  assert(tp);
  // 操作门覆盖异步查询，键名随闭包复制到工作线程。
  return op_gates.simple_dispatch("read_meta", [this, key] {
    return tp->submit([key, this] {
      std::string value;
      // 后端在当前任务的局部字符串中填写结果。
      int r = store->read_meta(key, &value);
      // 负返回表示读取失败，清掉可能残留的部分内容。
      if (r < 0) {
        value.clear();
      }
      // 将状态码和值一起带回反应器，不丢失失败原因。
      return std::make_pair(r, value);
    }).then([] (auto entry) {
      // 把工作线程返回的值对转换为上层约定的元组。
      return seastar::make_ready_future<std::tuple<int, std::string>>(
        std::move(entry));
    });
  });
}

// 直接从已创建的后端取得存储标识，不经过工作队列。
uuid_d AlienStore::get_fsid() const
{
  logger().debug("{}", __func__);
  return store->get_fsid();
}

// 查询全局空间占用，让同步统计工作在普通线程完成。
seastar::future<store_statfs_t> AlienStore::stat() const
{
  logger().info("{}", __func__);
  assert(tp);
  // 统计结构活到异步返回，卸载会等待此次查询。
  return do_with_op_gate(store_statfs_t{}, [this] (store_statfs_t &st) {
    return tp->submit([this, &st] {
      // 只请求容量统计，空指针表示不接收后端告警列表。
      return store->statfs(&st, nullptr);
    }).then([&st] (int r) {
      // 以断言检查状态后移交统计结构，不向上层转交原始返回码。
      assert(r == 0);
      return seastar::make_ready_future<store_statfs_t>(std::move(st));
    });
  });
}

// 按指定池查询空间用量，接口只返回统计结构。
seastar::future<store_statfs_t> AlienStore::pool_statfs(int64_t pool_id) const
{
  logger().info("{}", __func__);
  assert(tp);
  // 复制池编号并托管结果结构，避免异步写入调用者的栈。
  return do_with_op_gate(store_statfs_t{}, [this, pool_id] (store_statfs_t &st) {
    return tp->submit([this, pool_id, &st]{
      // 给后端提供是否按池统计对象映射的输出位置，任务返回后不再使用该标志。
      bool per_pool_omap_stats = false;
      return store->pool_statfs(pool_id, &st, &per_pool_omap_stats);
    }).then([&st] (int r) {
      // 断言查询成功后只将池统计结果移交等待者。
      assert(r==0);
      return seastar::make_ready_future<store_statfs_t>(std::move(st));
    });
  });
}

// 对上层统一报告属性名长度上限为 256，不向具体后端查询。
unsigned AlienStore::get_max_attr_name_length() const
{
  logger().info("{}", __func__);
  return 256;
}

// 挂载后最小分配单元保持不变，可直接读取其字节数。
uint64_t AlienStore::get_min_alloc_size() const
{
  // set when the store is mounted, and constant from then on: no need
  // to go through the thread pool
  return store->get_min_alloc_size();
}

// 对指定对象查询状态，返回结构与全局空间统计使用的类型不同。
AlienStore::stat_ertr::future<struct stat> AlienStore::stat(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(tp);
  // 先将状态结构清零，再把它保留到工作线程完成填充。
  return do_with_op_gate((struct stat){}, [this, ch, oid](auto& st) {
    // 按集合路由查询，底层 stat 调用没有传入操作标志。
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [this, ch, oid, &st] {
      auto c = static_cast<AlienCollection*>(ch.get());
      return store->stat(c->collection, oid, &st);
    }).then([&st](int r) -> stat_ertr::future<struct stat> {
      // 对象缺失时明确返回错误，避免把空结构误当作零长度对象。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      }
      // 其余状态码未另行判断，直接返回当前结构内容。
      return stat_ertr::make_ready_future<struct stat>(st);
    });
  });
}

// 从传统后端异步获取默认设备类别。
seastar::future<std::string> AlienStore::get_default_device_class()
{
  logger().debug("{}", __func__);
  assert(tp);
  // 查询不绑定集合，进入操作门后由任一工作线程执行。
  return op_gates.simple_dispatch("get_default_device_class", [=, this] {
    return tp->submit([=, this] {
      return store->get_default_device_class();
    }).then([] (std::string device_class) {
      // 将后端给出的类别字符串交回发起分片。
      return seastar::make_ready_future<std::string>(device_class);
    });
  });
}

// 单独取回对象映射头，区分对象缺失与后端意外失败。
auto AlienStore::omap_get_header(CollectionRef ch,
                                 const ghobject_t& oid,
				 uint32_t op_flags)
  -> get_attr_errorator::future<ceph::bufferlist>
{
  assert(tp);
  // 头部缓冲链由操作作用域持有，工作线程通过引用写入。
  return do_with_op_gate(ceph::bufferlist(), [=, this](auto& bl) {
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this, &bl] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 后端只需集合和对象标识，不涉及键范围或迭代回调。
      return store->omap_get_header(c->collection, oid, &bl);
    }).then([&bl](int r) -> get_attr_errorator::future<ceph::bufferlist> {
      // 对象缺失是允许向上层报告的错误。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else if (r < 0) {
        // 其余负返回被视为不可能发生，记录错误后终止进程。
        logger().error("omap_get_header: {}", r);
        ceph_abort_msg("impossible");
      } else {
        // 非负返回时交付头部内容，允许结果为空。
        return get_attr_errorator::make_ready_future<ceph::bufferlist>(
	  std::move(bl));
      }
    });
  });
}

// 查询对象数据所在的逻辑区间，这里不执行空间回收。
AlienStore::read_errorator::future<std::map<uint64_t, uint64_t>> AlienStore::fiemap(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags)
{
  assert(tp);
  // 输出表以字节偏移为键、区间字节数为值，保留到异步查询结束。
  return do_with_op_gate(std::map<uint64_t, uint64_t>(), [=, this](auto& destmap) {
    return tp->submit(ch->get_cid().hash_to_shard(tp->size()), [=, this, &destmap] {
      auto c = static_cast<AlienCollection*>(ch.get());
      // 按给定偏移和长度请求后端填表，不读取区间中的对象内容。
      return store->fiemap(c->collection, oid, off, len, destmap);
    }).then([&destmap](int r)
      -> read_errorator::future<std::map<uint64_t, uint64_t>> {
      // 对象不存在时返回错误，不能把它解释成没有数据区间。
      if (r == -ENOENT) {
        return crimson::ct_error::enoent::make();
      } else {
        // 其他返回值不作额外检查，直接把区间表移给调用者。
        return read_errorator::make_ready_future<std::map<uint64_t, uint64_t>>(
          std::move(destmap));
      }
    });
  });
}

// 在工作线程把非空底层句柄归入按集合标识共享的包装对象。
CollectionRef AlienStore::get_alien_coll_ref(ObjectStore::CollectionHandle c) {
  // 查找与插入共用同一临界区，避免并发打开同一集合时产生两把提交锁。
  std::lock_guard l(coll_map_lock);
  CollectionRef ch;
  // 用底层句柄自带的集合标识查表，和卸载时的清表操作互斥。
  auto cp = coll_map.find(c->cid);
  if (cp == coll_map.end()) {
    // 首次见到该标识时创建包装对象，同时保存底层句柄。
    ch = new AlienCollection(c);
    // 缓存额外持有强引用，防止调用方释放引用时连带析构底层句柄。
    coll_map[c->cid] = ch;
  } else {
    // 命中时复用原包装对象，让已有引用和新引用共享相同的提交锁。
    ch = cp->second;
    auto ach = static_cast<AlienCollection*>(ch.get());
    // 同一标识可能对应新的底层句柄，仅在句柄变化时替换并释放旧引用。
    if (ach->collection != c) {
      ach->collection = c;
    }
  }
  // 返回共享引用，离开函数时自动释放缓存锁。
  return ch;
}

}
