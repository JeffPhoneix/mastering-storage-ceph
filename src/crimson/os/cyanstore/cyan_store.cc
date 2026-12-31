// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cyan_store.h"

#include <boost/algorithm/string/trim.hpp>
#include <fmt/format.h>
#include <fmt/ostream.h>

#include "common/JSONFormatter.h"
#include "common/safe_io.h"
#include "include/uuid_fmt.h"
#include "os/Transaction.h"

#include "crimson/common/buffer_io.h"
#include "crimson/common/config_proxy.h"
#include "crimson/common/perf_counters_collection.h"
#include "cyan_collection.h"
#include "cyan_object.h"

namespace {
  seastar::logger& logger() {
    return crimson::get_logger(ceph_subsys_cyanstore);
  }
}

using std::string;
using crimson::common::local_conf;

namespace crimson::os {

// 分片以侵入式引用临时持有正在访问的对象。
using ObjectRef = boost::intrusive_ptr<Object>;

// 工厂只传入数据目录，实际分片在启动后建立。
CyanStore::CyanStore(const std::string& path)
  : path{path}
{}

// 析构不触发异步卸载，文件保存依赖显式调用。
CyanStore::~CyanStore() = default;

// 用不同的静态消息区分初始化和挂载中的失败原因。
template <const char* MsgV>
struct singleton_ec : std::error_code {
  // 各消息共用固定数值，具体说明由错误类别提供。
  singleton_ec()
    : error_code(42, this_error_category{}) {
  };
private:
  // 错误类别通过模板参数取得该失败点的文本。
  struct this_error_category : std::error_category {
    // 为这一组固定消息提供统一类别名。
    const char* name() const noexcept final {
      // XXX: we could concatenate with MsgV at compile-time but the burden
      // isn't worth the benefit.
      return "singleton_ec";
    }
    // 仅接受构造时使用的固定错误值，返回对应消息。
    std::string message([[maybe_unused]] const int ev) const final {
      assert(ev == 42);
      return MsgV;
    }
  };
};

namespace fs = std::filesystem;
// 启动前根据目录里已有的集合清单推断存储分片数。
seastar::future<> CyanStore::get_shard_nums()
{
  // 每次探测从零开始，避免重复累计旧值。
  store_shard_nums = 0;
  // 只扫描数据目录的直接子项，以文件名判断是否计数。
  for (const auto& entry : fs::directory_iterator(path)) {
    const std::string filename = entry.path().filename().string();
    // 这里只匹配前缀，不解析后缀编号或检查编号是否连续。
    if (filename.rfind("collections", 0) == 0) {
      store_shard_nums++;
    }
  }
  // 没有任何清单时为每个运行核预设一个分片。
  if (store_shard_nums == 0) {
    // If no collections files found, assume seastar::this_smp_shard_count() shards
    store_shard_nums = seastar::this_smp_shard_count();
  }
  return seastar::make_ready_future<>();
}

// 主核先确定总分片数，再启动所有核的分片容器。
seastar::future<uint32_t> CyanStore::start()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 探测完成后才能按当前核数分配槽位。
  return get_shard_nums().then([this] {
    // 向上取整使各核拥有相同数量的槽位，末组可能不满。
    auto num_shard_services = (store_shard_nums + seastar::this_smp_shard_count() - 1 ) / seastar::this_smp_shard_count();
    logger().info("store_shard_nums={} seastar::smp={}, num_shard_services={}", store_shard_nums, seastar::this_smp_shard_count(), num_shard_services);
    // 将目录和实际分片总数传给各核构造函数。
    return shard_stores.start(num_shard_services, path, store_shard_nums);
  }).then([this] {
    logger().debug("CyanStore started with {} shard stores", store_shard_nums);
    // 等服务启动完成才返回分片总数，排除补齐的槽位。
    return seastar::make_ready_future<uint32_t>(store_shard_nums);
  });
}

// 停止分核服务，调用方需另行安排卸载写出。
seastar::future<> CyanStore::stop()
{
  logger().debug("stopping shard stores");
  return shard_stores.stop();
}

// 主核等待各核分别完成自己的挂载序列。
CyanStore::mount_ertr::future<> CyanStore::mount()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 各核只访问本地容器，核内按槽位逐个恢复。
  return shard_stores.invoke_on_all([](auto &local_store) {
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      // 分片返回的类型化挂载错误在此触发断言，没有本地重试。
      return mshard_store->mount().handle_error(
        crimson::ct_error::assert_all(
          "Invalid error in CyanStore::mount"
        ));
    });
  });
}

// 主核发起全核卸载，返回的异步结果覆盖各核写出过程。
seastar::future<> CyanStore::umount()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  return shard_stores.invoke_on_all([](auto &local_store) {
    // 同一核等前一个槽位卸载结束后再处理下一个。
    return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
      // 传回文件写出任务，使失败能沿调用链传播。
      return mshard_store->umount();
    });
  });
}

// 用两层求和把分片逻辑用量换算为全局可用容量。
seastar::future<store_statfs_t> CyanStore::stat() const
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  logger().debug("{}", __func__);

  // 先在每核汇总本地槽位，再把各核结果相加。
  return shard_stores.map_reduce0(
    [](const auto& local_store) {
      return seastar::map_reduce(
        local_store.mshard_stores.begin(),
        local_store.mshard_stores.end(),
        [](const auto& mshard_store) {
          // 非活动实例贡献零，活动实例按逻辑字节计数。
          return seastar::make_ready_future<uint64_t>(
            mshard_store->get_used_bytes()
          );
        },
        uint64_t{0},
        std::plus<uint64_t>()
      );
    },
    uint64_t{0},
    std::plus<uint64_t>()
  ).then([](uint64_t used_bytes) {
    store_statfs_t st;
    // 总容量取内存后端配置，不查询文件系统剩余空间。
    st.total = crimson::common::local_conf()
      .get_val<Option::size_t>("memstore_device_bytes");
    // 直接相减，未对用量超过配置容量的情形做饱和处理。
    st.available = st.total - used_bytes;
    return seastar::make_ready_future<store_statfs_t>(std::move(st));
  });
}

// 这里没有按池拆分记账，所有池都得到同一份全局统计。
seastar::future<store_statfs_t> CyanStore::pool_statfs(int64_t pool_id) const
{
  return stat();
}


// 在主核核验实例身份，成功后才继续初始化类型和分片清单。
CyanStore::mkfs_ertr::future<> CyanStore::mkfs(uuid_d new_osd_fsid)
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  static const char read_meta_errmsg[]{"read_meta"};
  static const char parse_fsid_errmsg[]{"failed to parse fsid"};
  static const char match_ofsid_errmsg[]{"unmatched osd_fsid"};
  // 先读现有标识，区分首次创建、读失败和重复初始化。
  return read_meta("fsid").then([=, this](auto&& ret) -> mkfs_ertr::future<> {
    auto& [r, fsid_str] = ret;
    // 只有文件不存在时才允许建立新标识。
    if (r == -ENOENT) {
      // 调用方传入全零值表示首次创建时随机生成。
      if (new_osd_fsid.is_zero()) {
        osd_fsid.generate_random();
      } else {
        // 指定了非零值时直接采用调用方提供的标识。
        osd_fsid = new_osd_fsid;
      }
      // 将选定的标识转为文本，写入完成后才进入下一阶段。
      return write_meta("fsid", fmt::format("{}", osd_fsid));
    // 其他读取错误不能当作空目录处理，向外返回带消息的错误。
    } else if (r < 0) {
      return crimson::stateful_ec{ singleton_ec<read_meta_errmsg>() };
    } else {
      logger().info("mkfs already has fsid {}", fsid_str);
      // 文件已存在时先解析，格式错误会阻止后续类型写入。
      if (!osd_fsid.parse(fsid_str.c_str())) {
        return crimson::stateful_ec{ singleton_ec<parse_fsid_errmsg>() };
      // 已有标识要求精确匹配，此处全零输入也不作通配。
      } else if (osd_fsid != new_osd_fsid) {
        logger().error("on-disk fsid {} != provided {}", osd_fsid, new_osd_fsid);
        return crimson::stateful_ec{ singleton_ec<match_ofsid_errmsg>() };
      } else {
        // 匹配只结束身份检查，后续仍会初始化空清单。
        return mkfs_ertr::now();
      }
    }
  }).safe_then([this]{
    // 前一步成功才记录后端类型，失败不会撤销已写入的标识。
    return write_meta("type", "cyanstore");
  }).safe_then([this] {
    // 类型写完后让各核分别初始化本地槽位。
    return shard_stores.invoke_on_all([](auto &local_store) {
      return seastar::do_for_each(local_store.mshard_stores, [](auto& mshard_store) {
        // 等每个分片的清单写入完成再继续本核序列。
        return mshard_store->mkfs();
      });
    });
  });
}

// 由当前核号和核内下标共同决定实例是否对应实际分片。
CyanStore::Shard::Shard(
  std::string path,
  uint32_t store_shard_nums,
  store_index_t store_index)
  : path(path),
    store_index(store_index)
{
  // 核内下标必须小于总数，但仍需检查组合后的全局编号。
  ceph_assert(store_index < store_shard_nums);
  // 将越过总数的补齐槽位置为非活动，后续遍历可直接跳过。
  if (store_active = is_shard_store_active(store_index, store_shard_nums); !store_active) {
    logger().info("store_index {} is out of range - inactivating this store shard, store_shard_nums {}", store_index, store_shard_nums);
  }

}

// 初始化活动分片的空清单，写文件时会截断同名旧文件。
seastar::future<> CyanStore::Shard::mkfs()
{
  // 补齐槽位无对应文件，直接报告完成。
  if (!store_active) {
    return seastar::now();
  }
  // 此处后缀只用核号，核内下标非零时与挂载使用的编号不同。
  std::string fn =
    path + "/collections" + std::to_string(seastar::this_shard_id());
  ceph::bufferlist bl;
  std::set<coll_t> collections;
  // 空集合也要编码条目数，供挂载按相同格式解码。
  ceph::encode(collections, bl);
  // 把缓冲链交给异步文件写入，返回结果包含输出流关闭。
  return crimson::write_file(std::move(bl), fn);
}

// 集合路由项由集合标识及其核号、核内下标组成。
using coll_core_t = FuturizedStore::coll_core_t;
// 在主核收集所有分片的集合位置，不重新排列或去重。
seastar::future<std::vector<coll_core_t>>
CyanStore::list_collections()
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 外层归并各核结果，内层从本核每个槽位取得集合列表。
  return shard_stores.map_reduce0(
    [](auto& local_store) {
    // For each local store, collect all collections from its mshard_stores
    return seastar::map_reduce(
      local_store.mshard_stores.begin(),
      local_store.mshard_stores.end(),
      [](auto& mshard_store) {
        // 每个分片在本核生成带位置的条目，停用槽位返回空列表。
        return mshard_store->list_collections();
      },
      std::vector<coll_core_t>(),  // Initial empty vector
      [](auto&& merged, auto&& result) {  // Reduction function
        // 依次追加分片结果并把向量移交给下一轮归并。
        merged.insert(merged.end(), result.begin(), result.end());
        return std::move(merged);
      }
    );
    },
    std::vector<coll_core_t>(),  // Initial empty vector for final reduction
    [](auto&& total, auto&& shard_result) {  // Final reduction function
      // 将每核汇总结果追加到全局列表，保留原路由信息。
      total.insert(total.end(), shard_result.begin(), shard_result.end());
      return std::move(total);
    }
  ).then([](auto all_collections) {
    // 所有核完成后把最终向量移交给调用者。
    return seastar::make_ready_future<std::vector<coll_core_t>>(std::move(all_collections));
  });
}

// 内存后端返回空设备类别，不根据数据目录推断介质。
seastar::future<std::string>
CyanStore::get_default_device_class()
{
  return seastar::make_ready_future<std::string>("");
}

// 挂载先读取所属分片的清单，再按清单恢复集合内容。
CyanStore::mount_ertr::future<> CyanStore::Shard::mount()
{
  // 非活动槽位无需访问磁盘。
  if (!store_active) {
    return mount_ertr::now();
  }
  static const char read_file_errmsg[]{"read_file"};
  ceph::bufferlist bl;
  // 核号加上核数乘以核内下标，得到跨核唯一的分片后缀。
  std::string fn =
    path + "/collections" + std::to_string(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index);
  std::string err;
  // 同步读取清单失败就返回挂载错误，不将缺失文件当作空集合。
  if (int r = bl.read_file(fn.c_str(), &err); r < 0) {
    return crimson::stateful_ec{ singleton_ec<read_file_errmsg>() };
  }

  std::set<coll_t> collections;
  auto p = bl.cbegin();
  // 从清单解出集合标识，未被列出的文件不会参与恢复。
  ceph::decode(collections, p);

  // 每个集合文件使用与清单相同的分片后缀。
  for (auto& coll : collections) {
    std::string fn = fmt::format("{}/{}{}", path, coll,
      std::to_string(seastar::this_shard_id() + seastar::this_smp_shard_count() * store_index));
    ceph::bufferlist cbl;
    // 任一文件读失败立即结束，先前登记的集合和用量不会回滚。
    if (int r = cbl.read_file(fn.c_str(), &err); r < 0) {
      return crimson::stateful_ec{ singleton_ec<read_file_errmsg>() };
    }
    // 用清单中的标识构造空集合，文件内容只负责恢复其内部状态。
    boost::intrusive_ptr<Collection> c{new Collection{coll}};
    auto p = cbl.cbegin();
    // 解码完成后才把当前集合放入正式表。
    c->decode(p);
    coll_map[coll] = c;
    // 按对象逻辑长度累加，若在同一实例直接重试会重复计入先前恢复的集合。
    used_bytes += c->used_bytes();
  }
  // 全部集合恢复后才向外层报告挂载成功。
  return mount_ertr::now();
}

// 卸载先逐个覆盖集合文件，再写出列举这些集合的清单。
seastar::future<> CyanStore::Shard::umount()
{
  // 停用槽位没有需要保存的集合。
  if (!store_active) {
    return seastar::now();
  }
  // 让清单集合一直存活到最后一次异步文件写入结束。
  return seastar::do_with(std::set<coll_t>{}, [this](auto& collections) {
    // 只遍历正式表，尚未发布的预留句柄不会写出。
    return seastar::do_for_each(coll_map, [&collections, this](auto& coll) {
      auto& [col, ch] = coll;
      // 记下本轮集合标识，供所有集合写完后统一编码。
      collections.insert(col);
      ceph::bufferlist bl;
      // 正式表项必须持有集合，才能编码其全部对象。
      ceph_assert(ch);
      ch->encode(bl);
      // 文件名把集合标识与分片编号拼在一起，与挂载端对应。
      std::string fn = fmt::format("{}/{}{}", path, col,
        std::to_string(seastar::this_shard_id()+ seastar::this_smp_shard_count() * store_index));
      // 等当前输出流写完关闭再继续，失败会跳过后面的清单更新。
      return crimson::write_file(std::move(bl), fn);
    }).then([&collections, this] {
      ceph::bufferlist bl;
      // 先前文件已分别写出，这一步没有跨文件的原子替换。
      ceph::encode(collections, bl);
      std::string fn = fmt::format("{}/collections{}",
        path, std::to_string(seastar::this_shard_id()+ seastar::this_smp_shard_count() * store_index));
      // 将清单写入结果作为本分片卸载的最终结果。
      return crimson::write_file(std::move(bl), fn);
    });
  });
}

// 按对象标识分页，返回本次结果和第一个未纳入的标识。
seastar::future<std::tuple<std::vector<ghobject_t>, ghobject_t>>
CyanStore::Shard::list_objects(
  CollectionRef ch,
  const ghobject_t& start,
  const ghobject_t& end,
  uint64_t limit,
  uint32_t op_flags) const
{
  // 由活动分片接收本后端的集合句柄，直接访问其有序索引。
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {} {} {} {}",
                 __func__, c->get_cid(), start, end, limit);
  std::vector<ghobject_t> objects;
  // 按最多返回的对象数预留空间，限制单位是条目。
  objects.reserve(limit);
  // 默认以最大标识表示已遍历到索引末尾。
  ghobject_t next = ghobject_t::get_max();
  // 从首个大于等于起点的键开始，逐个检查有序表项。
  for (const auto& [oid, obj] :
         boost::make_iterator_range(c->object_map.lower_bound(start),
                                    c->object_map.end())) {
    std::ignore = obj;
    // 到达排他终点或页已满时，当前键留给调用方判断是否续查。
    if (oid >= end || objects.size() >= limit) {
      next = oid;
      break;
    }
    // 只有落在范围内且未超出数量上限的键才进入结果。
    objects.push_back(oid);
  }
  // 把结果与续查标识一起交回，空页也可能带有实际的下一键。
  return seastar::make_ready_future<std::tuple<std::vector<ghobject_t>, ghobject_t>>(
    std::make_tuple(std::move(objects), next));
}

// 为后续创建操作预留句柄，暂时不能通过正式表打开。
seastar::future<CollectionRef>
CyanStore::Shard::create_new_collection(const coll_t& cid)
{
  assert(store_active);
  // 创建空实例并按标识暂存，重复预留会替换表中的旧引用。
  auto c = new Collection{cid};
  new_coll_map[cid] = c;
  // 将同一实例交给调用方，创建事务稍后发布该句柄。
  return seastar::make_ready_future<CollectionRef>(c);
}

// 在当前活动分片查正式集合，缺失用空句柄表示。
seastar::future<CollectionRef>
CyanStore::Shard::open_collection(const coll_t& cid)
{
  assert(store_active);
  // 查询不触发创建，也不查预留表。
  return seastar::make_ready_future<CollectionRef>(_get_collection(cid));
}

// 给本分片每个已登记集合附上后续访问所需的位置。
seastar::future<std::vector<coll_core_t>>
CyanStore::Shard::list_collections()
{
  // 停用槽位以空向量参与上层归并。
  if (!store_active) {
    return seastar::make_ready_future<std::vector<coll_core_t>>();
  }
  std::vector<coll_core_t> collections;
  // 遍历正式集合，记录当前运行核和本核内实例序号。
  for (auto& coll : coll_map) {
    collections.push_back(std::make_pair(coll.first, std::make_pair(seastar::this_shard_id(), store_index)));
  }
  return seastar::make_ready_future<std::vector<coll_core_t>>(std::move(collections));
}

// 对给定句柄先检查集合标志，再检查对象是否存在。
CyanStore::Shard::base_errorator::future<bool>
CyanStore::Shard::exists(
  CollectionRef ch,
  const ghobject_t &oid,
  uint32_t op_flags)
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  // 标志无效时直接返回假，此处没有按标识重查正式表。
  if (!c->exists) {
    return base_errorator::make_ready_future<bool>(false);
  }
  // 只查对象哈希索引，未找到也以布尔值报告。
  auto o = c->get_object(oid);
  if (!o) {
    return base_errorator::make_ready_future<bool>(false);
  }
  return base_errorator::make_ready_future<bool>(true);
}

// 在活动分片上更新句柄所持集合的池选项。
seastar::future<>
CyanStore::Shard::set_collection_opts(CollectionRef ch,
                                      const pool_opts_t& opts)
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {}", __func__, c->get_cid());
  // 复制选项后立即完成，集合编码没有写出该字段。
  c->pool_opts = opts;
  return seastar::now();
}

// 在分片层解释特殊长度并按对象逻辑末尾裁剪读取范围。
CyanStore::Shard::read_errorator::future<ceph::bufferlist>
CyanStore::Shard::read(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t offset,
  size_t len,
  uint32_t op_flags)
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {} {} {}~{}",
                __func__, c->get_cid(), oid, offset, len);
  // 集合标志无效时返回不存在错误，与读到空数据区分。
  if (!c->exists) {
    return crimson::ct_error::enoent::make();
  }
  // 查不到对象也返回不存在，不能将其当成稀疏空洞。
  ObjectRef o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }
  // 起点已到或超过末尾时成功返回空链，避免后面减法越界。
  if (offset >= o->get_size())
    return read_errorator::make_ready_future<ceph::bufferlist>();
  size_t l = len;
  // 只有从零开始的零长度请求才扩展到整对象。
  if (l == 0 && offset == 0)  // note: len == 0 means read the entire object
    l = o->get_size();
  // 跨过对象末尾时只读取从起点到末尾的字节。
  else if (offset + l > o->get_size())
    l = o->get_size() - offset;
  // 已裁剪的区间交给页表读取，结果可以继续引用原页。
  return read_errorator::make_ready_future<ceph::bufferlist>(o->read(offset, l));
}

// 按区间集的遍历顺序拼接数据，区间间隔不补零。
CyanStore::Shard::read_errorator::future<ceph::bufferlist>
CyanStore::Shard::readv(
  CollectionRef ch,
  const ghobject_t& oid,
  interval_set<uint64_t>& m,
  uint32_t op_flags)
{
  assert(store_active);
  // 聚合缓冲链由异步作用域持有，区间集仍由调用方持有。
  return seastar::do_with(ceph::bufferlist{},
    [this, ch, oid, &m, op_flags](auto& bl) {
    // 依次处理区间，任一读取出错便停止并传播错误。
    return crimson::do_for_each(m,
      [this, ch, oid, op_flags, &bl](auto& p) {
      // 区间的两个值依次是起始字节和长度，复用单段读取的裁剪规则。
      return read(ch, oid, p.first, p.second, op_flags)
      .safe_then([&bl](auto ret) {
	// 将本段结果移入累积链，避免重新复制页内容。
	bl.claim_append(ret);
      });
    }).safe_then([&bl] {
      // 只有全部区间成功后才交出拼接结果。
      return read_errorator::make_ready_future<ceph::bufferlist>(std::move(bl));
    });
  });
}

// 按名称读取单个扩展属性，区分缺失的对象和属性。
CyanStore::Shard::get_attr_errorator::future<ceph::bufferlist>
CyanStore::Shard::get_attr(
  CollectionRef ch,
  const ghobject_t& oid,
  std::string_view name,
  uint32_t op_flags) const
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {} {}",
                __func__, c->get_cid(), oid);
  // 从本后端句柄点查对象，缺失时返回对象不存在。
  auto o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }
  // 用字符串视图直接匹配名称，命中即返回对应缓冲链。
  if (auto found = o->xattr.find(name); found != o->xattr.end()) {
    return get_attr_errorator::make_ready_future<ceph::bufferlist>(found->second);
  } else {
    // 对象存在但属性名未命中时返回无数据错误。
    return crimson::ct_error::enodata::make();
  }
}

// 取得对象上所有扩展属性，不包含有序键值。
CyanStore::Shard::get_attrs_ertr::future<CyanStore::Shard::attrs_t>
CyanStore::Shard::get_attrs(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {} {}",
		 __func__, c->get_cid(), oid);
  // 缺失对象要报告错误，不能与空属性表混淆。
  auto o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }
  // 将属性表作为结果返回，调用方无需持有对象迭代器。
  return get_attrs_ertr::make_ready_future<attrs_t>(o->xattr);
}

// 按请求键集合选取对象中已有的映射条目。
auto CyanStore::Shard::omap_get_values(
  CollectionRef ch,
  const ghobject_t& oid,
  const omap_keys_t& keys,
  uint32_t op_flags)
  -> read_errorator::future<omap_values_t>
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {} {}", __func__, c->get_cid(), oid);
  // 缺少对象时整个查询失败，缺少单个键则允许跳过。
  auto o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }
  omap_values_t values;
  // 每个请求键只查一次，命中才将原键和值一并插入结果。
  for (auto& key : keys) {
    if (auto found = o->omap.find(key); found != o->omap.end()) {
      values.insert(*found);
    }
  }
  // 即使全部键都未命中也成功返回空表。
  return seastar::make_ready_future<omap_values_t>(std::move(values));
}

// 在本核同步遍历有序键值，此实现没有调用冲突处理回调。
auto CyanStore::Shard::omap_iterate(
  CollectionRef ch,
  const ghobject_t &oid,
  ObjectStore::omap_iter_seek_t start_from,
  omap_iterate_cb_t callback,
  uint32_t op_flags,
  omap_iterate_conf_t on_conflict)
  -> CyanStore::Shard::read_errorator::future<ObjectStore::omap_iter_ret_t>
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  logger().debug("{} {} {}", __func__, c->get_cid(), oid);
  // 对象不存在时直接报错，不触发逐项回调。
  auto o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }
  // 空范围保持继续状态，非空范围返回最后一次回调决定。
  auto ret = ObjectStore::omap_iter_ret_t::NEXT;
  // 下界查找包含同名键，上界查找跳过同名键。
  auto i = (start_from.seek_type == ObjectStore::omap_iter_seek_t::LOWER_BOUND) ?
            o->omap.lower_bound(start_from.seek_position) :
            o->omap.upper_bound(start_from.seek_position);
  // 从选定位置按键递增访问，直至表尾或回调要求停止。
  for (; i != o->omap.end(); ++i) {
    ceph::bufferlist bl = i->second;
    // 按实际字节数构造临时字符串，值中的零字节不会截断数据。
    std::string result(bl.c_str(), bl.length());
    // 同步交给回调，临时值只在本轮内有效。
    ret = callback(i->first, result);
    // 停止时保留回调的返回值，不再访问下一键。
    if (ret == ObjectStore::omap_iter_ret_t::STOP)
      break;
  }
  return read_errorator::make_ready_future<ObjectStore::omap_iter_ret_t>(ret);
}
// 读取独立存放的映射头，不需要枚举键值。
auto CyanStore::Shard::omap_get_header(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
  -> CyanStore::Shard::get_attr_errorator::future<ceph::bufferlist>
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  // 只有缺失对象才报不存在，空头部本身是有效结果。
  auto o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }

  // 返回头部缓冲链，保持对象中的原值。
  return get_attr_errorator::make_ready_future<ceph::bufferlist>(
    o->omap_header);
}

// 在当前分片同步应用事务，完成回调由外层持有，此处不等待文件写出。
seastar::future<> CyanStore::Shard::do_transaction_no_callbacks(
  CollectionRef ch,
  ceph::os::Transaction&& t)
{
  // 事务必须路由到活动槽位，各操作的目标集合从事务内部取得。
  assert(store_active);
  using ceph::os::Transaction;
  int r = 0;
  try {
    // 从事务起点顺序解码，循环内没有异步让出点或单独的集合锁。
    auto i = t.begin();
    // 前一条操作修改的内存状态对后续操作立即可见。
    while (i.have_op()) {
      // 每轮清零返回码，使空操作也能按成功继续。
      r = 0;
      // 先取操作头，再按类型消费对应的变长负载。
      switch (auto op = i.decode_op(); op->op) {
      // 空操作无需读取额外数据。
      case Transaction::OP_NOP:
	break;
      case Transaction::OP_REMOVE:
      {
	// 从事务标识表还原本次删除的集合和对象。
	coll_t cid = i.get_cid(op->cid);
	ghobject_t oid = i.get_oid(op->oid);
	// 从两张索引移除对象，按原长度扣减分片用量。
	r = _remove(cid, oid);
	// 删除时集合或对象已不存在也算成功，后续操作仍可执行。
	if (r == -ENOENT) {
	  r = 0;
	}
      }
      break;
      // 三种创建或触碰操作共用同一路径，不区分临时对象。
      case Transaction::OP_TOUCH:
      case Transaction::OP_TOUCH_TEMP:
      case Transaction::OP_CREATE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 只确保对象存在，重复执行不会截断已有内容。
        r = _touch(cid, oid);
      }
      break;
      case Transaction::OP_WRITE:
      {
        // 按事务中的下标定位写入目标，不用句柄参数替代操作指定的集合。
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 偏移和长度以字节计，写入提示从迭代器取得。
        uint64_t off = op->off;
        uint64_t len = op->len;
        uint32_t fadvise_flags = i.get_fadvise_flags();
        ceph::bufferlist bl;
        // 先取出本次写入的缓冲链，使游标指向下一份负载。
        i.decode_bl(bl);
        // 把声明长度和实际数据一起交给写入路径校验并记账。
        r = _write(cid, oid, off, len, bl, fadvise_flags);
      }
      break;
      case Transaction::OP_ZERO:
      {
        // 清零只需从操作头确定目标和字节区间。
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        uint64_t off = op->off;
        uint64_t len = op->len;
        // 用零数据执行写入，越过旧末尾时可以扩展对象。
        r = _zero(cid, oid, off, len);
      }
      break;
      case Transaction::OP_TRUNCATE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 截断操作将偏移字段解释为新的逻辑字节数。
        uint64_t off = op->off;
        // 只调整已有对象，缺失时不隐式创建。
        r = _truncate(cid, oid, off);
      }
      break;
      case Transaction::OP_CLONE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 目标对象使用独立下标，源和目标属于同一集合。
        ghobject_t noid = i.get_oid(op->dest_oid);
        // 整对象克隆同时处理数据页、映射和属性。
        r = _clone(cid, oid, noid);
      }
      break;
      case Transaction::OP_SETATTR:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 按负载顺序先取属性名再取二进制值。
        std::string name = i.decode_string();
        ceph::bufferlist bl;
        i.decode_bl(bl);
        // 把单个属性包装成一项映射以复用批量覆盖规则。
        std::map<std::string, bufferlist> to_set;
        to_set.emplace(name, std::move(bl));
        // 移交临时表供对象属性表接收新值。
        r = _setattrs(cid, oid, std::move(to_set));
      }
      break;
      case Transaction::OP_SETATTRS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        std::map<std::string, bufferlist> aset;
        // 一次解出本批的属性名和值。
        i.decode_attrset(aset);
        // 批量更新只影响指定名称，未列出的已有属性保持不变。
        r = _setattrs(cid, oid, std::move(aset));
      }
      break;
      case Transaction::OP_RMATTR:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 删除单个属性只需从负载取出名称。
        std::string name = i.decode_string();
        // 缺少属性的错误保留给循环末尾判断。
        r = _rm_attr(cid, oid, name);	
      }
      break;
      case Transaction::OP_RMATTRS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 清除全部扩展属性，无需从事务取名称。
        r = _rm_attrs(cid, oid);
      }
      break;
      case Transaction::OP_MKCOLL:
      {
        // 创建操作引用此前预留的集合标识。
        coll_t cid = i.get_cid(op->cid);
        // 登记预留句柄并记录操作头给出的划分位数。
        r = _create_collection(cid, op->split_bits);
      }
      break;
      case Transaction::OP_RMCOLL:
      {
        coll_t cid = i.get_cid(op->cid);
        // 撤销正式登记，此分支不会忽略集合缺失错误。
        r = _remove_collection(cid);
      }
      break;
      case Transaction::OP_MERGE_COLLECTION:
      {
        coll_t cid = i.get_cid(op->cid);
        // 目的集合和源集合分别按下标解析。
        coll_t dest_cid = i.get_cid(op->dest_cid);
        // 合并对象索引后按操作头更新目标集合的划分位数。
        r = _merge_collection(cid, dest_cid, op->split_bits);
      }
      break;
      // 分配提示不触发页分配，直接按成功继续。
      case Transaction::OP_SETALLOCHINT:
      {
        r = 0;
      }
      break;
      case Transaction::OP_OMAP_CLEAR:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 清空已有对象的映射条目及独立头部。
        r = _omap_clear(cid, oid);
      }
      break;
      case Transaction::OP_OMAP_SETKEYS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        std::map<std::string, ceph::bufferlist> aset;
        // 映射键值与批量扩展属性共用键值负载解码格式。
        i.decode_attrset(aset);
        // 将键值移入有序映射，保留本批以外的键。
        r = _omap_set_values(cid, oid, std::move(aset));
      }
      break;
      case Transaction::OP_OMAP_SETHEADER:
      {
	const coll_t &cid = i.get_cid(op->cid);
	const ghobject_t &oid = i.get_oid(op->oid);
	ceph::bufferlist bl;
	// 头部独立编码为缓冲链，与条目表分开读取。
	i.decode_bl(bl);
	// 只替换映射头，不修改其余键值。
	r = _omap_set_header(cid, oid, bl);
      }
      break;
      case Transaction::OP_OMAP_RMKEYS:
      {
	const coll_t &cid = i.get_cid(op->cid);
	const ghobject_t &oid = i.get_oid(op->oid);
	omap_keys_t keys;
	// 删除负载只包含键集合，无需解码值。
	i.decode_keyset(keys);
	// 逐个删除指定键，单键未命中不会中断操作。
	r = _omap_rmkeys(cid, oid, keys);
      }
      break;
      case Transaction::OP_OMAP_RMKEYRANGE:
      {
	const coll_t &cid = i.get_cid(op->cid);
	const ghobject_t &oid = i.get_oid(op->oid);
	string first, last;
	// 依次解出包含的起始键和排除的终止键。
	first = i.decode_string();
	last = i.decode_string();
	// 在有序映射上删除半开区间中的条目。
	r = _omap_rmkeyrange(cid, oid, first, last);
      }
      break;
      case Transaction::OP_COLL_HINT:
      {
        ceph::bufferlist hint;
        // 即使忽略集合提示也必须消费其负载，以便继续解码。
        i.decode_bl(hint);
	// ignored
	break;
      }
      // 未知操作无法继续解释，直接终止进程。
      default:
	logger().error("bad op {}", static_cast<unsigned>(op->op));
	abort();
      }
      // 遇到未消化的错误立即停止，不撤销已执行的操作。
      if (r < 0) {
	break;
      }
    }
  // 解码或应用抛出的标准异常统一转为无效参数错误。
  } catch (std::exception &e) {
    logger().error("{} got exception {}", __func__, e);
    r = -EINVAL;
  }
  // 负值进入断言失败路径，调用方不会收到可供重试的正常结果。
  if (r < 0) {
    logger().error(" transaction dump:\n");
    JSONFormatter f(true);
    f.open_object_section("transaction");
    t.dump(&f);
    f.close_section();
    std::stringstream str;
    f.flush(str);
    logger().error("{}", str.str());
    // 失败时终止执行，不会进入外层的成功回调。
    ceph_assert(r == 0);
  }
  // 所有操作已在内存应用，外层可完成回调，文件仍待卸载时写出。
  return seastar::now();
}

// 先取一次对象长度，再解除两张索引对该对象的持有。
int CyanStore::Shard::_remove(const coll_t& cid, const ghobject_t& oid)
{
  logger().debug("{} cid={} oid={}",
                __func__, cid, oid);
  // 集合缺失和对象缺失都返回不存在，由删除分支统一容忍。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 从哈希表取得对象及其位置，未命中时不能扣减用量。
  auto i = c->object_hash.find(oid);
  if (i == c->object_hash.end())
    return -ENOENT;
  // 删除索引前按对象逻辑长度扣减分片计数。
  used_bytes -= i->second->get_size();
  // 同时移除点查和遍历入口，读结果持有的页仍可存活。
  c->object_hash.erase(i);
  c->object_map.erase(oid);
  return 0;
}

// 在已有集合内确保对象存在，创建空对象不增加逻辑字节。
int CyanStore::Shard::_touch(const coll_t& cid, const ghobject_t& oid)
{
  logger().debug("{} cid={} oid={}",
                __func__, cid, oid);
  // 预留集合尚不可用，创建集合操作必须排在触碰之前。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 已有对象复用原引用，新对象同时加入两张索引。
  c->get_or_create_object(oid);
  return 0;
}

// 将事务写入应用到内存对象，访问提示不改变分页策略。
int CyanStore::Shard::_write(
  const coll_t& cid,
  const ghobject_t& oid,
  uint64_t offset,
  size_t len,
  const ceph::bufferlist& bl,
  uint32_t fadvise_flags)
{
  logger().debug("{} {} {} {} ~ {}",
                __func__, cid, oid, offset, len);
  // 声明长度应与实际负载相等，底层按缓冲链长度写入。
  assert(len == bl.length());

  // 只允许写入正式集合，缺失时不创建对象。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 先取得或创建对象，因此零长度写入也可能留下空对象。
  ObjectRef o = c->get_or_create_object(oid);
  // 仅在有数据且未配置省略写入时修改页表和用量。
  if (len > 0 && !local_conf()->memstore_debug_omit_block_device_write) {
    // 保存旧长度以区分覆盖和扩展。
    const ssize_t old_size = o->get_size();
    // 从指定字节偏移逐页写入，必要时分离共享页。
    o->write(offset, bl);
    // 只按逻辑增长记账，原范围内覆盖即使复制了页也不增加用量。
    used_bytes += (o->get_size() - old_size);
  }

  return 0;
}

// 用普通写入实现清零，不在页表上挖洞。
int CyanStore::Shard::_zero(
  const coll_t& cid,
  const ghobject_t& oid,
  uint64_t offset,
  size_t len)
{
  logger().debug("{} {} {} {} ~ {}",
                __func__, cid, oid, offset, len);

  ceph::buffer::list bl;
  // 准备与请求字节数相同的零数据。
  bl.append_zero(len);
  // 不附加访问提示，复用写入的对象创建和记账规则。
  return _write(cid, oid, offset, len, bl, 0);
}

// 清除已有对象的全部映射状态，保留数据和扩展属性。
int CyanStore::Shard::_omap_clear(
  const coll_t& cid,
  const ghobject_t& oid)
{
  logger().debug("{} {} {}", __func__, cid, oid);

  // 集合未登记时返回不存在，不能从预留句柄清理。
  auto c = _get_collection(cid);
  if (!c) {
    return -ENOENT;
  }
  // 清空操作要求对象已经存在，缺失时不会补建。
  ObjectRef o = c->get_object(oid);
  if (!o) {
    return -ENOENT;
  }
  // 条目和头部分开保存，两者都要清除。
  o->omap.clear();
  o->omap_header.clear();
  return 0;
}

// 将一批键值写入对象的有序映射。
int CyanStore::Shard::_omap_set_values(
  const coll_t& cid,
  const ghobject_t& oid,
  std::map<std::string, ceph::bufferlist> &&aset)
{
  logger().debug(
    "{} {} {} {} keys",
    __func__, cid, oid, aset.size());

  // 找不到正式集合时整批失败，不消耗输入值。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 写映射允许创建对象，即使输入表为空也会执行这一步。
  ObjectRef o = c->get_or_create_object(oid);
  // 逐键新增或覆盖，值从本批临时表移入。
  for (auto&& [key, val]: aset) {
    o->omap.insert_or_assign(std::move(key), std::move(val));
  }
  return 0;
}

// 单独更新映射头，保留原有键值。
int CyanStore::Shard::_omap_set_header(
  const coll_t& cid,
  const ghobject_t& oid,
  const ceph::bufferlist &header)
{
  logger().debug(
    "{} {} {} {} bytes",
    __func__, cid, oid, header.length());

  // 先验证集合已登记，缺失时不能建立对象。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 可在写入任何条目前创建对象并设置头部。
  ObjectRef o = c->get_or_create_object(oid);
  // 对象保留头部缓冲链，事务临时变量随后可销毁。
  o->omap_header = header;
  return 0;
}

// 从映射按名称删除一批键，保留头部。
int CyanStore::Shard::_omap_rmkeys(
  const coll_t& cid,
  const ghobject_t& oid,
  const omap_keys_t& aset)
{
  logger().debug(
    "{} {} {} {} keys",
    __func__, cid, oid, aset.size());

  // 缺失集合会报错，缺失对象则由下方创建。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 即使只删键，这里也可能登记新对象。
  ObjectRef o = c->get_or_create_object(oid);
  // 对每个键尝试删除，忽略未命中的计数。
  for (auto &i: aset) {
    o->omap.erase(i);
  }
  return 0;
}

// 利用有序索引删除左闭右开的键区间。
int CyanStore::Shard::_omap_rmkeyrange(
  const coll_t& cid,
  const ghobject_t& oid,
  const std::string &first,
  const std::string &last)
{
  logger().debug(
    "{} {} {} first={} last={}",
    __func__, cid, oid, first, last);

  // 范围删除也要求正式集合已经存在。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 缺失对象会先创建，即使范围为空也保留该对象。
  ObjectRef o = c->get_or_create_object(oid);
  // 从首个不小于起点的键开始，遇到表尾或终止键即停止。
  for (auto i = o->omap.lower_bound(first);
       i != o->omap.end() && i->first < last;
       // 先使迭代器指向下一项，再擦除原位置，循环体为空。
       o->omap.erase(i++));
  return 0;
}

// 按新旧长度之差修正截断后的分片用量。
int CyanStore::Shard::_truncate(
  const coll_t& cid,
  const ghobject_t& oid,
  uint64_t size)
{
  logger().debug("{} cid={} oid={} size={}",
                __func__, cid, oid, size);
  // 查不到正式集合时无法定位待截断对象。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 只截断已有对象，缺失时即使请求扩展也返回不存在。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 省略写入时仍检查了对象存在性，长度和用量均不变。
  if (local_conf()->memstore_debug_omit_block_device_write)
    return 0;
  // 先记下旧长度，缩短和扩展都要按差额记账。
  const ssize_t old_size = o->get_size();
  // 缩短时解除整页引用并清尾，扩展只改变逻辑末尾。
  int r = o->truncate(size);
  // 更新计数后将对象层结果传回事务分派循环。
  used_bytes += (o->get_size() - old_size);
  return r;
}

// 同集合克隆先替换目标数据，再复制源对象的元数据。
int CyanStore::Shard::_clone(
  const coll_t& cid,
  const ghobject_t& oid,
  const ghobject_t& noid)
{
  logger().debug("{} cid={} oid={} noid={}",
                __func__, cid, oid, noid);
  // 源和目标共用正式集合，找不到时不能继续。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 必须先确认源对象存在，以免失败时留下新目标。
  ObjectRef oo = c->get_object(oid);
  if (!oo)
    return -ENOENT;
  // 省略写入时连目标创建和元数据复制也一并跳过。
  if (local_conf()->memstore_debug_omit_block_device_write)
    return 0;
  // 允许覆盖已有目标，记账时必须考虑旧目标占用的字节数。
  ObjectRef no = c->get_or_create_object(noid);
  // 在替换目标前按源长度减去目标旧长度调整用量。
  used_bytes += ((ssize_t)oo->get_size() - (ssize_t)no->get_size());
  // 两个偏移均为零且覆盖整个源，进入共享底层页的快速路径。
  no->clone(oo.get(), 0, oo->get_size(), 0);

  // 数据克隆没有复制元数据，映射头、条目和扩展属性要分别赋值。
  no->omap_header = oo->omap_header;
  no->omap = oo->omap;
  no->xattr = oo->xattr;
  return 0;
}

// 将单项或批量扩展属性写入已有对象。
int CyanStore::Shard::_setattrs(
  const coll_t& cid,
  const ghobject_t& oid,
  std::map<std::string,bufferlist>&& aset)
{
  logger().debug("{} cid={} oid={}",
                __func__, cid, oid);
  // 正式集合缺失时整批失败。
  auto c = _get_collection(cid);
  if (!c)
    return -ENOENT;

  // 设置扩展属性要求对象已存在，不能像写映射那样自动创建。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 逐键移入新值，仅替换同名属性。
  for (auto&& [key, val]: aset) {
    o->xattr.insert_or_assign(std::move(key), std::move(val));
  }
  return 0;
}

// 按名称删除一个扩展属性，区分对象路径缺失和属性缺失。
int CyanStore::Shard::_rm_attr(
  const coll_t& cid,
  const ghobject_t& oid,
  std::string_view name)
{
  logger().debug("{} cid={} oid={} name={}", __func__, cid, oid, name);
  // 集合未登记时无法继续查找对象。
  auto c = _get_collection(cid);
  if (!c) {
    return -ENOENT;
  }
  // 对象不存在时返回与缺失集合相同的错误。
  ObjectRef o = c->get_object(oid);
  if (!o) {
    return -ENOENT;
  }
  // 用名称视图直接查表，避免为删除构造新的键。
  auto i = o->xattr.find(name);
  // 属性不存在时返回无数据错误，分派层没有忽略该错误。
  if (i == o->xattr.end()) {
    return -ENODATA;
  }
  // 仅移除命中条目，保留其他名称对应的值。
  o->xattr.erase(i);
  return 0;
}

// 清除对象的扩展属性表，不触及映射和数据页。
int CyanStore::Shard::_rm_attrs(
  const coll_t& cid,
  const ghobject_t& oid)
{
  logger().debug("{} cid={} oid={}", __func__, cid, oid);
  // 正式集合缺失时返回不存在。
  auto c = _get_collection(cid);
  if (!c) {
    return -ENOENT;
  }
  // 对象必须存在，但无需事先拥有任何属性。
  ObjectRef o = c->get_object(oid);
  if (!o) {
    return -ENOENT;
  }
  // 对空表重复清理仍然成功。
  o->xattr.clear();
  return 0;
}

// 执行集合创建操作，将预留阶段返回的同一实例正式登记。
int CyanStore::Shard::_create_collection(const coll_t& cid, int bits)
{
  // 先尝试占用正式表项，已有同名集合时保留原值并报重复。
  auto result = coll_map.try_emplace(cid);
  if (!result.second)
    return -EEXIST;
  // 创建操作依赖先前预留的句柄，缺少预留属于调用顺序错误。
  auto p = new_coll_map.find(cid);
  assert(p != new_coll_map.end());
  // 将引用复制到正式表，调用方已有的句柄仍指向该集合。
  result.first->second = p->second;
  // 记录事务给出的划分位数后才解除预留表的引用。
  result.first->second->bits = bits;
  new_coll_map.erase(p);
  return 0;
}

// 在本分片合并集合索引，复用对象引用。
int CyanStore::Shard::_merge_collection(
  const coll_t& cid,
  const coll_t& dest_cid,
  int bits)
{
  logger().debug("{} cid={} dest_cid={} bits={}", __func__, cid, dest_cid, bits);
  // 先要求源集合存在，避免只更新目标的划分位数。
  auto src = _get_collection(cid);
  if (!src) {
    return -ENOENT;
  }
  // 目标也必须事先登记，两次查找成功后才修改索引。
  auto dest = _get_collection(dest_cid);
  if (!dest) {
    return -ENOENT;
  }
  // 将源对象逐个加入目标两张表，同名键由插入语义保留目标原值。
  for (auto& [oid, obj] : src->object_map) {
    dest->object_map.emplace(oid, obj);
    dest->object_hash.emplace(oid, obj);
  }
  // 更新目标划分位数，合并过程不重新计算逻辑用量。
  dest->bits = bits;
  // 仅撤销源登记，外部仍持有的源句柄保留自己的索引。
  coll_map.erase(cid);
  return 0;
}

// 删除正式表项，不检查集合是否为空，也不逐对象扣减用量。
int CyanStore::Shard::_remove_collection(const coll_t& cid)
{
  logger().debug("{} cid={}", __func__, cid);
  // 未登记的集合返回不存在，集合删除分支会保留该错误。
  auto c = _get_collection(cid);
  if (!c) {
    return -ENOENT;
  }
  // 这里只释放表内引用，没有修改旧句柄的存在标志。
  coll_map.erase(cid);
  return 0;
}

// 按集合标识查询正式表，预留表不参与查找。
boost::intrusive_ptr<Collection>
CyanStore::Shard::_get_collection(const coll_t& cid)
{
  auto cp = coll_map.find(cid);
  // 未命中时返回空引用，具体错误由各事务操作选择。
  if (cp == coll_map.end())
    return {};
  // 复制引用使调用方可以在表项移除后继续持有集合。
  return cp->second;
}

// 主核同步写入单个文本元数据文件，成功后返回就绪结果。
seastar::future<> CyanStore::write_meta(
  const std::string& key,
  const std::string& value)
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 用副本追加换行，保持传入值不变。
  std::string v = value;
  v += "\n";
  // 在数据目录按键名写出，创建权限限定为所有者可读写。
  if (int r = safe_write_file(path.c_str(), key.c_str(),
                              v.c_str(), v.length(), 0600);
      r < 0) {
    // 底层负返回值转为异常，后续成功分支不会执行。
    throw std::runtime_error{fmt::format("unable to write_meta({})", key)};
  }
  return seastar::make_ready_future<>();
}

// 主核读取元数据，同时保留读取状态和清理后的文本。
seastar::future<std::tuple<int, std::string>>
CyanStore::read_meta(const std::string& key)
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  // 单次最多读取四千零九十六字节，缓冲区也用于标识以外的键。
  std::string fsid(4096, '\0');
  int r = safe_read_file(path.c_str(), key.c_str(), fsid.data(), fsid.size());
  // 只保留实际读到的字节，防止预填的零参与后续解析。
  if (r > 0) {
    fsid.resize(r);
    // drop trailing newlines
    // 去掉尾部空白字符，返回计数仍为修剪前的读取结果。
    boost::algorithm::trim_right_if(fsid,
				    [](unsigned char c) {return isspace(c);});
  } else {
    // 空文件与读取失败都给出空文本，调用方可用返回码区分。
    fsid.clear();
  }
  return seastar::make_ready_future<std::tuple<int, std::string>>(
    std::make_tuple(r, fsid));
}

// 主核直接返回缓存标识，此处不会重新读取文件。
uuid_d CyanStore::get_fsid() const
{
  ceph_assert(seastar::this_shard_id() == primary_core);
  return osd_fsid;
}

// 属性名上限固定为二百五十六字节，不从文件系统查询。
unsigned CyanStore::Shard::get_max_attr_name_length() const
{
  // arbitrary limitation exactly like in the case of MemStore.
  return 256;
}

// 将整个对象报告为单个逻辑区间，不按请求范围或稀疏页切分。
CyanStore::Shard::read_errorator::future<std::map<uint64_t, uint64_t>>
CyanStore::Shard::fiemap(
  CollectionRef ch,
  const ghobject_t& oid,
  uint64_t off,
  uint64_t len,
  uint32_t op_flags)
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());

  // 查不到对象时直接抛出运行时异常，与普通读取的类型化错误不同。
  ObjectRef o = c->get_object(oid);
  if (!o) {
    throw std::runtime_error(fmt::format("object does not exist: {}", oid));
  }
  // 以零为起点、逻辑字节数为长度，即使空对象也构造一项。
  std::map<uint64_t, uint64_t> m{{0, o->get_size()}};
  return seastar::make_ready_future<std::map<uint64_t, uint64_t>>(std::move(m));
}

// 分片级状态查询只提供单个对象的逻辑大小。
CyanStore::Shard::stat_ertr::future<struct stat>
CyanStore::Shard::stat(
  CollectionRef ch,
  const ghobject_t& oid,
  uint32_t op_flags)
{
  assert(store_active);
  auto c = static_cast<Collection*>(ch.get());
  // 先查对象索引，缺失时通过类型化错误返回。
  auto o = c->get_object(oid);
  if (!o) {
    return crimson::ct_error::enoent::make();
  }
  // 这里只赋值大小字段，调用者不能依赖其他文件状态字段。
  struct stat st;
  st.st_size = o->get_size();
  return stat_ertr::make_ready_future<struct stat>(std::move(st));
}

}
