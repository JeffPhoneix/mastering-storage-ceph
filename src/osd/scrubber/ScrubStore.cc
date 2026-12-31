// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "./ScrubStore.h"
#include "osd/osd_types.h"
#include "common/debug.h"
#include "common/scrub_types.h"
#include "include/rados/rados_types.hpp"

#include "pg_scrubber.h"

using std::string;
using std::vector;

using ceph::bufferlist;

namespace {

/// the 'to_str()' representation of an hobject, if created with the specific
/// parameters, prefixed with 'prefix'.
// 用虚拟对象构造范围边界，让起止键与实际记录遵循相同的字符串排序规则。
std::string virtual_hobject_w_prefix(std::string_view prefix,
                                     const std::string& key,
                                     snapid_t snap,
                                     uint32_t hash,
                                     int64_t pool)
{
  return fmt::format("{}_{}", prefix,
                     hobject_t(object_t(), key, snap, hash, pool, "").to_str());
}

/// the 'to_str()' representation of an hobject, if created with the specific
/// parameters, prefixed with 'prefix'.
// 实际记录和续页游标共用对象名、定位键、快照号、池和命名空间编码。
std::string virtual_hobject_w_prefix(std::string_view prefix,
                                     const librados::object_id_t& oid,
                                     uint32_t hash,
                                     int64_t pool) {
  return fmt::format("{}_{}", prefix,
                     hobject_t(object_t{oid.name}, oid.locator, oid.snap, hash,
                               pool, oid.nspace)
                         .to_str());
}

// 空名称的首次对象查询从此哨兵之后取值。
string first_object_key(int64_t pool)
{
  return virtual_hobject_w_prefix("SCRUB_OBJ", "", CEPH_NOSNAP, 0x00000000,
                                  pool);
}

// the object_key should be unique across pools
// 固定哈希部分，使同一对象在深浅两库生成可直接比较的键。
string to_object_key(int64_t pool, const librados::object_id_t& oid)
{
  return virtual_hobject_w_prefix("SCRUB_OBJ", oid, 0x00000000, pool);
}

// 用全一哈希划出对象范围的排他上界，防止继续读到快照集记录。
string last_object_key(int64_t pool)
{
  return virtual_hobject_w_prefix("SCRUB_OBJ", "", CEPH_NOSNAP, 0xffffffff,
                                  pool);
}

// 快照集范围单独起算，避免从同一浅库的对象错误开始枚举。
string first_snap_key(int64_t pool)
{
  // scrub object is per spg_t object, so we can misuse the hash (pg.seed) for
  // representing the minimal and maximum keys. and this relies on how
  // hobject_t::to_str() works: hex(pool).hex(revhash).
  return virtual_hobject_w_prefix("SCRUB_SS", "", 0, 0x00000000, pool);
}

// 快照集实际键采用固定的中间哈希值，落在两端哨兵之间。
string to_snap_key(int64_t pool, const librados::object_id_t& oid)
{
  return virtual_hobject_w_prefix("SCRUB_SS", oid, 0x77777777, pool);
}

// 枚举到此键或更大键时结束本池的快照集查询。
string last_snap_key(int64_t pool)
{
  return virtual_hobject_w_prefix("SCRUB_SS", "", 0, 0xffffffff, pool);
}

}  // namespace

#undef dout_context
#define dout_context (m_scrubber.get_pg_cct())
#define dout_subsys ceph_subsys_osd
#undef dout_prefix
#define dout_prefix _prefix_fn(_dout, this, __func__)

template <class T>
static std::ostream& _prefix_fn(std::ostream* _dout, T* t, std::string fn = "")
{
  return t->gen_prefix(*_dout, fn);
}

namespace Scrub {

// 为该 PG 分片分别准备浅层与深层错误对象，创建请求随外层事务提交。
Store::Store(
    PgScrubber& scrubber,
    ObjectStore& osd_store,
    ObjectStore::Transaction* t,
    const spg_t& pgid,
    const coll_t& coll)
    : m_scrubber{scrubber}
    , object_store{osd_store}
    , coll{coll}
{
  // 两次 touch 都依赖调用方提供的有效事务。
  ceph_assert(t);

  // shallow errors DB object
  // 临时对象名包含分片 PG 标识，使同一集合内的巡检记录有固定落点。
  const auto sh_err_obj =
      pgid.make_temp_ghobject(fmt::format("scrub_{}", pgid));
  // 先安排对象存在，再把浅库驱动绑定到这个对象，旧键由 reinit 清理。
  t->touch(coll, sh_err_obj);
  shallow_db.emplace(
      pgid, sh_err_obj, OSDriver{&object_store, coll, sh_err_obj});

  // and the DB for deep errors
  // 深库另用独立对象，浅巡检清空浅库时不会连带删除深层结果。
  const auto dp_err_obj =
      pgid.make_temp_ghobject(fmt::format("deep_scrub_{}", pgid));
  // 即使首次只做浅巡检，也准备好深库供后续合并查询。
  t->touch(coll, dp_err_obj);
  deep_db.emplace(pgid, dp_err_obj, OSDriver{&object_store, coll, dp_err_obj});

  dout(20) << fmt::format(
		  "created Scrub::Store for pg[{}], shallow: {}, deep: {}",
		  pgid, sh_err_obj, dp_err_obj)
	   << dendl;
}


// 销毁时核对两库均无遗漏的暂存写入，此处不发起隐式提交。
Store::~Store()
{
  ceph_assert(!shallow_db || shallow_db->results.empty());
  ceph_assert(!deep_db || deep_db->results.empty());
}


std::ostream& Store::gen_prefix(std::ostream& out, std::string_view fn) const
{
  if (fn.starts_with("operator")) {
    // it's a lambda, and __func__ is not available
    return m_scrubber.gen_prefix(out) << "Store::";
  } else {
    return m_scrubber.gen_prefix(out) << "Store::" << fn << ": ";
  }
}


// 访问器将对象不一致记录交给按巡检级别分流的写路径。
void Store::add_error(int64_t pool, const inconsistent_obj_wrapper& e)
{
  add_object_error(pool, e);
}


// 先保留所需的完整记录，再在副本上筛选浅层错误位。
void Store::add_object_error(int64_t pool, const inconsistent_obj_wrapper& e)
{
  using librados::obj_err_t;
  // 同一对象在两库使用相同的键，便于读出时对应同一条记录。
  const auto key = to_object_key(pool, e.object);
  dout(20) << fmt::format(
		  "{}: adding error for object {} ({}). Errors: {} ({}/{}) "
		  "unfiltered:{}",
		  (current_level == scrub_level_t::deep ? "deep" : "shallow"),
		  e.object, key, obj_err_t{e.errors},
		  obj_err_t{e.errors & obj_err_t::SHALLOW_ERRORS},
		  obj_err_t{e.errors & obj_err_t::DEEP_ERRORS}, e)
	   << dendl;

  // 深巡检才覆盖深库，保存的是掩码过滤前的完整错误信息。
  if (current_level == scrub_level_t::deep) {
    // not overriding the deep errors DB during shallow scrubs
    deep_db->results[key] = e.encode();
  }

  // only shallow errors are stored in the shallow DB
  // 复制后仅筛选对象和分片汇总的错误位，逐分片明细未在此逐个过滤。
  auto e_copy = e;
  e_copy.errors &= librados::obj_err_t::SHALLOW_ERRORS;
  e_copy.union_shards.errors &= librados::err_t::SHALLOW_ERRORS;
  // 即使掩码后错误位为零也写入暂存区，同键旧值会被替换。
  shallow_db->results[key] = e_copy.encode();
}


// 快照集变体直接转给浅库写路径，不参与对象错误分流。
void Store::add_error(int64_t pool, const inconsistent_snapset_wrapper& e)
{
  add_snap_error(pool, e);
}


// 快照集不一致只记录一次，深巡检期间也使用浅库的快照集键。
void Store::add_snap_error(int64_t pool, const inconsistent_snapset_wrapper& e)
{
  // note: snap errors are only placed in the shallow store
  shallow_db->results[to_snap_key(pool, e.object)] = e.encode();
}


// 两个暂存区均无待写记录即为空，不访问缓存和磁盘中的历史结果。
bool Store::is_empty() const
{
  return (!shallow_db || shallow_db->results.empty()) &&
	 (!deep_db || deep_db->results.empty());
}


// 将本批错误加入调用方事务，事务入队由 PgScrubber 负责。
void Store::flush(ObjectStore::Transaction* t)
{
  // 只有提供事务才写入缓存和 OMAP，空指针路径仍会清空两份结果。
  if (t) {
    // 用浅库驱动包装外层事务，让写入指向浅层临时对象。
    auto txn = shallow_db->driver.get_transaction(t);
    // 缓存登记在途值并把持有这些值的回调挂到事务上。
    shallow_db->backend.set_keys(shallow_db->results, &txn);
    // 切换驱动后仍使用同一笔底层事务，把深层结果写到另一个对象。
    txn = deep_db->driver.get_transaction(t);
    deep_db->backend.set_keys(deep_db->results, &txn);
  }

  // 清空的是本批暂存数据，此时尚不能据此判断事务已完成。
  shallow_db->results.clear();
  deep_db->results.clear();
}


// 重建某一级的键空间，保留对象身份供下一轮继续使用。
void Store::clear_level_db(
    ObjectStore::Transaction* t,
    at_level_t& db,
    std::string_view db_name)
{
  dout(20) << fmt::format("removing (omap) entries for {} error DB", db_name)
	   << dendl;
  // easiest way to guarantee that the object representing the DB exists
  // 即便旧临时对象已不存在，也先在事务内安排创建再清键。
  t->touch(coll, db.errors_hoid);

  // remove all the keys in the DB
  // 该级对象中的所有键都会清除，浅库还包括快照集记录。
  t->omap_clear(coll, db.errors_hoid);

  // restart the 'in progress' part of the MapCacher
  // 同步丢弃缓存对旧在途键的索引，避免继续从缓存选出上轮数据。
  db.backend.reset();
}


// 开始新会话时按实际巡检级别确定需要重建的错误库。
void Store::reinit(
    ObjectStore::Transaction* t,
    scrub_level_t level)
{
  // Note: only one caller, and it creates the transaction passed to reinit().
  // No need to assert on 't'
  dout(20) << fmt::format(
		  "re-initializing the Scrub::Store (for {} scrub)",
		  (level == scrub_level_t::deep ? "deep" : "shallow"))
	   << dendl;

  // 后续写入和同键合并均以最近一次初始化的级别为准。
  current_level = level;

  // always clear the known shallow errors DB (as both shallow and deep scrubs
  // would recreate it)
  // 深浅巡检都重新检查浅层错误，存在浅库就清空它。
  if (shallow_db) {
    clear_level_db(t, *shallow_db, "shallow");
  }
  // only a deep scrub recreates the deep errors DB
  // 浅巡检不重算深层信息，保留深库对象的键和缓存。
  if (level == scrub_level_t::deep && deep_db) {
    clear_level_db(t, *deep_db, "deep");
  }
}


// 区间变更时把两个临时对象的删除排入事务，巡检器把库移交给完成回调。
void Store::cleanup(ObjectStore::Transaction* t)
{
  dout(20) << "discarding error DBs" << dendl;
  // 删除对象必须有承载操作的事务，不能沿用空事务丢弃暂存值的语义。
  ceph_assert(t);
  // 两库独立判断是否已构造，删除整个对象而非只清除键。
  if (shallow_db)
    t->remove(coll, shallow_db->errors_hoid);
  if (deep_db)
    t->remove(coll, deep_db->errors_hoid);
}


// 对快照集做单库分页，直接返回原有编码。
std::vector<bufferlist> Store::get_snap_errors(
    int64_t pool,
    const librados::object_id_t& start,
    uint64_t max_return) const
{
  vector<bufferlist> errors;
  // 空名称选择起始哨兵，否则排除上一页最后一个快照集。
  const string begin =
      (start.name.empty() ? first_snap_key(pool) : to_snap_key(pool, start));
  // 上界限制在当前池的快照集键空间内。
  const string end = last_snap_key(pool);

  // the snap errors are stored only in the shallow store
  // 从浅库取严格大于起点的首项，查询包含缓存中的在途值。
  ExpCacherPosData latest_sh = shallow_db->backend.get_1st_after_key(begin);

  // 达到条数上限、读取无值或越过范围时停止，已收集的结果仍会返回。
  while (max_return-- && latest_sh.has_value() && latest_sh->last_key < end) {
    errors.push_back(latest_sh->data);
    // 用刚返回的键推进游标，避免下一轮再次取到同一条。
    latest_sh = shallow_db->backend.get_1st_after_key(latest_sh->last_key);
  }

  return errors;
}


// 将请求的对象游标转换为两库共用的查询范围。
std::vector<bufferlist> Store::get_object_errors(
    int64_t pool,
    const librados::object_id_t& start,
    uint64_t max_return) const
{
  // 首次查询从对象哨兵起步，续页用完整对象标识重建排他起点。
  const string begin =
      (start.name.empty() ? first_object_key(pool)
			  : to_object_key(pool, start));
  // 以对象键上界阻止归并混入浅库里的快照集。
  const string end = last_object_key(pool);
  dout(20) << fmt::format("fetching errors, from {} to {}", begin, end)
	   << dendl;
  // 两库共享同一个条数上限，不能分别取满后拼接。
  return get_errors(begin, end, max_return);
}


// 通过内部包装类型的解码接口还原公开的对象不一致记录。
inline void decode(
    librados::inconsistent_obj_t& obj,
    ceph::buffer::list::const_iterator& bp)
{
  reinterpret_cast<inconsistent_obj_wrapper&>(obj).decode(bp);
}


// 按值接收缓冲区游标，解码出可独立修改的错误包装对象。
inconsistent_obj_wrapper decode_wrapper(
    ceph::buffer::list::const_iterator bp)
{
  inconsistent_obj_wrapper iow;
  iow.decode(bp);
  return iow;
}


// 归并只剩一侧时，从该侧尚未消费的当前项继续补齐本页。
void Store::collect_specific_store(
    MapCacher::MapCacher<std::string, ceph::buffer::list>& backend,
    Store::ExpCacherPosData& latest,
    std::vector<bufferlist>& errors,
    std::string_view end_key,
    uint64_t max_return) const
{
  // 条数、读取结果和排他上界共同限制剩余遍历。
  while (max_return-- && latest.has_value() &&
	 latest.value().last_key < end_key) {
    errors.push_back(latest->data);
    // 消费当前值后再找严格更大的键，无值时保留已追加的条目。
    latest = backend.get_1st_after_key(latest->last_key);
  }
}


/*
 * Implementation notes:
 * - see https://github.com/ceph/ceph/commit/df3ff6dafeadb3822b35c424a890db9a14d7f60f
 *   for why we encode the shard_info_t in the store.
 * - to maintain known shard_info-s created during a deep scrub (but only when
 *   needed), we use our knowledge of the level of the last scrub performed
 *   (current_level), and the object user version as encoded in the error
 *   structure.
 */
// 同一对象两边都有记录时，以深库为基础按本轮级别及用户版本取舍。
bufferlist Store::merge_encoded_error_wrappers(
    ExpCacherPosData& latest_sh,
    ExpCacherPosData& latest_dp) const
{
  // decode both error wrappers
  // 分别解码才能比较用户版本，键相同不保证两次检查的是同一版本。
  auto sh_wrap = decode_wrapper(latest_sh->data.cbegin());
  auto dp_wrap = decode_wrapper(latest_dp->data.cbegin());

  // note: the '20' level is just until we're sure the merging works as
  // expected
  if (g_conf()->subsys.should_gather<ceph_subsys_osd, 20>()) {
    dout(20) << fmt::format(
		    "merging errors {}. Deep: {:#x}-({})", sh_wrap.object,
		    dp_wrap.errors, dp_wrap)
	     << dendl;
    dout(20) << fmt::format(
		    "merging errors {}. Shallow: {:#x}-({})", sh_wrap.object,
		    sh_wrap.errors, sh_wrap)
	     << dendl;
    // dev: list the attributes:
    for (const auto& [shard, si] : sh_wrap.shards) {
      for (const auto& [attr, bl] : si.attrs) {
	dout(20) << fmt::format(" shallow: shard {} attr: {}", shard, attr)
		 << dendl;
      }
    }
    for (const auto& [shard, si] : dp_wrap.shards) {
      for (const auto& [attr, bl] : si.attrs) {
	dout(20) << fmt::format(" deep: shard {} attr: {}", shard, attr)
		 << dendl;
      }
    }
  }

  // Actual merging of the shard map entries is only performed if the
  // latest version is from the shallow scrub.
  // Otherwise, the deep scrub, which (for the shards info) contains all data,
  // and the shallow scrub is ignored.
  // 最近一轮为深巡检时直接采用完整深库记录，无需叠加其浅层副本。
  if (current_level == scrub_level_t::shallow) {
    // is the object data related to the same object version?
    // 只有用户版本相同才逐字段合并，浅库版本较旧时保留深库结果。
    if (sh_wrap.version == dp_wrap.version) {
      // combine the error information
      // 先合并对象级错误位，再按浅库中出现的分片逐一核对。
      dp_wrap.errors |= sh_wrap.errors;
      for (const auto& [shard, si] : sh_wrap.shards) {
	// 两侧都有的分片沿用深库明细，仅更新下面列出的字段。
	if (dp_wrap.shards.contains(shard)) {
	  dout(20) << fmt::format(
			  "-----> {}-{}  combining: sh-errors: {} dp-errors:{}",
			  sh_wrap.object, shard, si, dp_wrap.shards[shard])
		   << dendl;
	  // 暂存的是深库原有错误位，随后更新所选对象信息标记和主分片标记。
	  const auto saved_er = dp_wrap.shards[shard].errors;
	  dp_wrap.shards[shard].selected_oi = si.selected_oi;
	  dp_wrap.shards[shard].primary = si.primary;
	  // 此处或入的仍是深库原值，并未把浅库的 si.errors 并入已有分片。
	  dp_wrap.shards[shard].errors |= saved_er;

	  // the attributes:
	  // 遍历浅库属性补缺，同名属性保留深巡检取得的缓冲区。
	  for (const auto& [attr, bl] : si.attrs) {
	    if (!dp_wrap.shards[shard].attrs.contains(attr)) {
	      dout(20) << fmt::format(
			      "-----> {}-{}  copying shallow attr: attr: {}",
			      sh_wrap.object, shard, attr)
		       << dendl;
	      dp_wrap.shards[shard].attrs[attr] = bl;
	    }
	    // otherwise - we'll ignore the shallow attr buffer
	  }
	} else {
	  // the deep scrub data for this shard is missing. We take the shallow
	  // scrub data.
	  // 深库缺少该分片时，直接复制浅库中的整份分片信息，包括错误位和属性。
	  dp_wrap.shards[shard] = si;
	}
      }
    // 浅库用户版本更新时，不把旧版本的深层信息拼到新版本上。
    } else if (sh_wrap.version > dp_wrap.version) {
        // RRR decide on the policy here.
	// 常量假禁用了深库版本为零的例外，实际也会走下方替换分支。
	if (false && dp_wrap.version == 0) {
	  // there was a read error in the deep scrub. The deep version
	  // shows as '0'. That's severe enough for us to ignore the shallow.
	  dout(10) << fmt::format("{} ignoring deep after read failure",
			  sh_wrap.object)
		   << dendl;
	} else {
	  // There is a new shallow version of the object results.
	  // The deep data is for an older version of that object.
	  // There are multiple possibilities here, but for now we ignore the
	  // deep data.
	  // 整条改用浅库记录，旧深库对象本身并未被此次查询改写。
	  dp_wrap = sh_wrap;
	}
      }
  }

  // 重新编码选定的结果，保持与单库返回值相同的格式。
  return dp_wrap.encode();
}


// a better way to implement get_errors(): use two generators, one for each store.
// and sort-merge the results. Almost like a merge-sort, but with equal
// keys combined. 'todo' once 'ranges' are really working.

// 以两个有序游标归并对象错误，每输出一个对象才消耗一条额度。
std::vector<bufferlist> Store::get_errors(
    const std::string& from_key,
    const std::string& end_key,
    uint64_t max_return) const
{
  // merge the input from the two sorted DBs into 'errors' (until
  // enough errors are collected)
  vector<bufferlist> errors;
  dout(20) << fmt::format("getting errors from {} to {}", from_key, end_key)
	   << dendl;

  // 即便只有一侧有内容，也要求两个库的驱动都已初始化。
  ceph_assert(shallow_db);
  ceph_assert(deep_db);
  // 两侧分别跳过续页起点，保留各自最小的未消费键。
  ExpCacherPosData latest_sh = shallow_db->backend.get_1st_after_key(from_key);
  ExpCacherPosData latest_dp = deep_db->backend.get_1st_after_key(from_key);

  // 每轮至多输出一个合并项，单侧耗尽则一次收集另一侧余项后退出。
  while (max_return) {
    dout(20) << fmt::format(
		    "n:{} latest_sh: {}, latest_dp: {}", max_return,
		    (latest_sh ? latest_sh->last_key : "(none)"),
		    (latest_dp ? latest_dp->last_key : "(none)"))
	     << dendl;

    // keys not smaller than end_key are not interesting
    // 浅库越界时以无值标记结束该侧，内部的 -EINVAL 不会作为查询错误返回。
    if (latest_sh.has_value() && latest_sh->last_key >= end_key) {
      latest_sh = tl::unexpected(-EINVAL);
    }
    // 深库单独检查上界，不能因一侧结束而漏掉另一侧的合法键。
    if (latest_dp.has_value() && latest_dp->last_key >= end_key) {
      latest_dp = tl::unexpected(-EINVAL);
    }

    // 这里仅区分有无值，底层读取失败和正常读尽都会使相应游标停止。
    if (!latest_sh && !latest_dp) {
      // both stores are exhausted
      break;
    }
    // 浅侧无值而深侧仍有数据，剩余额度全部交给深库。
    if (!latest_sh.has_value()) {
      // continue with the deep store
      dout(10) << fmt::format("collecting from deep store") << dendl;
      collect_specific_store(
	  deep_db->backend, latest_dp, errors, end_key, max_return);
      break;
    }
    // 深侧无值时从浅库当前项开始收尾，仍受对象键上界约束。
    if (!latest_dp.has_value()) {
      // continue with the shallow store
      dout(10) << fmt::format("collecting from shallow store") << dendl;
      collect_specific_store(
	  shallow_db->backend, latest_sh, errors, end_key, max_return);
      break;
    }

    // we have results from both stores. Select the one with a lower key.
    // If the keys are equal, combine the errors.
    // 同键只输出一条，合并后两个游标都必须越过该键。
    if (latest_sh->last_key == latest_dp->last_key) {
      auto bl = merge_encoded_error_wrappers(latest_sh, latest_dp);
      errors.push_back(bl);
      latest_sh = shallow_db->backend.get_1st_after_key(latest_sh->last_key);
      latest_dp = deep_db->backend.get_1st_after_key(latest_dp->last_key);

    // 浅侧键较小时仅消费浅侧，留住深侧当前项供下一轮比较。
    } else if (latest_sh->last_key < latest_dp->last_key) {
      dout(20) << fmt::format("shallow store element ({})", latest_sh->last_key)
	       << dendl;
      errors.push_back(latest_sh->data);
      latest_sh = shallow_db->backend.get_1st_after_key(latest_sh->last_key);
    } else {
      dout(20) << fmt::format("deep store element ({})", latest_dp->last_key)
	       << dendl;
      // 深侧键较小时对称推进深侧，浅侧游标保持不动。
      errors.push_back(latest_dp->data);
      latest_dp = deep_db->backend.get_1st_after_key(latest_dp->last_key);
    }
    // 按输出对象数扣减额度，同键消费两个输入也只减一。
    max_return--;
  }

  dout(10) << fmt::format("{} errors reported", errors.size()) << dendl;
  return errors;
}
}  // namespace Scrub
