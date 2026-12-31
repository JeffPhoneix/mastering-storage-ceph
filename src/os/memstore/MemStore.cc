// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2013 Inktank
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "acconfig.h"

#ifdef HAVE_SYS_MOUNT_H
#include <sys/mount.h>
#endif

#ifdef HAVE_SYS_PARAM_H
#include <sys/param.h>
#endif

#include "include/types.h"
#include "include/stringify.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/JSONFormatter.h"
#include "MemStore.h"
#include "include/compat.h"

#define dout_context cct
#define dout_subsys ceph_subsys_memstore
#undef dout_prefix
#define dout_prefix *_dout << "memstore(" << path << ") "

using ceph::decode;
using ceph::encode;

// for comparing collections for lock ordering
// 按集合实例地址比较引用，标识符的字典序不参与比较。
bool operator>(const MemStore::CollectionRef& l,
	       const MemStore::CollectionRef& r)
{
  return (unsigned long)l.get() > (unsigned long)r.get();
}


// 有存储路径时先恢复集合，再允许后台线程接收完成通知。
int MemStore::mount()
{
  int r = 0;
  // 空路径实例直接使用内存状态，不需要集合清单。
  if (!path.empty()) {
    // 按清单逐个装入对象并累加用量。
    r = _load();
    // 读文件失败就返回原错误，此时回调线程尚未启动。
    if (r < 0)
      return r;
  }
  // 即使没有文件路径，异步应用和提交通知仍需执行线程。
  finisher.start();
  return 0;
}

// 卸载先结束回调处理，再决定是否把内存集合写入文件。
int MemStore::umount()
{
  // 等到队列为空且正在执行的回调也已结束，调用方需先停止新提交。
  finisher.wait_for_empty();
  // 停止线程后即使后续保存失败也不会在此重启。
  finisher.stop();
  // 空路径跳过文件保存，有路径则直接向上返回保存结果。
  if (!path.empty()) {
    return _save();
  }
  return 0;
}

// 在外层已停止修改集合的前提下，先写各集合内容再写清单。
int MemStore::_save()
{
  dout(10) << __func__ << dendl;
  dump_all();
  // 清单只收录正式目录中的集合标识。
  std::set<coll_t> collections;
  // 每个集合单独编码到新的缓冲链，逐个覆盖同名文件。
  for (auto p = coll_map.begin(); p != coll_map.end(); ++p) {
    dout(20) << __func__ << " coll " << p->first << " " << p->second << dendl;
    collections.insert(p->first);
    ceph::buffer::list bl;
    // 正式目录中的占位引用必须已经替换为实际集合。
    ceph_assert(p->second);
    // 由集合写入布局标记、对象数据和元数据。
    p->second->encode(bl);
    // 文件名与装载端依据集合标识构造的名称一致。
    std::string fn = path + "/" + stringify(p->first);
    // 文件写入会先截短旧内容，此处没有跨文件的原子替换。
    int r = bl.write_file(fn.c_str());
    // 中途出错即停止，已经改写的集合文件不会回滚。
    if (r < 0)
      return r;
  }

  // 所有集合文件写完才开始更新下次挂载的入口文件。
  std::string fn = path + "/collections";
  ceph::buffer::list bl;
  // 编码的是标识集合，已删除集合遗留的文件不再列入。
  encode(collections, bl);
  // 写清单与逐对象事务的提交通知相互独立。
  int r = bl.write_file(fn.c_str());
  // 清单写失败也会使卸载返回错误，前面的文件仍已写过。
  if (r < 0)
    return r;

  return 0;
}

void MemStore::dump_all()
{
  auto f = ceph::Formatter::create("json-pretty");
  f->open_object_section("store");
  dump(f);
  f->close_section();
  dout(0) << "dump:";
  f->flush(*_dout);
  *_dout << dendl;
  delete f;
}

void MemStore::dump(ceph::Formatter *f)
{
  f->open_array_section("collections");
  for (auto p = coll_map.begin(); p != coll_map.end(); ++p) {
    f->open_object_section("collection");
    f->dump_string("name", stringify(p->first));

    f->open_array_section("xattrs");
    for (auto q = p->second->xattr.begin();
	 q != p->second->xattr.end();
	 ++q) {
      f->open_object_section("xattr");
      f->dump_string("name", q->first);
      f->dump_int("length", q->second.length());
      f->close_section();
    }
    f->close_section();

    f->open_array_section("objects");
    for (auto q = p->second->object_map.begin();
	 q != p->second->object_map.end();
	 ++q) {
      f->open_object_section("object");
      f->dump_string("name", stringify(q->first));
      if (q->second)
	q->second->dump(f);
      f->close_section();
    }
    f->close_section();

    f->close_section();
  }
  f->close_section();
}

// 按清单逐个恢复集合，只有完成解码的集合才加入目录。
int MemStore::_load()
{
  dout(10) << __func__ << dendl;
  ceph::buffer::list bl;
  // 只读取固定名称的清单，不扫描目录猜测有哪些集合。
  std::string fn = path + "/collections";
  std::string err;
  // 先取得全部集合标识的编码，再尝试读取单个集合。
  int r = bl.read_file(fn.c_str(), &err);
  // 清单缺失也直接报错，空清单应由格式化步骤显式创建。
  if (r < 0)
    return r;

  std::set<coll_t> collections;
  auto p = bl.cbegin();
  // 解码失败在此没有转换成文件读取错误码。
  decode(collections, p);

  // 按清单中的标识逐一定位对应的集合文件。
  for (auto q = collections.begin();
       q != collections.end();
       ++q) {
    std::string fn = path + "/" + stringify(*q);
    ceph::buffer::list cbl;
    // 每轮使用独立缓冲链，避免混入清单或上一个集合的内容。
    int r = cbl.read_file(fn.c_str(), &err);
    // 出错时之前装入的集合和累计值仍保留，原实例重试不会自动清零。
    if (r < 0)
      return r;
    // 用清单标识创建集合，文件内的布局标记随后覆盖默认配置。
    auto c = ceph::make_ref<Collection>(cct, *q);
    auto p = cbl.cbegin();
    // 从文件起点重建对象内容和两张索引。
    c->decode(p);
    // 先发布完整集合，再按其对象逻辑长度增加总用量。
    coll_map[*q] = c;
    used_bytes += c->used_bytes();
  }

  dump_all();

  return 0;
}

// 元数据按键写入，空路径与有路径使用不同的存储位置。
int MemStore::write_meta(const std::string& key, const std::string& value)
{
  // 空路径的标识和类型只随当前实例存活。
  if (path.empty()) {
    // In-memory mode: store metadata in memory
    // 持有元数据锁直至覆盖完成，避免读者取到更新中的字符串。
    std::lock_guard l{meta_lock};
    meta_map[key] = value;
    return 0;
  }
  // Disk mode: use parent implementation
  // 基类按键名写文件并附加换行，写入错误直接传回。
  return ObjectStore::write_meta(key, value);
}

// 从写入时选定的同一位置读取存储元数据。
int MemStore::read_meta(const std::string& key, std::string *value)
{
  if (path.empty()) {
    // In-memory mode: read metadata from memory
    // 查找和复制值使用同一把锁，避免并发覆盖使迭代器内容变化。
    std::lock_guard l{meta_lock};
    auto it = meta_map.find(key);
    // 未命中时保留输出原值，让格式化流程识别首次创建。
    if (it == meta_map.end()) {
      return -ENOENT;
    }
    *value = it->second;
    return 0;
  }
  // Disk mode: use parent implementation
  // 文件模式由基类读取文本并去除尾部空白。
  return ObjectStore::read_meta(key, value);
}

// 设置存储标识时要求元数据写入成功。
void MemStore::set_fsid(uuid_d u)
{
  // 将二进制标识转成与格式化流程一致的文本。
  int r = write_meta("fsid", stringify(u));
  // 接口没有错误返回值，写失败触发断言。
  ceph_assert(r >= 0);
}

// 读取已初始化实例的标识，缺失或格式错误都违反前提。
uuid_d MemStore::get_fsid()
{
  std::string fsid_str;
  // 通过统一元数据入口兼容无路径实例。
  int r = read_meta("fsid", &fsid_str);
  // 必须先读成功才能解释字符串。
  ceph_assert(r >= 0);
  uuid_d uuid;
  // 解析结果单独校验，避免把损坏的文本当作有效标识。
  bool b = uuid.parse(fsid_str.c_str());
  ceph_assert(b);
  return uuid;
}

// 格式化时复用已有标识，有路径时重新写入空集合清单。
int MemStore::mkfs()
{
  std::string fsid_str;
  // 先判断标识是否存在，避免把读取故障当成新实例。
  int r = read_meta("fsid", &fsid_str);
  // 只有明确缺失才生成新标识。
  if (r == -ENOENT) {
    uuid_d fsid;
    // 生成随机标识后转换成下次读取所需的文本。
    fsid.generate_random();
    fsid_str = stringify(fsid);
    // 先保存标识，再初始化集合入口。
    r = write_meta("fsid", fsid_str);
    // 写入失败立即返回，尚未写清单或类型。
    if (r < 0)
      return r;
    dout(1) << __func__ << " new fsid " << fsid_str << dendl;
  // 其他读错误原样上交，不能用新标识覆盖原值。
  } else if (r < 0) {
    return r;
  } else {  
    dout(1) << __func__ << " had fsid " << fsid_str << dendl;
  }

  // 即使复用了标识，指定路径时仍会覆盖原清单。
  if (!path.empty()) {
    std::string fn = path + "/collections";
    derr << path << dendl;
    ceph::buffer::list bl;
    std::set<coll_t> collections;
    // 空集合也按集合编码格式写出，以便首次挂载正常解码。
    encode(collections, bl);
    r = bl.write_file(fn.c_str());
    // 清单失败时可能已经保存标识，本次不再写类型。
    if (r < 0)
      return r;
  }

  // 最后记录供工厂识别的后端名称。
  r = write_meta("type", "memstore");
  // 类型写入失败不撤销前面的初始化。
  if (r < 0)
    return r;

  return 0;
}

// 按配置容量和对象逻辑字节数估算可用空间。
int MemStore::statfs(struct store_statfs_t *st, osd_alert_list_t* alerts)
{
  dout(10) << __func__ << dendl;
  // 调用方提供告警列表时清除上次结果。
  if (alerts) {
    alerts->clear(); // returns nothing for now
  }
  // 先重置未由本后端填充的统计字段。
  st->reset();
  // 总量取配置字节数，不查询路径所在文件系统。
  st->total = cct->_conf->memstore_device_bytes;
  // 逻辑用量包括稀疏空洞，剩余量按有符号值以零为下限。
  st->available = std::max<int64_t>(st->total - used_bytes, 0);
  dout(10) << __func__ << ": used_bytes: " << used_bytes
	   << "/" << cct->_conf->memstore_device_bytes << dendl;
  return 0;
}

// 全局计数无法区分存储池，返回不支持且不填输出。
int MemStore::pool_statfs(uint64_t pool_id, struct store_statfs_t *buf,
			  bool *per_pool_omap)
{
  return -ENOTSUP;
}

objectstore_perf_stat_t MemStore::get_cur_stats()
{
  // fixme
  return objectstore_perf_stat_t();
}

// 从正式目录取得集合引用，供事务操作在释放目录锁后继续使用。
MemStore::CollectionRef MemStore::get_collection(const coll_t& cid)
{
  // 共享锁排除集合发布和移除，覆盖查找及引用复制。
  std::shared_lock l{coll_lock};
  auto cp = coll_map.find(cid);
  // 未发布或已经移除的集合都返回空引用。
  if (cp == coll_map.end())
    return CollectionRef();
  return cp->second;
}

// 先为创建事务准备可用句柄，正式可见性由创建操作决定。
ObjectStore::CollectionHandle MemStore::create_new_collection(const coll_t& cid)
{
  // 与正式发布共用独占锁，避免取走尚未登记的句柄。
  std::lock_guard l{coll_lock};
  // 构造时读取当前集合数据布局配置。
  auto c = ceph::make_ref<Collection>(cct, cid);
  // 同标识的暂存项会被替换，正式目录此时仍未改变。
  new_coll_map[cid] = c;
  return c;
}


// ---------------
// read operations

// 先判断句柄指向的集合是否仍有效，再查对象目录。
bool MemStore::exists(CollectionHandle &c_, const ghobject_t& oid)
{
  Collection *c = static_cast<Collection*>(c_.get());
  dout(10) << __func__ << " " << c->get_cid() << " " << oid << dendl;
  // 已销毁的集合即使仍被句柄引用也报告不存在。
  if (!c->exists)
    return false;

  // Perform equivalent of c->get_object_(oid) != NULL. In C++11 the
  // shared_ptr needs to be compared to nullptr.
  // 哈希查找返回的强引用可直接用于判断是否命中。
  return (bool)c->get_object(oid);
}

// 根据对象逻辑长度合成文件状态，未使用允许输入输出错误的参数。
int MemStore::stat(
  CollectionHandle &c_,
  const ghobject_t& oid,
  struct stat *st,
  bool allow_eio)
{
  Collection *c = static_cast<Collection*>(c_.get());
  dout(10) << __func__ << " " << c->cid << " " << oid << dendl;
  // 旧句柄对应的集合已销毁时无需再查对象。
  if (!c->exists)
    return -ENOENT;
  // 取得对象引用以便在集合索引锁外读取长度。
  ObjectRef o = c->get_object(oid);
  // 对象缺失和集合失效向上返回同一错误。
  if (!o)
    return -ENOENT;
  // 稀疏对象也按包含空洞的字节数报告大小。
  st->st_size = o->get_size();
  // 按固定的 4096 字节块向上取整，与分页配置无关。
  st->st_blksize = 4096;
  st->st_blocks = (st->st_size + st->st_blksize - 1) / st->st_blksize;
  // 链接数固定为一，不统计内部引用数量。
  st->st_nlink = 1;
  return 0;
}

// 集合选项不会改变已选择的内存布局。
int MemStore::set_collection_opts(
  CollectionHandle& ch,
  const pool_opts_t& opts)
{
  return -EOPNOTSUPP;
}

// 校验对象及字节范围后，把读取交给集合所选的数据布局。
int MemStore::read(
  CollectionHandle &c_,
  const ghobject_t& oid,
  uint64_t offset,
  size_t len,
  ceph::buffer::list& bl,
  uint32_t op_flags)
{
  Collection *c = static_cast<Collection*>(c_.get());
  dout(10) << __func__ << " " << c->cid << " " << oid << " "
	   << offset << "~" << len << dendl;
  // 句柄尚存但集合已销毁时返回不存在。
  if (!c->exists)
    return -ENOENT;
  // 用对象强引用覆盖边界判断和后续数据读取。
  ObjectRef o = c->get_object(oid);
  // 缺失对象与读到文件末尾的空结果需要区分。
  if (!o)
    return -ENOENT;
  // 从末尾或更远处读取直接返回零，尚未清空输出缓冲。
  if (offset >= o->get_size())
    return 0;
  size_t l = len;
  // 只有起点和长度同时为零才将请求扩展到整个对象。
  if (l == 0 && offset == 0)  // note: len == 0 means read the entire object
    l = o->get_size();
  // 越过末尾时仅交给底层实际可读的部分。
  else if (offset + l > o->get_size())
    l = o->get_size() - offset;
  // 通过前面的早退检查后才替换调用者原有数据。
  bl.clear();
  // 两种布局都返回读取字节数，此处不按操作标志改变策略。
  return o->read(offset, l, bl);
}

// 将逻辑区间查询结果转换为缓冲链形式。
int MemStore::fiemap(CollectionHandle& ch, const ghobject_t& oid,
		     uint64_t offset, size_t len, ceph::buffer::list& bl)
{
  std::map<uint64_t, uint64_t> destmap;
  // 复用表形式的边界裁剪和对象查找。
  int r = fiemap(ch, oid, offset, len, destmap);
  // 只在查询成功后追加编码，失败时保留原输出。
  if (r >= 0)
    encode(destmap, bl);
  return r;
}

// 用一个逻辑区间描述请求，分页对象的空洞也包括在内。
int MemStore::fiemap(CollectionHandle& ch, const ghobject_t& oid,
		     uint64_t offset, size_t len, std::map<uint64_t, uint64_t>& destmap)
{
  dout(10) << __func__ << " " << ch->cid << " " << oid << " " << offset << "~"
	   << len << dendl;
  Collection *c = static_cast<Collection*>(ch.get());
  // 这里只判断指针是否为空，前面的日志已使用句柄，调用者仍应传入有效句柄。
  if (!c)
    return -ENOENT;

  // 通过对象目录取得用于裁剪的逻辑长度。
  ObjectRef o = c->get_object(oid);
  // 查不到对象时无法生成映射。
  if (!o)
    return -ENOENT;
  size_t l = len;
  // 请求右端越界时把长度限制到对象末尾。
  if (offset + l > o->get_size())
    l = o->get_size() - offset;
  // 起点已在末尾之外时不写入区间，仍按查询成功返回。
  if (offset >= o->get_size())
    goto out;
  // 以字节偏移为键保存长度，零长度在此不会扩展为整对象。
  destmap[offset] = l;
 out:
  return 0;
}

// 按属性名读取二进制值，区分对象不可见和属性缺失。
int MemStore::getattr(CollectionHandle &c_, const ghobject_t& oid,
		      const char *name, ceph::buffer::ptr& value)
{
  Collection *c = static_cast<Collection*>(c_.get());
  dout(10) << __func__ << " " << c->cid << " " << oid << " " << name << dendl;
  // 集合已销毁时不再访问其属性目录。
  if (!c->exists)
    return -ENOENT;
  // 先取得持有属性的对象，缺失时返回对象不存在。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  std::string k(name);
  // 在同一临界区检查并取值，防止删除后下标访问重新插入空属性。
  std::lock_guard lock{o->xattr_mutex};
  // 对象存在但没有此名称时返回无数据错误。
  if (!o->xattr.count(k)) {
    return -ENODATA;
  }
  // 输出保留属性缓冲的引用，解锁后仍可使用。
  value = o->xattr[k];
  return 0;
}

// 将对象当前整张扩展属性表复制到输出。
int MemStore::getattrs(CollectionHandle &c_, const ghobject_t& oid,
		       std::map<std::string,ceph::buffer::ptr,std::less<>>& aset)
{
  Collection *c = static_cast<Collection*>(c_.get());
  dout(10) << __func__ << " " << c->cid << " " << oid << dendl;
  // 已失效的集合句柄不能用于读取属性。
  if (!c->exists)
    return -ENOENT;

  // 对象查找失败时不覆盖调用者的表。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 持锁复制全部属性，避免与批量设置或清空交错。
  std::lock_guard lock{o->xattr_mutex};
  aset = o->xattr;
  return 0;
}

// 追加正式集合目录中的标识，不保证哈希遍历顺序。
int MemStore::list_collections(std::vector<coll_t>& ls)
{
  dout(10) << __func__ << dendl;
  // 共享锁使整个遍历期间目录不会扩容或删除项。
  std::shared_lock l{coll_lock};
  // 每个正式集合追加一次，暂存句柄不参与列举。
  for (auto p = coll_map.begin(); p != coll_map.end(); ++p) {
    ls.push_back(p->first);
  }
  return 0;
}

// 根据正式目录判断集合是否已经发布。
bool MemStore::collection_exists(const coll_t& cid)
{
  dout(10) << __func__ << " " << cid << dendl;
  // 在读锁内检查键，避免观察到创建过程中的占位项。
  std::shared_lock l{coll_lock};
  return coll_map.count(cid);
}

// 从集合的有序索引判断是否还有对象。
int MemStore::collection_empty(CollectionHandle& ch, bool *empty)
{
  dout(10) << __func__ << " " << ch->cid << dendl;
  // 保留集合引用直到判空结果写回。
  CollectionRef c = static_cast<Collection*>(ch.get());
  // 共享锁排除增删对象和拆分迁移。
  std::shared_lock l{c->lock};
  *empty = c->object_map.empty();
  return 0;
}

// 读取集合当前用于对象归属匹配的位数。
int MemStore::collection_bits(CollectionHandle& ch)
{
  dout(10) << __func__ << " " << ch->cid << dendl;
  Collection *c = static_cast<Collection*>(ch.get());
  // 与拆分和合并更新位数使用同一把集合锁。
  std::shared_lock l{c->lock};
  return c->bits;
}

// 在指定区间按对象标识分页，续读从首个未返回的键开始。
int MemStore::collection_list(CollectionHandle& ch,
			      const ghobject_t& start,
			      const ghobject_t& end,
			      int max,
			      std::vector<ghobject_t> *ls, ghobject_t *next)
{
  Collection *c = static_cast<Collection*>(ch.get());
  // 遍历和计算续读键共用读锁，避免对象移动使迭代器失效。
  std::shared_lock l{c->lock};

  dout(10) << __func__ << " cid " << ch->cid << " start " << start
	   << " end " << end << dendl;
  // 包含与起点相等的对象，便于直接使用上次返回的续读键。
  auto p = c->object_map.lower_bound(start);
  // 输出已有条目也计入上限，右边界本身不返回。
  while (p != c->object_map.end() &&
	 ls->size() < (unsigned)max &&
	 p->first < end) {
    // 每追加一个标识就推进到下个候选项。
    ls->push_back(p->first);
    ++p;
  }
  // 调用者可省略续读位置。
  if (next != NULL) {
    // 只有耗尽整张表才写最大标识，因区间截止而停时仍返回当前键。
    if (p == c->object_map.end())
      *next = ghobject_t::get_max();
    else
      *next = p->first;
  }
  dout(10) << __func__ << " cid " << ch->cid << " got " << ls->size() << dendl;
  return 0;
}

// 一次取回同一对象的映射头和全部键值。
int MemStore::omap_get(
  CollectionHandle& ch,                ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  ceph::buffer::list *header,      ///< [out] omap header
  std::map<std::string, ceph::buffer::list> *out /// < [out] Key to value map
  )
{
  dout(10) << __func__ << " " << ch->cid << " " << oid << dendl;
  Collection *c = static_cast<Collection*>(ch.get());

  // 先定位对象，缺失时不改动两个输出。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 此处独占映射锁，防止复制两部分之间插入更新。
  std::lock_guard lock{o->omap_mutex};
  *header = o->omap_header;
  *out = o->omap;
  return 0;
}

// 单独取出映射头，空头与对象缺失有不同的返回结果。
int MemStore::omap_get_header(
  CollectionHandle& ch,                ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  ceph::buffer::list *header,      ///< [out] omap header
  bool allow_eio ///< [in] don't assert on eio
  )
{
  dout(10) << __func__ << " " << ch->cid << " " << oid << dendl;
  Collection *c = static_cast<Collection*>(ch.get());
  // 查找失败返回不存在，允许设备错误的参数不参与内存读取。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 独占锁阻止清空或替换头部与复制并发。
  std::lock_guard lock{o->omap_mutex};
  *header = o->omap_header;
  return 0;
}

// 按请求的键集合提取已有键值。
int MemStore::omap_get_values(
  CollectionHandle& ch,                    ///< [in] Collection containing oid
  const ghobject_t &oid,       ///< [in] Object containing omap
  const std::set<std::string> &keys,     ///< [in] Keys to get
  std::map<std::string, ceph::buffer::list> *out ///< [out] Returned keys and values
  )
{
  dout(10) << __func__ << " " << ch->cid << " " << oid << dendl;
  Collection *c = static_cast<Collection*>(ch.get());
  // 对象缺失是整次查询失败，单键缺失则跳过。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 独占映射锁覆盖整批查找，避免批次中途被改写。
  std::lock_guard lock{o->omap_mutex};
  // 遍历请求键而非扫描全部映射。
  for (auto p = keys.begin(); p != keys.end(); ++p) {
    auto q = o->omap.find(*p);
    // 只插入命中项，输出表中已有的同名项不会被覆盖。
    if (q != o->omap.end())
      out->insert(*q);
  }
  return 0;
}

// 判断一组键是否存在，无须返回对应的值。
int MemStore::omap_check_keys(
  CollectionHandle& ch,                ///< [in] Collection containing oid
  const ghobject_t &oid,   ///< [in] Object containing omap
  const std::set<std::string> &keys, ///< [in] Keys to check
  std::set<std::string> *out         ///< [out] Subset of keys defined on oid
  )
{
  dout(10) << __func__ << " " << ch->cid << " " << oid << dendl;
  Collection *c = static_cast<Collection*>(ch.get());
  // 先确认对象存在，避免将缺失对象误报为没有匹配键。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 锁住映射直到所有请求键都已检查。
  std::lock_guard lock{o->omap_mutex};
  // 每个请求键单独查找，结果只收集交集。
  for (auto p = keys.begin(); p != keys.end(); ++p) {
    auto q = o->omap.find(*p);
    // 仅把命中的键名加入输出集合。
    if (q != o->omap.end())
      out->insert(*p);
  }
  return 0;
}

// 从指定键边界起逐项调用访问函数，通过返回值区分主动停止与自然耗尽。
int MemStore::omap_iterate(
  CollectionHandle &ch,   ///< [in] collection
  const ghobject_t &oid, ///< [in] object
  ObjectStore::omap_iter_seek_t start_from, ///< [in] where the iterator should point to at the beginning
  std::function<omap_iter_ret_t(std::string_view, std::string_view)> f)
{
  Collection *c = static_cast<Collection*>(ch.get());
  // 缺失对象时不调用访问函数，直接返回负错误码。
  ObjectRef o = c->get_object(oid);
  if (!o) {
    return -ENOENT;
  }

  // 默认按自然耗尽返回，只有访问函数要求停止才置位。
  bool more = false;
  {
    // 共享锁跨越回调，回调期间不能重入需要独占同一映射锁的操作。
    std::shared_lock lock{o->omap_mutex};

    // obtain seek the iterator
    decltype(o->omap)::iterator it;
    {
      // 下界查找包含等于起点的键。
      if (start_from.seek_type == omap_iter_seek_t::LOWER_BOUND) {
        it = o->omap.lower_bound(start_from.seek_position);
      } else {
        // 上界查找跳过相等键，适合从上次已处理的键之后继续。
        it = o->omap.upper_bound(start_from.seek_position);
      }
    }

    // iterate!
    // 按键序前进直到表尾或回调要求停止。
    while (it != o->omap.end()) {
      // potentially rectifying memcpy but who cares for memstore?
      // 值视图按实际字节长度构造，可包含零字节，回调不能假定其长期有效。
      omap_iter_ret_t ret =
        f(it->first, std::string_view{it->second.c_str(), it->second.length()});
      // 即使在最后一项要求停止也返回一，此处没有探测后继。
      if (ret == omap_iter_ret_t::STOP) {
        more = true;
        break;
      // 只有继续指令才推进迭代器。
      } else if (ret == omap_iter_ret_t::NEXT) {
        ++it;
      } else {
        // 约定外的访问结果无法确定推进方式，直接终止。
        ceph_abort();
      }
    }
  }
  return more;
}


// ---------------
// write operations

// 按提交句柄同步执行整批事务，再按回调类别分别通知。
int MemStore::queue_transactions(
  CollectionHandle& ch,
  std::vector<Transaction>& tls,
  TrackedOpRef op,
  ThreadPool::TPHandle *handle)
{
  // because memstore operations are synchronous, we can implement the
  // Sequencer with a mutex. this guarantees ordering on a given sequencer,
  // while allowing operations on different sequencers to happen in parallel
  // 排序依据是传入的集合句柄，跟踪请求参数未参与排序或执行。
  Collection *c = static_cast<Collection*>(ch.get());
  // 同一句柄的下一批要等本批完成同步回调和异步入队才能进入，读路径不取此锁。
  std::unique_lock lock{c->sequencer_mutex};

  // 按向量顺序执行，后一事务能使用前一事务刚发布的集合。
  for (auto p = tls.begin(); p != tls.end(); ++p) {
    // poke the TPHandle heartbeat just to exercise that code path
    // 只有调用者提供线程池句柄时才刷新本轮处理的超时计时。
    if (handle)
      handle->reset_tp_timeout();

    // 在当前线程直接修改内存，异常离开时不会走到下方成功通知。
    _do_transaction(*p);
  }

  Context *on_apply = NULL, *on_apply_sync = NULL, *on_commit = NULL;
  // 按事务顺序移出各自的回调链，分别合并成至多三个上下文。
  ObjectStore::Transaction::collect_contexts(tls, &on_apply, &on_commit,
					     &on_apply_sync);
  // 同步应用回调在排序锁内立即完成，不能在此重入同一提交锁。
  if (on_apply_sync)
    on_apply_sync->complete(0);
  // 异步应用回调交给本实例的回调线程，入队后可随即执行。
  if (on_apply)
    finisher.queue(on_apply);
  // 提交通知随后送往同一队列，没有设备写入或集合文件保存作为前置条件。
  if (on_commit)
    finisher.queue(on_commit);
  // 返回成功时内存操作已经执行，异步回调未必已经结束。
  return 0;
}

// 按操作流顺序消费固定字段和变长数据，逐项判断错误是否可忽略。
void MemStore::_do_transaction(Transaction& t)
{
  // 迭代器同时维护操作位置、标识索引和变长数据游标。
  Transaction::iterator i = t.begin();
  // 操作位置从零起计，失败时标出本事务内的具体步骤。
  int pos = 0;

  // 只要还有操作就继续，已应用的步骤不留撤销副本。
  while (i.have_op()) {
    // 读取一个定长操作并推进操作指针，载荷由对应分支消费。
    Transaction::Op *op = i.decode_op();
    // 每项从成功开始，空操作不会沿用上一项的返回值。
    int r = 0;

    switch (op->op) {
    // 空操作没有附加数据，也不修改对象。
    case Transaction::OP_NOP:
      break;
    // 触碰和创建在此共用确保存在的语义，不拒绝已有对象。
    case Transaction::OP_TOUCH:
    case Transaction::OP_CREATE:
      {
        // 通过事务内的集合表和对象表把数字索引还原成完整标识。
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
	// 只补建缺失对象，已有对象不会被截断。
	r = _touch(cid, oid);
      }
      break;

    case Transaction::OP_WRITE:
      {
        // 按本条操作指定的集合和对象定位写入目标。
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 偏移和长度都以字节计，数据本身另存于变长区。
        uint64_t off = op->off;
        uint64_t len = op->len;
	// 取得整笔事务的访问提示，内存写路径不据此安排设备操作。
	uint32_t fadvise_flags = i.get_fadvise_flags();
        ceph::buffer::list bl;
        // 即使随后跳过写数据也要消费载荷，保持下一个操作的解码位置。
        i.decode_bl(bl);
	// 写入时核对声明长度并按对象实际增长量记账。
	r = _write(cid, oid, off, len, bl, fadvise_flags);
      }
      break;

    case Transaction::OP_ZERO:
      {
        // 清零目标由索引给出，操作只携带区间而不携带零缓冲。
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        uint64_t off = op->off;
        uint64_t len = op->len;
	// 构造零数据走普通写路径，必要时会扩展对象。
	r = _zero(cid, oid, off, len);
      }
      break;

    // 旧的缓存裁剪指令在这里不触发任何页回收。
    case Transaction::OP_TRIMCACHE:
      {
        // deprecated, no-op
      }
      break;

    case Transaction::OP_TRUNCATE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 截断指令把新的逻辑字节数放在偏移字段。
        uint64_t off = op->off;
	// 首次写超级块前对象可能尚不存在，此时下方会容忍截断失败并继续写入。
	r = _truncate(cid, oid, off);
      }
      break;

    case Transaction::OP_REMOVE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
	// 删除对象同时移除查找和遍历入口。
	r = _remove(cid, oid);
      }
      break;

    case Transaction::OP_SETATTR:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 先取属性名，再从同一载荷游标取二进制值。
        std::string name = i.decode_string();
        ceph::buffer::list bl;
        // 按编码长度读取值，不以字符串结束符判断边界。
        i.decode_bl(bl);
	std::map<std::string, ceph::buffer::ptr> to_set;
	// 将单项值复制成连续缓冲并包装成批量接口所需的表。
	to_set[name] = ceph::buffer::ptr(bl.c_str(), bl.length());
	// 单项和批量更新共用属性锁与覆盖规则。
	r = _setattrs(cid, oid, to_set);
      }
      break;

    case Transaction::OP_SETATTRS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
	std::map<std::string, ceph::buffer::ptr> aset;
        // 解出本次要更新的属性子集。
        i.decode_attrset(aset);
	// 合并到已有属性表，未列出的名称仍保留。
	r = _setattrs(cid, oid, aset);
      }
      break;

    case Transaction::OP_RMATTR:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 单项删除只需从变长区取属性名。
        std::string name = i.decode_string();
	// 缺失属性返回的无数据错误会被统一容忍。
	r = _rmattr(cid, oid, name.c_str());
      }
      break;

    case Transaction::OP_RMATTRS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
	// 清空对象属性表，不触及对象映射和数据。
	r = _rmattrs(cid, oid);
      }
      break;

    case Transaction::OP_CLONE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        // 源和目标共用集合，目标对象来自独立索引。
        ghobject_t noid = i.get_oid(op->dest_oid);
	// 整对象克隆还会替换目标的属性及映射。
	r = _clone(cid, oid, noid);
      }
      break;

    case Transaction::OP_CLONERANGE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        ghobject_t noid = i.get_oid(op->dest_oid);
        uint64_t off = op->off;
        uint64_t len = op->len;
	// 旧版区间克隆让源与目标共用同一个起点。
	r = _clone_range(cid, oid, noid, off, len, off);
      }
      break;

    case Transaction::OP_CLONERANGE2:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        ghobject_t noid = i.get_oid(op->dest_oid);
        uint64_t srcoff = op->off;
        uint64_t len = op->len;
        // 新版单独携带目标字节偏移，允许错位复制。
        uint64_t dstoff = op->dest_off;
	// 仅复制可读数据段，返回的非负长度不参与错误判断。
	r = _clone_range(cid, oid, noid, srcoff, len, dstoff);
      }
      break;

    case Transaction::OP_MKCOLL:
      {
        coll_t cid = i.get_cid(op->cid);
	// 取出预创建的句柄并用事务携带的拆分位数发布集合。
	r = _create_collection(cid, op->split_bits);
      }
      break;

    case Transaction::OP_COLL_HINT:
      {
        coll_t cid = i.get_cid(op->cid);
        uint32_t type = op->hint;
        ceph::buffer::list hint;
        // 无论能否识别提示类型都先消费完整载荷。
        i.decode_bl(hint);
        auto hiter = hint.cbegin();
        // 仅预计对象数提示有对应的字段解码规则。
        if (type == Transaction::COLL_HINT_EXPECTED_NUM_OBJECTS) {
          uint32_t pg_num;
          uint64_t num_objs;
          // 按编码顺序先取归置组数，再取预计对象总数。
          decode(pg_num, hiter);
          decode(num_objs, hiter);
          // 当前实现接受提示但不会提前分配对象。
          r = _collection_hint_expected_num_objs(cid, pg_num, num_objs);
        } else {
          // Ignore the hint
          dout(10) << "Unrecognized collection hint type: " << type << dendl;
        }
      }
      break;

    case Transaction::OP_RMCOLL:
      {
        coll_t cid = i.get_cid(op->cid);
	// 删除前检查集合为空，仍有对象会进入不可忽略的错误分支。
	r = _destroy_collection(cid);
      }
      break;

    case Transaction::OP_COLL_ADD:
      {
        // 原集合从普通字段取得，新增引用的集合从目标字段取得。
        coll_t ocid = i.get_cid(op->cid);
        coll_t ncid = i.get_cid(op->dest_cid);
        ghobject_t oid = i.get_oid(op->oid);
	// 辅助函数以目标为首参，只增加引用，不移除原目录项。
	r = _collection_add(ncid, ocid, oid);
      }
      break;

    case Transaction::OP_COLL_REMOVE:
       {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
	// 从指定集合解绑与普通删除共用索引和用量更新路径。
	r = _remove(cid, oid);
       }
      break;

    // 废弃的移动操作直接终止，不能退化为成功的空操作。
    case Transaction::OP_COLL_MOVE:
      ceph_abort_msg("deprecated");
      break;

    case Transaction::OP_COLL_MOVE_RENAME:
      {
        // 分别解析原名与新名所在的集合和对象索引。
        coll_t oldcid = i.get_cid(op->cid);
        ghobject_t oldoid = i.get_oid(op->oid);
        coll_t newcid = i.get_cid(op->dest_cid);
        ghobject_t newoid = i.get_oid(op->dest_oid);
	// 底层要求两个句柄指向同一集合，已有目标也不能覆盖。
	r = _collection_move_rename(oldcid, oldoid, newcid, newoid);
	// 找不到集合或源对象均按无需移动继续。
	if (r == -ENOENT)
	  r = 0;
      }
      break;

    case Transaction::OP_TRY_RENAME:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oldoid = i.get_oid(op->oid);
        ghobject_t newoid = i.get_oid(op->dest_oid);
	// 尝试改名始终对同一集合操作。
	r = _collection_move_rename(cid, oldoid, cid, newoid);
	// 源名不存在时按成功处理，目标冲突仍交给统一错误分支。
	if (r == -ENOENT)
	  r = 0;
      }
      break;

    // 集合级属性写入未实现，不能套用对象属性接口。
    case Transaction::OP_COLL_SETATTR:
      {
	ceph_abort_msg("not implemented");
      }
      break;

    // 集合级属性删除同样会直接终止执行。
    case Transaction::OP_COLL_RMATTR:
      {
	ceph_abort_msg("not implemented");
      }
      break;

    // 集合本身改名没有实现，区别于集合内对象改名。
    case Transaction::OP_COLL_RENAME:
      {
	ceph_abort_msg("not implemented");
      }
      break;

    case Transaction::OP_OMAP_CLEAR:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
	// 清除对象映射时连同头部一起移除。
	r = _omap_clear(cid, oid);
      }
      break;
    case Transaction::OP_OMAP_SETKEYS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        ceph::buffer::list aset_bl;
        // 提取仍带条目数的编码键值序列，交给对象层逐项读取。
        i.decode_attrset_bl(&aset_bl);
	// 在对象映射锁内覆盖指定键。
	r = _omap_setkeys(cid, oid, aset_bl);
      }
      break;
    case Transaction::OP_OMAP_RMKEYS:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        ceph::buffer::list keys_bl;
        // 只提取编码键名集合，删除指令没有配套的值。
        i.decode_keyset_bl(&keys_bl);
	// 逐键删除，集合中没有命中的键不会中断操作。
	r = _omap_rmkeys(cid, oid, keys_bl);
      }
      break;
    case Transaction::OP_OMAP_RMKEYRANGE:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        std::string first, last;
        // 依次消费包含的起始键和不包含的结束键。
        first = i.decode_string();
        last = i.decode_string();
	// 按键排序定位两个边界后整段移除。
	r = _omap_rmkeyrange(cid, oid, first, last);
      }
      break;
    case Transaction::OP_OMAP_SETHEADER:
      {
        coll_t cid = i.get_cid(op->cid);
        ghobject_t oid = i.get_oid(op->oid);
        ceph::buffer::list bl;
        // 从载荷区取出完整头部，不按键值列表解析。
        i.decode_bl(bl);
	// 替换头部时保留已有键值。
	r = _omap_setheader(cid, oid, bl);
      }
      break;
    // 旧版拆分指令不再接受，只有新版会执行迁移。
    case Transaction::OP_SPLIT_COLLECTION:
      ceph_abort_msg("deprecated");
      break;
    case Transaction::OP_SPLIT_COLLECTION2:
      {
        coll_t cid = i.get_cid(op->cid);
        // 位数与余数共同决定哪些对象属于目标集合。
        uint32_t bits = op->split_bits;
        uint32_t rem = op->split_rem;
        coll_t dest = i.get_cid(op->dest_cid);
	// 按对象哈希低位筛选，两个集合都必须已发布才能迁移。
	r = _split_collection(cid, bits, rem, dest);
      }
      break;
    case Transaction::OP_MERGE_COLLECTION:
      {
        coll_t cid = i.get_cid(op->cid);
        // 此处的位数用于合并后的目标集合。
        uint32_t bits = op->split_bits;
        coll_t dest = i.get_cid(op->dest_cid);
	// 迁完全部索引后移除源集合。
	r = _merge_collection(cid, bits, dest);
      }
      break;

    // 分配提示不改变内存对象的页布局或容量记账。
    case Transaction::OP_SETALLOCHINT:
      {
        r = 0;
      }
      break;

    // 单独设置位数在此为空操作，实际位数由创建、拆分或合并维护。
    case Transaction::OP_COLL_SET_BITS:
      {
        r = 0;
      }
      break;

    // 未知指令不能安全跳过，直接终止以免继续误解事务。
    default:
      derr << "bad op " << op->op << dendl;
      ceph_abort();
    }

    // 只有负值才表示失败，区间克隆可返回正的字节数。
    if (r < 0) {
      bool ok = false;

      // 通常容忍目标缺失，但两版区间克隆、整对象克隆和集合加引用都依赖源存在。
      if (r == -ENOENT && !(op->op == Transaction::OP_CLONERANGE ||
			    op->op == Transaction::OP_CLONE ||
			    op->op == Transaction::OP_CLONERANGE2 ||
			    op->op == Transaction::OP_COLL_ADD))
	// -ENOENT is usually okay
	ok = true;
      // 删除缺失的扩展属性等同于已达到预期状态。
      if (r == -ENODATA)
	ok = true;

      // 未列入容忍范围的错误不会作为普通返回值交给提交者。
      if (!ok) {
	const char *msg = "unexpected error code";

	// 克隆要求源存在，缺失时不能把目标当成成功生成的副本。
	if (r == -ENOENT && (op->op == Transaction::OP_CLONERANGE ||
			     op->op == Transaction::OP_CLONE ||
			     op->op == Transaction::OP_CLONERANGE2))
	  msg = "ENOENT on clone suggests osd bug";

	// 空间不足也走不可恢复分支，不能只跳过当前写入后继续提交。
	if (r == -ENOSPC)
	  // For now, if we hit _any_ ENOSPC, crash, before we do any damage
	  // by partially applying transactions.
	  msg = "ENOSPC from MemStore, misconfigured cluster or insufficient memory";

	// 非空集合的删除失败保留原目录，随后仍走统一终止或抛错路径。
	if (r == -ENOTEMPTY) {
	  msg = "ENOTEMPTY suggests garbage data in osd data dir";
	  dump_all();
	}

	derr    << " error " << cpp_strerror(r) << " not handled on operation " << op->op
		<< " (op " << pos << ", counting from 0)" << dendl;
	dout(0) << msg << dendl;
	dout(0) << " transaction dump:\n";
	ceph::JSONFormatter f(true);
	f.open_object_section("transaction");
	t.dump(&f);
	f.close_section();
	f.flush(*_dout);
	*_dout << dendl;
        // 此前的修改没有回滚路径，按配置选择终止进程或抛出原错误码。
        if (!g_conf().get_val<bool>("objectstore_debug_throw_on_failed_txc")) {
	  ceph_abort_msg("unexpected error");
        } else {
	  // 抛出时跳过本批成功回调的收集，栈展开释放提交锁。
	  throw r;
        }
      }
    }

    // 成功或可容忍的失败都占一个操作位置。
    ++pos;
  }
}

// 在已发布的集合内确保对象存在，重复执行保留已有内容。
int MemStore::_touch(const coll_t& cid, const ghobject_t& oid)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 先取得正式集合引用，尚未发布时不能凭对象操作创建集合。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 由集合在同一把目录锁下查找或补建对象。
  c->get_or_create_object(oid);
  return 0;
}

// 把写入应用到对象内存，按逻辑长度变化更新全局用量。
int MemStore::_write(const coll_t& cid, const ghobject_t& oid,
		     uint64_t offset, size_t len, const ceph::buffer::list& bl,
		     uint32_t fadvise_flags)
{
  dout(10) << __func__ << " " << cid << " " << oid << " "
	   << offset << "~" << len << dendl;
  // 操作声明的字节数必须与解出的数据完全一致。
  ceph_assert(len == bl.length());

  // 集合缺失时返回错误，尚未插入对象。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 先确保对象存在，所以零长度写也可能创建空对象。
  ObjectRef o = c->get_or_create_object(oid);
  // 非空且未配置省略数据写入时才触碰对象内容。
  if (len > 0 && !cct->_conf->memstore_debug_omit_block_device_write) {
    // 记住覆盖前的逻辑长度，原地覆盖通常不改变用量。
    const ssize_t old_size = o->get_size();
    // 由具体布局处理空洞和覆盖，此处未转发底层写返回值。
    o->write(offset, bl);
    // 只累计长度差，越过旧末尾留下的空洞也计入。
    used_bytes += (o->get_size() - old_size);
  }

  return 0;
}

// 清零通过实际写入等长零缓冲实现。
int MemStore::_zero(const coll_t& cid, const ghobject_t& oid,
		    uint64_t offset, size_t len)
{
  dout(10) << __func__ << " " << cid << " " << oid << " " << offset << "~"
	   << len << dendl;
  ceph::buffer::list bl;
  // 生成指定字节数的零数据，不从页树打洞。
  bl.append_zero(len);
  // 复用写入的对象创建、调试开关和用量统计规则。
  return _write(cid, oid, offset, len, bl);
}

// 调整已有对象的长度，允许缩短或扩展。
int MemStore::_truncate(const coll_t& cid, const ghobject_t& oid, uint64_t size)
{
  dout(10) << __func__ << " " << cid << " " << oid << " " << size << dendl;
  // 未发布集合没有可截断的对象。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 仅查找已有对象，首次写入前的截断可能返回不存在。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 省略数据写入时连逻辑长度也保持原值。
  if (cct->_conf->memstore_debug_omit_block_device_write)
    return 0;
  // 保存变化前的大小，用于同时处理增长和缩减。
  const ssize_t old_size = o->get_size();
  // 按布局裁剪或扩展，并保留操作结果给事务解释器。
  int r = o->truncate(size);
  // 以执行后的实际长度重新计算用量差额。
  used_bytes += (o->get_size() - old_size);
  return r;
}

// 从集合目录移除对象引用，外部仍持有的对象可继续存活。
int MemStore::_remove(const coll_t& cid, const ghobject_t& oid)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 先持有集合引用，查找失败时无需改动全局统计。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;
  // 独占目录直到两张表都已删除，避免读者只看到一侧更新。
  std::lock_guard l{c->lock};

  // 通过哈希表取得待扣减大小的对象。
  auto i = c->object_hash.find(oid);
  // 已经缺失时不再重复扣除字节数。
  if (i == c->object_hash.end())
    return -ENOENT;
  // 移除引用前先读取逻辑长度并从全局用量扣除。
  used_bytes -= i->second->get_size();
  // 先移除点查入口，再删除列举入口。
  c->object_hash.erase(i);
  c->object_map.erase(oid);

  return 0;
}

// 在已有对象上批量更新指定名称的扩展属性。
int MemStore::_setattrs(const coll_t& cid, const ghobject_t& oid,
			std::map<std::string,ceph::buffer::ptr>& aset)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 集合未发布时无法定位属性所属对象。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 只改已有对象，设置属性本身不创建对象。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 独占属性表直至整批更新结束，防止单项读取夹在两次赋值之间。
  std::lock_guard lock{o->xattr_mutex};
  // 逐项覆盖同名值，不清除本批未提供的属性。
  for (auto p = aset.begin(); p != aset.end(); ++p) {
    // 若值只引用大缓冲的一段，就单独复制以免长期保留其余数据。
    if (p->second.is_partial()) {
      o->xattr[p->first] = bufferptr(p->second.c_str(), p->second.length());
    } else {
      // 完整缓冲可直接共享其底层存储。
      o->xattr[p->first] = p->second;
    }
  }

  return 0;
}

// 删除一个属性，分别报告找不到对象和找不到名称。
int MemStore::_rmattr(const coll_t& cid, const ghobject_t& oid, const char *name)
{
  dout(10) << __func__ << " " << cid << " " << oid << " " << name << dendl;
  // 集合缺失时无法继续查找对象。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 持有对象引用后才可进入它的属性临界区。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 查找与擦除共用属性锁，避免并发覆盖使查找结果过时。
  std::lock_guard lock{o->xattr_mutex};
  auto i = o->xattr.find(name);
  // 名称缺失返回无数据，事务解释器允许继续。
  if (i == o->xattr.end())
    return -ENODATA;
  // 按命中的迭代器删除，其他属性保持不变。
  o->xattr.erase(i);
  return 0;
}

// 清空单个已有对象的全部扩展属性。
int MemStore::_rmattrs(const coll_t& cid, const ghobject_t& oid)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 找不到集合时不能通过清空操作补建目录。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 对象缺失返回不存在，空属性表本身则允许清空。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 独占属性表直至所有值引用释放，不影响数据和映射。
  std::lock_guard lock{o->xattr_mutex};
  o->xattr.clear();
  return 0;
}

// 先复制整个源数据范围，再用源元数据替换目标元数据。
int MemStore::_clone(const coll_t& cid, const ghobject_t& oldoid,
		     const ghobject_t& newoid)
{
  dout(10) << __func__ << " " << cid << " " << oldoid
	   << " -> " << newoid << dendl;
  // 源和目标都在同一集合，集合缺失对克隆是不可忽略的错误。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 先确认源存在，避免失败时留下新目标。
  ObjectRef oo = c->get_object(oldoid);
  if (!oo)
    return -ENOENT;
  // 已有目标直接复用，新目标按集合布局创建。
  ObjectRef no = c->get_or_create_object(newoid);
  // 这里按目标最终等于源长度预记账，后面的范围复制没有显式截短较长目标。
  used_bytes += oo->get_size() - no->get_size();
  // 从两个对象的零偏移开始复制，调用处不检查底层克隆返回值。
  no->clone(oo.get(), 0, oo->get_size(), 0);

  // take xattr and omap locks with std::lock()
  // 源与目标应为不同对象，联合取得双方属性锁和映射锁以避免反向加锁死锁。
  std::scoped_lock l{oo->xattr_mutex,
		     no->xattr_mutex,
		     oo->omap_mutex,
		     no->omap_mutex};

  // 在四把锁内整体覆盖头部、键值及属性，数据复制已在加锁前完成。
  no->omap_header = oo->omap_header;
  no->omap = oo->omap;
  no->xattr = oo->xattr;
  return 0;
}

// 在同一集合内复制一段数据，不复制扩展属性或映射。
int MemStore::_clone_range(const coll_t& cid, const ghobject_t& oldoid,
			   const ghobject_t& newoid,
			   uint64_t srcoff, uint64_t len, uint64_t dstoff)
{
  dout(10) << __func__ << " " << cid << " "
	   << oldoid << " " << srcoff << "~" << len << " -> "
	   << newoid << " " << dstoff << "~" << len
	   << dendl;
  // 集合不存在时无法解析源和目标，错误交回事务层。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 必须找到源对象才能继续，不能把缺失源视为空洞。
  ObjectRef oo = c->get_object(oldoid);
  if (!oo)
    return -ENOENT;
  // 在判断源起点前已确保目标存在，零字节结果也可能留下新对象。
  ObjectRef no = c->get_or_create_object(newoid);
  // 起点到达或超过源末尾时没有可复制字节。
  if (srcoff >= oo->get_size())
    return 0;
  // 右边界到达或越过源末尾时取剩余可读长度。
  if (srcoff + len >= oo->get_size())
    len = oo->get_size() - srcoff;

  // 记住目标原大小，覆盖已有字节无需重复计费。
  const ssize_t old_size = no->get_size();
  // 按两个独立字节偏移调用同布局克隆，未检查其返回值。
  no->clone(oo.get(), srcoff, len, dstoff);
  // 用实际目标大小差更新用量，保留区间外数据。
  used_bytes += (no->get_size() - old_size);

  // 报告裁剪后的请求字节数，事务层只将负数视为失败。
  return len;
}

// 在一个临界区内清空对象映射的两个组成部分。
int MemStore::_omap_clear(const coll_t& cid, const ghobject_t &oid)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 只查正式目录，缺失集合时无映射可清除。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 确保对象仍有引用，缺失时不借清空操作创建对象。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 独占映射锁，使整表读取不会看见仅清除键值的中间状态。
  std::lock_guard lock{o->omap_mutex};
  // 键值与头部各持有独立缓冲，必须分别清空。
  o->omap.clear();
  o->omap_header.clear();
  return 0;
}

// 从事务携带的编码表逐项更新对象映射。
int MemStore::_omap_setkeys(const coll_t& cid, const ghobject_t &oid,
			    ceph::buffer::list& aset_bl)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 先解析目标集合，失败时不消费局部键值序列。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 对象须由创建或写入等前序操作建立。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 整个解码和赋值循环独占映射锁，阻止并发遍历观察到半批更新。
  std::lock_guard lock{o->omap_mutex};
  auto p = aset_bl.cbegin();
  __u32 num;
  // 开头的三十二位计数给出后续键值对数。
  decode(num, p);
  // 每轮先消费字符串键，再读取紧随其后的二进制值。
  while (num--) {
    std::string key;
    decode(key, p);
    // 下标访问会创建缺失键，已有键则从游标重新解码赋值。
    decode(o->omap[key], p);
  }
  return 0;
}

// 从编码键集合中逐个读取名称并删除对应映射项。
int MemStore::_omap_rmkeys(const coll_t& cid, const ghobject_t &oid,
			   ceph::buffer::list& keys_bl)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 目标集合缺失时返回不存在，未修改任何键。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 先定位已有对象，删除键不隐式建立对象。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 与设置键值互斥，保证本批删除期间不会插入同名键。
  std::lock_guard lock{o->omap_mutex};
  auto p = keys_bl.cbegin();
  __u32 num;
  // 读取键名个数，后续每项只有一个字符串。
  decode(num, p);
  // 按计数连续解码，避免把键名内容误当成值。
  while (num--) {
    std::string key;
    decode(key, p);
    // 按名称擦除，原本不存在的键不会产生错误。
    o->omap.erase(key);
  }
  return 0;
}

// 按有序映射的左闭右开区间批量删键。
int MemStore::_omap_rmkeyrange(const coll_t& cid, const ghobject_t &oid,
			       const std::string& first, const std::string& last)
{
  dout(10) << __func__ << " " << cid << " " << oid << " " << first
	   << " " << last << dendl;
  // 先取得集合引用，缺失时没有可操作的目录。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 对象缺失与已存在对象上的空区间分别返回错误和成功。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 两次定位及擦除共用独占锁，避免迭代器被并发修改破坏。
  std::lock_guard lock{o->omap_mutex};
  // 起点取第一个不小于首键的条目。
  auto p = o->omap.lower_bound(first);
  // 终点也取下界，使等于末键的条目得以保留。
  auto e = o->omap.lower_bound(last);
  // 调用者须给出有序边界，相同边界对应空区间。
  o->omap.erase(p, e);
  return 0;
}

// 单独替换已有对象的映射头。
int MemStore::_omap_setheader(const coll_t& cid, const ghobject_t &oid,
			      const ceph::buffer::list &bl)
{
  dout(10) << __func__ << " " << cid << " " << oid << dendl;
  // 集合必须已发布才能查找头部所属对象。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;

  // 对象不存在时不创建只有映射头的条目。
  ObjectRef o = c->get_object(oid);
  if (!o)
    return -ENOENT;
  // 与整表读取及清空共用映射锁，替换头部不修改键值。
  std::lock_guard lock{o->omap_mutex};
  o->omap_header = bl;
  return 0;
}

// 将预创建句柄从暂存目录转入正式目录。
int MemStore::_create_collection(const coll_t& cid, int bits)
{
  dout(10) << __func__ << " " << cid << dendl;
  // 独占全局目录，直到正式项填好且暂存引用移除。
  std::lock_guard l{coll_lock};
  // 先在正式目录占位，重复创建不能覆盖原集合。
  auto result = coll_map.insert(std::make_pair(cid, CollectionRef()));
  // 重名立即返回，未取走暂存项。
  if (!result.second)
    return -EEXIST;
  // 按同一标识找回提交者预先拿到的句柄。
  auto p = new_coll_map.find(cid);
  // 创建事务必须先有预创建步骤，否则无法复用其排序锁。
  ceph_assert(p != new_coll_map.end());
  // 保留原实例和锁，只补上创建指令给出的位数。
  result.first->second = p->second;
  result.first->second->bits = bits;
  // 正式目录已持有引用，可以移除暂存项。
  new_coll_map.erase(p);
  return 0;
}

// 仅允许销毁空集合，并让旧句柄上的存在性检查失效。
int MemStore::_destroy_collection(const coll_t& cid)
{
  dout(10) << __func__ << " " << cid << dendl;
  // 先独占全局目录，避免检查期间同名集合被替换。
  std::lock_guard l{coll_lock};
  auto cp = coll_map.find(cid);
  // 重复删除返回不存在，事务层可容忍此结果。
  if (cp == coll_map.end())
    return -ENOENT;
  {
    // 再共享锁住对象目录，检查期间排除对象插入和移除。
    std::shared_lock l2{cp->second->lock};
    // 仍有对象时保留集合及有效标志，向上报非空错误。
    if (!cp->second->object_map.empty())
      return -ENOTEMPTY;
    // 移除正式引用前先标记失效，外部句柄可能比目录项活得更久。
    cp->second->exists = false;
  }
  // 正常空集合贡献为零，此处已退出对象目录锁作用域。
  used_bytes -= cp->second->used_bytes();
  // 解除正式名称与实例的关联，此后无法按标识打开。
  coll_map.erase(cp);
  return 0;
}

// 为同一对象增加目标集合入口，原集合仍保留引用。
int MemStore::_collection_add(const coll_t& cid, const coll_t& ocid, const ghobject_t& oid)
{
  dout(10) << __func__ << " " << cid << " " << ocid << " " << oid << dendl;
  // 必须先找到接收引用的正式集合。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;
  // 原集合缺失时无法提供待共享的对象。
  CollectionRef oc = get_collection(ocid);
  if (!oc)
    return -ENOENT;

  // 按地址排列两个不同集合的锁并联合获取，保护双方查重和插入。
  std::scoped_lock l{std::min(&(*c), &(*oc))->lock,
		     std::max(&(*c), &(*oc))->lock};

  // 目标已有同名对象时禁止覆盖。
  if (c->object_hash.count(oid))
    return -EEXIST;
  // 源目录没有对应对象就不能新增引用，事务层不会忽略该错误。
  if (oc->object_hash.count(oid) == 0)
    return -ENOENT;
  // 复用源对象引用而非克隆数据，此处不增加全局用量。
  ObjectRef o = oc->object_hash[oid];
  // 将同一引用登记到目标的有序表与哈希表。
  c->object_map[oid] = o;
  c->object_hash[oid] = o;
  return 0;
}

// 在同一集合内改名，保留原对象和逻辑字节数。
int MemStore::_collection_move_rename(const coll_t& oldcid, const ghobject_t& oldoid,
				      coll_t cid, const ghobject_t& oid)
{
  dout(10) << __func__ << " " << oldcid << " " << oldoid << " -> "
	   << cid << " " << oid << dendl;
  // 先查目标集合，缺失时由改名指令将错误转为成功。
  CollectionRef c = get_collection(cid);
  if (!c)
    return -ENOENT;
  // 原集合也必须仍可通过正式目录取得。
  CollectionRef oc = get_collection(oldcid);
  if (!oc)
    return -ENOENT;

  // note: c and oc may be the same
  // 两个标识虽分别传入，实际断言要求指向同一实例。
  ceph_assert(&(*c) == &(*oc));

  // 一把独占锁覆盖新旧名称在两张表中的切换。
  std::lock_guard l{c->lock};
  // 先检查目标冲突，因此新旧名称相同时已有对象也会报重名。
  if (c->object_hash.count(oid))
    return -EEXIST;
  // 找不到旧名时不插入新名。
  if (oc->object_hash.count(oldoid) == 0)
    return -ENOENT;
  {
    // 临时持有原对象，先为新名建立两条索引。
    ObjectRef o = oc->object_hash[oldoid];
    c->object_map[oid] = o;
    c->object_hash[oid] = o;
    // 新入口就绪后再从两张表删除旧名。
    oc->object_map.erase(oldoid);
    oc->object_hash.erase(oldoid);
  }
  return 0;
}

// 按对象哈希低位把源集合的一部分成员迁往目标集合。
int MemStore::_split_collection(const coll_t& cid, uint32_t bits, uint32_t match,
				coll_t dest)
{
  dout(10) << __func__ << " " << cid << " " << bits << " " << match << " "
	   << dest << dendl;
  // 拆分前须能按标识打开源集合。
  CollectionRef sc = get_collection(cid);
  if (!sc)
    return -ENOENT;
  // 目标集合须提前创建，此处不会代为发布。
  CollectionRef dc = get_collection(dest);
  if (!dc)
    return -ENOENT;

  // 联合独占两个集合目录，使查找和列举避开迁移中间状态。
  std::scoped_lock l{std::min(&(*sc), &(*dc))->lock,
                     std::max(&(*sc), &(*dc))->lock};

  auto p = sc->object_map.begin();
  // 逐一检查源有序表，移除当前条目时也必须推进迭代器。
  while (p != sc->object_map.end()) {
    // 仅哈希最低指定位数与匹配值相同的对象迁出。
    if (p->first.match(bits, match)) {
      dout(20) << " moving " << p->first << dendl;
      // 两张目标表都用插入且不检查结果，依赖目标没有同名对象。
      dc->object_map.insert(std::make_pair(p->first, p->second));
      dc->object_hash.insert(std::make_pair(p->first, p->second));
      // 先删哈希入口，再用后缀递增保留下一个有效位置。
      sc->object_hash.erase(p->first);
      sc->object_map.erase(p++);
    } else {
      // 未命中的对象继续归源集合，只推进扫描位置。
      ++p;
    }
  }

  // 源集合更新到新位数，移动引用没有改变对象总长度。
  sc->bits = bits;
  // 目标应在创建时已取得同样的位数，不能靠本次拆分修正。
  ceph_assert(dc->bits == (int)bits);

  return 0;
}

// 把源集合全部成员迁入目标后移除源集合目录项。
int MemStore::_merge_collection(const coll_t& cid, uint32_t bits, coll_t dest)
{
  dout(10) << __func__ << " " << cid << " " << bits << " "
	   << dest << dendl;
  // 先持有源集合，迁移期间不依赖全局目录中的引用维持生存期。
  CollectionRef sc = get_collection(cid);
  if (!sc)
    return -ENOENT;
  // 目标不存在时提前返回，源索引尚未改变。
  CollectionRef dc = get_collection(dest);
  if (!dc)
    return -ENOENT;
  {
    // 在局部作用域联合锁住两张目录，迁移结束先释放它们再取全局锁。
    std::scoped_lock l{std::min(&(*sc), &(*dc))->lock,
                       std::max(&(*sc), &(*dc))->lock};

    auto p = sc->object_map.begin();
    // 合并不再筛选哈希，循环直到源表为空。
    while (p != sc->object_map.end()) {
      dout(20) << " moving " << p->first << dendl;
      // 同步登记目标两张索引，插入结果未检查，要求两边对象名不冲突。
      dc->object_map.insert(std::make_pair(p->first, p->second));
      dc->object_hash.insert(std::make_pair(p->first, p->second));
      // 删除源哈希入口后推进有序迭代器并擦除旧位置。
      sc->object_hash.erase(p->first);
      sc->object_map.erase(p++);
    }

    // 在目标锁内记录合并后的匹配位数。
    dc->bits = bits;
  }

  {
    // 此时不持有集合锁，避免与先取全局锁的销毁路径形成反向等待。
    std::lock_guard l{coll_lock};
    // 重新在正式目录查源标识，要求迁移过程中它未被移除。
    auto cp = coll_map.find(cid);
    ceph_assert(cp != coll_map.end());
    // 正常迁移后源集合为空，不重复扣除已转移的字节。
    used_bytes -= cp->second->used_bytes();
    // 这里只移除目录项，没有像普通销毁一样将旧句柄的存在标志置假。
    coll_map.erase(cp);
  }

  return 0;
}

namespace {
// 缓冲链布局通过拼接前缀、新数据和后缀完成区间覆盖。
struct BufferlistObject : public MemStore::Object {
  // 自旋锁保护读切片、写重组和截断期间的缓冲链。
  ceph::spinlock mutex;
  // 保存对象全部逻辑字节，越过末尾写入时显式补零。
  ceph::buffer::list data;

  // 链长就是对象大小，无需单独保存文件末尾。
  size_t get_size() const override { return data.length(); }

  // 从有效字节区间取得切片，返回结果长度。
  int read(uint64_t offset, uint64_t len, ceph::buffer::list &bl) override;
  // 在目标偏移拼入输入链，保留未覆盖的前后部分。
  int write(uint64_t offset, const ceph::buffer::list &bl) override;
  // 同布局复制可在整段替换时共享源缓冲。
  int clone(Object *src, uint64_t srcoff, uint64_t len,
            uint64_t dstoff) override;
  // 收缩保留前缀，扩展追加零字节。
  int truncate(uint64_t offset) override;

  // 在版本包裹内先保存完整数据链，再写公共元数据。
  void encode(ceph::buffer::list& bl) const override {
    ENCODE_START(1, 1, bl);
    encode(data, bl);
    // 数据之后的属性和映射使用两种布局通用的格式。
    encode_base(bl);
    ENCODE_FINISH(bl);
  }
  // 先恢复数据链，其长度同时恢复对象大小。
  void decode(ceph::buffer::list::const_iterator& p) override {
    DECODE_START(1, p);
    decode(data, p);
    // 从数据末尾继续读取属性和映射。
    decode_base(p);
    DECODE_FINISH(p);
  }
};
}
// BufferlistObject
// 从已经裁到逻辑长度内的区间构造输出切片。
int BufferlistObject::read(uint64_t offset, uint64_t len,
                                     ceph::buffer::list &bl)
{
  // 持锁取得切片，防止同时重组数据链使取段依据变化。
  std::lock_guard<decltype(mutex)> lock(mutex);
  // 按字节起点和长度引用所需片段，无需遍历稀疏页。
  bl.substr_of(data, offset, len);
  return bl.length();
}

// 在独立缓冲链中组装覆盖结果，完成后替换旧链。
int BufferlistObject::write(uint64_t offset, const ceph::buffer::list &src)
{
  // 输入总字节数决定原对象中被覆盖区间的末尾。
  unsigned len = src.length();

  // 整个重组期间持锁，使前缀和后缀来自同一个旧版本。
  std::lock_guard<decltype(mutex)> lock(mutex);

  // before
  ceph::buffer::list newdata;
  // 起点在旧末尾以内时只保留它之前的内容。
  if (get_size() >= offset) {
    newdata.substr_of(data, 0, offset);
  } else {
    // 起点越过旧末尾时先保留全部非空原数据。
    if (get_size()) {
      newdata.substr_of(data, 0, get_size());
    }
    // 把旧末尾到写起点之间的间隙显式填零。
    newdata.append_zero(offset - get_size());
  }

  // 前缀长度已等于写偏移，直接接入输入链。
  newdata.append(src);

  // after
  // 仅当写终点早于旧末尾时才有未覆盖的后缀。
  if (get_size() > offset + len) {
    ceph::buffer::list tail;
    // 从覆盖区右边界开始取剩余字节并接回新链。
    tail.substr_of(data, offset + len, get_size() - (offset + len));
    newdata.append(tail);
  }

  // 全部片段就位后转移链的所有权。
  data = std::move(newdata);
  return 0;
}

// 同布局克隆按覆盖范围选择整链共享或先取片段再写。
int BufferlistObject::clone(Object *src, uint64_t srcoff,
                                      uint64_t len, uint64_t dstoff)
{
  // 源数据必须也由缓冲链表示，类型不匹配就返回不支持。
  auto srcbl = dynamic_cast<BufferlistObject*>(src);
  if (srcbl == nullptr)
    return -ENOTSUP;

  ceph::buffer::list bl;
  {
    // 取源锁稳定源数据，直接赋值路径的目标访问仍依赖外层排序。
    std::lock_guard<decltype(srcbl->mutex)> lock(srcbl->mutex);
    // Share the source's data only if it replaces all of ours.
    // 只有偏移相同、覆盖全部源且目标没有更长尾部时才能直接替换。
    if (srcoff == dstoff && len == src->get_size() && get_size() <= len) {
      // 赋值共享底层缓冲，免去重新拼接前后段。
      data = srcbl->data;
      return 0;
    }
    // 其他情况先固定源切片，即使源和目标相同也先退出源锁。
    bl.substr_of(srcbl->data, srcoff, len);
  }
  // 释放源锁后走普通写入路径，由目标锁保护重组。
  return write(dstoff, bl);
}

// 按目标字节数调整缓冲链长度。
int BufferlistObject::truncate(uint64_t size)
{
  // 锁内比较并修改同一条链，避免覆盖并发写入的结果。
  std::lock_guard<decltype(mutex)> lock(mutex);
  // 缩短时仅提取指定长度的前缀替换旧链。
  if (get_size() > size) {
    ceph::buffer::list bl;
    bl.substr_of(data, 0, size);
    data = std::move(bl);
  // 长度相同则保留现有缓冲布局。
  } else if (get_size() == size) {
    // do nothing
  } else {
    // 扩展时只为增加的那段追加零字节。
    data.append_zero(size - get_size());
  }
  return 0;
}

// PageSetObject

// 分页布局把逻辑末尾与实际分配的页分开维护，缺页读取为零。
struct MemStore::PageSetObject : public Object {
  // 页树只保存有存储空间的页，按对象内页首偏移排序。
  PageSet data;
  // 逻辑字节数可以超过最后一个实页的末尾。
  uint64_t data_len;
#if defined(__GLIBCXX__)
  // use a thread-local vector for the pages returned by PageSet, so we
  // can avoid allocations in read/write()
  static thread_local PageSet::page_vector tls_pages;
#endif

  // 逻辑末尾由对象单独维护，不能从实页数或临时页向量长度推算。
  size_t get_size() const override { return data_len; }

  // 将相交页和空洞拼成连续的读取结果。
  int read(uint64_t offset, uint64_t len, ceph::buffer::list &bl) override;
  // 为写入区间补齐页，再按各页剩余空间分段复制。
  int write(uint64_t offset, const ceph::buffer::list &bl) override;
  // 允许源和目标起点错位，逐批将空洞也写到目标。
  int clone(Object *src, uint64_t srcoff, uint64_t len,
            uint64_t dstoff) override;
  // 设置逻辑末尾，保留的最后一页可能需要清零尾部。
  int truncate(uint64_t offset) override;

  // 同时保存逻辑长度与页树，以便恢复末尾的空洞。
  void encode(ceph::buffer::list& bl) const override {
    ENCODE_START(1, 1, bl);
    // 先记录无法从已分配页推导的对象长度。
    encode(data_len, bl);
    // 页集自行编码页长、页数和每页的实际位置。
    data.encode(bl);
    // 在页记录之后追加与缓冲链布局相同的元数据。
    encode_base(bl);
    ENCODE_FINISH(bl);
  }
  // 在新建的空对象中依次恢复逻辑末尾、稀疏页和公共字段。
  void decode(ceph::buffer::list::const_iterator& p) override {
    DECODE_START(1, p);
    // 先读取逻辑长度，后续装页不再根据页数修改它。
    decode(data_len, p);
    // 页集从文件读取保存时的页长并重建索引。
    data.decode(p);
    // 页记录恰好消费完后才能读取对象属性和映射。
    decode_base(p);
    DECODE_FINISH(p);
  }

private:
  FRIEND_MAKE_REF(PageSetObject);
  // 新对象长度为零，指定页长尚不会分配任何数据页。
  explicit PageSetObject(size_t page_size) : data(page_size), data_len(0) {}
};

#if defined(__GLIBCXX__)
// use a thread-local vector for the pages returned by PageSet, so we
// can avoid allocations in read/write()
thread_local PageSet::page_vector MemStore::PageSetObject::tls_pages;
#define DEFINE_PAGE_VECTOR(name)
#else
#define DEFINE_PAGE_VECTOR(name) PageSet::page_vector name;
#endif

// 按对象内偏移顺序读取实页并为所有缺页区间补零。
int MemStore::PageSetObject::read(uint64_t offset, uint64_t len, ceph::buffer::list& bl)
{
  // 固定请求起止位置，后续偏移作为当前读取游标移动。
  const auto start = offset;
  const auto end = offset + len;
  // 剩余字节数同时包括待复制数据和待补零的空洞。
  auto remaining = len;

  // 按编译条件复用线程局部向量或声明局部向量，复用时要求上次已清空。
  DEFINE_PAGE_VECTOR(tls_pages);
  // 只收集已分配页，返回的页首偏移可能不连续。
  data.get_range(offset, len, tls_pages);

  // allocate a buffer for the data
  // 一次分配请求长度的输出，后续按相对起点的位置填充。
  ceph::buffer::ptr buf(len);

  auto p = tls_pages.begin();
  // 每轮先处理当前页前的空洞，再复制页内可读部分。
  while (remaining) {
    // no more pages in range
    // 没有后续相交页时，剩余请求全部位于空洞中。
    if (p == tls_pages.end() || (*p)->offset >= end) {
      // 从当前输出位置一直清零到请求终点即可结束。
      buf.zero(offset - start, remaining);
      break;
    }
    auto page = *p;

    // fill any holes between pages with zeroes
    // 下一页起点晚于游标，说明两者之间没有已分配页。
    if (page->offset > offset) {
      // 补零不能超过尚未填充的输出长度。
      const auto count = std::min(remaining, page->offset - offset);
      buf.zero(offset - start, count);
      // 同步减少余量并把对象游标移到实页起点。
      remaining -= count;
      offset = page->offset;
      // 空洞已覆盖剩余请求时不再访问页数据。
      if (!remaining)
        break;
    }

    // read from page
    // 用对象绝对偏移减去页首得到页内字节下标。
    const auto page_offset = offset - page->offset;
    // 本轮最多复制到当前页末尾或请求末尾。
    const auto count = std::min(remaining, data.get_page_size() - page_offset);

    // 源使用页内下标，目标使用相对于本次读起点的下标。
    buf.copy_in(offset - start, count, page->data + page_offset);

    // 已复制字节同时推进对象游标并扣减剩余长度。
    remaining -= count;
    offset += count;

    // 当前页可用部分已处理，再看下一实页是否连续。
    ++p;
  }

  // 清除临时引用，避免下一次追加查询混入本次的页。
  tls_pages.clear(); // drop page refs

  // 把连续结果移交输出链，返回长度也包括补零字节。
  bl.append(std::move(buf));
  return len;
}

// 先取得覆盖写区间的全部页，再把输入链按页边界拆开写入。
int MemStore::PageSetObject::write(uint64_t offset, const ceph::buffer::list &src)
{
  // 用输入链总长初始化尚未写入的字节数。
  unsigned len = src.length();

  DEFINE_PAGE_VECTOR(tls_pages);
  // make sure the page range is allocated
  // 为缺页分配空间并清零新页中写区间以外的部分。
  data.alloc_range(offset, src.length(), tls_pages);

  // 页引用已按偏移升序排列，首项覆盖起始字节。
  auto page = tls_pages.begin();

  // 输入迭代器跨缓冲片段连续消费，无需先合并源数据。
  auto p = src.begin();
  // 每轮至少写完本页剩余空间或耗尽本次输入。
  while (len > 0) {
    // 先求页内起点，再计算该页还能容纳的字节数。
    unsigned page_offset = offset - (*page)->offset;
    unsigned pageoff = data.get_page_size() - page_offset;
    // 限制复制量，保证不越过页尾或输入末尾。
    unsigned count = std::min(len, pageoff);
    // 复制会推进输入迭代器，页内容写入发生在页树锁之外。
    p.copy(count, (*page)->data + page_offset);
    // 让目标偏移始终指向下一待写字节。
    offset += count;
    len -= count;
    // 只有正好填到页尾才切换到下一页。
    if (count == pageoff)
      ++page;
  }
  // 最终偏移超过旧末尾才增长对象，内部覆盖不缩短长度。
  if (data_len < offset)
    data_len = offset;
  // 归还本轮页引用，树仍持有已分配页。
  tls_pages.clear(); // drop page refs
  return 0;
}

// 把源范围分批映射到目标坐标，分别复制实页和填充空洞。
int MemStore::PageSetObject::clone(Object *src, uint64_t srcoff,
                                   uint64_t len, uint64_t dstoff)
{
  // 两端游标始终相差这个偏移量，目标在前时差值可为负。
  const int64_t delta = dstoff - srcoff;

  // 静态转换依赖同集合下源与目标都采用分页布局。
  auto &src_data = static_cast<PageSetObject*>(src)->data;
  // 源页长用于划分批次并裁剪每个源页的有效范围。
  const uint64_t src_page_size = src_data.get_page_size();

  auto &dst_data = data;
  // 目标按自己的页长切段，不能假设两个页边界对齐。
  const auto dst_page_size = dst_data.get_page_size();

  // 源引用可复用线程局部向量，目标另用向量同时持有。
  DEFINE_PAGE_VECTOR(tls_pages);
  PageSet::page_vector dst_pages;

  // 外层按未处理的总字节数推进，整批没有实页也需要写零。
  while (len) {
    // limit to 16 pages at a time so tls_pages doesn't balloon in size
    // 每批限制的是十六个源页长的字节数，起点未对齐时可跨十七页。
    auto count = std::min(len, (uint64_t)src_page_size * 16);
    // 只取得当前批次已有的源页，空洞通过偏移差识别。
    src_data.get_range(srcoff, count, tls_pages);

    // allocate the destination range
    // TODO: avoid allocating pages for holes in the source range
    // 整个目标区间都分配页，源空洞也会占用目标空间。
    dst_data.alloc_range(srcoff + delta, count, dst_pages);
    // 目标迭代器跨越本批的补零和复制步骤，未填满的页留给下一段。
    auto dst_iter = dst_pages.begin();

    // 按源页升序处理本批，两个边界都裁到剩余请求内。
    for (auto &src_page : tls_pages) {
      // 左边界取当前源游标与实页起点中较晚者。
      auto sbegin = std::max(srcoff, src_page->offset);
      // 右边界取本批终点和源页末尾中较早者。
      auto send = std::min(srcoff + count, src_page->offset + src_page_size);

      // zero-fill holes before src_page
      // 实页前若有空洞，先覆盖目标相应位置的旧内容。
      if (srcoff < sbegin) {
        // 空洞可能跨越多个目标页，逐页计算需要清零的交集。
        while (dst_iter != dst_pages.end()) {
          auto &dst_page = *dst_iter;
          // 将空洞首尾平移到目标坐标，再用当前目标页裁剪。
          auto dbegin = std::max(srcoff + delta, dst_page->offset);
          auto dend = std::min(sbegin + delta, dst_page->offset + dst_page_size);
          // 减去目标页首，把绝对区间换成页内指针范围。
          std::fill(dst_page->data + dbegin - dst_page->offset,
                    dst_page->data + dend - dst_page->offset, 0);
          // 空洞在页内结束时保留当前页，随后的实数据从这里接着写。
          if (dend < dst_page->offset + dst_page_size)
            break;
          // 刚好写满此页才前进到下一目标页。
          ++dst_iter;
        }
        // 空洞也消耗本批和全局剩余字节，源游标稍后随实页一起更新。
        const auto c = sbegin - srcoff;
        count -= c;
        len -= c;
      }

      // copy data from src page to dst pages
      // 源页数据可能横跨多个目标页，逐个复制相交部分。
      while (dst_iter != dst_pages.end()) {
        auto &dst_page = *dst_iter;
        // 平移后的实页区间与当前目标页取交集，得到本次目标首尾。
        auto dbegin = std::max(sbegin + delta, dst_page->offset);
        auto dend = std::min(send + delta, dst_page->offset + dst_page_size);

        // 目标边界减去位移回到源坐标，两边再各减页首得到数组下标。
        std::copy(src_page->data + (dbegin - delta) - src_page->offset,
                  src_page->data + (dend - delta) - src_page->offset,
                  dst_page->data + dbegin - dst_page->offset);
        // 目标页还有空间时停在原处，下一段可能从同页继续。
        if (dend < dst_page->offset + dst_page_size)
          break;
        // 目标页已写满，切换到下一页承接余下源数据。
        ++dst_iter;
      }

      // 此处只扣实页字节，前面的空洞已经单独扣过。
      const auto c = send - sbegin;
      count -= c;
      len -= c;
      // 将两端游标同步移动到这段实数据之后。
      srcoff = send;
      dstoff = send + delta;
    }
    // 本批源页已使用完，下一次查页前必须清空追加式结果。
    tls_pages.clear(); // drop page refs

    // zero-fill holes after the last src_page
    // 实页处理后仍有余量表示尾部空洞，也包括整批缺页的情况。
    if (count > 0) {
      // 对剩下的目标页逐一写零，不能保留目标原有字节。
      while (dst_iter != dst_pages.end()) {
        auto &dst_page = *dst_iter;
        // 以当前目标游标和本批剩余长度限制清零范围。
        auto dbegin = std::max(dstoff, dst_page->offset);
        auto dend = std::min(dstoff + count, dst_page->offset + dst_page_size);
        // 只清目标页落入空洞的部分，保留请求之外的字节。
        std::fill(dst_page->data + dbegin - dst_page->offset,
                  dst_page->data + dend - dst_page->offset, 0);
        ++dst_iter;
      }
      // 两端游标都越过尾部空洞，全局剩余长度同步扣除。
      srcoff += count;
      dstoff += count;
      len -= count;
    }
    // 目标临时引用只需保留到本批全部区间都已写完。
    dst_pages.clear(); // drop page refs
  }

  // update object size
  // 仅在目标终点更远时扩展逻辑长度，原有较长尾部不会截掉。
  if (data_len < dstoff)
    data_len = dstoff;
  return 0;
}

// 释放完全越过新末尾的页，并清理末页中以后可能重新暴露的字节。
int MemStore::PageSetObject::truncate(uint64_t size)
{
  // 页树保留跨越截断点的实页，扩展时也不会为新空洞分配页。
  data.free_pages_after(size);
  // 无论是否存在实页，都以指定字节数作为新的读取上限。
  data_len = size;

  const auto page_size = data.get_page_size();
  // 向下对齐到包含新末尾的页首。
  const auto page_offset = size & ~(page_size-1);
  // 末尾正好对齐时没有要保留的半页。
  if (page_offset == size)
    return 0;

  DEFINE_PAGE_VECTOR(tls_pages);
  // write zeroes to the rest of the last page
  // 只查询截断点所在的那一页，避免清零时把空洞变成实页。
  data.get_range(page_offset, page_size, tls_pages);
  // 没有对应实页时今后自然读零，直接结束。
  if (tls_pages.empty())
    return 0;

  // 查询区间恰好一页，非空时只需取第一项。
  auto page = tls_pages.begin();
  auto data = (*page)->data;
  // 清掉新末尾之后的旧字节，防止再次扩展时读回已截掉的数据。
  std::fill(data + (size - page_offset), data + page_size, 0);
  // 归还临时引用，保留的末页仍在树中。
  tls_pages.clear(); // drop page ref
  return 0;
}


// 新建和恢复都通过集合标记选择对象布局。
MemStore::ObjectRef MemStore::Collection::create_object() const {
  // 分页集合使用配置页长构造空页集，解码时可由文件覆盖页长。
  if (use_page_set)
    return ceph::make_ref<PageSetObject>(cct->_conf->memstore_page_size);
  // 其余集合使用缓冲链，不维护独立的分页索引。
  return make_ref<BufferlistObject>();
}
