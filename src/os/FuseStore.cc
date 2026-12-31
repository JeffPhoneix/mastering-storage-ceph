// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/compat.h"
#include "include/ceph_fuse.h"
#include "FuseStore.h"
#include "os/ObjectStore.h"
#include "include/stringify.h"
#include "common/errno.h"

#include <fuse_lowlevel.h>

#include <sys/types.h>
#include <sys/stat.h>
#include <unistd.h>
#include <fcntl.h>           /* Definition of AT_* constants */
#include <sys/stat.h>

#if defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/param.h>
#include <sys/mount.h>
#endif

#define dout_context store->cct
#define dout_subsys ceph_subsys_fuse
#include "common/debug.h"
#undef dout_prefix
#define dout_prefix *_dout << "fuse "

using std::less;
using std::list;
using std::map;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::bufferptr;

// some fuse-y bits of state
// 后台模式跨启动、请求循环和停止阶段保存同一份挂载状态。
struct fs_info {
  // 解析后的参数供创建会话使用。
  struct fuse_args args;
  // 请求循环与销毁操作共用此会话，旧版还需单独保留挂载通道。
  struct fuse *f;
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  struct fuse_chan *ch;
#endif
  // 保存库解析出的挂载点，旧版卸载时还要用它定位通道。
  char *mountpoint;
};

// 在调用方持有挂载锁期间查表或加载文件，避免两个打开者发布不同版本。
int FuseStore::open_file(string p, struct fuse_file_info *fi,
			 std::function<int(bufferlist *bl)> f)
{
  // 完整路径命中时沿用已有内容，包括尚未刷回的修改。
  if (open_files.count(p)) {
    OpenFile *o = open_files[p];
    // 将同一地址交给新的 FUSE 句柄，读写时再转回指针。
    fi->fh = reinterpret_cast<uint64_t>(o);
    // 每次成功打开都需一次对应的 release 才能撤销引用。
    ++o->ref;
    return 0;
  }
  bufferlist bl;
  // 未命中时同步调用路径对应的加载函数，先写入局部缓冲。
  int r = f(&bl);
  // 加载失败直接透传错误，表中不会留下未初始化的条目。
  if (r < 0) {
    return r;
  }
  // 读取成功后才分配共享状态，初始为干净且无引用。
  OpenFile *o = new OpenFile;
  // 记住原路径，最后释放时据此删除索引。
  o->path = p;
  // 移入加载结果，避免重新复制整个对象。
  o->bl = std::move(bl);
  // 在同一临界区内发布表项、绑定句柄并记下首个引用。
  open_files[p] = o;
  fi->fh = reinterpret_cast<uint64_t>(o);
  ++o->ref;
  return 0;
}

// 绑定宿主的存储与挂载目录，并把当前实例交给后台线程。
FuseStore::FuseStore(ObjectStore *s, string p)
  : store(s),
    mount_point(p),
    fuse_thread(this)
{
  // 先将会话状态值初始化，实际的 FUSE 资源由启动流程取得。
  info = new fs_info();
}

// 析构只删除状态结构，正常停止时宿主会先卸载并等待线程。
FuseStore::~FuseStore()
{
  delete info;
}

/*
 * / - root directory
 * $cid/
 * $cid/type - objectstore type
 * $cid/bitwise_hash_start = lowest hash value
 * $cid/bitwise_hash_end = highest hash value
 * $cid/bitwise_hash_bits - how many bits are significant
 * $cid/pgmeta/ - pgmeta object
 * $cid/all/ - all objects
 * $cid/all/$obj/
 * $cid/all/$obj/bitwise_hash
 * $cid/all/$obj/data
 * $cid/all/$obj/omap/$key
 * $cid/all/$obj/attr/$name
 * $cid/by_bitwise_hash/$hash/$bits/$obj - all objects with this (bitwise) hash (prefix)
 */
// 路径分类同时供属性查询、目录枚举和修改回调分派，负值留给错误码。
enum {
  // 根目录列出后端类型和集合。
  FN_ROOT = 1,
  // 类型文件位于根下，解析时先于集合名匹配。
  FN_TYPE,
  // 集合目录对应一个可解析的集合标识。
  FN_COLLECTION,
  // 集合的位反转哈希起点可由放置组编号推导。
  FN_HASH_START,
  // 末端值包含前缀内的最后一个哈希。
  FN_HASH_END,
  // 有效位数决定集合前缀覆盖的范围。
  FN_HASH_BITS,
  // 普通对象和放置组元数据共用对象目录。
  FN_OBJECT,
  // 对象的位反转哈希以十六进制文本提供。
  FN_OBJECT_HASH,
  // 数据文件对应可按字节修改的对象内容。
  FN_OBJECT_DATA,
  // 映射头作为独立文件访问，不占用普通键名。
  FN_OBJECT_OMAP_HEADER,
  // 映射目录下每个子项代表一个键。
  FN_OBJECT_OMAP,
  // 叶文件承载单个映射键的完整值。
  FN_OBJECT_OMAP_VAL,
  // 属性目录按扩展属性名枚举。
  FN_OBJECT_ATTR,
  // 单个扩展属性与同名映射键分开读写。
  FN_OBJECT_ATTR_VAL,
  // 全集目录从集合最小对象开始枚举。
  FN_ALL,
  // 尚未给齐哈希和位数时只能识别为中间目录。
  FN_HASH_DIR,
  // 给齐前缀和位数后可按限定区间列对象。
  FN_HASH_VAL,
};

// 将路径拆成节点类型及该类型需要的输出字段，此处不访问后端验证存在性。
static int parse_fn(CephContext* cct, const char *path, coll_t *cid,
		    ghobject_t *oid, string *key,
		    uint32_t *hash, uint32_t *hash_bits)
{
  list<string> v;
  // 从左向右提取非空路径分量。
  for (const char *p = path; *p; ++p) {
    // 忽略开头或连续出现的分隔符。
    if (*p == '/')
      continue;
    const char *e;
    // 扫到下一条斜线或字符串末尾，保留分量的原始文本。
    for (e = p + 1; *e && *e != '/'; e++) ;
    string c(p, e-p);
    v.push_back(c);
    // 外层循环负责越过分隔符，到结尾则立即停止以免越界。
    p = e;
    if (!*p)
      break;
  }
  ldout(cct, 10) << __func__ << " path " << path << " -> " << v << dendl;

  // 没有有效分量时直接定位根目录。
  if (v.empty())
    return FN_ROOT;

  // 首段为类型文件时立即返回，无需解析集合。
  if (v.front() == "type")
    return FN_TYPE;

  // 其余路径必须以合法集合标识开头，否则按路径不存在处理。
  if (!cid->parse(v.front())) {
    return -ENOENT;
  }
  // 仅有集合名就指向集合目录，继续下钻前先移除该段。
  if (v.size() == 1)
    return FN_COLLECTION;
  v.pop_front();

  // 集合下的三个哈希文件分别提供起点、包含式终点和前缀位数。
  if (v.front() == "bitwise_hash_start")
    return FN_HASH_START;
  if (v.front() == "bitwise_hash_end")
    return FN_HASH_END;
  if (v.front() == "bitwise_hash_bits")
    return FN_HASH_BITS;
  // 元数据别名省去了普通路径中的对象名。
  if (v.front() == "pgmeta") {
    spg_t pgid;
    // 只有放置组集合能推导出对应的元数据对象标识。
    if (cid->is_pg(&pgid)) {
      *oid = pgid.make_pgmeta_oid();
      v.pop_front();
      // 别名本身指向对象目录，有剩余分量时复用对象子项解析。
      if (v.empty())
	return FN_OBJECT;
      goto do_object;
    }
    // 非放置组集合没有此别名。
    return -ENOENT;
  }
  // 全集视图无需哈希参数，后续首段直接作为对象名。
  if (v.front() == "all") {
    v.pop_front();
    // 未给出对象名时由目录枚举回调遍历全集。
    if (v.empty())
      return FN_ALL;
    goto do_dir;
  }
  // 按前缀查询时依次读取十六进制哈希和十进制有效位数。
  if (v.front() == "by_bitwise_hash") {
    v.pop_front();
    // 缺少哈希值时保留中间目录，尚无可枚举区间。
    if (v.empty())
      return FN_HASH_DIR;
    unsigned long hv, hm;
    // 只检查是否成功转换一个数，未要求消耗整段文本。
    int r = sscanf(v.front().c_str(), "%lx", &hv);
    if (r != 1)
      return -ENOENT;
    // 每个十六进制字符占四位，左对齐到三十二位时未另检输入宽度。
    int shift = 32 - v.front().length() * 4;
    v.pop_front();
    // 只有哈希而没有位数时也返回中间目录。
    if (v.empty())
      return FN_HASH_DIR;
    // 第二段按十进制转换，无法取到数字就拒绝路径。
    r = sscanf(v.front().c_str(), "%ld", &hm);
    if (r != 1)
      return -ENOENT;
    // 位数只接受一至三十二，不能据此推断前一段长度也已校验。
    if (hm < 1 || hm > 32)
      return -ENOENT;
    v.pop_front();
    // 保存左对齐的哈希和独立位数，枚举时才换回对象使用的位序。
    *hash = hv << shift;//hobject_t::_reverse_bits(hv << shift);
    *hash_bits = hm;
    // 两个参数齐全时可列范围目录，继续下钻则直接解析对象名。
    if (v.empty())
      return FN_HASH_VAL;
    goto do_dir;
  }
  // 集合下其他未识别的视图不对外提供。
  return -ENOENT;

 // 两种视图共用对象名解析，此处未检查对象是否落在路径给出的前缀内。
 do_dir:
  {
    string o = v.front();
    // 无法还原完整对象标识时不再尝试匹配子项。
    if (!oid->parse(o)) {
      return -ENOENT;
    }
    v.pop_front();
    // 对象名后没有分量时返回目录类型。
    if (v.empty())
      return FN_OBJECT;
  }

 // 普通对象与元数据对象从这里开始共用文件布局。
 do_object:
  // 数据与映射头按当前分量直接匹配。
  if (v.front() == "data")
    return FN_OBJECT_DATA;
  if (v.front() == "omap_header")
    return FN_OBJECT_OMAP_HEADER;
  // 映射目录允许再接一个键名。
  if (v.front() == "omap") {
    v.pop_front();
    // 缺少键名时保留目录语义，供 readdir 枚举。
    if (v.empty())
      return FN_OBJECT_OMAP;
    // 只消费一个分量作为键，多余层级按路径不存在处理。
    *key = v.front();
    v.pop_front();
    if (v.empty())
      return FN_OBJECT_OMAP_VAL;
    return -ENOENT;
  }
  // 扩展属性使用独立的目录和对应的后端接口。
  if (v.front() == "attr") {
    v.pop_front();
    // 没有属性名时返回属性目录。
    if (v.empty())
      return FN_OBJECT_ATTR;
    // 保留属性名供后续按名查询，拒绝属性之下再嵌套路径。
    *key = v.front();
    v.pop_front();
    if (v.empty())
      return FN_OBJECT_ATTR_VAL;
    return -ENOENT;
  }
  // 对象哈希是最后一种可识别子项，其余名称返回不存在。
  if (v.front() == "bitwise_hash")
    return FN_OBJECT_HASH;
  return -ENOENT;
}


// 将虚拟节点转换成文件状态，长度来自后端或合成文本，未查询打开文件的脏缓冲。
static int os_getattr(const char *path, struct stat *stbuf
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                      , struct fuse_file_info *fi
#endif
                      )
{
  // 从当前请求的私有数据取回注册回调的挂载实例。
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 先解析局部路径，失败时直接向 FUSE 返回负错误码。
  int t = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (t < 0)
    return t;

  // 串行执行归属检查和状态查询，阻止同一挂载的删除回调从中插入。
  std::lock_guard<std::mutex> l(fs->lock);

  // 先按属主为根用户的普通文件填充，目录分支再覆盖类型。
  stbuf->st_size = 0;
  stbuf->st_uid = 0;
  stbuf->st_gid = 0;
  stbuf->st_mode = S_IFREG | 0700;

  // 按解析出的集合取得句柄，根目录和类型文件不依赖它。
  auto ch = fs->store->open_collection(cid);

  // 只有列出的节点预检放置组归属，单个属性值和对象哈希文件跳过这一步。
  switch (t) {
  case FN_OBJECT_OMAP:
  case FN_OBJECT_ATTR:
  case FN_OBJECT:
  case FN_OBJECT_DATA:
  case FN_OBJECT_OMAP_HEADER:
  case FN_OBJECT_OMAP_VAL:
    {
      spg_t pgid;
      // 普通集合跳过放置组前缀检查。
      if (cid.is_pg(&pgid)) {
	// 放置组集合打不开时不能继续查询有效位数。
	if (!ch) {
	  return -ENOENT;
	}
	// 从后端获取当前位数，不能用路径中的筛选位数代替。
	int bits = fs->store->collection_bits(ch);
	// 位数已知且对象不匹配时隐藏该路径，负值则跳过匹配。
	if (bits >= 0 && !oid.match(bits, pgid.ps())) {
	  // sorry, not part of this PG
	  return -ENOENT;
	}
      }
    }
    break;
  }

  // 按节点具体类型决定存在条件和对外报告的长度。
  switch (t) {
  case FN_OBJECT_OMAP:
  case FN_OBJECT_ATTR:
  case FN_OBJECT:
    // 对象目录及其两个子目录都要求对象本身存在。
    if (!fs->store->exists(ch, oid))
      return -ENOENT;
    // fall-thru
  case FN_ALL:
  case FN_HASH_DIR:
  case FN_HASH_VAL:
  case FN_COLLECTION:
    // 这些目录还须有对应集合，根目录直接进入公共目录分支。
    if (!fs->store->collection_exists(cid))
      return -ENOENT;
    // fall-thru
  case FN_ROOT:
    // 将前面通过检查的节点标记为仅属主可访问的目录。
    stbuf->st_mode = S_IFDIR | 0700;
    return 0;

  case FN_TYPE:
    // 后端名称末尾会补一个换行，文件长度也计入它。
    stbuf->st_size = fs->store->get_type().length() + 1;
    break;

  case FN_OBJECT_HASH:
    // 虽然哈希可直接计算，仍须先确认对象存在。
    if (!fs->store->exists(ch, oid))
      return -ENOENT;
    // 八个十六进制字符加一个换行共九字节。
    stbuf->st_size = 9;
    return 0;

  case FN_HASH_END:
    // 确定集合终点需要可用句柄和有效位数。
    if (!ch)
      return -ENOENT;
    // 位数不可得时隐藏终点文件，起点文件不经过这项检查。
    if (fs->store->collection_bits(ch) < 0)
      return -ENOENT;
    // fall-thru
  case FN_HASH_START:
    // 起点和终点沿用相同的定宽文本格式。
    stbuf->st_size = 9;
    return 0;

  case FN_HASH_BITS:
    {
      // 位数文件需要实际集合，无法打开则按不存在返回。
      if (!ch)
	return -ENOENT;
      // 读取当前有效位数，后端负值统一映射为文件不存在。
      int bits = fs->store->collection_bits(ch);
      if (bits < 0)
	return -ENOENT;
      char buf[12];
      // 以与打开时相同的十进制格式计算包含换行的字节数。
      snprintf(buf, sizeof(buf), "%d\n", bits);
      stbuf->st_size = strlen(buf);
    }
    return 0;

  case FN_OBJECT_DATA:
    {
      // 数据文件依附于对象，缺失时不再调用状态接口。
      if (!fs->store->exists(ch, oid))
	return -ENOENT;
      // 用后端状态填充输出，查询失败时保留其错误码。
      int r = fs->store->stat(ch, oid, stbuf);
      if (r < 0)
	return r;
    }
    break;

  case FN_OBJECT_OMAP_HEADER:
    {
      // 先确认对象存在，允许已有对象带空映射头。
      if (!fs->store->exists(ch, oid))
	return -ENOENT;
      bufferlist bl;
      // 此处未检查读头返回码，只按输出缓冲的实际长度报告。
      fs->store->omap_get_header(ch, oid, &bl);
      stbuf->st_size = bl.length();
    }
    break;

  case FN_OBJECT_OMAP_VAL:
    {
      // 对象不存在时无需查询其映射键。
      if (!fs->store->exists(ch, oid))
	return -ENOENT;
      set<string> k;
      // 只请求路径所指的键，避免读入整个映射。
      k.insert(key);
      map<string,bufferlist> v;
      // 这里依赖输出表判断命中，未单独传播取值错误。
      fs->store->omap_get_values(ch, oid, k, &v);
      // 查无此键返回不存在，已存在的空值则报告零字节。
      if (!v.count(key)) {
	return -ENOENT;
      }
      stbuf->st_size = v[key].length();
    }
    break;

  case FN_OBJECT_ATTR_VAL:
    {
      // 属性文件也要求其所属对象存在。
      if (!fs->store->exists(ch, oid))
	return -ENOENT;
      bufferptr v;
      // 按属性名读取完整值以取得字节数。
      int r = fs->store->getattr(ch, oid, key.c_str(), v);
      // 缺属性在文件视图中等同于缺少该路径。
      if (r == -ENODATA)
	r = -ENOENT;
      // 其他负值原样返回，成功后才使用缓冲长度。
      if (r < 0)
	return r;
      stbuf->st_size = v.length();
    }
    break;

  default:
    // 未实现状态查询的节点统一隐藏。
    return -ENOENT;
  }

  return 0;
}

// 按目录类型填入名称，对象目录和键目录使用不同的续读偏移编码。
static int os_readdir(const char *path,
		      void *buf,
		      fuse_fill_dir_t filler,
		      off_t offset,
		      struct fuse_file_info *fi
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                      , enum fuse_readdir_flags
#endif
                      )
{
  // 从请求上下文选择挂载实例，避免把不同挂载的集合混在一起。
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << " offset " << offset
		     << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 解析目录层级和可选前缀，失败时不向调用者填入任何名称。
  int t = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (t < 0)
    return t;

  // 持有挂载锁直到本次填充结束，其他本地回调只能在两次枚举之间修改。
  std::lock_guard<std::mutex> l(fs->lock);

  // 取得集合视图所需句柄，根目录枚举直接访问存储。
  auto ch = fs->store->open_collection(cid);

  // we can't shift 32 bits or else off_t will go negative
  // 有符号偏移的高三十二个有效位存哈希，低三十一位留给同哈希序号。
  const int hash_shift = 31;

  switch (t) {
  case FN_ROOT:
    {
      // 在根目录先列出固定的后端类型文件。
      filler_compat(filler, buf, "type", NULL, 0);
      vector<coll_t> cls;
      // 取回集合标识列表，此处未单独传播枚举错误。
      fs->store->list_collections(cls);
      // 逐个将集合标识转为可由路径解析器读回的名称。
      for (auto c : cls) {
	int r = filler_compat(filler, buf, stringify(c).c_str(), NULL, 0);
	// 填充器报告空间不足时停止追加集合。
	if (r > 0)
	  break;
      }
    }
    break;

  case FN_COLLECTION:
    {
      // 集合已经消失时不能再列出其固定子项。
      if (!ch) {
	return -ENOENT;
      }
      // 起点始终可列出，终点与位数仅在能取得有效位数时出现。
      filler_compat(filler, buf, "bitwise_hash_start", NULL, 0);
      if (fs->store->collection_bits(ch) >= 0) {
	filler_compat(filler, buf, "bitwise_hash_end", NULL, 0);
	filler_compat(filler, buf, "bitwise_hash_bits", NULL, 0);
      }
      // 同时提供全量和按哈希前缀筛选的入口。
      filler_compat(filler, buf, "all", NULL, 0);
      filler_compat(filler, buf, "by_bitwise_hash", NULL, 0);
      spg_t pgid;
      // 只有放置组对应的元数据对象实际存在时才列出别名。
      if (cid.is_pg(&pgid) &&
	  fs->store->exists(ch, pgid.make_pgmeta_oid())) {
	filler_compat(filler, buf, "pgmeta", NULL, 0);
      }
    }
    break;

  case FN_OBJECT:
    {
      // 这里固定列出对象的五个子项，不逐项查询键或属性是否为空。
      filler_compat(filler, buf, "bitwise_hash", NULL, 0);
      filler_compat(filler, buf, "data", NULL, 0);
      filler_compat(filler, buf, "omap", NULL, 0);
      filler_compat(filler, buf, "attr", NULL, 0);
      filler_compat(filler, buf, "omap_header", NULL, 0);
    }
    break;

  case FN_HASH_VAL:
  case FN_ALL:
    {
      // 从续读偏移还原位反转哈希和已返回的同哈希对象数。
      uint32_t bitwise_hash = (offset >> hash_shift) & 0xffffffff;
      uint32_t hashoff = offset - (bitwise_hash << hash_shift);
      // 跳过计数跨后端批次保留，直至抵达未返回的对象。
      int skip = hashoff;
      // 以集合最小对象为模板，保留其池和分片信息。
      ghobject_t next = cid.get_min_hobj();
      // 非零偏移优先恢复上次停留的哈希，组内位置由跳过计数恢复。
      if (offset) {
	// obey the offset
	next.hobj.set_hash(hobject_t::_reverse_bits(bitwise_hash));
      // 首次读取范围目录时将前缀反转回对象原始哈希位序。
      } else if (t == FN_HASH_VAL) {
	next.hobj.set_hash(hobject_t::_reverse_bits(hash_value));
      }
      ghobject_t last;
      // 范围目录还要构造不包含在结果中的右端点。
      if (t == FN_HASH_VAL) {
	last = next;
	// 用前缀末值加一作右界，若位数为 32，右移量已达到常见平台的操作数位宽。
	uint64_t rev_end = (hash_value | (0xffffffff >> hash_bits)) + 1;
	// 在 32 位 unsigned int 平台，全一加一会先回绕到零，无法命中下面的最大哨兵分支。
	if (rev_end >= 0x100000000)
	  last = ghobject_t::get_max();
	else
	  // 普通右界按对象使用的位序传给后端。
	  last.hobj.set_hash(hobject_t::_reverse_bits(rev_end));
      } else {
	// 全集视图以最大对象哨兵作为枚举上界。
	last = ghobject_t::get_max();
      }
      ldout(fs->store->cct, 10) << __func__ << std::hex
			 << " offset " << offset << " hash "
			 << hobject_t::_reverse_bits(hash_value)
			 << std::dec
			 << "/" << hash_bits
			 << " first " << next << " last " << last
			 << dendl;
      // 每轮只取一批，由后端回填下一轮的起始对象。
      while (true) {
	vector<ghobject_t> ls;
	// 在左闭右开区间内最多取一千个对象，续读游标复用起始变量。
	int r = fs->store->collection_list(
	  ch, next, last, 1000, &ls, &next);
	// 后端枚举失败直接返回，即使前面已填入部分名称。
	if (r < 0)
	  return r;
	// 按后端给出的顺序处理本批，续读时先略过已返回的条目。
	for (auto p : ls) {
	  // 跳过期间只递减剩余数量，不再重复增加组内序号。
	  if (skip) {
	    --skip;
	    continue;
	  }
	  // 从当前对象提取排序用的位反转哈希。
	  uint32_t cur_bitwise_hash = p.hobj.get_bitwise_key_u32();
	  // 进入新的哈希组时从头累计该组已输出的对象数。
	  if (cur_bitwise_hash != bitwise_hash) {
	    bitwise_hash = cur_bitwise_hash;
	    hashoff = 0;
	  }
	  // 先计入本项，使随名称传出的偏移可用于读取下一项。
	  ++hashoff;
	  // 先扩为六十四位再左移，保留完整哈希和低位计数。
	  uint64_t cur_off = ((uint64_t)bitwise_hash << hash_shift) |
	    (uint64_t)hashoff;
	  // 把完整对象标识作为可重新解析的目录名。
	  string s = stringify(p);
	  // 填充器非零表示本次不能继续接收目录项。
	  r = filler_compat(filler, buf, s.c_str(), NULL, cur_off);
	  if (r)
	    break;
	}
	// 退出内层后也停止向后端取新批次。
	if (r)
	  break;
	// 此处只判相等，MemStore 若返回越过右界的普通对象，下一批可能为空且游标不再前进。
	if (next == ghobject_t::get_max() || next == last)
	  break;
      }
    }
    break;

  case FN_OBJECT_OMAP:
    {
      set<string> keys;
      // 从最小键开始遍历，只收集名称，未将迭代返回码传给 FUSE。
      fs->store->omap_iterate(
	ch, oid,
	ObjectStore::omap_iter_seek_t::min_lower_bound(),
	[&keys]
	(std::string_view key, std::string_view) mutable {
	  // 键视图只在访问期间借用，复制到有序集合后再交给填充器。
	  keys.emplace(key);
	  // 即使本次目录缓冲有限，也先请求遍历所有剩余键。
	  return ObjectStore::omap_iter_ret_t::NEXT;
	});
      // 键目录的偏移是已输出条数，续读时重新枚举后跳过前缀。
      unsigned skip = offset;
      for (auto k : keys) {
	// 已返回的键只消耗跳过计数。
	if (skip) {
	  --skip;
	  continue;
	}
	// 将下一次的跳过数量作为本项偏移，缓冲满则到此为止。
	++offset;
	int r = filler_compat(filler, buf, k.c_str(), NULL, offset);
	if (r)
	  break;
      }
    }
    break;

  case FN_OBJECT_ATTR:
    {
      map<string,bufferptr,less<>> aset;
      // 一次取回全部属性，目录只使用名称，未检查读取返回码。
      fs->store->getattrs(ch, oid, aset);
      unsigned skip = offset;
      // 按属性名顺序遍历，跳过上次偏移指定的项数。
      for (auto a : aset) {
	if (skip) {
	  --skip;
	  continue;
	}
	// 递增后的偏移指向下一项，填充器拒收时停止。
	++offset;
	int r = filler_compat(filler, buf, a.first.c_str(), NULL, offset);
	if (r)
	  break;
      }
    }
    break;
  }
  // 没有专用枚举分支的节点不会在此产生目录项。
  return 0;
}

// 合成文本单独分配句柄，对象内容则经 open_file 按路径共享。
static int os_open(const char *path, struct fuse_file_info *fi)
{
  // 由当前会话找到该挂载的路径表和后端。
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 先区分合成文件与对象各部分，解析错误不产生句柄。
  int t = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (t < 0)
    return t;

  // 锁覆盖查表、首次加载和句柄发布，防止与写入或最后释放交错。
  std::lock_guard<std::mutex> l(fs->lock);

  // 对象读取及集合位数查询使用同一个集合句柄。
  auto ch = fs->store->open_collection(cid);

  // 只有合成内容分支设置此外层指针，共享路径由加载函数直接绑定句柄。
  bufferlist *pbl = 0;
  switch (t) {
  case FN_TYPE:
    pbl = new bufferlist;
    // 生成带换行的后端类型，与属性查询报告的长度一致。
    pbl->append(fs->store->get_type());
    pbl->append("\n");
    break;

  case FN_HASH_START:
    {
      pbl = new bufferlist;
      spg_t pgid;
      // 放置组起点由组编号反转位序得到，无需读取对象。
      if (cid.is_pg(&pgid)) {
	unsigned long h;
	h = hobject_t::_reverse_bits(pgid.ps());
	char buf[10];
	// 固定输出八位十六进制数，前导零也占文件长度。
	snprintf(buf, sizeof(buf), "%08lx\n", h);
	pbl->append(buf);
      } else {
	// 非放置组集合以全零作为起始哈希。
	pbl->append("00000000\n");
      }
    }
    break;

  case FN_HASH_END:
    {
      // 打不开集合就无法为其计算哈希上界。
      if (!ch) {
	return -ENOENT;
      }
      spg_t pgid;
      unsigned long h;
      // 放置组只覆盖有效前缀所限定的区间。
      if (cid.is_pg(&pgid)) {
	// 查询后端保存的前缀位数，负值时按终点文件不存在返回。
	int hash_bits = fs->store->collection_bits(ch);
	if (hash_bits >= 0) {
	  // 反转组编号后将前缀之外的低位设为一，得到包含式终点。
	  uint64_t rev_start = hobject_t::_reverse_bits(pgid.ps());
	  uint64_t rev_end = (rev_start | (0xffffffff >> hash_bits));
	  h = rev_end;
	} else {
	  return -ENOENT;
	}
      } else {
	// 非放置组以三十二位全一作为终点。
	h = 0xffffffff;
      }
      char buf[10];
      // 终点与起点使用相同的定宽文本布局。
      snprintf(buf, sizeof(buf), "%08lx\n", h);
      pbl = new bufferlist;
      pbl->append(buf);
    }
    break;

  case FN_HASH_BITS:
    {
      // 读取位数前先排除失效的集合句柄。
      if (!ch) {
	return -ENOENT;
      }
      // 直接打开位数文件时透传后端错误码。
      int r = fs->store->collection_bits(ch);
      if (r < 0)
        return r;
      char buf[12];
      // 将位数转为以换行结束的十进制文本。
      snprintf(buf, sizeof(buf), "%d\n", r);
      pbl = new bufferlist;
      pbl->append(buf);
    }
    break;

  case FN_OBJECT_HASH:
    {
      pbl = new bufferlist;
      char buf[10];
      // 直接从解析出的对象标识计算排序哈希，不读对象内容。
      snprintf(buf, sizeof(buf), "%08x\n",
	       (unsigned)oid.hobj.get_bitwise_key_u32());
      pbl->append(buf);
    }
    break;

  case FN_OBJECT_DATA:
    {
      // 数据文件只在首次打开该路径时读取后端。
      int r = fs->open_file(
	path, fi,
	[&](bufferlist *pbl) {
	  // BlueStore 和 MemStore 都将双零解释为读整对象，后续 os_read 只截取这份缓存。
	  return fs->store->read(ch, oid, 0, 0, *pbl);
	});
      // 读取失败时共享句柄未建立，向上返回原错误。
      if (r < 0) {
        return r;
      }
    }
    break;

  case FN_OBJECT_ATTR_VAL:
    {
      // 属性值按完整路径共享，不会与其他属性名共用缓冲。
      int r = fs->open_file(
	path, fi,
	[&](bufferlist *pbl) {
	  bufferptr bp;
	  // 按名读取单个属性，出错时终止加载。
	  int r = fs->store->getattr(ch, oid, key.c_str(), bp);
	  if (r < 0)
	    return r;
	  // 成功后把二进制属性值接入打开文件的缓冲。
	  pbl->append(bp);
	  return 0;
	});
      // 加载错误经 open_file 原样返回给打开请求。
      if (r < 0)
        return r;
    }
    break;

  case FN_OBJECT_OMAP_VAL:
    {
      // 映射值的首次加载只查询路径中的一个键。
      int r = fs->open_file(
	path, fi,
	[&](bufferlist *pbl) {
	  set<string> k;
	  k.insert(key);
	  map<string,bufferlist> v;
	  // 先检查后端查询本身是否成功。
	  int r = fs->store->omap_get_values(ch, oid, k, &v);
	  if (r < 0)
	    return r;
	  // 成功却未返回该键时，下标访问会得到空值，与属性查询的缺键处理不同。
	  *pbl = v[key];
	  return 0;
	});
      // 查询失败时不发布该键的文件句柄。
      if (r < 0)
	return r;
    }
    break;

  case FN_OBJECT_OMAP_HEADER:
    {
      // 映射头有独立缓存路径，不经普通键值查询。
      int r = fs->open_file(
	path, fi,
	[&](bufferlist *pbl) {
	  // 后端直接填充首次打开的缓冲，并将返回码交给 open_file。
	  return fs->store->omap_get_header(ch, oid, pbl);
	});
      // 读头失败时终止打开。
      if (r < 0)
       return r;
    }
    break;
  }

  // 仅为上面生成的文本建立独立句柄，不进入共享路径表。
  if (pbl) {
    FuseStore::OpenFile *o = new FuseStore::OpenFile;
    // 移动内容不会释放堆上的缓冲容器，此分支也未增加引用计数。
    o->bl = std::move(*pbl);
    // 后续读取从句柄取内容，无需再次计算文本。
    fi->fh = reinterpret_cast<uint64_t>(o);
  }
  return 0;
}

// 将建目录请求转换为创建集合或触碰对象的事务。
static int os_mkdir(const char *path, mode_t mode)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 先定位待建目录，无法解析的名称直接返回路径错误。
  int f = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (f < 0)
    return f;

  // 在同一挂载锁内检查集合、取得句柄并排队，避免本地删除请求插入。
  std::lock_guard<std::mutex> l(fs->lock);

  // 两种创建路径分别取得现存集合句柄或待建集合句柄。
  ObjectStore::CollectionHandle ch;

  ObjectStore::Transaction t;
  switch (f) {
  case FN_OBJECT:
    {
      // 创建对象要求父集合已存在，打开失败时不隐式建集合。
      ch = fs->store->open_collection(cid);
      if (!ch) {
	return -ENOENT;
      }
      spg_t pgid;
      // 放置组内创建对象前校验其哈希归属。
      if (cid.is_pg(&pgid)) {
	// 只有取得有效位数时才拒绝前缀不匹配的对象。
	int bits = fs->store->collection_bits(ch);
	if (bits >= 0 && !oid.match(bits, pgid.ps())) {
	  // sorry, not part of this PG
	  // 创建路径将归属冲突报告为参数错误，查询路径则隐藏它。
	  return -EINVAL;
	}
      }
      // 记录触碰操作，已有对象无需重写数据。
      t.touch(cid, oid);
      // 排队前重新按集合名取得句柄。
      ch = fs->store->open_collection(cid);
    }
    break;

  case FN_COLLECTION:
    // 只有放置组集合把目录模式解释为有效位数。
    if (cid.is_pg()) {
      // use the mode for the bit count.  e.g., mkdir --mode=0003
      // mnt/0.7_head will create 0.7 with bits = 3.
      // 取权限低九位作为数值，三十二及以上不能用于此处建集合。
      mode &= 0777;
      if (mode >= 32)
	return -EINVAL;
    } else {
      // 非放置组集合固定传零位。
      mode = 0;
    }
    // 先编码创建操作，再预取承载这笔创建事务的集合句柄。
    t.create_collection(cid, mode);
    ch = fs->store->create_new_collection(cid);
    break;

  default:
    // 其他虚拟目录没有独立的可创建实体。
    return -EPERM;
  }

  // 仅提交含操作的事务，这里没有检查排队结果或等待提交通知。
  if (!t.empty()) {
    fs->store->queue_transaction(ch, std::move(t));
  }

  return 0;
}

// 权限变更直接返回成功，不修改对象也不重新设置集合位数。
static int os_chmod(const char *path, mode_t mode
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                    , struct fuse_file_info *fi
#endif
                    )
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  return 0;
}

// 为新文件准备独立缓冲，缺失的属性或映射键可先用空值建立。
static int os_create(const char *path, mode_t mode, struct fuse_file_info *fi)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 路径解析失败时尚未分配文件缓冲或提交事务。
  int f = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (f < 0)
    return f;

  // 持锁完成读取旧值和补建空值，避免同一挂载的其他修改回调插入。
  std::lock_guard<std::mutex> l(fs->lock);

  // 直接使用父集合句柄，此处未另行检查打开失败。
  ObjectStore::CollectionHandle ch = fs->store->open_collection(cid);

  ObjectStore::Transaction t;
  bufferlist *pbl = 0;
  switch (f) {
  case FN_OBJECT_DATA:
    {
      // 数据分支尝试保留整对象内容，未检查读取结果，也未在此添加写操作。
      pbl = new bufferlist;
      fs->store->read(ch, oid, 0, 0, *pbl);
    }
    break;

  case FN_OBJECT_ATTR_VAL:
    {
      pbl = new bufferlist;
      bufferptr bp;
      // 查询现有属性，只有明确缺少该属性才安排初始化。
      int r = fs->store->getattr(ch, oid, key.c_str(), bp);
      if (r == -ENODATA) {
	bufferlist empty;
	// 空属性与不存在的属性语义不同，先把空值写入事务。
	t.setattr(cid, oid, key.c_str(), empty);
      }
      // 无论查询结果如何都尝试追加返回缓冲，其他错误未在此传播。
      pbl->append(bp);
    }
    break;

  case FN_OBJECT_OMAP_VAL:
    {
      pbl = new bufferlist;
      set<string> k;
      // 仅查询要创建的映射键。
      k.insert(key);
      map<string,bufferlist> v;
      // 未检查取值返回码，结果中缺键就按需要新建处理。
      fs->store->omap_get_values(ch, oid, k, &v);
      if (v.count(key) == 0) {
	map<string,bufferlist> aset;
	// 以空缓冲作为该键的初值，不替换同一对象的其他键。
	aset[key] = bufferlist();
	// 把单键更新加入本次创建事务。
	t.omap_setkeys(cid, oid, aset);
      } else {
	// 已有键直接沿用读取的值作为初始内容。
	*pbl = v[key];
      }
    }
    break;
  }

  // 只有补建了空值才立即排队，此处未等待提交。
  if (!t.empty()) {
    fs->store->queue_transaction(ch, std::move(t));
  }

  // 成功分配内容缓冲的分支直接创建句柄，绕过共享路径表和引用递增。
  if (pbl) {
    FuseStore::OpenFile *o = new FuseStore::OpenFile;
    // 这里只移走容器内容，原先分配的容器未在此释放。
    o->bl = std::move(*pbl);
    // 即使没有后续写调用，首次 flush 也会尝试写回该句柄的内容。
    o->dirty = true;
    fi->fh = reinterpret_cast<uint64_t>(o);
  }
  return 0;
}

// 释放句柄只调整引用与路径表，内容写回由独立的 flush 回调负责。
static int os_release(const char *path, struct fuse_file_info *fi)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  // 与打开、读写和截断共用挂载锁，防止回收时仍有回调访问该地址。
  std::lock_guard<std::mutex> l(fs->lock);
  // 此处假定句柄已绑定有效的打开文件。
  FuseStore::OpenFile *o = reinterpret_cast<FuseStore::OpenFile*>(fi->fh);
  // 只有引用从一减到零才清理，独立创建的零引用句柄会减到负一。
  if (--o->ref == 0) {
    ldout(fs->store->cct, 10) << __func__ << " closing last " << o->path << dendl;
    // 先撤销路径索引再释放内存，下一次打开必须重新加载。
    fs->open_files.erase(o->path);
    delete o;
  }
  return 0;
}

// 从句柄缓存读取指定字节片段，不重新查询后端对象。
static int os_read(const char *path, char *buf, size_t size, off_t offset,
		   struct fuse_file_info *fi)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << " offset " << offset
		     << " size " << size << dendl;
  // 持锁直到复制完成，防止写入替换缓冲或释放路径销毁句柄。
  std::lock_guard<std::mutex> l(fs->lock);
  FuseStore::OpenFile *o = reinterpret_cast<FuseStore::OpenFile*>(fi->fh);
  // 缺少句柄时按本次未读到数据返回。
  if (!o)
    return 0;
  // 从末尾或更远处开始读取时返回零字节。
  if (offset >= o->bl.length())
    return 0;
  // 请求跨过文件末尾时只复制剩余有效字节。
  if (offset + size > o->bl.length())
    size = o->bl.length() - offset;
  bufferlist r;
  // 先截取所需范围，再把连续内容复制到 FUSE 提供的空间。
  r.substr_of(o->bl, offset, size);
  memcpy(buf, r.c_str(), r.length());
  // 返回实际复制量，允许小于请求长度。
  return r.length();
}

// 拼接新的文件缓冲并标脏，返回的字节数只表示本次缓存写入结果。
static int os_write(const char *path, const char *buf, size_t size,
		    off_t offset, struct fuse_file_info *fi)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << " offset " << offset
		     << " size " << size << dendl;
  // 串行替换共享内容，避免另一写入基于同一旧版本覆盖本次结果。
  std::lock_guard<std::mutex> l(fs->lock);
  FuseStore::OpenFile *o = reinterpret_cast<FuseStore::OpenFile*>(fi->fh);
  // 缺少文件状态时报告写入零字节。
  if (!o)
    return 0;

  // 使用临时链表拼接前缀、输入数据和仍可取得的尾部。
  bufferlist final;
  // 从头写入不需要前缀，非零偏移才进入下面的分支。
  if (offset) {
    // 偏移超过旧长度时这里仍请求等长前缀，超出源范围会触发切片异常。
    if (offset > o->bl.length()) {
      final.substr_of(o->bl, 0, offset);
    } else {
      // 该分支移走整个旧缓冲，随后原链表的长度为零。
      final.claim_append(o->bl);
      // 偏移小于旧长度时差值为负，转为无符号长度后可能要求大量补零。
      size_t zlen = offset - final.length();
      final.append_zero(zlen);
    }
  }
  // 将调用方提供的字节接在已构造的前缀之后。
  final.append(buf, size);
  // 只有原链表仍含写入终点之后的数据时才保留尾段。
  if (offset + size < o->bl.length()) {
    bufferlist rest;
    // 尾段从写入区间的排他终点开始，长度取剩余字节数。
    rest.substr_of(o->bl, offset + size, o->bl.length() - offset - size);
    final.claim_append(rest);
  }
  // 替换句柄内容后标记待写回，同路径共享句柄可读到新值。
  o->bl = final;
  o->dirty = true;
  return size;
}

// 根据路径把脏缓冲编码成一笔本地事务，不等待设备或提交回调。
int os_flush(const char *path, struct fuse_file_info *fi)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 重新由路径取得集合、对象和键，解析失败时保留原缓冲。
  int f = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (f < 0)
    return f;

  // 从检查脏标记到事务排队均持有挂载锁，避免中间被其他写回调替换内容。
  std::lock_guard<std::mutex> l(fs->lock);

  FuseStore::OpenFile *o = reinterpret_cast<FuseStore::OpenFile*>(fi->fh);
  // 没有句柄就没有可交给后端的内容。
  if (!o)
    return 0;
  // 从未写过的干净缓冲无需生成事务。
  if (!o->dirty)
    return 0;

  // 用目标集合选择后端排序队列，此处假定集合仍然存在。
  ObjectStore::CollectionHandle ch = fs->store->open_collection(cid);

  ObjectStore::Transaction t;

  // 文件种类决定同一缓冲应写到对象的哪一部分。
  switch (f) {
  case FN_OBJECT_DATA:
    // 从偏移零写入全部缓存字节，未附带缩短后端旧尾部的截断操作。
    t.write(cid, oid, 0, o->bl.length(), o->bl);
    break;

  case FN_OBJECT_ATTR_VAL:
    // 以路径末段为属性名，整体替换该扩展属性。
    t.setattr(cid, oid, key.c_str(), o->bl);
    break;

  case FN_OBJECT_OMAP_VAL:
    {
      map<string,bufferlist> aset;
      // 构造只含目标键的更新，保留其他映射项。
      aset[key] = o->bl;
      // 将单键及其完整值编码到事务。
      t.omap_setkeys(cid, oid, aset);
      break;
    }

  case FN_OBJECT_OMAP_HEADER:
    // 单独替换映射头，普通键值不受影响。
    t.omap_setheader(cid, oid, o->bl);
    break;

  default:
    // 合成文本等没有写回分支，直接报告成功。
    return 0;
  }

  // 这里只移交事务，未注册提交回调，也不检查排队结果或据此重试。
  // 句柄仍保留脏缓冲，再次 flush 会用当时的内容重新构造事务。
  fs->store->queue_transaction(ch, std::move(t));

  return 0;
}

// 删除文件与删除目录共用入口，具体移除范围取决于路径类型。
static int os_unlink(const char *path)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 先解析删除目标，路径错误时不组装删除操作。
  int f = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (f < 0)
    return f;

  // 挂载锁串行化本地判空和排队，不能阻止绕过此挂载的后端调用。
  std::lock_guard<std::mutex> l(fs->lock);

  // 取得待修改集合的排序句柄，不在此刷新已有打开文件的缓存。
  ObjectStore::CollectionHandle ch = fs->store->open_collection(cid);
  ObjectStore::Transaction t;

  switch (f) {
  case FN_OBJECT_OMAP_VAL:
    {
      // 仅删除指定映射键，保留映射头和其他项。
      t.omap_rmkey(cid, oid, key);
    }
    break;

  case FN_OBJECT_ATTR_VAL:
    // 删除命名扩展属性，不影响同名映射键。
    t.rmattr(cid, oid, key.c_str());
    break;

  case FN_OBJECT_OMAP_HEADER:
    {
      bufferlist empty;
      // 映射头通过写入空值清除，仍可作为固定子项访问。
      t.omap_setheader(cid, oid, empty);
    }
    break;

  case FN_OBJECT:
    // 删除对象目录对应整个对象及附属内容。
    t.remove(cid, oid);
    break;

  case FN_COLLECTION:
    {
      bool empty;
      // 删除集合前先判空，查询失败不能根据输出值继续删除。
      int r = fs->store->collection_empty(ch, &empty);
      if (r < 0)
        return r;
      // 集合仍有对象时报告目录非空，调用方可清空后重试。
      if (!empty)
        return -ENOTEMPTY;
      // 只有判空成功且确实为空才编码集合删除。
      t.remove_collection(cid);
    }
    break;

  case FN_OBJECT_DATA:
    // 删除数据文件仅将数据长度截为零，保留对象及其元数据。
    t.truncate(cid, oid, 0);
    break;

  default:
    // 其他虚拟节点禁止删除。
    return -EPERM;
  }

  // 删除时忽略排队结果，也不撤销路径表中的旧缓冲，同路径再次打开仍可能命中它。
  fs->store->queue_transaction(ch, std::move(t));

  return 0;
}

// 数据文件按字节调整长度，其他可写值文件只接受零长度请求。
static int os_truncate(const char *path, off_t size
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
                       , struct fuse_file_info *fi
#endif
                       )
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << " size " << size << dendl;
  coll_t cid;
  ghobject_t oid;
  string key;
  uint32_t hash_value, hash_bits;
  // 先解析路径确定截断规则，不依赖可选的打开句柄。
  int f = parse_fn(fs->store->cct, path, &cid, &oid, &key, &hash_value,
		   &hash_bits);
  if (f < 0)
    return f;

  // 映射值、属性和映射头在进入数据事务前单独返回。
  if (f == FN_OBJECT_OMAP_VAL ||
      f == FN_OBJECT_ATTR_VAL ||
      f == FN_OBJECT_OMAP_HEADER) {
    // 非零长度被拒绝，零长度直接成功且不会在此清空后端值。
    if (size)
      return -EPERM;
    return 0;
  }
  // 除对象数据外的其余节点也不能指定长度。
  if (f != FN_OBJECT_DATA)
    return -EPERM;

  // 持锁协调共享缓存裁剪与后端排队，防止同时写入或关闭该路径。
  std::lock_guard<std::mutex> l(fs->lock);

  // 只调整按相同路径登记的共享缓冲，独立创建的句柄不在表中。
  if (fs->open_files.count(path)) {
    FuseStore::OpenFile *o = fs->open_files[path];
    // 缩短时保留前缀，扩展时不在本地缓存中补零。
    if (o->bl.length() > size) {
      bufferlist t;
      // 先取指定字节数的前缀再交换，旧内容随局部缓冲释放。
      t.substr_of(o->bl, 0, size);
      o->bl.swap(t);
    }
  }

  // 后端按集合排序执行截断，即使没有打开文件也会排队。
  ObjectStore::CollectionHandle ch = fs->store->open_collection(cid);
  ObjectStore::Transaction t;
  // 事务记录目标总长度，不是相对当前长度的变化量。
  t.truncate(cid, oid, size);
  // 本地裁剪在前，排队返回值被忽略，此处没有恢复旧缓冲的分支。
  fs->store->queue_transaction(ch, std::move(t));
  return 0;
}

// 将整个存储的字节容量换算成挂载点对外报告的块数。
static int os_statfs(const char *path, struct statvfs *stbuf)
{
  fuse_context *fc = fuse_get_context();
  FuseStore *fs = static_cast<FuseStore*>(fc->private_data);
  ldout(fs->store->cct, 10) << __func__ << " " << path << dendl;
  // 与本挂载的修改回调串行查询容量，未等待在途事务全部完成。
  std::lock_guard<std::mutex> l(fs->lock);

  struct store_statfs_t s;
  // 请求全局空间统计，失败时直接传回负值。
  int r = fs->store->statfs(&s);
  if (r < 0)
    return r;
  // 使用固定的四千零九十六字节报告单位，不据此推断设备分配粒度。
  stbuf->f_bsize = 4096;   // LIES!
  // 按整块向下取整，总量和可用量采用相同单位。
  stbuf->f_blocks = s.total / 4096;
  stbuf->f_bavail = s.available / 4096;
  // 空闲块数直接沿用可用块数，没有另列保留空间。
  stbuf->f_bfree = stbuf->f_bavail;

  ldout(fs->store->cct, 10) << __func__ << " " << path << ": " 
    << stbuf->f_bavail << "/" << stbuf->f_blocks << dendl;
  return 0;
}

// 两种启动方式共用这张操作表，空槽表示本层未注册相应回调。
static struct fuse_operations fs_oper = {
  getattr: os_getattr,
  readlink: 0,
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  getdir: 0,
#endif
  mknod: 0,
  mkdir: os_mkdir,
  // 删除目录同样按路径类型分派到删除文件的入口。
  unlink: os_unlink,
  rmdir: os_unlink,
  symlink: 0,
  rename: 0,
  link: 0,
  chmod: os_chmod,
  chown: 0,
  truncate: os_truncate,
#if FUSE_VERSION < FUSE_MAKE_VERSION(3, 0)
  utime: 0,
#endif
  open: os_open,
  read: os_read,
  write: os_write,
  statfs: os_statfs,
  // 刷新负责把内容交给后端，释放只处理句柄寿命。
  flush: os_flush,
  release: os_release,
  // 未注册文件同步回调，不能从刷新返回值推出已落盘。
  fsync: 0,
  setxattr: 0,
  getxattr: 0,
  listxattr: 0,
  removexattr: 0,
  opendir: 0,
  // 各类虚拟目录由同一枚举器解释续读偏移。
  readdir: os_readdir,
  releasedir: 0,
  fsyncdir: 0,
  init: 0,
  destroy: 0,
  access: 0,
  // 创建文件有独立的缓冲初始化路径，不经过普通打开回调。
  create: os_create,
};

// 前台入口把挂载、分发和退出交给 FUSE 主函数。
int FuseStore::main()
{
  const char *v[] = {
    "foo",
    mount_point.c_str(),
    "-f",
    "-d", // debug
  };
  // 默认只传前三项，启用调试时才把最后一项计入参数个数。
  int c = 3;
  auto fuse_debug = store->cct->_conf.get_val<bool>("fuse_debug");
  if (fuse_debug)
    ++c;
  // 将当前实例作为私有数据交给各回调，直接返回主循环结果。
  return fuse_main(c, (char**)v, &fs_oper, (void*)this);
}

// 后台入口先建立挂载与会话，成功后才把请求分发移交线程。
int FuseStore::start()
{
  dout(10) << __func__ << dendl;

  // 重置参数结构，以挂载目录和前台标志构造库参数。
  memset(&info->args, 0, sizeof(info->args));
  const char *v[] = {
    "foo",
    mount_point.c_str(),
    "-f", // foreground
    "-d", // debug
  };
  int c = 3;
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  int rc;
  struct fuse_cmdline_opts opts = {};
#endif
  // 根据配置决定解析时是否包含调试参数。
  auto fuse_debug = store->cct->_conf.get_val<bool>("fuse_debug");
  if (fuse_debug)
    ++c;
  // 将参数保存到会话状态，新旧版本从不同输出位置取得挂载点。
  fuse_args a = FUSE_ARGS_INIT(c, (char**)v);
  info->args = a;
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  if (fuse_parse_cmdline(&info->args, &opts) == -1) {
#else
  if (fuse_parse_cmdline(&info->args, &info->mountpoint, NULL, NULL) == -1) {
#endif
    derr << __func__ << " failed to parse args" << dendl;
    // 参数解析失败统一返回参数错误，此时尚未启动线程。
    return -EINVAL;
  }

// 新版先建会话再挂载，旧版先取得通道，建会话失败时会撤销旧版挂载。
// 建会话或挂载失败均返回 -EIO，新版挂载失败时此处未销毁已建会话。
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  info->mountpoint = opts.mountpoint;
  info->f = fuse_new(&info->args, &fs_oper, sizeof(fs_oper), (void*)this);
  if (!info->f) {
    derr << __func__ << " fuse_new failed" << dendl;
    return -EIO;
  }

  rc = fuse_mount(info->f, info->mountpoint);
  if (rc != 0) {
    derr << __func__ << " fuse_mount failed" << dendl;
    return -EIO;
  }
#else
  info->ch = fuse_mount(info->mountpoint, &info->args);
  if (!info->ch) {
    derr << __func__ << " fuse_mount failed" << dendl;
    return -EIO;
  }

  info->f = fuse_new(info->ch, &info->args, &fs_oper, sizeof(fs_oper),
		     (void*)this);
  if (!info->f) {
    fuse_unmount(info->mountpoint, info->ch);
    derr << __func__ << " fuse_new failed" << dendl;
    return -EIO;
  }
#endif

  // 至此会话和挂载均已建立，启动线程后即可向宿主返回。
  fuse_thread.create("fusestore");
  dout(10) << __func__ << " done" << dendl;
  return 0;
}

// 后台线程阻塞在单会话请求循环内，退出时保留库返回码。
int FuseStore::loop()
{
  dout(10) << __func__ << " enter" << dendl;
  // 将请求交给创建会话时登记的操作表。
  int r = fuse_loop(info->f);
  // 非零返回值在这里记录，线程入口不会把它传给启动者。
  if (r)
    derr << __func__ << " got " << cpp_strerror(r) << dendl;
  dout(10) << __func__ << " exit" << dendl;
  return r;
}

// 正常停止时先按库版本卸载，令请求循环能够退出。
int FuseStore::stop()
{
  dout(10) << __func__ << " enter" << dendl;
#if FUSE_VERSION >= FUSE_MAKE_VERSION(3, 0)
  fuse_unmount(info->f);
#else
  fuse_unmount(info->mountpoint, info->ch);
#endif
  // 等到线程不再访问会话和宿主，再释放 FUSE 会话资源。
  fuse_thread.join();
  // 销毁会话后由宿主负责删除挂载实例。
  fuse_destroy(info->f);
  dout(10) << __func__ << " exit" << dendl;
  return 0;
}
