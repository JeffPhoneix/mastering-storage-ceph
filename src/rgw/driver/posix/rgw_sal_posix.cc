// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright contributors to the Ceph project
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#include "rgw_sal_posix.h"
#include <dirent.h>
#include <sys/stat.h>
#include <sys/xattr.h>
#include <unistd.h>
#include <cstdint>
#include "rgw_multi.h"
#include "include/scope_guard.h"
#include "common/Clock.h" // for ceph_clock_now()
#include "common/errno.h"
#include "rgw_lc.h"

#define dout_subsys ceph_subsys_rgw
#define dout_context g_ceph_context

namespace rgw { namespace sal {

// 普通文件一次最多读 128 KiB，长范围由上层按实际读到的字节数推进。
const int64_t READ_SIZE = 128 * 1024;
// 文件系统扩展属性统一加此前缀，SAL 属性表只保留去掉前缀的键。
const std::string ATTR_PREFIX = "user.X-RGW-";
// 桶信息随目录保存，上传状态和所有者等私有属性也沿用同一套读写入口。
#define RGW_POSIX_ATTR_BUCKET_INFO "POSIX-Bucket-Info"
// 上传元文件和各段文件共用该属性名，解码类型取决于文件用途。
#define RGW_POSIX_ATTR_MPUPLOAD "POSIX-Multipart-Upload"
// 此键保存网关身份，不能由文件系统的用户号直接代替。
#define RGW_POSIX_ATTR_OWNER "POSIX-Owner"
// 仅看文件模式无法区分普通目录、分段对象和版本目录，需额外记录实体类型。
#define RGW_POSIX_ATTR_OBJECT_TYPE "POSIX-Object-Type"
// 分段完成时写入清单，读操作从中恢复分段数量。
#define RGW_POSIX_ATTR_MANIFEST "POSIX-Manifest"
// 零字节实例借助此属性中的标志位表明自己是否为删除标记。
#define RGW_POSIX_ATTR_VERSION "POSIX-version"
// 上传暂存目录使用独立命名空间，普通列举会跳过其点号前缀。
const std::string mp_ns = "multipart";
// 分段文件名由此前缀和至少五位的十进制段号组成。
const std::string MP_OBJ_PART_PFX = "part-";
// 这里定义零号头部名称，分段扫描本身只检查前缀。
const std::string MP_OBJ_HEAD_NAME = MP_OBJ_PART_PFX + "00000";

// 对象所有者随扩展属性编码，列举时可直接取得用户标识和显示名。
struct POSIXOwner {
  // 保留租户等用户身份信息，供后续按标识查用户。
  rgw_user user;
  // 保存写入时的显示名，列举无需再查用户库。
  std::string display_name;

  // 解码前先构造空的接收对象。
  POSIXOwner() {}

  // 写入时复制身份和显示名，脱离调用方的用户对象。
  POSIXOwner(const rgw_user& _u, const std::string& _n) :
    user(_u),
    display_name(_n)
    {}

  // 第一版格式先写用户再写显示名，读端按相同顺序取出。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    encode(user, bl);
    encode(display_name, bl);
    ENCODE_FINISH(bl);
  }

  // 按版本头限定的范围消费所有者属性。
  void decode(bufferlist::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(user, bl);
    decode(display_name, bl);
    DECODE_FINISH(bl);
  }
  friend inline std::ostream &operator<<(std::ostream &out,
                                         const POSIXOwner &o) {
    out << o.user << ":" << o.display_name;
    return out;
  }
};
// 让通用属性编解码入口能直接接收所有者结构。
WRITE_CLASS_ENCODER(POSIXOwner);

// 将对象键映射为父目录下的单个名字，版本容器和实例使用不同的键。
std::string get_key_fname(rgw_obj_key& key, bool use_version)
{
  std::string oid;
  // 完整对象标识按需编码实例号，空实例和特殊的空版本号不单独编码。
  if (use_version) {
    oid = key.get_oid();
  } else {
    // 共享目录按索引名定位，实例号由内部文件名区分。
    oid = key.get_index_key_name();
  }
  // 先转义路径字符，避免对象名中的斜杠改变目录层次。
  std::string fname = path_encode(oid);

  // 有命名空间的内部对象另加前导点，便于扫描时过滤。
  if (!key.get_ns().empty()) {
    /* Namespaced objects are hidden */
    fname.insert(0, 1, '.');
  }

  return fname;
}

// 当前启用的实现把进程内递减计数写成十六进制，没有跨进程唯一性保证。
static inline std::string gen_rand_instance_name()
{
  // 缓冲区为实例文本另留一个结束字节。
  enum { OBJ_INSTANCE_LEN = 32 };
  // 当前分支使用静态计数器，读值与递减之间没有锁保护。
  char buf[OBJ_INSTANCE_LEN + 1];

#if 0
  gen_rand_alphanumeric_no_underscore(driver->ctx(), buf, OBJ_INSTANCE_LEN);
#else
  static uint64_t last_id = UINT64_MAX;
  snprintf(buf, OBJ_INSTANCE_LEN, "%lx", last_id);
  last_id--;
#endif

  return buf;
}

// 普通桶直接编码桶名，提供命名空间时生成隐藏目录名。
static inline std::string bucket_fname(std::string name, std::optional<std::string>& ns)
{
  std::string bname;

  // 判断的是可选值是否存在，传入空字符串也会添加前缀。
  if (ns)
    bname = "." + *ns + "_" + path_encode(name);
  else
    bname = path_encode(name);

  return bname;
}

// 查找不向属性表插入缺省值，未找到时保留调用方的输出缓冲。
static inline bool get_attr(Attrs& attrs, const char* name, bufferlist& bl)
{
  auto iter = attrs.find(name);
  if (iter == attrs.end()) {
    return false;
  }

  // 命中后把编码值交给调用方决定如何解释。
  bl = iter->second;
  return true;
}

// 将属性缺失和二进制格式错误统一报告为解码失败。
template <typename F>
static bool decode_attr(Attrs &attrs, const char *name, F &f) {
  bufferlist bl;
  // 没有原始值时直接返回，避免对空缓冲解码。
  if (!get_attr(attrs, name, bl)) {
    return false;
  }
  try {
    // 每个属性从自己的首字节开始解码。
    auto bufit = bl.cbegin();
    decode(f, bufit);
  // 截断或格式不符时由上层决定是否使用缺省值。
  } catch (buffer::error &err) {
    return false;
  }

  return true;
}

// 从磁盘名称还原对象键，先撤销路径转义再解析实例和命名空间。
static inline rgw_obj_key decode_obj_key(const char* fname)
{
  std::string dname, oname, ns; // XXX ns is unused?
  dname = path_decode(fname);
  rgw_obj_key key;
  // 此处未检查解析结果，返回值本身不能证明名称有效。
  rgw_obj_key::parse_raw_oid(dname, &key);
  return key;
}

// 字符串入口沿用目录项名称的解析规则。
static inline rgw_obj_key decode_obj_key(const std::string& fname)
{
  return decode_obj_key(fname.c_str());
}

// 所有者缺失或损坏都映射为无效属性，列举路径可另行降级。
int decode_owner(Attrs& attrs, POSIXOwner& owner)
{
  bufferlist bl;
  if (!decode_attr(attrs, RGW_POSIX_ATTR_OWNER, owner)) {
    return -EINVAL;
  }

  return 0;
}

// 将文件系统时间的秒和纳秒一起带入对象修改时间。
static inline ceph::real_time from_statx_timestamp(const struct statx_timestamp& xts)
{
  struct timespec ts{xts.tv_sec, xts.tv_nsec};
  return ceph::real_clock::from_timespec(ts);
}

// 重新打开同一目录，让每个扫描者拥有独立的读取位置。
static inline int copy_dir_fd(int old_fd)
{
  return openat(old_fd, ".", O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
}

// 从已打开的实体收集网关属性，逐项加入调用方提供的表。
static int get_x_attrs(optional_yield y, const DoutPrefixProvider* dpp, int fd,
		       Attrs& attrs, const std::string& display)
{
  char namebuf[64 * 1024]; // Max list size supported on linux
  ssize_t buflen;
  int ret;

  // 返回长度是整个名称列表占用的字节数，失败时尚未读取任何值。
  buflen = flistxattr(fd, namebuf, sizeof(namebuf));
  if (buflen < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not list attributes for " << display << ": "
      << cpp_strerror(ret) << dendl;
    return -ret;
  }

  char *keyptr = namebuf;
  // 逐个消费以空字符分隔的键，剩余字节归零即结束。
  while (buflen > 0) {
    std::string value;
    ssize_t vallen, keylen;
    char* vp;

    // 步长包含结束符，否则下一轮会停在当前键尾。
    keylen = strlen(keyptr) + 1;
    std::string key(keyptr);
    std::string::size_type prefixloc = key.find(ATTR_PREFIX);

    // 找不到网关标识时跳过整个名字，不读取其值。
    if (prefixloc == std::string::npos) {
      /* Not one of our attributes */
      buflen -= keylen;
      keyptr += keylen;
      continue;
    }

    /* Make a key that has just the attribute name */
    // 表中去掉网关标识，系统调用仍使用原始全名。
    key.erase(prefixloc, ATTR_PREFIX.length());

    // 先查询值的字节数，属性在枚举后消失也会使本次读取失败。
    vallen = fgetxattr(fd, keyptr, nullptr, 0);
    if (vallen < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not get attribute " << keyptr << " for " << display << ": " << cpp_strerror(ret) << dendl;
      return -ret;
    // 跳过零长度属性，调用方表中若已有同名值则仍保留。
    } else if (vallen == 0) {
      /* No attribute value for this name */
      buflen -= keylen;
      keyptr += keylen;
      continue;
    }

    // 按查得的长度预留空间，实际读取仍受第一次查询的长度限制。
    value.reserve(vallen + 1);
    vp = &value[0];

    // 两次调用间值可能变化，第二次失败时不重试也不清空已收集的项。
    vallen = fgetxattr(fd, keyptr, vp, vallen);
    if (vallen < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not get attribute " << keyptr << " for " << display << ": " << cpp_strerror(ret) << dendl;
      return -ret;
    }

    bufferlist bl;
    // 按实际返回长度保存二进制值，不能用字符串结束符判断长度。
    bl.append(vp, vallen);
    // 调用方表中若已有同名键，插入不会刷新原来的值。
    attrs.emplace(std::move(key), std::move(bl)); /* key and bl are r-value refs */

    // 已处理的键从剩余长度和当前位置同时扣除。
    buflen -= keylen;
    keyptr += keylen;
  }

  return 0;
}

// 用带前缀的磁盘键写单个属性，值允许包含零字节。
static int write_x_attr(const DoutPrefixProvider* dpp, optional_yield y, int fd,
			const std::string& key, bufferlist& value,
			const std::string& display)
{
  int ret;
  std::string attrname;

  attrname = ATTR_PREFIX + key;

  // 标志为零允许新增或替换，失败向上返回负错误码。
  ret = fsetxattr(fd, attrname.c_str(), value.c_str(), value.length(), 0);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not write attribute " << attrname << " for " << display << ": " << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 从指定描述符指向的实体移除一个扩展属性。
static int remove_x_attr(const DoutPrefixProvider *dpp, optional_yield y,
                         int fd, const std::string &key,
                         const std::string &display)
{
  int ret;
  std::string attrname{ATTR_PREFIX + key};

  // 键不存在也会返回错误，由调用者决定是否忽略。
  ret = fremovexattr(fd, attrname.c_str());
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not remove attribute " << attrname << " for " << display << ": " << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 从父目录下递归清理目标，禁止递归时仍允许清除上传暂存项。
static int delete_directory(int parent_fd, const char* dname, bool delete_children,
		     const DoutPrefixProvider* dpp)
{
  int ret;
  int dir_fd = -1;
  DIR *dir;
  struct dirent *entry;

  // 打开目录本身并拒绝跟随末级符号链接。
  dir_fd = openat(parent_fd, dname, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
  // 未打开目标目录时直接返回错误，尚未删除任何子项。
  if (dir_fd < 0) {
    dir_fd = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open subdir " << dname << ": "
                      << cpp_strerror(dir_fd) << dendl;
    return -dir_fd;
  }

  // 成功后目录流接管描述符，失败分支直接返回错误。
  dir = fdopendir(dir_fd);
  // 转换失败时目录流没有接管描述符，本分支也未显式关闭它。
  if (dir == NULL) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open bucket " << dname
                      << " for listing: " << cpp_strerror(ret) << dendl;
    return -ret;
  }

  errno = 0;
  // 逐项删除后才尝试移除父目录，中途出错不会恢复先前删除的项。
  while ((entry = readdir(dir)) != NULL) {
    struct statx stx;

    // 排除当前目录和上级目录，避免递归越界。
    if ((entry->d_name[0] == '.' && entry->d_name[1] == '\0') ||
        (entry->d_name[0] == '.' && entry->d_name[1] == '.' &&
         entry->d_name[2] == '\0')) {
      /* Skip . and .. */
      errno = 0;
      continue;
    }

    std::string_view d_name = entry->d_name;
    // 用名称前缀识别上传残留，这里没有校验完整上传标识。
    bool is_mp = d_name.starts_with("." + mp_ns);
    // 不允许清空子项时，遇到普通条目立即报告目录非空。
    if (!is_mp && !delete_children) {
      // 此处提前返回，未经过循环末尾的目录流关闭步骤。
      return -ENOTEMPTY;
    }

    // 查询链接本身的类型，指向目录的链接仍按文件名解除。
    ret = statx(dir_fd, entry->d_name, AT_SYMLINK_NOFOLLOW, STATX_ALL, &stx);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not stat object " << entry->d_name
                        << ": " << cpp_strerror(ret) << dendl;
      return -ret;
    }

    // 子目录必须先清空，递归失败就停止本层删除。
    if (S_ISDIR(stx.stx_mode)) {
      /* Recurse */
      ret = delete_directory(dir_fd, entry->d_name, true, dpp);
      if (ret < 0) {
        return ret;
      }

      continue;
    }

    /* Otherwise, unlink */
    // 非目录只解除当前名字，无需打开对象正文。
    ret = unlinkat(dir_fd, entry->d_name, 0);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not remove file " << entry->d_name
                        << ": " << cpp_strerror(ret) << dendl;
      return -ret;
    }
  }
  // 正常遍历结束后关闭目录流及其持有的描述符。
  closedir(dir);

  // 最后按父目录和原名删除空目录，新出现的子项可能使操作失败。
  ret = unlinkat(parent_fd, dname, AT_REMOVEDIR);
  if (ret < 0) {
    ret = errno;
    // 最终目录已被并发移除时也满足删除目标。
    if (errno != ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove bucket " << dname << ": "
	<< cpp_strerror(ret) << dendl;
      return -ret;
    }
  }

  return 0;
}

// 按父目录和文件名缓存一次不跟随链接的状态查询。
int FSEnt::stat(const DoutPrefixProvider* dpp, bool force)
{
  // 强制查询先撤销旧结果，失败后下次仍可重新查询。
  if (force) {
    stat_done = false;
  }

  // 已有成功快照时直接复用，外部改名不会自动刷新该快照。
  if (stat_done) {
    return 0;
  }

  // 同时取得类型、大小和时间，供派生实体进一步校验。
  int ret = statx(parent->get_fd(), fname.c_str(), AT_SYMLINK_NOFOLLOW,
		  STATX_ALL, &stx);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not stat " << get_name() << ": "
                  << cpp_strerror(ret) << dendl;
    // 查询失败清除存在标记，具体原因仍由负错误码区分。
    exist = false;
    return -ret;
  }

  // 只有成功取得状态才允许后续跳过系统调用。
  exist = true;
  stat_done = true;
  return 0;
}

// 把实体类型和请求属性逐项写入同一描述符。
int FSEnt::write_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs, Attrs* extra_attrs)
{
  // 已打开的临时文件会复用原描述符，属性随正文一起发布。
  int ret = open(dpp);
  if (ret < 0) {
    return ret;
  }

  /* Set the type */
  bufferlist type_bl;
  // 以实际实体类型覆盖调用方表中的类型，供下次按目录项还原。
  ObjectType type{get_type()};
  type.encode(type_bl);
  attrs[RGW_POSIX_ATTR_OBJECT_TYPE] = type_bl;

  // 有额外属性时先写它们，首个失败阻止后续普通属性写入。
  if (extra_attrs) {
    for (auto &it : *extra_attrs) {
      ret = write_x_attr(dpp, y, fd, it.first, it.second, get_name());
      if (ret < 0) {
        return ret;
      }
    }
  }

  // 普通表后写，同名键会覆盖额外属性，失败不撤销已写项。
  for (auto& it : attrs) {
    ret = write_x_attr(dpp, y, fd, it.first, it.second, get_name());
    // 后续属性失败时前面成功写入的扩展属性仍然存在。
    if (ret < 0) {
      return ret;
    }
  }

  return 0;
}

// 先确保实体可以打开，再从其描述符读取属性集合。
int FSEnt::read_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs)
{
  int ret = open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 将当前实体的描述符交给属性枚举函数，名称仅用于错误定位。
  return get_x_attrs(y, dpp, get_fd(), attrs, get_name());
}

// 把一个文件系统实体投影为列举条目，交给调用者提供的回调。
int FSEnt::fill_cache(const DoutPrefixProvider *dpp, optional_yield y, fill_cache_cb_t& cb, uint32_t flags)
{
  rgw_bucket_dir_entry bde{};

  // 从文件名还原逻辑键，分段目录内的条目另归上传命名空间。
  rgw_obj_key key = decode_obj_key(get_name());
  if (parent->get_type() == ObjectType::MULTIPART) {
    key.ns = mp_ns;
  }
  // 转成索引键后填入固定版本字段，此处未查询存储池版本。
  key.get_index_key(&bde.key);
  bde.ver.pool = 1;
  bde.ver.epoch = 1;

  // 父目录类型决定条目是否需要版本可见性标记。
  switch (parent->get_type().type) {
    case ObjectType::VERSIONED:
      // 版本记录存在和它是否为当前版本是两个独立条件。
      bde.flags = rgw_bucket_dir_entry::FLAG_VER;
      bde.exists = true;
      // 仅将上层选中的实例标为当前版本。
      if (flags & FSEnt::FLAG_CURRENT) {
	  bde.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
      }
      // 删除标记也可作为版本列出，普通列举再按可见性筛选。
      if (flags & FSEnt::FLAG_DELETE_MARKER) {
        bde.flags |= rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
      }
      break;
    // 普通桶和分段目录下的实体无需加版本标志。
    case ObjectType::MULTIPART:
    case ObjectType::DIRECTORY:
      bde.exists = true;
      break;
    // 其他实体不能作为这里的父容器。
    case ObjectType::UNKNOWN:
    case ObjectType::FILE:
    case ObjectType::SYMLINK:
      return -EINVAL;
  }

  Attrs attrs;
  // 先打开实体，失败时不向回调提交不完整条目。
  int ret = open(dpp);
  if (ret < 0)
    return ret;

  // 扩展属性读取失败直接返回，与单独缺少所有者的处理不同。
  ret = get_x_attrs(y, dpp, get_fd(), attrs, get_name());
  if (ret < 0)
    return ret;

  POSIXOwner o;
  // 所有者无法解码时仍允许列举，用占位名填充两个展示字段。
  ret = decode_owner(attrs, o);
  if (ret < 0) {
    bde.meta.owner = "unknown";
    bde.meta.owner_display_name = "unknown";
  } else {
    // 正常路径使用保存的用户标识和显示名。
    bde.meta.owner = o.user.to_str();
    bde.meta.owner_display_name = o.display_name;
  }
  // 主对象的大小和计费大小都取状态快照中的字节数。
  bde.meta.category = RGWObjCategory::Main;
  bde.meta.size = stx.stx_size;
  bde.meta.accounted_size = stx.stx_size;
  // 修改时间来自文件系统，存储类别和可追加标志在此固定填写。
  bde.meta.mtime = from_statx_timestamp(stx.stx_mtime);
  bde.meta.storage_class = RGW_STORAGE_CLASS_STANDARD;
  bde.meta.appendable = true;
  bufferlist etag_bl;
  // 仅复制已有的校验标签，扫描时不为缺失标签重读正文。
  if (rgw::sal::get_attr(attrs, RGW_ATTR_ETAG, etag_bl)) {
    bde.meta.etag = etag_bl.to_str();
  }

  // 返回回调的处理结果，是否写入列举缓存由回调决定。
  return cb(dpp, bde);
}

// 按写入方式创建匿名文件或打开具名文件，成功后由实体持有描述符。
int File::create(const DoutPrefixProvider *dpp, bool* existed, bool temp_file)
{
  int flags, ret;
  std::string path;
  // 匿名文件建在父目录所在文件系统，此时最终对象名仍未改变。
  if(temp_file) {
    flags = O_TMPFILE | O_RDWR;
    path = ".";
  } else {
    // 具名创建未要求独占或截断，已有文件可被再次打开。
    flags = O_CREAT | O_RDWR;
    path = get_name();
  }

  // 相对父目录打开并拒绝跟随末级链接，创建权限仅授予所有者。
  ret = openat(parent->get_fd(), path.c_str(), flags | O_NOFOLLOW, S_IRWXU);
  if (ret < 0) {
    ret = errno;
    // 此分支把名称冲突当成功返回，没有设置描述符或回填存在标志。
    if (ret == EEXIST) {
      return 0;
    }
    ldpp_dout(dpp, 0) << "ERROR: could not open object " << get_name() << ": "
                      << cpp_strerror(ret) << dendl;
    return -ret;
    }

  // 保留打开结果，后续数据和属性操作都依赖它。
  fd = ret;

  // 此实现没有通过可选参数报告文件原先是否存在。
  return 0;
}

// 按需打开具名文件，优先复用已有的读写描述符。
int File::open(const DoutPrefixProvider* dpp)
{
  // 匿名文件尚无最终名字时也能通过此分支继续写入。
  if (fd >= 0) {
    return 0;
  }

  // 首次打开需要读写权限，即使调用方只准备读取属性。
  int ret = openat(parent->get_fd(), fname.c_str(), O_RDWR, S_IRWXU);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open object " << get_name() << ": "
                      << cpp_strerror(ret) << dendl;
    return -ret;
    }

  fd = ret;

  return 0;
}

// 关闭前同步文件，调用方还需决定是否检查同步结果。
int File::close()
{
  // 未打开或已经成功关闭时无需再次同步。
  if (fd < 0) {
    return 0;
  }

  // 同步失败直接返回系统调用结果，本次不会继续关闭。
  int ret = ::fsync(fd);
  if(ret < 0) {
    return ret;
  }

  // 仅在关闭成功后把本地描述符重置为无效值。
  ret = ::close(fd);
  if(ret < 0) {
    return ret;
  }
  fd = -1;

  return 0;
}


// 复用基础状态查询并验证名字确实指向普通文件。
int File::stat(const DoutPrefixProvider* dpp, bool force)
{
  int ret = FSEnt::stat(dpp, force);
  if (ret < 0) {
    return ret;
  }

  // 拒绝把目录或符号链接当成普通正文。
  if (!S_ISREG(stx.stx_mode)) {
    /* Not a file */
    ldpp_dout(dpp, 0) << "ERROR: " << get_name() << " is not a file" << dendl;
    return -EINVAL;
  }

  return 0;
}

// 从绝对字节偏移同步写入整块缓冲，成功只表示本轮数据已写完。
int File::write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp,
		       optional_yield y)
{
  // 剩余字节数和缓冲指针随每次实际写入量一起推进。
  int64_t left = bl.length();
  char* curp = bl.c_str();
  ssize_t ret;

  // 先将模式收紧到所有者可读写，失败时尚未写入本块。
  ret = fchmod(fd, S_IRUSR|S_IWUSR);
  if(ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not change permissions on object " << get_name() << ": "
                  << cpp_strerror(ret) << dendl;
    return ret;
  }


  // 定位与写入分成两次调用，共用描述符的其他操作可能改变偏移。
  ret = lseek(fd, ofs, SEEK_SET);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not seek object " << get_name() << " to "
      << ofs << " :" << cpp_strerror(ret) << dendl;
    return -ret;
  }

  // 短写后继续补齐，末尾空块也要先经过 fchmod 和 lseek。
  while (left > 0) {
    ret = ::write(fd, curp, left);
    // 中途失败返回负错误码，先前写入的字节仍留在文件中。
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not write object " << get_name() << ": "
	<< cpp_strerror(ret) << dendl;
      return -ret;
    }

    // 按实际写入量跳过已消费的缓冲前缀。
    curp += ret;
    left -= ret;
  }

  return 0;
}

// 从指定字节位置读一块，返回实际长度或负错误码。
int File::read(int64_t ofs, int64_t left, bufferlist& bl,
		      const DoutPrefixProvider* dpp, optional_yield y)
{
  // 同时受请求剩余长度和单次读取上限约束。
  int64_t len = std::min(left, READ_SIZE);
  ssize_t ret;

  // 定位失败时不能从原有文件位置继续读。
  ret = lseek(fd, ofs, SEEK_SET);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not seek object " << get_name() << " to "
                      << ofs << " :" << cpp_strerror(ret) << dendl;
    return -ret;
    }

    char read_buf[READ_SIZE];
    // 单次读取允许短读，零表示本次没有更多数据。
    ret = ::read(fd, read_buf, len);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not read object " << get_name() << ": "
	<< cpp_strerror(ret) << dendl;
      return -ret;
    }

    // 只追加实际读到的字节，不覆盖调用者已有缓冲。
    bl.append(read_buf, ret);

    return ret;
}

// 在目标目录重建文件并复制正文，属性由更上层另行处理。
int File::copy(const DoutPrefixProvider *dpp, optional_yield y,
                      Directory* dst_dir, const std::string& dst_name)
{
  // 源和目标的复制偏移都从文件开头算起。
  off64_t scount = 0, dcount = 0;

  // 先确认源文件类型并取得待复制的字节数。
  int ret = stat(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not stat source file " << get_name()
                      << dendl;
    return ret;
  }

  // 删除目标之前先持有源文件描述符。
  ret = open(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not open source file " << get_name()
                      << dendl;
    return ret;
  }

  // Delete the target
  {
    std::unique_ptr<FSEnt> del;
    // 找到旧目标才递归移除，查找返回负值时仍会尝试创建。
    ret = dst_dir->get_ent(dpp, y, dst_name, std::string(), del);
    if (ret >= 0) {
      // 删除失败就停止，删除成功后再出错也不会恢复旧目标。
      ret = del->remove(dpp, y, /*delete_children=*/true, nullptr);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: could not remove dest " << dst_name
                          << dendl;
        return ret;
      }
    }
  }

  // 克隆文件包装并改绑目标父目录和名字。
  std::unique_ptr<File> dest = clone();
  dest->parent = dst_dir;
  dest->fname = dst_name;

  // 目标直接按具名文件创建，复制结束前名字就可能可见。
  ret = dest->create(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not create dest file "
                      << dest->get_name() << dendl;
    return ret;
  }
  // 确认目标描述符可用后才发起内核复制。
  ret = dest->open(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not open dest file "
                      << dest->get_name() << dendl;
    return ret;
  }

  // 这里只发起一次范围复制，非负短复制也会走成功返回。
  ret = copy_file_range(fd, &scount, dest->get_fd(), &dcount, get_size(), 0);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not copy object " << dest->get_name()
                      << ": " << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 解除普通文件名，允许重复删除已不存在的对象。
int File::remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result)
{
  // 本地存在标志为假时跳过系统调用。
  if (!exists()) {
    return 0;
  }

  // 以父目录为基准删除，已打开的描述符仍可引用原文件。
  int ret = unlinkat(parent->get_fd(), fname.c_str(), 0);
  if (ret < 0) {
    ret = errno;
    // 并发删除导致的名称缺失也视为成功。
    if (errno != ENOENT) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove object " << get_name()
                        << ": " << cpp_strerror(ret) << dendl;
      return -ret;
    }
  }

  return 0;
}

// 将匿名文件先挂到临时名，再在同一目录内切换到最终名。
int File::link_temp_file(const DoutPrefixProvider *dpp, optional_yield y, std::string temp_fname)
{
  // 没有有效描述符时直接返回成功，此分支不会建立任何名字。
  if (fd < 0) {
    return 0;
  }

  char temp_file_path[PATH_MAX];
  // Only works on Linux - Non-portable
  // 借助进程描述符路径取得匿名文件的链接来源。
  snprintf(temp_file_path, PATH_MAX,  "/proc/self/fd/%d", fd);

  // 跟随描述符链接给同一文件增加临时硬链接，失败时尚未替换目标。
  int ret = linkat(AT_FDCWD, temp_file_path, parent->get_fd(), temp_fname.c_str(), AT_SYMLINK_FOLLOW);
  if(ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: linkat for temp file could not finish: "
	<< cpp_strerror(ret) << dendl;
    return -ret;
  }

  // 改名成功才切换最终目录项，列举缓存仍需上层另行更新。
  ret = renameat(parent->get_fd(), temp_fname.c_str(), parent->get_fd(), get_name().c_str());
  // 改名失败时这里不清理临时硬链接，关闭描述符也不会删除它。
  if(ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: renameat for object could not finish: "
	<< cpp_strerror(ret) << dendl;
    return -ret;
  }

  /* note that open() and stat() return already sign-reversed result codes */
  // 复用仍打开的文件描述符，以下检查失败也不会回滚改名。
  ret = open(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "ERROR: POSIXAtomicWriter failed opening file" << dendl;
    return ret;
  }

  // 按最终名称查询状态，若旧快照仍有效则可能直接复用旧大小。
  ret = stat(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "ERROR: POSIXAtomicWriter failed closing file" << dendl;
    return ret;
  }

  return 0;
}

// 探测目标名字本身是否可查，任意查询错误都会被当作未找到。
bool Directory::file_exists(std::string& name)
{
  struct statx nstx;
  int ret = statx(fd, name.c_str(), AT_SYMLINK_NOFOLLOW, STATX_ALL, &nstx);

  return (ret >= 0);
}

// 普通目录只支持具名创建，可选输出用于报告同名冲突。
int Directory::create(const DoutPrefixProvider* dpp, bool* existed, bool temp_file)
{
  // 匿名文件方式无法直接用于普通目录。
  if (temp_file) {
    ldpp_dout(dpp, 0) << "ERROR: cannot create directory with temp_file " << get_name() << dendl;
    return -EINVAL;
  }

  // 在父目录下创建仅所有者可访问的目录。
  int ret = mkdirat(parent->get_fd(), fname.c_str(), S_IRWXU);
  if (ret < 0) {
    ret = errno;
    // 除同名冲突外都返回创建错误，目录类型留待打开时确认。
    if (ret != EEXIST) {
      if (dpp)
	ldpp_dout(dpp, 0) << "ERROR: could not create bucket " << get_name() << ": "
	  << cpp_strerror(ret) << dendl;
      return -ret;
    // 只有调用方提供输出地址时才标记已存在。
    } else if (existed != nullptr) {
      *existed = true;
    }
  }

  return 0;
}

// 打开目录供后续相对路径操作使用。
int Directory::open(const DoutPrefixProvider* dpp)
{
  // 已持有描述符就不重复打开。
  if (fd >= 0) {
    return 0;
  }

  // 无父实体时从当前工作目录解析相对路径，否则从父目录开始。
  int pfd{AT_FDCWD};
  if (parent)
    pfd = parent->get_fd();

  // 要求目标本身是目录，不跟随末级链接。
  int ret = openat(pfd, fname.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open dir " << get_name() << ": "
                  << cpp_strerror(ret) << dendl;
    return -ret;
  }

  fd = ret;

  return 0;
}

// 释放目录描述符，重复关闭按成功处理。
int Directory::close()
{
  if (fd < 0) {
    return 0;
  }

  // 即使系统关闭出错也清除本地记录。
  ::close(fd);
  fd = -1;

  return 0;
}

// 在基础状态查询成功后校验目录类型。
int Directory::stat(const DoutPrefixProvider* dpp, bool force)
{
  int ret = FSEnt::stat(dpp, force);
  if (ret < 0) {
    return ret;
  }

  // 同名非目录不能用作子项的路径基准。
  if (!S_ISDIR(stx.stx_mode)) {
    /* Not a directory */
    ldpp_dout(dpp, 0) << "ERROR: " << get_name() << " is not a directory" << dendl;
    return -EINVAL;
  }

  return 0;
}

// 将是否允许清空子项的选择传递给递归删除入口。
int Directory::remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result)
{
  return delete_directory(parent->get_fd(), fname.c_str(), delete_children, dpp);
}

// 普通目录不承载可按字节写入的正文。
int Directory::write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp,
		     optional_yield y)
{
  return -EINVAL;
}

// 普通目录没有对象字节流，分段和版本目录另行实现读取。
int Directory::read(int64_t ofs, int64_t left, bufferlist &bl,
                    const DoutPrefixProvider *dpp, optional_yield y)
{
  return -EINVAL;
}

// 普通目录不能通过临时文件链接发布。
int Directory::link_temp_file(const DoutPrefixProvider *dpp, optional_yield y,
                              std::string temp_fname)
{
  return -EINVAL;
}

// 从头扫描目录并同步调用回调，负返回值可提前结束遍历。
template <typename F>
int Directory::for_each(const DoutPrefixProvider* dpp, const F& func)
{
  DIR* dir;
  struct dirent* entry;
  int ret;

  // 确保目录已打开，失败时没有可供回调访问的子项。
  ret = open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 目录流直接使用本实体的描述符，关闭流也会关闭它。
  dir = fdopendir(fd);
  // 转换失败时描述符仍保存在目录对象中。
  if (dir == NULL) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open dir " << get_name() << " for listing: "
      << cpp_strerror(ret) << dendl;
    return -ret;
  }

  // 每次从首项开始，分页过滤由回调负责。
  rewinddir(dir);

  ret = 0;
  // 逐项传递目录流提供的名称，回调若需跨轮保存应复制字符串。
  while ((entry = readdir(dir)) != NULL) {
    std::string_view vname(entry->d_name);

    // 此层只排除两个导航项，隐藏对象是否参与由调用方决定。
    if (vname == "." || vname == "..")
      continue;

    // 非负值继续扫描，负值保留给循环后的终止判断。
    int r = func(entry->d_name);
    if (r < 0) {
      ret = r;
      break;
    }
  }

  // 把回调约定的到达上限转换为成功，其他负值继续上报。
  if (ret == -EAGAIN) {
    /* Limit reached */
    ret = 0;
  }

  // 无论正常结束还是回调中止都释放目录流。
  closedir(dir);
  // closedir() closes the fd, so we need to invalidate it
  fd = -1;
  // closedir() closes fd, but succeeding calls might assume that fd is still valid.
  // so let's reopen it.
  // 尝试恢复目录描述符，返回值仍是遍历结果。
  open(dpp);
  return ret;
}

// 将暂存目录移到目标名，已存在的旧目标在交换后单独清理。
int Directory::rename(const DoutPrefixProvider* dpp, optional_yield y, Directory* dst_dir, std::string dst_name)
{
  int flags = 0;
  int ret;
  // 先保留原名和原父目录，交换后要从旧位置寻找被替换项。
  std::string src_name = fname;
  int parent_fd = parent->get_fd();

  // 目标存在时请求交换两个名字，否则直接移动。
  if (dst_dir->file_exists(dst_name)) {
    flags = RENAME_EXCHANGE;
  }
  // swap
  // 目录项切换发生在这一次系统调用，失败时尚未改动本地路径。
  ret = renameat2(parent_fd, src_name.c_str(), dst_dir->get_fd(), dst_name.c_str(), flags);
  if(ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: renameat2 for shadow object could not finish: "
	<< cpp_strerror(ret) << dendl;
    return -ret;
  }

  /* Parent of this dir is now dest dir */
  // 改名成功后立即改绑实体，即使下面清理失败也保持新位置。
  parent = dst_dir;
  /* Name has changed */
  fname = dst_name;

  // Delete old one (could be file or directory)
  struct statx stx;
  // 从旧路径查询交换出来的实体，不跟随链接。
  ret = statx(parent_fd, src_name.c_str(), AT_SYMLINK_NOFOLLOW,
		  STATX_ALL, &stx);
  if (ret < 0) {
    ret = errno;
    // 原路径已空说明没有旧实体需要清理。
    if (ret == ENOENT) {
      return 0;
    }
    ldpp_dout(dpp, 0) << "ERROR: could not stat object " << get_name() << ": "
                  << cpp_strerror(ret) << dendl;
    return -ret;
  }

  // 旧文件解除名字，旧目录则递归清空。
  if (S_ISREG(stx.stx_mode)) {
    ret = unlinkat(parent_fd, src_name.c_str(), 0);
  } else if (S_ISDIR(stx.stx_mode)) {
    ret = delete_directory(parent_fd, src_name.c_str(), true, dpp);
  }
  // 清理出错时新目标已经可见，此处不会交换回去。
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not remove old file " << get_name()
                      << ": " << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 重建目标目录并逐个复制非隐藏子项，途中失败可留下部分副本。
int Directory::copy(const DoutPrefixProvider *dpp, optional_yield y,
                      Directory* dst_dir, const std::string& dst_name)
{
  int ret;

  // Delete the target
  {
    std::unique_ptr<FSEnt> del;
    // 先识别同名目标的实际类型，找到后按其删除语义清理。
    ret = dst_dir->get_ent(dpp, y, dst_name, std::string(), del);
    if (ret >= 0) {
      // 移除旧目标失败时不再创建新目录。
      ret = del->remove(dpp, y, /*delete_children=*/true, nullptr);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: could not remove dest " << dst_name
                          << dendl;
        return ret;
      }
    }
  }

  // 尝试打开目标父目录，随后按源目录子类型克隆并改绑位置。
  ret = dst_dir->open(dpp);
  std::unique_ptr<Directory> dest = clone_dir();
  dest->parent = dst_dir;
  dest->fname = dst_name;

  // 先建立容器，后续属性和子项都写到这个新目录。
  ret = dest->create(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not create dest " << dest->get_name() << dendl;
    return ret;
  }

  Attrs attrs;
  // 读取源目录属性，失败时目标目录已经创建。
  ret = read_attrs(dpp, y, attrs);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not read attrs from " << get_name() << dendl;
    return ret;
  }
  // 先写目录元数据，避免属性写入失败后仍继续复制子项。
  ret = dest->write_attrs(dpp, y, attrs, nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not write attrs to " << dest->get_name() << dendl;
    return ret;
  }

  // 每次只持有当前子项包装，回调错误会中断后续复制。
  ret = for_each(dpp, [this, &dest, &dpp, &y](const char* name) {
    std::unique_ptr<FSEnt> sobj;

    // 不把点号开头的内部暂存项复制到目标。
    if (name[0] == '.') {
      /* Skip dotfiles */
      return 0;
    }

    // 根据实际类型分派，嵌套目录可以继续递归复制。
    int r = this->get_ent(dpp, y, name, std::string(), sobj);
    if (r < 0)
      return r;
    return sobj->copy(dpp, y, dest.get(), name);
  });

  return ret;
}

// 根据目录项模式和私有类型属性构造对应实体，成功才交出所有权。
int Directory::get_ent(const DoutPrefixProvider *dpp, optional_yield y, const std::string &name, const std::string& instance, std::unique_ptr<FSEnt>& ent)
{
  struct statx nstx;
  std::unique_ptr<FSEnt> nent;

  // 子项名称相对于当前目录解析，必须先取得父描述符。
  int ret = open(dpp);
  if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not open directory " << name << dendl;
      return ret;
  }

  // 保留链接自身的模式，避免把当前版本链接误识别为实例文件。
  ret = statx(get_fd(), name.c_str(),
                  AT_SYMLINK_NOFOLLOW, STATX_ALL, &nstx);
  if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not stat object " << name << " in dir "
                        << get_name() << " : " << cpp_strerror(ret) << dendl;
      return -ret;
  }
  // 普通文件直接带着已取得的状态快照构造。
  if (S_ISREG(nstx.stx_mode)) {
    nent = std::make_unique<File>(name, this, nstx, ctx);
  } else if (S_ISDIR(nstx.stx_mode)) {
    // 目录的缺省解释为分段对象，读到类型属性后再细分。
    ObjectType type{ObjectType::MULTIPART};
    int tmpfd;
    Attrs attrs;

    // 单独打开子目录读取类型，临时描述符不交给新实体。
    tmpfd = openat(get_fd(), name.c_str(), O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
    // 仅正描述符进入属性读取路径，读取失败仍沿用初始类型。
    if (tmpfd > 0) {
      ret = get_x_attrs(y, dpp, tmpfd, attrs, name);
      if (ret >= 0) {
        // 类型键缺失时解码函数不会改动缺省值。
        decode_attr(attrs, RGW_POSIX_ATTR_OBJECT_TYPE, type);
      }
    }
    // 结束探测后释放临时描述符，实体按需重新打开。
    ::close(tmpfd);
    switch (type.type) {
    // 版本目录保留请求指定的实例号，供打开时定位内部文件。
    case ObjectType::VERSIONED:
      nent = std::make_unique<VersionedDirectory>(name, this, instance, nstx, ctx);
      break;
    // 分段目录后续按分段名汇总大小并定位读取偏移。
    case ObjectType::MULTIPART:
      nent = std::make_unique<MPDirectory>(name, this, nstx, ctx);
      break;
    // 普通目录保留逐项遍历语义。
    case ObjectType::DIRECTORY:
      nent = std::make_unique<Directory>(name, this, nstx, ctx);
      break;
    // 目录上出现不支持的类型时拒绝构造实体。
    default:
      ldpp_dout(dpp, 0) << "ERROR: invalid type " << type << dendl;
      return -EINVAL;
    }
  // 链接目标留到链接状态查询时再解析。
  } else if (S_ISLNK(nstx.stx_mode)) {
    nent = std::make_unique<Symlink>(name, this, nstx, ctx);
  } else {
    // 设备等其他文件类型不能作为对象使用。
    return -EINVAL;
  }

  // 交换后调用方持有新实体，旧包装随局部指针释放。
  ent.swap(nent);
  return 0;
}

// 桶目录扫描按实体类型展开列举条目。
int Directory::fill_cache(const DoutPrefixProvider *dpp, optional_yield y,
                          fill_cache_cb_t &cb, uint32_t flags)
{
  // 回调同步借用本次遍历的目录及列举接收器。
  int ret = for_each(dpp, [this, &cb, &dpp, &y](const char *name) {
    std::unique_ptr<FSEnt> ent;

    // 隐藏上传目录和临时名不进入普通扫描结果。
    if (name[0] == '.') {
      /* Skip dotfiles */
      return 0;
    }

    // 这里不指定版本，版本目录会自行遍历实例。
    int ret = get_ent(dpp, y, name, std::string(), ent);
    if (ret < 0)
      return ret;

    // 尝试补齐大小等派生状态，此处未单独检查查询结果。
    ent->stat(dpp); // Stat the object to get the type

    // 由子实体生成条目，填充失败会终止整个目录扫描。
    ret = ent->fill_cache(dpp, y, cb, FSEnt::FLAG_NONE);
    if (ret < 0)
      return ret;
    return 0;
  });

  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not list directory " << get_name() << ": "
      << cpp_strerror(ret) << dendl;
    return ret;
  }

  return 0;
}

// 用目标实体在同一目录内的名字创建相对符号链接。
int Symlink::create(const DoutPrefixProvider* dpp, bool* existed, bool temp_file)
{
  // 符号链接必须直接具名，不能按匿名文件创建。
  if (temp_file) {
    ldpp_dout(dpp, 0) << "ERROR: cannot create symlink with temp_file " << get_name() << dendl;
    return -EINVAL;
  }

  // 这里只新建链接，不替换已有名字。
  int ret = symlinkat(target->get_name().c_str(), parent->get_fd(), fname.c_str());
  if (ret < 0) {
    ret = errno;
    // 即使已回填冲突标志，仍将名称冲突作为错误返回。
    if (ret == EEXIST && existed != nullptr) {
      *existed = true;
    }
    ldpp_dout(dpp, 0) << "ERROR: could not create bucket " << get_name() << ": "
                      << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 按显式目标名或现存链接内容建立目标包装。
int Symlink::fill_target(const DoutPrefixProvider *dpp, Directory* parent, std::string sname, std::string tname, std::unique_ptr<FSEnt>& ent, CephContext* _ctx)
{
  int ret;

  // 创建链接前已有目标名时无需读取链接。
  if (!tname.empty()) {
      ret = parent->get_ent(dpp, null_yield, tname, std::string(), ent);
      // 查找失败仍保留文件包装，允许表达尚不存在的目标。
      if (ret < 0) {
	ent = std::make_unique<File>(tname, parent, _ctx);
      }
      return 0;
  }

  char link[PATH_MAX];
  // 预先清零缓冲，因为读取链接内容不会自动补结束符。
  memset(link, 0, sizeof(link));
  // 未指定目标时读取链接文本，读取失败直接上报。
  ret = readlinkat(parent->get_fd(), sname.c_str(), link, sizeof(link));
  if (ret < 0) {
    ret = errno;
    return -ret;
  }
  // 相对链接所在目录解析目标，失败时仍可保留目标名。
  ret = parent->get_ent(dpp, null_yield, link, std::string(), ent);
  if (ret < 0) {
    ent = std::make_unique<File>(link, parent, _ctx);
  }
  return 0;
}

// 分别查询链接本身和目标，保留链接身份并尝试取得正文大小。
int Symlink::stat(const DoutPrefixProvider* dpp, bool force)
{
  int ret = FSEnt::stat(dpp, force);
  if (ret < 0) {
    return ret;
  }

  // 基础查询不跟随链接，因而可在此校验真实模式。
  if (!S_ISLNK(stx.stx_mode)) {
    /* Not a symlink */
    ldpp_dout(dpp, 0) << "ERROR: " << get_name() << " is not a symlink" << dendl;
    return -EINVAL;
  }

  struct statx sstx;
  // 第二次查询跟随链接，成功才用目标长度替换链接文本长度。
  ret = statx(parent->get_fd(), fname.c_str(), 0, STATX_BASIC_STATS, &sstx);
  if (ret >= 0) {
    stx.stx_size = sstx.stx_size;
  }

  // 链接存在不代表目标存在，仍需解析目标名。
  exist = true;
  return fill_target(dpp, parent, get_name(), std::string(), target, ctx);
}

// 优先读取目标实体的属性，未解析目标时沿用基础读取路径。
int Symlink::read_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs)
{
  if (target)
    return target->read_attrs(dpp, y, attrs);

  return FSEnt::read_attrs(dpp, y, attrs);
}

// 复制当前版本链接时保留实例号，并改用目标对象的基本名。
int Symlink::copy(const DoutPrefixProvider *dpp, optional_yield y,
                      Directory* dst_dir, const std::string& dst_name)
{
  // 先解析源链接，否则无法取得它指向的版本。
  int ret = stat(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not stat source file " << get_name()
                      << dendl;
    return ret;
  }
  // 分别解码源目标和新链接名，仅把源实例号带入新键。
  rgw_obj_key skey = decode_obj_key(target->get_name());
  rgw_obj_key dkey = decode_obj_key(dst_name);
  dkey.instance = skey.instance;
  std::string tgtname = get_key_fname(dkey, /*use_version=*/true);

  // 创建结果没有传给调用方，返回成功不能证明新链接已建立。
  ret = symlinkat(tgtname.c_str(), dst_dir->get_fd(), dst_name.c_str());

  return 0;
}

// 分段对象用具名目录暂存，临时模式另选隐藏随机名。
int MPDirectory::create(const DoutPrefixProvider* dpp, bool* existed, bool temp_file)
{
  std::string path;

  // 记住临时路径以便发布时把整个目录改名。
  if(temp_file) {
    tmpname = path = "._tmpname_" +
           std::to_string(ceph::util::generate_random_number<uint64_t>());
  } else {
    // 非临时创建直接使用实体的目标名字。
    path = get_name();
  }

  // 建立分段容器，遇到同名时允许调用者通过输出参数识别。
  int ret = mkdirat(parent->get_fd(), path.c_str(), S_IRWXU);
  if (ret < 0) {
    ret = errno;
    // 其他错误会阻止后续打开和写入分段。
    if (ret != EEXIST) {
      if (dpp)
	ldpp_dout(dpp, 0) << "ERROR: could not create bucket " << get_name() << ": "
	  << cpp_strerror(ret) << dendl;
      return -ret;
    } else if (existed != nullptr) {
      *existed = true;
    }
  }

  return 0;
}

// 将整个对象的字节偏移换算成某个分段内的偏移。
int MPDirectory::read(int64_t ofs, int64_t left, bufferlist &bl,
                    const DoutPrefixProvider *dpp, optional_yield y)
{
  std::string pname;
  // 按分段文件名的有序映射依次扣除前面各段的长度。
  for (auto part : parts) {
    // 偏移恰好等于段长时应进入下一段。
    if (ofs < part.second) {
      pname = part.first;
      break;
    }

    ofs -= part.second;
  }

  // 全部扣完仍未命中就按文件末尾返回。
  if (pname.empty()) {
    // ofs is past the end
    return 0;
  }

  // 连续读取同一分段时复用文件，跨段时释放上一个包装。
  if (!cur_read_part || cur_read_part->get_name() != pname) {
    cur_read_part = std::make_unique<File>(pname, this, ctx);
  }
  // 分段无法打开时把错误返回给范围读取循环。
  int ret = cur_read_part->open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 每次只读一个分段，跨界剩余字节由上层下一轮继续。
  return cur_read_part->read(ofs, left, bl, dpp, y);
}

// 将先前创建的隐藏目录发布到保存的最终名字。
int MPDirectory::link_temp_file(const DoutPrefixProvider *dpp, optional_yield y,
                                std::string temp_fname)
{
  // 没有临时目录名时无需移动。
  if (tmpname.empty()) {
    return 0;
  }

  /* Temporarily change name to tmpname, so we can reuse rename() */
  // 先把实体名切到源路径，原名作为改名目标。
  std::string savename = fname;
  fname = tmpname;
  // 调用改名前已清空临时名，失败后不能靠同一字段直接重试。
  tmpname.clear();

  return rename(dpp, y, parent, savename);
}

// 删除一个分段对象必须连同目录中的各段一起删除。
int MPDirectory::remove(const DoutPrefixProvider* dpp, optional_yield y, bool delete_children, DeleteResult* result)
{
  return Directory::remove(dpp, y, /*delete_children=*/true, result);
}

// 扫描分段文件得到逻辑总长度，并为后续定位记录各段字节数。
int MPDirectory::stat(const DoutPrefixProvider* dpp, bool force)
{
  // 先确认承载对象的路径确实是目录。
  int ret = Directory::stat(dpp, force);
  if (ret < 0) {
    return ret;
  }

  uint64_t total_size{0};
  // 总长从零重算，但未清空定位用的 parts，已删除的段可能仍在表中。
  for_each(dpp, [this, &total_size, &dpp](const char *name) {
    int ret;
    struct statx stx;
    std::string sname = name;

    // 只按分段名前缀筛选，其他上传元数据不计入正文。
    if (sname.rfind(MP_OBJ_PART_PFX, 0) != 0) {
      /* Skip non-parts */
      return 0;
    }

    // 单项查询失败会中断回调遍历，先前累计量仍保留。
    ret = statx(fd, name, AT_SYMLINK_NOFOLLOW, STATX_ALL, &stx);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not stat object " << name << ": "
                        << cpp_strerror(ret) << dendl;
      return -ret;
    }

    // 即使名称匹配，也不把目录和链接计作正文分段。
    if (!S_ISREG(stx.stx_mode)) {
      /* Skip non-files */
      return 0;
    }

    // 以文件名记录本段长度，同时累加本轮读取到的总字节数。
    parts[name] = stx.stx_size;
    total_size += stx.stx_size;
    return 0;
  });

  // 未检查遍历结果，中途出错也会用已累计的字节数替换目录大小。
  stx.stx_size = total_size;

  return 0;
}


// 为指定段号构造未打开的文件包装。
std::unique_ptr<File> MPDirectory::get_part_file(int partnum)
{
  // 段号至少补足五位，使常用范围内的文件名顺序对应段号顺序。
  std::string partname = MP_OBJ_PART_PFX + fmt::format("{:0>5}", partnum);
  rgw_obj_key part_key(partname);

  return std::make_unique<File>(partname, this, ctx);
}

// 分段目录先作为一个对象列出，再展开其内部子项。
int MPDirectory::fill_cache(const DoutPrefixProvider *dpp, optional_yield y,
                            fill_cache_cb_t &cb, uint32_t flags)
{
  // 此处传入空标志，没有沿用外层传入的当前版本标志。
  int ret = FSEnt::fill_cache(dpp, y, cb, FSEnt::FLAG_NONE);
  if (ret < 0)
    return ret;

  // 对象条目提交成功后才继续遍历分段目录。
  return Directory::fill_cache(dpp, y, cb, FSEnt::FLAG_NONE);
}

// 打开版本容器，指定实例时再尝试打开对应的正文实体。
int VersionedDirectory::open(const DoutPrefixProvider* dpp)
{
  // 已持有正描述符时直接返回，不重新解析版本。
  if (fd > 0) {
    return 0;
  }
  // 实例名相对容器解析，先确保目录可访问。
  int ret = Directory::open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 显式实例号优先用于拼出目录内部的完整文件名。
  if (!instance_id.empty()) {
    rgw_obj_key key = decode_obj_key(get_name());
    key.instance = instance_id;
    // 查找结果由后续指针判断，此处未传播查找错误。
    get_ent(dpp, null_yield, get_key_fname(key, /*use_version=*/true), std::string(), cur_version);
  }

  // 尚无实例时允许仅打开容器，方便接下来创建新版本。
  if (!cur_version) {
    /* Can't open File, probably doesn't exist yet */
    return 0;
  }

  // 已选中实例则把实际打开结果传给调用方。
  return cur_version->open(dpp);
}

// 创建可复用的版本目录，临时写入还要在其中准备实例文件。
int VersionedDirectory::create(const DoutPrefixProvider* dpp, bool* existed, bool temp_file)
{
  // 外层目录使用不含实例号的共享名称。
  int ret = mkdirat(parent->get_fd(), fname.c_str(), S_IRWXU);
  if (ret < 0) {
    ret = errno;
    // 名字存在时继续打开，其他错误阻止初始化。
    if (ret != EEXIST) {
      if (dpp)
	ldpp_dout(dpp, 0) << "ERROR: could not create versioned directory " << get_name() << ": "
	  << cpp_strerror(ret) << dendl;
      return -ret;
    }
  }

  // 打开后才能写目录属性和在目录中创建实例。
  ret = open(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not open versioned directory " << get_name()
                      << dendl;
    return ret;
  }

  /* Need type attribute written */
  Attrs attrs;
  // 即使属性表起初为空，基础写入也会补上版本目录类型。
  ret = write_attrs(dpp, null_yield, attrs, nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not write attrs for versioned directory " << get_name()
                      << dendl;
    return ret;
  }

  // 仅创建容器时跳过实例分配。
  if (temp_file) {
    /* Want to create an actual versioned object */
    rgw_obj_key key = decode_obj_key(get_name());
    // 将请求的实例号编码进内部文件名，外层名字保持不变。
    key.instance = instance_id;
    std::unique_ptr<FSEnt> file = 
        std::make_unique<File>(get_key_fname(key, /*use_version=*/true), this, ctx);
    // 移交文件包装，临时实例在完成正文写入前不切换当前链接。
    ret = add_file(dpp, std::move(file), existed, temp_file);
    if (ret < 0) {
      return ret;
    }
  }

  return 0;
}

// 新实例沿用本驱动的实例名生成规则。
std::string VersionedDirectory::get_new_instance()
{
  return gen_rand_instance_name();
}

// 在容器中创建实例，按是否暂存决定何时切换当前链接。
int VersionedDirectory::add_file(const DoutPrefixProvider* dpp, std::unique_ptr<FSEnt>&& file, bool* existed, bool temp_file)
{
  // 容器打开失败时不会尝试创建子文件。
  int ret = open(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not open versioned directory " << get_name()
                      << dendl;
    return ret;
  }

  // 将临时模式和冲突输出原样交给实际实体。
  ret = file->create(dpp, existed, temp_file);
  if (ret < 0) {
    return ret;
  }

  // 已具名的实例可以立即建立当前链接。
  if (!temp_file) {
    return set_cur_version_ent(dpp, file.get());
  }

  // 暂存实例由目录持有，后续读写通过该指针转发。
  cur_version = std::move(file);
  return 0;
}

// 当前版本由同名符号链接表示，旧链接删除和新链接创建分两步完成。
int VersionedDirectory::set_cur_version_ent(const DoutPrefixProvider* dpp, FSEnt* file)
{
  /* Delete current version symlink */
  std::unique_ptr<FSEnt> del;
  // 查找容器内与容器同名的项，查找失败时仍尝试建新链接。
  int ret = get_ent(dpp, null_yield, get_name(), std::string(), del);
  if (ret >= 0) {
    // 旧项删除失败就停止，避免继续在占用的名字上建链接。
    ret = del->remove(dpp, null_yield, /*delete_children=*/true, nullptr);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not remove cur_version " << get_name()
                        << dendl;
      return ret;
    }
  }

  /* Create new current version symlink */
  // 新链接使用实例的相对文件名，容器改名不需要绝对路径。
  std::unique_ptr<Symlink> sl =
      std::make_unique<Symlink>(get_name(), this, file->get_name(), ctx);
  // 创建失败不会恢复旧链接，实例文件仍可能存在。
  ret = sl->create(dpp, /*existed=*/nullptr, /*temp_file=*/false);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not create cur_version symlink "
                      << get_name() << dendl;
    return ret;
  }

  return 0;
}

// 查询版本容器，并从选中的实例取得对象大小和删除状态。
int VersionedDirectory::stat(const DoutPrefixProvider* dpp, bool force)
{
  // 外层目录不存在时无需再找内部版本。
  int ret = Directory::stat(dpp, force);
  if (ret < 0) {
    return ret;
  }

  // 打开容器时可能已按指定实例号填入当前实体。
  ret = open(dpp);
  if (ret < 0)
    return ret;

  // 已持有实例就直接查询并返回，不再走下面的链接和标记检查。
  if (cur_version) {
    /* Already have a File for the current version, use it */
    ret = cur_version->stat(dpp);
    if (ret < 0)
      return ret;
    // 对外报告实例正文长度，保留其余目录状态。
    stx.stx_size = cur_version->get_stx().stx_size;

    return 0;
  }

  /* Try to read the symlink */
  // 没有选定实例时尝试解析目录内的同名链接。
  std::unique_ptr<Symlink> sl = std::make_unique<Symlink>(get_name(), this, ctx);
  ret = sl->stat(dpp);
  if (ret < 0) {
    // 缺少链接时允许仅有容器，其他查询错误向上传递。
    if (ret == -ENOENT)
      return 0;
    return ret;
  }

  // 链接没有存在标志时按零长度返回。
  if (!sl->exists()) {
    stx.stx_size = 0;
    return 0;
  }

  // 克隆目标包装，使其生命周期独立于本次查询的链接对象。
  cur_version = sl->get_target()->clone_base();
  ret = cur_version->open(dpp);
  // 目标打开失败在这里也返回成功，不能据此判断正文可读。
  if (ret < 0) {
    return 0;
  }
  // 成功打开后再取得实例实际大小。
  ret = cur_version->stat(dpp);
  if (ret < 0)
    return ret;
  stx.stx_size = cur_version->get_stx().stx_size;

  // 空对象也可能是正常数据，需检查扩展属性才能判断删除标记。
  if (cur_version->get_stx().stx_size == 0) {
    //Possibly a delete marker
    Attrs attrs;
    // 读取实例属性失败时无法判定标记，直接返回错误。
    ret = cur_version->read_attrs(dpp, null_yield, attrs);
    if (ret < 0) {
      return ret;
    }
    bufferlist bl;
    // 仅存在版本属性时才解码其中的标志位。
    if (rgw::sal::get_attr(attrs, RGW_POSIX_ATTR_VERSION, bl)) {
      uint16_t flags = 0;
      ceph::decode(flags, bl);
      // 命中删除位后释放所选实例，让按当前名读取看到对象不存在。
      if (flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) {
        ldpp_dout(dpp, 0) << "ERROR: a delete marker, returning ENOENT "
                          << get_name() << dendl;
        cur_version.reset();
        return -ENOENT;
      }
    }
  }

  return 0;
}

// 有选中版本时读取其实例属性，对外仍报告版本容器类型。
int VersionedDirectory::read_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs)
{
  // 未选中实例时只能读取目录本身的属性。
  if (!cur_version)
    return FSEnt::read_attrs(dpp, y, attrs);

  // 实例读取失败不能用容器属性掩盖。
  int ret = cur_version->read_attrs(dpp, y, attrs);
  if (ret < 0) {
    return ret;
  }

  /* Override type, it should be VERSIONED */
  bufferlist type_bl;
  // 用外层类型覆盖实例文件类型，避免上层按普通文件解释容器。
  ObjectType type{get_type()};
  type.encode(type_bl);
  attrs[RGW_POSIX_ATTR_OBJECT_TYPE] = type_bl;

  return 0;
}

// 有实例时先写实例再写目录，两个位置没有共同回滚。
int VersionedDirectory::write_attrs(const DoutPrefixProvider* dpp, optional_yield y, Attrs& attrs, Attrs* extra_attrs)
{
  // 实例写入失败会阻止后续目录属性更新。
  if (cur_version) {
    int ret = cur_version->write_attrs(dpp, y, attrs, extra_attrs);
    if (ret < 0)
      return ret;
  }

  // 基础写入按目录自身类型重新填充属性表。
  return FSEnt::write_attrs(dpp, y, attrs, extra_attrs);
}

// 将字节偏移和正文交给已准备的实例文件。
int VersionedDirectory::write(int64_t ofs, bufferlist &bl,
                              const DoutPrefixProvider *dpp, optional_yield y)
{
  // 未选中实例时直接返回零，本次不会写出任何字节。
  if (!cur_version)
    return 0;
  return cur_version->write(ofs, bl, dpp, y);
}

// 由所选实例解释读取范围，允许该实例本身是分段对象。
int VersionedDirectory::read(int64_t ofs, int64_t left, bufferlist &bl,
                    const DoutPrefixProvider *dpp, optional_yield y)
{
  // 无实例时返回零字节，上层读取循环会停止。
  if (!cur_version)
    return 0;
  return cur_version->read(ofs, left, bl, dpp, y);
}

// 发布版本需要先让实例具名，再把当前链接指向它。
int VersionedDirectory::link_temp_file(const DoutPrefixProvider *dpp, optional_yield y,
                              std::string temp_fname)
{
  // 没有待发布实例时拒绝切换链接。
  if (!cur_version)
    return -EINVAL;
  // 实例文件尚未发布成功时不尝试切换当前链接。
  int ret = cur_version->link_temp_file(dpp, y, temp_fname);
  if (ret < 0)
    return ret;

  // 若旧链接已删而新链接创建失败，已具名的实例仍可留在目录中。
  return set_cur_version_ent(dpp, cur_version.get());
}

// 按目标键中的实例选择复制整个版本目录或单一版本。
int VersionedDirectory::copy(const DoutPrefixProvider *dpp, optional_yield y,
                      Directory* dst_dir, const std::string& dst_name)
{
  int ret;
  rgw_obj_key dest_key = decode_obj_key(dst_name);
  // 目标容器名始终剥离实例号。
  std::string basename = get_key_fname(dest_key, /*use_version=*/false);

  // Delete the target
  {
    std::unique_ptr<FSEnt> del;
    // 查找旧容器，找到时交给其实际类型执行删除。
    ret = dst_dir->get_ent(dpp, y, basename, std::string(), del);
    if (ret >= 0) {
      ret = del->remove(dpp, y, /*delete_children=*/true, nullptr);
      // 删除出错就停止，不继续覆盖目标。
      if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: could not remove dest " << basename
                          << dendl;
        return ret;
      }
    }
  }

  // 打开父目录并把克隆的容器改绑到目标基本名。
  ret = dst_dir->open(dpp);
  std::unique_ptr<VersionedDirectory> dest = clone();
  dest->parent = dst_dir;
  dest->fname = basename;

  // 先建立目标容器，再写元数据和其中的实例。
  ret = dest->create(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not create dest " << dest->get_name() << dendl;
    return ret;
  }

  Attrs attrs;
  // 从源端选中版本或容器取得属性。
  ret = read_attrs(dpp, y, attrs);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not read attrs from " << get_name() << dendl;
    return ret;
  }
  // 写入目标失败时不再遍历源实例。
  ret = dest->write_attrs(dpp, y, attrs, nullptr);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not write attrs to " << dest->get_name() << dendl;
    return ret;
  }

  std::string tgtname;
  // 逐项复制并保留最近生成的目标文件名，供单版本链接使用。
  ret = for_each(dpp, [this, &dest, &dest_key, &tgtname, &dpp, &y](const char* name) {
    std::unique_ptr<FSEnt> sobj;

    // 过滤隐藏暂存项，避免将未发布的内容复制出去。
    if (name[0] == '.') {
      /* Skip dotfiles */
      return 0;
    }
    rgw_obj_key key = decode_obj_key(name);
    // 指定实例时跳过其他实例以及不含实例号的当前链接。
    if (!dest_key.instance.empty() && dest_key.instance != key.instance) {
      /* Were asked to copy a single version, and this is not it */
      return 0;
    }

    // 按源项实际类型分派复制，查找失败则停止遍历。
    int r = this->get_ent(dpp, y, name, std::string(), sobj);
    if (r < 0)
      return r;
    // 保留原实例号并替换对象名，再编码目标路径。
    key.name = dest_key.name;
    tgtname = get_key_fname(key, /*use_version=*/true);
    return sobj->copy(dpp, y, dest.get(), tgtname);
  });

  // 单版本分支另建当前链接，其创建结果会覆盖前面的遍历结果。
  if (!dest_key.instance.empty()) {
    /* We didn't copy the symlink, make a new one */
    std::unique_ptr<Symlink> sl = std::make_unique<Symlink>(basename, dest.get(), tgtname, ctx);
    ret = sl->create(dpp, /*existed=*/nullptr, /*temp_file=*/false);
  }

  return ret;
}

// 用带版本标志的空文件表示删除，历史正文保留在其他实例名下。
int VersionedDirectory::add_delete_marker(const DoutPrefixProvider* dpp,
                                          optional_yield y,
                                          std::unique_ptr<File>& marker,
                                          const std::string &name)
{
  // Create as temporary file first
  // 先创建匿名文件，避免属性尚未写齐就以实例名出现。
  int ret = marker->create(dpp, /*existed=*/nullptr, /*temp_file=*/true);
  // 创建失败时没有待发布的标记文件。
  if (ret < 0) {
    return ret;
  }

  // XXX: Hack to set the owner on the delete marker
  Attrs v_attrs;
  Attrs attrs;

  // 从版本目录读取可继承的所有者属性。
  ret = get_x_attrs(y, dpp, get_fd(), v_attrs, get_name());
  if (ret < 0) {
    // removing the temporary files before returning failure
    // 读取失败时尝试清理标记，仍向上返回最初的读取错误。
    marker->remove(dpp, y, /*delete_children=*/false, nullptr);
    return ret;
  }

  bufferlist owner_bl;
  // 找到所有者才复制原始编码，缺失时不补造用户。
  if (rgw::sal::get_attr(v_attrs, RGW_POSIX_ATTR_OWNER, owner_bl)) {
    attrs[RGW_POSIX_ATTR_OWNER] = std::move(owner_bl);
  }

  buffer::list bl;
  // 用十六位标志区分删除标记与普通零字节对象。
  uint16_t flags = 0;
  flags |= rgw_bucket_dir_entry::FLAG_DELETE_MARKER;
  ceph::encode(flags, bl);
  attrs[RGW_POSIX_ATTR_VERSION] = std::move(bl);

  // Write attributes before linking
  // 先写标志和所有者，随后按实例名发布。
  ret = marker->write_attrs(dpp, y, attrs, nullptr);
  if (ret < 0) {
    // removing the temporary files before returning failure
    // 属性写入失败时尝试删除，清理结果不替代原错误。
    marker->remove(dpp, y, /*delete_children=*/false, nullptr);
    return ret;
  }

  // Link temp file to final name atomically
  // 调用方传入的中间名就是标记的实例名，硬链接建立后仍需另设当前链接。
  ret = marker->link_temp_file(dpp, y, name);
  if (ret < 0) {
    // removing the temporary files before returning failure
    // 发布失败也尝试移除实例，不能据此保证临时名已清除。
    marker->remove(dpp, y, /*delete_children=*/false, nullptr);
    return ret;
  }

  return 0;
}

// 不带实例的删除通常新增标记，带实例的删除针对具体历史记录。
int VersionedDirectory::remove(const DoutPrefixProvider* dpp, optional_yield y,
                               bool delete_children, DeleteResult* result)
{
  std::string tgtname;
  bool newlink = false;

  // 后续探测、移除和改链都以版本目录为基准。
  int ret = open(dpp);
  if (ret < 0)
    return ret;

  // 没指定实例时先区分空容器和已有历史的容器。
  if (instance_id.empty()) {
    /* Check if directory is empty */
    // 回调一遇到子项就以负值结束，只有遍历返回零才走空目录分支。
    ret = for_each(dpp, [](const char *n) {
      return -ENOENT;
    });

    // 空容器直接清理，无需新建删除标记。
    if (ret == 0) {
      /* We're empty, nuke us */
      return Directory::remove(dpp, y, /*delete_children=*/true, result);
    }

    /* Add a delete marker */
    std::unique_ptr<File> f;
    // 为标记分配独立实例号，保留已有版本文件。
    rgw_obj_key key = decode_obj_key(get_name());
    key.instance = gen_rand_instance_name();
    tgtname = get_key_fname(key, /*use_version=*/true);

    // 此分支要求删除结果指针有效，标记创建前就会回填标志和实例号。
    result->delete_marker = true;
    result->version_id = key.instance;

    f = std::make_unique<File>(tgtname, this, ctx);
    // 创建带标志的空文件失败时不切换当前链接。
    ret = add_delete_marker(dpp, y, f, tgtname);
    if (ret < 0) {
      return ret;
    }

    newlink = true;
    // 把当前名指向标记，失败时标记文件可能已经可见。
    ret = set_cur_version_ent(dpp, f.get());
    if (ret < 0) {
      return ret;
    }
    // 链接成功后才由容器接管标记包装。
    cur_version = std::move(f);
    return 0;
  } else {
    /* Delete specific version */
    // 指定实例时精确构造待移除的内部名称。
    rgw_obj_key key = decode_obj_key(get_name());
    key.instance = instance_id;
    std::string name = get_key_fname(key, /*use_version=*/true);

    std::unique_ptr<FSEnt> f;
    // 目标查找失败直接返回，不能据此移除其他实例。
    ret = get_ent(dpp, y, name, std::string(), f);
    if (ret == 0) {
      // 删除前查询状态并读取属性，用于填写删除结果。
      ret = f->stat(dpp);
      if (ret < 0)
        return ret;
      Attrs attrs;
      ret = f->read_attrs(dpp, y, attrs);
      if (ret < 0) {
        return ret;
      }
      bufferlist bl;
      // 这里按版本属性是否存在标记结果，没有进一步检查标志位。
      if (get_attr(attrs, RGW_POSIX_ATTR_VERSION, bl)) {
       result->delete_marker = true;
      }
      // 实际移除成功后才记录被删除的实例号。
      ret = f->remove(dpp, y, /*delete_children=*/true, result);
      if (ret < 0)
       return ret;
      result->version_id = instance_id;
    } else {
      // 指定版本查找失败时不会继续选择替代链接。
      return ret;
    }
    /* Possibly move symlink */
    // 仅当当前链接指向被删实例时才应移除链接。
    ret = remove_symlink(dpp, y, name);
    if (ret < 0) {
      // 目标不匹配说明删除的是其他版本，无需重新选取当前项。
      if (ret == -ENOKEY) {
        return 0;
      }
      return ret;
    }
    newlink = true;
    /* Create new current version symlink */
    // 扫描剩余项寻找替代实例，未按修改时间排序。
    ret = for_each(dpp, [&tgtname](const char *n) {
      // 跳过隐藏项，避免把临时名字选为当前版本。
      if (n[0] == '.') {
        /* Skip dotfiles */
        return 0;
      }

      // 每次覆盖候选，最终采用遍历中最后遇到的非隐藏名。
      tgtname = n;
      return 0;
    });

    // 没有候选时清除存在标记并递归删除容器。
    if (tgtname.empty()) {
      /* We're empty, nuke us */
      exist = false;
      return Directory::remove(dpp, y, /*delete_children=*/true, result);
    }
  }
  // 需要恢复当前链接时先取得候选实体。
  if (newlink) {
    exist = true;
    std::unique_ptr<FSEnt> f;
    // 若候选已被并发删除，返回查找错误而不重新扫描。
    ret = get_ent(dpp, y, tgtname, std::string(), f);
    if (ret < 0) {
      return ret;
    }
    // 重建链接失败时先前删除的版本不会复原。
    ret = set_cur_version_ent(dpp, f.get());
    if (ret < 0) {
      return ret;
    }
    // 成功后由目录保存新选中的实例。
    cur_version = std::move(f);
  }

  return 0;
}

// 将版本目录展开为逐实例条目，当前链接本身不单独列出。
int VersionedDirectory::fill_cache(const DoutPrefixProvider *dpp, optional_yield y,
                                   fill_cache_cb_t &cb, uint32_t flags)
{
  /* Fill cur_version */
  // 先尝试解析当前实例，状态查询失败也会继续扫描历史。
  stat(dpp, /*force=*/false);

  // 逐个读取目录项，用当前实例名称判定可见性标志。
  int ret = for_each(dpp, [this, &cb, &dpp, &y](const char *name) {
    std::unique_ptr<FSEnt> ent;

    // 排除尚在暂存的隐藏名字。
    if (name[0] == '.') {
      /* Skip dotfiles */
      return 0;
    }

    // 查不到子项时终止遍历，之前交给回调的条目不会在此撤销。
    int ret = get_ent(dpp, y, name, std::string(), ent);
    if (ret < 0)
      return ret;

    // 尝试取得实体大小，下面按大小决定是否检查删除属性。
    ent->stat(dpp); // Stat the object to get the type

    // 链接只负责选定当前版本，不生成额外的正文记录。
    if (ent->get_type() != ObjectType::SYMLINK) {
      // 只有名称匹配所选实体才附加当前版本位。
      uint32_t fill_flags =
          (cur_version &&
           (ent->get_name() == cur_version->get_name())) ?
        FSEnt::FLAG_CURRENT :
        FSEnt::FLAG_NONE;

      // Delete markers are zero byte files
      // 零字节只是候选条件，正常空文件也会进入检查。
      if (ent->get_stx().stx_size == 0) {
        Attrs attrs;
        bufferlist bl;
        // 属性读取失败不能判定该版本的列举类型。
        ret = ent->read_attrs(dpp, y, attrs);
        if (ret < 0) {
          return ret;
        }
        // 此处按版本属性存在与否打标，与按位解码的状态查询有别。
        if (get_attr(attrs, RGW_POSIX_ATTR_VERSION, bl)) {
          fill_flags |= FSEnt::FLAG_DELETE_MARKER;
        }
      }

      // 将计算出的标志交给具体实体生成条目，错误向遍历层传播。
      ret = ent->fill_cache(dpp, y, cb, fill_flags);
      if (ret < 0)
        return ret;
    }
    return 0;
  });

  // 遍历失败时把错误返回缓存填充者。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not list directory " << get_name() << ": "
      << cpp_strerror(ret) << dendl;
    return ret;
  }

  return 0;
}

// 从当前实体的文件名提取实例号，无选中实体时返回空串。
std::string VersionedDirectory::get_cur_version()
{
  if (!cur_version)
    return "";

  rgw_obj_key key = decode_obj_key(cur_version->get_name());

  return key.instance;
}

// 可按预期目标有条件地解除当前链接。
int VersionedDirectory::remove_symlink(const DoutPrefixProvider *dpp, optional_yield y, std::string match)
{
  int ret;

  std::unique_ptr<Symlink> sl =
      std::make_unique<Symlink>(get_name(), this, ctx);
  // 先解析现有链接，才能判断它是否仍指向待删实例。
  ret = sl->stat(dpp);
  if (ret < 0) {
    /* Doesn't exist, nothing to do */
    // 链接已经不存在也允许调用方继续选择替代版本。
    if (ret == -ENOENT)
      return 0;
    return ret;
  }

  // 空匹配串表示无条件删除，否则必须核对目标名称。
  if (!match.empty()) {
    if (match != sl->get_target()->get_name())
      // 用专门的错误码通知上层保留现有链接。
      return -ENOKEY;
  }

  // 解除的是链接名字，目标正文的删除由实例路径负责。
  ret = sl->remove(dpp, y, /*delete_children=*/false, nullptr);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

// 按区域组配置中的键判断放置目标是否存在。
bool POSIXZoneGroup::placement_target_exists(std::string& target) const {
  return !!group->placement_targets.count(target);
}

// 遍历放置配置，把各目标的名称加入调用方集合并去重。
void POSIXZoneGroup::get_placement_target_names(std::set<std::string>& names) const {
  for (const auto& target : group->placement_targets) {
    names.emplace(target.second.name);
  }
}

// 借用驱动所持的区域组，不转移所有权。
ZoneGroup& POSIXZone::get_zonegroup() {
  return *zonegroup;
}

// 返回本区参数，压缩类型等选择从这里读取。
const RGWZoneParams& POSIXZone::get_rgw_params() {
  return *zone_params;
}

// 区域标识取自本地参数，供区域枚举使用。
const std::string& POSIXZone::get_id() {
  return zone_params->get_id();
}

// 区域名称随参数对象存活。
const std::string& POSIXZone::get_name() const {
  return zone_params->get_name();
}

// 此实现始终允许本区接收写请求。
bool POSIXZone::is_writeable() {
  return true;
}

// 不提供重定向端点，调用者无需读取输出字符串。
bool POSIXZone::get_redirect_endpoint(std::string* endpoint) {
  return false;
}

// 从当前配置周期取得标识。
const std::string& POSIXZone::get_current_period_id() {
  return current_period->get_id();
}

// 系统访问密钥由区域参数持有。
const RGWAccessKey& POSIXZone::get_system_key() {
  return zone_params->system_key;
}

// 对外返回所属域的配置名称。
const std::string& POSIXZone::get_realm_name() {
  return realm->get_name();
}

// 用域标识区分不同的配置域。
const std::string& POSIXZone::get_realm_id() {
  return realm->get_id();
}

// 本区没有可交给调用者的桶同步策略处理器。
RGWBucketSyncPolicyHandlerRef POSIXZone::get_sync_policy_handler() {
  return nullptr;
}

// 脚本查找固定报告不存在，不填充脚本正文。
int POSIXLuaManager::get_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, std::string& script)
{
  return -ENOENT;
}

// 联合查询也返回空内容和缺失错误。
std::tuple<rgw::lua::LuaCodeType, int> POSIXLuaManager::get_script_or_bytecode(const DoutPrefixProvider* dpp, optional_yield y,
                                                                               const std::string& key)
{
  return std::make_tuple("", -ENOENT);
}

// 写脚本没有持久化路径，直接返回缺失错误。
int POSIXLuaManager::put_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key, const std::string& script)
{
  return -ENOENT;
}

// 删除脚本固定按未找到处理。
int POSIXLuaManager::del_script(const DoutPrefixProvider* dpp, optional_yield y, const std::string& key)
{
  return -ENOENT;
}

// 此实现不登记新增脚本包。
int POSIXLuaManager::add_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name)
{
  return -ENOENT;
}

// 移除脚本包时没有可更新的记录。
int POSIXLuaManager::remove_package(const DoutPrefixProvider* dpp, optional_yield y, const std::string& package_name)
{
  return -ENOENT;
}

// 包列表查询返回错误，输出集合保持原样。
int POSIXLuaManager::list_packages(const DoutPrefixProvider* dpp, optional_yield y, rgw::lua::packages_t& packages)
{
  return -ENOENT;
}

// 重载请求没有触发脚本包更新。
int POSIXLuaManager::reload_packages(const DoutPrefixProvider* dpp, optional_yield y)
{
  return -ENOENT;
}

// 初始化对象根目录、列举缓存和生命周期及配额服务。
int POSIXDriver::initialize(CephContext *cct, const DoutPrefixProvider *dpp)
{
  int ret = -1;
  // 桶目录相对配置的本地根路径定位。
  base_path = g_conf().get_val<std::string>("rgw_posix_base_path");

  ldpp_dout(dpp, 20) << "Initializing POSIX driver: " << base_path << dendl;

  /* ordered listing cache */
  // 有序列举使用单独的缓存数据库，容量、分区及环境数量由配置给出。
  bucket_cache.reset(
    new BucketCache(
      this, base_path,
      g_conf().get_val<std::string>("rgw_posix_database_root"),
      g_conf().get_val<int64_t>("rgw_posix_cache_max_buckets"),
      g_conf().get_val<int64_t>("rgw_posix_cache_lanes"),
      g_conf().get_val<int64_t>("rgw_posix_cache_partitions"),
      g_conf().get_val<int64_t>("rgw_posix_cache_lmdb_count")));

  // 根目录没有父实体，后续桶操作借用它的描述符。
  root_dir = std::make_unique<Directory>(base_path, nullptr, ctx());
  ret = root_dir->open(dpp);
  if (ret < 0) {
    // 路径存在但不是目录时不能用作桶根。
    if (ret == -ENOTDIR) {
      ldpp_dout(dpp, 0) << " ERROR: base path (" << base_path
	<< "): was not a directory." << dendl;
      return ret;
    // 路径不存在才尝试创建，其他打开错误没有在此分支返回。
    } else if (ret == -ENOENT) {
      // 这里调用普通目录的创建入口，其实现需要父目录描述符。
      ret = root_dir->create(dpp);
      if (ret < 0) {
	ldpp_dout(dpp, 0) << " ERROR: could not create base path ("
	  << base_path << "): " << cpp_strerror(-ret) << dendl;
	return ret;
      }
    }
  }

  // 先将生命周期处理器绑定到当前驱动。
  lc = new RGWLC();
  lc->initialize(cct, this);

  // 只有启用后台线程时才准备数据库表并启动处理。
  if (use_lc_thread) { 
    // 先准备后台处理要访问的记录表。
    ret = db->createLCTables(dpp);
    // 建表失败直接终止初始化，不启动处理线程。
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "Failed to create LC tables, ret=" << ret << dendl;
      return ret;
    }
    // 后台处理从这里启动，初始化不等待一次扫描完成。
    lc->start_processor();
  }

  ldpp_dout(dpp, 20) << "root_fd: " << root_dir->get_fd() << dendl;
  // 创建供桶配额检查和对象写删记账共用的处理器。
  quota_handler = RGWQuotaHandler::generate_handler(this, true);

  ldpp_dout(dpp, 20) << "SUCCESS" << dendl;
  return 0;
}

// 结束驱动服务时交还配额处理器。
void POSIXDriver::finalize()
{
  RGWQuotaHandler::free_handler(quota_handler);
}

// 仅按用户标识创建包装，详细信息由加载入口读取。
std::unique_ptr<User> POSIXDriver::get_user(const rgw_user &u)
{
  return std::make_unique<POSIXUser>(this, u);
}

// 按访问密钥从用户数据库恢复身份、属性及版本。
int POSIXDriver::get_user_by_access_key(const DoutPrefixProvider* dpp, const std::string& key, optional_yield y, std::unique_ptr<User>* user)
{
  RGWUserInfo uinfo;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv_tracker;

  // 查询使用访问密钥索引，失败时不替换调用方的用户指针。
  int ret = db->get_user(dpp, std::string("access_key"), key, uinfo, &attrs,
      &objv_tracker);

  if (ret < 0)
    return ret;

  // 用查出的完整用户信息创建驱动专用包装。
  User* u = new POSIXUser(this, uinfo);

  if (!u)
    return -ENOMEM;

  // 属性和版本来自同一次读取，装配完再移交所有权。
  u->get_attrs() = std::move(attrs);
  u->get_version_tracker() = objv_tracker;
  user->reset(u);
  return 0;
}

// 邮箱查询同样需要把属性和版本交给后续用户更新路径。
int POSIXDriver::get_user_by_email(const DoutPrefixProvider* dpp, const std::string& email, optional_yield y, std::unique_ptr<User>* user)
{

  RGWUserInfo uinfo;
  rgw::sal::Attrs attrs;
  RGWObjVersionTracker objv_tracker;

  // 指明邮箱字段，数据库未命中时原样返回错误。
  int ret = db->get_user(dpp, std::string("email"), email, uinfo, &attrs,
      &objv_tracker);

  if (ret < 0)
    return ret;

  // 仅查询成功后才构造用户对象。
  User* u = new POSIXUser(this, uinfo);

  if (!u)
    return -ENOMEM;

  // 把属性移入用户并保留版本跟踪值，再替换输出指针。
  u->get_attrs() = std::move(attrs);
  u->get_version_tracker() = objv_tracker;
  user->reset(u);
  return 0;
}

// 此后端不支持按 Swift 子用户身份查找。
int POSIXDriver::get_user_by_swift(const DoutPrefixProvider* dpp, const std::string& user_str, optional_yield y, std::unique_ptr<User>* user)
{
  /* Swift keys and subusers are not supported by DBStore for now */
  return -ENOTSUP;
}

// 按账户标识读取信息和属性。
int POSIXDriver::load_account_by_id(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view id,
				 RGWAccountInfo& info,
				 Attrs& attrs,
				 RGWObjVersionTracker& objv)
{
  RGWObjVersionTracker objv_tracker;

  // 数据库同时返回版本，只有成功后才复制给调用者。
  int ret = db->get_account(dpp, std::string("account_id"), std::string(id), info, &attrs,
      &objv_tracker);

  if (ret < 0)
    return ret;

  objv = objv_tracker;
  return 0;
}

// 账户名查询只向数据库传递名称，未附带租户条件。
int POSIXDriver::load_account_by_name(const DoutPrefixProvider* dpp,
				 optional_yield y,
				 std::string_view tenant,
				 std::string_view name,
				 RGWAccountInfo& info,
				 Attrs& attrs,
				 RGWObjVersionTracker& objv)
{
  RGWObjVersionTracker objv_tracker;

  // 名称查找失败不更新调用方的版本跟踪器。
  int ret = db->get_account(dpp, std::string("name"), std::string(name), info, &attrs,
      &objv_tracker);

  if (ret < 0)
    return ret;

  objv = objv_tracker;
  return 0;
}

// 以邮箱定位账户记录，区别于按邮箱查用户。
int POSIXDriver::load_account_by_email(const DoutPrefixProvider* dpp,
				  optional_yield y,
				  std::string_view email,
				  RGWAccountInfo& info,
				  Attrs& attrs,
				  RGWObjVersionTracker& objv)
{
  RGWObjVersionTracker objv_tracker;

  // 读取信息及属性成功后才交出对应版本。
  int ret = db->get_account(dpp, std::string("email"), std::string(email), info, &attrs,
      &objv_tracker);

  if (ret < 0)
    return ret;

  objv = objv_tracker;
  return 0;
}

// 保存账户时把独占要求和版本检查交给数据库。
int POSIXDriver::store_account(const DoutPrefixProvider* dpp,
			  optional_yield y, bool exclusive,
			  const RGWAccountInfo& info,
			  const RGWAccountInfo* old_info,
			  const Attrs& attrs,
			  RGWObjVersionTracker& objv)
{
  // 使用本次信息和属性，旧信息参数未传入存储层。
  int ret = db->store_account(dpp, info, exclusive, &attrs, &objv);

  if (ret < 0)
    return ret;

  return 0;
}

// 删除账户记录时一并提供版本跟踪器。
int POSIXDriver::delete_account(const DoutPrefixProvider* dpp,
			     optional_yield y,
			     const RGWAccountInfo& info,
			     RGWObjVersionTracker& objv)
{
  // 数据库拒绝删除时保留其错误码。
  int ret = db->remove_account(dpp, info, &objv);

  if (ret < 0)
    return ret;

  return 0;
}



// 邮箱解析所有者走用户表，只需要用户标识。
int POSIXDriver::load_owner_by_email(const DoutPrefixProvider* dpp,
				    optional_yield y,
				    std::string_view email,
				    rgw_owner& owner)
{
  RGWUserInfo uinfo;
  // 不请求额外属性和版本，查询失败时保持原所有者。
  int ret = get_db()->get_user(dpp, "email", std::string{email},
				   uinfo, nullptr, nullptr);
  if (ret < 0) {
    return ret;
  }
  // 成功后把用户标识移入所有者联合类型。
  owner = std::move(uinfo.user_id);
  return 0;
}

// 驱动入口只绑定对象键，尚无具体桶目录。
std::unique_ptr<Object> POSIXDriver::get_object(const rgw_obj_key& k)
{
  return std::make_unique<POSIXObject>(this, k);
}

// 先把桶绑定到驱动根目录，再从目录读取桶状态。
int POSIXDriver::load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b, std::unique_ptr<Bucket>* bucket, optional_yield y)
{
  *bucket = std::make_unique<POSIXBucket>(this, root_dir.get(), b);
  // 即使加载失败也已经分配包装，调用者应以返回码判断。
  return (*bucket)->load_bucket(dpp, y);
}

// 已有完整桶信息时直接构造，省去目录属性读取。
std::unique_ptr<Bucket> POSIXDriver::get_bucket(const RGWBucketInfo& i)
{
  /* Don't need to fetch the bucket info, use the provided one */
  return std::make_unique<POSIXBucket>(this, root_dir.get(), i);
}

// 用请求序号和当前秒级时间拼接十六进制事务标识。
std::string POSIXDriver::zone_unique_trans_id(const uint64_t unique_num)
{
  char buf[41]; /* 2 + 21 + 1 + 16 (timestamp can consume up to 16) + 1 */
  time_t timestamp = time(NULL);

  snprintf(buf, sizeof(buf), "tx%021llx-%010llx",
           (unsigned long long)unique_num,
           (unsigned long long)timestamp);

  return std::string(buf);
}

// 当前只构造默认主区域组，传入标识不参与筛选。
int POSIXDriver::get_zonegroup(const std::string& id, std::unique_ptr<ZoneGroup>* zg)
{
  /* XXX: for now only one zonegroup supported */
  std::unique_ptr<RGWZoneGroup> rzg =
      std::make_unique<RGWZoneGroup>("default", "default");
  // 设置默认接口名及主区域组标志，再转移配置所有权。
  rzg->api_name = "default";
  rzg->is_master = true;
  ZoneGroup* group = new POSIXZoneGroup(this, std::move(rzg));
  if (!group)
    return -ENOMEM;

  // 由调用方的独占指针接管区域组。
  zg->reset(group);
  return 0;
}

// 枚举仅追加驱动持有的本地区域标识。
int POSIXDriver::list_all_zones(const DoutPrefixProvider* dpp,
			    std::list<std::string>& zone_ids)
{
  zone_ids.push_back(zone.get_id());
  return 0;
}

int POSIXDriver::cluster_stat(RGWClusterStat& stats)
{
  return 0;
}

// 为生命周期操作创建使用本驱动数据库的适配器。
std::unique_ptr<Lifecycle> POSIXDriver::get_lifecycle(void)
{
  return std::make_unique<POSIXLifecycle>(this);
}

// 追加入口没有写入器，列举元数据中的可追加标志不能证明支持追加。
std::unique_ptr<Writer> POSIXDriver::get_append_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* _head_obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  const std::string& unique_tag,
				  uint64_t position,
				  uint64_t *cur_accounted_size)
{
  return nullptr;
}

// 普通整对象写入由此接入 POSIX 写入器，分段上传另有工厂。
std::unique_ptr<Writer> POSIXDriver::get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* _head_obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag)
{

  // 写入器借用请求对象和所有者，实际创建临时文件推迟到准备阶段。
  return std::make_unique<POSIXAtomicWriter>(dpp, y, _head_obj, this, owner, ptail_placement_rule, olh_epoch, unique_tag);
}

// 按放置规则从本区参数选择压缩类型。
const std::string& POSIXDriver::get_compression_type(const rgw_placement_rule& rule) {
  return zone.get_rgw_params().get_compression_type(rule);
}

// 单个事件先包装成列表，通知接口与目录变更监听分开。
std::unique_ptr<Notification> POSIXDriver::get_notification(rgw::sal::Object* obj,
			      rgw::sal::Object* src_obj, struct req_state* s,
			      rgw::notify::EventType event_type, optional_yield y,
			      const std::string* object_name)
{
  rgw::notify::EventTypeList event_types = {event_type};
  // 返回的通知对象在预留和提交时均直接返回成功。
  return std::make_unique<POSIXNotification>(obj, src_obj, event_types);
}

// 多事件入口沿用源对象和目标对象构造通知包装。
std::unique_ptr<Notification> POSIXDriver::get_notification(
    const DoutPrefixProvider* dpp,
    rgw::sal::Object* obj,
    rgw::sal::Object* src_obj,
    const rgw::notify::EventTypeList& event_types,
    rgw::sal::Bucket* _bucket,
    std::string& _user_id,
    std::string& _user_tenant,
    std::string& _req_id,
    optional_yield y) {
  return std::make_unique<POSIXNotification>(obj, src_obj, event_types);
}

// TODO: marker and other params
// 扫描根目录列出指定所有者的桶，未按传入的起止标记定位。
int POSIXDriver::list_buckets(const DoutPrefixProvider* dpp, const rgw_owner& owner,
			     const std::string& tenant, const std::string& marker,
			     const std::string& end_marker, uint64_t max,
			     bool need_stats, BucketList &result, optional_yield y)
{
  DIR* dir;
  struct dirent* entry;
  int dfd;
  int ret;

  // 复用结果对象时先丢弃上轮桶列表。
  result.buckets.clear();

  /* it's not sufficient to dup(root_fd), as as the new fd would share
   * the file position of root_fd */
  // 为本轮扫描重新打开根目录，避免推进其他请求的目录游标。
  dfd = copy_dir_fd(get_root_fd());
  if (dfd == -1) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open root to list buckets: "
      << cpp_strerror(ret) << dendl;
    return -errno;
  }

  // 将独立描述符移交目录流，移交失败时自行关闭。
  dir = fdopendir(dfd);
  if (dir == NULL) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not open root to list buckets: "
      << cpp_strerror(ret) << dendl;
    ::close(dfd);
    return -ret;
  }

  // 作用域退出时统一关闭目录流，覆盖循环中途返回的路径。
  auto cleanup_guard = make_scope_guard(
    [&dir]
      {
	closedir(dir);
	// dfd is also closed
      }
    );

  errno = 0;
  // 逐项检查根目录下的桶候选。
  while ((entry = readdir(dir)) != NULL) {
    struct statx stx;

    // 查询目录项自身，链接即使指向目录也不会作为桶加载。
    ret = statx(get_root_fd(), entry->d_name, AT_SYMLINK_NOFOLLOW, STATX_ALL, &stx);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not stat object " << entry->d_name << ": "
	<< cpp_strerror(ret) << dendl;
      return -ret;
    }

    // 非目录条目不参与桶枚举。
    if (!S_ISDIR(stx.stx_mode)) {
      /* Not a bucket, skip it */
      errno = 0;
      continue;
    }
    // 隐藏内部目录和导航项都不对外列出。
    if (entry->d_name[0] == '.') {
      /* Skip dotfiles */
      errno = 0;
      continue;
    }
    std::unique_ptr<Bucket> bucket;
    // 尝试加载桶信息，下面直接检查所有者而未判断加载返回码。
    ret = load_bucket(dpp, rgw_bucket("", entry->d_name), &bucket, null_yield);
    // 仅收集归属请求所有者的桶。
    if (bucket->get_owner() != owner) {
      continue;
    }
    RGWBucketEnt ent;
    // 名字撤销路径编码，创建时间取文件系统出生时间的秒部分。
    ent.bucket.name = path_decode(entry->d_name);
    ent.creation_time = ceph::real_clock::from_time_t(stx.stx_btime.tv_sec);
    // TODO: ent.size and ent.count

    // 结果接管条目后按实际收集数检查页上限。
    result.buckets.push_back(std::move(ent));
    errno = 0;
    // 达到上限就停止，此处从已移动的局部条目取续列标记。
    if (result.buckets.size() == max){
      result.next_marker = ent.bucket.marker;
      break;
    }
  }
  // 循环结束后使用剩余错误号判断是否上报读取错误。
  ret = errno;
  if (ret != 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not list buckets for " << owner << ": "
      << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 将建桶请求转换为目录上持久化的桶信息。
int POSIXBucket::create(const DoutPrefixProvider* dpp,
			const CreateParams& params,
			optional_yield y)
{
  // 记录所有者、桶标记和桶标识，供加载与归属过滤使用。
  info.owner = params.owner;

  info.bucket.marker = params.marker;
  info.bucket.bucket_id = params.bucket_id;

  // 保存区域组和放置规则，供后续对象操作选择配置。
  info.zonegroup = params.zonegroup_id;
  info.placement_rule = params.placement_rule;
  // 是否提供历史位置决定是否启用 Swift 版本配置。
  info.swift_versioning = params.swift_ver_location.has_value();
  if (params.swift_ver_location) {
    info.swift_ver_location = *params.swift_ver_location;
  }
  // 启用对象锁时同步设置桶版本标志。
  if (params.obj_lock_enabled) {
    info.flags |= BUCKET_VERSIONED | BUCKET_OBJ_LOCK_ENABLED;
  }
  // 默认关闭请求者付费，创建时间优先采用请求值。
  info.requester_pays = false;
  if (params.creation_time) {
    info.creation_time = *params.creation_time;
  } else {
    // 未指定时间时记录本地当前时间。
    info.creation_time = ceph::real_clock::now();
  }
  // 仅在请求携带配额时覆盖桶配额。
  if (params.quota) {
    info.quota = *params.quota;
  }

  // 先装入请求属性，失败时尚未创建目录。
  int ret = set_attrs(params.attrs);
  if (ret < 0) {
    return ret;
  }

  bool existed = false;
  // 底层创建可报告同名目录，此处只检查操作返回码。
  ret = create(dpp, y, &existed);
  if (ret < 0) {
    return ret;
  }

  return 0;
}

// 按用户标识刷新属性，同时更新用户信息和版本。
int POSIXUser::read_attrs(const DoutPrefixProvider* dpp, optional_yield y)
{
  return driver->get_db()->get_user(dpp, std::string("user_id"), this->get_id().id, this->get_info(), &(this->get_attrs()),
        &(this->get_version_tracker()));
}

// 合并发生在局部属性副本上，下面的保存入口读取用户自身属性。
int POSIXUser::merge_and_store_attrs(const DoutPrefixProvider* dpp,
				      Attrs& new_attrs, optional_yield y)
{
  auto attrs = this->get_attrs();
  // 新值按键覆盖局部副本中的旧值。
  for(auto& it : new_attrs) {
	attrs[it.first] = it.second;
  }

  // 以非独占方式保存，局部副本没有显式写回。
  return store_user(dpp, y, false);
}

// 加载用户时从数据库一次取得身份、属性和版本。
int POSIXUser::load_user(const DoutPrefixProvider* dpp, optional_yield y)
{
  return driver->get_db()->get_user(dpp, std::string("user_id"), this->get_id().id, this->get_info(), &(this->get_attrs()),
           &(this->get_version_tracker()));
}

// 保存用户时传递独占标志、当前版本和可选的旧信息输出。
int POSIXUser::store_user(const DoutPrefixProvider* dpp, optional_yield y, bool exclusive, RGWUserInfo* old_info)
{
  return driver->get_db()->store_user(dpp, this->get_info(), exclusive, &(this->get_attrs()), &(this->get_version_tracker()), old_info);
}

// 删除用户由数据库按用户信息和跟踪版本执行。
int POSIXUser::remove_user(const DoutPrefixProvider* dpp, optional_yield y)
{
  return driver->get_db()->remove_user(dpp, this->get_info(), &(this->get_version_tracker()));
}

// 调用本身返回成功，但验证结果始终为未通过。
int POSIXUser::verify_mfa(const std::string& mfa_str, bool* verified, const DoutPrefixProvider *dpp, optional_yield y)
{
  *verified = false;
  return 0;
}

// 桶入口创建的对象借用当前桶，后续可相对桶目录定位实体。
std::unique_ptr<Object> POSIXBucket::get_object(const rgw_obj_key& k)
{
  return std::make_unique<POSIXObject>(driver, k, this);
}

// 把条目生成委托给已解析实体，由具体类型决定回调次数。
int POSIXObject::fill_cache(const DoutPrefixProvider *dpp, optional_yield y, fill_cache_cb_t& cb)
{
  return ent->fill_cache(dpp, y, cb, FSEnt::FLAG_NONE);
}

// 目录变更通知只带名称时，从当前文件状态补齐列举条目。
int POSIXDriver::mint_listing_entry(const std::string &bname,
                                    rgw_bucket_dir_entry &bde) {
    std::unique_ptr<Bucket> b;
    std::unique_ptr<Object> obj;
    POSIXObject *pobj;
    int ret;

    // 先加载事件所属桶，失败则无法解析相对文件名。
    ret = load_bucket(nullptr, rgw_bucket(std::string(), bname),
                      &b, null_yield);
    // 加载失败时不能从事件名恢复完整条目。
    if (ret < 0)
      return ret;

    // 将通知中的磁盘名字还原成对象键，再绑定该桶。
    obj = b->get_object(decode_obj_key(bde.key.name));
    pobj = static_cast<POSIXObject *>(obj.get());

    // 事件到达时对象可能已消失，此处按当前错误号返回。
    if (!pobj->check_exists(nullptr)) {
      ret = errno;
      return -ret;
    }

    // 读取对象属性后才交给实体生成列举元数据。
    ret = pobj->get_obj_attrs(null_yield, nullptr);
    if (ret < 0)
      return ret;

    // 通知线程同步收集条目，版本目录发出多项时只留下最后一项。
    ret = pobj->fill_cache(nullptr, null_yield,
        [&bde](const DoutPrefixProvider *dpp, rgw_bucket_dir_entry &nbde) -> int {
	  // 复制回调参数，避免把临时条目的引用留给通知线程。
	  bde = nbde;
	  return 0;
        });

    // 通知端即使收到负值仍会序列化当前条目，不会据此重试扫描。
    return ret;
}

// 返回本地脚本管理包装，实际操作由其各入口决定。
std::unique_ptr<LuaManager> POSIXDriver::get_lua_manager(const std::string& luarocks_path)
{
  return std::make_unique<POSIXLuaManager>(this);
}

// 根据创建参数获取角色的入口尚未提供角色对象。
std::unique_ptr<RGWRole> POSIXDriver::get_role(std::string name,
    std::string tenant,
    rgw_account_id account_id,
    std::string path,
    std::string trust_policy,
    std::string description,
    std::string max_session_duration_str,
    std::multimap<std::string,std::string> tags)
{
  RGWRole* p = nullptr;
  return std::unique_ptr<RGWRole>(p);
}

// 按标识查询角色固定返回空指针。
std::unique_ptr<RGWRole> POSIXDriver::get_role(std::string id)
{
  RGWRole* p = nullptr;
  return std::unique_ptr<RGWRole>(p);
}

// 已有角色信息也不会在此构造角色实例。
std::unique_ptr<RGWRole> POSIXDriver::get_role(const RGWRoleInfo& info)
{
  RGWRole* p = nullptr;
  return std::unique_ptr<RGWRole>(p);
}

// 元数据分页句柄跨调用保留用户标记或桶目录游标。
struct meta_list_handle {
  // 用户查询以本页最后一个键作为下页起点。
  std::string marker;
  // 分区名决定下一页读取数据库还是根目录。
  std::string section;

  // 只有桶枚举持有目录流，由结束入口释放。
  DIR *dir = nullptr;
  // 负一表示尚未保存目录位置，其他值交回目录定位接口。
  long dpos = -1;

  // 初始化时复制分区名和起始标记，不依赖请求字符串寿命。
  meta_list_handle(const std::string& _section, const std::string& _marker) {
    marker = _marker;
    section = _section;
  }
};

// 初始化跨页状态，桶枚举还需独立打开根目录。
int POSIXDriver::meta_list_keys_init(const DoutPrefixProvider *dpp,
                                     const std::string& section,
                                     const std::string& marker, void** phandle)
{
  meta_list_handle* stuff = new meta_list_handle(section, marker);
  // 输出句柄先于目录初始化交出，失败路径没有在此回收它。
  *phandle = (void *)stuff;
  if (section == "bucket") {
    int ret;
    // 独立目录位置防止并发枚举互相推进。
    int dfd = copy_dir_fd(get_root_fd());
    if (dfd == -1) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not open root to list buckets: "
                        << cpp_strerror(errno) << dendl;
      return -ret;
    }

    // 目录流创建失败时描述符仍归本函数关闭。
    stuff->dir = fdopendir(dfd);
    if (stuff->dir == NULL) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not open root to list buckets: "
                        << cpp_strerror(ret) << dendl;
      ::close(dfd);
      return -ret;
    }
  }
  return 0;
  }

// 按句柄保存的位置读取一页元数据键。
int POSIXDriver::meta_list_keys_next(const DoutPrefixProvider *dpp, void* handle,
                                     int max, std::list<std::string>& keys,
                                     bool* truncated)
{
  meta_list_handle *h = static_cast<meta_list_handle *>(handle);
  // 先清空截断标志和上一页的键。
  *truncated = false;
  int ret;
  keys.clear();
  // 用户分区把起始标记及页大小交给数据库。
  if (h->section == "user") {
    ret = get_db()->list_users(dpp, h->marker, max, keys, truncated);
    if (ret < 0) {
      return ret;
    }
    // 非空页才更新标记，满页时提示调用方继续请求。
    if (keys.size() > 0) {
      h->marker = *keys.rbegin();
      if (std::cmp_equal(keys.size(),max)) {
        *truncated = true;
      }
    }
  // 桶分区使用目录位置续读，不按字符串标记查找。
  } else if (h->section == "bucket") {
    // 已保存位置时从上页结束处继续。
    if (h->dpos != -1) {
      seekdir(h->dir, h->dpos);
    }
    struct dirent* entry;
    // 扫描到页满或目录结束，过滤项不占结果数。
    while ((entry = readdir(h->dir)) != NULL) {
      // 文件系统未在目录项提供类型时才额外查询模式。
      if (entry->d_type == DT_UNKNOWN) {
        struct statx stx;

        ret = statx(get_root_fd(), entry->d_name, AT_SYMLINK_NOFOLLOW, STATX_ALL, &stx);
        if (ret < 0) {
          ret = errno;
          ldpp_dout(dpp, 0) << "ERROR: could not stat object " << entry->d_name << ": "
	                    << cpp_strerror(ret) << dendl;
          return -ret;
        }
        // 查询确认不是目录时跳过该项。
        if (!S_ISDIR(stx.stx_mode)) {
        /* Not a bucket, skip it */
          continue;
        }
      // 已知类型时直接过滤非目录项。
      } else if (entry->d_type != DT_DIR) {
        continue;
      }
      // 内部隐藏目录不作为桶元数据键返回。
      if (entry->d_name[0] == '.') {
        /* Skip dotfiles */
        continue;
     }
      // 保存原始目录名，达到上限时记录下一次读取位置。
      keys.push_back(entry->d_name);
      if (std::cmp_equal(keys.size(),max)) {
        // 保存目录流返回的位置标识，不把它当作字节偏移计算。
        h->dpos = telldir(h->dir);
        *truncated = true;
        break;
      }
    }
  }
  return 0;
}

// 结束分页时释放句柄及其专有目录流。
void POSIXDriver::meta_list_keys_complete(void* handle)
{
  // 空句柄无需释放，只有桶分区拥有目录流。
  if (handle) {
    meta_list_handle *h = static_cast<meta_list_handle *>(handle);
    if (h->section == "bucket") {
      closedir(h->dir);
    }
    delete h;
  }
  return;
}

// 列举缓存首次填充时从桶目录展开条目，缓存层的回调负责写入数据库。
int POSIXBucket::fill_cache(const DoutPrefixProvider* dpp, optional_yield y,
                            fill_cache_cb_t& cb)
{
  // 缓存层持桶锁收集条目，扫描返回负值也会提交已收集的项并标记为已填充。
  return dir->fill_cache(dpp, y, cb, FSEnt::FLAG_NONE);
}

// 从有序缓存分页列举，回调返回真继续扫描，返回假停止。
int POSIXBucket::list(const DoutPrefixProvider* dpp, ListParams& params,
		    int max, ListResults& results, optional_yield y)
{
// 对象与公共前缀共用计数，另记是否已经进入前缀分组。
int count{0};
bool in_prefix{false};
// Names in the cache are in OID format
// 保存原标记用于排重，把传给缓存的查找起点改为对象标识格式。
rgw_obj_key marker_key(params.marker);
params.marker = marker_key.get_oid();
{
  // 前缀匹配使用逻辑对象名。
  rgw_obj_key key(params.prefix);
  params.prefix = key.name;
}
// 上限非正时不打开缓存游标。
if (max <= 0) {
    return 0;
  }

  //params.list_versions
  // 缓存层按需填充后释放桶锁，再打开只读事务，本轮游标看不到之后提交的更新。
  int ret = driver->get_bucket_cache()->list_bucket(
    dpp, y, this, params.marker.name, [&](const rgw_bucket_dir_entry& bde) -> bool
      {
	std::string ns;
	// bde.key can be encoded with the namespace.  Decode it here
	// 先从索引键拆出逻辑名、命名空间和实例号。
	rgw_obj_key bde_key{bde.key};
	// 普通列举跳过非当前版本和删除标记等不可见条目。
	if (!params.list_versions && !bde.is_visible()) {
	  return true;
	}
	// 版本桶列举历史时排除不带实例号的记录。
	if (params.list_versions && versioned() && bde_key.instance.empty()) {
	  return true;
	}
        // 命名空间必须相同，避免把分段记录混入普通对象。
        if (bde_key.ns != params.ns) {
          // Namespace must match
          return true;
        }
        // 游标可能正好落在起始键上，跳过已返回的标记。
        if (!marker_key.empty() && marker_key == bde_key.name) {
	  // Skip marker
	  return true;
	}
	// 有前缀时先过滤对象名，再处理层次分隔符。
	if (!params.prefix.empty()) {
	  // We have a prefix, only match
          if (!bde_key.name.starts_with(params.prefix)) {
            // Prefix doesn't match; skip
	    // 已进入分组后遇到不匹配的名字就结束，否则继续寻找匹配项。
	    if (in_prefix) {
              return false;
            }
            return true;
          }
	  // Prefix matches
	  // 不指定分隔符时直接返回匹配对象并推进标记。
	  if (params.delim.empty()) {
	    // No delimiter, add matches
            results.next_marker.set(bde.key);
            results.objs.push_back(bde);
	    count++;
	    // 达到页上限立即标记截断，没有再探测下一项。
	    if (count >= max) {
              results.is_truncated = true;
	      return false;
	    }
	    return true;
          }
          // 从给定前缀之后找分隔符，前缀自身的分隔符不产生新分组。
          auto delim_pos = bde_key.name.find(params.delim, params.prefix.size());
          // 后缀没有分隔符时作为直属对象计数。
          if (delim_pos == std::string_view::npos) {
	    // Straight prefix match
            results.next_marker.set(bde.key);
            results.objs.push_back(bde);
	    count++;
	    // 直属对象也占一个名额，满页即停止游标。
	    if (count >= max) {
              results.is_truncated = true;
	      return false;
	    }
	    return true;
	  }
          // 取到分隔符末尾作为公共前缀和续列标记。
          results.next_marker =
              bde_key.name.substr(0, delim_pos + params.delim.length());
          // 同一公共前缀下多个对象只增加一次计数。
          if (!results.common_prefixes.contains(results.next_marker.name)) {
            results.common_prefixes[results.next_marker.name] = true;
            count++; // Count will be checked when we exit prefix
            // 已经遇到过分组时才在新增前缀后检查上限。
            if (in_prefix) {
              // We've hit the next prefix entry.  Check count
              if (count >= max) {
                results.is_truncated = true;
                // Time to stop
                return false;
	      }
            }
          }
          // 记住已经进入前缀范围，后续不匹配时可提前结束。
          in_prefix = true;
          return true;
        }
        // 只有分隔符时从对象名开头划分第一层。
        if (!params.delim.empty()) {
	  // Delimiter, but no prefix
	  auto delim_pos = bde_key.name.find(params.delim) ;
          // 无分隔符的名字直接作为顶层对象返回。
          if (delim_pos == std::string_view::npos) {
	    // Delimiter doesn't match, insert
            results.next_marker.set(bde.key);
            results.objs.push_back(bde);
	    count++;
	    // 对象加入结果后才判断是否截断。
	    if (count >= max) {
              results.is_truncated = true;
	      return false;
	    }
	    return true;
          }
          // 有分隔符时取包含分隔符的首段作为候选分组。
          std::string prefix_key =
              bde_key.name.substr(0, delim_pos + params.delim.length());
          // 续列标记正好是该分组时跳过整个同名前缀。
          if (!marker_key.empty() && marker_key == prefix_key) {
            // Skip marker
            return true;
          }
	  std::string decoded_key;
	  // 将索引形式的前缀还原后再用于结果去重。
	  rgw_obj_key::parse_index_key(prefix_key, &decoded_key, &ns);
          // 公共前缀按解码后的名字去重，重复项不再消耗分组名额。
          if (!results.common_prefixes.contains(decoded_key)) {
	    // 从已有分组切换到新分组时才累计并检查页大小。
	    if (in_prefix) {
	      // New prefix, check the count
	      count++;
              // 达到上限就停止，新分组还未插入结果。
              if (count >= max) {
                results.is_truncated = true;
                return false;
              }
            }
	    // 标记已进入分组，并将解码后的前缀登记一次。
	    in_prefix = true;
            results.common_prefixes[decoded_key] = true;
	    // Fallthrough
          }
	  // 即使分组已存在也用它更新续列位置。
	  results.next_marker.name = decoded_key;
	  return true;
        }

        // 既无前缀也无分隔符时逐条复制对象及其完整索引键。
        results.next_marker.set(bde.key);
        results.objs.push_back(bde);
        count++;
        // 计数达到上限时设置截断并停止回调。
        if (count >= max) {
          results.is_truncated = true;
          return false;
        }
        return true;
    });

  // 只有列举入口报错才清空对象数组，首次扫描的错误不会由 list_bucket 传到这里。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: could not list bucket " << get_name() << ": "
      << cpp_strerror(ret) << dendl;
    results.objs.clear();
    return ret;
  }

  return 0;
}

// 在桶的内存属性表上覆盖请求中的键，再写回目录。
int POSIXBucket::merge_and_store_attrs(const DoutPrefixProvider* dpp,
					Attrs& new_attrs, optional_yield y)
{
  for (auto& it : new_attrs) {
	  attrs[it.first] = it.second;
  }

  // 写回失败不会撤销前面的内存修改。
  return write_attrs(dpp, y);
}

// 先移除磁盘目录，成功后再使整个桶的列举缓存失效。
int POSIXBucket::remove(const DoutPrefixProvider* dpp,
			bool delete_children,
			optional_yield y)
{
  // 是否递归清空由调用者指定，删除失败时保留原缓存。
  int ret = dir->remove(dpp, y, delete_children, nullptr);
  if (ret < 0) {
    return ret;
  }

  // 目录已删除，不能再复用以原桶名定位的列举结果。
  driver->get_bucket_cache()->invalidate_bucket(dpp, get_name());

  return ret;
}

// 绕过回收的入口直接递归删除桶，没有另行调度并发任务。
int POSIXBucket::remove_bypass_gc(int concurrent_max,
				  bool keep_index_consistent,
				  optional_yield y,
				  const DoutPrefixProvider *dpp)
{
  return remove(dpp, true, y);
}

// 从桶目录状态和扩展属性恢复内存中的桶信息。
int POSIXBucket::load_bucket(const DoutPrefixProvider* dpp, optional_yield y)
{
  int ret;

  // 拒绝把点号开头的内部名字当作普通桶加载。
  if (get_name()[0] == '.') {
    /* Skip dotfiles */
    return -ERR_INVALID_OBJECT_NAME;
  }
  // 先确认路径为目录，失败时无法取得桶时间。
  ret = dir->stat(dpp);
  if (ret < 0) {
    return ret;
  }

  // 以秒为单位初始化修改和创建时间，桶信息解码可能再覆盖创建时间。
  mtime = ceph::real_clock::from_time_t(dir->get_stx().stx_mtime.tv_sec);
  info.creation_time = ceph::real_clock::from_time_t(dir->get_stx().stx_btime.tv_sec);

  // 打开桶目录，为对象相对寻址及属性读取保留描述符。
  ret = dir->open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 属性枚举失败时直接返回，不继续解释桶信息。
  ret = dir->read_attrs(dpp, y, attrs);
  if (ret < 0) {
    return ret;
  }

  // 解码前保存现有信息，注意解码函数返回的是布尔值。
  RGWBucketInfo bak_info = info;;
  ret = decode_attr(attrs, RGW_POSIX_ATTR_BUCKET_INFO, info);
  // 布尔值转为整数只有零和一，解码失败不会触发这里的负值判断。
  if (ret < 0) {
    // TODO dang: fake info up (UID to owner conversion?)
    info = bak_info;
  } else {
    // Don't leave info visible in attributes
    // 从公开属性表剔除内部桶信息键。
    attrs.erase(RGW_POSIX_ATTR_BUCKET_INFO);
  }

  return 0;
}

// 将访问策略编码写入桶属性，并同步桶所有者。
int POSIXBucket::set_acl(const DoutPrefixProvider* dpp,
			 RGWAccessControlPolicy& acl,
			 optional_yield y)
{
  bufferlist aclbl;

  // 内存保留策略对象，磁盘属性使用其二进制表示。
  acls = acl;
  acl.encode(aclbl);

  attrs[RGW_ATTR_ACL] = aclbl;
  // 桶归属跟随策略中的所有者，随桶信息一并写回。
  info.owner = acl.get_owner().id;

  return write_attrs(dpp, y);
}

// 同步配额统计扫描桶目录，把对象计入主类别。
int POSIXBucket::read_stats(const DoutPrefixProvider *dpp, optional_yield y,
			    const bucket_index_layout_generation& idx_layout,
			    int shard_id, std::string* bucket_ver, std::string* master_ver,
			    std::map<RGWObjCategory, RGWStorageStats>& stats,
			    std::string* max_marker, bool* syncstopped)
{
  auto& main = stats[RGWObjCategory::Main];

  // TODO: bucket stats shouldn't have to list all objects
  // 遍历每个顶层实体，按派生类型取得逻辑大小。
  return dir->for_each(dpp, [this, dpp, y, &main] (const char* name) {
    // 排除隐藏暂存目录，防止未完成上传计入普通对象。
    if (name[0] == '.') {
      /* Skip dotfiles */
      return 0;
    }

    std::unique_ptr<FSEnt> dent;
    // 先解析实体类型，失败分支使用当前系统错误号。
    int ret = dir->get_ent(dpp, y, name, std::string(), dent);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not get ent for object " << name << ": "
	<< cpp_strerror(ret) << dendl;
      return -ret;
    }

    // 分段和版本目录需要额外查询才能得到正文长度。
    ret = dent->stat(dpp);
    if (ret < 0) {
      ret = errno;
      ldpp_dout(dpp, 0) << "ERROR: could not stat object " << name << ": "
	<< cpp_strerror(ret) << dendl;
      return -ret;
    }

    struct statx& lstx = dent->get_stx();

    // 普通文件和目录各算一个对象，三种容量累计相同字节数。
    if (S_ISREG(lstx.stx_mode) || S_ISDIR(lstx.stx_mode)) {
      main.num_objects++;
      main.size += lstx.stx_size;
      main.size_rounded += lstx.stx_size;
      main.size_utilized += lstx.stx_size;
    }

    return 0;
  });
  return 0;
}

// 直接返回时释放形参持有的引用，没有后台任务接管 ctx 或调用完成回调。
int POSIXBucket::read_stats_async(const DoutPrefixProvider *dpp,
				  const bucket_index_layout_generation& idx_layout,
				  int shard_id, boost::intrusive_ptr<ReadStatsCB> ctx)
{
  return 0;
}

// 此入口未将桶统计同步给所有者。
int POSIXBucket::sync_owner_stats(const DoutPrefixProvider *dpp, optional_yield y,
                                  RGWBucketEnt* ent)
{
  return 0;
}

// 分片检查直接通过，没有按对象数量触发重分片。
int POSIXBucket::check_bucket_shards(const DoutPrefixProvider* dpp,
                                     uint64_t num_objs, optional_yield y)
{
  return 0;
}

// 桶所有者变更入口尚未映射系统身份或修改目录。
int POSIXBucket::chown(const DoutPrefixProvider* dpp,
                       const rgw_owner& new_owner,
                       const std::string& new_owner_name,
                       optional_yield y) {
  /* TODO map user to UID/GID, and change it */
  return 0;
}

// 先更新桶目录时间，再保存桶信息和属性。
int POSIXBucket::put_info(const DoutPrefixProvider* dpp, bool exclusive, ceph::real_time _mtime, optional_yield y)
{
  // 先更新内存时间，这里没有依据独占标志检查旧值。
  mtime = _mtime;

  struct timespec ts[2];
  // 保持访问时间不变，仅将修改时间转换为秒和纳秒。
  ts[0].tv_nsec = UTIME_OMIT;
  ts[1] = ceph::real_clock::to_timespec(mtime);
  // 相对父目录更新时间且不跟随链接，失败时不写属性。
  int ret = utimensat(dir->get_parent()->get_fd(), get_fname().c_str(), ts, AT_SYMLINK_NOFOLLOW);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not set mtime on bucket " << get_name() << ": "
      << cpp_strerror(ret) << dendl;
    return -ret;
  }

  // 属性保存失败不会恢复已修改的目录时间。
  return write_attrs(dpp, y);
}

// 将桶信息单独编码，同时按当前属性表清理磁盘旧键。
int POSIXBucket::write_attrs(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 必须持有目录描述符才能枚举、移除和写入属性。
  int ret = dir->open(dpp);
  if (ret < 0) {
    return ret;
  }

  // Bucket info is stored as an attribute, but not in attrs[]
  bufferlist bl;
  // 内部桶信息通过额外属性传入，避免长期混在普通属性表中。
  encode(info, bl);
  Attrs orig_attrs, extra_attrs;
  extra_attrs[RGW_POSIX_ATTR_BUCKET_INFO] = bl;

  // 尝试读取旧属性，此处没有依据读取结果中止写回。
  ret = dir->read_attrs(dpp, y, orig_attrs);

  // 遍历旧键，当前普通表不再包含的键先从磁盘移除。
  for (auto attr : orig_attrs) {
    if (auto found = attrs.find(attr.first); found == attrs.end()) {
      /* Attribute needs to be erased */
      // 单键移除错误未向上传播，额外属性会在后面重新写入。
      remove_x_attr(dpp, y, dir->get_fd(), attr.first, get_name());
    }
  }

  // 先写额外桶信息再写普通属性，最终返回该阶段的结果。
  return dir->write_attrs(dpp, y, attrs, &extra_attrs);
}

// 判断桶能否按空桶删除，允许残留未完成的分段上传。
int POSIXBucket::check_empty(const DoutPrefixProvider* dpp, optional_yield y)
{
  return dir->for_each(dpp, [](const char* name) {
    /* for_each filters out "." and "..", so reaching here is not empty */
    std::string_view check_name = name;
    // 首个不符合上传前缀的条目即终止遍历并报告非空。
    if (!check_name.starts_with(".multipart")) { // incomplete uploads can be deleted
      return -ENOTEMPTY;
    }
    return 0;
  });
}

// 按桶所有者和桶键检查对象字节数及新增对象数。
int POSIXBucket::check_quota(const DoutPrefixProvider *dpp, RGWQuota& quota, uint64_t obj_size,
				optional_yield y, bool check_size_only)
{
  // 只检查大小时新增数量为零，否则为新对象预留一个计数。
  return driver->get_quota_handler()->check_quota(dpp, info.owner, get_key(),
                                                  quota, (check_size_only ? 0 : 1),
                                                  obj_size, y);
}

// 返回当前记录的修改时间并尝试重新读取目录属性。
int POSIXBucket::try_refresh_info(const DoutPrefixProvider* dpp, ceph::real_time* pmtime, optional_yield y)
{
  *pmtime = mtime;

  // 即使打开目录失败，时间输出也已赋值。
  int ret = dir->open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 这里只读入属性表，没有重新解码桶信息。
  return dir->read_attrs(dpp, y, attrs);
}

int POSIXBucket::read_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch,
			    uint64_t end_epoch, uint32_t max_entries,
			    bool* is_truncated, RGWUsageIter& usage_iter,
			    std::map<rgw_user_bucket, rgw_usage_log_entry>& usage)
{
  return 0;
}

int POSIXBucket::trim_usage(const DoutPrefixProvider *dpp, uint64_t start_epoch, uint64_t end_epoch, optional_yield y)
{
  return 0;
}

// 此接口未逐键移除缓存，实际对象删除路径另调缓存入口。
int POSIXBucket::remove_objs_from_index(const DoutPrefixProvider *dpp, std::list<rgw_obj_index_key>& objs_to_unlink)
{
  return 0;
}

int POSIXBucket::check_index(const DoutPrefixProvider *dpp, optional_yield y,
                             std::map<RGWObjCategory, RGWStorageStats>& existing_stats,
                             std::map<RGWObjCategory, RGWStorageStats>& calculated_stats)
{
  return 0;
}

// 此入口不重建列举内容，缓存填充由列举路径触发。
int POSIXBucket::rebuild_index(const DoutPrefixProvider *dpp, optional_yield y)
{
  return 0;
}

// 请求的标记超时值没有保存到本地索引。
int POSIXBucket::set_tag_timeout(const DoutPrefixProvider *dpp, optional_yield y, uint64_t timeout)
{
  return 0;
}

// 清理桶实例的接口直接返回，未调用目录删除。
int POSIXBucket::purge_instance(const DoutPrefixProvider* dpp, optional_yield y)
{
  return 0;
}

// 将对象名、可选上传号和所有者绑定到当前桶的上传会话。
std::unique_ptr<MultipartUpload> POSIXBucket::get_multipart_upload(
				  const std::string& oid,
				  std::optional<std::string> upload_id,
				  ACLOwner owner, ceph::real_time mtime)
{
  return std::make_unique<POSIXMultipartUpload>(driver, this, oid, upload_id, owner, mtime);
}

// 直接扫描隐藏上传目录，未使用普通对象列举缓存。
int POSIXBucket::list_multiparts(const DoutPrefixProvider *dpp,
				  const std::string& prefix,
				  std::string& marker,
				  const std::string& delim,
				  const int& max_uploads,
				  std::vector<std::unique_ptr<MultipartUpload>>& uploads,
				  std::map<std::string, bool> *common_prefixes,
				  bool *is_truncated, optional_yield y)
{
  int count = 0;
  int ret;

  // 回调按目录遍历顺序筛选，未应用传入的前缀、标记和分隔符。
  ret = dir->for_each(dpp, [this, dpp, y, &count, &max_uploads, &is_truncated, &uploads] (const char* name) {
    std::string_view d_name = name;
    static std::string mp_pre{"." + mp_ns + "_"};
    // 只有带上传命名空间前缀的目录项才是候选。
    if (!d_name.starts_with(mp_pre)) {
      /* Skip non-uploads */
      return 0;
    }

    // 已满页后再遇到候选才设置可选的截断标志。
    if (count >= max_uploads) {
      if (is_truncated) {
	*is_truncated = true;
      }

      // 用遍历层认可的提前结束码停止扫描，对外仍返回成功。
      return -EAGAIN;
    }

    // 去掉内部前缀，剩余名称交给上传对象解析。
    d_name.remove_prefix(mp_pre.size());

    ACLOwner owner;
    // 从暂存名称恢复会话，此处不单独提供上传号。
    std::unique_ptr<MultipartUpload> upload =
        std::make_unique<POSIXMultipartUpload>(
            driver, this, std::string(d_name), std::nullopt, owner,
            real_clock::now());
    rgw_placement_rule* rule{nullptr};
    // 尝试读取上传信息，失败时跳过该候选而不终止列举。
    int ret = upload->get_info(dpp, y, &rule, nullptr);
    if (ret < 0)
      return 0;
    // 只有成功加入结果的会话才占用页内计数。
    uploads.emplace(uploads.end(), std::move(upload));
    count++;

    return 0;
  });

  return ret;
}

// 批量中止入口没有遍历或删除暂存目录。
int POSIXBucket::abort_multiparts(const DoutPrefixProvider* dpp, CephContext* cct, optional_yield y)
{
  return 0;
}

// 建立桶目录后再写桶属性，目录已存在也会进入写回阶段。
int POSIXBucket::create(const DoutPrefixProvider* dpp, optional_yield y, bool* existed)
{
  // 向下传递同名标志，创建失败时不继续写入。
  int ret = dir->create(dpp, existed);
  if (ret < 0) {
    return ret;
  }

  // 写属性失败不会在这里移除已建目录。
  return write_attrs(dpp, y);
}

// 桶名和可选命名空间一起决定实际目录名。
std::string POSIXBucket::get_fname()
{
  return bucket_fname(get_name(), ns);
}

// 完成分段上传时将暂存桶目录移到目标对象位置。
int POSIXBucket::rename(const DoutPrefixProvider* dpp, optional_yield y, Object* target_obj)
{
  int ret;
  // 默认在原父目录内发布，版本对象则改用其版本容器。
  Directory* dst_dir = dir->get_parent();

  // 先切换内存中的桶名并清除上传命名空间，磁盘移动尚未发生。
  info.bucket.name = target_obj->get_key().get_oid();
  // 取消隐藏前缀后，目标路径按正常对象名编码。
  ns.reset();

  // 有实例号时需要在无实例号的外层目录内发布。
  if (!target_obj->get_instance().empty()) {
    /* This is a versioned object.  Need to handle versioneddirectory */
    POSIXObject *to = static_cast<POSIXObject *>(target_obj);
    // 创建或打开目标容器，不为目录移动额外分配匿名文件。
    ret = to->open(dpp, true, false);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not open target obj " << to->get_name() << dendl;
      return ret;
    }
    // 使用容器描述符作为移动目标，实例名由完整对象标识生成。
    dst_dir = static_cast<Directory *>(to->get_fsent());
  }

  // 实际改名和被交换旧项的清理由目录实现负责。
  return dir->rename(dpp, y, dst_dir, get_fname());
}

// 按实体类型删除对象，再分别维护列举缓存和配额统计。
int POSIXObject::delete_object(const DoutPrefixProvider* dpp,
				optional_yield y,
				uint32_t flags,
                                std::list<rgw_obj_index_key>* remove_objs,
				RGWObjVersionTracker* objv)
{
  POSIXBucket *b = static_cast<POSIXBucket*>(get_bucket());
  // 缺少所属桶时无法定位目录及缓存，拒绝删除。
  if (!b) {
      ldpp_dout(dpp, 0) << "ERROR: could not get bucket for " << get_name() << dendl;
      return -EINVAL;
  }

  // 先解析磁盘实体，避免删除不存在的对象时重复扣减配额。
  int ret = stat(dpp);
  if (ret < 0) {
      // 对象已不存在时直接报告成功，其他查询错误仍返回。
      if (ret == -ENOENT) {
	// Nothing to do
	return 0;
      }
      return ret;
  }
  // 未向实体传递 objv，也未检查删除结果，元对象删除无法靠这一步触发版本冲突重试。
  ret = ent->remove(dpp, y, /*delete_children=*/false, &del_result);

  cls_rgw_obj_key key;
  // 将请求键转成缓存使用的名字和实例号。
  get_key().get_index_key(&key);

  /* XXXX we should get bucket cache once, ne? hint:  operate functor */
  // 即使实体删除出错也会尝试移除该列举记录。
  driver->get_bucket_cache()->remove_entry(dpp, b->get_name(), key);

  // 删除指定版本且容器已不存在时，还要清掉不带实例的记录。
  if (!key.instance.empty() && !ent->exists()) {
    /* Remove the non-versiond key as well */
    key.instance.clear();
    driver->get_bucket_cache()->remove_entry(dpp, b->get_name(), key);
  }
  // 按原计费大小扣减一个对象，此处最终固定返回成功。
  driver->get_quota_handler()->update_stats(b->get_owner(), b->get_key(),
                                            -1, 0, state.accounted_size);
  return 0;
}

// 复制时先处理正文，再按调用方选择的合并规则构造目标属性。
int POSIXObject::copy_object(const ACLOwner& owner,
                              const rgw_user& remote_user,
                              req_info* info,
                              const rgw_zone_id& source_zone,
                              rgw::sal::Object* dest_object,
                              rgw::sal::Bucket* dest_bucket,
                              rgw::sal::Bucket* src_bucket,
                              const rgw_placement_rule& dest_placement,
                              ceph::real_time* src_mtime,
                              ceph::real_time* mtime,
                              const ceph::real_time* mod_ptr,
                              const ceph::real_time* unmod_ptr,
                              bool high_precision_time,
                              const char* if_match,
                              const char* if_nomatch,
                              const char* dest_if_match,
                              const char* dest_if_nomatch,
                              AttrsMod attrs_mod,
                              bool copy_if_newer,
                              Attrs& attrs,
                              RGWObjCategory category,
                              uint64_t olh_epoch,
                              boost::optional<ceph::real_time> delete_at,
                              std::string* version_id,
                              std::string* tag,
                              std::string* etag,
                              void (*progress_cb)(off_t, void *),
                              void* progress_data,
                              rgw::sal::DataProcessorFactory* dp_factory,
                              const DoutPrefixProvider* dpp,
                              optional_yield y)
{
  // the bytes are copied as they are, so they cannot be decrypted or encrypted
  // 底层直接复制现有字节，要求改变加密状态的请求在写目标前拒绝。
  if (dp_factory && dp_factory->need_crypt()) {
    ldpp_dout(dpp, 0) << "ERROR: cannot copy " << get_name()
                      << ": decrypting or encrypting the data is not supported" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }

  int ret;
  // 源和目标都按本驱动的桶及对象包装访问。
  POSIXBucket *db = static_cast<POSIXBucket*>(dest_bucket);
  POSIXBucket *sb = static_cast<POSIXBucket*>(src_bucket);
  POSIXObject *dobj = static_cast<POSIXObject*>(dest_object);

  // 缺少任一桶就无法确定复制所需的目录。
  if (!db || !sb) {
    ldpp_dout(dpp, 0) << "ERROR: could not get bucket to copy " << get_name()
                      << dendl;
    return -EINVAL;
  }
  // XXX: destination conditionals are not checked by the POSIX driver yet
  // 只要指定了目标匹配条件就拒绝请求，避免无条件覆盖。
  if (dest_if_match || dest_if_nomatch) {
    ldpp_dout(dpp, 10) << "destination If-Match/If-None-Match not supported on the POSIX driver" << dendl;
    return -ERR_NOT_IMPLEMENTED;
  }
  // 先记住请求是否指定版本，存在性检查可能把当前实例写回对象键。
  bool has_instance = !get_key().instance.empty();

  // Source must exist, and we need to know if it's a shadow obj
  // 检查源存在并解析实际实体，失败时按当前系统错误号返回。
  if (!check_exists(dpp)) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not stat object " << get_name() << ": "
                      << cpp_strerror(ret) << dendl;
    return -ret;
  }

  // 若实例号只是状态查询补上的，就清除它以保留整目录复制语义。
  if (!get_key().instance.empty() && !has_instance) {
    /* For copy, no instance meance copy all instances.  Clear intance id if it
     * was passed in clear. */
    get_key().instance.clear();
  }

  // 源和目标标识相同时只处理属性，避免先删掉自己的正文。
  if (state.obj != dobj->state.obj) {
    /* An actual copy, copy the data */
    // 实际复制按源实体类型分派，失败时不进入属性合并。
    ret = copy(dpp, y, sb, db, dobj);
    if (ret < 0) {
        ldpp_dout(dpp, 0) << "ERROR: failed to copy object " << get_key()
                          << dendl;
        return ret;
    }
  }
  // 按源类型准备目标包装，已绑定实体时沿用原包装。
  dobj->make_ent(ent->get_type());

  /* Set up attributes for destination */
  // 复制属性表后再筛选，避免直接删除源状态中的键。
  Attrs src_attrs = state.attrset;
  /* Come attrs are never copied */
  // 先剔除到期时间、保留策略和法律保留标记。
  src_attrs.erase(RGW_ATTR_DELETE_AT);
  src_attrs.erase(RGW_ATTR_OBJECT_RETENTION);
  src_attrs.erase(RGW_ATTR_OBJECT_LEGAL_HOLD);
  /* Some attrs, if they exist, always come from the call */
  // 用请求提供的访问策略替换候选表中的策略。
  src_attrs[RGW_ATTR_ACL] = attrs[RGW_ATTR_ACL];
  bufferlist rt;
  // 从当前对象读取保留策略，命中时重新放入候选表。
  if (get_attr(RGW_ATTR_OBJECT_RETENTION, rt)) {
    src_attrs[RGW_ATTR_OBJECT_RETENTION] = rt;
  }
  bufferlist lh;
  // 法律保留属性也按当前对象的查询结果补回。
  if (get_attr(RGW_ATTR_OBJECT_LEGAL_HOLD, lh)) {
    src_attrs[RGW_ATTR_OBJECT_LEGAL_HOLD] = lh;
  }

  bufferlist tt;
  // 属性模式决定请求表与候选源表之间的优先级。
  switch (attrs_mod) {
  case ATTRSMOD_REPLACE:
    /* Keep tags if not set */
    // 替换模式下请求没有有效标签时沿用源对象标签。
    if (!attrs[RGW_ATTR_ETAG].length()) {
      attrs[RGW_ATTR_ETAG] = src_attrs[RGW_ATTR_ETAG];
    }
    // 尾部标签同样只在请求值为空且源值存在时补入。
    if (!attrs[RGW_ATTR_TAIL_TAG].length() &&
	rgw::sal::get_attr(src_attrs, RGW_ATTR_TAIL_TAG, tt)) {
      attrs[RGW_ATTR_TAIL_TAG] = tt;
    }
    break;

  case ATTRSMOD_MERGE:
    // 合并模式逐键补缺，保留请求已指定的值。
    for (auto it = src_attrs.begin(); it != src_attrs.end(); ++it) {
      if (attrs.find(it->first) == attrs.end()) {
	attrs[it->first] = it->second;
      }
    }
    break;
  case ATTRSMOD_NONE:
    {
      // 整表采用源属性前先取出请求携带的对象标签。
      auto tags = attrs.extract(RGW_ATTR_TAGS);
      attrs = src_attrs;
      // 请求确实提供标签时再覆盖源标签。
      if (!tags.empty()) {
        attrs[RGW_ATTR_TAGS] = std::move(tags.mapped());
      }
    }
    ret = 0;
    break;
  }

  /* Some attrs always come from the source */
  bufferlist com;
  // 正文字节没有重新压缩，源压缩说明需要随数据保留。
  if (rgw::sal::get_attr(src_attrs, RGW_ATTR_COMPRESSION, com)) {
    attrs[RGW_ATTR_COMPRESSION] = com;
  }
  bufferlist mpu;
  // 源对象有上传信息时一并带到目标。
  if (rgw::sal::get_attr(src_attrs, RGW_POSIX_ATTR_MPUPLOAD, mpu)) {
    attrs[RGW_POSIX_ATTR_MPUPLOAD] = mpu;
  }
  bufferlist ownerbl;
  // 保留驱动私有的所有者编码，供目标列举使用。
  if (rgw::sal::get_attr(src_attrs, RGW_POSIX_ATTR_OWNER, ownerbl)) {
    attrs[RGW_POSIX_ATTR_OWNER] = ownerbl;
  }
  bufferlist pot;
  // 即使候选表带类型键，后续写入仍由实体决定实际类型。
  if (rgw::sal::get_attr(src_attrs, RGW_POSIX_ATTR_OBJECT_TYPE, pot)) {
    attrs[RGW_POSIX_ATTR_OBJECT_TYPE] = pot;
  }
  // 正文此时可能已经复制，属性入口的返回值决定本次调用结果。
  return dobj->set_obj_attrs(dpp, &attrs, nullptr, y, rgw::sal::FLAG_LOG_OP);
}

// 普通对象入口不支持逐段列举，上传会话有独立实现。
int POSIXObject::list_parts(const DoutPrefixProvider* dpp, CephContext* cct,
			    int max_parts, int marker, int* next_marker,
			    bool* truncated, list_parts_each_t&& each_func,
			    optional_yield y)
{
  return -EOPNOTSUPP;
}

// 本驱动不通过该入口确认对象同步完成。
bool POSIXObject::is_sync_completed(const DoutPrefixProvider* dpp, optional_yield y,
                                    const ceph::real_time& obj_mtime)
{
  return false;
}

// 先取得对象状态，再装入扩展属性，未按跟随标志另选路径。
int POSIXObject::load_obj_state(const DoutPrefixProvider* dpp, optional_yield y, bool follow_olh)
{
  // 状态查询出错时不继续打开对象读取属性。
  int ret = stat(dpp);
  if (ret < 0) {
    return ret;
  }

  ret = get_obj_attrs(y, dpp);

  return ret;
}

// 批量修改先删后设，实体类型由驱动维护。
int POSIXObject::set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
                            Attrs* delattrs, optional_yield y, uint32_t flags)
{
  // 删除集合只影响内存属性表，没有逐键移除磁盘扩展属性。
  if (delattrs) {
    for (auto& it : *delattrs) {
      // 忽略删除类型的请求，避免丢失实体分类依据。
      if (it.first == RGW_POSIX_ATTR_OBJECT_TYPE) {
	// Don't delete type
	continue;
      }
      state.attrset.erase(it.first);
    }
  }
  // 同一键同时出现在两张表时，后设置的值保留。
  if (setattrs) {
    for (auto& it : *setattrs) {
      // 拒绝用外部属性把实体伪装成其他类型。
      if (it.first == RGW_POSIX_ATTR_OBJECT_TYPE) {
	// Don't overwrite type
	continue;
      }
      state.attrset[it.first] = it.second;
    }
  }

  // 写回结果未检查，返回成功并不能确认所有扩展属性已写入。
  write_attrs(dpp, y);
  return 0;
}

// 打开已有对象并将读取结果记录到属性状态。
int POSIXObject::get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp)
{
  //int fd;

  // 不允许为读属性而新建缺失对象。
  int ret = open(dpp, false);
  if (ret < 0) {
    return ret;
  }

  // 由实体决定读取文件、目录还是当前实例的属性。
  ret = ent->read_attrs(dpp, y, state.attrset);
  // 只有整次读取成功才标记属性可用，失败时不清空已读项。
  if (ret == 0)
    state.has_attrs = true;
  else
    state.has_attrs = false;

  return ret;
}

// 单键修改先更新内存表，再返回整表写入的结果。
int POSIXObject::modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
                               optional_yield y, const DoutPrefixProvider* dpp, uint32_t flags)
{
  state.attrset[attr_name] = attr_val;
  return write_attrs(dpp, y);
}

// 单键删除还会明确移除磁盘扩展属性。
int POSIXObject::delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name,
                               optional_yield y)
{
  // 打开或删除失败时，内存中的键也已经被移除。
  state.attrset.erase(attr_name);

  // 先取得实际实体描述符，失败时不尝试系统删除。
  int ret = open(dpp);
  if (ret < 0) {
    return ret;
  }

  // 使用实体本身的描述符删除指定键，失败分支重新取系统错误号。
  ret = remove_x_attr(dpp, y, ent->get_fd(), attr_name, get_name());
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not remover attribute " << attr_name << " for " << get_name() << ": " << cpp_strerror(ret) << dendl;
    return -ret;
  }

  return 0;
}

// 以对象属性里的非零到期时间判断是否过期。
bool POSIXObject::is_expired()
{
  utime_t delete_at;
  // 无法解码时间时保留对象，不据此判定已过期。
  if (!decode_attr(state.attrset, RGW_ATTR_DELETE_AT, delete_at)) {
    ldout(driver->ctx(), 0)
        << "ERROR: " << __func__
        << ": failed to decode " RGW_ATTR_DELETE_AT " attr" << dendl;
    return false;
  }

  // 到达截止时刻即算过期，零值表示没有截止时间。
  if (delete_at <= ceph_clock_now() && !delete_at.is_zero()) {
    return true;
  }

  return false;
}

// 为请求对象写入实例号，后续构造版本文件名时使用。
void POSIXObject::gen_rand_obj_instance_name()
{
  state.obj.key.set_instance(gen_rand_instance_name());
}

// 分段完成或中止请求通过元对象取得串行化接口。
std::unique_ptr<MPSerializer> POSIXObject::get_serializer(const DoutPrefixProvider *dpp, optional_yield y, const std::string& lock_name)
{
  // 包装借用元对象，构造函数没有保存传入的锁名。
  return std::make_unique<MPPOSIXSerializer>(dpp, driver, this, lock_name);
}

// 这里只检查上传状态并设置本地标志，没有按锁名或时长取得互斥锁。
int MPPOSIXSerializer::try_lock(const DoutPrefixProvider *dpp, ceph::timespan dur, optional_yield y)
{
  // 元对象不存在时按上传缺失返回。
  if (!obj->check_exists(dpp)) {
    return -ENOENT;
  }

  POSIXBucket* b = static_cast<POSIXBucket*>(obj->get_bucket());
  // 要求所属目录为分段类型且描述符为正，其他情况也报告不存在。
  if (b->get_dir()->get_type() == ObjectType::MULTIPART && b->get_dir_fd(dpp) > 0) {
    // 标记只属于本次串行化对象，不能阻止另一请求同时通过检查。
    locked = true;
    return 0;
  }

  return -ENOENT;
}

// 解锁只清除本地状态，没有跨进程租约需要释放。
int MPPOSIXSerializer::unlock(const DoutPrefixProvider *dpp, optional_yield y)
{
  clear_locked();
  return 0;
}

// 本地存储类别迁移尚未实现，调用者会收到明确错误。
int POSIXObject::transition(Bucket* bucket,
			    const rgw_placement_rule& placement_rule,
			    const real_time& mtime,
			    uint64_t olh_epoch,
			    const DoutPrefixProvider* dpp,
			    optional_yield y,
                            uint32_t flags)
{
  return -ERR_NOT_IMPLEMENTED;
}

// 云端分层迁移在提交数据之前即返回未实现。
int POSIXObject::transition_to_cloud(Bucket* bucket,
			   rgw::sal::PlacementTier* tier,
			   rgw_bucket_dir_entry& o,
			   std::set<std::string>& cloud_targets,
			   CephContext* cct,
			   bool update_object,
			   const DoutPrefixProvider* dpp,
			   optional_yield y)
{
  return -ERR_NOT_IMPLEMENTED;
}

// 云端恢复未启动后台任务，也没有回填进度。
int POSIXObject::restore_obj_from_cloud(Bucket* bucket,
          rgw::sal::PlacementTier* tier,
	  CephContext* cct,
          std::optional<uint64_t> days,
          bool& in_progress,
	  uint64_t& size,
          const DoutPrefixProvider* dpp, 
          optional_yield y)
{
  return -ERR_NOT_IMPLEMENTED;
}

// 两个放置规则直接按其相等运算判断是否一致。
bool POSIXObject::placement_rules_match(rgw_placement_rule& r1, rgw_placement_rule& r2)
{
  return (r1 == r2);
}

int POSIXObject::dump_obj_layout(const DoutPrefixProvider *dpp, optional_yield y, Formatter* f)
{
    return 0;
}

// Swift 历史恢复入口直接返回，未设置恢复结果。
int POSIXObject::swift_versioning_restore(const ACLOwner& owner, const rgw_user& remote_user, bool& restored,
				       const DoutPrefixProvider* dpp, optional_yield y)
{
  return 0;
}

// Swift 历史复制入口未生成额外副本。
int POSIXObject::swift_versioning_copy(const ACLOwner& owner, const rgw_user& remote_user,
				    const DoutPrefixProvider* dpp, optional_yield y)
{
  return 0;
}

// 按键读取对象映射没有填充输出属性表。
int POSIXObject::omap_get_vals_by_keys(const DoutPrefixProvider *dpp, const std::string& oid,
					  const std::set<std::string>& keys,
					  Attrs* vals)
{
  /* TODO Figure out omap */
  return 0;
}

// 对象映射写入没有持久化键值，也未检查存在条件。
int POSIXObject::omap_set_val_by_key(const DoutPrefixProvider *dpp, const std::string& key, bufferlist& val,
					bool must_exist, optional_yield y)
{
  /* TODO Figure out omap */
  return 0;
}

// 修改系统文件归属，当前未将网关所有者转换为系统身份。
int POSIXObject::chown(const DoutPrefixProvider* dpp,
                       const rgw_owner& new_owner,
                       const std::string& new_owner_name,
                       optional_yield y)
{
  POSIXBucket *b = static_cast<POSIXBucket*>(get_bucket());
  // 缺少桶目录时不能构造相对路径。
  if (!b) {
      ldpp_dout(dpp, 0) << "ERROR: could not get bucket for " << get_name() << dendl;
      return -EINVAL;
  }
  /* TODO Get UID from user */
  // 用户号和组号都固定为零，与传入的所有者无关。
  int uid = 0;
  int gid = 0;

  // 以含实例的名字定位并拒绝跟随链接，失败时返回负错误码。
  int ret = fchownat(b->get_dir_fd(dpp), get_fname(/*use_version=*/true).c_str(), uid, gid, AT_SYMLINK_NOFOLLOW);
  if (ret < 0) {
    ret = errno;
    ldpp_dout(dpp, 0) << "ERROR: could not remove object " << get_name() << ": "
      << cpp_strerror(ret) << dendl;
    return -ret;
    }

  return 0;
}

// 此入口未填写版本键，实际实例号由实体状态查询取得。
int POSIXObject::get_cur_version(const DoutPrefixProvider* dpp, rgw_obj_key& key)
{
  return 0;
}

// 分段目录移入版本容器后，通过此入口重设当前链接。
int POSIXObject::set_cur_version(const DoutPrefixProvider *dpp)
{
  // 调用方需已把目标绑定为版本目录。
  VersionedDirectory* vdir = static_cast<VersionedDirectory*>(ent.get());
  std::unique_ptr<FSEnt> child;
  // 先按完整实例名查找移动后的子项，查找失败不改链接。
  int ret = vdir->get_ent(dpp, null_yield, get_fname(true), std::string(), child);
  if (ret < 0)
    return ret;

  // 链接指向已具名的实例，创建错误直接上报。
  ret = vdir->set_cur_version_ent(dpp, child.get());
  return ret;
}

// 从底层实体同步对象的存在性、版本、逻辑大小和修改时间。
int POSIXObject::stat(const DoutPrefixProvider* dpp)
{
  int ret;

  // 尚无实体时按共享基本名查找，实例号另交版本目录解析。
  if (!ent) {
    ret = static_cast<POSIXBucket *>(bucket)->get_dir()->get_ent(
        dpp, null_yield, get_fname(/*use_version=*/false), state.obj.key.instance, ent);
    // 查找失败先清除存在标志，供只关心存在性的调用者使用。
    if (ret < 0) {
      state.exists = false;
      return ret;
    }
  }

  // 派生实体会进一步解析分段长度或当前版本。
  ret = ent->stat(dpp);
  // 实体状态查询失败也把对象标为不存在。
  if (ret < 0) {
    state.exists = false;
    return ret;
  }

  // 仅在请求未指定实例时把解析出的当前版本写回对象键。
  if (state.obj.key.instance.empty()) {
    state.obj.key.instance = ent->get_cur_version();
  }

  // 查询成功与实体存在分开记录，无实体时不刷新大小和时间。
  state.exists = ent->exists();
  if (!state.exists) {
    return 0;
  }

  // 正文大小与计费大小都取实体报告的字节数。
  state.accounted_size = state.size = ent->get_stx().stx_size;
  state.mtime = from_statx_timestamp(ent->get_stx().stx_mtime);

  return 0;
}

// 按预期类型构造内存实体，文件系统创建留到打开阶段。
int POSIXObject::make_ent(ObjectType type)
{
  // 已经持有实体时不按新传入的类型重新分配。
  if (ent)
    return 0;

  switch (type.type) {
    // 未知类型没有可用的读写实现。
    case ObjectType::UNKNOWN:
      return -EINVAL;
    // 普通文件直接使用包含实例信息的路径编码。
    case ObjectType::FILE:
      ent = std::make_unique<File>(
          get_fname(/*use_version=*/true), static_cast<POSIXBucket *>(bucket)->get_dir(), driver->ctx());
      break;
    // 目录包装借用桶目录作为父实体。
    case ObjectType::DIRECTORY:
      ent = std::make_unique<Directory>(
          get_fname(/*use_version=*/true), static_cast<POSIXBucket *>(bucket)->get_dir(), driver->ctx());
      break;
    // 链接包装在查询时才解析目标。
    case ObjectType::SYMLINK:
      ent = std::make_unique<Symlink>(
          get_fname(/*use_version=*/true), static_cast<POSIXBucket *>(bucket)->get_dir(), driver->ctx());
      break;
    // 分段对象由专用目录负责聚合多个文件。
    case ObjectType::MULTIPART:
      ent = std::make_unique<MPDirectory>(
          get_fname(/*use_version=*/true), static_cast<POSIXBucket *>(bucket)->get_dir(), driver->ctx());
      break;
    // 版本目录用共享基本名，内部实例号单独保存。
    case ObjectType::VERSIONED:
      ent = std::make_unique<VersionedDirectory>(
          get_fname(/*use_version=*/false), static_cast<POSIXBucket *>(bucket)->get_dir(), get_instance(), driver->ctx());
      break;
  }

  return 0;
}

// 从已有属性恢复所有者标识，再向用户库请求详细信息。
int POSIXObject::get_owner(const DoutPrefixProvider *dpp, optional_yield y, std::unique_ptr<User> *owner)
{
  POSIXOwner o;
  // 私有属性缺失或损坏时无法确定用户，直接返回解码错误。
  int ret = decode_owner(get_attrs(), o);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__
        << ": No " RGW_POSIX_ATTR_OWNER " attr" << dendl;
    return ret;
  }

  // 先交出用户包装，此处未向调用方返回用户详情的加载错误。
  *owner = driver->get_user(o.user);
  (*owner)->load_user(dpp, y);
  return 0;
}

// 读操作借用当前对象，在准备阶段检查读取条件。
std::unique_ptr<Object::ReadOp> POSIXObject::get_read_op()
{
  return std::make_unique<POSIXReadOp>(this);
}

// 删除操作借用当前对象，完成后从对象取回版本删除结果。
std::unique_ptr<Object::DeleteOp> POSIXObject::get_delete_op()
{
  return std::make_unique<POSIXDeleteOp>(this);
}

// 根据是否允许创建和是否暂存，选取实体并取得可操作的描述符。
int POSIXObject::open(const DoutPrefixProvider* dpp, bool create, bool temp_file)
{
  int ret{0};

  // 未绑定实体时先尝试识别磁盘上的实际类型。
  if (!ent) {
    ret = stat(dpp);
    if (ret < 0) {
      // 只读路径直接传播查找错误，允许创建时则继续选择实体。
      if (!create) {
	return ret;
      }
      // 桶开启版本管理时准备版本容器，否则准备普通文件。
      if (versioned()) {
        ret = make_ent(ObjectType::VERSIONED);
      } else {
        ret = make_ent(ObjectType::FILE);
      }
    }
  }
  // 实体构造失败时不能继续调用创建入口。
  if (ret < 0) {
    return ret;
  }

  // 即使已有实体，创建请求也要为此次写入准备文件。
  if (create) {
    // 临时标志交给具体类型解释，普通写入由此取得匿名文件。
    ret = ent->create(dpp, nullptr, temp_file);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: could not create " << ent->get_name() << dendl;
      return ret;
    }
  }

  // 最后打开实体，已有描述符的文件会直接复用它。
  return ent->open(dpp);
}

// 先发布文件系统名字，再从对象状态生成列举缓存记录。
int POSIXObject::link_temp_file(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 给本次发布生成隐藏中间名，降低并发写入的名称冲突。
  std::string temp_fname = gen_temp_fname();
  // 版本实体还会更新当前链接，失败时不再主动填充缓存。
  int ret = ent->link_temp_file(dpp, y, temp_fname);
  if (ret < 0)
    return ret;
 
  // 此时底层可能已改名，后续缺桶或状态错误都不会撤销发布。
  POSIXBucket *b = static_cast<POSIXBucket *>(get_bucket());
  if (!b) {
    ldpp_dout(dpp, 0) << "ERROR: could not get bucket for " << get_name()
		      << dendl;
    return -EINVAL;
  }

  // 确认发布后的实体仍可打开，再准备列举需要的状态。
  ret = open(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 20)
        << "ERROR: POSIXAtomicWriter failed opening file" << dendl;
    return ret;
  }

  // 同步大小和时间，这里没有强制丢弃实体原有的状态快照。
  ret = stat(dpp);
  if (ret < 0) {
    ldpp_dout(dpp, 20)
        << "ERROR: POSIXAtomicWriter failed closing file" << dendl;
    return ret;
  }

  // 回调同步借用桶指针，生成条目失败也不会把错误传给写入器。
  fill_cache( nullptr, null_yield,
      [&](const DoutPrefixProvider *dpp, rgw_bucket_dir_entry &bde) -> int {
	// 命中桶缓存时解锁后另开写事务提交该项，未命中则留给首次列举扫描目录。
	driver->get_bucket_cache()->add_entry(dpp, b->get_name(), bde);
	// 即使缓存入口没有写入条目，也允许生成器继续处理下一项。
	return 0;
      });
  return 0;
}


// 仅在已持有实体时关闭，保留包装以便之后再次打开。
int POSIXObject::close()
{
  if (ent)
    return ent->close();

  return 0;
}

// 按字节范围读已绑定实体，缺少实体时报告对象不存在。
int POSIXObject::read(int64_t ofs, int64_t left, bufferlist& bl,
		      const DoutPrefixProvider* dpp, optional_yield y)
{
  if (!ent)
    return -ENOENT;
  // 实际读取可短于请求长度，调用者按返回字节数继续。
  return ent->read(ofs, left, bl, dpp, y);
}

// 写入依赖准备阶段已经绑定实体并打开文件。
int POSIXObject::write(int64_t ofs, bufferlist& bl, const DoutPrefixProvider* dpp,
		       optional_yield y)
{
  return ent->write(ofs, bl, dpp, y);
}

// 把当前对象属性表写到实际实体，不附加桶级属性。
int POSIXObject::write_attrs(const DoutPrefixProvider* dpp, optional_yield y)
{
  return ent->write_attrs(dpp, y, state.attrset, nullptr);
}

// 读取正文前先补齐对象元数据，再判断请求中的时间和标签条件。
int POSIXObject::POSIXReadOp::prepare(optional_yield y, const DoutPrefixProvider* dpp)
{
  // 状态查询提供版本、大小和时间，失败时无需读取属性。
  int ret = source->stat(dpp);
  if (ret < 0)
    return ret;

  // 读取已有属性，避免为已经带标签的文件重算摘要。
  ret = source->get_obj_attrs(y, dpp);
  if (ret < 0)
    return ret;

  bufferlist etag_bl;
  // 外部直接放入的文件可能缺少标签，首次读取时尝试生成并写回。
  if (!source->get_attr(RGW_ATTR_ETAG, etag_bl)) {
    /* Sideloaded file.  Generate necessary attributes. Only done once. */
    int ret = source->generate_attrs(dpp, y);
    // 生成或写回失败都会中止本次读取。
    if (ret < 0) {
	ldpp_dout(dpp, 0) << " ERROR: could not generate attrs for " << source->get_name() << " error: " << cpp_strerror(ret) << dendl;
	return ret;
    }
  }

  // 生成后再次确认标签可取，否则无法执行标签条件检查。
  if (!source->get_attr(RGW_ATTR_ETAG, etag_bl)) {
    return -EINVAL;
  }

  buffer::list manifest_bl;
  // 分段完成时保存的清单可让读请求直接获得段数。
  if (source->get_attr(RGW_POSIX_ATTR_MANIFEST, manifest_bl)) {
    POSIXManifest manifest;
    auto iter = manifest_bl.cbegin();
    try {
      // 尝试解码清单，只把正段数带给请求参数。
      manifest.decode(iter);
      // 只有非零段数才作为分段响应信息返回。
      if (manifest.multipart_part_count > 0) {
        params.parts_count = manifest.multipart_part_count;
      }
    // 清单损坏时忽略段数，仍继续执行读取条件检查。
    } catch (buffer::error& err) {
      // pass
    }
  }

#if 0 // WIP
  if (params.mod_ptr || params.unmod_ptr) {
    obj_time_weight src_weight;
    src_weight.init(astate);
    src_weight.high_precision = params.high_precision_time;

    obj_time_weight dest_weight;
    dest_weight.high_precision = params.high_precision_time;

    if (params.mod_ptr && !params.if_nomatch) {
      dest_weight.init(*params.mod_ptr, params.mod_zone_id, params.mod_pg_ver);
      ldpp_dout(dpp, 10) << "If-Modified-Since: " << dest_weight << " Last-Modified: " << src_weight << dendl;
      if (!(dest_weight < src_weight)) {
        return -ERR_NOT_MODIFIED;
      }
    }

    if (params.unmod_ptr && !params.if_match) {
      dest_weight.init(*params.unmod_ptr, params.mod_zone_id, params.mod_pg_ver);
      ldpp_dout(dpp, 10) << "If-UnModified-Since: " << dest_weight << " Last-Modified: " << src_weight << dendl;
      if (dest_weight < src_weight) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }
#endif

  // 只有请求携带时间条件时才与对象修改时间比较。
  if (params.mod_ptr || params.unmod_ptr) {
    // 同时指定不匹配标签时跳过已修改时间判断。
    if (params.mod_ptr && !params.if_nomatch) {
      ldpp_dout(dpp, 10) << "If-Modified-Since: " << *params.mod_ptr << " Last-Modified: " << source->get_mtime() << dendl;
      // 对象时间未晚于指定时刻，返回未修改。
      if (!(*params.mod_ptr < source->get_mtime())) {
        return -ERR_NOT_MODIFIED;
      }
    }

    // 指定匹配标签时不再单独检查未修改时间。
    if (params.unmod_ptr && !params.if_match) {
      ldpp_dout(dpp, 10) << "If-Modified-Since: " << *params.unmod_ptr << " Last-Modified: " << source->get_mtime() << dendl;
      // 对象比给定时刻更新，未修改的前提不成立。
      if (*params.unmod_ptr < source->get_mtime()) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }

  // 去掉条件标签外围引号，再用已存标签比较。
  if (params.if_match) {
    std::string if_match_str = rgw_string_unquote(params.if_match);
    ldpp_dout(dpp, 10) << "If-Match: " << if_match_str << " ETAG: " << etag_bl.c_str() << dendl;

    // 比较长度取自已存标签，指定范围不同就拒绝读取。
    if (if_match_str.compare(0, etag_bl.length(), etag_bl.c_str(), etag_bl.length()) != 0) {
      return -ERR_PRECONDITION_FAILED;
    }
  }
  // 不匹配条件命中时无需再返回正文。
  if (params.if_nomatch) {
    std::string if_nomatch_str = rgw_string_unquote(params.if_nomatch);
    ldpp_dout(dpp, 10) << "If-No-Match: " << if_nomatch_str << " ETAG: " << etag_bl.c_str() << dendl;
    // 以已存标签长度比较，请求值相同的前缀会触发未修改结果。
    if (if_nomatch_str.compare(0, etag_bl.length(), etag_bl.c_str(), etag_bl.length()) == 0) {
      return -ERR_NOT_MODIFIED;
    }
  }

  // 条件全部通过后才向需要时间的调用者回填修改时间。
  if (params.lastmod) {
    *params.lastmod = source->get_mtime();
  }

  return 0;
}

// 单次读取直接把结束位置加一作为长度传入，没有扣除起始偏移。
int POSIXObject::POSIXReadOp::read(int64_t ofs, int64_t end, bufferlist& bl,
				     optional_yield y, const DoutPrefixProvider* dpp)
{
  return source->read(ofs, end + 1, bl, dpp, y);
}

// 缺失属性的补齐入口当前只生成对象标签。
int POSIXObject::generate_attrs(const DoutPrefixProvider* dpp, optional_yield y)
{
  int ret;

  ret = generate_etag(dpp, y);
  return ret;
}

// 专用分段标签生成入口为空，实际组合发生在上传完成阶段。
int POSIXObject::generate_mp_etag(const DoutPrefixProvider* dpp, optional_yield y)
{
  return 0;
}

// 逐块读取现有正文生成摘要标签，再将其保存到扩展属性。
int POSIXObject::generate_etag(const DoutPrefixProvider* dpp, optional_yield y)
{
  // 从零偏移开始，以状态中记录的对象字节数限制读取。
  int64_t left = get_size();
  int64_t cur_ofs = 0;
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];

  // 每轮使用新缓冲，避免重复计算上一块内容。
  while (left > 0) {
    bufferlist bl;
    // 按当前绝对偏移读取，错误时不写入部分摘要。
    int len = read(cur_ofs, left, bl, dpp, y);
    if (len < 0) {
	ldpp_dout(dpp, 0) << " ERROR: could not read " << get_name() <<
	  " ofs: " << cur_ofs << " error: " << cpp_strerror(len) << dendl;
	return len;
    // 提前读到零字节也结束循环，摘要只覆盖已经读出的内容。
    } else if (len == 0) {
      /* Done */
      break;
    }
    // 将本轮实际读取的字节加入摘要。
    hash.Update((const unsigned char *)bl.c_str(), bl.length());

    // 按短读后的实际长度同时更新余量和下一块起点。
    left -= len;
    cur_ofs += len;
  }

  // 空对象也会完成摘要计算。
  hash.Final(m);
  bufferlist etag_bl;
  // 每个摘要字节转为两位十六进制，另写入字符串结束符。
  append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 1, [&](auto iter) {
    iter = buf_to_hex(m, iter);
    *iter++ = '\0';
    return iter;
  });
  // 将标签插入内存属性表，再把写回结果返回给读取准备阶段。
  get_attrs().emplace(std::move(RGW_ATTR_ETAG), std::move(etag_bl));
  return write_attrs(dpp, y);
}

// 从当前状态取键，按调用方要求决定文件名是否包含实例。
const std::string POSIXObject::get_fname(bool use_version)
{
  return get_key_fname(state.obj.key, use_version);
}

// 为匿名文件生成普通目录扫描会跳过的中间名。
std::string POSIXObject::gen_temp_fname()
{
  std::string temp_fname;
  // 生成函数把结束符计入传入长度，传入八时实际生成七个随机字符。
  enum { RAND_SUFFIX_SIZE = 8 };
  char buf[RAND_SUFFIX_SIZE + 1];

  // 在带实例的文件名后附加随机串，前导点隐藏中间目录项。
  gen_rand_alphanumeric_no_underscore(driver->ctx(), buf, RAND_SUFFIX_SIZE);
  temp_fname = "." + get_fname(/*use_version=*/true) + ".";
  temp_fname.append(buf);

  return temp_fname;
}

// 按包含末字节的范围循环读取，每块同步交给数据回调。
int POSIXObject::POSIXReadOp::iterate(const DoutPrefixProvider* dpp, int64_t ofs,
					int64_t end, RGWGetDataCB* cb, optional_yield y)
{
  int64_t left;
  int64_t cur_ofs = ofs;

  // 负结束位置表示本次不读，否则按闭区间计算剩余字节数。
  if (end < 0)
    left = 0;
  else
    left = end - ofs + 1;

  // 范围耗尽或读取提前结束时停止。
  while (left > 0) {
    bufferlist bl;
    // 从当前对象偏移读取至多剩余长度，读取错误立即返回。
    int len = source->read(cur_ofs, left, bl, dpp, y);
    if (len < 0) {
	ldpp_dout(dpp, 0) << " ERROR: could not read " << source->get_name() <<
	  " ofs: " << cur_ofs << " error: " << cpp_strerror(len) << dendl;
	return len;
    // 零字节按到达末尾处理，不调用空数据回调。
    } else if (len == 0) {
      /* Done */
      break;
    }

    /* Read some */
    // 回调中的零偏移相对本轮缓冲，长度使用实际读取量。
    int ret = cb->handle_data(bl, 0, len);
    // 消费方拒绝当前块时停止后续读取并转交其错误码。
    if (ret < 0) {
	ldpp_dout(dpp, 0) << " ERROR: callback failed on " << source->get_name() << ": " << ret << dendl;
	return ret;
    }

    // 消费成功才推进对象位置，允许一次请求跨越多个分段。
    left -= len;
    cur_ofs += len;
  }

  /* Doesn't seem to be anything needed from params */
  return 0;
}

// 单属性读取区分对象不存在与对象没有可用属性。
int POSIXObject::POSIXReadOp::get_attr(const DoutPrefixProvider* dpp, const char* name, bufferlist& dest, optional_yield y)
{
  // 先检查对象存在性，避免把对象缺失误报为缺键。
  if (!source->check_exists(dpp)) {
    return -ENOENT;
  }
  // 读取属性集合出错和指定键缺失都返回无数据。
  if (source->get_obj_attrs(y, dpp) < 0) {
    return -ENODATA;
  }
  // 仅命中指定名称时才向输出缓冲复制值。
  if (!source->get_attr(name, dest)) {
    return -ENODATA;
  }

  return 0;
}

// 把删除请求转给源对象，并在成功返回后提取版本结果。
int POSIXObject::POSIXDeleteOp::delete_obj(const DoutPrefixProvider* dpp,
					   optional_yield y, uint32_t flags)
{
  // 此路径不提供额外待移除索引列表和版本跟踪器。
  int ret = source->delete_object(dpp, y, flags, nullptr, nullptr);
  if (ret < 0) {
    return ret;
  }
  // 复制删除标记和实例号供请求层生成响应。
  result = source->get_result();
  return 0;
}

// 组合目标路径后由源实体决定复制文件、目录还是链接。
int POSIXObject::copy(const DoutPrefixProvider *dpp, optional_yield y,
                      POSIXBucket *sb, POSIXBucket *db, POSIXObject *dobj)
{
  rgw_obj_key dst_key = dobj->get_key();
  // 显式源实例会覆盖目标键中的实例号。
  if (!get_key().instance.empty())
    dst_key.instance = get_key().instance;

  // 在目标桶目录下按完整编码名执行复制。
  return ent->copy(dpp, y, db->get_dir(), get_key_fname(dst_key, /*use_version=*/true));
}

// 为新上传生成带版本前缀的上传号，区分同一对象的并行上传。
void POSIXMPObj::init_gen(POSIXDriver* driver, const std::string& _oid, ACLOwner& _owner)
{
  char buf[33];
  std::string new_id = MULTIPART_UPLOAD_ID_PREFIX; /* v2 upload id */
  /* Generate an upload ID */

  // 传入的三十二字节包含结束符，实际追加三十一个随机字符。
  gen_rand_alphanumeric(driver->ctx(), buf, sizeof(buf) - 1);
  new_id.append(buf);
  // 用对象名、上传号和所有者初始化上传元信息。
  init(_oid, new_id, _owner);
}

// 从暂存目录中的分段文件恢复大小和提交时保存的段信息。
int POSIXMultipartPart::load(const DoutPrefixProvider* dpp, optional_yield y,
			     POSIXDriver* driver, rgw_obj_key& key)
{
  // 已持有文件包装就直接返回，之前加载失败也可能已设置该指针。
  if (part_file) {
    /* Already loaded */
    return 0;
  }

  // 分段文件位于上传专属目录内，名称不附加对象实例号。
  part_file = std::make_unique<File>(get_key_fname(key, false), upload->get_shadow()->get_dir(), driver->ctx());

  // Stat the part_file object to get things like size
  // 查询实际文件长度，供完成阶段检查最小分段大小。
  int ret = part_file->stat(dpp, y);
  if (ret < 0) {
    return ret;
  }

  Attrs attrs;
  // 从该段自己的扩展属性读取上传记录，读取失败停止加载。
  ret = part_file->read_attrs(dpp, y, attrs);
  if (ret < 0) {
    return ret;
  }

  // 解码结果是布尔值，下面的负值判断无法识别缺键或解码失败。
  ret = decode_attr(attrs, RGW_POSIX_ATTR_MPUPLOAD, info);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ << ": failed to decode part info: " << key << dendl;
    return ret;
  }

  return 0;
}

// 延迟绑定上传暂存桶，仅在允许创建且查无目录时新建。
int POSIXMultipartUpload::load(const DoutPrefixProvider *dpp, bool create)
{
  int ret = 0;
  // 已有暂存桶包装就跳过加载，不重新验证上次加载结果。
  if (!shadow) {
    POSIXBucket* pb = static_cast<POSIXBucket*>(bucket);
    // 暂存目录放在原桶下，使用上传命名空间隐藏其名称。
    std::optional<std::string> ns{mp_ns};

    // 专用分段目录在发布后仍可按分段文件读取正文。
    std::unique_ptr<Directory> mpdir = std::make_unique<MPDirectory>(bucket_fname(get_meta(), ns), pb->get_dir(), driver->ctx());

    // 将目录所有权移给暂存桶，复用桶的属性及列举接口。
    shadow = std::make_unique<POSIXBucket>(driver, std::move(mpdir), rgw_bucket(std::string(), get_meta()), mp_ns);

    // 先尝试读取已有上传，避免无条件重建暂存目录。
    ret = shadow->load_bucket(dpp, null_yield);
    // 只有目录缺失且明确要求创建时才写入新的桶属性。
    if (ret == -ENOENT && create) {
      ret = shadow->create(dpp, null_yield, nullptr);
    }
  }

  return ret;
}

// 构造上传元对象，并把会话中的可选保留策略放入内存属性。
std::unique_ptr<rgw::sal::Object> POSIXMultipartUpload::get_meta_obj()
{
  std::unique_ptr<rgw::sal::Object> meta_obj{nullptr};

  // 尝试绑定暂存桶，此处没有检查加载返回码。
  load(nullptr);

  // 无暂存桶时尝试构造父桶中的占位对象。
  if (!shadow) {
    // This upload doesn't exist, but the API doesn't check this until it calls
    // on the *serializer*. So make a fake object in the parent bucket that
    // doesn't exist.  Put it in the MP namespace just in case.
    meta_obj = bucket->get_object(rgw_obj_key(get_meta(), std::string(), mp_ns));
  }
  // 此处仍无条件访问暂存桶并覆盖前面的对象指针。
  meta_obj = shadow->get_object(rgw_obj_key(get_meta(), std::string()));

  auto posix_meta_obj = static_cast<POSIXObject*>(meta_obj.get());
  rgw::sal::Attrs attrs;
  // 配置了对象保留策略才编码对应属性。
  if (obj_retention) {
    buffer::list obj_retention_bl;
    obj_retention->encode(obj_retention_bl);
    attrs[RGW_ATTR_OBJECT_RETENTION] = std::move(obj_retention_bl);
  }
  // 法律保留标记独立编码，可与保留期限同时存在。
  if (obj_legal_hold) {
    buffer::list obj_legal_hold_bl;
    obj_legal_hold->encode(obj_legal_hold_bl);
    attrs[RGW_ATTR_OBJECT_LEGAL_HOLD] = std::move(obj_legal_hold_bl);
  }
  // 先设置内存属性，持久化由上传初始化路径执行。
  posix_meta_obj->set_attrs(attrs);

  return meta_obj;
}

// 初始化一次上传，先建立暂存目录再写独立的元对象。
int POSIXMultipartUpload::init(const DoutPrefixProvider *dpp, optional_yield y,
				ACLOwner& owner, rgw_placement_rule& dest_placement,
				rgw::sal::Attrs& attrs)
{
  int ret;

  /* Create the shadow bucket */
  // 允许在找不到上传时创建暂存桶，失败时不再创建元文件。
  ret = load(dpp, true);
  if (ret < 0) {
    ldpp_dout(dpp, 0) << " ERROR: could not get shadow dir for mp upload "
      << get_key() << dendl;
    return ret;
  }

  /* Now create the meta object */
  std::unique_ptr<rgw::sal::Object> meta_obj;

  // 元对象属于上传会话，保存恢复会话所需的配置。
  meta_obj = get_meta_obj();

  // 按具名文件打开或创建，失败时已创建的暂存目录仍可能存在。
  ret = static_cast<POSIXObject*>(meta_obj.get())->open(dpp, true);
  if (ret < 0) {
    return ret;
  }

  // 将校验算法和标志保存到上传记录，后续请求可据此恢复。
  mp_obj.upload_info.cksum_type = cksum_type;
  mp_obj.upload_info.cksum_flags = cksum_flags;

  // 显式记录是否提供保留策略，区分缺省值和未设置。
  if (obj_retention) {
    mp_obj.upload_info.obj_retention_exist = true;
    mp_obj.upload_info.obj_retention = *obj_retention;
  }
  // 法律保留同样通过存在位决定恢复时是否采用。
  if (obj_legal_hold) {
    mp_obj.upload_info.obj_legal_hold_exist = true;
    mp_obj.upload_info.obj_legal_hold = *obj_legal_hold;
  }

  // 放置规则和所有者随上传对象一起编码。
  mp_obj.upload_info.dest_placement = dest_placement;
  mp_obj.owner = owner;

  bufferlist bl;
  encode(mp_obj, bl);

  // 属性键在元文件上保存整个会话，在分段文件上则保存单段信息。
  attrs[RGW_POSIX_ATTR_MPUPLOAD] = bl;

  // 通过批量属性入口写入，底层写回错误可能未传到本层。
  return meta_obj->set_obj_attrs(dpp, &attrs, nullptr, y, rgw::sal::FLAG_LOG_OP);
}

// 在上传暂存桶中按分段前缀和段号标记分页列举。
int POSIXMultipartUpload::list_parts(const DoutPrefixProvider *dpp, CephContext *cct,
				      int num_parts, int marker,
				      int *next_marker, bool *truncated, optional_yield y,
				      bool assume_unsorted)
{
  int ret;
  // 没有成功装入分段时输出的下一标记保持零。
  int last_num = 0;

  // 这里只加载已有上传，不创建新目录。
  ret = load(dpp);
  if (ret < 0) {
    return ret;
  }

  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;

  // 前缀限定分段文件，标记使用与写入端一致的补零段号。
  params.prefix = MP_OBJ_PART_PFX;
  params.marker = MP_OBJ_PART_PFX + fmt::format("{:0>5}", marker);
  // 标记和查询都限定到分段命名空间。
  params.marker.ns = mp_ns;
  params.ns = mp_ns;

  // 多请求一条用来判断截断，返回的对象还需逐项读取分段信息。
  ret = shadow->list(dpp, params, num_parts + 1, results, y);
  if (ret < 0) {
    return ret;
  }
  // 逐条恢复分段包装，列表里的名称不能直接作为目录内文件名。
  for (rgw_bucket_dir_entry& ent : results.objs) {
    std::unique_ptr<MultipartPart> part = std::make_unique<POSIXMultipartPart>(this);
    POSIXMultipartPart* ppart = static_cast<POSIXMultipartPart*>(part.get());

    rgw_obj_key key(ent.key);
    // Parts are namespaced in the bucket listing
    // 去除列举阶段附加的命名空间，再定位真实文件。
    key.ns.clear();
    ret = ppart->load(dpp, y, driver, key);
    // 加载失败的条目不加入分段表，成功时按记录中的段号存放。
    if (ret == 0) {
      /* Skip anything that's not a part */
      last_num = part->get_num();
      parts[part->get_num()] = std::move(part);
    }
    // 以成员表的当前大小判断是否满页，这里没有先清空上页内容。
    if (parts.size() == (ulong)num_parts)
      break;
  }

  // 截断标志来自桶列举结果，未按成功加载数重新计算。
  if (truncated)
    *truncated = results.is_truncated;

  // 续列使用最后成功装入的段号。
  if (next_marker)
    *next_marker = last_num;

  return 0;
}

// 中止上传时递归移除整个暂存桶。
int POSIXMultipartUpload::abort(const DoutPrefixProvider *dpp, CephContext *cct, optional_yield y)
{
  int ret;

  // 先加载会话，失败时保留尚未清理的暂存内容。
  ret = load(dpp);
  if (ret < 0) {
    // 与完成路径不同，缺失分支没有在错误常量前加负号。
    if (ret == -ENOENT)
      ret = ERR_NO_SUCH_UPLOAD;
    return ret;
  }

  // 删除结果没有传给调用方，返回成功不能确认所有分段均已清理。
  shadow->remove(dpp, true, y);

  return 0;
}

// 完成整次上传时核对分段清单、生成组合标签并发布整个暂存目录。
int POSIXMultipartUpload::complete(const DoutPrefixProvider *dpp,
				    optional_yield y, CephContext* cct,
				    std::map<int, std::string>& part_etags,
				    std::list<rgw_obj_index_key>& remove_objs,
				    uint64_t& accounted_size, bool& compressed,
				    RGWCompressionInfo& cs_info, off_t& ofs,
				    std::string& tag, ACLOwner& owner,
				    uint64_t olh_epoch,
				    rgw::sal::Object* target_obj,
				    prefix_map_t& processed_prefixes,
            const char *if_match,
            const char *if_nomatch)
{
  // 组合摘要的输入是各段标签还原出的二进制摘要。
  char final_etag[CEPH_CRYPTO_MD5_DIGESTSIZE];
  MD5 hash;
  // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
  hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  bool truncated;
  int ret;

  // 分别累计列举到的段数和实际参与匹配的段数。
  int total_parts = 0;
  int handled_parts = 0;
  // 从段号零之后开始，每页请求一千段，list_parts 会向桶多取一项判断截断。
  int max_parts = 1000;
  int marker = 0;
  // 配置给出非末段允许的最小字节数。
  uint64_t min_part_size = cct->_conf->rgw_multipart_min_part_size;
  // 按请求段号顺序推进标签迭代器，结果属性直接写入目标对象的表。
  auto etags_iter = part_etags.begin();
  rgw::sal::Attrs& attrs = target_obj->get_attrs();

  // 从零累计逻辑结束偏移和计费字节数。
  ofs = accounted_size = 0;

  do {
    // 上一页返回的末段号作为下一页起点，截断标志控制循环。
    ret = list_parts(dpp, cct, max_parts, marker, &marker, &truncated, y);
    // 暂存目录缺失转换为上传不存在，其他负错误原样返回。
    if (ret == -ENOENT) {
      ret = -ERR_NO_SUCH_UPLOAD;
    }
    // 列举失败时直接结束，尚未移动上传目录。
    if (ret < 0)
      return ret;

    // list_parts 未清空成员表，跨页累加时会重复计入保留的旧段。
    total_parts += parts.size();
    // 直到末页才比较列举总数与请求清单长度。
    if (!truncated && total_parts != (int)part_etags.size()) {
      ldpp_dout(dpp, 0) << "NOTICE: total parts mismatch: have: " << total_parts
		       << " expected: " << part_etags.size() << dendl;
      ret = -ERR_INVALID_PART;
      return ret;
    }

    // 按段号同时推进请求清单和已上传分段，任意一方耗尽即退出本轮。
    for (auto obj_iter = parts.begin(); etags_iter != part_etags.end() && obj_iter != parts.end(); ++etags_iter, ++obj_iter, ++handled_parts) {
      POSIXMultipartPart* part = static_cast<rgw::sal::POSIXMultipartPart*>(obj_iter->second.get());
      // 校验使用分段文件的实际字节数。
      uint64_t part_size = part->get_size();
      // 只有请求中的最后一段允许小于最小段长。
      if (handled_parts < (int)part_etags.size() - 1 &&
          part_size < min_part_size) {
        ret = -ERR_TOO_SMALL;
        return ret;
      }

      char petag[CEPH_CRYPTO_MD5_DIGESTSIZE];
      // 对应位置的段号必须相同，数量相等不足以证明清单正确。
      if (etags_iter->first != (int)obj_iter->first) {
        ldpp_dout(dpp, 0) << "NOTICE: parts num mismatch: next requested: "
			 << etags_iter->first << " next uploaded: "
			 << obj_iter->first << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }
      // 去掉请求标签外围引号，再与该段提交时保存的标签完整比较。
      std::string part_etag = rgw_string_unquote(etags_iter->second);
      // 标签不同则拒绝发布，保留暂存目录供后续处理。
      if (part_etag.compare(part->get_etag()) != 0) {
        ldpp_dout(dpp, 0) << "NOTICE: etag mismatch: part: " << etags_iter->first
			 << " etag: " << etags_iter->second << dendl;
        ret = -ERR_INVALID_PART;
        return ret;
      }

      // 将十六进制标签还原为固定长度的摘要字节。
      hex_to_buf(part->get_etag().c_str(), petag,
		CEPH_CRYPTO_MD5_DIGESTSIZE);
      // 按段号顺序追加摘要，不需要重读各段正文。
      hash.Update((const unsigned char *)petag, sizeof(petag));

      // Compression is not supported yet
#if 0
      RGWUploadPartInfo& obj_part = part->info;

      bool part_compressed = (obj_part.cs_info.compression_type != "none");
      if ((handled_parts > 0) &&
          ((part_compressed != compressed) ||
            (cs_info.compression_type != obj_part.cs_info.compression_type))) {
          ldpp_dout(dpp, 0) << "ERROR: compression type was changed during multipart upload ("
                           << cs_info.compression_type << ">>" << obj_part.cs_info.compression_type << ")" << dendl;
          ret = -ERR_INVALID_PART;
          return ret;
      }

      if (part_compressed) {
        int64_t new_ofs; // offset in compression data for new part
        if (cs_info.blocks.size() > 0)
          new_ofs = cs_info.blocks.back().new_ofs + cs_info.blocks.back().len;
        else
          new_ofs = 0;
        for (const auto& block : obj_part.cs_info.blocks) {
          compression_block cb;
          cb.old_ofs = block.old_ofs + cs_info.orig_size;
          cb.new_ofs = new_ofs;
          cb.len = block.len;
          cs_info.blocks.push_back(cb);
          new_ofs = cb.new_ofs + cb.len;
        }
        if (!compressed)
          cs_info.compression_type = obj_part.cs_info.compression_type;
        cs_info.orig_size += obj_part.cs_info.orig_size;
        compressed = true;
      }
#endif

      // 当前启用路径给逻辑偏移和计费量累加同一段长度。
      ofs += part->get_size();
      accounted_size += part->get_size();
    }
  // 只有列举报告截断才继续取下一页。
  } while (truncated);
  // 全部分段校验结束后生成组合摘要。
  hash.Final((unsigned char *)final_etag);

  bufferlist etag_bl;
  // 最终标签由摘要的十六进制文本、连字符及请求段数组成。
  append_bl(etag_bl, CEPH_CRYPTO_MD5_DIGESTSIZE * 2 + 16, [&](auto iter) {
    iter = buf_to_hex(final_etag, iter);
    iter = fmt::format_to(iter, "-{}", part_etags.size());
    return iter;
  });

  // 先更新目标属性表，此时目录还在上传暂存位置。
  attrs[RGW_ATTR_ETAG] = std::move(etag_bl);

  // 仅当传入的压缩标志为真时附上压缩信息。
  if (compressed) {
    // write compression attribute to full object
    bufferlist tmp;
    encode(cs_info, tmp);
    attrs[RGW_ATTR_COMPRESSION] = tmp;
  }

  {
    // 单独保存段数，读请求可从清单取得该值。
    POSIXManifest manifest;
    // 清单记录列举累计数，组合标签后缀使用请求清单长度。
    manifest.multipart_part_count = total_parts;
    buffer::list manifest_bl;
    manifest.encode(manifest_bl);
    attrs[RGW_POSIX_ATTR_MANIFEST] = std::move(manifest_bl);

    // 改名前将对象属性写到暂存目录，写回失败则不进入发布步骤。
    ret = shadow->merge_and_store_attrs(dpp, attrs, y);
    if (ret < 0) {
      return ret;
    }
  }

  // Rename to target_obj
  // 此路径未检查传入的 if_match 和 if_nomatch，直接移动或交换整个分段目录。
  ret = shadow->rename(dpp, y, target_obj);
  // 改名入口也可能在交换后清理旧项时失败，不能据此断言目标未变。
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to rename to final name " << target_obj->get_name()
		      << ": " << cpp_strerror(ret) << dendl;
    return ret;
  }

  // 按目标所属桶判断是否还需切换版本链接。
  POSIXObject *to = static_cast<POSIXObject*>(target_obj);
  POSIXBucket *sb = static_cast<POSIXBucket*>(target_obj->get_bucket());
  // 版本桶还需把当前链接切换到刚移入的实例目录。
  if (sb->versioned()) {
    ret = to->set_cur_version(dpp);
    // 链接失败直接返回，不会把目录移回上传位置。
    if (ret < 0) {
      return ret;
    }
  }
  // 此处没有主动添加列举缓存条目，成功后请求层还会尝试删除上传元对象。
  return 0;
}

// 独立清理孤立分段的接口明确返回不支持。
int POSIXMultipartUpload::cleanup_orphaned_parts(const DoutPrefixProvider *dpp,
    CephContext *cct, optional_yield y,
    const rgw_obj& obj,
    std::list<rgw_obj_index_key>& remove_objs,
    prefix_map_t& processed_prefixes)
{
  return -ENOTSUP;
}

// 按需读取上传属性或恢复放置规则，规则指针借用会话内的存储。
int POSIXMultipartUpload::get_info(const DoutPrefixProvider *dpp, optional_yield y,
				   rgw_placement_rule** rule, rgw::sal::Attrs* attrs)
{
  std::unique_ptr<rgw::sal::Object> meta_obj;
  int ret;

  // 两种输出都未请求时无需打开元对象。
  if (!rule && !attrs) {
    return 0;
  }

  // 调用方要求属性时先读取元文件，读取失败不复制结果。
  if (attrs) {
      meta_obj = get_meta_obj();
      int ret = meta_obj->get_obj_attrs(y, dpp);
      if (ret < 0) {
	ldpp_dout(dpp, 0) << " ERROR: could not get meta object for mp upload "
	  << get_key() << dendl;
	return ret;
      }
      // 把属性表复制给调用方，使结果独立于局部元对象。
      *attrs = meta_obj->get_attrs();
  }

  // 只有请求规则时才同时恢复保留策略和校验配置。
  if (rule) {
    // 放置名为空表示还需从元对象恢复会话记录。
    if (mp_obj.upload_info.dest_placement.name.empty()) {
      // 如果前面没有取过元对象，则在这里创建包装。
      if (!meta_obj) {
	meta_obj = get_meta_obj();
      }
      // 即使已取得包装也再次读取属性，失败时不返回规则指针。
      ret = meta_obj->get_obj_attrs(y, dpp);
      if (ret < 0) {
        ldpp_dout(dpp, 0) << " ERROR: could not get meta object for mp upload "
                          << get_key() << dendl;
        return ret;
      }
      // 解码返回布尔值，下面的负值检查不能拦住解码失败。
      ret = decode_attr(meta_obj->get_attrs(), RGW_POSIX_ATTR_MPUPLOAD, mp_obj);
      if (ret < 0) {
	ldpp_dout(dpp, 0) << " ERROR: could not get meta object attrs for mp upload "
	  << get_key() << dendl;
	return ret;
      }
    }
    // 返回成员地址，调用者若要跨会话使用需先复制规则。
    *rule = &mp_obj.upload_info.dest_placement;

    // 仅恢复明确保存过的保留期限。
    if (mp_obj.upload_info.obj_retention_exist) {
      obj_retention = mp_obj.upload_info.obj_retention;
    }
    // 法律保留状态有独立的存在标志。
    if (mp_obj.upload_info.obj_legal_hold_exist) {
      obj_legal_hold = mp_obj.upload_info.obj_legal_hold;
    }

    /* no te olvides los cksum */
    // 后续分段写入沿用初始化上传时的校验类型和标志。
    cksum_type = mp_obj.upload_info.cksum_type;
    cksum_flags = mp_obj.upload_info.cksum_flags;
  }

  return 0;
}

// 上传元名称经过路径编码并加隐藏前缀后成为暂存目录名。
std::string POSIXMultipartUpload::get_fname()
{
  std::string name;

  name = "." + mp_ns + "_" + path_encode(get_meta());

  return name;
}

// 分段写请求按段号选择文件，写入器持有独立的目录包装。
std::unique_ptr<Writer> POSIXMultipartUpload::get_writer(
				  const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* _head_obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t part_num,
				  const std::string& part_num_str)
{
  // 根据数值段号重新生成标准名称，不直接使用请求中的段号字符串。
  std::string fname = MP_OBJ_PART_PFX + fmt::format("{:0>5}", part_num);
  rgw_obj_key part_key(fname);

  // 尝试加载暂存目录，这里没有检查加载返回码。
  load(dpp);

  // 请求层已复制放置规则，写入器另持目录副本和段文件，局部上传会话可随即析构。
  return std::make_unique<POSIXMultipartWriter>(dpp, y, shadow.get(), part_key,
                                                driver, owner,
                                                ptail_placement_rule, part_num);
}

// 在上传目录中直接创建具名分段文件。
int POSIXMultipartWriter::prepare(optional_yield y)
{
  // 具名创建不截断旧文件，重传同一段号且新正文更短时可能保留旧尾部。
  int ret = part_file->create(dpp, /*existed=*/nullptr, /*tempfile=*/false);
  if (ret < 0) {
    return ret;
  }

  // 创建成功后复用文件描述符，供后续分块写入。
  return part_file->open(dpp);
}

// 按分段内的字节偏移同步写入，尚未发布整对象。
int POSIXMultipartWriter::process(bufferlist&& data, uint64_t offset)
{
  return part_file->write(offset, data, dpp, null_yield);
}

// 单段完成只检查匹配条件、保存分段元数据并关闭文件。
int POSIXMultipartWriter::complete(
		       size_t accounted_size,
		       const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  int ret;
  // 单段记录不保存正文长度，后续从分段文件状态取得字节数。
  POSIXUploadPartInfo info;

  // 这里仅处理匹配条件，检查发生在该段正文写入之后。
  if (if_match) {
    // 新包装的存在标志初始为假，具名创建和写入都不更新它，已有段也可能被拒绝。
    if (strcmp(if_match, "*") == 0) {
      // test the object is existing
      if (!part_file->exists()) {
        return -ERR_PRECONDITION_FAILED;
      }
    } else {
      Attrs attrs;
      bufferlist bl;
      // 具体标签条件需要先读分段已有属性，失败按前提不成立处理。
      ret = part_file->read_attrs(rctx.dpp, rctx.y, attrs);
      if (ret < 0) {
        return -ERR_PRECONDITION_FAILED;
      }
      // 没有旧标签可比较时也拒绝完成。
      if (!get_attr(attrs, RGW_ATTR_ETAG, bl)) {
        return -ERR_PRECONDITION_FAILED;
      }
      // 以已存标签的字节长度比较，内容不符则不写新属性。
      if (strncmp(if_match, bl.c_str(), bl.length()) != 0) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }

  // 保存段号、标签、可选校验和及传入的修改时间，供整次上传核对。
  info.num = part_num;
  info.etag = etag;
  info.cksum = cksum;
  // 这里记录传入的设置时间，没有回填修改时间输出指针。
  info.mtime = set_mtime;

  bufferlist bl;
  // 编码单段记录，使用与会话元文件相同的私有属性键。
  encode(info, bl);
  attrs[RGW_POSIX_ATTR_MPUPLOAD] = bl;

  // 属性失败直接返回，已写入的具名分段文件不会在此删除。
  ret = part_file->write_attrs(rctx.dpp, rctx.y, attrs, /*extra_attrs=*/nullptr);
  if (ret < 0) {
    ldpp_dout(rctx.dpp, 20) << "ERROR: failed writing attrs for " << part_file->get_name() << dendl;
    return ret;
  }

  // 同步并关闭该段，关闭错误也会阻止单段成功应答。
  ret = part_file->close();
  if (ret < 0) {
    ldpp_dout(rctx.dpp, 20) << "ERROR: failed closing file" << dendl;
    return ret;
  }

  return 0;
}

// 为普通整对象写入准备临时实体，并尝试保留旧属性用于条件检查。
int POSIXAtomicWriter::prepare(optional_yield y)
{
  int ret;

  // 暂停版本控制的桶仍满足 versioned()，普通 PUT 此时已由 RGWPutObj 清空实例号。
  if (obj->versioned()) {
    ret = obj->make_ent(ObjectType::VERSIONED);
  } else {
    // 未启用版本目录时由普通文件承载暂存正文。
    ret = obj->make_ent(ObjectType::FILE);
  }
  // 无法建立实体包装时还不能开始接收正文。
  if (ret < 0) {
    return ret;
  }
  // 尝试读取旧属性，新对象可能不存在，此处没有按读取结果中止。
  obj->get_obj_attrs(y, dpp);
  // 忽略关闭错误并复用原包装，已读属性和状态快照都未清空。
  obj->close();
  // 同时要求创建和暂存，普通文件由此打开匿名文件。
  return obj->open(dpp, true, true);
}

// 每次接收一块正文并同步写到指定偏移，空块也经过同一入口。
int POSIXAtomicWriter::process(bufferlist&& data, uint64_t offset)
{
  // 普通文件同步写入，不保留本块供异步回调使用，末尾空块也不触发改名或 fsync。
  return obj->write(offset, data, dpp, null_yield);
}

// 核对覆盖条件后写属性、发布名字并更新配额，几个阶段可分别失败。
int POSIXAtomicWriter::complete(size_t accounted_size, const std::string& etag,
                       ceph::real_time *mtime, ceph::real_time set_mtime,
                       std::map<std::string, bufferlist>& attrs,
		       const std::optional<rgw::cksum::Cksum>& cksum,
                       ceph::real_time delete_at,
                       const char *if_match, const char *if_nomatch,
                       const std::string *user_data,
                       rgw_zone_set *zones_trace, bool *canceled,
                       const req_context& rctx,
                       uint32_t flags)
{
  int ret;
  // 缺省旧大小为零，存在性检查依据对象状态而非临时文件已写字节数。
  uint64_t orig_size = 0;
  // 普通文件按最终名查询或复用快照，查询失败和目标缺失都会使存在标志为假。
  auto exists = obj->check_exists(dpp);
  // 只有状态查询表明存在时才采用原对象大小。
  if (exists) {
    // 保存覆盖前查询到的字节数，供最后的统计调用使用。
    orig_size = obj->get_size();
  }

  // 条件检查和后续改名之间没有在此持锁，不能排除另一写者插入。
  if (if_match) {
    // 通配匹配要求目标已存在，不要求读取旧标签。
    if (strcmp(if_match, "*") == 0) {
      // test the object is existing
      if (!exists) {
	return -ERR_PRECONDITION_FAILED;
      }
    } else {
      bufferlist bl;
      // 具体匹配条件使用对象表中已有的标签，缺失时拒绝发布。
      if (!get_attr(obj->get_attrs(), RGW_ATTR_ETAG, bl)) {
        return -ERR_PRECONDITION_FAILED;
      }
      // 按已存标签长度比较，匹配失败在发布文件之前返回。
      if (strncmp(if_match, bl.c_str(), bl.length()) != 0) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }
  // 不匹配条件独立检查，即使前面的匹配条件已通过。
  if (if_nomatch) {
    // 通配条件只检查上面取得的存在标志，后续改名并未要求目标仍不存在。
    if (strcmp(if_nomatch, "*") == 0) {
      // test the object is not existing
      if (exists) {
	return -ERR_PRECONDITION_FAILED;
      }
    } else {
      bufferlist bl;
      // 指定具体排除标签时，此实现也把缺少旧标签判为条件失败。
      if (!get_attr(obj->get_attrs(), RGW_ATTR_ETAG, bl)) {
        return -ERR_PRECONDITION_FAILED;
      }
      // 已存标签与请求指定的比较范围相同就拒绝覆盖。
      if (strncmp(if_nomatch, bl.c_str(), bl.length()) == 0) {
        return -ERR_PRECONDITION_FAILED;
      }
    }
  }

  bufferlist owner_bl;
  std::unique_ptr<User> user;
  // 直接按用户类型提取所有者标识，随后查询列举所需的显示名。
  user = driver->get_user(std::get<rgw_user>(owner.id));
  // 用户加载结果未检查，继续采用用户包装中的显示名。
  user->load_user(rctx.dpp, rctx.y);
  // 所有者标识来自请求，显示名来自用户包装。
  POSIXOwner po{std::get<rgw_user>(owner.id), user->get_display_name()};
  // 将用户标识与显示名一起编码进本次请求属性。
  encode(po, owner_bl);
  attrs[RGW_POSIX_ATTR_OWNER] = owner_bl;

  bufferlist type_bl;

  // 用待写属性替换先前读取的对象属性表。
  obj->set_attrs(attrs);
  // 普通文件此时仍由匿名描述符承载，属性写入失败不进入发布步骤。
  ret = obj->write_attrs(rctx.dpp, rctx.y);
  if (ret < 0) {
    ldpp_dout(rctx.dpp, 20) << "ERROR: POSIXAtomicWriter failed writing attrs for "
                       << obj->get_name() << dendl;
    return ret;
  }

  // 底层先使最终名字可见，再尝试生成缓存条目，两步没有共同事务。
  ret = obj->link_temp_file(rctx.dpp, rctx.y);
  // 发布入口返回错误时跳过配额更新，已经发生的改名不会在此撤销。
  if (ret < 0) {
    ldpp_dout(dpp, 20) << "ERROR: POSIXAtomicWriter failed writing temp file" << dendl;
    return ret;
  }

  // 更新配额需要桶所有者和桶键，缺少桶时不再继续记账。
  POSIXBucket *b = static_cast<POSIXBucket*>(obj->get_bucket());
  if (!b) {
      ldpp_dout(dpp, 0) << "ERROR: could not get bucket for " << obj->get_name() << dendl;
      return -EINVAL;
  }
  // 按配额接口的参数顺序，这里把旧大小传给新增字节数、请求计费大小传给移除字节数。
  driver->get_quota_handler()->update_stats(b->get_owner(), b->get_key(),
                                            (exists ? 0 : 1), orig_size, accounted_size);

  // 普通文件由请求对象持有，后续关闭时才调用 fsync，其错误无法改变本次返回值。
  return 0;
}

// 从驱动数据库读取指定生命周期分区和标记对应的条目。
int POSIXLifecycle::get_entry(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const std::string& marker,
                              LCEntry& entry)
{
  return driver->get_db()->get_entry(oid, marker, entry);
}

// 将当前标记交给数据库查找后继条目。
int POSIXLifecycle::get_next_entry(const DoutPrefixProvider* dpp, optional_yield y,
				   const std::string& oid, const std::string& marker,
                                   LCEntry& entry)
{
  return driver->get_db()->get_next_entry(oid, marker, entry);
}

// 把处理进度条目写入指定生命周期分区。
int POSIXLifecycle::set_entry(const DoutPrefixProvider* dpp, optional_yield y,
                              const std::string& oid, const LCEntry& entry)
{
  return driver->get_db()->set_entry(oid, entry);
}

// 按起始标记和数量上限批量读取生命周期记录。
int POSIXLifecycle::list_entries(const DoutPrefixProvider* dpp, optional_yield y,
				const std::string& oid, const std::string& marker,
                                uint32_t max_entries, std::vector<LCEntry>& entries)
{
  return driver->get_db()->list_entries(oid, marker, max_entries, entries);
}

// 删除指定生命周期记录，不直接移除对象文件。
int POSIXLifecycle::rm_entry(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const LCEntry& entry)
{
  return driver->get_db()->rm_entry(oid, entry);
}

// 从数据库恢复该生命周期分区的头部状态。
int POSIXLifecycle::get_head(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, LCHead& head)
{
  return driver->get_db()->get_head(oid, head);
}

// 保存分区头部，独立于单条记录的更新。
int POSIXLifecycle::put_head(const DoutPrefixProvider* dpp, optional_yield y,
                             const std::string& oid, const LCHead& head)
{
  return driver->get_db()->put_head(oid, head);
}

// 返回生命周期串行化包装，其加锁实现直接成功，未取得实际互斥锁。
std::unique_ptr<LCSerializer> POSIXLifecycle::get_serializer(const std::string& lock_name,
                                                             const std::string& oid,
                                                             const std::string& cookie)
{
  return std::make_unique<LCPOSIXSerializer>(driver, oid, lock_name, cookie);
}

} } // namespace rgw::sal

extern "C" {

// 存储驱动工厂选中本后端后先初始化用户数据库，再交回驱动。
rgw::sal::Driver* newPOSIXDriver(CephContext *cct)
{
  // 分配驱动实例，根目录和列举缓存由后续初始化入口建立。
  rgw::sal::POSIXDriver* driver = new rgw::sal::POSIXDriver(cct);

  int ret = -1;
  const static std::string tenant = "default_ns";
  // 数据库初始化失败返回空指针，此处没有释放刚分配的驱动。
  if ((ret = driver->get_db()->Initialize("", -1)) < 0) {
    ldout(cct, 0) << "User DB initialization failed for tenant("<<tenant<<")" << dendl;
    return nullptr;
  }

  // 数据库可用后绑定运行上下文，交由上层继续初始化。
  driver->set_context(cct);

  return driver;
}

}
