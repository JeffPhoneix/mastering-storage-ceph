// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/rados/rgw_file.h"

/* internal header */
#include <string.h>
#include <string_view>
#include <sys/stat.h>
#include <stdint.h>

#include <atomic>
#include <chrono>
#include <thread>
#include <mutex>
#include <vector>
#include <deque>
#include <algorithm>
#include <functional>
#include <boost/intrusive_ptr.hpp>
#include <boost/range/adaptor/reversed.hpp>
#include <boost/container/flat_map.hpp>
#include <boost/optional.hpp>
#include "xxhash.h"
#include "include/buffer.h"
#include "common/cohort_lru.h"
#include "common/ceph_timer.h"
#include "rgw_common.h"
#include "driver/rados/rgw_user.h"
#include "rgw_lib.h"
#include "rgw_ldap.h"
#include "rgw_token.h"
#include "rgw_putobj_processor.h"
#include "rgw_aio_throttle.h"
#include "rgw_compression.h"
#include "rgw_perf_counters.h"
#include "rgw_cksum.h"


/* XXX
 * ASSERT_H somehow not defined after all the above (which bring
 * in common/debug.h [e.g., dout])
 */
#include "include/ceph_assert.h"


    // 目录默认给三类用户读、写和搜索权限。
#define RGW_RWXMODE  (S_IRWXU | S_IRWXG | S_IRWXO)

    // 普通文件和链接沿用读写位，去掉三组执行位。
#define RGW_RWMODE (RGW_RWXMODE &			\
		      ~(S_IXUSR | S_IXGRP | S_IXOTH))


namespace rgw {

  // 显式丢弃无需消费的返回值。
  template <typename T>
  static inline void ignore(T &&) {}


  namespace bi = boost::intrusive;

  class RGWLibFS;
  class RGWFileHandle;
  class RGWWriteRequest;

  // 比较目录时间与过期界限时，先按秒排序，同秒再比较纳秒。
  inline bool operator <(const struct timespec& lhs,
			 const struct timespec& rhs) {
    if (lhs.tv_sec == rhs.tv_sec)
      return lhs.tv_nsec < rhs.tv_nsec;
    else
      return lhs.tv_sec < rhs.tv_sec;
  }

  // 秒和纳秒都相同才表示相同的时间值。
  inline bool operator ==(const struct timespec& lhs,
			  const struct timespec& rhs) {
    return ((lhs.tv_sec == rhs.tv_sec) &&
	    (lhs.tv_nsec == rhs.tv_nsec));
  }

  /*
   * XXX
   * The current 64-bit, non-cryptographic hash used here is intended
   * for prototyping only.
   *
   * However, the invariant being prototyped is that objects be
   * identifiable by their hash components alone.  We believe this can
   * be legitimately implemented using 128-hash values for bucket and
   * object components, together with a cluster-resident cryptographic
   * key.  Since an MD5 or SHA-1 key is 128 bits and the (fast),
   * non-cryptographic CityHash128 hash algorithm takes a 128-bit seed,
   * speculatively we could use that for the final hash computations.
   */
  // 文件句柄缓存用桶和对象两个散列分量定位条目，查找时不再核对原路径。
  struct fh_key
  {
    // 这对值同时暴露给 C 接口，默认构造时两个分量都为零。
    rgw_fh_hk fh_hk {};
    // 记录从属性中读出的键格式标记，不参与句柄身份比较。
    uint32_t version;

    // 构造路径键和目录偏移时使用同一个固定种子。
    static constexpr uint64_t seed = 8675309;

    // 先留出空键接收解码结果，旧格式没有版本字段时保留零。
    fh_key() : version(0) {}

    // 从调用方交回的公共句柄键恢复查找条件，无需重新计算路径。
    fh_key(const rgw_fh_hk& _hk)
      : fh_hk(_hk), version(0) {
      // nothing
    }

    // 两个参数已经是散列值，直接保留其位模式。
    fh_key(const uint64_t bk, const uint64_t ok)
      : version(0) {
      fh_hk.bucket = bk;
      fh_hk.object = ok;
    }

    // 桶内子项沿用父句柄的桶分量，只为新路径计算对象分量。
    fh_key(const uint64_t bk, const char *_o, const std::string& _t)
      : version(0) {
      fh_hk.bucket = bk;
      // make_fhk 传入用户标识字符串，用冒号把它与路径隔开。
      std::string to = _t + ":" + _o;
      fh_hk.object = XXH64(to.c_str(), to.length(), seed);
    }

    // 在全局根下建桶句柄时，调用方把桶名同时传给两个名字参数。
    fh_key(const std::string& _b, const std::string& _o,
	   const std::string& _t /* tenant */)
      : version(0) {
      // 两个分量各自带上身份前缀，避免不同用户的同名路径共用输入。
      std::string tb = _t + ":" + _b;
      std::string to = _t + ":" + _o;
      fh_hk.bucket = XXH64(tb.c_str(), tb.length(), seed);
      fh_hk.object = XXH64(to.c_str(), to.length(), seed);
    }

    // 将句柄键写入独立的 UNIX_KEY1 属性，两个散列值排在版本标记之前。
    void encode(buffer::list& bl) const {
      ENCODE_START(2, 1, bl);
      encode(fh_hk.bucket, bl);
      encode(fh_hk.object, bl);
      // 即使刚从旧格式读取，重新编码也固定写入标记 2。
      encode((uint32_t)2, bl);
      ENCODE_FINISH(bl);
    }

    // 依次恢复桶和对象分量，由外层编码版本决定是否还有尾字段。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START(2, bl);
      decode(fh_hk.bucket, bl);
      decode(fh_hk.object, bl);
      // 旧记录到对象分量为止，跳过读取也不会重置已有的 version。
      if (struct_v >= 2) {
	decode(version, bl);
      }
      DECODE_FINISH(bl);
    }

    friend std::ostream& operator<<(std::ostream &os, fh_key const &fhk);

  }; /* fh_key */

  // 为属性读写提供调用上述成员函数的通用编解码入口。
  WRITE_CLASS_ENCODER(fh_key);

  // 缓存树先按桶分组，只有桶分量相同才比较对象分量。
  inline bool operator<(const fh_key& lhs, const fh_key& rhs)
  {
    return ((lhs.fh_hk.bucket < rhs.fh_hk.bucket) ||
	    ((lhs.fh_hk.bucket == rhs.fh_hk.bucket) &&
	      (lhs.fh_hk.object < rhs.fh_hk.object)));
  }

  // 反向复用同一排序，保持两种遍历方向的比较规则一致。
  inline bool operator>(const fh_key& lhs, const fh_key& rhs)
  {
    return (rhs < lhs);
  }

  // 只要两个分量都相同就视作同一键，包括不同格式解出的键。
  inline bool operator==(const fh_key& lhs, const fh_key& rhs)
  {
    return ((lhs.fh_hk.bucket == rhs.fh_hk.bucket) &&
	    (lhs.fh_hk.object == rhs.fh_hk.object));
  }

  // 任一散列分量不同即可排除同一键。
  inline bool operator!=(const fh_key& lhs, const fh_key& rhs)
  {
    return !(lhs == rhs);
  }

  // 把相等的边界键也纳入比较范围。
  inline bool operator<=(const fh_key& lhs, const fh_key& rhs)
  {
    return (lhs < rhs) || (lhs == rhs);
  }

  using boost::container::flat_map;

  // 首位表示键已解码，次位表示 Unix 属性版本低于 2。
  typedef std::tuple<bool, bool> DecodeAttrsResult;

  // 每个句柄把对外的文件身份、缓存属性和正在进行的文件或目录操作放在一起。
  class RGWFileHandle : public cohort::lru::Object
  {
    // C 调用方持有这个内嵌结构，通过 fh_private 找回宿主。
    struct rgw_file_handle fh;
    // 写入、关闭和目录游标更新共用句柄锁，缓存树另有分区锁。
    std::mutex mtx;

    // 借用所属挂载实例以访问用户、缓存和失效回调。
    RGWLibFS* fs;
    // 桶内对象直接指向所属桶，挂载到桶时根句柄指向自身。
    RGWFileHandle* bucket;
    // 沿父链拼接路径，非挂载点父项由子句柄持有 LRU 引用。
    RGWFileHandle* parent;
    // 文件和链接用负值表示尚未初始化，编码时可推进本地属性计数。
    std::atomic_int64_t file_ondisk_version; // version of unix attrs, file only
    // 只保存当前路径段，完整对象名由父链还原。
    /* const */ std::string name; /* XXX file or bucket name */
    // 内部树比较使用这份键，公共句柄另存两个散列分量。
    /* const */ fh_key fhk;

    // 固定作用域的句柄操作在退出时自动解锁。
    using lock_guard = std::lock_guard<std::mutex>;
    // 已持锁调用和延迟取锁路径需要显式控制加锁时机。
    using unique_lock = std::unique_lock<std::mutex>;

    /* TODO: keeping just the last marker is sufficient for
     * nfs-ganesha 2.4.5; in the near future, nfs-ganesha will
     * be able to hint the name of the next dirent required,
     * from which we can directly synthesize a RADOS marker.
     * using marker_cache_t = flat_map<uint64_t, rgw_obj_key>;
     */

    // 这份 Unix 属性快照用于 stat 和 UNIX1 编码，写入途中也可能先于后端更新。
    struct State {
      // 同一挂载下的子项继承根句柄生成的设备号。
      uint64_t dev;
      // 逻辑字节数，续写成功后可先扩大，结束写入时按累计字节数重设。
      uint64_t size;
      // 目录从头枚举时从 2 起算，再累加本轮回调计数。
      uint64_t nlink;
      // 文件属主的数值用户号，与挂载认证使用的访问密钥分开。
      uint32_t owner_uid; /* XXX need Unix attr */
      // 文件所属组的数值标识。
      uint32_t owner_gid; /* XXX need Unix attr */
      // 同时保存权限位和 stat 所需的文件类型位。
      mode_t unix_mode;
      // 属性变更时间，写入收尾时与修改时间一起更新。
      struct timespec ctime;
      // 目录借修改时间判断命名空间缓存是否超过有效期。
      struct timespec mtime;
      // 访问时间，成功读取文件或枚举目录后可更新。
      struct timespec atime;
      // Unix 属性格式标记，独立于外层编码版本和文件属性计数。
      uint32_t version;
      // 尚未取回属性时先按单链接、零长度和空时间初始化。
      State() : dev(0), size(0), nlink(1), owner_uid(0), owner_gid(0), unix_mode(0),
		ctime{0,0}, mtime{0,0}, atime{0,0}, version(0) {}
    } state;

    // 普通文件和符号链接共享这份跨调用写入状态。
    struct file {
      // 空指针表示没有待结束的写请求，后续写块复用已有请求。
      RGWWriteRequest* write_req;
      // 新建句柄到首次写入时才分配请求。
      file() : write_req(nullptr) {}
      // 析构时删除残留请求，正常提交由 write_finish 显式发起。
      ~file();
    };

    // 目录只保留最近一次枚举的位置和时间，供续读与过期清理使用。
    // coverity[missing_lock:SUPPRESS]
    struct directory {

      // 目录私有标志的初值与句柄打开标志分开。
      static constexpr uint32_t FLAG_NONE =     0x0000;

      // 预留给目录状态，不参与文件打开判断。
      uint32_t flags;
      // 保存后端可识别的最后一个键，数字偏移本身不能还原对象名。
      rgw_obj_key last_marker;
      // 记录最近一次开始枚举时的单调时钟值，供回收时检查。
      struct timespec last_readdir;

      // 尚未枚举的目录以零时间起步。
      directory() : flags(FLAG_NONE), last_readdir{0,0} {}
    };

    // 清理目录时将链接数还原为 2 并清空续读键。
    void clear_state();
    // 目录修改时间超过配置的有效秒数后才刷新时间，已持锁者需传入 FLAG_LOCKED。
    void advance_mtime(uint32_t flags = FLAG_NONE);

    // 按类型择一存放写请求或目录游标，访问前用 get_if 核对。
    std::variant<file, directory> variant_type;

    // 全局根深度为零，桶从一级开始，挂载到桶也沿用该层级。
    uint16_t depth;
    // 保存挂载角色、打开状态以及删除等句柄标记。
    uint32_t flags;

    // 缓存对象的实体标签属性，供后续属性操作取用。
    ceph::buffer::list etag;
    // 保留编码后的访问控制信息，避免把 Unix 权限当作对象 ACL。
    ceph::buffer::list acls;

  public:
    // 全局根使用约定名称，桶挂载使用传入的桶名。
    const static std::string root_name;

    // 给出路径深度常量，下面的子句柄构造仅递增深度。
    static constexpr uint16_t MAX_DEPTH = 256;

    // 默认查找不要求带锁返回。
    static constexpr uint32_t FLAG_NONE =    0x0000;
    // 标明句柄已经打开，重复打开会被拒绝。
    static constexpr uint32_t FLAG_OPEN =    0x0001;
    // 全局根的直接子项按桶解释。
    static constexpr uint32_t FLAG_ROOT =    0x0002;
    // 查找结果用此位表示新建了缓存句柄，不能据此判断后端创建成功。
    static constexpr uint32_t FLAG_CREATE =  0x0004;
    // 标记句柄正在创建，由显式的创建状态接口置位和清除。
    static constexpr uint32_t FLAG_CREATING =  0x0008;
    // 掩码 0x0009 与打开位和创建中位重叠，按位测试命中任一位即成立。
    static constexpr uint32_t FLAG_SYMBOLIC_LINK = 0x0009; // XXXX bug?
    // 构造桶内子项时优先选择目录分支。
    static constexpr uint32_t FLAG_DIRECTORY = 0x0010;
    // 桶既可作为全局根的子目录，也可直接作为挂载点。
    static constexpr uint32_t FLAG_BUCKET = 0x0020;
    // 要求查找成功时把句柄锁交给调用方。
    static constexpr uint32_t FLAG_LOCK =   0x0040;
    // 删除中的句柄不能直接用于新写入，按名查找会退让重试。
    static constexpr uint32_t FLAG_DELETED = 0x0080;
    // 重命名清理源项时直接操作已定位的句柄。
    static constexpr uint32_t FLAG_UNLINK_THIS = 0x0100;
    // 告知被调方调用者已持有句柄锁，避免重复加锁。
    static constexpr uint32_t FLAG_LOCKED = 0x0200;
    // 无状态打开依赖定时回调结束活跃写入。
    static constexpr uint32_t FLAG_STATELESS_OPEN = 0x0400;
    // 叶项查找要求核对返回的名字，避免把相近前缀当成目标。
    static constexpr uint32_t FLAG_EXACT_MATCH = 0x0800;
    // 挂载点内嵌于文件系统实例，跳过普通 LRU 引用管理。
    static constexpr uint32_t FLAG_MOUNT = 0x1000;
    // 标识从目录回调进入的查找路径。
    static constexpr uint32_t FLAG_IN_CB = 0x2000;

    // 构造句柄前剔除仅用于本次查找的创建位和取锁请求位。
#define CREATE_FLAGS(x) \
    ((x) & ~(RGWFileHandle::FLAG_CREATE|RGWFileHandle::FLAG_LOCK))

    // 目录回调只声明三个时间字段和大小有效。
    static constexpr uint32_t RCB_MASK = \
      RGW_SETATTR_MTIME|RGW_SETATTR_CTIME|RGW_SETATTR_ATIME|RGW_SETATTR_SIZE;

    friend class RGWLibFS;

  private:
    // 挂载根和解码临时对象先取得无父项的目录初值。
    explicit RGWFileHandle(RGWLibFS* _fs)
      : fs(_fs), bucket(nullptr), parent(nullptr), file_ondisk_version(-1),
	variant_type{directory()}, depth(0), flags(FLAG_NONE)
      {
        // 根的公开键留待 init_rootfs 按挂载参数填充。
        fh.fh_hk.bucket = 0;
        fh.fh_hk.object = 0;
	/* root */
	fh.fh_type = RGW_FS_TYPE_DIRECTORY;
	variant_type = directory();
	/* stat */
	// 在加载具体属性前给根目录默认权限。
	state.unix_mode = RGW_RWXMODE|S_IFDIR;
	/* pointer to self */
	// 让 C 接口能从内嵌句柄回到当前实例。
	fh.fh_private = this;
      }

    // 用挂载标识的原始字节生成对外设备号。
    uint64_t init_fsid(std::string& uid) {
      return XXH64(uid.c_str(), uid.length(), fh_key::seed);
    }

    // 区分全局根与直接挂载的桶，确定后续路径遍历的起点。
    void init_rootfs(std::string& fsid, const std::string& object_name,
                     bool is_bucket) {
      /* fh_key */
      // 根键分别散列挂载标识和根名，不经过普通子项的身份前缀拼接。
      fh.fh_hk.bucket = XXH64(fsid.c_str(), fsid.length(), fh_key::seed);
      fh.fh_hk.object = XXH64(object_name.c_str(), object_name.length(),
			      fh_key::seed);
      // 保持内部键和对外公开的两个分量一致。
      fhk = fh.fh_hk;
      name = object_name;

      // 子句柄将继承这个设备号。
      state.dev = init_fsid(fsid);

      // 直接挂桶时跳过全局根一级，桶本身就是所属桶。
      if (is_bucket) {
        flags |= RGWFileHandle::FLAG_BUCKET | RGWFileHandle::FLAG_MOUNT;
        bucket = this;
        depth = 1;
      } else {
        // 全局根保留零深度，枚举时走列桶请求。
        flags |= RGWFileHandle::FLAG_ROOT | RGWFileHandle::FLAG_MOUNT;
      }
    }

    // 将 Unix 快照编码为第 3 版结构，基础字段顺序与旧版一致。
    void encode(buffer::list& bl) const {
      ENCODE_START(3, 1, bl);
      // 先写公开类型，再写设备、长度、链接和权限信息。
      encode(uint32_t(fh.fh_type), bl);
      encode(state.dev, bl);
      encode(state.size, bl);
      encode(state.nlink, bl);
      encode(state.owner_uid, bl);
      encode(state.owner_gid, bl);
      encode(state.unix_mode, bl);
      // 以固定的变更、修改、访问顺序转换为 Ceph 时间表示。
      for (const auto& t : { state.ctime, state.mtime, state.atime }) {
	encode(real_clock::from_timespec(t), bl);
      }
      // 内层格式标记仍写 2，随后才是第 3 版增加的属性计数。
      encode((uint32_t)2, bl);
      encode(file_ondisk_version.load(), bl);
      ENCODE_FINISH(bl);
    }

    //XXX: RGWFileHandle::decode method can only be called from
    //	   RGWFileHandle::decode_attrs, otherwise the file_ondisk_version
    //	   fied would be contaminated
    // 先在临时句柄恢复属性，具体哪些字段回填由 decode_attrs 决定。
    void decode(bufferlist::const_iterator& bl) {
      DECODE_START(3, bl);
      uint32_t fh_type;
      decode(fh_type, bl);
      // 只有盘上明确标成符号链接时才修正预判的句柄类型。
      if ((fh.fh_type != fh_type) &&
	 (fh_type == RGW_FS_TYPE_SYMBOLIC_LINK))
        fh.fh_type = RGW_FS_TYPE_SYMBOLIC_LINK;
      // 按编码顺序恢复 stat 字段，不能从权限位推断后续字段长度。
      decode(state.dev, bl);
      decode(state.size, bl);
      decode(state.nlink, bl);
      decode(state.owner_uid, bl);
      decode(state.owner_gid, bl);
      decode(state.unix_mode, bl);
      ceph::real_time enc_time;
      // 逐项把存储时间转回秒和纳秒，并写入相应时间槽。
      for (auto t : { &(state.ctime), &(state.mtime), &(state.atime) }) {
	decode(enc_time, bl);
	*t = real_clock::to_timespec(enc_time);
      }
      // 第 1 版没有内层格式标记，临时状态保留构造初值。
      if (struct_v >= 2) {
        decode(state.version, bl);
      }
      // 第 3 版起才读取独立的有符号计数，旧版保留负初值。
      if (struct_v >= 3) {
	int64_t fov;
	decode(fov, bl);
	file_ondisk_version = fov;
      }
      DECODE_FINISH(bl);
    }

    // 允许通用编码入口访问私有的快照序列化函数。
    friend void encode(const RGWFileHandle& c, ::ceph::buffer::list &bl, uint64_t features);
    // 通用解码入口也需遵守先解到临时句柄的约束。
    friend void decode(RGWFileHandle &c, ::ceph::bufferlist::const_iterator &p);
  public:
    // 为缓存新项接管名字并复制键，父项决定它是桶还是桶内路径。
    RGWFileHandle(RGWLibFS* _fs, RGWFileHandle* _parent,
		  const fh_key& _fhk, std::string& _name, uint32_t _flags)
      : fs(_fs), bucket(nullptr), parent(_parent), file_ondisk_version(-1),
	name(std::move(_name)), fhk(_fhk), flags(_flags) {

      // 全局根之下即使没有目录提示也按桶目录构造。
      if (parent->is_root()) {
	fh.fh_type = RGW_FS_TYPE_DIRECTORY;
	variant_type = directory();
	flags |= FLAG_BUCKET;
      } else {
	// 父项就是桶时直接引用它，否则沿用父项已解析的所属桶。
	bucket = parent->is_bucket() ? parent
	  : parent->bucket;
	// 目录提示优先于链接掩码，目录不能承载写请求。
	if (flags & FLAG_DIRECTORY) {
	  fh.fh_type = RGW_FS_TYPE_DIRECTORY;
	  variant_type = directory();
        // 链接目标存为对象内容，因此沿用文件写入状态。
        } else if(flags & FLAG_SYMBOLIC_LINK) {
	  fh.fh_type = RGW_FS_TYPE_SYMBOLIC_LINK;
          variant_type = file();
        } else {
	  // 未指定特殊类型时按普通文件初始化。
	  fh.fh_type = RGW_FS_TYPE_FILE;
	  variant_type = file();
	}
      }

      // 深度按路径段递增，后续生成子键时据此识别全局根。
      depth = parent->depth + 1;

      /* save constant fhk */
      // 将缓存键同步给可传回查找接口的公共结构。
      fh.fh_hk = fhk.fh_hk; /* XXX redundant in fh_hk */

      /* inherits parent's fsid */
      // 同一挂载路径下的设备号保持一致。
      state.dev = parent->state.dev;

      // 先按类型给出默认模式，之后读取的 Unix 属性可覆盖它。
      switch (fh.fh_type) {
      case RGW_FS_TYPE_DIRECTORY:
	state.unix_mode = RGW_RWXMODE|S_IFDIR;
	/* virtual directories are always invalid */
	// 虚拟目录可能没有独立对象提供时间，按过期规则补齐。
	advance_mtime();
	break;
      case RGW_FS_TYPE_FILE:
	// 普通文件默认允许读写并带普通文件类型位。
	state.unix_mode = RGW_RWMODE|S_IFREG;
        break;
      case RGW_FS_TYPE_SYMBOLIC_LINK:
        // 用链接类型位让 stat 调用方识别链接正文。
        state.unix_mode = RGW_RWMODE|S_IFLNK;
        break;
      default:
	break;
      }

      /* pointer to self */
      // 即使复用了旧内存，也要重新建立公共句柄的反向指针。
      fh.fh_private = this;
    }

    // 返回当前路径段的借用引用，随句柄回收而失效。
    const std::string& get_name() const {
      return name;
    }

    // 返回缓存比较所用的完整双分量键。
    const fh_key& get_key() const {
      return fhk;
    }

    // 仅目录分支能提供续读状态，文件和链接返回空指针。
    directory* get_directory() {
      return std::get_if<directory>(&variant_type);
    }

    // 读取本地逻辑长度，进行中的写入也可改变这个值。
    size_t get_size() const { return state.size; }

    const char* stype() {
      return is_dir() ? "DIR" : "FILE";
    }

    // 返回从全局根算起的层数，挂载桶的深度仍为 1。
    uint16_t get_depth() const { return depth; }

    // 对外暴露内嵌句柄，调用本身不增加 LRU 引用。
    struct rgw_file_handle* get_fh() { return &fh; }

    // 取得创建此句柄的挂载实例。
    RGWLibFS* get_fs() { return fs; }

    // 向上遍历时挂载根没有父指针。
    RGWFileHandle* get_parent() { return parent; }

    // 返回快照中的 Unix 用户号，不查询挂载用户信息。
    uint32_t get_owner_uid() const { return state.owner_uid; }
    // 读取与属主号配套的 Unix 组号。
    uint32_t get_owner_gid() const { return state.owner_gid; }

    // 写请求结束前可先保存变更时间，供提交失败时恢复。
    struct timespec get_ctime() const { return state.ctime; }
    // 保存修改时间时取值副本，后续更新时间不会改动副本。
    struct timespec get_mtime() const { return state.mtime; }

    // 属性更新可从缓存取得原实体标签。
    const ceph::buffer::list& get_etag() const { return etag; }
    // 属性更新可沿用原对象的编码 ACL。
    const ceph::buffer::list& get_acls() const { return acls; }

    // 仅采纳掩码指定的 stat 成员，未选中的字段保留原值。
    void create_stat(struct stat* st, uint32_t mask) {
      // 指定属主位才读取输入用户号。
      if (mask & RGW_SETATTR_UID)
	state.owner_uid = st->st_uid;

      // 组号可独立于属主更新。
      if (mask & RGW_SETATTR_GID)
	state.owner_gid = st->st_gid;

      // 权限来自输入，类型位按句柄当前判定补入。
      if (mask & RGW_SETATTR_MODE)  {
	switch (fh.fh_type) {
	// 目录需要保留目录类型以支持后续遍历。
	case RGW_FS_TYPE_DIRECTORY:
	  state.unix_mode = st->st_mode|S_IFDIR;
	  break;
	// 普通对象按常规文件报告。
	case RGW_FS_TYPE_FILE:
	  state.unix_mode = st->st_mode|S_IFREG;
          break;
        // 链接即使共用文件写状态也要报告独立类型。
        case RGW_FS_TYPE_SYMBOLIC_LINK:
          state.unix_mode = st->st_mode|S_IFLNK;
          break;
      // 未知类型不改动已有模式。
      default:
	break;
	}
      }

      // 访问时间按调用方提供的秒和纳秒写入。
      if (mask & RGW_SETATTR_ATIME)
	state.atime = st->st_atim;

      // 即使指定修改时间，目录仍保留自身的过期刷新规则。
      if (mask & RGW_SETATTR_MTIME) {
	if (fh.fh_type != RGW_FS_TYPE_DIRECTORY)
	  state.mtime = st->st_mtim;
      }

      // 变更时间由独立掩码控制，不随权限位自动写入。
      if (mask & RGW_SETATTR_CTIME)
	state.ctime = st->st_ctim;
    }

    // 从句柄快照合成 stat，调用期间不会查询桶索引。
    int stat(struct stat* st, uint32_t flags = FLAG_NONE) {
      /* partial Unix attrs */
      /* FIPS zeroization audit 20191115: this memset is not security
       * related. */
      // 先清零未模拟的字段，再填设备号和以对象散列代用的 inode 号。
      memset(st, 0, sizeof(struct stat));
      st->st_dev = state.dev;
      st->st_ino = fh.fh_hk.object; // XXX

      // 直接导出缓存的所有权和模式信息。
      st->st_uid = state.owner_uid;
      st->st_gid = state.owner_gid;

      st->st_mode = state.unix_mode;

      // 目录与可读正文的对象采用不同的链接数和空间统计。
      switch (fh.fh_type) {
      case RGW_FS_TYPE_DIRECTORY:
	/* virtual directories are always invalid */
	// 已持锁的调用方通过 flags 避免重复取锁，过期时会更新目录时间。
	advance_mtime(flags);
	st->st_nlink = state.nlink;
	break;
      case RGW_FS_TYPE_FILE:
	// 文件固定报告一个链接和 4096 字节的建议块大小。
	st->st_nlink = 1;
	st->st_blksize = 4096;
	st->st_size = state.size;
	// 块数按 512 字节整除，不足一块的余数被舍去。
	st->st_blocks = (state.size) / 512;
        break;
      case RGW_FS_TYPE_SYMBOLIC_LINK:
	// 链接按目标字符串的逻辑字节数使用同一套块数换算。
	st->st_nlink = 1;
	st->st_blksize = 4096;
	st->st_size = state.size;
	st->st_blocks = (state.size) / 512;
        break;
      // 未识别类型保留清零后的空间统计。
      default:
	break;
      }

      // 按平台的 stat 字段名复制三组时间，均保留纳秒部分。
#ifdef HAVE_STAT_ST_MTIMESPEC_TV_NSEC
      st->st_atimespec = state.atime;
      st->st_mtimespec = state.mtime;
      st->st_ctimespec = state.ctime;
#else
      st->st_atim = state.atime;
      st->st_mtim = state.mtime;
      st->st_ctim = state.ctime;
#endif

      return 0;
    }

    // 为请求选取桶名，全局根、桶本身和桶内对象分别取值。
    const std::string& bucket_name() const {
      // 全局根没有所属桶，使用约定的根名。
      if (is_root())
	return root_name;
      // 桶句柄直接使用本段名字，普通子项从所属桶取名。
      if (is_bucket())
	return name;
      return bucket->object_name();
    }

    // 只返回末级名称，桶内多级请求还需拼接父路径。
    const std::string& object_name() const { return name; }

    // 生成包含桶的绝对路径，或按需省去桶和开头的斜杠。
    std::string full_object_name(bool omit_bucket = false) const {
      std::string path;
      std::vector<const std::string*> segments;
      int reserve = 0;
      const RGWFileHandle* tfh = this;
      // 从叶到根收集名字引用，省略桶时在加入桶段之前停止。
      while (tfh && !tfh->is_root() && !(tfh->is_bucket() && omit_bucket)) {
	segments.push_back(&tfh->object_name());
	// 为每一段连同可能的分隔符预估容量。
	reserve += (1 + tfh->object_name().length());
	tfh = tfh->parent;
      }
      int pos = 1;
      path.reserve(reserve);
      // 反向访问收集的段，使输出按父到子的顺序排列。
      for (auto& s : boost::adaptors::reverse(segments)) {
	// 后续段之间始终插入一个分隔符。
	if (pos > 1) {
	  path += "/";
	} else {
	  // 只有包含桶的路径才为首段添加前导斜杠。
	  if (!omit_bucket &&
	      ((path.length() == 0) || (path.front() != '/')))
	    path += "/";
	}
	// 追加当前段后推进位置，空段列表直接得到空串。
	path += *s;
	++pos;
      }
      return path;
    }

    // 供对象请求取得桶内相对键，桶自身对应空串。
    inline std::string relative_object_name() const {
      return full_object_name(true /* omit_bucket */);
    }

    // 为需要区分目录标记对象的调用生成带类型后缀的键。
    inline std::string relative_object_name2() {
      std::string rname = full_object_name(true /* omit_bucket */);
      // 目录追加斜杠，普通文件和链接保持原键。
      if (is_dir()) {
	rname += "/";
      }
      return rname;
    }

    // 创建子项时将基名接到当前目录的桶内路径之后。
    inline std::string format_child_name(const std::string& cbasename,
                                         bool is_dir) const {
      std::string child_name{relative_object_name()};
      // 桶下直接使用基名，非空父路径只在缺少分隔符时补齐。
      if ((child_name.size() > 0) &&
	  (child_name.back() != '/'))
	child_name += "/";
      child_name += cbasename;
      // 目录标记对象以斜杠结尾，和同名文件使用不同的键。
      if (is_dir)
	child_name += "/";
      return child_name;
    }

    // 生成计算子句柄散列的路径，包含桶层级。
    inline std::string make_key_name(const char *name) const {
      std::string key_name{full_object_name()};
      // 全局根的路径为空，此时直接使用子名。
      if (key_name.length() > 0)
	key_name += "/";
      key_name += name;
      return key_name;
    }

    // 根下按桶名构造两个分量，桶内则复用桶分量并散列完整子路径。
    fh_key make_fhk(const std::string& name);

    // 只保存最近一个续读键，当前实现不按偏移或条目类型建立映射。
    void add_marker(uint64_t off, const rgw_obj_key& marker,
		    uint8_t obj_type) {
      directory* d = std::get_if<directory>(&variant_type);
      // 文件分支没有游标，目录分支在句柄锁内替换旧键。
      if (d) {
	unique_lock guard(mtx);
	d->last_marker = marker;
      }
    }

    // 返回目录内部键的借用指针，此处不加锁也不复制快照。
    const rgw_obj_key* find_marker(uint64_t off) const {
      using std::get;
      // 零偏移表示从头开始，任何正偏移都只取同一份最后标记。
      if (off > 0) {
	const directory* d = std::get_if<directory>(&variant_type);
	if (d) {
	  return &d->last_marker;
	}
      }
      // 从头枚举或句柄没有目录状态时不给续读键。
      return nullptr;
    }

    // 将目录项名转换为回调使用的数字位置，单位与文件字节偏移无关。
    int offset_of(const std::string& name, int64_t *offset, uint32_t flags) {
      // 非目录没有枚举位置，拒绝写出偏移。
      if (unlikely(! is_dir())) {
	return -EINVAL;
      }
      // 只散列传入名字，保持与枚举回调的算法和种子一致。
      *offset = XXH64(name.c_str(), name.length(), fh_key::seed);
      return 0;
    }

    // 打开位只描述本地状态，可能尚未分配写请求。
    bool is_open() const { return flags & FLAG_OPEN; }
    // 只有全局根需要列桶。
    bool is_root() const { return flags & FLAG_ROOT; }
    // 挂载点可以是全局根，也可以是指定桶。
    bool is_mount() const { return flags & FLAG_MOUNT; }
    // 判断当前路径段是否代表桶本身。
    bool is_bucket() const { return flags & FLAG_BUCKET; }
    // 此处只排除桶，全局根也满足这个谓词。
    bool is_object() const { return !is_bucket(); }
    // 精确匹配普通文件类型，排除使用同一写状态的链接。
    bool is_file() const { return (fh.fh_type == RGW_FS_TYPE_FILE); }
    // 类型为目录时也包含桶和全局根。
    bool is_dir() const { return (fh.fh_type == RGW_FS_TYPE_DIRECTORY); }
    // 依据公开类型识别链接，避免依赖重叠的构造标志位。
    bool is_link() const { return (fh.fh_type == RGW_FS_TYPE_SYMBOLIC_LINK); }
    // 检查创建中位，不表示对象已经写入。
    bool creating() const { return flags & FLAG_CREATING; }
    // 删除标记使后续写入按过期句柄处理。
    bool deleted() const { return flags & FLAG_DELETED; }
    // 无状态打开会在首写时安排延迟关闭。
    bool stateless_open() const { return flags & FLAG_STATELESS_OPEN; }
    // 只有目录探测成功且结果有效时才报告存在子项，失败也会返回假。
    bool has_children() const;

    // 在句柄锁内完成检查和置位，避免两个打开请求同时成功。
    int open(uint32_t gsh_flags) {
      lock_guard guard(mtx);
      // 只有尚未打开的句柄才接受本次打开模式。
      if (! is_open()) {
	// 第三版协议的无状态写入需要定时结束请求。
	if (gsh_flags & RGW_OPEN_FLAG_V3) {
	  flags |= FLAG_STATELESS_OPEN;
	}
	// 记录已打开状态，实际写请求延迟到第一块数据到达。
	flags |= FLAG_OPEN;
	return 0;
      }
      // 已打开时拒绝重复打开，保留原模式。
      return -EPERM;
    }

    // 数字分支可回写下一偏移，字符串分支直接提供后端续读名字。
    typedef std::variant<uint64_t*, const char*> readdir_offset;

    // 根枚举桶，其余目录按前缀列对象，回调提前停止时不能报告读完。
    int readdir(rgw_readdir_cb rcb, void *cb_arg, readdir_offset offset,
		bool *eof, uint32_t flags);

    // 首块须从零字节开始，后续块裁去可接受的重叠后必须连续，成功计数包含裁去的部分。
    int write(uint64_t off, size_t len, size_t *nbytes, void *buffer);

    // COMMIT 不消费偏移和长度，也不触发写入器的 complete。
    int commit(uint64_t offset, uint64_t length, uint32_t flags) {
      /* NFS3 and NFSv4 COMMIT implementation
       * the current atomic update strategy doesn't actually permit
       * clients to read-stable until either CLOSE (NFSv4+) or the
       * expiration of the active write timer (NFS3).  In the
       * interim, the client may send an arbitrary number of COMMIT
       * operations which must return a success result */
      // 这里的成功仅应答协议请求，不能证明新正文或名字已可见。
      return 0;
    }

    // 先检查前端结束结果，成功时再取操作结果，无论成败都删除并清空待写请求。
    int write_finish(uint32_t flags = FLAG_NONE);
    // 持句柄锁结束写入并清除两种打开标记，返回结束阶段的结果。
    int close();

    // 在锁内设置创建中位，避免与打开状态的更新相互覆盖。
    void open_for_create() {
      lock_guard guard(mtx);
      flags |= FLAG_CREATING;
    }

    // 完成创建阶段后只清除对应位，保留其他状态。
    void clear_creating() {
      lock_guard guard(mtx);
      flags &= ~FLAG_CREATING;
    }

    // 把本批枚举的回调条目数累加到目录链接数。
    void inc_nlink(const uint64_t n) {
      state.nlink += n;
    }

    // 从头遍历时可重置基数，避免重复累计上一轮结果。
    void set_nlink(const uint64_t n) {
      state.nlink = n;
    }

    // 只改变缓存中的逻辑字节数，持久化还需后续请求。
    void set_size(const size_t size) {
      state.size = size;
    }

    // 用同一次时间采样初始化三项时间，目录过期刷新也走这里。
    void set_times(const struct timespec &ts) {
      state.ctime = ts;
      state.mtime = state.ctime;
      state.atime = state.ctime;
    }

    // 将 Ceph 实时时间统一换算成 timespec 再写入。
    void set_times(real_time t) {
      set_times(real_clock::to_timespec(t));
    }

    // 单独更新属性变更时间，保留访问和修改时间。
    void set_ctime(const struct timespec &ts) {
      state.ctime = ts;
    }

    // 单独设置内容修改时间，提交失败也可用它恢复旧值。
    void set_mtime(const struct timespec &ts) {
      state.mtime = ts;
    }

    // 读操作只需更新访问时间。
    void set_atime(const struct timespec &ts) {
      state.atime = ts;
    }

    // 留存请求返回的实体标签供后续属性更新使用。
    void set_etag(const ceph::buffer::list& _etag ) {
      etag = _etag;
    }

    // 缓存对象 ACL 的编码值，后续可原样写回。
    void set_acls(const ceph::buffer::list& _acls ) {
      acls = _acls;
    }

    // 分开编码键和属性，文件或链接默认在编码之后递增本地计数。
    void encode_attrs(ceph::buffer::list& ux_key1,
		      ceph::buffer::list& ux_attrs1,
		      bool inc_ov = true);

    // 持句柄锁从两份属性恢复快照，临时句柄上的文件计数不会随 state 复制。
    DecodeAttrsResult decode_attrs(const ceph::buffer::list* ux_key1,
                                   const ceph::buffer::list* ux_attrs1);

    // 已注册失效回调时将公共散列键传回上层。
    void invalidate();

    // 仅接受匹配的句柄工厂，复用前先从缓存树摘下仍挂接的旧项。
    bool reclaim(const cohort::lru::ObjectFactory* newobj_fac) override;

    // LRU 管理句柄引用和复用顺序，按键检索另走缓存树。
    typedef cohort::lru::LRU<std::mutex> FhLRU;

    // 三种比较入口共用双分量排序，查找无需先构造完整句柄。
    struct FhLT
    {
      // for internal ordering
      // 插入树时比较两个节点携带的键。
      bool operator()(const RGWFileHandle& lhs, const RGWFileHandle& rhs) const
	{ return (lhs.get_key() < rhs.get_key()); }

      // for external search by fh_key
      // 外部查找键位于左侧时与节点键比较。
      bool operator()(const fh_key& k, const RGWFileHandle& fh) const
	{ return k < fh.get_key(); }

      // 节点位于左侧时仍保持相同的排序方向。
      bool operator()(const RGWFileHandle& fh, const fh_key& k) const
	{ return fh.get_key() < k; }
    };

    // 缓存命中只核对键，不比较属性快照或打开状态。
    struct FhEQ
    {
      // 两个节点按其句柄键判断相等。
      bool operator()(const RGWFileHandle& lhs, const RGWFileHandle& rhs) const
	{ return (lhs.get_key() == rhs.get_key()); }

      // 允许直接用外部键验证候选节点。
      bool operator()(const fh_key& k, const RGWFileHandle& fh) const
	{ return k == fh.get_key(); }

      // 交换参数后仍使用同一身份判断。
      bool operator()(const RGWFileHandle& fh, const fh_key& k) const
	{ return fh.get_key() == k; }
    };

    // 安全链接模式支持回收时检查节点是否仍在树中。
    typedef bi::link_mode<bi::safe_link> link_mode; /* XXX normal */
#if defined(FHCACHE_AVL)
    typedef bi::avl_set_member_hook<link_mode> tree_hook_type;
#else
    /* RBT */
    typedef bi::set_member_hook<link_mode> tree_hook_type;
#endif
    // 每个句柄内嵌一个树节点，复用内存前需先解除旧链接。
    tree_hook_type fh_hook;

    // 把成员位置交给侵入式容器，由节点反查宿主句柄。
    typedef bi::member_hook<
      RGWFileHandle, tree_hook_type, &RGWFileHandle::fh_hook> FhHook;

    // 条件编译选择树实现，比较规则和内嵌节点位置保持一致。
#if defined(FHCACHE_AVL)
    typedef bi::avltree<RGWFileHandle, bi::compare<FhLT>, FhHook> FHTree;
#else
    typedef bi::rbtree<RGWFileHandle, bi::compare<FhLT>, FhHook> FhTree;
#endif
    // 按对象散列选择分区，在分区锁内用完整键定位句柄。
    typedef cohort::lru::TreeX<RGWFileHandle, FhTree, FhLT, FhEQ, fh_key,
			       std::mutex> FHCache;

    // 销毁时清理缓存关联，并归还为父链保留的引用。
    ~RGWFileHandle() override;

    friend std::ostream& operator<<(std::ostream &os,
				    RGWFileHandle const &rgw_fh);

    // 缓存未命中时暂存构造参数，由 LRU 决定新分配还是复用节点。
    class Factory : public cohort::lru::ObjectFactory
    {
    public:
      // 新句柄归属的挂载实例。
      RGWLibFS* fs;
      // 子项用父句柄确定深度和所属桶。
      RGWFileHandle* parent;
      // 借用当前查找的键，构造句柄时才复制。
      const fh_key& fhk;
      // 借用可移动的局部名字，工厂不能超出本次查找的生命周期。
      std::string& name;
      // 保存已剔除临时查找位的构造标志。
      uint32_t flags;

      // 缺少父项和键时无法构造普通缓存节点。
      Factory() = delete;

      // 在 LRU 选择内存来源之前保留同一组构造参数。
      Factory(RGWLibFS* _fs, RGWFileHandle* _parent,
	      const fh_key& _fhk, std::string& _name, uint32_t _flags)
	: fs(_fs), parent(_parent), fhk(_fhk), name(_name),
	  flags(_flags) {}

      // 接收已经获准回收的节点，先结束旧对象生命周期。
      void recycle (cohort::lru::Object* o) override {
	/* re-use an existing object */
	o->~Object(); // call lru::Object virtual dtor
	// placement new!
	// 在原地址构造全新句柄，旧名字和写请求不会被继承。
	new (o) RGWFileHandle(fs, parent, fhk, name, flags);
      }

      // 无可复用节点时用相同参数分配独立句柄。
      cohort::lru::Object* alloc() override {
	return new RGWFileHandle(fs, parent, fhk, name, flags);
      }
    }; /* Factory */

  }; /* RGWFileHandle */

  // 注册 Unix 快照的通用编解码包装。
  WRITE_CLASS_ENCODER(RGWFileHandle);

  // 从有效公共句柄取回宿主，调用方仍需维持原有引用。
  inline RGWFileHandle* get_rgwfh(struct rgw_file_handle* fh) {
    return static_cast<RGWFileHandle*>(fh->fh_private);
  }

  // 只解释查找参数中的类型位，其余请求选项不影响类型判定。
  inline enum rgw_fh_type fh_type_of(uint32_t flags) {
    enum rgw_fh_type fh_type;
    switch(flags & RGW_LOOKUP_TYPE_FLAGS)
    {
    // 只有目录提示时按目录查找。
    case RGW_LOOKUP_FLAG_DIR:
      fh_type = RGW_FS_TYPE_DIRECTORY;
      break;
    // 只有文件提示时按普通文件查找。
    case RGW_LOOKUP_FLAG_FILE:
      fh_type = RGW_FS_TYPE_FILE;
      break;
    // 未指定或同时指定两类提示时保留未知类型。
    default:
      fh_type = RGW_FS_TYPE_NIL;
    };
    return fh_type;
  }

  // 查找返回句柄和状态位，第二项可以标明本次新建了缓存项。
  typedef std::tuple<RGWFileHandle*, uint32_t> LookupFHResult;
  // 创建类操作将句柄和整数结果配对，使用句柄前还需检查指针。
  typedef std::tuple<RGWFileHandle*, int> MkObjResult;

  // 一个挂载实例汇集身份、根目录、句柄缓存及延迟失效事件。
  class RGWLibFS
  {
    // 借用进程上下文读取本挂载使用的缓存和过期配置。
    CephContext* cct;
    // C 文件系统接口从这里取得挂载私有指针和根句柄。
    struct rgw_fs fs{};
    // 根句柄与挂载实例同寿命，无需从 LRU 分配。
    RGWFileHandle root_fh;
    // 上层注册的失效通知入口，未注册时跳过通知。
    rgw_fh_callback_t invalidate_cb;
    // 回调时原样交回的调用方上下文。
    void *invalidate_arg;
    // 回收循环每轮结束时检查停止请求。
    bool shutdown;

    // 挂载实例的引用计数独立于各文件句柄的 LRU 引用。
    mutable std::atomic<uint64_t> refcnt;

    // 分区树负责从双分量键找到内存句柄。
    RGWFileHandle::FHCache fh_cache;
    // LRU 跟踪访问顺序，决定哪些节点可被工厂复用。
    RGWFileHandle::FhLRU fh_lru;

    // 挂载时提供的身份字符串也用来派生根设备号。
    std::string uid; // should match user.user_id, iiuc

    // 认证取得的 SAL 用户由挂载持有，单次请求可使用其副本。
    std::unique_ptr<rgw::sal::User> user;
    // 保存用于按访问键查用户和比对密钥的挂载凭据。
    RGWAccessKey key; // XXXX acc_key

    // 所有挂载共享递增的实例计数。
    static std::atomic<uint32_t> fs_inst_counter;

    // 首次无状态写入按此秒数安排关闭，定义处初值为 10。
    static uint32_t write_completion_interval_s;

    // 事件队列的短临界区使用作用域锁。
    using lock_guard = std::lock_guard<std::mutex>;
    // 延迟加锁的路径可在取得锁前先准备局部状态。
    using unique_lock = std::unique_lock<std::mutex>;

    // 枚举结束时按值排队，回收线程稍后用键重新查找目录。
    struct event
    {
      // 当前队列只记录目录枚举事件。
      enum class type : uint8_t { READDIR } ;
      // 消费时按事件类别选择失效规则。
      type t;
      // 保存键副本，等待过期期间无需保留目录裸指针。
      const fh_key fhk;
      // 从句柄访问时间取值，回收时加上配置的有效秒数。
      struct timespec ts;
      // 入队前固定本次枚举对应的身份和时间。
      event(type t, const fh_key& k, const struct timespec& ts)
	: t(t), fhk(k), ts(ts) {}
    };

    friend std::ostream& operator<<(std::ostream &os,
				    RGWLibFS::event const &ev);

    // 回收线程在锁内取出一批到期事件，再到锁外查句柄。
    using event_vector = /* boost::small_vector<event, 16> */
      std::vector<event>;

    // 无状态写入把结束工作交给定时器，回调期间必须保持句柄有效。
    struct WriteCompletion
    {
      // 回调保存句柄引用，不单独持有某一笔写请求。
      RGWFileHandle& rgw_fh;

      // 构造回调时增加句柄引用，防止等待期间被 LRU 复用。
      explicit WriteCompletion(RGWFileHandle& _fh) : rgw_fh(_fh) {
	rgw_fh.get_fs()->ref(&rgw_fh);
      }

      // 到期时尝试关闭句柄当前的写入，回调没有返回错误的通道。
      void operator()() {
	// close 在句柄锁内查看是否仍有待结束的请求。
	rgw_fh.close(); /* will finish in-progress write */
	// 关闭尝试结束后归还排队时取得的引用。
	rgw_fh.get_fs()->unref(&rgw_fh);
      }
    };

    // 各挂载共用单调时钟定时器，写请求保存事件编号以便续期。
    static ceph::timer<ceph::mono_clock> write_timer;

    // 挂载级状态把关闭标记与待回收的枚举事件集中管理。
    struct State {
      // 枚举入队与回收批量出队共用此锁，目录自身另有句柄锁。
      std::mutex mtx;
      // 关闭位可在查找入口独立读取，无需为此锁住事件队列。
      std::atomic<uint32_t> flags;
      // 队尾接收新事件，回收从队首检查到期时间。
      std::deque<event> events;

      // 新挂载允许查找，直到 close 设置关闭位。
      State() : flags(0) {}

      // 调用者已持有挂载状态锁，追加事件时不重复加锁。
      void push_event(const event& ev) {
	events.push_back(ev);
      }
    } state;

    // 原子递增返回新序号，构造挂载时仅触发计数。
    uint32_t new_inst() {
      return ++fs_inst_counter;
    }

    friend class RGWFileHandle;
    friend class RGWLibProcess;

  public:

    // 初始挂载状态不含关闭标记。
    static constexpr uint32_t FLAG_NONE =      0x0000;
    // 关闭开始时置位，阻止按名和公共句柄入口继续查找。
    static constexpr uint32_t FLAG_CLOSED =    0x0001;

    // 桶统计请求把容量、创建时间和对象数写回调用方提供的结构。
    struct BucketStats {
      // 桶统计报告的对象合计大小，单位为字节。
      size_t size;
      // 同一批对象按存储统计粒度取整后的字节数。
      size_t size_rounded;
      // 从桶信息读取的创建时间。
      real_time creation_time;
      // 桶级对象计数，不能直接当作当前目录的子项数。
      uint64_t num_entries;
    };

    // 建立挂载私有缓存和根句柄，认证另由 authorize 完成。
    RGWLibFS(CephContext* _cct, const char *_uid, const char *_user_id,
	    const char* _key, const char *root)
      // 初始持有一个挂载引用，尚未注册失效回调。
      : cct(_cct), root_fh(this), invalidate_cb(nullptr),
	invalidate_arg(nullptr), shutdown(false), refcnt(1),
	// 配置决定查找树分区数和句柄缓存大小。
	fh_cache(cct->_conf->rgw_nfs_fhcache_partitions,
		 cct->_conf->rgw_nfs_fhcache_size),
	// LRU 单独配置分道数量和每道高水位。
	fh_lru(cct->_conf->rgw_nfs_lru_lanes,
	       cct->_conf->rgw_nfs_lru_lane_hiwat),
	uid(_uid), key(_user_id, _key) {

      // 缺省根或单个斜杠表示从可见桶列表开始。
      if (!root || !strcmp(root, "/")) {
        root_fh.init_rootfs(uid, RGWFileHandle::root_name, false);
      } else {
        // 指定名字时把该桶直接暴露为挂载根。
        root_fh.init_rootfs(uid, root, true);
      }

      /* pointer to self */
      // 从公共文件系统指针可反查此挂载实例。
      fs.fs_private = this;

      /* expose public root fh */
      // 将内嵌根句柄交给 C 调用方作为首个查找起点。
      fs.root_fh = root_fh.get_fh();

      // 完成根初始化后增加共享实例计数。
      new_inst();
    }

    // 已有有效引用时仅需原子增加计数，不借此发布其他状态。
    friend void intrusive_ptr_add_ref(const RGWLibFS* fs) {
      fs->refcnt.fetch_add(1, std::memory_order_relaxed);
    }

    // 释放分支检查 fetch_sub 返回的递减前数值。
    friend void intrusive_ptr_release(const RGWLibFS* fs) {
      // 当前条件是旧值为零，旧值为一时只减到零而不会进入删除分支。
      if (fs->refcnt.fetch_sub(1, std::memory_order_release) == 0) {
	// 删除实例前执行获取栅栏，与此前的释放操作配合。
	std::atomic_thread_fence(std::memory_order_acquire);
	delete fs;
      }
    }

    // 手工延长挂载寿命并返回同一实例。
    RGWLibFS* ref() {
      intrusive_ptr_add_ref(this);
      return this;
    }

    // 通过与侵入式指针相同的计数路径归还挂载引用。
    inline void rele() {
      intrusive_ptr_release(this);
    }

    // 请求回收循环停止，不在此处清空句柄树。
    void stop() { shutdown = true; }

    // 逐出时先让新查找无法命中该项，再归还当前路径持有的引用。
    void release_evict(RGWFileHandle* fh) {
      /* remove from cache, releases sentinel ref */
      // 按对象分量选分区并由缓存内部取锁摘除节点。
      fh_cache.remove(fh->fh.fh_hk.object, fh,
		      RGWFileHandle::FHCache::FLAG_LOCK);
      /* release call-path ref */
      // 从树中移除后仍需单独归还 LRU 引用。
      (void) fh_lru.unref(fh, cohort::lru::FLAG_NONE);
    }

    // 挂载先按访问键向 SAL 查询用户，再核对凭据和停用状态。
    int authorize(const DoutPrefixProvider *dpp, rgw::sal::Driver* driver) {
      // 查询结果写入挂载持有的用户指针，保留返回码供最终返回。
      int ret = driver->get_user_by_access_key(dpp, key.id, null_yield, &user);
      // 本地查找成功时仍须在用户记录内找到同一访问键。
      if (ret == 0) {
	RGWAccessKey* k = user->get_info().get_key(key.id);
	// 键已不存在或密钥不符时拒绝挂载。
	if (!k || (k->key != key.key))
	  return -EINVAL;
	// 凭据匹配也不能绕过用户停用检查。
	if (user->get_info().suspended)
	  return -ERR_USER_SUSPENDED;
      } else {
	/* try external authenticators (ldap for now) */
	// 本地查询失败后取得外部认证助手，尝试解释令牌。
	rgw::LDAPHelper* ldh = g_rgwlib->get_ldh(); /* !nullptr */
	RGWToken token;
	/* boost filters and/or string_ref may throw on invalid input */
	try {
	  // 将访问键标识按 Base64 令牌解码。
	  token = rgw::from_base64(key.id);
	} catch(...) {
	  // 输入异常时改用空令牌，让有效性检查挡住认证。
	  token = std::string("");
	}
	// 只有令牌有效且外部认证成功才尝试加载用户信息。
	if (token.valid() && (ldh->auth(token.id, token.key) == 0)) {
	  /* try to driver user if it doesn't already exist */
	  // 加载失败时尝试以独占创建方式保存用户。
	  if (user->load_user(dpp, null_yield) < 0) {
	    // 内层返回码只用于记录保存失败，不会更新外层查询结果。
	    int ret = user->store_user(dpp, null_yield, true);
	    if (ret < 0) {
	      lsubdout(get_context(), rgw, 10)
		<< "NOTICE: failed to driver new user's info: ret=" << ret
		<< dendl;
	    }
	  }
	} /* auth success */
      }
      // 外部认证分支也返回首次按访问键查询的结果。
      return ret;
    } /* authorize */

    // 保存失效回调及其上下文，后续注册会替换原值。
    int register_invalidate(rgw_fh_callback_t cb, void *arg, uint32_t flags) {
      invalidate_cb = cb;
      invalidate_arg = arg;
      return 0;
    }

    /* find RGWFileHandle by id  */
    // 仅按内部键查缓存，未命中就返回空句柄，不会分配新节点。
    LookupFHResult lookup_fh(const fh_key& fhk,
			     const uint32_t flags = RGWFileHandle::FLAG_NONE) {
      using std::get;

      // cast int32_t(RGWFileHandle::FLAG_NONE) due to strictness of Clang
      // the cast transfers a lvalue into a rvalue  in the ctor
      // check the commit message for the full details
      // 初值表示没有命中，也没有创建新句柄。
      LookupFHResult fhr { nullptr, uint32_t(RGWFileHandle::FLAG_NONE) };

      // 分区锁随查找结果保留到取得有效引用或决定重试。
      RGWFileHandle::FHCache::Latch lat;
      // 已持有句柄锁的调用者通过此位避免再次取锁。
      bool fh_locked = flags & RGWFileHandle::FLAG_LOCKED;

    retry:
      // 每次重试都重新定位节点，不能沿用上次未获引用的地址。
      RGWFileHandle* fh =
	fh_cache.find_latch(fhk.fh_hk.object /* partition selector*/,
			    fhk /* key */, lat /* serializer */,
			    RGWFileHandle::FHCache::FLAG_LOCK);
      /* LATCHED */
      // 仅命中时需要在分区锁内协调句柄锁和 LRU 引用。
      if (fh) {
	// 调用者未持锁时由本次查找取得句柄锁。
	if (likely(! fh_locked))
	    fh->mtx.lock(); // XXX !RAII because may-return-LOCKED
	/* need initial ref from LRU (fast path) */
	// 初始引用失败说明不能继续使用该候选项，释放本轮取得的锁后重查。
	if (! fh_lru.ref(fh, cohort::lru::FLAG_INITIAL)) {
	  lat.lock->unlock();
	  // 重试时保留调用者原先持有的锁。
	  if (likely(! fh_locked))
	    fh->mtx.unlock();
	  goto retry; /* !LATCHED */
	}
	/* LATCHED, LOCKED */
	// 此重载只按 FLAG_LOCK 决定是否带锁返回，即使入口声明已经持锁。
	if (! (flags & RGWFileHandle::FLAG_LOCK))
	  fh->mtx.unlock(); /* ! LOCKED */
      } /* fh */
      // 命中和未命中都要归还分区锁，命中项由引用维持寿命。
      lat.lock->unlock(); /* !LATCHED */
      get<0>(fhr) = fh;
      if (fh) {
	    lsubdout(get_context(), rgw, 17)
	      << __func__ << " 1 " << *fh
	      << dendl;
      }
      return fhr;
    } /* lookup_fh(const fh_key&) */

    /* find or create an RGWFileHandle */
    // 按父项和基名查找，缺项时分配本地句柄，不向存储驱动创建对象。
    LookupFHResult lookup_fh(RGWFileHandle* parent, const char *name,
			     const uint32_t flags = RGWFileHandle::FLAG_NONE) {
      using std::get;

      // cast int32_t(RGWFileHandle::FLAG_NONE) due to strictness of Clang
      // the cast transfers a lvalue into a rvalue  in the ctor
      // check the commit message for the full details
      LookupFHResult fhr { nullptr, uint32_t(RGWFileHandle::FLAG_NONE) };

      /* mount is stale? */
      // 挂载已关闭时直接返回空结果，避免向正在排空的树插入新项。
      if (state.flags & FLAG_CLOSED)
	return fhr;

      RGWFileHandle::FHCache::Latch lat;
      // 区分调用者已持锁和要求返回时持锁两种语义。
      bool fh_locked = flags & RGWFileHandle::FLAG_LOCKED;

      // 单独保留可移动的基名供未命中时构造节点。
      std::string obj_name{name};
      std::string key_name{parent->make_key_name(name)};
      // 由父层级和用户标识计算真正用于缓存比较的键。
      fh_key fhk = parent->make_fhk(obj_name);

      lsubdout(get_context(), rgw, 10)
	<< __func__ << " called on "
	<< parent->object_name() << " for " << key_name
	<< " (" << obj_name << ")"
	<< " -> " << fhk
	<< dendl;

    retry:
      // 在同一分区锁下检查命中并保留未命中时的插入位置。
      RGWFileHandle* fh =
	fh_cache.find_latch(fhk.fh_hk.object /* partition selector*/,
			    fhk /* key */, lat /* serializer */,
			    RGWFileHandle::FHCache::FLAG_LOCK);
      /* LATCHED */
      // 命中后先协调句柄锁，再检查删除状态并尝试取得初始引用。
      if (fh) {
	if (likely(! fh_locked))
	  fh->mtx.lock(); // XXX !RAII because may-return-LOCKED
	// 删除路径可能已标记节点但尚未摘树，不能把它作为新结果交出。
	if (fh->flags & RGWFileHandle::FLAG_DELETED) {
	  /* for now, delay briefly and retry */
	  // 等待前释放分区锁和本轮取得的句柄锁，让删除路径继续。
	  lat.lock->unlock();
	  if (likely(! fh_locked))
	    fh->mtx.unlock();
	  // 退让 20 毫秒后按原键重查，候选地址可能已经更换。
	  std::this_thread::sleep_for(std::chrono::milliseconds(20));
	  goto retry; /* !LATCHED */
	}
	/* need initial ref from LRU (fast path) */
	// 未取得初始引用时也要放弃本轮查找结果。
	if (! fh_lru.ref(fh, cohort::lru::FLAG_INITIAL)) {
	  lat.lock->unlock();
	  // 只释放本次自行取得的句柄锁，再回到分区查找。
	  if (likely(! fh_locked))
	    fh->mtx.unlock();
	  goto retry; /* !LATCHED */
	}
	/* LATCHED, LOCKED */
	// 没要求带锁返回时也只释放本次取得的锁。
	if (! (flags & RGWFileHandle::FLAG_LOCK))
	  if (likely(! fh_locked))
	    fh->mtx.unlock(); /* ! LOCKED */
      } else {
	/* make or re-use handle */
	// 未命中时将构造参数交给工厂，去掉只对查找有意义的标志。
	RGWFileHandle::Factory prototype(this, parent, fhk,
					 obj_name, CREATE_FLAGS(flags));
	// 请求初始引用，插入操作还会通过该参数报告是否复用了节点。
	uint32_t iflags{cohort::lru::FLAG_INITIAL};
	// 在最近使用端接入新句柄，内存可能来自旧节点。
	fh = static_cast<RGWFileHandle*>(
	  fh_lru.insert(&prototype,
			cohort::lru::Edge::MRU,
			iflags));
	// 取得节点后才可向查找树公布它。
	if (fh) {
	  /* lock fh (LATCHED) */
	  // 请求带锁返回时先锁定新节点，调用方可继续初始化属性。
	  if (flags & RGWFileHandle::FLAG_LOCK)
	    fh->mtx.lock();
	  // 普通分配没有改变原树位置，可以复用查找时留下的插入点。
	  if (likely(! (iflags & cohort::lru::FLAG_RECYCLE))) {
	    /* inserts at cached insert iterator, releasing latch */
	    // 插入完成时由缓存一并释放分区锁。
	    fh_cache.insert_latched(
	      fh, lat, RGWFileHandle::FHCache::FLAG_UNLOCK);
	  } else {
	    /* recycle step invalidates Latch */
	    // 回收旧节点可能改变树结构，需在已持有的分区锁下重新定位插入点。
	    fh_cache.insert(
	      fhk.fh_hk.object, fh, RGWFileHandle::FHCache::FLAG_NONE);
	    // 这条插入路径没有委托解锁，须显式释放。
	    lat.lock->unlock(); /* !LATCHED */
	  }
	  // 返回创建位只说明本次新增了句柄缓存节点。
	  get<1>(fhr) |= RGWFileHandle::FLAG_CREATE;
	  /* ref parent (non-initial ref cannot fail on valid object) */
	  // 非挂载点父项需要额外引用，防止子项存活期间父链被回收。
	  if (! parent->is_mount()) {
	    (void) fh_lru.ref(parent, cohort::lru::FLAG_NONE);
	  }
	  // 两条新建路径都已解锁，跳过命中路径的解锁语句。
	  goto out; /* !LATCHED */
	} else {
	  // 分配未得到节点时先让出分区，再重新检查是否已有其他线程插入。
	  lat.lock->unlock();
	  goto retry; /* !LATCHED */
	}
      }
      // 命中路径在取得引用后释放分区锁。
      lat.lock->unlock(); /* !LATCHED */
    out:
      get<0>(fhr) = fh;
      if (fh) {
	    lsubdout(get_context(), rgw, 17)
	      << __func__ << " 2 " << *fh
	      << dendl;
      }
      return fhr;
    } /*  lookup_fh(RGWFileHandle*, const char *, const uint32_t) */

    // 归还普通句柄引用，挂载点由实例直接持有。
    inline void unref(RGWFileHandle* fh) {
      if (likely(! fh->is_mount())) {
	(void) fh_lru.unref(fh, cohort::lru::FLAG_NONE);
      }
    }

    // 为已有效的普通句柄增加引用，定时回调借此跨越写调用的生命周期。
    inline RGWFileHandle* ref(RGWFileHandle* fh) {
      if (likely(! fh->is_mount())) {
	fh_lru.ref(fh, cohort::lru::FLAG_NONE);
      }
      return fh;
    }

    // 普通文件已删除时返回过期错误，否则从句柄快照导出属性。
    int getattr(RGWFileHandle* rgw_fh, struct stat* st);

    // 按掩码更新 Unix 属性，桶作为不可变根跳过修改。
    int setattr(RGWFileHandle* rgw_fh, struct stat* st, uint32_t mask,
		uint32_t flags);

    // 读取指定扩展属性并把结果交给调用方回调。
    int getxattrs(RGWFileHandle* rgw_fh, rgw_xattrlist* attrs,
		  rgw_getxattr_cb cb, void *cb_arg, uint32_t flags);

    // 逐个回传可暴露的扩展属性名，回调可要求停止。
    int lsxattrs(RGWFileHandle* rgw_fh, rgw_xattrstr *filter_prefix,
		 rgw_getxattr_cb cb, void *cb_arg, uint32_t flags);

    // 将调用方给出的扩展属性集合写入目标对象。
    int setxattrs(RGWFileHandle* rgw_fh, rgw_xattrlist* attrs, uint32_t flags);

    // 只移除指定扩展属性，保留对象正文。
    int rmxattrs(RGWFileHandle* rgw_fh, rgw_xattrlist* attrs, uint32_t flags);

    // 重写旧版句柄属性时关闭编码后的计数递增。
    void update_fh(RGWFileHandle *rgw_fh);

    // 查询桶统计并在匹配时取得对应目录句柄。
    LookupFHResult stat_bucket(RGWFileHandle* parent, const char *path,
			       RGWLibFS::BucketStats& bs,
			       uint32_t flags);

    // 根据上层给出的类型和可选 stat 信息合成叶项，省去对象查询。
    LookupFHResult fake_leaf(RGWFileHandle* parent, const char *path,
			     enum rgw_fh_type type = RGW_FS_TYPE_NIL,
			     struct stat *st = nullptr, uint32_t mask = 0,
			     uint32_t flags = RGWFileHandle::FLAG_NONE);

    // 查对象属性并可退到前缀枚举，以识别没有独立对象的目录。
    LookupFHResult stat_leaf(RGWFileHandle* parent, const char *path,
			     enum rgw_fh_type type = RGW_FS_TYPE_NIL,
			     uint32_t flags = RGWFileHandle::FLAG_NONE);

    // 从指定字节位置读取正文，实际复制量经输出参数带回。
    int read(RGWFileHandle* rgw_fh, uint64_t offset, size_t length,
	     size_t* bytes_read, void* buffer, uint32_t flags);

    // 从链接对象读取目标路径，缓冲区容量以字节计。
    int readlink(RGWFileHandle* rgw_fh, uint64_t offset, size_t length,
	     size_t* bytes_read, void* buffer, uint32_t flags);

    // 先复制到新键再删除源项，两步之间可能同时存在两个名字。
    int rename(RGWFileHandle* old_fh, RGWFileHandle* new_fh,
	       const char *old_name, const char *new_name);

    // 先提交空对象，前端和操作结果都成功后再查找并初始化文件句柄。
    MkObjResult create(RGWFileHandle* parent, const char *name, struct stat *st,
		      uint32_t mask, uint32_t flags);

    // 把链接目标字符串作为对象正文，同时保存链接类型属性。
    MkObjResult symlink(RGWFileHandle* parent, const char *name,
               const char *link_path, struct stat *st, uint32_t mask, uint32_t flags);

    // 全局根下创建桶，桶内创建以斜杠结尾的目录对象。
    MkObjResult mkdir(RGWFileHandle* parent, const char *name, struct stat *st,
		      uint32_t mask, uint32_t flags);

    // 通常由父项和名字定位目标，重命名也能直接传入源句柄。
    int unlink(RGWFileHandle* rgw_fh, const char *name,
	       uint32_t flags = FLAG_NONE);

    /* find existing RGWFileHandle */
    // 从公共散列键恢复已有句柄，缺少路径信息时不能重建普通缓存项。
    RGWFileHandle* lookup_handle(struct rgw_fh_hk fh_hk) {

      // 挂载关闭后连内嵌根也不再通过此入口返回。
      if (state.flags & FLAG_CLOSED)
	return nullptr;

      RGWFileHandle::FHCache::Latch lat;
      // 包装已有分量，不需要知道原始名字。
      fh_key fhk(fh_hk);

    retry:
      // 重试时重新取得分区锁并按完整身份查树。
      RGWFileHandle* fh =
	fh_cache.find_latch(fhk.fh_hk.object /* partition selector*/,
			    fhk /* key */, lat /* serializer */,
			    RGWFileHandle::FHCache::FLAG_LOCK);
      /* LATCHED */
      // 树中找不到时还要考虑从未插入 LRU 的挂载根。
      if (! fh) {
	// 两个分量都匹配才直接返回内嵌根，跳过普通引用流程。
	if (unlikely(fhk == root_fh.fh.fh_hk)) {
	  /* lookup for root of this fs */
	  fh = &root_fh;
	  goto out;
	}
	lsubdout(get_context(), rgw, 0)
	  << __func__ << " handle lookup failed " << fhk
	  << dendl;
	// 其他缺项保持空指针，统一到出口归还分区锁。
	goto out;
      }
      // 在分区锁保护候选地址期间取得句柄锁，检查是否正在删除。
      fh->mtx.lock();
      // 删除标记存在时先释放两把锁，再等待 20 毫秒重查。
      if (fh->flags & RGWFileHandle::FLAG_DELETED) {
	/* for now, delay briefly and retry */
	lat.lock->unlock();
	fh->mtx.unlock(); /* !LOCKED */
	std::this_thread::sleep_for(std::chrono::milliseconds(20));
	goto retry; /* !LATCHED */
      }
      // LRU 拒绝引用时也释放两把锁，这条路径直接重试。
      if (! fh_lru.ref(fh, cohort::lru::FLAG_INITIAL)) {
	lat.lock->unlock();
	fh->mtx.unlock();
	goto retry; /* !LATCHED */
      }
      /* LATCHED */
      // 引用已经固定节点，公共接口不向调用者移交句柄锁。
      fh->mtx.unlock(); /* !LOCKED */
    out:
      // 包括根和查找失败在内的出口都在这里释放分区锁。
      lat.lock->unlock(); /* !LATCHED */

      /* special case:  lookup root_fh */
      // 解锁后仅对空结果再用原始公共键核对一次根句柄。
      if (! fh) {
	if (unlikely(fh_hk == root_fh.fh.fh_hk)) {
	  fh = &root_fh;
	}
      }

      return fh;
    }

    // 将挂载上下文提供给文件请求和回收逻辑。
    CephContext* get_context() {
      return cct;
    }

    // 返回内嵌的公共文件系统结构。
    struct rgw_fs* get_fs() { return &fs; }

    // 直接借用挂载根，无需查找分区树。
    RGWFileHandle& get_fh() { return root_fh; }

    // 对外设备标识取自根句柄的 Unix 状态。
    uint64_t get_fsid() { return root_fh.state.dev; }

    // 返回挂载所持用户信息的借用指针，依赖用户已加载。
    RGWUserInfo* get_user() { return &user->get_info(); }

    // 重新按访问键取得用户，此接口不向调用方传递查询错误。
    void update_user(const DoutPrefixProvider *dpp) {
      (void) g_rgwlib->get_driver()->get_user_by_access_key(dpp, key.id, null_yield, &user);
    }

    // 置关闭位、排空句柄缓存、注销挂载并归还实例引用。
    void close();
    // 分批检查到期的枚举事件，有更新的枚举时跳过旧事件。
    void gc();
  }; /* RGWLibFS */

// 将桶名和桶内键拼成内部请求路径，原样保留键内的斜杠。
static inline std::string make_uri(const std::string& bucket_name,
				   const std::string& object_name) {
  std::string uri("/");
  // 预留前导斜杠和桶名后的分隔符两个字节。
  uri.reserve(bucket_name.length() + object_name.length() + 2);
  uri += bucket_name;
  uri += "/";
  uri += object_name;
  return uri;
}

/*
  read directory content (buckets)
*/

// 将全局根的 readdir 转换为列桶操作，每个桶作为一个目录项交回。
class RGWListBucketsRequest : public RGWLibRequest,
			      public RGWListBuckets /* RGWOp */
{
public:
  // 根句柄负责保留最后一次交付的桶名。
  RGWFileHandle* rgw_fh;
  // 保存调用方选择的数字偏移或名字形式。
  RGWFileHandle::readdir_offset offset;
  // 回调时透传调用方的枚举上下文。
  void* cb_arg;
  // 回调返回零表示本轮无法再接收条目。
  rgw_readdir_cb rcb;
  // 只有数字模式才借用调用方的偏移输出位置。
  uint64_t* ioff;
  // 仅在回调允许继续时增加的计数。
  size_t ix;
  // 交给根目录累加链接数，在调用回调前已自增。
  uint32_t d_count;
  // 单独记录回调中断，以区别后端确实没有下一页。
  bool rcb_eof; // caller forced early stop in readdir cycle

  // 接管本次请求的用户对象，按偏移形式还原列桶起点。
  RGWListBucketsRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
			RGWFileHandle* _rgw_fh, rgw_readdir_cb _rcb,
			void* _cb_arg, RGWFileHandle::readdir_offset& _offset)
    : RGWLibRequest(_cct, std::move(_user)), rgw_fh(_rgw_fh), offset(_offset),
      cb_arg(_cb_arg), rcb(_rcb), ioff(nullptr), ix(0), d_count(0),
      rcb_eof(false) {

    // 数字模式保留输出指针，零值从头开始。
    if (unlikely(!! std::get_if<uint64_t*>(&offset))) {
      ioff = get<uint64_t*>(offset);
      // 正偏移只能取回根句柄上最后保存的键。
      const auto& mk = rgw_fh->find_marker(*ioff);
      // 存在缓存标记时仅取桶名作为列桶游标。
      if (mk) {
	marker = mk->name;
      }
    } else {
      // 名字模式可直接指定前一个桶，空指针不设起点。
      const char* mk = get<const char*>(offset);
      if (mk) {
	marker = mk;
      }
    }
    // 让库前端把该请求自身作为列桶操作执行。
    op = this;
  }

  // 通用权限读取不在桶策略阶段提前结束。
  bool only_bucket() override { return false; }

  // 请求状态就绪后把列桶操作绑定到库处理器的驱动。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 复用本请求的状态和处理器，供基类执行列桶。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 将根枚举描述为无附加查询参数的 GET。
  int header_init() override {
    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    /* XXX derp derp derp */
    // 三种路径均指向全局根，避免被解析为某个桶。
    state->relative_uri = "/";
    state->info.request_uri = "/"; // XXX
    state->info.effective_uri = "/";
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 使用负值表示调用方不额外限制列桶总数。
  int get_params(optional_yield) override {
    limit = -1; /* no limit */
    return 0;
  }

  // 开始响应后允许接收分批返回的桶，即使当前为空。
  void send_response_begin(bool has_buckets) override {
    sent_data = true;
  }

  // 逐个转发本批桶名，遇到回调拒绝就提前结束本批。
  void send_response_data(std::span<const RGWBucketEnt> buckets) override {
    // 未收到开始通知时不向调用方发送条目。
    if (!sent_data)
      return;
    // 每轮用同一个桶名作为显示名和下一次续读标记。
    for (const auto& ent : buckets) {
      // 回调返回零时记录中断，防止把提前停止误报为读完。
      if (! this->operator()(ent.bucket.name, ent.bucket.name)) {
	/* caller cannot accept more */
	lsubdout(cct, rgw, 5) << "ListBuckets rcb failed"
			      << " dirent=" << ent.bucket.name
			      << " call count=" << ix
			      << dendl;
	rcb_eof = true;
	return;
      }
      // 只有允许继续的条目才计入该计数。
      ++ix;
    }
  } /* send_response_data */

  // 结束时没有额外报文，结果已逐项交给回调。
  void send_response_end() override {
    // do nothing
  }

  // 先推进目录位置和计数，再把桶作为目录交给调用方。
  int operator()(const std::string_view& name,
		 const std::string_view& marker) {
    // 对桶名散列得到本级目录中的数字位置。
    uint64_t off = XXH64(name.data(), name.length(), fh_key::seed);
    // 名字模式没有可写的偏移指针。
    if (!! ioff) {
      *ioff = off;
    }
    /* update traversal cache */
    // 保存可用于下次列桶的原名，不能从数字散列反推名字。
    rgw_fh->add_marker(off, rgw_obj_key{marker.data(), ""},
		       RGW_FS_TYPE_DIRECTORY);
    // 即使本次回调要求停止，该项也已计入链接数增量。
    ++d_count;
    // 根下只提供目录类型提示，不附带 stat 属性。
    return rcb(name.data(), cb_arg, off, nullptr, 0, RGW_LOOKUP_FLAG_DIR);
  }

  // 后端未截断且回调未提前停止才报告枚举完成。
  inline bool eof();
}; /* RGWListBucketsRequest */

/*
  read directory content (bucket objects)
*/

// 将桶内对象和公共前缀合并成一层目录项，名字来自列桶结果。
class RGWReaddirRequest : public RGWLibRequest,
			  public RGWListBucket /* RGWOp */
{
public:
  // 当前目录同时提供桶名、相对前缀和续读缓存。
  RGWFileHandle* rgw_fh;
  // 保留原始位置形式，允许数字或显式名字续读。
  RGWFileHandle::readdir_offset offset;
  // 上层提供的上下文随每个目录项交还。
  void* cb_arg;
  // 对文件和子目录使用同一个回调，类型由最后一个参数区分。
  rgw_readdir_cb rcb;
  // 数字模式下指向调用方可更新的位置。
  uint64_t* ioff;
  // 本类保留调用序号，下面的合并循环没有递增它。
  size_t ix;
  // 文件和目录都会计入交给 readdir 的增量。
  uint32_t d_count;
  // 回调停止与后端分页截断分别记录。
  bool rcb_eof; // caller forced early stop in readdir cycle

  // 构造桶内列举请求，将目录局部位置转回后端的对象键。
  RGWReaddirRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		    RGWFileHandle* _rgw_fh, rgw_readdir_cb _rcb,
		    void* _cb_arg, RGWFileHandle::readdir_offset& _offset)
    : RGWLibRequest(_cct, std::move(_user)), rgw_fh(_rgw_fh), offset(_offset),
      cb_arg(_cb_arg), rcb(_rcb), ioff(nullptr), ix(0), d_count(0),
      rcb_eof(false) {

    // 数字位置只用于决定是否尝试恢复缓存标记。
    if (unlikely(!! std::get_if<uint64_t*>(&offset))) {
      ioff = get<uint64_t*>(offset);
      // 从当前句柄读取最后保存的完整对象键。
      const auto& mk = rgw_fh->find_marker(*ioff);
      // 没有标记时保留默认起点。
      if (mk) {
	marker = *mk;
      }
    } else {
      // 字符串模式的非空指针表示给出了目录内的续读名字。
      const char* mk = get<const char*>(offset);
      if (mk) {
	// 先恢复当前目录相对桶根的路径。
	std::string tmark{rgw_fh->relative_object_name()};
	// 桶根前缀为空，只有下级目录需要添加分隔符。
	if (tmark.length() > 0)
	  tmark += "/";
	tmark += mk;
	// 将拼好的完整名字移入标记，实例和命名空间留空。
	marker = rgw_obj_key{std::move(tmark), "", ""};
      }
    }

    // 默认每次列举最多请求 1000 项。
    default_max = 1000; // XXX was being omitted
    // 前端通过该指针执行继承来的列桶逻辑。
    op = this;
  }

  // 读取桶策略即可，不为枚举结果逐个读取对象策略。
  bool only_bucket() override { return true; }

  // 将当前目录请求接入 RGWListBucket 的操作生命周期。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 以库驱动和请求状态初始化通用操作，再登记自身。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 用桶级 GET 执行列举，目录范围由前缀和分隔符限定。
  int header_init() override {
    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    /* XXX derp derp derp */
    // 请求路径只指定桶，避免将目录当成需要取正文的对象。
    std::string uri = "/" + rgw_fh->bucket_name() + "/";
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    // 目录路径相对于桶根，不能再包含桶名。
    prefix = rgw_fh->relative_object_name();
    // 非空前缀补斜杠，使目录 a 不匹配同层的 ab。
    if (prefix.length() > 0)
      prefix += "/";
    // 用斜杠把更深层的对象折叠为公共前缀。
    delimiter = '/';

    return 0;
  }

  // 为单个可见名字生成偏移和简化属性，返回上层是否继续。
  int operator()(const std::string_view name, const rgw_obj_key& marker,
		 const ceph::real_time& t, const uint64_t fsz, uint8_t type) {

    // 调用方须先过滤空路径段，空名不能交给目录回调。
    assert(name.length() > 0); // all cases handled in callers

    /* hash offset of name in parent (short name) for NFS readdir cookie */
    // 数字位置只散列短名，目录层级由当前句柄提供。
    uint64_t off = XXH64(name.data(), name.length(), fh_key::seed);
    // 有数字输出位置时在回调之前写回。
    if (unlikely(!! ioff)) {
      *ioff = off;
    }

    /* update traversal cache */
    // 缓存调用方传来的后端标记，下面两类条目都传入 next_marker。
    rgw_fh->add_marker(off, marker, type);
    // 在回调前计数，因此要求停止的最后一项也会计入。
    ++d_count;

    /* set c/mtime and size from bucket index entry */
    // 平台字段名虽有差异，三项时间都复用传入的同一个值。
    struct stat st = {};
#ifdef HAVE_STAT_ST_MTIMESPEC_TV_NSEC
    st.st_atimespec = ceph::real_clock::to_timespec(t);
    st.st_mtimespec = st.st_atimespec;
    st.st_ctimespec = st.st_atimespec;
#else
    st.st_atim = ceph::real_clock::to_timespec(t);
    st.st_mtim = st.st_atim;
    st.st_ctim = st.st_atim;
#endif
    // 文件使用索引记账字节数，合成子目录传入零。
    st.st_size = fsz;

    // 栈上的 stat 只在回调期间有效，掩码限定了可读取的字段。
    return rcb(name.data(), cb_arg, off, &st, RGWFileHandle::RCB_MASK,
	       (type == RGW_FS_TYPE_DIRECTORY) ?
	       RGW_LOOKUP_FLAG_DIR :
	       RGW_LOOKUP_FLAG_FILE);
  }

  // 把构造时的页大小交给列桶操作。
  int get_params(optional_yield) override {
    max = default_max;
    return 0;
  }

  // 在当前页内按短名归并对象和公共前缀，不额外读取对象正文。
  void send_response() override {
    req_state* state = get_state();
    // 本页合成目录共用一次时间采样。
    auto cnow = real_clock::now();

    /* enumerate objs and common_prefixes in parallel,
     * avoiding increment on and end iterator, which is
     * undefined */

    // 两路游标各自维护当前位置和短名视图，只有被选中的一路前进。
    class DirIterator
    {
      // 借用列桶返回的对象条目，保留索引中的时间和大小。
      std::vector<rgw_bucket_dir_entry>& objs;
      // 对象迭代器到末尾后不再读取对象短名。
      std::vector<rgw_bucket_dir_entry>::iterator obj_iter;

      // 公共前缀表提供折叠后的子目录候选。
      std::map<std::string, bool>& common_prefixes;
      // 前缀游标独立前进，避免跳过夹在文件之间的目录。
      std::map<string, bool>::iterator cp_iter;

      // 对象短名视图借用完整键的末段。
      boost::optional<std::string_view> obj_sref;
      // 目录短名视图借用移除结尾斜杠后的前缀。
      boost::optional<std::string_view> cp_sref;
      // 单独标记无法作为目录名交付的单个斜杠。
      bool _skip_cp;

    public:

      // 分别初始化两路游标，即使其中一路为空也可归并。
      DirIterator(std::vector<rgw_bucket_dir_entry>& objs,
		  std::map<string, bool>& common_prefixes)
	: objs(objs), common_prefixes(common_prefixes), _skip_cp(false)
	{
	  obj_iter = objs.begin();
	  // 预取首个对象的短名供第一次比较。
	  parse_obj();
	  cp_iter = common_prefixes.begin();
	  // 同步准备首个前缀的短名和跳过标志。
	  parse_cp();
	}

      // 判断对象一路是否仍能解引用。
      bool is_obj() {
	return (obj_iter != objs.end());
      }

      // 判断公共前缀一路是否还有候选目录。
      bool is_cp(){
	return (cp_iter != common_prefixes.end());
      }

      // 两路都耗尽才结束当前页，下一页由外层截断标志决定。
      bool eof() {
	return ((!is_obj()) && (!is_cp()));
      }

      // 从完整对象键截取末段，保持原键和索引元数据不变。
      void parse_obj() {
	// 到达末尾时不再访问键，旧视图也不能继续使用。
	if (is_obj()) {
	  std::string_view sref{obj_iter->key.name};
	  size_t last_del = sref.find_last_of('/');
	  // 有斜杠时去掉父路径，尾斜杠会产生待过滤的空名。
	  if (last_del != string::npos)
	    sref.remove_prefix(last_del+1);
	  obj_sref = sref;
	}
      } /* parse_obj */

      // 消费一个对象后只刷新对象一路的候选名。
      void next_obj() {
	++obj_iter;
	parse_obj();
      }

      // 将公共前缀转换成上层可按 C 字符串读取的目录名。
      void parse_cp() {
	// 前缀耗尽时不得读取或修改当前键。
	if (is_cp()) {
	  /* leading-/ skip case */
          // 单个斜杠没有可交付的路径段，只保留比较视图并标为跳过。
          if (cp_iter->first == "/") {
	    cp_sref = std::string_view{cp_iter->first};
	    _skip_cp = true;
	    return;
	  } else
	    // 普通前缀必须清除上一项留下的跳过状态。
	    _skip_cp = false;

	  /* it's safest to modify the element in place--a suffix-modifying
	   * string_ref operation is problematic since ULP rgw_file callers
	   * will ultimately need a c-string */
	  // 这里直接改动映射键的底层字符串以去掉末尾斜杠，视图本身不提供终止符。
	  if (cp_iter->first.back() == '/')
	    const_cast<std::string&>(cp_iter->first).pop_back();

	  std::string_view sref{cp_iter->first};
	  size_t last_del = sref.find_last_of('/');
	  // 去掉父路径后仅用最后一段参与归并。
	  if (last_del != string::npos)
	    sref.remove_prefix(last_del+1);
	  cp_sref = sref;
	} /* is_cp */
      } /* parse_cp */

      // 消费或跳过前缀后都要前进并重新判断下一项。
      void next_cp() {
	++cp_iter;
	parse_cp();
      }

      // 供目录分支判断当前候选是否应省略回调。
      bool skip_cp() {
	return _skip_cp;
      }

      // 对象名严格较小时才先交付对象，同名时先走目录且不消耗对象。
      bool entry_is_obj() {
	return (is_obj() &&
		((! is_cp()) ||
		 (obj_sref.get() < cp_sref.get())));
      }

      // 仅在对象游标有效时取出短名视图。
      std::string_view get_obj_sref() {
	return obj_sref.get();
      }

      // 前缀分支用此视图过滤空段并生成回调名字。
      std::string_view get_cp_sref() {
	return cp_sref.get();
      }

      // 通过当前对象位置取得与短名对应的完整索引条目。
      std::vector<rgw_bucket_dir_entry>::iterator& get_obj_iter() {
	return obj_iter;
      }

      // 返回前缀游标本身，调用方需先确认该路未耗尽。
      std::map<string, bool>::iterator& get_cp_iter() {
	return cp_iter;
      }

    }; /* DirIterator */

    // 两路视图依赖当前响应容器，在本次响应内完成消费。
    DirIterator di{objs, common_prefixes};

    // 每轮交付或跳过一个候选，回调要求停止时直接退出。
    for (;;) {

      // 只有本页两路都走完才正常跳出循环。
      if (di.eof()) {
	break; // done
      }

      /* assert: one of is_obj() || is_cp() holds */
      // 先按短名决定本轮取哪一路，再访问对应视图。
      if (di.entry_is_obj()) {
	auto sref = di.get_obj_sref();
	// 以斜杠结尾的对象可能只代表目录自身，空名不另报文件。
	if (sref.empty()) {
	  /* recursive list of a leaf dir (iirc), do nothing */
	} else {
	  /* send a file entry */
	  // 复制当前条目以取得索引中的修改时间和记账大小。
	  auto obj_entry = *(di.get_obj_iter());

	  lsubdout(cct, rgw, 15) << "RGWReaddirRequest "
				 << __func__ << " "
				 << "list uri=" << state->relative_uri << " "
				 << " prefix=" << prefix << " "
				 << " obj path=" << obj_entry.key.name
				 << " (" << sref << ")" << ""
				 << " mtime="
				 << real_clock::to_time_t(obj_entry.meta.mtime)
				 << " size=" << obj_entry.meta.accounted_size
				 << dendl;

	  // 将索引元数据与本页的下一标记交给文件回调，不发起 GET。
	  if (! this->operator()(sref, next_marker, obj_entry.meta.mtime,
				 obj_entry.meta.accounted_size,
				 RGW_FS_TYPE_FILE)) {
	    /* caller cannot accept more */
	    lsubdout(cct, rgw, 5) << "readdir rcb caller signalled stop"
				  << " dirent=" << sref.data()
				  << " call count=" << ix
				  << dendl;
	    // 记住上层提前停止，即使后端未截断也不能宣告完成。
	    rcb_eof = true;
	    return;
	  }
	}
	// 空名也必须推进对象游标，否则会反复遇到同一项。
	di.next_obj(); // and advance object
      } else {
	/* send a dir entry */
	// 单个斜杠不回调，仍在分支末尾消费该前缀。
	if (! di.skip_cp()) {
	  // 取去掉父路径和末尾斜杠的目录名。
	  auto sref = di.get_cp_sref();

	  lsubdout(cct, rgw, 15) << "RGWReaddirRequest "
				 << __func__ << " "
				 << "list uri=" << state->relative_uri << " "
				 << " prefix=" << prefix << " "
				 << " cpref=" << sref
				 << dendl;

	  // 连续分隔符产生的空段无法表示为文件系统目录项。
	  if (sref.empty()) {
	    /* null path segment--could be created in S3 but has no NFS
	     * interpretation */
	  } else {
	    // 公共前缀没有独立文件属性，以本页时间和零长度回调。
	    if (! this->operator()(sref, next_marker, cnow, 0,
				   RGW_FS_TYPE_DIRECTORY)) {
	      /* caller cannot accept more */
	      lsubdout(cct, rgw, 5) << "readdir rcb caller signalled stop"
				    << " dirent=" << sref.data()
				    << " call count=" << ix
				    << dendl;
	      // 目录回调拒绝继续时同样保留未读完状态。
	      rcb_eof = true;
	      return;
	    }
	  }
	}
	// 无论是否交付目录，都只推进前缀一路。
	di.next_cp(); // and advance common_prefixes
      } /* ! di.entry_is_obj() */
    } /* for (;;) */
  }

  // 版本化响应也通过同一归并逻辑生成目录项。
  virtual void send_versioned_response() {
    send_response();
  }

  // 当前页耗尽还需同时排除后端截断和回调中断。
  inline bool eof();
}; /* RGWReaddirRequest */

/*
  dir has-children predicate (bucket objects)
*/

// 删除目录前以小范围列举区分目录标记自身和真正的子项。
class RGWRMdirCheck : public RGWLibRequest,
		      public RGWListBucket /* RGWOp */
{
public:
  // 只读借用待检查目录，提取所属桶和相对路径。
  const RGWFileHandle* rgw_fh;
  // 初始为假，只有响应处理已执行才置真。
  bool valid;
  // 找到任一其他对象或有效公共前缀即可置真。
  bool has_children;

  // 从尚无有效结论的状态开始探测。
  RGWRMdirCheck (CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		 const RGWFileHandle* _rgw_fh)
    : RGWLibRequest(_cct, std::move(_user)), rgw_fh(_rgw_fh), valid(false),
      has_children(false) {
    // 最多请求两项，给可能存在的目录标记自身留一个位置。
    default_max = 2;
    op = this;
  }

  // 空目录探测只需要桶级策略。
  bool only_bucket() override { return true; }

  // 注册列桶操作以便复用桶内前缀查询。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 使用当前请求状态绑定驱动，结果由本类检查。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 用桶级 GET 表达待删除目录的直接子项查询。
  int header_init() override {
    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    // 路径指向桶，目录范围通过下面的前缀传入。
    std::string uri = "/" + rgw_fh->bucket_name() + "/";
    state->relative_uri = uri;
    state->info.request_uri = uri;
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    // 从目标目录的桶内路径生成探测前缀。
    prefix = rgw_fh->relative_object_name();
    // 仅非根目录追加斜杠，防止同名开头的文件影响判断。
    if (prefix.length() > 0)
      prefix += "/";
    // 让更深的后代以公共前缀参与非空判断。
    delimiter = '/';

    return 0;
  }

  // 将两项探测上限交给列桶实现。
  int get_params(optional_yield) override {
    max = default_max;
    return 0;
  }

  // 在响应中只判断是否有子项，不向上层逐条枚举。
  void send_response() override {
    // 区分已处理的空结果和未执行响应的初始状态。
    valid = true;
    // 多个对象必有额外项，单个对象只有键恰等于目录前缀时才可忽略。
    if ((objs.size() > 1) ||
	(! objs.empty() &&
	 (objs.front().key.name != prefix))) {
      has_children = true;
      return;
    }
    // 对象尚未证明非空时继续检查折叠出的下级目录。
    for (auto& iter : common_prefixes) {
      /* readdir never produces a name for this case */
      // 与 readdir 一致，单独的斜杠不构成可见子目录。
      if (iter.first == "/")
	continue;
      // 命中首个有效前缀即结束检查。
      has_children = true;
      break;
    }
  }

  // 对版本化列举沿用相同的目录自身排除条件。
  virtual void send_versioned_response() {
    send_response();
  }

}; /* RGWRMdirCheck */

/*
  create bucket
*/

// 全局根下的 mkdir 通过创建桶实现，桶内目录另走对象 PUT。
class RGWCreateBucketRequest : public RGWLibRequest,
			       public RGWCreateBucket /* RGWOp */
{
public:
  // 借用调用方已准备好的桶名，需保持到请求执行完毕。
  const std::string& bucket_name;

  // 将用户所有权移交请求基类，并把自身登记为建桶操作。
  RGWCreateBucketRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
			std::string& _bname)
    : RGWLibRequest(_cct, std::move(_user)), bucket_name(_bname) {
    op = this;
  }

  // 该标志不限制为桶策略读取，实际读取入口由下方覆盖。
  bool only_bucket() override { return false; }

  // 新桶尚无可读取的旧策略，此步骤直接成功，后续操作仍有独立鉴权。
  int read_permissions(RGWOp* op_obj, optional_yield) override {
    /* we ARE a 'create bucket' request (cf. rgw_rest.cc, ll. 1305-6) */
    return 0;
  }

  // 绑定建桶所需的驱动、状态和库处理器。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 让通用建桶实现使用当前库请求的上下文。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 构造仅含桶名的 PUT，不设置桶内对象键。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "PUT";
    state->op = OP_PUT;

    // 在桶名前加根分隔符，所有 URI 字段使用同一目标。
    string uri = "/" + bucket_name;
    /* XXX derp derp derp */
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 从请求所有者生成新桶的初始访问策略。
  int get_params(optional_yield) override {
    req_state* state = get_state();
    /* we don't have (any) headers, so just create default ACLs */
    // 缺少外部 ACL 头时以所有者标识和显示名创建默认 ACL。
    policy.create_default(state->owner.id, state->owner.display_name);
    return 0;
  }

  // 建桶调用者直接检查执行结果，无需发送响应正文。
  void send_response() override {
    /* TODO: something (maybe) */
  }
}; /* RGWCreateBucketRequest */

/*
  delete bucket
*/

// 删除桶句柄时调用桶级删除操作，区别于删除桶内目录标记。
class RGWDeleteBucketRequest : public RGWLibRequest,
			       public RGWDeleteBucket /* RGWOp */
{
public:
  // 桶名由删除调用方持有，供初始化路径使用。
  const std::string& bucket_name;

  // 接管用户副本并登记删除桶的操作入口。
  RGWDeleteBucketRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
			std::string& _bname)
    : RGWLibRequest(_cct, std::move(_user)), bucket_name(_bname) {
    op = this;
  }

  // 只读取目标桶策略，无需读取对象策略。
  bool only_bucket() override { return true; }

  // 让删除操作使用库前端已经初始化的请求状态。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 将目标驱动和处理器传给通用删除桶实现。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 将删除意图同时写入请求方法和内部操作码。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "DELETE";
    state->op = OP_DELETE;

    // 目标只包含桶名，避免落到桶内对象删除路径。
    string uri = "/" + bucket_name;
    /* XXX derp derp derp */
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 调用方从操作返回码判断结果，不构造网络响应。
  void send_response() override {}

}; /* RGWDeleteBucketRequest */

/*
  put object
*/
// 空文件、目录标记和链接正文共用一次性 PUT，执行阶段沿用 RGWPutObj::execute。
class RGWPutObjRequest : public RGWLibRequest,
			 public RGWPutObj /* RGWOp */
{
public:
  // 按引用保存目标桶，调用方需覆盖整个同步执行期。
  const std::string& bucket_name;
  // 桶内键可带目录标记的结尾斜杠。
  const std::string& obj_name;
  // 借用调用方的缓冲链，首次取数会移走其中的内容。
  buffer::list& bl; /* XXX */
  // 累计交给 PUT 的字节数，不能据此确认索引更新完成。
  size_t bytes_written;

  // 用户归请求所有，桶名、键和正文缓冲链仍来自调用方。
  RGWPutObjRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		  const std::string& _bname, const std::string& _oname,
		  buffer::list& _bl)
    : RGWLibRequest(_cct, std::move(_user)), bucket_name(_bname), obj_name(_oname),
      bl(_bl), bytes_written(0) {
    // 由同一实例提供库请求接口和 RGWPutObj 的数据入口。
    op = this;
  }

  // 预读权限时只取桶策略，仍会向具体对象键写入。
  bool only_bucket() override { return true; }

  // 将通用 PUT 绑定到库驱动，并在执行前检查对象名。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 让继承的执行流程使用本次库请求状态。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED

    // 对最终桶内键执行 S3 名称校验，失败直接返回原错误。
    int rc = valid_s3_object_name(obj_name);
    if (rc != 0)
      return rc;

    return 0;
  }

  // 在正文被移走之前构造 PUT 路径并记录已知长度。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "PUT";
    state->op = OP_PUT;

    /* XXX derp derp derp */
    // 用桶名和对象名构造内部请求的统一资源路径。
    std::string uri = make_uri(bucket_name, obj_name);
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    /* XXX required in RGWOp::execute() */
    // 以字节计入初始缓冲链长度，空文件和目录标记允许为零。
    state->content_length = bl.length();

    return 0;
  }

  // 一次性 PUT 没有外部请求头，按请求所有者建立访问策略。
  int get_params(optional_yield) override {
    req_state* state = get_state();
    /* we don't have (any) headers, so just create default ACLs */
    // 默认 ACL 由通用 PUT 路径随对象属性一起处理。
    policy.create_default(state->owner.id, state->owner.display_name);
    return 0;
  }

  // 通用执行循环调用此接口取正文，返回本次交出的字节数。
  int get_data(buffer::list& _bl) override {
    /* XXX for now, use sharing semantics */
    // 整链移交给输出参数，下一轮没有剩余数据时返回零。
    _bl = std::move(bl);
    uint32_t len = _bl.length();
    // 累计的是取数进度，此时写入器尚可能失败。
    bytes_written += len;
    return len;
  }

  // 调用方通过请求结果和属性取值，不等待 HTTP 响应。
  void send_response() override {}

  // 在取数前按当前缓冲链的完整字节数检查单次 PUT 上限。
  int verify_params() override {
    // 只有严格超过上限才返回对象过大错误。
    if (bl.length() > cct->_conf->rgw_max_put_size)
      return -ERR_TOO_LARGE;
    return 0;
  }

  // 从请求属性表借用指定值，创建成功后可取回实体标签和 ACL。
  buffer::list* get_attr(const std::string& k) {
    auto iter = attrs.find(k);
    // 缺失的键返回空指针，不会插入空属性。
    return (iter != attrs.end()) ? &(iter->second) : nullptr;
  }

}; /* RGWPutObjRequest */

/*
  get object
*/

// 普通读取和读链接都通过范围 GET 把对象内容复制到上层缓冲区。
class RGWReadRequest : public RGWLibRequest,
		       public RGWGetObj /* RGWOp */
{
public:
  // 借用目标句柄以定位桶和相对对象路径。
  RGWFileHandle* rgw_fh;
  // 目标内存由调用方提供，在所有数据回调结束前须保持有效。
  void *ulp_buffer;
  // 已复制字节数也用作下一次复制的目标偏移。
  size_t nread;
  // 剩余可写容量从请求长度递减，限制总复制量。
  size_t read_resid; /* initialize to len, <= sizeof(ulp_buffer) */
  bool do_hexdump = false;

  // 直接接收字节起点和长度，省去从 HTTP 范围头解析参数。
  RGWReadRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		 RGWFileHandle* _rgw_fh, uint64_t off, uint64_t len,
		 void *_ulp_buffer)
    : RGWLibRequest(_cct, std::move(_user)), rgw_fh(_rgw_fh), ulp_buffer(_ulp_buffer),
      nread(0), read_resid(len) {
    op = this;

    /* fixup RGWGetObj (already know range parameters) */
    // 标记范围已解析并要求基类返回部分正文。
    RGWGetObj::range_parsed = true;
    RGWGetObj::get_data = true; // XXX
    RGWGetObj::partial_content = true;
    // 起点取调用方偏移，结束字段设为偏移加长度，实际复制仍受剩余容量约束。
    RGWGetObj::ofs = off;
    RGWGetObj::end = off + len;
  }

  // 读取对象前还需走对象策略读取路径。
  bool only_bucket() override { return false; }

  // 将范围读取绑定到当前驱动及请求状态。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 初始化通用 GET 操作，让数据回调落到本请求。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 设置读取方法并从句柄还原完整请求路径。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    /* XXX derp derp derp */
    // 使用桶内相对名保留所有父目录段，避免只按末级名字读取。
    state->relative_uri = make_uri(rgw_fh->bucket_name(),
			       rgw_fh->relative_object_name());
    state->info.request_uri = state->relative_uri; // XXX
    state->info.effective_uri = state->relative_uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 范围已由构造函数给出，无需补充请求参数。
  int get_params(optional_yield) override {
    return 0;
  }

  // 跨缓冲片段复制响应数据，此实现用剩余容量和片段长度限流，未另用 bl_len。
  int send_response_data(ceph::buffer::list& bl, off_t bl_off,
                         off_t bl_len) override {
    size_t bytes;
    // 依次访问底层片段，起始偏移可跨越多个片段。
    for (auto& bp : bl.buffers()) {
      /* if for some reason bl_off indicates the start-of-data is not at
       * the current buffer::ptr, skip it and account */
      // 偏移严格超过片段时扣除该段，恰好相等时本轮复制零字节。
      if (bl_off > bp.length()) {
	bl_off -= bp.length();
	continue;
      }
      /* read no more than read_resid */
      // 取目标剩余容量和源片段剩余长度中的较小值。
      bytes = std::min(read_resid, size_t(bp.length()-bl_off));
      // 源端跳过本段偏移，目标端接在此前已复制的数据之后。
      memcpy(static_cast<char*>(ulp_buffer)+nread, bp.c_str()+bl_off, bytes);
      // 同步缩减可写空间并推进累计读取量。
      read_resid -= bytes; /* reduce read_resid by bytes read */
      nread += bytes;
      // 起始偏移已消耗，下一片从头复制。
      bl_off = 0;
      /* stop if we have no residual ulp_buffer */
      // 目标缓冲区写满即停止，避免写到调用方给定范围之外。
      if (! read_resid)
	break;
    }
    return 0;
  }

  // 错误响应不向缓冲区填充内容，操作错误由读取调用方另行检查。
  int send_response_data_error(optional_yield) override {
    /* S3 implementation just sends nothing--there is no side effect
     * to simulate here */
    return 0;
  }

  // 禁止在读取权限阶段预取正文。
  bool prefetch_data() override { return false; }

}; /* RGWReadRequest */

/*
  delete object
*/

// 将桶内文件或目录标记的移除交给 RGWDeleteObj。
class RGWDeleteObjRequest : public RGWLibRequest,
			    public RGWDeleteObj /* RGWOp */
{
public:
  // 所属桶名由 unlink 路径提供。
  const std::string& bucket_name;
  // 目标键保留调用方选定的目录后缀。
  const std::string& obj_name;

  // 复用删除调用期间有效的名字，并接管本次请求的用户。
  RGWDeleteObjRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		      const std::string& _bname, const std::string& _oname)
    : RGWLibRequest(_cct, std::move(_user)), bucket_name(_bname), obj_name(_oname) {
    op = this;
  }

  // 删除前按桶策略路径读取权限。
  bool only_bucket() override { return true; }

  // 初始化对象删除操作，前端仍通过请求本身分派。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 将同一状态交给通用删除逻辑，以便取得目标对象。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 设置 DELETE 方法和对应内部操作码。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "DELETE";
    state->op = OP_DELETE;

    /* XXX derp derp derp */
    // 通过桶和完整键构造删除目标，不能省略父目录。
    std::string uri = make_uri(bucket_name, obj_name);
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 不发送响应体，由 unlink 检查执行和操作结果。
  void send_response() override {}

}; /* RGWDeleteObjRequest */

// 复用对象 GET 读取长度和属性，禁止把正文作为文件数据返回。
class RGWStatObjRequest : public RGWLibRequest,
			  public RGWGetObj /* RGWOp */
{
public:
  // 借用待查询对象所在桶的名称。
  const std::string& bucket_name;
  // 对象键由叶项探测路径提供，可能指向目录标记。
  const std::string& obj_name;
  // 保存执行结束时请求状态里的对象字节数。
  uint64_t _size;
  // 留存本次探测选项，下面的范围设置不依赖它。
  uint32_t flags;

  // 缺省对象探测不附带额外标志。
  static constexpr uint32_t FLAG_NONE = 0x000;

  // 从零长度开始建立只取元数据的对象请求。
  RGWStatObjRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		    const std::string& _bname, const std::string& _oname,
		    uint32_t _flags)
    : RGWLibRequest(_cct, std::move(_user)), bucket_name(_bname), obj_name(_oname),
      _size(0), flags(_flags) {
    op = this;

    /* fixup RGWGetObj (already know range parameters) */
    // 预置范围信息，关闭数据返回并将范围设为从零到最大值。
    RGWGetObj::range_parsed = true;
    RGWGetObj::get_data = false; // XXX
    RGWGetObj::partial_content = true;
    RGWGetObj::ofs = 0;
    RGWGetObj::end = UINT64_MAX;
  }

  // 给通用操作提供独立的对象属性查询名称。
  const char* name() const override { return "stat_obj"; }
  // 用属性查询操作码区分普通正文 GET。
  RGWOpType get_type() override { return RGW_OP_STAT_OBJ; }

  // 此入口返回基类的 lastmod，下面两个时间访问器取 mod_time。
  real_time get_mtime() const {
    return lastmod;
  }

  /* attributes */
  // 供叶项查找取回执行时保存的长度。
  uint64_t get_size() { return _size; }
  // 缺少独立变更时间时沿用对象修改时间。
  real_time ctime() { return mod_time; } // XXX
  // 返回基类记录的对象修改时间。
  real_time mtime() { return mod_time; }
  // 暴露请求内的属性表，生命周期受请求对象限制。
  std::map<string, bufferlist>& get_attrs() { return attrs; }

  // 按键查找编码属性，供调用方组合 Unix 键和属性快照。
  buffer::list* get_attr(const std::string& k) {
    auto iter = attrs.find(k);
    // 属性缺失时返回空指针，调用方可保留推断出的文件属性。
    return (iter != attrs.end()) ? &(iter->second) : nullptr;
  }

  // 读取属性也会进入对象策略读取分支。
  bool only_bucket() override { return false; }

  // 将对象属性查询接入库前端的操作分派。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 用通用 GET 初始化请求状态和驱动关联。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 资源路径仍使用 GET，是否返回正文由 get_data 控制。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    /* XXX derp derp derp */
    // 直接使用待探测的键构造路径，保留目录后缀。
    state->relative_uri = make_uri(bucket_name, obj_name);
    state->info.request_uri = state->relative_uri; // XXX
    state->info.effective_uri = state->relative_uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 查询范围已经预设，此处无需补充参数。
  int get_params(optional_yield) override {
    return 0;
  }

  // 不复制回调中的数据，属性由基类保存在请求内。
  int send_response_data(ceph::buffer::list& _bl, off_t s_off,
                         off_t e_off) override {
    /* NOP */
    /* XXX save attrs? */
    return 0;
  }

  // 不为错误生成正文，调用方仍要核对操作结果。
  int send_response_data_error(optional_yield) override {
    /* NOP */
    return 0;
  }

  // 在请求状态释放前保存对象长度。
  void execute(optional_yield y) override {
    // 先执行禁止返回正文的 GET，填充属性和对象大小。
    RGWGetObj::execute(y);
    // 此处无条件复制大小，仅在操作成功后才可视为有效结果。
    _size = get_state()->obj_size;
  }

}; /* RGWStatObjRequest */

// 查询桶级统计并保留挂载层在请求结束后仍需访问的信息。
class RGWStatBucketRequest : public RGWLibRequest,
			     public RGWStatBucket /* RGWOp */
{
public:
  // 请求自有的桶路径以斜杠开头。
  std::string uri;
  // 响应时接收从请求状态交换出来的桶属性。
  std::map<std::string, buffer::list> attrs;
  // 引用调用方的统计输出区，响应阶段直接填充。
  RGWLibFS::BucketStats& bs;
  // 缓存桶创建时间，供执行返回后读取。
  real_time ctime;
  // 初始未匹配，完成阶段根据返回桶名是否为空更新。
  bool name_matched = false;

  // 将传入路径复制为请求 URI，统计输出仍由调用方持有。
  RGWStatBucketRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		       const std::string& _path,
		       RGWLibFS::BucketStats& _stats)
    : RGWLibRequest(_cct, std::move(_user)), bs(_stats) {
    // 目标为桶自身，无需拼接对象段。
    uri = "/" + _path;
    op = this;
  }

  // 从保留的桶属性中查找指定键，不存在时返回空指针。
  buffer::list* get_attr(const std::string& k) {
    auto iter = attrs.find(k);
    return (iter != attrs.end()) ? &(iter->second) : nullptr;
  }

  // 完成后从请求副本取得创建时间，无需再借用桶实例。
  real_time get_ctime() { return ctime; }

  // 通用权限读取沿用包含对象策略步骤的路径。
  bool only_bucket() override { return false; }

  // 将桶统计操作注册到当前库请求上。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 使用前端选定的驱动和状态查询桶统计。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 将预先保存的桶路径用于内部 GET。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    /* XXX derp derp derp */
    // 三种 URI 共用构造时复制的路径，查询参数留空。
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 桶统计不要求调用方额外指定列举参数。
  int get_params(optional_yield) override { return 0; }

  // 在通用完成逻辑运行前保留桶的关键信息。
  void complete() override {
    // get_state() will no longer be there after execute_req()
    // so save what we need from get_state()->bucket
    // 从仍有效的 SAL 桶取得创建时间。
    ctime = get_state()->bucket->get_creation_time();
    // 匹配标记只检查返回名非空，没有在此比较输入路径。
    name_matched = get_state()->bucket->get_name().length() > 0;

    // 继续通用完成流程，由响应函数填充输出结构。
    RGWOp::complete();
  }

  // 将桶统计和属性从短生命周期的请求状态转交出去。
  void send_response() override {
    // 分别保留原始大小和取整后的统计大小。
    bs.size = stats.size;
    bs.size_rounded = stats.size_rounded;
    // 从桶信息补入创建时间，并以对象数量填充条目数。
    bs.creation_time = get_state()->bucket->get_info().creation_time;
    bs.num_entries = stats.num_objects;
    // 交换属性表以便请求状态销毁后仍能按键读取。
    std::swap(attrs, get_state()->bucket_attrs);
  }

  // 供 stat_bucket 判断完成阶段是否拿到了非空桶名。
  bool matched() { return name_matched; }

}; /* RGWStatBucketRequest */

// 通过桶列表探测叶项，允许发现只有公共前缀而没有独立对象的目录。
class RGWStatLeafRequest : public RGWLibRequest,
			   public RGWListBucket /* RGWOp */
{
public:
  // 借用父目录句柄取得桶和上级路径。
  RGWFileHandle* rgw_fh;
  // 保存待查路径本身，与带父路径的查询前缀分开。
  std::string path;
  // 任意候选对象或公共前缀都能使此位置真。
  bool matched;
  // 只有精确命中目录前缀时才设为目录。
  bool is_dir;
  // 上层要求精确匹配时还会检查此位。
  bool exact_matched;

  // 初始没有候选项，先按给定路径准备一次列桶查询。
  RGWStatLeafRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		     RGWFileHandle* _rgw_fh, const std::string& _path)
    : RGWLibRequest(_cct, std::move(_user)), rgw_fh(_rgw_fh), path(_path),
      matched(false), is_dir(false), exact_matched(false) {
    // 最多请求 1000 个候选，并非只取第一条近似匹配。
    default_max = 1000; // logical max {"foo", "foo/"}
    op = this;
  }

  // 前缀探测按桶策略读取权限。
  bool only_bucket() override { return true; }

  // 绑定列桶操作，让响应阶段可以检查对象和公共前缀两组结果。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 用库前端提供的驱动初始化当前探测请求。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 目标 URI 指向桶，待查叶名保留在列举前缀里。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;

    /* XXX derp derp derp */
    // 只在路径中指定所属桶，避免将虚拟目录作为独立对象读取。
    std::string uri = "/" + rgw_fh->bucket_name() + "/";
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    // 先取相对父路径，非空时补上层级分隔符。
    prefix = rgw_fh->relative_object_name();
    if (prefix.length() > 0)
      prefix += "/";
    // 末段不加尾斜杠，允许同一次列举返回文件和目录候选。
    prefix += path;
    // 用斜杠分组，目录候选将从公共前缀表中取得。
    delimiter = '/';

    return 0;
  }

  // 将候选数量上限传入列桶操作。
  int get_params(optional_yield) override {
    max = default_max;
    return 0;
  }

  // 先查对象再查前缀，遇到精确对象匹配时不再尝试同名目录。
  void send_response() override {
    req_state* state = get_state();
    // try objects
    // 遍历当前页对象，即使前一项只匹配前缀也继续检查后续名字。
    for (const auto& iter : objs) {
      auto& name = iter.key.name;
      lsubdout(cct, rgw, 15) << "RGWStatLeafRequest "
			     << __func__ << " "
			     << "list uri=" << state->relative_uri << " "
			     << " prefix=" << prefix << " "
			     << " obj path=" << name << ""
			     << " target = " << path << ""
			     << dendl;
      /* XXX is there a missing match-dir case (trailing '/')? */
      // 出现候选即记录宽松匹配，不能据此断言文件存在。
      matched = true;
      // 这里直接比较返回键和传入的 path，不使用带父路径的 prefix。
      if (name == path) {
	exact_matched = true;
        return;
      }
    }
    // try prefixes
    // 未找到精确对象时，再遍历折叠出的目录前缀。
    for (auto& iter : common_prefixes) {
      auto& name = iter.first;
      lsubdout(cct, rgw, 15) << "RGWStatLeafRequest "
			     << __func__ << " "
			     << "list uri=" << state->relative_uri << " "
			     << " prefix=" << prefix << " "
			     << " pref path=" << name << " (not chomped)"
			     << " target = " << path << ""
			     << dendl;
      // 任一公共前缀也会触发宽松匹配。
      matched = true;
      /* match-dir case (trailing '/') */
      // 目录必须完整等于查询前缀再加斜杠，才同时标记精确匹配和目录类型。
      if (name == prefix + "/") {
	exact_matched = true;
        is_dir = true;
        return;
      }
    }
  }

  // 版本化结果复用同一组对象优先和目录匹配规则。
  virtual void send_versioned_response() {
    send_response();
  }
}; /* RGWStatLeafRequest */

/*
  put object
*/

// 连续写复用 PUT 的操作状态，由启动、续写和结束三个入口驱动同一请求。
class RGWWriteRequest : public RGWLibContinuedReq,
			public RGWPutObj /* RGWOp */
{
public:
  // 借用所属桶名，初始化时用它拼出目标路径。
  const std::string& bucket_name;
  // 借用首写传入的相对名，跨写调用保留的 URI 已复制到请求状态。
  const std::string& obj_name;
  // 反向访问持有本请求的文件句柄，以便结束时更新或恢复属性。
  RGWFileHandle* rgw_fh;
  // 启动阶段按最小写窗口构造此成员，RADOS 原子写入器另建自己的限流器。
  std::optional<rgw::BlockingAioThrottle> aio;
  // 请求独占 SAL 原子写入器，最后由它提交正文对应的元数据。
  std::unique_ptr<rgw::sal::Writer> processor;
  // 非持有指针指向处理链入口，启用压缩时先经过压缩器。
  rgw::sal::DataProcessor* filter;
  // 插件加载成功时才在写入器前放入压缩处理器。
  boost::optional<RGWPutObj_Compress> compressor;
  // 保留压缩插件，结束阶段还要取得压缩类型和解压所需信息。
  CompressorRef plugin;
  // 保存本轮接收的缓冲链，续写阶段将其移交处理链。
  buffer::list data;
  // 无状态首写登记的定时事件编号，后续成功写入用它延后关闭。
  uint64_t timer_id;
  // 按原始数据顺序累积摘要，结束时转成对象实体标签。
  MD5 hash;
  // 下一块预期的起始字节位置，在数据交给过滤器之前已推进。
  off_t real_ofs;
  // 正常续写仅在处理链成功接收后累计原始字节数。
  size_t bytes_written;
  // 一旦偏移不连续就保持错误标记，由续写入口拒绝本次事务。
  bool eio;
  // 启动时取得操作计数器，结束时记录字节数和耗时。
  rgw::op_counters::CountersContainer counters;

  // 让请求状态跨越多次写调用，初始偏移和已接收字节数均为零。
  RGWWriteRequest(rgw::sal::Driver* driver, const RGWProcessEnv& penv,
		  std::unique_ptr<rgw::sal::User> _user,
		  RGWFileHandle* _fh, const std::string& _bname,
		  const std::string& _oname)
    : RGWLibContinuedReq(driver->ctx(), penv, std::move(_user)),
      bucket_name(_bname), obj_name(_oname),
      rgw_fh(_fh), filter(nullptr), timer_id(0), real_ofs(0),
      bytes_written(0), eio(false) {

    // in ctr this is not a virtual call
    // invoking this classes's header_init()
    // 构造期间直接生成 PUT 路径，启动时库请求初始化还会再次调用该入口。
    (void) RGWWriteRequest::header_init();
    // 前端通过操作指针完成鉴权并驱动分阶段写入。
    op = this;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    // 摘要用于实体标签，显式允许这种用途下的 MD5。
    hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
  }

  // 写入前只加载桶策略，不预读旧对象的访问策略。
  bool only_bucket() override { return true; }

  // 将持续存在的请求状态交给通用 PUT 操作。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 启动阶段绑定处理器和驱动，后续数据块复用这份关联。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 描述一个最终长度尚未知的 PUT，实际大小在结束时按累计字节数填写。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "PUT";
    state->op = OP_PUT;

    /* XXX derp derp derp */
    // 将借用的桶名和相对键拼成独立路径，供请求状态保存。
    std::string uri = make_uri(bucket_name, obj_name);
    // 保持内部路径、原始请求 URI 和生效 URI 指向同一对象。
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 启动阶段为待写对象初始化访问策略。
  int get_params(optional_yield) override {
    req_state* state = get_state();
    /* we don't have (any) headers, so just create default ACLs */
    // 结束写入时会把这里创建的默认 ACL 编入对象属性。
    policy.create_default(state->owner.id, state->owner.display_name);
    return 0;
  }

  // 提供基类取数接口，文件续写的 exec_continue 直接消费 data。
  int get_data(buffer::list& _bl) override {
    /* XXX for now, use sharing semantics */
    // 在移走缓冲链前记下长度，避免从移空后的成员计算进度。
    uint32_t len = data.length();
    _bl = std::move(data);
    // 只在此取数路径累计交出的字节数。
    bytes_written += len;
    return len;
  }

  // 接管本块数据并核对连续性，实际处理和报错留给紧接着的 exec_continue。
  void put_data(off_t off, buffer::list& _bl) {
    // 调用方已裁掉可接受的重叠前缀，余下起点必须等于预期位置。
    if (off != real_ofs) {
      // 这里只记错，不会在偏移不符时提前返回或立即提交数据。
      eio = true;
    }
    // 接管调用方已复制的缓冲区，避免继续依赖原始写入指针。
    data = std::move(_bl);
    // 按收到的长度推进预期位置，即使已经标错也不能据此认定处理成功。
    real_ofs += data.length();
    // 单独保存本块实际起点，供过滤器按字节偏移消费。
    ofs = off; /* consumed in exec_continue() */
  }

  // 准备 SAL 原子写入器并按需接入压缩器，前端 start_request 未直接转交此函数返回码。
  int exec_start() override;
  // 拒绝乱序和配额错误，非空块更新摘要后交给处理链，成功尚不代表名字可列出。
  int exec_continue() override;
  // 冲刷处理链并复核配额，写入器 complete 返回非零时恢复进入结束阶段时的大小和两项时间。
  // RADOS 路径在写对象头后异步提交索引更新，返回时不保证列桶已读到新条目。
  int exec_finish() override;

  // 写调用和关闭调用直接接收阶段结果，不另发送响应正文。
  void send_response() override {}

  // 启动时还不知道完整长度，实际配额检查在续写和结束阶段执行。
  int verify_params() override {
    return 0;
  }
}; /* RGWWriteRequest */

/*
  copy object
*/
// 重命名的第一步按新名字复制对象，删除旧键由上层在复制成功后另行执行。
class RGWCopyObjRequest : public RGWLibRequest,
			  public RGWCopyObj /* RGWOp */
{
public:
  // 借用源目录以还原源桶和原键。
  RGWFileHandle* src_parent;
  // 目标目录决定新桶、目标路径和新的句柄身份。
  RGWFileHandle* dst_parent;
  // 源基名不含上级路径。
  const std::string& src_name;
  // 新基名同时用于拼接目标对象键和计算句柄键。
  const std::string& dst_name;
  // 保存展开后的源路径，权限校验前据此创建源对象。
  std::string src_obj_name;
  // 保存目标桶内完整路径，供名称校验和对象定位。
  std::string dst_obj_name;

  // 保存两侧目录与基名，交由复制操作处理正文和属性。
  RGWCopyObjRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		    RGWFileHandle* _src_parent, RGWFileHandle* _dst_parent,
		    const std::string& _src_name, const std::string& _dst_name)
    : RGWLibRequest(_cct, std::move(_user)), src_parent(_src_parent),
      dst_parent(_dst_parent), src_name(_src_name), dst_name(_dst_name) {
    /* all requests have this */
    // 前端将本请求作为 RGWCopyObj 执行。
    op = this;

    /* allow this request to replace selected attrs */
    // 合并属性以覆盖目标句柄键，同时沿用未替换的源属性。
    attrs_mod = rgw::sal::ATTRSMOD_MERGE;
  }

  // 通用策略读取只走桶级路径，复制操作另需准备源对象。
  bool only_bucket() override { return true; }

  // 初始化通用复制操作，后续校验可访问同一请求状态。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 将库驱动与复制处理器关联起来。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED

    return 0;
  }

  // 在请求状态中分别建立复制来源和 PUT 目标。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "PUT"; // XXX check
    state->op = OP_PUT;

    // 两侧桶名分别取自父目录，目标使用常规 bucket_name 字段。
    state->src_bucket_name = src_parent->bucket_name();
    state->bucket_name = dst_parent->bucket_name();

    // 两侧都按文件拼接相对键，不追加目录标记斜杠。
    src_obj_name = src_parent->format_child_name(src_name, false /* is_dir */);
    dst_obj_name = dst_parent->format_child_name(dst_name, false);

    // 在构建目标对象前检查新键，不合法时直接返回校验错误。
    int rc = valid_s3_object_name(dst_obj_name);
    if (rc != 0)
      return rc;

    // 将新键设为本次操作的主目标。
    state->object_key = dst_obj_name;
    // 向驱动取得目标对象抽象，此时尚未复制正文。
    state->object = RGWHandler::driver->get_object(state->object_key);

    /* XXX and fixup key attr (could optimize w/string ref and
     * dest_obj_name) */
    buffer::list ux_key;
    // 目标父路径或名字变化都会影响新句柄键的计算。
    fh_key fhk = dst_parent->make_fhk(dst_name);
    // 用与正常创建相同的格式编码目标身份。
    rgw::encode(fhk, ux_key);
    // 把新键加入待合并属性，避免目标沿用源路径的 UNIX_KEY1。
    emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));

#if 0 /* XXX needed? */
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */
#endif

    return 0;
  }

  // 在复制权限检查前准备目标策略和源对象句柄。
  int get_params(optional_yield) override {
    req_state* s = get_state();
    /* we don't have (any) headers, so just create default ACLs */
    // 未提供 ACL 头时以请求所有者生成目标默认策略。
    dest_policy.create_default(s->owner.id, s->owner.display_name);
    /* src_object required before RGWCopyObj::verify_permissions() */
    // 把已展开的源路径写入单独的源键字段。
    s->src_object_key = src_obj_name;
    // 此处通过请求当前的 bucket 获取源对象，供复制权限校验使用。
    s->src_object = s->bucket->get_object(s->src_object_key);
    return 0;
  }

  // 复制结束由重命名调用方检查返回码。
  void send_response() override {}
  // 复制中途不向文件接口发送进度响应。
  void send_partial_response(off_t ofs) override {}

}; /* RGWCopyObjRequest */

// 读取对象扩展属性，供按名取值和枚举属性名共用。
class RGWGetAttrsRequest : public RGWLibRequest,
			   public RGWGetAttrs /* RGWOp */
{
public:
  // 借用所属桶名定位属性所在的命名空间。
  const std::string& bucket_name;
  // 桶内目录使用带尾斜杠的标记对象键。
  const std::string& obj_name;

  // 将用户交给库请求，保留本次读取所需的桶和对象名称。
  RGWGetAttrsRequest(CephContext* _cct,
		     std::unique_ptr<rgw::sal::User> _user,
		     const std::string& _bname, const std::string& _oname)
    : RGWLibRequest(_cct, std::move(_user)), RGWGetAttrs(),
      bucket_name(_bname), obj_name(_oname) {
    // 使用属性读取操作，避免通过正文 GET 取值。
    op = this;
  }

  // 返回请求持有的属性映射，调用方可区分未给值与空缓冲链。
  const flat_map<std::string, std::optional<buffer::list>>& get_attrs() {
    return attrs;
  }

  // 除桶策略外还需读取对象策略。
  virtual bool only_bucket() { return false; }

  // 将属性读取操作绑定到当前库请求。
  virtual int op_init() {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 使用同一驱动和状态把查询结果保留在本操作中。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 用内部 GET 描述属性查询的目标。
  virtual int header_init() {

    req_state* s = get_state();
    s->info.method = "GET";
    s->op = OP_GET;

    // 拼接桶名与对象键，不把要查询的属性名混入对象路径。
    std::string uri = make_uri(bucket_name, obj_name);
    s->relative_uri = uri;
    s->info.request_uri = uri;
    s->info.effective_uri = uri;
    s->info.request_params = "";
    s->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 不从 URI 追加属性查询参数。
  virtual int get_params() {
    return 0;
  }

  // 调用方直接消费属性映射，无需序列化响应。
  virtual void send_response() {}

}; /* RGWGetAttrsRequest */

// 把 Unix 快照或上层扩展属性交给对象属性写入操作。
class RGWSetAttrsRequest : public RGWLibRequest,
			   public RGWSetAttrs /* RGWOp */
{
public:
  // 指定属性更新所针对的桶。
  const std::string& bucket_name;
  // 借用调用方已区分文件和目录标记的对象名。
  const std::string& obj_name;

  // 先确定写入目标，具体属性由调用者在执行前放入请求。
  RGWSetAttrsRequest(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
		     const std::string& _bname, const std::string& _oname)
    : RGWLibRequest(_cct, std::move(_user)), bucket_name(_bname), obj_name(_oname) {
    // 通过属性操作分派，更新不要求调用方再次提供正文。
    op = this;
  }

  // 只读访问本请求中准备写入的属性集合。
  const std::map<std::string, buffer::list>& get_attrs() {
    return attrs;
  }

  // 对已有对象更新属性时还需读取对象策略。
  bool only_bucket() override { return false; }

  // 初始化属性写入操作与库状态之间的关联。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 将调用方准备的属性交由当前驱动对应的操作处理。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 以 PUT 标记本次属性修改。
  int header_init() override {

    req_state* state = get_state();
    state->info.method = "PUT";
    state->op = OP_PUT;

    /* XXX derp derp derp */
    // 按桶和对象名构造资源地址，属性内容单独保存在映射中。
    std::string uri = make_uri(bucket_name, obj_name);
    state->relative_uri = uri;
    state->info.request_uri = uri; // XXX
    state->info.effective_uri = uri;
    state->info.request_params = "";
    state->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 属性已在请求内准备好，无需从外部请求头取值。
  int get_params(optional_yield) override {
    return 0;
  }

  // 调用方通过执行结果判断属性更新是否成功。
  void send_response() override {}

}; /* RGWSetAttrsRequest */

// 通过专用操作删除指定属性，不删除承载这些属性的对象。
class RGWRMAttrsRequest : public RGWLibRequest,
			  public RGWRMAttrs /* RGWOp */
{
public:
  // 借用目标对象所在的桶名。
  const std::string& bucket_name;
  // 目标相对键与读写扩展属性时的定位规则一致。
  const std::string& obj_name;

  // 接管用户副本并保留属性删除目标。
  RGWRMAttrsRequest(CephContext* _cct,
		     std::unique_ptr<rgw::sal::User> _user,
		     const std::string& _bname, const std::string& _oname)
    : RGWLibRequest(_cct, std::move(_user)), RGWRMAttrs(),
      bucket_name(_bname), obj_name(_oname) {
    // 将操作指针指向移除属性的实现，避免分派为对象删除。
    op = this;
  }

  // 供调用方查看当前请求持有的 SAL 属性集合。
  const rgw::sal::Attrs& get_attrs() {
    return attrs;
  }

  // 属性删除按对象级策略读取路径准备权限。
  virtual bool only_bucket() { return false; }

  // 将属性移除请求绑定到当前处理器。
  virtual int op_init() {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 通用操作从同一请求状态定位要修改的对象。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 构造属性删除请求，方法字符串与内部操作码分别赋值。
  virtual int header_init() {

    req_state* s = get_state();
    // 方法写作 DELETE，内部操作码仍设为 OP_PUT。
    s->info.method = "DELETE";
    s->op = OP_PUT;

    // URI 只定位对象，待移除的属性键另由操作保存。
    std::string uri = make_uri(bucket_name, obj_name);
    s->relative_uri = uri;
    s->info.request_uri = uri;
    s->info.effective_uri = uri;
    s->info.request_params = "";
    s->info.domain = ""; /* XXX ? */

    return 0;
  }

  // 不通过额外查询参数选择删除对象或删除属性。
  virtual int get_params() {
    return 0;
  }

  // 属性移除结果经操作返回码交回，不产生正文。
  virtual void send_response() {}

}; /* RGWRMAttrsRequest */

/*
 * Send request to get the rados cluster stats
 */
// 为文件系统 statfs 接口取得整个集群的容量和对象数。
class RGWGetClusterStatReq : public RGWLibRequest,
        public RGWGetClusterStat {
public:
  // 借用调用方提供的统计结构，供请求结束后换算文件系统块数。
  struct rados_cluster_stat_t& stats_req;
  // 接收查询用户和统计输出区，登记集群统计操作。
  RGWGetClusterStatReq(CephContext* _cct, std::unique_ptr<rgw::sal::User> _user,
                       rados_cluster_stat_t& _stats):
  RGWLibRequest(_cct, std::move(_user)), stats_req(_stats){
    op = this;
  }

  // 将集群统计请求接入库前端执行流程。
  int op_init() override {
    // assign driver, s, and dialect_handler
    // framework promises to call op_init after parent init
    // 初始化时沿用库驱动，统计范围不由目录句柄限定。
    RGWOp::init(RGWHandler::driver, get_state(), this);
    op = this; // assign self as op: REQUIRED
    return 0;
  }

  // 只设置读取方法，不为集群统计指定桶内路径。
  int header_init() override {
    req_state* state = get_state();
    state->info.method = "GET";
    state->op = OP_GET;
    return 0;
  }

  // 容量查询无需对象范围或分页参数。
  int get_params(optional_yield) override { return 0; }
  // 该请求不声明仅加载桶级策略。
  bool only_bucket() override { return false; }
  // 将内部统计复制给 statfs 调用方，块大小换算留在外层。
  void send_response() override {
    // 总量、可用量和已用量均保留 KiB 单位。
    stats_req.kb = stats_op.kb;
    stats_req.kb_avail = stats_op.kb_avail;
    stats_req.kb_used = stats_op.kb_used;
    // 对象总数单独传回，供上层填写文件数量。
    stats_req.num_objects = stats_op.num_objects;
  }
}; /* RGWGetClusterStatReq */


} /* namespace rgw */
