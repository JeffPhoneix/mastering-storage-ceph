// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "include/compat.h"
#include "include/rados/rgw_file.h"

#include <sys/types.h>
#include <sys/stat.h>

#include "rgw_lib.h"
#include "rgw_resolve.h"
#include "rgw_op.h"
#include "rgw_rest.h"
#include "rgw_acl.h"
#include "rgw_acl_s3.h"
#include "rgw_frontend.h"
#include "rgw_request.h"
#include "rgw_process.h"
#include "rgw_rest_user.h"
#include "rgw_rest_s3.h"
#include "rgw_os_lib.h"
#include "rgw_auth_s3.h"
#include "driver/rados/rgw_user.h"
#include "rgw_bucket.h"
#include "rgw_zone.h"
#include "rgw_file_int.h"
#include "rgw_lib_frontend.h"
#include "rgw_perf_counters.h"
#include "common/errno.h"

#include "services/svc_zone.h"

#include <atomic>

#define dout_subsys ceph_subsys_rgw

using namespace std;
using namespace rgw;

namespace rgw {

  // 根句柄用单个斜杠表示挂载树的起点。
  const string RGWFileHandle::root_name = "/";

  // 并发创建挂载实例时用原子递增分配实例号。
  std::atomic<uint32_t> RGWLibFS::fs_inst_counter;

  // 无状态写入按秒设置延迟收尾时间。
  uint32_t RGWLibFS::write_completion_interval_s = 10;

  // 各挂载共用单调时钟定时器，构造时暂不启动。
  ceph::timer<ceph::mono_clock> RGWLibFS::write_timer{
    ceph::construct_suspended};

  // 将严格的 S3 桶名校验结果映射为文件系统错误。
  inline int valid_fs_bucket_name(const string& name) {
    int rc = valid_s3_bucket_name(name, false /* relaxed */);
    // 只有校验失败才按字节数细分错误，未超过阈值也可能不合法。
    if (rc != 0) {
      // 超过 255 字节单独报告名称过长。
      if (name.size() > 255)
        return -ENAMETOOLONG;
      return -EINVAL;
    }
    return 0;
  }

  // 按传入的对象名校验，调用方决定是否已拼入父路径。
  inline int valid_fs_object_name(const string& name) {
    int rc = valid_s3_object_name(name);
    // 先看 S3 校验结果，再区分超长与其他非法名称。
    if (rc != 0) {
      // 这里的 1024 按字节计算，多字节字符会占用多个位置。
      if (name.size() > 1024)
        return -ENAMETOOLONG;
      return -EINVAL;
    }
    return 0;
  }

  // 为允许直接读取的内部属性名提供哈希函数。
  class XattrHash
  {
  public:
    // 按显式长度散列键内容，调用方无需附带字符串结束符。
    std::size_t operator()(const rgw_xattrstr& att) const noexcept {
      return XXH64(att.val, att.len, 5882300);
    }
  };

  // 为属性白名单提供名称相等判定。
  class XattrEqual
  {
  public:
    // 先排除长度不同的键，再在给定长度内比较名称。
    bool operator()(const rgw_xattrstr& lhs, const rgw_xattrstr& rhs) const {
      return ((lhs.len == rhs.len) &&
	      (strncmp(lhs.val, rhs.val, lhs.len) == 0));
    }
  };

  /* well-known attributes */
  // 白名单仅含原始 ETag 键，长度扣除常量末尾的空字符。
  static const std::unordered_set<
    rgw_xattrstr, XattrHash, XattrEqual> rgw_exposed_attrs = {
    rgw_xattrstr{const_cast<char*>(RGW_ATTR_ETAG), sizeof(RGW_ATTR_ETAG)-1}
  };

  // 命中白名单的键可绕过普通文件扩展属性的前缀映射。
  static inline bool is_exposed_attr(const rgw_xattrstr& k) {
    return (rgw_exposed_attrs.find(k) != rgw_exposed_attrs.end());
  }

  // 查询根目录下的桶，同时填充统计信息和本地句柄属性。
  LookupFHResult RGWLibFS::stat_bucket(RGWFileHandle* parent, const char *path,
				       RGWLibFS::BucketStats& bs,
				       uint32_t flags)
  {
    // 默认返回空句柄，查询失败时不把请求错误写进结果的标志位。
    LookupFHResult fhr{nullptr, 0};
    std::string bucket_name{path};
    // 用当前用户的副本发起查询，统计结果通过引用交回调用方。
    RGWStatBucketRequest req(cct, user->clone(), bucket_name, bs);

    // 除前端和操作成功外，还要求请求保存的桶名非空，matched 没有逐字比较路径。
    int rc = g_rgwlib->get_fe()->execute_req(&req);
    if ((rc == 0) &&
	(req.get_ret() == 0) &&
	(req.matched())) {
      // 只在确认桶存在后取得桶句柄，沿用删除路径已持锁的约定。
      fhr = lookup_fh(parent, path,
		      (flags & RGWFileHandle::FLAG_LOCKED)|
		      RGWFileHandle::FLAG_CREATE|
		      RGWFileHandle::FLAG_BUCKET);
      // 取得句柄引用后才能将请求返回的时间和属性写入缓存。
      if (get<0>(fhr)) {
	RGWFileHandle* rgw_fh = get<0>(fhr);
	// 调用者已持有句柄锁时避免重复加锁。
	if (! (flags & RGWFileHandle::FLAG_LOCKED)) {
	  rgw_fh->mtx.lock();
	}
	// 先用桶创建时间初始化三个时间字段，供缺少持久属性时使用。
	rgw_fh->set_times(req.get_ctime());
	/* restore attributes */
	// 键和状态分别存储，必须成对取回才能恢复文件系统属性。
	auto ux_key = req.get_attr(RGW_ATTR_UNIX_KEY1);
	auto ux_attrs = req.get_attr(RGW_ATTR_UNIX1);
	// 解码结果不改变本次查找的成功状态。
	if (ux_key && ux_attrs) {
	  [[maybe_unused]] DecodeAttrsResult dar = rgw_fh->decode_attrs(ux_key, ux_attrs);
	}
	// 只释放本函数取得的锁，删除流程仍需在锁内继续。
	if (! (flags & RGWFileHandle::FLAG_LOCKED)) {
	  rgw_fh->mtx.unlock();
	}
      }
    }
    return fhr;
  }

  // 依据调用方给出的类型和属性合成句柄，不向存储端确认对象存在。
  LookupFHResult RGWLibFS::fake_leaf(RGWFileHandle* parent,
				     const char *path,
				     enum rgw_fh_type type,
				     struct stat *st, uint32_t st_mask,
				     uint32_t flags)
  {
    /* synthesize a minimal handle from parent, path, type, and st */
    using std::get;

    // 允许为尚未缓存的名字构造本地句柄。
    flags |= RGWFileHandle::FLAG_CREATE;

    // 只有目录提示会额外指定目录类型，其余沿用默认构造路径。
    switch (type) {
    case RGW_FS_TYPE_DIRECTORY:
      flags |= RGWFileHandle::FLAG_DIRECTORY;
      break;
    default:
      /* file */
      break;
    };

    // 可能复用已有句柄，因此后续属性更新也要与其他使用者互斥。
    LookupFHResult fhr = lookup_fh(parent, path, flags);
    if (get<0>(fhr)) {
      RGWFileHandle* rgw_fh = get<0>(fhr);
      // 未提供属性结构时保留句柄原有状态。
      if (st) {	
	// 在同一把句柄锁内应用本次明确给出的字段。
	lock_guard guard(rgw_fh->mtx);
	// 仅在大小有效时采用调用方给出的字节数。
	if (st_mask & RGW_SETATTR_SIZE) {
	  rgw_fh->set_size(st->st_size);
	}
	// 修改时间提示会通过 set_times 同时初始化访问和状态变更时间。
	if (st_mask & RGW_SETATTR_MTIME) {
	  rgw_fh->set_times(st->st_mtim);
	}
      } /* st */
    } /* rgw_fh */
    return fhr;
  } /* RGWLibFS::fake_leaf */

  // 依次探测普通对象、目录标记和列表前缀来识别路径末项。
  LookupFHResult RGWLibFS::stat_leaf(RGWFileHandle* parent,
				     const char *path,
				     enum rgw_fh_type type,
				     uint32_t flags)
  {
    /* find either-of <object_name>, <object_name/>, only one of
     * which should exist;  atomicity? */
    using std::get;

    LookupFHResult fhr{nullptr, 0};

    /* XXX the need for two round-trip operations to identify file or
     * directory leaf objects is unnecessary--the current proposed
     * mechanism to avoid this is to store leaf object names with an
     * object locator w/o trailing slash */

    // 首次探测使用桶内完整子路径，暂不追加目录斜杠。
    std::string obj_path = parent->format_child_name(path, false);

    // 各轮是独立请求，先命中的对象形态优先，期间存储内容可能变化。
    for (auto ix : { 0, 1, 2 }) {
      switch (ix) {
      case 0:
      {
	/* type hint */
	// 已知是目录时略过无斜杠的对象查询。
	if (type == RGW_FS_TYPE_DIRECTORY)
	  continue;

	// 先按精确对象键取元数据，避免仅凭同前缀的其他键认定文件存在。
	RGWStatObjRequest req(cct, user->clone(),
			      parent->bucket_name(), obj_path,
			      RGWStatObjRequest::FLAG_NONE);
	// 前端或对象操作失败都会继续尝试后续形态。
	int rc = g_rgwlib->get_fe()->execute_req(&req);
	if ((rc == 0) &&
	    (req.get_ret() == 0)) {
	  // 此处创建的是缓存句柄，存储端对象已由查询确认。
	  fhr = lookup_fh(parent, path, RGWFileHandle::FLAG_CREATE);
	  if (get<0>(fhr)) {
	    RGWFileHandle* rgw_fh = get<0>(fhr);
	    // 持锁更新同一份文件状态，避免读者看到大小和时间分批变化。
	    lock_guard guard(rgw_fh->mtx);
	    // 以对象字节数和修改时间作为基础属性。
	    rgw_fh->set_size(req.get_size());
	    rgw_fh->set_times(req.get_mtime());
	    /* restore attributes */
	    auto ux_key = req.get_attr(RGW_ATTR_UNIX_KEY1);
	    auto ux_attrs = req.get_attr(RGW_ATTR_UNIX1);
            // 此处直接解引用 ETag 和 ACL，依赖请求提供这两个属性。
            rgw_fh->set_etag(*(req.get_attr(RGW_ATTR_ETAG)));
            rgw_fh->set_acls(*(req.get_attr(RGW_ATTR_ACL)));
            // 仅在两段 Unix 属性齐全时用持久化状态补充基础属性。
            if (ux_key && ux_attrs) {
              /* restores unix attrs */
              [[maybe_unused]] DecodeAttrsResult dar = rgw_fh->decode_attrs(ux_key, ux_attrs);
            }
	  }
	  // 即使未取得句柄，精确对象查询成功后也不再尝试目录形态。
	  goto done;
	}
      }
      break;
      case 1:
      {
	/* try dir form */
	/* type hint */
	// 文件提示仅跳过目录标记探测，仍可进入最后的列表查询。
	if (type == RGW_FS_TYPE_FILE)
	  continue;

	// 追加斜杠后查询显式目录标记对象。
	obj_path += "/";
	RGWStatObjRequest req(cct, user->clone(),
			      parent->bucket_name(), obj_path,
			      RGWStatObjRequest::FLAG_NONE);
	// 只有请求和操作都成功才能从标记对象恢复目录状态。
	int rc = g_rgwlib->get_fe()->execute_req(&req);
	if ((rc == 0) &&
	    (req.get_ret() == 0)) {
	  // 句柄按原始子名缓存，末尾斜杠只用于存储端查询。
	  fhr = lookup_fh(parent, path, RGWFileHandle::FLAG_DIRECTORY);
	  if (get<0>(fhr)) {
	    RGWFileHandle* rgw_fh = get<0>(fhr);
	    // 持有目录句柄锁后用标记对象的长度和时间初始化状态。
	    lock_guard guard(rgw_fh->mtx);
	    rgw_fh->set_size(req.get_size());
	    rgw_fh->set_times(req.get_mtime());
	    /* restore attributes */
	    auto ux_key = req.get_attr(RGW_ATTR_UNIX_KEY1);
	    auto ux_attrs = req.get_attr(RGW_ATTR_UNIX1);
            // 缓存标记对象的校验标签和访问控制属性，供后续属性更新使用。
            rgw_fh->set_etag(*(req.get_attr(RGW_ATTR_ETAG)));
            rgw_fh->set_acls(*(req.get_attr(RGW_ATTR_ACL)));
            // 键和状态都存在时才尝试恢复目录的 Unix 属性。
            if (ux_key && ux_attrs) {
              /* restores unix attrs */
              [[maybe_unused]] DecodeAttrsResult dar =
                rgw_fh->decode_attrs(ux_key, ux_attrs);
            } /* ux_key && ux_attrs */
	  }
	  // 已找到显式目录标记，无需再列举同前缀对象。
	  goto done;
	}
      }
      break;
      case 2:
      {
	// 前两轮没有命中时，从父目录和原始子名重新构造列表前缀。
	std::string object_name{path};
	RGWStatLeafRequest req(cct, user->clone(),
			       parent, object_name);
	// 列表失败会保留空结果，不再向调用方单独传递错误码。
	int rc = g_rgwlib->get_fe()->execute_req(&req);
	if ((rc == 0) &&
	    (req.get_ret() == 0)) {
	  // 列表中有对象或公共前缀即可置位 matched。
	  if (req.matched) {
	    /* we need rgw object's key name equal to file name, if
	     * not return NULL */
	    // 要求精确匹配时排除仅以目标名开头的其他对象。
	    if ((flags & RGWFileHandle::FLAG_EXACT_MATCH) &&
		!req.exact_matched) {
	      lsubdout(get_context(), rgw, 15)
	        << __func__
		<< ": stat leaf not exact match file name = "
		<< path << dendl;
	      goto done;
	    }
	    // 按列表识别的类型建立句柄，隐式目录可以没有对应标记对象。
	    fhr = lookup_fh(parent, path,
			    RGWFileHandle::FLAG_CREATE|
			    ((req.is_dir) ?
			      RGWFileHandle::FLAG_DIRECTORY :
			      RGWFileHandle::FLAG_NONE));
	    /* XXX we don't have an object--in general, there need not
	     * be one (just a path segment in some other object).  In
	     * actual leaf an object exists, but we'd need another round
	     * trip to get attrs */
	    if (get<0>(fhr)) {
	      /* for now use the parent object's mtime */
	      RGWFileHandle* rgw_fh = get<0>(fhr);
	      // 缺少独立对象属性时在子句柄锁内借用父目录的修改时间。
	      lock_guard guard(rgw_fh->mtx);
	      rgw_fh->set_mtime(parent->get_mtime());
	    }
	  }
	}
      }
      break;
      default:
	/* not reached */
	break;
      }
    }
  done:
    return fhr;
  } /* RGWLibFS::stat_leaf */

  // 从普通文件的指定字节偏移读取，成功后才回填实际长度。
  int RGWLibFS::read(RGWFileHandle* rgw_fh, uint64_t offset, size_t length,
		     size_t* bytes_read, void* buffer, uint32_t flags)
  {
    // 目录和符号链接不走普通文件读取入口。
    if (! rgw_fh->is_file())
      return -EINVAL;

    // 已从命名空间删除的句柄不能再用旧键发起读请求。
    if (rgw_fh->deleted())
      return -ESTALE;

    // 请求直接使用调用方缓冲区，长度是本次可读的字节上限。
    RGWReadRequest req(get_context(), user->clone(), rgw_fh, offset, length, buffer);

    // 保留前端错误，前端成功后再取对象操作的返回值。
    int rc = g_rgwlib->get_fe()->execute_req(&req);
    if ((rc == 0) &&
        ((rc = req.get_ret()) == 0)) {
      // 持锁更新缓存访问时间，短读按请求实际传回的字节数报告。
      lock_guard guard(rgw_fh->mtx);
      rgw_fh->set_atime(real_clock::to_timespec(real_clock::now()));
      *bytes_read = req.nread;
    }

    return rc;
  }

  // 读取链接对象保存的目标路径，不跟随目标再读文件。
  int RGWLibFS::readlink(RGWFileHandle* rgw_fh, uint64_t offset, size_t length,
                     size_t* bytes_read, void* buffer, uint32_t flags)
  {
    // 只有链接类型才允许按路径内容读取。
    if (! rgw_fh->is_link())
      return -EINVAL;

    // 链接已删除时返回过期句柄错误。
    if (rgw_fh->deleted())
      return -ESTALE;

    // 与普通读取共用范围请求，偏移和长度作用于链接正文。
    RGWReadRequest req(get_context(), user->clone(), rgw_fh, offset, length, buffer);

    // 两层状态均成功才更新访问时间和输出长度。
    int rc = g_rgwlib->get_fe()->execute_req(&req);
    if ((rc == 0) &&
        ((rc = req.get_ret()) == 0)) {
      // 访问时间与其他句柄属性更新共用互斥锁。
      lock_guard guard(rgw_fh->mtx);
      rgw_fh->set_atime(real_clock::to_timespec(real_clock::now()));
      *bytes_read = req.nread;
    }

    return rc;
  }

  // 删除桶或桶内条目，并让已消失的名字退出本地句柄缓存。
  int RGWLibFS::unlink(RGWFileHandle* rgw_fh, const char* name, uint32_t flags)
  {
    int rc = 0;
    BucketStats bs;
    RGWFileHandle* parent = nullptr;
    RGWFileHandle* bkt_fh = nullptr;

    // 重命名第二步直接移交已锁定的源句柄及其引用。
    if (unlikely(flags & RGWFileHandle::FLAG_UNLINK_THIS)) {
      /* LOCKED */
      parent = rgw_fh->get_parent();
    } else {
      /* atomicity */
      // 常规入口传入父目录，按子名取得引用并要求返回时持有子句柄锁。
      parent = rgw_fh;
      LookupFHResult fhr = lookup_fh(parent, name, RGWFileHandle::FLAG_LOCK);
      rgw_fh = get<0>(fhr);
      /* LOCKED */
    }

    // 根下的名字对应桶，需要先检查桶统计再发删除请求。
    if (parent->is_root()) {
      /* a bucket may have an object storing Unix attributes, check
       * for and delete it */
      LookupFHResult fhr;
      // 已持有目标锁时告知查询路径跳过重复加锁。
      fhr = stat_bucket(parent, name, bs, (rgw_fh) ?
			RGWFileHandle::FLAG_LOCKED :
			RGWFileHandle::FLAG_NONE);
      bkt_fh = get<0>(fhr);
      // 未取得桶句柄直接报不存在，此分支依赖此前没有持锁引用的假设。
      if (unlikely(! bkt_fh)) {
	/* implies !rgw_fh, so also !LOCKED */
	return -ENOENT;
      }
      assert(rgw_fh);

      // 预留一个可能存放属性的对象，超过一个条目就拒绝删桶。
      if (bs.num_entries > 1) {
	// 先归还统计查询额外取得的引用，再释放原目标锁和引用。
	unref(bkt_fh); /* return stat_bucket ref */
	if (likely(!! rgw_fh)) { /* return lock and ref from
				  * lookup_fh (or caller in the
				  * special case of
				  * RGWFileHandle::FLAG_UNLINK_THIS) */
	  rgw_fh->mtx.unlock();
	  unref(rgw_fh);
	}
	return -ENOTEMPTY;
      } else {
	/* delete object w/key "<bucket>/" (uxattrs), if any */
	// 对条目数至多为一的桶先尝试移除键为斜杠的属性对象。
	string oname{"/"};
	RGWDeleteObjRequest req(cct, user->clone(), bkt_fh->bucket_name(), oname);
	// 这一步的错误会被后续删桶请求覆盖。
	rc = g_rgwlib->get_fe()->execute_req(&req);
	/* don't care if ENOENT */
	unref(bkt_fh);
      }

      string bname{name};
      // 桶是否真正可删除由删桶操作最终判定。
      RGWDeleteBucketRequest req(cct, user->clone(), bname);
      rc = g_rgwlib->get_fe()->execute_req(&req);
      // 请求分派成功后再采用删除操作本身的状态。
      if (! rc) {
	rc = req.get_ret();
      }
    } else {
      /*
       * leaf object
       */
      // 未取得子句柄时通过完整查找确定对象键是否需要斜杠。
      if (! rgw_fh) {
	/* XXX for now, perform a hard lookup to deduce the type of
	 * object to be deleted ("foo" vs. "foo/")--also, ensures
	 * atomicity at this endpoint */
	struct rgw_file_handle *fh;
	rc = rgw_lookup(get_fs(), parent->get_fh(), name, &fh,
			nullptr /* st */, 0 /* mask */,
			RGW_LOOKUP_FLAG_NONE);
	// 查找失败时没有待释放的子句柄引用。
	if (!! rc)
	  return rc;

	/* rgw_fh ref+ */
	rgw_fh = get_rgwfh(fh);
	// 从查找取得的引用尚未加锁，先锁住目标再检查目录状态。
	rgw_fh->mtx.lock(); /* LOCKED */
      }

      // 删除请求分别传桶名和桶内路径。
      std::string oname = rgw_fh->relative_object_name();
      if (rgw_fh->is_dir()) {
	/* for the duration of our cache timer, trust positive
	 * child cache */
	// 按前缀列举发现子项时拒绝删除，检查失败也会得到假值。
	if (rgw_fh->has_children()) {
	  rgw_fh->mtx.unlock();
	  unref(rgw_fh);
	  return(-ENOTEMPTY);
	}
	// 目录删除只针对带斜杠的标记键。
	oname += "/";
      }
      // 向父目录所属桶提交单个对象删除请求。
      RGWDeleteObjRequest req(cct, user->clone(), parent->bucket_name(), oname);
      rc = g_rgwlib->get_fe()->execute_req(&req);
      // 分派成功时仍可能收到对象层错误。
      if (! rc) {
	rc = req.get_ret();
      }
    }

    /* ENOENT when raced with other s3 gateway */
    // 删除成功或其他网关已先行删除时，都要使本地旧句柄失效。
    if (! rc || rc == -ENOENT) {
      // coverity[var_deref_op:SUPPRESS]
      rgw_fh->flags |= RGWFileHandle::FLAG_DELETED;
      // 在缓存自身的锁保护下移除映射，持有旧引用的使用者仍能检查删除标记。
      fh_cache.remove(rgw_fh->fh.fh_hk.object, rgw_fh,
		      RGWFileHandle::FHCache::FLAG_LOCK);
    }

    // 只有本次删除成功才推进父目录修改时间和状态变更时间。
    if (! rc) {
      real_time t = real_clock::now();
      parent->set_mtime(real_clock::to_timespec(t));
      parent->set_ctime(real_clock::to_timespec(t));
    }

    // 先解锁再归还引用，避免引用释放后继续访问句柄。
    rgw_fh->mtx.unlock();
    unref(rgw_fh);

    return rc;
  } /* RGWLibFS::unlink */

  // 通过复制再删除实现文件改名，两次存储操作之间可能同时存在两个名字。
  int RGWLibFS::rename(RGWFileHandle* src_fh, RGWFileHandle* dst_fh,
		       const char *_src_name, const char *_dst_name)

  {
    /* XXX initial implementation: try-copy, and delete if copy
     * succeeds */
    int rc = -EINVAL;
    real_time t;

    std::string src_name{_src_name};
    std::string dst_name{_dst_name};

    /* atomicity */
    // 锁住源子句柄并取得引用，后续由本函数或删除路径负责释放。
    LookupFHResult fhr = lookup_fh(src_fh, _src_name, RGWFileHandle::FLAG_LOCK);
    RGWFileHandle* rgw_fh = get<0>(fhr);

    /* should not happen */
    // 没有源句柄时直接返回初始错误，无锁可退。
    if (! rgw_fh) {
      ldout(get_context(), 0) << __func__
		       << " BUG no such src renaming path="
		       << src_name
		       << dendl;
      goto out;
    }

    /* forbid renaming of directories (unreasonable at scale) */
    // 目录改名需要迁移整个前缀下的对象，这里拒绝执行。
    if (rgw_fh->is_dir()) {
      ldout(get_context(), 12) << __func__
			<< " rejecting attempt to rename directory path="
			<< rgw_fh->full_object_name()
			<< dendl;
      rc = -EPERM;
      goto unlock;
    }

    /* forbid renaming open files (violates intent, for now) */
    // 打开的源文件可能仍有尚未收尾的写请求。
    if (rgw_fh->is_open()) {
      ldout(get_context(), 12) << __func__
			<< " rejecting attempt to rename open file path="
			<< rgw_fh->full_object_name()
			<< dendl;
      rc = -EPERM;
      goto unlock;
    }

    t = real_clock::now();

    // 第一轮复制成功才能进入第二轮删除，删除失败不会撤销目标副本。
    for (int ix : {0, 1}) {
      switch (ix) {
      case 0:
      {
	// 由两侧父句柄和子名分别构造源键与目标键。
	RGWCopyObjRequest req(cct, user->clone(), src_fh, dst_fh, src_name, dst_name);
	// 此处局部返回码遮蔽外层变量，复制失败跳转后对外仍返回初值。
	int rc = g_rgwlib->get_fe()->execute_req(&req);
	// 前端或复制操作报错时保留源对象。
	if ((rc != 0) ||
	    ((rc = req.get_ret()) != 0)) {
	  ldout(get_context(), 1)
	    << __func__
	    << " rename step 0 failed src="
	    << src_fh->full_object_name() << " " << src_name
	    << " dst=" << dst_fh->full_object_name()
	    << " " << dst_name
	    << "rc " << rc
	    << dendl;
	  goto unlock;
	}
	ldout(get_context(), 12)
	  << __func__
	  << " rename step 0 success src="
	  << src_fh->full_object_name() << " " << src_name
	  << " dst=" << dst_fh->full_object_name()
	  << " " << dst_name
	  << " rc " << rc
	  << dendl;
	/* update dst change id */
	// 复制已成功，先更新目标父目录时间。
	dst_fh->set_times(t);
      }
      break;
      case 1:
      {
	// 删除接管源锁和引用，返回后不能再次解锁或归还。
	rc = this->unlink(rgw_fh /* LOCKED */, _src_name,
			  RGWFileHandle::FLAG_UNLINK_THIS);
	/* !LOCKED, -ref */
	// 仅当源名删除成功才用同一时间更新源父目录。
	if (! rc) {
	  ldout(get_context(), 12)
	    << __func__
	    << " rename step 1 success src="
	    << src_fh->full_object_name() << " " << src_name
	    << " dst=" << dst_fh->full_object_name()
	    << " " << dst_name
	    << " rc " << rc
	    << dendl;
	  /* update src change id */
	  src_fh->set_times(t);
	} else {
	  ldout(get_context(), 1)
	    << __func__
	    << " rename step 1 failed src="
	    << src_fh->full_object_name() << " " << src_name
	    << " dst=" << dst_fh->full_object_name()
	    << " " << dst_name
	    << " rc " << rc
	    << dendl;
	}
      }
      // 删除路径已收尾，直接返回其结果。
      goto out;
      default:
	ceph_abort();
      } /* switch */
    } /* ix */
  unlock:
    // 只有尚未移交给删除路径的失败分支在这里释放源句柄。
    rgw_fh->mtx.unlock(); /* !LOCKED */
    unref(rgw_fh); /* -ref */

  out:
    return rc;
  } /* RGWLibFS::rename */

  // 在根下创建桶，在桶内创建带斜杠的空目录标记。
  MkObjResult RGWLibFS::mkdir(RGWFileHandle* parent, const char *name,
			      struct stat *st, uint32_t mask, uint32_t flags)
  {
    int rc, rc2;
    rgw_file_handle *lfh;

    // 先查同名条目，只有查找成功才走冲突分支。
    rc = rgw_lookup(get_fs(), parent->get_fh(), name, &lfh,
		    nullptr /* st */, 0 /* mask */,
		    RGW_LOOKUP_FLAG_NONE);
    // 释放冲突条目的查询引用，向调用方报告名字已存在。
    if (! rc) {
      /* conflict! */
      rc = rgw_fh_rele(get_fs(), lfh, RGW_FH_RELE_FLAG_NONE);
      // ignore return code
      return MkObjResult{nullptr, -EEXIST};
    }

    MkObjResult mkr{nullptr, -EINVAL};
    LookupFHResult fhr;
    RGWFileHandle* rgw_fh = nullptr;
    buffer::list ux_key, ux_attrs;

    // 先取得带锁的目录句柄，用它生成将随创建请求保存的属性。
    fhr = lookup_fh(parent, name,
		    RGWFileHandle::FLAG_CREATE|
		    RGWFileHandle::FLAG_DIRECTORY|
		    RGWFileHandle::FLAG_LOCK);
    rgw_fh = get<0>(fhr);
    // 按掩码初始化权限等字段，再以当前时间覆盖三个时间戳。
    if (rgw_fh) {
      rgw_fh->create_stat(st, mask);
      rgw_fh->set_times(real_clock::now());
      /* save attrs */
      // 将句柄键和 Unix 状态编码到两个独立缓冲区。
      rgw_fh->encode_attrs(ux_key, ux_attrs);
      // 调用方要求返回属性时复用已持有的锁，避免目录时间更新再次加锁。
      if (st)
        rgw_fh->stat(st, RGWFileHandle::FLAG_LOCKED);
      get<0>(mkr) = rgw_fh;
    } else {
      // 没有句柄就无法生成创建请求所需的状态。
      get<1>(mkr) = -EIO;
      return mkr;
    }

    // 只有根目录的直接子项使用桶名规则和建桶操作。
    if (parent->is_root()) {
      /* bucket */
      string bname{name};
      /* enforce S3 name restrictions */
      // 桶名校验发生在句柄已加入缓存之后。
      rc = valid_fs_bucket_name(bname);
      // 非法名称需标记删除并从缓存摘除，再解锁、归还引用并清空输出。
      if (rc != 0) {
	rgw_fh->flags |= RGWFileHandle::FLAG_DELETED;
	fh_cache.remove(rgw_fh->fh.fh_hk.object, rgw_fh,
			RGWFileHandle::FHCache::FLAG_LOCK);
	rgw_fh->mtx.unlock();
	unref(rgw_fh);
	get<0>(mkr) = nullptr;
	get<1>(mkr) = rc;
	return mkr;
      }

      // 将目录的 Unix 身份和属性随建桶请求一起提交。
      RGWCreateBucketRequest req(get_context(), user->clone(), bname);

      /* save attrs */
      req.emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
      req.emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));

      // 分别保留前端状态和建桶操作结果。
      rc = g_rgwlib->get_fe()->execute_req(&req);
      rc2 = req.get_ret();
    } else {
      /* create an object representing the directory */
      buffer::list bl;
      // 桶内目录键包含父路径和结尾斜杠，正文留空。
      string dir_name = parent->format_child_name(name, true);

      /* need valid S3 name (characters, length <= 1024, etc) */
      // 完整键也受对象名长度限制。
      rc = valid_fs_object_name(dir_name);
      // 校验失败时在缓存锁内移除映射，释放子句柄后返回原错误。
      if (rc != 0) {
	rgw_fh->flags |= RGWFileHandle::FLAG_DELETED;
	fh_cache.remove(rgw_fh->fh.fh_hk.object, rgw_fh,
			RGWFileHandle::FHCache::FLAG_LOCK);
	rgw_fh->mtx.unlock();
	unref(rgw_fh);
	get<0>(mkr) = nullptr;
	get<1>(mkr) = rc;
	return mkr;
      }

      // 目录标记通过一次完整 PUT 写入，属性随对象保存。
      RGWPutObjRequest req(get_context(), user->clone(), parent->bucket_name(), dir_name, bl);

      /* save attrs */
      req.emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
      req.emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));

      // 等待前端返回，再取 PUT 自身的状态。
      rc = g_rgwlib->get_fe()->execute_req(&req);
      rc2 = req.get_ret();
    }

    // 两层状态任一失败都不得将候选句柄交给调用方。
    if (! ((rc == 0) &&
	   (rc2 == 0))) {
      /* op failed */
      // 此处仅标记失效并释放锁和引用，没有显式移除缓存映射。
      rgw_fh->flags |= RGWFileHandle::FLAG_DELETED;
      rgw_fh->mtx.unlock(); /* !LOCKED */
      unref(rgw_fh);
      get<0>(mkr) = nullptr;
      /* fixup rc */
      // 优先报告前端错误，否则透传操作错误。
      if (!rc)
	rc = rc2;
    } else {
      // 创建成功才推进父目录时间，解锁后仍为调用者保留子句柄引用。
      real_time t = real_clock::now();
      parent->set_mtime(real_clock::to_timespec(t));
      parent->set_ctime(real_clock::to_timespec(t));
      rgw_fh->mtx.unlock(); /* !LOCKED */
    }

    get<1>(mkr) = rc;

    return mkr;
  } /* RGWLibFS::mkdir */

  // 先以空正文创建对象，再为成功的 PUT 返回文件句柄。
  MkObjResult RGWLibFS::create(RGWFileHandle* parent, const char *name,
			      struct stat *st, uint32_t mask, uint32_t flags)
  {
    int rc, rc2;

    using std::get;

    rgw_file_handle *lfh;
    // 按路径检查冲突，这次查询与后续写入之间没有共同的存储锁。
    rc = rgw_lookup(get_fs(), parent->get_fh(), name, &lfh,
		    nullptr /* st */, 0 /* mask */,
		    RGW_LOOKUP_FLAG_NONE);
    // 已有条目时释放查询引用，避免覆盖已查到的对象。
    if (! rc) {
      /* conflict! */
      rc = rgw_fh_rele(get_fs(), lfh, RGW_FH_RELE_FLAG_NONE);
      // ignore return code
      return MkObjResult{nullptr, -EEXIST};
    }

    /* expand and check name */
    // 拼入父目录路径后按普通对象键校验，不追加斜杠。
    std::string obj_name = parent->format_child_name(name, false);
    rc = valid_fs_object_name(obj_name);
    // 无效键直接返回，尚未发出写请求。
    if (rc != 0) {
      return MkObjResult{nullptr, rc};
    }

    /* create it */
    // 空缓冲区表示创建零字节对象，后续文件写入会另起请求。
    buffer::list bl;
    RGWPutObjRequest req(cct, user->clone(), parent->bucket_name(), obj_name, bl);
    MkObjResult mkr{nullptr, -EINVAL};

    // 通过普通请求入口执行 PUT，另取操作码以识别配额等错误。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();

    // 两层均成功后才锁定本地句柄，此时存储端创建已执行。
    if ((rc == 0) &&
	(rc2 == 0)) {
      /* XXX atomicity */
      LookupFHResult fhr = lookup_fh(parent, name, RGWFileHandle::FLAG_CREATE |
                                                   RGWFileHandle::FLAG_LOCK);
      RGWFileHandle* rgw_fh = get<0>(fhr);
      // 句柄可能已由并发查找建立。
      if (rgw_fh) {
	// 只为本次新建的缓存条目初始化文件属性和父目录时间。
	if (get<1>(fhr) & RGWFileHandle::FLAG_CREATE) {
	  /* fill in stat data */
	  real_time t = real_clock::now();
	  // 应用调用方选中的字段并统一设置文件时间。
	  rgw_fh->create_stat(st, mask);
	  rgw_fh->set_times(t);

	  // 父目录修改与状态变更使用相同时间。
	  parent->set_mtime(real_clock::to_timespec(t));
	  parent->set_ctime(real_clock::to_timespec(t));
	}
        // 有输出结构时从锁内状态生成属性快照。
        if (st)
	  (void) rgw_fh->stat(st, RGWFileHandle::FLAG_LOCKED);

        // 留存 PUT 返回的 ETag 和 ACL，供后续 setattr 携带。
        rgw_fh->set_etag(*(req.get_attr(RGW_ATTR_ETAG)));
        rgw_fh->set_acls(*(req.get_attr(RGW_ATTR_ACL))); 

	// 交出引用前将文件属性版本置为初值并解除句柄锁。
	get<0>(mkr) = rgw_fh;
	rgw_fh->file_ondisk_version = 0; // inital version
	rgw_fh->mtx.unlock();
      } else
	// 句柄取得失败返回输入输出错误，此处没有删除已经创建的对象。
	rc = -EIO;
    }

    get<1>(mkr) = rc;
   
    /* case like : quota exceed will be considered as fail too*/
    // 操作层负值可覆盖前端状态，避免把配额拒绝报告为成功。
    if(rc2 < 0)
       get<1>(mkr) = rc2;

    return mkr;
  } /* RGWLibFS::create */

  // 将目标路径保存为对象正文，用 Unix 属性记录符号链接身份。
  MkObjResult RGWLibFS::symlink(RGWFileHandle* parent, const char *name,
            const char* link_path, struct stat *st, uint32_t mask, uint32_t flags)
  {
    int rc, rc2;

    using std::get;

    rgw_file_handle *lfh;
    // 创建前先检查链接名称是否已被占用。
    rc = rgw_lookup(get_fs(), parent->get_fh(), name, &lfh,
		    nullptr /* st */, 0 /* mask */,
                    RGW_LOOKUP_FLAG_NONE);
    // 命中时只释放查询引用，不改动原条目。
    if (! rc) {
      /* conflict! */
      rc = rgw_fh_rele(get_fs(), lfh, RGW_FH_RELE_FLAG_NONE);
      // ignore return code
      return MkObjResult{nullptr, -EEXIST};
    }

    MkObjResult mkr{nullptr, -EINVAL};
    LookupFHResult fhr;
    RGWFileHandle* rgw_fh = nullptr;
    buffer::list ux_key, ux_attrs;

    // 请求带锁的链接句柄，以便在提交前生成链接属性。
    fhr = lookup_fh(parent, name,
      RGWFileHandle::FLAG_CREATE|
      RGWFileHandle::FLAG_SYMBOLIC_LINK|
      RGWFileHandle::FLAG_LOCK);
    rgw_fh = get<0>(fhr);
    // 先按掩码填充状态并设置创建时的时间。
    if (rgw_fh) {
      rgw_fh->create_stat(st, mask);
      rgw_fh->set_times(real_clock::now());
      /* save attrs */
      // 编码时保留链接类型，查找时可据此恢复。
      rgw_fh->encode_attrs(ux_key, ux_attrs);
      // 需要输出属性时在提交对象前填入调用方结构。
      if (st)
        rgw_fh->stat(st);
      get<0>(mkr) = rgw_fh;
    } else {
      // 无法取得链接句柄时终止创建。
      get<1>(mkr) = -EIO;
      return mkr;
    }

    /* need valid S3 name (characters, length <= 1024, etc) */
    // 此处只校验子名，未拼入父目录前缀。
    rc = valid_fs_object_name(name);
    // 名称无效时删除缓存映射并归还带锁查找取得的引用。
    if (rc != 0) {
      rgw_fh->flags |= RGWFileHandle::FLAG_DELETED;
      fh_cache.remove(rgw_fh->fh.fh_hk.object, rgw_fh,
        RGWFileHandle::FHCache::FLAG_LOCK);
      rgw_fh->mtx.unlock();
      unref(rgw_fh);
      get<0>(mkr) = nullptr;
      get<1>(mkr) = rc;
      return mkr;
    }

    // 实际提交的对象键直接取自 name。
    string obj_name = std::string(name);
    /* create an object representing the directory */
    buffer::list bl;

    /* XXXX */
#if 0
    bl.push_back(
      buffer::create_static(len, static_cast<char*>(buffer)));
#else

    bl.push_back(
      buffer::copy(link_path, strlen(link_path)));
#endif

    // 正文复制目标路径的有效字节，不包含末尾空字符。
    RGWPutObjRequest req(get_context(), user->clone(), parent->bucket_name(), obj_name, bl);

    /* save attrs */
    // 把之前编码的键和链接状态移入同一次 PUT。
    req.emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
    req.emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));

    // 请求结束后分别检查分派和存储操作结果。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();
    // 任一阶段失败都标记句柄已删除并撤回输出引用。
    if (! ((rc == 0) &&
        (rc2 == 0))) {
      /* op failed */
      rgw_fh->flags |= RGWFileHandle::FLAG_DELETED;
      rgw_fh->mtx.unlock(); /* !LOCKED */
      unref(rgw_fh);
      get<0>(mkr) = nullptr;
      /* fixup rc */
      // 前端成功时才用操作错误作为最终返回值。
      if (!rc)
        rc = rc2;
    } else {
      // 写入成功后更新父目录时间，再释放链接句柄锁。
      real_time t = real_clock::now();
      parent->set_mtime(real_clock::to_timespec(t));
      parent->set_ctime(real_clock::to_timespec(t));
      rgw_fh->mtx.unlock(); /* !LOCKED */
    }

    get<1>(mkr) = rc;

    return mkr;
  } /* RGWLibFS::symlink */

  // 从本地句柄生成文件属性，目录还可能按过期时间推进时间戳。
  int RGWLibFS::getattr(RGWFileHandle* rgw_fh, struct stat* st)
  {
    // 此处只对普通文件检查删除标志。
    switch(rgw_fh->fh.fh_type) {
    case RGW_FS_TYPE_FILE:
    {
      // 已删除文件不能再通过旧句柄取得属性。
      if (rgw_fh->deleted())
	return -ESTALE;
    }
    break;
    default:
      break;
    };
    /* if rgw_fh is a directory, mtime will be advanced */
    // 由句柄按文件类型填充 stat 结构。
    return rgw_fh->stat(st);
  } /* RGWLibFS::getattr */

  // 将掩码选中的 Unix 属性写回对象，必要时补建占位对象。
  int RGWLibFS::setattr(RGWFileHandle* rgw_fh, struct stat* st, uint32_t mask,
			uint32_t flags)
  {
    int rc, rc2;
    buffer::list ux_key, ux_attrs;
    // 在取得句柄锁之前先复制缓存中的 ETag 和 ACL。
    buffer::list etag = rgw_fh->get_etag();
    buffer::list acls = rgw_fh->get_acls();

    // 持锁覆盖状态修改、编码和请求执行，串行化同一句柄上的写操作。
    lock_guard guard(rgw_fh->mtx);

    switch(rgw_fh->fh.fh_type) {
    case RGW_FS_TYPE_FILE:
    {
      // 文件已被删除时禁止写回旧属性。
      if (rgw_fh->deleted())
	return -ESTALE;
    }
    break;
    default:
      // 桶被视为不可修改的根，返回成功但不发送属性请求。
      if (unlikely(rgw_fh->is_bucket())) {
	/* treat buckets like immutable, namespace roots */
	return 0; /* it's not an error, we just won't do it */
      }
      break;
    };

    // 从句柄还原桶内相对路径。
    string obj_name{rgw_fh->relative_object_name()};

    // 普通目录的属性附着在带斜杠的标记键上。
    if (rgw_fh->is_dir() &&
	(likely(! rgw_fh->is_bucket()))) {
      obj_name += "/";
    }

    // 先尝试只更新已有对象的属性。
    RGWSetAttrsRequest req(cct, user->clone(), rgw_fh->bucket_name(), obj_name);

    // 本地状态先于存储请求更新，失败出口没有恢复旧值。
    rgw_fh->create_stat(st, mask);
    rgw_fh->encode_attrs(ux_key, ux_attrs);

    /* save attrs */
    // Unix 属性与保留的 ETag、ACL 一起交给更新请求。
    req.emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
    req.emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));
    req.emplace_attr(RGW_ATTR_ETAG, std::move(etag));
    req.emplace_attr(RGW_ATTR_ACL, std::move(acls));

    // 分开读取前端与操作结果，因为下方回退只检查前者。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();

    // 只有前端返回不存在才补建空对象，此条件没有再次判断目录类型。
    if (rc == -ENOENT) {
      /* special case:  materialize placeholder dir */
      buffer::list bl;
      // 用原键发送空正文 PUT，让原本只有前缀的目录有地方保存属性。
      RGWPutObjRequest req(get_context(), user->clone(), rgw_fh->bucket_name(), obj_name, bl);

      // 第一份缓冲区已移交，必须从句柄重新编码。
      rgw_fh->encode_attrs(ux_key, ux_attrs); /* because std::moved */

      /* save attrs */
      req.emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
      req.emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));

      // 回退结果替换第一次请求的两层状态。
      rc = g_rgwlib->get_fe()->execute_req(&req);
      rc2 = req.get_ret();
    }

    // 最终仍有错误时统一返回输入输出错误。
    if ((rc != 0) || (rc2 != 0)) {
      return -EIO;
    }

    // 持久化成功后才更新本地状态变更时间。
    rgw_fh->set_ctime(real_clock::to_timespec(real_clock::now()));

    return 0;
  } /* RGWLibFS::setattr */

  // 将文件扩展属性名映射到 RGW 用户元数据命名空间。
  static inline std::string prefix_xattr_keystr(const rgw_xattrstr& key) {
    std::string keystr;
    // 按前缀和显式键长预留空间，键无需以空字符结尾。
    keystr.reserve(sizeof(RGW_ATTR_META_PREFIX) + key.len);
    keystr += string{RGW_ATTR_META_PREFIX};
    keystr += string{key.val, key.len};
    return keystr;
  }

  // 用借用原字符串的视图还原对外属性名。
  static inline std::string_view unprefix_xattr_keystr(const std::string& key)
  {
    std::string_view svk{key};
    auto pos = svk.find(RGW_ATTR_META_PREFIX);
    // 完全找不到前缀时用空视图通知调用方跳过。
    if (pos == std::string_view::npos) {
      return std::string_view{""};
    // 仅在开头匹配才剥除前缀，中间命中会原样返回。
    } else if (pos == 0) {
      svk.remove_prefix(sizeof(RGW_ATTR_META_PREFIX)-1);
    }
    return svk;
  }

  // 按指定键读取扩展属性，逐项把有效值传给回调。
  int RGWLibFS::getxattrs(RGWFileHandle* rgw_fh, rgw_xattrlist *attrs,
			  rgw_getxattr_cb cb, void *cb_arg,
			  uint32_t flags)
  {
    /* cannot store on fs_root, should not on buckets? */
    // 根和桶没有此接口所需的桶内对象键。
    if ((rgw_fh->is_bucket()) ||
	(rgw_fh->is_root()))  {
      return -EINVAL;
    }

    int rc, rc2, rc3;
    // 目录自动追加斜杠以定位标记对象。
    string obj_name{rgw_fh->relative_object_name2()};

    // 多个待读键合并在同一对象属性请求中。
    RGWGetAttrsRequest req(cct, user->clone(), rgw_fh->bucket_name(), obj_name);

    // 逐个转换调用方给出的键，保留显式长度。
    for (uint32_t ix = 0; ix < attrs->xattr_cnt; ++ix) {
      auto& xattr = attrs->xattrs[ix];

      /* pass exposed attr keys as given, else prefix */
      // 白名单内的内部键直接查询，其余加用户元数据前缀。
      std::string k = is_exposed_attr(xattr.key)
	? std::string{xattr.key.val, xattr.key.len}
	: prefix_xattr_keystr(xattr.key);

      // 将转换后的键移交请求保存。
      req.emplace_key(std::move(k));
    }

    if (ldlog_p1(get_context(), ceph_subsys_rgw, 15)) {
      lsubdout(get_context(), rgw, 15)
	<< __func__
	<< " get keys for: "
	<< rgw_fh->object_name()
	<< " keys:"
	<< dendl;
      for (const auto& attr: req.get_attrs()) {
	lsubdout(get_context(), rgw, 15)
	  << "\tkey: " << attr.first << dendl;
      }
    }

    // 前端错误优先，分派成功才采用操作结果。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();
    rc3 = rc ? rc : rc2;

    /* call back w/xattr data */
    // 两层状态都成功才遍历请求返回的属性。
    if (rc3 == 0) {
      const auto& attrs = req.get_attrs();
      for (const auto& attr : attrs) {

	// 跳过未找到的键，存在的零长度值仍可回调。
	if (!attr.second.has_value())
	  continue;

	const auto& k = attr.first;
	const auto& v = attr.second.value();

	/* return exposed attr keys as given, else unprefix --
	 * yes, we could have memoized the exposed check, but
	 * to be efficient it would need to be saved with
	 * RGWGetAttrs::attrs, I think */
	// 将存储键还原为外部名称，保留白名单键的原始拼写。
	std::string_view svk =
	  is_exposed_attr(rgw_xattrstr{const_cast<char*>(k.c_str()),
				       uint32_t(k.length())})
	  ? k
	  : unprefix_xattr_keystr(k);

	/* skip entries not matching prefix */
	// 空名称不传给文件系统调用者。
	if (svk.empty())
	  continue;

	// 键和值借用请求中的存储，显式长度允许值中含空字节。
	rgw_xattrstr xattr_k = { const_cast<char*>(svk.data()),
				 uint32_t(svk.length())};
	rgw_xattrstr xattr_v =
	  {const_cast<char*>(const_cast<buffer::list&>(v).c_str()),
	   uint32_t(v.length())};
	rgw_xattr xattr = { xattr_k, xattr_v };
	rgw_xattrlist xattrlist = { &xattr, 1 };

	// 每次只交付一项，回调若需长期保存必须复制，返回值在这里被忽略。
	cb(&xattrlist, cb_arg, RGW_GETXATTR_FLAG_NONE);
      }
    }

    return rc3;
  } /* RGWLibFS::getxattrs */

  // 列出对象上可公开的属性名，本实现未使用传入的过滤前缀。
  int RGWLibFS::lsxattrs(
    RGWFileHandle* rgw_fh, rgw_xattrstr *filter_prefix, rgw_getxattr_cb cb,
    void *cb_arg, uint32_t flags)
  {
    /* cannot store on fs_root, should not on buckets? */
    // 桶和根不支持这种对象级属性枚举。
    if ((rgw_fh->is_bucket()) ||
	(rgw_fh->is_root()))  {
      return -EINVAL;
    }

    int rc, rc2, rc3;
    // 按句柄类型选择普通键或目录标记键。
    string obj_name{rgw_fh->relative_object_name2()};

    // 不预填键集合，让请求枚举对象属性。
    RGWGetAttrsRequest req(cct, user->clone(), rgw_fh->bucket_name(), obj_name);

    // 先检查前端状态，再将属性操作错误传给调用方。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();
    rc3 = rc ? rc : rc2;

    /* call back w/xattr data--check for eof */
    // 只在请求成功后逐项筛选可对外展示的键。
    if (rc3 == 0) {
      const auto& keys = req.get_attrs();
      for (const auto& k : keys) {

	/* return exposed attr keys as given, else unprefix */
	// 白名单键保持原名，其他键尝试去掉用户元数据前缀。
	std::string_view svk =
	  is_exposed_attr(rgw_xattrstr{const_cast<char*>(k.first.c_str()),
				       uint32_t(k.first.length())})
	  ? k.first
	  : unprefix_xattr_keystr(k.first);

	/* skip entries not matching prefix */
	// 无法得到外部名称的属性不参与枚举。
	if (svk.empty())
	  continue;

	rgw_xattrstr xattr_k = { const_cast<char*>(svk.data()),
				 uint32_t(svk.length())};
	// 枚举只返回键，值指针和长度均置空。
	rgw_xattrstr xattr_v = { nullptr, 0 };
	rgw_xattr xattr = { xattr_k, xattr_v };
	rgw_xattrlist xattrlist = { &xattr, 1 };

	// 回调可通过停止位提前结束枚举，最终仍返回请求状态。
	auto cbr = cb(&xattrlist, cb_arg, RGW_LSXATTR_FLAG_NONE);
	if (cbr & RGW_LSXATTR_FLAG_STOP)
	  break;
      }
    }

    return rc3;
  } /* RGWLibFS::lsxattrs */

  // 批量设置用户扩展属性，禁止借此写入公开的内部键。
  int RGWLibFS::setxattrs(RGWFileHandle* rgw_fh, rgw_xattrlist *attrs,
			  uint32_t flags)
  {
    /* cannot store on fs_root, should not on buckets? */
    // 只允许修改桶内对象上的扩展属性。
    if ((rgw_fh->is_bucket()) ||
	(rgw_fh->is_root()))  {
      return -EINVAL;
    }

    int rc, rc2;
    // 目录的属性更新定位到末尾带斜杠的对象键。
    string obj_name{rgw_fh->relative_object_name2()};

    RGWSetAttrsRequest req(cct, user->clone(), rgw_fh->bucket_name(), obj_name);

    // 逐项筛选输入，单个无效键不会阻止其余有效键写入。
    for (uint32_t ix = 0; ix < attrs->xattr_cnt; ++ix) {
      auto& xattr = attrs->xattrs[ix];
      buffer::list attr_bl;
      /* don't allow storing at RGW_ATTR_META_PREFIX */
      // 跳过空键，避免把前缀本身作为属性名。
      if (! (xattr.key.len > 0))
	continue;

      /* reject lexical match with any exposed attr */
      // 公开可读的 ETag 不允许经此入口覆盖。
      if (is_exposed_attr(xattr.key))
	continue;

      // 给键加命名空间，按字节数复制值并将缓冲区移入请求。
      string k = prefix_xattr_keystr(xattr.key);
      attr_bl.append(xattr.val.val, xattr.val.len);
      req.emplace_attr(k.c_str(), std::move(attr_bl));
    }

    /* don't send null requests */
    // 过滤后没有可写项时返回参数错误。
    if (! (req.get_attrs().size() > 0)) {
      return -EINVAL;
    }

    // 一次提交所有有效属性，分派失败时保留前端错误。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();

    return (rc ? rc : rc2);
  } /* RGWLibFS::setxattrs */

  // 按文件属性名批量删除用户元数据。
  int RGWLibFS::rmxattrs(RGWFileHandle* rgw_fh, rgw_xattrlist* attrs,
			 uint32_t flags)
  {
    /* cannot store on fs_root, should not on buckets? */
    // 根和桶不能作为这类删除操作的目标。
    if ((rgw_fh->is_bucket()) ||
	(rgw_fh->is_root()))  {
      return -EINVAL;
    }

    int rc, rc2;
    // 使用包含目录后缀的桶内键构造删除请求。
    string obj_name{rgw_fh->relative_object_name2()};

    RGWRMAttrsRequest req(cct, user->clone(), rgw_fh->bucket_name(), obj_name);

    // 删除只需键名，不读取调用方提供的值。
    for (uint32_t ix = 0; ix < attrs->xattr_cnt; ++ix) {
      auto& xattr = attrs->xattrs[ix];
      /* don't allow storing at RGW_ATTR_META_PREFIX */
      // 空名称不能单独映射到元数据前缀。
      if (! (xattr.key.len > 0)) {
	continue;
      }
      // 所有删除键都加前缀，因此不会直接移除内部 ETag。
      string k = prefix_xattr_keystr(xattr.key);
      req.emplace_key(std::move(k));
    }

    /* don't send null requests */
    // 无有效键时拒绝发送空删除请求。
    if (! (req.get_attrs().size() > 0)) {
      return -EINVAL;
    }

    // 批量执行删除并优先向上传递前端错误。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();

    return (rc ? rc : rc2);

  } /* RGWLibFS::rmxattrs */

  /* called with rgw_fh->mtx held */
  // 在调用方持锁期间按当前格式回写旧句柄的 Unix 属性。
  void RGWLibFS::update_fh(RGWFileHandle *rgw_fh)
  {
    int rc, rc2;
    string obj_name{rgw_fh->relative_object_name()};
    buffer::list ux_key, ux_attrs;

    // 桶内目录使用标记对象，桶本身不追加斜杠。
    if (rgw_fh->is_dir() &&
	(likely(! rgw_fh->is_bucket()))) {
      obj_name += "/";
    }

    lsubdout(get_context(), rgw, 17)
      << __func__
      << " update old versioned fh : " << obj_name
      << dendl;

    // 用属性请求更新键和状态，保留对象正文。
    RGWSetAttrsRequest req(cct, user->clone(), rgw_fh->bucket_name(), obj_name);

    // 传入假值使这次格式回写不递增文件属性版本。
    rgw_fh->encode_attrs(ux_key, ux_attrs, false);

    req.emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
    req.emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));

    // 发出请求后同时检查前端和操作结果。
    rc = g_rgwlib->get_fe()->execute_req(&req);
    rc2 = req.get_ret();

    // 回写失败只记录日志，接口没有向调用方返回错误。
    if ((rc != 0) || (rc2 != 0)) {
      lsubdout(get_context(), rgw, 17)
	<< __func__
	<< " update fh failed : " << obj_name
	<< dendl;
    }
  } /* RGWLibFS::update_fh */

  // 关闭挂载，清空句柄缓存并撤销后台处理注册。
  void RGWLibFS::close()
  {
    // 先阻止新查找取得句柄，再开始清理已有映射。
    state.flags |= FLAG_CLOSED;

    // 缓存排空时用这个回调逐项归还句柄引用。
    class ObjUnref
    {
      // 保存所属挂载，以便使用对应的句柄引用管理器。
      RGWLibFS* fs;
    public:
      // 排空期间借用仍存活的挂载实例。
      explicit ObjUnref(RGWLibFS* _fs) : fs(_fs) {}
      // 每个被移出的句柄归还一次引用。
      void operator()(RGWFileHandle* fh) const {
	lsubdout(fs->get_context(), rgw, 5)
	  << __PRETTY_FUNCTION__
	  << fh->name
	  << " before ObjUnref refs=" << fh->get_refcnt()
	  << dendl;
	fs->unref(fh);
      }
    };

    /* force cache drain, forces objects to evict */
    // 由缓存取得分区锁后排空，避免与查找同时修改映射。
    fh_cache.drain(ObjUnref(this),
		  RGWFileHandle::FHCache::FLAG_LOCK);
    // 先从前端进程注销，再释放挂载自身的引用。
    g_rgwlib->get_fe()->get_process()->unregister_fs(this);
    rele();
  } /* RGWLibFS::close */

  inline std::ostream& operator<<(std::ostream &os, fh_key const &fhk) {
    os << "<fh_key: bucket=";
    os << fhk.fh_hk.bucket;
    os << "; object=";
    os << fhk.fh_hk.object;
    os << ">";
    return os;
  }

  inline std::ostream& operator<<(std::ostream &os, struct timespec const &ts) {
      os << "<timespec: tv_sec=";
      os << ts.tv_sec;
      os << "; tv_nsec=";
      os << ts.tv_nsec;
      os << ">";
    return os;
  }

  std::ostream& operator<<(std::ostream &os, RGWLibFS::event const &ev) {
    os << "<event:";
      switch (ev.t) {
      case RGWLibFS::event::type::READDIR:
	os << "type=READDIR;";
	break;
      default:
	os << "type=UNKNOWN;";
	break;
      };
    os << "fid=" << ev.fhk.fh_hk.bucket << ":" << ev.fhk.fh_hk.object
       << ";ts=" << ev.ts << ">";
    return os;
  }

  // 分批取出过期的目录列举事件，清理本地状态并通知上层失效。
  void RGWLibFS::gc()
  {
    using std::get;
    using directory = RGWFileHandle::directory;

    /* dirent invalidate timeout--basically, the upper-bound on
     * inconsistency with the S3 namespace */
    // 命名空间过期时间按秒加到每个事件的单调时钟时间戳上。
    auto expire_s
      = get_context()->_conf->rgw_nfs_namespace_expire_secs;

    /* max events to gc in one cycle */
    // 小队列使用配置的单批限额，积压较多时另算批量。
    uint32_t max_ev = get_context()->_conf->rgw_nfs_max_gc;

    struct timespec now, expire_ts;
    // 本地向量保存已从共享队列移出的事件，便于在锁外处理。
    event_vector ve;
    bool stop = false;
    // 这里引用的是各次 readdir 共用的挂载级队列。
    std::deque<event> &events = state.events;

    // 每一批重新取时间，直到碰到未过期事件、队列清空或收到关闭信号。
    do {
      (void) clock_gettime(CLOCK_MONOTONIC_COARSE, &now);
      lsubdout(get_context(), rgw, 15)
	<< "GC: top of expire loop"
	<< " now=" << now
	<< " expire_s=" << expire_s
	<< dendl;
      {
	// 与列举结束时的入队操作互斥，只在锁内检查和摘取事件。
	lock_guard guard(state.mtx); /* LOCKED */
	lsubdout(get_context(), rgw, 15)
	  << "GC: processing"
	  << " count=" << events.size()
	  << " events"
	  << dendl;
        /* just return if no events */
	// 空队列无需继续轮询，离开作用域自动释放锁。
	if (events.empty()) {
	  return;
	}
	// 积压达到五百条时每批取当前总数的四分之一。
	uint32_t _max_ev =
	  (events.size() < 500) ? max_ev : (events.size() / 4);
	// 按入队顺序从队首检查，达到批量上限后先处理已取出的事件。
	for (uint32_t ix = 0; (ix < _max_ev) && (events.size() > 0); ++ix) {
	  event& ev = events.front();
	  // 保留原时间戳的纳秒部分，仅增加过期秒数。
	  expire_ts = ev.ts;
	  expire_ts.tv_sec += expire_s;
	  // 队首尚未过期时留在队列中，并在本批结束后停止扫描。
	  if (expire_ts > now) {
	    stop = true;
	    break;
	  }
	  // 先复制再弹出，避免在队首失效后使用其引用。
	  ve.push_back(ev);
	  events.pop_front();
	}
      } /* anon */
      /* !LOCKED */
      // 释放队列锁后逐个查找句柄，避免回调期间阻塞新事件入队。
      for (auto& ev : ve) {
	lsubdout(get_context(), rgw, 15)
	  << "try-expire ev: " << ev << dendl;
	// 当前仅处理目录列举产生的过期事件。
	if (likely(ev.t == event::type::READDIR)) {
	  // 事件保存的是键，处理时必须重新查找并取得有效引用。
	  RGWFileHandle* rgw_fh = lookup_handle(ev.fhk.fh_hk);
	  lsubdout(get_context(), rgw, 15)
	    << "ev rgw_fh: " << rgw_fh << dendl;
	  // 已被淘汰的句柄无需清理。
	  if (rgw_fh) {
	    RGWFileHandle::directory* d;
	    // 若键对应的句柄已非目录，跳过状态访问并转到引用释放处。
	    if (unlikely(! rgw_fh->is_dir())) {
	      lsubdout(get_context(), rgw, 0)
		<< __func__
		<< " BUG non-directory found with READDIR event "
		<< "(" << rgw_fh->bucket_name() << ","
		<< rgw_fh->object_name() << ")"
		<< dendl;
	      goto rele;
	    }
	    /* maybe clear state */
	    // 确认变体确实保存目录字段后才读取最近一次列举时间。
	    d = std::get_if<directory>(&rgw_fh->variant_type);
	    if (d) {
	      struct timespec ev_ts = ev.ts;
	      // 与 readdir 更新 last_readdir 使用同一把锁，避免清掉新一轮状态。
	      lock_guard guard(rgw_fh->mtx);
	      struct timespec d_last_readdir = d->last_readdir;
	      // 更新的列举已经开始时，旧事件不能使新目录状态失效。
	      if (unlikely(ev_ts < d_last_readdir)) {
		/* readdir cycle in progress, don't invalidate */
		lsubdout(get_context(), rgw, 15)
		  << "GC: delay expiration for "
		  << rgw_fh->object_name()
		  << " ev.ts=" << ev_ts
		  << " last_readdir=" << d_last_readdir
		  << dendl;
		// 直接进入下一轮会释放作用域锁，但也会跳过下方的显式 unref。
		continue;
	      } else {
		lsubdout(get_context(), rgw, 15)
		  << "GC: expiring "
		  << rgw_fh->object_name()
		  << dendl;
		// 先重置链接数和续读标记，再在句柄锁内通知上层。
		rgw_fh->clear_state();
		rgw_fh->invalidate();
	      }
	    }
	  rele:
	    // 归还本次按键查找取得的引用。
	    unref(rgw_fh);
	  } /* rgw_fh */
	} /* event::type::READDIR */
      } /* ev */
      // 清空已处理的本地批次，下一轮从共享队首继续。
      ve.clear();
    } while (! (stop || shutdown));
  } /* RGWLibFS::gc */

  std::ostream& operator<<(std::ostream &os,
			   RGWFileHandle const &rgw_fh)
  {
    const auto& fhk = rgw_fh.get_key();
    const auto& fh = const_cast<RGWFileHandle&>(rgw_fh).get_fh();
    os << "<RGWFileHandle:";
    os << "addr=" << &rgw_fh << ";";
    switch (fh->fh_type) {
    case RGW_FS_TYPE_DIRECTORY:
	os << "type=DIRECTORY;";
	break;
    case RGW_FS_TYPE_FILE:
	os << "type=FILE;";
	break;
    default:
	os << "type=UNKNOWN;";
	break;
      };
    os << "fid=" << fhk.fh_hk.bucket << ":" << fhk.fh_hk.object << ";";
    os << "name=" << rgw_fh.object_name() << ";";
    os << "refcnt=" << rgw_fh.get_refcnt() << ";";
    os << ">";
    return os;
  }

  // 析构时清理残留的缓存映射并归还创建时取得的父引用。
  RGWFileHandle::~RGWFileHandle() {
    /* !recycle case, handle may STILL be in handle table, BUT
     * the partition lock is not held in this path */
    // 非回收路径可能仍挂在句柄表上，删除时需由缓存获取分区锁。
    if (fh_hook.is_linked()) {
      fs->fh_cache.remove(fh.fh_hk.object, this, FHCache::FLAG_LOCK);
    }
    /* cond-unref parent */
    // 挂载根不参与普通句柄的父子引用计数。
    if (parent && (! parent->is_mount())) {
      /* safe because if parent->unref causes its deletion,
       * there are a) by refcnt, no other objects/paths pointing
       * to it and b) by the semantics of valid iteration of
       * fh_lru (observed, e.g., by cohort_lru<T,...>::drain())
       * no unsafe iterators reaching it either--n.b., this constraint
       * is binding oncode which may in future attempt to e.g.,
       * cause the eviction of objects in LRU order */
      // 释放父引用可能继续触发父句柄析构。
      (void) get_fs()->unref(parent);
    }
  }

  // 按当前目录层级和用户身份计算子项的句柄键。
  fh_key RGWFileHandle::make_fhk(const std::string& name)
  {
    // 用挂载用户标识区分不同用户的同名路径。
    std::string tenant = get_fs()->get_user()->user_id.to_str();
    // 深度为零时子名同时用作桶名和对象部分。
    if (depth == 0) {
      /* S3 bucket -- assert mount-at-bucket case reaches here */
      return fh_key(name, name, tenant);
    } else {
      // 桶内子项继承桶标识，用拼出的子路径区分对象。
      std::string key_name = make_key_name(name.c_str());
      return fh_key(fhk.fh_hk.bucket, key_name.c_str(), tenant);
    }
  }

  // 将句柄身份和 Unix 状态分开编码，供对象属性保存。
  void RGWFileHandle::encode_attrs(ceph::buffer::list& ux_key1,
				   ceph::buffer::list& ux_attrs1,
				   bool inc_ov)
  {
    using ceph::encode;
    // 从对外句柄取当前哈希键，写入独立的键缓冲区。
    fh_key fhk(this->fh.fh_hk);
    encode(fhk, ux_key1);
    // 只有文件和符号链接维护这里的磁盘属性版本。
    bool need_ondisk_version =
      (fh.fh_type == RGW_FS_TYPE_FILE ||
       fh.fh_type == RGW_FS_TYPE_SYMBOLIC_LINK);
    // 首次编码前把未初始化的负版本归零。
    if (need_ondisk_version &&
	file_ondisk_version < 0) {
      file_ondisk_version = 0;
    }
    // 先序列化当前状态，再按调用方要求推进内存版本。
    encode(*this, ux_attrs1);
    // 格式回写可关闭递增，编码本身并不表示存储更新成功。
    if (need_ondisk_version && inc_ov) {
      file_ondisk_version++;
    }
  } /* RGWFileHandle::encode_attrs */

  /* called with rgw_fh->mtx held */
  // 在已有句柄锁内解码持久属性并报告旧格式。
  DecodeAttrsResult RGWFileHandle::decode_attrs(const ceph::buffer::list* ux_key1,
                                                const ceph::buffer::list* ux_attrs1)
  {
    using ceph::decode;
    // 两个结果位分别记录键已解码和状态是否早于第二版。
    DecodeAttrsResult dar { false, false };
    fh_key fhk;
    auto bl_iter_key1 = ux_key1->cbegin();
    // 此处解码保存的键，但没有用它替换当前缓存键或验证相等性。
    decode(fhk, bl_iter_key1);
    get<0>(dar) = true;

    // decode to a temporary file handle which may not be
    // copied to the current file handle if its file_ondisk_version
    // is not newer
    // 用临时句柄接收状态，避免直接覆盖当前句柄的缓存和引用关系。
    RGWFileHandle tmp_fh(fs);
    // 先沿用当前类型，为未提供类型信息的编码保留初值。
    tmp_fh.fh.fh_type = fh.fh_type;
    auto bl_iter_unix1 = ux_attrs1->cbegin();
    // 从第二段缓冲区恢复属性，实际复制路径没有比较文件磁盘版本。
    decode(tmp_fh, bl_iter_unix1);

    // 以解码后的类型修正查找时推断出的类型。
    fh.fh_type = tmp_fh.fh.fh_type;
    /* XXXX the merged logic for fh versions is not sound--we are decoding
     * an on-disk handle, so the most basic scenario of restoring an object
     * with saved attributes fails in the common case:  make object, setattr,
     * restart nfs, consult attr:  now on lookup the protype filehandle has
     * version 0, and on-disk version is also 0, and attributes are not
     * restored.
     *
     * It seems likely that the reasoning here was influenced by former calls
     * to update_fh(...) in stat paths--which in retrospect seems unwise.  The
     * stat paths (incl. lookups) are reading in attrs, why should we immediately
     * write them back?
     */
    // 恢复设备、字节大小和链接数，可能覆盖刚从对象查询取得的长度。
    state.dev = tmp_fh.state.dev;
    state.size = tmp_fh.state.size;
    state.nlink = tmp_fh.state.nlink;
    // 用保存的属主、属组和权限模式替换本地默认值。
    state.owner_uid = tmp_fh.state.owner_uid;
    state.owner_gid = tmp_fh.state.owner_gid;
    state.unix_mode = tmp_fh.state.unix_mode;
    // 恢复状态变更、修改和访问时间以及编码版本。
    state.ctime = tmp_fh.state.ctime;
    state.mtime = tmp_fh.state.mtime;
    state.atime = tmp_fh.state.atime;
    state.version = tmp_fh.state.version;

    // 旧格式只在返回值中标记，此处没有主动写回。
    if (this->state.version < 2) {
      get<1>(dar) = true;
    }

    return dar;
  } /* RGWFileHandle::decode_attrs */

  // 供 LRU 回收句柄前解除旧键到该内存的映射。
  bool RGWFileHandle::reclaim(const cohort::lru::ObjectFactory* newobj_fac) {
    lsubdout(fs->get_context(), rgw, 17)
      << __func__ << " " << *this
      << dendl;
    // 先确认新对象工厂能构造文件句柄，否则拒绝复用。
    auto factory = dynamic_cast<const RGWFileHandle::Factory*>(newobj_fac);
    if (factory == nullptr) {
      return false;
    }
    /* XXXX seems like we should use a flag rather than is_linked(),
     * as we now depend on safe_link mode */
    /* in the non-delete case, handle may still be in handle table */
    // 已被删除路径摘除的句柄无需再次操作缓存。
    if (fh_hook.is_linked()) {
      /* in this case, we are being called from a context which holds
       * the partition lock */
      // 回收调用方已持分区锁，移除旧映射时不再取锁。
      fs->fh_cache.remove(fh.fh_hk.object, this, FHCache::FLAG_NONE);
    }
    return true;
  } /* RGWFileHandle::reclaim */

  // 通过受限的桶列表检查目录标记之外是否还有子项。
  bool RGWFileHandle::has_children() const
  {
    // 普通文件无须发出前缀查询。
    if (unlikely(! is_dir()))
      return false;

    // 查询最多取两个条目，以区分目录自身的标记和其他对象。
    RGWRMdirCheck req(fs->get_context(),
		      g_rgwlib->get_driver()->get_user(fs->get_user()->user_id),
		      this);
    // 请求成功后还要求响应有效并确实发现子项。
    int rc = g_rgwlib->get_fe()->execute_req(&req);
    if (! rc) {
      return req.valid && req.has_children;
    }

    // 请求失败也返回假，调用者无法据此区分空目录与查询失败。
    return false;
  }

  std::ostream& operator<<(std::ostream &os,
			   RGWFileHandle::readdir_offset const &offset)
  {
    if (unlikely(!!std::get_if<uint64_t*>(&offset))) {
      uint64_t* ioff = get<uint64_t*>(offset);
      os << *ioff;
    }
    else
      os << get<const char*>(offset);
    return os;
  }

  // 按名字或数值偏移列举一页目录，并为后续缓存失效登记事件。
  int RGWFileHandle::readdir(rgw_readdir_cb rcb, void *cb_arg,
			     readdir_offset offset,
			     bool *eof, uint32_t flags)
  {
    using event = RGWLibFS::event;
    using boost::get;
    int rc = 0;
    struct timespec now;
    CephContext* cct = fs->get_context();

    lsubdout(cct, rgw, 10)
      << __func__ << " readdir called on "
      << object_name()
      << dendl;

    // 只有目录变体能记录列举起始时间。
    directory* d = std::get_if<directory>(&variant_type);
    if (d) {
      // 使用与过期扫描一致的单调时钟，避免墙上时间调整干扰比较。
      (void) clock_gettime(CLOCK_MONOTONIC_COARSE, &now); /* !LOCKED */
      // 在句柄锁内发布起始时间，供旧事件判断是否应跳过失效。
      lock_guard guard(mtx);
      d->last_readdir = now;
    }

    bool initial_off;
    char* mk{nullptr};

    // 名字模式以空指针表示从头列举，非空名称作为续读标记。
    if (likely(!!std::get_if<const char*>(&offset))) {
      mk = const_cast<char*>(get<const char*>(offset));
      initial_off = !mk;
    } else {
      // 数值模式用偏移零标识首轮。
      initial_off = (*get<uint64_t*>(offset) == 0);
    }

    // 根目录列举用户名下的桶，桶内目录按对象前缀列举。
    if (is_root()) {
      // 把续读位置和回调上下文交给桶列表请求。
      RGWListBucketsRequest req(cct, g_rgwlib->get_driver()->get_user(fs->get_user()->user_id),
				this, rcb, cb_arg, offset);
      // 访问存储和调用目录回调时没有持有前面的句柄锁。
      rc = g_rgwlib->get_fe()->execute_req(&req);
      // 请求成功才回填访问时间、链接数和结束标志。
      if (! rc) {
	(void) clock_gettime(CLOCK_MONOTONIC_COARSE, &now); /* !LOCKED */
	// 锁内更新本页统计，避免与过期清理同时修改链接数。
	lock_guard guard(mtx);
	state.atime = now;
	// 首轮从两个基础链接起算，续页保留之前累计的数量。
	if (initial_off)
	  set_nlink(2);
	// 增加本页目录数，并结合存储截断和回调停止状态判断是否读完。
	inc_nlink(req.d_count);
	*eof = req.eof();
      }
    } else {
      // 桶内请求按父目录前缀和分隔符产生对象及公共前缀。
      RGWReaddirRequest req(cct, g_rgwlib->get_driver()->get_user(fs->get_user()->user_id),
			    this, rcb, cb_arg, offset);
      // 请求返回后再取得句柄锁，回调期间可继续查找子项。
      rc = g_rgwlib->get_fe()->execute_req(&req);
      // 列举失败时不更新本页统计或调用方的结束标志。
      if (! rc) {
	(void) clock_gettime(CLOCK_MONOTONIC_COARSE, &now); /* !LOCKED */
	// 以本页结束的单调时间更新目录访问时间。
	lock_guard guard(mtx);
	state.atime = now;
	// 只有首轮重置链接数，后续页面继续累加子目录。
	if (initial_off)
	  set_nlink(2);
	inc_nlink(req.d_count);
	// 回调提前停止时仍需允许调用方续读。
	*eof = req.eof();
      }
    }

    // 无论请求是否成功都构造事件，失败时可能沿用此前的访问时间。
    event ev(event::type::READDIR, get_key(), state.atime);
    // 挂载级锁保护共享事件队列，与过期扫描的出队互斥。
    lock_guard sguard(fs->state.mtx);
    fs->state.push_event(ev);

    lsubdout(fs->get_context(), rgw, 15)
      << __func__
      << " final link count=" << state.nlink
      << dendl;

    return rc;
  } /* RGWFileHandle::readdir */

  // 将一次文件写入并入当前对象请求，按连续的字节位置推进。
  int RGWFileHandle::write(uint64_t off, size_t len, size_t *bytes_written,
			   void *buffer)
  {
    using std::get;
    using WriteCompletion = RGWLibFS::WriteCompletion;

    // 同一句柄的续写、主动关闭和定时关闭共用这把锁。
    lock_guard guard(mtx);

    int rc = 0;

    // 文件变体保存跨多次写入复用的请求指针。
    file* f = std::get_if<file>(&variant_type);
    // 没有文件状态就不能建立写事务。
    if (! f)
      return -EISDIR;

    // 已删除的名字不能通过旧句柄继续写入。
    if (deleted()) {
      lsubdout(fs->get_context(), rgw, 5)
	<< __func__
	<< " write attempted on deleted object "
	<< this->object_name()
	<< dendl;
      /* zap write transaction, if any */
      // 丢弃未完成请求并清空指针，避免稍后关闭时再次提交。
      if (f->write_req) {
	delete f->write_req;
	f->write_req = nullptr;
      }
      return -ESTALE;
    }

    // 每个新请求都从对象起点开始，后续调用才可接着已有进度写。
    if (! f->write_req) {
      /* guard--we do not support (e.g., COW-backed) partial writes */
      // 首段偏移非零会缺少前面的正文，此实现不读取旧对象来补齐。
      if (off != 0) {
	lsubdout(fs->get_context(), rgw, 5)
	  << __func__
	  << " " << object_name()
	  << " non-0 initial write position " << off
	  << " (mounting with -o sync required)"
	  << dendl;
	return -EIO;
      }

      // 从库前端取得跨阶段请求初始化所需的进程环境。
      const RGWProcessEnv& penv = g_rgwlib->get_fe()->get_process()->get_env();

      /* start */
      // 以桶名和桶内路径定位对象，构造时生成 PUT 请求信息。
      std::string object_name = relative_object_name();
      // 请求由文件状态持有，跨越本次调用直至关闭或错误清理。
      f->write_req =
	new RGWWriteRequest(g_rgwlib->get_driver(), penv,
			    g_rgwlib->get_driver()->get_user(fs->get_user()->user_id),
			    this, bucket_name(), object_name);
      // 前端完成权限检查并调用 exec_start，返回值来自前端请求状态。
      rc = g_rgwlib->get_fe()->start_req(f->write_req);
      // 这里只检查启动入口的负返回值，未另查请求保存的 op_ret。
      if (rc < 0) {
	lsubdout(fs->get_context(), rgw, 5)
	  << __func__
	  << this->object_name()
	  << " write start failed " << off
	  << " (" << rc << ")"
	  << dendl;
	/* zap failed write transaction */
	// 启动失败销毁请求，下一笔写入必须重新从零开始。
	delete f->write_req;
	f->write_req = nullptr;
        return -EIO;
      } else {
	// 无状态打开可能没有显式关闭，由定时回调负责收尾。
	if (stateless_open())  {
	  /* start write timer */
	  // 保存事件编号供续写延期，回调持有额外句柄引用，关闭后归还。
	  f->write_req->timer_id =
	    RGWLibFS::write_timer.add_event(
	      std::chrono::seconds(RGWLibFS::write_completion_interval_s),
	      WriteCompletion(*this));
	}
      }
    }

    int overlap = 0;
    // 仅当本段覆盖当前写入边界时，才能跳过已经接收的重叠前缀。
    if ((static_cast<off_t>(off) < f->write_req->real_ofs) &&
        ((f->write_req->real_ofs - off) <= len)) {
      // 按字节同步移动对象偏移和源指针，只把剩余后缀交给请求。
      overlap = f->write_req->real_ofs - off;
      off = f->write_req->real_ofs;
      buffer = static_cast<char*>(buffer) + overlap;
      len -= overlap;
    }

    // 新数据复制到独立缓冲区，后续处理无需继续借用调用方内存。
    buffer::list bl;
    /* XXXX */
#if 0
    bl.push_back(
      buffer::create_static(len, static_cast<char*>(buffer)));
#else
    bl.push_back(
      buffer::copy(static_cast<char*>(buffer), len));
#endif

    // put_data 对照预期偏移标记乱序，并按本段长度推进累计位置。
    f->write_req->put_data(off, bl);
    // 续写只把本段送入过滤链，最终对象提交留给关闭路径。
    rc = f->write_req->exec_continue();

    // 本段成功后才更新本地可见的文件长度和定时器。
    if (rc == 0) {
      size_t min_size = off + len;
      // 续写期间大小只增不减，收尾时再用实际累计长度替换。
      if (min_size > get_size())
	set_size(min_size);
      // 无状态写每次成功都尝试把原定时事件推迟十秒。
      if (stateless_open()) {
	/* bump write timer */
	RGWLibFS::write_timer.adjust_event(
	  f->write_req->timer_id, std::chrono::seconds(10));
      }
    } else {
      /* continuation failed (e.g., non-contiguous write position) */
      lsubdout(fs->get_context(), rgw, 5)
	<< __func__
	<< object_name()
	<< " failed write at position " << off
	<< " (fails write transaction) "
	<< dendl;
      /* zap failed write transaction */
      // 续写失败即销毁整笔请求，此处没有显式取消已登记的定时事件。
      delete f->write_req;
      f->write_req = nullptr;
      rc = -EIO;
    }

    // 成功时连同跳过的重复前缀一起计入本次应答，失败时报告零字节。
    *bytes_written = (rc == 0) ? (len + overlap) : 0;
    return rc;
  } /* RGWFileHandle::write */

  // 收尾并销毁当前写请求，没有活动请求时直接成功。
  int RGWFileHandle::write_finish(uint32_t flags)
  {
    // 先构造延迟加锁的守卫，以兼容已持锁的关闭路径。
    unique_lock guard{mtx, std::defer_lock};
    int rc = 0;

    // 独立调用时才自行加锁，防止与续写同时使用请求指针。
    if (! (flags & FLAG_LOCKED)) {
      guard.lock();
    }

    file* f = std::get_if<file>(&variant_type);
    // 只对仍挂有写请求的文件调用前端收尾接口。
    if (f && (f->write_req)) {
      lsubdout(fs->get_context(), rgw, 10)
	<< __func__
	<< " finishing write trans on " << object_name()
	<< dendl;
      // 前端调用 exec_finish，将过滤器尾部和对象属性交给驱动。
      rc = g_rgwlib->get_fe()->finish_req(f->write_req);
      // 收尾入口成功时再读取操作自身的结果。
      if (! rc) {
	rc = f->write_req->get_ret();
      }
      // 不论提交结果如何都销毁请求，重复关闭不会重试这次提交。
      delete f->write_req;
      f->write_req = nullptr;
    }

    return rc;
  } /* RGWFileHandle::write_finish */

  // 在关闭文件的同时完成本句柄尚未提交的对象写入。
  int RGWFileHandle::close()
  {
    // 锁住请求和打开标志，使显式关闭与定时回调串行执行。
    lock_guard guard(mtx);

    // 将已持锁状态传入，避免重复获取同一把互斥锁。
    int rc = write_finish(FLAG_LOCKED);

    // 即使写入收尾失败也清除两种打开标志，错误通过返回值传出。
    flags &= ~FLAG_OPEN;
    flags &= ~FLAG_STATELESS_OPEN;

    return rc;
  } /* RGWFileHandle::close */

  // 文件状态析构只释放残留请求，不触发正常提交。
  RGWFileHandle::file::~file()
  {
    delete write_req;
  }

  // 清除目录列举积累的链接数和分页位置。
  void RGWFileHandle::clear_state()
  {
    directory* d = std::get_if<directory>(&variant_type);
    // 只有目录变体带有续读标记。
    if (d) {
      // 恢复基础链接数并丢弃上次列举记住的对象键。
      state.nlink = 2;
      d->last_marker = rgw_obj_key{};
    }
  }

  // 命名空间缓存到期后推进目录时间，使上层能察觉变化。
  void RGWFileHandle::advance_mtime(uint32_t flags) {
    /* intended for use on directories, fast-forward mtime so as to
     * ensure a new, higher value for the change attribute */
    unique_lock uniq(mtx, std::defer_lock);
    // 在锁内比较和更新时间，已持锁的属性查询可跳过加锁。
    if (likely(! (flags & RGWFileHandle::FLAG_LOCKED))) {
      uniq.lock();
    }

    /* advance mtime only if stored mtime is older than the
     * configured namespace expiration */
    auto now = real_clock::now();
    // 复制旧修改时间并按秒计算到期点，不直接修改缓存时间。
    auto cmptime = state.mtime;
    cmptime.tv_sec +=
      fs->get_context()->_conf->rgw_nfs_namespace_expire_secs;
    // 严格超过到期点才用当前时间重设三个时间字段。
    if (cmptime < real_clock::to_timespec(now)) {
      /* sets ctime as well as mtime, to avoid masking updates should
       * ctime inexplicably hold a higher value */
      set_times(now);
    }
  }

  // 用当前句柄键通知挂载方丢弃对应的缓存状态。
  void RGWFileHandle::invalidate() {
    RGWLibFS *fs = get_fs();
    // 仅在注册回调后才传入挂载方保存的上下文和句柄键。
    if (fs->invalidate_cb) {
      fs->invalidate_cb(fs->invalidate_arg, get_key().fh_hk);
    }
  }

  // 判断根目录桶列表能否结束本轮遍历。
  bool RGWListBucketsRequest::eof() {
    if (unlikely(cct->_conf->subsys.should_gather(ceph_subsys_rgw, 15))) {
      bool is_offset =
	unlikely(!std::get_if<const char*>(&offset)) ||
	!! get<const char*>(offset);
      lsubdout(cct, rgw, 15) << "READDIR offset: " <<
	((is_offset) ? offset : "(nil)")
			     << " is_truncated: " << is_truncated
			     << dendl;
    }
    // 存储端未截断且调用方未提前叫停才表示读完。
    return !is_truncated && !rcb_eof;
  }

  // 判断桶内对象和公共前缀是否已全部交付。
  bool RGWReaddirRequest::eof() {
    if (unlikely(cct->_conf->subsys.should_gather(ceph_subsys_rgw, 15))) {
      bool is_offset =
	unlikely(!std::get_if<const char*>(&offset)) ||
	!! get<const char*>(offset);
      lsubdout(cct, rgw, 15) << "READDIR offset: " <<
	((is_offset) ? offset : "(nil)")
			     << " next marker: " << next_marker
			     << " is_truncated: " << is_truncated
			     << dendl;
    }
    // 即使后端已无下一页，回调中途停止也不能报告遍历完成。
    return !is_truncated && !rcb_eof;
  }

  // 为连续写请求建立一次可跨多段正文复用的 SAL 写入器。
  int RGWWriteRequest::exec_start() {
    req_state* state = get_state();

    /* Object needs a bucket from this point */
    // 将请求已解析的桶绑定到目标对象，后续放置和版本选择依赖它。
    state->object->set_bucket(state->bucket.get());

    // 按桶的放置规则选择压缩算法。
    auto compression_type =
      get_driver()->get_compression_type(state->bucket->get_placement_rule());

    /* not obviously supportable */
    // 连续文件写入不接受动态或静态大对象清单。
    ceph_assert(! dlo_manifest);
    ceph_assert(! slo_info);

    // 每个写事务只统计一次 PUT，字节数留到收尾时累计。
    counters = rgw::op_counters::get(state);
    rgw::op_counters::inc(counters, l_rgw_op_put_obj, 1);
    // 未取得有效对象之前默认返回参数错误。
    op_ret = -EINVAL;

    // 空对象键不能用于建立写入器，空正文则允许。
    if (state->object->empty()) {
      ldout(state->cct, 0) << __func__ << " called on empty object" << dendl;
      goto done;
    }

    // 按请求所有者构造默认 ACL，失败时跳过后续准备。
    op_ret = get_params(null_yield);
    if (op_ret < 0)
      goto done;

    // 读取系统请求的版本号和逻辑头纪元，解析失败时终止初始化。
    op_ret = get_system_versioning_params(state, &olh_epoch, &version_id);
    if (op_ret < 0) {
      goto done;
    }

    /* user-supplied MD5 check skipped (not supplied) */
    /* early quota check skipped--we don't have size yet */
    /* skipping user-supplied etag--we might have one in future, but
     * like data it and other attrs would arrive after open */

    // 按最小写入窗口配置构造请求内的异步限流器。
    aio.emplace(state->cct->_conf->rgw_put_obj_min_window_size);

    // 仅在桶启用版本控制时为本次写入选择对象实例。
    if (state->bucket->versioning_enabled()) {
      // 有显式版本就沿用，否则由对象生成随机实例名并记入请求。
      if (!version_id.empty()) {
        state->object->set_instance(version_id);
      } else {
	state->object->gen_rand_obj_instance_name();
        version_id = state->object->get_instance();
      }
    }
    // 将目标、桶所有者、放置规则和请求标识交给驱动选择原子写入器。
    processor = get_driver()->get_atomic_writer(this, state->yield, state->object.get(),
					 state->bucket_owner,
					 &state->dest_placement, 0, state->req_id);

    // 准备成功后才能把写入器接到数据过滤链上。
    op_ret = processor->prepare(state->yield);
    // 准备失败时保留驱动错误并跳过过滤器初始化。
    if (op_ret < 0) {
      ldout(state->cct, 20) << "processor->prepare() returned ret=" << op_ret
			<< dendl;
      goto done;
    }
    // 默认直接把数据交给写入器。
    filter = &*processor;
    // 仅在放置规则要求压缩时尝试加载插件。
    if (compression_type != "none") {
      plugin = Compressor::create(state->cct, compression_type);
      // 插件加载失败仍保留原来的直写路径。
      if (! plugin) {
        ldout(state->cct, 1) << "Cannot load plugin for rgw_compression_type "
                         << compression_type << dendl;
      } else {
        // 压缩器以下游写入器为输出，后续数据从压缩器入口进入。
        compressor.emplace(state->cct, plugin, filter);
        filter = &*compressor;
      }
    }

  done:
    return op_ret;
  } /* exec_start */

  // 检查本段连续性和累计配额，将有效字节送入数据处理链。
  int RGWWriteRequest::exec_continue()
  {
    req_state* state = get_state();
    // 每次续写重新初始化操作结果。
    op_ret = 0;

    /* check guards (e.g., contig write) */
    // put_data 已发现偏移不连续时拒绝整段，不尝试填洞或重排。
    if (eio) {
      ldout(state->cct, 5)
        << " chunks arrived in wrong order"
        << " (mounting with -o sync required)"
        << dendl;
      return -EIO;
    }

    // real_ofs 已包含本段，按累计逻辑字节数检查桶配额。
    op_ret = state->bucket->check_quota(this, quota, real_ofs, null_yield, true);
    /* max_size exceed */
    // 配额错误在本次写调用中折算为输入输出错误。
    if (op_ret < 0)
      return -EIO;

    size_t len = data.length();
    // 完全重叠后可能没有新数据，不能在这里用空段触发过滤器收尾。
    if (! len)
      return 0;

    // 在可选压缩之前累计原始正文摘要，用于最终 ETag。
    hash.Update((const unsigned char *)data.c_str(), data.length());
    // 移交本段缓冲区和起始偏移，后续只使用预先保存的长度。
    op_ret = filter->process(std::move(data), ofs);
    // 下游失败时不增加已接收字节计数。
    if (op_ret < 0) {
      goto done;
    }
    // 累加实际送入过滤链的原始字节，排除此前剔除的重叠前缀。
    bytes_written += len;

  done:
    return op_ret;
  } /* exec_continue */

  // 排空过滤链并组装对象元数据，最后请求驱动完成原子写入。
  int RGWWriteRequest::exec_finish()
  {
    buffer::list bl, aclbl, ux_key, ux_attrs;
    map<string, string>::iterator iter;
    unsigned char m[CEPH_CRYPTO_MD5_DIGESTSIZE];
    req_state* state = get_state();
    // 将日志上下文和让出执行权的参数传给驱动完成阶段。
    const req_context rctx{this, state->yield, nullptr};

    // 保存进入收尾时的句柄快照，大小可能已经被前面的续写扩大。
    size_t osize = rgw_fh->get_size();
    struct timespec octime = rgw_fh->get_ctime();
    struct timespec omtime = rgw_fh->get_mtime();
    real_time appx_t = real_clock::now();

    // 用累计接收量确定逻辑大小，统计发生在最终提交之前。
    state->obj_size = bytes_written;
    rgw::op_counters::inc(counters, l_rgw_op_put_obj_b, state->obj_size);

    // flush data in filters
    // 在逻辑末尾发送空缓冲区，要求过滤器输出积存的数据。
    op_ret = filter->process({}, state->obj_size);
    // 排空失败直接结束，尚未执行驱动的完成操作。
    if (op_ret < 0) {
      goto done;
    }

    // 已知最终大小后再次检查配额，防止只依赖分段检查。
    op_ret = state->bucket->check_quota(this, quota, state->obj_size, null_yield, true);
    /* max_size exceed */
    // 拒绝时跳过摘要封装和对象提交。
    if (op_ret < 0) {
      goto done;
    }

    // 结束跨段摘要计算，得到原始文件内容的 MD5。
    hash.Final(m);

    // 仅在实际发生压缩时保存解压所需的元数据。
    if (compressor && compressor->is_compressed()) {
      bufferlist tmp;
      RGWCompressionInfo cs_info;
      // 记录算法、原始字节数和插件参数，供读取方还原内容。
      cs_info.compression_type = plugin->get_type_name();
      cs_info.orig_size = state->obj_size;
      cs_info.compressor_message = compressor->get_compressor_message();
      // 移交压缩块映射并编码到对象压缩属性。
      cs_info.blocks = std::move(compressor->get_compression_blocks());
      encode(cs_info, tmp);
      attrs[RGW_ATTR_COMPRESSION] = tmp;
      ldpp_dout(this, 20) << "storing " << RGW_ATTR_COMPRESSION
			<< " with type=" << cs_info.compression_type
			<< ", orig_size=" << cs_info.orig_size
			<< ", compressor_message=" << cs_info.compressor_message
			<< ", blocks=" << cs_info.blocks.size() << dendl;
    }

    // 每个摘要字节转成两个十六进制字符，构造本次写入的 ETag。
    etag.clear();
    etag.reserve(CEPH_CRYPTO_MD5_DIGESTSIZE * 2);
    buf_to_hex(m, std::back_inserter(etag));

    // 属性缓冲区连同结尾空字符一起保存标签。
    bl.append(etag.c_str(), etag.size() + 1);
    emplace_attr(RGW_ATTR_ETAG, std::move(bl));

    // 把启动阶段生成的访问控制策略编码为对象属性。
    policy.encode(aclbl);
    emplace_attr(RGW_ATTR_ACL, std::move(aclbl));

    /* unix attrs */
    // 先更新本地时间和最终大小，使编码的 Unix 状态与本次写入一致。
    rgw_fh->set_mtime(real_clock::to_timespec(appx_t));
    rgw_fh->set_ctime(real_clock::to_timespec(appx_t));
    rgw_fh->set_size(bytes_written);
    // 分别编码句柄键和状态，再移入本次提交的属性集合。
    rgw_fh->encode_attrs(ux_key, ux_attrs);

    emplace_attr(RGW_ATTR_UNIX_KEY1, std::move(ux_key));
    emplace_attr(RGW_ATTR_UNIX1, std::move(ux_attrs));

    // 逐项追加通用请求属性，字符串值包含末尾空字符。
    for (iter = state->generic_attrs.begin(); iter != state->generic_attrs.end();
	 ++iter) {
      buffer::list& attrbl = attrs[iter->first];
      const string& val = iter->second;
      attrbl.append(val.c_str(), val.size() + 1);
    }

    // 合并请求元数据，失败会直接跳到统计出口，绕过下方的快照恢复。
    op_ret = rgw_get_request_metadata(this, state->cct, state->info, attrs);
    if (op_ret < 0) {
      goto done;
    }
    // 将可选的到期删除时间编码到对象属性中。
    encode_delete_at_attr(delete_at, attrs);

    /* Add a custom metadata to expose the information whether an object
     * is an SLO or not. Appending the attribute must be performed AFTER
     * processing any input from user in order to prohibit overwriting. */
    // 静态大对象标识在用户属性之后添加，正常连续写启动时已排除此类型。
    if (unlikely(!! slo_info)) {
      buffer::list slo_userindicator_bl;
      using ceph::encode;
      encode("True", slo_userindicator_bl);
      emplace_attr(RGW_ATTR_SLO_UINDICATOR, std::move(slo_userindicator_bl));
    }

    // RADOS 驱动在此排空在途写、提交对象头并发起桶索引完成操作，索引回调可以稍后到达。
    op_ret = processor->complete(state->obj_size, etag, &mtime, real_time(), attrs,
                                 rgw::cksum::no_cksum, (delete_at ? *delete_at : real_time()),
				 if_match, if_nomatch, nullptr, nullptr, nullptr,
				 rctx, rgw::sal::FLAG_LOG_OP);
    // 只有完成调用返回非零才进入此处的本地属性恢复。
    if (op_ret != 0) {
      /* revert attr updates */
      // 恢复收尾前的两个时间和大小，不能据此推断后端对象已回滚。
      rgw_fh->set_mtime(omtime);
      rgw_fh->set_ctime(octime);
      rgw_fh->set_size(osize);
    }

  done:
    // 成功与失败都统计从请求开始到收尾的耗时，并返回当前操作结果。
    rgw::op_counters::tinc(counters, l_rgw_op_put_obj_lat, state->time_elapsed());
    return op_ret;
  } /* exec_finish */

} /* namespace rgw */

/* librgw */
extern "C" {

// 按调用方提供的非空指针分别返回文件接口版本分量。
void rgwfile_version(int *major, int *minor, int *extra)
{
  if (major)
    *major = LIBRGW_FILE_VER_MAJOR;
  if (minor)
    *minor = LIBRGW_FILE_VER_MINOR;
  if (extra)
    *extra = LIBRGW_FILE_VER_EXTRA;
}

/*
 attach rgw namespace
*/
  // 从命名空间根挂载，为当前用户建立独立文件系统实例。
  int rgw_mount(librgw_t rgw, const char *uid, const char *acc_key,
		const char *sec_key, struct rgw_fs **rgw_fs,
		uint32_t flags)
{
  int rc = 0;

  /* stash access data for "mount" */
  // 固定以斜杠作为根路径，把访问凭据交给新实例。
  RGWLibFS* new_fs = new RGWLibFS(static_cast<CephContext*>(rgw), uid, acc_key,
				  sec_key, "/");
  ceph_assert(new_fs);

  const DoutPrefix dp(g_rgwlib->get_driver()->ctx(), dout_subsys, "rgw mount: ");
  // 通过当前存储驱动验证挂载身份。
  rc = new_fs->authorize(&dp, g_rgwlib->get_driver());
  // 授权失败时销毁未注册实例，并统一返回参数错误。
  if (rc != 0) {
    delete new_fs;
    return -EINVAL;
  }

  /* register fs for shared gc */
  // 只有授权成功的挂载才加入共享的目录过期扫描。
  g_rgwlib->get_fe()->get_process()->register_fs(new_fs);

  // 将库上下文保存在对外结构中，再把挂载指针交给调用方。
  struct rgw_fs *fs = new_fs->get_fs();
  fs->rgw = rgw;

  /* XXX we no longer assume "/" is unique, but we aren't tracking the
   * roots atm */

  *rgw_fs = fs;

  return 0;
}

// 允许调用方指定挂载根路径，其余注册流程与根挂载相同。
int rgw_mount2(librgw_t rgw, const char *uid, const char *acc_key,
               const char *sec_key, const char *root, struct rgw_fs **rgw_fs,
               uint32_t flags)
{
  int rc = 0;

  /* if the config has no value for path/root, choose "/" */
  RGWLibFS* new_fs{nullptr};
  // 只有非空指针指向空字符串时才替换为默认根路径。
  if(root &&
     (!strcmp(root, ""))) {
    /* stash access data for "mount" */
    new_fs = new RGWLibFS(
      static_cast<CephContext*>(rgw), uid, acc_key, sec_key, "/");
  }
  else {
    /* stash access data for "mount" */
    // 其他情况直接传递 root，包括空指针。
    new_fs = new RGWLibFS(
      static_cast<CephContext*>(rgw), uid, acc_key, sec_key, root);
  }

  ceph_assert(new_fs); /* should we be using ceph_assert? */

  const DoutPrefix dp(g_rgwlib->get_driver()->ctx(), dout_subsys, "rgw mount2: ");
  // 在公布自定义根挂载之前验证用户凭据。
  rc = new_fs->authorize(&dp, g_rgwlib->get_driver());
  // 验证未通过时释放新实例，不写入输出指针。
  if (rc != 0) {
    delete new_fs;
    return -EINVAL;
  }

  /* register fs for shared gc */
  // 向前端进程登记此挂载，使目录事件能够参与共享回收。
  g_rgwlib->get_fe()->get_process()->register_fs(new_fs);

  // 绑定原库上下文，返回由挂载实例持有的公开结构。
  struct rgw_fs *fs = new_fs->get_fs();
  fs->rgw = rgw;

  /* XXX we no longer assume "/" is unique, but we aren't tracking the
   * roots atm */

  *rgw_fs = fs;

  return 0;
}

/*
 register invalidate callbacks
*/
// 为指定挂载保存句柄失效通知函数及调用方上下文。
int rgw_register_invalidate(struct rgw_fs *rgw_fs, rgw_fh_callback_t cb,
			    void *arg, uint32_t flags)

{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  // 后续目录过期处理会通过该挂载找到回调。
  return fs->register_invalidate(cb, arg, flags);
}

/*
 detach rgw namespace
*/
// 卸载时让内部实例撤销注册并释放缓存引用。
int rgw_umount(struct rgw_fs *rgw_fs, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  // 关闭可能释放实例，后续不再访问挂载结构。
  fs->close();
  return 0;
}

/*
  get filesystem attributes
*/
// 用集群容量和对象统计填充文件系统空间信息。
int rgw_statfs(struct rgw_fs *rgw_fs,
	       struct rgw_file_handle *parent_fh,
	       struct rgw_statvfs *vfs_st, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  struct rados_cluster_stat_t stats;

  // 统计按当前挂载身份请求，范围不由传入的父目录限定。
  RGWGetClusterStatReq req(fs->get_context(),
			   g_rgwlib->get_driver()->get_user(fs->get_user()->user_id),
			   stats);
  // 前端将统计结果写入局部结构，失败时不填充输出。
  int rc = g_rgwlib->get_fe()->execute_req(&req);
  if (rc < 0) {
    lderr(fs->get_context()) << "ERROR: getting total cluster usage"
                             << cpp_strerror(-rc) << dendl;
    return rc;
  }

  //Set block size to 1M.
  // 块和基本分配单位均按二的二十次方字节报告。
  constexpr uint32_t CEPH_BLOCK_SHIFT = 20;
  vfs_st->f_bsize = 1 << CEPH_BLOCK_SHIFT;
  vfs_st->f_frsize = 1 << CEPH_BLOCK_SHIFT;
  // 将 KiB 右移十位换成整 MiB 块，剩余和可用使用同一数值。
  vfs_st->f_blocks = stats.kb >> (CEPH_BLOCK_SHIFT - 10);
  vfs_st->f_bfree = stats.kb_avail >> (CEPH_BLOCK_SHIFT - 10);
  vfs_st->f_bavail = stats.kb_avail >> (CEPH_BLOCK_SHIFT - 10);
  // 以对象数代替文件数，空闲文件数用全一值表示未知。
  vfs_st->f_files = stats.num_objects;
  vfs_st->f_ffree = -1;
  // 标识的两个分量都取自同一挂载实例。
  vfs_st->f_fsid[0] = fs->get_fsid();
  vfs_st->f_fsid[1] = fs->get_fsid();
  vfs_st->f_flag = 0;
  // 这里公布的上限不替代创建时对完整对象键的长度校验。
  vfs_st->f_namemax = 4096;
  return 0;
}

/*
  generic create -- create an empty regular file
*/
// 从公开父句柄创建空文件，并按结果返回新句柄引用。
int rgw_create(struct rgw_fs *rgw_fs, struct rgw_file_handle *parent_fh,
	       const char *name, struct stat *st, uint32_t mask,
	       struct rgw_file_handle **fh, uint32_t posix_flags,
	       uint32_t flags)
{
  using std::get;

  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* parent = get_rgwfh(parent_fh);

  // 根下只允许桶名，缺少父句柄或父项为文件时也拒绝创建。
  if ((! parent) ||
      (parent->is_root()) ||
      (parent->is_file())) {
    /* bad parent */
    return -EINVAL;
  }

  // 传递初始属性和掩码，此入口未将 POSIX 打开标志用于创建。
  MkObjResult fhr = fs->create(parent, name, st, mask, flags);
  RGWFileHandle *nfh = get<0>(fhr); // nullptr if !success

  // 取得内部句柄才写输出指针，操作状态由结果第二项返回。
  if (nfh)
    *fh = nfh->get_fh();

  return get<1>(fhr);
} /* rgw_create */

/*
  create a symbolic link
 */
// 在桶内创建符号链接，分开传入链接名字和目标路径。
int rgw_symlink(struct rgw_fs *rgw_fs, struct rgw_file_handle *parent_fh,
        const char *name, const char *link_path, struct stat *st, uint32_t mask,
        struct rgw_file_handle **fh, uint32_t posix_flags,
        uint32_t flags)
{
  using std::get;

  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* parent = get_rgwfh(parent_fh);

  // 缺少父项、父项是根或普通文件时无法创建链接。
  if ((! parent) ||
      (parent->is_root()) ||
      (parent->is_file())) {
    /* bad parent */
    return -EINVAL;
  }

  // 将目标路径交给内部实现写成链接正文。
  MkObjResult fhr = fs->symlink(parent, name, link_path, st, mask, flags);
  RGWFileHandle *nfh = get<0>(fhr); // nullptr if !success

  // 仅在返回了链接句柄时才更新调用方输出。
  if (nfh)
    *fh = nfh->get_fh();

  return get<1>(fhr);
} /* rgw_symlink */

/*
  create a new directory
*/
// 通过父目录位置决定创建桶还是桶内目录。
int rgw_mkdir(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *parent_fh,
	      const char *name, struct stat *st, uint32_t mask,
	      struct rgw_file_handle **fh, uint32_t flags)
{
  using std::get;

  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* parent = get_rgwfh(parent_fh);

  // 此入口仅拒绝缺失的父句柄，允许以根作为父目录。
  if (! parent) {
    /* bad parent */
    return -EINVAL;
  }

  // 将目录初始属性与掩码一同传给创建路径。
  MkObjResult fhr = fs->mkdir(parent, name, st, mask, flags);
  RGWFileHandle *nfh = get<0>(fhr); // nullptr if !success

  // 成功取得目录引用时才交出公开句柄。
  if (nfh)
    *fh = nfh->get_fh();

  return get<1>(fhr);
} /* rgw_mkdir */

/*
  rename object
*/
// 用两侧的父目录和子名描述一次文件改名。
int rgw_rename(struct rgw_fs *rgw_fs,
	       struct rgw_file_handle *src, const char* src_name,
	       struct rgw_file_handle *dst, const char* dst_name,
	       uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);

  // 两个公开句柄都表示父目录，具体源文件由内部按名查找。
  RGWFileHandle* src_fh = get_rgwfh(src);
  RGWFileHandle* dst_fh = get_rgwfh(dst);

  // 直接返回复制及删除流程的最终状态。
  return fs->rename(src_fh, dst_fh, src_name, dst_name);
}

/*
  remove file or directory
*/
// 按父目录和子名删除条目，不接管调用者的父目录锁。
int rgw_unlink(struct rgw_fs *rgw_fs, struct rgw_file_handle *parent_fh,
	       const char *name, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* parent = get_rgwfh(parent_fh);

  // 采用普通删除模式，由内部自行查找和锁定子句柄。
  return fs->unlink(parent, name);
}

/*
  lookup object by name (POSIX style)
*/
// 在给定目录下解析一个名字，按位置和提示选择桶查询或对象查找。
int rgw_lookup(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *parent_fh, const char* path,
	      struct rgw_file_handle **fh,
	      struct stat *st, uint32_t mask, uint32_t flags)
{
  //CephContext* cct = static_cast<CephContext*>(rgw_fs->rgw);
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);

  RGWFileHandle* parent = get_rgwfh(parent_fh);
  // 只有有效目录才能作为相对查找起点。
  if ((! parent) ||
      (! parent->is_dir())) {
    /* bad parent */
    return -EINVAL;
  }

  RGWFileHandle* rgw_fh;
  LookupFHResult fhr;

  // 根下普通名字解释为桶，特殊路径直接复用根句柄。
  if (parent->is_root()) {
    /* special: parent lookup--note lack of ref()! */
    // 根上的双点和斜杠都指回自身，此处没有增加引用。
    if (unlikely((strcmp(path, "..") == 0) ||
		 (strcmp(path, "/") == 0))) {
      rgw_fh = parent;
    } else {
      RGWLibFS::BucketStats bstat;
      // 向后端查询桶并恢复属性，未取得句柄统一报不存在。
      fhr = fs->stat_bucket(parent, path, bstat, RGWFileHandle::FLAG_NONE);
      rgw_fh = get<0>(fhr);
      if (! rgw_fh)
	return -ENOENT;
    }
  } else {
    /* special: after readdir--note extra ref()! */
    // 非根双点分支也直接使用传入的目录句柄，没有再取其父指针。
    if (unlikely((strcmp(path, "..") == 0))) {
      rgw_fh = parent;
      lsubdout(fs->get_context(), rgw, 17)
	<< __func__ << " BANG"<< *rgw_fh
	<< dendl;
      // 为返回给调用者的目录句柄另取引用。
      fs->ref(rgw_fh);
    } else {
      // 从查找标志提取类型提示，用于跳过不必要的对象探测。
      enum rgw_fh_type fh_type = fh_type_of(flags);

      // 列举回调允许沿用前缀匹配，其他查找要求列表结果精确匹配。
      uint32_t sl_flags = (flags & RGW_LOOKUP_FLAG_RCB)
	? RGWFileHandle::FLAG_IN_CB
	: RGWFileHandle::FLAG_EXACT_MATCH;

      // 快速属性配置决定能否省去逐项元数据请求。
      bool fast_attrs= fs->get_context()->_conf->rgw_nfs_s3_fast_attrs;

      // 只有列举回调并开启快速属性时才直接采用调用者提供的状态。
      if ((flags & RGW_LOOKUP_FLAG_RCB) && fast_attrs) {
	/* FAKE STAT--this should mean, interpolate special
	 * owner, group, and perms masks */
	// 在这个分支中 stat 结构是构造句柄的输入。
	fhr = fs->fake_leaf(parent, path, fh_type, st, mask, sl_flags);
      } else {
	// 已知目录类型并启用快速属性时优先走本地句柄表。
	if ((fh_type == RGW_FS_TYPE_DIRECTORY) && fast_attrs) {
	  /* trust cached dir, if present */
	  // 按名查找也可能分配句柄，因此返回非空不足以证明标记对象存在。
	  fhr = fs->lookup_fh(parent, path, RGWFileHandle::FLAG_DIRECTORY);
	  // 取得句柄便跳过后端属性读取。
	  if (get<0>(fhr)) {
	    rgw_fh = get<0>(fhr);
	    goto done;
	  }
	}
	// 其余情况按文件键、目录键和列表前缀依次探测。
	fhr = fs->stat_leaf(parent, path, fh_type, sl_flags);
      }
      // 后端未返回句柄时，由创建标志决定能否仅建立本地条目。
      if (! get<0>(fhr)) {
	// 未要求创建就报告不存在。
	if (! (flags & RGW_LOOKUP_FLAG_CREATE))
	  return -ENOENT;
	else
	  // 这里只构造句柄，没有向桶写入正文或索引。
	  fhr = fs->lookup_fh(parent, path, RGWFileHandle::FLAG_CREATE);
      }
      rgw_fh = get<0>(fhr);
    }
  } /* !root */

done:
  // 将内部对象嵌入的公开句柄地址交给调用方。
  struct rgw_file_handle *rfh = rgw_fh->get_fh();
  *fh = rfh;

  return 0;
} /* rgw_lookup */

/*
  lookup object by handle (NFS style)
*/
// 用桶与对象的句柄键查找本地实例，不重新按路径探测存储。
int rgw_lookup_handle(struct rgw_fs *rgw_fs, struct rgw_fh_hk *fh_hk,
		      struct rgw_file_handle **fh, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);

  // 挂载已关闭或缓存中没有可用句柄时查找可返回空。
  RGWFileHandle* rgw_fh = fs->lookup_handle(*fh_hk);
  // 未命中直接报告不存在，不凭哈希反推路径。
  if (! rgw_fh) {
    /* not found */
    return -ENOENT;
  }

  // 成功时返回内部句柄对应的公开视图。
  struct rgw_file_handle *rfh = rgw_fh->get_fh();
  *fh = rfh;

  return 0;
}

/*
 * release file handle
 */
// 归还调用方持有的一次句柄引用。
int rgw_fh_rele(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  lsubdout(fs->get_context(), rgw, 17)
    << __func__ << " " << *rgw_fh
    << dendl;

  // 普通句柄交由所属挂载的 LRU 管理，挂载根在内部特殊处理。
  fs->unref(rgw_fh);
  return 0;
}

/*
   get unix attributes for object
*/
// 读取句柄缓存中的 Unix 状态。
int rgw_getattr(struct rgw_fs *rgw_fs,
		struct rgw_file_handle *fh, struct stat *st, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 由内部实现判断旧文件句柄是否已失效。
  return fs->getattr(rgw_fh, st);
}

/*
  set unix attributes for object
*/
// 对句柄应用调用方选中的 Unix 属性。
int rgw_setattr(struct rgw_fs *rgw_fs,
		struct rgw_file_handle *fh, struct stat *st,
		uint32_t mask, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 掩码限定要修改的字段，存储更新结果直接返回。
  return fs->setattr(rgw_fh, st, mask, flags);
}

/*
   truncate file
*/
// 当前截断接口直接返回成功，未按 size 改写对象或本地长度。
int rgw_truncate(struct rgw_fs *rgw_fs,
		 struct rgw_file_handle *fh, uint64_t size, uint32_t flags)
{
  return 0;
}

/*
   open file
*/
// 打开普通文件并记录是否采用无状态写入方式。
int rgw_open(struct rgw_fs *rgw_fs,
	     struct rgw_file_handle *fh, uint32_t posix_flags, uint32_t flags)
{
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  /* XXX
   * need to track specific opens--at least read opens and
   * a write open;  we need to know when a write open is returned,
   * that closes a write transaction
   *
   * for now, we will support single-open only, it's preferable to
   * anything we can otherwise do without access to the NFS state
   */
  // 非普通文件统一返回目录错误。
  if (! rgw_fh->is_file())
    return -EISDIR;

  // 仅传入库标志，内部加锁检查单次打开约束并记录 V3 模式。
  return rgw_fh->open(flags);
}

/*
   close file
*/
// 关闭时完成活动写请求，并按标志决定是否同时释放引用。
int rgw_close(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *fh, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);
  // 先保存收尾结果，避免归还引用后再访问句柄。
  int rc = rgw_fh->close(/* XXX */);

  // 即使写入失败，只要请求释放就归还句柄引用。
  if (flags & RGW_CLOSE_FLAG_RELE)
    fs->unref(rgw_fh);

  return rc;
}

// 从数值形式的目录位置继续列举，通过回调交付条目。
int rgw_readdir(struct rgw_fs *rgw_fs,
		struct rgw_file_handle *parent_fh, uint64_t *offset,
		rgw_readdir_cb rcb, void *cb_arg, bool *eof,
		uint32_t flags)
{
  RGWFileHandle* parent = get_rgwfh(parent_fh);
  // 缺少目录句柄时无法解释续读位置。
  if (! parent) {
    /* bad parent */
    return -EINVAL;
  }

  lsubdout(parent->get_fs()->get_context(), rgw, 15)
    << __func__
    << " offset=" << *offset
    << dendl;

  // 首次列举且要求点目录时才合成两个特殊条目。
  if ((*offset == 0) &&
      (flags & RGW_READDIR_FLAG_DOTDOT)) {
    /* send '.' and '..' with their NFS-defined offsets */
    // 保留位置一和二给当前目录与父目录，这两次回调不检查停止位。
    rcb(".", cb_arg, 1, nullptr, 0, RGW_LOOKUP_FLAG_DIR);
    rcb("..", cb_arg, 2, nullptr, 0, RGW_LOOKUP_FLAG_DIR);
  }

  // 将原偏移指针交给实际列表请求，以便回填续读位置。
  int rc = parent->readdir(rcb, cb_arg, offset, eof, flags);
  return rc;
} /* rgw_readdir */

/* enumeration continuing from name */
// 用上次返回的名称作为续读标记列举目录。
int rgw_readdir2(struct rgw_fs *rgw_fs,
		 struct rgw_file_handle *parent_fh, const char *name,
		 rgw_readdir_cb rcb, void *cb_arg, bool *eof,
		 uint32_t flags)
{
  RGWFileHandle* parent = get_rgwfh(parent_fh);
  // 名字标记必须与一个有效的父句柄配合使用。
  if (! parent) {
    /* bad parent */
    return -EINVAL;
  }

  lsubdout(parent->get_fs()->get_context(), rgw, 15)
    << __func__
    << " offset=" << ((name) ? name : "(nil)")
    << dendl;

  // 名称为空指针才是首轮，空字符串不会进入这个分支。
  if ((! name) &&
      (flags & RGW_READDIR_FLAG_DOTDOT)) {
    /* send '.' and '..' with their NFS-defined offsets */
    // 在真实列表之前按约定位置交付点和双点目录项。
    rcb(".", cb_arg, 1, nullptr, 0, RGW_LOOKUP_FLAG_DIR);
    rcb("..", cb_arg, 2, nullptr, 0, RGW_LOOKUP_FLAG_DIR);
  }

  // 保留名称形式的标记，由内部请求选择对应的分页方式。
  int rc = parent->readdir(rcb, cb_arg, name, eof, flags);
  return rc;
} /* rgw_readdir2 */

/* project offset of dirent name */
// 将目录项名称换算为供数值续读使用的位置。
int rgw_dirent_offset(struct rgw_fs *rgw_fs,
		      struct rgw_file_handle *parent_fh,
		      const char *name, int64_t *offset,
		      uint32_t flags)
{
  RGWFileHandle* parent = get_rgwfh(parent_fh);
  // 未给父句柄时不能执行目录类型检查。
  if ((! parent)) {
    /* bad parent */
    return -EINVAL;
  }
  std::string sname{name};
  // 内部按名称字节计算哈希位置，该值不表示文件字节偏移。
  int rc = parent->offset_of(sname, offset, flags);
  return rc;
}

/*
   read data from file
*/
// 从指定字节位置读取普通文件并返回实际读取量。
int rgw_read(struct rgw_fs *rgw_fs,
	     struct rgw_file_handle *fh, uint64_t offset,
	     size_t length, size_t *bytes_read, void *buffer,
	     uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 将调用方缓冲区和容量一并交给范围读请求。
  return fs->read(rgw_fh, offset, length, bytes_read, buffer, flags);
}

/*
   read symbolic link
*/
// 按字节范围读取符号链接保存的目标字符串。
int rgw_readlink(struct rgw_fs *rgw_fs,
	     struct rgw_file_handle *fh, uint64_t offset,
	     size_t length, size_t *bytes_read, void *buffer,
	     uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 交给链接专用入口检查类型和删除状态。
  return fs->readlink(rgw_fh, offset, length, bytes_read, buffer, flags);
}

/*
   write data to file
*/
// 接收一段文件正文，返回本次接收量，最终提交由关闭路径执行。
int rgw_write(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *fh, uint64_t offset,
	      size_t length, size_t *bytes_written, void *buffer,
	      uint32_t flags)
{
  RGWFileHandle* rgw_fh = get_rgwfh(fh);
  int rc;

  // 预先清零输出，使类型检查和打开失败也报告零字节。
  *bytes_written = 0;

  // 只允许普通文件进入连续写路径。
  if (! rgw_fh->is_file())
    return -EISDIR;

  // 已打开时直接续写，未打开时检查是否允许隐式打开。
  if (! rgw_fh->is_open()) {
    // V3 模式缺少显式打开时可在首笔写入建立无状态打开标志。
    if (flags & RGW_OPEN_FLAG_V3) {
      rc = rgw_fh->open(flags);
      // 隐式打开失败就返回原错误，不建立写请求。
      if (!! rc)
	return rc;
    } else
      // 其他模式要求先显式打开文件。
      return -EPERM;
  }

  // 由句柄锁串行化偏移校验、数据移交和定时器延期。
  rc = rgw_fh->write(offset, length, bytes_written, buffer);

  return rc;
}

/*
   read data from file (vector)
*/
// 保存向量读取所需的缓冲区及描述符，当前读取入口未启用填充流程。
class RGWReadV
{
  // 持有各段底层数据，使描述符可借用其地址。
  buffer::list bl;
  // 指向分段描述符数组，不在本成员中单独分配。
  struct rgw_vio* vio;

public:
  // 接管缓冲链并记录调用方传入的描述符位置。
  RGWReadV(buffer::list& _bl, rgw_vio* _vio) : vio(_vio) {
    bl = std::move(_bl);
  }

  // 提供描述符数组首地址供向量接口使用。
  struct rgw_vio* get_vio() { return vio; }

  // 按引用暴露分段信息，避免复制正文。
  const auto& buffers() { return bl.buffers(); }

  // 返回所有缓冲段合计的字节数。
  unsigned /* XXX */ length() { return bl.length(); }

};

// 释放由向量读取上下文持有的缓冲链和整体分配空间。
void rgw_readv_rele(struct rgw_uio *uio, uint32_t flags)
{
  // 从私有槽取回对象，先显式析构再释放原始内存。
  RGWReadV* rdv = static_cast<RGWReadV*>(uio->uio_p1);
  rdv->~RGWReadV();
  ::operator delete(rdv);
}

// 当前启用的向量读取分支只返回成功，没有填充输出向量。
int rgw_readv(struct rgw_fs *rgw_fs,
	      struct rgw_file_handle *fh, rgw_uio *uio, uint32_t flags)
{
#if 0 /* XXX */
  CephContext* cct = static_cast<CephContext*>(rgw_fs->rgw);
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  if (! rgw_fh->is_file())
    return -EINVAL;

  int rc = 0;

  buffer::list bl;
  RGWGetObjRequest req(cct, fs->get_user(), rgw_fh->bucket_name(),
		      rgw_fh->object_name(), uio->uio_offset, uio->uio_resid,
		      bl);
  req.do_hexdump = false;

  rc = g_rgwlib->get_fe()->execute_req(&req);

  if (! rc) {
    RGWReadV* rdv = static_cast<RGWReadV*>(
      ::operator new(sizeof(RGWReadV) +
		    (bl.buffers().size() * sizeof(struct rgw_vio))));

    (void) new (rdv)
      RGWReadV(bl, reinterpret_cast<rgw_vio*>(rdv+sizeof(RGWReadV)));

    uio->uio_p1 = rdv;
    uio->uio_cnt = rdv->buffers().size();
    uio->uio_resid = rdv->length();
    uio->uio_vio = rdv->get_vio();
    uio->uio_rele = rgw_readv_rele;

    int ix = 0;
    auto& buffers = rdv->buffers();
    for (auto& bp : buffers) {
      rgw_vio *vio = &(uio->uio_vio[ix]);
      vio->vio_base = const_cast<char*>(bp.c_str());
      vio->vio_len = bp.length();
      vio->vio_u1 = nullptr;
      vio->vio_p1 = nullptr;
      ++ix;
    }
  }

  return rc;
#else
  return 0;
#endif
}

/*
   write data to file (vector)
*/
// 向量写入口直接返回不支持，下方拼接正文和 PUT 的代码不可达。
int rgw_writev(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
	      rgw_uio *uio, uint32_t flags)
{

  // not supported - rest of function is ignored
  return -ENOTSUP;

  CephContext* cct = static_cast<CephContext*>(rgw_fs->rgw);
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  if (! rgw_fh->is_file())
    return -EINVAL;

  buffer::list bl;
  for (unsigned int ix = 0; ix < uio->uio_cnt; ++ix) {
    rgw_vio *vio = &(uio->uio_vio[ix]);
    bl.push_back(
      buffer::create_static(vio->vio_len,
			    static_cast<char*>(vio->vio_base)));
  }

  std::string oname = rgw_fh->relative_object_name();
  RGWPutObjRequest req(cct, g_rgwlib->get_driver()->get_user(fs->get_user()->user_id),
		       rgw_fh->bucket_name(), oname, bl);

  int rc = g_rgwlib->get_fe()->execute_req(&req);

  /* XXX update size (in request) */

  return rc;
}

/*
   sync written data
*/
// 此同步接口直接返回成功，不会调用写入器的完成操作。
int rgw_fsync(struct rgw_fs *rgw_fs, struct rgw_file_handle *handle,
	      uint32_t flags)
{
  return 0;
}

// 将范围提交请求转给文件句柄，当前实现只应答成功。
int rgw_commit(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
	       uint64_t offset, uint64_t length, uint32_t flags)
{
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 传递偏移和长度不会提前结束活动写入，仍由关闭或定时器收尾。
  return rgw_fh->commit(offset, length, RGWFileHandle::FLAG_NONE);
}

/*
  extended attributes
 */

// 按调用方提供的键列表读取扩展属性。
int rgw_getxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		  rgw_xattrlist *attrs, rgw_getxattr_cb cb, void *cb_arg,
		  uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 将回调及其上下文传给内部实现，逐个交付存在的键值。
  return fs->getxattrs(rgw_fh, attrs, cb, cb_arg, flags);
}

// 枚举可公开的扩展属性名，当前不按过滤前缀筛选。
int rgw_lsxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		 rgw_xattrstr *filter_prefix /* ignored */,
		 rgw_getxattr_cb cb, void *cb_arg, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 内部枚举通过回调的停止位判断是否提前结束。
  return fs->lsxattrs(rgw_fh, filter_prefix, cb, cb_arg, flags);
}

// 将一组文件扩展属性写入对象的用户元数据。
int rgw_setxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		  rgw_xattrlist *attrs, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 内部负责过滤空键和受保护的公开键，再批量提交。
  return fs->setxattrs(rgw_fh, attrs, flags);
}

// 从目标对象删除指定的用户扩展属性。
int rgw_rmxattrs(struct rgw_fs *rgw_fs, struct rgw_file_handle *fh,
		 rgw_xattrlist *attrs, uint32_t flags)
{
  RGWLibFS *fs = static_cast<RGWLibFS*>(rgw_fs->fs_private);
  RGWFileHandle* rgw_fh = get_rgwfh(fh);

  // 内部按键名构造删除集合并返回存储请求状态。
  return fs->rmxattrs(rgw_fh, attrs, flags);
}

} /* extern "C" */
