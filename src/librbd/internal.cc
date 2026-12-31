// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/int_types.h"

#include <errno.h>
#include <limits.h>

#include "include/types.h"
#include "include/random.h"
#include "include/uuid.h"
#include "common/ceph_context.h"
#include "common/Cond.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/Throttle.h"
#include "common/event_socket.h"
#include "common/perf_counters.h"
#include "osdc/Striper.h"
#include "include/stringify.h"

#include "cls/lock/cls_lock_client.h"
#include "cls/rbd/cls_rbd.h"
#include "cls/rbd/cls_rbd_types.h"
#include "cls/rbd/cls_rbd_client.h"
#include "cls/journal/cls_journal_types.h"
#include "cls/journal/cls_journal_client.h"

#include "librbd/AsioEngine.h"
#include "librbd/ExclusiveLock.h"
#include "librbd/ImageCtx.h"
#include "librbd/ImageState.h"
#include "librbd/internal.h"
#include "librbd/Journal.h"
#include "librbd/ObjectMap.h"
#include "librbd/Operations.h"
#include "librbd/PluginRegistry.h"
#include "librbd/Types.h"
#include "librbd/Utils.h"
#include "librbd/api/Config.h"
#include "librbd/api/Image.h"
#include "librbd/api/Io.h"
#include "librbd/cache/Utils.h"
#include "librbd/exclusive_lock/StandardPolicy.h"
#include "librbd/exclusive_lock/TransientPolicy.h"
#include "librbd/deep_copy/MetadataCopyRequest.h"
#include "librbd/image/CloneRequest.h"
#include "librbd/image/CreateRequest.h"
#include "librbd/image/GetMetadataRequest.h"
#include "librbd/image/Types.h"
#include "librbd/io/AioCompletion.h"
#include "librbd/io/ImageDispatchSpec.h"
#include "librbd/io/ImageDispatcherInterface.h"
#include "librbd/io/ObjectDispatcherInterface.h"
#include "librbd/io/ObjectRequest.h"
#include "librbd/io/ReadResult.h"
#include "librbd/journal/Types.h"
#include "librbd/managed_lock/Types.h"
#include "librbd/mirror/EnableRequest.h"
#include "librbd/operation/TrimRequest.h"

#include "journal/Journaler.h"

#include <boost/scope_exit.hpp>
#include "include/ceph_assert.h"

#include <shared_mutex> // for std::shared_lock
#include <variant>

#define dout_subsys ceph_subsys_rbd
#undef dout_prefix
#define dout_prefix *_dout << "librbd: "

#define rbd_howmany(x, y)  (((x) + (y) - 1) / (y))

using std::istringstream;
using std::map;
using std::pair;
using std::set;
using std::string;
using std::vector;
// list binds to list() here, so std::list is explicitly used below

using ceph::bufferlist;
using librados::snap_t;
using librados::IoCtx;
using librados::Rados;

namespace librbd {

namespace {

// 旧版创建在登记名称之前检查池能否使用自管理快照。
int validate_pool(IoCtx &io_ctx, CephContext *cct) {
  // 关闭池校验时连目录探测也跳过。
  if (!cct->_conf.get_val<bool>("rbd_validate_pool")) {
    return 0;
  }

  // 只检查目录对象是否存在，无需读取大小或时间。
  int r = io_ctx.stat(RBD_DIRECTORY, NULL, NULL);
  // 已有目录就沿用现有池状态，不再申请快照编号。
  if (r == 0) {
    return 0;
  // 只有目录不存在才继续探测，权限等错误直接交给创建方。
  } else if (r < 0 && r != -ENOENT) {
    lderr(cct) << "failed to stat RBD directory: " << cpp_strerror(r) << dendl;
    return r;
  }

  // allocate a self-managed snapshot id if this a new pool to force
  // self-managed snapshot mode
  uint64_t snap_id;
  // 首次分配编号会使新池进入自管理快照模式。
  r = io_ctx.selfmanaged_snap_create(&snap_id);
  // 池不接受该快照模式时终止创建。
  if (r == -EINVAL) {
    lderr(cct) << "pool not configured for self-managed RBD snapshot support"
               << dendl;
    return r;
  // 其他分配失败也不能当作校验通过。
  } else if (r < 0) {
    lderr(cct) << "failed to allocate self-managed snapshot: "
               << cpp_strerror(r) << dendl;
    return r;
  }

  // 探测无需保留快照编号，释放它不会撤销池模式。
  r = io_ctx.selfmanaged_snap_remove(snap_id);
  // 回收失败只记录，仍允许接下来登记镜像。
  if (r < 0) {
    lderr(cct) << "failed to release self-managed snapshot " << snap_id
               << ": " << cpp_strerror(r) << dendl;
  }
  return 0;
}

} // anonymous namespace

  // 按名称探测两种格式，成功时可选返回命中对象的大小。
  int detect_format(IoCtx &io_ctx, const string &name,
		    bool *old_format, uint64_t *size)
  {
    CephContext *cct = (CephContext *)io_ctx.cct();
    // 输出指针可为空，初值只代表先尝试旧版头。
    if (old_format)
      *old_format = true;
    // 旧版以名称直接定位头对象，若命中则优先采用旧格式。
    int r = io_ctx.stat(util::old_header_name(name), size, NULL);
    // 仅旧头缺失才改查新版，避免掩盖旧头访问错误。
    if (r == -ENOENT) {
      if (old_format)
	*old_format = false;
      // 新版按名称找到的是标识对象，其长度不能当作镜像容量。
      r = io_ctx.stat(util::id_obj_name(name), size, NULL);
      // 两次都未找到时，创建方据此判定名称可用。
      if (r < 0)
	return r;
    // 旧头访问失败时不能依据预填的格式标志判断镜像存在。
    } else if (r < 0) {
      return r;
    }

    ldout(cct, 20) << "detect format of " << name << " : "
		   << (old_format ? (*old_format ? "old" : "new") :
		       "don't care")  << dendl;
    return 0;
  }

  // 用父池哨兵和重叠边界判断给定位置是否满足父镜像条件。
  bool has_parent(int64_t parent_pool_id, uint64_t off, uint64_t overlap)
  {
    // 等于边界也返回真，不能据此推断还有一个字节可读。
    return (parent_pool_id != -1 && off <= overlap);
  }

  // 在内存中组装旧版固定头，由创建方负责写入头对象。
  void init_rbd_header(struct rbd_obj_header_ondisk& ondisk,
		       uint64_t size, int order, uint64_t bid)
  {
    // 将客户端实例编号拆成两个十六进制字段用于数据对象前缀。
    uint32_t hi = bid >> 32;
    uint32_t lo = bid & 0xFFFFFFFF;
    // 再加随机字段，区分同一实例创建的不同镜像。
    uint32_t extra = ceph::util::generate_random_number<uint32_t>();
    // FIPS zeroization audit 20191117: this memset is not security related.
    // 清零整个结构，避免固定长度字段的未用部分带入旧内容。
    memset(&ondisk, 0, sizeof(ondisk));

    // 写入识别旧头所需的文本、签名和格式版本。
    memcpy(&ondisk.text, RBD_HEADER_TEXT, sizeof(RBD_HEADER_TEXT));
    memcpy(&ondisk.signature, RBD_HEADER_SIGNATURE,
	   sizeof(RBD_HEADER_SIGNATURE));
    memcpy(&ondisk.version, RBD_HEADER_VERSION, sizeof(RBD_HEADER_VERSION));

    // 数据对象沿用此前缀，具体对象序号另行追加。
    snprintf(ondisk.block_name, sizeof(ondisk.block_name), "rb.%x.%x.%x",
	     hi, lo, extra);

    // 容量按字节保存，对象大小则记录为以二为底的指数。
    ondisk.image_size = size;
    ondisk.options.order = order;
    // 新头默认不启用旧版加密和压缩。
    ondisk.options.crypt_type = RBD_CRYPT_NONE;
    ondisk.options.comp_type = RBD_COMP_NONE;
    // 空镜像头尚无快照记录，序列号和名称区长度均从零开始。
    ondisk.snap_seq = 0;
    ondisk.snap_count = 0;
    ondisk.reserved = 0;
    ondisk.snap_names_len = 0;
  }

  // 将当前数据区和条带布局换算为对外信息，函数未按传入长度裁剪结构。
  void image_info(ImageCtx *ictx, image_info_t& info, size_t infosize)
  {
    int obj_order = ictx->order;
    {
      // 共享持锁读取当前快照对应的容量，避免与切换快照或调整大小交错。
      std::shared_lock locker{ictx->image_lock};
      // 只报告数据区字节数，排除加密头区域。
      info.size = ictx->get_area_size(io::ImageArea::DATA);
    }
    // 对象大小为二的指定次幂，单位为字节。
    info.obj_size = 1ULL << obj_order;
    // 由条带布局计算覆盖该容量所需的对象数，不查询实际分配情况。
    info.num_objs = Striper::get_num_objects(ictx->layout, info.size);
    info.order = obj_order;
    // 输出前缀受固定数组限制，截断时也要保留字符串结束符。
    strncpy(info.block_name_prefix, ictx->object_prefix.c_str(),
            RBD_MAX_BLOCK_NAME_SIZE);
    info.block_name_prefix[RBD_MAX_BLOCK_NAME_SIZE - 1] = '\0';

    // clear deprecated fields
    // 旧父镜像字段固定返回无父池和空名称。
    info.parent_pool = -1L;
    info.parent_name[0] = '\0';
  }

  // 从已知格式的数据对象名解析序号，调用方需保证前缀和后缀有效。
  uint64_t oid_to_object_no(const string& oid, const string& object_prefix)
  {
    istringstream iss(oid);
    // skip object prefix and separator
    // 仅按长度跳过前缀与分隔符，不比较前缀内容。
    iss.ignore(object_prefix.length() + 1);
    uint64_t num;
    // 对象序号采用十六进制，即使后缀仅含数字也按此进制解释。
    iss >> std::hex >> num;
    return num;
  }

  // 分块读完旧版头对象并检查开头的格式标记。
  int read_header_bl(IoCtx& io_ctx, const string& header_oid,
		     bufferlist& header, uint64_t *ver)
  {
    int r;
    uint64_t off = 0;
#define READ_SIZE 4096
    // 从零偏移开始每次最多读四千零九十六字节，整块读满才继续。
    do {
      bufferlist bl;
      // 每次单独发起同步读，跨块没有绑定同一个对象版本。
      r = io_ctx.read(header_oid, bl, READ_SIZE, off);
      // 中途失败直接返回，之前追加的部分仍留在输出中。
      if (r < 0)
	return r;
      // 将本块移入输出链，下一次偏移按实际返回字节数推进。
      header.claim_append(bl);
      off += r;
    } while (r == READ_SIZE);

    // 两种标记等长，后面的最短长度检查才能同时覆盖两次比较。
    static_assert(sizeof(RBD_HEADER_TEXT) == sizeof(RBD_MIGRATE_HEADER_TEXT),
                  "length of rbd headers must be the same");

    // 至少容纳完整标记且匹配普通头或迁移头才可继续解析。
    if (header.length() < sizeof(RBD_HEADER_TEXT) ||
        (memcmp(RBD_HEADER_TEXT, header.c_str(),
                sizeof(RBD_HEADER_TEXT)) != 0 &&
         memcmp(RBD_MIGRATE_HEADER_TEXT, header.c_str(),
                sizeof(RBD_MIGRATE_HEADER_TEXT)) != 0)) {
      CephContext *cct = (CephContext *)io_ctx.cct();
      lderr(cct) << "unrecognized header format" << dendl;
      // 无法识别的头单独返回 ENXIO，与底层读失败区分。
      return -ENXIO;
    }

    // 仅在请求版本时返回该上下文最后一次操作记录的版本。
    if (ver)
      *ver = io_ctx.get_last_version();

    return 0;
  }

  // 从通过格式识别的旧版头中提取定长部分。
  int read_header(IoCtx& io_ctx, const string& header_oid,
		  struct rbd_obj_header_ondisk *header, uint64_t *ver)
  {
    bufferlist header_bl;
    // 先读完整对象并校验标记，读失败时不触碰目标结构。
    int r = read_header_bl(io_ctx, header_oid, header_bl, ver);
    if (r < 0)
      return r;
    // 能识别标记仍可能缺少固定字段，按截断错误处理。
    if (header_bl.length() < (int)sizeof(*header))
      return -EIO;
    // 只复制固定头，不把后面的快照表带入结构。
    memcpy(header, header_bl.c_str(), sizeof(*header));

    return 0;
  }

  // 按旧版目录协议写入以镜像名为键的空值记录。
  int tmap_set(IoCtx& io_ctx, const string& imgname)
  {
    bufferlist cmdbl, emptybl;
    __u8 c = CEPH_OSD_TMAP_SET;
    // 按操作码、名称、空值的顺序编码目录更新命令。
    encode(c, cmdbl);
    encode(imgname, cmdbl);
    encode(emptybl, cmdbl);
    // 目录写入与后续镜像头写入是两次独立操作。
    return io_ctx.tmap_update(RBD_DIRECTORY, cmdbl);
  }

  // 构造按名称删除旧版目录项的命令。
  int tmap_rm(IoCtx& io_ctx, const string& imgname)
  {
    bufferlist cmdbl;
    __u8 c = CEPH_OSD_TMAP_RM;
    // 删除命令只携带操作码和键，无需附带值。
    encode(c, cmdbl);
    encode(imgname, cmdbl);
    // 将目录更新结果交给调用者判断清理是否成功。
    return io_ctx.tmap_update(RBD_DIRECTORY, cmdbl);
  }

  // 单个选项只保存字符串或无符号整数中的一种。
  typedef std::variant<std::string, uint64_t> image_option_value_t;
  // 用公开选项编号索引显式赋值，缺键与写入零值含义不同。
  typedef std::map<int,image_option_value_t> image_options_t;
  // 每个不透明句柄持有一份共享引用，允许多个句柄修改同一张表。
  typedef std::shared_ptr<image_options_t> image_options_ref;

  // 类型标签决定访问选项时允许使用哪个重载。
  enum image_option_type_t {
    // 池名称等文本选项保留原字符串。
    STR,
    // 布局参数、特性掩码和模式都经整数接口传递。
    UINT64,
  };

  // 此表限定支持的键和取值类型，也决定独立复制时遍历哪些选项。
  const std::map<int, image_option_type_t> IMAGE_OPTIONS_TYPE_MAPPING = {
    {RBD_IMAGE_OPTION_FORMAT, UINT64},
    {RBD_IMAGE_OPTION_FEATURES, UINT64},
    {RBD_IMAGE_OPTION_ORDER, UINT64},
    {RBD_IMAGE_OPTION_STRIPE_UNIT, UINT64},
    {RBD_IMAGE_OPTION_STRIPE_COUNT, UINT64},
    {RBD_IMAGE_OPTION_JOURNAL_ORDER, UINT64},
    {RBD_IMAGE_OPTION_JOURNAL_SPLAY_WIDTH, UINT64},
    {RBD_IMAGE_OPTION_JOURNAL_POOL, STR},
    {RBD_IMAGE_OPTION_FEATURES_SET, UINT64},
    {RBD_IMAGE_OPTION_FEATURES_CLEAR, UINT64},
    {RBD_IMAGE_OPTION_DATA_POOL, STR},
    {RBD_IMAGE_OPTION_FLATTEN, UINT64},
    {RBD_IMAGE_OPTION_CLONE_FORMAT, UINT64},
    {RBD_IMAGE_OPTION_MIRROR_IMAGE_MODE, UINT64},
  };

  std::string image_option_name(int optname) {
    switch (optname) {
    case RBD_IMAGE_OPTION_FORMAT:
      return "format";
    case RBD_IMAGE_OPTION_FEATURES:
      return "features";
    case RBD_IMAGE_OPTION_ORDER:
      return "order";
    case RBD_IMAGE_OPTION_STRIPE_UNIT:
      return "stripe_unit";
    case RBD_IMAGE_OPTION_STRIPE_COUNT:
      return "stripe_count";
    case RBD_IMAGE_OPTION_JOURNAL_ORDER:
      return "journal_order";
    case RBD_IMAGE_OPTION_JOURNAL_SPLAY_WIDTH:
      return "journal_splay_width";
    case RBD_IMAGE_OPTION_JOURNAL_POOL:
      return "journal_pool";
    case RBD_IMAGE_OPTION_FEATURES_SET:
      return "features_set";
    case RBD_IMAGE_OPTION_FEATURES_CLEAR:
      return "features_clear";
    case RBD_IMAGE_OPTION_DATA_POOL:
      return "data_pool";
    case RBD_IMAGE_OPTION_FLATTEN:
      return "flatten";
    case RBD_IMAGE_OPTION_CLONE_FORMAT:
      return "clone_format";
    case RBD_IMAGE_OPTION_MIRROR_IMAGE_MODE:
      return "mirror_image_mode";
    default:
      return "unknown (" + stringify(optname) + ")";
    }
  }

  // 为调用者分配空表和持有它的不透明句柄。
  void image_options_create(rbd_image_options_t* opts)
  {
    image_options_ref* opts_ = new image_options_ref(new image_options_t());

    // 对外返回共享指针自身的地址，销毁时须还原这一层包装。
    *opts = static_cast<rbd_image_options_t>(opts_);
  }

  // 为现有选项增加独立句柄，共享底层内容。
  void image_options_create_ref(rbd_image_options_t* opts,
				rbd_image_options_t orig)
  {
    image_options_ref* orig_ = static_cast<image_options_ref*>(orig);
    // 复制共享指针增加引用计数，不复制键值。
    image_options_ref* opts_ = new image_options_ref(*orig_);

    *opts = static_cast<rbd_image_options_t>(opts_);
  }

  // 逐项复制已赋值的选项，使新表可独立修改。
  void image_options_copy(rbd_image_options_t* opts,
			  const ImageOptions &orig)
  {
    // 新建底层表，后续写入不会回写原句柄。
    image_options_ref* opts_ = new image_options_ref(new image_options_t());

    *opts = static_cast<rbd_image_options_t>(opts_);

    std::string str_val;
    uint64_t uint64_val;
    // 按已知键的类型读取，未设置的键继续保持缺失。
    for (auto &i : IMAGE_OPTIONS_TYPE_MAPPING) {
      switch (i.second) {
      case STR:
	// 读取成功才复制文本，避免复用上一个键留下的字符串。
	if (orig.get(i.first, &str_val) == 0) {
	  image_options_set(*opts, i.first, str_val);
	}
	continue;
      case UINT64:
	// 保留显式设置的零值，以读取结果决定是否写入。
	if (orig.get(i.first, &uint64_val) == 0) {
	  image_options_set(*opts, i.first, uint64_val);
	}
	continue;
      }
    }
  }

  // 销毁句柄时交由共享指针决定是否一并释放选项表。
  void image_options_destroy(rbd_image_options_t opts)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    delete opts_;
  }

  // 通过字符串接口设置已登记的文本选项。
  int image_options_set(rbd_image_options_t opts, int optname,
			const std::string& optval)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    std::map<int, image_option_type_t>::const_iterator i =
      IMAGE_OPTIONS_TYPE_MAPPING.find(optname);

    // 未登记的键和要求整数的键都不得改写表。
    if (i == IMAGE_OPTIONS_TYPE_MAPPING.end() || i->second != STR) {
      return -EINVAL;
    }

    // 插入新键或替换旧文本，共享句柄立即可见。
    (*opts_->get())[optname] = optval;
    return 0;
  }

  // 将数值选项写入共享表，具体取值约束留给使用者。
  int image_options_set(rbd_image_options_t opts, int optname, uint64_t optval)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    std::map<int, image_option_type_t>::const_iterator i =
      IMAGE_OPTIONS_TYPE_MAPPING.find(optname);

    // 拒绝未知键或通过数值接口设置池名称。
    if (i == IMAGE_OPTIONS_TYPE_MAPPING.end() || i->second != UINT64) {
      return -EINVAL;
    }

    // 对已有键覆盖原值，零也作为显式设置保存。
    (*opts_->get())[optname] = optval;
    return 0;
  }

  // 按字符串类型查询选项，分别报告类型错误和缺值。
  int image_options_get(rbd_image_options_t opts, int optname,
			std::string* optval)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    std::map<int, image_option_type_t>::const_iterator i =
      IMAGE_OPTIONS_TYPE_MAPPING.find(optname);

    // 先核对类型，确保后续能按字符串提取变体。
    if (i == IMAGE_OPTIONS_TYPE_MAPPING.end() || i->second != STR) {
      return -EINVAL;
    }

    image_options_t::const_iterator j = (*opts_)->find(optname);

    // 合法键未设置时返回缺失，不向表中插入默认值。
    if (j == (*opts_)->end()) {
      return -ENOENT;
    }

    // 复制文本到输出，调用者无需持有表内引用。
    *optval = std::get<std::string>(j->second);
    return 0;
  }

  // 查询整数选项，让调用方区分缺省值与显式零值。
  int image_options_get(rbd_image_options_t opts, int optname, uint64_t* optval)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    std::map<int, image_option_type_t>::const_iterator i =
      IMAGE_OPTIONS_TYPE_MAPPING.find(optname);

    // 选项不存在于类型表或需要字符串时拒绝数值读取。
    if (i == IMAGE_OPTIONS_TYPE_MAPPING.end() || i->second != UINT64) {
      return -EINVAL;
    }

    image_options_t::const_iterator j = (*opts_)->find(optname);

    // 表内缺键时保持调用者预置的候选值。
    if (j == (*opts_)->end()) {
      return -ENOENT;
    }

    // 仅在找到整数项后覆盖输出。
    *optval = std::get<uint64_t>(j->second);
    return 0;
  }

  // 检查某个合法选项是否已由调用方赋值。
  int image_options_is_set(rbd_image_options_t opts, int optname,
                           bool* is_set)
  {
    // 未知编号是参数错误，不能解释为未设置。
    if (IMAGE_OPTIONS_TYPE_MAPPING.find(optname) ==
          IMAGE_OPTIONS_TYPE_MAPPING.end()) {
      return -EINVAL;
    }

    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);
    // 仅看键是否存在，空串和零值都算已设置。
    *is_set = ((*opts_)->find(optname) != (*opts_)->end());
    return 0;
  }

  // 从共享表撤销一个显式设置。
  int image_options_unset(rbd_image_options_t opts, int optname)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    std::map<int, image_option_type_t>::const_iterator i =
      IMAGE_OPTIONS_TYPE_MAPPING.find(optname);

    // 未登记的键不应通过任何设置接口进入表。
    if (i == IMAGE_OPTIONS_TYPE_MAPPING.end()) {
      ceph_assert((*opts_)->find(optname) == (*opts_)->end());
      return -EINVAL;
    }

    image_options_t::const_iterator j = (*opts_)->find(optname);

    // 已知键尚未赋值时没有可删除的记录。
    if (j == (*opts_)->end()) {
      return -ENOENT;
    }

    // 删除后使用该表的其他句柄也将读到缺键。
    (*opts_)->erase(j);
    return 0;
  }

  // 清除共享表全部记录，保留各个句柄本身。
  void image_options_clear(rbd_image_options_t opts)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    (*opts_)->clear();
  }

  // 检查是否仍有显式选项，无需展开配置默认值。
  bool image_options_is_empty(rbd_image_options_t opts)
  {
    image_options_ref* opts_ = static_cast<image_options_ref*>(opts);

    return (*opts_)->empty();
  }

  // 在默认命名空间中分两步登记旧版镜像名并写入固定头。
  int create_v1(IoCtx& io_ctx, const char *imgname, uint64_t size, int order)
  {
    CephContext *cct = (CephContext *)io_ctx.cct();

    ldout(cct, 20) << __func__ << " "  << &io_ctx << " name = " << imgname
		   << " size = " << size << " order = " << order << dendl;
    // 校验失败时尚未写入目录项，直接返回池错误。
    int r = validate_pool(io_ctx, cct);
    if (r < 0) {
      return r;
    }

    // 旧版格式只允许在空命名空间中创建。
    if (!io_ctx.get_namespace().empty()) {
      lderr(cct) << "attempting to add v1 image to namespace" << dendl;
      return -EINVAL;
    }

    ldout(cct, 2) << "adding rbd image to directory..." << dendl;
    // 先登记名称，若目录更新失败便不创建头对象。
    r = tmap_set(io_ctx, imgname);
    if (r < 0) {
      lderr(cct) << "error adding image to directory: " << cpp_strerror(r)
		 << dendl;
      return r;
    }

    Rados rados(io_ctx);
    // 取当前客户端实例编号作为数据对象前缀的一部分。
    uint64_t bid = rados.get_instance_id();

    ldout(cct, 2) << "creating rbd image..." << dendl;
    struct rbd_obj_header_ondisk header;
    // 结合容量和对象大小指数生成初始无快照的头。
    init_rbd_header(header, size, order, bid);

    bufferlist bl;
    // 按磁盘结构的原始字节组织一次写入。
    bl.append((const char *)&header, sizeof(header));

    // 旧版头由名称定位，从对象偏移零开始写。
    string header_oid = util::old_header_name(imgname);
    r = io_ctx.write(header_oid, bl, bl.length(), 0);
    // 写头失败时目录登记已成功，需尝试撤销。
    if (r < 0) {
      lderr(cct) << "Error writing image header: " << cpp_strerror(r)
		 << dendl;
      // 仅删除本次登记的名称，不执行整镜像删除。
      int remove_r = tmap_rm(io_ctx, imgname);
      // 回滚也失败时可能留下目录项，对外仍返回写头错误。
      if (remove_r < 0) {
	lderr(cct) << "Could not remove image from directory after "
		   << "header creation failed: "
		   << cpp_strerror(remove_r) << dendl;
      }
      return r;
    }

    ldout(cct, 2) << "done." << dendl;
    return 0;
  }

  // 把只提供对象大小指数的创建接口转成选项调用。
  int create(librados::IoCtx& io_ctx, const char *imgname, uint64_t size,
	     int *order)
  {
    // 直接读取调用者的输入，指针必须有效。
    uint64_t order_ = *order;
    ImageOptions opts;

    // 即使传入零也保留该选项，由统一入口选择默认指数。
    int r = opts.set(RBD_IMAGE_OPTION_ORDER, order_);
    ceph_assert(r == 0);

    // 空标识请求自动生成镜像编号，格式由配置决定。
    r = create(io_ctx, imgname, "", size, opts, "", "", false);

    // 即使创建失败也读回当前选项，返回码仍取创建结果。
    int r1 = opts.get(RBD_IMAGE_OPTION_ORDER, &order_);
    ceph_assert(r1 == 0);
    *order = order_;

    return r;
  }

  // 将显式格式、特性和条带布局交给统一创建入口。
  int create(IoCtx& io_ctx, const char *imgname, uint64_t size,
	     bool old_format, uint64_t features, int *order,
	     uint64_t stripe_unit, uint64_t stripe_count)
  {
    // 此重载需要可回写的指数指针，缺失时拒绝创建。
    if (!order)
      return -EINVAL;

    uint64_t order_ = *order;
    // 旧格式布尔值映射到版本一，其他情况用版本二。
    uint64_t format = old_format ? 1 : 2;
    ImageOptions opts;
    int r;

    // 显式提供格式后不再依赖默认格式配置。
    r = opts.set(RBD_IMAGE_OPTION_FORMAT, format);
    ceph_assert(r == 0);
    // 特性按位掩码传递，保留调用者显式指定的零值。
    r = opts.set(RBD_IMAGE_OPTION_FEATURES, features);
    ceph_assert(r == 0);
    // 对象大小以指数传递，零交给后续默认值逻辑。
    r = opts.set(RBD_IMAGE_OPTION_ORDER, order_);
    ceph_assert(r == 0);
    // 条带单元按字节指定，与每组跨越的对象数分开传递。
    r = opts.set(RBD_IMAGE_OPTION_STRIPE_UNIT, stripe_unit);
    ceph_assert(r == 0);
    // 记录条带组宽度，具体布局约束由创建请求核验。
    r = opts.set(RBD_IMAGE_OPTION_STRIPE_COUNT, stripe_count);
    ceph_assert(r == 0);

    // 使用普通创建路径，不预置非主副本身份。
    r = create(io_ctx, imgname, "", size, opts, "", "", false);

    // 将选项中的指数写回，即使创建失败也保留原错误码。
    int r1 = opts.get(RBD_IMAGE_OPTION_ORDER, &order_);
    ceph_assert(r1 == 0);
    *order = order_;

    return r;
  }

  // 统一检查名称和布局，再按格式选择旧头写入或新版异步创建。
  int create(IoCtx& io_ctx, const std::string &image_name,
	     const std::string &image_id, uint64_t size,
	     ImageOptions& opts,
             const std::string &non_primary_global_image_id,
             const std::string &primary_mirror_uuid,
             bool skip_mirror_enable)
  {
    std::string id(image_id);
    // 传入标识为空时基于目标池上下文生成新标识。
    if (id.empty()) {
      id = util::generate_image_id(io_ctx);
    }

    CephContext *cct = (CephContext *)io_ctx.cct();
    uint64_t option;
    // 普通创建不支持解除父子关系，显式设置为零也会被拒绝。
    if (opts.get(RBD_IMAGE_OPTION_FLATTEN, &option) == 0) {
      lderr(cct) << "create does not support 'flatten' image option" << dendl;
      return -EINVAL;
    }
    // 克隆格式只适用于建立父子关系的请求。
    if (opts.get(RBD_IMAGE_OPTION_CLONE_FORMAT, &option) == 0) {
      lderr(cct) << "create does not support 'clone_format' image option"
                 << dendl;
      return -EINVAL;
    }

    ldout(cct, 10) << __func__ << " name=" << image_name << ", "
		   << "id= " << id << ", "
		   << "size=" << size << ", opts=" << opts << dendl;

    uint64_t format;
    // 缺少显式格式时读取当前配置的默认版本。
    if (opts.get(RBD_IMAGE_OPTION_FORMAT, &format) != 0)
      format = cct->_conf.get_val<uint64_t>("rbd_default_format");

    // 仅接受版本一和版本二，避免把未知版本当成新版。
    if (format < 1 || format > 2) {
      lderr(cct) << "unsupported format: " << format << dendl;
      return -EINVAL;
    }
    bool old_format = format == 1;

    // make sure it doesn't already exist, in either format
    // 不要求返回格式和对象大小，只关心两种命名方式是否已有占用。
    int r = detect_format(io_ctx, image_name, NULL, NULL);
    // 仅两种对象都不存在时继续，探测本身并不预留名称。
    if (r != -ENOENT) {
      // 无法确认名称状态时原样返回探测错误。
      if (r) {
	lderr(cct) << "Could not tell if " << image_name << " already exists"
		   << dendl;
	return r;
      }
      lderr(cct) << "rbd image " << image_name << " already exists" << dendl;
      // 任一格式命中都按同名镜像已存在返回。
      return -EEXIST;
    }

    uint64_t order = 0;
    // 未设置指数或显式传零都取配置默认值。
    if (opts.get(RBD_IMAGE_OPTION_ORDER, &order) != 0 || order == 0) {
      order = cct->_conf.get_val<uint64_t>("rbd_default_order");
    }
    // 校验器要求传入的对象大小指数在十二到二十五之间。
    r = image::CreateRequest<>::validate_order(cct, order);
    if (r < 0) {
      return r;
    }

    // 旧版创建有独立开关，不会走新版请求流程。
    if (old_format) {
      // 只有环境变量存在才放行，这里不解析其文本值。
      if ( !getenv("RBD_FORCE_ALLOW_V1") ) {
        lderr(cct) << "Format 1 image creation unsupported. " << dendl;
        return -EINVAL;
      }
      lderr(cct) << "Forced V1 image creation. " << dendl;
      // 旧版路径使用名称、字节容量和指数直接创建磁盘头。
      r = create_v1(io_ctx, image_name.c_str(), size, order);
    } else {
      // 新版请求的工作队列由此引擎提供，等待结束前保持有效。
      AsioEngine asio_engine(io_ctx);

      ConfigProxy config{cct->_conf};
      // 在配置副本上应用目标池覆盖项，供新版请求读取。
      api::Config<>::apply_pool_overrides(io_ctx, &config);

      uint32_t create_flags = 0U;
      // 默认选择日志复制模式，是否启用另由创建标志控制。
      uint64_t mirror_image_mode = RBD_MIRROR_IMAGE_MODE_JOURNAL;
      // 显式跳过优先于选项中指定的复制模式。
      if (skip_mirror_enable) {
        create_flags = image::CREATE_FLAG_SKIP_MIRROR_ENABLE;
      // 未要求跳过且指定了模式时强制启用镜像复制。
      } else if (opts.get(RBD_IMAGE_OPTION_MIRROR_IMAGE_MODE,
                          &mirror_image_mode) == 0) {
        create_flags = image::CREATE_FLAG_FORCE_MIRROR_ENABLE;
      }

      C_SaferCond cond;
      // 将镜像身份、复制来源和完成条件一并交给创建状态机。
      image::CreateRequest<> *req = image::CreateRequest<>::create(
        config, io_ctx, image_name, id, size, opts, create_flags,
        static_cast<cls::rbd::MirrorImageMode>(mirror_image_mode),
        non_primary_global_image_id, primary_mirror_uuid,
        asio_engine.get_work_queue(), &cond);
      // 提交请求后仍需等待状态机报告最终结果。
      req->send();

      // 等待期间保留工作队列和栈上完成条件。
      r = cond.wait();
    }

    // 两条路径走到此处都写回本层选定的指数，早退分支不经过这里。
    int r1 = opts.set(RBD_IMAGE_OPTION_ORDER, order);
    ceph_assert(r1 == 0);

    return r;
  }

  /*
   * Parent may be in different pool, hence different IoCtx
   */
  // 将按名称克隆的布局参数转成交给子镜像的选项。
  int clone(IoCtx& p_ioctx, const char *p_name, const char *p_snap_name,
	    IoCtx& c_ioctx, const char *c_name,
	    uint64_t features, int *c_order,
	    uint64_t stripe_unit, int stripe_count)
  {
    // 子镜像对象大小指数由调用方提供可读写存储。
    uint64_t order = *c_order;

    ImageOptions opts;
    // 单独指定子镜像特性，父镜像仅作为快照来源。
    opts.set(RBD_IMAGE_OPTION_FEATURES, features);
    // 保留请求的对象指数及条带单元字节数和组宽。
    opts.set(RBD_IMAGE_OPTION_ORDER, order);
    opts.set(RBD_IMAGE_OPTION_STRIPE_UNIT, stripe_unit);
    opts.set(RBD_IMAGE_OPTION_STRIPE_COUNT, stripe_count);

    // 不提供父镜像和快照编号，由名称定位，子镜像编号自动生成。
    int r = clone(p_ioctx, nullptr, p_name, CEPH_NOSNAP, p_snap_name,
                  c_ioctx, nullptr, c_name, opts, "", "");
    // 回写选项中的指数，克隆结果由原返回码表示。
    opts.get(RBD_IMAGE_OPTION_ORDER, &order);
    *c_order = order;
    return r;
  }

  // 在父池解析镜像身份，并用子池配置发起用户快照克隆。
  int clone(IoCtx& p_ioctx, const char *p_id, const char *p_name,
            uint64_t p_snap_id, const char *p_snap_name, IoCtx& c_ioctx,
            const char *c_id, const char *c_name, ImageOptions& c_opts,
            const std::string &non_primary_global_image_id,
            const std::string &primary_mirror_uuid)
  {
    CephContext *cct = (CephContext *)p_ioctx.cct();
    ldout(cct, 10) << __func__
                   << " p_id=" << (p_id ?: "")
                   << ", p_name=" << (p_name ?: "")
                   << ", p_snap_id=" << p_snap_id
                   << ", p_snap_name=" << (p_snap_name ?: "")
                   << ", c_id=" << (c_id ?: "")
                   << ", c_name=" << c_name
                   << ", c_opts=" << c_opts
                   << ", non_primary_global_image_id=" << non_primary_global_image_id
                   << ", primary_mirror_uuid=" << primary_mirror_uuid
                   << dendl;

    // 父镜像编号和名称必须恰有一个非空指针。
    if (((p_id == nullptr) ^ (p_name == nullptr)) == 0) {
      lderr(cct) << "must specify either parent image id or parent image name"
                 << dendl;
      return -EINVAL;
    }
    // 快照编号以无快照哨兵表示缺省，此时必须给出名称。
    if (((p_snap_id == CEPH_NOSNAP) ^ (p_snap_name == nullptr)) == 0) {
      lderr(cct) << "must specify either parent snap id or parent snap name"
                 << dendl;
      return -EINVAL;
    }

    uint64_t flatten;
    // 克隆入口不接受扁平化选项，即使其值为零。
    if (c_opts.get(RBD_IMAGE_OPTION_FLATTEN, &flatten) == 0) {
      lderr(cct) << "clone does not support 'flatten' image option" << dendl;
      return -EINVAL;
    }

    int r;
    std::string parent_id;
    // 缺少父编号时先在父池目录中解析名称。
    if (p_id == nullptr) {
      r = cls_client::dir_get_id(&p_ioctx, RBD_DIRECTORY, p_name,
                                 &parent_id);
      // 父名不存在也返回原错误，只省略额外的错误日志。
      if (r < 0) {
        if (r != -ENOENT) {
          lderr(cct) << "failed to retrieve parent image id: "
                     << cpp_strerror(r) << dendl;
        }
        return r;
      }
    } else {
      // 已有父编号可直接交给克隆请求，跳过目录查找。
      parent_id = p_id;
    }

    std::string clone_id;
    // 仅空指针触发自动生成，编号取自子池上下文。
    if (c_id == nullptr) {
      clone_id = util::generate_image_id(c_ioctx);
    } else {
      // 调用方指定的子镜像编号原样保留。
      clone_id = c_id;
    }

    ldout(cct, 10) << __func__ << " parent_id=" << parent_id
		   << ", clone_id=" << clone_id << dendl;

    ConfigProxy config{reinterpret_cast<CephContext *>(c_ioctx.cct())->_conf};
    // 子镜像布局等默认值受目标池配置覆盖。
    api::Config<>::apply_pool_overrides(c_ioctx, &config);

    // 异步队列使用父池上下文初始化，父子池可以不同。
    AsioEngine asio_engine(p_ioctx);

    C_SaferCond cond;
    // 以用户快照命名空间和日志复制模式构造请求，保留非主副本信息。
    auto *req = image::CloneRequest<>::create(
      config, p_ioctx, parent_id, (p_snap_name ?: ""),
      {cls::rbd::UserSnapshotNamespace{}}, p_snap_id, c_ioctx, c_name,
      clone_id, c_opts, cls::rbd::MIRROR_IMAGE_MODE_JOURNAL,
      non_primary_global_image_id, primary_mirror_uuid,
      asio_engine.get_work_queue(), &cond);
    // 从此由克隆状态机接管后续父子关系更新。
    req->send();

    // 等到请求回调后再返回，失败直接传递状态机错误。
    r = cond.wait();
    if (r < 0) {
      return r;
    }

    return 0;
  }

  // 临时打开可写源镜像，将改名交给镜像操作层。
  int rename(IoCtx& io_ctx, const char *srcname, const char *dstname)
  {
    CephContext *cct = (CephContext *)io_ctx.cct();
    ldout(cct, 20) << "rename " << &io_ctx << " " << srcname << " -> "
		   << dstname << dendl;

    // 用源名称定位镜像，无需预先查询编号。
    ImageCtx *ictx = new ImageCtx(srcname, "", "", io_ctx, false);
    // 打开失败时未进入改名阶段，直接返回打开错误。
    int r = ictx->state->open(0);
    if (r < 0) {
      lderr(cct) << "error opening source image: " << cpp_strerror(r) << dendl;
      return r;
    }
    // 成功打开后注册退出清理，改名失败也会关闭镜像。
    BOOST_SCOPE_EXIT((ictx)) {
      ictx->state->close();
    } BOOST_SCOPE_EXIT_END

    // 对外保留改名结果，退出时的关闭返回值不参与选择。
    return ictx->operations->rename(dstname);
  }

  // 刷新镜像状态后生成公开信息结构。
  int info(ImageCtx *ictx, image_info_t& info, size_t infosize)
  {
    ldout(ictx->cct, 20) << "info " << ictx << dendl;

    // 刷新失败时不以旧容量填充输出。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    // 由内部重载按数据区大小和条带布局计算对象信息。
    image_info(ictx, info, infosize);
    return 0;
  }

  // 查询当前镜像是否采用旧版头格式。
  int get_old_format(ImageCtx *ictx, uint8_t *old)
  {
    // 仅在状态刷新成功后向调用方写入格式标志。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;
    *old = ictx->old_format;
    return 0;
  }

  // 读取当前快照或镜像头视图的数据容量。
  int get_size(ImageCtx *ictx, uint64_t *size)
  {
    // 先处理待刷新状态，失败时不返回旧大小。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;
    // 在镜像读锁内按当前快照换算数据区字节数。
    std::shared_lock l2{ictx->image_lock};
    *size = ictx->get_area_size(io::ImageArea::DATA);
    return 0;
  }

  // 读取当前启用的镜像特性掩码。
  int get_features(ImageCtx *ictx, uint64_t *features)
  {
    // 刷新失败时不使用先前缓存的特性位。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;
    // 与更新特性位的写锁互斥，取得完整掩码。
    std::shared_lock l{ictx->image_lock};
    *features = ictx->features;
    return 0;
  }

  // 将父镜像原始重叠范围转换成对用户可见的数据区长度。
  int get_overlap(ImageCtx *ictx, uint64_t *overlap)
  {
    // 先刷新父子关系，失败时不推断重叠长度。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    // 持镜像读锁使快照编号与对应父信息来自同一视图。
    std::shared_lock image_locker{ictx->image_lock};
    uint64_t raw_overlap;
    // 按选中的快照查询原始重叠字节数，失败直接返回。
    r = ictx->get_parent_overlap(ictx->snap_id, &raw_overlap);
    if (r < 0) {
      return r;
    }
    // 按普通访问规则转换区域，并在父镜像读锁下限制到父区大小。
    auto _overlap = ictx->reduce_parent_overlap(raw_overlap, false);
    // 重叠若仅落在加密头，用户数据区可读的父数据为零。
    *overlap = (_overlap.second == io::ImageArea::DATA ? _overlap.first : 0);
    return 0;
  }

  // 读取选中快照或当前镜像头的状态位。
  int get_flags(ImageCtx *ictx, uint64_t *flags)
  {
    // 刷新失败时不继续查询快照标志。
    int r = ictx->state->refresh_if_required();
    if (r < 0) {
      return r;
    }

    // 共享持锁直至按当前快照编号取完标志，避免视图中途切换。
    std::shared_lock l2{ictx->image_lock};
    return ictx->get_flags(ictx->snap_id, flags);
  }

  // 为启用事件通知的异步请求绑定完成通知描述符。
  int set_image_notification(ImageCtx *ictx, int fd, int type)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << " " << ictx << " fd " << fd << " type" << type << dendl;

    // 刷新失败时不初始化通知通道。
    int r = ictx->state->refresh_if_required();
    if (r < 0) {
      return r;
    }

    // 已有有效通道时拒绝覆盖，保留原通知目标。
    if (ictx->event_socket.is_valid())
      return -EINVAL;
    // 描述符和通知类型的校验结果由事件通道返回。
    return ictx->event_socket.init(fd, type);
  }

  // 从头对象验证本端是否仍持有受管独占锁。
  int is_exclusive_lock_owner(ImageCtx *ictx, bool *is_owner)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << ": ictx=" << ictx << dendl;
    // 只有远端断言成功后才把输出改成真。
    *is_owner = false;

    // 持有本地读锁保护独占锁对象，防止核验期间被撤下。
    std::shared_lock owner_locker{ictx->owner_lock};
    // 无独占锁对象时查询成功，持有状态为假。
    if (ictx->exclusive_lock == nullptr) {
      return 0;
    }

    // might have been blocklisted by peer -- ensure we still own
    // the lock by pinging the OSD
    // 用当前凭据和锁标签向存储端核实所有权。
    int r = ictx->exclusive_lock->assert_header_locked();
    // 他人持有或未找到锁均可确定本端未持锁。
    if (r == -EBUSY || r == -ENOENT) {
      return 0;
    // 其余错误表示核验失败，不能仅依据布尔输出继续。
    } else if (r < 0) {
      return r;
    }

    *is_owner = true;
    return 0;
  }

  // 设置独占锁策略并将异步获取转换为同步结果。
  int lock_acquire(ImageCtx *ictx, rbd_lock_mode_t lock_mode)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << ": ictx=" << ictx << ", "
                   << "lock_mode=" << lock_mode << dendl;

    C_SaferCond lock_ctx;
    {
      // 独占持有本地所有权锁，使策略替换与发起获取不能被并发切换打断。
      std::unique_lock l{ictx->owner_lock};

      // 没有受管独占锁对象时无法执行此接口。
      if (ictx->exclusive_lock == nullptr) {
	lderr(cct) << "exclusive-lock feature is not enabled" << dendl;
	return -EINVAL;
      }

      // 常规独占模式安装标准策略。
      if (lock_mode == RBD_LOCK_MODE_EXCLUSIVE) {
	ictx->set_exclusive_lock_policy(
	  new exclusive_lock::StandardPolicy(ictx));
      // 临时独占模式改用临时策略，其他模式返回不支持。
      } else if (lock_mode == RBD_LOCK_MODE_EXCLUSIVE_TRANSIENT) {
        ictx->set_exclusive_lock_policy(
          new exclusive_lock::TransientPolicy(ictx));
      } else {
        return -EOPNOTSUPP;
      }

      // 已持锁也先应用新策略，然后省去再次申请。
      if (ictx->exclusive_lock->is_lock_owner()) {
	return 0;
      }

      // 把完成条件交给独占锁状态机，本地写锁在离开作用域时释放。
      ictx->exclusive_lock->acquire_lock(&lock_ctx);
    }

    // 在本地锁外等待，允许完成路径更新所有权状态。
    int r = lock_ctx.wait();
    if (r < 0) {
      lderr(cct) << "failed to acquire exclusive lock: " << cpp_strerror(r)
		 << dendl;
      return r;
    }

    // 等待期间锁对象可能被撤下，重新取得读锁后再核查。
    std::shared_lock l{ictx->owner_lock};
    if (ictx->exclusive_lock == nullptr) {
      return -EINVAL;
    // 请求完成后仍可能失去所有权，被封禁时返回封禁错误，否则返回只读错误。
    } else if (!ictx->exclusive_lock->is_lock_owner()) {
      return ictx->exclusive_lock->get_unlocked_op_error();
    }

    return 0;
  }

  // 请求释放本端持有的受管锁并等待结果。
  int lock_release(ImageCtx *ictx)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << ": ictx=" << ictx << dendl;

    C_SaferCond lock_ctx;
    {
      // 将本地持有检查与提交释放放在同一个写锁区间。
      std::unique_lock l{ictx->owner_lock};

      // 无锁对象或本端未持有时拒绝释放。
      if (ictx->exclusive_lock == nullptr ||
	  !ictx->exclusive_lock->is_lock_owner()) {
	lderr(cct) << "not exclusive lock owner" << dendl;
	return -EINVAL;
      }

      // 状态机接手释放，退出作用域后才等待回调。
      ictx->exclusive_lock->release_lock(&lock_ctx);
    }

    // 等待期间不占用所有权锁，释放失败直接返回。
    int r = lock_ctx.wait();
    if (r < 0) {
      lderr(cct) << "failed to release exclusive lock: " << cpp_strerror(r)
		 << dendl;
      return r;
    }
    return 0;
  }

  // 查询受管锁记录并输出当前持有者地址。
  int lock_get_owners(ImageCtx *ictx, rbd_lock_mode_t *lock_mode,
                      std::list<std::string> *lock_owners)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << ": ictx=" << ictx << dendl;

    managed_lock::Locker locker;
    C_SaferCond get_owner_ctx;
    {
      // 共享保护独占锁对象直至查询提交。
      std::shared_lock owner_locker{ictx->owner_lock};

      // 功能不可用时不能通过受管锁接口查持有者。
      if (ictx->exclusive_lock == nullptr) {
        lderr(cct) << "exclusive-lock feature is not enabled" << dendl;
        return -EINVAL;
      }

      // 完成前保留栈上的持有者记录和通知条件。
      ictx->exclusive_lock->get_locker(&locker, &get_owner_ctx);
    }

    // 解开本地读锁再等待远端记录。
    int r = get_owner_ctx.wait();
    // 没有持有者时返回缺失，其他查询错误也不改写输出。
    if (r == -ENOENT) {
      return r;
    } else if (r < 0) {
      lderr(cct) << "failed to determine current lock owner: "
                 << cpp_strerror(r) << dendl;
      return r;
    }

    // 查询成功后统一报告独占模式，只保留该次查出的地址。
    *lock_mode = RBD_LOCK_MODE_EXCLUSIVE;
    lock_owners->clear();
    lock_owners->emplace_back(locker.address);
    return 0;
  }

  // 先核对调用者指定的持有者，再强制解除受管独占锁。
  int lock_break(ImageCtx *ictx, rbd_lock_mode_t lock_mode,
                 const std::string &lock_owner) {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << ": ictx=" << ictx << ", "
                   << "lock_mode=" << lock_mode << ", "
                   << "lock_owner=" << lock_owner << dendl;

    // 破锁接口只接受常规独占模式。
    if (lock_mode != RBD_LOCK_MODE_EXCLUSIVE) {
      return -EOPNOTSUPP;
    }

    // 只读镜像不能修改头对象上的锁记录。
    if (ictx->read_only) {
      return -EROFS;
    }

    managed_lock::Locker locker;
    C_SaferCond get_owner_ctx;
    {
      // 在本地读锁内取得可用的受管锁对象并提交查询。
      std::shared_lock l{ictx->owner_lock};

      // 独占锁功能不可用时无需发起远端查询。
      if (ictx->exclusive_lock == nullptr) {
        lderr(cct) << "exclusive-lock feature is not enabled" << dendl;
        return -EINVAL;
      }

      // 先取完整持锁记录，后续破锁要用其中的凭据。
      ictx->exclusive_lock->get_locker(&locker, &get_owner_ctx);
    }
    // 查询在锁外等待，未找到或读取失败均不再提交破锁。
    int r = get_owner_ctx.wait();
    if (r == -ENOENT) {
      return r;
    } else if (r < 0) {
      lderr(cct) << "failed to determine current lock owner: "
                 << cpp_strerror(r) << dendl;
      return r;
    }

    // 地址不符可能说明持有者已更换，拒绝解除其他客户端的锁。
    if (locker.address != lock_owner) {
      return -EBUSY;
    }

    C_SaferCond break_ctx;
    {
      // 查询与破锁之间释放过本地锁，必须重新保护并检查锁对象。
      std::shared_lock l{ictx->owner_lock};

      // 若受管锁对象在等待期间消失则中止。
      if (ictx->exclusive_lock == nullptr) {
        lderr(cct) << "exclusive-lock feature is not enabled" << dendl;
        return -EINVAL;
      }

      // 强制模式允许针对仍存活的持有者发起破锁，底层还会复核记录。
      ictx->exclusive_lock->break_lock(locker, true, &break_ctx);
    }
    // 在锁外等待破锁结果，底层复查时锁已消失可视为成功，持有者变化则返回重试错误。
    r = break_ctx.wait();
    if (r == -ENOENT) {
      return r;
    } else if (r < 0) {
      lderr(cct) << "failed to break lock: " << cpp_strerror(r) << dendl;
      return r;
    }
    return 0;
  }

  // 按源视图容量创建并打开目标，复制结束后负责关闭目标。
  int copy(ImageCtx *src, IoCtx& dest_md_ctx, const char *destname,
	   ImageOptions& opts, ProgressContext &prog_ctx, size_t sparse_size)
  {
    CephContext *cct = (CephContext *)dest_md_ctx.cct();
    uint64_t option;
    // 完整复制不建立父子关系，连显式为零的扁平化选项也拒绝。
    if (opts.get(RBD_IMAGE_OPTION_FLATTEN, &option) == 0) {
      lderr(cct) << "copy does not support 'flatten' image option" << dendl;
      return -EINVAL;
    }
    // 克隆格式不适用于独立目标镜像。
    if (opts.get(RBD_IMAGE_OPTION_CLONE_FORMAT, &option) == 0) {
      lderr(cct) << "copy does not support 'clone_format' image option"
                 << dendl;
      return -EINVAL;
    }

    ldout(cct, 20) << "copy " << src->name
		   << (src->snap_name.length() ? "@" + src->snap_name : "")
		   << " -> " << destname << " opts = " << opts << dendl;

    // 在同一读锁区间取源特性和选中快照的原始容量。
    src->image_lock.lock_shared();
    uint64_t features = src->features;
    uint64_t src_size = src->get_image_size(src->snap_id);
    // 取值后立即释放源锁，后面的目标创建不阻塞源镜像状态更新。
    src->image_lock.unlock_shared();
    uint64_t format = 2;
    // 未指定目标格式时默认采用版本二，不沿用源格式。
    if (opts.get(RBD_IMAGE_OPTION_FORMAT, &format) != 0) {
      opts.set(RBD_IMAGE_OPTION_FORMAT, format);
    }
    uint64_t stripe_unit = src->stripe_unit;
    // 未指定条带单元时继承源镜像的单元字节数。
    if (opts.get(RBD_IMAGE_OPTION_STRIPE_UNIT, &stripe_unit) != 0) {
      opts.set(RBD_IMAGE_OPTION_STRIPE_UNIT, stripe_unit);
    }
    uint64_t stripe_count = src->stripe_count;
    // 条带组跨越的对象数也允许单独覆盖。
    if (opts.get(RBD_IMAGE_OPTION_STRIPE_COUNT, &stripe_count) != 0) {
      opts.set(RBD_IMAGE_OPTION_STRIPE_COUNT, stripe_count);
    }
    uint64_t order = src->order;
    // 缺少对象大小指数时以源镜像指数补齐。
    if (opts.get(RBD_IMAGE_OPTION_ORDER, &order) != 0) {
      opts.set(RBD_IMAGE_OPTION_ORDER, order);
    }
    // 优先使用显式的目标特性，否则复制源特性掩码。
    if (opts.get(RBD_IMAGE_OPTION_FEATURES, &features) != 0) {
      opts.set(RBD_IMAGE_OPTION_FEATURES, features);
    }
    // 目标请求包含本库不认识的特性位时，在创建前拒绝。
    if (features & ~RBD_FEATURES_ALL) {
      lderr(cct) << "librbd does not support requested features" << dendl;
      return -ENOSYS;
    }

    // 以源快照的字节容量创建新目标，失败时不继续打开。
    int r = create(dest_md_ctx, destname, "", src_size, opts, "", "", false);
    if (r < 0) {
      lderr(cct) << "header creation failed" << dendl;
      return r;
    }
    // 将创建前选取的指数写回选项，包括调用方显式给出的零。
    opts.set(RBD_IMAGE_OPTION_ORDER, static_cast<uint64_t>(order));

    // 按名称打开可写的目标镜像头视图，供后续写入。
    ImageCtx *dest = new librbd::ImageCtx(destname, "", nullptr, dest_md_ctx,
                                          false);
    r = dest->state->open(0);
    // 打开失败由状态机回收上下文，此处不会删除已经创建的镜像。
    if (r < 0) {
      lderr(cct) << "failed to read newly created header" << dendl;
      return r;
    }

    // 将已打开的源和目标交给复制循环，等待所有在途段收尾。
    r = copy(src, dest, prog_ctx, sparse_size);

    // 即使复制失败也关闭目标，关闭后不能再访问该上下文。
    int close_r = dest->state->close();
    // 复制错误优先，只有复制成功时才上报关闭错误。
    if (r == 0 && close_r < 0) {
      r = close_r;
    }
    return r;
  }

  // 每个稀疏写区间各有一个回调，负责回收缓冲链并向本段汇报。
  class C_CopyWrite : public Context {
  public:
    // 接管堆上的缓冲链外壳和汇总器分配的子回调。
    C_CopyWrite(bufferlist *bl, Context* ctx)
      : m_bl(bl), m_ctx(ctx) {}
    // 写完成后先释放本次分配，再让汇总器看到结果。
    void finish(int r) override {
      delete m_bl;
      // 交回当前区间的状态，最后一个子回调可能触发整段完成。
      m_ctx->complete(r);
    }
  private:
    // 写入时内容已移交请求，这里保留待释放的容器指针。
    bufferlist *m_bl;
    // 指向所属读段的一个汇总子项，每次写只完成一次。
    Context *m_ctx;
  };

  // 一段源读占用一个并发名额，直到读失败、全零跳过或所有派生写完成。
  class C_CopyRead : public Context {
  public:
    // 保存本段在目标中的起点，并接管源读结果容器。
    C_CopyRead(SimpleThrottle *throttle, ImageCtx *dest, uint64_t offset,
	       bufferlist *bl, size_t sparse_size)
      : m_throttle(throttle), m_dest(dest), m_offset(offset), m_bl(bl),
      m_sparse_size(sparse_size) {
      // 发送读之前申请名额，达到上限时复制循环在此等待。
      m_throttle->start_op();
    }
    // 镜像层汇总对象读后，以错误码或实际字节数调用此处。
    void finish(int r) override {
      // 读失败不再生成目标写，直接回收结果并向限流器报告错误。
      if (r < 0) {
	lderr(m_dest->cct) << "error reading from source image at offset "
			   << m_offset << ": " << cpp_strerror(r) << dendl;
	delete m_bl;
	// 归还该段名额，让等待者有机会发现失败并排空在途请求。
	m_throttle->end_op(r);
	return;
      }
      // 成功返回的字节数必须等于已组装的缓冲链长度。
      ceph_assert(m_bl->length() == (size_t)r);

      // 整段全零就跳过写入，已有目标中对应的旧数据不会被清零。
      if (m_bl->is_zero()) {
	delete m_bl;
	// 用非负读结果结束本段，不再建立写汇总器。
	m_throttle->end_op(r);
	return;
      }

      // 稀疏粒度为零时，每次按一个目标对象的字节数检查全零块。
      if (!m_sparse_size) {
	m_sparse_size = (1 << m_dest->order);
      }

      // 后续写可能晚于读回调结束，只捕获生命周期更长的限流器指针。
      auto *throttle = m_throttle;
      auto *end_op_ctx = new LambdaContext([throttle](int r) {
	// 所有写共用一次名额归还，负结果交给外层复制循环。
	throttle->end_op(r);
      });
      // 汇总器记录最先收到的写错误，仍等待本段所有子项。
      auto gather_ctx = new C_Gather(m_dest->cct, end_op_ctx);

      // 将分散的读结果重组成一块连续内存，后续切片共享这块数据。
      m_bl->rebuild(buffer::ptr_node::create(m_bl->length()));
      // 待写起点和累计长度均以字节计，起点相对本次源读。
      size_t write_offset = 0;
      size_t write_length = 0;
      // 扫描游标与待写起点分离，遇到零块时游标会先越过它。
      size_t offset = 0;
      size_t length = m_bl->length();
      // 重组后首块覆盖全部数据，可直接按段内偏移取片。
      const auto& m_ptr = m_bl->front();
      // 每轮检查一个稀疏单元，尾部不足一单元时只检查剩余字节。
      while (offset < length) {
	// 连续非零单元合并，遇到全零单元或到达段尾才交出待写范围。
	if (util::calc_sparse_extent(m_ptr,
				     m_sparse_size,
				     length,
				     &write_offset,
				     &write_length,
				     &offset)) {
	  // 为本次异步写单独分配容器，切片保留底层数据引用。
	  bufferlist *write_bl = new bufferlist();
	  write_bl->push_back(
	    buffer::ptr_node::create(m_ptr, write_offset, write_length));
	  // 先登记子项再发送，避免快速完成的写漏计。
	  Context *ctx = new C_CopyWrite(write_bl, gather_ctx->new_sub());
	  // 将镜像写的最终状态转交给本区间的清理回调。
	  auto comp = io::AioCompletion::create(ctx);

	  // coordinate through AIO WQ to ensure lock is acquired if needed
	  // 段起点加段内偏移得到目标字节位置，写入提示用后无需保留缓存，仍按目标布局分拆。
	  api::Io<>::aio_write(*m_dest, comp, m_offset + write_offset,
                               write_length, std::move(*write_bl),
                               LIBRADOS_OP_FLAG_FADVISE_DONTNEED,
                               std::move(read_trace));
	  // 下次累计从已扫描位置开始，不把用来分隔两段的零块写回。
	  write_offset = offset;
	  write_length = 0;
	}
      }
      // 子请求已持有各自切片，可以释放源读容器。
      delete m_bl;
      // 整段全零已提前返回，走到这里至少应产生一次写入。
      ceph_assert(gather_ctx->get_sub_created_count() > 0);
      // 结束子项登记，若所有写已完成则立即汇报，否则由最后一个写回调汇报。
      gather_ctx->activate();
    }

    ZTracer::Trace read_trace;

  private:
    // 借用复制循环栈上的限流器，循环返回前必须等所有段归还名额。
    SimpleThrottle *m_throttle;
    // 目标上下文由调用者保持打开，直至所有写完成。
    ImageCtx *m_dest;
    // 本段在镜像数据区内的绝对字节偏移。
    uint64_t m_offset;
    // 源读结果在失败、跳过或切片完成时由本回调释放。
    bufferlist *m_bl;
    // 按此字节粒度判断是否跳过全零范围，零表示使用目标对象大小。
    size_t m_sparse_size;
  };

  // 对两个已打开的镜像，先同步源写入并复制元数据，再并发复制条带周期。
  int copy(ImageCtx *src, ImageCtx *dest, ProgressContext &prog_ctx, size_t sparse_size)
  {
    // 在源镜像读锁内按当前快照取复制上限，随后释放。
    src->image_lock.lock_shared();
    uint64_t src_size = src->get_image_size(src->snap_id);
    src->image_lock.unlock_shared();

    // 单独取得目标读锁检查容量，避免同时持有两把镜像锁。
    dest->image_lock.lock_shared();
    uint64_t dest_size = dest->get_image_size(dest->snap_id);
    dest->image_lock.unlock_shared();

    CephContext *cct = src->cct;
    // 目标容纳不下源视图时拒绝复制，不截断源尾部。
    if (dest_size < src_size) {
      lderr(cct) << " src size " << src_size << " > dest size "
		 << dest_size << dendl;
      return -EINVAL;
    }

    // ensure previous writes are visible to dest
    C_SaferCond flush_ctx;
    {
      // 为源镜像的内部刷新建立独立完成条件。
      auto aio_comp = io::AioCompletion::create_and_start(&flush_ctx, src,
	  io::AIO_TYPE_FLUSH);
      // 从内部调度起点发出刷新，使先前的源写入对后续读取可见。
      auto req = io::ImageDispatchSpec::create_flush(
	  *src, io::IMAGE_DISPATCH_LAYER_INTERNAL_START,
	  aio_comp, io::FLUSH_SOURCE_INTERNAL, {});
      // 提交只启动刷新，尚不能据此开始复制。
      req->send();
    }
    // 等待源刷新结果，失败时尚未发起元数据复制。
    int r = flush_ctx.wait();
    if (r < 0) {
      return r;
    }

    C_SaferCond ctx;
    // 由元数据请求分批读取源键值，过滤内部键后写入目标头。
    auto req = deep_copy::MetadataCopyRequest<>::create(
      src, dest, &ctx);
    // 提交后由请求自行衔接后续批次。
    req->send();

    // 元数据失败就停止，不回滚已经写入的批次。
    r = ctx.wait();
    if (r < 0) {
      lderr(cct) << "failed to copy metadata: " << cpp_strerror(r) << dendl;
      return r;
    }

    ZTracer::Trace trace;
    if (src->blkin_trace_all) {
      trace.init("copy", &src->trace_endpoint);
    }

    // 按源配置限制并发读段数，缺失错误也计入失败。
    SimpleThrottle throttle(src->config.get_val<uint64_t>("rbd_concurrent_management_ops"), false);
    // 一个条带周期的字节数等于源对象大小乘每组对象数。
    uint64_t period = src->get_stripe_period();
    // 提示顺序读取且不保留缓存，具体访问仍经过调度层。
    unsigned fadvise_flags = LIBRADOS_OP_FLAG_FADVISE_SEQUENTIAL |
			     LIBRADOS_OP_FLAG_FADVISE_NOCACHE;
    // 对象编号跨周期递增，与镜像字节偏移分开维护。
    uint64_t object_id = 0;
    // 每轮最多提交一个完整周期，最后一轮受源容量限制。
    for (uint64_t offset = 0; offset < src_size; offset += period) {
      // 一旦观察到已有段失败，停止投递并等待其余读写回调结束。
      if (throttle.pending_error()) {
        return throttle.wait_for_ret();
      }

      {
	// 在读锁内检查当前对象映射，避免检查途中映射被替换。
	std::shared_lock image_locker{src->image_lock};
        // 有映射时尝试跳过整组不需要读取的对象。
        if (src->object_map != nullptr) {
          bool skip = true;
          // each period is related to src->stripe_count objects, check them all
          // 即使已找到候选对象也走完整组，使下一轮对象编号对齐。
          for (uint64_t i=0; i < src->stripe_count; i++) {
            // 只有映射范围内且可能存在的对象会取消本周期的跳过标志。
            if (object_id < src->object_map->size() &&
                src->object_map->object_may_exist(object_id)) {
              skip = false;
            }
            ++object_id;
          }

          // 没有候选对象时直接进入下一周期，不分配读缓冲或占用名额。
          if (skip) continue;
        } else {
          // 没有映射时照常读取，同时推进一整组对象编号。
          object_id += src->stripe_count;
        }
      }

      // 尾段只读到源视图末尾，避免读入下一个周期。
      uint64_t len = std::min(period, src_size - offset);
      bufferlist *bl = new bufferlist();
      // 构造回调时先占用并发名额，回调负责释放读结果。
      auto ctx = new C_CopyRead(&throttle, dest, offset, bl, sparse_size);
      // 将整段对象读的汇总结果交给复制回调。
      auto comp = io::AioCompletion::create_and_start<Context>(
	ctx, src, io::AIO_TYPE_READ);
      // 提交数据区读范围，源布局决定对象分段，完成对象按分段数等待并汇总。
      auto req = io::ImageDispatchSpec::create_read(
        *src, io::IMAGE_DISPATCH_LAYER_NONE, comp,
        {{offset, len}}, io::ImageArea::DATA, io::ReadResult{bl},
        src->get_data_io_context(), fadvise_flags, 0, trace);

      ctx->read_trace = trace;
      // 发出后可继续投递下一周期，各段完成顺序不受提交顺序约束。
      req->send();

      // 此时报告的是刚提交的起点，不能据此认定目标写入已经完成。
      prog_ctx.update_progress(offset, src_size);
    }

    // 所有在途段归还名额后才可销毁栈上的限流器。
    r = throttle.wait_for_ret();
    // 只有汇总无错才上报总字节数，进度回调返回值不改变复制结果。
    if (r >= 0)
      prog_ctx.update_progress(src_size, src_size);
    return r;
  }

  // 从刷新后的镜像状态中按需导出协作锁信息。
  int list_lockers(ImageCtx *ictx,
		   std::list<locker_t> *lockers,
		   bool *exclusive,
		   string *tag)
  {
    ldout(ictx->cct, 20) << "list_locks on image " << ictx << dendl;

    // 先处理待刷新通知，失败时不覆盖调用者的锁列表。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    // 在一次读锁内复制锁模式、标签和持有者，避免跨越两次状态更新。
    std::shared_lock locker{ictx->image_lock};
    // 允许调用方只查询锁模式或只查询标签。
    if (exclusive)
      *exclusive = ictx->exclusive_locked;
    if (tag)
      *tag = ictx->lock_tag;
    // 只有请求持有者列表时才清空旧结果并展开记录。
    if (lockers) {
      lockers->clear();
      map<rados::cls::lock::locker_id_t,
	  rados::cls::lock::locker_info_t>::const_iterator it;
      // 每个持锁键包含客户端和凭据，地址来自对应的记录值。
      for (it = ictx->lockers.begin(); it != ictx->lockers.end(); ++it) {
	locker_t locker;
	locker.client = stringify(it->first.locker);
	locker.cookie = it->first.cookie;
	// 按接口使用的旧式地址字符串导出持有者地址。
	locker.address = it->second.addr.get_legacy_str();
	lockers->push_back(locker);
      }
    }

    return 0;
  }

  // 直接在头对象上申请协作锁，冲突由存储端判断。
  int lock(ImageCtx *ictx, bool exclusive, const string& cookie,
	   const string& tag)
  {
    ldout(ictx->cct, 20) << "lock image " << ictx << " exclusive=" << exclusive
			 << " cookie='" << cookie << "' tag='" << tag << "'"
			 << dendl;

    // 镜像状态刷新失败时不发出加锁操作。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    /**
     * If we wanted we could do something more intelligent, like local
     * checks that we think we will succeed. But for now, let's not
     * duplicate that code.
     */
    {
      // 在镜像读锁内使用当前头对象信息，本地读锁本身不授予协作锁。
      std::shared_lock locker{ictx->image_lock};
      // 按布尔参数选择独占或共享模式，并携带客户端凭据和锁标签。
      r = rados::cls::lock::lock(&ictx->md_ctx, ictx->header_oid, RBD_LOCK_NAME,
			         exclusive ? ClsLockType::EXCLUSIVE : ClsLockType::SHARED,
			         cookie, tag, "", utime_t(), 0);
      // 申请失败时直接返回，不发送状态变更通知。
      if (r < 0) {
        return r;
      }
    }

    // 退出镜像读锁后通知观察者更新锁信息。
    ictx->notify_update();
    return 0;
  }

  // 使用本客户端的凭据解除头对象上的协作锁。
  int unlock(ImageCtx *ictx, const string& cookie)
  {
    ldout(ictx->cct, 20) << "unlock image " << ictx
			 << " cookie='" << cookie << "'" << dendl;

    // 先刷新镜像状态，失败时不尝试解锁。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    {
      // 共享持锁期间使用当前镜像头标识发起解锁。
      std::shared_lock locker{ictx->image_lock};
      // 将锁名与凭据交给对象类核对本客户端的记录。
      r = rados::cls::lock::unlock(&ictx->md_ctx, ictx->header_oid,
				   RBD_LOCK_NAME, cookie);
      // 解锁失败不触发后续更新通知。
      if (r < 0) {
        return r;
      }
    }

    // 解锁成功并释放本地读锁后再通知观察者。
    ictx->notify_update();
    return 0;
  }

  // 按客户端实体和凭据破除协作锁，可配置为先封禁客户端地址。
  int break_lock(ImageCtx *ictx, const string& client,
		 const string& cookie)
  {
    ldout(ictx->cct, 20) << "break_lock image " << ictx << " client='" << client
			 << "' cookie='" << cookie << "'" << dendl;

    // 刷新镜像状态失败时不触碰远端锁。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    entity_name_t lock_client;
    // 客户端字符串必须可解析成实体名，地址不能直接代替实体。
    if (!lock_client.parse(client)) {
      lderr(ictx->cct) << "Unable to parse client '" << client
		       << "'" << dendl;
      return -EINVAL;
    }

    // 仅启用破锁封禁时才需要另外查询持有者地址。
    if (ictx->config.get_val<bool>("rbd_blocklist_on_break_lock")) {
      typedef std::map<rados::cls::lock::locker_id_t,
		       rados::cls::lock::locker_info_t> Lockers;
      Lockers lockers;
      ClsLockType lock_type;
      std::string lock_tag;
      // 从头对象重新取得持有者表，用于把客户端实体解析为地址。
      r = rados::cls::lock::get_lock_info(&ictx->md_ctx, ictx->header_oid,
                                          RBD_LOCK_NAME, &lockers, &lock_type,
                                          &lock_tag);
      // 查表失败不能完成预先封禁，因而也不继续破锁。
      if (r < 0) {
        lderr(ictx->cct) << "unable to retrieve lock info: " << cpp_strerror(r)
          	       << dendl;
        return r;
      }

      std::string client_address;
      // 遍历持有者记录，找到首个匹配客户端后停止。
      for (Lockers::iterator it = lockers.begin();
           it != lockers.end(); ++it) {
        // 此处只按实体名选地址，凭据到实际破锁时才参与匹配。
        if (it->first.locker == lock_client) {
          client_address = it->second.addr.get_legacy_str();
          break;
        }
      }
      // 未找到可封禁的地址时报告缺失。
      if (client_address.empty()) {
        return -ENOENT;
      }

      librados::Rados rados(ictx->md_ctx);
      // 按配置的秒数将目标地址加入集群封禁列表。
      r = rados.blocklist_add(
        client_address,
        ictx->config.get_val<uint64_t>("rbd_blocklist_expire_seconds"));
      // 封禁失败则保留原锁，不继续请求解除。
      if (r < 0) {
        lderr(ictx->cct) << "unable to blocklist client: " << cpp_strerror(r)
          	       << dendl;
        return r;
      }
    }

    // 用客户端与凭据共同指定锁记录，若失败不会撤销先前的封禁。
    r = rados::cls::lock::break_lock(&ictx->md_ctx, ictx->header_oid,
				     RBD_LOCK_NAME, cookie, lock_client);
    if (r < 0)
      return r;
    // 仅在破锁成功后通知镜像观察者。
    ictx->notify_update();
    return 0;
  }

  // 将异步完成对象的结果转发给通用上下文。
  void rbd_ctx_cb(completion_t cb, void *arg)
  {
    Context *ctx = reinterpret_cast<Context *>(arg);
    auto comp = reinterpret_cast<io::AioCompletion *>(cb);
    // 先取出结果并完成接收方，再释放本次持有的完成对象引用。
    ctx->complete(comp->get_return_value());
    comp->release();
  }

  // 在裁剪后的数据范围内逐段等待镜像读完成，按序交付给调用者。
  int64_t read_iterate(ImageCtx *ictx, uint64_t off, uint64_t len,
		       int (*cb)(uint64_t, size_t, const char *, void *),
		       void *arg)
  {
    coarse_mono_time start_time;
    ceph::timespan elapsed;

    ldout(ictx->cct, 20) << "read_iterate " << ictx << " off = " << off
			 << " len = " << len << dendl;

    // 先刷新镜像视图，失败时不会触发用户回调。
    int r = ictx->state->refresh_if_required();
    if (r < 0)
      return r;

    // 单独保存可裁剪的字节数，后续循环以实际可读范围为限。
    uint64_t mylen = len;
    // 持镜像读锁核对快照和数据区边界，裁剪结束立即解锁。
    ictx->image_lock.lock_shared();
    // 非空请求起点越界会报错，只有尾部越界时才缩短读取。
    r = clip_io(ictx, off, &mylen, io::ImageArea::DATA);
    ictx->image_lock.unlock_shared();
    // 快照缺失或范围无效时尚未提交任何分段。
    if (r < 0)
      return r;

    // 累计字节数也是下一次回调相对原请求起点的偏移。
    int64_t total_read = 0;
    // 按每组对象数乘对象字节数计算条带周期。
    uint64_t period = ictx->get_stripe_period();
    uint64_t left = mylen;

    ZTracer::Trace trace;
    if (ictx->blkin_trace_all) {
      trace.init("read_iterate", &ictx->trace_endpoint);
    }

    // 所有权读锁覆盖整个迭代，包括等待和用户回调，期间会阻挡需要写锁的所有权变更。
    std::shared_lock owner_locker{ictx->owner_lock};
    start_time = coarse_mono_clock::now();
    // 零长请求不进入循环，每轮等上一段交付完才继续。
    while (left > 0) {
      // 向下对齐到当前周期起点，首段可以从周期中间开始。
      uint64_t period_off = off - (off % period);
      // 取距离下一周期边界和剩余请求长度中的较小值。
      uint64_t read_len = std::min(period_off + period - off, left);

      // 本段结果存放在栈上，用户需在回调返回前用完所借数据。
      bufferlist bl;

      C_SaferCond ctx;
      // 为本段建立独立完成条件，等待镜像层收齐对象读结果。
      auto c = io::AioCompletion::create_and_start(&ctx, ictx,
                                                   io::AIO_TYPE_READ);
      // 将数据区绝对范围和输出缓冲交给镜像调度器，后续按布局映射到对象。
      auto req = io::ImageDispatchSpec::create_read(
        *ictx, io::IMAGE_DISPATCH_LAYER_NONE, c,
        {{off, read_len}}, io::ImageArea::DATA, io::ReadResult{&bl},
        ictx->get_data_io_context(), 0, 0, trace);
      // 首次调度会再次裁剪本段，随后按对象分发，已注册的对象缓存可接手读取。
      req->send();

      // 等对象结果按缓冲偏移重组后再使用本段数据，汇总失败则直接结束迭代。
      int ret = ctx.wait();
      if (ret < 0) {
        return ret;
      }

      // 回调收到相对偏移和实际字节数，首段即使从非零位置读取也传零。
      r = cb(total_read, ret, bl.c_str(), arg);
      // 回调主动返回负值时停止，不再投递下一段或撤回已交付的数据。
      if (r < 0) {
	return r;
      }

      // 三个游标都按实际返回量推进，循环继续前依赖非空读取得进展。
      total_read += ret;
      left -= ret;
      off += ret;
    }

    elapsed = coarse_mono_clock::now() - start_time;
    ictx->perfcounter->tinc(l_librbd_rd_latency, elapsed);
    ictx->perfcounter->inc(l_librbd_rd);
    ictx->perfcounter->inc(l_librbd_rd_bytes, mylen);
    // 成功返回累计交付量，外层第二版接口再把正数转换为成功码。
    return total_read;
  }

  // validate extent against area size; clip to area size if necessary
  // 根据当前快照和指定区域的字节边界原地修正请求长度。
  int clip_io(ImageCtx* ictx, uint64_t off, uint64_t* len, io::ImageArea area) {
    // 调用者须持有镜像锁，使快照存在性与区域大小来自同一视图。
    ceph_assert(ceph_mutex_is_locked(ictx->image_lock));

    // 选中的快照已被删除时先返回缺失，零长请求也不例外。
    if (ictx->snap_id != CEPH_NOSNAP &&
        ictx->get_snap_info(ictx->snap_id) == nullptr) {
      return -ENOENT;
    }

    // special-case "len == 0" requests: always valid
    // 快照检查通过后，零长度无需再检验起点。
    if (*len == 0)
      return 0;

    // 选取对应区域的字节数，数据区与加密头分别计量。
    uint64_t area_size = ictx->get_area_size(area);

    // can't start past end
    // 非空请求的首字节必须在区内，恰好等于区长也无效。
    if (off >= area_size)
      return -EINVAL;

    // clip requests that extend past end to just end
    // 首字节有效而末端越界时，仅保留从起点到区域末尾的字节。
    if ((off + *len) > area_size)
      *len = (size_t)(area_size - off);

    return 0;
  }

  // 先等待各调度层完成缓存失效，再按锁状态决定是否调用插件清理。
  int invalidate_cache(ImageCtx *ictx)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << "invalidate_cache " << ictx << dendl;

    // 刷新失败时不启动缓存操作。
    int r = ictx->state->refresh_if_required();
    if (r < 0) {
      return r;
    }

    C_SaferCond ctx;
    {
      // 由镜像调度器逐层传递失效请求，核心镜像层再转给对象调度器。
      ictx->io_image_dispatcher->invalidate_cache(&ctx);
    }
    // 等待逐层遍历结束，当前迭代器最终回调零，不透传各层的失效错误。
    r = ctx.wait();

    // 这里仅检查调度器最终回调的状态，若为负则跳过插件清理。
    if (r < 0) {
      ldout(cct, 20) << "failed to invalidate image cache" << dendl;
      return r;
    }

    // 此计数只反映调度遍历完成，后续插件清理仍可能失败。
    ictx->perfcounter->inc(l_librbd_invalidate_cache);

    // Delete writeback cache if it is not initialized
    // 本端没有受管锁或未持锁，且镜像标有脏缓存时才追加清理。
    if ((!ictx->exclusive_lock ||
         !ictx->exclusive_lock->is_lock_owner()) &&
        ictx->test_features(RBD_FEATURE_DIRTY_CACHE)) {
      C_SaferCond ctx3;
      // 插件注册表向各钩子分发丢弃请求并汇总完成状态。
      ictx->plugin_registry->discard(&ctx3);
      // 等到插件回调全部结束，若有错误则作为本次接口结果返回。
      r = ctx3.wait();
    }
    return r;
  }

  // 从事件通知对应的完成队列中非阻塞地取回异步操作。
  int poll_io_events(ImageCtx *ictx, io::AioCompletion **comps, int numcomp)
  {
    // 输出数组容量必须为正数，零容量也视作无效。
    if (numcomp <= 0)
      return -EINVAL;
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << __func__ << " " << ictx << " numcomp = " << numcomp
                   << dendl;
    int i = 0;
    // 每次弹出一个已入队的完成指针，队列暂空或数组填满就停止。
    while (i < numcomp && ictx->event_socket_completions.pop(comps[i])) {
      ++i;
    }

    // 返回实际取出的个数，零表示此次没有取到完成事件。
    return i;
  }

  // 从镜像头读取指定元数据键的值。
  int metadata_get(ImageCtx *ictx, const string &key, string *value)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << "metadata_get " << ictx << " key=" << key << dendl;

    // 刷新失败时不向头对象发起查询。
    int r = ictx->state->refresh_if_required();
    if (r < 0) {
      return r;
    }

    // 通过元数据池上下文读取键值，缺键等错误原样返回。
    return cls_client::metadata_get(&ictx->md_ctx, ictx->header_oid, key, value);
  }

  // 从指定键之后分批收集镜像元数据。
  int metadata_list(ImageCtx *ictx, const string &start, uint64_t max, map<string, bufferlist> *pairs)
  {
    CephContext *cct = ictx->cct;
    ldout(cct, 20) << "metadata_list " << ictx << dendl;

    // 先刷新镜像状态，失败则不启动分页请求。
    int r = ictx->state->refresh_if_required();
    if (r < 0) {
      return r;
    }

    C_SaferCond ctx;
    // 不过滤内部键也不限制前缀，数量上限为零时继续取到末页。
    auto req = image::GetMetadataRequest<>::create(
      ictx->md_ctx, ictx->header_oid, false, "", start, max, pairs, &ctx);
    // 后续页由请求使用上一页末键继续查询。
    req->send();

    // 等到分页完成或出错，已插入的键值不会在此回滚。
    return ctx.wait();
  }

  // 查询镜像头对象上的观察者并转换为公开记录。
  int list_watchers(ImageCtx *ictx,
		    std::list<librbd::image_watcher_t> &watchers)
  {
    int r;
    std::string header_oid;
    std::list<obj_watch_t> obj_watchers;

    // 旧镜像头由名称定位，新镜像头由稳定的镜像编号定位。
    if (ictx->old_format) {
      header_oid = util::old_header_name(ictx->name);
    } else {
      header_oid = util::header_name(ictx->id);
    }

    // 在元数据池列举头对象的观察者，而非数据对象的访问者。
    r = ictx->md_ctx.list_watchers(header_oid, &obj_watchers);
    // 查询失败时保留调用者原有列表。
    if (r < 0) {
      return r;
    }

    // 获取成功后替换旧列表，无观察者时返回空表。
    watchers.clear();
    // 逐条复制地址、观察者编号和注册凭据，保留不同注册记录。
    for (auto i = obj_watchers.begin(); i != obj_watchers.end(); ++i) {
      librbd::image_watcher_t watcher;
      watcher.addr = i->addr;
      watcher.id = i->watcher_id;
      watcher.cookie = i->cookie;

      watchers.push_back(watcher);
    }

    return 0;
  }

}

std::ostream &operator<<(std::ostream &os, const librbd::ImageOptions &opts) {
  os << "[";

  const char *delimiter = "";
  for (auto &i : librbd::IMAGE_OPTIONS_TYPE_MAPPING) {
    if (i.second == librbd::STR) {
      std::string val;
      if (opts.get(i.first, &val) == 0) {
        os << delimiter << librbd::image_option_name(i.first) << "=" << val;
        delimiter = ", ";
      }
    } else if (i.second == librbd::UINT64) {
      uint64_t val;
      if (opts.get(i.first, &val) == 0) {
        os << delimiter << librbd::image_option_name(i.first) << "=" << val;
        delimiter = ", ";
      }
    }
  }

  os << "]";

  return os;
}
