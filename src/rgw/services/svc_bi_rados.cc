// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <algorithm>
#include <iterator>

#include <fmt/format.h>

#include "svc_bi_rados.h"
#include "svc_bilog_rados.h"
#include "svc_zone.h"

#include "rgw_asio_thread.h"
#include "rgw_zone.h"
#include "driver/rados/rgw_datalog.h"

#include "driver/rados/shard_io.h"
#include "cls/rgw/cls_rgw_client.h"
#include "common/async/blocked_completion.h"
#include "common/errno.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;
using rgwrados::shard_io::Result;

// 桶目录对象以固定前缀和桶实例标识区分同名桶的不同实例。
static string dir_oid_prefix = ".dir.";

// 基类保存集群配置上下文，分片并发上限从这里读取。
RGWSI_BucketIndex_RADOS::RGWSI_BucketIndex_RADOS(CephContext *cct) : RGWSI_BucketIndex(cct)
{
}

// 在各服务构造后接入索引寻址和同步日志所需的依赖。
void RGWSI_BucketIndex_RADOS::init(RGWSI_Zone *zone_svc,
				   librados::Rados* rados_,
				   RGWSI_BILog_RADOS *bilog_svc,
				   RGWDataChangesLog *datalog_rados_svc)
{
  // 区域服务提供默认放置规则及本区的池映射。
  svc.zone = zone_svc;
  // 后续创建池上下文时复用驱动传入的连接。
  rados = rados_;
  // 桶日志控制记录启停，数据变更日志再通知各分片。
  svc.bilog = bilog_svc;
  svc.datalog_rados = datalog_rados_svc;
}

// 打开目标池并把可复用的上下文交给调用者。
int RGWSI_BucketIndex_RADOS::open_pool(const DoutPrefixProvider *dpp,
                                       const rgw_pool& pool,
                                       librados::IoCtx* index_pool,
                                       bool mostly_omap)
{
  // 允许池不存在时尝试创建，主要存放 OMAP 的新池另设自动伸缩参数。
  return rgw_init_ioctx(dpp, rados, pool, *index_pool, true, mostly_omap);
}

// 根据桶实例的放置配置选择目录所在的池。
int RGWSI_BucketIndex_RADOS::open_bucket_index_pool(const DoutPrefixProvider *dpp,
                                                    const RGWBucketInfo& bucket_info,
                                                    librados::IoCtx* index_pool)
{
  // 显式索引池独立于对象正文使用的数据池。
  const rgw_pool& explicit_pool = bucket_info.bucket.explicit_placement.index_pool;

  // 只要显式池非空就直接返回打开结果，失败也不改走默认规则。
  if (!explicit_pool.empty()) {
    // 显式池不请求 OMAP 专用的建池设置。
    return open_pool(dpp, explicit_pool, index_pool, false);
  }

  // 默认规则来自区域组，实际池映射来自本区。
  auto& zonegroup = svc.zone->get_zonegroup();
  auto& zone_params = svc.zone->get_zone_params();

  // 先使用桶记录的规则，只有规则为空才回退。
  const rgw_placement_rule *rule = &bucket_info.placement_rule;
  if (rule->empty()) {
    rule = &zonegroup.default_placement;
  }
  // 以放置目标名查索引池，不依赖正文的存储类别。
  auto iter = zone_params.placement_pools.find(rule->name);
  // 本区没有对应目标时拒绝寻址，避免访问错误的目录。
  if (iter == zone_params.placement_pools.end()) {
    ldpp_dout(dpp, 0) << "could not find placement rule " << *rule << " within zonegroup " << dendl;
    return -EINVAL;
  }

  // 规则选出的索引池按以 OMAP 为主的用途打开。
  int r = open_pool(dpp, iter->second.index_pool, index_pool, true);
  // 建池或打开失败时原样传播底层错误。
  if (r < 0)
    return r;

  return 0;
}

// 为按键寻址和批量枚举准备相同的池与基础名。
int RGWSI_BucketIndex_RADOS::open_bucket_index_base(const DoutPrefixProvider *dpp,
                                                    const RGWBucketInfo& bucket_info,
                                                    librados::IoCtx* index_pool,
                                                    string *bucket_oid_base)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  // 先取得池上下文，失败时不填充对象名。
  int r = open_bucket_index_pool(dpp, bucket_info, index_pool);
  if (r < 0)
    return r;

  // 池已打开仍需检查实例标识，缺失时不能只用公共前缀。
  if (bucket.bucket_id.empty()) {
    ldpp_dout(dpp, 0) << "ERROR: empty bucket_id for bucket operation" << dendl;
    return -EIO;
  }

  // 拼出未附加代号和分片号的目录名。
  *bucket_oid_base = dir_oid_prefix;
  bucket_oid_base->append(bucket.bucket_id);

  return 0;

}

// 仅需基础目录名的调用者使用这个重载。
int RGWSI_BucketIndex_RADOS::open_bucket_index(const DoutPrefixProvider *dpp,
                                               const RGWBucketInfo& bucket_info,
                                               librados::IoCtx* index_pool,
                                               string *bucket_oid)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  // 按桶的放置规则打开索引池，失败时直接返回。
  int r = open_bucket_index_pool(dpp, bucket_info, index_pool);
  if (r < 0) {
    ldpp_dout(dpp, 20) << __func__ << ": open_bucket_index_pool() returned "
                   << r << dendl;
    return r;
  }

  // 缺少实例标识会使不同桶共用同一名字，按 I/O 错误拒绝。
  if (bucket.bucket_id.empty()) {
    ldpp_dout(dpp, 0) << "ERROR: empty bucket id for bucket operation" << dendl;
    return -EIO;
  }

  // 此处只构造名字，尚未读取或创建目录对象。
  *bucket_oid = dir_oid_prefix;
  bucket_oid->append(bucket.bucket_id);

  return 0;
}

namespace {
// 非零代把代号放在分片号之前，使重分片前后的目录可以并存。
inline std::string
bucket_obj_with_generation(
    std::string_view bucket_oid_base,
    uint64_t gen_id,
    uint32_t shard_id)
{
  return fmt::format("{}.{}.{}", bucket_oid_base, gen_id, shard_id);
}

// 零代沿用只带分片号的历史命名。
inline std::string
bucket_obj_without_generation(std::string_view bucket_oid_base, uint32_t shard_id)
{
  return fmt::format("{}.{}", bucket_oid_base, shard_id);
}
} // namespace

// 按布局将目录基础名展开为以分片号为键的对象表。
static void get_bucket_index_objects(const string& bucket_oid_base,
                                     uint32_t num_shards, uint64_t gen_id,
                                     map<int, string> *_bucket_objects,
                                     int shard_id = -1)
{
  auto& bucket_objects = *_bucket_objects;
  // 分片数为零仍有一个目录对象，批量接口把它放在键零下。
  if (!num_shards) {
    bucket_objects[0] = bucket_oid_base;
  } else {
    // 负数请求全部分片，逐个生成从零开始的对象名。
    if (shard_id < 0) {
      for (uint32_t i = 0; i < num_shards; ++i) {
        // 非零代需要同时编码代号和分片号。
        if (gen_id) {
          bucket_objects[i] = bucket_obj_with_generation(bucket_oid_base, gen_id, i);
        } else {
          // 零代省略代号才能找到原有分片。
          bucket_objects[i] = bucket_obj_without_generation(bucket_oid_base, i);
        }
      }
    } else {
      // 这里只排除大于分片数的值，等于分片数仍会拼名。
      if (std::cmp_greater(shard_id, num_shards)) {
        return;
      } else {
        // 指定单片时也必须遵循相同的代号编码。
        if (gen_id) {
          bucket_objects[shard_id] =
              bucket_obj_with_generation(bucket_oid_base, gen_id, shard_id);
        } else {
          // for backward compatibility, gen_id(0) will not be added in the object name
          bucket_objects[shard_id] =
              bucket_obj_without_generation(bucket_oid_base, shard_id);
        }
      }
    }
  }
}

// 为请求的目录分片构造逻辑实例标识，供调用者与目录结果对应。
static void get_bucket_instance_ids(const RGWBucketInfo& bucket_info,
                                    int num_shards, int shard_id,
                                    map<int, string> *result)
{
  const rgw_bucket& bucket = bucket_info.bucket;
  // 实例标识从桶名和实例号起步，不带物理目录前缀。
  string plain_id = bucket.name + ":" + bucket.bucket_id;

  // 未分片时省略分片后缀，仍用键零与对象表对齐。
  if (!num_shards) {
    (*result)[0] = plain_id;
  } else {
    char buf[16];
    // 负值表示依次为所有分片追加十进制编号。
    if (shard_id < 0) {
      for (int i = 0; i < num_shards; ++i) {
        snprintf(buf, sizeof(buf), ":%d", i);
        (*result)[i] = plain_id + buf;
      }
    } else {
      // 与对象表一样，严格大于分片数时才跳过填充。
      if (shard_id > num_shards) {
        return;
      }
      // 单片只写对应的映射项，不清空调用者已有的内容。
      snprintf(buf, sizeof(buf), ":%d", shard_id);
      (*result)[shard_id] = plain_id + buf;
    }
  }
}

// 一次解析池与布局，为跨分片操作准备寻址表。
int RGWSI_BucketIndex_RADOS::open_bucket_index(const DoutPrefixProvider *dpp,
                                               const RGWBucketInfo& bucket_info,
                                               std::optional<int> _shard_id,
                                               const rgw::bucket_index_layout_generation& idx_layout,
                                               librados::IoCtx* index_pool,
                                               map<int, string> *bucket_objs,
                                               map<int, string> *bucket_instance_ids)
{
  // 未指定分片等同于请求全部目录对象。
  int shard_id = _shard_id.value_or(-1);
  string bucket_oid_base;
  // 打开池并校验桶实例，出错时两张表都不再展开。
  int ret = open_bucket_index_base(dpp, bucket_info, index_pool, &bucket_oid_base);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ << ": open_bucket_index_pool() returned "
                   << ret << dendl;
    return ret;
  }

  // 使用传入代的分片数和代号，允许调用者选取历史布局。
  get_bucket_index_objects(bucket_oid_base, idx_layout.layout.normal.num_shards,
                           idx_layout.gen, bucket_objs, shard_id);
  // 只有需要逻辑标识的调用者才承担第二次枚举。
  if (bucket_instance_ids) {
    get_bucket_instance_ids(bucket_info, idx_layout.layout.normal.num_shards,
                            shard_id, bucket_instance_ids);
  }
  // 成功表示寻址过程结束，未检查表中对象是否存在。
  return 0;
}

// 已知分片号时直接按该代布局生成单个目录对象名。
void RGWSI_BucketIndex_RADOS::get_bucket_index_object(
    const std::string& bucket_oid_base,
    const rgw::bucket_index_normal_layout& normal,
    uint64_t gen_id, int shard_id,
    std::string* bucket_obj)
{
  // 未分片布局忽略传入的分片号和代号。
  if (!normal.num_shards) {
    // By default with no sharding, we use the bucket oid as itself
    (*bucket_obj) = bucket_oid_base;
  } else {
    // 分片布局仅在非零代追加代号，以兼容旧目录。
    if (gen_id) {
      (*bucket_obj) =
        bucket_obj_with_generation(bucket_oid_base, gen_id, shard_id);
      ldout(cct, 10) << "bucket_obj is " << (*bucket_obj) << dendl;
    } else {
      // for backward compatibility, gen_id(0) will not be added in the object name
      (*bucket_obj) = bucket_obj_without_generation(bucket_oid_base, shard_id);
    }
  }
}

// 根据布局指定的散列类型把对象键映射到目录对象。
int RGWSI_BucketIndex_RADOS::get_bucket_index_object(
    const std::string& bucket_oid_base,
    const rgw::bucket_index_normal_layout& normal,
    uint64_t gen_id, const std::string& obj_key,
    std::string* bucket_obj, int* shard_id)
{
  int r = 0;
  // 只识别取模布局，未知类型不能猜测目标分片。
  switch (normal.hash_type) {
    case rgw::BucketHashType::Mod:
      // 未分片时直接使用基础名，避免对零取模。
      if (!normal.num_shards) {
        // By default with no sharding, we use the bucket oid as itself
        (*bucket_obj) = bucket_oid_base;
        // 单对象接口需要返回分片号时用负一标记未分片。
        if (shard_id) {
          *shard_id = -1;
        }
      } else {
        // 用当前布局的分片总数散列，重分片后同一键可能改落其他分片。
        uint32_t sid = bucket_shard_index(obj_key, normal.num_shards);
        // 代号决定目录对象名的格式，不参与键的散列。
        if (gen_id) {
          (*bucket_obj) =
              bucket_obj_with_generation(bucket_oid_base, gen_id, sid);
        } else {
          (*bucket_obj) = bucket_obj_without_generation(bucket_oid_base, sid);
        }
        // 若调用者还要记录分片日志，一并返回刚算出的编号。
        if (shard_id) {
          *shard_id = (int)sid;
        }
      }
      break;
    default:
      // 不支持的散列策略由上层决定如何处理。
      r = -ENOTSUP;
  }
  return r;
}

// 为驱动的 BucketShard 定位当前对象所属的索引分片。
int RGWSI_BucketIndex_RADOS::open_bucket_index_shard(const DoutPrefixProvider *dpp,
                                                     const RGWBucketInfo& bucket_info,
                                                     const string& obj_key,
                                                     rgw_rados_ref* bucket_obj,
                                                     int *shard_id)
{
  string bucket_oid_base;

  // 将索引池上下文直接写入返回引用，池或实例无效时停止。
  int ret = open_bucket_index_base(dpp, bucket_info, &bucket_obj->ioctx, &bucket_oid_base);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ << ": open_bucket_index_pool() returned "
                   << ret << dendl;
    return ret;
  }

  // 驱动优先传入指定的散列来源，否则使用对象名，选片只看本次取得的当前代。
  const auto& current_index = bucket_info.layout.current_index;
  // 使用驱动传来的散列键生成目录名，尚未向目录写入待决项。
  ret = get_bucket_index_object(bucket_oid_base, current_index.layout.normal,
                                current_index.gen, obj_key,
				&bucket_obj->obj.oid, shard_id);
  // 散列策略不受支持时，已打开的池不足以发起索引操作。
  if (ret < 0) {
    ldpp_dout(dpp, 10) << "get_bucket_index_object() returned ret=" << ret << dendl;
    return ret;
  }

  // 普通 PUT 在定位后还要准备索引、写对象头并提交目录更新，寻址成功不代表名字已可列举。
  return 0;
}

// 允许重分片等调用者指定布局和分片号访问目录。
int RGWSI_BucketIndex_RADOS::open_bucket_index_shard(const DoutPrefixProvider *dpp,
                                                     const RGWBucketInfo& bucket_info,
                                                     const rgw::bucket_index_layout_generation& index,
                                                     int shard_id,
                                                     rgw_rados_ref* bucket_obj)
{
  string bucket_oid_base;
  // 复用同一桶实例的池与前缀，解析失败时不再拼名。
  int ret = open_bucket_index_base(dpp, bucket_info, &bucket_obj->ioctx,
				   &bucket_oid_base);
  if (ret < 0) {
    ldpp_dout(dpp, 20) << __func__ << ": open_bucket_index_pool() returned "
                   << ret << dendl;
    return ret;
  }

  // 调用者负责选取有效分片，直接用指定代生成目标对象名。
  get_bucket_index_object(bucket_oid_base, index.layout.normal,
                          index.gen, shard_id, &bucket_obj->obj.oid);

  return 0;
}

// 将多个目录头的异步读取结果分别存入调用方的缓冲表。
struct IndexHeadReader : rgwrados::shard_io::RadosReader {
  // 每个分片独占一个输出缓冲区，表的寿命覆盖整批读取。
  std::map<int, bufferlist>& buffers;

  // 将执行器和池交给读框架，保留外部结果表的引用。
  IndexHeadReader(const DoutPrefixProvider& dpp,
                  boost::asio::any_io_executor ex,
                  librados::IoCtx& ioctx,
                  std::map<int, bufferlist>& buffers)
    : RadosReader(dpp, std::move(ex), ioctx), buffers(buffers)
  {}
  // 为一片构造只读取 OMAP 头的操作。
  void prepare_read(int shard, librados::ObjectReadOperation& op) override {
    auto& bl = buffers[shard];
    // 目录统计在头中，无需枚举对象条目。
    op.omap_get_header(&bl, nullptr);
  }
  // 分片不存在时允许其他读取继续，缓冲区仍由上层统一解码。
  Result on_complete(int, boost::system::error_code ec) override {
    // ignore ENOENT
    // 其余读取错误让整批操作报错。
    if (ec && ec != boost::system::errc::no_such_file_or_directory) {
      return Result::Error;
    } else {
      return Result::Success;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "read dir headers: ";
  }
};

// 读取指定布局的目录头并按分片顺序追加解码结果。
int RGWSI_BucketIndex_RADOS::cls_bucket_head(const DoutPrefixProvider *dpp,
                                             const RGWBucketInfo& bucket_info,
                                             const rgw::bucket_index_layout_generation& idx_layout,
                                             int shard_id,
                                             vector<rgw_bucket_dir_header> *headers,
                                             map<int, string> *bucket_instance_ids,
                                             optional_yield y)
{
  librados::IoCtx index_pool;
  map<int, string> oids;
  // 先确定本批分片，按需同步填充实例标识。
  int r = open_bucket_index(dpp, bucket_info, shard_id, idx_layout, &index_pool, &oids, bucket_instance_ids);
  // 寻址失败时不会启动任何目录头读取。
  if (r < 0)
    return r;

  // read omap headers into bufferlists
  std::map<int, bufferlist> buffers;

  // 限制同时在途的分片读取数，分片总数可以更大。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 有协程时复用其执行器，挂起期间保留栈上结果表。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto reader = IndexHeadReader{*dpp, ex, index_pool, buffers};

    // 等整批读取结束才恢复协程并检查汇总错误。
    rgwrados::shard_io::async_reads(reader, oids, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时用串行执行器协调分片完成事件。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto reader = IndexHeadReader{*dpp, ex, index_pool, buffers};

    maybe_warn_about_blocking(dpp);
    // 阻塞到完成通知到达，确保读取器不再引用局部缓冲区。
    rgwrados::shard_io::async_reads(reader, oids, max_aio,
                                    ceph::async::use_blocked[ec]);
  }
  // 分片读取失败时跳过解码，返回对应的负错误码。
  if (ec) {
    return ceph::from_error_code(ec);
  }

  try {
    // 按映射的键序追加目录头，输出向量下标不一定等于分片号。
    std::transform(buffers.begin(), buffers.end(),
                   std::back_inserter(*headers),
                   [] (const auto& kv) {
                     rgw_bucket_dir_header header;
                     auto p = kv.second.cbegin();
                     // 读取阶段容忍了对象缺失，此处仍要求缓冲区能解出目录头。
                     decode(header, p);
                     return header;
                   });
  // 解码出错不撤回已追加的头，调用者应以返回码判断整批是否可用。
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }
  return 0;
}

// init_index() is all-or-nothing so if we fail to initialize all shards,
// we undo the creation of others. RevertibleWriter provides these semantics
// 初始化使用支持回退的分片写入器，某片失败后可安排补偿删除。
struct IndexInitWriter : rgwrados::shard_io::RadosRevertibleWriter {
  // 标记是否要求目标 OSD 支持记录重分片期间的变更。
  bool judge_support_logrecord;

  // 为整批分片固定同一能力检查策略。
  IndexInitWriter(const DoutPrefixProvider& dpp,
                  boost::asio::any_io_executor ex,
                  librados::IoCtx& ioctx,
                  bool judge_support_logrecord)
    : RadosRevertibleWriter(dpp, std::move(ex), ioctx),
      judge_support_logrecord(judge_support_logrecord)
  {}
  // 将排他创建和目录初始化合入同一分片写操作。
  void prepare_write(int shard, librados::ObjectWriteOperation& op) override {
    // don't overwrite. fail with EEXIST if a shard already exists
    // 排他创建可防止重试时重置已存在的目录头。
    op.create(true);
    // 要求日志能力时选择新版初始化方法，让旧 OSD 显式报错。
    if (judge_support_logrecord) {
      // fail with EOPNOTSUPP if the osd doesn't support the reshard log
      cls_rgw_bucket_init_index2(op);
    } else {
      // 无此要求时沿用旧初始化接口。
      cls_rgw_bucket_init_index(op);
    }
  }
  // 批次失败时为框架判定成功的分片准备删除操作。
  void prepare_revert(int shard, librados::ObjectWriteOperation& op) override {
    // on failure, remove any of the shards we successfully created
    // 补偿以整个目录对象为单位，删除失败由框架记录。
    op.remove();
  }
  // 将已存在归入成功，因此其他分片失败时它也可能被安排回退。
  Result on_complete(int, boost::system::error_code ec) override {
    // ignore EEXIST
    // 除已存在外的错误触发整批失败和补偿流程。
    if (ec && ec != boost::system::errc::file_exists) {
      return Result::Error;
    } else {
      return Result::Success;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "init index shards: ";
  }
};

// 为指定布局初始化一组目录对象，等待写入或回退流程结束。
int RGWSI_BucketIndex_RADOS::init_index(const DoutPrefixProvider *dpp,
                                        optional_yield y,
                                        const RGWBucketInfo& bucket_info,
                                        const rgw::bucket_index_layout_generation& idx_layout,
                                        bool judge_support_logrecord)
{
  // 只有普通索引需要创建这些目录对象。
  if (idx_layout.layout.type != rgw::BucketIndexType::Normal) {
    return 0;
  }

  librados::IoCtx index_pool;

  string dir_oid = dir_oid_prefix;
  // 先按桶放置规则取得池，失败时尚未提交分片创建。
  int r = open_bucket_index_pool(dpp, bucket_info, &index_pool);
  if (r < 0) {
    return r;
  }

  // 直接拼接实例号，调用者需提供已确定的桶实例。
  dir_oid.append(bucket_info.bucket.bucket_id);

  map<int, string> bucket_objs;
  // 展开目标代的全部对象名，重分片时目标代可以尚未切为当前代。
  get_bucket_index_objects(dir_oid, idx_layout.layout.normal.num_shards, idx_layout.gen, &bucket_objs);

  // 用配置的在途请求上限控制并行建片数量。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 可让出执行权时在调用协程的执行器上协调写入。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    // 将能力要求传给每片的初始化操作。
    auto writer = IndexInitWriter{*dpp, ex, index_pool, judge_support_logrecord};

    // 等待批次收尾，不能在首片成功时就宣告整代可用。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时串行调度完成处理，底层分片写入仍可并发。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = IndexInitWriter{*dpp, ex, index_pool, judge_support_logrecord};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待框架结束本批写入及必要的补偿。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 返回批次错误，补偿失败不会替换最初的写入错误。
  return ceph::from_error_code(ec);
}

// 目录清理允许重复执行，已删除的分片无需恢复。
struct IndexCleanWriter : rgwrados::shard_io::RadosWriter {
  // 将清理操作绑定到已解析的索引池。
  IndexCleanWriter(const DoutPrefixProvider& dpp,
                   boost::asio::any_io_executor ex,
                   librados::IoCtx& ioctx)
    : RadosWriter(dpp, std::move(ex), ioctx)
  {}
  // 每片删除整个索引对象，不遍历桶中的正文。
  void prepare_write(int shard, librados::ObjectWriteOperation& op) override {
    op.remove();
  }
  // 将不存在视为已达到删除目标。
  Result on_complete(int, boost::system::error_code ec) override {
    // ignore ENOENT
    // 其他错误需要上报，已成功的删除不会被撤销。
    if (ec && ec != boost::system::errc::no_such_file_or_directory) {
      return Result::Error;
    } else {
      return Result::Success;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "clean index shards: ";
  }
};

// 删除指定代的索引，避免按新布局误删其他代。
int RGWSI_BucketIndex_RADOS::clean_index(const DoutPrefixProvider *dpp,
                                         optional_yield y,
                                         const RGWBucketInfo& bucket_info,
                                         const rgw::bucket_index_layout_generation& idx_layout)
{
  // 非普通布局没有这里负责清理的目录分片。
  if (idx_layout.layout.type != rgw::BucketIndexType::Normal) {
    return 0;
  }

  librados::IoCtx index_pool;

  std::string dir_oid = dir_oid_prefix;
  // 打开索引池失败时不启动删除。
  int r = open_bucket_index_pool(dpp, bucket_info, &index_pool);
  if (r < 0) {
    return r;
  }

  // 仅用实例标识构造公共前缀，分片后缀由布局决定。
  dir_oid.append(bucket_info.bucket.bucket_id);

  std::map<int, std::string> bucket_objs;
  // 用待清理代自身的分片数枚举删除目标。
  get_bucket_index_objects(dir_oid, idx_layout.layout.normal.num_shards,
                           idx_layout.gen, &bucket_objs);

  // 限制并行删除的分片数。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 有协程时挂起等待各片删除结束。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto writer = IndexCleanWriter{*dpp, ex, index_pool};

    // 清理使用普通写入器，某片失败不会重建已删分片。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时在系统执行器上串行处理完成事件。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = IndexCleanWriter{*dpp, ex, index_pool};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待删除批次结束再释放局部对象表。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 返回批次状态，部分删除后仍可用同一布局重试。
  return ceph::from_error_code(ec);
}

// 从目录头统计当前桶的主对象数量和容量。
int RGWSI_BucketIndex_RADOS::read_stats(const DoutPrefixProvider *dpp,
                                        const RGWBucketInfo& bucket_info,
                                        RGWBucketEnt *result,
                                        optional_yield y)
{
  vector<rgw_bucket_dir_header> headers;

  // 先填桶身份，读取失败时其余统计字段尚未重置。
  result->bucket = bucket_info.bucket;
  // 请求当前代所有分片的头，统计不需要逻辑实例标识。
  int r = cls_bucket_head(dpp, bucket_info, bucket_info.layout.current_index, RGW_NO_SHARD, &headers, nullptr, y);
  // 有一片读取或解码失败就放弃本次汇总。
  if (r < 0) {
    return r;
  }

  // 清零输出计数，避免把上一轮结果累加进来。
  result->count = 0; 
  result->size = 0; 
  result->size_rounded = 0; 

  auto hiter = headers.begin();
  // 逐片累加各自的主对象分类。
  for (; hiter != headers.end(); ++hiter) {
    // 只计入 Main，排除其他类别的内部条目。
    RGWObjCategory category = RGWObjCategory::Main;
    auto iter = (hiter->stats).find(category);
    // 没有主对象统计的分片贡献为零。
    if (iter != hiter->stats.end()) {
      struct rgw_bucket_category_stats& stats = iter->second;
      // 条目数、计费字节数和取整后的字节数分别累加。
      result->count += stats.num_entries;
      result->size += stats.total_size;
      result->size_rounded += stats.total_size_rounded;
    }
  }

  // 连同桶的放置规则返回，方便上层按放置目标归类。
  result->placement_rule = std::move(bucket_info.placement_rule);

  return 0;
}

// 各片独立读取重分片状态，允许上层比较分片间的进度。
struct ReshardStatusReader : rgwrados::shard_io::RadosReader {
  // 以分片号保存对象类返回的编码结果。
  std::map<int, bufferlist>& buffers;

  // 读取器借用本次查询的缓冲表直到批次结束。
  ReshardStatusReader(const DoutPrefixProvider& dpp,
                      boost::asio::any_io_executor ex,
                      librados::IoCtx& ioctx,
                      std::map<int, bufferlist>& buffers)
    : RadosReader(dpp, std::move(ex), ioctx), buffers(buffers)
  {}
  // 为当前分片指定独立的结果位置。
  void prepare_read(int shard, librados::ObjectReadOperation& op) override {
    auto& bl = buffers[shard];
    // 请求对象类返回该片记录的新实例信息。
    cls_rgw_get_bucket_resharding(op, bl);
  }
  // 缺片时先放行读取批次，后续仍需解码对应结果。
  Result on_complete(int, boost::system::error_code ec) override {
    // ignore ENOENT
    // 非缺片错误直接使本批状态查询失败。
    if (ec && ec != boost::system::errc::no_such_file_or_directory) {
      return Result::Error;
    } else {
      return Result::Success;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "get resharding status: ";
  }
};

// 收集当前代各分片记录的重分片状态。
int RGWSI_BucketIndex_RADOS::get_reshard_status(const DoutPrefixProvider *dpp,
                                                optional_yield y,
                                                const RGWBucketInfo& bucket_info,
                                                list<cls_rgw_bucket_instance_entry> *status)
{
  map<int, string> bucket_objs;

  librados::IoCtx index_pool;

  // 不指定单片，按当前布局展开完整目录表。
  int r = open_bucket_index(dpp, bucket_info,
                            std::nullopt,
                            bucket_info.layout.current_index,
                            &index_pool,
                            &bucket_objs,
                            nullptr);
  // 无法定位目录时不向状态列表追加结果。
  if (r < 0) {
    return r;
  }

  std::map<int, bufferlist> buffers;
  // 并发上限按在途分片请求数计算。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 协程路径复用调用者的执行器和本地缓冲表。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto reader = ReshardStatusReader{*dpp, ex, index_pool, buffers};

    // 挂起直到框架完成本批读取，再统一解码。
    rgwrados::shard_io::async_reads(reader, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 普通线程用串行执行器调度各片完成回调。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto reader = ReshardStatusReader{*dpp, ex, index_pool, buffers};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待结果，防止读取器引用已销毁的缓冲表。
    rgwrados::shard_io::async_reads(reader, bucket_objs, max_aio,
                                    ceph::async::use_blocked[ec]);
  }
  // 汇总读取失败时不尝试解释部分响应。
  if (ec) {
    return ceph::from_error_code(ec);
  }

  try {
    // 按分片号顺序追加记录，保留调用者已有的列表内容。
    std::transform(buffers.begin(), buffers.end(),
                   std::back_inserter(*status),
                   [] (const auto& kv) {
                     cls_rgw_bucket_instance_entry entry;
                     // 从对象类响应中取出新实例及其重分片状态。
                     cls_rgw_get_bucket_resharding_decode(kv.second, entry);
                     return entry;
                   });
  // 空响应或损坏的编码可能在此报错，已追加的记录仍留在列表中。
  } catch (const ceph::buffer::error&) {
    return -EIO;
  }

  return 0;
}

// 将同一个重分片状态写到多个目录分片。
struct ReshardStatusWriter : rgwrados::shard_io::RadosWriter {
  // 按值保存本批目标状态，供各片构造请求。
  cls_rgw_reshard_status status;
  // 初始化写入器时同时绑定索引池和目标状态。
  ReshardStatusWriter(const DoutPrefixProvider& dpp,
                      boost::asio::any_io_executor ex,
                      librados::IoCtx& ioctx,
                      cls_rgw_reshard_status status)
    : RadosWriter(dpp, std::move(ex), ioctx), status(status)
  {}
  // 每片独立提交状态变更，跨片没有原子切换。
  void prepare_write(int, librados::ObjectWriteOperation& op) override {
    // 由对象类修改目录中记录的重分片状态。
    cls_rgw_set_bucket_resharding(op, status);
  }
  void add_prefix(std::ostream& out) const override {
    out << "set resharding status: ";
  }
};

// 向当前代所有分片下发重分片状态。
int RGWSI_BucketIndex_RADOS::set_reshard_status(const DoutPrefixProvider *dpp,
                                                optional_yield y,
                                                const RGWBucketInfo& bucket_info,
                                                cls_rgw_reshard_status status)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;

  // 从桶信息确定本次状态变更覆盖的分片集合。
  int r = open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  // 解析失败时保留原错误，不尝试只修改部分分片。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: " << __func__ <<
      ": unable to open bucket index, r=" << r << " (" <<
      cpp_strerror(-r) << ")" << dendl;
    return r;
  }

  // 以配置上限约束并发状态写入。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 存在协程时在其执行器上推进各片状态。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto writer = ReshardStatusWriter{*dpp, ex, index_pool, status};

    // 等待写入汇总结果，某片失败不会撤销其他片的状态。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时由串行执行器协调各片回调。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = ReshardStatusWriter{*dpp, ex, index_pool, status};

    maybe_warn_about_blocking(dpp);
    // 阻塞到状态写入批次结束。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 返回整批结果，出错时各片状态可能不同。
  return ceph::from_error_code(ec);
}

// 按分片反复裁剪重分片日志，直到对象类明确报告已空。
struct ReshardTrimWriter : rgwrados::shard_io::RadosWriter {
  using RadosWriter::RadosWriter;
  // 每次只为当前分片构造一轮裁剪。
  void prepare_write(int, librados::ObjectWriteOperation& op) override {
    // 让对象类选择本批可清除的日志条目。
    cls_rgw_bucket_reshard_log_trim(op);
  }
  // 把对象类的批次返回值转换成调度器的继续或结束信号。
  Result on_complete(int, boost::system::error_code ec) override {
    // keep trimming until ENODATA (no_message_available)
    // 本轮成功表示还需再查同一片，不能据此判定日志已空。
    if (!ec) {
      return Result::Retry;
    // 收到 ENODATA 才将该片标为完成。
    } else if (ec == boost::system::errc::no_message_available) {
      return Result::Success;
    } else {
      // 其他错误终止正常裁剪流程，已清除的批次不会恢复。
      return Result::Error;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "trim reshard logs: ";
  }
};

// 对当前布局逐片清空重分片使用的日志。
int RGWSI_BucketIndex_RADOS::trim_reshard_log(const DoutPrefixProvider* dpp,
                                              optional_yield y,
                                              const RGWBucketInfo& bucket_info)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;

  // 打开全部当前分片，定位失败时尚未裁剪。
  int r = open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  if (r < 0) {
    return r;
  }

  // 限制同时进行的分片操作数，单片可执行多轮。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 协程路径将重试调度交给原执行器。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto writer = ReshardTrimWriter{*dpp, ex, index_pool};

    // 等到各片完成或批次失败才恢复调用方。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时在串行执行器上协调重复投递。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = ReshardTrimWriter{*dpp, ex, index_pool};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待包含重试在内的裁剪结果。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 将调度器保留的错误转换为 RGW 返回码。
  return ceph::from_error_code(ec);
}

// 逐片设置目录中待决操作标签的过期时间。
struct TagTimeoutWriter : rgwrados::shard_io::RadosWriter {
  // 超时以秒计，零让对象类继续查全局配置或默认值。
  uint64_t timeout;
  // 将本次超时值复制给各片共用的写入器。
  TagTimeoutWriter(const DoutPrefixProvider& dpp,
                   boost::asio::any_io_executor ex,
                   librados::IoCtx& ioctx,
                   uint64_t timeout)
    : RadosWriter(dpp, std::move(ex), ioctx), timeout(timeout)
  {}
  // 为当前分片准备目录头更新。
  void prepare_write(int, librados::ObjectWriteOperation& op) override {
    // 这里只设置时限，待决标签由后续索引处理判断是否过期。
    cls_rgw_bucket_set_tag_timeout(op, timeout);
  }
  void add_prefix(std::ostream& out) const override {
    out << "set tag timeouts: ";
  }
};

// 更新当前代全部分片的标签超时设置。
int RGWSI_BucketIndex_RADOS::set_tag_timeout(const DoutPrefixProvider* dpp,
                                             optional_yield y,
                                             const RGWBucketInfo& bucket_info,
                                             uint64_t timeout)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;

  // 先定位全部目录对象，寻址失败时不发出设置请求。
  int r = open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  if (r < 0) {
    return r;
  }

  // 控制同时更新的目录头数量。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 有协程时复用当前执行器等待设置完成。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto writer = TagTimeoutWriter{*dpp, ex, index_pool, timeout};

    // 挂起到分片写入批次结束，传入的秒数不限制本次等待。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 普通线程路径由系统执行器串行处理完成回调。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = TagTimeoutWriter{*dpp, ex, index_pool, timeout};

    maybe_warn_about_blocking(dpp);
    // 阻塞到所有在途操作收尾后再返回。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 返回设置结果，部分失败不会自动恢复之前的超时值。
  return ceph::from_error_code(ec);
}

struct CheckReader : rgwrados::shard_io::RadosReader {
  std::map<int, bufferlist>& buffers;

  CheckReader(const DoutPrefixProvider& dpp,
              boost::asio::any_io_executor ex,
              librados::IoCtx& ioctx,
              std::map<int, bufferlist>& buffers)
    : RadosReader(dpp, std::move(ex), ioctx), buffers(buffers)
  {}
  void prepare_read(int shard, librados::ObjectReadOperation& op) override {
    auto& bl = buffers[shard];
    cls_rgw_bucket_check_index(op, bl);
  }
  void add_prefix(std::ostream& out) const override {
    out << "check index shards: ";
  }
};

int RGWSI_BucketIndex_RADOS::check_index(const DoutPrefixProvider *dpp, optional_yield y,
                                         const RGWBucketInfo& bucket_info,
                                         std::map<int, bufferlist>& buffers)
{
  librados::IoCtx index_pool;
  std::map<int, std::string> bucket_objs;

  int r = open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  if (r < 0) {
    return r;
  }

  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto reader = CheckReader{*dpp, ex, index_pool, buffers};

    rgwrados::shard_io::async_reads(reader, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto reader = CheckReader{*dpp, ex, index_pool, buffers};

    maybe_warn_about_blocking(dpp);
    rgwrados::shard_io::async_reads(reader, bucket_objs, max_aio,
                                    ceph::async::use_blocked[ec]);
  }
  return ceph::from_error_code(ec);
}

// 通过对象类重算索引统计，不从数据池重新生成对象名。
struct RebuildWriter : rgwrados::shard_io::RadosWriter {
  using RadosWriter::RadosWriter;
  // 为每个目标目录构造独立的重建请求。
  void prepare_write(int, librados::ObjectWriteOperation& op) override {
    // 将扫描条目和重写目录头交给该分片所在的 OSD。
    cls_rgw_bucket_rebuild_index(op);
  }
  void add_prefix(std::ostream& out) const override {
    out << "rebuild index shards: ";
  }
};

// 对当前代所有分片重建索引统计。
int RGWSI_BucketIndex_RADOS::rebuild_index(const DoutPrefixProvider *dpp,
                                           optional_yield y,
                                           const RGWBucketInfo& bucket_info)
{
  librados::IoCtx index_pool;
  map<int, string> bucket_objs;

  // 先确定本轮重建目标，寻址失败时不启动扫描。
  int r = open_bucket_index(dpp, bucket_info, std::nullopt, bucket_info.layout.current_index, &index_pool, &bucket_objs, nullptr);
  if (r < 0) {
    return r;
  }

  // 控制同时执行重建的分片数。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 有协程时使用调用者的执行器协调写入。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto writer = RebuildWriter{*dpp, ex, index_pool};

    // 等待重建批次结束，各片独立更新自身的目录头。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时通过串行执行器处理完成事件。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto writer = RebuildWriter{*dpp, ex, index_pool};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待在途重建请求收尾。
    rgwrados::shard_io::async_writes(writer, bucket_objs, max_aio,
                                     ceph::async::use_blocked[ec]);
  }
  // 传播批次错误，已重建的分片没有回退操作。
  return ceph::from_error_code(ec);
}

// 从每片取得候选目录项，跨片归并和待决项核查留给驱动。
struct ListReader : rgwrados::shard_io::RadosReader {
  // 首次查询使用调用者给出的起始键。
  const cls_rgw_obj_key& start_obj;
  // 限制候选对象名的前缀。
  const std::string& prefix;
  // 指定将名字归并为公共前缀的分隔符。
  const std::string& delimiter;
  // 每片单次请求的条目上限，独立于最终返回给客户端的条数。
  uint32_t num_entries;
  // 决定对象类是否列出对象的不同版本。
  bool list_versions;
  // 调用者持有分片结果表，重试时沿用各自的游标。
  std::map<int, rgw_cls_list_ret>& results;

  // 绑定本轮共享的查询条件和可跨重试保留的分片结果。
  ListReader(const DoutPrefixProvider& dpp,
             boost::asio::any_io_executor ex,
             librados::IoCtx& ioctx,
             const cls_rgw_obj_key& start_obj,
             const std::string& prefix,
             const std::string& delimiter,
             uint32_t num_entries, bool list_versions,
             std::map<int, rgw_cls_list_ret>& results)
    : RadosReader(dpp, std::move(ex), ioctx),
      start_obj(start_obj), prefix(prefix), delimiter(delimiter),
      num_entries(num_entries), list_versions(list_versions),
      results(results)
  {}
  // 每次投递前重新选取该片的起始位置。
  void prepare_read(int shard, librados::ObjectReadOperation& op) override {
    // set the marker depending on whether we've already queried this
    // shard and gotten a RGWBIAdvanceAndRetryError (defined
    // constant) return value; if we have use the marker in the return
    // to advance the search, otherwise use the marker passed in by the
    // caller
    // 按分片号取结果槽，其他片推进的游标不会影响本片。
    auto& result = results[shard];
    // 尚无返回游标才使用公共起点，避免重试时重复扫描。
    const cls_rgw_obj_key& marker =
        result.marker.empty() ? start_obj : result.marker;
    // 将过滤条件和本片输出一并交给对象类列举操作。
    cls_rgw_bucket_list_op(op, marker, prefix, delimiter,
                           num_entries, list_versions, &result);
  }
  // 区分需要推进游标的返回码与真正的读取错误。
  Result on_complete(int, boost::system::error_code ec) override {
    // 只有专用返回码要求调度器重新读取这一片。
    if (ec.value() == -RGWBIAdvanceAndRetryError) {
      return Result::Retry;
    // 其他错误直接上报，不能把失败解释为已经列完。
    } else if (ec) {
      return Result::Error;
    } else {
      // 本轮成功即可交给驱动，含待决标签的候选项还可能需要核对实际对象状态。
      return Result::Success;
    }
  }
  void add_prefix(std::ostream& out) const override {
    out << "sharded list objects: ";
  }
};

// 并发读取调用者选中的索引分片，保留各片独立的列举结果。
int RGWSI_BucketIndex_RADOS::list_objects(const DoutPrefixProvider* dpp, optional_yield y,
                                          librados::IoCtx& index_pool,
                                          const std::map<int, string>& bucket_objs,
                                          const cls_rgw_obj_key& start_obj,
                                          const std::string& prefix,
                                          const std::string& delimiter,
                                          uint32_t num_entries, bool list_versions,
                                          std::map<int, rgw_cls_list_ret>& results)
{
  // 并发上限约束在途读请求，与每片返回条数无关。
  const size_t max_aio = cct->_conf->rgw_bucket_index_max_aio;
  boost::system::error_code ec;
  // 在调用协程的执行器上保留查询条件和结果引用。
  if (y) {
    // run on the coroutine's executor and suspend until completion
    auto yield = y.get_yield_context();
    auto ex = yield.get_executor();
    auto reader = ListReader{*dpp, ex, index_pool, start_obj, prefix, delimiter,
                             num_entries, list_versions, results};

    // 挂起至分片读取及必要的游标重试结束。
    rgwrados::shard_io::async_reads(reader, bucket_objs, max_aio, yield[ec]);
  } else {
    // run a strand on the system executor and block on a condition variable
    // 无协程时串行调度完成事件，避免并行修改结果表结构。
    auto ex = boost::asio::make_strand(boost::asio::system_executor{});
    auto reader = ListReader{*dpp, ex, index_pool, start_obj, prefix, delimiter,
                             num_entries, list_versions, results};

    maybe_warn_about_blocking(dpp);
    // 阻塞等待本批收尾，读取器借用的参数在此期间仍然有效。
    rgwrados::shard_io::async_reads(reader, bucket_objs, max_aio,
                                    ceph::async::use_blocked[ec]);
  }
  // 批次失败时结果表可能已有部分数据，调用者应先判断返回码。
  return ceph::from_error_code(ec);
}

// 桶实例覆盖前，根据数据同步开关的变化调整日志。
int RGWSI_BucketIndex_RADOS::handle_overwrite(const DoutPrefixProvider *dpp,
                                              const RGWBucketInfo& info,
                                              const RGWBucketInfo& orig_info,
					      optional_yield y)
{
  // 比较即将写入的配置与原实例的同步状态。
  bool new_sync_enabled = info.datasync_flag_enabled();
  bool old_sync_enabled = orig_info.datasync_flag_enabled();

  // 开关未变时无需重复写入启停记录。
  if (old_sync_enabled == new_sync_enabled) {
    return 0; // datasync flag didn't change
  }
  // 没有桶日志布局就没有可切换的日志。
  if (info.layout.logs.empty()) {
    return 0; // no bilog
  }
  // 只对最新日志代操作，旧代可能仍保留供同步追赶。
  const auto& bilog = info.layout.logs.back();
  // 未知日志布局无法确定通知范围，在修改日志前拒绝。
  if (bilog.layout.type != rgw::BucketLogType::InIndex &&
      bilog.layout.type != rgw::BucketLogType::FIFO) {
    return -ENOTSUP;
  }
  // 按日志自身的布局计算分片数，不能直接套用当前目录分片数。
  const int shards_num = (bilog.layout.type == rgw::BucketLogType::FIFO)
      ? rgw::num_shards(bilog.layout.fifo)
      : rgw::num_shards(bilog.layout.in_index);

  int ret;
  // 根据新开关状态对全部日志分片发出停止或启动请求。
  if (!new_sync_enabled) {
    ret = svc.bilog->log_stop(dpp, y, info, bilog, -1);
  } else {
    ret = svc.bilog->log_start(dpp, y, info, bilog, -1);
  }
  // 启停失败直接返回，不再登记数据变更。
  if (ret < 0) {
    ldpp_dout(dpp, -1) << "ERROR: failed writing bilog (bucket=" << info.bucket << "); ret=" << ret << dendl;
    return ret;
  }

  // 逐个登记日志分片，使同步端能够发现这次变化。
  for (int i = 0; i < shards_num; ++i) {
    ret = svc.datalog_rados->add_entry(dpp, info, bilog, i, y);
    // 单片登记失败只记日志，循环仍会继续尝试其余分片。
    if (ret < 0) {
      ldpp_dout(dpp, -1) << "ERROR: failed writing data log (info.bucket=" << info.bucket << ", shard_id=" << i << ")" << dendl;
    } // datalog error is now fatal, so we'll error on semaphore increment failure
  }

  // 返回最后一次调用的结果，较早的登记错误可能被后续成功覆盖。
  return ret;
}
