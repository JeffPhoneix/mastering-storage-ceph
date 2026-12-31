// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <optional>
#include "rgw_data_access.h"
#include "rgw_acl_s3.h"
#include "rgw_aio_throttle.h"
#include "rgw_compression.h"
#include "rgw_cksum.h"
#include "common/BackTrace.h"

#define dout_subsys ceph_subsys_rgw

// 按正文顺序累积摘要，S 必须与算法 H 输出的字节数一致。
template<class H, size_t S>
class RGWEtag
{
  // 各块共用一份摘要状态，分块边界不参与计算。
  H hash;

public:
  // 按摘要类型配置用于生成实体标签的上下文。
  RGWEtag() {
    // 仅 MD5 实例需要为非安全用途设置此标志。
    if constexpr (std::is_same_v<H, MD5>) {
      // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
      hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    }
  }

  // 按字节长度追加二进制正文，中间的零字节也参与摘要。
  void update(const char *buf, size_t len) {
    hash.Update((const unsigned char *)buf, len);
  }

  // 在缓冲链移交给写入链之前读取本块原始字节。
  void update(bufferlist& bl) {
    // 空块不改变摘要，也无需取得连续数据地址。
    if (bl.length() > 0) {
      update(bl.c_str(), bl.length());
    }
  }

  // 字符串输入只计入实际内容，不含末尾终止符。
  void update(const std::string& s) {
    // 空串沿用此前的摘要状态。
    if (!s.empty()) {
      update(s.c_str(), s.size());
    }
  }
  // 结束本轮摘要计算，调用方可传空指针放弃文本结果。
  void finish(std::string *etag) {
    // 暂存固定长度的二进制摘要，尚未转成十六进制。
    char etag_buf[S];

    // 即使正文为空也要取出对应的完整摘要。
    hash.Final((unsigned char *)etag_buf);
    // 仅在提供输出位置时覆盖先前的标签文本。
    if (etag) {
      etag->clear();
      // 每个摘要字节会追加两个十六进制字符。
      etag->reserve(S * 2);
      buf_to_hex(etag_buf, std::back_inserter(*etag));
    }
  }
};

// 整对象写入缺少可用标签时使用正文的 MD5 摘要。
using RGWMD5Etag = RGWEtag<MD5, CEPH_CRYPTO_MD5_DIGESTSIZE>;

// 保存调用方选定的 SAL 驱动，后续加载和写入使用同一后端。
RGWDataAccess::RGWDataAccess(rgw::sal::Driver* _driver) : driver(_driver)
{
}

// 两种桶初始化方式都在取得属性后解析桶访问策略。
int RGWDataAccess::Bucket::finish_init()
{
  // 后续写入从这份策略取得属主。
  auto iter = attrs.find(RGW_ATTR_ACL);
  // 缺少 ACL 仍允许初始化成功，此处不会从桶信息补建策略。
  if (iter == attrs.end()) {
    return 0;
  }

  // 从 ACL 属性值起点解码，保留原始属性供桶句柄持有。
  bufferlist::const_iterator bliter = iter->second.begin();
  try {
    // 将编码策略还原到桶成员，供同桶对象复用。
    policy.decode(bliter);
  } catch (buffer::error& err) {
    // 已有属性但内容无法解码时向调用方报告读入错误。
    return -EIO;
  }

  return 0;
}

// 经驱动加载桶，把临时 SAL 句柄中的元数据复制到本地快照。
int RGWDataAccess::Bucket::init(const DoutPrefixProvider *dpp, optional_yield y)
{
  // 本次加载独占返回的桶句柄，函数退出时释放。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 查找键只包含租户和桶名，构造时保存的 bucket_id 未传入。
  int ret = sd->driver->load_bucket(dpp, rgw_bucket(tenant, name), &bucket, y);
  // 查找失败时不读取输出句柄，保留驱动错误码。
  if (ret < 0) {
    return ret;
  }

  // 保留驱动解析出的桶身份、放置规则和版本配置。
  bucket_info = bucket->get_info();
  // 记录桶本身的修改时刻，不用它初始化对象时间。
  mtime = bucket->get_modification_time();
  // 从同一桶句柄取得包含 ACL 的属性表。
  attrs = bucket->get_attrs();

  // 桶查找成功后仍可能因策略损坏而失败。
  return finish_init();
}

// 直接复制现有桶快照，这条路径没有独立的桶修改时间输入。
int RGWDataAccess::Bucket::init(const RGWBucketInfo& _bucket_info,
				const std::map<std::string, bufferlist>& _attrs)
{
  bucket_info = _bucket_info;
  attrs = _attrs;

  // 调用方提供的属性也遵循相同的缺失和解码错误约定。
  return finish_init();
}

// 按给定键创建本地对象句柄，无需先查询对象是否存在。
int RGWDataAccess::Bucket::get_object(const rgw_obj_key& key,
				      ObjectRef *obj) {
  // 让新对象持有当前桶，调用方替换桶引用后仍能使用这份快照。
  obj->reset(new Object(sd, shared_from_this(), key));
  return 0;
}

// 将内存中的完整正文分块交给 SAL 原子写入器，再提交对象属性。
int RGWDataAccess::Object::put(bufferlist& data,
			       std::map<std::string, bufferlist>& attrs,
                               const DoutPrefixProvider *dpp,
                               optional_yield y)
{
  // 从访问入口取得驱动和配置上下文，沿用加载桶时选定的后端。
  rgw::sal::Driver* driver = sd->driver;
  CephContext *cct = driver->ctx();

  // 此处生成的 32 字符随机串未传给写入器，实际操作标记来自下方的请求号。
  std::string tag;
  append_rand_alpha(cct, tag, tag, 32);

  // 复用桶初始化时的配置，本次写入不再按名加载桶。
  RGWBucketInfo& bucket_info = bucket->bucket_info;

  // 该局部限流器未传入 SAL，RADOS 工厂会按字节窗口和 y 另建限流器。
  rgw::BlockingAioThrottle aio(driver->ctx()->_conf->rgw_put_obj_min_window_size);

  // 用快照生成后端桶句柄，其寿命覆盖下面的对象和写入器。
  std::unique_ptr<rgw::sal::Bucket> b = driver->get_bucket(bucket_info);
  // 在该桶内绑定对象键，保留调用方可能指定的实例名。
  std::unique_ptr<rgw::sal::Object> obj = b->get_object(key);

  // 写入器使用桶策略的属主，独立设置的对象 ACL 不改变此参数。
  auto& owner = bucket->policy.get_owner();

  // 将驱动分配的请求号转换成区域内唯一的写操作标记。
  std::string req_id = driver->zone_unique_id(driver->get_new_req_id());

  // 保持写入器存活到提交或提前返回，过滤器只借用它。
  std::unique_ptr<rgw::sal::Writer> processor;

  // 仅在桶启用版本控制且键未指定实例时，为此次写入生成新版本。
  if (bucket_info.versioning_enabled() && obj->get_instance().empty()) {
    obj->gen_rand_obj_instance_name();
  }

  // 不另传尾部放置规则，把逻辑头序号和请求标记交给后端。
  processor = driver->get_atomic_writer(dpp, y, obj.get(), owner,
				       nullptr, olh_epoch, req_id);

  // 先让后端准备数据布局，RADOS 在此解析存储池和分条参数。
  int ret = processor->prepare(y);
  // 准备失败时输入正文尚未被移走。
  if (ret < 0) {
    return ret;
  }

  // 默认直写，启用压缩后仅替换数据入口，最后仍由原写入器提交。
  rgw::sal::DataProcessor *filter = processor.get();

  // 在整个分块循环中保留插件和可选压缩器，跨块记录压缩偏移。
  CompressorRef plugin;
  boost::optional<RGWPutObj_Compress> compressor;

  // RADOS 按桶放置目标和有效存储类别查询区域压缩配置。
  const auto& compression_type =
    driver->get_compression_type(bucket_info.placement_rule);
  // 禁用压缩时保持原数据通路。
  if (compression_type != "none") {
    // 只有配置了算法才尝试实例化插件。
    plugin = Compressor::create(driver->ctx(), compression_type);
    // 插件不可用时只记日志，继续提交未压缩正文。
    if (!plugin) {
      ldpp_dout(dpp, 1) << "Cannot load plugin for compression type "
        << compression_type << dendl;
    } else {
      // 先把原写入器设为下游，再将循环入口切换到压缩器。
      compressor.emplace(driver->ctx(), plugin, filter);
      filter = &*compressor;
    }
  }

  // 输入偏移以压缩前的字节数计，从对象开头递增。
  off_t ofs = 0;
  // splice 会缩短输入链，提前保存原始字节数供 complete 记账。
  auto obj_size = data.length();

  // 正文移交后无法再从输入链重读，先随每块累积候选标签。
  RGWMD5Etag etag_calc;

  // 每轮取走剩余正文的前缀，空对象也会进入一次循环。
  do {
    // 每块最多取配置的字节数，最后一块只取实际余量。
    size_t read_len = std::min(data.length(), (unsigned int)cct->_conf->rgw_max_chunk_size);

    bufferlist bl;

    // 从调用方的缓冲链移出本块，后续失败也不会自动放回。
    data.splice(0, read_len, &bl);
    // 在压缩和移交前计算标签，确保摘要覆盖原始正文。
    etag_calc.update(bl);

    // 下游接管本块，可暂存或发起异步写，此时还没有提交索引。
    ret = filter->process(std::move(bl), ofs);
    // 任一块失败就跳过 complete，由写入器析构路径收尾。
    if (ret < 0)
      return ret;

    // 仅按本轮成功交付的原始长度推进，直到输入链耗尽。
    ofs += read_len;
  } while (data.length() > 0);

  // 在正文末尾发送空块，通知各层送出缓存的尾部数据。
  ret = filter->process({}, ofs);
  // 尾部处理失败也不能进入元数据提交阶段。
  if (ret < 0) {
    return ret;
  }
  // 分别记录属性键是否存在和标签值是否为空，两者决定不同的补齐动作。
  bool has_etag_attr = false;
  auto iter = attrs.find(RGW_ATTR_ETAG);
  // 已有属性优先于 set_etag 的预设值，即使该属性为空。
  if (iter != attrs.end()) {
    bufferlist& bl = iter->second;
    etag = bl.to_str();
    has_etag_attr = true;
  }

  // 未缓存对象策略时按桶策略属主创建私有 ACL，不从传入属性中选取。
  if (!aclbl) {
    RGWAccessControlPolicy policy;

    // 用桶属主的标识和显示名构造默认授权。
    const auto& owner = bucket->policy.get_owner();
    policy.create_default(owner.id, owner.display_name); // default private policy

    // 缓存编码结果，后续提交直接复制到对象属性。
    policy.encode(aclbl.emplace());
  }

  // 属性和成员最终未提供非空值时才把摘要转成标签文本。
  if (etag.empty()) {
    etag_calc.finish(&etag);
  }

  // 只补缺失的键，已有空属性不会被刚算出的标签替换。
  if (!has_etag_attr) {
    bufferlist etagbl;
    // 将标签文本作为属性值交给依赖属性表的后端。
    etagbl.append(etag);
    attrs[RGW_ATTR_ETAG] = etagbl;
  }
  // 对象策略始终覆盖调用方属性表中的同名值。
  attrs[RGW_ATTR_ACL] = *aclbl;

  // 未提供附加数据时不向索引传递字符串。
  std::string *puser_data = nullptr;
  if (user_data) {
    // 借用成员中的字符串供 complete 读取，显式空串也传有效指针。
    puser_data = &(*user_data);
  }

  // 沿用调用方的日志上下文和让出执行权的参数。
  const req_context rctx{dpp, y, nullptr};
  // 这里没有把压缩器的块映射写入 RGW_ATTR_COMPRESSION。
  // 按原始大小记账，mtime 既指定时间又接收回填值，另传过期时刻和索引附加数据。
  // 请求记录操作日志，不附加校验和、匹配条件或区域追踪集合，也不接收取消标志。
  // RADOS 先等在途写结束，再把首块随对象头写入，随后异步提交索引完成操作。
  // 返回零不保证立即列出该名字，无条件写遇到部分并发冲突也可能按成功返回。
  // RADOS 写头超时时保留待决索引项和尾部数据，供后续列举时核对实际状态。
  return processor->complete(obj_size, etag,
			     &mtime, mtime, attrs,
			     rgw::cksum::no_cksum,
			     delete_at,
			     nullptr, nullptr,
			     puser_data,
			     nullptr, nullptr,
			     rctx, rgw::sal::FLAG_LOG_OP);
}

// 立即编码并替换缓存的 ACL，调用方无需保留原策略对象。
void RGWDataAccess::Object::set_policy(const RGWAccessControlPolicy& policy)
{
  policy.encode(aclbl.emplace());
}

