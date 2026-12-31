// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_bucket.h"

#include "common/errno.h"

#define dout_subsys ceph_subsys_rgw

// stolen from src/cls/version/cls_version.cc
#define VERSION_ATTR "ceph.objclass.version"

using namespace std;

// 桶改属失败时允许调用方只取错误码，空消息也不覆盖已有说明。
static void set_err_msg(std::string *sink, std::string msg)
{
  if (sink && !msg.empty())
    *sink = msg;
}

void init_bucket(rgw_bucket *b, const char *t, const char *n, const char *dp, const char *ip, const char *m, const char *id)
{
  b->tenant = t;
  b->name = n;
  b->marker = m;
  b->bucket_id = id;
  b->explicit_placement.data_pool = rgw_pool(dp);
  b->explicit_placement.index_pool = rgw_pool(ip);
}

// parse key in format: [tenant/]name:instance[:shard_id]
// 把同步记录里的桶键拆成桶身份和可选分片号，切片只在输入键存活期间使用。
int rgw_bucket_parse_bucket_key(CephContext *cct, const string& key,
                                rgw_bucket *bucket, int *shard_id)
{
  std::string_view name{key};
  std::string_view instance;

  // split tenant/name
  // 先去掉租户前缀，后续冒号只在桶名及实例部分查找。
  auto pos = name.find('/');
  if (pos != string::npos) {
    auto tenant = name.substr(0, pos);
    bucket->tenant.assign(tenant.begin(), tenant.end());
    name = name.substr(pos + 1);
  } else {
    // 裸桶名属于空租户，复用输出对象时必须清掉先前的租户。
    bucket->tenant.clear();
  }

  // split name:instance
  // 没有冒号也接受，此时整个余串是桶名，实例视图保持为空。
  pos = name.find(':');
  if (pos != string::npos) {
    instance = name.substr(pos + 1);
    name = name.substr(0, pos);
  }
  bucket->name.assign(name.begin(), name.end());

  // split instance:shard
  pos = instance.find(':');
  // 实例后没有分片后缀时直接复制，允许只定位桶而不指定实例。
  if (pos == string::npos) {
    bucket->bucket_id.assign(instance.begin(), instance.end());
    if (shard_id) {
      // 这里保留未指定分片的负值，数据同步读取旧桶键时再将其归到第零片。
      *shard_id = -1;
    }
    return 0;
  }

  // parse shard id
  auto shard = instance.substr(pos + 1);
  string err;
  // 即使调用方不接收分片号，也要按十进制校验后缀，实际分片范围由使用方判断。
  auto id = strict_strtol(shard.data(), 10, &err);
  if (!err.empty()) {
    // 上下文只控制能否记录错误，不影响解析结果。
    if (cct) {
      ldout(cct, 0) << "ERROR: failed to parse bucket shard '"
          << instance.data() << "': " << err << dendl;
    }
    // 此时租户和桶名已经改写，实例与分片尚未回填，失败后不能使用这一组输出。
    return -EINVAL;
  }

  // 通过校验后才交付分片号，并从实例标识中剔除后缀。
  if (shard_id) {
    *shard_id = id;
  }
  instance = instance.substr(0, pos);
  bucket->bucket_id.assign(instance.begin(), instance.end());
  return 0;
}

/*
 * Note that this is not a reversal of parse_bucket(). That one deals
 * with the syntax we need in metadata and such. This one deals with
 * the representation in RADOS pools. We chose '/' because it's not
 * acceptable in bucket names and thus qualified buckets cannot conflict
 * with the legacy or S3 buckets.
 */
// 生成按租户区分的桶入口名，供通知等按桶名关联的记录使用。
std::string rgw_make_bucket_entry_name(const std::string& tenant_name,
                                       const std::string& bucket_name) {
  std::string bucket_entry;

  // 缺少桶名时不产生只有租户前缀的入口。
  if (bucket_name.empty()) {
    bucket_entry.clear();
  } else if (tenant_name.empty()) {
    // 保留旧全局桶的裸名，使原有记录仍可按原键查找。
    bucket_entry = bucket_name;
  } else {
    // 斜杠隔开租户和桶名，入口不随桶实例标识变化。
    bucket_entry = tenant_name + "/" + bucket_name;
  }

  return bucket_entry;
}

/*
 * Tenants are separated from buckets in URLs by a colon in S3.
 * This function is not to be used on Swift URLs, not even for COPY arguments.
 */
// S3 鉴权后用身份所属租户补全未限定的 URL 桶名。
int rgw_parse_url_bucket(const string &bucket, const string& auth_tenant,
                         string &tenant_name, string &bucket_name) {

  // 只把首个冒号当作租户边界，位置为零也表示显式指定。
  int pos = bucket.find(':');
  if (pos >= 0) {
    /*
     * N.B.: We allow ":bucket" syntax with explicit empty tenant in order
     * to refer to the legacy tenant, in case users in new named tenants
     * want to access old global buckets.
     */
    tenant_name = bucket.substr(0, pos);
    bucket_name = bucket.substr(pos + 1);
    // 显式租户后必须有桶名，否则请求在解析阶段失败。
    if (bucket_name.empty()) {
      return -ERR_INVALID_BUCKET_NAME;
    }
  } else {
    // 没有冒号才继承认证租户，这条路径允许原始桶名为空。
    tenant_name = auth_tenant;
    bucket_name = bucket;
  }
  return 0;
}

// 先变更桶所有者，再按版本遍历对象，后续失败不会撤销已完成的变更。
int rgw_chown_bucket_and_objects(rgw::sal::Driver* driver, rgw::sal::Bucket* bucket,
				 const rgw_owner& new_owner,
				 const std::string& new_owner_name,
				 const std::string& marker, std::string *err_msg,
				 const DoutPrefixProvider *dpp, optional_yield y)
{
  /* Chown on the bucket */
  // 通过传入的 SAL 桶执行改属，后面的对象句柄也从同一桶获取。
  int ret = bucket->chown(dpp, new_owner, new_owner_name, y);
  if (ret < 0) {
    // 桶级变更失败就停止，避免先把对象授予新所有者。
    set_err_msg(err_msg, "Failed to change bucket ownership: " + cpp_strerror(-ret));
    return ret;
  }

  // skip object acls when BucketOwnerEnforced
  // 强制桶所有者模式下对象归属由桶决定，无需逐个重写对象 ACL。
  if (auto ownership = rgw::s3::get_object_ownership(bucket->get_attrs());
      ownership == rgw::s3::ObjectOwnership::BucketOwnerEnforced) {
    return 0;
  }

  /* Now chown on all the objects in the bucket */
  map<string, bool> common_prefixes;

  rgw::sal::Bucket::ListParams params;
  rgw::sal::Bucket::ListResults results;

  // 把历史版本也列出，改属无需跨分片按名字排序。
  params.list_versions = true;
  params.allow_unordered = true;
  // 首轮从调用方提供的位置开始，后续轮次使用驱动返回的游标。
  params.marker = marker;

  int count = 0;
  // 每页最多请求一千个条目，累计数按列出的版本条目计算。
  int max_entries = 1000;

  //Loop through objects and update object acls to point to bucket owner

  do {
    // 复用结果容器前丢弃上一页，避免重复修改已处理的版本。
    results.objs.clear();
    // 经 SAL 取得本页对象键及续列位置，列举失败时保留先前页的变更。
    ret = bucket->list(dpp, params, max_entries, results, y);
    if (ret < 0) {
      ldpp_dout(dpp, 0) << "ERROR: list objects failed: " << cpp_strerror(-ret) << dendl;
      return ret;
    }

    // 先缓存下一页位置，整页改属成功后才向外报告进度。
    params.marker = results.next_marker;
    count += results.objs.size();

    // 逐个用包含版本信息的键打开对象，避免只改到当前版本。
    for (const auto& obj : results.objs) {
      std::unique_ptr<rgw::sal::Object> r_obj = bucket->get_object(obj.key);

      // 将桶级使用的所有者和显示名一并传给对象驱动。
      ret = r_obj->chown(dpp, new_owner, new_owner_name, y);
        if (ret < 0) {
          ldpp_dout(dpp, 0) << "ERROR: chown failed on " << r_obj << " :" << cpp_strerror(-ret) << dendl;
          // 页内失败立即返回，从上一页进度重试可能再次遇到本页已改的对象。
          return ret;
        }
      }
    cerr << count << " objects processed in " << bucket
        << ". Next marker " << params.marker.name << std::endl;
  // 是否还有下一页以驱动的截断标志为准，不能从本页条数推断。
  } while(results.is_truncated);

  return ret;
}

