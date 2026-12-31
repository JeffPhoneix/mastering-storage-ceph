// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "common/errno.h"

#include "rgw_cr_tools.h"
#include "rgw_bucket.h"
#include "rgw_user.h"
#include "rgw_op.h"
#include "rgw_acl_s3.h"
#include "rgw_zone.h"

#include "services/svc_zone.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 异步处理器停机时可直接以 -ECANCELED 完成请求，正常出队后才执行下面的特化。
// 工作线程用 null_yield 调用后端，返回码写入请求后才通知协程，入队成功只表示开始等待。
// 请求锁保护通知器，若清理先撤下通知器，工作线程仍可执行完业务操作，但不会再回调。
// 将创建参数转换成一次用户管理操作，沿用管理层的校验与持久化流程。
template<>
int RGWUserCreateCR::Request::_send_request(const DoutPrefixProvider *dpp)
{
  // 从执行请求的存储驱动取得桶数和配额所用的配置。
  CephContext *cct = store->ctx();

  // 读取默认桶数上限，后面只在调用方未给出上限时采用。
  const int32_t default_max_buckets =
    cct->_conf.get_val<int64_t>("rgw_user_max_buckets");

  // 每次请求单独记录哪些字段已指定，供用户管理层区分显式值与默认值。
  RGWUserAdminOpState op_state(store);

  // 引用请求副本中的用户标识，保留租户信息。
  auto& user = params.user;

  // 管理层初始化时用此标识查找已有用户。
  op_state.set_user_id(user);
  // 空显示名会被设置器忽略，新用户所需的名称由管理层校验。
  op_state.set_display_name(params.display_name);
  // 邮箱即使为空也会标记为已指定。
  op_state.set_user_email(params.email);
  // 非空权限串才会触发管理权限设置。
  op_state.set_caps(params.caps);
  // 先登记已有的访问标识，使后面的生成请求保留它。
  op_state.set_access_key(params.access_key);
  // 密钥内容独立登记，允许只补齐缺失的一项。
  op_state.set_secret_key(params.secret_key);

  // 留空时让管理层选择默认类型，非空时由本层明确指定。
  if (!params.key_type.empty()) {
    // 未识别的非空值也按 S3 处理，此处不会报参数错误。
    int32_t key_type = KEY_TYPE_S3;
    // 只有全小写的 swift 会切换到 Swift 密钥。
    if (params.key_type == "swift") {
      key_type = KEY_TYPE_SWIFT;
    }

    // 将选定类型交给后续密钥操作。
    op_state.set_key_type(key_type);
  }

  // 显式传零仍算已指定，不能用默认桶数替换。
  op_state.set_max_buckets(params.max_buckets.value_or(default_max_buckets));
  // 停用状态和系统身份分别写入新用户信息。
  op_state.set_suspension(params.suspended);
  op_state.set_system(params.system);
  // 此处只设置管理操作标志，存储用户时另行判断是否允许覆盖。
  op_state.set_exclusive(params.exclusive);

  // 关闭生成不会撤销前面由非空密钥字段触发的密钥操作。
  if (params.generate_key) {
    // 设置器逐项检查访问标识和密钥内容，只为缺失项打开生成标志。
    op_state.set_generate_key();
  }


  // 跳过此段只表示本层不指定配额，创建用户时仍有默认配额回退逻辑。
  if (params.apply_quota) {
    // 单桶与用户总量各自从禁用状态开始，未设置的限制维度保留负值。
    RGWQuota quota;

    // 单桶对象数上限以个为单位，零也会启用配额。
    if (cct->_conf->rgw_bucket_default_quota_max_objects >= 0) {
      quota.bucket_quota.max_objects = cct->_conf->rgw_bucket_default_quota_max_objects;
      quota.bucket_quota.enabled = true;
    }

    // 单桶容量按字节传递，即使未限制对象数也能独立启用。
    if (cct->_conf->rgw_bucket_default_quota_max_size >= 0) {
      quota.bucket_quota.max_size = cct->_conf->rgw_bucket_default_quota_max_size;
      quota.bucket_quota.enabled = true;
    }

    // 用户对象数按所属桶汇总，负值跳过这一维度。
    if (cct->_conf->rgw_user_default_quota_max_objects >= 0) {
      quota.user_quota.max_objects = cct->_conf->rgw_user_default_quota_max_objects;
      quota.user_quota.enabled = true;
    }

    // 用户总容量同样以字节计，零值也作为有效上限传入。
    if (cct->_conf->rgw_user_default_quota_max_size >= 0) {
      quota.user_quota.max_size = cct->_conf->rgw_user_default_quota_max_size;
      quota.user_quota.enabled = true;
    }

    // 任一单桶限制生效才将整组单桶配额标记为已指定。
    if (quota.bucket_quota.enabled) {
      op_state.set_bucket_quota(quota.bucket_quota);
    }

    // 用户总量独立判断，避免因启用了单桶限制就覆盖用户配额。
    if (quota.user_quota.enabled) {
      op_state.set_user_quota(quota.user_quota);
    }
  }

  // 无需格式化用户详情，生成的凭据也不会作为协程结果返回。
  RGWNullFlusher flusher;
  // 管理层依次初始化、添加并读取用户信息，添加时的 -EEXIST 会转成 -ERR_USER_EXIST。
  return RGWUserAdminOp_User::create(dpp, store, op_state, flusher, null_yield);
}

// 按用户标识读取元数据，完成状态与用户信息分开传回。
template<>
int RGWGetUserInfoCR::Request::_send_request(const DoutPrefixProvider *dpp)
{
  // 请求持有共享结果，用户控制器只借用其地址填充信息，读取错误原样上送。
  return store->ctl()->user->get_info_by_uid(dpp, params.user, result.get(), null_yield);
}

// 桶索引日志裁剪在元数据主区通过桶名查找入口当前指向的实例。
template<>
int RGWGetBucketInfoCR::Request::_send_request(const DoutPrefixProvider *dpp)
{
  // 不传实例编号，驱动先创建桶句柄再加载元数据，调用方遇到 -ENOENT 会清空当前实例编号。
  return store->load_bucket(dpp, rgw_bucket(params.tenant, params.bucket_name),
                            &result->bucket, null_yield);
}

// 在工作线程保存桶生命周期配置并登记待扫描的桶。
template<>
int RGWBucketLifecycleConfigCR::Request::_send_request(const DoutPrefixProvider *dpp)
{
  CephContext *cct = store->ctx();

  // 借用 RADOS 后端持有的生命周期服务。
  RGWLC *lc = store->getRados()->get_lc();
  // 服务未初始化时尚未修改桶属性，直接以负错误码结束。
  if (!lc) {
    lderr(cct) << "ERROR: lifecycle object is not initialized!" << dendl;
    return -EIO;
  }

  // 传入非空配置会先写桶的 RGW_ATTR_LC，再锁住生命周期索引分片登记该桶。
  // 后一步失败不会撤销已写的桶属性，此处也不更新对象名所在的桶索引。
  int ret = lc->set_bucket_config(dpp, null_yield, params.bucket,
                                  params.bucket_attrs,
                                  &params.config);
  // 与服务缺失分支不同，下面的取反会让负错误变成正数，简单协程不会按失败处理。
  if (ret < 0) {
    lderr(cct) << "ERROR: failed to set lifecycle on bucke: " << cpp_strerror(-ret) << dendl;
    return -ret;
  }

  // 配置登记成功，实际对象过期处理留给后续扫描。
  return 0;
}

// 为数据同步或桶索引日志裁剪取得指定范围的同步策略处理器。
template<>
int RGWBucketGetSyncPolicyHandlerCR::Request::_send_request(const DoutPrefixProvider *dpp)
{
  // 桶控制器按区域和可选桶解析策略，把处理器引用写入共享结果。
  int r = store->ctl()->bucket->get_sync_policy_handler(params.zone,
                                                        params.bucket,
                                                        &result->policy_handler,
                                                        null_yield,
                                                        dpp);
  // 保留 -ENOENT 供数据同步尝试补取桶实例元数据，裁剪协程则直接上报该错误。
  if (r < 0) {
    ldpp_dout(dpp, -1) << "ERROR: " << __func__ << "(): get_sync_policy_handler() returned " << r << dendl;
    return  r;
  }

  // 这里只确认查询返回成功，裁剪方还要检查处理器中是否有桶信息。
  return 0;
}
