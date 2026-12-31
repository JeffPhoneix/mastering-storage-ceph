// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_common.h"
#include "rgw_coroutine.h"
#include "rgw_cr_rados.h"
#include "rgw_sync_module.h"
#include "rgw_data_sync.h"
#include "rgw_bucket.h"

#include "rgw_sync_module_log.h"
#include "rgw_sync_module_es.h"
#include "rgw_sync_module_aws.h"

#include <boost/asio/yield.hpp>

#define dout_subsys ceph_subsys_rgw

// 默认桶入口复用通用元数据处理器。
auto RGWSyncModuleInstance::alloc_bucket_meta_handler(librados::Rados& rados,
                                                      RGWSI_Bucket* svc_bucket,
                                                      RGWBucketCtl* ctl_bucket)
    -> std::unique_ptr<RGWMetadataHandler>
{
  // 工厂借用集群连接和桶服务，调用方取得新处理器的独占所有权。
  return create_bucket_metadata_handler(rados, svc_bucket, ctl_bucket);
}

// 为桶实例更新接入站点和索引服务。
auto RGWSyncModuleInstance::alloc_bucket_instance_meta_handler(rgw::sal::Driver* driver,
                                                               RGWSI_Zone* svc_zone,
                                                               RGWSI_Bucket* svc_bucket,
                                                               RGWSI_BucketIndex* svc_bi,
                                                               RGWDataChangesLog *svc_datalog)
    -> std::unique_ptr<RGWMetadataHandler>
{
  // 传入数据变更日志，使通用处理器能访问桶实例变更所需的服务。
  return create_bucket_instance_metadata_handler(driver, svc_zone,
                                                 svc_bucket, svc_bi, svc_datalog);
}

// 为向量桶选择独立的元数据实现。
auto RGWSyncModuleInstance::alloc_vector_bucket_meta_handler(librados::Rados& rados,
                                                      RGWSI_Bucket* svc_bucket,
                                                      RGWBucketCtl* ctl_bucket)
    -> std::unique_ptr<RGWMetadataHandler>
{
  // 沿用同一组桶服务，返回向量桶专用处理器。
  return create_vector_bucket_metadata_handler(rados, svc_bucket, ctl_bucket);
}

// 回调借用同步环境并复制源桶和对象键，等待父协程注入属性。
RGWStatRemoteObjCBCR::RGWStatRemoteObjCBCR(RGWDataSyncCtx *_sc,
                       rgw_bucket& _src_bucket, rgw_obj_key& _key) : RGWCoroutine(_sc->cct),
                                                          sc(_sc), sync_env(_sc->env),
                                                          src_bucket(_src_bucket), key(_key) {
}

// 保存远端查询参数，让子协程挂起期间仍能访问同一对象。
RGWCallStatRemoteObjCR::RGWCallStatRemoteObjCR(RGWDataSyncCtx *_sc,
                                               rgw_bucket& _src_bucket, rgw_obj_key& _key) : RGWCoroutine(_sc->cct),
                                                                                                 sc(_sc), sync_env(_sc->env),
                                                                                                 src_bucket(_src_bucket), key(_key) {
}

// 先查询源对象，成功后再等待模块执行上传或索引。
int RGWCallStatRemoteObjCR::operate(const DoutPrefixProvider *dpp) {
  reenter(this) {
    // 查询协程把请求排入异步处理队列，当前栈等完成通知后再取结果。
    yield {
      // 把成员地址交给查询协程，挂起期间由当前对象保存输出空间。
      call(new RGWStatRemoteObjCR(sync_env->async_rados, sync_env->driver,
                                  sc->source_zone,
                                  src_bucket, key, &mtime, &size, &etag, &attrs, &headers));
    }
    // 查询失败时跳过回调，防止消费未填完整的属性。
    if (retcode < 0) {
      ldpp_dout(dpp, 10) << "RGWStatRemoteObjCR() returned " << retcode << dendl;
      return set_cr_error(retcode);
    }
    ldpp_dout(dpp, 20) << "stat of remote obj: z=" << sc->source_zone
                             << " b=" << src_bucket << " k=" << key
                             << " size=" << size << " mtime=" << mtime << dendl;
    yield {
      // 由具体模块选择属性的消费者。
      RGWStatRemoteObjCBCR *cb = allocate_callback();
      // 空回调表示本次无需继续处理对象。
      if (cb) {
        // 将两组属性的所有权移交给回调，保留标量的值副本。
        cb->set_result(mtime, size, etag, std::move(attrs), std::move(headers));
        // 当前栈接管回调引用，正常退栈时回填返回码，完成或取消时释放引用。
        call(cb);
      }
    }
    // 回调错误原样交给桶同步驱动，由它判断是否跳过或重做同键任务。
    if (retcode < 0) {
      ldpp_dout(dpp, 10) << "RGWStatRemoteObjCR() callback returned " << retcode << dendl;
      return set_cr_error(retcode);
    }
    // 查询及可选回调都已结束，调用者才能观察到成功。
    return set_cr_done();
  }
  return 0;
}

// 注册站点层类型对应的工厂，实例由站点服务按配置另行创建。
void rgw_register_sync_modules(RGWSyncModulesManager *modules_manager)
{
  // 普通复制同时占用显式名称和空名默认入口。
  RGWSyncModuleRef default_module(std::make_shared<RGWDefaultSyncModule>());
  modules_manager->register_module("rgw", default_module, true);

  // 归档站点显式选择归档工厂。
  RGWSyncModuleRef archive_module(std::make_shared<RGWArchiveSyncModule>());
  modules_manager->register_module("archive", archive_module);

  // 日志模块单独注册，不改变默认处理器。
  RGWSyncModuleRef log_module(std::make_shared<RGWLogSyncModule>());
  modules_manager->register_module("log", log_module);

  // 搜索站点通过该名称接入对象元数据索引。
  RGWSyncModuleRef es_module(std::make_shared<RGWElasticSyncModule>());
  modules_manager->register_module("elasticsearch", es_module);

  // 云端复制配置使用 cloud 选择兼容 S3 的上传实现。
  RGWSyncModuleRef aws_module(std::make_shared<RGWAWSSyncModule>());
  modules_manager->register_module("cloud", aws_module);
}
