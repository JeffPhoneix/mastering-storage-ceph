// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_common.h"
#include "rgw_coroutine.h"
#include "rgw_cr_rados.h"
#include "rgw_sync_module.h"
#include "rgw_data_sync.h"
#include "rgw_sync_module_log.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 远端属性查询成功后才会进入这个回调，失败由外层协程直接上报。
class RGWLogStatRemoteObjCBCR : public RGWStatRemoteObjCBCR {
public:
  // 沿用远端查询的源桶和对象键，使属性与触发事件对应。
  RGWLogStatRemoteObjCBCR(RGWDataSyncCtx *_sc,
                          rgw_bucket& _src_bucket, rgw_obj_key& _key) : RGWStatRemoteObjCBCR(_sc, _src_bucket, _key) {}
  // 基类已通过结果接口移交属性和响应头，本回调只记录查询结果。
  int operate(const DoutPrefixProvider *dpp) override {
    ldpp_dout(dpp, 0) << "SYNC_LOG: stat of remote obj: z=" << sc->source_zone
                            << " b=" << src_bucket << " k=" << key << " size=" << size << " mtime=" << mtime
                            << " attrs=" << attrs << dendl;
    // 结束属性回调，条目游标仍由上层同步协程推进。
    return set_cr_done();
  }

};

// 复用通用远端查询流程，只替换查询成功时调用的协程。
class RGWLogStatRemoteObjCR : public RGWCallStatRemoteObjCR {
public:
  // 由基类保存发起远端请求所需的同步上下文与源对象标识。
  RGWLogStatRemoteObjCR(RGWDataSyncCtx *_sc,
                        rgw_bucket& _src_bucket, rgw_obj_key& _key) : RGWCallStatRemoteObjCR(_sc, _src_bucket, _key) {
  }

  ~RGWLogStatRemoteObjCR() override {}

  // 父协程填充结果后在同一协程栈调用新建的回调。
  RGWStatRemoteObjCBCR *allocate_callback() override {
    return new RGWLogStatRemoteObjCBCR(sc, src_bucket, key);
  }
};

// 作为同步事件的消费端，仅对写入类事件追加远端属性查询。
class RGWLogDataSyncModule : public RGWDataSyncModule {
  // 实例复制配置前缀，用来区分不同实例发出的事件记录。
  string prefix;
public:
  explicit RGWLogDataSyncModule(const string& _prefix) : prefix(_prefix) {}

  // 事件中的版本纪元仅用于记录，未提供时显示为零。
  RGWCoroutine *sync_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, std::optional<uint64_t> versioned_epoch, const rgw_zone_set_entry& source_trace_entry, rgw_zone_set *zones_trace) override {
    ldpp_dout(dpp, 0) << prefix << ": SYNC_LOG: sync_object: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " versioned_epoch=" << versioned_epoch.value_or(0) << dendl;
    // 把源桶而非目标桶交给查询协程，返回给同步框架调度。
    return new RGWLogStatRemoteObjCR(sc, sync_pipe.info.source_bs.bucket, key);
  }
  // 删除事件只记录源对象、时间及版本信息，不向目标桶发删除请求。
  RGWCoroutine *remove_object(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override {
    ldpp_dout(dpp, 0) << prefix << ": SYNC_LOG: rm_object: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " mtime=" << mtime << " versioned=" << versioned << " versioned_epoch=" << versioned_epoch << dendl;
    // 调用方对空协程按成功处理，仍会走条目的统一收尾。
    return NULL;
  }
  // 收到删除标记事件时不使用所有者参数创建本地版本。
  RGWCoroutine *create_delete_marker(const DoutPrefixProvider *dpp, RGWDataSyncCtx *sc, rgw_bucket_sync_pipe& sync_pipe, rgw_obj_key& key, real_time& mtime,
                                     rgw_bucket_entry_owner& owner, bool versioned, uint64_t versioned_epoch, rgw_zone_set *zones_trace) override {
    ldpp_dout(dpp, 0) << prefix << ": SYNC_LOG: create_delete_marker: b=" << sync_pipe.info.source_bs.bucket << " k=" << key << " mtime=" << mtime
                            << " versioned=" << versioned << " versioned_epoch=" << versioned_epoch << dendl;
    // 无需等待远端操作，上层仍按同步状态决定是否完成该条目。
    return NULL;
  }
};

// 模块实例内嵌处理器，两者共用生命周期。
class RGWLogSyncModuleInstance : public RGWSyncModuleInstance {
  RGWLogDataSyncModule data_handler;
public:
  // 在创建实例时固定事件前缀。
  explicit RGWLogSyncModuleInstance(const string& prefix) : data_handler(prefix) {}
  // 返回成员的借用指针，使用期间需保留模块实例。
  RGWDataSyncModule *get_data_handler() override {
    return &data_handler;
  }
};

// 根据区域的同步模块配置实例化日志消费者。
int RGWLogSyncModule::create_instance(const DoutPrefixProvider *dpp, CephContext *cct, const JSONFormattable& config, RGWSyncModuleInstanceRef *instance) {
  // 从模块配置读取前缀，未在这里校验内容。
  string prefix = config["prefix"];
  // 替换调用方持有的实例引用，处理器随新实例建立。
  instance->reset(new RGWLogSyncModuleInstance(prefix));
  return 0;
}

