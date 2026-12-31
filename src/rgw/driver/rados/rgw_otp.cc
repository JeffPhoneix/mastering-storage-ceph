// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "rgw_otp.h"
#include <list>
#include <fmt/format.h>
#include "services/svc_cls.h"
#include "services/svc_mdlog.h"
#include "services/svc_sys_obj.h"
#include "rgw_metadata.h"
#include "rgw_metadata_lister.h"
#include "rgw_zone.h"


// 把一个用户的设备集合与同次读取的版本和修改时间一起交给元数据框架。
class MetadataObject : public RGWMetadataObject {
public:
  // 列表保存设备配置，写回时作为整个用户的设备集。
  std::list<rados::cls::otp::otp_info_t> devices;

  // 基类保留版本和时间，设备列表移入本对象。
  MetadataObject(std::list<rados::cls::otp::otp_info_t> devices,
                 const obj_version& v, ceph::real_time m)
    : RGWMetadataObject(v, m), devices(std::move(devices))
  {}

  // 元数据导出与导入约定使用同一设备字段。
  void dump(Formatter* f) const override {
    encode_json("devices", devices, f);
  }
};

// 负责 OTP 系统对象的读写、列举和变更日志收尾。
class MetadataHandler : public RGWMetadataHandler {
  // 系统对象服务用于按池删除和枚举。
  RGWSI_SysObj& sysobj;
  // 借用类服务的多因素认证接口读写设备。
  RGWSI_Cls::MFA& mfa;
  // 成功变更后由元数据日志服务记录完成状态。
  RGWSI_MDLog& mdlog;
  // 从区域配置选取 OTP 专用池。
  const RGWZoneParams& zone;
 public:
  // 处理器只持有服务引用，生命周期由外层服务管理。
  MetadataHandler(RGWSI_SysObj& sysobj, RGWSI_Cls::MFA& mfa,
                  RGWSI_MDLog& mdlog, const RGWZoneParams& zone)
    : sysobj(sysobj), mfa(mfa), mdlog(mdlog), zone(zone) {}

  // 元数据管理器按此类型分派完整键。
  std::string get_type() override { return "otp"; }

  // 从传入的设备数据和外部版本信息构造待写对象。
  RGWMetadataObject* get_meta_obj(JSONObj* obj,
                                  const obj_version& objv,
                                  const ceph::real_time& mtime) override
  {
    std::list<rados::cls::otp::otp_info_t> devices;
    try {
      // 按导出时的字段名还原设备列表。
      JSONDecoder::decode_json("devices", devices, obj);
    } catch (const JSONDecoder::err&) {
      // 解码异常时用空指针通知框架无法构造对象。
      return nullptr;
    }
    // 将列表所有权交给新对象，沿用请求提供的版本和时间。
    return new MetadataObject(std::move(devices), objv, mtime);
  }

  // 读取单个条目，成功后才交付元数据对象。
  int get(std::string& entry, RGWMetadataObject** obj,
          optional_yield y, const DoutPrefixProvider* dpp) override
  {
    std::list<rados::cls::otp::otp_info_t> devices;
    RGWObjVersionTracker objv;
    ceph::real_time mtime;

    // 一次读取同时取得设备、读版本和修改时间。
    int r = mfa.list_mfa(dpp, entry, &devices, &objv, &mtime, y);
    // 读取失败时保留底层错误且不填写输出指针。
    if (r < 0) {
      return r;
    }

    // 返回已读版本，供后续有条件的变更使用。
    *obj = new MetadataObject(std::move(devices), objv.read_version, mtime);
    return 0;
  }

  // 用传入的完整设备集合替换用户原有配置。
  int put(std::string& entry, RGWMetadataObject* obj,
          RGWObjVersionTracker& objv, optional_yield y,
          const DoutPrefixProvider* dpp,
          RGWMDLogSyncType type, bool from_remote_zone) override
  {
    // 依赖元数据框架按类型分派到本处理器。
    auto otp_obj = static_cast<MetadataObject*>(obj);
    // 真值要求底层重建对象，再按传入版本跟踪器和修改时间写设备。
    int r = mfa.set_mfa(dpp, entry, otp_obj->devices, true,
                        &objv, obj->get_mtime(), y);
    // 写设备失败时不记录完成。
    if (r < 0) {
      return r;
    }
    // 日志失败会返回给上层，此时设备写入已成功。
    return mdlog.complete_entry(dpp, y, "otp", entry, &objv);
  }

  // 删除 OTP 池中的用户条目并单独记录完成状态。
  int remove(std::string& entry, RGWObjVersionTracker& objv,
             optional_yield y, const DoutPrefixProvider* dpp) override
  {
    // 用条目名和版本跟踪器定位本次系统对象删除。
    int r = rgw_delete_system_obj(dpp, &sysobj, zone.otp_pool, entry, &objv, y);
    // 删除失败直接上送，包括底层返回的不存在错误。
    if (r < 0) {
      return r;
    }
    // 此处报错不会撤销已执行的删除。
    return mdlog.complete_entry(dpp, y, "otp", entry, &objv);
  }

  // 为调用方提供的变更函数补上统一的日志收尾。
  int mutate(const std::string& entry,
             const ceph::real_time& mtime,
             RGWObjVersionTracker* objv,
             optional_yield y,
             const DoutPrefixProvider* dpp,
             RGWMDLogStatus op_type,
             std::function<int()> f) override
  {
    // 具体修改由回调执行，本层只检查其返回值。
    int r = f();
    // 负值终止流程，避免为失败的修改写完成记录。
    if (r < 0) {
      return r;
    }
    // 沿用回调关联的版本跟踪器向日志服务报告结果。
    return mdlog.complete_entry(dpp, y, "otp", entry, objv);
  }


  // 在区域的 OTP 池中建立可续读的枚举游标。
  int list_keys_init(const DoutPrefixProvider* dpp,
                     const std::string& marker, void** phandle) override
  {
    // 初始化前由局部智能指针负责释放列举器。
    auto lister = std::make_unique<RGWMetadataLister>(sysobj.get_pool(zone.otp_pool));
    // 从给定标记续读，不额外限制键前缀。
    int r = lister->init(dpp, marker, ""); // no prefix
    // 初始化失败时自动销毁列举器，不向外移交句柄。
    if (r < 0) {
      return r;
    }
    // 成功后由调用者最终通过列举结束接口释放。
    *phandle = lister.release();
    return 0;
  }

  // 沿同一句柄取得至多一页键并回传是否截断。
  int list_keys_next(const DoutPrefixProvider* dpp, void* handle, int max,
                     std::list<std::string>& keys, bool* truncated) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    // 将页大小上限和截断标记直接传给底层游标。
    return lister->get_next(dpp, max, keys, truncated);
  }

  // 结束枚举后回收初始化时交出的列举器。
  void list_keys_complete(void* handle) override
  {
    delete static_cast<RGWMetadataLister*>(handle);
  }

  // 从仍有效的句柄取得下一次续读所需标记。
  std::string get_marker(void* handle) override
  {
    auto lister = static_cast<RGWMetadataLister*>(handle);
    return lister->get_marker();
  }
};


// public interface
namespace rgwrados::otp {

// 以类型和用户前缀组合元数据管理器使用的完整键。
std::string get_meta_key(const rgw_user& user)
{
  return fmt::format("otp:user:{}", user.to_str());
}

// 绑定区域配置与类服务中的多因素认证接口。
auto create_metadata_handler(RGWSI_SysObj& sysobj, RGWSI_Cls& cls,
                             RGWSI_MDLog& mdlog, const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>
{
  // 由注册方独占新处理器，底层服务仍归原服务容器所有。
  return std::make_unique<MetadataHandler>(sysobj, cls.mfa, mdlog, zone);
}

} // namespace rgwrados::otp
