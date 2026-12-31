// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <string>

struct rgw_user;
class RGWMetadataHandler;
class RGWSI_Cls;
class RGWSI_MDLog;
class RGWSI_SysObj;
class RGWZoneParams;

namespace rgwrados::otp {

// return the user's otp metadata key
// 返回含元数据类型的完整键，用户标识沿用 RGW 的字符串表示。
std::string get_meta_key(const rgw_user& user);

// otp metadata handler factory
// 返回由服务层接管的处理器，所引用的区域及服务需保持有效。
auto create_metadata_handler(RGWSI_SysObj& sysobj, RGWSI_Cls& cls,
                             RGWSI_MDLog& mdlog, const RGWZoneParams& zone)
    -> std::unique_ptr<RGWMetadataHandler>;

} // namespace rgwrados::otp
