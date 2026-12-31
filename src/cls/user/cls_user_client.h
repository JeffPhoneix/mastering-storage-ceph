// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_USER_CLIENT_H
#define CEPH_CLS_USER_CLIENT_H

#include "include/rados/librados_fwd.hpp"
#include "cls_user_ops.h"
#include "common/RefCountedObj.h"

// 异步读头使用引用计数回调，完成上下文析构时释放所持引用。
class RGWGetUserHeader_CB : public RefCountedObject {
public:
  // 允许从基类释放带有 RGW 状态的派生回调。
  ~RGWGetUserHeader_CB() override {}
  // 头引用只在回调期间有效，解码失败时应先检查状态。
  virtual void handle_response(int r, cls_user_header& header) = 0;
};

/*
 * user objclass
 */

// 向写操作追加整批桶记录，添加模式可建桶目录项，统计模式只更新已有项。
void cls_user_set_buckets(librados::ObjectWriteOperation& op, std::list<cls_user_bucket_entry>& entries, bool add);
// 追加全量统计同步的完成标记，提交仍由调用方负责。
void cls_user_complete_stats_sync(librados::ObjectWriteOperation& op);
// 追加按桶名解绑的请求，目录缺键时服务端按成功处理。
void cls_user_remove_bucket(librados::ObjectWriteOperation& op,  const cls_user_bucket& bucket);
// 追加开区间列桶请求，输出存储须保留到操作完成，续读以截断标志为准。
void cls_user_bucket_list(librados::ObjectReadOperation& op,
			  const std::string& in_marker,
			  const std::string& end_marker,
			  int max_entries,
			  std::list<cls_user_bucket_entry>& entries,
			  std::string *out_marker,
			  bool *truncated,
			  int *pret);
// 追加读头请求，可通过结果码指针接收本地解码错误。
void cls_user_get_header(librados::ObjectReadOperation& op, cls_user_header *header, int *pret);
// 直接提交指定对象的异步读头，返回零只表示提交成功。
int cls_user_get_header_async(librados::IoCtx& io_ctx, std::string& oid, RGWGetUserHeader_CB *ctx);
// 追加旧版单次扫描请求，分页重算由 RGW 直接构造另一方法调用。
void cls_user_reset_stats(librados::ObjectWriteOperation& op);

// Account resources

// 新键受数量上限约束，排他模式还会拒绝覆盖已有名称。
/// Add or overwrite an entry to the account's list of resources. Returns
/// -EUSERS (Too many users) if the resource count would exceed the given limit.
void cls_user_account_resource_add(librados::ObjectWriteOperation& op,
                                   const cls_user_account_resource& entry,
                                   bool exclusive, uint32_t limit);

// 追加按名称点查，完成后由上层解码资源专属元数据。
/// Look up an account resource by case-insensitive name.
void cls_user_account_resource_get(librados::ObjectReadOperation& op,
                                   std::string_view name,
                                   cls_user_account_resource& entry,
                                   int* pret);

// 追加资源解绑，名称不存在时类方法会返回缺键错误。
/// Remove an account resources by case-insensitive name.
void cls_user_account_resource_rm(librados::ObjectWriteOperation& op,
                                  std::string_view name);

// 按名称游标扫描后再筛选路径，结果为空时也要检查是否截断。
/// List the resources linked to an account.
void cls_user_account_resource_list(librados::ObjectReadOperation& op,
                                    std::string_view marker,
                                    std::string_view path_prefix,
                                    uint32_t max_entries,
                                    std::vector<cls_user_account_resource>& entries,
                                    bool* truncated, std::string* next_marker,
                                    int* pret);

#endif
