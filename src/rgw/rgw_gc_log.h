// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "include/rados/librados.hpp"
#include "cls/rgw/cls_rgw_types.h"


// 这些接口只向调用方持有的 op 追加操作，版本检查和写入都在调用方提交到目标分片后执行。
// expiration 是相对秒数，服务端以执行时的当前时间为起点计算回收期限。
// initialize the cls_rgw_gc queue
// 在同一写操作中检查分片版本为 0、初始化队列并置版本为 1，已有的 OMAP 记录仍需另行处理。
// max_size 按字节限制队列容量，max_deferred 限制延期记录数，RGWGC 初始化时传 0，不预留延期名额。
void gc_log_init2(librados::ObjectWriteOperation& op,
                  uint64_t max_size, uint64_t max_deferred);

// enqueue a gc entry to omap with cls_rgw
// 仅在版本为 0 时按 info.tag 写入对象链，已有同名记录时先移除旧时间索引，再按新期限建立索引。
void gc_log_enqueue1(librados::ObjectWriteOperation& op,
                     uint32_t expiration, cls_rgw_gc_obj_info& info);

// enqueue a gc entry to the cls_rgw_gc queue
// 仅在版本为 1 时向队尾追加编码后的标签和对象链，同一标签拆出的多段链可以分别入队。
// RGWGC::send_chain 提交后仅对 -ECANCELED 或 -EPERM 改用不带版本检查的 OMAP 写入。
void gc_log_enqueue2(librados::ObjectWriteOperation& op,
                     uint32_t expiration, const cls_rgw_gc_obj_info& info);

// defer a gc entry in omap with cls_rgw
// 版本为 0 时只用 info.tag 查回原对象链并重算期限，查找失败就返回错误，不能借此补建记录。
void gc_log_defer1(librados::ObjectWriteOperation& op,
                   uint32_t expiration, const cls_rgw_gc_obj_info& info);

// defer a gc entry in the cls_rgw_gc queue
// 版本为 1 时按标签记录新期限，不重复入队，并在同一写操作中请求移除 OMAP 中的同名记录。
// 延期记录数超过初始化上限时服务端返回 -ENOSPC，后续的 OMAP 移除不会执行。
void gc_log_defer2(librados::ObjectWriteOperation& op,
                   uint32_t expiration, const cls_rgw_gc_obj_info& info);
