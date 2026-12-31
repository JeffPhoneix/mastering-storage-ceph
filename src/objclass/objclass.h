// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OBJCLASS_H
#define CEPH_OBJCLASS_H

#ifdef __cplusplus

#include "../include/types.h"
#include "msg/msg_types.h"
#include "common/hobject.h"
#include "common/ceph_time.h"
#include "common/ceph_releases.h"
#include "include/rados/objclass.h"

struct obj_list_watch_response_t;
class PGLSFilter;
class object_info_t;
class ConfigValues;

extern "C" {
#endif

// 此位保留未用，单独设置它无法通过 C 方法注册时的读写位检查。
#define CLS_METHOD_PUBLIC   0x4 /// unused

// 借用类内过滤器登记项的地址，注销后不能再用它访问工厂。
typedef void *cls_filter_handle_t;
// C 回调借用本次执行上下文和输入字节，返回值与输出字节数分别传递。
// 非空输出须能由 free 释放，即使回调返回负值，分派器也会接管该缓冲区。
typedef int (*cls_method_call_t)(cls_method_context_t ctx,
				 char *indata, int datalen,
				 char **outdata, int *outdatalen);
// 动态库可通过 class_deps 返回依赖数组，加载器先满足依赖再初始化本类。
typedef struct {
	// 依赖类的加载名，空指针标记数组结束。
	const char *name;
	// 保留的版本字符串，当前加载器只按名称解析依赖。
	const char *ver;
} cls_deps_t;

/* class utils */
// 按字节分配可移交给 C 回调分派器的内存，分配失败返回空指针。
extern void *cls_alloc(size_t size);
// 释放调用方仍持有的分配结果，包括下列 C 接口返回的数据副本。
extern void cls_free(void *p);

// 从字节偏移 ofs 同步读取，成功时返回值和输出长度都表示实际读到的字节数。
extern int cls_read(cls_method_context_t hctx, int ofs, int len,
                                 char **outdata, int *outdatalen);
// 在同一对象上下文嵌套调用指定类方法，成功后按输出长度复制结果，分配失败返回 -ENOMEM。
extern int cls_call(cls_method_context_t hctx, const char *cls, const char *method,
                                 char *indata, int datalen,
                                 char **outdata, int *outdatalen);
// 按名称取扩展属性，成功后按返回的字节数使用二进制值，末尾不另补零。
extern int cls_getxattr(cls_method_context_t hctx, const char *name,
                                 char **outdata, int *outdatalen);
// 将属性名和 val_len 字节的值封装为当前请求的写子操作。
extern int cls_setxattr(cls_method_context_t hctx, const char *name,
                                 const char *value, int val_len);
// 从触发本次方法的原始请求复制来源实体及地址，调用方须提供接收位置。
/** This will fill in the passed origin pointer with the origin of the
 * request which activated your class call. */
extern int cls_get_request_origin(cls_method_context_t hctx,
                                  entity_inst_t *origin);

/* class registration api */
// 当前类注销入口固定返回一，类记录仍由加载器管理。
extern int cls_unregister(cls_handle_t);

// C 方法须声明读或写，否则返回 -EINVAL，取得登记项则返回一，输出句柄可省略。
extern int cls_register_method(cls_handle_t hclass, const char *method, int flags,
                        cls_method_call_t class_call, cls_method_handle_t *handle);
// 按所属类和方法名移除登记，同名注册取得的句柄一并失效。
extern int cls_unregister_method(cls_method_handle_t handle);
// 撤销枚举过滤器工厂的登记，已创建的实例由枚举路径管理。
extern void cls_unregister_filter(cls_filter_handle_t handle);



/* triggers */
// 以下两位描述触发事件，与注册方法时声明的访问权限分开使用。
#define OBJ_READ    0x1
// 写事件占用第二位，不能据此推断普通写请求会自动执行方法。
#define OBJ_WRITE   0x2

// 触发器接口用整数传递对象事件。
typedef int cls_trigger_t;

// 声明按优先级关联方法与事件的接口，当前 OSD 的 CALL 分派直接查方法表。
extern int cls_link(cls_method_handle_t handle, int priority, cls_trigger_t trigger);
// 解除事件关联只接收方法句柄，方法本身的注销另有入口。
extern int cls_unlink(cls_method_handle_t handle);


/* should be defined by the class implementation
   defined here inorder to get it compiled without C++ mangling */
// 这里保留 C 链接声明，当前加载器实际按 __cls_init 查找初始化入口。
extern void class_init(void);
// 仅声明类的收尾入口，不能从 cls_unregister 的返回值推断它已执行。
extern void class_fini(void);

// 下方 C++ 接口以经典 OSD 的实现为例，方法上下文只在本次调用中借用。
// cls_cxx_filter_factory_t 每次构造一个 PGLSFilter 子类实例，枚举路径接管返回指针。
// cls_register_cxx_filter 按名称保存工厂，同名会覆盖，省略句柄仍然登记。
// cls_cxx_stat2 解码字节数和修改时间，两个输出可分别省略，解码失败返回 -EIO。
// cls_cxx_read2 把操作标志传给同步读，成功时移交缓冲链并返回实际字节数。
// cls_cxx_write2 按字节偏移和长度发起带标志的写入，返回值只表示子操作结果。
// cls_cxx_write_full 从零偏移覆盖整个对象，输入缓冲链长度决定新数据长度。
// cls_cxx_getxattrs 将属性集解码为从属性名到二进制值的映射。
// cls_cxx_replace 先截到零再从 ofs 写 len 字节，即使偏移非零也不保留旧前缀。
// cls_cxx_truncate 用 ofs 指定对象的新字节长度。
// cls_cxx_write_zero 从 ofs 起将 len 字节置零，无需传入等长的零缓冲区。
// cls_cxx_snap_revert 请求将当前对象回滚到 snapid 指定的快照。
// cls_cxx_map_clear 同时清除 OMAP 键值和头部，对象不存在时返回 -ENOENT。
// cls_cxx_map_get_all_vals 仍受 OSD 单次条数和字节限制，返回条数后还要检查 more。
// cls_cxx_map_get_keys 排除 start_after，最多取 max_to_get 个键，以末键继续翻页。
// cls_cxx_map_get_vals 再按前缀筛选键值，分页接口均需提供 more 的写入位置。
// cls_cxx_map_get_val 查单键时将空结果映射为 -ENOENT，值为空的已有键仍可成功。
// cls_cxx_map_get_vals_by_keys 返回命中的键值集合，成功返回零，缺键要在结果中判断。
// cls_cxx_map_read_header 单独取出 OMAP 头部，交由类方法解释其中的字节。
// cls_cxx_map_set_vals 批量写入所给键值，未列出的键保留。
// cls_cxx_map_write_header 会移走输入缓冲链，即使子操作失败也不能依赖原内容。
// cls_cxx_map_remove_key 把单键编码成集合，交给批量删键操作。
// cls_cxx_map_remove_range 按键序删除从起始键到结束键之前的条目。
// cls_cxx_map_update 只声明缓冲链接口，不能据此推断批量写入会调用它。
// cls_cxx_list_watchers 解码当前对象的观察者列表，响应格式错误返回 -EIO。
// cls_gen_random_bytes 填满 size 字节，成功返回零，结果允许包含零字节。
// cls_gen_rand_base64 要求 size 至少为一，保留末字节作终止符，文本可在编码组中间截断。
// cls_current_version 取 PG 最近的用户版本，不能当作当前对象即将提交的版本。
// cls_current_subop_num 取已处理子操作计数，Crimson 的读写计数不包含 CALL 和 STAT。
// cls_get_features 取 OSDMap 中在线 OSD 的共同特性位。
// cls_get_client_features 取当前请求连接协商出的特性位，供选择客户端可读的编码。
// cls_get_required_osd_release 读取集群要求的 OSD 发行版本下限。
// cls_get_min_compatible_client 读取 OSDMap 对客户端兼容版本的最低要求。
// cls_get_config_values 借用配置视图，跨子操作等待后若需最新值应重新读取。
// cls_get_object_info 引用上下文的原对象信息，尚在构造的修改另存于 new_obs。
// cls_cxx_subop_version 将版本和子操作计数以点号连接，输出指针为空时直接返回。
// cls_get_snapset_seq 在对象不存在或仅剩无克隆的白化标记时返回 -ENOENT。
// 已弃用的 cls_cxx_gather 按源对象发起异步调用，返回 -EINPROGRESS 时结果尚未收齐。
// cls_cxx_get_gathered_data 移出当前子操作的结果并返回其状态，无收集记录时清空输出并返回零。
// 下方 TMAP 操作码依次表示更新头部、设置键、创建键和删除键，须与客户端编码一致。
// cls_cxx_chunk_write_and_set 先按标志写数据，再调用 cas.chunk_set，set_len 是第二段参数字节数。
// cls_get_manifest_ref_count 统计对象头和克隆对指定分块的引用，等待克隆恢复时可返回 -EAGAIN。
// cls_get_osd_min_alloc_size 返回本地存储的最小分配字节数。
// cls_get_pool_stripe_width 返回当前池的条带宽度，单位为字节。
#ifdef __cplusplus
}
// Classes expose a filter constructor that returns a subclass of PGLSFilter
typedef PGLSFilter* (*cls_cxx_filter_factory_t)();


extern int cls_register_cxx_filter(cls_handle_t hclass,
                                   const std::string &filter_name,
				   cls_cxx_filter_factory_t fn,
                                   cls_filter_handle_t *handle=NULL);

extern int cls_cxx_stat2(cls_method_context_t hctx, uint64_t *size, ceph::real_time *mtime);
extern int cls_cxx_read2(cls_method_context_t hctx, int ofs, int len,
                         ceph::buffer::list *bl, uint32_t op_flags);
extern int cls_cxx_write2(cls_method_context_t hctx, int ofs, int len,
                          ceph::buffer::list *bl, uint32_t op_flags);
extern int cls_cxx_write_full(cls_method_context_t hctx, ceph::buffer::list *bl);
extern int cls_cxx_getxattrs(cls_method_context_t hctx, std::map<std::string,
			     ceph::buffer::list> *attrset);
extern int cls_cxx_replace(cls_method_context_t hctx, int ofs, int len,
			   ceph::buffer::list *bl);
extern int cls_cxx_truncate(cls_method_context_t hctx, int ofs);
extern int cls_cxx_write_zero(cls_method_context_t hctx, int ofs, int len);
extern int cls_cxx_snap_revert(cls_method_context_t hctx, snapid_t snapid);
extern int cls_cxx_map_clear(cls_method_context_t hctx);
extern int cls_cxx_map_get_all_vals(cls_method_context_t hctx,
                                    std::map<std::string, ceph::buffer::list> *vals,
                                    bool *more);
extern int cls_cxx_map_get_keys(cls_method_context_t hctx,
                                const std::string &start_after,
                                uint64_t max_to_get,
                                std::set<std::string> *keys,
                                bool *more);
extern int cls_cxx_map_get_vals(cls_method_context_t hctx,
                                const std::string& start_after,
                                const std::string& filter_prefix,
                                uint64_t max_to_get,
                                std::map<std::string, ceph::buffer::list> *vals,
                                bool *more);
extern int cls_cxx_map_get_val(cls_method_context_t hctx, const std::string &key,
                               bufferlist *outbl);
extern int cls_cxx_map_get_vals_by_keys(cls_method_context_t hctx,
                                        const std::set<std::string> &keys,
                                        std::map<std::string, bufferlist> *map);
extern int cls_cxx_map_read_header(cls_method_context_t hctx, ceph::buffer::list *outbl);
extern int cls_cxx_map_set_vals(cls_method_context_t hctx,
                                const std::map<std::string, ceph::buffer::list> *map);
extern int cls_cxx_map_write_header(cls_method_context_t hctx, ceph::buffer::list *inbl);
extern int cls_cxx_map_remove_key(cls_method_context_t hctx, const std::string &key);
/* remove keys in the range [key_begin, key_end) */
extern int cls_cxx_map_remove_range(cls_method_context_t hctx,
                                    const std::string& key_begin,
                                    const std::string& key_end);
extern int cls_cxx_map_update(cls_method_context_t hctx, ceph::buffer::list *inbl);

extern int cls_cxx_list_watchers(cls_method_context_t hctx,
				 obj_list_watch_response_t *watchers);

/* utility functions */
extern int cls_gen_random_bytes(char *buf, int size);
extern int cls_gen_rand_base64(char *dest, int size); /* size should be the required string size + 1 */

/* environment */
extern uint64_t cls_current_version(cls_method_context_t hctx);
extern int cls_current_subop_num(cls_method_context_t hctx);
extern uint64_t cls_get_features(cls_method_context_t hctx);
extern uint64_t cls_get_client_features(cls_method_context_t hctx);
extern ceph_release_t cls_get_required_osd_release(cls_method_context_t hctx);
extern ceph_release_t cls_get_min_compatible_client(cls_method_context_t hctx);
/**
 * The OSD's config values.
 *
 * A cls module is built once and loaded by both the classic and the crimson
 * OSD, whose ConfigProxy types differ, so the API gives ConfigValues: it is
 * the same type in both builds. The values may change while the method
 * waits for a cls_cxx_*() call; read a value again to get the new one.
 */
extern const ConfigValues& cls_get_config_values(cls_method_context_t hctx);
extern const object_info_t& cls_get_object_info(cls_method_context_t hctx);

/* helpers */
extern void cls_cxx_subop_version(cls_method_context_t hctx, std::string *s);

extern int cls_get_snapset_seq(cls_method_context_t hctx, uint64_t *snap_seq);

/* gather */
extern int cls_cxx_gather(cls_method_context_t hctx, const std::set<std::string> &src_objs, const std::string& pool,
			  const char *cls, const char *method, bufferlist& inbl) __attribute__ ((deprecated));

extern int cls_cxx_get_gathered_data(cls_method_context_t hctx, std::map<std::string, bufferlist> *results);

/* These are also defined in rados.h and librados.h. Keep them in sync! */
#define CEPH_OSD_TMAP_HDR 'h'
#define CEPH_OSD_TMAP_SET 's'
#define CEPH_OSD_TMAP_CREATE 'c'
#define CEPH_OSD_TMAP_RM 'r'

int cls_cxx_chunk_write_and_set(cls_method_context_t hctx, int ofs, int len,
                   ceph::buffer::list *write_inbl, uint32_t op_flags, ceph::buffer::list *set_inbl,
		   int set_len);
int cls_get_manifest_ref_count(cls_method_context_t hctx, std::string fp_oid);

extern uint64_t cls_get_osd_min_alloc_size(cls_method_context_t hctx);
extern uint64_t cls_get_pool_stripe_width(cls_method_context_t hctx);

#endif

#endif
