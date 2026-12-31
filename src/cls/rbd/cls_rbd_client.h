// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_LIBRBD_CLS_RBD_CLIENT_H
#define CEPH_LIBRBD_CLS_RBD_CLIENT_H

#include "cls/lock/cls_lock_types.h"
#include "cls/rbd/cls_rbd_types.h"
#include "common/snap_types.h"
#include "include/types.h"
#include "include/rados/librados_fwd.hpp"

#include <boost/optional.hpp>

class Context;
namespace ceph { template <uint8_t> class BitVector; }
namespace neorados { struct WriteOp; }

namespace librbd {
// 操作指针接口只追加请求，上下文接口负责同步提交，解码接口消费已有回包。
namespace cls_client {

// 异步读由调用者保留回包缓冲区至完成回调，操作成功后按追加顺序解码，遇错即停。
// low-level interface (mainly for testing)
// 在已有写操作中追加镜像头初始化，独占创建由调用者另行指定。
void create_image(librados::ObjectWriteOperation *op, uint64_t size,
                  uint8_t order, uint64_t features,
                  const std::string &object_prefix, int64_t data_pool_id);
// 同步初始化头对象，不附加独占创建检查，也不登记镜像名。
int create_image(librados::IoCtx *ioctx, const std::string &oid,
                 uint64_t size, uint8_t order, uint64_t features,
                 const std::string &object_prefix, int64_t data_pool_id);

// 按预期访问模式请求已启用位及其不兼容子集。
void get_features_start(librados::ObjectReadOperation *op, bool read_only);
// 依次读出两个 64 位掩码，第二项损坏时返回 -EBADMSG，第一项不会回滚。
int get_features_finish(ceph::buffer::list::const_iterator *it, uint64_t *features,
                        uint64_t *incompatible_features);
// 同步读取两个掩码，read_only 只影响不兼容子集，调用者负责判断自身是否支持。
int get_features(librados::IoCtx *ioctx, const std::string &oid,
                 bool read_only, uint64_t *features,
                 uint64_t *incompatible_features);
// 用掩码选择待改位，允许与其他头对象写入组合。
void set_features(librados::ObjectWriteOperation *op, uint64_t features,
                  uint64_t mask);
// 返回服务端对特性变更的校验和写入结果。
int set_features(librados::IoCtx *ioctx, const std::string &oid,
                 uint64_t features, uint64_t mask);

// 追加数据对象命名所需的前缀查询。
void get_object_prefix_start(librados::ObjectReadOperation *op);
// 从当前回包位置提取前缀字符串。
int get_object_prefix_finish(ceph::buffer::list::const_iterator *it,
                             std::string *object_prefix);
// 同步取得数据对象名前缀。
int get_object_prefix(librados::IoCtx *ioctx, const std::string &oid,
                      std::string *object_prefix);

// 追加数据池查询，目标仍是元数据池中的镜像头。
void get_data_pool_start(librados::ObjectReadOperation *op);
// 读出池编号，负一表示沿用镜像所在池。
int get_data_pool_finish(ceph::buffer::list::const_iterator *it, int64_t *data_pool_id);
// 返回查询状态，池编号经输出参数交付。
int get_data_pool(librados::IoCtx *ioctx, const std::string &oid,
                  int64_t *data_pool_id);

// 追加指定快照或当前镜像的大小查询。
void get_size_start(librados::ObjectReadOperation *op, snapid_t snap_id);
// 从回包先读对象大小指数，再读逻辑字节数。
int get_size_finish(ceph::buffer::list::const_iterator *it, uint64_t *size,
                    uint8_t *order);
// 同步返回所选版本的大小与布局。
int get_size(librados::IoCtx *ioctx, const std::string &oid,
             snapid_t snap_id, uint64_t *size, uint8_t *order);
// 同步设置镜像字节数，数据对象裁剪由上层协调。
int set_size(librados::IoCtx *ioctx, const std::string &oid,
             uint64_t size);
// 追加以字节为单位的目标长度。
void set_size(librados::ObjectWriteOperation *op, uint64_t size);

// 追加按版本读取镜像标志的操作。
void get_flags_start(librados::ObjectReadOperation *op, snapid_t snap_id);
// 解析一个标志位集并推进游标。
int get_flags_finish(ceph::buffer::list::const_iterator *it, uint64_t *flags);
// 同步读取指定版本的标志。
int get_flags(librados::IoCtx *ioctx, const std::string &oid,
              snapid_t snap_id, uint64_t *flags);

// 追加按掩码设置版本标志的请求。
void set_flags(librados::ObjectWriteOperation *op, snapid_t snap_id,
               uint64_t flags, uint64_t mask);

// 追加操作特性查询，区别于镜像基础特性。
void op_features_get_start(librados::ObjectReadOperation *op);
// 解码操作特性掩码。
int op_features_get_finish(ceph::buffer::list::const_iterator *it,
                           uint64_t *op_features);
// 同步取得操作特性位。
int op_features_get(librados::IoCtx *ioctx, const std::string &oid,
                    uint64_t *op_features);
// 将操作特性修改并入头对象写操作。
void op_features_set(librados::ObjectWriteOperation *op,
                     uint64_t op_features, uint64_t mask);
// 同步返回操作特性更新结果。
int op_features_set(librados::IoCtx *ioctx, const std::string &oid,
                    uint64_t op_features, uint64_t mask);

// NOTE: deprecate v1 parent APIs after mimic EOLed
// 追加旧格式的父快照及重叠范围查询。
void get_parent_start(librados::ObjectReadOperation *op, snapid_t snap_id);
// 解析旧格式父信息，未传输的命名空间保持为空。
int get_parent_finish(ceph::buffer::list::const_iterator *it,
                      cls::rbd::ParentImageSpec *pspec,
                      uint64_t *parent_overlap);
// 返回指定子版本对应的父描述与重叠字节数。
int get_parent(librados::IoCtx *ioctx, const std::string &oid,
               snapid_t snap_id, cls::rbd::ParentImageSpec *pspec,
               uint64_t *parent_overlap);
// 同步绑定不带池命名空间的父快照。
int set_parent(librados::IoCtx *ioctx, const std::string &oid,
               const cls::rbd::ParentImageSpec &pspec, uint64_t parent_overlap);
// 追加旧版父关系设置，要求父池命名空间为空。
void set_parent(librados::ObjectWriteOperation *op,
                const cls::rbd::ParentImageSpec &pspec,
                uint64_t parent_overlap);
// 同步移除旧版头部父关系。
int remove_parent(librados::IoCtx *ioctx, const std::string &oid);
// 将旧版父关系移除加入写操作。
void remove_parent(librados::ObjectWriteOperation *op);

// v2 parent APIs
// 追加完整父镜像描述查询。
void parent_get_start(librados::ObjectReadOperation* op);
// 读出父描述，重叠范围需单独获取。
int parent_get_finish(ceph::buffer::list::const_iterator* it,
                      cls::rbd::ParentImageSpec* parent_image_spec);
// 同步取得新版父描述。
int parent_get(librados::IoCtx* ioctx, const std::string &oid,
               cls::rbd::ParentImageSpec* parent_image_spec);

// 追加当前镜像或快照的父级重叠查询。
void parent_overlap_get_start(librados::ObjectReadOperation* op,
                              snapid_t snap_id);
// 解析可选的重叠字节数。
int parent_overlap_get_finish(ceph::buffer::list::const_iterator* it,
                              std::optional<uint64_t>* parent_overlap);
// 返回操作状态并独立交付可选范围。
int parent_overlap_get(librados::IoCtx* ioctx, const std::string &oid,
                       snapid_t snap_id,
                       std::optional<uint64_t>* parent_overlap);

// 追加父级绑定，显式指定是否允许重新绑定。
void parent_attach(librados::ObjectWriteOperation* op,
                   const cls::rbd::ParentImageSpec& parent_image_spec,
                   uint64_t parent_overlap, bool reattach);
// 同步提交父描述、重叠长度和重连选择。
int parent_attach(librados::IoCtx *ioctx, const std::string &oid,
                  const cls::rbd::ParentImageSpec& parent_image_spec,
                  uint64_t parent_overlap, bool reattach);

// 追加新版解除父关系请求。
void parent_detach(librados::ObjectWriteOperation* op);
// 同步返回父关系解除结果。
int parent_detach(librados::IoCtx *ioctx, const std::string &oid);

// 将子镜像标识写入指定父快照的旧索引。
int add_child(librados::IoCtx *ioctx, const std::string &oid,
              const cls::rbd::ParentImageSpec &pspec,
              const std::string &c_imageid);
// 追加旧版子索引登记，父池命名空间须为空。
void add_child(librados::ObjectWriteOperation *op,
               const cls::rbd::ParentImageSpec& pspec,
               const std::string &c_imageid);
// 追加按父快照和子标识解除登记的请求。
void remove_child(librados::ObjectWriteOperation *op,
                  const cls::rbd::ParentImageSpec &pspec,
                  const std::string &c_imageid);
// 同步解除旧索引中的子镜像登记。
int remove_child(librados::IoCtx *ioctx, const std::string &oid,
                 const cls::rbd::ParentImageSpec &pspec,
                 const std::string &c_imageid);
// 追加旧版子镜像查询，键中不含命名空间。
void get_children_start(librados::ObjectReadOperation *op,
                        const cls::rbd::ParentImageSpec &pspec);
// 返回子镜像标识集合，不附带子池位置。
int get_children_finish(ceph::buffer::list::const_iterator *it,
                        std::set<std::string> *children);
// 同步列举旧版索引记录的克隆。
int get_children(librados::IoCtx *ioctx, const std::string &oid,
                 const cls::rbd::ParentImageSpec& pspec, std::set<std::string>& children);

// 追加单个快照的结构化查询。
void snapshot_get_start(librados::ObjectReadOperation* op,
                        snapid_t snap_id);
// 从游标取出一条快照描述。
int snapshot_get_finish(ceph::buffer::list::const_iterator* it,
                        cls::rbd::SnapshotInfo* snap_info);
// 同步取得指定编号的快照信息。
int snapshot_get(librados::IoCtx *ioctx, const std::string &oid,
                 snapid_t snap_id, cls::rbd::SnapshotInfo* snap_info);

// 追加快照记录，编号由调用方提供。
void snapshot_add(librados::ObjectWriteOperation *op, snapid_t snap_id,
                  const std::string &snap_name,
                  const cls::rbd::SnapshotNamespace &snap_namespace);
// 追加按编号移除快照的操作。
void snapshot_remove(librados::ObjectWriteOperation *op, snapid_t snap_id);
// 用源编号和目标名称追加快照改名。
void snapshot_rename(librados::ObjectWriteOperation *op,
                     snapid_t src_snap_id,
                     const std::string &dst_name);
// 追加快照回收请求，区别于整幅镜像入回收站。
void snapshot_trash_add(librados::ObjectWriteOperation *op,
                        snapid_t snap_id);

// 追加快照序列号和快照列表查询。
void get_snapcontext_start(librados::ObjectReadOperation *op);
// 仅接受序列号合法且快照列表严格递减的上下文。
int get_snapcontext_finish(ceph::buffer::list::const_iterator *it,
                           ::SnapContext *snapc);
// 同步返回经有效性检查的快照上下文。
int get_snapcontext(librados::IoCtx *ioctx, const std::string &oid,
                    ::SnapContext *snapc);

/// NOTE: remove after Luminous is retired
// 追加仅按编号取快照名的查询。
void get_snapshot_name_start(librados::ObjectReadOperation *op,
                             snapid_t snap_id);
// 从当前位置读出快照名。
int get_snapshot_name_finish(ceph::buffer::list::const_iterator *it,
                             std::string *name);
// 同步取得指定快照的名字。
int get_snapshot_name(librados::IoCtx *ioctx, const std::string &oid,
                      snapid_t snap_id, std::string *name);

/// NOTE: remove after Luminous is retired
// 追加单独读取快照时间的兼容操作。
void get_snapshot_timestamp_start(librados::ObjectReadOperation *op,
                                  snapid_t snap_id);
// 解码快照时间并推进游标。
int get_snapshot_timestamp_finish(ceph::buffer::list::const_iterator *it,
                                  utime_t *timestamp);
// 同步返回快照时间戳。
int get_snapshot_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                           snapid_t snap_id, utime_t *timestamp);

// 追加服务端能力查询，与指定镜像的已启用位分开。
void get_all_features_start(librados::ObjectReadOperation *op);
// 解析单个服务端特性位集。
int get_all_features_finish(ceph::buffer::list::const_iterator *it,
                            uint64_t *all_features);
// 同步获取对象类支持的全部特性位。
int get_all_features(librados::IoCtx *ioctx, const std::string &oid,
                     uint64_t *all_features);

/// NOTE: remove protection after clone v1 is retired
// 追加指定快照的保护状态查询。
void get_protection_status_start(librados::ObjectReadOperation *op,
                                 snapid_t snap_id);
// 取出保护状态码，不能缩减为布尔值。
int get_protection_status_finish(ceph::buffer::list::const_iterator *it,
                                 uint8_t *protection_status);
// 同步读取旧克隆协议的保护状态。
int get_protection_status(librados::IoCtx *ioctx, const std::string &oid,
                          snapid_t snap_id, uint8_t *protection_status);

// 同步修改快照保护状态。
int set_protection_status(librados::IoCtx *ioctx, const std::string &oid,
                          snapid_t snap_id, uint8_t protection_status);
// 追加目标快照编号及新保护状态。
void set_protection_status(librados::ObjectWriteOperation *op,
                           snapid_t snap_id, uint8_t protection_status);

// 追加快照配额查询。
void snapshot_get_limit_start(librados::ObjectReadOperation *op);
// 读出快照数量上限，单位为个。
int snapshot_get_limit_finish(ceph::buffer::list::const_iterator *it, uint64_t *limit);
// 返回头对象上记录的快照限额。
int snapshot_get_limit(librados::IoCtx *ioctx, const std::string &oid,
                       uint64_t *limit);
// 追加快照数量上限设置。
void snapshot_set_limit(librados::ObjectWriteOperation *op,
                        uint64_t limit);

// 追加条带布局查询。
void get_stripe_unit_count_start(librados::ObjectReadOperation *op);
// 两个输出均须有效，先取单元字节数再取条带数。
int get_stripe_unit_count_finish(ceph::buffer::list::const_iterator *it,
                                 uint64_t *stripe_unit,
                                 uint64_t *stripe_count);
// 返回每个条带单元的字节数及轮转对象数。
int get_stripe_unit_count(librados::IoCtx *ioctx, const std::string &oid,
                          uint64_t *stripe_unit, uint64_t *stripe_count);

// 追加条带单元与条带数的联合变更。
void set_stripe_unit_count(librados::ObjectWriteOperation *op,
                           uint64_t stripe_unit, uint64_t stripe_count);
// 同步提交两项布局参数并返回校验结果。
int set_stripe_unit_count(librados::IoCtx *ioctx, const std::string &oid,
                          uint64_t stripe_unit, uint64_t stripe_count);

// 追加镜像创建时间查询。
void get_create_timestamp_start(librados::ObjectReadOperation *op);
// 解码创建时间，输出指针必须有效。
int get_create_timestamp_finish(ceph::buffer::list::const_iterator *it,
                                utime_t *timestamp);
// 返回镜像创建时刻及读取状态。
int get_create_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                         utime_t *timestamp);

// 追加镜像访问时间查询。
void get_access_timestamp_start(librados::ObjectReadOperation *op);
// 取出访问时间，调用者须提供存储空间。
int get_access_timestamp_finish(ceph::buffer::list::const_iterator *it,
                                utime_t *timestamp);
// 返回镜像头中的访问时间。
int get_access_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                         utime_t *timestamp);

// 追加访问时间更新，无需传客户端时间。
void set_access_timestamp(librados::ObjectWriteOperation *op);
// 同步请求更新镜像访问时间。
int set_access_timestamp(librados::IoCtx *ioctx, const std::string &oid);

// 追加镜像修改时间查询。
void get_modify_timestamp_start(librados::ObjectReadOperation *op);
// 解码修改时间，输出不可为空。
int get_modify_timestamp_finish(ceph::buffer::list::const_iterator *it,
                                utime_t *timestamp);
// 同步获取镜像的修改时刻。
int get_modify_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                         utime_t *timestamp);

// 追加修改时间更新，不接收外部时间值。
void set_modify_timestamp(librados::ObjectWriteOperation *op);
// 同步刷新镜像修改时间。
int set_modify_timestamp(librados::IoCtx *ioctx, const std::string &oid);

// 同步返回指定键之后的一页二进制键值。
int metadata_list(librados::IoCtx *ioctx, const std::string &oid,
                  const std::string &start, uint64_t max_return,
                  std::map<std::string, ceph::buffer::list> *pairs);
// 追加元数据枚举，起始键本身不返回。
void metadata_list_start(librados::ObjectReadOperation *op,
                         const std::string &start, uint64_t max_return);
// 输出映射必须有效，值按缓冲区交付。
int metadata_list_finish(ceph::buffer::list::const_iterator *it,
                         std::map<std::string, ceph::buffer::list> *pairs);
// 将一批元数据键值并入头对象写操作。
void metadata_set(librados::ObjectWriteOperation *op,
                  const std::map<std::string, ceph::buffer::list> &data);
// 同步写入提供的键值集合。
int metadata_set(librados::IoCtx *ioctx, const std::string &oid,
                 const std::map<std::string, ceph::buffer::list> &data);
// 追加单个元数据键的移除。
void metadata_remove(librados::ObjectWriteOperation *op,
                     const std::string &key);
// 同步移除给定元数据项。
int metadata_remove(librados::IoCtx *ioctx, const std::string &oid,
                    const std::string &key);
// 追加精确键查询。
void metadata_get_start(librados::ObjectReadOperation* op,
                 const std::string &key);
// 从当前游标解出元数据字符串。
int metadata_get_finish(ceph::buffer::list::const_iterator *it,
                        std::string* value);
// 返回指定键的值，字符串输出不能为空。
int metadata_get(librados::IoCtx *ioctx, const std::string &oid,
                 const std::string &key, std::string *v);

// 追加父快照到完整子镜像描述的关联。
void child_attach(librados::ObjectWriteOperation *op, snapid_t snap_id,
                  const cls::rbd::ChildImageSpec& child_image);
// 写入父侧关联，子侧父描述须另行维护。
int child_attach(librados::IoCtx *ioctx, const std::string &oid,
                 snapid_t snap_id,
                 const cls::rbd::ChildImageSpec& child_image);
// 追加指定父快照下的子项移除。
void child_detach(librados::ObjectWriteOperation *op, snapid_t snap_id,
                  const cls::rbd::ChildImageSpec& child_image);
// 返回父侧解除关联的结果。
int child_detach(librados::IoCtx *ioctx, const std::string &oid,
                 snapid_t snap_id,
                 const cls::rbd::ChildImageSpec& child_image);
// 追加按父快照列举新版克隆的请求。
void children_list_start(librados::ObjectReadOperation *op,
                         snapid_t snap_id);
// 解码前清空原集合，失败时旧内容不会恢复。
int children_list_finish(ceph::buffer::list::const_iterator *it,
                         cls::rbd::ChildImageSpecs *child_images);
// 返回新版子列表，包含子镜像的定位信息。
int children_list(librados::IoCtx *ioctx, const std::string &oid,
                  snapid_t snap_id,
                  cls::rbd::ChildImageSpecs *child_images);
// 同步记录迁移配置，数据搬迁由上层执行。
int migration_set(librados::IoCtx *ioctx, const std::string &oid,
                  const cls::rbd::MigrationSpec &migration_spec);
// 追加整条迁移描述的设置。
void migration_set(librados::ObjectWriteOperation *op,
                   const cls::rbd::MigrationSpec &migration_spec);
// 同步更新已有迁移记录的状态及说明。
int migration_set_state(librados::IoCtx *ioctx, const std::string &oid,
                        cls::rbd::MigrationState state,
                        const std::string &description);
// 追加迁移状态变更，保留其余描述字段。
void migration_set_state(librados::ObjectWriteOperation *op,
                         cls::rbd::MigrationState state,
                         const std::string &description);
// 追加迁移记录读取。
void migration_get_start(librados::ObjectReadOperation *op);
// 解码一条迁移描述及其状态。
int migration_get_finish(ceph::buffer::list::const_iterator *it,
                         cls::rbd::MigrationSpec *migration_spec);
// 同步获取镜像头中的迁移配置。
int migration_get(librados::IoCtx *ioctx, const std::string &oid,
                  cls::rbd::MigrationSpec *migration_spec);
// 返回迁移记录清理结果。
int migration_remove(librados::IoCtx *ioctx, const std::string &oid);
// 将迁移信息清理并入写操作。
void migration_remove(librados::ObjectWriteOperation *op);

// operations on rbd_id objects
// 追加标识对象读取，无需再传镜像名。
void get_id_start(librados::ObjectReadOperation *op);
// 解码用于定位镜像头的标识字符串。
int get_id_finish(ceph::buffer::list::const_iterator *it, std::string *id);
// 同步取得标识对象保存的镜像编号字符串。
int get_id(librados::IoCtx *ioctx, const std::string &oid, std::string *id);

// 追加标识初始化，目录登记另行完成。
void set_id(librados::ObjectWriteOperation *op, const std::string &id);
// 返回标识写入结果，不修改目录对象。
int set_id(librados::IoCtx *ioctx, const std::string &oid, const std::string &id);

// operations on rbd_directory objects
// 通过目录按名称查找镜像标识。
int dir_get_id(librados::IoCtx *ioctx, const std::string &oid,
               const std::string &name, std::string *id);
// 追加名称到镜像标识的查询。
void dir_get_id_start(librados::ObjectReadOperation *op,
                      const std::string &image_name);
// 提取目录正向查询结果。
int dir_get_id_finish(ceph::buffer::list::const_iterator *iter, std::string *image_id);
// 追加镜像标识到名称的反向查询。
void dir_get_name_start(librados::ObjectReadOperation *op,
                        const std::string &id);
// 取出目录中登记的名称。
int dir_get_name_finish(ceph::buffer::list::const_iterator *it, std::string *name);
// 返回指定镜像标识当前对应的名称。
int dir_get_name(librados::IoCtx *ioctx, const std::string &oid,
                 const std::string &id, std::string *name);
// 追加从指定名称之后开始的限量枚举。
void dir_list_start(librados::ObjectReadOperation *op,
                    const std::string &start, uint64_t max_return);
// 解码一页名称到标识的映射。
int dir_list_finish(ceph::buffer::list::const_iterator *it, std::map<std::string, std::string> *images);
// 同步读取一页目录，续页由调用者发起。
int dir_list(librados::IoCtx *ioctx, const std::string &oid,
             const std::string &start, uint64_t max_return,
             std::map<std::string, std::string> *images);
// 追加名称与标识的目录登记。
void dir_add_image(librados::ObjectWriteOperation *op,
                   const std::string &name, const std::string &id);
// 返回目录登记结果，不创建镜像头。
int dir_add_image(librados::IoCtx *ioctx, const std::string &oid,
                  const std::string &name, const std::string &id);
// 同步移除匹配的目录映射。
int dir_remove_image(librados::IoCtx *ioctx, const std::string &oid,
                     const std::string &name, const std::string &id);
// 追加带镜像标识校验的目录移除。
void dir_remove_image(librados::ObjectWriteOperation *op,
                      const std::string &name, const std::string &id);
// atomic remove and add
// 在同一目录对象内原子更换名称并保留标识。
void dir_rename_image(librados::ObjectWriteOperation *op,
                      const std::string &src, const std::string &dest,
                      const std::string &id);
// 旧接口允许通过操作基类追加状态检查。
[[deprecated("in favor of read/write variants")]]
void dir_state_assert(librados::ObjectOperation *op,
                      cls::rbd::DirectoryState directory_state);
// 读写操作均可先追加目录状态检查，再组合依赖该状态的请求。
template<typename ObjectOperation>
void dir_state_assert(ObjectOperation *op,
                      cls::rbd::DirectoryState directory_state)
{
  bufferlist bl;
  // 把期望状态传到目录对象，避免客户端先查后改留下竞争窗口。
  encode(directory_state, bl);
  // 创建镜像时可让这项检查先于同一目录上的名称登记执行。
  op->exec(cls::rbd::method::dir_state_assert, bl);
}
// 单独检查目录状态，结果不约束后续独立写入。
int dir_state_assert(librados::IoCtx *ioctx, const std::string &oid,
                     cls::rbd::DirectoryState directory_state);
// 将目录状态设置并入写操作。
void dir_state_set(librados::ObjectWriteOperation *op,
                   cls::rbd::DirectoryState directory_state);
// 同步返回目录状态变更结果。
int dir_state_set(librados::IoCtx *ioctx, const std::string &oid,
                  cls::rbd::DirectoryState directory_state);

// operations on the rbd_object_map.$image_id object
// 追加整张对象映射的读取。
void object_map_load_start(librados::ObjectReadOperation *op);
// 按对象编号索引解码后的两位状态。
int object_map_load_finish(ceph::buffer::list::const_iterator *it,
                           ceph::BitVector<2> *object_map);
// 同步获取给定映射对象的全部状态。
int object_map_load(librados::IoCtx *ioctx, const std::string &oid,
                    ceph::BitVector<2> *object_map);
// 追加完整映射保存，保留调用方的校验配置。
void object_map_save(librados::ObjectWriteOperation *rados_op,
                     const ceph::BitVector<2> &object_map);
// 扩容时用默认状态填充新增项，缩容时要求待删项均处于该状态。
void object_map_resize(librados::ObjectWriteOperation *rados_op,
                       uint64_t object_count, uint8_t default_state);
// 追加左闭右开区间更新，可指定旧状态筛选条件。
void object_map_update(librados::ObjectWriteOperation *rados_op,
                       uint64_t start_object_no, uint64_t end_object_no,
                       uint8_t new_object_state,
                       const boost::optional<uint8_t> &current_object_state);
// 追加快照建立后的映射基线更新。
void object_map_snap_add(librados::ObjectWriteOperation *rados_op);
// 传入被删快照的映射，操作目标为承接变化的映射。
void object_map_snap_remove(librados::ObjectWriteOperation *rados_op,
                            const ceph::BitVector<2> &object_map);

// class operations on the old format, kept for
// backwards compatibility
// 在旧格式镜像上追加快照名称和编号。
void old_snapshot_add(librados::ObjectWriteOperation *rados_op,
                      snapid_t snap_id, const std::string &snap_name);
// 追加旧镜像按名称删除快照的请求。
void old_snapshot_remove(librados::ObjectWriteOperation *rados_op,
                         const std::string &snap_name);
// 为旧镜像追加编号到新名称的变更。
void old_snapshot_rename(librados::ObjectWriteOperation *rados_op,
                         snapid_t src_snap_id, const std::string &dst_name);

// 追加旧格式快照表读取。
void old_snapshot_list_start(librados::ObjectReadOperation *op);
// 名称、字节数和快照编号以相同下标对应。
int old_snapshot_list_finish(ceph::buffer::list::const_iterator *it,
                             std::vector<std::string> *names,
                             std::vector<uint64_t> *sizes,
                             ::SnapContext *snapc);
// 一次读取旧版快照上下文和并行的名称、大小列表。
int old_snapshot_list(librados::IoCtx *ioctx, const std::string &oid,
                      std::vector<std::string> *names,
                      std::vector<uint64_t> *sizes,
                      ::SnapContext *snapc);

// operations on the rbd_mirroring object
// 追加本地镜像复制标识查询。
void mirror_uuid_get_start(librados::ObjectReadOperation *op);
// 解码复制端标识字符串。
int mirror_uuid_get_finish(ceph::buffer::list::const_iterator *it,
                           std::string *uuid);
// 返回当前上下文中的本端复制标识。
int mirror_uuid_get(librados::IoCtx *ioctx, std::string *uuid);
// 同步设置本端标识，区别于对端标识。
int mirror_uuid_set(librados::IoCtx *ioctx, const std::string &uuid);
// 追加当前复制模式查询。
void mirror_mode_get_start(librados::ObjectReadOperation *op);
// 解码模式数值，不在此处检查枚举范围。
int mirror_mode_get_finish(ceph::buffer::list::const_iterator *it,
                           cls::rbd::MirrorMode *mirror_mode);
// 配置缺失时成功返回禁用模式，其他错误照常传递。
int mirror_mode_get(librados::IoCtx *ioctx,
                    cls::rbd::MirrorMode *mirror_mode);
// 同步提交复制模式切换。
int mirror_mode_set(librados::IoCtx *ioctx,
                    cls::rbd::MirrorMode mirror_mode);

// 同步查询远端命名空间，缺失错误由调用者解释。
int mirror_remote_namespace_get(librados::IoCtx *ioctx,
				std::string *mirror_namespace);
// 同步修改复制目标命名空间。
int mirror_remote_namespace_set(librados::IoCtx *ioctx,
				const std::string &mirror_namespace);

// 同步通报站点名称和集群标识。
int mirror_peer_ping(librados::IoCtx *ioctx,
                     const std::string& site_name,
                     const std::string& fsid);
// 追加站点通报，方向固定为发送。
void mirror_peer_ping(librados::ObjectWriteOperation *op,
                      const std::string& site_name,
                      const std::string& fsid);
// 追加全部复制对端查询。
void mirror_peer_list_start(librados::ObjectReadOperation *op);
// 解析前清空原有对端，错误时不保留旧列表。
int mirror_peer_list_finish(ceph::buffer::list::const_iterator *it,
                            std::vector<cls::rbd::MirrorPeer> *peers);
// 返回已登记的复制对端描述。
int mirror_peer_list(librados::IoCtx *ioctx,
                     std::vector<cls::rbd::MirrorPeer> *peers);
// 同步登记完整对端描述。
int mirror_peer_add(librados::IoCtx *ioctx,
                    const cls::rbd::MirrorPeer& mirror_peer);
// 追加复制对端登记请求。
void mirror_peer_add(librados::ObjectWriteOperation *op,
                     const cls::rbd::MirrorPeer& mirror_peer);
// 同步移除指定复制对端。
int mirror_peer_remove(librados::IoCtx *ioctx,
                       const std::string &uuid);
// 同步修改一个对端的客户端名称。
int mirror_peer_set_client(librados::IoCtx *ioctx,
                           const std::string &uuid,
                           const std::string &client_name);
// 同步更新对端集群名称。
int mirror_peer_set_cluster(librados::IoCtx *ioctx,
                            const std::string &uuid,
                            const std::string &cluster_name);
// 同步请求修改对端的收发方向。
int mirror_peer_set_direction(
    librados::IoCtx *ioctx, const std::string &uuid,
    cls::rbd::MirrorPeerDirection mirror_peer_direction);

// 追加从本地标识之后开始的一页复制关系查询。
void mirror_image_list_start(librados::ObjectReadOperation *op,
                             const std::string &start, uint64_t max_return);
// 结果以本地镜像标识为键，值为全局标识。
int mirror_image_list_finish(ceph::buffer::list::const_iterator *it,
                             std::map<std::string, std::string> *mirror_image_ids);
// 同步取得指定游标之后的复制目录页。
int mirror_image_list(librados::IoCtx *ioctx,
                      const std::string &start, uint64_t max_return,
                      std::map<std::string, std::string> *mirror_image_ids);
// 追加全局标识到本地标识的反向查询。
void mirror_image_get_image_id_start(librados::ObjectReadOperation *op,
                                     const std::string &global_image_id);
// 从反查结果解码本地镜像标识。
int mirror_image_get_image_id_finish(ceph::buffer::list::const_iterator *it,
                                     std::string *image_id);
// 返回与全局标识关联的本地镜像标识。
int mirror_image_get_image_id(librados::IoCtx *ioctx,
                              const std::string &global_image_id,
                              std::string *image_id);
// 同步取得镜像复制配置及其状态。
int mirror_image_get(librados::IoCtx *ioctx, const std::string &image_id,
                     cls::rbd::MirrorImage *mirror_image);
// 追加一个本地镜像的复制配置查询。
void mirror_image_get_start(librados::ObjectReadOperation *op,
                            const std::string &image_id);
// 解码单条镜像复制记录。
int mirror_image_get_finish(ceph::buffer::list::const_iterator *iter,
                            cls::rbd::MirrorImage *mirror_image);
// 追加镜像复制记录的设置。
void mirror_image_set(librados::ObjectWriteOperation *op,
                      const std::string &image_id,
                      const cls::rbd::MirrorImage &mirror_image);
// 同步登记或更新本地镜像的复制信息。
int mirror_image_set(librados::IoCtx *ioctx, const std::string &image_id,
                     const cls::rbd::MirrorImage &mirror_image);
// 追加按本地标识注销镜像复制的操作。
void mirror_image_remove(librados::ObjectWriteOperation *op,
                         const std::string &image_id);
// 返回复制记录移除结果，不删除镜像数据。
int mirror_image_remove(librados::IoCtx *ioctx,
                        const std::string &image_id);
// 同步提交某个全局镜像的站点状态。
int mirror_image_status_set(librados::IoCtx *ioctx,
                            const std::string &global_image_id,
                            const cls::rbd::MirrorImageSiteStatus &status);
// 追加单站点上报，读取端可取得多个站点的状态。
void mirror_image_status_set(librados::ObjectWriteOperation *op,
                             const std::string &global_image_id,
                             const cls::rbd::MirrorImageSiteStatus &status);
// 返回聚合的镜像复制状态。
int mirror_image_status_get(librados::IoCtx *ioctx,
                            const std::string &global_image_id,
                            cls::rbd::MirrorImageStatus *status);
// 追加按全局镜像标识读取状态的操作。
void mirror_image_status_get_start(librados::ObjectReadOperation *op,
                                   const std::string &global_image_id);
// 解码完整复制状态，区别于写入的单站点记录。
int mirror_image_status_get_finish(ceph::buffer::list::const_iterator *iter,
                                   cls::rbd::MirrorImageStatus *status);
// 以本地镜像标识关联两张表，缺少状态的镜像仍计入本页配额。
int mirror_image_status_list(librados::IoCtx *ioctx,
                             const std::string &start, uint64_t max_return,
                             std::map<std::string, cls::rbd::MirrorImage> *images,
                             std::map<std::string, cls::rbd::MirrorImageStatus> *statuses);
// 追加带状态的镜像分页查询。
void mirror_image_status_list_start(librados::ObjectReadOperation *op,
                                    const std::string &start,
                                    uint64_t max_return);
// 解码前清空两个输出，成功后再配对使用。
int mirror_image_status_list_finish(ceph::buffer::list::const_iterator *iter,
                                    std::map<std::string, cls::rbd::MirrorImage> *images,
                                    std::map<std::string, cls::rbd::MirrorImageStatus> *statuses);
// 同步取得按状态分类的计数。
int mirror_image_status_get_summary(
    librados::IoCtx *ioctx,
    const std::vector<cls::rbd::MirrorPeer>& mirror_peer_sites,
    std::map<cls::rbd::MirrorImageStatusState, int32_t> *states);
// 追加携带对端信息的状态统计请求。
void mirror_image_status_get_summary_start(
    librados::ObjectReadOperation *op,
    const std::vector<cls::rbd::MirrorPeer>& mirror_peer_sites);
// 解码各状态对应的镜像数量。
int mirror_image_status_get_summary_finish(
    ceph::buffer::list::const_iterator *iter,
    std::map<cls::rbd::MirrorImageStatusState, int32_t> *states);
// 返回全局镜像状态清理结果。
int mirror_image_status_remove(librados::IoCtx *ioctx,
                               const std::string &global_image_id);
// 追加指定镜像运行状态的移除。
void mirror_image_status_remove(librados::ObjectWriteOperation *op,
                                const std::string &global_image_id);
// 同步请求清理离线实例的状态。
int mirror_image_status_remove_down(librados::IoCtx *ioctx);
// 追加失联状态批量清理。
void mirror_image_status_remove_down(librados::ObjectWriteOperation *op);

// 同步取得对应的实例实体信息。
int mirror_image_instance_get(librados::IoCtx *ioctx,
                              const std::string &global_image_id,
                              entity_inst_t *instance);
// 追加单镜像的实例查询。
void mirror_image_instance_get_start(librados::ObjectReadOperation *op,
                                     const std::string &global_image_id);
// 解码实例实体，结果并非实例编号字符串。
int mirror_image_instance_get_finish(ceph::buffer::list::const_iterator *iter,
                                     entity_inst_t *instance);
// 同步分页获取本地镜像到实例的映射。
int mirror_image_instance_list(librados::IoCtx *ioctx,
                               const std::string &start, uint64_t max_return,
                               std::map<std::string, entity_inst_t> *instances);
// 追加以镜像为单位的实例分页读取。
void mirror_image_instance_list_start(librados::ObjectReadOperation *op,
                                      const std::string &start,
                                      uint64_t max_return);
// 先清空旧页，再解码镜像到实例的映射。
int mirror_image_instance_list_finish(ceph::buffer::list::const_iterator *iter,
                                      std::map<std::string, entity_inst_t> *instances);

// 追加已登记实例的标识列表查询。
void mirror_instances_list_start(librados::ObjectReadOperation *op);
// 以本次返回的编号列表替换已有内容。
int mirror_instances_list_finish(ceph::buffer::list::const_iterator *iter,
                                 std::vector<std::string> *instance_ids);
// 返回实例标识列表，不按镜像分组。
int mirror_instances_list(librados::IoCtx *ioctx,
                          std::vector<std::string> *instance_ids);
// 追加单个实例的注册。
void mirror_instances_add(librados::ObjectWriteOperation *op,
                          const std::string &instance_id);
// 同步向领导者对象注册实例标识。
int mirror_instances_add(librados::IoCtx *ioctx,
                         const std::string &instance_id);
// 追加复制实例注销。
void mirror_instances_remove(librados::ObjectWriteOperation *op,
                             const std::string &instance_id);
// 同步从名册中移除实例。
int mirror_instances_remove(librados::IoCtx *ioctx,
                            const std::string &instance_id);

// image mapping related routines
// 追加全局镜像标识之后的分配记录查询。
void mirror_image_map_list_start(librados::ObjectReadOperation *op,
                                 const std::string &start_after,
                                 uint64_t max_read);
// 解码全局标识到分配记录的映射。
int mirror_image_map_list_finish(ceph::buffer::list::const_iterator *iter,
                                 std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping);
// 同步从领导者对象取得分配表的一页。
int mirror_image_map_list(librados::IoCtx *ioctx,
                          const std::string &start_after, uint64_t max_read,
                          std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping);
// 追加镜像到实例的分配更新。
void mirror_image_map_update(librados::ObjectWriteOperation *op,
                             const std::string &global_image_id,
                             const cls::rbd::MirrorImageMap &image_map);
// 追加镜像分配记录删除，保留实例名册。
void mirror_image_map_remove(librados::ObjectWriteOperation *op,
                             const std::string &global_image_id);

// 追加指定快照与对端的解绑。
void mirror_image_snapshot_unlink_peer(librados::ObjectWriteOperation *op,
                                       snapid_t snap_id,
                                       const std::string &mirror_peer_uuid);
// 同步移除单个复制快照的对端引用。
int mirror_image_snapshot_unlink_peer(librados::IoCtx *ioctx,
                                      const std::string &oid,
                                      snapid_t snap_id,
                                      const std::string &mirror_peer_uuid);
// 追加完成标志和对象编号，只有非主快照及其降级状态会记录编号。
void mirror_image_snapshot_set_copy_progress(librados::ObjectWriteOperation *op,
                                             snapid_t snap_id, bool complete,
                                             uint64_t copy_progress);
// 返回复制快照进度写入结果。
int mirror_image_snapshot_set_copy_progress(librados::IoCtx *ioctx,
                                            const std::string &oid,
                                            snapid_t snap_id, bool complete,
                                            uint64_t copy_progress);

// Groups functions
// 同步列举组名称到组标识的映射。
int group_dir_list(librados::IoCtx *ioctx, const std::string &oid,
                   const std::string &start, uint64_t max_return,
                   std::map<std::string, std::string> *groups);
// 同步添加组目录项，不写组成员。
int group_dir_add(librados::IoCtx *ioctx, const std::string &oid,
                  const std::string &name, const std::string &id);
// 同步更改组名，组标识保持不变。
int group_dir_rename(librados::IoCtx *ioctx, const std::string &oid,
                     const std::string &src, const std::string &dest,
                     const std::string &id);
// 同步删除名称与标识匹配的组目录项。
int group_dir_remove(librados::IoCtx *ioctx, const std::string &oid,
                     const std::string &name, const std::string &id);
// 同步移除组内的一条镜像记录。
int group_image_remove(librados::IoCtx *ioctx, const std::string &oid,
                       const cls::rbd::GroupImageSpec &spec);
// 以成员描述为游标，同步返回一页成员状态。
int group_image_list(librados::IoCtx *ioctx, const std::string &oid,
                     const cls::rbd::GroupImageSpec &start,
                     uint64_t max_return,
                     std::vector<cls::rbd::GroupImageStatus> *images);
// 同步写入单个组成员的状态。
int group_image_set(librados::IoCtx *ioctx, const std::string &oid,
                    const cls::rbd::GroupImageStatus &st);
// 同步为镜像登记所属组。
int image_group_add(librados::IoCtx *ioctx, const std::string &oid,
                    const cls::rbd::GroupSpec &group_spec);
// 同步删除镜像头上的指定组引用。
int image_group_remove(librados::IoCtx *ioctx, const std::string &oid,
                       const cls::rbd::GroupSpec &group_spec);
// 追加镜像所属组查询。
void image_group_get_start(librados::ObjectReadOperation *op);
// 解析所属组的池和标识。
int image_group_get_finish(ceph::buffer::list::const_iterator *iter,
                           cls::rbd::GroupSpec *group_spec);
// 返回镜像侧记录的组描述。
int image_group_get(librados::IoCtx *ioctx, const std::string &oid,
                    cls::rbd::GroupSpec *group_spec);
// 同步保存组快照记录，成员快照操作由上层协调。
int group_snap_set(librados::IoCtx *ioctx, const std::string &oid,
                   const cls::rbd::GroupSnapshot &snapshot);
// 同步清除指定组快照的元数据。
int group_snap_remove(librados::IoCtx *ioctx, const std::string &oid,
                      const std::string &snap_id);
// 通过组快照标识同步读取完整描述。
int group_snap_get_by_id(librados::IoCtx *ioctx, const std::string &oid,
                         const std::string &snap_id,
                         cls::rbd::GroupSnapshot *snapshot);
// 追加组快照记录的分页读取。
void group_snap_list_start(librados::ObjectReadOperation *op,
                           const cls::rbd::GroupSnapshot &start,
                           uint64_t max_return);
// 读取快照记录列表，创建顺序另有查询接口。
int group_snap_list_finish(ceph::buffer::list::const_iterator *iter,
                           std::vector<cls::rbd::GroupSnapshot> *snapshots);
// 返回一页组快照描述，续页由调用者控制。
int group_snap_list(librados::IoCtx *ioctx, const std::string &oid,
                    const cls::rbd::GroupSnapshot &start,
                    uint64_t max_return,
                    std::vector<cls::rbd::GroupSnapshot> *snapshots);
// 以组快照标识为游标追加顺序查询。
void group_snap_list_order_start(librados::ObjectReadOperation *op,
                                 const std::string &start_snap_id,
                                 uint64_t max_return);
// 解码按快照标识索引的顺序号。
int group_snap_list_order_finish(ceph::buffer::list::const_iterator *iter,
                                 std::map<std::string, uint64_t> *snap_order);
// 返回指定标识之后的组快照顺序表。
int group_snap_list_order(librados::IoCtx *ioctx, const std::string &oid,
                          const std::string &snap_id, uint64_t max_return,
                          std::map<std::string, uint64_t> *snap_order);
 
// operations on rbd_trash object
// 追加镜像回收站登记。
void trash_add(librados::ObjectWriteOperation *op,
               const std::string &id,
               const cls::rbd::TrashImageSpec &trash_spec);
// 同步写入镜像回收信息。
int trash_add(librados::IoCtx *ioctx, const std::string &id,
              const cls::rbd::TrashImageSpec &trash_spec);
// 追加回收站条目移除。
void trash_remove(librados::ObjectWriteOperation *op,
                  const std::string &id);
// 返回记录移除结果，不执行数据对象删除。
int trash_remove(librados::IoCtx *ioctx, const std::string &id);
// 追加按标识分页读取回收站的操作。
void trash_list_start(librados::ObjectReadOperation *op,
                      const std::string &start, uint64_t max_return);
// 输出映射必须有效，值为完整回收描述。
int trash_list_finish(ceph::buffer::list::const_iterator *it,
                      std::map<std::string, cls::rbd::TrashImageSpec> *entries);
// 返回指定起点之后至多给定数量的回收条目。
int trash_list(librados::IoCtx *ioctx,
               const std::string &start, uint64_t max_return,
               std::map<std::string, cls::rbd::TrashImageSpec> *entries);
// 追加精确查找回收站条目的请求。
void trash_get_start(librados::ObjectReadOperation *op,
                     const std::string &id);
// 解码一条回收记录，输出不能为空。
int trash_get_finish(ceph::buffer::list::const_iterator *it,
                     cls::rbd::TrashImageSpec *trash_spec);
// 返回镜像当前的回收信息和状态。
int trash_get(librados::IoCtx *ioctx, const std::string &id,
              cls::rbd::TrashImageSpec *trash_spec);
// 追加条件状态变更，参数顺序是目标状态在前、预期状态在后。
void trash_state_set(librados::ObjectWriteOperation *op,
                     const std::string &id,
                     const cls::rbd::TrashImageState &trash_state,
                     const cls::rbd::TrashImageState &expect_state);
// 已达目标时可重复提交，状态冲突返回 -ESTALE。
int trash_state_set(librados::IoCtx *ioctx, const std::string &id,
                    const cls::rbd::TrashImageState &trash_state,
                    const cls::rbd::TrashImageState &expect_state);

// operations on rbd_namespace object
// 追加命名空间名称登记。
void namespace_add(librados::ObjectWriteOperation *op,
                   const std::string &name);
// 返回命名空间登记结果，目录初始化另行处理。
int namespace_add(librados::IoCtx *ioctx, const std::string &name);
// 追加命名空间索引项移除。
void namespace_remove(librados::ObjectWriteOperation *op,
                      const std::string &name);
// 返回名称移除结果，不遍历其中的镜像。
int namespace_remove(librados::IoCtx *ioctx, const std::string &name);
// 追加从指定名称之后开始的命名空间枚举。
void namespace_list_start(librados::ObjectReadOperation *op,
                          const std::string &start, uint64_t max_return);
// 解码一页名称，调用者须提供输出列表。
int namespace_list_finish(ceph::buffer::list::const_iterator *it,
                          std::list<std::string> *entries);
// 同步返回当前上下文可查到的一页命名空间。
int namespace_list(librados::IoCtx *ioctx,
                   const std::string &start, uint64_t max_return,
                   std::list<std::string> *entries);

// operations on data objects
// 将序列比较与后续数据修改放在同一个新式写操作中。
void assert_snapc_seq(neorados::WriteOp* op,
                      uint64_t snapc_seq,
                      cls::rbd::AssertSnapcSeqState state);
// 追加数据对象的序列检查，比较方向由状态参数选择。
void assert_snapc_seq(librados::ObjectWriteOperation *op,
                      uint64_t snapc_seq,
                      cls::rbd::AssertSnapcSeqState state);
// 同步检查序列关系，检查成功不会锁住对象。
int assert_snapc_seq(librados::IoCtx *ioctx, const std::string &oid,
                     uint64_t snapc_seq,
                     cls::rbd::AssertSnapcSeqState state);

// 向新写操作追加父数据复制，子对象已存在时可直接成功。
void copyup(neorados::WriteOp* op, ceph::buffer::list data);
// 向传统写操作追加完整数据复制。
void copyup(librados::ObjectWriteOperation *op, ceph::buffer::list data);
// 返回复制操作状态，成功不代表本次实际写过数据。
int copyup(librados::IoCtx *ioctx, const std::string &oid,
           ceph::buffer::list data);

// 区间起点须严格递增，紧凑数据按相同顺序拼接，省去区间之间的空洞。
void sparse_copyup(neorados::WriteOp* op,
                   const std::vector<std::pair<uint64_t, uint64_t>>& extent_map,
                   ceph::buffer::list data);
// 用字节偏移到长度的映射追加稀疏复制。
void sparse_copyup(librados::ObjectWriteOperation *op,
                   const std::map<uint64_t, uint64_t> &extent_map,
                   ceph::buffer::list data);
// 同步执行稀疏复制，空区间也可创建空对象。
int sparse_copyup(librados::IoCtx *ioctx, const std::string &oid,
                  const std::map<uint64_t, uint64_t> &extent_map,
                  ceph::buffer::list data);

// 追加数据对象稀疏化，粒度按字节给出。
void sparsify(librados::ObjectWriteOperation *op, uint64_t sparse_size,
              bool remove_empty);
// 同步稀疏化指定对象，调用者决定能否删除全零对象。
int sparsify(librados::IoCtx *ioctx, const std::string &oid, uint64_t sparse_size,
             bool remove_empty);

} // namespace cls_client
} // namespace librbd

#endif // CEPH_LIBRBD_CLS_RBD_CLIENT_H
