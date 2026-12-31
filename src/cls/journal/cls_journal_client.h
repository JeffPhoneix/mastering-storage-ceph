// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLS_JOURNAL_CLIENT_H
#define CEPH_CLS_JOURNAL_CLIENT_H

#include "include/rados/librados_fwd.hpp"
#include "cls/journal/cls_journal_types.h"
#include "cls/journal/cls_journal_ops.h"
#include <set>
#include <boost/optional.hpp>

class Context;

namespace cls {
namespace journal {
namespace client {

// 将创建日志头加入写操作，容量按二的指定次幂计字节。
void create(librados::ObjectWriteOperation *op,
            uint8_t order, uint8_t splay, int64_t pool_id);
// 在目标对象同步创建日志头，已存在时返回重复错误。
int create(librados::IoCtx &ioctx, const std::string &oid, uint8_t order,
           uint8_t splay, int64_t pool_id);

// 异步读取固定布局，池上下文和输出地址须保持有效直至回调。
void get_immutable_metadata(librados::IoCtx &ioctx, const std::string &oid,
                            uint8_t *order, uint8_t *splay_width,
			    int64_t *pool_id, Context *on_finish);
// 先读两个组号再分页合入客户端，最终成功才表示两阶段都完成。
void get_mutable_metadata(librados::IoCtx &ioctx, const std::string &oid,
                          uint64_t *minimum_set, uint64_t *active_set,
                          std::set<cls::journal::Client> *clients,
                          Context *on_finish);

// 请求推进保留下界，不能超过当前活动组。
void set_minimum_set(librados::ObjectWriteOperation *op, uint64_t object_set);
// 请求推进活动组，同号重放成功，回退会被拒绝。
void set_active_set(librados::ObjectWriteOperation *op, uint64_t object_set);

// journal client helpers
// 同步取得完整注册记录，缺失时返回错误。
int get_client(librados::IoCtx &ioctx, const std::string &oid,
               const std::string &id, cls::journal::Client *client);
// 仅向读操作加入按客户端标识查询的请求。
void get_client_start(librados::ObjectReadOperation *op,
                      const std::string &id);
// 从对应应答位置解出一条注册记录，并推进迭代器。
int get_client_finish(bufferlist::const_iterator *iter,
                      cls::journal::Client *client);

// 同步注册新标识，已有标识即使处于断开状态也不能复用。
int client_register(librados::IoCtx &ioctx, const std::string &oid,
                    const std::string &id, const bufferlist &data);
// 构造注册子操作，初始提交位置由对象类选择。
void client_register(librados::ObjectWriteOperation *op,
                     const std::string &id, const bufferlist &data);

// 同步替换私有数据并保留客户端状态和进度。
int client_update_data(librados::IoCtx &ioctx, const std::string &oid,
                       const std::string &id, const bufferlist &data);
// 将整段私有数据更新加入写操作，不在此提交。
void client_update_data(librados::ObjectWriteOperation *op,
                        const std::string &id, const bufferlist &data);
// 同步更新连接状态，断开后记录仍可查询。
int client_update_state(librados::IoCtx &ioctx, const std::string &oid,
                        const std::string &id, cls::journal::ClientState state);
// 在组合写入中仅改变指定注册记录的状态。
void client_update_state(librados::ObjectWriteOperation *op,
                         const std::string &id,
                         cls::journal::ClientState state);

// 同步注销并触发标签回收，未注册时返回错误。
int client_unregister(librados::IoCtx &ioctx, const std::string &oid,
                      const std::string &id);
// 仅加入注销子操作，由调用方选择提交时机。
void client_unregister(librados::ObjectWriteOperation *op,
		       const std::string &id);

// 提交整组位置，条数不得超过创建日志时指定的组宽。
void client_commit(librados::ObjectWriteOperation *op, const std::string &id,
                   const cls::journal::ObjectSetPosition &commit_position);

// 等待分页完成并合入已有集合，失败时可能已有部分结果。
int client_list(librados::IoCtx &ioctx, const std::string &oid,
                std::set<cls::journal::Client> *clients);
// 异步分页追加到调用方集合，收到最终通知前须保留集合及池上下文。
void client_list(librados::IoCtx &ioctx, const std::string &oid,
                 std::set<cls::journal::Client> *clients, Context *on_finish);

// journal tag helpers
// 同步读取候选序号，查询不会为调用者预留它。
int get_next_tag_tid(librados::IoCtx &ioctx, const std::string &oid,
                     uint64_t *tag_tid);
// 把下一标签号查询加入读操作，查询无需输入参数。
void get_next_tag_tid_start(librados::ObjectReadOperation *op);
// 从应答当前位置消费一个无符号标签序号。
int get_next_tag_tid_finish(bufferlist::const_iterator *iter,
                            uint64_t *tag_tid);

// 同步按序号读取标签，无需提供所属类别。
int get_tag(librados::IoCtx &ioctx, const std::string &oid,
            uint64_t tag_tid, cls::journal::Tag *tag);
// 将指定标签的查询加入组合读取。
void get_tag_start(librados::ObjectReadOperation *op,
                   uint64_t tag_tid);
// 读取完整标签，包括申请新类别后实际得到的编号。
int get_tag_finish(bufferlist::const_iterator *iter, cls::journal::Tag *tag);

// 同步尝试创建标签，返回状态中不含分配出的类别。
int tag_create(librados::IoCtx &ioctx, const std::string &oid,
               uint64_t tag_tid, uint64_t tag_class,
               const bufferlist &data);
// 构造标签写入，候选序号须与执行时的共享计数器相符。
void tag_create(librados::ObjectWriteOperation *op,
                uint64_t tag_tid, uint64_t tag_class,
                const bufferlist &data);

// 同步筛选标签并清空旧输出，当前实现满页时没有推进游标。
int tag_list(librados::IoCtx &ioctx, const std::string &oid,
             const std::string &client_id, boost::optional<uint64_t> tag_class,
             std::set<cls::journal::Tag> *tags);
// 加入一页查询，零从头开始，非零起点不包含自身。
void tag_list_start(librados::ObjectReadOperation *op,
                    uint64_t start_after_tag_tid, uint64_t max_return,
                    const std::string &client_id,
                    boost::optional<uint64_t> tag_class);
// 解出按序号排列的单页集合，续页由调用方发起。
int tag_list_finish(bufferlist::const_iterator *iter,
                    std::set<cls::journal::Tag> *tags);

// journal entry helpers
// 在普通追加前检查对象旧长度，软上限以字节计。
void guard_append(librados::ObjectWriteOperation *op, uint64_t soft_max_size);
// 加入带检查的整批追加，旧长度未达阈值时本批仍可能越界。
void append(librados::ObjectWriteOperation *op, uint64_t soft_max_size,
            bufferlist &data);

} // namespace client
} // namespace journal
} // namespace cls

#endif // CEPH_CLS_JOURNAL_CLIENT_H
