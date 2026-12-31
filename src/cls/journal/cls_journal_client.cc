// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/journal/cls_journal_client.h"
#include "include/rados/librados.hpp"
#include "include/buffer.h"
#include "include/Context.h"
#include "common/Cond.h"
#include <errno.h>
using namespace cls::journal;

namespace cls {
namespace journal {
namespace client {
using ceph::encode;
using ceph::decode;

namespace {


// 为异步对象类读取保存请求目标，并将 librados 完成事件转交给具体上下文。
struct C_AioExec : public Context {
  // 借用调用方的池上下文，分页结束前还要用它提交请求。
  librados::IoCtx &ioctx;
  // 复制头对象名，使后续请求不依赖传入字符串的寿命。
  std::string oid;

  // 首次提交和各次续读使用同一个池和对象名。
  C_AioExec(librados::IoCtx &_ioctx, const std::string &_oid)
    : ioctx(_ioctx), oid(_oid) {
  }

  // 每次异步操作完成后，由 librados 以创建完成句柄时传入的指针回调。
  static void rados_callback(rados_completion_t c, void *arg) {
    // 还原当前请求上下文，由其虚函数决定继续分页还是收尾。
    Context *ctx = reinterpret_cast<Context *>(arg);
    // 传递实际执行结果，回调后上下文可能已经释放。
    ctx->complete(rados_aio_get_return_value(c));
  }
};

// 跨多个异步请求累计客户端记录，只在最后一页或错误时通知上层。
struct C_ClientList : public C_AioExec {
  // 调用方提供的集合逐页追加，失败时不会撤销先前插入的记录。
  std::set<cls::journal::Client> *clients;
  // 持有最终通知目标，续读时暂不触发。
  Context *on_finish;
  // 页应答存放在上下文内，发送函数返回后仍须可写。
  bufferlist outbl;

  // 保存输出和完成目标，首个请求由调用方显式启动。
  C_ClientList(librados::IoCtx &_ioctx, const std::string &_oid,
               std::set<cls::journal::Client> *_clients,
               Context *_on_finish)
    : C_AioExec(_ioctx, _oid), clients(_clients), on_finish(_on_finish) {}

  // 从指定标识之后请求一页，首轮传空字符串。
  void send(const std::string &start_after) {
    bufferlist inbl;
    // 先写排他游标，再写期望的最大记录数。
    encode(start_after, inbl);
    encode(JOURNAL_MAX_RETURN, inbl);

    librados::ObjectReadOperation op;
    // 把分页查询加入读操作，此时尚未提交。
    op.exec(method::client_list, inbl);

    // 复用应答缓冲前清除上一页内容。
    outbl.clear();
    // 让本页完成回调重新进入同一分页上下文。
    librados::AioCompletion *rados_completion =
       librados::Rados::aio_create_completion(this, rados_callback);
    // 提交后由回调检查实际读取结果，返回值只用于检查提交。
    int r = ioctx.aio_operate(oid, rados_completion, &op, &outbl);
    // 此处要求提交成功，立即失败会触发断言。
    ceph_assert(r == 0);
    // 释放提交方持有的完成句柄引用，分页上下文仍由回调使用。
    rados_completion->release();
  }

  // 覆盖默认完成逻辑，使满页续读时上下文不会被提前销毁。
  void complete(int r) override {
    // 本页读取失败就结束，先前各页的输出仍在。
    if (r < 0) {
      finish(r);
      return;
    }

    try {
      auto iter = outbl.cbegin();
      std::set<cls::journal::Client> partial_clients;
      // 先解到临时集合，避免把坏页中的部分记录并入结果。
      decode(partial_clients, iter);

      std::string start_after;
      // 空页没有可用末键，直接进入短页收尾。
      if (!partial_clients.empty()) {
        // 取本页最大标识作为下次查询的排他起点。
        start_after = partial_clients.rbegin()->id;
        // 仅合入本页记录，同标识的已有元素不会被替换。
        clients->insert(partial_clients.begin(), partial_clients.end());
      }

      // 不满请求条数即认为读尽，恰好满页还需继续确认。
      if (partial_clients.size() < JOURNAL_MAX_RETURN) {
        finish(0);
      } else {
        // 同一时刻只提交下一页，等待其回调后再决定是否结束。
        send(start_after);
      }
    // 应答格式错误统一向上报告坏消息。
    } catch (const buffer::error &err) {
      finish(-EBADMSG);
    }
  }

  // 结束分页时统一回调并回收自主管理寿命的上下文。
  void finish(int r) override {
    // 先把最终状态交给调用方，此后不再访问其输出集合。
    on_finish->complete(r);
    // 覆盖了默认的 complete，故只在终点显式释放自身。
    delete this;
  }
};

// 将三项固定布局合并读取，按提交次序消费拼接应答。
struct C_ImmutableMetadata : public C_AioExec {
  // 容量指数写入调用方提供的单字节位置。
  uint8_t *order;
  // 组宽输出用于确定每组并行对象数量。
  uint8_t *splay_width;
  // 数据池编号保留负值，供上层选择头对象所在池。
  int64_t *pool_id;
  // 解码完成或读取失败后由此通知打开日志的流程。
  Context *on_finish;
  // 持有三项子操作的顺序输出直到回调解码。
  bufferlist outbl;

  // 保存借用的输出地址，调用方须保持其有效直至通知。
  C_ImmutableMetadata(librados::IoCtx &_ioctx, const std::string &_oid,
                      uint8_t *_order, uint8_t *_splay_width,
		      int64_t *_pool_id, Context *_on_finish)
    : C_AioExec(_ioctx, _oid), order(_order), splay_width(_splay_width),
      pool_id(_pool_id), on_finish(_on_finish) {
  }

  // 在同一头对象上提交一次包含三项查询的读操作。
  void send() {
    librados::ObjectReadOperation op;
    bufferlist inbl;
    // 第一段应答为容量指数。
    op.exec(method::get_order, inbl);
    // 第二段应答为对象组宽度。
    op.exec(method::get_splay_width, inbl);
    // 最后读取有符号的数据池编号。
    op.exec(method::get_pool_id, inbl);

    // 使用公共回调将执行结果送入默认的上下文完成流程。
    librados::AioCompletion *rados_completion =
      librados::Rados::aio_create_completion(this, rados_callback);
    // 异步读取把应答写入成员缓冲，提交成功仍需等待回调。
    int r = ioctx.aio_operate(oid, rados_completion, &op, &outbl);
    ceph_assert(r == 0);
    // 交还本地句柄引用，实际完成由 librados 通知。
    rados_completion->release();
  }

  // 仅在对象读取成功后解码，随后由默认完成流程释放上下文。
  void finish(int r) override {
    // 读取失败时保留原状态码，不触碰输出。
    if (r == 0) {
      try {
        auto iter = outbl.cbegin();
        // 与三次调用顺序严格对应，共用迭代器连续取值。
        decode(*order, iter);
        decode(*splay_width, iter);
        decode(*pool_id, iter);
      // 后段解码失败时前面的输出可能已写入，应以最终状态为准。
      } catch (const buffer::error &err) {
        r = -EBADMSG;
      }
    }
    // 成功和失败都只通知调用方一次。
    on_finish->complete(r);
  }
};

// 先组合读取两个组边界，再将最终通知职责交给客户端分页请求。
struct C_MutableMetadata : public C_AioExec {
  // 存放最早保留的组号。
  uint64_t *minimum_set;
  // 存放当前写入的组号。
  uint64_t *active_set;
  // 第二阶段上下文同时负责第一阶段失败时的收尾。
  C_ClientList *client_list;
  // 本缓冲只接收两个组号，客户端列表另有自己的缓冲。
  bufferlist outbl;

  // 关联调用方的边界输出与尚未启动的分页请求。
  C_MutableMetadata(librados::IoCtx &_ioctx, const std::string &_oid,
                    uint64_t *_minimum_set, uint64_t *_active_set,
                    C_ClientList *_client_list)
    : C_AioExec(_ioctx, _oid), minimum_set(_minimum_set),
      active_set(_active_set), client_list(_client_list) {}

  // 一次读取同一对象的保留下界和活动组。
  void send() {
    librados::ObjectReadOperation op;
    bufferlist inbl;
    // 先请求下界，保证解码时第一项是最早保留组。
    op.exec(method::get_minimum_set, inbl);
    // 紧接着请求活动组，共享同一应答缓冲。
    op.exec(method::get_active_set, inbl);

    // 回调将先进入组号读取的完成函数。
    librados::AioCompletion *rados_completion =
      librados::Rados::aio_create_completion(this, rados_callback);
    // 提交成功仅表示请求已交出，不能立即启动列表读取。
    int r = ioctx.aio_operate(oid, rados_completion, &op, &outbl);
    ceph_assert(r == 0);
    // 释放本地引用，异步结果通过完成回调到达。
    rados_completion->release();
  }

  // 成功则启动分页，失败则借用分页上下文完成错误通知。
  void finish(int r) override {
    // 只有读取成功才可解释两段返回值。
    if (r == 0) {
      try {
        auto iter = outbl.cbegin();
        // 按请求次序填入下界和活动组，二者宽度相同。
        decode(*minimum_set, iter);
        decode(*active_set, iter);
        // 列表是后续独立请求，不能与两个组号视为同一快照。
        client_list->send("");
      // 不完整的组号应答不能作为刷新成功的依据。
      } catch (const buffer::error &err) {
        r = -EBADMSG;
      }
    }
    // 读取或解码失败均不发起第一页。
    if (r < 0) {
      // 交由列表的错误分支通知上层并释放尚未使用的分页上下文。
      client_list->complete(r);
    }
  }
};


} // anonymous namespace

// 仅构造创建子操作，由外层决定何时提交。
void create(librados::ObjectWriteOperation *op,
            uint8_t order, uint8_t splay, int64_t pool_id) {
  bufferlist bl;
  // 按头部创建方法的解码顺序写入容量指数、组宽和池编号。
  encode(order, bl);
  encode(splay, bl);
  encode(pool_id, bl);

  // 绑定共享方法描述，将创建加入目标写操作。
  op->exec(method::create, bl);
}

// 同步创建日志头，返回对象操作的失败原因。
int create(librados::IoCtx &ioctx, const std::string &oid, uint8_t order,
           uint8_t splay, int64_t pool_id) {
  librados::ObjectWriteOperation op;
  // 复用组合请求的编码方式，避免两套布局协议。
  create(&op, order, splay, pool_id);

  // 在指定对象执行创建，重复创建等错误直接返回。
  int r = ioctx.operate(oid, &op);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 启动固定布局的异步读取。
void get_immutable_metadata(librados::IoCtx &ioctx, const std::string &oid,
                            uint8_t *order, uint8_t *splay_width,
                            int64_t *pool_id, Context *on_finish) {
  // 将输出地址和通知目标保存在请求上下文中。
  C_ImmutableMetadata *metadata = new C_ImmutableMetadata(ioctx, oid, order,
                                                          splay_width, pool_id,
                                                          on_finish);
  // 提交后交给默认完成流程收回该上下文。
  metadata->send();
}

// 编排边界读取和客户端分页两个异步阶段。
void get_mutable_metadata(librados::IoCtx &ioctx, const std::string &oid,
                          uint64_t *minimum_set, uint64_t *active_set,
                          std::set<cls::journal::Client> *clients,
                          Context *on_finish) {
  // 最终通知交给分页阶段，首阶段失败也经它传回。
  C_ClientList *client_list = new C_ClientList(ioctx, oid, clients, on_finish);
  // 让边界读取持有下一阶段入口，避免两次读取并发启动。
  C_MutableMetadata *metadata = new C_MutableMetadata(
    ioctx, oid, minimum_set, active_set, client_list);
  // 只启动第一阶段，成功解码后才发送第一页。
  metadata->send();
}

// 将裁剪后的最早保留组加入头对象写操作。
void set_minimum_set(librados::ObjectWriteOperation *op, uint64_t object_set) {
  bufferlist bl;
  // 线上传组号，服务端读取当前活动组来判断能否推进。
  encode(object_set, bl);
  op->exec(method::set_minimum_set, bl);
}

// 请求切换活动组，最终有效性由对象类核验。
void set_active_set(librados::ObjectWriteOperation *op, uint64_t object_set) {
  bufferlist bl;
  // 编码目标组号，提交时服务端会与现有边界比较。
  encode(object_set, bl);
  op->exec(method::set_active_set, bl);
}

// 同步查询一条客户端记录并区分执行失败与应答损坏。
int get_client(librados::IoCtx &ioctx, const std::string &oid,
               const std::string &id, cls::journal::Client *client) {
  librados::ObjectReadOperation op;
  // 先构造按标识查询的子操作。
  get_client_start(&op, id);

  bufferlist out_bl;
  // 读取失败直接保留服务端错误，跳过应答解析。
  int r = ioctx.operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  // 从返回缓冲开头还原注册记录，解码失败同样向上传播。
  r = get_client_finish(&iter, client);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 为同步查询和上层异步查询共用客户端标识编码。
void get_client_start(librados::ObjectReadOperation *op,
                      const std::string &id) {
  bufferlist bl;
  // 只发送原始标识，键前缀由对象类添加。
  encode(id, bl);
  op->exec(method::get_client, bl);
}

// 从当前游标消费一条带版本的客户端记录。
int get_client_finish(bufferlist::const_iterator *iter,
                      cls::journal::Client *client) {
  try {
    // 解码后迭代器指向下一个返回字段。
    decode(*client, *iter);
  // 读取成功但记录格式不可用时报告坏消息。
  } catch (const buffer::error &err) {
    return -EBADMSG;
  }
  return 0;
}

// 同步注册客户端并返回头对象操作状态。
int client_register(librados::IoCtx &ioctx, const std::string &oid,
                    const std::string &id, const bufferlist &data) {
  librados::ObjectWriteOperation op;
  // 复用注册请求构造器，起始进度由服务端选取。
  client_register(&op, id, data);
  // 目标标识已注册时把重复错误传给调用者。
  return ioctx.operate(oid, &op);
}

// 将注册请求加入外部写操作。
void client_register(librados::ObjectWriteOperation *op,
                     const std::string &id, const bufferlist &data) {
  bufferlist bl;
  // 依次传标识和私有数据，协议不携带初始提交位置。
  encode(id, bl);
  encode(data, bl);
  op->exec(method::client_register, bl);
}

// 同步替换指定客户端的私有数据。
int client_update_data(librados::IoCtx &ioctx, const std::string &oid,
                       const std::string &id, const bufferlist &data) {
  librados::ObjectWriteOperation op;
  // 组装更新请求，不把本地缓存的状态或位置发回服务端。
  client_update_data(&op, id, data);
  // 返回读改写结果，未注册也由服务端报告。
  return ioctx.operate(oid, &op);
}

// 构造只替换数据字段的对象类调用。
void client_update_data(librados::ObjectWriteOperation *op,
                        const std::string &id, const bufferlist &data) {
  bufferlist bl;
  // 标识后跟完整新数据，未传入的字段由服务端保留。
  encode(id, bl);
  encode(data, bl);
  op->exec(method::client_update_data, bl);
}

// 同步切换客户端是否参与后续进度计算。
int client_update_state(librados::IoCtx &ioctx, const std::string &oid,
                        const std::string &id, cls::journal::ClientState state) {
  librados::ObjectWriteOperation op;
  // 让同步与组合路径使用一致的状态字节编码。
  client_update_state(&op, id, state);
  // 等待状态修改返回，失败不会在此自动重试。
  return ioctx.operate(oid, &op);
}

// 在外部操作中安排更新已注册客户端的状态。
void client_update_state(librados::ObjectWriteOperation *op,
                         const std::string &id,
                         cls::journal::ClientState state) {
  bufferlist bl;
  // 先编码目标标识，以便服务端读取旧记录。
  encode(id, bl);
  // 枚举固定传一个字节，避免依赖本机枚举宽度。
  encode(static_cast<uint8_t>(state), bl);
  op->exec(method::client_update_state, bl);
}

// 同步注销并把服务端回收标签时的错误一并传回。
int client_unregister(librados::IoCtx &ioctx, const std::string &oid,
                       const std::string &id) {
  librados::ObjectWriteOperation op;
  // 通过同一构造器生成仅含标识的注销请求。
  client_unregister(&op, id);
  // 在日志头上执行删除，目标缺失也会返回错误。
  return ioctx.operate(oid, &op);
}

// 将注销加入外部写操作，标签回收由同一个方法触发。
void client_unregister(librados::ObjectWriteOperation *op,
		       const std::string &id) {

  bufferlist bl;
  // 传入原始标识，服务端据此排除待注销的提交位置。
  encode(id, bl);
  op->exec(method::client_unregister, bl);
}

// 为指定客户端构造一次完整位置提交。
void client_commit(librados::ObjectWriteOperation *op, const std::string &id,
                   const cls::journal::ObjectSetPosition &commit_position) {
  bufferlist bl;
  // 先传字符串标识，再传按提交新旧排列的位置列表。
  encode(id, bl);
  encode(commit_position, bl);
  // 只将请求加入写操作，提交与完成通知由上层安排。
  op->exec(method::client_commit, bl);
}

// 将多页异步查询包装成同步等待。
int client_list(librados::IoCtx &ioctx, const std::string &oid,
                std::set<cls::journal::Client> *clients) {
  C_SaferCond cond;
  // 用栈上的条件对象接收最后一次通知。
  client_list(ioctx, oid, clients, &cond);
  // 等到短页或首个错误才返回，等待期间条件对象一直有效。
  return cond.wait();
}

// 发起独立的客户端分页查询。
void client_list(librados::IoCtx &ioctx, const std::string &oid,
                 std::set<cls::journal::Client> *clients, Context *on_finish) {
  // 保留调用方的集合，逐页合并时不会先清空。
  C_ClientList *client_list = new C_ClientList(ioctx, oid, clients, on_finish);
  // 用空标识启动首轮，后续由每页回调推进。
  client_list->send("");
}

// 同步读取下一可用标签号，结果只代表查询时的计数器。
int get_next_tag_tid(librados::IoCtx &ioctx, const std::string &oid,
                     uint64_t *tag_tid) {
  librados::ObjectReadOperation op;
  // 将无参数查询加入读操作。
  get_next_tag_tid_start(&op);

  bufferlist out_bl;
  // 先确认头对象读取成功，失败时不解码序号。
  int r = ioctx.operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  // 只在完整解析一个序号后才报告成功。
  r = get_next_tag_tid_finish(&iter, tag_tid);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 组装不改变计数器的取号请求。
void get_next_tag_tid_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  // 空缓冲即可查询，目标日志由操作所用对象名确定。
  op->exec(method::get_next_tag_tid, bl);
}

// 解析取号结果，迭代器从本项应答开头开始。
int get_next_tag_tid_finish(bufferlist::const_iterator *iter,
                            uint64_t *tag_tid) {
  try {
    // 取出全局序号，后续创建仍可能遇到竞争。
    decode(*tag_tid, *iter);
  // 缓冲不足以还原序号时将错误交给取号流程。
  } catch (const buffer::error &err) {
    return -EBADMSG;
  }
  return 0;
}

// 同步按序号取回标签的实际类别和内容。
int get_tag(librados::IoCtx &ioctx, const std::string &oid,
            uint64_t tag_tid, cls::journal::Tag *tag) {
  librados::ObjectReadOperation op;
  // 构造与异步读回路径相同的标签查询。
  get_tag_start(&op, tag_tid);

  bufferlist out_bl;
  // 缺键等对象操作错误直接返回。
  int r = ioctx.operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  // 服务端查找成功仍需验证返回记录可解码。
  r = get_tag_finish(&iter, tag);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 构造单标签读取，无需客户端进度过滤。
void get_tag_start(librados::ObjectReadOperation *op,
                   uint64_t tag_tid) {
  bufferlist bl;
  // 以全局序号指定目标，类别不参与寻址。
  encode(tag_tid, bl);
  op->exec(method::get_tag, bl);
}

// 从读回应答恢复服务端保存的完整标签。
int get_tag_finish(bufferlist::const_iterator *iter, cls::journal::Tag *tag) {
  try {
    // 解码包含实际类别，适用于新类别分配后的读回。
    decode(*tag, *iter);
  // 记录损坏时返回坏消息，调用方不能采信部分字段。
  } catch (const buffer::error &err) {
    return -EBADMSG;
  }
  return 0;
}

// 同步尝试创建一次标签，取新序号重试由调用方决定。
int tag_create(librados::IoCtx &ioctx, const std::string &oid,
               uint64_t tag_tid, uint64_t tag_class,
               const bufferlist &data) {
  librados::ObjectWriteOperation op;
  // 使用调用方给出的候选序号构造写请求。
  tag_create(&op, tag_tid, tag_class, data);
  // 此处只返回创建状态，实际类别须另行读取。
  return ioctx.operate(oid, &op);
}

// 为外部写操作编码标签创建参数。
void tag_create(librados::ObjectWriteOperation *op, uint64_t tag_tid,
                uint64_t tag_class, const bufferlist &data) {
  bufferlist bl;
  // 候选序号用于服务端检查是否与当前计数器相符。
  encode(tag_tid, bl);
  // 类别既可以是已分配的编号，也可以是申请新类别的哨兵。
  encode(tag_class, bl);
  // 最后附上原样保存的业务数据。
  encode(data, bl);
  // 将创建绑定到头对象方法，实际提交由外层执行。
  op->exec(method::tag_create, bl);
}

// 同步汇总指定客户端可见的标签，按可选类别筛选。
int tag_list(librados::IoCtx &ioctx, const std::string &oid,
             const std::string &client_id, boost::optional<uint64_t> tag_class,
             std::set<cls::journal::Tag> *tags) {
  // 丢弃调用方原有结果，后续错误可能留下已合并的页。
  tags->clear();
  // 零表示从头读取，此循环内没有更新这个游标。
  uint64_t start_after_tag_tid = 0;
  // 每轮独立读取一页，返回满页时会再次使用原起点。
  while (true) {
    librados::ObjectReadOperation op;
    // 每次都携带客户端标识，供服务端计算各类别起点。
    tag_list_start(&op, start_after_tag_tid, JOURNAL_MAX_RETURN, client_id,
                   tag_class);

    bufferlist out_bl;
    // 当前页请求失败立即返回，保留此前页的内容。
    int r = ioctx.operate(oid, &op, &out_bl);
    if (r < 0) {
      return r;
    }

    auto iter = out_bl.cbegin();
    std::set<cls::journal::Tag> decode_tags;
    // 先解码到局部集合，失败时不合并当前页。
    r = tag_list_finish(&iter, &decode_tags);
    if (r < 0) {
      return r;
    }

    // 集合去重只影响累计结果，不能推动下一次请求的游标。
    tags->insert(decode_tags.begin(), decode_tags.end());
    // 退出依据是本页大小，稳定返回满页时可能重复请求同一页。
    if (decode_tags.size() < JOURNAL_MAX_RETURN) {
      break;
    }
  }
  return 0;
}

// 构造单页标签查询，续读起点由调用方维护。
void tag_list_start(librados::ObjectReadOperation *op,
                    uint64_t start_after_tag_tid, uint64_t max_return,
                    const std::string &client_id,
                    boost::optional<uint64_t> tag_class) {
  bufferlist bl;
  // 零游标可读到零号标签，其他值表示排除此序号及以前的记录。
  encode(start_after_tag_tid, bl);
  // 页长限制的是筛选后的标签条数。
  encode(max_return, bl);
  // 服务端用客户端标识查找回放所需的提交历史。
  encode(client_id, bl);
  // 可选值编码能区分不过滤和只取类别零。
  encode(tag_class, bl);
  // 此调用只加入一个子操作，跨页调度留在上层。
  op->exec(method::tag_list, bl);
}

// 解析单页结果，调用方可用末项序号继续查询。
int tag_list_finish(bufferlist::const_iterator *iter,
                    std::set<cls::journal::Tag> *tags) {
  try {
    // 返回的集合依标签序号排序，不带额外续页标志。
    decode(*tags, *iter);
  // 应答不完整时将解析失败交回分页调用方。
  } catch (const buffer::error &err) {
    return -EBADMSG;
  }
  return 0;
}

// 在兼容路径的普通追加之前插入对象大小检查。
void guard_append(librados::ObjectWriteOperation *op, uint64_t soft_max_size) {
  bufferlist bl;
  // 只发送字节阈值，载荷由同一操作的后续追加携带。
  encode(soft_max_size, bl);
  op->exec(method::guard_append, bl);
}

// 构造同时检查旧长度并追加数据的对象类请求。
void append(librados::ObjectWriteOperation *op, uint64_t soft_max_size,
            bufferlist &data) {
  bufferlist bl;
  // 先写软上限，后写整批条目，服务端不按剩余空间拆分。
  encode(soft_max_size, bl);
  encode(data, bl);

  // 将检查与写入交给同一方法，执行结果由外层异步请求接收。
  op->exec(method::append, bl);
}

} // namespace client
} // namespace journal
} // namespace cls
