// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2004-2012 Sage Weil <sage@newdream.net>
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <limits.h>

#include "common/config.h"
#include "common/errno.h"
#include "common/ceph_argparse.h"
#include "common/ceph_json.h"
#include "common/common_init.h"
#include "common/TracepointProvider.h"
#include "common/hobject.h"
#include "common/async/waiter.h"
#include "include/rados/librados.h"
#include "include/rados/librados.hpp"
#include "include/types.h"
#include <include/stringify.h>

#include "librados/AioCompletionImpl.h"
#include "librados/IoCtxImpl.h"
#include "librados/ObjectOperationImpl.h"
#include "librados/PoolAsyncCompletionImpl.h"
#include "librados/RadosClient.h"
#include "librados/RadosXattrIter.h"
#include "librados/ListObjectImpl.h"
#include "librados/librados_util.h"
#include "cls/lock/cls_lock_client.h"

#include <string>
#include <map>
#include <set>
#include <vector>
#include <list>
#include <stdexcept>
#include <system_error>

#ifdef WITH_LTTNG
#define TRACEPOINT_DEFINE
#define TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#include "tracing/librados.h"
#undef TRACEPOINT_PROBE_DYNAMIC_LINKAGE
#undef TRACEPOINT_DEFINE
#else
#define tracepoint(...)
#endif

using std::list;
using std::map;
using std::pair;
using std::set;
using std::string;
using std::stringstream;
using std::vector;

#define dout_subsys ceph_subsys_rados
#undef dout_prefix
#define dout_prefix *_dout << "librados: "

static TracepointProvider::Traits tracepoint_traits("librados_tp.so", "rados_tracing");

/*
 * Structure of this file
 *
 * RadosClient and the related classes are the internal implementation of librados.
 * Above that layer sits the C API, found in include/rados/librados.h, and
 * the C++ API, found in include/rados/librados.hpp
 *
 * The C++ API sometimes implements things in terms of the C API.
 * Both the C++ and C API rely on RadosClient.
 *
 * Visually:
 * +--------------------------------------+
 * |             C++ API                  |
 * +--------------------+                 |
 * |       C API        |                 |
 * +--------------------+-----------------+
 * |          RadosClient                 |
 * +--------------------------------------+
 */

// 统计已组装的子操作，调用 operate 前它们仍只存在于本地。
size_t librados::ObjectOperation::size()
{
  ::ObjectOperation *o = &impl->o;
  // 这里先取了 impl 的成员地址，后面的零值分支不能保护空 impl。
  if (o)
    return o->size();
  else
    return 0;
}

//deprcated
// 兼容旧枚举接口，统一交给整数版本转换标志。
void librados::ObjectOperation::set_op_flags(ObjectOperationFlags flags)
{
  set_op_flags2((int)flags);
}

// 给最后追加的子操作设置标志，调用顺序决定作用对象。
void librados::ObjectOperation::set_op_flags2(int flags)
{
  // 编排子操作要求实现仍有效，移动后不能继续沿用原指针。
  ceph_assert(impl);
  // 底层要求列表非空，重复设置会覆盖最后一项的原标志。
  // 把公开标志映射到 OSD 子操作位，区别于提交整笔请求时的 flags。
  impl->o.set_last_op_flags(get_op_flags(flags));
}

// 在对象字节偏移 off 处比较整段输入，可用作后续写入的前置条件。
void librados::ObjectOperation::cmpext(uint64_t off,
                                       const bufferlist &cmp_bl,
                                       int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 复制缓冲链描述，让底层组装请求时能使用可变列表。
  bufferlist c = cmp_bl;
  // 例如稀疏化先比较待截尾区间是否仍全零，比较失败就重新读取，避免误删并发写入。
  // 登记可选结果地址，若不匹配则以 -MAX_ERRNO 减去段内首个差异偏移表示。
  o->cmpext(off, c, prval);
}

// 按字符串模式比较指定扩展属性，比较关系由 op 决定。
void librados::ObjectOperation::cmpxattr(const char *name, uint8_t op, const bufferlist& v)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将属性名、比较模式和值放进同一条条件操作。
  o->cmpxattr(name, op, CEPH_OSD_CMPXATTR_MODE_STRING, v);
}

// 按无符号整数大小比较属性，避免按字节串排序。
void librados::ObjectOperation::cmpxattr(const char *name, uint8_t op, uint64_t v)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  bufferlist bl;
  // 先把整数编码为 OSD 约定的二进制表示。
  encode(v, bl);
  // 显式指定 U64 模式让对端按数值解释比较值。
  o->cmpxattr(name, op, CEPH_OSD_CMPXATTR_MODE_U64, bl);
}

// 让 OSD 在执行到此处时校验对象版本。
void librados::ObjectOperation::assert_version(uint64_t ver)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将预期版本随请求发送，避免在客户端先查询再修改的竞争窗口。
  o->assert_version(ver);
}

// 只要求对象存在，不需要取回大小和时间。
void librados::ObjectOperation::assert_exists()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 用无输出的 stat 让对象不存在的错误传给复合操作。
  o->stat(nullptr, nullptr, nullptr);
}

// 追加对象类方法调用，调用方不单独接收这一步的输出。
void librados::ObjectOperation::exec_impl(const char *cls, const char *method,
				          bufferlist& inbl)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 编入类名、方法名和参数，实际执行留到提交之后。
  o->call(cls, method, inbl);
}

// 为对象类子操作分别登记输出缓冲和返回码。
void librados::ObjectOperation::exec_impl(const char *cls, const char *method, bufferlist& inbl, bufferlist *outbl, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 空 Context 表示无需额外处理函数，输出地址须保留至回填结束。
  o->call(cls, method, inbl, outbl, NULL, prval);
}

// 将单个类方法的结果交给 C++ 回调，整笔请求另有完成通知。
class ObjectOpCompletionCtx : public Context {
  // 保存调用方交出的处理对象，正常回调结束后由 finish 删除。
  librados::ObjectOperationCompletion *completion;
  // 让结果缓冲随上下文存活，跨过组装请求的栈帧。
  bufferlist bl;
public:
  // 构造时只保存处理对象，尚未执行类方法。
  explicit ObjectOpCompletionCtx(librados::ObjectOperationCompletion *c) : completion(c) {}
  // Objecter 分发到这一项的回包时传入子操作返回码。
  void finish(int r) override {
    // 处理函数在此期间可以同时读取返回码和已填好的输出链。
    completion->handle_completion(r, bl);
    // 回调返回即释放处理对象，调用方不能再复用该指针。
    delete completion;
  }

  // 向请求构造器提供内部缓冲的稳定地址。
  bufferlist *outbl() {
    return &bl;
  }
};

// 选用回调消费类方法输出，调用方无需另备结果地址。
void librados::ObjectOperation::exec_impl(const char *cls, const char *method,
    bufferlist& inbl, librados::ObjectOperationCompletion *completion)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;

  // 为本次调用单独保存输出和处理对象。
  ObjectOpCompletionCtx *ctx = new ObjectOpCompletionCtx(completion);

  // 底层用独占指针托管 ctx，分发该项应答时才移交给 Context::complete。
  // 将缓冲和上下文登记在同一下标，回包先填缓冲再调用处理函数。
  o->call(cls, method, inbl, ctx->outbl(), ctx, NULL);
}

// 查询对象字节数和秒级修改时间。
void librados::ObjectReadOperation::stat(uint64_t *psize, time_t *pmtime, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 把元数据输出与该项返回码绑定，组装阶段不会写入查询结果。
  o->stat(psize, pmtime, prval);
}

// 需要亚秒精度时使用 timespec 接收修改时间。
void librados::ObjectReadOperation::stat2(uint64_t *psize, struct timespec *pts, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 由时间指针类型选择保留纳秒部分的解码路径。
  o->stat(psize, pts, prval);
}

// 描述从 off 开始、最多 len 字节的读取。
void librados::ObjectReadOperation::read(size_t off, uint64_t len, bufferlist *pbl, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 让回包直接写到 pbl，另用 prval 接收本项状态。
  o->read(off, len, pbl, prval, NULL);
}

// 稀疏读取把有数据的区间和对应的连续载荷分开返回。
void librados::ObjectReadOperation::sparse_read(uint64_t off, uint64_t len,
						std::map<uint64_t,uint64_t> *m,
						bufferlist *data_bl, int *prval,
						uint64_t truncate_size,
						uint32_t truncate_seq)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // m 记录各数据段的对象字节偏移与长度，data_bl 按段拼接，不为空洞补零。
  // 随字节范围带上截断大小和序号，回包按偏移到长度的映射、数据链依次解码。
  // 若状态非负却缺少编码结果或解码失败，处理器可将本项 prval 改为 -EIO。
  o->sparse_read(off, len, m, data_bl, prval, truncate_size, truncate_seq);
}

// 请求对对象的一段数据按块计算校验值。
void librados::ObjectReadOperation::checksum(rados_checksum_type_t type,
					     const bufferlist &init_value_bl,
					     uint64_t off, size_t len,
					     size_t chunk_size, bufferlist *pbl,
					     int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 转换算法编号并传入种子，chunk_size 按字节划分校验范围。
  o->checksum(get_checksum_op_type(type), init_value_bl, off, len, chunk_size,
	      pbl, prval, nullptr);
}

// 只取指定名称的扩展属性。
void librados::ObjectReadOperation::getxattr(const char *name, bufferlist *pbl, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将属性原始值和查询状态分别交给缓冲链与返回码指针。
  o->getxattr(name, pbl, prval);
}

// 从排他的起始键之后读取匹配前缀的一页键值。
void librados::ObjectReadOperation::omap_get_vals(
  const std::string &start_after,
  const std::string &filter_prefix,
  uint64_t max_return,
  std::map<std::string, bufferlist> *out_vals,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 旧接口不接收续页标志，数量上限以键值对计。
  o->omap_get_vals(start_after, filter_prefix, max_return, out_vals, nullptr,
		   prval);
}

// 在按前缀取值时同时取得服务端的续页判断。
void librados::ObjectReadOperation::omap_get_vals2(
  const std::string &start_after,
  const std::string &filter_prefix,
  uint64_t max_return,
  std::map<std::string, bufferlist> *out_vals,
  bool *pmore,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将 pmore 与本页结果一起登记，短页也可能仍有后续键。
  o->omap_get_vals(start_after, filter_prefix, max_return, out_vals, pmore,
		   prval);
}

// 无前缀限制地读取起始键之后的一页。
void librados::ObjectReadOperation::omap_get_vals(
  const std::string &start_after,
  uint64_t max_return,
  std::map<std::string, bufferlist> *out_vals,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 空前缀匹配所有键，空指针舍弃续页信息。
  o->omap_get_vals(start_after, "", max_return, out_vals, nullptr, prval);
}

// 读取所有前缀的键值并保留继续扫描的依据。
void librados::ObjectReadOperation::omap_get_vals2(
  const std::string &start_after,
  uint64_t max_return,
  std::map<std::string, bufferlist> *out_vals,
  bool *pmore,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 即使没有前缀限制，也由服务端回填是否还有下一页。
  o->omap_get_vals(start_after, "", max_return, out_vals, pmore, prval);
}

// 只列键名，避免传回每个键对应的值。
void librados::ObjectReadOperation::omap_get_keys(
  const std::string &start_after,
  uint64_t max_return,
  std::set<std::string> *out_keys,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 限制本页键数，旧接口不暴露是否有更多键。
  o->omap_get_keys(start_after, max_return, out_keys, nullptr, prval);
}

// 为键名分页扫描提供显式续页标记。
void librados::ObjectReadOperation::omap_get_keys2(
  const std::string &start_after,
  uint64_t max_return,
  std::set<std::string> *out_keys,
  bool *pmore,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 用集合接收有序键名，以便下一次从末键之后继续。
  o->omap_get_keys(start_after, max_return, out_keys, pmore, prval);
}

// 单独读取 OMAP 头部，不遍历键空间。
void librados::ObjectReadOperation::omap_get_header(bufferlist *bl, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将头部二进制内容写入指定缓冲链。
  o->omap_get_header(bl, prval);
}

// 按已知键集合查询，省去按范围逐页筛选。
void librados::ObjectReadOperation::omap_get_vals_by_keys(
  const std::set<std::string> &keys,
  std::map<std::string, bufferlist> *map,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 请求包含指定键，返回映射只承载查到的键值。
  o->omap_get_vals_by_keys(keys, map, prval);
}

// 将各键的预期值与比较关系作为复合操作的条件。
void librados::ObjectOperation::omap_cmp(
  const std::map<std::string, pair<bufferlist, int> > &assertions,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 由 OSD 检查断言，结果通过本项 prval 暴露。
  o->omap_cmp(assertions, prval);
}

// 查询此对象已登记的观察者。
void librados::ObjectReadOperation::list_watchers(
  list<obj_watch_t> *out_watchers,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 由回包解码器填充观察者列表和本项状态。
  o->list_watchers(out_watchers, prval);
}

// 请求列出对象的快照克隆关系。
void librados::ObjectReadOperation::list_snaps(
  snap_set_t *out_snaps,
  int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将解码后的快照集合交给调用方提供的存储。
  o->list_snaps(out_snaps, prval);
}

// 查询缓存对象是否带有尚未回写的修改。
void librados::ObjectReadOperation::is_dirty(bool *is_dirty, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 脏标志和查询错误分别输出，不能把查询失败当成干净。
  o->is_dirty(is_dirty, prval);
}

// 旧版取值接口内部连续翻页，直到用完条目额度或服务端报告结束。
int librados::IoCtx::omap_get_vals(const std::string& oid,
                                   const std::string& orig_start_after,
                                   const std::string& filter_prefix,
                                   uint64_t max_return,
                                   std::map<std::string, bufferlist> *out_vals)
{
  // 首个有效页面替换原输出，后续页面只追加。
  bool first = true;
  // 从调用方的排他边界起步，保留原参数不变。
  string start_after = orig_start_after;
  bool more = true;
  // 零额度不会发请求，也不会清空已有输出。
  while (max_return > 0 && more) {
    std::map<std::string,bufferlist> out;
    ObjectReadOperation op;
    // 每轮只申请剩余额度，沿用相同前缀并接收下一页标志。
    op.omap_get_vals2(start_after, filter_prefix, max_return, &out, &more,
		      nullptr);
    bufferlist bl;
    // 同步等待本页回包，栈上的输出和标志在此期间有效。
    int ret = operate(oid, &op, &bl);
    // 后续页失败直接返回，已经合入的页面仍留在输出中。
    if (ret < 0) {
      return ret;
    }
    // 只有需要继续时才依赖本页的末键。
    if (more) {
      // 声称还有数据却不给键时无法推进游标，报错避免重复请求。
      if (out.empty()) {
	return -EINVAL;  // wth
      }
      // 取有序映射最大键作为下次排他下界。
      start_after = out.rbegin()->first;
    }
    // 按本页实收数扣减额度，防止无符号减法下溢。
    if (out.size() <= max_return) {
      max_return -= out.size();
    } else {
      // 超出额度时停止翻页，本页仍整体合入。
      max_return = 0;
    }
    // 首次交换可以覆盖调用方原有内容，无需逐项复制。
    if (first) {
      out_vals->swap(out);
      first = false;
    } else {
      // 后续页保留先前结果，重复键保持已有值。
      out_vals->insert(out.begin(), out.end());
      out.clear();
    }
  }
  return 0;
}

// 单页版本把是否继续以及起始键的选择留给调用方。
int librados::IoCtx::omap_get_vals2(
  const std::string& oid,
  const std::string& start_after,
  const std::string& filter_prefix,
  uint64_t max_return,
  std::map<std::string, bufferlist> *out_vals,
  bool *pmore)
{
  ObjectReadOperation op;
  int r;
  // 同时登记本项状态和续页标志。
  op.omap_get_vals2(start_after, filter_prefix, max_return, out_vals, pmore, &r);
  bufferlist bl;
  // 先等待整笔读操作结束，失败时不依赖局部变量 r。
  int ret = operate(oid, &op, &bl);
  if (ret < 0)
    return ret;
  // 整体成功后仍须返回这一项的解码结果。
  return r;
}

// 一次取得全部扩展属性名及其二进制值。
void librados::ObjectReadOperation::getxattrs(map<string, bufferlist> *pattrs, int *prval)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 登记结果映射，回包到达后再填充各项。
  o->getxattrs(pattrs, prval);
}

// 为整笔写操作指定秒级修改时间。
void librados::ObjectWriteOperation::mtime(time_t *pt)
{
  ceph_assert(impl);
  // 空指针保留已有设置，非空才复制时间值。
  if (pt) {
    impl->rt = ceph::real_clock::from_time_t(*pt);
    // 保存内部副本的地址，提交时无需再访问调用方的时间变量。
    impl->prt = &impl->rt;
  }
}

// 以纳秒精度指定这笔写的修改时间。
void librados::ObjectWriteOperation::mtime2(struct timespec *pts)
{
  ceph_assert(impl);
  // 仅在提供时间时转换，避免把未指定误当成纪元零点。
  if (pts) {
    impl->rt = ceph::real_clock::from_timespec(*pts);
    // 让同步和异步提交共用实现中保存的时间。
    impl->prt = &impl->rt;
  }
}

// 追加创建操作，可要求目标事先不存在。
void librados::ObjectWriteOperation::create(bool exclusive)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 独占创建遇到同名对象会由服务端返回已存在错误。
  o->create(exclusive);
}

// 兼容带类别的旧签名，类别不参与创建。
void librados::ObjectWriteOperation::create(bool exclusive,
					    const std::string& category) // unused
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 与无类别版本一样只传递独占要求。
  o->create(exclusive);
}

// 将缓冲链全部内容写到给定字节偏移。
void librados::ObjectWriteOperation::write(uint64_t off, const bufferlist& bl)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 保留调用方的只读链，给请求构造器一份可变链。
  bufferlist c = bl;
  // 只追加范围写，尚未选择目标对象或发出请求。
  o->write(off, c);
}

// 以输入内容替换整个对象，旧尾部不会保留。
void librados::ObjectWriteOperation::write_full(const bufferlist& bl)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 用局部链承接只读输入，长度决定替换后的大小。
  bufferlist c = bl;
  // 选择整对象写语义，区别于从零偏移覆盖一段。
  o->write_full(c);
}

// 用较短的模式反复填充指定写入范围。
void librados::ObjectWriteOperation::writesame(uint64_t off, uint64_t write_len,
					       const bufferlist& bl)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 模式链只需携带一个重复单元。
  bufferlist c = bl;
  // write_len 是总写入字节数，与模式本身长度分开传递。
  o->writesame(off, write_len, c);
}

// 请求在执行时的对象末尾追加数据。
void librados::ObjectWriteOperation::append(const bufferlist& bl)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 复制输入链描述供追加操作持有数据。
  bufferlist c = bl;
  // 由对象端确定末尾，客户端无需先查长度。
  o->append(c);
}

// 将删除目标对象加入操作序列。
void librados::ObjectWriteOperation::remove()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 此处不单独提交删除，仍与相邻子操作一起执行。
  o->remove();
}

// 调整对象逻辑长度，off 表示新的字节数。
void librados::ObjectWriteOperation::truncate(uint64_t off)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 只传截断位置，无需发送数据载荷。
  o->truncate(off);
}

// 将指定字节区间置零。
void librados::ObjectWriteOperation::zero(uint64_t off, uint64_t len)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 编入起点与长度，无需客户端构造等长零缓冲。
  o->zero(off, len);
}

// 按名称删除一个扩展属性。
void librados::ObjectWriteOperation::rmxattr(const char *name)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 只移除该属性，不删除对象数据。
  o->rmxattr(name);
}

// 将二进制值写入指定扩展属性。
void librados::ObjectWriteOperation::setxattr(const char *name, const bufferlist& v)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 传递完整链以保留值中可能出现的零字节。
  o->setxattr(name, v);
}

// 接受临时属性值的重载，仍保留参数的 const 限定。
void librados::ObjectWriteOperation::setxattr(const char *name,
					      const buffer::list&& v)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 转发为右值，实际是否复制由底层重载决定。
  o->setxattr(name, std::move(v));
}

// 批量写入 OMAP 键值。
void librados::ObjectWriteOperation::omap_set(
  const map<string, bufferlist> &map)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 把映射作为一次更新发送，未列出的键不在更新范围内。
  o->omap_set(map);
}

// 单独替换 OMAP 头部。
void librados::ObjectWriteOperation::omap_set_header(const bufferlist &bl)
{
  ceph_assert(impl);
  // 准备可变头部链供操作编码使用。
  bufferlist c = bl;
  ::ObjectOperation *o = &impl->o;
  // 头部与普通键值使用不同的操作码。
  o->omap_set_header(c);
}

// 追加清空对象 OMAP 的请求。
void librados::ObjectWriteOperation::omap_clear()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 无需先列出全部键再逐个删除。
  o->omap_clear();
}

// 批量删除明确指定的 OMAP 键。
void librados::ObjectWriteOperation::omap_rm_keys(
  const std::set<std::string> &to_rm)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 只编码待删键集合，不需要原值。
  o->omap_rm_keys(to_rm);
}

// 按键序删除一段连续范围。
void librados::ObjectWriteOperation::omap_rm_range(
  const std::string &start,
  const std::string &end)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 使用包含 start、排除 end 的边界描述删除范围。
  o->omap_rm_range(start, end);
}

// 由目标端根据源对象位置和版本执行复制。
void librados::ObjectWriteOperation::copy_from(const std::string& src,
					       const IoCtx& src_ioctx,
					       uint64_t src_version,
					       uint32_t src_fadvise_flags)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 源读快照和定位信息取自源上下文，目标由稍后的提交指定。
  o->copy_from(object_t(src), src_ioctx.io_ctx_impl->snap_seq,
	       src_ioctx.io_ctx_impl->oloc, src_version, 0, src_fadvise_flags);
}

// 在复制对象时额外传递截断次序与大小。
void librados::ObjectWriteOperation::copy_from2(const std::string& src,
					        const IoCtx& src_ioctx,
					        uint64_t src_version,
						uint32_t truncate_seq,
						uint64_t truncate_size,
					        uint32_t src_fadvise_flags)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将源版本、截断序号和字节大小分别编码，保留源端访问提示。
  o->copy_from2(object_t(src), src_ioctx.io_ctx_impl->snap_seq,
	        src_ioctx.io_ctx_impl->oloc, src_version, 0,
	        truncate_seq, truncate_size, src_fadvise_flags);
}

// 请求清除对象的脏标记。
void librados::ObjectWriteOperation::undirty()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 只追加标记变更，这一步不负责回写数据。
  o->undirty();
}

// 要求缓存层将对象修改刷回后端。
void librados::ObjectReadOperation::cache_flush()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 追加缓存回写子操作，完成状态随整笔请求返回。
  o->cache_flush();
}

// 尝试回写缓存对象，允许忙时失败。
void librados::ObjectReadOperation::cache_try_flush()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 选择尝试回写的操作码，由调用者处理失败。
  o->cache_try_flush();
}

// 申请从缓存层驱逐对象。
void librados::ObjectReadOperation::cache_evict()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 驱逐与回写是独立操作，调用方需检查驱逐结果。
  o->cache_evict();
}

// 为分层存储对象追加刷写请求。
void librados::ObjectReadOperation::tier_flush()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 使用分层刷写指令，由 OSD 处理实际数据迁移。
  o->tier_flush();
}

// 请求分层存储驱逐本地数据。
void librados::ObjectReadOperation::tier_evict()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 通过分层驱逐操作码区分普通缓存驱逐。
  o->tier_evict();
}

// 将对象重定向到另一对象。
void librados::ObjectWriteOperation::set_redirect(const std::string& tgt_obj, 
						  const IoCtx& tgt_ioctx,
						  uint64_t tgt_version,
						  int flag)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 从目标上下文取得快照和定位信息，并传递目标版本约束。
  o->set_redirect(object_t(tgt_obj), tgt_ioctx.io_ctx_impl->snap_seq,
			  tgt_ioctx.io_ctx_impl->oloc, tgt_version, flag);
}

// 将源对象的一段字节范围映射到目标块。
void librados::ObjectReadOperation::set_chunk(uint64_t src_offset,
					       uint64_t src_length,
					       const IoCtx& tgt_ioctx,
					       string tgt_oid,
					       uint64_t tgt_offset,
					       int flag)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 源起点和长度确定覆盖区间，目标定位符、对象名和偏移确定数据来源。
  o->set_chunk(src_offset, src_length,
	       tgt_ioctx.io_ctx_impl->oloc, object_t(tgt_oid), tgt_offset, flag);
}

// 请求将分层对象提升到当前层。
void librados::ObjectWriteOperation::tier_promote()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 把提升动作加入写操作序列。
  o->tier_promote();
}

// 请求解除对象的清单映射。
void librados::ObjectWriteOperation::unset_manifest()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 只编入解除指令，是否成功由服务端应答决定。
  o->unset_manifest();
}

// 提交给旧式 TMAP 的是更新命令序列。
void librados::ObjectWriteOperation::tmap_update(const bufferlist& cmdbl)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 保留原命令链，使用局部链构造子操作。
  bufferlist c = cmdbl;
  // 将命令交给对象端解释，无需先读出整张表。
  o->tmap_update(c);
}

// 按自管理快照编号恢复对象。
void librados::ObjectWriteOperation::selfmanaged_snap_rollback(snap_t snapid)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 把编号写入回滚子操作，不修改上下文的读快照选择。
  o->rollback(snapid);
}

// You must specify the snapid not the name normally used with pool snapshots
// 池快照回滚在这一层同样要求已解析的快照编号。
void librados::ObjectWriteOperation::snap_rollback(snap_t snapid)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 两类快照共用对象回滚指令。
  o->rollback(snapid);
}

// 提供预计对象大小与单次写入大小，单位均为字节。
void librados::ObjectWriteOperation::set_alloc_hint(
                                            uint64_t expected_object_size,
                                            uint64_t expected_write_size)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 旧接口把额外分配提示位设为零。
  o->set_alloc_hint(expected_object_size, expected_write_size, 0);
}
// 允许同时描述预期大小和访问模式。
void librados::ObjectWriteOperation::set_alloc_hint2(
                                            uint64_t expected_object_size,
                                            uint64_t expected_write_size,
					    uint32_t flags)
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 将提示位原样交给分配策略，大小提示本身不会改变对象长度。
  o->set_alloc_hint(expected_object_size, expected_write_size, flags);
}

// 请求固定缓存对象以限制驱逐。
void librados::ObjectWriteOperation::cache_pin()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 固定动作随本次写操作一并提交。
  o->cache_pin();
}

// 解除先前设置的缓存固定状态。
void librados::ObjectWriteOperation::cache_unpin()
{
  ceph_assert(impl);
  ::ObjectOperation *o = &impl->o;
  // 允许后续驱逐，不在这里立即移除缓存内容。
  o->cache_unpin();
}

// 为旧式通知处理对象提供虚析构入口。
librados::WatchCtx::
~WatchCtx()
{
}

// 新版观察者也通过基类析构，注销观察另由 unwatch 完成。
librados::WatchCtx2::
~WatchCtx2()
{
}

///////////////////////////// NObjectIteratorImpl /////////////////////////////
// 接管一次对象枚举的上下文，末尾哨兵允许传入空指针。
librados::NObjectIteratorImpl::NObjectIteratorImpl(ObjListCtx *ctx_)
  : ctx(ctx_)
{
}

// 迭代器销毁时释放自己持有的枚举状态。
librados::NObjectIteratorImpl::~NObjectIteratorImpl()
{
  ctx.reset();
}

// 复制构造复用赋值路径，保留当前位置和当前对象。
librados::NObjectIteratorImpl::NObjectIteratorImpl(const NObjectIteratorImpl &rhs)
{
  *this = rhs;
}

// 为副本建立可独立推进的枚举状态。
librados::NObjectIteratorImpl& librados::NObjectIteratorImpl::operator=(const librados::NObjectIteratorImpl &rhs)
{
  // 自赋值无需重建上下文。
  if (&rhs == this)
    return *this;
  // 源为末尾哨兵时丢弃原来的扫描位置。
  if (rhs.ctx.get() == NULL) {
    ctx.reset();
    return *this;
  }
  // 复制底层分页游标，避免任一副本推进另一方。
  Objecter::NListContext *list_ctx = new Objecter::NListContext(*rhs.ctx->nlc);
  // 新上下文沿用源 I/O 环境，接管复制出的列表状态。
  ctx.reset(new ObjListCtx(rhs.ctx->ctx, list_ctx));
  // 同步复制已取出的对象，让副本可以立即解引用。
  cur_obj = rhs.cur_obj;
  return *this;
}

// 判断是否到末尾时兼容空哨兵和已耗尽的真实上下文。
bool librados::NObjectIteratorImpl::operator==(const librados::NObjectIteratorImpl& rhs) const {

  // 左侧是哨兵时，右侧也为空或已耗尽都算相等。
  if (ctx.get() == NULL) {
    if (rhs.ctx.get() == NULL)
      return true;
    return rhs.ctx->nlc->at_end();
  }
  // 交换左右后同样要查询非空一侧的结束标记。
  if (rhs.ctx.get() == NULL) {
    // Redundant but same as ObjectIterator version
    if (ctx.get() == NULL)
      return true;
    return ctx->nlc->at_end();
  }
  // 两边都持有上下文时比较身份，位置相同的独立副本也可不等。
  return ctx.get() == rhs.ctx.get();
}

// 复用相等判断以保持末尾语义一致。
bool librados::NObjectIteratorImpl::operator!=(const librados::NObjectIteratorImpl& rhs) const {
  return !(*this == rhs);
}

// 返回当前缓存对象的引用，推进时会改写其内容。
const librados::ListObject& librados::NObjectIteratorImpl::operator*() const {
  return cur_obj;
}

// 箭头访问借用迭代器内部对象的地址。
const librados::ListObject* librados::NObjectIteratorImpl::operator->() const {
  return &cur_obj;
}

// 前置递增先读取下一项，再返回当前迭代器。
librados::NObjectIteratorImpl& librados::NObjectIteratorImpl::operator++()
{
  get_next();
  return *this;
}

// 后置递增需要保存推进前的独立副本。
librados::NObjectIteratorImpl librados::NObjectIteratorImpl::operator++(int)
{
  librados::NObjectIteratorImpl ret(*this);
  // 只推进原迭代器，返回值仍指向旧项。
  get_next();
  return ret;
}

// 从给定哈希位置重新定位扫描。
uint32_t librados::NObjectIteratorImpl::seek(uint32_t pos)
{
  // 保留底层实际定位的位置供调用方核对。
  uint32_t r = rados_nobjects_list_seek(ctx.get(), pos);
  // 定位后立即装入该位置起的首项。
  get_next();
  return r;
}

// 用对象游标恢复比单个哈希值更具体的位置。
uint32_t librados::NObjectIteratorImpl::seek(const ObjectCursor& cursor)
{
  // 借用游标内部句柄交给 C 枚举接口。
  uint32_t r = rados_nobjects_list_seek_cursor(ctx.get(), (rados_object_list_cursor)cursor.c_cursor);
  // 刷新当前对象，避免解引用继续看到旧值。
  get_next();
  return r;
}

// 将底层枚举位置导出为可独立保存的游标。
librados::ObjectCursor librados::NObjectIteratorImpl::get_cursor()
{
  librados::ObjListCtx *lh = (librados::ObjListCtx *)ctx.get();
  librados::ObjectCursor oc;
  // 把底层返回的游标交给 C++ 对象管理。
  oc.set(lh->ctx->nlist_get_cursor(lh->nlc));
  return oc;
}

// 在读取页面前将过滤条件写入列表状态。
void librados::NObjectIteratorImpl::set_filter(const bufferlist &bl)
{
  // 末尾哨兵没有可设置的过滤上下文。
  ceph_assert(ctx);
  ctx->nlc->filter = bl;
}

// 取出一条枚举结果并复制到迭代器自有存储。
void librados::NObjectIteratorImpl::get_next()
{
  // C 接口同时返回字段地址和字节数，字段未必以零结尾。
  const char *entry, *key, *nspace;
  size_t entry_size, key_size, nspace_size;
  // 已耗尽时不再向后端请求新页。
  if (ctx->nlc->at_end())
    return;
  // 一次获取对象名、定位键和命名空间及各自长度。
  int ret = rados_nobjects_list_next2(ctx.get(), &entry, &key, &nspace,
                                      &entry_size, &key_size, &nspace_size);
  // 枚举接口用 -ENOENT 表示池已遍历完，后续与末尾哨兵比较即可。
  if (ret == -ENOENT) {
    ctx->nlc->at_end_of_pool = true;
    return;
  }
  // 其余错误转成正的系统错误号抛出，避免把失败当成扫描结束。
  else if (ret) {
    throw std::system_error(-ret, std::system_category(),
                            "rados_nobjects_list_next2");
  }

  // 首次获得对象时分配存储，后续迭代复用。
  if (cur_obj.impl == NULL)
    cur_obj.impl = new ListObjectImpl();
  // 按返回长度复制，避免下一次枚举使借用的地址失效。
  cur_obj.impl->nspace = string{nspace, nspace_size};
  cur_obj.impl->oid = string{entry, entry_size};
  // 未提供定位键时清空上一对象留下的键。
  cur_obj.impl->locator = key ? string(key, key_size) : string();
}

// 导出当前扫描所在的 PG 哈希位置。
uint32_t librados::NObjectIteratorImpl::get_pg_hash_position() const
{
  return ctx->nlc->get_pg_hash_position();
}

///////////////////////////// NObjectIterator /////////////////////////////
// 为公开迭代器创建持有列表上下文的实现。
librados::NObjectIterator::NObjectIterator(ObjListCtx *ctx_)
{
  impl = new NObjectIteratorImpl(ctx_);
}

// 销毁实现会一并释放列表上下文。
librados::NObjectIterator::~NObjectIterator()
{
  delete impl;
}

// 复制公开迭代器时保留无实现的空状态。
librados::NObjectIterator::NObjectIterator(const NObjectIterator &rhs)
{
  // 源没有实现时无需创建底层枚举器。
  if (rhs.impl == NULL) {
    impl = NULL;
    return;
  }
  // 通过实现层赋值复制游标和当前项。
  impl = new NObjectIteratorImpl();
  *impl = *(rhs.impl);
}

// 赋值时尽可能复用已有的实现对象。
librados::NObjectIterator& librados::NObjectIterator::operator=(const librados::NObjectIterator &rhs)
{
  // 空源会释放目标原有的扫描状态。
  if (rhs.impl == NULL) {
    delete impl;
    impl = NULL;
    return *this;
  }
  // 仅在目标缺少实现时补建外壳。
  if (impl == NULL)
    impl = new NObjectIteratorImpl();
  // 由内部赋值处理自赋值和游标复制。
  *impl = *(rhs.impl);
  return *this;
}

// 按实现层规则比较两个可用的迭代器。
bool librados::NObjectIterator::operator==(const librados::NObjectIterator& rhs) const 
{
  // 两侧都有实现才允许检查底层是否到末尾。
  if (impl && rhs.impl) {
    return *impl == *(rhs.impl);
  } else {
    // 缺少实现时只有两者都为空才相等。
    return impl == rhs.impl;
  }
}

// 不等判断沿用相同的末尾处理。
bool librados::NObjectIterator::operator!=(const librados::NObjectIterator& rhs) const
{
  return !(*this == rhs);
}

// 解引用要求实现存在且当前项可读。
const librados::ListObject& librados::NObjectIterator::operator*() const {
  ceph_assert(impl);
  return *(impl->get_listobjectp());
}

// 通过指针访问当前项，不转移所有权。
const librados::ListObject* librados::NObjectIterator::operator->() const {
  ceph_assert(impl);
  return impl->get_listobjectp();
}

// 前置递增在原迭代器上刷新当前对象。
librados::NObjectIterator& librados::NObjectIterator::operator++()
{
  ceph_assert(impl);
  impl->get_next();
  return *this;
}

// 后置递增返回保留原扫描状态的副本。
librados::NObjectIterator librados::NObjectIterator::operator++(int)
{
  librados::NObjectIterator ret(*this);
  // 副本建好后才可以覆盖当前对象。
  impl->get_next();
  return ret;
}

// 按哈希定位并返回底层选定的位置。
uint32_t librados::NObjectIterator::seek(uint32_t pos)
{
  ceph_assert(impl);
  return impl->seek(pos);
}

// 按保存的游标重定位并重新取首项。
uint32_t librados::NObjectIterator::seek(const ObjectCursor& cursor)
{
  ceph_assert(impl);
  return impl->seek(cursor);
}

// 取出当前扫描位置供后续恢复。
librados::ObjectCursor librados::NObjectIterator::get_cursor()
{
  ceph_assert(impl);
  return impl->get_cursor();
}

// 将过滤缓冲传入枚举器，后续取页时使用。
void librados::NObjectIterator::set_filter(const bufferlist &bl)
{
  impl->set_filter(bl);
}

// 显式推进与前置递增共用同一取项路径。
void librados::NObjectIterator::get_next()
{
  ceph_assert(impl);
  impl->get_next();
}

// 查询 PG 哈希位置无需另发对象读取。
uint32_t librados::NObjectIterator::get_pg_hash_position() const
{
  ceph_assert(impl);
  return impl->get_pg_hash_position();
}

// 共享的结束迭代器没有活动列表上下文。
const librados::NObjectIterator librados::NObjectIterator::__EndObjectIterator(NULL);

///////////////////////////// PoolAsyncCompletion //////////////////////////////
// 销毁池操作包装时标记调用方已释放内部完成对象。
librados::PoolAsyncCompletion::~PoolAsyncCompletion()
{
  auto c = reinterpret_cast<PoolAsyncCompletionImpl *>(pc);
  c->release();
}

// 在内部锁保护下成对登记池操作回调和参数。
int librados::PoolAsyncCompletion::set_callback(void *cb_arg, rados_callback_t cb)
{
  PoolAsyncCompletionImpl *c = (PoolAsyncCompletionImpl *)pc;
  return c->set_callback(cb_arg, cb);
}

// 等待池操作设置 done，返回零只表示等待结束。
int librados::PoolAsyncCompletion::wait()
{
  PoolAsyncCompletionImpl *c = (PoolAsyncCompletionImpl *)pc;
  // 条件等待会释放内部锁，唤醒后重新检查 done。
  return c->wait();
}

// 在池完成对象的锁内查询结果是否已经发布。
bool librados::PoolAsyncCompletion::is_complete()
{
  PoolAsyncCompletionImpl *c = (PoolAsyncCompletionImpl *)pc;
  return c->is_complete();
}

// 读取池操作的实际返回码，应先确认操作已完成。
int librados::PoolAsyncCompletion::get_return_value()
{
  PoolAsyncCompletionImpl *c = (PoolAsyncCompletionImpl *)pc;
  return c->get_return_value();
}

// 释放堆上的池操作包装，析构负责通知内部实现。
void librados::PoolAsyncCompletion::release()
{
  delete this;
}

///////////////////////////// AioCompletion //////////////////////////////
// 销毁 C++ 包装时归还调用方持有的那份完成引用。
librados::AioCompletion::~AioCompletion()
{
  auto c = reinterpret_cast<AioCompletionImpl *>(pc);
  // 在途请求或待执行回调仍可持有内部对象，最后一次减引用才销毁它。
  c->release();
}

// 提交前登记普通完成回调，参数需保持有效到回调返回。
int librados::AioCompletion::set_complete_callback(void *cb_arg, rados_callback_t cb)
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  // 实现把函数和参数一起写入同一完成对象的锁保护范围。
  return c->set_complete_callback(cb_arg, cb);
}

// 登记兼容的 safe 回调，同一次完成分发先调用普通回调。
int librados::AioCompletion::set_safe_callback(void *cb_arg, rados_callback_t cb)
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  // 两个回调各有自己的参数槽，可以同时登记。
  return c->set_safe_callback(cb_arg, cb);
}

// 等待请求结果可读，不保证用户回调已返回。
int librados::AioCompletion::wait_for_complete()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  // 条件等待释放内部锁让完成路径更新状态，重新持锁确认 complete 后返回零。
  return c->wait_for_complete();
}

// 当前实现的 safe 与 complete 共用一个完成条件。
int librados::AioCompletion::wait_for_safe()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  // 此处没有第二次等待独立落盘应答。
  return c->wait_for_complete();
}

// 非阻塞检查完成位，失败的请求也会置位。
bool librados::AioCompletion::is_complete()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->is_complete();
}

// 兼容查询最终读取的仍是同一个 complete 标志。
bool librados::AioCompletion::is_safe()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->is_safe();
}

// 需要回收回调所用资源时，等待结果发布且两类回调均结束。
int librados::AioCompletion::wait_for_complete_and_cb()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  // 回调执行完后才在锁内清空两个函数指针并唤醒等待者。
  return c->wait_for_complete_and_cb();
}

// safe 版本也要等普通回调和 safe 回调都退出。
int librados::AioCompletion::wait_for_safe_and_cb()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->wait_for_safe_and_cb();
}

// 同时检查完成位以及两个回调槽是否已清空。
bool librados::AioCompletion::is_complete_and_cb()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->is_complete_and_cb();
}

// 以与 safe 等待相同的条件轮询回调是否结束。
bool librados::AioCompletion::is_safe_and_cb()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->is_safe_and_cb();
}

// 取得本次请求的最终状态或读出的字节数。
int librados::AioCompletion::get_return_value()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  // 这里只在锁内读 rval，完成前初始值零不能证明操作成功。
  return c->get_return_value();
}

// 旧接口把对象版本缩窄为 int，较大版本可能丢失高位。
int librados::AioCompletion::get_version()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->get_version();
}

// 读取这笔请求返回的完整 64 位对象版本。
uint64_t librados::AioCompletion::get_version64()
{
  AioCompletionImpl *c = (AioCompletionImpl *)pc;
  return c->get_version();
}

// 主动释放包装后不能再用它等待或查询，释放本身不会取消请求。
void librados::AioCompletion::release()
{
  // 析构路径只归还本包装持有的引用。
  delete this;
}

// 通过提交时记录的 I/O 上下文尝试取消请求。
int librados::AioCompletion::cancel()
{
  // 尚未绑定上下文时直接返回零，没有向 Objecter 发出取消。
  if (!pc->io) {
    return 0; // no operation was started
  }
  // 以事务编号请求 -ECANCELED 收尾，取消返回值与请求自身结果分开。
  return pc->io->aio_cancel(pc);
}

///////////////////////////// IoCtx //////////////////////////////
// 默认构造只产生空句柄，绑定存储池后才能访问对象。
librados::IoCtx::IoCtx() : io_ctx_impl(NULL)
{
}

// 从 C 句柄建立共享同一实现的 C++ 视图。
void librados::IoCtx::from_rados_ioctx_t(rados_ioctx_t p, IoCtx &io)
{
  IoCtxImpl *io_ctx_impl = (IoCtxImpl*)p;

  // 直接覆盖目标指针，调用前应先释放目标已有引用。
  io.io_ctx_impl = io_ctx_impl;
  // 非空时另取引用，使两个句柄可以分别关闭。
  if (io_ctx_impl) {
    io_ctx_impl->get();
  }
}

// 普通复制共享快照、命名空间和在途写队列。
librados::IoCtx::IoCtx(const IoCtx& rhs)
{
  io_ctx_impl = rhs.io_ctx_impl;
  // 空句柄也可以复制，无需增加引用。
  if (io_ctx_impl) {
    io_ctx_impl->get();
  }
}

// 拷贝赋值先释放旧实现，再引用源实现。
librados::IoCtx& librados::IoCtx::operator=(const IoCtx& rhs)
{
  // 旧引用可能是最后一份，独占实现时不能依赖这条路径安全自赋值。
  if (io_ctx_impl)
    io_ctx_impl->put();
  io_ctx_impl = rhs.io_ctx_impl;
  // 此处无条件获取引用，源句柄须有效。
  io_ctx_impl->get();
  return *this;
}

// 移动构造接管原引用，同时把源置空。
librados::IoCtx::IoCtx(IoCtx&& rhs) noexcept
  : io_ctx_impl(std::exchange(rhs.io_ctx_impl, nullptr))
{
}

// 移动赋值无需为接管的实现额外增引用。
librados::IoCtx& librados::IoCtx::operator=(IoCtx&& rhs) noexcept
{
  // 先归还目标先前持有的引用。
  if (io_ctx_impl)
    io_ctx_impl->put();
  // 源被清空后析构不会重复释放这份引用。
  io_ctx_impl = std::exchange(rhs.io_ctx_impl, nullptr);
  return *this;
}

// 析构与显式关闭共用引用归还路径。
librados::IoCtx::~IoCtx()
{
  close();
}

// 只判断是否绑定实现，不能据此判断集群连接状态。
bool librados::IoCtx::is_valid() const {
  return io_ctx_impl != nullptr;
}

// 关闭当前句柄，其他共享者和在途写仍可持有实现。
void librados::IoCtx::close()
{
  // 仅有效句柄需要减引用。
  if (io_ctx_impl)
    io_ctx_impl->put();
  // 清空后重复关闭不会再次减引用。
  io_ctx_impl = 0;
}

// 复制池与快照等配置，但为后续操作建立独立上下文。
void librados::IoCtx::dup(const IoCtx& rhs)
{
  // 放弃旧实现后才分配新实例。
  if (io_ctx_impl)
    io_ctx_impl->put();
  io_ctx_impl = new IoCtxImpl();
  // 持有新实现的引用，再复制源配置而不复制在途队列。
  io_ctx_impl->get();
  io_ctx_impl->dup(*rhs.io_ctx_impl);
}

// 旧池所有者设置接口固定返回不支持。
int librados::IoCtx::set_auid(uint64_t auid_)
{
  return -EOPNOTSUPP;
}

// 异步设置也立即失败，调用方不能等待此处触发回调。
int librados::IoCtx::set_auid_async(uint64_t auid_, PoolAsyncCompletion *c)
{
  return -EOPNOTSUPP;
}

// 查询所有者失败时不会写入输出地址。
int librados::IoCtx::get_auid(uint64_t *auid_)
{
  return -EOPNOTSUPP;
}

// 根据当前池编号查询写入是否需要对齐。
bool librados::IoCtx::pool_requires_alignment()
{
  return io_ctx_impl->client->pool_requires_alignment(get_id());
}

// 通过输出参数返回对齐要求，返回码单独报告查询错误。
int librados::IoCtx::pool_requires_alignment2(bool *req)
{
  return io_ctx_impl->client->pool_requires_alignment2(get_id(), req);
}

// 取得当前池要求的对齐字节数。
uint64_t librados::IoCtx::pool_required_alignment()
{
  return io_ctx_impl->client->pool_required_alignment(get_id());
}

// 将对齐字节数与查询状态分开返回。
int librados::IoCtx::pool_required_alignment2(uint64_t *alignment)
{
  return io_ctx_impl->client->pool_required_alignment2(get_id(), alignment);
}

// 按池编号查名，字符串接口没有独立错误码。
std::string librados::IoCtx::get_pool_name()
{
  std::string s;
  // 忽略查询返回码，失败时不能从空串判断原因。
  io_ctx_impl->client->pool_get_name(get_id(), &s);
  return s;
}

// 常量句柄通过实现层查询池名。
std::string librados::IoCtx::get_pool_name() const
{
  return io_ctx_impl->get_cached_pool_name();
}

// 获取共享客户端的实例编号，多个池上下文可共用它。
uint64_t librados::IoCtx::get_instance_id() const
{
  return io_ctx_impl->client->get_instance_id();
}

// 同步创建对象，独占模式要求同名对象尚不存在。
int librados::IoCtx::create(const std::string& oid, bool exclusive)
{
  object_t obj(oid);
  return io_ctx_impl->create(obj, exclusive);
}

// 旧签名保留类别参数，创建请求只使用对象名和独占位。
int librados::IoCtx::create(const std::string& oid, bool exclusive,
			    const std::string& category) // unused
{
  object_t obj(oid);
  return io_ctx_impl->create(obj, exclusive);
}

// 在字节偏移 off 处同步写入 len 字节。
int librados::IoCtx::write(const std::string& oid, bufferlist& bl, size_t len, uint64_t off)
{
  object_t obj(oid);
  // 由实现层准备写操作并等待执行结果。
  return io_ctx_impl->write(obj, bl, len, off);
}

// 同步追加指定数量的字节，末尾位置由对象端选择。
int librados::IoCtx::append(const std::string& oid, bufferlist& bl, size_t len)
{
  object_t obj(oid);
  return io_ctx_impl->append(obj, bl, len);
}

// 用整条缓冲链替换对象，包括截掉旧内容多出的尾部。
int librados::IoCtx::write_full(const std::string& oid, bufferlist& bl)
{
  object_t obj(oid);
  return io_ctx_impl->write_full(obj, bl);
}

// 从指定偏移重复写入模式，write_len 是覆盖的总字节数。
int librados::IoCtx::writesame(const std::string& oid, bufferlist& bl,
			       size_t write_len, uint64_t off)
{
  object_t obj(oid);
  return io_ctx_impl->writesame(obj, bl, write_len, off);
}


// 同步读取指定范围，成功时按实际返回的字节数处理短读。
int librados::IoCtx::read(const std::string& oid, bufferlist& bl, size_t len, uint64_t off)
{
  object_t obj(oid);
  return io_ctx_impl->read(obj, bl, len, off);
}

// 在服务端按块校验指定对象范围。
int librados::IoCtx::checksum(const std::string& oid,
			      rados_checksum_type_t type,
			      const bufferlist &init_value_bl, size_t len,
			      uint64_t off, size_t chunk_size, bufferlist *pbl)
{
  object_t obj(oid);
  // 将公开算法类型转换为操作码，并保留初值和按字节计的块长。
  return io_ctx_impl->checksum(obj, get_checksum_op_type(type), init_value_bl,
			       len, off, chunk_size, pbl);
}

// 同步删除对象并返回执行结果。
int librados::IoCtx::remove(const std::string& oid)
{
  object_t obj(oid);
  return io_ctx_impl->remove(obj);
}

// 删除时允许额外指定请求标志。
int librados::IoCtx::remove(const std::string& oid, int flags)
{
  object_t obj(oid);
  // 此重载直接传递 flags，未调用复合操作的标志转换函数。
  return io_ctx_impl->remove(obj, flags); 
}

// 将对象长度调整为 size 字节。
int librados::IoCtx::trunc(const std::string& oid, uint64_t size)
{
  object_t obj(oid);
  return io_ctx_impl->trunc(obj, size);
}

// 只查询范围内的数据区间，以偏移为键、长度为值。
int librados::IoCtx::mapext(const std::string& oid, uint64_t off, size_t len,
			    std::map<uint64_t,uint64_t>& m)
{
  object_t obj(oid);
  return io_ctx_impl->mapext(obj, off, len, m);
}

// 同步比较对象的一段内容，比较长度取自输入链。
int librados::IoCtx::cmpext(const std::string& oid, uint64_t off, bufferlist& cmp_bl)
{
  object_t obj(oid);
  return io_ctx_impl->cmpext(obj, off, cmp_bl);
}

// 同步稀疏读用映射描述紧凑数据链中各段的原位置。
int librados::IoCtx::sparse_read(const std::string& oid, std::map<uint64_t,uint64_t>& m,
				 bufferlist& bl, size_t len, uint64_t off)
{
  object_t obj(oid);
  // 成功返回区间个数，不能当成实际数据字节数。
  return io_ctx_impl->sparse_read(obj, m, bl, len, off);
}

// 同步取单个扩展属性，原始值由 bl 接收。
int librados::IoCtx::getxattr(const std::string& oid, const char *name, bufferlist& bl)
{
  object_t obj(oid);
  return io_ctx_impl->getxattr(obj, name, bl);
}

// 一次读出全部扩展属性，按名称索引返回值。
int librados::IoCtx::getxattrs(const std::string& oid, map<std::string, bufferlist>& attrset)
{
  object_t obj(oid);
  return io_ctx_impl->getxattrs(obj, attrset);
}

// 对指定对象写入一个具名扩展属性。
int librados::IoCtx::setxattr(const std::string& oid, const char *name, bufferlist& bl)
{
  object_t obj(oid);
  return io_ctx_impl->setxattr(obj, name, bl);
}

// 删除指定属性时保留对象及其他属性。
int librados::IoCtx::rmxattr(const std::string& oid, const char *name)
{
  object_t obj(oid);
  return io_ctx_impl->rmxattr(obj, name);
}

// 同步查询对象的字节大小和秒级修改时间。
int librados::IoCtx::stat(const std::string& oid, uint64_t *psize, time_t *pmtime)
{
  object_t obj(oid);
  return io_ctx_impl->stat(obj, psize, pmtime);
}

// 通过 timespec 接收更精细的对象修改时间。
int librados::IoCtx::stat2(const std::string& oid, uint64_t *psize, struct timespec *pts)
{
  object_t obj(oid);
  return io_ctx_impl->stat2(obj, psize, pts);
}

// 直接在指定对象上同步执行类方法。
int librados::IoCtx::exec_impl(const std::string& oid, const char *cls, const char *method,
			  bufferlist& inbl, bufferlist& outbl)
{
  object_t obj(oid);
  // 输入链提供方法参数，输出链和函数返回值分别承载数据与状态。
  return io_ctx_impl->exec(obj, cls, method, inbl, outbl);
}

// 将旧式映射更新命令交给实现层同步执行。
int librados::IoCtx::tmap_update(const std::string& oid, bufferlist& cmdbl)
{
  object_t obj(oid);
  return io_ctx_impl->tmap_update(obj, cmdbl);
}

// 读取不限定键前缀的多页 OMAP 值。
int librados::IoCtx::omap_get_vals(const std::string& oid,
                                   const std::string& start_after,
                                   uint64_t max_return,
                                   std::map<std::string, bufferlist> *out_vals)
{
  // 用空前缀复用自动翻页和额度扣减逻辑。
  return omap_get_vals(oid, start_after, string(), max_return, out_vals);
}

// 只取一页键值，把是否还有数据交给调用方判断。
int librados::IoCtx::omap_get_vals2(
  const std::string& oid,
  const std::string& start_after,
  uint64_t max_return,
  std::map<std::string, bufferlist> *out_vals,
  bool *pmore)
{
  ObjectReadOperation op;
  int r;
  // 将本页输出、续页标志和子操作结果绑到同一读请求。
  op.omap_get_vals2(start_after, max_return, out_vals, pmore, &r);
  bufferlist bl;
  // 提交到指定对象并等待结果回填。
  int ret = operate(oid, &op, &bl);
  // 整笔失败时优先返回该错误，成功才读取本项状态。
  if (ret < 0)
    return ret;
  return r;
}

// 连续读取键名，直到达到调用方上限或枚举完毕。
int librados::IoCtx::omap_get_keys(const std::string& oid,
                                   const std::string& orig_start_after,
                                   uint64_t max_return,
                                   std::set<std::string> *out_keys)
{
  // 首次写入输出时替换旧集合，之后才合并。
  bool first = true;
  string start_after = orig_start_after;
  bool more = true;
  // 剩余额度为零时连第一页也不请求。
  while (max_return > 0 && more) {
    std::set<std::string> out;
    ObjectReadOperation op;
    // 每轮以独立集合接收当前页，避免旧键影响进度判断。
    op.omap_get_keys2(start_after, max_return, &out, &more, nullptr);
    bufferlist bl;
    // 同步取页后才能检查返回的 more 和实际数量。
    int ret = operate(oid, &op, &bl);
    // 发生错误时保留前几页已经交付的键。
    if (ret < 0) {
      return ret;
    }
    // 需要继续扫描才计算下一次的排他起点。
    if (more) {
      // 空页没有可推进的末键，返回 -EINVAL 防止原地循环。
      if (out.empty()) {
	return -EINVAL;  // wth
      }
      // 从本页最大键之后继续，避免重复读取边界键。
      start_after = *out.rbegin();
    }
    // 按实际键数扣减，超过额度则归零避免无符号回绕。
    if (out.size() <= max_return) {
      max_return -= out.size();
    } else {
      max_return = 0;
    }
    // 第一页交换整个集合，原输出随局部变量释放。
    if (first) {
      out_keys->swap(out);
      first = false;
    } else {
      // 后续页合入已有键集，集合自动消除重复项。
      out_keys->insert(out.begin(), out.end());
      out.clear();
    }
  }
  return 0;
}

// 显式分页接口只执行一次列键请求。
int librados::IoCtx::omap_get_keys2(
  const std::string& oid,
  const std::string& start_after,
  uint64_t max_return,
  std::set<std::string> *out_keys,
  bool *pmore)
{
  ObjectReadOperation op;
  int r;
  // 同一项回填键集、续页标志和解码状态。
  op.omap_get_keys2(start_after, max_return, out_keys, pmore, &r);
  bufferlist bl;
  // 等待服务端返回本页数据。
  int ret = operate(oid, &op, &bl);
  // 总请求失败时不能使用尚未回填的 r。
  if (ret < 0)
    return ret;
  return r;
}

// 同步读取 OMAP 头部内容。
int librados::IoCtx::omap_get_header(const std::string& oid,
                                     bufferlist *bl)
{
  ObjectReadOperation op;
  int r;
  // 将调用方的 bl 绑定到头部子操作。
  op.omap_get_header(bl, &r);
  bufferlist b;
  // 整笔读取另用临时缓冲，避免混淆两级输出。
  int ret = operate(oid, &op, &b);
  // 先传播请求错误，再返回头部读取状态。
  if (ret < 0)
    return ret;

  return r;
}

// 同步查询指定键集合对应的值。
int librados::IoCtx::omap_get_vals_by_keys(const std::string& oid,
                                           const std::set<std::string>& keys,
                                           std::map<std::string, bufferlist> *vals)
{
  ObjectReadOperation op;
  int r;
  bufferlist bl;
  // 将匹配值写入 vals，并单独记录查询状态。
  op.omap_get_vals_by_keys(keys, vals, &r);
  // 提交这一组键，整体失败时直接返回错误。
  int ret = operate(oid, &op, &bl);
  if (ret < 0)
    return ret;

  // 只有操作成功才读取该项结果。
  return r;
}

// 将一批键值作为同一对象的一次写入。
int librados::IoCtx::omap_set(const std::string& oid,
                              const map<string, bufferlist>& m)
{
  ObjectWriteOperation op;
  // 先把映射编码进写操作。
  op.omap_set(m);
  // 绑定目标对象并等待这批更新结束。
  return operate(oid, &op);
}

// 独立更新 OMAP 头部。
int librados::IoCtx::omap_set_header(const std::string& oid,
                                     const bufferlist& bl)
{
  ObjectWriteOperation op;
  // 把头部内容加入写请求，无需列举现有键。
  op.omap_set_header(bl);
  // 返回头部替换的同步执行结果。
  return operate(oid, &op);
}

// 清除指定对象上的 OMAP。
int librados::IoCtx::omap_clear(const std::string& oid)
{
  ObjectWriteOperation op;
  // 构造不带键列表的清空指令。
  op.omap_clear();
  // 通过同步写路径等待清空结果。
  return operate(oid, &op);
}

// 从指定对象批量移除一组键。
int librados::IoCtx::omap_rm_keys(const std::string& oid,
                                  const std::set<std::string>& keys)
{
  ObjectWriteOperation op;
  // 将待删除键集封装为一项。
  op.omap_rm_keys(keys);
  // 提交整个键集并把执行状态交回调用方。
  return operate(oid, &op);
}

// 按范围删除指定对象中的 OMAP 键。
int librados::IoCtx::omap_rm_range(const std::string& oid,
                                   const std::string& start,
                                   const std::string& end)
{
  ObjectWriteOperation op;
  // 在操作中保留左右边界的顺序。
  op.omap_rm_range(start, end);
  // 等待服务端按范围完成删除。
  return operate(oid, &op);
}

// 同步提交为同一对象组装的写操作序列。
int librados::IoCtx::operate(const std::string& oid, librados::ObjectWriteOperation *o)
{
  object_t obj(oid);
  // 传入的包装须存在，若其实现已被移走则返回 -EINVAL。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 转交可选修改时间，底层先拒绝快照写，再将空序列视为成功。
  return io_ctx_impl->operate(obj, &o->impl->o, (ceph::real_time *)o->impl->prt);
}

// 为整笔同步写额外指定请求标志。
int librados::IoCtx::operate(const std::string& oid, librados::ObjectWriteOperation *o, int flags)
{
  object_t obj(oid);
  // 缺少实现时无法取得操作序列和时间，直接拒绝。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 转换整笔请求的标志，不改动各子操作自己的标志。
  return io_ctx_impl->operate(obj, &o->impl->o, (ceph::real_time *)o->impl->prt, translate_flags(flags));
}

// 带追踪上下文的同步写仍走同一提交路径。
int librados::IoCtx::operate(const std::string& oid, librados::ObjectWriteOperation *o, int flags, const jspan_context* otel_trace)
{
  object_t obj(oid);
  // 移动后的空实现不会进入底层写流程。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 将调用链上下文随操作传递，结果仍由同步返回值给出。
  return io_ctx_impl->operate(obj, &o->impl->o, (ceph::real_time *)o->impl->prt, translate_flags(flags), otel_trace);
}

// 同步提交复合读，同时允许各子操作有自己的输出。
int librados::IoCtx::operate(const std::string& oid, librados::ObjectReadOperation *o, bufferlist *pbl)
{
  object_t obj(oid);
  // 无有效操作实现时不访问输出缓冲。
  if (unlikely(!o->impl))
    return -EINVAL;
  // pbl 接收整笔读的返回数据，子项按登记的下标另行分发。
  return io_ctx_impl->operate_read(obj, &o->impl->o, pbl);
}

// 以调用方指定的策略提交同步复合读。
int librados::IoCtx::operate(const std::string& oid, librados::ObjectReadOperation *o, bufferlist *pbl, int flags)
{
  object_t obj(oid);
  // 先检查实现再访问内部操作列表。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 读策略转换为 OSD 请求位后随整笔读取生效。
  return io_ctx_impl->operate_read(obj, &o->impl->o, pbl, translate_flags(flags));
}

// 使用当前写快照上下文异步提交一组修改。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 librados::ObjectWriteOperation *o)
{
  object_t obj(oid);
  // 缺少实现时同步返回错误，不会给 c 安排完成通知。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 将内部完成对象与操作一并交下层，登记在途写后才向 Objecter 提交。
  return io_ctx_impl->aio_operate(obj, &o->impl->o, c->pc,
				  io_ctx_impl->snapc, o->impl->prt, 0);
}

// 允许为本次异步写设置整笔操作的标志。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 ObjectWriteOperation *o, int flags)
{
  object_t obj(oid);
  // 实现已移走时在排队前拒绝请求。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 沿用当前 snapc 和操作指定的修改时间，返回值只报告提交状态。
  return io_ctx_impl->aio_operate(obj, &o->impl->o, c->pc,
				  io_ctx_impl->snapc, o->impl->prt,
				  translate_flags(flags), nullptr);
}

// 带追踪上下文提交异步复合写。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 ObjectWriteOperation *o, int flags, const jspan_context* otel_trace)
{
  object_t obj(oid);
  // 无请求内容载体时不创建在途记录。
  if (unlikely(!o->impl))
    return -EINVAL;
  // 传递完成对象和转换后的标志，最终执行状态仍由 c 发布。
  return io_ctx_impl->aio_operate(obj, &o->impl->o, c->pc,
				  io_ctx_impl->snapc, o->impl->prt,
				  translate_flags(flags), nullptr, otel_trace);
}

// 为单次异步写显式指定快照序列和需要保留的快照。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 librados::ObjectWriteOperation *o,
				 snap_t snap_seq, std::vector<snap_t>& snaps)
{
  // 先排除无实现的操作，避免无效的快照转换。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  vector<snapid_t> snv;
  snv.resize(snaps.size());
  // 逐项转换编号并保持调用方给出的顺序。
  for (size_t i = 0; i < snaps.size(); ++i)
    snv[i] = snaps[i];
  // 本地构造本次写的快照上下文，不覆盖 IoCtx 的默认设置。
  SnapContext snapc(snap_seq, snv);
  // 以零额外标志提交，快照上下文在准备请求时传入。
  return io_ctx_impl->aio_operate(obj, &o->impl->o, c->pc,
				  snapc, o->impl->prt, 0);
}

// 绑定本次写的快照集合和父追踪信息。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
         librados::ObjectWriteOperation *o,
         snap_t snap_seq, std::vector<snap_t>& snaps,
         const blkin_trace_info *trace_info)
{
  // 操作实现缺失时直接返回，完成对象尚未移交。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  vector<snapid_t> snv;
  snv.resize(snaps.size());
  // 按原下标复制每个快照编号，不在这里排序。
  for (size_t i = 0; i < snaps.size(); ++i)
    snv[i] = snaps[i];
  // 序号和集合共同构成本次写的快照视图。
  SnapContext snapc(snap_seq, snv);
  // 由实现层在提交前检查是否试图向只读快照写入。
  return io_ctx_impl->aio_operate(obj, &o->impl->o, c->pc,
          snapc, o->impl->prt, 0, trace_info);
}

// 同时指定写快照、请求标志和追踪来源。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
         librados::ObjectWriteOperation *o,
         snap_t snap_seq, std::vector<snap_t>& snaps, int flags,
         const blkin_trace_info *trace_info)
{
  // 只有有效操作才能进入快照组装路径。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  vector<snapid_t> snv;
  snv.resize(snaps.size());
  // 逐项保留快照序列中的位置关系。
  for (size_t i = 0; i < snaps.size(); ++i)
    snv[i] = snaps[i];
  // 为这一笔请求构建独立 SnapContext。
  SnapContext snapc(snap_seq, snv);
  // 发送时同时采用显式快照上下文和转换后的整笔标志。
  return io_ctx_impl->aio_operate(obj, &o->impl->o, c->pc, snapc, o->impl->prt,
                                  translate_flags(flags), trace_info);
}

// 按当前读快照异步执行复合读。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 librados::ObjectReadOperation *o,
				 bufferlist *pbl)
{
  // 实现为空时立即失败，不会回填 pbl。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  // 读请求绑定内部完成对象但不进入在途写队列，输出要存活到完成。
  return io_ctx_impl->aio_operate_read(obj, &o->impl->o, c->pc,
				       0, pbl);
}

// deprecated
// 兼容旧异步读签名，传入的废弃快照编号不生效。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 librados::ObjectReadOperation *o, 
				 snap_t snapid_unused_deprecated,
				 int flags, bufferlist *pbl)
{
  // 没有读操作实现就不能登记完成处理。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  int op_flags = 0;
  // 仅在要求负载均衡时启用均衡读。
  if (flags & OPERATION_BALANCE_READS)
    op_flags |= CEPH_OSD_FLAG_BALANCE_READS;
  // 本地化读独立映射为优先邻近副本的标志。
  if (flags & OPERATION_LOCALIZE_READS)
    op_flags |= CEPH_OSD_FLAG_LOCALIZE_READS;
  // 要求读写排序时额外设置顺序约束。
  if (flags & OPERATION_ORDER_READS_WRITES)
    op_flags |= CEPH_OSD_FLAG_RWORDERED;

  // 只传以上三类标志，实际读快照仍来自上下文。
  return io_ctx_impl->aio_operate_read(obj, &o->impl->o, c->pc,
				       op_flags, pbl);
}

// 新版异步复合读统一转换请求标志。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
				 librados::ObjectReadOperation *o,
				 int flags, bufferlist *pbl)
{
  // 缺少实现直接返回 -EINVAL，调用方无需等待完成。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  // pbl 与各子操作输出可以并存，提交成功后还需等待读结果。
  return io_ctx_impl->aio_operate_read(obj, &o->impl->o, c->pc,
				       translate_flags(flags), pbl);
}

// 为异步复合读附带父追踪信息。
int librados::IoCtx::aio_operate(const std::string& oid, AioCompletion *c,
         librados::ObjectReadOperation *o,
         int flags, bufferlist *pbl, const blkin_trace_info *trace_info)
{
  // 无内部操作时不会建立异步请求。
  if (unlikely(!o->impl))
    return -EINVAL;
  object_t obj(oid);
  // 把追踪信息和读策略一并传入正常的读提交路径。
  return io_ctx_impl->aio_operate_read(obj, &o->impl->o, c->pc,
               translate_flags(flags), pbl, trace_info);
}

// 更改后续读使用的快照，传零会在实现层恢复到对象当前版本。
void librados::IoCtx::snap_set_read(snap_t seq)
{
  io_ctx_impl->set_snap_read(seq);
}

// 更新上下文后续自管理快照写入所用的快照集合。
int librados::IoCtx::selfmanaged_snap_set_write_ctx(snap_t seq, vector<snap_t>& snaps)
{
  vector<snapid_t> snv;
  snv.resize(snaps.size());
  // 按原顺序转换编号，合法性由实现层统一检查。
  for (unsigned i=0; i<snaps.size(); i++)
    snv[i] = snaps[i];
  // 校验失败返回 -EINVAL，原来的写快照上下文保持不变。
  return io_ctx_impl->set_snap_write_context(seq, snv);
}

// 按名称同步创建池快照。
int librados::IoCtx::snap_create(const char *snapname)
{
  return io_ctx_impl->snap_create(snapname);
}

// 将池快照名解析为后续对象操作使用的编号。
int librados::IoCtx::snap_lookup(const char *name, snap_t *snapid)
{
  return io_ctx_impl->snap_lookup(name, snapid);
}

// 以秒为单位返回指定池快照的时间戳。
int librados::IoCtx::snap_get_stamp(snap_t snapid, time_t *t)
{
  return io_ctx_impl->snap_get_stamp(snapid, t);
}

// 从快照编号反查池内名称。
int librados::IoCtx::snap_get_name(snap_t snapid, std::string *s)
{
  return io_ctx_impl->snap_get_name(snapid, s);
}

// 按名称移除当前池的快照。
int librados::IoCtx::snap_remove(const char *snapname)
{
  return io_ctx_impl->snap_remove(snapname);
}

// 取回当前池的快照编号列表。
int librados::IoCtx::snap_list(std::vector<snap_t> *snaps)
{
  return io_ctx_impl->snap_list(snaps);
}

// 通过池快照名称恢复指定对象。
int librados::IoCtx::snap_rollback(const std::string& oid, const char *snapname)
{
  return io_ctx_impl->rollback(oid, snapname);
}

// Deprecated name kept for backward compatibility
// 兼容旧回滚名称，仍按命名快照查找。
int librados::IoCtx::rollback(const std::string& oid, const char *snapname)
{
  return snap_rollback(oid, snapname);
}

// 同步分配自管理快照编号，由调用方保存。
int librados::IoCtx::selfmanaged_snap_create(uint64_t *snapid)
{
  return io_ctx_impl->selfmanaged_snap_create(snapid);
}

// 异步创建快照，编号输出地址须保留到完成。
void librados::IoCtx::aio_selfmanaged_snap_create(uint64_t *snapid,
                                                  AioCompletion *c)
{
  // 通过内部完成对象报告状态，成功后才能使用新编号。
  io_ctx_impl->aio_selfmanaged_snap_create(snapid, c->pc);
}

// 删除由调用方管理的快照编号。
int librados::IoCtx::selfmanaged_snap_remove(uint64_t snapid)
{
  return io_ctx_impl->selfmanaged_snap_remove(snapid);
}

// 异步移除快照，由完成对象承接最终结果。
void librados::IoCtx::aio_selfmanaged_snap_remove(uint64_t snapid,
                                                  AioCompletion *c)
{
  io_ctx_impl->aio_selfmanaged_snap_remove(snapid, c->pc);
}

// 将单个对象恢复到指定的自管理快照。
int librados::IoCtx::selfmanaged_snap_rollback(const std::string& oid, uint64_t snapid)
{
  // 当前写快照集合用于记录此次变更，snapid 指定恢复来源。
  return io_ctx_impl->selfmanaged_snap_rollback_object(oid,
						       io_ctx_impl->snapc,
						       snapid);
}

// 在指定对象上申请具名独占锁，锁状态由对象类维护。
int librados::IoCtx::lock_exclusive(const std::string &oid, const std::string &name,
				    const std::string &cookie,
				    const std::string &description,
				    struct timeval * duration, uint8_t flags)
{
  utime_t dur = utime_t();
  // 提供租期才转换秒和微秒，默认零时长表示不设到期时间。
  if (duration)
    dur.set_from_timeval(duration);

  // 用 cookie 标识本次持锁，独占模式不需要共享标签。
  return rados::cls::lock::lock(this, oid, name, ClsLockType::EXCLUSIVE, cookie, "",
		  		description, dur, flags);
}

// 同名共享锁使用标签约束可以共同持锁的请求。
int librados::IoCtx::lock_shared(const std::string &oid, const std::string &name,
				 const std::string &cookie, const std::string &tag,
				 const std::string &description,
				 struct timeval * duration, uint8_t flags)
{
  utime_t dur = utime_t();
  // 未指定租期时沿用零时长，否则从 timeval 转换。
  if (duration)
    dur.set_from_timeval(duration);

  // 共享标签用于匹配锁组，cookie 用于区分持有者的锁实例。
  return rados::cls::lock::lock(this, oid, name, ClsLockType::SHARED, cookie, tag,
		  		description, dur, flags);
}

// 按对象名、锁名和持有者的 cookie 请求解锁。
int librados::IoCtx::unlock(const std::string &oid, const std::string &name,
			    const std::string &cookie)
{
  return rados::cls::lock::unlock(this, oid, name, cookie);
}

// 这个回调适配器单独定义，下方 aio_unlock 实际经对象类客户端提交。
struct AioUnlockCompletion : public librados::ObjectOperationCompletion {
  // 持有内部完成对象，避免依赖外层包装的生存期。
  librados::AioCompletionImpl *completion;
  // 从调用方包装中取出要通知的实现。
  AioUnlockCompletion(librados::AioCompletion *c) : completion(c->pc) {
    // 额外引用保留到回调收尾。
    completion->get();
  };
  // 此适配器只调用已登记的普通回调，不在这里发布 r。
  void handle_completion(int r, bufferlist& outbl) override {
    // 取出函数及参数，要求回调已设置。
    rados_callback_t cb = completion->callback_complete;
    void *cb_arg = completion->callback_complete_arg;
    // 在取得完成锁前调用用户代码，允许回调访问完成对象。
    cb(completion, cb_arg);
    // 持锁清除回调槽，等待者据此判断普通回调已结束。
    completion->lock.lock();
    completion->callback_complete = NULL;
    // 先通知等待者，再减引用并解锁。
    completion->cond.notify_all();
    completion->put_unlock();
  }
};

// 异步解锁通过对象类客户端组装写操作。
int librados::IoCtx::aio_unlock(const std::string &oid, const std::string &name,
			        const std::string &cookie, AioCompletion *c)
{
  // 对象类助手调用 aio_operate，返回零时仍需检查 c 的最终状态。
  return rados::cls::lock::aio_unlock(this, oid, name, cookie, c);
}

// 指定其他客户端及其 cookie 强制解除具名锁。
int librados::IoCtx::break_lock(const std::string &oid, const std::string &name,
				const std::string &client, const std::string &cookie)
{
  entity_name_t locker;
  // 客户端名称无法解析时本地拒绝，避免向对象端发送无效身份。
  if (!locker.parse(client))
    return -EINVAL;
  // 只有目标身份和 cookie 都明确后才提交破锁请求。
  return rados::cls::lock::break_lock(this, oid, name, cookie, locker);
}

// 查询具名锁，按需输出持有者、共享标签和独占标志。
int librados::IoCtx::list_lockers(const std::string &oid, const std::string &name,
				  int *exclusive,
				  std::string *tag,
				  std::list<librados::locker_t> *lockers)
{
  std::list<librados::locker_t> tmp_lockers;
  map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t> rados_lockers;
  std::string tmp_tag;
  ClsLockType tmp_type;
  // 先把对象类返回值接到局部容器中。
  int r = rados::cls::lock::get_lock_info(this, oid, name, &rados_lockers, &tmp_type, &tmp_tag);
  // 查询失败时不覆盖调用方已有的输出。
  if (r < 0)
	  return r;

  map<rados::cls::lock::locker_id_t, rados::cls::lock::locker_info_t>::iterator map_it;
  // 每个持有者条目拆成客户端名称、锁凭据和地址。
  for (map_it = rados_lockers.begin(); map_it != rados_lockers.end(); ++map_it) {
    librados::locker_t locker;
    // 从持有者标识取名称与 cookie，从锁详情取地址。
    locker.client = stringify(map_it->first.locker);
    locker.cookie = map_it->first.cookie;
    locker.address = stringify(map_it->second.addr);
    tmp_lockers.push_back(locker);
  }

  // 调用方可以只取数量而不接收列表。
  if (lockers)
    *lockers = tmp_lockers;
  // 仅在请求标签时复制该字符串。
  if (tag)
    *tag = tmp_tag;
  // 独占状态也允许省略。
  if (exclusive) {
    // 只有明确的独占类型映射为一，其余类型均返回零。
    if (tmp_type == ClsLockType::EXCLUSIVE)
      *exclusive = 1;
    else
      *exclusive = 0;
  }

  // 成功返回持有者数量，与是否请求列表无关。
  return tmp_lockers.size();
}

// 从池起点创建对象迭代器。
librados::NObjectIterator librados::IoCtx::nobjects_begin(
    const bufferlist &filter)
{
  rados_list_ctx_t listh;
  // 打开 C 枚举上下文并交由迭代器接管。
  rados_nobjects_list_open(io_ctx_impl, &listh);
  NObjectIterator iter((ObjListCtx*)listh);
  // 非空过滤条件必须在取第一页前设置。
  if (filter.length() > 0) {
    iter.set_filter(filter);
  }
  // 预取首项，使返回值可以直接与末尾比较。
  iter.get_next();
  return iter;
}

// 从指定哈希位置开始对象枚举。
librados::NObjectIterator librados::IoCtx::nobjects_begin(
  uint32_t pos, const bufferlist &filter)
{
  rados_list_ctx_t listh;
  // 为这次扫描建立独立列表句柄。
  rados_nobjects_list_open(io_ctx_impl, &listh);
  NObjectIterator iter((ObjListCtx*)listh);
  // 若有过滤器，定位时取出的首项也要受其约束。
  if (filter.length() > 0) {
    iter.set_filter(filter);
  }
  // seek 内部会装入首项，无需再递增。
  iter.seek(pos);
  return iter;
}

// 从保存的对象游标重新开始枚举。
librados::NObjectIterator librados::IoCtx::nobjects_begin(
  const ObjectCursor& cursor, const bufferlist &filter)
{
  rados_list_ctx_t listh;
  // 新开扫描上下文，不共享原迭代器的页面缓存。
  rados_nobjects_list_open(io_ctx_impl, &listh);
  NObjectIterator iter((ObjListCtx*)listh);
  // 恢复游标前先应用本轮过滤条件。
  if (filter.length() > 0) {
    iter.set_filter(filter);
  }
  // 定位同时取出首个符合条件的对象。
  iter.seek(cursor);
  return iter;
}

// 所有扫描共用一个无列表上下文的末尾哨兵。
const librados::NObjectIterator& librados::IoCtx::nobjects_end() const
{
  return NObjectIterator::__EndObjectIterator;
}

// 按哈希异步查询命中集合覆盖的时间区间。
int librados::IoCtx::hit_set_list(uint32_t hash, AioCompletion *c,
				  std::list< std::pair<time_t, time_t> > *pls)
{
  return io_ctx_impl->hit_set_list(hash, c->pc, pls);
}

// 按哈希和时间戳异步获取相应命中集合内容。
int librados::IoCtx::hit_set_get(uint32_t hash,  AioCompletion *c, time_t stamp,
				 bufferlist *pbl)
{
  return io_ctx_impl->hit_set_get(hash, c->pc, stamp, pbl);
}



// 读取上下文保存的同步操作版本，异步请求应查各自的完成对象。
uint64_t librados::IoCtx::get_last_version()
{
  return io_ctx_impl->last_version();
}

// 按上下文当前快照读取指定字节范围。
int librados::IoCtx::aio_read(const std::string& oid, librados::AioCompletion *c,
			      bufferlist *pbl, size_t len, uint64_t off)
{
  // 提交后保留输出缓冲，最终读取字节数由完成对象报告。
  return io_ctx_impl->aio_read(oid, c->pc, pbl, len, off,
			       io_ctx_impl->snap_seq);
}

// 单次异步读可以覆盖默认读快照。
int librados::IoCtx::aio_read(const std::string& oid, librados::AioCompletion *c,
			      bufferlist *pbl, size_t len, uint64_t off,
			      uint64_t snapid)
{
  // 直接传入指定编号，不修改共享上下文的 snap_seq。
  return io_ctx_impl->aio_read(oid, c->pc, pbl, len, off, snapid);
}

// 在指定对象上异步执行类方法。
int librados::IoCtx::aio_exec_impl(const std::string& oid,
			      librados::AioCompletion *c, const char *cls,
			      const char *method, bufferlist& inbl,
			      bufferlist *outbl)
{
  object_t obj(oid);
  // 输出链由调用方保留，提交返回时方法结果可能尚未到达。
  return io_ctx_impl->aio_exec(obj, c->pc, cls, method, inbl, outbl);
}

// 异步比较从 off 开始的对象内容。
int librados::IoCtx::aio_cmpext(const std::string& oid,
				librados::AioCompletion *c,
				uint64_t off,
				bufferlist& cmp_bl)
{
  // 比较结果由完成对象接收，过大的比较链会在提交前被拒绝。
  return io_ctx_impl->aio_cmpext(oid, c->pc, off, cmp_bl);
}

// 在当前读快照上异步读取稀疏区间。
int librados::IoCtx::aio_sparse_read(const std::string& oid, librados::AioCompletion *c,
				     std::map<uint64_t,uint64_t> *m, bufferlist *data_bl,
				     size_t len, uint64_t off)
{
  // 回包需分别写入区间映射和数据链，二者都要保留至完成。
  return io_ctx_impl->aio_sparse_read(oid, c->pc,
				      m, data_bl, len, off,
				      io_ctx_impl->snap_seq);
}

// 显式指定稀疏读取的快照版本。
int librados::IoCtx::aio_sparse_read(const std::string& oid, librados::AioCompletion *c,
				     std::map<uint64_t,uint64_t> *m, bufferlist *data_bl,
				     size_t len, uint64_t off, uint64_t snapid)
{
  // len 超过 INT_MAX 时底层直接返回 -EDOM，不安排异步解码。
  return io_ctx_impl->aio_sparse_read(oid, c->pc,
				      m, data_bl, len, off, snapid);
}

// C++ 范围写直接进入 IoCtxImpl，与 C 入口 rados_aio_write 在实现层汇合。
int librados::IoCtx::aio_write(const std::string& oid, librados::AioCompletion *c,
			       const bufferlist& bl, size_t len, uint64_t off)
{
  // len 和 off 按字节计，长度超过 UINT_MAX/2 或写向快照会在入队前返回 -E2BIG 或 -EROFS。
  // 数据链和 len 分别传给底层，调用方应使载荷与声明长度相符。
  // 实现层先给在途写分配序号，再向 Objecter 提交并记录事务号，返回零只表示已提交。
  // 目标暂停或尚未找到会话时可能只请求新映射，此时尚未发往 OSD。
  // 默认收到可重试的 -EAGAIN 时由 Objecter 重新提交，原完成对象继续等待。
  // 最终由 C_aio_Complete 发布结果、安排用户回调并从在途队列移除该写。
  return io_ctx_impl->aio_write(oid, c->pc, bl, len, off);
}

// 异步追加指定字节数，调用方无需计算对象末尾。
int librados::IoCtx::aio_append(const std::string& oid, librados::AioCompletion *c,
				const bufferlist& bl, size_t len)
{
  // 通过长度及读快照检查后才登记在途追加操作。
  return io_ctx_impl->aio_append(oid, c->pc, bl, len);
}

// 异步替换整个对象，写入长度由缓冲链决定。
int librados::IoCtx::aio_write_full(const std::string& oid, librados::AioCompletion *c,
				    const bufferlist& bl)
{
  object_t obj(oid);
  // 通过与范围写相同的在途队列参与 flush 等待。
  return io_ctx_impl->aio_write_full(obj, c->pc, bl);
}

// 从 off 开始重复写入模式，write_len 指总字节数。
int librados::IoCtx::aio_writesame(const std::string& oid, librados::AioCompletion *c,
				   const bufferlist& bl, size_t write_len,
				   uint64_t off)
{
  // 模式为空或总长不是模式长度的整数倍时会在入队前被拒绝。
  return io_ctx_impl->aio_writesame(oid, c->pc, bl, write_len, off);
}


// 异步删除同样作为写操作计入本上下文的在途序列。
int librados::IoCtx::aio_remove(const std::string& oid, librados::AioCompletion *c)
{
  return io_ctx_impl->aio_remove(oid, c->pc);
}

// 提交带额外标志的异步删除。
int librados::IoCtx::aio_remove(const std::string& oid, librados::AioCompletion *c, int flags)
{
  // 底层合并上下文标志，删除执行结果经 c 返回。
  return io_ctx_impl->aio_remove(oid, c->pc, flags);
}

// 按调用时的写序号异步等待此前登记的写完成。
int librados::IoCtx::aio_flush_async(librados::AioCompletion *c)
{
  // 持队列锁取序号，队列为空也会延后分发通知，否则按序号登记等待者。
  io_ctx_impl->flush_aio_writes_async(c->pc);
  // 零只表示已安排等待，各笔写的错误仍需分别查询。
  return 0;
}

// 同步等待当前上下文中截至取样时的在途写。
int librados::IoCtx::aio_flush()
{
  // 等待时释放队列锁，醒来复查队列为空或最早未完成写已超过目标序号。
  io_ctx_impl->flush_aio_writes();
  // 写出队时用户回调可能仍在等待调度，回收回调参数应另等回调结束。
  // 后续新写不会延长本轮等待，这里也不汇总单笔写的错误。
  return 0;
}

// 用中间状态把内部属性读结果转换成公开接口要求的字节数。
struct AioGetxattrDataPP {
  // 构造时借用输出链，并由完成助手持有外部完成引用。
  AioGetxattrDataPP(librados::AioCompletionImpl *c, bufferlist *_bl) :
    bl(_bl), completion(c) {}
  // 该指针指向调用方的缓冲链，必须保持有效直到读完长度。
  bufferlist *bl;
  // 完成助手负责发布结果并分发外层的两类回调。
  struct librados::CB_AioCompleteAndSafe completion;
};

// 内部读取完成后再向外层报告属性值长度。
static void rados_aio_getxattr_completepp(rados_completion_t c, void *arg) {
  // 取回提交时绑定的输出链和外层完成助手。
  AioGetxattrDataPP *cdata = reinterpret_cast<AioGetxattrDataPP*>(arg);
  // 从内部完成对象获取执行状态。
  int rc = rados_aio_get_return_value(c);
  // 失败保留负错误码，成功才改为实际属性字节数。
  if (rc >= 0) {
    rc = cdata->bl->length();
  }
  // 用转换后的结果完成调用方传入的请求。
  cdata->completion(rc);
  // 外层通知返回后释放中间状态，借用的输出链仍归调用方。
  delete cdata;
}

// 异步获取一个扩展属性，内部读取与对外完成使用不同对象。
int librados::IoCtx::aio_getxattr(const std::string& oid, librados::AioCompletion *c,
				  const char *name, bufferlist& bl)
{
  // create data object to be passed to async callback
  // 将外部完成对象和属性缓冲关联，供内部回调使用。
  AioGetxattrDataPP *cdata = new AioGetxattrDataPP(c->pc, &bl);
  // 此分支仅检查空指针，普通抛出式 new 的分配异常不会在这里转换。
  if (!cdata) {
    return -ENOMEM;
  }
  // create completion callback
  // 另建内部完成对象以便在通知用户前转换返回值。
  librados::AioCompletionImpl *comp = new librados::AioCompletionImpl;
  // 在发请求前登记转换回调，防止快速完成时遗漏通知。
  comp->set_complete_callback(cdata, rados_aio_getxattr_completepp);
  // call actual getxattr from IoCtxImpl
  object_t obj(oid);
  // 将内部完成对象交给读路径，本层直接返回提交状态。
  return io_ctx_impl->aio_getxattr(obj, comp, name, bl);
}

// 异步获取全部属性，调用方的映射要保留到外层完成。
int librados::IoCtx::aio_getxattrs(const std::string& oid, AioCompletion *c,
				   map<std::string, bufferlist>& attrset)
{
  object_t obj(oid);
  // 实现层先用临时映射接收结果，再由回调更新 attrset。
  return io_ctx_impl->aio_getxattrs(obj, c->pc, attrset);
}

// 异步设置指定属性，按复合写路径登记在途请求。
int librados::IoCtx::aio_setxattr(const std::string& oid, AioCompletion *c,
				  const char *name, bufferlist& bl)
{
  object_t obj(oid);
  return io_ctx_impl->aio_setxattr(obj, c->pc, name, bl);
}

// 异步删除属性，执行错误通过完成对象返回。
int librados::IoCtx::aio_rmxattr(const std::string& oid, AioCompletion *c,
				 const char *name)
{
  object_t obj(oid);
  return io_ctx_impl->aio_rmxattr(obj, c->pc, name);
}

// 异步查询对象大小和秒级修改时间。
int librados::IoCtx::aio_stat(const std::string& oid, librados::AioCompletion *c,
			      uint64_t *psize, time_t *pmtime)
{
  object_t obj(oid);
  // 输出地址需在完成之前保持有效，提交返回不代表已经填好。
  return io_ctx_impl->aio_stat(obj, c->pc, psize, pmtime);
}

// 在当前上下文中按完成对象的事务号尝试取消。
int librados::IoCtx::aio_cancel(librados::AioCompletion *c)
{
  // 这里直接转给 Objecter 取消路径，不检查完成对象是否已绑定上下文。
  return io_ctx_impl->aio_cancel(c->pc);
}

// 旧观察接口保留版本参数，实际注册不使用 ver。
int librados::IoCtx::watch(const string& oid, uint64_t ver, uint64_t *cookie,
			   librados::WatchCtx *ctx)
{
  object_t obj(oid);
  // 同步注册失败时实现层取消驻留请求并将句柄清零。
  // 只填旧回调槽，通过 cookie 返回本次观察的句柄。
  return io_ctx_impl->watch(obj, cookie, ctx, NULL);
}

// 使用新版观察回调接收通知和错误。
int librados::IoCtx::watch2(const string& oid, uint64_t *cookie,
			    librados::WatchCtx2 *ctx2)
{
  object_t obj(oid);
  // 旧回调槽留空，观察存续期间调用方需保留 ctx2。
  return io_ctx_impl->watch(obj, cookie, NULL, ctx2);
}

// 为新版观察指定以秒计的超时。
int librados::IoCtx::watch3(const string& oid, uint64_t *cookie,
          librados::WatchCtx2 *ctx2, uint32_t timeout)
{
  object_t obj(oid);
  // 将超时写入注册请求，句柄仍由 cookie 接收。
  return io_ctx_impl->watch(obj, cookie, NULL, ctx2, timeout);
}

// 异步登记观察，完成对象报告注册结果。
int librados::IoCtx::aio_watch(const string& oid, AioCompletion *c,
                               uint64_t *cookie,
                               librados::WatchCtx2 *ctx2)
{
  object_t obj(oid);
  // c 对应本次注册，之后的多次通知由 ctx2 处理。
  return io_ctx_impl->aio_watch(obj, c->pc, cookie, NULL, ctx2);
}

// 异步注册时单独指定观察超时。
int librados::IoCtx::aio_watch2(const string& oid, AioCompletion *c,
                                uint64_t *cookie,
                                librados::WatchCtx2 *ctx2,
                                uint32_t timeout)
{
  object_t obj(oid);
  // 将超时交给观察请求，注册完成不会结束观察回调的生存期。
  return io_ctx_impl->aio_watch(obj, c->pc, cookie, NULL, ctx2, timeout);
}

// 兼容带对象名的注销接口，实际只按句柄定位观察。
int librados::IoCtx::unwatch(const string& oid, uint64_t handle)
{
  return io_ctx_impl->unwatch(handle);
}

// 同步注销指定观察，已排队回调另由 watch_flush 等待。
int librados::IoCtx::unwatch2(uint64_t handle)
{
  return io_ctx_impl->unwatch(handle);
}

// 异步注销以句柄定位目标，通过 c 通知注销结果。
int librados::IoCtx::aio_unwatch(uint64_t handle, AioCompletion *c)
{
  return io_ctx_impl->aio_unwatch(handle, c->pc);
}

// 检查观察的存活状态，失效时返回负错误码。
int librados::IoCtx::watch_check(uint64_t handle)
{
  // 成功值是距上次确认的毫秒数加一，找不到句柄返回 -ENOTCONN。
  return io_ctx_impl->watch_check(handle);
}

// 旧通知接口忽略版本参数且不收集应答载荷。
int librados::IoCtx::notify(const string& oid, uint64_t ver, bufferlist& bl)
{
  object_t obj(oid);
  // 超时传零采用上下文默认值，三个输出地址均留空。
  return io_ctx_impl->notify(obj, bl, 0, NULL, NULL, NULL);
}

// 同步通知观察者并收集聚合应答。
int librados::IoCtx::notify2(const string& oid, bufferlist& bl,
			     uint64_t timeout_ms, bufferlist *preplybl)
{
  object_t obj(oid);
  // 非零毫秒超时在实现层除以一千换算为整秒。
  return io_ctx_impl->notify(obj, bl, timeout_ms, preplybl, NULL, NULL);
}

// 异步通知同时等待提交应答和通知结束信号。
int librados::IoCtx::aio_notify(const string& oid, AioCompletion *c,
                                bufferlist& bl, uint64_t timeout_ms,
                                bufferlist *preplybl)
{
  object_t obj(oid);
  // 下层在锁内汇合两个信号并保留首个负错误，调用方须保留回复链。
  return io_ctx_impl->aio_notify(obj, c->pc, bl, timeout_ms, preplybl, NULL,
                                 NULL);
}

// 将聚合应答拆成已确认和超时两组观察者。
void librados::IoCtx::decode_notify_response(bufferlist &bl,
                                             std::vector<librados::notify_ack_t> *acks,
                                             std::vector<librados::notify_timeout_t> *timeouts)
{
  // 以客户端编号和观察句柄组成的二元组关联确认载荷。
  map<pair<uint64_t,uint64_t>,bufferlist> acked;
  // 未应答者只有身份信息，没有返回数据。
  set<pair<uint64_t,uint64_t>> missed;

  auto iter = bl.cbegin();
  // 按线格式先解码应答映射，再从同一位置继续解码超时集合。
  decode(acked, iter);
  decode(missed, iter);

  // 将每条应答及载荷追加到输出，不清除既有条目。
  for (auto &[who, payload] : acked) {
    acks->emplace_back(librados::notify_ack_t{who.first, who.second, payload});
  }
  // 逐一记录缺失的应答，便于区分部分超时与全部成功。
  for (auto &[notifier_id, cookie] : missed) {
    timeouts->emplace_back(librados::notify_timeout_t{notifier_id, cookie});
  }
}

// 用通知编号和观察句柄确认本次通知，并附带返回数据。
void librados::IoCtx::notify_ack(const std::string& o,
				 uint64_t notify_id, uint64_t handle,
				 bufferlist& bl)
{
  io_ctx_impl->notify_ack(o, notify_id, handle, bl);
}

// 同步列出目标对象的观察者。
int librados::IoCtx::list_watchers(const std::string& oid,
                                   std::list<obj_watch_t> *out_watchers)
{
  ObjectReadOperation op;
  int r;
  // 登记列表输出及独立的子操作返回码。
  op.list_watchers(out_watchers, &r);
  bufferlist bl;
  // 等待列表解码完成后再离开当前栈帧。
  int ret = operate(oid, &op, &bl);
  // 整笔读失败时优先返回该错误，否则返回列举结果。
  if (ret < 0)
    return ret;

  return r;
}

// 在快照目录视图中枚举对象快照。
int librados::IoCtx::list_snaps(const std::string& oid,
                                   snap_set_t *out_snaps)
{
  ObjectReadOperation op;
  int r;
  // 普通快照或当前版本都不能用于此查询，须先切换至 CEPH_SNAPDIR。
  if (io_ctx_impl->snap_seq != CEPH_SNAPDIR)
    return -EINVAL;
  // 将快照集合与解码状态绑定。
  op.list_snaps(out_snaps, &r);
  bufferlist bl;
  // 在已选择的快照目录上同步执行。
  int ret = operate(oid, &op, &bl);
  // 请求失败时跳过未必已填写的子操作状态。
  if (ret < 0)
    return ret;

  return r;
}

// 设置通知默认超时秒数，显式毫秒参数为零时采用它。
void librados::IoCtx::set_notify_timeout(uint32_t timeout)
{
  io_ctx_impl->set_notify_timeout(timeout);
}

// 提供对象大小和单次写入大小的字节估计。
int librados::IoCtx::set_alloc_hint(const std::string& o,
                                    uint64_t expected_object_size,
                                    uint64_t expected_write_size)
{
  object_t oid(o);
  // 简版接口不附带访问模式标志。
  return io_ctx_impl->set_alloc_hint(oid, expected_object_size,
                                     expected_write_size, 0);
}

// 将容量估计与分配策略标志一并提交。
int librados::IoCtx::set_alloc_hint2(const std::string& o,
				     uint64_t expected_object_size,
				     uint64_t expected_write_size,
				     uint32_t flags)
{
  object_t oid(o);
  // 两个大小分别描述整对象和单次写入，不代表立即分配的空间。
  return io_ctx_impl->set_alloc_hint(oid, expected_object_size,
                                     expected_write_size, flags);
}

// 保存预期版本，下一次调用 prepare_assert_ops 时取用并清零非零断言。
void librados::IoCtx::set_assert_version(uint64_t ver)
{
  io_ctx_impl->set_assert_version(ver);
}

// 指定后续对象放置计算所用的定位键。
void librados::IoCtx::locator_set_key(const string& key)
{
  // 修改共享定位符，普通复制得到的 IoCtx 也会看到该变化。
  io_ctx_impl->oloc.key = key;
}

// 选择池内的对象命名空间，相同对象名可分属不同空间。
void librados::IoCtx::set_namespace(const string& nspace)
{
  // 后续请求从定位符取得命名空间，空串选择默认空间。
  io_ctx_impl->oloc.nspace = nspace;
}

// 返回当前命名空间的字符串副本。
std::string librados::IoCtx::get_namespace() const
{
  return io_ctx_impl->oloc.nspace;
}

// 读取上下文绑定的池编号。
int64_t librados::IoCtx::get_id()
{
  return io_ctx_impl->get_id();
}

// 查询对象在哈希空间中的位置。
uint32_t librados::IoCtx::get_object_hash_position(const std::string& oid)
{
  uint32_t hash;
  // 根据当前池和对象定位信息计算哈希。
  int r = io_ctx_impl->get_object_hash_position(oid, &hash);
  // 旧接口把错误折成零，与合法零位置无法区分。
  if (r < 0)
    hash = 0;
  return hash;
}

// 查询对象所属 PG 的哈希位置。
uint32_t librados::IoCtx::get_object_pg_hash_position(const std::string& oid)
{
  uint32_t hash;
  // 将对象映射到 PG 后取其位置。
  int r = io_ctx_impl->get_object_pg_hash_position(oid, &hash);
  // 映射失败也返回零，需要区分时使用带输出参数的版本。
  if (r < 0)
    hash = 0;
  return hash;
}

// 将对象哈希值写入输出参数，保留计算错误码。
int librados::IoCtx::get_object_hash_position2(
    const std::string& oid, uint32_t *hash_position)
{
  return io_ctx_impl->get_object_hash_position(oid, hash_position);
}

// 将 PG 哈希位置与查询状态分开返回。
int librados::IoCtx::get_object_pg_hash_position2(
    const std::string& oid, uint32_t *pg_hash_position)
{
  return io_ctx_impl->get_object_pg_hash_position(oid, pg_hash_position);
}

// 借用当前客户端的配置上下文，不增加独立引用。
librados::config_t librados::IoCtx::cct()
{
  return (config_t)io_ctx_impl->client->cct;
}

// 接管传入的实现指针，构造过程不额外增加引用。
librados::IoCtx::IoCtx(IoCtxImpl *io_ctx_impl_)
  : io_ctx_impl(io_ctx_impl_)
{
}

// 设置后续操作在空间满时仍尝试提交的标志。
void librados::IoCtx::set_osdmap_full_try()
{
  io_ctx_impl->extra_op_flags |= CEPH_OSD_FLAG_FULL_TRY;
}

// 只清除 FULL_TRY 位，保留其他操作策略。
void librados::IoCtx::unset_osdmap_full_try()
{
  io_ctx_impl->extra_op_flags &= ~CEPH_OSD_FLAG_FULL_TRY;
}

// 池级查询读取的就是上下文共享的 FULL_TRY 位。
bool librados::IoCtx::get_pool_full_try()
{
  return (io_ctx_impl->extra_op_flags & CEPH_OSD_FLAG_FULL_TRY) != 0;
}

// 池级设置与旧 osdmap 接口修改同一位，不会累加次数。
void librados::IoCtx::set_pool_full_try()
{
  io_ctx_impl->extra_op_flags |= CEPH_OSD_FLAG_FULL_TRY;
}

// 通过任一对应接口清除此位都会取消后续请求的尝试策略。
void librados::IoCtx::unset_pool_full_try()
{
  io_ctx_impl->extra_op_flags &= ~CEPH_OSD_FLAG_FULL_TRY;
}

///////////////////////////// Rados //////////////////////////////
// 通过 C 接口读取当前库的版本三元组。
void librados::Rados::version(int *major, int *minor, int *extra)
{
  rados_version(major, minor, extra);
}

// 默认构造尚未创建客户端，也未建立连接。
librados::Rados::Rados() : client(NULL)
{
}

// 从有效池上下文取得同一客户端的共享引用。
librados::Rados::Rados(IoCtx &ioctx)
{
  client = ioctx.io_ctx_impl->client;
  // 必须已有客户端，才能为新的集群句柄增引用。
  ceph_assert(client != NULL);
  client->get();
}

// 析构时沿统一关闭路径归还客户端引用。
librados::Rados::~Rados()
{
  shutdown();
}

// 将已有 C 集群句柄转换为共享客户端的 C++ 包装。
void librados::Rados::from_rados_t(rados_t cluster, Rados &rados) {
  // 若目标已绑定客户端，先交还原引用。
  if (rados.client) {
    rados.client->put();
  }
  rados.client = static_cast<RadosClient*>(cluster);
  // 只有非空 C 句柄才需要为新包装获取引用。
  if (rados.client) {
    rados.client->get();
  }
}

// 使用客户端标识创建句柄，连接集群另由 connect 发起。
int librados::Rados::init(const char * const id)
{
  return rados_create((rados_t *)&client, id);
}

// 显式指定实体名、集群名和初始化标志。
int librados::Rados::init2(const char * const name,
			   const char * const clustername, uint64_t flags)
{
  // 调用 C 接口时集群名排在实体名之前。
  return rados_create2((rados_t *)&client, clustername, name, flags);
}

// 复用已有配置上下文初始化客户端。
int librados::Rados::init_with_context(config_t cct_)
{
  return rados_create_with_context((rados_t *)&client, (rados_config_t)cct_);
}

// 在初始化和配置完成后发起连接，向调用方传播连接错误。
int librados::Rados::connect()
{
  return client->connect();
}

void librados::Rados::set_objecter_admin_socket_name(std::string name)
{
  client->set_objecter_admin_socket_name(std::move(name));
}

// 借用集群客户端持有的配置上下文。
librados::config_t librados::Rados::cct()
{
  return (config_t)client->cct;
}

// 等待先前已排队的观察回调执行完毕。
int librados::Rados::watch_flush()
{
  // 缺少客户端时无法等待观察队列，直接报参数错误。
  if (!client)
    return -EINVAL;
  // 通过客户端协调观察回调收尾，再回收回调使用的资源。
  return client->watch_flush();
}

// 异步等待先前的观察回调结束。
int librados::Rados::aio_watch_flush(AioCompletion *c)
{
  // 客户端尚未创建时不会安排完成通知。
  if (!client)
    return -EINVAL;
  // 把等待结果交给传入的内部完成对象。
  return client->async_watch_flush(c->pc);
}

// 归还集群句柄引用，由最后一个持有者关闭客户端。
void librados::Rados::shutdown()
{
  // 尚未初始化或已置空的句柄无需关闭。
  if (!client)
    return;
  // 仅当减引用表明没有其他持有者时才进入销毁分支。
  if (client->put()) {
    // 先停止客户端，再释放对象并清空本句柄指针。
    client->shutdown();
    delete client;
    client = NULL;
  }
}

// 取得客户端在集群中的实例标识。
uint64_t librados::Rados::get_instance_id()
{
  return client->get_instance_id();
}

// 查询集群要求的最低 OSD 版本。
int librados::Rados::get_min_compatible_osd(int8_t* require_osd_release)
{
  return client->get_min_compatible_osd(require_osd_release);
}

// 分别返回兼容的客户端版本和显式要求的最低版本。
int librados::Rados::get_min_compatible_client(int8_t* min_compat_client,
                                               int8_t* require_min_compat_client)
{
  return client->get_min_compatible_client(min_compat_client,
                                           require_min_compat_client);
}

// 通过 C 接口把配置文件读入当前客户端上下文。
int librados::Rados::conf_read_file(const char * const path) const
{
  return rados_conf_read_file((rados_t)client, path);
}

// 把参数数组中可识别的 Ceph 选项应用到客户端。
int librados::Rados::conf_parse_argv(int argc, const char ** argv) const
{
  return rados_conf_parse_argv((rados_t)client, argc, argv);
}

// 解析配置选项并把未消费的参数交还调用方。
int librados::Rados::conf_parse_argv_remainder(int argc, const char ** argv,
					       const char ** remargv) const
{
  return rados_conf_parse_argv_remainder((rados_t)client, argc, argv, remargv);
}

// 从指定环境变量读取客户端选项。
int librados::Rados::conf_parse_env(const char *name) const
{
  return rados_conf_parse_env((rados_t)client, name);
}

// 按配置项名称写入字符串值，返回底层校验状态。
int librados::Rados::conf_set(const char *option, const char *value)
{
  return rados_conf_set((rados_t)client, option, value);
}

// 将配置服务返回的临时字符缓冲转换为调用方字符串。
int librados::Rados::conf_get(const char *option, std::string &val)
{
  char *str = NULL;
  const auto& conf = client->cct->_conf;
  // 长度传负一让配置接口为返回值准备空间。
  int ret = conf.get_val(option, &str, -1);
  // 查询失败也释放可能分配的缓冲，保留原输出字符串。
  if (ret) {
    free(str);
    return ret;
  }
  // 先复制内容再释放底层分配的字符数组。
  val = str;
  free(str);
  return 0;
}

int librados::Rados::service_daemon_register(
  const std::string& service,  ///< service name (e.g., 'rgw')
  const std::string& name,     ///< daemon name (e.g., 'gwfoo')
  const std::map<std::string,std::string>& metadata) ///< static metadata about daemon
{
  return client->service_daemon_register(service, name, metadata);
}

int librados::Rados::service_daemon_update_status(
  std::map<std::string,std::string>&& status)
{
  return client->service_daemon_update_status(std::move(status));
}

// 根据池名同步创建存储池。
int librados::Rados::pool_create(const char *name)
{
  string str(name);
  return client->pool_create(str);
}

// 旧接口只接受默认所有者编号。
int librados::Rados::pool_create(const char *name, uint64_t auid)
{
  // 非默认编号在本地被拒绝，不发建池请求。
  if (auid != CEPH_AUTH_UID_DEFAULT) {
    return -EINVAL;
  }
  string str(name);
  // 校验通过后按普通无所有者参数的路径建池。
  return client->pool_create(str);
}

// 兼容同时指定所有者和 CRUSH 规则的建池接口。
int librados::Rados::pool_create(const char *name, uint64_t auid, __u8 crush_rule)
{
  // 显式选择规则也不能绕过默认所有者限制。
  if (auid != CEPH_AUTH_UID_DEFAULT) {
    return -EINVAL;
  }
  string str(name);
  // 仅把池名和数据放置规则交给客户端。
  return client->pool_create(str, crush_rule);
}

// 按指定的 CRUSH 规则创建存储池。
int librados::Rados::pool_create_with_rule(const char *name, __u8 crush_rule)
{
  string str(name);
  return client->pool_create(str, crush_rule);
}

// 异步建池使用专用池完成对象，执行状态需另行获取。
int librados::Rados::pool_create_async(const char *name, PoolAsyncCompletion *c)
{
  string str(name);
  return client->pool_create_async(str, c->pc);
}

// 带旧所有者参数异步建池。
int librados::Rados::pool_create_async(const char *name, uint64_t auid, PoolAsyncCompletion *c)
{
  // 无效所有者同步返回错误，不会触发池完成通知。
  if (auid != CEPH_AUTH_UID_DEFAULT) {
    return -EINVAL;
  }
  string str(name);
  // 通过校验后移交池操作的完成句柄。
  return client->pool_create_async(str, c->pc);
}

// 带放置规则和旧所有者参数异步建池。
int librados::Rados::pool_create_async(const char *name, uint64_t auid, __u8 crush_rule,
				       PoolAsyncCompletion *c)
{
  // 所有者非默认则在移交完成对象前拒绝。
  if (auid != CEPH_AUTH_UID_DEFAULT) {
    return -EINVAL;
  }
  string str(name);
  // 将规则编号和完成对象交给同一次建池请求。
  return client->pool_create_async(str, c->pc, crush_rule);
}

// 使用显式 CRUSH 规则异步建池，无需提供旧所有者编号。
int librados::Rados::pool_create_with_rule_async(
  const char *name, __u8 crush_rule,
  PoolAsyncCompletion *c)
{
  string str(name);
  return client->pool_create_async(str, c->pc, crush_rule);
}

// 从给定池编号查询分层关系中的基础池。
int librados::Rados::pool_get_base_tier(int64_t pool_id, int64_t* base_tier)
{
  tracepoint(librados, rados_pool_get_base_tier_enter, (rados_t)client, pool_id);
  // 由客户端查找基础层，返回码报告能否使用输出编号。
  int retval = client->pool_get_base_tier(pool_id, base_tier);
  tracepoint(librados, rados_pool_get_base_tier_exit, retval, *base_tier);
  return retval;
}

// 按名称同步删除存储池。
int librados::Rados::pool_delete(const char *name)
{
  return client->pool_delete(name);
}

// 异步删除池，最终结果由池完成对象发布。
int librados::Rados::pool_delete_async(const char *name, PoolAsyncCompletion *c)
{
  return client->pool_delete_async(name, c->pc);
}

// 将带编号的池列表转换成仅含池名的旧接口结果。
int librados::Rados::pool_list(std::list<std::string>& v)
{
  std::list<std::pair<int64_t, std::string> > pools;
  // 先在局部列表接收完整的编号与名称。
  int r = client->pool_list(pools);
  // 查询失败直接返回，不清空调用方的列表。
  if (r < 0) {
    return r;
  }

  // 查询成功后才替换原输出。
  v.clear();
  // 按底层返回顺序提取每一项的名称。
  for (std::list<std::pair<int64_t, std::string> >::iterator it = pools.begin();
       it != pools.end(); ++it) {
    v.push_back(it->second);
  }
  return 0;
}

// 新接口同时保留池编号和名称。
int librados::Rados::pool_list2(std::list<std::pair<int64_t, std::string> >& v)
{
  return client->pool_list(v);
}

// 将池名解析为池编号，负值表示查找失败。
int64_t librados::Rados::pool_lookup(const char *name)
{
  return client->lookup_pool(name);
}

// 按编号反查池名，并允许等待最新的 OSDMap。
int librados::Rados::pool_reverse_lookup(int64_t id, std::string *name)
{
  return client->pool_get_name(id, name, true);
}

// 向监视器发送命令，二进制结果和状态文本分别接收。
int librados::Rados::mon_command(std::string&& cmd, bufferlist&& inbl,
				 bufferlist *outbl, string *outs)
{
  return client->mon_command({std::move(cmd)}, std::move(inbl), outbl, outs);
}

// 按 OSD 编号定向发送命令和输入数据。
int librados::Rados::osd_command(int osdid, std::string&& cmd, bufferlist&& inbl,
                                 bufferlist *outbl, std::string *outs)
{
  return client->osd_command(osdid, {std::move(cmd)}, std::move(inbl), outbl, outs);
}

// 将命令与输入链交给管理器客户端。
int librados::Rados::mgr_command(std::string&& cmd, bufferlist&& inbl,
                                 bufferlist *outbl, std::string *outs)
{
  return client->mgr_command({std::move(cmd)}, std::move(inbl), outbl, outs);
}



// 向指定归置组发送命令。
int librados::Rados::pg_command(const char *pgstr, std::string&& cmd, bufferlist&& inbl,
                                bufferlist *outbl, std::string *outs)
{
  vector<string> cmdvec;
  // 将单条命令放入客户端要求的命令向量。
  cmdvec.push_back(cmd);

  pg_t pgid;
  // 无法解析归置组编号时直接报错，不提交命令。
  if (!pgid.parse(pgstr))
    return -EINVAL;

  // 将命令和输入链转交给按 PG 路由的客户端路径。
  return client->pg_command(pgid, std::move(cmdvec), std::move(inbl), outbl, outs);
}

// 通过池名创建可提交对象操作的 I/O 上下文。
int librados::Rados::ioctx_create(const char *name, IoCtx &io)
{
  rados_ioctx_t p;
  // 先用临时 C 句柄接收新实现。
  int ret = rados_ioctx_create((rados_t)client, name, &p);
  // 建立失败则保留原有 IoCtx，调用方仍可使用原绑定。
  if (ret)
    return ret;
  // 新句柄有效后才关闭旧绑定并接管新引用。
  io.close();
  io.io_ctx_impl = (IoCtxImpl*)p;
  return 0;
}

// 已知池编号时直接按编号建立上下文。
int librados::Rados::ioctx_create2(int64_t pool_id, IoCtx &io)
{
  rados_ioctx_t p;
  // 在局部变量中接收新句柄，避免提前覆盖调用方状态。
  int ret = rados_ioctx_create2((rados_t)client, pool_id, &p);
  // 池编号查找失败时不改变传入的 io。
  if (ret)
    return ret;
  // 成功后释放旧上下文并接管 C 接口返回的引用。
  io.close();
  io.io_ctx_impl = (IoCtxImpl*)p;
  return 0;
}

void librados::Rados::test_blocklist_self(bool set)
{
  client->blocklist_self(set);
}

int librados::Rados::get_pool_stats(std::list<string>& v,
				    stats_map& result)
{
  map<string,::pool_stat_t> rawresult;
  bool per_pool = false;
  int r = client->get_pool_stats(v, &rawresult, &per_pool);
  for (map<string,::pool_stat_t>::iterator p = rawresult.begin();
       p != rawresult.end();
       ++p) {
    pool_stat_t& pv = result[p->first];
    auto& pstat = p->second;
    store_statfs_t &statfs = pstat.store_stats;
    uint64_t allocated_bytes = pstat.get_allocated_data_bytes(per_pool) +
      pstat.get_allocated_omap_bytes(per_pool);
    // FIXME: raw_used_rate is unknown hence use 1.0 here
    // meaning we keep net amount aggregated over all replicas
    // Not a big deal so far since this field isn't exposed
    uint64_t user_bytes = pstat.get_user_data_bytes(1.0, per_pool) +
      pstat.get_user_omap_bytes(1.0, per_pool);

    object_stat_sum_t *sum = &p->second.stats.sum;
    pv.num_kb = shift_round_up(allocated_bytes, 10);
    pv.num_bytes = allocated_bytes;
    pv.num_objects = sum->num_objects;
    pv.num_object_clones = sum->num_object_clones;
    pv.num_object_copies = sum->num_object_copies;
    pv.num_objects_missing_on_primary = sum->num_objects_missing_on_primary;
    pv.num_objects_unfound = sum->num_objects_unfound;
    pv.num_objects_degraded = sum->num_objects_degraded;
    pv.num_rd = sum->num_rd;
    pv.num_rd_kb = sum->num_rd_kb;
    pv.num_wr = sum->num_wr;
    pv.num_wr_kb = sum->num_wr_kb;
    pv.num_user_bytes = user_bytes;
    pv.compressed_bytes_orig = statfs.data_compressed_original;
    pv.compressed_bytes = statfs.data_compressed;
    pv.compressed_bytes_alloc = statfs.data_compressed_allocated;
  }
  return r;
}

int librados::Rados::get_pool_stats(std::list<string>& v,
				    std::map<string, stats_map>& result)
{
  stats_map m;
  int r = get_pool_stats(v, m);
  if (r < 0)
    return r;
  for (map<string,pool_stat_t>::iterator p = m.begin();
       p != m.end();
       ++p) {
    result[p->first][string()] = p->second;
  }
  return r;
}

int librados::Rados::get_pool_stats(std::list<string>& v,
				    string& category, // unused
				    std::map<string, stats_map>& result)
{
  return -EOPNOTSUPP;
}

// deprecated, use pool_is_in_selfmanaged_snaps_mode() instead
// 旧布尔接口只把正值视为启用了自管理快照，查询错误也会得到假。
bool librados::Rados::get_pool_is_selfmanaged_snaps_mode(const std::string& pool)
{
  // errors are ignored, prone to false negative results
  return client->pool_is_in_selfmanaged_snaps_mode(pool) > 0;
}

// 保留查询错误码，允许区分未启用和查询失败。
int librados::Rados::pool_is_in_selfmanaged_snaps_mode(const std::string& pool)
{
  return client->pool_is_in_selfmanaged_snaps_mode(pool);
}

int librados::Rados::cluster_stat(cluster_stat_t& result)
{
  ceph_statfs stats;
  int r = client->get_fs_stats(stats);
  result.kb = stats.kb;
  result.kb_used = stats.kb_used;
  result.kb_avail = stats.kb_avail;
  result.num_objects = stats.num_objects;
  return r;
}

// 读取用于标识当前集群的文件系统标识符。
int librados::Rados::cluster_fsid(string *fsid)
{
  return client->get_fsid(fsid);
}

namespace librados {
  struct PlacementGroupImpl {
    pg_t pgid;
  };

  PlacementGroup::PlacementGroup()
    : impl{new PlacementGroupImpl}
  {}

  PlacementGroup::PlacementGroup(const PlacementGroup& pg)
    : impl{new PlacementGroupImpl}
  {
    impl->pgid = pg.impl->pgid;
  }

  PlacementGroup::~PlacementGroup()
  {}

  bool PlacementGroup::parse(const char* s)
  {
    return impl->pgid.parse(s);
  }
}

std::ostream& librados::operator<<(std::ostream& out,
				   const librados::PlacementGroup& pg)
{
  return out << pg.impl->pgid;
}

int librados::Rados::get_inconsistent_pgs(int64_t pool_id,
					  std::vector<PlacementGroup>* pgs)
{
  std::vector<string> pgids;
  if (auto ret = client->get_inconsistent_pgs(pool_id, &pgids); ret) {
    return ret;
  }
  for (const auto& pgid : pgids) {
    librados::PlacementGroup pg;
    if (!pg.parse(pgid.c_str())) {
      return -EINVAL;
    }
    pgs->emplace_back(pg);
  }
  return 0;
}

int librados::Rados::get_inconsistent_objects(const PlacementGroup& pg,
					      const object_id_t &start_after,
					      unsigned max_return,
					      AioCompletion *c,
					      std::vector<inconsistent_obj_t>* objects,
					      uint32_t* interval)
{
  IoCtx ioctx;
  const pg_t pgid = pg.impl->pgid;
  int r = ioctx_create2(pgid.pool(), ioctx);
  if (r < 0) {
    return r;
  }

  return ioctx.io_ctx_impl->get_inconsistent_objects(pgid,
						     start_after,
						     max_return,
						     c->pc,
						     objects,
						     interval);
}

int librados::Rados::get_inconsistent_snapsets(const PlacementGroup& pg,
					       const object_id_t &start_after,
					       unsigned max_return,
					       AioCompletion *c,
					       std::vector<inconsistent_snapset_t>* snapsets,
					       uint32_t* interval)
{
  IoCtx ioctx;
  const pg_t pgid = pg.impl->pgid;
  int r = ioctx_create2(pgid.pool(), ioctx);
  if (r < 0) {
    return r;
  }

  return ioctx.io_ctx_impl->get_inconsistent_snapsets(pgid,
						      start_after,
						      max_return,
						      c->pc,
						      snapsets,
						      interval);
}

// 等待客户端取得最新的 OSDMap 后再按新映射操作。
int librados::Rados::wait_for_latest_osdmap()
{
  return client->wait_for_latest_osdmap();
}

// 按客户端地址申请加入阻止列表，过期时长以秒计。
int librados::Rados::blocklist_add(const std::string& client_address,
				   uint32_t expire_seconds)
{
  return client->blocklist_add(client_address, expire_seconds);
}

// 获取当前客户端公布的地址集合字符串。
std::string librados::Rados::get_addrs() const {
  return client->get_addrs();
}

// 为异步池操作创建独立的完成状态。
librados::PoolAsyncCompletion *librados::Rados::pool_async_create_completion()
{
  PoolAsyncCompletionImpl *c = new PoolAsyncCompletionImpl;
  // 调用方持有返回的包装，使用完毕后通过 release 释放。
  return new PoolAsyncCompletion(c);
}

// 为一次对象异步请求分配尚未完成的内部状态。
librados::AioCompletion *librados::Rados::aio_create_completion()
{
  // 初始引用由包装持有，请求提交后完成上下文另取引用。
  AioCompletionImpl *c = new AioCompletionImpl;
  return new AioCompletion(c);
}

// 创建同时支持普通和 safe 回调的兼容完成对象。
librados::AioCompletion *librados::Rados::aio_create_completion(void *cb_arg,
								callback_t cb_complete,
								callback_t cb_safe)
{
  AioCompletionImpl *c;
  // 通过 C 工厂登记两个可选回调，它们共用同一参数。
  int r = rados_aio_create_completion(cb_arg, cb_complete, cb_safe, (void**)&c);
  // 仅在工厂成功后才将内部指针封装返回。
  ceph_assert(r == 0);
  return new AioCompletion(c);
}

// 创建只登记普通完成回调的对象。
librados::AioCompletion *librados::Rados::aio_create_completion(void *cb_arg,
								callback_t cb_complete)
{
  AioCompletionImpl *c;
  // C 工厂只设置非空回调，传入的参数由调用方保证有效期。
  int r = rados_aio_create_completion2(cb_arg, cb_complete, (void**)&c);
  // 确认创建成功后移交包装，创建本身没有提交 I/O。
  ceph_assert(r == 0);
  return new AioCompletion(c);
}

// 为复合操作分配独立的子操作列表与修改时间存储。
librados::ObjectOperation::ObjectOperation() : impl(new ObjectOperationImpl) {}

// 移动构造整体接管已组装的操作和输出登记。
librados::ObjectOperation::ObjectOperation(ObjectOperation&& rhs)
  : impl(rhs.impl) {
  // 置空源指针，避免两个包装析构时重复释放。
  rhs.impl = nullptr;
}

// 移动赋值用源操作序列替换目标原有内容。
librados::ObjectOperation&
librados::ObjectOperation::operator =(ObjectOperation&& rhs) {
  // 先丢弃目标原实现，再接管源指针。
  delete impl;
  impl = rhs.impl;
  // 转移后源包装不再拥有可提交的操作实现。
  rhs.impl = nullptr;
  return *this;
}

// 释放尚由包装持有的操作描述，析构本身不会提交请求。
librados::ObjectOperation::~ObjectOperation() {
  delete impl;
}

///////////////////////////// ListObject //////////////////////////////
// 尚未取到枚举项时不分配对象信息。
librados::ListObject::ListObject() : impl(NULL)
{
}

// 接管传入的枚举项实现，析构时由本对象释放。
librados::ListObject::ListObject(librados::ListObjectImpl *i): impl(i)
{
}

// 为枚举项建立独立副本，原迭代器推进后仍可读取。
librados::ListObject::ListObject(const ListObject& rhs)
{
  // 未初始化的枚举项在副本中同样为空。
  if (rhs.impl == NULL) {
    impl = NULL;
    return;
  }
  // 复制对象名、命名空间和定位键的存储。
  impl = new ListObjectImpl();
  *impl = *(rhs.impl);
}

// 赋值时复用目标已有的枚举项存储。
librados::ListObject& librados::ListObject::operator=(const ListObject& rhs)
{
  // 源为空时清理目标旧数据并恢复空状态。
  if (rhs.impl == NULL) {
    delete impl;
    impl = NULL;
    return *this;
  }
  // 只有目标尚未分配时才创建新实现。
  if (impl == NULL)
    impl = new ListObjectImpl();
  // 复制字段值，避免共享可被迭代器改写的实现。
  *impl = *(rhs.impl);
  return *this;
}

// 释放枚举项拥有的字段存储。
librados::ListObject::~ListObject()
{
  // 空枚举项没有需要回收的实现。
  if (impl)
    delete impl;
  impl = NULL;
}

// 借用当前项的命名空间字符串。
const std::string& librados::ListObject::get_nspace() const
{
  return impl->get_nspace();
}

// 返回对象名引用，需要跨迭代保存时应复制内容。
const std::string& librados::ListObject::get_oid() const
{
  return impl->get_oid();
}

// 借用当前项的定位键，空串表示没有单独的键值。
const std::string& librados::ListObject::get_locator() const
{
  return impl->get_locator();
}

std::ostream& librados::operator<<(std::ostream& out, const librados::ListObject& lop)
{
  out << *(lop.impl);
  return out;
}

// 默认游标持有一个可写入枚举边界的对象位置。
librados::ObjectCursor::ObjectCursor()
{
  c_cursor = (rados_object_list_cursor)new hobject_t();
}

// 将不透明游标还原为内部类型后释放其存储。
librados::ObjectCursor::~ObjectCursor()
{
  hobject_t *h = (hobject_t *)c_cursor;
  delete h;
}

// 从 C 游标构造独立副本，原句柄仍归原持有者。
librados::ObjectCursor::ObjectCursor(rados_object_list_cursor c)
{
  // 空句柄保持为空，不尝试解引用。
  if (!c) {
    c_cursor = nullptr;
  } else {
    // 非空时复制位置值，双方可独立销毁。
    c_cursor = (rados_object_list_cursor)new hobject_t(*(hobject_t *)c);
  }
}

// 游标赋值复制源位置，此处直接覆盖原指针。
librados::ObjectCursor& librados::ObjectCursor::operator=(const librados::ObjectCursor& rhs)
{
  // 这里没有像 set 那样先释放旧位置，对已有存储的目标赋值需留意原指针的生存期。
  // 有效位置另行分配副本，空源则将目标置空。
  if (rhs.c_cursor != nullptr) {
    hobject_t *h = (hobject_t*)rhs.c_cursor;
    c_cursor = (rados_object_list_cursor)(new hobject_t(*h));
  } else {
    c_cursor = nullptr;
  }
  return *this;
}

// 使用内部对象顺序比较游标，避免按指针地址排序。
bool librados::ObjectCursor::operator<(const librados::ObjectCursor &rhs) const
{
  // 两侧的空游标均按默认对象位置参与比较。
  const hobject_t lhs_hobj = (c_cursor == nullptr) ? hobject_t() : *((hobject_t*)c_cursor);
  const hobject_t rhs_hobj = (rhs.c_cursor == nullptr) ? hobject_t() : *((hobject_t*)(rhs.c_cursor));
  return lhs_hobj < rhs_hobj;
}

// 判断两个游标是否表示同一个枚举位置。
bool librados::ObjectCursor::operator==(const librados::ObjectCursor &rhs) const
{
  // 将空位置归一为默认值后再比较对象标识。
  const hobject_t lhs_hobj = (c_cursor == nullptr) ? hobject_t() : *((hobject_t*)c_cursor);
  const hobject_t rhs_hobj = (rhs.c_cursor == nullptr) ? hobject_t() : *((hobject_t*)(rhs.c_cursor));
  return cmp(lhs_hobj, rhs_hobj) == 0;
}
// 复制构造沿用赋值路径复制内部位置。
librados::ObjectCursor::ObjectCursor(const librados::ObjectCursor &rhs)
{
  *this = rhs;
}

// 从 Objecter 取得整个枚举范围的起始位置。
librados::ObjectCursor librados::IoCtx::object_list_begin()
{
  hobject_t *h = new hobject_t(io_ctx_impl->objecter->enumerate_objects_begin());
  ObjectCursor oc;
  // 通过 set 释放默认位置并接管新分配的边界。
  oc.set((rados_object_list_cursor)h);
  return oc;
}


// 将 Objecter 的枚举结束标记封装成游标。
librados::ObjectCursor librados::IoCtx::object_list_end()
{
  hobject_t *h = new hobject_t(io_ctx_impl->objecter->enumerate_objects_end());
  librados::ObjectCursor oc;
  // 把结束位置的所有权转给返回的对象。
  oc.set((rados_object_list_cursor)h);
  return oc;
}


// 以接管方式替换游标，传入位置须与旧存储分离。
void librados::ObjectCursor::set(rados_object_list_cursor c)
{
  // 先删除旧对象，再保存新句柄供析构时释放。
  delete (hobject_t*)c_cursor;
  c_cursor = c;
}

// 将有效游标序列化为可保存的文本。
string librados::ObjectCursor::to_str() const
{
  stringstream ss;
  ss << *(hobject_t *)c_cursor;
  return ss.str();
}

// 将保存的文本解析回已有的游标存储。
bool librados::ObjectCursor::from_str(const string& s)
{
  // 空串表示恢复默认起点，直接重置并报告成功。
  if (s.empty()) {
    *(hobject_t *)c_cursor = hobject_t();
    return true;
  }
  // 非空字符串由内部对象标识解析器判断是否合法。
  return ((hobject_t *)c_cursor)->parse(s);
}

CEPH_RADOS_API std::ostream& librados::operator<<(std::ostream& os, const librados::ObjectCursor& oc)
{
  if (oc.c_cursor) {
    os << *(hobject_t *)oc.c_cursor;
  } else {
    os << hobject_t();
  }
  return os;
}

// 通过最大对象标记识别完整枚举的终点。
bool librados::IoCtx::object_list_is_end(const ObjectCursor &oc)
{
  hobject_t *h = (hobject_t *)oc.c_cursor;
  return h->is_max();
}

// 在给定游标范围内同步取得一页对象及下一次扫描位置。
int librados::IoCtx::object_list(const ObjectCursor &start,
                const ObjectCursor &finish,
                const size_t result_item_count,
                const bufferlist &filter,
                std::vector<ObjectItem> *result,
                ObjectCursor *next)
{
  // 调用方必须同时提供结果容器和续扫游标。
  ceph_assert(result != nullptr);
  ceph_assert(next != nullptr);
  // 先清空旧页，本次失败也不会保留上次的对象。
  result->clear();

  // 等待器把异步返回的错误、对象列表和下一位置一起带回当前线程。
  ceph::async::waiter<boost::system::error_code,
		      std::vector<librados::ListObjectImpl>,
		      hobject_t>  w;
  // 按池、命名空间和游标边界枚举，数量限制以对象为单位。
  io_ctx_impl->objecter->enumerate_objects<librados::ListObjectImpl>(
      io_ctx_impl->poolid,
      io_ctx_impl->oloc.nspace,
      *((hobject_t*)start.c_cursor),
      *((hobject_t*)finish.c_cursor),
      result_item_count,
      filter,
      w);

  // 等待本页返回后才能决定续扫位置。
  auto [ec, obj_result, next_hash] = w.wait();
  // 失败时把 next 置为终点并返回负错误码，重试需保留原起点。
  if (ec) {
    next->set((rados_object_list_cursor)(new hobject_t(hobject_t::get_max())));
    return ceph::from_error_code(ec);
  }

  // 成功后采用底层给出的下一位置，不能从本页数量猜测是否结束。
  next->set((rados_object_list_cursor)(new hobject_t(next_hash)));

  // 逐项转换为公开结果，保留区分同名对象所需的命名空间和定位键。
  for (auto i = obj_result.begin();
       i != obj_result.end(); ++i) {
    ObjectItem oi;
    oi.oid = i->oid;
    oi.nspace = i->nspace;
    oi.locator = i->locator;
    result->push_back(oi);
  }

  // 返回实际对象数，后续扫描使用 next。
  return obj_result.size();
}

// 将枚举范围分成 m 份并计算从零开始的第 n 份边界。
void librados::IoCtx::object_list_slice(
    const ObjectCursor start,
    const ObjectCursor finish,
    const size_t n,
    const size_t m,
    ObjectCursor *split_start,
    ObjectCursor *split_finish)
{
  // 两端都需要可写游标，调用方应保证 m 非零且 n 小于 m。
  ceph_assert(split_start != nullptr);
  ceph_assert(split_finish != nullptr);

  // 底层按反转位序后的哈希范围切分，不保证各份对象数相同。
  io_ctx_impl->object_list_slice(
      *((hobject_t*)(start.c_cursor)),
      *((hobject_t*)(finish.c_cursor)),
      n,
      m,
      (hobject_t*)(split_start->c_cursor),
      (hobject_t*)(split_finish->c_cursor));
}

// 在当前池上启用指定应用，是否强制由调用方选择。
int librados::IoCtx::application_enable(const std::string& app_name,
                                        bool force)
{
  return io_ctx_impl->application_enable(app_name, force);
}

// 通过池完成对象异步启用应用。
int librados::IoCtx::application_enable_async(const std::string& app_name,
                                              bool force,
                                              PoolAsyncCompletion *c)
{
  // 将应用名和强制选项交给实现层，最终状态通过 c 取得。
  io_ctx_impl->application_enable_async(app_name, force, c->pc);
  // 此处固定返回零，不能据此认定应用已启用。
  return 0;
}

// 查询当前池已登记的应用名称集合。
int librados::IoCtx::application_list(std::set<std::string> *app_names)
{
  return io_ctx_impl->application_list(app_names);
}

// 在指定应用下按键获取池级元数据。
int librados::IoCtx::application_metadata_get(const std::string& app_name,
                                              const std::string &key,
                                              std::string* value)
{
  return io_ctx_impl->application_metadata_get(app_name, key, value);
}

// 设置应用范围内的元数据键值，不修改对象的 OMAP。
int librados::IoCtx::application_metadata_set(const std::string& app_name,
                                              const std::string &key,
                                              const std::string& value)
{
  return io_ctx_impl->application_metadata_set(app_name, key, value);
}

// 删除指定应用中的单个元数据键。
int librados::IoCtx::application_metadata_remove(const std::string& app_name,
                                                 const std::string &key)
{
  return io_ctx_impl->application_metadata_remove(app_name, key);
}

// 读取该应用在当前池上的全部元数据键值。
int librados::IoCtx::application_metadata_list(const std::string& app_name,
                                               std::map<std::string, std::string> *values)
{
  return io_ctx_impl->application_metadata_list(app_name, values);
}

// 控制后续读是否省略版本回填，启用时实现层以最大版本值作占位。
void librados::IoCtx::set_no_version_on_read(bool value)
{
  io_ctx_impl->set_no_version_on_read(value);
}
