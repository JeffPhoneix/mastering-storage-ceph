// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "cls/user/cls_user_client.h"
#include "include/rados/librados.hpp"

using std::list;
using std::string;

using ceph::bufferlist;
using ceph::real_clock;

using librados::IoCtx;
using librados::ObjectOperationCompletion;
using librados::ObjectReadOperation;
using namespace cls::user;

// 构造批量桶更新子操作，目标目录和提交时机由 RGW 决定。
void cls_user_set_buckets(librados::ObjectWriteOperation& op, list<cls_user_bucket_entry>& entries, bool add)
{
  bufferlist in;
  cls_user_set_buckets_op call;
  // 复制整批快照，后续编码不再借用调用方列表。
  call.entries = entries;
  // 添加允许补建目录项，纯统计更新跳过已经删除的桶。
  call.add = add;
  // 记录组装请求时的客户端时刻，供服务端推进最近更新时间。
  call.time = real_clock::now();
  // 将条目、模式和时间按约定顺序打包。
  encode(call, in);
  // 这里只追加类调用，外层仍须对目标对象执行操作。
  op.exec(method::set_buckets_info, in);
}

// 构造独立的全量同步完成通知。
void cls_user_complete_stats_sync(librados::ObjectWriteOperation& op)
{
  bufferlist in;
  cls_user_complete_stats_sync_op call;
  // 用客户端当前时刻表示本轮同步完成时间。
  call.time = real_clock::now();
  // 完成请求只编码时间，不再携带桶快照。
  encode(call, in);
  // 追加修改同步时间的读写方法。
  op.exec(method::complete_stats_sync, in);
}

// 构造从用户目录解绑桶的写操作。
void cls_user_remove_bucket(librados::ObjectWriteOperation& op, const cls_user_bucket& bucket)
{
  bufferlist in;
  cls_user_remove_bucket_op call;
  // 协议携带完整桶描述，服务端实际按名称删键。
  call.bucket = bucket;
  // 将桶描述封装为删除请求。
  encode(call, in);
  // 只追加目录修改，不在这里删除桶数据。
  op.exec(method::remove_bucket, in);
}

// 列桶完成上下文借用调用方输出地址，由 librados 在回调结束后删除。
class ClsUserListCtx : public ObjectOperationCompletion {
  // 接收当前页的有效条目，成功时覆盖原列表。
  list<cls_user_bucket_entry> *entries;
  // 可选的下一页起点，允许与输入游标共用存储。
  string *marker;
  // 可选的截断标志，页长不足也可能为真。
  bool *truncated;
  // 可选的子操作结果，可反映本地解码失败。
  int *pret;
public:
  // 保存输出地址，调用方需让这些对象存活到完成。
  ClsUserListCtx(list<cls_user_bucket_entry> *_entries, string *_marker, bool *_truncated, int *_pret) :
                                      entries(_entries), marker(_marker), truncated(_truncated), pret(_pret) {}
  // 收到类方法状态和输出后再向调用方交付本页。
  void handle_completion(int r, bufferlist& outbl) override {
    // 方法失败时保留原输出，跳过无效响应。
    if (r >= 0) {
      cls_user_list_buckets_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 先完整解码临时结果，再逐项填写已提供的输出。
        decode(ret, iter);
        // 需要条目时用本页列表替换上次结果。
        if (entries)
	  *entries = ret.entries;
        // 将是否继续扫描与本页条目数量分开传回。
        if (truncated)
          *truncated = ret.truncated;
        // 末页也回填游标，清除上一轮残留位置。
        if (marker)
          *marker = ret.marker;
      } catch (ceph::buffer::error& err) {
        // 成功响应无法解码时把本地结果改为读取错误。
        r = -EIO;
      }
    }
    // 提供结果地址时，方法错误和解码错误都从这里交付。
    if (pret) {
      *pret = r;
    }
  }
};

// 把列桶范围和结果接收上下文一起挂到读操作上。
void cls_user_bucket_list(librados::ObjectReadOperation& op,
                          const string& in_marker,
                          const string& end_marker,
                          int max_entries,
                          list<cls_user_bucket_entry>& entries,
                          string *out_marker,
                          bool *truncated,
                          int *pret)
{
  bufferlist inbl;
  cls_user_list_buckets_op call;
  // 先复制起点，完成时可以安全覆盖调用方的原游标。
  call.marker = in_marker;
  // 非空终点本身不进入结果。
  call.end_marker = end_marker;
  // 请求的是候选条目上限，服务端还会限制页大小。
  call.max_entries = max_entries;

  // 在绑定输出回调前固定本轮分页参数。
  encode(call, inbl);

  // 由操作持有完成上下文，结果写入外部存储。
  op.exec(method::list_buckets, inbl, new ClsUserListCtx(&entries, out_marker, truncated, pret));
}

// 同步读头和异步读头共用响应解码，使用不同的交付方式。
class ClsUserGetHeaderCtx : public ObjectOperationCompletion {
  // 同步路径借用的结果地址，异步路径传空。
  cls_user_header *header;
  // 异步路径交给上下文释放的回调引用，构造时未额外加引用。
  RGWGetUserHeader_CB *ret_ctx;
  // 同步路径可选的独立状态输出。
  int *pret;
public:
  // 保留两种交付渠道，实际调用只选择其中一种。
  ClsUserGetHeaderCtx(cls_user_header *_h, RGWGetUserHeader_CB *_ctx, int *_pret) : header(_h), ret_ctx(_ctx), pret(_pret) {}
  // librados 在完成处理后删除上下文，触发回调引用清理。
  ~ClsUserGetHeaderCtx() override {
    // 同步路径没有需要释放的异步接收者。
    if (ret_ctx) {
      // 成对释放交入的引用，即使没有调用响应函数也会执行。
      ret_ctx->put();
    }
  }
  // 根据子操作状态决定是否解码并通知接收者。
  void handle_completion(int r, bufferlist& outbl) override {
    // 初始状态为负时整个分支被跳过，异步接收者也不会收到响应。
    if (r >= 0) {
      cls_user_get_header_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 按带外层版本信息的读头响应解码。
        decode(ret, iter);
        // 仅在解码成功且提供同步输出时复制头部。
        if (header)
	  *header = ret.header;
      } catch (ceph::buffer::error& err) {
        // 解码异常转为读取错误，仍会走下方异步通知。
        r = -EIO;
      }
      // 异步模式下用本地结果通知 RGW，头引用只在此次调用中有效。
      if (ret_ctx) {
        ret_ctx->handle_response(r, ret.header);
      }
    }
    // 同步模式可在这里取得原始负状态或解码错误。
    if (pret) {
      *pret = r;
    }
  }
};

// 在调用方的读操作中附加同步取头所需的输出地址。
void cls_user_get_header(librados::ObjectReadOperation& op,
                       cls_user_header *header, int *pret)
{
  bufferlist inbl;
  cls_user_get_header_op call;

  // 请求没有业务字段，仍需编码版本和长度。
  encode(call, inbl);

  // 不提供异步接收者，完成时只回填调用方指定的输出。
  op.exec(method::get_header, inbl, new ClsUserGetHeaderCtx(header, NULL, pret));
}

// 构造旧版重算请求，服务端在一次调用中遍历整个目录。
void cls_user_reset_stats(librados::ObjectWriteOperation &op)
{
  bufferlist inbl;
  cls_user_reset_stats_op call;
  // 该时间将直接用作新头的最近更新时间。
  call.time = real_clock::now();
  // 旧版协议没有跨请求游标。
  encode(call, inbl);
  // 追加只返回状态的旧方法，区别于带分页结果的第二版。
  op.exec(method::reset_user_stats, inbl);
}

// 为指定目录对象直接提交异步读头并返回提交状态。
int cls_user_get_header_async(IoCtx& io_ctx, string& oid, RGWGetUserHeader_CB *ctx)
{
  bufferlist in, out;
  cls_user_get_header_op call;
  // 与同步读头共用同一请求格式。
  encode(call, in);
  ObjectReadOperation op;
  // 仅绑定异步回调，方法直接返回负值时没有独立结果地址兜底。
  op.exec(method::get_header, in, new ClsUserGetHeaderCtx(NULL, ctx, NULL)); /* no need to pass pret, as we'll call ctx->handle_response() with correct error */
  // 整体完成对象不另设回调，业务响应依赖上面的子操作上下文。
  auto c = librados::Rados::aio_create_completion(nullptr, nullptr);
  // 将目标对象和读操作交给指定的 I/O 上下文异步执行。
  int r = io_ctx.aio_operate(oid, c, &op, NULL);
  // 释放提交方对整体完成对象的引用，不等待响应到达。
  c->release();
  // 提交阶段的负值直接返回给 RGW。
  if (r < 0)
    return r;

  // 此时只能确认提交成功，不能据此读取头部。
  return 0;
}


// 将账户资源及新增约束交给同一个索引对象上的方法判断。
void cls_user_account_resource_add(librados::ObjectWriteOperation& op,
                                   const cls_user_account_resource& entry,
                                   bool exclusive, uint32_t limit)
{
  cls_user_account_resource_add_op call;
  // 保留原始名称、路径和已由上层编码的元数据。
  call.entry = entry;
  // 排他模式下同名键不能被覆盖。
  call.exclusive = exclusive;
  // 上限按该索引中的资源个数计算，零不允许新增。
  call.limit = limit;

  bufferlist inbl;
  // 将资源和两项约束一起编码，避免客户端分步查重和写入。
  encode(call, inbl);
  // 追加写请求，配额和重名错误在实际执行时返回。
  op.exec(method::account_resource_add, inbl);
}

// 点查完成上下文负责拆开资源响应，保留类型专属元数据的原始编码。
class ResourceGetCB : public librados::ObjectOperationCompletion {
  // 借用调用方资源对象，完成时移入结果。
  cls_user_account_resource* entry;
  // 可选输出接收点查状态或本地解码错误。
  int* pret;
public:
  // 保存结果地址，不接管外部对象的生命周期。
  ResourceGetCB(cls_user_account_resource* entry, int* pret)
    : entry(entry), pret(pret)
  {}
  // 把单条资源的类方法响应转换为客户端结果。
  void handle_completion(int r, bufferlist& outbl) override {
    // 缺键等负状态不含可用条目，保持原输出不变。
    if (r >= 0) {
      cls_user_account_resource_get_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 先解出通用资源结构，具体资源类型由调用方识别。
        decode(ret, iter);
        // 有接收地址时才转移资源及其元数据缓冲区。
        if (entry) {
          *entry = std::move(ret.entry);
        }
      } catch (const ceph::buffer::error& err) {
        // 响应结构不完整时通过本地状态报告读取错误。
        r = -EIO;
      }
    }
    // 调用方可分别检查整体操作和此处的子操作结果。
    if (pret) {
      *pret = r;
    }
  }
};

// 按原始资源名称构造点查，让服务端统一大小写规则。
void cls_user_account_resource_get(librados::ObjectReadOperation& op,
                                   std::string_view name,
                                   cls_user_account_resource& entry,
                                   int* pret)
{
  cls_user_account_resource_get_op call;
  // 复制字符串视图内容，完成回调不依赖原始名称的存储。
  call.name = name;

  bufferlist inbl;
  // 编码查询名称，目标账户索引由外层操作指定。
  encode(call, inbl);
  // 注册点查回调，执行完成后才写入资源和结果码。
  op.exec(method::account_resource_get, inbl,
          new ResourceGetCB(&entry, pret));
}

// 追加按名称删除账户资源的子操作。
void cls_user_account_resource_rm(librados::ObjectWriteOperation& op,
                                  std::string_view name)
{
  cls_user_account_resource_rm_op call;
  // 名称足以定位资源，无须传入路径或元数据。
  call.name = name;

  bufferlist inbl;
  // 把名称编码为服务端删除方法的请求。
  encode(call, inbl);
  // 由服务端在删键时同时维护资源数。
  op.exec(method::account_resource_rm, inbl);
}

// 将按路径筛选后的结果和按名称扫描的进度分别交还调用方。
class ResourceListCB : public librados::ObjectOperationCompletion {
  // 借用目标向量，保存本页匹配项。
  std::vector<cls_user_account_resource>* entries;
  // 指示底层是否还有未扫描的键。
  bool* truncated;
  // 保存最后扫描的规范化键，可能不对应任何匹配项。
  std::string* next_marker;
  // 独立传递服务端状态或响应解码错误。
  int* pret;
public:
  // 保存可选输出的地址，供子操作完成时填写。
  ResourceListCB(std::vector<cls_user_account_resource>* entries,
                 bool* truncated, std::string* next_marker, int* pret)
    : entries(entries), truncated(truncated),
      next_marker(next_marker), pret(pret)
  {}
  // 先还原整页响应，再向调用方移交结果。
  void handle_completion(int r, bufferlist& outbl) override {
    // 方法失败时跳过输出更新，避免误把错误当作空页。
    if (r >= 0) {
      cls_user_account_resource_list_ret ret;
      try {
        auto iter = outbl.cbegin();
        // 解码条目向量、截断标志和续读位置。
        decode(ret, iter);
        // 请求条目时移交整个向量，空页也会替换旧结果。
        if (entries) {
          *entries = std::move(ret.entries);
        }
        // 即使没有匹配项，也要交付已经扫描到的位置。
        if (next_marker) {
          *next_marker = std::move(ret.marker);
        }
        // 单独交付截断状态，末页游标非空也不代表仍有下一页。
        if (truncated) {
          *truncated = ret.truncated;
        }
      } catch (const ceph::buffer::error& err) {
        // 损坏的分页响应按读取错误报告。
        r = -EIO;
      }
    }
    // 提供结果地址时保留子操作的最终状态。
    if (pret) {
      *pret = r;
    }
  }
};

// 组装名称游标和路径筛选条件，结果由分页回调写回。
void cls_user_account_resource_list(librados::ObjectReadOperation& op,
                                    std::string_view marker,
                                    std::string_view path_prefix,
                                    uint32_t max_entries,
                                    std::vector<cls_user_account_resource>& entries,
                                    bool* truncated, std::string* next_marker,
                                    int* pret)
{
  cls_user_account_resource_list_op call;
  // 直接沿用服务端返回的扫描键，无须从匹配项重新推导。
  call.marker = marker;
  // 路径前缀按原样传递，服务端解码资源后才筛选。
  call.path_prefix = path_prefix;
  // 请求数量限制过滤前的候选键数。
  call.max_entries = max_entries;

  bufferlist inbl;
  // 在本次调用内复制并编码所有输入视图。
  encode(call, inbl);
  // 将结果地址交给完成上下文，调用方负责保持输出存储有效。
  op.exec(method::account_resource_list, inbl,
          new ResourceListCB(&entries, truncated, next_marker, pret));
}
