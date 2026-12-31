// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdarg>
#include <cstring>
#include <limits>
#include <boost/container/small_vector.hpp>
#include "common/ceph_context.h"
#include "common/ceph_releases.h"
#include "common/config.h"
#include "crimson/common/config_proxy.h"
#include "common/debug.h"

#include "crimson/osd/exceptions.h"
#include "crimson/osd/ops_executer.h"
#include "crimson/osd/pg_backend.h"

#include "objclass/objclass.h"
#include "osd/ClassHandler.h"

#include "auth/Crypto.h"
#include "common/armor.h"

using std::map;
using std::string;

#define dout_context ClassHandler::get_instance().cct

static constexpr int dout_subsys = ceph_subsys_objclass;

// 对象类子操作沿用 PG 的输入输出中断条件，等待期间可能发生区间切换。
using interruptor =
  ::crimson::interruptible::interruptor<crimson::osd::IOInterruptCondition>;

// 在对象类方法所在的 Seastar 线程中，把异步子操作桥接为同步返回值。
static inline int execute_osd_op(cls_method_context_t hctx, OSDOp& op)
{
  // we can expect the memory under `ret` will be still fine after
  // executing the osd op as we're running inside `seastar::thread`
  // created for us by `seastar::async` in `::do_op_call()`.
  // 未收到执行器错误时返回零，读取的数据另由操作的输出缓冲区带回。
  int ret = 0;
  using osd_op_errorator = crimson::osd::OpsExecuter::osd_op_errorator;
  // 方法上下文由 do_op_call 从当前执行器转换而来，嵌套操作继续使用同一请求的事务。
  reinterpret_cast<crimson::osd::OpsExecuter*>(hctx)->execute_op(op)
  // 只转换执行器声明的操作错误，区间中断仍由外层可中断调用链处理。
  .handle_error_interruptible(
    osd_op_errorator::all_same_way([&ret] (const std::error_code& err) {
      // 执行器提供正错误值，对象类约定以负数报告失败。
      assert(err.value() > 0);
      ret = -err.value();
      // 错误已存入栈上的返回值，完成等待后才能离开其作用域。
      return seastar::now();
    })).get(); // we're blocking here which requires `seastar::thread`.
  // get() does not yield when the result is already there. A method
  // that loops over such calls would hold the reactor for as long as it
  // runs, so give way here once the task quota is used up. As with
  // get(), an interval change during the yield is thrown from here.
  // 即使子操作立即完成也检查是否应让出反应器，恢复时仍可能抛出中断。
  interruptor::maybe_yield();
  return ret;
}

int cls_call(cls_method_context_t hctx, const char *cls, const char *method,
                                 char *indata, int datalen,
                                 char **outdata, int *outdatalen)
{
// FIXME, HACK: this is for testing only. Let's use dynamic linker to verify
// our depedencies
  return -EOPNOTSUPP;
}

// 旧式字符指针接口不提供属性读取，缓冲区版本另有实现。
int cls_getxattr(cls_method_context_t hctx,
                 const char *name,
                 char **outdata,
                 int *outdatalen)
{
  // not implemented
  return -EOPNOTSUPP;
}

// 旧式属性写入直接报告不支持，不会向请求事务追加操作。
int cls_setxattr(cls_method_context_t hctx,
                 const char *name,
                 const char *value,
                 int val_len)
{
  // not implemented
  return -EOPNOTSUPP;
}

// 此读取入口不分配输出内存，支持的同步读由缓冲区接口发起。
int cls_read(cls_method_context_t hctx,
             int ofs, int len,
             char **outdata,
             int *outdatalen)
{
  // not implemented
  return -EOPNOTSUPP;
}

// 从原始请求消息取得发起方身份，供对象类方法判断请求来源。
int cls_get_request_origin(cls_method_context_t hctx, entity_inst_t *origin)
{
  // 调用方必须提供可写的身份输出位置。
  assert(origin);

  try {
    // 执行器持有当前请求消息，直接读取其记录的原始来源。
    const auto& message = \
      reinterpret_cast<crimson::osd::OpsExecuter*>(hctx)->get_message();
    *origin = message.get_orig_source_inst();
    return 0;
  // 将捕获的 OSD 错误转换为对象类约定的负返回值。
  } catch (crimson::osd::error& e) {
    return -e.code().value();
  }
}

// 在当前请求中创建对象，调用者可要求已存在时失败。
int cls_cxx_create(cls_method_context_t hctx, const bool exclusive)
{
  OSDOp op{CEPH_OSD_OP_CREATE};
  // 只有排他创建才设置排他标志。
  op.op.flags = (exclusive ? CEPH_OSD_OP_FLAG_EXCL : 0);
  // 交给原执行器执行，事务的最终提交由外层请求负责。
  return execute_osd_op(hctx, op);
}

// 通过删除子操作移除当前目标，沿用执行器的对象状态处理。
int cls_cxx_remove(cls_method_context_t hctx)
{
  OSDOp op{CEPH_OSD_OP_DELETE};
  // 向方法返回删除子操作结果，复制确认仍在外层提交阶段。
  return execute_osd_op(hctx, op);
}

// 读取对象字节数和秒级修改时间，两个输出都允许省略。
int cls_cxx_stat(cls_method_context_t hctx, uint64_t *size, time_t *mtime)
{
  OSDOp op{CEPH_OSD_OP_STAT};
  // 状态查询失败时没有可解码的结果，直接传回原错误。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  utime_t ut;
  uint64_t s;
  try {
    // 按后端编码顺序先取字节数再取时间，全部成功后才写调用方的输出。
    auto iter = op.outdata.cbegin();
    decode(s, iter);
    decode(ut, iter);
  // 输出损坏属于内部结果解码失败，向方法返回输入输出错误。
  } catch (buffer::error& err) {
    return -EIO;
  }
  // 仅在调用方请求大小时写回字节数。
  if (size) {
    *size = s;
  }
  // 旧接口只保留整秒，舍去时间戳的小数部分。
  if (mtime) {
    *mtime = ut.sec();
  }
  return 0;
}

// 使用同一状态操作，以实时时钟类型保留更细的修改时间精度。
int cls_cxx_stat2(cls_method_context_t hctx,
                  uint64_t *size,
                  ceph::real_time *mtime)
{
  OSDOp op{CEPH_OSD_OP_STAT};
  // 后端未能取得对象状态时跳过两个输出字段的解码。
  if (const int ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  uint64_t dummy_size;
  real_time dummy_mtime;
  // 用局部变量接收未请求的字段，使解码位置始终与编码顺序一致。
  uint64_t& out_size = size ? *size : dummy_size;
  real_time& out_mtime = mtime ? *mtime : dummy_mtime;
  try {
    auto iter = op.outdata.cbegin();
    // 直接写入所选引用，时间解码失败时大小可能已被写回。
    decode(out_size, iter);
    decode(out_mtime, iter);
    return 0;
  // 将缓冲区解码异常统一报告为输入输出错误。
  } catch (buffer::error& err) {
    return -EIO;
  }
}

// 将同步读封装为当前执行器的读取子操作，成功时返回实际字节数。
int cls_cxx_read2(cls_method_context_t hctx,
                  int ofs,
                  int len,
                  bufferlist *outbl,
                  uint32_t op_flags)
{
  OSDOp op{CEPH_OSD_OP_SYNC_READ};
  // 偏移和请求长度均以字节计，操作标志原样交给执行器。
  op.op.extent.offset = ofs;
  op.op.extent.length = len;
  op.op.flags = op_flags;
  // 读取失败时保留调用方原有的输出缓冲区。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  // 转交实际返回的数据，短读时长度可以小于请求值。
  *outbl = std::move(op.outdata);
  return outbl->length();
}

// 按调用方指定的字节区间写入当前对象。
int cls_cxx_write2(cls_method_context_t hctx,
                   int ofs,
                   int len,
                   bufferlist *inbl,
                   uint32_t op_flags)
{
  OSDOp op{CEPH_OSD_OP_WRITE};
  // 将偏移、声明长度和标志交给后端，长度取自参数。
  op.op.extent.offset = ofs;
  op.op.extent.length = len;
  op.op.flags = op_flags;
  // 将输入缓冲区赋给子操作，调用者仍保有原缓冲区。
  op.indata = *inbl;
  // 等本次写操作执行结束后返回状态，尚未等待整笔事务持久化。
  return execute_osd_op(hctx, op);
}

// 整对象写用输入长度确定新大小，旧对象更长时不保留尾部。
int cls_cxx_write_full(cls_method_context_t hctx, bufferlist * const inbl)
{
  OSDOp op{CEPH_OSD_OP_WRITEFULL};
  // 整写从零偏移开始，范围由输入缓冲区的实际字节数决定。
  op.op.extent.offset = 0;
  op.op.extent.length = inbl->length();
  op.indata = *inbl;
  // 由写全对象的操作语义统一处理旧内容。
  return execute_osd_op(hctx, op);
}

// 在同一请求内先截空再按指定偏移写入，两步之间没有独立提交。
int cls_cxx_replace(cls_method_context_t hctx,
                    int ofs,
                    int len,
                    bufferlist *inbl)
{
  {
    OSDOp top{CEPH_OSD_OP_TRUNCATE};
    // 截断操作以偏移表示目标大小，零表示丢弃全部旧数据。
    top.op.extent.offset = 0;
    top.op.extent.length = 0;
    // 截断失败就返回，不能继续在旧内容上写入。
    if (const auto ret = execute_osd_op(hctx, top); ret < 0) {
      return ret;
    }
  }

  {
    OSDOp wop{CEPH_OSD_OP_WRITE};
    // 写入仍使用调用方的字节偏移，前一步截空不会把它改为零。
    wop.op.extent.offset = ofs;
    wop.op.extent.length = len;
    wop.indata = *inbl;
    // 第二步失败直接向上报告，此包装函数不自行撤销截断。
    if (const auto ret = execute_osd_op(hctx, wop); ret < 0) {
      return ret;
    }
  }
  return 0;
}

// 将对象大小调整为给定的字节偏移。
int cls_cxx_truncate(cls_method_context_t hctx, int ofs)
{
  OSDOp op{CEPH_OSD_OP_TRUNCATE};
  // 截断目标放在偏移字段，长度字段不表示删除的字节数。
  op.op.extent.offset = ofs;
  op.op.extent.length = 0;
  // 让执行器将大小变更纳入当前请求。
  return execute_osd_op(hctx, op);
}

// 请求后端将对象的指定字节范围置零。
int cls_cxx_write_zero(cls_method_context_t hctx, int offset, int len)
{
  OSDOp op{CEPH_OSD_OP_ZERO};
  // 用起始偏移和字节数描述范围，无需构造等长的零缓冲区。
  op.op.extent.offset = offset;
  op.op.extent.length = len;
  // 实际置零方式交由后端依据对象范围决定。
  return execute_osd_op(hctx, op);
}

// 用未加内部前缀的属性名从对象上下文缓存读取用户属性。
int cls_cxx_getxattr(cls_method_context_t hctx,
                     const char *name,
                     bufferlist *outbl)
{
  OSDOp op{CEPH_OSD_OP_GETXATTR};
  // 名称长度不含字符串终止符，后端按该长度取名并补用户属性前缀。
  op.op.xattr.name_len = strlen(name);
  op.indata.append(name, op.op.xattr.name_len);
  // 对象或属性查找失败时直接保留执行器给出的错误。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  // 将属性值交给调用方并返回字节数，空值也可以读取成功。
  *outbl = std::move(op.outdata);
  return outbl->length();
}

// 获取后端从缓存筛出的用户属性，内部元数据不进入结果表。
int cls_cxx_getxattrs(cls_method_context_t hctx,
                      map<string, bufferlist> *attrset)
{
  OSDOp op{CEPH_OSD_OP_GETXATTRS};
  // 读取失败时不尝试解析输出。
  if (const int ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  try {
    // 后端已去掉用户属性名前缀，将编码的键值序列还原为映射。
    auto iter = op.outdata.cbegin();
    decode(*attrset, iter);
  // 属性集合格式不完整时以输入输出错误结束。
  } catch (buffer::error& err) {
    return -EIO;
  }
  return 0;
}

// 将用户属性变更写入请求事务，复制池在提交阶段才重放到缓存。
int cls_cxx_setxattr(cls_method_context_t hctx,
                     const char *name,
                     bufferlist *inbl)
{
  OSDOp op{CEPH_OSD_OP_SETXATTR};
  // 分别记录名称和值的字节数，值可以包含零字节。
  op.op.xattr.name_len = std::strlen(name);
  op.op.xattr.value_len = inbl->length();
  // 先拼接无终止符的名称，再紧接原始值，供后端按长度拆分。
  op.indata.append(name, op.op.xattr.name_len);
  op.indata.append(*inbl);
  // 子操作成功不意味着当前方法再次读取时已能看到新值。
  return execute_osd_op(hctx, op);
}

// 让执行器根据目标快照发起对象回滚。
int cls_cxx_snap_revert(cls_method_context_t hctx, snapid_t snapid)
{
  OSDOp op{CEPH_OSD_OP_ROLLBACK};
  // 快照编号放入专用字段，回滚源由执行路径解析。
  op.op.snap.snapid = snapid;
  // 将查找快照或准备回滚时的错误传回方法。
  return execute_osd_op(hctx, op);
}

// 请求不额外限制条数的一页键值，调用者仍需检查是否截断。
int cls_cxx_map_get_all_vals(cls_method_context_t hctx,
                             map<string, bufferlist>* vals,
                             bool *more)
{
  // as in the classic OSD: no start key, no prefix, and no limit of our
  // own. The OSD still applies its limits to the request, so 'more' can
  // be set.
  OSDOp op{CEPH_OSD_OP_OMAPGETVALS};
  // 按起始键、最大条数、前缀的协议顺序编码，两个空串表示不指定边界文本和过滤前缀。
  encode(std::string{}, op.indata);
  encode(std::numeric_limits<uint64_t>::max(), op.indata);
  encode(std::string{}, op.indata);
  // 后端仍会施加单次条目数和字节数限制，失败时直接返回错误。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  try {
    auto iter = op.outdata.cbegin();
    // 先解码本页键值，再读取后端给出的截断标志。
    decode(*vals, iter);
    decode(*more, iter);
  // 缺少结果或尾部标志均视为响应格式错误。
  } catch (buffer::error&) {
    return -EIO;
  }
  // 返回本页条目数，不能据此推断映射总大小。
  return vals->size();
}

// 从给定键之后分页枚举键名，不传回各键对应的值。
int cls_cxx_map_get_keys(cls_method_context_t hctx,
                         const std::string& start_obj,
                         const uint64_t max_to_get,
                         std::set<std::string>* const keys,
                         bool* const more)
{
  OSDOp op{CEPH_OSD_OP_OMAPGETKEYS};
  // 起始键本身排除在结果外，最大数量按键数计算。
  encode(start_obj, op.indata);
  encode(max_to_get, op.indata);
  // 枚举失败时跳过结果解码。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  try {
    auto iter = op.outdata.cbegin();
    // 依次还原键集合与是否还有后续键的标志。
    decode(*keys, iter);
    decode(*more, iter);
  // 集合或截断标志损坏都返回输入输出错误。
  } catch (buffer::error&) {
    return -EIO;
  }
  // 返回实际取得的键数，下一页可用末键继续查询。
  return keys->size();
}

// 在指定前缀内按键分页读取，返回本页键值对数量。
int cls_cxx_map_get_vals(cls_method_context_t hctx,
                         const std::string& start_obj,
                         const std::string& filter_prefix,
                         const uint64_t max_to_get,
                         std::map<std::string, ceph::bufferlist> *vals,
                         bool* const more)
{
  OSDOp op{CEPH_OSD_OP_OMAPGETVALS};
  // 先编码排他的续读位置与请求条数，再编码过滤前缀。
  encode(start_obj, op.indata);
  encode(max_to_get, op.indata);
  encode(filter_prefix, op.indata);
  // 由后端同时应用前缀、起始键和单次读取限制。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  try {
    auto iter = op.outdata.cbegin();
    // 读取键值后还要消费截断标志，决定调用方是否需要续读。
    decode(*vals, iter);
    decode(*more, iter);
  // 即使键值已经解出，缺失截断标志仍算失败。
  } catch (buffer::error&) {
    return -EIO;
  }
  // 成功值是条目数，零表示本页没有匹配项。
  return vals->size();
}

// 按给定键集合批量查值，成功状态与命中数量分开表示。
int cls_cxx_map_get_vals_by_keys(cls_method_context_t hctx,
				 const std::set<std::string> &keys,
				 std::map<std::string, ceph::bufferlist> *vals)
{
  OSDOp op{CEPH_OSD_OP_OMAPGETVALSBYKEYS};
  // 一次编码全部指定键，无需分页游标。
  encode(keys, op.indata);
  // 仅在子操作成功后读取命中结果。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  try {
    auto iter = op.outdata.cbegin();
    // 后端可将无数据表示为成功的空映射，调用方需自行判断缺失键。
    decode(*vals, iter);
  // 返回映射无法解码时报告输入输出错误。
  } catch (buffer::error&) {
    return -EIO;
  }
  return 0;
}

// 读取独立的映射头部，成功状态为零，内容通过输出缓冲区返回。
int cls_cxx_map_read_header(cls_method_context_t hctx, bufferlist *outbl)
{
  OSDOp op{CEPH_OSD_OP_OMAPGETHEADER};
  // 执行器将缓存头部交给后端，有映射但头部未知时才向存储读取。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  // 空头部也可成功返回，不能把零字节当作查找失败。
  *outbl = std::move(op.outdata);
  return 0;
}

// 复用批量查询读取单键，并把成功的空映射转换为键不存在。
int cls_cxx_map_get_val(cls_method_context_t hctx,
                        const string &key,
                        bufferlist *outbl)
{
  OSDOp op{CEPH_OSD_OP_OMAPGETVALSBYKEYS};
  {
    // 只请求一个键，因此返回表若非空就只需取首项。
    std::set<std::string> k{key};
    encode(k, op.indata);
  }
  // 查询本身失败时优先传回原错误。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }
  std::map<std::string, ceph::bufferlist> m;
  try {
    auto iter = op.outdata.cbegin();
    // 即使只查一个键，响应仍按完整映射格式编码。
    decode(m, iter);
  // 格式损坏与键不存在使用不同错误码。
  } catch (buffer::error&) {
    return -EIO;
  }
  // 以是否存在条目判断命中，允许命中的值恰好为空。
  if (auto iter = std::begin(m); iter != std::end(m)) {
    // 把唯一命中值移给调用方，成功返回零。
    *outbl = std::move(iter->second);
    return 0;
  } else {
    // 批量查询没有命中时，单键接口明确返回 ENOENT。
    return -ENOENT;
  }
}

// 单键更新沿用批量设置协议，只构造一个键值对。
int cls_cxx_map_set_val(cls_method_context_t hctx,
                        const string &key,
                        bufferlist *inbl)
{
  OSDOp op{CEPH_OSD_OP_OMAPSETVALS};
  {
    std::map<std::string, ceph::bufferlist> m;
    // 保留调用方的输入缓冲区，将键和值一起编码到请求。
    m[key] = *inbl;
    encode(m, op.indata);
  }
  // 由执行器检查池是否支持映射并追加事务操作。
  return execute_osd_op(hctx, op);
}

// 将多项映射变更合为一次设置子操作。
int cls_cxx_map_set_vals(cls_method_context_t hctx,
                         const std::map<string, ceph::bufferlist> *map)
{
  OSDOp op{CEPH_OSD_OP_OMAPSETVALS};
  // 按后端要求编码整张输入表，只提交列出的键值。
  encode(*map, op.indata);
  // 通过同一请求的执行器返回本批变更的状态。
  return execute_osd_op(hctx, op);
}

// 已有映射时将清除操作写入事务，重放时头部变为已知为空，无映射时后端可直接成功。
int cls_cxx_map_clear(cls_method_context_t hctx)
{
  OSDOp op{CEPH_OSD_OP_OMAPCLEAR};
  // 清除命令无需指定键列表，直接交给执行器。
  return execute_osd_op(hctx, op);
}

// 用输入缓冲区替换映射头部，不修改普通键值。
int cls_cxx_map_write_header(cls_method_context_t hctx, bufferlist *inbl)
{
  OSDOp op{CEPH_OSD_OP_OMAPSETHEADER};
  // 执行前就移走输入内容，即使操作失败也不在此处恢复。
  op.indata = std::move(*inbl);
  // 将原始头部交给执行器，后端负责检查大小限制。
  return execute_osd_op(hctx, op);
}

// 用起止键描述需要删除的映射范围。
int cls_cxx_map_remove_range(cls_method_context_t hctx,
                             const std::string& key_begin,
                             const std::string& key_end)
{
  OSDOp op{CEPH_OSD_OP_OMAPRMKEYRANGE};
  // 按后端解码顺序写入两个边界，无需枚举区间内的键。
  encode(key_begin, op.indata);
  encode(key_end, op.indata);
  // 执行器把范围删除记录到当前事务。
  return execute_osd_op(hctx, op);
}

// 将单键删除包装为只含一项的批量删除。
int cls_cxx_map_remove_key(cls_method_context_t hctx, const string &key)
{
  OSDOp op{CEPH_OSD_OP_OMAPRMKEYS};
  std::set<std::string> to_rm;
  // 以键集合格式编码，不能直接发送裸键字符串。
  to_rm.insert(key);
  encode(to_rm, op.indata);
  // 由原执行器处理映射删除和对象状态变更。
  return execute_osd_op(hctx, op);
}

// 向执行器查询当前对象的观察者列表。
int cls_cxx_list_watchers(cls_method_context_t hctx,
                          obj_list_watch_response_t *watchers)
{
  OSDOp op{CEPH_OSD_OP_LIST_WATCHERS};
  // 查询失败时没有有效的观察者响应可供解码。
  if (const auto ret = execute_osd_op(hctx, op); ret < 0) {
    return ret;
  }

  try {
    auto iter = op.outdata.cbegin();
    // 将响应还原为调用方提供的观察者列表结构。
    decode(*watchers, iter);
  // 观察者响应格式错误时报告输入输出错误。
  } catch (buffer::error&) {
    return -EIO;
  }
  return 0;
}

// 返回所在 PG 的最后用户版本，不能用它判断当前子操作是否已提交。
uint64_t cls_current_version(cls_method_context_t hctx)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  return ox->get_last_user_version();
}


// 从该执行器累计的读写次数取得子操作计数。
int cls_current_subop_num(cls_method_context_t hctx)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  // in contrast to classical OSD, crimson doesn't count OP_CALL and
  // OP_STAT which seems fine regarding how the plugins we take care
  // about use this part of API.
  // 这里相加的是读写计数，经典 OSD 则直接读取上下文的 processed_subop_count。
  return ox->get_processed_rw_ops_num();
}

// 从 PG 当前使用的集群映射查询在线 OSD 的特性集合。
uint64_t cls_get_features(cls_method_context_t hctx)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  return ox->get_up_osd_features();
}

// 读取发起请求的消息所携带的客户端特性位。
uint64_t cls_get_client_features(cls_method_context_t hctx)
{
  try {
    const auto& message = \
      reinterpret_cast<crimson::osd::OpsExecuter*>(hctx)->get_message();
    // 客户端特性来自消息本身，可能与集群中在线 OSD 的特性不同。
    return message.get_features();
  } catch (crimson::osd::error& e) {
    // 接口返回无符号数，负错误值在这里会转换为无符号表示。
    return -e.code().value();
  }
}

// 返回目标 PG 所属池的条带宽度，单位为字节。
uint64_t cls_get_pool_stripe_width(cls_method_context_t hctx)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  return ox->get_pool_stripe_width();
}

// 从当前集群映射获取要求的 OSD 发行版本。
ceph_release_t cls_get_required_osd_release(cls_method_context_t hctx)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  return ox->get_require_osd_release();
}

// 查询映射要求的最低兼容客户端版本，供方法选择兼容行为。
ceph_release_t cls_get_min_compatible_client(cls_method_context_t hctx)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  return ox->get_require_min_compat_client();
}

// 借用当前分片地址稳定的配置副本，方法等待期间其内容仍可原地更新。
const ConfigValues& cls_get_config_values(cls_method_context_t hctx)
{
  // not *local_conf().operator->(): a config change frees that object, and
  // the method can keep the reference across a wait
  return crimson::common::local_conf().get_local_values();
}

// 返回执行器所持对象上下文中的信息引用，生命周期依赖该上下文。
const object_info_t& cls_get_object_info(cls_method_context_t hctx)
{
  return reinterpret_cast<crimson::osd::OpsExecuter*>(hctx)->get_object_info();
}

// 查询对象快照集序号，同时保留仍有克隆的白化对象的查询能力。
int cls_get_snapset_seq(cls_method_context_t hctx, uint64_t *snap_seq)
{
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  // 持有当前对象上下文以同时检查存在状态和快照集。
  auto obc = ox->get_obc();
  // 对象不存在，或只剩白化标记且没有克隆时，均无法提供有效序号。
  if (!obc->obs.exists ||
      (obc->obs.oi.is_whiteout() &&
       obc->ssc->snapset.clones.empty())) {
    return -ENOENT;
  }
  // 返回快照集记录的序号，不能用克隆数量替代。
  *snap_seq = obc->ssc->snapset.seq;
  return 0;
}

// 当前接口不支持组合的分块写入与设置操作，直接返回不支持。
int cls_cxx_chunk_write_and_set(cls_method_context_t hctx,
                                int ofs,
                                int len,
                                bufferlist *write_inbl,
                                uint32_t op_flags,
                                bufferlist *set_inbl,
                                int set_len)
{
  // not implemented
  return -EOPNOTSUPP;
}

// 此实现无法查询清单引用计数，负返回值不能当作实际计数。
int cls_get_manifest_ref_count(cls_method_context_t hctx, string fp_oid)
{
  // not implemented
  return -EOPNOTSUPP;
}

// 查询存储最小分配单位的字节数，PG 后端会缓存首次获取的结果。
uint64_t cls_get_osd_min_alloc_size(cls_method_context_t hctx) {
  auto* ox = reinterpret_cast<crimson::osd::OpsExecuter*>(hctx);
  // the first call on a PG may have to ask the store, possibly on
  // another core. We are in a `seastar::thread`, so we can wait.
  // 在可中断线程中等待存储所属分片的结果，调用者仍按同步接口取值。
  return interruptor::green_get(ox->get_store_min_alloc_size());
}

// although at first glance the implementation looks the same as in
// the classical OSD, it's different b/c of how the dout macro expands.
int cls_log(int level, const char *format, ...)
{
   // Do not format a message that dout() would drop. This is the same
   // check that the crimson dout_impl does.
   if (!crimson::common::local_conf()->subsys.should_gather(dout_subsys, level)) {
     return 0;
   }
   size_t size = 256;
   va_list ap;
   while (1) {
     boost::container::small_vector<char, 256> buf(size);
     va_start(ap, format);
     int n = vsnprintf(buf.data(), size, format, ap);
     va_end(ap);
#define MAX_SIZE 8196UL
     if ((n > -1 && static_cast<size_t>(n) < size) || size > MAX_SIZE) {
       dout(ceph::dout::need_dynamic(level)) << buf.data() << dendl;
       return n;
     }
     size *= 2;
   }
}
