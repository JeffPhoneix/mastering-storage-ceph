// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <cstdarg>
#include <boost/container/small_vector.hpp>
#include "common/ceph_context.h"
#include "common/ceph_releases.h"
#include "common/config.h"
#include "common/debug.h"

#include "objclass/objclass.h"
#include "osd/PrimaryLogPG.h"

#include "osd/ClassHandler.h"

#include "auth/Crypto.h"
#include "common/armor.h"

#define dout_context ClassHandler::get_instance().cct

using std::map;
using std::set;
using std::string;
using std::vector;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;
using ceph::real_time;

static constexpr int dout_subsys = ceph_subsys_objclass;


// 从对象类方法内部再次调用当前对象上的类方法，沿用外层请求上下文。
int cls_call(cls_method_context_t hctx, const char *cls, const char *method,
	     char *indata, int datalen, char **outdata, int *outdatalen)
{
  // PG 传入的是上下文指针的地址，嵌套调用必须解引用后复用原上下文。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  bufferlist idata;
  // 仅构造一个调用子操作，由它同时承载参数和返回数据。
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 嵌套调用直接进入分派，PG 在此路径断言目标类能成功打开。
  op.op.op = CEPH_OSD_OP_CALL;
  // 两个名称长度都不含终止符，二进制参数长度由调用方按字节给出。
  op.op.cls.class_len = strlen(cls);
  op.op.cls.method_len = strlen(method);
  op.op.cls.indata_len = datalen;
  // 依次拼接类名、方法名和参数，执行方按头部记录的长度切分。
  op.indata.append(cls, op.op.cls.class_len);
  op.indata.append(method, op.op.cls.method_len);
  op.indata.append(indata, datalen);
  // 直接进入当前 PG 的操作循环，内层读写计数和事务变更归入同一上下文。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);
  // 方法失败时只返回错误，不向调用方复制子操作可能附带的输出。
  if (r < 0)
    return r;

  // 按实际返回字节数分配独立内存，局部子操作销毁后由调用方负责释放。
  *outdata = (char *)malloc(op.outdata.length());
  // 分配返回空指针就报告内存不足，零长度结果也走同一检查。
  if (!*outdata)
    return -ENOMEM;
  // 原样复制二进制结果并单独交回长度，不补字符串终止符。
  memcpy(*outdata, op.outdata.c_str(), op.outdata.length());
  *outdatalen = op.outdata.length();

  // 保留方法的返回码，输出长度通过独立参数传递。
  return r;
}

// 为字节指针接口读取当前对象的单个扩展属性。
int cls_getxattr(cls_method_context_t hctx, const char *name,
		 char **outdata, int *outdatalen)
{
  // 从方法句柄取回所属对象的请求上下文，无需另传对象标识。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 指定单属性读取，响应直接携带属性值。
  op.op.op = CEPH_OSD_OP_GETXATTR;
  // 名称按实际字节数发送，存储层使用的内部前缀由 PG 添加。
  op.op.xattr.name_len = strlen(name);
  op.indata.append(name, op.op.xattr.name_len);
  // 通过 PG 的属性读取路径取得值或缺失错误。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);
  // 读取失败时不分配结果，也不改写输出长度。
  if (r < 0)
    return r;

  // 为调用方分配与属性值等长的内存，使用后可由类接口释放。
  *outdata = (char *)malloc(op.outdata.length());
  // 分配失败时输出指针已为空，长度尚未写入。
  if (!*outdata)
    return -ENOMEM;
  // 属性值可以包含零字节，按完整长度复制并交回字节数。
  memcpy(*outdata, op.outdata.c_str(), op.outdata.length());
  *outdatalen = op.outdata.length();

  // 返回操作状态，值长度由输出参数提供。
  return r;
}

// 把字节指针形式的属性写入转换为当前请求中的设置操作。
int cls_setxattr(cls_method_context_t hctx, const char *name,
		 const char *value, int val_len)
{
  // 借用外层请求的 PG 和事务，不创建独立写请求。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 选择设置扩展属性，由 PG 检查名称和值的大小限制。
  op.op.op = CEPH_OSD_OP_SETXATTR;
  // 名称不含终止符，属性值按显式长度保留二进制内容。
  op.op.xattr.name_len = strlen(name);
  op.op.xattr.value_len = val_len;
  // 将名称放在值之前，执行方按两个长度字段分别取出。
  op.indata.append(name, op.op.xattr.name_len);
  op.indata.append(value, val_len);
  // PG 将属性更新记入外层事务，成功返回时尚不能据此确认提交。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);

  return r;
}

// 通过同步读子操作取得对象内容并返回独立的连续内存。
int cls_read(cls_method_context_t hctx, int ofs, int len,
	     char **outdata, int *outdatalen)
{
  // 复用当前方法所在的对象和读写计数。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 请求同步读，未开启相应优化的纠删码池会拒绝此操作。
  ops[0].op.op = CEPH_OSD_OP_SYNC_READ;
  // 偏移与长度均以字节计，长度为零时由 PG 从起点读到对象末尾。
  ops[0].op.extent.offset = ofs;
  ops[0].op.extent.length = len;
  // PG 按对象实际大小裁剪范围，因此结果可能短于请求长度。
  int r = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 读取失败时直接返回错误，跳过输出分配。
  if (r < 0)
    return r;

  // 根据实际读到的字节数分配由调用方释放的内存。
  *outdata = (char *)malloc(ops[0].outdata.length());
  // 即使读到零字节，分配返回空指针也会转成内存不足错误。
  if (!*outdata)
    return -ENOMEM;
  // 将数据复制到独立缓冲区，同时告知调用方可用长度。
  memcpy(*outdata, ops[0].outdata.c_str(), ops[0].outdata.length());
  *outdatalen = ops[0].outdata.length();

  // 成功时直接返回字节数，零表示没有读到数据。
  return *outdatalen;
}

// 取得发起外层请求的实体及地址，供类方法识别请求来源。
int cls_get_request_origin(cls_method_context_t hctx, entity_inst_t *origin)
{
  PrimaryLogPG::OpContext **pctx = static_cast<PrimaryLogPG::OpContext **>(hctx);
  // 从原请求消息复制源实例，要求方法上下文仍关联有效请求。
  *origin = (*pctx)->op->get_req()->get_orig_source_inst();
  return 0;
}

// 在当前请求内创建对象，可要求目标必须尚不存在。
int cls_cxx_create(cls_method_context_t hctx, bool exclusive)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 目标对象由上下文指定，创建操作无需额外负载。
  ops[0].op.op = CEPH_OSD_OP_CREATE;
  // 仅独占创建会在对象存在且未白化时返回已存在错误。
  ops[0].op.flags = (exclusive ? CEPH_OSD_OP_FLAG_EXCL : 0);
  // 由 PG 判断对象是否存在并准备创建所需的事务变更。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 请求删除当前对象，交由 PG 处理对象状态及删除限制。
int cls_cxx_remove(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 构造单个删除操作，目标沿用外层请求。
  ops[0].op.op = CEPH_OSD_OP_DELETE;
  // 将删除的成功或失败传回类方法，事务仍由外层管理。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 查询对象大小和秒级修改时间，允许只检查对象是否存在。
int cls_cxx_stat(cls_method_context_t hctx, uint64_t *size, time_t *mtime)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  int ret;
  // 请求同一份状态编码，PG 对不存在或已白化的对象返回缺失错误。
  ops[0].op.op = CEPH_OSD_OP_STAT;
  // 通过当前上下文读取操作执行到此处的对象状态。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 状态查询失败时不解码，也不更新调用方输出。
  if (ret < 0)
    return ret;
  // 使用同一游标按服务端编码顺序读取两个字段。
  auto iter = ops[0].outdata.cbegin();
  utime_t ut;
  uint64_t s;
  try {
    // 即使某个输出为空，也要依次解出字节大小和修改时间。
    decode(s, iter);
    decode(ut, iter);
  // 响应截断或格式不符时返回输入输出错误，两个输出都尚未写入。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  // 只在调用方要求时写回对象字节数。
  if (size)
    *size = s;
  // 旧接口只交回整秒，舍去修改时间的亚秒部分。
  if (mtime)
    *mtime = ut.sec();
  return 0;
}

// 查询对象大小并以实时时钟类型保留修改时间的亚秒精度。
int cls_cxx_stat2(cls_method_context_t hctx, uint64_t *size, ceph::real_time *mtime)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  int ret;
  // 与秒级接口使用相同的状态操作和响应布局。
  ops[0].op.op = CEPH_OSD_OP_STAT;
  // PG 从本次请求维护的对象状态生成响应。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 查询出错时保留原始错误，不改写任何输出。
  if (ret < 0)
    return ret;
  // 从响应头开始，先解析固定宽度的对象大小。
  auto iter = ops[0].outdata.cbegin();
  real_time ut;
  uint64_t s;
  try {
    // 先读字节数，再将时间字段直接解为实时时钟值。
    decode(s, iter);
    decode(ut, iter);
  // 两个字段全部解码成功后才允许交回结果。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  // 大小输出可省略，便于只查询修改时间。
  if (size)
    *size = s;
  // 时间输出非空时交回完整时间值，无需转换成整秒。
  if (mtime)
    *mtime = ut;
  return 0;
}

// 以缓冲链接收同步读结果，并允许调用方传入读操作标志。
int cls_cxx_read2(cls_method_context_t hctx, int ofs, int len,
                  bufferlist *outbl, uint32_t op_flags)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  int ret;
  // 选择同步读路径，让类方法在取得数据后继续处理。
  ops[0].op.op = CEPH_OSD_OP_SYNC_READ;
  // 偏移与长度按字节指定，零长度按读至对象末尾解释。
  ops[0].op.extent.offset = ofs;
  ops[0].op.extent.length = len;
  // 将调用方的标志原样传给本次读取。
  ops[0].op.flags = op_flags;
  // 由 PG 裁剪越过对象末尾的部分，并检查纠删码池是否支持同步读。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 负值直接传回，调用方原有的输出链保持不变。
  if (ret < 0)
    return ret;
  // 移交实际读出的缓冲链，避免再复制成连续内存。
  *outbl = std::move(ops[0].outdata);
  // 返回裁剪后的字节数，允许成功短读。
  return outbl->length();
}

// 将带操作标志的范围写入加入当前对象请求。
int cls_cxx_write2(cls_method_context_t hctx, int ofs, int len,
                   bufferlist *inbl, uint32_t op_flags)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 普通写从指定位置覆盖数据，不要求将旧尾部一并截掉。
  ops[0].op.op = CEPH_OSD_OP_WRITE;
  // 起点和长度按字节计，声明长度必须等于输入链的实际大小。
  ops[0].op.extent.offset = ofs;
  ops[0].op.extent.length = len;
  // 写入提示等标志仅附着在本次子操作上。
  ops[0].op.flags = op_flags;
  // 复制缓冲链引用，调用方仍保有输入链。
  ops[0].indata = *inbl;
  // PG 负责校验长度和对齐要求，并把有效写入记入请求事务。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 使用整对象写入替换原内容，旧数据中超出新长度的尾部不会保留。
int cls_cxx_write_full(cls_method_context_t hctx, bufferlist *inbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 选择整写语义，区别于从零偏移开始的普通范围覆盖。
  ops[0].op.op = CEPH_OSD_OP_WRITEFULL;
  // 固定从对象起点写入，目标长度直接取输入链字节数。
  ops[0].op.extent.offset = 0;
  ops[0].op.extent.length = inbl->length();
  // 将整条输入链提供给 PG，调用方的缓冲链仍可使用。
  ops[0].indata = *inbl;
  // 整写结果返回给方法，最终提交由外层请求负责。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 先清空对象内容，再从指定字节偏移写入新数据。
int cls_cxx_replace(cls_method_context_t hctx, int ofs, int len, bufferlist *inbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  // 两步按数组顺序在同一个请求上下文执行。
  vector<OSDOp> ops(2);
  // 截断目标大小为零，先移除旧内容以免保留旧尾部。
  ops[0].op.op = CEPH_OSD_OP_TRUNCATE;
  ops[0].op.extent.offset = 0;
  ops[0].op.extent.length = 0;
  // 第二步按给定偏移和字节数写入，起点不一定为零。
  ops[1].op.op = CEPH_OSD_OP_WRITE;
  ops[1].op.extent.offset = ofs;
  ops[1].op.extent.length = len;
  // 传入完整数据链，PG 会核对它与声明长度是否一致。
  ops[1].indata = *inbl;
  // 第一步失败会停止执行，第二步失败也由外层处理整个请求的结果。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 通过截断操作把对象大小调整到指定的字节位置。
int cls_cxx_truncate(cls_method_context_t hctx, int ofs)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 选择截断路径，PG 对不存在或已白化的对象可直接按空操作处理。
  ops[0].op.op = CEPH_OSD_OP_TRUNCATE;
  // 目标大小放在偏移字段，长度字段不表示要删除的字节数。
  ops[0].op.extent.offset = ofs;
  ops[0].op.extent.length = 0;
  // 交由 PG 检查池限制与大小上限并更新当前事务。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 指定需要清零的对象字节区间，无需构造同样大小的零缓冲区。
int cls_cxx_write_zero(cls_method_context_t hctx, int ofs, int len)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 使用清零操作，由 PG 根据对象状态处理该范围。
  ops[0].op.op = CEPH_OSD_OP_ZERO;
  // 偏移是区间起点，长度是从该位置起要清零的字节数。
  ops[0].op.extent.offset = ofs;
  ops[0].op.extent.length = len;
  // 返回 PG 对范围和存储池限制的检查及执行结果。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 读取单个扩展属性，成功时返回属性值的实际字节数。
int cls_cxx_getxattr(cls_method_context_t hctx, const char *name,
                     bufferlist *outbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 单属性读的输出就是原始值，无需按映射解码。
  op.op.op = CEPH_OSD_OP_GETXATTR;
  // 只传用户属性名的有效字节，内部前缀由 PG 补齐。
  op.op.xattr.name_len = strlen(name);
  op.indata.append(name, op.op.xattr.name_len);
  // 在当前对象的属性读取路径中查询指定名称。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);
  // 缺失等错误直接上交，保留调用方原输出链。
  if (r < 0)
    return r;

  // 将属性值移交给调用方，使其可按对象类自己的格式解码。
  *outbl = std::move(op.outdata);
  // 空属性值返回零，与属性不存在的负错误码可区分。
  return outbl->length();
}

// 读取当前对象的扩展属性集合并还原名称到值的映射。
int cls_cxx_getxattrs(cls_method_context_t hctx, map<string, bufferlist> *attrset)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 枚举全部属性时无需提供单独的名称。
  op.op.op = CEPH_OSD_OP_GETXATTRS;
  // PG 把属性集合整体编码到子操作输出中。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);
  // 请求失败时不尝试解析属性集合。
  if (r < 0)
    return r;

  // 从输出起点读取映射编码，属性值仍保持二进制形式。
  auto iter = op.outdata.cbegin();
  try {
    // 直接解入调用方提供的容器，成功状态与条目数分开。
    decode(*attrset, iter);
  // 解码失败时不能依赖容器中的内容完整。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  return 0;
}

// 将属性名和二进制缓冲链封装成一次设置扩展属性的操作。
int cls_cxx_setxattr(cls_method_context_t hctx, const char *name,
                     bufferlist *inbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 设置操作由 PG 统一检查名称长度和值大小。
  op.op.op = CEPH_OSD_OP_SETXATTR;
  // 两个长度均以字节计，属性值长度从输入链取得。
  op.op.xattr.name_len = strlen(name);
  op.op.xattr.value_len = inbl->length();
  // 按名称在前、值在后的顺序追加，名称末尾无需分隔符。
  op.indata.append(name, op.op.xattr.name_len);
  op.indata.append(*inbl);
  // PG 将属性更新加入当前请求事务，同时增加写计数供外层核对。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);

  // 传回子操作状态，类方法仍可决定是否继续执行。
  return r;
}

// 请求把当前对象回滚到指定快照对应的状态。
int cls_cxx_snap_revert(cls_method_context_t hctx, snapid_t snapid)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  // 使用对象回滚操作，快照标识放入专用字段。
  ops[0].op.op = CEPH_OSD_OP_ROLLBACK;
  // 指定回滚来源，目标对象仍由外层上下文确定。
  ops[0].op.snap.snapid = snapid;
  // 由 PG 查找快照并处理恢复依赖，直接返回其执行状态。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 从空游标请求一页无前缀限制的键值对，仍须检查是否有后续页。
int cls_cxx_map_get_all_vals(cls_method_context_t hctx, map<string, bufferlist>* vals,
                             bool *more)
{
  // 复用当前对象的请求上下文，枚举范围限定在这个对象的键值表。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  int ret;

  // 空字符串作为排他起点，空前缀允许任意前缀的键。
  string start_after;
  string filter_prefix;
  // 以无符号最大值请求尽量多的条目，PG 仍会限制条目数和编码字节数。
  uint64_t max = (uint64_t)-1;

  // 按执行端解码顺序写入起点、条目上限和前缀。
  encode(start_after, op.indata);
  encode(max, op.indata);
  encode(filter_prefix, op.indata);

  // 选择同时返回键和值的枚举操作。
  op.op.op = CEPH_OSD_OP_OMAPGETVALS;
  
  // 只执行一次枚举，此处不会自动翻页。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 读取失败时不尝试从错误响应中提取分页标志。
  if (ret < 0)
    return ret;

  // 以同一游标连续读取键值表和尾随的截断标志。
  auto iter = op.outdata.cbegin();
  try {
    // 先解出本页条目，输出容器由调用方提供。
    decode(*vals, iter);
    // 即使请求了最大条目数，也必须接收服务端标记的剩余情况。
    decode(*more, iter);
  // 任一字段解码失败都返回输入输出错误，此时表可能已经填入。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  // 成功值是本页条目数，不代表对象内的键值总数。
  return vals->size();
}

// 按排他起点分页枚举当前对象的键，省去值的传输。
int cls_cxx_map_get_keys(cls_method_context_t hctx, const string &start_obj,
			 uint64_t max_to_get, set<string> *keys,
                         bool *more)
{
  // 从类方法句柄取回负责此次键枚举的 PG 上下文。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  int ret;

  // 上一页末键作为排他游标，第二个字段以键的个数计。
  encode(start_obj, op.indata);
  encode(max_to_get, op.indata);

  // 只请求键集合，响应中没有与键对应的值。
  op.op.op = CEPH_OSD_OP_OMAPGETKEYS;

  // 由 PG 根据请求数量和服务端限制选择本页范围。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 子操作返回负值时直接传递错误，不读取结果。
  if (ret < 0)
    return ret;

  // 从编码的集合起点依次解析键和分页状态。
  auto iter = op.outdata.cbegin();
  try {
    // 解出本页有序键集合，后续可用末键继续枚举。
    decode(*keys, iter);
    // 集合后的布尔值才是服务端提供的截断指示。
    decode(*more, iter);
  // 集合或尾部标志损坏时不能把这页当作完整结果。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  // 以实际键数作为成功返回值，是否继续由输出标志说明。
  return keys->size();
}

// 按起点和前缀条件读取当前对象的一页键值对。
int cls_cxx_map_get_vals(cls_method_context_t hctx, const string &start_obj,
			 const string &filter_prefix, uint64_t max_to_get,
			 map<string, bufferlist> *vals, bool *more)
{
  // 保留外层对象上下文，只为这次分页请求构造一个子操作。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  int ret;

  // 先编码排他起点，再编码期望的最大条目数。
  encode(start_obj, op.indata);
  encode(max_to_get, op.indata);
  // 前缀是独立筛选条件，PG 可从大于起点的前缀边界开始查找。
  encode(filter_prefix, op.indata);

  // 枚举结果包含每个匹配键和对应的二进制值。
  op.op.op = CEPH_OSD_OP_OMAPGETVALS;
  
  // PG 在前缀不再匹配或达到分页限制时停止本次扫描。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 操作失败时保留原始错误，跳过结果解码。
  if (ret < 0)
    return ret;

  // 回复中键值表与截断标志共用一个顺序读取位置。
  auto iter = op.outdata.cbegin();
  try {
    // 先还原本页键值，值的业务编码留给对象类解释。
    decode(*vals, iter);
    // 由尾随标志区分匹配范围结束和本页受限。
    decode(*more, iter);
  // 即使表已解出，缺少截断标志也视为无效响应。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  // 返回实际匹配条目数，不能仅凭它小于请求上限就断定已读完。
  return vals->size();
}

// 读取对象键值表独立保存的头部原始数据。
int cls_cxx_map_read_header(cls_method_context_t hctx, bufferlist *outbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  int ret;
  // 头部读取无需编码键或范围参数。
  op.op.op = CEPH_OSD_OP_OMAPGETHEADER;
  // 在当前对象上下文读取头部，没有键值表时 PG 可返回空头部。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 失败时不覆盖调用方的输出缓冲链。
  if (ret < 0)
    return ret;

  // 将头部数据整体移出子操作，成功状态固定为零。
  *outbl = std::move(op.outdata);

  return 0;
}

// 借用批量按键查询实现单键读取，把未命中转换为明确的错误。
int cls_cxx_map_get_val(cls_method_context_t hctx, const string &key,
			bufferlist *outbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  int ret;

  // 协议要求键集合，即使只查一个键也要按集合编码。
  set<string> k;
  k.insert(key);
  // 将唯一目标键连同集合大小写入请求。
  encode(k, op.indata);

  // 指定按键查值，避免从目标键附近开始范围扫描。
  op.op.op = CEPH_OSD_OP_OMAPGETVALSBYKEYS;
  // 在当前对象上执行查询，未命中也可能得到成功的空表。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 先传播操作本身的错误，再判断是否命中。
  if (ret < 0)
    return ret;

  // 从回复起点解码批量接口返回的映射。
  auto iter = op.outdata.cbegin();
  try {
    map<string, bufferlist> m;

    // 使用局部表接收结果，避免未命中时覆盖输出缓冲链。
    decode(m, iter);
    // 请求只有一个键，非空响应的首项就是目标值。
    map<string, bufferlist>::iterator iter = m.begin();
    // 空表表示目标键缺失，与键存在但值长度为零不同。
    if (iter == m.end())
      return -ENOENT;

    // 复制值的缓冲区引用，使其在局部表销毁后仍有效。
    *outbl = iter->second;
  // 返回表的编码损坏与键不存在分开报告。
  } catch (ceph::buffer::error& e) {
    return -EIO;
  }
  return 0;
}

// 按给定键集合批量读取，允许只返回其中命中的部分。
int cls_cxx_map_get_vals_by_keys(cls_method_context_t hctx,
                                 const std::set<std::string> &keys,
                                 std::map<std::string, bufferlist> *map)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  int ret;

  // 对整个键集合编码，保留执行方需要的条目数和各键边界。
  encode(keys, op.indata);

  // 批量查询只选择指定键，无需传入枚举游标。
  op.op.op = CEPH_OSD_OP_OMAPGETVALSBYKEYS;
  // PG 将命中的键值编码为一张表。
  ret = (*pctx)->pg->do_osd_ops(*pctx, ops);
  // 查询失败时直接返回原始错误，不再解码。
  if (ret < 0)
    return ret;

  // 从子操作输出起点还原批量结果。
  auto iter = op.outdata.cbegin();
  try {
    // 直接写入调用方的映射，空表也属于成功响应。
    decode(*map, iter);
  // 解码异常表示响应格式不可用，不能依赖映射已完整填充。
  } catch (buffer::error& e) {
    return -EIO;
  }
  // 成功时返回零，命中数由结果表大小给出。
  return 0;
}

// 把单键更新包装成只含一项的批量写入。
int cls_cxx_map_set_val(cls_method_context_t hctx, const string &key,
			bufferlist *inbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  // 直接以子操作输入链为编码目标，避免再次拼装负载。
  bufferlist& update_bl = op.indata;
  map<string, bufferlist> m;
  // 保存值的缓冲链引用，调用方仍持有原输入。
  m[key] = *inbl;
  // 编码完整映射，使单键写与批量写使用相同格式。
  encode(m, update_bl);

  // 只设置给出的键，未列出的其他键不受影响。
  op.op.op = CEPH_OSD_OP_OMAPSETVALS;

  // 让 PG 把更新加入当前事务，返回值仅反映子操作执行情况。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 在一次子操作中设置调用方提供的多组键值。
int cls_cxx_map_set_vals(cls_method_context_t hctx,
			 const std::map<string, bufferlist> *map)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  // 直接引用待发子操作的输入缓冲链。
  bufferlist& update_bl = op.indata;
  // 将条目数及每对键值按映射格式编码，供事务记录使用。
  encode(*map, update_bl);

  // 采用批量设置操作，保留映射中未指定的旧键。
  op.op.op = CEPH_OSD_OP_OMAPSETVALS;

  // 复用外层写事务，由外层请求决定提交和应答时机。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 清除当前对象的键值表，保留对象本身。
int cls_cxx_map_clear(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];

  // 整表清除不需要逐个列出要删除的键。
  op.op.op = CEPH_OSD_OP_OMAPCLEAR;

  // 由 PG 检查池是否支持该操作及对象是否存在，并传回执行状态。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 用输入缓冲链替换当前对象的键值表头部。
int cls_cxx_map_write_header(cls_method_context_t hctx, bufferlist *inbl)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  // 执行前即移走调用方的输入，后续报错也不会在这里恢复它。
  op.indata = std::move(*inbl);

  // 头部以原始字节交给 PG，无需附加映射编码。
  op.op.op = CEPH_OSD_OP_OMAPSETHEADER;

  // 将头部更新纳入本次请求的事务，提交由外层处理。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 删除起始键在内、结束键在外的半开区间。
int cls_cxx_map_remove_range(cls_method_context_t hctx,
                             const std::string& key_begin,
                             const std::string& key_end)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  // 用同一输入链顺序保存范围边界。
  bufferlist& update_bl = op.indata;

  // 先写包含的下界，随后写不包含的上界。
  ::encode(key_begin, update_bl);
  ::encode(key_end, update_bl);

  // 由范围删除操作解释两个边界，无需先枚举区间内的键。
  op.op.op = CEPH_OSD_OP_OMAPRMKEYRANGE;

  // 把范围删除交给当前对象的 PG 事务路径。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 使用批量删除协议移除指定的单个键。
int cls_cxx_map_remove_key(cls_method_context_t hctx, const string &key)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  vector<OSDOp> ops(1);
  OSDOp& op = ops[0];
  bufferlist& update_bl = op.indata;
  // 用单元素集合描述删除目标，无需读取原值。
  set<string> to_rm;
  to_rm.insert(key);

  // 编码集合大小和键，匹配批量删除的输入格式。
  encode(to_rm, update_bl);

  // 按显式键集合删除，避免影响其他同前缀的键。
  op.op.op = CEPH_OSD_OP_OMAPRMKEYS;

  // 直接返回 PG 处理删除子操作的状态。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 通过当前对象的观察者列表子操作取得结构化订阅信息。
int cls_cxx_list_watchers(cls_method_context_t hctx,
			  obj_list_watch_response_t *watchers)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  // 用单个子操作承接列表的编码结果，使其存活到解码结束。
  vector<OSDOp> nops(1);
  OSDOp& op = nops[0];
  int r;

  // 请求当前对象的观察者，无需另传对象名。
  op.op.op = CEPH_OSD_OP_LIST_WATCHERS;
  // 沿用发起类调用的请求上下文查询观察者。
  r = (*pctx)->pg->do_osd_ops(*pctx, nops);
  // 子操作失败时原样返回，跳过后续列表解码。
  if (r < 0)
    return r;

  // 从回复起点读取完整的观察者响应结构。
  auto iter = op.outdata.cbegin();
  try {
    // 调用方须提供有效的响应对象以接收解码结果。
    decode(*watchers, iter);
  // 无法还原响应时报告输入输出错误，调用方不能使用未完整解码的列表。
  } catch (ceph::buffer::error& err) {
    return -EIO;
  }
  return 0;
}

// 读取所属 PG 记录的最近用户版本，不能据此推断本次写入将分配的版本。
uint64_t cls_current_version(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;

  // 直接读取 PG 信息中的版本号，范围覆盖整个 PG。
  return ctx->pg->get_last_user_version();
}

// 查询当前请求上下文累积处理的子操作数。
int cls_current_subop_num(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;

  // 计数随执行循环推进，嵌套调用也能推进它，不能用来索引外层操作数组。
  return ctx->processed_subop_count;
}

// 查询集群中处于运行状态的 OSD 共同支持的特性。
uint64_t cls_get_features(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 读取当前映射缓存的特性交集，计算时会跳过特性值为零的记录。
  return ctx->pg->get_osdmap()->get_up_osd_features();
}

// 获取发起本次请求的连接协商出的特性位。
uint64_t cls_get_client_features(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 依赖原始请求及其连接仍然有效，供类方法选择客户端可理解的编码。
  return ctx->op->get_req()->get_connection()->get_features();
}

// 查询当前映射对 OSD 发行版本的要求。
ceph_release_t cls_get_required_osd_release(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 使用集群要求的版本来决定能否采用新行为。
  return ctx->pg->get_osdmap()->require_osd_release;
}

// 查询集群要求兼容的最低客户端版本。
ceph_release_t cls_get_min_compatible_client(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 从 PG 当前使用的映射取值，这个限制与单条连接的协商结果分开维护。
  return ctx->pg->get_osdmap()->get_require_min_compat_client();
}

// 让类方法借用当前 PG 所属运行环境的只读配置。
const ConfigValues& cls_get_config_values(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 返回配置对象的引用，调用方没有取得独立的配置副本。
  return *ctx->pg->get_cct()->_conf.operator->();
}

// 向类方法提供请求原有对象信息的只读视图。
const object_info_t& cls_get_object_info(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 这里取原状态，当前操作正在修改的状态另存于上下文的新对象副本。
  return ctx->obs->oi;
}

// 按当前对象的存在状态决定能否返回快照集合序号。
int cls_get_snapset_seq(cls_method_context_t hctx, uint64_t *snap_seq) {
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 对象不存在时直接失败，白化标记只有在仍有快照克隆时才允许查询。
  if (!ctx->new_obs.exists || (ctx->new_obs.oi.is_whiteout() &&
                               ctx->obc->ssc->snapset.clones.empty())) {
    // 无可查询的快照集合时保留调用方原输出值。
    return -ENOENT;
  }
  // 从对象上下文的快照集合取序号，不能用克隆个数替代。
  *snap_seq = ctx->obc->ssc->snapset.seq;
  return 0;
}

// 将块数据写入与对固定类方法的调用编排为同一请求内的两个子操作。
int cls_cxx_chunk_write_and_set(cls_method_context_t hctx, int ofs, int len,
				bufferlist *write_inbl, uint32_t op_flags,
				bufferlist *set_inbl, int set_len)
{
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext **)hctx;
  // 第二步使用固定的类名和方法名，执行时仍须从注册表找到对应方法。
  char cname[] = "cas";
  char method[] = "chunk_set";

  // 操作数组的顺序决定先写数据，再执行对象类调用。
  vector<OSDOp> ops(2);
  ops[0].op.op = CEPH_OSD_OP_WRITE;
  // 写入起点和长度均以字节计，写标志只传给第一步。
  ops[0].op.extent.offset = ofs;
  ops[0].op.extent.length = len;
  ops[0].op.flags = op_flags;
  // 复制输入缓冲链，PG 会检查实际数据大小是否与声明长度相符。
  ops[0].indata = *write_inbl;

  // 第二步按普通类调用协议构造独立负载。
  ops[1].op.op = CEPH_OSD_OP_CALL;
  // 名称长度不含字符串终止符，参数长度由调用方单独提供。
  ops[1].op.cls.class_len = strlen(cname);
  ops[1].op.cls.method_len = strlen(method);
  ops[1].op.cls.indata_len = set_len;
  // 按类名、方法名、参数的顺序拼接，使执行方能按各段长度切分。
  ops[1].indata.append(cname, ops[1].op.cls.class_len);
  ops[1].indata.append(method, ops[1].op.cls.method_len);
  // 追加整条参数链，调用方需让声明的字节数与它一致。
  ops[1].indata.append(*set_inbl);

  // 共享外层事务，第一步返回未被忽略的错误时不会执行第二步。
  return (*pctx)->pg->do_osd_ops(*pctx, ops);
}

// 查询给定块对象名在当前对象清单及其快照中的引用情况。
int cls_get_manifest_ref_count(cls_method_context_t hctx, string fp_oid)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;
  // 传入原请求以便克隆不可读时等待恢复，负值表示此次未取得计数。
  return ctx->pg->get_manifest_ref_count(ctx->obc, fp_oid, ctx->op);
}

// 获取本地对象存储后端的最小分配粒度，单位为字节。
uint64_t cls_get_osd_min_alloc_size(cls_method_context_t hctx) {
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;

  // 由当前 PG 转询所在 OSD 的存储后端。
  return ctx->pg->get_min_alloc_size();
}

// 查询当前对象所属存储池的条带宽度，单位为字节。
uint64_t cls_get_pool_stripe_width(cls_method_context_t hctx)
{
  PrimaryLogPG::OpContext *ctx = *(PrimaryLogPG::OpContext **)hctx;

  // 直接使用池参数，不能用本地后端的分配粒度代替。
  return ctx->pg->get_pool().stripe_width;
}

// 在外层子操作两次执行之间保留各源对象的输出及原操作地址。
struct GatherFinisher : public PrimaryLogPG::OpFinisher {
  // 按源对象名为异步读取分别保留输出缓冲链。
  std::map<std::string, bufferlist> src_obj_buffs;
  // 借用原请求中的操作，汇集回调把整体返回码写回该操作。
  OSDOp *osd_op;
  // 构造时只记录操作地址，实际结果由后续异步读取填充。
  GatherFinisher(OSDOp *osd_op_) : osd_op(osd_op_) {}
  // 此接口本身不汇总数据，类方法通过取回接口读取已保存的结果。
  int execute() override {
    // 返回零不代表各源读取成功，实际状态保存在原操作中。
    return 0;
  }
};

// 为指定池中的多个源对象发起同一类方法调用并挂起当前请求。
int cls_cxx_gather(cls_method_context_t hctx, const std::set<std::string> &src_objs, const std::string& pool,
		   const char *cls, const char *method, bufferlist& inbl)
{
  // 从方法句柄取回由 PG 继续持有的请求上下文。
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext**)hctx;
  // 按当前子操作下标关联后续重入，要求该下标对应外层请求中的调用。
  int subop_num = (*pctx)->current_osd_subop_num;
  // 保存原操作的地址，让恢复路径能读取汇集完成码。
  OSDOp *osd_op = &(*(*pctx)->ops)[subop_num];
  // 先把状态的所有权交给请求上下文，函数返回后各输出位置仍需有效。
  auto [iter, inserted] = (*pctx)->op_finishers.emplace(std::make_pair(subop_num, std::make_unique<GatherFinisher>(osd_op)));
  // 同一下标必须尚未登记完成器，重入时应取回结果而非再次发起。
  ceph_assert(inserted);
  // 插入成功后才能按本次创建的具体类型访问表内对象。
  auto &gather = *static_cast<GatherFinisher*>(iter->second.get());
  // 为每个不同的源对象预建一个输出位置，供后续按名发起读取。
  for (const auto &obj : src_objs) {
    gather.src_obj_buffs[obj] = bufferlist();
  }
  // PG 发起异步读并返回进行中状态，汇集回调确认请求仍有效后才重新执行上下文。
  return (*pctx)->pg->start_cls_gather(*pctx, &gather.src_obj_buffs, pool, cls, method, inbl);
}

// 类方法重入时按当前子操作下标取回各源输出和整体状态。
int cls_cxx_get_gathered_data(cls_method_context_t hctx, std::map<std::string, bufferlist> *results)
{
  // 无论是否发起过汇集，都需要可写的结果容器。
  ceph_assert(results);
  PrimaryLogPG::OpContext **pctx = (PrimaryLogPG::OpContext**)hctx;
  PrimaryLogPG::OpFinisher* op_finisher = nullptr;
  // 尚无完成器时沿用零返回值，调用方还需检查结果集合。
  int r = 0;
  {
    // 与发起阶段使用同一索引，不能用累计执行次数代替。
    auto op_finisher_it = (*pctx)->op_finishers.find((*pctx)->current_osd_subop_num);
    // 找到时只借用指针，完成器仍由请求上下文持有。
    if (op_finisher_it != (*pctx)->op_finishers.end()) {
      op_finisher = op_finisher_it->second.get();
    }
  }
  // 首次进入没有保存的状态，清除调用方上次留下的结果。
  if (op_finisher == nullptr) {
    results->clear();
  } else {
    // 这里依赖该下标保存的确实是汇集完成器，没有运行时类型检查。
    GatherFinisher *gf = (GatherFinisher*)op_finisher;
    // 将所有缓冲链移交给调用方，重复取回不能依赖原数据仍在。
    *results = std::move(gf->src_obj_buffs);
    // 即使汇集失败也已移交结果，须同时检查回调写回的返回码。
    r = gf->osd_op->rval;
  }
  // 返回整体状态，不能用结果表是否非空判断所有读取都成功。
  return r;
}

// although at first glance the implementation looks the same as in
// crimson-osd, it's different b/c of how the dout macro expands.
int cls_log(int level, const char *format, ...)
{
   if (!ClassHandler::get_instance().cct->_conf->subsys.should_gather(dout_subsys, level)) {
     // if this early exit becomes visible in profiling, switch to
     // the static, compile-time check as the dout does.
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
