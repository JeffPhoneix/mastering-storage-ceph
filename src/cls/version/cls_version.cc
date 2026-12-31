// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "objclass/objclass.h"

#include "cls/version/cls_version_ops.h"

#include "include/compat.h"

using std::list;

using ceph::bufferlist;

// 向对象类加载器声明 version 插件及其版本，属性内容另有编码版本。
CLS_VER(1,0)
CLS_NAME(version)


// 所有方法在目标对象上共用这一扩展属性，保存应用层版本。
#define VERSION_ATTR "ceph.objclass.version"

// 把完整版本加入当前对象操作的事务，返回时尚不能据此判断是否落盘。
static int set_version(cls_method_context_t hctx, struct obj_version *objv)
{
  bufferlist bl;

  // 属性只存 obj_version，去掉客户端 set 请求的外层封装。
  encode(*objv, bl);

  CLS_LOG(20, "cls_version: set_version %s:%d", objv->tag.c_str(), (int)objv->ver);

  // 复用调用方的操作上下文执行 SETXATTR，属性和同批数据一起更新。
  int ret = cls_cxx_setxattr(hctx, VERSION_ATTR, &bl);
  // 属性写入失败时把原错误交给外层操作决定是否中止。
  if (ret < 0)
    return ret;

  return 0;
}

// 递增遇到缺失版本时，先建立一条带随机标签的版本序列。
static int init_version(cls_method_context_t hctx, struct obj_version *objv)
{
#define TAG_LEN 24
  // 为 24 个 Base64 字符和末尾的空字符留出空间。
  char buf[TAG_LEN + 1];

  // 让重新初始化的对象即使序号相同也能通过标签区分。
  int ret = cls_gen_rand_base64(buf, sizeof(buf));
  // 随机数生成或编码失败时直接退出，避免写入残缺标签。
  if (ret < 0)
    return ret;

  // 起点为 1，调用方仍会在条件通过后再加一。
  objv->ver = 1;
  objv->tag = buf;

  CLS_LOG(20, "cls_version: init_version %s:%d", objv->tag.c_str(), (int)objv->ver);

  // 先把初值写入当前事务，后面的条件检查也使用这份初值。
  return set_version(hctx, objv);
}

/* implicit create should be true only if called from a write operation (set, inc), never from a read operation (read, check) */
// 读取对象版本，由调用方法决定缺失时能否在事务中创建初值。
static int read_version(cls_method_context_t hctx, obj_version *objv, bool implicit_create)
{
  bufferlist bl;
  // GETXATTR 成功返回属性字节数，负值才表示读取失败。
  int ret = cls_cxx_getxattr(hctx, VERSION_ATTR, &bl);
  // 本次属性查询找不到对象或找不到键时都按版本缺失处理。
  if (ret == -ENOENT || ret == -ENODATA) {
    // 此处只清零序号，当前各入口传入的新构造版本已有空标签。
    objv->ver = 0;

    // 只有递增路径传入真值，初始化失败也由它接收错误。
    if (implicit_create) {
      return init_version(hctx, objv);
    }
    // 读和检查沿用零版本，不给对象补写属性。
    return 0;
  }
  // 其他读取错误不能当作首次访问，否则可能覆盖已有版本。
  if (ret < 0)
    return ret;

  try {
    auto iter = bl.cbegin();
    // 从属性值直接恢复序号和标签，不按 read 的回包格式解码。
    decode(*objv, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: read_version(): failed to decode version entry\n");
    // 属性损坏时终止本次读取，递增路径也不会重新初始化。
    return -EIO;
  }
  CLS_LOG(20, "cls_version: read_version %s:%d", objv->tag.c_str(), (int)objv->ver);

  return 0;
}

// 按请求指定的序号和标签直接覆盖，若需防止并发覆盖须在同批操作中先检查。
static int cls_version_set(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_version_set_op op;
  try {
    // 解开 set 请求后才能取出要写的完整版本。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_version_get(): failed to decode entry\n");
    // 请求解码失败时本方法尚未写属性，向调用方报告参数错误。
    return -EINVAL;
  }

  // 原样写入，允许调用方指定空标签或比旧值更小的序号。
  int ret = set_version(hctx, &op.objv);
  // 写失败透传错误，成功只返回状态码。
  if (ret < 0)
    return ret;

  return 0;
}

// 所有条件都针对同一份当前版本，任一不满足即停止检查。
static bool check_conds(list<obj_version_cond>& conds, obj_version& objv)
{
  // 空列表允许无条件递增。
  if (conds.empty())
    return true;

  // 依请求顺序逐项判断，前一项通过不会改变下一项的比较值。
  for (list<obj_version_cond>::iterator iter = conds.begin(); iter != conds.end(); ++iter) {
    obj_version_cond& cond = *iter;
    // 每项自带比较基准，当前对象版本始终在比较式左侧。
    obj_version& v = cond.ver;
    CLS_LOG(20, "cls_version: check_version %s:%d (cond=%d)", v.tag.c_str(), (int)v.ver, (int)cond.cond);

    switch (cond.cond) {
      // 占位条件不限制当前版本，继续检查后续项。
      case VER_COND_NONE:
	break;
      case VER_COND_EQ:
	// 完全相等要求序号和标签都匹配，能识别同号但已换标签的对象。
	if (!objv.compare(&v))
	  return false;
	break;
      case VER_COND_GT:
	// 严格大于只比较序号，即使标签不同也可能通过。
	if (!(objv.ver > v.ver))
	  return false;
	break;
      case VER_COND_GE:
	// 当前序号恰好达到下限时允许通过。
	if (!(objv.ver >= v.ver))
	  return false;
	break;
      case VER_COND_LT:
	// 达到或超过给定序号就不再满足严格小于。
	if (!(objv.ver < v.ver))
	  return false;
	break;
      case VER_COND_LE:
	// 上限本身仍在允许范围内。
	if (!(objv.ver <= v.ver))
	  return false;
	break;
      case VER_COND_TAG_EQ:
	// 只要求标签一致，允许同一标签下的序号已推进。
	if (objv.tag.compare(v.tag) != 0)
	  return false;
	break;
      case VER_COND_TAG_NE:
	// 标签相同即拒绝，序号变化无法满足换标签的条件。
	if (objv.tag.compare(v.tag) == 0)
	  return false;
	break;
    }
  }

  return true;
}

// 两个递增入口共用此实现，是否附加限制由请求中的条件列表决定。
static int cls_version_inc(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_version_inc_op op;
  try {
    // 即使无条件递增也要解出请求结构，空列表与空输入不同。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_version_get(): failed to decode entry\n");
    // 在可能创建版本之前拒绝损坏的请求。
    return -EINVAL;
  }

  obj_version objv;
  // 以属性中的版本为准，缺失时先写入序号 1 和新标签。
  int ret = read_version(hctx, &objv, true);
  // 读取或初始化失败时没有可供判断的基准。
  if (ret < 0)
    return ret;
  
  // 比较的是递增前的值，首次初始化后检查的序号为 1 而非 0。
  if (!check_conds(op.conds, objv)) {
    // 未设 FAILOK 时冲突会中止外层操作，本次初始化也不会单独提交。
    return -ECANCELED;
  }
  // 只推进序号，首次无条件递增由 1 变为 2。
  objv.inc();

  // 把最终版本写回同一属性，客户端不会收到新版本正文。
  ret = set_version(hctx, &objv);
  // 不能仅凭内存中的序号已增加就返回成功。
  if (ret < 0)
    return ret;

  return 0;
}

// 在复合操作中设置只读前置检查，让后续子操作依赖当前版本。
static int cls_version_check(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_version_check_op op;
  try {
    decode(op, in_iter);
  // 先解出全部条件，避免把损坏的输入当作空列表放行。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_version_get(): failed to decode entry\n");
    // 请求解码失败与版本冲突分别返回不同错误。
    return -EINVAL;
  }

  obj_version objv;
  // 禁止隐式创建，缺少属性时用零序号和空标签参与比较。
  int ret = read_version(hctx, &objv, false);
  // 属性访问失败不能解释为条件不匹配。
  if (ret < 0)
    return ret;

  // 与条件递增共用比较规则，但通过后不改变版本。
  if (!check_conds(op.conds, objv)) {
    CLS_LOG(20, "cls_version: failed condition check");
    // 默认使同批后续子操作停止，调用方可重新读取版本后再决定是否重试。
    return -ECANCELED;
  }

  return 0;
}

// 读取无需请求参数，成功时通过输出缓冲区交回带封装的版本。
static int cls_version_read(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  obj_version objv;

  cls_version_read_ret read_ret;
  // 直接填充回包成员，缺失时保留只读路径的零版本。
  int ret = read_version(hctx, &read_ret.objv, false);
  // 读取失败就不编码，避免客户端误收默认值。
  if (ret < 0)
    return ret;

  // 外层结构与客户端解码器配对，方法状态码单独返回。
  encode(read_ret, *out);

  return 0;
}

// 类加载时把客户端可见的方法名绑定到服务端入口。
CLS_INIT(version)
{
  CLS_LOG(0, "Loaded version class!");

  cls_handle_t h_class;
  cls_method_handle_t h_version_set;
  cls_method_handle_t h_version_inc;
  cls_method_handle_t h_version_inc_conds;
  cls_method_handle_t h_version_read;
  cls_method_handle_t h_version_check_conds;

  using namespace cls::version;
  // 使用与客户端相同的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);

  // 注册器从方法描述中提取读写标志，供 OSD 校验实际访问。
  ClassRegistrar<ClassId> cls(h_class);

  // 显式设置只需一次属性写，注册时声明读写权限。
  cls.register_cxx_method(method::set, cls_version_set, &h_version_set);
  // 无条件递增沿用带条件的请求格式。
  cls.register_cxx_method(method::inc, cls_version_inc, &h_version_inc);
  // 独立的方法名仍指向同一个读取、检查和写回流程。
  cls.register_cxx_method(method::inc_conds, cls_version_inc, &h_version_inc_conds);
  // 只读方法通过输出缓冲区返回版本。
  cls.register_cxx_method(method::read, cls_version_read, &h_version_read);
  // 条件检查也只读，调用者通过返回码得知是否匹配。
  cls.register_cxx_method(method::check_conds, cls_version_check, &h_version_check_conds);

  return;
}

