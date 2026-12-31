// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "objclass/objclass.h"
#include "cls/refcount/cls_refcount_ops.h"

#include "include/compat.h"

using std::string;

using ceph::bufferlist;

CLS_VER(1,0)
CLS_NAME(refcount)

// 四个方法共用目标对象上的这一项扩展属性，整份引用状态一起读写。
#define REFCOUNT_ATTR "refcount"

// 空字符串是通配引用在映射中的键，具体归属另存于 wildcard_owner。
static string wildcard_tag;

// 在当前对象操作中读取引用，调用方每次传入新建的状态以接收旧版本可能缺少的字段。
static int read_refcount(cls_method_context_t hctx, bool implicit_ref, obj_refcount *objr)
{
  bufferlist bl;
  // 先清空活动引用，缺属性时由本次请求决定初始集合。
  objr->refs.clear();
  // 通过同一操作上下文读取属性，成功值是属性字节数。
  int ret = cls_cxx_getxattr(hctx, REFCOUNT_ATTR, &bl);
  // 只有缺少属性才走兼容路径，不能把其他读取错误当作空集合。
  if (ret == -ENODATA) {
    // 调用方承认旧对象自带一份引用时，先在内存中补出通配键。
    if (implicit_ref) {
      objr->refs[wildcard_tag] = true;
    }
    // 关闭兼容模式时得到空集合，两种情况都无需在这里写回。
    return 0;
  }
  // 保留底层错误，防止后续修改覆盖未能读出的状态。
  if (ret < 0)
    return ret;

  try {
    auto iter = bl.cbegin();
    // 按属性自身的版本恢复活动标签、已释放标签和通配归属。
    decode(*objr, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: read_refcount(): failed to decode refcount entry\n");
    // 存储中的状态无法解码，以 I/O 错误区别于请求参数错误。
    return -EIO;
  }

  return 0;
}

// 写回前裁剪防重放记录，再把整份状态交给当前对象事务。
static int set_refcount(cls_method_context_t hctx, struct obj_refcount& objr)
{
  // retired tags only stop a replayed put from dropping a wildcard that has no owner
  // 通配键已消失或已有归属时，其他标签的重放无需再靠历史集合拦截。
  if (!objr.refs.count(wildcard_tag) || !objr.wildcard_owner.empty()) {
    objr.retired_refs.clear();
  }

  bufferlist bl;

  // 归属是否为空决定了编码时允许的最低解码版本。
  encode(objr, bl);

  // 在当前操作内追加设置属性的子操作，事务由外层 OSD 路径提交。
  int ret = cls_cxx_setxattr(hctx, REFCOUNT_ATTR, &bl);
  // 属性过大等写入错误必须传回调用方，内存修改不能算作成功。
  if (ret < 0)
    return ret;

  return 0;
}

// 为目标标签取得一份引用，成功时仅返回状态码。
static int cls_rc_refcount_get(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_refcount_get_op op;
  try {
    // 先解出目标标签和兼容开关，新版请求还可携带源标签。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rc_refcount_get(): failed to decode entry\n");
    // 请求格式无效时直接拒绝，尚未读取对象属性。
    return -EINVAL;
  }

  obj_refcount objr;
  // 缺少属性时按请求决定是否为原对象保留一份隐式引用。
  int ret = read_refcount(hctx, op.implicit_ref, &objr);
  // 读取失败时禁止用新标签重建属性。
  if (ret < 0)
    return ret;

  CLS_LOG(10, "cls_rc_refcount_get() tag=%s\n", op.tag.c_str());

  // 相同键重复赋值仍只占一份引用，且后面的归属判断已能看到目标标签。
  objr.refs[op.tag] = true;

  // a source with a ref of its own, live or retired, doesn't own the wildcard
  // 只给尚未认领的通配键分配归属，源标签与目标相同时也会被活动集合排除。
  // 空源标签会匹配通配键本身，因此旧请求不会认领它。
  if (objr.refs.count(wildcard_tag) && objr.wildcard_owner.empty() &&
      !objr.refs.count(op.src_tag) && !objr.retired_refs.count(op.src_tag)) {
    objr.wildcard_owner = op.src_tag;
  }

  // 将新引用和可能变化的归属放在同一次属性更新中。
  ret = set_refcount(hctx, objr);
  // 写回失败时把错误交给发起这次调用的写操作。
  if (ret < 0)
    return ret;

  return 0;
}

// 释放指定引用，移除最后一个键时一并删除目标对象。
static int cls_rc_refcount_put(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_refcount_put_op op;
  try {
    // 解出本次释放使用的标签和是否允许通配回退。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rc_refcount_put(): failed to decode entry\n");
    // 无法确定释放目标时拒绝请求，避免误删引用。
    return -EINVAL;
  }

  obj_refcount objr;
  // 沿用请求中的兼容开关，以便旧对象的首次释放也能找到通配键。
  int ret = read_refcount(hctx, op.implicit_ref, &objr);
  // 属性读取或解码失败时不能继续判断是否只剩一份引用。
  if (ret < 0)
    return ret;

  // 集合本来就空属于无效释放，与非空集合中没找到标签的重放不同。
  if (objr.refs.empty()) {// shouldn't happen!
    CLS_LOG(0, "ERROR: cls_rc_refcount_put() was called without any references!\n");
    return -EINVAL;
  }

  CLS_LOG(10, "cls_rc_refcount_put() tag=%s\n", op.tag.c_str());

  // 优先精确匹配，只有找不到指定键时才考虑替代引用。
  auto iter = objr.refs.find(op.tag);
  // 允许隐式引用且通配键无主或属于该标签时，才可回退到通配键。
  if (iter == objr.refs.end() && op.implicit_ref &&
      (objr.wildcard_owner.empty() || objr.wildcard_owner == op.tag)) {
    iter = objr.refs.find(wildcard_tag);
    // 先在局部状态中清除归属，若下方提前返回则不会写回。
    objr.wildcard_owner.clear();
  }

  // 没有可删的键或该标签已释放时直接成功，防止重放再消耗无主通配引用。
  if (iter == objr.refs.end() || objr.retired_refs.count(op.tag))
    return 0;

  // 记录请求标签以识别重放，实际命中的键可能是空字符串。
  objr.retired_refs.insert(op.tag);
  // 按查找结果只移除一项，随后以剩余键数决定对象去留。
  objr.refs.erase(iter);

  // 最后一份引用消失后直接返回删除子操作的结果，无需再写空属性。
  if (objr.refs.empty()) {
    return cls_cxx_remove(hctx);
  }

  // 仍有引用时写回剩余键，并按通配键状态决定是否保留释放记录。
  ret = set_refcount(hctx, objr);
  // 写回失败时向上返回错误，不能对调用者报告释放成功。
  if (ret < 0)
    return ret;

  return 0;
}

// 用调用者给出的完整标签列表替换状态，无需先读取旧属性。
static int cls_rc_refcount_set(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_refcount_set_op op;
  try {
    // 先验证整个列表的编码，避免把损坏的请求当作空列表。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_refcount_set(): failed to decode entry\n");
    // 请求解码失败时不进入删除或替换路径。
    return -EINVAL;
  }

  // 显式给出空列表表示删除整个对象，直接传回删除结果。
  if (!op.refs.size()) {
    return cls_cxx_remove(hctx);
  }

  // 从新状态开始，旧的释放记录和通配归属不会沿用。
  obj_refcount objr;
  // 逐个标签写入映射，列表中的重复项只形成一份引用。
  for (auto iter = op.refs.begin(); iter != op.refs.end(); ++iter) {
    objr.refs[*iter] = true;
  }

  // 将重建的集合整体写入对象属性。
  int ret = set_refcount(hctx, objr);
  // 底层无法保存新集合时原样返回错误。
  if (ret < 0)
    return ret;

  return 0;
}

// 只读查询当前引用标签，对外隐藏释放记录和通配归属。
static int cls_rc_refcount_read(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_refcount_read_op op;
  try {
    decode(op, in_iter);
  // 读取请求中的兼容开关，决定缺属性时如何展示引用。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_rc_refcount_read(): failed to decode entry\n");
    return -EINVAL;
  // 无效请求不生成标签列表。
  }

  obj_refcount objr;

  cls_refcount_read_ret read_ret;
  // 与增减引用共用读取规则，补出的通配键仅用于本次响应。
  int ret = read_refcount(hctx, op.implicit_ref, &objr);
  // 读取失败时返回错误，避免让调用方误以为对象没有引用。
  if (ret < 0)
    return ret;

  // 按映射键序收集标签，通配键保留为空字符串，不替换成所有者。
  for (auto iter = objr.refs.begin(); iter != objr.refs.end(); ++iter) {
    read_ret.refs.push_back(iter->first);
  }

  // 将列表编码到类方法输出缓冲区，由外层调用一并返回。
  encode(read_ret, *out);

  return 0;
}

// 加载对象类时把客户端使用的类名和方法描述绑定到服务端实现。
CLS_INIT(refcount)
{
  CLS_LOG(0, "Loaded refcount class!");

  // 类句柄确定注册目标，下面四个句柄分别接收各方法的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_refcount_get;
  cls_method_handle_t h_refcount_put;
  cls_method_handle_t h_refcount_set;
  cls_method_handle_t h_refcount_read;

  using namespace cls::refcount;
  // 使用共享的类名，使请求中的 refcount 能定位到本类。
  cls_register(ClassId::name, &h_class);
  // 注册器从各方法描述中取得权限标记，供 OSD 核对实际读写。
  ClassRegistrar<ClassId> cls(h_class);

  // 取得引用会改写属性，虽名为 get 仍须注册为读写方法。
  cls.register_cxx_method(method::get,  cls_rc_refcount_get,  &h_refcount_get);
  // 释放引用既可能更新属性，也可能删除对象。
  cls.register_cxx_method(method::put,  cls_rc_refcount_put,  &h_refcount_put);
  // 整体替换与空列表删除共用同一个写入口。
  cls.register_cxx_method(method::set,  cls_rc_refcount_set,  &h_refcount_set);
  // 只有查询方法以只读权限注册并返回编码后的标签列表。
  cls.register_cxx_method(method::read, cls_rc_refcount_read, &h_refcount_read);

  return;
}

