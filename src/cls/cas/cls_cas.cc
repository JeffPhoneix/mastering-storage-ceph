// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "objclass/objclass.h"
#include "cls_cas_ops.h"
#include "cls_cas_internal.h"

#include "include/compat.h"
#include "osd/osd_types.h"


using ceph::bufferlist;
using ceph::decode;

// 声明加载器识别的类版本和名称，请求体的版本由各自的编码器管理。
CLS_VER(1,0)
CLS_NAME(cas)


//
// helpers
//

// 从当前分块的扩展属性恢复引用表，区分对象缺失和仅缺属性。
static int chunk_read_refcount(
  cls_method_context_t hctx,
  chunk_refs_t *objr)
{
  bufferlist bl;
  // 先丢弃旧表，缺属性时调用者得到按完整对象记账的空表。
  objr->clear();
  // 经典 OSD 在当前操作上下文执行 GETXATTR，成功值是属性字节数。
  int ret = cls_cxx_getxattr(hctx, CHUNK_REFCOUNT_ATTR, &bl);
  // 已有对象尚未记录引用时允许从零开始，无需解码空缓冲区。
  if (ret == -ENODATA) {
    return 0;
  }
  // 保留对象不存在的错误，只有携带完整数据的入口能据此新建分块。
  if (ret < 0)
    return ret;

  try {
    auto iter = bl.cbegin();
    // 按属性中的类型标记还原引用粒度和对应的计数。
    decode(*objr, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: chunk_read_refcount(): failed to decode refcount entry\n");
    // 属性损坏时禁止按空表继续写入，以免覆盖原有引用。
    return -EIO;
  }

  return 0;
}

// 将更新后的整张引用表写回当前分块，方法返回时外层事务仍由 OSD 管理。
static int chunk_set_refcount(
  cls_method_context_t hctx,
  const struct chunk_refs_t& objr)
{
  bufferlist bl;

  // 普通编码保留当前粒度，写属性时没有调用按大小降级的 dynamic_encode。
  encode(objr, bl);

  // 通过同一上下文把 SETXATTR 交给外层对象操作。
  int ret = cls_cxx_setxattr(hctx, CHUNK_REFCOUNT_ATTR, &bl);
  // 写入失败直接上报，本地引用表的变化不能作为成功依据。
  if (ret < 0)
    return ret;

  return 0;
}


//
// methods
//

// 对缺失分块写入数据并建立首条引用，对已有分块按请求决定是否比对内容。
static int chunk_create_or_get_ref(cls_method_context_t hctx,
				   bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_cas_chunk_create_or_get_ref_op op;
  try {
    // 先解出来源、标志和完整数据，再访问目标分块。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: failed to decode entry\n");
    // 请求体解码失败属于参数错误，区别于已存属性损坏。
    return -EINVAL;
  }

  chunk_refs_t objr;
  // 先读引用属性，同时用返回码判断目标对象是否存在。
  int ret = chunk_read_refcount(hctx, &objr);
  // 只有目标对象缺失才写入数据，缺属性的已有对象走复用分支。
  if (ret == -ENOENT) {
    // new chunk; init refs
    CLS_LOG(10, "create oid=%s\n",
	    op.source.oid.name.c_str());
    // 将完整分块写入当前操作上下文，后续属性更新沿用该上下文。
    ret = cls_cxx_write_full(hctx, &op.data);
    // 数据写失败就停止，不能再为本次请求登记来源。
    if (ret < 0) {
      return ret;
    }
    // 在已清空的表中登记首条引用。
    objr.get(op.source);
    // 首条引用与分块数据进入同一个目标对象事务。
    ret = chunk_set_refcount(hctx, objr);
    // 将属性错误交还外层操作，方法内不单独提交数据写入。
    if (ret < 0) {
      return ret;
    }
  // 其他读取错误无法证明分块缺失，直接返回以免覆盖数据。
  } else if (ret < 0) {
    return ret;
  } else {
    // existing chunk; inc ref
    // 仅在调用者设置校验位时读取已有内容，默认直接增加引用。
    if (op.flags & cls_cas_chunk_create_or_get_ref_op::FLAG_VERIFY) {
      bufferlist old;
      // 从字节偏移零读到末尾，此处未检查读取返回码。
      cls_cxx_read(hctx, 0, 0, &old);
      // 实际比较的是读回缓冲区与请求数据，读取失败没有独立的错误分支。
      if (!old.contents_equal(op.data)) {
	// 内容不符时拒绝复用，引用表尚未修改。
	return -ENOMSG;
      }
    }
    CLS_LOG(10, "inc ref oid=%s\n",
	    op.source.oid.name.c_str());

    // 同一来源再次引用同一分块也要增加一次计数。
    objr.get(op.source);

    // 复用路径只写引用属性，保留已有分块内容。
    ret = chunk_set_refcount(hctx, objr);
    // 属性更新失败时把错误传给调用者。
    if (ret < 0) {
      return ret;
    }
  }
  // 成功只返回状态码，输出缓冲区不携带计数。
  return 0;
}

// 为已存在的分块增加一次引用，请求中没有可用于创建分块的数据。
static int chunk_get_ref(cls_method_context_t hctx,
			 bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_cas_chunk_get_ref_op op;
  try {
    // 从调用参数恢复要登记的来源对象。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: failed to decode entry\n");
    // 来源无法解码时在访问属性前拒绝请求。
    return -EINVAL;
  }

  chunk_refs_t objr;
  // 从目标分块读取现有计数，缺属性时从空表开始。
  int ret = chunk_read_refcount(hctx, &objr);
  // 对象不存在或属性损坏都向上传递，此入口不补写分块。
  if (ret < 0) {
    CLS_LOG(1, "ERROR: failed to read attr\n");
    return ret;
  }

  // existing chunk; inc ref
  CLS_LOG(10, "oid=%s\n", op.source.oid.name.c_str());
  
  // 按当前表的精度登记一次来源。
  objr.get(op.source);

  // 写回增加后的表，供后续释放引用时查找。
  ret = chunk_set_refcount(hctx, objr);
  // 写回失败时返回底层错误，不能仅凭内存计数判定成功。
  if (ret < 0) {
    return ret;
  }
  return 0;
}

// 释放一次引用，成功扣减后根据表是否为空决定是否删除整个分块。
static int chunk_put_ref(cls_method_context_t hctx,
			 bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls_cas_chunk_put_ref_op op;
  try {
    // 解出请求指定的来源，用于选择要扣减的记录。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: failed to decode entry\n");
    // 参数损坏时不尝试删除引用。
    return -EINVAL;
  }

  chunk_refs_t objr;
  // 先取得目标分块当前的引用表示和计数。
  int ret = chunk_read_refcount(hctx, &objr);
  // 读取失败时不能判断是否为最后一次引用。
  if (ret < 0)
    return ret;

  // 只有当前粒度能匹配到记录时才允许扣减，粗粒度表无法核对完整来源。
  if (!objr.put(op.source)) {
    CLS_LOG(10, "oid=%s (no ref)\n", op.source.oid.name.c_str());
    // 没有可扣记录时保留分块，即使读到的是空表也不删除。
    return -ENOLINK;
  }

  // 成功扣减后才检查引用是否已耗尽。
  if (objr.empty()) {
    CLS_LOG(10, "oid=%s (last ref)\n", op.source.oid.name.c_str());
    // 直接返回删除操作的状态，无需再写一份空属性。
    return cls_cxx_remove(hctx);
  }

  CLS_LOG(10, "oid=%s (dec)\n", op.source.oid.name.c_str());
  // 仍有引用时保留数据，仅替换引用属性。
  ret = chunk_set_refcount(hctx, objr);
  // 写回失败时把错误传给外层请求。
  if (ret < 0)
    return ret;

  return 0;
}

// 在来源对象上按分块名称查询清单，计数通过方法返回值传递。
static int references_chunk(cls_method_context_t hctx,
			    bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  // 查询键仅含分块对象名，不含池号或偏移。
  std::string fp_oid;
  bufferlist indata, outdata;
  try {
    // 与客户端直接编码字符串的格式对应，这里没有引用操作结构头。
    decode (fp_oid, in_iter);
  }
  catch (ceph::buffer::error& e) {
    // 名称无法解码时不查询清单。
    return -EINVAL;
  }
  CLS_LOG(10, "fp_oid: %s \n", fp_oid.c_str());

  // 经典 OSD 统计头对象的匹配项，再计入快照克隆产生的正引用增量。
  int ret = cls_get_manifest_ref_count(hctx, fp_oid);
  // 正计数和负错误码都原样返回，包括等待恢复时的重试信号。
  if (ret) {
    return ret;
  }
  // 仅把零次命中转换为无链接错误。
  return -ENOLINK;
}

// 加载 cas 类时将共享的方法描述绑定到服务端实现。
CLS_INIT(cas)
{
  CLS_LOG(0, "Loaded cas class!");

  // 类句柄用于后续注册，四个方法句柄分别接收各自的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_chunk_create_or_get_ref;
  cls_method_handle_t h_chunk_get_ref;
  cls_method_handle_t h_chunk_put_ref;
  cls_method_handle_t h_references_chunk;

  using namespace cls::cas;
  // 用调用端使用的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);

  // 注册器从方法描述取得读写标志，供 OSD 分派时检查。
  ClassRegistrar<ClassId> cls(h_class);

  // 创建或复用需要读取属性，也可能写入数据。
  cls.register_cxx_method(method::chunk_create_or_get_ref, chunk_create_or_get_ref, &h_chunk_create_or_get_ref);
  // 增加引用要先读表再写回，因此同样声明读写权限。
  cls.register_cxx_method(method::chunk_get_ref, chunk_get_ref, &h_chunk_get_ref);
  // 释放引用还可能删除分块，必须允许写操作。
  cls.register_cxx_method(method::chunk_put_ref, chunk_put_ref, &h_chunk_put_ref);
  // 清单查询只读取来源对象的引用关系。
  cls.register_cxx_method(method::references_chunk, references_chunk, &h_references_chunk);

  return;
}

