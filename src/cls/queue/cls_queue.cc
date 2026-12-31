// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include <errno.h>

#include "objclass/objclass.h"
#include "cls/queue/cls_queue_types.h"
#include "cls/queue/cls_queue_ops.h"
#include "cls/queue/cls_queue_const.h"
#include "cls/queue/cls_queue_src.h"

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

// 导出对象类版本与名称，加载时再由下方注册函数绑定方法。
CLS_VER(1,0)
CLS_NAME(queue)

// 从类调用的输入缓冲区恢复初始化参数，在当前对象上建立空队列。
static int cls_queue_init(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  cls_queue_init_op op;
  try {
    // 先完整解出容量和应用附加数据，再允许访问对象。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_queue_init_op(): failed to decode entry\n");
    // 请求编码不完整时直接拒绝，避免进入允许重建无效队头的初始化路径。
    return -EINVAL;
  }

  // 把重复初始化或写头失败的状态原样交给 OSD。
  return queue_init(hctx, op);
}

// 容量查询无需请求体，成功时通过输出缓冲区返回数据区字节数。
static int cls_queue_get_capacity(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cls_queue_get_capacity_ret op_ret;
  // 从对象头恢复建队时划定的容量。
  auto ret = queue_get_capacity(hctx, op_ret);
  // 读头失败时不编码尚未赋值的容量。
  if (ret < 0) {
    return ret;
  }

  // 按客户端期待的返回结构编码，方法返回值单独表示执行状态。
  encode(op_ret, *out);
  return 0;
}

// 在同一对象操作上下文中追加一批记录并回写队尾。
static int cls_queue_enqueue(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto iter = in->cbegin();
  cls_queue_enqueue_op op;
  try {
    // 按向量顺序解出各条负载，记录前缀由服务端生成。
    decode(op, iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_queue_enqueue: failed to decode input data \n");
    // 入参损坏时整批拒绝，不尝试写入已解出的部分。
    return -EINVAL;
  }

  cls_queue_head head;
  // 读取当前首尾游标和环形区边界，供整批入队共用。
  auto ret = queue_read_head(hctx, head);
  // 无法确定空闲区时禁止按默认游标写数据。
  if (ret < 0) {
    return ret;
  }

  // 逐条安排对象写入，并在内存队头中推进尾游标。
  ret = queue_enqueue(hctx, op, head);
  // 中途失败直接上报，跳过本次队头回写。
  if (ret < 0) {
    return ret;
  }

  //Write back head
  // 把新队尾写入同一操作上下文，事务提交由外层 OSD 负责。
  return queue_write_head(hctx, head);
}

// 按请求给定的范围读取一页记录，不推进持久化队首。
static int cls_queue_list_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  cls_queue_list_op op;
  try {
    // 按请求版本解出起点、条数上限和可选终点。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_queue_list_entries(): failed to decode input data\n");
    // 请求解码失败与后续查询得到空页通过错误码区分。
    return -EINVAL;
  }

  cls_queue_head head;
  // 用本次读到的首尾位置限定扫描区间。
  auto ret = queue_read_head(hctx, head);
  // 队头不可读时没有可返回的有效续读位置。
  if (ret < 0) {
    return ret;
  }

  cls_queue_list_ret op_ret;
  // 由环形区扫描逻辑组装记录及下一页起点。
  ret = queue_list_entries(hctx, op, op_ret, head);
  // 即使已解析出部分记录，扫描出错也不编码该页。
  if (ret < 0) {
    return ret;
  }

  // 将截断标志、续读标记和记录一起交回调用方。
  encode(op_ret, *out);
  return 0;
}

// 按排他终点清除队首前缀并保存新的队首位置。
static int cls_queue_remove_entries(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();
  cls_queue_remove_op op;
  try {
    // 这里只解出字符串，游标的代次和偏移留给删除逻辑解析。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(5, "ERROR: cls_queue_remove_entries: failed to decode input data\n");
    // 请求体解码失败时尚未发起清零操作。
    return -EINVAL;
  }

  cls_queue_head head;
  // 读取当前队首以确定从哪里开始清零。
  auto ret = queue_read_head(hctx, head);
  // 读头错误直接返回，不能凭终点推断删除区间。
  if (ret < 0) {
    return ret;
  }
  // 清零成功后在内存中将队首移到保留区的起点。
  ret = queue_remove_entries(hctx, op, head);
  // 区间无效或清零失败时不回写队头。
  if (ret < 0) {
    return ret;
  }
  // 空队列和重复终点也会走到这里，写头错误仍会返回。
  return queue_write_head(hctx, head);
}

// 加载 queue 类时登记五个入口，供 OSD 按类名和方法名分派。
CLS_INIT(queue)
{
  CLS_LOG(0, "Loaded queue class!");

  // 类句柄确定方法归属，下面的句柄分别接收各方法的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_queue_init;
  cls_method_handle_t h_queue_get_capacity;
  cls_method_handle_t h_queue_enqueue;
  cls_method_handle_t h_queue_list_entries;
  cls_method_handle_t h_queue_remove_entries;
 
  using namespace cls::queue;
  // 使用与客户端方法描述一致的类名注册。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述取得读写标志，供 OSD 核对实际访问。
  ClassRegistrar<ClassId> cls(h_class);

  // 初始化要先检查已有队头，再写入初始布局。
  cls.register_cxx_method(method::init,           cls_queue_init,           &h_queue_init);
  // 容量查询只读取队头。
  cls.register_cxx_method(method::get_capacity,   cls_queue_get_capacity,   &h_queue_get_capacity);
  // 批量入队同时写记录和队头。
  cls.register_cxx_method(method::enqueue,        cls_queue_enqueue,        &h_queue_enqueue);
  // 列举只读取记录，消费确认由删除方法承担。
  cls.register_cxx_method(method::list_entries,   cls_queue_list_entries,   &h_queue_list_entries);
  // 删除需要清零数据并更新队首。
  cls.register_cxx_method(method::remove_entries, cls_queue_remove_entries, &h_queue_remove_entries);
  return;
}

