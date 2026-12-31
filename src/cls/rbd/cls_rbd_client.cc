// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "cls/rbd/cls_rbd_client.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/rbd_types.h"
#include "include/rados/librados.hpp"
#include "include/neorados/RADOS.hpp"
#include "common/bit_vector.hpp"

#include <errno.h>

namespace librbd {
// 操作上的 exec 把类名、方法名和参数追加到请求，IoCtx 上的 exec 则直接执行。
namespace cls_client {

using std::map;
using std::set;
using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

using namespace cls::rbd;

// 将初始化头对象所需的布局和特性打包为一次类调用。
void create_image(librados::ObjectWriteOperation *op, uint64_t size,
                  uint8_t order, uint64_t features,
                  const std::string &object_prefix, int64_t data_pool_id)
{
  bufferlist bl;
  // 首字段是镜像逻辑长度，单位为字节。
  encode(size, bl);
  // 对象大小由指数确定，不能直接传入对象字节数。
  encode(order, bl);
  // 服务端拒绝未知特性位，也不允许创建时直接设置内部 OPERATIONS 位。
  encode(features, bl);
  // 数据对象名使用此前缀，头对象名由提交操作时的目标决定。
  encode(object_prefix, bl);
  // 独立数据池特性与池编号必须配套，未启用时传负一，否则服务端返回参数错误。
  encode(data_pool_id, bl);

  // CreateRequest 已在同一写操作中追加独占创建，提交后释放自己的完成对象引用。
  // 写头成功才进入条带配置，-EEXIST 直接转为 -EBADF，其他错误先尝试清理标识和目录项。
  op->exec(method::create, bl);
}

// 为单独初始化头对象构造同步写操作。
int create_image(librados::IoCtx *ioctx, const std::string &oid,
                 uint64_t size, uint8_t order, uint64_t features,
                 const std::string &object_prefix, int64_t data_pool_id)
{
  // 这里没有独占创建检查，类方法仅在读取 object_prefix 得到 -ENOENT 时继续初始化。
  librados::ObjectWriteOperation op;
  // 与异步创建路径共用字段顺序。
  create_image(&op, size, order, features, object_prefix, data_pool_id);

  // 类方法把布局、初始快照序号和时间戳一并写入头对象的 OMAP，这里只等待这次操作。
  return ioctx->operate(oid, &op);
}

// 为刷新镜像信息追加特性查询。
void get_features_start(librados::ObjectReadOperation *op, bool read_only)
{
  bufferlist bl;
  // 保留协议中的快照槽位，服务端实际读取镜像级特性。
  encode(static_cast<uint64_t>(CEPH_NOSNAP), bl);
  // 打开镜像时先传 true，刷新时排除可变的非主站只读标志，再按其余标志和快照选择掩码。
  encode(read_only, bl);
  // RefreshRequest 持有组合回包，完成回调先解出大小，再从同一游标读取特性。
  op->exec(method::get_features, bl);
}

// 从当前游标依次取出完整位集和访问模式要求的位集。
int get_features_finish(bufferlist::const_iterator *it, uint64_t *features,
                        uint64_t *incompatible_features)
{
  try {
    // 先保留镜像的全部特性，供上层选择功能路径。
    decode(*features, *it);
    // 刷新回调在整组解码成功后才检查此子集，含本客户端未知的位时返回 -ENOSYS。
    decode(*incompatible_features, *it);
  } catch (const ceph::buffer::error &err) {
    // 第二项截断时第一项已写出，刷新回调会跳过后续的标志、快照上下文和锁信息。
    return -EBADMSG;
  }

  return 0;
}

// 独立查询时由本函数持有回包直至两个掩码解码完毕。
int get_features(librados::IoCtx *ioctx, const std::string &oid,
                 bool read_only, uint64_t *features,
                 uint64_t *incompatible_features)
{
  librados::ObjectReadOperation op;
  // 将调用者的访问意图传到类方法。
  get_features_start(&op, read_only);

  bufferlist out_bl;
  // 向指定头对象发起一次同步读取。
  int r = ioctx->operate(oid, &op, &out_bl);
  // 读操作失败时保留原错误，两个输出都还未写入。
  if (r < 0) {
    return r;
  }

  // 单项查询从包首开始，组合查询则由调用者传入当前位置。
  auto it = out_bl.cbegin();
  // 原样返回解码结果，不在这里拒绝客户端不认识的特性位。
  return get_features_finish(&it, features, incompatible_features);
}

// 向头对象追加按位修改特性的请求。
void set_features(librados::ObjectWriteOperation *op, uint64_t features,
                  uint64_t mask)
{
  bufferlist bl;
  // 先传目标位值，再指出哪些位参与变更。
  encode(features, bl);
  encode(mask, bl);

  // 服务端拒绝掩码中的内部位，剔除未知位，再分别校验允许开启和关闭的位。
  op->exec(method::set_features, bl);
}

// 用一次同步操作修改指定镜像的特性。
int set_features(librados::IoCtx *ioctx, const std::string &oid,
                  uint64_t features, uint64_t mask)
{
  librados::ObjectWriteOperation op;
  // 复用掩码更新协议，避免客户端先读再覆盖整个位集。
  set_features(&op, features, mask);

  return ioctx->operate(oid, &op);
}

// 头对象本身即可定位数据对象名前缀，无需输入字段。
void get_object_prefix_start(librados::ObjectReadOperation *op)
{
  bufferlist bl;
  op->exec(method::get_object_prefix, bl);
}

// 按字符串格式消费前缀，不拼接对象序号。
int get_object_prefix_finish(bufferlist::const_iterator *it,
                             std::string *object_prefix)
{
  try {
    decode(*object_prefix, *it);
  } catch (const ceph::buffer::error &err) {
    // 长度或内容不完整时不能据此构造对象名。
    return -EBADMSG;
  }
  return 0;
}

// 在指定头对象上查询命名信息。
int get_object_prefix(librados::IoCtx *ioctx, const std::string &oid,
                      std::string *object_prefix)
{
  librados::ObjectReadOperation op;
  get_object_prefix_start(&op);

  bufferlist out_bl;
  // 先检查读取结果，避免将头对象缺失解释成空前缀。
  int r = ioctx->operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 将包首交给与组合读取共用的字符串解码器。
  return get_object_prefix_finish(&it, object_prefix);
}

// 从头对象查询数据所在的池。
void get_data_pool_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  op->exec(method::get_data_pool, bl);
}

// 保留有符号池编号以识别未配置独立池的情形。
int get_data_pool_finish(bufferlist::const_iterator *it, int64_t *data_pool_id) {
  try {
    decode(*data_pool_id, *it);
  } catch (const ceph::buffer::error &err) {
    // 回包损坏不能按默认池处理。
    return -EBADMSG;
  }
  return 0;
}

// 同步取得后续数据请求所需的池编号。
int get_data_pool(librados::IoCtx *ioctx, const std::string &oid,
                  int64_t *data_pool_id) {
  librados::ObjectReadOperation op;
  get_data_pool_start(&op);

  bufferlist out_bl;
  // 查询失败时不擅自回退到元数据池。
  int r = ioctx->operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 只有读成功后才解释池编号哨兵。
  return get_data_pool_finish(&it, data_pool_id);
}

// 通过快照编号选择要读取的镜像长度。
void get_size_start(librados::ObjectReadOperation *op, snapid_t snap_id)
{
  bufferlist bl;
  // 当前版本使用无快照哨兵，历史版本传真实编号。
  encode(snap_id, bl);
  op->exec(method::get_size, bl);
}

// 按协议而非形参顺序解析布局。
int get_size_finish(bufferlist::const_iterator *it, uint64_t *size,
                    uint8_t *order)
{
  try {
    // 对象大小为二的该次幂个字节。
    decode(*order, *it);
    decode(*size, *it);
  } catch (const ceph::buffer::error &err) {
    // 即使指数完整也不能使用缺失长度的布局。
    return -EBADMSG;
  }
  return 0;
}

// 同一次读取取得所选版本的长度和对象大小指数。
int get_size(librados::IoCtx *ioctx, const std::string &oid,
             snapid_t snap_id, uint64_t *size, uint8_t *order)
{
  librados::ObjectReadOperation op;
  get_size_start(&op, snap_id);

  bufferlist out_bl;
  // 查不到指定快照时将错误交还调用方。
  int r = ioctx->operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 解码器负责把线上顺序映射回输出参数。
  return get_size_finish(&it, size, order);
}

// 独立提交头对象上的长度更新。
int set_size(librados::IoCtx *ioctx, const std::string &oid,
             uint64_t size)
{
  librados::ObjectWriteOperation op;
  // 将新长度交给与组合写相同的编码入口。
  set_size(&op, size);
  return ioctx->operate(oid, &op);
}

// 为调整镜像容量追加头部更新。
void set_size(librados::ObjectWriteOperation *op, uint64_t size)
{
  bufferlist bl;
  // 传入调整后的绝对长度，不传增量。
  encode(size, bl);
  op->exec(method::set_size, bl);
}

// 选择当前镜像或某个快照的状态位。
void get_flags_start(librados::ObjectReadOperation *op, snapid_t snap_id) {
  bufferlist in_bl;
  encode(static_cast<snapid_t>(snap_id), in_bl);
  op->exec(method::get_flags, in_bl);
}

// 从组合回包取出该版本的标志位。
int get_flags_finish(bufferlist::const_iterator *it, uint64_t *flags) {
  try {
    decode(*flags, *it);
  } catch (const ceph::buffer::error &err) {
    // 缺失的标志字段不能视为所有位均已清除。
    return -EBADMSG;
  }
  return 0;
}

// 查询一个版本的标志供上层判断映射等状态。
int get_flags(librados::IoCtx *ioctx, const std::string &oid,
              snapid_t snap_id, uint64_t *flags)
{
  librados::ObjectReadOperation op;
  get_flags_start(&op, snap_id);

  bufferlist out_bl;
  // 读取失败时不使用标志输出。
  int r = ioctx->operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 只消费本次查询对应的位集。
  return get_flags_finish(&it, flags);
}

// 将掩码修改限定到指定快照或当前版本。
void set_flags(librados::ObjectWriteOperation *op, snapid_t snap_id,
               uint64_t flags, uint64_t mask)
{
  bufferlist inbl;
  // 协议将目标值和有效位放在快照编号之前。
  encode(flags, inbl);
  encode(mask, inbl);
  encode(snap_id, inbl);
  // 由类方法在目标对象上合并所选位。
  op->exec(method::set_flags, inbl);
}

// 独立请求镜像正在使用的操作特性。
void op_features_get_start(librados::ObjectReadOperation *op)
{
  bufferlist in_bl;
  op->exec(method::op_features_get, in_bl);
}

// 取出上层判断能否执行管理操作所需的位集。
int op_features_get_finish(bufferlist::const_iterator *it, uint64_t *op_features)
{
  try {
    decode(*op_features, *it);
  } catch (const ceph::buffer::error &err) {
    // 无法解码时不能推断所有操作都可用。
    return -EBADMSG;
  }
  return 0;
}

// 通过头对象读取操作兼容性信息。
int op_features_get(librados::IoCtx *ioctx, const std::string &oid,
                    uint64_t *op_features)
{
  librados::ObjectReadOperation op;
  op_features_get_start(&op);

  bufferlist out_bl;
  // 保留类方法返回的错误以便调用者决定兼容策略。
  int r = ioctx->operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 成功后才提取操作特性。
  return op_features_get_finish(&it, op_features);
}

// 按掩码请求更新操作特性。
void op_features_set(librados::ObjectWriteOperation *op,
                     uint64_t op_features, uint64_t mask)
{
  bufferlist inbl;
  // 目标位值在前，参与更新的位范围在后。
  encode(op_features, inbl);
  encode(mask, inbl);
  op->exec(method::op_features_set, inbl);
}

// 独立提交操作特性的局部修改。
int op_features_set(librados::IoCtx *ioctx, const std::string &oid,
                    uint64_t op_features, uint64_t mask)
{
  librados::ObjectWriteOperation op;
  // 让服务端针对现有位集执行掩码更新。
  op_features_set(&op, op_features, mask);

  return ioctx->operate(oid, &op);
}

// 旧协议按子镜像版本一次查询父标识和重叠长度。
void get_parent_start(librados::ObjectReadOperation *op, snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::get_parent, bl);
}

// 将旧协议的分散字段还原为父描述和字节范围。
int get_parent_finish(bufferlist::const_iterator *it,
                      cls::rbd::ParentImageSpec *pspec,
                      uint64_t *parent_overlap)
{
  // 先清除复用结构中的命名空间，旧回包不会覆盖它。
  *pspec = {};
  try {
    // 池编号、镜像标识和快照编号共同定位父数据。
    decode(pspec->pool_id, *it);
    decode(pspec->image_id, *it);
    decode(pspec->snap_id, *it);
    // 最后一项给出子镜像可从父级继承的前缀字节数。
    decode(*parent_overlap, *it);
  } catch (const ceph::buffer::error &) {
    // 部分父标识不足以定位继承范围。
    return -EBADMSG;
  }
  return 0;
}

// 同步读取旧版父子关系。
int get_parent(librados::IoCtx *ioctx, const std::string &oid,
               snapid_t snap_id, cls::rbd::ParentImageSpec *pspec,
               uint64_t *parent_overlap)
{
  librados::ObjectReadOperation op;
  get_parent_start(&op, snap_id);

  bufferlist out_bl;
  // 读取失败时不把输出解释为无父镜像。
  int r = ioctx->operate(oid, &op, &out_bl);
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 由旧解码器消费同一条记录中的标识和长度。
  return get_parent_finish(&it, pspec, parent_overlap);
}

// 在子镜像头上同步登记旧版父关系。
int set_parent(librados::IoCtx *ioctx, const std::string &oid,
               const cls::rbd::ParentImageSpec &pspec, uint64_t parent_overlap)
{
  librados::ObjectWriteOperation op;
  // 使用旧字段布局以适配旧类方法。
  set_parent(&op, pspec, parent_overlap);
  return ioctx->operate(oid, &op);
}

// 将父快照位置和继承长度拆成旧协议字段。
void set_parent(librados::ObjectWriteOperation *op,
                const cls::rbd::ParentImageSpec &pspec,
                uint64_t parent_overlap) {
  // 旧格式没有命名空间槽位，不能无损表示跨命名空间的父描述。
  assert(pspec.pool_namespace.empty());

  bufferlist in_bl;
  // 先定位父快照，再给出从起点继承的字节数。
  encode(pspec.pool_id, in_bl);
  encode(pspec.image_id, in_bl);
  encode(pspec.snap_id, in_bl);
  encode(parent_overlap, in_bl);

  // 更新的是子头中的父信息，父侧子索引另行维护。
  op->exec(method::set_parent, in_bl);
}

// 提交旧版解除父关系的请求。
int remove_parent(librados::IoCtx *ioctx, const std::string &oid)
{
  librados::ObjectWriteOperation op;
  remove_parent(&op);
  return ioctx->operate(oid, &op);
}

// 旧方法直接以目标头对象确定要解除的关系。
void remove_parent(librados::ObjectWriteOperation *op)
{
  bufferlist inbl;
  op->exec(method::remove_parent, inbl);
}

// 刷新先组合查询父标识和重叠范围，仅在新版调用返回 -EOPNOTSUPP 时改用旧版 get_parent。
void parent_get_start(librados::ObjectReadOperation* op) {
  bufferlist in_bl;
  op->exec(method::parent_get, in_bl);
}

// 使用结构体解码保留父池命名空间。
int parent_get_finish(bufferlist::const_iterator* it,
                      cls::rbd::ParentImageSpec* parent_image_spec) {
  try {
    decode(*parent_image_spec, *it);
  } catch (const ceph::buffer::error &) {
    // 格式错误时不能退化成空父描述。
    return -EBADMSG;
  }
  return 0;
}

// 单独读取头部保存的父标识。
int parent_get(librados::IoCtx* ioctx, const std::string &oid,
               cls::rbd::ParentImageSpec* parent_image_spec) {
  librados::ObjectReadOperation op;
  parent_get_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 单独查询直接返回操作错误，不在此处重发旧版请求。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  r = parent_get_finish(&it, parent_image_spec);
  // 服务端调用成功仍可能遇到结构解码失败。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 用子版本编号查找该版本的继承边界。
void parent_overlap_get_start(librados::ObjectReadOperation* op,
                              snapid_t snap_id) {
  bufferlist in_bl;
  encode(snap_id, in_bl);
  op->exec(method::parent_overlap_get, in_bl);
}

// 保留可选值的存在标记以区分缺失和零长度。
int parent_overlap_get_finish(bufferlist::const_iterator* it,
                              std::optional<uint64_t>* parent_overlap) {
  try {
    decode(*parent_overlap, *it);
  } catch (const ceph::buffer::error &) {
    // 可选值编码损坏与合法空值分开报告。
    return -EBADMSG;
  }
  return 0;
}

// 同步取得某个版本的继承长度。
int parent_overlap_get(librados::IoCtx* ioctx, const std::string &oid,
                       snapid_t snap_id,
                       std::optional<uint64_t>* parent_overlap) {
  librados::ObjectReadOperation op;
  parent_overlap_get_start(&op, snap_id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 请求失败不能推断该版本已解除父关系。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  r = parent_overlap_get_finish(&it, parent_overlap);
  // 解析存在标记或长度失败时原样传递解码错误。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 将新版父快照描述和重连意图交给头对象。
void parent_attach(librados::ObjectWriteOperation* op,
                   const cls::rbd::ParentImageSpec& parent_image_spec,
                   uint64_t parent_overlap, bool reattach) {
  bufferlist in_bl;
  // 结构体携带池命名空间，随后给出继承字节数。
  encode(parent_image_spec, in_bl);
  encode(parent_overlap, in_bl);
  // 由服务端结合已有父关系判断是否允许重新挂接。
  encode(reattach, in_bl);
  op->exec(method::parent_attach, in_bl);
}

// 在指定子头上同步执行父关系变更。
int parent_attach(librados::IoCtx *ioctx, const std::string &oid,
                  const cls::rbd::ParentImageSpec& parent_image_spec,
                  uint64_t parent_overlap, bool reattach) {
  librados::ObjectWriteOperation op;
  parent_attach(&op, parent_image_spec, parent_overlap, reattach);
  return ioctx->operate(oid, &op);
}

// 由类方法根据头部已有状态解除当前父关系。
void parent_detach(librados::ObjectWriteOperation* op) {
  bufferlist in_bl;
  op->exec(method::parent_detach, in_bl);
}

// 单独提交子镜像头的解除操作。
int parent_detach(librados::IoCtx *ioctx, const std::string &oid) {
  librados::ObjectWriteOperation op;
  parent_detach(&op);
  return ioctx->operate(oid, &op);
}

// 同步向旧版子索引登记克隆。
int add_child(librados::IoCtx *ioctx, const std::string &oid,
              const cls::rbd::ParentImageSpec &pspec,
              const std::string &c_imageid)
{
  librados::ObjectWriteOperation op;
  // 以索引对象为目标，父快照位置放入载荷。
  add_child(&op, pspec, c_imageid);
  return ioctx->operate(oid, &op);
}

// 为旧索引拼出父快照键和新增成员。
void add_child(librados::ObjectWriteOperation *op,
               const cls::rbd::ParentImageSpec& pspec,
               const std::string &c_imageid)
{
  // 旧索引键只含池编号、镜像标识和快照编号。
  assert(pspec.pool_namespace.empty());

  bufferlist in;
  encode(pspec.pool_id, in);
  encode(pspec.image_id, in);
  encode(pspec.snap_id, in);
  // 最后一个标识属于子镜像，不能并入父键。
  encode(c_imageid, in);

  op->exec(method::add_child, in);
}

// 从旧版父快照索引删除指定成员。
void remove_child(librados::ObjectWriteOperation *op,
                  const cls::rbd::ParentImageSpec &pspec,
                  const std::string &c_imageid)
{
  // 删除时必须沿用创建索引时的命名空间限制。
  assert(pspec.pool_namespace.empty());

  bufferlist in;
  encode(pspec.pool_id, in);
  encode(pspec.image_id, in);
  encode(pspec.snap_id, in);
  // 指定要剔除的单个子镜像，保留同键下的其他成员。
  encode(c_imageid, in);
  op->exec(method::remove_child, in);
}

// 向索引对象提交一次成员删除。
int remove_child(librados::IoCtx *ioctx, const std::string &oid,
                 const cls::rbd::ParentImageSpec &pspec,
                 const std::string &c_imageid)
{
  librados::ObjectWriteOperation op;
  remove_child(&op, pspec, c_imageid);
  return ioctx->operate(oid, &op);
}

// 仅按旧协议的三段父键查询子集合。
void get_children_start(librados::ObjectReadOperation *op,
                        const cls::rbd::ParentImageSpec &pspec) {
  bufferlist in_bl;
  encode(pspec.pool_id, in_bl);
  encode(pspec.image_id, in_bl);
  encode(pspec.snap_id, in_bl);
  op->exec(method::get_children, in_bl);
}

// 将旧索引返回的子标识还原为集合。
int get_children_finish(bufferlist::const_iterator *it,
                        std::set<std::string>* children) {
  try {
    decode(*children, *it);
  } catch (const ceph::buffer::error &err) {
    // 集合截断时不能据已读成员判断还有哪些克隆。
    return -EBADMSG;
  }
  return 0;
}

// 在给定索引对象内列出父快照的子项。
int get_children(librados::IoCtx *ioctx, const std::string &oid,
                 const cls::rbd::ParentImageSpec &pspec, set<string>& children)
{
  librados::ObjectReadOperation op;
  get_children_start(&op, pspec);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 读错时保留原错误，避免把索引缺失当成空集合。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_children_finish(&it, &children);
}

// 按编号请求整条快照信息。
void snapshot_get_start(librados::ObjectReadOperation *op, snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::snapshot_get, bl);
}

// 按快照结构的版本规则恢复各字段。
int snapshot_get_finish(bufferlist::const_iterator* it,
                        cls::rbd::SnapshotInfo* snap_info)
{
  try {
    decode(*snap_info, *it);
  } catch (const ceph::buffer::error &err) {
    // 结构不完整时返回坏消息错误。
    return -EBADMSG;
  }
  return 0;
}

// 独立读取头对象中的快照记录。
int snapshot_get(librados::IoCtx *ioctx, const std::string &oid,
                 snapid_t snap_id, cls::rbd::SnapshotInfo* snap_info)
{
  librados::ObjectReadOperation op;
  snapshot_get_start(&op, snap_id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 找不到该快照时不尝试解码。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return snapshot_get_finish(&it, snap_info);
}

// 把快照名称、编号和命名空间交给头对象登记。
void snapshot_add(librados::ObjectWriteOperation *op, snapid_t snap_id,
                  const std::string &snap_name,
                  const cls::rbd::SnapshotNamespace &snap_namespace)
{
  bufferlist bl;
  // 线上先放名称再放编号，与函数形参顺序相反。
  encode(snap_name, bl);
  encode(snap_id, bl);
  // 命名空间区分用户快照和内部快照等不同用途。
  encode(snap_namespace, bl);
  op->exec(method::snapshot_add, bl);
}

// 用稳定编号定位待移除的头部快照记录。
void snapshot_remove(librados::ObjectWriteOperation *op, snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::snapshot_remove, bl);
}

// 修改名称时保留原快照编号。
void snapshot_rename(librados::ObjectWriteOperation *op,
                     snapid_t src_snap_id,
                     const std::string &dst_name)
{
  bufferlist bl;
  // 源编号避免依赖可能已变化的旧名称。
  encode(src_snap_id, bl);
  encode(dst_name, bl);
  op->exec(method::snapshot_rename, bl);
}

// 请求将指定快照转入回收站命名空间。
void snapshot_trash_add(librados::ObjectWriteOperation *op,
                        snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::snapshot_trash_add, bl);
}

// 在组合读取中请求写入所需的快照上下文。
void get_snapcontext_start(librados::ObjectReadOperation *op)
{
  bufferlist bl;
  op->exec(method::get_snapcontext, bl);
}

// 先恢复快照上下文，再检查其顺序约束。
int get_snapcontext_finish(bufferlist::const_iterator *it,
                           ::SnapContext *snapc)
{
  try {
    decode(*snapc, *it);
  } catch (const ceph::buffer::error &err) {
    // 编码截断时停止消费后续组合结果。
    return -EBADMSG;
  }
  // 序列号须在允许范围内且不小于首项，后续编号须逐项减小。
  if (!snapc->is_valid()) {
    // 结构能解码但序列关系不合法，也按坏消息处理。
    return -EBADMSG;
  }
  return 0;
}

// 从头对象同步读取并校验快照上下文。
int get_snapcontext(librados::IoCtx *ioctx, const std::string &oid,
                    ::SnapContext *snapc)
{
  librados::ObjectReadOperation op;
  get_snapcontext_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 对象读取失败时不能用空列表代替。
  if (r < 0) {
    return r;
  }

  auto bl_it = out_bl.cbegin();
  // 即使读操作成功也要将上下文校验结果返回上层。
  return get_snapcontext_finish(&bl_it, snapc);
}

// 兼容按单个字段读取快照名称的旧路径。
void get_snapshot_name_start(librados::ObjectReadOperation *op,
                             snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::get_snapshot_name, bl);
}

// 旧方法只返回名称字符串。
int get_snapshot_name_finish(bufferlist::const_iterator *it,
                             std::string *name)
{
  try {
    decode(*name, *it);
  } catch (const ceph::buffer::error &err) {
    // 名称长度与剩余字节不符时拒绝该条记录。
    return -EBADMSG;
  }
  return 0;
}

// 单独提交旧版名称查询。
int get_snapshot_name(librados::IoCtx *ioctx, const std::string &oid,
                      snapid_t snap_id, std::string *name)
{
  librados::ObjectReadOperation op;
  get_snapshot_name_start(&op, snap_id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 保留快照已不存在等查询错误。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_snapshot_name_finish(&it, name);
}

// 请求指定快照自身的时间戳。
void get_snapshot_timestamp_start(librados::ObjectReadOperation *op,
                                  snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::get_snapshot_timestamp, bl);
}

// 按时间类型读取秒和亚秒部分。
int get_snapshot_timestamp_finish(bufferlist::const_iterator *it,
                                  utime_t *timestamp)
{
  try {
    decode(*timestamp, *it);
  } catch (const ceph::buffer::error &err) {
    // 时间字段缺损时无法确定快照时刻。
    return -EBADMSG;
  }
  return 0;
}

// 从镜像头读取所选快照的时间。
int get_snapshot_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                           snapid_t snap_id, utime_t *timestamp)
{
  librados::ObjectReadOperation op;
  get_snapshot_timestamp_start(&op, snap_id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 读取失败时不合成默认时间。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_snapshot_timestamp_finish(&it, timestamp);
}

// 旧镜像头使用独立的快照添加方法。
void old_snapshot_add(librados::ObjectWriteOperation *op,
                      snapid_t snap_id, const std::string &snap_name)
{
  bufferlist bl;
  // 旧协议以名称开头且没有命名空间字段。
  encode(snap_name, bl);
  encode(snap_id, bl);
  op->exec(method::snap_add, bl);
}

// 旧格式删除只接受快照名。
void old_snapshot_remove(librados::ObjectWriteOperation *op,
                         const std::string &snap_name)
{
  bufferlist bl;
  encode(snap_name, bl);
  op->exec(method::snap_remove, bl);
}

// 旧格式改名仍以编号定位源快照。
void old_snapshot_rename(librados::ObjectWriteOperation *op,
                         snapid_t src_snap_id, const std::string &dst_name)
{
  bufferlist bl;
  encode(src_snap_id, bl);
  encode(dst_name, bl);
  op->exec(method::snap_rename, bl);
}

// 从旧头对象一次请求全部快照信息。
void old_snapshot_list_start(librados::ObjectReadOperation *op) {
  bufferlist in_bl;
  op->exec(method::snap_list, in_bl);
}

// 将交错编码的旧记录拆入按下标对应的三个容器。
int old_snapshot_list_finish(bufferlist::const_iterator *it,
                             std::vector<string> *names,
                             std::vector<uint64_t> *sizes,
                             ::SnapContext *snapc) {
  try {
    uint32_t num_snaps;
    // 序列号描述上下文进度，紧随的数量才决定记录条数。
    decode(snapc->seq, *it);
    decode(num_snaps, *it);

    // 先统一输出长度，保证同一条快照可写入三个对应位置。
    names->resize(num_snaps);
    sizes->resize(num_snaps);
    snapc->snaps.resize(num_snaps);
    // 每轮按编号、逻辑字节数、名称消费一整条记录。
    for (uint32_t i = 0; i < num_snaps; ++i) {
      decode(snapc->snaps[i], *it);
      decode((*sizes)[i], *it);
      decode((*names)[i], *it);
    }
  } catch (const ceph::buffer::error &err) {
    // 截断时容器已调整长度，不能按其大小判断成功记录数。
    return -EBADMSG;
  }
  return 0;
}

// 同步取得旧头中的快照表和序列号。
int old_snapshot_list(librados::IoCtx *ioctx, const std::string &oid,
                      std::vector<string> *names,
                      std::vector<uint64_t> *sizes,
                      ::SnapContext *snapc)
{
  librados::ObjectReadOperation op;
  old_snapshot_list_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 头部访问失败时跳过整表解析。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  // 旧表需要逐条拆解，不能直接套用新版上下文解码。
  return old_snapshot_list_finish(&it, names, sizes, snapc);
}

// 询问服务端对象类所支持的特性范围。
void get_all_features_start(librados::ObjectReadOperation *op) {
  bufferlist in;
  // 创建流程可在目录对象上协商能力，此时镜像头还未建立。
  op->exec(method::get_all_features, in);
}

// 从回包中取得类方法公布的能力集合。
int get_all_features_finish(bufferlist::const_iterator *it,
                            uint64_t *all_features) {
  try {
    decode(*all_features, *it);
  } catch (const ceph::buffer::error &err) {
    // 创建请求仅在协商成功时取默认特性与服务端能力的交集，读取或解码失败则沿用原值。
    return -EBADMSG;
  }
  return 0;
}

// 为创建时的能力选择读取服务端特性。
int get_all_features(librados::IoCtx *ioctx, const std::string &oid,
                     uint64_t *all_features) {
  librados::ObjectReadOperation op;
  get_all_features_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 查询失败时由上层决定能否继续选择特性。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_all_features_finish(&it, all_features);
}

// 两套写接口共用直接传递父对象数据的协议。
template <typename O>
void copyup(O* op, ceph::buffer::list data) {
  // 服务端发现子对象已存在便直接成功，否则尝试把原始字节从偏移零开始写入。
  op->exec(method::copyup, data);
}

// CopyupRequest 可把复制与修改拆成两次提交，在锁内递减在途计数，最后一个回调负责收尾。
void copyup(neorados::WriteOp* op, ceph::buffer::list data) {
  // CopyupRequest 未启用稀疏复制时先补齐空洞，再把连续数据交给写操作。
  copyup<neorados::WriteOp>(op, data);
}

// 传统写接口沿用相同的无长度前缀载荷。
void copyup(librados::ObjectWriteOperation *op, bufferlist data) {
  copyup<librados::ObjectWriteOperation>(op, data);
}

// 同步对单个子对象执行写时复制。
int copyup(librados::IoCtx *ioctx, const std::string &oid,
           bufferlist data) {
  librados::ObjectWriteOperation op;
  copyup(&op, data);

  // 由对象类在目标处判断是否已经有子对象。
  return ioctx->operate(oid, &op);
}

// 稀疏复制用区间描述还原紧凑数据的对象内位置。
template <typename O, typename E>
void sparse_copyup(O* op, const E& extent_map, ceph::buffer::list data) {
  bufferlist bl;
  // 每对数值给出对象内字节偏移和长度。
  encode(extent_map, bl);
  // 数据仅串接有效区间，服务端按偏移递增顺序依次切片。
  encode(data, bl);
  // 服务端解码后若子对象已存在就直接成功，只有实际切片时才会因数据不足返回 -EINVAL。
  op->exec(method::sparse_copyup, bl);
}

// 服务端把区间对序列解成有序映射，调用者须按递增且不重复的偏移排列区间和数据。
void sparse_copyup(neorados::WriteOp* op,
                   const std::vector<std::pair<uint64_t, uint64_t>>& extent_map,
                   ceph::buffer::list data) {
  sparse_copyup<neorados::WriteOp>(op, extent_map, data);
}

// 传统映射的键顺序决定有效数据的排列次序。
void sparse_copyup(librados::ObjectWriteOperation *op,
                   const std::map<uint64_t, uint64_t> &extent_map,
                   bufferlist data) {
  sparse_copyup<librados::ObjectWriteOperation>(op, extent_map, data);
}

// 同步将有效区间复制到指定子对象。
int sparse_copyup(librados::IoCtx *ioctx, const std::string &oid,
                  const std::map<uint64_t, uint64_t> &extent_map,
                  bufferlist data) {
  librados::ObjectWriteOperation op;
  // 即使没有有效区间也要发请求，以便服务端建立空子对象。
  sparse_copyup(&op, extent_map, data);

  return ioctx->operate(oid, &op);
}

// 查询旧式克隆依赖的快照保护状态。
void get_protection_status_start(librados::ObjectReadOperation *op,
                                 snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::get_protection_status, bl);
}

// 以单字节保留包括解除保护中在内的状态。
int get_protection_status_finish(bufferlist::const_iterator *it,
                                 uint8_t *protection_status)
{
  try {
    decode(*protection_status, *it);
  } catch (const ceph::buffer::error &) {
    // 状态字节缺失时不能据此发起解除保护。
    return -EBADMSG;
  }
  return 0;
}

// 同步检查目标快照的保护状态。
int get_protection_status(librados::IoCtx *ioctx, const std::string &oid,
                          snapid_t snap_id, uint8_t *protection_status)
{
  librados::ObjectReadOperation op;
  get_protection_status_start(&op, snap_id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 查询失败不等于快照未受保护。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_protection_status_finish(&it, protection_status);
}

// 独立提交保护状态迁移。
int set_protection_status(librados::IoCtx *ioctx, const std::string &oid,
                          snapid_t snap_id, uint8_t protection_status)
{
  // TODO remove
  librados::ObjectWriteOperation op;
  set_protection_status(&op, snap_id, protection_status);
  return ioctx->operate(oid, &op);
}

// 将保护状态变更限定到一个快照编号。
void set_protection_status(librados::ObjectWriteOperation *op,
                           snapid_t snap_id, uint8_t protection_status)
{
  bufferlist in;
  // 服务端要求镜像支持分层，先排除 CEPH_NOSNAP 和越界状态，再查找快照记录。
  encode(snap_id, in);
  encode(protection_status, in);
  op->exec(method::set_protection_status, in);
}

// 请求镜像级快照数量限制。
void snapshot_get_limit_start(librados::ObjectReadOperation *op)
{
  bufferlist bl;
  op->exec(method::snapshot_get_limit, bl);
}

// 保留未设置上限时服务端返回的无符号最大值。
int snapshot_get_limit_finish(bufferlist::const_iterator *it, uint64_t *limit)
{
  try {
    decode(*limit, *it);
  } catch (const ceph::buffer::error &err) {
    // 回包缺失不等于服务端显式返回无限额。
    return -EBADMSG;
  }
  return 0;
}

// 同步获取可容纳的快照数量上限。
int snapshot_get_limit(librados::IoCtx *ioctx, const std::string &oid,
                       uint64_t *limit)
{
  librados::ObjectReadOperation op;
  snapshot_get_limit_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 操作错误与合法的无限额结果分开传递。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return snapshot_get_limit_finish(&it, limit);
}

// 传 UINT64_MAX 解除上限，有限值低于现有快照数时服务端返回 -ERANGE。
void snapshot_set_limit(librados::ObjectWriteOperation *op, uint64_t limit)
{
  bufferlist in;
  encode(limit, in);
  op->exec(method::snapshot_set_limit, in);
}

// 将条带单元大小和条带数作为一组请求。
void get_stripe_unit_count_start(librados::ObjectReadOperation *op) {
  bufferlist empty_bl;
  op->exec(method::get_stripe_unit_count, empty_bl);
}

// 按协议顺序恢复条带布局的两个维度。
int get_stripe_unit_count_finish(bufferlist::const_iterator *it,
                                 uint64_t *stripe_unit,
                                 uint64_t *stripe_count) {
  // 两项都会被无条件写入，调用者不能省略其中之一。
  ceph_assert(stripe_unit);
  ceph_assert(stripe_count);

  try {
    decode(*stripe_unit, *it);
    decode(*stripe_count, *it);
  } catch (const ceph::buffer::error &err) {
    // 只读到单元大小时无法确定条带跨越的对象数。
    return -EBADMSG;
  }
  return 0;
}

// 同步查询数据分布所需的完整条带参数。
int get_stripe_unit_count(librados::IoCtx *ioctx, const std::string &oid,
                          uint64_t *stripe_unit, uint64_t *stripe_count)
{
  librados::ObjectReadOperation op;
  get_stripe_unit_count_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 类方法失败时不使用部分布局。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_stripe_unit_count_finish(&it, stripe_unit, stripe_count);
}

// 在同一个类调用里设置一对条带参数。
void set_stripe_unit_count(librados::ObjectWriteOperation *op,
                           uint64_t stripe_unit, uint64_t stripe_count)
{
  bufferlist bl;
  // 单元长度以字节计，随后是轮转使用的对象数。
  encode(stripe_unit, bl);
  encode(stripe_count, bl);

  op->exec(method::set_stripe_unit_count, bl);
}

// 将条带配置提交给指定镜像头。
int set_stripe_unit_count(librados::IoCtx *ioctx, const std::string &oid,
                          uint64_t stripe_unit, uint64_t stripe_count)
{
  librados::ObjectWriteOperation op;
  set_stripe_unit_count(&op, stripe_unit, stripe_count);

  return ioctx->operate(oid, &op);
}

// 从镜像头请求创建时记录的时间。
void get_create_timestamp_start(librados::ObjectReadOperation *op) {
  bufferlist empty_bl;
  op->exec(method::get_create_timestamp, empty_bl);
}

// 在必填输出中还原创建时刻。
int get_create_timestamp_finish(bufferlist::const_iterator *it,
                                utime_t *timestamp) {
  ceph_assert(timestamp);

  try {
    decode(*timestamp, *it);
  } catch (const ceph::buffer::error &err) {
    // 拒绝将残缺的时间字段用作创建时间。
    return -EBADMSG;
  }
  return 0;
}

// 同步取得头对象记录的创建时间。
int get_create_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                         utime_t *timestamp)
{
  librados::ObjectReadOperation op;
  get_create_timestamp_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 服务端读取失败时跳过时间解码。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_create_timestamp_finish(&it, timestamp);
}

// 读取头部的访问时间字段。
void get_access_timestamp_start(librados::ObjectReadOperation *op) {
  bufferlist empty_bl;
  op->exec(method::get_access_timestamp, empty_bl);
}

// 将访问时刻写入调用方提供的时间对象。
int get_access_timestamp_finish(bufferlist::const_iterator *it,
                                utime_t *timestamp) {
  ceph_assert(timestamp);

  try {
    decode(*timestamp, *it);
  } catch (const ceph::buffer::error &err) {
    // 编码损坏时不使用本地时钟补值。
    return -EBADMSG;
  }
  return 0;
}

// 同步查询已记录的访问时刻。
int get_access_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                         utime_t *timestamp)
{
  librados::ObjectReadOperation op;
  get_access_timestamp_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 查询失败时不消费回包中的时间字段。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_access_timestamp_finish(&it, timestamp);
}

// 通过空载荷让服务端选取访问时间。
void set_access_timestamp(librados::ObjectWriteOperation *op)
{
    bufferlist empty_bl;
    op->exec(method::set_access_timestamp,empty_bl);
}

// 单独提交访问时间刷新。
int set_access_timestamp(librados::IoCtx *ioctx, const std::string &oid)
{
    librados::ObjectWriteOperation op;
    set_access_timestamp(&op);
    return ioctx->operate(oid, &op);
}

// 请求镜像头最近记录的修改时刻。
void get_modify_timestamp_start(librados::ObjectReadOperation *op) {
  bufferlist empty_bl;
  op->exec(method::get_modify_timestamp, empty_bl);
}

// 在调用方的时间对象中恢复修改时刻。
int get_modify_timestamp_finish(bufferlist::const_iterator *it,
                                  utime_t *timestamp) {
  ceph_assert(timestamp);

  try {
    decode(*timestamp, *it);
  } catch (const ceph::buffer::error &err) {
    // 时间字段不完整时返回协议错误。
    return -EBADMSG;
  }
  return 0;
}

// 通过镜像头读取修改时间。
int get_modify_timestamp(librados::IoCtx *ioctx, const std::string &oid,
                           utime_t *timestamp)
{
  librados::ObjectReadOperation op;
  get_modify_timestamp_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 读取失败不会触发时间更新。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_modify_timestamp_finish(&it, timestamp);
}

// 让对象类在执行时生成修改时间。
void set_modify_timestamp(librados::ObjectWriteOperation *op)
{
    bufferlist empty_bl;
    op->exec(method::set_modify_timestamp,empty_bl);
}

// 将修改时间更新作为一次独立写操作提交。
int set_modify_timestamp(librados::IoCtx *ioctx, const std::string &oid)
{
    librados::ObjectWriteOperation op;
    set_modify_timestamp(&op);
    return ioctx->operate(oid, &op);
}


/************************ rbd_id object methods ************************/

// 由目标标识对象的名字确定要查询的镜像。
void get_id_start(librados::ObjectReadOperation *op) {
  bufferlist empty_bl;
  op->exec(method::get_id, empty_bl);
}

// 从标识对象的回包取出镜像内部标识。
int get_id_finish(bufferlist::const_iterator *it, std::string *id) {
  try {
    decode(*id, *it);
  } catch (const ceph::buffer::error &err) {
    // 标识截断时无法据此确定镜像头对象名。
    return -EBADMSG;
  }
  return 0;
}

// 独立读取名称对应的标识对象。
int get_id(librados::IoCtx *ioctx, const std::string &oid, std::string *id)
{
  librados::ObjectReadOperation op;
  get_id_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 对象缺失与标识内容损坏应由不同错误报告。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return get_id_finish(&it, id);
}

// 将镜像内部标识写入按名称定位的对象。
void set_id(librados::ObjectWriteOperation *op, const std::string &id)
{
  bufferlist bl;
  encode(id, bl);
  op->exec(method::set_id, bl);
}

// 同步请求初始化指定标识对象。
int set_id(librados::IoCtx *ioctx, const std::string &oid, const std::string &id)
{
  librados::ObjectWriteOperation op;
  set_id(&op, id);

  return ioctx->operate(oid, &op);
}

/******************** rbd_directory object methods ********************/

// 用镜像名在目录的正向索引中查找。
void dir_get_id_start(librados::ObjectReadOperation *op,
                      const std::string &image_name) {
  bufferlist bl;
  encode(image_name, bl);

  op->exec(method::dir_get_id, bl);
}

// 解出目录记录指向的镜像标识。
int dir_get_id_finish(bufferlist::const_iterator *iter, std::string *image_id) {
  try {
    decode(*image_id, *iter);
  } catch (const ceph::buffer::error &err) {
    // 拒绝将损坏的目录值用作镜像标识。
    return -EBADMSG;
  }

  return 0;
}

// 在给定目录对象中同步解析名称。
int dir_get_id(librados::IoCtx *ioctx, const std::string &oid,
               const std::string &name, std::string *id) {
  librados::ObjectReadOperation op;
  dir_get_id_start(&op, name);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 找不到目录项时不把名称本身当作标识。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  return dir_get_id_finish(&iter, id);
}

// 按稳定标识查询当前可见名称。
void dir_get_name_start(librados::ObjectReadOperation *op,
                        const std::string &id) {
  bufferlist in_bl;
  encode(id, in_bl);
  op->exec(method::dir_get_name, in_bl);
}

// 将反向索引的结果解成镜像名。
int dir_get_name_finish(bufferlist::const_iterator *it, std::string *name) {
  try {
    decode(*name, *it);
  } catch (const ceph::buffer::error &err) {
    // 已命中反向索引但名称解码失败，仍须报告错误。
    return -EBADMSG;
  }
  return 0;
}

// 同步查询标识所对应的目录名称。
int dir_get_name(librados::IoCtx *ioctx, const std::string &oid,
                 const std::string &id, std::string *name) {
  librados::ObjectReadOperation op;
  dir_get_name_start(&op, id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 保留反向索引查找失败的原因。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return dir_get_name_finish(&it, name);
}

// 按名称游标请求一页目录项。
void dir_list_start(librados::ObjectReadOperation *op,
                    const std::string &start, uint64_t max_return)
{
  bufferlist in_bl;
  // 续页传上一页末名，数量限制按目录项计算。
  encode(start, in_bl);
  encode(max_return, in_bl);

  op->exec(method::dir_list, in_bl);
}

// 还原以名称为键、内部标识为值的目录页。
int dir_list_finish(bufferlist::const_iterator *it, map<string, string> *images)
{
  try {
    decode(*images, *it);
  } catch (const ceph::buffer::error &err) {
    // 不完整的页不能用来推进下次枚举游标。
    return -EBADMSG;
  }
  return 0;
}

// 单次调用只负责指定游标之后的一页。
int dir_list(librados::IoCtx *ioctx, const std::string &oid,
             const std::string &start, uint64_t max_return,
             map<string, string> *images)
{
  librados::ObjectReadOperation op;
  dir_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 枚举失败与正常读到空页分开处理。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  return dir_list_finish(&iter, images);
}

// 将正反向索引所需的两端一起交给类方法。
void dir_add_image(librados::ObjectWriteOperation *op,
                   const std::string &name, const std::string &id)
{
  bufferlist bl;
  // 先给出可见名称，再给出稳定标识。
  encode(name, bl);
  encode(id, bl);
  // 创建请求在非空命名空间内先追加目录就绪检查，再追加此项登记。
  op->exec(method::dir_add_image, bl);
}

// 同步向目录添加镜像对应关系。
int dir_add_image(librados::IoCtx *ioctx, const std::string &oid,
                  const std::string &name, const std::string &id)
{
  librados::ObjectWriteOperation op;
  dir_add_image(&op, name, id);

  return ioctx->operate(oid, &op);
}

// 指定名称和预期标识后请求移除目录项。
int dir_remove_image(librados::IoCtx *ioctx, const std::string &oid,
                     const std::string &name, const std::string &id)
{
  librados::ObjectWriteOperation op;
  dir_remove_image(&op, name, id);

  return ioctx->operate(oid, &op);
}

// 保留基类操作上的目录状态断言入口。
void dir_state_assert(librados::ObjectOperation *op,
                      cls::rbd::DirectoryState directory_state)
{
  bufferlist bl;
  encode(directory_state, bl);
  op->exec(method::dir_state_assert, bl);
}

// 用独立操作检查目录当前状态。
int dir_state_assert(librados::IoCtx *ioctx, const std::string &oid,
                     cls::rbd::DirectoryState directory_state)
{
  librados::ObjectWriteOperation op;
  // 该操作只包含检查，不包含目录项变更。
  dir_state_assert(&op, directory_state);

  // 目录状态不匹配也会返回与目录缺失相同的错误码。
  return ioctx->operate(oid, &op);
}

// 追加目录自身的状态转换请求。
void dir_state_set(librados::ObjectWriteOperation *op,
                   cls::rbd::DirectoryState directory_state)
{
  bufferlist bl;
  encode(directory_state, bl);
  op->exec(method::dir_state_set, bl);
}

// 用指定目录对象承接状态更新。
int dir_state_set(librados::IoCtx *ioctx, const std::string &oid,
                  cls::rbd::DirectoryState directory_state)
{
  librados::ObjectWriteOperation op;
  dir_state_set(&op, directory_state);

  return ioctx->operate(oid, &op);
}

// 将待删名称及其预期归属一并传给服务端。
void dir_remove_image(librados::ObjectWriteOperation *op,
                      const std::string &name, const std::string &id)
{
  bufferlist bl;
  encode(name, bl);
  // 携带旧标识以免误删被其他镜像重新占用的名称。
  encode(id, bl);

  // CreateRequest 即使删除标识对象失败也会尝试撤销登记，清理结束后仍报告原创建错误。
  op->exec(method::dir_remove_image, bl);
}

// 把目录中的移除和新增合入同一次改名调用。
void dir_rename_image(librados::ObjectWriteOperation *op,
                      const std::string &src, const std::string &dest,
                      const std::string &id)
{
  bufferlist in;
  // 源名、目标名之后才是两者对应的同一镜像标识。
  encode(src, in);
  encode(dest, in);
  encode(id, in);
  op->exec(method::dir_rename_image, in);
}

// 由目标对象名选择当前版本或快照的对象映射。
void object_map_load_start(librados::ObjectReadOperation *op) {
  bufferlist in_bl;
  op->exec(method::object_map_load, in_bl);
}

// 将每个对象占两位的状态向量还原到内存。
int object_map_load_finish(bufferlist::const_iterator *it,
                           ceph::BitVector<2> *object_map) {
  try {
    decode(*object_map, *it);
  } catch (const ceph::buffer::error &err) {
    // 映射损坏时不能据此跳过数据对象读取。
    return -EBADMSG;
  }
  return 0;
}

// 从专用映射对象同步装载状态向量。
int object_map_load(librados::IoCtx *ioctx, const std::string &oid,
                    ceph::BitVector<2> *object_map)
{
  librados::ObjectReadOperation op;
  object_map_load_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 映射对象缺失不能解释成所有数据对象均不存在。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return object_map_load_finish(&it, object_map);
}

// 准备整张映射的传输副本。
void object_map_save(librados::ObjectWriteOperation *rados_op,
                     const ceph::BitVector<2> &object_map)
{
  // 复制后再改校验设置，避免影响调用者持有的向量。
  ceph::BitVector<2> object_map_copy(object_map);
  // 传输时省去校验码，服务端写回前会重新启用校验。
  object_map_copy.set_crc_enabled(false);

  bufferlist in;
  encode(object_map_copy, in);
  // 交由对象类重新编码并整体写入映射对象。
  rados_op->exec(method::object_map_save, in);
}

// 按数据对象数量改变状态向量的长度。
void object_map_resize(librados::ObjectWriteOperation *rados_op,
                       uint64_t object_count, uint8_t default_state)
{
  bufferlist in;
  // 长度按对象个数计算，不能传镜像字节数。
  encode(object_count, in);
  // 扩容用此状态填充新增项，缩容时待删项只要有一项不匹配就返回 -ESTALE。
  encode(default_state, in);
  rados_op->exec(method::object_map_resize, in);
}

// 将连续对象的条件更新交给服务端逐项判断。
void object_map_update(librados::ObjectWriteOperation *rados_op,
                       uint64_t start_object_no, uint64_t end_object_no,
                       uint8_t new_object_state,
                       const boost::optional<uint8_t> &current_object_state)
{
  bufferlist in;
  // 起点包含在内，终点指向最后一项之后，空区间会被拒绝。
  encode(start_object_no, in);
  // UpdateRequest 从本批终点继续处理余批，最后报告首个未忽略的错误。
  encode(end_object_no, in);
  // 先指定目标状态，再传可选的旧状态限制。
  encode(new_object_state, in);
  // 未设条件时不筛选，要求存在时也匹配存在且干净的项。
  encode(current_object_state, in);
  // UpdateRequest 仅对当前版本在同一操作中前置独占锁断言，更新快照映射时跳过该断言。
  rados_op->exec(method::object_map_update, in);
}

// 创建快照后让服务端把已存在项标为干净。
void object_map_snap_add(librados::ObjectWriteOperation *rados_op)
{
  bufferlist in;
  rados_op->exec(method::object_map_snap_add, in);
}

// 删除快照时向后继映射传递被删版本的变化信息。
void object_map_snap_remove(librados::ObjectWriteOperation *rados_op,
                            const ceph::BitVector<2> &object_map)
{
  // 在副本上关闭传输校验，源快照向量仍供调用方使用。
  ceph::BitVector<2> object_map_copy(object_map);
  object_map_copy.set_crc_enabled(false);

  bufferlist in;
  encode(object_map_copy, in);
  // 源项为 OBJECT_EXISTS 或下标超出源长度时，目标的 OBJECT_EXISTS_CLEAN 才改为 OBJECT_EXISTS。
  rados_op->exec(method::object_map_snap_remove, in);
}

// 一次传输多个元数据键和对应的二进制值。
void metadata_set(librados::ObjectWriteOperation *op,
                  const map<string, bufferlist> &data)
{
  bufferlist bl;
  // 保留每个值的原始字节，存储前缀由类方法补上。
  encode(data, bl);

  op->exec(method::metadata_set, bl);
}

// 在同一个镜像头上提交整批元数据。
int metadata_set(librados::IoCtx *ioctx, const std::string &oid,
                 const map<string, bufferlist> &data)
{
  librados::ObjectWriteOperation op;
  metadata_set(&op, data);

  return ioctx->operate(oid, &op);
}

// 按调用方使用的逻辑键删除元数据。
void metadata_remove(librados::ObjectWriteOperation *op,
                     const std::string &key)
{
  bufferlist bl;
  encode(key, bl);

  op->exec(method::metadata_remove, bl);
}

// 对指定镜像头执行一次键删除。
int metadata_remove(librados::IoCtx *ioctx, const std::string &oid,
                    const std::string &key)
{
  librados::ObjectWriteOperation op;
  metadata_remove(&op, key);

  return ioctx->operate(oid, &op);
}

// 从头对象读取一页用户元数据。
int metadata_list(librados::IoCtx *ioctx, const std::string &oid,
                  const std::string &start, uint64_t max_return,
                  map<string, bufferlist> *pairs)
{
  librados::ObjectReadOperation op;
  metadata_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 失败时不能使用本页末键继续翻页。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return metadata_list_finish(&it, pairs);
}

// 把逻辑起始键和页容量交给服务端。
void metadata_list_start(librados::ObjectReadOperation *op,
                         const std::string &start, uint64_t max_return)
{
  bufferlist in_bl;
  // 游标不带内部存储前缀，服务端按名称换算。
  encode(start, in_bl);
  // 数量为零时此版服务端改用单次读取上限。
  encode(max_return, in_bl);
  // 异步枚举由调用方保存输出缓冲区，等完成回调再解析这一页。
  op->exec(method::metadata_list, in_bl);
}

// 按映射格式恢复元数据页。
int metadata_list_finish(bufferlist::const_iterator *it,
                         std::map<std::string, bufferlist> *pairs)
{
  // 页容器由调用者提供，不能省略。
  ceph_assert(pairs);
  try {
    decode(*pairs, *it);
  } catch (const ceph::buffer::error &err) {
    // 解码中断后不把部分键值当作完整页。
    return -EBADMSG;
  }
  return 0;
}

// 请求逻辑键对应的单个值。
void metadata_get_start(librados::ObjectReadOperation* op,
                 const std::string &key) {
  bufferlist bl;
  encode(key, bl);

  op->exec(method::metadata_get, bl);
}

// 单键接口按字符串接收带长度的值。
int metadata_get_finish(bufferlist::const_iterator *it,
                         std::string* value) {
  try {
    decode(*value, *it);
  } catch (const ceph::buffer::error &err) {
    // 值的长度前缀或内容缺失时拒绝返回残串。
    return -EBADMSG;
  }
  return 0;
}

// 同步读取单个元数据值。
int metadata_get(librados::IoCtx *ioctx, const std::string &oid,
                 const std::string &key, string *s)
{
  // 单键查询要求有效的字符串接收位置。
  ceph_assert(s);
  librados::ObjectReadOperation op;
  metadata_get_start(&op, key);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 查不到键时保留原错误，区别于合法空串。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  r = metadata_get_finish(&it, s);
  // 查询命中后仍须检查值是否完整。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 新版克隆在父头的特定快照下登记子描述。
void child_attach(librados::ObjectWriteOperation *op, snapid_t snap_id,
                  const cls::rbd::ChildImageSpec& child_image)
{
  bufferlist bl;
  // 父快照编号选择子列表，子描述还指明所在池和命名空间。
  encode(snap_id, bl);
  encode(child_image, bl);
  op->exec(method::child_attach, bl);
}

// 同步在父镜像侧登记一个子镜像。
int child_attach(librados::IoCtx *ioctx, const std::string &oid,
                 snapid_t snap_id,
                 const cls::rbd::ChildImageSpec& child_image)
{
  librados::ObjectWriteOperation op;
  child_attach(&op, snap_id, child_image);

  int r = ioctx->operate(oid, &op);
  // 登记失败时保留错误，成功统一返回零。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 用登记时的父快照和子描述定位要解除的关联。
void child_detach(librados::ObjectWriteOperation *op, snapid_t snap_id,
                  const cls::rbd::ChildImageSpec& child_image)
{
  bufferlist bl;
  encode(snap_id, bl);
  encode(child_image, bl);
  op->exec(method::child_detach, bl);
}

// 同步移除父头中的子镜像登记。
int child_detach(librados::IoCtx *ioctx, const std::string &oid,
                 snapid_t snap_id,
                 const cls::rbd::ChildImageSpec& child_image)
{
  librados::ObjectWriteOperation op;
  child_detach(&op, snap_id, child_image);

  int r = ioctx->operate(oid, &op);
  // 移除失败交由上层处理，不在此处重试。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 在父镜像头上选择一个快照的子列表。
void children_list_start(librados::ObjectReadOperation *op,
                         snapid_t snap_id)
{
  bufferlist bl;
  encode(snap_id, bl);
  op->exec(method::children_list, bl);
}

// 以本次解码的子描述替换已有结果。
int children_list_finish(bufferlist::const_iterator *it,
                         cls::rbd::ChildImageSpecs *child_images)
{
  // 调用者复用容器时不能混入上一次快照的子项。
  child_images->clear();
  try {
    decode(*child_images, *it);
  } catch (const ceph::buffer::error &err) {
    // 读取中断时容器可能只含部分子描述。
    return -EBADMSG;
  }
  return 0;
}

// 同步取得指定父快照登记的完整子描述。
int children_list(librados::IoCtx *ioctx, const std::string &oid,
                  snapid_t snap_id,
                  cls::rbd::ChildImageSpecs *child_images)
{
  librados::ObjectReadOperation op;
  children_list_start(&op, snap_id);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 操作失败时还未进入清空输出的解码阶段。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  r = children_list_finish(&it, child_images);
  // 解码失败后调用方不能再依赖原集合。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 将迁移描述提交到源端或目标端的镜像头。
int migration_set(librados::IoCtx *ioctx, const std::string &oid,
                  const cls::rbd::MigrationSpec &migration_spec) {
  librados::ObjectWriteOperation op;
  migration_set(&op, migration_spec);
  return ioctx->operate(oid, &op);
}

// 按完整结构发送迁移关系和当前状态。
void migration_set(librados::ObjectWriteOperation *op,
                   const cls::rbd::MigrationSpec &migration_spec) {
  bufferlist bl;
  encode(migration_spec, bl);
  op->exec(method::migration_set, bl);
}

// 独立提交迁移阶段和说明文字。
int migration_set_state(librados::IoCtx *ioctx, const std::string &oid,
                        cls::rbd::MigrationState state,
                        const std::string &description) {
  librados::ObjectWriteOperation op;
  migration_set_state(&op, state, description);
  return ioctx->operate(oid, &op);
}

// 只传递状态变化所需的两个字段。
void migration_set_state(librados::ObjectWriteOperation *op,
                         cls::rbd::MigrationState state,
                         const std::string &description) {
  bufferlist bl;
  // 状态码用于判断阶段，随后的文字补充具体进度。
  encode(state, bl);
  encode(description, bl);
  op->exec(method::migration_set_state, bl);
}

// 在镜像头上请求当前迁移描述。
void migration_get_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  op->exec(method::migration_get, bl);
}

// 从结构化回包恢复迁移关系。
int migration_get_finish(bufferlist::const_iterator *it,
                         cls::rbd::MigrationSpec *migration_spec) {
  try {
    decode(*migration_spec, *it);
  } catch (const ceph::buffer::error &err) {
    // 残缺的迁移描述不能作为恢复迁移的依据。
    return -EBADMSG;
  }
  return 0;
}

// 独立查询指定镜像参与的迁移。
int migration_get(librados::IoCtx *ioctx, const std::string &oid,
                  cls::rbd::MigrationSpec *migration_spec) {
  librados::ObjectReadOperation op;
  migration_get_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 查询失败时不构造虚假的初始迁移状态。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = migration_get_finish(&iter, migration_spec);
  // 记录损坏时将解码错误传回迁移流程。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 同步清理镜像头保存的迁移信息。
int migration_remove(librados::IoCtx *ioctx, const std::string &oid) {
  librados::ObjectWriteOperation op;
  migration_remove(&op);
  return ioctx->operate(oid, &op);
}

// 以当前头对象为范围移除迁移记录。
void migration_remove(librados::ObjectWriteOperation *op) {
  bufferlist bl;
  op->exec(method::migration_remove, bl);
}

// 两套写接口共享快照上下文与对象快照集的比较协议。
template <typename O>
void assert_snapc_seq(O* op, uint64_t snapc_seq,
                      cls::rbd::AssertSnapcSeqState state) {
  bufferlist bl;
  // 提供调用者掌握的序列号，实际快照集由对象类读取。
  encode(snapc_seq, bl);
  // 比较方向由状态选择，快照集缺失只满足大于分支。
  encode(state, bl);
  // 条件不成立时类方法返回范围错误，可阻止同一操作中的后续写入。
  op->exec(method::assert_snapc_seq, bl);
}

// 迁移写用小于等于条件保护写入，遇到 -ERANGE 后上层持 image_lock 共享锁复查迁移状态。
void assert_snapc_seq(neorados::WriteOp* op,
                      uint64_t snapc_seq,
                      cls::rbd::AssertSnapcSeqState state) {
  // 迁移仍在进行就先复制父数据，迁移已结束则重算父信息后重发写入。
  assert_snapc_seq<neorados::WriteOp>(op, snapc_seq, state);
}

// 为传统写接口复用相同的比较条件。
void assert_snapc_seq(librados::ObjectWriteOperation *op,
                      uint64_t snapc_seq,
                      cls::rbd::AssertSnapcSeqState state) {
  assert_snapc_seq<librados::ObjectWriteOperation>(op, snapc_seq, state);
}

// 对单个数据对象独立执行序列比较。
int assert_snapc_seq(librados::IoCtx *ioctx, const std::string &oid,
                     uint64_t snapc_seq,
                     cls::rbd::AssertSnapcSeqState state) {
  librados::ObjectWriteOperation op;
  assert_snapc_seq(&op, snapc_seq, state);
  return ioctx->operate(oid, &op);
}

// 请求当前池及命名空间的镜像复制标识。
void mirror_uuid_get_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  op->exec(method::mirror_uuid_get, bl);
}

// 从回包中恢复本地复制端的唯一标识。
int mirror_uuid_get_finish(bufferlist::const_iterator *it,
                           std::string *uuid) {
  try {
    decode(*uuid, *it);
  } catch (const ceph::buffer::error &err) {
    // 标识解码失败时不能当作尚未配置复制。
    return -EBADMSG;
  }
  return 0;
}

// 从镜像复制配置对象同步查询本端标识。
int mirror_uuid_get(librados::IoCtx *ioctx, std::string *uuid) {
  librados::ObjectReadOperation op;
  mirror_uuid_get_start(&op);

  bufferlist out_bl;
  // 配置对象名固定，池和命名空间由调用者的上下文选择。
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 不将缺失的标识当成空字符串。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  r = mirror_uuid_get_finish(&it, uuid);
  // 成功读取后仍可能因字符串损坏而失败。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 把本端唯一标识登记到复制配置对象。
int mirror_uuid_set(librados::IoCtx *ioctx, const std::string &uuid) {
  bufferlist in_bl;
  encode(uuid, in_bl);

  librados::ObjectWriteOperation op;
  // 组装设置请求后才向固定配置对象提交。
  op.exec(method::mirror_uuid_set, in_bl);
  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 保留服务端拒绝变更的原因。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 在组合读取中请求复制模式。
void mirror_mode_get_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  op->exec(method::mirror_mode_get, bl);
}

// 将线上固定宽度整数转换为模式枚举。
int mirror_mode_get_finish(bufferlist::const_iterator *it,
                           cls::rbd::MirrorMode *mirror_mode) {
  try {
    // 按协议读取四字节，避免依赖本地枚举的存储宽度。
    uint32_t mirror_mode_decode;
    decode(mirror_mode_decode, *it);
    // 静态转换本身不会拒绝未知模式值。
    *mirror_mode = static_cast<cls::rbd::MirrorMode>(mirror_mode_decode);
  } catch (const ceph::buffer::error &err) {
    // 连模式整数都未读全时才走此解码错误路径。
    return -EBADMSG;
  }

  return 0;
}

// 同步查询时为尚未配置复制的上下文提供默认模式。
int mirror_mode_get(librados::IoCtx *ioctx,
                    cls::rbd::MirrorMode *mirror_mode) {
  librados::ObjectReadOperation op;
  mirror_mode_get_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 仅把不存在解释为尚未启用复制。
  if (r == -ENOENT) {
    *mirror_mode = cls::rbd::MIRROR_MODE_DISABLED;
    return 0;
  } else if (r < 0) {
    // 其余访问错误不能掩盖成禁用。
    return r;
  }

  auto it = out_bl.cbegin();
  r = mirror_mode_get_finish(&it, mirror_mode);
  // 已有回包却解码失败时也不使用默认模式。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 将新复制模式写入当前配置对象。
int mirror_mode_set(librados::IoCtx *ioctx,
                    cls::rbd::MirrorMode mirror_mode) {
  bufferlist in_bl;
  // 发送端固定用三十二位无符号数，与读取端一致。
  encode(static_cast<uint32_t>(mirror_mode), in_bl);

  librados::ObjectWriteOperation op;
  op.exec(method::mirror_mode_set, in_bl);
  // 由对象类校验配置是否允许模式变更。
  int r = ioctx->operate(RBD_MIRRORING, &op);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 直接调用对象类获取复制目标的命名空间。
int mirror_remote_namespace_get(librados::IoCtx *ioctx,
			        std::string *mirror_namespace) {
  bufferlist in_bl;
  bufferlist out_bl;

  // 此处上下文的直接调用已发起读取，无需再提交操作。
  int r = ioctx->exec(RBD_MIRRORING, method::mirror_remote_namespace_get,
                      in_bl, out_bl);
  // 未设置远端名称时原样返回错误。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  try {
    // 含长度的名称可以表示合法的空命名空间。
    decode(*mirror_namespace, it);
  } catch (const ceph::buffer::error &err) {
    // 字符串损坏与配置不存在分别报告。
    return -EBADMSG;
  }
  return 0;
}

// 提交当前命名空间对应的远端名称。
int mirror_remote_namespace_set(librados::IoCtx *ioctx,
                                const std::string &mirror_namespace) {
  bufferlist in_bl;
  encode(mirror_namespace, in_bl);

  librados::ObjectWriteOperation op;
  // 类方法依据当前复制模式决定是否允许修改。
  op.exec(method::mirror_remote_namespace_set, in_bl);
  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 不在客户端自动切换模式后重试。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 一次请求配置中的对端记录。
void mirror_peer_list_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  op->exec(method::mirror_peer_list, bl);
}

// 用本次返回的对端描述替换旧列表。
int mirror_peer_list_finish(bufferlist::const_iterator *it,
                            std::vector<cls::rbd::MirrorPeer> *peers) {
  // 防止旧配置中的对端残留在本轮结果里。
  peers->clear();
  try {
    decode(*peers, *it);
  } catch (const ceph::buffer::error &err) {
    // 结构截断时不可将已读部分视为全部对端。
    return -EBADMSG;
  }
  return 0;
}

// 同步从复制配置对象读取对端集合。
int mirror_peer_list(librados::IoCtx *ioctx,
                     std::vector<cls::rbd::MirrorPeer> *peers) {
  librados::ObjectReadOperation op;
  mirror_peer_list_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 读取失败时还未清除调用方的旧列表。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  r = mirror_peer_list_finish(&it, peers);
  // 解码错误发生在清空列表之后。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 将站点身份作为一次写操作提交给复制配置对象。
int mirror_peer_ping(librados::IoCtx *ioctx,
                     const std::string& site_name,
                     const std::string& fsid) {
  librados::ObjectWriteOperation op;
  mirror_peer_ping(&op, site_name, fsid);

  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 通报失败时由调用方决定下一次联系时机。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 构造携带发送方向的对端通报。
void mirror_peer_ping(librados::ObjectWriteOperation *op,
                      const std::string& site_name,
                      const std::string& fsid) {
  bufferlist in_bl;
  // 站点名后跟集群唯一标识，供服务端识别通报来源。
  encode(site_name, in_bl);
  encode(fsid, in_bl);
  // 此入口固定发送方向，线上只占一个字节。
  encode(static_cast<uint8_t>(cls::rbd::MIRROR_PEER_DIRECTION_TX), in_bl);

  op->exec(method::mirror_peer_ping, in_bl);
}

// 向当前配置中新增复制对端。
int mirror_peer_add(librados::IoCtx *ioctx,
                    const cls::rbd::MirrorPeer& mirror_peer) {
  librados::ObjectWriteOperation op;
  mirror_peer_add(&op, mirror_peer);

  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 登记冲突等错误不被转成成功。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 把身份、连接信息和方向作为一条对端记录传输。
void mirror_peer_add(librados::ObjectWriteOperation *op,
                     const cls::rbd::MirrorPeer& mirror_peer) {
  bufferlist in_bl;
  encode(mirror_peer, in_bl);

  op->exec(method::mirror_peer_add, in_bl);
}

// 按对端唯一标识删除复制配置中的一项。
int mirror_peer_remove(librados::IoCtx *ioctx,
                       const std::string &uuid) {
  bufferlist in_bl;
  encode(uuid, in_bl);

  librados::ObjectWriteOperation op;
  // 只发送待删除的标识，不要求重传原始配置。
  op.exec(method::mirror_peer_remove, in_bl);
  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 向上层保留删除失败的状态。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 更新与指定对端通信使用的客户端名。
int mirror_peer_set_client(librados::IoCtx *ioctx,
                           const std::string &uuid,
                           const std::string &client_name) {
  bufferlist in_bl;
  // 用稳定标识定位记录，再提供新客户端名。
  encode(uuid, in_bl);
  encode(client_name, in_bl);

  librados::ObjectWriteOperation op;
  op.exec(method::mirror_peer_set_client, in_bl);
  // 将局部变更提交到复制配置对象。
  int r = ioctx->operate(RBD_MIRRORING, &op);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 根据对端标识变更集群名。
int mirror_peer_set_cluster(librados::IoCtx *ioctx,
                            const std::string &uuid,
                            const std::string &cluster_name) {
  bufferlist in_bl;
  // 以唯一标识为键，避免依赖正在变更的名称。
  encode(uuid, in_bl);
  encode(cluster_name, in_bl);

  librados::ObjectWriteOperation op;
  op.exec(method::mirror_peer_set_cluster, in_bl);
  // 由服务端更新对应记录并报告冲突。
  int r = ioctx->operate(RBD_MIRRORING, &op);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 设置指定对端的复制方向。
int mirror_peer_set_direction(
    librados::IoCtx *ioctx, const std::string &uuid,
    cls::rbd::MirrorPeerDirection mirror_peer_direction) {
  bufferlist in_bl;
  encode(uuid, in_bl);
  // 方向按单字节枚举传输，与四字节复制模式不同。
  encode(static_cast<uint8_t>(mirror_peer_direction), in_bl);

  librados::ObjectWriteOperation op;
  op.exec(method::mirror_peer_set_direction, in_bl);
  // 提交给配置对象校验方向和对端记录。
  int r = ioctx->operate(RBD_MIRRORING, &op);
  if (r < 0) {
    return r;
  }
  return 0;
}

// 按本地镜像标识分批查询复制目录。
void mirror_image_list_start(librados::ObjectReadOperation *op,
                             const std::string &start, uint64_t max_return)
{
  bufferlist in_bl;
  // 续页使用本地键，随后指定最多返回的镜像数。
  encode(start, in_bl);
  encode(max_return, in_bl);
  op->exec(method::mirror_image_list, in_bl);
}

// 还原本地标识到跨站点全局标识的映射。
int mirror_image_list_finish(bufferlist::const_iterator *it,
                             std::map<string, string> *mirror_image_ids)
{
  try {
    decode(*mirror_image_ids, *it);
  } catch (const ceph::buffer::error &err) {
    // 映射中途截断时本页不可用。
    return -EBADMSG;
  }
  return 0;
}

// 从复制配置对象读取一页镜像对应关系。
int mirror_image_list(librados::IoCtx *ioctx,
                      const std::string &start, uint64_t max_return,
                      std::map<std::string, std::string> *mirror_image_ids) {
  librados::ObjectReadOperation op;
  mirror_image_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 枚举失败时不应据此判断已到目录末端。
  if (r < 0) {
    return r;
  }

  auto bl_it = out_bl.cbegin();
  return mirror_image_list_finish(&bl_it, mirror_image_ids);
}

// 按跨站点标识反查本地镜像。
void mirror_image_get_image_id_start(librados::ObjectReadOperation *op,
                                     const std::string &global_image_id) {
  bufferlist in_bl;
  encode(global_image_id, in_bl);
  op->exec( method::mirror_image_get_image_id, in_bl);
}

// 取出可用于定位本地镜像头的标识。
int mirror_image_get_image_id_finish(bufferlist::const_iterator *it,
                                     std::string *image_id) {
  try {
    decode(*image_id, *it);
  } catch (const ceph::buffer::error &err) {
    // 全局标识已命中也不能接受损坏的本地标识。
    return -EBADMSG;
  }
  return 0;
}

// 通过复制索引同步解析全局标识。
int mirror_image_get_image_id(librados::IoCtx *ioctx,
                              const std::string &global_image_id,
                              std::string *image_id) {
  librados::ObjectReadOperation op;
  mirror_image_get_image_id_start(&op, global_image_id);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 反查失败时不能把全局标识直接用于本地寻址。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return mirror_image_get_image_id_finish(&it, image_id);
}

// 用本地镜像标识读取复制记录。
int mirror_image_get(librados::IoCtx *ioctx, const std::string &image_id,
                     cls::rbd::MirrorImage *mirror_image) {
  librados::ObjectReadOperation op;
  mirror_image_get_start(&op, image_id);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 记录不存在时保留操作错误。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_image_get_finish(&iter, mirror_image);
  // 结构损坏时不能按未启用复制处理。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 以本地标识选择复制目录中的记录。
void mirror_image_get_start(librados::ObjectReadOperation *op,
                            const std::string &image_id) {
  bufferlist in_bl;
  encode(image_id, in_bl);

  op->exec(method::mirror_image_get, in_bl);
}

// 解出包含全局标识的复制描述。
int mirror_image_get_finish(bufferlist::const_iterator *iter,
                            cls::rbd::MirrorImage *mirror_image) {
  try {
    decode(*mirror_image, *iter);
  } catch (const ceph::buffer::error &err) {
    // 复制描述损坏时不能据此选择复制方式。
    return -EBADMSG;
  }
  return 0;
}

// 把本地索引键和对应的复制描述一起提交给类方法。
void mirror_image_set(librados::ObjectWriteOperation *op,
                      const std::string &image_id,
                      const cls::rbd::MirrorImage &mirror_image) {
  bufferlist bl;
  // 本地标识单独传递，全局标识包含在后面的结构中。
  encode(image_id, bl);
  encode(mirror_image, bl);

  op->exec(method::mirror_image_set, bl);
}

// 将镜像复制记录写入公共配置对象。
int mirror_image_set(librados::IoCtx *ioctx, const std::string &image_id,
                     const cls::rbd::MirrorImage &mirror_image) {
  librados::ObjectWriteOperation op;
  mirror_image_set(&op, image_id, mirror_image);

  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 服务端拒绝的状态转换由调用方处理。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 按本地键请求移除复制记录。
void mirror_image_remove(librados::ObjectWriteOperation *op,
                         const std::string &image_id) {
  bufferlist bl;
  encode(image_id, bl);

  op->exec(method::mirror_image_remove, bl);
}

// 同步注销镜像在复制目录中的记录。
int mirror_image_remove(librados::IoCtx *ioctx, const std::string &image_id) {
  librados::ObjectWriteOperation op;
  mirror_image_remove(&op, image_id);

  int r = ioctx->operate(RBD_MIRRORING, &op);
  // 注销失败时保留类方法的错误。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 将单个站点的运行状态写入复制对象。
int mirror_image_status_set(librados::IoCtx *ioctx,
                            const std::string &global_image_id,
                            const cls::rbd::MirrorImageSiteStatus &status) {
  librados::ObjectWriteOperation op;
  mirror_image_status_set(&op, global_image_id, status);
  return ioctx->operate(RBD_MIRRORING, &op);
}

// 为全局镜像追加一条站点状态上报。
void mirror_image_status_set(librados::ObjectWriteOperation *op,
                             const std::string &global_image_id,
                             const cls::rbd::MirrorImageSiteStatus &status) {
  bufferlist bl;
  // 全局标识用于关联各站点对同一镜像的报告。
  encode(global_image_id, bl);
  encode(status, bl);
  op->exec(method::mirror_image_status_set, bl);
}

// 同步获取全局镜像的各站点状态。
int mirror_image_status_get(librados::IoCtx *ioctx,
                            const std::string &global_image_id,
                            cls::rbd::MirrorImageStatus *status) {
  librados::ObjectReadOperation op;
  mirror_image_status_get_start(&op, global_image_id);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 状态查询失败不等同于已知站点离线。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_image_status_get_finish(&iter, status);
  // 站点状态集合解码失败时终止此次查询。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 以全局标识定位跨站点运行状态。
void mirror_image_status_get_start(librados::ObjectReadOperation *op,
                                   const std::string &global_image_id) {
  bufferlist bl;
  encode(global_image_id, bl);
  op->exec(method::mirror_image_status_get, bl);
}

// 读取包含站点报告的镜像级结构。
int mirror_image_status_get_finish(bufferlist::const_iterator *iter,
                                   cls::rbd::MirrorImageStatus *status) {
  try {
    decode(*status, *iter);
  } catch (const ceph::buffer::error &err) {
    // 单个站点字段损坏也会使整条状态解析失败。
    return -EBADMSG;
  }
  return 0;
}

// 一次读取一页复制记录和对应的状态。
int mirror_image_status_list(librados::IoCtx *ioctx,
                             const std::string &start, uint64_t max_return,
                             std::map<std::string, cls::rbd::MirrorImage> *images,
                             std::map<std::string, cls::rbd::MirrorImageStatus> *statuses) {
  librados::ObjectReadOperation op;
  mirror_image_status_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 请求失败时不触碰调用者的两张表。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_image_status_list_finish(&iter, images, statuses);
  // 任一张表解码失败都会使本页查询失败。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 按镜像游标限量请求配置和状态。
void mirror_image_status_list_start(librados::ObjectReadOperation *op,
                                    const std::string &start,
                                    uint64_t max_return) {
  bufferlist bl;
  encode(start, bl);
  encode(max_return, bl);
  op->exec(method::mirror_image_status_list, bl);
}

// 按服务端先配置后状态的顺序拆分回包。
int mirror_image_status_list_finish(bufferlist::const_iterator *iter,
                                    std::map<std::string, cls::rbd::MirrorImage> *images,
                                    std::map<std::string, cls::rbd::MirrorImageStatus> *statuses) {
  // 清除上一页内容，避免旧状态与本页镜像错配。
  images->clear();
  statuses->clear();
  try {
    // 两张表连续编码，必须先消费完整的镜像表。
    decode(*images, *iter);
    // 服务端会跳过取不到状态的镜像，两张表按本地标识关联，条数可以不同。
    decode(*statuses, *iter);
  } catch (const ceph::buffer::error &err) {
    // 状态表截断时镜像表可能已写完，错误不会回滚它。
    return -EBADMSG;
  }
  return 0;
}

// 让服务端按对端信息汇总各复制状态的镜像数。
int mirror_image_status_get_summary(
    librados::IoCtx *ioctx,
    const std::vector<cls::rbd::MirrorPeer>& mirror_peer_sites,
    std::map<cls::rbd::MirrorImageStatusState, int32_t> *states) {
  librados::ObjectReadOperation op;
  mirror_image_status_get_summary_start(&op, mirror_peer_sites);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 汇总失败不能解释成各状态数量均为零。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_image_status_get_summary_finish(&iter, states);
  // 只有计数映射完整时才向调用者报告成功。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 将对端列表发给对象类选择汇总方向。
void mirror_image_status_get_summary_start(
    librados::ObjectReadOperation *op,
    const std::vector<cls::rbd::MirrorPeer>& mirror_peer_sites) {
  bufferlist bl;
  // 空列表默认接收，非空时以首项为准，遍历到方向不同且可发送的对端时改按双向汇总。
  encode(mirror_peer_sites, bl);
  op->exec(method::mirror_image_status_get_summary, bl);
}

// 恢复以状态枚举为键的有符号计数表。
int mirror_image_status_get_summary_finish(
    bufferlist::const_iterator *iter,
    std::map<cls::rbd::MirrorImageStatusState, int32_t> *states) {
  try {
    decode(*states, *iter);
  } catch (const ceph::buffer::error &err) {
    // 计数表损坏时不能使用已经读出的部分统计。
    return -EBADMSG;
  }
  return 0;
}

// 在复制对象上同步删除某幅镜像的状态。
int mirror_image_status_remove(librados::IoCtx *ioctx,
                               const std::string &global_image_id) {
  librados::ObjectWriteOperation op;
  mirror_image_status_remove(&op, global_image_id);
  return ioctx->operate(RBD_MIRRORING, &op);
}

// 通过全局标识选择待清理的报告。
void mirror_image_status_remove(librados::ObjectWriteOperation *op,
                                const std::string &global_image_id) {
  bufferlist bl;
  encode(global_image_id, bl);
  op->exec(method::mirror_image_status_remove, bl);
}

// 发起一次针对失联上报者的状态清理。
int mirror_image_status_remove_down(librados::IoCtx *ioctx) {
  librados::ObjectWriteOperation op;
  mirror_image_status_remove_down(&op);
  return ioctx->operate(RBD_MIRRORING, &op);
}

// 无需列举镜像，由服务端依据观察者集合筛选。
void mirror_image_status_remove_down(librados::ObjectWriteOperation *op) {
  bufferlist bl;
  op->exec(method::mirror_image_status_remove_down, bl);
}

// 查询为全局镜像上报状态的实例。
int mirror_image_instance_get(librados::IoCtx *ioctx,
                              const std::string &global_image_id,
                              entity_inst_t *instance) {
  librados::ObjectReadOperation op;
  mirror_image_instance_get_start(&op, global_image_id);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 未找到活动实例时保留查询错误。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_image_instance_get_finish(&iter, instance);
  // 实例地址等字段残缺时不返回成功。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 用全局标识请求服务端结合观察者判定实例。
void mirror_image_instance_get_start(librados::ObjectReadOperation *op,
                                     const std::string &global_image_id) {
  bufferlist bl;
  encode(global_image_id, bl);
  op->exec(method::mirror_image_instance_get, bl);
}

// 按实体实例格式读取身份和地址。
int mirror_image_instance_get_finish(bufferlist::const_iterator *iter,
                                     entity_inst_t *instance) {
  try {
    decode(*instance, *iter);
  } catch (const ceph::buffer::error &err) {
    // 不完整的实体信息不能用来定位上报者。
    return -EBADMSG;
  }
  return 0;
}

// 批量读取镜像与状态上报实例的对应关系。
int mirror_image_instance_list(
    librados::IoCtx *ioctx, const std::string &start, uint64_t max_return,
    std::map<std::string, entity_inst_t> *instances) {
  librados::ObjectReadOperation op;
  mirror_image_instance_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_MIRRORING, &op, &out_bl);
  // 查询失败时不将旧映射替换为空页。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_image_instance_list_finish(&iter, instances);
  // 解码失败后不能根据部分映射继续分页。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 按镜像目录的游标和条数请求实例映射。
void mirror_image_instance_list_start(librados::ObjectReadOperation *op,
                                      const std::string &start,
                                      uint64_t max_return) {
  bufferlist bl;
  encode(start, bl);
  encode(max_return, bl);
  op->exec(method::mirror_image_instance_list, bl);
}

// 将本页的实体实例按本地镜像标识组织。
int mirror_image_instance_list_finish(
    bufferlist::const_iterator *iter,
    std::map<std::string, entity_inst_t> *instances) {
  // 防止保留前一页已失联的实例。
  instances->clear();
  try {
    decode(*instances, *iter);
  } catch (const ceph::buffer::error &err) {
    // 此前清空的实例表不会因解析失败自动恢复。
    return -EBADMSG;
  }
  return 0;
}

// 请求领导者对象维护的实例名册。
void mirror_instances_list_start(librados::ObjectReadOperation *op) {
  bufferlist bl;
  op->exec(method::mirror_instances_list, bl);
}

// 读取实例标识字符串序列。
int mirror_instances_list_finish(bufferlist::const_iterator *iter,
                                 std::vector<std::string> *instance_ids) {
  // 清除旧名册后才读取新一轮登记结果。
  instance_ids->clear();
  try {
    decode(*instance_ids, *iter);
  } catch (const ceph::buffer::error &err) {
    // 名册截断时不能把尚未解出的实例当成已注销。
    return -EBADMSG;
  }
  return 0;
}

// 同步取得复制实例登记列表。
int mirror_instances_list(librados::IoCtx *ioctx,
                          std::vector<std::string> *instance_ids) {
  librados::ObjectReadOperation op;
  mirror_instances_list_start(&op);

  bufferlist out_bl;
  // 实例名册位于领导者对象，区别于保存运行状态的复制对象。
  int r = ioctx->operate(RBD_MIRROR_LEADER, &op, &out_bl);
  // 名册访问失败时保留原错误。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  r = mirror_instances_list_finish(&iter, instance_ids);
  // 不能用部分解码的名册判断实例已退出。
  if (r < 0) {
    return r;
  }
  return 0;
}

// 把实例标识加入领导者维护的名册。
void mirror_instances_add(librados::ObjectWriteOperation *op,
                          const std::string &instance_id) {
  bufferlist bl;
  encode(instance_id, bl);
  op->exec(method::mirror_instances_add, bl);
}

// 独立提交复制实例登记。
int mirror_instances_add(librados::IoCtx *ioctx,
                         const std::string &instance_id) {
  librados::ObjectWriteOperation op;
  mirror_instances_add(&op, instance_id);
  return ioctx->operate(RBD_MIRROR_LEADER, &op);
}

// 按实例标识请求撤销登记。
void mirror_instances_remove(librados::ObjectWriteOperation *op,
                             const std::string &instance_id) {
  bufferlist bl;
  encode(instance_id, bl);
  op->exec(method::mirror_instances_remove, bl);
}

// 在领导者对象上提交实例移除。
int mirror_instances_remove(librados::IoCtx *ioctx,
                            const std::string &instance_id) {
  librados::ObjectWriteOperation op;
  mirror_instances_remove(&op, instance_id);
  return ioctx->operate(RBD_MIRROR_LEADER, &op);
}

// 分页读取领导者保存的镜像分配关系。
void mirror_image_map_list_start(librados::ObjectReadOperation *op,
                                 const std::string &start_after,
                                 uint64_t max_read) {
  bufferlist bl;
  // 续页跳过已读的全局标识，数量按分配记录计算。
  encode(start_after, bl);
  encode(max_read, bl);

  op->exec(method::mirror_image_map_list, bl);
}

// 将实例分配描述按全局镜像标识索引。
int mirror_image_map_list_finish(bufferlist::const_iterator *iter,
                                 std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping) {
  try {
    decode(*image_mapping, *iter);
  } catch (const ceph::buffer::error &err) {
    // 分配表不完整时不能据此重新分配剩余镜像。
    return -EBADMSG;
  }
  return 0;
}

// 单次读取一页持久化的镜像分配记录。
int mirror_image_map_list(
    librados::IoCtx *ioctx, const std::string &start_after,
    uint64_t max_read,
    std::map<std::string, cls::rbd::MirrorImageMap> *image_mapping) {
  librados::ObjectReadOperation op;
  mirror_image_map_list_start(&op, start_after, max_read);

  bufferlist out_bl;
  // 与实例名册共用领导者对象，读取的是独立映射键。
  int r = ioctx->operate(RBD_MIRROR_LEADER, &op, &out_bl);
  // 读取失败不能视为所有镜像均未分配。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  return mirror_image_map_list_finish(&iter, image_mapping);
}

// 为指定全局镜像写入新的分配描述。
void mirror_image_map_update(librados::ObjectWriteOperation *op,
                             const std::string &global_image_id,
                             const cls::rbd::MirrorImageMap &image_map) {
  bufferlist bl;
  // 先传全局键，再传包含目标实例的映射值。
  encode(global_image_id, bl);
  encode(image_map, bl);

  op->exec(method::mirror_image_map_update, bl);
}

// 按全局标识解除一条实例分配。
void mirror_image_map_remove(librados::ObjectWriteOperation *op,
                             const std::string &global_image_id) {
  bufferlist bl;
  encode(global_image_id, bl);

  op->exec(method::mirror_image_map_remove, bl);
}

// 从镜像复制快照中解除一个对端关联。
void mirror_image_snapshot_unlink_peer(librados::ObjectWriteOperation *op,
                                       snapid_t snap_id,
                                       const std::string &mirror_peer_uuid) {
  bufferlist bl;
  // 快照编号定位记录，对端唯一标识选择要移除的成员。
  encode(snap_id, bl);
  encode(mirror_peer_uuid, bl);

  op->exec(method::mirror_image_snapshot_unlink_peer, bl);
}

// 在具体镜像头上提交快照解绑。
int mirror_image_snapshot_unlink_peer(librados::IoCtx *ioctx,
                                      const std::string &oid,
                                      snapid_t snap_id,
                                      const std::string &mirror_peer_uuid) {
  librados::ObjectWriteOperation op;
  mirror_image_snapshot_unlink_peer(&op, snap_id, mirror_peer_uuid);
  return ioctx->operate(oid, &op);
}

// 在同一次类调用里记录复制进度和完成标志。
void mirror_image_snapshot_set_copy_progress(librados::ObjectWriteOperation *op,
                                             snapid_t snap_id, bool complete,
                                             uint64_t copy_progress) {
  bufferlist bl;
  encode(snap_id, bl);
  // 主站快照可同时传入 complete=true 和进度零，完成与否只看布尔值。
  encode(complete, bl);
  // 仅 NON_PRIMARY 和 NON_PRIMARY_DEMOTED 两种快照状态会保存最后复制的对象编号。
  encode(copy_progress, bl);

  // Replayer 容忍中途进度写入失败，最终更新失败则停止回放，成功才通知镜像更新。
  op->exec(method::mirror_image_snapshot_set_copy_progress, bl);
}

// 同步把断点信息提交到指定镜像头。
int mirror_image_snapshot_set_copy_progress(librados::IoCtx *ioctx,
                                            const std::string &oid,
                                            snapid_t snap_id, bool complete,
                                            uint64_t copy_progress) {
  librados::ObjectWriteOperation op;
  mirror_image_snapshot_set_copy_progress(&op, snap_id, complete,
                                          copy_progress);
  return ioctx->operate(oid, &op);
}

// Groups functions
// 直接在组目录对象上执行一次分页查询。
int group_dir_list(librados::IoCtx *ioctx, const std::string &oid,
                   const std::string &start, uint64_t max_return,
                   map<string, string> *cgs)
{
  bufferlist in, out;
  // 起始组名之后的记录才参与本页计数。
  encode(start, in);
  encode(max_return, in);
  // 上下文直接执行类方法并接收这一页的编码结果。
  int r = ioctx->exec(oid, method::group_dir_list, in, out);
  // 负值表示调用失败，此时不读取输出。
  if (r < 0)
    return r;

  auto iter = out.cbegin();
  try {
    // 将目录页还原为组名到标识的映射。
    decode(*cgs, iter);
  } catch (const ceph::buffer::error &err) {
    // 页面编码损坏时不能将其作为下一页的依据。
    return -EBADMSG;
  }

  return 0;
}

// 在组目录中登记名称及其稳定标识。
int group_dir_add(librados::IoCtx *ioctx, const std::string &oid,
                  const std::string &name, const std::string &id)
{
  bufferlist in;
  encode(name, in);
  encode(id, in);
  librados::ObjectWriteOperation op;
  // 将名称和标识一起交给类方法维护对应关系。
  op.exec(method::group_dir_add, in);
  return ioctx->operate(oid, &op);
}

// 以原标识约束组目录中的改名操作。
int group_dir_rename(librados::IoCtx *ioctx, const std::string &oid,
                     const std::string &src, const std::string &dest,
                     const std::string &id)
{
  bufferlist in;
  // 按旧名、新名和预期标识的顺序组织请求。
  encode(src, in);
  encode(dest, in);
  encode(id, in);
  librados::ObjectWriteOperation op;
  // 通过一次目录调用完成名称替换。
  op.exec(method::group_dir_rename, in);
  return ioctx->operate(oid, &op);
}

// 从目录移除指定组的名称绑定。
int group_dir_remove(librados::IoCtx *ioctx, const std::string &oid,
                     const std::string &name, const std::string &id)
{
  bufferlist in;
  encode(name, in);
  // 提供预期标识以校验当前名称的归属。
  encode(id, in);
  librados::ObjectWriteOperation op;
  op.exec(method::group_dir_remove, in);
  return ioctx->operate(oid, &op);
}

// 在组头侧取消镜像成员登记。
int group_image_remove(librados::IoCtx *ioctx, const std::string &oid,
                       const cls::rbd::GroupImageSpec &spec)
{
  bufferlist bl;
  // 成员由所在池和镜像标识共同定位。
  encode(spec, bl);

  librados::ObjectWriteOperation op;
  // 这里只改组头，镜像头中的反向关联另行清理。
  op.exec(method::group_image_remove, bl);
  return ioctx->operate(oid, &op);
}

// 在组对象上分页查询成员及其关联状态。
int group_image_list(librados::IoCtx *ioctx,
                     const std::string &oid,
                     const cls::rbd::GroupImageSpec &start,
                     uint64_t max_return,
                     std::vector<cls::rbd::GroupImageStatus> *images)
{
  bufferlist bl, bl2;
  // 续页沿用成员的池和镜像标识，不能只传镜像名称。
  encode(start, bl);
  encode(max_return, bl);

  // 直接执行组成员查询并把输出留在独立缓冲区。
  int r = ioctx->exec(oid, method::group_image_list, bl, bl2);
  // 查询失败时不将组解释成没有成员。
  if (r < 0)
    return r;

  auto iter = bl2.cbegin();
  try {
    // 每条结果同时包含成员身份和关联状态。
    decode(*images, iter);
  } catch (const ceph::buffer::error &err) {
    // 记录不完整时不能依据部分结果更新成员关系。
    return -EBADMSG;
  }

  return 0;
}

// 保存组侧成员记录及关联阶段。
int group_image_set(librados::IoCtx *ioctx, const std::string &oid,
                    const cls::rbd::GroupImageStatus &st)
{
  bufferlist bl;
  // 将成员身份和状态放入同一结构，支持记录关联中的中间阶段。
  encode(st, bl);

  librados::ObjectWriteOperation op;
  // 把变更限定在组头对象上。
  op.exec(method::group_image_set, bl);
  return ioctx->operate(oid, &op);
}

// 将组的反向引用写入镜像头。
int image_group_add(librados::IoCtx *ioctx, const std::string &oid,
                    const cls::rbd::GroupSpec &group_spec)
{
  bufferlist bl;
  // 组描述包含池编号和组标识，供镜像侧定位组头。
  encode(group_spec, bl);

  librados::ObjectWriteOperation op;
  // 这一步与组头中的成员更新分别提交。
  op.exec(method::image_group_add, bl);
  return ioctx->operate(oid, &op);
}

// 按预期组描述解除镜像侧的归属。
int image_group_remove(librados::IoCtx *ioctx, const std::string &oid,
                       const cls::rbd::GroupSpec &group_spec)
{
  bufferlist bl;
  // 携带原组身份，避免无条件解除其他组的引用。
  encode(group_spec, bl);

  librados::ObjectWriteOperation op;
  op.exec(method::image_group_remove, bl);
  return ioctx->operate(oid, &op);
}

// 由目标镜像头确定要查询的组关系。
void image_group_get_start(librados::ObjectReadOperation *op)
{
  bufferlist in_bl;
  op->exec(method::image_group_get, in_bl);
}

// 恢复能够定位组头的组描述。
int image_group_get_finish(bufferlist::const_iterator *iter,
                           cls::rbd::GroupSpec *group_spec)
{
  try {
    decode(*group_spec, *iter);
  } catch (const ceph::buffer::error &err) {
    // 无法解码组引用时不能直接视作未加入组。
    return -EBADMSG;
  }
  return 0;
}

// 在指定镜像头上同步查找所属组。
int image_group_get(librados::IoCtx *ioctx, const std::string &oid,
                    cls::rbd::GroupSpec *group_spec)
{
  librados::ObjectReadOperation op;
  image_group_get_start(&op);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 操作错误不由客户端转换成默认组。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  return image_group_get_finish(&iter, group_spec);
}

// 将整条组快照元数据提交到组头。
int group_snap_set(librados::IoCtx *ioctx, const std::string &oid,
                   const cls::rbd::GroupSnapshot &snapshot)
{
  using ceph::encode;
  bufferlist inbl;
  // 将快照状态和关联的成员快照一起编码。
  encode(snapshot, inbl);
  librados::ObjectWriteOperation op;
  op.exec(method::group_snap_set, inbl);
  // 返回本次组头写入结果，不能据此推断所有成员已完成快照。
  int r = ioctx->operate(oid, &op);
  return r;
}

// 按字符串标识移除组头上的快照记录。
int group_snap_remove(librados::IoCtx *ioctx, const std::string &oid,
                      const std::string &snap_id)
{
  using ceph::encode;
  bufferlist inbl;
  // 组快照使用字符串标识，区别于成员镜像的数值快照编号。
  encode(snap_id, inbl);
  librados::ObjectWriteOperation op;
  op.exec(method::group_snap_remove, inbl);
  return ioctx->operate(oid, &op);
}

// 在组对象内精确查找一条快照记录。
int group_snap_get_by_id(librados::IoCtx *ioctx, const std::string &oid,
                         const std::string &snap_id,
                         cls::rbd::GroupSnapshot *snapshot)
{
  using ceph::encode;
  using ceph::decode;
  bufferlist inbl, outbl;

  encode(snap_id, inbl);
  // 直接调用按标识查询的方法取得编码结构。
  int r = ioctx->exec(oid, method::group_snap_get_by_id, inbl, outbl);
  // 查不到快照时跳过结构解析。
  if (r < 0) {
    return r;
  }

  auto iter = outbl.cbegin();
  try {
    decode(*snapshot, iter);
  } catch (const ceph::buffer::error &err) {
    // 格式不完整时不能依据其中的成员表继续操作。
    return -EBADMSG;
  }

  return 0;
}

// 使用上一条组快照描述构造续页请求。
void group_snap_list_start(librados::ObjectReadOperation *op,
                           const cls::rbd::GroupSnapshot &start,
                           uint64_t max_return)
{
  bufferlist bl;
  // 此接口传完整游标结构，单独查询顺序时只需标识。
  encode(start, bl);
  encode(max_return, bl);

  op->exec(method::group_snap_list, bl);
}

// 将一页组快照解成描述序列。
int group_snap_list_finish(bufferlist::const_iterator *iter,
                           std::vector<cls::rbd::GroupSnapshot> *snapshots)
{
  try {
    decode(*snapshots, *iter);
  } catch (const ceph::buffer::error &err) {
    // 一条快照结构截断就无法确认本页边界。
    return -EBADMSG;
  }
  return 0;
}

// 同步读取指定组头的一页快照。
int group_snap_list(librados::IoCtx *ioctx, const std::string &oid,
                    const cls::rbd::GroupSnapshot &start,
                    uint64_t max_return,
                    std::vector<cls::rbd::GroupSnapshot> *snapshots)
{
  librados::ObjectReadOperation op;
  group_snap_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 访问错误不会被当成快照枚举结束。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return group_snap_list_finish(&it, snapshots);
}

// 单独读取用于排列组快照的顺序信息。
void group_snap_list_order_start(librados::ObjectReadOperation *op,
                                 const std::string &start,
                                 uint64_t max_return)
{
  bufferlist bl;
  // 游标按标识推进，顺序值只在结果中返回。
  encode(start, bl);
  encode(max_return, bl);
  op->exec(method::group_snap_list_order, bl);
}

// 恢复组快照标识与顺序号的对应表。
int group_snap_list_order_finish(bufferlist::const_iterator *iter,
                                 std::map<std::string, uint64_t> *snap_order)
{
  try {
    decode(*snap_order, *iter);
  } catch (const ceph::buffer::error &err) {
    // 顺序表损坏与旧服务端不支持查询是两条错误路径。
    return -EBADMSG;
  }
  return 0;
}

// 同步从组头读取一页顺序索引。
int group_snap_list_order(librados::IoCtx *ioctx, const std::string &oid,
                          const std::string &start, uint64_t max_return,
                          std::map<std::string, uint64_t> *snap_order)
{
  librados::ObjectReadOperation op;
  group_snap_list_order_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(oid, &op, &out_bl);
  // 保留旧服务端不支持顺序查询等错误供上层判断。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return group_snap_list_order_finish(&it, snap_order);
}

// rbd_trash functions
// 将稳定镜像标识和回收信息作为一条记录登记。
void trash_add(librados::ObjectWriteOperation *op,
               const std::string &id,
               const cls::rbd::TrashImageSpec &trash_spec)
{
  bufferlist bl;
  // 标识作为查找键，原名和延迟删除时间等保留在描述中。
  encode(id, bl);
  encode(trash_spec, bl);
  op->exec(method::trash_add, bl);
}

// 在专用回收站对象中保存记录。
int trash_add(librados::IoCtx *ioctx, const std::string &id,
              const cls::rbd::TrashImageSpec &trash_spec)
{
  librados::ObjectWriteOperation op;
  trash_add(&op, id, trash_spec);

  // 这次提交只修改回收站，目录和镜像数据由其他步骤处理。
  return ioctx->operate(RBD_TRASH, &op);
}

// 按镜像标识请求清理回收记录。
void trash_remove(librados::ObjectWriteOperation *op,
                  const std::string &id)
{
  bufferlist bl;
  encode(id, bl);
  op->exec(method::trash_remove, bl);
}

// 同步从回收站索引删除指定记录。
int trash_remove(librados::IoCtx *ioctx, const std::string &id)
{
  librados::ObjectWriteOperation op;
  trash_remove(&op, id);

  return ioctx->operate(RBD_TRASH, &op);
}

// 从上次读取的镜像标识之后继续枚举。
void trash_list_start(librados::ObjectReadOperation *op,
                      const std::string &start, uint64_t max_return)
{
  bufferlist bl;
  // 游标使用内部标识，避免原名称重复影响翻页。
  encode(start, bl);
  encode(max_return, bl);
  op->exec(method::trash_list, bl);
}

// 解出按镜像标识组织的回收信息。
int trash_list_finish(bufferlist::const_iterator *it,
                      map<string, cls::rbd::TrashImageSpec> *entries)
{
  // 即使本页为空也必须提供接收映射。
  ceph_assert(entries);

  try {
    decode(*entries, *it);
  } catch (const ceph::buffer::error &err) {
    // 页内容残缺时不应用它决定哪些镜像可以清理。
    return -EBADMSG;
  }

  return 0;
}

// 同步读取回收站的一页记录。
int trash_list(librados::IoCtx *ioctx,
               const std::string &start, uint64_t max_return,
               map<string, cls::rbd::TrashImageSpec> *entries)
{
  librados::ObjectReadOperation op;
  trash_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_TRASH, &op, &out_bl);
  // 访问失败不能作为回收站已空的依据。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  return trash_list_finish(&iter, entries);
}

// 通过内部标识定位单条回收记录。
void trash_get_start(librados::ObjectReadOperation *op,
                     const std::string &id)
{
  bufferlist bl;
  encode(id, bl);
  op->exec(method::trash_get, bl);
}

// 向调用者提供的结构写入回收描述。
int trash_get_finish(bufferlist::const_iterator *it,
                     cls::rbd::TrashImageSpec *trash_spec) {
  // 调用者须提供承载整条回收信息的结构。
  ceph_assert(trash_spec);
  try {
    decode(*trash_spec, *it);
  } catch (const ceph::buffer::error &err) {
    // 描述损坏时不根据部分时间字段判断删除期限。
    return -EBADMSG;
  }

  return 0;
}

// 从回收站对象同步查询指定镜像。
int trash_get(librados::IoCtx *ioctx, const std::string &id,
              cls::rbd::TrashImageSpec *trash_spec)
{
  librados::ObjectReadOperation op;
  trash_get_start(&op, id);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_TRASH, &op, &out_bl);
  // 条目已消失时保留查找错误。
  if (r < 0) {
    return r;
  }

  auto it = out_bl.cbegin();
  return trash_get_finish(&it, trash_spec);
}

// 让对象类检查旧状态后再变更回收流程阶段。
void trash_state_set(librados::ObjectWriteOperation *op,
                     const std::string &id,
                     const cls::rbd::TrashImageState &trash_state,
                     const cls::rbd::TrashImageState &expect_state)
{
  bufferlist bl;
  encode(id, bl);
  // 服务端先检查预期状态，匹配就写入目标值，失配但已达目标时直接成功。
  encode(trash_state, bl);
  // 当前状态既非预期也非目标时，服务端返回过期错误（-ESTALE）。
  encode(expect_state, bl);
  // 将比较和写入放在同一个类调用内，避免分开查询后覆盖并发变更。
  op->exec(method::trash_state_set, bl);
}

// 在回收站对象上同步执行条件变更。
int trash_state_set(librados::IoCtx *ioctx, const std::string &id,
                    const cls::rbd::TrashImageState &trash_state,
                    const cls::rbd::TrashImageState &expect_state)
{
  librados::ObjectWriteOperation op;
  trash_state_set(&op, id, trash_state, expect_state);

  // 返回服务端判断结果，不自动用其他预期状态重试。
  return ioctx->operate(RBD_TRASH, &op);
}

// 把名称登记到池内的命名空间目录。
void namespace_add(librados::ObjectWriteOperation *op,
                   const std::string &name)
{
  bufferlist bl;
  encode(name, bl);
  op->exec(method::namespace_add, bl);
}

// 同步向专用名称索引提交新增请求。
int namespace_add(librados::IoCtx *ioctx, const std::string &name)
{
  librados::ObjectWriteOperation op;
  namespace_add(&op, name);

  return ioctx->operate(RBD_NAMESPACE, &op);
}

// 以名称定位需要撤销的登记。
void namespace_remove(librados::ObjectWriteOperation *op,
                      const std::string &name)
{
  bufferlist bl;
  encode(name, bl);
  op->exec(method::namespace_remove, bl);
}

// 从命名空间目录同步移除一个名称。
int namespace_remove(librados::IoCtx *ioctx, const std::string &name)
{
  librados::ObjectWriteOperation op;
  namespace_remove(&op, name);

  return ioctx->operate(RBD_NAMESPACE, &op);
}

// 构造按名称继续读取的分页请求。
void namespace_list_start(librados::ObjectReadOperation *op,
                          const std::string &start, uint64_t max_return)
{
  bufferlist bl;
  // 传入上一页末名和本页最多读取的名称个数。
  encode(start, bl);
  encode(max_return, bl);
  op->exec(method::namespace_list, bl);
}

// 将回包按顺序还原为名称列表。
int namespace_list_finish(bufferlist::const_iterator *it,
                          std::list<std::string> *entries)
{
  // 读取空目录时也要有可写的名称列表。
  ceph_assert(entries);

  try {
    decode(*entries, *it);
  } catch (const ceph::buffer::error &err) {
    // 名称截断后不能从部分列表推导下一页起点。
    return -EBADMSG;
  }

  return 0;
}

// 在专用命名空间索引上读取一页。
int namespace_list(librados::IoCtx *ioctx,
                   const std::string &start, uint64_t max_return,
                   std::list<std::string> *entries)
{
  librados::ObjectReadOperation op;
  namespace_list_start(&op, start, max_return);

  bufferlist out_bl;
  int r = ioctx->operate(RBD_NAMESPACE, &op, &out_bl);
  // 查询失败与读到空页分别报告。
  if (r < 0) {
    return r;
  }

  auto iter = out_bl.cbegin();
  return namespace_list_finish(&iter, entries);
}

// 指定服务端识别零区间的粒度与空对象策略。
void sparsify(librados::ObjectWriteOperation *op, uint64_t sparse_size,
              bool remove_empty)
{
  bufferlist bl;
  // 服务端按此字节粒度查找可省略的零区间。
  encode(sparse_size, bl);
  // 全零时允许删除才移除对象，否则保留空对象以遮挡父数据。
  encode(remove_empty, bl);
  // SparsifyRequest 将 -ENOENT 视为已完成，遇到 -EOPNOTSUPP 则改用稀疏读查找末尾的零区间。
  // 回退路径先比较尾部再裁剪，若并发写入改变了待裁内容就重新读取。
  op->exec(method::sparsify, bl);
}

// 向单个数据对象提交稀疏化请求。
int sparsify(librados::IoCtx *ioctx, const std::string &oid, uint64_t sparse_size,
             bool remove_empty)
{
  librados::ObjectWriteOperation op;
  // 保留上层根据父级重叠范围选定的删除策略。
  sparsify(&op, sparse_size, remove_empty);

  // 同步入口直接返回对象操作结果，不自行裁剪或忽略对象缺失。
  return ioctx->operate(oid, &op);
}

} // namespace cls_client
} // namespace librbd
