// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "Types.h"
#include "SocketCommon.h"

#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::Types: " << __func__ << ": "

namespace ceph {
namespace immutable_obj_cache {

// 默认构造保留公共字段待填，不能直接用于发送。
ObjectCacheRequest::ObjectCacheRequest() {}
// 保存双方用来分派和匹配的类型及序号。
ObjectCacheRequest::ObjectCacheRequest(uint16_t t, uint64_t s)
  : type(t), seq(s) {}
// 通过虚析构释放派生消息及基类持有的缓冲区。
ObjectCacheRequest::~ObjectCacheRequest() {}

// 按统一帧格式编码消息，再由具体类型追加扩展字段。
void ObjectCacheRequest::encode() {
  // 写入版本二、最低兼容版本一的前缀并预留长度。
  ENCODE_START(2, 1, payload);
  // 类型和序号的位置固定，接收方据此前置选择消息类。
  ceph::encode(type, payload);
  ceph::encode(seq, payload);
  // 注册确认和回源通知仅含公共字段。
  if (!payload_empty()) {
    encode_payload();
  }
  // 根据实际写入的正文大小回填长度。
  ENCODE_FINISH(payload);
}

// 从帧起点重新解码，允许具体消息按发送端版本读取字段。
void ObjectCacheRequest::decode(bufferlist& bl) {
  auto i = bl.cbegin();
  // 校验兼容版本和结构边界，再读取公共字段。
  DECODE_START(2, i);
  ceph::decode(type, i);
  ceph::decode(seq, i);
  // 只给有扩展内容的派生类传递当前迭代位置与帧版本。
  if (!payload_empty()) {
    decode_payload(i, struct_v);
  }
  // 按声明边界结束本帧，允许跳过未消费的尾部字段。
  DECODE_FINISH(i);
}

// 默认注册消息的版本字符串为空。
ObjectCacheRegData::ObjectCacheRegData() {}
// 预读公共字段后构造待解析的注册请求。
ObjectCacheRegData::ObjectCacheRegData(uint16_t t, uint64_t s)
  : ObjectCacheRequest(t, s) {}
// 发送端复制软件版本，供服务端判断是否支持空路径。
ObjectCacheRegData::ObjectCacheRegData(uint16_t t, uint64_t s,
                                       const std::string &version)
  : ObjectCacheRequest(t, s),
    version(version) {
}

// 注册消息销毁时一并释放版本字符串。
ObjectCacheRegData::~ObjectCacheRegData() {}

// 软件版本以普通字符串写入，与结构版本分开。
void ObjectCacheRegData::encode_payload() {
  ceph::encode(version, payload);
}

// 兼容只发送公共字段的注册请求。
void ObjectCacheRegData::decode_payload(bufferlist::const_iterator i,
                                        __u8 encode_version) {
  // 已到帧尾时保留默认空版本，避免继续读取。
  if (i.end()) {
    return;
  }
  // 读取软件版本后由控制器保存到对应会话。
  ceph::decode(version, i);
}

// 默认注册确认尚未关联请求。
ObjectCacheRegReplyData::ObjectCacheRegReplyData() {}
// 用收到的序号构造仅含公共部分的注册确认。
ObjectCacheRegReplyData::ObjectCacheRegReplyData(uint16_t t, uint64_t s)
  : ObjectCacheRequest(t, s) {}

// 注册确认没有需要额外释放的载荷。
ObjectCacheRegReplyData::~ObjectCacheRegReplyData() {}

// 注册确认的编码全部由基类完成。
void ObjectCacheRegReplyData::encode_payload() {}

// 注册确认的解码无需消费附加字段。
void ObjectCacheRegReplyData::decode_payload(bufferlist::const_iterator bl,
                                            __u8 encode_version) {}

// 将查询参数保存在消息中，编码时另按协议字段顺序写入。
ObjectCacheReadData::ObjectCacheReadData(uint16_t t, uint64_t s,
                                         uint64_t read_offset,
                                         uint64_t read_len,
                                         uint64_t pool_id, uint64_t snap_id,
                                         uint64_t object_size,
                                         std::string oid,
                                         std::string pool_namespace)
  : ObjectCacheRequest(t, s), read_offset(read_offset),
    read_len(read_len), pool_id(pool_id), snap_id(snap_id),
    object_size(object_size), oid(oid), pool_namespace(pool_namespace)
{}

// 解码前先保留查询类型和序号，对象大小沿用字段默认值。
ObjectCacheReadData::ObjectCacheReadData(uint16_t t, uint64_t s)
  : ObjectCacheRequest(t, s) {}

// 查询对象销毁时释放其持有的字符串。
ObjectCacheReadData::~ObjectCacheReadData() {}

// 写入查询的区间与对象身份，并在末尾扩展布局大小。
void ObjectCacheReadData::encode_payload() {
  // 保留旧协议中的对象内偏移和长度位置。
  ceph::encode(read_offset, payload);
  ceph::encode(read_len, payload);
  // 池、快照、对象名和命名空间必须与解码次序一致。
  ceph::encode(pool_id, payload);
  ceph::encode(snap_id, payload);
  ceph::encode(oid, payload);
  ceph::encode(pool_namespace, payload);
  // 新字段置于末尾，使旧读者仍可解析前面的对象信息。
  ceph::encode(object_size, payload);
}

// 先读取两个版本共有的查询字段。
void ObjectCacheReadData::decode_payload(bufferlist::const_iterator i,
                                        __u8 encode_version) {
  // 还原对象内的字节范围，控制器当前只按整对象查找。
  ceph::decode(read_offset, i);
  ceph::decode(read_len, i);
  // 依次恢复缓存键所需的四个定位字段。
  ceph::decode(pool_id, i);
  ceph::decode(snap_id, i);
  ceph::decode(oid, i);
  ceph::decode(pool_namespace, i);
  // 版本一没有末尾大小字段，沿用新建消息中的零值。
  if (encode_version >= 2) {
    ceph::decode(object_size, i);
  }
}

// 复制服务端选定的路径，允许以空串表达对象缺失。
ObjectCacheReadReplyData::ObjectCacheReadReplyData(uint16_t t, uint64_t s,
                                                   std::string cache_path)
  : ObjectCacheRequest(t, s), cache_path(cache_path) {}
// 先用公共字段创建回复，路径留待正文解码。
ObjectCacheReadReplyData::ObjectCacheReadReplyData(uint16_t t, uint64_t s)
  : ObjectCacheRequest(t, s) {}

// 路径随回复回收，回调需要留存时应复制。
ObjectCacheReadReplyData::~ObjectCacheReadReplyData() {}

// 把路径作为字符串编码，空串仍包含长度信息。
void ObjectCacheReadReplyData::encode_payload() {
  ceph::encode(cache_path, payload);
}

// 还原路径并保留空串供父镜像分派层识别。
void ObjectCacheReadReplyData::decode_payload(bufferlist::const_iterator i,
                                              __u8 encode_version) {
  ceph::decode(cache_path, i);
}

// 默认回源通知尚未绑定具体查询。
ObjectCacheReadRadosData::ObjectCacheReadRadosData() {}
// 用查询序号标识应继续向下分派的请求。
ObjectCacheReadRadosData::ObjectCacheReadRadosData(uint16_t t, uint64_t s)
  : ObjectCacheRequest(t, s) {}

// 回源消息只需基类和成员的常规清理。
ObjectCacheReadRadosData::~ObjectCacheReadRadosData() {}

// 回源类型本身已说明动作，不再附加数据。
void ObjectCacheReadRadosData::encode_payload() {}

// 解码回源通知时没有路径可以读取。
void ObjectCacheReadRadosData::decode_payload(bufferlist::const_iterator i,
                                              __u8 encode_version) {}

// 先探测公共字段选择具体类，再从帧头执行完整解码。
ObjectCacheRequest* decode_object_cache_request(bufferlist payload_buffer) {
  ObjectCacheRequest* req = nullptr;

  uint16_t type;
  uint64_t seq;
  auto i = payload_buffer.cbegin();
  // 首轮只要求兼容版本一的公共布局，版本二发送帧仍可通过。
  DECODE_START(1, i);
  ceph::decode(type, i);
  ceph::decode(seq, i);
  // 结束探测时跳过扩展区，完整帧仍保留供第二轮读取。
  DECODE_FINISH(i);

  switch (type) {
    // 注册请求需要兼容可选的软件版本。
    case RBDSC_REGISTER: {
      req = new ObjectCacheRegData(type, seq);
      break;
    }
    // 对象查询由派生类判断是否存在布局大小字段。
    case RBDSC_READ: {
      req = new ObjectCacheReadData(type, seq);
      break;
    }
    // 注册确认无需附加信息。
    case RBDSC_REGISTER_REPLY: {
      req = new ObjectCacheRegReplyData(type, seq);
      break;
    }
    // 路径回复需继续解码可能为空的字符串。
    case RBDSC_READ_REPLY: {
      req = new ObjectCacheReadReplyData(type, seq);
      break;
    }
    // 回源回复只需保留查询序号。
    case RBDSC_READ_RADOS: {
      req = new ObjectCacheReadRadosData(type, seq);
      break;
    }
    // 未识别的类型直接触发断言，没有通用降级消息。
    default:
      ceph_assert(0);
  }

  // 重新从原缓冲区起点读取，按具体类型恢复全部有效字段。
  req->decode(payload_buffer);

  // 返回堆上消息，后续由会话或客户端完成路径回收。
  return req;
}

}  // namespace immutable_obj_cache
}  // namespace ceph
