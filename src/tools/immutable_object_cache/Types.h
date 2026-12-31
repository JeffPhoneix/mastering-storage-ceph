// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CACHE_TYPES_H
#define CEPH_CACHE_TYPES_H

#include "include/encoding.h"
#include "include/Context.h"
#include "SocketCommon.h"

namespace ceph {
namespace immutable_obj_cache {

namespace {
// 紧凑映射编码前缀，供流式套接字在解码前确定帧长。
struct HeaderHelper {
  // 发送端结构版本，决定正文可含哪些扩展字段。
  uint8_t v;
  // 能够读取该帧的最低兼容版本。
  uint8_t c_v;
  // 小端正文长度，以字节计且不含此前缀。
  ceph_le32 len;
}__attribute__((packed));

// 收发两端先按此固定长度读取版本和长度信息。
inline uint8_t get_header_size() {
  return sizeof(HeaderHelper);
}

// 调用方需先收齐头部，再从缓冲区取得剩余字节数。
inline uint32_t get_data_len(char* buf) {
  HeaderHelper* header = reinterpret_cast<HeaderHelper*>(buf);
  return header->len;
}
}  //  namespace

// 统一封装注册、查询及回复，只有协议字段进入字节流。
class ObjectCacheRequest {
 public:
  // 线上类型码，客户端故障回退也会改写本地请求的此字段。
  uint16_t type;
  // 连接内请求序号，服务端原样回显以匹配回调。
  uint64_t seq;

  // 保存包含版本头和公共字段的完整编码帧。
  bufferlist payload;

  // 仅客户端原查询持有的本地完成回调。
  CacheGenContextURef process_msg;

  // 默认构造未指定类型和序号，使用前需填入。
  ObjectCacheRequest();
  // 用已知消息类型和请求序号构造公共部分。
  ObjectCacheRequest(uint16_t type, uint64_t seq);
  // 允许通过公共指针释放具体消息。
  virtual ~ObjectCacheRequest();

  // encode consists of two steps
  // step 1 : directly encode common bits using encode method of base classs.
  // step 2 : according to payload_empty, determine whether addtional bits
  //          need to be encoded which be implements by child class.
  // 生成可直接追加到套接字发送缓冲区的编码帧。
  void encode();
  // 从完整帧读取公共字段，再按派生类型解析正文。
  void decode(bufferlist& bl);
  // 按值返回缓冲列表，发送端可在消息销毁后保留字节。
  bufferlist get_payload_bufferlist() { return payload; }

  // 在公共字段之后追加类型专有数据。
  virtual void encode_payload() = 0;
  // 从公共字段之后按发送端结构版本解释扩展内容。
  virtual void decode_payload(bufferlist::const_iterator bl_it,
                              __u8 encode_version) = 0;
  // 控制器按具体消息类报告的类型分派。
  virtual uint16_t get_request_type() = 0;
  // 真表示仅有公共字段，编码帧本身仍有内容。
  virtual bool payload_empty() = 0;
};

// 注册请求可附带客户端软件版本，用来区分缺失对象的应答方式。
class ObjectCacheRegData : public ObjectCacheRequest {
 public:
  // 空串表示客户端未提供版本信息，与帧编码版本相互独立。
  std::string version;
  // 构造尚未填充公共字段的注册消息。
  ObjectCacheRegData();
  // 发送端同时提供序号和软件版本。
  ObjectCacheRegData(uint16_t t, uint64_t s, const std::string &version);
  // 解码时先根据公共字段创建空版本的实例。
  ObjectCacheRegData(uint16_t t, uint64_t s);
  // 版本字符串由注册消息自身持有。
  ~ObjectCacheRegData() override;
  // 将软件版本作为字符串追加。
  void encode_payload() override;
  // 允许旧注册帧省略版本字段。
  void decode_payload(bufferlist::const_iterator bl,
                      __u8 encode_version) override;
  // 将此类消息交给控制器的注册分支。
  uint16_t get_request_type() override { return RBDSC_REGISTER; }
  // 发送时即使版本为空也编码字符串长度。
  bool payload_empty() override { return false; }
};

// 注册确认仅凭类型和序号通知客户端。
class ObjectCacheRegReplyData : public ObjectCacheRequest {
 public:
  // 创建尚未指定公共字段的确认消息。
  ObjectCacheRegReplyData();
  // 回显注册请求的序号。
  ObjectCacheRegReplyData(uint16_t t, uint64_t s);
  // 支持经基类指针回收确认消息。
  ~ObjectCacheRegReplyData() override;
  // 注册确认没有额外字段需要写入。
  void encode_payload() override;
  // 解码公共字段后无需继续读取。
  void decode_payload(bufferlist::const_iterator iter,
                      __u8 encode_version) override;
  // 客户端收到此类型才设置会话可用。
  uint16_t get_request_type() override { return RBDSC_REGISTER_REPLY; }
  // 跳过注册确认的扩展编解码。
  bool payload_empty() override { return true; }
};

// 查询消息携带完整对象身份，当前客户端按整对象查询。
class ObjectCacheReadData : public ObjectCacheRequest {
 public:
  // 对象内字节偏移，当前查询固定传零。
  uint64_t read_offset;
  // 区间字节数，当前传零，实际区间保留在父镜像读请求中。
  uint64_t read_len;
  // 数据池编号，供服务端选择池操作上下文。
  uint64_t pool_id;
  // 读快照编号，同名对象的不同快照使用不同键。
  uint64_t snap_id;
  // 布局对象大小以字节计，旧帧缺失此字段时维持零。
  uint64_t object_size = 0;
  // 数据对象名，供缓存键和集群读取共同使用。
  std::string oid;
  // 池内命名空间，参与定位和缓存隔离。
  std::string pool_namespace;
  // 发送端填入查询范围、对象身份和限流所需大小。
  ObjectCacheReadData(uint16_t t, uint64_t s, uint64_t read_offset,
                      uint64_t read_len, uint64_t pool_id,
                      uint64_t snap_id, uint64_t object_size,
                      std::string oid, std::string pool_namespace);
  // 接收端先填公共字段，再从正文还原对象信息。
  ObjectCacheReadData(uint16_t t, uint64_t s);
  // 回收消息持有的对象名与命名空间。
  ~ObjectCacheReadData() override;
  // 按协议顺序写入查询字段，大小放在末尾。
  void encode_payload() override;
  // 按结构版本判断是否读取对象大小。
  void decode_payload(bufferlist::const_iterator bl,
                      __u8 encode_version) override;
  // 控制器据此进入对象查询分支。
  uint16_t get_request_type() override { return RBDSC_READ; }
  // 查询必须携带对象定位信息。
  bool payload_empty() override { return false; }
};

// 路径回复只提供文件位置或缺失标记，不传输对象内容。
class ObjectCacheReadReplyData : public ObjectCacheRequest {
 public:
  // 新客户端用空路径区分已知缺失和普通文件命中。
  std::string cache_path;
  // 服务端用查询序号和选定的路径组成回复。
  ObjectCacheReadReplyData(uint16_t t, uint64_t s, std::string cache_path);
  // 客户端先按公共字段创建待解码的回复。
  ObjectCacheReadReplyData(uint16_t t, uint64_t s);
  // 回复销毁后不能再引用其中的路径。
  ~ObjectCacheReadReplyData() override;
  // 空路径也按字符串编码。
  void encode_payload() override;
  // 从回复中恢复客户端将要打开的文件位置。
  void decode_payload(bufferlist::const_iterator bl,
                      __u8 encode_version) override;
  // 该类型使对象分派层继续检查路径。
  uint16_t get_request_type() override { return RBDSC_READ_REPLY; }
  // 存在路径字段与路径长度是否为零是两个不同条件。
  bool payload_empty() override { return false; }
};

// 回源回复要求客户端继续向下分派当前对象读。
class ObjectCacheReadRadosData : public ObjectCacheRequest {
 public:
  // 创建尚未指定序号的回源消息。
  ObjectCacheReadRadosData();
  // 以原查询序号关联需要回退的读请求。
  ObjectCacheReadRadosData(uint16_t t, uint64_t s);
  // 支持客户端按公共消息类型释放回源通知。
  ~ObjectCacheReadRadosData() override;
  // 回源通知不写入文件路径。
  void encode_payload() override;
  // 回源通知无需读取扩展字段。
  void decode_payload(bufferlist::const_iterator bl,
                      __u8 encode_version) override;
  // 此类型直接触发下层读取，不进入空路径判断。
  uint16_t get_request_type() override { return RBDSC_READ_RADOS; }
  // 公共类型和序号已完整表达回源决定。
  bool payload_empty() override { return true; }
};

// 从完整帧创建具体消息，返回的对象由接收方负责释放。
ObjectCacheRequest* decode_object_cache_request(bufferlist payload_buffer);

}  // namespace immutable_obj_cache
}  // namespace ceph
#endif  // CEPH_CACHE_TYPES_H
