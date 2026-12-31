#ifndef CEPH_MCLIENTQUOTA_H
#define CEPH_MCLIENTQUOTA_H

#include <ostream>

#include "msg/Message.h"
#include "include/cephfs/types.h" // for nest_info_t, quota_info_t
#include "include/fs_types.h" // for inodeno_t

// MDS 推送配额和用量，客户端持有 client_lock 时只更新已缓存的非快照 inode。
class MClientQuota final : public SafeMessage {
public:
  // 用于与 CEPH_NOSNAP 组合查找本地缓存。
  inodeno_t ino;
  // 递归统计描述整个子树的使用量，线上仅传其中四个字段。
  nest_info_t rstat;
  // 限制值和本次用量一起替换客户端的配额视图。
  quota_info_t quota;

protected:
  // 先以零占位，发送方填入目标目录号或由解码器恢复。
  MClientQuota() :
    SafeMessage{CEPH_MSG_CLIENT_QUOTA},
    ino(0)
  {}
  ~MClientQuota() final {}

public:
  std::string_view get_type_name() const override { return "client_quota"; }
  void print(std::ostream& out) const override {
    out << "client_quota(";
    out << " [" << ino << "] ";
    out << rstat << " ";
    out << quota;
    out << ")";
  }

  // 按固定顺序发送目录标识、递归用量和配额。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
    // 递归变更时间与本次字节统计一起传输。
    encode(rstat.rctime, payload);
    encode(rstat.rbytes, payload);
    // 文件数与子目录数分别计数。
    encode(rstat.rfiles, payload);
    encode(rstat.rsubdirs, payload);
    // 最后写入限制，便于客户端结合用量判断。
    encode(quota, payload);
  }
  // 只还原发送端选取的递归统计字段。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    decode(ino, p);
    // 按时间、字节数、文件数和子目录数还原用量。
    decode(rstat.rctime, p);
    decode(rstat.rbytes, p);
    decode(rstat.rfiles, p);
    decode(rstat.rsubdirs, p);
    // 读取与该目录配套的配额限制。
    decode(quota, p);
    // 此格式没有可忽略的尾部字段，残余字节会触发断言。
    ceph_assert(p.end());
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
