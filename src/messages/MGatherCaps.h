#ifndef CEPH_MGATHERCAPS_H
#define CEPH_MGATHERCAPS_H

#include "messages/MMDSOp.h"


// 权威 MDS 提醒副本汇集指定 inode 的客户端能力，实际导出由副本端迁移器决定。
class MGatherCaps final : public MMDSOp {
  // 第 1 版请求只需一个 inode 号。
  static constexpr int HEAD_VERSION = 1;
  static constexpr int COMPAT_VERSION = 1;

public:
  // 副本按此编号查缓存，未命中时直接结束。
  inodeno_t ino;

protected:
  // 创建汇集请求后，发送方为每个副本填入同一 inode 号。
  MGatherCaps() :
    MMDSOp{MSG_MDS_GATHERCAPS, HEAD_VERSION, COMPAT_VERSION} {}
  ~MGatherCaps() final {}

public:
  std::string_view get_type_name() const override { return "gather_caps"; }
  void print(std::ostream& o) const override {
    o << "gather_caps(" << ino << ")";
  }

  // 只传目标编号，能力内容由后续导出消息携带。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    encode(ino, payload);
  }
  // 恢复目标供副本检查本地是否持有能力。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 有能力、非权威、归属明确且尚未导出能力时，迁移器才调用 export_caps。
    decode(ino, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
  template<class T, typename... Args>
  friend MURef<T> crimson::make_message(Args&&... args);
};

#endif
