// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "msg/Message.h"

/*
 * instruct an OSD to scrub some or all pg(s)
 */

// 管理器向目标 OSD 下发巡检意图，快速分派逐个转换为 RequestScrub 事件。
class MOSDScrub2 final : public Message {
public:
  // 首版同时传递目标分片列表和两项巡检选项。
  static constexpr int HEAD_VERSION = 1;
  // 接收端按首版固定字段顺序解析。
  static constexpr int COMPAT_VERSION = 1;

  // OSD 验证监视器或管理器来源后还要核对集群标识，不匹配就释放消息。
  uuid_d fsid;
  // 接收端用此版本同时填写事件的发送版本和请求版本。
  epoch_t epoch;
  // 列表逐项指定要巡检的 PG 分片，空列表在 handle_fast_scrub 中不产生事件。
  std::vector<spg_t> scrub_pgs;
  // 请求修复发现的问题，管理器对 repair 命令单独设置此位。
  bool repair = false;
  // 请求深度巡检，和修复开关分别传输。
  bool deep = false;

  // 接收对象的 epoch 由后续解码填入，使用前必须完成解析。
  MOSDScrub2() : Message{MSG_OSD_SCRUB2, HEAD_VERSION, COMPAT_VERSION} {}
  // 复制目标列表和下令时的映射版本，发送后由各 PG 独立调度。
  MOSDScrub2(const uuid_d& f, epoch_t e, std::vector<spg_t>& pgs, bool r, bool d) :
    Message{MSG_OSD_SCRUB2, HEAD_VERSION, COMPAT_VERSION},
    fsid(f), epoch(e), scrub_pgs(pgs), repair(r), deep(d) {}
private:
  // 事件已取得所需参数后，分派器即可释放原消息。
  ~MOSDScrub2() final {}

public:
  std::string_view get_type_name() const override { return "scrub2"; }
  void print(std::ostream& out) const override {
    out << "scrub2(" << scrub_pgs;
    if (repair)
      out << " repair";
    if (deep)
      out << " deep";
    out << ")";
  }

  // 按固定布局封装一批共享巡检选项的目标。
  void encode_payload(uint64_t features) override {
    using ceph::encode;
    // 写入集群和选定目标时的映射版本。
    encode(fsid, payload);
    encode(epoch, payload);
    // 保留分片号，保证纠删码池也能定位到指定的 PG 分片。
    encode(scrub_pgs, payload);
    // 线上顺序为先修复后深度，构造 RequestScrub 时参数顺序相反。
    encode(repair, payload);
    encode(deep, payload);
  }
  // 恢复批量指令，实际巡检仍需各目标 PG 消费事件。
  void decode_payload() override {
    using ceph::decode;
    auto p = payload.cbegin();
    // 读取集群标识和事件版本，不使用接收时的本地版本替换。
    decode(fsid, p);
    decode(epoch, p);
    // 取出完整列表，再按发送顺序恢复两个独立开关。
    decode(scrub_pgs, p);
    decode(repair, p);
    decode(deep, p);
  }
private:
  template<class T, typename... Args>
  friend boost::intrusive_ptr<T> ceph::make_message(Args&&... args);
};
