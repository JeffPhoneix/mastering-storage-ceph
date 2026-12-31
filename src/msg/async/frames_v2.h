#ifndef _MSG_ASYNC_FRAMES_V2_
#define _MSG_ASYNC_FRAMES_V2_

#include "include/buffer.h"
#include "include/byteorder.h" // for ceph_le*
#include "include/ceph_features.h" // for CEPH_FEATUREMASK_*
#include "include/intarith.h" // for p2roundup()
#include "include/sha_digest.h" // for sha256_digest_t
#include "common/Clock.h"
#include "crypto_onwire.h"
#include "compression_onwire.h"
#include "msg/msg_types.h" // for entity_addr_t, entity_addrvec_t
#include <array>
#include <cstddef>
#include <cstdint>
#include <iosfwd>
#include <utility>

#include <boost/container/static_vector.hpp>

/**
 * Protocol V2 Frame Structures
 * 
 * Documentation in: doc/dev/msgr2.rst
 **/

namespace ceph::msgr::v2 {

// 双方必须支持地址向量编码，身份协商会检查这一特性。
// We require these features from any peer, period, in order to encode
// a entity_addrvec_t.
const uint64_t msgr2_required = CEPH_FEATUREMASK_MSG_ADDR2;

// 额外假设只用于控制帧内的地址编码，消息体仍使用连接协商出的特性。
// We additionally assume the peer has the below features *purely for
// the purpose of encoding the frames themselves*.  The only complex
// types in the frames are entity_addr_t and entity_addrvec_t, and we
// specifically want the peer to understand the (new in nautilus)
// TYPE_ANY.  We treat narrow this assumption to frames because we
// expect there may be future clients (the kernel) that understand
// msgr v2 and understand this encoding but don't necessarily have
// everything else that SERVER_NAUTILUS implies.  Yes, a fresh feature
// bit would be a cleaner approach, but those are scarce these days.
const uint64_t msgr2_frame_assumed =
		   msgr2_required |
		   CEPH_FEATUREMASK_SERVER_NAUTILUS;

// 前导中的单字节标签让协议层选择对应控制状态或消息分发路径。
enum class Tag : __u8 {
  // 起始值固定为一，后续枚举顺序决定线路上的类型编号。
  HELLO = 1,
  // 以下认证标签区分首次请求、方法拒绝、多轮交互、完成和签名核对。
  AUTH_REQUEST,
  AUTH_BAD_METHOD,
  AUTH_REPLY_MORE,
  AUTH_REQUEST_MORE,
  AUTH_DONE,
  AUTH_SIGNATURE,
  // 双方交换身份和特性，能力不足时单独返回缺失位。
  CLIENT_IDENT,
  SERVER_IDENT,
  IDENT_MISSING_FEATURES,
  // 重连应答可要求重置、更新序号、接受续接或暂时等待。
  SESSION_RECONNECT,
  SESSION_RESET,
  SESSION_RETRY,
  SESSION_RETRY_GLOBAL,
  SESSION_RECONNECT_OK,
  WAIT,
  // 普通消息帧承载消息头及最多三段正文。
  MESSAGE,
  // 保活应答回显探测时间，与按消息序号确认的帧分开。
  KEEPALIVE2,
  KEEPALIVE2_ACK,
  // 累计确认只推进消息传输层的发送记录。
  ACK,
  // 先声明压缩意愿及候选算法，再返回协商结果。
  COMPRESSION_REQUEST,
  COMPRESSION_DONE
};

// 描述一个段在前导中的紧凑小端布局。
struct segment_t {
  // TODO: this will be dropped with support for `allocation policies`.
  // We need them because of the rx_buffers zero-copy optimization.
  // 大块消息数据请求按四千零九十六字节对齐。
  static constexpr __u16 PAGE_SIZE_ALIGNMENT = 4096;

  // 控制载荷、消息头及前两段正文默认按指针大小对齐。
  static constexpr __u16 DEFAULT_ALIGNMENT = sizeof(void *);

  // 记录压缩决策之后、加密填充之前的有效字节数。
  ceph_le32 length;
  // 接收端按此字节边界分配读缓冲区。
  ceph_le16 alignment;
} __attribute__((packed));

// 固定各类载荷的段下标，中间空段不会改变后续字段位置。
struct SegmentIndex {
  // 消息使用四个槽，末尾连续的空槽可省略传输。
  struct Msg {
    // 首段保存协议消息头，限流统计正文时跳过它。
    static constexpr std::size_t HEADER = 0;
    // 前部承载消息类型对应的编码内容。
    static constexpr std::size_t FRONT = 1;
    // 中间段允许为空，避免后续数据段被误当作中间段。
    static constexpr std::size_t MIDDLE = 2;
    // 数据段单独指定页对齐要求。
    static constexpr std::size_t DATA = 3;
  };

  // 控制帧所有字段共用一段。
  struct Control {
    // 即使控制帧没有字段也保留第零段。
    static constexpr std::size_t PAYLOAD = 0;
  };
};

// 安全模式按十六字节块补齐各段。
static constexpr uint8_t CRYPTO_BLOCK_SIZE { 16 };

// 单个前导最多描述四段，收发两端据此限制数组大小。
static constexpr std::size_t MAX_NUM_SEGMENTS = 4;

// 当前实现使用一个固定前导，后续段如何读取由它决定。
// V2 preamble consists of one or more preamble blocks depending on
// the number of segments a particular frame needs. Each block holds
// up to MAX_NUM_SEGMENTS segments and has its own CRC.
//
// XXX: currently the multi-segment facility is NOT implemented.
struct preamble_block_t {  
  // 帧类型决定载荷应交给哪一种解码器。
  // Tag. For multi-segmented frames the value is the same
  // between subsequent preamble blocks.
  __u8 tag;

  // 实际段数在一到四之间，只有单段帧允许最后一段为空。
  // Number of segments to go in entire frame. First preable block has
  // set this to just #segments, second #segments - MAX_NUM_SEGMENTS,
  // third to #segments - MAX_NUM_SEGMENTS and so on.
  __u8 num_segments;

  // 仅前面指定数量的描述有效，其余槽发送时清零。
  segment_t segments[MAX_NUM_SEGMENTS];

  // 早期标志指示本帧是否实际采用了压缩。
  __u8 flags;
  // 保留字节也纳入前导校验。
  __u8 _reserved;

  // 校验范围止于本字段之前，独立于数据段校验开关。
  // CRC32 for this single preamble block.
  ceph_le32 crc;
} __attribute__((packed));
// 紧凑前导须能按整块输入安全模式处理器。
static_assert(sizeof(preamble_block_t) % CRYPTO_BLOCK_SIZE == 0);
static_assert(std::is_standard_layout<preamble_block_t>::value);

// 旧版普通格式无条件携带尾部。
struct epilogue_crc_rev0_block_t {
  // 最低位标明发送方是否中止本帧。
  __u8 late_flags;  // FRAME_LATE_FLAG_ABORTED
  // 第一个槽对应首段，所有段的校验值均在这里。
  ceph_le32 crc_values[MAX_NUM_SEGMENTS];
} __attribute__((packed));
static_assert(std::is_standard_layout_v<epilogue_crc_rev0_block_t>);

// 新版普通格式仅多段帧带尾部。
struct epilogue_crc_rev1_block_t {
  // 低四位编码完成或中止，其他低位组合非法。
  __u8 late_status;  // FRAME_LATE_STATUS_*
  // 首段校验值随首段发送，尾部零号槽从第二段算起。
  ceph_le32 crc_values[MAX_NUM_SEGMENTS - 1];
} __attribute__((packed));
static_assert(std::is_standard_layout_v<epilogue_crc_rev1_block_t>);

// 旧版安全尾部与前导及所有段共用认证标签。
struct epilogue_secure_rev0_block_t {
  // 认证通过后再解释中止标志。
  __u8 late_flags;  // FRAME_LATE_FLAG_ABORTED
  // 将单字节标志补齐到一个密码块。
  __u8 padding[CRYPTO_BLOCK_SIZE - sizeof(late_flags)];
} __attribute__((packed));
static_assert(sizeof(epilogue_secure_rev0_block_t) % CRYPTO_BLOCK_SIZE == 0);
static_assert(std::is_standard_layout_v<epilogue_secure_rev0_block_t>);

// 新版安全尾部归入首段之后的认证单元。
// epilogue_secure_rev0_block_t with late_flags changed to late_status
struct epilogue_secure_rev1_block_t {
  // 低四位与新版普通帧共用同一组状态码。
  __u8 late_status;  // FRAME_LATE_STATUS_*
  // 补齐固定块长，认证标签另计。
  __u8 padding[CRYPTO_BLOCK_SIZE - sizeof(late_status)];
} __attribute__((packed));
static_assert(sizeof(epilogue_secure_rev1_block_t) % CRYPTO_BLOCK_SIZE == 0);
static_assert(std::is_standard_layout_v<epilogue_secure_rev1_block_t>);

// 非空首段在新版普通模式下另带四字节校验字段。
static constexpr uint32_t FRAME_CRC_SIZE = 4;
// 新版安全前导固定容纳首段的前四十八字节，不足时补零。
static constexpr uint32_t FRAME_PREAMBLE_INLINE_SIZE = 48;
static_assert(FRAME_PREAMBLE_INLINE_SIZE % CRYPTO_BLOCK_SIZE == 0);
// 当前消息头可完全放入内联区。
// just for performance, nothing should break otherwise
static_assert(sizeof(ceph_msg_header2) <= FRAME_PREAMBLE_INLINE_SIZE);
// 此长度包含前导和内联区，尚未包含末尾认证标签。
static constexpr uint32_t FRAME_PREAMBLE_WITH_INLINE_SIZE =
    sizeof(preamble_block_t) + FRAME_PREAMBLE_INLINE_SIZE;

// 旧版使用单个标志位，新版改用可检查合法性的状态码。
// A frame can be aborted by the sender after transmitting the
// preamble and the first segment.  The remainder of the frame
// is filled with zeros, up until the epilogue.
//
// This flag is for msgr2.0.  Note that in crc mode, late_flags
// is not covered by any crc -- a single bit flip can result in
// a completed frame being dropped or in an aborted frame with
// garbage segment payloads being dispatched.
#define FRAME_LATE_FLAG_ABORTED           (1<<0)

// 新版检查低四位完整码字，不能只测试最低位。
// For msgr2.1, FRAME_LATE_STATUS_ABORTED has the same meaning
// as FRAME_LATE_FLAG_ABORTED and late_status replaces late_flags.
// Bit error detection in crc mode is achieved by using a 4-bit
// nibble per flag with two code words that are far apart in terms
// of Hamming Distance (HD=4, same as provided by CRC32-C for
// input lengths over ~5K).
#define FRAME_LATE_STATUS_ABORTED         0x1
#define FRAME_LATE_STATUS_COMPLETE        0xe
#define FRAME_LATE_STATUS_ABORTED_MASK    0xf

// 高四位留作扩展，当前完成判断仅提取低位。
#define FRAME_LATE_STATUS_RESERVED_TRUE   0x10
#define FRAME_LATE_STATUS_RESERVED_FALSE  0xe0
#define FRAME_LATE_STATUS_RESERVED_MASK   0xf0

// 连接允许压缩也可能发送原始帧，接收端以此位判断是否解压。
// For msgr 2.1, FRAME_EARLY_X flags are sent as part of the prologue.
//
// This flag indicates whether frame segments have been compressed by
// sender, and used in segments' disassemblig phase.
#define FRAME_EARLY_DATA_COMPRESSED       0X1

// 帧布局、校验或解压错误通过此异常交回协议层。
struct FrameError : std::runtime_error {
  using runtime_error::runtime_error;
};

// 保存当前帧描述，分别服务于协议的发送组帧和接收拆帧。
class FrameAssembler {
public:
  // 借用会话中的处理器对，具体方向的处理器可在协商后装入。
  // crypto must be non-null
  FrameAssembler(const ceph::crypto::onwire::rxtx_t* crypto, bool is_rev1, 
    bool with_data_crc, const ceph::compression::onwire::rxtx_t* compression)
      : m_crypto(crypto), m_is_rev1(is_rev1), m_with_data_crc(with_data_crc),
        m_compression(compression) {}

  // 切换协议修订版时丢弃旧布局，下一帧须重新建立描述。
  void set_is_rev1(bool is_rev1) {
    // 旧段表和压缩标志不能带入新的帧格式。
    m_descs.clear();
    m_flags = 0;
    m_is_rev1 = is_rev1;
  }

  // 连接替换时可分别读取并移交收发方向的修订版。
  bool get_is_rev1() {
    return m_is_rev1;
  }

  // 取得当前已组装或已解析前导的实际段数。
  size_t get_num_segments() const {
    // 尚未建立段描述时不能推断后续读取次数。
    ceph_assert(!m_descs.empty());
    return m_descs.size();
  }

  // 按有效下标返回不含填充的字节数，接收限流采用此长度。
  uint32_t get_segment_logical_len(size_t seg_idx) const {
    ceph_assert(seg_idx < m_descs.size());
    return m_descs[seg_idx].logical_len;
  }

  // 返回指定段接收缓冲所需的地址对齐字节数。
  uint16_t get_segment_align(size_t seg_idx) const {
    ceph_assert(seg_idx < m_descs.size());
    return m_descs[seg_idx].align;
  }

  // 确定读帧第一步的固定读取量，此时还不知道各段长度。
  // Preamble:
  //
  //   preamble_block_t
  //   [preamble inline buffer + auth tag -- only in msgr2.1 secure mode]
  //
  // The preamble is generated unconditionally.
  //
  // In msgr2.1 secure mode, the first segment is inlined into the
  // preamble inline buffer, either fully or partially.
  uint32_t get_preamble_onwire_len() const {
    // 仅新版安全模式要一次读入内联区和前导认证标签。
    if (m_is_rev1 && m_crypto->rx) {
      return FRAME_PREAMBLE_WITH_INLINE_SIZE + get_auth_tag_len();
    }
    // 其余格式先读固定前导即可。
    return sizeof(preamble_block_t);
  }

  // 计算前导读完后该段还需从流中读取的字节数。
  // Segment:
  //
  //   segment payload
  //   [zero padding -- only in secure mode]
  //   [crc or auth tag -- only in msgr2.1, only for the first segment]
  //
  // For an empty segment, nothing is generated.  In msgr2.1 secure
  // mode, if the first segment gets fully inlined into the preamble
  // inline buffer, it is considered empty.
  uint32_t get_segment_onwire_len(size_t seg_idx) const {
    // 调用者必须先解析前导并按实际段数遍历。
    ceph_assert(seg_idx < m_descs.size());
    // 安全模式先按块补齐，再扣除已内联的字节。
    if (m_crypto->rx) {
      uint32_t padded_len = get_segment_padded_len(seg_idx);
      // 只有新版首段可能已有部分内容随前导读入。
      if (m_is_rev1 && seg_idx == 0) {
        // 超出内联区的余部单独认证，须加上它自己的标签。
        if (padded_len > FRAME_PREAMBLE_INLINE_SIZE) {
          return padded_len + get_auth_tag_len() - FRAME_PREAMBLE_INLINE_SIZE;
        }
        // 完全内联时返回零，接收方保留段槽但跳过读操作。
        return 0;
      }
      // 其余安全段的标签统一计入尾部。
      return padded_len;
    }
    // 新版普通模式的非空首段总要读取校验槽，即便不校验内容。
    if (m_is_rev1 && seg_idx == 0 && m_descs[0].logical_len > 0) {
      return m_descs[0].logical_len + FRAME_CRC_SIZE;
    }
    // 其他普通段没有独立附加字段。
    return m_descs[seg_idx].logical_len;
  }

  // 在段数已知后确定最后一次读取需要的尾部字节数。
  // Epilogue:
  //
  //   epilogue_*_block_t
  //   [auth tag -- only in secure mode]
  //
  // For msgr2.0, the epilogue is generated unconditionally.  In
  // crc mode, it stores crcs for all segments; the preamble is
  // covered by its own crc.  In secure mode, the epilogue auth tag
  // covers the whole frame.
  //
  // For msgr2.1, the epilogue is generated only if the frame has
  // more than one segment (i.e. at least one of second to fourth
  // segments is not empty).  In crc mode, it stores crcs for
  // second to fourh segments; the preamble and the first segment
  // are covered by their own crcs.  In secure mode, the epilogue
  // auth tag covers second to fourth segments; the preamble and the
  // first segment (if not fully inlined into the preamble inline
  // buffer) are covered by their own auth tags.
  //
  // Note that the auth tag format is an implementation detail of a
  // particular cipher.  FrameAssembler is concerned only with where
  // the auth tag is placed (at the end of the ciphertext) and how
  // long it is (RxHandler::get_extra_size_at_final()).  This is to
  // provide room for other encryption algorithms: currently we use
  // AES-128-GCM with 16-byte tags, but it is possible to switch to
  // e.g. AES-128-CBC + HMAC-SHA512 without affecting the protocol
  // (except for the cipher negotiation, of course).
  //
  // Additionally, each variant of the epilogue contains either
  // late_flags or late_status field that directs handling of frames
  // with more than one segment.
  uint32_t get_epilogue_onwire_len() const {
    ceph_assert(!m_descs.empty());
    // 新版单段帧没有尾部，继续读取会误消费下一帧。
    if (m_is_rev1 && m_descs.size() == 1) {
      return 0;
    }
    // 安全尾部的读取量还要包含最后一个认证标签。
    if (m_crypto->rx) {
      return (m_is_rev1 ? sizeof(epilogue_secure_rev1_block_t) :
                  sizeof(epilogue_secure_rev0_block_t)) + get_auth_tag_len();
    }
    // 普通尾部按版本选择包含全部段或仅余段校验槽的结构。
    return m_is_rev1 ? sizeof(epilogue_crc_rev1_block_t) :
                       sizeof(epilogue_crc_rev0_block_t);
  }

  // 汇总描述中的段长，不包含保护字段及前导尾部。
  uint64_t get_frame_logical_len() const;
  // 汇总实际传输长度，供组帧方核对输出缓冲。
  uint64_t get_frame_onwire_len() const;

  // 允许移动或修改输入段，返回尚待写入连接的完整帧。
  bufferlist assemble_frame(Tag tag, bufferlist segment_bls[],
                            const uint16_t segment_aligns[],
                            size_t segment_count);

  // 解析前导并返回标签，调用者需保留前导缓冲用于恢复内联首段。
  Tag disassemble_preamble(bufferlist& preamble_bl);

  // 原地还原各段，主动中止返回假，校验或解压错误抛出异常。
  bool disassemble_segments(bufferlist& preamble_bl, 
                            bufferlist segments_bls[], 
                            bufferlist& epilogue_bl) const;

private:
  // 保存当前单段的主机侧描述，收发两端共用同一套长度计算。
  struct segment_desc_t {
    // 已压缩的帧记录压缩字节数，解压后不回写此字段。
    uint32_t logical_len;
    // 接收分配所需对齐，与密码块填充相互独立。
    uint16_t align;
  };

  // 将有效长度向上补齐到协议块边界。
  uint32_t get_segment_padded_len(size_t seg_idx) const {
    return p2roundup<uint32_t>(m_descs[seg_idx].logical_len,
                               CRYPTO_BLOCK_SIZE);
  }

  // 由接收处理器提供每轮认证多出的标签字节数。
  uint32_t get_auth_tag_len() const {
    return m_crypto->rx->get_extra_size_at_final();
  }

  // 只查看本帧实际使用的压缩标志。
  bool is_compressed() const { 
    return m_flags & FRAME_EARLY_DATA_COMPRESSED; 
  }

  // 先逐段暂存，全部成功才替换输入并改写描述。
  void asm_compress(bufferlist segment_bls[]);

  // 旧版普通帧将全部段校验值集中放在尾部。
  bufferlist asm_crc_rev0(const preamble_block_t& preamble,
                          bufferlist segment_bls[]) const;
  // 旧版安全帧用一个标签覆盖全帧。
  bufferlist asm_secure_rev0(const preamble_block_t& preamble,
                             bufferlist segment_bls[]) const;
  // 新版普通帧把首段校验字段提前，单段时省略尾部。
  bufferlist asm_crc_rev1(const preamble_block_t& preamble,
                          bufferlist segment_bls[]) const;
  // 新版安全帧内联首段前缀并分组认证。
  bufferlist asm_secure_rev1(const preamble_block_t& preamble,
                             bufferlist segment_bls[]) const;

  // 拆帧内部按首段、剩余部分、按需解压的次序推进。
  // Like msgr1, and unlike msgr2.0, msgr2.1 allows interpreting the
  // first segment before reading in the rest of the frame.
  //
  // For msgr2.1 (set_is_rev1(true)), you may:
  //
  // - read in the first segment
  // - call disassemble_first_segment()
  // - use the contents of the first segment, for example to
  //   look up user-provided buffers based on ceph_msg_header2::tid
  // - read in the remaining segments, possibly directly into
  //   user-provided buffers
  // - read in epilogue
  // - call disassemble_remaining_segments()
  // - call disasm_all_decompress()
  //
  // For msgr2.0 (set_is_rev1(false)), disassemble_first_segment() is
  // a noop.  To accomodate, disassemble_remaining_segments() always
  // takes all segments and skips over the first segment in msgr2.1
  // case.  You must:
  //
  // - read in all segments
  // - read in epilogue
  // - call disassemble_remaining_segments()
  // - call disasm_all_decompress()
  //
  // disassemble_remaining_segments() returns true if the frame is
  // ready for dispatching, or false if it was aborted by the sender
  // and must be dropped.
  // 新版首段独立还原，旧版留给后续整体处理。
  void disassemble_first_segment(bufferlist& preamble_bl,
                                 bufferlist& segment_bl) const;
  // 返回假表示帧已被对端主动中止。
  bool disassemble_remaining_segments(bufferlist segment_bls[],
                                      bufferlist& epilogue_bl) const;
  // 对已完整验证且带压缩标志的各段执行解压。
  void disassemble_decompress(bufferlist segment_bls[]) const;

  // 旧版逐段对照尾部校验数组。
  bool disasm_all_crc_rev0(bufferlist segment_bls[],
                           bufferlist& epilogue_bl) const;
  // 旧版延续前导的解密状态到尾部验证。
  bool disasm_all_secure_rev0(bufferlist segment_bls[],
                              bufferlist& epilogue_bl) const;
  // 从新版普通首段移除并按需检查校验字段。
  void disasm_first_crc_rev1(bufferlist& preamble_bl,
                             bufferlist& segment_bl) const;
  // 对照新版尾部核验第二段起的载荷和状态。
  bool disasm_remaining_crc_rev1(bufferlist segment_bls[],
                                 bufferlist& epilogue_bl) const;
  // 拼接前导中的首段前缀和单独认证的余部。
  void disasm_first_secure_rev1(bufferlist& preamble_bl,
                                bufferlist& segment_bl) const;
  // 验证其余密文及尾部共用的标签。
  bool disasm_remaining_secure_rev1(bufferlist segment_bls[],
                                    bufferlist& epilogue_bl) const;

  // 将当前段表和帧标志编码到前导，最后计算前导校验值。
  void fill_preamble(Tag tag, preamble_block_t& preamble) const;
  friend std::ostream& operator<<(std::ostream& os,
                                  const FrameAssembler& frame_asm);

  // 保存本帧实际存在的段描述，容量与前导槽数相同。
  boost::container::static_vector<segment_desc_t, MAX_NUM_SEGMENTS> m_descs;
  // 由组帧入口清零或从收到的前导取值。
  __u8 m_flags;
  // 借用会话收发处理器对，接收指针为空表示普通帧格式。
  const ceph::crypto::onwire::rxtx_t* m_crypto;
  // 为真时采用新版首段和尾部布局。
  bool m_is_rev1;  // msgr2.1?
  // 控制普通帧数据段的校验计算与核对，前导始终校验。
  bool m_with_data_crc;
  // 借用会话压缩处理器对，逐帧标志决定是否需要解压。
  const ceph::compression::onwire::rxtx_t* m_compression;
};

// 以具体帧类型和各段对齐要求生成固定槽位的发送容器。
template <class T, uint16_t... SegmentAlignmentVs>
struct Frame {
  // 对齐参数个数决定槽数，实际传输时可省去末尾空槽。
  static constexpr size_t SegmentsNumV = sizeof...(SegmentAlignmentVs);
  // 编译期限制段数，使其能放进一个前导。
  static_assert(SegmentsNumV > 0 && SegmentsNumV <= MAX_NUM_SEGMENTS);
protected:
  // 派生帧按固定下标填入缓冲链，组帧时内容可能被移走。
  std::array<ceph::bufferlist, SegmentsNumV> segments;

private:
  // 按与缓冲槽一致的顺序保存每段所需的对齐字节数。
  static constexpr std::array<uint16_t, SegmentsNumV> alignments {
    SegmentAlignmentVs...
  };

public:
  // 由连接当前的发送装配器生成线路字节，尚未进入套接字。
  ceph::bufferlist get_buffer(FrameAssembler& tx_frame_asm) {
    // 标签由具体帧类型提供，对齐数组与段数组逐项对应。
    auto bl = tx_frame_asm.assemble_frame(T::tag, segments.data(),
                                          alignments.data(), SegmentsNumV);
    // 用装配器独立计算的传输长度核对实际输出。
    ceph_assert(bl.length() == tx_frame_asm.get_frame_onwire_len());
    return bl;
  }
};

// 控制帧把模板参数顺序作为单段载荷的编解码顺序。
// ControlFrames are used to manage transceiver state (like connections) and
// orchestrate transfers of MessageFrames. They use only single segment with
// marshalling facilities -- derived classes specify frame structure through
// Args pack while ControlFrame provides common encode/decode machinery.
template <class C, typename... Args>
class ControlFrame : public Frame<C, segment_t::DEFAULT_ALIGNMENT /* single segment */> {
protected:
  // 所有控制字段按顺序追加到唯一的载荷段。
  ceph::bufferlist &get_payload_segment() {
    return this->segments[SegmentIndex::Control::PAYLOAD];
  }

  // 解码后的值按声明顺序保存，具名访问器按位置返回引用。
  // this tuple is only used when decoding values from a payload segment
  std::tuple<Args...> _values;

  // 控制帧编码使用固定特性集，在连接特性协商完成前也能交换地址。
  // FIXME: for now, we assume specific features for the purpoess of encoding
  // the frames themselves (*not* messages in message frames!).
  uint64_t features = msgr2_frame_assumed;

  // 逐字段编码，方法或模式编号列表采用显式计数前缀。
  template <typename T>
  inline void _encode_payload_each(T &t) {
    // 常量编号向量先编码三十二位元素数量，再逐个写入编号。
    if constexpr (std::is_same<T, std::vector<uint32_t> const>()) {
      encode((uint32_t)t.size(), this->get_payload_segment(), features);
      // 保留发送方给出的偏好顺序。
      for (const auto &elem : t) {
        encode(elem, this->get_payload_segment(), features);
      }
    } else {
      // 其余字段交给对应类型的编码函数。
      encode(t, this->get_payload_segment(), features);
    }
  }

  // 在共享读游标上恢复一个字段，消费的字节决定下一字段起点。
  template <typename T>
  inline void _decode_payload_each(T &t, bufferlist::const_iterator &ti) const {
    // 编号向量先读取元素个数，不能把它当作字节长度。
    if constexpr (std::is_same<T, std::vector<uint32_t>>()) {
      uint32_t size;
      decode(size, ti);
      // 按声明个数分配槽位，按原顺序逐个解码。
      t.resize(size);
      for (uint32_t i = 0; i < size; ++i) {
        decode(t[i], ti);
      }
    } else {
      // 普通字段由其类型对应的解码器推进游标。
      decode(t, ti);
    }
  }

  // 按元组下标展开解码，所有字段共享同一个游标。
  template <std::size_t... Is>
  inline void _decode_payload(bufferlist::const_iterator &ti,
                              std::index_sequence<Is...>) const {
    (_decode_payload_each((Args &)std::get<Is>(_values), ti), ...);
  }

  // 具名访问器通过编译期下标引用解码结果，引用依赖帧对象存活。
  template <std::size_t N>
  inline decltype(auto) get_val() {
    return std::get<N>(_values);
  }

  // 派生控制帧从单个默认对齐的空段开始。
  ControlFrame()
    : Frame<C, segment_t::DEFAULT_ALIGNMENT /* single segment */>() {
  }

  // 将构造参数依次写入载荷，发送路径无需先填解码元组。
  void _encode(const Args &... args) {
    (_encode_payload_each(args), ...);
  }

  // 从载荷起点开始，生成与字段列表等长的下标序列。
  void _decode(const ceph::bufferlist &bl) {
    auto ti = bl.cbegin();
    _decode_payload(ti, std::index_sequence_for<Args...>());
  }

public:
  // 创建具体控制帧并编码载荷，外层前导由发送时的装配器生成。
  static C Encode(const Args &... args) {
    C c;
    c._encode(args...);
    return c;
  }

  // 从已拆出的载荷构造具体帧，返回后通过字段访问器读取结果。
  static C Decode(const ceph::bufferlist &payload) {
    C c;
    c._decode(payload);
    return c;
  }
};

// 双方先交换实体类型和各自观察到的对端地址。
struct HelloFrame : public ControlFrame<HelloFrame,
                                        uint8_t,          // entity type
                                        entity_addr_t> {  // peer address
  static const Tag tag = Tag::HELLO;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 接收方按发送者类型选择连接策略。
  inline uint8_t &entity_type() { return get_val<0>(); }
  // 这里是发送者看到的接收方地址，可用于学习本端地址。
  inline entity_addr_t &peer_addr() { return get_val<1>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 首轮认证同时提出认证方法、连接模式偏好及方法专用载荷。
struct AuthRequestFrame : public ControlFrame<AuthRequestFrame,
                                              uint32_t, // auth method
                                              std::vector<uint32_t>, // preferred modes
                                              bufferlist> { // auth payload
  static const Tag tag = Tag::AUTH_REQUEST;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 方法编号决定由哪种认证机制解释载荷。
  inline uint32_t &method() { return get_val<0>(); }
  // 对端从候选连接保护模式中选择可用项。
  inline std::vector<uint32_t> &preferred_modes() { return get_val<1>(); }
  // 将首轮请求字节交给具体认证实现。
  inline bufferlist &auth_payload() { return get_val<2>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 认证方法遭拒时携带原因和可选范围，供发起方判断能否重试。
struct AuthBadMethodFrame : public ControlFrame<AuthBadMethodFrame,
                                                uint32_t, // method
                                                int32_t,  // result
                                                std::vector<uint32_t>,   // allowed methods
                                                std::vector<uint32_t>> { // allowed modes
  static const Tag tag = Tag::AUTH_BAD_METHOD;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 指明本次遭拒的认证方法。
  inline uint32_t &method() { return get_val<0>(); }
  // 有符号结果保留认证失败码。
  inline int32_t &result() { return get_val<1>(); }
  // 可替换的方法编号用于重新选择认证机制。
  inline std::vector<uint32_t> &allowed_methods() { return get_val<2>(); }
  // 可用连接模式与认证方法分列，重试时需要一并考虑。
  inline std::vector<uint32_t> &allowed_modes() { return get_val<3>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 接入方需要更多认证数据时返回本轮交互结果。
struct AuthReplyMoreFrame : public ControlFrame<AuthReplyMoreFrame,
                                                bufferlist> { // auth payload
  static const Tag tag = Tag::AUTH_REPLY_MORE;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 发起方把这段返回数据交给认证实现生成下一轮请求。
  inline bufferlist &auth_payload() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 发起方沿用已选方法继续认证，无需重复首轮候选列表。
struct AuthRequestMoreFrame : public ControlFrame<AuthRequestMoreFrame,
                                                  bufferlist> { // auth payload
  static const Tag tag = Tag::AUTH_REQUEST_MORE;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 载荷承接上一轮回复，由接入方继续验证。
  inline bufferlist &auth_payload() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 通知认证阶段完成，后续还需核对签名并建立会话。
struct AuthDoneFrame : public ControlFrame<AuthDoneFrame,
                                           uint64_t, // global id
                                           uint32_t, // connection mode
                                           bufferlist> { // auth method payload
  static const Tag tag = Tag::AUTH_DONE;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 认证实现接收对端返回的全局身份编号。
  inline uint64_t &global_id() { return get_val<0>(); }
  // 最终模式决定是否为连接创建安全收发处理器。
  inline uint32_t &con_mode() { return get_val<1>(); }
  // 方法专用尾部数据用于完成本地认证处理。
  inline bufferlist &auth_payload() { return get_val<2>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 双方交换对握手数据计算的摘要，核对认证前的收发记录。
struct AuthSignatureFrame
    : public ControlFrame<AuthSignatureFrame,
                          sha256_digest_t> {
  static const Tag tag = Tag::AUTH_SIGNATURE;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 接收方用自己发出的握手记录核对此值。
  inline sha256_digest_t &signature() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 发起端声明身份、目标和能力，供接入端识别新会话。
struct ClientIdentFrame
    : public ControlFrame<ClientIdentFrame,
                          entity_addrvec_t,  // my addresses
                          entity_addr_t,  // target address
                          int64_t,  // global_id
                          uint64_t,  // global seq
                          uint64_t,  // supported features
                          uint64_t,  // required features
                          uint64_t,  // flags
                          uint64_t> {  // client cookie
  static const Tag tag = Tag::CLIENT_IDENT;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 接入端检查地址向量和首地址后保存对端地址。
  inline entity_addrvec_t &addrs() { return get_val<0>(); }
  // 指明发起方想连接的地址，接入方核对它是否属于本端。
  inline entity_addr_t &target_addr() { return get_val<1>(); }
  // 与先前交换的实体类型组合为对端名称。
  inline int64_t &gid() { return get_val<2>(); }
  // 记录发起端的全局连接序号，用于区分新旧连接。
  inline uint64_t &global_seq() { return get_val<3>(); }
  // 接入端检查必需位并求出双方共同支持的特性。
  inline uint64_t &supported_features() { return get_val<4>(); }
  // 声明发起方要求对端具备的能力位。
  inline uint64_t &required_features() { return get_val<5>(); }
  // 携带发起方给出的连接策略标志。
  inline uint64_t &flags() { return get_val<6>(); }
  // 发起端生成的会话标识，续接时与服务端标识一起提交。
  inline uint64_t &cookie() { return get_val<7>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 接入方返回自己的身份、能力和会话标识，供发起方完成连接协商。
struct ServerIdentFrame
    : public ControlFrame<ServerIdentFrame,
                          entity_addrvec_t,  // my addresses
                          int64_t,  // global_id
                          uint64_t,  // global seq
                          uint64_t,  // supported features
                          uint64_t,  // required features
                          uint64_t,  // flags
                          uint64_t> {  // server cookie
  static const Tag tag = Tag::SERVER_IDENT;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 发起方检查原连接目标是否包含在返回地址中。
  inline entity_addrvec_t &addrs() { return get_val<0>(); }
  // 与对端类型一起确定服务端实体名称。
  inline int64_t &gid() { return get_val<1>(); }
  // 保存对端全局序号，以便后续比较连接新旧。
  inline uint64_t &global_seq() { return get_val<2>(); }
  // 与本地支持集合取交集后成为连接可用特性。
  inline uint64_t &supported_features() { return get_val<3>(); }
  // 单独声明服务端所要求的能力集合。
  inline uint64_t &required_features() { return get_val<4>(); }
  // 发起方从此字段提取有损连接策略。
  inline uint64_t &flags() { return get_val<5>(); }
  // 保存服务端会话标识，断线续接时原样带回。
  inline uint64_t &cookie() { return get_val<6>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 续接请求同时标识旧会话、当前连接尝试和已收消息进度。
struct ReconnectFrame
    : public ControlFrame<ReconnectFrame,
                          entity_addrvec_t,  // my addresses
                          uint64_t,  // client cookie
                          uint64_t,  // server cookie
                          uint64_t,  // global sequence
                          uint64_t,  // connect sequence
                          uint64_t> { // message sequence
  static const Tag tag = Tag::SESSION_RECONNECT;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 接入方据此定位发起端已有的连接记录。
  inline entity_addrvec_t &addrs() { return get_val<0>(); }
  // 核对发起方是否还持有原会话的客户端标识。
  inline uint64_t &client_cookie() { return get_val<1>(); }
  // 核对发起方记录的服务端会话是否仍与本端一致。
  inline uint64_t &server_cookie() { return get_val<2>(); }
  // 全局序号过旧时，对端可以要求更新全局序号再试。
  inline uint64_t &global_seq() { return get_val<3>(); }
  // 在同一会话中区分重连尝试，同序号时还需处理连接竞争。
  inline uint64_t &connect_seq() { return get_val<4>(); }
  // 发起端已经收到的消息序号，用于裁掉对端重排队列中的已收部分。
  inline uint64_t &msg_seq() { return get_val<5>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 请求放弃当前续接尝试并重新交换客户端身份。
struct ResetFrame : public ControlFrame<ResetFrame,
                                        bool> {  // full reset
  static const Tag tag = Tag::SESSION_RESET;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 真值触发完整会话重置，假值只清服务端标识、连接序号和接收序号。
  inline bool &full() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 当前重连序号过旧时，接入端返回已知序号。
struct RetryFrame : public ControlFrame<RetryFrame,
                                        uint64_t> {  // connection seq
  static const Tag tag = Tag::SESSION_RETRY;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 发起端在返回值上加一后重新发起续接。
  inline uint64_t &connect_seq() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 要求更新全局序号，区别于仅更新会话内的连接序号。
struct RetryGlobalFrame : public ControlFrame<RetryGlobalFrame,
                                              uint64_t> { // global seq
  static const Tag tag = Tag::SESSION_RETRY_GLOBAL;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 发起端将该值交给消息器分配更新的全局序号。
  inline uint64_t &global_seq() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 连接竞争时用空载荷通知对端进入等待状态，协议层按最大退避时间重试。
struct WaitFrame : public ControlFrame<WaitFrame> {
  static const Tag tag = Tag::WAIT;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

protected:
  using ControlFrame::ControlFrame;
};

// 对端同意续接并报告自身的消息接收进度。
struct ReconnectOkFrame : public ControlFrame<ReconnectOkFrame,
                                              uint64_t> { // message seq
  static const Tag tag = Tag::SESSION_RECONNECT_OK;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 发起端据此移除已被收到的重排消息，避免无谓重发。
  inline uint64_t &msg_seq() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 身份交换发现缺少必需能力时返回缺失项。
struct IdentMissingFeaturesFrame 
    : public ControlFrame<IdentMissingFeaturesFrame,
                          uint64_t> { // missing features mask
  static const Tag tag = Tag::IDENT_MISSING_FEATURES;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 位掩码标明本次协商未能满足的特性。
  inline uint64_t &features() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 保活请求携带发起时刻，接收方可直接回显。
struct KeepAliveFrame : public ControlFrame<KeepAliveFrame,
                                            utime_t> {  // timestamp
  static const Tag tag = Tag::KEEPALIVE2;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 无参发送时取当前时钟作为本次探测时间戳。
  static KeepAliveFrame Encode() {
    return KeepAliveFrame::Encode(ceph_clock_now());
  }

  // 应答方读取这个值构造保活回复。
  inline utime_t &timestamp() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 回显原探测时间，发起方据此更新最近一次保活确认。
struct KeepAliveFrameAck : public ControlFrame<KeepAliveFrameAck,
                                               utime_t> { // ack timestamp
  static const Tag tag = Tag::KEEPALIVE2_ACK;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 时间戳来自请求，不代表应答方的本地时钟。
  inline utime_t &timestamp() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 独立确认帧报告累计接收进度，消息头也能捎带同类确认。
struct AckFrame : public ControlFrame<AckFrame,
                                      uint64_t> { // message sequence
  static const Tag tag = Tag::ACK;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 非有损连接按此序号分批清理已发送记录，不能据此判定业务处理结果。
  inline uint64_t &seq() { return get_val<0>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 接收阶段只存放前导声明的实际段，容量受协议上限约束。
using segment_bls_t =
    boost::container::static_vector<bufferlist, MAX_NUM_SEGMENTS>;

// 消息帧按头、前部、中间和数据四个槽组织，只有数据槽采用页对齐。
// This class is used for encoding/decoding header of the message frame.
// Body is processed almost independently with the sole junction point
// being the `extra_payload_len` passed to get_buffer().
struct MessageFrame : public Frame<MessageFrame,
                                   /* four segments */
                                   segment_t::DEFAULT_ALIGNMENT,
                                   segment_t::DEFAULT_ALIGNMENT,
                                   segment_t::DEFAULT_ALIGNMENT,
                                   segment_t::PAGE_SIZE_ALIGNMENT> {
  // 此标签让协议层按消息路径限流并解码。
  static const Tag tag = Tag::MESSAGE;

  // 将已编码的消息头和正文分段装入发送帧。
  static MessageFrame Encode(const ceph_msg_header2 &msg_header,
                             const ceph::bufferlist &front,
                             const ceph::bufferlist &middle,
                             const ceph::bufferlist &data) {
    MessageFrame f;
    // 按固定结构复制消息头，保留消息序号及反向累计确认序号。
    f.segments[SegmentIndex::Msg::HEADER].append(
        reinterpret_cast<const char*>(&msg_header), sizeof(msg_header));

    // 正文三条缓冲链分别赋给固定槽位，不把中间空段挤掉。
    f.segments[SegmentIndex::Msg::FRONT] = front;
    f.segments[SegmentIndex::Msg::MIDDLE] = middle;
    f.segments[SegmentIndex::Msg::DATA] = data;

    return f;
  }

  // 接管已拆帧的段链，留空未传输的尾部槽位。
  static MessageFrame Decode(segment_bls_t& recv_segments) {
    MessageFrame f;
    // transfer segments' bufferlists. If a MessageFrame contains less
    // SegmentsNumV segments, the missing ones will be seen as zeroed.
    // 仅遍历实际收到的段，按原下标移动到消息容器。
    for (__u8 idx = 0; idx < std::size(recv_segments); idx++) {
      f.segments[idx] = std::move(recv_segments[idx]);
    }
    return f;
  }

  // 直接引用首段中的消息头，调用方须保证首段足以容纳该结构。
  inline const ceph_msg_header2 &header() {
    auto& hdrbl = segments[SegmentIndex::Msg::HEADER];
    // 取得连续缓冲后按线路结构解释，引用依附于首段存储。
    return reinterpret_cast<const ceph_msg_header2&>(*hdrbl.c_str());
  }

  // 将前部缓冲交给具体消息类型的解码路径。
  ceph::bufferlist &front() {
    return segments[SegmentIndex::Msg::FRONT];
  }

  // 返回中间段，省略时对应槽位仍是空链。
  ceph::bufferlist &middle() {
    return segments[SegmentIndex::Msg::MIDDLE];
  }

  // 返回独立的数据载荷，供消息对象接管。
  ceph::bufferlist &data() {
    return segments[SegmentIndex::Msg::DATA];
  }

  // 重建通用消息头时使用还原后的前部字节数。
  uint32_t front_len() const {
    return segments[SegmentIndex::Msg::FRONT].length();
  }

  // 以实际中间段长度填充消息头，空段为零。
  uint32_t middle_len() const {
    return segments[SegmentIndex::Msg::MIDDLE].length();
  }

  // 数据段长度按解压和去填充后的缓冲计算。
  uint32_t data_len() const {
    return segments[SegmentIndex::Msg::DATA].length();
  }

protected:
  using Frame::Frame;
};

// 发起端同时声明是否希望压缩及可接受的算法顺序。
struct CompressionRequestFrame : public ControlFrame<CompressionRequestFrame,
                                              bool, // is compress
                                              std::vector<uint32_t>> { // preferred methods
  static const Tag tag = Tag::COMPRESSION_REQUEST;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 接入端还需结合本地策略判断能否启用。
  inline bool &is_compress() { return get_val<0>(); }
  // 由接入端在这些候选编号中挑选共同支持的算法。
  inline std::vector<uint32_t> &preferred_methods() { return get_val<1>(); }

protected:
  using ControlFrame::ControlFrame;
};

// 接入端回传压缩协商结果，双方据此安装会话处理器。
struct CompressionDoneFrame : public ControlFrame<CompressionDoneFrame,
                                           bool, // is compress
                                           uint32_t> { // method
  static const Tag tag = Tag::COMPRESSION_DONE;
  using ControlFrame::Encode;
  using ControlFrame::Decode;

  // 发起方将此值与自己的意愿比较，不一致时关闭压缩。
  inline bool &is_compress() { return get_val<0>(); }
  // 返回所选算法编号，禁用时可为无算法。
  inline uint32_t &method() { return get_val<1>(); }

protected:
  using ControlFrame::ControlFrame;
};

} // namespace ceph::msgr::v2

#endif // _MSG_ASYNC_FRAMES_V2_
