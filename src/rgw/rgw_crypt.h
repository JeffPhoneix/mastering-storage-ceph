// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/**
 * Crypto filters for Put/Post/Get operations.
 */

#pragma once

#include <string_view>

#include <rgw/rgw_op.h>
#include <rgw/rgw_rest.h>
#include <rgw/rgw_rest_s3.h>
#include "rgw_putobj.h"
#include "common/async/yield_context.h"

// 复制时单独携带源对象身份，避免用目标对象的信息重建源密钥。
struct rgw_crypt_src_identity {
  // 保存源桶的 marker，参与对象密钥派生。
  std::string bucket_id;
  // 源桶名用于检查调用方提供的身份是否完整。
  std::string bucket;
  // 源对象名必须与写入时参与派生的名字一致。
  std::string object;

  // 三项都非空才优先采用显式身份，否则由请求状态补选。
  bool valid() const {
    return !bucket_id.empty() && !bucket.empty() && !object.empty();
  }
};

/**
 * \brief Interface for block encryption methods
 *
 * Encrypts and decrypts data.
 * Operations are performed in context of larger stream being divided into blocks.
 * Each block can be processed independently, but only as a whole.
 * Part block cannot be properly processed.
 * Each request must start on block-aligned offset.
 * Each request should have length that is multiply of block size.
 * Request with unaligned length is only acceptable for last part of stream.
 */
// 读写过滤器独占具体算法实例，按流内位置处理一批连续块。
class BlockCrypt {
public:
  // 创建基类时尚未装入具体算法所需的密钥。
  BlockCrypt(){};
  // 允许通过基类指针销毁实例，由派生类清理密钥。
  virtual ~BlockCrypt(){};

  /**
    * Determines size of encryption block.
    * This is usually multiply of key size.
    * It determines size of chunks that should be passed to \ref encrypt and \ref decrypt.
    */
  // 返回过滤器攒齐一次独立处理单元所需的明文字节数。
  virtual size_t get_block_size() = 0;

  /**
   * Returns size of encrypted block (ciphertext + metadata like auth tags).
   * For most ciphers this equals get_block_size(), but for AEAD modes like GCM
   * it includes the authentication tag.
   */
  // 等长模式沿用明文块长，带标签的模式须另报存储步长。
  virtual size_t get_encrypted_block_size() {
    return get_block_size();
  }

  /**
   * Encrypts data.
   * Argument \ref stream_offset shows where in generalized stream chunk is located.
   * Input for encryption is \ref input buffer, with relevant data in range <in_ofs, in_ofs+size).
   * \ref input and \output may not be the same buffer.
   *
   * \params
   * input - source buffer of data
   * in_ofs - offset of chunk inside input
   * size - size of chunk, must be chunk-aligned unless last part is processed
   * output - destination buffer to encrypt to
   * stream_offset - location of <in_ofs,in_ofs+size) chunk in data stream, must be chunk-aligned
   * \return true iff successfully encrypted
   */
  // 从输入缓冲区截取明文，按流偏移加密，失败时调用者不得转发输出。
  virtual bool encrypt(bufferlist& input,
                       off_t in_ofs,
                       size_t size,
                       bufferlist& output,
                       off_t stream_offset,
                       optional_yield y) = 0;

  /**
   * Decrypts data.
   * Argument \ref stream_offset shows where in generalized stream chunk is located.
   * Input for decryption is \ref input buffer, with relevant data in range <in_ofs, in_ofs+size).
   * \ref input and \output may not be the same buffer.
   *
   * \params
   * input - source buffer of data
   * in_ofs - offset of chunk inside input
   * size - size of chunk, must be chunk-aligned unless last part is processed
   * output - destination buffer to encrypt to
   * stream_offset - location of <in_ofs,in_ofs+size) chunk in data stream, must be chunk-aligned
   * \return true iff successfully encrypted
   */
  // 输入长度按密文计，流位置按分段内明文字节计，失败由读过滤器上报。
  virtual bool decrypt(bufferlist& input,
                       off_t in_ofs,
                       size_t size,
                       bufferlist& output,
                       off_t stream_offset,
                       optional_yield y) = 0;

  /**
   * Set the part number for multipart object decryption.
   * AEAD modes use this for per-part IV derivation, and for GCM also fold the
   * optional per-UploadPart salt into part-key derivation.
   * Default is no-op; CBC derives IVs from block offsets instead.
   */
  // 切换分段时传入实际的 S3 编号和可选盐，等长 CBC 沿用原密钥。
  virtual void set_part_number(uint32_t part_number,
                               std::string_view part_salt = {}) {}
};

// 密钥长度以字节计，供校验解码后的请求和后端结果。
static const size_t AES_256_KEYSIZE = 256 / 8;
// 加速器和软件实现须使用同样长度的初始向量。
static const size_t AES_256_GCM_IV_SIZE = 96 / 8;  // 12 bytes, GCM standard
// 对象盐随加密属性保存，读取时按固定字节数校验。
static const size_t AES_256_GCM_SALT_SIZE = 32;  // 256-bit random salt for HMAC-based key derivation
// 每次上传分段另取随机盐，重传同一编号也要重新生成。
static constexpr size_t AES_256_GCM_PART_SALT_SIZE = 16;  // per-UploadPart entropy folded into part-key derivation

/**
 * AEAD chunk size constants used for size calculations across RGW.
 * All supported AEAD ciphers use 128-bit (16-byte) authentication tags.
 */
// 每个完整明文块独立计算认证标签。
static constexpr size_t AEAD_CHUNK_SIZE = 4096;
// 非空尾块也要占用完整的标签长度。
static constexpr size_t AEAD_TAG_SIZE = 16;
// 在存储流中跨过整块时需同时跨过标签。
static constexpr size_t AEAD_ENCRYPTED_CHUNK_SIZE = AEAD_CHUNK_SIZE + AEAD_TAG_SIZE;  // 4112

/**
 * Check if encryption mode is AEAD.
 * AEAD modes have ciphertext expansion from auth tags and need special
 * handling for size calculations and multipart part numbers.
 *
 * All AEAD modes currently end in "-GCM". When adding non-GCM AEAD modes
 * (e.g., ChaCha20-Poly1305), update this function to match them.
 */
// 按后缀判断是否需要换算长度，具体模式还要由解密入口匹配。
inline bool is_aead_mode(const std::string& mode) {
  return mode.size() >= 4 && mode.compare(mode.size() - 4, 4, "-GCM") == 0;
}

/**
 * Check if encryption mode string indicates CBC mode.
 * CBC modes: SSE-C-AES256, SSE-KMS, RGW-AUTO, AES256
 */
// 只认已知的四种等长模式，未知名字不能直接按 CBC 解释。
inline bool is_cbc_mode(const std::string& mode) {
  return mode == "SSE-C-AES256" || mode == "SSE-KMS" ||
         mode == "RGW-AUTO" || mode == "AES256";
}

/**
 * Convert encrypted size to plaintext size for AEAD modes.
 * Each AEAD_CHUNK_SIZE-byte plaintext chunk becomes AEAD_ENCRYPTED_CHUNK_SIZE bytes
 * (plaintext + AEAD_TAG_SIZE-byte auth tag).
 * Pass dpp to enable warning logging for malformed data.
 */
// 计算单条加密流去标签后的长度，分段对象应分别换算再求和。
inline uint64_t aead_encrypted_to_plaintext_size(uint64_t encrypted_size,
                                                  const DoutPrefixProvider* dpp = nullptr) {
  // 先分离完整密文块和最后不足一块的字节。
  uint64_t full_chunks = encrypted_size / AEAD_ENCRYPTED_CHUNK_SIZE;
  uint64_t remainder = encrypted_size % AEAD_ENCRYPTED_CHUNK_SIZE;

  // 余量容不下标签及至少一个数据字节时只计完整块。
  if (remainder > 0 && remainder <= AEAD_TAG_SIZE) {
    // Malformed: partial chunk has no ciphertext, only tag bytes
    // 调用者可省略日志上下文，长度结果保持一致。
    if (dpp) {
      ldpp_dout(dpp, 1) << "WARNING: aead_encrypted_to_plaintext_size: "
          << "partial chunk size " << remainder
          << " is <= tag size " << AEAD_TAG_SIZE
          << " - data may be corrupted" << dendl;
    }
    return full_chunks * AEAD_CHUNK_SIZE;
  }

  // 非空合法尾块只扣一次标签，整块结尾没有额外开销。
  uint64_t partial = (remainder > AEAD_TAG_SIZE) ? (remainder - AEAD_TAG_SIZE) : 0;
  return full_chunks * AEAD_CHUNK_SIZE + partial;
}

/**
 * Convert plaintext size to encrypted size for AEAD modes.
 * Each AEAD_CHUNK_SIZE-byte plaintext chunk becomes AEAD_ENCRYPTED_CHUNK_SIZE bytes.
 */
// 由一段明文的字节数推算存储空间。
inline uint64_t aead_plaintext_to_encrypted_size(uint64_t plaintext_size) {
  // 空流不写标签。
  if (plaintext_size == 0) return 0;
  // 向上取整使不足一块的尾部也计入标签数。
  uint64_t num_chunks = (plaintext_size + AEAD_CHUNK_SIZE - 1) / AEAD_CHUNK_SIZE;
  return plaintext_size + (num_chunks * AEAD_TAG_SIZE);
}

/**
 * Convert plaintext offset to encrypted offset for AEAD modes.
 * Accounts for AEAD_TAG_SIZE-byte auth tag per chunk.
 */
// 定位某个明文字节时只跳过它之前完整块的标签。
inline uint64_t aead_plaintext_to_encrypted_offset(uint64_t plaintext_ofs) {
  uint64_t chunk_idx = plaintext_ofs / AEAD_CHUNK_SIZE;
  // 同一块内的数据字节相对位置保持不变。
  uint64_t offset_in_chunk = plaintext_ofs % AEAD_CHUNK_SIZE;
  return chunk_idx * AEAD_ENCRYPTED_CHUNK_SIZE + offset_in_chunk;
}

/*
 * Generic cipher geometry helpers (parameterized by block sizes).
 * CBC: block_size == enc_block_size (identity).
 * AEAD: enc_block_size > block_size (expansion).
 */

// 根据算法报告的两种块长将逻辑位置映射到存储位置。
inline off_t crypt_logical_to_enc_offset(off_t logical_ofs,
                                          size_t block_size,
                                          size_t enc_block_size) {
  // 等长格式直接沿用原偏移。
  if (block_size == enc_block_size) return logical_ofs;
  uint64_t chunk_idx = logical_ofs / block_size;
  uint64_t offset_in_chunk = logical_ofs % block_size;
  // 完整块按密文步长前进，块内只累加数据偏移。
  return chunk_idx * enc_block_size + offset_in_chunk;
}

// 将扩长格式的读取终点延伸到该密文块的最后一个字节。
inline off_t crypt_align_enc_block_end(off_t enc_ofs,
                                        size_t block_size,
                                        size_t enc_block_size) {
  // 等长模式由范围投影的其他步骤负责对齐。
  if (block_size == enc_block_size) return enc_ofs;
  // 结果是包含在读取范围内的末字节，实际尾块还需按对象边界裁剪。
  return (enc_ofs / enc_block_size) * enc_block_size + (enc_block_size - 1);
}

// 用当前算法的块长差推算分段内已消耗的明文字节数。
inline size_t crypt_enc_to_plaintext_size(size_t encrypted_size,
                                           size_t block_size,
                                           size_t enc_block_size) {
  // CBC 可直接用累计的密文字节数推进明文游标。
  if (block_size == enc_block_size) return encrypted_size;
  uint64_t full_chunks = encrypted_size / enc_block_size;
  uint64_t remainder = encrypted_size % enc_block_size;
  // 两种步长之差是每个非空块的附加开销。
  uint64_t tag_size = enc_block_size - block_size;
  // 尾部不足以同时容纳标签和数据时不贡献明文。
  uint64_t partial = (remainder > tag_size) ? (remainder - tag_size) : 0;
  return full_chunks * block_size + partial;
}

// 用主密钥加密选择子以恢复数据密钥，输入需满足无填充整块要求。
bool AES_256_ECB_encrypt(const DoutPrefixProvider* dpp,
                         CephContext* cct,
                         const uint8_t* key,
                         size_t key_size,
                         const uint8_t* data_in,
                         uint8_t* data_out,
                         size_t data_size);

/**
 * Create an AES-256-GCM BlockCrypt instance.
 *
 * For encryption: Pass salt=nullptr to generate a random 32-byte salt.
 *                 After creation, call AES_256_GCM_get_salt() to retrieve it for storage.
 *
 * For decryption: Pass the stored salt from RGW_ATTR_CRYPT_SALT.
 */
// 创建基础实例并设置盐和分段号，对象身份的派生由调用方另做。
std::unique_ptr<BlockCrypt> AES_256_GCM_create(const DoutPrefixProvider* dpp,
                                                CephContext* cct,
                                                const uint8_t* key,
                                                size_t key_len,
                                                const uint8_t* salt = nullptr,
                                                size_t salt_len = 0,
                                                uint32_t part_number = 0);

/**
 * Retrieve the salt from a BlockCrypt instance for storage in RGW_ATTR_CRYPT_SALT.
 * Returns empty string if the BlockCrypt is not an AES_256_GCM instance.
 */
// 按二进制取出已初始化的对象盐，无法取得时返回空串。
std::string AES_256_GCM_get_salt(BlockCrypt* block_crypt);

// 读取过滤器把请求范围换成存储范围，解密后只向下游交付所需片段。
class RGWGetObj_BlockDecrypt : public RGWGetObj_Filter {
  friend class TestableBlockDecrypt;  // For unit testing private members
  // 借用调用方的日志前缀以关联本次读取。
  const DoutPrefixProvider *dpp;
  // 保留网关上下文指针，生命周期由调用方管理。
  CephContext* cct;
  // 接管本次读取的算法实例，跨分段时切换其密钥。
  std::unique_ptr<BlockCrypt> crypt; /**< already configured stateless BlockCrypt
                                          for operations when enough data is accumulated */
  // 首块解密后要丢弃的前缀字节数，首次交付后归零。
  off_t enc_begin_skip; /**< amount of data to skip from beginning of received data */
  // 记录缓存起点在解密后数据流中的位置，可能仍处于压缩格式。
  off_t ofs; /**< plaintext stream offset of data we expect to show up next through \ref handle_data */
  // 用含标签的累计字节数定位分段边界。
  off_t enc_ofs; /**< encrypted stream offset, for comparing against parts_len which contains encrypted sizes */
  // 保存解密后应交付的最后一个字节位置，包含该字节。
  off_t end; /**< stream offset of last byte that is requested */
  // 已知时限制底层读取上界，零表示未提供总长度。
  off_t encrypted_total_size; /**< total encrypted object size (for clamping ranges in fixup_range) */
  // 有解压过滤器时先把客户端范围换成压缩流范围。
  bool has_compression{false}; /**< true if a decompression filter is present downstream */
  // 暂存尚未凑齐整块或尚未处理的跨段密文。
  bufferlist cache; /**< stores extra data that could not (yet) be processed by BlockCrypt */
  // 以明文块长对齐请求起点。
  size_t block_size; /**< snapshot of \ref BlockCrypt.get_block_size() (plaintext block size) */
  // 以密文块长决定缓存可立即解密的字节数。
  size_t encrypted_block_size; /**< snapshot of \ref BlockCrypt.get_encrypted_block_size() (includes auth tag for GCM) */
  // 把本次请求的可选协程上下文传给加速器。
  optional_yield y;
  // 按对象拼接顺序存各段密文字节数，来源可为属性或清单。
  std::vector<uint64_t> parts_len; /**< size of parts of multipart object, parsed from manifest */
  // 按相同下标记录真实分段号与盐，编号可以不连续。
  std::vector<std::pair<uint32_t, std::string>> part_keys; /**< per part: (S3 part number, GCM salt) */
  // 缓存当前算法所用编号，零表示未切到编号分段。
  uint32_t current_part_num = 0; /**< current part number (1-based, 0 means single-part object) */

  // 从缓存头解密指定密文字节，使用分段内的明文偏移。
  int process(bufferlist& cipher, size_t part_ofs, size_t size);

  /**
   * Process cached data across part boundaries.
   * Updates current_part_num and calls crypt->set_part_number() as needed.
   * Returns 0 on success, negative error code on failure.
   * On success, plain_part_ofs_out contains the plaintext offset for remaining data.
   */
  // 消费缓存中已到达的段尾，回填剩余数据在当前段内的明文位置。
  int process_part_boundaries(size_t& plain_part_ofs_out);

  // 一次只换算一段密文，跨段时由调用方逐段扣除标签。
  size_t encrypted_to_plaintext_size(size_t encrypted_size) const {
    return crypt_enc_to_plaintext_size(encrypted_size, block_size, encrypted_block_size);
  }

public:
  // 接管算法与分段表，后续过滤器仍由外层读取链管理。
  RGWGetObj_BlockDecrypt(const DoutPrefixProvider *dpp,
                         CephContext* cct,
                         RGWGetObj_Filter* next,
                         std::unique_ptr<BlockCrypt> crypt,
                         std::vector<uint64_t> parts_len,
                         std::vector<std::pair<uint32_t, std::string>> part_keys,
                         off_t encrypted_total_size,
                         bool has_compression,
                         optional_yield y);
  // Backward-compatible constructor for CBC mode (no size expansion)
  // 兼容等长读取，省略分段密钥表、密文总长和压缩标记。
  RGWGetObj_BlockDecrypt(const DoutPrefixProvider *dpp,
                         CephContext* cct,
                         RGWGetObj_Filter* next,
                         std::unique_ptr<BlockCrypt> crypt,
                         std::vector<uint64_t> parts_len,
                         optional_yield y)
    : RGWGetObj_BlockDecrypt(dpp, cct, next, std::move(crypt),
                             std::move(parts_len), {}, 0, false, y) {}
  // 销毁时释放缓存和算法，尾块须由调用方显式刷新。
  virtual ~RGWGetObj_BlockDecrypt();

  // 原地改写闭区间，调用者按返回的密文范围读取。
  virtual int fixup_range(off_t& bl_ofs,
                          off_t& bl_end) override;
  // 只接收本次回调指定的切片，未满块的数据可留待下一次。
  virtual int handle_data(bufferlist& bl,
                          off_t bl_ofs,
                          off_t bl_len) override;
  // 读完后处理短尾块，成功才通知下游结束。
  virtual int flush() override;

  // 按清单的条带顺序追加每段的存储长度，解码失败返回输入输出错误。
  static int read_manifest_parts(const DoutPrefixProvider *dpp,
                                 const bufferlist& manifest_bl,
                                 std::vector<uint64_t>& parts_len);

  /**
   * Returns true if this cipher expands the data size (e.g., AEAD adds auth tags).
   * Used to determine if obj_size needs adjustment for Content-Length.
   */
  // 两种步长不同时响应长度不能直接采用磁盘长度。
  bool has_size_expansion() const {
    return block_size != encrypted_block_size;
  }

  /**
   * Calculate the plaintext size from encrypted size.
   * For AEAD: removes the 16-byte auth tag overhead per chunk.
   * Public wrapper for use by callers that need to adjust Content-Length.
   */
  // 按单条连续流去掉加密开销，不查分段表，也不还原压缩前的大小。
  uint64_t get_plaintext_size(uint64_t encrypted_size) const {
    return encrypted_to_plaintext_size(encrypted_size);
  }
}; /* RGWGetObj_BlockDecrypt */


// 写过滤器把任意切片拼成明文块，再将密文送给后续写入器。
class RGWPutObj_BlockEncrypt : public rgw::putobj::Pipe
{
  // 借用请求前缀标识本次写入。
  const DoutPrefixProvider *dpp;
  // 保存由外部管理的网关运行上下文。
  CephContext* cct;
  // 独占已经按本次上传参数配置的算法实例。
  std::unique_ptr<BlockCrypt> crypt; /**< already configured stateless BlockCrypt
                                          for operations when enough data is accumulated */
  // 留下不足一块的明文，等待后续输入或结束信号。
  bufferlist cache; /**< stores extra data that could not (yet) be processed by BlockCrypt */
  // 构造时固定攒块大小，按字节对齐输入。
  const size_t block_size; /**< snapshot of \ref BlockCrypt.get_block_size() (plaintext block size) */
  // 传给下游的密文字节偏移，从零起按每次调用返回后缓冲区的剩余长度累加。
  uint64_t encrypted_offset = 0; /**< tracks write position in encrypted stream (differs from plaintext for GCM) */
  // 向可能让出协程的加密实现传递调用上下文。
  optional_yield y;
public:
  // 接管算法，借用下一层数据处理器。
  RGWPutObj_BlockEncrypt(const DoutPrefixProvider *dpp,
                         CephContext* cct,
                         rgw::sal::DataProcessor *next,
                         std::unique_ptr<BlockCrypt> crypt,
                         optional_yield y);

  // 空输入先刷新尾块再通知下游结束，返回零不代表对象已提交。
  int process(bufferlist&& data, uint64_t logical_offset) override;
}; /* RGWPutObj_BlockEncrypt */

/*
 * Build a decrypt crypt from stored attrs (LC: no req_state).
 * bucket_id/object_name are used only for AEAD key derivation.
 * Returns -ENOTSUP for SSE-C; 0 + nullptr for unencrypted.
 */
// 生命周期任务从属性恢复算法，输出指针必须有效，客户密钥模式无法离线恢复。
int rgw_prepare_decrypt_object(const DoutPrefixProvider* dpp,
                               CephContext* cct,
                               const rgw::sal::Attrs& attrs,
                               const std::string& bucket_id,
                               const std::string& object_name,
                               optional_yield y,
                               std::unique_ptr<BlockCrypt>* block_crypt);

/*
 * Build an encrypt crypt for LC in-place re-encryption. For AEAD,
 * regenerates dest_attrs[CRYPT_SALT] so the re-derived per-object
 * key differs from the source key (avoids GCM nonce reuse).
 */
// 为目标重建写入算法，派生失败时恢复目标属性中原有的盐状态。
int rgw_prepare_reencrypt_object(const DoutPrefixProvider* dpp,
                                 CephContext* cct,
                                 rgw::sal::Attrs& dest_attrs,
                                 const std::string& bucket_id,
                                 const std::string& object_name,
                                 optional_yield y,
                                 std::unique_ptr<BlockCrypt>* block_crypt);


// 根据桶加密配置检查能否使用客户密钥，禁止时返回访问拒绝。
int rgw_s3_check_sse_c_blocked(req_state* s);

// 初始化分段上传可省略算法输出，普通 PUT 还须检查返回的实例才能安装过滤器。
int rgw_s3_prepare_encrypt(req_state* s, optional_yield y,
                           std::map<std::string, ceph::bufferlist>& attrs,
                           std::unique_ptr<BlockCrypt>* block_crypt,
                           std::map<std::string,
                                    std::string>& crypt_http_responses,
                           uint32_t part_number = 0);

// 按已有属性恢复算法，复制源使用单独的请求头与对象身份，UploadPart 则读取上传元数据。
// 两个输出均可省略，省略实例输出仍须通过相应模式的密钥检查。
int rgw_s3_prepare_decrypt(req_state* s, optional_yield y,
                           std::map<std::string, ceph::bufferlist>& attrs,
                           std::unique_ptr<BlockCrypt>* block_crypt,
                           std::map<std::string, std::string>* crypt_http_responses,
                           bool copy_source,
                           uint32_t part_number = 0,
                           const rgw_crypt_src_identity* src_identity = nullptr);

/**
 * Get the original (uncompressed, unencrypted) size from ORIGINAL_SIZE attr.
 * Use for: Content-Length, bucket index, quota.
 * Returns false if attr missing, not AEAD mode, or parse failure.
 */
// 读取压缩和加密前的原始长度，失败时调用者须另找长度来源。
bool rgw_get_aead_original_size(const DoutPrefixProvider* dpp,
                                const std::map<std::string, ceph::bufferlist>& attrs,
                                uint64_t* original_size);

/**
 * Get the decrypted (but possibly still compressed) size.
 * Uses CRYPT_PARTS if available, otherwise calculates from encrypted size.
 * Use for: Copy path where data stays in compressed domain.
 * WARNING: Never use when caller expects original (uncompressed) size AND
 *          compression may be present. This yields compressed-domain sizes.
 */
// 计算解密后尚未解压的字节数，优先使用各分段的独立边界。
bool rgw_get_aead_decrypted_size(const DoutPrefixProvider* dpp,
                                 const std::map<std::string, ceph::bufferlist>& attrs,
                                 uint64_t encrypted_size,
                                 uint64_t* decrypted_size);

// 将盐或摘要等原始字节写入属性，不附加字符串长度或终止符。
static inline void set_attr(std::map<std::string, bufferlist>& attrs,
                            const char* key,
                            std::string_view value)
{
  bufferlist bl;
  // 按显式长度复制以保留中间的零字节。
  bl.append(value.data(), value.size());
  // 用新缓冲区替换同名属性。
  attrs[key] = std::move(bl);
}

// 按原始字节读属性，返回值独立于属性表的生命周期。
static inline std::string get_str_attribute(const std::map<std::string, bufferlist>& attrs,
                                            const char *name)
{
  auto iter = attrs.find(name);
  // 缺项和已保存的空值都表现为空串。
  if (iter == attrs.end()) {
    return {};
  }
  return iter->second.to_str();
}

// 删桶时仅在已存标识匹配当前展开值且模板含 %bucket_id 字样时请求清理密钥。
int rgw_remove_sse_s3_bucket_key(req_state *s, optional_yield y);
