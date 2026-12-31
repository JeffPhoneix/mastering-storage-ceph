// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "compressor/Compressor.h"
#include "rgw_putobj.h"
#include "rgw_op.h"
#include "rgw_compression_types.h"
#include "rgw_crypt.h"

// 解码单个属性并检查块表，返回成功后才能使用解压标志。
int rgw_compression_info_from_attr(const bufferlist& attr,
                                   bool& need_decompress,
                                   RGWCompressionInfo& cs_info);
// 查找对象压缩属性，缺失时正常返回且关闭解压。
int rgw_compression_info_from_attrset(const std::map<std::string, bufferlist>& attrs,
                                      bool& need_decompress,
                                      RGWCompressionInfo& cs_info);

// 将逻辑读范围扩展到整块压缩数据，再裁剪解压后的输出。
class RGWGetObj_Decompress : public RGWGetObj_Filter
{
  // 借用网关配置确定单次向下游发送的最大字节数。
  CephContext* cct;
  // 按对象记录的算法创建，加载失败会在处理数据时报告。
  CompressorRef compressor;
  // 借用压缩属性，其块表须在整个读取期间保持有效。
  RGWCompressionInfo* cs_info;
  // 为真时按请求区间定位块，否则选取全部块。
  bool partial_content;
  // 首迭代器随解压推进，末迭代器指向最后一个需要解压的块。
  std::vector<compression_block>::iterator first_block, last_block;
  // 分别记录尚需略过的原文前缀及尚需交付的原文字节数。
  off_t q_ofs, q_len;
  // 合并残块后输入起点在压缩流中的字节偏移。
  uint64_t cur_ofs;
  // 跨回调保留尚未收齐的压缩块前缀。
  bufferlist waiting;
public:
  // 绑定下游和压缩属性，接收数据前还需修正范围。
  RGWGetObj_Decompress(CephContext* cct_, 
                       RGWCompressionInfo* cs_info_, 
                       bool partial_content_,
                       RGWGetObj_Filter* next);
  // 释放插件引用和残块，压缩属性仍由调用方持有。
  virtual ~RGWGetObj_Decompress() override {}

  // 消费缓冲区中指定的字节范围，允许单个压缩块跨多次回调。
  int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override;
  // 原地改写首尾字节位置，末端按包含该字节计算。
  int fixup_range(off_t& ofs, off_t& end) override;

};

// 写入过滤器在数据流经过时构造原始偏移到压缩偏移的映射。
class RGWPutObj_Compress : public rgw::putobj::Pipe
{
  // 借用请求上下文记录插件失败信息。
  CephContext* cct;
  // 初始为假，首个非空块的压缩结果决定是否继续压缩。
  bool compressed{false};
  // 持有调用方按目标策略选择的插件。
  CompressorRef compressor;
  // 保留插件传回的可选解码参数，随压缩属性保存。
  std::optional<int32_t> compressor_message;
  // 每个成功压缩的输入块对应一项，按写入顺序追加。
  std::vector<compression_block> blocks;
  // 传给下一层的字节位置，冲刷时指向已输出数据末尾之后。
  uint64_t compressed_ofs{0};
public:
  // 绑定插件和下游处理器，调用方负责下游的生命周期。
  RGWPutObj_Compress(CephContext* cct_, CompressorRef compressor,
                     rgw::sal::DataProcessor *next)
    : Pipe(next), cct(cct_), compressor(compressor) {}
  // 销毁过滤器不会替调用方发送空块冲刷信号。
  virtual ~RGWPutObj_Compress() override {};

  // 接收原始逻辑偏移，向下游传递变换后的位置及处理结果。
  int process(bufferlist&& data, uint64_t logical_offset) override;

  // 调用方用实际压缩结果决定是否写入压缩属性。
  bool is_compressed() { return compressed; }
  // 暴露可移出的块表，写完数据后交给属性编码器。
  std::vector<compression_block>& get_compression_blocks() { return blocks; }
  // 返回与块表配套的插件参数副本。
  std::optional<int32_t> get_compressor_message() { return compressor_message; }

}; /* RGWPutObj_Compress */

/*
 * Base class for data-processor factories that implement the
 * decrypt -> decompress -> recompress -> re-encrypt pipeline.
 */
// 复制和存储类别转换共用的工厂，按源格式与目标策略拼接读写过滤器。
class RGWRecompressDPF : public rgw::sal::DataProcessorFactory {
protected:
  // 提供压缩插件和过滤器所需的网关上下文。
  CephContext* cct;
  // 引用调用方的大小变量，解析源格式后可回写逻辑字节数。
  uint64_t& orig_size;

  /*
   * Source attrs are COPIED into the DPF. In the transition path the
   * same map is used for both source metadata and destination attrs
   * passed to copy_obj_data(). Storing by reference would destroy
   * source metadata when set_writer() strips crypt attrs.
   */
  // 独立保存源属性，修改目标属性时仍可读取源分段和算法信息。
  rgw::sal::Attrs src_attrs;

  // 把读侧回调的数据转给最终选定的写侧处理器。
  DataProcessorFilter cb;
  // 读侧入口默认直达转接器，安装过滤器后指向最外层。
  RGWGetObj_Filter* filter{&cb};

  // 持有解压器借用的块表，寿命覆盖所有数据回调。
  RGWCompressionInfo decompress_info;
  // 只有需要还原原文时才在读侧构造解压器。
  std::optional<RGWGetObj_Decompress> decomp;
  // 解密器位于解压器之前，接收源对象的密文字节。
  std::unique_ptr<RGWGetObj_BlockDecrypt> decrypt_filter;

  // 目标加密器接收重压缩后的数据并转给写入器。
  std::unique_ptr<RGWPutObj_BlockEncrypt> encrypt_filter;
  // 保留目标插件以便收尾时读取实际算法名。
  CompressorRef compressor_plugin;
  // 仅在目标需要新压缩且插件可用时构造。
  std::optional<RGWPutObj_Compress> compressor;

  // 由派生类根据源属性准备解密器，成功时仍可能没有解密步骤。
  virtual int get_decrypt_crypt(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                const rgw::sal::Attrs& src_attrs,
                                std::unique_ptr<BlockCrypt>* crypt) = 0;

  // 派生类选择目标加密方式并同步调整目标属性。
  virtual int get_encrypt_crypt(const DoutPrefixProvider* dpp,
                                optional_yield y,
                                rgw::sal::Attrs& dest_attrs,
                                std::unique_ptr<BlockCrypt>* crypt) = 0;

  // 提供目标放置策略要求的压缩类型。
  virtual const std::string& get_dest_compression() = 0;
  // 判断目标启用加密时是否还允许在加密前压缩。
  virtual bool supports_compress_encrypted() = 0;

  // 按策略选择插件，空引用表示无法安装压缩器。
  virtual CompressorRef create_compressor(const std::string& type) {
    return Compressor::create(cct, type);
  }

  // 向后端提示数据将压缩或已压缩，实际属性留待收尾确定。
  virtual void mark_compressed() = 0;
  // 派生类可将恢复出的逻辑大小同步到请求状态。
  virtual void on_obj_size_changed(uint64_t new_size) {}

public:
  // 借用外部大小变量并复制源属性，允许源和目标共用原始属性表。
  RGWRecompressDPF(CephContext* cct_,
                   uint64_t& obj_size,
                   const rgw::sal::Attrs& src_attrs_)
    : cct(cct_), orig_size(obj_size),
      src_attrs(src_attrs_) {}

  // 工厂释放自建的过滤器，末端写入器仍由调用方管理。
  ~RGWRecompressDPF() override = default;

  // 在复制数据前解析源布局、调整目标属性并把读侧接到指定写入器。
  int set_writer(rgw::sal::DataProcessor* writer,
                 rgw::sal::Attrs& attrs,
                 const DoutPrefixProvider* dpp,
                 optional_yield y) override
  {
    bool src_compressed = false;
    RGWCompressionInfo cs_info;
    // 从源快照解析块表，避免目标属性修改覆盖源信息。
    int ret = rgw_compression_info_from_attrset(src_attrs, src_compressed,
                                                cs_info);
    // 源压缩属性损坏时终止准备，不能继续按普通数据复制。
    if (ret < 0) return ret;

    // 先保存源存储长度，后面回写逻辑大小时仍需要这个范围。
    uint64_t on_disk_size = orig_size;
    // 用模式属性判断是否加密，再区分需要处理认证标签的模式。
    bool src_encrypted = src_attrs.count(RGW_ATTR_CRYPT_MODE);
    const std::string src_mode = get_str_attribute(src_attrs, RGW_ATTR_CRYPT_MODE);
    const bool aead_src = src_encrypted && is_aead_mode(src_mode);

    // capture codec before potential cs_info move
    std::string src_comp_type;
    // 块表可能转交解压器，提前保留算法名供目标匹配。
    if (src_compressed) {
      src_comp_type = cs_info.compression_type;
    }

    // determine decrypt availability first — needed for decompress decision
    std::unique_ptr<BlockCrypt> decrypt_crypt;
    // 先取得源解密器，才能判断压缩字节能否交给解压插件。
    ret = get_decrypt_crypt(dpp, y, src_attrs, &decrypt_crypt);
    // 准备解密器失败直接返回，不等同于无需解密。
    if (ret < 0) return ret;

    /*
     * Read multipart part lengths (shared logic — both DPFs need this).
     * Hard-fail on decode errors to avoid misdecrypting multipart objects.
     */
    // 依次保存各分段长度以及认证加密分段的编号和盐值。
    std::vector<uint64_t> decrypt_parts;
    std::vector<std::pair<uint32_t, std::string>> decrypt_part_keys;
    // 只有实际解密才需要重建源分段边界。
    if (decrypt_crypt) {
      auto parts_iter = src_attrs.find(RGW_ATTR_CRYPT_PARTS);
      // 显式分段属性优先，空数组也表示已经确定为单一数据流。
      if (parts_iter != src_attrs.end()) {
        /*
         * CRYPT_PARTS present — decode it. An empty vector is the
         * sentinel for single-stream re-encrypted objects; do NOT
         * fall back to the manifest in that case.
         */
        auto bl = parts_iter->second;
        auto iter = bl.cbegin();
        try {
          // 按原分段顺序恢复长度，解码异常时不能猜测分段边界。
          decode(decrypt_parts, iter);
        } catch (buffer::error&) {
          ldpp_dout(dpp, 0) << "ERROR: malformed "
              RGW_ATTR_CRYPT_PARTS << dendl;
          // 以输入输出错误中止，避免按错误边界解密。
          return -EIO;
        }
      } else {
        // 仅缺失显式属性时才尝试从对象清单恢复分段。
        auto manifest_iter = src_attrs.find(RGW_ATTR_MANIFEST);
        if (manifest_iter != src_attrs.end()) {
          // 由解密过滤器按清单布局提取分段长度。
          int r = RGWGetObj_BlockDecrypt::read_manifest_parts(
              dpp, manifest_iter->second, decrypt_parts);
          // 清单解析失败时保留具体错误码。
          if (r < 0) {
            ldpp_dout(dpp, 0) << "ERROR: failed to read "
                "manifest parts" << dendl;
            return r;
          }
        }
      }

      /*
       * AEAD multipart objects also store the (part_num, salt) pairs
       * for per-part IV/key derivation. Empty → single-part.
       */
      // 认证加密还需按原分段编号和盐值准备各段的解密参数。
      if (aead_src) {
        // 没有这项属性时保留空表，有属性则必须能够解码。
        if (auto it = src_attrs.find(RGW_ATTR_CRYPT_PART_NUMS);
            it != src_attrs.end()) {
          auto bl = it->second;
          auto iter = bl.cbegin();
          try {
            decode(decrypt_part_keys, iter);
          // 损坏的分段参数无法用于还原原文，直接报错。
          } catch (buffer::error&) {
            ldpp_dout(dpp, 0) << "ERROR: malformed "
                RGW_ATTR_CRYPT_PART_NUMS << dendl;
            return -EIO;
          }
        }
      }
    }

    // determine compression match — needed for decompress decision
    // 目标策略由复制请求或存储类别转换的具体实现提供。
    std::string dest_comp = get_dest_compression();
    // 随机策略不视为匹配，固定策略只有同算法或双方均未压缩才匹配。
    bool compression_matches =
        dest_comp != "random" &&
        ((!src_compressed && dest_comp == "none") ||
         (src_compressed && src_comp_type == dest_comp));

    /*
     * Decompress decision — must happen after decrypt and
     * compression_matches are known. Decompress when source is
     * compressed AND:
     *   - source is not encrypted (always safe to decompress), OR
     *   - source is encrypted AND decrypt is available AND
     *     compression needs to change (different codec or "none")
     *
     * When encrypted + same codec, skip decompress — compressed
     * data passes through after decrypt/re-encrypt.
     */
    // 即使源未加密，同算法也会跳过解压，换算法时还需确保能取得压缩明文。
    bool need_decompress = src_compressed &&
        !compression_matches &&
        (!src_encrypted || decrypt_crypt);

    // 需要转换时把块表保存在工厂内，供后续整对象解压使用。
    if (need_decompress) {
      decompress_info = std::move(cs_info);
      // 先把解压器接到转接器前，随后可在外侧再接解密器。
      decomp.emplace(cct, &decompress_info, false, filter);
      filter = &*decomp;
      // 将调用方大小改为原文长度并通知派生类更新关联状态。
      orig_size = decompress_info.orig_size;
      on_obj_size_changed(orig_size);
    // 保留压缩流时仍要恢复逻辑大小，包括没有源解密器的情况。
    } else if (src_compressed) {
      /*
       * Compressed-passthrough (same codec): data stays compressed on
       * the wire, but bucket logging and event notifications expect
       * orig_size to reflect the S3-logical (plaintext) size recorded
       * in the source's compression metadata.
       */
      // 直接取源压缩属性中的原长，避免以压缩字节数记录对象大小。
      orig_size = cs_info.orig_size;
      on_obj_size_changed(orig_size);
    // 无压缩且能解密时才需要单独扣除认证加密的额外长度。
    } else if (aead_src && decrypt_crypt) {
      /*
       * AEAD without compression: prefer the stored ORIGINAL_SIZE attr
       * (authoritative plaintext) and fall back to the chunk/tag
       * derivation formula. Both equal plaintext for non-compressed
       * sources; the attr matches even if a chunk size ever changes.
       */
      uint64_t pt_size = 0;
      // 优先读取显式原长，缺失或无法采用时再从存储长度推算。
      if (rgw_get_aead_original_size(dpp, src_attrs, &pt_size) ||
          rgw_get_aead_decrypted_size(dpp, src_attrs, on_disk_size, &pt_size)) {
        // 只有成功获取明文大小才改写调用方的值。
        orig_size = pt_size;
        on_obj_size_changed(orig_size);
      }
    }

    // read: decrypt wraps decompress (outer)
    // 将解密器放在读侧最外层，使解压器接收到解密后的数据。
    if (decrypt_crypt) {
      // 认证加密路径还传入分段参数、存储总长以及下游是否解压。
      if (aead_src) {
        decrypt_filter = std::make_unique<RGWGetObj_BlockDecrypt>(
            dpp, cct, filter, std::move(decrypt_crypt),
            std::move(decrypt_parts), std::move(decrypt_part_keys),
            static_cast<off_t>(on_disk_size),
            static_cast<bool>(decomp), y);
      } else {
        // 其他模式只需移交解密器和分段长度。
        decrypt_filter = std::make_unique<RGWGetObj_BlockDecrypt>(
            dpp, cct, filter, std::move(decrypt_crypt),
            std::move(decrypt_parts), y);
      }
      // 入口借用工厂持有的解密过滤器，后续读回调从这里开始。
      filter = decrypt_filter.get();
    }

    /*
     * Crypt attr handling for re-encryption. Two modes:
     *
     * CopyObject: get_encrypt_crypt() strips all crypt attrs itself
     * then writes fresh ones (may change key, mode, etc.)
     *
     * LC transition: same mode and same upstream key are preserved.
     * CRYPT_PARTS / CRYPT_PART_NUMS are always cleared (re-encryption
     * produces a single stream). For AEAD modes, get_encrypt_crypt()
     * also regenerates CRYPT_SALT so the re-derived per-object key
     * differs from the source — required to avoid GCM nonce reuse
     * when the plaintext changes (e.g., after recompression).
     */
    // 源已解密时移除旧分段描述，避免目标沿用源流边界。
    if (decrypt_filter) {
      attrs.erase(RGW_ATTR_CRYPT_PARTS);
      attrs.erase(RGW_ATTR_CRYPT_PART_NUMS);
    }

    // write: encrypt (inner) then compress (outer)
    // 从最终写入器向外组装，各层收到数据的次序与构造次序相反。
    rgw::sal::DataProcessor* processor = writer;

    std::unique_ptr<BlockCrypt> encrypt_crypt;
    // 允许派生类更新目标加密属性并交出目标加密器。
    ret = get_encrypt_crypt(dpp, y, attrs, &encrypt_crypt);
    // 目标准备失败时停止组装，尚未向写入器传输数据。
    if (ret < 0) return ret;

    // 目标需要加密时由写侧过滤器接管加密器。
    if (encrypt_crypt) {
      encrypt_filter = std::make_unique<RGWPutObj_BlockEncrypt>(
          dpp, cct, processor, std::move(encrypt_crypt), y);
      // 后续构造的压缩器会把输出交给这一层加密。
      processor = encrypt_filter.get();

      // write empty CRYPT_PARTS sentinel for re-encrypted objects
      // 重新加密后显式标记单流，避免将来误从清单推断旧分段。
      if (decrypt_filter) {
        std::vector<uint64_t> empty_parts;
        bufferlist parts_bl;
        // 编码空数组以区别于完全缺少分段属性。
        encode(empty_parts, parts_bl);
        attrs[RGW_ATTR_CRYPT_PARTS] = std::move(parts_bl);
      }
    // 只解密时目标保存明文，需删除目标表中的所有加密属性。
    } else if (decrypt_filter) {
      // decrypt without re-encrypt (SSE-C -> plaintext) — strip all crypt attrs
      // 从有序属性表中第一个可能匹配前缀的键开始。
      auto it = attrs.lower_bound(RGW_ATTR_CRYPT_PREFIX);
      // 仅遍历连续匹配的键，删除后用返回的迭代器继续。
      while (it != attrs.end() &&
             it->first.compare(0, sizeof(RGW_ATTR_CRYPT_PREFIX) - 1,
                               RGW_ATTR_CRYPT_PREFIX) == 0) {
        it = attrs.erase(it);
      }
    }

    // 目标算法需要变化且非关闭时才尝试压缩，加密目标还受组合能力限制。
    if (!compression_matches && dest_comp != "none" &&
        (encrypt_filter == nullptr || supports_compress_encrypted())) {
      // 请求目标插件，加载失败时保留已组装的写侧链。
      compressor_plugin = create_compressor(dest_comp);
      // 只有插件可用才让压缩器成为新的写侧入口。
      if (compressor_plugin) {
        compressor.emplace(cct, compressor_plugin, processor);
        processor = &*compressor;
        // 提前设置后端提示，首块试压仍可能回退。
        mark_compressed();
      }
    // 同一算法直接传递已有压缩块，保留对应源属性。
    } else if (src_compressed && compression_matches) {
      /*
       * Source stays compressed through the pipeline (same codec) —
       * hint the backend that this data is already incompressible.
       */
      // 即便没有新压缩器也告知后端输入已经压缩。
      mark_compressed();
    }
    // 发生解压或安装新压缩器后旧映射不再适用，先移除再按实际输出重建。
    if (decomp || compressor) {
      attrs.erase(RGW_ATTR_COMPRESSION);
    }

    // 读侧回调从此将数据送到最外层写过滤器。
    cb.set_processor(processor);

    // skip fixup for empty objects — size-1 underflows to max uint
    // 空对象不计算末字节位置，避免无符号长度减一回绕。
    if (on_disk_size == 0) {
      return 0;
    }

    /*
     * fixup_range is called with the encrypted on-disk size as the
     * "plaintext range" argument. RGWGetObj_BlockDecrypt::fixup_range
     * expects plaintext-domain input, but project_encrypt_range()
     * clamps the projected encrypted range to encrypted_total_size,
     * so the final read range is correct regardless. When a decomp
     * filter is downstream, the decrypt call cascades into decomp
     * with that intermediate (encrypted-as-plaintext) range, which
     * is wrong for the decomp side — the second decomp->fixup_range()
     * below re-initializes it with the proper plaintext range.
     */
    // 有解密器时按源存储长度初始化整段读取。
    if (decrypt_filter) {
      off_t ofs = 0;
      off_t end = static_cast<off_t>(on_disk_size) - 1;
      // 范围修正会传递到内层，此处仅借其初始化状态，未检查返回码。
      filter->fixup_range(ofs, end);
    }
    // 若还需解压，单独按原文全长重设块范围和交付字节数。
    if (decomp) {
      off_t ofs = 0;
      off_t end = orig_size - 1;
      // 覆盖前一次级联调用留下的范围，避免用密文长度裁剪解压输出。
      decomp->fixup_range(ofs, end);
    }

    return 0;
  }

  // 数据处理结束后按实际输出格式补齐目标属性。
  void finalize_attrs(rgw::sal::Attrs& attrs) override {
    // 仅压缩器实际产出压缩数据才保存新块表，首块回退不写入。
    if (compressor && compressor->is_compressed()) {
      bufferlist tmp;
      RGWCompressionInfo cs_info;
      // 写入实际使用的算法名和逻辑长度，供读端重建解压器。
      cs_info.compression_type = compressor_plugin->get_type_name();
      cs_info.orig_size = orig_size;
      // 配套保存插件参数并移交已完整收集的块表。
      cs_info.compressor_message = compressor->get_compressor_message();
      cs_info.blocks = std::move(compressor->get_compression_blocks());
      // 将布局编码到目标属性，交由外部写入流程提交。
      encode(cs_info, tmp);
      attrs[RGW_ATTR_COMPRESSION] = tmp;
    }
    /*
     * AEAD bookkeeping for the re-encrypted dest: ORIGINAL_SIZE must
     * match the plaintext payload size. set_writer() guarantees
     * orig_size is plaintext on every path (decomp output, compressed-
     * passthrough cs_info.orig_size, AEAD ORIGINAL_SIZE/formula, or
     * the source's logical size). PART_NUMS is cleared because re-
     * encryption always produces a single stream. SALT and
     * PREFETCH_ALIGN are written by get_encrypt_crypt().
     */
    // 目标确实经过认证加密时还需保存原文大小。
    if (encrypt_filter &&
        is_aead_mode(get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE))) {
      bufferlist sz_bl;
      // 原长使用十进制文本存储，区别于上面的二进制压缩属性。
      sz_bl.append(std::to_string(orig_size));
      attrs[RGW_ATTR_CRYPT_ORIGINAL_SIZE] = std::move(sz_bl);
      // 新密文为单流，不再携带旧分段的编号与盐值。
      attrs.erase(RGW_ATTR_CRYPT_PART_NUMS);
    }
  }

  // 提供目标计量字节数，只有实际解压时用恢复的原长覆盖调用方默认值。
  uint64_t get_accounted_size(uint64_t default_size) override {
    if (decomp)
      return orig_size;
    return default_size;
  }

  // LC only constructs DPF when transformation is decided
  // 默认要求复制正文，派生实现可按具体请求调整。
  bool need_copy_data() override {
    return true;
  }

  // 返回读侧入口的借用指针，调用方需保持工厂存活。
  RGWGetObj_Filter* get_filter() override { return filter; }
};
