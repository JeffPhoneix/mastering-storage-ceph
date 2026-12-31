// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/**
 * Crypto filters for Put/Post/Get operations.
 */

#include <string_view>
#include <atomic>
#include <mutex>

#include <rgw/rgw_op.h>
#include <rgw/rgw_crypt.h>
#include <auth/Crypto.h>
#include <rgw/rgw_b64.h>
#include <rgw/rgw_rest_s3.h>
#include "include/ceph_assert.h"
#include "include/function2.hpp"
#include "crypto/crypto_accel.h"
#include "crypto/crypto_plugin.h"
#include "rgw/rgw_kms.h"
#include "rgw_range_projection.h"
#include "rgw/rgw_process_env.h"
#include "rapidjson/document.h"
#include "rapidjson/writer.h"
#include "rapidjson/error/error.h"
#include "rapidjson/error/en.h"
#include <unicode/normalizer2.h>	// libicu

#include <openssl/evp.h>
#include "common/ceph_crypto.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

/**
 * Ensure CryptoAccel GCM constants match RGW GCM constants.
 * Prevents silent IV/tag size mismatches between acceleration layer and RGW.
 */
// 编译时核对插件和本地初始向量的缓冲区长度。
static_assert(CryptoAccel::AES_GCM_IV_SIZE == AES_256_GCM_IV_SIZE,
              "CryptoAccel and RGW GCM IV sizes must match");
// 两条路径必须按同一标签长度读写磁盘格式。
static_assert(CryptoAccel::AES_GCM_TAGSIZE == AEAD_TAG_SIZE,
              "CryptoAccel and RGW GCM tag sizes must match");

using namespace std;
using namespace rgw;

// 为加密上下文统一字符串表示和对象成员顺序。
template<typename M>
class canonical_char_sorter {
private:
    // 借用请求前缀报告规范化错误。
    const DoutPrefixProvider *dpp;
    // 由 ICU 持有的 NFC 规范化器，获取失败时置空。
    const icu::Normalizer2* normalizer;
    // 随请求保留网关上下文指针。
    CephContext *cct;
public:
    // 每份上下文只查询一次规范化器，递归遍历时复用。
    canonical_char_sorter(const DoutPrefixProvider *dpp, CephContext *cct) : dpp(dpp), cct(cct) {
        UErrorCode status = U_ZERO_ERROR;
        normalizer = icu::Normalizer2::getNFCInstance(status);
        // 记录初始化失败，后续字符串转换将返回失败。
        if (U_FAILURE(status)) {
            ldpp_dout(this->dpp, -1) << "ERROR: can't get nfc instance, error = " << status << dendl;
            normalizer = 0;
        }
    }
    // 比较两个成员的名字，成员值不参与排序。
    bool compare_helper (const M *, const M *);
    // 用文档分配器保存规范化结果，避免引用局部字符串。
    bool make_string_canonical(rapidjson::Value &,
        rapidjson::Document::AllocatorType&);
};

// 按 Unicode 码点的字典序决定两个成员的输出次序。
template<typename M>
bool
canonical_char_sorter<M>::compare_helper (const M*a, const M*b)
{
    UErrorCode status = U_ZERO_ERROR;
    // 按显式长度读取键名，保留 JSON 转义产生的内嵌零字符。
    const std::string as{a->name.GetString(), a->name.GetStringLength()},
        bs{b->name.GetString(), b->name.GetStringLength()};
    // 从 UTF-8 转为 ICU 字符串后按码点数分配目标空间。
    icu::UnicodeString aw{icu::UnicodeString::fromUTF8(as)}, bw{icu::UnicodeString::fromUTF8(bs)};
    int32_t afl{ aw.countChar32()}, bfl{bw.countChar32()};
    std::u32string af, bf;
    af.resize(afl); bf.resize(bfl);
    auto *astr{af.c_str()}, *bstr{bf.c_str()};
    // 两次转换共用状态码，比较器没有把转换错误传回写入方。
    aw.toUTF32((int32_t*)astr, afl, status);
    bw.toUTF32((int32_t*)bstr, bfl, status);
    // 相同键不再按值区分，这里也不合并重复成员。
    bool r{af < bf};
    return r;
}

// 将一个键名或字符串值原地改写为 NFC 形式。
template<typename M>
bool
canonical_char_sorter<M>::make_string_canonical (rapidjson::Value &v, rapidjson::Document::AllocatorType&a)
{
    UErrorCode status = U_ZERO_ERROR;
    const std::string as{v.GetString(), v.GetStringLength()};

    // 缺少规范化器时终止转换，避免混用两种表示。
    if (!normalizer)
        return false;
    const icu::UnicodeString aw{icu::UnicodeString::fromUTF8(as)};
    // 把规范等价的字符序列转换为同一种组合形式。
    icu::UnicodeString an{normalizer->normalize(aw, status)};
    // ICU 报错时保留原值并通知递归调用者退出。
    if (U_FAILURE(status)) {
        ldpp_dout(this->dpp, 5) << "conversion error; code=" << status <<
            " on string " << as << dendl;
        return false;
    }
    std::string ans;
    // 转回 UTF-8 后把字节复制到文档自己的内存池。
    an.toUTF8String(ans);
    v.SetString(ans.c_str(), ans.length(), a);
    return true;
}

// 排序向量借用该类型的成员指针，不复制子树。
typedef
rapidjson::GenericMember<rapidjson::UTF8<>, rapidjson::MemoryPoolAllocator<> >
MyMember;

// 递归输出规范 JSON，每层对象独立排序，数组保持原顺序。
template<typename H>
bool
sort_and_write(rapidjson::Value &d, H &writer, canonical_char_sorter<MyMember>& ccs)
{
    bool r;
    switch(d.GetType()) {
    case rapidjson::kObjectType: {
    // 将本次上下文的比较方法适配为排序函数对象。
    struct comparer {
        // 借用外层规范化器，所有嵌套对象沿用相同比较规则。
        canonical_char_sorter<MyMember> &r;
        // 构造比较器时绑定当前遍历使用的实例。
        comparer(canonical_char_sorter<MyMember> &r) : r(r) {};
        // 排序只比较指针指向的键名。
        bool operator()(const MyMember*a, const MyMember*b) {
            return r.compare_helper(a,b);
        }
    } cmp_functor{ccs};
        // 写入对象起始符失败时直接返回写入状态。
        if (!(r = writer.StartObject()))
            break;
        // 收集当前层成员的地址，保留原文档的物理顺序。
        std::vector<MyMember*> q;
        for (auto &m: d.GetObject())
            q.push_back(&m);
        // 只对成员指针排序，规范化后同名的键仍会输出，彼此顺序无保证。
        std::sort(q.begin(), q.end(), cmp_functor);
        // 每个键紧跟其递归序列化的值。
        for (auto m: q) {
            assert(m->name.IsString());
            // 键写入失败便退出，不能再写对应的值。
            if (!(r = writer.Key(m->name.GetString(), m->name.GetStringLength())))
                goto Done;
            // 子树失败时保留失败状态，避免被结束符写入结果覆盖。
            if (!(r = sort_and_write(m->value, writer, ccs)))
                goto Done;
        }
        // 全部成员写完才关闭对象。
        r = writer.EndObject();
        break; }
    case rapidjson::kArrayType:
        // 数组开始失败时跳过所有元素。
        if (!(r = writer.StartArray()))
            break;
        // 数组位置有意义，只递归规范化各元素内部的顺序。
        for (auto &v: d.GetArray()) {
            if (!(r = sort_and_write(v, writer, ccs)))
                goto Done;
        }
        // 所有元素成功后才写数组结束符。
        r = writer.EndArray();
        break;
    default:
        // 标量交给 RapidJSON 按原类型输出。
        r = d.Accept(writer);
        break;
    }
Done:
    return r;
}

// 数字是否可接受由整次遍历共用的选项决定。
enum struct mec_option {
empty = 0, number_ok = 1
};

// 区分字符转换失败和上下文中出现禁用的数值。
enum struct mec_error {
success = 0, conversion, number
};

// 递归规范化所有键和值，遇到首个错误就停止修改文档。
mec_error
make_everything_canonical(rapidjson::Value &d, rapidjson::Document::AllocatorType&a, canonical_char_sorter<MyMember>& ccs, mec_option f = mec_option::empty )
{
    mec_error r;
    switch(d.GetType()) {
    case rapidjson::kObjectType:
        // 逐个处理对象成员，先改写键名再进入对应值。
        for (auto &m: d.GetObject()) {
            assert(m.name.IsString());
            // 键名转换失败会使后续排序失去统一依据。
            if (!ccs.make_string_canonical(m.name, a)) {
                r = mec_error::conversion;
                goto Error;
            }
            // 把同一数字策略传入每一层，原样返回子树错误。
            if ((r = make_everything_canonical(m.value, a, ccs, f)) != mec_error::success)
                goto Error;
        }
        break;
    case rapidjson::kArrayType:
        // 数组中的数值和字符串也受同样的上下文规则约束。
        for (auto &v: d.GetArray()) {
            if ((r = make_everything_canonical(v, a, ccs, f)) != mec_error::success)
                goto Error;
        }
        break;
    case rapidjson::kStringType:
        // 字符串值与键名使用相同的 NFC 规范。
        if (!ccs.make_string_canonical(d, a)) {
            r = mec_error::conversion;
            goto Error;
        }
        break;
    case rapidjson::kNumberType:
        // 只有显式允许数字才原样保留，当前请求入口未开启此选项。
        if (static_cast<int>(f) & static_cast<int>(mec_option::number_ok))
            break;
        // 拒绝数值以避免不同精度或表示方式产生不同的上下文字节。
        r = mec_error::number;
        goto Error;
    default:
        // 布尔值和空值无需转换。
        break;
    }
    r = mec_error::success;
Error:
    return r;
}

// 为缺少默认资源标识的上下文补入对象 ARN。
bool
add_object_to_context(rgw_obj &obj, rapidjson::Document &d)
{
    // 用请求目标构造资源标识并转成字符串。
    ARN a{obj};
    const char aws_s3_arn[] { "aws:s3:arn" };
    std::string as{a.to_string()};
    rapidjson::Document::AllocatorType &allocator { d.GetAllocator() };
    rapidjson::Value name, val;

    // 顶层必须是可添加命名成员的对象。
    if (!d.IsObject())
        return false;
    // 客户端已指定该键时保留原值，此处不核验其与对象是否匹配。
    if (d.HasMember(aws_s3_arn))
        return true;
    // 将键和值都复制进文档内存池后再加入对象。
    val.SetString(as.c_str(), as.length(), allocator);
    name.SetString(aws_s3_arn, sizeof aws_s3_arn - 1, allocator);
    d.AddMember(name, val, allocator);
    return true;
}

// 为默认资源标识选择租户字段。
static inline const std::string &
get_tenant_or_id(req_state *s)
{
    const std::string &tenant{ s->user->get_tenant() };
    // 显式租户优先，无租户时使用当前用户的标识。
    if (!tenant.empty()) return tenant;
    return s->user->get_id().id;
}

// 将请求中的 Base64 上下文转换成可保存并交给密钥后端的规范文本。
int
make_canonical_context(req_state *s,
    std::string_view &context,
    std::string &cooked_context)
{
    rapidjson::Document d;
    bool b = false;
// 关闭数字选项，带引号的数字串仍按字符串处理。
mec_option options {
//mec_option::number_ok :	SEE BOTTOM OF FILE
mec_option::empty };
    rgw_obj obj;
    std::ostringstream oss;
    // 本次解析、规范化和排序共用请求的日志上下文。
    canonical_char_sorter<MyMember> ccs{s, s->cct};

    // 从请求用户、目标桶和对象名补齐构造 ARN 的输入。
    obj.bucket.tenant = get_tenant_or_id(s);
    obj.bucket.name = s->bucket->get_name();
    obj.key.name = s->object->get_name();
    std::string iline;
    rapidjson::Document::AllocatorType &allocator { d.GetAllocator() };

    try {
	// 先还原 JSON 字节，解码异常写入请求错误消息并返回无效请求。
	iline = rgw::from_base64(context);
    } catch (const std::exception& e) {
	oss << "bad context: " << e.what();
	s->err.message = oss.str();
        return -ERR_INVALID_REQUEST;
    }
    rapidjson::StringStream isw(iline.c_str());
    // 空输入从空对象开始，稍后仍会补入默认资源标识。
    if (!iline.length())
        d.SetObject();
//    else if (qflag)		SEE BOTTOM OF FILE
//       d.ParseStream<rapidjson::kParseNumbersAsStringsFlag>(isw);
    else
        // 非空输入按 JSON 类型解析，数字留到递归检查时拒绝。
        d.ParseStream<rapidjson::kParseFullPrecisionFlag>(isw);
    // 用实际消费字节数检查提前结束，避免只接受输入前缀。
    if (isw.Tell() != iline.length()) {
        oss << "bad context: did not consume all of input: @ "
	    << isw.Tell();
	s->err.message = oss.str();
        return -ERR_INVALID_REQUEST;
    }
    // 即使读到输入末尾，也要单独检查语法错误并报告位置。
    if (d.HasParseError()) {
        oss << "bad context: parse error: @ " << d.GetErrorOffset()
	    << " " << rapidjson::GetParseError_En(d.GetParseError());
	s->err.message = oss.str();
        return -ERR_INVALID_REQUEST;
    }
    rapidjson::StringBuffer buf;
    rapidjson::Writer<rapidjson::StringBuffer> writer(buf);
    // 先补默认成员，让它和客户端成员一起参与规范化与排序。
    if (!add_object_to_context(obj, d)) {
	ldpp_dout(s, -1) << "ERROR: can't add default value to context" << dendl;
	s->err.message = "context: internal error adding defaults";
        return -ERR_INVALID_REQUEST;
    }
    // 任一层出现数值或字符串转换失败都报同一请求错误，局部改写随文档丢弃。
    b = make_everything_canonical(d, allocator, ccs, options) == mec_error::success;
    if (!b) {
	ldpp_dout(s, -1) << "ERROR: can't make canonical json <"
	    << context << ">" << dendl;
	s->err.message = "context: can't make canonical";
        return -ERR_INVALID_REQUEST;
    }
    // 输出失败时缓冲区可能只有前缀，不能交给密钥后端。
    b = sort_and_write(d, writer, ccs);
    if (!b) {
	    ldpp_dout(s, 5) << "format error <" << context
	    << ">: partial.results=" << buf.GetString() << dendl;
	s->err.message = "unable to reformat json";
        return -ERR_INVALID_REQUEST;
    }
    // 只有完整序列化成功才更新调用方的 Base64 结果。
    cooked_context = rgw::to_base64(buf.GetString());
    return 0;
}


// 按配置加载加速插件，调用者根据返回的实例决定是否使用软件路径。
CryptoAccelRef get_crypto_accel(const DoutPrefixProvider* dpp, CephContext *cct, const size_t chunk_size, const size_t max_requests)
{
  CryptoAccelRef ca_impl = nullptr;
  stringstream ss;
  // 从当前进程的插件注册表查找配置的加密实现。
  PluginRegistry *reg = cct->get_plugin_registry();
  string crypto_accel_type = cct->_conf->plugin_crypto_accelerator;

  CryptoPlugin *factory = dynamic_cast<CryptoPlugin*>(reg->get_with_load("crypto", crypto_accel_type));
  // 找不到插件或接口类型不符时返回空引用。
  if (factory == nullptr) {
    ldpp_dout(dpp, -1) << __func__ << " cannot load crypto accelerator of type " << crypto_accel_type << dendl;
    return nullptr;
  }
  // 将分块字节数和并发请求上限传给工厂。
  int err = factory->factory(&ca_impl, &ss, chunk_size, max_requests);
  // 工厂错误在此记录，最终仍返回工厂填入的引用。
  if (err) {
    ldpp_dout(dpp, -1) << __func__ << " factory return error " << err <<
        " with description: " << ss.str() << dendl;
  }
  return ca_impl;
}


// 通过 EVP 完成一次无填充的等长 CBC 或 ECB 变换。
template <std::size_t KeySizeV, std::size_t IvSizeV>
static inline
bool evp_sym_transform(const DoutPrefixProvider* dpp,
                       CephContext* const cct,
                       const EVP_CIPHER* const type,
                       unsigned char* const out,
                       const unsigned char* const in,
                       const size_t size,
                       const unsigned char* const iv,
                       const unsigned char* const key,
                       const bool encrypt)
{
  // 用带释放函数的指针管理上下文，所有早退路径都会释放它。
  using pctx_t = \
    std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
  pctx_t pctx{ EVP_CIPHER_CTX_new(), EVP_CIPHER_CTX_free };

  // 分配失败时没有可用的变换状态。
  if (!pctx) {
    return false;
  }

  // 先设置算法和方向，才能查询实际密钥和向量长度。
  if (1 != EVP_CipherInit_ex(pctx.get(), type, nullptr,
                             nullptr, nullptr, encrypt)) {
    ldpp_dout(dpp, 5) << "EVP: failed to 1st initialization stage" << dendl;
    return false;
  }

  // we want to support ciphers that don't use IV at all like AES-256-ECB
  // 只有带初始向量的算法才核对向量和分组长度。
  if constexpr (static_cast<bool>(IvSizeV)) {
    ceph_assert(EVP_CIPHER_CTX_iv_length(pctx.get()) == IvSizeV);
    ceph_assert(EVP_CIPHER_CTX_block_size(pctx.get()) == IvSizeV);
  }
  // 密钥缓冲区长度必须与所选算法一致。
  ceph_assert(EVP_CIPHER_CTX_key_length(pctx.get()) == KeySizeV);

  // 第二次初始化装入本次使用的密钥和初始向量。
  if (1 != EVP_CipherInit_ex(pctx.get(), nullptr, nullptr, key, iv, encrypt)) {
    ldpp_dout(dpp, 5) << "EVP: failed to 2nd initialization stage" << dendl;
    return false;
  }

  // disable padding
  // 禁用自动填充，调用方自行处理不足一个分组的尾部。
  if (1 != EVP_CIPHER_CTX_set_padding(pctx.get(), 0)) {
    ldpp_dout(dpp, 5) << "EVP: cannot disable PKCS padding" << dendl;
    return false;
  }

  // operate!
  int written = 0;
  // EVP 的输入长度参数为有符号整数，转换前先检查范围。
  ceph_assert(size <= static_cast<size_t>(std::numeric_limits<int>::max()));
  // 记录主体的实际输出长度，供收尾定位输出指针。
  if (1 != EVP_CipherUpdate(pctx.get(), out, &written, in, size)) {
    ldpp_dout(dpp, 5) << "EVP: EVP_CipherUpdate failed" << dendl;
    return false;
  }

  int finally_written = 0;
  static_assert(sizeof(*out) == 1);
  // 收尾失败时即便已有部分输出也不能交付。
  if (1 != EVP_CipherFinal_ex(pctx.get(), out + written, &finally_written)) {
    ldpp_dout(dpp, 5) << "EVP: EVP_CipherFinal_ex failed" << dendl;
    return false;
  }

  // padding is disabled so EVP_CipherFinal_ex should not append anything
  ceph_assert(finally_written == 0);
  // 只有输出与输入字节数一致才符合等长格式。
  return (written + finally_written) == static_cast<int>(size);
}


/**
 * Encryption in CBC mode. Chunked to 4K blocks. Offset is used as IV for each 4K block.
 *
 *
 *
 * A. Encryption
 * 1. Input is split to 4K chunks + remainder in one, smaller chunk
 * 2. Each full chunk is encrypted separately with CBC chained mode, with initial IV derived from offset
 * 3. Last chunk is 16*m + n.
 * 4. 16*m bytes are encrypted with CBC chained mode, with initial IV derived from offset
 * 5. Last n bytes are xor-ed with pattern obtained by CBC encryption of
 *    last encrypted 16 byte block <16m-16, 16m-15) with IV = {0}.
 * 6. (Special case) If m == 0 then last n bytes are xor-ed with pattern
 *    obtained by CBC encryption of {0} with IV derived from offset
 *
 * B. Decryption
 * 1. Input is split to 4K chunks + remainder in one, smaller chunk
 * 2. Each full chunk is decrypted separately with CBC chained mode, with initial IV derived from offset
 * 3. Last chunk is 16*m + n.
 * 4. 16*m bytes are decrypted with CBC chained mode, with initial IV derived from offset
 * 5. Last n bytes are xor-ed with pattern obtained by CBC ENCRYPTION of
 *    last (still encrypted) 16 byte block <16m-16,16m-15) with IV = {0}
 * 6. (Special case) If m == 0 then last n bytes are xor-ed with pattern
 *    obtained by CBC ENCRYPTION of {0} with IV derived from offset
 */
// CBC 以独立的 4 KiB 块支持范围读取，短尾部保持原长度。
class AES_256_CBC : public BlockCrypt {
public:
  // 客户密钥或后端密钥均须为 32 字节。
  static const size_t AES_256_KEYSIZE = 256 / 8;
  // 一个 AES 分组和初始向量各占 16 字节。
  static const size_t AES_256_IVSIZE = 128 / 8;
  // 每处理 4096 字节重新计算初始向量。
  static const size_t CHUNK_SIZE = 4096;
  // 至少 64 KiB 的主体才尝试 QAT 批处理。
  static const size_t QAT_MIN_SIZE = 65536;
  // 借用调用者前缀记录本批变换结果。
  const DoutPrefixProvider* dpp;
private:
  // 各块按位置在同一个固定向量上累加分组序号。
  static const uint8_t IV[AES_256_IVSIZE];
  // 从网关配置选择加速后端。
  CephContext* cct;
  // 保存本实例使用的密钥副本。
  uint8_t key[AES_256_KEYSIZE];
public:
  // 构造时先绑定运行环境，密钥随后由调用方设置。
  explicit AES_256_CBC(const DoutPrefixProvider* dpp, CephContext* cct): dpp(dpp), cct(cct) {
  }
  // 过滤器释放算法时擦除实例内的密钥。
  ~AES_256_CBC() {
    ::ceph::crypto::zeroize_for_security(key, AES_256_KEYSIZE);
  }
  // 只复制长度符合 AES-256 的密钥，长度错误保留原状态。
  bool set_key(const uint8_t* _key, size_t key_size) {
    if (key_size != AES_256_KEYSIZE) {
      return false;
    }
    memcpy(key, _key, AES_256_KEYSIZE);
    return true;
  }
  // 上游按独立加密块攒数据，而非按单个 AES 分组攒数据。
  size_t get_block_size() {
    return CHUNK_SIZE;
  }

  // 使用给定向量执行一次软件变换，尾部掩码也走此入口。
  bool cbc_transform(unsigned char* out,
                     const unsigned char* in,
                     const size_t size,
                     const unsigned char (&iv)[AES_256_IVSIZE],
                     const unsigned char (&key)[AES_256_KEYSIZE],
                     bool encrypt)
  {
    return evp_sym_transform<AES_256_KEYSIZE, AES_256_IVSIZE>(
      dpp, cct, EVP_aes_256_cbc(), out, in, size, iv, key, encrypt);
  }

  // 按流位置为各块构造向量，并在批处理与逐块处理之间选择。
  bool cbc_transform(unsigned char* out,
                     const unsigned char* in,
                     size_t size,
                     off_t stream_offset,
                     const unsigned char (&key)[AES_256_KEYSIZE],
                     bool encrypt,
                     optional_yield y)
  {
    // 跨实例共享插件获取失败标记，原子读写不排斥并发首次尝试。
    static std::atomic<bool> failed_to_get_crypto(false);
    CryptoAccelRef crypto_accel;
    // 已观察到失败的调用跳过插件加载。
    if (! failed_to_get_crypto.load())
    {
      // 首次使用时取线程池大小作为插件请求上限。
      static size_t max_requests = g_ceph_context->_conf->rgw_thread_pool_size;
      crypto_accel = get_crypto_accel(this->dpp, cct, CHUNK_SIZE, max_requests);
      // 空引用使后续批次直接采用软件实现。
      if (!crypto_accel)
        failed_to_get_crypto = true;
    }
    bool result = false;
    static std::string accelerator = cct->_conf->plugin_crypto_accelerator;
    // 只有可用的 QAT 实例且输入达到阈值时才批量提交。
    if (accelerator == "crypto_qat" && crypto_accel != nullptr && size >= QAT_MIN_SIZE) {
      // now, batch mode is only for QAT plugin
      // 最后不足 4 KiB 的部分也需要独立向量。
      size_t iv_num = size / CHUNK_SIZE;
      if (size % CHUNK_SIZE) ++iv_num;
      auto iv = new unsigned char[iv_num][AES_256_IVSIZE];
      // 每个向量使用流起点加当前块的字节偏移。
      for (size_t offset = 0, i = 0; offset < size; offset += CHUNK_SIZE, i++) {
        prepare_iv(iv[i], stream_offset + offset);
      }
      // 按方向提交整批，等待方式由传入的协程上下文决定。
      if (encrypt) {
        result = crypto_accel->cbc_encrypt_batch(out, in, size, iv, key, y);
      } else {
        result = crypto_accel->cbc_decrypt_batch(out, in, size, iv, key, y);
      }
      // 批调用返回后释放该批专用的向量数组。
      delete[] iv;
    }
    // 未走批处理或批处理失败时从头逐块处理。
    if (result == false) {
      // If QAT don't have free instance, we can fall back to this
      result = true;
      unsigned char iv[AES_256_IVSIZE];
      // 首个失败块终止循环，不能把后续块当作有效输出。
      for (size_t offset = 0; result && (offset < size); offset += CHUNK_SIZE) {
        // 尾块只处理实际剩余字节。
        size_t process_size = offset + CHUNK_SIZE <= size ? CHUNK_SIZE : size - offset;
        prepare_iv(iv, stream_offset + offset);
        // 非 QAT 插件逐块执行，插件返回失败时不再尝试软件重算。
        if (crypto_accel != nullptr && accelerator != "crypto_qat") {
          if (encrypt) {
            result = crypto_accel->cbc_encrypt(out + offset, in + offset,
                                              process_size, iv, key, y);
          } else {
            result = crypto_accel->cbc_decrypt(out + offset, in + offset,
                                              process_size, iv, key, y);
          }
        } else {
          // 无插件或 QAT 未成功批处理时使用 EVP。
          result = cbc_transform(
              out + offset, in + offset, process_size,
              iv, key, encrypt);
        }
      }
    }
    return result;
  }


  // 先加密完整 AES 分组，再为零散尾字节生成等长密文。
  bool encrypt(bufferlist& input,
               off_t in_ofs,
               size_t size,
               bufferlist& output,
               off_t stream_offset,
               optional_yield y)
  {
    bool result = false;
    // 按 16 字节拆出主体，最后至多剩 15 字节。
    size_t aligned_size = size / AES_256_IVSIZE * AES_256_IVSIZE;
    size_t unaligned_rest_size = size - aligned_size;
    // 额外预留一个分组供尾部掩码使用。
    output.clear();
    buffer::ptr buf(aligned_size + AES_256_IVSIZE);
    unsigned char* buf_raw = reinterpret_cast<unsigned char*>(buf.c_str());
    const unsigned char* input_raw = reinterpret_cast<const unsigned char*>(input.c_str());

    /* encrypt main bulk of data */
    // 缓冲区偏移选择输入片段，流偏移决定各块初始向量。
    result = cbc_transform(buf_raw,
                           input_raw + in_ofs,
                           aligned_size,
                           stream_offset, key, true, y);
    // 主体成功且有短尾时才生成掩码。
    if (result && (unaligned_rest_size > 0)) {
      /* remainder to encrypt */
      // 同一块已有完整分组时，用零向量再加密最后一个密文分组。
      if (aligned_size % CHUNK_SIZE > 0) {
        /* use last chunk for unaligned part */
        unsigned char iv[AES_256_IVSIZE] = {0};
        result = cbc_transform(buf_raw + aligned_size,
                               buf_raw + aligned_size - AES_256_IVSIZE,
                               AES_256_IVSIZE,
                               iv, key, true);
      } else {
        /* 0 full blocks in current chunk, use IV as base for unaligned part */
        unsigned char iv[AES_256_IVSIZE] = {0};
        unsigned char data[AES_256_IVSIZE];
        // 尾部恰从新块开始时，改用该块的位置向量生成掩码。
        prepare_iv(data, stream_offset + aligned_size);
        result = cbc_transform(buf_raw + aligned_size,
                               data,
                               AES_256_IVSIZE,
                               iv, key, true);
      }
      // 掩码生成成功后只异或实际存在的尾字节。
      if (result) {
        for(size_t i = aligned_size; i < size; i++) {
          *(buf_raw + i) ^= *(input_raw + in_ofs + i);
        }
      }
    }
    // 完整成功才追加结果，截掉预留空间中未使用的部分。
    if (result) {
      ldpp_dout(this->dpp, 25) << "Encrypted " << size << " bytes"<< dendl;
      buf.set_length(size);
      output.append(buf);
    } else {
      ldpp_dout(this->dpp, 5) << "Failed to encrypt" << dendl;
    }
    return result;
  }


  // 解密完整分组后从原密文恢复尾部所需的同一掩码。
  bool decrypt(bufferlist& input,
               off_t in_ofs,
               size_t size,
               bufferlist& output,
               off_t stream_offset,
               optional_yield y)
  {
    bool result = false;
    // 拆出不能直接送入无填充 CBC 的零散字节。
    size_t aligned_size = size / AES_256_IVSIZE * AES_256_IVSIZE;
    size_t unaligned_rest_size = size - aligned_size;
    output.clear();
    buffer::ptr buf(aligned_size + AES_256_IVSIZE);
    unsigned char* buf_raw = reinterpret_cast<unsigned char*>(buf.c_str());
    unsigned char* input_raw = reinterpret_cast<unsigned char*>(input.c_str());

    /* decrypt main bulk of data */
    // 主体使用解密方向，流位置须与写入时一致。
    result = cbc_transform(buf_raw,
                           input_raw + in_ofs,
                           aligned_size,
                           stream_offset, key, false, y);
    // 无尾字节或主体失败时跳过掩码计算。
    if (result && unaligned_rest_size > 0) {
      /* remainder to decrypt */
      // 当前块有前驱分组时取输入密文，仍用加密方向产生掩码。
      if (aligned_size % CHUNK_SIZE > 0) {
        /*use last chunk for unaligned part*/
        unsigned char iv[AES_256_IVSIZE] = {0};
        result = cbc_transform(buf_raw + aligned_size,
                               input_raw + in_ofs + aligned_size - AES_256_IVSIZE,
                               AES_256_IVSIZE,
                               iv, key, true);
      } else {
        /* 0 full blocks in current chunk, use IV as base for unaligned part */
        unsigned char iv[AES_256_IVSIZE] = {0};
        unsigned char data[AES_256_IVSIZE];
        // 当前块只有短尾时由块起点重建向量。
        prepare_iv(data, stream_offset + aligned_size);
        result = cbc_transform(buf_raw + aligned_size,
                               data,
                               AES_256_IVSIZE,
                               iv, key, true);
      }
      // 用同一掩码异或尾部密文即可恢复对应明文。
      if (result) {
        for(size_t i = aligned_size; i < size; i++) {
          *(buf_raw + i) ^= *(input_raw + in_ofs + i);
        }
      }
    }
    // 任一阶段失败都不向输出追加部分明文。
    if (result) {
      ldpp_dout(this->dpp, 25) << "Decrypted " << size << " bytes"<< dendl;
      buf.set_length(size);
      output.append(buf);
    } else {
      ldpp_dout(this->dpp, 5) << "Failed to decrypt" << dendl;
    }
    return result;
  }


  // 在固定向量上按大端顺序加上流内的 AES 分组序号。
  void prepare_iv(unsigned char (&iv)[AES_256_IVSIZE], off_t offset) {
    // 将字节位置换算成 16 字节分组下标。
    off_t index = offset / AES_256_IVSIZE;
    off_t i = AES_256_IVSIZE - 1;
    unsigned int val;
    unsigned int carry = 0;
    // 从最低有效字节开始累加，逐字节向高位传递进位。
    while (i>=0) {
      val = (index & 0xff) + IV[i] + carry;
      iv[i] = val;
      carry = val >> 8;
      index = index >> 8;
      i--;
    }
  }
};


// 创建等长算法实例，调用者须预先保证密钥至少有 32 字节。
std::unique_ptr<BlockCrypt> AES_256_CBC_create(const DoutPrefixProvider* dpp, CephContext* cct, const uint8_t* key, size_t len)
{
  auto cbc = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(dpp, cct));
  // 此处传固定长度，形参 len 未参与校验。
  cbc->set_key(key, AES_256_KEYSIZE);
  return cbc;
}


// 读写共同使用这组固定起始字节以兼容已有 CBC 对象。
const uint8_t AES_256_CBC::IV[AES_256_CBC::AES_256_IVSIZE] =
    { 'a', 'e', 's', '2', '5', '6', 'i', 'v', '_', 'c', 't', 'r', '1', '3', '3', '7' };


/**
 * AES-256-GCM encryption implementation
 * Provides authenticated encryption with 96-bit IVs and 128-bit authentication tags
 */
// GCM 为每个独立块附加认证标签，分段切换时还需更新密钥和编号。
class AES_256_GCM : public BlockCrypt {
public:
  // 对象密钥和分段密钥均占 32 字节。
  static const size_t AES_256_KEYSIZE = 256 / 8;        // 32 bytes
  // 向量由四字节分段号和八字节块号拼成。
  static const size_t AES_256_IVSIZE = 96 / 8;          // 12 bytes (GCM standard)
  // 每个非空块末尾保存 16 字节标签。
  static const size_t GCM_TAG_SIZE = 128 / 8;           // 16 bytes
  // 明文每满 4096 字节独立认证一次。
  static const size_t CHUNK_SIZE = 4096;
  // 读取完整密文块时要连同标签一起取回。
  static const size_t ENCRYPTED_CHUNK_SIZE = CHUNK_SIZE + GCM_TAG_SIZE; // 4112

  // 借用请求或后台任务的日志前缀。
  const DoutPrefixProvider* dpp;
private:
  // 提供随机源和插件配置。
  CephContext* cct;
  // 当前块实际使用的密钥，切换分段会覆盖它。
  uint8_t key[AES_256_KEYSIZE];
  // 保存尚未派生分段密钥的对象密钥，供不同分段重复使用。
  uint8_t base_key[AES_256_KEYSIZE];  // For SSE-C: stores object key before part derivation
  // 只有对象密钥派生成功后才能从副本重新起算。
  bool has_base_key = false;          // True if base_key is valid (SSE-C with key derivation)
  // 保存随对象属性持久化的二进制盐。
  uint8_t salt[AES_256_GCM_SALT_SIZE];
  // 区分尚未设置盐和已经装入固定长度的盐。
  bool salt_initialized = false;
  // 单段用零，多段用 S3 实际编号作为向量高位。
  uint32_t part_number_ = 0;  // For multipart: ensures unique IVs across parts
  // 标记最近一次设置分段号时是否同时提供了非空盐。
  bool part_salt_applied_ = false;
  // 只串行化本实例加速器的首次初始化，不保护分段密钥切换。
  std::once_flag gcm_accel_init_once;
  // 持有本实例后续批次复用的加速器引用。
  CryptoAccelRef gcm_accel;

public:
  // 清空盐缓冲区，待生成或装入盐后才允许初始化向量。
  explicit AES_256_GCM(const DoutPrefixProvider* dpp, CephContext* cct)
    : dpp(dpp), cct(cct) {
    memset(salt, 0, AES_256_GCM_SALT_SIZE);
  }

  // 析构时同时擦除当前密钥、对象密钥副本和盐。
  ~AES_256_GCM() {
    ::ceph::crypto::zeroize_for_security(key, AES_256_KEYSIZE);
    ::ceph::crypto::zeroize_for_security(base_key, AES_256_KEYSIZE);
    ::ceph::crypto::zeroize_for_security(salt, AES_256_GCM_SALT_SIZE);
  }

  // 校验输入长度后再替换当前工作密钥。
  bool set_key(const uint8_t* _key, size_t key_size) {
    if (key_size != AES_256_KEYSIZE) {
      return false;
    }
    memcpy(key, _key, AES_256_KEYSIZE);
    return true;
  }

  /**
   * Generate a random salt for HMAC-based key derivation.
   * Called during encryption to create a unique salt per object.
   */
  // 为新实例从网关随机源取得对象盐并标为可用。
  bool generate_salt() {
    cct->random()->get_bytes(reinterpret_cast<char*>(salt), AES_256_GCM_SALT_SIZE);
    salt_initialized = true;
    return true;
  }

  /**
   * Set the salt from a stored value.
   * Called during decryption to restore the object's salt.
   */
  // 恢复已有对象时拒绝长度不符的盐，避免截断或补齐。
  bool set_salt(const uint8_t* _salt, size_t len) {
    if (len != AES_256_GCM_SALT_SIZE) {
      return false;
    }
    // 复制原始字节后实例不再依赖属性缓冲区。
    memcpy(salt, _salt, AES_256_GCM_SALT_SIZE);
    salt_initialized = true;
    return true;
  }

  /**
   * Get the salt for storage in object attributes.
   */
  // 按固定长度导出盐，保留其中可能存在的零字节。
  std::string get_salt() const {
    return std::string(reinterpret_cast<const char*>(salt), AES_256_GCM_SALT_SIZE);
  }

  // 调用者据此区分构造时的零填充和已经设置的盐。
  bool is_salt_initialized() const {
    return salt_initialized;
  }

  /*
   * For a multipart part, re-derive the part key from base_key with the salt.
   * has_base_key holds for all GCM modes.
   */
  // 切换分段使用原对象密钥重新派生，不能以上一段的结果为输入。
  void set_part_number(uint32_t part_number,
                       std::string_view part_salt = {}) override {
    // 即使尚无对象密钥，也先记录向量所需的编号与盐标志。
    this->part_number_ = part_number;
    this->part_salt_applied_ = !part_salt.empty();

    // 非零编号且已有对象密钥时才执行分段派生。
    if (has_base_key && part_number > 0) {
      memcpy(this->key, this->base_key, AES_256_KEYSIZE);
      // 此接口没有返回状态，派生函数失败时会擦除工作密钥。
      derive_part_key(part_number, part_salt);
    } else if (has_base_key && part_number == 0) {
      // Part 0 means single-part or init - use base key directly
      // 切回零号时直接恢复对象密钥。
      memcpy(this->key, this->base_key, AES_256_KEYSIZE);
    }
  }

  /**
   * Derive object-specific encryption key from user key + object identity.
   * This provides cryptographic binding between ciphertext and object identity:
   * - If object is moved/renamed at RADOS level → wrong key → decrypt fails
   *
   * Key derivation formula:
   *   ObjectKey = HMAC-SHA256(key, salt || domain || bucket_id || object)
   *
   * @param user_key The user-provided encryption key (32 bytes)
   * @param key_len Length of user_key (must be 32)
   * @param bucket Bucket name
   * @param object Object name
   * @param part_number Part number for multipart uploads (0 for non-multipart)
   * @param domain Domain separator string for algorithm binding (e.g., "SSE-C-GCM", "RGW-AUTO-GCM")
   * @return true on success
   */
  // 以输入密钥和对象身份重建工作密钥，并保存切换分段的起点。
  bool derive_object_key(
      const uint8_t* user_key,
      size_t key_len,
      const std::string& bucket_id,
      const std::string& object,
      uint32_t part_number,
      const std::string& domain = "SSE-C-GCM")
  {
    // 派生前先检查输入密钥长度。
    if (key_len != AES_256_KEYSIZE) {
      ldpp_dout(dpp, 0) << "ERROR: derive_object_key: invalid key length "
                        << key_len << ", expected " << AES_256_KEYSIZE << dendl;
      return false;
    }
    // 对象盐缺失时不能用构造阶段的零值代替。
    if (!salt_initialized) {
      ldpp_dout(dpp, 0) << "ERROR: derive_object_key: salt not initialized" << dendl;
      return false;
    }

    // HMAC-SHA256(user_key, salt || domain || bucket_id || object)
    try {
      // 以客户、后端或配置提供的密钥初始化 HMAC。
      ceph::crypto::HMACSHA256 hmac(user_key, key_len);

      // Helper to encode length as 4-byte big-endian and update HMAC
      // Length-prefixing prevents ambiguous concatenation attacks
      // 可变长字段先写四字节大端长度，明确相邻字段的分界。
      auto hmac_update_with_length = [&hmac](const std::string_view& data) {
        uint32_t len = static_cast<uint32_t>(data.size());
        uint8_t len_buf[4] = {
          static_cast<uint8_t>((len >> 24) & 0xFF),
          static_cast<uint8_t>((len >> 16) & 0xFF),
          static_cast<uint8_t>((len >> 8) & 0xFF),
          static_cast<uint8_t>(len & 0xFF)
        };
        // 空字段也写入长度，只有非空字段才继续写入内容。
        hmac.Update(len_buf, 4);
        if (!data.empty()) {
          hmac.Update(reinterpret_cast<const uint8_t*>(data.data()), data.size());
        }
      };

      // Include salt in key derivation
      // 对象盐定长，直接作为首段输入。
      hmac.Update(salt, AES_256_GCM_SALT_SIZE);

      // Domain separator (length-prefixed for consistency)
      // 模式标识区分不同密钥来源的派生结果。
      hmac_update_with_length(domain);

      // Include bucket_id/object with length prefixes
      // Format: salt || len(domain) || domain || len(bucket_id) || bucket_id || len(object) || object
      // 依次纳入调用方传来的桶标识和对象名，读取时两者都要与写入时一致。
      hmac_update_with_length(bucket_id);
      hmac_update_with_length(object);

      // 摘要直接写入工作密钥缓冲区。
      hmac.Final(this->key);
    } catch (const ceph::crypto::DigestException& e) {
      ldpp_dout(dpp, 0) << "ERROR: derive_object_key: HMAC failed: " << e.what() << dendl;
      // 摘要异常时清除可能写入的内容，通知调用方中止准备。
      ::ceph::crypto::zeroize_for_security(this->key, AES_256_KEYSIZE);
      return false;
    }

    // Store part_number for IV derivation (ensures unique IVs across parts)
    // 记录首批数据使用的分段编号。
    this->part_number_ = part_number;

    // Save base key for later part key derivation (needed for multipart GET)
    // This allows set_part_number() to re-derive the correct part key
    // 在分段派生覆盖工作密钥前保存对象级副本。
    memcpy(this->base_key, this->key, AES_256_KEYSIZE);
    this->has_base_key = true;

    ldpp_dout(dpp, 20) << "derive_object_key: derived key for bucket_id=" << bucket_id
                       << " object=" << object
                       << " part_number=" << part_number << dendl;

    // For multipart, derive part-specific key
    // 非零编号先按编号派生，上传时还需通过分段接口装入本次盐。
    if (part_number > 0) {
      return derive_part_key(part_number);
    }
    return true;
  }

  /*
   * PartKey = HMAC-SHA256(ObjectKey, BE32(part_number) || part_salt).
   * Binds the key to the part number, and with a non-empty salt to the upload
   * so re-uploading a part can't reuse (key, IV).
   */
  // 以当前恢复的对象密钥为基础，把分段编号和可选盐纳入派生。
  bool derive_part_key(uint32_t part_number, std::string_view part_salt = {}) {
    // Encode part number as big-endian 4 bytes
    // 将编号编码为固定四字节，兼容不同主机字节序。
    uint8_t part_bytes[4];
    part_bytes[0] = (part_number >> 24) & 0xFF;
    part_bytes[1] = (part_number >> 16) & 0xFF;
    part_bytes[2] = (part_number >> 8) & 0xFF;
    part_bytes[3] = part_number & 0xFF;

    uint8_t derived[AES_256_KEYSIZE];

    try {
      // 分段摘要先输入编号，存在上传盐时再追加其原始字节。
      ceph::crypto::HMACSHA256 hmac(this->key, AES_256_KEYSIZE);
      hmac.Update(part_bytes, 4);
      if (!part_salt.empty()) {
        hmac.Update(reinterpret_cast<const uint8_t*>(part_salt.data()), part_salt.size());
      }
      // 先把完整结果放进临时数组，避免计算中途覆盖输入密钥。
      hmac.Final(derived);
    } catch (const ceph::crypto::DigestException& e) {
      ldpp_dout(dpp, 0) << "ERROR: derive_part_key: HMAC failed: " << e.what() << dendl;
      // 计算失败时临时结果与工作密钥一并清除。
      ::ceph::crypto::zeroize_for_security(derived, AES_256_KEYSIZE);
      ::ceph::crypto::zeroize_for_security(this->key, AES_256_KEYSIZE);
      return false;
    }

    // 成功替换工作密钥后立即擦除临时副本。
    memcpy(this->key, derived, AES_256_KEYSIZE);
    ::ceph::crypto::zeroize_for_security(derived, AES_256_KEYSIZE);

    ldpp_dout(dpp, 20) << "derive_part_key: derived key for part " << part_number << dendl;
    return true;
  }

  // 写过滤器按此明文字节数切块。
  size_t get_block_size() override {
    return CHUNK_SIZE;
  }

  // 读过滤器按包含标签的步长从缓存取整块。
  size_t get_encrypted_block_size() override {
    return ENCRYPTED_CHUNK_SIZE;
  }

  // Encode chunk index as 8-byte big-endian AAD for chunk reordering protection.
  // 把分段内块序号编码为八字节大端附加认证数据。
  static void encode_chunk_aad(uint8_t (&aad)[8], uint64_t chunk_index) {
    uint64_t be = boost::endian::native_to_big(chunk_index);
    memcpy(aad, &be, sizeof(be));
  }

  // 每个实例延迟获取加速器，进程内共享获取失败的状态。
  CryptoAccelRef get_gcm_accel()
  {
    static std::atomic<bool> failed_to_get_crypto_gcm(false);
    // 观察到其他调用发布的失败标记后直接选用软件实现。
    if (failed_to_get_crypto_gcm.load(std::memory_order_acquire)) {
      return nullptr;
    }

    // 同一实例的并发调用等首次初始化结束后再读取共享引用。
    std::call_once(gcm_accel_init_once, [this]() {
      static const size_t max_requests = g_ceph_context->_conf->rgw_thread_pool_size;
      // 插件按明文块大小和线程池上限建立处理资源。
      gcm_accel = get_crypto_accel(dpp, cct, CHUNK_SIZE, max_requests);
      // 空引用会发布失败标记，后续调用不再尝试加载。
      if (!gcm_accel) {
        failed_to_get_crypto_gcm.store(true, std::memory_order_release);
      }
    });

    return gcm_accel;
  }

  // GCM transform using OpenSSL EVP
  // 用 EVP 变换一个块，写入时输出标签，读取时验证输入标签。
  bool gcm_transform(unsigned char* out,
                     const unsigned char* in,
                     size_t size,
                     const unsigned char (&iv)[AES_256_IVSIZE],
                     const unsigned char (&key)[AES_256_KEYSIZE],
                     unsigned char* tag,
                     uint64_t chunk_index,
                     bool encrypt,
                     EVP_CIPHER_CTX* evp_ctx = nullptr)
  {
    using pctx_t = std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
    // 只负责释放本次自行分配的上下文，外部传入的上下文由批次持有。
    pctx_t owned_ctx{nullptr, EVP_CIPHER_CTX_free};
    EVP_CIPHER_CTX* ctx = evp_ctx;

    // 未借到已初始化的批次上下文时才单独分配。
    if (!ctx) {
      owned_ctx.reset(EVP_CIPHER_CTX_new());
      ctx = owned_ctx.get();
      // 分配失败时本块没有可执行的变换。
      if (!ctx) {
        ldpp_dout(dpp, 5) << "EVP: failed to create cipher context" << dendl;
        return false;
      }
      // 首次初始化按方向选择 GCM 加密或解密状态。
      if (encrypt) {
        if (1 != EVP_EncryptInit_ex(ctx, EVP_aes_256_gcm(),
                                     nullptr, nullptr, nullptr)) {
          ldpp_dout(dpp, 5) << "EVP: failed to initialize GCM" << dendl;
          return false;
        }
      } else {
        if (1 != EVP_DecryptInit_ex(ctx, EVP_aes_256_gcm(),
                                     nullptr, nullptr, nullptr)) {
          ldpp_dout(dpp, 5) << "EVP: failed to initialize GCM" << dendl;
          return false;
        }
      }
    }

    uint8_t aad[8];
    // 读写必须使用一致的块序号作为附加认证数据。
    encode_chunk_aad(aad, chunk_index);

    if (encrypt) {
      // 即使复用上下文，每块也要重新装入密钥和向量。
      if (1 != EVP_EncryptInit_ex(ctx, nullptr, nullptr, key, iv)) {
        ldpp_dout(dpp, 5) << "EVP: failed to set key/IV" << dendl;
        return false;
      }

      int aad_len = 0;
      // 空输出指针让块序号只参与认证，不占密文空间。
      if (1 != EVP_EncryptUpdate(ctx, nullptr, &aad_len, aad, sizeof(aad))) {
        ldpp_dout(dpp, 5) << "EVP: failed to set AAD" << dendl;
        return false;
      }

      int written = 0;
      // 主体长度不含随后单独写入的标签。
      ceph_assert(size <= CHUNK_SIZE);
      if (1 != EVP_EncryptUpdate(ctx, out, &written, in, size)) {
        ldpp_dout(dpp, 5) << "EVP: EncryptUpdate failed" << dendl;
        return false;
      }

      int finally_written = 0;
      // 先完成本块加密，才能取出最终标签。
      if (1 != EVP_EncryptFinal_ex(ctx, out + written, &finally_written)) {
        ldpp_dout(dpp, 5) << "EVP: EncryptFinal_ex failed" << dendl;
        return false;
      }

      // 标签提取失败时不能向上游报告块已完成。
      if (1 != EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_GET_TAG,
                                    GCM_TAG_SIZE, tag)) {
        ldpp_dout(dpp, 5) << "EVP: failed to get GCM tag" << dendl;
        return false;
      }

      // 核对等长的数据部分，标签另由调用方计入输出长度。
      return (written + finally_written) == static_cast<int>(size);
    } else {
      // 读取时用相同密钥和位置向量重置本块状态。
      if (1 != EVP_DecryptInit_ex(ctx, nullptr, nullptr, key, iv)) {
        ldpp_dout(dpp, 5) << "EVP: failed to set key/IV" << dendl;
        return false;
      }

      int aad_len = 0;
      // 先输入写入时认证过的块号，再处理密文。
      if (1 != EVP_DecryptUpdate(ctx, nullptr, &aad_len, aad, sizeof(aad))) {
        ldpp_dout(dpp, 5) << "EVP: failed to set AAD" << dendl;
        return false;
      }

      int written = 0;
      ceph_assert(size <= CHUNK_SIZE);
      // 此时产生的明文仍待最终认证，不能交给读过滤器。
      if (1 != EVP_DecryptUpdate(ctx, out, &written, in, size)) {
        ldpp_dout(dpp, 5) << "EVP: DecryptUpdate failed" << dendl;
        return false;
      }

      // 在收尾校验前装入跟在本块密文后的标签。
      if (1 != EVP_CIPHER_CTX_ctrl(ctx, EVP_CTRL_GCM_SET_TAG,
                                    GCM_TAG_SIZE, const_cast<unsigned char*>(tag))) {
        ldpp_dout(dpp, 5) << "EVP: failed to set GCM tag" << dendl;
        return false;
      }

      int finally_written = 0;
      // 最终认证失败时清零本块已输出的字节并返回失败。
      if (1 != EVP_DecryptFinal_ex(ctx, out + written, &finally_written)) {
        ldpp_dout(dpp, 5) << "EVP: DecryptFinal_ex failed - authentication failure" << dendl;
        memset(out, 0, size);
        return false;
      }

      // 认证通过还要核对还原的数据长度。
      return (written + finally_written) == static_cast<int>(size);
    }
  }

  /**
   * GCM transform with hardware acceleration support.
   *
   * When a hardware accelerator is available, use it exclusively. If the
   * accelerated operation fails, that indicates a real crypto error (e.g.,
   * authentication tag mismatch on decrypt). Only fall back to the OpenSSL
   * EVP path when no accelerator is available.
   */
  // 为同一块选择插件或软件实现，两者共用相同的向量和认证数据格式。
  bool gcm_transform(unsigned char* out,
                     const unsigned char* in,
                     size_t size,
                     const unsigned char (&iv)[AES_256_IVSIZE],
                     const unsigned char (&key)[AES_256_KEYSIZE],
                     unsigned char* tag,
                     uint64_t chunk_index,
                     bool encrypt,
                     optional_yield y,
                     const CryptoAccelRef& accel,
                     EVP_CIPHER_CTX* evp_ctx = nullptr)
  {
    // 已取得插件时直接返回插件结果，失败也不会改走软件路径。
    if (accel) {
      uint8_t aad[8];
      // 插件需要调用方提供已编码的附加认证数据。
      encode_chunk_aad(aad, chunk_index);

      // 加密时插件写出标签，解密时插件消费并校验标签。
      if (encrypt) {
        return accel->gcm_encrypt(out, in, size, iv, key,
                                  aad, sizeof(aad), tag, y);
      } else {
        return accel->gcm_decrypt(out, in, size, iv, key,
                                  aad, sizeof(aad), tag, y);
      }
    }

    // 无插件时借用本批的 EVP 上下文执行单块变换。
    return gcm_transform(out, in, size, iv, key, tag, chunk_index, encrypt, evp_ctx);
  }

  // 将一批对齐的明文编码为交替排列的数据块和标签。
  bool encrypt(bufferlist& input,
               off_t in_ofs,
               size_t size,
               bufferlist& output,
               off_t stream_offset,
               optional_yield y) override
  {
    // 清空旧结果，整批成功前不公布新缓冲区。
    output.clear();

    // write-path nonce-uniqueness guards: fresh per-part salt + chunk-aligned offset
    // 这里只检查非零分段号是否带盐，重传时由 UploadPart 入口重新生成盐。
    if (part_number_ > 0 && !part_salt_applied_) {
      ldpp_dout(dpp, 0) << "GCM: multipart part " << part_number_
                        << " missing per-part salt; refusing to encrypt" << dendl;
      return false;
    }
    // 从块中间起算无法独立生成该块标签。
    if (stream_offset % static_cast<off_t>(CHUNK_SIZE) != 0) {
      ldpp_dout(dpp, 0) << "GCM: stream_offset " << stream_offset
                        << " not chunk-aligned (" << CHUNK_SIZE << ")" << dendl;
      return false;
    }

    // Calculate output size: each CHUNK_SIZE plaintext becomes CHUNK_SIZE + GCM_TAG_SIZE
    // 按完整块数预留密文和各自的标签空间。
    size_t num_full_chunks = size / CHUNK_SIZE;
    size_t remainder = size % CHUNK_SIZE;
    size_t output_size = num_full_chunks * ENCRYPTED_CHUNK_SIZE;
    // 只有非空尾部才另占一个标签。
    if (remainder > 0) {
      output_size += remainder + GCM_TAG_SIZE;
    }

    // 分配按 64 字节对齐的临时输出，整批共用。
    buffer::ptr buf(buffer::create_aligned(output_size, 64));
    unsigned char* buf_raw = reinterpret_cast<unsigned char*>(buf.c_str());

    // 此处检查片段起点，调用方还需保证后续有足够输入。
    if (in_ofs < 0 || static_cast<uint64_t>(in_ofs) > input.length()) {
      ldpp_dout(dpp, 5) << "GCM: invalid input offset " << in_ofs << dendl;
      return false;
    }

    // Resolve accelerator once for all chunks
    // 每批只选择一次后端，完整块和短尾共用。
    CryptoAccelRef accel = get_gcm_accel();

    // Pre-create EVP context for the fallback path
    using pctx_t = std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
    pctx_t evp_ctx{nullptr, EVP_CIPHER_CTX_free};
    // 软件路径为整批分配一个可复用的加密上下文。
    if (!accel) {
      evp_ctx.reset(EVP_CIPHER_CTX_new());
      // 分配失败直接放弃本批临时输出。
      if (!evp_ctx) {
        ldpp_dout(dpp, 5) << "EVP: failed to create cipher context" << dendl;
        return false;
      }
      // 先设算法，循环内只需更新各块参数。
      if (1 != EVP_EncryptInit_ex(evp_ctx.get(), EVP_aes_256_gcm(),
                                   nullptr, nullptr, nullptr)) {
        ldpp_dout(dpp, 5) << "EVP: failed to initialize GCM" << dendl;
        return false;
      }
    }

    // Linearize input if fragmented (bounded by rgw_max_chunk_size, typically 4MB)
    // 输入起点相对当前缓冲区，与流内块序号分开计算。
    const unsigned char* input_raw =
        reinterpret_cast<const unsigned char*>(input.c_str() + in_ofs);

    size_t out_pos = 0;

    // Initialize IV cursor: zero IV base once, then emit + increment per chunk
    iv_cursor cursor;
    // 用明文流偏移定位首块，支持从非零位置开始处理。
    if (!init_iv_cursor(cursor, stream_offset)) {
      return false;
    }

    // Process full chunks
    // 逐个读取完整明文块，输出位置还要跨过前面写入的标签。
    for (size_t offset = 0; offset < num_full_chunks * CHUNK_SIZE; offset += CHUNK_SIZE) {
      unsigned char iv[AES_256_IVSIZE];
      // 生成当前块向量，成功后才推进序号。
      cursor.emit(iv);
      const unsigned char* input_ptr = input_raw + offset;

      unsigned char* ciphertext = buf_raw + out_pos;
      // 标签紧接本块的最后一个密文字节。
      unsigned char* tag = buf_raw + out_pos + CHUNK_SIZE;

      // 任一块变换失败都放弃整批，前面完成的块也不追加。
      if (!gcm_transform(ciphertext, input_ptr, CHUNK_SIZE,
                         iv, key, tag, cursor.chunk_index, true, y, accel, evp_ctx.get())) {
        ldpp_dout(dpp, 5) << "Failed to encrypt chunk at offset " << offset << dendl;
        return false;
      }

      // 同步推进认证序号和密文写入位置。
      cursor.advance();
      out_pos += ENCRYPTED_CHUNK_SIZE;
    }

    // Process remainder (if any)
    // 短尾使用下一个独立向量，数据部分不补齐。
    if (remainder > 0) {
      unsigned char iv[AES_256_IVSIZE];
      cursor.emit(iv);
      const unsigned char* input_ptr = input_raw + num_full_chunks * CHUNK_SIZE;

      unsigned char* ciphertext = buf_raw + out_pos;
      // 尾块标签按实际余量定位。
      unsigned char* tag = buf_raw + out_pos + remainder;

      // 用尾块真实长度计算认证结果。
      if (!gcm_transform(ciphertext, input_ptr,
                         remainder, iv, key, tag, cursor.chunk_index, true, y, accel, evp_ctx.get())) {
        ldpp_dout(dpp, 5) << "Failed to encrypt final chunk" << dendl;
        return false;
      }
    }

    ldpp_dout(dpp, 25) << "GCM: Encrypted " << size << " bytes to "
                       << output_size << " bytes" << dendl;
    buf.set_length(output_size);
    // 全批成功后才把含标签的缓冲区交给写过滤器。
    output.append(buf);
    return true;
  }

  // 从一批密文中逐块验证标签，全部通过后才交付明文。
  bool decrypt(bufferlist& input,
               off_t in_ofs,
               size_t size,
               bufferlist& output,
               off_t stream_offset,
               optional_yield y) override
  {
    output.clear();

    // Input is organized as encrypted chunks (ciphertext + tag)
    // 用存储步长拆分密文，每个整块还原 4096 字节。
    size_t num_full_chunks = size / ENCRYPTED_CHUNK_SIZE;
    size_t remainder = size % ENCRYPTED_CHUNK_SIZE;
    size_t output_size = num_full_chunks * CHUNK_SIZE;

    if (remainder > 0) {
      // 非空余量必须容得下标签和至少一个数据字节。
      if (remainder <= GCM_TAG_SIZE) {
        ldpp_dout(dpp, 5) << "GCM: Invalid encrypted data size: " << size << dendl;
        return false;
      }
      // 尾部输出大小只计去掉标签后的数据。
      output_size += remainder - GCM_TAG_SIZE;
    }

    // 把尚未完成认证的结果留在本批临时缓冲区。
    buffer::ptr buf(buffer::create_aligned(output_size, 64));
    unsigned char* buf_raw = reinterpret_cast<unsigned char*>(buf.c_str());

    // 输入片段起点不能为负或超出缓冲区末尾。
    if (in_ofs < 0 || static_cast<uint64_t>(in_ofs) > input.length()) {
      ldpp_dout(dpp, 5) << "GCM: invalid input offset " << in_ofs << dendl;
      return false;
    }

    // Resolve accelerator once for all chunks
    // 选定本批认证后端，插件不可用时再准备 EVP。
    CryptoAccelRef accel = get_gcm_accel();

    // Pre-create EVP context for the fallback path
    using pctx_t = std::unique_ptr<EVP_CIPHER_CTX, decltype(&::EVP_CIPHER_CTX_free)>;
    pctx_t evp_ctx{nullptr, EVP_CIPHER_CTX_free};
    // 软件解密在整批内复用上下文，避免逐块分配。
    if (!accel) {
      evp_ctx.reset(EVP_CIPHER_CTX_new());
      // 无法分配上下文时不交付任何明文。
      if (!evp_ctx) {
        ldpp_dout(dpp, 5) << "EVP: failed to create cipher context" << dendl;
        return false;
      }
      // 初始化解密方向，随后为每块装入对应的向量。
      if (1 != EVP_DecryptInit_ex(evp_ctx.get(), EVP_aes_256_gcm(),
                                   nullptr, nullptr, nullptr)) {
        ldpp_dout(dpp, 5) << "EVP: failed to initialize GCM" << dendl;
        return false;
      }
    }

    // Linearize input if fragmented (bounded by rgw_max_chunk_size, typically 4MB)
    // 按缓冲区内偏移找到本批首个密文字节。
    const unsigned char* input_raw =
        reinterpret_cast<const unsigned char*>(input.c_str() + in_ofs);

    size_t out_pos = 0;

    // Initialize IV cursor: zero IV base once, then emit + increment per chunk
    iv_cursor cursor;
    // 分段内的明文位置决定起始序号，标签字节不参与计算。
    if (!init_iv_cursor(cursor, stream_offset)) {
      return false;
    }

    // Process full chunks
    // 输入每次跨过一个含标签的完整块。
    for (size_t i = 0; i < num_full_chunks; i++) {
      unsigned char iv[AES_256_IVSIZE];
      // 根据当前分段号和块号重建写入时的向量。
      cursor.emit(iv);
      const unsigned char* chunk_ptr = input_raw + i * ENCRYPTED_CHUNK_SIZE;

      // 将数据末尾的标签单独传入，验证失败立即放弃整批。
      if (!gcm_transform(buf_raw + out_pos, chunk_ptr, CHUNK_SIZE,
                         iv, key, const_cast<unsigned char*>(chunk_ptr + CHUNK_SIZE),
                         cursor.chunk_index, false, y, accel, evp_ctx.get())) {
        ldpp_dout(dpp, 5) << "GCM: Failed to decrypt chunk " << i
                          << " - authentication failed" << dendl;
        return false;
      }

      // 输入序号前进一块，输出只前进明文长度。
      cursor.advance();
      out_pos += CHUNK_SIZE;
    }

    // Process remainder (if any)
    // 余量已通过长度检查，可安全扣除一个标签。
    if (remainder > 0) {
      size_t plaintext_size = remainder - GCM_TAG_SIZE;
      unsigned char iv[AES_256_IVSIZE];
      // 短尾沿用完整块循环推进后的序号。
      cursor.emit(iv);
      const unsigned char* chunk_ptr = input_raw + num_full_chunks * ENCRYPTED_CHUNK_SIZE;

      // 按实际数据长度找到尾部标签并单独认证。
      if (!gcm_transform(buf_raw + out_pos, chunk_ptr, plaintext_size,
                         iv, key, const_cast<unsigned char*>(chunk_ptr + plaintext_size),
                         cursor.chunk_index, false, y, accel, evp_ctx.get())) {
        ldpp_dout(dpp, 5) << "GCM: Failed to decrypt final chunk - authentication failed" << dendl;
        return false;
      }
    }

    ldpp_dout(dpp, 25) << "GCM: Decrypted " << size << " bytes to "
                       << output_size << " bytes" << dendl;
    buf.set_length(output_size);
    // 全部块通过后才把去标签的结果追加到输出。
    output.append(buf);
    return true;
  }

  /*
   * IV cursor for efficient sequential IV generation.
   * Emits a 96-bit IV and increments per chunk.
   *
   * IV layout (96 bits):
   *   - Upper 32 bits: part_number (supports up to 4B parts; S3 limit is 10K)
   *   - Lower 64 bits: chunk_index (supports up to 64 EB per part at 4KB chunks)
   */
  // 在一次批量变换中跟踪分段号和下一块的位置。
  struct iv_cursor {
    // 向量高四字节固定为本段编号。
    uint32_t hi;           // part_number
    // 向量低八字节随每个成功块递增。
    uint64_t lo;           // chunk_index
    // 另存同步推进的序号用于附加认证数据。
    uint64_t chunk_index;  // for AAD

    // 按固定大端布局拼接向量，使不同主机生成相同字节。
    void emit(unsigned char (&iv)[AES_256_IVSIZE]) const {
      uint32_t be_hi = boost::endian::native_to_big(hi);
      uint64_t be_lo = boost::endian::native_to_big(lo);
      memcpy(iv, &be_hi, sizeof(be_hi));
      memcpy(iv + 4, &be_lo, sizeof(be_lo));
    }

    // 只推进段内位置，分段切换由外层过滤器负责。
    void advance() {
      lo++;
      chunk_index++;
    }
  };

  // 按当前分段和明文字节偏移初始化本批游标。
  bool init_iv_cursor(iv_cursor& cursor, off_t stream_offset) {
    // 调用前必须已生成或恢复对象盐。
    ceph_assert(salt_initialized);
    cursor.hi = part_number_;
    // 跳过的明文整块数同时决定向量低位与认证序号。
    cursor.lo = stream_offset / CHUNK_SIZE;
    cursor.chunk_index = cursor.lo;
    return true;
  }
};


/**
 * Create an AES-256-GCM BlockCrypt instance.
 *
 * For encryption: Pass salt=nullptr to generate a random 32-byte salt.
 *                 After creation, call AES_256_GCM_get_salt() to retrieve it for storage.
 *
 * For decryption: Pass the stored salt from RGW_ATTR_CRYPT_SALT.
 */
// 为指定密钥和分段号构造基础实例，盐可由调用方提供或现场生成。
std::unique_ptr<BlockCrypt> AES_256_GCM_create(const DoutPrefixProvider* dpp,
                                                CephContext* cct,
                                                const uint8_t* key,
                                                size_t key_len,
                                                const uint8_t* salt,
                                                size_t salt_len,
                                                uint32_t part_number)
{
  // Validate key_len to prevent OOB read if caller passes smaller buffer
  // 长度不符合 AES-256 时不创建实例。
  if (key_len != AES_256_GCM::AES_256_KEYSIZE) {
    ldpp_dout(dpp, 5) << "AES_256_GCM_create: invalid key size " << key_len
                      << ", expected " << AES_256_GCM::AES_256_KEYSIZE << dendl;
    return nullptr;
  }

  auto gcm = std::unique_ptr<AES_256_GCM>(new AES_256_GCM(dpp, cct));
  // 复制输入密钥失败时让局部智能指针回收实例。
  if (!gcm->set_key(key, key_len)) {
    return nullptr;
  }

  // Set part_number for multipart IV derivation (ensures unique IVs across parts)
  // 此时尚未派生对象密钥，先登记分段号。
  gcm->set_part_number(part_number);

  // 提供盐指针表示必须恢复该盐，长度错误不能换用随机值。
  if (salt != nullptr) {
    // Decryption path: use the provided stored salt
    if (!gcm->set_salt(salt, salt_len)) {
      ldpp_dout(dpp, 5) << "AES_256_GCM_create: invalid salt size " << salt_len << dendl;
      return nullptr;
    }
  } else {
    // Encryption path: generate a random salt
    // 只有未提供盐时才走新建路径。
    gcm->generate_salt();
  }

  return gcm;
}


/**
 * Retrieve the salt from a BlockCrypt instance for storage.
 * Returns empty string if the BlockCrypt is not an AES_256_GCM instance.
 */
// 从通用接口提取已初始化的 GCM 对象盐。
std::string AES_256_GCM_get_salt(BlockCrypt* block_crypt)
{
  auto* gcm = dynamic_cast<AES_256_GCM*>(block_crypt);
  // 类型不匹配或盐尚未设置时返回空串。
  if (gcm && gcm->is_salt_initialized()) {
    return gcm->get_salt();
  }
  return {};
}

/**
 * Test helper: derive object key for a BlockCrypt instance.
 * Returns true on success.
 */
// 通过通用算法指针请求 GCM 专有的对象密钥派生。
bool AES_256_GCM_derive_object_key(BlockCrypt* block_crypt,
                                    const uint8_t* user_key,
                                    size_t key_len,
                                    const std::string& bucket_id,
                                    const std::string& object,
                                    uint32_t part_number,
                                    const std::string& domain)
{
  auto* gcm = dynamic_cast<AES_256_GCM*>(block_crypt);
  // 非 GCM 实例无法执行这一步。
  if (!gcm) {
    return false;
  }
  // 传递原始对象身份和模式域，保留底层派生结果。
  return gcm->derive_object_key(user_key, key_len, bucket_id, object,
                                 part_number, domain);
}


// 用无填充 ECB 变换选择子，调用方提供等长输出空间。
bool AES_256_ECB_encrypt(const DoutPrefixProvider* dpp,
                         CephContext* cct,
                         const uint8_t* key,
                         size_t key_size,
                         const uint8_t* data_in,
                         uint8_t* data_out,
                         size_t data_size)
{
  // 只接受 32 字节主密钥，ECB 不需要初始向量。
  if (key_size == AES_256_KEYSIZE) {
    return evp_sym_transform<AES_256_KEYSIZE, 0 /* no IV in ECB */>(
      dpp, cct, EVP_aes_256_ecb(),  data_out, data_in, data_size,
      nullptr /* no IV in ECB */, key, true /* encrypt */);
  } else {
    ldpp_dout(dpp, 5) << "Key size must be 256 bits long" << dendl;
    return false;
  }
}


// 建立本次读取的解密状态，先核对分段长度和密钥表能否对应。
RGWGetObj_BlockDecrypt::RGWGetObj_BlockDecrypt(const DoutPrefixProvider *dpp,
                                               CephContext* cct,
                                               RGWGetObj_Filter* next,
                                               std::unique_ptr<BlockCrypt> crypt,
                                               std::vector<uint64_t> parts_len,
                                               std::vector<std::pair<uint32_t, std::string>> part_keys,
                                               off_t encrypted_total_size,
                                               bool has_compression,
                                               optional_yield y)
    :
    // 基类借用下一层过滤器，解密结果继续沿读链传递。
    RGWGetObj_Filter(next),
    dpp(dpp),
    cct(cct),
    // 转入算法所有权，两个流游标从零开始等待范围定位。
    crypt(std::move(crypt)),
    enc_begin_skip(0),
    ofs(0),
    enc_ofs(0),
    end(0),
    encrypted_total_size(encrypted_total_size),
    has_compression(has_compression),
    cache(),
    y(y),
    // 接管按对象拼接顺序排列的分段信息。
    parts_len(std::move(parts_len)),
    part_keys(std::move(part_keys)),
    current_part_num(0)
{
  // 固定本次投影和缓存切块使用的两种步长。
  block_size = this->crypt->get_block_size();
  encrypted_block_size = this->crypt->get_encrypted_block_size();

  /**
   * Sanity check: when BOTH part_keys and parts_len are populated, they must
   * match in size. A mismatch indicates data corruption or a bug.
   *
   * When parts_len is empty (e.g., GET ?partNumber=N where CRYPT_PARTS is
   * intentionally skipped and the part object has no manifest), we can only
   * trust a single fallback part.
   */
  // 两张非空表长度不同就丢弃密钥表，保留长度用于识别段尾。
  if (!this->part_keys.empty() && !this->parts_len.empty() &&
      this->part_keys.size() != this->parts_len.size()) {
    ldpp_dout(dpp, 0) << "ERROR: part_keys.size()=" << this->part_keys.size()
                      << " != parts_len.size()=" << this->parts_len.size()
                      << " - possible data corruption" << dendl;
    this->part_keys.clear();
  }
  // 没有段长时只能确定单个指定分段的密钥，无法定位多次切换。
  if (this->parts_len.empty() && this->part_keys.size() > 1) {
    ldpp_dout(dpp, 0) << "ERROR: part_keys.size()=" << this->part_keys.size()
                      << " but parts_len is empty - cannot map part boundaries"
                      << dendl;
    this->part_keys.clear();
  }

  // Initialize with first part's key if multipart
  // 有可用记录就先装入首段编号和盐，范围读可在稍后跳段。
  if (!this->part_keys.empty()) {
    current_part_num = this->part_keys[0].first;
    this->crypt->set_part_number(current_part_num, this->part_keys[0].second);
  }
}

// 析构只回收成员，未消费的尾部须提前由 flush 送出。
RGWGetObj_BlockDecrypt::~RGWGetObj_BlockDecrypt() {
}

// 从对象清单汇总各分段的密文字节数，供范围映射和切段使用。
int RGWGetObj_BlockDecrypt::read_manifest_parts(const DoutPrefixProvider *dpp,
                                                const bufferlist& manifest_bl,
                                                std::vector<uint64_t>& parts_len)
{
  RGWObjManifest manifest;
  // 空清单不追加任何段长，仍按成功返回。
  if (manifest_bl.length()) {
    auto miter = manifest_bl.cbegin();
    try {
      // 必须先完整解码清单才能解释条带边界。
      decode(manifest, miter);
    } catch (buffer::error& err) {
      ldpp_dout(dpp, 0) << "ERROR: couldn't decode manifest" << dendl;
      // 清单解码失败时不能猜测分段长度。
      return -EIO;
    }
    RGWObjManifest::obj_iterator mi;
    // 按清单顺序逐条带累加，跨段时另起计数。
    for (mi = manifest.obj_begin(dpp); mi != manifest.obj_end(dpp); ++mi) {
      // 段内条带号回到零标志新分段开始。
      if (mi.get_cur_stripe() == 0) {
        parts_len.push_back(0);
      }
      // 条带大小已经包含存储格式的额外字节。
      parts_len.back() += mi.get_stripe_size();
    }
    for (size_t i = 0; i<parts_len.size(); i++) {
      ldpp_dout(dpp, 20) << "Manifest part " << i << ", size=" << parts_len[i] << dendl;
    }
  }
  return 0;
}

// 将客户端闭区间换成读盘闭区间，并记住解密后要裁掉的部分。
int RGWGetObj_BlockDecrypt::fixup_range(off_t& bl_ofs, off_t& bl_end) {
  off_t inp_ofs = bl_ofs;
  off_t inp_end = bl_end;

  // If compression is present, let the decompression filter remap the range
  // from plaintext to compressed domain first. We'll then map compressed -> encrypted.
  // 存在压缩时先让解压层确定所需压缩字节，再映射到密文。
  if (has_compression && next) {
    int r = next->fixup_range(bl_ofs, bl_end);
    // 下游范围计算失败就停止，不能用未转换的范围读取。
    if (r < 0) {
      return r;
    }
  }

  // Save the pre-encryption input offsets for filter state
  // 保存加密前的区间，后续裁剪要在这个坐标系中完成。
  off_t pre_enc_ofs = bl_ofs;
  off_t pre_enc_end = bl_end;

  // 分段内对齐到完整块，末端受分段长度或已知密文总长限制。
  auto range = project_encrypt_range(bl_ofs, bl_end, block_size,
                               encrypted_block_size, encrypted_total_size,
                               parts_len);

  // Initialize filter state from projection result.
  // ofs/end are plaintext-space offsets used by process().
  // 首块多读的前缀按解密后的字节计，只在第一次交付时跳过。
  enc_begin_skip = range.enc_begin_skip;
  // 游标退回块首，交付上限仍按加密前的流计算，有压缩时取压缩区间末字节。
  ofs = pre_enc_ofs - enc_begin_skip;
  end = pre_enc_end;
  // 密文游标从实际读盘位置起算，供后续与段长比较。
  enc_ofs = range.ofs;

  // 用投影结果覆盖调用方传入的两个边界。
  bl_ofs = range.ofs;
  bl_end = range.end;

  ldpp_dout(this->dpp, 20) << "fixup_range [" << inp_ofs << "," << inp_end
      << "] => [" << bl_ofs << "," << bl_end << "]"
      << " (block_size=" << block_size
      << ", encrypted_block_size=" << encrypted_block_size << ")" << dendl;

  // 无压缩时才在投影后向下游传递范围，避免同一层被调用两次。
  if (next && !has_compression)
    return next->fixup_range(bl_ofs, bl_end);

  return 0;
}

// 解密缓存头的一段连续密文，裁剪到请求范围后交给下游。
int RGWGetObj_BlockDecrypt::process(bufferlist& in, size_t part_ofs, size_t size)
{
  bufferlist data;
  // 输入从缓存头开始，算法按分段内明文位置重建向量。
  if (!crypt->decrypt(in, 0, size, data, part_ofs, y)) {
    // 本批解密失败时不消费缓存，之前已交给下游的分段不会回滚。
    return -ERR_INTERNAL_ERROR;
  }

  /**
   * data.length() is the decrypted (plaintext) size.
   * For GCM: data.length() < size (auth tags removed during decryption)
   * For CBC: data.length() == size (no overhead)
   */
  // 去标签后的实际长度决定明文推进量。
  off_t decrypted_size = data.length();

  off_t send_size = decrypted_size - enc_begin_skip;
  // 闭区间末端加一才是允许发送的首个越界位置。
  if (ofs + enc_begin_skip + send_size > end + 1) {
    send_size = end + 1 - ofs - enc_begin_skip;
  }
  // 仅转交有效切片，下游可继续解压或发送响应。
  int res = next->handle_data(data, enc_begin_skip, send_size);
  // 即使下游报错也会推进游标并移除输入，调用方不能原地重放该批。
  enc_begin_skip = 0;
  ofs += decrypted_size;  // Advance plaintext position
  enc_ofs += size;        // Advance encrypted position (for part boundary tracking)
  // 只移除已解密的密文前缀，保留后续分段的数据。
  in.splice(0, size);     // Remove encrypted data from input buffer
  return res;
}

// 从对象累计位置找出当前分段，逐段消费缓存已覆盖的段尾。
int RGWGetObj_BlockDecrypt::process_part_boundaries(size_t& plain_part_ofs_out) {
  // 用两种累计偏移分别扣除之前各段的密文和明文长度。
  size_t enc_part_ofs = enc_ofs;
  size_t plain_part_ofs = ofs;
  // 只有密钥表存在时才按真实编号切换密钥。
  const bool is_multipart = !part_keys.empty();
  uint32_t part_idx = 0;
  int res = 0;

  // 每轮对应一个存储分段，缓存可能一次跨越多个段尾。
  for (uint64_t part : parts_len) {
    // Get actual S3 part number + salt from the attribute (not calculated!)
    uint32_t this_part_num = 0;
    std::string_view this_salt;
    // 表下标代表拼接顺序，实际 S3 编号从记录中读取。
    if (is_multipart && part_idx < part_keys.size()) {
      this_part_num = part_keys[part_idx].first;
      this_salt = part_keys[part_idx].second;
    }

    // 已经越过或恰好到达该段末尾时只换算位置。
    if (enc_part_ofs >= part) {
      // Past this part entirely, skip to next
      enc_part_ofs -= part;
      // 每段单独扣除标签，短尾不能与下一段合并计算。
      plain_part_ofs -= encrypted_to_plaintext_size(part);
      part_idx++;
    // 当前缓存已覆盖剩余段长，可以连同短尾一次处理。
    } else if (enc_part_ofs + cache.length() >= part) {
      // Ensure cipher has correct part number
      // 范围读可能直接落在后面的分段，处理前先校正当前密钥。
      if (is_multipart && current_part_num != this_part_num) {
        current_part_num = this_part_num;
        crypt->set_part_number(current_part_num, this_salt);
      }

      // Data crosses part boundary - process up to boundary
      // 严格截到本段末尾，避免用本段向量处理下一段。
      size_t enc_bytes_this_part = part - enc_part_ofs;
      res = process(cache, plain_part_ofs, enc_bytes_this_part);
      // 任一段失败即返回，不再切换到下一段。
      if (res < 0) {
        return res;
      }

      // Move to next part
      // 消费完段尾后按下一条记录取编号与盐。
      part_idx++;
      uint32_t next_part_num = 0;
      std::string_view next_salt;
      if (is_multipart && part_idx < part_keys.size()) {
        next_part_num = part_keys[part_idx].first;
        next_salt = part_keys[part_idx].second;
      }
      // 仍有下一段且编号变化时提前恢复其工作密钥。
      if (is_multipart && part_idx < parts_len.size() && current_part_num != next_part_num) {
        current_part_num = next_part_num;
        crypt->set_part_number(current_part_num, next_salt);
      }

      // 新段的两个相对偏移都从零起算，对象累计位置由 process 维护。
      enc_part_ofs = 0;
      plain_part_ofs = 0;
    } else {
      // Ensure cipher has correct part number
      // 缓存尚未到达段尾，也要为稍后的整块解密选择正确分段。
      if (is_multipart && current_part_num != this_part_num) {
        current_part_num = this_part_num;
        crypt->set_part_number(current_part_num, this_salt);
      }
      // 后续分段尚未进入缓存，结束本次扫描。
      break;
    }
  }

  // 返回未消费数据在当前分段内的明文位置。
  plain_part_ofs_out = plain_part_ofs;
  return 0;
}

// 接收一次底层读取，先拆段再按密文块长处理余下数据。
int RGWGetObj_BlockDecrypt::handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) {
  ldpp_dout(this->dpp, 25) << "Decrypt " << bl_len << " bytes"
      << " (encrypted_block_size=" << encrypted_block_size << ")" << dendl;
  // 只追加回调指定的字节范围，接在上次留下的尾部之后。
  bl.begin(bl_ofs).copy(bl_len, cache);

  size_t plain_part_ofs;
  // 优先消费完整段尾，段尾可短于一个密文块。
  int res = process_part_boundaries(plain_part_ofs);
  // 切段过程中出现的认证或下游错误原样返回。
  if (res < 0) return res;

  // Process up to encrypted block boundaries
  // 对剩余密文向下取整，避免把暂时不足一块的数据当成终块。
  off_t aligned_size = (cache.length() / encrypted_block_size) * encrypted_block_size;
  if (aligned_size > 0) {
    // 以刚算出的段内位置解密整块，余量留在缓存。
    res = process(cache, plain_part_ofs, aligned_size);
  }
  return res;
}

/**
 * flush remainder of data to output
 */
// 输入结束后处理最后一个短块，再把结束信号传到下游。
int RGWGetObj_BlockDecrypt::flush() {
  ldpp_dout(this->dpp, 25) << "Decrypt flushing " << cache.length() << " bytes" << dendl;

  size_t plain_part_ofs;
  // 刷新前重新计算段内偏移，不能直接使用对象累计偏移。
  int res = process_part_boundaries(plain_part_ofs);
  if (res < 0) return res;

  // Flush remaining data (possibly unaligned final block)
  // 已知段尾已在上一步处理，结束信号允许解密没有段长记录的短尾。
  if (cache.length() > 0) {
    res = process(cache, plain_part_ofs, cache.length());
    // 尾块失败时跳过下游刷新，保留原错误。
    if (res < 0) return res;
  }

  // 即使没有剩余数据，也要让下游完成自己的缓存处理。
  return next ? next->flush() : 0;
}

// 绑定下游写入器并接管本次上传的加密实例。
RGWPutObj_BlockEncrypt::RGWPutObj_BlockEncrypt(const DoutPrefixProvider *dpp,
                                               CephContext* cct,
                                               rgw::sal::DataProcessor *next,
                                               std::unique_ptr<BlockCrypt> crypt,
                                               optional_yield y)
  : Pipe(next),
    dpp(dpp),
    cct(cct),
    crypt(std::move(crypt)),
    // 从已接管的算法读取明文块大小供后续切片对齐。
    block_size(this->crypt->get_block_size()),
    y(y)
{
}

// 拼接明文输入并逐批下送密文，空输入触发尾部刷新。
int RGWPutObj_BlockEncrypt::process(bufferlist&& data, uint64_t logical_offset)
{
  ldpp_dout(this->dpp, 25) << "Encrypt " << data.length() << " bytes" << dendl;

  // adjust logical offset to beginning of cached data
  // 新输入起点必须覆盖上轮缓存长度，回退后才是本批的流起点。
  ceph_assert(logical_offset >= cache.length());
  logical_offset -= cache.length();

  // 在接管数据前识别空输入，避免把移动后的空缓冲区误判为结束。
  const bool flush = (data.length() == 0);
  cache.claim_append(data);

  // 明文块长为二的幂，清掉低位即可留下完整块的总长度。
  uint64_t proc_size = cache.length() & ~(block_size - 1);
  // 结束时把最后不足一块的数据也交给算法。
  if (flush) {
    proc_size = cache.length();
  }
  // 尚未攒够整块时保留缓存，本轮不产生写入。
  if (proc_size > 0) {
    bufferlist in, out;
    // 先从缓存取走本批输入，加密失败不会自动放回。
    cache.splice(0, proc_size, &in);
    // 用回退后的明文位置生成向量，失败向操作层返回内部错误。
    if (!crypt->encrypt(in, 0, proc_size, out, logical_offset, y)) {
      return -ERR_INTERNAL_ERROR;
    }
    // For size-expanding ciphers (GCM), out.length() > proc_size
    // Use encrypted_offset for downstream writes, not plaintext logical_offset
    // 下游可接管密文，RADOS 写入器返回成功时仍可能有异步写在途。
    int r = Pipe::process(std::move(out), encrypted_offset);
    // 在检查错误前按返回时的剩余长度累加，下游取空缓冲区时偏移不会前进。
    encrypted_offset += out.length();
    // 下游拒绝本批时直接返回，不再传递结束信号。
    if (r < 0)
      return r;
  }

  // 尾部成功送出后再送空缓冲区，最终对象提交仍由外层处理器负责。
  if (flush) {
    /*replicate 0-sized handle_data*/
    return Pipe::process({}, encrypted_offset);
  }
  return 0;
}


// 为自动加密的等长格式生成可随对象保存的随机选择子。
std::string create_random_key_selector(CephContext * const cct) {
  char random[AES_256_KEYSIZE];
  // 按密钥长度填入随机字节，返回时保留内嵌零值。
  cct->random()->get_bytes(&random[0], sizeof(random));
  return std::string(random, sizeof(random));
}

// 这些枚举值按声明顺序索引加密字段名表。
typedef enum {
  // 客户算法字段决定是否进入 SSE-C 处理。
  X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM=0,
  // 客户密钥在请求中以 Base64 传输。
  X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY,
  // 摘要字段用于核对解码后的客户密钥。
  X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5,
  // 通用加密字段区分 KMS 和由 S3 管理的密钥。
  X_AMZ_SERVER_SIDE_ENCRYPTION,
  // KMS 标识指定后端使用的密钥。
  X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID,
  // 加密上下文在交给后端前需要规范化。
  X_AMZ_SERVER_SIDE_ENCRYPTION_CONTEXT,
  // 末项只用于核对表长，不能用于查表。
  X_AMZ_SERVER_SIDE_ENCRYPTION_LAST
} crypt_option_e;
// 封装请求属性表使用的字段名。
struct crypt_option_names {
  // 保存统一的小写名称，供表单与请求头共用。
  const std::string post_part_name;
};

// 字段名必须与上面的枚举一一对应。
static const crypt_option_names crypt_options[] = {
    {  "x-amz-server-side-encryption-customer-algorithm"},
    {        "x-amz-server-side-encryption-customer-key"},
    {    "x-amz-server-side-encryption-customer-key-md5"},
    {                     "x-amz-server-side-encryption"},
    {      "x-amz-server-side-encryption-aws-kms-key-id"},
    {             "x-amz-server-side-encryption-context"},
};

// 为请求状态中的加密属性提供按枚举查值和判断存在性的接口。
struct CryptAttributes {
  // 借用请求持有的映射，返回的视图依赖对应值的生命周期。
  meta_map_t &x_meta_map;

  // 直接读取请求解析及桶默认配置处理后的属性表。
  CryptAttributes(req_state *s)
    : x_meta_map(s->info.crypt_attribute_map) {
  }

  // 取字段值时缺项返回空视图，若需区分空值应另查是否存在。
  std::string_view get(crypt_option_e option)
  {
    // 编译时核对枚举数量，防止新增选项后漏填名称。
    static_assert(
	X_AMZ_SERVER_SIDE_ENCRYPTION_LAST == sizeof(crypt_options)/sizeof(*crypt_options),
	"Missing items in crypt_options");
    // 按字段名定位原值，不为缺失项插入默认记录。
    auto hdr { x_meta_map.find(crypt_options[option].post_part_name) };
    if (hdr != x_meta_map.end()) {
      return std::string_view(hdr->second);
    } else {
      return std::string_view();
    }
  }

  // 只判断字段是否出现，显式空字符串也算出现。
  bool exists(crypt_option_e option)
  {
    return x_meta_map.count(crypt_options[option].post_part_name) > 0;
  }
};

// 从本次请求缓存的桶属性中取出已保存的后端密钥标识。
std::string fetch_bucket_key_id(req_state *s)
{
  auto kek_iter = s->bucket_attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID);
  // 没有保存记录时用空串表示。
  if (kek_iter == s->bucket_attrs.end())
    return std::string();
  std::string a_key { kek_iter->second.to_str() };
  // early code appends a nul; pretend that didn't happen
  auto l { a_key.length() };
  // 兼容末尾带一个零终止符的历史标识。
  if (l > 0 && a_key[l-1] == '\0') {
    a_key.resize(--l);
  }
  return a_key;
}

// 用专门的返回值让调用者识别无法展开的模板。
const std::string cant_expand_key{ "\uFFFD" };
// 把桶标记和所有者标识代入后端密钥名模板。
std::string expand_key_name(req_state *s, const std::string_view&t)
{
  std::string r;
  size_t i, j;
  // 每轮从上次消费的位置寻找下一个百分号。
  for (i = 0;;) {
    i = t.find('%', (j = i));
    // 先保留占位符前的普通文本，找不到占位符时复制全部余串。
    if (i != j) {
      if (i == std::string_view::npos)
        r.append( t.substr(j) );
      else
        r.append( t.substr(j, i-j) );
    }
    // 已复制模板尾部时结束扫描。
    if (i == std::string_view::npos) {
      break;
    }
    // 两个连续百分号只输出一个字面百分号。
    if (t[i+1] == '%') {
      r.append("%");
      i += 2;
      continue;
    }
    // 桶占位符取内部标记，避免仅凭可复用的桶名命名。
    if (t.compare(i+1, 9, "bucket_id") == 0) {
      r.append(s->bucket->get_marker());
      i += 10;
      continue;
    }
    // 所有者来自桶信息，可能是用户也可能是账户。
    if (t.compare(i+1, 8, "owner_id") == 0) {
      r.append(std::visit(fu2::overload(
          // 用户所有者使用其用户标识字段。
          [] (const rgw_user& user_id) -> const std::string& {
            return user_id.id;
          },
          // 账户所有者直接使用账户标识。
          [] (const rgw_account_id& account_id) -> const std::string& {
            return account_id;
          }), s->bucket->get_info().owner));
      i += 9;
      continue;
    }
    // 未识别的占位符使整份模板失效，不能使用已拼接的前缀。
    return cant_expand_key;
  }
  return r;
}

// 解析目标桶密钥名，必要时先在后端创建再保存桶属性。
static int get_sse_s3_bucket_key(req_state *s, optional_yield y,
                                 std::string &key_id)
{
  int res;
  std::string saved_key;

  // 以当前配置和桶身份计算本次应使用的密钥标识。
  key_id = expand_key_name(s, s->cct->_conf->rgw_crypt_sse_s3_key_template);

  // 模板无法展开时设置请求错误，停止后端操作。
  if (key_id == cant_expand_key) {
    ldpp_dout(s, 5) << "ERROR: unable to expand key_id " <<
      s->cct->_conf->rgw_crypt_sse_s3_key_template << " on bucket" << dendl;
    s->err.message = "Server side error - unable to expand key_id";
    return -EINVAL;
  }

  // 取出桶上次记录的标识，判断是否需要更新。
  saved_key = fetch_bucket_key_id(s);
  if (saved_key != "") {
    ldpp_dout(s, 5) << "Found KEK ID: " << key_id << dendl;
  }
  // 已保存标识与模板一致时跳过创建和写回。
  if (saved_key != key_id) {
    // 先请求后端创建密钥，失败时不改桶属性。
    res = create_sse_s3_bucket_key(s, key_id, y);
    if (res != 0) {
      return res;
    }
    bufferlist key_id_bl;
    // 桶属性只保存标识的原始字节。
    key_id_bl.append(key_id.c_str(), key_id.length());
    // 最多尝试十五轮属性合并，重试范围不包括后端创建。
    for (int count = 0; count < 15; ++count) {
      // 每轮从桶对象重新取属性，纳入刷新后可见的其他更新。
      rgw::sal::Attrs attrs = s->bucket->get_attrs();
      attrs[RGW_ATTR_BUCKET_ENCRYPTION_KEY_ID] = key_id_bl;
      // 通过存储层合并写回，等待时使用请求携带的协程上下文。
      res = s->bucket->merge_and_store_attrs(s, attrs, s->yield);
      // 仅将 -ECANCELED 视为更新冲突，其他结果直接结束写回循环。
      if (res != -ECANCELED) {
        break;
      }
      // 刷新结果覆盖写入结果，第十五次冲突后刷新成功也会返回零，未再确认写回。
      res = s->bucket->try_refresh_info(s, nullptr, s->yield);
      // 刷新失败时无法取得新的桶状态，停止重试。
      if (res != 0) {
        break;
      }
    }
    // 返回最后保留的错误，此处不撤销已创建的后端密钥。
    if (res != 0) {
      ldpp_dout(s, 5) << "ERROR: unable to save new key_id on bucket" << dendl;
      s->err.message = "Server side error - unable to save key_id";
      return res;
    }
  }
  return 0;
}


/**
 * Generate random salt for HMAC-based key derivation and store in attributes.
 */
// 生成本次写入的对象盐，同时提供给属性表和当前算法实例。
static std::string generate_gcm_salt(
    req_state* s,
    std::map<std::string, ceph::bufferlist>& attrs)
{
  std::string salt(AES_256_GCM_SALT_SIZE, '\0');
  // 由随机源填满固定长度，保存时不进行文本编码。
  s->cct->random()->get_bytes(salt.data(), AES_256_GCM_SALT_SIZE);
  set_attr(attrs, RGW_ATTR_CRYPT_SALT, salt);
  return salt;
}

/**
 * Store plaintext size for GCM objects (needed for size accounting).
 * Note: Only set when content_length is actually known (> 0).
 * For chunked uploads without x-amz-decoded-content-length, content_length
 * is 0 and we must NOT set ORIGINAL_SIZE here - it will be set later in
 * RGWPutObj::execute() after all data is processed.
 */
// 仅在请求长度能代表对象原始大小时预填长度属性。
static void set_gcm_plaintext_size(
    req_state* s,
    std::map<std::string, ceph::bufferlist>& attrs,
    bool is_copy)
{
  // 复制请求的正文长度不代表源对象大小，零或未知长度也跳过。
  if (s->content_length > 0 && !is_copy) {
    // 原始字节数以十进制文本写入，供读取时恢复。
    set_attr(attrs, RGW_ATTR_CRYPT_ORIGINAL_SIZE,
             std::to_string(s->content_length));
  }
}

/**
 * Retrieve and validate stored salt for HMAC-based key derivation.
 * Returns empty string on error (caller should return -EIO).
 */
// 从对象属性取回 GCM 盐，异常时填写请求错误并返回空串。
static std::string get_gcm_salt(
    const DoutPrefixProvider* dpp,
    req_state* s,
    const std::map<std::string, ceph::bufferlist>& attrs,
    std::string_view mode_name)
{
  std::string stored_salt = get_str_attribute(attrs, RGW_ATTR_CRYPT_SALT);
  // 缺失或为空表示无法还原写入时的派生输入。
  if (stored_salt.empty()) {
    ldpp_dout(dpp, 5) << "ERROR: " << mode_name << " decryption failed: "
                      << "salt attribute is missing" << dendl;
    s->err.message = "Object encryption metadata is corrupted.";
    return {};
  }
  // 长度不符也视为元数据损坏，不截断或重新生成。
  if (stored_salt.size() != AES_256_GCM_SALT_SIZE) {
    ldpp_dout(dpp, 5) << "ERROR: " << mode_name << " decryption failed: "
                      << "stored salt has invalid size " << stored_salt.size()
                      << " (expected " << AES_256_GCM_SALT_SIZE << ")" << dendl;
    s->err.message = "Object encryption metadata is corrupted.";
    return {};
  }
  return stored_salt;
}

// 尝试取得加密和压缩前的原始字节数，失败由调用者决定如何回退。
bool rgw_get_aead_original_size(const DoutPrefixProvider* dpp,
                                const std::map<std::string, bufferlist>& attrs,
                                uint64_t* original_size)
{
  // 未提供结果位置时不解析属性。
  if (!original_size) {
    return false;
  }

  const auto mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
  // 只有带认证标签的格式才使用这一原始长度属性。
  if (!is_aead_mode(mode)) {
    return false;
  }

  auto p = attrs.find(RGW_ATTR_CRYPT_ORIGINAL_SIZE);
  // 缺项表示原始长度未知，不能直接当作零字节。
  if (p == attrs.end()) {
    return false;
  }

  try {
    // 按十进制转换属性，只有转换返回后才写入输出。
    *original_size = std::stoull(p->second.to_str());
    return true;
  // 无法转换或越界时按需记录错误，并报告长度不可用。
  } catch (const std::exception& e) {
    if (dpp) {
      ldpp_dout(dpp, 0) << "ERROR: invalid RGW_ATTR_CRYPT_ORIGINAL_SIZE: "
                        << e.what() << dendl;
    }
    return false;
  }
}

// 计算去标签后的数据长度，若曾压缩仍是压缩流的长度。
bool rgw_get_aead_decrypted_size(const DoutPrefixProvider* dpp,
                                 const std::map<std::string, bufferlist>& attrs,
                                 uint64_t encrypted_size,
                                 uint64_t* decrypted_size)
{
  // 结果指针为空时无法交付换算值。
  if (!decrypted_size) {
    return false;
  }

  const auto mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
  // 等长模式无需走这套标签扣减规则。
  if (!is_aead_mode(mode)) {
    return false;
  }

  /* Try CRYPT_PARTS first (more accurate for multipart) */
  // 分段长度表能保留每段各自的短尾边界。
  if (auto i = attrs.find(RGW_ATTR_CRYPT_PARTS); i != attrs.end()) {
    std::vector<uint64_t> parts_len;
    try {
      auto iter = i->second.cbegin();
      using ceph::decode;
      // 把二进制属性解码成按拼接顺序排列的密文字节数。
      decode(parts_len, iter);
    } catch (const buffer::error&) {
      if (dpp) {
        ldpp_dout(dpp, 1) << "failed to decode RGW_ATTR_CRYPT_PARTS" << dendl;
      }
      // 解码失败时丢弃可能已填入的部分结果，改用总长估算。
      parts_len.clear();
    }
    // 只有非空表才能提供有效的逐段边界。
    if (!parts_len.empty()) {
      uint64_t total = 0;
      // 逐段扣除标签后累加，不能先合并各段再扣标签。
      for (uint64_t enc_part : parts_len) {
        total += aead_encrypted_to_plaintext_size(enc_part, dpp);
      }
      *decrypted_size = total;
      return true;
    }
  }

  /* Fallback: calculate from total encrypted size */
  // 无可用段表时按单条连续流换算，多个短尾可能导致估算偏差。
  *decrypted_size = aead_encrypted_to_plaintext_size(encrypted_size, dpp);
  if (dpp) {
    ldpp_dout(dpp, 20) << "AEAD: calculated decrypted size " << *decrypted_size
                       << " from encrypted " << encrypted_size << dendl;
  }
  return true;
}


/*
 * Write RGW_ATTR_CRYPT_PREFETCH_ALIGN for size-expanding ciphers
 * so cls/prefetch can compute on-disk read ranges from xattrs.
 */
// 保存预读所需的两种步长，使存储层能把逻辑范围映射成磁盘范围。
static void maybe_write_prefetch_align(
    BlockCrypt* block_crypt,
    std::map<std::string, ceph::bufferlist>& attrs)
{
  // 未创建算法实例时无法从实例获取步长。
  if (!block_crypt) return;
  size_t plain_bs = block_crypt->get_block_size();
  size_t enc_bs = block_crypt->get_encrypted_block_size();
  // 只有密文扩长才需要额外的预读对齐属性。
  if (enc_bs > plain_bs) {
    bufferlist bl;
    // 依次编码明文和密文块长，读取方按相同顺序解码。
    encode(static_cast<uint32_t>(plain_bs), bl);
    encode(static_cast<uint32_t>(enc_bs), bl);
    attrs[RGW_ATTR_CRYPT_PREFETCH_ALIGN] = std::move(bl);
  }
}

/*
 * a bucket can block sse-c writes through its encryption configuration.
 * reads of objects already encrypted with sse-c are still allowed.
 */
// 检查桶是否禁止使用客户密钥写入，分段上传入口也会单独调用。
int rgw_s3_check_sse_c_blocked(req_state* s)
{
  auto aiter = s->bucket_attrs.find(RGW_ATTR_BUCKET_ENCRYPTION_POLICY);
  // 未配置桶加密策略时本项检查放行。
  if (aiter == s->bucket_attrs.end()) {
    return 0;
  }

  RGWBucketEncryptionConfig conf;
  // 策略存在却无法解码时返回参数错误，不能按未配置处理。
  if (decode_bl(aiter->second, conf) < 0) {
    s->err.message = "Server side error - can't decode bucket_encryption_conf";
    return -EINVAL;
  }

  // 明确禁止 SSE-C 时设置拒绝原因并返回访问错误。
  if (conf.sse_c_blocked()) {
    ldpp_dout(s, 5) << "ERROR: sse-c is blocked on bucket " << s->bucket_name << dendl;
    s->err.message = "Server side encryption with customer provided keys is "
                     "blocked for this bucket.";
    return -EACCES;
  }
  return 0;
}

// 按请求的加密属性准备写入元数据、可选算法实例和成功响应头。
int rgw_s3_prepare_encrypt(req_state* s, optional_yield y,
                           std::map<std::string, ceph::bufferlist>& attrs,
                           std::unique_ptr<BlockCrypt>* block_crypt,
                           std::map<std::string, std::string>& crypt_http_responses,
                           uint32_t part_number)
{
  int res = 0;
  // 从请求状态读取已经合并的加密选项。
  CryptAttributes crypt_attributes { s };
  // 复制操作不能用请求正文长度预填目标对象大小。
  const bool is_copy = (s->op_type == RGW_OP_COPY_OBJ);
  // 清除先前响应字段，后续只填本次选中模式的结果。
  crypt_http_responses.clear();

  {
    // 先查客户算法字段，非空时优先进入 SSE-C 分支。
    std::string_view req_sse_ca =
        crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM);
    if (! req_sse_ca.empty()) {
      // 写入前检查桶是否允许客户密钥，拒绝时保留策略错误码。
      res = rgw_s3_check_sse_c_blocked(s);
      if (res < 0) {
        return res;
      }
      // S3 客户算法只接受 AES256，存储分块模式由服务端另选。
      if (req_sse_ca != "AES256") {
        ldpp_dout(s, 5) << "ERROR: Invalid value for header "
                         << "x-amz-server-side-encryption-customer-algorithm"
                         << dendl;
        s->err.message = "The requested encryption algorithm is not valid, must be AES256.";
        return -ERR_INVALID_ENCRYPTION_ALGORITHM;
      }
      // 配置要求安全传输时，在解码客户密钥前拒绝不安全的请求。
      if (s->cct->_conf->rgw_crypt_require_ssl &&
          !rgw_transport_is_secure(s->cct, *s->info.env)) {
        ldpp_dout(s, 5) << "ERROR: Insecure request, rgw_crypt_require_ssl is set" << dendl;
        return -ERR_INVALID_REQUEST;
      }

      std::string key_bin;
      try {
        // 将请求携带的 Base64 密钥还原为实际字节。
        key_bin = from_base64(
          crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY) );
      } catch (...) {
        ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_encrypt invalid encryption "
                         << "key which contains character that is not base64 encoded."
                         << dendl;
        // 解码失败时填写客户密钥错误，操作层据此生成响应。
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide an appropriate secret key.";
        return -EINVAL;
      }

      // 检查解码后的字节数，只有 32 字节才能用于 AES-256。
      if (key_bin.size() != AES_256_CBC::AES_256_KEYSIZE) {
        ldpp_dout(s, 5) << "ERROR: invalid encryption key size" << dendl;
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide an appropriate secret key.";
        return -EINVAL;
      }

      // 保存摘要的原始编码，成功时按原样回送。
      std::string_view keymd5 =
          crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5);

      std::string keymd5_bin;
      try {
        // 解码摘要以便与本地计算的二进制结果比较。
        keymd5_bin = from_base64(keymd5);
      } catch (...) {
        ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_encrypt invalid encryption key "
                         << "md5 which contains character that is not base64 encoded."
                         << dendl;
        // 无法解码的摘要单独报告，避免误报为密钥长度错误。
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide an appropriate secret key md5.";
        return -EINVAL;
      }

      // 比较前要求摘要恰好占一个 MD5 结果的长度。
      if (keymd5_bin.size() != CEPH_CRYPTO_MD5_DIGESTSIZE) {
        ldpp_dout(s, 5) << "ERROR: Invalid key md5 size" << dendl;
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide an appropriate secret key md5.";
        return -EINVAL;
      }

      // 按 SSE-C 协议校验客户密钥的传输一致性。
      MD5 key_hash;
      // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
      key_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
      unsigned char key_hash_res[CEPH_CRYPTO_MD5_DIGESTSIZE];
      // 摘要覆盖解码后的密钥字节，不能直接散列请求头文本。
      key_hash.Update(reinterpret_cast<const unsigned char*>(key_bin.c_str()), key_bin.size());
      key_hash.Final(key_hash_res);

      // 声明摘要与实际密钥不符时拒绝写入。
      if (memcmp(key_hash_res, keymd5_bin.c_str(), CEPH_CRYPTO_MD5_DIGESTSIZE) != 0) {
        ldpp_dout(s, 5) << "ERROR: Invalid key md5 hash" << dendl;
        s->err.message = "The calculated MD5 hash of the key did not match the hash that was provided.";
        return -EINVAL;
      }

      // 将核对过的二进制摘要写进待保存属性，供后续读取比对。
      set_attr(attrs, RGW_ATTR_CRYPT_KEYMD5, keymd5_bin);

      // Check config for encryption algorithm preference
      // 客户算法名相同，内部格式仍由网关的写入配置决定。
      const bool use_gcm = (s->cct->_conf->rgw_crypt_sse_algorithm == "aes-256-gcm");

      if (use_gcm) {
        // 存储模式标识让后续读取能区分带标签的客户密钥对象。
        set_attr(attrs, RGW_ATTR_CRYPT_MODE, "SSE-C-AES256-GCM");
        // 初始化分段上传不返回算法实例，直接记录两种预读步长。
        if (!block_crypt) {
          // multipart-init: write prefetch align from AEAD constants
          bufferlist align_bl;
          encode(static_cast<uint32_t>(AEAD_CHUNK_SIZE), align_bl);
          encode(static_cast<uint32_t>(AEAD_ENCRYPTED_CHUNK_SIZE), align_bl);
          attrs[RGW_ATTR_CRYPT_PREFETCH_ALIGN] = std::move(align_bl);
        }
        // 即使只准备上传元数据，也要为后续各分段保存统一的对象盐。
        std::string salt = generate_gcm_salt(s, attrs);
        // 有可信请求长度时预填原始大小。
        set_gcm_plaintext_size(s, attrs, is_copy);

        // 只有调用方需要实际处理数据时才创建工作实例。
        if (block_crypt) {
          auto gcm = std::unique_ptr<AES_256_GCM>(new AES_256_GCM(s, s->cct));
          // 装入刚保存的盐，失败时擦除解码密钥并返回输入输出错误。
          if (!gcm->set_salt(reinterpret_cast<const uint8_t*>(salt.c_str()), salt.size())) {
            ldpp_dout(s, 5) << "ERROR: SSE-C-AES256-GCM encryption failed: "
                             << "could not initialize salt" << dendl;
            ::ceph::crypto::zeroize_for_security(key_bin.data(), key_bin.length());
            return -EIO;
          }
          // Derive encryption key from user key + object identity
          // 使用目标桶标记和对象名派生客户密钥模式的对象密钥。
          if (!gcm->derive_object_key(
                  reinterpret_cast<const uint8_t*>(key_bin.c_str()),
                  AES_256_KEYSIZE,
                  s->bucket->get_marker(),
                  s->object->get_name(),
                  part_number)) {
            ldpp_dout(s, 5) << "ERROR: SSE-C-AES256-GCM key derivation failed for "
                             << s->bucket->get_name() << "/" << s->object->get_name() << dendl;
            s->err.message = "Failed to derive encryption key.";
            // 派生失败时清理输入副本，不把半初始化实例交给调用方。
            ::ceph::crypto::zeroize_for_security(key_bin.data(), key_bin.length());
            return -EIO;
          }
          // 将配置好的实例转交写过滤器的创建者。
          *block_crypt = std::move(gcm);
        }
      } else {
        // CBC 记录旧格式标识，不需要对象盐或标签步长。
        set_attr(attrs, RGW_ATTR_CRYPT_MODE, "SSE-C-AES256");
        if (block_crypt) {
          auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
          // 直接复制已核对的客户密钥供等长加密使用。
          aes->set_key(reinterpret_cast<const uint8_t*>(key_bin.c_str()), AES_256_KEYSIZE);
          *block_crypt = std::move(aes);
        }
      }

      // 有算法实例时从实际步长判断是否需要预读属性。
      if (block_crypt && *block_crypt)
        maybe_write_prefetch_align(block_crypt->get(), attrs);
      // 响应只回显算法与编码后的摘要，不回传客户密钥。
      crypt_http_responses["x-amz-server-side-encryption-customer-algorithm"] = "AES256";
      crypt_http_responses["x-amz-server-side-encryption-customer-key-MD5"] = std::string(keymd5);
      return 0;
    } else {
      // 未指定客户算法时仍需排查单独出现的客户密钥字段。
      std::string_view customer_key =
          crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY);
      // 孤立的非空密钥不能被静默忽略后改走默认模式。
      if (!customer_key.empty()) {
        ldpp_dout(s, 5) << "ERROR: SSE-C encryption request is missing the header "
                         << "x-amz-server-side-encryption-customer-algorithm"
                         << dendl;
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide a valid encryption algorithm.";
        return -EINVAL;
      }

      std::string_view customer_key_md5 =
          crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5);
      // 只有摘要而没有客户算法也属于不完整的请求。
      if (!customer_key_md5.empty()) {
        ldpp_dout(s, 5) << "ERROR: SSE-C encryption request is missing the header "
                         << "x-amz-server-side-encryption-customer-algorithm"
                         << dendl;
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide a valid encryption algorithm.";
        return -EINVAL;
      }
    }

    /* AMAZON server side encryption with KMS (key management service) */
    // 进入服务端管理密钥的分支，读取通用加密字段。
    std::string_view req_sse =
        crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION);
    // 按字段是否存在分流，显式空值不会触发自动加密回退。
    if (crypt_attributes.exists(X_AMZ_SERVER_SIDE_ENCRYPTION)) {

      // KMS 分支需要规范化上下文和指定的后端密钥标识。
      if (req_sse == "aws:kms") {
        // 开启传输保护要求时先检查请求环境。
        if (s->cct->_conf->rgw_crypt_require_ssl &&
            !rgw_transport_is_secure(s->cct, *s->info.env)) {
          ldpp_dout(s, 5) << "ERROR: insecure request, rgw_crypt_require_ssl is set" << dendl;
          return -ERR_INVALID_REQUEST;
        }

        // 上下文可为空，规范化时会补入目标资源标识。
        std::string_view context =
          crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_CONTEXT);
        std::string cooked_context;
        // 普通 PUT 在 execute 内校验上下文，失败经 op_ret 回包，尚未检查密钥标识或调用 KMS。
        if ((res = make_canonical_context(s, context, cooked_context)))
          return res;
        std::string_view key_id =
          crypt_attributes.get(X_AMZ_SERVER_SIDE_ENCRYPTION_AWS_KMS_KEY_ID);
        // 缺少密钥标识时无法选择后端密钥，返回参数错误。
        if (key_id.empty()) {
          ldpp_dout(s, 5) << "ERROR: not provide a valid key id" << dendl;
          s->err.message = "Server Side Encryption with KMS managed key requires "
            "HTTP header x-amz-server-side-encryption-aws-kms-key-id";
          return -EINVAL;
        }
        /* try to retrieve actual key */
        if (s->cct->_conf->rgw_crypt_s3_kms_backend == RGW_SSE_KMS_BACKEND_TESTING) {
          std::string key_selector = create_random_key_selector(s->cct);
          set_attr(attrs, RGW_ATTR_CRYPT_KEYSEL, key_selector);
        }
        // 将标识和规范化上下文放入后端取钥及后续恢复共用的属性表。
        set_attr(attrs, RGW_ATTR_CRYPT_KEYID, key_id);
        set_attr(attrs, RGW_ATTR_CRYPT_CONTEXT, cooked_context);
        std::string actual_key;
        // 新写入时 Vault 直接取钥，其他后端走可用缓存的密钥恢复流程。
        res = make_actual_key_from_kms(s, attrs, s->penv.kms_cache.get(), y, actual_key);
        // 后端失败时写明涉及的标识并保留原错误码。
        if (res != 0) {
          ldpp_dout(s, 5) << "ERROR: failed to retrieve actual key from key_id: " << key_id << dendl;
          s->err.message = "Failed to retrieve the actual key, kms-keyid: " + std::string(key_id);
          return res;
        }
        // 取钥成功仍需验证返回的是 32 字节密钥。
        if (actual_key.size() != AES_256_KEYSIZE) {
          ldpp_dout(s, 5) << "ERROR: key obtained from key_id:" <<
            key_id << " is not 256 bit size" << dendl;
          s->err.message = "KMS provided an invalid key for the given kms-keyid.";
          return -EINVAL;
        }

        // 用当前服务器配置决定新对象的内部格式。
        const bool use_gcm = (s->cct->_conf->rgw_crypt_sse_algorithm == "aes-256-gcm");

        if (use_gcm) {
          // 保存 KMS 专用模式，读取时据此选择对应的派生域。
          set_attr(attrs, RGW_ATTR_CRYPT_MODE, "SSE-KMS-GCM");
          // 仅初始化上传时也要提供预读所需的明密文步长。
          if (!block_crypt) {
            bufferlist align_bl;
            encode(static_cast<uint32_t>(AEAD_CHUNK_SIZE), align_bl);
            encode(static_cast<uint32_t>(AEAD_ENCRYPTED_CHUNK_SIZE), align_bl);
            attrs[RGW_ATTR_CRYPT_PREFETCH_ALIGN] = std::move(align_bl);
          }
          // 把随机盐放入目标属性，后续读取须使用相同的盐。
          std::string salt = generate_gcm_salt(s, attrs);
          // 原始长度仅在非复制且长度已知时可直接取自请求。
          set_gcm_plaintext_size(s, attrs, is_copy);

          // 不要求算法输出时跳过本地实例构造，保留已准备的属性。
          if (block_crypt) {
            // 用后端密钥、对象盐和初始分段号创建基础实例。
            auto aes = AES_256_GCM_create(s, s->cct,
                                           reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                                           AES_256_KEYSIZE,
                                           reinterpret_cast<const uint8_t*>(salt.c_str()),
                                           salt.size(),
                                           part_number);
            // 创建失败先擦除后端返回的密钥再上报错误。
            if (!aes) {
              ldpp_dout(s, 5) << "ERROR: Failed to create AES-256-GCM instance" << dendl;
              ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
              return -EIO;
            }
            auto* gcm = dynamic_cast<AES_256_GCM*>(aes.get());
            // 用 KMS 模式名和目标对象身份派生工作密钥，失败不转移实例。
            if (!gcm || !gcm->derive_object_key(
                    reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                    AES_256_KEYSIZE,
                    s->bucket->get_marker(),
                    s->object->get_name(),
                    part_number,
                    "SSE-KMS-GCM")) {
              ldpp_dout(s, 5) << "ERROR: SSE-KMS-GCM key derivation failed" << dendl;
              ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
              return -EIO;
            }
            // 只有派生成功的实例才能交给数据路径。
            *block_crypt = std::move(aes);
          }
        } else {
          // 等长 KMS 格式直接使用后端给出的数据密钥。
          set_attr(attrs, RGW_ATTR_CRYPT_MODE, "SSE-KMS");
          if (block_crypt) {
            auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
            // 复制密钥后实例可独立于临时取钥结果工作。
            aes->set_key(reinterpret_cast<const uint8_t*>(actual_key.c_str()), AES_256_KEYSIZE);
            *block_crypt = std::move(aes);
          }
        }
        // 两种成功路径都在构造响应前擦除后端密钥副本。
        ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());

        // HTTP 对外报告 KMS，内部的分块算法留在对象属性中。
        crypt_http_responses["x-amz-server-side-encryption"] = "aws:kms";
        // 有实例时检查是否需要写入标签扩长信息。
        if (block_crypt && *block_crypt)
          maybe_write_prefetch_align(block_crypt->get(), attrs);
        // 响应携带使用的密钥标识和规范化后的上下文。
        crypt_http_responses["x-amz-server-side-encryption-aws-kms-key-id"] = std::string(key_id);
        crypt_http_responses["x-amz-server-side-encryption-context"] = std::move(cooked_context);
        return 0;
      // 通用字段除已处理的 KMS 外只接受 AES256。
      } else if (req_sse != "AES256") {
        ldpp_dout(s, 5) << "ERROR: Invalid value for header x-amz-server-side-encryption"
                         << dendl;
        s->err.message = "Server Side Encryption with KMS managed key requires "
          "HTTP header x-amz-server-side-encryption : aws:kms or AES256";
        return -EINVAL;
      }

      // 此处的 SSE-S3 写入要求配置 Vault 后端。
      if (s->cct->_conf->rgw_crypt_sse_s3_backend != "vault") {
        s->err.message = "Request specifies Server Side Encryption "
            "but server configuration does not support this.";
        return -EINVAL;
      }

      ldpp_dout(s, 5) << "RGW_ATTR_BUCKET_ENCRYPTION ALGO: "
              <<  req_sse << dendl;
      // SSE-S3 从空上下文生成包含目标资源标识的默认上下文。
      std::string_view context = "";
      std::string cooked_context;
      // 规范化失败时尚未请求创建桶密钥。
      if ((res = make_canonical_context(s, context, cooked_context)))
        return res;

      std::string key_id;
      // 桶密钥准备返回非零时停止，已创建的后端密钥不会在这里撤销。
      res = get_sse_s3_bucket_key(s, y, key_id);
      if (res != 0) {
        return res;
      }

      // 先保存上下文和桶密钥标识，再由后端生成对象数据密钥。
      set_attr(attrs, RGW_ATTR_CRYPT_CONTEXT, cooked_context);
      set_attr(attrs, RGW_ATTR_CRYPT_KEYID, key_id);
      std::string actual_key;
      // 把当前对象属性交给 SSE-S3 后端，等待取钥结果。
      res = make_actual_key_from_sse_s3(s, attrs, y, actual_key);
      // 后端错误直接交回操作层，不继续选择算法。
      if (res != 0) {
        ldpp_dout(s, 5) << "ERROR: failed to retrieve actual key from key_id: " << key_id << dendl;
        s->err.message = "Failed to retrieve the actual key";
        return res;
      }
      // 拒绝不符合 AES-256 长度的后端结果。
      if (actual_key.size() != AES_256_KEYSIZE) {
        ldpp_dout(s, 5) << "ERROR: key obtained from key_id:" <<
                       key_id << " is not 256 bit size" << dendl;
        s->err.message = "SSE-S3 provided an invalid key for the given keyid.";
        return -EINVAL;
      }

      // SSE-S3 的协议值固定，内部仍可选择带标签格式。
      const bool use_gcm = (s->cct->_conf->rgw_crypt_sse_algorithm == "aes-256-gcm");

      if (use_gcm) {
        // 此模式标识在读取时对应桶管理的 GCM 密钥。
        set_attr(attrs, RGW_ATTR_CRYPT_MODE, "AES256-GCM");
        // 缺少算法输出槽时由初始化路径直接填充预读对齐属性。
        if (!block_crypt) {
          bufferlist align_bl;
          encode(static_cast<uint32_t>(AEAD_CHUNK_SIZE), align_bl);
          encode(static_cast<uint32_t>(AEAD_ENCRYPTED_CHUNK_SIZE), align_bl);
          attrs[RGW_ATTR_CRYPT_PREFETCH_ALIGN] = std::move(align_bl);
        }
        // 为本对象保存独立的派生盐。
        std::string salt = generate_gcm_salt(s, attrs);
        // 复制请求跳过按正文长度填充目标大小的步骤。
        set_gcm_plaintext_size(s, attrs, is_copy);

        // 数据写入路径才需要持有实际加密实例。
        if (block_crypt) {
          // 用桶后端提供的数据密钥和刚记录的盐初始化 GCM。
          auto aes = AES_256_GCM_create(s, s->cct,
                                         reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                                         AES_256_KEYSIZE,
                                         reinterpret_cast<const uint8_t*>(salt.c_str()),
                                         salt.size(),
                                         part_number);
          // 创建失败时清理临时密钥，避免交出未配置的实例。
          if (!aes) {
            ldpp_dout(s, 5) << "ERROR: Failed to create AES-256-GCM instance" << dendl;
            ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
            return -EIO;
          }
          auto* gcm = dynamic_cast<AES_256_GCM*>(aes.get());
          // 按 SSE-S3 专用域绑定桶标记和对象名，派生失败返回输入输出错误。
          if (!gcm || !gcm->derive_object_key(
                  reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                  AES_256_KEYSIZE,
                  s->bucket->get_marker(),
                  s->object->get_name(),
                  part_number,
                  "AES256-GCM")) {
            ldpp_dout(s, 5) << "ERROR: AES256-GCM key derivation failed" << dendl;
            ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
            return -EIO;
          }
          // 交出工作实例，后续数据由写过滤器处理。
          *block_crypt = std::move(aes);
        }
      } else {
        // 等长 SSE-S3 对象以 AES256 作为存储模式。
        set_attr(attrs, RGW_ATTR_CRYPT_MODE, "AES256");
        if (block_crypt) {
          auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
          // CBC 直接装入后端数据密钥，无需另行派生对象密钥。
          aes->set_key(reinterpret_cast<const uint8_t*>(actual_key.c_str()), AES_256_KEYSIZE);
          *block_crypt = std::move(aes);
        }
      }
      // 算法已复制或派生所需内容，可以擦除取钥结果。
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());

      // 仅为实际扩长的实例补充预读步长。
      if (block_crypt && *block_crypt)
        maybe_write_prefetch_align(block_crypt->get(), attrs);
      // 对客户端只报告 AES256，不公开内部桶密钥标识。
      crypt_http_responses["x-amz-server-side-encryption"] = "AES256";

      return 0;
    // 没有显式通用加密字段且配置了默认密钥时尝试网关自动加密。
    } else if (s->cct->_conf->rgw_crypt_default_encryption_key != "") {
      std::string master_encryption_key;
      try {
        // 从网关配置解码主密钥，编码异常返回参数错误。
        master_encryption_key = from_base64(s->cct->_conf->rgw_crypt_default_encryption_key);
      } catch (...) {
        ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_encrypt invalid default encryption key "
                         << "which contains character that is not base64 encoded."
                         << dendl;
        s->err.message = "Requests specifying Server Side Encryption with Customer "
                         "provided keys must provide an appropriate secret key.";
        return -EINVAL;
      }

      // 解码成功但长度不符时返回成功且不创建过滤器。
      if (master_encryption_key.size() != 256 / 8) {
        ldpp_dout(s, 0) << "ERROR: failed to decode 'rgw crypt default encryption key' to 256 bit string" << dendl;
        /* not an error to return; missing encryption does not inhibit processing */
        return 0;
      }

      // 自动加密同样由配置选择新对象的分块格式。
      const bool use_gcm = (s->cct->_conf->rgw_crypt_sse_algorithm == "aes-256-gcm");

      if (use_gcm) {
        // 保存自动加密标识，读取时从网关配置恢复主密钥。
        set_attr(attrs, RGW_ATTR_CRYPT_MODE, "RGW-AUTO-GCM");
        // 只准备属性时直接编码明密文步长供后续预读使用。
        if (!block_crypt) {
          bufferlist align_bl;
          encode(static_cast<uint32_t>(AEAD_CHUNK_SIZE), align_bl);
          encode(static_cast<uint32_t>(AEAD_ENCRYPTED_CHUNK_SIZE), align_bl);
          attrs[RGW_ATTR_CRYPT_PREFETCH_ALIGN] = std::move(align_bl);
        }
        // GCM 路径保存对象盐，读取时由它重建工作密钥。
        std::string salt = generate_gcm_salt(s, attrs);
        // 避免把复制请求的正文大小当作原始对象长度。
        set_gcm_plaintext_size(s, attrs, is_copy);

        // 需要数据过滤器时才创建并配置本地实例。
        if (block_crypt) {
          auto gcm = std::unique_ptr<AES_256_GCM>(new AES_256_GCM(s, s->cct));
          // 必须成功装入属性中的同一份盐才能继续派生。
          if (!gcm->set_salt(reinterpret_cast<const uint8_t*>(salt.c_str()), salt.size())) {
            ldpp_dout(s, 5) << "ERROR: RGW-AUTO-GCM: could not initialize salt" << dendl;
            return -EIO;
          }

          // Derive encryption key using HMAC-SHA256 with context binding
          // Key = HMAC-SHA256(master_key, salt || "RGW-AUTO-GCM" || bucket_id || object)
          // 用默认主密钥和自动加密专用域绑定目标对象身份。
          if (!gcm->derive_object_key(
                  reinterpret_cast<const uint8_t*>(master_encryption_key.c_str()),
                  AES_256_KEYSIZE,
                  s->bucket->get_marker(),
                  s->object->get_name(),
                  part_number,
                  "RGW-AUTO-GCM")) {
            ldpp_dout(s, 5) << "ERROR: RGW-AUTO-GCM key derivation failed for "
                             << s->bucket->get_name() << "/" << s->object->get_name() << dendl;
            return -EIO;
          }
          // 成功派生后将实例所有权交给调用方。
          *block_crypt = std::move(gcm);
        }
      } else {
        // CBC mode: use AES-ECB key derivation (legacy approach)
        // CBC 路径生成随机选择子，读取时需从对象属性取回原值。
        std::string key_selector = create_random_key_selector(s->cct);
        set_attr(attrs, RGW_ATTR_CRYPT_KEYSEL, key_selector);

        uint8_t actual_key[AES_256_KEYSIZE];
        // 用主密钥对选择子做等长变换，结果用作本对象的 CBC 密钥。
        if (AES_256_ECB_encrypt(s, s->cct,
                                reinterpret_cast<const uint8_t*>(master_encryption_key.c_str()), AES_256_KEYSIZE,
                                reinterpret_cast<const uint8_t*>(key_selector.c_str()),
                                actual_key, AES_256_KEYSIZE) != true) {
          // 变换失败时清除栈上结果并中止写入准备。
          ::ceph::crypto::zeroize_for_security(actual_key, sizeof(actual_key));
          return -EIO;
        }

        // 仅在密钥计算成功后标记自动加密的等长格式。
        set_attr(attrs, RGW_ATTR_CRYPT_MODE, "RGW-AUTO");
        if (block_crypt) {
          auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
          // 将派生结果复制给可选的写入实例。
          aes->set_key(actual_key, AES_256_KEYSIZE);
          *block_crypt = std::move(aes);
        }
        // 不论调用者是否需要实例，都擦除临时数据密钥。
        ::ceph::crypto::zeroize_for_security(actual_key, sizeof(actual_key));
      }
      // 自动模式只补充必要的预读属性，不生成显式 SSE 响应字段。
      if (block_crypt && *block_crypt)
        maybe_write_prefetch_align(block_crypt->get(), attrs);
      return 0;
    }
  }
  // 没有适用的加密选项时允许操作继续，调用方按空实例跳过过滤器。
  return 0;
}


// 为 GCM 选择写入时绑定的对象身份，复制读取优先寻找源对象。
static void pick_gcm_identity(req_state* s,
                              bool copy_source,
                              const rgw_crypt_src_identity* src_identity,
                              std::string& bucket_id,
                              std::string& object_name)
{
  // 只有读取复制源时才考虑单独传入的源身份。
  if (copy_source) {
    // 显式身份完整时取源桶标记和源对象名参与派生。
    if (src_identity && src_identity->valid()) {
      bucket_id = std::string(src_identity->bucket_id);
      object_name = std::string(src_identity->object);
      return;
    }
    // 否则尝试从请求已经打开的源对象和所属桶取得身份。
    if (s->src_object && s->src_object->get_bucket()) {
      bucket_id = s->src_object->get_bucket()->get_marker();
      object_name = s->src_object->get_name();
      return;
    }
  }
  // 普通读取或没有可用源信息时使用请求当前指向的桶和对象。
  bucket_id = s->bucket->get_marker();
  object_name = s->object->get_name();
}

// 根据对象已有的存储模式恢复算法，供读取、复制源和后续分段上传使用。
int rgw_s3_prepare_decrypt(req_state* s, optional_yield y,
                           map<string, bufferlist>& attrs,
                           std::unique_ptr<BlockCrypt>* block_crypt,
                           std::map<std::string, std::string>* crypt_http_responses,
                           bool copy_source,
                           uint32_t part_number,
                           const rgw_crypt_src_identity* src_identity)
{
  int res = 0;
  // 读路径以对象属性为准，当前写入算法配置不会改变已有格式。
  std::string stored_mode = get_str_attribute(attrs, RGW_ATTR_CRYPT_MODE);
  ldpp_dout(s, 15) << "Encryption mode: " << stored_mode << dendl;

  // 通用加密请求头用于指定写入方式，客户密钥头另行解析。
  const char *req_sse = s->info.env->get("HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION", NULL);
  // GET 或 HEAD 只要携带通用加密字段就拒绝，即使值为空。
  if (nullptr != req_sse && (s->op == OP_GET || s->op == OP_HEAD)) {
    return -ERR_INVALID_REQUEST;
  }

  // 客户密钥的等长对象要求调用方重新提供写入时的密钥。
  if (stored_mode == "SSE-C-AES256") {
    // 若配置要求安全连接，在取客户密钥前检查传输环境。
    if (s->cct->_conf->rgw_crypt_require_ssl &&
        !rgw_transport_is_secure(s->cct, *s->info.env)) {
      ldpp_dout(s, 5) << "ERROR: Insecure request, rgw_crypt_require_ssl is set" << dendl;
      return -ERR_INVALID_REQUEST;
    }

    // 读取复制源时使用源专用字段，避免误用目标加密参数。
    const char *sse_c_algo_hdr = copy_source ? "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM" :
                                               "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM";
    const char *req_cust_alg = s->info.env->get(sse_c_algo_hdr, NULL);
    // 缺少算法字段时报告客户密钥参数不完整。
    if (nullptr == req_cust_alg)  {
      ldpp_dout(s, 5) << "ERROR: Request for SSE-C encrypted object missing "
                       << "x-amz-server-side-encryption-customer-algorithm"
                       << dendl;
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide a valid encryption algorithm.";
      return -EINVAL;
    } else if (strcmp(req_cust_alg, "AES256") != 0) {
      ldpp_dout(s, 5) << "ERROR: The requested encryption algorithm is not valid, must be AES256." << dendl;
      // 已给出算法但值不符时返回专门的算法错误。
      s->err.message = "The requested encryption algorithm is not valid, must be AES256.";
      return -ERR_INVALID_ENCRYPTION_ALGORITHM;
    }

    // 与算法字段一致，从同一组请求头选取密钥。
    const char *sse_c_key_hdr = copy_source ? "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY" :
                                              "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY";
    std::string key_bin;
    try {
      // 将请求文本还原为密钥字节，缺项按空值进入长度检查。
      key_bin = from_base64(s->info.env->get(sse_c_key_hdr, ""));
    } catch (...) {
      ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_decrypt invalid encryption key "
                       << "which contains character that is not base64 encoded."
                       << dendl;
      // 编码异常作为客户密钥参数错误返回。
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key.";
      return -EINVAL;
    }

    // CBC 实例只接受完整的 256 位密钥。
    if (key_bin.size() != AES_256_CBC::AES_256_KEYSIZE) {
      ldpp_dout(s, 5) << "ERROR: Invalid encryption key size" << dendl;
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key.";
      return -EINVAL;
    }

    // 摘要也必须取自对应的源或普通请求字段组。
    const char *sse_c_key_md5_hdr = copy_source ? "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5" :
                                                  "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5";
    std::string keymd5 = s->info.env->get(sse_c_key_md5_hdr, "");
    std::string keymd5_bin;
    try {
      // 原始编码留给响应，解码结果用于二进制比较。
      keymd5_bin = from_base64(keymd5);
    } catch (...) {
      ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_decrypt invalid encryption key md5 "
                       << "which contains character that is not base64 encoded."
                       << dendl;
      // 无法解码时在请求状态中标出摘要错误。
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key md5.";
      return -EINVAL;
    }

    // 比较固定长度摘要之前先排除空值和错误长度。
    if (keymd5_bin.size() != CEPH_CRYPTO_MD5_DIGESTSIZE) {
      ldpp_dout(s, 5) << "ERROR: Invalid key md5 size " << dendl;
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key md5.";
      return -EINVAL;
    }

    // 重新计算本次提供的密钥摘要，校验请求参数。
    MD5 key_hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    key_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    uint8_t key_hash_res[CEPH_CRYPTO_MD5_DIGESTSIZE];
    // 按密钥原始字节计算，保留内嵌零字节。
    key_hash.Update(reinterpret_cast<const unsigned char*>(key_bin.c_str()), key_bin.size());
    key_hash.Final(key_hash_res);

    // 请求摘要既要匹配本次密钥，也要匹配对象保存的摘要。
    if ((memcmp(key_hash_res, keymd5_bin.c_str(), CEPH_CRYPTO_MD5_DIGESTSIZE) != 0) ||
        (get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYMD5) != keymd5_bin)) {
      s->err.message = "The calculated MD5 hash of the key did not match the hash that was provided.";
      return -EINVAL;
    }
    // 两项检查均通过才把客户密钥装入 CBC 实例。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
    aes->set_key(reinterpret_cast<const uint8_t*>(key_bin.c_str()), AES_256_CBC::AES_256_KEYSIZE);
    // 仅需核验参数时调用者可省略实例输出。
    if (block_crypt) *block_crypt = std::move(aes);

    // 需要响应字段时返回客户算法和原始摘要文本。
    if (crypt_http_responses) {
      crypt_http_responses->emplace("x-amz-server-side-encryption-customer-algorithm", "AES256");
      crypt_http_responses->emplace("x-amz-server-side-encryption-customer-key-MD5", keymd5);
    }

    return 0;
  }

  // 带标签的客户密钥对象还需恢复对象盐和写入时的身份。
  if (stored_mode == "SSE-C-AES256-GCM") {
    // 在读取客户提供的敏感字段前执行配置要求的传输检查。
    if (s->cct->_conf->rgw_crypt_require_ssl &&
        !rgw_transport_is_secure(s->cct, *s->info.env)) {
      ldpp_dout(s, 5) << "ERROR: Insecure request, rgw_crypt_require_ssl is set" << dendl;
      return -ERR_INVALID_REQUEST;
    }

    // 复制源和目标可使用不同密钥，先选择源端算法字段。
    const char *sse_c_algo_hdr = copy_source ? "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM" :
                                               "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM";
    const char *req_cust_alg = s->info.env->get(sse_c_algo_hdr, NULL);
    // 缺少客户算法时不能仅凭存储模式补齐请求参数。
    if (nullptr == req_cust_alg)  {
      ldpp_dout(s, 5) << "ERROR: Request for SSE-C encrypted object missing "
                       << "x-amz-server-side-encryption-customer-algorithm"
                       << dendl;
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide a valid encryption algorithm.";
      return -EINVAL;
    } else if (strcmp(req_cust_alg, "AES256") != 0) {
      ldpp_dout(s, 5) << "ERROR: The requested encryption algorithm is not valid, must be AES256." << dendl;
      // 算法必须使用 S3 对外的 AES256 名称。
      s->err.message = "The requested encryption algorithm is not valid, must be AES256.";
      return -ERR_INVALID_ENCRYPTION_ALGORITHM;
    }

    // 按复制方向选择客户密钥所在字段。
    const char *sse_c_key_hdr = copy_source ? "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY" :
                                              "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY";
    std::string key_bin;
    try {
      // 解码的是客户输入密钥，后续还需由它派生对象密钥。
      key_bin = from_base64(s->info.env->get(sse_c_key_hdr, ""));
    } catch (...) {
      ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_decrypt invalid encryption key "
                       << "which contains character that is not base64 encoded."
                       << dendl;
      // 不能还原密钥字节时返回客户参数错误。
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key.";
      return -EINVAL;
    }

    // 派生前要求输入恰为 32 字节。
    if (key_bin.size() != AES_256_KEYSIZE) {
      ldpp_dout(s, 5) << "ERROR: Invalid encryption key size" << dendl;
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key.";
      return -EINVAL;
    }

    // 从与密钥对应的字段组读取摘要并保留回显文本。
    const char *sse_c_key_md5_hdr = copy_source ? "HTTP_X_AMZ_COPY_SOURCE_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5" :
                                                  "HTTP_X_AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5";
    std::string keymd5 = s->info.env->get(sse_c_key_md5_hdr, "");
    std::string keymd5_bin;
    try {
      // 还原请求携带的二进制摘要。
      keymd5_bin = from_base64(keymd5);
    } catch (...) {
      ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_decrypt invalid encryption key md5 "
                       << "which contains character that is not base64 encoded."
                       << dendl;
      // 无效编码在进行对象密钥派生前就会被拒绝。
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key md5.";
      return -EINVAL;
    }

    // 长度必须与本地摘要缓冲区一致。
    if (keymd5_bin.size() != CEPH_CRYPTO_MD5_DIGESTSIZE) {
      ldpp_dout(s, 5) << "ERROR: Invalid key md5 size " << dendl;
      s->err.message = "Requests specifying Server Side Encryption with Customer "
                       "provided keys must provide an appropriate secret key md5.";
      return -EINVAL;
    }

    // 客户密钥摘要检查与后续逐块标签认证分属两个阶段。
    MD5 key_hash;
    // Allow use of MD5 digest in FIPS mode for non-cryptographic purposes
    key_hash.SetFlags(EVP_MD_CTX_FLAG_NON_FIPS_ALLOW);
    uint8_t key_hash_res[CEPH_CRYPTO_MD5_DIGESTSIZE];
    // 摘要输入是客户密钥本身，不包含对象盐。
    key_hash.Update(reinterpret_cast<const unsigned char*>(key_bin.c_str()), key_bin.size());
    key_hash.Final(key_hash_res);

    // 同时核对本次输入和历史属性，任一不符都返回参数错误。
    if ((memcmp(key_hash_res, keymd5_bin.c_str(), CEPH_CRYPTO_MD5_DIGESTSIZE) != 0) ||
        (get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYMD5) != keymd5_bin)) {
      s->err.message = "The calculated MD5 hash of the key did not match the hash that was provided.";
      return -EINVAL;
    }

    // 对象盐缺失或损坏时无法重现写入密钥，返回输入输出错误。
    std::string stored_salt = get_gcm_salt(s, s, attrs, "SSE-C-AES256-GCM");
    if (stored_salt.empty()) return -EIO;

    auto gcm = std::make_unique<AES_256_GCM>(s, s->cct);
    // 装入已核对长度的存储盐，读取时不再随机生成。
    gcm->set_salt(reinterpret_cast<const uint8_t*>(stored_salt.c_str()),
                   stored_salt.size());
    // Re-derive encryption key from user key + object identity
    // For CopyObject, use the SOURCE object's identity (not destination)
    std::string bucket_id;
    std::string object_name;
    // 复制读取需要源身份，以复现写入时的派生参数。
    pick_gcm_identity(s, copy_source, src_identity, bucket_id, object_name);
    // 使用客户模式的默认派生域和调用方指定的分段编号。
    if (!gcm->derive_object_key(
            reinterpret_cast<const uint8_t*>(key_bin.c_str()),
            AES_256_KEYSIZE,
            bucket_id,
            object_name,
            part_number)) {
      ldpp_dout(s, 5) << "ERROR: SSE-C-AES256-GCM key derivation failed for "
                       << bucket_id << "/" << object_name << dendl;
      // 派生失败时设置请求错误，不交付实例。
      s->err.message = "Failed to derive decryption key.";
      return -EIO;
    }
    // 需要实际读写数据时接管已派生的实例。
    if (block_crypt) *block_crypt = std::move(gcm);

    // 响应仍使用客户算法和摘要，内部盐不作为响应头返回。
    if (crypt_http_responses) {
      crypt_http_responses->emplace("x-amz-server-side-encryption-customer-algorithm", "AES256");
      crypt_http_responses->emplace("x-amz-server-side-encryption-customer-key-MD5", keymd5);
    }

    return 0;
  }

  // 按 KMS 等长格式恢复后端数据密钥。
  if (stored_mode == "SSE-KMS") {
    // 配置要求安全传输时先拒绝不安全的读取。
    if (s->cct->_conf->rgw_crypt_require_ssl &&
        !rgw_transport_is_secure(s->cct, *s->info.env)) {
      ldpp_dout(s, 5) << "ERROR: Insecure request, rgw_crypt_require_ssl is set" << dendl;
      return -ERR_INVALID_REQUEST;
    }
    /* try to retrieve actual key */
    // 从对象属性取出原密钥标识，用于错误说明和成功响应。
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    std::string actual_key;

    // 使用已保存的属性和请求环境的缓存恢复数据密钥。
    res = reconstitute_actual_key_from_kms(s, attrs, s->penv.kms_cache.get(), y, actual_key);
    // 取钥失败时保留后端错误并补充密钥标识。
    if (res != 0) {
      ldpp_dout(s, 10) << "ERROR: failed to retrieve actual key from key_id: " << key_id << dendl;
      s->err.message = "Failed to retrieve the actual key, kms-keyid: " + key_id;
      return res;
    }
    // 后端返回的明文密钥必须满足 AES-256 长度。
    if (actual_key.size() != AES_256_KEYSIZE) {
      ldpp_dout(s, 0) << "ERROR: key obtained from key_id:" <<
          key_id << " is not 256 bit size" << dendl;
      s->err.message = "KMS provided an invalid key for the given kms-keyid.";
      return -EINVAL;
    }

    // CBC 实例直接使用恢复出的数据密钥。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
    aes->set_key(reinterpret_cast<const uint8_t*>(actual_key.c_str()), AES_256_KEYSIZE);
    // 复制完成后擦除临时密钥，再按需交付实例。
    ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
    if (block_crypt) *block_crypt = std::move(aes);

    // 有响应输出时报告 KMS 和对象保存的密钥标识。
    if (crypt_http_responses) {
      crypt_http_responses->emplace("x-amz-server-side-encryption", "aws:kms");
      crypt_http_responses->emplace("x-amz-server-side-encryption-aws-kms-key-id", key_id);
    }

    return 0;
  }

  // KMS 的 GCM 格式先恢复后端密钥，再派生对象工作密钥。
  if (stored_mode == "SSE-KMS-GCM") {
    // 不满足配置的传输要求时不发起后端请求。
    if (s->cct->_conf->rgw_crypt_require_ssl &&
        !rgw_transport_is_secure(s->cct, *s->info.env)) {
      ldpp_dout(s, 5) << "ERROR: Insecure request, rgw_crypt_require_ssl is set" << dendl;
      return -ERR_INVALID_REQUEST;
    }
    /* try to retrieve actual key */
    // 保存原密钥标识供错误消息和响应头使用。
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    std::string actual_key;
    // 传递本次请求的缓存与协程上下文恢复后端密钥。
    res = reconstitute_actual_key_from_kms(s, attrs, s->penv.kms_cache.get(), y, actual_key);
    // 后端失败时保留返回码，停止本地派生。
    if (res != 0) {
      ldpp_dout(s, 10) << "ERROR: failed to retrieve actual key from key_id: " << key_id << dendl;
      s->err.message = "Failed to retrieve the actual key, kms-keyid: " + key_id;
      return res;
    }
    // 校验实际密钥长度后才能作为派生输入。
    if (actual_key.size() != AES_256_KEYSIZE) {
      ldpp_dout(s, 0) << "ERROR: key obtained from key_id:" <<
          key_id << " is not 256 bit size" << dendl;
      s->err.message = "KMS provided an invalid key for the given kms-keyid.";
      return -EINVAL;
    }

    // 从对象属性恢复与写入时一致的盐。
    std::string stored_salt = get_gcm_salt(s, s, attrs, "SSE-KMS-GCM");
    // 盐校验失败时擦除已取得的后端密钥并上报元数据错误。
    if (stored_salt.empty()) {
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
      return -EIO;
    }

    // 用已有的盐和编号创建基础实例，不能生成新的盐。
    auto aes = AES_256_GCM_create(s, s->cct,
                                   reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                                   AES_256_KEYSIZE,
                                   reinterpret_cast<const uint8_t*>(stored_salt.c_str()),
                                   stored_salt.size(),
                                   part_number);
    // 构造失败时清除本地取钥结果后返回。
    if (!aes) {
      ldpp_dout(s, 5) << "ERROR: Failed to create AES-256-GCM instance for decryption" << dendl;
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
      return -EIO;
    }
    std::string bucket_id, object_name;
    // 优先选择实际被解密对象的身份，复制时可与目标不同。
    pick_gcm_identity(s, copy_source, src_identity, bucket_id, object_name);
    auto* gcm = dynamic_cast<AES_256_GCM*>(aes.get());
    // 使用写入端相同的 KMS 域派生，失败时清除临时密钥。
    if (!gcm || !gcm->derive_object_key(
            reinterpret_cast<const uint8_t*>(actual_key.c_str()),
            AES_256_KEYSIZE,
            bucket_id,
            object_name,
            part_number,
            "SSE-KMS-GCM")) {
      ldpp_dout(s, 5) << "ERROR: SSE-KMS-GCM key derivation failed" << dendl;
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
      return -EIO;
    }
    // 派生已完成，交付实例之前擦除后端密钥副本。
    ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
    if (block_crypt) *block_crypt = std::move(aes);

    // 成功响应使用外部 KMS 名称和原密钥标识。
    if (crypt_http_responses) {
      crypt_http_responses->emplace("x-amz-server-side-encryption", "aws:kms");
      crypt_http_responses->emplace("x-amz-server-side-encryption-aws-kms-key-id", key_id);
    }

    return 0;
  }

  // 自动加密的等长格式依赖配置主密钥和对象选择子。
  if (stored_mode == "RGW-AUTO") {
    std::string master_encryption_key;
    try {
      // 解码本地配置，编码错误通过请求状态报告。
      master_encryption_key = from_base64(std::string(s->cct->_conf->rgw_crypt_default_encryption_key));
    } catch (...) {
      ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_decrypt invalid default encryption key "
                       << "which contains character that is not base64 encoded."
                       << dendl;
      s->err.message = "The default encryption key is not valid base64.";
      return -EINVAL;
    }

    // 已加密对象必须取得正确长度的主密钥，不能像新写入那样跳过。
    if (master_encryption_key.size() != 256 / 8) {
      ldpp_dout(s, 0) << "ERROR: failed to decode 'rgw crypt default encryption key' to 256 bit string" << dendl;
      return -EIO;
    }
    // 从对象取回创建时随机生成的选择子。
    std::string attr_key_selector = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYSEL);
    // 选择子缺失或长度不对时无法重建数据密钥。
    if (attr_key_selector.size() != AES_256_CBC::AES_256_KEYSIZE) {
      ldpp_dout(s, 0) << "ERROR: missing or invalid " RGW_ATTR_CRYPT_KEYSEL << dendl;
      return -EIO;
    }
    uint8_t actual_key[AES_256_KEYSIZE];
    // 重复写入时的 ECB 加密操作来重现同一把 CBC 密钥。
    if (AES_256_ECB_encrypt(s, s->cct,
                            reinterpret_cast<const uint8_t*>(master_encryption_key.c_str()),
                            AES_256_KEYSIZE,
                            reinterpret_cast<const uint8_t*>(attr_key_selector.c_str()),
                            actual_key, AES_256_KEYSIZE) != true) {
      // 计算失败时清除可能已写入的临时结果。
      ::ceph::crypto::zeroize_for_security(actual_key, sizeof(actual_key));
      return -EIO;
    }
    // 把计算结果装入等长算法实例。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
    aes->set_key(actual_key, AES_256_KEYSIZE);
    // 擦除栈上的临时密钥，自动模式不填充协议响应头。
    ::ceph::crypto::zeroize_for_security(actual_key, sizeof(actual_key));
    if (block_crypt) *block_crypt = std::move(aes);
    return 0;
  }

  // 自动加密的 GCM 对象依赖主密钥、对象盐和写入身份。
  if (stored_mode == "RGW-AUTO-GCM") {
    std::string master_encryption_key;
    try {
      // 从当前配置恢复主密钥，解码异常返回参数错误。
      master_encryption_key = from_base64(std::string(s->cct->_conf->rgw_crypt_default_encryption_key));
    } catch (...) {
      ldpp_dout(s, 5) << "ERROR: rgw_s3_prepare_decrypt invalid default encryption key "
                       << "which contains character that is not base64 encoded."
                       << dendl;
      s->err.message = "The default encryption key is not valid base64.";
      return -EINVAL;
    }

    // 长度错误意味着不能还原已存对象的密钥。
    if (master_encryption_key.size() != 256 / 8) {
      ldpp_dout(s, 0) << "ERROR: failed to decode 'rgw crypt default encryption key' to 256 bit string" << dendl;
      return -EIO;
    }

    // 此格式要求有效的对象盐，无法用 CBC 选择子替代。
    std::string stored_salt = get_gcm_salt(s, s, attrs, "RGW-AUTO-GCM");
    if (stored_salt.empty()) return -EIO;

    auto gcm = std::make_unique<AES_256_GCM>(s, s->cct);
    // 将已验证的盐复制到新实例。
    gcm->set_salt(reinterpret_cast<const uint8_t*>(stored_salt.c_str()),
                   stored_salt.size());

    // Re-derive encryption key using HMAC-SHA256 with context binding
    // For CopyObject, use the SOURCE object's identity (not destination)
    std::string bucket_id;
    std::string object_name;
    // 确定派生使用的桶标记和对象名，支持源对象单独传入。
    pick_gcm_identity(s, copy_source, src_identity, bucket_id, object_name);

    // 沿用自动加密的专用域和分段号，派生失败时不输出算法。
    if (!gcm->derive_object_key(
            reinterpret_cast<const uint8_t*>(master_encryption_key.c_str()),
            AES_256_KEYSIZE,
            bucket_id,
            object_name,
            part_number,
            "RGW-AUTO-GCM")) {
      ldpp_dout(s, 5) << "ERROR: RGW-AUTO-GCM key derivation failed for "
                       << bucket_id << "/" << object_name << dendl;
      s->err.message = "Failed to derive decryption key.";
      return -EIO;
    }

    // 仅在调用方提供输出槽时移交实例。
    if (block_crypt) *block_crypt = std::move(gcm);
    return 0;
  }

  /* SSE-S3 */
  // 无后缀的 AES256 存储标识对应 SSE-S3 管理的等长对象。
  if (stored_mode == "AES256") {
    /* try to retrieve actual key */
    // 使用对象保存的密钥标识定位原后端信息。
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    std::string actual_key;
    // 由 SSE-S3 后端恢复该对象的数据密钥。
    res = reconstitute_actual_key_from_sse_s3(s, attrs, y, actual_key);
    // 后端失败时写入请求错误并原样返回错误码。
    if (res != 0) {
      ldpp_dout(s, 10) << "ERROR: failed to retrieve actual key" << dendl;
      s->err.message = "Failed to retrieve the actual key";
      return res;
    }
    // 不接受长度错误的后端密钥。
    if (actual_key.size() != AES_256_KEYSIZE) {
      ldpp_dout(s, 0) << "ERROR: key obtained " <<
          "is not 256 bit size" << dendl;
      s->err.message = "SSE-S3 provided an invalid key for the given keyid.";
      return -EINVAL;
    }

    // 等长模式将恢复的密钥直接复制给 CBC。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(s, s->cct));
    aes->set_key(reinterpret_cast<const uint8_t*>(actual_key.c_str()), AES_256_KEYSIZE);
    // 清除取钥缓冲区后再按需交付算法实例。
    ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
    if (block_crypt) *block_crypt = std::move(aes);

    // 对外仅报告 AES256，不返回桶密钥标识。
    if (crypt_http_responses) {
      crypt_http_responses->emplace("x-amz-server-side-encryption", "AES256");
    }

    return 0;
  }

  /* SSE-S3 with GCM */
  // 桶管理的 GCM 对象在后端恢复之后还需要对象级派生。
  if (stored_mode == "AES256-GCM") {
    /* try to retrieve actual key */
    // 取出写入时保存的标识，供定位后端密钥错误。
    std::string key_id = get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYID);
    std::string actual_key;
    // 根据对象已保存的属性向 SSE-S3 后端请求恢复。
    res = reconstitute_actual_key_from_sse_s3(s, attrs, y, actual_key);
    // 取钥失败时停止本次读取准备并返回后端错误。
    if (res != 0) {
      ldpp_dout(s, 10) << "ERROR: failed to retrieve actual key" << dendl;
      s->err.message = "Failed to retrieve the actual key";
      return res;
    }
    // 校验派生输入必须恰好为 256 位。
    if (actual_key.size() != AES_256_KEYSIZE) {
      ldpp_dout(s, 0) << "ERROR: key obtained " <<
          "is not 256 bit size" << dendl;
      s->err.message = "SSE-S3 provided an invalid key for the given keyid.";
      return -EINVAL;
    }

    // 对象盐是复现该对象密钥的必要属性。
    std::string stored_salt = get_gcm_salt(s, s, attrs, "AES256-GCM");
    // 无法取得有效盐时先清除已取回的密钥。
    if (stored_salt.empty()) {
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
      return -EIO;
    }

    // 使用原盐和请求分段号创建 GCM 实例。
    auto aes = AES_256_GCM_create(s, s->cct,
                                   reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                                   AES_256_KEYSIZE,
                                   reinterpret_cast<const uint8_t*>(stored_salt.c_str()),
                                   stored_salt.size(),
                                   part_number);
    // 创建失败时清除密钥并向操作层报告输入输出错误。
    if (!aes) {
      ldpp_dout(s, 5) << "ERROR: Failed to create AES-256-GCM instance for decryption" << dendl;
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
      return -EIO;
    }
    std::string bucket_id, object_name;
    // 按复制方向恢复写入端使用的对象身份。
    pick_gcm_identity(s, copy_source, src_identity, bucket_id, object_name);
    auto* gcm = dynamic_cast<AES_256_GCM*>(aes.get());
    // 通过 SSE-S3 的派生域重建工作密钥，失败时不再交付实例。
    if (!gcm || !gcm->derive_object_key(
            reinterpret_cast<const uint8_t*>(actual_key.c_str()),
            AES_256_KEYSIZE,
            bucket_id,
            object_name,
            part_number,
            "AES256-GCM")) {
      ldpp_dout(s, 5) << "ERROR: AES256-GCM key derivation failed" << dendl;
      ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
      return -EIO;
    }
    // 清理后端密钥副本后按需转移算法所有权。
    ::ceph::crypto::zeroize_for_security(actual_key.data(), actual_key.length());
    if (block_crypt) *block_crypt = std::move(aes);

    // HTTP 层仍按 SSE-S3 约定报告 AES256。
    if (crypt_http_responses) {
      crypt_http_responses->emplace("x-amz-server-side-encryption", "AES256");
    }

    return 0;
  }

  /*no decryption*/
  // 缺失和未知模式都返回零且不改输出，读过滤器工厂传入的空指针因而保持为空。
  return 0;
}

// 删除桶时判断保存的 SSE-S3 密钥是否可由本桶单独清理。
int rgw_remove_sse_s3_bucket_key(req_state *s, optional_yield y)
{
  int res;
  // 重新展开当前模板，与桶属性记录的实际标识核对。
  auto key_id { expand_key_name(s, s->cct->_conf->rgw_crypt_sse_s3_key_template) };
  auto saved_key { fetch_bucket_key_id(s) };
  size_t i;

  // 模板无效时返回参数错误，不向后端发出删除请求。
  if (key_id == cant_expand_key) {
    ldpp_dout(s, 5) << "ERROR: unable to expand key_id " <<
      s->cct->_conf->rgw_crypt_sse_s3_key_template << " on bucket" << dendl;
    s->err.message = "Server side error - unable to expand key_id";
    return -EINVAL;
  }

  // 未保存密钥标识时没有清理目标。
  if (saved_key == "") {
    return 0;
  } else if (saved_key != key_id) {
    ldpp_dout(s, 5) << "Found but will not delete strange KEK ID: " << saved_key << dendl;
    // 模板计算结果已经变化时保留历史密钥。
    return 0;
  }
  // 这里只在模板原文中查找 %bucket_id 子串，不检查它是否被双百分号转义。
  i = s->cct->_conf->rgw_crypt_sse_s3_key_template.find("%bucket_id");
  if (i == std::string_view::npos) {
    ldpp_dout(s, 5) << "Kept valid KEK ID: " << saved_key << dendl;
    return 0;
  }
  ldpp_dout(s, 5) << "Removing valid KEK ID: " << saved_key << dendl;
  // 只向后端提交已核对的标识，删除桶的调用者可继续处理清理错误。
  res = remove_sse_s3_bucket_key(s, saved_key, y);
  if (res != 0) {
    ldpp_dout(s, 0) << "ERROR: Unable to remove KEK ID: " << saved_key << " got " << res << dendl;
  }
  // 本层不重试，删桶操作会继续执行并用删桶结果覆盖此返回值。
  return res;
}

/*********************************************************************
*	"BOTTOM OF FILE"
*	I've left some commented out lines above.  They are there for
*	a reason, which I will explain.  The "canonical" json constructed
*	by the code above as a crypto context must take a json object and
*	turn it into a unique deterministic fixed form.  For most json
*	types this is easy.  The hardest problem that is handled above is
*	detailing with unicode strings; they must be turned into
*	NFC form and sorted in a fixed order.  Numbers, however,
*	are another story.  Json makes no distinction between integers
*	and floating point, and both types have their problems.
*	Integers can overflow, so very large numbers are a problem.
*	Floating point is even worse; not all floating point numbers
*	can be represented accurately in c++ data types, and there
*	are many quirks regarding how overflow, underflow, and loss
*	of significance are handled.
*
*	In this version of the code, I took the simplest answer, I
*	reject all numbers altogether.  This is not ideal, but it's
*	the only choice that is guaranteed to be future compatible.
*	AWS S3 does not guarantee to support numbers at all; but it
*	actually converts all numbers into strings right off.
*	This has the interesting property that 7 and 007 are different,
*	but that 007 and "007" are the same.  I would rather
*	treat numbers as a string of digits and have logic
*	to produce the "most compact" equivalent form.  This can
*	fix all the overflow/underflow problems, but it requires
*	fixing the json parser part, and I put that problem off.
*
*	The commented code above indicates places in this code that
*	will need to be revised depending on future work in this area.
*	Removing those comments makes that work harder.
*				February 25, 2021
*********************************************************************/

/*
 * Build an AES_256_GCM decrypt crypt from the salt in attrs and the
 * caller-supplied user key. Zeroizes user_key on every path.
 */
// 为无请求上下文的后台任务恢复 GCM 对象密钥，并负责擦除传入的密钥内容。
static int build_aead_decrypt_crypt(
    const DoutPrefixProvider* dpp, CephContext* cct,
    const rgw::sal::Attrs& attrs,
    std::string& user_key,
    const std::string& bucket_id,
    const std::string& object_name,
    const std::string& domain,
    std::unique_ptr<BlockCrypt>* block_crypt)
{
  // 成功和显式错误路径共用同一清理动作，修改的是调用方传入的字符串。
  auto cleanup = [&]() {
    ::ceph::crypto::zeroize_for_security(user_key.data(), user_key.length());
  };
  // 输入密钥长度错误按无效参数返回。
  if (user_key.size() != AES_256_KEYSIZE) {
    cleanup();
    ldpp_dout(dpp, 0) << "ERROR: " << domain << " key not 256 bits" << dendl;
    return -EINVAL;
  }
  // 从待处理的属性集读取盐，重加密时这里可以是新暂存的值。
  std::string salt = get_str_attribute(attrs, RGW_ATTR_CRYPT_SALT);
  // 盐缺失或长度不符按存储元数据错误返回。
  if (salt.size() != AES_256_GCM_SALT_SIZE) {
    cleanup();
    ldpp_dout(dpp, 0) << "ERROR: " << domain
        << " missing/invalid " RGW_ATTR_CRYPT_SALT << dendl;
    return -EIO;
  }
  // 先按零号创建对象级实例，分段切换留给数据过滤器。
  auto aes = AES_256_GCM_create(dpp, cct,
      reinterpret_cast<const uint8_t*>(user_key.c_str()), AES_256_KEYSIZE,
      reinterpret_cast<const uint8_t*>(salt.c_str()), salt.size(), 0);
  auto* gcm = dynamic_cast<AES_256_GCM*>(aes.get());
  // 生命周期转换传入桶的 bucket_id，派生时直接使用该值和对象名。
  if (!gcm || !gcm->derive_object_key(
          reinterpret_cast<const uint8_t*>(user_key.c_str()), AES_256_KEYSIZE,
          bucket_id, object_name, 0, domain)) {
    // 实例不匹配或派生失败时清空输入，但不交付实例。
    cleanup();
    ldpp_dout(dpp, 0) << "ERROR: " << domain << " key derivation failed" << dendl;
    return -EIO;
  }
  // 工作密钥已独立保存在实例中，移交之前擦除外部输入。
  cleanup();
  *block_crypt = std::move(aes);
  return 0;
}

// 生命周期任务没有客户端请求头，只能使用对象属性及服务端可恢复的密钥。
int rgw_prepare_decrypt_object(const DoutPrefixProvider* dpp,
                               CephContext* cct,
                               const rgw::sal::Attrs& attrs,
                               const std::string& bucket_id,
                               const std::string& object_name,
                               optional_yield y,
                               std::unique_ptr<BlockCrypt>* block_crypt)
{
  // 先释放原输出，未加密和失败路径都不留下旧实例。
  *block_crypt = nullptr;

  auto mode_iter = attrs.find(RGW_ATTR_CRYPT_MODE);
  // 未设置模式属性表示无需安装解密过滤器。
  if (mode_iter == attrs.end()) {
    return 0;
  }
  std::string mode = mode_iter->second.to_str();

  // 后台任务拿不到客户密钥，返回不支持让转换流程判断能否保留原布局复制。
  if (mode == "SSE-C-AES256" || mode == "SSE-C-AES256-GCM") {
    return -ENOTSUP;
  }

  // 按等长 KMS 格式从后端恢复数据密钥。
  if (mode == "SSE-KMS") {
    std::string actual_key;
    // 后端接口需要可写属性，复制一份以保留原对象元数据。
    auto mutable_attrs = attrs;
    // 此处没有请求级缓存，直接传空缓存并沿用后台任务的协程上下文。
    int r = reconstitute_actual_key_from_kms(dpp, mutable_attrs, nullptr, y, actual_key);
    // 取钥失败时直接返回后端状态。
    if (r != 0) {
      ldpp_dout(dpp, 10) << "ERROR: failed to retrieve KMS key" << dendl;
      return r;
    }
    // 错误长度的密钥先用零覆盖，再报告参数错误。
    if (actual_key.size() != AES_256_KEYSIZE) {
      ldpp_dout(dpp, 0) << "ERROR: KMS key is not 256 bits" << dendl;
      actual_key.replace(0, actual_key.length(), actual_key.length(), '\000');
      return -EINVAL;
    }
    // 为等长数据创建 CBC 实例并装入后端密钥。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(dpp, cct));
    aes->set_key(reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                 AES_256_KEYSIZE);
    // 覆盖临时字符串后把实例转交后台读写链。
    actual_key.replace(0, actual_key.length(), actual_key.length(), '\000');
    *block_crypt = std::move(aes);
    return 0;
  }

  // 自动等长格式需要用配置主密钥重新加密选择子。
  if (mode == "RGW-AUTO") {
    std::string master_encryption_key;
    // 所有显式退出路径都要擦除解码后的配置主密钥。
    auto wipe_master = [&]() {
      ::ceph::crypto::zeroize_for_security(
          master_encryption_key.data(), master_encryption_key.length());
    };
    try {
      // 从运行环境解码默认密钥，无需请求状态。
      master_encryption_key = from_base64(
          std::string(cct->_conf->rgw_crypt_default_encryption_key));
    } catch (...) {
      // 解码异常时清理可能已得到的内容并返回参数错误。
      wipe_master();
      ldpp_dout(dpp, 5) << "ERROR: invalid default encryption key" << dendl;
      return -EINVAL;
    }
    // 配置密钥长度不符也按无效参数处理。
    if (master_encryption_key.size() != 256 / 8) {
      wipe_master();
      ldpp_dout(dpp, 0) << "ERROR: default encryption key not 256 bits"
          << dendl;
      return -EINVAL;
    }
    // 选择子来自源属性，必须保留写入时的原始字节。
    std::string attr_key_selector =
        get_str_attribute(attrs, RGW_ATTR_CRYPT_KEYSEL);
    // 选择子缺失或长度异常时清理主密钥，报告元数据错误。
    if (attr_key_selector.size() != AES_256_CBC::AES_256_KEYSIZE) {
      wipe_master();
      ldpp_dout(dpp, 0) << "ERROR: missing or invalid "
          RGW_ATTR_CRYPT_KEYSEL << dendl;
      return -EIO;
    }
    uint8_t actual_key[AES_256_KEYSIZE];
    // 用配置主密钥重做写入时的变换，得到对象数据密钥。
    if (!AES_256_ECB_encrypt(dpp, cct,
            reinterpret_cast<const uint8_t*>(
                master_encryption_key.c_str()),
            AES_256_KEYSIZE,
            reinterpret_cast<const uint8_t*>(
                attr_key_selector.c_str()),
            actual_key, AES_256_KEYSIZE)) {
      // 变换失败时同时清理结果数组和主密钥。
      ::ceph::crypto::zeroize_for_security(actual_key, sizeof(actual_key));
      wipe_master();
      return -EIO;
    }
    // 将数据密钥复制进独立的 CBC 实例。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(dpp, cct));
    aes->set_key(actual_key, AES_256_KEYSIZE);
    // 移交实例前清除两份本地密钥材料。
    ::ceph::crypto::zeroize_for_security(actual_key, sizeof(actual_key));
    wipe_master();
    *block_crypt = std::move(aes);
    return 0;
  }

  // 桶管理的等长对象由 SSE-S3 后端提供数据密钥。
  if (mode == "AES256") {
    std::string actual_key;
    // 在属性副本上调用后端，避免改写后台任务持有的原属性。
    auto mutable_attrs = attrs;
    int r = reconstitute_actual_key_from_sse_s3(dpp, mutable_attrs, y, actual_key);
    // 后端无法恢复密钥时原样返回错误。
    if (r != 0) {
      ldpp_dout(dpp, 10) << "ERROR: failed to retrieve SSE-S3 key" << dendl;
      return r;
    }
    // 返回长度不匹配时先覆盖临时密钥再退出。
    if (actual_key.size() != AES_256_KEYSIZE) {
      ldpp_dout(dpp, 0) << "ERROR: SSE-S3 key is not 256 bits" << dendl;
      actual_key.replace(0, actual_key.length(), actual_key.length(), '\000');
      return -EINVAL;
    }
    // 已通过长度检查的密钥可直接装入等长算法。
    auto aes = std::unique_ptr<AES_256_CBC>(new AES_256_CBC(dpp, cct));
    aes->set_key(reinterpret_cast<const uint8_t*>(actual_key.c_str()),
                 AES_256_KEYSIZE);
    // 覆盖本地副本后再把实例写入输出槽。
    actual_key.replace(0, actual_key.length(), actual_key.length(), '\000');
    *block_crypt = std::move(aes);
    return 0;
  }

  // KMS 的带标签格式需要把后端密钥继续用于对象派生。
  if (mode == "SSE-KMS-GCM") {
    std::string actual_key;
    auto mutable_attrs = attrs;
    // 在属性副本上恢复密钥，后台调用不传请求缓存。
    int r = reconstitute_actual_key_from_kms(dpp, mutable_attrs, nullptr, y, actual_key);
    // 后端错误优先返回，不尝试用空密钥派生。
    if (r != 0) {
      ldpp_dout(dpp, 10) << "ERROR: failed to retrieve KMS key" << dendl;
      return r;
    }
    // 将输入密钥交给公共构造函数派生并擦除，域与前台写入保持一致。
    return build_aead_decrypt_crypt(dpp, cct, attrs, actual_key,
                                    bucket_id, object_name,
                                    "SSE-KMS-GCM", block_crypt);
  }

  // 桶管理的带标签对象从 SSE-S3 恢复派生输入。
  if (mode == "AES256-GCM") {
    std::string actual_key;
    auto mutable_attrs = attrs;
    // 后端使用可写副本，原属性仍供后续读取对象盐。
    int r = reconstitute_actual_key_from_sse_s3(dpp, mutable_attrs, y, actual_key);
    // 无法取得密钥时停止后台转换。
    if (r != 0) {
      ldpp_dout(dpp, 10) << "ERROR: failed to retrieve SSE-S3 key" << dendl;
      return r;
    }
    // 选择桶管理模式的域，避免与 KMS 对象的派生输入混用。
    return build_aead_decrypt_crypt(dpp, cct, attrs, actual_key,
                                    bucket_id, object_name,
                                    "AES256-GCM", block_crypt);
  }

  // 自动 GCM 模式直接以配置主密钥为派生输入。
  if (mode == "RGW-AUTO-GCM") {
    std::string master_encryption_key;
    try {
      // 解码配置值，密钥长度由公共构造函数检查。
      master_encryption_key = from_base64(
          std::string(cct->_conf->rgw_crypt_default_encryption_key));
    } catch (...) {
      // 解码失败也清除本地缓冲区后再报错。
      ::ceph::crypto::zeroize_for_security(
          master_encryption_key.data(), master_encryption_key.length());
      ldpp_dout(dpp, 5) << "ERROR: invalid default encryption key" << dendl;
      return -EINVAL;
    }
    // 公共构造函数负责使用原盐派生并清除主密钥副本。
    return build_aead_decrypt_crypt(dpp, cct, attrs, master_encryption_key,
                                    bucket_id, object_name,
                                    "RGW-AUTO-GCM", block_crypt);
  }

  // 模式属性存在却无法识别时明确返回不支持，防止后台任务按明文处理。
  return -ENOTSUP;
}

// 为生命周期原地改写准备目标算法，失败时撤销本次暂存的对象盐。
int rgw_prepare_reencrypt_object(const DoutPrefixProvider* dpp,
                                 CephContext* cct,
                                 rgw::sal::Attrs& dest_attrs,
                                 const std::string& bucket_id,
                                 const std::string& object_name,
                                 optional_yield y,
                                 std::unique_ptr<BlockCrypt>* block_crypt)
{
  // 清空旧算法，避免失败后仍沿用源实例。
  *block_crypt = nullptr;

  const std::string mode = get_str_attribute(dest_attrs, RGW_ATTR_CRYPT_MODE);
  // 目标未指定加密模式时无需安装写过滤器。
  if (mode.empty()) {
    return 0;
  }

  // 等长格式没有每次改写都要更新的对象盐，可复用密钥恢复流程。
  if (!is_aead_mode(mode)) {
    return rgw_prepare_decrypt_object(dpp, cct, dest_attrs,
                                      bucket_id, object_name,
                                      y, block_crypt);
  }

  /*
   * For AEAD, stage a fresh salt so that key derivation produces a
   * different per-object key on each re-encrypt. Without this, the
   * same key+salt would reuse GCM IVs across distinct plaintexts
   * (e.g., after recompression). Roll back on failure so dest_attrs
   * stays consistent with the on-disk state.
   */
  // 分别记录旧属性是否存在和原始内容，以便精确恢复空值或缺项。
  auto saved_iter = dest_attrs.find(RGW_ATTR_CRYPT_SALT);
  const bool had_salt = (saved_iter != dest_attrs.end());
  bufferlist saved_bl;
  if (had_salt) {
    // 保留原缓冲区引用，随后覆盖目标表项不会丢失旧值。
    saved_bl = saved_iter->second;
  }

  std::string salt(AES_256_GCM_SALT_SIZE, '\0');
  // 同一对象重新编码后可能从相同块号开始，使用新盐派生不同工作密钥。
  cct->random()->get_bytes(salt.data(), AES_256_GCM_SALT_SIZE);
  bufferlist new_salt_bl;
  new_salt_bl.append(salt);
  // 先把新盐写进内存中的目标属性，使恢复函数读到本次改写参数。
  dest_attrs[RGW_ATTR_CRYPT_SALT] = std::move(new_salt_bl);

  // 按目标属性重新构造算法，实际密文写入由外层任务执行。
  int r = rgw_prepare_decrypt_object(dpp, cct, dest_attrs,
                                     bucket_id, object_name,
                                     y, block_crypt);
  // 构造失败仅回滚本次目标属性修改，不涉及已落盘对象。
  if (r < 0) {
    if (had_salt) {
      // 原来有盐时恢复旧字节，包括原本为空的值。
      dest_attrs[RGW_ATTR_CRYPT_SALT] = std::move(saved_bl);
    } else {
      // 原来没有该属性时移除本次新增的表项。
      dest_attrs.erase(RGW_ATTR_CRYPT_SALT);
    }
  }
  // 成功时保留新盐供目标写入，失败则返回原构造错误。
  return r;
}

