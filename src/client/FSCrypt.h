
#if defined(__linux__)
#pragma once

#include "fscrypt_uapi.h"

#include "common/ceph_mutex.h"

#include <map>

#include <openssl/conf.h>
#include <openssl/evp.h>
#include <openssl/err.h>
#include <openssl/core_names.h>

// 每个 inode 的上下文携带 16 字节随机数，参与文件密钥派生。
#define FSCRYPT_FILE_NONCE_SIZE 16

// 主密钥标识符和文件密钥使用不同的派生用途字节。
#define HKDF_CONTEXT_KEY_IDENTIFIER 1
// 文件名和内容均走这一路，由上下文随机数区分 inode。
#define HKDF_CONTEXT_PER_FILE_ENC_KEY 2

// 文件逻辑偏移每 4096 字节切换一次加密块号。
#define FSCRYPT_BLOCK_SIZE 4096
// 右移 12 位将字节位置换算为块号。
#define FSCRYPT_BLOCK_BITS 12

// 读范围尾部按 16 字节对齐，粒度小于文件加密块。
#define FSCRYPT_DATA_ALIGNMENT 16

// fscrypt maxio_size cannot be INT_MAX as it is not a multiple of fscrypt
// block size. Set it to nearest fscrypt block without exceeding INT_MAX
// 将单次加密 I/O 上限向下取整到完整文件块。
#define FSCRYPT_MAXIO_SIZE fscrypt_block_start(INT_MAX)

// 将字节位置向上对齐到密码算法所需的边界。
static inline uint64_t fscrypt_align_ofs(uint64_t ofs) {
  return (ofs + FSCRYPT_DATA_ALIGNMENT - 1) & ~(FSCRYPT_DATA_ALIGNMENT - 1);
}

// 取低 12 位定位本块中要保留的首字节。
static inline int fscrypt_ofs_in_block(uint64_t pos) {
  return pos & (FSCRYPT_BLOCK_SIZE - 1);
}

// 按文件偏移计算用于初始化向量的块号，返回类型为 int。
static inline int fscrypt_block_from_ofs(uint64_t ofs) {
  return ofs >> FSCRYPT_BLOCK_BITS;
}

// 清除块内偏移，取得本次读解密所需的起点。
static inline uint64_t fscrypt_block_start(uint64_t ofs) {
  return ofs & ~(FSCRYPT_BLOCK_SIZE - 1);
}

// 向上取整到文件块边界，已对齐时保持原值。
static inline uint64_t fscrypt_next_block_start(uint64_t ofs) {
  return (ofs + FSCRYPT_BLOCK_SIZE - 1) & ~(FSCRYPT_BLOCK_SIZE - 1);
}

static inline std::string fscrypt_hex_str(const void *p, int len)
{
  if (!p) {
    return "<null>";
  }

  bufferlist bl;
  bl.append_hole(len);
  memcpy(bl.c_str(), p, len);
  std::stringstream ss;
  bl.hexdump(ss);
  return ss.str();
}

// 把二进制密文转成目录项可用的无填充文本，调用方还须为结尾零留空间。
int fscrypt_fname_armor(const char *src, int src_len,
                        char *result, int max_len);
// 按输入长度解码，成功返回二进制字节数，非法字符或空间不足返回负值。
int fscrypt_fname_unarmor(const char *src, int src_len,
                          char *result, int max_len);

// 以用途和可选随机数区分派生结果，返回写入字节数或负错误码。
int fscrypt_calc_hkdf(char hkdf_context,
                      const char *nonce, int nonce_len,
                      const char *salt, int salt_len,
                      const char *key, int key_len,
                      char *dest, int dest_len);


// 客户端用定长标识符关联策略和本地密钥表。
struct ceph_fscrypt_key_identifier {
  // 原始标识符允许含零字节，比较与序列化均使用完整长度。
  char raw[FSCRYPT_KEY_IDENTIFIER_SIZE];

  // 从已派生的字节初始化，长度必须完全匹配。
  int init(const char *k, int klen);
  // 只接受标识符类型的 Linux 密钥说明。
  int init(const struct fscrypt_key_specifier& k);

  // 从策略当前位置取出固定长度的标识符并推进游标。
  void decode(bufferlist::const_iterator& bl) {
    bl.copy(sizeof(raw), raw);
  }

  // 直接追加标识符字节，不另写字符串长度。
  void encode(bufferlist& bl) const {
    bl.append(raw, sizeof(raw));
  }

  // 为密钥表提供按原始字节的严格排序。
  bool operator<(const struct ceph_fscrypt_key_identifier& r) const;
};

std::ostream& operator<<(std::ostream& out, const ceph_fscrypt_key_identifier& kid);

// 保存一份主密钥及其可写入策略的标识符。
class FSCryptKey {
  // 复制调用者提供的密钥数据，替换时由处理器清零。
  bufferlist key;
  // 用于查表和回填添加密钥请求，不包含原始密钥字段。
  ceph_fscrypt_key_identifier identifier;
public:
  // 派生标识符成功后才保存输入密钥。
  int init(const char *k, int klen);

  // 使用已保存的主密钥派生指定长度的材料，成功返回零。
  int calc_hkdf(char ctx_indentifier,
                const char *nonce, int nonce_len,
                char *result, int result_len);

  // 借用对象内的标识符，供建表及 ioctl 回填使用。
  const ceph_fscrypt_key_identifier& get_identifier() const {
    return identifier;
  }

  // 返回可修改的缓冲区引用，供 reset 覆盖旧内容。
  bufferlist& get_key() { return key; }
};

// 处理器与编解码器可共同引用同一份主密钥。
using FSCryptKeyRef = std::shared_ptr<FSCryptKey>;

// 为不同模式的初始化向量提供统一存储上限。
#define FSCRYPT_MAX_IV_SIZE 32
// 结构视图负责填入块号，字节视图传给 OpenSSL。
union FSCryptIV {
  // 生成时先清空全部字节，算法按自身要求读取前缀。
  uint8_t raw[FSCRYPT_MAX_IV_SIZE];
  // 用固定布局组织初始化向量中的字段。
  struct {
    // 文件逻辑块号以小端存放，名称用零号块。
    ceph_le64 block_num;
    // 当前生成路径保持此区域为零，随机数用于派生密钥。
    uint8_t nonce[FSCRYPT_FILE_NONCE_SIZE];
  } u;
};

// 在 Linux 策略与 Ceph 属性封装之间转换公共字段。
struct FSCryptPolicy {
public:
  // 记录 fscrypt 策略版本，与外层封装版本独立。
  uint8_t version;
  // 文件内容编解码器据此选择算法。
  uint8_t contents_encryption_mode;
  // 目录项和符号链接目标按此模式处理。
  uint8_t filenames_encryption_mode;
  // 低位掩码决定名称补齐粒度。
  uint8_t flags;
  // 用于从客户端密钥表找到该策略所需的主密钥。
  ceph_fscrypt_key_identifier master_key_identifier;

  // 允许通过基类释放含随机数的派生上下文。
  virtual ~FSCryptPolicy() {}

  // 新设策略只检查版本与两种算法组合，此处不核验用户权限。
  bool is_supported_policy(fscrypt_policy_v2 policy) {
    // 旧版策略没有这里要求的第二版布局。
    if (policy.version != 2) {
      return false;
    }

    // 仅接受内容使用 XTS 且名称使用 CTS 的组合。
    if (policy.contents_encryption_mode != FSCRYPT_MODE_AES_256_XTS ||
	policy.filenames_encryption_mode != FSCRYPT_MODE_AES_256_CTS) {
      return false;
    }

    return true;
  }
  // 从已核准的策略复制公共字段，随机数另行生成。
  void init(const struct fscrypt_policy_v2& policy) {
    version = policy.version;
    contents_encryption_mode = policy.contents_encryption_mode;
    filenames_encryption_mode = policy.filenames_encryption_mode;
    flags = policy.flags;
    // 按固定长度复制标识符，不能按零结尾字符串处理。
    memcpy(master_key_identifier.raw, policy.master_key_identifier, sizeof(master_key_identifier.raw));
  }

  // 先拆开属性封装，再由同一个内部游标读取策略及派生字段。
  void decode(bufferlist::const_iterator& env_bl) {
    uint32_t v;

    // 消费外层版本号，当前实现没有据此选择解码分支。
    ceph::decode(v, env_bl);

    bufferlist _bl;
    // 取出带长度的内部载荷，后续读取限定在这段缓冲区内。
    ceph::decode(_bl, env_bl);

    auto bl = _bl.cbegin();

    // 依次恢复策略版本、内容模式、名称模式及标志。
    ceph::decode(version, bl);
    ceph::decode(contents_encryption_mode, bl);
    ceph::decode(filenames_encryption_mode, bl);
    ceph::decode(flags, bl);

    uint32_t __reserved;
    // 跳过保留的四字节，让游标对准标识符。
    ceph::decode(__reserved, bl);

    // 从载荷中读取主密钥索引，无须在属性中保存主密钥。
    master_key_identifier.decode(bl);

    // 派生上下文继续读取紧随标识符的随机数。
    decode_extra(bl);
  }

  // 纯策略没有扩展字段，保留空实现供上下文覆盖。
  virtual void decode_extra(bufferlist::const_iterator& bl) {}

  // 生成可存入 ceph.fscrypt.auth 的版本化载荷。
  void encode(bufferlist& env_bl) const {
    // 外层使用版本一，内部策略仍可为第二版。
    uint32_t v = 1;
    ceph::encode(v, env_bl);

    bufferlist bl;

    // 固定顺序编码四个单字节策略字段。
    ceph::encode(version, bl);
    ceph::encode(contents_encryption_mode, bl);
    ceph::encode(filenames_encryption_mode, bl);
    ceph::encode(flags, bl);

    // 保留位写零，以便解码时按固定偏移读取标识符。
    uint32_t __reserved = 0;
    ceph::encode(__reserved, bl);

    // 追加定长标识符后再交给派生类补充字段。
    master_key_identifier.encode(bl);

    // 上下文在载荷内部追加随机数，使其计入外层长度。
    encode_extra(bl);

    // 将整个内部缓冲区连同长度封入输出。
    ceph::encode(bl, env_bl);

  }

  // 仅序列化策略时不附加 inode 专属数据。
  virtual void encode_extra(bufferlist& bl) const {}

  // 用于比较重复设置的策略，先清零未参与比较的保留区域。
  void standardize(struct fscrypt_policy_v2 src, struct fscrypt_policy_v2 *dest) {
    memset(dest, 0, sizeof(struct fscrypt_policy_v2));

    // 只复制客户端识别的字段，使逐字节比较不受输入保留值影响。
    dest->version = src.version;
    dest->contents_encryption_mode = src.contents_encryption_mode;
    dest->filenames_encryption_mode = src.filenames_encryption_mode;
    dest->flags = src.flags;
    memcpy(dest->master_key_identifier, src.master_key_identifier, sizeof(src.master_key_identifier));
  }

  // 把当前策略导出为 Linux 第二版结构，不返回上下文随机数。
  void convert_to(struct fscrypt_policy_v2 *dest) {
    // 先将结构中没有对应内部字段的字节归零。
    memset(dest, 0, sizeof(struct fscrypt_policy_v2));

    dest->version = version;
    dest->contents_encryption_mode = contents_encryption_mode;
    dest->filenames_encryption_mode = filenames_encryption_mode;
    dest->flags = flags;
    // 导出标识符供调用者关联密钥。
    memcpy(dest->master_key_identifier, master_key_identifier.raw, sizeof(master_key_identifier.raw));
  }

  // 返回名称和链接目标补齐时使用的字节粒度。
  uint8_t get_filename_padding_bytes() const {
      // 仅提取填充位，其他策略标志不影响长度计算。
      uint8_t padding_bits = flags & FSCRYPT_POLICY_FLAGS_PAD_MASK;
      // 两位取值依次对应 4、8、16 或 32 字节。
      uint8_t padding_bytes = 4 << padding_bits;
      return padding_bytes;
  }
};

// 共享策略基类时保留扩展字段的虚函数分派。
using FSCryptPolicyRef = std::shared_ptr<FSCryptPolicy>;

// 在策略上增加 inode 专属随机数，以便重建文件密钥。
struct FSCryptContext : public FSCryptPolicy {
  // 借用客户端运行环境取得随机源。
  CephContext *cct;

  // 构造只绑定环境，随机数须由新建或解码路径填入。
  FSCryptContext(CephContext *_cct) : cct(_cct) {}

  // 同一 inode 的不同块复用此随机数。
  uint8_t nonce[FSCRYPT_FILE_NONCE_SIZE];

  // 从公共策略末尾继续取出固定长度的随机数。
  void decode_extra(bufferlist::const_iterator& bl) override {
    bl.copy(sizeof(nonce), (char *)nonce);
  }

  // 直接附加随机数字节，与解码端约定相同长度。
  void encode_extra(bufferlist& bl) const override {
    bl.append((char *)nonce, sizeof(nonce));
  }

  // 新建上下文时从运行环境取得独立随机数。
  void generate_new_nonce();
  // 用逻辑块号生成本次变换的初始化向量。
  void generate_iv(uint64_t block_num, FSCryptIV& iv) const;
};

// inode 与进行中的编解码操作可共享上下文。
using FSCryptContextRef = std::shared_ptr<FSCryptContext>;

// 名称和内容共用密钥派生及 OpenSSL 变换流程。
class FSCryptDenc {
protected:
  // 借用客户端环境记录算法调用错误。
  CephContext *cct;

  // 持有本次操作的算法策略和随机数。
  FSCryptContextRef ctx;
  // 留住主密钥对象，实际变换使用下方派生出的字节。
  FSCryptKeyRef master_key;

  // 按所选模式的密钥字节数分配派生结果。
  std::vector<char> key;
  // 每次指定块号后更新，随后传给密码上下文。
  FSCryptIV iv;

  // 模式选定后用于限定派生长度和检查输入密钥。
  int key_size = 0;
  // 记录模式声明的向量字节数，变换接口由算法确定读取长度。
  int iv_size = 0;

  // 保存按模式查得的算法指针。
  EVP_CIPHER *cipher;
  // 同一编解码器复用的可变运算状态，每次变换重新初始化。
  EVP_CIPHER_CTX *cipher_ctx;
  // CTS 模式通过此参数表选择密文窃取变体。
  std::vector<OSSL_PARAM> cipher_params;

  // 分别用随机数派生密钥、用块号生成向量。
  int calc_key(char ctx_identifier,
               int key_size,
               uint64_t block_num);

  // 按模式查找算法选项，表中没有该模式时返回假。
  bool do_setup_cipher(int encryption_mode);

public:
  // 创建本实例使用的 OpenSSL 运算上下文。
  FSCryptDenc(CephContext *_cct);
  // 释放运算上下文，支持经基类析构。
  virtual ~FSCryptDenc();

  // 子类决定读取策略中的名称模式还是内容模式。
  virtual bool setup_cipher() = 0;

  // 记录算法和后续初始化所需的参数列表。
  void init_cipher(EVP_CIPHER *cipher, std::vector<OSSL_PARAM> params);
  // 绑定上下文和主密钥后才选择算法。
  bool setup(const FSCryptContextRef& _ctx,
             FSCryptKeyRef& _master_key);

  // 名称没有文件内偏移，固定使用零号块生成向量。
  int calc_fname_key() {
    return calc_key(HKDF_CONTEXT_PER_FILE_ENC_KEY, key_size, 0);
  }

  // 数据路径传入文件逻辑块号，与条带映射后的对象号无关。
  int calc_fdata_key(uint64_t block_num) {
    return calc_key(HKDF_CONTEXT_PER_FILE_ENC_KEY, key_size, block_num);
  }

  // 解密成功返回实际明文字节数，输出空间由调用者保证。
  int decrypt(const char *in_data, int in_len,
              char *out_data, int out_len);
  // 加密成功返回密文字节数，算法调用失败返回负错误码。
  int encrypt(const char *in_data, int in_len,
              char *out_data, int out_len);
};

// 通过公共基类共享一次编解码所需状态。
using FSCryptDencRef = std::shared_ptr<FSCryptDenc>;

// 在二进制名称密文与可传给元数据服务的文本间转换。
class FSCryptFNameDenc : public FSCryptDenc {
public:
  // 沿用基类创建的运算上下文。
  FSCryptFNameDenc(CephContext *_cct) : FSCryptDenc(_cct) {}

  // 依据文件名模式选择算法，符号链接目标也走此路径。
  bool setup_cipher() override;

  // 长名把完整密文留在备用名中，force_alt 可要求短名也保留。
  int get_encrypted_fname(const std::string& plain, std::string *encrypted, std::string *alt_name, bool force_alt);
  // 优先解密备用名，否则从目录项文本恢复密文。
  int get_decrypted_fname(const std::string& b64enc, const std::string& alt_name, std::string *decrypted);

  // 将目标密文和两字节长度头一起转成文本。
  int get_encrypted_symlink(const std::string& plain, std::string *encrypted);
  // 从解码后的长度头获取待解密的目标字节数。
  int get_decrypted_symlink(const std::string& b64enc, std::string *decrypted);
private:
  // 根据策略补齐单个名称并受 NAME_MAX 限制。
  int get_encrypted_name_length(const int& plain_size) const;
  // 按路径上限给链接密文预留长度头空间。
  int get_encrypted_symlink_length(const int& plain_size) const;
};

// 共享已配置的名称编解码器，供同次名称包装复用。
using FSCryptFNameDencRef = std::shared_ptr<FSCryptFNameDenc>;

// 在条带映射前加密文件内容，在读回后按文件范围恢复明文。
class FSCryptFDataDenc : public FSCryptDenc {
public:
  // 构造时尚未指定本次操作的文件块号。
  FSCryptFDataDenc(CephContext *_cct) : FSCryptDenc(_cct) {}

  // 空洞按文件起始偏移和字节长度表示，调用者按偏移排序。
  using Segment = std::pair<uint64_t, uint64_t>;

  // 使用策略的内容模式配置文件数据变换。
  bool setup_cipher() override;

  // pos 是实际读取起点，off 和 len 指定最终保留的明文范围。
  int decrypt_bl(uint64_t off, uint64_t len, uint64_t pos, const std::vector<Segment>& holes, bufferlist *bl);
  // 要求起点按文件块对齐，尾部不足时会向输入追加零。
  int encrypt_bl(uint64_t off, uint64_t len, bufferlist& bl, bufferlist *encbl);
};

// 异步读完成时仍需引用提交前选好的数据编解码器。
using FSCryptFDataDencRef = std::shared_ptr<FSCryptFDataDenc>;

// 按打开记录跟踪使用某把密钥的 inode，供移除时检查忙状态。
class FSCryptDecryptedInodes {
  // 同一 inode 可重复出现，每次删除只抵消一次登记。
  std::list<ino_t> decrypted_inodes;
  // 此字段未参与当前忙状态判断，实际依据是列表是否为空。
  int open_inodes;

public:
  // 打开路径追加一次记录，不按 inode 号去重。
  void add_inode(ino_t inode) {
    decrypted_inodes.emplace_back(inode);
  }

  // 释放路径移除首个匹配项，找不到也返回成功。
  int del_inode(ino_t inode) {
    // 空列表无需搜索。
    if (decrypted_inodes.size() == 0)
      return 0;
    // 只删除本次匹配，保留同一文件其他打开记录。
    auto it = std::find(decrypted_inodes.begin(), decrypted_inodes.end(), inode);
    if (it != decrypted_inodes.end())
      decrypted_inodes.erase(it);
    return 0;
  }
  // 返回列表副本，调用方检查副本是否为空。
  std::list<ino_t> get_inodes() {
    return decrypted_inodes;
  }
};

// 处理器和打开关闭路径通过共享引用访问登记表。
using FSCryptDecryptedInodesRef = std::shared_ptr<FSCryptDecryptedInodes>;

// 每个标识符对应一个处理器，替换密钥时旧校验器仍可观察代次变化。
class FSCryptKeyHandler {
  // 锁协调 reset 与各读取方法，返回引用后不会继续持锁。
  ceph::shared_mutex lock = ceph::make_shared_mutex("FSCryptKeyHandler");
  // 默认负值表示尚未分配密钥表代次。
  int64_t epoch = -1;
  // 保存当前主密钥，彻底移除时置空。
  FSCryptKeyRef key;
  // 记录添加密钥的用户编号，供移除及状态查询使用。
  std::list<int> users;
public:
  // 默认构造尚未绑定主密钥。
  FSCryptKeyHandler() {}
  // 建表时同时指定初始代次与主密钥。
  FSCryptKeyHandler(int64_t epoch, FSCryptKeyRef k) : epoch(epoch), key(k) {}

  // 覆盖原密钥数据并替换代次和引用，调用前须有旧密钥。
  void reset(int64_t epoch, FSCryptKeyRef k);

  // 返回受共享锁保护的代次快照。
  int64_t get_epoch();
  // 记录仍在使用密钥的 inode，创建新表项时分配。
  FSCryptDecryptedInodesRef di;
  // 借出用户列表，方法本身不为调用者加锁。
  std::list<int>& get_users() { return users; }
  // 返回成员引用，后续使用不受方法内部共享锁保护。
  FSCryptKeyRef& get_key();
  // 借出登记表引用，调用方自行协调列表修改。
  FSCryptDecryptedInodesRef& get_di();
  // 区分可用与移除未完成，表项存在时也可能为假。
  bool present = false;
};

// 允许校验器在表项移除后继续持有处理器。
using FSCryptKeyHandlerRef = std::shared_ptr<FSCryptKeyHandler>;

// 每个 FSCrypt 实例按标识符维护本地密钥及用户登记。
class FSCryptKeyStore {
  // 借用环境记录用户增删情况。
  CephContext *cct;

  // 查表用共享锁，创建和移除用独占锁串行更新映射。
  ceph::shared_mutex lock = ceph::make_shared_mutex("FSCryptKeyStore");
  // 分配给新建或重置处理器的代次，其他表项保留原值。
  int64_t epoch = 0;
  // 键为派生标识符，值可在文件忙时保留到后续移除。
  std::map<ceph_fscrypt_key_identifier, FSCryptKeyHandlerRef> m;

  // 调用方已持表锁时查找，避免独占路径重复加锁。
  int _find(const struct ceph_fscrypt_key_identifier& id, FSCryptKeyHandlerRef& key);
public:
  // 构造空的客户端密钥表。
  FSCryptKeyStore(CephContext *_cct) : cct(_cct) {}

  // 检查保留字段和类型是否可识别，不验证密钥是否在表中。
  bool valid_key_spec(const struct fscrypt_key_specifier& k);
  // 返回说明类型对应的定长字节数，未知类型返回零。
  int master_key_spec_len(const struct fscrypt_key_specifier& spec);
  // 同一用户只登记一次，重复时返回已存在。
  int maybe_add_user(std::list<int>* users, int user);
  // 删除匹配用户，仍有用户时向参数写入状态位。
  int maybe_remove_user(struct fscrypt_remove_key_arg* arg, std::list<int>* users, int user);
  // 注册主密钥并向调用者返回新建或复用的处理器。
  int create(const char *k, int klen, FSCryptKeyHandlerRef& key, int user);
  // 按标识符查找，缺项返回负的 ENOKEY。
  int find(const struct ceph_fscrypt_key_identifier& id, FSCryptKeyHandlerRef& key);
  // 移除用户登记，结合剩余用户和文件占用决定是否清除密钥。
  int invalidate(struct fscrypt_remove_key_arg* id, int user);
};

// 为缓存记录建立时的密钥代次，供目录读取时复查。
struct FSCryptKeyValidator {
  // 保存创建校验器时传入的客户端环境。
  CephContext *cct;
  // 共享原处理器，避免删除映射后失去比较对象。
  FSCryptKeyHandlerRef handler;
  // 创建时取得的代次快照，不随处理器重置而改变。
  int64_t epoch;

  // 将处理器与当时观察到的代次绑定。
  FSCryptKeyValidator(CephContext *cct, FSCryptKeyHandlerRef& kh, int64_t e);

  // 只比较代次，不检查用户身份或 present 标志。
  bool is_valid() const;
};

// inode 可保留校验器供后续目录缓存判断。
using FSCryptKeyValidatorRef = std::shared_ptr<FSCryptKeyValidator>;


// 连接 inode 属性、本地密钥表和逐次创建的编解码器。
class FSCrypt {
  // 向新建上下文和编解码器传递客户端环境。
  CephContext *cct;

  // 管理本客户端通过密钥接口登记的主密钥。
  FSCryptKeyStore key_store;

  // 查得主密钥后调用工厂，成功时由外层接管返回的对象。
  FSCryptDenc *init_denc(const FSCryptContextRef& ctx, FSCryptKeyValidatorRef *kv,
                         std::function<FSCryptDenc *()> gen_denc);
public:
  // 创建客户端级密钥表，尚未加载任何 inode 策略。
  FSCrypt(CephContext *_cct) : cct(_cct), key_store(cct) {}

  // 从属性恢复上下文，空属性或缓冲区解码失败均返回空引用。
  FSCryptContextRef init_ctx(const std::vector<unsigned char>& fscrypt_auth);

  // 供 Client 的添加、移除、状态查询及锁定检查访问同一张表。
  FSCryptKeyStore& get_key_store() {
    return key_store;
  }

  // 可选回填代次校验器，calc_key 控制是否立即派生名称密钥。
  FSCryptFNameDencRef get_fname_denc(const FSCryptContextRef& ctx, FSCryptKeyValidatorRef *kv, bool calc_key);
  // 返回内容编解码器，实际块号在处理缓冲区时确定。
  FSCryptFDataDencRef get_fdata_denc(const FSCryptContextRef& ctx, FSCryptKeyValidatorRef *kv);

  // 同时返回编解码器和底层读范围，调用方另行处理文件末尾。
  void prepare_data_read(const FSCryptContextRef& ctx,
                         FSCryptKeyValidatorRef *kv,
                         uint64_t off,
                         uint64_t len,
                         uint64_t file_raw_size,
                         uint64_t *read_start,
                         uint64_t *read_len,
                         FSCryptFDataDencRef *denc);
};
#endif
