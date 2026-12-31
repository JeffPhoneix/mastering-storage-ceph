
// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab
/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2023 IBM
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */
#include "common/errno.h"
#include "common/safe_io.h"
#include "common/config.h"
#include "common/ceph_crypto.h"
#include "common/debug.h"
#include "include/ceph_assert.h"
#include "auth/Crypto.h"

#include "client/FSCrypt.h"

#include <openssl/conf.h>
#include <openssl/evp.h>
#include <openssl/err.h>
#include <openssl/core_names.h>

#include <string.h>
#include <shared_mutex>

#define dout_subsys ceph_subsys_client


#if defined(__linux__)
using ceph::crypto::HMACSHA512;
/*
 * base64 encode/decode.
 */

// 从 180 字节预算中扣除摘要长度，余下部分可保留原密文前缀。
#define CEPH_NOHASH_NAME_MAX (180 - CEPH_CRYPTO_SHA256_DIGESTSIZE)



/* FIXME: Use boost or similar library to roll your own
 * FIXME: this was copy pasted from common/armor.c with slight modification
 * as needed to use alternative translation table. Code can and should be
 * combined, but need to make sure we do it in a way that doesn't hurt
 * compiler optimizations in the general case.
 * Also relaxed decoding to make it compatible with the kernel client */
// 最后一个编码字符用逗号，避免斜杠在路径中被解释为分隔符。
static const char pem_key[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+,";

// 调用方已将索引限制在六位范围内，直接查表得到文本字符。
static int encode_bits(int c)
{
	return pem_key[c];
}

// 将单个输入字符还原为六位值，同时接受多种编码字母表。
static int decode_bits(char c)
{
	// 大写字母对应最前面的 26 个值。
	if (c >= 'A' && c <= 'Z')
		return c - 'A';
	// 小写字母从大写区间之后开始编号。
	if (c >= 'a' && c <= 'z')
		return c - 'a' + 26;
	// 十个数字占用编号 52 到 61。
	if (c >= '0' && c <= '9')
		return c - '0' + 52;
	// 加号与减号都可表示编号 62。
	if (c == '+' || c == '-')
		return 62;
	// 本地逗号、常规斜杠和下划线均映射为最后一个值。
	if (c == ',' || c == '/' || c == '_')
		return 63;
	// 填充符先按零参与拼接，是否结束由调用方按原字符位置判定。
	if (c == '=')
		return 0; /* just non-negative, please */
	// 其他字符无法表示六位值，交给整组解码逻辑报告非法输入。
	return -EINVAL;	
}

// 在输出区写入一个字节，只有成功时才前移调用者的游标。
static int set_str_val(char **pdst, const char *end, char c)
{
	// end 指向首个不可写位置，空间用完时返回范围错误。
	if (*pdst < end) {
		char *p = *pdst;
		*p = c;
		// 推进共享游标，使下一次写入紧接当前字节。
		(*pdst)++;
	} else
		return -ERANGE;

	return 0;
}

// 每三个二进制字节最多生成四个字符，末组不写等号填充。
static int b64_encode(char *dst, char * const dst_end, const char *src, const char *end)
{

        // 保存首地址，最终用指针差计算不含终止零的长度。
        char *orig_dst = dst;

// 编码和解码共用逐字节边界检查，任一次写满后再写都会直接返回错误。
#define SET_DST(c) do { \
	int __ret = set_str_val(&dst, dst_end, c); \
	if (__ret < 0) \
		return __ret; \
} while (0);

	// 逐组消费输入，末组可能只有一或两个字节。
	while (src < end) {
		unsigned char a;

		// 用无符号字节移位，首字符取最高六位。
		a = *src++;
		SET_DST(encode_bits(a >> 2));
		// 有第二字节时，用其高四位补足第一字节余下的两位。
		if (src < end) {
			unsigned char b;
			b = *src++;
			SET_DST(encode_bits(((a & 3) << 4) | (b >> 4)));
			// 有第三字节时，再拼出第三个字符并取最后六位。
			if (src < end) {
				unsigned char c;
				c = *src++;
				SET_DST(encode_bits(((b & 15) << 2) |
								(c >> 6)));
				SET_DST(encode_bits(c & 63));
			} else {
				// 末组只有两字节，剩下四位低端补零后输出第三个字符。
				SET_DST(encode_bits((b & 15) << 2));
			}
		} else {
			// 末组只有一字节，剩下两位低端补零后结束本组。
			SET_DST(encode_bits(((a & 3) << 4)));
		}
	}
	// 终止零不经过 SET_DST 检查，调用者须在编码正文之外留一字节。
	*dst = '\0';
	return (dst - orig_dst);
}

// 按组内位置读取字符，缺失的末组位置视作填充。
static char get_unarmor_src(const char *src, const char *end, int ofs)
{
  // 仍在输入范围内才读取真实字符。
  if (src + ofs < end) {
    return src[ofs];
  }
  // 用等号补足未显式填充的末组，供解码器判断输出长度。
  return '=';
}

// 将名称文本解码成二进制，返回字节数且不追加终止零。
int b64_decode(char *dst, char * const dst_end, const char *src, const char *end)
{
	// 只累计已完整解出的三字节组，尾组单独计数。
	int olen = 0;

	// 每轮尝试解出四个输入字符，遇填充就提前返回。
	while (src < end) {
		int a, b, c, d;

		// 仅在组首跳过换行，组内换行仍会被视作非法字符。
		if (src[0] == '\n') {
			src++;
			continue;
		}

		// 先读齐四个位置，缺少的字符由辅助函数补成等号。
		a = decode_bits(get_unarmor_src(src, end, 0));
		b = decode_bits(get_unarmor_src(src, end, 1));
		c = decode_bits(get_unarmor_src(src, end, 2));
		d = decode_bits(get_unarmor_src(src, end, 3));
		// 任一位置非法就拒绝本组，先前已经写出的组不会回滚。
		if (a < 0 || b < 0 || c < 0 || d < 0) {
			return -EINVAL;
                }

		// 前两个六位值拼出首字节，空间不足由宏立即返回。
		SET_DST((a << 2) | (b >> 4));
		// 第三位是填充时本组只贡献一个字节。
		if (get_unarmor_src(src, end, 2) == '=')
			return olen + 1;
		// 拼接第二个值的低四位和第三个值的高四位。
		SET_DST(((b & 15) << 4) | (c >> 2));
		// 第四位是填充时不再生成第三字节。
		if (get_unarmor_src(src, end, 3) == '=')
			return olen + 2;
		// 完整组用最后八位恢复第三字节。
		SET_DST(((c & 3) << 6) | d);
		// 完整组累计三个输出字节，输入游标前进四个字符。
		olen += 3;
		src += 4;
	}
	return olen;
}

// 计算完整的 HMAC 摘要，再按目标容量截取前缀。
static int calc_hmac_sha512(const char *key, int key_len,
                             const char *msg, int msg_len,
                             char *dest, int dest_len)
{
  char hash_sha512[CEPH_CRYPTO_HMACSHA512_DIGESTSIZE];

  // 用给定密钥初始化一次运算，消息按字节长度输入。
  HMACSHA512 hmac((const unsigned char *)key, key_len);
  hmac.Update((const unsigned char *)msg, msg_len);
  // 先将完整结果写入固定大小的中间缓冲区。
  hmac.Final((unsigned char *)hash_sha512);

  // 目标较短时仅复制需要的字节，单次最多返回一份摘要。
  auto len = std::min(dest_len, CEPH_CRYPTO_HMACSHA512_DIGESTSIZE);

  // 结果为二进制，复制长度也作为成功返回值。
  memcpy(dest, hash_sha512, len);

  return len;
}

#define SALT_LEN_DEFAULT 32

//no salt is used since master key is pseudorandom
//See kernel explaination for more:
//https://github.com/torvalds/linux/blob/66701750d5565c574af42bef0b789ce0203e3071/fs/crypto/hkdf.c#L41-L43
// 调用方未提供盐时使用这段固定的全零字节。
static char default_salt[SALT_LEN_DEFAULT] = { 0 };

// 提取阶段把盐用作 HMAC 密钥，输入密钥材料作为消息。
static int hkdf_extract(const char *_salt, int salt_len,
                         const char *ikm, int ikm_len,
                         char *dest, int dest_len) {
  const char *salt = _salt;
  // 空指针表示改用默认盐，同时替换长度。
  if (!_salt) {
    salt = default_salt;
    salt_len = SALT_LEN_DEFAULT;
  }

  // 返回实际提取字节数，供扩展阶段作为密钥长度。
  return calc_hmac_sha512(salt, salt_len, ikm, ikm_len, dest, dest_len);
}

// 将用途信息和轮次字节一起输入扩展阶段，当前模式至多需要一份摘要。
static int hkdf_expand(const char *data, int data_len,
                       const char *info, int info_len,
                       char *dest, int dest_len)
{
  int total_len = 0;

  char info_buf[info_len + 16];
  // 先复制固定信息，尾部留给本轮编号。
  memcpy(info_buf, info, info_len);

  // 输出指针固定在起点，不能据此假设支持多轮顺序拼接。
  char *p = dest;

  // 从编号一开始，按累计返回长度判断是否已达到请求量。
  for (char i = 1; total_len < dest_len; i++) {
    // 轮次紧随二进制信息，不能按字符串末尾定位。
    *(char *)(info_buf + info_len) =  i;

    // 以提取结果为密钥，最多请求剩余的目标字节数。
    int r = calc_hmac_sha512(data, data_len,
                         info_buf, info_len  + 1,
                         p, dest_len - total_len);
    // 负值直接传播，不把失败计入已派生长度。
    if (r < 0) {
      return r;
    }
    // 尚需输出却没有进展时返回参数错误，避免循环空转。
    if (r == 0) {
      return -EINVAL;
    }

    // 本轮只增加累计计数，当前调用的结果长度不超过 64 字节。
    total_len += r;
  }

  return total_len;
}

// 把名称文本和输出容量换成半开指针范围，保留底层解码错误。
int fscrypt_fname_unarmor(const char *src, int src_len,
                          char *result, int max_len)
{
  return b64_decode(result, result + max_len,
                    src, src + src_len);
}

// 按显式长度编码密文，输入中的零字节不会提前截断。
int fscrypt_fname_armor(const char *src, int src_len,
                        char *result, int max_len)
{
  return b64_encode(result, result + max_len,
                    src, src + src_len);
}

// 先提取主密钥材料，再结合 fscrypt 用途和可选随机数派生输出。
int fscrypt_calc_hkdf(char hkdf_context,
                      const char *nonce, int nonce_len,
                      const char *salt, int salt_len,
                      const char *key, int key_len,
                      char *dest, int dest_len)
{
  char extract_buf[CEPH_CRYPTO_HMACSHA512_DIGESTSIZE];
  // 用足一份摘要作为中间结果，与最终请求长度分开。
  int r = hkdf_extract(salt, salt_len,
                       key, key_len,
                       extract_buf, sizeof(extract_buf));
  // 提取失败时不再构造扩展输入。
  if (r < 0) {
    return r;
  }

  int extract_len = r;

//#define FSCRYPT_INFO_STR "fscrypt\x00\x01"
// 固定前缀包含内部零字节，末尾问号是用途占位符。
#define FSCRYPT_INFO_STR "fscrypt\x00?"

  char info_str[sizeof(FSCRYPT_INFO_STR) + nonce_len];

  // 只排除编译器追加的末尾零，保留前缀中的分隔零。
  int len = sizeof(FSCRYPT_INFO_STR) - 1;
  memcpy(info_str, FSCRYPT_INFO_STR, len);

  // 用单字节用途区分标识符和文件密钥。
  info_str[len - 1] = hkdf_context;

  // 文件密钥在用途之后附加随机数，标识符派生不带随机数。
  if (nonce && nonce_len) {
    memcpy(info_str + len, nonce, nonce_len);
    // 扩展阶段按累计的二进制长度取值。
    len += nonce_len;
  }

  // 按调用者指定的目标长度截取输出，返回实际派生字节数。
  r =  hkdf_expand(extract_buf, extract_len,
                   info_str, len,
                   dest, dest_len);

  return r;
}

static std::string hex_str(const void *p, int len)
{
  bufferlist bl;
  bl.append_hole(len);
  memcpy(bl.c_str(), p, len);
  std::stringstream ss;
  bl.hexdump(ss);
  return ss.str();
}

std::ostream& operator<<(std::ostream& out, const ceph_fscrypt_key_identifier& kid) {
  out << hex_str(kid.raw, sizeof(kid.raw));
  return out;
}

// 注册主密钥时先计算用于查表的固定长度标识符。
int FSCryptKey::init(const char *k, int klen) {
  // 标识符不带 inode 随机数，同一主密钥可命中已有表项。
  int r = fscrypt_calc_hkdf(HKDF_CONTEXT_KEY_IDENTIFIER,
                            nullptr, 0, /* nonce */
                            nullptr, 0, /* salt */
                            (const char *)k, klen,
                            identifier.raw, sizeof(identifier.raw));
  // 派生失败不复制原始密钥。
  if (r < 0) {
    return r;
  }

  // 自行持有密钥副本，使其生命周期独立于 ioctl 输入缓冲区。
  key.append_hole(klen);
  memcpy(key.c_str(), k, klen);

  return 0;
}

// 从保存的主密钥派生文件所需的字节，成功统一返回零。
int FSCryptKey::calc_hkdf(char ctx_identifier,
                          const char *nonce, int nonce_len,
                          char *result, int result_len) {
  // 传入用途和 inode 随机数，盐仍使用默认值。
  int r = fscrypt_calc_hkdf(ctx_identifier,
                            nonce, nonce_len, /* nonce */
                            nullptr, 0, /* salt */
                            (const char *)key.c_str(), key.length(),
                            result, result_len);
  // 只向上传递负错误码，成功字节数不作为本层返回值。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 从已有标识符字节初始化查表键，不在这里重新派生。
int ceph_fscrypt_key_identifier::init(const char *k, int klen) {
  // 长度必须完全一致，拒绝截断或补齐后的索引。
  if (klen != sizeof(raw)) {
    return -EINVAL;
  }
  // 按固定字节数复制，保留内部零值。
  memcpy(raw, k, klen);

  return 0;
}

// 从 Linux 联合体中提取第二版策略使用的标识符。
int ceph_fscrypt_key_identifier::init(const struct fscrypt_key_specifier& k) {
  // 即使通用长度检查认识描述符，这里也只接受标识符。
  if (k.type != FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER) {
    return -EINVAL;
  }

  // 选定正确的联合体成员后复用定长检查。
  return init((const char *)k.u.identifier, sizeof(k.u.identifier));
}

// 逐字节排序，让内容相同的标识符在映射中对应同一项。
bool ceph_fscrypt_key_identifier::operator<(const struct ceph_fscrypt_key_identifier& r) const {
  return (memcmp(raw, r.raw, sizeof(raw)) < 0);
}

// 由文件逻辑块号生成当前变换使用的初始化向量。
void FSCryptContext::generate_iv(uint64_t block_num, FSCryptIV& iv) const
{
  // 每轮清空整个联合体，避免遗留上次变换的字节。
  memset(&iv, 0, sizeof(iv));

  // memcpy(iv.u.nonce, nonce, FSCRYPT_FILE_NONCE_SIZE);
  // 只写入小端块号，inode 随机数已用于派生密钥。
  iv.u.block_num = block_num;
}

// 创建或继承策略时为新 inode 取得独立随机数。
void FSCryptContext::generate_new_nonce()
{
  // 从客户端随机源填满整个定长字段。
  cct->random()->get_bytes((char *)nonce, sizeof(nonce));
}

// 在处理器内替换密钥并更新缓存校验所依据的代次。
void FSCryptKeyHandler::reset(int64_t _epoch, FSCryptKeyRef k)
{
  // 创建和移除路径先持表锁再取处理器独占锁，阻止读取方法在更新中间进入。
  std::unique_lock wl{lock};

  // clear any previous crypto key with overwrite of 0s
  // 先覆盖旧对象内的主密钥字节，其他共享引用仍指向该对象。
  key->get_key().zero();
  // 记录新代次并换入新引用，彻底移除时传入空引用。
  epoch = _epoch;
  key = k;
}

// 取得可与缓存快照比较的代次值。
int64_t FSCryptKeyHandler::get_epoch()
{
  // 共享锁与 reset 互斥，返回的是锁内复制的数值。
  std::shared_lock rl{lock};
  return epoch;
}

// 取得主密钥成员的引用，调用者仍须处理空密钥。
FSCryptKeyRef& FSCryptKeyHandler::get_key()
{
  // 共享锁在返回时释放，不覆盖调用者后续复制或访问引用的过程。
  std::shared_lock rl{lock};
  return key;
}

// 借出处理器中的 inode 登记表引用。
FSCryptDecryptedInodesRef& FSCryptKeyHandler::get_di()
{
  // 此锁只覆盖取引用过程，不保护之后的列表增删。
  std::shared_lock rl{lock};
  return di;
}

//taken from fs/crypto/keyring.h
// 检查密钥说明的布局是否合法，不查询密钥表。
bool FSCryptKeyStore::valid_key_spec(const struct fscrypt_key_specifier& k)
{
  // 保留位非零时拒绝继续删除用户登记。
  if (k.__reserved)
    return false;
  // 只有能确定字段长度的类型才通过这一步。
  return master_key_spec_len(k) != 0;
}

//taken from fs/crypto/fscrypt_private.h
// 根据说明类型选择联合体中有效字段的字节数。
int FSCryptKeyStore::master_key_spec_len(const struct fscrypt_key_specifier& spec)
{
        switch (spec.type) {
        // 旧式描述符和新版标识符使用各自的固定长度。
        case FSCRYPT_KEY_SPEC_TYPE_DESCRIPTOR:
                return FSCRYPT_KEY_DESCRIPTOR_SIZE;
        case FSCRYPT_KEY_SPEC_TYPE_IDENTIFIER:
                return FSCRYPT_KEY_IDENTIFIER_SIZE;
        }
        // 未识别类型用零长度表示无效。
        return 0;
}



// 在表锁保护的创建路径中为同一用户保留一条登记。
int FSCryptKeyStore::maybe_add_user(std::list<int>* users, int user)
{
  ldout(cct, 10) << __FILE__ << ":" << __LINE__ << " user=" << user << dendl;

  // 在该密钥的用户列表中按编号查重。
  auto it = std::find(users->begin(), users->end(), user);
  // 重复添加交给创建路径转为成功，不再推进代次。
  if (it != users->end()) {
    ldout(cct, 10) << "maybe_add_user user already added!" << dendl;
    return -EEXIST;
  }
  
  ldout(cct, 10) << "maybe_add_user is not found!, adding" << dendl;
  // 首次出现的用户追加到现有列表。
  users->push_back(user);
  ldout(cct, 10) << "maybe_add_user size is now=" << users->size() << dendl;
  return 0;
}

// 撤销指定用户的登记并报告密钥是否还被其他用户持有。
int FSCryptKeyStore::maybe_remove_user(struct fscrypt_remove_key_arg* arg, std::list<int>* users, int user)
{
  ldout(cct, 10) << __FILE__ << ":" << __LINE__ << " user=" << user << dendl;
  // 保留参数中已有的状态位，后面按位追加移除结果。
  uint32_t status_flags = arg->removal_status_flags;

  // 说明无效时不改列表，返回值由 invalidate 继续处理。
  if (!valid_key_spec(arg->key_spec)) {
    return -EINVAL;
  }

  // 仅在找到该用户时删除，未命中也继续检查剩余人数。
  auto it = std::find(users->begin(), users->end(), user);
  if (it != users->end()) {
    users->erase(it);
  }

  // 列表非空时保留密钥，并通过状态位区别于彻底移除。
  if (users->size() != 0) {
    //set bits for removed for requested user
    status_flags |= FSCRYPT_KEY_REMOVAL_STATUS_FLAG_OTHER_USERS;
    arg->removal_status_flags = status_flags;
    // 内部错误码让上层提前结束移除流程，对外仍可返回成功。
    return -EUSERS;
  }

  return 0;
}

// 以派生标识符为索引注册用户，向 Client 返回可查询标识符的处理器。
int FSCryptKeyStore::create(const char *k, int klen, FSCryptKeyHandlerRef& key_handler, int user)
{
  // 先在表锁外构造独立的密钥对象。
  auto key = std::make_shared<FSCryptKey>();

  // 从原始字节计算标识符并保留密钥副本。
  int r = key->init(k, klen);
  // 初始化失败时映射及用户列表均未改变。
  if (r < 0) {
    return r;
  }
  // 独占表锁覆盖查重和发布，防止并发添加或移除交错修改同一项。
  std::unique_lock wl{lock};

  const auto& id = key->get_identifier();
  // 以派生标识符查找已有处理器，用户编号不参与索引。
  auto iter = m.find(id);
  // 命中时复用处理器，让旧校验器仍能观察到代次变化。
  if (iter != m.end()) {
    /* found a key handler entry, check that there is a key there */
    key_handler = iter->second;

    auto& users = key_handler->get_users();
    // 在已有登记中检查本次用户是否首次添加。
    r = maybe_add_user(&users, user);

    // 同一用户重复添加视为成功，保留原密钥和代次。
    if (r == -EEXIST) {
      return 0; //returns 0 regardless
    }
    // 新用户加入会替换密钥并推进代次，此分支未重新设置 present。
    key_handler->reset(++epoch, key);
  } else {
    // 首次建立表项时分配新代次并绑定主密钥。
    key_handler = std::make_shared<FSCryptKeyHandler>(++epoch, key);

    auto& users = key_handler->get_users();
    // 为新处理器登记首位用户。
    r = maybe_add_user(&users, user);
    // 若报告已登记则直接成功返回，不执行后续发布步骤。
    if (r == -EEXIST) {
      return 0; //returns 0 regardless
    }
    // 新表项显式标记为可用。
    key_handler->present = true;

    // 分配独立的 inode 登记表，供打开和释放路径跟踪使用情况。
    auto di = new FSCryptDecryptedInodes();
    key_handler->di = std::shared_ptr<FSCryptDecryptedInodes>((FSCryptDecryptedInodes *)di);
    // 完成初始化后才把处理器放入映射。
    m[id] = key_handler;
  }

  return 0;
}

// 在调用方持表锁的前提下按标识符取处理器。
int FSCryptKeyStore::_find(const struct ceph_fscrypt_key_identifier& id, FSCryptKeyHandlerRef& kh)
{
  auto iter = m.find(id);
  // 缺项返回 ENOKEY，此分支不改输出引用。
  if (iter == m.end()) {
    return -ENOKEY;
  }

  // 复制共享引用，离开表锁后处理器仍可被调用者持有。
  kh = iter->second;

  return 0;
}

// 对外提供带共享锁的查表入口。
int FSCryptKeyStore::find(const struct ceph_fscrypt_key_identifier& id, FSCryptKeyHandlerRef& kh)
{
  // 与创建及移除互斥，允许多个只读查找并行。
  std::shared_lock rl{lock};

  // 复用内部查找，表中仍有记录并不意味着 present 为真。
  return _find(id, kh);
}

// 先移除用户登记，再根据文件占用决定是否销毁表项。
int FSCryptKeyStore::invalidate(struct fscrypt_remove_key_arg* arg, int user)
{
  // 从查表到最终摘除期间独占映射，内部查找无需重复取锁。
  std::unique_lock rl{lock};

  ceph_fscrypt_key_identifier id;
  // 先从请求提取标识符，拒绝不支持的联合体类型。
  int r = id.init(arg->key_spec);
  // 标识符无效时尚未更改任何表项。
  if (r < 0) {
    return r;
  }

  FSCryptKeyHandlerRef kh;
  // 直接在已加锁的映射中寻找目标处理器。
  r = _find(id, kh);
  // 找不到密钥时把 ENOKEY 原样返回。
  if (r < 0) {
    return r;
  }

  auto& users = kh->get_users();
  // 撤销当前用户登记并取得剩余用户状态。
  r = maybe_remove_user(arg, &users, user);
  // 其他用户仍持有时保留现有代次和可用标志，以状态位报告结果。
  if (r == -EUSERS) {
    r = 0;
    goto out;
  }

  // 这里只对 EUSERS 提前退出，其他返回值也会走到清除可用标志这一步。
  kh->present = false;

  //do a final clean up
  // 登记表为空时才执行彻底清理，忙状态下仍保留处理器。
  if (!kh->present && kh->di->get_inodes().empty()) {
    // 覆盖旧密钥并递增代次，使持有旧代次的目录校验器失效。
    kh->reset(++epoch, nullptr);
    // 删除索引后新查找将失败，已有共享引用仍可持有处理器。
    m.erase(id);
  } else {
    // 尚有文件登记时返回成功并附加忙标志，此处不推进代次。
    r = 0;
    arg->removal_status_flags |= FSCRYPT_KEY_REMOVAL_STATUS_FLAG_FILES_BUSY;
  }

out:
  return r;
}

// 为后续目录缓存复查保留原处理器和创建时的代次。
FSCryptKeyValidator::FSCryptKeyValidator(CephContext *cct, FSCryptKeyHandlerRef& kh, int64_t e) : cct(cct), handler(kh), epoch(e) {
}

// 目录读取据此决定是否清除完整有序标志，单独改变 present 不会使代次失配。
bool FSCryptKeyValidator::is_valid() const {
  return (handler->get_epoch() == epoch);
}

// 每个编解码器单独申请运算上下文，算法在绑定策略后确定。
FSCryptDenc::FSCryptDenc(CephContext *_cct) : cct(_cct), cipher_ctx(EVP_CIPHER_CTX_new()) {}

// 保存查得的算法及其初始化参数，供每次变换复用。
void FSCryptDenc::init_cipher(EVP_CIPHER *_cipher, std::vector<OSSL_PARAM> params)
{
  cipher = _cipher;
  // 移入参数数组，使后续初始化仍可取得参数表。
  cipher_params = std::move(params);
}

// 把 Linux 模式号对应到 OpenSSL 名称和所需字节数。
struct fscrypt_cipher_opt {
  // 供 EVP_CIPHER_fetch 查找具体实现的名称。
  const char *str;
  // 只有密文窃取模式需要额外选择变体。
  bool cts_mode{false};
  // 此标志在当前两种模式的配置路径中未使用。
  bool essiv{false};
  // 指定派生密钥的总字节数。
  int key_size;
  // 指定该模式的初始化向量字节数。
  int iv_size;
};

// 当前支持的内容和名称算法分别使用独立配置。
static std::map<int, fscrypt_cipher_opt> cipher_opt_map = {
  {
    // XTS 使用两份 256 位密钥材料，共需 64 字节。
    FSCRYPT_MODE_AES_256_XTS, {
      .str = "AES-256-XTS",
      .key_size = 64,
      .iv_size = 16,
    }
  },
  {
    // 名称模式使用 32 字节密钥并显式指定 CTS 变体。
    FSCRYPT_MODE_AES_256_CTS, {
      .str = "AES-256-CBC-CTS",
      .cts_mode = true,
      .key_size = 32,
      .iv_size = 16,
    }
  },
};

// 将策略模式转换为编解码器配置。
bool FSCryptDenc::do_setup_cipher(int enc_mode)
{
  // 按模式编号查表，不为未知模式选择默认算法。
  auto iter = cipher_opt_map.find(enc_mode);
  // 表中没有对应项时通知工厂配置失败。
  if (iter == cipher_opt_map.end()) {
    return false;
  }

  auto& opts = iter->second;
  // 需要密文窃取时将 CS3 和参数终止项一并交给 OpenSSL。
  if (opts.cts_mode) {
    init_cipher(EVP_CIPHER_fetch(NULL, opts.str, NULL),
                { OSSL_PARAM_construct_utf8_string(OSSL_CIPHER_PARAM_CTS_MODE, (char *)"CS3", 0),
                OSSL_PARAM_construct_end()} );
  } else {
    // XTS 路径使用空参数表。
    init_cipher(EVP_CIPHER_fetch(NULL, opts.str, NULL), {} );
  }

  // 保存模式规定的长度，供后续派生及长度核对。
  key_size = opts.key_size;
  iv_size = opts.iv_size;

  // 返回真表示模式命中配置表，此处未单独检查算法查找结果。
  return true;
}

// 名称和链接目标使用上下文中的文件名模式。
bool FSCryptFNameDenc::setup_cipher()
{
  return do_setup_cipher(ctx->filenames_encryption_mode);
}

// 文件块使用内容模式，与目录项的算法选择分开。
bool FSCryptFDataDenc::setup_cipher()
{
  return do_setup_cipher(ctx->contents_encryption_mode);
}

// 在选择算法前保存策略及主密钥的共享引用。
bool FSCryptDenc::setup(const FSCryptContextRef& _ctx,
                        FSCryptKeyRef& _master_key)
{
  ctx = _ctx;
  master_key = _master_key;

  // 虚调用由具体子类选择模式，失败交给创建方处理。
  return setup_cipher();
}

// 以 inode 随机数区分文件密钥，以块号区分初始化向量。
int FSCryptDenc::calc_key(char ctx_identifier,
                          int key_size,
                          uint64_t block_num)
{
  // 按所选算法的字节数分配派生结果。
  key.resize(key_size);
  // 派生输入包含用途和随机数，块号不参与密钥派生。
  int r = master_key->calc_hkdf(ctx_identifier,
                                (const char *)ctx->nonce, sizeof(ctx->nonce),
                                key.data(), key_size);
  // 派生失败时不生成本轮向量。
  if (r < 0) {
    return r;
  }
  // 同一文件跨块时由逻辑块号改变向量。
  ctx->generate_iv(block_num, iv);

  return 0;
}

// 计算长名称被替换部分的定长摘要。
static void sha256(const char *buf, int len, char *hash)
{   
  ceph::crypto::ssl::SHA256 hasher;
  // 只散列传入的密文尾段，保留的前缀不参与计算。
  hasher.Update((const unsigned char *)buf, len);
  // 将完整摘要写入调用者提供的固定长度缓冲区。
  hasher.Final((unsigned char *)hash);
}   

// 用已准备好的密钥和向量解密一段数据，调用方负责提供足够的输出空间。
int FSCryptDenc::decrypt(const char *in_data, int in_len,
                         char *out_data, int out_len)
{
  int total_len;

  // 派生结果长度与模式配置不符时拒绝进入 OpenSSL。
  if ((int)key.size() != key_size) {
    ldout(cct, 0) << "ERROR: unexpected encryption key size: " << key.size() << " (expected: " << key_size << ")" << dendl;
    return -EINVAL;
  }

  // 方向零表示解密，每段重新装入向量和算法参数，初始化失败返回参数错误。
  if (!EVP_CipherInit_ex2(cipher_ctx, cipher, (const uint8_t *)key.data(), iv.raw,
                          0, cipher_params.data())) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << dendl;
    return -EINVAL;
  }

  int len;

  // 一次提交整段密文，更新失败时不再尝试收尾。
  if (EVP_DecryptUpdate(cipher_ctx, (uint8_t *)out_data, &len, (const uint8_t *)in_data, in_len) != 1) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << dendl;
    return -EINVAL;
  }

  // 保存已经产生的明文字节数，收尾调用会改写 len。
  total_len = len;

    // 将剩余明文接在已写部分之后。
    int ret = EVP_DecryptFinal_ex(cipher_ctx, (uint8_t *)out_data + len, &len);
    // 收尾失败时不能把之前的部分输出作为成功结果。
    if (ret != 1) {
      return -EINVAL;
    }

    // 合并两个阶段的输出长度，返回值包含名称的零填充。
    total_len += len;

    return total_len;
}

// 对当前名称或文件块执行一次独立加密，out_len 不参与内部容量检查。
int FSCryptDenc::encrypt(const char *in_data, int in_len,
                         char *out_data, int out_len)
{
    int total_len;

    // 先核对已派生字节数，避免用不匹配的密钥初始化算法。
    if ((int)key.size() != key_size) {
      ldout(cct, 0) << "ERROR: unexpected encryption key size: " << key.size() << " (expected: " << key_size << ")" << dendl;
      return -EINVAL;
    }

    // 方向一表示加密，初始化失败立即返回负错误码。
    if (!EVP_CipherInit_ex2(cipher_ctx, cipher, (const uint8_t *)key.data(), iv.raw,
			    1, cipher_params.data())) {
      return -EINVAL;
    }

    int len;

    // 一次送入整个明文片段，失败时不交付密文长度。
    if (EVP_EncryptUpdate(cipher_ctx, (uint8_t *)out_data, &len, (const uint8_t *)in_data, in_len) != 1) {
      return -EINVAL;
    }

    // 保存首段输出长度，以便在其后继续写入。
    total_len = len;

    // 完成当前变换，只有收尾成功才报告整段密文可用。
    if (EVP_EncryptFinal_ex(cipher_ctx, (uint8_t *)out_data + len, &len) != 1) {
      return -EINVAL;
    }

    // 将最后产生的字节计入返回长度。
    total_len += len;

    return total_len;
}

// 销毁编解码器时释放构造阶段分配的运算上下文。
FSCryptDenc::~FSCryptDenc()
{
  EVP_CIPHER_CTX_free(cipher_ctx);
}

// 计算加密前单个目录项的补齐长度，单位为字节。
int FSCryptFNameDenc::get_encrypted_name_length(const int& plain_size) const
{
   // 从策略标志取得补齐粒度，再向上取整。
   int padding_size = ctx->get_filename_padding_bytes();
   int padded_size = (plain_size + padding_size - 1) & ~ (padding_size - 1);
   // 补齐可能越过单个名称上限，此时将分配长度截到 NAME_MAX。
   if (padded_size > NAME_MAX) {
    padded_size = NAME_MAX;
  }
  return padded_size;
}

// 为符号链接目标计算补齐长度，路径上限与单个目录项不同。
int FSCryptFNameDenc::get_encrypted_symlink_length(const int& plain_size) const
{
   // 与目录项共用同一策略指定的填充粒度。
   int padding_size = ctx->get_filename_padding_bytes();
   int padded_size = (plain_size + padding_size - 1) & ~ (padding_size - 1);
   // The usable symlink target length is maxed at PATH_MAX - 3. This is due
   // to two bytes being used for defining length and then one byte used for
   // nul character.
   // 此处按两字节头限制密文区域，终止零所需空间另计。
   if (padded_size > PATH_MAX - 2) {
    padded_size = PATH_MAX - 2;
  }
  return padded_size;
}

// 为目录项生成查找用文本，必要时另存可完整解密的备用名。
int FSCryptFNameDenc::get_encrypted_fname(const std::string& plain, std::string *encrypted, std::string *alt_name, bool force_alt)
{
  // 当前目录和父目录保留路径语义，直接返回原名且不改备用名。
  if (plain == "." || plain == ".." ) {
    *encrypted = plain;
    return plain.length();
  }
  auto plain_size = plain.size();
  // 调用者须保证原名能放入受 NAME_MAX 限制的补齐区。
  auto filename_padded_size = get_encrypted_name_length(plain_size);

  char orig[filename_padded_size];
  // 按实际字节数复制名称，余下部分用零填充。
  memcpy(orig, plain.c_str(), plain_size);
  memset(orig + plain_size, 0, filename_padded_size - plain_size);

  char enc_name[NAME_MAX];
  // 对补齐后的整体加密，后续判断使用实际密文长度。
  int r = encrypt(orig, filename_padded_size,
                  enc_name, sizeof(enc_name));

  // 加密失败立即返回，Client 包装路径据此停止生成名称。
  if (r < 0) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": failed to encrypt filename" << dendl;
    return r;
  }

  int enc_len = r;

  // 密文超过保留前缀预算时，查找名无法直接携带完整密文。
  if (enc_len > CEPH_NOHASH_NAME_MAX) {
    // 覆盖尾部前先保存原始二进制密文，供列目录时解密。
    *alt_name = std::string(enc_name, enc_len);
    char hash[CEPH_CRYPTO_SHA256_DIGESTSIZE];
    // 从保留前缀之后开始取待散列字节。
    char *extra = enc_name + CEPH_NOHASH_NAME_MAX;

    /* hash the extra bytes and overwrite crypttext beyond that point with it */
    int extra_len = enc_len - CEPH_NOHASH_NAME_MAX;
    // 计算整个尾段的摘要，再用定长摘要替换尾段。
    sha256(extra, extra_len, hash);
    memcpy(extra, hash, sizeof(hash));
    // 编码输入变为前缀加摘要，共 180 字节。
    enc_len = CEPH_NOHASH_NAME_MAX + sizeof(hash);
  } else {
    // 字符折叠等路径要求保留原名时，短名称也输出完整备用密文。
    if (force_alt) {
      *alt_name = std::string(enc_name, enc_len);
    } else {
      // 普通短名可直接从主名恢复，清除上次调用留下的备用数据。
      alt_name->clear();
    }
  }

  int b64_len = NAME_MAX * 2; // name.size() * 2;
  char b64_name[b64_len]; // large enough
  // 用不含斜杠的字母表把查找所需的密文字节转成文本。
  int len = fscrypt_fname_armor(enc_name, enc_len, b64_name, b64_len);

  // 按编码返回的长度保存目录项文本，不含末尾零。
  *encrypted = std::string(b64_name, len);

  return len;
}

// 优先从备用名取得完整密文，避免把长名摘要当成原始尾段解密。
int FSCryptFNameDenc::get_decrypted_fname(const std::string& b64enc, const std::string& alt_name, std::string *decrypted)
{
  char enc[NAME_MAX];
  int len = alt_name.size();

  // 备用名已是二进制密文，无须再次解码。
  const char *penc = (len == 0 ? enc : alt_name.c_str());

  // 只有备用名为空时才从主名文本恢复密文字节。
  if (len == 0) {
    len = fscrypt_fname_unarmor(b64enc.c_str(), b64enc.size(),
                                enc, sizeof(enc));
  }

  char dec_fname[NAME_MAX];
  // 此处直接传入解码长度，没有单独处理负的解码结果。
  int r = decrypt(penc, len, dec_fname, sizeof(dec_fname));

  // 解密成功后按零结尾构造名称，去掉加密前补入的零。
  if (r >= 0) {
    // 写入终止符需要返回长度小于数组容量。
    dec_fname[r] = '\0';
    *decrypted = dec_fname;
  } else {
    // 解密失败时保持调用者的输出字符串不变。
    return r;
  }

  // 返回解密字节数，可能大于去掉填充后的字符串长度。
  return r;
}

// 链接目标将长度头和密文作为一个整体编码。
struct fscrypt_slink_data {
  // 小端长度只统计密文，不包括头自身。
  ceph_le16 len;
  // 路径空间扣除两字节长度字段后存放密文。
  char enc[PATH_MAX - 2];
};

// 对整个链接目标进行加密，无须构造目录项用的摘要名。
int FSCryptFNameDenc::get_encrypted_symlink(const std::string& plain, std::string *encrypted)
{
  auto plain_size = plain.size();

  fscrypt_slink_data slink_data;

  // 原始路径已超出密文区容量时直接报告名称过长。
  if (plain_size > sizeof(slink_data.enc)) {
    return -ENAMETOOLONG;
  }

  // 按策略和路径上限计算实际加密输入长度。
  auto symlink_padded_size = get_encrypted_symlink_length(plain_size);

  char orig[symlink_padded_size];
  // 保留路径的全部原始字节，补齐位置写零。
  memcpy(orig, plain.c_str(), plain_size);
  memset(orig + plain_size, 0, symlink_padded_size - plain_size);

  // 将加密结果直接写入长度头之后。
  int r = encrypt(orig, symlink_padded_size,
                  slink_data.enc, sizeof(slink_data.enc));

  // 失败时不生成带长度头的文本。
  if (r < 0) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": failed to encrypt filename" << dendl;
    return r;
  }

  // 记录实际密文字节数，供读取链接时确定解密范围。
  slink_data.len = r;

  int b64_len = PATH_MAX * 2; // name.size() * 2;
  char b64_name[b64_len]; // large enough
  // 仅编码长度头和已写入的密文，跳过结构体未用尾部。
  int len = fscrypt_fname_armor((const char *)&slink_data, slink_data.len + sizeof(slink_data.len), b64_name, b64_len);

  // 输出文本长度不包括编码器写入的终止零。
  *encrypted = std::string(b64_name, len);

  return len;
}

// 先恢复带长度头的缓冲区，再解密其中的链接目标。
int FSCryptFNameDenc::get_decrypted_symlink(const std::string& b64enc, std::string *decrypted)
{
  fscrypt_slink_data slink_data;

  // 解码返回长度包含两字节头，和头中记录的密文长度含义不同。
  int len = fscrypt_fname_unarmor(b64enc.c_str(), b64enc.size(),
                                  (char *)&slink_data, sizeof(slink_data));

  char dec_fname[sizeof(slink_data.enc)];

  // 这里只比较声明长度和解码总量，没有先从总量中扣除头部。
  if (slink_data.len > len) { /* should never happen */
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ":" << __func__ << "(): ERROR: slink_data.len greater than decrypted buffer (slink_data.len=" << slink_data.len << ", len=" << len << ")" << dendl;
    // 声明长度超过解码总量时向上报告 I/O 错误。
    return -EIO;
  }

  // 跳过长度字段，仅把声明的密文部分交给解密器。
  int r = decrypt(slink_data.enc, slink_data.len, dec_fname, sizeof(dec_fname));

  // 成功后用首个零结束目标字符串，去除补齐字节。
  if (r >= 0) {
    // 写入末尾零要求明文未占满整个数组。
    dec_fname[r] = '\0';
    *decrypted = dec_fname;
  } else {
    // 变换失败则把错误传给读取链接的路径。
    return r;
  }

  // 返回值是解密得到的字节数，包含可能的填充。
  return r;
}

// 从实际读起点 pos 逐块恢复数据，只把请求范围内的明文交回调用者。
int FSCryptFDataDenc::decrypt_bl(uint64_t off, uint64_t len, uint64_t pos, const std::vector<Segment>& holes, bufferlist *bl)
{
  // 输入长度是已读缓冲区的字节数，可能包含请求起点之前的数据。
  auto data_len = bl->length();
  // 空读直接成功，避免探测不存在的首块。
  if (data_len == 0)
    return 0;

  // 请求结束位置不含该字节，调用方应已按有效文件长度裁剪。
  auto target_end = off + len;

  // 在独立链中累积结果，直接返回错误时不替换原密文。
  bufferlist newbl;

  // 用实际返回长度界定可读末端，块号则由文件位置决定。
  uint64_t end = pos + data_len;
  uint64_t cur_block = fscrypt_block_from_ofs(pos);
  // 记录当前块首字节，供计算单次解密长度。
  uint64_t block_off = fscrypt_block_start(pos);

  // 保存首块基址，后续块用文件位置减去它定位输入。
  uint64_t start_block_off = block_off;

  // 空洞已按偏移排序，游标跨块保留，只向前移动。
  auto hiter = holes.begin();

  // 循环以请求末端为界，依赖输入覆盖目标范围才能持续推进。
  while (pos < target_end) {
    bool has_hole = false;

    /*
     * Check to see if cur_block is part of a
     * hole. We expect holes to ordered by offset.
     *
     * There is four states it can be in
     * 1. If position is before hole offset, it cannot be part of a hole
     * 2. If hole end is less than position, hole occurs completely before
     * 3. If hole starts after target_end, hole occurs completely after
     * 4. No conditionals are met, is a hole
     */

    // 检查当前块起点是否落入尚未排除的空洞。
    while (hiter != holes.end()) {
      uint64_t hofs = hiter->first;
      uint64_t hlen = hiter->second;
      // 用包含在空洞内的最后一个字节与块起点比较。
      uint64_t hend = hofs + hlen - 1;

      // 下一个空洞尚未开始，保留游标供后续块使用。
      if (pos < hofs)
	break;

      // 已越过整个空洞，跳到下一个区间继续判断。
      if (hend < pos) {
        ++hiter;
        continue;
      }

      // 请求末端以后的空洞不再参与本次判断。
      if (hofs >= target_end) {
        hiter = holes.end();
        break;
      }

      // 当前块命中空洞，保留该记录以便识别跨块空洞。
      has_hole = true;
      break;
    }

    // 首块可能从请求之前开始，裁剪起点不能早于 off。
    uint64_t needed_pos = (pos > off ? pos : off);

    /*
     * A hole covers a whole block, so probe the block's first word: the
     * buffer may end fewer than sizeof(word) bytes past needed_pos.
     */
    // 区间表未命中时还会检查块首的八个字节。
    if (!has_hole) {
      uint64_t word;
      // 从对齐起点取样，避免在只需末尾几个字节时从裁剪点读一个整字。
      memcpy(&word, bl->c_str() + pos - start_block_off, sizeof(word));
      // 首个字为零也按整块空洞处理，这里没有比较全块。
      if (word == 0) {
        has_hole = true;
      }
    }

    // 单轮不超过实际数据末端或当前 4096 字节块边界。
    uint64_t read_end = std::min(end, block_off + FSCRYPT_BLOCK_SIZE);
    // 向上补齐到 16 字节，依赖底层读取提供对齐后的密文。
    uint64_t read_end_aligned = fscrypt_align_ofs(read_end);
    auto chunk_len = read_end_aligned - block_off;

    bufferlist chunk;

    // 仅对有数据的块执行密码变换。
    if (!has_hole) {
      // 使用文件块号重建写入该块时的初始化向量。
      int r = calc_fdata_key(cur_block);
      // 派生失败只跳出循环，末尾仍会交换已产生的前缀并返回零。
      if (r  < 0) {
        break;
      }

      /* since writes are aligned to block size, if there is a hole then it covers the whole block */

      // 为完整解密结果留出空间，完成后再取请求片段。
      chunk.append_hole(chunk_len);

      // 长度若仍未按 16 字节对齐，立即报范围错误。
      if ((uint64_t)chunk_len < (fscrypt_align_ofs(chunk_len))) {
        ldout(cct, 0) << __FILE__ << ":" << __LINE__ << dendl;
        return -ERANGE;
      }

      // 把文件偏移换算成此次读缓冲区内的偏移。
      uint64_t bl_off = pos - start_block_off;
      // 整段解密后才能从中切出用户需要的字节。
      r = decrypt(bl->c_str() + bl_off, chunk_len,
                  chunk.c_str(), chunk_len);
      // 解密调用失败直接传播错误，不交换部分结果。
      if (r < 0) {
        return r;
      }
    } else {
      // 空洞直接生成零明文，跳过对零填充数据的解密。
      chunk.append_zero(chunk_len);
    }

    // 同时受用户请求末端和本轮实际读末端约束。
    uint64_t needed_end = std::min(target_end, read_end);
    int needed_len = needed_end - needed_pos;
    // 从块内起点移出交集并追加到结果链，丢弃对齐读出的其余字节。
    chunk.splice(fscrypt_ofs_in_block(needed_pos), needed_len, &newbl);

    // 按实际处理末端推进文件位置，并为下一块切换块号与基址。
    pos = read_end;
    ++cur_block;
    block_off += FSCRYPT_BLOCK_SIZE;
  }

  // 用累计的明文片段替换输入，调用方通过缓冲区长度取得读量。
  bl->swap(newbl);

  return 0;
}

// 从文件块边界开始加密，最后一块不足时扩充传入的明文链。
int FSCryptFDataDenc::encrypt_bl(uint64_t off, uint64_t len, bufferlist& bl, bufferlist *encbl)
{
  // 起点未对齐时拒绝执行，覆盖写的前缀由 Client 预读并合并。
  if (off != fscrypt_block_start(off)) {
    return -EINVAL;
  }

  auto pos = off;
  // 以非空请求的最后一个字节定位末块，避免恰好对齐时多写一块。
  auto target_end = off + len;
  auto target_end_block_ofs = fscrypt_block_start(target_end - 1);

  // 末块结束位置向上扩展到完整的 4096 字节边界。
  target_end = target_end_block_ofs + FSCRYPT_BLOCK_SIZE;

  // 只有合并后的输入仍短于整块范围时才就地补零。
  if (bl.length() < target_end - off) {
    /* fill in zeros at the end if last block is partial */
    bl.append_zero(target_end - off - bl.length());
  }

  // 追加零后再计算可读长度，确保包含本次新增的尾部。
  auto data_len = bl.length();

  // 暂存已加密的块，直接出错时不会交换输出链。
  bufferlist newbl;

  uint64_t end = off + data_len;
  // 从文件起点计算首块编号，不随对象条带切换而重置。
  uint64_t cur_block = fscrypt_block_from_ofs(pos);
  uint64_t block_off = fscrypt_block_start(pos);

  // 每轮加密一个文件块，直到覆盖补齐后的目标范围。
  while (pos < target_end) {
    // 取本块与可用输入的共同末端，再按算法粒度对齐。
    uint64_t write_end = std::min(end, block_off + FSCRYPT_BLOCK_SIZE);
    uint64_t write_end_aligned = fscrypt_align_ofs(write_end);
    auto chunk_len = write_end_aligned - block_off;

    // 按当前逻辑块号准备向量和本文件的密钥。
    int r = calc_fdata_key(cur_block);
    // 此分支仅退出循环，已完成块仍会作为输出交换并返回零。
    if (r  < 0) {
      break;
    }

    bufferlist chunk;
    // 为当前块预留等长的密文空间。
    chunk.append_hole(chunk_len);

    // 未满足密码算法的长度对齐要求时返回范围错误。
    if ((uint64_t)chunk_len < (fscrypt_align_ofs(chunk_len))) {
      return -ERANGE;
    }

    // 输入从本次写起点开始存放，先把文件位置换成链内偏移。
    r = encrypt(bl.c_str() + pos - off, chunk_len,
                chunk.c_str(), chunk_len);
    // 加密错误直接返回，已追加到输入的零字节不会回滚。
    if (r < 0) {
      return r;
    }

    // 把本块缓冲区移入结果链，下一轮使用新的块缓冲区。
    newbl.claim_append(chunk);

    // 文件位置和块号同步前进，下一块需重建向量。
    pos = write_end;
    ++cur_block;
    block_off += FSCRYPT_BLOCK_SIZE;
  }

  // 输出接收累计密文，调用方以其实际长度提交底层写。
  encbl->swap(newbl);

  return 0;
}

// 从 inode 的 fscrypt_auth 属性恢复策略和随机数。
FSCryptContextRef FSCrypt::init_ctx(const std::vector<unsigned char>& fscrypt_auth)
{
  // 没有属性时无需创建解码上下文。
  if (fscrypt_auth.size() == 0) {
    return nullptr;
  }

  // 先创建派生类型，使策略解码能继续读取随机数。
  FSCryptContextRef ctx = std::make_shared<FSCryptContext>(cct);

  bufferlist bl;
  // 属性包含任意二进制字节，按显式长度复制到解码缓冲区。
  bl.append((const char *)fscrypt_auth.data(), fscrypt_auth.size());

  auto bliter = bl.cbegin();
  try {
    // 通过同一游标解开版本封装、策略字段和扩展数据。
    ctx->decode(bliter);
  // 缓冲区解码异常时丢弃未填完的上下文，对外返回空引用。
  } catch (buffer::error& err) {
    if (fscrypt_auth.size()) {
      ldout(cct, 0) << __func__ << " " << " failed to decode fscrypt_auth:" << fscrypt_hex_str(fscrypt_auth.data(), fscrypt_auth.size()) << dendl;
    } else {
      ldout(cct, 0) << __func__ << " " << " failed to decode fscrypt_auth: fscrypt_auth.size() == 0"  << dendl;
    }
    return nullptr;
  }

  // 恢复上下文不要求本地已登记主密钥。
  return ctx;
}

// 先解析策略引用的主密钥，再由传入的工厂创建具体编解码器。
FSCryptDenc *FSCrypt::init_denc(const FSCryptContextRef& ctx, FSCryptKeyValidatorRef *kv,
                                  std::function<FSCryptDenc *()> gen_denc)
{
  // 缺少上下文时直接跳过查表和对象分配。
  if (!ctx) {
    return nullptr;
  }

  FSCryptKeyHandlerRef master_kh;
  // 按策略中的标识符查本地表，这里不检查用户列表或 present。
  int r = key_store.find(ctx->master_key_identifier, master_kh);
  if (r == 0) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": fscrypt_key handler found" << dendl;
  // 当前查表缺项返回的是 ENOKEY，会走后面的通用错误分支。
  } else if (r == -ENOENT) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": fscrypt_key handler not found" << dendl;
    return nullptr;
  } else {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": error: r=" << r << dendl;
    return nullptr;
  }

  // 调用者要求校验器时先保存当前代次，即使后续设置失败也已回填。
  if (kv) {
    *kv = make_shared<FSCryptKeyValidator>(cct, master_kh, master_kh->get_epoch());
  }

  // 单独读取密钥引用，与取得代次不在同一个锁区间内。
  auto& master_key = master_kh->get_key();

  // 处理器仍被引用时密钥也可能已被移除。
  if (!master_key) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": fscrypt_key key is null" << dendl;
    return nullptr;
  }

  // 确认有主密钥后才分配名称或内容编解码器。
  auto fscrypt_denc = gen_denc();

  // 配置失败返回空指针，此时外层共享指针尚未接管新对象。
  if (!fscrypt_denc->setup(ctx, master_key)) {
    ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ":" << __func__ << "(): ERROR: failed to setup denc" << dendl;
    return nullptr;
  }

  // 成功后把对象交给对应的类型化工厂包装。
  return fscrypt_denc;
}

// 为目录项和链接目标创建名称编解码器，可选择立即派生密钥。
FSCryptFNameDencRef FSCrypt::get_fname_denc(const FSCryptContextRef& ctx, FSCryptKeyValidatorRef *kv, bool calc_key)
{
  // 由名称子类选择策略中的文件名算法。
  auto pdenc = init_denc(ctx, kv,
                         [&]() { return new FSCryptFNameDenc(cct); });
  // 上下文、密钥或模式不可用时不给调用者返回编解码器。
  if (!pdenc) {
    return nullptr;
  }

  // 在可能失败的派生步骤之前用共享引用接管对象。
  auto denc = std::shared_ptr<FSCryptFNameDenc>((FSCryptFNameDenc *)pdenc);

  // 需要立即处理名称时使用零号块准备密钥和向量。
  if (calc_key) {
    int r = denc->calc_fname_key();
    // 派生失败返回空引用，局部共享指针随作用域释放。
    if (r < 0) {
      ldout(cct, 0) << __FILE__ << ":" << __LINE__ << ": failed to init dencoder: r=" << r << dendl;
      return nullptr;
    }
  }

  return denc;
}

// 创建内容编解码器，密钥和向量留到实际遍历文件块时准备。
FSCryptFDataDencRef FSCrypt::get_fdata_denc(const FSCryptContextRef& ctx, FSCryptKeyValidatorRef *kv)
{
  // 指定内容子类以读取内容加密模式。
  auto pdenc = init_denc(ctx, kv,
                         [&]() { return new FSCryptFDataDenc(cct); });
  // 初始化失败时让上层根据空引用决定读写路径。
  if (!pdenc) {
    return nullptr;
  }

  // 成功时交由共享引用管理，异步读完成前可继续持有。
  return std::shared_ptr<FSCryptFDataDenc>((FSCryptFDataDenc *)pdenc);
}

// 把逻辑读范围换算为底层读取范围，文件长度裁剪由调用方完成。
void FSCrypt::prepare_data_read(const FSCryptContextRef& ctx,
                                FSCryptKeyValidatorRef *kv,
                                uint64_t off,
                                uint64_t len,
                                uint64_t file_raw_size,
                                uint64_t *read_start,
                                uint64_t *read_len,
                                FSCryptFDataDencRef *denc)
{
  // 先选取数据编解码器并按需回填代次校验器。
  *denc = get_fdata_denc(ctx, kv);

  auto& fscrypt_denc = *denc;

  // 有编解码器时回退到 4096 字节块首，否则保留原始偏移。
  *read_start = (!fscrypt_denc ? off : fscrypt_block_start(off));
  uint64_t end = off + len;
  // 仅在需要解密时把末端向上对齐到 16 字节，无须扩到下个文件块。
  if (fscrypt_denc) {
    end = fscrypt_align_ofs(end);
  }
  // 返回包含前缀和尾部对齐量的字节数，此处未用 file_raw_size 截断。
  *read_len = end - *read_start;
}
#endif
