// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <string_view>
#include "auth/Crypto.h"
#include "common/armor.h"
#include "common/ceph_context.h"
#include "common/dout.h"
#include "random_string.h"

// 从随机字节的标准 Base64 编码中截取指定长度的前缀。
int gen_rand_base64(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  // 原始字节和完整编码分开存放，末组填充不能挤占调用者的容量。
  char buf[size];
  char tmp_dest[size + 4]; /* so that there's space for the extra '=' characters, and some */
  int ret;

  // 通过上下文的随机源填充输入，取随机数抛出的异常会直接传出。
  cct->random()->get_bytes(buf, sizeof(buf));

  // 每四个字符对应三个输入字节，按目标字符数的四分之三向上取整。
  ret = ceph_armor(tmp_dest, &tmp_dest[sizeof(tmp_dest)],
		   (const char *)buf, ((const char *)buf) + ((size - 1) * 3 + 4 - 1) / 4);
  // 编码器报错时尚未向目标缓冲区复制内容，原样返回负错误码。
  if (ret < 0) {
    lderr(cct) << "ceph_armor failed" << dendl;
    return ret;
  }
  // 先结束完整编码，复制时最多取调用者提供的容量。
  tmp_dest[ret] = '\0';
  memcpy(dest, tmp_dest, size);
  // 最后一格固定留给终止符，截取结果可能不足完整的四字符组。
  dest[size-1] = '\0';

  return 0;
}

// choose 'size' random characters from the given string table
// 复用目标区存放随机字节，再原地替换成非空字符表中的字符。
static void choose_from(CryptoRandom* random, std::string_view table,
                        char *dest, size_t size)
{
  // 这里的长度只计待生成的字符，终止符由调用者另写。
  random->get_bytes(dest, size);

  // 每个位置只消耗一个随机字节，读出原值后就可覆盖该位置。
  for (size_t i = 0; i < size; i++) {
    // 直接从普通字符转为无符号整数，负字符会按无符号整数范围转换。
    auto pos = static_cast<unsigned>(dest[i]);
    // 取余使下标落在表内，字符表长度不能整除 256 时各字符概率可能不同。
    dest[i] = table[pos % table.size()];
  }
}


// 为可放入网址的标识生成包含短横线和下划线的随机串。
void gen_rand_alphanumeric(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  // this is basically a modified base64 charset, url friendly
  static constexpr char table[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
  // 只填前面的字符位，要求传入容量至少为一。
  choose_from(cct->random(), table, dest, size-1);
  // 在调用者预留的最后一个字节结束字符串。
  dest[size-1] = 0;
}

// 按所需可见字符数返回字符串，调用者无需计入终止符。
std::string gen_rand_alphanumeric(CephContext *cct, size_t size)
{
  std::string str;
  // 先扩大逻辑长度，使缓冲区接口能写入末尾的零字节。
  str.resize(size + 1);
  // 传入含额外一格的容量，返回前再移除这一格。
  gen_rand_alphanumeric(cct, str.data(), str.size());
  str.pop_back(); // pop the extra \0
  return str;
}

// 限定为数字和小写字母，避免引入大小写混合的标识。
void gen_rand_alphanumeric_lower(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  static constexpr char table[] = "0123456789abcdefghijklmnopqrstuvwxyz";
  // 最后一格不参与字符抽取，专供字符串终止符使用。
  choose_from(cct->random(), table, dest, size-1);
  dest[size-1] = 0;
}

// RGW 生命周期规则可按指定长度取得小写字母数字标识。
std::string gen_rand_alphanumeric_lower(CephContext *cct, size_t size)
{
  std::string str;
  // 多分配一个可写字符给缓冲区接口的终止符。
  str.resize(size + 1);
  // 按扩展后的容量填充，再恢复调用者要求的长度。
  gen_rand_alphanumeric_lower(cct, str.data(), str.size());
  str.pop_back(); // pop the extra \0
  return str;
}


// 从数字和大写字母中选择字符，供 RGW 等调用方生成标识。
void gen_rand_alphanumeric_upper(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  static constexpr char table[] = "0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZ";
  // 传给抽取函数的数量要扣掉末尾零字节。
  choose_from(cct->random(), table, dest, size-1);
  dest[size-1] = 0;
}

// 返回只含大写字母和数字的定长字符串。
std::string gen_rand_alphanumeric_upper(CephContext *cct, size_t size)
{
  std::string str;
  // 将可见长度换算成包含终止符的缓冲区容量。
  str.resize(size + 1);
  // 复用大写字符表，生成后去掉计入长度的终止符。
  gen_rand_alphanumeric_upper(cct, str.data(), str.size());
  str.pop_back(); // pop the extra \0
  return str;
}


// 为对象实例名等场景生成不含下划线的随机部分。
void gen_rand_alphanumeric_no_underscore(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  // 以句点替代常规表里的下划线，仍然保留短横线。
  static constexpr char table[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-.";
  // 仅对终止符之前的位置抽取字符。
  choose_from(cct->random(), table, dest, size-1);
  dest[size-1] = 0;
}

// 按字符数返回排除下划线的版本，结果仍可能带标点。
std::string gen_rand_alphanumeric_no_underscore(CephContext *cct, size_t size)
{
  std::string str;
  // 预留一格供下层写入零字节。
  str.resize(size + 1);
  // 使用同一套实例名字符表，返回时只保留随机部分。
  gen_rand_alphanumeric_no_underscore(cct, str.data(), str.size());
  str.pop_back(); // pop the extra \0
  return str;
}


// 严格限于大小写字母和数字，排除前面两种表里的标点。
void gen_rand_alphanumeric_plain(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  static constexpr char table[] = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
  // 调用方的容量已包含终止符，只有其余位置参与抽取。
  choose_from(cct->random(), table, dest, size-1);
  dest[size-1] = 0;
}

// 生成指定长度的纯字母数字串，保留大小写差异。
std::string gen_rand_alphanumeric_plain(CephContext *cct, size_t size)
{
  std::string str;
  // 将终止符也纳入可写范围，避免少生成一个字符。
  str.resize(size + 1);
  // 由缓冲区版本写入内容，再移除多出的零字节。
  gen_rand_alphanumeric_plain(cct, str.data(), str.size());
  str.pop_back(); // pop the extra \0
  return str;
}

// 逐位选择十进制数字，首位也允许为零。
void gen_rand_numeric(CephContext *cct, char *dest, size_t size) /* size should be the required string size + 1 */
{
  static constexpr char table[] = "0123456789";
  // 末尾零字节用于结束文本，与表中的数字零不同。
  choose_from(cct->random(), table, dest, size-1);
  dest[size-1] = 0;
}

// RGW 账户标识先取得固定数量的数字，再由上层覆盖前缀。
std::string gen_rand_numeric(CephContext *cct, size_t size)
{
  std::string str;
  // 为下层写入的终止符额外留出一个字符位置。
  str.resize(size + 1);
  // 填充后去掉终止符，保留包括前导零在内的全部数字。
  gen_rand_numeric(cct, str.data(), str.size());
  str.pop_back(); // pop the extra \0
  return str;
}
