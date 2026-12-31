
#include "proxy_helpers.h"

#include <openssl/evp.h>

// 摘要文件名按小写十六进制逐位编码。
static const char hex_digits[] = "0123456789abcdef";

// 按回调给出的片段顺序累计 SHA-256，供挂载实例等比较配置。
int32_t proxy_hash(uint8_t *hash, size_t size,
		   int32_t (*feed)(void **, void *, int32_t), void *data)
{
	EVP_MD_CTX *ctx;
	void *ptr;
	uint32_t bytes;
	int32_t i, err, len;

	// 输出至少需要容纳完整的 32 字节二进制摘要。
	if (size < 32) {
		return proxy_log(LOG_ERR, ENOBUFS,
				 "Digest buffer is too small");
	}

	// 每次计算独占一个摘要上下文。
	ctx = EVP_MD_CTX_new();
	// 创建失败时尚无上下文可回收。
	if (ctx == NULL) {
		return proxy_log(LOG_ERR, ENOMEM, "EVP_MD_CTX_new() failed");
	}

	// 选择摘要算法，初始化失败也要走公共释放路径。
	if (!EVP_DigestInit_ex2(ctx, EVP_sha256(), NULL)) {
		err = proxy_log(LOG_ERR, ENOMEM, "EVP_DigestInit_ex2() failed");
		goto done;
	}

	// 首个片段编号为零，回调通过指针给出本轮数据地址。
	i = 0;
	// 正长度表示还有输入，零表示全部片段已交付。
	while ((len = feed(&ptr, data, i)) > 0) {
		// 只累计当前片段指定的字节，更新失败时不再索取下一段。
		if (!EVP_DigestUpdate(ctx, ptr, len)) {
			err = proxy_log(LOG_ERR, ENOMEM,
					"EVP_DigestUpdate() failed");
			goto done;
		}
		// 当前片段成功加入摘要后才推进编号。
		i++;
	}
	// 负长度是供数方的错误，不能把已读前缀当作完整输入。
	if (len < 0) {
		err = len;
		goto done;
	}

	// 所有片段成功交付后才将最终摘要写入调用方空间。
	if (!EVP_DigestFinal_ex(ctx, hash, &bytes)) {
		err = proxy_log(LOG_ERR, ENOMEM, "EVP_DigestFinal_ex() failed");
		goto done;
	}

	// 只有完成摘要输出才向调用方返回成功。
	err = 0;

done:
	// 所有取得上下文的路径在返回前释放它。
	EVP_MD_CTX_free(ctx);

	return err;
}

// 将分段输入的摘要转为可用于配置副本路径的字符串。
int32_t proxy_hash_hex(char *digest, size_t size,
		       int32_t (*feed)(void **, void *, int32_t), void *data)
{
	uint8_t hash[32];
	int32_t i, err;

	// 每字节占两个字符，还要为结尾零字节留位。
	if (size < 65) {
		return proxy_log(LOG_ERR, ENOBUFS,
				 "Digest buffer is too small");
	}

	// 先计算完整二进制结果，失败时不生成部分字符串。
	err = proxy_hash(hash, sizeof(hash), feed, data);
	if (err < 0) {
		return err;
	}

	// 每个字节按高四位、低四位的顺序展开。
	for (i = 0; i < 32; i++) {
		*digest++ = hex_digits[hash[i] >> 4];
		*digest++ = hex_digits[hash[i] & 15];
	}
	// 在第 64 个字符之后补上字符串终止符。
	*digest = 0;

	return 0;
}

// 生成必须完整保存的字符串，让调用方能区分失败和截断。
int32_t proxy_snprintf(char *buffer, int32_t size, const char *fmt, ...)
{
	va_list args;
	int32_t len;

	// 将可变参数交给有界格式化函数，随后结束参数遍历。
	va_start(args, fmt);
	len = vsnprintf(buffer, size, fmt, args);
	va_end(args);

	// 格式化失败时返回取负的系统错误号。
	if (len < 0) {
		return proxy_log(LOG_ERR, errno, "vsnprintf() failed");
	}

	// 所需字符数不含终止符，因此等于容量也表示被截断。
	if (len >= size) {
		return proxy_log(LOG_ERR, ENOBUFS,
				 "vsnprintf() truncated a string");
	}

	// 成功返回实际字符字节数，不计末尾零字节。
	return len;
}
