
#if defined(__linux__)
#include <linux/errno.h>
#else
#include <sys/errno.h>
#endif

/*
 * base64 encode/decode.
 */

// 编码固定使用标准字母表，最后两个位置分别是加号和斜杠。
const char *pem_key = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";

// 将调用方提取出的六位数值映射成一个可打印字符。
static int encode_bits(int c)
{
	return pem_key[c];
}

// 把输入字符还原为六位数值，并兼容两种字母表。
static int decode_bits(char c)
{
	// 大写字母占前 26 个位置。
	if (c >= 'A' && c <= 'Z')
		return c - 'A';
	// 小写字母紧随大写字母之后。
	if (c >= 'a' && c <= 'z')
		return c - 'a' + 26;
	// 十个数字对应下标 52 至 61。
	if (c >= '0' && c <= '9')
		return c - '0' + 52;
	// 同时接受标准和网址安全形式的第 62 号字符。
	if (c == '+' || c == '-')
		return 62;
	// 两种字母表的最后一个字符都还原为六位全一。
	if (c == '/' || c == '_')
		return 63;
	// 填充符先按零参与拼接，实际输出长度由外层检查位置。
	if (c == '=')
		return 0; /* just non-negative, please */
	// 其他字符以负错误码区别于合法下标。
	return -EINVAL;	
}

// 每写一个字节都先检查目标的尾后指针。
static int set_str_val(char **pdst, const char *end, char c)
{
	// 只有目标仍有空间才允许解引用。
	if (*pdst < end) {
		char *p = *pdst;
		*p = c;
		// 成功写入后才推进调用方的游标。
		(*pdst)++;
	} else
		// 空间不足时保留已写前缀，调用方不能把它当成完整结果。
		return -ERANGE;

	return 0;
}

// 按三字节一组编码，返回包含换行在内的字节数，不追加终止符。
int ceph_armor_line_break(char *dst, char * const dst_end, const char *src, const char *end, int line_width)
{
	// 总长度包含填充和换行，行内计数只统计编码字符。
	int olen = 0;
	int line = 0;

// 编解码共用逐字节写入检查，失败立即向外返回负错误码。
#define SET_DST(c) do { \
	int __ret = set_str_val(&dst, dst_end, c); \
	if (__ret < 0) \
		return __ret; \
} while (0);

	// 每轮最多消费三个输入字节，尾组不足时补齐四个输出字符。
	while (src < end) {
		unsigned char a;

		// 按无符号字节取值，右移时不扩展符号位。
		a = *src++;
		// 第一个字符直接取首字节的高六位。
		SET_DST(encode_bits(a >> 2));
		// 有第二个字节才能补足下一组的低四位。
		if (src < end) {
			unsigned char b;
			b = *src++;
			// 将首字节余下两位与第二字节高四位拼接。
			SET_DST(encode_bits(((a & 3) << 4) | (b >> 4)));
			// 第三个字节决定本组能否产生四个有效字符。
			if (src < end) {
				unsigned char c;
				c = *src++;
				// 第二字节低四位与第三字节高两位组成第三个字符。
				SET_DST(encode_bits(((b & 15) << 2) |
								(c >> 6)));
				// 最后六位不再跨字节。
				SET_DST(encode_bits(c & 63));
			} else {
				// 仅余两个字节时低位补零，再用一个等号标记尾组。
				SET_DST(encode_bits((b & 15) << 2));
				SET_DST('=');
			}
		} else {
			// 仅余一个字节时只产生两个有效字符，剩余位置用等号补齐。
			SET_DST(encode_bits(((a & 3) << 4)));
			SET_DST('=');
			SET_DST('=');
		}
		// 每组固定增加四个字符，填充也占行宽。
		olen += 4;
		line += 4;
		// 只检查相等，行宽为零禁用换行，正值需为四的倍数才会命中。
		if (line_width && line == line_width) {
			line = 0;
			// 即使是最后一组，恰好满行也会写入换行符并计入总长。
			SET_DST('\n');
			olen++;
		}
	}
	return olen;
}

// 普通编码关闭折行，适合按确切长度比较的请求头。
int ceph_armor(char *dst, char * const dst_end, const char *src, const char *end)
{
	return ceph_armor_line_break(dst, dst_end, src, end, 0);
}

// 将完整四字符组解成至多三个字节，遇到填充组提前返回。
int ceph_unarmor(char *dst, char * const dst_end, const char *src, const char *end)
{
	// 只累计已完成的无填充组，尾组长度在返回时补入。
	int olen = 0;

	// 每轮从下一个四字符组的首字符开始。
	while (src < end) {
		int a, b, c, d;

		// 只跳过组间的换行符，组内换行仍按非法字符处理。
		if (src[0] == '\n') {
			src++;
			continue;
		}

		// 不足四字符的尾段直接报错，不自动补齐填充符。
		if (src + 4 > end)
			return -EINVAL;
		// 先转换整组，避免遇到非法字符时写出本组的部分数据。
		a = decode_bits(src[0]);
		b = decode_bits(src[1]);
		c = decode_bits(src[2]);
		d = decode_bits(src[3]);
		// 任一字符不在可接受集合内就终止，先前各组不会回滚。
		if (a < 0 || b < 0 || c < 0 || d < 0)
			return -EINVAL;

		// 取前两组六位值拼出首字节，目标耗尽时直接返回空间错误。
		SET_DST((a << 2) | (b >> 4));
		// 第三位为填充时只计一个字节，不再检查后续组或第四位是否也为填充。
		if (src[2] == '=')
			return olen + 1;
		// 第二个字节由第二组低四位和第三组高四位构成。
		SET_DST(((b & 15) << 4) | (c >> 2));
		// 第四位为填充时本组只贡献两个字节，尾随输入不会继续解析。
		if (src[3] == '=')
			return olen + 2;
		// 无填充时拼出末字节并将输入游标推进整组。
		SET_DST(((c & 3) << 6) | d);
		olen += 3;
		src += 4;
	}
	// 空输入或只有组间换行时返回零。
	return olen;
}
