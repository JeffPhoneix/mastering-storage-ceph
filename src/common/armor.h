#ifndef CEPH_ARMOR_H
#define CEPH_ARMOR_H

#ifdef __cplusplus
extern "C" {
#endif

// 在给定的尾后边界内写标准编码，成功返回字节数，不含终止符。
int ceph_armor(char *dst, char * const dst_end,
	       const char * src, const char *end);

// 带行宽的声明拼作 linebreak，源文件中定义的名称为 line_break。
int ceph_armor_linebreak(char *dst, char * const dst_end,
	       const char *src, const char *end,
	       int line_width);
// 解码成功返回二进制长度，非法输入或空间不足返回负值，已写前缀不回滚。
int ceph_unarmor(char *dst, char * const dst_end,
		 const char *src, const char * const end);
#ifdef __cplusplus
}
#endif

#endif
