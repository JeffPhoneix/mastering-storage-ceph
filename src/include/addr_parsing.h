/*
 * addr_parsing.h
 *
 *  Created on: Sep 14, 2010
 *      Author: gregf
 *      contains functions used by Ceph to convert named addresses
 *      (eg ceph.com) into IP addresses (ie 127.0.0.1).
 */

#ifndef ADDR_PARSING_H_
#define ADDR_PARSING_H_

#ifdef __cplusplus
extern "C" {
#endif

// 从目标字节偏移 pos 起写入含终止符的字符串，返回终止符所在偏移供下次追加。
// 超过传入容量时按 128 字节向上取整，扩容只回写指针，不更新容量值。
// 分配失败时 safe_cat 直接退出进程，调用方不能靠检查返回值恢复。
int safe_cat(char **pstr, int *plen, int pos, const char *str2);

// 按逗号、分号或空格拆分主机列表，同步解析为数字地址，带端口的 IPv6 使用方括号。
// getaddrinfo 返回负值时丢弃已有结果并返回空指针，MonMap 在二次解析后释放成功返回的字符串。
/*
 * returns a string allocated by malloc; caller must free
 */
char *resolve_addrs(const char *orig_str);

#ifdef __cplusplus
}
#endif

#endif /* ADDR_PARSING_H_ */
