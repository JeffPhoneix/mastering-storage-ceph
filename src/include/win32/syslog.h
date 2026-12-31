/*
 * Copyright 2013, 2015 Cloudbase Solutions Srl
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may
 * not use this file except in compliance with the License.You may obtain
 * a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.See the
 * License for the specific language governing permissions and limitations
 * under the License.
 */

#ifndef SYSLOG_H
#define SYSLOG_H 1

// 优先级占低三位，Windows 事件日志将前四级归为错误，警告、信息和调试另行映射。
#define LOG_EMERG       0       /* system is unusable */
#define LOG_ALERT       1       /* action must be taken immediately */
#define LOG_CRIT        2       /* critical conditions */
#define LOG_ERR         3       /* error conditions */
#define LOG_WARNING     4       /* warning conditions */
#define LOG_NOTICE      5       /* normal but significant condition */
#define LOG_INFO        6       /* informational */
#define LOG_DEBUG       7       /* debug-level messages */

// 来源编号左移三位，LogEntry 可将它与优先级按位或后作为一个参数传入。
#define LOG_KERN      (0<<3)  /* kernel messages */
#define LOG_USER      (1<<3)  /* user-level messages */
#define LOG_MAIL      (2<<3)  /* mail system */
#define LOG_DAEMON    (3<<3)  /* system daemons */
#define LOG_AUTH      (4<<3)  /* security/authorization messages */
#define LOG_SYSLOG    (5<<3)  /* messages generated internally by syslogd */
#define LOG_LPR       (6<<3)  /* line printer subsystem */
#define LOG_NEWS      (7<<3)  /* network news subsystem */
#define LOG_UUCP      (8<<3)  /* UUCP subsystem */
#define LOG_CRON      (9<<3)  /* clock daemon */
#define LOG_AUTHPRIV  (10<<3) /* security/authorization messages */
#define LOG_FTP       (11<<3) /* FTP daemon */

// 配置中的 local0 到 local7 也按来源编码，Windows 写事件时不会据此切换事件源。
#define LOG_LOCAL0      (16<<3) /* reserved for local use */
#define LOG_LOCAL1      (17<<3) /* reserved for local use */
#define LOG_LOCAL2      (18<<3) /* reserved for local use */
#define LOG_LOCAL3      (19<<3) /* reserved for local use */
#define LOG_LOCAL4      (20<<3) /* reserved for local use */
#define LOG_LOCAL5      (21<<3) /* reserved for local use */
#define LOG_LOCAL6      (22<<3) /* reserved for local use */
#define LOG_LOCAL7      (23<<3) /* reserved for local use */

// 写事件前只提取低三位，例如 LOG_USER 与 LOG_INFO 的组合仍按信息事件上报。
#define	LOG_PRIMASK	0x07	/* mask to extract priority part (internal) */
				/* extract priority */
#define	LOG_PRI(p)	((p) & LOG_PRIMASK)


// 此入口不保存参数，首次写事件时才按进程名注册事件源，并发注册时释放未被采用的句柄。
static inline void
openlog(const char *ident, int option, int facility)
{
}

// 每次调用自行分配并释放格式化缓冲区，分配或注册失败时直接返回，调用方收不到写入结果。
void
syslog(int priority, const char *format, ...);

#endif /* syslog.h */
