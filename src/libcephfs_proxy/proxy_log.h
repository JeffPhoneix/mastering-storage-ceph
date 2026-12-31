
#ifndef __LIBCEPHFSD_PROXY_LOG_H__
#define __LIBCEPHFSD_PROXY_LOG_H__

#include "proxy.h"

// 级别从严重到调试排列，分发层把原值交给接收方。
enum { LOG_CRIT, LOG_ERR, LOG_WARN, LOG_INFO, LOG_DBG };

// 注册者提供存储，注销前须保持处理器有效。
struct _proxy_log_handler {
	// 嵌入全局处理器链表的节点。
	list_t list;
	// 在读锁内同步接收级别、错误码和临时消息。
	proxy_log_callback_t callback;
};

// 消费可变参数并返回传入错误码的相反数。
int32_t proxy_log_args(int32_t level, int32_t err, const char *fmt,
		       va_list args);

// 传入正 errno 可直接把返回值用作代理接口的负错误码。
int32_t proxy_log(int32_t level, int32_t err, const char *fmt, ...);

// 尝试分发严重错误后终止进程。
void proxy_abort_args(int32_t err, const char *fmt, va_list args);

// 不可恢复的调用失败走此可变参数入口。
void proxy_abort(int32_t err, const char *fmt, ...);

// 将尚未挂链的处理器追加到分发序列。
void proxy_log_register(proxy_log_handler_t *handler,
			proxy_log_callback_t callback);

// 等待读者退出后摘除处理器，调用方保留其存储。
void proxy_log_deregister(proxy_log_handler_t *handler);

#endif
