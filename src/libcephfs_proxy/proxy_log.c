
#include <stdio.h>
#include <stdarg.h>

#include "proxy_log.h"
#include "proxy_helpers.h"
#include "proxy_list.h"

#define PROXY_LOG_BUFFER_SIZE 4096

// 每线程复用一块消息缓冲区，回调若要长期保存内容须自行复制。
static __thread char proxy_log_buffer[PROXY_LOG_BUFFER_SIZE];

// 读锁覆盖回调执行，写锁保护处理器加入和退出。
static pthread_rwlock_t proxy_log_mutex = PTHREAD_RWLOCK_INITIALIZER;
// 所有线程共享注册顺序，初始没有接收方。
static list_t proxy_log_handlers = LIST_INIT(&proxy_log_handlers);

// 在当前线程依次调用所有已注册处理器。
static void proxy_log_write(int32_t level, int32_t err, const char *msg)
{
	proxy_log_handler_t *handler;

	// 持锁期间注销方不能摘除正在使用的节点。
	proxy_rwmutex_rdlock(&proxy_log_mutex);

	// 多个读者可同时进入同一个回调，回调中不能直接请求注册写锁。
	list_for_each_entry(handler, &proxy_log_handlers, list) {
		handler->callback(handler, level, err, msg);
	}

	// 最后一个读者退出后写者才能修改链表。
	proxy_rwmutex_unlock(&proxy_log_mutex);
}

// 发布调用方持有的处理器及其回调。
__public void proxy_log_register(proxy_log_handler_t *handler,
				 proxy_log_callback_t callback)
{
	// 节点对读者可见前先填好函数指针。
	handler->callback = callback;

	// 独占链表以免遍历线程看到插入中间状态。
	proxy_rwmutex_wrlock(&proxy_log_mutex);

	// 尾插使同一次分发遵循注册次序。
	list_add_tail(&handler->list, &proxy_log_handlers);

	proxy_rwmutex_unlock(&proxy_log_mutex);
}

// 等待正在使用处理器的分发结束后解除注册。
__public void proxy_log_deregister(proxy_log_handler_t *handler)
{
	// 与注册和全部读侧遍历互斥。
	proxy_rwmutex_wrlock(&proxy_log_mutex);

	// 重置节点但不释放调用方的宿主对象。
	list_del_init(&handler->list);

	proxy_rwmutex_unlock(&proxy_log_mutex);
}

// 将固定替代文本连同终止符复制到预留区域。
static void proxy_log_msg(char *buffer, const char *text)
{
	int32_t len;

	len = strlen(text) + 1;

	memcpy(buffer, text, len);
}

// 同一线程内抑制递归分发，同时保留业务错误返回约定。
int32_t proxy_log_args(int32_t level, int32_t err, const char *fmt,
		       va_list args)
{
	// 每个线程独立记录是否正在格式化或调用处理器。
	static __thread bool busy = false;
	int32_t len;

	// 回调再次记录错误时直接返回，避免覆盖外层消息。
	if (busy) {
		return -err;
	}
	busy = true;

	len = vsnprintf(proxy_log_buffer, sizeof(proxy_log_buffer), fmt, args);
	if (len < 0) {
		proxy_log_msg(proxy_log_buffer,
			      "<log message formatting failed>");
	} else if (len >= sizeof(proxy_log_buffer)) {
		proxy_log_msg(proxy_log_buffer + sizeof(proxy_log_buffer) - 6,
			      "[...]");
	}

	// 同步分发结束前保持重入保护。
	proxy_log_write(level, err, proxy_log_buffer);

	// 后续独立调用可以再次使用该线程的缓冲区。
	busy = false;

	// 返回值只由传入错误码决定，传零即使级别为错误也返回零。
	return -err;
}

// 将可变参数交给统一分发入口并保留其返回值。
int32_t proxy_log(int32_t level, int32_t err, const char *fmt, ...)
{
	va_list args;

	va_start(args, fmt);
	// 此处已完成错误码取反，返回时无需再次转换。
	err = proxy_log_args(level, err, fmt, args);
	va_end(args);

	return err;
}

// 严重错误即使没有注册接收方也会终止进程。
void proxy_abort_args(int32_t err, const char *fmt, va_list args)
{
	proxy_log_args(LOG_CRIT, err, fmt, args);
	// 不再将错误交回调用者重试。
	abort();
}

// 把不可恢复的错误和参数交给统一终止路径。
void proxy_abort(int32_t err, const char *fmt, ...)
{
	va_list args;

	va_start(args, fmt);
	proxy_abort_args(err, fmt, args);
	va_end(args);
}
