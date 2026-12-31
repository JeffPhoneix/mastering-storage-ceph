
#ifndef __LIBCEPHFS_PROXY_ASYNC_H__
#define __LIBCEPHFS_PROXY_ASYNC_H__

#include "proxy.h"
#include "proxy_link.h"
#include "proxy_helpers.h"

#include <pthread.h>

// 协商启用回调后，双方分别保存自己一端的通道状态。
struct _proxy_async {
	// 客户端接收线程逐帧派发完成通知。
	pthread_t thread;
	// 客户端用同一组参数编码和还原提交时的请求指针。
	proxy_random_t random;
	// 借用客户端主链路，通知接收失败时可将其关闭。
	proxy_link_t *link;
	// 服务端写入完成帧，客户端从对应的本地描述符读取。
	int32_t fd;
};

// 客户端经主套接字接收通知端点，并将异步状态交给接收线程。
int32_t proxy_async_client(proxy_async_t *async, proxy_link_t *link,
			   int32_t sd);

// 服务端创建套接字对，传出一端并保留用于发送通知的另一端。
int32_t proxy_async_server(proxy_async_t *async, int32_t sd);

#endif /* __LIBCEPHFS_PROXY_ASYNC_H__ */
