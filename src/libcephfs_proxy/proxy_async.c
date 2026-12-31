
#include <unistd.h>

#include "proxy_async.h"
#include "proxy_requests.h"
#include "proxy_log.h"

// 回调处理函数借用本帧正文及其字节数，负值会结束接收循环。
typedef int32_t (*proxy_cbk_handler_t)(proxy_async_t *, proxy_cbk_t *, void *,
				       uint32_t);

// 匹配原始读写请求，在调用用户回调前完成数据和结果回填。
static int32_t libcephfsd_cbk_nonblocking_rw(proxy_async_t *async,
					     proxy_cbk_t *cbk, void *data,
					     uint32_t size)
{
	struct ceph_ll_io_info *info;
	const struct iovec *iov;
	int32_t err, count;

	// 用提交时的客户端参数还原请求，服务端只回送编码值。
	err = ptr_check(&async->random, cbk->ll_nonblocking_rw.info,
			(void **)&info);
	// 解码失败无法关联原请求，交给接收线程处理链路错误。
	if (err < 0) {
		return err;
	}

	// 保存业务结果，即使为负也要通知原调用者。
	info->result = cbk->ll_nonblocking_rw.res;

	// 写完成只需结果，读完成还需把连续正文分散到原向量。
	if (!info->write) {
		// 从调用方保留的首段和段数开始，逐段消耗收到的字节。
		iov = info->iov;
		count = info->iovcnt;
		// 以帧的剩余正文长度为准，短读无需填满所有向量。
		while (size > 0) {
			// 目标段耗尽就丢弃多余字节，仍按原结果执行回调。
			if (count == 0) {
				proxy_log(LOG_ERR, 0, "Excess data received");
				break;
			}
			// 尾段不足时只覆盖有效前缀，保留调用方其余空间。
			if (size < iov->iov_len) {
				memcpy(iov->iov_base, data, size);
				break;
			}

			// 完整填满一段后同时推进源地址、剩余字节和目标向量。
			memcpy(iov->iov_base, data, iov->iov_len);
			data = (char*)data + iov->iov_len;
			size -= iov->iov_len;
			iov++;
			count--;
		}
	}

	// 用户可在回调中释放请求，返回后不再访问它。
	info->callback(info);

	return 0;
}

// 用原请求标识交付同步结果，无需复制读写数据。
static int32_t libcephfsd_cbk_nonblocking_fsync(proxy_async_t *async,
						proxy_cbk_t *cbk, void *data,
						uint32_t size)
{
	struct ceph_ll_io_info *info;
	int32_t err;

	// 同步通知与读写通知共用连接参数，但取各自的消息字段。
	err = ptr_check(&async->random, cbk->ll_nonblocking_fsync.info,
			(void **)&info);
	// 无法还原请求时不调用用户提供的函数。
	if (err < 0) {
		return err;
	}

	// 先公布同步结果，再把原始请求交还调用者。
	info->result = cbk->ll_nonblocking_fsync.res;

	// 业务失败也经用户回调交付，处理函数本身仍可成功。
	info->callback(info);

	return 0;
}

// 通知操作码使用独立于主请求的分派表。
static proxy_cbk_handler_t libcephfsd_cbk_handlers[LIBCEPHFSD_CBK_TOTAL_OPS] = {
	[LIBCEPHFSD_CBK_LL_NONBLOCKING_RW] = libcephfsd_cbk_nonblocking_rw,
	[LIBCEPHFSD_CBK_LL_NONBLOCKING_FSYNC] = libcephfsd_cbk_nonblocking_fsync,
};

// 客户端线程在专用套接字上串行接收并分派完成帧。
static void *
proxy_async_worker(void *arg)
{
	proxy_cbk_t cbk;
	proxy_async_t *async;
	struct iovec iov[2];
	int32_t err;

	// 异步状态由挂载侧持有，须覆盖整个接收循环。
	async = arg;

	// 每轮恢复头部容量，并让接收层按需分配本帧正文。
	while (true) {
		iov[0].iov_base = &cbk;
		iov[0].iov_len = sizeof(cbk);
		iov[1].iov_base = NULL;
		iov[1].iov_len = 0;

		// 通知采用请求帧格式，首段装固定头，次段装可选读数据。
		err = proxy_link_req_recv(async->fd, iov, 2);
		// 零表示对端关闭，负值表示接收异常，此处跳过下方的正文释放。
		if (err <= 0) {
			break;
		}

		// 越界操作码只记录并跳过本帧，不索引处理表。
		if (cbk.header.op >= LIBCEPHFSD_CBK_TOTAL_OPS) {
			proxy_log(LOG_ERR, ENOSYS,
				  "Unknown asynchronous callback");
		// 表内空槽也跳过，保留接收时的正返回值。
		} else if (libcephfsd_cbk_handlers[cbk.header.op] == NULL) {
			proxy_log(LOG_ERR, EOPNOTSUPP,
				  "Unsupported asynchronous callback");
		} else {
			// 在接收线程内调用处理函数，返回前不会接收下一帧。
			err = libcephfsd_cbk_handlers[cbk.header.op](
				async, &cbk, iov[1].iov_base, iov[1].iov_len);
		}

		// 处理函数已复制所需内容，未知通知的正文也在此丢弃。
		if (iov[1].iov_base != NULL) {
			proxy_free(iov[1].iov_base);
		}

		// 处理函数返回负值时停止分派，业务结果为负本身不触发此分支。
		if (err < 0) {
			break;
		}
	}

	// 仅异常退出会强制关闭主连接，正常流结束不会进入此分支。
	if (err < 0) {
		proxy_log(LOG_ERR, -err, "Asynchronous worker found an error");

		/* Force disconnection from main connection. */
		// 关闭主描述符并将链路标为断开，此处没有逐项补发回调。
		proxy_link_close(async->link);
	}

	proxy_log(LOG_INFO, 0, "Asynchronous worker stopped");

	return NULL;
}

// 接收服务端传来的套接字并准备客户端回调线程。
int32_t proxy_async_client(proxy_async_t *async, proxy_link_t *link, int32_t sd)
{
	int32_t err, data, fd, size;

	// 控制数据容量按一个描述符的字节数提供。
	size = sizeof(fd);
	// 普通数据只作载体，内核通过辅助数据交付本地描述符。
	err = proxy_link_ctrl_recv(sd, &data, sizeof(data), SCM_RIGHTS, &fd,
				   &size);
	// 控制消息接收失败时沿用链路层错误。
	if (err < 0) {
		return err;
	}
        // 辅助数据不足一个描述符时无法建立回调通道。
        if (size < sizeof(fd)) {
                return proxy_log(LOG_ERR, ENODATA,
                                 "Failed to receive the asynchronous socket");
        }

	// 启动前准备好请求编码参数、接收端点和借用的主链路。
	random_init(&async->random);
	async->fd = fd;
        async->link = link;

	// 新线程可立即使用异步状态等待首个完成帧。
	err = pthread_create(&async->thread, NULL, proxy_async_worker, async);
	// 此处仅在负值时关闭端点，pthread_create 通常以正错误号报告失败。
	if (err < 0) {
		close(fd);
		return proxy_log(LOG_ERR, err,
				 "Failed to create asynchronous worker");
	}

	return 0;
}

// 为一条主连接建立独立的本地通知流。
int32_t proxy_async_server(proxy_async_t *async, int32_t sd)
{
	int32_t fds[2];
	int32_t err, data;

	// 先创建互通的两个端点，失败则没有描述符需要移交。
	if (socketpair(AF_UNIX, SOCK_STREAM, 0, fds) < 0) {
		return proxy_log(LOG_ERR, errno,
				 "Failed to create a socket pair");
	}

	// 随占位数据只传递第一个端点，第二个留给服务端写入。
	data = 0;
	err = proxy_link_ctrl_send(sd, &data, sizeof(data), SCM_RIGHTS, fds,
				   sizeof(int32_t));
	// 传递结束即关闭本地第一端的引用，接收方持有自己的描述符。
	close(fds[0]);
	// 发送失败时另一端也无法使用，转到统一关闭路径。
	if (err < 0) {
		goto failed;
	}

	// 只在传递成功后发布服务端通知端点。
	async->fd = fds[1];

	return 0;

failed:
	// 回收尚未交给连接对象的第二个端点。
	close(fds[1]);

	return err;
}
