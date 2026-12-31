
#ifndef __LIBCEPHFSD_PROXY_MANAGER_H__
#define __LIBCEPHFSD_PROXY_MANAGER_H__

#include <pthread.h>

#include "proxy.h"

// 每个连接对象内嵌一个工作线程记录，直到回收线程完成等待。
struct _proxy_worker {
	// 同一节点先挂在活动队列，回调返回后移入完成队列。
	list_t list;
	// 用于定向发送中断信号和等待线程退出。
	pthread_t tid;
	// 指回拥有两条队列的管理器。
	proxy_manager_t *manager;
	// 在线程中运行连接处理函数。
	proxy_worker_start_t start;
	// 可选的销毁函数在回收线程中执行，可释放整个宿主对象。
	proxy_worker_destroy_t destroy;
	// 终止阶段逐个设置的停止请求，与管理器的全局标志分开。
	bool stop;
};

// 管理器把接收连接、服务连接和等待线程退出分给不同线程。
struct _proxy_manager {
	// 已登记且尚未报告完成的任务，包含创建线程前的短暂阶段。
	list_t workers;
	// 业务函数已返回、尚待取出并等待退出的任务。
	list_t finished;
	// 运行监听循环的调用线程，关闭时向它发送信号。
	pthread_t main_tid;
	// 专门执行等待和销毁的回收线程。
	pthread_t tid;
	// 串行化队列迁移、停止状态写入和完成条件检查。
	pthread_mutex_t mutex;
	// 队列变化和终止完成共用此条件，醒来后须重查各自谓词。
	pthread_cond_t condition;
	// 全局停止请求，回收线程还要等活动队列清空。
	bool stop;
	// 回收循环结束后置位，终止方随后仍需等待线程退出。
	bool done;
};

// 在调用线程执行入口函数，返回前等待管理器及其工作线程收尾。
int32_t proxy_manager_run(proxy_manager_t *manager,
			  proxy_manager_start_t start);

// 请求停止并打断主线程的阻塞操作，本调用不等待回收完成。
void proxy_manager_shutdown(proxy_manager_t *manager);

// 创建失败撤销登记，调用方仍负责释放工作对象。
int32_t proxy_manager_launch(proxy_manager_t *manager, proxy_worker_t *worker,
			     proxy_worker_start_t start,
			     proxy_worker_destroy_t destroy);

// 监听循环直接读取停止标志，此处没有获取队列锁。
static inline bool proxy_manager_stop(proxy_manager_t *manager)
{
	return manager->stop;
}

#endif
