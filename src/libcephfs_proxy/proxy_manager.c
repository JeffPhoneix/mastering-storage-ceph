
#include <signal.h>

#include "proxy_manager.h"
#include "proxy_helpers.h"
#include "proxy_list.h"
#include "proxy_log.h"

// 空处理函数让信号能够打断阻塞调用，停止条件由正常执行路径检查。
static void proxy_manager_signal_handler(int32_t signum, siginfo_t *info,
					 void *ctx)
{
}

// 在线程可能报告完成之前先把工作项登记为活动项。
static void proxy_worker_register(proxy_worker_t *worker)
{
	proxy_manager_t *manager;

	manager = worker->manager;

	// 与回收检查和终止遍历互斥，避免观察到只接好一侧的链表。
	proxy_mutex_lock(&manager->mutex);

	// 尾插后即使线程立即结束也有可迁移的节点。
	list_add_tail(&worker->list, &manager->workers);

	// 创建线程在锁外进行。
	proxy_mutex_unlock(&manager->mutex);
}

// 创建失败时撤回尚无执行线程的登记。
static void proxy_worker_deregister(proxy_worker_t *worker)
{
	proxy_manager_t *manager;

	manager = worker->manager;

	// 撤销登记和检查最后一项必须看到同一份活动队列。
	proxy_mutex_lock(&manager->mutex);

	// 复原节点，失败路径不会再由回收线程销毁它。
	list_del_init(&worker->list);
	// 最后一项撤销后，等待清空的线程需要重新判断退出条件。
	if (list_empty(&manager->workers)) {
		proxy_condition_signal(&manager->condition);
	}

	proxy_mutex_unlock(&manager->mutex);
}

// 业务处理返回后将工作项交给回收线程。
static void proxy_worker_finished(proxy_worker_t *worker)
{
	proxy_manager_t *manager;

	manager = worker->manager;

	// 同时保护活动表和完成表，避免迁移中途被判为全部完成。
	proxy_mutex_lock(&manager->mutex);

	// 完成队列从空变为非空时才通知，已有积压由回收循环连续取走。
	if (list_empty(&manager->finished)) {
		proxy_condition_signal(&manager->condition);
	}

	// 唤醒方重新取得锁时才能看到迁移后的队列。
	list_move_tail(&worker->list, &manager->finished);

	proxy_mutex_unlock(&manager->mutex);
}

// 用统一线程入口为业务回调补上完成通知。
static void *proxy_worker_start(void *arg)
{
	proxy_worker_t *worker;

	worker = arg;

	// 连接处理在工作线程执行，返回时可能仍有线程退出步骤。
	worker->start(worker);

	// 排入完成队列后由管理器负责等待和销毁。
	proxy_worker_finished(worker);

	return NULL;
}

// 回收线程逐项等待工作线程退出，直到收到停止请求且没有剩余任务。
static void *proxy_manager_start(void *arg)
{
	proxy_manager_t *manager;
	proxy_worker_t *worker;

	manager = arg;

	// 首次检查队列前取得与生产者相同的锁。
	proxy_mutex_lock(&manager->mutex);

	while (true) {
		// 每轮先清空已完成队列，避免最后一个任务遗漏销毁。
		while (!list_empty(&manager->finished)) {
			// 按报告完成的次序取得工作对象。
			worker = list_first_entry(&manager->finished,
						  proxy_worker_t, list);
			// 摘下后由当前线程独占回收责任。
			list_del_init(&worker->list);

			// 等待线程和执行外部销毁函数期间允许其他工作项报告完成。
			proxy_mutex_unlock(&manager->mutex);

			// 业务回调已返回，仍须等线程真正退出才能释放其存储。
			proxy_thread_join(worker->tid);

			// 有销毁回调时可在此释放包含工作项的连接对象。
			if (worker->destroy != NULL) {
				worker->destroy(worker);
			}

			// 锁外可能又有任务完成，重新取锁后从表头检查。
			proxy_mutex_lock(&manager->mutex);
		}

		// 同时满足全局停止和活动队列为空才能退出，否则仍须等待状态变化。
		if (manager->stop && list_empty(&manager->workers)) {
			break;
		}

		// 等待期间释放互斥锁，醒来持锁重查两条队列和停止标志。
		proxy_condition_wait(&manager->condition, &manager->mutex);
	}

	// 在锁内先发布回收结束状态，再通知等待终止的线程。
	manager->done = true;
	proxy_condition_signal(&manager->condition);

	proxy_mutex_unlock(&manager->mutex);

	return NULL;
}

// 建立空队列和同步对象，记录接收停止信号的线程。
static int32_t proxy_manager_init(proxy_manager_t *manager)
{
	int32_t err;

	// 分别初始化活动和待回收队列的哨兵。
	list_init(&manager->workers);
	list_init(&manager->finished);

	// 尚未请求停止，也未完成回收。
	manager->stop = false;
	manager->done = false;

	// 当前调用线程稍后直接进入服务入口。
	manager->main_tid = pthread_self();

	// 互斥锁初始化失败时尚无条件变量需要清理。
	err = proxy_mutex_init(&manager->mutex);
	if (err < 0) {
		return err;
	}

	// 第二步失败只销毁已成功建立的锁。
	err = proxy_condition_init(&manager->condition);
	if (err < 0) {
		pthread_mutex_destroy(&manager->mutex);
	}

	return err;
}

// 回收线程结束或尚未创建时释放同步对象。
static void proxy_manager_destroy(proxy_manager_t *manager)
{
	pthread_cond_destroy(&manager->condition);
	pthread_mutex_destroy(&manager->mutex);
}

// 保存原信号动作，供管理器退出时恢复。
static int32_t proxy_manager_setup_signals(struct sigaction *old)
{
	struct sigaction action;

	/* The CONT signal will be used to wake threads blocked in I/O. */
	memset(&action, 0, sizeof(action));
	// 未设置自动重启标志，阻塞调用有机会返回中断错误。
	action.sa_flags = SA_SIGINFO;
	action.sa_sigaction = proxy_manager_signal_handler;

	// 安装进程级动作，失败由启动路径撤销同步对象。
	return proxy_signal_set(SIGCONT, &action, old);
}

// 结束管理周期后恢复调用者原有的信号处理方式。
static void proxy_manager_restore_signals(struct sigaction *action)
{
	proxy_signal_set(SIGCONT, action, NULL);
}

// 通知活动线程停止并等待回收结束，退出条件还依赖全局停止标志。
static void proxy_manager_terminate(proxy_manager_t *manager)
{
	proxy_worker_t *worker;

	// 固定活动队列，防止发送信号时节点被迁往完成队列。
	proxy_mutex_lock(&manager->mutex);

	// 仅遍历尚未报告完成的工作项。
	list_for_each_entry(worker, &manager->workers, list) {
		// 先设置单项停止标记，再向对应线程发送唤醒信号。
		worker->stop = true;
		proxy_thread_kill(worker->tid, SIGCONT);
	}

	// 通知可能来自工作项迁移，必须以回收线程写入的完成标记为准。
	while (!manager->done) {
		// 等待时让出锁，工作线程才能迁移节点，回收线程才能发布完成。
		proxy_condition_wait(&manager->condition, &manager->mutex);
	}

	proxy_mutex_unlock(&manager->mutex);

	// 退出等待区后再等待回收线程自身结束。
	proxy_thread_join(manager->tid);
}

// 按初始化顺序启动服务，按相反顺序还原进程状态。
int32_t proxy_manager_run(proxy_manager_t *manager, proxy_manager_start_t start)
{
	struct sigaction old_action;
	int32_t err;

	// 初始化失败由初始化函数自行回滚。
	err = proxy_manager_init(manager);
	if (err < 0) {
		return err;
	}

	// 保存信号动作失败时只需释放同步对象。
	err = proxy_manager_setup_signals(&old_action);
	if (err < 0) {
		goto done_destroy;
	}

	// 先启动回收线程，创建失败仍须恢复原信号动作。
	err = proxy_thread_create(&manager->tid, proxy_manager_start, manager);
	if (err < 0) {
		goto done_signal;
	}

	// 在主线程进入监听入口，保留其返回值。
	err = start(manager);

	// 入口返回也要等待回收，此调用本身不会设置全局停止标志。
	proxy_manager_terminate(manager);

done_signal:
	// 正常退出和回收线程创建失败共用信号恢复路径。
	proxy_manager_restore_signals(&old_action);

done_destroy:
	// 最后销毁等待所依赖的条件变量和互斥锁。
	proxy_manager_destroy(manager);

	return err;
}

// 发出全局停止请求，分别唤醒条件等待者和监听线程。
void proxy_manager_shutdown(proxy_manager_t *manager)
{
	// 与回收线程对退出谓词的检查互斥。
	proxy_mutex_lock(&manager->mutex);

	// 即使当前没有活动任务，也要通知等待新完成项的线程。
	manager->stop = true;
	proxy_condition_signal(&manager->condition);

	proxy_mutex_unlock(&manager->mutex);

	/* Wake the thread if it was blocked in an I/O operation. */
	// 解锁后定向打断主线程，使监听循环有机会重新检查停止条件。
	proxy_thread_kill(manager->main_tid, SIGCONT);
}

// 将调用方提供的工作项交给新线程执行。
int32_t proxy_manager_launch(proxy_manager_t *manager, proxy_worker_t *worker,
			     proxy_worker_start_t start,
			     proxy_worker_destroy_t destroy)
{
	int32_t err;

	// 创建前填好管理器和两种回调，供执行与回收两个阶段使用。
	worker->manager = manager;
	worker->start = start;
	worker->destroy = destroy;
	worker->stop = false;

	// 先登记再启动，避免线程抢先返回时找不到活动节点。
	proxy_worker_register(worker);

	// 创建成功后由线程入口安排回收。
	err = proxy_thread_create(&worker->tid, proxy_worker_start, worker);
	if (err < 0) {
		// 没有线程会报告完成，必须在此撤回登记。
		proxy_worker_deregister(worker);
	}

	return err;
}
