#ifndef CEPH_ON_EXIT_H
#define CEPH_ON_EXIT_H

#include <pthread.h>
#include <vector>

#include "include/ceph_assert.h"
/*
 * Create a static instance at the file level to get callbacks called when the
 * process exits via main() or exit().
 */

// 文件级实例在正常退出时按登记顺序执行回调，使用方须保证析构期间不再新增任务。
class OnExitManager {
  public:
    // 回调自行解释参数，管理器只保留原指针。
    typedef void (*callback_t)(void *arg);

    // 在接受首个登记前初始化互斥量。
    OnExitManager() {
      int ret = pthread_mutex_init(&lock_, NULL);
      // 初始化失败后无法串行访问队列，直接触发断言。
      ceph_assert(ret == 0);
    }

    // 析构线程同步执行队列，回调耗时也计入退出过程。
    ~OnExitManager() {
      // 与登记共用同一把锁，防止遍历期间追加导致迭代器失效。
      pthread_mutex_lock(&lock_);
      std::vector<struct cb>::iterator it;
      // 从最先登记的任务开始，每个记录调用一次。
      for (it = funcs_.begin(); it != funcs_.end(); it++) {
        // 调用时仍持锁，回调不能重入同一管理器登记任务。
        it->func(it->arg);
      }
      // 清除记录不会释放参数指向的对象。
      funcs_.clear();
      pthread_mutex_unlock(&lock_);
    }

    // 把函数和参数作为一条记录加入队尾。
    void add_callback(callback_t func, void *arg) {
      // 锁覆盖容器扩容和插入，避免并发登记覆盖队尾。
      pthread_mutex_lock(&lock_);
      struct cb callback = { func, arg };
      funcs_.push_back(callback);
      // 正常追加完成后释放锁，当前实现未用作用域守卫处理追加异常。
      pthread_mutex_unlock(&lock_);
    }

  private:
    // 每项保存调用入口及其配套上下文。
    struct cb {
      // 析构时直接调用，登记方需提供有效函数。
      callback_t func;
      // 登记方须保证参数在回调时仍有效，队列锁无法阻止外部对象并发析构。
      // 日志模块传入单独分配的指针槽，日志对象可先置空槽值，退出回调再释放槽本身。
      void *arg;
    };

    // 向量顺序就是退出时的调用顺序。
    std::vector<struct cb> funcs_;
    // 互斥量保护记录容器，不延长外部上下文寿命。
    pthread_mutex_t lock_;
};

#endif
