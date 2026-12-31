// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

// 消费请求的线程与回收空闲连接的线程分开。
struct RGWKmipWorker;
// 具体管理器按入队顺序把请求交给单个工作线程。
class RGWKMIPManagerImpl: public RGWKMIPManager {
protected:
  // 入队和摘取节点共用此锁，网络往返期间释放。
  ceph::mutex lock = ceph::make_mutex("RGWKMIPManager");
  // 队列为空时工作线程在此等待新请求或停机信号。
  ceph::condition_variable cond;

  // 侵入式节点只包装引用，收发对象仍由调用者管理。
  struct Request : boost::intrusive::list_base_hook<> {
    // 队列使用成员钩子把节点链接起来。
    boost::intrusive::list_member_hook<> req_hook;
    // 工作线程通过该引用把结果写回原请求。
    RGWKMIPTransceiver &details;
    // 构造节点不复制请求的锁、条件变量或输出。
    Request(RGWKMIPTransceiver &details) : details(details) {}
  };
  // 入队追加到尾部，工作线程从头部取走。
  boost::intrusive::list<Request, boost::intrusive::member_hook< Request,
  boost::intrusive::list_member_hook<>, &Request::req_hook>> requests;
  // 停机后拒绝新请求，工作线程退出前取消积压项。
  bool going_down = false;
  // 启动时分配，停止时等待线程退出再删除。
  RGWKmipWorker *worker = 0;
public:
  // 这里只设置上下文，启动由初始化入口单独触发。
  RGWKMIPManagerImpl(CephContext *cct) : RGWKMIPManager(cct) {};
  // 接收成功仅表示排队，停止期间返回取消错误。
  int add_request(RGWKMIPTransceiver *);
  // 创建唯一的请求线程，重复启动返回失败。
  int start();
  // 唤醒工作线程并等待其清空队列和停止连接回收。
  void stop();
  // 允许工作线程直接在管理器锁下检查和摘取队列节点。
  friend RGWKmipWorker;
};
