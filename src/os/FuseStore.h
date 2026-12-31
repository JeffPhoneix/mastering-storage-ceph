// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_FUSESTORE_H
#define CEPH_OS_FUSESTORE_H

#include <string>
#include <map>
#include <mutex>
#include <functional>

#include "common/Thread.h"
#include "include/buffer.h"

class ObjectStore;

// 把本地集合、对象及其各部分映射到同一挂载点下的路径。
class FuseStore {
public:
  // 借用宿主已打开的存储，宿主须等请求循环退出后再销毁它。
  ObjectStore *store;
  // 保存传给前台入口和后台线程启动流程的挂载目录。
  std::string mount_point;
  // 单独保存随 FUSE 版本变化的会话、参数和挂载信息。
  struct fs_info *info;
  // 同一挂载点的回调共用此锁，串行修改路径表、引用计数和缓冲内容。
  std::mutex lock;

  // 文件句柄通过 fh 指向这里，只有经 open_file 打开的路径参与共享。
  struct OpenFile {
    // 最后一次释放时用原始路径撤掉表项。
    std::string path;
    // 缓存整个文件的字节，后续读直接从这里截取。
    ceph::buffer::list bl;
    // 写入或创建后置位，flush 不清除此位，不能据此判断后端提交进度。
    bool dirty = false;
    // open_file 每交出一个共享句柄加一，release 减到零才回收。
    int ref = 0;
  };
  // 以完整路径区分缓存，同一对象的不同路径可对应不同缓冲。
  std::map<std::string,OpenFile*> open_files;

  // 调用方持锁，路径未命中时同步调用加载函数，失败不留表项，下次打开可重新加载。
  int open_file(std::string p, struct fuse_file_info *fi,
		std::function<int(ceph::buffer::list *bl)> f);

  // 后台模式用专门线程运行阻塞的 FUSE 请求循环。
  class FuseThread : public Thread {
    // 回指拥有线程的挂载实例，线程本身不接管其生命周期。
    FuseStore *fs;
  public:
    // 构造时只绑定实例，等待挂载成功后再启动。
    explicit FuseThread(FuseStore *f) : fs(f) {}
    // 循环结束即退出线程，返回值不携带循环的错误码。
    void *entry() override {
      // 由宿主对象提供已建立的会话。
      fs->loop();
      return NULL;
    }
  } fuse_thread;

  // 记录后端和路径，实际挂载由调用方选择入口。
  FuseStore(ObjectStore *s, std::string p);
  // 仅释放会话信息结构，后台模式须事先调用 stop。
  ~FuseStore();

  // 在当前调用中运行 FUSE 主循环并返回其结果。
  int main();
  // 完成挂载后启动线程，失败时返回负错误码。
  int start();
  // 在已创建的会话上分发请求直至循环退出。
  int loop();
  // 先卸载再等待线程退出，最后销毁会话。
  int stop();
};

#endif
