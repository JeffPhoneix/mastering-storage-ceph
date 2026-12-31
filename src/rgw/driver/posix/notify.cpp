// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "notify.h"
#ifdef linux
#include <sys/inotify.h>
#endif

namespace file::listing {

  // 为桶缓存创建独占的目录监听后端，构造时便启动事件线程。
  std::unique_ptr<Notify> Notify::factory(Notifiable* n, const std::string& bucket_root)
  {
// 仅支持 Linux，其他平台会在编译期报错，末尾空指针并非运行时降级。
#ifdef __linux__
    return std::unique_ptr<Notify>(new Inotify(n, bucket_root));
#else
#error currently, rgw posix driver requires inotify
#endif /* linux */
    return nullptr;
  } /* Notify::factory */

} // namespace file::listing
