// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/TracepointProvider.h"
#include "common/config.h"
#include "common/dout.h"

// 先建立配置订阅，再按当前值决定是否立即打开库。
TracepointProvider::TracepointProvider(CephContext *cct, const char *library,
                                       const char *config_key)
  : m_cct(cct), m_library(library), m_config_key{config_key}
{
  // 注册当前对象，以便启动时关闭的探针以后仍有启用机会。
  m_cct->_conf.add_observer(this);
  // 主动检查一次，避免依赖未来恰好发生配置变更。
  verify_config(m_cct->_conf);
}

// 在上下文仍可访问时撤销订阅并交还库引用。
TracepointProvider::~TracepointProvider() {
  // 先移除观察者，结束经配置系统进入该对象的路径。
  m_cct->_conf.remove_observer(this);
  // 从未成功打开的库没有句柄需要归还。
  if (m_handle) {
    // 关闭句柄释放引用，加载时指定的驻留标志仍可能保留代码映射。
    dlclose(m_handle);
  }
}

// 对订阅键的变更重新检查加载条件。
void TracepointProvider::handle_conf_change(
    const ConfigProxy& conf, const std::set<std::string> &changed) {
  // 同批通知中没有本库的键时无需访问加载状态。
  if (changed.count(m_config_key)) {
    verify_config(conf);
  }
}

// 已加载的提供者保持有效，未加载时只接受明确的开启值。
void TracepointProvider::verify_config(const ConfigProxy& conf) {
  // 把检查和写入句柄放在一次加锁内，避免初始检查和回调重复打开库。
  std::lock_guard locker(m_lock);
  // 一旦取得句柄便跳过后续配置读取，包括开关被关闭的情况。
  if (m_handle) {
    return;
  }

  // 用固定大小的栈缓冲接收短布尔文本。
  char buf[10];
  char *pbuf = buf;
  // 读取失败或前五个字节不匹配带终止符的真值时保留空句柄。
  if (conf.get_val(m_config_key, &pbuf, sizeof(buf)) != 0 ||
      strncmp(buf, "true", 5) != 0) {
    return;
  }

  // 要求立即解析符号并请求在关闭后仍保留映射。
  m_handle = dlopen(m_library.c_str(), RTLD_NOW | RTLD_NODELETE);
  // 加载失败先记录动态加载器给出的具体原因。
  if (!m_handle) {
    lderr(m_cct) << __func__ << " failed dlopen(): "<< m_library.c_str() <<", "
    << dlerror()  << dendl;
   } 
  // 显式启用却没有取得句柄会触发断言。
  ceph_assert(m_handle);
}

