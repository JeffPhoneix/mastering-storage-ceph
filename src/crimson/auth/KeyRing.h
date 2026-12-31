// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <seastar/core/future.hh>

// 密钥环由调用方持有，异步读取和解码结束前必须保持对象存活。
class KeyRing;

namespace crimson::auth {
  // see KeyRing::from_ceph_context
  // 从候选路径选一个已有文件解码，全部缺失时仍将原指针传给下一阶段。
  seastar::future<KeyRing*> load_from_keyring(KeyRing* keyring);
  // 若指定单密钥文件，用其内容替换本实体的认证记录，读文件失败会中断加载链。
  seastar::future<KeyRing*> load_from_keyfile(KeyRing* keyring);
  // MonClient 最后应用非空的内联密钥，同名记录以这一步为准。
  seastar::future<KeyRing*> load_from_key(KeyRing* keyring);
}
