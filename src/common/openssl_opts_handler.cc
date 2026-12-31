// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (c) 2025 Huawei Technologies Co., Ltd.
 *
 * This library is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License as published by the Free Software Foundation; either
 * version 2.1 of the License, or (at your option) any later version.
 *
 */

#include "openssl_opts_handler.h"

#include <openssl/bio.h>
#include <openssl/conf.h>

#include "common/debug.h"
#include "global/global_context.h"
#include "include/str_list.h"
#include "include/scope_guard.h"

using std::string;
using std::string_view;
using std::ostream;

// -----------------------------------------------------------------------------
#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_common
#undef dout_prefix
#define dout_prefix _prefix(_dout)

static ostream &_prefix(std::ostream *_dout)
{
  return *_dout << "OpenSSLOptsHandler: ";
}

// -----------------------------------------------------------------------------

// 将内存 BIO 当前包含的字节复制为可独立返回的错误文本。
static string get_openssl_error()
{
  // 新建的 BIO 尚未写入 OpenSSL 错误队列中的内容。
  BIO *bio = BIO_new(BIO_s_mem());
  // 分配失败时只能返回固定说明。
  if (bio == nullptr) {
    return "failed to create BIO for more error printing";
  }
  char* buf;
  // 取得的是 BIO 内部存储的借用指针，此处读取的新缓冲区通常为空。
  size_t len = BIO_get_mem_data(bio, &buf);
  // 按实际长度复制，释放 BIO 后返回值仍拥有自己的存储。
  string ret(buf, len);
  BIO_free(bio);
  return ret;
}

// 将失败阶段和当前全局配置路径一起记入错误日志。
static void log_error(const string_view &err)
{
  derr << "Intended OpenSSL acceleration failed.\n"
       << "set by openssl_conf = "
       << g_ceph_context->_conf.get_val<std::string>("openssl_conf")
       << "\ndetail error information:\n" << err << dendl;
}

// 尝试按文件配置加载模块，各阶段失败仅记录错误并结束本次尝试。
static void load_openssl_modules(const string &openssl_conf)
{
  // 先显式打开文件，后面的模块加载标志无法跳过此处的失败。
  BIO *bio = BIO_new_file(openssl_conf.c_str(), "r");
  // 打不开配置时尚未创建解析对象。
  if (bio == nullptr) {
    log_error("failed to open openssl conf");
    return;
  }

  // 先托管文件 BIO，使后续分配或解析失败也能关闭文件。
  auto sg_bio = make_scope_guard([bio] { BIO_free(bio); });

  // 用默认配置方法创建本次解析所需的 CONF。
  CONF *conf = NCONF_new(nullptr);
  // 分配失败后返回会触发已登记的 BIO 清理。
  if (conf == nullptr) {
    log_error("failed to new OpenSSL CONF");
    return;
  }

  // 后登记的守卫先释放配置对象，再由前一个守卫释放文件。
  auto sg_conf = make_scope_guard([conf] { NCONF_free(conf); });

  // 从已打开的文件解析配置，失败时不进入模块初始化阶段。
  if (NCONF_load_bio(conf, bio, nullptr) <= 0) {
    log_error("failed to load CONF from BIO:\n" + get_openssl_error());
    return;
  }

  // 注册内置模块，使下一步能按配置中的名称查找它们。
  OPENSSL_load_builtin_modules();

  // 使用默认配置节加载模块，非正返回值只触发日志，函数仍正常退出。
  if (CONF_modules_load(
          conf, nullptr,
          CONF_MFLAGS_DEFAULT_SECTION | CONF_MFLAGS_IGNORE_MISSING_FILE) <= 0) {
    log_error("failed to load modules from CONF:\n" + get_openssl_error());
  }
}

// 在 RGW 全局预初始化之后读取当时可见的配置路径。
static void init_openssl()
{
  string openssl_conf = g_ceph_context->_conf.get_val<std::string>("openssl_conf");
  // 路径为空就跳过显式加载，这也是一次正常返回。
  if (openssl_conf.empty()) {
    return;
  }

  // 将本次读取的路径副本交给同步加载流程。
  load_openssl_modules(openssl_conf);
}

// 让并发调用者共享一次正常返回的初始化尝试。
void ceph::crypto::init_openssl_once()
{
  // 局部静态标志由各线程共享，不随配置路径变化而重置。
  static std::once_flag flag;
  // 其他调用等待初始化正常返回，空配置和已记录的错误都不会触发重试。
  std::call_once(flag, init_openssl);
}
