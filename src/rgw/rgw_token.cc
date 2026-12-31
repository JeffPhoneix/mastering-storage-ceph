// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2016 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
 */

#include <errno.h>
#include <iostream>
#include <sstream>
#include <string>

#include "common/config.h"
#include "common/ceph_argparse.h"
#include "common/debug.h"
#include "global/global_init.h"
#include "include/ceph_assert.h"
#include "include/str_list.h"

#include "rgw_token.h"
#include "rgw_b64.h"

#define dout_subsys ceph_subsys_rgw

namespace {

  using namespace rgw;
  using std::get;
  using std::string;

  // 目录凭据编码前必须从支持的来源中选定一种。
  RGWToken::token_type type{RGWToken::TOKEN_NONE};
  // 保存要写入令牌的目录用户标识。
  string access_key{""};
  // 保存与该标识配对的目录凭据。
  string secret_key{""};

  // 承接令牌的 JSON 序列化结果。
  Formatter* token_formatter{nullptr};

  bool verbose {false};
  // 只有显式选择编码才进入令牌生成路径。
  bool do_encode {false};
  bool do_decode {false};

}

using namespace std;

void usage()
{
  cout << "usage: radosgw-token --encode --ttype=<token type> [options...]" << std::endl;
  cout << "\t(maybe exporting RGW_ACCESS_KEY_ID and RGW_SECRET_ACCESS_KEY)"    
       << std::endl;
  cout << "\t <token type> := ad | ldap" << std::endl;
  cout << "\n";
  generic_client_usage();
}

// This has an uncaught exception. Even if the exception is caught, the program
// would need to be terminated, so the warning is simply suppressed.
// coverity[root_function:SUPPRESS]
int main(int argc, char **argv)
{
  auto args = argv_to_vec(argc, argv);
  std::string val;
  if (args.empty()) {
    cerr << argv[0] << ": -h or --help for usage" << std::endl;
    exit(1);
  }
  if (ceph_argparse_need_usage(args)) {
    usage();
    exit(0);
  }

  auto cct = global_init(nullptr, args, CEPH_ENTITY_TYPE_CLIENT,
			 CODE_ENVIRONMENT_UTILITY, 0);
  common_init_finish(g_ceph_context);

  char *v{nullptr};
  // 先读取环境中的身份标识，后续显式参数可覆盖。
  v = getenv("RGW_ACCESS_KEY_ID");
  if (v) {
    access_key = v;
  }

  // 目录凭据与身份标识分别取值，缺失时保留空串。
  v = getenv("RGW_SECRET_ACCESS_KEY");
  if (v) {
    secret_key = v;
  }

  // 逐项解析编码输入，成功匹配的参数由解析器消费。
  for (auto arg_iter = args.begin(); arg_iter != args.end();) {
    if (ceph_argparse_witharg(args, arg_iter, &val, "--access",
			      (char*) nullptr)) {
      // 显式指定的访问标识优先于环境值。
      access_key = val;
    } else if (ceph_argparse_witharg(args, arg_iter, &val, "--secret",
				     (char*) nullptr)) {
      // 显式凭据替换先前读取的默认值。
      secret_key = val;
    } else if (ceph_argparse_witharg(args, arg_iter, &val, "--ttype",
				     (char*) nullptr)) {
      // 此入口只允许两种目录来源，范围小于令牌类型枚举。
      for (const auto& ttype : {"ad", "ldap"}) {
	// 忽略大小写匹配，找到支持的类型后结束本轮查找。
	if (boost::iequals(val, ttype)) {
	  type = RGWToken::to_type(val);
	  break;
	}
      }
    } else if (ceph_argparse_flag(args, arg_iter, "--encode",
					    (char*) nullptr)) {
      // 记录需要生成令牌，待全部字段解析完再编码。
      do_encode = true;
    } else if (ceph_argparse_flag(args, arg_iter, "--decode",
					    (char*) nullptr)) {
      do_decode = true;
    } else if (ceph_argparse_flag(args, arg_iter, "--verbose",
					    (char*) nullptr)) {
      verbose = true;
    } else {
      ++arg_iter;
    }
  }

  // 未选择编码或未识别来源时退出，此处不检查凭据字段是否为空。
  if ((! do_encode) ||
      (type == RGWToken::TOKEN_NONE)) {
    return -EINVAL;
  }

  // 先用 JSON 格式化器生成目录认证端可以解析的载荷。
  token_formatter = new JSONFormatter(true /* pretty */);

  // 将选定的来源和两项凭据复制到令牌对象。
  RGWToken token(type, access_key, secret_key);
  // 编码路径先生成完整 JSON，再转换为传输文本。
  if (do_encode) {
    token.encode_json(token_formatter);
    std::ostringstream os;
    // 从格式化器取出完整文本，后续编码使用同一份内容。
    token_formatter->flush(os);
    string token_str = os.str();
    if (verbose) {
      std::cout << "expanded token: " << token_str << std::endl;
      if (do_decode) {
	RGWToken token2(token_str);
	std::cout << "decoded expanded token: " << token2 << std::endl;
      }
    }
    // 输出目录认证入口可解码的 Base64 文本，内容仍含原始凭据。
    std::cout << to_base64(token_str) << std::endl;
  }

  return 0;
}
