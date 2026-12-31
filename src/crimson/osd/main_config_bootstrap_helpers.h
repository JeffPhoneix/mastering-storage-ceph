// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <sys/types.h>
#include <unistd.h>

#include <iostream>
#include <fstream>
#include <random>

#include <seastar/core/future.hh>

#include "common/ceph_argparse.h"
#include "include/expected.hpp"
#include "include/random.h"

namespace crimson::osd {

void usage(const char* prog);

// 为通信实例生成随机标识，调用方可将同一值用于本次启动的多个通道。
inline uint64_t get_nonce()
{
  return ceph::util::generate_random_number<uint64_t>();
}

// 返回的任务完成时，临时监视器客户端已取得配置并将集群标识写入配置代理。
seastar::future<> populate_config_from_mon();

// 子进程把正式启动所需的信息编码回传，父进程据此重建参数和配置服务。
struct early_config_t {
  // 保存程序名、剩余命令行选项和补出的反应器参数。
  std::vector<std::string> early_args;
  // 保存供正式 Ceph 配置代理再次解析的参数。
  std::vector<std::string> ceph_args;

  // 未由早期参数改写时使用默认集群名。
  std::string cluster_name{"ceph"};
  // 记录配置文件列表，供子进程和正式进程分别加载。
  std::string conf_file_list;
  // 默认按 OSD 实体解析，结果还携带正式配置服务所需的名称。
  CephInitParameters init_params{CEPH_ENTITY_TYPE_OSD};

  // 返回供运行时入口使用的借用指针，在使用期间不能使底层字符串失效。
  std::vector<const char *> get_early_args() {
    return to_ptr_vector(early_args);
  }

private:
  // 仅复制各字符串的地址，参数内容仍由输入向量拥有。
  /// Returned pointers are valid only as long as \p in is alive.
  static std::vector<const char *> to_ptr_vector(
    const std::vector<std::string> &in) {
    std::vector<const char *> ret;
    // 按参数个数预留指针空间，运行时另行接收参数数量。
    ret.reserve(in.size());
    // 按输入顺序提取以空字符结尾的字符串地址。
    std::transform(
      std::begin(in), std::end(in),
      std::back_inserter(ret),
      [](const auto &str) { return str.c_str(); });
    return ret;
  }

public:

  // 将两组参数和配置来源编码到管道传输的同一版本化记录中。
  void encode(ceph::buffer::list& bl) const {
    // 当前编码和最低兼容版本均为一。
    ENCODE_START(1, 1, bl);
    encode(early_args, bl);
    encode(ceph_args, bl);
    // 参数之后紧跟集群、文件列表和实体初始化信息。
    encode(cluster_name, bl);
    encode(conf_file_list, bl);
    encode(init_params, bl);
    ENCODE_FINISH(bl);
  }

  // 父进程按子进程写入的字段顺序恢复独立拥有的字符串和初始化参数。
  void decode(ceph::buffer::list::const_iterator& bl) {
    // 先校验记录版本，再依次还原两组不同用途的参数。
    DECODE_START(1, bl);
    decode(early_args, bl);
    decode(ceph_args, bl);
    // 恢复正式配置服务所需的身份和文件来源。
    decode(cluster_name, bl);
    decode(conf_file_list, bl);
    decode(init_params, bl);
    DECODE_FINISH(bl);
  }
};

// 在正式反应器启动前调用，附加参数参与子进程解析，失败时由调用者检查错误值。
/**
 * get_early_config
 *
 * Compile initial configuration information from command line arguments,
 * config files, and monitors.
 *
 * This implementation forks off a worker process to do this work and must
 * therefore be called very early in main().  (See implementation for an
 * explanation).
 */
tl::expected<early_config_t, int>
get_early_config(
  int argc,
  const char *argv[],
  std::vector<const char*> extra_args = {});

}

// 为管道两端的通用编解码调用提供此类型的重载。
WRITE_CLASS_ENCODER(crimson::osd::early_config_t)
