// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "KeyRing.h"

#include <boost/algorithm/string.hpp>

#include <seastar/core/do_with.hh>
#include <seastar/core/fstream.hh>
#include <seastar/core/future-util.hh>
#include <seastar/core/reactor.hh>

#include "crimson/common/buffer_seastar.h"
#include "auth/KeyRing.h"
#include "include/denc.h"
#include "crimson/common/buffer_io.h"
#include "crimson/common/config_proxy.h"

namespace crimson::auth {

// MonClient 启用 CephX 时先加载多实体密钥环，再串行应用单密钥文件和内联密钥。
seastar::future<KeyRing*> load_from_keyring(KeyRing* keyring)
{
  // 保存各候选路径，供下面逐项发起异步存在性检查。
  std::vector<std::string> paths;
  // 从当前分片的配置读取路径列表，只按逗号和分号拆分。
  boost::split(paths, crimson::common::local_conf()->keyring,
               boost::is_any_of(",;"));
  // 初始标志为假，只有探测到已存在的路径才会选定文件。
  std::pair<bool, std::string> found;
  // 各路径的探测可以重叠，归约结束后才读取选中的一个文件。
  return seastar::map_reduce(paths, [](auto path) {
    // 回调按值保留路径，使异步结果不依赖局部 paths 容器的寿命。
    return seastar::engine().file_exists(path).then([path](bool file_exists) {
      // 将探测结果与对应文件名一起交给归约函数。
      return std::make_pair(file_exists, path);
    });
  }, std::move(found), [](auto found, auto file_exists_and_path) {
    // 只接受归约时遇到的首个有效路径，后续命中不会覆盖已有选择。
    if (!found.first && file_exists_and_path.first) {
      found = std::move(file_exists_and_path);
    }
    // 本轮未命中时也要把此前的选择传给下一轮。
    return found;
  }).then([keyring] (auto file_exists_and_path) {
    // 用独立的存在标志判断是否要读取，路径只在命中后使用。
    const auto& [exists, path] = file_exists_and_path;
    if (exists) {
      // 文件探测后仍可能读取失败，异常沿返回的 future 传播，不改试其他路径。
      return read_file(path).then([keyring](auto buf) {
        // 用 Ceph 的缓冲链承接整份文件，供通用 KeyRing 解码器消费。
        bufferlist bl;
        bl.append(buffer::create(std::move(buf)));
        // 从文件开头解析各实体配置段，格式异常会跳过后续的单密钥加载。
        auto i = bl.cbegin();
        keyring->decode(i);
        // 解码已更新调用方的对象，下一阶段继续使用同一个密钥环。
        return seastar::make_ready_future<KeyRing*>(keyring);
      });
    } else {
      // 所有候选都不存在时仍允许后面的 keyfile 或 key 配置提供密钥。
      return seastar::make_ready_future<KeyRing*>(keyring);
    }
  });
}

// 单密钥文件只提供一个 Base64 密钥，所属实体取自本地配置。
seastar::future<KeyRing*> load_from_keyfile(KeyRing* keyring)
{
  // keyfile 指定单一路径，不沿用密钥环的候选列表规则。
  auto& path = crimson::common::local_conf()->keyfile;
  if (!path.empty()) {
    // 显式指定的文件必须读成功，否则后面的内联密钥也不会执行。
    return read_file(path).then([keyring](auto buf) {
      // 用新记录接收密钥，解码成功前保留密钥环中原有的同名记录。
      EntityAuth ea;
      // 按缓冲区的完整字节范围构造输入，不要求文件末尾带空字符。
      ea.key.decode_base64(std::string(buf.begin(),
                                       buf.end()));
      // add 按实体名替换整条记录，旧记录的权限等字段不会合并进来。
      keyring->add(crimson::common::local_conf()->name, ea);
      // 写入完成后才把原指针交给内联密钥阶段。
      return seastar::make_ready_future<KeyRing*>(keyring);
    });
  } else {
    // 未指定文件时保持已有记录，直接继续加载内联密钥。
    return seastar::make_ready_future<KeyRing*>(keyring);
  }
}

// 最后一阶段直接使用当前分片配置中的密钥，无需异步文件读取。
seastar::future<KeyRing*> load_from_key(KeyRing* keyring)
{
  // 空配置保留前两阶段的结果，只有显式提供密钥才覆盖。
  auto& key = crimson::common::local_conf()->key;
  if (!key.empty()) {
    // 先在新记录中解码，若抛出异常则不会执行下面的替换。
    EntityAuth ea;
    ea.key.decode_base64(key);
    // 只覆盖本实体的认证记录，保留密钥环中的其他实体。
    keyring->add(crimson::common::local_conf()->name, ea);
  }
  // 返回已就绪的原指针，MonClient 等待加载链完成后再构建初始监视器映射。
  return seastar::make_ready_future<KeyRing*>(keyring);
}

} // namespace crimson::auth
