// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "crimson/common/tmap_helpers.h"

#include "include/buffer.h"
#include "include/encoding.h"
#include "include/rados.h"

#include <map>

namespace detail {

// 将字段解码抛出的异常统一转为负参数错误，调用函数随即停止。
#define decode_or_return(v, bp) \
  try {				\
    ::decode(v, bp);		\
  } catch (...)	{		\
    return -EINVAL;		\
  }

// 每次请求只在临时对象上解码和修改，全部成功才交出新内容。
class TMapContents {
  // 按字符串键排序，编码时每个键只写一次。
  std::map<std::string, bufferlist> keys;
  // 头部独立于键值集合，更新头部不需要指定键。
  bufferlist header;
public:
  // 新建时头部和键集合均为空。
  TMapContents() = default;

  // 从当前位置读取一个完整映射的头、条目数和键值对。
  int decode(bufferlist::const_iterator &bliter) {
    // 先清掉上一份内容，空输入也不会沿用先前的头或键。
    keys.clear();
    header.clear();
    // 后端把读不到的对象转为空缓冲区，这里把它视为空映射。
    if (bliter.end()) {
      return 0;
    }
    // 先取变长头部，紧接着的无符号三十二位整数表示条目数。
    decode_or_return(header, bliter);
    __u32 num_keys;
    decode_or_return(num_keys, bliter);
    // 只按声明的条目数解码，循环结束后不要求迭代器到达末尾。
    for (; num_keys > 0; --num_keys) {
      std::string key;
      // 每轮先取键再把值解到对应槽位，重复键使用同一个槽位。
      decode_or_return(key, bliter);
      decode_or_return(keys[key], bliter);
    }
    return 0;
  }

  // 按对象存储格式重新编码，返回完整内容供后端整写。
  bufferlist encode() {
    bufferlist bl;
    // 头部在前，条目数按当前去重后的键集合计算。
    ::encode(header, bl);
    ::encode(static_cast<__u32>(keys.size()), bl);
    // 按映射的键序依次追加键和值，与更新指令的到达顺序无关。
    for (auto &[k, v]: keys) {
      ::encode(k, bl);
      ::encode(v, bl);
    }
    return bl;
  }

  // 更新流没有前置操作计数，按输入顺序解释到末尾。
  int update(bufferlist::const_iterator in) {
    // 每轮从上条指令结束的位置读取下一个单字节操作码。
    while (!in.end()) {
      __u8 op;
      decode_or_return(op, in);

      // 修改头部的指令不含键，读完直接转入下一轮。
      if (op == CEPH_OSD_TMAP_HDR) {
	decode_or_return(header, in);
	continue;
      }

      std::string key;
      // 其余指令统一先读键，删除指令无需再读值。
      decode_or_return(key, in);

      // 此处分派没有默认错误分支，未知操作码读完键后会继续循环。
      switch (op) {
      // SET 可新增也可覆盖，直接解码到对应键的值。
      case CEPH_OSD_TMAP_SET: {
	decode_or_return(keys[key], in);
	break;
      }
      // CREATE 只允许新增，前面指令已创建的键也算存在。
      case CEPH_OSD_TMAP_CREATE: {
	// 键冲突立即终止整批更新，不再消费该指令的值。
	if (keys.contains(key)) {
	  return -EEXIST;
	}
	// 通过存在性检查后才创建槽位并读取新值。
	decode_or_return(keys[key], in);
	break;
      }
      // 严格删除须先定位已有键。
      case CEPH_OSD_TMAP_RM: {
	auto kiter = keys.find(key);
	// 缺键返回不存在错误，之前对临时映射的改动不会交给后端。
	if (kiter == keys.end()) {
	  return -ENOENT;
	}
	// 复用已找到的迭代器删除该项。
	keys.erase(kiter);
	break;
      }
      // 宽松删除忽略删除个数，键已不存在也算成功。
      case CEPH_OSD_TMAP_RMSLOPPY: {
	keys.erase(key);
	break;
      }
      }
    }
    return 0;
  }

  // 此成员只是返回成功的占位实现，实际整体替换走下方的解码和重编码。
  int put(bufferlist::const_iterator in) {
    return 0;
  }
};

}

namespace crimson::common {

// 结果在完整对象字节串和负错误码之间二选一。
using do_tmap_up_ret = tl::expected<bufferlist, int>;
// PGBackend 读出旧对象后调用此函数，更新指令与原对象使用不同迭代器。
do_tmap_up_ret do_tmap_up(bufferlist::const_iterator in, bufferlist contents)
{
  detail::TMapContents tmap;
  auto bliter = contents.cbegin();
  // 先还原旧内容，避免把损坏的对象当作空映射更新。
  int r = tmap.decode(bliter);
  // 旧内容解码失败时原样返回错误，不执行任何指令。
  if (r < 0) {
    return tl::unexpected(r);
  }
  // 下一条指令可以看到本批前面各条指令的修改。
  r = tmap.update(in);
  // 任一步失败都放弃临时映射，调用方不会拿到可写回的部分结果。
  if (r < 0) {
    return tl::unexpected(r);
  }
  // 所有指令成功后才生成供 _writefull 使用的完整缓冲区。
  return tmap.encode();
}

// 整体替换沿用增量更新的错误表示。
using do_tmap_up_ret = tl::expected<bufferlist, int>;
// 整体替换直接解释请求中的对象编码，无需先读原对象。
do_tmap_up_ret do_tmap_put(bufferlist::const_iterator in)
{
  detail::TMapContents tmap;
  // 只解码声明的内容，不将尾部多余字节复制到输出。
  int r = tmap.decode(in);
  // 解码错误由 PGBackend 映射为参数无效。
  if (r < 0) {
    return tl::unexpected(r);
  }
  // 重新编码得到规范键序，此处尚未提交存储事务。
  return tmap.encode();
}

}
