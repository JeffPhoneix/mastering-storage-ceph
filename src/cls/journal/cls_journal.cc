// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/int_types.h"
#include "include/buffer.h"
#include "include/encoding.h"
#include "include/intarith.h" // for round_up_to()
#include "common/errno.h"
#include "objclass/objclass.h"
#include "cls/journal/cls_journal_types.h"
#include "cls/journal/cls_journal_ops.h"
#include <errno.h>
#include <iomanip>
#include <map>
#include <string>
#include <sstream>

// 声明动态加载的对象类版本，记录自身的编码版本另由各类型维护。
CLS_VER(1, 0)
CLS_NAME(journal)

using std::string;

using ceph::bufferlist;
using ceph::decode;
using ceph::encode;

namespace {

// 每轮最多扫描 64 个 OMAP 键，筛选后的对外分页另计。
static const uint64_t MAX_KEYS_READ = 64;

// 创建时以此键是否存在判重，值为对象容量的二进制指数。
static const std::string HEADER_KEY_ORDER          = "order";
// 每组并行对象的数量也限制一次提交能携带的位置数。
static const std::string HEADER_KEY_SPLAY_WIDTH    = "splay_width";
// 日志数据池可与头对象所在池不同，负值沿用头对象所在池。
static const std::string HEADER_KEY_POOL_ID        = "pool_id";
// 最早保留的对象组编号随裁剪推进。
static const std::string HEADER_KEY_MINIMUM_SET    = "minimum_set";
// 当前写入的对象组编号给裁剪划定上界。
static const std::string HEADER_KEY_ACTIVE_SET     = "active_set";
// 所有类别共用下一个标签序号，读取该值不会预留号码。
static const std::string HEADER_KEY_NEXT_TAG_TID   = "next_tag_tid";
// 已分配类别的上界不含此值，申请新类别时才递增。
static const std::string HEADER_KEY_NEXT_TAG_CLASS = "next_tag_class";
// 客户端记录依原始字符串标识排序。
static const std::string HEADER_KEY_CLIENT_PREFIX  = "client_";
// 标签独占一段键空间，便于按序分批扫描。
static const std::string HEADER_KEY_TAG_PREFIX     = "tag_";

// 将无符号序号补齐到十六位，使键的字典序与数值顺序一致。
std::string to_hex(uint64_t value) {
  std::ostringstream oss;
  oss << std::setw(16) << std::setfill('0') << std::hex << value;
  return oss.str();
}

// 空标识也会形成完整的客户端键，注销时可据此精确跳过。
std::string key_from_client_id(const std::string &client_id) {
  return HEADER_KEY_CLIENT_PREFIX + client_id;
}

// 标签键只含全局序号，按类别过滤还需读取值。
std::string key_from_tag_tid(uint64_t tag_tid) {
  return HEADER_KEY_TAG_PREFIX + to_hex(tag_tid);
}

// 从标签扫描返回的键中还原序号，供回收前核对。
uint64_t tag_tid_from_key(const std::string &key) {
  std::istringstream iss(key);
  uint64_t id;
  // 略过已由前缀查询限定的部分，再按十六进制解析。
  iss.ignore(HEADER_KEY_TAG_PREFIX.size()) >> std::hex >> id;
  return id;
}

// 按调用方指定的类型解码当前对象的一项头部元数据。
template <typename T>
int read_key(cls_method_context_t hctx, const string &key, T *t,
             bool ignore_enoent = false) {
  bufferlist bl;
  // 通过本次对象类调用的上下文读取 OMAP 原始值。
  int r = cls_cxx_map_get_val(hctx, key, &bl);
  // 缺键时没有可解码的内容，默认将缺失报告给上层。
  if (r == -ENOENT) {
    // 允许缺键时保留调用方原值，成功返回不会初始化输出。
    if (ignore_enoent) {
      r = 0;
    }
    return r;
  // 其他读取错误即使允许缺键也必须上报。
  } else if (r < 0) {
    CLS_ERR("failed to get omap key: %s", key.c_str());
    return r;
  }

  try {
    auto iter = bl.cbegin();
    // 按写入时的类型读取，键本身不携带类型信息。
    decode(*t, iter);
  // 单键值解码失败返回参数错误，批量扫描的损坏记录另报 I/O 错误。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }
  return 0;
}

// 将一个类型化的值写入当前对象操作的 OMAP 更新中。
template <typename T>
int write_key(cls_method_context_t hctx, const string &key, const T &t) {
  bufferlist bl;
  // 先编码值，键和值的外层映射由对象类接口封装。
  encode(t, bl);

  // 复用当前操作上下文，返回成功时外层事务仍需提交。
  int r = cls_cxx_map_set_val(hctx, key, &bl);
  // 写入失败交给方法调用方终止后续更新。
  if (r < 0) {
    CLS_ERR("failed to set omap key: %s", key.c_str());
    return r;
  }
  return 0;
}

// 回收只要求目标标签最终不存在。
int remove_key(cls_method_context_t hctx, const string &key) {
  // 按扫描得到的完整键删除，避免误删同类的其他标签。
  int r = cls_cxx_map_remove_key(hctx, key);
  // 已不存在满足回收目标，其他删除错误仍向上传播。
  if (r < 0 && r != -ENOENT) {
      CLS_ERR("failed to remove key: %s", key.c_str());
      return r;
  }
  return 0;
}

// 用仍参与回放的客户端位置确定各类别需要保留的标签。
int expire_tags(cls_method_context_t hctx, const std::string *skip_client_id) {

  std::string skip_client_key;
  // 注销传入待删标识，创建标签传空指针以纳入所有注册记录。
  if (skip_client_id != nullptr) {
    // 转成完整键后，空字符串标识也能与未指定跳过对象区分。
    skip_client_key = key_from_client_id(*skip_client_id);
  }

  // 最大值表示尚未收集到限制回收的提交位置。
  uint64_t minimum_tag_tid = std::numeric_limits<uint64_t>::max();
  std::string last_read = "";
  bool more;
  // 扫完所有客户端页才知道最慢的位置，不能只看首批。
  do {
    std::map<std::string, bufferlist> vals;
    // 从上页末键之后读取客户端记录，按底层返回的 more 续读。
    int r = cls_cxx_map_get_vals(hctx, last_read, HEADER_KEY_CLIENT_PREFIX,
                                 MAX_KEYS_READ, &vals, &more);
    // 除缺失外的扫描错误会使回收依据不完整，立即退出。
    if (r < 0 && r != -ENOENT) {
      CLS_ERR("failed to retrieve registered clients: %s",
              cpp_strerror(r).c_str());
      return r;
    }

    // 每条记录都可能把可回收范围缩小。
    for (auto &val : vals) {
      // if we are removing a client, skip its commit positions
      // 同一操作中已安排删除的客户端即使仍可读也不参与计算。
      if (val.first == skip_client_key) {
        continue;
      }

      cls::journal::Client client;
      auto iter = val.second.cbegin();
      try {
        // 从注册记录同时取得连接状态和各对象的提交进度。
        decode(client, iter);
      // 无法判断该客户端还需要哪些标签时拒绝继续删除。
      } catch (const ceph::buffer::error &err) {
        CLS_ERR("error decoding registered client: %s",
                val.first.c_str());
        return -EIO;
      }

      // 断开状态保留注册信息，但不约束标签回收。
      if (client.state == cls::journal::CLIENT_STATE_DISCONNECTED) {
        // don't allow a disconnected client to prevent pruning
        continue;
      // 任一参与者尚无位置就结束整个回收过程，外层操作仍可成功。
      } else if (client.commit_position.object_positions.empty()) {
        // cannot prune if one or more clients has an empty commit history
        return 0;
      }

      // 同一客户端的不同对象可能落在不同标签上，须逐个取最小值。
      for (auto object_position : client.commit_position.object_positions) {
        minimum_tag_tid = std::min(minimum_tag_tid, object_position.tag_tid);
      }
    }
    // 以实际读到的末键续扫，即使本页所有客户端都被跳过。
    if (!vals.empty()) {
      last_read = vals.rbegin()->first;
    }
  } while (more);

  // cannot expire tags if a client hasn't committed yet
  // 没有可用位置时不推断所有历史均可删除。
  if (minimum_tag_tid == std::numeric_limits<uint64_t>::max()) {
    return 0;
  }

  // compute the minimum in-use tag for each class
  // 按类别记录扫描到全局边界时最后遇到的序号。
  std::map<uint64_t, uint64_t> minimum_tag_class_to_tids;
  // 先确定保留点，再重扫旧标签，最后结束两轮遍历。
  typedef enum { TAG_PASS_CALCULATE_MINIMUMS,
                 TAG_PASS_SCRUB,
                 TAG_PASS_DONE } TagPass;
  int tag_pass = TAG_PASS_CALCULATE_MINIMUMS;
  // 从标签前缀之后起步，包含编号为零的标签。
  last_read = HEADER_KEY_TAG_PREFIX;
  do {
    std::map<std::string, bufferlist> vals;
    // 两轮共用同一分页方式，跨页保留各类别的计算结果。
    int r = cls_cxx_map_get_vals(hctx, last_read, HEADER_KEY_TAG_PREFIX,
                             MAX_KEYS_READ, &vals, &more);
    // 无法读全标签时把错误传回创建或注销操作。
    if (r < 0 && r != -ENOENT) {
      CLS_ERR("failed to retrieve tags: %s", cpp_strerror(r).c_str());
      return r;
    }

    // 按键升序处理，后遇到的同类记录会覆盖先前候选。
    for (auto &val : vals) {
      cls::journal::Tag tag;
      auto iter = val.second.cbegin();
      try {
        // 解码值中的类别和序号，不能只凭键判断保留点。
        decode(tag, iter);
      // 损坏的标签会使两轮扫描都无法可靠进行。
      } catch (const ceph::buffer::error &err) {
        CLS_ERR("error decoding tag: %s", val.first.c_str());
        return -EIO;
      }

      // 键值序号不符会破坏按序提前停止的依据，拒绝回收。
      if (tag.tid != tag_tid_from_key(val.first)) {
        CLS_ERR("tag tid mismatched: %s", val.first.c_str());
        return -EINVAL;
      }

      // 第一轮先记入当前标签，连首次达到边界的记录也参与计算。
      if (tag_pass == TAG_PASS_CALCULATE_MINIMUMS) {
        minimum_tag_class_to_tids[tag.tag_class] = tag.tid;
      // 第二轮只删严格早于本类别保留点的记录。
      } else if (tag_pass == TAG_PASS_SCRUB &&
                 tag.tid < minimum_tag_class_to_tids[tag.tag_class]) {
        // 删除使用已核对的原键，失败时停止当前方法。
        r = remove_key(hctx, val.first);
        if (r < 0) {
          return r;
        }
      }

      // 到达或越过最小提交序号后，本轮无需再看后续标签。
      if (tag.tid >= minimum_tag_tid) {
        // no need to check for tag classes beyond this point
        vals.clear();
        // 强制结束分页，即使底层还可读到更多键。
        more = false;
        break;
      }
    }

    // 本轮结束后重置游标，使清理从最早的标签开始。
    if (tag_pass != TAG_PASS_DONE && !more) {
      last_read = HEADER_KEY_TAG_PREFIX;
      ++tag_pass;
    // 本轮尚未结束时沿用末键，不能提前切换到删除阶段。
    } else if (!vals.empty()) {
      last_read = vals.rbegin()->first;
    }
  } while (tag_pass != TAG_PASS_DONE);
  return 0;
}

// 取一页注册记录并合入调用方的有序集合。
int get_client_list_range(cls_method_context_t hctx,
                          std::set<cls::journal::Client> *clients,
                          std::string start_after, uint64_t max_return) {
  std::string last_read;
  // 空串代表从头开始，非空游标才转换成排他的 OMAP 起点。
  if (!start_after.empty()) {
    last_read = key_from_client_id(start_after);
  }

  std::map<std::string, bufferlist> vals;
  bool more;
  // 只发起一次范围读取，调用方按返回条数自行决定是否翻页。
  int r = cls_cxx_map_get_vals(hctx, last_read, HEADER_KEY_CLIENT_PREFIX,
                               max_return, &vals, &more);
  // 读取失败直接返回，不能把失败当成空页。
  if (r < 0) {
    CLS_ERR("failed to retrieve omap values: %s", cpp_strerror(r).c_str());
    return r;
  }

  // 逐项还原注册记录，调用方需在整页成功后使用结果。
  for (std::map<std::string, bufferlist>::iterator it = vals.begin();
       it != vals.end(); ++it) {
    try {
      auto iter = it->second.cbegin();

      cls::journal::Client client;
      // 客户端标识也保存在值内，集合按该标识排序去重。
      decode(client, iter);
      clients->insert(client);
    // 解码失败返回 I/O 错误，先前插入的条目仍在输出集合中。
    } catch (const ceph::buffer::error &err) {
      CLS_ERR("could not decode client '%s': %s", it->first.c_str(),
              err.what());
      return -EIO;
    }
  }

  return 0;
}

// 为新注册者选取已有客户端中进度靠后的整组位置。
int find_min_commit_position(cls_method_context_t hctx,
                             cls::journal::ObjectSetPosition *minset) {
  int r;
  // 首个有效位置直接成为候选，零序号本身也可能有效。
  bool valid = false;
  std::string start_after = "";
  uint64_t tag_tid = 0, entry_tid = 0;

  // 分页比较各客户端的最新提交，跨页沿用候选序号。
  while (true) {
    std::set<cls::journal::Client> batch;

    // 与客户端列表共用页大小和按标识续读的规则。
    r = get_client_list_range(hctx, &batch, start_after, cls::journal::JOURNAL_MAX_RETURN);
    // 读错时保留错误码，空页则正常结束。
    if ((r < 0) || batch.empty()) {
      break;
    }

    // 先保存整页末尾的标识，内层提前退出也会越过本页。
    start_after = batch.rbegin()->id;
    // update the (minimum) commit position from this batch of clients
    for (const auto &client : batch) {
      // 断开客户端的旧进度不作为新注册者的起点。
      if (client.state == cls::journal::CLIENT_STATE_DISCONNECTED) {
        continue;
      }
      const auto &object_set_position = client.commit_position;
      // 空历史清空输出并只跳出本页遍历，已有比较基准仍保留。
      if (object_set_position.object_positions.empty()) {
	*minset = cls::journal::ObjectSetPosition();
	break;
      }
      // 列表按提交时间倒序排列，取首项代表该客户端最新进度。
      cls::journal::ObjectPosition first = object_set_position.object_positions.front();

      // least tag_tid (or least entry_tid for matching tag_tid)
      // 先比标签再比条目，跨客户端选择时不按对象号排序。
      if (!valid || (tag_tid > first.tag_tid) || ((tag_tid == first.tag_tid) && (entry_tid > first.entry_tid))) {
	tag_tid = first.tag_tid;
	entry_tid = first.entry_tid;
	// 一并复制该客户端的其他位置，保持原有提交次序。
	*minset = cls::journal::ObjectSetPosition(object_set_position);
	valid = true;
      }
    }

    // got the last batch, we're done
    // 短页结束查找，满页即使遇到空历史也会继续取下一页。
    if (batch.size() < cls::journal::JOURNAL_MAX_RETURN) {
      break;
    }
  }

  // 将范围读取的最终状态交给注册方法，失败时不写新记录。
  return r;
}

} // anonymous namespace

/**
 * Input:
 * @param order (uint8_t) - bits to shift to compute the object max size
 * @param splay width (uint8_t) - number of active journal objects
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 在日志头对象上初始化布局、对象组边界和标签计数器。
int journal_create(cls_method_context_t hctx, bufferlist *in, bufferlist *out) {
  uint8_t order;
  uint8_t splay_width;
  int64_t pool_id;
  try {
    auto iter = in->cbegin();
    // 按创建请求约定依次读取容量指数、组宽和有符号数据池编号。
    decode(order, iter);
    decode(splay_width, iter);
    decode(pool_id, iter);
  // 任一字段解码失败都在写入头部之前返回。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  bufferlist stored_orderbl;
  // 只探测容量键是否存在，无需解码旧布局。
  int r = cls_cxx_map_get_val(hctx, HEADER_KEY_ORDER, &stored_orderbl);
  // 已有容量键即拒绝重复创建，避免重置现有进度。
  if (r >= 0) {
    CLS_ERR("journal already exists");
    return -EEXIST;
  // 只有明确缺键才允许初始化，其他错误原样返回。
  } else if (r != -ENOENT) {
    return r;
  }

  // 先记录对象容量指数，后续注册也用它确认日志头已创建。
  r = write_key(hctx, HEADER_KEY_ORDER, order);
  if (r < 0) {
    return r;
  }

  // 保存每组的对象数，供提交时检查位置数量。
  r = write_key(hctx, HEADER_KEY_SPLAY_WIDTH, splay_width);
  if (r < 0) {
    return r;
  }

  // 保留池编号的符号，供打开日志时选择数据池。
  r = write_key(hctx, HEADER_KEY_POOL_ID, pool_id);
  if (r < 0) {
    return r;
  }

  // 新日志从第零组开始写入。
  uint64_t object_set = 0;
  r = write_key(hctx, HEADER_KEY_ACTIVE_SET, object_set);
  if (r < 0) {
    return r;
  }

  // 初始保留范围只含当前组，两个边界使用相同编号。
  r = write_key(hctx, HEADER_KEY_MINIMUM_SET, object_set);
  if (r < 0) {
    return r;
  }

  // 首个标签可用序号为零。
  uint64_t tag_id = 0;
  r = write_key(hctx, HEADER_KEY_NEXT_TAG_TID, tag_id);
  if (r < 0) {
    return r;
  }

  // 类别另行从零分配，复用已有类别不会消耗类别号。
  r = write_key(hctx, HEADER_KEY_NEXT_TAG_CLASS, tag_id);
  if (r < 0) {
    return r;
  }
  // 所有头键更新都已加入当前操作，方法没有额外返回体。
  return 0;
}

/**
 * Input:
 * none
 *
 * Output:
 * order (uint8_t)
 * @returns 0 on success, negative error code on failure
 */
// 读取创建时约定的对象容量指数。
int journal_get_order(cls_method_context_t hctx, bufferlist *in,
                      bufferlist *out) {
  uint8_t order;
  // 缺少布局键时将错误交给组合读取，不能用零替代。
  int r = read_key(hctx, HEADER_KEY_ORDER, &order);
  if (r < 0) {
    return r;
  }

  // 回传单字节指数，调用方据此计算字节容量。
  encode(order, *out);
  return 0;
}

/**
 * Input:
 * none
 *
 * Output:
 * splay_width (uint8_t)
 * @returns 0 on success, negative error code on failure
 */
// 读取每个对象组并行使用的对象数。
int journal_get_splay_width(cls_method_context_t hctx, bufferlist *in,
                            bufferlist *out) {
  uint8_t splay_width;
  // 组宽来自创建时的布局，读取失败就中止本项。
  int r = read_key(hctx, HEADER_KEY_SPLAY_WIDTH, &splay_width);
  if (r < 0) {
    return r;
  }

  // 返回单字节组宽，紧随组合请求中的容量指数。
  encode(splay_width, *out);
  return 0;
}

/**
 * Input:
 * none
 *
 * Output:
 * pool_id (int64_t)
 * @returns 0 on success, negative error code on failure
 */
// 查出日志条目所在的数据池编号。
int journal_get_pool_id(cls_method_context_t hctx, bufferlist *in,
                            bufferlist *out) {
  int64_t pool_id = 0;
  // 即使局部变量初值为零，缺键也必须返回错误。
  int r = read_key(hctx, HEADER_KEY_POOL_ID, &pool_id);
  if (r < 0) {
    return r;
  }

  // 按有符号的八字节整数返回，保留负值的选池语义。
  encode(pool_id, *out);
  return 0;
}

/**
 * Input:
 * none
 *
 * Output:
 * object set (uint64_t)
 * @returns 0 on success, negative error code on failure
 */
// 读取当前仍保留的最早对象组编号。
int journal_get_minimum_set(cls_method_context_t hctx, bufferlist *in,
                            bufferlist *out) {
  uint64_t minimum_set;
  // 裁剪边界不可读时不向回放方提供推测值。
  int r = read_key(hctx, HEADER_KEY_MINIMUM_SET, &minimum_set);
  if (r < 0) {
    return r;
  }

  // 返回组号，换算为具体对象号还需组宽。
  encode(minimum_set, *out);
  return 0;
}

/**
 * Input:
 * @param object set (uint64_t)
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 校验裁剪进度，只允许在活动组以内向前移动下界。
int journal_set_minimum_set(cls_method_context_t hctx, bufferlist *in,
                            bufferlist *out) {
  uint64_t object_set;
  try {
    auto iter = in->cbegin();
    // 请求携带目标组号，解码失败时尚未更改边界。
    decode(object_set, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  uint64_t current_active_set;
  // 先读取当前写入组，确定允许的最高下界。
  int r = read_key(hctx, HEADER_KEY_ACTIVE_SET, &current_active_set);
  if (r < 0) {
    return r;
  }

  // 可以裁到活动组本身，越过它才属于非法范围。
  if (current_active_set < object_set) {
    CLS_LOG(10, "active object set earlier than minimum: %" PRIu64
            " < %" PRIu64, current_active_set, object_set);
    return -EINVAL;
  }

  uint64_t current_minimum_set;
  // 核对已记录的裁剪进度，防止旧请求令已淘汰的组重新可见。
  r = read_key(hctx, HEADER_KEY_MINIMUM_SET, &current_minimum_set);
  if (r < 0) {
    return r;
  }

  // 重复设置同一边界直接成功，不产生额外写入。
  if (object_set == current_minimum_set) {
    return 0;
  // 落后于已生效的下界表示请求过期。
  } else if (object_set < current_minimum_set) {
    CLS_ERR("object number earlier than current object: %" PRIu64 " < %" PRIu64,
            object_set, current_minimum_set);
    return -ESTALE;
  }

  // 只更新头部下界，数据对象的删除由其他路径负责。
  r = write_key(hctx, HEADER_KEY_MINIMUM_SET, object_set);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * none
 *
 * Output:
 * object set (uint64_t)
 * @returns 0 on success, negative error code on failure
 */
// 返回写入方当前选择的对象组。
int journal_get_active_set(cls_method_context_t hctx, bufferlist *in,
                           bufferlist *out) {
  uint64_t active_set;
  // 活动组缺失时让整次读取感知错误。
  int r = read_key(hctx, HEADER_KEY_ACTIVE_SET, &active_set);
  if (r < 0) {
    return r;
  }

  // 编码为组号，供可变元数据读取在下界之后解码。
  encode(active_set, *out);
  return 0;
}

/**
 * Input:
 * @param object set (uint64_t)
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 推进日志写入组并拒绝回退到已裁剪的范围。
int journal_set_active_set(cls_method_context_t hctx, bufferlist *in,
                           bufferlist *out) {
  uint64_t object_set;
  try {
    auto iter = in->cbegin();
    decode(object_set, iter);
  // 按无符号组号解码目标，格式不符直接拒绝。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  uint64_t current_minimum_set;
  // 先检查保留范围，避免重新启用已淘汰的组。
  int r = read_key(hctx, HEADER_KEY_MINIMUM_SET, &current_minimum_set);
  if (r < 0) {
    return r;
  }

  // 低于保留下界优先报范围错误，尚未比较活动组新旧。
  if (current_minimum_set > object_set) {
    CLS_ERR("minimum object set later than active: %" PRIu64
            " > %" PRIu64, current_minimum_set, object_set);
    return -EINVAL;
  }

  uint64_t current_active_set;
  // 读取当前活动组以判断请求是重放、过期还是推进。
  r = read_key(hctx, HEADER_KEY_ACTIVE_SET, &current_active_set);
  if (r < 0) {
    return r;
  }

  // 与当前组相同可以幂等成功。
  if (object_set == current_active_set) {
    return 0;
  // 仍在保留范围内但落后于活动组时返回过期错误。
  } else if (object_set < current_active_set) {
    CLS_ERR("object number earlier than current object: %" PRIu64 " < %" PRIu64,
            object_set, current_active_set);
    return -ESTALE;
  }

  // 这里只要求前进，允许一次跨过多个组号。
  r = write_key(hctx, HEADER_KEY_ACTIVE_SET, object_set);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param id (string) - unique client id
 *
 * Output:
 * cls::journal::Client
 * @returns 0 on success, negative error code on failure
 */
// 按客户端标识返回包含提交进度和状态的注册记录。
int journal_get_client(cls_method_context_t hctx, bufferlist *in,
                       bufferlist *out) {
  std::string id;
  try {
    auto iter = in->cbegin();
    // 输入为原始字符串标识，编码无效时拒绝查询。
    decode(id, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  // 由服务端补上客户端前缀，调用方无需了解键布局。
  std::string key(key_from_client_id(id));
  cls::journal::Client client;
  // 未注册时向上返回缺键错误，不构造默认客户端。
  int r = read_key(hctx, key, &client);
  if (r < 0) {
    return r;
  }

  // 完整记录与列表中的单个元素共用编码。
  encode(client, *out);
  return 0;
}

/**
 * Input:
 * @param id (string) - unique client id
 * @param data (bufferlist) - opaque data associated to client
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 为未占用的客户端标识建立初始提交进度。
int journal_client_register(cls_method_context_t hctx, bufferlist *in,
                            bufferlist *out) {
  std::string id;
  bufferlist data;
  try {
    auto iter = in->cbegin();
    // 标识之后的私有数据由上层解释，对象类只保存字节。
    decode(id, iter);
    decode(data, iter);
  // 请求不完整时不进行查重或注册。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  uint8_t order;
  // 先验证日志头的容量键可读，避免在空对象上单独创建注册记录。
  int r = read_key(hctx, HEADER_KEY_ORDER, &order);
  if (r < 0) {
    return r;
  }

  std::string key(key_from_client_id(id));
  bufferlist stored_clientbl;
  // 直接查原始键即可判重，无需解析已有客户端的状态。
  r = cls_cxx_map_get_val(hctx, key, &stored_clientbl);
  // 即使原客户端已经断开，其标识仍然被占用。
  if (r >= 0) {
    CLS_ERR("duplicate client id: %s", id.c_str());
    return -EEXIST;
  // 仅在确定键不存在后计算新客户端的起点。
  } else if (r != -ENOENT) {
    return r;
  }

  cls::journal::ObjectSetPosition minset;
  // 从已注册的参与者选取整组提交历史，无候选时保持空列表。
  r = find_min_commit_position(hctx, &minset);
  // 不能可靠取得进度时取消注册写入。
  if (r < 0)
    return r;

  // 新记录默认处于连接状态，后续回收会考虑其进度。
  cls::journal::Client client(id, data, minset);
  // 将标识、私有数据和继承的位置作为一个值保存。
  r = write_key(hctx, key, client);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param id (string) - unique client id
 * @param data (bufferlist) - opaque data associated to client
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 只替换已注册客户端的私有数据。
int journal_client_update_data(cls_method_context_t hctx, bufferlist *in,
                               bufferlist *out) {
  std::string id;
  bufferlist data;
  try {
    auto iter = in->cbegin();
    decode(id, iter);
    // 先取目标标识，再取整段替换内容，空内容也可编码。
    decode(data, iter);
  } catch (const ceph::buffer::error &err) {
    // 无法还原请求时保留旧记录。
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  std::string key(key_from_client_id(id));
  cls::journal::Client client;
  // 读出完整记录以保留提交位置和状态，缺键时不自动注册。
  int r = read_key(hctx, key, &client);
  if (r < 0) {
    return r;
  }

  // 替换整个数据字段，未对其中字节执行合并。
  client.data = data;
  // 通过原键回写，失败由发起更新的调用方处理。
  r = write_key(hctx, key, client);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param id (string) - unique client id
 * @param state (uint8_t) - client state
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 修改注册状态，改变后续选择进度和回收标签时的参与资格。
int journal_client_update_state(cls_method_context_t hctx, bufferlist *in,
                                bufferlist *out) {
  std::string id;
  cls::journal::ClientState state;
  bufferlist data;
  try {
    auto iter = in->cbegin();
    // 先确定目标客户端，再按协议读取单字节状态。
    decode(id, iter);
    uint8_t state_raw;
    decode(state_raw, iter);
    // 转换前没有显式检查状态是否属于已列出的枚举值。
    state = static_cast<cls::journal::ClientState>(state_raw);
  // 状态字节缺失等解码错误按非法输入返回。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  std::string key(key_from_client_id(id));
  cls::journal::Client client;
  // 只允许修改已有记录，以便保留私有数据和历史位置。
  int r = read_key(hctx, key, &client);
  if (r < 0) {
    return r;
  }

  // 切换状态本身不清除进度，也不立即触发标签回收。
  client.state = state;
  // 将新状态随完整客户端记录写回原键。
  r = write_key(hctx, key, client);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param id (string) - unique client id
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 移除注册记录，并按剩余客户端的进度回收标签。
int journal_client_unregister(cls_method_context_t hctx, bufferlist *in,
                              bufferlist *out) {
  std::string id;
  try {
    auto iter = in->cbegin();
    // 从请求解出待注销的字符串标识，失败时不执行删除。
    decode(id, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  std::string key(key_from_client_id(id));
  bufferlist bl;
  // 先探测注册键，重复注销会返回缺失错误。
  int r = cls_cxx_map_get_val(hctx, key, &bl);
  if (r < 0) {
    CLS_ERR("client is not registered: %s", id.c_str());
    return r;
  }

  // 在本次对象操作中安排删除，失败时不进入标签扫描。
  r = cls_cxx_map_remove_key(hctx, key);
  if (r < 0) {
    CLS_ERR("failed to remove omap key: %s", key.c_str());
    return r;
  }

  // prune expired tags
  // 显式排除刚注销的标识，避免扫描仍读到旧值时受其约束。
  r = expire_tags(hctx, &id);
  // 回收失败也作为本次注销方法的错误返回。
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param client_id (uint64_t) - unique client id
 * @param commit_position (ObjectSetPosition)
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 用请求中的整组位置替换客户端的提交历史。
int journal_client_commit(cls_method_context_t hctx, bufferlist *in,
                          bufferlist *out) {
  std::string id;
  cls::journal::ObjectSetPosition commit_position;
  try {
    auto iter = in->cbegin();
    // 线上标识按字符串解码，随后是带版本的对象组位置。
    decode(id, iter);
    decode(commit_position, iter);
  // 两部分必须都能解码，才继续读取布局。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  uint8_t splay_width;
  // 用头部保存的组宽限制位置总数。
  int r = read_key(hctx, HEADER_KEY_SPLAY_WIDTH, &splay_width);
  if (r < 0) {
    return r;
  }
  // 只检查数量上界，空列表和恰好等于组宽的列表均可通过。
  if (commit_position.object_positions.size() > splay_width) {
    CLS_ERR("too many object positions");
    return -EINVAL;
  }

  // 由标识定位注册记录，提交不能隐式创建客户端。
  std::string key(key_from_client_id(id));
  cls::journal::Client client;
  // 取回原位置用于判重，同时保留状态和私有数据。
  r = read_key(hctx, key, &client);
  if (r < 0) {
    return r;
  }

  // 相同顺序的全部位置一致时无需回写。
  if (client.commit_position == commit_position) {
    return 0;
  }

  // 这里没有检查进度单调性，较早的不同位置也会替换原值。
  client.commit_position = commit_position;
  // 更新注册键并返回写入状态，此处不顺带清理旧标签。
  r = write_key(hctx, key, client);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param start_after (string)
 * @param max_return (uint64_t)
 *
 * Output:
 * clients (set<cls::journal::Client>) - collection of registered clients
 * @returns 0 on success, negative error code on failure
 */
// 返回按客户端标识排序的一页注册记录。
int journal_client_list(cls_method_context_t hctx, bufferlist *in,
                        bufferlist *out) {
  std::string start_after;
  uint64_t max_return;
  try {
    auto iter = in->cbegin();
    // 游标后跟本页条数上限，缺少任一字段都拒绝读取。
    decode(start_after, iter);
    decode(max_return, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  std::set<cls::journal::Client> clients;
  // 从游标之后取一页，失败时不编码部分集合。
  int r = get_client_list_range(hctx, &clients, start_after, max_return);
  if (r < 0)
    return r;

  // 应答只含集合，未另附是否还有下一页的标志。
  encode(clients, *out);
  return 0;
}

/**
 * Input:
 * none
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 查询下一次创建标签时需要提交的候选序号。
int journal_get_next_tag_tid(cls_method_context_t hctx, bufferlist *in,
                             bufferlist *out) {
  uint64_t tag_tid;
  // 读取共享计数器，不在查询时递增。
  int r = read_key(hctx, HEADER_KEY_NEXT_TAG_TID, &tag_tid);
  if (r < 0) {
    return r;
  }

  // 返回候选值，创建时仍需重新校验。
  encode(tag_tid, *out);
  return 0;
}

/**
 * Input:
 * @param tag_tid (uint64_t)
 *
 * Output:
 * cls::journal::Tag
 * @returns 0 on success, negative error code on failure
 */
// 按全局序号读取一条完整标签记录。
int journal_get_tag(cls_method_context_t hctx, bufferlist *in,
                    bufferlist *out) {
  uint64_t tag_tid;
  try {
    auto iter = in->cbegin();
    // 查询参数只有标签序号，类别无需事先知道。
    decode(tag_tid, iter);
  // 错误输入不会进入键查找。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  // 使用与创建时相同的定宽十六进制后缀。
  std::string key(key_from_tag_tid(tag_tid));
  cls::journal::Tag tag;
  // 从未创建或已经回收的标签均可能返回缺键。
  int r = read_key(hctx, key, &tag);
  if (r < 0) {
    return r;
  }

  // 将实际类别和上层数据连同序号返回。
  encode(tag, *out);
  return 0;
}

/**
 * Input:
 * @param tag_tid (uint64_t)
 * @param tag_class (uint64_t)
 * @param data (bufferlist)
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 */
// 校验候选序号并在同一头对象操作中分配类别、回收历史和写入标签。
int journal_tag_create(cls_method_context_t hctx, bufferlist *in,
                       bufferlist *out) {
  uint64_t tag_tid;
  uint64_t tag_class;
  bufferlist data;
  try {
    auto iter = in->cbegin();
    // 创建方提供预读的序号、类别请求和不透明载荷。
    decode(tag_tid, iter);
    decode(tag_class, iter);
    decode(data, iter);
  // 请求不完整时不消耗任何计数器。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  std::string key(key_from_tag_tid(tag_tid));
  bufferlist stored_tag_bl;
  // 优先探测目标键，区分现存标签和序号不匹配。
  int r = cls_cxx_map_get_val(hctx, key, &stored_tag_bl);
  // 已有同号记录时直接返回重复错误，即使计数器已经前进。
  if (r >= 0) {
    CLS_ERR("duplicate tag id: %" PRIu64, tag_tid);
    return -EEXIST;
  // 只有缺键才继续验证序号，读取故障不能视为号码可用。
  } else if (r != -ENOENT) {
    return r;
  }

  // verify tag tid ordering
  uint64_t next_tag_tid;
  // 重新读取共享序号，客户端此前查询的值可能已经过期。
  r = read_key(hctx, HEADER_KEY_NEXT_TAG_TID, &next_tag_tid);
  if (r < 0) {
    return r;
  }
  // 键不存在也不能跳号或复用已回收序号，上层可重新取号。
  if (tag_tid != next_tag_tid) {
    CLS_LOG(5, "out-of-order tag sequence: %" PRIu64, tag_tid);
    return -ESTALE;
  }

  uint64_t next_tag_class;
  // 类别计数器同时充当已有类别的排他上界。
  r = read_key(hctx, HEADER_KEY_NEXT_TAG_CLASS, &next_tag_class);
  if (r < 0) {
    return r;
  }

  // 只有特殊哨兵才请求分配新类别。
  if (tag_class == cls::journal::Tag::TAG_CLASS_NEW) {
    // allocate a new tag class
    // 以实际分配号替换哨兵，持久化记录中保存该结果。
    tag_class = next_tag_class;
    // 将类别上界前移，写入失败就停止创建。
    r = write_key(hctx, HEADER_KEY_NEXT_TAG_CLASS, tag_class + 1);
    if (r < 0) {
      return r;
    }
  } else {
    // verify tag class range
    // 显式类别必须已分配，等于下一可用号也不能直接使用。
    if (tag_class >= next_tag_class) {
      CLS_ERR("out-of-sequence tag class: %" PRIu64, tag_class);
      return -EINVAL;
    }
  }

  // prune expired tags
  // 创建路径不排除特定客户端，回收依据取自现有提交位置。
  r = expire_tags(hctx, nullptr);
  // 回收出错时不再推进标签序号。
  if (r < 0) {
    return r;
  }

  // update tag tid sequence
  // 所有类别共享同一序列，成功创建每个标签都需推进一次。
  r = write_key(hctx, HEADER_KEY_NEXT_TAG_TID, tag_tid + 1);
  if (r < 0) {
    return r;
  }

  // write tag structure
  // 按实际类别构造记录，新类别的调用者可再按序号读回。
  cls::journal::Tag tag(tag_tid, tag_class, data);
  key = key_from_tag_tid(tag_tid);
  // 将记录和之前的计数器更新放在同一操作中，失败向外层返回。
  r = write_key(hctx, key, tag);
  if (r < 0) {
    return r;
  }
  return 0;
}

/**
 * Input:
 * @param start_after_tag_tid (uint64_t) - first tag tid
 * @param max_return (uint64_t) - max tags to return
 * @param client_id (std::string) - client id filter
 * @param tag_class (boost::optional<uint64_t> - optional tag class filter
 *
 * Output:
 * std::set<cls::journal::Tag> - collection of tags
 * @returns 0 on success, negative error code on failure
 */
// 按指定客户端的提交历史计算各类别的可见起点，再筛出一页标签。
int journal_tag_list(cls_method_context_t hctx, bufferlist *in,
                     bufferlist *out) {
  uint64_t start_after_tag_tid;
  uint64_t max_return;
  std::string client_id;
  boost::optional<uint64_t> tag_class(0);

  // handle compiler false positive about use-before-init
  // 未指定类别时保留所有类别，显式类别零仍是有效过滤条件。
  tag_class = boost::none;
  try {
    auto iter = in->cbegin();
    // 按游标、页长、客户端标识、可选类别的顺序读取查询。
    decode(start_after_tag_tid, iter);
    decode(max_return, iter);
    decode(client_id, iter);
    decode(tag_class, iter);
  // 任一字段解码失败都不能据此推算可见范围。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  // calculate the minimum tag within client's commit position
  // 最大值表示尚无已提交标签可作为筛选边界。
  uint64_t minimum_tag_tid = std::numeric_limits<uint64_t>::max();
  cls::journal::Client client;
  // 查询依赖指定客户端的记录，缺失时不能退化为列出全部标签。
  int r = read_key(hctx, key_from_client_id(client_id), &client);
  if (r < 0) {
    return r;
  }

  // 取所有对象位置中的最小序号，不只看最新提交的一项。
  for (auto object_position : client.commit_position.object_positions) {
    minimum_tag_tid = std::min(minimum_tag_tid, object_position.tag_tid);
  }

  // compute minimum tags in use per-class
  // 结果集合按全局序号排序并去重。
  std::set<cls::journal::Tag> tags;
  // 各类别分别保存边界附近仍需向该客户端展示的起始标签。
  std::map<uint64_t, uint64_t> minimum_tag_class_to_tids;
  typedef enum { TAG_PASS_CALCULATE_MINIMUMS,
                 TAG_PASS_LIST,
                 TAG_PASS_DONE } TagPass;
  // 没有历史就直接列举，否则先从头计算每个类别的起点。
  int tag_pass = (minimum_tag_tid == std::numeric_limits<uint64_t>::max() ?
    TAG_PASS_LIST : TAG_PASS_CALCULATE_MINIMUMS);
  // 第一轮不能从外部游标开始，否则会漏掉较早的类别保留点。
  std::string last_read = HEADER_KEY_TAG_PREFIX;
  do {
    std::map<std::string, bufferlist> vals;
    bool more;
    // 内部分批扫描固定数量的键，外部页长只约束筛选后的结果。
    r = cls_cxx_map_get_vals(hctx, last_read, HEADER_KEY_TAG_PREFIX,
                             MAX_KEYS_READ, &vals, &more);
    // 读取失败且并非缺失时终止查询，不返回残缺的一页。
    if (r < 0 && r != -ENOENT) {
      CLS_ERR("failed to retrieve tags: %s", cpp_strerror(r).c_str());
      return r;
    }

    // 每批按键顺序检查标签，两轮都要取得值中的类别。
    for (auto &val : vals) {
      cls::journal::Tag tag;
      auto iter = val.second.cbegin();
      try {
        // 即使本批已凑满返回数量，循环余下的记录仍会解码。
        decode(tag, iter);
      // 扫描遇到损坏记录时将存储内容错误报告给调用方。
      } catch (const ceph::buffer::error &err) {
        CLS_ERR("error decoding tag: %s", val.first.c_str());
        return -EIO;
      }

      // 计算阶段以同类更晚的记录覆盖之前的候选起点。
      if (tag_pass == TAG_PASS_CALCULATE_MINIMUMS) {
        minimum_tag_class_to_tids[tag.tag_class] = tag.tid;

        // completed calculation of tag class minimums
        // 首次达到或超过提交边界的标签已计入，此时结束第一轮。
        if (tag.tid >= minimum_tag_tid) {
          vals.clear();
          more = false;
          break;
        }
      // 列举阶段才应用调用方的分页和类别限制。
      } else if (tag_pass == TAG_PASS_LIST) {
        // 零游标表示从头列举，非零游标才排除自身及更早的标签。
        if (start_after_tag_tid != 0 && tag.tid <= start_after_tag_tid) {
          continue;
        }

        // 未见过的类别默认从零开始，已见类别包含起点自身。
        if (tag.tid >= minimum_tag_class_to_tids[tag.tag_class] &&
            (!tag_class || *tag_class == tag.tag_class)) {
          // 通过起点与类别两项检查后才计入本页。
          tags.insert(tag);
        }
        // 插入后才检查上限，零上限也可能放入第一条匹配记录。
        if (tags.size() >= max_return) {
          // 标记完成会阻止继续插入和翻页，但不会跳出本批循环。
          tag_pass = TAG_PASS_DONE;
        }
      }
    }

    // 当前轮读尽时重置游标，转入列举或结束。
    if (tag_pass != TAG_PASS_DONE && !more) {
      last_read = HEADER_KEY_TAG_PREFIX;
      ++tag_pass;
    // 仍有下一批时按读到的末键续扫，过滤掉的键也要越过。
    } else if (!vals.empty()) {
      last_read = vals.rbegin()->first;
    }
  } while (tag_pass != TAG_PASS_DONE);

  // 只编码这一页集合，调用方从最后一项取得续读序号。
  encode(tags, *out);
  return 0;
}

/**
 * Input:
 * @param soft_max_size (uint64_t)
 *
 * Output:
 * @returns 0 if object size less than max, negative error code otherwise
 */
// 兼容写入路径将此检查放在同一操作的普通追加之前。
int journal_object_guard_append(cls_method_context_t hctx, bufferlist *in,
                                bufferlist *out) {
  uint64_t soft_max_size;
  try {
    auto iter = in->cbegin();
    // 上限以字节为单位，当前请求不含将要追加的数据长度。
    decode(soft_max_size, iter);
  // 参数损坏时让后续追加失去放行条件。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  uint64_t size;
  time_t mtime;
  // 在目标数据对象上查询追加前的大小，修改时间不参与判断。
  int r = cls_cxx_stat(hctx, &size, &mtime);
  // 对象尚未创建就直接放行，不再与上限比较。
  if (r == -ENOENT) {
    return 0;
  // 其他查询错误无法确认剩余空间，交给外层操作处理。
  } else if (r < 0) {
    CLS_ERR("failed to stat object: %s", cpp_strerror(r).c_str());
    return r;
  }

  // 当前大小达到上限即报溢出，仍低于上限时允许整批追加。
  if (size >= soft_max_size) {
    CLS_LOG(5, "journal object full: %" PRIu64 " >= %" PRIu64,
            size, soft_max_size);
    return -EOVERFLOW;
  }
  return 0;
}

/**
 * Input:
 * @param soft_max_size (uint64_t)
 * @param data (bufferlist) data to append
 *
 * Output:
 * @returns 0 on success, negative error code on failure
 * @returns -EOVERFLOW if object size is equal or more than soft_max_size
 */
// 在数据对象末尾写入整批日志，并按兼容级别决定是否对齐尾部。
int journal_object_append(cls_method_context_t hctx, bufferlist *in,
                          bufferlist *out) {
  uint64_t soft_max_size;
  bufferlist data;
  try {
    auto iter = in->cbegin();
    // 先读字节软上限，再取本次合并的条目数据。
    decode(soft_max_size, iter);
    decode(data, iter);
  // 解码失败发生在查询对象和写入之前。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("failed to decode input parameters: %s", err.what());
    return -EINVAL;
  }

  // 对象不存在时以零为起始长度，仍需执行软上限检查。
  uint64_t size = 0;
  int r = cls_cxx_stat(hctx, &size, nullptr);
  // 除缺失外的查询错误都无法确定写入偏移。
  if (r < 0 && r != -ENOENT) {
    CLS_ERR("append: failed to stat object: %s", cpp_strerror(r).c_str());
    return r;
  }

  // 仅比较旧长度，本批数据和后续填充都可能越过软上限。
  if (size >= soft_max_size) {
    CLS_LOG(5, "journal object full: %" PRIu64 " >= %" PRIu64,
            size, soft_max_size);
    return -EOVERFLOW;
  }

  // 取当前逻辑末尾为字节偏移，上次追加的填充已计入长度。
  auto offset = size;
  // 在当前对象操作内写入有效载荷，并提示无需长期保留缓存。
  r = cls_cxx_write2(hctx, offset, data.length(), &data,
                     CEPH_OSD_OP_FLAG_FADVISE_DONTNEED);
  // 写入失败直接传回错误，不再尝试扩展尾部。
  if (r < 0) {
    CLS_ERR("append: error when writing: %s", cpp_strerror(r).c_str());
    return r;
  }

  // 最低兼容客户端早于 Octopus 时保留紧凑布局，跳过填充。
  if (cls_get_min_compatible_client(hctx) < ceph_release_t::octopus) {
    return 0;
  }

  // 以本地存储的最小分配字节数作为对齐粒度。
  auto min_alloc_size = cls_get_osd_min_alloc_size(hctx);
  // 未提供分配粒度时退回八字节对齐。
  if (min_alloc_size == 0) {
    min_alloc_size = 8;
  }

  // 再查询池的条带宽度，以便对齐到完整条带。
  auto stripe_width = cls_get_pool_stripe_width(hctx);
  // 宽度为正才将分配粒度向上取整为条带宽度的倍数。
  if (stripe_width > 0) {
    min_alloc_size = round_up_to(min_alloc_size, stripe_width);
  }

  CLS_LOG(20, "pad to %" PRIu64, min_alloc_size);

  // 有效数据末端由旧长度和本批字节数相加得到。
  auto end = offset + data.length();
  // 向上取整得到下次追加应使用的逻辑末端。
  auto new_end = round_up_to(end, min_alloc_size);
  // 正好对齐时无需再改变对象长度。
  if (new_end == end) {
    return 0;
  }

  // 将对象扩展到新末端，填充区不属于输入的日志载荷。
  r = cls_cxx_truncate(hctx, new_end);
  // 即使前面的写操作已加入事务，扩展失败仍令方法返回错误。
  if (r < 0) {
    CLS_ERR("append: error when truncating: %s", cpp_strerror(r).c_str());
    return r;
  }

  return 0;
}

// 加载对象类时建立客户端方法名到服务端实现的映射。
CLS_INIT(journal)
{
  CLS_LOG(0, "Loaded journal class!");

  // 类句柄确定注册目标，各方法句柄用于接收各自的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_journal_create;
  cls_method_handle_t h_journal_get_order;
  cls_method_handle_t h_journal_get_splay_width;
  cls_method_handle_t h_journal_get_pool_id;
  cls_method_handle_t h_journal_get_minimum_set;
  cls_method_handle_t h_journal_set_minimum_set;
  cls_method_handle_t h_journal_get_active_set;
  cls_method_handle_t h_journal_set_active_set;
  cls_method_handle_t h_journal_get_client;
  cls_method_handle_t h_journal_client_register;
  cls_method_handle_t h_journal_client_update_data;
  cls_method_handle_t h_journal_client_update_state;
  cls_method_handle_t h_journal_client_unregister;
  cls_method_handle_t h_journal_client_commit;
  cls_method_handle_t h_journal_client_list;
  cls_method_handle_t h_journal_get_next_tag_tid;
  cls_method_handle_t h_journal_get_tag;
  cls_method_handle_t h_journal_tag_create;
  cls_method_handle_t h_journal_tag_list;
  cls_method_handle_t h_journal_object_guard_append;
  cls_method_handle_t h_journal_object_append;

  using namespace cls::journal;
  // 与客户端共用类名，供 OSD 按调用中的类名定位。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述中取得对应的读写标志。
  ClassRegistrar<ClassId> cls(h_class);

  // 创建入口初始化后续各查询共用的头键。
  cls.register_cxx_method(method::create,              journal_create,              &h_journal_create);
  // 三项只读布局方法可由客户端组合为一次对象读取。
  cls.register_cxx_method(method::get_order,           journal_get_order,           &h_journal_get_order);
  cls.register_cxx_method(method::get_splay_width,     journal_get_splay_width,     &h_journal_get_splay_width);
  cls.register_cxx_method(method::get_pool_id,         journal_get_pool_id,         &h_journal_get_pool_id);
  // 保留下界与活动组各有查询和受单调性约束的更新入口。
  cls.register_cxx_method(method::get_minimum_set,     journal_get_minimum_set,     &h_journal_get_minimum_set);
  cls.register_cxx_method(method::set_minimum_set,     journal_set_minimum_set,     &h_journal_set_minimum_set);
  cls.register_cxx_method(method::get_active_set,      journal_get_active_set,      &h_journal_get_active_set);
  cls.register_cxx_method(method::set_active_set,      journal_set_active_set,      &h_journal_set_active_set);
  // 单条注册记录的查询、修改和提交都作用于头对象。
  cls.register_cxx_method(method::get_client,          journal_get_client,          &h_journal_get_client);
  cls.register_cxx_method(method::client_register,     journal_client_register,     &h_journal_client_register);
  cls.register_cxx_method(method::client_update_data,  journal_client_update_data,  &h_journal_client_update_data);
  cls.register_cxx_method(method::client_update_state, journal_client_update_state, &h_journal_client_update_state);
  cls.register_cxx_method(method::client_unregister,   journal_client_unregister,   &h_journal_client_unregister);
  cls.register_cxx_method(method::client_commit,       journal_client_commit,       &h_journal_client_commit);
  // 分页列举客户端供元数据刷新在读取组边界后调用。
  cls.register_cxx_method(method::client_list,         journal_client_list,         &h_journal_client_list);
  // 取号、读回和创建分开注册，调用者需处理其间的序号变化。
  cls.register_cxx_method(method::get_next_tag_tid,    journal_get_next_tag_tid,    &h_journal_get_next_tag_tid);
  cls.register_cxx_method(method::get_tag,             journal_get_tag,             &h_journal_get_tag);
  cls.register_cxx_method(method::tag_create,          journal_tag_create,          &h_journal_tag_create);
  // 标签列举通过客户端进度和可选类别筛选返回值。
  cls.register_cxx_method(method::tag_list,            journal_tag_list,            &h_journal_tag_list);
  // 数据对象同时提供兼容路径的前置检查和自带检查的追加方法。
  cls.register_cxx_method(method::guard_append,        journal_object_guard_append, &h_journal_object_guard_append);
  cls.register_cxx_method(method::append,              journal_object_append,       &h_journal_object_append);
}
