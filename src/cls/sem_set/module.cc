// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <concepts>
#include <cstdint>
#include <map>
#include <string>
#include <string_view>

#include <boost/system/system_error.hpp>

#include "include/rados/objclass.h"

#include "cls/sem_set/ops.h"

#include "objclass/objclass.h"


namespace buffer = ::ceph::buffer;
namespace sys = ::boost::system;
namespace ss = ::cls::sem_set;

using namespace std::literals;

namespace {
// 读写时给业务键加上同一前缀，列举时只扫描这个范围并剥掉前缀。
/// So we don't clash with other OMAP keys.
inline constexpr auto PREFIX = "CLS_SEM_SET_"sv;

// 每个信号量占一个 OMAP 键，计数与上次扣减时间一起更新。
struct sem_val {
  // 缺键首次递增从零起算，显式重置也允许存入零。
  uint64_t value = 0;
  // 用实时时钟的最小值表示尚无扣减记录，后续按键计算宽限期。
  ceph::real_time last_decrement = ceph::real_time::min();

  // 读取旧记录前先构造默认状态，缺键时可直接沿用初始时间。
  sem_val() = default;

  // 重置只带入目标计数，旧记录的扣减时间随之失效。
  sem_val(uint64_t value) : value(value) {}

  // 按版本封装单个 OMAP 值，供后续读改写和列举共用。
  void encode(buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    // 先写计数，再写判断宽限期所需的时间点。
    encode(value, bl);
    encode(last_decrement, bl);
    // 回填记录长度，让解码端能定位记录末尾。
    ENCODE_FINISH(bl);
  }

  // 从单键的值缓冲区恢复完整状态，列举时也要读过时间字段。
  void decode(buffer::list::const_iterator& bl) {
    // 检查编码版本的兼容性，再按写入顺序读取两个字段。
    DECODE_START(1, bl);
    decode(value, bl);
    decode(last_decrement, bl);
    // 按记录长度结束解码，跳过兼容版本追加的字段。
    DECODE_FINISH(bl);
  }
};
// 让通用编解码调用转到上述成员函数。
WRITE_CLASS_ENCODER(sem_val);


// 对请求中的每个不同键加一，调用方只接收状态码。
int increment(cls_method_context_t hctx, buffer::list *in, buffer::list *out)
{
  CLS_LOG(10, "%s", __PRETTY_FUNCTION__);

  // 用与 neorados 写请求相同的类型解析方法输入。
  ss::increment op;
  try {
    auto iter = in->cbegin();
    // 先解出整批键，再开始读取当前对象的 OMAP。
    decode(op, iter);
  } catch (const std::exception& e) {
    CLS_ERR("ERROR: %s: failed to decode request: %s", __PRETTY_FUNCTION__,
            e.what());
    // 请求格式错误时尚未访问任何键。
    return -EINVAL;
  }

  // 按解码后的集合大小检查单次写入上限，超限时整批拒绝。
  if (op.keys.size() > ::cls::sem_set::max_keys) {
    CLS_ERR("ERROR: %s: too many keys: %zu", __PRETTY_FUNCTION__,
	    op.keys.size());
    // 调用方需缩小批次后再发起请求。
    return -E2BIG;
  }

  // 集合已去重，每轮只为当前键准备一次更新。
  for (const auto& key_ : op.keys) try {
      buffer::list valbl;
      // 把调用方传来的逻辑键转成当前对象中的存储键。
      auto key = std::string(PREFIX) + key_;
      // 借用本次类调用的操作上下文读取旧值，后续写入沿用同一上下文。
      auto r = cls_cxx_map_get_val(hctx, key, &valbl);
      sem_val val;
      // 已有记录要连同扣减时间一起保留，递增不会重启宽限期。
      if (r >= 0) {
	auto bi = valbl.cbegin();
	decode(val, bi);
	// 编码会追加字节，先移除旧记录再复用缓冲区。
	valbl.clear();
      // 只有查无记录时才从零起算，首次写入的计数为一。
      } else if (r == -ENOENT) {
	val.value = 0;
      } else {
        CLS_ERR("ERROR: %s: failed to read semaphore: r=%d",
                __PRETTY_FUNCTION__, r);
        // 其他读取错误原样上交，避免用初值覆盖未知的旧计数。
        return r;
      }
      // 按无符号计数加一，达到上限后再加会回绕到零。
      val.value += 1;
      // 把新计数和保留的时间重新封装为完整记录。
      encode(val, valbl);
      // 将单键覆盖写加入外层对象事务，此处尚未提交。
      r = cls_cxx_map_set_val(hctx, key, &valbl);
      // 写入失败立即终止遍历，由外层处理事务错误。
      if (r < 0) {
        CLS_ERR("ERROR: %s: failed to update semaphore: r=%d",
                __PRETTY_FUNCTION__, r);
        return r;
      }
    } catch (const std::exception& e) {
      CLS_ERR("CAN'T HAPPEN: %s: failed to decode semaphore: %s",
              __PRETTY_FUNCTION__, e.what());
      // 单键处理中的异常按存储错误上报，与请求解码失败区分。
      return -EIO;
    }

  // 所有更新已交给外层，方法本身不向输出缓冲区写入计数。
  return 0;
}

// 逐键写入指定的绝对计数，同时清除这些键的扣减历史。
int reset(cls_method_context_t hctx, buffer::list *in, buffer::list *out)
{
  CLS_LOG(10, "%s", __PRETTY_FUNCTION__);

  // 重置请求携带键到目标计数的映射。
  ss::reset op;
  try {
    auto iter = in->cbegin();
    // 完整解码映射后才允许覆盖旧记录。
    decode(op, iter);
  } catch (const std::exception& e) {
    CLS_ERR("ERROR: %s: failed to decode request: %s", __PRETTY_FUNCTION__,
            e.what());
    // 输入无法还原为重置请求时返回参数错误。
    return -EINVAL;
  }

  // 限制本次覆盖的键数，超限时还没有安排任何写入。
  if (op.keys.size() > ::cls::sem_set::max_keys) {
    CLS_ERR("ERROR: %s: too many keys: %zu", __PRETTY_FUNCTION__,
	    op.keys.size());
    return -E2BIG;
  }

  // 只覆盖映射中列出的键，对象中其余信号量保持原状。
  for (const auto& [key_, v] : op.keys) try {
      buffer::list valbl;
      // 按与递增相同的前缀定位记录，无需先读旧值。
      auto key = std::string(PREFIX) + key_;
      // 即使目标值为零也构造新记录，列举仍能看到这个键。
      sem_val val{v};
      // 编码新计数和默认时间，避免继承旧的宽限期。
      encode(val, valbl);
      // 在当前事务中新增或覆盖该键。
      auto r = cls_cxx_map_set_val(hctx, key, &valbl);
      // 任一覆盖操作失败即返回底层错误，不再安排后续键。
      if (r < 0) {
        CLS_ERR("ERROR: %s: failed to reset semaphore: r=%d",
                __PRETTY_FUNCTION__, r);
        return r;
      }
    } catch (const std::exception& e) {
      CLS_ERR("CAN'T HAPPEN: %s: failed to decode semaphore: %s",
              __PRETTY_FUNCTION__, e.what());
      // 此路径没有解码旧值，构造或编码记录等操作抛出的异常也归为 I/O 错误。
      return -EIO;
    }

  // 空映射也可成功返回，调用方无需解码结果。
  return 0;
}

// 按键检查扣减间隔，允许扣减时更新剩余计数或移除记录。
int decrement(cls_method_context_t hctx, buffer::list *in, buffer::list *out)
{
  CLS_LOG(10, "%s", __PRETTY_FUNCTION__);

  // 请求中的所有键共用一个宽限时长。
  ss::decrement op;
  try {
    auto iter = in->cbegin();
    // 先读取键集和时长，缺少任一字段都无法按协议扣减。
    decode(op, iter);
  } catch (const std::exception& e) {
    CLS_ERR("ERROR: %s: failed to decode request: %s", __PRETTY_FUNCTION__,
            e.what());
    // 请求解码异常在读取信号量之前作为参数错误返回。
    return -EINVAL;
  }

  // 先限制整批键数，之后因宽限期跳过的键也计入上限。
  if (op.keys.size() > ::cls::sem_set::max_keys) {
    CLS_ERR("ERROR: %s: too many keys: %zu", __PRETTY_FUNCTION__,
	    op.keys.size());
    return -E2BIG;
  }

  // 整批只取一次服务端实时时间，避免遍历耗时改变同批键的判断基准。
  auto now = ceph::real_clock::now();
  // 逐个检查去重后的键，每个键使用自己的上次扣减时间。
  for (const auto& key_ : op.keys) try {
      buffer::list valbl;
      // 用逻辑键拼出与递增和重置一致的 OMAP 键。
      auto key = std::string(PREFIX) + key_;
      // 读取当前计数和时间，二者共同决定本轮是否写回。
      auto r = cls_cxx_map_get_val(hctx, key, &valbl);
      // 缺键也会返回负值并终止整批，重复扣减已删除的键可能得到 -ENOENT。
      if (r < 0) {
        CLS_ERR("ERROR: %s: failed to read semaphore: r=%d",
                __PRETTY_FUNCTION__, r);
        return r;
      }
      sem_val val;
      auto bi = valbl.cbegin();
      // 恢复上一次写入的时间点，供本次请求传入的宽限期比较。
      decode(val, bi);
      // Don't decrement if we're within the grace period (or there's
      // screwy time stuff)
      // 先排除时钟回退以免无符号时间差下溢，间隔恰好等于宽限期时允许扣减。
      if ((now < val.last_decrement) ||
	  (now - val.last_decrement < op.grace)) {
	// 只跳过这个键，不刷新时间，也不阻止后面的键继续扣减。
	continue;
      }
      // 扣减后仍有余额才需要保留记录和新的时间点。
      if (val.value > 1) {
	--(val.value);
	// 以本批采样时间作为下一次扣减的比较起点。
	val.last_decrement = now;
        // 清掉读出的旧字节，重新编码扣减后的两个字段。
        valbl.clear();
        encode(val, valbl);
        // 把更新后的记录交给同一对象事务。
        r = cls_cxx_map_set_val(hctx, key, &valbl);
        // 写回失败时把负错误码交还外层，停止本批扣减。
        if (r < 0) {
          CLS_ERR("ERROR: %s: failed to update semaphore: r=%d",
                  __PRETTY_FUNCTION__, r);
          return r;
        }
      } else {
        // 计数为一或重置为零时直接删键，避免从零继续减造成下溢。
        r = cls_cxx_map_remove_key(hctx, key);
        // 删除失败也要上报，不能把该键视为已经清除。
        if (r < 0) {
          CLS_ERR("ERROR: %s: failed to remove key %s: r=%d",
                  __PRETTY_FUNCTION__, key.c_str(), r);
          return r;
        }
      }
    } catch (const std::exception& e) {
      CLS_ERR("CORRUPTION: %s: failed to decode semaphore: %s",
              __PRETTY_FUNCTION__, e.what());
      // 旧值损坏等单键处理异常终止本次调用。
      return -EIO;
    }

  // 全部键都在宽限期内也返回成功，调用方拿不到实际扣减数。
  return 0;
}

// 按逻辑键分页列出计数，把本页数据和续读位置一起返回。
int list(cls_method_context_t hctx, buffer::list *in, buffer::list *out)
{
  CLS_LOG(10, "%s", __PRETTY_FUNCTION__);

  // 读取调用方指定的条数和不带存储前缀的游标。
  ss::list_op op;
  try {
    auto iter = in->cbegin();
    // 先解码分页参数，避免用不完整的游标开始扫描。
    decode(op, iter);
  } catch (const std::exception& e) {
    CLS_ERR("ERROR: %s: failed to decode request: %s", __PRETTY_FUNCTION__,
            e.what());
    // 分页请求格式错误时不生成结果页。
    return -EINVAL;
  }

  // 用剩余条数控制本页大小，写方法的键数上限不参与这里的判断。
  auto count = op.count;
  ss::list_ret res;
  // 从传入位置起步，请求零条时不读 OMAP 并原样返回游标。
  res.cursor = op.cursor;

  // 底层可能按条数或字节数截断，页面未满时继续取下一批。
  while (count > 0) {
    // 底层严格从拼接了字节 0x01 的位置之后读取，紧随游标的某些二进制键可能被越过。
    auto cursor = std::string{PREFIX} + res.cursor + '\001';
    // 有序映射的最后一项给出本批最大的存储键。
    std::map<std::string, ceph::buffer::list> vals;
    // 由底层填入本次扫描是否因达到限制而截断。
    bool more = false;
    // 只取信号量前缀下的记录，最多请求本页剩余的条数。
    auto r = cls_cxx_map_get_vals(hctx, cursor,
				  std::string(PREFIX), count,
				  &vals, &more);
    // 扫描出错直接返回，先前积累的部分结果尚未编码到输出。
    if (r < 0) {
      CLS_ERR("ERROR: %s: failed to read semaphore: r=%d",
              __PRETTY_FUNCTION__, r);
      return r;
    }

    // 按实际取回的条数扣减预算，避免无符号减法下溢。
    count = vals.size() <= count ? count - vals.size() : 0;

    // 非空批次才有末键可用，去掉前缀后即可作为下一轮逻辑游标。
    if (!vals.empty()) {
      res.cursor = std::string{(--vals.end())->first, PREFIX.size()};
    }
    try {
      // 逐条解码存储记录并汇入同一个结果页。
      for (auto&& [key_, valbl] : vals) {
	sem_val val;
	auto bi = valbl.cbegin();
	// 读取完整记录以校验编码，响应只使用计数。
	decode(val, bi);
	// 从前缀末尾构造业务键，扣减时间留在服务端。
	res.kvs.emplace(std::piecewise_construct,
			std::forward_as_tuple(std::move(key_), PREFIX.size()),
			std::forward_as_tuple(val.value));
      }
    } catch (const sys::system_error& e) {
      CLS_ERR("CAN'T HAPPEN: %s: failed to decode seamaphore: %s",
	      __PRETTY_FUNCTION__, e.what());
      // 记录解码抛出系统错误时丢弃本页，避免交付不完整的结果。
      return -EIO;
    }
    // 底层确认没有后续记录时，即便本页恰好填满也要标记结束。
    if (!more) {
      // 空游标通知调用方停止翻页。
      res.cursor.clear();
      break;
    }
  }

  // 页面填满且仍有后续记录时，响应保留末键供下一次调用传回。
  encode(res, *out);
  return 0;
}
} // namespace (anonymous)

// 对象类加载时把四个协议方法名绑定到本文件的实现。
CLS_INIT(sem_set)
{
  cls_handle_t h_class;
  cls_method_handle_t h_increment;
  cls_method_handle_t h_decrement;
  cls_method_handle_t h_list;

  using namespace cls::sem_set;
  // 按客户端使用的类名取得类句柄，后续方法都注册在该类下。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述中取得读写标志，供 OSD 核对实际访问。
  ClassRegistrar<ClassId> cls(h_class);

  // 递增和扣减都需要读取旧值并可能修改 OMAP。
  cls.register_cxx_method(method::increment, &::increment, &h_increment);
  cls.register_cxx_method(method::decrement, &::decrement, &h_decrement);
  // 重置复用了扣减的句柄输出变量，方法表仍按不同名称分别保存两个入口。
  cls.register_cxx_method(method::reset,     &::reset,     &h_decrement);
  // 列举只读对象，结果通过类调用的输出缓冲区返回。
  cls.register_cxx_method(method::list,      &::list,      &h_list);

  return;
}
