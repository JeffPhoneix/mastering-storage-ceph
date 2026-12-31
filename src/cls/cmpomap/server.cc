// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2020 Red Hat, Inc
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 */

#include "objclass/objclass.h"
#include "ops.h"

// 声明对象类版本和加载名称，请求体的编解码版本另由 ops.h 管理。
CLS_VER(1,0)
CLS_NAME(cmpomap)

using namespace cls::cmpomap;

// 两种模式共用以下关系判断，始终以请求输入为左值。
// returns negative error codes or 0/1 for failed/successful comparisons
template <typename T>
static int compare_values(Op op, const T& lhs, const T& rhs)
{
  // 不等式的方向决定旧记录能否被新输入覆盖或删除。
  switch (op) {
  case Op::EQ:  return (lhs == rhs);
  case Op::NE:  return (lhs != rhs);
  case Op::GT:  return (lhs > rhs);
  case Op::GTE: return (lhs >= rhs);
  case Op::LT:  return (lhs < rhs);
  case Op::LTE: return (lhs <= rhs);
  // 未知关系码属于参数错误，不能按条件未命中处理。
  default:      return -EINVAL;
  }
}

// 在左值已成功解码后解释右值，右值也可能来自缺键默认值。
static int compare_values_u64(Op op, uint64_t lhs, const bufferlist& value)
{
  // empty values compare as 0 for backward compat
  // 为兼容空的旧记录先取零，这条规则也适用于显式空默认值。
  uint64_t rhs = 0;
  // 只有非空右值才需要从首字节读取整数。
  if (value.length()) {
    try {
      // decode existing value as rhs
      auto p = value.cbegin();
      using ceph::decode;
      // 读取一个无符号 64 位整数，此处不要求读完缓冲区。
      decode(rhs, p);
    } catch (const buffer::error&) {
      // failures to decode existing values are reported as EIO
      // 由上层方法决定中止全键检查还是仅跳过这一键。
      return -EIO;
    }
  }
  // 两侧都已转为整数，按数值大小判断关系。
  return compare_values(op, lhs, rhs);
}

// 按本批模式比较一个键，区分条件真假与操作数格式错误。
static int compare_value(Mode mode, Op op, const bufferlist& input,
                         const bufferlist& value)
{
  // 只有真正进入比较的键才会触发模式校验。
  switch (mode) {
  case Mode::String:
    // 直接比较缓冲区，不把内容解析为带长度前缀的字符串。
    return compare_values(op, input, value);
  case Mode::U64:
    try {
      // decode input value as lhs
      // 左值必须由请求提供，即使为空也不能套用右值的零值规则。
      uint64_t lhs;
      auto p = input.cbegin();
      using ceph::decode;
      // 从输入起点取一个整数，解码不足八字节会抛出异常。
      decode(lhs, p);
      // 左值有效后再检查右值，便于按来源区分解码错误。
      return compare_values_u64(op, lhs, value);
    } catch (const buffer::error&) {
      // failures to decode input values are reported as EINVAL
      // 输入格式错误会使三种方法都停止处理。
      return -EINVAL;
    }
  default:
    // 未定义的模式无法解释操作数，向调用方报告参数错误。
    return -EINVAL;
  }
}

// 检查所有请求键，只通过方法返回码报告结果，不向 out 写入逐键数据。
static int cmp_vals(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cmp_vals_op op;
  try {
    auto p = in->cbegin();
    // 先解出整批条件，再通过 hctx 访问当前对象。
    decode(op, p);
  } catch (const buffer::error&) {
    CLS_LOG(1, "ERROR: cmp_vals(): failed to decode input");
    // 请求结构损坏时尚未读取任何键。
    return -EINVAL;
  }

  // collect the keys we need to read
  std::set<std::string> keys;
  // 逐项抽取键名，输入值留在请求表中供稍后比较。
  for (const auto& kv : op.values) {
    keys.insert(kv.first);
  }

  // read the values for each key to compare
  std::map<std::string, bufferlist> values;
  // 一次按键读取已有值，返回的有序表可缺少请求中的键。
  int r = cls_cxx_map_get_vals_by_keys(hctx, keys, &values);
  // 读操作或结果解码失败时原样返回，不能当作所有键都缺失。
  if (r < 0) {
    CLS_LOG(4, "ERROR: cmp_vals() failed to read values r=%d", r);
    return r;
  }

  // 游标始终指向下一个尚未匹配的已有键。
  auto v = values.cbegin();
  // 按同一键序扫描请求表，任一条件不成立就提前结束。
  for (const auto& [key, input] : op.values) {
    bufferlist value;
    // 只有键名对齐才能消费当前读回项，空值仍算键存在。
    if (v != values.end() && v->first == key) {
      value = std::move(v->second);
      // 取出本键右值后再前进，缺键分支须保留游标。
      ++v;
      CLS_LOG(20, "cmp_vals() comparing key=%s mode=%d op=%d",
              key.c_str(), (int)op.mode, (int)op.comparison);
    // 缺键且没有替代值时无法满足检查，即使用的是不等关系。
    } else if (!op.default_value) {
      CLS_LOG(20, "cmp_vals() missing key=%s", key.c_str());
      return -ECANCELED;
    } else {
      // use optional default for missing keys
      // 只借用默认值完成本次判断，不在对象上补写缺失键。
      value = *op.default_value;
      CLS_LOG(20, "cmp_vals() comparing missing key=%s mode=%d op=%d",
              key.c_str(), (int)op.mode, (int)op.comparison);
    }

    // 用请求值比较已选定的右值，保留真假和错误三种结果。
    r = compare_value(op.mode, op.comparison, input, value);
    // 参数无效或右值解码失败时，保留原错误码供调用方区分。
    if (r < 0) {
      CLS_LOG(10, "cmp_vals() failed to compare key=%s r=%d", key.c_str(), r);
      return r;
    }
    // 合法比较为假时取消检查，默认会阻止复合操作继续执行。
    if (r == 0) {
      CLS_LOG(10, "cmp_vals() comparison at key=%s returned false", key.c_str());
      return -ECANCELED;
    }
    CLS_LOG(20, "cmp_vals() comparison at key=%s returned true", key.c_str());
  }

  // 读成功且未遇到反例即可通过，空请求也满足这一条件。
  return 0;
}

// 逐键筛选候选新值，复用读回表收集最终需要批量写入的条目。
static int cmp_set_vals(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cmp_set_vals_op op;
  try {
    auto p = in->cbegin();
    // 解出比较规则、候选键值与缺键基准。
    decode(op, p);
  } catch (const buffer::error&) {
    CLS_LOG(1, "ERROR: cmp_set_vals(): failed to decode input");
    // 请求体无法解析时直接拒绝，尚未开始筛选。
    return -EINVAL;
  }

  // collect the keys we need to read
  std::set<std::string> keys;
  // 只向 OMAP 查询候选键，避免无关条目混入后续写回表。
  for (const auto& kv : op.values) {
    keys.insert(kv.first);
  }

  // read the values for each key to compare
  std::map<std::string, bufferlist> values;
  // 在当前类调用上下文中批量读取候选键的旧值。
  int r = cls_cxx_map_get_vals_by_keys(hctx, keys, &values);
  // 读取阶段的错误一律上报，包括读回表解码产生的 -EIO。
  if (r < 0) {
    CLS_LOG(4, "ERROR: cmp_set_vals() failed to read values r=%d", r);
    return r;
  }

  // 游标之前是筛选后的写入项，从游标开始是尚未检查的旧值。
  auto v = values.begin();
  // 按候选键升序处理，插入已处理的缺键不会干扰后续匹配。
  for (const auto& [key, input] : op.values) {
    // 用尾迭代器标明暂未找到旧条目，后面据此选择覆盖或插入。
    auto k = values.end();
    bufferlist value;
    // 键名一致才取出旧值，否则游标留给后面的候选键。
    if (v != values.end() && v->first == key) {
      value = std::move(v->second);
      // 保留当前节点供改写或擦除，先让遍历游标指向下一项。
      k = v++;
      CLS_LOG(20, "cmp_set_vals() comparing key=%s mode=%d op=%d",
              key.c_str(), (int)op.mode, (int)op.comparison);
    // 缺键又无默认值时跳过，连该键的输入整数也不会解码。
    } else if (!op.default_value) {
      CLS_LOG(20, "cmp_set_vals() missing key=%s", key.c_str());
      continue;
    } else {
      // use optional default for missing keys
      // 用默认值作为比较门槛，成功时写入的仍是请求值。
      value = *op.default_value;
      CLS_LOG(20, "cmp_set_vals() comparing missing key=%s mode=%d op=%d",
              key.c_str(), (int)op.mode, (int)op.comparison);
    }

    // 同一份输入既参与判断，又在命中时提供新值。
    r = compare_value(op.mode, op.comparison, input, value);
    // 只有比较阶段的右值解码错误降为未命中，默认值损坏也走这里。
    if (r == -EIO) {
      r = 0; // treat EIO as a failed comparison
    }
    // 其余错误中止整批，先前筛出的候选值还在本地表中。
    if (r < 0) {
      CLS_LOG(10, "cmp_set_vals() failed to compare key=%s r=%d",
              key.c_str(), r);
      return r;
    }
    // 条件为假时确保该键不出现在最终写回表中。
    if (r == 0) {
      // unsuccessful comparison
      // 已有键需从内存表移除，缺失键本来就不在表中。
      if (k != values.end()) {
        // 这里只取消覆盖，不向 OMAP 发出删除操作。
        values.erase(k); // remove this key from the values to overwrite
        CLS_LOG(20, "cmp_set_vals() not overwriting key=%s", key.c_str());
      } else {
        CLS_LOG(20, "cmp_set_vals() not writing missing key=%s", key.c_str());
      }
    } else {
      // successful comparison
      // 比较通过后，已有节点可直接复用，缺键则需新增节点。
      if (k != values.end()) {
        // overwrite the value
        // 用原始输入填回已取走旧值的位置，保留输入的完整字节。
        k->second = std::move(input);
        CLS_LOG(20, "cmp_set_vals() overwriting key=%s", key.c_str());
      } else {
        // insert the value
        // 缺键通过默认值比较后，把新键加入本次写回集合。
        values.emplace(key, std::move(input));
        CLS_LOG(20, "cmp_set_vals() overwriting missing key=%s", key.c_str());
      }
    }
  }

  // 没有候选值通过时直接成功，省去空的写操作。
  if (values.empty()) {
    CLS_LOG(20, "cmp_set_vals() has no values to overwrite");
    return 0;
  }

  CLS_LOG(20, "cmp_set_vals() overwriting count=%d", (int)values.size());
  // 把命中项一次加入当前对象事务并返回子操作状态，提交由外层负责。
  return cls_cxx_map_set_vals(hctx, &values);
}

// 逐键安排条件删除，返回方法状态，不在 out 中列出删除结果。
static int cmp_rm_keys(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  cmp_rm_keys_op op;
  try {
    auto p = in->cbegin();
    // 解码目标键和比较规则，删除请求没有缺键默认值。
    decode(op, p);
  } catch (const buffer::error&) {
    CLS_LOG(1, "ERROR: cmp_rm_keys(): failed to decode input");
    // 参数结构损坏时不会发起读取或删除。
    return -EINVAL;
  }

  // collect the keys we need to read
  std::set<std::string> keys;
  // 收集待核对的键名，原表保留各自的删除条件。
  for (const auto& kv : op.values) {
    keys.insert(kv.first);
  }

  // read the values for each key to compare
  std::map<std::string, bufferlist> values;
  // 在当前对象上下文中一次取得目标键的已有值。
  int r = cls_cxx_map_get_vals_by_keys(hctx, keys, &values);
  // 读失败直接上报，此时还没有安排任何删除。
  if (r < 0) {
    CLS_LOG(4, "ERROR: cmp_rm_keys() failed to read values r=%d", r);
    return r;
  }

  // 读回表始终保留，删除子操作只作用于对象事务。
  auto v = values.cbegin();
  // 按请求键的顺序与读回表对齐，每个已有值最多比较一次。
  for (const auto& [key, input] : op.values) {
    // 读回表耗尽或下一键更大都表示缺键，跳过且不推进游标。
    if (v == values.end() || v->first != key) {
      CLS_LOG(20, "cmp_rm_keys() missing key=%s", key.c_str());
      continue;
    }
    CLS_LOG(20, "cmp_rm_keys() comparing key=%s mode=%d op=%d",
            key.c_str(), (int)op.mode, (int)op.comparison);

    // 引用本地表中的旧值，推进迭代器后该引用依然有效。
    const bufferlist& value = v->second;
    ++v;

    // 输入在左，例如 GTE 只允许删除不晚于输入时间戳的记录。
    r = compare_value(op.mode, op.comparison, input, value);
    // 非空旧值无法解成整数时保留该键，继续检查其他键。
    if (r == -EIO) {
      r = 0; // treat EIO as a failed comparison
    }
    // 无效输入等错误立即结束方法，已安排的删除由外层事务统一处置。
    if (r < 0) {
      CLS_LOG(10, "cmp_rm_keys() failed to compare key=%s r=%d",
              key.c_str(), r);
      return r;
    }
    // 比较未通过时不发删除请求，也不影响后续键。
    if (r == 0) {
      // unsuccessful comparison
      CLS_LOG(20, "cmp_rm_keys() preserving key=%s", key.c_str());
    } else {
      // successful comparison
      CLS_LOG(20, "cmp_rm_keys() removing key=%s", key.c_str());
      // 每次命中都在同一上下文中追加单键删除，尚未独立提交。
      r = cls_cxx_map_remove_key(hctx, key);
      // 删除子操作失败就停止遍历，把错误交回外层请求。
      if (r < 0) {
        CLS_LOG(1, "ERROR: cmp_rm_keys() failed to remove key=%s r=%d",
                key.c_str(), r);
        return r;
      }
    }
  }

  // 所有需要的删除子操作均已成功返回，零命中也返回成功。
  return 0;
}

// 对象类加载时将客户端使用的三个方法名绑定到本地实现。
CLS_INIT(cmpomap)
{
  CLS_LOG(0, "Loaded cmpomap class!");

  // 类句柄标识本次注册的对象类，三个方法句柄分别接收注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_cmp_vals;
  cls_method_handle_t h_cmp_set_vals;
  cls_method_handle_t h_cmp_rm_keys;

  using namespace cls::cmpomap;
  // 按共享类名取得注册句柄，供随后登记方法使用。
  cls_register(ClassId::name, &h_class);
  // 注册器用 ClassId 约束方法归属，并从各描述符取得读写标记。
  ClassRegistrar<ClassId> cls(h_class);

  // 只读检查无需写权限，结果通过类方法返回码传递。
  cls.register_cxx_method(method::cmp_vals,     cmp_vals,     &h_cmp_vals);
  // 条件写会先读后批量设置，按读写方法登记。
  cls.register_cxx_method(method::cmp_set_vals, cmp_set_vals, &h_cmp_set_vals);
  // 条件删除同样依赖读出的旧值，登记时同时声明读取和修改。
  cls.register_cxx_method(method::cmp_rm_keys,  cmp_rm_keys,  &h_cmp_rm_keys);
}
