// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>

#include "include/types.h"

#include "common/Formatter.h"


// 未指定存储类别时，查询和比较统一使用这个标准类别名。
static std::string RGW_STORAGE_CLASS_STANDARD = "STANDARD";

// 用放置目标和存储类别选择区域配置中的存储池及压缩策略。
struct rgw_placement_rule {
  // 区域放置配置的查找键，实际池名由目标配置解析。
  std::string name;
  // 保存原始类别，空串可继续继承，显式 STANDARD 会阻止继承。
  std::string storage_class;

  // 默认两项均未指定，可由上层规则逐项补齐。
  rgw_placement_rule() {}
  // 按原值保存两项，保留空类别与显式标准类别的区别。
  rgw_placement_rule(const std::string& _n, const std::string& _sc) : name(_n), storage_class(_sc) {}
  // 沿用原放置目标，允许调用方单独覆盖存储类别。
  rgw_placement_rule(const rgw_placement_rule& _r, const std::string& _sc) : name(_r.name) {
    // 只有非空覆盖值才替换原类别。
    if (!_sc.empty()) {
      storage_class = _sc;
    } else {
      // 复制原始字段，以免提前把未指定类别固化为 STANDARD。
      storage_class = _r.storage_class;
    }
  }

  // 只指定类别也算携带规则信息，必须两项都空才算空规则。
  bool empty() const {
    return name.empty() && storage_class.empty();
  }

  // 逐项补缺，保留当前规则中已明确指定的部分。
  void inherit_from(const rgw_placement_rule& r) {
    // 单独指定类别时仍可从来源取得目标名。
    if (name.empty()) {
      name = r.name;
    }
    // 按原值判断是否缺省，即使目标名不同也可继承类别。
    if (storage_class.empty()) {
      storage_class = r.storage_class;
    }
  }

  // 同时清除两项，使下一次继承不受旧规则影响。
  void clear() {
    name.clear();
    storage_class.clear();
  }

  // 完整替换原规则，空参数也会覆盖相应旧值。
  void init(const std::string& n, const std::string& c) {
    name = n;
    storage_class = c;
  }

  // 返回有效类别的引用，非空输入的引用寿命取决于实参。
  static const std::string& get_canonical_storage_class(const std::string& storage_class) {
    // 旧规则只有目标名，读取时按标准类别解释。
    if (storage_class.empty()) {
      return RGW_STORAGE_CLASS_STANDARD;
    }
    // 非空名称原样返回，不转换大小写或校验区域配置。
    return storage_class;
  }

  // 查询配置时使用有效类别，保留成员原值供后续继承。
  const std::string& get_storage_class() const {
    return get_canonical_storage_class(storage_class);
  }

  // 先按目标名字典序比较，同名时再按有效类别排序。
  int compare(const rgw_placement_rule& r) const {
    int c = name.compare(r.name);
    // 目标不同就已确定顺序，类别不参与此次比较。
    if (c != 0) {
      return c;
    }
    // 空类别与显式 STANDARD 在同一目标下排序相等。
    return get_storage_class().compare(r.get_storage_class());
  }

  // 目标相同且有效类别一致即相等，即使原始类别字符串不同。
  bool operator==(const rgw_placement_rule& r) const {
    return (name == r.name &&
            get_storage_class() == r.get_storage_class());
  }

  // 原子写准备阶段据此判断是否还需单独解析尾部数据池。
  bool operator!=(const rgw_placement_rule& r) const {
    return !(*this == r);
  }

  // 延续旧版单字符串编码，让标准类别仍能写成单独的目标名。
  void encode(bufferlist& bl) const {
    /* no ENCODE_START/END due to backward compatibility */
    // 先按类别决定是否附加斜杠后缀。
    std::string s = to_str();
    // 使用通用字符串编码写入长度和内容。
    ceph::encode(s, bl);
  }

  // 从当前位置读取一条规则，底层解码错误由上层处理。
  void decode(bufferlist::const_iterator& bl) {
    std::string s;
    // 先消费完整字符串，再区分旧版目标名和带类别的表示。
    ceph::decode(s, bl);
    from_str(s);
  }

  void dump(Formatter *f) const {
    f->dump_string("name", name);
    f->dump_string("storage_class", get_storage_class());
  }

  static std::list<rgw_placement_rule> generate_test_instances() {
    std::list<rgw_placement_rule> o;
    o.emplace_back();
    o.push_back(rgw_placement_rule("name", "storage_class"));
    return o;
  }

  // 生成兼容存储表示，显式 STANDARD 经往返编码后会变成空类别。
  std::string to_str() const {
    // 标准类别省去分隔符和类别名。
    if (standard_storage_class()) {
      return name;
    }
    // 其他类别必须附在目标名后，才能在解码时恢复。
    return to_str_explicit();
  }

  // 总是拼接原始类别，空类别会让字符串以斜杠结尾。
  std::string to_str_explicit() const {
    return name + "/" + storage_class;
  }

  // 按第一个斜杠拆分规则，其余斜杠保留在类别中。
  void from_str(const std::string& s) {
    size_t pos = s.find("/");
    // 只有目标名时清掉旧类别，避免复用对象时带入上次的值。
    if (pos == std::string::npos) {
      name = s;
      storage_class.clear();
      return;
    }
    // 分隔符两侧允许空串，解析阶段不验证目标或类别是否存在。
    name = s.substr(0, pos);
    storage_class = s.substr(pos + 1);
  }

  // 只有缺省值和完全匹配的 STANDARD 才能省略类别后缀。
  bool standard_storage_class() const {
    return storage_class.empty() || storage_class == RGW_STORAGE_CLASS_STANDARD;
  }
};
// 让通用编解码入口沿用上述单字符串格式。
WRITE_CLASS_ENCODER(rgw_placement_rule)
