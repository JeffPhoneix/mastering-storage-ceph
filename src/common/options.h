// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include <chrono>
#include <iostream> // for std::cerr
#include <string>
#include <variant>
#include <vector>
#include "include/str_list.h"
#include "msg/msg_types.h"
#include "include/uuid.h"

// 每个 Option 描述一个配置键的类型、默认值和约束，各来源的实际取值另存于 ConfigValues。
struct Option {
  // 类型编号决定文本解析方式，与下方 value_t 的分支下标顺序不同。
  enum type_t {
    TYPE_UINT = 0,
    TYPE_INT = 1,
    TYPE_STR = 2,
    TYPE_FLOAT = 3,
    TYPE_BOOL = 4,
    // 单个地址和地址列表使用不同的解析器及存储类型。
    TYPE_ADDR = 5,
    TYPE_ADDRVEC = 6,
    TYPE_UUID = 7,
    // 容量和两种时长各占独立类型，避免把相同数字按错误单位解释。
    TYPE_SIZE = 8,
    TYPE_SECS = 9,
    TYPE_MILLISECS = 10,
  };

  // 返回对应的 C++ 类型名称，容量在此接口中映射到无符号整数。
  static const char *type_to_c_type_str(type_t t) {
    switch (t) {
    case TYPE_UINT: return "uint64_t";
    case TYPE_INT: return "int64_t";
    case TYPE_STR: return "std::string";
    case TYPE_FLOAT: return "double";
    case TYPE_BOOL: return "bool";
    case TYPE_ADDR: return "entity_addr_t";
    case TYPE_ADDRVEC: return "entity_addrvec_t";
    case TYPE_UUID: return "uuid_d";
    case TYPE_SIZE: return "uint64_t";
    case TYPE_SECS: return "secs";
    case TYPE_MILLISECS: return "millisecs";
    default: return "unknown";
    }
  }
  // 给出配置定义使用的短类型名，未知编号统一显示为 unknown。
  static const char *type_to_str(type_t t) {
    switch (t) {
    case TYPE_UINT: return "uint";
    case TYPE_INT: return "int";
    case TYPE_STR: return "str";
    case TYPE_FLOAT: return "float";
    case TYPE_BOOL: return "bool";
    case TYPE_ADDR: return "addr";
    case TYPE_ADDRVEC: return "addrvec";
    case TYPE_UUID: return "uuid";
    case TYPE_SIZE: return "size";
    case TYPE_SECS: return "secs";
    case TYPE_MILLISECS: return "millisecs";
    default: return "unknown";
    }
  }
  // 管理器读取模块选项时按短名称精确匹配类型，调用方须先检查负返回值。
  static int str_to_type(const std::string& s) {
    if (s == "uint") {
      return TYPE_UINT;
    }
    if (s == "int") {
      return TYPE_INT;
    }
    if (s == "str") {
      return TYPE_STR;
    }
    if (s == "float") {
      return TYPE_FLOAT;
    }
    if (s == "bool") {
      return TYPE_BOOL;
    }
    if (s == "addr") {
      return TYPE_ADDR;
    }
    if (s == "addrvec") {
      return TYPE_ADDRVEC;
    }
    if (s == "uuid") {
      return TYPE_UUID;
    }
    if (s == "size") {
      return TYPE_SIZE;
    }
    if (s == "secs") {
      return TYPE_SECS;
    }
    if (s == "millisecs") {
      return TYPE_MILLISECS;
    }
    // 未知名称不能回退到编号为零的无符号整数。
    return -1;
  }

  /**
   * Basic: for users, configures some externally visible functional aspect
   * Advanced: for users, configures some internal behaviour
   * Development: not for users.  May be dangerous, may not be documented.
   */
  // 级别描述选项面向的使用者，与配置来源覆盖顺序无关。
  enum level_t {
    LEVEL_BASIC = 0,
    LEVEL_ADVANCED = 1,
    LEVEL_DEV = 2,
    LEVEL_UNKNOWN = 3,
  };

  // 把级别映射到固定名称，未识别的编号也归入 unknown。
  static const char *level_to_str(level_t l) {
    switch (l) {
      case LEVEL_BASIC: return "basic";
      case LEVEL_ADVANCED: return "advanced";
      case LEVEL_DEV: return "dev";
      default: return "unknown";
    }
  }

  // 只接受三个约定的小写级别名，其他输入保留为未知级别。
  static level_t str_to_level(std::string_view s) {
    if (s == "basic") {
      return LEVEL_BASIC;
    } else if (s == "advanced") {
      return LEVEL_ADVANCED;
    } else if (s == "dev") {
      return LEVEL_DEV;
    } else {
      return LEVEL_UNKNOWN;
    }
  }

  // 各位可叠加，运行时更新资格和 Monitor 下发限制分别检查。
  enum flag_t {
    // 显式允许运行时修改，仍受启动和创建阶段标志限制。
    FLAG_RUNTIME = 0x1,         ///< option can be changed at runtime
    // 进程接收 Monitor 配置时跳过此项，即使它允许运行时修改。
    FLAG_NO_MON_UPDATE = 0x2,   ///< option cannot be changed via mon config
    // 下面三种生效阶段都会否决运行时更新资格。
    FLAG_STARTUP = 0x4,         ///< option can only take effect at startup
    FLAG_CLUSTER_CREATE = 0x8,  ///< option only has effect at cluster creation
    FLAG_CREATE = 0x10,         ///< option only has effect at daemon creation
    // 管理器模块选项不能仅凭数值类型推断允许运行时修改。
    FLAG_MGR = 0x20,            ///< option is a mgr module option
    // 标记精简配置应保留的键，不参与类型校验。
    FLAG_MINIMAL_CONF = 0x40,   ///< option should go in a minimal ceph.conf
  };

  // 单独包装容量，使变体能区分字节数和普通无符号整数。
  struct size_t {
    // 保存完成单位换算的字节数，零是有效的容量值。
    std::uint64_t value;
    // 数值消费者可直接取得字节数，无需再次解释后缀。
    operator uint64_t() const {
      return static_cast<uint64_t>(value);
    }
    // 比较配置是否变化时只看字节数，等价单位写法不会造成差异。
    bool operator==(const size_t& rhs) const {
      return value == rhs.value;
    }
  };

  // 候选值、默认值和上下界共用这一组类型，按值保存当前分支。
  using value_t = std::variant<
    // 默认构造选中空分支，表示未指定，区别于空串、零和假。
    std::monostate,
    std::string,
    uint64_t,
    int64_t,
    double,
    bool,
    entity_addr_t,
    entity_addrvec_t,
    std::chrono::seconds,
    std::chrono::milliseconds,
    size_t,
    uuid_d>;
  // 配置表用名称查找定义，名称由选项自身持有。
  const std::string name;
  // 声明类型在创建后固定，决定默认值和解析结果应落入哪个分支。
  const type_t type;
  // 使用级别随定义固定，不随当前配置值变化。
  const level_t level;

  // 短说明复制到选项内，允许来源字符串随后销毁。
  std::string desc;
  // 长说明仅借用字符指针，未提供时指向空串。
  const char *long_desc = "";

  // 零表示没有显式标志，部分类型仍可按默认规则动态更新。
  unsigned flags = 0;

  // 非负下标让配置刷新路径直接更新对应日志子系统。
  int subsys = -1; // if >= 0, we are a subsys debug level

  // 普通默认值在构造时就具有声明类型，后续可由选项定义覆盖。
  value_t value;
  // 仅守护进程优先选用此默认值，空分支表示沿用普通默认值。
  value_t daemon_value;

  // 将类型值转换为配置文本，供 Monitor 保存规范值。
  static std::string to_str(const value_t& v);

  // Items like mon, osd, rgw, rbd, ceph-fuse.  This is advisory metadata
  // for presentation layers (like web dashboards, or generated docs), so that
  // they know which options to display where.
  // Additionally: "common" for settings that exist in any Ceph code.  Do
  // not use common for settings that are just shared some places: for those
  // places, list them.
  // 服务名只作归类提示，容器保存指针，不负责字符存储。
  std::vector<const char*> services;

  // Topics like:
  // "service": a catchall for the boring stuff like log/asok paths.
  // "network"
  // "performance": a setting that may need adjustment depending on
  //                environment/workload to get best performance.
  // 按添加顺序保存主题标签，标签文本须在使用期间有效。
  std::vector<const char*> tags;

  // 关联项以名称引用其他配置键，添加时不解析成对象指针。
  std::vector<const char*> see_also;

  // 上下界分别可缺省，设置时必须与候选值同类型，两个端点都允许取到。
  value_t min, max;
  // 非空时限制字符串选项的合法取值，表内字符由外部持有。
  std::vector<const char*> enum_allowed;

  /**
   * Return nonzero and set second argument to error string if the
   * value is invalid.
   *
   * These callbacks are more than just validators, as they can also
   * modify the value as it passes through.
   */
  // 回调可改写第一个参数中的文本，通过第二个参数解释拒绝原因。
  typedef std::function<int(std::string *, std::string *)> validator_fn_t;
  // 每项最多保存一个预校验回调，空回调表示直接使用输入。
  validator_fn_t validator;

  // 接管名称并建立普通默认值，守护进程覆盖值和上下界暂留空。
  Option(std::string &&name, type_t t, level_t l)
    : name(std::move(name)), type(t), level(l)
  {
    // While value_t is nullable (via std::monostate), we don't ever
    // want it set that way in an Option instance: within an instance,
    // the type of ::value should always match the declared type.
    // 即使没有显式默认值，也要让后续按声明类型取值的操作成立。
    switch (type) {
    // 整数零要明确符号和宽度，防止变体选错分支。
    case TYPE_INT:
      value = int64_t(0); break;
    case TYPE_UINT:
      value = uint64_t(0); break;
    // 空串是已设置的字符串默认值，不能用空分支代替。
    case TYPE_STR:
      value = std::string(""); break;
    case TYPE_FLOAT:
      value = 0.0; break;
    case TYPE_BOOL:
      value = false; break;
    // 地址、地址集合和 UUID 分别采用各自的默认构造结果。
    case TYPE_ADDR:
      value = entity_addr_t(); break;
    case TYPE_ADDRVEC:
      value = entity_addrvec_t(); break;
    case TYPE_UUID:
      value = uuid_d(); break;
    // 容量零保留字节类型，后面两种零时长也各自保留单位。
    case TYPE_SIZE:
      value = size_t{0}; break;
    case TYPE_SECS:
      value = std::chrono::seconds{0}; break;
    case TYPE_MILLISECS:
      value = std::chrono::milliseconds{0}; break;
    default:
      // 未定义的类型无法建立匹配的默认值，立即终止初始化。
      ceph_abort();
    }
  }

  // 将与本项类型匹配的值写到指定字段，空分支输出空字符串。
  void dump_value(const char *field_name, const value_t &v, ceph::Formatter *f) const;

  // Validate and potentially modify incoming string value
  // 调用专用校验器后，调用方应继续解析可能已改写的文本。
  int pre_validate(std::string *new_value, std::string *err) const;

  // Validate properly typed value against bounds
  // 只检查类型转换后的范围和枚举约束，拒绝时填写错误原因。
  int validate(const Option::value_t &new_value, std::string *err) const;

  // const char * must be explicit to avoid it being treated as an int
  // 将字符指针内容复制进目标分支，使默认值或边界独立持有文本。
  Option& set_value(value_t& v, const char *new_value) {
    v = std::string(new_value);
    return *this;
  }

  // bool is an integer, but we don't think so. teach it the hard way.
  // 把布尔值归到直接赋值路径，保留其真假类型。
  template<typename T>
  using is_not_integer_t =
      std::enable_if_t<!std::is_integral_v<T> || std::is_same_v<T, bool>, int>;
  // 只有非布尔整型实参需要根据选项声明消除类型歧义。
  template<typename T>
  using is_integer_t =
      std::enable_if_t<std::is_integral_v<T> && !std::is_same_v<T, bool>, int>;
  // 已具备目标类型的值直接写入调用者指定的默认值或边界。
  template<typename T, typename = is_not_integer_t<T>>
  Option& set_value(value_t& v, const T& new_value) {
    v = new_value;
    return *this;
  }

  // For potentially ambiguous types, inspect Option::type and
  // do some casting.  This is necessary to make sure that setting
  // a float option to "0" actually sets the double part of variant.
  // 整数常量要按选项类型转换，此处不执行文本解析阶段的范围校验。
  template<typename T, typename = is_integer_t<T>>
  Option& set_value(value_t& v, T new_value) {
    switch (type) {
    // 显式选取整数的符号和宽度，使边界能与解析结果按数值比较。
    case TYPE_INT:
      v = int64_t(new_value); break;
    case TYPE_UINT:
      v = uint64_t(new_value); break;
    // 浮点选项即使写整数默认值也必须存为双精度数。
    case TYPE_FLOAT:
      v = double(new_value); break;
    // 布尔选项把整数零映射为假，其他值映射为真。
    case TYPE_BOOL:
      v = bool(new_value); break;
    // 容量常量此时已经是字节数，只补上类型包装。
    case TYPE_SIZE:
      v = size_t{static_cast<std::uint64_t>(new_value)}; break;
    // 对时长常量按声明赋予单位，这里不会在秒与毫秒之间换算。
    case TYPE_SECS:
      v = std::chrono::seconds{new_value}; break;
    case TYPE_MILLISECS:
      v = std::chrono::milliseconds{new_value}; break;
    default:
      // 整数无法初始化地址等类型，报告选项名和实参类型后终止。
      std::cerr << "Bad type in set_value: " << name << ": "
                << typeid(T).name() << std::endl;
      ceph_abort();
    }
    return *this;
  }

  /// parse and validate a string input
  // 调用方须提供候选值和错误串，仅成功时才能采用结果，规范文本可省略。
  int parse_value(
    const std::string& raw_val,
    value_t *out,
    std::string *error_message,
    std::string *normalized_value=nullptr) const;

  // 设定所有进程共用的默认值，返回自身以继续补充定义。
  template<typename T>
  Option& set_default(const T& v) {
    return set_value(value, v);
  }

  // 单独设置守护进程默认值，保留普通进程原有的默认值。
  template<typename T>
  Option& set_daemon_default(const T& v) {
    return set_value(daemon_value, v);
  }
  // 追加一个借用的标签名称。
  Option& add_tag(const char* tag) {
    tags.push_back(tag);
    return *this;
  }
  // 按列表顺序追加标签，保留此前已登记的主题。
  Option& add_tag(const std::initializer_list<const char*>& ts) {
    tags.insert(tags.end(), ts);
    return *this;
  }
  // 登记一个适用服务，不改变该服务读取配置的权限。
  Option& add_service(const char* service) {
    services.push_back(service);
    return *this;
  }
  // 将多个服务名指针追加到已有列表。
  Option& add_service(const std::initializer_list<const char*>& ss) {
    services.insert(services.end(), ss);
    return *this;
  }
  // 记录一个关联配置键的名称。
  Option& add_see_also(const char* t) {
    see_also.push_back(t);
    return *this;
  }
  // 批量追加关联键，保留原有引用顺序。
  Option& add_see_also(const std::initializer_list<const char*>& ts) {
    see_also.insert(see_also.end(), ts);
    return *this;
  }
  // 短说明按内容复制，调用方无需保存传入的字符数组。
  Option& set_description(const char* new_desc) {
    desc = new_desc;
    return *this;
  }
  // 长说明只记录地址，调用方须保证字符存储持续有效。
  Option& set_long_description(const char* new_desc) {
    long_desc = new_desc;
    return *this;
  }

  // 仅更新下限，不清除已有上限。
  template<typename T>
  Option& set_min(const T& mi) {
    set_value(min, mi);
    return *this;
  }

  // 按同一声明类型写入两个端点，调用方负责保证下限不大于上限。
  template<typename T>
  Option& set_min_max(const T& mi, const T& ma) {
    set_value(min, mi);
    set_value(max, ma);
    return *this;
  }

  // 用新表替换全部允许值，只复制指针，传入空表可解除枚举限制。
  Option& set_enum_allowed(const std::vector<const char*>& allowed)
  {
    enum_allowed = allowed;
    return *this;
  }

  // 按位追加单个标志，保留已设置的其他位。
  Option &set_flag(flag_t f) {
    flags |= f;
    return *this;
  }
  // 组合标志也与已有位合并，传零不会清除原有设置。
  Option &set_flags(flag_t f) {
    flags |= f;
    return *this;
  }

  // 复制新的回调并替换旧回调，后续预校验只调用新值。
  Option &set_validator(const validator_fn_t  &validator_)
  {
    validator = validator_;
    return *this;
  }

  // 把调试配置关联到日志子系统下标，供刷新路径定位。
  Option &set_subsys(int s) {
    subsys = s;
    return *this;
  }

  void dump(ceph::Formatter *f) const;
  void print(std::ostream *out) const;

  // 掩码中任意一位命中即为真，不能据此断言所有位均已设置。
  bool has_flag(flag_t f) const {
    return flags & f;
  }

  /**
   * A crude indicator of whether the value may be
   * modified safely at runtime -- should be replaced
   * with proper locking!
   */
  // 供配置层判断运行时修改资格，实际拒绝还取决于线程启动状态、观察者和新旧值。
  bool can_update_at_runtime() const
  {
    // 此处不加锁，ConfigProxy 接收 Monitor 配置时在外层锁内更新取值并收集变更。
    return
      // 显式标志可放行管理器模块选项，其他选项还可凭下列标量类型取得资格。
      (has_flag(FLAG_RUNTIME)
        || (!has_flag(FLAG_MGR)
          && (type == TYPE_BOOL || type == TYPE_INT
            || type == TYPE_UINT || type == TYPE_FLOAT
            || type == TYPE_SIZE || type == TYPE_SECS
            || type == TYPE_MILLISECS)))
      // 仅启动或创建时生效的限制优先于上面的显式许可。
      && !has_flag(FLAG_STARTUP)
      && !has_flag(FLAG_CLUSTER_CREATE)
      && !has_flag(FLAG_CREATE);
  }
};

// 配置定义中的分钟常量折算为整数秒。
constexpr unsigned long long operator""_min (unsigned long long min) {
  return min * 60;
}
// 小时按每小时 3600 秒展开。
constexpr unsigned long long operator""_hr (unsigned long long hr) {
  return hr * 60 * 60;
}
// 一天固定按 24 小时计算，不涉及日历或时区。
constexpr unsigned long long operator""_day (unsigned long long day) {
  return day * 24 * 60 * 60;
}
// 容量字面量按二进制换算，1_K 等于 1024 字节。
constexpr unsigned long long operator""_K (unsigned long long n) {
  return n << 10;
}
// 以 MiB 指定的常量左移 20 位得到字节数。
constexpr unsigned long long operator""_M (unsigned long long n) {
  return n << 20;
}
// 以 GiB 指定的常量左移 30 位得到字节数。
constexpr unsigned long long operator""_G (unsigned long long n) {
  return n << 30;
}
// 以 TiB 指定的常量左移 40 位得到字节数。
constexpr unsigned long long operator""_T (unsigned long long n) {
  return n << 40;
}

// 各配置实例共享这批只读定义，运行时值由各实例另行维护。
extern const std::vector<Option> ceph_options;
