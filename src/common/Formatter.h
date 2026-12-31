// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_FORMATTER_H
#define CEPH_FORMATTER_H

#include "include/buffer_fwd.h"

#include <cstdarg>
#include <cstdint>
#include <functional>
#include <list>
#include <memory>
#include <string>

#include "common/fmt_common.h"

namespace ceph {

  // 将附加属性与正文分开传给支持属性的后端。
  struct FormatterAttrs {
    // 按传入顺序保存名值副本，允许同名项并存。
    std::list< std::pair<std::string, std::string> > attrs;

    // 首个名字之后交替传值和名字，以空指针结束。
    FormatterAttrs(const char *attr, ...);
  };

  // 用成对的开节和闭节操作描述层次，由派生类生成具体文本。
  class Formatter {
  public:
    // 让对象节随局部作用域退出而闭合。
    class ObjectSection {
      // 借用的格式化器须比本对象活得更久。
      Formatter& formatter;

    public:
      // 构造即进入对象，后续字段归入该层。
      ObjectSection(Formatter& f, std::string_view name) : formatter(f) {
        formatter.open_object_section(name);
      }
      // 有命名空间时改用对应的开节入口。
      ObjectSection(Formatter& f, std::string_view name, const char *ns) : formatter(f) {
        formatter.open_object_section_in_ns(name, ns);
      }
      // 析构关闭最内层，内部手动打开的节须先配平。
      ~ObjectSection() {
        formatter.close_section();
      }
    };
    // 在遍历期间保持数组打开，空容器也有数组边界。
    class ArraySection {
      // 保存同一格式化器的引用以便析构时配对。
      Formatter& formatter;

    public:
      // 用普通名字开始数组。
      ArraySection(Formatter& f, std::string_view name) : formatter(f) {
        formatter.open_array_section(name);
      }
      // 将命名空间交给数组后端解释。
      ArraySection(Formatter& f, std::string_view name, const char *ns) : formatter(f) {
        formatter.open_array_section_in_ns(name, ns);
      }
      // 提前退出遍历时也会关闭这一层。
      ~ArraySection() {
        formatter.close_section();
      }
    };

    // 用重载选择区分逐键值调用和逐元素调用。
    /// Helper to check if a type is a map for our purpose
    /// (based on fmt code)
    template <typename T> class is_map {
      // 存在映射值类型时优先匹配指针参数。
      template <typename U> static auto check(U*) -> typename U::mapped_type;
      // 替换失败时退回返回空类型的重载。
      template <typename> static void check(...);
    public:
      // 在编译期决定哪组容器约束成立。
      static constexpr const bool value =
        !std::is_void<decltype(check<T>(nullptr))>::value;
    };

    /**
     * with_array_section()
     * Opens an array section and calls 'fn' on each element in the container.
     * Two overloads are provided:
     * 1. for maps, where the function takes a key and a value, and
     * 2. for other types of containers, where the function takes just an
     *    element.
     */

    // for maps
    // 将映射展开为数组，元素表示由回调决定。
    template <
	typename M,     //!< a map<K, V>
	typename FN,    //!< a callable to be applied to each element
	typename K = std::remove_cvref_t<M>::key_type,
	typename V = std::remove_cvref_t<M>::mapped_type>
      requires(
	  is_map<M>::value && (
          std::is_invocable_v<FN, Formatter&, const K&, const V&, std::string_view> ||
          std::is_invocable_v<FN, Formatter&, const K&, const V&>))
    void with_array_section(std::string_view txt, const M& m, FN&& fn) {
      // 整个映射只用一对数组边界。
      Formatter::ArraySection as(*this, txt);
      // 按迭代顺序借用键和值，回调在本轮同步执行。
      for (const auto& [k, v] : m) {
        // 两种签名都可用时优先传入数组名。
        if constexpr (std::is_invocable_v<FN, Formatter&, const K&, const V&, std::string_view>) {
	  std::invoke(std::forward<FN>(fn), *this, k, v, txt);
        } else {
          // 简短签名只接收格式化器、键和值。
          std::invoke(std::forward<FN>(fn), *this, k, v);
        }
      }
    }

    // for other types of containers
    // 普通容器直接把元素交给回调，不自动包对象。
    template <
	typename M,
	typename FN,
	typename V = std::remove_cvref_t<M>::value_type>
      requires(
	  !is_map<M>::value && (
          std::is_invocable_r_v<void, FN, Formatter&, const V&,
	       std::string_view> ||
	  std::is_invocable_r_v<void, FN, Formatter&, const V&>))
    void with_array_section(std::string_view txt, const M& m, FN&& fn) {
      // 即使没有元素也会执行数组的开闭操作。
      Formatter::ArraySection as(*this, txt);
      // 用常量引用遍历，避免复制元素。
      for (const auto& v : m) {
	// 根据回调能否接受名字选择调用形式。
	if constexpr (std::is_invocable_v<
			  FN, Formatter&, const V&, std::string_view>) {
	  std::invoke(std::forward<FN>(fn), *this, v, txt);
	} else {
	  // 省略名字时由回调自行确定字段名。
	  std::invoke(std::forward<FN>(fn), *this, v);
	}
      }
    }

    /**
     * with_obj_array_section()
     * Opens an array section, then - iterates over the container
     * (which can be a map or a vector) and creates an object section
     * for each element in the container. The provided function 'fn' is
     * called on each element in the container.
     *
     * Two overloads are provided:
     * 1. for maps, where the function takes a key and a value, and
     * 2. for other types of containers, where the function is only
     *    handed the object (value) in the container.
     */

    // 为映射的每个键值对建立独立对象。
    template <
	typename M,     //!< a map<K, V>
	typename FN,    //!< a callable to be applied to each element
	typename K = std::remove_cvref_t<M>::key_type,
	typename V = std::remove_cvref_t<M>::mapped_type>
      requires(
	  is_map<M>::value && (
          std::is_invocable_v<FN, Formatter&, const K&, const V&, std::string_view> ||
          std::is_invocable_v<FN, Formatter&, const K&, const V&>))
    void with_obj_array_section(std::string_view txt, const M& m, FN&& fn) {
      // 外层数组持续到全部键值对写完。
      Formatter::ArraySection as(*this, txt);
      for (const auto& [k, v] : m) {
	// 本轮结束即关闭对象，下一对不会写进同一个对象。
	Formatter::ObjectSection os(*this, txt);
        // 可接收名称的回调还能使用外层节名。
        if constexpr (std::is_invocable_v<FN, Formatter&, const K&, const V&, std::string_view>) {
            std::invoke(std::forward<FN>(fn), *this, k, v, txt);
        } else {
            // 其余回调直接在当前对象中写键和值。
            std::invoke(std::forward<FN>(fn), *this, k, v);
        }
      }
    }

    // 逐元素创建对象，回调只需填充内部字段。
    template <
	typename M,  //!< a container (which is not a map) of 'V's
	typename FN,
	typename V = std::remove_cvref_t<M>::value_type>
      requires(
	  (!is_map<M>::value) && (
          std::is_invocable_v<FN, Formatter&, const V&, std::string_view> ||
          std::is_invocable_v<FN, Formatter&, const V&>))
    void with_obj_array_section(std::string_view txt, const M& m, FN&& fn) {
      // 所有元素共享外层数组。
      Formatter::ArraySection as(*this, txt);
      for (const auto& v : m) {
	// 每轮重新开节，隔开相邻元素的同名字段。
	Formatter::ObjectSection os(*this, txt);
        // 若签名允许，将节名连同当前元素传入。
        if constexpr (std::is_invocable_v<FN, Formatter&, const V&, std::string_view>) {
            std::invoke(std::forward<FN>(fn), *this, v, txt);
        } else {
            // 不需要节名时只传当前元素和格式化器。
            std::invoke(std::forward<FN>(fn), *this, v);
        }
      }
    }

    // 空类型使用默认值，无法识别时最多再试一次回退值。
    static Formatter *create(std::string_view type,
			     std::string_view default_type,
			     std::string_view fallback);
    // 两参数版本不为未知格式提供回退。
    static Formatter *create(std::string_view type,
			     std::string_view default_type) {
      return create(type, default_type, "");
    }
    // 单参数版本在类型为空时选择美化的 JSON。
    static Formatter *create(std::string_view type) {
      return create(type, "json-pretty", "");
    }
    // 用独占指针接管工厂结果，创建失败仍可得到空指针。
    template <typename... Params>
    static std::unique_ptr<Formatter> create_unique(Params &&...params)
    {
      return std::unique_ptr<Formatter>(
	  Formatter::create(std::forward<Params>(params)...));
    }

    // 基类不分配输出缓冲，存储方式由后端决定。
    Formatter() = default;
    // 允许经基类指针释放派生类持有的流等资源。
    virtual ~Formatter() = default;

    // 请求在输出片段末尾换行，是否支持取决于后端。
    virtual void enable_line_break() = 0;
    // 输出当前片段，调用方仍须按格式要求结束各节。
    virtual void flush(std::ostream& os) = 0;
    // 将流输出追加到缓冲链已有内容之后。
    void flush(bufferlist &bl);
    // 按后端规则重置状态，不能替代输出操作。
    virtual void reset() = 0;

    // 提供响应码和可选说明，供 HTML 生成标题。
    virtual void set_status(int status, const char* status_name) = 0;
    // 在正文前请求写入文档头。
    virtual void output_header() = 0;
    // 请求结束文档，只有部分后端自动关闭剩余层次。
    virtual void output_footer() = 0;

    // 开始有序序列，JSON 数组内的元素名会被忽略。
    virtual void open_array_section(std::string_view name) = 0;
    // 为整个数组指定命名空间。
    virtual void open_array_section_in_ns(std::string_view name, const char *ns) = 0;
    // 开始由具名字段组成的对象。
    virtual void open_object_section(std::string_view name) = 0;
    // 将对象名和命名空间分别传入。
    virtual void open_object_section_in_ns(std::string_view name, const char *ns) = 0;
    // 关闭最近打开且尚未结束的节。
    virtual void close_section() = 0;
    // 表示空值，其编码可能与空字符串不同。
    virtual void dump_null(std::string_view name) = 0;
    // 保留无符号整数的完整取值范围。
    virtual void dump_unsigned(std::string_view name, uint64_t u) = 0;
    // 用有符号整数表示可为负的字段。
    virtual void dump_int(std::string_view name, int64_t s) = 0;
    // 由后端决定双精度数的精度和非有限值表示。
    virtual void dump_float(std::string_view name, double d) = 0;
    // 按视图长度传入文本，由后端决定转义规则。
    virtual void dump_string(std::string_view name, std::string_view s) = 0;
    // 用未加引号的字面量保留 JSON 布尔类型。
    virtual void dump_bool(std::string_view name, bool b)
    {
      dump_format_unquoted(name, "%s", (b ? "true" : "false"));
    }
    // 用对象自身的序列化方法填充一个子节。
    template<typename T>
    void dump_object(std::string_view name, const T& foo) {
      open_object_section(name);
      // 被调对象只负责内部字段，正常返回后由此处闭节。
      foo.dump(this);
      close_section();
    }
    // 借用当前字段的流，应在切换字段或刷新前写完。
    virtual std::ostream& dump_stream(std::string_view name) = 0;
    // 同步消费参数列表，按命名空间和引号选项生成字段。
    virtual void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) = 0;
    // 按字符串语义输出格式化结果。
    virtual void dump_format(std::string_view name, const char *fmt, ...);
    // 为格式化文本额外指定命名空间。
    virtual void dump_format_ns(std::string_view name, const char *ns, const char *fmt, ...);
    // 请求直接输出字面量，适合布尔值等已编码内容。
    virtual void dump_format_unquoted(std::string_view name, const char *fmt, ...);
    // 查询后端可见长度，待提交的流字段可能尚未计入。
    virtual int get_len() const = 0;
    // 提交以零结尾的原文，绕过常规字段编码。
    virtual void write_raw_data(const char *data) = 0;
    /* with attrs */
    // 默认忽略附加属性，保留数组结构。
    virtual void open_array_section_with_attrs(std::string_view name, const FormatterAttrs& attrs)
    {
      open_array_section(name);
    }
    // 不支持对象属性时仍按普通对象开节。
    virtual void open_object_section_with_attrs(std::string_view name, const FormatterAttrs& attrs)
    {
      open_object_section(name);
    }
    // 不支持字段属性时仍写出正文。
    virtual void dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs)
    {
      dump_string(name, s);
    }

    // 空指针表示基类没有对应的外部功能处理器。
    virtual void *get_external_feature_handler(const std::string& feature) {
      return nullptr;
    }
    // 按字节数传入二进制片段，基类默认不写入。
    virtual void write_bin_data(const char* buff, int buf_len);

    // 用受类型检查的格式串构造文本，再走字符串转义路径。
    template <typename... Args>
    void dump_named_fmt(std::string_view name, fmt::format_string<Args...> fmtformat, Args&&... args)
    {
      dump_string(name, fmt::format(fmtformat, std::forward<Args>(args)...));
    }
  };

  // 将可安全取绝对值的有符号整数按指定小数位数写成文本。
  std::string fixed_to_string(int64_t num, int scale);
  // 按非负小数位数拆分无符号整数，位数不足时左侧补零。
  std::string fixed_u_to_string(uint64_t num, int scale);
}
#endif

