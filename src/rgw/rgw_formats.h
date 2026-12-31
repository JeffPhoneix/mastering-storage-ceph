// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include "common/Formatter.h"

#include <list>
#include <stdint.h>
#include <string>
#include <ostream>

// 每个尚未关闭的节独立记录输出选择和分隔规则。
struct plain_stack_entry {
  // 当前节尝试写入的值数，包含被普通模式跳过的值。
  int size;
  // 数组元素省略键名，对象字段可带键名。
  bool is_array;
};

/* FIXME: this class is mis-named.
 * FIXME: This was a hack to send certain swift messages.
 * There is a much better way to do this.
 */
// 将结构化字段转换为 Swift 等请求使用的纯文本响应。
class RGWFormatter_Plain : public Formatter {
  // 只释放待写字节，保留跨次刷新的节和分隔状态。
  void reset_buf();
public:
  // 默认只保留基准层每节的首值，批量操作可启用键值输出。
  explicit RGWFormatter_Plain(bool use_kv = false);
  // 回收尚未刷出的缓冲区。
  ~RGWFormatter_Plain() override;

  // 纯文本正文不额外编码 HTTP 状态。
  void set_status(int status, const char* status_name) override {};
  // 无需写入文档起始标记。
  void output_header() override {};
  // 无需追加文档结束标记。
  void output_footer() override {};
  // 分隔符由字段写入路径自行选择。
  void enable_line_break() override {};
  // 将本段文本送入输出流后清空字节缓冲。
  void flush(std::ostream& os) override;
  // 丢弃待写内容并清除节栈及基准深度。
  void reset() override;

  // 开始按数组元素规则记录值。
  void open_array_section(std::string_view name) override;
  // 把命名空间拼入数组名称后开节。
  void open_array_section_in_ns(std::string_view name, const char *ns) override;
  // 开始按对象字段规则记录值。
  void open_object_section(std::string_view name) override;
  // 把命名空间拼入对象名称后开节。
  void open_object_section_in_ns(std::string_view name, const char *ns) override;
  // 弹出当前节，调用方须保证开闭配对。
  void close_section() override;
  // 将空值表示为字面文本 null。
  void dump_null(std::string_view name) override;
  // 以无符号十进制输出计数等字段。
  void dump_unsigned(std::string_view name, uint64_t u) override;
  // 保留有符号值的正负含义。
  void dump_int(std::string_view name, int64_t u) override;
  // 使用定点格式生成浮点文本。
  void dump_float(std::string_view name, double d) override;
  // 按视图长度限制字符串格式化范围。
  void dump_string(std::string_view name, std::string_view s) override;
  // 该实现不支持逐字段流式写入，调用会中止进程。
  std::ostream& dump_stream(std::string_view name) override;
  // 格式化字符串并按当前节选择字段名及分隔符。
  void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) override;
  // 报告可发送的字节数，排除字符串终止符。
  int get_len() const override;
  // 将以零结尾的文本直接追加到待发送内容。
  void write_raw_data(const char *data) override;

private:
  // 将单次格式化结果拼接到可扩展的响应缓冲区。
  void write_data(const char *fmt, ...);
  // 数值及空值共用此路径，后续值以换行分隔。
  void dump_value_int(std::string_view name, const char *fmt, ...);

  // 持有待刷出的连续文本，首次写入时才分配。
  char *buf = nullptr;
  // 已占用字节数包含末尾零，零表示尚未写入。
  int len = 0;
  // 记录响应缓冲区的分配容量，单位为字节。
  int max_len = 0;

  // 栈尾决定下一次写值采用哪一节的规则。
  std::list<struct plain_stack_entry> stack;
  // 首次写值时的栈深，零表示尚未选定。
  size_t min_stack_level = 0;
  // 开启时保留各层字段，对象值前写出键名。
  bool use_kv;
  // 已进入过字段输出路径时，后续输出需要前置分隔符。
  bool wrote_something = 0;
};


/* This is a presentation layer. No logic inside, please. */
class RGWSwiftWebsiteListingFormatter {
  std::ostream& ss;
  const std::string prefix;
protected:
  std::string format_name(const std::string& item_name) const;
public:
  RGWSwiftWebsiteListingFormatter(std::ostream& ss,
                                  std::string prefix)
    : ss(ss),
      prefix(std::move(prefix)) {
  }

  /* The supplied css_path can be empty. In such situation a default,
   * embedded style sheet will be generated. */
  void generate_header(const std::string& dir_path,
                       const std::string& css_path);
  void generate_footer();
  void dump_object(const rgw_bucket_dir_entry& objent);
  void dump_subdir(const std::string& name);
};


// 统一管理响应开始和分段刷新，两者的调用记录彼此独立。
class RGWFormatterFlusher {
protected:
  // 借用当前格式器，空输出实现允许为空。
  Formatter *formatter;
  // 标记刷新钩子是否已返回过，不能据此判断对端是否收到数据。
  bool flushed;
  // 标记是否已执行开始钩子，供 REST 回包避免重复写头。
  bool started;
  // 由具体输出目标决定怎样送出当前段。
  virtual void do_flush() = 0;
  // REST 实现用返回码确定响应头，普通流无需额外启动步骤。
  virtual void do_start(int ret) {}
  // 关联新的格式器时保留已有的开始和刷新记录。
  void set_formatter(Formatter *f) {
    formatter = f;
  }
public:
  // 初始时既未启动响应也未刷新正文。
  explicit RGWFormatterFlusher(Formatter *f) : formatter(f), flushed(false), started(false) {}
  // 销毁时不主动刷新或释放借用的格式器。
  virtual ~RGWFormatterFlusher() {}

  // 允许多次刷新，每次都把当前内容交给派生实现。
  void flush() {
    do_flush();
    // 钩子正常返回后才记录调用完成。
    flushed = true;
  }

  // 首次启动把客户端返回码交给派生类确定响应状态。
  virtual void start(int client_ret) {
    // 后续启动不会再用新的返回码改写已开始的响应。
    if (!started)
      do_start(client_ret);
    started = true;
  }

  // 允许生产方继续向同一个格式器写字段。
  Formatter *get_formatter() { return formatter; }
  // 查询是否至少调用过一次刷新钩子。
  bool did_flush() { return flushed; }
  // REST 操作据此决定是否还需要写响应头。
  bool did_start() { return started; }
};

// 将格式化结果送到调用方提供的输出流。
class RGWStreamFlusher : public RGWFormatterFlusher {
  // 流的有效期需覆盖所有刷新调用。
  std::ostream& os;
protected:
  // 让当前格式器自行决定怎样输出和清空缓冲。
  void do_flush() override {
    formatter->flush(os);
  }
public:
  // 同时借用格式器与输出流。
  RGWStreamFlusher(Formatter *f, std::ostream& _os) : RGWFormatterFlusher(f), os(_os) {}
};

// 无输出目标时保留相同的调用接口和状态记录。
class RGWNullFlusher : public RGWFormatterFlusher {
protected:
  // 空刷新无需解引用格式器。
  void do_flush() override {
  }
public:
  // 空实现构造时无需提供格式器实例。
  RGWNullFlusher() : RGWFormatterFlusher(nullptr) {}
};
