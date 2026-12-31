// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/Formatter.h"

#include <sstream>
#include <vector>

namespace ceph {

  // 用容器栈跟踪 JSON 语法，允许分多次取走已编码片段。
  class JSONFormatter : public Formatter {
  public:
    // 默认使用紧凑表示，传真启用分层缩进。
    explicit JSONFormatter(bool p = false) : m_pretty(p) {}
    // 复制结构及暂存状态，两个流分别装入文本副本。
    JSONFormatter(const JSONFormatter& f) :
      m_pretty(f.m_pretty),
      m_pending_name(f.m_pending_name),
      m_stack(f.m_stack),
      m_is_pending_string(f.m_is_pending_string),
      m_line_break_enabled(f.m_line_break_enabled)
    {
      // 仅复制流内容，源流的写位置和格式状态不随之复制。
      m_ss.str(f.m_ss.str());
      m_pending_string.str(f.m_pending_string.str());
    }
    // 移交主流、待写流和栈，待写名字单独复制。
    JSONFormatter(JSONFormatter&& f) :
      m_pretty(f.m_pretty),
      m_ss(std::move(f.m_ss)),
      m_pending_string(std::move(f.m_pending_string)),
      m_pending_name(f.m_pending_name),
      m_stack(std::move(f.m_stack)),
      m_is_pending_string(f.m_is_pending_string),
      m_line_break_enabled(f.m_line_break_enabled)
    {
    }
    // 用源对象的文本与结构状态覆盖当前内容。
    JSONFormatter& operator=(const JSONFormatter& f)
    {
      m_pretty = f.m_pretty;
      // 分别替换已编码内容和待转义内容。
      m_ss.str(f.m_ss.str());
      m_pending_string.str(f.m_pending_string.str());
      m_pending_name = f.m_pending_name;
      // 同步各层计数以及待写和换行标记。
      m_stack = f.m_stack;
      m_is_pending_string = f.m_is_pending_string;
      m_line_break_enabled = f.m_line_break_enabled;
      return *this;
    }

    // 移动赋值接管流及容器存储，保留源对象的输出选项值。
    JSONFormatter& operator=(JSONFormatter&& f)
    {
      m_pretty = f.m_pretty;
      // 两条流须一起转移，避免丢失尚未编码的字段。
      m_ss = std::move(f.m_ss);
      m_pending_string = std::move(f.m_pending_string);
      m_pending_name = f.m_pending_name;
      // 将当前层次与待写标志一并交给目标对象。
      m_stack = std::move(f.m_stack);
      m_is_pending_string = f.m_is_pending_string;
      m_line_break_enabled = f.m_line_break_enabled;
      return *this;
    }

    // HTTP 状态不自动成为 JSON 字段。
    void set_status(int status, const char* status_name) override {};
    // 根值之前无需文档声明。
    void output_header() override {};
    // 文档尾不会代为闭节，调用者须配对关闭。
    void output_footer() override {};
    // 要求每次刷新额外输出一个换行符。
    void enable_line_break() override { m_line_break_enabled = true; }
    // 取出已编码片段并保留未结束的容器。
    void flush(std::ostream& os) override;
    using Formatter::flush; // don't hide Formatter::flush(bufferlist &bl)
    // 清空层次和流内容，待写标志未在此接口实现中复位。
    void reset() override;
    // 开始按位置写入元素的数组。
    void open_array_section(std::string_view name) override;
    // 在父对象的数组键中附加命名空间。
    void open_array_section_in_ns(std::string_view name, const char *ns) override;
    // 开始接收具名成员的对象。
    void open_object_section(std::string_view name) override;
    // 允许在父对象的子对象键中附加命名空间。
    void open_object_section_in_ns(std::string_view name, const char *ns) override;
    // 按最近一次开节的类型写闭括号。
    void close_section() override;
    // 写入无引号的空值。
    void dump_null(std::string_view name) override;
    // 以数字表示无符号计数。
    void dump_unsigned(std::string_view name, uint64_t u) override;
    // 以数字表示带符号的整数。
    void dump_int(std::string_view name, int64_t s) override;
    // 非有限浮点值映射为空值。
    void dump_float(std::string_view name, double d) override;
    // 写入带双引号的转义文本。
    void dump_string(std::string_view name, std::string_view s) override;
    // 返回暂存流，下一项开始前合并为字符串。
    std::ostream& dump_stream(std::string_view name) override;
    // 根据引号选项选择字符串或原始字面量。
    void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) override;
    // 查询当前内存输出位置，文件后端另行覆盖。
    int get_len() const override;
    // 直接插入已准备好的文本片段。
    void write_raw_data(const char *data) override;

protected:
    // 派生类可记录值，返回真时跳过默认字段输出。
    virtual bool handle_value(std::string_view name, std::string_view s, bool quoted) {
      return false; /* is handling done? */
    }

    // 返回真表示开节已经处理，无需再压入默认栈。
    virtual bool handle_open_section(std::string_view name, const char *ns, bool is_array) {
      return false; /* is handling done? */
    }

    // 返回真表示闭节已经处理，无需再弹出默认栈。
    virtual bool handle_close_section() {
      return false; /* is handling done? */
    }

    // 提供仍处于打开状态的容器层数。
    int stack_size() { return m_stack.size(); }

    // 默认写内存，文件子类可改写目标流。
    virtual std::ostream& get_ss() {
      return m_ss;
    }

    // 将当前借出的字段流收齐并按文本编码。
    void finish_pending_string();

private:
    // 每个打开的容器独立记录类型与分隔符状态。
    struct json_formatter_stack_entry_d {
      // 已登记的直接子项数，零表示下一项前不加逗号。
      int size = 0;
      // 真值选择数组括号并省略内部键名。
      bool is_array = false;
    };

    // 控制缩进与结构换行，独立于刷新时的换行要求。
    bool m_pretty = false;
    // 统一登记父层字段并压入新容器。
    void open_section(std::string_view name, const char *ns, bool is_array);
    // 仅为字符串值补引号并执行 JSON 转义。
    void print_quoted_string(std::string_view s);
    // 在父层写分隔符和可选键名，随后递增计数。
    void print_name(std::string_view name);
    // 依据旧计数和容器类型排布下一项。
    void print_comma(json_formatter_stack_entry_d& entry);
    // 处理默认流表示无法直接用于 JSON 的浮点值。
    void add_value(std::string_view name, double val);

    // 将普通标量转成不加引号的字面量。
    template <class T>
    void add_value(std::string_view name, T val);
    // 汇合派生类钩子和最终的文本输出。
    void add_value(std::string_view name, std::string_view val, bool quoted);

    // 存放尚未刷出的 JSON 片段，允许只读查询写位置。
    mutable std::stringstream m_ss; // mutable for get_len
    // 接受同一字段的多次插入，内容尚未转义。
    std::stringstream m_pending_string;
    // 持有延后写入的字段名副本。
    std::string m_pending_name;
    // 末项对应当前层，刷新片段时继续保留。
    std::vector<json_formatter_stack_entry_d> m_stack;
    // 独立标志使空名字和空内容也能表示待写字段。
    bool m_is_pending_string = false;
    // 为真时刷新追加换行，重置流内容不改变此选项。
    bool m_line_break_enabled = false;
  };

}
