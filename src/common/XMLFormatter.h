// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/Formatter.h"

#include <deque>
#include <sstream>

namespace ceph {

  // 通过未闭合元素栈和两个文本流支持分段生成 XML。
  class XMLFormatter : public Formatter {
  public:
    // 指向写在正文前的版本与编码声明。
    static const char *XML_1_DTD;
    // 默认紧凑输出、保留大小写并将元素名空格替换为下划线。
    XMLFormatter(bool pretty = false, bool lowercased = false, bool underscored = true);

    // 普通 XML 不把 HTTP 状态写入正文。
    void set_status(int status, const char* status_name) override {}
    // 每次重置后至多写一次文档声明。
    void output_header() override;
    // 自动闭合栈内所有剩余元素。
    void output_footer() override;

    // 请求刷新时追加换行，空片段也可能产生输出。
    void enable_line_break() override { m_line_break_enabled = true; }
    // 收齐待写字段后交付片段，保留尚未闭合的容器。
    void flush(std::ostream& os) override;
    using Formatter::flush; // don't hide Formatter::flush(bufferlist &bl)
    // 放弃当前文档及待写字段，允许重新写头。
    void reset() override;
    // 用一个外层元素容纳数组各项。
    void open_array_section(std::string_view name) override;
    // 为数组外层指定默认命名空间。
    void open_array_section_in_ns(std::string_view name, const char *ns) override;
    // 以具名元素包裹对象字段。
    void open_object_section(std::string_view name) override;
    // 允许对象建立自己的默认命名空间。
    void open_object_section_in_ns(std::string_view name, const char *ns) override;
    // 按最近打开的原名重建闭标签。
    void close_section() override;
    // 用显式空值属性区别于空字符串。
    void dump_null(std::string_view name) override;
    // 按无符号数写出元素内容。
    void dump_unsigned(std::string_view name, uint64_t u) override;
    // 在元素中保留整数正负号。
    void dump_int(std::string_view name, int64_t s) override;
    // 使用双精度对应的有效位数写入。
    void dump_float(std::string_view name, double d) override;
    // 对视图中的元素正文执行 XML 转义。
    void dump_string(std::string_view name, std::string_view s) override;
    // 暂存分多次写入的正文，延后生成闭标签。
    std::ostream& dump_stream(std::string_view name) override;
    // 支持格式串和可选的默认命名空间声明。
    void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) override;
    // 查询主流已有字节数，不强制完成流字段。
    int get_len() const override;
    // 直接写以零结尾的标记或文本。
    void write_raw_data(const char *data) override;
    // 按长度写原始字节，不做文本转义。
    void write_bin_data(const char* buff, int len) override;

    /* with attrs */
    // 将属性附在数组容器的开始标签中。
    void open_array_section_with_attrs(std::string_view name, const FormatterAttrs& attrs) override;
    // 将属性附在对象的开始标签中。
    void open_object_section_with_attrs(std::string_view name, const FormatterAttrs& attrs) override;
    // 属性和转义后的正文分别写入同一元素。
    void dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs) override;

  protected:
    // 可分别省略命名空间和属性，统一管理开节层次。
    void open_section_in_ns(std::string_view name, const char *ns, const FormatterAttrs *attrs);
    // 补全借出流所对应的元素并清空暂存区。
    void finish_pending_string();
    // 结束前一字段并在美化模式下按深度缩进。
    void print_spaces();
    // 将非空属性对象展开为带前导空格的字符串。
    void get_attrs_str(const FormatterAttrs *attrs, std::string& attrs_str) const;
    // 根据选项处理单个名字字符。
    char to_lower_underscore(char c) const;
    // 返回供起止标签共用的转换后名字。
    std::string get_xml_name(std::string_view name) const;

    // 主流保存已编码片段，第二条流收集待转义正文。
    std::stringstream m_ss, m_pending_string;
    // 按开节顺序持有原名，尾部是下一次要关闭的元素。
    std::deque<std::string> m_sections;
    // 控制标签之间的换行和逐层缩进。
    const bool m_pretty;
    // 为真时对元素名应用小写转换。
    const bool m_lowercased;
    // 为真时将元素名里的空格替换为下划线。
    const bool m_underscored;
    // 非空表示已写开始标签，仍需补正文及同名闭标签。
    std::string m_pending_string_name;
    // 记录本轮文档是否已输出头部，分段刷新时保留。
    bool m_header_done;
    // 初始不额外换行，显式启用后跨重置保留。
    bool m_line_break_enabled = false;
  private:
    // 共用数值字段的精度选择和标签生成。
    template <class T>
    void add_value(std::string_view name, T val);
  };

}
