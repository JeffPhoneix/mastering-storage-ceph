// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#pragma once

#include "common/Formatter.h"

#include <memory>
#include <vector>
#include <sstream>
#include <map>

namespace ceph {

  // 先缓存各行的名值对，刷新时统一计算列宽和输出布局。
  class TableFormatter : public Formatter {
  public:
    // 默认按列对齐，传真时改为每项都带名字的键值形式。
    explicit TableFormatter(bool keyval = false);

    // 表格不会自动增加响应状态列。
    void set_status(int status, const char* status_name) override {};
    // 表头取决于实际列宽，开头请求不立即输出。
    void output_header() override {};
    // 表尾随最后一行输出，无需单独收尾。
    void output_footer() override {};
    // 每行已有固定换行规则，此选项不起作用。
    void enable_line_break() override {};
    // 消费已缓存的行，保留列宽供下一批比较。
    void flush(std::ostream& os) override;
    using Formatter::flush; // don't hide Formatter::flush(bufferlist &bl)
    // 重置计数与宽度，不能用来丢弃尚未刷出的行。
    void reset() override;
    // 数组名成为后续字段的路径前缀。
    void open_array_section(std::string_view name) override;
    // 数组命名空间不参与前缀计算。
    void open_array_section_in_ns(std::string_view name, const char *ns) override;
    // 对象与数组共用路径栈。
    void open_object_section(std::string_view name) override;
    // 带命名空间的对象仍使用原名作为前缀。
    void open_object_section_in_ns(std::string_view name, const char *ns) override;

    // 数组属性不单独生成单元格。
    void open_array_section_with_attrs(std::string_view name, const FormatterAttrs& attrs) override;
    // 对象属性不会写入路径。
    void open_object_section_with_attrs(std::string_view name, const FormatterAttrs& attrs) override;

    // 退出最近一级节名，恢复外层字段前缀。
    void close_section() override;
    // 以普通文本保存空值。
    void dump_null(std::string_view name) override;
    // 将无符号计数保存为一格。
    void dump_unsigned(std::string_view name, uint64_t u) override;
    // 将有符号数连同符号转换成文本。
    void dump_int(std::string_view name, int64_t s) override;
    // 以双精度所需的有效位数转换浮点字段。
    void dump_float(std::string_view name, double d) override;
    // 复制字段文本，按原名判断是否另起一行。
    void dump_string(std::string_view name, std::string_view s) override;
    // 可为格式化值添加命名空间前缀。
    void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) override;
    // 将属性作为值的一部分置于正文前面。
    void dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs) override;
    // 暂借共享流，后续写值或刷新时才归入行。
    std::ostream& dump_stream(std::string_view name) override;

    // 固定返回零，不能预先获知排版后的字节数。
    int get_len() const override;
    // 忽略无法归入名值对的原始文本。
    void write_raw_data(const char *data) override;
    // 将属性列表展开为单元格可用的前缀。
    void get_attrs_str(const FormatterAttrs *attrs, std::string& attrs_str) const;

  private:
    // 统一完成标量文本化、选行和入列。
    template <class T>
    void add_value(std::string_view name, T val);
    // 开节只登记名字和深度，不直接输出字符。
    void open_section_in_ns(std::string_view name, const char *ns, const FormatterAttrs *attrs);
    // 外层按行排列，内层按列保存完整名字和值的副本。
    std::vector< std::vector<std::pair<std::string, std::string> > > m_vec;
    // 数值转换和延迟字符串输入共用这条流。
    std::stringstream m_ss;
    // 通过末行首列判断新字段应追加到哪一行。
    size_t m_vec_index(std::string_view name);
    // 为字段拼入节名和按完整路径递增的序号。
    std::string get_section_name(std::string_view name);
    // 将未结束的流输入转回普通字符串路径。
    void finish_pending_string();
    // 非空时保存当前借出流对应的字段名。
    std::string m_pending_name;
    // 为真时省略表框，逐项显示键和值。
    bool m_keyval;

    // 未闭合节的计数，非零时列名带下标。
    int m_section_open;
    // 从外向内保存节名，退出时移除末项。
    std::vector< std::string > m_section;
    // 按名字保存下一次使用的序号，缺省从零开始。
    std::map<std::string, int> m_section_cnt;
    // 按列下标保留上次刷新采用的字节宽度。
    std::vector<size_t> m_column_size;
    // 刷新时复制为局部名字向量，实际打印取首行的键。
    std::vector< std::string > m_column_name;
  };

}
