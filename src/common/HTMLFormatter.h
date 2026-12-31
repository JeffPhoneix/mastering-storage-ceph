// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_HTML_FORMATTER_H
#define CEPH_HTML_FORMATTER_H

#include "XMLFormatter.h"

namespace ceph {
  // 在 XML 的节栈上生成带 HTTP 状态标题的 HTML 响应。
  class HTMLFormatter : public XMLFormatter {
  public:
    // 美化选项传给基类，控制标签间的换行缩进。
    explicit HTMLFormatter(bool pretty = false);
    // 释放状态说明副本，文件尾标签另由文档收尾生成。
    ~HTMLFormatter() override;
    // 同时重置基类缓冲和本轮响应的状态信息。
    void reset() override;

    // 在生成标题之前设置状态，空说明指针保留原说明。
    void set_status(int status, const char* status_name) override;
    // 首次调用时建立文档、正文和列表三层容器。
    void output_header() override;

    // 将无符号计数写入具名列表项。
    void dump_unsigned(std::string_view name, uint64_t u) override;
    // 将带符号整数写入列表项正文。
    void dump_int(std::string_view name, int64_t u) override;
    // 按当前流格式写入浮点值。
    void dump_float(std::string_view name, double d) override;
    // 转义字符串值后再嵌入列表项。
    void dump_string(std::string_view name, std::string_view s) override;
    // 借出正文暂存流，由基类补上列表项闭标签。
    std::ostream& dump_stream(std::string_view name) override;
    // 格式化文本按列表正文转义，可指定命名空间。
    void dump_format_va(std::string_view name, const char *ns, bool quoted, const char *fmt, va_list ap) override;

    /* with attrs */
    // 属性文本跟在字段值后面，属于列表项内容。
    void dump_string_with_attrs(std::string_view name, std::string_view s, const FormatterAttrs& attrs) override;
  private:
    // 共用数字和已包装转义器的文本输出逻辑。
    template <typename T> void dump_template(std::string_view name, T arg);

    // 保存用于标题的响应码，重置后为零。
    int m_status;
    // 持有动态复制的说明，替换、重置或析构时释放。
    const char* m_status_name;
  };

}

#endif
