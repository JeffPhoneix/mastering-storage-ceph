// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "formatter.h"

#include <chrono>
#include <fmt/chrono.h>


// 为系统时间点统一规定本地日期、时分秒和毫秒的输出形式。
template <>
struct fmt::formatter<seastar::lowres_system_clock::time_point> {
  // ignore the format string
  // 返回起始位置表示未消费自定义格式说明，流运算符使用空说明。
  template <typename ParseContext>
  constexpr auto parse(ParseContext &ctx) { return ctx.begin(); }

  // 将同一时间点拆成日历时间与秒内余量写入输出迭代器。
  template <typename FormatContext>
  auto format(const seastar::lowres_system_clock::time_point& t,
              FormatContext& ctx) const {
    // 先对一秒取余再换算为毫秒，保留转换为整秒时会丢失的部分。
    auto milliseconds = std::chrono::duration_cast<std::chrono::milliseconds>(
      t.time_since_epoch() % std::chrono::seconds(1)).count();

    // 用系统时钟自身的转换取得日历函数所需的时间戳。
    std::time_t time = seastar::lowres_system_clock::to_time_t(t);
    // 各次调用自备结果空间，避免共用静态日历缓冲区。
    std::tm tm_local;
    // 本地时间转换失败就抛出格式异常，避免读取无效的日历字段。
    if (!localtime_r(&time, &tm_local)) {
      throw fmt::format_error("time_t value out of range");
    }
    // 日期和时间按本地时区展开，毫秒以空格分隔并至少补足三位。
    return fmt::format_to(ctx.out(), "{:%F %T} {:03d}", tm_local, milliseconds);
  }
};

namespace std {

// 通过上面的特化生成完整字符串，再交给流写出并返回流引用。
ostream& operator<<(ostream& out,
                    const seastar::lowres_system_clock::time_point& t)
{
  return out << fmt::format("{}", t);
}

}
