// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "iso_8601.h"

#include <cassert>
#include <cstddef>
#include <cstdint>
#include <chrono>
#include <optional>
#include <string_view>
#include <utility>
#include <version>

// libc++ before 18 has a broken std::expected, see
// https://github.com/llvm/llvm-project/issues/68552
#if defined(_LIBCPP_VERSION) && _LIBCPP_VERSION < 180000
#include "include/expected.hpp"
using tl::expected;
using tl::unexpected;
#else // !(defined(_LIBCPP_VERSION) && _LIBCPP_VERSION < 180000)
#include <expected>
using std::expected;
using std::unexpected;
#endif // !(defined(_LIBCPP_VERSION) && _LIBCPP_VERSION < 180000)

#include "common/ceph_time.h"

#include "common/strtol.h"


namespace ceph {
namespace chrono = std::chrono;
using namespace std::literals;
using enum iso_8601_mode;
using enum iso_8601_bound;

namespace {
// 用有符号宽整数暂存纳秒，使时区修正和越界检查先于最终窄化。
using duration = chrono::duration<__int128, std::nano>;
// 中间时刻沿用系统时钟纪元，可暂时表示纪元之前的值。
using time_point = chrono::sys_time<duration>;

// 只用十进制数字判断紧凑字段和小数部分的边界。
constexpr auto digits = "0123456789"sv;

// 未传入范围检查时先接受数值，日历有效性留给组合后的日期检查。
struct succeed {
  bool operator()(const auto&...) {
    return true;
  }
};

// 从输入视图开头尝试读取定宽无符号字段。
template <typename Field, typename Validate = succeed>
std::optional<Field> consume_bounded(std::string_view& remaining, std::size_t bound,
                                     Validate validate = {})
{
  // 截取子视图不复制输入，剩余字符不足指定宽度就失败。
  auto view = remaining.substr(0, bound);
  if (view.size() != bound)
    return std::nullopt;
  // 数字转换和调用者提供的范围检查都成功才消费输入。
  if (auto val = parse<std::uint16_t>(view); val && validate(*val)) {
    // 只移动视图起点，底层字符串仍由调用者持有。
    remaining.remove_prefix(view.size());
    return Field(*val);
  }
  return std::nullopt;
}

// 仅当首字符属于允许集合时消费一个分隔符。
std::optional<char> optional_delimiter(std::string_view& remaining,
                                       std::string_view valid)
{
  // 先检查非空再读取首字符，不匹配时保留原位置。
  if (!remaining.empty() && valid.contains(remaining.front())) {
    auto c = remaining.front();
    remaining.remove_prefix(1);
    // 返回实际字符，后续用它区分正负时区偏移。
    return c;
  }
  return std::nullopt;
}

// 用独立错误类型区分字段缺省与已出现但格式错误。
struct fail {};

// 读取可选的两位字段，外层表示解析成败，内层表示字段有无。
template <typename Field, typename Validate = succeed>
auto consume_next_field(std::string_view& remaining, iso_8601_mode mode,
                        char separator, Validate validate = {})
    // We need a tristate to differentiate between "Something",
    // "Nothing", and "Error" and it was either this or
    // std::optional<std::optional<Field>>.
    //
    // This seemed marginally clearer.
    -> expected<std::optional<Field>, fail>
{
  // 输入已结束表示省略后续字段。
  if (remaining.empty()) {
    return std::nullopt;
  }

  // 紧凑模式按数字识别下一字段，不允许显式字段分隔符。
  if (mode == basic) {
    // 发现禁用的分隔符直接判错，不能按字段缺省处理。
    if (remaining.front() == separator) {
      return unexpected(fail{});
    }

    // So we don't try to process the timezone marker
    // 非数字留给后续日期时间或时区标记解析。
    if (digits.contains(remaining.front())) {
      // 一旦以数字开头就必须读满两位并通过范围检查。
      auto f = consume_bounded<Field>(remaining, 2, validate);
      if (!f) {
        return unexpected(fail{});
      } else {
        return *f;
      }
    } else {
      return std::nullopt;
    }
  }

  // 严格和宽松模式都通过指定分隔符识别后续字段。
  if (mode == strict || mode == lax) {
    if (remaining.front() == separator) {
      // 分隔符已出现就必须跟随合法数值，不能退回缺省值。
      remaining.remove_prefix(1);
      auto f = consume_bounded<Field>(remaining, 2, validate);
      if (!f) {
        return unexpected(fail{});
      } else {
        return *f;
      }
    } else {
      // 未见分隔符时不移动视图，交给下一阶段判断。
      return std::nullopt;
    }
  }
  // 三种合法模式均已覆盖，其他枚举值不在调用契约内。
  std::unreachable();
}

// 生成排他上界检查，供小时、分钟和秒复用。
inline auto less(std::uint16_t max)
{
  return [max](auto x) { return x < max; };
}

// 从日期构造当天零时，后续时间和偏移以此为基准。
std::optional<time_point> read_date(std::string_view& remaining, iso_8601_mode mode)
{
  std::optional<chrono::day> day;
  std::optional<chrono::month> month;
  // 年份固定四位且不可缺省。
  auto year = consume_bounded<chrono::year>(remaining, 4);
  if (!year) return std::nullopt;
  // 月份解析错误立即退出，合法缺省则不再尝试读取日。
  if (auto em = consume_next_field<chrono::month>(remaining, mode, '-'); !em) {
    return std::nullopt;
  } else if (*em) {
    month = **em;
    // 只有已读到月份才允许继续读取日期中的日。
    if (auto ed = consume_next_field<chrono::day>(remaining, mode, '-'); !ed) {
      return std::nullopt;
    } else if (*ed) {
      day = **ed;
    }
  }
  // ISO-8601 basic disallow YYYYMM as it clashes with the deprecated YYMMDD format.
  // 紧凑的六位年月与旧式日期有歧义，直接拒绝。
  if (month && !day && mode == basic) return std::nullopt;
  // 简写日期必须在此结束，不能继续附加时间或时区。
  if ((!month || !day) && !remaining.empty()) return std::nullopt;
  // 缺月按一月、缺日按一日补齐。
  chrono::year_month_day ymd = (*year) / month.value_or(chrono::month(1)) /
                               day.value_or(chrono::day(1));
  // 校验实际日历组合，包括闰年和各月天数。
  if (!ymd.ok()) {
    return std::nullopt;
  }
  // 将有效日期的零时转换为宽范围纳秒时刻。
  return chrono::time_point_cast<duration>(chrono::sys_days(ymd));
}

// 读取秒的小数部分，超出纳秒精度的尾数直接舍去。
inline std::optional<chrono::nanoseconds> parse_nanoseconds(
    std::string_view& remaining)
{
  // 按缺失的十进制位数选择放大倍数。
  constexpr std::uint64_t pow10[] = {
      1,         10,         100,
      1'000,     10'000,     100'000,
      1'000'000, 10'000'000, 100'000'000};

  // 找出连续数字的末端，保留后面的时区标记。
  auto nend = remaining.find_first_not_of(digits);
  auto nv = remaining.substr(0, nend);

  // 小数分隔符之后至少需要一位数字。
  if (nv.empty())
    return std::nullopt;
  // We only handle nanoseconds, but larger timestamps are valid, so
  // only parse nine but trim all provided.
  // 记住原始位数，避免舍弃的尾数被当成时区或多余字符。
  auto to_trim = nv.size();
  if (nv.size() > 9) {
    // 只把最高九位送入整数转换，不对第十位四舍五入。
    nv.remove_suffix(nv.size() - 9);
  }
  auto fractsecs = parse<uint64_t>(nv);
  // 数字转换失败时不向调用者交付部分结果。
  if (!fractsecs)
    return std::nullopt;
  // 例如一位小数 5 要补成五亿纳秒。
  chrono::nanoseconds nanosecond(*fractsecs * pow10[9 - nv.size()]);
  // 一次消费全部小数位，包括未参与计算的尾数。
  remaining.remove_prefix(to_trim);
  return nanosecond;
}

// 从当日零时累加本地时间，再减去带符号时区偏移。
std::optional<time_point> add_time(std::string_view& remaining,
                                   iso_8601_mode mode, time_point midnight)
{
  time_point time = midnight;

  // HH
  {
    // 时间一旦出现就必须有两位小时，二十四点不在允许范围。
    auto hours = consume_bounded<chrono::hours>(remaining, 2, less(24));
    if (!hours) return std::nullopt;
    time += *hours;
  }

  // HH:MM
  // 分钟可省略，若出现则必须小于六十。
  if (auto minutes = consume_next_field<chrono::minutes>(remaining, mode, ':',
                                                         less(60));
      !minutes) {
    return std::nullopt;
  } else if (*minutes) {
    // 只有分钟存在才继续尝试读取秒。
    time += **minutes;
    // HH:MM:SS
    // 秒同样以六十为排他上限，此处不接受闰秒值。
    if (auto seconds = consume_next_field<chrono::seconds>(remaining, mode, ':',
                                                           less(60));
        !seconds) {
      return std::nullopt;
    } else if (*seconds) {
      time += **seconds;
      // HH::MM::SS.fff…
      // 只允许在完整秒字段后使用点或逗号引出小数。
      if (optional_delimiter(remaining, ".,")) {
        auto nanoseconds = parse_nanoseconds(remaining);
        // 出现小数分隔符但未读到有效数字时整段失败。
        if (!nanoseconds) return std::nullopt;
        time += *nanoseconds;
      }
    }
  }
  // 显式零时区和宽松模式省略时区都使用零偏移。
  chrono::minutes offset{0};
  // ±hh[:mm]
  // 先识别偏移符号，再读取其绝对值。
  if (auto sign = optional_delimiter(remaining, "+-"); sign) {
    short signum = *sign == '-' ? -1 : 1;
    // 偏移小时必须是两位，范围在合并分钟和符号后统一判断。
    auto hours = consume_bounded<chrono::hours>(remaining, 2);
    if (!hours)
      return std::nullopt;
    offset += *hours;

    // 偏移分钟可直接紧接小时，也可在允许的模式下用冒号引出。
    if (auto colon = optional_delimiter(remaining, ":"); colon) {
      // `strict` mode allows the separator to be left out because a
      // surprising number of clients emit it, but basic doesn't allow
      // it ever.
      // 禁止末尾孤立冒号，紧凑模式一律拒绝冒号。
      if (remaining.empty() || mode == basic)
        return std::nullopt;
    }
    // 偏移小时后仍有输入就要求读到合法的两位分钟。
    if (!remaining.empty()) {
      auto minutes = consume_bounded<chrono::minutes>(remaining, 2, less(60));
      if (!minutes) return std::nullopt;
      offset += *minutes;
    }
    // 符号作用于整个偏移，包括小时为零的负分钟偏移。
    offset *= signum;
    // 按带符号总量检查闭区间，正十四小时再多一分钟也会被拒绝。
    if (offset < -12h || offset > 14h) return std::nullopt;
  // 严格和紧凑模式只接受大写零时区标记，宽松模式还接受小写。
  } else if (optional_delimiter(remaining, mode == lax ? "Zz"sv : "Z"sv)) {
    // Explicit UTC
  // 仅宽松模式允许时间字段结束后完全省略时区。
  } else if (mode == lax && remaining.empty()) {
    // Allow unterminated
  } else {
    // 其他缺失或无法识别的时区均导致解析失败。
    return std::nullopt;
  }
  // 正偏移表示本地时间领先，减去偏移才得到统一时刻。
  return time - offset;
}
} // namespace

// 网关使用此入口解析时间，只有输入耗尽且结果可表示时才交付时刻。
std::optional<real_time> from_iso_8601(const std::string_view s,
                                       const iso_8601_mode mode,
                                       iso_8601_bound bound) noexcept
{
  // 模式由调用方指定，须落在已支持的枚举范围内。
  assert(mode >= iso_8601_mode::strict && mode <= iso_8601_mode::lax);
  // 用局部视图推进解析位置，不修改调用者的字符串。
  auto remaining = s;
  // 在宽类型中准备纪元和最终时长的可表示上限。
  constexpr auto epoch = time_point(duration(0));
  constexpr auto doomsday = time_point(duration(timespan::max()));

  // 必须先有合法日期，日期单独出现时沿用零时。
  auto time = read_date(remaining, mode);
  if (!time)
    return std::nullopt;

  // 日期之后还有内容才进入时间解析。
  if (!remaining.empty()) {
    // 宽松模式额外接受小写字母或空格，其他模式只允许大写分隔符。
    if (!optional_delimiter(remaining, mode == lax ? "Tt "sv : "T"sv))
      return std::nullopt;
    // 从已解析日期的午夜起计算带偏移的时间。
    time = add_time(remaining, mode, *time);
  }
  // 时间或时区字段有误时直接返回空值。
  if (!time)
    return std::nullopt;
  // 即使已读到有效时区也拒绝尾随空格等剩余字符。
  if (!remaining.empty())
    return std::nullopt;

  // 只有显式指定上限饱和才把过晚时刻收缩到最大值。
  if (bound == saturate_above && *time > doomsday) {
    time = doomsday;
  // 纪元之前始终失败，默认策略还拒绝超过上限的值。
  } else if (*time < epoch || *time > doomsday) {
    return std::nullopt;
  }
  // 通过范围检查后再转换为实时时钟使用的时长类型。
  return real_time(chrono::duration_cast<timespan>(time->time_since_epoch()));
}
} // namespace ceph
