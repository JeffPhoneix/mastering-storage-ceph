// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_COMMON_ISO_8601_H
#define CEPH_COMMON_ISO_8601_H

#include <cassert>
#include <chrono>
#include <iterator>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <fmt/format.h>
#include <fmt/chrono.h>

#include "common/ceph_time.h"

namespace ceph {
/// Parsing mode for from_iso_8601
// 解析模式约束日期、时间和时区的分隔形式。
enum class iso_8601_mode {
  /// Enforces a superset of the W3C profile with the extensions:
  ///     - Timezone offsets
  ///     - hour-only offsets
  ///     - Basic 'hhmm' style undelimited offsets
  ///     - ',' as the fractional second separator as well as '.'
  ///     - Hour-only times (YYYY-MM-DDThhZ)
  // 有时间部分时要求明确时区，偏移的时分之间可省略冒号。
  strict,
  /// Use the ISO-8601 basic form without '-' and ':' delimiters.
  /// 'YYYYMM'-style dates are disallowed. So to enumerate specifically, we allow:
  ///     - YYYY
  ///     - YYYYMMDD
  ///     - YYYYMMDDThh
  ///     - YYYYMMDDThhmm
  ///     - YYYYMMDDThhmmss
  ///     - YYYYMMDDThhmmss.n[n…]
  /// Time formats require either 'Z' or an offset of the form ±hh[mm]
  // 紧凑形式禁用日期连字符和时间冒号，也不接受只有年月的六位日期。
  basic,
  /// Allow the variations:
  ///     - lowercase 't' or space to separate time and date
  ///     - lowercase 'z' to specify UTC
  ///     - an unterminated date/time as UTC
  // 宽松形式允许小写标记、空格分隔和省略时区，省略时按协调世界时解释。
  lax
};

// 越界策略应用在时区换算之后，两种策略都拒绝纪元之前的时刻。
enum class iso_8601_bound {
  // 超出可表示范围就返回空值。
  error, ///< Return std::nullopt on out-of-epoch value
  // 仅将越过上限的结果截到最大可表示时刻。
  saturate_above ///< Times after the epoch return the maximum timepoint.
                 /// Times before it return std::nullopt;
};

// Parse a superset of the ISO 8601 time format
//
// \param[in] time     The time to parse
// \param[in] mode     The mode determines parsing behavior as described
//                     in \ref iso_8601_mode
// \param[in] saturate If true, clamp times beyond the maximum we can represent
//                     rather than returning std::nullopt. Times before the epoch
//                     are still errors.
//
// Contract:
//     - Resolution is supported to nanosecond granularity. Longer
//       fractional seconds are truncated to nanoseconds.
//     - All times must be representable as a sixty-four bit count of
//       nanoseconds since the epoch. That is, times within
//       [1970-01-01T00:00:00.000000000Z, 2554-07-21T23:34:33.709551615Z]
//     - No times without dates
//     - Offsets less than -12:00 or greater than +14:00 are rejected
//     - Invalid calendar dates are rejected
//     - Trailing characters, including whitespace, are not accepted.
//
// Partial times are handled thus:
//     - If there are no subseconds, they are assumed to be zero.
//     - If there are no seconds, they are assumed to be zero.
//     - If there are no minutes, they are assumed to be zero.
//     - If there is no time, it is assumed to midnight.
//     - If there is no day, it is assumed to be the first.
//     - If there is no month, it is assumed to be January.
//
// \return A ceph::real_time or std::nullopt if invalid.

// 将完整输入转换为实时时钟值，网关据空结果拒绝非法保留期限。
std::optional<ceph::real_time> from_iso_8601(
    std::string_view time, iso_8601_mode mode = iso_8601_mode::strict,
    iso_8601_bound bound = iso_8601_bound::error) noexcept;

// 选择输出精度和是否保留分隔符，带时间的格式统一使用零时区标记。
enum class iso_8601_format {
  // Extended ISO-8601 (Used in the W3C profile)
  // 扩展日期可只取年份、年月或完整日期。
  Y, ///< YYYY
  YM, ///< YYYY-MM
  YMD, ///< YYYY-MM-DD
  // 带时间时可精确到小时、分钟或整秒。
  YMDh, ///< YYYY-MM-DDThhZ
  YMDhm, ///< YY-MM-DDThh:mmZ
  YMDhms, ///< YY-MM-DDThh:mm:ssZ
  // 小数部分分别保留三位、六位或九位。
  YMDhms_ms, ///< YY-MM-DDThh:mm:ss.fffZ
  YMDhms_us, ///< YY-MM-DDThh:mm:ss.ffffffZ
  YMDhms_ns, ///< YY-MM-DDThh:mm:ss.fffffffffZ
  // Basic ISO-8601 (Used in AWS Auth)
  // 紧凑日期从年份直接跳到完整日期，避免六位日期歧义。
  BasicY, ///< /YYYY
  // ISO-8601 basic *forbids* YYYYMM dates as they are ambiguous with no-longer-allowed YYMMDD dates.
  BasicYMD, ///< YYYYMMDD
  // 紧凑时间省略冒号，但保留日期与时间间的字母标记。
  BasicYMDh, ///< YYYYMMDDThhZ
  BasicYMDhm, ///< YYMMDDThhmmZ
  BasicYMDhms, ///< YYMMDDThhmmssZ
  // 紧凑形式仍用小数点分隔秒和秒的小数部分。
  BasicYMDhms_ms, ///< YYMMDDThhmmss.fffZ
  BasicYMDhms_us, ///< YYMMDDThhmmss.ffffffZ
  BasicYMDhms_ns, ///< YYMMDDThhmmss.fffffffffZ
};


// 向调用方提供的输出位置写入指定格式，返回写完后的迭代器。
template<typename OutputIt>
OutputIt to_iso_8601(OutputIt out, const ceph::real_time t,
                     const iso_8601_format f)
{
  using namespace std::literals;
  namespace chrono = std::chrono;
  using enum iso_8601_format;

  // 整秒用于生成日历字段，秒内余量另行保留以控制精度。
  auto s = chrono::sys_seconds(chrono::seconds(real_clock::to_time_t(t)));
  // 对一秒取余得到不足一秒的纳秒数。
  auto ns = chrono::duration_cast<chrono::nanoseconds>(t.time_since_epoch() % 1s);

  // 按指定粒度直接选择格式，未输出的低位不会进位。
  switch (f) {
  // Extended
  // 仅写四位年份，无时间或时区标记。
  case Y: // YYYY
    return fmt::format_to(out, "{:%Y}", s);

  // 月份与年份用连字符分隔，省略日。
  case YM: // YYYY-MM
    return fmt::format_to(out, "{:%Y-%m}", s);

  // 只写完整日期，不额外补午夜时间。
  case YMD: // YYYY-MM-DD
    return fmt::format_to(out, "{:%Y-%m-%d}", s);

  // 精确到小时也明确写出零时区。
  case YMDh: // YYYY-MM-DDThhZ
    return fmt::format_to(out, "{:%Y-%m-%dT%HZ}", s);

  // 分钟后直接结束，不输出秒字段。
  case YMDhm: // YY-MM-DDThh:mmZ
    return fmt::format_to(out, "{:%Y-%m-%dT%H:%MZ}", s);

  // 整秒形式舍去全部秒内余量。
  case YMDhms: // YY-MM-DDThh:mm:ssZ
    return fmt::format_to(out, "{:%Y-%m-%dT%H:%M:%SZ}", s);

  // 截到毫秒后补足三位，保留小数部分前导零。
  case YMDhms_ms: // YY-MM-DDThh:mm:ss.fffZ
    return fmt::format_to(out, "{:%Y-%m-%dT%H:%M:%S}.{:03d}Z", s,
                   chrono::duration_cast<chrono::milliseconds>(ns).count());

  // 微秒形式舍弃不足一微秒的余量。
  case YMDhms_us: // YY-MM-DDThh:mm:ss.ffffffZ
    return fmt::format_to(out, "{:%Y-%m-%dT%H:%M:%S}.{:06d}Z", s, chrono::duration_cast<chrono::microseconds>(ns).count());

  // 九位小数保留全部纳秒精度。
  case YMDhms_ns: // YY-MM-DDThh:mm:ss.fffffffffZ
    return fmt::format_to(out, "{:%Y-%m-%dT%H:%M:%S}.{:09d}Z", s, ns.count());

  // Basic
  // 仅输出年份时两种日期布局相同。
  case BasicY: // YYYY
    return fmt::format_to(out, "{:%Y}", s);

  // 紧凑日期连续写出年月日。
  case BasicYMD: // YYYYMMDD
    return fmt::format_to(out, "{:%Y%m%d}", s);

  // 日期后追加两位小时和零时区标记。
  case BasicYMDh: // YYYYMMDDThhZ
    return fmt::format_to(out, "{:%Y%m%dT%HZ}", s);

  // 小时和分钟直接相连。
  case BasicYMDhm: // YYMMDDThhmmZ
    return fmt::format_to(out, "{:%Y%m%dT%H%MZ}", s);

  // 连续输出时分秒，末尾标明零时区。
  case BasicYMDhms: // YYMMDDThhmmssZ
    return fmt::format_to(out, "{:%Y%m%dT%H%M%SZ}", s);

  // 紧凑整秒后追加三位毫秒。
  case BasicYMDhms_ms: // YYMMDDThhmmss.fffZ
    return fmt::format_to(out, "{:%Y%m%dT%H%M%S}.{:03d}Z", s, chrono::duration_cast<chrono::milliseconds>(ns).count());

  // 紧凑整秒后追加六位微秒。
  case BasicYMDhms_us: //< YYMMDDThhmmss.ffffffZ
    return fmt::format_to(out, "{:%Y%m%dT%H%M%S}.{:06d}Z", s, chrono::duration_cast<chrono::microseconds>(ns).count());

  // 紧凑整秒后追加完整九位纳秒。
  case BasicYMDhms_ns: //< YY-MM-DDThh:mm:ss.fffffffffZ
    return fmt::format_to(out, "{:%Y%m%dT%H%M%S}.{:09d}Z", s, ns.count());
  }
  // 调用者须传入已列举的格式值。
  std::unreachable();
}

// 返回独立字符串，默认使用带分隔符的纳秒格式。
inline std::string to_iso_8601(const ceph::real_time t,
                               const iso_8601_format f = iso_8601_format::YMDhms_ns)
{
  using namespace std::literals;
  std::string out;
  // 按最长的扩展格式预留字符空间，减少追加时重新分配。
  out.reserve("YYYY-MM-DDThh:mm:ss.nnnnnnnnnZ"sv.size());

  // 复用迭代器入口把结果直接追加到返回字符串。
  to_iso_8601(std::back_inserter(out), t, f);
  return out;
}
}

#endif
