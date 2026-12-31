// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <boost/archive/iterators/base64_from_binary.hpp>
#include <boost/archive/iterators/binary_from_base64.hpp>
#include <boost/archive/iterators/insert_linebreaks.hpp>
#include <boost/archive/iterators/transform_width.hpp>
#include <boost/archive/iterators/remove_whitespace.hpp>
#include <limits>
#include <string>
#include <string_view>

namespace rgw {

  /*
   * A header-only Base64 encoder built on boost::archive.  The
   * formula is based on a class poposed for inclusion in boost in
   * 2011 by Denis Shevchenko (abandoned), updated slightly
   * (e.g., uses std::string_view).
   *
   * Also, wrap_width added as template argument, based on
   * feedback from Marcus.
   */

  // 将二进制视图编码为文本，模板参数控制编码字符的换行间隔。
  template<int wrap_width = std::numeric_limits<int>::max()>
  inline std::string to_base64(std::string_view sview)
  {
    using namespace boost::archive::iterators;

    // output must be =padded modulo 3
    // 从输入字节数计算末组缺少的字节数，不直接修改输入。
    auto psize = sview.size();
    // 每组三字节对应四个编码字符，最多还需补两位。
    while ((psize % 3) != 0) {
      ++psize;
    }

    /* RFC 2045 requires linebreaks to be present in the output
     * sequence every at-most 76 characters (MIME-compliance),
     * but we could likely omit it. */
    // 先将八位字节重排为六位索引，再映射字符并按指定宽度换行。
    typedef
      insert_linebreaks<
        base64_from_binary<
          transform_width<
	    std::string_view::const_iterator
            ,6,8>
          >
          ,wrap_width
        > b64_iter;

    // 按视图边界消费原始数据，内含零字节也参与编码。
    std::string outstr(b64_iter(sview.data()),
		       b64_iter(sview.data() + sview.size()));

    // pad outstr with '=' to a length that is a multiple of 3
    // 差值就是等号数，忽略换行后编码字符总数为四的倍数。
    for (size_t ix = 0; ix < (psize-sview.size()); ++ix)
      outstr.push_back('=');

    return outstr;
  }

  // 从可能带换行的文本恢复二进制字符串，迭代器异常由调用方处理。
  inline std::string from_base64(std::string_view sview)
  {
    using namespace boost::archive::iterators;
    // 空视图没有末字符，直接返回空结果。
    if (sview.empty())
      return std::string();
    /* MIME-compliant input will have line-breaks, so we have to
     * filter WS */
    // 迭代时先过滤空白，再把六位编码值重组为八位字节。
    typedef
      transform_width<
      binary_from_base64<
	remove_whitespace<
	  std::string_view::const_iterator>>
      ,8,6
      > b64_iter;

    // 先移除紧贴末尾的填充符，循环依赖去掉填充后仍有字符可读。
    while (sview.back() == '=')
      sview.remove_suffix(1);

    // 按缩短后的范围解码，返回的字节串可能包含零值。
    std::string outstr(b64_iter(sview.data()),
		      b64_iter(sview.data() + sview.size()));

    return outstr;
  }
} /* namespace */
