/*
 * Permission is hereby granted, free of charge, to any person obtaining a
 * copy of this software and associated documentation files (the "Software"),
 * to deal in the Software without restriction, including without limitation
 * the rights to use, copy, modify, merge, publish, distribute, sublicense,
 * and/or sell copies of the Software, and to permit persons to whom the
 * Software is furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
 * DEALINGS IN THE SOFTWARE.
 */
package com.ceph.fs;

import java.io.IOException;

/**
 * Exception related to Ceph pool.
 */
// CephMount 将按名称或编号查池时的 FileNotFoundException 转成此异常。
public class CephPoolException extends IOException {

  // 用固定版本号标识可反序列化的存储池异常。
  private static final long serialVersionUID = 1L;

  /**
   * Construct CephPoolException.
   */
  // 没有查询条件可附带时仍可单独报告存储池错误。
  public CephPoolException() {
    super();
  }

  /**
   * Construct CephPoolException with message.
   */
  // 两种查池入口把未命中的池名或编号写入消息，未传递原异常对象。
  public CephPoolException(String s) {
    super(s);
  }
}
