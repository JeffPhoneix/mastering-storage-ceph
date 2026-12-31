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
 * Ceph is not mounted.
 */
// 使用 CHECK_MOUNTED 的 JNI 入口发现上下文尚未挂载时提前抛出此异常。
public class CephNotMountedException extends IOException {

  // 该版本号用于校验未挂载异常的序列化兼容性。
  private static final long serialVersionUID = 1L;

  /**
   * Construct CephNotMountedException.
   */
  // 无附加说明时仍可按类型区分挂载状态错误。
  public CephNotMountedException() {
    super();
  }

  /**
   * Construct CephNotMountedException with message.
   */
  // JNI 的挂载检查通过此构造器传入固定消息“not mounted”。
  public CephNotMountedException(String s) {
    super(s);
  }
}
