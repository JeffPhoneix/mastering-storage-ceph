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
 * Ceph is already mounted.
 */
// 同一挂载上下文已激活时，JNI 在调用 ceph_mount 前拒绝再次挂载。
public class CephAlreadyMountedException extends IOException {

  // 固定重复挂载异常的序列化版本，供反序列化时核对。
  private static final long serialVersionUID = 1L;

  /**
   * Construct CephAlreadyMountedException.
   */
  // 调用方无需附加挂载信息时可仅按异常类型报告冲突。
  public CephAlreadyMountedException() {
    super();
  }

  /**
   * Construct CephAlreadyMountedException with message.
   */
  // JNI 的重复挂载分支传入空串，捕获方应按类型判断。
  public CephAlreadyMountedException(String s) {
    super(s);
  }
}
