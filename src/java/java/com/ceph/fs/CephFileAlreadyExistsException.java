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
 * Ceph file/directory already exists.
 */
// JNI 将 EEXIST 映射到此类型，独占创建遇到已有路径时可单独捕获。
public class CephFileAlreadyExistsException extends IOException {

  // 序列化时用此版本号标识名称冲突异常的兼容性。
  private static final long serialVersionUID = 1L;

  /**
   * Construct CephFileAlreadyExistsException.
   */
  // 只需报告名称已占用时可省略路径说明。
  public CephFileAlreadyExistsException() {
    super();
  }

  /**
   * Construct CephFileAlreadyExistsException with message.
   */
  // 通用错误映射传入空串，消息中未必包含冲突路径。
  public CephFileAlreadyExistsException(String s) {
    super(s);
  }
}
