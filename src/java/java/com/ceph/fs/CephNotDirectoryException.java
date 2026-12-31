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
 * Component of path is not a directory.
 */
// JNI 用此类型传递 ENOTDIR，路径分量存在但无法作为目录继续解析。
public class CephNotDirectoryException extends IOException {

  // 固定路径类型异常的序列化版本，便于读取已有异常对象。
  private static final long serialVersionUID = 1L;

  /**
   * Construct CephNotDirectoryException.
   */
  // 无需指出具体路径分量时可以只传递异常类型。
  public CephNotDirectoryException() {
    super();
  }

  /**
   * Construct CephNotDirectoryException with message.
   */
  // JNI 映射 ENOTDIR 时传入空串，调用方需自行保留查询路径。
  public CephNotDirectoryException(String s) {
    super(s);
  }
}
