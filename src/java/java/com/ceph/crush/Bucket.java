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
package com.ceph.crush;

// CephMount 返回的路径从 OSD 的直接父桶向根排列，每个 Bucket 只记录其中一级。
public class Bucket {
  // 父桶的 CRUSH 类型名，例如 host 或 rack，用来区分拓扑层级。
  private String type;
  // 该父桶在 CRUSH 图中的名称，例如 host 类型下的 node01。
  private String name;

  // CephMount 将 JNI 数组中下标 2*i 和 2*i+1 的字符串依次作为同一级的类型和名称传入。
  public Bucket(String type, String name) {
    // 原样保存这次查询的字符串，后续 OSDMap 更新不会刷新已有对象。
    this.type = type;
    this.name = name;
  }

  // 调用方可按类型查找目标层级，无需假定它在路径中的固定下标。
  public String getType() {
    return type;
  }

  // 返回该层的具体桶名，供调用方区分同一类型的不同桶。
  public String getName() {
    return name;
  }

  public String toString() {
    return "bucket[" + type + "," + name + "]";
  }
}
