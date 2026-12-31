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

import java.util.Arrays;

/**
 * Holds information about a file extent in CephFS.
 */
// 记录查询时文件偏移所在条带单元的剩余范围和对应放置组的当前服务成员。
public class CephFileExtent {
  // 起点是调用方传入的文件字节偏移，可能落在条带单元中间。
  private long offset;
  // 剩余字节数按条带单元大小减去单元内偏移计算，未按文件末尾裁剪。
  private long length;
  // 保存 OSDMap 给出的 acting 集合中的 OSD 编号，后续映射变化不会自动更新数组。
  private int[] osds;

  // JNI 按两个 long 和一个 int 数组的固定签名查找此构造器。
  CephFileExtent(long offset, long length, int[] osds) {
    this.offset = offset;
    this.length = length;
    // 原生编号已复制到 Java 数组，此处直接保留数组引用。
    this.osds = osds;
  }

  /**
   * Get starting offset of extent.
   */
  // 返回文件坐标，不能直接用作对象内偏移。
  public long getOffset() {
    return offset;
  }

  /**
   * Get length of extent.
   */
  // 起点加此长度即下一条带单元的起点，跨界时应重新查询映射。
  public long getLength() {
    return length;
  }

  /**
   * Get list of OSDs with this extent.
   */
  // 直接返回内部数组，改动元素也会改变此结果对象的后续读值。
  public int[] getOSDs() {
    return osds;
  }

  /**
   * Pretty print.
   */
  public String toString() {
    return "extent[" + offset + "," + length + ","
      + Arrays.toString(osds) + "]";
  }
}
