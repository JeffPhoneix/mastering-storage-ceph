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

/**
 * Holds struct statvfs fields.
 */
// 一次 statfs 成功后由 JNI 将原生容量和目录统计写入此对象。
public class CephStatVFS {
  // 客户端以 4 MiB 作为报告块大小，字段单位为字节。
  public long bsize;
  // 容量计数的换算单位为每块的字节数，当前与 bsize 相同。
  public long frsize;
  // 总块数可受目录字节配额限制，乘以 frsize 才得到字节数。
  public long blocks;
  // 可用块数采用同一单位，按配额统计且已超额时为零。
  public long bavail;
  // 客户端汇总文件数配额根下的递归文件数与子目录数。
  public long files;
  // 客户端将原生 f_fsid 置为占位值 -1，不能据此区分集群。
  public long fsid;
  // 单个目录项名称的字节上限，不包含父目录路径。
  public long namemax;
}
