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
 * Holds struct stat fields.
 */
// 查询时由 JNI 原地填充，设置属性时由掩码决定采用哪些公开字段。
public class CephStat {

  /* Set from native */
  // 普通文件标记由查询时的模式位计算，手动修改 mode 不会重算。
  private boolean is_file;       /* S_ISREG */
  // 记录本次查询解析到的 inode 是否为目录。
  private boolean is_directory;  /* S_ISDIR */
  // 查询末级链接本身时才会保留该链接的类型。
  private boolean is_symlink;    /* S_ISLNK */

  // 同时包含文件类型和权限位，设置权限时需选中 SETATTR_MODE。
  public int mode;
  // 文件所有者的用户编号，由 SETATTR_UID 选择写回。
  public int uid;
  // 文件所属组的编号，由 SETATTR_GID 选择写回。
  public int gid;
  // 普通文件按有效字节长度报告，目录则使用目录统计值。
  public long size;
  // 客户端报告的块大小取条带单元字节数和 4096 中的较大值。
  public long blksize;
  // 非目录按 inode 大小向上取整到 512 字节块，目录固定记一块。
  public long blocks;
  // 访问时间以 Unix 纪元起的毫秒表示，读取时舍去不足一毫秒的部分。
  public long a_time;
  // 修改时间同样使用毫秒，JNI 写回时拆成秒和纳秒。
  public long m_time;

  // 只识别普通文件，其他非目录类型也可能返回假。
  public boolean isFile() {
    return is_file;
  }

  // 返回查询时保存的目录标记，无需再访问挂载点。
  public boolean isDir() {
    return is_directory;
  }

  // 检查路径末级本身是否为符号链接时应使用 lstat 的结果。
  public boolean isSymlink() {
    return is_symlink;
  }

}
