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
import java.io.FileNotFoundException;
import java.net.InetAddress;
import java.util.concurrent.locks.Lock;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import java.lang.String;

import com.ceph.crush.Bucket;

// 一个实例对应一个 libcephfs 挂载上下文，工作目录和文件描述符均属于该客户端。
public class CephMount {

  /*
   * Set via JNI callback in native_ceph_create
   *
   * Do not touch!
   */
  // JNI 将 ceph_mount_info 指针存入此字段，后续静态原生方法均显式接收它。
  private long instance_ptr;

  /*
   * Flags for open().
   *
   * Must be synchronized with JNI if changed.
   */
  // 只读访问位由 JNI 换算为平台的 O_RDONLY。
  public static final int O_RDONLY    = 1;
  // 同一描述符需要读写时选此访问模式。
  public static final int O_RDWR      = 2;
  // 使用当前位置写入时，客户端先把写入起点移至文件末尾。
  public static final int O_APPEND    = 4;
  // 路径缺失时允许创建，此时才使用新文件的权限和布局参数。
  public static final int O_CREAT     = 8;
  // 请求在打开时将已有普通文件截到零字节。
  public static final int O_TRUNC     = 16;
  // 与 O_CREAT 一起使用时，已有路径会触发 EEXIST。
  public static final int O_EXCL      = 32;
  // 仅申请写访问，不能用该描述符读取文件内容。
  public static final int O_WRONLY    = 64;
  // 要求打开目标为目录，避免把普通文件当作目录使用。
  public static final int O_DIRECTORY = 128;

  /*
   * Whence flags for seek().
   *
   * Must be synchronized with JNI if changed.
   */
  // 以文件起点为基准解释字节偏移。
  public static final int SEEK_SET = 1;
  // 以该描述符当前的位置为基准移动。
  public static final int SEEK_CUR = 2;
  // 以文件末尾为基准，负偏移可向前定位。
  public static final int SEEK_END = 3;

  /*
   * Attribute flags for setattr().
   *
   * Must be synchronized with JNI if changed.
   */
  // 选择 CephStat.mode 作为本次权限更新的输入。
  public static final int SETATTR_MODE  = 1;
  // 选中后才将 uid 写为新的所有者编号。
  public static final int SETATTR_UID   = 2;
  // 允许单独更新所属组而保留原所有者。
  public static final int SETATTR_GID   = 4;
  // 选中 m_time 后按毫秒值更新修改时间。
  public static final int SETATTR_MTIME = 8;
  // 选中 a_time 后按毫秒值更新访问时间。
  public static final int SETATTR_ATIME = 16;

  /*
   * Flags for setxattr();
   *
   * Must be synchronized with JNI if changed.
   */
  // 仅在同名扩展属性不存在时创建。
  public static final int XATTR_CREATE  = 1;
  // 要求同名属性已经存在才能替换其值。
  public static final int XATTR_REPLACE = 2;
  // JNI 按单个枚举值将 3 映射为原生零标志，允许创建或替换。
  public static final int XATTR_NONE    = 3;

  /*
   * Flags for flock();
   *
   * Must be synchronized with JNI if changed.
   */
  // 申请允许其他共享持有者共存的文件锁。
  public static final int LOCK_SH       = 1;
  // 申请与其他持有者的共享锁和排他锁均冲突的文件锁。
  public static final int LOCK_EX       = 2;
  // 与加锁操作按位组合，遇到冲突时无需等待锁释放。
  public static final int LOCK_NB       = 4;
  // 请求撤销指定所有者持有的文件锁。
  public static final int LOCK_UN       = 8;

  /*
   * This is run by the class loader and will report early any problems
   * finding or linking in the shared JNI library.
   */
  // 在首次构造挂载对象前完成共享库链接。
  static {
    // 此处加载失败会中断 CephMount 类初始化。
    loadLibrary();
  }

  // 使用类监视器串行化从 CephMount 发起的加载。
  static synchronized void loadLibrary() {
    // 由共享加载器选择库路径并判断是否已完成 JNI 绑定。
    CephNativeLoader.getInstance().loadLibrary();
  }

  /*
   * Package-private: called from CephNativeLoader
   */
  // 供加载器缓存 Java 字段和构造器标识，不创建具体的挂载上下文。
  static native void native_initialize();

  /*
   * RW lock used for fine grained synchronization to native
   */
  // 每个挂载实例独立协调挂载状态切换和在途调用，锁的范围不跨实例。
  private final ReentrantReadWriteLock rwlock = new ReentrantReadWriteLock();
  // 普通操作包括写入和关闭都持共享锁，同一描述符的并发使用仍需调用方协调。
  private final Lock rlock = rwlock.readLock();
  // 挂载和卸载持独占锁，等待当前实例的共享调用退出后才能切换状态。
  private final Lock wlock = rwlock.writeLock();

  /*
   * Controls clean-up synchronization between the constructor and finalize().
   * If native_ceph_create fails, then we want a call to finalize() to not
   * attempt to clean-up native context, because there is none.
   */
  // 仅标记原生上下文创建成功，卸载后仍为真。
  private boolean initialized = false;

  /*
   * Try to clean-up. First, unmount() will catch users who forget to do the
   * unmount manually. Second, release() will destroy the entire context. It
   * is safe to call release after a failure in unmount.
   */
  // 终结时尽力卸载并释放上下文，两步各自忽略 Exception。
  protected void finalize() throws Throwable {
    // 构造中途失败时没有可交给原生释放函数的有效指针。
    if (initialized) {
      try {
        // 显式卸载过的实例也会走到这里，未挂载异常由本段捕获。
        unmount();
      } catch (Exception e) {}
      try {
        // 即使卸载抛出异常也尝试释放，仍挂载时 ceph_release 会拒绝删除上下文。
        native_ceph_release(instance_ptr);
      } catch (Exception e) {}
    }
    // 本类清理尝试结束后继续父类的终结流程。
    super.finalize();
  }

  /**
   * Create a new CephMount with specific client id.
   *
   * @param id client id.
   */
  // 按客户端身份创建可配置的上下文，访问文件前还需挂载。
  public CephMount(String id) {
    // 由 JNI 在 ceph_create 成功后回填当前对象的 instance_ptr。
    native_ceph_create(this, id);
    // 原生调用正常返回后才允许终结器使用该指针。
    initialized = true;
  }

  // 创建失败时 JNI 抛出异常，构造器不自行解释整数返回码。
  private static native int native_ceph_create(CephMount mount, String id);

  /**
   * Create a new CephMount with default client id.
   */
  // 未指定客户端身份时沿用原生默认值。
  public CephMount() {
    // 通过同一构造路径建立指针并设置清理标记。
    this(null);
  }

  /**
   * Activate the mount with a given root path.
   *
   * @param root The path to use as the root (pass null for "/").
   */
  // 将指定子树设为本次挂载的根，传 null 使用文件系统根目录。
  public void mount(String root) {
    // 独占整个挂载过程，避免另一线程同时检查并激活同一上下文。
    wlock.lock();
    try {
      // JNI 先检查是否已挂载，重复调用会在进入 ceph_mount 前抛出异常。
      native_ceph_mount(instance_ptr, root);
    } finally {
      // 挂载失败也释放独占锁，允许后续调用重新检查状态。
      wlock.unlock();
    }
  }

  // 非空根路径由 JNI 转为原生字符串，调用结束后释放。
  private static native int native_ceph_mount(long mountp, String root);

  /**
   * Deactivate the mount.
   *
   * The mount can be reactivated using mount(). Configuration parameters
   * previously set are not reset.
   */
  // 停用当前挂载但保留上下文和配置，之后可以再次挂载。
  public void unmount() {
    // 等待共享调用退出，避免原生卸载与使用该挂载的操作重叠。
    wlock.lock();
    try {
      // JNI 检查当前挂载状态，已卸载时直接报告 CephNotMountedException。
      native_ceph_unmount(instance_ptr);
    } finally {
      // 无论卸载结果如何都解除对后续挂载操作的阻塞。
      wlock.unlock();
    }
  }

  // 原生卸载错误经 JNI 转成异常传回调用方。
  private static native int native_ceph_unmount(long mountp);

  /*
   * Private access to low-level ceph_release.
   */
  // 只有未挂载的上下文才会被 ceph_release 删除。
  private static native int native_ceph_release(long mountp);

  /**
   * Load configuration from a file.
   *
   * @param path The path to the configuration file.
   */
  // 将本地配置文件读入该上下文，可以在挂载前调用。
  public void conf_read_file(String path) throws FileNotFoundException {
    // 共享锁阻止此时切换挂载状态，其他配置读写仍可进入。
    rlock.lock();
    try {
      // JNI 要求传入非空路径，文件缺失由错误映射报告。
      native_ceph_conf_read_file(instance_ptr, path);
    } finally {
      // 即使配置解析失败也要让等待挂载的线程继续。
      rlock.unlock();
    }
  }

  // 配置读取直接使用上下文，无需先通过已挂载检查。
  private static native int native_ceph_conf_read_file(long mountp, String path);

  /**
   * Set the value of a configuration option.
   *
   * @param option The configuration option to modify.
   * @param value The new value of the option.
   */
  // 为当前客户端设置单项配置，其他挂载实例有各自的上下文。
  public void conf_set(String option, String value) {
    // 配置修改也使用共享锁，不能据此把多次修改视为原子操作。
    rlock.lock();
    try {
      // 选项名和值交给原生配置接口解析，Java 不缓存副本。
      native_ceph_conf_set(instance_ptr, option, value);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 在调用 ceph_conf_set 后释放选项名和值的字符串引用。
  private static native int native_ceph_conf_set(long mountp, String option, String value);

  /**
   * Get the value of a configuration option.
   *
   * @param option The name of the configuration option.
   * @return The value of the option or null if option not found
   */
  // 查询当前配置值，选项未找到时返回 null。
  public String conf_get(String option) {
    rlock.lock();
    try {
      // JNI 对过长的值扩容重读，避免返回截断的字符串。
      return native_ceph_conf_get(instance_ptr, option);
    } finally {
      rlock.unlock();
    }
  }

  // 原生查询的 ENOENT 在这里保留为空值，其他错误走异常映射。
  private static native String native_ceph_conf_get(long mountp, String option);

  /**
   * Get file system status.
   *
   * @param path Path to file in file system.
   * @param statvfs CephStatVFS structure to hold status.
   */
  // 将指定路径对应的容量及文件统计写入调用方提供的对象。
  public void statfs(String path, CephStatVFS statvfs) throws FileNotFoundException {
    // 共享锁允许并发查询，调用方应避免多个线程同时填写同一结果对象。
    rlock.lock();
    try {
      // 只有 ceph_statfs 成功后 JNI 才逐字段更新 statvfs。
      native_ceph_statfs(instance_ptr, path, statvfs);
    } finally {
      rlock.unlock();
    }
  }

  // 路径和结果对象都必须非空，容量字段以块为单位传回。
  private static native int native_ceph_statfs(long mountp, String path, CephStatVFS statvfs);

  /**
   * Get the current working directory.
   *
   * @return The current working directory in Ceph.
   */
  // 读取当前挂载用于解析相对路径的工作目录。
  public String getcwd() {
    rlock.lock();
    try {
      // JNI 将客户端持有的路径转换为 Java 字符串返回。
      return native_ceph_getcwd(instance_ptr);
    } finally {
      rlock.unlock();
    }
  }

  // 原生查询只依赖挂载上下文，无需文件描述符。
  private static native String native_ceph_getcwd(long mountp);

  /**
   * Set the current working directory.
   *
   * @param path The directory set as the cwd.
   */
  // 更改此客户端后续相对路径解析的起点。
  public void chdir(String path) throws FileNotFoundException {
    // 共享锁不排斥其他路径操作，切换目录与下一次相对访问可以被其他线程穿插。
    rlock.lock();
    try {
      // 将路径交由已挂载客户端解析，目录不存在时抛出异常。
      native_ceph_chdir(instance_ptr, path);
    } finally {
      rlock.unlock();
    }
  }

  // 工作目录由原生客户端维护，Java 侧不另存路径。
  private static native int native_ceph_chdir(long mountp, String cwd);

  /**
   * List the contents of a directory.
   *
   * @param dir The directory.
   * @return List of files and directories excluding "." and "..".
   */
  // 列出目录中的名称，排除当前目录和父目录两项。
  public String[] listdir(String dir) throws FileNotFoundException {
    rlock.lock();
    try {
      // JNI 分批读取目录并汇总成数组，普通隐藏文件仍保留。
      return native_ceph_listdir(instance_ptr, dir);
    } finally {
      rlock.unlock();
    }
  }

  // 原生层在缓冲区不足时扩容重读，遍历结束后关闭目录句柄。
  private static native String[] native_ceph_listdir(long mountp, String path);

  /**
   * Create a hard link to an existing file.
   *
   * @param oldpath The target path of the link.
   * @param newpath The name of the link.
   */
  // 给已有文件增加一个指向同一 inode 的目录项。
  public void link(String oldpath, String newpath) throws FileNotFoundException {
    rlock.lock();
    try {
      // 先传已有路径再传新名称，后者被占用时可收到 EEXIST。
      native_ceph_link(instance_ptr, oldpath, newpath);
    } finally {
      rlock.unlock();
    }
  }

  // 两条路径在同一挂载上下文内交给 ceph_link。
  private static native int native_ceph_link(long mountp, String existing, String newname);

  /**
   * Unlink/delete a name from the file system.
   *
   * @param path The name to unlink/delete.
   */
  // 删除一个目录项，其他硬链接仍可指向原文件。
  public void unlink(String path) throws FileNotFoundException {
    rlock.lock();
    try {
      // 按名称解除链接，不会在 Java 侧关闭已打开的描述符。
      native_ceph_unlink(instance_ptr, path);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 将 ceph_unlink 返回的 ENOENT 映射为文件未找到异常。
  private static native int native_ceph_unlink(long mountp, String path);

  /**
   * Rename a file or directory.
   *
   * @param from The current path.
   * @param to The new path.
   */
  // 在同一挂载内移动或更名文件及目录。
  public void rename(String from, String to) throws FileNotFoundException {
    rlock.lock();
    try {
      // 将源和目的路径一次交给客户端，避免拆成独立的删除和创建。
      native_ceph_rename(instance_ptr, from, to);
    } finally {
      rlock.unlock();
    }
  }

  // 原生重命名接口负责检查目标是否可替换。
  private static native int native_ceph_rename(long mountp, String from, String to);

  /**
   * Create a directory.
   *
   * @param path The directory to create.
   * @param mode The mode of the new directory.
   */
  // 创建单级目录，要求父路径已经存在。
  public void mkdir(String path, int mode) {
    rlock.lock();
    try {
      // 传入新目录的模式位，由客户端处理父目录权限和名称冲突。
      native_ceph_mkdir(instance_ptr, path, mode);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 将 mode 作为整数直接交给 ceph_mkdir，无需转换打开标志。
  private static native int native_ceph_mkdir(long mountp, String path, int mode);

  /**
   * Create a directory and all parents.
   *
   * @param path The directory to create.
   * @param mode The mode of the new directory.
   */
  // 沿路径补建缺少的目录层级。
  public void mkdirs(String path, int mode) throws IOException {
    rlock.lock();
    try {
      // 由客户端逐级创建，中途失败时 Java 不回滚已创建的父目录。
      native_ceph_mkdirs(instance_ptr, path, mode);
    } finally {
      rlock.unlock();
    }
  }

  // ceph_mkdirs 接收整条路径及新建目录使用的模式位。
  private static native int native_ceph_mkdirs(long mountp, String path, int mode);

  /**
   * Delete a directory.
   *
   * @param path The directory to delete.
   */
  // 移除空目录，保留非空目录中的已有内容。
  public void rmdir(String path) throws FileNotFoundException {
    rlock.lock();
    try {
      // 由客户端检查目录类型及是否为空，失败不会递归删除子项。
      native_ceph_rmdir(instance_ptr, path);
    } finally {
      rlock.unlock();
    }
  }

  // 原生删除目录使用 ceph_rmdir，与删除普通文件名的入口分开。
  private static native int native_ceph_rmdir(long mountp, String path);

  /**
   * Read the value of a symbolic link.
   */
  // 读取链接中保存的目标文本，目标可以是相对路径。
  public String readlink(String path) throws FileNotFoundException {
    rlock.lock();
    try {
      // JNI 先查询链接长度，发现读取结果超出原估计时重新取长再读。
      return native_ceph_readlink(instance_ptr, path);
    } finally {
      rlock.unlock();
    }
  }

  // 原生层按实际读取长度补齐字符串结束符后转为 Java 字符串。
  private static native String native_ceph_readlink(long mountp, String path);

  /**
   * Create a symbolic link.
   *
   * @param oldpath Target of the symbolic link.
   * @param newpath Name of the link.
   */
  // 创建保存目标路径文本的符号链接，目标不必已存在。
  public void symlink(String oldpath, String newpath) {
    rlock.lock();
    try {
      // oldpath 是写入链接的内容，newpath 才是新建目录项的位置。
      native_ceph_symlink(instance_ptr, oldpath, newpath);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 按目标文本、链接名称的顺序调用 ceph_symlink。
  private static native int native_ceph_symlink(long mountp, String existing, String newname);

  /**
   * Get file status.
   *
   * @param path Path of file to stat.
   * @param stat CephStat structure to hold file status.
   */
  // 跟随末级符号链接，将目标属性写入 stat。
  public void stat(String path, CephStat stat) throws FileNotFoundException, CephNotDirectoryException {
    rlock.lock();
    try {
      // 路径缺失和中间分量不是目录分别映射为不同异常。
      native_ceph_stat(instance_ptr, path, stat);
    } finally {
      rlock.unlock();
    }
  }

  // 调用 ceph_statx 时传零标志，成功后由 fill_cephstat 填充字段。
  private static native int native_ceph_stat(long mountp, String path, CephStat stat);

  /**
   * Get file status, without following symlinks.
   *
   * @param path Path of file to stat.
   * @param stat CephStat structure to hold file status.
   */
  // 保留路径末级符号链接本身的类型和属性。
  public void lstat(String path, CephStat stat) throws FileNotFoundException, CephNotDirectoryException {
    rlock.lock();
    try {
      // 要判断链接本身是否存在，可在此调用成功后检查 stat.isSymlink()。
      native_ceph_lstat(instance_ptr, path, stat);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 通过 AT_SYMLINK_NOFOLLOW 禁止跟随末级链接。
  private static native int native_ceph_lstat(long mountp, String path, CephStat stat);

  /**
   * Set file attributes.
   *
   * @param path Path to file.
   * @param stat CephStat structure holding attributes.
   * @param mask Mask specifying which attributes to set.
   */
  // 按 SETATTR 位掩码更新字段，未选中的属性保持原值。
  public void setattr(String path, CephStat stat, int mask) throws FileNotFoundException {
    rlock.lock();
    try {
      // 只支持模式、用户、组及两项时间，修改长度需走截断接口。
      native_ceph_setattr(instance_ptr, path, stat, mask);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 转换掩码并将毫秒拆成秒和纳秒后调用 ceph_setattrx。
  private static native int native_ceph_setattr(long mountp, String relpath, CephStat stat, int mask);

  /**
   * Change file mode.
   * 
   * @param path Path to file.
   * @param mode New mode bits.
   */
  // 按路径修改目标权限，模式位不使用打开标志的编码。
  public void chmod(String path, int mode) throws FileNotFoundException {
    rlock.lock();
    try {
      // 交给客户端解析路径并判断是否允许更改权限。
      native_ceph_chmod(instance_ptr, path, mode);
    } finally {
      rlock.unlock();
    }
  }

  // 原生 chmod 直接接收 mode，无需构造完整的 CephStat。
  private static native int native_ceph_chmod(long mountp, String path, int mode);

  /**
   * Change file mode of an open file.
   *
   * @param fd The open file descriptor to change the mode bits on.
   * @param mode New mode bits.
   */
  // 通过已打开的描述符修改权限，路径更名后仍可定位原文件。
  public void fchmod(int fd, int mode) {
    rlock.lock();
    try {
      // 使用当前挂载的描述符表确定待修改的 inode。
      native_ceph_fchmod(instance_ptr, fd, mode);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 把无效描述符等原生错误转换为异常。
  private static native int native_ceph_fchmod(long mountp, int fd, int mode);

  /**
   * Truncate a file to a specified length.
   *
   * @param path Path of the file.
   * @param size New file length.
   */
  // 按路径将文件长度设为指定字节数，缩短时丢弃尾部内容。
  public void truncate(String path, long size) throws FileNotFoundException {
    rlock.lock();
    try {
      // size 是新的绝对长度，不能用需要删掉的字节数代替。
      native_ceph_truncate(instance_ptr, path, size);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 将 Java 的长整型长度转换为原生文件偏移类型。
  private static native int native_ceph_truncate(long mountp, String path, long size);

  /**
   * Open a file.
   *
   * @param path Path of file to open or create.
   * @param flags Open flags.
   * @param mode Permission mode.
   * @return File descriptor.
   */
  // 打开文件并取得本客户端的描述符，mode 仅用于新建文件。
  public int open(String path, int flags, int mode) throws FileNotFoundException {
    // 共享锁覆盖路径解析到描述符返回，调用结束后不再阻止卸载。
    rlock.lock();
    try {
      // 客户端启用权限检查时，新建检查父目录，打开已有文件检查目标访问模式。
      return native_ceph_open(instance_ptr, path, flags, mode);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 将 Java 标志逐位映射为平台标志，普通打开不指定条带布局。
  private static native int native_ceph_open(long mountp, String path, int flags, int mode);

  /**
   * Open a file with a specific file layout.
   *
   * @param path Path of file to open or create.
   * @param flags Open flags.
   * @param mode Permission mode.
   * @param stripe_unit File layout stripe unit size.
   * @param stripe_count File layout stripe count.
   * @param object_size Size of each object.
   * @param data_pool The target data pool.
   * @return File descriptor.
   */
  // 创建时可指定条带单元字节数、轮转对象数、对象字节数及数据池。
  public int open(String path, int flags, int mode, int stripe_unit, int stripe_count,
      int object_size, String data_pool) throws FileNotFoundException {
    rlock.lock();
    try {
      // 只有新建分支把布局装入 CREATE 请求，打开已有文件不会重排数据。
      return native_ceph_open_layout(instance_ptr, path, flags, mode, stripe_unit,
          stripe_count, object_size, data_pool);
    } finally {
      rlock.unlock();
    // 即使独占创建遇到同名文件，也要释放共享锁以免阻塞卸载。
    }
  }

  // 池名可传 null，非空名称由客户端在创建时查 OSDMap 解析为池编号。
  private static native int native_ceph_open_layout(long mountp, String path,
      int flags, int mode, int stripe_unit, int stripe_count, int object_size, String data_pool);

  /**
   * Close an open file.
   *
   * @param fd The file descriptor.
   */
  // 交还当前客户端的文件描述符，后续操作不得继续依赖该编号。
  public void close(int fd) {
    // 此锁允许读写并发进入，关闭前应协调仍需使用该描述符的线程。
    rlock.lock();
    try {
      // 由客户端移除描述符表项，要求确认写回结果时应先执行 fsync。
      native_ceph_close(instance_ptr, fd);
    } finally {
      rlock.unlock();
    }
  }

  // 客户端即使在释放句柄时报错也会回收编号，不能凭关闭异常盲目重试。
  private static native int native_ceph_close(long mountp, int fd);

  /**
   * Seek to a position in a file.
   *
   * @param fd File descriptor.
   * @param offset New offset.
   * @param whence Whence value.
   * @return The new offset.
   */
  // 按选定基准移动文件位置，返回相对文件起点的字节偏移。
  public long lseek(int fd, long offset, int whence) {
    rlock.lock();
    try {
      // JNI 只接受三个 SEEK 常量，未知基准会在调用客户端前触发参数异常。
      return native_ceph_lseek(instance_ptr, fd, offset, whence);
    } finally {
      rlock.unlock();
    }
  }

  // 文件位置保存在原生文件句柄中，后续按当前位置读写会使用它。
  private static native long native_ceph_lseek(long mountp, int fd, long offset, int whence);

  /**
   * Read from a file.
   *
   * @param fd The file descriptor.
   * @param buf Buffer to for data read.
   * @param size Amount of data to read into the buffer.
   * @param offset Offset to read from (-1 for current position).
   * @return The number of bytes read.
   */
  // 从文件读取至数组起点，调用方只应使用返回字节数覆盖的前缀。
  public long read(int fd, byte[] buf, long size, long offset) {
    // 共享锁保证等待数据期间不会卸载，但不独占输出数组。
    rlock.lock();
    try {
      // 偏移为 -1 时使用并推进句柄位置，显式非负偏移则用于定位读取。
      return native_ceph_read(instance_ptr, fd, buf, size, offset);
    } finally {
      // 读取失败抛出异常时也要结束本次对挂载的共享访问。
      rlock.unlock();
    }
  }

  // JNI 检查请求长度非负且不超过数组容量，读取成功后将结果写回数组。
  private static native long native_ceph_read(long mountp, int fd, byte[] buf, long size, long offset);

  /**
   * Write to a file at a specific offset.
   *
   * @param fd The file descriptor.
   * @param buf Buffer to write.
   * @param size Amount of data to write.
   * @param offset Offset to write from (-1 for current position).
   * @return The number of bytes written.
   */
  // 写入数组前 size 个字节，返回的写入量不能证明缓存已完成回写。
  public long write(int fd, byte[] buf, long size, long offset) {
    // 写调用持共享锁，其他文件操作仍能进入同一客户端。
    rlock.lock();
    try {
      // 偏移为 -1 时客户端使用句柄位置并检查追加标志，显式偏移直接指定写入位置。
      return native_ceph_write(instance_ptr, fd, buf, size, offset);
    } finally {
      // 共享锁随本次调用结束而释放，后台脏数据可能仍在等待提交。
      rlock.unlock();
    }
  }

  // 非内联数据进入缓冲写路径后，ObjectCacher 按文件布局拆分数据，后续由 Objecter 提交对象写入。
  private static native long native_ceph_write(long mountp, int fd, byte[] buf, long size, long offset);

  /**
   * Truncate a file.
   *
   * @param fd File descriptor of the file to truncate.
   * @param size New file size.
   */
  // 通过已打开的描述符调整文件字节长度，无需再次解析路径。
  public void ftruncate(int fd, long size) {
    rlock.lock();
    try {
      // 把目标长度交给客户端，即使文件已改名也按原句柄定位。
      native_ceph_ftruncate(instance_ptr, fd, size);
    } finally {
      rlock.unlock();
    }
  }

  // 原生截断接口接收完整的新长度，起点固定为文件开头。
  private static native int native_ceph_ftruncate(long mountp, int fd, long size);

  /**
   * Synchronize a file with the file system.
   *
   * @param fd File descriptor to synchronize.
   * @param dataonly Synchronize only data.
   */
  // 等待文件数据提交，dataonly 为假时还同步相关元数据。
  public void fsync(int fd, boolean dataonly) {
    // 等待原生同步期间仍持共享锁，其他线程可在此期间发起新的写入。
    rlock.lock();
    try {
      // 客户端等待数据回写，当前同步成功后还会检查句柄记录的异步错误。
      native_ceph_fsync(instance_ptr, fd, dataonly);
    } finally {
      // 即使回写失败也允许后续关闭或卸载继续执行。
      rlock.unlock();
    }
  }

  // 传 true 时客户端跳过对元数据能力更新及尚未安全提交的 MDS 请求的等待。
  private static native int native_ceph_fsync(long mountp, int fd, boolean dataonly);

  /**
   * Apply or remove an advisory lock.
   *
   * @param fd File descriptor to lock or unlock.
   * @param operation the advisory lock operation to be performed on the file
   * descriptor among LOCK_SH (shared lock), LOCK_EX (exclusive lock),
   * or LOCK_UN (remove lock). The LOCK_NB value can be ORed to perform a
   * non-blocking operation.
   * @param owner the user-supplied owner identifier (an arbitrary integer)
   */
  // 按调用方提供的所有者编号对整个文件申请或释放建议锁。
  public void flock(int fd, int operation, long owner) throws IOException {
    // 阻塞式加锁等待期间仍占用挂载共享锁，卸载需等本次调用退出。
    rlock.lock();
    try {
      // JNI 逐位转换锁操作，遇到未知位会在请求发出前拒绝该组合。
      native_ceph_flock(instance_ptr, fd, operation, owner);
    } finally {
      rlock.unlock();
    }
  }

  // owner 按无符号 64 位传给客户端，解锁时应沿用加锁时的标识。
  private static native int native_ceph_flock(long mountp, int fd, int operation, long owner);

  /**
   * Get file status.
   *
   * @param fd The file descriptor.
   * @param stat The object in which to store the status.
   */
  // 读取已打开文件的属性，结果对应句柄绑定的 inode。
  public void fstat(int fd, CephStat stat) {
    rlock.lock();
    try {
      // 通过描述符查询可避开路径更名或被替换后重新查找的歧义。
      native_ceph_fstat(instance_ptr, fd, stat);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 将 ceph_fstatx 的结果按与路径查询相同的字段规则写入 stat。
  private static native int native_ceph_fstat(long mountp, int fd, CephStat stat);

  /**
   * Synchronize the client with the file system.
   */
  // 同步整个客户端的文件数据及元数据，范围覆盖多个打开文件。
  public void sync_fs() {
    rlock.lock();
    try {
      // 客户端发起缓存刷新并等待未完成的元数据请求和能力刷新。
      native_ceph_sync_fs(instance_ptr);
    } finally {
      rlock.unlock();
    }
  }

  // 原生全局同步等待缓存回调，但没有像单文件 fsync 那样提取句柄异步错误。
  private static native int native_ceph_sync_fs(long mountp);

  /**
   * Get an extended attribute value.
   *
   * If the buffer is large enough to hold the entire attribute value, or
   * buf is null, the size of the value is returned.
   *
   * @param path File path.
   * @param name Name of the attribute.
   * @param buf Buffer to store attribute value.
   * @return The length of the attribute value. See description for more
   * details.
   */
  // 跟随末级链接读取扩展属性，传 null 可先查询值的字节数。
  public long getxattr(String path, String name, byte[] buf) throws FileNotFoundException {
    rlock.lock();
    try {
      // 缓冲区过小时 JNI 改查所需长度，调用方应按返回大小扩容后重读。
      return native_ceph_getxattr(instance_ptr, path, name, buf);
    } finally {
      rlock.unlock();
    }
  }

  // 原生读取使用数组全长作为容量，属性值可以包含零字节。
  private static native long native_ceph_getxattr(long mountp, String path, String name, byte[] buf);

  /**
   * Get an extended attribute value of a symbolic link.
   *
   * If the buffer is large enough to hold the entire attribute value, or
   * buf is null, the size of the value is returned.
   *
   * @param path File path.
   * @param name Name of attribute.
   * @param buf Buffer to store attribute value.
   * @return The length of the attribute value. See description for more
   * details.
   */
  // 读取链接本身的扩展属性，避免查询到目标文件上的同名值。
  public long lgetxattr(String path, String name, byte[] buf) throws FileNotFoundException {
    rlock.lock();
    try {
      // 传空引用时仅取长度，两次调用之间属性仍可能变化。
      return native_ceph_lgetxattr(instance_ptr, path, name, buf);
    } finally {
      rlock.unlock();
    }
  }

  // ceph_lgetxattr 返回 ERANGE 时按零容量重新查询当前长度。
  private static native long native_ceph_lgetxattr(long mountp, String path, String name, byte[] buf);

  /**
   * List extended attributes.
   *
   * @param path File path.
   * @return List of attribute names.
   */
  // 列出路径目标的扩展属性名称，值需按名称另取。
  public String[] listxattr(String path) throws FileNotFoundException {
    rlock.lock();
    try {
      // JNI 遇到名称列表超出缓冲区时扩容并重新查询。
      return native_ceph_listxattr(instance_ptr, path);
    } finally {
      rlock.unlock();
    }
  }

  // 原生层把以零字节分隔的名称逐个转换为 Java 字符串。
  private static native String[] native_ceph_listxattr(long mountp, String path);

  /**
   * List extended attributes of a symbolic link.
   *
   * @param path File path.
   * @return List of attribute names.
   */
  // 列出末级链接自身携带的扩展属性名称。
  public String[] llistxattr(String path) throws FileNotFoundException {
    rlock.lock();
    try {
      // 使用不跟随末级链接的入口，便于随后逐项调用 lgetxattr。
      return native_ceph_llistxattr(instance_ptr, path);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 先取完整名称列表，再按解析出的名称数量分配数组。
  private static native String[] native_ceph_llistxattr(long mountp, String path);

  /**
   * Remove an extended attribute.
   *
   * @param path File path.
   * @param name Name of attribute.
   */
  // 删除路径目标上的指定扩展属性，保留其他名称的值。
  public void removexattr(String path, String name) throws FileNotFoundException {
    rlock.lock();
    try {
      // 路径和属性名分别传入，客户端负责解析链接目标。
      native_ceph_removexattr(instance_ptr, path, name);
    } finally {
      rlock.unlock();
    }
  }

  // 原生删除只接收属性名，不需要先读取旧值。
  private static native int native_ceph_removexattr(long mountp, String path, String name);

  /**
   * Remove an extended attribute from a symbolic link.
   *
   * @param path File path.
   * @param name Name of attribute.
   */
  // 移除链接自身的属性，不改动链接指向的文件。
  public void lremovexattr(String path, String name) throws FileNotFoundException {
    rlock.lock();
    try {
      // 即使链接目标带有同名属性，也只向末级链接发出删除请求。
      native_ceph_lremovexattr(instance_ptr, path, name);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 将路径和名称交给 ceph_lremovexattr 并转换错误码。
  private static native int native_ceph_lremovexattr(long mountp, String path, String name);

  /**
   * Set the value of an extended attribute.
   *
   * @param path The file path.
   * @param name The attribute name.
   * @param buf The attribute value.
   * @param size The size of the attribute value.
   * @param flags Flag controlling behavior (XATTR_CREATE/REPLACE/NONE).
   */
  // 用数组前 size 个字节设置目标属性，flags 选择创建、替换或两者均可。
  public void setxattr(String path, String name, byte[] buf, long size, int flags) throws FileNotFoundException {
    rlock.lock();
    try {
      // JNI 检查长度没有越过数组末端，再按单个标志值选择存在性约束。
      native_ceph_setxattr(instance_ptr, path, name, buf, size, flags);
    } finally {
      rlock.unlock();
    }
  }

  // 未知标志会触发参数异常，XATTR_NONE 则转换为原生零标志。
  private static native int native_ceph_setxattr(long mountp, String path, String name, byte[] buf, long size, int flags);

  /**
   * Set the value of an extended attribute on a symbolic link.
   *
   * @param path The file path.
   * @param name The attribute name.
   * @param buf The attribute value.
   * @param size The size of the attribute value.
   * @param flags Flag controlling behavior (XATTR_CREATE/REPLACE/NONE).
   */
  // 在符号链接本身设置二进制属性，长度以字节计。
  public void lsetxattr(String path, String name, byte[] buf, long size, int flags) throws FileNotFoundException {
    rlock.lock();
    try {
      // 通过不跟随链接的入口把存在性检查限定在该链接上。
      native_ceph_lsetxattr(instance_ptr, path, name, buf, size, flags);
    } finally {
      rlock.unlock();
    }
  }

  // JNI 要求数组引用不为 null 且长度在数组范围内，按指定前缀传给 ceph_lsetxattr。
  private static native int native_ceph_lsetxattr(long mountp, String path, String name, byte[] buf, long size, int flags);

  /**
   * Get the stripe unit of a file.
   *
   * @param fd The file descriptor.
   * @return The stripe unit.
   */
  // 取得文件实际布局中单个条带单元的字节数。
  public int get_file_stripe_unit(int fd) {
    rlock.lock();
    try {
      // 根据已打开文件的布局查询，不依赖创建时传入的参数。
      return native_ceph_get_file_stripe_unit(instance_ptr, fd);
    } finally {
      rlock.unlock();
    }
  }

  // 原生层读取 fdescribe_layout 的 stripe_unit 字段，描述符失效时报告错误。
  private static native int native_ceph_get_file_stripe_unit(long mountp, int fd);

  /**
   * Get the name of the pool a file is stored in.
   *
   * @param fd An open file descriptor.
   * @return The pool name.
   */
  // 返回该文件布局选用的数据池名称，可能与文件系统默认池不同。
  public String get_file_pool_name(int fd) {
    rlock.lock();
    try {
      // JNI 先查询名称长度再取名称，两次之间名称变长会重新分配并重试。
      return native_ceph_get_file_pool_name(instance_ptr, fd);
    } finally {
      rlock.unlock();
    }
  }

  // 原生层按描述符查布局，再将其中的池编号解析成名称。
  private static native String native_ceph_get_file_pool_name(long mountp, int fd);
  
  /**
   * Get the default data pool of cephfs.
   * 
   * @return The pool name.
   */ 
  // 查询当前文件系统的默认数据池，无需先打开文件。
  public String get_default_data_pool_name() {
    rlock.lock();
    try {
      // 客户端从 MDSMap 取得首个数据池编号，再通过 OSDMap 查名。
      return native_ceph_get_default_data_pool_name(instance_ptr);
    } finally {
      rlock.unlock();
    }
  }
  
  // JNI 首次探测名称长度失败时直接返回 null，第二次读取失败才调用错误映射。
  private static native String native_ceph_get_default_data_pool_name(long mountp);

  /**
   * Get the replication of a file.
   *
   * @param fd The file descriptor.
   * @return The file replication.
   */
  // 查询文件所属池配置的大小，不能由此推断当前可用副本数。
  public int get_file_replication(int fd) {
    rlock.lock();
    try {
      // 客户端先从文件布局取池编号，再按编号查询池配置。
      return native_ceph_get_file_replication(instance_ptr, fd);
    } finally {
      rlock.unlock();
    }
  }

  // 底层读取池的 size 字段，纠删码池的值不能直接解释为完整副本数。
  private static native int native_ceph_get_file_replication(long mountp, int fd);

  /**
   * Favor reading from local replicas when possible.
   *
   * @param state Enable or disable localized reads.
   */
  // 设置当前客户端读取时是否优先选择本地副本。
  public void localize_reads(boolean state) {
    rlock.lock();
    try {
      // 开启只表达读取偏好，实际服务成员仍取决于对象映射。
      native_ceph_localize_reads(instance_ptr, state);
    } finally {
      rlock.unlock();
    }
  }

  // 原生层按布尔值设置或清除 Filer 的 LOCALIZE_READS 标志。
  private static native int native_ceph_localize_reads(long mountp, boolean on);

  /**
   * Get file layout stripe unit granularity.
   *
   * @return Stripe unit granularity.
   */
  // 查询布局条带单元的最小粒度，单位为字节。
  public int get_stripe_unit_granularity() {
    rlock.lock();
    try {
      // 此查询只需有效挂载，无须提供文件描述符。
      return native_ceph_get_stripe_unit_granularity(instance_ptr);
    } finally {
      rlock.unlock();
    }
  }

  // libcephfs 返回当前定义为 64 KiB 的 CEPH_MIN_STRIPE_UNIT，具体文件的单元大小需另查。
  private static native int native_ceph_get_stripe_unit_granularity(long mountp);

  /**
   * Get the pool id for the named pool.
   *
   * @param name The pool name.
   * @return The pool id.
   */
  // 将非空池名解析为 Java 整数范围内的存储池编号。
  public int get_pool_id(String name) throws CephPoolException {
    rlock.lock();
    try {
      // 通过当前客户端的 OSDMap 查名，编号超过有符号整数上限时原生层报错。
      return native_ceph_get_pool_id(instance_ptr, name);
    // 仅转换 JNI 对 ENOENT 抛出的文件未找到异常。
    } catch (FileNotFoundException e) {
      // 在新异常中保留实际查询的名称，便于定位缺失的池。
      throw new CephPoolException("pool name " + name + " not found");
    } finally {
      // 重抛池异常前同样归还共享锁。
      rlock.unlock();
    }
  }

  // JNI 沿用通用 ENOENT 映射，由外层补充存储池语义。
  private static native int native_ceph_get_pool_id(long mountp, String name) throws FileNotFoundException;

  /**
   * Get the pool replication factor.
   *
   * @param pool_id The pool id.
   * @return Number of replicas stored in the pool.
   */
  // 按池编号查询配置的 size，不需要打开该池上的文件。
  public int get_pool_replication(int pool_id) throws CephPoolException {
    rlock.lock();
    try {
      // 客户端在当前 OSDMap 中检查该编号是否存在后读取池大小。
      return native_ceph_get_pool_replication(instance_ptr, pool_id);
    // 池编号不存在时才改用专门的存储池异常。
    } catch (FileNotFoundException e) {
      // 把未命中的编号带回调用方，其他原生错误仍按原类型传播。
      throw new CephPoolException("pool id " + pool_id + " not found");
    } finally {
      rlock.unlock();
    }
  }

  // 原生层以 ENOENT 表示池缺失，JNI 先将其转为 FileNotFoundException。
  private static native int native_ceph_get_pool_replication(long mountp, int pool_id) throws FileNotFoundException;

  /**
   * Get file extent containing a given offset.
   *
   * @param fd The file descriptor.
   * @param offset Offset in file.
   * @return A CephFileExtent object.
   */
  // 查询从文件字节偏移到当前条带单元末尾的映射，长度可能越过文件末尾。
  public CephFileExtent get_file_extent(int fd, long offset) {
    // 共享锁阻止查询期间卸载，但不能冻结 OSDMap 或阻止并发关闭。
    rlock.lock();
    try {
      // 客户端按一个字节定位对象，再查该对象所在放置组的当前服务成员。
      return native_ceph_get_file_extent_osds(instance_ptr, fd, offset);
    } finally {
      // 映射失败或结果构造抛出异常时也会释放挂载共享锁。
      rlock.unlock();
    }
  }

  // JNI 先探测成员数量再取编号，容量不足时重新探测并按实际数量构造结果。
  private static native CephFileExtent native_ceph_get_file_extent_osds(long mountp, int fd, long offset);

  /**
   * Get the fully qualified CRUSH location of an OSD.
   *
   * Returns (type, name) string pairs for each device in the CRUSH bucket
   * hierarchy starting from the given OSD to the root.
   *
   * @param osd The OSD device id.
   * @return List of pairs.
   */
  // 按 OSD 编号查询从设备向根延伸的 CRUSH 层级。
  public Bucket[] get_osd_crush_location(int osd) {
    rlock.lock();
    try {
      // JNI 将每层的类型、名称依次放入同一字符串数组。
      String[] parts = native_ceph_get_osd_crush_location(instance_ptr, osd);
      // 每两个字符串组成一层，空路径产生空数组。
      Bucket[] path = new Bucket[parts.length / 2];
      // 沿原生返回顺序逐层转换，保留设备到根的先后关系。
      for (int i = 0; i < path.length; i++)
        // 偶数下标取桶类型，紧随的奇数下标取该桶的名称。
        path[i] = new Bucket(parts[i*2], parts[i*2+1]);
      // 全部层级构造完成后才将路径交给调用方。
      return path;
    } finally {
      // 取路径或构造桶失败时仍会解除对卸载的阻塞。
      rlock.unlock();
    }
  }

  // JNI 按原生路径字节数分配缓冲区，路径变长导致 ERANGE 时重新查询。
  private static native String[] native_ceph_get_osd_crush_location(long mountp, int osd);

  /**
   * Get the network address of an OSD.
   *
   * @param osd The OSD device id.
   * @return The network address.
   */
  // 将 OSD 编号解析为查询时的网络地址，不包含服务端口。
  public InetAddress get_osd_address(int osd) {
    rlock.lock();
    try {
      // 可传入区间结果中的 OSD 编号，地址来自本次独立查询。
      return native_ceph_get_osd_addr(instance_ptr, osd);
    } finally {
      rlock.unlock();
    }
  }

  // 原生地址查询成功后由 JNI 将套接字地址转换成 InetAddress。
  private static native InetAddress native_ceph_get_osd_addr(long mountp, int osd);
}
