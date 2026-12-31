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

// 集中完成 CephFS 共享库装载和 Java 字段绑定，供同一类加载器下的挂载实例复用。
class CephNativeLoader {
  // 所有调用者共用该实例的监视器，避免各自初始化同一组 JNI 标识。
  private static final CephNativeLoader instance = new CephNativeLoader();
  // 只有共享库装载和 native_initialize 都正常返回后才置位。
  private static boolean initialized = false;

  // 该环境变量指定完整库路径，设置后会跳过默认搜索。
  private static final String JNI_PATH_ENV_VAR = "CEPH_JNI_PATH";
  // 交给 JVM 按平台规则解析的库名不含前缀和扩展名。
  private static final String LIBRARY_NAME = "cephfs_jni";
  // 按固定目录回退时需要拼接实际的 Linux 共享库文件名。
  private static final String LIBRARY_FILE = "libcephfs_jni.so";

  // 限制外部构造，确保加载操作使用同一个同步对象。
  private CephNativeLoader() {}

  // CephMount 通过此入口取得共享加载器。
  public static CephNativeLoader getInstance() {
    return instance;
  }

  // 在实例监视器内串行检查和初始化，抛出异常时也会退出监视器。
  public synchronized void loadLibrary() {
    // 先前调用已完成字段绑定时，跳过重复装载和全局引用创建。
    if (initialized)
      return;

    // 本次装载结果只用于 finally 中的日志，不代表字段绑定成功。
    boolean success = false;

    /*
     * Allow a Ceph specific environment variable to force
     * the loading path.
     */
    // 在进入默认搜索流程前读取调用方指定的覆盖路径。
    String path = System.getenv(JNI_PATH_ENV_VAR);
    try {
      // 即使值为空串也会走显式路径分支，加载失败直接向外传播。
      if (path != null) {
        System.out.println("Loading libcephfs-jni: " + path);
        // System.load 要求绝对路径，此分支不会尝试其他目录。
        System.load(path);
        success = true;
      } else {
        try {
          /*
           * Try default Java loading path(s)
           */
          System.out.println("Loading libcephfs-jni from default path: " +
              System.getProperty("java.library.path"));
          // 未指定路径时先让 JVM 在自身的库搜索路径中解析库名。
          System.loadLibrary(LIBRARY_NAME);
          success = true;
        // 只有链接失败才转向固定目录，其他异常继续向外传播。
        } catch (final UnsatisfiedLinkError ule1) {
          try {
            /*
             * Try RHEL/CentOS default path
             */
            path = "/usr/lib64/" + LIBRARY_FILE;
            System.out.println("Loading libcephfs-jni: " + path);
            // 尝试直接装载 /usr/lib64 下的共享库。
            System.load(path);
            success = true;
          // 第二次链接失败后只剩 /usr/lib/jni 这一处候选。
          } catch (final UnsatisfiedLinkError ule2) {
            /*
             * Try Ubuntu default path
             */
            path = "/usr/lib/jni/" + LIBRARY_FILE;
            System.out.println("Loading libcephfs-jni: " + path);
            // 末次失败会穿过 finally，后面的 JNI 初始化不会执行。
            System.load(path);
            success = true;
          }
        }
      }
    } finally {
      System.out.println("Loading libcephfs-jni: " +
          (success ? "Success!" : "Failure!"));
    }

    /*
     * Finish initialization
     */
    // 共享库可用后再缓存挂载指针、状态字段和区间构造器的标识。
    CephMount.native_initialize();
    // 在释放监视器前公布完成状态，后续调用可以直接返回。
    initialized = true;
  }

}
