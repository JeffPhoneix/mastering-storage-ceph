#ifndef __LIBRADOSSTRIPER_HPP
#define __LIBRADOSSTRIPER_HPP

#include <string.h>
#include <string>
#include <map>
#include "../rados/buffer.h"
#include "../rados/librados.hpp"

#include "libradosstriper.h"

namespace libradosstriper
{
  // C 与 C++ 句柄共用此实现，保存池上下文和新建对象的默认布局。
  struct RadosStriperImpl;
  // 每批子请求共用一份计数、回调和返回值，由实现内部的互斥锁保护。
  struct MultiAioCompletionImpl;

  // 聚合器在停止添加请求后才触发计数已归零的回调，避免先返回的分片提前结束整批操作。
  /*
   * Completion object for multiple asynchronous IO
   * It allows to internally handle several "requests"
   */
  struct MultiAioCompletion {
    // 直接接收已有实现指针，构造包装对象时不会增加引用计数。
    MultiAioCompletion(MultiAioCompletionImpl *pc_) : pc(pc_) {}
    // 析构时要求实现只剩一个引用，再放掉该引用。
    ~MultiAioCompletion();
    // 在锁内替换完成回调及其参数，回调也在锁内执行，不能重入同一对象的加锁方法。
    int set_complete_callback(void *cb_arg, librados::callback_t cb);
    // 单独保存旧式 safe 回调和参数，条带写由同一子请求回调推进两种计数。
    int set_safe_callback(void *cb_arg, librados::callback_t cb) __attribute__ ((deprecated));
    // 只等待当前登记的 complete 计数归零，新增请求尚未结束时也可能满足条件。
    void wait_for_complete();
    // 等到所有已登记请求都回报 safe，写入是否成功还要看返回值。
    void wait_for_safe() __attribute__ ((deprecated));
    // 还要等完成回调返回并清空指针，才能确认该回调不再使用传入的参数。
    void wait_for_complete_and_cb();
    // 同时等待 safe 计数归零及对应回调指针清空。
    void wait_for_safe_and_cb() __attribute__ ((deprecated));
    // 查询瞬间没有待完成请求就返回真，包括刚创建且尚未登记请求时。
    bool is_complete();
    // 检查 safe 计数，不等待另一路 complete 回调。
    bool is_safe() __attribute__ ((deprecated));
    // 只有 complete 计数为零且完成回调指针为空才返回真。
    bool is_complete_and_cb();
    // 在锁内同时检查 safe 计数与回调指针，任一未清零就返回假。
    bool is_safe_and_cb() __attribute__ ((deprecated));
    // 读取当前汇总值，正的完成值按字节累加，首个非 -EEXIST 的错误会终止累加。
    int get_return_value();
    // 此入口先对实现调用 put 再删除包装对象，若首次 put 已释放实现，析构时再访问它就有风险。
    void release();
    // 指向上述计数和回调的实际持有者，与普通 AioCompletion 的实现类型不同。
    MultiAioCompletionImpl *pc;
  };

  // 以逻辑对象名访问一组带十六进制编号的 RADOS 对象，零号对象还保存布局、长度和锁。
  /* RadosStriper : This class allows to perform read/writes on striped objects
   *
   * Typical use (error checking omitted):
   *
   * RadosStriper rs;
   * RadosStriper.striper_create("my_cluster", rs);
   * bufferlist bl;
   * ... put data in bl ...
   * rs.write(object_name, bl, len, offset);
   * bufferlist bl2;
   * rs.read(object_name, &bl2, len, offset);
   * ...
   */
  class RadosStriper
  {
  public:

    // 默认构造只把实现指针置空，执行 I/O 前须用 striper_create 绑定上下文。
    /*
     * constructor
     */
    RadosStriper();

    // 从已初始化的实例导出 C 句柄并增持一次引用，使用完由 rados_striper_destroy 归还。
    /*
     * builds the C counter part of a RadosStriper
     */
    static void to_rados_striper_t(RadosStriper &striper,
                                   rados_striper_t *s);

    // 复制已绑定的实例会共享实现，因此两者对新对象布局的修改彼此可见。
    /*
     * copy constructor
     */
    RadosStriper(const RadosStriper& rs);

    // 赋值先释放旧引用，再对来源实现取引用，来源须已初始化且应避免自赋值。
    /*
     * operator=
     */
    RadosStriper& operator=(const RadosStriper& rs);

    // 析构只归还本实例的引用，异步回调持有的实现可继续存活。
    /*
     * destructor
     * Internally calling close() if an object is currently opened
     */
    ~RadosStriper();

    // 用传入的 IoCtx 初始化空实例，成功后即可按逻辑对象名发起操作。
    /*
     * create method
     */
    static int striper_create(librados::IoCtx& ioctx,
                              RadosStriper *striper);

    // 新对象按此字节数轮换写入目标，零或非 64 KiB 的整数倍会被拒绝。
    /*
     * set object layout's stripe unit
     * This layout will be used when new objects are created (by writing to them)
     * Already existing objects will be opened with their own layout.
     */
    int set_object_layout_stripe_unit(unsigned int stripe_unit);

    // 指定条带轮转所跨的底层对象数，至少为一，已有对象按持久化布局读写。
    /*
     * set object layout's stripe count
     * This layout will be used when new objects are created (by writing to them)
     * Already existing objects will be opened with their own layout.
     */
    int set_object_layout_stripe_count(unsigned int stripe_count);

    // 按当前条带单元检查单个底层对象的字节容量，不能小于一个单元或留下不足一个单元的余量。
    /*
     * set object layout's object size
     * This layout will be used when new objects are created (by writing to them)
     * Already existing objects will be opened with their own layout.
     */
    int set_object_layout_object_size(unsigned int object_size);

    // 按名读取零号对象上的属性，二进制值写入 bl，成功时返回属性值的字节数。
    /**
     * Get the value of an extended attribute on a striped object
     */
    int getxattr(const std::string& oid, const char *name, ceph::bufferlist& bl);

    // 把 bl 写到零号对象的指定属性，直接按名写入也能覆盖内部布局键。
    /**
     * Set the value of an extended attribute on a striped object
     */
    int setxattr(const std::string& oid, const char *name, ceph::bufferlist& bl);

    // 只在零号对象上删除指定键，删除长度属性会影响后续读写和状态查询。
    /**
     * Delete an extended attribute from a striped object
     */
    int rmxattr(const std::string& oid, const char *name);

    // 将属性一次装入映射，去掉三个布局键、逻辑长度和条带锁后交给调用方。
    /**
     * Start iterating over xattrs on a striped object.
     */
    int getxattrs(const std::string& oid,
                  std::map<std::string, ceph::bufferlist>& attrset); 
    
    // 把从 off 开始的 len 字节映射到各对象，提交成功后等两类聚合回调和解锁完成再取结果。
    /**
     * synchronously write to the striped object at the specified offset.
     * NOTE: this call steals the contents of @param bl.
     */
    int write(const std::string& soid, const ceph::bufferlist& bl, size_t len, uint64_t off);

    // 先截零，若对象不存在则仍从偏移零写入整个 bl，截断和写入之间没有跨步骤的原子保证。
    /**
     * synchronously fill the striped object with the specified data
     * NOTE: this call steals the contents of @param bl.
     */
    int write_full(const std::string& soid, const ceph::bufferlist& bl);

    // 在共享锁下取旧长度作为追加偏移，锁只排斥删除和截断，不能串行化并发追加。
    /**
     * synchronously append data to the striped object
     * NOTE: this call steals the contents of @p bl.
     */
    int append(const std::string& soid, const ceph::bufferlist& bl, size_t len);

    // 先同步打开并尝试扩展长度，再按对象切分 bl，返回零时仍须从 c 取得整笔写的结果。
    // 各子写先登记再交给 IoCtx，聚合 complete 发起解锁，safe 也能完成 c，不能把 c 就绪当作解锁凭据。
    /**
     * asynchronously write to the striped object at the specified offset.
     * NOTE: this call steals the contents of @p bl.
     */
    int aio_write(const std::string& soid, librados::AioCompletion *c, const ceph::bufferlist& bl, size_t len, uint64_t off);

    // 先同步截零，任何截断错误都会直接返回，包括对象不存在，此时不会启动后续写入。
    /**
     * asynchronously fill the striped object with the specified data
     * NOTE: this call steals the contents of @p bl.
     */
    int aio_write_full(const std::string& soid, librados::AioCompletion *c, const ceph::bufferlist& bl);

    // 先按 len 扩展所需长度再提交分片写，若后续写失败，重试前应重新核对逻辑末尾。
    /**
     * asynchronously append data to the striped object
     * NOTE: this call steals the contents of @p bl.
     */
    int aio_append(const std::string& soid, librados::AioCompletion *c, const ceph::bufferlist& bl, size_t len);

    // 先清空并预分配 pbl，再按逻辑末尾裁剪读取范围，范围内的短读分片用零补齐。
    /**
     * synchronously read from the striped object at the specified offset.
     */
    int read(const std::string& soid, ceph::bufferlist* pbl, size_t len, uint64_t off);

    // pbl 会在提交前重置并在回调中按逻辑顺序重组，须保留到 c 完成后再取数据。
    /**
     * asynchronously read from the striped object at the specified offset.
     */
    int aio_read(const std::string& soid, librados::AioCompletion *c, ceph::bufferlist *pbl, size_t len, uint64_t off);

    // 等待零号对象的状态和 striper.size 属性两项结果，分别提供修改时间与逻辑字节数。
    /**
     * synchronously get striped object stats (size/mtime)
     */
    int stat(const std::string& soid, uint64_t *psize, time_t *pmtime);
    // 同样读取逻辑长度，以 timespec 返回含纳秒字段的修改时间。
    int stat2(const std::string& soid, uint64_t *psize, struct timespec *pts);

    // 两笔查询共用 c，零号对象不存在的错误优先于长度属性错误，输出存储需保留到完成。
    /**
     * asynchronously get striped object stats (size/mtime)
     */
    int aio_stat(const std::string& soid, librados::AioCompletion *c,
                 uint64_t *psize, time_t *pmtime);
    // 异步写回 timespec 和逻辑字节数，第二笔查询提交失败时第一笔仍可能在途。
    int aio_stat2(const std::string& soid, librados::AioCompletion *c,
                  uint64_t *psize, struct timespec *pts);

    // 先锁住零号对象再倒序提交其余对象的删除，汇总失败时已删分片不会回滚。
    /**
     * deletes a striped object.
     * There is no atomicity of the deletion and the striped
     * object may be left incomplete if an error is returned (metadata
     * all present, but some stripes missing)
     * However, there is a atomicity of the metadata deletion and
     * the deletion can not happen if any I/O is ongoing (it
     * will return EBUSY). Identically, no I/O will be able to start
     * during deletion (same EBUSY return code)
     */
    int remove(const std::string& soid);
    // 此重载把 flags 带到最后删除零号对象的调用，其余分片走默认标志。
    int remove(const std::string& soid, int flags);

    // 同步取得独占锁后才提交删除，非首分片回报 -ENOENT 按成功计入汇总。
    /**
     * asynchronous remove of striped objects
     * See synchronous version for comments on (lack of) atomicity
     */
    int aio_remove(const std::string& soid, librados::AioCompletion *c);
    // 聚合回调在其他分片删除成功后用 flags 同步删除零号对象，再把结果交给 c。
    int aio_remove(const std::string& soid, librados::AioCompletion *c, int flags);

    // 持独占锁缩短尾部分片或仅修改长度来扩容，处理后按本次锁凭据请求解锁。
    /**
     * Resizes a striped object
     * the truncation can not happen if any I/O is ongoing (it
     * will return EBUSY). Identically, no I/O will be able to start
     * during truncation (same EBUSY return code)
     */
    int trunc(const std::string& oid, uint64_t size);

    // 先刷新 IoCtx，失败即返回，否则等实现引用数降到至多一个，存活的副本也会阻止等待结束。
    /**
     * Wait for all currently pending aio writes to be safe.
     *
     * @returns 0 on success, negative error code on failure
     */
    int aio_flush();

    // 创建仍可登记子请求的空聚合器，条带异步接口的 c 参数仍须使用普通 AioCompletion。
    /**
     * creation of multi aio completion objects
     */
    static MultiAioCompletion *multi_aio_create_completion();
    // 两个回调均可为空，已注册的回调共用 cb_arg，其指向的数据须保留到相应回调返回。
    static MultiAioCompletion *multi_aio_create_completion(void *cb_arg,
                                                           librados::callback_t cb_complete,
                                                           librados::callback_t cb_safe);

  private:
    // 空指针表示尚未绑定，绑定后由实例、副本和在途操作共同持有实现。
    RadosStriperImpl *rados_striper_impl;

  };

}

#endif
