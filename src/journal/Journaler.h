// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_JOURNAL_JOURNALER_H
#define CEPH_JOURNAL_JOURNALER_H

#include "include/int_types.h"
#include "include/buffer_fwd.h"
#include "include/Context.h"
#include "include/rados/librados.hpp"
#include "journal/Future.h"
#include "journal/JournalMetadataListener.h"
#include "cls/journal/cls_journal_types.h"
#include "common/Timer.h"
#include <list>
#include <map>
#include <string>
#include "include/ceph_assert.h"

class ContextWQ;
class ThreadPool;

namespace journal {

struct CacheManagerHandler;

class JournalTrimmer;
class ReplayEntry;
class ReplayHandler;
class Settings;

// 以一个客户端身份连接日志头、数据对象、追加、回放和回收。
class Journaler {
public:
  // 未借用外部执行资源时，由日志实例自行维护这一组线程资源。
  struct Threads {
    // 启动单工作线程和配套计时器。
    Threads(CephContext *cct);
    // 先停计时器，再排空工作队列并停止线程池。
    ~Threads();

    // 执行日志异步通知的自有线程池。
    ThreadPool *thread_pool = nullptr;
    // 串行承接元数据和回放等后续工作。
    ContextWQ *work_queue = nullptr;

    // 调度延迟提交和实时轮询的计时器。
    SafeTimer *timer;
    // 计时器的调度、撤销和事件执行使用同一把锁。
    ceph::mutex timer_lock = ceph::make_mutex("Journaler::timer_lock");
  };

  // 标识一段日志条目所属的标签。
  typedef cls::journal::Tag Tag;
  // 返回按请求条件列出的标签序列。
  typedef std::list<cls::journal::Tag> Tags;
  // 按客户端身份查找注册信息及提交位置。
  typedef std::set<cls::journal::Client> RegisteredClients;

  // 从日志标识生成头对象名。
  static std::string header_oid(const std::string &journal_id);
  // 数据名前缀含头所在池的编号，以区分同名日志。
  static std::string object_oid_prefix(int pool_id,
				       const std::string &journal_id);

  // 自建执行资源，可传空缓存管理器使用默认读取预算。
  Journaler(librados::IoCtx &header_ioctx, const std::string &journal_id,
	    const std::string &client_id, const Settings &settings,
            CacheManagerHandler *cache_manager_handler);
  // 借用调用方提供的队列、计时器及配套锁，须覆盖异步操作寿命。
  Journaler(ContextWQ *work_queue, SafeTimer *timer, ceph::mutex *timer_lock,
            librados::IoCtx &header_ioctx, const std::string &journal_id,
	    const std::string &client_id, const Settings &settings,
            CacheManagerHandler *cache_manager_handler);
  // 析构前须结束已启动的读写和关闭流程。
  ~Journaler();

  // 异步探测头对象，结果由回调返回。
  void exists(Context *on_finish) const;
  // 创建头对象，阶数限定为十二至二十六，分条宽度必须非零。
  void create(uint8_t order, uint8_t splay_width, int64_t pool_id, Context *ctx);
  // 先停元数据再清数据和头，最终回调反映删头结果。
  void remove(bool force, Context *on_finish);

  // 异步获取元数据并打开数据池，成功后可开始读写。
  void init(Context *on_init);
  // 同步等待关闭完成，调用前先停止追加和回放。
  void shut_down();
  // 异步排空回收器再关闭元数据，外层通知固定返回成功。
  void shut_down(Context *on_finish);

  // 查询元数据的初始化状态，须在交出元数据引用前调用。
  bool is_initialized() const;

  // 异步读取对象阶数、分条宽度和数据池配置。
  void get_immutable_metadata(uint8_t *order, uint8_t *splay_width,
			      int64_t *pool_id, Context *on_finish);
  // 异步获取保留边界、活动组及客户端注册集合。
  void get_mutable_metadata(uint64_t *minimum_set, uint64_t *active_set,
			    RegisteredClients *clients, Context *on_finish);

  // 登记元数据更新通知，监听器由调用者维护。
  void add_listener(JournalMetadataListener *listener);
  // 注销同一监听器，使其不再接收后续更新。
  void remove_listener(JournalMetadataListener *listener);

  // 同步注册当前客户端并返回操作状态。
  int register_client(const bufferlist &data);
  // 异步登记调用者提供的客户端数据。
  void register_client(const bufferlist &data, Context *on_finish);

  // 同步移除当前客户端注册并等待结果。
  int unregister_client();
  // 异步注销本实例的客户端身份。
  void unregister_client(Context *on_finish);

  // 更新当前注册项携带的业务数据。
  void update_client(const bufferlist &data, Context *on_finish);
  // 从日志头异步读取指定客户端记录。
  void get_client(const std::string &client_id, cls::journal::Client *client,
                  Context *on_finish);
  // 查询本地注册表快照，未命中返回对象不存在。
  int get_cached_client(const std::string &client_id,
                        cls::journal::Client *client);

  // 催写客户端提交位置，独立于日志数据追加的刷写。
  void flush_commit_position(Context *on_safe);

  // 分配标签时同时申请新的标签类别。
  void allocate_tag(const bufferlist &data, cls::journal::Tag *tag,
                    Context *on_finish);
  // 在指定类别下分配携带业务数据的标签。
  void allocate_tag(uint64_t tag_class, const bufferlist &data,
                    cls::journal::Tag *tag, Context *on_finish);
  // 按标签序号读取标签内容。
  void get_tag(uint64_t tag_tid, Tag *tag, Context *on_finish);
  // 以零为起始参数列出指定类别的标签。
  void get_tags(uint64_t tag_class, Tags *tags, Context *on_finish);
  // 从调用方给定的标签游标继续查询。
  void get_tags(uint64_t start_after_tag_tid, uint64_t tag_class, Tags *tags,
                Context *on_finish);

  // 启动普通预取回放，用于消费已有记录。
  void start_replay(ReplayHandler* replay_handler);
  // 预取后按秒轮询新增记录，供持续复制使用。
  void start_live_replay(ReplayHandler* replay_handler, double interval);
  // 成功时取出载荷和提交序号，可选返回标签号。
  bool try_pop_front(ReplayEntry *replay_entry, uint64_t *tag_tid = nullptr);
  // 同步等待播放器退出。
  void stop_replay();
  // 异步停止回放，播放器保留到关闭回调结束。
  void stop_replay(Context *on_finish);

  // 返回单条可容纳的载荷字节数，已扣除封装。
  uint64_t get_max_append_size() const;
  // 建立追加器并传入各对象的在途批数参数。
  void start_append(uint64_t max_in_flight_appends);
  // 在启动追加后设置条数、字节数和秒数阈值。
  void set_append_batch_options(int flush_interval, uint64_t flush_bytes,
                                double flush_age);
  // 按标签追加载荷，返回可等待有序完成的凭据。
  Future append(uint64_t tag_tid, const bufferlist &bl);
  // 汇合各分条刷写结果，不代替业务提交确认。
  void flush_append(Context *on_safe);
  // 交出追加器并在刷写与关闭收尾后通知。
  void stop_append(Context *on_safe);

  // 上层完成回放应用后用原条目确认消费位置。
  void committed(const ReplayEntry &replay_entry);
  // 写入方以原追加凭据确认对应业务已提交。
  void committed(const Future &future);

  // 同步从已加载的元数据复制布局参数。
  void get_metadata(uint8_t *order, uint8_t *splay_width, int64_t *pool_id);

private:
  // 把元数据初始化与数据池打开串成一次外层通知。
  struct C_InitJournaler : public Context {
    // 仍需执行数据池初始化的日志实例。
    Journaler *journaler;
    // 接收两阶段中出现的错误或最终成功。
    Context *on_safe;
    // 保存初始化目标和最终通知，等待元数据回调。
    C_InitJournaler(Journaler *_journaler, Context *_on_safe)
      : journaler(_journaler), on_safe(_on_safe) {
    }
    // 只有元数据初始化成功才继续打开数据池。
    void finish(int r) override {
      if (r == 0) {
	// 数据池打开错误替代前一阶段的成功状态。
	r = journaler->init_complete();
      }
      // 两条路径都只完成一次外层通知。
      on_safe->complete(r);
    }
  };

  // 仅自建线程模式非空，析构时由本实例释放。
  Threads *m_threads = nullptr;

  // 头对象操作使用的池句柄，允许只读接口异步投递。
  mutable librados::IoCtx m_header_ioctx;
  // 初始化后用于数据读写与裁剪的池句柄。
  librados::IoCtx m_data_ioctx;
  // 来自日志头所在池的进程上下文。
  CephContext *m_cct;
  // 本实例注册及记录进度所用的客户端身份。
  std::string m_client_id;
  // 可空的外部缓存管理接口，传给播放器使用。
  CacheManagerHandler *m_cache_manager_handler;

  // 定位布局、标签和客户端进度的头对象名。
  std::string m_header_oid;
  // 追加绝对对象号后得到数据对象名。
  std::string m_object_oid_prefix;

  // 标记是否调用过初始化，不能据此判断异步初始化成功。
  bool m_initialized = false;
  // 共享日志状态，关闭时移交给回调链保活。
  ceph::ref_t<class JournalMetadata> m_metadata;
  // 当前回放会话，停止时移出成员。
  std::unique_ptr<class JournalPlayer> m_player;
  // 当前追加会话，停止后不再接受新追加。
  std::unique_ptr<class JournalRecorder> m_recorder;
  // 数据池打开后创建，关闭回调负责释放。
  JournalTrimmer *m_trimmer = nullptr;

  // 两种构造方式共用的命名与元数据装配步骤。
  void set_up(ContextWQ *work_queue, SafeTimer *timer, ceph::mutex *timer_lock,
              librados::IoCtx &header_ioctx, const std::string &journal_id,
              const Settings &settings);

  // 打开布局指定的数据池，成功后建立回收器。
  int init_complete();
  // 普通回放与持续回放共用播放器创建逻辑。
  void create_player(ReplayHandler* replay_handler);

  friend std::ostream &operator<<(std::ostream &os,
				  const Journaler &journaler);
};

std::ostream &operator<<(std::ostream &os,
			 const Journaler &journaler);

} // namespace journal

#endif // CEPH_JOURNAL_JOURNALER_H
