// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "include/compat.h"
#include "common/errno.h"


#include <curl/curl.h>
#include <curl/easy.h>
#include <curl/multi.h>

#include "rgw_asio_thread.h"
#include "rgw_common.h"
#include "rgw_http_client.h"
#include "rgw_http_errors.h"
#include "common/async/completion.h"
#include "common/RefCountedObj.h"

#include "rgw_coroutine.h"

#include <atomic>
#include <string_view>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

using namespace std;

// 未显式指定管理器的出站请求共用这个实例。
RGWHTTPManager *rgw_http_manager;

struct RGWCurlHandle;

// 完成路径通过此入口归还句柄，是否立即销毁由池决定。
static void do_curl_easy_cleanup(RGWCurlHandle *curl_handle);

// 将客户端、管理器和待取消队列分别持有的引用集中到一次传输状态中。
struct rgw_http_req_data : public RefCountedObject {
  // 传输期间独占借出的句柄，发布完成前归还并清空。
  RGWCurlHandle *curl_handle{nullptr};
  // 保存请求头链表的首指针，供传输结束时释放。
  curl_slist *h{nullptr};
  // 连接目标映射也由请求保活，不能在设置选项后立即销毁。
  curl_slist *connect_to_slist{nullptr};
  // 管理器登记时分配的表键，与协程通知编号独立。
  uint64_t id;
  // 保存等待接口返回的结果，初始零值不能单独证明成功。
  int ret{0};
  // 原子标志在结果写入、句柄归还后置位。
  std::atomic<bool> done = { false };
  // 回调用此借用指针访问派生客户端，请求引用计数不延长客户端寿命。
  RGWHTTPClient *client{nullptr};
  // 提交时快照控制通道编号，完成后用于通知协程管理器。
  rgw_io_id control_io_id;
  // 与控制事件一起传回的外部上下文指针。
  void *user_info{nullptr};
  // 取消排队就会清除此标志，实际摘除句柄可发生在下一轮。
  bool registered{false};
  // 登记期间指向所属管理器，完成摘表时清空。
  RGWHTTPManager *mgr{nullptr};
  // 让库把本次传输的错误详情写入随请求存活的缓冲区。
  char error_buf[CURL_ERROR_SIZE];
  // 上传回调暂时无数据时置位，生产者补充数据后可请求恢复。
  bool write_paused{false};
  // 接收回调要求暂停时置位，恢复时还要跳过已交付的字节。
  bool read_paused{false};

  // 保存派生回调报告的负值，完成判定优先使用该值。
  optional<int> user_ret;

  // 串行化等待登记、完成发布及流控标志更新，登记表另有管理器锁。
  ceph::mutex lock = ceph::make_mutex("rgw_http_req_data::lock");
  // 没有协程等待时通过条件变量唤醒阻塞线程。
  ceph::condition_variable cond;

  // 异步等待只传递错误码，HTTP 状态另存于客户端。
  using Signature = void(boost::system::error_code);
  // 包装等待者的执行器和恢复函数。
  using Completion = ceph::async::Completion<Signature>;
  // 每个请求只有一个异步等待槽，完成时移交给执行器。
  std::unique_ptr<Completion> completion;

  // 登记前编号用无符号转换后的负一占位，错误文本初始为空。
  rgw_http_req_data() : id(-1) {
    // FIPS zeroization audit 20191115: this memset is not security related.
    memset(error_buf, 0, sizeof(error_buf));
  }

  // 把协程恢复动作登记到请求上，登记与完成检查共用一把锁。
  template <typename Executor, typename CompletionToken>
  auto async_wait(const Executor& ex, std::unique_lock<ceph::mutex>& lock,
                  CompletionToken&& token) {
    // 通过完成令牌适配调用方提供的挂起方式。
    return boost::asio::async_initiate<CompletionToken, Signature>(
        [this, &lock] (auto handler, auto ex) {
          // 先保存恢复函数，避免释放锁后完成线程找不到等待者。
          completion = Completion::create(ex, std::move(handler));
          // 挂起前释放请求锁，否则完成线程无法取得锁发布结果。
          lock.unlock(); // unlock before suspend
        }, token, ex);
  }

  // 已完成时直接取结果，否则根据调用上下文选择等待方式。
  int wait(const DoutPrefixProvider* dpp, optional_yield y) {
    // 在同一临界区检查完成并安排等待，消除检查与休眠间的通知空隙。
    std::unique_lock l{lock};
    // 先于等待完成的请求无需再登记回调。
    if (done) {
      return ret;
    }
    // 有协程上下文时将恢复动作投递到原执行器。
    if (y) {
      auto& yield = y.get_yield_context();
      boost::system::error_code ec;
      // 错误写入局部错误码，恢复后转换回网关负值约定。
      async_wait(yield.get_executor(), l, yield[ec]);
      return -ec.value();
    }
    maybe_warn_about_blocking(dpp);

    // 条件等待释放锁，唤醒并重新持锁后复查完成标志以过滤虚假唤醒。
    cond.wait(l, [this]{return done==true;});
    return ret;
  }

  // 由传输线程应用两方向合成的暂停状态。
  void set_state(int bitmask);

  // 结束一次传输并通知等待者，管理器随后另行摘表。
  void finish(int r, long http_status = -1) {
    // 与等待者登记互斥，确保结果和资源状态在通知之前确定。
    std::lock_guard l{lock};
    // 负一表示本次没有要覆盖的 HTTP 状态，例如本地取消。
    if (http_status != -1) {
      // 仅在有关联客户端时回写协议状态。
      if (client) {
        client->set_http_status(http_status);
      }
    }
    // 保留独立的内部结果，即使收到成功状态也可能传输失败。
    ret = r;
    // 在等待者恢复之前让句柄脱离本次请求并可供池复用。
    if (curl_handle)
      do_curl_easy_cleanup(curl_handle);

    // 句柄已重置或销毁，可以释放其借用的请求头。
    if (h)
      curl_slist_free_all(h);

    // 清除借用记录，后续摘除路径据此跳过已归还的句柄。
    curl_handle = NULL;
    h = NULL;

    // 仅带连接映射的请求需要释放这条独立链表。
    if (connect_to_slist) {
      curl_slist_free_all(connect_to_slist);
      connect_to_slist = nullptr;
    }

    // 此时轮询者可见结果，管理器仍可能尚未删除登记项。
    done = true;

    // 有异步等待时只走投递分支，不同时通知条件变量。
    if (completion) {
      // 把负返回值转为系统错误码，等待端再取相反数。
      boost::system::error_code ec(-ret, boost::system::system_category());
      // 移交唯一的完成对象，由执行器稍后恢复协程。
      Completion::post(std::move(completion), ec);
    } else {
      // 唤醒阻塞等待者，待本函数释放锁后才能读取结果。
      cond.notify_all();
    }
  }

  // 轮询仅检查原子标志，不等待管理器清表。
  bool is_done() {
    return done;
  }

  // 在完成写入使用的同一把锁下读取当前结果，不阻塞到传输结束。
  int get_retcode() {
    std::lock_guard l{lock};
    return ret;
  }
  
  // 持锁读取管理器指针，返回后不会延长管理器寿命。
  RGWHTTPManager *get_manager() {
    std::lock_guard l{lock};
    return mgr;
  }

  // 仅在句柄已经借出且尚未归还时可解引用。
  CURL *get_easy_handle() const;
};

// 把库句柄与池的空闲回收信息放在一起。
struct RGWCurlHandle {
  // 计数初始为零，当前池按时间而非次数回收。
  int uses;
  // 归还时记录单调时钟时间点，供清理线程计算空闲时长。
  mono_time lastuse;
  // 包装器持有的原生句柄，最终由立即释放路径销毁。
  CURL* h;

  // 新建时接管已初始化的原生句柄。
  explicit RGWCurlHandle(CURL* h) : uses(0), h(h) {};
  // 二次解引用包装器指针时取得库接口需要的地址。
  CURL* operator*() {
    return this->h;
  }
};

// 在管理线程应用状态，恢复接收可能同步重入需要请求锁的数据回调。
void rgw_http_req_data::set_state(int bitmask) {
  /* no need to lock here, moreover curl_easy_pause() might trigger
   * the data receive callback :/
   */
  // 排队到执行之间请求可能已经结束，不能碰已回池的句柄。
  if (done || !curl_handle) {
    // the request finished before the change was applied
    return;
  }
  // 一次提交完整掩码，同时决定两个传输方向是否继续。
  CURLcode rc = curl_easy_pause(**curl_handle, bitmask);
  // 应用失败只记录错误，此处没有重新入队或结束传输。
  if (rc != CURLE_OK) {
    dout(0) << "ERROR: curl_easy_pause() returned rc=" << rc << dendl;
  }
}

// 空闲阈值与常规清理轮次的等待间隔均为五秒。
#define MAXIDLE 5
// 用独立线程回收长时间未复用的出站句柄。
class RGWCurlHandles : public Thread {
public:
  // 借出、归还和扫描空闲列表都在此锁内修改容器。
  ceph::mutex cleaner_lock = ceph::make_mutex("RGWCurlHandles::cleaner_lock");
  // 最新归还项位于首端，末端最早达到回收期限。
  std::vector<RGWCurlHandle*> saved_curl;
  // 停止后清理线程排空池，归还路径看到此标志时直接销毁。
  int cleaner_shutdown;
  // 允许停止请求打断定时等待。
  ceph::condition_variable cleaner_cond;

  // 新池允许接收并复用归还的句柄。
  RGWCurlHandles() :
    cleaner_shutdown{0} {
  }

  // 优先借出最近归还的句柄，池空时尝试新建。
  RGWCurlHandle* get_curl_handle();
  // 彻底销毁原生句柄及包装对象。
  void release_curl_handle_now(RGWCurlHandle* curl);
  // 根据关闭状态决定直接释放还是重置后缓存。
  void release_curl_handle(RGWCurlHandle* curl);
  // 等待清理线程结束后释放列表的冗余容量。
  void flush_curl_handles();
  // 从最早归还的句柄开始检查过期时间。
  void* entry();
  // 只发出关闭请求，等待线程结束由排空方法负责。
  void stop();
};

// 将空闲句柄从池中移除后交由一个请求独占。
RGWCurlHandle* RGWCurlHandles::get_curl_handle() {
  RGWCurlHandle* curl = 0;
  CURL* h;
  {
    // 取首项与删除必须在同一临界区，避免被清理线程同时释放。
    std::lock_guard lock{cleaner_lock};
    // 池空时离开锁再创建句柄。
    if (!saved_curl.empty()) {
      curl = *saved_curl.begin();
      saved_curl.erase(saved_curl.begin());
    }
  }
  // 命中缓存时沿用包装对象，未命中且初始化成功才分配新包装。
  if (curl) {
  } else if ((h = curl_easy_init())) {
    curl = new RGWCurlHandle{h};
  } else {
    // curl = 0;
  }
  // 库初始化失败时这里可能返回空指针。
  return curl;
}

// 仅用于无需再缓存或已经从缓存移除的句柄。
void RGWCurlHandles::release_curl_handle_now(RGWCurlHandle* curl)
{
  // 先释放库资源，再删除保存其地址的包装器。
  curl_easy_cleanup(**curl);
  delete curl;
}

// 归还时去掉上个请求的回调、地址和头部选项。
void RGWCurlHandles::release_curl_handle(RGWCurlHandle* curl)
{
  // 归还路径在取得列表锁前检查停机标志，看到已关闭时直接销毁。
  if (cleaner_shutdown) {
    release_curl_handle_now(curl);
  } else {
    // 句柄尚未公开给其他请求，可在取得容器锁之前重置。
    curl_easy_reset(**curl);
    // 在同一锁内更新时间并插到首端，保持列表的时间顺序。
    std::lock_guard lock{cleaner_lock};
    curl->lastuse = mono_clock::now();
    saved_curl.insert(saved_curl.begin(), 1, curl);
  }
}

// 正常轮次只回收超时项，停机轮次排空所有空闲项。
void* RGWCurlHandles::entry()
{
  RGWCurlHandle* curl;
  // 持锁扫描，定时等待期间释放锁供请求线程借还句柄。
  std::unique_lock lock{cleaner_lock};

  // 每次唤醒都重新判断是否需要继续清理。
  for (;;) {
    if (cleaner_shutdown) {
      // 关闭且池空才退出，池中有剩余项时跳过等待。
      if (saved_curl.empty())
        break;
    } else {
      // 正常等待到期或被停止通知唤醒后重新取得锁。
      cleaner_cond.wait_for(lock, std::chrono::seconds(MAXIDLE));
    }
    // 本轮共用同一单调时钟采样。
    mono_time now = mono_clock::now();
    // 每轮从列表末端选取最久未使用的句柄。
    while (!saved_curl.empty()) {
      auto cend = saved_curl.end();
      --cend;
      curl = *cend;
      // 正常运行时最老项尚未过期，就无需再检查更新的项。
      if (!cleaner_shutdown && now - curl->lastuse < std::chrono::seconds(MAXIDLE))
        break;
      // 先从可借用集合摘除，再销毁底层资源。
      saved_curl.erase(cend);
      release_curl_handle_now(curl);
    }
  }
  return nullptr;
}

// 在清理线程使用的锁内发布停止标志并唤醒等待。
void RGWCurlHandles::stop()
{
  std::lock_guard lock{cleaner_lock};
  cleaner_shutdown = 1;
  cleaner_cond.notify_all();
}

// 请求停机后等待清理线程完成最后一轮回收。
void RGWCurlHandles::flush_curl_handles()
{
  stop();
  // 等待时不持容器锁，让清理线程能重新取锁退出。
  join();
  // 线程退出后仍有缓存项只会报告异常。
  if (!saved_curl.empty()) {
    dout(0) << "ERROR: " << __func__ << " failed final cleanup" << dendl;
  }
  saved_curl.shrink_to_fit();
}

// 从请求持有的包装器取得库句柄，调用处需确保它仍在使用中。
CURL *rgw_http_req_data::get_easy_handle() const
{
  return **curl_handle;
}

// 全局池独立于各个多路传输管理器。
static RGWCurlHandles *handles;

// 请求初始化时从已经启动的池借出句柄。
static RGWCurlHandle *do_curl_easy_init()
{
  return handles->get_curl_handle();
}

// 请求结束只归还句柄，空闲时间由池统一计算。
static void do_curl_easy_cleanup(RGWCurlHandle *curl_handle)
{
  handles->release_curl_handle(curl_handle);
}

// XXX make this part of the token cache?  (but that's swift-only;
//	and this especially needs to integrates with s3...)

// 创建共享池并启动定时回收线程。
void rgw_setup_saved_curl_handles()
{
  handles = new RGWCurlHandles();
  handles->create("rgw_curl");
}

// 所有使用者停止后先排空缓存，再释放池对象。
void rgw_release_all_curl_handles()
{
  handles->flush_curl_handles();
  delete handles;
}

// 尝试为提供者分配编号，通道参数不参与此次分配。
void RGWIOProvider::assign_io(RGWIOIDProvider& io_id_provider, int io_type)
{
  // 仅零值会取新号，头文件中默认的负一不会命中此条件。
  if (id == 0) {
    id = io_id_provider.get_next();
  }
}

// 构造客户端只保存配置和端点，实际传输等到提交时建立。
RGWHTTPClient::RGWHTTPClient(CephContext *cct,
                             const string& _method,
                             const RGWEndpoint& _endpoint)
    : NoDoutPrefix(cct, dout_subsys),
      // 长度尚未指定，协议状态和请求指针也尚未就绪。
      has_send_len(false),
      http_status(HTTP_STATUS_NOSTATUS),
      req_data(nullptr),
      // 初始校验选项取网关配置，之后可按请求覆盖。
      verify_ssl(cct->_conf->rgw_verify_ssl),
      cct(cct),
      method(_method),
      endpoint(_endpoint) {
  // 在端点复制完毕后提取构造派生请求所需的地址信息。
  init();
}

std::ostream& RGWHTTPClient::gen_prefix(std::ostream& out) const
{
  out << "http_client[" << method << "/" << endpoint.get_url() << "]";
  return out;
}

// 读取可选的可信证书文件位置并拆分初始请求地址。
void RGWHTTPClient::init()
{
  // 环境未给出证书路径时保留空值，让库使用默认信任来源。
  char* ca_bundle = std::getenv("CURL_CA_BUNDLE");
  if (ca_bundle) {
    size_t ca_bundle_len = strlen(ca_bundle);
    size_t max_len = PATH_MAX + NAME_MAX;
    // 超过两项长度上限之和时忽略该路径，继续解析端点。
    if (ca_bundle_len > max_len) {
      ldout(cct, 0) << "ERROR: " << __func__ << "(): CURL_CA_BUNDLE length exceeds the allowed maximum (" << max_len << " chars)" << dendl;
    } else {
      // 复制环境中的路径，提交前还可由调用方覆盖。
      set_ca_path(ca_bundle);
    }
  }

  // 使用端点序列化后的地址，后续拆分只修改客户端缓存字段。
  const string url = endpoint.get_url();

  auto pos = url.find("://");
  // 缺少协议分隔符时将整段地址作为主机并提前结束。
  if (pos == string::npos) {
    host = url;
    return;
  }

  // 保留协议名并跳过分隔符，再找主机后的首个斜杠。
  protocol = url.substr(0, pos);

  pos += 3;

  auto host_end_pos = url.find("/", pos);
  // 无路径时剩余部分全部归入主机。
  if (host_end_pos == string::npos) {
    host = url.substr(pos);
    return;
  }

  // 分别保存主机和去掉首个斜杠的资源前缀。
  host = url.substr(pos, host_end_pos - pos);
  resource_prefix = url.substr(host_end_pos + 1);
  // 只有非空前缀才需保证末尾有拼接资源用的斜杠。
  if (resource_prefix.size() > 0 && resource_prefix[resource_prefix.size() - 1] != '/') {
    resource_prefix.append("/");
  }
}

/*
 * the following set of callbacks will be called either on RGWHTTPManager::process(),
 * or via the RGWHTTPManager async processing.
 */
// 将库传入的响应头缓冲区转交给当前客户端。
size_t RGWHTTPClient::receive_http_header(void * const ptr,
                                          const size_t size,
                                          const size_t nmemb,
                                          void * const _info)
{
  // 从初始化时绑定的回调参数恢复请求，并把元素数换算为字节数。
  rgw_http_req_data *req_data = static_cast<rgw_http_req_data *>(_info);
  size_t len = size * nmemb;

  // 头回调期间持请求锁，但撤销登记写标志用的是管理器表锁。
  std::lock_guard l{req_data->lock};
  
  // 已撤销登记时丢弃头行，仍向库报告整行已消费。
  if (!req_data->registered) {
    return len;
  }

  // 在锁内调用派生类的头解析逻辑。
  int ret = req_data->client->receive_header(ptr, size * nmemb);
  // 解析失败时保留原始负值，供完成消息优先采用。
  if (ret < 0) {
    dout(5) << "WARNING: client->receive_header() returned ret=" << ret << dendl;
    req_data->user_ret = ret;
    return CURLE_WRITE_ERROR;
  }

  // 非负结果统一向库确认整行字节数。
  return len;
}

// 交付响应正文，同时处理暂停恢复时重复送来的数据。
size_t RGWHTTPClient::receive_http_data(void * const ptr,
                                        const size_t size,
                                        const size_t nmemb,
                                        void * const _info)
{
  rgw_http_req_data *req_data = static_cast<rgw_http_req_data *>(_info);
  size_t len = size * nmemb;

  bool pause = false;

  RGWHTTPClient *client;

  {
    // 只在检查登记状态和取得客户端指针时持锁，实际消费在锁外进行。
    std::lock_guard l{req_data->lock};
    // 撤销后忽略新到数据，按完整长度确认这一块。
    if (!req_data->registered) {
      return len;
    }

    // 锁外回调使用借用指针，这里没有额外取得客户端所有权。
    client = req_data->client;
  }

  // 跳过量保存在客户端，允许重放跨越多次回调。
  size_t& skip_bytes = client->receive_pause_skip;

  // 整块都已交付过时只扣减待跳过字节，不重复调用消费者。
  if (skip_bytes >= len) {
    skip_bytes -= len;
    return len;
  }

  // 从尚未交付的位置开始回调，并允许消费者请求暂停。
  int ret = client->receive_data((char *)ptr + skip_bytes, len - skip_bytes, &pause);
  // 消费失败优先于暂停，负值留给最终状态转换。
  if (ret < 0) {
    dout(5) << "WARNING: client->receive_data() returned ret=" << ret << dendl;
    req_data->user_ret = ret;
    return CURLE_WRITE_ERROR;
  }

  // 消费者已经看到本块，恢复时库可能把整块再次交给回调。
  if (pause) {
    dout(20) << "RGWHTTPClient::receive_http_data(): pause" << dendl;
    // 记录原始块长，包含本次已跳过的前缀。
    skip_bytes = len;
    // 在请求锁内更新接收标志，与其他线程的恢复请求协调。
    std::lock_guard l{req_data->lock};
    req_data->read_paused = true;
    // 告知库暂停接收，等待后续流控变更。
    return CURL_WRITEFUNC_PAUSE;
  }

  // 正常接收已越过重复前缀，下一块从头消费。
  skip_bytes = 0;

  return len;
}

// 上传回调把库提供的缓冲区交给客户端填充。
size_t RGWHTTPClient::send_http_data(void * const ptr,
                                     const size_t size,
                                     const size_t nmemb,
                                     void * const _info)
{
  rgw_http_req_data *req_data = static_cast<rgw_http_req_data *>(_info);

  RGWHTTPClient *client;

  {
    // 持锁检查是否还需供数，随后释放锁再调用派生发送逻辑。
    std::lock_guard l{req_data->lock};
  
    // 已撤销时返回零，停止继续从客户端取数据。
    if (!req_data->registered) {
      return 0;
    }

    client = req_data->client;
  }

  bool pause = false;

  // 按缓冲区可容纳的字节数取数，返回值表示实际填入量。
  int ret = client->send_data(ptr, size * nmemb, &pause);
  // 保存供数错误，避免最终只剩库的传输状态。
  if (ret < 0) {
    dout(5) << "WARNING: client->send_data() returned ret=" << ret << dendl;
    req_data->user_ret = ret;
    return CURLE_READ_ERROR;
  }

  // 只有零字节且显式请求暂停才表示暂时缺数据。
  if (ret == 0 &&
      pause) {
    // 在请求锁内记录上传暂停，供追加数据的线程判断是否需要恢复。
    std::lock_guard l{req_data->lock};
    req_data->write_paused = true;
    return CURL_READFUNC_PAUSE;
  }

  // 有数据时返回实际长度，未暂停的零值表示上传结束。
  return ret;
}

// 暴露当前请求锁，供流式派生类在更新缓冲区时同步流控。
ceph::mutex& RGWHTTPClient::get_req_lock()
{
  return req_data->lock;
}

// 将上传方向的状态变化提交给所属管理器。
void RGWHTTPClient::_set_write_paused(bool pause)
{
  // 调用者须持锁，使管理器指针检查和暂停标志比较处于同一临界区。
  ceph_assert(ceph_mutex_is_locked(req_data->lock));
  
  RGWHTTPManager *mgr = req_data->mgr;
  // 已经摘表的请求没有可接收流控操作的管理器。
  if (!mgr) {
    // request already finished; nothing to pause/resume
    return;
  }
  // 目标与已记录状态相同时不重复唤醒工作线程。
  if (pause == req_data->write_paused) {
    return;
  }
  // 暂停和恢复分别入队，真正操作句柄由管理线程执行。
  if (pause) {
    mgr->set_request_state(this, SET_WRITE_PAUSED);
  } else {
    mgr->set_request_state(this, SET_WRITE_RESUME);
  }
}

// 将响应接收方向的状态变化交给传输线程。
void RGWHTTPClient::_set_read_paused(bool pause)
{
  // 复用请求锁串行检查完成路径清除的管理器指针。
  ceph_assert(ceph_mutex_is_locked(req_data->lock));
  
  RGWHTTPManager *mgr = req_data->mgr;
  // 已经完成清理时丢弃迟到的接收控制。
  if (!mgr) {
    // request already finished; nothing to pause/resume
    return;
  }
  // 相同接收状态无需再生成掩码。
  if (pause == req_data->read_paused) {
    return;
  }
  // 按目标状态排队，恢复时可能触发数据重放。
  if (pause) {
    mgr->set_request_state(this, SET_READ_PAUSED);
  } else {
    mgr->set_request_state(this, SET_READ_RESUME);
  }
}

// 将网关内部的头字段转换为库在传输期间借用的链表。
static curl_slist *headers_to_slist(param_vec_t& headers)
{
  curl_slist *h = NULL;

  param_vec_t::iterator iter;
  // 逐项复制名称后规范化，保留输入向量中的原始名称和顺序。
  for (iter = headers.begin(); iter != headers.end(); ++iter) {
    pair<string, string>& p = *iter;
    string val = p.first;

    // 去掉环境变量形式的头名前缀，值本身不参与改写。
    if (strncmp(val.c_str(), "HTTP_", 5) == 0) {
      val = val.substr(5);
    }

    /* we need to convert all underscores into dashes as some web servers forbid them
     * in the http header field names
     */
    // 只逐字符替换头名中的下划线，保证分段使用连字符。
    for (size_t i = 0; i < val.size(); i++) {
      if (val[i] == '_') {
        val[i] = '-';
      }
    }
    
    // 按连字符分段整理头名的大小写。
    val = camelcase_dash_http_attr(val);

    // curl won't send headers with empty values unless it ends with a ; instead
    // 空值用分号明确要求发送空字段，避免被库解释为移除请求头。
    if (p.second.empty()) {
      val.append(1, ';');
    } else {
      // 普通值用冒号和空格与规范化后的名称连接。
      val.append(": ");
      val.append(p.second);
    }
    // 将拼好的整行复制到链表供后续设置选项。
    h = curl_slist_append(h, val.c_str());
  }

  return h;
}

// 这两种方法默认从上传回调读取正文，其他方法依赖显式提示。
static bool is_upload_request(const string& method)
{
  return method == "POST" || method == "PUT";
}

/*
 * process a single simple one off request
 */
// 通过默认管理器发起请求并按传入上下文等待结果。
int RGWHTTPClient::process(const DoutPrefixProvider* dpp, optional_yield y)
{
  return RGWHTTP::process(dpp, this, y);
}

string RGWHTTPClient::to_str()
{
  string method_str = (method.empty() ? "<no-method>" : method);
  string url_str = (endpoint.get_url().empty() ? "<no-url>" : endpoint.get_url());
  return method_str + " " + url_str;
}

// 查询内部返回码时不等待完成。
int RGWHTTPClient::get_req_retcode()
{
  // 尚未提交时没有可读的请求状态。
  if (!req_data) {
    return -EINVAL;
  }

  // 在请求锁内取当前值，判断是否最终结果还需检查完成标志。
  return req_data->get_retcode();
}

/*
 * init request, will be used later with RGWHTTPManager
 */
// 为一次提交配置独占句柄和随传输存活的回调数据。
int RGWHTTPClient::init_request(rgw_http_req_data *_req_data)
{
  // 一个客户端只绑定一次请求状态，完成后也不会清除此成员。
  ceph_assert(!req_data);
  // 为客户端另取引用，管理器摘表后等待者仍可通过客户端读结果。
  _req_data->get();
  req_data = _req_data;

  // 借出已重置或新建的句柄。
  req_data->curl_handle = do_curl_easy_init();

  // 此处直接解引用包装器，依赖上一步成功取得句柄。
  CURL *easy_handle = req_data->get_easy_handle();

  dout(20) << "sending request to " << endpoint << dendl;

  // 将请求头复制成独立链表并保存首指针供完成时释放。
  curl_slist *h = headers_to_slist(headers);

  req_data->h = h;

  // 指定实际方法和地址，是否上传正文仍由后续选项决定。
  curl_easy_setopt(easy_handle, CURLOPT_CUSTOMREQUEST, method.c_str());
  curl_easy_setopt(easy_handle, CURLOPT_URL, endpoint.get_url().c_str());

  // apply CONNECT_TO mapping if provided for this request
  // 有路由覆盖时单独设置连接目标，不替换请求地址。
  if (! endpoint.get_connect_to().empty()) {
    // 若已有旧映射，先释放再从空列表建立本次规则。
    if (req_data->connect_to_slist) {
      curl_slist_free_all(req_data->connect_to_slist);
      req_data->connect_to_slist = nullptr;
    }

    // 规则列表由请求持有到传输完成。
    req_data->connect_to_slist = curl_slist_append(req_data->connect_to_slist, endpoint.get_connect_to().c_str());
    // 分配失败仅记录错误，继续配置请求且不安装连接覆盖。
    if (! req_data->connect_to_slist) {
      dout(0) << "ERROR: RGWHTTPClient::init_request failed to allocate connect_to_slist: " << endpoint << dendl;
    } else {
      dout(20) << "applying CURLOPT_CONNECT_TO " << endpoint << dendl;
      // 向库提供连接映射，原 URL 的主机仍用于请求。
      curl_easy_setopt(easy_handle, CURLOPT_CONNECT_TO, req_data->connect_to_slist);
    }
  }

  // 关闭进度回调，并避免多线程环境中由库使用信号。
  curl_easy_setopt(easy_handle, CURLOPT_NOPROGRESS, 1L);
  curl_easy_setopt(easy_handle, CURLOPT_NOSIGNAL, 1L);
  // 头行与正文分别注册回调，都通过同一请求状态定位客户端。
  curl_easy_setopt(easy_handle, CURLOPT_HEADERFUNCTION, receive_http_header);
  curl_easy_setopt(easy_handle, CURLOPT_WRITEHEADER, (void *)req_data);
  // 库向写回调交付的是从远端收到的正文。
  curl_easy_setopt(easy_handle, CURLOPT_WRITEFUNCTION, receive_http_data);
  curl_easy_setopt(easy_handle, CURLOPT_WRITEDATA, (void *)req_data);
  // 每个请求使用自己的错误文本缓冲区。
  curl_easy_setopt(easy_handle, CURLOPT_ERRORBUFFER, (void *)req_data->error_buf);
  // 低速判断同时使用持续秒数和每秒字节数阈值。
  curl_easy_setopt(easy_handle, CURLOPT_LOW_SPEED_TIME, cct->_conf->rgw_curl_low_speed_time);
  curl_easy_setopt(easy_handle, CURLOPT_LOW_SPEED_LIMIT, cct->_conf->rgw_curl_low_speed_limit);
  // 按配置控制底层 TCP 连接保活。
  curl_easy_setopt(easy_handle, CURLOPT_TCP_KEEPALIVE, cct->_conf->rgw_curl_tcp_keepalive);
  // 库从读回调取得要发往远端的请求体。
  curl_easy_setopt(easy_handle, CURLOPT_READFUNCTION, send_http_data);
  curl_easy_setopt(easy_handle, CURLOPT_READDATA, (void *)req_data);
  // 接收缓冲区大小按字节传入。
  curl_easy_setopt(easy_handle, CURLOPT_BUFFERSIZE, cct->_conf->rgw_curl_buffersize);
  // 保留原路径中的点段，避免库规范化后改变对象键。
  curl_easy_setopt(easy_handle, CURLOPT_PATH_AS_IS, 1L);

  // 显式供数提示或默认上传方法任一成立就开启回调上传。
  if (send_data_hint || is_upload_request(method)) {
    curl_easy_setopt(easy_handle, CURLOPT_UPLOAD, 1L);
  }
  // 仅显式指定过长度才设置大小，零字节也是有效值。
  if (has_send_len) {
    // TODO: prevent overflow by using curl_off_t
    // and: CURLOPT_INFILESIZE_LARGE, CURLOPT_POSTFIELDSIZE_LARGE
    const long size = send_len;
    // 将已知请求体字节数提供给上传接口。
    curl_easy_setopt(easy_handle, CURLOPT_INFILESIZE, size);
    // 已知长度的 POST 还需设置提交大小并抑制默认预期头。
    if (method == "POST") {
      curl_easy_setopt(easy_handle, CURLOPT_POSTFIELDSIZE, size); 
      // TODO: set to size smaller than 1MB should prevent the "Expect" field
      // from being sent. So explicit removal is not needed
      // 此处只更新局部表头，先前链表为空时请求中保存的指针仍为空。
      h = curl_slist_append(h, "Expect:");
    }
  }

  // 请求元数据时禁止库等待响应正文。
  if (method == "HEAD") {
    curl_easy_setopt(easy_handle, CURLOPT_NOBODY, 1L);
  }

  // 仅在生成了头链表时把它交给句柄。
  if (h) {
    curl_easy_setopt(easy_handle, CURLOPT_HTTPHEADER, (void *)h);
  }
  // 关闭校验会同时跳过证书链和主机名检查。
  if (!verify_ssl) {
    curl_easy_setopt(easy_handle, CURLOPT_SSL_VERIFYPEER, 0L);
    curl_easy_setopt(easy_handle, CURLOPT_SSL_VERIFYHOST, 0L);
    dout(20) << "ssl verification is set to off" << dendl;
  } else {
    // 开启校验时才使用调用方提供的可信证书文件。
    if (!ca_path.empty()) {
      curl_easy_setopt(easy_handle, CURLOPT_CAINFO, ca_path.c_str());
      dout(20) << "using custom ca cert "<< ca_path.c_str() << " for ssl" << dendl;
    }
    // 客户端证书与私钥同时存在才配置双向认证材料。
    if (!client_cert.empty()) {
      // 缺少私钥时仅记录提示，仍继续初始化。
      if (!client_key.empty()) {
	curl_easy_setopt(easy_handle, CURLOPT_SSLCERT, client_cert.c_str());
	curl_easy_setopt(easy_handle, CURLOPT_SSLKEY, client_key.c_str());
	dout(20) << "using custom client cert " << client_cert.c_str()
	  << " and private key " << client_key.c_str() << dendl;
      } else {
	dout(5) << "private key is missing for client certificate" << dendl;
      }
    }
  }
  // 完成消息通过句柄私有指针反查请求状态。
  curl_easy_setopt(easy_handle, CURLOPT_PRIVATE, (void *)req_data);
  // 总期限和连接阶段期限分别按秒传入。
  curl_easy_setopt(easy_handle, CURLOPT_TIMEOUT, req_timeout);
  curl_easy_setopt(easy_handle, CURLOPT_CONNECTTIMEOUT, req_connect_timeout);

  // 返回零代表配置流程结束，此处未逐项检查设置选项的结果。
  return 0;
}

// 从绑定状态读取完成标志，调用前必须已有提交。
bool RGWHTTPClient::is_done()
{
  return req_data->is_done();
}

/*
 * wait for async request to complete
 */
// 将等待交给请求本身，沿用调用方的协程上下文。
int RGWHTTPClient::wait(const DoutPrefixProvider* dpp, optional_yield y)
{
  return req_data->wait(dpp, y);
}

// 发起撤销，线程模式下无需等到句柄实际摘除。
void RGWHTTPClient::cancel()
{
  // 从未提交的客户端没有待清理的登记项。
  if (req_data) {
    // 这里直接读取管理器指针，没有调用请求状态的加锁查询接口。
    RGWHTTPManager *http_manager = req_data->mgr;
    // 管理器指针已清空时跳过撤销。
    if (http_manager) {
      // 仅请求移除，不把管道通知失败回传给调用者。
      http_manager->remove_request(this);
    }
  }
}

// 析构时先撤销登记，再交还客户端持有的请求引用。
RGWHTTPClient::~RGWHTTPClient()
{
  cancel();
  // 取消队列如已取得额外引用，可继续持有请求状态。
  if (req_data) {
    req_data->put();
  }
}


// 从单行响应头提取调用者要求保留的字段。
int RGWHTTPHeadersCollector::receive_header(void * const ptr, const size_t len)
{
  // 借用本次回调的字节区间，不依赖字符串结束符。
  const std::string_view header_line(static_cast<const char *>(ptr), len);

  /* We're tokening the line that way due to backward compatibility. */
  // 兼容空格、制表符或冒号中最先出现的分隔符。
  const size_t sep_loc = header_line.find_first_of(" \t:");

  // 无分隔符时忽略整行，仍视为回调成功。
  if (std::string_view::npos == sep_loc) {
    /* Wrongly formatted header? Just skip it. */
    return 0;
  }

  header_name_t name(header_line.substr(0, sep_loc));
  // 按忽略大小写的集合筛选，空集合会跳过所有字段。
  if (0 == relevant_headers.count(name)) {
    /* Not interested in this particular header. */
    return 0;
  }

  // 值从首个分隔符之后开始，随后单独确定内容边界。
  const auto value_part = header_line.substr(sep_loc + 1);

  /* Skip spaces and tabs after the separator. */
  // 实际只跳过普通空格，遇到回车或换行即结束取值。
  const size_t val_loc_s = value_part.find_first_not_of(' ');
  const size_t val_loc_e = value_part.find_first_of("\r\n");

  // 找不到起点或行尾时也保留字段名，以空字符串标记。
  if (std::string_view::npos == val_loc_s ||
      std::string_view::npos == val_loc_e) {
    /* Empty value case. */
    found_headers.emplace(name, header_value_t());
  } else {
    // 复制值到映射，重复头名不会覆盖先前插入的值。
    found_headers.emplace(name, header_value_t(
        value_part.substr(val_loc_s, val_loc_e - val_loc_s)));
  }

  return 0;
}

// 从上次发送位置继续填充上传缓冲区。
int RGWHTTPTransceiver::send_data(void* ptr, size_t len, bool* pause)
{
  int length_to_copy = 0;
  // 还有未发送字节才复制，耗尽时返回初始零值。
  if (post_data_index < post_data.length()) {
    // 复制量同时受剩余正文长度和本次缓冲区容量约束。
    length_to_copy = min(post_data.length() - post_data_index, len);
    memcpy(ptr, post_data.data() + post_data_index, length_to_copy);
    // 仅按实际复制量推进偏移，下次回调从新位置开始。
    post_data_index += length_to_copy;
  }
  return length_to_copy;
}


// 一次读取可合并多个唤醒通知，实际工作内容留在管理器队列中。
static int clear_signal(int fd)
{
  // since we're in non-blocking mode, we can try to read a lot more than
  // one signal from signal_thread() to avoid later wakeups
  std::array<char, 256> buf{};
  // 非阻塞读端一次最多取走缓冲区容量对应的信号字节。
  int ret = ::read(fd, (void *)buf.data(), buf.size());
  if (ret < 0) {
    ret = -errno;
    // 已无可读数据也视为清理成功，其余错误保留负错误号。
    return ret == -EAGAIN ? 0 : ret; // clear EAGAIN
  }
  return 0;
}

// 同时等待网络事件、内部唤醒或本轮超时。
static int do_curl_wait(CephContext *cct, CURLM *handle, int signal_fd)
{
  int num_fds;
  struct curl_waitfd wait_fd;

  // 将管道读端作为额外的可读事件源交给多路等待。
  wait_fd.fd = signal_fd;
  wait_fd.events = CURL_WAIT_POLLIN;
  wait_fd.revents = 0;

  // 配置按毫秒限制本轮等待，超时返回后仍可继续推进传输。
  int ret = curl_multi_wait(handle, &wait_fd, 1, cct->_conf->rgw_curl_wait_timeout_ms, &num_fds);
  // 多路等待本身失败时向工作循环返回输入输出错误。
  if (ret) {
    ldout(cct, 0) << "ERROR: curl_multi_wait() returned " << ret << dendl;
    return -EIO;
  }

  // 仅管道报告事件时读取通知，纯网络就绪无需读管道。
  if (wait_fd.revents > 0) {
    ret = clear_signal(signal_fd);
    // 清理通知失败会传回工作循环并导致提前退出。
    if (ret < 0) {
      ldout(cct, 0) << "ERROR: " << __func__ << "(): read() returned " << ret << dendl;
      return ret;
    }
  }
  return 0;
}

// 线程对象只负责把控制权交给所属管理器。
void *RGWHTTPManager::ReqsThread::entry()
{
  manager->reqs_thread_entry();
  return NULL;
}

/*
 * RGWHTTPManager has two modes of operation: threaded and non-threaded.
 */
// 构造阶段创建多路句柄，启动线程时才建立唤醒通道。
RGWHTTPManager::RGWHTTPManager(CephContext *_cct, RGWCompletionManager *_cm) : cct(_cct),
                                                    completion_mgr(_cm)
{
  multi_handle = (void *)curl_multi_init();
  // 用负值表示管道两端尚未打开。
  thread_pipe[0] = -1;
  thread_pipe[1] = -1;
}

// 等待管理线程停止使用多路句柄后再释放它。
RGWHTTPManager::~RGWHTTPManager() {
  stop();
  // 仅在创建过多路句柄时执行库清理。
  if (multi_handle)
    curl_multi_cleanup((CURLM *)multi_handle);
}

// 在管理器内为请求分配单调递增的登记编号。
void RGWHTTPManager::register_request(rgw_http_req_data *req_data)
{
  // 独占表锁使编号分配、登记标记和插入对扫描线程一起可见。
  std::unique_lock rl{reqs_lock};
  req_data->id = num_reqs;
  // 允许回调交付数据，真正开始传输还需挂接句柄。
  req_data->registered = true;
  reqs[num_reqs] = req_data;
  // 计数指向下一个可分配编号，完成后不回退。
  num_reqs++;
  ldout(cct, 20) << __func__ << " mgr=" << this << " req_data->id=" << req_data->id << ", curl_handle=" << req_data->curl_handle << dendl;
}

// 线程模式下将首次取消请求移交给管理线程。
bool RGWHTTPManager::unregister_request(rgw_http_req_data *req_data)
{
  // 独占表锁串行化重复撤销和工作线程对取消列表的消费。
  std::unique_lock rl{reqs_lock};
  // 已排队的取消无需再增加引用或唤醒线程。
  if (!req_data->registered) {
    return false;
  }
  // 为取消列表单独持有引用，正常完成可能先释放登记表的引用。
  req_data->get();
  // 先标记撤销，再入队等待实际摘除。
  req_data->registered = false;
  unregistered_reqs.push_back(req_data);
  ldout(cct, 20) << __func__ << " mgr=" << this << " req_data->id=" << req_data->id << ", curl_handle=" << req_data->curl_handle << dendl;
  return true;
}

// 供尚未持有登记表锁的正常完成路径调用。
void RGWHTTPManager::complete_request(rgw_http_req_data *req_data)
{
  // 独占表锁防止摘表与待办扫描交错。
  std::unique_lock rl{reqs_lock};
  _complete_request(req_data);
}

// 在调用方持有表锁时解除管理关系并转交通知。
void RGWHTTPManager::_complete_request(rgw_http_req_data *req_data)
{
  map<uint64_t, rgw_http_req_data *>::iterator iter = reqs.find(req_data->id);
  // 找到登记项才删除，停机时整张表可能已经被移走。
  if (iter != reqs.end()) {
    reqs.erase(iter);
  }
  {
    // 在表锁内再取请求锁，清空流控路径查询的管理器指针。
    std::lock_guard l{req_data->lock};
    req_data->mgr = nullptr;
  }
// 启用对应后端且配置完成管理器时，还要按控制通道和外部上下文通知协程。
#ifdef WITH_RADOSGW_RADOS
  if (completion_mgr) {
    completion_mgr->complete(NULL, req_data->control_io_id, req_data->user_info);
  }
#endif

  // 通知所需字段使用完毕后交还管理器引用。
  req_data->put();
}

// 正常完成先通知请求等待者，再另取表锁摘除登记。
void RGWHTTPManager::finish_request(rgw_http_req_data *req_data, int ret, long http_status)
{
  // 发布内部结果和协议状态后，等待者可能已开始恢复。
  req_data->finish(ret, http_status);
  // 清除管理器关联并发送独立的控制通道通知。
  complete_request(req_data);
}

// 持有登记表写锁的取消或挂接失败路径不再重复取锁。
void RGWHTTPManager::_finish_request(rgw_http_req_data *req_data, int ret)
{
  // 省略协议状态参数，本地失败仅发布内部错误。
  req_data->finish(ret);
  _complete_request(req_data);
}

// 通过编号重新定位请求，防止变更队列持有过期地址。
void RGWHTTPManager::_set_req_state(set_state& ss)
{
  /*
   * requests are erased from reqs under reqs_lock when they finish,
   * so a missing id means there is nothing to pause or resume
   */
  auto iter = reqs.find(ss.id);
  // 请求可能先于本批变更完成，此时忽略迟到的状态。
  if (iter == reqs.end()) {
    return;
  }
  // 仍在表中才将完整的双向掩码交给句柄。
  iter->second->set_state(ss.bitmask);
}
/*
 * hook request to the curl multi handle
 */
// 让多路传输循环接管这次请求的独立句柄。
int RGWHTTPManager::link_request(rgw_http_req_data *req_data)
{
  ldout(cct, 20) << __func__ << " req_data=" << req_data << " req_data->id=" << req_data->id << ", curl_handle=" << req_data->curl_handle << dendl;
  // 挂接成功后仍需工作循环推进网络读写。
  CURLMcode mstatus = curl_multi_add_handle((CURLM *)multi_handle, req_data->get_easy_handle());
  // 将库的挂接错误统一转换为网关输入输出错误。
  if (mstatus) {
    dout(0) << "ERROR: failed on curl_multi_add_handle, status=" << mstatus << dendl;
    return -EIO;
  }
  return 0;
}

/*
 * unhook request from the curl multi handle, and finish request if it wasn't finished yet as
 * there will be no more processing on this request
 */
// 在表锁内停止传输，必要时为不会再产生完成消息的请求补发结果。
void RGWHTTPManager::_unlink_request(rgw_http_req_data *req_data)
{
  // 正常完成已归还句柄时不能再次从多路集合摘除。
  if (req_data->curl_handle) {
    curl_multi_remove_handle((CURLM *)multi_handle, req_data->get_easy_handle());
  }
  // 取消与完成交错时保留已经发布的结果。
  if (!req_data->is_done()) {
    // 未完成项以取消错误唤醒等待者并摘表。
    _finish_request(req_data, -ECANCELED);
  }
}

// 直接移除路径由此取得独占表锁。
void RGWHTTPManager::unlink_request(rgw_http_req_data *req_data)
{
  std::unique_lock wl{reqs_lock};
  _unlink_request(req_data);
}

// 管理线程每轮先应用流控和取消，再挂接新请求。
void RGWHTTPManager::manage_pending_requests()
{
  std::list<set_state> changes;
  {
    // 短暂持有流控队列锁，换出本轮快照后再访问登记表。
    std::lock_guard l{reqs_change_state_lock};
    // 交换后到达的变更留给下一轮，应用回调时不占用队列锁。
    changes.swap(reqs_change_state);
  }

  // 共享锁下检查登记进度和取消列表，空闲轮次无需独占表锁。
  reqs_lock.lock_shared();
  // 只有没有新编号、没有待取消项且本批没有状态变更时才能跳过。
  if (max_threaded_req == num_reqs &&
      unregistered_reqs.empty() &&
      changes.empty()) {
    // 提前返回前释放显式取得的共享锁。
    reqs_lock.unlock_shared();
    return;
  }
  // 先退出共享模式再申请独占锁，期间登记和取消仍可能变化。
  reqs_lock.unlock_shared();

  // 持写锁重新访问当前表和取消列表，后续摘除使用不重复取锁的版本。
  std::unique_lock wl{reqs_lock};

  // 按排队顺序应用快照，每次都重新检查编号是否还在表中。
  for (auto& siter : changes) {
    _set_req_state(siter);
  }

  // 优先处理取消，避免随后把已撤销的请求挂到多路句柄。
  if (!unregistered_reqs.empty()) {
    // 逐项解除传输，已完成项不会重复发布取消结果。
    for (auto& r : unregistered_reqs) {
      _unlink_request(r);
      // 归还撤销排队时额外取得的引用。
      r->put();
    }

    unregistered_reqs.clear();
  }

  // 这里精确查找编号，若起点已被取消并摘表，本轮也找不到后续新项。
  map<uint64_t, rgw_http_req_data *>::iterator iter = reqs.find(max_threaded_req);

  // 暂存挂接失败项，避免遍历过程中完成摘表使迭代器失效。
  list<std::pair<rgw_http_req_data *, int> > remove_reqs;

  // 从起点依编号顺序尝试将每个新增请求交给多路传输。
  for (; iter != reqs.end(); ++iter) {
    rgw_http_req_data *req_data = iter->second;
    int r = link_request(req_data);
    // 失败时保存原错误，等本轮挂接遍历结束再通知等待者。
    if (r < 0) {
      ldout(cct, 0) << "ERROR: failed to link http request" << dendl;
      remove_reqs.push_back(std::make_pair(iter->second, r));
    } else {
      // 仅成功挂接才推进下次查找的编号。
      max_threaded_req = iter->first + 1;
    }
  }

  // 遍历结束后统一收尾失败项，此时仍持有登记表写锁。
  for (auto piter : remove_reqs) {
    rgw_http_req_data *req_data = piter.first;
    int r = piter.second;

    // 传回挂接错误并移除登记，不能等待未挂接句柄产生完成消息。
    _finish_request(req_data, r);
  }
}

// 先建立请求状态和完成通知信息，再把请求公开给管理线程。
int RGWHTTPManager::add_request(RGWHTTPClient *client)
{
  // 初始引用由管理器持有，客户端初始化时另取一份。
  rgw_http_req_data *req_data = new rgw_http_req_data;

  // 配置回调和传输选项，此时还没有登记编号。
  int ret = client->init_request(req_data);
  // 初始化失败则交还初始引用并直接返回，尚无表项要摘除。
  if (ret < 0) {
    req_data->put();
    req_data = NULL;
    return ret;
  }

  // 建立双向关联，供取消路径找管理器、数据回调找客户端。
  req_data->mgr = this;
  req_data->client = client;
  // 提交时固定控制通道和通知上下文，完成时直接读取请求副本。
  req_data->control_io_id = client->get_io_id(RGWHTTPClient::HTTPCLIENT_IO_CONTROL);
  req_data->user_info = client->get_io_user_info();

  // 所有回调依赖的数据准备好后才登记。
  register_request(req_data);

  // 未启动线程时由提交者直接挂接并返回挂接结果。
  if (!is_started) {
    ret = link_request(req_data);
    // 此分支失败只减少引用，没有经过正常的完成摘表路径。
    if (ret < 0) {
      req_data->put();
      req_data = NULL;
    }
    return ret;
  }
  // 线程模式只写入唤醒信号，挂接和传输交给工作线程。
  ret = signal_thread();
  // 唤醒失败时直接发布错误并清除登记。
  if (ret < 0) {
    finish_request(req_data, ret);
  }

  return ret;
}

// 根据管理线程是否启动选择同步摘除或排队撤销。
int RGWHTTPManager::remove_request(RGWHTTPClient *client)
{
  rgw_http_req_data *req_data = client->get_req_data();

  // 无工作线程时在当前调用中移除句柄并结束未完成请求。
  if (!is_started) {
    unlink_request(req_data);
    return 0;
  }
  // 已经撤销的请求视为成功，不再重复排队。
  if (!unregister_request(req_data)) {
    return 0;
  }
  // 首次排队后唤醒线程，通知失败不会撤回已加入的取消项。
  int ret = signal_thread();
  if (ret < 0) {
    return ret;
  }

  return 0;
}

// 把单方向的流控动作合并为包含两个方向的状态快照。
int RGWHTTPManager::set_request_state(RGWHTTPClient *client, RGWHTTPRequestSetState state)
{
  rgw_http_req_data *req_data = client->get_req_data();

  // 调用者需持请求锁，避免两方向的更新覆盖彼此。
  ceph_assert(ceph_mutex_is_locked(req_data->lock));

  /* can only do that if threaded */
  // 没有管理线程消费状态队列时拒绝此接口。
  if (!is_started) {
    return -EINVAL;
  }

  // 从已有状态开始，只修改指定方向并保留另一方向的暂停位。
  bool suggested_wr_paused = req_data->write_paused;
  bool suggested_rd_paused = req_data->read_paused;

  // 区分暂停上传、继续上传、暂停接收和继续接收。
  switch (state) {
    case SET_WRITE_PAUSED:
      suggested_wr_paused = true;
      break;
    case SET_WRITE_RESUME:
      suggested_wr_paused = false;
      break;
    case SET_READ_PAUSED:
      suggested_rd_paused = true;
      break;
    case SET_READ_RESUME:
      suggested_rd_paused = false;
      break;
    // 未识别的操作不更新请求标志，也不入队。
    default:
      /* shouldn't really be here */
      return -EIO;
  }
  // 两个方向都没有变化时直接返回成功。
  if (suggested_wr_paused == req_data->write_paused &&
      suggested_rd_paused == req_data->read_paused) {
    return 0;
  }

  // 先记录期望状态，下一次变更可在本次实际应用之前基于它合并。
  // mutex already locked
  // coverity[missing_lock:SUPPRESS]
  req_data->write_paused = suggested_wr_paused;
  // coverity[missing_lock:SUPPRESS]
  req_data->read_paused = suggested_rd_paused;

  // 从双向继续开始，按仍需暂停的方向逐位叠加。
  int bitmask = CURLPAUSE_CONT;

  // 客户端写方向对应库向远端发送。
  if (req_data->write_paused) {
    bitmask |= CURLPAUSE_SEND;
  }

  // 客户端读方向对应库从远端接收。
  if (req_data->read_paused) {
    bitmask |= CURLPAUSE_RECV;
  }

  {
    // 只取独立队列锁追加编号和掩码，避免在请求锁内反向获取登记表锁。
    std::lock_guard l{reqs_change_state_lock};
    reqs_change_state.push_back(set_state(req_data->id, bitmask));
  }
  // 释放队列锁后唤醒工作线程，返回成功时变更仍可能尚未应用。
  int ret = signal_thread();
  // 通知失败不回滚已记录的状态或队列项。
  if (ret < 0) {
    return ret;
  }

  return 0;
}

// 先建立可打断多路等待的管道，再启动管理线程。
int RGWHTTPManager::start()
{
  // 创建失败时保留系统错误号，不启动线程。
  if (pipe_cloexec(thread_pipe, 0) < 0) {
    int e = errno;
    ldout(cct, 0) << "ERROR: pipe(): " << cpp_strerror(e) << dendl;
    return -e;
  }

  // enable non-blocking reads
  // 仅读端改为非阻塞，方便一次清走合并的通知。
  if (::fcntl(thread_pipe[0], F_SETFL, O_NONBLOCK) < 0) {
    int e = errno;
    ldout(cct, 0) << "ERROR: fcntl(): " << cpp_strerror(e) << dendl;
    // 设置失败时关闭已经打开的两端，再返回先前保存的错误。
    TEMP_FAILURE_RETRY(::close(thread_pipe[0]));
    TEMP_FAILURE_RETRY(::close(thread_pipe[1]));
    return -e;
  }

  // 管道就绪后启用线程提交路径。
  is_started = true;
  reqs_thread = new ReqsThread(this);
  // 新线程从管理器循环开始处理事件。
  reqs_thread->create("http_manager");
  return 0;
}

// 请求线程退出，等待其完成清理后再关闭管道。
void RGWHTTPManager::stop()
{
  // 显式停止后析构会再次调用，已停止时跳过重复回收。
  if (is_stopped) {
    return;
  }

  is_stopped = true;

  // 仅启动过的管理器拥有工作线程和管道。
  if (is_started) {
    // 先设置循环退出条件，再打断可能仍在进行的多路等待。
    going_down = true;
    signal_thread();
    // 等待线程结束后才能释放线程对象和它仍可能使用的描述符。
    reqs_thread->join();
    delete reqs_thread;
    // 最后关闭写端和读端，被信号中断时重试。
    TEMP_FAILURE_RETRY(::close(thread_pipe[1]));
    TEMP_FAILURE_RETRY(::close(thread_pipe[0]));
  }
}

// 向管道写入固定大小的通知，具体工作从共享队列取得。
int RGWHTTPManager::signal_thread()
{
  uint32_t buf = 0;
  // 写入的四个字节只用于让读端就绪，不编码请求编号。
  int ret = write(thread_pipe[1], (void *)&buf, sizeof(buf));
  // 写失败向提交、撤销或状态变更路径返回负系统错误号。
  if (ret < 0) {
    ret = -errno;
    ldout(cct, 0) << "ERROR: " << __func__ << ": write() returned ret=" << ret << dendl;
    return ret;
  }
  return 0;
}

// 在单个工作线程中驱动多路传输、解释结果并收尾未完成请求。
void *RGWHTTPManager::reqs_thread_entry()
{
  int still_running;
  int mstatus;

  ldout(cct, 20) << __func__ << ": start" << dendl;

  // 在轮次边界检查退出标志，停机唤醒后仍可能执行当前轮。
  while (!going_down) {
    // 网络就绪、管道通知或毫秒级等待超时都能使本轮继续。
    int ret = do_curl_wait(cct, (CURLM *)multi_handle, thread_pipe[0]);
    // 等待错误直接退出线程，不经过下方正常停机的批量取消。
    if (ret < 0) {
      dout(0) << "ERROR: do_curl_wait() returned: " << ret << dendl;
      return NULL;
    }

    // 先应用待办变更，使新挂接的请求参与本轮传输。
    manage_pending_requests();

    // 推进多个句柄，实际完成的请求要从消息队列逐个获取。
    mstatus = curl_multi_perform((CURLM *)multi_handle, &still_running);
    // 多路调用异常只记录，仍会检查已有完成消息。
    switch (mstatus) {
      case CURLM_OK:
      case CURLM_CALL_MULTI_PERFORM:
        break;
      default:
        dout(10) << "curl_multi_perform returned: " << mstatus << dendl;
	break;
    }
    int msgs_left;
    CURLMsg *msg;
    // 逐条取出本轮可见的消息，直到队列为空。
    while ((msg = curl_multi_info_read((CURLM *)multi_handle, &msgs_left))) {
      // 只有完成消息才会触发结果转换和请求摘除。
      if (msg->msg == CURLMSG_DONE) {
	int result = msg->data.result;
	CURL *e = msg->easy_handle;
	rgw_http_req_data *req_data;
	// 通过提交时保存的私有指针找到对应请求。
	curl_easy_getinfo(e, CURLINFO_PRIVATE, (void **)&req_data);
	// 先移出多路集合，随后仍可读取状态，直到完成路径归还句柄。
	curl_multi_remove_handle((CURLM *)multi_handle, e);

	long http_status;
        int status;
        // 没有派生回调错误时才以远端响应码为基础判断结果。
        if (!req_data->user_ret) {
          // 即使库报告传输失败也读取响应码，未收到响应时可能为零。
          curl_easy_getinfo(e, CURLINFO_RESPONSE_CODE, (void **)&http_status);

          // 先把协议状态转换为网关返回值，保留已有的协议错误。
          status = rgw_http_error_to_errno(http_status);
          // 只有协议映射成功而传输失败时才改报可重试错误。
          if (result != CURLE_OK && status == 0) {
            dout(0) << "ERROR: curl error: " << curl_easy_strerror((CURLcode)result) << ", maybe network unstable" << dendl;
            // 这里仅返回重试提示，管理线程不会自行重新发送。
            status = -EAGAIN;
          }
        } else {
          // 派生回调的错误优先于远端响应和库错误。
          status = *req_data->user_ret;
          rgw_err err;
          // 协议标志传零，按默认错误表为本地失败合成 HTTP 状态。
          set_req_state_err(err, status, 0);
          http_status = err.http_ret;
        }
        int id = req_data->id;
        // 此处区分超时等库结果仅供记录，不再改变前面选定的返回值。
        switch (result) {
          case CURLE_OK:
            break;
          case CURLE_OPERATION_TIMEDOUT:
            dout(0) << "WARNING: curl operation timed out, network average transfer speed less than " 
              << cct->_conf->rgw_curl_low_speed_limit << " Bytes per second during " << cct->_conf->rgw_curl_low_speed_time << " seconds." << dendl;
          // coverity[unterminated_case:SUPPRESS]
          default:
            dout(20) << "ERROR: msg->data.result=" << result << " req_data->id=" << id << " http_status=" << http_status << dendl;
            dout(20) << "ERROR: curl error: " << curl_easy_strerror((CURLcode)result) << " req_data->error_buf=" << req_data->error_buf << dendl;
	    break;
        }
	// 发布内部结果和 HTTP 状态，接着摘表并释放管理器引用。
	finish_request(req_data, status, http_status);
      }
    }
  }


  // 正常退出时独占登记表，先处理仍持有额外引用的撤销队列。
  std::unique_lock rl{reqs_lock};
  // 逐项停止未完成传输，已完成项只需归还队列引用。
  for (auto r : unregistered_reqs) {
    _unlink_request(r);
    r->put();
  }

  // 所有排队引用均已交还，可以清空指针列表。
  unregistered_reqs.clear();

  // 移出剩余登记项，避免完成清理修改正在遍历的容器。
  auto all_reqs = std::move(reqs);
  // 将其余尚未完成的请求逐个以取消结果收尾。
  for (auto iter : all_reqs) {
    _unlink_request(iter.second);
  }

  reqs.clear();

// 配置了后端完成管理器时，在请求清理之后通知它退出。
#ifdef WITH_RADOSGW_RADOS
  if (completion_mgr) {
    completion_mgr->go_down();
  }
#endif
  
  return 0;
}

// 为默认出站入口建立独立的全局库初始化和管理器。
void rgw_http_client_init(CephContext *cct)
{
  // 这次库初始化独立于句柄池入口的一次性初始化。
  curl_global_init(CURL_GLOBAL_ALL);
  rgw_http_manager = new RGWHTTPManager(cct);
  // 尝试启动管理线程，此处没有将启动错误传回调用方。
  rgw_http_manager->start();
}

// 关闭默认管理器，句柄缓存由外层应用另外清理。
void rgw_http_client_cleanup()
{
  // 先等待线程退出，再由析构释放多路句柄。
  rgw_http_manager->stop();
  delete rgw_http_manager;
  // 配对释放默认客户端初始化时取得的库资源。
  curl_global_cleanup();
}


// 向全局管理器提交请求，不等待远端响应。
int RGWHTTP::send(RGWHTTPClient *req) {
  // 空指针按无需发送处理。
  if (!req) {
    return 0;
  }
  // 非空请求的提交错误直接传回，成功不代表传输已完成。
  int r = rgw_http_manager->add_request(req);
  if (r < 0) {
    return r;
  }

  return 0;
}

// 串联提交与等待，允许调用者在等待期间让出执行线程。
int RGWHTTP::process(const DoutPrefixProvider* dpp, RGWHTTPClient *req, optional_yield y) {
  // 空请求没有等待对象，直接返回成功。
  if (!req) {
    return 0;
  }
  // 先走同一个异步提交入口。
  int r = send(req);
  // 提交已失败时直接返回，避免等待没有安排的传输。
  if (r < 0) {
    return r;
  }

  // 由请求状态处理先完成和后完成两种时序。
  return req->wait(dpp, y);
}

