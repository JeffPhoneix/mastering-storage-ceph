// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include <boost/intrusive/list.hpp>
#include <atomic>
#include <mutex>
#include <string.h>

#include "include/compat.h"
#include "common/errno.h"
#include "rgw_common.h"
#include "rgw_kmip_client.h"
#include "rgw_kmip_client_impl.h"

#include <openssl/err.h>
#include <openssl/ssl.h>
extern "C" {
#include "kmip.h"
#include "kmip_bio.h"
#include "kmip_memset.h"
};

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_rgw

// 新句柄按 KMIP 1.0 初始化，后续请求头沿用该版本。
static enum kmip_version protocol_version = KMIP_1_0;

// 将 TLS 连接、协议上下文和编解码所需的存储一起交给连接池。
struct RGWKmipHandle {
  // 使用计数初始为零，当前回收判断仅看空闲时间。
  int uses;
  // 归还时记录单调时钟，避免墙钟调整干扰空闲判断。
  mono_time lastuse;
  // 持有客户端 TLS 配置，释放连接链之后再销毁。
  SSL_CTX *ctx;
  // 从连接链取得的会话指针，由连接链负责释放。
  SSL *ssl;
  // 收发编码报文共用的加密连接链。
  BIO *bio;
  // 协议上下文保存版本、凭据列表和当前编解码位置。
  KMIP kmip_ctx[1];
  // 两个文本槽分别引用用户名和可选口令。
  TextString textstrings[2];
  // 将文本槽组织为协议规定的用户名口令结构。
  UsernamePasswordCredential upc[1];
  // 带类型的凭据供请求头引用。
  Credential credential[1];
  // 标记协议上下文是否已初始化，供中途失败时判断。
  int need_to_free_kmip;
  // 块数乘以每块字节数得到当前编码缓冲总容量。
  size_t buffer_blocks, buffer_block_size, buffer_total_size;
  // 指向请求编码区，切换到响应解码前释放并置空。
  uint8 *encoding;

  // 先置空可选资源，使分阶段构造失败也能共用清理出口。
  explicit RGWKmipHandle() :
    uses(0), ctx(0), ssl(0), bio(0),
    need_to_free_kmip(0),
    encoding(0) {
      // 清空内嵌协议结构，未配置的凭据字段保持为空。
      memset(kmip_ctx, 0, sizeof kmip_ctx);
      memset(textstrings, 0, sizeof textstrings);
      memset(upc, 0, sizeof upc);
      memset(credential, 0, sizeof credential);
  };
};

// 工作线程串行取出请求并执行阻塞式协议往返。
struct RGWKmipWorker: public Thread {
  // 借用管理器的队列、锁和退出状态。
  RGWKMIPManagerImpl &m;
  // 管理器在销毁自身之前等待此线程结束。
  RGWKmipWorker(RGWKMIPManagerImpl& m) : m(m) {}
  // 消费循环同时管理本线程使用的连接池。
  void *entry() override;
  // 入队与停机都通过此入口唤醒空队列上的等待。
  void signal() {
    // 先取得队列锁，与工作线程检查队列并进入等待的过程互斥。
    std::lock_guard l{m.lock};
    m.cond.notify_all();
  }
};

// 按句柄实际完成的初始化阶段释放资源，外层对象由调用者删除。
static void
kmip_free_handle_stuff(RGWKmipHandle *kmip)
{
  // 编码区可能已在收取响应时释放。
  if (kmip->encoding) {
    // 释放时传入完整分配容量，不能只使用已编码的长度。
    kmip_free_buffer(kmip->kmip_ctx,
      kmip->encoding,
      kmip->buffer_total_size);
    // 解除上下文与已释放缓冲的关联。
    kmip_set_buffer(kmip->kmip_ctx, NULL, 0);
  }
  // 仅销毁已通过协议库初始化的上下文。
  if (kmip->need_to_free_kmip)
    kmip_destroy(kmip->kmip_ctx);
  // 一并释放连接链及其中的 TLS 会话。
  if (kmip->bio)
    BIO_free_all(kmip->bio);
  // 最后释放独立创建的 TLS 配置。
  if (kmip->ctx)
    SSL_CTX_free(kmip->ctx);
}

// 构建器借用配置字符串，为池中缺失的连接建立加密通道。
class RGWKmipHandleBuilder {
private:
  // 构造失败时将库错误关联到网关上下文。
  CephContext *cct;
  // 非空时从该 PEM 文件加载客户端证书。
  const char *clientcert = 0;
  // 本地客户端私钥文件，可独立于证书设置。
  const char *clientkey = 0;
  // 作为信任根文件参数传给 TLS 库。
  const char *capath = 0;
  // 指向拆分后的主机字符串，构建完成后由调用方释放。
  const char *host = 0;
  // 端口以字符串传给连接链。
  const char *portstring = 0;
  // 非空用户名决定是否添加应用层凭据。
  const char *username = 0;
  // 口令仅在用户名存在时参与认证结构。
  const char *password = 0;
public:
  // 保存上下文，实际连接推迟到配置收集完毕。
  RGWKmipHandleBuilder(CephContext *cct) : cct(cct) {};
  // 空证书路径不触发文件加载。
  RGWKmipHandleBuilder& set_clientcert(const std::string &v) {
    const char *s = v.c_str();
    if (*s) {
      clientcert = s;
    }
    return *this;
  }
  // 仅保留非空私钥路径的指针。
  RGWKmipHandleBuilder& set_clientkey(const std::string &v) {
    const char *s = v.c_str();
    if (*s) {
      clientkey = s;
    }
    return *this;
  }
  // 空信任根路径让构建阶段跳过显式加载。
  RGWKmipHandleBuilder& set_capath(const std::string &v) {
    const char *s = v.c_str();
    if (*s) {
      capath = s;
    }
    return *this;
  }
  // 借用地址副本中分隔符之前的主机部分。
  RGWKmipHandleBuilder& set_host(const char *v) {
    host = v;
    return *this;
  }
  // 接收解析出的端口或调用者提供的默认端口。
  RGWKmipHandleBuilder& set_portstring(const char *v) {
    portstring = v;
    return *this;
  }
  // 空用户名保持未设置，即使有口令也不添加凭据。
  RGWKmipHandleBuilder& set_username(const std::string &v) {
    const char *s = v.c_str();
    if (*s) {
      username = s;
    }
    return *this;
  }
  // 空口令保持缺省，允许只编码用户名。
  RGWKmipHandleBuilder& set_password(const std::string& v) {
    const char *s = v.c_str();
    if (*s) {
      password = s;
    }
    return *this;
  }
  // 返回新句柄，连接或协议准备失败时返回空指针。
  RGWKmipHandle *build() const;
};

static int
kmip_write_an_error_helper(const char *s, size_t l, void *u) {
  CephContext *cct = (CephContext *)u;
  std::string_view es(s, l);
  lderr(cct) << es << dendl;
  return l;
}

void
ERR_print_errors_ceph(CephContext *cct)
{
  ERR_print_errors_cb(kmip_write_an_error_helper, cct);
}

// 建立 TLS 连接后准备协议编码区和可选的 KMIP 凭据。
RGWKmipHandle *
RGWKmipHandleBuilder::build() const
{
  // 预设失败，只有所有步骤完成才将句柄交给连接池。
  int failed = 1;
  RGWKmipHandle *r = new RGWKmipHandle();
  TextString *up = 0;
	size_t ns;

  // 以客户端模式创建本次连接的 TLS 上下文。
  r->ctx = SSL_CTX_new(TLS_client_method());

  // 未配置证书就跳过，指定文件加载失败则统一回收。
  if (!clientcert)
    ;
  else if (SSL_CTX_use_certificate_file(r->ctx, clientcert, SSL_FILETYPE_PEM) != 1) {
    lderr(cct) << "ERROR: can't load client cert from "
      << clientcert << dendl;
    ERR_print_errors_ceph(cct);
    goto Done;
  }

  // 私钥按 PEM 格式单独加载，失败时放弃建连。
  if (!clientkey)
    ;
  else if (SSL_CTX_use_PrivateKey_file(r->ctx, clientkey,
      SSL_FILETYPE_PEM) != 1) {
    lderr(cct) << "ERROR: can't load client key from "
      << clientkey << dendl;
    ERR_print_errors_ceph(cct);
    goto Done;
  }

  // 可选信任根传入文件参数，此调用只负责加载信任材料。
  if (!capath)
    ;
  else if (SSL_CTX_load_verify_locations(r->ctx, capath, NULL) != 1) {
    lderr(cct) << "ERROR: can't load cacert from "
      << capath << dendl;
    ERR_print_errors_ceph(cct);
    goto Done;
  }
  // 将连接和 TLS 会话组合为协议库使用的输入输出链。
  r->bio = BIO_new_ssl_connect(r->ctx);
  // 链创建失败时尚无可用会话。
  if (!r->bio) {
    lderr(cct) << "BIO_new_ssl_connect failed" << dendl;
    goto Done;
  }
  // 从链中借出会话，设置阻塞读写的自动重试模式。
  BIO_get_ssl(r->bio, &r->ssl);
  SSL_set_mode(r->ssl, SSL_MODE_AUTO_RETRY);

  // 在连接前分别设置目标主机和端口。
  BIO_set_conn_hostname(r->bio, host);
  BIO_set_conn_port(r->bio, portstring);
  // 连接未成功时不初始化协议上下文。
  if (BIO_do_connect(r->bio) != 1) {
    lderr(cct) << "BIO_do_connect failed to " << host
      << ":" << portstring << dendl;
    ERR_print_errors_ceph(cct);
    goto Done;
  }

  // setup kmip

  // 先初始化协议库以取得其分配器，再绑定实际缓冲。
  kmip_init(r->kmip_ctx, NULL, 0, protocol_version);
	// 从此处开始失败清理需要调用协议库销毁函数。
	r->need_to_free_kmip = 1;
	// 初始只分配一个一千零二十四字节的块。
	r->buffer_blocks = 1;
	r->buffer_block_size = 1024;
	r->encoding = static_cast<uint8*>(r->kmip_ctx->calloc_func(
    r->kmip_ctx->state, r->buffer_blocks, r->buffer_block_size));
	// 编码区申请失败时退回统一出口关闭已建立的连接。
	if (!r->encoding) {
		lderr(cct) << "kmip buffer alloc failed: "
      << r->buffer_blocks <<
      " * " << r->buffer_block_size << dendl;
		goto Done;
	}
	// 将块数折算为字节容量并交给编码器。
	ns = r->buffer_blocks * r->buffer_block_size;
	kmip_set_buffer(r->kmip_ctx, r->encoding, ns);
	r->buffer_total_size = ns;

  up = r->textstrings;
  // 只有配置用户名才构造协议层凭据。
  if (username) {
    memset(r->upc, 0, sizeof *r->upc);
    // 文本字段借用配置内容，长度不含结尾零字节。
    up->value = (char *) username;
    up->size = strlen(username);
    r->upc->username = up++;
    // 若有口令则使用第二个文本槽。
    if (password) {
      up->value = (char *) password;
      up->size = strlen(password);
      r->upc->password = up++;
    }
    // 用类型标记告诉编码器如何解释凭据内容。
    r->credential->credential_type = KMIP_CRED_USERNAME_AND_PASSWORD;
    r->credential->credential_value = r->upc;
    // 注册后请求构造阶段从列表头取出凭据。
    int i = kmip_add_credential(r->kmip_ctx, r->credential);
    // 注册失败时不交出缺少所需认证信息的句柄。
    if (i != KMIP_OK) {
      fprintf(stderr,"failed to add credential to kmip\n");
      goto Done;
    }
  }

  // 所有可选配置处理结束后才取消失败标记。
  failed = 0;
Done:
  // 中途失败按资源是否已初始化逐项回收。
  if(failed && r) {
    kmip_free_handle_stuff(r);
    delete r;
    // 以空指针向工作线程表示没有取得可用连接。
    r = 0;
  }
  return r;
}

// 池中仅保存已归还的句柄，独立线程按归还时间清理。
struct RGWKmipHandles : public Thread {
  // 池未命中时读取网关连接参数。
  CephContext *cct;
  // 保护空闲列表的取出、归还以及清理线程的等待和摘除。
  ceph::mutex cleaner_lock = ceph::make_mutex("RGWKmipHandles::cleaner_lock");
  // 最近归还的句柄放在头部，最早归还的位于尾部。
  std::vector<RGWKmipHandle*> saved_kmip;
  // 停止后清理线程忽略空闲时长并排空列表。
  int cleaner_shutdown;
  // 记录是否已启动需要等待退出的清理线程。
  bool cleaner_active = false;
  // 允许停机提前结束定时等待。
  ceph::condition_variable cleaner_cond;
  // 每个请求工作线程建立自己的空闲池。
  RGWKmipHandles(CephContext *cct) :
    cct(cct), cleaner_shutdown{0} {
  }
  // 先取最近归还的连接，池空才尝试创建。
  RGWKmipHandle* get_kmip_handle();
  // 直接销毁，不再放回空闲列表。
  void release_kmip_handle_now(RGWKmipHandle* kmip);
  // 归还连接并重置其空闲起点。
  void release_kmip_handle(RGWKmipHandle* kmip);
  // 额外提供停止后检查残留列表的入口。
  void flush_kmip_handles();
  // 完成单个请求的协议往返并写回调用方对象。
  int do_one_entry(RGWKMIPTransceiver &element);
  // 周期清理超龄连接，停机时清空余项。
  void* entry();
  // 启动空闲清理线程。
  void start();
  // 通知清理线程排空并等待其退出。
  void stop();
};

// 将空闲句柄移出共享列表后独占使用，未命中时在锁外建连。
RGWKmipHandle*
RGWKmipHandles::get_kmip_handle()
{
  RGWKmipHandle* kmip = 0;
  const char *hostaddr = cct->_conf->rgw_crypt_kmip_addr.c_str();
  {
    // 与回收线程互斥，防止同一空闲句柄同时被取用和销毁。
    std::lock_guard lock{cleaner_lock};
    // 头部是最近归还的句柄，取出后清理线程不再看到它。
    if (!saved_kmip.empty()) {
      kmip = *saved_kmip.begin();
      saved_kmip.erase(saved_kmip.begin());
    }
  }
  // 仅池空且地址指针非空时走新建流程。
  if (!kmip && hostaddr) {
    // 复制配置后按第一个冒号原地分隔主机和端口。
    char *hosttemp = strdup(hostaddr);
    char *port = strchr(hosttemp, ':');
    if (port)
      *port++ = 0;
    // 依次绑定 TLS 文件、地址和应用层凭据，再同步构造句柄。
    kmip = RGWKmipHandleBuilder{cct}
      .set_clientcert(cct->_conf->rgw_crypt_kmip_client_cert)
      .set_clientkey(cct->_conf->rgw_crypt_kmip_client_key)
      .set_capath(cct->_conf->rgw_crypt_kmip_ca_path)
      .set_host(hosttemp)
      // 未找到端口分隔符时使用默认端口 5696。
      .set_portstring(port ? port : "5696")
      .set_username(cct->_conf->rgw_crypt_kmip_username)
      .set_password(cct->_conf->rgw_crypt_kmip_password)
      .build();
    // 构造结束后释放拆分地址所用的临时副本。
    free(hosttemp);
  }
  return kmip;
}

// 彻底释放不再复用的句柄及其内部资源。
void
RGWKmipHandles::release_kmip_handle_now(RGWKmipHandle* kmip)
{
  kmip_free_handle_stuff(kmip);
  delete kmip;
}

// 清理周期与空闲阈值均按秒计算。
#define MAXIDLE 5
// 请求结束时决定立即销毁还是交回空闲池。
void
RGWKmipHandles::release_kmip_handle(RGWKmipHandle* kmip)
{
  // 已请求停止时不再增加清理线程的待回收项。
  if (cleaner_shutdown) {
    release_kmip_handle_now(kmip);
  } else {
    // 持锁完成时间戳更新和插入，使尾部始终对应最早归还者。
    std::lock_guard lock{cleaner_lock};
    kmip->lastuse = mono_clock::now();
    saved_kmip.insert(saved_kmip.begin(), 1, kmip);
  }
}

// 清理线程每次从最旧的空闲连接开始检查。
void*
RGWKmipHandles::entry()
{
  RGWKmipHandle* kmip;
  // 遍历和销毁期间持有池锁，定时等待期间允许取还连接。
  std::unique_lock lock{cleaner_lock};

  for (;;) {
    // 停机后不再睡眠，直到所有空闲连接均被移除。
    if (cleaner_shutdown) {
      if (saved_kmip.empty())
	break;
    } else {
      // 最多等待五秒，停机通知可提前唤醒并重新获得锁。
      cleaner_cond.wait_for(lock, std::chrono::seconds(MAXIDLE));
    }
    // 本轮用同一单调时间判断各句柄的空闲时长。
    mono_time now = mono_clock::now();
    // 每次重取尾部迭代器，避免删除后继续使用旧位置。
    while (!saved_kmip.empty()) {
      auto cend = saved_kmip.end();
      --cend;
      kmip = *cend;
      // 正常运行时若最老的句柄尚未过期，更近的也无需检查。
      if (!cleaner_shutdown && now - kmip->lastuse
	  < std::chrono::seconds(MAXIDLE))
	break;
      // 先从可复用列表摘除，再关闭连接并销毁对象。
      saved_kmip.erase(cend);
      release_kmip_handle_now(kmip);
    }
  }
  return nullptr;
}

// 在池锁下检查启动状态，避免重复创建清理线程。
void
RGWKmipHandles::start()
{
  std::lock_guard lock{cleaner_lock};
  // 只有尚未激活时才登记并创建线程。
  if (!cleaner_active) {
    cleaner_active = true;
    this->create("KMIPcleaner");  // len<16!!!
  }
}

// 设置清理退出条件并等待空闲连接全部释放。
void
RGWKmipHandles::stop()
{
  // 取得清理线程等待所用的锁后发布退出状态并唤醒。
  std::unique_lock lock{cleaner_lock};
  cleaner_shutdown = 1;
  cleaner_cond.notify_all();
  // 仅已启动的线程需要等待退出。
  if (cleaner_active) {
    // 等待退出前放开池锁，否则清理线程无法重新取得锁并排空。
    lock.unlock();
    this->join();
    cleaner_active = false;
  }
}

// 额外清理入口在停止后再次调用等待并检查残留，工作线程退出直接调用 stop。
void
RGWKmipHandles::flush_kmip_handles()
{
  stop();
  join();
  // 停机后仍有空闲项时只记录异常。
  if (!saved_kmip.empty()) {
    ldout(cct, 0) << "ERROR: " << __func__ << " failed final cleanup" << dendl;
  }
  // 尝试收缩容器容量，不负责销毁残留指针指向的对象。
  saved_kmip.shrink_to_fit();
}

// 为管理器启动一个串行消费请求的线程。
int
RGWKMIPManagerImpl::start()
{
  // 已经持有线程对象时拒绝重复启动。
  if (worker) {
    lderr(cct) << "kmip worker already started" << dendl;
    return -1;
  }
  // 让线程借用管理器，后续通过同一对象收取唤醒。
  worker = new RGWKmipWorker(*this);
  worker->create("kmip worker");
  return 0;
}

// 请求消费循环退出并回收工作线程对象。
void
RGWKMIPManagerImpl::stop()
{
  // 先标记停机，工作线程下一轮转入积压请求收尾。
  going_down = true;
  if (worker) {
    // 唤醒可能正等待新请求的线程，再等它结束当前处理。
    worker->signal();
    worker->join();
    // 线程已退出，删除后清空管理器保存的指针。
    delete worker;
    worker = 0;
  }
}

// 在队列锁下追加引用节点，入队后再通知工作线程。
int
RGWKMIPManagerImpl::add_request(RGWKMIPTransceiver *req)
{
  // 与工作线程摘取队首互斥，锁内检查是否还接受请求。
  std::unique_lock l{lock};
  // 观察到停机时直接取消，调用方不会进入完成等待。
  if (going_down)
    return -ECANCELED;
  // requests is a boost::intrusive::list, which manages pointers and does not copy the instance
  // coverity[leaked_storage:SUPPRESS]
  // coverity[uninit_use_in_call:SUPPRESS]
  requests.push_back(*new Request{*req});
  // 唤醒函数会重新取得同一把锁，必须先释放入队持有的锁。
  l.unlock();
  // 有工作线程时通知它重新检查队列。
  if (worker)
    worker->signal();
  return 0;
}

// 使用单项批次编码请求并把响应复制到收发对象自有的输出区。
int
RGWKmipHandles::do_one_entry(RGWKMIPTransceiver &element)
{
  // 先借用或创建连接，此阶段尚未取得单个请求的锁。
  auto h = get_kmip_handle();
  // 后续网络收发和结果写入均持有请求锁，不占管理器队列锁。
  std::unique_lock l{element.lock};
  // 属性数组通过移动写指针记录已填项数。
  Attribute a[8], *ap;
  TextString nvalue[1], uvalue[1];
  Name nattr[1];
  // 创建时选择 AES，长度字段以位计，用途允许加密和解密。
  enum cryptographic_algorithm alg = KMIP_CRYPTOALG_AES;
  int32 length = 256;
  int32 mask = KMIP_CRYPTOMASK_ENCRYPT | KMIP_CRYPTOMASK_DECRYPT;
  size_t ns;
  ProtocolVersion pv[1];
  RequestHeader rh[1];
  RequestMessage rm[1];
  Authentication auth[1];
  ResponseMessage resp_m[1];
  int i;
  // 单次请求只选择一种操作载荷，共用同一块存储。
  union {
    CreateRequestPayload create_req[1];
    LocateRequestPayload locate_req[1];
    GetRequestPayload get_req[1];
    GetAttributeListRequestPayload lsattrs_req[1];
    GetAttributesRequestPayload getattrs_req[1];
  } u[1];
  RequestBatchItem rbi[1];
  TemplateAttribute ta[1];
  const char *what = "?";
  // 切换到响应解码后才需要清理解码结果。
  int need_to_free_response = 0;
  // 接收库返回的编码响应和实际字节数。
  char *response = NULL;
  int response_size = 0;
  enum result_status rs;
  ResponseBatchItem *req;

  // 无句柄时直接返回服务不可用，绕过末尾的完成置位和通知，等待方可能持续阻塞。
  if (!h) {
    element.ret = -ERR_SERVICE_UNAVAILABLE;
    return element.ret;
  }
  memset(a, 0, sizeof *a);
  // 逐个初始化属性槽，再从数组首项开始填入。
  for (i = 0; i < (int)(sizeof a/sizeof *a); ++i)
    kmip_init_attribute(a+i);
  ap = a;
  switch(element.operation) {
  // 只有创建操作需要预先指定算法、位数和用途。
  case RGWKMIPTransceiver::CREATE:
    ap->type = KMIP_ATTR_CRYPTOGRAPHIC_ALGORITHM;
    ap->value = &alg;
    ++ap;
    // 这里传入的是二百五十六位，区别于获取响应中的字节数。
    ap->type = KMIP_ATTR_CRYPTOGRAPHIC_LENGTH;
    ap->value = &length;
    ++ap;
    // 声明该密钥允许的两种密码操作。
    ap->type = KMIP_ATTR_CRYPTOGRAPHIC_USAGE_MASK;
    ap->value = &mask;
    ++ap;
    break;
  default:
    break;
  }
  // 名称可作为创建属性，也可作为查找筛选条件。
  if (element.name) {
    memset(nvalue, 0, sizeof *nvalue);
    nvalue->value = element.name;
    nvalue->size = strlen(element.name);
    memset(nattr, 0, sizeof *nattr);
    nattr->value = nvalue;
    // 将名称作为普通文本交付，不在此解释为唯一标识。
    nattr->type = KMIP_NAME_UNINTERPRETED_TEXT_STRING;
    ap->type = KMIP_ATTR_NAME;
    ap->value = nattr;
    ++ap;
  }
  // 获取操作另用独立文本结构引用查找所得标识。
  if (element.unique_id) {
    memset(uvalue, 0, sizeof *uvalue);
    uvalue->value = element.unique_id;
    uvalue->size = strlen(element.unique_id);
  }
  // 清空本轮头部和响应结构，避免未设置的可选字段带入旧值。
  memset(pv, 0, sizeof *pv);
  memset(rh, 0, sizeof *rh);
  memset(rm, 0, sizeof *rm);
  memset(auth, 0, sizeof *auth);
  memset(resp_m, 0, sizeof *resp_m);
  // 以连接上下文的协议版本初始化请求头。
  kmip_init_protocol_version(pv, h->kmip_ctx->version);
  kmip_init_request_header(rh);
  rh->protocol_version = pv;
  // 告知服务端可接受的响应大小，并记录当前时间和单项批次数。
  rh->maximum_response_size = h->kmip_ctx->max_message_size;
  rh->time_stamp = time(NULL);
  rh->batch_count = 1;
  memset(rbi, 0, sizeof *rbi);
  // 初始化批次项后将载荷指向操作共用存储。
  kmip_init_request_batch_item(rbi);
  memset(u, 0, sizeof *u);
  rbi->request_payload = u;
  switch(element.operation) {
  // 用实际填入的属性数构造对称密钥模板。
  case RGWKMIPTransceiver::CREATE:
    memset(ta, 0, sizeof *ta);
    ta->attributes = a;
    ta->attribute_count = ap-a;
    u->create_req->object_type = KMIP_OBJTYPE_SYMMETRIC_KEY;
    u->create_req->template_attribute = ta;
    rbi->operation = KMIP_OP_CREATE;
    what = "create";
    break;
  // 获取操作只在提供标识时设置目标对象。
  case RGWKMIPTransceiver::GET:
    if (element.unique_id)
      u->get_req->unique_identifier = uvalue;
    rbi->operation = KMIP_OP_GET;
    what = "get";
    break;
  // 查找使用已填入的筛选属性，没有属性时保持空载荷字段。
  case RGWKMIPTransceiver::LOCATE:
    if (ap > a) {
      u->locate_req->attributes = a;
      u->locate_req->attribute_count = ap - a;
    }
    rbi->operation = KMIP_OP_LOCATE;
    what = "locate";
    break;
  // 属性和销毁操作虽有枚举及响应分支，请求端仍统一拒绝。
  case RGWKMIPTransceiver::GET_ATTRIBUTES:
  case RGWKMIPTransceiver::GET_ATTRIBUTE_LIST:
  case RGWKMIPTransceiver::DESTROY:
  default:
    lderr(cct) << "Missing operation logic op=" << element.operation << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  // 将请求头和唯一批次项绑定到待编码消息。
  rm->request_header = rh;
  rm->batch_items = rbi;
  rm->batch_count = 1;
  // 有凭据列表时尝试使用首项作为请求认证信息。
  if (h->kmip_ctx->credential_list) {
    LinkedListItem *item = h->kmip_ctx->credential_list->head;
    // 空列表头不会向请求头附加认证结构。
    if (item) {
      auth->credential = (Credential *)item->data;
      rh->authentication = auth;
    }
  }
  // 只对本地编码区不足进行扩容重试，此时尚未发出请求。
  for (;;) {
    i = kmip_encode_request_message(h->kmip_ctx, rm);
    // 编码成功或其他错误均离开扩容循环。
    if (i != KMIP_ERROR_BUFFER_FULL) break;
    // 释放旧区，每次增加一个块并重新分配整段空间。
    h->kmip_ctx->free_func(h->kmip_ctx->state, h->encoding);
    h->encoding = 0;
    ++h->buffer_blocks;
    h->encoding = static_cast<uint8*>(h->kmip_ctx->calloc_func(h->kmip_ctx->state, h->buffer_blocks, h->buffer_block_size));
    // 扩容失败时以内存不足结束本次请求。
    if (!h->encoding) {
      lderr(cct) << "kmip buffer alloc failed: "
	<< h->buffer_blocks
	<< " * " << h->buffer_block_size << dendl;
      element.ret = -ENOMEM;
      goto Done;
    }
    // 重新绑定新容量并记录完整字节数，下一轮从头编码。
    ns = h->buffer_blocks * h->buffer_block_size;
    kmip_set_buffer(h->kmip_ctx, h->encoding, ns);
    h->buffer_total_size = ns;
  }
  // 其余编码错误按参数错误返回，不进入网络发送。
  if (i != KMIP_OK) {
    lderr(cct) << " Failed to encode " << what
      << " request; err=" << i
      << " ctx error message " << h->kmip_ctx->error_message
      << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  // 用编码游标与起点之差限定发送字节数，同步接收响应。
  i = kmip_bio_send_request_encoding(h->kmip_ctx, h->bio,
    (char*)h->encoding,
    h->kmip_ctx->index - h->kmip_ctx->buffer,
    &response, &response_size);
  // 传输失败走公共通知出口，此处不重发请求。
  if (i < 0) {
    lderr(cct) << "Problem sending request to " << what << " " << i << " context error message " << h->kmip_ctx->error_message << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  // 收到响应后释放请求编码区，随后改用响应字节作为协议缓冲。
  kmip_free_buffer(h->kmip_ctx, h->encoding,
    h->buffer_total_size);
  h->encoding = 0;
  // 将上下文切换至解码模式，并标记退出前清理解码结构。
  kmip_set_buffer(h->kmip_ctx, response, response_size);
  need_to_free_response = 1;
  // 解码完成后还需验证批次数、结果状态和操作类型。
  i = kmip_decode_response_message(h->kmip_ctx, resp_m);
  // 响应无法解码时不读取任何载荷字段。
  if (i != KMIP_OK) {
    lderr(cct) << "Failed to decode " << what << " " << i << " context error message " << h->kmip_ctx->error_message << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  // 本次只发送一个批次项，响应数量不符时拒绝继续。
  if (resp_m->batch_count != 1) {
    lderr(cct) << "Failed; weird response count doing " << what << " " << resp_m->batch_count << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  req = resp_m->batch_items;
  rs = req->result_status;
  // 传输成功仍可能是远端操作失败，统一返回参数错误。
  if (rs != KMIP_STATUS_SUCCESS) {
    lderr(cct) << "Failed; result status not success " << rs << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  // 先核对操作码，再按相应结构解释载荷。
  if (req->operation != rbi->operation) {
    lderr(cct) << "Failed; response operation mismatch, got " << req->operation << " expected " << rbi->operation << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  switch(req->operation)
  {
  // 创建成功后复制服务端分配的标识并补字符串结束符。
  case KMIP_OP_CREATE: {
      CreateResponsePayload *pld = (CreateResponsePayload *)req->response_payload;
      element.out = static_cast<char *>(malloc(pld->unique_identifier->size+1));
      memcpy(element.out, pld->unique_identifier->value, pld->unique_identifier->size);
      element.out[pld->unique_identifier->size] = 0;
    } break;
  // 查找保留全部匹配项，上层再判断是否唯一。
  case KMIP_OP_LOCATE: {
      LocateResponsePayload *pld = (LocateResponsePayload *)req->response_payload;
      // 额外预留一个空指针槽，即使零命中也能表示空列表。
      char **list = static_cast<char **>(malloc(sizeof (char*) * (1 + pld->unique_identifiers_count)));
      // 每个标识单独复制，解码结构释放后调用端仍可访问。
      for (i = 0; i < pld->unique_identifiers_count; ++i) {
	list[i] = static_cast<char *>(malloc(pld->unique_identifiers[i].size+1));
	memcpy(list[i], pld->unique_identifiers[i].value, pld->unique_identifiers[i].size);
	list[i][pld->unique_identifiers[i].size] = 0;
      }
      // 末尾设置哨兵，另存不含哨兵的实际命中数。
      list[i] = 0;
      element.outlist->strings = list;
      element.outlist->string_count = pld->unique_identifiers_count;
    } break;
  // 获取操作先保存返回标识，再检查能否提取对称密钥。
  case KMIP_OP_GET: {
      GetResponsePayload *pld = (GetResponsePayload *)req->response_payload;
      element.out = static_cast<char *>(malloc(pld->unique_identifier->size+1));
      memcpy(element.out, pld->unique_identifier->value, pld->unique_identifier->size);
      element.out[pld->unique_identifier->size] = 0;
      // 拒绝将其他对象类型解释成对称密钥结构。
      if (pld->object_type != KMIP_OBJTYPE_SYMMETRIC_KEY) {
	lderr(cct) << "get: expected symmetric key got " << pld->object_type << dendl;
	element.ret = -EINVAL;
	goto Done;
      }
      // 通过对象中的密钥块检查材料的编码格式。
      KeyBlock *kp = static_cast<SymmetricKey *>(pld->object)->key_block;
      ByteString *bp;
      // 仅接受原始格式，其他格式不会直接交给对象加解密路径。
      if (kp->key_format_type != KMIP_KEYFORMAT_RAW) {
	lderr(cct) << "get: expected raw key format got  " << kp->key_format_type << dendl;
	element.ret = -EINVAL;
	goto Done;
      }
      // 从原始密钥值中取出二进制材料，按字节长度复制。
      KeyValue *kv = static_cast<KeyValue *>(kp->key_value);
      bp  = static_cast<ByteString*>(kv->key_material);
      // 输出副本由收发对象析构时擦除并释放。
      element.outkey->data = static_cast<unsigned char *>(malloc(bp->size));
      element.outkey->keylen = bp->size;
      memcpy(element.outkey->data, bp->value, bp->size);
    } break;
  // 后三类响应只复制标识，当前请求构造分支无法发起这些操作。
  case KMIP_OP_GET_ATTRIBUTES: {
      GetAttributesResponsePayload *pld = (GetAttributesResponsePayload *)req->response_payload;
      element.out = static_cast<char *>(malloc(pld->unique_identifier->size+1));
      memcpy(element.out, pld->unique_identifier->value, pld->unique_identifier->size);
      element.out[pld->unique_identifier->size] = 0;
    } break;
  case KMIP_OP_GET_ATTRIBUTE_LIST: {
      GetAttributeListResponsePayload *pld = (GetAttributeListResponsePayload *)req->response_payload;
      element.out = static_cast<char *>(malloc(pld->unique_identifier->size+1));
      memcpy(element.out, pld->unique_identifier->value, pld->unique_identifier->size);
      element.out[pld->unique_identifier->size] = 0;
    } break;
  case KMIP_OP_DESTROY: {
      DestroyResponsePayload *pld = (DestroyResponsePayload *)req->response_payload;
      element.out = static_cast<char *>(malloc(pld->unique_identifier->size+1));
      memcpy(element.out, pld->unique_identifier->value, pld->unique_identifier->size);
      element.out[pld->unique_identifier->size] = 0;
    } break;
  // 不认识的响应类型也走统一失败收尾。
  default:
    lderr(cct) << "Missing response logic op=" << element.operation << dendl;
    element.ret = -EINVAL;
    goto Done;
  }
  // 只有完成载荷检查和输出复制后才记为成功。
  element.ret = 0;
Done:
  // 已进入解码阶段时即使校验失败也释放响应结构。
  if (need_to_free_response)
    kmip_free_response_message(h->kmip_ctx, resp_m);
  // 在请求锁内先发布完成状态再通知，等待者重新得锁后读取结果。
  element.done = true;
  element.cond.notify_all();
  // 公共出口无论成功失败都归还句柄，没有按错误类型淘汰。
  release_kmip_handle(h);
  return element.ret;
}

// 从共享队列逐项取走请求，停机时为未执行项写入失败结果。
void *
RGWKmipWorker::entry()
{
  // 持管理器锁检查退出状态和队列，单次网络往返前会释放。
  std::unique_lock entry_lock{m.lock};
  ldout(m.cct, 10) << __func__ << " start" << dendl;
  // 创建随工作线程一起退出的句柄池并启动回收线程。
  RGWKmipHandles handles{m.cct};
  handles.start();
  // 每轮重新检查停机状态，已取出的请求先执行完。
  while (!m.going_down) {
    // 没有任务时限时释放队列锁等待，唤醒后回到循环头复查。
    if (m.requests.empty()) {
      m.cond.wait_for(entry_lock, std::chrono::seconds(MAXIDLE));
      continue;
    }
    // 复制队首包装仍引用原收发对象，摘链本身不删除动态节点。
    auto iter = m.requests.begin();
    auto element = *iter;
    m.requests.erase(iter);
    // 释放队列锁后再执行阻塞调用，其他请求可继续排队。
    entry_lock.unlock();
    // 工作线程忽略函数返回值，提交方依赖收发对象中的状态和通知。
    (void) handles.do_one_entry(element.details);
    // 重新取得队列锁后才能继续检查和摘取。
    entry_lock.lock();
  }
  // 停机后逐个取出剩余请求，不再发送到服务端。
  for (;;) {
    if (m.requests.empty()) break;
    auto iter = m.requests.begin();
    auto element = std::move(*iter);
    m.requests.erase(iter);
    // 积压项写入固定负值并通知，此处分支只持队列锁，未取得请求锁。
    element.details.ret = -666;
    element.details.done = true;
    element.details.cond.notify_all();
  }
  // 等清理线程释放池中空闲连接后再结束请求线程。
  handles.stop();
  ldout(m.cct, 10) << __func__ << " finish" << dendl;
  return nullptr;
}
