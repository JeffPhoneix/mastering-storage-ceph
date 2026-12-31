// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:t -*-
// vim: ts=8 sw=2 smarttab

#include "rgw_bucket_logging.h"
#include "rgw_bl_rados.h"
#include <chrono>
#include <fmt/format.h>
#include <future>
#include <memory>
#include <thread>
#include <boost/algorithm/hex.hpp>
#include <boost/asio/basic_waitable_timer.hpp>
#include <boost/asio/executor_work_guard.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/spawn.hpp>
#include <boost/context/protected_fixedsize_stack.hpp>
#include "common/async/yield_context.h"
#include "common/async/yield_waiter.h"
#include "common/ceph_time.h"
#include "common/dout.h"
#include "cls/lock/cls_lock_client.h"
#include "include/common_fwd.h"
#include "include/function2.hpp"
#include "librados/AioCompletionImpl.h"
#include "services/svc_zone.h"
#include "rgw_common.h"
#include "rgw_perf_counters.h"
#include "rgw_sal_rados.h"
#include "rgw_zone_features.h"


#define dout_subsys ceph_subsys_rgw_bucket_logging

namespace rgw::bucketlogging {

// 全局扫描按目标清单名去重，每个名字对应一个桶实例和前缀。
using commit_list_t = std::set<std::string>;

// 为全局扫描、单清单处理及条目协程分别分配带保护页的栈。
// use mmap/mprotect to allocate 128k coroutine stacks
auto make_stack_allocator() {
  return boost::context::protected_fixedsize_stack{128*1024};
}

// 全局对象的映射键指向各目标清单，值为空。
const std::string COMMIT_LIST_OBJECT_NAME = "bucket_logging_global_commit_list";
// 临时对象所在池记在目标清单的扩展属性中，供桶删除后清理。
static const std::string TEMP_POOL_ATTR = "temp_logging_pool";

// 桶实例标识隔离同名重建的桶，前缀保留原样以区分日志流。
static std::string get_commit_list_name (const rgw::sal::Bucket* log_bucket,
                                         const std::string& prefix) {
  return fmt::format("{}/{}/{}/{}", log_bucket->get_tenant(),
                     log_bucket->get_name(),
                     log_bucket->get_bucket_id(), prefix);
}

// 为轮转出的旧日志登记待提交任务，实际提交由后台重新进入存储驱动。
int add_commit_target_entry(const DoutPrefixProvider* dpp,
                            rgw::sal::RadosStore* store,
                            const rgw::sal::Bucket* log_bucket,
                            const std::string& prefix,
                            const std::string& obj_name,
                            const std::string& tail_obj_name,
                            const rgw_pool& temp_data_pool,
                            optional_yield y) {

  // 两层清单均写入日志池，临时日志数据可以位于另一个池。
  auto& ioctx_logging = store->getRados()->get_logging_pool_ctx();
  // 用接收日志的目标桶生成清单名，多个源桶可共用这份清单。
  std::string target_obj_name = get_commit_list_name (log_bucket, prefix);
  {
    librados::ObjectWriteOperation op;
    // 非排他创建允许在已有清单上继续追加任务。
    op.create(false);

    bufferlist bl;
    // 值保存临时对象名原始字节，清理时直接按字符串取回。
    bl.append(tail_obj_name);
    // 以最终日志名为键，重复登记同名任务会覆盖对应的值。
    std::map<std::string, bufferlist> new_commit_list{{obj_name, bl}};
    // 这里只登记映射，不写日志正文或桶索引。
    op.omap_set(new_commit_list);

    bufferlist pool_bl;
    // 池信息由整份清单共享，每次登记都会重写该属性。
    encode(temp_data_pool, pool_bl);
    op.setxattr(TEMP_POOL_ATTR.c_str(), pool_bl);

    // 在同一次目标对象操作中创建清单、写键并设置池属性。
    auto ret = rgw_rados_operate(dpp, ioctx_logging, target_obj_name, std::move(op), y);
    // 目标清单写入报错时不再尝试登记全局键。
    if (ret < 0){
      ldpp_dout(dpp, 1) << "ERROR: failed to add logging object entry " << obj_name
                        << " to commit list object:" << target_obj_name
                        << ". ret = " << ret << dendl;
      return ret;
    }
  }

  bufferlist empty_bl;
  // 全局扫描只读取键，因此无需复制目标清单内的任务数据。
  std::map<std::string, bufferlist> new_commit_list{{target_obj_name, empty_bl}};

  librados::ObjectWriteOperation op;
  // 首次登记可创建全局对象，已有对象中的其他清单名保留。
  op.create(false);
  op.omap_set(new_commit_list);

  // 这次写入与目标清单写入分属两个对象，不能一起回滚。
  auto ret = rgw_rados_operate(dpp, ioctx_logging, COMMIT_LIST_OBJECT_NAME,
                               std::move(op), y);
  // 失败时先前写入仍在，若此前没有全局键，扫描器可能找不到任务。
  if (ret < 0) {
    ldpp_dout(dpp, 1) << "ERROR: failed to add entry " << target_obj_name
                      << " to global bucket logging list object: "
                      << COMMIT_LIST_OBJECT_NAME << ". ret = " << ret << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20) << "INFO: added entry " << target_obj_name
                     << " to global bucket logging object: "
                     << COMMIT_LIST_OBJECT_NAME << dendl;
  // 至此完成入队，后台尚需按目标名提交日志对象。
  return 0;
}

int list_pending_commit_objects(const DoutPrefixProvider* dpp,
                                rgw::sal::RadosStore* store,
                                const rgw::sal::Bucket* log_bucket,
                                const std::string& prefix,
                                std::set<std::string>& entries,
                                optional_yield y) {

  auto& ioctx_logging = store->getRados()->get_logging_pool_ctx();
  std::string target_obj_name = get_commit_list_name (log_bucket, prefix);

  entries.clear();

  constexpr auto max_chunk = 1024U;
  std::string start_after;
  bool more = true;
  int rval;
  while (more) {
    librados::ObjectReadOperation op;
    std::set <std::string> entries_chunk;
    op.omap_get_keys2(start_after, max_chunk, &entries_chunk, &more, &rval);
    const auto ret = rgw_rados_operate(dpp, ioctx_logging, target_obj_name,
                                       std::move(op), nullptr, y);
    if (ret == -ENOENT) {
      // log commit list object was not created - nothing to do
      return 0;
    }
    if (ret < 0) {
      // TODO: do we need to check on rval as well as ret?
      ldpp_dout(dpp, 1) << "ERROR: failed to read logging commit list "
                        <<  target_obj_name << " ret: " << ret << dendl;
      return ret;
    }
    entries.merge(entries_chunk);
    if (more) {
      start_after = *entries.rbegin();
    }
  }
  return 0;
}

// 由一个工作线程调度全局续租、各目标清单扫描和单条日志提交。
class BucketLoggingManager : public DoutPrefixProvider {
  // 定时器和工作守卫共用管理器的执行器类型。
  using Executor = boost::asio::io_context::executor_type;
  // 停止方写入、两个扫描循环读取的退出标志，字段本身没有原子同步。
  bool m_shutdown = false;
  // 正常每十秒重新发现目标清单并为已持有的锁续租。
  static constexpr auto m_log_commits_update_period = std::chrono::milliseconds(10000); // 10s
  // 全局轮询和出错重试的等待间隔为一秒，停机等待也以此为基准。
  static constexpr auto m_log_commits_update_retry = std::chrono::milliseconds(1000); // 1s
  // 单份清单空闲时让出五秒，避免反复读取空对象。
  static constexpr auto m_log_commits_idle_sleep = std::chrono::milliseconds(5000); // 5s
  // 独占租约为九个刷新周期，停止续租后其他网关可在过期后接管。
  const utime_t m_failover_time = utime_t(m_log_commits_update_period*9); // 90s
  // 借用网关上下文生成锁凭据并向条目协程提供配置。
  CephContext* const m_cct;
  // 随机锁凭据的长度按字符计。
  static constexpr auto COOKIE_LEN = 16;
  // 同一管理器在加锁、校验和解锁时使用同一个随机值。
  const std::string m_lock_cookie;
  // 各网关使用同一锁名竞争，锁的粒度是单个目标清单对象。
  const std::string m_lock_name = "bl_mgr_lock";
  // 承载后台扫描、定时器和异步存储操作的恢复点。
  boost::asio::io_context m_io_context;
  // 暂时没有可执行工作时仍保持事件循环，停机时撤销。
  boost::asio::executor_work_guard<Executor> m_work_guard;
  // 唯一调用事件循环的线程，多个协程可在等待存储操作时交错。
  std::thread m_worker;
  // 借用初始化传入的站点配置，本实现未用它计算刷新周期。
  const SiteConfig& m_site;
  // 借用存储驱动加载目标桶和访问日志池，后台运行期间需保持有效。
  rgw::sal::RadosStore* const m_rados_store;

private:

  // 条目处理通过该上下文取得网关配置。
  CephContext *get_cct() const override { return m_cct; }

  unsigned get_subsys() const override { return dout_subsys; }

  std::ostream& gen_prefix(std::ostream& out) const override {
    return out << "rgw bucket_logging: ";
  }

  // 按生成清单名时的前三个分隔符还原目标桶和前缀。
  int parse_list_name(std::string list_obj_name, std::string &tenant_name,
                      std::string &bucket_name, std::string &bucket_id,
                      std::string &prefix) {
    // <tenant_name>/<bucket_name>/<bucket_id>/<prefix>
    size_t pstart = 0, pend = 0;
    // 第一段允许为空以容纳无租户的桶，但分隔符必须存在。
    pend =list_obj_name.find('/');
    if (pend == std::string::npos) {
      return -EINVAL;
    }
    tenant_name = list_obj_name.substr(pstart, pend);

    // 从租户之后开始查找桶名的结束位置。
    pstart = pend + 1;
    pend =list_obj_name.find('/', pstart);
    // 缺少第二个分隔符时无法确定桶实例字段。
    if (pend == std::string::npos) {
      return -EINVAL;
    }
    bucket_name = list_obj_name.substr(pstart, pend - pstart);
    // 不允许对空桶名发起加载。
    if (bucket_name.empty()) {
    return -EINVAL;
    }

    // 第三个分隔符将实例标识与可能含斜杠的前缀隔开。
    pstart = pend + 1;
    pend =list_obj_name.find('/', pstart);
    // 即使前缀为空也必须有这个分隔符。
    if (pend == std::string::npos) {
      return -EINVAL;
    }
    bucket_id = list_obj_name.substr(pstart, pend - pstart);
    // 缺少实例标识时拒绝按名字误找同名新桶。
    if (bucket_id.empty()) {
      return -EINVAL;
    }
    // 保留剩余全部字符，包括嵌套路径和空前缀。
    prefix = list_obj_name.substr(pend + 1);

  /*
    //TODO: Fix this
    std::regex pattern(R"(([^/]+)/([^/]+)/([^/]+)/(.*))");
    std::smatch matches;

    if (std::regex_match(list_obj_name, matches, pattern)) {
        tenant_name = matches[1].str();
        bucket_name = matches[2].str();
        bucket_id = matches[3].str();
        prefix = matches[4].str();
    } else {
        return -EINVAL;
    }
*/
    return 0;
  }

  // 分批读取全局对象的键，供本轮逐份尝试获取或续订租约。
  // read the list of commit lists from the global list object
  int read_global_logging_list(commit_list_t& commits, optional_yield y) {
    // 每次至多取一千零二十四个清单名，首批游标为空。
    constexpr auto max_chunk = 1024U;
    std::string start_after;
    bool more = true;
    int rval;
    // 只在对象存储报告还有键时继续向后扫描。
    while (more) {
      librados::ObjectReadOperation op;
      commit_list_t commits_chunk;
      // 只列清单名，具体任务需取得对应租约后再读。
      op.omap_get_keys2(start_after, max_chunk, &commits_chunk, &more, &rval);
      // 在日志池读取全局对象，等待本批键和续扫标志就绪。
      const auto ret = rgw_rados_operate(this, m_rados_store->getRados()->get_logging_pool_ctx(),
                                         COMMIT_LIST_OBJECT_NAME, std::move(op),
                                         nullptr, y);
      // 全局对象尚不存在时按成功结束扫描。
      if (ret == -ENOENT) {
        // global commit list object was not created - nothing to do
        return 0;
      }
      // 读取失败交给外层重试，本轮不会用残缺集合发起加锁。
      if (ret < 0) {
        // TODO: do we need to check on rval as well as ret?
        ldpp_dout(this, 5) << "ERROR: failed to read bucket logging global commit list. error: "
                           << ret << dendl;
        return ret;
      }
      // 将本批键并入有序集合。
      commits.merge(commits_chunk);
      // 下一批从已见最大键之后开始，跳过边界键。
      if (more) {
        start_after = *commits.rbegin();
      }
    }
    return 0;
  }

  // 让父协程等到本批所有子协程交还令牌后再读取共享结果。
  class tokens_waiter {
    // 统计仍持有令牌的任务数，计数变化在同一工作线程上串行执行。
    size_t pending_tokens = 0;
    // 借用管理器提供等待期间的日志上下文。
    DoutPrefixProvider* const dpp;
    // 保存挂起的父协程，由最后归还的令牌唤醒。
    ceph::async::yield_waiter<void> waiter;

  public:
    // 一个令牌对应一份在途工作，随子协程捕获对象销毁而归还。
    class token{
      // 指向本批等待器，移交后原令牌用空指针表示不再负责归还。
      tokens_waiter* tw;
    public:
      // 禁止复制，避免同一份工作被扣减两次。
      token(const token& other) = delete;
      // 移动只转交归还责任，不改变在途数。
      token(token&& other) : tw(other.tw) {
        other.tw = nullptr; // mark as moved
      }
      // 禁止赋值覆盖已有的归还责任。
      token& operator=(const token& other) = delete;
      // 派发前先记账，子协程即使立即结束也有对应计数。
      token(tokens_waiter* _tw) : tw(_tw) {
        ++tw->pending_tokens;
      }

      // 子协程正常返回或提前退出都由令牌析构结算。
      ~token() {
        // 已移交的临时令牌析构时无需再扣减。
        if (!tw) {
          return; // already moved
        }
        // 先扣除本任务，再判断本批是否已经全部结束。
        --tw->pending_tokens;
        // 仅最后一个令牌且父协程已挂起时才发送完成通知。
        if (tw->pending_tokens == 0 && tw->waiter) {
          // 唤醒表示本批已结束，条目是否成功另看成功键集合。
          tw->waiter.complete(boost::system::error_code{});
        }
      }
    };

    // 每批独立构造等待器，初始没有在途任务。
    tokens_waiter(DoutPrefixProvider* _dpp) : dpp(_dpp) {}
    // 等待器地址已由令牌保存，不能复制或替换等待状态。
    tokens_waiter(const tokens_waiter& other) = delete;
    tokens_waiter& operator=(const tokens_waiter& other) = delete;

    // 挂起当前清单的扫描协程，让条目协程继续运行。
    void async_wait(boost::asio::yield_context yield) {
      // 所有令牌可能已在派发期间归还，此时不会再有唤醒者。
      if (pending_tokens == 0) {
        return;
      }
      ldpp_dout(dpp, 20) << "INFO: tokens waiter is waiting on "
                         << pending_tokens << " tokens" << dendl;
      boost::system::error_code ec;
      // 注册等待并让出执行权，直至最后一个令牌完成通知。
      waiter.async_wait(yield[ec]);
      ldpp_dout(dpp, 20) << "INFO: tokens waiter finished waiting for all tokens" << dendl;
    }
  };

  // processing of a specific entry
  // return whether processing was successful (true) or not (false)
  // 调用方按整数状态判断，零表示已提交或已清理，负值表示保留任务。
  int process_entry(
      const ConfigProxy& conf,
      const std::string& entry,
      const std::string& temp_obj_name,
      const std::string& tenant_name,
      const std::string& bucket_name,
      const std::string& bucket_id,
      const std::string& prefix,
      const rgw_pool& obj_pool,
      bool& bucket_deleted,
      boost::asio::yield_context yield) {

    std::unique_ptr<rgw::sal::Bucket> log_bucket;
    // 按清单中的租户、桶名和实例标识查找原日志目标。
    rgw_bucket bucket = rgw_bucket{tenant_name, bucket_name, bucket_id};
    // 每条任务重新加载目标桶，以识别排队期间发生的桶删除。
    int ret = m_rados_store->load_bucket(this, bucket, &log_bucket, yield);
    // 只有明确不存在才走清理路径，其他读错不得触发临时数据删除。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(this, 1) << "ERROR: failed to load bucket : "
                         << bucket_name << " id : " << bucket_id
                         << ", error: " << ret << dendl;
      return ret;
    }
    // 目标实例仍在时使用最终日志名提交。
    if (ret == 0) {
      ldpp_dout(this, 20) << "INFO: loaded bucket : " << bucket_name
                          << ", id: "<< bucket_id << dendl;
      // 不请求上次提交名，并关闭异步入队，直接让驱动读取临时数据并写日志对象头。
      ret = log_bucket->commit_logging_object(entry, yield, this, prefix,
                                              nullptr, false);
      // 提交失败时由父协程保留此键，后续扫描可再次遇到它。
      if (ret < 0) {
        ldpp_dout(this, 1) << "ERROR: failed to commit logging object : "
                            << entry << " , error: " << ret << dendl;
        return ret;
      }
      ldpp_dout(this, 20) << "INFO: committed logging object : " << entry
                          << " to bucket " << bucket_name
                          << ", id: "<< bucket_id << dendl;
      // 驱动返回成功后才允许父协程将该键列入删除集合。
      return 0;
    }
    // The log bucket has been deleted. Clean up pending objects.
    // This is done because the bucket_deletion_cleanup only removes
    // the current temp log objects.
    // 将目标实例消失告知父协程，由它决定能否删除整份清单。
    bucket_deleted = true;
    ldpp_dout(this, 20) << "INFO: log bucket : " << bucket_name
                        << " no longer exists. Removing pending logging object "
                        << temp_obj_name << " from pool " << obj_pool
                        << dendl;
    // 桶元数据已不可用，改用清单属性中的池和条目值中的临时对象名删除。
    ret = rgw_delete_system_obj(this, m_rados_store->svc()->sysobj, obj_pool,
                                temp_obj_name, nullptr, yield);
    // 临时对象已经不存在也算清理完成，其他错误阻止本轮整表删除。
    if (ret < 0 && ret != -ENOENT) {
      ldpp_dout(this, 1) << "ERROR: failed to delete pending logging object : "
                         << temp_obj_name << " in pool " << obj_pool
                         << " for deleted log bucket : " << bucket_name
                         << " . ret = "<< ret << dendl;
      return ret;
    }
    ldpp_dout(this, 20) << "INFO: Deleted pending logging object "
                        << temp_obj_name << " from pool " << obj_pool
                        << " for deleted log bucket : " << bucket_name
                        << dendl;
    return 0;
  }

  // 使用单调时钟挂起当前协程，工作线程可继续处理其他清单。
  void async_sleep(boost::asio::yield_context yield, const std::chrono::milliseconds& duration) {
    using Clock = ceph::coarse_mono_clock;
    using Timer = boost::asio::basic_waitable_timer<Clock,
        boost::asio::wait_traits<Clock>, Executor>;
    // 把本次等待注册到管理器的事件循环。
    Timer timer(m_io_context);
    // 相对时长按毫秒传入，独立于全局刷新使用的实时时钟。
    timer.expires_after(duration);
    boost::system::error_code ec;
    // 等待错误写入错误码，恢复后由调用循环决定下一步。
    timer.async_wait(yield[ec]);
    // 定时器出错仅记录，不在此处重排或终止扫描。
    if (ec) {
      ldpp_dout(this, 10) << "ERROR: async_sleep failed with error: "
                         << ec.message() << dendl;
    }
  }

  // 清单处理退出后尝试提前释放租约，减少其他网关接管的等待时间。
  // unlock (lose ownership) list object
  int unlock_list_object(librados::IoCtx& rados_ioctx,
                         const std::string& list_obj_name,
                         boost::asio::yield_context yield) {

    librados::ObjectWriteOperation op;
    // 要求对象仍存在，避免为了解锁重新创建已删清单。
    op.assert_exists();
    // 携带本管理器的凭据释放该对象上的命名锁。
    rados::cls::lock::unlock(&op, m_lock_name, m_lock_cookie);
    // 将存在性检查和解锁放入同一次对象操作。
    const auto ret = rgw_rados_operate(this, rados_ioctx, list_obj_name,
                                       std::move(op), yield);
    // 对象或锁已不存在时没有需要继续释放的租约。
    if (ret == -ENOENT) {
      ldpp_dout(this, 20) << "INFO: log commit list: " << list_obj_name
                          << " was removed. Nothing to unlock." << dendl;
      return 0;
    }
    // 对于忙错误也结束本次解锁，不强制夺取其他持有者的锁。
    if (ret == -EBUSY) {
      ldpp_dout(this, 20) << "INFO: log commit list: " << list_obj_name
                          << " already owned by another RGW. No need to unlock."
                          << dendl;
      return 0;
    }
    // 其他错误交由外层记录，未续租的锁仍可过期。
    return ret;
  }

  // 先删除已失去目标桶的清单对象，再从全局对象移除发现入口。
  int remove_commit_list(librados::IoCtx& rados_ioctx,
                         const std::string& commit_list_name,
                         optional_yield y) {
    {
      librados::ObjectWriteOperation op;
      // 删除整份清单前再次验证独占锁，避免旧持有者删除已被接管的对象。
      rados::cls::lock::assert_locked(&op, m_lock_name,
                                      ClsLockType::EXCLUSIVE,
                                      m_lock_cookie,
                                      "" /*no tag*/);
      // 锁断言和删除同批执行，期间没有客户端往返间隙。
      op.remove();
      auto ret = rgw_rados_operate(this, rados_ioctx, commit_list_name, std::move(op), y);
      // 清单已不存在仍需清全局键，其他错误保留全局入口。
      if (ret < 0 && ret != -ENOENT) {
        ldpp_dout(this, 1) << "ERROR: failed to remove bucket logging commit list :"
                           << commit_list_name << ". ret = " << ret << dendl;
        return ret;
      }
    }

    librados::ObjectWriteOperation op;
    // 按清单名定点移除全局映射，其他目标不受影响。
    op.omap_rm_keys({commit_list_name});
    // 全局对象单独写入，前一步的清单锁不覆盖该对象。
    auto ret = rgw_rados_operate(this, rados_ioctx, COMMIT_LIST_OBJECT_NAME,
                                 std::move(op), y);
    // 失败可能留下指向已删除清单的全局键，此处不重建清单。
    if (ret < 0) {
      ldpp_dout(this, 1) << "ERROR: failed to remove entry " << commit_list_name
                         << " from the global bucket logging list : "
                         << COMMIT_LIST_OBJECT_NAME << ". ret = " << ret << dendl;
      return ret;
    }
    ldpp_dout(this, 20) << "INFO: removed entry " << commit_list_name
                        << " from the global bucket logging list : "
                        << COMMIT_LIST_OBJECT_NAME << dendl;

    return 0;
  }

  // 持有租约期间反复读取首批任务，靠删除成功键推进。
  // processing of a specific target list
  void process_commit_list(librados::IoCtx& rados_ioctx,
                           const std::string& list_obj_name,
                           boost::asio::yield_context yield) {
    // 首轮立即读取，后续按上轮完成情况决定是否休眠。
    auto is_idle = false;
    // 发现目标实例消失后跨轮保留这个标志。
    auto bucket_deleted = false;
    // 本轮任一任务失败都会阻止删除整份清单。
    auto skip_bucket_deletion = false;
    const std::string start_marker;

    std::string tenant_name, bucket_name, bucket_id, prefix;
    // 一次解析出原桶实例和日志前缀，供各轮复用。
    int ret = parse_list_name(list_obj_name, tenant_name, bucket_name,
                              bucket_id, prefix);
    // 无法还原目标时退出，由外层尝试解锁。
    if (ret) {
      ldpp_dout(this, 1) << "ERROR: commit list name: " << list_obj_name
                          << " is invalid. Processing will stop." << dendl;
      return;
    }
    ldpp_dout(this, 20) << "INFO: parse commit list name: " << list_obj_name
                        << ", bucket_name: " << bucket_name
                        << ", bucket_id: " << bucket_id
                        << ", tenant_name: " << tenant_name
                        << ", prefix: " << prefix << dendl;

    // 在轮次边界检查停止请求，本轮派发的任务仍需收尾。
    while (!m_shutdown) {
      // if the list was empty the last time, sleep for idle timeout
      // 空闲时让出执行权，避免频繁读取空对象。
      if (is_idle) {
        async_sleep(yield, m_log_commits_idle_sleep);
      }

      // Get the entries in the list after locking it
      // 本轮默认空闲，条目协程完成时会重新赋值。
      is_idle = true;
      // 上轮失败只阻止上轮删除，本轮重新判断。
      skip_bucket_deletion = false;
      // 本批键是最终日志名，值为对应的临时对象名。
      std::map<std::string, bufferlist> entries;
      // 从清单属性取回本批清理所需的池。
      rgw_pool temp_data_pool;
      auto total_entries = 0U;
      {
        librados::ObjectReadOperation op;
        // 要求目标仍存在，避免继续处理已删除的清单。
        op.assert_exists();
        bufferlist obl;
        int rval;
        bufferlist pool_obl;
        int pool_rval;
        // 每轮从空游标开始，最多取一千零二十四个键值对。
        constexpr auto max_chunk = 1024U;
        std::string start_after;
        bool more = true;
        // 同批校验独占租约，防止接管后旧持有者再读出新任务。
        rados::cls::lock::assert_locked(&op, m_lock_name,
                                        ClsLockType::EXCLUSIVE,
                                        m_lock_cookie,
                                        "" /*no tag*/);
        // 每轮只取首批，不使用返回的更多标志翻页。
        op.omap_get_vals2(start_after, max_chunk, &entries, &more, &rval);
        // 同时读取临时池属性，供目标桶删除后定位数据。
        op.getxattr(TEMP_POOL_ATTR.c_str(), &pool_obl, &pool_rval);
        // check ownership and list entries in one batch
        // 等待锁断言、清单内容和池属性的组合操作完成。
        auto ret = rgw_rados_operate(this, rados_ioctx, list_obj_name,
                                     std::move(op), nullptr, yield);
        // 清单已消失，退出并交给外层回收本地记录。
        if (ret == -ENOENT) {
          // list object was deleted
          ldpp_dout(this, 20) << "INFO: object: " << list_obj_name
                              << " was removed. Processing will stop" << dendl;
          return;
        }
        // 已失去处理权时停止派发，让接管者继续。
        if (ret == -EBUSY) {
          ldpp_dout(this, 10) << "WARNING: commit list : " << list_obj_name
                              << " ownership moved to another daemon. Processing will stop"
                              << dendl;
          return;
        }
        // 其他整批错误保留空闲状态，下一轮休眠后重试。
        if (ret < 0) {
          ldpp_dout(this, 10) << "WARNING: failed to get list of entries in "
                              << "and/or lock object: " << list_obj_name
                              << ". error: " << ret << " (will retry)" << dendl;
          continue;
        }
        // 池属性子操作失败时退出，不能猜测清理位置。
        if(pool_rval < 0) {
          ldpp_dout(this, 10) << "WARNING: failed to get pool information"
                              << "from commit list: " << list_obj_name << dendl;
          return;
        }
        // Get temp logging object pool information - this is required for
        // deleting the objects when the log bucket is deleted.
        try {
          auto p = pool_obl.cbegin();
          // 按入队格式还原临时池标识。
          decode(temp_data_pool, p);
        // 属性损坏时停止处理以免误删其他池的数据。
        } catch (buffer::error& err) {
          ldpp_dout(this, 1) << "ERROR:  failed to get pool information from object: "
                             << list_obj_name << dendl;
          return;
        }
      }
      // 此数只表示当前批次的大小。
      total_entries = entries.size();
      // 空清单没有条目协程探测目标桶，需主动检查原实例。
      if (total_entries == 0) {
        // nothing in the list object
        // Delete the list object if the bucket has been deleted
        std::unique_ptr<rgw::sal::Bucket> log_bucket;
        rgw_bucket bucket = rgw_bucket{tenant_name, bucket_name, bucket_id};
        // 按实例加载，避免同名重建的桶掩盖旧实例消失。
        int ret = m_rados_store->load_bucket(this, bucket, &log_bucket, yield);
        // 仅明确不存在时才置删除标志，其他读取错误不在此置位。
        if (ret == -ENOENT) {
          ldpp_dout(this, 20) << "ERROR: failed to load bucket : "
                              << bucket_name << ", id : " << bucket_id
                              << ", error: " << ret << dendl;
          bucket_deleted = true;
        }
      } else {
      // log when not idle
        ldpp_dout(this, 20) << "INFO: found: " << total_entries
                            << " entries in commit list: " << list_obj_name
                            << dendl;
      }
      // 停止标志只能阻止后续派发，不能撤回已启动的协程。
      auto stop_processing = false;
      // 成功键先在内存汇集，待本批结束后统一删除。
      std::set<std::string> remove_entries;
      // 父协程保留等待器和本批结果，直到子协程交还令牌。
      tokens_waiter tw(this);
      // 按键顺序派发，各任务可按不同顺序完成。
      for (auto const& [key, val] : entries) {
        // 派发期间若已观察到失败则跳过剩余任务。
        if (stop_processing) {
          break;
        }
        // 取出原始临时对象名，清理时无需再从桶信息推算。
        std::string temp_obj_name = val.to_str();

        ldpp_dout(this, 20) << "INFO: processing entry: " << key
                            << ", value : " << temp_obj_name << dendl;

        // 启动前先增加在途数，随后将令牌移入子协程。
        tokens_waiter::token token(&tw);
        // 每条任务复制键、临时对象名和池，按引用共享本批结果。
        boost::asio::spawn(yield, std::allocator_arg, make_stack_allocator(),
          [this, &is_idle, &list_obj_name, &remove_entries, &stop_processing,
           &tenant_name, &bucket_name, &bucket_id, &prefix, token = std::move(token),
           key, temp_obj_name, temp_data_pool, &bucket_deleted , &skip_bucket_deletion]
           (boost::asio::yield_context yield) {
            // 目标仍在则提交日志，已删除则清理临时数据。
            auto result =
                process_entry(this->get_cct()->_conf, key, temp_obj_name, tenant_name,
                              bucket_name, bucket_id, prefix, temp_data_pool,
                              bucket_deleted, yield);
            // 两种路径都以零表示可以移除此任务。
            if (result == 0) {
              ldpp_dout(this, 20) << "INFO: processing of entry: " << key
                                  << " from: " << list_obj_name
                                  << " was successful." << dendl;
              // 先记下成功键，此时持久清单仍可能包含它。
              remove_entries.insert(key);
              // 成功取消空闲等待，最终状态取决于最后改写它的协程。
              is_idle = false;
              return;
            } else {
              // 失败设为空闲，其他在途任务仍可能改写该值。
              is_idle = true;
              // Don't delete the bucket if we couldn't process the entry
              // and the bucket has been deleted
              // 任一清理失败都禁止整表删除，其他任务成功也不会撤销此标记。
              skip_bucket_deletion = true;
              ldpp_dout(this, 20) << "INFO: failed to process entry: " << key
                                  << " from: " << list_obj_name << dendl;
            }
            // 失败键不进删除集合，并通知父协程停止继续派发。
            stop_processing = true;
        }, [] (std::exception_ptr eptr) {
          // 异常沿事件循环传播，不转成条目失败码。
          if (eptr) std::rethrow_exception(eptr);
        });
      }

      // 非空批次可能仍有子协程持有局部引用。
      if (!entries.empty()) {
        // wait for all pending work to finish
        // 等全部令牌归还后再根据共享结果决定删除范围。
        tw.async_wait(yield);
      }

      // 桶已删且本轮没有失败就删整份清单，此处未检查是否还有下一批。
      if (bucket_deleted && !skip_bucket_deletion) {
        // 删除时再验锁，随后移除全局登记。
        ret = remove_commit_list(rados_ioctx, list_obj_name, yield);
        // 任一步失败都结束扫描，不回滚已经完成的删除。
        if (ret < 0) {
          ldpp_dout(this, 1) << "ERROR: failed to remove bucket logging commit list :"
                              << list_obj_name << ". ret = " << ret << dendl;
          return;
        }
        ldpp_dout(this, 10) << "INFO: bucket :" << bucket_name
                            << ". was removed. processing will stop" << dendl;
        return;
      }
      // delete all processed entries from list
      // 有成功键才批量删除，失败键和未派发键留待重扫。
      if (!remove_entries.empty()) {
        // Delete the entries even if the lock no longer belongs
        // to this instance as we have processed the entries.
        librados::ObjectWriteOperation op;
        // 这里不再断言持锁，租约转移后也会尝试删除已处理键。
        op.omap_rm_keys(remove_entries);
        // 清单删键与日志对象提交是两次独立写入。
        auto ret = rgw_rados_operate(this, rados_ioctx, list_obj_name, std::move(op), yield);
        // 清单已消失时不再开启下一轮。
        if (ret == -ENOENT) {
          // list was deleted
          ldpp_dout(this, 10) << "INFO: commit list " << list_obj_name
                              << ". was removed. processing will stop" << dendl;
          return;
        }
        // 删键报错后退出，仍留在清单中的成功任务可能再次被处理。
        if (ret < 0) {
          ldpp_dout(this, 1) << "ERROR: failed to remove entries from commit list: "
                             << list_obj_name << ". error: " << ret
                             << ". This could cause some log records to be lost."
                             << dendl;
          return;
        } else {
          ldpp_dout(this, 20) << "INFO: removed entries from commit list: "
                              << list_obj_name << dendl;
        }
      }
    }
    ldpp_dout(this, 5) << "INFO: BucketLogging manager stopped processing : "
                       << list_obj_name << dendl;
  }

  // 全局协程发现清单、竞争或续订租约，并回收退出的处理协程。
  // process all commit log objects
  // find which of the commit log objects is owned by this daemon and process it
  void process_global_logging_list(boost::asio::yield_context yield) {
    // 读取或加锁出错后置位，后续成功没有清除此标志。
    auto has_error = false;
    // 仅全局协程维护本地派发集合，防止每次续租都重复启动。
    std::unordered_set<std::string> owned_commit_logs;
    // 从协程开始执行时才计数，不包含刚排队尚未启动的任务。
    std::atomic<size_t> processed_list_count = 0;

    // 各处理协程交回已退出的清单名，由全局协程统一撤销派发记录。
    std::vector<std::string> commit_list_gc;
    // 进程内互斥锁只保护回收名单，跨网关所有权由对象锁决定。
    std::mutex commit_list_gc_lock;
    // 全局登记和各目标清单都位于日志池。
    auto& rados_ioctx = m_rados_store->getRados()->get_logging_pool_ctx();
    // 零时刻允许首次扫描立即开始。
    auto next_check_time = ceph::coarse_real_clock::zero();
    // 收到停止请求后离开扫描循环，转入等待在途任务退出的阶段。
    while (!m_shutdown) {
      // check if log commit list needs to be refreshed
      // 到期后按当前实时时间安排下一次常规刷新。
      if (ceph::coarse_real_clock::now() > next_check_time) {
        next_check_time = ceph::coarse_real_clock::now() + m_log_commits_update_period;
        const auto tp = ceph::coarse_real_time::clock::to_time_t(next_check_time);
        ldpp_dout(this, 20) << "INFO: processing global logging commit list. next "
                            << "processing will happen at: " << std::ctime(&tp)
                            << dendl;
      } else {
        // short sleep duration to prevent busy wait when refreshing list
        // or retrying after error
        ldpp_dout(this, 20) << "INFO: processing global logging commit list. Sleep now." << dendl;
        // 未到期先短暂挂起，让其他清单协程运行。
        async_sleep(yield, m_log_commits_update_retry);
        // 无错误时只重查时钟，出错后短暂等待即重新扫描。
        if (!has_error) {
          // in case of error we will retry
          continue;
        }
      }

      // 每轮重新收集全局键，本地派发集合则跨轮保留。
      std::set<std::string> commit_lists;
      // 全局键仅提供候选目标，处理权仍需逐一竞争。
      auto ret = read_global_logging_list(commit_lists, yield);
      // 全局读取失败时丢弃本轮部分结果，下一轮走短间隔重试。
      if (ret < 0) {
        has_error = true;
        ldpp_dout(this, 1) << "ERROR: failed to read global logging list. Retry. ret:"
                           << ret << dendl;
        continue;
      }

      // 每份清单独立竞争，一个目标忙不阻塞其他目标。
      for (const auto& list_obj_name : commit_lists) {
        // try to lock the object to check if it is owned by this rgw
        // or if ownership needs to be taken
        ldpp_dout(this, 20) << "INFO: processing commit list: " << list_obj_name
                            << dendl;
        librados::ObjectWriteOperation op;
        // 全局键可能滞后于清单删除，禁止加锁时重建对象。
        op.assert_exists();
        // 同一凭据允许续租，其他网关需等待解锁或租约过期。
        rados::cls::lock::lock(&op, m_lock_name, ClsLockType::EXCLUSIVE,
                               m_lock_cookie, "" /*no tag*/,
                               "" /*no description*/, m_failover_time,
                               LOCK_FLAG_MAY_RENEW);

        // 在目标对象上一起检查存在性并申请独占锁。
        ret = rgw_rados_operate(this, rados_ioctx, list_obj_name, std::move(op), yield);
        // 竞争失败跳过该目标，旧协程靠下次读取时的锁校验发现失权。
        if (ret == -EBUSY) {
          // lock is already taken by another RGW
          ldpp_dout(this, 20) << "INFO: commit list: " << list_obj_name
                              << " owned (locked) by another daemon" << dendl;
          // if the list was owned by this RGW, processing should be stopped, would be deleted from list afterwards
          continue;
        }
        // 对象消失时只跳过，不在这里清理残留全局键。
        if (ret == -ENOENT) {
          // commit list is deleted - processing will stop the next time we try to read from it
          ldpp_dout(this, 20) << "INFO: commit list: " << list_obj_name
                              << " should not be locked - already deleted" << dendl;
          continue;
        }
        // 其他错误触发短间隔重扫，本轮继续处理其余目标。
        if (ret < 0) {
          // failed to lock for another reason, continue to process other lists
          ldpp_dout(this, 10) << "ERROR: failed to lock commit list: "
                              << list_obj_name << ". error: " << ret << dendl;
          has_error = true;
          continue;
        }
        // add the commit list to the list of owned commit_logs
        // 只有首次插入本地集合才启动协程，续租时复用在途任务。
        if (owned_commit_logs.insert(list_obj_name).second) {
          ldpp_dout(this, 20) << "INFO: " << list_obj_name << " now owned (locked) by this daemon" << dendl;
          // start processing this list
          // 为该清单创建独立串行执行环境，复制名称并借用全局回收状态。
          boost::asio::spawn(make_strand(m_io_context), std::allocator_arg, make_stack_allocator(),
                             [this, &commit_list_gc, &commit_list_gc_lock, &rados_ioctx,
                             list_obj_name, &processed_list_count](boost::asio::yield_context yield) {
            // 开始执行后才计入在途数，解锁阶段也计在内。
            ++processed_list_count;
            // 持续扫描直至停机、目标消失、失权或遇到终止性错误。
            process_commit_list(rados_ioctx, list_obj_name, yield);
            // if list processing ended, it means that the list object was removed or not owned anymore
            // 扫描返回后尝试主动交还租约，减少其他网关的接管等待。
            const auto ret = unlock_list_object(rados_ioctx, list_obj_name, yield);
            // 解锁失败也继续本地回收，未续订的租约仍可过期。
            if (ret < 0) {
              ldpp_dout(this, 15) << "WARNING: failed to unlock commit list: "
                                  << list_obj_name << " with error: " << ret
                                  << " (ownership would still move if not renewed)"
                                  << dendl;
            } else {
              ldpp_dout(this, 20) << "INFO: commit list: " << list_obj_name
                                  << " not locked (ownership can move)" << dendl;
            }
            // mark it for deletion
            // 与全局消费方共用同一把锁，避免清空名单时漏掉新名称。
            std::lock_guard lock_guard(commit_list_gc_lock);
            // 这里只交回本地记录，不删除日志池中的全局键。
            commit_list_gc.push_back(list_obj_name);
            // 名称入队后才减少计数，离开作用域即释放互斥锁。
            --processed_list_count;
            ldpp_dout(this, 20) << "INFO: " << list_obj_name << " marked for removal" << dendl;
          }, [this, list_obj_name] (std::exception_ptr eptr) {
            ldpp_dout(this, 10) << "ERROR: " << list_obj_name << " processing failed" << dendl;
            // 异常继续向工作线程传播，正常回收路径可能尚未执行。
            if (eptr) std::rethrow_exception(eptr);
          });
        // 本地已有任务时仅续租，不再派发。
        } else {
          ldpp_dout(this, 20) << "INFO: " << list_obj_name << " ownership (lock) renewed" << dendl;
        }
      }
      // erase all list objects that were deleted
      {
        // 持锁消费退出名单，临界区内不等待存储操作。
        std::lock_guard lock_guard(commit_list_gc_lock);
        // 逐一撤销派发记录，下一轮取得租约后可重新启动。
        std::for_each(commit_list_gc.begin(), commit_list_gc.end(), [this, &owned_commit_logs](const std::string& list_obj_name) {
          owned_commit_logs.erase(list_obj_name);
          ldpp_dout(this, 20) << "INFO: commit list object: " << list_obj_name << " was removed" << dendl;
        });
        // 在同一临界区清空已消费名单，随后释放锁。
        commit_list_gc.clear();
      }
    }
    // 停止扫描后等待已启动协程交回借用的状态。
    while (processed_list_count > 0) {
      ldpp_dout(this, 20) << "INFO: BucketLogging manager stopped. "
                          << processed_list_count
                          << " commit lists are still being processed" << dendl;
      // 轮询期间让事件循环继续推进各清单的收尾。
      async_sleep(yield, m_log_commits_update_retry);
    }
    ldpp_dout(this, 5) << "INFO: BucketLogging manager stopped. Done processing all commit lists" << dendl;
  }

public:

  // 析构自身不停止线程，关闭入口需先调用停止流程。
  ~BucketLoggingManager() {
  }

  // 先请求自然退出，等待超时后尝试强停事件循环。
  void stop() {
    ldpp_dout(this, 5) << "INFO: BucketLogging manager received stop signal. shutting down..." << dendl;
    // 请求全局和目标扫描在下一次检查时退出。
    m_shutdown = true;
    // 撤销保活，允许事件循环在剩余工作结束后返回。
    m_work_guard.reset();
    // 只有线程仍可汇合时才发起等待。
    if (m_worker.joinable()) {
      // try graceful shutdown first
      // 将阻塞等待交给异步任务，使停止方能够检查超时。
      auto future = std::async(std::launch::async, [this]() {m_worker.join();});
      // 两个重试间隔即两秒，超时只表示异步等待尚未就绪。
      if (future.wait_for(m_log_commits_update_retry*2) == std::future_status::timeout) {
        // force stop if graceful shutdown takes too long
        // 事件循环尚未停止时才请求强停。
        if (!m_io_context.stopped()) {
          ldpp_dout(this, 5) << "INFO: force shutdown of BucketLogging Manager" << dendl;
          // 强停不保证各清单都能走完主动解锁路径。
          m_io_context.stop();
        }
        // 超时不会取消前面的异步等待，此处可能与其同时等待同一线程。
        m_worker.join();
      }
    }
    ldpp_dout(this, 5) << "INFO: BucketLogging manager shutdown complete" << dendl;
  }

  // 先安排全局扫描协程，再启动运行事件循环的线程。
  void init() {
    // 全局扫描使用自己的串行执行环境。
    boost::asio::spawn(make_strand(m_io_context), std::allocator_arg, make_stack_allocator(),
        [this](boost::asio::yield_context yield) {
          // 由全局清单发现待处理目标，初始化不等待首轮扫描。
          process_global_logging_list(yield);
        }, [] (std::exception_ptr eptr) {
          // 扫描异常向运行事件循环的线程传播。
          if (eptr) std::rethrow_exception(eptr);
        });
    // start the worker threads to do the actual list processing
    // 专用线程推进所有协程，调用方无需运行事件循环。
    m_worker = std::thread([this]() {
      ceph_pthread_setname("bucket-logging-worker");
      try {
        ldpp_dout(this, 20) << "INFO: bucket logging worker started" << dendl;
        // 正常情况下在保活撤销且工作耗尽后返回。
        m_io_context.run();
        ldpp_dout(this, 20) << "INFO: bucket logging worker ended" << dendl;
      // 异常记录后重新抛出，此处不重启工作线程。
      } catch (const std::exception& err) {
        ldpp_dout(this, 10) << "ERROR: bucket logging worker failed with error: "
                           << err.what() << dendl;
        throw err;
      }
    });
    ldpp_dout(this, 10) << "INFO: started bucket logging manager" << dendl;
  }

  // 构造时准备租约身份和执行环境，启动线程留给初始化步骤。
  BucketLoggingManager(CephContext* _cct, rgw::sal::RadosStore* store, const SiteConfig& site) :
    m_cct(_cct),
    // 每个管理器生成一次凭据，后续刷新沿用以识别原持有者。
    m_lock_cookie(gen_rand_alphanumeric(m_cct, COOKIE_LEN)),
    // 在线程启动前即保留工作守卫，直到停止时撤销。
    m_work_guard(boost::asio::make_work_guard(m_io_context)),
    m_site(site),
    m_rados_store(store)
    {
      ldpp_dout(this, 5) << "INFO: BucketLoggingManager() constructor" << dendl;
    }
};

// 进程内管理器由初始化和关闭入口共同管理。
std::unique_ptr<BucketLoggingManager> s_manager;

// 存储驱动启用桶日志后台线程时调用，返回是否启动了新实例。
bool init(const DoutPrefixProvider* dpp, rgw::sal::RadosStore* store,
          const SiteConfig& site) {
  // 已存在实例时保留原线程并拒绝重复创建。
  if (s_manager) {
    ldpp_dout(dpp, 1) << "ERROR: failed to init BucketLogging manager: already exists" << dendl;
    return false;
  }
  // TODO: take conf from CephContext
  ldpp_dout(dpp, 1) << "INFO: initialising BucketLogging manager" << dendl;
  // 借用驱动和站点配置，由全局指针持有管理器。
  s_manager = std::make_unique<BucketLoggingManager>(dpp->get_cct(), store, site);
  // 启动成功不代表已经取得任何清单的租约。
  s_manager->init();
  return true;
}

// 在释放存储驱动前停止桶日志后台工作。
void shutdown() {
  // 未初始化或已经关闭时无需再停线程。
  if (!s_manager) return;
  // 先请求停止并等待工作线程退出。
  s_manager->stop();
  // 最后释放管理器和事件循环。
  s_manager.reset();
}

} // namespace rgw::bucket_logging
