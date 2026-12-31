#pragma once
#include <chrono>
#include <shared_mutex> // for std::shared_lock
#include <thread>
#include <condition_variable>
#include "rgw_common.h"

// 同一限流键内按四种操作保存余额，列表和删除可按配置退回普通读写。
enum class OpType { Read, Write, List, Delete };


// 一个账户、用户或桶对应一份余额，所有操作共用补充时间。
class RateLimiterEntry {
public:
  /*
    fixed_point_rgw_ratelimit is important to preserve the precision of the token calculation
    for example: a user have a limit of single op per minute, the user will consume its single token and then will send another request, 1s after it.
    in that case, without this method, the user will get 0 tokens although it should get 0.016 tokens.
    using this method it will add 16 tokens to the user, and the user will have 16 tokens, each time rgw will do comparison rgw will divide by fixed_point_rgw_ratelimit, so the user will be blocked anyway until it has enough tokens.
  */
  // 每个完整令牌记作一千个内部单位，余额可保留小数部分。
  static constexpr int64_t fixed_point_rgw_ratelimit = 1000;

  // Compute the seconds needed to replenish `needed` tokens when tokens
  // replenish at `limit` units per `interval` seconds. All three parameters
  // are in fixed-point-scaled units (multiply user-visible token counts by
  // fixed_point_rgw_ratelimit before passing). The result is in seconds,
  // rounded up. Returns 0 when `limit` or `needed` is non-positive, which
  // callers treat as "no delay required for this dimension".
  // 调用处把额度和缺口放大相同倍数，周期仍传配置的秒数。
  static int64_t compute_delay(int64_t limit, int64_t needed, int64_t interval) {
    // 未设置正额度或已经够用时，这一维不要求等待。
    if (limit <= 0 || needed <= 0) {
      return 0;
    }
    // 将缺口占周期额度的比例换算为秒，正的不足一秒也提示等待一秒。
    return (needed * interval + limit - 1) / limit;
  }

private:
  // counters are tracked in multiples of fixed_point_rgw_ratelimit
  // 分开保存操作次数和流量，只有普通读写检查字节余额。
  struct counters {
    // 放行时扣一次，后续层级拒绝时可归还。
    int64_t ops = 0;
    // 数据分段扣费后允许为负，后续请求据此计算等待。
    int64_t bytes = 0;
  };
  // 普通 GET 和 HEAD 消耗读额度。
  counters read;
  // 未单列的写类方法共用写额度。
  counters write;
  // 命中列表特征且设置专用额度时只检查列表次数。
  counters list;
  // 启用删除额度后将 DELETE 从写次数中分出。
  counters del;
  // 保存上次补充时请求时间距纪元的时长。
  ceph::timespan ts;
  // 首个请求直接获得一个周期的额度。
  bool first_run = true;
  // 同一键的补充、准入、退还和字节扣减都由这把锁串行化。
  std::mutex ts_lock;
  // Those functions are returning the integer value of the tokens 
  // 读次数余额只取完整令牌，余数仍留在账内。
  int64_t read_ops () const
  {
    return read.ops / fixed_point_rgw_ratelimit;
  }
  // 普通写放行前检查是否有完整次数可扣。
  int64_t write_ops() const
  {
    return write.ops / fixed_point_rgw_ratelimit;
  }
  // 列表次数单独取整，不借用普通读余额。
  int64_t list_ops() const
  {
    return list.ops / fixed_point_rgw_ratelimit;
  }
  // 删除次数单独取整，不借用普通写余额。
  int64_t delete_ops() const
  {
    return del.ops / fixed_point_rgw_ratelimit;
  }
  // 读字节取整会丢掉小数，计算等待时直接使用原余额。
  int64_t read_bytes() const
  {
    return read.bytes / fixed_point_rgw_ratelimit;
  }
  // 写字节的整数视图不参与负余额的延迟计算。
  int64_t write_bytes() const
  {
    return write.bytes / fixed_point_rgw_ratelimit;
  }
  // Returns 0 if the request is allowed, or the estimated retry delay
  // in seconds if rate-limited. compute_delay() is the sole decision
  // maker: delay > 0 means rate-limited, 0 means allowed.
  // 读请求既要有一次操作额度，也要还清已有字节欠额。
  int64_t should_rate_limit_read(int64_t ops_limit, int64_t bw_limit) {
    // 周期按秒传入两项等待估算。
    const int64_t interval = g_ceph_context->_conf->rgw_ratelimit_interval;
    // 以凑足一次读取为目标，保留已积累的小数余额。
    const int64_t ops_delay = compute_delay(ops_limit * fixed_point_rgw_ratelimit,
                                            fixed_point_rgw_ratelimit - read.ops,
                                            interval);
    // 仅对负余额估算还款时间，余额恰为零时仍可读。
    const int64_t bw_delay = compute_delay(bw_limit * fixed_point_rgw_ratelimit,
                                           -read.bytes,
                                           interval);
    // 两项同时恢复才可放行，等待较慢的一项即可。
    const int64_t delay = std::max(ops_delay, bw_delay);
    // 返回正秒数时保留现有次数余额。
    if (delay > 0) {
      return delay;
    }
    // we don't want to reduce ops' tokens if we've rejected it.
    // 有完整令牌才扣一次，未限制次数且余额为零时直接通过。
    if (read_ops() > 0) {
      read.ops -= fixed_point_rgw_ratelimit;
    }
    return 0;
  }
  // 列表准入只看专用次数，不检查读带宽。
  int64_t should_rate_limit_list(int64_t ops_limit)
  {
    const int64_t interval = g_ceph_context->_conf->rgw_ratelimit_interval;
    // 用列表余额距离一次操作的缺口估算等待秒数。
    const int64_t delay = compute_delay(ops_limit * fixed_point_rgw_ratelimit,
                                        fixed_point_rgw_ratelimit - list.ops,
                                        interval);
    // 拒绝时不再消耗列表次数。
    if (delay > 0) {
      return delay;
    }
    // 已有完整次数才从列表余额扣除。
    if (list_ops() > 0) {
      list.ops -= fixed_point_rgw_ratelimit;
    }
    return 0;
  }
  // 单列的删除请求只受删除次数约束。
  int64_t should_rate_limit_delete(int64_t ops_limit)
  {
    const int64_t interval = g_ceph_context->_conf->rgw_ratelimit_interval;
    // 根据删除额度计算补足一次操作的时间。
    const int64_t delay = compute_delay(ops_limit * fixed_point_rgw_ratelimit,
                                        fixed_point_rgw_ratelimit - del.ops,
                                        interval);
    // 缺额时直接把等待秒数交还请求层。
    if (delay > 0) {
      return delay;
    }
    // 通过后仅扣删除令牌，写余额保持不变。
    if (delete_ops() > 0) {
      del.ops -= fixed_point_rgw_ratelimit;
    }
    return 0;
  }
  // 普通写在接收本次数据之前检查次数和已有流量欠额。
  int64_t should_rate_limit_write(int64_t ops_limit, int64_t bw_limit)
  {
    const int64_t interval = g_ceph_context->_conf->rgw_ratelimit_interval;
    // 写次数不足一个完整令牌时估算补齐所需秒数。
    const int64_t ops_delay = compute_delay(ops_limit * fixed_point_rgw_ratelimit,
                                            fixed_point_rgw_ratelimit - write.ops,
                                            interval);
    // 本次写入长度尚未扣除，这里只检查此前的字节债务。
    const int64_t bw_delay = compute_delay(bw_limit * fixed_point_rgw_ratelimit,
                                           -write.bytes,
                                           interval);
    // 取两项等待的最大值，避免其中一项仍不足时提前重试。
    const int64_t delay = std::max(ops_delay, bw_delay);
    // 任何一项要求等待就不扣写次数。
    if (delay > 0) {
      return delay;
    }
    // 写次数有余额时才扣，允许只配置字节限制。
    if (write_ops() > 0) {
      write.ops -= fixed_point_rgw_ratelimit;
    }
    return 0;
  }

  /* The purpose of this function is to minimum time before overriding the stored timestamp
     This function is necessary to force the increase tokens add at least 1 token when it updates the last stored timestamp.
     That way the user/bucket will not lose tokens because of rounding
  */
  // 以一个周期的千分之一作为推进时间基准的门槛。
  bool minimum_time_reached(ceph::timespan curr_timestamp) const
  {
    using namespace std::chrono;
    const size_t accumulation_interval = g_ceph_context->_conf->rgw_ratelimit_interval;
    // 先转换到细粒度时长，再除以缩放倍数以保留不足一秒的间隔。
    const auto min_duration = duration_cast<ceph::timespan>(seconds(accumulation_interval)) / fixed_point_rgw_ratelimit;
    const auto delta = curr_timestamp - ts;
    // 间隔太短就沿用旧时间戳，让后续请求继续积累时间。
    if (delta < min_duration)
    {
      return false;
    }
    return true;
  }

  // 每次准入前用同一段时间补充这个键的全部余额。
  void increase_tokens(ceph::timespan curr_timestamp,
                       const RGWRateLimitInfo* info)
  {
    constexpr int fixed_point = fixed_point_rgw_ratelimit;
    // 新条目尚无时间基准，先按整周期上限初始化。
    if (first_run)
    {
      // 写操作和写字节分别装满。
      write.ops = info->max_write_ops * fixed_point;
      write.bytes = info->max_write_bytes * fixed_point;
      // 读次数与字节按各自上限初始化。
      read.ops = info->max_read_ops * fixed_point;
      read.bytes = info->max_read_bytes * fixed_point;
      // 列表和删除仅初始化次数。
      list.ops = info->max_list_ops * fixed_point;
      del.ops = info->max_delete_ops * fixed_point;
      // 用首个请求时间作为后续补充起点，避免首次重复累加。
      ts = curr_timestamp;
      first_run = false;
      return;
    }
    // 请求时间回退或间隔不够时保留原有余额和时间基准。
    else if(curr_timestamp > ts && minimum_time_reached(curr_timestamp))
    {
      // 补充周期配置以秒为单位。
      const size_t accumulation_interval = g_ceph_context->_conf->rgw_ratelimit_interval;
      // 先截到整毫秒，再换算为经过的周期千分数，结果并非毫秒数。
      const int64_t time_in_ms = std::chrono::duration_cast<std::chrono::milliseconds>(curr_timestamp - ts).count() / static_cast<double>(accumulation_interval) / std::milli::den * fixed_point;
      // 本轮已消耗这段时间，后续请求只能从新基准继续计算。
      ts = curr_timestamp;
      // 用同一时间比例分别计算写次数和写字节增量。
      const int64_t write_ops = info->max_write_ops * time_in_ms;
      const int64_t write_bw = info->max_write_bytes * time_in_ms;
      // 读取额度按自己的速率恢复。
      const int64_t read_ops = info->max_read_ops * time_in_ms;
      const int64_t read_bw = info->max_read_bytes * time_in_ms;
      // 专用操作的补充量只与各自次数上限有关。
      const int64_t list_ops = info->max_list_ops * time_in_ms;
      const int64_t delete_ops = info->max_delete_ops * time_in_ms;
      // 读余额各自封顶于一个周期，负字节余额先抵债。
      read.ops = std::min(info->max_read_ops * fixed_point, read_ops + read.ops);
      read.bytes = std::min(info->max_read_bytes * fixed_point, read_bw + read.bytes);
      // 写额度即使长期闲置也只能积累一个周期。
      write.ops = std::min(info->max_write_ops * fixed_point, write_ops + write.ops);
      write.bytes = std::min(info->max_write_bytes * fixed_point, write_bw + write.bytes);
      // 列表和删除分别封顶，互不挪用余额。
      list.ops = std::min(info->max_list_ops * fixed_point, list_ops + list.ops);
      del.ops = std::min(info->max_delete_ops * fixed_point, delete_ops + del.ops);
    }
  }

  public:
    // Returns 0 if allowed, or the retry delay in seconds if rate-limited.
    // 在一把条目锁内完成补充、检查和可能的扣款。
    int64_t should_rate_limit(OpType op_type, const RGWRateLimitInfo* ratelimit_info, ceph::timespan curr_timestamp)
    {
      // 防止同一键的并发请求重复补充同一时间段或同时用掉最后一次额度。
      std::unique_lock lock(ts_lock);
      // 无论本次属于哪类都先推进共享时间基准。
      increase_tokens(curr_timestamp, ratelimit_info);
      // 分支直接返回等待秒数，离开函数时自动释放条目锁。
      switch (op_type) {
        // 读取同时传入次数与读字节上限。
        case OpType::Read:
          return should_rate_limit_read(ratelimit_info->max_read_ops, ratelimit_info->max_read_bytes);
        // 写入另查写带宽，不能消耗读余额。
        case OpType::Write:
          return should_rate_limit_write(ratelimit_info->max_write_ops, ratelimit_info->max_write_bytes);
        // 列表不从普通读次数中再扣一次。
        case OpType::List:
          return should_rate_limit_list(ratelimit_info->max_list_ops);
        // 独立删除不检查写带宽。
        case OpType::Delete:
          return should_rate_limit_delete(ratelimit_info->max_delete_ops);
      }
      // 若传入未覆盖的枚举值则默认放行。
      return 0;
    }
    // 按一次收发的字节数事后扣款，欠额影响下一次准入。
    void decrease_bytes(bool is_read, int64_t amount, const RGWRateLimitInfo* info) {
      // 与准入补充共用条目锁，避免覆盖并发分段的扣款。
      std::unique_lock lock(ts_lock);
      // we don't want the tenant to be with higher debt than 120 seconds(2 min) of its limit
      // 欠额最多为两个配置周期的额度，只有周期为六十秒时才对应两分钟。
      if (is_read)
      {
        // 读取按放大后的字节数扣减，最低余额由读上限决定。
        read.bytes = std::max(read.bytes - amount * fixed_point_rgw_ratelimit,info->max_read_bytes * fixed_point_rgw_ratelimit * -2);
      } else {
        // 写入使用自己的负余额下界。
        write.bytes = std::max(write.bytes - amount * fixed_point_rgw_ratelimit,info->max_write_bytes * fixed_point_rgw_ratelimit * -2);
      }
    }
    // 下级限流拒绝时按原操作类别退一次，上层负责判断是否需要退还。
    void giveback_tokens(OpType op_type)
    {
      // 退还与其他请求的扣减互斥，此处不核对先前是否扣过或重新封顶。
      std::unique_lock lock(ts_lock);
      // 只补回次数，不回滚时间基准或已记的传输字节。
      switch (op_type) {
        // 普通读取退回读余额。
        case OpType::Read:
          read.ops += fixed_point_rgw_ratelimit;
          break;
        // 普通写入退回写余额。
        case OpType::Write:
          write.ops += fixed_point_rgw_ratelimit;
          break;
        // 专用列表退回列表余额。
        case OpType::List:
          list.ops += fixed_point_rgw_ratelimit;
          break;
        // 专用删除退回删除余额。
        case OpType::Delete:
          del.ops += fixed_point_rgw_ratelimit;
          break;
      }
    }
};

// 将请求方法和参数映射到操作类别，再按限流键定位共享余额。
class RateLimiter : public DoutPrefix {

  // 初始桶数同时作为换表水位的计算基数，非条目硬上限。
  static constexpr size_t map_size = 2000000; // will create it with the closest upper prime number
  // 共享锁允许并发查表，插入需独占，余额由条目自己的锁保护。
  std::shared_mutex insert_lock;
  // 两张表共享换表标志，后台清理结束后重置。
  std::atomic_bool& replacing;
  // 借用管理器的条件变量，超过水位时通知回收线程。
  std::condition_variable& cv;
  // 账户 ID、带前缀的用户 ID 和桶标记都作为字符串键。
  typedef std::unordered_map<std::string, RateLimiterEntry> hash_map;
  // 预分配哈希桶，具体条目等首次访问时才构造。
  hash_map ratelimit_entries{map_size};

  // 请求参数出现列表版本标记时可识别为列表。
  static inline constexpr std::string_view RESOURCE_PATTERN_LIST_TYPE = "list-type=";
  // 前缀过滤也作为列表特征。
  static inline constexpr std::string_view RESOURCE_PATTERN_PREFIX = "prefix=";
  // 分隔符参数同样触发列表分类。
  static inline constexpr std::string_view RESOURCE_PATTERN_DELIMITER = "delimiter=";


  // 分类依赖当前层的限额，同一个请求在用户和桶上可能走不同类别。
  static OpType op_type(const std::string_view method, const std::string_view resource, const RGWRateLimitInfo* ratelimit_info) {
    // 只有正的专用次数上限才启用相应分类。
    const bool ratelimit_list = ratelimit_info && (ratelimit_info->max_list_ops > 0);
    const bool ratelimit_delete = ratelimit_info && (ratelimit_info->max_delete_ops > 0);

    // 在原始参数串中查任一子串，不解析参数边界或值。
    auto contains_any = [](std::string_view s, auto&&... patterns) {
      return ((s.find(patterns) != std::string::npos) || ...);
    };
    // 先识别带列表特征的 GET，避免被后面的普通读取分支截走。
    if (ratelimit_list && method == "GET" &&
        !resource.empty() && contains_any(resource, RESOURCE_PATTERN_LIST_TYPE, RESOURCE_PATTERN_PREFIX, RESOURCE_PATTERN_DELIMITER)) {
      return OpType::List;
    }
    // HEAD 和未匹配列表规则的 GET 都算读取。
    if (method == "GET" || method == "HEAD")
    {
      return OpType::Read;
    }
    // 仅在删除单列时让 DELETE 脱离普通写额度。
    if (ratelimit_delete && method == "DELETE") {
      return OpType::Delete;
    }
    // 其余方法以及未单列的 DELETE 均按写计。
    return OpType::Write;
  }

    // find or create an entry, and return its iterator
  // 获取条目引用，使用期间由请求持有整张表的共享指针。
  auto& find_or_create(const std::string& key) {
    // 共享锁下检查条目数并查找，避免与独占插入同时访问表结构。
    std::shared_lock rlock(insert_lock);
    // 超过初始规模九成才请求换表，当前请求仍使用原表。
    if (ratelimit_entries.size() > 0.9 * map_size && replacing == false)
    {
      // 标记和通知分两步进行，多个读者可能同时看到尚未换表。
      replacing = true;
      // 通知后台线程切换新请求的入口。
      cv.notify_all();
    }
    // 已有条目可复用，未命中再争取写锁。
    auto ret = ratelimit_entries.find(key);
    // 先释放读锁再取独占锁，中间允许其他线程插入同一键。
    rlock.unlock();
    // 解锁后仍使用查找结果，依赖表不重哈希且使用期间不被清空。
    if (ret == ratelimit_entries.end())
    {
      // 只在插入时独占表结构。
      std::unique_lock wlock(insert_lock);
      // 竞争者已插入时取已有条目，避免重置对方刚扣过的余额。
      ret = ratelimit_entries.emplace(std::piecewise_construct,
                                 std::forward_as_tuple(key),
                                 std::forward_as_tuple()).first;
    }
    // 返回表内条目，后续记账通过条目锁完成。
    return ret->second;
  }

  

  public:
    // 禁止复制或移动含锁的表，使用者共享管理器创建的实例。
    RateLimiter(const RateLimiter&) = delete;
    RateLimiter& operator =(const RateLimiter&) = delete;
    RateLimiter(RateLimiter&&) = delete;
    RateLimiter& operator =(RateLimiter&&) = delete;
    // 构造时必须接入管理器的换表通知机制。
    RateLimiter() = delete;
    // 引用的标志和条件变量由两张表共同使用。
    RateLimiter(CephContext* cct, std::atomic_bool& replacing, std::condition_variable& cv)
      : DoutPrefix(cct, ceph_subsys_rgw, "rate limiter: "), replacing(replacing), cv(cv)
    {
      // prevents rehash, so no iterators invalidation
      // 提高重哈希阈值，正常换表水位远低于触发扩容的负载。
      ratelimit_entries.max_load_factor(1000);
    };

    // Returns 0 if allowed, or the retry delay in seconds if rate-limited.
    // 请求层按账户、用户、桶逐级查询，正返回值用作重试秒数。
    int64_t should_rate_limit(const char *method, const std::string& key, ceph::coarse_real_time curr_timestamp, const RGWRateLimitInfo* ratelimit_info, const std::string& resource) {
      ldpp_dout(this, 21) << "checking should_rate_limit: key=" << std::quoted(key) << " enabled=" << ratelimit_info->enabled << dendl;
      // 空键、仅有前缀的键或未启用的策略不建条目也不扣款。
      if (key.empty() || key.length() == 1 || !ratelimit_info->enabled)
      {
        return 0;
      }
      // 依据该层配置和请求参数选择扣款类别。
      OpType type = op_type(method, resource, ratelimit_info);
      // 同一键的所有类别共用一条记录。
      auto& it = find_or_create(key);
      // 沿用请求进入时的时间，排队耗时不会在此重新取样。
      auto curr_ts = curr_timestamp.time_since_epoch();
      // 将补充和扣款一次交给条目锁保护。
      return it.should_rate_limit(type, ratelimit_info, curr_ts);
    }
    // 上层补偿时须传回原方法、参数和对应层配置以复现分类。
    void giveback_tokens(const char *method, const std::string& key, const std::string& resource, const RGWRateLimitInfo* ratelimit_info)
    {
      // 重新区分专用列表及删除，避免退到普通读写余额。
      OpType type = op_type(method, resource, ratelimit_info);
      // 此路径不检查策略开关，键不存在也会新建条目。
      auto& it = find_or_create(key);
      // 一次调用固定退回一个操作令牌。
      it.giveback_tokens(type);
    }
    // 请求体接收后或响应体发送前，按分段长度更新用户和桶的字节余额。
    void decrease_bytes(const char *method, const std::string& key, const int64_t amount, const RGWRateLimitInfo* info) {
      // 无有效键或未启用的层不参与流量扣款。
      if (key.empty() || key.length() == 1 || !info->enabled)
      {
        return;
      }
      // 这里传空参数串，列表 GET 在字节路径会被归为普通读。
      OpType type = op_type(method, "", info);
      // Only read and write ops affect bytes
      // 对应方向未设字节上限时跳过查表。
      if ((type == OpType::Read && !info->max_read_bytes) || (type == OpType::Write && !info->max_write_bytes))
      {
        return;
      }
      // 按准入时的键取余额，分段操作之间可以穿插其他请求。
      auto& it = find_or_create(key);
      // 读方法扣读字节，布尔值表示分类而非网络收发方向。
      if (type == OpType::Read)
        it.decrease_bytes(true, amount, info);
      // 仅普通写扣写字节，单列删除不会进入任一扣款分支。
      else if (type == OpType::Write)
        it.decrease_bytes(false, amount, info);
      // OpType::List does not affect bytes
    }
    // 后台线程在旧表只剩管理器引用时整表清空，此处不取插入锁。
    void clear() {
      ratelimit_entries.clear();
    }
};
// 用两张独立的表轮流接收新请求，切换时不复制旧余额。
// This class purpose is to hold 2 RateLimiter instances, one active and one passive.
// once the active has reached the watermark for clearing it will call the replace_active() thread using cv
// The replace_active will clear the previous RateLimiter after all requests to it has been done (use_count() > 1)
// In the meanwhile new requests will come into the newer active
class ActiveRateLimiter : public DoutPrefix  {
  // 析构时置位，通知后台线程停止等待和清理。
  std::atomic_uint8_t stopped = {false};
  // 同一条件变量用于换表通知和停机唤醒。
  std::condition_variable cv;
  // 协调后台等待与析构置位，不保护表内条目。
  std::mutex cv_m;
  // 启动后由析构线程负责等待回收线程退出。
  std::thread runner;
  // 两张表共用的换表请求标记，清理期间抑制再次通知。
  std::atomic_bool replacing = false;
  // 新请求读取的原子下标，初始选择第一张表。
  std::atomic_uint8_t current_active = 0;
  // 管理器各持一份引用，请求另持取得的那张表。
  std::shared_ptr<RateLimiter> ratelimit[2];
  // 后台循环先切换入口，再等待旧请求释放引用。
  void replace_active() {
    ceph_pthread_setname("ratelimit_gc");
    using namespace std::chrono_literals;
    // 等待时释放互斥量，唤醒后重新持锁检查退出条件。
    std::unique_lock<std::mutex> lk(cv_m);
    // 停机后不再开始新一轮等待。
    while (!stopped) {
      // 此处没有等待谓词，唤醒后不会复查换表标志。
      cv.wait(lk);
      // 翻转下标让新请求改用另一张表，已有请求保留旧引用。
      current_active = current_active ^ 1;
      ldpp_dout(this, 20) << "replacing active ratelimit data structure" << dendl;
      // 旧表引用数大于一时仍有外部持有者，暂缓清空。
      while (!stopped && ratelimit[(current_active ^ 1)].use_count() > 1 ) {
        // 请求释放引用时不专门通知，按一分钟间隔复查并允许停机唤醒。
        if (cv.wait_for(lk, 1min) != std::cv_status::timeout && stopped)
        {
          return;
        }
      }
      // 超时退出内层循环后也要检查停机，避免继续清表。
      if (stopped)
      {
        return;
      }
      ldpp_dout(this, 20) << "clearing passive ratelimit data structure" << dendl;
      // 清除旧表全部键和余额，供下轮切换复用。
      ratelimit[(current_active ^ 1)]->clear();
      // 清理结束才允许新的水位通知。
      replacing = false;
    }
  }
  public:
    // 后台线程绑定当前对象地址，管理器不可复制或移动。
    ActiveRateLimiter(const ActiveRateLimiter&) = delete;
    ActiveRateLimiter& operator =(const ActiveRateLimiter&) = delete;
    ActiveRateLimiter(ActiveRateLimiter&&) = delete;
    ActiveRateLimiter& operator =(ActiveRateLimiter&&) = delete;
    // 创建两张表需要网关上下文。
    ActiveRateLimiter() = delete;
    // 构造时只备好双表，线程由启动入口另行创建。
    ActiveRateLimiter(CephContext* cct) :
      DoutPrefix(cct, ceph_subsys_rgw, "rate limiter: ")
    {
      // 第一张表立即接收请求。
      ratelimit[0] = std::make_shared<RateLimiter>(cct, replacing, cv);
      // 第二张表初始为空，与第一张共享通知状态。
      ratelimit[1] = std::make_shared<RateLimiter>(cct, replacing, cv);
    }
    // 析构会无条件等待线程，调用方需事先启动一次。
    ~ActiveRateLimiter() {
      ldpp_dout(this, 20) << "stopping ratelimit_gc thread" << dendl;
      // 持等待锁发布停止标志，使线程在复查时观察到退出请求。
      cv_m.lock();
      stopped = true;
      cv_m.unlock();
      // 解锁后唤醒可能处于任一等待点的线程。
      cv.notify_all();
      // 等到后台循环结束再销毁表和条件变量。
      runner.join();
    }
    // 请求把返回的共享指针保存在请求状态中，跨越准入与后续流量扣减。
    std::shared_ptr<RateLimiter> get_active() {
      // 根据当前下标复制一份引用，读取下标和复制指针是两个步骤。
      return ratelimit[current_active];
    }
    // 网关初始化时启动唯一的换表线程。
    void start() {
      ldpp_dout(this, 20) << "starting ratelimit_gc thread" << dendl;
      // 线程借用当前对象直至析构中的等待结束。
      runner = std::thread(&ActiveRateLimiter::replace_active, this);
    }
};
