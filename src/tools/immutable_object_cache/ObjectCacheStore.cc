// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "ObjectCacheStore.h"
#include "Utils.h"
#include <filesystem>

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_immutable_obj_cache
#undef dout_prefix
#define dout_prefix *_dout << "ceph::cache::ObjectCacheStore: " << this << " " \
                           << __func__ << ": "

namespace fs = std::filesystem;

namespace ceph {
namespace immutable_obj_cache {

namespace {

// 让同一进程上下文中的限流器共享定时器及其调度锁。
class SafeTimerSingleton : public CommonSafeTimer<ceph::mutex> {
public:
  // 定时器回调与关闭操作使用同一把锁，区别于令牌余额锁。
  ceph::mutex lock = ceph::make_mutex
    ("ceph::immutable_object_cache::SafeTimerSingleton::lock");

  // 构造时启用持锁回调并启动定时器。
  explicit SafeTimerSingleton(CephContext *cct)
      : CommonSafeTimer(cct, lock, true) {
    init();
  }
  // 销毁共享实例时在定时器锁内发起关闭。
  ~SafeTimerSingleton() {
    std::lock_guard locker{lock};
    shutdown();
  }
};

}  // anonymous namespace

// 两个独立位既用于启用掩码，也作为令牌桶的索引。
enum ThrottleTargetCode {
  // 按每秒对象操作次数限制填充。
  ROC_QOS_IOPS_THROTTLE = 1,
  // 按每秒字节数限制填充。
  ROC_QOS_BPS_THROTTLE = 2
};

// 创建集群客户端，按配置准备本地路径、限流器和缓存策略。
ObjectCacheStore::ObjectCacheStore(CephContext *cct)
      : m_cct(cct), m_rados(new librados::Rados()) {

  // 读取缓存文件的根目录，后续直接拼接分桶子目录。
  m_cache_root_dir =
    m_cct->_conf.get_val<std::string>("immutable_object_cache_path");

  // 取末字符要求配置非空，缺少目录分隔符时补齐。
  if (m_cache_root_dir.back() != '/') {
    m_cache_root_dir += "/";
  }

  // 容量上限按已填充的实际数据字节计算。
  uint64_t cache_max_size =
    m_cct->_conf.get_val<Option::size_t>("immutable_object_cache_max_size");

  // 水位是触发淘汰的容量比例。
  double cache_watermark =
    m_cct->_conf.get_val<double>("immutable_object_cache_watermark");

  // 独立限制尚未完成的填充数量。
  uint64_t max_inflight_ops =
    m_cct->_conf.get_val<uint64_t>("immutable_object_cache_max_inflight_ops");

  uint64_t limit = 0;
  // 操作速率为零时跳过这一维度的令牌桶。
  if ((limit = m_cct->_conf.get_val<uint64_t>
                   ("immutable_object_cache_qos_iops_limit")) != 0) {
    // 传入最小调度间隔、每秒操作数以及突发额度和持续秒数。
    apply_qos_tick_and_limit(ROC_QOS_IOPS_THROTTLE,
                  m_cct->_conf.get_val<std::chrono::milliseconds>
                   ("immutable_object_cache_qos_schedule_tick_min"),
                  limit,
                  m_cct->_conf.get_val<uint64_t>
                   ("immutable_object_cache_qos_iops_burst"),
                  m_cct->_conf.get_val<std::chrono::seconds>
                   ("immutable_object_cache_qos_iops_burst_seconds"));
  }
  // 字节限速可单独启用，也可与操作数限速叠加。
  if ((limit = m_cct->_conf.get_val<uint64_t>
                   ("immutable_object_cache_qos_bps_limit")) != 0) {
    // 字节桶与操作桶共用调度间隔，使用各自的速率和突发参数。
    apply_qos_tick_and_limit(ROC_QOS_BPS_THROTTLE,
                  m_cct->_conf.get_val<std::chrono::milliseconds>
                   ("immutable_object_cache_qos_schedule_tick_min"),
                  limit,
                  m_cct->_conf.get_val<uint64_t>
                   ("immutable_object_cache_qos_bps_burst"),
                  m_cct->_conf.get_val<std::chrono::seconds>
                   ("immutable_object_cache_qos_bps_burst_seconds"));
  }

  // 水位必须大于零且不超过一，越界时使用九成容量。
  if ((cache_watermark <= 0) || (cache_watermark > 1)) {
    lderr(m_cct) << "Invalid water mark provided, set it to default." << dendl;
    cache_watermark = 0.9;
  }
  // 由策略统一决定首次准入、在途计数和完成后的淘汰。
  m_policy = new SimplePolicy(m_cct, cache_max_size, max_inflight_ops,
                              cache_watermark);
}

// 释放索引和各自启用的限流器，定时器由进程上下文持有。
ObjectCacheStore::~ObjectCacheStore() {
  delete m_policy;
  // 只销毁已配置的操作数桶，启用位必须对应有效指针。
  if (m_qos_enabled_flag & ROC_QOS_IOPS_THROTTLE) {
    ceph_assert(m_throttles[ROC_QOS_IOPS_THROTTLE] != nullptr);
    delete m_throttles[ROC_QOS_IOPS_THROTTLE];
  }
  // 字节桶独立判断，即使两个维度同时启用也分别释放。
  if (m_qos_enabled_flag & ROC_QOS_BPS_THROTTLE) {
    ceph_assert(m_throttles[ROC_QOS_BPS_THROTTLE] != nullptr);
    delete m_throttles[ROC_QOS_BPS_THROTTLE];
  }
}

// 先连通集群，成功后才按重置要求处理本地目录。
int ObjectCacheStore::init(bool reset) {
  ldout(m_cct, 20) << dendl;

  // 复用守护进程的配置和身份初始化集群客户端。
  int ret = m_rados->init_with_context(m_cct);
  // 上下文初始化失败时保留原始错误并跳过连接。
  if (ret < 0) {
    lderr(m_cct) << "fail to init Ceph context" << dendl;
    return ret;
  }

  // 建立后续创建池上下文所需的连接。
  ret = m_rados->connect();
  // 连接失败直接返回，此时尚未清理缓存文件。
  if (ret < 0) {
    lderr(m_cct) << "fail to connect to cluster" << dendl;
    return ret;
  }

  // TODO(dehao): fsck and reuse existing cache objects
  // 控制器传入真值，传假时跳过整个目录准备步骤。
  if (reset) {
    try {
      // 根目录已有内容时保留根目录本身。
      if (fs::exists(m_cache_root_dir)) {
        // remove all sub folders
        // 逐项递归删除所有子项，不区分旧缓存文件与其他内容。
        for (auto& p : fs::directory_iterator(m_cache_root_dir)) {
          fs::remove_all(p.path());
        }
      } else {
        // 根目录不存在时连同缺失的上级目录一起创建。
        fs::create_directories(m_cache_root_dir);
      }
    // 将文件系统异常转换为负错误码交回启动路径。
    } catch (const fs::filesystem_error& e) {
      lderr(m_cct) << "failed to initialize cache store directory: "
                   << e.what() << dendl;
      return -e.code().value();
    }
  }
  return 0;
}

// 关闭集群客户端，本地文件不在关停时清理。
int ObjectCacheStore::shutdown() {
  ldout(m_cct, 20) << dendl;

  m_rados->shutdown();
  return 0;
}

// 当前仅复制目录名并返回成功，没有扫描或恢复索引。
int ObjectCacheStore::init_cache() {
  ldout(m_cct, 20) << dendl;
  std::string cache_dir = m_cache_root_dir;

  return 0;
}

// 为已获准的填充准备指定快照的整对象读取。
int ObjectCacheStore::do_promote(std::string pool_nspace, uint64_t pool_id,
                                 uint64_t snap_id, std::string object_name) {
  ldout(m_cct, 20) << "to promote object: " << object_name
                   << " from pool id: " << pool_id
                   << " namespace: " << pool_nspace
                   << " snapshot: " << snap_id << dendl;

  int ret = 0;
  // 保存与查询阶段相同的键，异步完成后凭此找到占位。
  std::string cache_file_name =
    get_cache_file_name(pool_nspace, pool_id, snap_id, object_name);
  librados::IoCtx ioctx;
  {
    // 将按池查找和首次创建放在同一临界区，避免重复建立句柄。
    std::lock_guard _locker{m_ioctx_map_lock};
    // 没有缓存句柄时按数字池编号向集群创建。
    if (m_ioctx_map.find(pool_id) == m_ioctx_map.end()) {
      ret = m_rados->ioctx_create2(pool_id, ioctx);
      // 创建失败尚未建立完成回调，直接返回错误。
      if (ret < 0) {
        lderr(m_cct) << "fail to create ioctx" << dendl;
        return ret;
      }
      // 成功才把句柄加入池表，后续对象可以复用。
      m_ioctx_map.emplace(pool_id, ioctx);
    } else {
      // 复制已有池句柄，表锁不覆盖后续读取参数设置。
      ioctx = m_ioctx_map[pool_id];
    }
  }

  // 每次提交前重新指定命名空间和读快照，避免沿用上次选择。
  ioctx.set_namespace(pool_nspace);
  ioctx.snap_set_read(snap_id);

  // 读结果需要跨越函数返回，由异步完成路径释放。
  librados::bufferlist* read_buf = new librados::bufferlist();

  // 闭包保留对象键和读缓冲区，无需继续持有客户端请求。
  auto ctx = new LambdaContext([this, read_buf, cache_file_name](int ret) {
    handle_promote_callback(ret, read_buf, cache_file_name);
  });

  // 这里只返回提交状态，真正的读取结果由回调接收。
  return promote_object(&ioctx, object_name, read_buf, ctx);
}

// 将集群读取结果转换为文件命中、已知缺失或可重试的未命中。
int ObjectCacheStore::handle_promote_callback(int ret, bufferlist* read_buf,
  std::string cache_file_name) {
  ldout(m_cct, 20) << " cache_file_name: " << cache_file_name << dendl;

  // rados read error
  // 除对象不存在外的读错误不能作为可复用的结果。
  if (ret != -ENOENT && ret < 0) {
    lderr(m_cct) << "fail to read from rados" << dendl;

    // 撤销填充占位并释放缓冲区，允许以后重新申请。
    m_policy->update_status(cache_file_name, OBJ_CACHE_NONE);
    delete read_buf;
    return ret;
  }

  auto state = OBJ_CACHE_PROMOTED;
  // 只有明确返回对象不存在才记录缺失，成功读取零字节仍走写文件分支。
  if (ret == -ENOENT) {
    // object is empty
    // 缺失记录不创建本地文件，将该结果视为填充完成。
    state = OBJ_CACHE_DNE;
    ret = 0;
  } else {
    // 数据读取成功后才请求创建分桶目录。
    std::string cache_file_path = get_cache_file_path(cache_file_name, true);
    // 空路径表示目录准备失败，撤销占位并统一报告空间不足。
    if (cache_file_path == "") {
      lderr(m_cct) << "fail to write cache file" << dendl;
      m_policy->update_status(cache_file_name, OBJ_CACHE_NONE);
      delete read_buf;
      return -ENOSPC;
    }

    // 先将完整读缓冲区写入文件，再向查询发布路径。
    ret = read_buf->write_file(cache_file_path.c_str());
    // 写入失败时撤销策略条目，此处未另行清理可能留下的文件。
    if (ret < 0) {
      lderr(m_cct) << "fail to write cache file" << dendl;

      m_policy->update_status(cache_file_name, OBJ_CACHE_NONE);
      delete read_buf;
      return ret;
    }
  }

  // update metadata
  // 完成通知应对应仍处于填充中的条目。
  ceph_assert(OBJ_CACHE_SKIP == m_policy->get_status(cache_file_name));
  // 按实际返回字节数记账，状态更新后下一次查询即可命中。
  m_policy->update_status(cache_file_name, state, read_buf->length());
  ceph_assert(state == m_policy->get_status(cache_file_name));

  // 元数据已取得长度，释放读缓冲区后再检查容量。
  delete read_buf;

  // 每次成功填充或确认缺失后尝试淘汰，结果不改变本次返回码。
  evict_objects();

  return ret;
}

// 查询立即返回当前状态，后台填充只影响后续访问。
int ObjectCacheStore::lookup_object(std::string pool_nspace, uint64_t pool_id,
                                    uint64_t snap_id, uint64_t object_size,
                                    std::string object_name,
                                    bool return_dne_path,
                                    std::string& target_cache_file_path) {
  ldout(m_cct, 20) << "object name = " << object_name
                   << " in pool ID : " << pool_id << dendl;

  int pret = -1;
  // 将不同池、命名空间和快照下的对象区分开。
  std::string cache_file_name =
    get_cache_file_name(pool_nspace, pool_id, snap_id, object_name);

  // 策略查找可能已为本次首次访问建立填充占位。
  cache_status_t ret = m_policy->lookup_object(cache_file_name);

  switch (ret) {
    // 对调用者返回 NONE 时，正常分配路径已在表内置为 SKIP。
    case OBJ_CACHE_NONE: {
      // 以一个对象和布局对象字节数申请额度，不按客户端读区间计费。
      if (take_token_from_throttle(object_size, 1)) {
        // 获准后提交整对象读，不等待本地文件生成。
        pret = do_promote(pool_nspace, pool_id, snap_id, object_name);
        // 启动失败仅记录错误，此分支没有像限流拒绝那样撤销占位。
        if (pret < 0) {
          lderr(m_cct) << "fail to start promote" << dendl;
        }
      } else {
        // 等待令牌时撤销占位，令牌就绪后也不会自动重放本请求。
        m_policy->update_status(cache_file_name, OBJ_CACHE_NONE);
      }
      // 即便提交成功也返回原未命中状态，控制器立即指示当前读回源。
      return ret;
    }
    // 已完成条目直接计算路径，此处不检查文件是否仍存在。
    case OBJ_CACHE_PROMOTED:
      target_cache_file_path = get_cache_file_path(cache_file_name);
      return ret;
    // 已知对象不存在时由客户端版本决定是否合成路径。
    case OBJ_CACHE_DNE:
      // 旧客户端收到路径后可在读文件失败时回源，新客户端保留调用方传入的空串。
      if (return_dne_path) {
        target_cache_file_path = get_cache_file_path(cache_file_name);
      }
      return ret;
    // 正在填充或准入受限时直接绕过，不重复发起读取。
    case OBJ_CACHE_SKIP:
      return ret;
    // 未定义的策略状态无法映射为有效回复，直接中止。
    default:
      lderr(m_cct) << "unrecognized object cache status" << dendl;
      ceph_abort();
  }
}

// 向指定池上下文提交异步读取，完成通知经适配器回到填充闭包。
int ObjectCacheStore::promote_object(librados::IoCtx* ioctx,
                                     std::string object_name,
                                     librados::bufferlist* read_buf,
                                     Context* on_finish) {
  ldout(m_cct, 20) << "object name = " << object_name << dendl;

  // 将上层完成上下文绑定为集群读完成时的回调参数。
  librados::AioCompletion* read_completion = create_rados_callback(on_finish);
  // issue a zero-sized read req to get the entire obj
  // 偏移和长度均为零表示从头读取整个对象。
  int ret = ioctx->aio_read(object_name, read_completion, read_buf, 0, 0);
  // 同步提交失败仅记录并返回，没有在此手动执行完成闭包。
  if (ret < 0) {
    lderr(m_cct) << "failed to read from rados" << dendl;
  }
  // 释放提交者持有的完成对象引用，不等待异步读取结束。
  read_completion->release();

  return ret;
}

// 将策略选取与文件删除分开，删除期间不占用策略表锁。
int ObjectCacheStore::evict_objects() {
  ldout(m_cct, 20) << dendl;

  std::list<std::string> obj_list;
  // 取回已从淘汰队列摘出的候选键列表。
  m_policy->get_evict_list(&obj_list);
  // 逐个尝试删除，单项失败不会中断后续候选，也不汇总错误。
  for (auto& obj : obj_list) {
    do_evict(obj);
  }
  return 0;
}

// 先删除文件，仅在删除成功时移除索引并扣减容量。
int ObjectCacheStore::do_evict(std::string cache_file) {
  ldout(m_cct, 20) << "file = " << cache_file << dendl;

  // 空键无需定位文件，按成功跳过。
  if (cache_file == "") {
    return 0;
  }

  // 复用填充时的路径计算，不创建缺失目录。
  std::string cache_file_path = get_cache_file_path(cache_file);

  ldout(m_cct, 20) << "evict cache: " << cache_file_path << dendl;

  // TODO(dehao): possible race on read?
  // 已拿到路径的客户端仍可能尚未打开文件，打开失败由对象分派层回退。
  int ret = std::remove(cache_file_path.c_str());
  // evict metadata
  // 缺失记录通常没有文件，删除失败时不会执行下方元数据清理。
  if (ret == 0) {
    // 当前策略不接受已完成状态转为 SKIP，实际删除由下一步转为 NONE 完成。
    m_policy->update_status(cache_file, OBJ_CACHE_SKIP);
    m_policy->evict_entry(cache_file);
  }

  return ret;
}

// 文件名同时用作缓存键，把快照号纳入对象身份。
std::string ObjectCacheStore::get_cache_file_name(std::string pool_nspace,
                                                       uint64_t pool_id,
                                                       uint64_t snap_id,
                                                       std::string oid) {
  return pool_nspace + ":" + std::to_string(pool_id) + ":" +
         std::to_string(snap_id) + ":" + oid;
}

// 用完整键的校验值选择子目录，最终文件名仍保留原键。
std::string ObjectCacheStore::get_cache_file_path(std::string cache_file_name,
                                                  bool mkdir) {
  ldout(m_cct, 20) << cache_file_name <<dendl;

  uint32_t crc = 0;
  // 对文件名的全部字节计算分桶依据。
  crc = ceph_crc32c(0, (unsigned char *)cache_file_name.c_str(),
                    cache_file_name.length());

  // 取余得到编号零到九十九的目录，校验值不用于验证文件内容。
  std::string cache_file_dir = std::to_string(crc % 100) + "/";

  // 只有填充写入需要准备目录，查询和淘汰仅拼接路径。
  if (mkdir) {
    ldout(m_cct, 20) << "creating cache dir: " << cache_file_dir <<dendl;
    std::error_code ec;
    std::string new_dir = m_cache_root_dir + cache_file_dir;
    // 目录已存在时直接返回目标路径。
    if (fs::exists(new_dir, ec)) {
      ldout(m_cct, 20) << "cache dir exists: " << cache_file_dir <<dendl;
      return new_dir + cache_file_name;
    }

    // 创建返回假就报告空路径，此处没有再次检查目录是否已被并发创建。
    if (!fs::create_directories(new_dir, ec)) {
      ldout(m_cct, 5) << "fail to create cache dir: " << new_dir
                      << "error: " << ec.message() << dendl;
      return "";
    }
  }

  // 普通查询以及新建目录成功的写入都使用相同路径。
  return m_cache_root_dir + cache_file_dir + cache_file_name;
}

// 令牌就绪只增加后续可用额度，不保存或重新提交原对象请求。
void ObjectCacheStore::handle_throttle_ready(uint64_t tokens, uint64_t type) {
  // 在取得余额锁前先解除暂停标志，标志与余额并非一次原子更新。
  m_io_throttled = false;
  // 与查询端扣减及返还互斥，避免覆盖刚到账的额度。
  std::lock_guard lock(m_throttle_lock);
  // 按回调携带的限流位将额度分别计入操作数或字节数。
  if (type & ROC_QOS_IOPS_THROTTLE){
    m_iops_tokens += tokens;
  } else if (type & ROC_QOS_BPS_THROTTLE){
    m_bps_tokens += tokens;
  // 未知类型无法确定计量单位，不增加任何余额。
  } else {
    lderr(m_cct) << "unknow throttle type." << dendl;
  }
}

// 按操作数、字节数依次检查，任一维度需等待就拒绝本次填充。
bool ObjectCacheStore::take_token_from_throttle(uint64_t object_size,
                                                uint64_t object_num) {
  // 已有令牌请求排队时直接跳过，避免继续积压申请。
  if (m_io_throttled == true) {
    return false;
  }

  // 只记录是否从本地操作数余额中扣过额度，供后续返还。
  int flag = 0;
  bool wait = false;
  // 未启用操作数限流时直接进入字节检查。
  if (!wait && (m_qos_enabled_flag & ROC_QOS_IOPS_THROTTLE)) {
    // 将余额检查和扣减放在同一把锁下，与令牌就绪回调互斥。
    std::lock_guard lock(m_throttle_lock);
    // 本地余额不够时向桶申请完整操作数，原余额保持不变。
    if (object_num > m_iops_tokens) {
      // 桶返回真表示已排队，稍后按传入的操作数回调。
      wait = m_throttles[ROC_QOS_IOPS_THROTTLE]->get(object_num, this,
          &ObjectCacheStore::handle_throttle_ready, object_num,
          ROC_QOS_IOPS_THROTTLE);
    } else {
      // 直接消耗已到账的操作数，并标记这笔扣减可返还。
      m_iops_tokens -= object_num;
      flag = 1;
    }
  }
  // 操作数尚在等待时不再申请字节额度。
  if (!wait && (m_qos_enabled_flag & ROC_QOS_BPS_THROTTLE)) {
    // 再次取锁保护字节余额，与操作数检查分属两个临界区。
    std::lock_guard lock(m_throttle_lock);
    // 本地字节余额不足时按布局大小向桶申请全额。
    if (object_size > m_bps_tokens) {
      wait = m_throttles[ROC_QOS_BPS_THROTTLE]->get(object_size, this,
          &ObjectCacheStore::handle_throttle_ready, object_size,
          ROC_QOS_BPS_THROTTLE);
    } else {
      // 余额足够时直接扣除，无需排队等待回调。
      m_bps_tokens -= object_size;
    }
  }

  // 只有令牌桶要求等待时才暂停后续申请。
  if (wait) {
    m_io_throttled = true;
    // when passing iops throttle, but limit in bps throttle, recovery
    // 字节桶阻塞时仅返还从本地余额扣过的操作数。
    if (flag == 1) {
      // 在余额锁内累加，保留同一期间回调补入的令牌。
      std::lock_guard lock(m_throttle_lock);
      m_iops_tokens += object_num;
    }
  }

  // 未启用任何限流器时也会直接放行。
  return !wait;
}

// 每种启用位对应一个独立的令牌桶名称。
static const std::map<uint64_t, std::string> THROTTLE_FLAGS = {
  { ROC_QOS_IOPS_THROTTLE, "roc_qos_iops_throttle" },
  { ROC_QOS_BPS_THROTTLE, "roc_qos_bps_throttle" }
};

// 以共享时钟创建单个限流器，并按其计量维度登记。
void ObjectCacheStore::apply_qos_tick_and_limit(
    const uint64_t flag,
    std::chrono::milliseconds min_tick,
    uint64_t limit,
    uint64_t burst,
    std::chrono::seconds burst_seconds) {
  SafeTimerSingleton* safe_timer_singleton = nullptr;
  TokenBucketThrottle* throttle = nullptr;
  // 从进程上下文获取或首次创建缓存服务专用的定时器。
  safe_timer_singleton =
    &m_cct->lookup_or_create_singleton_object<SafeTimerSingleton>(
      "tools::immutable_object_cache", false, m_cct);
  // 定时器与保护其调度操作的锁必须来自同一实例。
  SafeTimer* timer = safe_timer_singleton;
  ceph::mutex* timer_lock = &safe_timer_singleton->lock;
  // 合并新启用位，保留先前已启用的另一维度。
  m_qos_enabled_flag |= flag;
  // 从固定映射取得名称，未知标志触发断言。
  auto throttle_flags_it = THROTTLE_FLAGS.find(flag);
  ceph_assert(throttle_flags_it != THROTTLE_FLAGS.end());
  // 先用零速率构造桶，再设置调度间隔和实际速率。
  throttle = new TokenBucketThrottle(m_cct, throttle_flags_it->second,
    0, 0, timer, timer_lock);
  // 最小调度间隔按毫秒传递，突发持续时间按秒传递。
  throttle->set_schedule_tick_min(min_tick.count());
  int ret = throttle->set_limit(limit, burst, burst_seconds.count());
  // 参数不被接受时保留持续速率并回退到默认突发设置。
  if (ret < 0) {
    lderr(m_cct) << throttle->get_name() << ": invalid qos parameter: "
                 << "burst(" << burst << ") is less than "
                 << "limit(" << limit << ")" << dendl;
    throttle->set_limit(limit, 0, 1);
  }

  // 同一维度只能登记一次，以便按位查找和析构。
  ceph_assert(m_throttles.find(flag) == m_throttles.end());
  m_throttles.insert({flag, throttle});
}

}  // namespace immutable_obj_cache
}  // namespace ceph
