// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <shared_mutex> // for std::shared_lock
#include <string>
#include <map>
#include <unordered_map>
#include "include/types.h"
#include "include/utime.h"
#include "include/ceph_assert.h"
#include "common/ceph_mutex.h"

#include "cls/version/cls_version_types.h"
#include "rgw_common.h"

// 系统对象通知用操作码区分可合并的更新和必须重新读取的失效。
enum {
  // 接收方将通知携带的字段合入本地缓存。
  UPDATE_OBJ,
  // 接收方删除同名副本，不推断对象是否仍存在。
  INVALIDATE_OBJ,
};

// 表示缓存中有可返回的对象数据。
#define CACHE_FLAG_DATA           0x01
// 表示属性集完整，可以满足整组属性读取。
#define CACHE_FLAG_XATTRS         0x02
// 大小和修改时间作为一组有效。
#define CACHE_FLAG_META           0x04
// 本次携带属性增删操作，不能单独满足全量属性查询。
#define CACHE_FLAG_MODIFY_XATTRS  0x08
// 对象版本可用于同标签下的新旧判断。
#define CACHE_FLAG_OBJV           0x10

// 系统对象的大小和修改时间共用一个缓存有效位。
struct ObjectMetaInfo {
  // 对象长度以字节计，空对象也可能具有有效元数据。
  uint64_t size;
  // 保存对象修改的实时时刻，与本地缓存计时分开。
  real_time mtime;

  // 默认长度为零，是否可用由外层标志决定。
  ObjectMetaInfo() : size(0) {}

  // 按版本二布局依次写入长度和时间。
  void encode(bufferlist& bl) const {
    ENCODE_START(2, 2, bl);
    encode(size, bl);
    encode(mtime, bl);
    ENCODE_FINISH(bl);
  }
  // 兼容旧封装，按写入顺序还原两个字段。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, bl);
    decode(size, bl);
    decode(mtime, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<ObjectMetaInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(ObjectMetaInfo)

// 系统对象缓存与更新通知共用此载荷，字段有效性由状态和标志决定。
struct ObjectCacheInfo {
  // 记录底层操作状态，找不到对象时可保留负结果。
  int status = 0;
  // 查询掩码与这些位逐项匹配，初始不承诺任何字段有效。
  uint32_t flags = 0;
  // 随通知编码的纪元字段，本地合并时不以它判断版本先后。
  uint64_t epoch = 0;
  // 供系统对象读路径直接复制的正文。
  bufferlist data;
  // 全量更新时保存完整属性，增量更新时只列出待写键值。
  std::map<std::string, bufferlist> xattrs;
  // 增量删除按键名生效，先删再应用待写属性。
  std::map<std::string, bufferlist> rm_xattrs;
  // 按元数据有效位成组返回长度和修改时间。
  ObjectMetaInfo meta;
  // 版本由标签及序号组成，与缓存节点的本地代数独立。
  obj_version version = {};
  // 本机接纳更新的单调时刻，不随通知跨进程传输。
  ceph::coarse_mono_time time_added;

  // 新载荷初始状态成功且字段掩码为空。
  ObjectCacheInfo() = default;

  // 以第五版布局写入通知载荷，先保留原有字段顺序再追加扩展字段。
  void encode(bufferlist& bl) const {
    ENCODE_START(5, 3, bl);
    encode(status, bl);
    encode(flags, bl);
    encode(data, bl);
    encode(xattrs, bl);
    encode(meta, bl);
    // 删除表、纪元和版本按各自引入的先后排列。
    encode(rm_xattrs, bl);
    encode(epoch, bl);
    encode(version, bl);
    ENCODE_FINISH(bl);
  }
  // 根据发送端结构版本决定是否读取后加字段。
  void decode(bufferlist::const_iterator& bl) {
    DECODE_START_LEGACY_COMPAT_LEN(5, 3, 3, bl);
    decode(status, bl);
    decode(flags, bl);
    decode(data, bl);
    decode(xattrs, bl);
    decode(meta, bl);
    // 第二版起才有单独的属性删除表。
    if (struct_v >= 2)
      decode(rm_xattrs, bl);
    // 第四版起在属性删除表后读取纪元。
    if (struct_v >= 4)
      decode(epoch, bl);
    // 第五版起携带对象版本，旧格式不消费这一段。
    if (struct_v >= 5)
      decode(version, bl);
    DECODE_FINISH(bl);
  }
  void dump(Formatter *f) const;
  static std::list<ObjectCacheInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(ObjectCacheInfo)

// 网关之间传播的系统对象缓存通知，接收端按原始对象定位缓存键。
struct RGWCacheNotifyInfo {
  // 操作码决定合并载荷还是直接失效。
  uint32_t op;
  // 原始对象携带存储池和对象标识。
  rgw_raw_obj obj;
  // 更新时提供状态、有效位以及对应字段。
  ObjectCacheInfo obj_info;
  // 通知携带的字节偏移，本地合并接口不按它拼接正文。
  off_t ofs;
  // 随通知保留的命名空间字符串。
  std::string ns;

  // 默认操作码对应更新，偏移从对象开头算起。
  RGWCacheNotifyInfo() : op(0), ofs(0) {}

  // 在同一消息中依次封装操作、对象、载荷和位置字段。
  void encode(bufferlist& obl) const {
    ENCODE_START(2, 2, obl);
    encode(op, obl);
    encode(obj, obl);
    encode(obj_info, obl);
    encode(ofs, obl);
    encode(ns, obl);
    ENCODE_FINISH(obl);
  }
  // 还原通知后由系统对象服务分派操作码。
  void decode(bufferlist::const_iterator& ibl) {
    DECODE_START_LEGACY_COMPAT_LEN(2, 2, 2, ibl);
    decode(op, ibl);
    decode(obj, ibl);
    decode(obj_info, ibl);
    decode(ofs, ibl);
    decode(ns, ibl);
    DECODE_FINISH(ibl);
  }
  void dump(Formatter *f) const;
  static std::list<RGWCacheNotifyInfo> generate_test_instances();
};
WRITE_CLASS_ENCODER(RGWCacheNotifyInfo)
inline std::ostream& operator <<(std::ostream& m, const RGWCacheNotifyInfo& cni) {
  return m << "[op: " << cni.op << ", obj: " << cni.obj
	   << ", ofs" << cni.ofs << ", ns" << cni.ns << "]";
}


// 允许上层缓存把解析后的值绑定到一个或多个系统对象。
class RGWChainedCache {
public:
  // 派生实现负责自身资源和必要的注销。
  virtual ~RGWChainedCache() {}
  // 所有源校验通过后在主缓存写锁内同步接收数据。
  virtual void chain_cb(const std::string& key, void *data) = 0;
  // 任一源失效时按派生键删除结果。
  virtual void invalidate(const std::string& key) = 0;
  // 主缓存清空时一起丢弃所有派生值。
  virtual void invalidate_all() = 0;
  // 注销或主缓存析构时允许实现清除对服务的引用。
  virtual void unregistered() {}

  // 一次登记借用调用方的键和值，回调结束后只保留缓存地址和键副本。
  struct Entry {
    // 指向接收发布与失效回调的派生缓存。
    RGWChainedCache *cache;
    // 派生表的键可以与源对象名不同。
    const std::string& key;
    // 数据实际类型由派生缓存实现解释。
    void *data;

    // 组装同步登记参数，不接管键或数据的生命周期。
    Entry(RGWChainedCache *_c, const std::string& _k, void *_d) : cache(_c), key(_k), data(_d) {}
  };
};


// 每个源键同时维护缓存内容、淘汰位置与派生依赖。
struct ObjectCacheEntry {
  // 查询时按掩码复制的系统对象快照。
  ObjectCacheInfo info;
  // 指向淘汰队列中的同名节点，尾后位置表示未入队。
  std::list<std::string>::iterator lru_iter;
  // 上一次移到队尾时的全局操作序号。
  uint64_t lru_promotion_ts;
  // 本节点每接纳一次更新递增，供派生值发布前复查。
  uint64_t gen;
  // 每对地址和派生键对应一次逐项失效回调。
  std::vector<std::pair<RGWChainedCache *, std::string> > chained_entries;

  // 新建节点的提升序号和代数均从零起算。
  ObjectCacheEntry() : lru_promotion_ts(0), gen(0) {}
};

// 进程内系统对象缓存，将快速查询与按访问顺序淘汰分开维护。
class ObjectCache {
  // 以服务层生成的对象名定位缓存节点。
  std::unordered_map<std::string, ObjectCacheEntry> cache_map;
  // 队首优先淘汰，新增和提升都放在队尾。
  std::list<std::string> lru;
  // 统计已挂入队列的键数，按条目限制容量。
  unsigned long lru_size;
  // 每次实际加入或移到队尾后递增。
  unsigned long lru_counter;
  // 距上次提升超过此操作次数才重新排列。
  unsigned long lru_window;
  // 共享读取快照，独占修改映射、淘汰链、开关及回调登记。
  ceph::shared_mutex lock = ceph::make_shared_mutex("ObjectCache");
  // 借用服务上下文读取容量及过期配置。
  CephContext *cct;

  // 保存全量失效和注销的接收者，不持有其所有权。
  std::vector<RGWChainedCache *> chained_cache;

  // 关闭时拒绝查询、填充和派生登记。
  bool enabled;
  // 相对上次接纳更新的有效时长，零使按键查询跳过过期判断。
  ceph::timespan expiry;

  // 持写锁收缩队列并记录当前键的新位置。
  void touch_lru(const DoutPrefixProvider *dpp, const std::string& name, ObjectCacheEntry& entry,
		 std::list<std::string>::iterator& lru_iter);
  // 持写锁从淘汰队列摘除节点，映射项另由调用方删除。
  void remove_lru(const std::string& name, std::list<std::string>::iterator& lru_iter);
  // 按源节点的依赖表撤销派生值。
  void invalidate_lru(ObjectCacheEntry& entry);

  // 要求已持写锁，供停用和主动清空共用。
  void do_invalidate_all();

public:
  // 初始关闭，使用前由服务设置上下文和开关。
  ObjectCache() : lru_size(0), lru_counter(0), lru_window(0), cct(NULL), enabled(false) { }
  // 通知已登记的缓存解除服务关联。
  ~ObjectCache();
  // 成功时复制快照，未命中返回 -ENOENT，命中对象不存在的记录则返回 -ENODATA。
  int get(const DoutPrefixProvider *dpp, const std::string& name, ObjectCacheInfo& bl, uint32_t mask, rgw_cache_entry_info *cache_info);
  std::optional<ObjectCacheInfo> get(const DoutPrefixProvider *dpp, const std::string& name) {
    std::optional<ObjectCacheInfo> info{std::in_place};
    auto r = get(dpp, name, *info, 0, nullptr);
    return r < 0 ? std::nullopt : info;
  }

  template<typename F>
  void for_each(const F& f) {
    std::shared_lock l{lock};
    if (enabled) {
      auto now  = ceph::coarse_mono_clock::now();
      for (const auto& [name, entry] : cache_map) {
        if (expiry.count() && (now - entry.info.time_added) < expiry) {
          f(name, entry);
        }
      }
    }
  }

  // 合并有效字段，接受更新后可通过输出参数取得源键与代数。
  void put(const DoutPrefixProvider *dpp, const std::string& name, ObjectCacheInfo& bl, rgw_cache_entry_info *cache_info);
  // 只删除已有条目，返回值表示本次是否实际移除。
  bool invalidate_remove(const DoutPrefixProvider *dpp, const std::string& name);
  // 服务初始化时读取配置，调用方需在并发访问前完成设置。
  void set_ctx(CephContext *_cct) {
    cct = _cct;
    // 用配置容量的一半作为首次提升窗口，按操作数取整。
    lru_window = cct->_conf->rgw_cache_lru_size / 2;
    // 配置以秒计，查询时与单调时钟的时间差比较。
    expiry = std::chrono::seconds(cct->_conf.get_val<uint64_t>(
						"rgw_cache_expiry_interval"));
  }
  // 全部源键及代数匹配才同步发布派生值。
  bool chain_cache_entry(const DoutPrefixProvider *dpp,
                         std::initializer_list<rgw_cache_entry_info*> cache_info_entries,
			 RGWChainedCache::Entry *chained_entry);

  // 关闭缓存同时使已有副本全部失效。
  void set_enabled(bool status);

  // 注册接收全量失效的派生缓存。
  void chain_cache(RGWChainedCache *cache);
  // 从全量回调列表解除登记。
  void unchain_cache(RGWChainedCache *cache);
  // 清空源表及已注册的派生缓存，保留开关状态。
  void invalidate_all();
};
