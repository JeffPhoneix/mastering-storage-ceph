#pragma once

#include "rgw_common.h"
#include "rgw_aio.h"

// D4N 将对象修改时间按秒转换为字符串，供命中时恢复对象状态。
constexpr char RGW_CACHE_ATTR_MTIME[] = "user.rgw.mtime";
// 对象纪元与下方的版本实例标识分别保存。
constexpr char RGW_CACHE_ATTR_EPOCH[] = "user.rgw.epoch";
// 对象状态中的长度以字节记录。
constexpr char RGW_CACHE_ATTR_OBJECT_SIZE[] = "user.rgw.object_size";
// 单独保存计量字节数，允许它与存储长度不同。
constexpr char RGW_CACHE_ATTR_ACCOUNTED_SIZE[] = "user.rgw.accounted_size";
// 读取时字符串“1”表示分段上传对象。
constexpr char RGW_CACHE_ATTR_MULTIPART[] = "user.rgw.multipart";
// 保留对象键所属的命名空间。
constexpr char RGW_CACHE_ATTR_OBJECT_NS[] = "user.rgw.object_ns";
// 恢复对象归属时使用桶名，缓存键中另有桶标识。
constexpr char RGW_CACHE_ATTR_BUCKET_NAME[] = "user.rgw.bucket_name";
// 对象带实例时记录其版本标识。
constexpr char RGW_CACHE_ATTR_VERSION_ID[] = "user.rgw.version_id";
// 用来源区域的短标识恢复对象状态。
constexpr char RGW_CACHE_ATTR_SOURC_ZONE[] = "user.rgw.source_zone";
// 供缓存策略保存和恢复块的本地权重。
constexpr char RGW_CACHE_ATTR_LOCAL_WEIGHT[] = "user.rgw.localWeight";
// 恢复时区分删除标记与普通对象版本。
constexpr char RGW_CACHE_ATTR_DELETE_MARKER[] = "user.rgw.deleteMarker";
// 标识已判定失效的缓存副本。
constexpr char RGW_CACHE_ATTR_INVALID[] = "user.rgw.invalid";
// 脏标记用于追踪待回写数据，回写成功后策略可将它清零。
constexpr char RGW_CACHE_ATTR_DIRTY[] = "user.rgw.dirty";

// D4N 用此字符分隔桶标识、版本、对象名以及块偏移和长度。
constexpr char CACHE_DELIM = '#';

namespace rgw { namespace cache {

// 从缓存恢复对象级记录，固态盘驱动通过末尾引用传入失效标记。
typedef std::function<void(const DoutPrefixProvider* dpp, const std::string& key, const std::string& version, bool deleteMarker, uint64_t size, 
			    time_t creationTime, const rgw_user user, const std::string& etag, const std::string& bucket_name, const std::string& bucket_id,
			    const rgw_obj_key& obj_key, optional_yield y, std::string& restore_val)> ObjectDataCallback;

// 以字节偏移和长度恢复块记录，另传版本、脏状态和可供恢复的本地权重。
typedef std::function<void(const DoutPrefixProvider* dpp, const std::string& key, uint64_t offset, uint64_t len, const std::string& version,
        bool dirty, optional_yield y, std::string& restore_val)> BlockDataCallback;

// 描述驱动当前使用的缓存分区及容量预留。
struct Partition {
  // 分区名称供调用方区分缓存区域。
  std::string name;
  // 记录分区配置中的存储类型。
  std::string type;
  // 指定缓存存放位置，文件驱动以此定位目录。
  std::string location;
  // 预留字节数，固态盘驱动报告可用空间时予以扣除。
  uint64_t reserve_size;
};

// D4N 通过此接口访问缓存介质，缓存写入成功本身不能确认桶索引更新。
class CacheDriver {
  public:
    // 具体介质的准备工作由实现和初始化入口负责。
    CacheDriver() {}
    // 支持通过基类指针释放具体驱动。
    virtual ~CacheDriver() = default;

    // 在读写前初始化对应介质，负值表示准备失败。
    virtual int initialize(const DoutPrefixProvider* dpp) = 0;
    // 按缓存键写入指定字节数的数据及随附属性，调用方可传协程上下文。
    virtual int put(const DoutPrefixProvider* dpp, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, optional_yield y) = 0;
    // 按字节偏移和长度读取缓存，数据与属性经两个输出参数返回。
    virtual int get(const DoutPrefixProvider* dpp, const std::string& key, off_t offset, uint64_t len, bufferlist& bl, rgw::sal::Attrs& attrs, optional_yield y) = 0;
    // 向限流器提交读操作，成本用于限流，编号用于匹配完成项，返回列表可来自先前请求。
    virtual rgw::AioResultList get_async (const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, off_t ofs, uint64_t len, uint64_t cost, uint64_t id) = 0;
    // 提交数据和属性后仍须收集完成项，调用方可用排空接口等待全部在途操作。
    virtual rgw::AioResultList put_async(const DoutPrefixProvider* dpp, optional_yield y, rgw::Aio* aio, const std::string& key, const bufferlist& bl, uint64_t len, const rgw::sal::Attrs& attrs, uint64_t cost, uint64_t id) = 0;
    // 向同一缓存键追加数据，接口未提供随机写偏移。
    virtual int append_data(const DoutPrefixProvider* dpp, const::std::string& key, const bufferlist& bl_data, optional_yield y) = 0;
    // 删除指定缓存键对应的数据，底层对象删除由其他路径负责。
    virtual int delete_data(const DoutPrefixProvider* dpp, const::std::string& key, optional_yield y) = 0;
    // 将缓存数据从旧键迁移到新键，具体支持程度取决于驱动。
    virtual int rename(const DoutPrefixProvider* dpp, const::std::string& oldKey, const::std::string& newKey, optional_yield y) = 0;
    // 将该键的缓存属性读入调用方提供的集合。
    virtual int get_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& attrs, optional_yield y) = 0;
    // 批量设置随缓存数据保存的属性。
    virtual int set_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) = 0;
    // 按给定键值更新已有缓存的属性，具体合并规则由实现决定。
    virtual int update_attrs(const DoutPrefixProvider* dpp, const std::string& key, const rgw::sal::Attrs& attrs, optional_yield y) = 0;
    // 根据删除集合选择要移除的属性。
    virtual int delete_attrs(const DoutPrefixProvider* dpp, const std::string& key, rgw::sal::Attrs& del_attrs, optional_yield y) = 0;
    // 按属性名读取单项值，通过字符串引用返回。
    virtual int get_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, std::string& attr_val, optional_yield y) = 0;
    // 单独写入标记或权重时无需传递对象正文。
    virtual int set_attr(const DoutPrefixProvider* dpp, const std::string& key, const std::string& attr_name, const std::string& attr_val, optional_yield y) = 0;

    /* Partition */
    // 按值返回当前分区的配置快照。
    virtual Partition get_current_partition_info(const DoutPrefixProvider* dpp) = 0;
    // 报告可供缓存使用的空间，文件驱动以字节计。
    virtual uint64_t get_free_space(const DoutPrefixProvider* dpp, optional_yield y) = 0;

    /* Data Recovery from Cache */
    // 恢复策略可分别接收对象和块记录，是否扫描并回调由具体介质实现决定。
    virtual int restore_blocks_objects(const DoutPrefixProvider* dpp, ObjectDataCallback obj_func, BlockDataCallback block_func) = 0;
};

} } // namespace rgw::cache

