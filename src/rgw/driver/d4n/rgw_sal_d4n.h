// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2022 Red Hat, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation. See file COPYING.
 *
 */

#pragma once

#include "rgw_sal_filter.h"
#include "rgw_sal.h"
#include "rgw_role.h"
#include "common/dout.h" 
#include "rgw_aio_throttle.h"
#include "rgw_ssd_driver.h"
#include "rgw_redis_driver.h"

#include "driver/d4n/d4n_directory.h"
#include "driver/d4n/d4n_policy.h"

#include <boost/intrusive/list.hpp>
#include <boost/asio/io_context.hpp>
#include <boost/asio/detached.hpp>
#include <boost/redis/connection.hpp>

#include <fmt/core.h>

namespace rgw::d4n {
  // 由策略驱动管理本地块淘汰和脏对象回写。
  class PolicyDriver;
}

namespace rgw { namespace sal {

// 用桶实例 ID、缓存版本和对象名构造头键，分别转义以免内容与分隔符混淆。
inline std::string get_cache_block_prefix(rgw::sal::Object* object, const std::string& version)
{
  return fmt::format("{}{}{}{}{}", url_encode(object->get_bucket()->get_bucket_id(), true), CACHE_DELIM, url_encode(version, true), CACHE_DELIM, url_encode(object->get_name(), true));
}

// 正文键在头键后追加块起始字节和实际字节数，尾块也按真实长度定位。
inline std::string get_key_in_cache(const std::string& prefix, const std::string& offset, const std::string& len)
{
  return fmt::format("{}{}{}{}{}", prefix, CACHE_DELIM, offset, CACHE_DELIM, len);
}

using boost::redis::connection;

// 在下一层 SAL 驱动外组合本地 SSD、Redis 目录和缓存策略。
class D4NFilterDriver : public FilterDriver {
  private:
    // 目录和策略共用的异步连接，取消任务也会持有它。
    std::shared_ptr<connection> conn;
    // 独占本地缓存分区，头属性和正文块分别存放。
    std::unique_ptr<rgw::cache::CacheDriver> cacheDriver;
    // 以桶和对象为范围，按时间排列待回写版本。
    std::unique_ptr<rgw::d4n::ObjectDirectory> objDir;
    // 从桶、对象标识、字节偏移和长度查版本及所在网关。
    std::unique_ptr<rgw::d4n::BlockDirectory> blockDir;
    // 为列桶维护按名字排序的集合。
    std::unique_ptr<rgw::d4n::BucketDirectory> bucketDir;
    // 管理块引用和淘汰顺序，另有按对象组织的回写队列。
    std::unique_ptr<rgw::d4n::PolicyDriver> policyDriver;
    // 借用网关的事件循环，连接运行期间须保持有效。
    boost::asio::io_context& io_context;
    // 初始为非协程上下文，构造策略时传入。
    optional_yield y;

    // Redis connection pool
    // 此成员供流水线取用，初始化中传给目录的是同名局部变量。
    std::shared_ptr<rgw::d4n::RedisPool> redis_pool;

  public:
    // 接收下层驱动和事件循环，管理模式随分区配置传给 SSD。
    D4NFilterDriver(Driver* _next, boost::asio::io_context& io_context, bool admin);
    // 成员按各自所有权析构，显式停机另走 shutdown。
    virtual ~D4NFilterDriver();

    // 建立目录连接并把下层驱动交给回写策略。
    virtual int initialize(CephContext *cct, const DoutPrefixProvider *dpp) override;
    // 返回持有下层用户的过滤对象。
    virtual std::unique_ptr<User> get_user(const rgw_user& u) override;

    // 按键创建尚未显式绑定过滤桶的对象。
    virtual std::unique_ptr<Object> get_object(const rgw_obj_key& k) override;
    // 用现有桶信息包装下层句柄。
    virtual std::unique_ptr<Bucket> get_bucket(const RGWBucketInfo& i) override;
    // 以返回码判定是否加载成功，失败时输出也可能已有包装。
    int load_bucket(const DoutPrefixProvider* dpp, const rgw_bucket& b,
                  std::unique_ptr<Bucket>* bucket, optional_yield y) override;
    // 返回的写入器独占下层写入器，借用的目标对象须在写入期间保持有效。
    virtual std::unique_ptr<Writer> get_atomic_writer(const DoutPrefixProvider *dpp,
				  optional_yield y,
				  rgw::sal::Object* obj,
				  const ACLOwner& owner,
				  const rgw_placement_rule *ptail_placement_rule,
				  uint64_t olh_epoch,
				  const std::string& unique_tag) override;
    // 借用分区驱动读写实际字节和扩展属性。
    rgw::cache::CacheDriver* get_cache_driver() { return cacheDriver.get(); }
    // 借用版本目录查询同名对象的各个实例。
    rgw::d4n::ObjectDirectory* get_obj_dir() { return objDir.get(); }
    // 借用块目录定位头或正文块。
    rgw::d4n::BlockDirectory* get_block_dir() { return blockDir.get(); }
    // 借用桶目录枚举缓存中的名字。
    rgw::d4n::BucketDirectory* get_bucket_dir() { return bucketDir.get(); }
    // 借用策略驱动管理引用、空间和回写。
    rgw::d4n::PolicyDriver* get_policy_driver() { return policyDriver.get(); }
    // 保存可让出执行权的上下文供驱动后续使用。
    void save_y(optional_yield y) { this->y = y; }
    // 复制共享指针，让流水线持有连接。
    std::shared_ptr<connection> get_conn() { return conn; }
    // 返回驱动成员中的可选连接池。
    std::shared_ptr<rgw::d4n::RedisPool> get_redis_pool() { return redis_pool; }
    // 派发取消请求并释放缓存组件，随后关闭下层。
    void shutdown() override;
};

// 用户操作沿用过滤基类的转发路径。
class D4NFilterUser : public FilterUser {
  private:
    // 借用创建此用户包装的驱动。
    D4NFilterDriver* driver;

  public:
    // 接管下层用户句柄，不接管驱动。
    D4NFilterUser(std::unique_ptr<User> _next, D4NFilterDriver* _driver) : 
      FilterUser(std::move(_next)),
      driver(_driver) {}
    // 下层用户随包装一起释放。
    virtual ~D4NFilterUser() = default;
};

// 在桶级合并两种列举结果，并在删桶时清理缓存目录。
class D4NFilterBucket : public FilterBucket {
  private:
    // 先收集名字和版本标志，再批量读取头信息。
    struct rgw_bucket_list_entries{
      // 保存原始名字和可选实例，供构造目录键和返回项。
      rgw_obj_key key;
      // 展开版本时填写当前或历史标志，普通名字分支未显式赋值。
      uint16_t flags;
    };
    // 从所属驱动取得各目录和淘汰策略。
    D4NFilterDriver* filter;
    // 置位后跳过下层列举，只有启用写缓存才会从目录填充结果。
    bool cache_request{false};
    // 删桶前开启，要求列举时留下头记录。
    bool return_blocks{false}; // indicates whether dir_blocks should be populated
    // 按目录对象名保存头，删桶据此判断是否需要使脏版本失效。
    std::unordered_map<std::string, rgw::d4n::CacheBlock> dir_blocks; // for use in bucket removal

  public:
    // 接管下层桶，并保留创建对象包装所需的驱动。
    D4NFilterBucket(std::unique_ptr<Bucket> _next, D4NFilterDriver* _filter) :
      FilterBucket(std::move(_next)),
      filter(_filter) {}
    // 销毁桶包装时一并释放暂存的头记录。
    virtual ~D4NFilterBucket() = default;
   
    // 让对象保留当前过滤桶，以便形成缓存键。
    virtual std::unique_ptr<Object> get_object(const rgw_obj_key& key) override;
    // 按前缀、分隔符和续列标记取一页，普通请求还会查下层。
    virtual int list(const DoutPrefixProvider* dpp, ListParams& params, int max,
		   ListResults& results, optional_yield y) override;
    // 未授权删除子项时遇到对象返回桶非空。
    virtual int remove(const DoutPrefixProvider* dpp, bool delete_children,
		       optional_yield y) override;
    // 建桶由下层完成，缓存名字在写对象时登记。
    virtual int create(const DoutPrefixProvider* dpp,
                       const CreateParams& params,
                       optional_yield y) override;
    // 缓存桶键不存在时仍须检查下层。
    virtual int check_empty(const DoutPrefixProvider* dpp, optional_yield y) override;
    // 包装上传会话以便在合并完成后缓存对象头。
    virtual std::unique_ptr<MultipartUpload> get_multipart_upload(
				const std::string& oid,
				std::optional<std::string> upload_id=std::nullopt,
				ACLOwner owner={}, ceph::real_time mtime=real_clock::now()) override;
    // 标记本桶句柄上的缓存专用列举请求。
    virtual void set_cache_request() override { cache_request = true; }
};

// 在对象句柄上关联目录版本、属性命中状态和复制目标。
class D4NFilterObject : public FilterObject {
  private:
    // 借用驱动访问本地分区及共享目录。
    D4NFilterDriver* driver;
    // 区分同名内容的缓存版本，可能不同于对外的 null 实例。
    std::string version;
    // 读操作保存的头键，供异步完成时还原正文块键。
    std::string prefix;
    // 回源后暂存下层对象标识以提取实际实例。
    rgw_obj obj;
    // 复制时借用目标对象，供读回调写入另一套块键。
    rgw::sal::Object* dest_object{nullptr}; //for copy-object
    // 与目标对象一起标识复制路径和目标桶范围。
    rgw::sal::Bucket* dest_bucket{nullptr}; //for copy-object
    // 从头属性恢复，决定是否交由下层解析分段范围。
    bool multipart{false};
    // 创建删除标记时置位，随后写入头目录。
    bool delete_marker{false};
    // 成功取得本地头引用后置位，独立于属性读取结果。
    bool exists_in_cache{false};
    // 写完下层后可要求状态加载绕过旧缓存。
    bool load_from_store{false};
    // 已回填过属性时复用当前句柄的状态。
    bool attrs_read_from_cache{false};
    // 限制对象操作在缓存未命中时回源。
    bool cache_request{false};

  public:
    // 将缓存异步读和下层迭代读接到同一客户端回调。
    struct D4NFilterReadOp : FilterReadOp {
      public:
	// 回源时分别处理请求区间内的数据和对齐后的缓存块。
	class D4NFilterGetCB: public RGWGetDataCB {
	  private:
	    // 借用驱动为源块及复制目标分配空间。
	    D4NFilterDriver* filter;
	    // 读取源版本、桶和可能存在的复制目标。
	    D4NFilterObject* source;
	    // 复制可传空指针，此时只走缓存写入。
	    RGWGetDataCB* client_cb;
	    // 首块跳过字节数、从对齐起点到请求末尾的长度及预留的末偏移。
	    int64_t start_ofs = 0, len = 0, end_ofs = 0;
      // 下一块待写入缓存的对象内字节位置。
      int64_t adjusted_start_ofs{0};
      // 预留结束位置，实际回源上界由 iterate 传给下层。
      int64_t adjusted_end_ofs{0};
	    // 跨回调拼接未满一块的字节。
	    bufferlist bl_rem;
	    // 收尾时置位，只刷余量和目录，避免重复交付。
	    bool last_part{false};
	    // 关闭后保留向客户端转发数据的路径。
	    bool write_to_cache{true};
	    // 借用迭代请求的日志上下文。
	    const DoutPrefixProvider* dpp;
	    // 指向本次迭代的让出上下文，仅在该调用期间使用。
	    optional_yield* y;
      // 对齐区间内从零开始的块序号和总块数。
      int part_num{0}, num_parts{0};
      // 仅累计本回调在末段裁剪前转发的字节，不含已从本地命中的前段。
      int len_sent = 0;
      // 分别暂存源和目标成功写入的块，收尾时批量登记。
      std::vector<rgw::d4n::CacheBlock> blocks, dest_blocks;

	  public:
	    // 先绑定来源，客户端及范围在迭代开始时设置。
	    D4NFilterGetCB(D4NFilterDriver* _filter, D4NFilterObject* _source) : filter(_filter),
												        source(_source) {}

	    // 按范围转交内容，同时累积可复用的完整块。
	    int handle_data(bufferlist& bl, off_t bl_ofs, off_t bl_len) override;
	    // 绑定本次回源的接收者和借用的请求上下文。
	    void set_client_cb(RGWGetDataCB* client_cb, const DoutPrefixProvider* dpp, optional_yield* y) { 
              this->client_cb = client_cb; 
              this->dpp = dpp;
              this->y = y;
            }
	    // 设置首块中请求起点之前的字节数。
	    void set_start_ofs(uint64_t ofs) { this->start_ofs = ofs; }
      // 设置从首块边界算起的长度上限。
      void set_len(uint64_t len) { this->len = len; }
      // 从尚未命中的块边界开始填充。
      void set_adjusted_start_ofs(uint64_t adjusted_start_ofs) { this->adjusted_start_ofs = adjusted_start_ofs; }
      // 计入先前已从本地读取的块。
      void set_part_num(uint64_t part_num) { this->part_num = part_num; }
      // 用总块数识别最后一段。
      void set_num_parts(uint64_t num_parts) { this->num_parts = num_parts; }
	    // 即使余量为空也要触发目录批处理。
	    int flush_last_part();
	    // 禁止后续回调写本地缓存。
	    void bypass_cache_write() { this->write_to_cache = false; }
	};

	// 借用源对象以在准备和异步完成之间共享版本。
	D4NFilterObject* source;

	// 持有下层读操作和专属的回源回调。
	D4NFilterReadOp(std::unique_ptr<ReadOp> _next, D4NFilterObject* _source) : FilterReadOp(std::move(_next)),
										   source(_source) 
        {
          // 回调跨多次数据交付保存未满块的余量。
          cb = std::make_unique<D4NFilterGetCB>(source->driver, source);
	}
	// 回调和限流器的生命周期随读操作结束。
	virtual ~D4NFilterReadOp() = default;

	// 获取对象头并检查条件，分段请求可能转交下层。
	virtual int prepare(optional_yield y, const DoutPrefixProvider* dpp) override;
	// 两端都是包含在内的对象字节偏移。
	virtual int iterate(const DoutPrefixProvider* dpp, int64_t ofs, int64_t end,
			     RGWGetDataCB* cb, optional_yield y) override;
	// 先查本地属性表，缺少指定键再询问下层。
	virtual int get_attr(const DoutPrefixProvider* dpp, const char* name,
			      bufferlist& dest, optional_yield y) override;

      private:
	// 缓存命中时直接接收有序数据，复制时可为空。
	RGWGetDataCB* client_cb;
	// 下层迭代借用此回调，对齐的数据由它拆分和缓存。
	std::unique_ptr<D4NFilterGetCB> cb;
        // 限流器拥有在途节点，SSD 完成回调借用它和节点，退出迭代前须排空。
        std::unique_ptr<rgw::Aio> aio;
	// 下一次可交付的绝对字节位置，首块可能从中间开始。
	uint64_t offset = 0; // next offset to write to client
        // 接管乱序完成的节点，连续交付后逐个释放，余项随列表析构。
        rgw::AioResultList completed; // completed read results, sorted by offset
	// 以交付偏移为键，记录实际缓存块的起点和长度供归还引用。
	std::unordered_map<uint64_t, std::pair<uint64_t,uint64_t>> blocks_info;

	// 合并已完成批次并仅交付连续区间。
	int flush(const DoutPrefixProvider* dpp, rgw::AioResultList&& results, optional_yield y);
	// 排空在途请求并丢弃这一批结果。
	void cancel();
	// 等待在途读结束并归还剩余引用，返回零不保证所有偏移都已连续交付。
	int drain(const DoutPrefixProvider* dpp, optional_yield y);
    };

    // 根据头的脏状态及实例选择删除标记、目录清理或下层删除。
    struct D4NFilterDeleteOp : FilterDeleteOp {
      // 借用被删对象以区分请求实例和缓存版本。
      D4NFilterObject* source;

      // 保留下层操作以转发参数并接收删除结果。
      D4NFilterDeleteOp(std::unique_ptr<DeleteOp> _next, D4NFilterObject* _source) : FilterDeleteOp(std::move(_next)),
										     source(_source) {}
      // 随包装销毁下层删除操作。
      virtual ~D4NFilterDeleteOp() = default;

      // 按请求标志执行删除，返回值与版本结果分开传递。
      virtual int delete_obj(const DoutPrefixProvider* dpp, optional_yield y, uint32_t flags) override;
    };

    // 包装仅按键构造的下层对象。
    D4NFilterObject(std::unique_ptr<Object> _next, D4NFilterDriver* _driver) : FilterObject(std::move(_next)),
									      driver(_driver) {}
    // 保留过滤桶供缓存和目录操作取桶标识。
    D4NFilterObject(std::unique_ptr<Object> _next, Bucket* _bucket, D4NFilterDriver* _driver) : FilterObject(std::move(_next), _bucket),
											       driver(_driver) {}
    // 复制基类对象，派生类的命中标志重新初始化。
    D4NFilterObject(D4NFilterObject& _o, D4NFilterDriver* _driver) : FilterObject(_o),
								    driver(_driver) {}
    // 销毁包装不负责删除缓存数据。
    virtual ~D4NFilterObject() = default;

    // 复制源内容，分段对象或只读缓存走下层复制。
    virtual int copy_object(const ACLOwner& owner,
                              const rgw_user& remote_user,
                              req_info* info,
                              const rgw_zone_id& source_zone,
                              rgw::sal::Object* dest_object,
                              rgw::sal::Bucket* dest_bucket,
                              rgw::sal::Bucket* src_bucket,
                              const rgw_placement_rule& dest_placement,
                              ceph::real_time* src_mtime,
                              ceph::real_time* mtime,
                              const ceph::real_time* mod_ptr,
                              const ceph::real_time* unmod_ptr,
                              bool high_precision_time,
                              const char* if_match,
                              const char* if_nomatch,
                              const char* dest_if_match,
                              const char* dest_if_nomatch,
                              AttrsMod attrs_mod,
                              bool copy_if_newer,
                              Attrs& attrs,
                              RGWObjCategory category,
                              uint64_t olh_epoch,
                              boost::optional<ceph::real_time> delete_at,
                              std::string* version_id,
                              std::string* tag,
                              std::string* etag,
                              void (*progress_cb)(off_t, void *),
                              void* progress_data,
                              rgw::sal::DataProcessorFactory* dp_factory,
                              const DoutPrefixProvider* dpp,
                              optional_yield y) override;

    // 返回下层逻辑名，构建实例目录键时另取 OID。
    virtual const std::string &get_name() const override { return next->get_name(); }
    // 回源时沿用调用者是否跟随逻辑头的选择。
    virtual int load_obj_state(const DoutPrefixProvider *dpp, optional_yield y,
                             bool follow_olh = true) override;
    // 批量设置和删除属性，两组指针均可为空。
    virtual int set_obj_attrs(const DoutPrefixProvider* dpp, Attrs* setattrs,
                            Attrs* delattrs, optional_yield y, uint32_t flags) override;
    // 恢复缓存头或从后端读取并尝试填充。
    virtual int get_obj_attrs(optional_yield y, const DoutPrefixProvider* dpp) override;
    // 更新单个属性，回源时透传日志标志。
    virtual int modify_obj_attrs(const char* attr_name, bufferlist& attr_val,
                               optional_yield y, const DoutPrefixProvider* dpp,
			       uint32_t flags = rgw::sal::FLAG_LOG_OP) override;
    // 删除单个属性，缓存命中时检查当前属性表。
    virtual int delete_obj_attrs(const DoutPrefixProvider* dpp, const char* attr_name,
                               optional_yield y) override;
    // 返回下层句柄当前保存的修改时间。
    virtual ceph::real_time get_mtime(void) const override { return next->get_mtime(); };

    // 创建带范围裁剪和异步排序的读操作。
    virtual std::unique_ptr<ReadOp> get_read_op() override;
    // 创建区分干净对象和待回写对象的删除操作。
    virtual std::unique_ptr<DeleteOp> get_delete_op() override;
    // 复制对象包装时继续借用同一个驱动。
    virtual std::unique_ptr<Object> clone() override {
      return std::make_unique<D4NFilterObject>(*this, driver);
    }

    // 保存构造缓存键所用的版本。
    void set_object_version(const std::string& version) { this->version = version; }
    // 取版本副本供读写期间固定键名。
    const std::string get_object_version() { return this->version; }

    // 保存读操作采用的缓存前缀。
    void set_prefix(const std::string& prefix) { this->prefix = prefix; }
    // 供完成回调按块边界复原键。
    const std::string get_prefix() { return this->prefix; }
    // 返回一表示命中，零表示未命中，删除标记返回负错误码。
    int get_obj_attrs_from_cache(const DoutPrefixProvider* dpp, optional_yield y);
    // 把状态编码进属性表，供无正文的缓存头保存。
    void set_attrs_from_obj_state(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs, bool dirty = false);
    // 优先取实例，无实例且未指定版本时使用对象标签。
    int calculate_version(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, rgw::sal::Attrs& attrs);
    // 登记最新别名或实例头，脏的最新版本还要进入列举集合。
    int set_head_obj_dir_entry(const DoutPrefixProvider* dpp, std::vector<std::string>* exec_responses, optional_yield y, bool is_latest_version = true, bool dirty = false);
    // 按对象大小重建每块的目录范围和所在网关。
    int set_data_block_dir_entries(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, bool dirty = false);
    // 按给定缓存版本清理正文，遇负错误即停止。
    int delete_data_block_cache_entries(const DoutPrefixProvider* dpp, optional_yield y, std::string& version, bool dirty = false);
    // 输出目录记录和本地头键，遇删除标记时即使有记录也返回假。
    bool check_head_exists_in_cache_get_oid(const DoutPrefixProvider* dpp, std::string& head_oid_in_cache, rgw::sal::Attrs& attrs, rgw::d4n::CacheBlock& blk, optional_yield y);
    // 仅复制期间提供目标桶。
    rgw::sal::Bucket* get_destination_bucket(const DoutPrefixProvider* dpp) { return dest_bucket;}
    // 复制目标为空时读回调无需另写副本。
    rgw::sal::Object* get_destination_object(const DoutPrefixProvider* dpp) { return dest_object; }
    // 指示缓存头是否记录分段上传。
    bool is_multipart() { return multipart; }
    // 为加密对象编码各块字节数。
    int set_attr_crypt_parts(const DoutPrefixProvider* dpp, optional_yield y, rgw::sal::Attrs& attrs);
    // 建立零长度脏头并排队回写删除标记。
    int create_delete_marker(const DoutPrefixProvider* dpp, optional_yield y);
    // 查询本句柄是否正在表示删除标记。
    bool is_delete_marker() { return delete_marker; }
    // 取得过本地头引用即返回真，不能据此排除删除标记或属性读取失败。
    bool exists(void) override { if (exists_in_cache) { return true;} return next->exists(); };
    // 查看状态加载是否强制回源。
    bool load_obj_from_store() { return load_from_store; }
    // 控制后续状态加载是否跳过缓存。
    void set_load_obj_from_store(bool load_from_store) { this->load_from_store = load_from_store; }
    // 删除本地内容后再移除策略记录。
    int delete_cache_entry(const DoutPrefixProvider* dpp, const std::string key, optional_yield y);
    // 标记仅访问缓存的对象请求。
    virtual void set_cache_request() override { cache_request = true; }
    // 供读写及删除操作选择是否允许访问下层。
    bool is_cache_request() { return cache_request; }
};

// 原子写入器在准备阶段选定正文去向，在完成阶段发布头。
class D4NFilterWriter : public FilterWriter {
  private:
    // 借用驱动操作本地分区和回写队列。
    D4NFilterDriver* driver; 
    // 指向基类保存的同一个 D4N 目标对象。
    D4NFilterObject* object;
    // 请求期间用于缓存调用的日志上下文。
    const DoutPrefixProvider* dpp;
    // 记录工厂是否按原子方式构造此包装。
    bool atomic;
    // 流式处理没有单独的让出参数，沿用构造时的上下文。
    optional_yield y;
    // 由 prepare 读取一次，后续各阶段沿用该开关。
    bool d4n_writecache;
    // 保留新版本，防止条件检查读回旧头后丢失新键。
    std::string version;
    // 覆盖前找到的旧头键，新脏对象登记后尝试使之失效。
    std::string prev_oid_in_cache;

  public:
    // 未显式指定原子标志时默认关闭该标志。
    D4NFilterWriter(std::unique_ptr<Writer> _next, D4NFilterDriver* _driver, Object* _obj, 
	const DoutPrefixProvider* _dpp, optional_yield _y) : FilterWriter(std::move(_next), _obj),
							     driver(_driver),
							     dpp(_dpp), atomic(false), y(_y) { object = static_cast<D4NFilterObject*>(obj); }
    // 原子写工厂传入真，并把下层写入器移交给基类。
    D4NFilterWriter(std::unique_ptr<Writer> _next, D4NFilterDriver* _driver, Object* _obj, 
	const DoutPrefixProvider* _dpp, bool _atomic, optional_yield _y) : FilterWriter(std::move(_next), _obj),
									   driver(_driver),
									   dpp(_dpp), atomic(_atomic), y(_y) { object = static_cast<D4NFilterObject*>(obj); }
    // 销毁写入器不会在此额外调用完成接口。
    virtual ~D4NFilterWriter() = default;

    // 校验缓存模式并准备版本或下层写入器。
    virtual int prepare(optional_yield y);
    // 按字节偏移接收正文，空缓冲用于结束数据流。
    virtual int process(bufferlist&& data, uint64_t offset) override;
    // 直写先完成下层再缓存头，普通写缓存只登记回写任务，仅缓存请求不排队。
    virtual int complete(size_t accounted_size, const std::string& etag,
			 ceph::real_time *mtime, ceph::real_time set_mtime,
			 std::map<std::string, bufferlist>& attrs,
			 const std::optional<rgw::cksum::Cksum>& cksum,
			 ceph::real_time delete_at,
			 const char *if_match, const char *if_nomatch,
			 const std::string *user_data,
			 rgw_zone_set *zones_trace, bool *canceled,
			 const req_context& rctx,
			 uint32_t flags) override;
   // 返回构造标志，正文分流另看写缓存开关。
   bool is_atomic() { return atomic; };
   // 返回本次写入借用的请求上下文。
   const DoutPrefixProvider* get_dpp() { return this->dpp; } 
};

// 分段上传在下层合并成功后只填充缓存头。
class D4NFilterMultipartUpload : public FilterMultipartUpload {
private:
  // 借用驱动登记合并结果的缓存位置。
  D4NFilterDriver* driver;
public:
  // 接管下层上传句柄并关联过滤桶。
  D4NFilterMultipartUpload(std::unique_ptr<MultipartUpload> _next, Bucket* _b, D4NFilterDriver* driver) :
    FilterMultipartUpload(std::move(_next), _b),
    driver(driver) {}
  // 下层会话句柄随包装释放。
  virtual ~D4NFilterMultipartUpload() = default;

  // 将分段及前缀处理结果交给下层，随后刷新对象头。
  virtual int complete(const DoutPrefixProvider *dpp,
				    optional_yield y, CephContext* cct,
				    std::map<int, std::string>& part_etags,
				    std::list<rgw_obj_index_key>& remove_objs,
				    uint64_t& accounted_size, bool& compressed,
				    RGWCompressionInfo& cs_info, off_t& ofs,
				    std::string& tag, ACLOwner& owner,
				    uint64_t olh_epoch,
				    rgw::sal::Object* target_obj,
            prefix_map_t& processed_prefixes,
            const char *if_match = nullptr,
            const char *if_nomatch = nullptr) override;
};

} } // namespace rgw::sal
