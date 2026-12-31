// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#pragma once

#include <string>
#include "include/types.h"
#include "common/ceph_time.h"
#include "rgw_common.h"
#include "rgw_sal_fwd.h"

// 为持有完整正文的调用方封装从定位桶到通过 SAL 写对象的步骤。
class RGWDataAccess
{
  // 借用外部驱动，桶加载和对象写入都依赖它仍然有效。
  rgw::sal::Driver* driver;

public:
  // 绑定驱动，具体桶在 get_bucket 时选定。
  RGWDataAccess(rgw::sal::Driver* _driver);

  // 对象句柄保存一次写入需要的键和元数据。
  class Object;
  // 桶句柄为同桶对象提供共同的配置和属主信息。
  class Bucket;

  // 即使调用方释放桶引用，对象仍能持有桶快照。
  using BucketRef = std::shared_ptr<Bucket>;
  // 复制引用会共享同一份可修改的对象写入参数。
  using ObjectRef = std::shared_ptr<Object>;

  // 创建对象时通过 shared_from_this 传递现有桶的共享所有权。
  class Bucket : public std::enable_shared_from_this<Bucket> {
    // 只允许访问入口构造并初始化桶，允许对象直接读取桶内状态。
    friend class RGWDataAccess;
    friend class Object;

    // 反向借用访问入口，桶引用不会延长入口的寿命。
    RGWDataAccess *sd{nullptr};
    // 写入时据此重建 SAL 桶句柄并判断版本和放置策略。
    RGWBucketInfo bucket_info;
    // 租户限定桶名的查找范围。
    std::string tenant;
    // 与租户组合成 load_bucket 使用的查找键。
    std::string name;
    // 保存传入的桶实例标识，本类按名加载时未把它加入查找键。
    std::string bucket_id;
    // 仅从 SAL 加载时记录桶修改时间，与对象写入时间分开。
    ceph::real_time mtime;
    // 桶属性按属性名保存编码值，供两种初始化路径解析 ACL。
    std::map<std::string, bufferlist> attrs;

    // 写入器属主和默认对象 ACL 都取自此桶策略。
    RGWAccessControlPolicy policy;
    // 允许缺少 ACL，已提供的 ACL 无法解码时返回错误。
    int finish_init();
    
    // 暂存调用方给出的桶标识，后续 init 才访问驱动。
    Bucket(RGWDataAccess *_sd,
	   const std::string& _tenant,
	   const std::string& _name,
	   const std::string& _bucket_id) : sd(_sd),
                                       tenant(_tenant),
                                       name(_name),
				       bucket_id(_bucket_id) {}
    // 已有桶快照时只需关联访问入口。
    Bucket(RGWDataAccess *_sd) : sd(_sd) {}
    // 按租户和桶名加载，向驱动传递请求日志上下文和让出执行权的参数。
    int init(const DoutPrefixProvider *dpp, optional_yield y);
    // 直接采用调用方提供的桶信息和属性，不再查询存储。
    int init(const RGWBucketInfo& _bucket_info, const std::map<std::string, bufferlist>& _attrs);
  public:
    // 为指定键创建写入句柄，成功只表示句柄已构造。
    int get_object(const rgw_obj_key& key,
		   ObjectRef *obj);

  };


  // 保存写入选项和 put 回填的状态，重复调用会沿用这些成员。
  class Object {
    // 借用访问入口以获取驱动，调用方需保持入口存活。
    RGWDataAccess *sd{nullptr};
    // 持有创建此对象的桶，直至对象释放。
    BucketRef bucket;
    // 保留原始对象键，自动生成的版本号只写入本次 SAL 句柄。
    rgw_obj_key key;

    // 同时用作期望修改时间和写入器回填实际修改时间的位置。
    ceph::real_time mtime;
    // 暂存显式指定、从属性读取或根据正文计算的实体标签。
    std::string etag;
    // 对象逻辑头的版本序号，默认零表示未指定正序号。
    uint64_t olh_epoch{0};
    // 对象的绝对过期时间，零值时 RADOS 跳过过期提示。
    ceph::real_time delete_at;
    // 可选的桶索引条目附加数据，未设置时向写入器传空指针。
    std::optional<std::string> user_data;

    // 已编码的对象 ACL，未指定时在 put 中按桶策略属主补齐。
    std::optional<bufferlist> aclbl;

    // 复制对象键并保留桶引用，此时尚未打开 SAL 对象。
    Object(RGWDataAccess *_sd,
           BucketRef&& _bucket,
           const rgw_obj_key& _key) : sd(_sd),
                                      bucket(_bucket),
                                      key(_key) {}
  public:
    // 逐块消耗正文并补写属性，失败后重试前需检查已移出的数据和已修改的属性。
    int put(bufferlist& data, std::map<std::string, bufferlist>& attrs, const DoutPrefixProvider *dpp, optional_yield y); /* might modify attrs */

    // 指定对象修改时间，零值留给 RADOS 在写元数据时确定。
    void set_mtime(const ceph::real_time& _mtime) {
      mtime = _mtime;
    }

    // 预设实体标签，put 传入的同名属性优先。
    void set_etag(const std::string& _etag) {
      etag = _etag;
    }

    // 把逻辑头更新序号传给原子写入器，对象实例名仍由键决定。
    void set_olh_epoch(uint64_t epoch) {
      olh_epoch = epoch;
    }

    // 指定到期时刻，提交时交给后端安排过期处理。
    void set_delete_at(ceph::real_time _delete_at) {
      delete_at = _delete_at;
    }

    // 即使传入空串也保留调用方显式设置的状态。
    void set_user_data(const std::string& _user_data) {
      user_data = _user_data;
    }

    // 预先编码对象策略，提交时覆盖属性表中的 ACL。
    void set_policy(const RGWAccessControlPolicy& policy);

    // 由桶把自身引用和对象键一起传入私有构造函数。
    friend class Bucket;
  };

  // 按名加载桶，调用方须先检查返回码再使用输出引用。
  int get_bucket(const DoutPrefixProvider *dpp, 
                 const std::string& tenant,
		 const std::string name,
		 const std::string bucket_id,
		 BucketRef *bucket,
		 optional_yield y) {
    // 初始化前就替换输出引用，加载失败也会留下新句柄。
    bucket->reset(new Bucket(this, tenant, name, bucket_id));
    // 将驱动查找错误或 ACL 解码错误直接交给调用方。
    return (*bucket)->init(dpp, y);
  }

  // 由现有快照创建桶，调用方负责提供与桶信息对应的属性。
  int get_bucket(const RGWBucketInfo& bucket_info,
		 const std::map<std::string, bufferlist>& attrs,
		 BucketRef *bucket) {
    // 先建立共享所有权，再从快照填充桶状态。
    bucket->reset(new Bucket(this));
    // 即使省去驱动查询，仍需检查策略解码结果。
    return (*bucket)->init(bucket_info, attrs);
  }
  // 两类句柄都通过访问入口借用同一个私有驱动。
  friend class Bucket;
  friend class Object;
};

// 供调用方共享访问入口，内部句柄本身只保存入口裸指针。
using RGWDataAccessRef = std::shared_ptr<RGWDataAccess>;

