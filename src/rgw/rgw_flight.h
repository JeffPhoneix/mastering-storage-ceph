// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2023 IBM
 *
 * See file COPYING for licensing information.
 */

#pragma once

#include <map>
#include <mutex>
#include <atomic>

#include "include/common_fwd.h"
#include "common/ceph_context.h"
#include "common/Thread.h"
#include "common/ceph_time.h"
#include "rgw_frontend.h"
#include "arrow/type.h"
#include "arrow/flight/server.h"

#include "rgw_flight_frontend.h"


#define INFO_F(dp)   ldpp_dout(&dp, 20) << "INFO: " << __func__ << ": "
#define STATUS_F(dp) ldpp_dout(&dp, 10) << "STATUS: " << __func__ << ": "
#define WARN_F(dp)   ldpp_dout(&dp,  0) << "WARNING: " << __func__ << ": "
#define ERROR_F(dp)  ldpp_dout(&dp,  0) << "ERROR: " << __func__ << ": "

#define INFO   INFO_F(dp)
#define STATUS STATUS_F(dp)
#define WARN   WARN_F(dp)
#define ERROR  ERROR_F(dp)


namespace arw = arrow;
namespace flt = arrow::flight;


// 对象读取过滤器从请求状态提取登记所需的信息。
struct req_state;

namespace rgw::flight {

// 预留的一小时寿命当前没有参与到期判断。
static const coarse_real_clock::duration lifespan = std::chrono::hours(1);

// 保存一次对象读取提取的定位信息和 Parquet 元数据，供后续 RPC 使用。
struct FlightData {
  // 进程内分配的编号，转换成票据供客户端取数。
  FlightKey key;
  // coarse_real_clock::time_point expires;
  // 登记时请求中已解码的资源路径。
  std::string uri;
  // 加载桶时用于区分不同租户下的同名桶。
  std::string tenant_name;
  // 与租户名共同组成后续读取的桶标识。
  std::string bucket_name;
  // 保留对象键，列举时分别取出名称、实例和命名空间。
  rgw_obj_key object_key;
  // NB: what about object's namespace and instance?
  // 从 Parquet 元数据取得的总行数。
  uint64_t num_records;
  // 原请求记录的对象字节数，供列举和随机访问查询大小。
  uint64_t obj_size;
  // 共享转换后的 Arrow 列定义，供构造 FlightInfo。
  std::shared_ptr<arw::Schema> schema;
  // 共享文件级只读键值元数据，允许异步接口直接返回。
  std::shared_ptr<const arw::KeyValueMetadata> kv_metadata;

  // 保存原对象请求的用户标识，当前取数路径未用它认证 RPC 调用者。
  rgw_user user_id; // TODO: this should be removed when we do
  // proper flight authentication

  // 从过滤器复制请求上下文中的定位值并共享解析出的元数据。
  FlightData(const std::string& _uri,
	     const std::string& _tenant_name,
	     const std::string& _bucket_name,
	     const rgw_obj_key& _object_key,
	     uint64_t _num_records,
	     uint64_t _obj_size,
	     std::shared_ptr<arw::Schema>& _schema,
	     std::shared_ptr<const arw::KeyValueMetadata>& _kv_metadata,
	     rgw_user _user_id);
};

// stores flights that have been created and helps expire them
// 提供对象读取侧登记和 RPC 侧按键查找、遍历的共同接口。
class FlightStore {

protected:

  // 借用前端的日志上下文，存储实例不负责释放。
  const DoutPrefix& dp;

public:

  // 创建存储时关联所属前端。
  FlightStore(const DoutPrefix& dp);
  // 允许前端通过基类指针销毁具体存储。
  virtual ~FlightStore();
  // 接收待登记记录，返回可转换为票据的键。
  virtual FlightKey add_flight(FlightData&& flight) = 0;

  // TODO consider returning const shared pointers to FlightData in
  // the following two functions
  // 按票据编号取回记录副本，失败由 Arrow 状态表示。
  virtual arw::Result<FlightData> get_flight(const FlightKey& key) const = 0;
  // 取严格大于游标的下一条记录，空值表示当前已到末尾。
  virtual std::optional<FlightData> after_key(const FlightKey& key) const = 0;

  // 按键请求移除，具体是否执行取决于存储实现。
  virtual int remove_flight(const FlightKey& key) = 0;
  // 请求清理到期条目，内存实现尚未执行清理。
  virtual int expire_flights() = 0;
};

// 前端实例持有的进程内有序目录，供多个请求共享。
class MemoryFlightStore : public FlightStore {
  // 以登记编号排序，支持单项查找和按键继续列举。
  std::map<FlightKey, FlightData> map;
  // 读写共用此互斥量，常量查询也要与过滤器插入互斥。
  mutable std::mutex mtx; // for map

public:

  // 初始化空目录并沿用前端日志上下文。
  MemoryFlightStore(const DoutPrefix& dp);
  // 销毁目录时释放各记录持有的共享引用。
  virtual ~MemoryFlightStore();
  // 将记录移入目录，重复键触发断言。
  FlightKey add_flight(FlightData&& flight) override;
  // 在锁内复制命中记录，调用方不持有容器迭代器。
  arw::Result<FlightData> get_flight(const FlightKey& key) const override;
  // 每次仅查一个后继键，多次调用之间允许新记录插入。
  std::optional<FlightData> after_key(const FlightKey& key) const override;
  // 当前直接返回零，条目仍可查询。
  int remove_flight(const FlightKey& key) override;
  // 当前不检查登记时间，也不删除记录。
  int expire_flights() override;
};

// 对接 Arrow Flight 的列举和取数入口，共享 RGW 的存储驱动。
class FlightServer : public flt::FlightServerBase {

  // 批次共享指针序列，实际取数在调用内另建序列。
  using Data1 = std::vector<std::shared_ptr<arw::RecordBatch>>;

  // 借用前端传入的进程环境。
  RGWProcessEnv& env;
  // 从进程环境取得驱动，用于按登记信息重新加载桶。
  rgw::sal::Driver* driver;
  // 服务日志沿用前端前缀。
  const DoutPrefix& dp;
  // 与对象读取过滤器共享目录，生命周期由前端管理。
  FlightStore* flight_store;

  // 此成员表未参与当前 DoGet 的整表读取。
  std::map<std::string, Data1> data;
  // 保存服务线程退出时的状态，区别于单次 RPC 的结果。
  arw::Status serve_return_value;

public:

  // 前端未提供正端口时采用此监听端口。
  static constexpr int default_port = 8077;

  // 绑定驱动和目录，监听初始化由前端另行发起。
  FlightServer(RGWProcessEnv& env,
	       FlightStore* flight_store,
	       const DoutPrefix& dp);
  // 销毁服务对象时不接管外部目录。
  ~FlightServer() override;

  // provides a version of Serve that has no return value, to avoid
  // warnings when launching in a thread
  // 作为前端线程入口，等待 Serve 返回后保存状态。
  void ServeAlt() {
    serve_return_value = Serve();
  }

  // 返回借用的目录指针供取数路径查票据。
  FlightStore* get_flight_store() {
    return flight_store;
  }

  // 交出按键逐次读取的枚举器，当前未按请求条件筛选。
  arw::Status ListFlights(const flt::ServerCallContext& context,
			  const flt::Criteria* criteria,
			  std::unique_ptr<flt::FlightListing>* listings) override;

  // 按描述符查询信息的占位入口，当前未填写输出。
  arw::Status GetFlightInfo(const flt::ServerCallContext &context,
			    const flt::FlightDescriptor &request,
			    std::unique_ptr<flt::FlightInfo> *info) override;

  // 按描述符查询模式的占位入口，当前未填写输出。
  arw::Status GetSchema(const flt::ServerCallContext &context,
			const flt::FlightDescriptor &request,
			std::unique_ptr<flt::SchemaResult> *schema) override;

  // 以票据定位对象，成功时把批次流所有权交给调用方。
  arw::Status DoGet(const flt::ServerCallContext &context,
		    const flt::Ticket &request,
		    std::unique_ptr<flt::FlightDataStream> *stream) override;
}; // class FlightServer

// 为预读提供可写字节数组，转换为普通视图后不会延长数组寿命。
class OwningStringView : public std::string_view {

  // 析构时释放的数组地址，普通字符串视图只借用它。
  uint8_t* buffer;
  // 原始分配容量，以字节计。
  int64_t capacity;
  // 记录请求保留的字节数，与基类视图长度分别存储。
  int64_t consumed;

  // 首次构造时基类视图覆盖整个分配区。
  OwningStringView(uint8_t* _buffer, int64_t _size) :
    std::string_view((const char*) _buffer, _size),
    buffer(_buffer),
    capacity(_size),
    consumed(_size)
    { }

  // 缩短时单独接管数组，此构造函数没有重新绑定基类视图。
  OwningStringView(OwningStringView&& from, int64_t new_size) :
    buffer(nullptr),
    capacity(from.capacity),
    consumed(new_size)
    {
      // should be impossible due to static function check
      // 静态入口已检查上界，这里再断言一次内部约束。
      ceph_assertf(consumed <= capacity, "new size cannot exceed capacity");

      // 交换后源对象的数组指针为空，避免其析构释放已转交的数组。
      std::swap(buffer, from.buffer);
      from.capacity = 0;
      from.consumed = 0;
    }

public:

  // 默认移动逐成员复制裸指针，不会像上面的交换那样清空源指针。
  OwningStringView(OwningStringView&&) = default;
  // 默认移动赋值同样不会主动释放目标原有数组。
  OwningStringView& operator=(OwningStringView&&) = default;

  // 将数组首地址交给对象读取接口填充。
  uint8_t* writeable_data() {
    return buffer;
  }

  // 销毁持有者时释放数组，借用视图不能继续使用。
  ~OwningStringView() {
    // 已经交换走数组的对象无需重复释放。
    if (buffer) {
      delete[] buffer;
    }
  }

  // 按请求字节数分配预读区并构造覆盖整区的视图。
  static arw::Result<OwningStringView> make(int64_t size) {
    uint8_t* buffer = new uint8_t[size];
    // 此处检查空指针，普通数组分配抛出的异常未在这里捕获。
    if (!buffer) {
      return arw::Status::OutOfMemory("could not allocated buffer of size %" PRId64, size);
    }
    return OwningStringView(buffer, size);
  }

  // 为短读记录实际长度，尝试复用现有分配。
  static arw::Result<OwningStringView> shrink(OwningStringView&& from,
					      int64_t new_size) {
    // 请求的有效长度不能超过原数组容量。
    if (new_size > from.capacity) {
      return arw::Status::Invalid("new size cannot exceed capacity");
    } else {
      // 调用带长度的构造函数转交数组。
      return OwningStringView(std::move(from), new_size);
    }
  }

};

// GLOBAL

// 将目录键编码成列举端点携带的票据。
flt::Ticket FlightKeyToTicket(const FlightKey& key);
// 此声明使用输出参数，当前 DoGet 调用的是实现文件中的单参数重载。
arw::Status TicketToFlightKey(const flt::Ticket& t, FlightKey& key);

} // namespace rgw::flight
