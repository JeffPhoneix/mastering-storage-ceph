// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2023 IBM
 *
 * See file COPYING for licensing information.
 */

#include <iostream>
#include <fstream>
#include <mutex>
#include <map>
#include <algorithm>

#include "arrow/type.h"
#include "arrow/buffer.h"
#include "arrow/io/interfaces.h"
#include "arrow/ipc/reader.h"
#include "arrow/table.h"

#include "arrow/flight/server.h"

#include "parquet/arrow/reader.h"

#include "common/dout.h"
#include "rgw_op.h"

#include "rgw_flight.h"
#include "rgw_flight_frontend.h"


namespace rgw::flight {

// Ticket and FlightKey

// 各过滤器共用原子计数器分配编号，零保留作初始列举游标。
std::atomic<FlightKey> next_flight_key = null_flight_key;

// 将目录编号转为十进制文本，供列举端点和取数请求传递。
flt::Ticket FlightKeyToTicket(const FlightKey& key) {
  flt::Ticket result;
  result.ticket = std::to_string(key);
  return result;
}

// 将票据文本转回目录键，转换错误通过 Arrow 结果返回。
arw::Result<FlightKey> TicketToFlightKey(const flt::Ticket& t) {
  try {
    // 只使用可转换的数字前缀，转为较窄的目录键前没有另查范围。
    return (FlightKey) std::stoul(t.ticket);
  // 无可转换数字时终止取数，尚未访问目录。
  } catch (std::invalid_argument const& ex) {
    return arw::Status::Invalid(
      "could not convert Ticket containing \"%s\" into a Flight Key",
      t.ticket);
  // 超出无符号长整数范围时返回另一种无效票据说明。
  } catch (const std::out_of_range& ex) {
    return arw::Status::Invalid(
      "could not convert Ticket containing \"%s\" into a Flight Key due to range",
      t.ticket);
  }
}

// FlightData

// 过滤器成功解析元数据后构造记录，保留后续重新打开对象所需的值。
FlightData::FlightData(const std::string& _uri,
		       const std::string& _tenant_name,
		       const std::string& _bucket_name,
		       const rgw_obj_key& _object_key,
		       uint64_t _num_records,
		       uint64_t _obj_size,
		       std::shared_ptr<arw::Schema>& _schema,
		       std::shared_ptr<const arw::KeyValueMetadata>& _kv_metadata,
		       rgw_user _user_id) :
  // 原子前置递增先取得编号，记录此时尚未插入目录。
  key(++next_flight_key),
  /* expires(coarse_real_clock::now() + lifespan), */
  // 复制请求路径和对象定位信息，避免保存原请求指针。
  uri(_uri),
  tenant_name(_tenant_name),
  bucket_name(_bucket_name),
  object_key(_object_key),
  // 行数来自文件元数据，字节数来自对象请求。
  num_records(_num_records),
  obj_size(_obj_size),
  // 复制共享指针，使模式和元数据可在过滤器退出后继续使用。
  schema(_schema),
  kv_metadata(_kv_metadata),
  // 记录原请求用户，取数入口没有据此执行用户校验。
  user_id(_user_id)
{ }

/**** FlightStore ****/

// 引用前端提供的日志前缀，供具体目录实现复用。
FlightStore::FlightStore(const DoutPrefix& _dp) :
  dp(_dp)
{ }

// 基类不拥有前端日志对象。
FlightStore::~FlightStore() { }

/**** MemoryFlightStore ****/

// 用空映射接收随后由对象读取过滤器登记的记录。
MemoryFlightStore::MemoryFlightStore(const DoutPrefix& _dp) :
  FlightStore(_dp)
{ }

// 映射析构时逐项释放目录持有的元数据引用。
MemoryFlightStore::~MemoryFlightStore() { }

// 将已编号的记录发布到前端共享目录。
FlightKey MemoryFlightStore::add_flight(FlightData&& flight) {
  std::pair<decltype(map)::iterator,bool> result;
  {
    // 插入与查票、取后继共用一把锁，退出作用域后其他请求即可查到新项。
    const std::lock_guard lock(mtx);
    // 以记录自身编号插入，已有同键条目不会被覆盖。
    result = map.insert( {flight.key, std::move(flight)} );
  }
  // 插入冲突会触发断言，这里没有重新分配编号的路径。
  ceph_assertf(result.second,
	       "unable to add FlightData to MemoryFlightStore"); // temporary until error handling

  // 锁外通过迭代器取键，当前移除及过期接口均未擦除条目。
  return result.first->second.key;
}

// 按取数请求的键读取一条登记记录。
arw::Result<FlightData> MemoryFlightStore::get_flight(const FlightKey& key) const {
  // 从查找到复制结果都持锁，离开时自动解锁。
  const std::lock_guard lock(mtx);
  auto i = map.find(key);
  // 未命中直接返回键错误，调用方不会继续加载桶。
  if (i == map.cend()) {
    return arw::Status::KeyError("could not find Flight with Key %" PRIu32,
				 key);
  } else {
    // 返回记录副本，共享的模式无需深拷贝。
    return i->second;
  }
}

// returns either the next FilghtData or, if at end, empty optional
// 每次列举只取游标之后的第一项，不为整轮列举固定快照。
std::optional<FlightData> MemoryFlightStore::after_key(const FlightKey& key) const {
  std::optional<FlightData> result;
  {
    // 锁仅覆盖本次定位与复制，两次调用之间可登记新对象。
    const std::lock_guard lock(mtx);
    // 严格跳过上次返回的键，即使游标本身不在表中也可继续。
    auto i = map.upper_bound(key);
    // 找到后继才填充结果，否则保留空值作为结束信号。
    if (i != map.end()) {
      result = i->second;
    }
  }
  return result;
}

// 此占位实现返回零但没有从映射删除指定键。
int MemoryFlightStore::remove_flight(const FlightKey& key) {
  return 0;
}

// 尚未检查寿命，调用后已有票据仍能查到原记录。
int MemoryFlightStore::expire_flights() {
  return 0;
}

/**** FlightServer ****/

// 从前端环境借用驱动，与登记侧共用同一目录。
FlightServer::FlightServer(RGWProcessEnv& _env,
			   FlightStore* _flight_store,
			   const DoutPrefix& _dp) :
  env(_env),
  driver(env.driver),
  dp(_dp),
  flight_store(_flight_store)
{ }

// 前端另行负责停止服务线程和释放目录。
FlightServer::~FlightServer()
{ }


// 创建惰性列举器，当前实现未使用调用上下文或筛选条件。
arw::Status FlightServer::ListFlights(const flt::ServerCallContext& context,
				      const flt::Criteria* criteria,
				      std::unique_ptr<flt::FlightListing>* listings) {

  // function local class to implement FlightListing interface
  // 每次 RPC 单独保存遍历进度，目录由前端共享。
  class RGWFlightListing : public flt::FlightListing {

    // 后续每次取项都回到同一目录查询。
    FlightStore* flight_store;
    // 记录上次命中的编号，不跨调用保留映射迭代器。
    FlightKey previous_key;

  public:

    // 从保留的零键之后开始枚举。
    RGWFlightListing(FlightStore* flight_store) :
      flight_store(flight_store),
      previous_key(null_flight_key)
      { }

    // 按需构造下一条可供客户端取数的描述信息。
    arrow::Result<std::unique_ptr<flt::FlightInfo>> Next() override {
      // 取回记录副本后，后续编码不再持有目录锁。
      std::optional<FlightData> fd = flight_store->after_key(previous_key);
      // 仅有后继记录时才生成描述符和端点。
      if (fd) {
	// 在构造信息前推进游标，本次编码失败也已越过该键。
	previous_key = fd->key;
	// 路径依次携带租户、桶、对象名、实例和命名空间。
	auto descriptor =
	  flt::FlightDescriptor::Path(
	    { fd->tenant_name, fd->bucket_name, fd->object_key.name, fd->object_key.instance, fd->object_key.ns });
	flt::FlightEndpoint endpoint;
	// 客户端在 DoGet 中回传此票据来定位目录记录。
	endpoint.ticket = FlightKeyToTicket(fd->key);
	// 每条记录仅提供一个取数端点。
	std::vector<flt::FlightEndpoint> endpoints { endpoint };

	// 结合模式、行数和对象字节数构造信息，失败直接返回状态。
	ARROW_ASSIGN_OR_RAISE(flt::FlightInfo info_obj,
			      flt::FlightInfo::Make(*fd->schema, descriptor, endpoints, fd->num_records, fd->obj_size));
	// 将本条描述信息的所有权交给枚举调用者。
	return std::make_unique<flt::FlightInfo>(std::move(info_obj));
      } else {
	// 成功结果中的空指针表示列举结束。
	return nullptr;
      }
    }
  }; // class RGWFlightListing

  // 交出枚举器时尚未读取首条记录。
  *listings = std::make_unique<RGWFlightListing>(flight_store);
  return arw::Status::OK();
} // FlightServer::ListFlights


// 当前占位入口返回成功，未按描述符设置输出信息。
arw::Status FlightServer::GetFlightInfo(const flt::ServerCallContext &context,
					const flt::FlightDescriptor &request,
					std::unique_ptr<flt::FlightInfo> *info) {
  return arw::Status::OK();
} // FlightServer::GetFlightInfo


// 当前占位入口未填入模式，列举路径另从登记记录获取模式。
arw::Status FlightServer::GetSchema(const flt::ServerCallContext &context,
				    const flt::FlightDescriptor &request,
				    std::unique_ptr<flt::SchemaResult> *schema) {
  return arw::Status::OK();
} // FlightServer::GetSchema

  // A Buffer that owns its memory and frees it when the Buffer is
  // destructed
// 为对象读取分配可写存储，并按 Arrow 缓冲区的生命周期释放。
class OwnedBuffer : public arw::Buffer {

  // 保存可写数组首地址，基类负责提供读取视图。
  uint8_t* buffer;

protected:

  // 让基类看到整块分配区，短读后再缩小可见长度。
  OwnedBuffer(uint8_t* _buffer, int64_t _size) :
    Buffer(_buffer, _size),
    buffer(_buffer)
    { }

public:

  // 最后一个共享持有者释放缓冲区时回收数组。
  ~OwnedBuffer() override {
    delete[] buffer;
  }

  // 按请求字节数申请数组，失败通过结果状态传播。
  static arw::Result<std::shared_ptr<OwnedBuffer>> make(int64_t size) {
    // 使用不抛异常的数组分配以便检查空指针。
    uint8_t* buffer = new (std::nothrow) uint8_t[size];
    // 分配失败时不再构造 Arrow 缓冲区。
    if (!buffer) {
      return arw::Status::OutOfMemory("could not allocated buffer of size %" PRId64, size);
    }

    // 由派生对象接管数组，随后交给共享指针管理。
    OwnedBuffer* ptr = new OwnedBuffer(buffer, size);
    std::shared_ptr<OwnedBuffer> result;
    result.reset(ptr);
    return result;
  }

  // if what's read in is less than capacity
  // 短读只调整可见字节数，不重新分配底层数组。
  void set_size(int64_t size) {
    size_ = size;
  }

  // pointer that can be used to write into buffer
  // 提供写入地址供读取路径复制实际返回的数据。
  uint8_t* writeable_data() {
    return buffer;
  }
}; // class OwnedBuffer

#if 0 // remove classes used for testing and incrementally building

// make local to DoGet eventually
class LocalInputStream : public arw::io::InputStream {

  std::iostream::pos_type position;
  std::fstream file;
  std::shared_ptr<const arw::KeyValueMetadata> kv_metadata;
  const DoutPrefix dp;

public:

  LocalInputStream(std::shared_ptr<const arw::KeyValueMetadata> _kv_metadata,
		   const DoutPrefix _dp) :
    kv_metadata(_kv_metadata),
    dp(_dp)
    {}

  arw::Status Open() {
    file.open("/tmp/green_tripdata_2022-04.parquet", std::ios::in);
    if (!file.good()) {
      return arw::Status::IOError("unable to open file");
    }

    INFO << "file opened successfully" << dendl;
    position = file.tellg();
    return arw::Status::OK();
  }

  arw::Status Close() override {
    file.close();
    INFO << "file closed" << dendl;
    return arw::Status::OK();
  }

  arw::Result<int64_t> Tell() const override {
    if (position < 0) {
      return arw::Status::IOError(
	"could not query file implementaiton with tellg");
    } else {
      return int64_t(position);
    }
  }

  bool closed() const override {
    return file.is_open();
  }

  arw::Result<int64_t> Read(int64_t nbytes, void* out) override {
    INFO << "entered: asking for " << nbytes << " bytes" << dendl;
    if (file.read(reinterpret_cast<char*>(out),
		  reinterpret_cast<std::streamsize>(nbytes))) {
      const std::streamsize bytes_read = file.gcount();
      INFO << "Point A: read bytes " << bytes_read << dendl;
      position = file.tellg();
      return bytes_read;
    } else {
      ERROR << "unable to read from file" << dendl;
      return arw::Status::IOError("unable to read from offset %" PRId64,
				  int64_t(position));
    }
  }

  arw::Result<std::shared_ptr<arw::Buffer>> Read(int64_t nbytes) override {
    INFO << "entered: " << ": asking for " << nbytes << " bytes" << dendl;

    std::shared_ptr<OwnedBuffer> buffer;
    ARROW_ASSIGN_OR_RAISE(buffer, OwnedBuffer::make(nbytes));

    if (file.read(reinterpret_cast<char*>(buffer->writeable_data()),
		  reinterpret_cast<std::streamsize>(nbytes))) {
      const auto bytes_read = file.gcount();
      INFO << "Point B: read bytes " << bytes_read << dendl;
      // buffer->set_size(bytes_read);
      position = file.tellg();
      return buffer;
    } else if (file.rdstate() & std::ifstream::failbit &&
	       file.rdstate() & std::ifstream::eofbit) {
      const auto bytes_read = file.gcount();
      INFO << "3 read bytes " << bytes_read << " and reached EOF" << dendl;
      // buffer->set_size(bytes_read);
      position = file.tellg();
      return buffer;
    } else {
      ERROR << "unable to read from file" << dendl;
      return arw::Status::IOError("unable to read from offset %ld", position);
    }
  }

  arw::Result<std::string_view> Peek(int64_t nbytes) override {
    INFO << "called, not implemented" << dendl;
    return arw::Status::NotImplemented("peek not currently allowed");
  }

  bool supports_zero_copy() const override {
    return false;
  }

  arw::Result<std::shared_ptr<const arw::KeyValueMetadata>> ReadMetadata() override {
    INFO << "called" << dendl;
    return kv_metadata;
  }
}; // class LocalInputStream

class LocalRandomAccessFile : public arw::io::RandomAccessFile {

  FlightData flight_data;
  const DoutPrefix dp;

  std::iostream::pos_type position;
  std::fstream file;

public:
  LocalRandomAccessFile(const FlightData& _flight_data, const DoutPrefix _dp) :
    flight_data(_flight_data),
    dp(_dp)
    { }

  // implement InputStream

  arw::Status Open() {
    file.open("/tmp/green_tripdata_2022-04.parquet", std::ios::in);
    if (!file.good()) {
      return arw::Status::IOError("unable to open file");
    }

    INFO << "file opened successfully" << dendl;
    position = file.tellg();
    return arw::Status::OK();
  }

  arw::Status Close() override {
    file.close();
    INFO << "file closed" << dendl;
    return arw::Status::OK();
  }

  arw::Result<int64_t> Tell() const override {
    if (position < 0) {
      return arw::Status::IOError(
	"could not query file implementaiton with tellg");
    } else {
      return int64_t(position);
    }
  }

  bool closed() const override {
    return file.is_open();
  }

  arw::Result<int64_t> Read(int64_t nbytes, void* out) override {
    INFO << "entered: asking for " << nbytes << " bytes" << dendl;
    if (file.read(reinterpret_cast<char*>(out),
		  reinterpret_cast<std::streamsize>(nbytes))) {
      const std::streamsize bytes_read = file.gcount();
      INFO << "Point A: read bytes " << bytes_read << dendl;
      position = file.tellg();
      return bytes_read;
    } else {
      ERROR << "unable to read from file" << dendl;
      return arw::Status::IOError("unable to read from offset %" PRId64,
				  int64_t(position));
    }
  }

  arw::Result<std::shared_ptr<arw::Buffer>> Read(int64_t nbytes) override {
    INFO << "entered: asking for " << nbytes << " bytes" << dendl;

    std::shared_ptr<OwnedBuffer> buffer;
    ARROW_ASSIGN_OR_RAISE(buffer, OwnedBuffer::make(nbytes));

    if (file.read(reinterpret_cast<char*>(buffer->writeable_data()),
		  reinterpret_cast<std::streamsize>(nbytes))) {
      const auto bytes_read = file.gcount();
      INFO << "Point B: read bytes " << bytes_read << dendl;
      // buffer->set_size(bytes_read);
      position = file.tellg();
      return buffer;
    } else if (file.rdstate() & std::ifstream::failbit &&
	       file.rdstate() & std::ifstream::eofbit) {
      const auto bytes_read = file.gcount();
      INFO << "3 read bytes " << bytes_read << " and reached EOF" << dendl;
      // buffer->set_size(bytes_read);
      position = file.tellg();
      return buffer;
    } else {
      ERROR << "unable to read from file" << dendl;
      return arw::Status::IOError("unable to read from offset %ld", position);
    }
  }

  bool supports_zero_copy() const override {
    return false;
  }

  // implement Seekable

  arw::Result<int64_t> GetSize() override {
    return flight_data.obj_size;
  }

  arw::Result<std::string_view> Peek(int64_t nbytes) override {
    std::iostream::pos_type here = file.tellg();
    if (here == -1) {
      return arw::Status::IOError(
	"unable to determine current position ahead of peek");
    }

    ARROW_ASSIGN_OR_RAISE(OwningStringView result,
			  OwningStringView::make(nbytes));

    // read
    ARROW_ASSIGN_OR_RAISE(int64_t bytes_read,
			  Read(nbytes, (void*) result.writeable_data()));
    (void) bytes_read; // silence unused variable warnings

    // return offset to original
    ARROW_RETURN_NOT_OK(Seek(here));

    return result;
  }

  arw::Result<std::shared_ptr<const arw::KeyValueMetadata>> ReadMetadata() {
    return flight_data.kv_metadata;
  }

  arw::Future<std::shared_ptr<const arw::KeyValueMetadata>> ReadMetadataAsync(
    const arw::io::IOContext& io_context) override {
    return arw::Future<std::shared_ptr<const arw::KeyValueMetadata>>::MakeFinished(ReadMetadata());
  }

  // implement Seekable interface

  arw::Status Seek(int64_t position) {
    file.seekg(position);
    if (file.fail()) {
      return arw::Status::IOError(
	"error encountered during seek to %" PRId64, position);
    } else {
      return arw::Status::OK();
    }
  }
}; // class LocalRandomAccessFile
#endif

// 将 RGW 对象读操作适配为 Parquet 需要的随机访问文件。
class RandomAccessObject : public arw::io::RandomAccessFile {

  // 保留目录记录副本，用于查询大小和文件元数据。
  FlightData flight_data;
  // 复制日志上下文，供底层读操作报告错误。
  const DoutPrefix dp;

  // 按字节记录下次读取的起点，负值表示当前不可读。
  int64_t position;
  // 单独标记是否执行过关闭，读取失败只会使偏移失效。
  bool is_closed;
  // 独占本次对象读操作，关闭时主动释放。
  std::unique_ptr<rgw::sal::Object::ReadOp> op;

public:

  // 构造时建立读操作，准备成功前保持无效偏移。
  RandomAccessObject(const FlightData& _flight_data,
		     std::unique_ptr<rgw::sal::Object>& obj,
		     const DoutPrefix _dp) :
    flight_data(_flight_data),
    dp(_dp),
    position(-1),
    is_closed(false)
    {
      // 对象本身仍由 DoGet 持有，这里只接管它创建的读操作。
      op = obj->get_read_op();
    }

  // 先准备底层对象，再允许 Parquet 从起始位置读取。
  arw::Status Open() {
    // 不传协程让出上下文，在当前调用路径等待准备结果。
    int ret = op->prepare(null_yield, &dp);
    // 底层负错误码转成 Arrow 输入输出错误，偏移仍未就绪。
    if (ret < 0) {
      return arw::Status::IOError(
	"unable to prepare object with error %d", ret);
    }
    INFO << "file opened successfully" << dendl;
    // 只有准备成功才从第零字节开始。
    position = 0;
    return arw::Status::OK();
  }

  // implement InputStream

  // 关闭后使读位置失效并释放底层操作。
  arw::Status Close() override {
    position = -1;
    is_closed = true;
    // 重置独占指针，后续读取由负偏移检查拦截。
    (void) op.reset();
    INFO << "object closed" << dendl;
    return arw::Status::OK();
  }

  // 对外报告下一次读取的字节偏移。
  arw::Result<int64_t> Tell() const override {
    // 未打开、已关闭或底层读取失败时均无有效位置。
    if (position < 0) {
      return arw::Status::IOError("could not determine position");
    } else {
      return position;
    }
  }

  // 仅反映显式关闭状态，不能据此推断读操作已准备好。
  bool closed() const override {
    return is_closed;
  }

  // 将从当前位置读到的字节复制到调用方提供的空间。
  arw::Result<int64_t> Read(int64_t nbytes, void* out) override {
    INFO << "entered: asking for " << nbytes << " bytes" << dendl;

    // 无效位置直接报错，不再访问可能已释放的读操作。
    if (position < 0) {
      ERROR << "error, position indicated error" << dendl;
      return arw::Status::IOError("object read op is in bad state");
    }

    // note: read function reads through end_position inclusive
    // 底层区间包含末字节，因此长度换算到终点时减一。
    int64_t end_position = position + nbytes - 1;

    // 暂存本次范围读取返回的分段数据。
    bufferlist bl;

    // 以当前字节区间调用存储层，返回值同时承载实际长度和负错误码。
    const int64_t bytes_read =
      op->read(position, end_position, bl, null_yield, &dp);
    // 失败时保留原偏移用于报错，并阻止后续继续读或定位。
    if (bytes_read < 0) {
      const int64_t former_position = position;
      // 将游标置为无效，本次调用不自动重试。
      position = -1;
      ERROR << "read operation returned " << bytes_read << dendl;
      return arw::Status::IOError(
	"unable to read object at position %" PRId64 ", error code: %" PRId64,
	former_position,
	bytes_read);
    }

    // TODO: see if there's a way to get rid of this copy, perhaps
    // updating rgw::sal::read_op
    // 只复制实际读回的字节，避免把未填满的尾部交给上层。
    bl.cbegin().copy(bytes_read, reinterpret_cast<char*>(out));

    // 短读同样按实际长度推进，读到零字节时位置不变。
    position += bytes_read;

    // 长度不足仅记录日志，仍把实际长度作为成功结果返回。
    if (nbytes != bytes_read) {
      INFO << "partial read: nbytes=" << nbytes <<
	", bytes_read=" << bytes_read << dendl;
    }
    INFO << bytes_read << " bytes read" << dendl;
    return bytes_read;
  }

  // 为未提供目标地址的调用方创建具有共享寿命的缓冲区。
  arw::Result<std::shared_ptr<arw::Buffer>> Read(int64_t nbytes) override {
    INFO << "entered: asking for " << nbytes << " bytes" << dendl;

    std::shared_ptr<OwnedBuffer> buffer;
    // 按请求上限分配，分配失败时不发起对象读取。
    ARROW_ASSIGN_OR_RAISE(buffer, OwnedBuffer::make(nbytes));

    // 复用按地址读取的路径，出错时局部共享指针随返回释放。
    ARROW_ASSIGN_OR_RAISE(const int64_t bytes_read,
			  Read(nbytes, buffer->writeable_data()));
    // 缩小可见长度，避免把预留空间当作有效内容。
    buffer->set_size(bytes_read);

    return buffer;
  }

  // 读取经过分段缓冲区复制，不能向 Arrow 声明支持零拷贝。
  bool supports_zero_copy() const override {
    return false;
  }

  // implement Seekable

  // 返回登记时的对象字节数，此处没有重新查询当前大小。
  arw::Result<int64_t> GetSize() override {
    INFO << "entered: " << flight_data.obj_size << " returned" << dendl;
    return flight_data.obj_size;
  }

  // 尝试预读后恢复位置，返回类型本身只借用字符存储。
  arw::Result<std::string_view> Peek(int64_t nbytes) override {
    INFO << "entered: " << nbytes << " bytes" << dendl;

    // 在实际读取推进偏移之前保存当前位置。
    int64_t saved_position = position;

    // 为本次预读分配局部持有的数组。
    ARROW_ASSIGN_OR_RAISE(OwningStringView buffer,
			  OwningStringView::make(nbytes));

    // 底层读取失败会提前返回，跳过下面的位置恢复。
    ARROW_ASSIGN_OR_RAISE(const int64_t bytes_read,
			  Read(nbytes, (void*) buffer.writeable_data()));

    // restore position for a peek
    // 成功时恢复原偏移，使下一次读仍从原处开始。
    position = saved_position;

    // 短读时尝试按实际字节数缩短视图。
    if (bytes_read < nbytes) {
      // create new OwningStringView with moved buffer
      return OwningStringView::shrink(std::move(buffer), bytes_read);
    } else {
      // 返回普通视图不会延长局部数组的生命期。
      return buffer;
    }
  }

  // 直接复用过滤器保存的文件级元数据。
  arw::Result<std::shared_ptr<const arw::KeyValueMetadata>> ReadMetadata() {
    return flight_data.kv_metadata;
  }

  // 异步接口包装已完成的结果，无需另行调度对象读取。
  arw::Future<std::shared_ptr<const arw::KeyValueMetadata>> ReadMetadataAsync(
    const arw::io::IOContext& io_context) override {
    // 调用同步取值后立即完成 Future，未使用传入的调度上下文。
    return arw::Future<std::shared_ptr<const arw::KeyValueMetadata>>::MakeFinished(ReadMetadata());
  }

  // implement Seekable interface

  // 调整下一次范围读的起点，不立即访问对象。
  arw::Status Seek(int64_t new_position) {
    INFO << "entered: position: " << new_position << dendl;
    // 当前游标已失效时不能通过定位恢复读操作。
    if (position < 0) {
      ERROR << "error, position indicated error" << dendl;
      return arw::Status::IOError("object read op is in bad state");
    } else {
      // 直接保存目标字节偏移，此处没有按对象大小裁剪。
      position = new_position;
      return arw::Status::OK();
    }
  }
}; // class RandomAccessObject

// 用列举端点的票据重新读取 Parquet 对象并生成 Flight 批次流。
arw::Status FlightServer::DoGet(const flt::ServerCallContext &context,
				const flt::Ticket &request,
				std::unique_ptr<flt::FlightDataStream> *stream) {
  int ret;

  // 票据转换失败直接返回，尚未访问存储驱动。
  ARROW_ASSIGN_OR_RAISE(FlightKey key, TicketToFlightKey(request));
  // 查表失败直接传播键错误，此处未使用 RPC 上下文核验登记用户。
  ARROW_ASSIGN_OR_RAISE(FlightData fd, get_flight_store()->get_flight(key));

#if 0
  /* load_bucket no longer requires a user parameter. Keep this code
   * around a bit longer until we fully figure out how permissions
   * will impact this code.
   */
  std::unique_ptr<rgw::sal::User> user = driver->get_user(fd.user_id);
  if (user->empty()) {
    INFO << "user is empty" << dendl;
  } else {
    // TODO: test what happens if user is not loaded
    ret = user->load_user(&dp, null_yield);
    if (ret < 0) {
      ERROR << "load_user returned " << ret << dendl;
      // TODO return something
    }
    INFO << "user is " << user->get_display_name() << dendl;
  }
#endif

  // 通过登记时保存的租户和桶名重新取得桶句柄。
  std::unique_ptr<rgw::sal::Bucket> bucket;
  // 加载桶使用进程驱动和同步调用上下文。
  ret = driver->load_bucket(&dp,
			    rgw_bucket(fd.tenant_name, fd.bucket_name),
                            &bucket, null_yield);
  // 加载失败仅记录日志，没有在此返回错误或重试。
  if (ret < 0) {
    ERROR << "get_bucket returned " << ret << dendl;
    // TODO return something
  }

  // 后续直接解引用桶句柄，依赖上一步提供有效对象。
  std::unique_ptr<rgw::sal::Object> object = bucket->get_object(fd.object_key);

  // 随机访问适配器持有读操作，局部对象句柄在本次解码期间保留。
  auto input = std::make_shared<RandomAccessObject>(fd, object, dp);
  // 准备失败时立即返回，尚未构建输出流。
  ARROW_RETURN_NOT_OK(input->Open());

  std::unique_ptr<parquet::arrow::FileReader> reader;
  // 使用默认内存池打开 Parquet 读取器，失败则传播 Arrow 状态。
  ARROW_RETURN_NOT_OK(parquet::arrow::OpenFile(input,
					       arw::default_memory_pool(),
					       &reader));

  std::shared_ptr<arrow::Table> table;
  // 先把整张表读入内存，完成后才拆分批次。
  ARROW_RETURN_NOT_OK(reader->ReadTable(&table));

  std::vector<std::shared_ptr<arw::RecordBatch>> batches;
  // 以表为数据源，逐批收集供返回流持有的共享引用。
  arw::TableBatchReader batch_reader(*table);
  // 循环仅以非成功状态退出，没有单独检查空批次结束标记。
  while (true) {
    std::shared_ptr<arw::RecordBatch> p;
    // 每轮向表读取器请求下一批数据。
    auto s = batch_reader.ReadNext(&p);
    // 非成功时停止收集，该状态没有直接传给 RPC 调用方。
    if (!s.ok()) {
      break;
    }
    // 成功状态下即使指针为空也会加入序列。
    batches.push_back(p);
  }

  // 将已收集批次和表模式交给新读取器，创建失败时不填写输出。
  ARROW_ASSIGN_OR_RAISE(auto owning_reader,
			arw::RecordBatchReader::Make(
			  std::move(batches), table->schema()));
  // 把批次流的独占所有权交给 Flight 框架，后续由框架消费。
  *stream = std::unique_ptr<flt::FlightDataStream>(
    new flt::RecordBatchStream(owning_reader));

  // 此时只完成流的交付，尚不能据此判断客户端已收完数据。
  return arw::Status::OK();
} // flightServer::DoGet

} // namespace rgw::flight
