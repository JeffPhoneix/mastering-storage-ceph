// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

/*
 * Ceph - scalable distributed file system
 *
 * Copyright 2023 IBM
 *
 * See file COPYING for licensing information.
 */

#include <cstdio>
#include <filesystem>
#include <sstream>

#include "arrow/type.h"
#include "arrow/flight/server.h"
#include "arrow/io/file.h"

#include "parquet/arrow/reader.h"
#include "parquet/arrow/schema.h"
#include "parquet/stream_reader.h"

#include "rgw_flight_frontend.h"
#include "rgw_flight.h"


// logging
constexpr unsigned dout_subsys = ceph_subsys_rgw_flight;
constexpr const char* dout_prefix_str = "rgw arrow_flight: ";


namespace rgw::flight {

// 用零表示尚无有效的 Flight 编号。
const FlightKey null_flight_key = 0;

// 将服务及其目录挂到进程环境，使对象读取过滤器能访问同一目录。
FlightFrontend::FlightFrontend(RGWProcessEnv& _env,
			       RGWFrontendConfig* _config,
			       int _port) :
  env(_env),
  config(_config),
  port(_port),
  dp(env.driver->ctx(), dout_subsys, dout_prefix_str)
{
  // 先创建内存目录，后续登记与查询共用这份状态。
  env.flight_store = new MemoryFlightStore(dp);
  // 服务借用该目录，实际服务循环在运行阶段才启动。
  env.flight_server = new FlightServer(env, env.flight_store, dp);
  INFO << "flight server started" << dendl;
}

// 线程退出后按依赖顺序拆除环境中公开的对象。
FlightFrontend::~FlightFrontend() {
  // 先销毁仍引用目录的服务并撤下服务指针。
  delete env.flight_server;
  env.flight_server = nullptr;

  // 再释放目录并清除对象读取路径检查的入口。
  delete env.flight_store;
  env.flight_store = nullptr;

  INFO << "flight server shut down" << dendl;
}

// 使用本机地址初始化 Flight 监听端点。
int FlightFrontend::init() {
  // 未指定正端口时固定采用服务默认端口 8077。
  if (port <= 0) {
    port = FlightServer::default_port;
  }
  // 将端口拼入本地主机的明文 gRPC 地址。
  const std::string url =
    std::string("grpc+tcp://localhost:") + std::to_string(port);
  // 先交由 Arrow 解析位置，再用有效结果构造服务选项。
  auto r = flt::Location::Parse(url);
  // 无法解析时不进入服务初始化。
  if (!r.ok()) {
    ERROR << "could not parse server uri: " << url << dendl;
    return -EINVAL;
  }
  flt::Location location = *r;

  flt::FlightServerOptions options(location);
  // 此处关闭客户端证书验证，未调用网关的 REST 请求鉴权链。
  options.verify_client = false;
  // 把监听配置交给构造阶段创建的服务。
  auto s = env.flight_server->Init(options);
  // 服务初始化失败也统一向前端管理方报告参数错误。
  if (!s.ok()) {
    ERROR << "couldn't init flight server; status=" << s << dendl;
    return -EINVAL;
  }

  INFO << "FlightServer inited; will use port " << port << dendl;
  return 0;
}

// 将阻塞的服务循环移到独立线程。
int FlightFrontend::run() {
  try {
    // 线程入口保存 Serve 的最终状态，当前调用只负责启动。
    flight_thread = make_named_thread(server_thread_name,
				      &FlightServer::ServeAlt,
				      env.flight_server);

    INFO << "FlightServer thread started, id=" <<
      flight_thread.get_id() <<
      ", joinable=" << flight_thread.joinable() << dendl;
    return 0;
  // 线程启动异常转换为负的系统错误值。
  } catch (std::system_error& e) {
    ERROR << "FlightServer thread failed to start" << dendl;
    return -e.code().value();
  }
}

// 先请求服务器关闭，再等待服务器完成停止流程。
void FlightFrontend::stop() {
  arw::Status s;
  // 通过环境中共享的服务实例启动关闭。
  s = env.flight_server->Shutdown();
  // 关闭请求失败时记录错误并跳过随后等待。
  if (!s.ok()) {
    ERROR << "call to Shutdown failed; status=" << s << dendl;
    return;
  }

  // 等待服务停止与回收线程是两个独立步骤。
  s = env.flight_server->Wait();
  // 等待失败只记录日志，接口没有返回错误码。
  if (!s.ok()) {
    ERROR << "call to Wait failed; status=" << s << dendl;
    return;
  }

  INFO << "FlightServer shut down" << dendl;
}

// 由前端管理方在停止阶段之后等待线程入口返回。
void FlightFrontend::join() {
  flight_thread.join();
  INFO << "FlightServer thread joined" << dendl;
}

// 此前端不因域配置重载暂停监听。
void FlightFrontend::pause_for_new_config() {
  // ignore since config changes won't alter flight_server
}

// 恢复阶段继续沿用现有服务和目录。
void FlightFrontend::unpause_with_new_config() {
  // ignore since config changes won't alter flight_server
}

/* ************************************************************ */

// 对象读取从偏移零开始且目录存在时，保存本次请求的对象和用户信息。
FlightGetObj_Filter::FlightGetObj_Filter(const req_state* request,
					 RGWGetObj_Filter* next) :
  RGWGetObj_Filter(next),
  penv(request->penv),
  dp(request->cct->get(), dout_subsys, dout_prefix_str),
  current_offset(0),
  // 以请求记录的对象大小为阈值，起点为零的范围读未必能达到它。
  expected_size(request->obj_size),
  uri(request->decoded_uri),
  tenant_name(request->bucket->get_tenant()),
  bucket_name(request->bucket->get_name()),
  object_key(request->object->get_key()),
  // note: what about object namespace and instance?
  // 在收齐对象并解析前，将模式状态标为未完成。
  schema_status(arrow::StatusCode::Cancelled,
		"schema determination incomplete"),
  // 目录记录沿用当前请求的用户标识。
  user_id(request->user->get_id())
{
#warning "TODO: fix use of tmpnam"
  char name[L_tmpnam];
  // 取得供本次过滤器写出和重新打开的文件名。
  const char* namep = std::tmpnam(name);
  // 取名失败分支没有返回，后续仍会使用该指针。
  if (!namep) {
    //
  }
  temp_file_name = namep;

  // 尝试打开输出流，后续数据回调会检查是否打开。
  temp_file.open(temp_file_name);
}

// 清理完整读取和中途结束两条路径留下的文件。
FlightGetObj_Filter::~FlightGetObj_Filter() {
  // 未达到解析阈值时输出流可能仍然打开。
  if (temp_file.is_open()) {
    temp_file.close();
  }
  std::error_code error;
  // 使用错误码接收删除失败，析构路径只记录清理结果。
  std::filesystem::remove(temp_file_name, error);
  if (error) {
    ERROR << "FlightGetObj_Filter got error when removing temp file; "
      "error=" << error.value() <<
      ", temp_file_name=" << temp_file_name << dendl;
  } else {
    INFO << "parquet/arrow schema determination status: " <<
      schema_status << dendl;
  }
}

// 旁路收集 Parquet 元数据，并将对象数据继续交给原读取链。
int FlightGetObj_Filter::handle_data(bufferlist& bl,
				     off_t bl_ofs, off_t bl_len) {
  INFO << "flight handling data from offset " <<
    current_offset << " (" << bl_ofs << ") of size " << bl_len << dendl;

  // 累计的是本次声明的有效长度，不用缓冲内偏移推算对象位置。
  current_offset += bl_len;

  // 打开失败或已经完成解析时跳过文件写入，仍可向下传递数据。
  if (temp_file.is_open()) {
    // 此重载写出整个缓冲链，未按回调的偏移和长度切片。
    bl.write_stream(temp_file);

    // 累计达到对象大小才尝试从文件尾部读取元数据。
    if (current_offset >= expected_size) {
      INFO << "data read is completed, current_offset=" <<
	current_offset << ", expected_size=" << expected_size << dendl;
      // 关闭输出流后再按同一路径读回，后续回调不会重复登记。
      temp_file.close();

      // 保存文件键值元数据、转换后的列模式和总行数。
      std::shared_ptr<const arw::KeyValueMetadata> kv_metadata;
      std::shared_ptr<arw::Schema> aw_schema;
      int64_t num_rows = 0;

      // 将 Arrow 打开、关闭和模式转换返回的错误集中交给外层判断。
      auto process_metadata = [&aw_schema, &num_rows, &kv_metadata, this]() -> arrow::Status {
	// 以随机访问文件重新打开刚收齐的数据。
	ARROW_ASSIGN_OR_RAISE(std::shared_ptr<arrow::io::ReadableFile> file,
			      arrow::io::ReadableFile::Open(temp_file_name));
	// 提取 Parquet 文件元数据，此调用抛出的异常在这里没有捕获。
	const std::shared_ptr<parquet::FileMetaData> metadata = parquet::ReadMetaData(file);

	// 文件关闭失败时提前返回状态，跳过模式转换。
	ARROW_RETURN_NOT_OK(file->Close());

	// 从已读取的元数据提取登记所需的行数和键值对。
	num_rows = metadata->num_rows();
	kv_metadata = metadata->key_value_metadata();
	// 用元数据持有的模式描述生成 Arrow 模式。
	const parquet::SchemaDescriptor* pq_schema = metadata->schema();
	ARROW_RETURN_NOT_OK(parquet::arrow::FromParquetSchema(pq_schema, &aw_schema));

	return arrow::Status::OK();
      };

      // 保留解析状态，供登记判断和析构时记录。
      schema_status = process_metadata();
      // 返回错误状态时跳过登记，仍执行下方过滤器调用。
      if (!schema_status.ok()) {
	ERROR << "reading metadata to access schema, error=" << schema_status << dendl;
      } else {
	// INFO << "arrow_schema=" << *aw_schema << dendl;
	// 通过请求所属环境找到前端创建的共享目录。
	FlightStore* store = penv.flight_store;
	// 把来源、模式和原用户一起登记，返回的目录键仅保存在局部。
	auto key =
	  store->add_flight(FlightData(uri, tenant_name, bucket_name,
				       object_key, num_rows,
				       expected_size, aw_schema,
				       kv_metadata, user_id));
	(void) key; // suppress unused variable warning
      }
    } // if last block
  } // if file opened

    // chain to next filter in stream
  // 按原始切片参数调用下一层，由它的返回值决定读取链结果。
  int ret = RGWGetObj_Filter::handle_data(bl, bl_ofs, bl_len);

  return ret;
}

#if 0
void code_snippets() {
  INFO << "num_columns:" << md->num_columns() <<
    " num_schema_elements:" << md->num_schema_elements() <<
    " num_rows:" << md->num_rows() <<
    " num_row_groups:" << md->num_row_groups() << dendl;


  INFO << "file schema: name=" << schema1->name() << ", ToString:" << schema1->ToString() << ", num_columns=" << schema1->num_columns() << dendl;
  for (int c = 0; c < schema1->num_columns(); ++c) {
    const parquet::ColumnDescriptor* cd = schema1->Column(c);
    // const parquet::ConvertedType::type t = cd->converted_type;
    const std::shared_ptr<const parquet::LogicalType> lt = cd->logical_type();
    INFO << "column " << c << ": name=" << cd->name() << ", ToString=" << cd->ToString() << ", logical_type=" << lt->ToString() << dendl;
  }

  INFO << "There are " << md->num_rows() << " rows and " << md->num_row_groups() << " row groups" << dendl;
  for (int rg = 0; rg < md->num_row_groups(); ++rg) {
    INFO << "Row Group " << rg << dendl;
    auto rg_md = md->RowGroup(rg);
    auto schema2 = rg_md->schema();
  }
}
#endif

} // namespace rgw::flight
