// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp

#include "driver/rados/rgw_metadata.h"

#include "driver/rados/rgw_mdlog.h"

#define dout_subsys ceph_subsys_rgw

using namespace std;

// 把元数据日志阶段编码为同步端识别的嵌套状态字段。
void LogStatusDump::dump(Formatter *f) const {
  string s;
  switch (status) {
    // 写入、改属性和删除分别标识操作种类，尚不能据此拉取完成结果。
    case MDLOG_STATUS_WRITE:
      s = "write";
      break;
    case MDLOG_STATUS_SETATTRS:
      s = "set_attrs";
      break;
    case MDLOG_STATUS_REMOVE:
      s = "remove";
      break;
    // 完成标记使元数据同步端进入远端条目拉取流程。
    case MDLOG_STATUS_COMPLETE:
      s = "complete";
      break;
    // 中止与未知状态都不会被当成完成事件。
    case MDLOG_STATUS_ABORT:
      s = "abort";
      break;
    default:
      s = "unknown";
      break;
  }
  encode_json("status", s, f);
}

// 将版本标签与序号成对传输，单独的序号不足以标识版本。
void encode_json(const char *name, const obj_version& v, Formatter *f)
{
  f->open_object_section(name);
  f->dump_string("tag", v.tag);
  f->dump_unsigned("ver", v.ver);
  f->close_section();
}

// 恢复同一版本的标签和序号，供元数据读写跟踪使用。
void decode_json_obj(obj_version& v, JSONObj *obj)
{
  JSONDecoder::decode_json("tag", v.tag, obj);
  JSONDecoder::decode_json("ver", v.ver, obj);
}

// 日志载荷同时记录读取版本、写入版本和本次操作的阶段。
void RGWMetadataLogData::encode(bufferlist& bl) const {
  ENCODE_START(1, 1, bl);
  encode(read_version, bl);
  encode(write_version, bl);
  // 将状态固定为无符号三十二位整数，避免依赖枚举的内存大小。
  uint32_t s = (uint32_t)status;
  encode(s, bl);
  ENCODE_FINISH(bl);
}

// 按版本一的顺序解码两个版本及状态值。
void RGWMetadataLogData::decode(bufferlist::const_iterator& bl) {
   DECODE_START(1, bl);
   decode(read_version, bl);
   decode(write_version, bl);
   uint32_t s;
   decode(s, bl);
   // 直接转换保存的状态码，此处不做枚举范围校验。
   status = (RGWMDLogStatus)s;
   DECODE_FINISH(bl);
}

// 按同步协议输出读写版本和带内部状态名的对象。
void RGWMetadataLogData::dump(Formatter *f) const {
  encode_json("read_version", read_version, f);
  encode_json("write_version", write_version, f);
  encode_json("status", LogStatusDump(status), f);
}

// 从内层状态对象读取精确拼写的操作名。
void decode_json_obj(RGWMDLogStatus& status, JSONObj *obj) {
  string s;
  JSONDecoder::decode_json("status", s, obj);
  // 同步端只把完成状态视为可以继续拉取的变更。
  if (s == "complete") {
    status = MDLOG_STATUS_COMPLETE;
  // 分别保留写入、删除和改属性的操作类别。
  } else if (s == "write") {
    status = MDLOG_STATUS_WRITE;
  } else if (s == "remove") {
    status = MDLOG_STATUS_REMOVE;
  } else if (s == "set_attrs") {
    status = MDLOG_STATUS_SETATTRS;
  // 中止记录不能作为成功写入的凭据。
  } else if (s == "abort") {
    status = MDLOG_STATUS_ABORT;
  } else {
    // 未识别的文本明确降为未知，避免沿用前一条日志的状态。
    status = MDLOG_STATUS_UNKNOWN;
  }
}

// 按日志外层字段恢复版本信息，并把状态子对象交给专用解码器。
void RGWMetadataLogData::decode_json(JSONObj *obj) {
  JSONDecoder::decode_json("read_version", read_version, obj);
  JSONDecoder::decode_json("write_version", write_version, obj);
  JSONDecoder::decode_json("status", status, obj);
}

std::list<RGWMetadataLogData> RGWMetadataLogData::generate_test_instances() {
  std::list<RGWMetadataLogData> l;
  l.emplace_back();
  l.emplace_back();
  l.back().read_version = obj_version();
  l.back().read_version.tag = "read_tag";
  l.back().write_version = obj_version();
  l.back().write_version.tag = "write_tag";
  l.back().status = MDLOG_STATUS_WRITE;
  return l;
}

// 空元数据类型路由到顶层处理器，供远端发现可同步的分区名。
class RGWMetadataTopHandler : public RGWMetadataHandler {
  // 每次顶层列举独占一份分区快照和游标。
  struct iter_data {
    // 有序集合固定本轮遍历顺序，后续注册不会改变这份快照。
    set<string> sections;
    // 始终指向下一条尚未交付的分区名，末尾表示已经读完。
    set<string>::iterator iter;
  };

  // 借用创建本处理器的管理器，初始化列举时向它查询分区。
  RGWMetadataManager *mgr;

public:
  // 管理器持有顶层处理器，反向指针不承担释放责任。
  explicit RGWMetadataTopHandler(RGWMetadataManager *_mgr) : mgr(_mgr) {}

  // 空类型保留给顶层，具体分区按注册名查找。
  string get_type() override { return string(); }

  // 仅构造通用占位对象以满足接口，顶层写入仍会被拒绝。
  RGWMetadataObject *get_meta_obj(JSONObj *jo, const obj_version& objv, const ceph::real_time& mtime) {
    return new RGWMetadataObject;
  }

  // 分区目录没有可读取的单条元数据。
  int get(string& entry, RGWMetadataObject **obj, optional_yield y, const DoutPrefixProvider *dpp) override {
    return -ENOTSUP;
  }

  // 注册分区不经过元数据写入接口。
  int put(string& entry, RGWMetadataObject *obj, RGWObjVersionTracker& objv_tracker,
          optional_yield y, const DoutPrefixProvider *dpp, RGWMDLogSyncType type, bool from_remote_zone) override {
    return -ENOTSUP;
  }

  // 不能通过删除元数据条目来注销处理器。
  int remove(string& entry, RGWObjVersionTracker& objv_tracker, optional_yield y, const DoutPrefixProvider *dpp) override {
    return -ENOTSUP;
  }

  // 顶层没有可变更的记录，拒绝操作且不运行传入的回调。
  int mutate(const string& entry,
             const ceph::real_time& mtime,
             RGWObjVersionTracker *objv_tracker,
             optional_yield y,
             const DoutPrefixProvider *dpp,
             RGWMDLogStatus op_type,
             std::function<int()> f) {
    return -ENOTSUP;
  }

  // 创建独立列举上下文，成功后交给调用方跨页持有。
  int list_keys_init(const DoutPrefixProvider *dpp, const string& marker, void **phandle) override {
    iter_data *data = new iter_data;
    list<string> sections;
    // 先由管理器过滤掉不参与跨区同步的分区。
    mgr->get_sections(sections);
    // 复制分区名，保证局部列表销毁后游标仍有效。
    for (auto& s : sections) {
      data->sections.insert(s);
    }
    // 从第一个不小于标记的名字开始，因为标记指向下一条待返回项。
    data->iter = data->sections.lower_bound(marker);

    // 交付句柄后由配对的列举结束接口回收。
    *phandle = data;

    return 0;
  }
  // 将下一页分区名追加到调用方列表，保留已有内容。
  int list_keys_next(const DoutPrefixProvider *dpp, void *handle, int max, list<string>& keys, bool *truncated) override  {
    iter_data *data = static_cast<iter_data *>(handle);
    // 每交付一项才推进游标，达到本页上限或集合末尾即停。
    for (int i = 0; i < max && data->iter != data->sections.end(); ++i, ++(data->iter)) {
      keys.push_back(*data->iter);
    }

    // 以是否还剩未读项判断截断，恰好填满最后一页也会返回假。
    *truncated = (data->iter != data->sections.end());

    return 0;
  }
  // 结束顶层列举时连同快照一起释放，之后不能再读取标记。
  void list_keys_complete(void *handle) override {
    iter_data *data = static_cast<iter_data *>(handle);

    delete data;
  }

  // 返回可供新一轮初始化使用的续列位置。
  virtual string get_marker(void *handle) override {
    iter_data *data = static_cast<iter_data *>(handle);

    // 还有未交付的分区时，用其名称作为包含式起点。
    if (data->iter != data->sections.end()) {
      return *(data->iter);
    }

    // 末尾返回空串，调用方应结合截断标志判断是否继续。
    return string();
  }
};

// 处理器以自身的类型名加入管理器的分派表。
int RGWMetadataHandler::attach(RGWMetadataManager *manager)
{
  return manager->register_handler(this);
}

// 通过基类接口销毁具体处理器时，基类没有额外资源要释放。
RGWMetadataHandler::~RGWMetadataHandler() {}

// 向调用方提供对象持有的版本引用，释放对象前需复制要保留的版本。
obj_version& RGWMetadataObject::get_version()
{
  return objv;
}

// 每个管理器单独拥有一个处理空类型的顶层处理器。
RGWMetadataManager::RGWMetadataManager()
{
  md_top_handler.reset(new RGWMetadataTopHandler(this));
}

// 成员析构释放顶层处理器，注册表中的普通处理器只保存借用指针。
RGWMetadataManager::~RGWMetadataManager()
{
}

// 按处理器报告的类型注册，已有同名分区时拒绝覆盖。
int RGWMetadataManager::register_handler(RGWMetadataHandler *handler)
{
  string type = handler->get_type();

  // 重复注册返回已存在，原来的分派关系不变。
  if (handlers.find(type) != handlers.end())
    return -EEXIST;

  // 这里只登记地址，处理器需在使用它的请求和列举期间保持有效。
  handlers[type] = handler;

  return 0;
}

// 直接按分区名查询注册表，不走空类型的顶层分流。
RGWMetadataHandler *RGWMetadataManager::get_handler(const string& type)
{
  map<string, RGWMetadataHandler *>::iterator iter = handlers.find(type);
  // 找不到时返回空指针，不创建缺省处理器。
  if (iter == handlers.end())
    return NULL;

  return iter->second;
}

// 只切开首个冒号，保留桶实例键内部的冒号和后缀。
void RGWMetadataManager::parse_metadata_key(const string& metadata_key, string& type, string& entry)
{
  auto pos = metadata_key.find(':');
  // 没有分隔符时只更新类型，调用方若需要空条目应传入空字符串。
  if (pos == string::npos) {
    type = metadata_key;
  } else {
    type = metadata_key.substr(0, pos);
    // 后缀完整交由对应分区解释，例如租户/桶名:实例。
    entry = metadata_key.substr(pos + 1);
  }
}

// 把完整元数据键解析成处理器及其局部条目名。
int RGWMetadataManager::find_handler(const string& metadata_key, RGWMetadataHandler **handler, string& entry)
{
  string type;

  // 先分出类型再查表，后续操作共用该条目名。
  parse_metadata_key(metadata_key, type, entry);

  // 空类型直接选顶层处理器，不要求它出现在注册表。
  if (type.empty()) {
    *handler = md_top_handler.get();
    return 0;
  }

  map<string, RGWMetadataHandler *>::iterator iter = handlers.find(type);
  // 未知分区在任何后端访问前返回不存在。
  if (iter == handlers.end())
    return -ENOENT;

  // 只借出已注册处理器，调用方无需释放它。
  *handler = iter->second;

  return 0;

}

// 通过对应分区读取元数据，按可供远端消费的结构输出。
int RGWMetadataManager::get(string& metadata_key, Formatter *f, optional_yield y, const DoutPrefixProvider *dpp)
{
  RGWMetadataHandler *handler;
  string entry;
  // 分派失败时不读取对象，也不开始输出响应内容。
  int ret = find_handler(metadata_key, &handler, entry);
  if (ret < 0) {
    return ret;
  }

  RGWMetadataObject *obj;

  // 具体处理器负责读取条目，成功后把临时对象交给管理器。
  ret = handler->get(entry, &obj, y, dpp);
  if (ret < 0) {
    return ret;
  }

  // 读取成功才开始输出完整键、版本、可选时间和分区数据。
  f->open_object_section("metadata_info");
  encode_json("key", metadata_key, f);
  encode_json("ver", obj->get_version(), f);
  real_time mtime = obj->get_mtime();
  // 零时间表示没有可输出的修改时间。
  if (!real_clock::is_zero(mtime)) {
    utime_t ut(mtime);
    encode_json("mtime", ut, f);
  }
  // 数据部分由具体元数据对象编码，各分区无需共用同一结构。
  encode_json("data", *obj, f);
  f->close_section();

  // 编码完成后释放处理器交出的临时对象。
  delete obj;

  return 0;
}

// 按请求键选择分区，再把 JSON 中的数据交给该分区写入。
int RGWMetadataManager::put(string& metadata_key, bufferlist& bl,
                            optional_yield y,
                            const DoutPrefixProvider *dpp,
                            RGWMDLogSyncType sync_type,
                            bool from_remote_zone,
                            obj_version *existing_version)
{
  RGWMetadataHandler *handler;
  string entry;

  // 在解析正文前固定处理器和条目名，后面读取正文键不会重新分派。
  int ret = find_handler(metadata_key, &handler, entry);
  if (ret < 0) {
    return ret;
  }

  JSONParser parser;
  // 整个缓冲区无法解析成 JSON 时返回参数错误。
  if (!parser.parse(bl)) {
    return -EINVAL;
  }

  RGWObjVersionTracker objv_tracker;

  // 新跟踪器的写版本用于构造对象，本路径没有从正文读取 ver 字段。
  obj_version *objv = &objv_tracker.write_version;

  utime_t mtime;

  try {
    // 正文键写回引用参数，已经拆出的局部条目名保持原值。
    JSONDecoder::decode_json("key", metadata_key, &parser);
    JSONDecoder::decode_json("mtime", mtime, &parser);
  // 键或时间字段解码抛错时尚未调用后端。
  } catch (JSONDecoder::err& e) {
    return -EINVAL;
  }

  // 数据子对象必不可少，缺失时无法构造分区专用对象。
  JSONObj *jo = parser.find_obj("data");
  if (!jo) {
    return -EINVAL;
  }
  // 把数据、写版本和墙钟修改时间交给已选处理器。
  RGWMetadataObject *obj = handler->get_meta_obj(jo, *objv, mtime.to_real_time());
  // 分区无法解析数据时返回参数错误，不执行写操作。
  if (!obj) {
    return -EINVAL;
  }

  // 同步策略和远端来源标志原样传下去，由具体处理器决定如何应用。
  ret = handler->put(entry, obj, objv_tracker, y, dpp, sync_type, from_remote_zone);
  // 只要调用过写接口，即使失败也按需回传跟踪器中的读版本。
  if (existing_version) {
    *existing_version = objv_tracker.read_version;
  }

  // 无论写入结果如何都释放临时对象，再原样返回处理器结果。
  delete obj;

  return ret;
}

// 删除前先读取目标版本，交给具体分区作为删除上下文。
int RGWMetadataManager::remove(string& metadata_key, optional_yield y, const DoutPrefixProvider *dpp)
{
  RGWMetadataHandler *handler;
  string entry;

  // 使用完整请求键定位分区，未知分区直接返回。
  int ret = find_handler(metadata_key, &handler, entry);
  if (ret < 0) {
    return ret;
  }

  RGWMetadataObject *obj;
  // 当前条目读取失败就停止，不发起缺少读取版本的删除。
  ret = handler->get(entry, &obj, y, dpp);
  if (ret < 0) {
    return ret;
  }
  RGWObjVersionTracker objv_tracker;
  // 先复制版本再释放对象，避免删除阶段引用已经失效的成员。
  objv_tracker.read_version = obj->get_version();
  delete obj;

  // 把读版本交给删除实现，是否检查并发变化由该实现决定。
  return handler->remove(entry, objv_tracker, y, dpp);
}

// 将带时间、版本和日志类型的修改委托给具体分区。
int RGWMetadataManager::mutate(const string& metadata_key,
                               const ceph::real_time& mtime,
                               RGWObjVersionTracker *objv_tracker,
                               optional_yield y,
                               const DoutPrefixProvider *dpp,
                               RGWMDLogStatus op_type,
                               std::function<int()> f)
{
  RGWMetadataHandler *handler;
  string entry;

  // 无法找到处理器时不会调用传入的修改函数。
  int ret = find_handler(metadata_key, &handler, entry);
  if (ret < 0) {
    return ret;
  }

  // 管理器不提前执行回调，执行时机与返回码由处理器决定。
  return handler->mutate(entry, mtime, objv_tracker, y, dpp, op_type, f);
}

// 查询元数据条目所属分片，不能据此推断桶内对象的索引分片。
int RGWMetadataManager::get_shard_id(const string& section, const string& entry, int *shard_id)
{
  // 这里接收已经拆开的分区名和条目名，直接查注册表。
  RGWMetadataHandler *handler = get_handler(section);
  // 没有对应处理器的分区在此接口视为参数错误。
  if (!handler) {
    return -EINVAL;
  }

  // 由分区选择映射规则，未覆盖基类实现时返回第零片。
  return handler->get_shard_id(entry, shard_id);
}

// 跨页句柄同时记住创建游标的处理器和它分配的私有状态。
struct list_keys_handle {
  // 内部游标的具体类型和释放方式由处理器决定。
  void *handle;
  // 后续取页、读取标记和结束都必须回到同一处理器。
  RGWMetadataHandler *handler;
};

// 没有指定续列位置时以空标记初始化。
int RGWMetadataManager::list_keys_init(const DoutPrefixProvider *dpp, const string& section, void **handle)
{
  return list_keys_init(dpp, section, string(), handle);
}

// 为指定分区创建列举句柄，成功后调用方负责配对结束。
int RGWMetadataManager::list_keys_init(const DoutPrefixProvider *dpp, const string& section,
                                       const string& marker, void **handle)
{
  string entry;
  RGWMetadataHandler *handler;

  int ret;

  // 空分区列举可同步分区名，具名分区列举其内部键。
  ret = find_handler(section, &handler, entry);
  if (ret < 0) {
    return -ENOENT;
  }

  // 先分配外层包装，避免调用方自行区分具体游标类型。
  list_keys_handle *h = new list_keys_handle;
  h->handler = handler;
  // 将标记原样交给分区，各处理器自行解释续列位置。
  ret = handler->list_keys_init(dpp, marker, &h->handle);
  if (ret < 0) {
    // 内部初始化失败只回收外层包装，不交付无效句柄。
    delete h;
    return ret;
  }

  // 内外两层状态都就绪后才把句柄交给调用方。
  *handle = (void *)h;

  return 0;
}

// 沿用原有游标请求至多指定数量的键，并传回截断标志。
int RGWMetadataManager::list_keys_next(const DoutPrefixProvider *dpp, void *handle, int max, list<string>& keys, bool *truncated)
{
  list_keys_handle *h = static_cast<list_keys_handle *>(handle);

  RGWMetadataHandler *handler = h->handler;

  // 取页错误直接返回，句柄仍需由结束接口释放。
  return handler->list_keys_next(dpp, h->handle, max, keys, truncated);
}

// 正常读完或提前退出都通过同一接口结束列举。
void RGWMetadataManager::list_keys_complete(void *handle)
{
  list_keys_handle *h = static_cast<list_keys_handle *>(handle);

  RGWMetadataHandler *handler = h->handler;

  // 先让所属处理器销毁私有游标，再释放外层包装。
  handler->list_keys_complete(h->handle);
  delete h;
}

// 列举尚未结束时可读取分区定义的续列标记。
string RGWMetadataManager::get_marker(void *handle)
{
  list_keys_handle *h = static_cast<list_keys_handle *>(handle);

  // 从原处理器获取标记，避免自行从最后一个键推算。
  return h->handler->get_marker(h->handle);
}

void RGWMetadataManager::dump_log_entry(cls::log::entry& entry, Formatter *f)
{
  f->open_object_section("entry");
  f->dump_string("id", entry.id);
  f->dump_string("section", entry.section);
  f->dump_string("name", entry.name);
  utime_t ts(entry.timestamp);
  ts.gmtime_nsec(f->dump_stream("timestamp"));

  try {
    RGWMetadataLogData log_data;
    auto iter = entry.data.cbegin();
    decode(log_data, iter);

    encode_json("data", log_data, f);
  } catch (buffer::error& err) {
  }
  f->close_section();
}

// 向其他区域提供需要参与元数据同步的分区清单。
void RGWMetadataManager::get_sections(list<string>& sections)
{
  // 按注册表顺序检查每种元数据处理器。
  for (map<string, RGWMetadataHandler *>::iterator iter = handlers.begin(); iter != handlers.end(); ++iter) {
    // sections that are not synced are not listed. this is the list that the
    // metadata sync of the other zones is fetching to know what to sync
    // 跳过声明不参与同步的分区，但仍保留其本地注册。
    if (!iter->second->is_synced()) {
      continue;
    }
    // 只追加可同步分区的类型名，条目内容由后续分区列举获取。
    sections.push_back(iter->first);
  }
}

