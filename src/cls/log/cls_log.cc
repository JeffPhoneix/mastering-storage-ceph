// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "include/types.h"

#include "common/ceph_time.h"

#include "objclass/objclass.h"

#include "cls_log_types.h"
#include "cls_log_ops.h"

#include "global/global_context.h"
#include "include/compat.h"

using std::map;
using std::string;

using ceph::bufferlist;
using namespace std::literals;

// 声明对象类版本，供加载器识别，条目和请求各自另有编码版本。
CLS_VER(1,0)
CLS_NAME(log)

// 自动生成的键都以此开头，列举只扫描这个前缀，裁剪则没有前缀过滤。
static string log_index_prefix = "1_";


// 将一条日志写入当前对象操作的 OMAP 事务，同键再次写入会覆盖旧值。
static int write_log_entry(cls_method_context_t hctx, string& index, cls::log::entry& entry)
{
  bufferlist bl;
  // 值中也保存条目 ID，列举时直接从值恢复条目。
  encode(entry, bl);

  // 通过调用上下文复用外层操作的事务，此处成功还不能说明已经落盘。
  int ret = cls_cxx_map_set_val(hctx, index, &bl);
  // 把子操作错误交给批量写入方，停止追加后续条目。
  if (ret < 0)
    return ret;

  return 0;
}

// 构造写入、列举和裁剪共用的时间键前缀。
static void get_index_time_prefix(ceph::real_time ts, string& index)
{
  // 转为自纪元起的秒和秒内微秒，更细的时间差不会体现在前缀中。
  auto tv = ceph::real_clock::to_timeval(ts);
  char buf[32];
  // 秒补足十位、微秒补足六位，使常规时间范围内的字典序与时间顺序一致。
  snprintf(buf, sizeof(buf), "%010ld.%06ld_", (long)tv.tv_sec, (long)tv.tv_usec);

  // 末尾下划线后还可接版本后缀，完整键排在该前缀之后。
  index = log_index_prefix + buf;
}

// 为追加或查询读取对象的 OMAP 头，不扫描条目重建最大值。
static int read_header(cls_method_context_t hctx, cls::log::header& header)
{
  bufferlist header_bl;

  // 头与普通键值分开读取，空缓冲区和读取失败走不同路径。
  int ret = cls_cxx_map_read_header(hctx, &header_bl);
  // 读取失败时不能把历史上界当成零继续写入。
  if (ret < 0)
    return ret;

  // 尚无头数据时以空标记和零时间初始化。
  if (header_bl.length() == 0) {
    header = cls::log::header();
    return 0;
  }

  // 非空头按持久化格式从缓冲区起点解码。
  auto iter = header_bl.cbegin();
  try {
    decode(header, iter);
  // 解码异常只记日志，已解出的字段不会回滚，函数仍返回成功。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: read_header(): failed to decode header");
  }

  return 0;
}

// 把本批累计的两个上界写入当前对象的 OMAP 头。
static int write_header(cls_method_context_t hctx, cls::log::header& header)
{
  bufferlist header_bl;
  // 头单独编码，和查询应答外层的格式不同。
  encode(header, header_bl);

  // 与条目写入共用操作上下文，在同一事务中设置头。
  int ret = cls_cxx_map_write_header(hctx, &header_bl);
  // 头更新失败也要让外层追加返回错误。
  if (ret < 0)
    return ret;

  return 0;
}

// 在时间前缀后拼接版本和子操作序号，区分同一微秒内的写入。
static void get_index(cls_method_context_t hctx, ceph::real_time ts, string& index)
{
  // 这里使用调用方选定的索引时间，可能晚于条目中的原始时间。
  get_index_time_prefix(ts, index);

  string unique_id;

  // 从当前操作上下文取版本和已处理的子操作数，批内写入也会推进计数。
  cls_cxx_subop_version(hctx, &unique_id);

  // 后缀中的数字没有补零，同一前缀下按字符串排序。
  index.append(unique_id);
}

// 处理一次批量追加，成功只返回状态，不向客户端回传生成的 ID。
static int cls_log_add(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls::log::ops::add_op op;
  try {
    // 先解出整批条目和时间策略，再访问对象。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls::log::ops::add_op(): failed to decode op");
    // 请求格式错误时还没有发出任何写入。
    return -EINVAL;
  }

  cls::log::header header;

  // 用已有上界作为第一条记录的比较基准。
  int ret = read_header(hctx, header);
  // 读取头的负返回值会终止整批操作。
  if (ret < 0)
    return ret;

  // 按请求顺序处理，每轮沿用前面条目推进的头信息。
  for (auto iter = op.entries.begin(); iter != op.entries.end(); ++iter) {
    // 引用请求副本中的条目，便于把生成的键一并编码到值里。
    cls::log::entry& entry = *iter;

    string index;

    // 单独调整索引时间，保留条目记录的原始事件时间。
    auto timestamp = entry.timestamp;
    // 开启单调策略且事件迟到时，自动键沿用当前最大时间。
    if (op.monotonic_inc && timestamp < header.max_time)
      timestamp = header.max_time;
    // 只要遇到更晚的事件就推进上界，即使关闭单调策略也一样。
    else if (timestamp > header.max_time)
      header.max_time = timestamp;

    // 仅在调用方没有指定 ID 时生成时间键。
    if (entry.id.empty()) {
      get_index(hctx, timestamp, index);
      // 让读出的条目能携带本次实际使用的键。
      entry.id = index;
    } else {
      // 克隆日志可沿用源端 ID，此路径不校验前缀，也不按时间改键。
      index = entry.id;
    }

    CLS_LOG(20, "storing entry at %s", index.c_str());


    // 按完整键的字典序维护最大标记，它和最大时间可能来自不同条目。
    if (index > header.max_marker)
      header.max_marker = index;

    // 每条记录作为一个键值写入，下一次生成键时子操作计数已推进。
    ret = write_log_entry(hctx, index, entry);
    // 任一条失败就直接退出，不再写批尾的头。
    if (ret < 0)
      return ret;
  }

  // 整批共写一次头，空批次也会走到这里。
  ret = write_header(hctx, header);
  // 将头写入错误作为本次类方法的结果返回。
  if (ret < 0)
    return ret;

  return 0;
}

// 按键顺序读取一页，分别返回可解码的条目、扫描位置和截断标志。
static int cls_log_list(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls::log::ops::list_op op;
  try {
    // 解出时间范围、续读位置和请求的页大小。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls::log::ops::list_op(): failed to decode op");
    // 参数损坏时拒绝扫描，避免误用默认范围。
    return -EINVAL;
  }

  // 保留 OMAP 返回的键序，便于遇到时间上界时提前结束。
  map<string, bufferlist> keys;

  string from_index;
  string to_index;

  // 首次读取从时间前缀之后开始，带后缀的同微秒记录也能入选。
  if (op.marker.empty()) {
    get_index_time_prefix(op.from_time, from_index);
  } else {
    // 续页排除上次扫描的键，不再用起始时间定位。
    from_index = op.marker;
  }
  // 即便指定了标记，仍要求起始时间非零且终点不早于起点才启用上界。
  bool use_time_boundary = (!ceph::real_clock::is_zero(op.from_time) && (op.to_time >= op.from_time));

  // 以终点前缀排除该微秒内的所有后缀。
  if (use_time_boundary)
    get_index_time_prefix(op.to_time, to_index);

  // 单次最多请求一千个键，底层还可按条数或字节数提前截断。
  static constexpr auto MAX_ENTRIES = 1000u;
  // 有符号请求值转为无符号大小，负数也会超过上限。
  size_t max_entries = op.max_entries;
  // 零表示采用服务端上限，过大的请求也收敛到该值。
  if (!max_entries || max_entries > MAX_ENTRIES)
    max_entries = MAX_ENTRIES;

  cls::log::ops::list_ret ret;

  // 从起点之后只取日志前缀下的键值，并取得底层是否还有数据的标志。
  int rc = cls_cxx_map_get_vals(hctx, from_index, log_index_prefix, max_entries, &keys, &ret.truncated);
  // 扫描失败时直接返回错误，不编码部分应答。
  if (rc < 0)
    return rc;

  auto& entries = ret.entries;
  auto iter = keys.begin();

  // 没有扫描到键时返回空标记。
  string marker;

  // 按升序检查每个候选键，只将范围内且解码成功的值加入结果。
  for (; iter != keys.end(); ++iter) {
    const string& index = iter->first;
    // 先推进标记，因此坏值甚至首个越界键都可能成为返回标记。
    marker = index;
    // 到达或超过终点前缀后，后续键也都在查询范围外。
    if (use_time_boundary && index.compare(0, to_index.size(), to_index) >= 0) {
      // 即使底层还有键，本次时间范围也无需续页。
      ret.truncated = false;
      break;
    }

    bufferlist& bl = iter->second;
    auto biter = bl.cbegin();
    try {
      cls::log::entry e;
      // 按条目自身的编码版本恢复值，不从索引反推时间。
      decode(e, biter);
      entries.push_back(e);
    // 单条损坏只跳过该值，后面的键仍可返回。
    } catch (ceph::buffer::error& err) {
      CLS_LOG(0, "ERROR: cls_log_list: could not decode entry, index=%s", index.c_str());
    }
  }

  // 返回最后检查的键，不能用最后一条成功记录的 ID 替代。
  ret.marker = marker;

  // 将整页结果放入类方法输出，交给客户端完成回调解码。
  encode(ret, *out);

  return 0;
}


// 探测裁剪起点之后的首键，再将待删除范围加入对象事务。
static int cls_log_trim(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls::log::ops::trim_op op;
  try {
    // 解出两端时间和可分别覆盖它们的标记。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(0, "ERROR: cls_log_trim(): failed to decode entry");
    // 无法确认删除边界时返回参数错误。
    return -EINVAL;
  }

  string from_index;
  string to_index;

  // 无起始标记时，从起始时间前缀后查找第一条完整记录。
  if (op.from_marker.empty()) {
    get_index_time_prefix(op.from_time, from_index);
  } else {
    // 指定起始标记时保留该键，只删除其后的记录。
    from_index = op.from_marker;
  }

  // cls_cxx_map_remove_range() expects one-past-end
  // 末端独立选取，允许一端按时间、另一端按标记定位。
  if (op.to_marker.empty()) {
    auto t = op.to_time;
    // 实际增加一千微秒，即一毫秒，这段间隔内晚于终点的键也可能被删除。
    t += 1000us; // equivalent to usec() += 1
    // 用推进后的时间前缀作为不包含的右端点。
    get_index_time_prefix(t, to_index);
  } else {
    to_index = op.to_marker;
    // 追加零字节使原标记本身落在删除范围内，同时排除更长的后继键。
    to_index.append(1, '\0');
  }

  // list a single key to detect whether the range is empty
  // 只需定位第一条候选记录，删除范围不受探测条数限制。
  const size_t max_entries = 1;
  std::set<std::string> keys;
  bool more = false;

  // 严格从起点之后取键，未按日志前缀过滤，也无需根据 more 翻页。
  int rc = cls_cxx_map_get_keys(hctx, from_index, max_entries, &keys, &more);
  // 探测失败时保留底层错误，不将其解释为已清空。
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_get_keys failed rc=%d", rc);
    return rc;
  }

  // 起点之后没有键时，用专门的结束码通知循环调用方。
  if (keys.empty()) {
    CLS_LOG(20, "range is empty from_index=%s", from_index.c_str());
    return -ENODATA;
  }

  const std::string& first_key = *keys.begin();
  // 仅当首键严格大于右端点时才在这里结束，相等仍会请求删除空区间。
  if (to_index < first_key) {
    CLS_LOG(20, "listed key %s past to_index=%s", first_key.c_str(), to_index.c_str());
    return -ENODATA;
  }

  CLS_LOG(20, "listed key %s, removing through %s", first_key.c_str(), to_index.c_str());

  // 删除左闭右开的键区间，不回退头中记录的历史最大值。
  rc = cls_cxx_map_remove_range(hctx, first_key, to_index);
  // 删除失败直接返回，调用方可区分操作错误与范围已空。
  if (rc < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_remove_range failed rc=%d", rc);
    return rc;
  }

  // 零表示本轮删除操作成功，调用方仍可用相同边界再次探测。
  return 0;
}

// 查询头中记录的历史上界，裁剪后它们可能不再对应现存记录。
static int cls_log_info(cls_method_context_t hctx, bufferlist *in, bufferlist *out)
{
  auto in_iter = in->cbegin();

  cls::log::ops::info_op op;
  try {
    // 即使没有业务字段，也要校验请求的版本和长度。
    decode(op, in_iter);
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls::log::ops::add_op(): failed to decode op");
    // 无法解码查询请求时不读取头。
    return -EINVAL;
  }

  cls::log::ops::info_ret ret;

  // 直接填充应答内的头，沿用空头初始化和异常处理规则。
  int rc = read_header(hctx, ret.header);
  // 底层读取失败时不返回默认头作为查询结果。
  if (rc < 0)
    return rc;

  // 在头编码外再封装查询应答，供客户端按 info_ret 解码。
  encode(ret, *out);

  return 0;
}

// 加载对象类时注册四个入口，供 OSD 按类名和方法名分派。
CLS_INIT(log)
{
  CLS_LOG(0, "Loaded log class!");

  cls_handle_t h_class;
  cls_method_handle_t h_log_add;
  cls_method_handle_t h_log_list;
  cls_method_handle_t h_log_trim;
  cls_method_handle_t h_log_info;

  using namespace cls::log;
  // 使用与客户端方法描述符相同的类名。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法标签取得读写权限，供 OSD 核对实际子操作。
  ClassRegistrar<ClassId> cls(h_class);

  // 追加先读头再写键和头，需要读写权限。
  cls.register_cxx_method(method::add,  cls_log_add,  &h_log_add);
  // 列举只读取键值并编码应答。
  cls.register_cxx_method(method::list, cls_log_list, &h_log_list);
  // 裁剪既要探测首键又要删除区间。
  cls.register_cxx_method(method::trim, cls_log_trim, &h_log_trim);
  // 查询只读取头，不修改对象。
  cls.register_cxx_method(method::info, cls_log_info, &h_log_info);

  return;
}

