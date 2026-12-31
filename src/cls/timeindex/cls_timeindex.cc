// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <errno.h>

#include "objclass/objclass.h"

#include "cls_timeindex_ops.h"

#include "include/compat.h"

using std::map;
using std::string;

using ceph::bufferlist;

// 对象类加载器按 timeindex 识别模块，方法请求另有各自的编码版本。
CLS_VER(1,0)
CLS_NAME(timeindex)

// 每次列举最多向 OMAP 请求一千个候选键，过滤后可能更少。
static const size_t MAX_LIST_ENTRIES = 1000;
// 限制单次清理扫描的主键数，反向索引的删除另计。
static const size_t MAX_TRIM_ENTRIES = 1000;

// 同一对象内按此前缀扫描时间主键，值为调用方提供的载荷。
static const string TIMEINDEX_PREFIX = "1_";
// 反向键单独分区，按非空扩展名查找当前时间主键。
static const string EXTINDEX_PREFIX  = "2_";

// 将时间转换成可按字典序比较的 OMAP 键前缀。
static void get_index_time_prefix(const utime_t& ts,
                                  string& index)
{
  char buf[32];

  // 秒补足十位，微秒补足六位，纳秒中不足一微秒的部分不参与排序。
  snprintf(buf, sizeof(buf), "%s%010ld.%06ld_", TIMEINDEX_PREFIX.c_str(),
          (long)ts.sec(), (long)ts.usec());
  buf[sizeof(buf) - 1] = '\0';

  // 覆盖输出串，末尾的下划线把时间和任意扩展名隔开。
  index = buf;
}

// 主键只由时间和扩展名决定，对象上下文不参与拼接。
static void get_index(cls_method_context_t hctx,
                      const utime_t& key_ts,
                      const string& key_ext,
                      string& index)
{
  // 复用范围扫描的时间格式，使同一微秒的条目相邻。
  get_index_time_prefix(key_ts, index);
  // 空扩展名使主键等于时间前缀，同一微秒再次写入会覆盖原值。
  index.append(key_ext);
}

// 从时间主键还原列举条目，清理时也借此提取反向键的后缀。
static int parse_index(const string& index,
                       utime_t& key_ts,
                       string& key_ext)
{
  int sec, usec;

  // 只检查两个整数是否都读到，转换计数不能证明尾部分隔符存在。
  int ret = sscanf(index.c_str(), "1_%d.%d_", &sec, &usec);
  // 时间字段不全时无法构造条目，交给调用方决定是否跳过。
  if (ret != 2) {
    return -EINVAL;
  }

  /* key_ext may be arbitrary long and contain any characters, so take
   * everything after the time prefix as is */
  // 越过命名空间中的下划线，再从时间部分寻找第一个分隔符。
  auto pos = index.find('_', TIMEINDEX_PREFIX.size());
  // 缺少分隔符时无法确定扩展名起点。
  if (pos == string::npos) {
    return -EINVAL;
  }

  // 键内小数是微秒数，构造函数第二参却按纳秒接收，非零小数读回时会缩小千倍。
  key_ts  = utime_t(sec, usec);
  // 保留分隔符后的所有字节，包括其余下划线和可能的空后缀。
  key_ext = index.substr(pos + 1);
  return 0;
}

// 反向键省去时间，使改期后的条目仍能找到上次写入的位置。
static void get_ext_index_key(const string& key_ext,
                              string *ext_index)
{
  *ext_index = EXTINDEX_PREFIX;
  // 直接拼接完整扩展名，与时间主键使用同一后缀。
  ext_index->append(key_ext);
}

// 按反向键读取已存的主键字符串，区分缺项和读取失败。
static int get_ext_index(cls_method_context_t hctx,
                         const string& ext_index,
                         string *index)
{
  bufferlist bl;
  // 在当前对象的 OMAP 中查询映射，返回的字节仍带字符串编码。
  int ret = cls_cxx_map_get_val(hctx, ext_index, &bl);
  if (ret < 0) {
    // 首次写入或旧数据可能没有映射，缺项无需记错误日志。
    if (ret != -ENOENT) {
      CLS_LOG(1, "ERROR: cls_cxx_map_get_val failed ret=%d", ret);
    }
    // 保留底层错误码，让新增和清理分别决定能否继续。
    return ret;
  }

  try {
    auto bl_iter = bl.cbegin();
    // 按写入时的字符串格式解出完整主键，供后续比较或删除。
    decode(*index, bl_iter);
  // 无法解码的映射用与底层 I/O 错误相同的错误码上报。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: failed to decode ext index %s", ext_index.c_str());
    return -EIO;
  }

  return 0;
}

/* Point the ext index for key_ext to the new index. If the ext index
 * was pointing to another (old) index, return it in old_index.
 * The omap updates are not visible to reads within the same op, so
 * the ext indexes already updated by this op are tracked in
 * added_ext_indexes. */
// 把扩展名改指本条主键，并将可定位的前一主键交给外层清理。
static int add_ext_index(cls_method_context_t hctx,
                         const string& key_ext,
                         const string& index,
                         map<string, string> *added_ext_indexes,
                         string *old_index)
{
  // 空串表示没有已知的旧主键，避免沿用上次调用的结果。
  old_index->clear();

  // 空扩展名不建反向索引，不同时间的匿名条目可以共存。
  if (key_ext.empty()) {
    return 0;
  }

  string ext_index;
  // 读写 OMAP 和查询批内记录都使用带分区前缀的反向键。
  get_ext_index_key(key_ext, &ext_index);

  // 同一次调用内的 OMAP 读取看不到刚排入事务的更新，先查批内记录。
  auto it = added_ext_indexes->find(ext_index);
  // 重复扩展名应替换本批上一个位置，即使它的时间更晚。
  if (it != added_ext_indexes->end()) {
    *old_index = it->second;
  } else {
    // 本批首次遇到该扩展名时才查对象上原有的指向。
    int ret = get_ext_index(hctx, ext_index, old_index);
    // 读取和解码返回的 EIO 都走覆盖路径，无法据此定位并删除旧主键。
    if (ret == -EIO) {
      /* overwrite the corrupted ext index */
      old_index->clear();
    // 缺项允许新建映射，其余读取错误中止本批。
    } else if (ret < 0 && ret != -ENOENT) {
      return ret;
    }
  }
  // 记住本轮目标，后续同名条目据此删除中间版本。
  (*added_ext_indexes)[ext_index] = index;

  bufferlist bl;
  // 反向键的值是编码后的主键字符串，业务载荷只写到主键下。
  encode(index, bl);
  // 将映射更新加入当前对象操作，后续主键变更共用该事务。
  int ret = cls_cxx_map_set_val(hctx, ext_index, &bl);
  // 更新失败立即退出，外层不会再使用刚改过的批内记录。
  if (ret < 0) {
    CLS_LOG(1, "ERROR: cls_cxx_map_set_val failed ret=%d", ret);
    return ret;
  }

  return 0;
}

/* Remove the ext index for the index being trimmed, but only if it
 * points to this index. It may point to a newer index if the trimmed
 * entry was added before the ext index was introduced (e.g. before
 * upgrade), and so was not replaced by the newer one. */
// 清理时间主键时只移除仍指向它或读取返回 EIO 的反向映射。
static int remove_ext_index(cls_method_context_t hctx,
                            const string& index)
{
  utime_t key_ts;
  string key_ext;

  // 从待删主键提取扩展名，避免按时间重新构造主键。
  int ret = parse_index(index, key_ts, key_ext);
  // 无法辨认后缀时保留已安排的主键删除，跳过反向清理。
  if (ret < 0) {
    CLS_LOG(0, "ERROR: could not parse index=%s", index.c_str());
    return 0;
  }
  // 匿名条目写入时没有对应的反向键。
  if (key_ext.empty()) {
    return 0;
  }

  string ext_index;
  // 用原始后缀定位同一对象中的反向键。
  get_ext_index_key(key_ext, &ext_index);

  string cur_index;
  // 先核对现有指向，避免清理历史条目时误删改期后的映射。
  ret = get_ext_index(hctx, ext_index, &cur_index);
  // 缺少反向键时已无需额外删除。
  if (ret == -ENOENT) {
    return 0;
  }
  // 除 EIO 外的其他读取失败必须上报，不能继续猜测映射归属。
  if (ret < 0 && ret != -EIO) {
    return ret;
  }
  // 读到不同主键说明映射属于另一条记录，保留该映射。
  if (ret == 0 && cur_index != index) {
    CLS_LOG(20, "not removing ext index %s pointing to %s",
            ext_index.c_str(), cur_index.c_str());
    return 0;
  }

  /* remove also if the ext index is corrupted */
  // 指向匹配或读取返回 EIO 时，将反向键删除加入同一对象操作。
  ret = cls_cxx_map_remove_key(hctx, ext_index);
  // 反向键已不存在也满足清理目标，其余删除错误传回上层。
  if (ret < 0 && ret != -ENOENT) {
    CLS_LOG(1, "ERROR: cls_cxx_map_remove_key failed ret=%d", ret);
    return ret;
  }

  return 0;
}

// 按请求顺序更新同一对象的时间主键和反向映射，结果由方法返回码表示。
static int cls_timeindex_add(cls_method_context_t hctx,
                             bufferlist * const in,
                             bufferlist * const out)
{
  auto in_iter = in->cbegin();

  cls_timeindex_add_op op;
  try {
    // 先解出整批条目，再开始构造 OMAP 更新。
    decode(op, in_iter);
  // 请求编码不完整时返回参数错误，此时尚未安排写入。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_timeindex_add_op(): failed to decode op");
    return -EINVAL;
  }

  // 只在本次 add 调用内跟踪每个反向键最近一次写入的位置。
  map<string, string> added_ext_indexes;

  // 按列表顺序处理，重复的非空扩展名以最后一项为准。
  for (auto iter = op.entries.begin();
       iter != op.entries.end();
       ++iter) {
    cls_timeindex_entry& entry = *iter;

    string index;
    // 先确定新主键，才能判断改期是否需要移除旧位置。
    get_index(hctx, entry.key_ts, entry.key_ext, index);

    string old_index;
    // 更新反向映射并取得旧位置，匿名条目只会得到空串。
    int ret = add_ext_index(hctx, entry.key_ext, index, &added_ext_indexes,
                            &old_index);
    // 映射维护失败时停止处理，避免继续写入本条载荷。
    if (ret < 0) {
      CLS_LOG(1, "ERROR: cls_timeindex_add_op(): failed to add ext index");
      return ret;
    }

    // 只有已知旧位置且主键发生变化才需删除，同键更新直接覆盖值。
    if (!old_index.empty() && old_index != index) {
      CLS_LOG(20, "removing old entry at %s", old_index.c_str());

      // 把旧主键删除排在新值写入之前，也适用于本批刚写入的中间位置。
      ret = cls_cxx_map_remove_key(hctx, old_index);
      // 旧位置已经不存在时仍可写新值，其他错误终止请求。
      if (ret < 0 && ret != -ENOENT) {
        CLS_LOG(1, "ERROR: cls_cxx_map_remove_key failed ret=%d", ret);
        return ret;
      }
    }

    CLS_LOG(20, "storing entry at %s", index.c_str());

    // 主键下直接保存调用方载荷，列举时从键本身还原时间和扩展名。
    ret = cls_cxx_map_set_val(hctx, index, &entry.value);
    // 主键写入失败时向 OSD 返回错误，不再处理剩余条目。
    if (ret < 0) {
      return ret;
    }
  }

  // 方法成功表示本批更新已交给对象操作，事务提交由外层 OSD 负责。
  return 0;
}

// 按时间主键顺序读取一页，返回有效条目、扫描位置和截断标志。
static int cls_timeindex_list(cls_method_context_t hctx,
                              bufferlist * const in,
                              bufferlist * const out)
{
  auto in_iter = in->cbegin();

  cls_timeindex_list_op op;
  try {
    // 解码时间范围、续读键及本次请求的候选条数。
    decode(op, in_iter);
  // 请求格式错误时拒绝扫描，不生成分页结果。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_timeindex_list_op(): failed to decode op");
    return -EINVAL;
  }

  map<string, bufferlist> keys;

  string from_index;
  string to_index;

  // 首次扫描从时间前缀之后开始，恰等于前缀的空后缀键会被跳过。
  if (op.marker.empty()) {
    get_index_time_prefix(op.from_time, from_index);
  } else {
    // 续页从上次扫描的完整主键之后开始，保留同一微秒内的排序位置。
    from_index = op.marker;
  }
  // 结束时间早于起始时间时取消上界，即使传了续读键也按原时间判断。
  const bool use_time_boundary = (op.to_time >= op.from_time);

  // 启用上界时只比较时间前缀，结束微秒内的所有后缀都排除。
  if (use_time_boundary) {
    get_index_time_prefix(op.to_time, to_index);
  }

  // 有符号条数转为无符号后再限幅，负数会被截到上限，零仍为零。
  size_t max_entries = op.max_entries;
  // 限制单页候选数，不因坏键或时间过滤而补读。
  if (max_entries > MAX_LIST_ENTRIES) {
    max_entries = MAX_LIST_ENTRIES;
  }

  cls_timeindex_list_ret ret;

  // 只查时间分区，底层按条数或字节数截断时直接回填截断标志。
  int rc = cls_cxx_map_get_vals(hctx, from_index, TIMEINDEX_PREFIX,
          max_entries, &keys, &ret.truncated);
  // 读取失败时原样返回错误，避免把失败编码为空页。
  if (rc < 0) {
    return rc;
  }

  auto& entries = ret.entries;
  auto iter = keys.begin();

  string marker;

  // 按主键升序逐项筛选，遇到上界后后续键也都在范围外。
  for (; iter != keys.end(); ++iter) {
    const string& index = iter->first;
    bufferlist& bl = iter->second;

    // 等于结束时间前缀就停止，本键不进入结果也不推进游标。
    if (use_time_boundary && index.compare(0, to_index.size(), to_index) >= 0) {
      CLS_LOG(20, "DEBUG: cls_timeindex_list: finishing on to_index=%s",
              to_index.c_str());
      // 即使底层仍有更多键，本次时间范围也已扫完。
      ret.truncated = false;
      break;
    }

    cls_timeindex_entry e;

    // 坏键仅记日志，仍会在本轮末尾更新扫描位置。
    if (parse_index(index, e.key_ts, e.key_ext) < 0) {
      CLS_LOG(0, "ERROR: cls_timeindex_list: could not parse index=%s",
              index.c_str());
    } else {
      CLS_LOG(20, "DEBUG: cls_timeindex_list: index=%s, key_ext=%s, bl.len = %d",
              index.c_str(), e.key_ext.c_str(), bl.length());
      // 将原始载荷与从主键拆出的字段组合成返回条目。
      e.value = bl;
      // 仅把解析成功的条目按扫描顺序加入本页。
      entries.push_back(e);
    }
    // 记录最后检查过的范围内主键，避免下一页重复遇到同一坏键。
    marker = index;
  }

  // 若本页没有扫描到范围内的键，返回的游标为空。
  ret.marker = marker;

  // 将整页编码到类方法输出，由客户端完成回调解码。
  encode(ret, *out);

  return 0;
}


// 每次只清理一批时间主键及相关映射，由调用方重复提交直到无项可删。
static int cls_timeindex_trim(cls_method_context_t hctx,
                              bufferlist * const in,
                              bufferlist * const out)
{
  auto in_iter = in->cbegin();

  cls_timeindex_trim_op op;
  try {
    // 一次解出两端时间和游标，两个端点可独立选择定位方式。
    decode(op, in_iter);
  // 无法确定清理范围时返回参数错误，不发起删除。
  } catch (ceph::buffer::error& err) {
    CLS_LOG(1, "ERROR: cls_timeindex_trim: failed to decode entry");
    return -EINVAL;
  }

  map<string, bufferlist> keys;

  string from_index;
  string to_index;

  // 无起始游标时从时间前缀之后扫描，相同前缀下的非空后缀仍会入选。
  if (op.from_marker.empty()) {
    get_index_time_prefix(op.from_time, from_index);
  } else {
    // 已处理的起始游标本身不再删除。
    from_index = op.from_marker;
  }

  // 无结束游标时用时间前缀覆盖结束微秒内的全部后缀。
  if (op.to_marker.empty()) {
    get_index_time_prefix(op.to_time, to_index);
  } else {
    // 有结束游标时以其原始字节作为比较前缀。
    to_index = op.to_marker;
  }

  bool more;

  // 只取一批时间键，是否继续由本轮删除进展决定，不依赖底层的更多标志。
  int rc = cls_cxx_map_get_vals(hctx, from_index, TIMEINDEX_PREFIX,
          MAX_TRIM_ENTRIES, &keys, &more);
  // 扫描失败直接返回，不能当成范围已清空。
  if (rc < 0) {
    return rc;
  }

  auto iter = keys.begin();

  // 即使读到键也可能全部越界，需单独记录是否执行过删除。
  bool removed = false;
  // 按键序清理，首个超过结束前缀的键会终止本批。
  for (; iter != keys.end(); ++iter) {
    const string& index = iter->first;

    CLS_LOG(20, "index=%s to_index=%s", index.c_str(), to_index.c_str());

    // 只比较结束串长度，等于结束游标或以它开头的更长键也会被删除。
    if (index.compare(0, to_index.size(), to_index) > 0) {
      CLS_LOG(20, "DEBUG: cls_timeindex_trim: finishing on to_index=%s",
              to_index.c_str());
      break;
    }

    CLS_LOG(20, "removing key: index=%s", index.c_str());

    // 先按原始键安排删除，即使时间解析失败也能清掉该主键。
    int rc = cls_cxx_map_remove_key(hctx, index);
    // 此处主键删除的任何负值都会中止本批。
    if (rc < 0) {
      CLS_LOG(1, "ERROR: cls_cxx_map_remove_key failed rc=%d", rc);
      return rc;
    }

    // 再核对反向映射，保留已指向其他时间主键的记录。
    rc = remove_ext_index(hctx, index);
    // 反向清理失败则向外层报告整次方法失败。
    if (rc < 0) {
      CLS_LOG(1, "ERROR: cls_timeindex_trim: failed to remove ext index");
      return rc;
    }

    // 主键和反向映射都处理完才记为本轮有进展。
    removed = true;
  }

  // 没有可删键时用 ENODATA 通知调用方结束重复请求。
  if (!removed) {
    return -ENODATA;
  }

  // 返回零仅说明本轮有删除，即使刚删完最后一项也需再次确认。
  return 0;
}

// 加载对象类时注册三种方法，供 OSD 按客户端传来的类名和方法名分派。
CLS_INIT(timeindex)
{
  CLS_LOG(0, "Loaded timeindex class!");

  cls_handle_t h_class;
  cls_method_handle_t h_timeindex_add;
  cls_method_handle_t h_timeindex_list;
  cls_method_handle_t h_timeindex_trim;

  using namespace cls::timeindex;
  // 使用与客户端共享的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);
  // 通过类型化注册器把方法声明中的读写标志带到服务端。
  ClassRegistrar<ClassId> cls(h_class);

  // 新增需要先读旧映射，再更新同一对象的键值。
  cls.register_cxx_method(method::add,  cls_timeindex_add,  &h_timeindex_add);
  // 列举只读取 OMAP 并编码应答。
  cls.register_cxx_method(method::list, cls_timeindex_list, &h_timeindex_list);
  // 清理同时需要范围读取和键删除权限。
  cls.register_cxx_method(method::trim, cls_timeindex_trim, &h_timeindex_trim);

  return;
}

