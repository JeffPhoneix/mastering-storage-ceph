// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/** \file
 *
 * This is an OSD class that implements methods for management
 * and use of otp (one time password).
 *
 */

#include <cerrno>
#include <list>

#include <boost/range/adaptor/reversed.hpp>

#include <boost/container/small_vector.hpp>

#include <liboath/oath.h>

#include "objclass/objclass.h"

#include "cls/otp/cls_otp_ops.h"
#include "cls/otp/cls_otp_types.h"

using std::list;
using std::string;
using std::set;

using ceph::bufferlist;
using ceph::encode;
using ceph::real_clock;

using namespace rados::cls::otp;


// 声明对象类的版本和装载名，具体方法在 CLS_INIT 中绑定。
CLS_VER(1,0)
CLS_NAME(otp)

// 每个实例在最近一个有效步长内最多记录五次尝试，成功也占名额。
#define ATTEMPTS_PER_WINDOW 5

// 索引使用普通 OMAP 键，与各设备的实例键同属一个对象。
static string otp_header_key = "header";
// 拼接设备标识得到实例键，校验路径可直接定位而无需枚举索引。
static string otp_key_prefix = "otp/";

// 保存对象内可供查询和删除的设备目录。
struct otp_header {
  // 集合按标识去重，全量查询沿集合顺序返回。
  set<string> ids;

  // 首次设置设备时从空目录开始。
  otp_header() {}

  // 目录的第一版格式只写标识集合，设备配置另存。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    encode(ids, bl);
    ENCODE_FINISH(bl);
  }
  // 从目录值恢复集合，损坏的编码由读目录的调用方处理。
  void decode(bufferlist::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(ids, bl);
    DECODE_FINISH(bl);
  }
};
WRITE_CLASS_ENCODER(otp_header)

// 单个设备的配置、近期尝试及防重放状态共用一个 OMAP 值。
struct otp_instance {
  // 设置同名设备只替换这部分配置。
  otp_info_t otp;

  // 新记录追加在队尾，限次和按令牌回查共用这份历史。
  list<otp_check_t> last_checks; 
  // 保存已接受的最大步号，清理近期记录时仍保留该值。
  uint64_t last_success{0}; /* otp counter/step of last successful check */

  // 新实例从空历史和零步号开始，已有实例随后由解码覆盖。
  otp_instance() {}

  // 将配置和两项可变状态一起编码，供一次实例写入使用。
  void encode(bufferlist &bl) const {
    ENCODE_START(1, 1, bl);
    encode(otp, bl);
    encode(last_checks, bl);
    encode(last_success, bl);
    ENCODE_FINISH(bl);
  }
  // 按写入顺序恢复历史和步号，供下一次校验继续判断。
  void decode(bufferlist::const_iterator &bl) {
    DECODE_START(1, bl);
    decode(otp, bl);
    decode(last_checks, bl);
    decode(last_success, bl);
    DECODE_FINISH(bl);
  }

  // 在当前实例副本中淘汰超出保留期的队首记录。
  void trim_expired(const ceph::real_time& now);
  // 通过输出标志告知调用方本次是否产生了需要写回的记录。
  void check(const string& token, const string& val, bool *update);
  // 只有口令匹配且步号前进时才推进成功步号。
  bool verify(const ceph::real_time& timestamp, const string& val);

  // 按请求令牌返回最近一条有效记录，未命中也填充结果。
  void find(const string& token, otp_check_t *result);
};
WRITE_CLASS_ENCODER(otp_instance)


/*
 * A step_size of 0 is never valid but can be persisted (neither otp_set_op nor
 * otp_info_t::decode_json rejects it). liboath substitutes
 * OATH_TOTP_DEFAULT_TIME_STEP_SIZE for a 0 time step, so mirror that here to
 * keep the replay window (and the index math in verify()) consistent with the
 * step liboath actually used, and to avoid a divide-by-zero SIGFPE in the OSD.
 */
// 统一限次、结果保留和步号计算所用的秒数。
static uint32_t effective_step_size(const otp_info_t& otp)
{
  // 配置为零时采用与校验库一致的默认步长。
  return otp.step_size ? otp.step_size : OATH_TOTP_DEFAULT_TIME_STEP_SIZE;
}

// 以调用方提供的时刻为准，按一个步长裁剪历史。
void otp_instance::trim_expired(const ceph::real_time& now)
{
  // 保留期从当前时刻向前滚动，与允许匹配的相邻步数无关。
  ceph::real_time window_start = now - std::chrono::seconds(effective_step_size(otp));

  // 仅移除严格早于起点的连续队首记录，恰在边界的记录仍计数。
  while (!last_checks.empty() &&
         last_checks.front().timestamp < window_start) {
    last_checks.pop_front();
  }
}

// 对一次尝试执行限次判断，并在有名额时记录校验结论。
void otp_instance::check(const string& token, const string& val, bool *update)
{
  // 同一份服务端时间用于清理、校验和记录时间戳。
  ceph::real_time now = ceph::real_clock::now();
  // 先释放过期记录占用的名额，再判断是否允许校验。
  trim_expired(now);

  // 达到上限时跳过口令验证，也不为本次令牌生成失败记录。
  if (last_checks.size() >= ATTEMPTS_PER_WINDOW) {
    /* too many attempts */
    // 通知外层跳过实例写入，方法仍可返回零。
    *update = false;
    return;
  }

  otp_check_t check;
  // 保存请求令牌和受理时间，后续查询凭令牌关联这次尝试。
  check.token = token;
  check.timestamp = now;
  // 口令不匹配或步号重复都记为失败，仍占用一个名额。
  check.result = (verify(now, val) ? OTP_CHECK_SUCCESS : OTP_CHECK_FAIL);

  // 按受理顺序追加，便于从队尾查找最新结果。
  last_checks.push_back(check);

  // 无论校验结论如何，都要把新增记录写回实例。
  *update = true;
}

// 用设备种子校验时间口令，再按本实例保存的步号拒绝重复使用。
bool otp_instance::verify(const ceph::real_time& timestamp, const string& val)
{
  uint64_t index;
  // 将服务端时刻转换为整秒，后续步号计算也使用这个值。
  uint32_t secs = (uint32_t)ceph::real_clock::to_time_t(timestamp);
  // 传入二进制种子及字节数、时间参数和待验口令，不请求额外的位置输出。
  int result = oath_totp_validate2(otp.seed_bin.c_str(), otp.seed_bin.length(),
                                   secs, otp.step_size, otp.time_ofs, otp.window,
                                   nullptr /* otp pos */,
                                   val.c_str());
  // 无效口令和库返回的负值都结束本次验证，不改动成功步号。
  if (result == OATH_INVALID_OTP ||
      result < 0) {
    CLS_LOG(20, "otp check failed, result=%d", result);
    return false;
  }

  // 按本实现将库返回值加到扣除时间偏移后的当前步号上。
  index = result + (secs - otp.time_ofs) / effective_step_size(otp);

  // 即使口令仍在匹配窗口内，步号相同或更早也不能再次通过。
  if (index <= last_success) { /* already used value */
    CLS_LOG(20, "otp, use of old token: index=%lld last_success=%lld", (long long)index, (long long)last_success);
    return false;
  }

  // 先更新内存中的步号，随后随本次成功记录一起写回。
  last_success = index;

  return true;
}

// 在查询时重新判断记录是否仍有效，查找不会再次验证口令。
void otp_instance::find(const string& token, otp_check_t *result)
{
  auto now = real_clock::now();
  // 只读请求只裁剪本地副本，不会把清理结果写回 OMAP。
  trim_expired(now);

  // 从最新记录向前查找，令牌重复时优先返回最后追加的一条。
  for (auto& entry : boost::adaptors::reverse(last_checks)) {
    // 命中后保留原始尝试时间和结论并立即停止。
    if (entry.token == token) {
      *result = entry;
      return;
    }
  }
  // 未找到时回显查询令牌，未知结果的时间戳取本次查询时间。
  result->token = token;
  result->result = OTP_CHECK_UNKNOWN;
  result->timestamp = now;
}

// 按设备标识读取完整实例，让调用方区分缺失与数据损坏。
static int get_otp_instance(cls_method_context_t hctx, const string& id, otp_instance *instance)
{
  bufferlist bl;
  string key = otp_key_prefix + id;
 
  // 在当前对象操作上下文中按单键取值。
  int r = cls_cxx_map_get_val(hctx, key, &bl);
  // 读取失败直接返回原错误，只有设置路径可将缺失视为新增。
  if (r < 0) {
    // 键不存在是首次设置的正常路径，其他读取错误才额外记录。
    if (r != -ENOENT) {
      CLS_ERR("error reading key %s: %d", key.c_str(), r);
    }
    return r;
  }

  try {
    auto it = bl.cbegin();
    // 恢复配置、尝试列表和成功步号，不能只取配置重新构造实例。
    decode(*instance, it);
  // 已存数据无法解码时返回输入输出错误，避免按空实例覆盖。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: failed to decode %s", key.c_str());
    return -EIO;
  }

  return 0;
}

// 把实例的完整状态加入当前对象的写事务。
static int write_otp_instance(cls_method_context_t hctx, const otp_instance& instance)
{
  // 写入键从实例配置取标识，与读取时的前缀约定一致。
  string key = otp_key_prefix + instance.otp.id;

  bufferlist bl;
  // 每次覆盖整个值，校验记录与步号不会分成两次写入。
  encode(instance, bl);

  // 通过当前操作上下文追加 OMAP 更新，此处成功尚不表示事务已提交。
  int r = cls_cxx_map_set_val(hctx, key, &bl);
  // 将设置键值的错误交给外层方法终止操作。
  if (r < 0) {
    CLS_ERR("ERROR: %s(): failed to store key (otp id=%s, r=%d)", __func__, instance.otp.id.c_str(), r);
    return r;
  }

  return 0;
}

// 删除指定设备的实例值，目录由批量删除方法统一维护。
static int remove_otp_instance(cls_method_context_t hctx, const string& id)
{
  string key = otp_key_prefix + id;

  // 在调用方的同一对象事务中移除配置及其校验历史。
  int r = cls_cxx_map_remove_key(hctx, key);
  // 删除失败时向上传错，调用方不会继续从目录擦除此项。
  if (r < 0) {
    CLS_ERR("ERROR: %s(): failed to remove key (otp id=%s, r=%d)", __func__, id.c_str(), r);
    return r;
  }

  return 0;
}

// 读取设备目录，允许尚未初始化的对象从空集合开始。
static int read_header(cls_method_context_t hctx, otp_header *h)
{
  bufferlist bl;
  // 按固定键读取目录，无需扫描全部设备实例。
  int r = cls_cxx_map_get_val(hctx, otp_header_key, &bl);
  // 缺键或无数据时重置输出目录并返回成功。
  if (r == -ENOENT || r == -ENODATA) {
    *h = otp_header();
    return 0;
  }
  // 其余读取失败不能当成空目录，否则后续设置可能丢失原有索引。
  if (r < 0) {
    CLS_ERR("ERROR: %s(): failed to read header (r=%d)", __func__, r);
    return r;
  }

  // 已有键的值为空时也按未初始化处理。
  if (bl.length() == 0) {
    *h = otp_header();
    return 0;
  }

  auto iter = bl.cbegin();
  try {
    // 非空值必须满足目录编码格式。
    decode(*h, iter);
  // 目录损坏返回输入输出错误，不尝试从实例键重建。
  } catch (ceph::buffer::error& err) {
    CLS_ERR("failed to decode otp_header");
    return -EIO;
  }

  return 0;
}

// 将本批操作形成的设备目录写回当前对象。
static int write_header(cls_method_context_t hctx, const otp_header& h)
{
  bufferlist bl;
  // 编码整个去重集合，包含本批未触及的原有标识。
  encode(h, bl);

  // 与实例变更共用操作上下文，目录写入也属于当前事务。
  int r = cls_cxx_map_set_val(hctx, otp_header_key, &bl);
  // 目录更新出错时让整个类方法返回失败。
  if (r < 0) {
    CLS_ERR("failed to store header (r=%d)", r);
    return r;
  }

  return 0;
}

// 将文本种子转为校验库需要的字节序列。
static int parse_seed(const string& seed, SeedType seed_type, bufferlist *seed_bin)
{
  // 长度初值按输入字节数预留，转换后改为实际输出字节数。
  size_t slen = seed.length();
  // 十六进制转换使用本地容器提供的可写空间。
  boost::container::small_vector<char, 1024> secret(seed.length());
  char *psecret = secret.data();
  int result;
  bool need_free = false;

  // 丢弃配置中原有的二进制副本，以本次文本为准。
  seed_bin->clear();

  // 只有显式指定 Base32 才走独立分配缓冲区的分支。
  switch (seed_type) {
    case OTP_SEED_BASE32:
      need_free = true; /* oath_base32_decode allocates dest buffer */
      // 由库回填解码后的地址和长度，成功复制后需释放该地址。
      result = oath_base32_decode(seed.c_str(), seed.length(),
                                  &psecret, &slen);
      break;
    default: /* just assume hex is the default */
      // 未知类型也按十六进制解析，输出写入预留空间。
      result = oath_hex2bin(seed.c_str(), psecret, &slen);
  }
  // 解析失败按无效配置返回，不把未完成的内容写入实例。
  if (result != OATH_OK) {
    CLS_LOG(20, "failed to parse seed");
    return -EINVAL;
  }

  // 按实际字节数复制，种子中可能包含零字节。
  seed_bin->append(psecret, slen);

  // 只释放库为 Base32 结果分配的内存，本地容器自行析构。
  if (need_free) {
    free(psecret);
  }

  return 0;
}

// 在一次对象操作中逐项设置配置，最后统一更新设备目录。
static int otp_set_op(cls_method_context_t hctx,
                       bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "%s", __func__);
  cls_otp_set_otp_op op;
  try {
    auto iter = in->cbegin();
    // 解码客户端提交的配置列表，单设备创建也走此入口。
    decode(op, iter);
  // 请求格式错误返回无效参数，此时尚未修改实例。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s(): failed to decode request", __func__);
    return -EINVAL;
  }

  otp_header h;
  // 先取现有目录，保留本批未指定的设备。
  int r = read_header(hctx, &h);
  // 目录读取失败时停止，避免从空目录开始覆盖。
  if (r < 0) {
    return r;
  }

  // 每项单独装载实例，防止沿用上一台设备的历史。
  for (auto entry : op.entries) {
    otp_instance instance;
    // 读取旧状态以便更新配置时保留校验历史和成功步号。
    r = get_otp_instance(hctx, entry.id, &instance);
    // 仅缺键可使用新实例，其他错误终止整批设置。
    if (r < 0 &&
        r != -ENOENT) {
      return r;
    }
    // 覆盖配置子对象，即使更换种子也未在此清空历史。
    instance.otp = entry;

    // 从新种子文本重建二进制值，不直接信任请求携带的副本。
    r = parse_seed(instance.otp.seed, instance.otp.seed_type, &instance.otp.seed_bin);
    // 种子无效则返回解析错误，不再写入该设备。
    if (r < 0) {
      return r;
    }

    // 将新配置及保留的状态一起加入事务。
    r = write_otp_instance(hctx, instance);
    // 实例写入失败时停止，不继续登记目录。
    if (r < 0) {
      return r;
    }

    // 成功安排实例写入后才登记标识，重复标识只占一个目录项。
    h.ids.insert(entry.id);
  }

  // 全部条目处理完再写一次目录，空列表也会走到这里。
  r = write_header(hctx, h);
  // 将目录写入错误作为本次方法的返回值。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 仅删除目录中登记的设备，重复删除可跳过已移除的标识。
static int otp_remove_op(cls_method_context_t hctx,
                          bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "%s", __func__);
  cls_otp_remove_otp_op op;
  try {
    auto iter = in->cbegin();
    // 读取待删标识列表，无需客户端传回设备配置。
    decode(op, iter);
  // 请求无法解码时返回无效参数，不执行删除。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s(): failed to decode request", __func__);
    return -EINVAL;
  }

  otp_header h;
  // 跨条目记住是否命中过设备，以决定是否需要重写目录。
  bool removed_existing = false;
  // 用目录判断设备是否存在，不逐个预读实例。
  int r = read_header(hctx, &h);
  // 无法确认目录内容时直接终止删除。
  if (r < 0) {
    return r;
  }

  // 逐项检查随本批删除实时更新的目录。
  for (auto id : op.ids) {
    bool existed = (h.ids.find(id) != h.ids.end());
    // 后续未命中的标识不能抹掉先前的命中状态。
    removed_existing = (removed_existing || existed);

    // 跳过未登记或已在本批删除的设备。
    if (!existed) {
      continue;
    }

    // 先安排移除实例值，再修改内存中的目录。
    r = remove_otp_instance(hctx, id);
    // 实例移除出错立即返回，停止处理其余标识。
    if (r < 0) {
      return r;
    }

    // 让后续重复标识看到此次删除。
    h.ids.erase(id);
  }

  // 全部未命中时直接成功，不写空目录。
  if (removed_existing) {
    // 将本批删减后的集合一次写回。
    r = write_header(hctx, h);
    // 目录写入失败也必须报告给提交方。
    if (r < 0) {
      return r;
    }
  }

  return 0;
}

// 按显式列表或完整目录读取配置，不返回实例的尝试历史。
static int otp_get_op(cls_method_context_t hctx,
                          bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "%s", __func__);
  cls_otp_get_otp_op op;
  try {
    auto iter = in->cbegin();
    // 解析全量标志和候选设备列表。
    decode(op, iter);
  // 请求格式不合法时返回无效参数。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s(): failed to decode request", __func__);
    return -EINVAL;
  }

  cls_otp_get_otp_reply result;

  otp_header h;
  int r;

  // 两种查询都依赖目录判定哪些标识可见。
  r = read_header(hctx, &h);
  // 目录读取失败时不能返回看似成功的空列表。
  if (r < 0) {
    return r;
  }

  // 全量标志优先，忽略请求中原有的标识列表。
  if (op.get_all) {
    op.ids.clear();
    // 按集合顺序生成去重后的全量读取列表。
    for (auto id : h.ids) {
      op.ids.push_back(id);
    }
  }

  // 指定查询沿请求顺序读取，重复标识可产生重复结果。
  for (auto id : op.ids) {
    bool exists = (h.ids.find(id) != h.ids.end());

    // 未登记的标识直接略过，批量查询允许只命中一部分。
    if (!exists) {
      continue;
    }

    otp_instance instance;
    // 已登记的设备必须能读出完整实例。
    r = get_otp_instance(hctx, id, &instance);
    // 目录命中却读不到实例时返回错误，不输出部分列表。
    if (r < 0) {
      return r;
    }

    // 仅提取配置子对象，其中包含种子信息。
    result.found_entries.push_back(instance.otp);
  }

  // 将完整命中列表编码为方法输出，零命中也有合法回复。
  encode(result, *out);

  return 0;
}

// 执行校验写阶段，方法返回值仅反映操作是否出错。
static int otp_check_op(cls_method_context_t hctx,
                          bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "%s", __func__);
  cls_otp_check_otp_op op;
  try {
    auto iter = in->cbegin();
    // 解析设备标识、待验口令和供下一阶段查询的令牌。
    decode(op, iter);
  // 请求解码失败返回无效参数，不消耗尝试名额。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s(): failed to decode request", __func__);
    return -EINVAL;
  }

  otp_header h;
  int r;

  otp_instance instance;

  // 直接按标识读取实例，不依赖设备目录。
  r = get_otp_instance(hctx, op.id, &instance);
  // 实例缺失或损坏时返回读取错误，不生成认证结论。
  if (r < 0) {
    return r;
  }

  bool update{false};
  // 由实例决定是否受理，更新标志只表示有新记录。
  instance.check(op.token, op.val, &update);

  // 限次时跳过写入，受理后即使验证失败也要保存记录。
  if (update) {
    // 将尝试记录和可能推进的成功步号写在同一实例值中。
    r = write_otp_instance(hctx, instance);
    // 写入错误直接返回，客户端不会继续查询结果。
    if (r < 0) {
      return r;
    }
  }

  // 返回零也可能是口令错误或已限次，结论需另行读取。
  return 0;
}

// 在独立读请求中按设备和令牌取回校验结果。
static int otp_get_result(cls_method_context_t hctx,
                          bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "%s", __func__);
  // 与客户端复用的首阶段输入对应，此处按完整校验请求解码。
  cls_otp_check_otp_op op;
  try {
    auto iter = in->cbegin();
    decode(op, iter);
  // 只发送令牌的短请求无法提供完整字段，解码失败返回无效参数。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s(): failed to decode request", __func__);
    return -EINVAL;
  }

  otp_header h;
  int r;

  otp_instance instance;

  // 重新读取指定实例，两次请求之间设备可能已被删除。
  r = get_otp_instance(hctx, op.id, &instance);
  // 实例读取失败直接传错，与实例存在但令牌未命中分开处理。
  if (r < 0) {
    return r;
  }

  cls_otp_get_result_reply reply;
  // 仅用令牌查历史，不再使用请求中的口令。
  instance.find(op.token, &reply.result);
  // 未知结论也编码为正常回复，由上层判断是否放行。
  encode(reply, *out);

  return 0;
}

// 返回当前执行对象类方法的服务端时间。
static int otp_get_current_time_op(cls_method_context_t hctx,
                        bufferlist *in, bufferlist *out)
{
  CLS_LOG(20, "%s", __func__);
  cls_otp_get_current_time_op op;
  try {
    auto iter = in->cbegin();
    // 即使没有业务字段，也要解析版本化请求头。
    decode(op, iter);
  // 请求封装不合法时返回无效参数。
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s(): failed to decode request", __func__);
    return -EINVAL;
  }

  cls_otp_get_current_time_reply reply;
  // 在方法执行时采样实时时钟，不读取对象修改时间。
  reply.time = real_clock::now();
  // 将采样时刻编码给客户端，网络往返时间未作补偿。
  encode(reply, *out);

  return 0;
}

// 对象类装载时初始化校验库并注册客户端可调用的方法。
CLS_INIT(otp)
{
  CLS_LOG(0, "Loaded otp class!");

  // 在注册校验处理函数前调用库的初始化入口。
  oath_init();

  cls_handle_t h_class;
  cls_method_handle_t h_set_otp_op;
  cls_method_handle_t h_get_otp_op;
  cls_method_handle_t h_check_otp_op;
  cls_method_handle_t h_get_result_op; /*
                                        * need to check and get check result in two phases. The
                                        * reason is that we need to update failure internally,
                                        * however, there's no way to both return a failure and
                                        * update, because a failure will cancel the operation,
                                        * and write operations will not return a value. So
                                        * we're returning a success, potentially updating the
                                        * status internally, then a subsequent request can try
                                        * to fetch the status. If it fails it means that failed
                                        * to authenticate.
                                        */
  cls_method_handle_t h_remove_otp_op;
  cls_method_handle_t h_get_current_time_op;

  using namespace rados::cls::otp;
  // 用与客户端相同的类名取得注册句柄。
  cls_register(ClassId::name, &h_class);
  // 通过类型化注册器把方法名和读写标志交给对象类框架。
  ClassRegistrar<ClassId> cls(h_class);

  // 设置方法先读目录和实例，再写配置与目录。
  cls.register_cxx_method(method::set,              otp_set_op,              &h_set_otp_op);
  // 查询方法只读取目录和配置。
  cls.register_cxx_method(method::get,              otp_get_op,              &h_get_otp_op);
  // 校验可能写入失败记录，因此注册为读写方法。
  cls.register_cxx_method(method::check,            otp_check_op,            &h_check_otp_op);
  // 结果查询只读历史，不持久化过期清理。
  cls.register_cxx_method(method::get_result,       otp_get_result,          &h_get_result_op);
  // 删除按目录判断存在性并移除对应实例。
  cls.register_cxx_method(method::remove,           otp_remove_op,           &h_remove_otp_op);
  // 取时方法只返回时钟采样，不修改设备状态。
  cls.register_cxx_method(method::get_current_time, otp_get_current_time_op, &h_get_current_time_op);

  return;
}
