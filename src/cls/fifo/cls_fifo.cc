// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

/** \file
 *
 * This is an OSD class that implements methods for management
 * and use of fifo
 *
 */

#include <cerrno>
#include <optional>
#include <string>

#include <fmt/format.h>

#include "common/Formatter.h"
#include "include/buffer.h"
#include "include/types.h"

#include "objclass/objclass.h"

#include "cls/fifo/cls_fifo_ops.h"
#include "cls/fifo/cls_fifo_types.h"

// 声明 OSD 加载的 FIFO 对象类及其版本，具体方法在文件末尾注册。
CLS_VER(1,0)
CLS_NAME(fifo)

namespace rados::cls::fifo {

// 分片起点固定预留 512 字节，首条记录不紧跟实际头长。
static constexpr auto CLS_FIFO_MAX_PART_HEADER_SIZE = 512;

// 类初始化时计算每条记录在载荷之外占用的字节数。
static std::uint32_t part_entry_overhead;

// 条目以紧凑的小端结构开头，读者先据此划分后续头部和载荷。
struct entry_header_pre {
  // 应与所在分片的随机标识一致，供读取时检查条目起点。
  ceph_le64 magic;
  // 前导结构自身的字节数，读取时按此值跳到时间头。
  ceph_le64 pre_size;
  // 紧随前导结构的版本化条目头长度，单位为字节。
  ceph_le64 header_size;
  // 用户载荷的字节数，不含两段头。
  ceph_le64 data_size;
  // 从零分配的片内序号，裁剪时据此更新最小可见序号。
  ceph_le64 index;
  // 写入时置零的保留位，也计入固定开销。
  ceph_le32 reserved;
} __attribute__ ((packed));

// 前导结构之后单独编码条目属性，载荷从这段编码结束处开始。
struct entry_header {
  // 同一批成功追加的记录共享一次服务端取时。
  ceph::real_time mtime;

  // 将时间连同版本封装写入，封装长度也占用分片空间。
  void encode(ceph::buffer::list& bl) const {
    ENCODE_START(1, 1, bl);
    encode(mtime, bl);
    ENCODE_FINISH(bl);
  }
  // 从已按头长分离的缓冲区中恢复时间。
  void decode(ceph::buffer::list::const_iterator& bl) {
    DECODE_START(1, bl);
    decode(mtime, bl);
    DECODE_FINISH(bl);
  }
  void dump(ceph::Formatter *f) const {
    f->dump_stream("mtime") << mtime;
  }
  static std::list<entry_header> generate_test_instances() {
    std::list<entry_header> ls;
    ls.emplace_back();
    ls.emplace_back();
    ls.back().mtime = ceph::real_clock::now();
    return ls;
  }
};
WRITE_CLASS_ENCODER(entry_header)

namespace {

// 为数据对象选择统一前缀，最终对象名还需拼接分片号。
std::string new_oid_prefix(std::string id, std::optional<std::string>& val)
{
  static constexpr auto PREFIX_RND_SIZE = 12;
  // 显式提供的前缀原样使用，包括空字符串。
  if (val) {
    return *val;
  }

  // 额外留出末尾空字符，随机生成函数也会在传入范围内写终止符。
  char buf[PREFIX_RND_SIZE + 1];
  buf[PREFIX_RND_SIZE] = 0;

  // 生成随机后缀以区分同名队列的不同创建，调用处未检查返回码。
  cls_gen_rand_base64(buf, sizeof(buf) - 1);

  // 只在未指定前缀时把队列标识与随机串用点连接。
  return fmt::format("{}.{}", id, buf);
}

// 把队列快照整体写回当前元数据对象，分片内容不在此对象内。
int write_header(cls_method_context_t hctx,
		 info& header)
{
  static constexpr auto HEADER_INSTANCE_SIZE = 16;
  // 调用者即使提供了版本，也可能仍需补齐空的实例标识。
  if (header.version.instance.empty()) {
    char buf[HEADER_INSTANCE_SIZE + 1];
    buf[HEADER_INSTANCE_SIZE] = 0;
    // 随机串只替换实例字段，保留调用者选择的序号。
    cls_gen_rand_base64(buf, sizeof(buf) - 1);
    header.version.instance = buf;
  }
  ceph::buffer::list bl;
  // 把版本、分片边界和待处理日志编码为同一份快照。
  encode(header, bl);
  // 整对象覆盖可去掉旧日志留下的多余尾部，返回当前子操作状态。
  return cls_cxx_write_full(hctx, &bl);
}

// 从分片起点恢复控制追加和列举范围的头部快照。
int read_part_header(cls_method_context_t hctx,
		     part_header* part_header)
{
  ceph::buffer::list bl;
  // 最多读取预留区并提示后续可能复用，空片无需实际占满预留区。
  int r = cls_cxx_read2(hctx, 0, CLS_FIFO_MAX_PART_HEADER_SIZE, &bl,
			CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
  // 读取失败原样上报，调用者可据此区分对象不存在。
  if (r < 0) {
    CLS_ERR("ERROR: %s: cls_cxx_read2() on obj returned %d", __PRETTY_FUNCTION__, r);
    return r;
  }

  auto iter = bl.cbegin();
  try {
    // 只解析有版本封装的头部，不要求读满 512 字节。
    decode(*part_header, iter);
  // 已读到的内容不足以解码时按对象数据错误返回。
  } catch (const ceph::buffer::error& err) {
    CLS_ERR("ERROR: %s: failed decoding part header", __PRETTY_FUNCTION__);
    return -EIO;
  }

  using ceph::operator <<;
  std::ostringstream ss;
  ss << part_header->max_time;
  CLS_LOG(5, "%s:%d read part_header:\n"
	  "\tmagic=0x%" PRIx64 "\n"
	  "\tmin_ofs=%" PRId64 "\n"
	  "\tlast_ofs=%" PRId64 "\n"
	  "\tnext_ofs=%" PRId64 "\n"
	  "\tmin_index=%" PRId64 "\n"
	  "\tmax_index=%" PRId64 "\n"
	  "\tmax_time=%s\n",
	  __PRETTY_FUNCTION__, __LINE__,
	  part_header->magic,
	  part_header->min_ofs,
	  part_header->last_ofs,
	  part_header->next_ofs,
	  part_header->min_index,
	  part_header->max_index,
	  ss.str().c_str());

  return 0;
}

// 只覆盖分片头的编码范围，保留后面的条目数据。
int write_part_header(cls_method_context_t hctx,
		      part_header& part_header)
{
  ceph::buffer::list bl;
  // 以实际编码长度判断头部能否放进固定预留区。
  encode(part_header, bl);

  // 超出预留区会覆盖第一条记录，因此拒绝写入。
  if (bl.length() > CLS_FIFO_MAX_PART_HEADER_SIZE) {
    CLS_ERR("%s: cannot write part header, buffer exceeds max size", __PRETTY_FUNCTION__);
    return -EIO;
  }

  // 在当前对象操作中从零偏移写头，不截断分片。
  int r = cls_cxx_write2(hctx, 0, bl.length(),
			 &bl, CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
  // 子操作失败时上报错误，不能把新边界当作已生效。
  if (r < 0) {
    CLS_ERR("%s: failed to write part header: r=%d",
            __PRETTY_FUNCTION__, r);
    return r;
  }

  return 0;
}

// 读取整个队列元数据对象，并按需核对调用方持有的版本。
int read_header(cls_method_context_t hctx,
		std::optional<objv> objv,
		info* info, bool get_info = false)
{
  std::uint64_t size;

  // 先查询对象大小，区分对象缺失和对象存在但没有内容。
  int r = cls_cxx_stat2(hctx, &size, nullptr);
  // 查询失败时大小不可用，直接传回底层错误。
  if (r < 0) {
    CLS_ERR("ERROR: %s: cls_cxx_stat2() on obj returned %d", __PRETTY_FUNCTION__, r);
    return r;
  }

  ceph::buffer::list bl;
  // 按对象长度读取完整快照，日志长度随未完成步骤数变化。
  r = cls_cxx_read2(hctx, 0, size, &bl, CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
  // 读取失败时不尝试解析部分元数据。
  if (r < 0) {
    CLS_ERR("ERROR: %s: cls_cxx_read2() on obj returned %d", __PRETTY_FUNCTION__, r);
    return r;
  }

  // 零字节表示没有可解码的队列信息，统一返回无数据错误。
  if (r == 0) {
    // 查询可能只是探测对象类型，此标志仅影响日志级别。
    if (get_info) {
      CLS_LOG(5, "%s: Zero length object, likely probe, returning ENODATA", __PRETTY_FUNCTION__);
    } else {
      CLS_ERR("ERROR: %s: Zero length object, returning ENODATA", __PRETTY_FUNCTION__);
    }
    return -ENODATA;
  }

  try {
    auto iter = bl.cbegin();
    // 从对象起点恢复队列信息，包含日志项有效性校验。
    decode(*info, iter);
  // 非空对象的格式损坏与空对象分开报告。
  } catch (const ceph::buffer::error& err) {
    CLS_ERR("ERROR: %s: failed decoding header", __PRETTY_FUNCTION__);
    return -EIO;
  }

  // 指定版本时实例与序号必须同时相同，冲突后客户端可重读快照。
  if (objv && !(info->version== *objv)) {
    auto s1 = info->version.to_str();
    auto s2 = objv->to_str();
    CLS_ERR("%s: version mismatch (header=%s, req=%s), canceled operation",
	    __PRETTY_FUNCTION__, s1.c_str(), s2.c_str());
    // 取消当前操作，避免把基于旧版本的更新套到新快照上。
    return -ECANCELED;
  }

  return 0;
}

// 创建队列元数据，非独占重试可复用满足条件的现有对象。
int create_meta(cls_method_context_t hctx,
		ceph::buffer::list* in, ceph::buffer::list* out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::create_meta op;
  try {
    auto iter = in->cbegin();
    // 先解出创建参数，无法解析的请求按参数错误返回。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    CLS_ERR("ERROR: %s: failed to decode request: %s", __PRETTY_FUNCTION__,
	    err.what());
    return -EINVAL;
  }

  // 即使提供了对象名前缀，队列标识也不能为空。
  if (op.id.empty()) {
    CLS_ERR("%s: ID cannot be empty", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  // 两项字节上限必须非零且载荷上限不得大于分片预算，此处未计条目头。
  if (op.max_part_size == 0 ||
      op.max_entry_size == 0 ||
      op.max_entry_size > op.max_part_size) {
    CLS_ERR("ERROR: %s: invalid dimensions.", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  std::uint64_t size;

  // 查询的是本次类调用的目标对象，未找到时才走新建路径。
  int r = cls_cxx_stat2(hctx, &size, nullptr);
  // 除对象不存在之外的查询错误都不能当作允许新建。
  if (r < 0 && r != -ENOENT) {
    CLS_ERR("ERROR: %s: cls_cxx_stat2() on obj returned %d",
	    __PRETTY_FUNCTION__, r);
    return r;
  }
  // 独占创建只看对象是否存在，连零长度对象也会冲突。
  if (op.exclusive && r == 0) {
    CLS_ERR("%s: exclusive create but queue already exists",
	    __PRETTY_FUNCTION__);
    return -EEXIST;
  }

  // 非独占重试需要读出旧快照，不能覆盖已有分片范围和日志。
  if (r == 0) {
    CLS_LOG(5, "%s: FIFO already exists, reading from disk and comparing.",
	    __PRETTY_FUNCTION__);
    ceph::buffer::list bl;
    // 读取旧对象的全部内容，读失败时保留原错误。
    r = cls_cxx_read2(hctx, 0, size, &bl, CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
    if (r < 0) {
      CLS_ERR("ERROR: %s: cls_cxx_read2() on obj returned %d",
	      __PRETTY_FUNCTION__, r);
      return r;
    }

    info header;
    try {
      auto iter = bl.cbegin();
      // 已有对象必须能解成队列快照，空对象在此也会解码失败。
      decode(header, iter);
    } catch (const ceph::buffer::error& err) {
      CLS_ERR("ERROR: %s: failed decoding header: %s",
	      __PRETTY_FUNCTION__, err.what());
      return -EIO;
    }

    // 始终比较标识，只核对显式提供的前缀和版本，不比较新旧容量。
    if (!(header.id == op.id &&
          (!op.oid_prefix ||
           header.oid_prefix == *op.oid_prefix) &&
          (!op.version ||
           header.version == *op.version))) {
      CLS_ERR("%s: failed to re-create existing queue "
	      "with different params", __PRETTY_FUNCTION__);
      // 身份条件不符时拒绝复用，也不替换原队列。
      return -EEXIST;
    }

    // 匹配时直接成功，原有容量配置和版本均保持不变。
    return 0; /* already exists */
  }
  info header;

  // 新对象从默认的无队头状态开始，先填入逻辑标识。
  header.id = op.id;
  // 显式版本沿用请求序号，空实例交给写头函数补齐。
  if (op.version) {
    header.version = *op.version;
  } else {
    static constexpr auto DEFAULT_INSTANCE_SIZE = 16;
    char buf[DEFAULT_INSTANCE_SIZE + 1];
    // 缺省版本在这里生成实例串并从序号一开始。
    cls_gen_rand_base64(buf, sizeof(buf));
    buf[DEFAULT_INSTANCE_SIZE] = '\0';
    header.version.instance = buf;
    header.version.ver = 1;
  }
  // 只在新建时确定前缀，供客户端以后定位所有分片。
  header.oid_prefix = new_oid_prefix(op.id, op.oid_prefix);

  // 两项容量参数会随元数据查询返回，并复制到各分片头。
  header.params.max_part_size = op.max_part_size;
  header.params.max_entry_size = op.max_entry_size;
  // 从预算中预留一条最大载荷及其头部，差额不足头长时无符号减法会回绕。
  header.params.full_size_threshold = op.max_part_size - op.max_entry_size - part_entry_overhead;

  // 本次只写元数据对象，首个数据分片由客户端后续准备。
  r = write_header(hctx, header);
  // 写入子操作失败则创建失败，不能仅凭已生成前缀判定成功。
  if (r < 0) {
    CLS_ERR("%s: failed to write header: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  return 0;
}

// 对指定版本的队列应用增量，分片的实际创建或删除由客户端另行执行。
int update_meta(cls_method_context_t hctx, ceph::buffer::list* in,
		ceph::buffer::list* out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::update_meta op;
  try {
    auto iter = in->cbegin();
    // 解出更新依据和变更集，格式错误时尚未读取对象。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  // 缺少实例标识无法判定是否同一队列，拒绝无条件更新。
  if (op.version.empty()) {
    CLS_ERR("%s: no version supplied", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  info header;

  // 在同一次对象调用中读取并核对版本，防止覆盖其他请求已提交的进展。
  int r = read_header(hctx, op.version, &header);
  // 版本冲突或读取失败时不应用任何变更。
  if (r < 0) {
    return r;
  }

  // 把可选编号转换为客户端与服务端共用的增量表示。
  auto u = fifo::update().tail_part_num(op.tail_part_num)
    .head_part_num(op.head_part_num)
    .min_push_part_num(op.min_push_part_num)
    .max_push_part_num(op.max_push_part_num)
    // 移入新增与移除向量，保留两组操作各自的含义。
    .journal_entries_add(
      std::move(op.journal_entries_add))
    .journal_entries_rm(
      std::move(op.journal_entries_rm));

  // 仅实际修改字段或集合时才在快照内递增一次版本。
  auto changed = header.apply_update(u);
  // 空更新也返回成功，但不产生整对象写入。
  if (changed) {
    // 将新版本和对应变更一起写回，失败时向上返回写错误。
    r = write_header(hctx, header);
    if (r < 0) {
      CLS_ERR("%s: failed to write header: r=%d", __PRETTY_FUNCTION__, r);
      return r;
    }
  } else {
    CLS_LOG(10, "%s: No change, nothing to write.",
	    __PRETTY_FUNCTION__);
  }

  return 0;
}

// 返回队列状态与当前类实现使用的分片布局尺寸。
int get_meta(cls_method_context_t hctx, ceph::buffer::list* in,
	     ceph::buffer::list* out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::get_meta op;
  try {
    auto iter = in->cbegin();
    // 解析可选版本条件，请求格式错误时不生成回复。
    decode(op, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  op::get_meta_reply reply;
  // 直接把快照读入回复，并允许以探测方式记录空对象。
  int r = read_header(hctx, op.version, &reply.info, true);
  // 条件不符或快照不可读时只返回错误码。
  if (r < 0) {
    return r;
  }

  // 告知客户端每片的预留字节数和每条记录的额外字节数。
  reply.part_header_size = CLS_FIFO_MAX_PART_HEADER_SIZE;
  reply.part_entry_overhead = part_entry_overhead;

  // 查询数据通过输出缓冲区交给调用方，方法状态另行返回。
  encode(reply, *out);

  return 0;
}

// 初始化单个分片，重复执行时保留已有数据与游标。
int init_part(cls_method_context_t hctx, ceph::buffer::list* in,
	      ceph::buffer::list *out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::init_part op;
  try {
    auto iter = in->cbegin();
    // 解析从队列复制的容量参数，无法解码时拒绝建片。
    decode(op, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  std::uint64_t size;

  // 先按目标对象是否存在以及是否有内容区分首次初始化和重放。
  int r = cls_cxx_stat2(hctx, &size, nullptr);
  // 只有未找到对象时才能忽略查询错误继续初始化。
  if (r < 0 && r != -ENOENT) {
    CLS_ERR("ERROR: %s: cls_cxx_stat2() on obj returned %d", __PRETTY_FUNCTION__, r);
    return r;
  }
  // 非空对象必须先验证旧头，不能重置其追加位置。
  if (r == 0 && size > 0) {
    part_header part_header;
    // 读头失败时拒绝用空头覆盖现有内容。
    r = read_part_header(hctx, &part_header);
    if (r < 0) {
      CLS_ERR("%s: failed to read part header", __PRETTY_FUNCTION__);
      return r;
    }

    // 两项大小和判满阈值任一不同都视为建片冲突。
    if (!(part_header.params == op.params)) {
      CLS_ERR("%s: failed to re-create existing part with different "
	      "params", __PRETTY_FUNCTION__);
      return -EEXIST;
    }

    // 参数一致即视为步骤已完成，保留原随机标识和条目。
    return 0; /* already exists */
  }

  part_header part_header;

  // 对象缺失或长度为零时直接采用请求中的分片参数。
  part_header.params = op.params;

  // 首条记录从预留区之后开始，尚无最近写入位置。
  part_header.min_ofs = CLS_FIFO_MAX_PART_HEADER_SIZE;
  part_header.last_ofs = 0;
  // 空片的可见起点与追加位置重合。
  part_header.next_ofs = part_header.min_ofs;
  // 首次追加之前，头部时间取初始化时刻。
  part_header.max_time = ceph::real_clock::now();

  // 为本片生成条目共用的随机标识，读取时与前导结构比对。
  cls_gen_random_bytes(reinterpret_cast<char *>(&part_header.magic),
		       sizeof(part_header.magic));

  // 只写初始头部，预留区剩余空间无需补零。
  r = write_part_header(hctx, part_header);
  // 写头失败交给调用方处理，不能确认建片步骤完成。
  if (r < 0) {
    CLS_ERR("%s: failed to write header: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  return 0;
}

// 追加位置恰好等于阈值时仍允许再写一条，只有超过才算满。
bool full_part(const part_header& part_header)
{
  return (part_header.next_ofs > part_header.params.full_size_threshold);
}

// 按顺序接收能写入本片的批次前缀，通过方法返回值报告条数。
int push_part(cls_method_context_t hctx, ceph::buffer::list* in,
	      ceph::buffer::list* out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::push_part op;
  try {
    auto iter = in->cbegin();
    // 解析载荷队列及声明总长，编码不完整时按参数错误返回。
    decode(op, iter);
  } catch (const ceph::buffer::error& err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  part_header part_header;
  // 从目标分片读取当前追加位置、序号和容量规则。
  int r = read_part_header(hctx, &part_header);
  // 分片已被裁掉时向客户端传回对象缺失，供其刷新元数据。
  if (r < 0) {
    CLS_ERR("%s: failed to read part header", __PRETTY_FUNCTION__);
    return r;
  }

  // 估算整批占用时每条都要加上前导结构和时间头。
  std::uint64_t effective_len = op.total_len + op.data_bufs.size() *
    part_entry_overhead;

  // 整批超过分片总预算属于参数错误，这里尚未扣掉本片已用空间。
  if (effective_len > part_header.params.max_part_size) {
    return -EINVAL;
  }

  // 开始时已满才返回范围错误，客户端据此准备下一头分片。
  if (full_part(part_header)) {
    return -ERANGE;
  }

  // 整批只取一次时间，所有实际写入的条目共用它。
  auto now = ceph::real_clock::now();
  struct entry_header entry_header = { now };
  ceph::buffer::list entry_header_bl;
  // 时间头只编码一次，随后在各条载荷前复用。
  encode(entry_header, entry_header_bl);

  // 头内的最大序号是下一条可分配的序号。
  auto max_index = part_header.max_index;
  // 保留本批写入起点，另用可变偏移逐条推进。
  const auto write_ofs = part_header.next_ofs;
  auto ofs = part_header.next_ofs;

  entry_header_pre pre_header;
  // 每条都带相同的分片标识和前导结构长度，保留字段清零。
  pre_header.magic = part_header.magic;
  pre_header.pre_size = sizeof(pre_header);
  pre_header.reserved = 0;

  std::uint64_t total_data = 0;
  // 在移动任何载荷前累计整批实际字节数，包括可能留待下次写入的部分。
  for (auto& data : op.data_bufs) {
    total_data += data.length();
  }
  // 声明总长不符会使容量估算失真，拒绝整批请求。
  if (total_data != op.total_len) {
    CLS_ERR("%s: length mismatch: op.total_len=%" PRId64
	    " total data received=%" PRId64,
            __PRETTY_FUNCTION__, op.total_len, total_data);
    return -EINVAL;
  }


  // 计数只覆盖已经拼入连续写缓冲区的条目。
  int entries_pushed = 0;
  ceph::buffer::list all_data;
  // 按请求顺序拼接，跨过阈值后剩余条目由客户端保留。
  for (auto& data : op.data_bufs) {
    // 每写入一条后用新的追加位置重新判满，允许部分成功。
    if (full_part(part_header))
      break;

    // 前导结构记录两段变长内容的字节数及当前序号。
    pre_header.header_size = entry_header_bl.length();
    pre_header.data_size = data.length();
    pre_header.index = max_index;

    // 复制本条前导结构，下一轮改写临时结构不会改变已拼好的内容。
    bufferptr pre(reinterpret_cast<char*>(&pre_header), sizeof(pre_header));
    // 游标增量包括两段头与载荷，不能只按用户数据长度推进。
    auto entry_write_len = pre.length() + entry_header_bl.length() + data.length();
    // 先追加前导结构与时间头，读者按相同顺序拆分。
    all_data.append(pre);
    all_data.append(entry_header_bl);
    // 转移载荷缓冲链，后续循环不再读取这一条。
    all_data.claim_append(data);

    // 保存本条的起点作为最近记录标记，再前移到下一条。
    part_header.last_ofs = ofs;
    ofs += entry_write_len;
    // 序号和本批成功条数各增长一，二者起始值可能不同。
    ++max_index;
    ++entries_pushed;
    // 将下一序号和下一偏移写入快照，供下一轮判满与最终回写。
    part_header.max_index = max_index;
    part_header.next_ofs = ofs;
  }
  // 头部时间与本批各条记录中的时间一致。
  part_header.max_time = now;

  // 只写已接纳前缀的实际字节数，不能使用整批估算值。
  auto write_len = all_data.length();

  // 从原追加位置把连续数据交给当前 OSD 操作的写子操作。
  r = cls_cxx_write2(hctx, write_ofs, write_len,
		     &all_data, CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);

  // 数据写入报错时不再尝试推进分片头。
  if (r < 0) {
    CLS_ERR("%s: failed to write entries (ofs=%" PRIu64
	    " len=%u): r=%d", __PRETTY_FUNCTION__, write_ofs,
	    write_len, r);
    return r;
  }


  // 在同一对象事务中登记新的分片边界，前一次子操作成功尚不代表提交。
  r = write_part_header(hctx, part_header);
  // 写头失败时整个方法返回错误，不向客户端确认任何条数。
  if (r < 0) {
    CLS_ERR("%s: failed to write header: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  // 零条进展按异常返回，正常客户端会在发起调用前过滤空批次。
  if (entries_pushed == 0) {
    CLS_ERR("%s: pushed no entries? Can't happen!", __PRETTY_FUNCTION__);
    return -EFAULT;
  }

  // 客户端通过返回向量取得此正数，只从待写队列移除对应前缀。
  return entries_pushed;
}

// 为一次列举或裁剪维护片内读游标，预读本身不改变可见范围。
class EntryReader {
  // 缓存不足时一次最多补读 128 KiB。
  static constexpr std::uint64_t prefetch_len = (128 * 1024);

  // 借用当前对象类调用上下文，所有读取都针对同一分片。
  cls_method_context_t hctx;

  // 引用调用者持有的分片头，起点和终点均据此确定。
  const fifo::part_header& part_header;

  // 下一段待读数据在对象内的绝对字节偏移。
  std::uint64_t ofs;
  // 从当前偏移开始尚未消费的连续字节。
  ceph::buffer::list data;

  // 尝试备齐所需字节，补读一次仍不足就报错。
  int fetch(std::uint64_t num_bytes);
  // 把缓存前缀移入输出并推进游标。
  int read(std::uint64_t num_bytes, ceph::buffer::list* pbl);
  // 复制固定长度数据到调用方内存，保留原读位置。
  int peek(std::uint64_t num_bytes, char *dest);
  // 消费指定字节但不向调用方交付内容。
  int seek(std::uint64_t num_bytes);

public:
  // 起始位置不得早于可见下界，旧标记被裁剪后自动从新起点读取。
  EntryReader(cls_method_context_t hctx,
              const fifo::part_header& part_header,
              uint64_t ofs) : hctx(hctx),
			      part_header(part_header),
			      ofs(ofs < part_header.min_ofs ?
				  part_header.min_ofs :
				  ofs) {}

  // 返回下一次读取的绝对位置，裁剪用它确定新的可见起点。
  std::uint64_t get_ofs() const {
    return ofs;
  }

  // 追加位置本身没有条目，抵达或越过都停止读取。
  bool end() const {
    return (ofs >= part_header.next_ofs);
  }

  // 检查当前起点的前导结构，成功时仍停在该条起点。
  int peek_pre_header(entry_header_pre* pre_header);
  // 消费一条完整记录，载荷、原起点和时间均可按需省略输出。
  int get_next_entry(ceph::buffer::list* pbl,
                     std::uint64_t* pofs,
                     ceph::real_time* pmtime);
};


// 从缓存尾部接续读取，缓存足够时不发起对象读。
int EntryReader::fetch(std::uint64_t num_bytes)
{
  CLS_LOG(5, "%s: fetch %d bytes, ofs=%d data.length()=%d", __PRETTY_FUNCTION__, (int)num_bytes, (int)ofs, (int)data.length());
  // 仅缺少所需字节时再补一个预读块。
  if (data.length() < num_bytes) {
    ceph::buffer::list bl;
    CLS_LOG(5, "%s: reading % " PRId64 " bytes at ofs=%" PRId64, __PRETTY_FUNCTION__,
	    prefetch_len, ofs + data.length());
    // 已缓存的部分尚未推进游标，底层读偏移须额外跳过它。
    int r = cls_cxx_read2(hctx, ofs + data.length(), prefetch_len, &bl, CEPH_OSD_OP_FLAG_FADVISE_WILLNEED);
    // 对象读失败时不拼接本次返回的数据。
    if (r < 0) {
      CLS_ERR("ERROR: %s: cls_cxx_read2() on obj returned %d", __PRETTY_FUNCTION__, r);
      return r;
    }
    // 接管新缓冲链，保持已缓存的前缀仍在最前面。
    data.claim_append(bl);
  }

  // 此处只补读一次，按转为无符号整型后的请求长度检查是否仍不足。
  if (static_cast<unsigned>(num_bytes) > data.length()) {
    CLS_ERR("%s: requested %" PRId64 " bytes, but only "
	    "%u were available", __PRETTY_FUNCTION__, num_bytes, data.length());
    // 短读或单次预读不足都可能触发范围错误。
    return -ERANGE;
  }

  return 0;
}

// 先确认缓存可用，再同时更新缓存前端和绝对位置。
int EntryReader::read(std::uint64_t num_bytes, ceph::buffer::list* pbl)
{
  // 请求字节没有备齐时保留当前游标并返回错误。
  int r = fetch(num_bytes);
  if (r < 0) {
    return r;
  }
  // 从缓存移走指定前缀，余下字节留给下一段读取。
  data.splice(0, num_bytes, pbl);

  // 只按本次消费量推进，预读的多余部分不计入。
  ofs += num_bytes;

  return 0;
}

// 查看前导结构时复制字节，不从缓存中删除。
int EntryReader::peek(std::uint64_t num_bytes, char* dest)
{
  // 先确保能复制完整结构，失败时不填写目标内存。
  int r = fetch(num_bytes);
  if (r < 0) {
    return r;
  }

  // 从缓存首字节复制，后续仍可按记录声明的长度跳过它。
  data.begin().copy(num_bytes, dest);

  return 0;
}

// 通过普通读取丢弃一段内容，跳过载荷也可能触发底层读取。
int EntryReader::seek(std::uint64_t num_bytes)
{
  ceph::buffer::list bl;

  CLS_LOG(5, "%s:%d: num_bytes=%" PRIu64, __PRETTY_FUNCTION__, __LINE__, num_bytes);
  // 临时缓冲区随函数退出释放，读取错误原样交给调用者。
  return read(num_bytes, &bl);
}

// 在信任条目长度之前先检查读位置和分片标识。
int EntryReader::peek_pre_header(entry_header_pre* pre_header)
{
  // 已到追加位置就没有下一条可供查看。
  if (end()) {
    return -ENOENT;
  }

  // 按当前固定结构的大小窥读，不使用尚未解析的长度字段。
  int r = peek(sizeof(*pre_header),
	       reinterpret_cast<char*>(pre_header));
  // 缓存不足或读取出错时不再检查结构内容。
  if (r < 0) {
    CLS_ERR("ERROR: %s: peek() size=%zu failed: r=%d", __PRETTY_FUNCTION__,
	    sizeof(pre_header), r);
    return r;
  }

  // 标识不匹配时不能把当前位置当成条目起点，返回范围错误。
  if (pre_header->magic != part_header.magic) {
    CLS_ERR("ERROR: %s: unexpected pre_header magic", __PRETTY_FUNCTION__);
    return -ERANGE;
  }

  return 0;
}


// 按前导结构给出的长度依次读取时间头和用户载荷。
int EntryReader::get_next_entry(ceph::buffer::list* pbl,
                                std::uint64_t* pofs,
                                ceph::real_time* pmtime)
{
  entry_header_pre pre_header;
  // 在推进游标之前确认当前条目属于本片。
  int r = peek_pre_header(&pre_header);
  // 起点校验失败就停止，不能据错误长度跳到下一条。
  if (r < 0) {
    CLS_ERR("ERROR: %s: peek_pre_header() failed: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  // 需要续读标记时保存前导结构起点，而非读取结束位置。
  if (pofs) {
    *pofs = ofs;
  }

  CLS_LOG(5, "%s:%d: pre_header.pre_size=%" PRIu64, __PRETTY_FUNCTION__, __LINE__,
	  uint64_t(pre_header.pre_size));
  // 按记录声明的前导长度移动到版本化时间头。
  r = seek(pre_header.pre_size);
  // 跳过前导结构失败就无法确定时间头位置。
  if (r < 0) {
    CLS_ERR("ERROR: %s: failed to seek: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  ceph::buffer::list header;
  CLS_LOG(5, "%s:%d: pre_header.header_size=%d", __PRETTY_FUNCTION__, __LINE__, (int)pre_header.header_size);
  // 单独取出时间头的编码范围，避免解码时误读载荷。
  r = read(pre_header.header_size, &header);
  // 时间头读取失败则不继续消费后面的用户数据。
  if (r < 0) {
    CLS_ERR("ERROR: %s: failed to read entry header: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  entry_header entry_header;
  auto iter = header.cbegin();
  try {
    // 即使调用方只想跳过本条，也要解析时间头。
    decode(entry_header, iter);
  // 时间头格式损坏按对象数据错误报告。
  } catch (ceph::buffer::error& err) {
    CLS_ERR("%s: failed decoding entry header", __PRETTY_FUNCTION__);
    return -EIO;
  }

  // 只有请求时间的调用方才接收解出的批次时间。
  if (pmtime) {
    *pmtime = entry_header.mtime;
  }

  // 列举结果需要载荷，直接把对应字节移到输出缓冲区。
  if (pbl) {
    r = read(pre_header.data_size, pbl);
    // 载荷读失败时本条未完成，调用方不能使用之前填入的标记。
    if (r < 0) {
      CLS_ERR("%s: failed reading data: r=%d", __PRETTY_FUNCTION__, r);
      return r;
    }
  } else {
    // 续读或裁剪只需越过本条，但仍要消费完整载荷。
    r = seek(pre_header.data_size);
    // 跳过失败时不能把当前位置当作下一条起点。
    if (r < 0) {
      CLS_ERR("ERROR: %s: failed to seek: r=%d", __PRETTY_FUNCTION__, r);
      return r;
    }
  }

  return 0;
}

// 调整单个分片的可见下界，满足整片移除条件时直接删对象。
int trim_part(cls_method_context_t hctx,
	      ceph::buffer::list *in, ceph::buffer::list *out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::trim_part op;
  try {
    auto iter = in->cbegin();
    // 解出目标偏移和是否保留目标，请求损坏时不改分片。
    decode(op, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  part_header part_header;
  // 先读取当前可见区间，判断重试是否已经达到裁剪目标。
  int r = read_part_header(hctx, &part_header);
  // 读取失败时不能推断分片已裁空，原样返回错误。
  if (r < 0) {
    CLS_ERR("%s: failed to read part header", __PRETTY_FUNCTION__);
    return r;
  }

  // 目标已在不可见区间内，重复裁剪无需写头。
  if (op.ofs < part_header.min_ofs) {
    return 0;
  }
  // 要保留的条目恰好是当前首条时，没有更早记录需要裁掉。
  if (op.exclusive && op.ofs == part_header.min_ofs) {
    return 0;
  }

  // 目标到达或越过追加位置，现有可见条目全部在裁剪范围内。
  if (op.ofs >= part_header.next_ofs) {
    // 只有同时判满才在此路径移除对象，仍可追加的分片要保留。
    if (full_part(part_header)) {
      /*
       * trim full part completely: remove object
       */

      // 删除作用于当前分片对象，队列元数据由客户端另行协调。
      r = cls_cxx_remove(hctx);
      // 删除失败直接上报，不再尝试改写分片头。
      if (r < 0) {
        CLS_ERR("%s: ERROR: cls_cxx_remove() returned r=%d", __PRETTY_FUNCTION__, r);
	return r;
      }

      // 对象已安排删除，成功路径也必须跳过末尾的写头。
      return 0;
    }

    // 未满分片只把两套下界推进到各自终点，后续仍从原末尾追加。
    part_header.min_ofs = part_header.next_ofs;
    part_header.min_index = part_header.max_index;
  } else {
    // 区间内的目标必须是条目起点，按该偏移构造读游标。
    EntryReader reader(hctx, part_header, op.ofs);

    entry_header_pre pre_header;
    // 先窥读序号并核对标识，避免把任意字节位置写成新下界。
    int r = reader.peek_pre_header(&pre_header);
    // 定位失败时保持原有可见范围。
    if (r < 0) {
      return r;
    }

    // 排除目标时不移动游标，保留目标本身的序号。
    if (op.exclusive) {
      part_header.min_index = pre_header.index;
    } else {
      // 包含目标时跳过整条记录，才能获得下一条的字节起点。
      r = reader.get_next_entry(nullptr, nullptr, nullptr);
      // 无法完整跳过目标就不回写新的下界。
      if (r < 0) {
	CLS_ERR("ERROR: %s: unexpected failure at get_next_entry: r=%d",
		__PRETTY_FUNCTION__, r);
	return r;
      }
      // 与已经前移的字节位置对应，最小序号也跳过目标。
      part_header.min_index = pre_header.index + 1;
    }

    // 取保留目标或越过目标后的游标，旧载荷字节仍留在对象中。
    part_header.min_ofs = reader.get_ofs();
  }

  // 将新的字节下界与序号下界一起写回，不改变追加位置。
  r = write_part_header(hctx, part_header);
  // 写头失败则不能确认此次逻辑裁剪。
  if (r < 0) {
    CLS_ERR("%s: failed to write header: r=%d", __PRETTY_FUNCTION__, r);
    return r;
  }

  return 0;
}

// 从标记之后列举一页可见记录，并报告本片是否还有数据和写入空间。
int list_part(cls_method_context_t hctx, ceph::buffer::list* in,
	      ceph::buffer::list* out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::list_part op;
  try {
    auto iter = in->cbegin();
    // 解析标记偏移与期望条数，非法编码不产生页面。
    decode(op, iter);
  } catch (const buffer::error &err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  part_header part_header;
  // 以当前分片头限定本次读取范围，读取失败时直接结束。
  int r = read_part_header(hctx, &part_header);
  if (r < 0) {
    CLS_ERR("%s: failed to read part header", __PRETTY_FUNCTION__);
    return r;
  }

  // 请求偏移早于可见下界时，读者会自动移到第一条可见记录。
  EntryReader reader(hctx, part_header, op.ofs);

  // 用原请求偏移判断是否要跳过标记，避免误跳过裁剪后新的首条。
  if (op.ofs >= part_header.min_ofs &&
      !reader.end()) {
    // 标记仍在有效区间就先消费该条，下一条才是本页第一项。
    r = reader.get_next_entry(nullptr, nullptr, nullptr);
    // 不能完整跳过标记时返回错误，避免从错误位置续读。
    if (r < 0) {
      CLS_ERR("ERROR: %s: unexpected failure at get_next_entry: r=%d", __PRETTY_FUNCTION__, r);
      return r;
    }
  }

  op::list_part_reply reply;

  // 将调用方要求限制在单次上限内，非正值不会进入读取循环。
  auto max_entries = std::min(op.max_entries, op::MAX_LIST_ENTRIES);

  // 按条目顺序读取，达到本页条数限制或片尾即停止。
  for (int i = 0; i < max_entries && !reader.end(); ++i) {
    ceph::buffer::list data;
    ceph::real_time mtime;
    std::uint64_t ofs;

    // 一次取得用户载荷、条目起点和追加时间。
    r = reader.get_next_entry(&data, &ofs, &mtime);
    // 任一条读取失败就放弃本页，之前收集的条目尚未编码输出。
    if (r < 0) {
      CLS_ERR("ERROR: %s: unexpected failure at get_next_entry: r=%d",
	      __PRETTY_FUNCTION__, r);
      return r;
    }

    // 将载荷移入回复并携带起点，客户端用它构造后续标记。
    reply.entries.emplace_back(std::move(data), ofs, mtime);
  }

  // 页末游标仍在追加位置之前才表示本片有更多记录。
  reply.more = !reader.end();
  // 能否再追加由分片阈值决定，与本页是否读尽相互独立。
  reply.full_part = full_part(part_header);

  // 完整页面和两个状态一起编码到类调用输出。
  encode(reply, *out);

  return 0;
}

// 查询目标分片头，客户端可用最近记录偏移和时间构造队头信息。
int get_part_info(cls_method_context_t hctx, ceph::buffer::list *in,
		  ceph::buffer::list *out)
{
  CLS_LOG(5, "%s", __PRETTY_FUNCTION__);

  op::get_part_info op;
  try {
    auto iter = in->cbegin();
    // 空参数请求也须包含合法版本封装，否则返回参数错误。
    decode(op, iter);
  } catch (const ceph::buffer::error &err) {
    CLS_ERR("ERROR: %s: failed to decode request", __PRETTY_FUNCTION__);
    return -EINVAL;
  }

  op::get_part_info_reply reply;

  // 直接将头部解码到回复中，无需扫描条目。
  int r = read_part_header(hctx, &reply.header);
  // 分片缺失或头部损坏时不返回默认构造的快照。
  if (r < 0) {
    CLS_ERR("%s: failed to read part header", __PRETTY_FUNCTION__);
    return r;
  }

  // 将分片头包装为查询回复交给客户端解码。
  encode(reply, *out);

  return 0;
}
}
} // namespace rados::cls::fifo

// OSD 加载对象类时绑定方法入口，并计算客户端组批所需的额外开销。
CLS_INIT(fifo)
{
  using namespace rados::cls::fifo;
  CLS_LOG(0, "Loaded fifo class!");

  // 类句柄标识注册目标，后续各句柄分别接收对应方法的注册结果。
  cls_handle_t h_class;
  cls_method_handle_t h_create_meta;
  cls_method_handle_t h_get_meta;
  cls_method_handle_t h_update_meta;
  cls_method_handle_t h_init_part;
  cls_method_handle_t h_push_part;
  cls_method_handle_t h_trim_part;
  cls_method_handle_t h_list_part;
  cls_method_handle_t h_get_part_info;

  using namespace rados::cls::fifo;
  // 以客户端共用的类名注册，供 OSD 按请求中的类名查找。
  cls_register(ClassId::name, &h_class);
  // 注册器从方法描述取得读写标志，供 OSD 核对实际子操作。
  ClassRegistrar<ClassId> cls(h_class);

  // 创建入口可以读取旧对象，也可以整体写入新元数据。
  cls.register_cxx_method(method::create_meta,   create_meta,   &h_create_meta);
  // 查询入口通过输出缓冲区返回快照及布局信息。
  cls.register_cxx_method(method::get_meta,      get_meta,      &h_get_meta);
  // 条件更新入口负责版本核对和元数据回写。
  cls.register_cxx_method(method::update_meta,   update_meta,   &h_update_meta);
  // 建片入口支持重放时核对已有头部。
  cls.register_cxx_method(method::init_part,     init_part,     &h_init_part);
  // 追加入口通过方法返回值传递本次接收条数。
  cls.register_cxx_method(method::push_part,     push_part,     &h_push_part);
  // 裁剪入口可更新下界或直接删除已满分片。
  cls.register_cxx_method(method::trim_part,     trim_part,     &h_trim_part);
  // 将线上名称 part_list 关联到本地列举函数。
  cls.register_cxx_method(method::list_part,     list_part,     &h_list_part);
  // 分片信息入口只读取头部并编码回复。
  cls.register_cxx_method(method::get_part_info, get_part_info, &h_get_part_info);

  /* calculate entry overhead */
  struct entry_header entry_header;
  ceph::buffer::list entry_header_bl;
  // 用实际编码测量时间头连同版本封装的字节数。
  encode(entry_header, entry_header_bl);

  // 再加上直接写出的紧凑前导结构，供判满阈值与批量估算共用。
  part_entry_overhead = sizeof(entry_header_pre) + entry_header_bl.length();

  return;
}
