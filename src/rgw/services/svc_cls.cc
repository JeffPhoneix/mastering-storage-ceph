// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab ft=cpp


#include "svc_cls.h"
#include "svc_zone.h"

#include "rgw_zone.h"

#include "cls/otp/cls_otp_client.h"
#include "cls/log/cls_log_client.h"
#include "cls/lock/cls_lock_client.h"


#define dout_subsys ceph_subsys_rgw

using namespace std;

// 未指定锁名时，加锁和解锁都使用这个名字，锁的作用域仍限于目标对象。
static string log_lock_name = "rgw_log_lock";

// 启动对象类服务时只调用 MFA 的启动钩子。
int RGWSI_Cls::do_start(optional_yield y, const DoutPrefixProvider *dpp)
{
  // 直接调用继承的默认钩子，当前返回零，不会在启动时校验某个用户。
  int r = mfa.do_start(y, dpp);
  // 若钩子报告失败，将原错误交给父服务的启动流程。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "ERROR: failed to start mfa service" << dendl;
    return r;
  }

  return 0;
}

// 按用户构造验证码对象引用，供设备管理和请求验证共用。
int RGWSI_Cls::MFA::get_mfa_ref(const DoutPrefixProvider *dpp, const rgw_user& user, rgw_rados_ref *ref)
{
  // 设备序列号是对象内的键，用户标识才决定对象名。
  string oid = get_mfa_oid(user);
  // 从当前区域配置选择验证码池，避免把设备配置写入用户主记录池。
  rgw_raw_obj o(cls->zone_svc->get_zone_params().otp_pool, oid);

  // 打开池并设置对象定位键，此步尚未读取设备。
  auto r = rgw_get_rados_ref(dpp, cls->rados, o, ref);
  // 池上下文初始化失败时保留底层错误，调用方不能使用该引用。
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to open rados context for " << o << dendl;
    return r;
  }

  return 0;
}

// 在 S3 路径上，用户层已确认序列号属于该用户，此处负责核验动态口令。
int RGWSI_Cls::MFA::check_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, const string& otp_id, const string& pin, optional_yield y)
{
  rgw_rados_ref ref;
  // 先定位该用户的设备集合，再在集合中按序列号校验。
  int r = get_mfa_ref(dpp, user, &ref);
  // 定位失败时尚无校验结果，直接返回存储错误。
  if (r < 0) {
    return r;
  }

  // 单独保存对象类的判定，区分调用成功和口令通过。
  rados::cls::otp::otp_check_t result;

  // 客户端同步提交校验写操作再读取判定结果，这条路径没有把协程让出点传下去。
  r = rados::cls::otp::OTP::check(cct, ref.ioctx, ref.obj.oid, otp_id, pin, &result);
  // 任一步访问或结果解码失败都不能继续读取判定字段。
  if (r < 0)
    return r;

  ldpp_dout(dpp, 20) << "OTP check, otp_id=" << otp_id << " result=" << (int)result.result << dendl;

  // 只有明确成功才返回零，用户层据此置位请求的 mfa_verified，其余判定统一拒绝。
  // S3 的认证后初始化不直接返回校验错误，删除指定版本等操作会再检查该标志。
  return (result.result == rados::cls::otp::OTP_CHECK_SUCCESS ? 0 : -EACCES);
}

// 把版本约束和修改时间编入设备写操作，实际提交由调用方完成。
void RGWSI_Cls::MFA::prepare_mfa_write(librados::ObjectWriteOperation *op,
                                 RGWObjVersionTracker *objv_tracker,
                                 const ceph::real_time& mtime)
{
  // 用局部跟踪器推导本次写版本，不回写调用方持有的版本状态。
  RGWObjVersionTracker ot;

  // 传入跟踪器时沿用已有读写版本，未传时从空版本开始。
  if (objv_tracker) {
    ot = *objv_tracker;
  }

  // 已有写标签时保留调用方指定的目标版本。
  if (ot.write_version.tag.empty()) {
    // 没有读标签就无法沿用旧版本序列。
    if (ot.read_version.tag.empty()) {
      // 为新序列生成写标签及初始版本号。
      ot.generate_new_write_ver(cct);
    } else {
      // 沿用读版本的标签，只把序号向前推进一次。
      ot.write_version = ot.read_version;
      ot.write_version.ver++;
    }
  }

  // 有待检查版本时先追加相等条件，再把版本更新放入同一对象操作。
  ot.prepare_op_for_write(op);
  // 把调用方提供的修改时间拆成秒和纳秒，保留元数据同步传入的时间。
  struct timespec mtime_ts = real_clock::to_timespec(mtime);
  // 指定本次对象写入的修改时间。
  op->mtime2(&mtime_ts);
}

// 把单台设备配置写入该用户的验证码对象。
int RGWSI_Cls::MFA::create_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, const rados::cls::otp::otp_info_t& config,
                         RGWObjVersionTracker *objv_tracker, const ceph::real_time& mtime, optional_yield y)
{
  rgw_rados_ref obj;
  // 按用户定位共享对象，新增设备无需单独开辟对象。
  int r = get_mfa_ref(dpp, user, &obj);
  // 没有可用的池上下文时终止，尚未提交配置。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 先装入版本检查和修改时间，使设备写入受同一版本条件约束。
  prepare_mfa_write(&op, objv_tracker, mtime);
  // 客户端把单条配置编码为设置操作，此时还没有发往 OSD。
  rados::cls::otp::OTP::create(&op, config);
  // 一次提交版本和设备变更，有协程时可让出执行权等待结果。
  r = obj.operate(dpp, std::move(op), y);
  // 提交或执行失败时把原错误交给上层，不在此处重试。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "OTP create, otp_id=" << config.id << " result=" << (int)r << dendl;
    return r;
  }

  return 0;
}

// 从用户的验证码对象中删除指定编号的设备。
int RGWSI_Cls::MFA::remove_mfa(const DoutPrefixProvider *dpp, 
                         const rgw_user& user, const string& id,
                         RGWObjVersionTracker *objv_tracker,
                         const ceph::real_time& mtime,
                         optional_yield y)
{
  rgw_rados_ref obj;
  // 删除和创建必须定位到同一个用户对象。
  int r = get_mfa_ref(dpp, user, &obj);
  // 定位失败时不能发出设备删除请求。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 先附加版本条件，防止有读版本约束的删除覆盖并发更新。
  prepare_mfa_write(&op, objv_tracker, mtime);
  // 仅把目标设备编号写入删除请求，不删除整个对象。
  rados::cls::otp::OTP::remove(&op, id);
  // 提交组合写操作并等到结果可用。
  r = obj.operate(dpp, std::move(op), y);
  // 删除失败时保留具体错误，供调用方决定后续处理。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "OTP remove, otp_id=" << id << " result=" << (int)r << dendl;
    return r;
  }

  return 0;
}

// 读取单台设备的配置，供需要设备参数的调用方使用。
int RGWSI_Cls::MFA::get_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, const string& id, rados::cls::otp::otp_info_t *result,
			    optional_yield y)
{
  rgw_rados_ref ref;

  // 通过用户确定设备编号的查找范围。
  int r = get_mfa_ref(dpp, user, &ref);
  // 对象引用不可用时直接结束查询。
  if (r < 0) {
    return r;
  }

  // 空操作指针让客户端自行构造同步读请求，按编号取回首个匹配项。
  r = rados::cls::otp::OTP::get(nullptr, ref.ioctx, ref.obj.oid, id, result);
  // 没有匹配项时透传不存在错误，读取和解码错误同样向上传递。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 按用户列出设备配置，不额外查询版本或修改时间。
int RGWSI_Cls::MFA::list_mfa(const DoutPrefixProvider *dpp, const rgw_user& user, list<rados::cls::otp::otp_info_t> *result,
			     optional_yield y)
{
  rgw_rados_ref ref;

  // 列表只覆盖当前用户对应的验证码对象。
  int r = get_mfa_ref(dpp, user, &ref);
  // 定位失败不能作为空设备列表处理。
  if (r < 0) {
    return r;
  }

  // 由客户端创建并执行同步读操作，解码成功后替换输出列表。
  r = rados::cls::otp::OTP::get_all(nullptr, ref.ioctx, ref.obj.oid, result);
  // 保留读取失败状态，让上层区分查询失败和确实没有设备。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 向处理验证码对象的 OSD 查询当前时间，供口令时间校准使用。
int RGWSI_Cls::MFA::otp_get_current_time(const DoutPrefixProvider *dpp, const rgw_user& user, ceph::real_time *result,
					 optional_yield y)
{
  rgw_rados_ref ref;

  // 用用户对象路由请求，使取时和校验使用相同的对象定位信息。
  int r = get_mfa_ref(dpp, user, &ref);
  // 定位失败时不使用网关本地时间代替。
  if (r < 0) {
    return r;
  }

  // 同步执行对象类取时方法并解码为实时时间点。
  r = rados::cls::otp::OTP::get_current_time(ref.ioctx, ref.obj.oid, result);
  // 取时或解码失败时由上层处理，输出不能作为校准依据。
  if (r < 0) {
    return r;
  }

  return 0;
}

// 按元数据键写入一组设备，元数据处理器用重置模式替换整份配置。
int RGWSI_Cls::MFA::set_mfa(const DoutPrefixProvider *dpp, const string& oid, const list<rados::cls::otp::otp_info_t>& entries,
			    bool reset_obj, RGWObjVersionTracker *objv_tracker,
			    const real_time& mtime,
			    optional_yield y)
{
  rgw_rados_ref obj;
  // 传入的键已经是完整对象名，直接在验证码池定位，避免重复添加用户前缀。
  int r = rgw_get_rados_ref(dpp, cls->rados,
			    { cls->zone_svc->get_zone_params().otp_pool, oid },
			    &obj);
  // 打开池失败时尚未安排删除或重建。
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to open rados context for " << oid << dendl;
    return r;
  }
  librados::ObjectWriteOperation op;
  // 仅在要求整份替换时清除旧对象，否则未列出的设备仍可保留。
  if (reset_obj) {
    // 先排入删除操作，清掉新列表中缺失的旧设备。
    op.remove();
    // 允许前一条删除子操作失败后继续，例如首次同步时对象尚不存在。
    op.set_op_flags2(LIBRADOS_OP_FLAG_FAILOK);
    // 以非独占模式建立写入目标，后面的版本操作排在重建之后。
    op.create(false);
  }
  // 把版本和修改时间附到同一写请求，不能把这里的检查理解成重建前的检查。
  prepare_mfa_write(&op, objv_tracker, mtime);
  // 将整组设备编码为一次对象类设置操作。
  rados::cls::otp::OTP::set(&op, entries);
  // 一次提交所有子操作，等待结果后才返回元数据处理器。
  r = obj.operate(dpp, std::move(op), y);
  // 写失败时向上返回，元数据处理器不会继续记录本次完成事件。
  if (r < 0) {
    ldpp_dout(dpp, 20) << "OTP set entries.size()=" << entries.size() << " result=" << (int)r << dendl;
    return r;
  }

  return 0;
}

// 按元数据键同时读取设备、版本及可选的修改时间。
int RGWSI_Cls::MFA::list_mfa(const DoutPrefixProvider *dpp, const string& oid, list<rados::cls::otp::otp_info_t> *result,
			     RGWObjVersionTracker *objv_tracker, ceph::real_time *pmtime,
			     optional_yield y)
{
  rgw_rados_ref ref;
  // 按原始键直接打开验证码对象，与批量写入使用相同的寻址方式。
  int r = rgw_get_rados_ref(dpp, cls->rados,
			    { cls->zone_svc->get_zone_params().otp_pool, oid },
			    &ref);
  // 无法取得对象引用时不继续构造复合读。
  if (r < 0) {
    ldpp_dout(dpp, 4) << "failed to open rados context for " << oid << dendl;
    return r;
  }
  librados::ObjectReadOperation op;
  struct timespec mtime_ts;
  // 仅在调用方需要修改时间时才追加对象状态查询。
  if (pmtime) {
    // 只请求修改时间，大小等其余状态不需要回填。
    op.stat2(nullptr, &mtime_ts, nullptr);
  }
  // 跟踪器在此重载中必须有效，版本读取与设备列表共用一次对象操作。
  objv_tracker->prepare_op_for_read(&op);
  // 客户端在已有操作后追加设备查询并同步执行，返回时已尝试解码列表。
  r = rados::cls::otp::OTP::get_all(&op, ref.ioctx, ref.obj.oid, result);
  // 复合读失败时不把临时修改时间交给上层。
  if (r < 0) {
    return r;
  }
  // 只有请求过状态且读取成功时才转换秒和纳秒并填入输出。
  if (pmtime) {
    *pmtime = ceph::real_clock::from_timespec(mtime_ts);
  }

  return 0;
}

// 为后续批量写日志准备一条内存记录。
void RGWSI_Cls::TimeLog::prepare_entry(cls::log::entry& entry,
                                       const real_time& ut,
                                       const string& section,
                                       const string& key,
                                       bufferlist& bl)
{
  // 记录时间、分区、键和载荷，尚未选择日志分片或提交写入。
  cls_log_add_prepare_entry(entry, ut, section, key, bl);
}

// 把上层选定的分片对象名解析成可发起 I/O 的引用。
int RGWSI_Cls::TimeLog::init_obj(const DoutPrefixProvider *dpp, const string& oid, rgw_rados_ref& obj)
{
  // 日志对象统一使用当前区域的日志池。
  rgw_raw_obj o(cls->zone_svc->get_zone_params().log_pool, oid);
  // 将池上下文和定位信息写入输出引用，并向上传递打开结果。
  return rgw_get_rados_ref(dpp, cls->rados, o, &obj);
}

// 向指定分片追加单条日志并等待执行结果。
int RGWSI_Cls::TimeLog::add(const DoutPrefixProvider *dpp,
                            const string& oid,
                            const real_time& ut,
                            const string& section,
                            const string& key,
                            bufferlist& bl,
			    optional_yield y)
{
  rgw_rados_ref obj;
  // 先打开日志对象所在的池，分片号已由调用方编码在对象名中。
  int r = init_obj(dpp, oid, obj);
  // 打开失败时没有日志写操作在途。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 将条目内容编码到追加请求，实际写入发生在提交之后。
  cls_log_add(op, ut, section, key, bl);

  // 移交写操作并等待结果，有让出点时可挂起当前协程。
  return obj.operate(dpp, std::move(op), y);
}

// 将同一日志对象的一批条目合并提交，完成方式由调用方选择。
int RGWSI_Cls::TimeLog::add(const DoutPrefixProvider *dpp,
                            const string& oid,
                            std::vector<cls::log::entry>& entries,
                            librados::AioCompletion *completion,
                            bool monotonic_inc,
                            optional_yield y)
{
  rgw_rados_ref obj;

  // 整批条目共用一个日志对象引用。
  int r = init_obj(dpp, oid, obj);
  // 定位失败时没有异步请求可触发完成通知。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 开启单调选项时，OSD 用条目时间和日志头最大时间中的较大值生成索引，已有编号仍沿用原值。
  cls_log_add(op, entries, monotonic_inc);

  // 没有完成对象时由本调用等待整批写入的结果。
  if (!completion) {
    r = obj.operate(dpp, std::move(op), y);
  } else {
    // 有完成对象时只提交请求，调用方通过完成对象接收最终状态。
    r = obj.aio_operate(completion, &op);
  }
  // 异步路径的零值仅表示提交成功，不能据此推进已写完的进度。
  return r;
}

// 在一个日志分片内按时间范围或续读游标读取一页。
int RGWSI_Cls::TimeLog::list(const DoutPrefixProvider *dpp, 
                             const string& oid,
                             const real_time& start_time,
                             const real_time& end_time,
                             int max_entries, std::vector<cls::log::entry>& entries,
                             const string& marker,
                             string *out_marker,
                             bool *truncated,
                             optional_yield y)
{
  rgw_rados_ref obj;

  // 用上层保留的分片对象名继续查询，游标只在对应日志内使用。
  int r = init_obj(dpp, oid, obj);
  // 对象定位失败时没有新页面或下一页游标。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;

  // 非空游标优先于起始时间，单页上限为一千条，传零也按该上限读取。
  // 起始时间非零且结束时间不早于它时才应用时间上界，完成处理器解码后回填条目、游标及截断标志。
  cls_log_list(op, start_time, end_time, marker, max_entries, entries,
	       out_marker, truncated);

  bufferlist obl;

  // 等待读操作完成，使本地缓冲区在处理回包期间保持有效。
  int ret = obj.operate(dpp, std::move(op), &obl, y);
  // 底层读错误原样返回，分片不存在时由元数据日志层决定是否视为空页。
  if (ret < 0)
    return ret;

  // 这里只确认读操作成功，列表解码回调捕获的异常不会反映在返回码中。
  return 0;
}

// 同步读取日志头，供元数据日志层查询分片的最大游标和时间。
int RGWSI_Cls::TimeLog::info(const DoutPrefixProvider *dpp, 
                             const string& oid,
                             cls::log::header *header,
                             optional_yield y)
{
  rgw_rados_ref obj;

  // 按分片对象名取得日志池上下文。
  int r = init_obj(dpp, oid, obj);
  // 打开上下文失败时不向调用方提供新的头信息。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;

  // 登记日志头解码回调，回包解码成功时直接填充调用方的输出。
  cls_log_info(op, header);

  bufferlist obl;

  // 等待读请求结束后再离开当前作用域。
  int ret = obj.operate(dpp, std::move(op), &obl, y);
  // 保留对象不存在等错误，上层可单独处理尚未写入的分片。
  if (ret < 0)
    return ret;

  return 0;
}

// 发起异步日志头查询，元数据日志层用完成对象保存跨回调所需的状态。
int RGWSI_Cls::TimeLog::info_async(const DoutPrefixProvider *dpp,
                                   rgw_rados_ref& obj,
                                   const string& oid,
                                   cls::log::header *header,
                                   librados::AioCompletion *completion)
{
  // 把分片引用写入调用方提供的存储，供异步操作使用。
  int r = init_obj(dpp, oid, obj);
  // 定位失败时尚未提交，调用方需直接处理返回码。
  if (r < 0) {
    return r;
  }

  librados::ObjectReadOperation op;

  // 解码回调持有头部输出指针，调用方须保持其有效直到完成。
  cls_log_info(op, header);

  // 由已登记的回调接收头部数据，不再传入独立的返回缓冲区。
  int ret = obj.aio_operate(completion, &op, nullptr);
  // 提交失败直接返回错误，不能按已排队的请求等待结果。
  if (ret < 0)
    return ret;

  // 提交成功后由完成通知传递执行结果，元数据日志回调在处理结果后释放提交前增持的引用。
  return 0;
}

// 在指定分片内裁剪日志，各端点优先采用非空游标。
int RGWSI_Cls::TimeLog::trim(const DoutPrefixProvider *dpp, 
                             const string& oid,
                             const real_time& start_time,
                             const real_time& end_time,
                             const string& from_marker,
                             const string& to_marker,
                             librados::AioCompletion *completion,
                             optional_yield y)
{
  rgw_rados_ref obj;

  // 先定位待裁剪的日志对象，删除范围不会跨分片。
  int r = init_obj(dpp, oid, obj);
  // 无法取得引用时未发出删除请求。
  if (r < 0) {
    return r;
  }

  librados::ObjectWriteOperation op;
  // 对象类从起始游标之后删至结束游标本身，范围内无可删键时可能返回 ENODATA。
  cls_log_trim(op, start_time, end_time, from_marker, to_marker);

  // 未提供完成对象时等待裁剪结束并返回执行状态。
  if (!completion) {
    r = obj.operate(dpp, std::move(op), y);
  } else {
    // 异步路径只返回提交状态，实际删除结果由调用方的完成对象接收。
    r = obj.aio_operate(completion, &op);
  }
  return r;
}

// 在目标池的指定对象上尝试独占加锁，协调竞争同名锁的客户端。
int RGWSI_Cls::Lock::lock_exclusive(const DoutPrefixProvider *dpp,
                                    const rgw_pool& pool,
                                    const string& oid,
                                    timespan& duration,
                                    string& zone_id,
                                    string& owner_id,
                                    std::optional<string> lock_name)
{

  librados::IoCtx p;
  // 允许在池缺失时创建池，不启用以对象映射为主的池选项。
  int r = rgw_init_ioctx(dpp, cls->rados, pool, p, true, false);
  // 池上下文不可用时尚未向对象类申请锁。
  if (r < 0) {
    return r;
  }

  // 先折算为整毫秒，不足一毫秒的部分在此截去。
  uint64_t msec = std::chrono::duration_cast<std::chrono::milliseconds>(duration).count();
  // 构造函数第二项的单位是纳秒，这里直接传入毫秒余数，例如一千五百毫秒会变成一秒加五百纳秒。
  utime_t ut(msec / 1000, msec % 1000);

  // 未传锁名时使用日志锁名，同一对象上的不同锁名独立竞争。
  rados::cls::lock::Lock l(lock_name.value_or(log_lock_name));
  // 对象类按持续时间计算到期点，零时长不设置到期点。
  l.set_duration(ut);
  // 持有者标识作为 cookie，与请求来源实体共同标识锁持有者。
  l.set_cookie(owner_id);
  // 区域标识作为锁标签，已有持有者且标签不同时会拒绝申请。
  l.set_tag(zone_id);
  // 允许相同持有者续期，也允许锁空闲时首次取得，不会自动定时续期。
  l.set_may_renew(true);

  // 同步尝试取得独占锁，其他持有者仍占用时返回忙，由调用方决定是否重试。
  return l.lock_exclusive(&p, oid);
}

// 显式释放目标对象上的命名锁，局部锁封装析构不会代替此操作。
int RGWSI_Cls::Lock::unlock(const DoutPrefixProvider *dpp,
                            const rgw_pool& pool,
                            const string& oid,
                            string& zone_id,
                            string& owner_id,
                            std::optional<string> lock_name)
{
  librados::IoCtx p;
  // 按加锁时相同的池和命名空间打开上下文。
  int r = rgw_init_ioctx(dpp, cls->rados, pool, p, true, false);
  // 打开失败时解锁尚未执行，不能认为原锁已经释放。
  if (r < 0) {
    return r;
  }

  // 重建同名锁的请求参数，省略名称时仍使用默认日志锁。
  rados::cls::lock::Lock l(lock_name.value_or(log_lock_name));
  // 此处设置了区域标签，但底层解锁请求只传锁名和持有者的 cookie。
  l.set_tag(zone_id);
  // 恢复加锁时使用的持有者标识，供对象类结合请求来源查找锁记录。
  l.set_cookie(owner_id);

  // 同步返回解锁结果，持有记录不存在或身份不匹配时可返回 ENOENT。
  return l.unlock(&p, oid);
}
