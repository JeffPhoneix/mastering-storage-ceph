// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_CLIENT_METAREQUEST_H
#define CEPH_CLIENT_METAREQUEST_H


#include <variant>

#include "include/types.h"
#include "include/xlist.h"
#include "common/filepath.h"
#include "mds/mdstypes.h"
#include "DentryRef.h"
#include "InodeRef.h"
#include "UserPerm.h"

#include "messages/MClientRequest.h"
#include "messages/MClientReply.h"

class Context;
class dir_result_t;

// 一次逻辑请求可对应多次发送，Client 在 client_lock 下协调调用线程与回复分派线程。
struct MetaRequest {
private:
  // 第二参数可缺省、携带另一条路径或保存原样字符串，构造消息时据类型选择编码接口。
  using SecondaryArg = std::variant<std::monostate, filepath, std::string>;

  // 分别保留主操作对象、源对象及另一受影响对象，重命名时依次为目标父目录、源文件和被覆盖对象。
  InodeRef _inode, _old_inode, _other_inode;
  // 主路径的目录项引用使请求等待期间仍可定位名称及其租约。
  DentryRef _dentry;     //associated with path
  // 重命名同时保留源目录项，供单独归还源目录的能力和租约。
  DentryRef _old_dentry; //associated with path2
  // 默认构造为无第二参数，区别于显式传入空字符串。
  SecondaryArg arg2;
  // 零表示没有本地中止原因，非零值供未收到回复的调用方取回。
  int abort_rc = 0;
public:
  // 登记时记录粗粒度单调时钟，挂载期间 tick 据此检查最早请求是否超时。
  ceph::coarse_mono_time created = ceph::coarse_mono_clock::zero();
  // 客户端分配的事务号，多次发送沿用同一个号匹配回复。
  uint64_t tid = 0;
  // 首次登记时的操作时间戳，重建消息仍携带原值。
  utime_t  op_stamp;
  // 保存操作码、身份和操作参数等请求头模板，发送时复制到消息。
  ceph_mds_request_head head;
  // 主路径为空时，构造消息可借 inode 或目录项补出相对路径。
  filepath path;
  // 保存随主名称发送的备用名称，重命名时取目标侧的名称。
  std::string alternate_name;
  // 随请求传送的加密上下文，新建对象时可由父目录继承。
  std::vector<uint8_t>	fscrypt_auth;
  // 独立携带文件加密相关信息，构造消息时与上下文分别复制。
  std::vector<uint8_t>	fscrypt_file;
  // 操作附带的缓冲数据，例如创建时编码的扩展属性。
  bufferlist data;
  // 主对象拟放弃的能力位，实际编码前还要排除脏位和正在使用的位。
  int inode_drop = 0;   //the inode caps this operation will drop
  // 目标 MDS 已授予任一例外位时，跳过这次主动降权。
  int inode_unless = 0; //unless we have these caps already
  // 源对象独立指定释放位和例外位，例如重命名要放开源文件的共享链接能力。
  int old_inode_drop = 0, old_inode_unless = 0;
  // 对主目录项所在父目录应用这对掩码，同一 MDS 的名称租约可随记录归还。
  int dentry_drop = 0, dentry_unless = 0;
  // 源目录可能不同，须按源目录项另行判断父目录授权。
  int old_dentry_drop = 0, old_dentry_unless = 0;
  // 被替换对象可单独放弃链接能力，不与源对象的掩码混用。
  int other_inode_drop = 0, other_inode_unless = 0;
  // 暂存本次发送附带的释放记录，普通发送移交给消息，重连早期重发可清空。
  std::vector<MClientRequest::Release> cap_releases;

  // 回复缺少路径跟踪信息时，用此掩码补查目标属性。
  int regetattr_mask = 0;          // getattr mask if i need to re-stat after a traceless reply
 
  // 当 mds 为负一时发送会取当前时刻，回复更新租约时以它为时间基准。
  utime_t  sent_stamp;
  // 当前接收请求的 rank，回复来自其他 rank 时丢弃，转发重选前重置为负一。
  mds_rank_t mds = -1;             // who i am asking
  // 非负值指定下一轮目的地，发送后清回负一以等待新的转发指示。
  mds_rank_t resend_mds = -1;      // someone wants you to (re)send the request here
  // 强制优先查找权威 MDS，例如目录分片缺少明确映射时沿用权威授权。
  bool     send_to_auth = false;   // must send to auth mds
  // 发送时若主 inode 在目标 rank 上有授权，保存其迁移序号。
  __u32    sent_on_mseq = 0;       // mseq at last submission of this request
  // 已接受的转发序号，下一条转发必须递增且未达到协议上限。
  int      num_fwd = 0;            // # of times i've been forwarded
  // 构造消息时先写入当前尝试次数再递增，接受转发后从零重新计数。
  int      retry_attempt = 0;
  // 初始引用属于请求创建方，登记到在途表时另取引用，原子计数只管理寿命。
  std::atomic<uint64_t> ref = { 1 };
  
  // 分派线程暂存匹配的回复，调用线程在锁内移走首次回复。
  ceph::cref_t<MClientReply> reply = NULL;  // the reply
  // 会话变化或中止时置位，让等待线程醒来重新检查请求，即使没有回复或转发。
  bool kick = false;
  // 首次回复结果非负时置位，最后释放时据此决定是否尝试回收受影响的 inode。
  bool success = false;

  // readdir result
  // 借用目录遍历上下文，插入回复中的目录记录时回填本轮结果。
  dir_result_t *dirp = NULL;

  //possible responses
  // 已收到早期回复，重复的 unsafe 回复会被丢弃，重连时按已执行操作重放。
  bool got_unsafe = false;

  // 将请求挂入当前会话的在途链表，转发换目标前先摘下。
  xlist<MetaRequest*>::item item;
  // 早期回复后同时加入会话的待确认链表，供重连重放。
  xlist<MetaRequest*>::item unsafe_item;
  // 目录操作另挂到目录的待确认链表，使目录同步能等到这笔变更。
  xlist<MetaRequest*>::item unsafe_dir_item;
  // 已知目标时也挂入目标 inode 的待确认链表，两个挂点可同时在用。
  xlist<MetaRequest*>::item unsafe_target_item;

  // 借用本轮调用线程栈上的条件变量，等待时释放 client_lock，醒来持锁复查。
  ceph::condition_variable *caller_cond = NULL;   // who to take up
  // 分派线程交出首个回复后等待调用方清除此指针，避免提前清理请求。
  ceph::condition_variable *dispatch_cond = NULL; // who to kick back
  // 收到安全确认或会话关闭丢弃操作时都会唤醒，后一种情况另在 inode 记录异步错误。
  std::vector<Context*> waitfor_safe;

  // 保存回复跟踪信息确定的目标，重放已执行操作时可带上其 inode 号。
  InodeRef target;
  // 保存本次调用的身份副本，重发时仍可从中提取附加组。
  UserPerm perms;

  // 创建请求时先把各个独立链表节点绑定到自身，实际发送和早期回复时再挂链。
  explicit MetaRequest(int op) :
    item(this), unsafe_item(this), unsafe_dir_item(this),
    unsafe_target_item(this) {
    // 清零整个协议头，避免未设置的标志和操作参数带入消息。
    memset(&head, 0, sizeof(head));
    // 操作码决定参数解释、路由和卸载时是否等待。
    head.op = op;
    // 新 inode 的属主和属组初始未指定，与调用者身份分开设置。
    head.owner_uid = -1;
    head.owner_gid = -1;
  }
  // 最后一个引用由 Client 释放，成员持有的对象引用随析构归还。
  ~MetaRequest() = default;

  /**
   * Prematurely terminate the request, such that callers
   * to make_request will receive `rc` as their result.
   */
  // 只登记提前结束的原因，负责中止的路径还须按等待位置安排唤醒。
  void abort(int rc)
  {
    // 零用于表示请求仍可继续，不能充当中止结果。
    ceph_assert(rc != 0);
    // make_request 无回复退出时将此值返回给调用方。
    abort_rc = rc;
  }

  /**
   * Whether abort() has been called for this request
   */
  // 每轮选择目标前检查是否已经被本地中止。
  inline bool aborted() const
  {
    return abort_rc != 0;
  }

  /**
   * Given that abort() has been called for this request, what `rc` was
   * passed into it?
   */
  // 取回本地中止码，区别于 MDS 回复中携带的执行结果。
  int get_abort_code() const
  {
    return abort_rc;
  }

  // 从借用指针取得主 inode 的持有引用，供路由和路径补全使用。
  void set_inode(Inode *in) {
    _inode = in;
  }
  // 已持有引用时将参数移入请求，延续主对象的寿命。
  void set_inode(InodeRef in) {
    _inode = std::move(in);
  }
  // 借用主对象地址，只有目录项的请求可能尚未设置它。
  Inode *inode() {
    return _inode.get();
  }
  // 与输出槽交换主引用，若输出槽原来非空，其旧值会留在请求中。
  void take_inode(InodeRef *out) {
    out->swap(_inode);
  }
  // 保存源对象引用，用于编码重命名对源文件链接能力的影响。
  void set_old_inode(InodeRef in) {
    _old_inode = std::move(in);
  }
  // 借用可选的源 inode，未绑定时无需编码该项释放记录。
  Inode *old_inode() {
    return _old_inode.get();
  }
  // 交换源对象引用，传入空槽即可从请求中取走它。
  void take_old_inode(InodeRef *out) {
    out->swap(_old_inode);
  }
  // 固定另一个受影响的对象，例如即将被覆盖的目标。
  void set_other_inode(InodeRef in) {
    _other_inode = std::move(in);
  }
  // 返回可选的受影响对象地址，供发送路径检查其授权。
  Inode *other_inode() {
    return _other_inode.get();
  }
  // 最终释放请求前可把引用换到局部变量，删除请求后再尝试裁剪缓存。
  void take_other_inode(InodeRef *out) {
    out->swap(_other_inode);
  }
  // 在主目录项槽为空时绑定引用，供发送和回包共用。
  void set_dentry(DentryRef d);
  // 返回主目录项的借用指针，未关联时为空。
  Dentry *dentry();
  // 单独绑定第二路径的目录项，不替换主路径对应的项。
  void set_old_dentry(DentryRef d);
  // 借用重命名源项的地址，调用者须保证引用仍有效。
  Dentry *old_dentry();

  // 在途表等持有者用此接口延长请求寿命，允许调用方早于安全确认返回。
  MetaRequest* get() {
    // 取得一个独立引用，后续须经 Client::put_request 归还。
    ref++;
    return this;
  }

  /// psuedo-private put method; use Client::put_request()
  // 只报告是否应销毁请求，由 Client 统一执行最后的缓存清理。
  bool _put() {
    // 用本次原子递减所得的值判断是否为最后一个持有者。
    int v = --ref;
    return v == 0;
  }

  // 为创建类操作指定新 inode 的属主和属组。
  void set_inode_owner_uid_gid(unsigned u, unsigned g) {
    /* it makes sense to set owner_{u,g}id only for OPs which create inodes */
    // 只有可能生成 inode 的操作才能携带这组独立的所有者信息。
    ceph_assert(IS_CEPH_MDS_OP_NEWINODE(head.op));
    // 写入所有者字段，保留调用者鉴权字段不变。
    head.owner_uid = u;
    head.owner_gid = g;
  }

  // normal fields
  // 登记时绑定事务号，转发和重放仍沿用它。
  void set_tid(ceph_tid_t t) { tid = t; }
  // 向 MDS 通告客户端仍在跟踪的最早事务边界。
  void set_oldest_client_tid(ceph_tid_t t) { head.oldest_client_tid = t; }
  // 仅递增头模板中的转发计数，发送路径另从 num_fwd 填充消息。
  void inc_num_fwd() { head.ext_num_fwd = head.ext_num_fwd + 1; }
  // 仅设置头模板中的重试次数，不推进本地 retry_attempt。
  void set_retry_attempt(int a) { head.ext_num_retry = a; }

  // 复制主路径，重命名使用目标路径。
  void set_filepath(const filepath& fp) { path = fp; }
  // 将第二参数切换成路径类型，例如重命名的源路径。
  void set_filepath2(const filepath& fp) { arg2 = fp; }
  // 接收备用名称并保留到消息重建时。
  void set_alternate_name(std::string an) { alternate_name = std::move(an); }
  // 把字符串视图复制为自有内容，可保存扩展属性名或符号链接目标。
  void set_string2(std::string_view s) { arg2 = std::string(s); }

  // 构造消息前检查第二参数是否应按路径传递。
  bool holds_filepath2() const { return std::holds_alternative<filepath>(arg2); }
  // 判断是否显式提供字符串，即使长度为零也与缺省不同。
  bool holds_string2() const { return std::holds_alternative<std::string>(arg2); }
  // 仅在字符串分支借用内容，第二参数改写后不能继续使用该引用。
  std::string const& get_string2() const {
    return std::get<std::string>(arg2);
  }
  // 仅在路径分支取出第二条路径，类型不匹配时不会自动转换。
  filepath const& get_filepath2() const {
    return std::get<filepath>(arg2);
  }
  // 登记请求时保存完整身份，并将主凭据写入协议头。
  void set_caller_perms(const UserPerm& _perms) {
    // 深拷贝附加组，避免重发时依赖原调用者的数组。
    perms = _perms;
    // 此时解析默认用户和主组，附加组在构造消息时另行填充。
    head.caller_uid = perms.uid();
    head.caller_gid = perms.gid();
  }
  // 通过保存的凭据读取用户号，默认身份会在读取时解析。
  uid_t get_uid() { return perms.uid(); }
  // 从凭据读取主组号，附加组由 get_gids 单独提供。
  uid_t get_gid() { return perms.gid(); }
  // 保留操作附带的缓冲列表，重建消息时可再次传递。
  void set_data(const bufferlist &d) { data = d; }
  // 请求回复携带目录项信息，便于更新客户端名称缓存。
  void set_dentry_wanted() {
    // 按位追加请求标记，保留已有的其他选项。
    head.flags = head.flags | CEPH_MDS_FLAG_WANT_DENTRY;
  }
  // 从请求头取操作码，供发送与完成路径区分操作。
  int get_op() { return head.op; }
  // 返回在途表和回复匹配使用的事务号。
  ceph_tid_t get_tid() { return tid; }
  // 暴露主路径的可写引用，供调用者直接访问保存在请求内的路径。
  filepath& get_filepath() { return path; }

  // 卸载等待在途写操作时，除写标志外还计入可能创建或截断文件的打开请求。
  bool is_write() {
    return
      // 写标志直接命中，普通 OPEN 只有带 O_CREAT 或 O_TRUNC 才由下一项命中。
      (head.op & CEPH_MDS_OP_WRITE) || 
      (head.op == CEPH_MDS_OP_OPEN && (head.args.open.flags & (O_CREAT|O_TRUNC)));
  }
  // 判断操作本身是否允许转发，所有打开请求都受限。
  bool can_forward() {
    // 即便只读打开不满足上面的写判定，也与写操作一样禁止转发。
    if ((head.op & CEPH_MDS_OP_WRITE) ||
	head.op == CEPH_MDS_OP_OPEN)   // do not forward _any_ open request.
      return false;
    // 其余操作在这项判断中允许转发。
    return true;
  }
  // 选择目标时结合操作类型和已获能力，判断是否优先走权威 MDS。
  bool auth_is_best(int issued) {
    // 显式路由要求优先于后面的操作分类。
    if (send_to_auth)
      return true;

    /* Any write op ? */
    // 带写标志的操作需要优先定位负责变更的 MDS。
    if (head.op & CEPH_MDS_OP_WRITE)
      return true;

    switch (head.op) {
    // 打开和目录枚举即使没有写标志也优先走权威端。
    case CEPH_MDS_OP_OPEN:
    case CEPH_MDS_OP_READDIR:
      return true;
    // 属性查询还需结合请求掩码和当前已获能力判断。
    case CEPH_MDS_OP_GETATTR:
      /*
       * If any 'x' caps is issued we can just choose the auth MDS
       * instead of the random replica MDSes. Because only when the
       * Locker is in LOCK_EXEC state will the loner client could
       * get the 'x' caps. And if we send the getattr requests to
       * any replica MDS it must auth pin and tries to rdlock from
       * the auth MDS, and then the auth MDS need to do the Locker
       * state transition to LOCK_SYNC. And after that the lock state
       * will change back.
       *
       * This cost much when doing the Locker state transition and
       * usually will need to revoke caps from clients.
       *
       * And for the 'Xs' caps for getxattr we will also choose the
       * auth MDS, because the MDS side code is buggy due to setxattr
       * won't notify the replica MDSes when the values changed and
       * the replica MDS will return the old values. Though we will
       * fix it in MDS code, but this still makes sense for old ceph.
       */
      // 请求共享属性且已持有任一独占能力时避免副本协调，递归统计或扩展属性请求也直接优先选权威端。
      if (((head.args.getattr.mask & CEPH_CAP_ANY_SHARED) &&
	   (issued & CEPH_CAP_ANY_EXCL)) ||
          (head.args.getattr.mask & (CEPH_STAT_RSTAT | CEPH_STAT_CAP_XATTR)))
        return true;
    // 其余情况允许选择副本，实际目标仍取决于可用的分片映射和授权。
    default:
      return false;
    }
  }

  void dump(Formatter *f) const;

};

#endif
