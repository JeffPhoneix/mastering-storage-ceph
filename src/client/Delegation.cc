// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "common/Clock.h"
#include "common/Timer.h"

#include "Client.h"
#include "Inode.h"
#include "Fh.h"
#include "Delegation.h"

// 召回后未按时归还时，由定时器线程发起整个客户端的卸载。
class C_Deleg_Timeout : public Context {
  // 这里只借用委托地址，事件本身不会延长委托的寿命。
  Delegation *deleg;
public:
  // 每个事件绑定一个待归还的委托。
  explicit C_Deleg_Timeout(Delegation *d) : deleg(d) {}
  // 定时器出队后释放 timer_lock 再执行回调，到期本身就是触发条件。
  void finish(int r) override {
    // 经原打开句柄定位 inode，再找到需要卸载的客户端。
    Inode *in = deleg->get_fh()->inode.get();
    Client *client = in->client;

    lsubdout(client->cct, client, 0) << __func__ <<
	  ": delegation return timeout for inode 0x" <<
	  std::hex << in->ino << ". Forcibly unmounting client. "<<
	  client << std::dec << dendl;
    // false 走等待写请求收尾的卸载路径，不主动中止全部 MDS 会话。
    client->_unmount(false);
  }
};

/**
 * ceph_deleg_caps_for_type - what caps are necessary for a delegation?
 * @type: delegation request type
 *
 * Determine what caps are necessary in order to grant a delegation of a given
 * type. For read delegations, we need whatever we require in order to do
 * cached reads, plus AsLs to cover metadata changes that should trigger a
 * recall. We also grab Xs since changing xattrs usually alters the mtime and
 * so would trigger a recall.
 *
 * For write delegations, we need whatever read delegations need plus the
 * caps to allow writing to the file (Fbwx).
 */
// 汇总委托存续期间必须保留的文件数据和元数据能力。
int ceph_deleg_caps_for_type(unsigned type)
{
	// 两种委托都需要保留 inode 的基础引用。
	int caps = CEPH_CAP_PIN;

	// 写委托包含读委托的全部要求，先累加写入特有的能力位。
	switch (type) {
	case CEPH_DELEGATION_WR:
		// 独占文件状态并允许写入和缓冲脏数据，随后继续累加读能力。
		caps |= CEPH_CAP_FILE_EXCL |
			CEPH_CAP_FILE_WR | CEPH_CAP_FILE_BUFFER;
		/* Fallthrough */
	case CEPH_DELEGATION_RD:
		// 除缓存读外还覆盖扩展属性、链接和权限变化，使相应撤权能触发召回。
		caps |= CEPH_CAP_FILE_SHARED |
			CEPH_CAP_FILE_RD | CEPH_CAP_FILE_CACHE |
			CEPH_CAP_XATTR_SHARED |
			CEPH_CAP_LINK_SHARED | CEPH_CAP_AUTH_SHARED;
		break;
	default:
		// Should never happen
		// 外层已处理归还并校验类型，进入此处表示内部调用违反约定。
		ceph_abort();
	}
	// 同一掩码也用于配对增加和减少 inode 上的引用计数。
	return caps;
}

/*
 * A delegation is a container for holding caps on behalf of a client that
 * wants to be able to rely on them until recalled.
 */
// 新委托从未召回且未计时，申请路径已核对打开冲突和现有授权。
Delegation::Delegation(Fh *_fh, unsigned _type, ceph_deleg_cb_t _cb, void *_priv)
	: fh(_fh), priv(_priv), type(_type), recall_cb(_cb),
	  recall_time(utime_t()), timeout_event(nullptr)
{
  // 从句柄取得实际持有这些能力的 inode。
  Inode *inode = _fh->inode.get();
  // 按位增加使用计数，首次占用 FILE_CACHE 或 FILE_BUFFER 时还会额外持有 inode。
  inode->client->get_cap_ref(inode, ceph_deleg_caps_for_type(_type));
};

// inode 擦除委托记录时，先撤销超时事件再放开能力引用。
Delegation::~Delegation()
{
  // 先尝试移除仍会通过本对象访问句柄的排队事件。
  disarm_timeout();
  Inode *inode = fh->inode.get();
  // 按当前类型释放引用，若已被撤销的能力失去最后一个使用者，Client 会重新检查授权。
  inode->client->put_cap_ref(inode, ceph_deleg_caps_for_type(type));
}

// 已有句柄再次申请时替换通知参数，只有类型变化才调整引用。
void Delegation::reinit(unsigned _type, ceph_deleg_cb_t _recall_cb, void *_priv)
{
  /* update cap refs -- note that we do a get first to avoid any going to 0 */
  // 相同类型继续持有原来的一组引用。
  if (type != _type) {
    Inode *inode = fh->inode.get();

    // 先取得新集合，让读写委托共有的能力在切换中始终有人使用。
    inode->client->get_cap_ref(inode, ceph_deleg_caps_for_type(_type));
    // 此时 type 仍是旧值，恰好抵消上一次申请取得的引用。
    inode->client->put_cap_ref(inode, ceph_deleg_caps_for_type(type));
    // 后续召回筛选和析构都以新类型为准。
    type = _type;
  }

  // 即使能力集合没变，也要将回调与本次应用参数一起替换。
  recall_cb = _recall_cb;
  priv = _priv;
}

// 首次发出召回通知后，为应用归还委托留出配置的时间。
void Delegation::arm_timeout()
{
  // 使用持有该 inode 的客户端定时器和超时配置。
  Client *client = fh->inode.get()->client;

  // 在同一把定时器锁内检查事件并入队，与取消和定时器摘取事件互斥。
  std::scoped_lock l(client->timer_lock);
  // 已登记时保留原到期时间。
  if (timeout_event)
    return;

  // 保留事件地址供析构时按指针取消。
  timeout_event = new C_Deleg_Timeout(this);
  // 延迟按秒计算，定时器接管回调对象。
  client->timer.add_event_after(client->get_deleg_timeout(), timeout_event);
}

// 归还委托时按原事件地址撤销尚未触发的超时。
void Delegation::disarm_timeout()
{
  // 取消必须使用当初登记事件的客户端。
  Client *client = fh->inode.get()->client;

  // 持锁查改定时器队列，已经出队的回调可在锁外执行。
  std::scoped_lock l(client->timer_lock);
  // 未召回或已清除登记时无需操作定时器。
  if (!timeout_event)
    return;

  // 取消成功会删除事件，找不到事件时不会等待正在执行的回调。
  client->timer.cancel_event(timeout_event);
  // 清空本地记录，避免再次拿旧地址取消。
  timeout_event = nullptr;
}

// 根据冲突范围筛选委托，已记录召回时间的委托不再通知应用。
void Delegation::recall(bool skip_read)
{
  /* If skip_read is true, don't break read delegations */
  // 只失去写委托特有能力时，读委托仍具备所需授权。
  if (skip_read && type == CEPH_DELEGATION_RD)
    return;

  // 已通知的委托继续等待原归还操作和原超时事件。
  if (!is_recalled()) {
    // 在当前调用栈把原句柄和应用参数交回，尚未释放委托引用。
    recall_cb(fh, priv);
    // 回调返回后标记召回，后续申请会因尚未归还而受阻。
    recall_time = ceph_clock_now();
    // 从通知返回后开始计时，正常归还会通过析构取消事件。
    arm_timeout();
  }
}
