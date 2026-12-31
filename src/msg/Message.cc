// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

#include "Message.h"

#ifdef ENCODE_DUMP
# include <typeinfo>
# include <cxxabi.h>
#endif

#include <iostream>

#include "include/types.h"
#include "include/msgr_encoder.h"

#include "global/global_context.h"

#include "messages/MPGStats.h"

#include "messages/MGenericMessage.h"

#include "messages/MPGStatsAck.h"

#include "messages/MStatfs.h"
#include "messages/MStatfsReply.h"

#include "messages/MGetPoolStats.h"
#include "messages/MGetPoolStatsReply.h"


#include "messages/MPoolOp.h"
#include "messages/MPoolOpReply.h"

#include "messages/PaxosServiceMessage.h"
#include "messages/MMonCommand.h"
#include "messages/MMonCommandAck.h"
#include "messages/MMonPaxos.h"
#include "messages/MConfig.h"
#include "messages/MGetConfig.h"
#include "messages/MKVData.h"

#include "messages/MMonProbe.h"
#include "messages/MMonJoin.h"
#include "messages/MMonElection.h"
#include "messages/MMonSync.h"
#include "messages/MMonPing.h"
#include "messages/MMonScrub.h"

#include "messages/MLog.h"
#include "messages/MLogAck.h"

#include "messages/MPing.h"

#include "messages/MCommand.h"
#include "messages/MCommandReply.h"
#include "messages/MBackfillReserve.h"
#include "messages/MRecoveryReserve.h"
#include "messages/MPoolMigrationReserve.h"

#include "messages/MRoute.h"
#include "messages/MForward.h"

#include "messages/MOSDBoot.h"
#include "messages/MOSDAlive.h"
#include "messages/MOSDBeacon.h"
#include "messages/MOSDPGTemp.h"
#include "messages/MOSDFailure.h"
#include "messages/MOSDMarkMeDown.h"
#include "messages/MOSDMarkMeDead.h"
#include "messages/MOSDFull.h"
#include "messages/MOSDPing.h"
#include "messages/MOSDOp.h"
#include "messages/MOSDOpReply.h"
#include "messages/MOSDRepOp.h"
#include "messages/MOSDRepOpReply.h"
#include "messages/MOSDMap.h"
#include "messages/MMonGetOSDMap.h"
#include "messages/MMonGetPurgedSnaps.h"
#include "messages/MMonGetPurgedSnapsReply.h"

#include "messages/MOSDPGCreated.h"
#include "messages/MOSDPGNotify.h"
#include "messages/MOSDPGNotify2.h"
#include "messages/MOSDPGQuery.h"
#include "messages/MOSDPGQuery2.h"
#include "messages/MOSDPGLog.h"
#include "messages/MOSDPGRemove.h"
#include "messages/MOSDPGInfo.h"
#include "messages/MOSDPGInfo2.h"
#include "messages/MOSDPGCreate2.h"
#include "messages/MOSDPGTrim.h"
#include "messages/MOSDPGLease.h"
#include "messages/MOSDPGLeaseAck.h"
#include "messages/MOSDScrub2.h"
#include "messages/MOSDScrubReserve.h"
#include "messages/MOSDRepScrub.h"
#include "messages/MOSDRepScrubMap.h"
#include "messages/MOSDForceRecovery.h"
#include "messages/MOSDPGScan.h"
#include "messages/MOSDPGBackfill.h"
#include "messages/MOSDBackoff.h"
#include "messages/MOSDPGBackfillRemove.h"
#include "messages/MOSDPGRecoveryDelete.h"
#include "messages/MOSDPGRecoveryDeleteReply.h"
#include "messages/MOSDPGReadyToMerge.h"
#include "messages/MOSDPGStopMerge.h"
#include "messages/MOSDPGMigratedPool.h"

#include "messages/MRemoveSnaps.h"

#include "messages/MMonMap.h"
#include "messages/MMonGetMap.h"
#include "messages/MMonGetVersion.h"
#include "messages/MMonGetVersionReply.h"
#include "messages/MMonHealth.h"
#include "messages/MMonHealthChecks.h"
#include "messages/MAuth.h"
#include "messages/MAuthReply.h"
#include "messages/MMonSubscribe.h"
#include "messages/MMonSubscribeAck.h"
#include "messages/MMonGlobalID.h"
#include "messages/MMonUsedPendingKeys.h"
#include "messages/MClientSession.h"
#include "messages/MClientReconnect.h"
#include "messages/MClientRequest.h"
#include "messages/MClientRequestForward.h"
#include "messages/MClientReply.h"
#include "messages/MClientReclaim.h"
#include "messages/MClientReclaimReply.h"
#include "messages/MClientCaps.h"
#include "messages/MClientCapRelease.h"
#include "messages/MClientLease.h"
#include "messages/MClientSnap.h"
#include "messages/MClientQuota.h"
#include "messages/MClientMetrics.h"
#include "messages/MQuarantineDisable.h"

#include "messages/MMDSPeerRequest.h"
#include "messages/MMDSQuiesceDbListing.h"
#include "messages/MMDSQuiesceDbAck.h"

#include "messages/MMDSMap.h"
#include "messages/MFSMap.h"
#include "messages/MFSMapUser.h"
#include "messages/MMDSBeacon.h"
#include "messages/MMDSLoadTargets.h"
#include "messages/MMDSResolve.h"
#include "messages/MMDSResolveAck.h"
#include "messages/MMDSCacheRejoin.h"
#include "messages/MMDSFindIno.h"
#include "messages/MMDSFindInoReply.h"
#include "messages/MMDSOpenIno.h"
#include "messages/MMDSOpenInoReply.h"
#include "messages/MMDSSnapUpdate.h"
#include "messages/MMDSScrub.h"
#include "messages/MMDSScrubStats.h"

#include "messages/MDirUpdate.h"
#include "messages/MDiscover.h"
#include "messages/MDiscoverReply.h"

#include "messages/MMDSFragmentNotify.h"
#include "messages/MMDSFragmentNotifyAck.h"

#include "messages/MExportDirDiscover.h"
#include "messages/MExportDirDiscoverAck.h"
#include "messages/MExportDirCancel.h"
#include "messages/MExportDirPrep.h"
#include "messages/MExportDirPrepAck.h"
#include "messages/MExportDir.h"
#include "messages/MExportDirAck.h"
#include "messages/MExportDirNotify.h"
#include "messages/MExportDirNotifyAck.h"
#include "messages/MExportDirFinish.h"

#include "messages/MExportCaps.h"
#include "messages/MExportCapsAck.h"
#include "messages/MGatherCaps.h"


#include "messages/MDentryUnlink.h"
#include "messages/MDentryLink.h"

#include "messages/MHeartbeat.h"

#include "messages/MMDSTableRequest.h"
#include "messages/MMDSMetrics.h"
#include "messages/MMDSPing.h"

//#include "messages/MInodeUpdate.h"
#include "messages/MCacheExpire.h"
#include "messages/MInodeFileCaps.h"

#include "messages/MMgrBeacon.h"
#include "messages/MMgrMap.h"
#include "messages/MMgrDigest.h"
#include "messages/MMgrReport.h"
#include "messages/MMgrOpen.h"
#include "messages/MMgrUpdate.h"
#include "messages/MMgrClose.h"
#include "messages/MMgrConfigure.h"
#include "messages/MMonMgrReport.h"
#include "messages/MMgrCommand.h"
#include "messages/MMgrCommandReply.h"
#include "messages/MServiceMap.h"

#include "messages/MLock.h"

#include "messages/MWatchNotify.h"
#include "messages/MTimeCheck.h"
#include "messages/MTimeCheck2.h"

#include "common/ceph_context.h"
#include "common/config.h"
#include "common/debug.h"

#include "messages/MOSDPGPush.h"
#include "messages/MOSDPGPushReply.h"
#include "messages/MOSDPGPull.h"

#include "messages/MOSDECSubOpWrite.h"
#include "messages/MOSDECSubOpWriteReply.h"
#include "messages/MOSDECSubOpRead.h"
#include "messages/MOSDECSubOpReadReply.h"

#include "messages/MOSDPGUpdateLogMissing.h"
#include "messages/MOSDPGUpdateLogMissingReply.h"

#include "messages/MOSDPGPCT.h"

#include "messages/MNVMeofGwBeacon.h"
#include "messages/MNVMeofGwMap.h"

#ifdef WITH_BLKIN
#include "Messenger.h"
#endif

#define DEBUGLVL  10    // debug level of output

#define dout_subsys ceph_subsys_ms

// 按协商特性准备消息各段，协议可选择是否需要这里的校验值。
void Message::encode(uint64_t features, int crcflags, bool skip_header_crc)
{
  // encode and copy out of *m
  // 前段已有内容时复用编码，特性改变需要调用方先清掉旧载荷。
  if (empty_payload()) {
    // 重新生成前段时不能混用上次编码遗留的中段。
    ceph_assert(middle.length() == 0);
    // 由具体类型按对端能力写出字段，独立数据段可事先挂好。
    encode_payload(features);

    // 已绑定字节限流器时，新增的前段和中段也要计入占用。
    if (byte_throttler) {
      byte_throttler->take(payload.length() + middle.length());
    }

    // if the encoder didn't specify past compatibility, we assume it
    // is incompatible.
    // 编码器未声明兼容下限时，保守地要求读者支持当前版本。
    if (header.compat_version == 0)
      header.compat_version = header.version;
  }
  // 头部校验开关同时覆盖前段和中段，跳过头本身不影响这一步。
  if (crcflags & MSG_CRC_HEADER)
    calc_front_crc();

  // update envelope
  // 即使复用编码也用当前缓冲长度更新三个字节数字段。
  header.front_len = get_payload().length();
  header.middle_len = get_middle().length();
  header.data_len = get_data().length();
  // 先写完各段长度再算头部校验，避免修改已校验的头。
  if (!skip_header_crc && (crcflags & MSG_CRC_HEADER))
    calc_header_crc();

  // 重新设置完整标志，清掉上次编码可能留下的免校验位。
  footer.flags = CEPH_MSG_FOOTER_COMPLETE;

  // 大块数据单独决定是否计算校验，二版协议准备消息时传入零。
  if (crcflags & MSG_CRC_DATA) {
    calc_data_crc();

#ifdef ENCODE_DUMP
    bufferlist bl;
    encode(get_header(), bl);

    // dump the old footer format
    ceph_msg_footer_old old_footer;
    old_footer.front_crc = footer.front_crc;
    old_footer.middle_crc = footer.middle_crc;
    old_footer.data_crc = footer.data_crc;
    old_footer.flags = footer.flags;
    encode(old_footer, bl);

    encode(get_payload(), bl);
    encode(get_middle(), bl);
    encode(get_data(), bl);

    // this is almost an exponential backoff, except because we count
    // bits we tend to sample things we encode later, which should be
    // more representative.
    static int i = 0;
    i++;
    int bits = 0;
    for (unsigned t = i; t; bits++)
      t &= t - 1;
    if (bits <= 2) {
      char fn[200];
      int status;
      snprintf(fn, sizeof(fn), ENCODE_STRINGIFY(ENCODE_DUMP) "/%s__%d.%x",
	       abi::__cxa_demangle(typeid(*this).name(), 0, 0, &status),
	       getpid(), i++);
      int fd = ::open(fn, O_WRONLY|O_TRUNC|O_CREAT|O_CLOEXEC|O_BINARY, 0644);
      if (fd >= 0) {
	bl.write_fd(fd);
	::close(fd);
      }
    }
#endif
  } else {
    // 告知读者本次未提供数据段校验，不能使用遗留的校验值。
    footer.flags = (unsigned)footer.flags | CEPH_MSG_FOOTER_NOCRC;
  }
}

void Message::dump(ceph::Formatter *f) const
{
  std::stringstream ss;
  print(ss);
  f->dump_string("summary", ss.str());
}

// 从协议拆出的三段缓冲恢复具体消息，校验或解码失败时可返回空指针。
Message *decode_message(CephContext *cct,
                        int crcflags,
                        ceph_msg_header& header,
                        ceph_msg_footer& footer,
                        ceph::bufferlist& front,
                        ceph::bufferlist& middle,
                        ceph::bufferlist& data,
                        Message::ConnectionRef conn)
{
#ifdef WITH_CRIMSON
  // In crimson, conn is independently maintained outside Message.
  ceph_assert(conn == nullptr);
#endif
  // verify crc
  // 这里只核对前段和中段，二版协议传零会跳过这组检查。
  if (crcflags & MSG_CRC_HEADER) {
    // 两段分别计算，不能把拼接后的单个校验值与消息尾比较。
    __u32 front_crc = front.crc32c(0);
    __u32 middle_crc = middle.crc32c(0);

    // 前段不匹配就拒绝构造业务对象，是否有上下文只影响错误记录。
    if (front_crc != footer.front_crc) {
      if (cct) {
	ldout(cct, 0) << "bad crc in front " << front_crc << " != exp " << footer.front_crc
#ifndef WITH_CRIMSON
	              << " from " << conn->get_peer_addr()
#endif
	              << dendl;
	ldout(cct, 20) << " ";
	front.hexdump(*_dout);
	*_dout << dendl;
      }
      // 校验失败时尚未移走输入缓冲。
      return 0;
    }
    // 即使前段正确，中段不匹配也不能交给业务解码器。
    if (middle_crc != footer.middle_crc) {
      if (cct) {
	ldout(cct, 0) << "bad crc in middle " << middle_crc << " != exp " << footer.middle_crc
#ifndef WITH_CRIMSON
	              << " from " << conn->get_peer_addr()
#endif
	              << dendl;
	ldout(cct, 20) << " ";
	middle.hexdump(*_dout);
	*_dout << dendl;
      }
      // 以空指针通知接收协议本条消息不可用。
      return 0;
    }
  }
  // 只有调用方要求数据校验时才检查发送端标志。
  if (crcflags & MSG_CRC_DATA) {
    // 发送端标明未算数据校验时跳过比较。
    if ((footer.flags & CEPH_MSG_FOOTER_NOCRC) == 0) {
      __u32 data_crc = data.crc32c(0);
      // 数据段不一致会使整条消息失效。
      if (data_crc != footer.data_crc) {
	if (cct) {
	  ldout(cct, 0) << "bad crc in data " << data_crc << " != exp " << footer.data_crc
#ifndef WITH_CRIMSON
	                << " from " << conn->get_peer_addr()
#endif
	                << dendl;
	  ldout(cct, 20) << " ";
	  data.hexdump(*_dout);
	  *_dout << dendl;
	}
	// 此处不会交付仅有前段可用的残缺对象。
	return 0;
      }
    }
  }

  // make message
  // 用局部强引用持有新消息，后续版本检查和解码失败均能自动释放。
  ceph::ref_t<Message> m;
  // 先读线上类型号，不能根据连接角色推断具体载荷。
  int type = header.type;
  // 每个分支只选择本地消息类，统一在分支之后校验版本并解码。
  switch (type) {

    // -- with payload --

    using ceph::make_message;

  // 归置组统计上报与对应回执各自构造，回执仍需业务分发。
  case MSG_PGSTATS:
    m = make_message<MPGStats>();
    break;
  case MSG_PGSTATSACK:
    m = make_message<MPGStatsAck>();
    break;

  // 文件系统容量和存储池统计使用不同查询及回复结构。
  case CEPH_MSG_STATFS:
    m = make_message<MStatfs>();
    break;
  case CEPH_MSG_STATFS_REPLY:
    m = make_message<MStatfsReply>();
    break;
  case MSG_GETPOOLSTATS:
    m = make_message<MGetPoolStats>();
    break;
  case MSG_GETPOOLSTATSREPLY:
    m = make_message<MGetPoolStatsReply>();
    break;
  // 存储池操作回复独立于容量查询结果。
  case CEPH_MSG_POOLOP:
    m = make_message<MPoolOp>();
    break;
  case CEPH_MSG_POOLOP_REPLY:
    m = make_message<MPoolOpReply>();
    break;
  // 监视器命令的执行回执由专门的消息类解释。
  case MSG_MON_COMMAND:
    m = make_message<MMonCommand>();
    break;
  case MSG_MON_COMMAND_ACK:
    m = make_message<MMonCommandAck>();
    break;
  // 共识协议消息保留自己的版本约束。
  case MSG_MON_PAXOS:
    m = make_message<MMonPaxos>();
    break;
  // 区分配置内容、配置请求及键值数据。
  case MSG_CONFIG:
    m = make_message<MConfig>();
    break;
  case MSG_GET_CONFIG:
    m = make_message<MGetConfig>();
    break;
  case MSG_KV_DATA:
    m = make_message<MKVData>();
    break;

  // 监视器发现、加入和选举都在此还原为各自的控制消息。
  case MSG_MON_PROBE:
    m = make_message<MMonProbe>();
    break;
  case MSG_MON_JOIN:
    m = make_message<MMonJoin>();
    break;
  case MSG_MON_ELECTION:
    m = make_message<MMonElection>();
    break;
  // 同步、探测和一致性检查分别选择载荷结构。
  case MSG_MON_SYNC:
    m = make_message<MMonSync>();
    break;
  case MSG_MON_PING:
    m = make_message<MMonPing>();
    break;
  case MSG_MON_SCRUB:
    m = make_message<MMonScrub>();
    break;

  // 日志批次与日志确认都走普通消息解码入口。
  case MSG_LOG:
    m = make_message<MLog>();
    break;
  case MSG_LOGACK:
    m = make_message<MLogAck>();
    break;

  // 显式探测消息有类型号，与协议层保活帧分开。
  case CEPH_MSG_PING:
    m = make_message<MPing>();
    break;
  // 通用命令和回复独立于监视器命令类型。
  case MSG_COMMAND:
    m = make_message<MCommand>();
    break;
  case MSG_COMMAND_REPLY:
    m = make_message<MCommandReply>();
    break;
  // 回填、恢复和池迁移的资源预约由不同类解释。
  case MSG_OSD_BACKFILL_RESERVE:
    m = make_message<MBackfillReserve>();
    break;
  case MSG_OSD_RECOVERY_RESERVE:
    m = make_message<MRecoveryReserve>();
    break;
  case MSG_OSD_POOLMIGRATION_RESERVE:
    m = make_message<MPoolMigrationReserve>();
    break;
  // 强制恢复指令与资源预约分开处理。
  case MSG_OSD_FORCE_RECOVERY:
    m = make_message<MOSDForceRecovery>();
    break;

  // 路由和转发先还原外层对象，其解码器再取出内嵌消息。
  case MSG_ROUTE:
    m = make_message<MRoute>();
    break;
  case MSG_FORWARD:
    m = make_message<MForward>();
    break;
    
  // 监视器映射内容、映射请求及存储映射请求使用各自类型。
  case CEPH_MSG_MON_MAP:
    m = make_message<MMonMap>();
    break;
  case CEPH_MSG_MON_GET_MAP:
    m = make_message<MMonGetMap>();
    break;
  case CEPH_MSG_MON_GET_OSDMAP:
    m = make_message<MMonGetOSDMap>();
    break;
  // 已清理快照的查询与返回数据不能共用同一解码器。
  case MSG_MON_GET_PURGED_SNAPS:
    m = make_message<MMonGetPurgedSnaps>();
    break;
  case MSG_MON_GET_PURGED_SNAPS_REPLY:
    m = make_message<MMonGetPurgedSnapsReply>();
    break;
  // 版本查询的应答有独立载荷，这里的版本业务与信封兼容检查无关。
  case CEPH_MSG_MON_GET_VERSION:
    m = make_message<MMonGetVersion>();
    break;
  case CEPH_MSG_MON_GET_VERSION_REPLY:
    m = make_message<MMonGetVersionReply>();
    break;

  // 存储节点的启动、存活声明和周期信标分别解码。
  case MSG_OSD_BOOT:
    m = make_message<MOSDBoot>();
    break;
  case MSG_OSD_ALIVE:
    m = make_message<MOSDAlive>();
    break;
  case MSG_OSD_BEACON:
    m = make_message<MOSDBeacon>();
    break;
  // 临时放置更新与节点故障报告分别交给对应消息类。
  case MSG_OSD_PGTEMP:
    m = make_message<MOSDPGTemp>();
    break;
  case MSG_OSD_FAILURE:
    m = make_message<MOSDFailure>();
    break;
  // 节点主动请求下线和声明死亡使用不同类型。
  case MSG_OSD_MARK_ME_DOWN:
    m = make_message<MOSDMarkMeDown>();
    break;
  case MSG_OSD_MARK_ME_DEAD:
    m = make_message<MOSDMarkMeDead>();
    break;
  // 容量状态报告与节点间探测走各自的控制消息。
  case MSG_OSD_FULL:
    m = make_message<MOSDFull>();
    break;
  case MSG_OSD_PING:
    m = make_message<MOSDPing>();
    break;
  // 对象操作请求在此构造成业务消息，实际调度留给存储节点。
  case CEPH_MSG_OSD_OP:
    m = make_message<MOSDOp>();
    break;
  // 操作回复保留业务结果，客户端随后按事务号查找在途操作。
  case CEPH_MSG_OSD_OPREPLY:
    m = make_message<MOSDOpReply>();
    break;
  // 副本间的复制请求和应答与客户端操作分开解码。
  case MSG_OSD_REPOP:
    m = make_message<MOSDRepOp>();
    break;
  case MSG_OSD_REPOPREPLY:
    m = make_message<MOSDRepOpReply>();
    break;
  // 归置组创建通知有别于下方的创建指令。
  case MSG_OSD_PG_CREATED:
    m = make_message<MOSDPGCreated>();
    break;
  // 更新日志和缺失记录的请求及回执成对还原。
  case MSG_OSD_PG_UPDATE_LOG_MISSING:
    m = make_message<MOSDPGUpdateLogMissing>();
    break;
  case MSG_OSD_PG_UPDATE_LOG_MISSING_REPLY:
    m = make_message<MOSDPGUpdateLogMissingReply>();
    break;
  // 单独向副本传播归置组已提交到的版本，无需附带复制操作。
  case MSG_OSD_PG_PCT:
    m = make_message<MOSDPGPCT>();
    break;
  // 请求退避控制独立于单次操作的最终回复。
  case CEPH_MSG_OSD_BACKOFF:
    m = make_message<MOSDBackoff>();
    break;

  // 存储映射消息携带映射内容，区别于向监视器请求映射。
  case CEPH_MSG_OSD_MAP:
    m = make_message<MOSDMap>();
    break;

  // 观察通知按事件消息解码，不走对象操作回复分支。
  case CEPH_MSG_WATCH_NOTIFY:
    m = make_message<MWatchNotify>();
    break;

  // 同时支持两种归置组通知布局，先按类型区分再检查版本。
  case MSG_OSD_PG_NOTIFY:
    m = make_message<MOSDPGNotify>();
    break;
  case MSG_OSD_PG_NOTIFY2:
    m = make_message<MOSDPGNotify2>();
    break;
  // 查询也保留两种类型，不能只按头部版本替换解码类。
  case MSG_OSD_PG_QUERY:
    m = make_message<MOSDPGQuery>();
    break;
  case MSG_OSD_PG_QUERY2:
    m = make_message<MOSDPGQuery2>();
    break;
  // 同步归置组日志和删除归置组使用不同指令。
  case MSG_OSD_PG_LOG:
    m = make_message<MOSDPGLog>();
    break;
  case MSG_OSD_PG_REMOVE:
    m = make_message<MOSDPGRemove>();
    break;
  // 新旧归置组信息消息各自声明支持的编码版本。
  case MSG_OSD_PG_INFO:
    m = make_message<MOSDPGInfo>();
    break;
  case MSG_OSD_PG_INFO2:
    m = make_message<MOSDPGInfo2>();
    break;
  // 新版创建请求与日志裁剪请求作用不同。
  case MSG_OSD_PG_CREATE2:
    m = make_message<MOSDPGCreate2>();
    break;
  case MSG_OSD_PG_TRIM:
    m = make_message<MOSDPGTrim>();
    break;
  // 租约及其应答交由归置组业务处理，协议确认不会构造租约应答。
  case MSG_OSD_PG_LEASE:
    m = make_message<MOSDPGLease>();
    break;
  case MSG_OSD_PG_LEASE_ACK:
    m = make_message<MOSDPGLeaseAck>();
    break;

  // 区分发起校验与预约校验资源。
  case MSG_OSD_SCRUB2:
    m = make_message<MOSDScrub2>();
    break;
  case MSG_OSD_SCRUB_RESERVE:
    m = make_message<MOSDScrubReserve>();
    break;
  // 删除快照请求单独解码，不参与副本校验交互。
  case MSG_REMOVE_SNAPS:
    m = make_message<MRemoveSnaps>();
    break;
  // 副本校验请求和返回的校验映射采用不同结构。
  case MSG_OSD_REP_SCRUB:
    m = make_message<MOSDRepScrub>();
    break;
  case MSG_OSD_REP_SCRUBMAP:
    m = make_message<MOSDRepScrubMap>();
    break;
  // 回填扫描、进度控制和对象移除各有独立载荷。
  case MSG_OSD_PG_SCAN:
    m = make_message<MOSDPGScan>();
    break;
  case MSG_OSD_PG_BACKFILL:
    m = make_message<MOSDPGBackfill>();
    break;
  case MSG_OSD_PG_BACKFILL_REMOVE:
    m = make_message<MOSDPGBackfillRemove>();
    break;
  // 恢复时区分推送数据、请求拉取及推送回执。
  case MSG_OSD_PG_PUSH:
    m = make_message<MOSDPGPush>();
    break;
  case MSG_OSD_PG_PULL:
    m = make_message<MOSDPGPull>();
    break;
  case MSG_OSD_PG_PUSH_REPLY:
    m = make_message<MOSDPGPushReply>();
    break;
  // 恢复删除请求有专门回复，不能按推送回执解析。
  case MSG_OSD_PG_RECOVERY_DELETE:
    m = make_message<MOSDPGRecoveryDelete>();
    break;
  case MSG_OSD_PG_RECOVERY_DELETE_REPLY:
    m = make_message<MOSDPGRecoveryDeleteReply>();
    break;
  // 合并就绪、停止合并和池迁移通知分别构造，实际处理留给分发器。
  case MSG_OSD_PG_READY_TO_MERGE:
    m = make_message<MOSDPGReadyToMerge>();
    break;
  case MSG_OSD_PG_STOP_MERGE:
    m = make_message<MOSDPGStopMerge>();
    break;
  case MSG_OSD_PG_MIGRATED_POOL:
    m = make_message<MOSDPGMigratedPool>();
    break;
  // 纠删码分片写及其应答独立于分片读路径。
  case MSG_OSD_EC_WRITE:
    m = make_message<MOSDECSubOpWrite>();
    break;
  case MSG_OSD_EC_WRITE_REPLY:
    m = make_message<MOSDECSubOpWriteReply>();
    break;
  // 分片读结果按读回复布局恢复。
  case MSG_OSD_EC_READ:
    m = make_message<MOSDECSubOpRead>();
    break;
  case MSG_OSD_EC_READ_REPLY:
    m = make_message<MOSDECSubOpReadReply>();
    break;
   // auth
  // 认证请求和回复在此仅恢复字段，认证是否通过由上层判定。
  case CEPH_MSG_AUTH:
    m = make_message<MAuth>();
    break;
  case CEPH_MSG_AUTH_REPLY:
    m = make_message<MAuthReply>();
    break;

  // 全局编号与待用密钥使用情况是两种监视器内部消息。
  case MSG_MON_GLOBAL_ID:
    m = make_message<MMonGlobalID>();
    break; 
  case MSG_MON_USED_PENDING_KEYS:
    m = make_message<MMonUsedPendingKeys>();
    break; 

    // clients
  // 订阅请求和订阅确认走消息分发，区别于连接建立事件。
  case CEPH_MSG_MON_SUBSCRIBE:
    m = make_message<MMonSubscribe>();
    break;
  case CEPH_MSG_MON_SUBSCRIBE_ACK:
    m = make_message<MMonSubscribeAck>();
    break;
  // 客户端会话管理和重连状态恢复使用独立结构。
  case CEPH_MSG_CLIENT_SESSION:
    m = make_message<MClientSession>();
    break;
  case CEPH_MSG_CLIENT_RECONNECT:
    m = make_message<MClientReconnect>();
    break;
  // 元数据请求、请求转发通知和最终回复按不同类型解码。
  case CEPH_MSG_CLIENT_REQUEST:
    m = make_message<MClientRequest>();
    break;
  case CEPH_MSG_CLIENT_REQUEST_FORWARD:
    m = make_message<MClientRequestForward>();
    break;
  case CEPH_MSG_CLIENT_REPLY:
    m = make_message<MClientReply>();
    break;
  // 客户端状态回收请求与结果各有专用类。
  case CEPH_MSG_CLIENT_RECLAIM:
    m = make_message<MClientReclaim>();
    break;
  case CEPH_MSG_CLIENT_RECLAIM_REPLY:
    m = make_message<MClientReclaimReply>();
    break;
  // 能力更新、显式归还和租约管理需要不同的业务字段。
  case CEPH_MSG_CLIENT_CAPS:
    m = make_message<MClientCaps>();
    break;
  case CEPH_MSG_CLIENT_CAPRELEASE:
    m = make_message<MClientCapRelease>();
    break;
  case CEPH_MSG_CLIENT_LEASE:
    m = make_message<MClientLease>();
    break;
  // 快照、配额和客户端指标按各自的载荷版本解释。
  case CEPH_MSG_CLIENT_SNAP:
    m = make_message<MClientSnap>();
    break;
  case CEPH_MSG_CLIENT_QUOTA:
    m = make_message<MClientQuota>();
    break;
  case CEPH_MSG_CLIENT_METRICS:
    m = make_message<MClientMetrics>();
    break;

  // 解除隔离有独立控制类型，不能当作通用客户端请求。
  case CEPH_MSG_CLIENT_QUARANTINE_DISABLE:
    m = make_message<MQuarantineDisable>();
    break;

    // mds
  // 元数据服务器之间的协同请求与客户端发起的请求分开。
  case MSG_MDS_PEER_REQUEST:
    m = make_message<MMDSPeerRequest>();
    break;

  // 元数据映射、完整文件系统映射和面向用户的映射分别构造。
  case CEPH_MSG_MDS_MAP:
    m = make_message<MMDSMap>();
    break;
  case CEPH_MSG_FS_MAP:
    m = make_message<MFSMap>();
    break;
  case CEPH_MSG_FS_MAP_USER:
    m = make_message<MFSMapUser>();
    break;
  // 服务器信标与负载转移目标使用不同内容。
  case MSG_MDS_BEACON:
    m = make_message<MMDSBeacon>();
    break;
  case MSG_MDS_OFFLOAD_TARGETS:
    m = make_message<MMDSLoadTargets>();
    break;
  // 恢复期间的状态协调、确认和缓存重加入分开解码。
  case MSG_MDS_RESOLVE:
    m = make_message<MMDSResolve>();
    break;
  case MSG_MDS_RESOLVEACK:
    m = make_message<MMDSResolveAck>();
    break;
  case MSG_MDS_CACHEREJOIN:
    m = make_message<MMDSCacheRejoin>();
	break;
  
  // 目录属性更新与下方发现目录缓存的请求使用不同布局。
  case MSG_MDS_DIRUPDATE:
    m = make_message<MDirUpdate>();
    break;

  // 发现请求与应答用于交换缓存查找所需的信息。
  case MSG_MDS_DISCOVER:
    m = make_message<MDiscover>();
    break;
  case MSG_MDS_DISCOVERREPLY:
    m = make_message<MDiscoverReply>();
    break;

  // 查找索引节点与打开节点有不同的请求及回复。
  case MSG_MDS_FINDINO:
    m = make_message<MMDSFindIno>();
    break;
  case MSG_MDS_FINDINOREPLY:
    m = make_message<MMDSFindInoReply>();
    break;

  // 打开索引节点的结果按专用回复布局读取。
  case MSG_MDS_OPENINO:
    m = make_message<MMDSOpenIno>();
    break;
  case MSG_MDS_OPENINOREPLY:
    m = make_message<MMDSOpenInoReply>();
    break;

  // 快照更新独立于目录分片变化。
  case MSG_MDS_SNAPUPDATE:
    m = make_message<MMDSSnapUpdate>();
    break;

  // 目录分片变化通知和确认各自携带协作状态。
  case MSG_MDS_FRAGMENTNOTIFY:
    m = make_message<MMDSFragmentNotify>();
    break;

  case MSG_MDS_FRAGMENTNOTIFYACK:
    m = make_message<MMDSFragmentNotifyAck>();
    break;

  // 校验指令与校验统计分开构造。
  case MSG_MDS_SCRUB:
    m = make_message<MMDSScrub>();
    break;

  case MSG_MDS_SCRUB_STATS:
    m = make_message<MMDSScrubStats>();
    break;

  // 目录导出先区分发现、确认和取消等控制动作。
  case MSG_MDS_EXPORTDIRDISCOVER:
    m = make_message<MExportDirDiscover>();
    break;
  case MSG_MDS_EXPORTDIRDISCOVERACK:
    m = make_message<MExportDirDiscoverAck>();
    break;
  case MSG_MDS_EXPORTDIRCANCEL:
    m = make_message<MExportDirCancel>();
    break;

  // 目录交接内容、接收确认和结束通知不能相互替代。
  case MSG_MDS_EXPORTDIR:
    m = make_message<MExportDir>();
    break;
  case MSG_MDS_EXPORTDIRACK:
    m = make_message<MExportDirAck>();
    break;
  case MSG_MDS_EXPORTDIRFINISH:
    m = make_message<MExportDirFinish>();
    break;

  // 向其他节点通知导出及其回执另成一对。
  case MSG_MDS_EXPORTDIRNOTIFY:
    m = make_message<MExportDirNotify>();
    break;

  case MSG_MDS_EXPORTDIRNOTIFYACK:
    m = make_message<MExportDirNotifyAck>();
    break;

  // 准备阶段的应答与目录数据交接确认使用不同类型。
  case MSG_MDS_EXPORTDIRPREP:
    m = make_message<MExportDirPrep>();
    break;

  case MSG_MDS_EXPORTDIRPREPACK:
    m = make_message<MExportDirPrepAck>();
    break;

  // 文件能力另有导出、确认和收集消息。
  case MSG_MDS_EXPORTCAPS:
    m = make_message<MExportCaps>();
    break;
  case MSG_MDS_EXPORTCAPSACK:
    m = make_message<MExportCapsAck>();
    break;
  case MSG_MDS_GATHERCAPS:
    m = make_message<MGatherCaps>();
    break;


  // 目录项解除关联与建立关联选择相反操作的消息类。
  case MSG_MDS_DENTRYUNLINK:
    m = make_message<MDentryUnlink>();
    break;
  case MSG_MDS_DENTRYLINK:
    m = make_message<MDentryLink>();
    break;

  // 负载均衡心跳仍作为业务消息投递。
  case MSG_MDS_HEARTBEAT:
    m = make_message<MHeartbeat>();
    break;

  // 元数据缓存过期通知由缓存消息解释。
  case MSG_MDS_CACHEEXPIRE:
    m = make_message<MCacheExpire>();
    break;

  // 元数据表请求走专用表协议。
  case MSG_MDS_TABLE_REQUEST:
    m = make_message<MMDSTableRequest>();
    break;

  // 静默操作的数据库清单与确认分别交付。
  case MSG_MDS_QUIESCE_DB_LISTING:
    m = make_message<MMDSQuiesceDbListing>();
    break;

  case MSG_MDS_QUIESCE_DB_ACK:
    m = make_message<MMDSQuiesceDbAck>();
    break;

	/*  case MSG_MDS_INODEUPDATE:
    m = make_message<MInodeUpdate>();
    break;
	*/

  // 索引节点文件能力和分布式锁状态分别还原。
  case MSG_MDS_INODEFILECAPS:
    m = make_message<MInodeFileCaps>();
    break;

  case MSG_MDS_LOCK:
    m = make_message<MLock>();
    break;

  // 元数据指标与探测消息分别交给对应类型。
  case MSG_MDS_METRICS:
    m = make_message<MMDSMetrics>();
    break;

  case MSG_MDS_PING:
    m = make_message<MMDSPing>();
    break;

  // 管理器和网关均上报信标，载荷类别由类型号区分。
  case MSG_MGR_BEACON:
    m = make_message<MMgrBeacon>();
    break;

  case MSG_MNVMEOF_GW_BEACON:
    m = make_message<MNVMeofGwBeacon>();
  break;

  // 监视器发给管理器的报告与服务映射分别解码。
  case MSG_MON_MGR_REPORT:
    m = make_message<MMonMgrReport>();
    break;

  case MSG_SERVICE_MAP:
    m = make_message<MServiceMap>();
    break;

  // 管理器映射与摘要的接收者所需字段不同。
  case MSG_MGR_MAP:
    m = make_message<MMgrMap>();
    break;

  case MSG_MGR_DIGEST:
    m = make_message<MMgrDigest>();
    break;

  // 管理器命令回复与通用命令回复使用不同消息类。
  case MSG_MGR_COMMAND:
    m = make_message<MMgrCommand>();
    break;

  case MSG_MGR_COMMAND_REPLY:
    m = make_message<MMgrCommandReply>();
    break;

  // 管理会话打开、更新和关闭由各自的类型驱动。
  case MSG_MGR_OPEN:
    m = make_message<MMgrOpen>();
    break;

  case MSG_MGR_UPDATE:
    m = make_message<MMgrUpdate>();
    break;

  case MSG_MGR_CLOSE:
    m = make_message<MMgrClose>();
    break;

  // 守护进程上报与管理器下发配置是两种消息。
  case MSG_MGR_REPORT:
    m = make_message<MMgrReport>();
    break;

  case MSG_MGR_CONFIGURE:
    m = make_message<MMgrConfigure>();
    break;

  // 两代时间检查消息各自处理对应的线上格式。
  case MSG_TIMECHECK:
    m = make_message<MTimeCheck>();
    break;
  case MSG_TIMECHECK2:
    m = make_message<MTimeCheck2>();
    break;

  // 健康状态和具体检查项使用不同的编码结构。
  case MSG_MON_HEALTH:
    m = make_message<MMonHealth>();
    break;

  case MSG_MON_HEALTH_CHECKS:
    m = make_message<MMonHealthChecks>();
    break;

  // 网关映射由映射类读取，不能按网关信标解码。
  case MSG_MNVMEOF_GW_MAP:
    m = make_message<MNVMeofGwMap>();
    break;
    // -- simple messages without payload --

  // 无业务载荷的关闭通知只需通用对象保留类型号。
  case CEPH_MSG_SHUTDOWN:
    m = make_message<MGenericMessage>(type);
    break;

  // 未知类型没有安全的默认解码器。
  default:
    if (cct) {
      ldout(cct, 0) << "can't decode unknown message type " << type << " MSG_AUTH=" << CEPH_MSG_AUTH << dendl;
      // 存在上下文且启用坏消息即终止的策略时直接中止进程。
      if (cct->_conf->ms_die_on_bad_msg)
	ceph_abort();
    }
    // 其余未知类型返回空指针，二版接收路径据此转入故障处理。
    return 0;
  }

  // 为刚构造的具体消息补入调用方提供的上下文。
  m->set_cct(cct);

  // m->header.version, if non-zero, should be populated with the
  // newest version of the encoding the code supports.  If set, check
  // it against compat_version.
  // 覆盖本地头之前比较支持版本和对端兼容下限，本地版本为零时跳过。
  if (m->get_header().version &&
      m->get_header().version < header.compat_version) {
    if (cct) {
      ldout(cct, 0) << "will not decode message of type " << type
		    << " version " << header.version
		    << " because compat_version " << header.compat_version
		    << " > supported version " << m->get_header().version << dendl;
      // 不兼容也受坏消息终止策略控制。
      if (cct->_conf->ms_die_on_bad_msg)
	ceph_abort();
    }
    // 普通拒绝路径自动释放新对象，输入三段仍未移入。
    return 0;
  }

  // 版本通过后先关联连接，供具体解码器读取对端信息。
  m->set_connection(std::move(conn));
  // 用实际收到的版本、序号和事务号替换构造时的默认值。
  m->set_header(header);
  // 保留收到的尾部标志和校验字段。
  m->set_footer(footer);
  // 前段与中段移入消息，后续解码异常也不会把它们移回。
  m->set_payload(front);
  m->set_middle(middle);
  // 数据段共享原缓冲，调用方仍保有自己的列表。
  m->set_data(data);

  try {
    // 通过刚才选择的具体类型解释载荷，部分类型可留待后续继续解析。
    m->decode_payload();
  }
  // 只捕获缓冲解码异常，其他异常不由这里转换成空指针。
  catch (const ceph::buffer::error &e) {
    if (cct) {
      lderr(cct) << "failed to decode message of type " << type
		 << " v" << header.version
		 << ": " << e.what() << dendl;
      ldout(cct, ceph::dout::need_dynamic(
	cct->_conf->ms_dump_corrupt_message_level)) << "dump: \n";
      m->get_payload().hexdump(*_dout);
      *_dout << dendl;
      // 严格策略会在解码失败处终止，跳过普通错误返回。
      if (cct->_conf->ms_die_on_bad_msg)
	ceph_abort();
    }
    // 局部引用回收未解码完的对象，调用方不得继续分发。
    return 0;
  }

  // done!
  // 分离初始引用交给接收方，接管时无需再增加一次计数。
  return m.detach();
}

void Message::encode_trace(ceph::bufferlist &bl, uint64_t features) const
{
  using ceph::encode;
  auto p = trace.get_info();
  static const blkin_trace_info empty = { 0, 0, 0 };
  if (!p) {
    p = &empty;
  }
  encode(*p, bl);
}

void Message::decode_trace(ceph::bufferlist::const_iterator &p, bool create)
{
  blkin_trace_info info = {};
  decode(info, p);

#ifdef WITH_BLKIN
  if (!connection)
    return;

  const auto msgr = connection->get_messenger();
  const auto endpoint = msgr->get_trace_endpoint();
  if (info.trace_id) {
    trace.init(get_type_name().data(), endpoint, &info, true);
    trace.event("decoded trace");
  } else if (create || (msgr->get_myname().is_osd() &&
                        msgr->cct->_conf->osd_blkin_trace_all)) {
    // create a trace even if we didn't get one on the wire
    trace.init(get_type_name().data(), endpoint);
    trace.event("created trace");
  }
  trace.keyval("tid", get_tid());
  trace.keyval("entity type", get_source().type_str());
  trace.keyval("entity num", get_source().num());
#endif
}

void Message::encode_otel_trace(ceph::bufferlist &bl, uint64_t features) const
{
  tracing::encode(otel_trace, bl);
}

void Message::decode_otel_trace(ceph::bufferlist::const_iterator &p, bool create)
{
  tracing::decode(otel_trace, p);
}

// This routine is not used for ordinary messages, but only when encapsulating a message
// for forwarding and routing.  It's also used in a backward compatibility test, which only
// effectively tests backward compability for those functions.  To avoid backward compatibility
// problems, we currently always encode and decode using the old footer format that doesn't
// allow for message authentication.  Eventually we should fix that.  PLR

// 转发或路由时把内层信封和三段内容顺序追加到外层载荷。
void encode_message(Message *msg, uint64_t features, ceph::bufferlist& payload)
{
  ceph_msg_footer_old old_footer;
  // 先按可用特性补齐编码、段长及全部消息级校验值。
  msg->encode(features, MSG_CRC_ALL);
  // 内层头部先写，解包方据此识别业务类型和版本。
  encode(msg->get_header(), payload);

  // Here's where we switch to the old footer format.  PLR
  // 为兼容旧布局只复制三段校验值和标志，不携带签名。
  ceph_msg_footer footer = msg->get_footer();
  old_footer.front_crc = footer.front_crc;   
  old_footer.middle_crc = footer.middle_crc;   
  old_footer.data_crc = footer.data_crc;   
  old_footer.flags = footer.flags;   
  // 写入旧格式尾部后，解包方才开始按顺序读取三个列表。
  encode(old_footer, payload);

  using ceph::encode;
  // 三个列表各自编码，接收端须以相同次序推进迭代器。
  encode(msg->get_payload(), payload);
  encode(msg->get_middle(), payload);
  encode(msg->get_data(), payload);
}

// See above for somewhat bogus use of the old message footer.  We switch to the current footer
// after decoding the old one so the other form of decode_message() doesn't have to change.
// We've slipped in a 0 signature at this point, so any signature checking after this will
// fail.  PLR

// 从外层载荷取出一条内嵌消息，外层缓冲读取错误可向调用者传播。
Message *decode_message(CephContext *cct, int crcflags, ceph::bufferlist::const_iterator& p)
{
  ceph_msg_header h;
  ceph_msg_footer_old fo;
  ceph_msg_footer f;
  ceph::bufferlist fr, mi, da;
  // 先消费内层头和旧尾，不能按当前尾部大小推进。
  decode(h, p);
  decode(fo, p);
  // 把旧格式可表达的字段逐个恢复到当前尾部。
  f.front_crc = fo.front_crc;
  f.middle_crc = fo.middle_crc;
  f.data_crc = fo.data_crc;
  f.flags = fo.flags;
  // 旧格式缺少签名，补零仅用于构造当前结构。
  f.sig = 0;
  using ceph::decode;
  // 按封装顺序恢复前段、中段和数据段。
  decode(fr, p);
  decode(mi, p);
  decode(da, p);
  // 复用类型和版本检查，内层消息不自动继承外层连接。
  return decode_message(cct, crcflags, h, f, fr, mi, da, nullptr);
}
