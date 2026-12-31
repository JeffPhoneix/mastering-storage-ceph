#include "include/int_types.h"

#include "locks.h"

/* Duplicated from ceph_fs.h, which we cannot include into a C file.  */
// 各表使用未移位的通用能力位，共享位允许客户端读取对应元数据。
#define CEPH_CAP_GSHARED     1  /* client can reads */
// 独占位允许客户端更新该类元数据。
#define CEPH_CAP_GEXCL       2  /* client can read and update */
// 文件读缓存权限与直接读取数据的权限分开控制。
#define CEPH_CAP_GCACHE      4  /* (file) client can cache reads */
// 允许文件数据读取，混合态可保留此位而收回缓存位。
#define CEPH_CAP_GRD         8  /* (file) client can read */
// 允许文件数据写入，收回此位时仍可单独保留缓冲能力。
#define CEPH_CAP_GWR        16  /* (file) client can write */
// 允许保留缓冲写，快照排他状态还会收回此位。
#define CEPH_CAP_GBUFFER    32  /* (file) client can buffer writes */
// 文件扩展权限列入权威端能力上限，不能据此推断某一状态已发放。
#define CEPH_CAP_GWREXTEND  64  /* (file) client can extend EOF */
// 延迟读写单独占位，须分别检查权威端和副本的当前掩码。
#define CEPH_CAP_GLAZYIO   128  /* (file) client can perform lazy io */

// 目录项和 inode 的 IFLOCK 等使用简单锁，建议锁的具体字节冲突由独立区间表判断。
// IFLOCK 的能力位移为零，Locker 不会为它按下表的共享位召回文件数据能力。
static const struct sm_state_t simplelock[LOCK_MAX] = {
                      // stable     loner  rep state  r     rp   rd   wr   fwr  l    x    caps,other
    // 同步时两端均可读、取读锁和发租约，能力列允许共享读取。
    [LOCK_SYNC]      = { 0,         false, LOCK_SYNC, ANY,  0,   ANY, 0,   0,   ANY, 0,   CEPH_CAP_GSHARED,0,0,CEPH_CAP_GSHARED },
    // 恢复同步前副本仍按集中控制处理，投影读、读锁和租约限排他锁客户端。
    [LOCK_LOCK_SYNC] = { LOCK_SYNC, false, LOCK_LOCK, AUTH, XCL, XCL, 0,   0,   XCL, 0,   0,0,0,0 },
    // 退出独占时单一客户端仅保留共享位，强制写锁仍需身份匹配。
    [LOCK_EXCL_SYNC] = { LOCK_SYNC, true,  LOCK_LOCK, 0,    0,   0,   0,   XCL, 0,   0,   0,CEPH_CAP_GSHARED,0,0 },
    // 快照同步前关闭普通访问，只为权威端保留强制写锁入口。
    [LOCK_SNAP_SYNC] = { LOCK_SYNC, false, LOCK_LOCK, 0,    0,   0,   0,   AUTH,0,   0,   0,0,0,0 },

    // 集中控制时权威端可直接读，副本需要请求读锁状态转换。
    [LOCK_LOCK]      = { 0,         false, LOCK_LOCK, AUTH, 0,   REQ, 0,   0,   0,   0,   0,0,0,0 },
    // 收紧同步访问时仍可读数据，但停止新读锁和租约以便收齐已有访问。
    [LOCK_SYNC_LOCK] = { LOCK_LOCK, false, LOCK_LOCK, ANY,  0,   0,   0,   0,   0,   0,   0,0,0,0 }, 
    // 从独占收回全部能力，强制写入仍按独占身份检查。
    [LOCK_EXCL_LOCK] = { LOCK_LOCK, false, LOCK_LOCK, 0,    0,   0,   0,   XCL, 0,   0,   0,0,0,0 },

    // 排他准备阶段开放取排他锁入口，未取锁时表中回退目标为集中控制。
    [LOCK_PREXLOCK]  = { LOCK_LOCK, false, LOCK_LOCK, 0,    XCL, 0,   0,   0,   0,   ANY, 0,0,0,0 },
    // 持有排他锁期间只有匹配客户端可读投影，表中后继为同步态。
    [LOCK_XLOCK]     = { LOCK_SYNC, false, LOCK_LOCK, 0,    XCL, 0,   0,   0,   0,   0,   0,0,0,0 },
    // 操作完成后为原排他客户端开放读锁、租约和额外共享能力。
    [LOCK_XLOCKDONE] = { LOCK_SYNC, false, LOCK_LOCK, XCL,  XCL, XCL, 0,   0,   XCL, 0,   0,0,CEPH_CAP_GSHARED,0 },
    // 等待原有访问退出后先到排他准备态，尚未代表排他锁已授予。
    [LOCK_LOCK_XLOCK]= { LOCK_PREXLOCK,false,LOCK_LOCK,0,   XCL, 0,   0,   0,   0,   XCL, 0,0,0,0 },

    // 稳定独占态将共享和独占能力集中给单一客户端，写锁按身份放行。
    [LOCK_EXCL]      = { 0,         true,  LOCK_LOCK, 0,    0,   REQ, XCL, 0,   0,   0,   0,CEPH_CAP_GEXCL|CEPH_CAP_GSHARED,0,0 },
    // 从同步转独占时只给单一客户端保留共享位，尚不允许独占更新。
    [LOCK_SYNC_EXCL] = { LOCK_EXCL, true,  LOCK_LOCK, ANY,  0,   0,   0,   0,   0,   0,   0,CEPH_CAP_GSHARED,0,0 },
    // 从集中转独占时权威端可读，此行将共享位放在基础掩码中。
    [LOCK_LOCK_EXCL] = { LOCK_EXCL, false, LOCK_LOCK, AUTH, 0,   0,   0,   0,   0,   0,   CEPH_CAP_GSHARED,0,0,0 },

    // 非权威端记录远程排他占用，本地不开放读写或能力。
    [LOCK_REMOTEXLOCK]={ LOCK_LOCK, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },

};

// 简单锁描述符同时约束可发能力的范围与跨 MDS 排他申请。
const struct sm_t sm_simplelock = {
	.states = simplelock,
	// 权威端可涉及共享和独占两位，具体组合由当前状态决定。
	.allowed_ever_auth = CEPH_CAP_GSHARED | CEPH_CAP_GEXCL,
	// 副本最多允许共享读取。
	.allowed_ever_replica = CEPH_CAP_GSHARED,
	// 存在写锁时，共享和独占位都列入需谨慎处理的集合。
	.careful = CEPH_CAP_GSHARED | CEPH_CAP_GEXCL,
	// Locker 可为这类锁向权威端发起远程排他申请。
	.can_remote_xlock = 1,
};


// lock state machine states:
//  Sync  --  Lock  --  sCatter
//  Tempsync _/
// (out of date)

// 目录分片树和嵌套统计通过分散锁协调多端写入和权威端汇集。
static const struct sm_state_t scatterlock[LOCK_MAX] = {
                      // stable     loner  rep state  r     rp   rd   wr   fwr  l    x    caps,other
    // 同步视图允许各端读取和发租约，不开放分散写入。
    [LOCK_SYNC]      = { 0,         false, LOCK_SYNC, ANY,  0,   ANY, 0,   0,   ANY, 0,   CEPH_CAP_GSHARED,0,0,CEPH_CAP_GSHARED },
    // 集中转同步时只允许权威端直接读取，副本尚未取得同步视图。
    [LOCK_LOCK_SYNC] = { LOCK_SYNC, false, LOCK_LOCK, AUTH, 0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 混合转同步先停写，汇集各端更新后才能重新开放读取。
    [LOCK_MIX_SYNC]  = { LOCK_SYNC, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 快照同步期间只放行权威端强制写锁。
    [LOCK_SNAP_SYNC] = { LOCK_SYNC, false, LOCK_LOCK, 0,    0,   0,   0,   AUTH,0,   0,   0,0,0,0 },
   
    // 集中态由权威端读写，读锁列要求通过状态协调，排他入口开放。
    [LOCK_LOCK]      = { 0,         false, LOCK_LOCK, AUTH, 0,   REQ, AUTH,0,   0,   ANY, 0,0,0,0 },
    // 从同步收紧时仍能直接读，但不再新增读锁或租约。
    [LOCK_SYNC_LOCK] = { LOCK_LOCK, false, LOCK_LOCK, ANY,  0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 混合转集中初期副本视图仍为混合，本行已停止接纳新写锁。
    [LOCK_MIX_LOCK]  = { LOCK_LOCK, false, LOCK_MIX,  0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 后续阶段副本视图改为集中，最终目标仍为集中态。
    [LOCK_MIX_LOCK2] = { LOCK_LOCK, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 退出临时同步时保留权威端直接读取，停止接纳读锁。
    [LOCK_TSYN_LOCK] = { LOCK_LOCK, false, LOCK_LOCK, AUTH, 0,   0,   0,   0,   0,   0,   0,0,0,0 },
    
    // 临时同步仅让权威端取得读锁，副本继续保持集中视图。
    [LOCK_TSYN]      = { 0,         false, LOCK_LOCK, AUTH, 0,   AUTH,0,   0,   0,   0,   0,0,0,0 },
    // 集中转临时同步期间先禁止新访问，再开放权威端读锁。
    [LOCK_LOCK_TSYN] = { LOCK_TSYN, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 混合转临时同步的表项在过渡期间也不允许新增读写。
    [LOCK_MIX_TSYN]  = { LOCK_TSYN, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },

    // 混合态允许权威端与副本持写锁，读取一致视图需要另行协调。
    [LOCK_MIX]       = { 0,         false, LOCK_MIX,  0,    0,   REQ, ANY, 0,   0,   0,   0,0,0,0 },
    // 临时同步转混合时先关闭读取，等待切换到多端可写。
    [LOCK_TSYN_MIX]  = { LOCK_MIX,  false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 同步转混合时仍可直接读，向副本提供等待最终通知的第二阶段视图。
    [LOCK_SYNC_MIX]  = { LOCK_MIX,  false, LOCK_SYNC_MIX2,ANY,0, 0,   0,   0,   0,   0,   0,0,0,0 },
    // 副本确认后仍需权威端显式推进，不能由本地收齐条件直接进入混合。
    [LOCK_SYNC_MIX2] = { LOCK_MIX,  false, 0,         0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
};

// 分散锁描述符允许协调多端写入，远程排他路径另受开关限制。
const struct sm_t sm_scatterlock = {
	.states = scatterlock,
	// 权威端声明共享与独占上限，当前行可以进一步收窄。
	.allowed_ever_auth = CEPH_CAP_GSHARED | CEPH_CAP_GEXCL,
	// 副本上限不含独占更新位。
	.allowed_ever_replica = CEPH_CAP_GSHARED,
	// 写锁存在时将两种元数据能力都纳入谨慎处理集合。
	.careful = CEPH_CAP_GSHARED | CEPH_CAP_GEXCL,
	// 分散写锁可跨端持有，但这里不支持远程排他申请。
	.can_remote_xlock = 0,
};

// IFILE 文件元数据锁按访问阶段限制读写与缓存能力，IFLOCK 使用上面的简单锁表。
const struct sm_state_t filelock[LOCK_MAX] = {
                      // stable     loner  rep state  r     rp   rd   wr   fwr  l    x    caps(any,loner,xlocker,replica)
    // 同步态两端都允许共享、缓存和读，只有权威端的当前掩码还含延迟读写。
    [LOCK_SYNC]      = { 0,         false, LOCK_SYNC, ANY,  0,   ANY, 0,   0,   ANY, 0,   CEPH_CAP_GSHARED|CEPH_CAP_GCACHE|CEPH_CAP_GRD|CEPH_CAP_GLAZYIO,0,0,CEPH_CAP_GSHARED|CEPH_CAP_GCACHE|CEPH_CAP_GRD },
    // 集中转同步先保留读缓存，普通读取仅向权威端开放。
    [LOCK_LOCK_SYNC] = { LOCK_SYNC, false, LOCK_LOCK, AUTH, 0,   0,   0,   0,   0,   0,   CEPH_CAP_GCACHE,0,0,0 },
    // 从独占退出时为单一客户端保留共享、缓存和读，收回写入相关能力。
    [LOCK_EXCL_SYNC] = { LOCK_SYNC, true,  LOCK_LOCK, 0,    0,   0,   0,   XCL, 0,   0,   0,CEPH_CAP_GSHARED|CEPH_CAP_GCACHE|CEPH_CAP_GRD,0,0 },
    // 混合转同步先收回写权限，副本可保留数据读并进入等待同步结果的阶段。
    [LOCK_MIX_SYNC]  = { LOCK_SYNC, false, LOCK_MIX_SYNC2,0,0,   0,   0,   0,   0,   0,   CEPH_CAP_GRD|CEPH_CAP_GLAZYIO,0,0,CEPH_CAP_GRD },
    // 副本确认后保留读位，仍需权威端发送最终同步状态。
    [LOCK_MIX_SYNC2] = { LOCK_SYNC, false, 0,         0,    0,   0,   0,   0,   0,   0,   CEPH_CAP_GRD|CEPH_CAP_GLAZYIO,0,0,CEPH_CAP_GRD },
    // 快照同步清空客户端能力，只保留权威端强制写锁入口。
    [LOCK_SNAP_SYNC] = { LOCK_SYNC, false, LOCK_LOCK, 0,    0,   0,   0,   AUTH,0,   0,   0,0,0,0 },
    // 独占同步转普通同步时权威端仍可取读锁，单一客户端仅留读缓存。
    [LOCK_XSYN_SYNC] = { LOCK_SYNC, true,  LOCK_LOCK, AUTH, 0,   AUTH,0,   0,   0,   0,   0,CEPH_CAP_GCACHE,0,0 },
  
    // 集中态允许权威端取得写锁，客户端可保留缓存和缓冲但没有数据写位。
    [LOCK_LOCK]      = { 0,         false, LOCK_LOCK, AUTH, 0,   REQ, AUTH,0,   0,   0,   CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0,0 },
    // 从同步收紧时保留读缓存，副本若需读锁要向权威端请求。
    [LOCK_SYNC_LOCK] = { LOCK_LOCK, false, LOCK_LOCK, ANY,  0,   REQ, 0,   0,   0,   0,   CEPH_CAP_GCACHE,0,0,0 },
    // 退出独占时可保留缓存和缓冲，强制写锁仍核对客户端身份。
    [LOCK_EXCL_LOCK] = { LOCK_LOCK, false, LOCK_LOCK, 0,    0,   0,   0,   XCL, 0,   0,   CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0,0 },
    // 混合转集中先清空能力，副本视图暂时仍是混合。
    [LOCK_MIX_LOCK]  = { LOCK_LOCK, false, LOCK_MIX,  0,    0,   REQ, 0,   0,   0,   0,   0,0,0,0 },
    // 后续阶段将副本视图切到集中，仍不允许普通写锁。
    [LOCK_MIX_LOCK2] = { LOCK_LOCK, false, LOCK_LOCK, 0,    0,   REQ, 0,   0,   0,   0,   0,0,0,0 },
    // 独占同步转集中时按身份限制写锁，单一客户端仍可保留缓存和缓冲。
    [LOCK_XSYN_LOCK] = { LOCK_LOCK, true,  LOCK_LOCK, AUTH, 0,   0,   XCL, 0,   0,   0,   0,CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0 },

    /* Keep Fcb to allow rapid recall of Fw. The client can keep buffered writes / cached reads. */
    // 排他准备阶段开放取锁入口，允许保留缓存与缓冲以减少回收开销。
    [LOCK_PREXLOCK]  = { LOCK_LOCK, false, LOCK_LOCK, 0,    XCL, 0,   0,   0,   0,   ANY, CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0,0 },
    // 持排他锁期间禁用新的排他申请，投影读取只对匹配客户端开放。
    [LOCK_XLOCK]     = { LOCK_LOCK, false, LOCK_LOCK, 0,    XCL, 0,   0,   0,   0,   0,   CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0,0 },
    // 操作完成后原排他客户端还可获得共享位，其他客户端仍受基础掩码约束。
    [LOCK_XLOCKDONE] = { LOCK_LOCK, false, LOCK_LOCK, XCL,  XCL, XCL, 0,   0,   XCL, 0,   CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,CEPH_CAP_GSHARED,0 },
    // 快照排他阶段连缓冲写也需收回，仅保留读缓存。
    [LOCK_XLOCKSNAP] = { LOCK_LOCK, false, LOCK_LOCK, 0,    XCL, 0,   0,   0,   0,   0,   CEPH_CAP_GCACHE,0,0,0 },
    // 集中转排他先以准备态为目标，收齐冲突访问后再推进。
    [LOCK_LOCK_XLOCK]= { LOCK_PREXLOCK,false,LOCK_LOCK,0,   XCL, 0,   0,   0,   0,   XCL, CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0,0 },

    // 混合态两端可持元数据写锁，但副本的客户端能力只有数据读位。
    [LOCK_MIX]       = { 0,         false, LOCK_MIX,  0,    0,   REQ, ANY, 0,   0,   0,   CEPH_CAP_GRD|CEPH_CAP_GWR|CEPH_CAP_GLAZYIO,0,0,CEPH_CAP_GRD },
    // 从同步转混合先收回共享和读缓存，数据写位尚未开放。
    [LOCK_SYNC_MIX]  = { LOCK_MIX,  false, LOCK_SYNC_MIX2,ANY,0, 0,   0,   0,   0,   0,   CEPH_CAP_GRD|CEPH_CAP_GLAZYIO,0,0,CEPH_CAP_GRD },
    // 副本已确认切换准备完成，等待权威端最终通知才可放开混合写入。
    [LOCK_SYNC_MIX2] = { LOCK_MIX,  false, 0,         0,    0,   0,   0,   0,   0,   0,   CEPH_CAP_GRD|CEPH_CAP_GLAZYIO,0,0,CEPH_CAP_GRD },
    // 从独占转混合时单一客户端可保留数据读写，但不能继续保留缓存与缓冲。
    [LOCK_EXCL_MIX]  = { LOCK_MIX,  true,  LOCK_LOCK, 0,    0,   0,   XCL, 0,   0,   0,   0,CEPH_CAP_GRD|CEPH_CAP_GWR,0,0 },
    // 独占同步转混合期间清空客户端能力，元数据写锁仍按身份检查。
    [LOCK_XSYN_MIX]  = { LOCK_MIX,  true,  LOCK_LOCK, 0,    0,   0,   XCL, 0,   0,   0,   0,0,0,0 },
    
    // 稳定独占态把读写、共享、独占和缓存缓冲能力集中给单一客户端。
    [LOCK_EXCL]      = { 0,         true,  LOCK_LOCK, 0,    0,   XCL, XCL, 0,   0,   0,   0,CEPH_CAP_GSHARED|CEPH_CAP_GEXCL|CEPH_CAP_GCACHE|CEPH_CAP_GRD|CEPH_CAP_GWR|CEPH_CAP_GBUFFER,0,0 },
    // 从同步转独占时先保留该客户端原有的共享读取能力，暂不开放写入。
    [LOCK_SYNC_EXCL] = { LOCK_EXCL, true,  LOCK_LOCK, ANY,  0,   0,   0,   0,   0,   0,   0,CEPH_CAP_GSHARED|CEPH_CAP_GCACHE|CEPH_CAP_GRD,0,0 },
    // 从混合转独占时单一客户端可保留数据读写，其他客户端须退出。
    [LOCK_MIX_EXCL]  = { LOCK_EXCL, true,  LOCK_LOCK, 0,    0,   0,   XCL, 0,   0,   0,   0,CEPH_CAP_GRD|CEPH_CAP_GWR,0,0 },
    // 集中转独占时权威端仍可读，单一客户端先保留缓存和缓冲。
    [LOCK_LOCK_EXCL] = { LOCK_EXCL, true,  LOCK_LOCK, AUTH, 0,   0,   0,   0,   0,   0,   0,CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0 },
    // 独占同步转独占时收紧读锁身份，仍为单一客户端保留缓存和缓冲。
    [LOCK_XSYN_EXCL] = { LOCK_EXCL, true,  LOCK_LOCK, AUTH, 0,   XCL, 0,   0,   0,   0,   0,CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0 },

    // 独占同步允许权威端读投影和取读锁，写锁按身份检查，客户端只留缓存和缓冲。
    [LOCK_XSYN]      = { 0,         true,  LOCK_LOCK, AUTH, AUTH,AUTH,XCL, 0,   0,   0,   0,CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0 },
    // 独占转独占同步先收回数据读写位，过渡期读锁仍需匹配排他客户端。
    [LOCK_EXCL_XSYN] = { LOCK_XSYN, true,  LOCK_LOCK, 0,    0,   XCL, 0,   0,   0,   0,   0,CEPH_CAP_GCACHE|CEPH_CAP_GBUFFER,0,0 },

    // 恢复准备态禁止常规访问，需由 file_recover 显式启动扫描。
    [LOCK_PRE_SCAN]  = { LOCK_SCAN, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
    // 扫描时继续禁止访问，恢复工作完成后才可推进到集中态。
    [LOCK_SCAN]      = { LOCK_LOCK, false, LOCK_LOCK, 0,    0,   0,   0,   0,   0,   0,   0,0,0,0 },
};

// 文件锁能力上限按角色分开，发放时还要按具体状态和客户端筛选。
const struct sm_t sm_filelock = {
	.states = filelock,
	// 权威端上限包含写入、扩展和缓冲等文件专用能力。
	.allowed_ever_auth = (CEPH_CAP_GSHARED |
			      CEPH_CAP_GEXCL |
			      CEPH_CAP_GCACHE |
			      CEPH_CAP_GRD |
			      CEPH_CAP_GWR |
			      CEPH_CAP_GWREXTEND |
			      CEPH_CAP_GBUFFER | 
			      CEPH_CAP_GLAZYIO),
	// 副本上限含延迟读写位，但当前行仍可能只允许数据读取。
	.allowed_ever_replica = (CEPH_CAP_GSHARED |
				 CEPH_CAP_GCACHE |
				 CEPH_CAP_GRD | 
				 CEPH_CAP_GLAZYIO),
	// 持有写锁时共享、独占、读缓存和写缓冲位需要谨慎处理。
	.careful = (CEPH_CAP_GSHARED | 
		    CEPH_CAP_GEXCL | 
		    CEPH_CAP_GCACHE |
		    CEPH_CAP_GBUFFER),
	// 文件锁的分散写入不通过远程排他申请实现。
	.can_remote_xlock = 0,
};


// 本地版本锁和静止控制锁只定义集中态，无需在多种副本状态间转换。
const struct sm_state_t locallock[LOCK_MAX] = {
                      // stable     loner  rep state  r     rp   rd   wr   fwr  l    x    caps(any,loner,xlocker,replica)
    // 本行允许读取、读锁和租约，排他列要求权威身份，所有客户端能力位均为空。
    [LOCK_LOCK]      = { 0,         false, LOCK_LOCK, ANY,  0,   ANY, 0,   0,   ANY, AUTH,0,0,0,0 },
};

// 本地锁描述符不向客户端发放能力，也不启用远程排他路径。
const struct sm_t sm_locallock = {
  .states = locallock,
  // 权威端与副本的能力上限同为零，无需按写锁筛选能力。
  .allowed_ever_auth = 0,
  .allowed_ever_replica = 0,
  .careful = 0,
  // 取排他锁仅在本地协调。
  .can_remote_xlock = 0,
};
