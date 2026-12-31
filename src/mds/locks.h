#ifndef CEPH_MDS_LOCKS_H
#define CEPH_MDS_LOCKS_H
#include <stdbool.h>

// 每行描述一种元数据锁状态，SimpleLock 按当前状态查权限，Locker 按目标状态核对能否完成转换。
struct sm_state_t {
  // 零表示稳定态，非零给出收齐确认并满足约束后要检查的下一状态。
  int next;         // 0 if stable
  // 标识是否区分单一客户端与其他客户端的能力额度。
  bool loner;
  // 向副本编码锁状态时使用的视图，可与权威端当前状态不同。
  int replica_state;
  // 允许直接读取锁保护的数据，取零表示本状态不放行。
  char can_read;
  // 单独判断能否读取尚未提交的投影版本。
  char can_read_projected;
  // 判断能否取得读锁，REQ 表示副本需要请求权威端改变状态。
  char can_rdlock;
  // 控制普通写锁的授予，XCL 还会核对独占客户端身份。
  char can_wrlock;
  // 普通写入受限时，强制写锁另按此列检查资格。
  char can_force_wrlock;
  // 控制是否可发放租约，状态收紧时已有租约也会阻挡转换。
  char can_lease;
  // 指定可取得排他锁的身份，仍需由 Locker 协调已有持锁。
  char can_xlock;
  // 权威端的基础能力位，按锁类型移到 inode 能力掩码中的对应位置。
  int caps;
  // 单一客户端可在基础位上额外获得的能力。
  int loner_caps;
  // 为持排他锁的客户端单独保留的附加能力。
  int xlocker_caps;
  // 副本直接使用此掩码，不叠加权威端的附加位。
  int replica_caps;
};

// 按锁类型绑定状态表、角色能力上限和远程排他锁支持。
struct sm_t {
  // 用下方状态编号直接索引，只有该锁类型定义的状态才有业务含义。
  const struct sm_state_t *states;
  // 权威端跨状态可能授予的能力上限，不代表当前已授予。
  int allowed_ever_auth;
  // 副本跨状态的能力上限，实际发放还受当前行限制。
  int allowed_ever_replica;
  // 有写锁时由 gcaps_careful 返回的能力位，无写锁时返回零。
  int careful;
  // 允许非权威端向权威端申请远程排他锁的锁类型才置位。
  int can_remote_xlock;
};

// 权限列的非零值表示准入条件，ANY 对权威端和副本都放行。
#define ANY  1 // auth or replica
// 仅当锁的父对象由本地 MDS 负责时放行。
#define AUTH 2 // auth only
// 按客户端身份检查，写锁还接受独占客户端，读锁和租约检查排他锁持有者。
#define XCL  3 // auth or exclusive client
//#define FW   4 // fw to auth, if replica
// 副本应请求权威端协调读锁，不能凭该值直接取得读锁。
#define REQ  5 // req state change from auth, if replica

// 目录项、建议锁状态及多种 inode 元数据使用简单锁表。
extern const struct sm_t sm_simplelock;
// 文件元数据锁 IFILE 使用此表协调客户端读写与缓存能力。
extern const struct sm_t sm_filelock;
// 目录分片树和嵌套统计使用分散锁表协调多端更新。
extern const struct sm_t sm_scatterlock;
// 版本锁与静止控制锁使用本地状态表。
extern const struct sm_t sm_locallock;



// -- lock states --
// sync <-> lock
// 状态编号由各类锁共享，具体权限和转换目标须查对应状态表。
enum {
  // 保留零值表示未定义，状态表也用零作为无后继的标记。
  LOCK_UNDEF = 0,

  //                                    auth               rep
  // 同步态允许多端读取，具体可发放的共享能力取决于锁类型。
  LOCK_SYNC,    // AR   R . RD L . / C .   R RD L . / C . 
  // 集中控制状态的写入权限因锁类型而异，简单锁和文件锁并不相同。
  LOCK_LOCK,    // AR   R . .. . X / . .   . .. . . / . .

  // 在授予排他锁之前开放取锁入口。
  LOCK_PREXLOCK,    // A    . . .. . . / . .   (lock)
  // 排他锁已被请求占用，限制其他请求取得冲突权限。
  LOCK_XLOCK,       // A    . . .. . . / . .   (lock)
  // 排他操作完成后，允许同一客户端按表访问投影和共享能力。
  LOCK_XLOCKDONE,   // A    r p rd l x / . .   (lock)  <-- by same client only!!
  // 文件快照路径进一步收回缓冲写能力。
  LOCK_XLOCKSNAP,   // also revoke Fb
  // 在进入排他准备态前等待不兼容的访问退出。
  LOCK_LOCK_XLOCK,

  // 从同步态收回共享访问，目标为集中控制。
  LOCK_SYNC_LOCK,    // AR   R . .. . . / . .   R .. . . / . .
  // 权威端准备恢复同步，副本视图仍可保持集中控制。
  LOCK_LOCK_SYNC,    // A    R p rd l . / . .   (lock)  <-- lc by same client only

  // 单一客户端可按锁类型取得额外的独占能力。
  LOCK_EXCL,         // A    . . .. . . / c x * (lock)
  // 退出独占并转向共享读取，先收回不兼容的更新权限。
  LOCK_EXCL_SYNC,    // A    . . .. . . / c . * (lock)
  // 退出独占并转向集中控制，等待客户端交还冲突能力。
  LOCK_EXCL_LOCK,    // A    . . .. . . / . .   (lock)
  // 从共享读取转向单一客户端，限制其他客户端的能力。
  LOCK_SYNC_EXCL,    // Ar   R . .. . . / c . * (sync->lock)
  // 从集中控制转向独占，目标能力需待转换完成后再判断。
  LOCK_LOCK_EXCL,    // A    R . .. . . / . .   (lock)

  // 非权威端跟踪从权威端取得的远程排他锁。
  LOCK_REMOTEXLOCK,  // on NON-auth

  // * = loner mode

  // 混合态允许分散写入，文件锁在此区分权威端与副本的读写能力。
  LOCK_MIX,
  // 从同步转向混合，开始收回与分散写入冲突的权限。
  LOCK_SYNC_MIX,
  // 副本已确认转换，仍需权威端显式通知才能进入混合态。
  LOCK_SYNC_MIX2,
  // 保留集中控制转混合的状态编号，是否使用须看具体状态表。
  LOCK_LOCK_MIX,
  // 从单一客户端更新转向多端混合访问。
  LOCK_EXCL_MIX,
  // 退出混合时汇集分散更新，准备恢复同步读取。
  LOCK_MIX_SYNC,
  // 副本发出同步确认后等待权威端发布同步结果。
  LOCK_MIX_SYNC2,
  // 收回混合写入，准备由权威端集中控制。
  LOCK_MIX_LOCK,
  // 混合转集中控制的后续阶段，副本视图已切到集中控制。
  LOCK_MIX_LOCK2,
  // 将混合访问收紧到单一客户端。
  LOCK_MIX_EXCL,

  // 临时同步只让权威端取读锁，副本保持集中控制视图。
  LOCK_TSYN,
  // 结束临时读取并转回集中控制。
  LOCK_TSYN_LOCK,
  // 临时读取退出后准备恢复分散更新。
  LOCK_TSYN_MIX,
  // 从集中控制准备进入仅权威端可读的临时同步态。
  LOCK_LOCK_TSYN,
  // 状态表为混合转临时同步保留的过渡行。
  LOCK_MIX_TSYN,

  // 文件恢复前暂停常规访问，等待恢复路径显式启动扫描。
  LOCK_PRE_SCAN,
  // 文件恢复扫描期间继续限制访问，表中目标为集中控制。
  LOCK_SCAN,

  // 快照同步期间保留权威端强制写锁入口。
  LOCK_SNAP_SYNC,

  // 文件锁允许权威端读取投影，同时为单一客户端保留缓存与缓冲能力。
  LOCK_XSYN,
  // 从独占同步态恢复单一客户端独占。
  LOCK_XSYN_EXCL,
  // 从独占转向允许权威端同步读取的状态。
  LOCK_EXCL_XSYN,
  // 退出独占同步，准备开放多端共享读取。
  LOCK_XSYN_SYNC,
  // 退出独占同步，准备收归集中控制。
  LOCK_XSYN_LOCK,
  // 退出独占同步，准备开放混合写入。
  LOCK_XSYN_MIX,

  // 数组长度哨兵，不可作为有效状态下标。
  LOCK_MAX,
};

// -------------------------
// lock actions

// for replicas
// 权威端通知副本同步受保护的数据和锁状态。
#define LOCK_AC_SYNC        -1
// 协调副本切换到混合态，也用于完成已确认的转换。
#define LOCK_AC_MIX         -2
// 要求副本停止不兼容的共享或分散访问。
#define LOCK_AC_LOCK        -3
// 通知副本刷新结束，使其可清理刷新标志并唤醒稳定态等待者。
#define LOCK_AC_LOCKFLUSHED -4

// for auth
// 副本向权威端确认同步请求，混合态退出时还携带本地更新。
#define LOCK_AC_SYNCACK      1
// 副本确认已为进入混合态做好准备。
#define LOCK_AC_MIXACK     2
// 副本确认锁收紧，权威端据此推进确认集合。
#define LOCK_AC_LOCKACK      3

// 副本为取得分散写入权限而请求权威端协调。
#define LOCK_AC_REQSCATTER   7
// 副本请求权威端结束分散更新。
#define LOCK_AC_REQUNSCATTER 8
// 提醒权威端推进分散锁的更新汇集和日志刷新。
#define LOCK_AC_NUDGE        9
// 副本不能直接取得读锁时请求权威端调整状态。
#define LOCK_AC_REQRDLOCK   10

// 负动作发往副本，零不属于任何方向。
#define LOCK_AC_FOR_REPLICA(a)  ((a) < 0)
// 正动作交给权威端，包含确认和副本主动请求。
#define LOCK_AC_FOR_AUTH(a)     ((a) > 0)


#endif
