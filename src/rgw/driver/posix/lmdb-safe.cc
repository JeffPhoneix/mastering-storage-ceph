/*
MIT License

Copyright (c) 2018 bert hubert

Permission is hereby granted, free of charge, to any person obtaining a copy
*/
#include "lmdb-safe.hh"

#include <fcntl.h>
#include <sys/stat.h>

#include <cstring>
#include <map>
#include <memory>
#include <mutex>

using namespace std;

namespace LMDBSafe {

// 借用调用方事务打开数据库，句柄能否交给其他事务取决于本次事务收尾。
MDBDbi::MDBDbi(MDB_env *env, MDB_txn *txn, const string_view dbname, unsigned int flags)
{
    // 环境由事务确定，这里不再单独使用环境参数。
    (void)env;
    // A transaction that uses this function must finish (either commit or abort) before any other transaction in the process may use this function.

    // 空名选择主库，非空视图的起始地址须指向以零结尾的库名。
    if (const auto rc = mdb_dbi_open(txn, dbname.empty() ? 0 : &dbname[0], flags, &d_dbi))
        // 打开失败将底层错误码随异常交给事务持有者。
        throw LMDBError("Unable to open named database: ", rc);

    // Database names are keys in the unnamed database, and may be read but not written.
}

// 先配置映射和命名库容量，再按路径和文件权限打开环境。
MDBEnv::MDBEnv(const char *fname, unsigned int flags, mdb_mode_t mode, MDB_dbi maxDBs)
{
    // 申请原生句柄，此处没有检查创建返回码。
    mdb_env_create(&d_env);
    // 映射上限按字节计算，表达式约为一百六十亿字节，超过行尾标注的容量。
    if (const auto rc = mdb_env_set_mapsize(d_env, 16ULL * 4096 * 244140ULL)) { // 4GB
        // 设置失败直接抛出，尚未走到下方关闭句柄的分支。
        throw LMDBError("Setting map size: ", rc);
    }
    // Various other options may also need to be set before opening the handle, e.g. mdb_env_set_mapsize(), mdb_env_set_maxreaders(), mdb_env_set_maxdbs(),
    // 限制同一环境可打开的命名库数，多个桶共享此额度。
    if (const auto rc = mdb_env_set_maxdbs(d_env, maxDBs)) {
        // 容量设置失败时构造提前中断。
        throw LMDBError("Setting maxdbs: ", rc);
    }

    // we need MDB_NOTLS since we rely on its semantics
    // 将读者槽绑定到事务，使同一线程可以持有多个只读快照。
    if (const auto rc = mdb_env_open(d_env, fname, flags | MDB_NOTLS, mode)) {
        // If this function fails, mdb_env_close() must be called to discard the MDB_env handle.
        // 打开失败先丢弃原生环境，再把路径和错误码交给调用方。
        mdb_env_close(d_env);
        throw LMDBError("Unable to open database file " + std::string(fname) + ": ", rc);
    }
}

// 只读事务成功开始后按当前线程登记。
void MDBEnv::incROTX()
{
    // 计数锁保护环境内的线程映射，不覆盖数据库操作。
    std::lock_guard<std::mutex> l(d_countmutex);
    // 首次访问该线程时从零开始累计读事务。
    ++d_ROtransactionsOut[std::this_thread::get_id()];
}

// 只读事务收尾时扣减执行收尾的线程所对应的计数。
void MDBEnv::decROTX()
{
    // 与登记和查询共用互斥量，避免并发修改映射。
    std::lock_guard<std::mutex> l(d_countmutex);
    // 计数归零后仍保留线程记录。
    --d_ROtransactionsOut[std::this_thread::get_id()];
}

// 顶层写事务和子写事务各占一次计数。
void MDBEnv::incRWTX()
{
    // 不同线程在同一把锁下更新各自的写事务数。
    std::lock_guard<std::mutex> l(d_countmutex);
    // 新增计数用于拒绝再次从环境开启顶层写事务。
    ++d_RWtransactionsOut[std::this_thread::get_id()];
}

// 写事务提交成功或主动放弃后撤销登记。
void MDBEnv::decRWTX()
{
    // 在计数锁内定位当前线程，避免与其他线程插入记录交错。
    std::lock_guard<std::mutex> l(d_countmutex);
    // 子事务结束只扣除自身，父事务仍在计数内。
    --d_RWtransactionsOut[std::this_thread::get_id()];
}

// 查询本线程在该环境尚未结束的写事务数。
int MDBEnv::getRWTX()
{
    // 读取也可能为新线程插入零值，因此仍需互斥。
    std::lock_guard<std::mutex> l(d_countmutex);
    // 非零值会阻止通过环境直接开启另一个事务。
    return d_RWtransactionsOut[std::this_thread::get_id()];
}
// 读取本线程持有的只读事务数。
int MDBEnv::getROTX()
{
    // 同步访问线程映射，不锁定任何数据库页。
    std::lock_guard<std::mutex> l(d_countmutex);
    // 尚未登记过只读事务的线程得到零。
    return d_ROtransactionsOut[std::this_thread::get_id()];
}

// 以设备号和索引节点号识别环境，让不同路径可复用同一活跃实例。
std::shared_ptr<MDBEnv> getMDBEnv(const char *fname, unsigned int flags, mdb_mode_t mode, MDB_dbi maxDBs)
{
    // 注册项记录可提升的环境引用及首次打开时的标志。
    struct Value {
        // 弱引用不会阻止最后一个使用者关闭环境。
        weak_ptr<MDBEnv> wp;
        // 再次打开时只比较调用方标志，不比较权限或库数上限。
        unsigned int flags;
    };

    // 进程内所有调用共享这份文件身份到环境的映射。
    static std::map<tuple<dev_t, ino_t>, Value> s_envs;
    // 注册锁串行化查表、构造环境和发布引用。
    static std::mutex mut;

    struct stat statbuf;
    // 先在锁外查询路径身份，区分路径缺失与其他访问错误。
    if (stat(fname, &statbuf)) {
        // 只有路径不存在才尝试直接打开新环境。
        if (errno != ENOENT)
            throw LMDBError("Unable to stat prospective mdb database: " + string(strerror(errno)));
        else {
            // 加锁后直接构造，此分支没有再次查询注册表。
            std::lock_guard<std::mutex> l(mut);
            // 能否创建缺失路径取决于底层打开方式，失败由构造函数抛出。
            auto fresh = std::make_shared<MDBEnv>(fname, flags, mode, maxDBs);
            // 打开后重新取得文件身份，仍失败就无法登记环境。
            if (stat(fname, &statbuf))
                throw LMDBError("Unable to stat prospective mdb database: " + string(strerror(errno)));
            // 将设备号纳入键，避免不同设备间的节点号撞在一起。
            auto key = std::tie(statbuf.st_dev, statbuf.st_ino);
            // 发布弱引用，返回的共享指针负责保持环境存活。
            s_envs[key] = { fresh, flags };
            return fresh;
        }
    }

    // 路径已存在时，将检查旧实例与必要的新建放在同一临界区。
    std::lock_guard<std::mutex> l(mut);
    // 用先前取得的文件身份查询，路径文本不参与比较。
    auto key = std::tie(statbuf.st_dev, statbuf.st_ino);
    auto iter = s_envs.find(key);
    // 登记存在仍需确认原环境是否已销毁。
    if (iter != s_envs.end()) {
        // 一次提升操作同时检验存活状态并取得所有权。
        auto sp = iter->second.wp.lock();
        // 只有活跃实例才要求本次标志与先前一致。
        if (sp) {
            // 标志冲突时抛错，避免同一环境以两套选项并存。
            if (iter->second.flags != flags)
                throw LMDBError("Can't open mdb with differing flags");

            // 直接交出已有环境，不重新配置映射和库数。
            return sp;
        } else {
            // 先移除过期记录，新建抛错也不会留下这条旧记录。
            s_envs.erase(iter); // useful if make_shared fails
        }
    }

    // 未登记或已过期时才按本次参数打开。
    auto fresh = std::make_shared<MDBEnv>(fname, flags, mode, maxDBs);
    // 在释放注册锁之前发布新环境。
    s_envs[key] = { fresh, flags };

    return fresh;
}

// 把打开命名库和结束对应事务作为一个串行操作。
MDBDbi MDBEnv::openDB(const string_view dbname, unsigned int flags)
{
    unsigned int envflags;
    // 根据环境实际打开标志选择事务类型。
    mdb_env_get_flags(d_env, &envflags);
    /*
    This function must not be called from multiple concurrent transactions in the same process. A transaction that uses this function must finish (either commit or abort) before any other transaction in the process may use this function.
  */
    // 同环境其他打开者要等当前事务结束后才能进入。
    std::lock_guard<std::mutex> l(d_openmut);

    // 可写环境即使只打开已有库也走写事务。
    if (!(envflags & MDB_RDONLY)) {
        // 创建命名库可能修改主库，先取得写权限。
        auto rwt = getRWTransaction();
        // 透传建库等标志，失败时写事务析构会尝试回滚。
        MDBDbi ret = rwt->openDB(dbname, flags);
        // 提交成功后才将新句柄交给调用方。
        rwt->commit();
        return ret;
    }

    MDBDbi ret;
    {
        // 只读环境用局部读事务打开已有库。
        auto rwt = getROTransaction();
        // 在离开内层作用域时由读事务析构提交，再返回句柄。
        ret = rwt->openDB(dbname, flags);
    }
    return ret;
}

// 接管已经开启的写事务，复用基类的环境和游标管理。
MDBRWTransactionImpl::MDBRWTransactionImpl(MDBEnv *parent, MDB_txn *txn)
    : MDBROTransactionImpl(parent, txn)

{
}

// 检查线程写计数并有限次重试建立写事务。
MDB_txn *MDBRWTransactionImpl::openRWTransaction(MDBEnv *env, MDB_txn *parent, unsigned int flags)
{
    MDB_txn *result = nullptr;
    // 已有写事务时拒绝从此入口嵌套，子事务另有入口。
    if (env->getRWTX())
        throw LMDBError("Duplicate RW transaction");

    // 总共最多调用三次开始事务接口。
    for (int tries = 0; tries < 3; ++tries) { // it might happen twice, who knows
        // 将环境、可选父事务和调用标志交给底层。
        if (int rc = mdb_txn_begin(env->d_env, parent, flags, &result)) {
            // 仅前两次遇到映射变化时允许重新同步大小。
            if (rc == MDB_MAP_RESIZED && tries < 2) {
                // "If the mapsize is increased by another process (..) mdb_txn_begin() will return MDB_MAP_RESIZED.
                // call mdb_env_set_mapsize with a size of zero to adopt the new size."
                // 传零采纳新的映射大小，调用结果没有单独检查。
                mdb_env_set_mapsize(env->d_env, 0);
                continue;
            }
            // 其他错误或第三次映射变化都会抛出，未增加计数。
            throw LMDBError("Unable to start RW transaction: ", rc);
        }
        break;
    }
    // 成功拿到句柄后才登记当前线程的写事务。
    env->incRWTX();
    return result;
}

// 传空父句柄创建顶层写事务，再转交已有句柄的构造入口。
MDBRWTransactionImpl::MDBRWTransactionImpl(MDBEnv *parent, unsigned int flags)
    : MDBRWTransactionImpl(parent, openRWTransaction(parent, nullptr, flags))
{
}

// 写事务离开作用域时默认放弃未显式提交的修改。
MDBRWTransactionImpl::~MDBRWTransactionImpl()
{
    // 先走写事务收尾，避免基类析构把它当读事务提交。
    MDBRWTransactionImpl::abort();
}

// 结束游标后提交本次修改，子事务的修改还需父事务最终提交。
void MDBRWTransactionImpl::commit()
{
    // 写事务可同时持有读写两类游标，提交前都要关闭。
    closeRORWCursors();
    // 句柄已清空时不再提交或扣减计数。
    if (!d_txn) {
        return;
    }

    // 底层提交报错会直接抛出，跳过下方计数扣减和指针清空。
    if (const auto rc = mdb_txn_commit(d_txn)) {
        throw LMDBError("Committing transaction: ", rc);
    }
    // 成功后撤销写登记，使顶层事务结束后可再次开启。
    environment().decRWTX();
    // 标记包装对象已结束，阻止析构再次操作同一事务。
    d_txn = nullptr;
}

// 丢弃写入并解除包装对象对事务的持有。
void MDBRWTransactionImpl::abort()
{
    // 回滚前使基于该事务的所有游标失效。
    closeRORWCursors();
    // 显式提交或回滚已完成时，析构调用在此返回。
    if (!d_txn) {
        return;
    }

    // 由底层撤销尚未提交的修改。
    mdb_txn_abort(d_txn);
    // prevent the RO destructor from cleaning up the transaction itself
    // 回滚也要平衡开始时的写计数。
    environment().decRWTX();
    // 让随后执行的只读基类析构跳过事务收尾。
    d_txn = nullptr;
}

// 记录借用的环境和原生事务，初始没有登记游标。
MDBROTransactionImpl::MDBROTransactionImpl(MDBEnv *parent, MDB_txn *txn)
    : d_parent(parent)
    , d_cursors()
    , d_txn(txn)
{
}

// 建立只读快照，检查的是本线程已有的写事务。
MDB_txn *MDBROTransactionImpl::openROTransaction(MDBEnv *env, MDB_txn *parent, unsigned int flags)
{
    // 同线程持有写事务才被此判断拒绝，已有读事务不触发它。
    if (env->getRWTX())
        throw LMDBError("Duplicate RO transaction");

    /*
    A transaction and its cursors must only be used by a single thread, and a thread may only have a single transaction at a time. If MDB_NOTLS is in use, this does not apply to read-only transactions. */
    MDB_txn *result = nullptr;
    // 映射发生变化时最多额外重试两次。
    for (int tries = 0; tries < 3; ++tries) { // it might happen twice, who knows
        // 在传入标志上强制加入只读位。
        if (const auto rc = mdb_txn_begin(env->d_env, parent, MDB_RDONLY | flags, &result)) {
            // 仅映射变化且仍有重试机会时进入同步分支。
            if (rc == MDB_MAP_RESIZED && tries < 2) {
                // "If the mapsize is increased by another process (..) mdb_txn_begin() will return MDB_MAP_RESIZED.
                // call mdb_env_set_mapsize with a size of zero to adopt the new size."
                // 请求采用外部更新的映射大小，再从头申请快照。
                mdb_env_set_mapsize(env->d_env, 0);
                continue;
            }
            // 不可重试的错误直接上抛，不登记读事务。
            throw LMDBError("Unable to start RO transaction: ", rc);
        }
        break;
    }
    // 快照建立成功才增加读计数。
    env->incROTX();

    return result;
}

// 先分离游标登记表，再逐个关闭本事务借出的读游标。
void MDBROTransactionImpl::closeROCursors()
{
    // we need to move the vector away to ensure that the cursors don’t mess with our iteration.
    std::vector<MDBROCursor *> buf;
    // 关闭操作会尝试注销自身，交换后不会修改待遍历的向量。
    std::swap(d_cursors, buf);
    // 对分离出来的每个游标释放底层句柄。
    for (auto &cursor : buf) {
        cursor->close();
    }
}

// 以空父事务建立独立快照，供列表游标读取。
MDBROTransactionImpl::MDBROTransactionImpl(MDBEnv *parent, unsigned int flags)
    : MDBROTransactionImpl(parent, openROTransaction(parent, nullptr, flags))
{
}

// 读事务默认在析构时提交，写派生类通常已先清空句柄。
MDBROTransactionImpl::~MDBROTransactionImpl()
{
    // this is safe because C++ will not call overrides of virtual methods in destructors.
    // 显式调用基类版本，使只读打开的库句柄随事务提交。
    MDBROTransactionImpl::commit();
}

// 主动放弃只读快照并撤销读计数。
void MDBROTransactionImpl::abort()
{
    // 先关闭所有依赖该快照的读游标。
    closeROCursors();
    // if d_txn is non-nullptr here, either the transaction object was invalidated earlier (e.g. by moving from it), or it is an RW transaction which has already cleaned up the d_txn pointer (with an abort).
    // 只有仍持有原生句柄时才执行一次清理。
    if (d_txn) {
        // 按当前线程扣减，与开启快照时的登记配对。
        d_parent->decROTX();
        // 放弃底层事务后清空指针，析构不再提交。
        mdb_txn_abort(d_txn); // this appears to work better than abort for r/o database opening
        d_txn = nullptr;
    }
}

// 结束读快照并保留事务中成功打开的数据库句柄。
void MDBROTransactionImpl::commit()
{
    // 事务结束后游标不能继续读取原快照。
    closeROCursors();
    // if d_txn is non-nullptr here, either the transaction object was invalidated earlier (e.g. by moving from it), or it is an RW transaction which has already cleaned up the d_txn pointer (with an abort).
    // 空指针表示已收尾，无需再扣读计数。
    if (d_txn) {
        // 这里先扣计数再提交，顺序与写事务不同。
        d_parent->decROTX();
        // 提交失败时异常会越过指针清空语句。
        if (const auto rc = mdb_txn_commit(d_txn)) { // this appears to work better than abort for r/o database opening
            throw LMDBError("Error committing transaction: ", rc);
        }
        // 成功后使重复收尾成为空操作。
        d_txn = nullptr;
    }
}

// 在当前事务中清空指定库的全部记录。
void MDBRWTransactionImpl::clear(MDB_dbi dbi)
{
    // 最后一个参数为零保留库本身，失败通过异常报告。
    if (const auto rc = mdb_drop(d_txn, dbi, 0)) {
        throw LMDBError("Error clearing database: ", rc);
    }
}

// 在写事务中建立可修改记录的游标。
MDBRWCursor MDBRWTransactionImpl::getRWCursor(const MDBDbi &dbi)
{
    MDB_cursor *cursor;
    ;
    // 打开失败时即使错误文本写的是只读，调用的仍是写事务句柄。
    if (const auto rc = mdb_cursor_open(d_txn, dbi, &cursor)) {
        throw LMDBError("Error creating RO cursor: ", rc);
    }
    // 注册到写游标表，便于提交或回滚时统一关闭。
    return MDBRWCursor(d_rw_cursors, cursor);
}

// 写事务的默认游标接口返回可写游标。
MDBRWCursor MDBRWTransactionImpl::getCursor(const MDBDbi &dbi)
{
    return getRWCursor(dbi);
}

// 从当前写事务派生子事务，绕过环境入口的重复写检查。
MDBRWTransaction MDBRWTransactionImpl::getRWTransaction()
{
    MDB_txn *txn;
    // 将当前事务作为父句柄，创建失败不改变线程计数。
    if (const auto rc = mdb_txn_begin(environment(), *this, 0, &txn)) {
        throw LMDBError("Failed to start child transaction: ", rc);
    }
    // we need to increase the counter here because commit/abort on the child transaction will decrease it
    // 子事务单独登记，避免结束子事务时扣掉父事务的计数。
    environment().incRWTX();
    // 用独占指针接管子事务，沿用父事务所属环境。
    return MDBRWTransaction(new MDBRWTransactionImpl(&environment(), txn));
}

// 通过只读接口请求子事务时，底层仍创建写子事务。
MDBROTransaction MDBRWTransactionImpl::getROTransaction()
{
    return getRWTransaction();
}

// 从环境申请独立读快照，由返回的独占指针管理生命周期。
MDBROTransaction MDBEnv::getROTransaction()
{
    return MDBROTransaction(new MDBROTransactionImpl(this));
}
// 从环境申请顶层写事务，调用者需显式提交才能保留修改。
MDBRWTransaction MDBEnv::getRWTransaction()
{
    return MDBRWTransaction(new MDBRWTransactionImpl(this));
}

// 清理本写事务登记的可写游标。
void MDBRWTransactionImpl::closeRWCursors()
{
    decltype(d_rw_cursors) buf;
    // 将待关闭的集合移出，避免注销操作干扰遍历。
    std::swap(d_rw_cursors, buf);
    // 逐个关闭原生游标并解除与登记表的关联。
    for (auto &cursor : buf) {
        cursor->close();
    }
}

// 只读事务的默认游标入口沿用只读注册流程。
MDBROCursor MDBROTransactionImpl::getCursor(const MDBDbi &dbi)
{
    return getROCursor(dbi);
}

// 将指定命名库的遍历位置绑定到本次快照。
MDBROCursor MDBROTransactionImpl::getROCursor(const MDBDbi &dbi)
{
    MDB_cursor *cursor;
    // 打开失败直接抛错，不向登记表加入无效游标。
    if (const auto rc = mdb_cursor_open(d_txn, dbi, &cursor)) {
        throw LMDBError("Error creating RO cursor: ", rc);
    }
    // 将游标登记在事务中，事务先结束时也能主动关闭它。
    return MDBROCursor(d_cursors, cursor);
}

} // namespace LMDBSafe
