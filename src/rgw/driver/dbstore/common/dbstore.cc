// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "dbstore.h"
#include "log/Log.h"

using namespace std;

namespace rgw { namespace store {

// 各连接共用按桶名索引的操作集，键里没有数据库名。
map<string, class ObjectOp*> DB::objectmap = {};

// 按值复制映射，裸指针仍归原表所有，复制期间没有取锁。
map<string, class ObjectOp*> DB::getObjectMap() {
  return DB::objectmap;
}

// 先打开后端连接，再建立此连接可分派的操作集。
int DB::Initialize(string logfile, int loglevel)
{
  int ret = -1;
  const DoutPrefixProvider *dpp = get_def_dpp();

  // 没有上下文就无法初始化依赖配置的后端。
  if (!cct) {
    cout << "Failed to Initialize. No ceph Context \n";
    return -1;
  }

  if (loglevel > 0) {
    cct->_conf->subsys.set_log_level(ceph_subsys_rgw, loglevel);
  }
  if (!logfile.empty()) {
    cct->_log->set_log_file(logfile);
    cct->_log->reopen_log_file();
  }


  // 由具体驱动创建句柄，留给后续操作共享。
  db = openDB(dpp);

  // 打开失败直接返回初始错误值，不再创建操作。
  if (!db) {
    ldpp_dout(dpp, 0) <<"Failed to open database " << dendl;
    return ret;
  }

  // 连接就绪后才能让具体操作关联数据库。
  ret = InitializeDBOps(dpp);

  // 初始化失败时撤销本次打开，保留原错误码。
  if (ret) {
    ldpp_dout(dpp, 0) <<"InitializeDBOps failed " << dendl;
    // 关闭连接并清空句柄，避免销毁时再次关闭。
    closeDB(dpp);
    db = NULL;
    return ret;
  }

  ldpp_dout(dpp, 0) << "DB successfully initialized - name:" \
    << db_name << "" << dendl;

  return ret;
}

// DBStore::initialize 在生命周期线程开关之外单独启动回收线程。
int DB::createGC(const DoutPrefixProvider *dpp) {
  int ret = 0;
  /* create gc thread */

  // 工作线程借用前缀和当前数据库，二者都要活到线程退出。
  gc_worker = std::make_unique<DB::GC>(dpp, this);
  // 创建后由 GC::entry 自行扫描，返回时不等待首轮结束。
  gc_worker->create("db_gc");

  return ret;
}

// 在关闭连接前等待后台线程停止使用它。
int DB::stopGC() {
  // 未创建线程的实例无需通知或等待。
  if (gc_worker) {
    // 唤醒可能正在桶间或轮间休眠的线程。
    gc_worker->signal_stop();
    // 只有退出后才能撤销线程借用的数据库资源。
    gc_worker->join();
  }
  return 0;
}

// 按线程、连接、桶操作集的顺序释放资源。
int DB::Destroy(const DoutPrefixProvider *dpp)
{
  // 仅有句柄时才走停线程和关库路径。
  if (db) {
    stopGC();
    // 关闭结果不会成为本函数的返回值。
    closeDB(dpp);
  }

  {
    // 此锁只排斥同一实例的映射操作，静态表却由所有实例共享。
    const std::lock_guard lk(mtx);
    // 逐桶释放操作集本身，已复制出的共享操作引用有各自的寿命。
    for (auto& bucket_object : DB::objectmap) {
      delete bucket_object.second;
    }
    // 移除全部桶名，包括其他实例也能查到的条目。
    objectmap.clear();
  }

  ldpp_dout(dpp, 20)<<"DB successfully destroyed - name:" \
    <<db_name << dendl;

  return 0;
}


// 先查库级操作，再按请求中的桶名寻找对象操作。
std::shared_ptr<class DBOp> DB::getDBOp(const DoutPrefixProvider *dpp, std::string_view Op,
                  const DBOpParams *params)
{
  // 用户查询和修改共用库级入口，这里没有账户操作的分支。
  if (!Op.compare("InsertUser"))
    return dbops.InsertUser;
  if (!Op.compare("RemoveUser"))
    return dbops.RemoveUser;
  if (!Op.compare("GetUser"))
    return dbops.GetUser;
  if (!Op.compare("ListUsers"))
    return dbops.ListUsers;
  // 桶记录和跨桶枚举都无需预先注册单桶操作集。
  if (!Op.compare("InsertBucket"))
    return dbops.InsertBucket;
  if (!Op.compare("UpdateBucket"))
    return dbops.UpdateBucket;
  if (!Op.compare("RemoveBucket"))
    return dbops.RemoveBucket;
  if (!Op.compare("GetBucket"))
    return dbops.GetBucket;
  if (!Op.compare("ListUserBuckets"))
    return dbops.ListUserBuckets;
  // 生命周期的桶任务与分片进度分别路由到条目表和头表。
  if (!Op.compare("InsertLCEntry"))
    return dbops.InsertLCEntry;
  if (!Op.compare("RemoveLCEntry"))
    return dbops.RemoveLCEntry;
  if (!Op.compare("GetLCEntry"))
    return dbops.GetLCEntry;
  if (!Op.compare("ListLCEntries"))
    return dbops.ListLCEntries;
  if (!Op.compare("InsertLCHead"))
    return dbops.InsertLCHead;
  if (!Op.compare("RemoveLCHead"))
    return dbops.RemoveLCHead;
  if (!Op.compare("GetLCHead"))
    return dbops.GetLCHead;

  /* Object Operations */
  map<string, class ObjectOp*>::iterator iter;
  class ObjectOp* Ob;

  {
    // 查找期间阻止同一实例插删，离开作用域后迭代器仍可能失效。
    const std::lock_guard<std::mutex> lk(mtx);
    iter = DB::objectmap.find(params->op.bucket.info.bucket.name);
  }

  // 桶尚未注册时连对象查询也无法分派。
  if (iter == DB::objectmap.end()) {
    ldpp_dout(dpp, 30)<<"No objectmap found for bucket: " \
      <<params->op.bucket.info.bucket.name << dendl;
    /* not found */
    return nullptr;
  }

  // 这里才解引用迭代器，取出共享指针前没有锁保护操作集寿命。
  Ob = iter->second;

  // 对象行承载名称、版本、属性和内联头部。
  if (!Op.compare("PutObject"))
    return Ob->PutObject;
  if (!Op.compare("DeleteObject"))
    return Ob->DeleteObject;
  if (!Op.compare("GetObject"))
    return Ob->GetObject;
  if (!Op.compare("UpdateObject"))
    return Ob->UpdateObject;
  // 桶列表与单名版本查询使用不同的排序和筛选条件。
  if (!Op.compare("ListBucketObjects"))
    return Ob->ListBucketObjects;
  if (!Op.compare("ListVersionedObjects"))
    return Ob->ListVersionedObjects;
  // 尾块单独读写，写入数据行不会新增可列举的对象行。
  if (!Op.compare("PutObjectData"))
    return Ob->PutObjectData;
  if (!Op.compare("UpdateObjectData"))
    return Ob->UpdateObjectData;
  if (!Op.compare("GetObjectData"))
    return Ob->GetObjectData;
  if (!Op.compare("DeleteObjectData"))
    return Ob->DeleteObjectData;
  // 后台回收按时间和引用关系筛选，不走指定对象的删除入口。
  if (!Op.compare("DeleteStaleObjectData"))
    return Ob->DeleteStaleObjectData;

  // 即使桶存在，未知操作名也会让分派失败。
  return nullptr;
}

// 接管新操作集的所有权，同名桶已有条目时复用旧集。
int DB::objectmapInsert(const DoutPrefixProvider *dpp, string bucket, class ObjectOp* ptr)
{
  map<string, class ObjectOp*>::iterator iter;
  class ObjectOp *Ob;

  // 同一实例的查重、初始化和插入共用一次加锁。
  const std::lock_guard<std::mutex> lk(mtx);
  iter = DB::objectmap.find(bucket);

  // 命中旧集时不替换其中已绑定的后端操作。
  if (iter != DB::objectmap.end()) {
    // entry already exists
    // return success or replace it or
    // return error ?
    //
    // return success for now & delete the newly allocated ptr
    ldpp_dout(dpp, 30)<<"Objectmap entry already exists for bucket("\
      <<bucket<<"). Not inserted " << dendl;
    // 重复注册也消耗传入指针，调用者无需再释放。
    delete ptr;
    return 0;
  }

  Ob = (class ObjectOp*) ptr;
  // 在发布指针前填充桶操作，未检查初始化返回值。
  Ob->InitializeObjectOps(getDBname(), dpp);

  // 此后由移除桶或销毁数据库的路径释放操作集。
  DB::objectmap.insert(pair<string, class ObjectOp*>(bucket, Ob));

  return 0;
}

// 撤销桶的内存分派入口，本身不删除数据库记录。
int DB::objectmapDelete(const DoutPrefixProvider *dpp, string bucket)
{
  map<string, class ObjectOp*>::iterator iter;

  // 持锁覆盖查找、释放和摘除，不覆盖其他实例的访问。
  const std::lock_guard<std::mutex> lk(mtx);
  iter = DB::objectmap.find(bucket);

  // 重复删除按成功处理。
  if (iter == DB::objectmap.end()) {
    // entry doesn't exist
    // return success or return error ?
    // return success for now
    ldpp_dout(dpp, 20)<<"Objectmap entry for bucket("<<bucket<<") "
      <<"doesnt exist to delete " << dendl;
    return 0;
  }

  // Delete the ObjectOp object to prevent memory leak
  delete iter->second;
  DB::objectmap.erase(iter);

  return 0;
}

// 给单次请求填充公共表名，保留调用者已准备的业务字段。
int DB::InitializeParams(const DoutPrefixProvider *dpp, DBOpParams *params)
{
  int ret = -1;

  // 空参数没有结果回填位置，沿用初始失败值。
  if (!params)
    goto out;

  // 将当前连接的上下文传给具体操作。
  params->cct = cct;

  //reset params here
  // 这里仅设置库级表名，桶专属表由后端按桶名选择。
  params->account_table = account_table;
  params->user_table = user_table;
  params->bucket_table = bucket_table;
  params->quota_table = quota_table;
  params->lc_entry_table = lc_entry_table;
  params->lc_head_table = lc_head_table;

  ret = 0;
out:
  return ret;
}

// 同步执行一次操作，结果字段由后端写回原参数包。
int DB::ProcessOp(const DoutPrefixProvider *dpp, std::string_view Op, DBOpParams *params) {
  int ret = -1;
  shared_ptr<class DBOp> db_op;

  // 共享引用只延长执行器的寿命，调用期间仍需保持数据库连接有效。
  db_op = getDBOp(dpp, Op, params);

  // 找不到执行器返回负一，与查询成功却无记录不同。
  if (!db_op) {
    ldpp_dout(dpp, 0)<<"No db_op found for Op("<<Op<<")" << dendl;
    return ret;
  }
  // SQLite 同步执行到语句结束或出错，逐行回调也在返回前完成。
  // 每次分派独立返回，这里没有把尾块和对象行合成一次事务。
  ret = db_op->Execute(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In Process op Execute failed for fop(" << Op << ")" << dendl;
  } else {
    ldpp_dout(dpp, 20)<<"Successfully processed fop(" << Op << ")" << dendl;
  }

  // 原样返回执行状态，是否命中仍由各调用者判断。
  return ret;
}

// 将用户检索条件转成对应字段，命中后按需返回属性和版本。
int DB::get_user(const DoutPrefixProvider *dpp,
    const std::string& query_str, const std::string& query_str_val,
    RGWUserInfo& uinfo, map<string, bufferlist> *pattrs,
    RGWObjVersionTracker *pobjv_tracker) {
  int ret = 0;

  // 即便按用户标识查询也要求提供非空查询值。
  if (query_str.empty() || query_str_val.empty()) {
    ldpp_dout(dpp, 0)<<"In GetUser - Invalid query(" << query_str <<"), query_str_val(" << query_str_val <<")" << dendl;
    return -1;
  }

  DBOpParams params = {};
  // 为本次查找选择当前库的用户表。
  InitializeParams(dpp, &params);

  // 保留查询类型供后端选择绑定列。
  params.op.query_str = query_str;

  // validate query_str with UserTable entries names
  // 用户名先填显示名，但 GetUserOp 的默认查询仍按用户标识筛选。
  if (query_str == "username") {
    params.op.user.uinfo.display_name = query_str_val;
  } else if (query_str == "email") {
    params.op.user.uinfo.user_email = query_str_val;
  } else if (query_str == "access_key") {
    // 按访问键查找只构造含标识的单项映射，无需密钥内容。
    RGWAccessKey k(query_str_val, "");
    map<string, RGWAccessKey> keys;
    keys[query_str_val] = k;
    params.op.user.uinfo.access_keys = keys;
  } else if (query_str == "user_id") {
    // 从输入资料复制完整用户标识，SQLite 查询实际只绑定其中的 id。
    params.op.user.uinfo.user_id = uinfo.user_id;
  } else {
    ldpp_dout(dpp, 0)<<"In GetUser Invalid query string :" <<query_str.c_str()<<") " << dendl;
    // 未识别的条件不会下发查询。
    return -1;
  }

  // 让读取结果覆盖原有查询字段。
  ret = ProcessOp(dpp, "GetUser", &params);

  // 执行报错时不能再根据残留的输入字段判断命中。
  if (ret)
    goto out;

  /* Verify if its a valid user */
  // 缺访问键或用户标识都按未找到返回。
  if (params.op.user.uinfo.access_keys.empty() ||
        params.op.user.uinfo.user_id.id.empty()) {
    ldpp_dout(dpp, 0)<<"In GetUser - No user with query(" <<query_str.c_str()<<"), user_id(" << uinfo.user_id <<") found" << dendl;
    return -ENOENT;
  }

  // 校验通过后才替换调用者的用户资料。
  uinfo = params.op.user.uinfo;

  // 属性可省略，避免额外复制整张映射。
  if (pattrs) {
    *pattrs = params.op.user.user_attrs;
  }

  // 记录此次读到的版本，后续更新可据此检查冲突。
  if (pobjv_tracker) {
    pobjv_tracker->read_version = params.op.user.user_version;
  }

out:
  return ret;
}

// 写用户前读取旧值，区分排他创建、覆盖和首次写入。
int DB::store_user(const DoutPrefixProvider *dpp,
    RGWUserInfo& uinfo, bool exclusive, map<string, bufferlist> *pattrs,
    RGWObjVersionTracker *pobjv, RGWUserInfo* pold_info)
{
  DBOpParams params = {};
  // 为写入单独准备参数，避免查询结果覆盖待写资料。
  InitializeParams(dpp, &params);
  int ret = 0;

  /* Check if the user already exists and return the old info, caller will have a use for it */
  RGWUserInfo orig_info;
  RGWObjVersionTracker objv_tracker = {};
  obj_version& obj_ver = objv_tracker.read_version;

  // 使用同一用户标识取回旧资料和版本号。
  orig_info.user_id = uinfo.user_id;
  ret = get_user(dpp, string("user_id"), uinfo.user_id.id, orig_info, nullptr, &objv_tracker);

  // 只有读取成功且版本非零才进入覆盖判断。
  if (!ret && obj_ver.ver) {
    /* already exists. */

    // 即使后面因冲突退出，也已按需返回旧资料。
    if (pold_info) {
      *pold_info = orig_info;
    }

    // 只比较数字版本，冲突时取消写入。
    if (pobjv && (pobjv->read_version.ver != obj_ver.ver)) {
      /* Object version mismatch.. return ECANCELED */
      ret = -ECANCELED;
      ldpp_dout(dpp, 0)<<"User Read version mismatch err:(" <<ret<<") " << dendl;
      return ret;
    }

    // 排他请求遇到已有用户返回查询成功，不再执行插入。
    if (exclusive) {
      // return
      return ret;
    }
    // 覆盖时沿用原标签并推进版本号。
    obj_ver.ver++;
  } else {
    // 查询出错也会走首版路径，未单独区分未找到。
    obj_ver.ver = 1;
    obj_ver.tag = "UserTAG";
  }

  // 将选定版本与新资料一起写入。
  params.op.user.user_version = obj_ver;
  params.op.user.uinfo = uinfo;

  // 只有显式传入时才填充待写属性。
  if (pattrs) {
    params.op.user.user_attrs = *pattrs;
  }

  // 前面的版本检查与实际写入分两次执行。
  ret = ProcessOp(dpp, "InsertUser", &params);

  // 写入失败不推进调用者的版本跟踪器。
  if (ret) {
    ldpp_dout(dpp, 0)<<"store_user failed with err:(" <<ret<<") " << dendl;
    goto out;
  }
  ldpp_dout(dpp, 20)<<"User creation successful - userid:(" <<uinfo.user_id<<") " << dendl;

  // 成功后将已写版本作为下次读改写的基准。
  if (pobjv) {
    pobjv->read_version = obj_ver;
    pobjv->write_version = obj_ver;
  }

out:
  return ret;
}

// 先核对用户版本，再按标识移除记录。
int DB::remove_user(const DoutPrefixProvider *dpp,
    RGWUserInfo& uinfo, RGWObjVersionTracker *pobjv)
{
  DBOpParams params = {};
  // 删除操作使用独立于预读结果的参数包。
  InitializeParams(dpp, &params);
  int ret = 0;

  RGWUserInfo orig_info;
  RGWObjVersionTracker objv_tracker = {};

  orig_info.user_id = uinfo.user_id;
  // 取得当前版本以检查调用者是否基于旧资料删除。
  ret = get_user(dpp, string("user_id"), uinfo.user_id.id, orig_info, nullptr, &objv_tracker);

  // 预读失败直接上报，包括用户不存在。
  if (ret) {
    return ret;
  }

  // 版本为零时跳过冲突比较。
  if (!ret && objv_tracker.read_version.ver) {
    /* already exists. */

    // 提供的读版本落后或超前都会取消删除。
    if (pobjv && (pobjv->read_version.ver != objv_tracker.read_version.ver)) {
      /* Object version mismatch.. return ECANCELED */
      ret = -ECANCELED;
      ldpp_dout(dpp, 0)<<"User Read version mismatch err:(" <<ret<<") " << dendl;
      return ret;
    }
  }

  // 删除条件仅携带用户标识，不带刚比较过的版本。
  params.op.user.uinfo.user_id = uinfo.user_id;

  // 返回实际删除操作的状态，不自动重试。
  ret = ProcessOp(dpp, "RemoveUser", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"remove_user failed with err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 将一页用户标识追加到调用者列表，未回填截断标志。
int DB::list_users(const DoutPrefixProvider *dpp,
        const std::string& marker,
        uint64_t max,
        std::list<std::string>& keys,
        bool *is_truncated)
{
  int ret = 0;
  DBOpParams params = {};
  // 选定用户表后用用户标识字段携带分页起点。
  InitializeParams(dpp, &params);

  params.op.user.uinfo.user_id = marker;
  // 上限按用户条数计，未额外请求探测行。
  params.op.list_max_count = max;

  // 查询失败时保留原输出列表。
  ret = ProcessOp(dpp, "ListUsers", &params);

  if (ret) {
    ldpp_dout(dpp, 0) << "list_users failed with err:(" << ret <<") " << dendl;
    goto out;
  }
  // 将每条结构化用户标识转回对外字符串。
  for (auto& entry : params.op.user.list_entries) {
    keys.push_back(entry.user_id.to_str());
  }

out:
  return ret;
}

// 构造账户查询，当前 getDBOp 没有分派 GetAccount 的分支。
int DB::get_account(const DoutPrefixProvider *dpp,
    const std::string& query_str, const std::string& query_str_val,
    RGWAccountInfo& ainfo, map<string, bufferlist> *pattrs,
    RGWObjVersionTracker *pobjv_tracker) {
  int ret = 0;

  // 条件名和值都必须非空。
  if (query_str.empty() || query_str_val.empty()) {
    ldpp_dout(dpp, 0)<<"In GetAccount - Invalid query(" << query_str <<"), query_str_val(" << query_str_val <<")" << dendl;
    return -1;
  }

  DBOpParams params = {};
  // 账户表名随库级参数传入。
  InitializeParams(dpp, &params);

  params.op.query_str = query_str;

  // validate query_str with AccountTable entries names
  // 分别把名称、邮箱或账户标识放入对应检索列。
  if (query_str == "name") {
    params.op.account.info.name = query_str_val;
  } else if (query_str == "email") {
    params.op.account.info.email = query_str_val;
  } else if (query_str == "account_id") {
    params.op.account.info.id = query_str_val;
  } else {
    ldpp_dout(dpp, 0)<<"In GetAccount Invalid query string :" <<query_str.c_str()<<") " << dendl;
    // 不支持的检索方式在本地失败。
    return -1;
  }

  // 无匹配执行器时返回负一，不能据此断言账户不存在。
  ret = ProcessOp(dpp, "GetAccount", &params);

  if (ret) {
    return ret;
  }

  /* Verify if its a valid account */
  // 仅在执行成功后才用空标识判断未命中。
  if (params.op.account.info.id.empty()) {
    ldpp_dout(dpp, 0)<<"In GetAccount - No account with query(" <<query_str.c_str()<<"), account_id(" << ainfo.id <<") found" << dendl;
    return -ENOENT;
  }

  // 有效记录覆盖输入，属性和版本按需复制。
  ainfo = params.op.account.info;

  if (pattrs) {
    *pattrs = params.op.account.account_attrs;
  }

  // 读版本供账户修改和移除时比较。
  if (pobjv_tracker) {
    pobjv_tracker->read_version = params.op.account.account_version;
  }

  return ret;
}

// 根据预读版本构造账户写请求。
int DB::store_account(const DoutPrefixProvider *dpp,
    const RGWAccountInfo& ainfo, bool exclusive, const map<string, bufferlist> *pattrs,
    RGWObjVersionTracker *pobjv)
{
  DBOpParams params = {};
  // 将待写账户与预读结果分开存放。
  InitializeParams(dpp, &params);
  int ret = 0;

  /* Check if the account already exists and return the old info, caller will have a use for it */
  RGWAccountInfo orig_info;
  RGWObjVersionTracker objv_tracker = {};
  obj_version& obj_ver = objv_tracker.read_version;

  orig_info.id = ainfo.id;
  // 按账户标识查询，以取得现有版本。
  ret = get_account(dpp, string("account_id"), ainfo.id, orig_info, nullptr, &objv_tracker);

  // 有有效旧版本时才检查冲突和排他条件。
  if (!ret && obj_ver.ver) {
    /* already exists. */
    // 显式读版本不匹配时中止覆盖。
    if (pobjv && (pobjv->read_version.ver != obj_ver.ver)) {
      /* Object version mismatch.. return ECANCELED */
      ret = -ECANCELED;
      ldpp_dout(dpp, 0)<<"Account Read version mismatch err:(" <<ret<<") " << dendl;
      return ret;
    }

    // 排他创建遇到旧记录时沿用查询成功码。
    if (exclusive) {
      // return
      return ret;
    }
    // 普通覆盖递增数字版本。
    obj_ver.ver++;
  } else {
    // 包括分派失败在内的预读错误也会尝试构造首版。
    obj_ver.ver = 1;
    obj_ver.tag = "AccountTAG";
  }

  // 将新版本与账户资料放入同一请求。
  params.op.account.account_version = obj_ver;
  params.op.account.info = ainfo;

  // 未提供属性时沿用空参数包中的默认值。
  if (pattrs) {
    params.op.account.account_attrs = *pattrs;
  }

  // 当前没有 InsertAccount 路由，失败会直接上报。
  ret = ProcessOp(dpp, "InsertAccount", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"store_account failed with err:(" <<ret<<") " << dendl;
    return ret;
  }
  ldpp_dout(dpp, 20)<<"Account creation successful - account_id:(" <<ainfo.id<<") " << dendl;

  // 仅成功写入后才同步调用者读写版本。
  if (pobjv) {
    pobjv->read_version = obj_ver;
    pobjv->write_version = obj_ver;
  }

  return ret;
}

// 账户移除要求预读成功，失败时不会继续发删除请求。
int DB::remove_account(const DoutPrefixProvider *dpp,
    const RGWAccountInfo &ainfo, RGWObjVersionTracker *pobjv)
{
  DBOpParams params = {};
  // 准备按账户标识删除的独立请求。
  InitializeParams(dpp, &params);
  int ret = 0;

  RGWAccountInfo orig_info;
  RGWObjVersionTracker objv_tracker = {};

  orig_info.id = ainfo.id;
  // 读取版本用于判断请求依据是否已过期。
  ret = get_account(dpp, string("account_id"), ainfo.id, orig_info, nullptr, &objv_tracker);

  // 分派失败或未找到都在此返回。
  if (ret) {
    return ret;
  }

  // 仅非零版本参与冲突判断。
  if (!ret && objv_tracker.read_version.ver) {
    /* already exists. */

    // 比较数字版本，不匹配时保留原账户。
    if (pobjv && (pobjv->read_version.ver != objv_tracker.read_version.ver)) {
      /* Object version mismatch.. return ECANCELED */
      ret = -ECANCELED;
      ldpp_dout(dpp, 0)<<"Account Read version mismatch err:(" <<ret<<") " << dendl;
      return ret;
    }
  }

  // 删除请求只提交标识，未将预读版本作为删除条件。
  params.op.account.info.id = ainfo.id;

  // 这里同样依赖分派表提供账户操作。
  ret = ProcessOp(dpp, "RemoveAccount", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"remove_account failed with err:(" <<ret<<") " << dendl;
    return ret;
  }

  return ret;
}

// 用输入桶名读取桶资料，允许省略独立的查询值。
int DB::get_bucket_info(const DoutPrefixProvider *dpp, const std::string& query_str,
    const std::string& query_str_val,
    RGWBucketInfo& info,
    rgw::sal::Attrs* pattrs, ceph::real_time* pmtime,
    obj_version* pbucket_version) {
  int ret = 0;

  // 必须指定查询方式，名称取自 info 内嵌的桶键。
  if (query_str.empty()) {
    // not checking for query_str_val as the query can be to fetch
    // entries with null values
    return -1;
  }

  DBOpParams params = {};
  DBOpParams params2 = {};
  // 准备库级查询，无需提前取得桶操作集。
  InitializeParams(dpp, &params);

  // 当前只接受按名查找，其他方式直接失败。
  if (query_str == "name") {
    params.op.bucket.info.bucket.name = info.bucket.name;
  } else {
    ldpp_dout(dpp, 0)<<"In GetBucket Invalid query string :" <<query_str.c_str()<<") " << dendl;
    return -1;
  }

  // SQLite 在取桶路径中还会尝试注册该桶的对象操作。
  ret = ProcessOp(dpp, "GetBucket", &params);

  // 查询错误原样传出，不能用空结果替代。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In GetBucket failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 成功却没有桶标记时按桶不存在返回。
  if (!ret && params.op.bucket.info.bucket.marker.empty()) {
    return -ENOENT;
  }
  // 命中后覆盖输入资料，并分别按需复制属性、修改时间和版本。
  info = params.op.bucket.info;

  if (pattrs) {
    *pattrs = params.op.bucket.bucket_attrs;
  }

  if (pmtime) {
    *pmtime = params.op.bucket.mtime;
  }
  if (pbucket_version) {
    *pbucket_version = params.op.bucket.bucket_version;
  }

out:
  return ret;
}

// 复用已有桶，或为新桶准备实例标识和初始配置。
int DB::create_bucket(const DoutPrefixProvider *dpp,
    const rgw_owner& owner, const rgw_bucket& bucket,
    const std::string& zonegroup_id,
    const rgw_placement_rule& placement_rule,
    const std::map<std::string, bufferlist>& attrs,
    const std::optional<std::string>& swift_ver_location,
    const std::optional<RGWQuotaInfo>& quota,
    std::optional<ceph::real_time> creation_time,
    obj_version *pep_objv,
    RGWBucketInfo& info,
    optional_yield y)
{
  /*
   * XXX: Simple creation for now.
   *
   * Referring to RGWRados::create_bucket(), 
   * Check if bucket already exists, select_bucket_placement,
   * is explicit put/remove instance info needed? - should not be ideally
   */

  DBOpParams params = {};
  // 插入参数独立于下面返回旧桶的查询。
  InitializeParams(dpp, &params);
  int ret = 0;

  /* Check if the bucket already exists and return the old info, caller will have a use for it */
  RGWBucketInfo orig_info;
  orig_info.bucket.name = bucket.name;
  // 同名检查只传桶名，不比较属主。
  ret = get_bucket_info(dpp, string("name"), "", orig_info, nullptr, nullptr, nullptr);

  // 仅成功取到非空实例标识时短路，查询失败也会继续创建。
  if (!ret && !orig_info.bucket.bucket_id.empty()) {
    /* already exists. Return the old info */
    info = std::move(orig_info);
    return ret;
  }

  // 直接在输出资料中生成写版本，不使用外部版本指针。
  RGWObjVersionTracker& objv_tracker = info.objv_tracker;
  objv_tracker.read_version.clear();
  objv_tracker.generate_new_write_ver(cct);

  // 在数据库执行前就更新内存中的读版本。
  params.op.bucket.bucket_version = objv_tracker.write_version;
  objv_tracker.read_version = params.op.bucket.bucket_version;

  info.bucket = bucket;
  // 未带标记时用库名与本实例递增编号同时填充标记和桶标识。
  if (info.bucket.marker.empty()) {
    uint64_t bid = next_bucket_id();
    string s = getDBname() + "." + std::to_string(bid);
    info.bucket.marker = info.bucket.bucket_id = s;
  }

  // 记录请求指定的属主、区域组和放置策略。
  info.owner = owner;
  info.zonegroup = zonegroup_id;
  info.placement_rule = placement_rule;
  // 位置选项存在就开启 Swift 版本控制，即便所含字符串为空。
  if (swift_ver_location) {
    info.swift_ver_location = *swift_ver_location;
  }
  info.swift_versioning = swift_ver_location.has_value();

  // 新桶默认由桶主付费。
  info.requester_pays = false;
  // 优先保留传入的创建时间，缺省取当前时钟。
  if (creation_time) {
    info.creation_time = *creation_time;
  } else {
    info.creation_time = ceph::real_clock::now();
  }
  // 仅显式配额覆盖已有配置。
  if (quota) {
    info.quota = *quota;
  }

  // 插入时一并提交桶资料和扩展属性。
  params.op.bucket.info = info;
  params.op.bucket.bucket_attrs = attrs;
  // 修改时间单独置零，与创建时间分开。
  params.op.bucket.mtime = ceph::real_time();
  // 将属主转成后端可绑定的文本。
  params.op.bucket.owner = to_string(owner);

  // SQLite 先注册操作集再插桶，随后建对象表、数据表和版本触发器，未检查这三步的返回值。
  ret = ProcessOp(dpp, "InsertBucket", &params);

  // 错误返回时不会撤销此前对输出资料的赋值。
  if (ret) {
    ldpp_dout(dpp, 0)<<"create_bucket failed with err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 通过库级入口按桶名删除，不在这里逐个遍历对象。
int DB::remove_bucket(const DoutPrefixProvider *dpp, const RGWBucketInfo info) {
  int ret = 0;

  DBOpParams params = {};
  // 准备桶表并只提取删除所需的名字。
  InitializeParams(dpp, &params);

  params.op.bucket.info.bucket.name = info.bucket.name;

  // 后端负责实际移除，失败状态直接传回。
  ret = ProcessOp(dpp, "RemoveBucket", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In RemoveBucket failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 按属主或全库分页取桶，供前台列举与后台回收共用。
int DB::list_buckets(const DoutPrefixProvider *dpp, const std::string& query_str,
    std::string& owner,
    const string& marker,
    const string& end_marker,
    uint64_t max,
    bool need_stats,
    RGWUserBuckets *buckets,
    bool *is_truncated)
{
  int ret = 0;

  DBOpParams params = {};
  // 装入桶表名，统计数据直接取自结果行。
  InitializeParams(dpp, &params);

  // 同时传入属主和分页边界，具体筛选取决于查询模式。
  params.op.bucket.owner = owner;
  params.op.bucket.min_marker = marker;
  params.op.bucket.max_marker = end_marker;
  params.op.list_max_count = max;
  params.op.query_str = query_str;

  // 一次查询至多请求指定条数，不另取探测行。
  ret = ProcessOp(dpp, "ListUserBuckets", &params);

  // 执行失败跳过结果转移和游标更新。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In ListUserBuckets failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  /* need_stats: stats are already part of entries... In case they are maintained in
   * separate table , maybe use "Inner Join" with stats table for the query.
   */
  // 满页即推测还有下一页，未满时不会主动清除截断标志。
  if (params.op.bucket.list_entries.size() == max)
    *is_truncated = true;

  // 逐条转移桶记录，遇到排他上界提前结束。
  for (auto& entry : params.op.bucket.list_entries) {
    // 此处比较桶标记而非桶名，到界时撤销满页判断。
    if (!end_marker.empty() &&
        end_marker.compare(entry.bucket.marker) <= 0) {
      *is_truncated = false;
      break;
    }
    // 将范围内的条目移入调用者提供的集合。
    buckets->add(std::move(entry));
  }

  // 全库扫描还把结果参数中的属主交回调用方。
  if (query_str == "all") {
    // userID/OwnerID may have changed. Update it.
    owner = to_string(params.op.bucket.info.owner);
  }

out:
  return ret;
}

// 按更新类型选取列，预读用于保留未指定的字段及检查版本。
int DB::update_bucket(const DoutPrefixProvider *dpp, const std::string& query_str,
    RGWBucketInfo& info,
    bool exclusive,
    const rgw_owner* powner,
    map<std::string, bufferlist>* pattrs,
    ceph::real_time* pmtime,
    RGWObjVersionTracker* pobjv)
{
  int ret = 0;
  DBOpParams params = {};
  obj_version bucket_version;
  RGWBucketInfo orig_info;
  map<std::string, bufferlist> attrs;

  /* Check if the bucket already exists and return the old info, caller will have a use for it */
  orig_info.bucket.name = info.bucket.name;
  params.op.bucket.info.bucket.name = info.bucket.name;
  // 同时读取原配置、属性和版本，查不到桶时不尝试新建。
  ret = get_bucket_info(dpp, string("name"), "", orig_info, &attrs, nullptr,
      &bucket_version);

  if (ret) {
    ldpp_dout(dpp, 0)<<"Failed to read bucket info err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 排他模式遇到已有实例，返回旧配置且不检查版本。
  if (!orig_info.bucket.bucket_id.empty() && exclusive) {
    /* already exists. Return the old info */

    info = std::move(orig_info);
    return ret;
  }

  /* Verify if the objv read_ver matches current bucket version */
  // 只有显式传入的跟踪器才参与比较。
  if (pobjv) {
    // 数字版本不同说明请求依据与预读不符，取消更新。
    if (pobjv->read_version.ver != bucket_version.ver) {
      ldpp_dout(dpp, 0)<<"Read version mismatch err:(" <<ret<<") " << dendl;
      ret = -ECANCELED;
      goto out;
    }
  } else {
    // 缺省跟踪器只接收写后版本。
    pobjv = &info.objv_tracker;
  }

  // 未提供新属性时沿用预读的整张属性表。
  if (!pattrs) {
    pattrs = &attrs;
  }

  // 另建更新参数，按桶名定位目标。
  InitializeParams(dpp, &params);

  params.op.bucket.info.bucket.name = info.bucket.name;
  params.op.bucket.bucket_attrs = *pattrs;

  // 指定新属主时覆盖，否则保留原属主。
  if (powner) {
    params.op.bucket.owner = to_string(*powner);
  } else {
    params.op.bucket.owner = to_string(orig_info.owner);
  }

  /* Update version & mtime */
  // 这里只递增并复制版本号，没有复制旧标签。
  params.op.bucket.bucket_version.ver = ++(bucket_version.ver);

  // 缺少修改时间时写入零时间。
  if (pmtime) {
    params.op.bucket.mtime = *pmtime;
  } else {
    params.op.bucket.mtime = ceph::real_time();
  }

  // 属性模式还会写属主、修改时间和版本号。
  if (query_str == "attrs") {
    params.op.query_str = "attrs";
  } else if (query_str == "owner") {
    /* Update only owner i.e, chown. 
     * Update creation_time too */
    // 转移属主时还用本次修改时间重设创建时间。
    params.op.query_str = "owner";
    params.op.bucket.info.creation_time = params.op.bucket.mtime;
  } else if (query_str == "info") {
    // 完整配置模式使用调用者提供的桶资料。
    params.op.query_str = "info";
    params.op.bucket.info = info;
  } else {
    // 拒绝未定义的更新范围，避免误用整行更新。
    ret = -1;
    ldpp_dout(dpp, 0)<<"In UpdateBucket Invalid query_str : " << query_str << dendl;
    goto out;
  }

  // 预读与更新分开执行，更新条件没有重验旧版本。
  ret = ProcessOp(dpp, "UpdateBucket", &params);

  // 失败不发布新版本给跟踪器。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In UpdateBucket failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 成功后读写两端都指向本次更新的版本。
  if (pobjv) {
    pobjv->read_version = params.op.bucket.bucket_version;
    pobjv->write_version = params.op.bucket.bucket_version;
  }

out:
  return ret;
}

/**
 * Get ordered listing of the objects in a bucket.
 *
 * max_p: maximum number of results to return
 * bucket: bucket to list contents of
 * prefix: only return results that match this prefix
 * delim: do not include results that match this string.
 *     Any skipped results will have the matching portion of their name
 *     inserted in common_prefixes with a "true" mark.
 * marker: if filled in, begin the listing with this object.
 * end_marker: if filled in, end the listing with this object.
 * result: the objects are put in here.
 * common_prefixes: if delim is filled in, any matching prefixes are
 * placed here.
 * is_truncated: if number of objects in the bucket is bigger than
 * max, then truncated.
 */
// 先按名字和版本取候选行，再折叠历史版本和公共前缀。
int DB::Bucket::List::list_objects(const DoutPrefixProvider *dpp, int64_t max,
		           vector<rgw_bucket_dir_entry> *result,
		           map<string, bool> *common_prefixes, bool *is_truncated)
{
  int ret = 0;
  DB *store = target->get_store();
  int64_t count = 0;
  // 保存相邻行的名字，同名行按版本号降序到达。
  std::string prev_obj;

  DBOpParams db_params = {};
  // 用目标桶所属的库和桶资料选择对象表。
  store->InitializeParams(dpp, &db_params);

  db_params.op.bucket.info = target->get_bucket_info(); 
  /* XXX: Handle whole marker? key -> name, instance, ns? */
  // 翻页只取名字作为含端点下界，实例和命名空间不参与续查。
  db_params.op.obj.min_marker = params.marker.name;
  db_params.op.obj.max_marker = params.end_marker.name;
  // 直接追加通配符，前缀中已有的 % 和 _ 也会按 LIKE 通配符解释。
  db_params.op.obj.prefix = params.prefix + "%";
  // 多取一行探测截断，上限在版本过滤和前缀合并之前生效。
  db_params.op.list_max_count = max + 1; /* +1 for next_marker */

  // 查询对象行，不扫描存放尾块的数据表。
  ret = store->ProcessOp(dpp, "ListBucketObjects", &db_params);

  // 查询失败不生成本页结果。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In ListBucketObjects failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 逐行消费已排序的候选集，被过滤的行不会触发补查。
  for (auto& entry : db_params.op.obj.list_entries) {

    // 普通列表每个名字最多保留首个可见版本。
    if (!params.list_versions) {
      // 记住删除标记的名字，使紧随其后的同名旧版本也被跳过。
      if (entry.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) {
        prev_obj = entry.key.name;
        // skip all non-current entries and delete_marker
        continue;
      }
      // 同名行已由前面的版本或删除标记决定可见性。
      if (entry.key.name == prev_obj) {
        // non current versions..skip the entry
        continue;
      }
      // 普通列表把保留项标为当前版本。
      entry.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
    } else {
      // 版本列表保留删除标记，每组首行标为当前版本。
      if (entry.key.name != prev_obj) {
        // current version
        entry.flags |= rgw_bucket_dir_entry::FLAG_CURRENT;
      } else {
        // 后续同名行清除当前位并标为历史版本。
        entry.flags &= ~(rgw_bucket_dir_entry::FLAG_CURRENT);
        entry.flags |= rgw_bucket_dir_entry::FLAG_VER;
      }
    }

    // 在判断页容量前更新相邻行比较依据。
    prev_obj = entry.key.name;

    // 只有页满后再遇到通过版本筛选的行才在这里报告截断。
    if (count >= max) {
      *is_truncated = true;
      next_marker.name = entry.key.name;
      // 虽然交回了实例名，下一页仍从同名首行开始，版本列表可能重复。
      next_marker.instance = entry.key.instance;
      break;
    }

    // 指定分隔符时从请求前缀之后开始找下一层边界。
    if (!params.delim.empty()) {
    const std::string& objname = entry.key.name;
	const int delim_pos = objname.find(params.delim, params.prefix.size());
	  if (delim_pos >= 0) {
	    /* extract key -with trailing delimiter- for CommonPrefix */
            // 截取到分隔符末尾，作为公共前缀的去重键。
	    const std::string& prefix_key =
	      objname.substr(0, delim_pos + params.delim.length());

            // 只有提供前缀容器且首次遇到该前缀时才占一个名额。
	    if (common_prefixes &&
		common_prefixes->find(prefix_key) == common_prefixes->end()) {
          next_marker = prefix_key;
          (*common_prefixes)[prefix_key] = true;
          count++;
        }
        // 命中分隔符的行不再作为普通对象返回。
        continue;
      }
    }

    // 普通对象到达结束名字即停止，上界本身不输出。
    if (!params.end_marker.name.empty() &&
        params.end_marker.name.compare(entry.key.name) <= 0) {
      // should not include end_marker
      *is_truncated = false;
      break;
    }
    // 对象与公共前缀共用同一页计数。
    count++;
    result->push_back(std::move(entry));
  }
out:
  return ret;
}

// 把尾块身份拆到对象键和数据行两个参数组。
int DB::raw_obj::InitializeParamsfromRawObj(const DoutPrefixProvider *dpp,
                                            DBOpParams* params) {
  int ret = 0;

  // 无输出参数时无法交给后端绑定。
  if (!params)
    return -1;

  // 桶名选择操作集，名字、实例和内部标识关联同一批正文。
  params->op.bucket.info.bucket.name = bucket_name;
  params->op.obj.state.obj.key.name = obj_name;
  params->op.obj.state.obj.key.instance = obj_instance;
  params->op.obj.state.obj.key.ns = obj_ns;
  params->op.obj.obj_id = obj_id;

  // 普通写使用约定值 0.0，其余标识视作分段上传。
  if (multipart_part_str != "0.0") {
    params->op.obj.is_multipart = true;
  } else {
    params->op.obj.is_multipart = false;
  }

  // 上传分段标识与块号分开存放，一段可含多块。
  params->op.obj_data.multipart_part_str = multipart_part_str;
  params->op.obj_data.part_num = part_num;

  return ret;
}

// 为元数据操作装入桶、逻辑对象键及内部数据标识。
int DB::Object::InitializeParamsfromObject(const DoutPrefixProvider *dpp,
                                           DBOpParams* params) {
  int ret = 0;
  string bucket = bucket_info.bucket.name;

  // 拒绝空参数包，避免只初始化部分定位字段。
  if (!params)
    return -1;

  // 对象键保留实例和命名空间，内部标识另传。
  params->op.bucket.info.bucket.name = bucket;
  params->op.obj.state.obj = obj;
  params->op.obj.obj_id = obj_id;

  return ret;
}

// 根据请求中的对象键点查，并把无结果转换成不存在。
int DB::Object::get_object_impl(const DoutPrefixProvider *dpp, DBOpParams& params) {
  int ret = 0;

  // 已指定名字时保留调用者选中的版本，不再从目标覆盖。
  if (params.op.obj.state.obj.key.name.empty()) {
    /* Initialize */
    // 空请求先取得公共表名，再补齐目标键。
    store->InitializeParams(dpp, &params);
    InitializeParamsfromObject(dpp, &params);
  }

  // 读取对象行，由后端回填存在位及属性。
  ret = store->ProcessOp(dpp, "GetObject", &params);

  /* pick one field check if object exists */
  // 语句成功不等于命中，未置存在位时返回未找到。
  if (!ret && !params.op.obj.state.exists) {
    ldpp_dout(dpp, 0)<<"Object(bucket:" << bucket_info.bucket.name << ", Object:"<< obj.key.name << ") doesn't exist" << dendl;
    ret = -ENOENT;
  }

  return ret;
}

// 读取整张对象键值表，修改单键后整体写回。
int DB::Object::obj_omap_set_val_by_key(const DoutPrefixProvider *dpp,
                                        const std::string& key, bufferlist& val,
                                        bool must_exist) {
  int ret = 0;

  DBOpParams params = {};

  // 不论 must_exist 取值都要先取得对象，失败不创建新行。
  ret = get_object_impl(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  // 覆盖已有键或新增键，保留其余预读内容。
  params.op.obj.omap[key] = val;
  // 选择仅更新键值表与修改时间的语句。
  params.op.query_str = "omap";
  params.op.obj.state.mtime = real_clock::now();

  // 写回时没有比较预读版本，并发修改可能互相覆盖。
  ret = store->ProcessOp(dpp, "UpdateObject", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In UpdateObject failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 按当前对象取键值子集，独立的 oid 参数未参与查找。
int DB::Object::obj_omap_get_vals_by_keys(const DoutPrefixProvider *dpp,
                                          const std::string& oid,
                                          const std::set<std::string>& keys,
                                          std::map<std::string, bufferlist>* vals)
{
  int ret = 0;
  DBOpParams params = {};
  std::map<std::string, bufferlist> omap;

  // 必须有可写结果容器。
  if (!vals)
    return -1;

  // 读取失败时不改动调用者已有的键值对。
  ret = get_object_impl(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  // 在本地副本上按键取值，缺失键会得到空缓冲区。
  omap = params.op.obj.omap;

  // 逐个覆盖请求的键，其他输出键保持原状。
  for (const auto& k :  keys) {
    (*vals)[k] = omap[k];
  }

out:
  return ret;
}

// 把上传段描述追加到对象行已有的分段清单。
int DB::Object::add_mp_part(const DoutPrefixProvider *dpp,
                            RGWUploadPartInfo info) {
  int ret = 0;

  DBOpParams params = {};

  // 先读原清单，读取失败就放弃追加。
  ret = get_object_impl(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  // 按到达顺序追加，此处不按段号去重。
  params.op.obj.mp_parts.push_back(info);
  // 限定更新范围为分段清单和修改时间。
  params.op.query_str = "mp";
  params.op.obj.state.mtime = real_clock::now();

  // 整份清单写回失败时直接返回，不重放追加。
  ret = store->ProcessOp(dpp, "UpdateObject", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In UpdateObject failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 读取对象行中的上传段描述，不取各段正文。
int DB::Object::get_mp_parts_list(const DoutPrefixProvider *dpp,
                                  std::list<RGWUploadPartInfo>& info)
{
  int ret = 0;
  DBOpParams params = {};
  std::map<std::string, bufferlist> omap;

  // 查找失败时保留调用者已有清单。
  ret = get_object_impl(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  // 成功后整表替换输出。
  info = params.op.obj.mp_parts;

out:
  return ret;
}

/* Taken from rgw_rados.cc */
// 为新版本生成可放入原始键的随机实例名。
void DB::gen_rand_obj_instance_name(rgw_obj_key *target_key)
{
#define OBJ_INSTANCE_LEN 32
  // 额外留一个字节容纳字符串终止符。
  char buf[OBJ_INSTANCE_LEN + 1];

  gen_rand_alphanumeric_no_underscore(cct, buf, OBJ_INSTANCE_LEN); /* don't want it to get url escaped,
                                                                      no underscore for instance name due to the way we encode the raw keys */

  // 只改实例字段，保留对象名和命名空间。
  target_key->set_instance(buf);
}

// 取回当前对象的完整键值映射。
int DB::Object::obj_omap_get_all(const DoutPrefixProvider *dpp,
                                 std::map<std::string, bufferlist> *m)
{
  int ret = 0;
  DBOpParams params = {};
  std::map<std::string, bufferlist> omap;

  // 输出为空时不发起查询。
  if (!m)
    return -1;

  // 查不到对象时不把旧输出清成空表。
  ret = get_object_impl(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  // 查询成功后用完整结果替换原映射。
  (*m) = params.op.obj.omap;

out:
  return ret;
}

// 对读出的键值表在内存中按键分页。
int DB::Object::obj_omap_get_vals(const DoutPrefixProvider *dpp,
                                  const std::string& marker,
                                  uint64_t max_count,
                                  std::map<std::string, bufferlist> *m, bool* pmore)
{
  int ret = 0;
  DBOpParams params = {};
  std::map<std::string, bufferlist> omap;
  map<string, bufferlist>::iterator iter;
  uint64_t count = 0;

  // 没有结果容器时直接返回参数错误。
  if (!m)
    return -1;

  // 先读完整对象，分页上限不会限制数据库读取量。
  ret = get_object_impl(dpp, params);

  if (ret) {
    ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  omap = params.op.obj.omap;

  // 按映射键序从头扫描，直到发现超出页容量的键。
  for (iter = omap.begin(); iter != omap.end(); ++iter) {

    // 跳过严格小于起点的键，起点本身可返回。
    if (iter->first < marker)
      continue;

    // 多遇到一项才写真，调用者需事先初始化更多标志。
    if ((++count) > max_count) {
      *pmore = true;
      break;
    }

    // 将页内键值合并进输出，不清除原有其他键。
    (*m)[iter->first] = iter->second;
  }

out:
  return ret;
}

// 在已选定版本的属性副本上先删后加，再整体写回。
int DB::Object::set_attrs(const DoutPrefixProvider *dpp,
                          map<string, bufferlist>& setattrs,
                          map<string, bufferlist>* rmattrs)
{
  int ret = 0;

  DBOpParams params = {};
  rgw::sal::Attrs *attrs;
  map<string, bufferlist>::iterator iter;
  RGWObjState* state;

  // 先填库和对象定位信息，再读取可能解析到具体实例的状态。
  store->InitializeParams(dpp, &params);
  InitializeParamsfromObject(dpp, &params);
  ret = get_state(dpp, &state, true);

  // 此判断在出错时仍解引用状态，但部分失败路径并不回填指针。
  if (ret && !state->exists) {
    ldpp_dout(dpp, 0) <<"get_state failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  /* For now lets keep it simple..rmattrs & setattrs ..
   * XXX: Check rgw_rados::set_attrs
   */
  // 用读出的具体版本替换请求键，保留原有修改时间。
  params.op.obj.state = *state;
  attrs = &params.op.obj.state.attrset;
  // 删除集合可省略，只按键名移除旧值。
  if (rmattrs) {
    for (iter = rmattrs->begin(); iter != rmattrs->end(); ++iter) {
      (*attrs).erase(iter->first);
    }
  }
  // 新属性最后覆盖，同名键同时出现时以设置值为准。
  for (iter = setattrs.begin(); iter != setattrs.end(); ++iter) {
    (*attrs)[iter->first] = iter->second;
  }

  // 选择属性列更新，避免重写头部正文。
  params.op.query_str = "attrs";
  /* As per https://docs.aws.amazon.com/AmazonS3/latest/userguide/UsingMetadata.html, 
   * the only way for users to modify object metadata is to make a copy of the object and
   * set the metadata.
   * Hence do not update mtime for any other attr changes */

  // 失败直接返回，未对并发属性修改做版本重验。
  ret = store->ProcessOp(dpp, "UpdateObject", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In UpdateObject failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 修改对象记录中的放置规则与存储类别，不搬移尾块。
int DB::Object::transition(const DoutPrefixProvider *dpp,
                           const rgw_placement_rule& rule,
                           const real_time& mtime,
                           uint64_t olh_epoch)
{
  int ret = 0;

  DBOpParams params = {};
  map<string, bufferlist> *attrset;

  // 为指定对象实例准备点查参数。
  store->InitializeParams(dpp, &params);
  InitializeParamsfromObject(dpp, &params);

  // 读出完整旧行，后面使用整行元数据更新。
  ret = store->ProcessOp(dpp, "GetObject", &params);

  // 后端报错时不得用空状态覆盖旧记录。
  if (ret) {
    ldpp_dout(dpp, 0) <<"In GetObject failed err:(" <<ret<<")" << dendl;
    goto out;
  }

  /* pick one field check if object exists */
  // 查询成功但行不存在也停止，返回负一。
  if (!params.op.obj.state.exists) {
    ldpp_dout(dpp, 0)<<"Object(bucket:" << bucket_info.bucket.name << ", Object:"<< obj.key.name << ") doesn't exist" << dendl;
    return -1;
  }

  // 使用当前时钟刷新修改时间，未采用传入的 mtime。
  params.op.query_str = "meta";
  params.op.obj.state.mtime = real_clock::now();
  params.op.obj.storage_class = rule.storage_class;
  attrset = &params.op.obj.state.attrset;
  // 新类别非空才同步扩展属性，否则旧属性仍保留。
  if (!rule.storage_class.empty()) {
    bufferlist bl;
    bl.append(rule.storage_class);
    (*attrset)[RGW_ATTR_STORAGE_CLASS] = bl;
  }
  // 将传入的逻辑头代次带入更新参数。
  params.op.obj.versioned_epoch = olh_epoch; // XXX: not sure if needed

  /* Unlike Rados, in dbstore for now, both head and tail objects
   * refer to same storage class
   */
  // 头部与尾部的放置规则都指向新策略。
  params.op.obj.head_placement_rule = rule;
  params.op.obj.tail_placement.placement_rule = rule;

  // 提交元数据变化并向上返回数据库状态。
  ret = store->ProcessOp(dpp, "UpdateObject", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In UpdateObject failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 从后端返回的数据缓冲区按字节偏移截取正文。
int DB::raw_obj::read(const DoutPrefixProvider *dpp, int64_t ofs,
                      uint64_t len, bufferlist& bl)
{
  int ret = 0;
  DBOpParams params = {};

  // 组合公共表名与当前尾块的对象身份。
  db->InitializeParams(dpp, &params);
  InitializeParamsfromRawObj(dpp, &params);

  // 查询按对象标识取有序数据行，SQL 没有按块号筛选。
  ret = db->ProcessOp(dpp, "GetObjectData", &params);

  // 后端错误直接传递，不尝试从空缓冲区复制。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In GetObjectData failed err:(" <<ret<<")" << dendl;
    return ret;
  }

  /* Verify if its valid obj */
  // 用零长度判定未找到，因此无法区分空块与无行。
  if (!params.op.obj_data.size) {
    ret = -ENOENT;
    ldpp_dout(dpp, 0)<<"In GetObjectData failed err:(" <<ret<<")" << dendl;
    return ret;
  }

  // SQLite 逐行解码到同一结果字段，这里没有按各行的 Offset 重新拼装。
  bufferlist& read_bl = params.op.obj_data.data;

  unsigned copy_len;
  // 偏移须落在返回缓冲区内，这里直接做无符号减法。
  copy_len = std::min((uint64_t)read_bl.length() - ofs, len);
  // 从缓冲区起点偏移后复制，返回输出缓冲区的总长度。
  read_bl.begin(ofs).copy(copy_len, bl);
  return bl.length();
}

// 将输入缓冲区的一段写成独立数据行，成功返回实际字节数。
int DB::raw_obj::write(const DoutPrefixProvider *dpp, int64_t ofs, int64_t write_ofs,
                       uint64_t len, bufferlist& bl)
{
  int ret = 0;
  DBOpParams params = {};

  // 由桶、对象实例、内部标识和分段信息确定本次写入位置。
  db->InitializeParams(dpp, &params);
  InitializeParamsfromRawObj(dpp, &params);

  /* XXX: Check for chunk_size ?? */
  // 记录对象内偏移，下面的 write_ofs 则相对本次输入缓冲区。
  params.op.obj_data.offset = ofs;
  // 最后一块只取输入剩余字节，避免按整块长度越界复制。
  unsigned write_len = std::min((uint64_t)bl.length() - write_ofs, len);
  bl.begin(write_ofs).copy(write_len, params.op.obj_data.data);
  // 以实际复制长度记账，并为回收判断记录数据行时间。
  params.op.obj_data.size = params.op.obj_data.data.length();
  params.op.obj.state.mtime = real_clock::now();

  // 仅写尾块表，此时新对象名还没有通过这一步进入列表。
  ret = db->ProcessOp(dpp, "PutObjectData", &params);

  // 失败返回后端错误，外层据此停止后续分块。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In PutObjectData failed err:(" <<ret<<")" << dendl;
    return ret;
  }

  // 让调用者按实际消耗量推进两个偏移。
  return write_len;
}

// 按版本号从大到小读取同名对象候选。
int DB::Object::list_versioned_objects(const DoutPrefixProvider *dpp,
                                       std::list<rgw_bucket_dir_entry>& list_entries) {
  int ret = 0;
  store = get_store();
  DBOpParams db_params = {};

  // 只用目标桶和对象名限定版本集合。
  store->InitializeParams(dpp, &db_params);
  InitializeParamsfromObject(dpp, &db_params);

  // 一次最多取二十条，选当前版本只需检查首行。
  db_params.op.list_max_count = MAX_VERSIONED_OBJECTS;

  // 查询失败不会用空结果覆盖传入列表。
  ret = store->ProcessOp(dpp, "ListVersionedObjects", &db_params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In ListVersionedObjects failed err:(" <<ret<<") " << dendl;
  } else {
    // 保留数据库顺序，供读和删除路径判断最新标记。
    list_entries = db_params.op.obj.list_entries;
  }

  return ret;
}

// 由实例是否为空决定点查或选取最新版本，未按 follow_olh 分支。
int DB::Object::get_obj_state(const DoutPrefixProvider *dpp,
                              const RGWBucketInfo& bucket_info, const rgw_obj& obj,
                              bool follow_olh, RGWObjState** state)
{
  int ret = 0;

  DBOpParams params = {};
  RGWObjState* s;

  // 显式实例包括字符串 null，都直接查对应对象行。
  if (!obj.key.instance.empty()) {
    /* Versionid provided. Fetch the object */
    // 空参数包会从当前对象补入键。
    ret = get_object_impl(dpp, params);

    // 点查未命中仍会回填状态，其他错误直接退出。
    if (ret && ret != -ENOENT) {
      ldpp_dout(dpp, 0) <<"get_object_impl failed err:(" <<ret<<")" << dendl;
      goto out;
    }
  } else {
    /* Instance is empty. May or may not be versioned object.
     * List all the versions and read the most recent entry */
    // 未指定实例时先取得同名版本候选。
    ret = list_versioned_objects(dpp, params.op.obj.list_entries);

    // 这里仅检查列表，查询错误伴随空列表时会被改成未找到。
    if (params.op.obj.list_entries.size() != 0) {
       /* Ensure its not a delete marker */
      auto& ent = params.op.obj.list_entries.front();
      // 最新项为删除标记就隐藏整个名字，不向后寻找旧正文。
      if (ent.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) {
        ret = -ENOENT;
        goto out;
      }
      // 重新装入目标上下文，再用首行键锁定要读取的实例。
      store->InitializeParams(dpp, &params);
      InitializeParamsfromObject(dpp, &params);
      params.op.obj.state.obj.key = ent.key;
    
      // 列举和点查之间版本可能被移除，第二次查询仍可能失败。
      ret = get_object_impl(dpp, params);

      if (ret) {
        ldpp_dout(dpp, 0) <<"get_object_impl of versioned object failed err:(" <<ret<<")" << dendl;
        goto out;
      }
    } else {
      // 空列表直接退出，尚未给调用者设置状态指针。
      ret = -ENOENT;
      return ret;
    }
  }

  s = &params.op.obj.state;
  /* XXX: For now use state->shadow_obj to store ObjectID string */
  // 借用影子对象字段传递关联尾块的内部标识。
  s->shadow_obj = params.op.obj.obj_id;

  // 复制进对象成员再交回指针，避免指向局部参数包。
  *state = &obj_state;
  **state = *s;

out:
  return ret;

}

// 将当前桶与对象键交给版本解析路径。
int DB::Object::get_state(const DoutPrefixProvider *dpp, RGWObjState** pstate, bool follow_olh)
{
  return get_obj_state(dpp, bucket_info, obj, follow_olh, pstate);
}

// 读取指定属性，区分对象缺失与属性缺失。
int DB::Object::Read::get_attr(const DoutPrefixProvider *dpp, const char *name, bufferlist& dest)
{
  RGWObjState* state;
  // 先解析对象版本，出错时不访问输出指针。
  int r = source->get_state(dpp, &state, true);
  if (r < 0)
    return r;
  // 没有有效对象返回未找到。
  if (!state->exists)
    return -ENOENT;
  // 对象存在但没有该属性时返回无数据。
  if (!state->get_attr(name, dest))
    return -ENODATA;

  return 0;
}

// 解析读目标、传出属性并检查实体标签条件。
int DB::Object::Read::prepare(const DoutPrefixProvider *dpp)
{
  DB *store = source->get_store();
  CephContext *cct = store->ctx();

  bufferlist etag;

  map<string, bufferlist>::iterator iter;

  RGWObjState* astate;

  // 先确认对象状态有效，失败时不再检查读取条件。
  int r = source->get_state(dpp, &astate, true);
  if (r < 0)
    return r;

  // 未置存在位时拒绝继续读取正文。
  if (!astate->exists) {
    return -ENOENT;
  }

  // 保存解析出的实例与数据标识，后续尾读用后者关联正文。
  state.obj = astate->obj;
  source->obj_id = astate->shadow_obj;

  // 请求方可取回实际命中的对象键。
  if (params.target_obj) {
    *params.target_obj = state.obj;
  }
  // 属性在条件判断之前就已复制到可选输出。
  if (params.attrs) {
    *params.attrs = astate->attrset;
    if (cct->_conf->subsys.should_gather<ceph_subsys_rgw, 20>()) {
      for (iter = params.attrs->begin(); iter != params.attrs->end(); ++iter) {
        ldpp_dout(dpp, 20) << "Read xattr rgw_rados: " << iter->first << dendl;
      }
    }
  }

  // 只有带条件的请求才再次读取实体标签。
  if (conds.if_match || conds.if_nomatch) {
    // 通配条件也先取标签，获取失败会直接返回。
    r = get_attr(dpp, RGW_ATTR_ETAG, etag);
    if (r < 0)
      return r;

    // 去掉请求中的引号后再检查必须匹配的条件。
    if (conds.if_match) {
      string if_match_str = rgw_string_unquote(conds.if_match);
      // 星号跳过值比较，前面的标签读取仍须成功。
      if (if_match_str.compare("*") != 0) {
        ldpp_dout(dpp, 10) << "ETag: " << string(etag.c_str(), etag.length()) << " " << " If-Match: " << if_match_str << dendl;
        // 按已存标签长度比较请求前段，不符则前置条件失败。
        if (if_match_str.compare(0, etag.length(), etag.c_str(), etag.length()) != 0) {
          return -ERR_PRECONDITION_FAILED;
        }
      } else {
        ldpp_dout(dpp, 10) << "If-Match: " << if_match_str << dendl;
      }
    }

    // 排除条件命中时通知上层无需传送正文。
    if (conds.if_nomatch) {
      string if_nomatch_str = rgw_string_unquote(conds.if_nomatch);
      // 星号排除任一已找到的对象。
      if (if_nomatch_str.compare("*") == 0) {
        ldpp_dout(dpp, 10) << "If-NoMatch: " << if_nomatch_str << dendl;
        return -ERR_NOT_MODIFIED;
      }
      ldpp_dout(dpp, 10) << "ETag: " << string(etag.c_str(), etag.length()) << " " << " If-NoMatch: " << if_nomatch_str << dendl;
      // 同样按已存标签长度比较，相等返回未修改。
      if (if_nomatch_str.compare(0, etag.length(), etag.c_str(), etag.length()) == 0) {
        return -ERR_NOT_MODIFIED;
      }
    }
  }

  // 条件通过后才按需返回对象字节数和修改时间。
  if (params.obj_size)
    *params.obj_size = astate->size;
  if (params.lastmod)
    *params.lastmod = astate->mtime;

  return 0;
}

// 将后缀或开放范围换算为包含末字节的闭区间。
int DB::Object::Read::range_to_ofs(uint64_t obj_size, int64_t &ofs, int64_t &end)
{
  // 负起点表示从末尾倒数，后缀过长则退到首字节。
  if (ofs < 0) {
    ofs += obj_size;
    if (ofs < 0)
      ofs = 0;
    end = obj_size - 1;
  } else if (end < 0) {
    // 缺省终点取最后一个字节。
    end = obj_size - 1;
  }

  // 空对象跳过越界检查，非空对象才有有效字节下标。
  if (obj_size > 0) {
    // 起点已经越过末字节时整个范围无效。
    if (ofs >= (off_t)obj_size) {
      return -ERANGE;
    }
    // 仅终点越界时缩短读取范围。
    if (end >= (off_t)obj_size) {
      end = obj_size - 1;
    }
  }
  return 0;
}

// 单次读取从内联头部或尾部取数，返回缓冲区长度。
int DB::Object::Read::read(int64_t ofs, int64_t end, bufferlist& bl, const DoutPrefixProvider *dpp)
{
  DB *store = source->get_store();

  // 尾读沿用传入的对象偏移，未减去头部长度。
  uint64_t read_ofs = ofs;
  uint64_t len, read_len;

  bufferlist read_bl;
  uint64_t max_chunk_size = store->get_max_chunk_size();

  RGWObjState* astate;
  // 再取状态以获得当前大小和头部数据。
  int r = source->get_state(dpp, &astate, true);
  if (r < 0)
    return r;

  // 空状态或对象不存在时不访问正文。
  if (!astate || !astate->exists) {
    return -ENOENT;
  }

  // 空对象单独设终点，其余对象将过大的终点截到末字节。
  if (astate->size == 0) {
    end = 0;
  } else if (end >= (int64_t)astate->size) {
    end = astate->size - 1;
  }

  // 负终点按零长度处理，正常范围两端都计入长度。
  if (end < 0)
    len = 0;
  else
    len = end - ofs + 1;


  // 一次请求的计划长度不超过块上限。
  if (len > max_chunk_size) {
    len = max_chunk_size;
  }

  // 按实际内联长度判断起点所在区域。
  int head_data_size = astate->data.length();
  bool reading_from_head = (ofs < head_data_size);

  if (reading_from_head) {
    // 从零开始且头部足够时直接返回整个头部，可能超过请求长度。
    if (!ofs && astate->data.length() >= len) {
      bl = astate->data;
      return bl.length();
    }

    // 从头部中间读取只复制可用片段，本次不继续拼接尾块。
    if (ofs < astate->data.length()) {
      unsigned copy_len = std::min((uint64_t)head_data_size - ofs, len);
      astate->data.begin(ofs).copy(copy_len, bl);
      return bl.length();
    }
  }

  /* tail object */
  // 按对象绝对偏移算块号，查询模板仍按整组数据定位。
  int part_num = (ofs / max_chunk_size);
  /* XXX: Handle multipart_str */
  // 结合已解析的版本和准备阶段取得的内部标识构造尾读请求。
  raw_obj read_obj(store, source->get_bucket_info().bucket.name, astate->obj.key.name, 
      astate->obj.key.instance, astate->obj.key.ns, source->obj_id, "0.0", part_num);

  read_len = len;

  ldpp_dout(dpp, 20) << "dbstore->read obj-ofs=" << ofs << " read_ofs=" << read_ofs << " read_len=" << read_len << dendl;

  // read from non head object
  // 将原偏移传给缓冲区切片，失败直接向上传递。
  r = read_obj.read(dpp, read_ofs, read_len, bl);

  if (r < 0) {
    return r;
  }

  return bl.length();
}

// 将通用回调的上下文转换为本次同步读取的信息。
static int _get_obj_iterate_cb(const DoutPrefixProvider *dpp,
    const DB::raw_obj& read_obj, off_t obj_ofs,
    off_t len, bool is_head_obj,
    RGWObjState* astate, void *arg)
{
  struct db_get_obj_data* d = static_cast<struct db_get_obj_data*>(arg);
  // 通过上下文中的数据库实例继续向客户端交付。
  return d->store->get_obj_iterate_cb(dpp, read_obj, obj_ofs, len,
      is_head_obj, astate, arg);
}

// 取出头部或尾部缓冲区，再分段调用客户端回调。
int DB::get_obj_iterate_cb(const DoutPrefixProvider *dpp,
    const raw_obj& read_obj, off_t obj_ofs,
    off_t len, bool is_head_obj,
    RGWObjState* astate, void *arg)
{
  struct db_get_obj_data* d = static_cast<struct db_get_obj_data*>(arg);
  bufferlist bl;
  int r = 0;

  // 内联数据已经随状态读出，无需第二次访问数据库。
  if (is_head_obj) {
    bl = astate->data;
  } else {
    // read from non head object
    // 复制原始对象描述以调用非只读接口。
    raw_obj robj = read_obj;
    /* read entire data. So pass offset as '0' & len as '-1' */
    // 从零读取，负一转换为无符号长度上限。
    r = robj.read(dpp, 0, -1, bl);

    // 无进展或出错都立即结束本次回调。
    if (r <= 0) {
      return r;
    }
  }

  unsigned read_ofs = 0, read_len = 0;
  // 从缓冲区首字节开始遍历，这里没有用 obj_ofs 跳过前缀。
  while (read_ofs < bl.length()) {
    // len 限制每轮交付量，循环本身仍以整个缓冲区为界。
    unsigned chunk_len = std::min((uint64_t)bl.length() - read_ofs, (uint64_t)len);
    // 同步交给客户端，偏移相对当前缓冲区。
    r = d->client_cb->handle_data(bl, read_ofs, chunk_len);
    // 客户端报错立即退出，已交付片段不会撤回。
    if (r < 0)
      return r;
    // 成功后累计本次读取量并推进缓冲区游标。
    read_ofs += chunk_len;
    read_len += chunk_len;
    ldpp_dout(dpp, 20) << "dbstore->get_obj_iterate_cb  obj-ofs=" << obj_ofs << " len=" << len <<  " chunk_len = " << chunk_len << " read_len = " << read_len << dendl;
  }


  // 整个缓冲区交付后才更新跨回调的累计偏移。
  d->offset += read_len;

  return read_len;
}

// 用栈上上下文把一次范围遍历连接到客户端回调。
int DB::Object::Read::iterate(const DoutPrefixProvider *dpp, int64_t ofs, int64_t end, RGWGetDataCB *cb)
{
  DB *store = source->get_store();
  const uint64_t chunk_size = store->get_max_chunk_size();

  // 借用回调直到同步遍历返回，不移交所有权。
  db_get_obj_data data(store, cb, ofs);

  // 传入准备阶段的键，但遍历会重新查状态，未锁定先前读到的版本。
  int r = source->iterate_obj(dpp, source->get_bucket_info(), state.obj,
      ofs, end, chunk_size, _get_obj_iterate_cb, &data);
  // 只向上返回错误，成功字节数在内部驱动迭代。
  if (r < 0) {
    ldpp_dout(dpp, 0) << "iterate_obj() failed with " << r << dendl;
    return r;
  }

  return 0;
}

// 按客户端回调报告的字节数推进对象读取位置。
int DB::Object::iterate_obj(const DoutPrefixProvider *dpp,
    const RGWBucketInfo& bucket_info, const rgw_obj& obj,
    off_t ofs, off_t end, uint64_t max_chunk_size,
    iterate_obj_cb cb, void *arg)
{
  DB *store = get_store();
  uint64_t len;
  RGWObjState* astate;

  // 重新解析对象，查找失败或不存在时不触发回调。
  int r = get_state(dpp, &astate, true);
  if (r < 0) {
    return r;
  }

  if (!astate->exists) {
    return -ENOENT;
  }

  // 将闭区间换成剩余字节数，负终点不安排正常范围。
  if (end < 0)
    len = 0;
  else
    len = end - ofs + 1;

  /* XXX: Will it really help to store all parts info in astate like manifest in Rados? */
  int part_num = 0;
  int head_data_size = astate->data.length();

  // 起点必须同时在请求范围和对象大小之内。
  while (ofs <= end && (uint64_t)ofs < astate->size) {
    // 每轮重算块号和计划交付上限。
    part_num = (ofs / max_chunk_size);
    uint64_t read_len = std::min(len, max_chunk_size);

    /* XXX: Handle multipart_str */
    // 实例取自本轮状态，内部标识仍来自 prepare，两次查询之间可能发生覆盖。
    raw_obj read_obj(store, get_bucket_info().bucket.name, astate->obj.key.name, 
        astate->obj.key.instance, astate->obj.key.ns, obj_id, "0.0", part_num);
    // 由实际头部长度决定回调能否直接用状态中的数据。
    bool reading_from_head = (ofs < head_data_size);

    // 同步回调返回本轮实际交付量。
    r = cb(dpp, read_obj, ofs, read_len, reading_from_head, astate, arg);
    // 零表示不能再推进，负值把错误带回读取入口。
    if (r <= 0) {
      return r;
    }
    /* r refers to chunk_len (no. of bytes) handled in cb */
    // 按实际返回量扣减，未检查其是否超过剩余长度。
    len -= r;
    ofs += r;
  }

  return 0;
}

// 为一次写入确定数据标识，让先写的尾块与稍后写的对象行能关联。
int DB::Object::Write::prepare(const DoutPrefixProvider* dpp)
{
  DB *store = target->get_store();

  int ret = -1;

  /* XXX: handle assume_noent */

  // 保存本次目标键，分块期间沿用同一个对象实例。
  obj_state.obj = target->obj;
 
  // 已提供内部标识时直接复用，避免拆散同一批数据。
  if (target->obj_id.empty()) {
    // 真实版本实例可以直接标识该版正文。
    if (!target->obj.key.instance.empty() && (target->obj.key.instance != "null")) {
      /* versioned object. Set obj_id same as versionID/instance */
      target->obj_id = target->obj.key.instance;
    } else {
      // generate obj_id
      char buf[33];
      // 空实例或 null 另取随机标识，使同名覆盖可区分新旧尾块。
      gen_rand_alphanumeric(store->ctx(), buf, sizeof(buf) - 1);
      target->obj_id = buf;
    }
  }

  ret = 0;
  return ret;
}

/* writes tail objects */
// 接收上层积累或刷新出的尾部数据，逐块写入数据表。
int DB::Object::Write::write_data(const DoutPrefixProvider* dpp,
                               bufferlist& data, uint64_t ofs) {
  DB *store = target->get_store();
  /* tail objects */
  /* XXX: Split into parts each of max_chunk_size. But later make tail
   * object chunk size limit to sqlite blob limit */
  int part_num = 0;

  // 取得每次写入的字节上限，用于计算块号和切片。
  uint64_t max_chunk_size = store->get_max_chunk_size();

  /* tail_obj ofs should be greater than max_head_size */
  // 普通对象由 SAL 单独缓存头部，上传分段不受这个起点限制。
  if (mp_part_str == "0.0")  { // ensure not multipart meta object
    // 首个尾字节的偏移可以等于头部上限，落在头部内才报错。
    if (ofs < store->get_max_head_size()) {
      return -1;
    }
  }
  
  // end 是本次缓冲区总字节数，write_ofs 从缓冲区开头计。
  uint64_t end = data.length();
  uint64_t write_ofs = 0;
  /* as we are writing max_chunk_size at a time in sal_dbstore DBAtomicWriter::process(),
   * maybe this while loop is not needed
   */
  // 每轮消耗一个切片，直至本次输入全部交给后端。
  while (write_ofs < end) {
    // 用对象偏移算块号，原始写入还会按缓冲区剩余量缩短末块。
    part_num = (ofs / max_chunk_size);
    uint64_t len = std::min(end, max_chunk_size);

    /* XXX: Handle multipart_str */
    // 数据行同时携带逻辑键、内部标识、上传段标识和块号。
    raw_obj write_obj(store, target->get_bucket_info().bucket.name, obj_state.obj.key.name, 
        obj_state.obj.key.instance, obj_state.obj.key.ns, target->obj_id, mp_part_str, part_num);


    ldpp_dout(dpp, 20) << "dbstore->write obj-ofs=" << ofs << " write_len=" << len << dendl;

    // write into non head object
    // 对象偏移用于记录位置，输入偏移用于从数据中取片。
    int r = write_obj.write(dpp, ofs, write_ofs, len, data); 
    // 中途失败立即返回，之前写好的尾块不会在这里回滚。
    if (r < 0) {
      return r;
    }
    /* r refers to chunk_len (no. of bytes) handled in raw_obj::write */
    len -= r;
    // 两个游标都按实际写入量前移。
    ofs += r;
    write_ofs += r;
  }

  return 0;
}

/* Write metadata & head object data */
// 将头部正文和目录所需字段组装成一条可供查询的对象记录。
int DB::Object::Write::_do_write_meta(const DoutPrefixProvider *dpp,
    uint64_t size, uint64_t accounted_size,
    map<string, bufferlist>& attrs,
    bool assume_noent, bool modify_tail)
{
  DB *store = target->get_store();

  RGWObjState* state = &obj_state;
  map<string, bufferlist> *attrset;
  DBOpParams params = {};
  int ret = 0;
  string etag;
  string content_type;
  bufferlist acl_bl;
  string storage_class;

  map<string, bufferlist>::iterator iter;

  // 先装入库表信息，再复制本次写入选定的对象键和内部标识。
  store->InitializeParams(dpp, &params);
  target->InitializeParamsfromObject(dpp, &params);

  // 从新请求状态开始构造属性集，没有预读旧对象行。
  obj_state = params.op.obj.state;

  // 未指定修改时间时取当前时间，同时作为默认保留期起点。
  if (real_clock::is_zero(meta.set_mtime)) {
    meta.set_mtime = real_clock::now();
  }

  attrset = &state->attrset;
  // 只有桶启用对象锁且有默认规则时才考虑补保留属性。
  if (target->bucket_info.obj_lock_enabled() && target->bucket_info.obj_lock.has_rule()) {
    // && meta.flags == PUT_OBJ_CREATE) {
    auto iter = attrs.find(RGW_ATTR_OBJECT_RETENTION);
    // 请求显式给出的保留设置优先于桶默认值。
    if (iter == attrs.end()) {
      // 按本次修改时间计算截止日期，并使用桶规则指定的模式。
      real_time lock_until_date = target->bucket_info.obj_lock.get_lock_until_date(meta.set_mtime);
      string mode = target->bucket_info.obj_lock.get_mode();
      RGWObjectRetention obj_retention(mode, lock_until_date);
      bufferlist bl;
      // 将默认保留信息编码进待写属性。
      obj_retention.encode(bl);
      (*attrset)[RGW_ATTR_OBJECT_RETENTION] = bl;
    }
  }

  // 固定对象行的修改时间，后续输出使用同一值。
  state->mtime = meta.set_mtime;

  // 普通写借用 DBAtomicWriter 的头部缓冲区，在本次同步调用中复制到对象行参数。
  if (meta.data) {
    /* if we want to overwrite the data, we also want to overwrite the
       xattrs, so just remove the object */
    params.op.obj.head_data = *meta.data;
  }

  // 可选移除列表先作用于当前属性集。
  if (meta.rmattrs) {
    // 逐个按名称删除，后续输入仍可重新写入同名属性。
    for (iter = meta.rmattrs->begin(); iter != meta.rmattrs->end(); ++iter) {
      const string& name = iter->first;
      (*attrset).erase(name.c_str());
    }
  }

  // 显式清单提供尾部存储类别和新的布局描述。
  if (meta.manifest) {
    storage_class = meta.manifest->get_tail_placement().placement_rule.storage_class;

    /* remove existing manifest attr */
    // 从调用者的属性表移除旧清单，防止后续合并覆盖新编码。
    iter = attrs.find(RGW_ATTR_MANIFEST);
    if (iter != attrs.end())
      attrs.erase(iter);

    bufferlist bl;
    // 将当前清单编码为扩展属性。
    encode(*meta.manifest, bl);
    (*attrset)[RGW_ATTR_MANIFEST] = bl;
  }

  // 遍历请求属性，并为目录查询单独提取实体标签。
  for (iter = attrs.begin(); iter != attrs.end(); ++iter) {
    const string& name = iter->first;
    bufferlist& bl = iter->second;

    // 空值不加入新属性集，整行替换时也不会自动保留旧行的同名属性。
    if (!bl.length())
      continue;

    // 非空值覆盖前面准备的同名属性。
    (*attrset)[name.c_str()] = bl;

    // 实体标签另存到对象行的独立列，供列表返回。
    if (name.compare(RGW_ATTR_ETAG) == 0) {
      etag = rgw_bl_str(bl);
      params.op.obj.etag = etag;
    } else if (name.compare(RGW_ATTR_CONTENT_TYPE) == 0) {
      // 内容类型和访问策略只存入局部变量，这里未赋给对应独立列。
      content_type = rgw_bl_str(bl);
    } else if (name.compare(RGW_ATTR_ACL) == 0) {
      acl_bl = bl;
    }
  }

  // 清单给出的非空类别最后覆盖同名存储类别属性。
  if (!storage_class.empty()) {
    bufferlist bl;
    bl.append(storage_class);
    (*attrset)[RGW_ATTR_STORAGE_CLASS] = bl;
  }

  // 将合并结果复制到执行参数，存在位此时只是待写状态。
  params.op.obj.state = *state ;
  params.op.obj.state.exists = true;
  // 两列都以字节计，DBAtomicWriter::complete 将两者都设为累计接收量。
  params.op.obj.state.size = size;
  params.op.obj.state.accounted_size = accounted_size;
  // 此处取桶属主，类别由写入方指定。
  params.op.obj.owner = to_string(target->get_bucket_info().owner);
  params.op.obj.category = meta.category;

  // 修改时间在数据库执行前已回填，不能用它判断写入成功。
  if (meta.mtime) {
    *meta.mtime = meta.set_mtime;
  }

  // 用与尾写相同的内部标识把对象行关联到本批数据。
  params.op.query_str = "meta";
  params.op.obj.obj_id = target->obj_id;

  /* Check if versioned */
  // 空实例与字符串 null 均不计作独立版本。
  bool is_versioned = !target->obj.key.instance.empty() && (target->obj.key.instance != "null");
  params.op.obj.is_versioned = is_versioned;

  // 只有带独立版本的主对象才在这里加版本标志。
  if (is_versioned && (params.op.obj.category == RGWObjCategory::Main)) {
    /* versioned object */
    params.op.obj.flags |= rgw_bucket_dir_entry::FLAG_VER;
  }
  // 此处未检查 SAL 传入的 if_match 和 if_nomatch，SQLite 按主键插入或替换。
  // 对象行写入后才有本次写入的列表候选，列桶还要筛选版本和删除标记。
  ret = store->ProcessOp(dpp, "PutObject", &params);
  // 写行失败不回滚尾块，只有无对象行引用且满足时间条件的尾块才进入回收范围。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In PutObject failed err:(" <<ret<<")" << dendl;
    goto out;
  }


out:
  if (ret < 0) {
    ldpp_dout(dpp, 0) << "ERROR: do_write_meta returned ret=" << ret << dendl;
  }

  // 成败都置真，DBAtomicWriter 仅在调用方提供输出指针时回传此值。
  meta.canceled = true;

  return ret;
}

// 将数据长度、计费长度和属性交给元数据写入路径。
int DB::Object::Write::write_meta(const DoutPrefixProvider *dpp, uint64_t size, uint64_t accounted_size,
    map<string, bufferlist>& attrs)
{
  bool assume_noent = false;
  /* handle assume_noent */
  // 当前实现只尝试一次，两个布尔参数未参与内部判断。
  int r = _do_write_meta(dpp, size, accounted_size, attrs, assume_noent, meta.modify_tail);
  return r;
}

// 按指定版本、桶版本状态及记录类别选择移除实例或写删除标记。
int DB::Object::Delete::delete_obj(const DoutPrefixProvider *dpp) {
  int ret = 0;
  DBOpParams del_params = {};
  // 分别取启用位和暂停位，后续优先判断暂停状态。
  bool versioning_enabled = ((params.versioning_status & BUCKET_VERSIONED) == BUCKET_VERSIONED); 
  bool versioning_suspended = ((params.versioning_status & BUCKET_VERSIONS_SUSPENDED) == BUCKET_VERSIONS_SUSPENDED); 
  bool regular_obj = true;
  // 保留请求中的原始实例，后端绑定时可能把空实例转为 null。
  std::string versionid = target->obj.key.instance;

  // 先点查请求键，未命中时还可能有其他版本。
  ret = target->get_object_impl(dpp, del_params);

  // 除未找到外的错误都不能当作可继续删除的依据。
  if (ret < 0 && ret != -ENOENT) {
    ldpp_dout(dpp, 0)<<"GetObject during delete failed err:(" <<ret<<")" << dendl;
    return ret;
  }

  // 只有主对象进入下面的版本化删除分支。
  regular_obj = (del_params.op.obj.category == RGWObjCategory::Main);
  if (!ret) {
    // 显式指定实例时直接移除该行，不追加删除标记。
    if (!versionid.empty()) {
      // version-id is provided
      ret = delete_obj_impl(dpp, del_params);
      return ret;
    } else { // version-id is empty..
      /*
       * case: bucket_versioned
       *    create_delete_marker;
       * case: bucket_suspended
       *    delete entry
       *    create delete marker with version-id null;
       * default:
       *   just delete the entry
       */
      // 暂停版本控制时先尝试移除原行，再写空版本删除标记。
      if (versioning_suspended && regular_obj) {
        ret = delete_obj_impl(dpp, del_params);
        // 前一步即使失败也会执行，返回值被本次结果覆盖。
        ret = create_dm(dpp, del_params);
      } else if (versioning_enabled && regular_obj) {
        // 启用版本控制时新增标记遮住旧版本，保留原记录。
        ret = create_dm(dpp, del_params);
      } else {
        // 其他类别或未启用版本控制时直接删行。
        ret = delete_obj_impl(dpp, del_params);
      }
    }
  } else { // ret == -ENOENT
     /* case: VersionID given
      *     return -ENOENT
      * else: // may or may not be versioned object
      *     Listversionedobjects
      *     if (list_entries.empty()) {
      *         nothing to do..return ENOENT
      *     } else {
      *         read top entry
      *         if (top.flags | FLAG_DELETE_MARKER) {
      *            // nothing to do
      *            return -ENOENT;
      *          }
      *          if (bucket_versioned)  {
      *            // create delete marker with new version-id
      *          } else if (bucket_suspended) {
      *            // create delete marker with version-id null
      *          }
      *          bucket cannot be in unversioned state post having versions
      *     }
      */
     // 指定版本不存在就返回未找到，不能用其他版本代替。
     if (!versionid.empty()) {
       return -ENOENT;
     }
     // 未指定实例时查同名版本，区分完全缺失与仅有历史版本。
     ret = target->list_versioned_objects(dpp, del_params.op.obj.list_entries);
     // 列举失败直接向上传递，避免误写删除标记。
     if (ret) {
        ldpp_dout(dpp, 0)<<"ListVersionedObjects failed err:(" <<ret<<")" << dendl;
        return ret;
     }
    // 没有任何版本可遮蔽时返回未找到。
    if (del_params.op.obj.list_entries.empty()) {
      return -ENOENT;
    }
    auto &ent = del_params.op.obj.list_entries.front();
    // 最新项已是删除标记，重复删除直接成功。
    if (ent.flags & rgw_bucket_dir_entry::FLAG_DELETE_MARKER) {
      // for now do not create another delete marker..just exit
      return 0;
    }
    // 首项仍是普通版本时补写标记。
    ret = create_dm(dpp, del_params);
  }
  return ret;
}

// 先删对象行，再单独刷新其尾块的回收计时起点。
int DB::Object::Delete::delete_obj_impl(const DoutPrefixProvider *dpp,
                                        DBOpParams& del_params) {
  int ret = 0;
  DB *store = target->get_store();

  // 删除只匹配指定桶、名字和实例，不清空其他版本。
  ret = store->ProcessOp(dpp, "DeleteObject", &del_params);
  // 删除失败就不再改动尾块时间。
  if (ret) {
    ldpp_dout(dpp, 0) << "In DeleteObject failed err:(" <<ret<<")" << dendl;
    return ret;
  }

  /* Now that tail objects are associated with objectID, they are not deleted
   * as part of this DeleteObj operation. Such tail objects (with no head object
   * in *.object.table are cleaned up later by GC thread.
   *
   * To avoid races between writes/reads & GC delete, mtime is maintained for each
   * tail object. This mtime is updated when tail object is written and also when
   * its corresponding head object is deleted (like here in this case).
   */
  // 沿用先前读出的内部标识，限定要刷新时间的那批数据。
  DBOpParams update_params = del_params;
  update_params.op.obj.state.mtime = real_clock::now();
  // 单独更新数据行时间，为仍在读取的请求留出等待期。
  ret = store->ProcessOp(dpp, "UpdateObjectData", &update_params);

  // 此步报错时对象行已经删除，没有恢复原行的操作。
  if (ret) {
    ldpp_dout(dpp, 0) << "Updating tail objects mtime failed err:(" <<ret<<")" << dendl;
  }
  return ret;
}

/*
 * a) if no versionID specified,
 *  - create a delete marker with 
 *    - new version/instanceID (if bucket versioned)
 *    - null versionID (if versioning suspended)
 */
// 以特殊对象行记录删除，成功后才返回标记版本。
int DB::Object::Delete::create_dm(const DoutPrefixProvider *dpp,
                                             DBOpParams& del_params) {

  DB *store = target->get_store();
  bool versioning_suspended = ((params.versioning_status & BUCKET_VERSIONS_SUSPENDED) == BUCKET_VERSIONS_SUSPENDED); 
  int ret = -1;
  DBOpParams olh_params = {};
  std::string version_id;
  DBOpParams next_params = del_params;

  version_id = del_params.op.obj.state.obj.key.instance;

  // 复制点查参数，再以目标对象重填定位字段。
  DBOpParams dm_params = del_params;

  // create delete marker

  // 补齐公共表名和对象键，标记类别区别于主对象。
  store->InitializeParams(dpp, &dm_params);
  target->InitializeParamsfromObject(dpp, &dm_params);
  dm_params.op.obj.category = RGWObjCategory::None;

  // 暂停版本控制时占用字符串 null 对应的实例。
  if (versioning_suspended) {
    dm_params.op.obj.state.obj.key.instance = "null";
  } else {
    // 否则新建随机版本，并用同一值作为内部标识。
    store->gen_rand_obj_instance_name(&dm_params.op.obj.state.obj.key);
    dm_params.op.obj.obj_id = dm_params.op.obj.state.obj.key.instance;
  }

  // 普通列表及未指定版本的读取据此隐藏同名旧版本。
  dm_params.op.obj.flags |= (rgw_bucket_dir_entry::FLAG_DELETE_MARKER);

  // 复用对象行写入入口，失败时不设置成功结果。
  ret = store->ProcessOp(dpp, "PutObject", &dm_params);

  if (ret) {
    ldpp_dout(dpp, 0) << "delete_olh: failed to create delete marker - err:(" <<ret<<")" << dendl;
    return ret;
  }
  // 把实际写入的实例交给上层构造删除响应。
  result.delete_marker = true;
  result.version_id = dm_params.op.obj.state.obj.key.instance;
  return ret;
}

// 按生命周期分片与桶键精确查询任务。
int DB::get_entry(const std::string& oid, const std::string& marker,
                  rgw::sal::LCEntry& entry)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  DBOpParams params = {};
  // 取得生命周期条目表名。
  InitializeParams(dpp, &params);

  // 分片标识限定任务集合，游标在点查中就是目标桶键。
  params.op.lc_entry.index = oid;
  params.op.lc_entry.entry.bucket = marker;

  // 选择等值查询，执行失败保持输出不变。
  params.op.query_str = "get_entry";
  ret = ProcessOp(dpp, "GetLCEntry", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In GetLCEntry failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 只有开始时间非零才替换输出，否则仍可能返回成功。
  if (params.op.lc_entry.entry.start_time != 0) { //ensure entry found
    entry = std::move(params.op.lc_entry.entry);
  }

out:
  return ret;
}

// 在同一生命周期分片中请求游标之后的任务。
int DB::get_next_entry(const std::string& oid, const std::string& marker,
                       rgw::sal::LCEntry& entry)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  DBOpParams params = {};
  // 准备条目表和续查边界。
  InitializeParams(dpp, &params);

  params.op.lc_entry.index = oid;
  params.op.lc_entry.entry.bucket = marker;

  // 选择严格大于桶键的升序查询，模板未限制为单行。
  params.op.query_str = "get_next_entry";
  ret = ProcessOp(dpp, "GetLCEntry", &params);

  // 查询失败不消费参数包中的残留字段。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In GetLCEntry failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // SQLite 逐行覆盖单条结果，最终只在末行开始时间非零时交回该行。
  if (params.op.lc_entry.entry.start_time != 0) { //ensure entry found
    entry = std::move(params.op.lc_entry.entry);
  }

out:
  return ret;
}

// 保存指定分片内一个桶的任务状态。
int DB::set_entry(const std::string& oid, const rgw::sal::LCEntry& entry)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  DBOpParams params = {};
  // 选取条目表，将分片和完整任务一起传入。
  InitializeParams(dpp, &params);

  params.op.lc_entry.index = oid;
  params.op.lc_entry.entry = entry;

  // 相同分片和桶键会替换旧任务，失败沿用执行错误。
  ret = ProcessOp(dpp, "InsertLCEntry", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In InsertLCEntry failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 读取生命周期分片中的一页桶任务。
int DB::list_entries(const std::string& oid, const std::string& marker,
                     uint32_t max_entries, std::vector<rgw::sal::LCEntry>& entries)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  // 查询之前即清空上一页，即使失败也不会保留旧内容。
  entries.clear();

  DBOpParams params = {};
  // 组装分片、排他起点和最大条数。
  InitializeParams(dpp, &params);

  params.op.lc_entry.index = oid;
  params.op.lc_entry.min_marker = marker;
  params.op.list_max_count = max_entries;

  // 仅成功查询后才向输出追加结果。
  ret = ProcessOp(dpp, "ListLCEntries", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In ListLCEntries failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 按返回顺序移交每条任务，保留分页次序。
  for (auto& entry : params.op.lc_entry.list_entries) {
    entries.push_back(std::move(entry));
  }

out:
  return ret;
}

// 从指定分片移除一个桶的生命周期任务。
int DB::rm_entry(const std::string& oid, const rgw::sal::LCEntry& entry)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  DBOpParams params = {};
  // 带上条目表名和分片，删除条件只取任务中的桶键。
  InitializeParams(dpp, &params);

  params.op.lc_entry.index = oid;
  params.op.lc_entry.entry = entry;

  // 仅移除任务行，分片头仍独立保留。
  ret = ProcessOp(dpp, "RemoveLCEntry", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In RemoveLCEntry failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 按分片读取生命周期扫描进度。
int DB::get_head(const std::string& oid, rgw::sal::LCHead& head)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  DBOpParams params = {};
  // 使用头表而非按桶存放的任务表。
  InitializeParams(dpp, &params);

  params.op.lc_head.index = oid;

  // 查询执行失败时跳过输出赋值。
  ret = ProcessOp(dpp, "GetLCHead", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In GetLCHead failed err:(" <<ret<<") " << dendl;
    goto out;
  }

  // 此处不另行验证是否命中，直接移动头记录。
  head = std::move(params.op.lc_head.head);

out:
  return ret;
}

// 写入分片的扫描游标和开始日期。
int DB::put_head(const std::string& oid, const rgw::sal::LCHead& head)
{
  int ret = 0;
  const DoutPrefixProvider *dpp = get_def_dpp();

  DBOpParams params = {};
  // 把分片键与对应进度装入头表请求。
  InitializeParams(dpp, &params);

  params.op.lc_head.index = oid;
  params.op.lc_head.head = head;

  // 同键替换既有进度，失败状态交给调度方。
  ret = ProcessOp(dpp, "InsertLCHead", &params);

  if (ret) {
    ldpp_dout(dpp, 0)<<"In InsertLCHead failed err:(" <<ret<<") " << dendl;
    goto out;
  }

out:
  return ret;
}

// 在指定桶中筛选无对象行引用且编码时间小于截止值的尾块。
int DB::delete_stale_objs(const DoutPrefixProvider *dpp, const std::string& bucket,
                          uint32_t min_wait) {
  DBOpParams params = {};
  int ret = -1;

  // 先指定桶名，供取桶操作建立对象分派入口。
  params.op.bucket.info.bucket.name = bucket;
  /* Verify if bucket exists.
   * XXX: This is needed for now to create objectmap of bucket
   * in SQLGetBucket
   */
  // 公共表名初始化会保留前面设置的桶名。
  InitializeParams(dpp, &params);
  // 直接执行取桶操作，只检查执行状态。
  ret = ProcessOp(dpp, "GetBucket", &params);
  // 无法取得桶时不继续发起数据清理。
  if (ret) {
    ldpp_dout(dpp, 0) << "In GetBucket failed err:(" <<ret<<")" << dendl;
    return ret;
  }

  ldpp_dout(dpp, 20) << " Deleting stale_objs of bucket( " << bucket <<")" << dendl;
  /* XXX: handle reads racing with delete here. Simple approach is maybe
   * to use locks or sqlite transactions.
   */
  // 沿用取桶结果，在同一参数包中设置回收界限。
  InitializeParams(dpp, &params);
  // 按等待秒数计算截止点，SQLite 将时间编码为二进制值后执行小于比较。
  params.op.obj.state.mtime = (real_clock::now() - make_timespan(min_wait));
  // 数据表与对象表按名字、桶、实例和内部标识关联后排除仍受引用的行。
  ret = ProcessOp(dpp, "DeleteStaleObjectData", &params);
  if (ret) {
    ldpp_dout(dpp, 0) << "In DeleteStaleObjectData failed err:(" <<ret<<")" << dendl;
  }

  return ret;
}

// 后台按桶分页清理孤立数据，收到停止信号后结束。
void *DB::GC::entry() {
  do {
    // 扫描时持有线程锁，条件等待会释放它，停止方才能进入并设置标志。
    std::unique_lock<std::mutex> lk(mtx);

    ldpp_dout(dpp, 2) << " DB GC started " << dendl;
    // 每页最多请求一百个桶。
    int max = 100;
    RGWUserBuckets buckets;
    bool is_truncated = false;

    // 满页时沿用上一页最后处理的桶名继续扫描。
    do {
      std::string& marker = bucket_marker;
      std::string owner = user_marker;
      // 清空本页结果和截断状态，避免继承上页的满页判断。
      buckets.clear();
      is_truncated = false;

      // 全库模式跨属主按桶名升序取下一页。
      int r = db->list_buckets(dpp, "all", owner, marker, string(),
                       max, false, &buckets, &is_truncated);
 
      // 列桶失败结束本轮，下一轮重新从头扫描。
      if (r < 0) { //do nothing? retry later ?
        break;
      }

      // 每次只清理一个桶，使用返回集合的键作为桶名。
      for (const auto& ent : buckets.get_buckets()) {
        const std::string &bname = ent.first;

        // 将孤立数据的最短保留秒数传给回收查询。
        r = db->delete_stale_objs(dpp, bname, gc_obj_min_wait);

        // 单桶失败仅记录错误，仍会推进游标。
        if (r < 0) { //do nothing? skip to next entry?
         ldpp_dout(dpp, 2) << " delete_stale_objs failed for bucket( " << bname <<")" << dendl;
        }
        // 保存已尝试的桶名和本页返回的属主。
        bucket_marker = bname;
        user_marker = owner;

        /* XXX: If using locks, unlock here and reacquire in the next iteration */
        // 桶间等待一百毫秒，等待时释放锁，醒来后重新持锁。
        cv.wait_for(lk, std::chrono::milliseconds(100));
        // 停止优先于继续处理本页余下的桶。
	if (stop_signalled) {
	  goto done;
	}
      }
    // 满页才继续取桶，短页结束本轮。
    } while(is_truncated);

    // 下一轮重置桶名起点。
    bucket_marker.clear();
    // 实际等待单位为毫秒，默认乘十后为八百六十四秒。
    cv.wait_for(lk, std::chrono::milliseconds(gc_interval*10));
  // 离开循环体时 lk 已析构，这次读取没有像桶间检查那样持锁。
  } while(! stop_signalled);

done:
  return nullptr;
}

} } // namespace rgw::store

