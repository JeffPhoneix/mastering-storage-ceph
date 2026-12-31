// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "posixDB.h"
#include "log/Log.h"

using namespace std;

namespace rgw { namespace store {

// 显式调用此入口时按操作名分派，基类内部的同名非虚调用仍走基类。
int POSIXDB::ProcessOp(const DoutPrefixProvider *dpp, string_view Op, DBOpParams *params) {
  // 保留负一作为无法解析操作名时的返回值。
  int ret = -1;
  // 在执行期间持有操作对象的共享引用。
  shared_ptr<class DBOp> db_op;

  // 由通用数据库层结合操作名和参数选择已登记的实现。
  db_op = getDBOp(dpp, Op, params);

  // 未找到实现时提前返回，避免解引用空操作。
  if (!db_op) {
    ldpp_dout(dpp, 0)<<"No db_op found for Op("<<Op<<")" << dendl;
    return ret;
  }
  // 将输入和结果共用的参数块传给选中的操作。
  ret = db_op->Execute(dpp, params);

  // 非零执行结果只作失败记录，此处没有重试。
  if (ret) {
    ldpp_dout(dpp, 0)<<"In Process op Execute failed for fop(" << Op << ")" << dendl;
  } else {
    ldpp_dout(dpp, 20)<<"Successfully processed fop(" << Op << ")" << dendl;
  }

  // 原样向调用方传递执行结果。
  return ret;
}

// 驱动工厂以空日志路径和负级别调用此入口初始化元数据存储。
int POSIXDB::Initialize(string logfile, int loglevel)
{
  int ret = -1;
  // 取数据库默认前缀供后续打开连接和注册操作使用。
  const DoutPrefixProvider *dpp = get_def_dpp();

  // 依赖构造时传入的上下文，缺失时不尝试打开数据库。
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

  // 底层按配置打开或创建数据库，派生类保存返回的句柄。
  db = openDB(dpp);

  // 这里只检查空指针，没有直接检查底层打开操作的状态码。
  if (!db) {
    ldpp_dout(dpp, 0) <<"Failed to open database " << dendl;
    return ret;
  }

  // 调用继承的实现建表并登记用户、账户和生命周期等操作。
  ret = InitializeDBOps(dpp);

  // 注册失败时不能继续使用尚未就绪的操作表。
  if (ret) {
    ldpp_dout(dpp, 0) <<"InitializePOSIXDBOps failed " << dendl;
    // 关闭底层连接后同时清空派生类保存的句柄。
    closeDB(dpp);
    db = NULL;
    // 保留注册阶段的错误码返回给驱动工厂。
    return ret;
  }

  ldpp_dout(dpp, 0) << "POSIXDB successfully initialized - name:" \
    << db_name << "" << dendl;

  // Create default user that corresponds to vstart user (TODO: Temporary fix)
  dbops = SQLiteDB::dbops;
  DBOpParams params = {};
  RGWAccessKey key("0555b35654ad1656d804", "h7GhxuBLTrlhVUyxSPUKUV8r/2EI4ngqJxD7iBdBYLhwluN30JaT3Q==");

  params.user_table = getUserTable();
  params.bucket_table = getBucketTable();
  params.quota_table = getQuotaTable();
  params.lc_entry_table = getLCEntryTable();
  params.lc_head_table = getLCHeadTable();

  params.op.user.uinfo.display_name = "tester";
  params.op.user.uinfo.user_id.id = "test";
  params.op.user.uinfo.access_keys["default"] = key;

  shared_ptr<class DBOp> db_op;
  db_op = dbops.GetUser;
  ret = db_op->Execute(dpp, &params);

  if (ret == -ENOENT) {
    db_op = dbops.InsertUser;
    ret = db_op->Execute(dpp, &params);

    if (ret) {
      ldpp_dout(dpp, 0)<<"Op Execute failed for fop(InsertUser)" << dendl;
    } else {
      ldpp_dout(dpp, 20)<<"Successfully processed fop(InsertUser)" << dendl;
    }
  }

  return ret;
}

// 复用基类的关闭流程，处理的是元数据连接和通用对象表。
int POSIXDB::Destroy(const DoutPrefixProvider *dpp)
{
  // 基类按连接状态停止回收并关闭数据库，再持锁清理对象表。
  DB::Destroy(dpp);

  ldpp_dout(dpp, 20)<<"POSIXDB successfully destroyed - name:" \
    <<db_name << dendl;

  // 此入口固定返回零，未转交基类的返回值。
  return 0;
}

} } // namespace rgw::store

