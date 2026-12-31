// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include <filesystem>
#include <memory>
#include <sstream>

#include "KeyValueDB.h"
#include "RocksDBStore.h"

using std::map;
using std::string;

// 按配置选择后端，实例交给调用者继续配置和打开。
KeyValueDB *KeyValueDB::create(CephContext *cct, const string& type,
			       const string& dir,
			       map<string,string> options,
			       void *p)
{
  // 只有精确匹配的后端名才能接收调用者准备的环境。
  if (type == "rocksdb") {
    // BlueStore 可通过 p 传入 BlueRocksEnv，构造成功后由 RocksDBStore 析构时释放。
    return new RocksDBStore(cct, dir, options, p);
  }
  // 没有实例接管 p，BlueStore 在此失败路径自行关闭 BlueFS 并删除环境。
  return NULL;
}

// 恢复前先探测已有库是否被占用，实际覆盖目标目录由后端执行。
bool KeyValueDB::restore_backup(CephContext *cct,
                                const std::string &type,
                                const std::string &path,
                                const std::string &backup_location,
                                const std::optional<uint32_t> &version)
{
  // 目标不存在或为空时跳过试开，避免把尚未建库当成打开失败。
  if (std::filesystem::exists(path) &&
      !std::filesystem::is_empty(path)) {
    // 用独立实例试开目标库，提前返回时也由局部智能指针销毁实例。
    std::unique_ptr<KeyValueDB> probe(KeyValueDB::create(cct, type, path));
    // 后端名无法识别时没有可用的探测方式，直接终止恢复。
    if (!probe) {
      lderr(cct) << __func__ << " unsupported kv backend: " << type << dendl;
      return false;
    }
    // 收集打开库时写出的错误文本，返回码本身无法区分锁冲突与损坏。
    std::ostringstream err;
    // 打开失败仍可能允许恢复，下面只拦截疑似锁冲突。
    if (probe->open(err) < 0) {
      // Heuristic: rocksdb's PosixEnv lock path surfaces "lock" in the
      // error text. Any other open failure (corruption, I/O) is precisely
      // why a restore is being run -- warn and proceed.
      const std::string msg = err.str();
      // 只要含有小写子串 lock 就拒绝覆盖，其他错误仅告警后继续。
      if (msg.find("lock") != std::string::npos) {
        lderr(cct) << __func__ << " another monitor is using this data dir: "
                   << path << ": " << msg << dendl;
        return false;
      }
      lderr(cct) << __func__ << " existing store at " << path
                 << " is unreadable, proceeding with restore: " << msg << dendl;
    } else {
      // 试开成功后先释放库锁，恢复期间不再由探测实例持锁。
      probe->close();
    }
  }
  // 空目录也要在此核对后端类型，避免按错误的备份格式恢复。
  if (type == "rocksdb") {
    // 显式版本按备份编号恢复，未指定时才让 RocksDB 选择最新备份。
    return RocksDBStore::restore_backup(cct, path, backup_location, version);
  }
  // 未匹配到恢复实现时不写目标目录。
  return false;
}

// 从备份目录读取可用版本，无需先打开目标数据库。
std::optional<std::vector<KeyValueDB::BackupStats>> KeyValueDB::list_backups(
  CephContext *cct, const std::string &type, const std::string &backup_location)
{
  // 按备份所属后端选择读取格式。
  if (type == "rocksdb") {
    // 透传只读备份引擎的结果，成功但没有版本时返回空向量。
    return RocksDBStore::list_backups(cct, backup_location);
  }
  lderr(cct) << __func__ << " unsupported kv backend: " << type << dendl;
  // 不支持的后端与打开备份目录失败一样，都没有有效列表。
  return std::nullopt;
}

// 探测后端能否在指定目录开库，调用方须允许产生新库文件。
int KeyValueDB::test_init(const string& type, const string& dir)
{
  // 仅 RocksDB 提供这里使用的初始化探测。
  if (type == "rocksdb") {
    // 允许缺库时创建，试开后销毁句柄，失败映射为输入输出错误。
    return RocksDBStore::_test_init(dir);
  }
  // 用参数错误区分未知后端和已知后端试开失败。
  return -EINVAL;
}
