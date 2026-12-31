// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#ifndef CEPH_OS_BLUESTORE_BLUEROCKSENV_H
#define CEPH_OS_BLUESTORE_BLUEROCKSENV_H

#include <memory>
#include <string>

#include "rocksdb/options.h"
#include "rocksdb/status.h"
#include "rocksdb/utilities/env_mirror.h"

#include "include/ceph_assert.h"
#include "kv/RocksDBStore.h"

// 环境和各文件句柄共用由 BlueStore 管理的 BlueFS 实例。
class BlueFS;

// 接管 RocksDB 的文件与目录操作，其余环境服务沿用默认实现。
class BlueRocksEnv : public rocksdb::EnvWrapper {
public:
  // See FileSystem::RegisterDbPaths.
  // 数据库路径由 BlueStore 在打开数据库前安排，这里不登记路径或创建目录。
  rocksdb::Status RegisterDbPaths(const std::vector<std::string>& paths) override {
    return rocksdb::Status::OK();
  }
  // See FileSystem::UnregisterDbPaths.
  // 注销仅回报成功，已有目录及其空间都保留。
  rocksdb::Status UnregisterDbPaths(const std::vector<std::string>& paths) override {
    return rocksdb::Status::OK();
  }
  // Create a brand new sequentially-readable file with the specified name.
  // On success, stores a pointer to the new file in *result and returns OK.
  // On failure, stores nullptr in *result and returns non-OK.  If the file does
  // not exist, returns a non-OK status.
  //
  // The returned file will only be accessed by one thread at a time.
  // 顺序读以句柄保存位置，绝对路径交给默认环境打开。
  rocksdb::Status NewSequentialFile(
    const std::string& fname,
    std::unique_ptr<rocksdb::SequentialFile>* result,
    const rocksdb::EnvOptions& options) override;

  // Create a brand new random access read-only file with the
  // specified name.  On success, stores a pointer to the new file in
  // *result and returns OK.  On failure, stores nullptr in *result and
  // returns non-OK.  If the file does not exist, returns a non-OK
  // status.
  //
  // The returned file may be concurrently accessed by multiple threads.
  // 随机读按调用者提供的字节偏移查找，多个线程可共享同一读句柄。
  rocksdb::Status NewRandomAccessFile(
    const std::string& fname,
    std::unique_ptr<rocksdb::RandomAccessFile>* result,
    const rocksdb::EnvOptions& options) override;

  // Create an object that writes to a new file with the specified
  // name.  Deletes any existing file with the same name and creates a
  // new file.  On success, stores a pointer to the new file in
  // *result and returns OK.  On failure, stores nullptr in *result and
  // returns non-OK.
  //
  // The returned file will only be accessed by one thread at a time.
  // 目录必须存在，同名文件原有的区段会转入待释放集合。
  rocksdb::Status NewWritableFile(
    const std::string& fname,
    std::unique_ptr<rocksdb::WritableFile>* result,
    const rocksdb::EnvOptions& options) override;

  // Create an object that writes to a file with the specified name.
  // `WritableFile::Append()`s will append after any existing content.  If the
  // file does not already exist, creates it.
  //
  // On success, stores a pointer to the file in *result and returns OK.  On
  // failure stores nullptr in *result and returns non-OK.
  //
  // The returned file will only be accessed by one thread at a time.
  // 本环境拒绝从已有内容末尾续写，调用者须处理不支持状态。
  rocksdb::Status ReopenWritableFile(
    const std::string& fname,
    std::unique_ptr<rocksdb::WritableFile>* result,
    const rocksdb::EnvOptions& options) override {
      return rocksdb::Status::NotSupported("ReopenWritableFile() not supported.");
    }

  // Reuse an existing file by renaming it and opening it as writable.
  // 先改名再原地覆盖，第二步失败时不撤销改名。
  rocksdb::Status ReuseWritableFile(
    const std::string& fname,
    const std::string& old_fname,
    std::unique_ptr<rocksdb::WritableFile>* result,
    const rocksdb::EnvOptions& options) override;

  // Open `fname` for random read and write, if file doesn't exist the file
  // will be created.  On success, stores a pointer to the new file in
  // *result and returns OK.  On failure returns non-OK.
  //
  // The returned file will only be accessed by one thread at a time.
  // 不提供任意位置读写的混合句柄。
  rocksdb::Status NewRandomRWFile(const std::string& fname,
                                 std::unique_ptr<rocksdb::RandomRWFile>* result,
                                 const rocksdb::EnvOptions& options)override {
    return rocksdb::Status::NotSupported("RandomRWFile is not implemented in this Env");
  }

  // Create an object that represents a directory. Will fail if directory
  // doesn't exist. If the directory exists, it will open the directory
  // and create a new Directory object.
  //
  // On success, stores a pointer to the new Directory in
  // *result and returns OK. On failure stores nullptr in *result and
  // returns non-OK.
  // 只为已有目录返回同步接口，句柄不保存目录名。
  rocksdb::Status NewDirectory(
    const std::string& name,
    std::unique_ptr<rocksdb::Directory>* result) override;

  // Returns OK if the named file exists.
  //         NotFound if the named file does not exist,
  //                  the calling process does not have permission to determine
  //                  whether this file exists, or if the path is invalid.
  //         IOError if an IO Error was encountered
  // 绝对路径在默认环境查询，其他路径按 BlueFS 文件查找。
  rocksdb::Status FileExists(const std::string& fname) override;

  // Store in *result the names of the children of the specified directory.
  // The names are relative to "dir".
  // Original contents of *results are dropped.
  // 先清空输出，再列出相对名称，结果含点目录和父目录。
  rocksdb::Status GetChildren(const std::string& dir,
                             std::vector<std::string>* result) override;

  // Delete the named file.
  // 删除成功时已请求同步目录变更，区段回收还可能等待设备回调。
  rocksdb::Status DeleteFile(const std::string& fname) override;

  // Truncate the named file to the specified size.
  // 按路径截断不受支持，已打开的写句柄另有截断接口。
  rocksdb::Status Truncate(const std::string& fname, size_t size) override {
    return rocksdb::Status::NotSupported("Truncate is not supported for this Env");
  }

  // Create the specified directory. Returns error if directory exists.
  // 严格创建目录，重名会返回输入输出错误。
  rocksdb::Status CreateDir(const std::string& dirname) override;

  // Create directory if missing. Return Ok if it exists, or successful in
  // Creating.
  // 允许目录已存在，便于重复初始化数据库路径。
  rocksdb::Status CreateDirIfMissing(const std::string& dirname) override;

  // Delete the specified directory.
  // 删除前须确保目录为空，非空错误不在本环境的映射表中。
  rocksdb::Status DeleteDir(const std::string& dirname) override;

  // Store the size of fname in *file_size.
  // 按路径查询文件内容字节数，不计写句柄中尚未提交给文件的数据。
  rocksdb::Status GetFileSize(const std::string& fname, uint64_t* file_size) override;

  // Store the last modification time of fname in *file_mtime.
  // 成功时仅返回修改时间的整秒部分。
  rocksdb::Status GetFileModificationTime(const std::string& fname,
                                         uint64_t* file_mtime) override;
  // Rename file src to target.
  // 改名允许替换已有目标，成功后同步 BlueFS 元数据。
  rocksdb::Status RenameFile(const std::string& src,
                            const std::string& target) override;
  // Hard Link file src to target.
  // 此入口会中止进程，调用方不能依赖硬链接。
  rocksdb::Status LinkFile(const std::string& src, const std::string& target) override;

  // Tell if two files are identical
  // 先检查两条路径是否存在，再按原始字符串比较。
  rocksdb::Status AreFilesSame(const std::string& first,
			       const std::string& second, bool* res) override;

  // Lock the specified file.  Used to prevent concurrent access to
  // the same db by multiple processes.  On failure, stores nullptr in
  // *lock and returns non-OK.
  //
  // On success, stores a pointer to the object that represents the
  // acquired lock in *lock and returns OK.  The caller should call
  // UnlockFile(*lock) to release the lock.  If the process exits,
  // the lock will be automatically released.
  //
  // If somebody else already holds the lock, finishes immediately
  // with a failure.  I.e., this call does not wait for existing locks
  // to go away.
  //
  // May create the named file if it does not already exist.
  // 同一 BlueFS 实例内锁冲突立即失败，成功取得的锁须交回本环境释放。
  rocksdb::Status LockFile(const std::string& fname, rocksdb::FileLock** lock) override;

  // Release the lock acquired by a previous successful call to LockFile.
  // REQUIRES: lock was returned by a successful LockFile() call
  // REQUIRES: lock has not already been unlocked.
  // 成功解锁会销毁两层锁对象，调用方不得再使用原指针。
  rocksdb::Status UnlockFile(rocksdb::FileLock* lock) override;

  // *path is set to a temporary directory that can be used for testing. It may
  // or may not have just been created. The directory may or may not differ
  // between runs of the same process, but subsequent calls will return the
  // same directory.
  rocksdb::Status GetTestDirectory(std::string* path) override;

  // Create and return a log file for storing informational messages.
  rocksdb::Status NewLogger(
    const std::string& fname,
    std::shared_ptr<rocksdb::Logger>* result) override;

  // Get full directory name for this db.
  // 返回带前导斜杠的显示路径，不检查宿主机上是否存在该目录。
  rocksdb::Status GetAbsolutePath(const std::string& db_path,
      std::string* output_path) override;

  // 借用已打开的文件系统，数据库销毁环境时不负责关闭它。
  explicit BlueRocksEnv(BlueFS *f);
private:
  // 文件包装对象也保存这个裸指针，所有句柄都须在文件系统销毁前释放。
  BlueFS *fs;
};

#endif
