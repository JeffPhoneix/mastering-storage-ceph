// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*-
// vim: ts=8 sw=2 sts=2 expandtab

#include "BlueRocksEnv.h"
#include "BlueFS.h"
#include "include/stringify.h"
#include "kv/RocksDBStore.h"
#include "string.h"

using std::string_view;

namespace {

// 将 BlueFS 的零值和已知负错误码转换为 RocksDB 状态。
rocksdb::Status err_to_status(int r)
{
  switch (r) {
  // 这里只接收状态码，读操作返回的正字节数不能传入。
  case 0:
    return rocksdb::Status::OK();
  // 目录或文件缺失时允许上层识别为未找到。
  case -ENOENT:
    return rocksdb::Status::NotFound(rocksdb::Status::kNone);
  // 参数错误与设备读写失败分别上报。
  case -EINVAL:
    return rocksdb::Status::InvalidArgument(rocksdb::Status::kNone);
  // 已存在和设备错误共用同一状态，允许重名的调用须提前过滤。
  case -EIO:
  case -EEXIST:
    return rocksdb::Status::IOError(rocksdb::Status::kNone);
  // 文件已锁定时立即报告输入输出错误，此处将负错误码直接传给 strerror。
  case -ENOLCK:
    return rocksdb::Status::IOError(strerror(r));
  default:
    // 未列出的错误会中止进程，后面的不支持状态不会返回给调用者。
    // FIXME :(
    ceph_abort_msg("unrecognized error code");
    return rocksdb::Status::NotSupported(rocksdb::Status::kNone);
  }
}

// 返回借用原路径内存的目录和文件名，两个视图的使用期受原字符串限制。
std::pair<std::string_view, std::string_view>
split(const std::string &fn)
{
  // 从最后一个分隔符切开，保留目录内部的路径层次。
  size_t slash = fn.rfind('/');
  // 单独的文件名缺少目录分隔符，会触发断言。
  ceph_assert(slash != fn.npos);
  // 先固定文件名起点，末尾是斜杠时文件名为空。
  size_t file_begin = slash + 1;
  // 只向左略过紧邻文件名的重复分隔符，例如 db//CURRENT 的目录为 db。
  while (slash && fn[slash - 1] == '/')
    --slash;
  return {string_view(fn.data(), slash),
          string_view(fn.data() + file_begin,
	              fn.size() - file_begin)};
}

}

// 顺序读取和跳过共享一个字节游标，由调用者串行操作。
// A file abstraction for reading sequentially through a file
class BlueRocksSequentialFile : public rocksdb::SequentialFile {
  // 借用打开文件时的 BlueFS 来读取数据并失效设备缓存。
  BlueFS *fs;
  // 独占读句柄，其中同时保存预读窗口和下一次读取位置。
  BlueFS::FileReader *h;
 public:
  // 接收打开成功的读句柄，后续读取沿用其预读配置。
  BlueRocksSequentialFile(BlueFS *fs, BlueFS::FileReader *h) : fs(fs), h(h) {}
  // 销毁读句柄会减少文件的读者计数，解除该读者对写回的限制。
  ~BlueRocksSequentialFile() override {
    delete h;
  }

  // Read up to "n" bytes from the file.  "scratch[0..n-1]" may be
  // written by this routine.  Sets "*result" to the data that was
  // read (including if fewer than "n" bytes were successfully read).
  // May set "*result" to point at data in "scratch[0..n-1]", so
  // "scratch[0..n-1]" must be live when "*result" is used.
  // If an error was encountered, returns a non-OK status.
  //
  // REQUIRES: External synchronization
  // 从当前游标读取至多 n 字节，短读也作为成功返回。
  rocksdb::Status Read(size_t n, rocksdb::Slice* result, char* scratch) override {
    // 让 BlueFS 直接写入调用者的缓冲区并按实际读取量推进游标。
    int64_t r = fs->read(h, h->buf.pos, n, NULL, scratch);
    // 负值触发断言，不能作为无符号长度传给切片。
    ceph_assert(r >= 0);
    // 切片借用 scratch，读到末尾时长度可以为零。
    *result = rocksdb::Slice(scratch, r);
    return rocksdb::Status::OK();
  }

  // Skip "n" bytes from the file. This is guaranteed to be no
  // slower that reading the same data, but may be faster.
  //
  // If end of file is reached, skipping will stop at the end of the
  // file, and Skip will return OK.
  //
  // REQUIRES: External synchronization
  // 跳过只调整位置，不为略过的字节发起设备读取。
  rocksdb::Status Skip(uint64_t n) override {
    // 底层直接累加 n，即使越过文件末尾也不会把游标退回末尾。
    h->buf.skip(n);
    return rocksdb::Status::OK();
  }

  // Remove any kind of caching of data from the offset to offset+length
  // of this file. If the length is 0, then it refers to the end of file.
  // If the system is not caching the file contents, then this is a noop.
  // 分别处理句柄内的预读数据和设备缓存。
  rocksdb::Status InvalidateCache(size_t offset, size_t length) override {
    // 起点落在预读窗口内时清空整个窗口，长度不参与这一步判断。
    h->buf.invalidate_cache(offset, length);
    // 原样传递字节范围，长度为零时底层不会进入设备失效循环。
    fs->invalidate_cache(h->file, offset, length);
    return rocksdb::Status::OK();
  }
};

// 随机读以每次传入的偏移为准，可利用同一句柄预取的数据。
// A file abstraction for randomly reading the contents of a file.
class BlueRocksRandomAccessFile : public rocksdb::RandomAccessFile {
  // 借用文件系统访问区段映射和读取配置。
  BlueFS *fs;
  // 持有随机读句柄，预取和按偏移读取共享其中的缓存。
  BlueFS::FileReader *h;
 public:
  // 接管已按随机访问模式初始化的读句柄。
  BlueRocksRandomAccessFile(BlueFS *fs, BlueFS::FileReader *h) : fs(fs), h(h) {}
  // 最后一次使用结束后归还读者计数并释放预读缓存。
  ~BlueRocksRandomAccessFile() override {
    delete h;
  }

  // Read up to "n" bytes from the file starting at "offset".
  // "scratch[0..n-1]" may be written by this routine.  Sets "*result"
  // to the data that was read (including if fewer than "n" bytes were
  // successfully read).  May set "*result" to point at data in
  // "scratch[0..n-1]", so "scratch[0..n-1]" must be live when
  // "*result" is used.  If an error was encountered, returns a non-OK
  // status.
  //
  // Safe for concurrent use by multiple threads.
  // 按字节偏移读入调用者提供的内存，无需先移动顺序游标。
  rocksdb::Status Read(uint64_t offset, size_t n, rocksdb::Slice* result,
		       char* scratch) const override {
    // BlueFS 在共享锁下查预读窗口，未命中时释放共享锁并按区段直接读取设备。
    int64_t r = fs->read_random(h, offset, n, scratch);
    // 负返回值在此中止，无法通过普通错误状态重试。
    ceph_assert(r >= 0);
    // 只暴露实际填入的字节，短读时不包含缓冲区尾部。
    *result = rocksdb::Slice(scratch, r);
    return rocksdb::Status::OK();
  }

  // Tries to get an unique ID for this file that will be the same each time
  // the file is opened (and will stay the same while the file is open).
  // Furthermore, it tries to make this ID at most "max_size" bytes. If such an
  // ID can be created this function returns the length of the ID and places it
  // in "id"; otherwise, this function returns 0, in which case "id"
  // may not have been modified.
  //
  // This function guarantees, for IDs from a given environment, two unique ids
  // cannot be made equal to eachother by adding arbitrary bytes to one of
  // them. That is, no unique ID is the prefix of another.
  //
  // This function guarantees that the returned ID will not be interpretable as
  // a single varint.
  //
  // Note: these IDs are only valid for the duration of the process.
  // 用文件节点号生成十六进制标识，改名不改变该编号。
  size_t GetUniqueId(char* id, size_t max_size) const override {
    // 完整输出需容纳十六位数字和结尾空字符，截短时返回值仍是所需字符数。
    return snprintf(id, max_size, "%016llx",
		    (unsigned long long)h->file->fnode.ino);
  };

  // Readahead the file starting from offset by n bytes for caching.
  // 预取复用普通读取路径，将数据留在读句柄的预读窗口。
  rocksdb::Status Prefetch(uint64_t offset, size_t n) override {
    // 两个输出均为空时普通读取进入预取模式，这里不检查返回字节数。
    fs->read(h, offset, n, nullptr, nullptr);
    return rocksdb::Status::OK();
  }

  //enum AccessPattern { NORMAL, RANDOM, SEQUENTIAL, WILLNEED, DONTNEED };

  // 访问提示只调整后续预读上限，其他提示保持原值。
  void Hint(AccessPattern pattern) override {
    // 随机访问将上限收窄到 4096 字节。
    if (pattern == RANDOM)
      h->buf.max_prefetch = 4096;
    // 转为顺序访问时恢复 BlueFS 配置的预读字节数。
    else if (pattern == SEQUENTIAL)
      h->buf.max_prefetch = fs->cct->_conf->bluefs_max_prefetch;
  }

  // 按 BlueFS 缓冲配置的反值向 RocksDB 报告直接读取能力。
  bool use_direct_io() const override {
    return !fs->cct->_conf->bluefs_buffered_io;
  }

  // Remove any kind of caching of data from the offset to offset+length
  // of this file. If the length is 0, then it refers to the end of file.
  // If the system is not caching the file contents, then this is a noop.
  // 使随机读可复用的预取数据和设备缓存分别失效。
  rocksdb::Status InvalidateCache(size_t offset, size_t length) override {
    // 判断的是起点是否在窗口内，仅尾部重叠不会清空窗口。
    h->buf.invalidate_cache(offset, length);
    // 设备侧按文件区段映射处理，零长度不会扩展到文件末尾。
    fs->invalidate_cache(h->file, offset, length);
    return rocksdb::Status::OK();
  }
};


// 顺序写句柄承接小块追加，写回与持久化分别由 BlueFS 控制。
// A file abstraction for sequential writing.  The implementation
// must provide buffering since callers may append small fragments
// at a time to the file.
class BlueRocksWritableFile : public rocksdb::WritableFile {
  // 借用负责分配区段、提交写入和同步日志的文件系统。
  BlueFS *fs;
  // 持有缓冲区和各设备在途请求所属的写句柄，直到包装对象析构。
  BlueFS::FileWriter *h;
 public:
  // 接管打开成功的写句柄，沿用 BlueFS 根据后缀选定的文件类型。
  BlueRocksWritableFile(BlueFS *fs, BlueFS::FileWriter *h) : fs(fs), h(h) {}
  // 即使已调用 Close，仍需在析构时完成写句柄的收尾。
  ~BlueRocksWritableFile() override {
    // BlueFS 在写句柄锁内完成封装文件的结束标记、再次同步和请求清理，解锁后删除句柄。
    fs->close_writer(h);
  }

  // Indicates if the class makes use of unbuffered I/O
  /*bool UseOSBuffer() const {
    return true;
    }*/

  // This is needed when you want to allocate
  // AlignedBuffer for use with file I/O classes
  // Used for unbuffered file I/O when UseOSBuffer() returns false
  /*size_t GetRequiredBufferAlignment() const {
    return c_DefaultPageSize;
    }*/

  // 追加成功只表明本次数据已交给 BlueFS，未承诺持久化。
  rocksdb::Status Append(const rocksdb::Slice& data) override {
    // BlueFS 在句柄锁内分批复制数据，缓冲达到最小写回阈值后尝试提交。
    fs->append_try_flush(h, data.data(), data.size());
    return rocksdb::Status::OK();
  }

  // Positioned write for unbuffered access default forward
  // to simple append as most of the tests are buffered by default
  // 不支持指定偏移的追加，以免把定位写当成普通顺序追加。
  rocksdb::Status PositionedAppend(
    const rocksdb::Slice& /* data */,
    uint64_t /* offset */) override {
    return rocksdb::Status::NotSupported();
  }

  // Truncate is necessary to trim the file to the correct size
  // before closing. It is not always possible to keep track of the file
  // size due to whole pages writes. The behavior is undefined if called
  // with other writes to follow.
  // 按字节缩短文件，封装模式的日志只允许截到零或内容末尾。
  rocksdb::Status Truncate(uint64_t size) override {
    // BlueFS 先处理待写缓冲，再按分配粒度保留覆盖新末尾的区段。
    int r = fs->truncate(h, size);
    // 截断失败时立即转换底层错误，不继续报告成功。
    if (r < 0) {
      return err_to_status(r);
    }
    return rocksdb::Status::OK();
  }

  // 关闭时收回多余预分配空间，写句柄本身留到析构时释放。
  rocksdb::Status Close() override {
    // RocksDB assumes that when the file is closed, unused allocated
    // space is truncated. It's not explicitly documented, but compare
    // PosixWritableFile::Close().
    // 强制写回余量后以实际磁盘长度裁剪，整块可退空间先记入待释放集合。
    int r = fs->truncate_unused(h);
    // 裁剪失败会跳过本次同步，已经发生的写回不会撤销。
    if (r < 0) {
      return err_to_status(r);
    }
    // 同步数据和必要的元数据日志，这里没有检查 fsync 的返回值。
    fs->fsync(h);
    return rocksdb::Status::OK();
  }

  // 请求普通写回，不等待数据和元数据一起持久化。
  rocksdb::Status Flush() override {
    // 默认不强制写回，缓冲小于最小写回阈值时可以原样保留。
    fs->flush(h);
    return rocksdb::Status::OK();
  }

  // 强制提交缓冲数据，等待设备写入并按文件的脏序号决定是否同步日志。
  rocksdb::Status Sync() override { // sync data
    // 异步写模式下由 BlueFS 等待在途请求再刷设备，本层未转交同步错误码。
    fs->fsync(h);
    return rocksdb::Status::OK();
  }

  // true if Sync() and Fsync() are safe to call concurrently with Append()
  // and Flush().
  // 追加、写回和同步都经同一个写句柄锁串行修改缓冲及设备脏标记。
  bool IsSyncThreadSafe() const override {
    return true;
  }

  // Indicates the upper layers if the current WritableFile implementation
  // uses direct IO.
  // 写端固定报告不使用直接写入，底层设备的缓冲策略由 BlueFS 自行选择。
  bool use_direct_io() const override {
    return false;
  }

  // 保存写入寿命提示，供后续同步写或异步写提交给设备。
  void SetWriteLifeTimeHint(rocksdb::Env::WriteLifeTimeHint hint) override {
    h->write_hint = (const int)hint;
  }

  /*
   * Get the size of valid data in the file.
   */
  // 以文件节点大小加待写字节数估算当前长度，未写入的预分配容量不计入。
  uint64_t GetFileSize() override {
    // 封装模式下这里使用磁盘大小，按路径查询则读取内容大小。
    return h->file->fnode.size + h->get_buffer_length();;
  }

  // For documentation, refer to RandomAccessFile::GetUniqueId()
  // 写端沿用读端的节点号编码，缓冲区大小包含结尾空字符。
  size_t GetUniqueId(char* id, size_t max_size) const override {
    return snprintf(id, max_size, "%016llx",
		    (unsigned long long)h->file->fnode.ino);
  }

  // Remove any kind of caching of data from the offset to offset+length
  // of this file. If the length is 0, then it refers to the end of file.
  // If the system is not caching the file contents, then this is a noop.
  // This call has no effect on dirty pages in the cache.
  // 写端先请求同步脏数据，再通知设备使缓存失效。
  rocksdb::Status InvalidateCache(size_t offset, size_t length) override {
    // 同步针对整个句柄，返回值不会阻止后续失效请求。
    fs->fsync(h);
    // 仅失效操作使用传入的字节偏移和长度。
    fs->invalidate_cache(h->file, offset, length);
    return rocksdb::Status::OK();
  }

  // Sync a file range with disk.
  // offset is the starting byte of the file range to be synchronized.
  // nbytes specifies the length of the range to be synchronized.
  // This asks the OS to initiate flushing the cached data to disk,
  // without waiting for completion.
  // 以 4096 字节为单位向下对齐区间两端，只触发写回。
  rocksdb::Status RangeSync(uint64_t offset, uint64_t nbytes) override {
    // round down to page boundaries
    // 取出起点在页内的偏移，向前扩展至页首。
    int partial = offset & 4095;
    offset -= partial;
    // 长度补回起点前移量，使原区间终点保持不变。
    nbytes += partial;
    // 舍去终点所在页中不足一页的尾段。
    nbytes &= ~4095;
    // 对齐后长度为零时跳过写回。
    if (nbytes)
      // 普通文件从当前写入位置推进到对齐终点，封装文件则写回当前整个封装。
      fs->flush_range(h, offset, nbytes);
    return rocksdb::Status::OK();
  }

 protected:
  /*
   * Pre-allocate space for a file.
   */
  // 预留覆盖请求末尾的设备空间，不增加有效内容长度。
  rocksdb::Status Allocate(uint64_t offset, uint64_t len) override {
    // BlueFS 依次持有日志锁和文件锁，仅为超出已有分配的字节选择设备并补充分配。
    int r = fs->preallocate(h->file, offset, len);
    // 分配耗尽返回的 ENOSPC 未列入转换表，会走中止分支。
    return err_to_status(r);
  }
};


// 目录对象只提供元数据同步，多个目录共用同一份 BlueFS 日志。
// Directory object represents collection of files and implements
// filesystem operations that can be executed on directories.
class BlueRocksDirectory : public rocksdb::Directory {
  // 借用文件系统即可提交目录变更，无需保存单个目录的引用。
  BlueFS *fs;
 public:
  // 构造前由环境检查目录是否存在。
  explicit BlueRocksDirectory(BlueFS *f) : fs(f) {}

  // Fsync directory. Can be called concurrently from multiple threads.
  // 同步范围覆盖文件系统中待提交的元数据。
  rocksdb::Status Fsync() override {
    // it is sufficient to flush the log.
    // 没有日志事件和脏文件时可跳过刷写，传入假值允许检查是否需要压缩日志。
    fs->sync_metadata(false);
    return rocksdb::Status::OK();
  }
};

// 将 BlueFS 的文件占用标记包装成 RocksDB 可交还的锁对象。
// Identifies a locked file.
class BlueRocksFileLock : public rocksdb::FileLock {
 public:
  // 保存取得锁时的文件系统指针，实际解锁通过环境的文件系统执行。
  BlueFS *fs;
  // 内层锁持有文件引用，由 BlueFS 解锁时销毁。
  BlueFS::FileLock *lock;
  // 将已取得的锁交给外层对象保存，不重复申请。
  BlueRocksFileLock(BlueFS *fs, BlueFS::FileLock *l) : fs(fs), lock(l) { }
  // 析构本身不清除占用标记，必须先走 UnlockFile。
  ~BlueRocksFileLock() override {
  }
};


// --------------------
// --- BlueRocksEnv ---
// --------------------

// 将未覆盖的环境服务转给默认环境，文件操作使用传入的 BlueFS。
BlueRocksEnv::BlueRocksEnv(BlueFS *f)
  : EnvWrapper(Env::Default()),  // forward most of it to POSIX
    fs(f)
{

}

// 为顺序读取选择默认环境或 BlueFS。
rocksdb::Status BlueRocksEnv::NewSequentialFile(
  const std::string& fname,
  std::unique_ptr<rocksdb::SequentialFile>* result,
  const rocksdb::EnvOptions& options)
{
  // 绝对路径连同原始打开选项一起转发，不进入 BlueFS 目录表。
  if (fname[0] == '/')
    return target()->NewSequentialFile(fname, result, options);
  // 相对路径拆成两个视图，只在原文件名有效期间传给 BlueFS。
  auto [dir, file] = split(fname);
  BlueFS::FileReader *h;
  // 关闭随机模式，按配置设置顺序预读上限。
  int r = fs->open_for_read(dir, file, &h, false);
  // 目录或文件不存在时返回未找到，不改写输出指针。
  if (r < 0)
    return err_to_status(r);
  // 成功后由结果中的包装对象接管读句柄。
  result->reset(new BlueRocksSequentialFile(fs, h));
  return rocksdb::Status::OK();
}

// 随机读始终查 BlueFS，绝对路径也没有顺序读的转发分支。
rocksdb::Status BlueRocksEnv::NewRandomAccessFile(
  const std::string& fname,
  std::unique_ptr<rocksdb::RandomAccessFile>* result,
  const rocksdb::EnvOptions& options)
{
  // 按最后一个斜杠划分目录键和文件键。
  auto [dir, file] = split(fname);
  BlueFS::FileReader *h;
  // 开启随机模式，将初始预读上限设为 4096 字节。
  int r = fs->open_for_read(dir, file, &h, true);
  // 查找失败时没有可移交的读句柄。
  if (r < 0)
    return err_to_status(r);
  // 通过唯一所有权管理包装对象，读操作可以共享该对象。
  result->reset(new BlueRocksRandomAccessFile(fs, h));
  return rocksdb::Status::OK();
}

// 在已有的 BlueFS 目录中创建文件或清空同名文件。
rocksdb::Status BlueRocksEnv::NewWritableFile(
  const std::string& fname,
  std::unique_ptr<rocksdb::WritableFile>* result,
  const rocksdb::EnvOptions& options)
{
  // 目录决定新文件的设备选择提示，后缀用于识别日志和表文件。
  auto [dir, file] = split(fname);
  BlueFS::FileWriter *h;
  // 关闭原地覆盖模式，同名文件的旧区段移入待释放集合。
  int r = fs->open_for_write(dir, file, &h, false);
  // 父目录缺失时直接报错，不在此隐式建目录。
  if (r < 0)
    return err_to_status(r);
  // 只有打开成功后才替换调用者原有的写对象。
  result->reset(new BlueRocksWritableFile(fs, h));
  return rocksdb::Status::OK();
}

// 复用旧文件的已分配区段，先改名再打开供原地覆盖。
rocksdb::Status BlueRocksEnv::ReuseWritableFile(
  const std::string& new_fname,
  const std::string& old_fname,
  std::unique_ptr<rocksdb::WritableFile>* result,
  const rocksdb::EnvOptions& options)
{
  // 从旧路径定位要保留的文件节点。
  auto [old_dir, old_file] = split(old_fname);
  // 新路径同时用作改名目标和随后打开的查找键。
  auto [new_dir, new_file] = split(new_fname);

  // 改名可替换目标原有的文件，源文件节点随新名字保留。
  int r = fs->rename(old_dir, old_file, new_dir, new_file);
  // 源文件或任一目录缺失时停止，避免另建一个空文件。
  if (r < 0)
    return err_to_status(r);

  BlueFS::FileWriter *h;
  // 开启原地覆盖模式，要求新名已存在且保留原区段。
  r = fs->open_for_write(new_dir, new_file, &h, true);
  // 两次调用分别加锁，打开失败不会回滚已完成的改名。
  if (r < 0)
    return err_to_status(r);
  // 将复用的写句柄交给结果对象，后续追加通过该句柄写入。
  result->reset(new BlueRocksWritableFile(fs, h));
  // 返回前同步改名和打开产生的元数据，允许 BlueFS 检查日志压缩条件。
  fs->sync_metadata(false);
  return rocksdb::Status::OK();
}

// 核实目录存在后返回可用于同步日志的目录对象。
rocksdb::Status BlueRocksEnv::NewDirectory(
  const std::string& name,
  std::unique_ptr<rocksdb::Directory>* result)
{
  // 目录查找失败时带上目录名，调用方可据此决定是否创建。
  if (!fs->dir_exists(name))
    return rocksdb::Status::NotFound(name, strerror(ENOENT));
  // 检查完成后只保存文件系统，句柄不会阻止目录被删除。
  result->reset(new BlueRocksDirectory(fs));
  return rocksdb::Status::OK();
}

// 与顺序打开一样，存在性检查按路径首字符选择环境。
rocksdb::Status BlueRocksEnv::FileExists(const std::string& fname)
{
  // 以斜杠开头的路径直接查询默认环境。
  if (fname[0] == '/')
    return target()->FileExists(fname);
  auto [dir, file] = split(fname);
  // 只检查目录项，省去文件大小和修改时间输出。
  if (fs->stat(dir, file, NULL, NULL) == 0)
    return rocksdb::Status::OK();
  // 查找未成功时统一报告文件不存在。
  return err_to_status(-ENOENT);
}

// 重新填充子项列表，空目录名用于列举 BlueFS 的各目录。
rocksdb::Status BlueRocksEnv::GetChildren(
  const std::string& dir,
  std::vector<std::string>* result)
{
  // 清除上次结果，避免查找失败时留下旧条目。
  result->clear();
  // BlueFS 追加相对名称以及点目录和父目录。
  int r = fs->readdir(dir, result);
  // 目录缺失时返回带目录名的未找到状态。
  if (r < 0)
    return rocksdb::Status::NotFound(dir, strerror(ENOENT));//    return err_to_status(r);
  return rocksdb::Status::OK();
}

// 删除文件名并同步此次变更，空间回收可能晚于返回。
rocksdb::Status BlueRocksEnv::DeleteFile(const std::string& fname)
{
  // 目录键和文件键共同确定要解除的链接。
  auto [dir, file] = split(fname);
  // 最后一个链接消失时，BlueFS 将文件区段按设备记入待释放集合。
  int r = fs->unlink(dir, file);
  // 已锁文件返回 EBUSY，该错误未被转换表覆盖，会中止进程。
  if (r < 0)
    return err_to_status(r);
  // 日志稳定后才处理待释放区段，若设备接收异步丢弃请求则等回调归还分配器。
  fs->sync_metadata(false);
  return rocksdb::Status::OK();
}

// 严格创建目录，成功仅表示目录变更已记入待提交日志。
rocksdb::Status BlueRocksEnv::CreateDir(const std::string& dirname)
{
  // BlueFS 在日志锁和节点锁下检查重名并插入目录。
  int r = fs->mkdir(dirname);
  // 重名返回 EEXIST，在此映射为输入输出错误。
  if (r < 0)
    return err_to_status(r);
  return rocksdb::Status::OK();
}

// 允许重复创建同名目录，适用于打开已有数据库。
rocksdb::Status BlueRocksEnv::CreateDirIfMissing(const std::string& dirname)
{
  // 直接尝试创建，由 BlueFS 在同一临界区内判断目录是否存在。
  int r = fs->mkdir(dirname);
  // 仅将重名视为已满足要求，其他错误仍须上报。
  if (r < 0 && r != -EEXIST)
    return err_to_status(r);
  return rocksdb::Status::OK();
}

// 删除空目录，目录移除记录随之后的元数据同步提交。
rocksdb::Status BlueRocksEnv::DeleteDir(const std::string& dirname)
{
  // BlueFS 在节点锁内检查目录内容，避免检查与删除之间插入文件。
  int r = fs->rmdir(dirname);
  // 缺失目录可返回未找到，非空目录的 ENOTEMPTY 会触发转换表的中止分支。
  if (r < 0)
    return err_to_status(r);
  return rocksdb::Status::OK();
}

// 查询已记入文件节点的大小，不访问写句柄缓冲区。
rocksdb::Status BlueRocksEnv::GetFileSize(
  const std::string& fname,
  uint64_t* file_size)
{
  auto [dir, file] = split(fname);
  // 仅请求字节数，封装日志取内容长度，普通文件取节点大小。
  int r = fs->stat(dir, file, file_size, NULL);
  // 查找失败时调用者不能使用输出长度。
  if (r < 0)
    return err_to_status(r);
  return rocksdb::Status::OK();
}

// 将 BlueFS 文件修改时间转换为 RocksDB 接收的秒数。
rocksdb::Status BlueRocksEnv::GetFileModificationTime(const std::string& fname,
						      uint64_t* file_mtime)
{
  auto [dir, file] = split(fname);
  utime_t mtime;
  // 仅查询时间，先用 BlueFS 的时间类型接收结果。
  int r = fs->stat(dir, file, NULL, &mtime);
  // 失败时不从临时时间对象填充输出。
  if (r < 0)
    return err_to_status(r);
  // 丢弃不足一秒的部分。
  *file_mtime = mtime.sec();
  return rocksdb::Status::OK();
}

// 在 BlueFS 内移动文件名并同步目录变更。
rocksdb::Status BlueRocksEnv::RenameFile(
  const std::string& src,
  const std::string& target)
{
  // 分别拆分源路径和目标路径，允许两个目录不同。
  auto [old_dir, old_file] = split(src);
  auto [new_dir, new_file] = split(target);

  // BlueFS 在日志锁和节点锁下替换已有目标并切换源文件的目录项。
  int r = fs->rename(old_dir, old_file, new_dir, new_file);
  // 查找任一目录或源文件失败时跳过后续同步。
  if (r < 0)
    return err_to_status(r);
  // 让新名链接和旧名移除记录一起进入元数据同步流程。
  fs->sync_metadata(false);
  return rocksdb::Status::OK();
}

// 硬链接入口直接中止进程，调用者没有可处理的失败状态。
rocksdb::Status BlueRocksEnv::LinkFile(
  const std::string& src,
  const std::string& target)
{
  ceph_abort();
}

// 确认两条路径都存在后，按原始名称判断是否相同。
rocksdb::Status BlueRocksEnv::AreFilesSame(
  const std::string& first,
  const std::string& second, bool* res)
{
  // 按输入顺序逐个查找，首个失败决定返回状态。
  for (auto& path : {first, second}) {
    // 先按完整目录名查找，避免将不带斜杠的已有目录当作文件拆分。
    if (fs->dir_exists(path)) {
      continue;
    }
    // 未命中目录时路径须满足文件名包含分隔符的前提。
    auto [dir, file] = split(path);
    // 不取文件属性，只验证对应目录项是否存在。
    int r = fs->stat(dir, file, nullptr, nullptr);
    // 找到文件后继续核验下一条路径。
    if (!r) {
      continue;
    } else if (r == -ENOENT) {
      // 缺失时返回具体路径，保留调用者原有的比较结果。
      return rocksdb::Status::NotFound("AreFilesSame", path);
    } else {
      // 其他查询错误沿用统一的状态转换。
      return err_to_status(r);
    }
  }
  // 重复斜杠可能在查找时被略过，但字符串比较仍会区分两种拼写。
  *res = (first == second);
  return rocksdb::Status::OK();
}

// 申请 BlueFS 实例内部的文件锁，冲突时不等待持锁者释放。
rocksdb::Status BlueRocksEnv::LockFile(
  const std::string& fname,
  rocksdb::FileLock** lock)
{
  // 先定位锁文件所在的目录，目录必须已存在。
  auto [dir, file] = split(fname);
  BlueFS::FileLock *l = NULL;
  // BlueFS 先锁日志再锁节点表，必要时创建文件，并在节点锁内检查和设置占用标记。
  int r = fs->lock_file(dir, file, &l);
  // 已被占用时 ENOLCK 转为输入输出错误，失败路径不写输出指针。
  if (r < 0)
    return err_to_status(r);
  // 成功后交出外层锁，调用者须用同一环境解锁一次。
  *lock = new BlueRocksFileLock(fs, l);
  return rocksdb::Status::OK();
}

// 先清除文件占用标记，再释放 RocksDB 侧的包装对象。
rocksdb::Status BlueRocksEnv::UnlockFile(rocksdb::FileLock* lock)
{
  // 依赖传入的是本环境创建且仍有效的锁。
  BlueRocksFileLock *l = static_cast<BlueRocksFileLock*>(lock);
  // BlueFS 在节点锁内清除标记并删除内层锁，与其他申请者的检查互斥。
  int r = fs->unlock_file(l->lock);
  // 若底层报错则提前返回，外层包装尚未删除。
  if (r < 0)
    return err_to_status(r);
  // 释放外层对象后调用方保存的指针已失效。
  delete lock;
  // 这里只清空按值传入的局部副本。
  lock = nullptr;
  return rocksdb::Status::OK();
}

// 为 RocksDB 拼出形式上的绝对路径，不解析设备或宿主目录。
rocksdb::Status BlueRocksEnv::GetAbsolutePath(
  const std::string& db_path,
  std::string* output_path)
{
  // this is a lie...
  // 即使原路径已有前导斜杠也会再加一个。
  *output_path = "/" + db_path;
  return rocksdb::Status::OK();
}

rocksdb::Status BlueRocksEnv::NewLogger(
  const std::string& fname,
  std::shared_ptr<rocksdb::Logger>* result)
{
  // ignore the filename :)
  result->reset(create_rocksdb_ceph_logger());
  return rocksdb::Status::OK();
}

rocksdb::Status BlueRocksEnv::GetTestDirectory(std::string* path)
{
  static int foo = 0;
  *path = "temp_" + stringify(++foo);
  return rocksdb::Status::OK();
}
