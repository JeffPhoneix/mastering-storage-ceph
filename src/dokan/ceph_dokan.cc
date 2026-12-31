/*
 * ceph-dokan - Win32 CephFS client based on Dokan
 *
 * Copyright (C) 2021 SUSE LINUX GmbH
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software
 * Foundation.  See file COPYING.
 *
*/

#define UNICODE
#define _UNICODE

#include "include/compat.h"
#include "include/cephfs/libcephfs.h"

#include "ceph_dokan.h"

#include <algorithm>
#include <stdlib.h>
#include <fileinfo.h>
#include <dirent.h>
#include <fcntl.h>
#include <signal.h>
#include <sddl.h>
#include <accctrl.h>
#include <aclapi.h>
#include <ntstatus.h>

#include "common/ceph_argparse.h"
#include "common/config.h"
#include "common/debug.h"
#include "common/dout.h"
#include "common/errno.h"
#include "common/version.h"
#include "common/win32/wstring.h"

#include "global/global_init.h"

#include "include/uuid.h"

#include "dbg.h"
#include "utils.h"

#define dout_context g_ceph_context
#define dout_subsys ceph_subsys_client
#undef dout_prefix
#define dout_prefix *_dout << "ceph-dokan: "

using namespace std;

#define READ_ACCESS_REQUESTED(access_mode) \
    (access_mode & GENERIC_READ || \
     access_mode & FILE_SHARE_READ || \
     access_mode & STANDARD_RIGHTS_READ || \
     access_mode & FILE_SHARE_READ)
// 已有文件的两种打开方式用此掩码推导写意图，传入的是映射后的访问位。
#define WRITE_ACCESS_REQUESTED(access_mode) \
    (access_mode & GENERIC_WRITE || \
     access_mode & FILE_SHARE_WRITE || \
     access_mode & STANDARD_RIGHTS_WRITE || \
     access_mode & FILE_SHARE_WRITE)

// TODO: check if those dokan limits still stand.
// 分别限制起始偏移和单次传输字节数，未用两者之和检查文件末尾。
#define CEPH_DOKAN_MAX_FILE_SZ (1LL << 40) // 1TB
#define CEPH_DOKAN_MAX_IO_SZ (128 * 1024 * 1024) // 128MB

// 所有回调共享这次挂载，描述符只在对应的 CephFS 客户端中解析。
struct ceph_mount_info *cmount;
// 映射启动时补齐卷信息，随后各回调读取同一份路径和权限配置。
Config *g_cfg;

// Used as part of DOKAN_FILE_INFO.Context, must fit within 8B.
// 将每次打开的状态直接放进 Dokan 的八字节上下文，无需另行分配。
typedef struct {
  // 读写回调把零当作缺失描述符，可按路径临时重开。
  int   fd;
  // 已有文件按只读方式打开时置位，写回调在尝试重开前检查它。
  short read_only;
} fd_context, *pfd_context;
// 编译期核对结构大小，避免写入上下文时越过字段边界。
static_assert(sizeof(fd_context) <= 8,
              "fd_context exceeds DOKAN_FILE_INFO.Context size.");

// 将 Windows 路径转换为相对于本次 CephFS 挂载根的查找路径。
string get_path(LPCWSTR path_w, bool normalize_case=true) {
  // 先从宽字符转为 UTF-8，再统一目录分隔符。
  string path = to_string(path_w);
  replace(path.begin(), path.end(), '\\', '/');

  // 只有调用者允许且挂载忽略大小写时才改写名字，查找时不会尝试原拼写。
  if (normalize_case && !g_cfg->case_sensitive) {
    // 默认转大写，转换按字节进行，不能覆盖完整的 Unicode 大小写规则。
    if (g_cfg->convert_to_uppercase) {
      std::transform(
        path.begin(), path.end(), path.begin(),
        [](unsigned char c){
          return std::toupper(c);
        });
    } else {
      // 指定小写策略后，对整条路径的每个分量应用同一转换。
      std::transform(
        path.begin(), path.end(), path.begin(),
        [](unsigned char c){
          return std::tolower(c);
        });
    }
  }

  return path;
}

// 把打开结果分成返回给 Dokan 的状态和留给后续回调的描述符。
static NTSTATUS do_open_file(
  string path,
  int flags,
  mode_t mode,
  fd_context* fdc)
{
  dout(20) << __func__ << " " << path << dendl;
  // 客户端以挂载默认身份打开文件，已有文件具备所需能力且无需截断时可能省去向 MDS 发送打开请求。
  int fd = ceph_open(cmount, path.c_str(), flags, mode);
  // 负值是客户端错误，转换为 Windows 状态后返回，不发布描述符。
  if (fd < 0) {
    dout(2) << __func__ << " " << path
            << ": ceph_open failed. Error: " << fd << dendl;
    return errno_to_ntstatus(fd);
  }

  // 客户端在客户端锁保护下登记句柄，这里只保存编号，保留原有的只读标记。
  fdc->fd = fd;
  dout(20) << __func__ << " " << path << " - fd: " << fd << dendl;
  return 0;
}

// 创建远端目录，供调用者随后单独打开目录句柄。
static NTSTATUS WinCephCreateDirectory(
  LPCWSTR FileName,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // 与后续打开使用相同的路径归一化规则。
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path << dendl;
  // 根路径已由挂载提供，跳过建目录步骤。
  if (path == "/") {
    return 0;
  }

  // 目录使用独立的创建权限，不能沿用普通文件模式。
  int ret = ceph_mkdir(cmount, path.c_str(), g_cfg->dir_mode);
  // 创建失败就向上返回错误，调用方不会继续打开目录。
  if (ret < 0) {
    dout(2) << __func__ << " " << path
            << ": ceph_mkdir failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }
  return 0;
}

// 将 Windows 创建意图、现有目标类型和访问位合并为具体的 CephFS 操作。
static NTSTATUS WinCephCreateFile(
  LPCWSTR FileName,
  PDOKAN_IO_SECURITY_CONTEXT SecurityContext,
  ACCESS_MASK DesiredAccess,
  ULONG FileAttributes,
  ULONG ShareMode,
  ULONG CreateDisposition,
  ULONG CreateOptions,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // TODO: use ZwCreateFile args by default and avoid conversions.
  ACCESS_MASK AccessMode;
  DWORD FlagsAndAttributes, CreationDisposition;
  // 后续分支使用转换后的创建方式，文件与目录限制仍从原始选项读取。
  DokanMapKernelToUserCreateFileFlags(
    DesiredAccess, FileAttributes, CreateOptions, CreateDisposition,
    &AccessMode, &FlagsAndAttributes, &CreationDisposition);

  // 先确定远端名字，存在性查询和最终打开使用同一路径。
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path
           << ". CreationDisposition: " << CreationDisposition << dendl;

  if (g_cfg->debug) {
    print_open_params(
      path.c_str(), AccessMode, FlagsAndAttributes, ShareMode,
      CreationDisposition, CreateOptions, DokanFileInfo);
  }

  // 从本次打开的上下文起始地址写入状态，清掉旧描述符和只读位。
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  *fdc = { 0 };
  NTSTATUS st = 0;

  struct ceph_statx stbuf;
  // 只需基本属性中的类型来选择打开策略，查询与打开之间没有锁住路径。
  unsigned int requested_attrs = CEPH_STATX_BASIC_STATS;
  int ret = ceph_statx(cmount, path.c_str(), &stbuf, requested_attrs, 0);
  // 查询成功后按实际类型分流，避免仅凭调用方的目录提示判断。
  if (!ret) { /* File Exists */
    if (S_ISREG(stbuf.stx_mode)) {
      dout(20) << __func__ << " " << path << ". File exists." << dendl;
      // 仅允许目录的请求命中普通文件时，在截断或创建前拒绝。
      if (CreateOptions & FILE_DIRECTORY_FILE) {
        dout(2) << __func__ << " " << path << ". Not a directory." << dendl;
        return STATUS_NOT_A_DIRECTORY;
      }
      switch (CreationDisposition) {
      // 独占新建遇到现有名字直接失败，此时没有打开句柄。
      case CREATE_NEW:
        return STATUS_OBJECT_NAME_COLLISION;
      case TRUNCATE_EXISTING:
        // open O_TRUNC & return 0
        // 截断按读写方式打开，携带创建标志意味着目标在查询后消失也可能重建。
        return do_open_file(path, O_CREAT | O_TRUNC | O_RDWR,
                            g_cfg->file_mode, fdc);
      case OPEN_ALWAYS:
        // open & return STATUS_OBJECT_NAME_COLLISION
        // 未命中写访问掩码时保存只读限制，供后续写回调检查。
        if (!WRITE_ACCESS_REQUESTED(AccessMode))
          fdc->read_only = 1;
        // 先取得已有文件句柄，打开失败时优先返回实际错误。
        if ((st = do_open_file(path, fdc->read_only ? O_RDONLY : O_RDWR,
                               g_cfg->file_mode, fdc)))
          return st;
        // 此处已保存有效描述符，名字冲突状态用于告知调用方文件原先存在。
        return STATUS_OBJECT_NAME_COLLISION;
      case OPEN_EXISTING:
        // open & return 0
        // 只打开已有文件时也要把访问限制保存在本次上下文中。
        if (!WRITE_ACCESS_REQUESTED(AccessMode))
          fdc->read_only = 1;
        // 不带创建标志，目标若在查询后消失则由打开操作返回错误。
        if ((st = do_open_file(path, fdc->read_only ? O_RDONLY : O_RDWR,
                               g_cfg->file_mode, fdc)))
          return st;
        return 0;
      case CREATE_ALWAYS:
        // open O_TRUNC & return STATUS_OBJECT_NAME_COLLISION
        // 允许覆盖时先截断并取得读写句柄，失败就保留打开错误。
        if ((st = do_open_file(path, O_CREAT | O_TRUNC | O_RDWR,
                               g_cfg->file_mode, fdc)))
          return st;
        // 已成功覆盖旧内容，仍需报告原先存在同名文件。
        return STATUS_OBJECT_NAME_COLLISION;
      }
    // 目录走独立分支，不对其套用普通文件的截断操作。
    } else if (S_ISDIR(stbuf.stx_mode)) {
      dout(20) << __func__ << " " << path << ". Directory exists." << dendl;
      // 标记实际类型，清理阶段据此选择删除目录或解除文件链接。
      DokanFileInfo->IsDirectory = TRUE;
      // 调用方明确排除目录时，不能继续打开这个目标。
      if (CreateOptions & FILE_NON_DIRECTORY_FILE) {
        dout(2) << __func__ << " " << path << ". File is a directory." << dendl;
        return STATUS_FILE_IS_A_DIRECTORY;
      }

      switch (CreationDisposition) {
      // 已有目录不能再次独占创建。
      case CREATE_NEW:
        return STATUS_OBJECT_NAME_COLLISION;
      case TRUNCATE_EXISTING:
        // 该分支直接报告成功，既未截断目录也未填写描述符。
        return 0;
      case OPEN_ALWAYS:
      case OPEN_EXISTING:
        // 两种允许打开已有目录的请求都只取只读句柄。
        return do_open_file(path, O_RDONLY, g_cfg->file_mode, fdc);
      case CREATE_ALWAYS:
        // 覆盖创建遇到目录直接报告冲突，不替换目录。
        return STATUS_OBJECT_NAME_COLLISION;
      }
    } else {
      derr << __func__ << " " << path
             << ": Unsupported st_mode: " << stbuf.stx_mode << dendl;
      // 其他类型没有对应的打开策略，明确拒绝此次请求。
      return STATUS_BAD_FILE_TYPE;
    }
  } else { // The file doens't exist.
    // 所有属性查询失败都会进入这里，包括权限错误，不能据此断定目标不存在。
    if (DokanFileInfo->IsDirectory) {
      // TODO: check create disposition.
      dout(20) << __func__ << " " << path << ". New directory." << dendl;
      // 目录提示会直接触发创建，这条路径未再检查创建方式。
      if ((st = WinCephCreateDirectory(FileName, DokanFileInfo)))
        return st;
      // Dokan expects a file handle even when creating new directories.
      // 创建与打开分两步完成，若第二步失败，已创建的目录不会在此撤销。
      return do_open_file(path, O_RDONLY, g_cfg->file_mode, fdc);
    }
    dout(20) << __func__ << " " << path << ". New file." << dendl;
    switch (CreationDisposition) {
      case CREATE_NEW:
        // create & return 0
        // 独占标志让客户端再次检查同名目标，确需新建时由创建请求携带权限位。
        return do_open_file(path, O_CREAT | O_RDWR | O_EXCL,
                            g_cfg->file_mode, fdc);
      case CREATE_ALWAYS:
        // create & return 0
        // 覆盖创建允许截断查询之后出现的同名目标。
        return do_open_file(path, O_CREAT | O_TRUNC | O_RDWR,
                            g_cfg->file_mode, fdc);
      case OPEN_ALWAYS:
        // 允许打开或新建时不带截断标志，保留并发创建者写入的内容。
        return do_open_file(path, O_CREAT | O_RDWR,
                            g_cfg->file_mode, fdc);
      // 两种要求目标已存在的方式都把先前的查询失败报告为未找到。
      case OPEN_EXISTING:
      case TRUNCATE_EXISTING:
        dout(2) << __func__ << " " << path << ": Not found." << dendl;
        return STATUS_OBJECT_NAME_NOT_FOUND;
      default:
        derr << __func__ << " " << path
             << ": Unsupported create disposition: "
             << CreationDisposition << dendl;
        // 查询失败且创建方式未知时按无效参数处理。
        return STATUS_INVALID_PARAMETER;
    }
  }

  // We shouldn't get here.
  derr << __func__ << ": unknown error while opening: " << path << dendl;
  // 已有目标的创建方式若未被分支识别，最终按内部错误返回。
  return STATUS_INTERNAL_ERROR;
}

// 关闭本次打开取得的客户端描述符，并清空 Dokan 保存的状态。
static void WinCephCloseFile(
  LPCWSTR FileName,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);

  // 这里取得的是内嵌字段地址，下面的判空并未检查描述符是否为零。
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  if (!fdc) {
    derr << __func__ << ": missing context: " << path << dendl;
    return;
  }

  dout(20) << __func__ << " " << path << " fd: " << fdc->fd << dendl;
  // 按描述符关闭，即使路径已被改名也无需重新查找。
  int ret = ceph_close(cmount, fdc->fd);
  // 关闭回调没有状态返回值，失败只能记录，随后仍清空上下文。
  if (ret) {
    dout(2) << __func__ << " " << path
            << " failed. fd: " << fdc->fd
            << ". Error: " << ret << dendl;
  }

  // 连同只读位一起清除，后续读写会按缺失句柄处理。
  DokanFileInfo->Context = 0;
}

// 在清理阶段执行延迟删除，描述符由独立的关闭回调释放。
static void WinCephCleanup(
  LPCWSTR FileName,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);

  // 整个上下文为零时跳过删除，即使请求中带有关闭时删除标记。
  if (!DokanFileInfo->Context) {
    dout(10) << __func__ << ": missing context: " << path << dendl;
    return;
  }

  // 只有清理时仍要求删除才修改目录项，之前的许可检查没有保留名字。
  if (DokanFileInfo->DeleteOnClose) {
    dout(20) << __func__ << " DeleteOnClose: " << path << dendl;
    // 按打开时记录的类型选择操作，两种删除失败都只记日志。
    if (DokanFileInfo->IsDirectory) {
      // 预检后可能新增子项，真正删除时仍可能因目录非空失败。
      int ret = ceph_rmdir(cmount, path.c_str());
      if (ret)
        derr << __func__ << " " << path
             << ": ceph_rmdir failed. Error: " << ret << dendl;
    } else {
      // 按当前路径解除链接，已有描述符仍留给关闭回调。
      int ret = ceph_unlink(cmount, path.c_str());
      if (ret != 0) {
        derr << __func__ << " " << path
             << ": ceph_unlink failed. Error: " << ret << dendl;
      }
    }
  }
}

// 按文件字节偏移读取，返回状态与实际交付的字节数分开报告。
static NTSTATUS WinCephReadFile(
  LPCWSTR FileName,
  LPVOID Buffer,
  DWORD BufferLength,
  LPDWORD ReadLength,
  LONGLONG Offset,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // 空读在校验偏移和查找句柄之前完成，输出长度必须显式清零。
  if (!BufferLength) {
    *ReadLength = 0;
    return 0;
  }
  // 非空读取只接受明确的非负位置，不使用客户端的当前文件位置。
  if (Offset < 0) {
    dout(2) << __func__ << " " << get_path(FileName)
            << ": Invalid offset: " << Offset << dendl;
    return STATUS_INVALID_PARAMETER;
  }
  // 起点超过 1 TiB或单次超过 128 MiB 才拒绝，等于上限仍可通过。
  if (Offset > CEPH_DOKAN_MAX_FILE_SZ ||
      BufferLength > CEPH_DOKAN_MAX_IO_SZ) {
    dout(2) << "File read too large: " << get_path(FileName)
            << ". Offset: " << Offset
            << ". Buffer length: " << BufferLength << dendl;
    return STATUS_FILE_TOO_LARGE;
  }

  // 优先使用本次打开留下的描述符，以便改名后仍读取同一文件。
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  // 描述符为零时只能重新解析名字，路径可能已指向另一个文件。
  if (!fdc->fd) {
    dout(15) << __func__ << " " << get_path(FileName)
             << ". Missing context, using temporary handle." << dendl;

    string path = get_path(FileName);
    // 临时只读打开不创建文件，也不把新描述符写回上下文。
    int fd_new = ceph_open(cmount, path.c_str(), O_RDONLY, 0);
    // 打开失败时没有临时资源需要释放，直接返回映射后的错误。
    if (fd_new < 0) {
      dout(2) << __func__ << " " << path
              << ": ceph_open failed. Error: " << fd_new << dendl;
      return errno_to_ntstatus(fd_new);
    }

    // 读取使用原请求的字节范围，客户端负责缓存选择和布局换算。
    int ret = ceph_read(cmount, fd_new, (char*) Buffer, BufferLength, Offset);
    // 失败后先释放临时句柄，再返回读取错误，关闭结果不覆盖它。
    if (ret < 0) {
      dout(2) << __func__ << " " << path
              << ": ceph_read failed. Error: " << ret
              << ". Offset: " << Offset
              << "Buffer length: " << BufferLength << dendl;
      ceph_close(cmount, fd_new);
      return errno_to_ntstatus(ret);
    }
    // 成功时接受短读和文件末尾的零字节结果，随后关闭临时句柄。
    *ReadLength = ret;
    ceph_close(cmount, fd_new);
    return 0;
  } else {
    // 复用原句柄，缓存读需要等待时客户端会释放客户端锁，让完成回调取得该锁并交付数据。
    int ret = ceph_read(cmount, fdc->fd, (char*) Buffer, BufferLength, Offset);
    // 读失败时保留句柄，调用方仍可在同一上下文上发起后续操作。
    if (ret < 0) {
      dout(2) << __func__ << " " << get_path(FileName)
              << ": ceph_read failed. Error: " << ret
              << ". Offset: " << Offset
              << "Buffer length: " << BufferLength << dendl;
      return errno_to_ntstatus(ret);
    }
    // 只报告客户端实际填充的字节数，不能按缓冲区容量推算。
    *ReadLength = ret;
    return 0;
  }
}

// 将写入位置换算成明确的文件偏移，再把客户端接受的字节数交还 Dokan。
static NTSTATUS WinCephWriteFile(
  LPCWSTR FileName,
  LPCVOID Buffer,
  DWORD NumberOfBytesToWrite,
  LPDWORD NumberOfBytesWritten,
  LONGLONG Offset,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // 空写直接成功，既不查文件长度也不检查句柄写权限。
  if (!NumberOfBytesToWrite) {
    *NumberOfBytesWritten = 0;
    return 0;
  }
  // 只有偏移为负时才解释写到文件末尾的标志。
  if (Offset < 0) {
    // 追加请求需要先按当前路径取得文件长度。
    if (DokanFileInfo->WriteToEndOfFile) {
      string path = get_path(FileName);
      struct ceph_statx stbuf;
      unsigned int requested_attrs = CEPH_STATX_BASIC_STATS;

      // 读取基本属性中的字节长度，查询失败时不能猜测追加位置。
      int ret = ceph_statx(cmount, path.c_str(), &stbuf, requested_attrs, 0);
      if (ret) {
        dout(2) << __func__ << " " << path
                << ": ceph_statx failed. Error: " << ret << dendl;
        return errno_to_ntstatus(ret);
      }

      // 取长度和写入之间未加锁，并发追加可能选中同一偏移。
      Offset = stbuf.stx_size;
    } else {
      dout(2) << __func__ << " " << get_path(FileName)
            << ": Invalid offset: " << Offset << dendl;
      // 没有追加标志的负偏移不交给客户端解释。
      return STATUS_INVALID_PARAMETER;
    }
  }

  // 追加换算后再检查起点与单次写入长度，两项限制彼此独立。
  if (Offset > CEPH_DOKAN_MAX_FILE_SZ ||
      NumberOfBytesToWrite > CEPH_DOKAN_MAX_IO_SZ) {
    dout(2) << "File write too large: " << get_path(FileName)
            << ". Offset: " << Offset
            << ". Buffer length: " << NumberOfBytesToWrite
            << ". WriteToEndOfFile: " << (bool) DokanFileInfo->WriteToEndOfFile
            << dendl;
    return STATUS_FILE_TOO_LARGE;
  }
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  // 先拒绝已标为只读的句柄，避免临时重开时放宽访问模式。
  if (fdc->read_only)
    return STATUS_ACCESS_DENIED;

  // TODO: check if we still have to support missing handles.
  // According to Dokan docs, it might be related to memory mapped files, in
  // which case reads/writes can be performed between the Close/Cleanup calls.
  // 仅在缺少描述符时按路径补开，临时句柄只服务于这一笔写入。
  if (!fdc->fd) {
    string path = get_path(FileName);
    dout(15) << __func__ << " " << path
             << ". Missing context, using temporary handle." << dendl;

    // 不带创建标志，原路径已经消失时不会因补写而重建文件。
    int fd_new = ceph_open(cmount, path.c_str(), O_RDWR, 0);
    // 临时打开失败就返回该错误，不进入数据写入阶段。
    if (fd_new < 0) {
      dout(2) << __func__ << " " << path
              << ": ceph_open failed. Error: " << fd_new << dendl;
      return errno_to_ntstatus(fd_new);
    }

    // 传入文件内字节范围，走对象缓存时由 ObjectCacher 调用 Striper 按文件布局拆分。
    int ret = ceph_write(cmount, fd_new, (char*) Buffer,
                         NumberOfBytesToWrite, Offset);
    // 写失败也要关闭本次借用的描述符，向上保留写入错误。
    if (ret < 0) {
      dout(2) << __func__ << " " << path
              << ": ceph_write failed. Error: " << ret
              << ". Offset: " << Offset
              << "Buffer length: " << NumberOfBytesToWrite << dendl;
      ceph_close(cmount, fd_new);
      return errno_to_ntstatus(ret);
    }
    // 先报告实际写入量，再释放临时句柄，此处不传播关闭错误。
    *NumberOfBytesWritten = ret;
    ceph_close(cmount, fd_new);
    return 0;
  } else {
    // 启用对象缓存且持有缓冲写或延迟读写能力时，数据可能稍后才经 ObjecterWriteback 提交给 Objecter。
    int ret = ceph_write(cmount, fdc->fd, (char*) Buffer,
                         NumberOfBytesToWrite, Offset);
    // 持久句柄上的写错误直接交给 Dokan，句柄仍由关闭回调管理。
    if (ret < 0) {
      dout(2) << __func__ << " " << get_path(FileName)
              << ": ceph_write failed. Error: " << ret
              << ". Offset: " << Offset
              << "Buffer length: " << NumberOfBytesToWrite << dendl;
      return errno_to_ntstatus(ret);
    }
    // 用实际返回量报告完成，显式同步由刷缓冲区回调负责。
    *NumberOfBytesWritten = ret;
    return 0;
  }
}

// 将 Windows 刷缓冲区请求落实为针对原文件句柄的同步。
static NTSTATUS WinCephFlushFileBuffers(
  LPCWSTR FileName,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  // 缺失描述符时不能保证按名字重开的是原文件，直接报告无效句柄。
  if (!fdc->fd) {
    derr << __func__ << ": missing context: " << get_path(FileName) << dendl;
    return STATUS_INVALID_HANDLE;
  }

  // 末参为零要求同步数据及元数据，客户端等待缓存刷回时释放锁，让完成回调能持锁更新状态。
  int ret = ceph_fsync(cmount, fdc->fd, 0);
  // 即使本轮刷回成功，客户端也可能在此报告句柄积累的异步错误。
  if (ret) {
    dout(2) << __func__ << " " << get_path(FileName)
            << ": ceph_sync failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }
  return 0;
}

// 将 CephFS 基本属性转换成 Windows 句柄查询结果。
static NTSTATUS WinCephGetFileInformation(
  LPCWSTR FileName,
  LPBY_HANDLE_FILE_INFORMATION HandleFileInformation,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path << dendl;

  // 先清空输出，使未映射的字段和属性位保持零值。
  memset(HandleFileInformation, 0, sizeof(BY_HANDLE_FILE_INFORMATION));

  struct ceph_statx stbuf;
  unsigned int requested_attrs = CEPH_STATX_BASIC_STATS;
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  // 无描述符时只能按当前名字查询，路径失效就返回查询错误。
  if (!fdc->fd) {
    int ret = ceph_statx(cmount, path.c_str(), &stbuf, requested_attrs, 0);
    if (ret) {
      dout(2) << __func__ << " " << path
              << ": ceph_statx failed. Error: " << ret << dendl;
      return errno_to_ntstatus(ret);
    }
  } else {
    // 有描述符时查询已打开的文件，失败后不再改按路径查找。
    int ret = ceph_fstatx(cmount, fdc->fd, &stbuf, requested_attrs, 0);
    if (ret) {
      dout(2) << __func__ << " " << path
              << ": ceph_fstatx failed. Error: " << ret << dendl;
      return errno_to_ntstatus(ret);
    }
  }

  // 文件长度以字节计，分拆为 Windows 接口要求的两个 32 位字段。
  HandleFileInformation->nFileSizeLow = (stbuf.stx_size << 32) >> 32;
  HandleFileInformation->nFileSizeHigh = stbuf.stx_size >> 32;

  // 用元数据变更时间填创建时间，三个时间字段都只取整秒。
  to_filetime(stbuf.stx_ctime.tv_sec, &HandleFileInformation->ftCreationTime);
  to_filetime(stbuf.stx_atime.tv_sec, &HandleFileInformation->ftLastAccessTime);
  to_filetime(stbuf.stx_mtime.tv_sec, &HandleFileInformation->ftLastWriteTime);

  // 分别标识目录和普通文件，其他类型保留初始化时的零属性。
  if (S_ISDIR(stbuf.stx_mode)) {
    HandleFileInformation->dwFileAttributes |= FILE_ATTRIBUTE_DIRECTORY;
  } else if (S_ISREG(stbuf.stx_mode)) {
    HandleFileInformation->dwFileAttributes |= FILE_ATTRIBUTE_NORMAL;
  }

  // 使用同一 inode 号的高低位标识文件，硬链接共享该编号。
  HandleFileInformation->nFileIndexLow = (stbuf.stx_ino << 32) >> 32;
  HandleFileInformation->nFileIndexHigh = stbuf.stx_ino >> 32;

  // 链接数直接取自此次属性查询，与打开句柄数量无关。
  HandleFileInformation->nNumberOfLinks = stbuf.stx_nlink;
  return 0;
}

// 打开独立目录流，逐项将名字和属性交给 Dokan 的枚举回调。
static NTSTATUS WinCephFindFiles(
  LPCWSTR FileName,
  PFillFindData FillFindData, // function pointer
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path << dendl;

  struct ceph_dir_result *dirp;
  // 目录流维护本次遍历位置，不复用打开目录时保存的文件描述符。
  int ret = ceph_opendir(cmount, path.c_str(), &dirp);
  // 打开失败就返回目录查询错误，此时尚无目录流需要关闭。
  if (ret != 0) {
    dout(2) << __func__ << " " << path
            << ": ceph_mkdir failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }

  // TODO: retrieve the original case (e.g. using xattr) if configured
  // to do so.
  // TODO: provide aliases when case insensitive mounts cause collisions.
  // For example, when having test.txt and Test.txt, the latter becomes
  // TEST~1.txt
  WIN32_FIND_DATAW findData;
  int count = 0;
  // 每轮只交付一个目录项，清空复用结构以免残留前一项的属性和名字。
  while (1) {
    memset(&findData, 0, sizeof(findData));
    struct dirent result;
    struct ceph_statx stbuf;

    unsigned int requested_attrs = CEPH_STATX_BASIC_STATS;
    // 一次取得名称和基本属性，末参为空表示不要求额外返回 inode 引用。
    ret = ceph_readdirplus_r(cmount, dirp, &result, &stbuf,
                             requested_attrs,
                             0,     // no special flags used when filling attrs
                             NULL); // we're not using inodes.
    // 零表示正常读到目录末尾，退出循环后统一关闭目录流。
    if (!ret)
      break;
    // 负值直接返回错误，这条路径绕过了循环后的目录关闭操作。
    if (ret < 0) {
      dout(2) << __func__ << " " << path
              << ": ceph_readdirplus_r failed. Error: " << ret << dendl;
      return errno_to_ntstatus(ret);
    }

    // 按存储的名字转换为宽字符，复制达到上限时不会额外追加终止符。
    to_wstring(result.d_name).copy(findData.cFileName, MAX_PATH);

    // 将本项字节数拆为高低两部分，避免大文件长度被截为低位。
    findData.nFileSizeLow = (stbuf.stx_size << 32) >> 32;
    findData.nFileSizeHigh = stbuf.stx_size >> 32;

    // 枚举与单文件查询采用同一时间映射，创建时间也取自变更时间。
    to_filetime(stbuf.stx_ctime.tv_sec, &findData.ftCreationTime);
    to_filetime(stbuf.stx_atime.tv_sec, &findData.ftLastAccessTime);
    to_filetime(stbuf.stx_mtime.tv_sec, &findData.ftLastWriteTime);

    // 只为目录和普通文件填入对应的 Windows 属性位。
    if (S_ISDIR(stbuf.stx_mode)) {
      findData.dwFileAttributes |= FILE_ATTRIBUTE_DIRECTORY;
    } else if (S_ISREG(stbuf.stx_mode)) {
      findData.dwFileAttributes |= FILE_ATTRIBUTE_NORMAL;
    }

    // 每项调用一次填充函数，未检查其返回值，计数表示尝试交付的项数。
    FillFindData(&findData, DokanFileInfo);
    count++;
  }

  // 正常遍历结束后释放目录流，关闭结果不改变枚举状态。
  ceph_closedir(cmount, dirp);

  dout(20) << __func__ << " " << path
           << " found " << count << " entries." << dendl;
  return 0;
}

// 文件删除回调只做预检，最终是否解除链接取决于清理时的删除标记。
/**
 * This callback is only supposed to check if deleting a file is
 * allowed. The actual file deletion will be performed by WinCephCleanup
 */
static NTSTATUS WinCephDeleteFile(
  LPCWSTR FileName,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path << dendl;

  // 按挂载默认身份检查路径，连同查找失败在内的负值一律映射为拒绝访问。
  if (ceph_may_delete(cmount, path.c_str()) < 0) {
    return STATUS_ACCESS_DENIED;
  }

  return 0;
}

// 目录删除预检还要确认当前没有实际子项，结果只反映这次遍历。
static NTSTATUS WinCephDeleteDirectory(
  LPCWSTR FileName,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path << dendl;

  // 客户端启用权限检查时会核对父目录的写入、遍历权限和粘滞位限制。
  if (ceph_may_delete(cmount, path.c_str()) < 0) {
    return STATUS_ACCESS_DENIED;
  }

  struct ceph_dir_result *dirp;
  // 通过权限预检后再打开目录，打开失败按具体错误返回。
  int ret = ceph_opendir(cmount, path.c_str(), &dirp);
  if (ret != 0) {
    dout(2) << __func__ << " " << path
            << ": ceph_opendir failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }

  WIN32_FIND_DATAW findData;
  // 逐项寻找第一个实际子项，读到空指针便结束，未另查读取错误。
  while (1) {
    memset(&findData, 0, sizeof(findData));
    struct dirent *result = ceph_readdir(cmount, dirp);
    if (result) {
      // 跳过自身和父目录，其他任意名字都足以否决删除。
      if (strcmp(result->d_name, ".") && strcmp(result->d_name, "..")) {
        // 提前返回目录非空之前先释放目录流。
        ceph_closedir(cmount, dirp);
        dout(2) << __func__ << " " << path
                << ": directory is not empty. " << dendl;
        return STATUS_DIRECTORY_NOT_EMPTY;
      }
    } else break;
  }

  // 未发现子项时关闭目录流并通过预检，此处尚未执行删除。
  ceph_closedir(cmount, dirp);
  return 0;
}

// 通过一次 CephFS 重命名完成移动，回调没有单独处理禁止覆盖的要求。
static NTSTATUS WinCephMoveFile(
  LPCWSTR FileName, // existing file name
  LPCWSTR NewFileName,
  BOOL ReplaceIfExisting,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // 新旧路径必须采用同一套大小写规则，否则查找与落名可能不一致。
  string path = get_path(FileName);
  string new_path = get_path(NewFileName);
  dout(20) << __func__ << " " << path << " -> " << new_path << dendl;

  // 是否能替换已有目标取决于远端重命名语义，未传递 ReplaceIfExisting。
  int ret = ceph_rename(cmount, path.c_str(), new_path.c_str());
  if (ret) {
    dout(2) << __func__ << " " << path << " -> " << new_path
            << ": ceph_rename failed. Error: " << ret << dendl;
  }

  // 将重命名结果统一转换为 Dokan 状态。
  return errno_to_ntstatus(ret);
}

// 把新的文件末尾位置直接作为目标逻辑长度，允许缩短或扩展。
static NTSTATUS WinCephSetEndOfFile(
  LPCWSTR FileName,
  LONGLONG ByteOffset,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  // 没有原句柄就拒绝改长，避免按已变化的路径截断其他文件。
  if (!fdc->fd) {
    derr << __func__ << ": missing context: " << get_path(FileName) << dendl;
    return STATUS_INVALID_HANDLE;
  }

  // 按字节设置新长度，是否允许修改由客户端判断。
  int ret = ceph_ftruncate(cmount, fdc->fd, ByteOffset);
  // 截断失败时返回具体状态，原句柄仍留在上下文中。
  if (ret) {
    dout(2) << __func__ << " " << get_path(FileName)
            << ": ceph_ftruncate failed. Error: " << ret
            << " Offset: " << ByteOffset << dendl;
    return errno_to_ntstatus(ret);
  }

  return 0;
}

// 将分配大小请求中需要缩短逻辑长度的部分转换为截断操作。
static NTSTATUS WinCephSetAllocationSize(
  LPCWSTR FileName,
  LONGLONG AllocSize,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  pfd_context fdc = (pfd_context) &(DokanFileInfo->Context);
  // 分配大小比较和截断都依赖同一描述符，缺失时直接失败。
  if (!fdc->fd) {
    derr << __func__ << ": missing context: " << get_path(FileName) << dendl;
    return STATUS_INVALID_HANDLE;
  }

  struct ceph_statx stbuf;
  unsigned int requested_attrs = CEPH_STATX_BASIC_STATS;
  // 先取得当前逻辑字节数，属性查询失败就放弃比较。
  int ret = ceph_fstatx(cmount, fdc->fd, &stbuf, requested_attrs, 0);
  if (ret) {
    dout(2) << __func__ << " " << get_path(FileName)
            << ": ceph_fstatx failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }

  // 比较前转为无符号数，负的分配值会按很大的正数参与判断。
  if ((unsigned long long) AllocSize < stbuf.stx_size) {
    // 只在请求值较小时截短文件，查询和截断之间可能有其他写入。
    int ret = ceph_ftruncate(cmount, fdc->fd, AllocSize);
    // 截断失败时保留客户端错误，不能按无需扩容的情况返回成功。
    if (ret) {
      dout(2) << __func__ << " " << get_path(FileName)
              << ": ceph_ftruncate failed. Error: " << ret << dendl;
      return errno_to_ntstatus(ret);
    }
    return 0;
  }
  // 分配值不小于文件长度时直接成功，没有向 CephFS 预留空间。
  return 0;
}

// 接受属性设置请求但不改动远端属性，成功状态只表示回调已返回。
static NTSTATUS WinCephSetFileAttributes(
  LPCWSTR FileName,
  DWORD FileAttributes,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);
  dout(20) << __func__ << " (stubbed) " << path << dendl;
  return 0;
}

// 把各个可选的 Windows 时间字段组合成一次按路径更新的请求。
static NTSTATUS WinCephSetFileTime(
  LPCWSTR FileName,
  CONST FILETIME* CreationTime,
  CONST FILETIME* LastAccessTime,
  CONST FILETIME* LastWriteTime,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // TODO: as per a previous inline comment, this might cause problems
  // with some apps such as MS Office (different error code than expected
  // or ctime issues probably). We might allow disabling it.
  string path = get_path(FileName);
  dout(20) << __func__ << " " << path << dendl;

  // 清零使纳秒部分保持为零，掩码决定哪些秒值会提交。
  struct ceph_statx stbuf = { 0 };
  int mask = 0;
  // 仅当调用方提供创建时间时才请求设置元数据变更时间。
  if (CreationTime) {
    mask |= CEPH_SETATTR_CTIME;
    // On Windows, st_ctime is the creation time while on Linux it's the time
    // of the last metadata change. We'll try to stick with the Windows
    // semantics, although this might be overridden by Linux hosts.
    // 将 Windows 时间转换到 Unix 纪元，舍去亚秒精度。
    to_unix_time(*CreationTime, &stbuf.stx_ctime.tv_sec);
  }
  // 未提供访问时间时不置对应位，避免把初始零值写回。
  if (LastAccessTime) {
    mask |= CEPH_SETATTR_ATIME;
    // 访问时间单独换算为整秒，不从修改时间推导。
    to_unix_time(*LastAccessTime, &stbuf.stx_atime.tv_sec);
  }
  // 最后写入时间对应内容修改时间，可以独立于访问时间更新。
  if (LastWriteTime) {
    mask |= CEPH_SETATTR_MTIME;
    // 转换后填入修改时间字段，纳秒仍保持为零。
    to_unix_time(*LastWriteTime, &stbuf.stx_mtime.tv_sec);
  }

  // 即使三个指针均为空也会传入零掩码，结果由客户端返回。
  int ret = ceph_setattrx(cmount, path.c_str(), &stbuf, mask, 0);
  // 更新失败按单次请求报告错误，不再逐字段重试。
  if (ret) {
    dout(2) << __func__ << " " << path
            << ": ceph_setattrx failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }
  return 0;
}

// 此回调接受安全描述符但不写入 CephFS，不能据返回值推断权限已改变。
static NTSTATUS WinCephSetFileSecurity(
  LPCWSTR FileName,
  PSECURITY_INFORMATION SecurityInformation,
  PSECURITY_DESCRIPTOR SecurityDescriptor,
  ULONG SecurityDescriptorLength,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  string path = get_path(FileName);
  dout(20) << __func__ << " (stubbed) " << path << dendl;
  // TODO: Windows ACLs are ignored. At the moment, we're reporting this
  // operation as successful to avoid breaking applications. We might consider
  // making this behavior configurable.
  return 0;
}

// 用启动时确定的卷标、序列号和命名策略回答 Windows 卷查询。
static NTSTATUS WinCephGetVolumeInformation(
  LPWSTR VolumeNameBuffer,
  DWORD VolumeNameSize,
  LPDWORD VolumeSerialNumber,
  LPDWORD MaximumComponentLength,
  LPDWORD FileSystemFlags,
  LPWSTR FileSystemNameBuffer,
  DWORD FileSystemNameSize,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  // 最多复制调用方给出的宽字符数，字符串复制本身不附加终止符。
  g_cfg->win_vol_name.copy(VolumeNameBuffer, VolumeNameSize);
  *VolumeSerialNumber = g_cfg->win_vol_serial;
  // 配置名虽指路径长度，此接口返回的是单个路径分量的上限。
  *MaximumComponentLength = g_cfg->max_path_len;

  // 卷声明支持持久访问控制列表，但安全设置回调没有写入 Windows 权限。
  *FileSystemFlags =
    FILE_SUPPORTS_REMOTE_STORAGE |
    FILE_UNICODE_ON_DISK |
    FILE_PERSISTENT_ACLS;

  // 只有保留原始路径拼写的挂载才声明区分大小写和保留名称大小写。
  if (g_cfg->case_sensitive) {
    *FileSystemFlags |=
      FILE_CASE_SENSITIVE_SEARCH |
      FILE_CASE_PRESERVED_NAMES;
  }

  // 文件系统名固定为 Ceph，与用户可配置的卷标分开返回。
  wcscpy(FileSystemNameBuffer, L"Ceph");
  return 0;
}

// 将挂载根的文件系统块统计换成 Windows 要求的字节计数。
static NTSTATUS WinCephGetDiskFreeSpace(
  PULONGLONG FreeBytesAvailable,
  PULONGLONG TotalNumberOfBytes,
  PULONGLONG TotalNumberOfFreeBytes,
  PDOKAN_FILE_INFO DokanFileInfo)
{
  struct statvfs vfsbuf;
  // 这里的根受本次挂载子树限制，统计失败时不填充容量输出。
  int ret = ceph_statfs(cmount, "/", &vfsbuf);
  if (ret) {
    derr << "ceph_statfs failed. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);;
  }

  // 可用和总空闲均采用空闲块数，未单独采用非特权用户可用块数。
  *FreeBytesAvailable   = vfsbuf.f_bsize * vfsbuf.f_bfree;
  *TotalNumberOfBytes   = vfsbuf.f_bsize * vfsbuf.f_blocks;
  *TotalNumberOfFreeBytes = vfsbuf.f_bsize * vfsbuf.f_bfree;

  return 0;
}

// 移除 Windows 上已有的挂载点，无需另建 CephFS 客户端连接。
int do_unmap(wstring& mountpoint) {
  // Dokan 返回假值时统一报告参数错误，未区分具体移除原因。
  if (!DokanRemoveMountPoint(mountpoint.c_str())) {
    wcerr << "Couldn't remove the specified CephFS mount: "
          << mountpoint << std::endl;
    return -EINVAL;
  }
  return 0;
}

// 供 Dokan 卸载通知和进程退出路径共用的远端卸载入口。
int cleanup_mount() {
  // 已经卸载后再次调用会得到未连接错误，这里仍将结果返回给调用者。
  int ret = ceph_unmount(cmount);
  if (ret)
    derr << "Couldn't perform clean unmount. Error: " << ret << dendl;
  else
    dout(0) << "Unmounted." << dendl;
  return ret;
}

// Windows 端卸载通知到达后尝试释放远端挂载。
static NTSTATUS WinCephUnmount(
  PDOKAN_FILE_INFO  DokanFileInfo)
{
  // 忽略清理返回码，Dokan 看到的卸载回调状态始终为成功。
  cleanup_mount();
  // TODO: consider propagating unmount errors to Dokan.
  return 0;
}

// 控制台事件决定是否经正常进程退出路径触发卸载。
BOOL WINAPI ConsoleHandler(DWORD dwType)
{
  switch(dwType) {
  case CTRL_C_EVENT:
    dout(0) << "Received ctrl-c." << dendl;
    // 正常退出会调用此前已登记的退出处理函数。
    exit(0);
  case CTRL_BREAK_EVENT:
    dout(0) << "Received break event." << dendl;
    break;
  default:
    dout(0) << "Received console event: " << dwType << dendl;
  }
  return TRUE;
}

// 进程正常退出时再次尝试卸载，可能晚于 Dokan 的卸载通知。
static void unmount_atexit(void)
{
  cleanup_mount();
}

// 未指定卷序列号时，从当前集群和文件系统标识中各取十六位。
NTSTATUS get_volume_serial(PDWORD serial) {
  // 取得集群内的文件系统编号，下面直接使用低位，未单独检查负值。
  int64_t fs_cid = ceph_get_fs_cid(cmount);

  char fsid_str[64] = { 0 };
  // 在挂载根读取集群标识的文本形式，以区分不同集群的文件系统。
  int ret = ceph_getxattr(cmount, "/", "ceph.cluster_fsid",
                          fsid_str, sizeof(fsid_str));
  // 获取扩展属性失败时保留其错误类别，交给映射入口处理。
  if (ret < 0) {
    dout(2) << "Coudln't retrieve the cluster fsid. Error: " << ret << dendl;
    return errno_to_ntstatus(ret);
  }

  uuid_d fsid;
  // 文本必须能解析为 UUID，否则无法生成卷标识。
  if (!fsid.parse(fsid_str)) {
    dout(2) << "Couldn't parse cluster fsid" << dendl;
    return STATUS_INTERNAL_ERROR;
  }

  // We're generating a volume serial number by concatenating the last 16 bits
  // of the filesystem id and the cluster fsid.
  // 实际读取 UUID 起始两个字节作为高半部，低半部取文件系统编号的低十六位。
  *serial = ((*(uint16_t*) fsid.bytes() & 0xffff) << 16) | (fs_cid & 0xffff);

  return 0;
}

// 先挂载 CephFS 子树并准备卷信息，再让 Dokan 分派 Windows 请求。
int do_map() {
  // 每次映射单独分配回调表和选项，二者都要存活到映射循环返回。
  PDOKAN_OPERATIONS dokan_operations =
      (PDOKAN_OPERATIONS) malloc(sizeof(DOKAN_OPERATIONS));
  PDOKAN_OPTIONS dokan_options =
      (PDOKAN_OPTIONS) malloc(sizeof(DOKAN_OPTIONS));
  // 任一分配失败就提前退出，已单独分配成功的另一块不会走到末尾释放处。
  if (!dokan_operations || !dokan_options) {
    derr << "Not enough memory" << dendl;
    return -ENOMEM;
  }

  // 先转换本地挂载选项，失败时直接返回，尚未连接 CephFS。
  int r = set_dokan_options(g_cfg, dokan_options);
  if (r) {
    return r;
  }

  // 未实现的回调保持为空，文件和目录都从同一创建入口进入。
  ZeroMemory(dokan_operations, sizeof(DOKAN_OPERATIONS));
  dokan_operations->ZwCreateFile = WinCephCreateFile;
  // 清理负责延迟删除，关闭负责释放文件描述符，两者独立注册。
  dokan_operations->Cleanup = WinCephCleanup;
  dokan_operations->CloseFile = WinCephCloseFile;
  // 读写与显式同步分开注册，写回调返回不代表同步回调已执行。
  dokan_operations->ReadFile = WinCephReadFile;
  dokan_operations->WriteFile = WinCephWriteFile;
  dokan_operations->FlushFileBuffers = WinCephFlushFileBuffers;
  // 单文件查询和目录遍历分别生成 Windows 所需的属性结构。
  dokan_operations->GetFileInformation = WinCephGetFileInformation;
  dokan_operations->FindFiles = WinCephFindFiles;
  dokan_operations->SetFileAttributes = WinCephSetFileAttributes;
  dokan_operations->SetFileTime = WinCephSetFileTime;
  // 删除回调只预检，改名回调则直接修改远端目录项。
  dokan_operations->DeleteFile = WinCephDeleteFile;
  dokan_operations->DeleteDirectory = WinCephDeleteDirectory;
  dokan_operations->MoveFile = WinCephMoveFile;
  // 逻辑长度与分配长度采用不同的扩展策略。
  dokan_operations->SetEndOfFile = WinCephSetEndOfFile;
  dokan_operations->SetAllocationSize = WinCephSetAllocationSize;
  dokan_operations->SetFileSecurity = WinCephSetFileSecurity;
  // 空间统计按需查询，卷标和序列号读取启动时准备的配置。
  dokan_operations->GetDiskFreeSpace = WinCephGetDiskFreeSpace;
  dokan_operations->GetVolumeInformation = WinCephGetVolumeInformation;
  // 收到本地卸载通知时尝试卸载共享的 CephFS 客户端。
  dokan_operations->Unmounted = WinCephUnmount;

  // 复用全局 Ceph 上下文创建挂载实例，此处未检查创建返回码。
  ceph_create_with_context(&cmount, g_ceph_context);

  // 将远端子目录设为客户端根，后续回调无需再手动拼接根前缀。
  r = ceph_mount(cmount, g_cfg->root_path.c_str());
  // 挂载失败时直接转换错误，不会启动 Dokan 请求循环。
  if (r) {
    derr << "ceph_mount failed. Error: " << r << dendl;
    return errno_to_ntstatus(r);
  }

  // 用户未指定卷标时才查询配置中的文件系统名。
  if (g_cfg->win_vol_name.empty()) {
    string ceph_fs_name = g_conf().get_val<string>("client_fs");

    g_cfg->win_vol_name = L"Ceph";
    // 仅在配置了名字时追加后缀，否则保留基础卷标。
    if (!ceph_fs_name.empty()) {
      g_cfg->win_vol_name += L" - " + to_wstring(ceph_fs_name);
    }
  }

  // 未指定或显式传零都需要在已挂载的客户端上派生序列号。
  if (!g_cfg->win_vol_serial) {
    // 生成失败统一返回参数错误，此时尚未登记退出卸载函数。
    if (get_volume_serial(&g_cfg->win_vol_serial)) {
      return -EINVAL;
    }
  }

  if (g_cfg->max_path_len > 260) {
    dout(0) << "maximum path length set to " << g_cfg->max_path_len 
            << ". Some Windows utilities may not be able to handle "
            << "paths that exceed MAX_PATH (260) characters. "
            << "CreateDirectoryW, used by Powershell, has also been "
            << "observed to fail when paths exceed 16384 characters."
            << dendl;
  }

  // 卷信息就绪后登记退出清理，覆盖控制台触发的正常退出。
  atexit(unmount_atexit);
  dout(0) << "Mounted cephfs directory: " << g_cfg->root_path.c_str()
          <<". Mountpoint: " << to_string(g_cfg->mountpoint) << dendl;

  // 初始化 Dokan 运行环境后才能把选项和回调表交给主循环。
  DokanInit();

  // 主循环返回后才释放回调表，下面各状态分支只记录结果。
  DWORD status = DokanMain(dokan_options, dokan_operations);
  switch (static_cast<int>(status)) {
  case DOKAN_SUCCESS:
    dout(2) << "Dokan has returned successfully" << dendl;
    break;
  case DOKAN_ERROR:
    derr << "Received generic dokan error." << dendl;
    break;
  case DOKAN_DRIVE_LETTER_ERROR:
    derr << "Invalid drive letter or mountpoint." << dendl;
    break;
  case DOKAN_DRIVER_INSTALL_ERROR:
    derr << "Can't initialize Dokan driver." << dendl;
    break;
  case DOKAN_START_ERROR:
    derr << "Dokan failed to start" << dendl;
    break;
  case DOKAN_MOUNT_ERROR:
    derr << "Dokan mount error." << dendl;
    break;
  case DOKAN_MOUNT_POINT_ERROR:
    derr << "Invalid mountpoint." << dendl;
    break;
  default:
    derr << "Unknown Dokan error: " << status << dendl;
    break;
  }

  // 无论主循环返回何种状态，都先关闭 Dokan 再释放两块本地结构。
  DokanShutdown();

  free(dokan_options);
  free(dokan_operations);
  // 到达这里一律返回成功，主循环的错误状态没有传回主程序。
  return 0;
}

// 依据映射或移除命令选择 Ceph 客户端的进程初始化方式。
boost::intrusive_ptr<CephContext> do_global_init(
  int argc, const char **argv, Command cmd)
{
  // 前一轮解析消耗了通用选项，这里从原始参数重新构造完整向量。
  auto args = argv_to_vec(argc, argv);

  code_environment_t code_env;
  int flags;

  switch (cmd) {
    // 常驻映射采用非特权守护进程默认设置。
    case Command::Map:
      code_env = CODE_ENVIRONMENT_DAEMON;
      flags = CINIT_FLAG_UNPRIVILEGED_DAEMON_DEFAULTS;
      break;
    default:
      // 移除映射只需本地操作，工具模式跳过监视器配置读取。
      code_env = CODE_ENVIRONMENT_UTILITY;
      flags = CINIT_FLAG_NO_MON_CONFIG;
      break;
  }

  // 预初始化先装入客户端配置，供后续判断后台运行选项。
  global_pre_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT, code_env, flags);
  // Avoid cluttering the console when spawning a mapping that will run
  // in the background.
  // 请求后台运行时禁止全局初始化再执行守护进程动作。
  if (g_conf()->daemonize) {
    flags |= CINIT_FLAG_NO_DAEMON_ACTIONS;
  }
  // 沿用预初始化结果完成全局客户端环境设置。
  auto cct = global_init(NULL, args, CEPH_ENTITY_TYPE_CLIENT,
                         code_env, flags, FALSE);

  // There's no fork on Windows, we should be safe calling this anytime.
  // 完成公共组件初始化后再按全局配置切换工作目录。
  common_init_finish(g_ceph_context);
  global_init_chdir(g_ceph_context);

  return cct;
}

// 解析命令并在映射期间持有全局上下文，移除命令只使用本地挂载点。
int main(int argc, const char** argv)
{
  SetConsoleOutputCP(CP_UTF8);

  // 控制台事件处理器注册失败就退出，此时尚未分配挂载资源。
  if (!SetConsoleCtrlHandler((PHANDLER_ROUTINE)ConsoleHandler, TRUE)) {
    cerr << "Couldn't initialize console event handler." << std::endl;
    return -EINVAL;
  }

  // 使用默认配置承接参数覆盖，映射回调也通过该指针访问配置。
  g_cfg = new Config;

  Command cmd = Command::None;
  auto args = argv_to_vec(argc, argv);
  std::ostringstream err_msg;
  // 先分离命令和映射参数，解析失败时不初始化 Ceph 客户端。
  int r = parse_args(args, &err_msg, &cmd, g_cfg);
  if (r) {
    std::cerr << err_msg.str() << std::endl;
    return r;
  }

  switch (cmd) {
    case Command::Version:
      std::cout << pretty_version_to_str() << std::endl;
      return 0;
    case Command::Help:
      print_usage();
      return 0;
    default:
      break;
  }

  // 保留上下文引用直到所选命令返回。
  auto cct = do_global_init(argc, argv, cmd);

  switch (cmd) {
    // 映射命令进入请求循环，移除命令按原挂载点通知 Dokan。
    case Command::Map:
      return do_map();
    case Command::Unmap:
      return do_unmap(g_cfg->mountpoint);
    default:
      print_usage();
      break;
  }

  return 0;
}
