// -*- mode:C++; tab-width:8; c-basic-offset:2; indent-tabs-mode:nil -*- 
// vim: ts=8 sw=2 sts=2 expandtab

/*
 * Ceph - scalable distributed file system
 *
 * Copyright (C) 2012 Inktank Storage, Inc.
 *
 * This is free software; you can redistribute it and/or
 * modify it under the terms of the GNU Lesser General Public
 * License version 2.1, as published by the Free Software 
 * Foundation.  See file COPYING.
 * 
 */

#ifndef _WIN32
#include <sys/utsname.h>
#endif

#include <cstdlib>
#include <fstream>
#include <iterator>
#include <vector>
#include <boost/algorithm/string.hpp>

#include "acconfig.h"
#include "include/compat.h"
#include "include/util.h"
#include "common/debug.h"
#include "common/errno.h"
#include "common/version.h"

#ifdef HAVE_SYS_VFS_H
#include <sys/vfs.h>
#endif

#if defined(__APPLE__) || defined(__FreeBSD__)
#include <sys/param.h>
#include <sys/mount.h>
#if defined(__APPLE__)
#include <sys/types.h>
#include <sys/sysctl.h>
#endif
#endif

#include <string>

#include <stdio.h>

using std::list;
using std::map;
using std::string;

using ceph::bufferlist;
using ceph::Formatter;

// get_fs_stats 同步查询路径所在文件系统，查询失败时保留调用方原有的统计值。
// 非 Windows 实现拒绝空指针，statfs 失败返回负 errno；Windows 将磁盘查询失败统一映射为 -EINVAL。
// statfs 用块大小换算字节，已用量扣除全部空闲块，可用量只计普通用户可用的块。
// Windows 分别读取总空闲字节和调用者可用字节，配额可能使两者不同。
// 两端都以总量非零为前提，将可用百分比截成整数，结果不高于临界值时监视器拒绝启动。
#ifndef _WIN32
int get_fs_stats(ceph_data_stats_t &stats, const char *path)
{
  if (!path)
    return -EINVAL;

  struct statfs stbuf;
  int err = ::statfs(path, &stbuf);
  if (err < 0) {
    return -errno;
  }

  stats.byte_total = stbuf.f_blocks * stbuf.f_bsize;
  stats.byte_used = (stbuf.f_blocks - stbuf.f_bfree) * stbuf.f_bsize;
  stats.byte_avail = stbuf.f_bavail * stbuf.f_bsize;
  stats.avail_percent = (((float)stats.byte_avail/stats.byte_total)*100);
  return 0;
}
#else
int get_fs_stats(ceph_data_stats_t &stats, const char *path)
{
  ULARGE_INTEGER avail_bytes, total_bytes, total_free_bytes;

  if (!GetDiskFreeSpaceExA(path, &avail_bytes,
                           &total_bytes, &total_free_bytes)) {
    return -EINVAL;
  }

  stats.byte_total = total_bytes.QuadPart;
  stats.byte_used = total_bytes.QuadPart - total_free_bytes.QuadPart;
  // may not be equal to total_free_bytes due to quotas
  stats.byte_avail = avail_bytes.QuadPart;
  stats.avail_percent = ((float)stats.byte_avail / stats.byte_total) * 100;
  return 0;
}
#endif

// 在可写的行缓冲区内裁剪字段，返回指向原缓冲区内部的指针。
static char* value_sanitize(char *value)
{
  // 从等号后跳过连续的空白和双引号，内部的空格仍属于发行版名称。
  while (isspace(*value) || *value == '"')
    value++;

  // 从字符串终止符前一位回扫，去掉行末换行、空白和引号。
  char* end = value + strlen(value) - 1;
  while (end > value && (isspace(*end) || *end == '"'))
    end--;

  // 在保留内容之后就地截断，后续构造字符串时无需另传长度。
  *(end + 1) = '\0';

  return value;
}

// 将匹配行首前缀的值写入指定元数据键，返回值只表示前缀是否命中。
static bool value_set(char *buf, const char *prefix,
		      map<string, string> *pm, const char *key)
{
  // 前缀包含等号，避免把名称相似的字段也当成目标字段。
  if (strncmp(buf, prefix, strlen(prefix))) {
    return false;
  }

  // 在下一次读行覆盖缓冲区之前复制文本，同一键再次命中时以后一次为准。
  (*pm)[key] = value_sanitize(buf + strlen(prefix));
  return true;
}

// 从调用者持有的文件流提取发行版字段，流的关闭仍由打开方负责。
static void file_values_parse(const map<string, string>& kvm, FILE *fp, map<string, string> *m, CephContext *cct) {
  // 每次读取复用同一块栈空间，超过单次读取容量的行会分段匹配。
  char buf[512];
  // 到达文件末尾或读取失败都结束扫描，已经写入的字段保留。
  while (fgets(buf, sizeof(buf) - 1, fp) != NULL) {
    // 映射的键是上报字段名，值是文件中的前缀，命中后仍继续检查同一段的其他前缀。
    for (auto& kv : kvm) {
      if (value_set(buf, kv.second.c_str(), m, kv.first.c_str()))
        continue;
    }
  }
}

// 只有 Linux 打开发行版文件失败会返回假，返回真仍可能缺少字段。
static bool os_release_parse(map<string, string> *m, CephContext *cct)
{
  // Linux 将 ID、PRETTY_NAME、VERSION_ID 分别映射为发行版标识、描述和版本，扫描结束后关闭文件。
  // FreeBSD 在 uname 成功时用系统名、版本描述和发行号补齐对应键，insert 保留已有值。
#if defined(__linux__)
  static const map<string, string> kvm = {
    { "distro", "ID=" },
    { "distro_description", "PRETTY_NAME=" },
    { "distro_version", "VERSION_ID=" }
  };

  FILE *fp = fopen("/etc/os-release", "r");
  if (!fp) {
    int ret = -errno;
    lderr(cct) << "os_release_parse - failed to open /etc/os-release: " << cpp_strerror(ret) << dendl;
    return false;
  }

  file_values_parse(kvm, fp, m, cct);

  fclose(fp);
#elif defined(__FreeBSD__)
  struct utsname u;
  int r = uname(&u);
  if (!r) {
     m->insert(std::make_pair("distro", u.sysname));
     m->insert(std::make_pair("distro_description", u.version));
     m->insert(std::make_pair("distro_version", u.release));
  }
#endif

  return true;
}

// 发行版信息缺失只记日志，调用方仍能上报已经取得的其他元数据。
static void distro_detect(map<string, string> *m, CephContext *cct)
{
  // 文件打开失败后仍检查目标映射，区分数据源不可用和具体字段缺失。
  if (!os_release_parse(m, cct)) {
    lderr(cct) << "distro_detect - /etc/os-release is required" << dendl;
  }

  // 只检查标识和描述的键是否存在，空字符串也算存在，版本键不参与检查。
  for (const char* rk: {"distro", "distro_description"}) {
    if (m->find(rk) == m->end())
      lderr(cct) << "distro_detect - can't detect " << rk << dendl;
  }
}

// 读取 Linux cgroup v1 的内存上限字节数，其他平台返回零且不改写输出参数。
int get_cgroup_memory_limit(uint64_t *limit)
{
  // 打开失败直接返回负 errno，打开后读不到首行则以 -EINVAL 转到统一关闭文件的出口。
  // 数字解析失败仅设置错误码，后面仍会使用未赋值的 value，调用方不能依赖失败时的输出。
  // 成功解析后将约定的无限制值折算为零，其他数值按字节传回。
#if defined(__linux__)
  // /sys/fs/cgroup/memory/memory.limit_in_bytes

  // the magic value 9223372036854771712 or 0x7ffffffffffff000
  // appears to mean no limit.
  FILE *f = fopen(PROCPREFIX "/sys/fs/cgroup/memory/memory.limit_in_bytes", "r");
  if (!f) {
    return -errno;
  }
  char buf[100];
  int ret = 0;
  long long value;
  char *line = fgets(buf, sizeof(buf), f);
  if (!line) {
    ret = -EINVAL;
    goto out;
  }
  if (sscanf(line, "%lld", &value) != 1) {
    ret = -EINVAL;
  }
  if (value == 0x7ffffffffffff000) {
    *limit = 0;  // no limit
  } else {
    *limit = value;
  }
out:
  fclose(f);
  return ret;
#else
  return 0;
#endif
}

// Windows 动态查找 RtlGetVersion，加载、查找或调用失败均返回 -EINVAL，加载成功后各路径都释放库引用。
#ifdef _WIN32
int get_windows_version(POSVERSIONINFOEXW ver) {
  using  get_version_func_t = DWORD (WINAPI *)(OSVERSIONINFOEXW*);

  // We'll load the library directly to avoid depending on the NTDDK.
  HMODULE ntdll_lib = LoadLibraryW(L"Ntdll.dll");
  if (!ntdll_lib) {
    return -EINVAL;
  }

  // The standard "GetVersion" returned values depend on the application
  // manifest. We'll get the "real" version by using the Rtl* version.
  auto get_version_func = (
    get_version_func_t)GetProcAddress(ntdll_lib, "RtlGetVersion");
  int ret = 0;
  if (!get_version_func || get_version_func(ver)) {
    // RtlGetVersion returns non-zero values in case of errors.
    ret = -EINVAL;
  }

  FreeLibrary(ntdll_lib);
  return ret;
}
#endif

// 将本机元数据写入调用方的映射，MDS 在启动信标中复制这份映射并交给消息层编码。
void collect_sys_info(map<string, string> *m, CephContext *cct)
{
  // version
  // 先记录 Ceph 完整版本、短版本和发行代号，平台信息查询失败也能保留这些键。
  (*m)["ceph_version"] = pretty_version_to_str();
  (*m)["ceph_version_short"] = ceph_version_to_str();
  (*m)["ceph_release"] = ceph_release_to_str();

  // 非 Windows 平台只在 uname 成功时写入系统名、内核发行号与描述、主机名和架构。
  // Windows 先设置版本结构大小，未检查版本查询结果就拼接主次版本和构建号。
  // Windows 另取计算机名和原生架构，未列出的处理器类型统一写为 unknown。
  #ifndef _WIN32
  // kernel info
  struct utsname u;
  int r = uname(&u);
  if (r >= 0) {
    (*m)["os"] = u.sysname;
    (*m)["kernel_version"] = u.release;
    (*m)["kernel_description"] = u.version;
    (*m)["hostname"] = u.nodename;
    (*m)["arch"] = u.machine;
  }
  #else
  OSVERSIONINFOEXW ver = {0};
  ver.dwOSVersionInfoSize = sizeof(ver);
  get_windows_version(&ver);

  char version_str[64];
  snprintf(version_str, 64, "%lu.%lu (%lu)",
           ver.dwMajorVersion, ver.dwMinorVersion, ver.dwBuildNumber);

  char hostname[64];
  DWORD hostname_sz = sizeof(hostname);
  GetComputerNameA(hostname, &hostname_sz);

  SYSTEM_INFO sys_info;
  const char* arch_str;
  GetNativeSystemInfo(&sys_info);

  switch (sys_info.wProcessorArchitecture) {
    case PROCESSOR_ARCHITECTURE_AMD64:
      arch_str = "x86_64";
      break;
    case PROCESSOR_ARCHITECTURE_INTEL:
      arch_str = "x86";
      break;
    case PROCESSOR_ARCHITECTURE_ARM:
      arch_str = "arm";
      break;
    default:
      arch_str = "unknown";
      break;
  }

  (*m)["os"] = "Windows";
  (*m)["kernel_version"] = version_str;
  (*m)["kernel_description"] = version_str;
  (*m)["hostname"] = hostname;
  (*m)["arch"] = arch_str;
  #endif

  // but wait, am i in a container?
  // 以下三个环境变量只要有一个存在就进入容器分支，即使其值为空。
  bool in_container = false;

  // 将环境变量内容复制进映射，消息无需持有环境区的指针。
  if (const char *pod_name = getenv("POD_NAME")) {
    (*m)["pod_name"] = pod_name;
    in_container = true;
  }
  // 容器名可独立于 Pod 名上报，因此每个变量都单独读取。
  if (const char *container_name = getenv("CONTAINER_NAME")) {
    (*m)["container_name"] = container_name;
    in_container = true;
  }
  // 即使只提供镜像信息，也会继续查找宿主节点和命名空间。
  if (const char *container_image = getenv("CONTAINER_IMAGE")) {
    (*m)["container_image"] = container_image;
    in_container = true;
  }
  // 单独设置 NODE_NAME 或 POD_NAMESPACE 不会触发容器元数据改写。
  if (in_container) {
    // 有节点名时先保存容器内看到的主机名，再让 hostname 指向宿主节点。
    if (const char *node_name = getenv("NODE_NAME")) {
      (*m)["container_hostname"] = (*m)["hostname"];
      (*m)["hostname"] = node_name;
    }
    // 缺少节点名不影响记录 Pod 所在的命名空间。
    if (const char *ns = getenv("POD_NAMESPACE")) {
      (*m)["pod_namespace"] = ns;
    }
  }

  // 苹果平台分别查询物理内存、交换区和处理器，成功的内存读数直接以字节写入带 kb 后缀的键。
  // 其他非 Windows 平台从 meminfo 选取分成三段的 MemTotal 和 SwapTotal 行，只保存数值段。
  // 内存上限预置为零，只有查询成功且字节数为正才另写 mem_cgroup_limit，避免覆盖主机总量。
  // cpuinfo 只取首个由一个冒号分隔的 model name，去掉键值两端空白，文件流离开作用域即关闭。
#ifdef __APPLE__
  // memory
  {
    uint64_t size;
    size_t len = sizeof(size);
    r = sysctlbyname("hw.memsize", &size, &len, NULL, 0);
    if (r == 0) {
      (*m)["mem_total_kb"] = std::to_string(size);
    }
  }
  {
    xsw_usage vmusage;
    size_t len = sizeof(vmusage);
    r = sysctlbyname("vm.swapusage", &vmusage, &len, NULL, 0);
    if (r == 0) {
      (*m)["mem_swap_kb"] = std::to_string(vmusage.xsu_total);
    }
  }
  // processor
  {
    char buf[100];
    size_t len = sizeof(buf);
    r = sysctlbyname("machdep.cpu.brand_string", buf, &len, NULL, 0);
    if (r == 0) {
      buf[len - 1] = '\0';
      (*m)["cpu"] = buf;
    }
  }
#elif !defined(_WIN32)
  // memory
  if (std::ifstream f{PROCPREFIX "/proc/meminfo"}; !f.fail()) {
    for (std::string line; std::getline(f, line); ) {
      std::vector<string> parts;
      boost::split(parts, line, boost::is_any_of(":\t "), boost::token_compress_on);
      if (parts.size() != 3) {
	continue;
      }
      if (parts[0] == "MemTotal") {
	(*m)["mem_total_kb"] = parts[1];
      } else if (parts[0] == "SwapTotal") {
	(*m)["mem_swap_kb"] = parts[1];
      }
    }
  }
  uint64_t cgroup_limit = 0;
  if (get_cgroup_memory_limit(&cgroup_limit) == 0 &&
      cgroup_limit > 0) {
    (*m)["mem_cgroup_limit"] = std::to_string(cgroup_limit);
  }

  // processor
  if (std::ifstream f{PROCPREFIX "/proc/cpuinfo"}; !f.fail()) {
    for (std::string line; std::getline(f, line); ) {
      std::vector<string> parts;
      boost::split(parts, line, boost::is_any_of(":"));
      if (parts.size() != 2) {
	continue;
      }
      boost::trim(parts[0]);
      boost::trim(parts[1]);
      if (parts[0] == "model name") {
	(*m)["cpu"] = parts[1];
	break;
      }
    }
  }
#endif
  // distro info
  // 最后补充发行版信息，前面取得的系统和容器字段无需等待发行版检测成功。
  distro_detect(m, cct);
}

void dump_services(Formatter* f, const map<string, list<int> >& services, const char* type)
{
  ceph_assert(f);

  f->open_object_section(type);
  for (auto host = services.begin();
       host != services.end(); ++host) {
    f->open_array_section(host->first.c_str());
    const list<int>& hosted = host->second;
    for (auto s = hosted.cbegin();
	 s != hosted.cend(); ++s) {
      f->dump_int(type, *s);
    }
    f->close_section();
  }
  f->close_section();
}

void dump_services(Formatter* f, const map<string, list<string> >& services, const char* type)
{
  ceph_assert(f);

  f->open_object_section(type);
  for (const auto& host : services) {
    f->open_array_section(host.first.c_str());
    const auto& hosted = host.second;
    for (const auto& s : hosted) {
      f->dump_string(type, s);
    }
    f->close_section();
  }
  f->close_section();
}

// If non-printable characters found then convert bufferlist to
// base64 encoded string indicating whether it did.
string cleanbin(bufferlist &bl, bool &base64, bool show)
{
  bufferlist::iterator it;
  for (it = bl.begin(); it != bl.end(); ++it) {
    if (iscntrl(*it))
      break;
  }
  if (it == bl.end()) {
    base64 = false;
    string result(bl.c_str(), bl.length());
    return result;
  }

  bufferlist b64;
  bl.encode_base64(b64);
  string encoded(b64.c_str(), b64.length());
  if (show)
    encoded = "Base64:" + encoded;
  base64 = true;
  return encoded;
}

// If non-printable characters found then convert to "Base64:" followed by
// base64 encoding
string cleanbin(string &str)
{
  bool base64;
  bufferlist bl;
  bl.append(str);
  string result = cleanbin(bl, base64, true);
  return result;
}

std::string bytes2str(uint64_t count) {
  static char s[][2] = {"\0", "k", "M", "G", "T", "P", "E", "\0"};
  int i = 0;
  while (count >= 1024 && *s[i+1]) {
    count >>= 10;
    i++;
  }
  char str[128];
  snprintf(str, sizeof str, "%" PRIu64 "%sB", count, s[i]);
  return std::string(str);
}

// 为 MDS 负载采样读取进程累计的用户态和内核态时钟滴答数，采样间隔和差值由调用方计算。
// 非 Windows 实现要求 total 非空，打开失败或不足十五列时返回假，仅在提供 error 时写入原因。
// 按空白切分后取第十四、十五列，依赖进程名不含空白，十进制转换未额外检查尾字符。
// Windows 不读取 proc 文件，直接报告不可用；失败路径均不更新 total。
#ifndef _WIN32
bool ceph::read_process_cpu_ticks(uint64_t* total, std::string* error)
{
  ceph_assert(total != nullptr);
  const char* stat_path = PROCPREFIX "/proc/self/stat";
  std::ifstream stat_file(stat_path);
  if (!stat_file.is_open()) {
    if (error) {
      *error = std::string("failed to open '") + stat_path + "'";
    }
    return false;
  }

  std::vector<std::string> stat_vec((std::istream_iterator<std::string>{stat_file}),
                                    std::istream_iterator<std::string>());
  if (stat_vec.size() < 15) {
    if (error) {
      *error = std::string("failed to parse '") + stat_path + "'";
    }
    return false;
  }

  uint64_t utime = std::strtoull(stat_vec[13].c_str(), nullptr, 10);
  uint64_t stime = std::strtoull(stat_vec[14].c_str(), nullptr, 10);
  *total = utime + stime;
  return true;
}
#else
bool ceph::read_process_cpu_ticks(uint64_t* total, std::string* error)
{
  if (error) {
    *error = "/proc/self/stat not available on this platform";
  }
  return false;
}
#endif
